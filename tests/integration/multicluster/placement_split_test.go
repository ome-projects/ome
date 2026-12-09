package multicluster

import (
	"fmt"

	"github.com/google/go-cmp/cmp"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	ometesting "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
)

// Static Split assigns exact shares before observing member admission.
var _ = ginkgo.Describe("Multi-cluster placement split mode", func() {
	const (
		// acceleratorLabel/Value is the capability both members advertise and the
		// source ISVC requires (a fixed test value).
		acceleratorLabel = "gpu"
		acceleratorValue = "test-accel"
	)

	var (
		secretNS string
		isvcNS   string

		wc1Name, wc2Name string
		secret1, secret2 string
		isvcName         string
	)

	matchingLabels := func() map[string]string { return map[string]string{acceleratorLabel: acceleratorValue} }
	requirement := func() string { return acceleratorLabel + "=" + acceleratorValue }

	ginkgo.BeforeEach(func() {
		skipIfRealKueue()
		secretNS = uniqueName("multiclu-sp-secrets")
		isvcNS = uniqueName("multiclu-sp-workload")
		createNamespace(controlCluster, secretNS)
		createNamespace(controlCluster, isvcNS)
		createNamespace(member1Cluster, isvcNS)
		createNamespace(member2Cluster, isvcNS)

		secret1 = uniqueName("multiclu-sp-kc-m1")
		secret2 = uniqueName("multiclu-sp-kc-m2")
		wc1Name = uniqueName("multiclu-sp-a")
		wc2Name = uniqueName("multiclu-sp-b")
		isvcName = uniqueName("multiclu-sp-svc")

		mustCreate(controlCluster, kubeconfigSecretFor(member1Cluster, secretNS, secret1))
		mustCreate(controlCluster, kubeconfigSecretFor(member2Cluster, secretNS, secret2))

		ginkgo.By("creating the WorkloadClusters and waiting for Ready=True")
		for _, wc := range []struct{ name, secret string }{{wc1Name, secret1}, {wc2Name, secret2}} {
			ometesting.CreateAndWaitReady(controlCluster.ctx, controlCluster.client,
				WorkloadClusterFor(wc.name, secretNS, wc.secret, matchingLabels()),
				"WorkloadCluster Ready=True",
				func(o *v1beta1.WorkloadCluster) bool {
					return apimeta.IsStatusConditionTrue(o.Status.Conditions, v1beta1.WorkloadClusterReady)
				})
		}
	})

	ginkgo.AfterEach(func() {
		deleteIfExists(controlCluster, splitSourceISVC(isvcNS, isvcName, requirement(), nil))
		deleteIfExists(controlCluster, WorkloadClusterFor(wc1Name, secretNS, secret1, nil))
		deleteIfExists(controlCluster, WorkloadClusterFor(wc2Name, secretNS, secret2, nil))
	})

	// derivedEngineMin reads the derived ISVC's pinned engine floor on a member,
	// returning -1 while the derived (or its pinned floor) is absent so an
	// Eventually can converge on the expected share.
	derivedEngineMin := func(member cluster) int {
		derived, ok := getDerivedOn(member, isvcNS, isvcName)
		if !ok || derived.Spec.Engine == nil || derived.Spec.Engine.MinReplicas == nil {
			return -1
		}
		return *derived.Spec.Engine.MinReplicas
	}

	derivedEngineBounds := func(member cluster) [2]int {
		derived, ok := getDerivedOn(member, isvcNS, isvcName)
		if !ok || derived.Spec.Engine == nil || derived.Spec.Engine.MinReplicas == nil {
			return [2]int{-1, -1}
		}
		return [2]int{*derived.Spec.Engine.MinReplicas, derived.Spec.Engine.MaxReplicas}
	}

	ginkgo.DescribeTable("assigns exact initial bounds",
		func(replicas int32, weighted bool, want []int) {
			source := splitSourceISVC(isvcNS, isvcName, requirement(), nil)
			source.Spec.Engine.MinReplicas, source.Spec.Engine.MaxReplicas = ptr.To(int(replicas)), int(replicas)
			if weighted {
				// Weights divide a set maxReplicas across the members, so the
				// weighted source leaves it unset to fix each member at its share.
				source.Spec.Engine.MaxReplicas = 0
				source.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{
					{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To[int32](3)}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{wc1Name}}}},
					{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{wc2Name}}}},
				}
			}
			mustCreate(controlCluster, source)
			wantBounds := [][2]int{{want[0], want[0]}, {want[1], want[1]}}
			gomega.Eventually(func() string {
				return cmp.Diff(wantBounds, [][2]int{derivedEngineBounds(member1Cluster), derivedEngineBounds(member2Cluster)})
			}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
			gomega.Consistently(func() string {
				return cmp.Diff(wantBounds, [][2]int{derivedEngineBounds(member1Cluster), derivedEngineBounds(member2Cluster)})
			}, "1.5s", eventuallyPoll).Should(gomega.BeEmpty())
		},
		ginkgo.Entry("divisible floor", int32(4), false, []int{2, 2}),
		ginkgo.Entry("fixed twenty replica source", int32(20), false, []int{10, 10}),
		ginkgo.Entry("remainder uses deterministic name order", int32(3), false, []int{2, 1}),
		ginkgo.Entry("zero share creates no member service", int32(1), false, []int{1, -1}),
		ginkgo.Entry("explicit weights allocate exact ratios", int32(4), true, []int{3, 1}),
	)

	// componentBounds reads a derived component's pinned replica band on a
	// member, or {-1, -1} while the derived or the band is absent.
	componentBounds := func(member cluster, component v1beta1.ComponentType) [2]int {
		derived, ok := getDerivedOn(member, isvcNS, isvcName)
		if !ok {
			return [2]int{-1, -1}
		}
		var ext *v1beta1.ComponentExtensionSpec
		switch component {
		case v1beta1.EngineComponent:
			if derived.Spec.Engine != nil {
				ext = &derived.Spec.Engine.ComponentExtensionSpec
			}
		case v1beta1.DecoderComponent:
			if derived.Spec.Decoder != nil {
				ext = &derived.Spec.Decoder.ComponentExtensionSpec
			}
		case v1beta1.RouterComponent:
			if derived.Spec.Router != nil {
				ext = &derived.Spec.Router.ComponentExtensionSpec
			}
		}
		if ext == nil || ext.MinReplicas == nil {
			return [2]int{-1, -1}
		}
		return [2]int{*ext.MinReplicas, ext.MaxReplicas}
	}

	// serveMinimumsOn has a member run exactly the engines and decoders its
	// copy's minimums ask for, every one serving, as its controllers and kubelet
	// would: it removes the pods above each minimum and acknowledges the
	// minimum. A member without a copy runs nothing. Failures go to g, so a copy
	// that placement deletes mid-pass only retries the caller's poll.
	serveMinimumsOn := func(g gomega.Gomega, member cluster) {
		for _, component := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			minimum := componentBounds(member, component)[0]
			if minimum < 0 {
				continue
			}
			for index := minimum; ; index++ {
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: isvcNS, Name: fmt.Sprintf("%s-%s-%d", isvcName, component, index)}}
				err := member.client.Delete(member.ctx, pod, client.GracePeriodSeconds(0))
				if apierrors.IsNotFound(err) {
					break
				}
				g.Expect(err).NotTo(gomega.HaveOccurred())
			}
			acknowledgeComponent(g, member, isvcNS, isvcName, component, minimum, int32(minimum))
		}
	}

	// convergedCondition reads the source's PlacementConverged reason and
	// message, to explain a move that does not advance.
	convergedCondition := func() string {
		current := &v1beta1.InferenceService{}
		if err := controlCluster.client.Get(controlCluster.ctx, client.ObjectKey{Namespace: isvcNS, Name: isvcName}, current); err != nil {
			return err.Error()
		}
		if condition := current.Status.GetCondition(v1beta1.PlacementConverged); condition != nil {
			return condition.Reason + ": " + condition.Message
		}
		return "absent"
	}

	ginkgo.It("splits a prefill and decode source in its declared ratio", func() {
		source := splitSourceISVC(isvcNS, isvcName, requirement(), nil)
		source.Spec.Engine.MinReplicas, source.Spec.Engine.MaxReplicas = ptr.To(60), 60
		source.Spec.Decoder = &v1beta1.DecoderSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(40), MaxReplicas: 40},
			Runner:                 &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "example/model-server:test"}},
		}
		mustCreate(controlCluster, source)

		ginkgo.By("asserting each member carries half of each component's minimum")
		type bounds struct{ Engine, Decoder [2]int }
		want := map[string]bounds{wc1Name: {Engine: [2]int{30, 30}, Decoder: [2]int{20, 20}}, wc2Name: {Engine: [2]int{30, 30}, Decoder: [2]int{20, 20}}}
		observe := func() map[string]bounds {
			return map[string]bounds{
				wc1Name: {Engine: componentBounds(member1Cluster, v1beta1.EngineComponent), Decoder: componentBounds(member1Cluster, v1beta1.DecoderComponent)},
				wc2Name: {Engine: componentBounds(member2Cluster, v1beta1.EngineComponent), Decoder: componentBounds(member2Cluster, v1beta1.DecoderComponent)},
			}
		}
		gomega.Eventually(func() string { return cmp.Diff(want, observe()) }, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
		gomega.Consistently(func() string { return cmp.Diff(want, observe()) }, "1.5s", eventuallyPoll).Should(gomega.BeEmpty())

		ginkgo.By("admitting every engine and decoder instance on both members")
		for _, member := range []cluster{member1Cluster, member2Cluster} {
			upsertPlannedComponentStatusOn(member, isvcNS, isvcName, v1beta1.EngineComponent, admittedEngineInstances(30))
			upsertPlannedComponentStatusOn(member, isvcNS, isvcName, v1beta1.DecoderComponent, admittedEngineInstances(20))
		}

		ginkgo.By("asserting both homes report their full share admitted in primary units")
		gomega.Eventually(func(g gomega.Gomega) {
			ps := placementStatusOf(isvcNS, isvcName)
			g.Expect(ps).NotTo(gomega.BeNil())
			g.Expect(ps.Plan).NotTo(gomega.BeNil())
			g.Expect(ps.Plan.RequestedReplicas).To(gomega.Equal(int64(60)))
			phases, admitted := map[string]v1beta1.CandidatePlacementPhase{}, map[string]int32{}
			for _, c := range ps.Candidates {
				g.Expect(c.Allocation).NotTo(gomega.BeNil())
				phases[c.Cluster], admitted[c.Cluster] = c.Phase, c.AdmittedReplicas
			}
			g.Expect(cmp.Diff(map[string]v1beta1.CandidatePlacementPhase{wc1Name: v1beta1.CandidatePhaseAdmitted, wc2Name: v1beta1.CandidatePhaseAdmitted}, phases)).To(gomega.BeEmpty())
			g.Expect(cmp.Diff(map[string]int32{wc1Name: 30, wc2Name: 30}, admitted)).To(gomega.BeEmpty())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())
	})

	// The weighted sources below leave maxReplicas unset: weights divide a set
	// maxReplicas across the members, and these specs fix each member at its share.
	ginkgo.It("keeps a home's decoders until their replacements elsewhere are ready", func() {
		byName := func(weight int32, name string) v1beta1.ClusterAffinityTerm {
			return v1beta1.ClusterAffinityTerm{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To(weight)}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}}
		}
		source := splitSourceISVC(isvcNS, isvcName, requirement(), nil)
		source.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{byName(2, wc1Name), byName(1, wc2Name)}
		// This suite runs no routing controller, so a home serves what its pods
		// report ready.
		source.Spec.Routing = &v1beta1.RoutingSpec{Enabled: ptr.To(false)}
		source.Spec.Engine.MinReplicas = ptr.To(4)
		source.Spec.Decoder = &v1beta1.DecoderSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(12)},
			Runner:                 &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "example/model-server:test"}},
		}
		mustCreate(controlCluster, source)

		type bounds struct{ Engine, Decoder [2]int }
		observe := func(member cluster) bounds {
			return bounds{Engine: componentBounds(member, v1beta1.EngineComponent), Decoder: componentBounds(member, v1beta1.DecoderComponent)}
		}
		ginkgo.By("splitting 4 engines and 12 decoders 2:1 across the members")
		gomega.Eventually(func() string {
			return cmp.Diff(bounds{Engine: [2]int{3, 3}, Decoder: [2]int{9, 9}}, observe(member1Cluster))
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
		gomega.Eventually(func() string {
			return cmp.Diff(bounds{Engine: [2]int{1, 1}, Decoder: [2]int{3, 3}}, observe(member2Cluster))
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())

		ginkgo.By("admitting and readying every instance on both members")
		setDerivedEndpointOn(member1Cluster, isvcNS, isvcName, "home-a.split.example.com")
		setDerivedEndpointOn(member2Cluster, isvcNS, isvcName, "home-b.split.example.com")
		for member, count := range map[cluster][2]int{member1Cluster: {3, 9}, member2Cluster: {1, 3}} {
			upsertPlannedComponentStatusOn(member, isvcNS, isvcName, v1beta1.EngineComponent, admittedEngineInstances(count[0]))
			upsertPlannedComponentStatusOn(member, isvcNS, isvcName, v1beta1.DecoderComponent, admittedEngineInstances(count[1]))
			setComponentReadyOn(member, isvcNS, isvcName, v1beta1.EngineComponent, int32(count[0]))
			setComponentReadyOn(member, isvcNS, isvcName, v1beta1.DecoderComponent, int32(count[1]))
		}
		gomega.Eventually(func(g gomega.Gomega) {
			ready := map[string]int32{}
			for _, c := range placementStatusOf(isvcNS, isvcName).Candidates {
				ready[c.Cluster] = c.ReadyReplicas
			}
			g.Expect(cmp.Diff(map[string]int32{wc1Name: 3, wc2Name: 1}, ready)).To(gomega.BeEmpty())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())

		ginkgo.By("raising the engine minimum from 4 to 5, which moves two decoders to the second member")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &v1beta1.InferenceService{}
			g.Expect(controlCluster.client.Get(controlCluster.ctx, client.ObjectKeyFromObject(source), current)).To(gomega.Succeed())
			current.Spec.Engine.MinReplicas = ptr.To(5)
			g.Expect(controlCluster.client.Update(controlCluster.ctx, current)).To(gomega.Succeed())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())
		// Each pass acknowledges whatever bound the hub last wrote, as a member
		// controller would, and records the first member's lowest decoder floor.
		lowest := 9
		acknowledgeOn := func(member cluster, component v1beta1.ComponentType, ready int32) {
			acknowledgeComponentOn(member, isvcNS, isvcName, component, componentBounds(member, component)[0], ready)
		}
		acknowledge := func(secondReady int32) {
			for member, ready := range map[cluster]int32{member1Cluster: 9, member2Cluster: secondReady} {
				acknowledgeOn(member, v1beta1.EngineComponent, int32(componentBounds(member, v1beta1.EngineComponent)[0]))
				acknowledgeOn(member, v1beta1.DecoderComponent, ready)
			}
			lowest = min(lowest, componentBounds(member1Cluster, v1beta1.DecoderComponent)[0])
		}
		ginkgo.By("growing the second member while only 3 of its decoders are ready")
		gomega.Eventually(func() string {
			acknowledge(3)
			return cmp.Diff(bounds{Engine: [2]int{2, 2}, Decoder: [2]int{5, 5}}, observe(member2Cluster))
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())

		ginkgo.By("keeping the first member's 9 decoders while the replacements start")
		gomega.Consistently(func() int {
			acknowledge(3)
			return lowest
		}, "3s", eventuallyPoll).Should(gomega.Equal(9))

		ginkgo.By("releasing the first member's two extra decoders once the replacements are ready")
		acknowledgeOn(member2Cluster, v1beta1.DecoderComponent, 5)
		gomega.Eventually(func() [2]int { return componentBounds(member1Cluster, v1beta1.DecoderComponent) }, eventuallyTimeout, eventuallyPoll).Should(gomega.Equal([2]int{7, 7}))
	})

	ginkgo.It("splits decoders by their own weights and keeps a home's decoders until the new split is ready", func() {
		byName := func(engine, decoder int32, name string) v1beta1.ClusterAffinityTerm {
			return v1beta1.ClusterAffinityTerm{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To(engine)}, Decoder: &v1beta1.ReplicaRatio{Min: ptr.To(decoder)}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}}
		}
		source := splitSourceISVC(isvcNS, isvcName, requirement(), nil)
		source.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{byName(3, 1, wc1Name), byName(1, 1, wc2Name)}
		source.Spec.Routing = &v1beta1.RoutingSpec{Enabled: ptr.To(false)}
		source.Spec.Engine.MinReplicas = ptr.To(4)
		source.Spec.Decoder = &v1beta1.DecoderSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(12)},
			Runner:                 &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "example/model-server:test"}},
		}
		mustCreate(controlCluster, source)

		type bounds struct{ Engine, Decoder [2]int }
		observe := func(member cluster) bounds {
			return bounds{Engine: componentBounds(member, v1beta1.EngineComponent), Decoder: componentBounds(member, v1beta1.DecoderComponent)}
		}
		ginkgo.By("splitting 4 engines 3:1 and 12 decoders evenly across the members")
		gomega.Eventually(func() string {
			return cmp.Diff(bounds{Engine: [2]int{3, 3}, Decoder: [2]int{6, 6}}, observe(member1Cluster))
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
		gomega.Eventually(func() string {
			return cmp.Diff(bounds{Engine: [2]int{1, 1}, Decoder: [2]int{6, 6}}, observe(member2Cluster))
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())

		ginkgo.By("weighing traffic 2:1, by what each member serves in the service's 1:3 ratio")
		acknowledgeOn := func(member cluster, component v1beta1.ComponentType, ready int32) {
			acknowledgeComponentOn(member, isvcNS, isvcName, component, componentBounds(member, component)[0], ready)
		}
		setDerivedEndpointOn(member1Cluster, isvcNS, isvcName, "home-a.split.example.com")
		setDerivedEndpointOn(member2Cluster, isvcNS, isvcName, "home-b.split.example.com")
		for member, engines := range map[cluster]int32{member1Cluster: 3, member2Cluster: 1} {
			acknowledgeOn(member, v1beta1.EngineComponent, engines)
			acknowledgeOn(member, v1beta1.DecoderComponent, 6)
		}
		gomega.Eventually(func(g gomega.Gomega) {
			ready := map[string]int32{}
			for _, c := range placementStatusOf(isvcNS, isvcName).Candidates {
				ready[c.Cluster] = c.ReadyReplicas
				g.Expect(c.Allocation.ComponentMatches).To(gomega.HaveLen(1))
			}
			g.Expect(cmp.Diff(map[string]int32{wc1Name: 2, wc2Name: 1}, ready)).To(gomega.BeEmpty())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())

		ginkgo.By("moving to 2:1 decoder weights, which grows the first member to 8 decoders")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &v1beta1.InferenceService{}
			g.Expect(controlCluster.client.Get(controlCluster.ctx, client.ObjectKeyFromObject(source), current)).To(gomega.Succeed())
			current.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{byName(3, 2, wc1Name), byName(1, 1, wc2Name)}
			g.Expect(controlCluster.client.Update(controlCluster.ctx, current)).To(gomega.Succeed())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())
		lowest := 6
		gomega.Eventually(func() [2]int {
			lowest = min(lowest, componentBounds(member2Cluster, v1beta1.DecoderComponent)[0])
			return componentBounds(member1Cluster, v1beta1.DecoderComponent)
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Equal([2]int{8, 8}))

		ginkgo.By("keeping the second member's 6 decoders while the first member's new ones start")
		acknowledgeOn(member1Cluster, v1beta1.DecoderComponent, 6)
		gomega.Consistently(func() int {
			lowest = min(lowest, componentBounds(member2Cluster, v1beta1.DecoderComponent)[0])
			return lowest
		}, "3s", eventuallyPoll).Should(gomega.Equal(6))

		ginkgo.By("showing the held floor and the decoders' own weights in status")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &v1beta1.InferenceService{}
			g.Expect(controlCluster.client.Get(controlCluster.ctx, client.ObjectKeyFromObject(source), current)).To(gomega.Succeed())
			shares := current.Status.GetCondition(v1beta1.PlacementComponentShares)
			g.Expect(shares).NotTo(gomega.BeNil())
			g.Expect(string(shares.Reason)).To(gomega.Equal("OwnWeights"))
			floors := map[string][]v1beta1.CandidateComponentFloor{}
			for _, c := range current.Status.Placement.Candidates {
				floors[c.Cluster] = c.ComponentFloors
			}
			g.Expect(floors[wc2Name]).To(gomega.ContainElement(v1beta1.CandidateComponentFloor{Component: v1beta1.DecoderComponent, Current: 6, Desired: 4}))
			g.Expect(floors[wc1Name]).To(gomega.ContainElement(v1beta1.CandidateComponentFloor{Component: v1beta1.DecoderComponent, Current: 8, Desired: 8}))
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())

		ginkgo.By("releasing the second member's two extra decoders once the first member's are ready")
		acknowledgeOn(member1Cluster, v1beta1.DecoderComponent, 8)
		gomega.Eventually(func() [2]int { return componentBounds(member2Cluster, v1beta1.DecoderComponent) }, eventuallyTimeout, eventuallyPoll).Should(gomega.Equal([2]int{4, 4}))
	})

	ginkgo.It("grows a member while another keeps the decoders its new share no longer covers", func() {
		byName := func(engine, decoder int32, name string) v1beta1.ClusterAffinityTerm {
			return v1beta1.ClusterAffinityTerm{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To(engine)}, Decoder: &v1beta1.ReplicaRatio{Min: ptr.To(decoder)}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}}
		}
		source := splitSourceISVC(isvcNS, isvcName, requirement(), nil)
		source.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{byName(1, 1, wc1Name), byName(1, 1, wc2Name)}
		source.Spec.Routing = &v1beta1.RoutingSpec{Enabled: ptr.To(false)}
		source.Spec.Engine.MinReplicas = ptr.To(20)
		source.Spec.Decoder = &v1beta1.DecoderSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(20)},
			Runner:                 &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "example/model-server:test"}},
		}
		mustCreate(controlCluster, source)

		type bounds struct{ Engine, Decoder [2]int }
		observe := func(member cluster) bounds {
			return bounds{Engine: componentBounds(member, v1beta1.EngineComponent), Decoder: componentBounds(member, v1beta1.DecoderComponent)}
		}
		ginkgo.By("splitting 20 engines and 20 decoders evenly across the members")
		for _, member := range []cluster{member1Cluster, member2Cluster} {
			gomega.Eventually(func() string {
				return cmp.Diff(bounds{Engine: [2]int{10, 10}, Decoder: [2]int{10, 10}}, observe(member))
			}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
		}

		ginkgo.By("serving every instance on both members")
		setDerivedEndpointOn(member1Cluster, isvcNS, isvcName, "member-a.split.example.com")
		setDerivedEndpointOn(member2Cluster, isvcNS, isvcName, "member-b.split.example.com")
		serve := func(g gomega.Gomega) {
			serveMinimumsOn(g, member1Cluster)
			serveMinimumsOn(g, member2Cluster)
		}
		gomega.Eventually(serve, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			ready := map[string]int32{}
			for _, c := range placementStatusOf(isvcNS, isvcName).Candidates {
				ready[c.Cluster] = c.ReadyReplicas
			}
			g.Expect(cmp.Diff(map[string]int32{wc1Name: 10, wc2Name: 10}, ready)).To(gomega.BeEmpty())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())

		// The first member needs 20 more engines before it can run its 19
		// decoders. The second member's new share is one decoder, but it keeps
		// its 10 until the first member's 19 serve.
		ginkgo.By("moving to 40 engines weighted 3:1 and decoders weighted 19:1")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &v1beta1.InferenceService{}
			g.Expect(controlCluster.client.Get(controlCluster.ctx, client.ObjectKeyFromObject(source), current)).To(gomega.Succeed())
			current.Spec.Engine.MinReplicas = ptr.To(40)
			current.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{byName(3, 19, wc1Name), byName(1, 1, wc2Name)}
			g.Expect(controlCluster.client.Update(controlCluster.ctx, current)).To(gomega.Succeed())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())

		ginkgo.By("growing the first member to 30 engines while the second keeps its decoders")
		gomega.Eventually(func(g gomega.Gomega) {
			serve(g)
			g.Expect(observe(member1Cluster).Engine).To(gomega.Equal([2]int{30, 30}), "PlacementConverged: %s", convergedCondition())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())

		ginkgo.By("releasing the second member's extra decoders once the first member's 19 serve")
		gomega.Eventually(func(g gomega.Gomega) {
			serve(g)
			g.Expect(observe(member1Cluster)).To(gomega.Equal(bounds{Engine: [2]int{30, 30}, Decoder: [2]int{19, 19}}))
			g.Expect(observe(member2Cluster)).To(gomega.Equal(bounds{Engine: [2]int{10, 10}, Decoder: [2]int{1, 1}}), "PlacementConverged: %s", convergedCondition())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())

		ginkgo.By("finishing the move")
		gomega.Eventually(func(g gomega.Gomega) {
			serve(g)
			ps := placementStatusOf(isvcNS, isvcName)
			g.Expect(ps).NotTo(gomega.BeNil())
			g.Expect(ps.Plan).NotTo(gomega.BeNil())
			g.Expect(ps.Plan.PauseSurge).To(gomega.BeFalse(), "PlacementConverged: %s", convergedCondition())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())
	})

	ginkgo.It("removes a member whose decoder share rises with a new ratio", func() {
		byName := func(weight int32, name string) v1beta1.ClusterAffinityTerm {
			return v1beta1.ClusterAffinityTerm{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To(weight)}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}}
		}
		source := splitSourceISVC(isvcNS, isvcName, requirement(), nil)
		source.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{byName(1, wc1Name), byName(1, wc2Name)}
		source.Spec.Routing = &v1beta1.RoutingSpec{Enabled: ptr.To(false)}
		source.Spec.Engine.MinReplicas = ptr.To(4)
		source.Spec.Decoder = &v1beta1.DecoderSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(4)},
			Runner:                 &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "example/model-server:test"}},
		}
		mustCreate(controlCluster, source)

		type bounds struct{ Engine, Decoder [2]int }
		observe := func(member cluster) bounds {
			return bounds{Engine: componentBounds(member, v1beta1.EngineComponent), Decoder: componentBounds(member, v1beta1.DecoderComponent)}
		}
		ginkgo.By("splitting 4 engines and 4 decoders evenly across the members")
		for _, member := range []cluster{member1Cluster, member2Cluster} {
			gomega.Eventually(func() string {
				return cmp.Diff(bounds{Engine: [2]int{2, 2}, Decoder: [2]int{2, 2}}, observe(member))
			}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
		}

		ginkgo.By("serving every instance on both members")
		setDerivedEndpointOn(member1Cluster, isvcNS, isvcName, "member-a.split.example.com")
		setDerivedEndpointOn(member2Cluster, isvcNS, isvcName, "member-b.split.example.com")
		serve := func(g gomega.Gomega) {
			serveMinimumsOn(g, member1Cluster)
			serveMinimumsOn(g, member2Cluster)
		}
		gomega.Eventually(serve, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			ready := map[string]int32{}
			for _, c := range placementStatusOf(isvcNS, isvcName).Candidates {
				ready[c.Cluster] = c.ReadyReplicas
			}
			g.Expect(cmp.Diff(map[string]int32{wc1Name: 2, wc2Name: 2}, ready)).To(gomega.BeEmpty())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())

		// While both members still run 2 engines, the new ratio gives each a next
		// share of 3 decoders. OME stops writing the second member's copy once it
		// no longer matches, so that copy keeps the old ratio's 2 decoders.
		ginkgo.By("removing the second member and raising the decoder minimum from 4 to 6")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &v1beta1.InferenceService{}
			g.Expect(controlCluster.client.Get(controlCluster.ctx, client.ObjectKeyFromObject(source), current)).To(gomega.Succeed())
			current.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{byName(1, wc1Name)}
			current.Spec.Decoder.MinReplicas = ptr.To(6)
			g.Expect(controlCluster.client.Update(controlCluster.ctx, current)).To(gomega.Succeed())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())

		ginkgo.By("growing the first member to 4 engines and 6 decoders while the second still serves")
		gomega.Eventually(func(g gomega.Gomega) {
			serve(g)
			g.Expect(observe(member1Cluster)).To(gomega.Equal(bounds{Engine: [2]int{4, 4}, Decoder: [2]int{6, 6}}), "PlacementConverged: %s", convergedCondition())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())

		ginkgo.By("deleting the second member's copy once the first member serves")
		gomega.Eventually(func(g gomega.Gomega) {
			serve(g)
			_, present := getDerivedOn(member2Cluster, isvcNS, isvcName)
			g.Expect(present).To(gomega.BeFalse(), "PlacementConverged: %s", convergedCondition())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())

		ginkgo.By("collecting the second member's components, as its garbage collector would")
		gomega.Expect(member2Cluster.client.DeleteAllOf(member2Cluster.ctx, &corev1.Pod{}, client.InNamespace(isvcNS),
			client.MatchingLabels{constants.InferenceServicePodLabelKey: isvcName}, client.GracePeriodSeconds(0))).To(gomega.Succeed())
		for _, component := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: isvcNS, Name: isvcName + "-" + string(component)}}
			gomega.Expect(client.IgnoreNotFound(member2Cluster.client.Delete(member2Cluster.ctx, ir))).To(gomega.Succeed())
		}

		ginkgo.By("finishing the move")
		gomega.Eventually(func(g gomega.Gomega) {
			serve(g)
			ps := placementStatusOf(isvcNS, isvcName)
			g.Expect(ps).NotTo(gomega.BeNil())
			g.Expect(ps.Plan).NotTo(gomega.BeNil())
			g.Expect(ps.Plan.PauseSurge).To(gomega.BeFalse(), "PlacementConverged: %s", convergedCondition())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())
	})

	ginkgo.It("moves nothing when a split service adds decoder weights equal to the engine weights", func() {
		byName := func(weight int32, name string) v1beta1.ClusterAffinityTerm {
			return v1beta1.ClusterAffinityTerm{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To(weight)}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}}
		}
		terms := []v1beta1.ClusterAffinityTerm{byName(2, wc1Name), byName(1, wc2Name)}
		source := splitSourceISVC(isvcNS, isvcName, requirement(), nil)
		source.Spec.Placement.ClusterAffinity = terms
		source.Spec.Routing = &v1beta1.RoutingSpec{Enabled: ptr.To(false)}
		source.Spec.Engine.MinReplicas = ptr.To(4)
		source.Spec.Decoder = &v1beta1.DecoderSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(12)},
			Runner:                 &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "example/model-server:test"}},
		}
		mustCreate(controlCluster, source)

		type bounds struct{ Engine, Decoder [2]int }
		want := map[string]bounds{wc1Name: {Engine: [2]int{3, 3}, Decoder: [2]int{9, 9}}, wc2Name: {Engine: [2]int{1, 1}, Decoder: [2]int{3, 3}}}
		observe := func() map[string]bounds {
			return map[string]bounds{
				wc1Name: {Engine: componentBounds(member1Cluster, v1beta1.EngineComponent), Decoder: componentBounds(member1Cluster, v1beta1.DecoderComponent)},
				wc2Name: {Engine: componentBounds(member2Cluster, v1beta1.EngineComponent), Decoder: componentBounds(member2Cluster, v1beta1.DecoderComponent)},
			}
		}
		gomega.Eventually(func() string { return cmp.Diff(want, observe()) }, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())

		ginkgo.By("giving the decoder the engine's weights")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &v1beta1.InferenceService{}
			g.Expect(controlCluster.client.Get(controlCluster.ctx, client.ObjectKeyFromObject(source), current)).To(gomega.Succeed())
			for i := range current.Spec.Placement.ClusterAffinity {
				term := &current.Spec.Placement.ClusterAffinity[i]
				term.Weights.Decoder = &v1beta1.ReplicaRatio{Min: ptr.To(*term.Weights.Engine.Min)}
			}
			g.Expect(controlCluster.client.Update(controlCluster.ctx, current)).To(gomega.Succeed())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			ps := placementStatusOf(isvcNS, isvcName)
			g.Expect(ps.Candidates).To(gomega.HaveLen(2))
			for _, c := range ps.Candidates {
				g.Expect(c.Allocation.ComponentMatches).To(gomega.HaveLen(1), "the accepted plan records the decoder's weight")
			}
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())
		gomega.Consistently(func() string { return cmp.Diff(want, observe()) }, "2s", eventuallyPoll).Should(gomega.BeEmpty())
	})

	ginkgo.DescribeTable("with weights, divides routers across the members only when a term sets default or router",
		func(weigh func(weight int32) *v1beta1.ClusterAffinityWeights, routers1, routers2 [2]int) {
			byName := func(weight int32, name string) v1beta1.ClusterAffinityTerm {
				return v1beta1.ClusterAffinityTerm{Weights: weigh(weight), MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}}
			}
			source := splitSourceISVC(isvcNS, isvcName, requirement(), nil)
			source.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{byName(3, wc1Name), byName(1, wc2Name)}
			source.Spec.Routing = &v1beta1.RoutingSpec{Enabled: ptr.To(false)}
			source.Spec.Engine.MinReplicas = ptr.To(4)
			source.Spec.Router = &v1beta1.RouterSpec{
				ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3), MaxReplicas: 8},
				Runner:                 &v1beta1.RunnerSpec{Container: corev1.Container{Name: "router", Image: "example/router:test"}},
			}
			mustCreate(controlCluster, source)

			ginkgo.By("splitting the 4 engines 3:1 and giving each member its router bounds")
			type bounds struct{ Engine, Router [2]int }
			observe := func(member cluster) bounds {
				return bounds{Engine: componentBounds(member, v1beta1.EngineComponent), Router: componentBounds(member, v1beta1.RouterComponent)}
			}
			gomega.Eventually(func() string {
				return cmp.Diff(bounds{Engine: [2]int{3, 3}, Router: routers1}, observe(member1Cluster))
			}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
			gomega.Eventually(func() string {
				return cmp.Diff(bounds{Engine: [2]int{1, 1}, Router: routers2}, observe(member2Cluster))
			}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
		},
		ginkgo.Entry("a router weight gives each member its share of the 3 routers and half of router.maxReplicas",
			func(weight int32) *v1beta1.ClusterAffinityWeights {
				return &v1beta1.ClusterAffinityWeights{Default: &v1beta1.ReplicaRatio{Min: ptr.To(weight)}, Router: &v1beta1.ReplicaRatio{Min: ptr.To(weight)}}
			}, [2]int{2, 4}, [2]int{1, 4}),
		ginkgo.Entry("a default weight gives each member its share of the 3 routers and half of router.maxReplicas",
			func(weight int32) *v1beta1.ClusterAffinityWeights {
				return &v1beta1.ClusterAffinityWeights{Default: &v1beta1.ReplicaRatio{Min: ptr.To(weight)}}
			}, [2]int{2, 4}, [2]int{1, 4}),
		ginkgo.Entry("an engine weight gives each member the full router policy",
			func(weight int32) *v1beta1.ClusterAffinityWeights {
				return &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To(weight)}}
			}, [2]int{3, 8}, [2]int{3, 8}),
	)

	ginkgo.It("divides routers across the members by the engine shares when no term sets weights", func() {
		byName := func(name string) v1beta1.ClusterAffinityTerm {
			return v1beta1.ClusterAffinityTerm{MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}}
		}
		source := splitSourceISVC(isvcNS, isvcName, requirement(), nil)
		source.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{byName(wc1Name), byName(wc2Name)}
		source.Spec.Routing = &v1beta1.RoutingSpec{Enabled: ptr.To(false)}
		source.Spec.Engine.MinReplicas, source.Spec.Engine.MaxReplicas = ptr.To(4), 4
		source.Spec.Router = &v1beta1.RouterSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3), MaxReplicas: 8},
			Runner:                 &v1beta1.RunnerSpec{Container: corev1.Container{Name: "router", Image: "example/router:test"}},
		}
		mustCreate(controlCluster, source)

		ginkgo.By("splitting the 4 engines evenly and the 3 routers 2 and 1, the extra one to the first name")
		type bounds struct{ Engine, Router [2]int }
		observe := func(member cluster) bounds {
			return bounds{Engine: componentBounds(member, v1beta1.EngineComponent), Router: componentBounds(member, v1beta1.RouterComponent)}
		}
		gomega.Eventually(func() string {
			return cmp.Diff(bounds{Engine: [2]int{2, 2}, Router: [2]int{2, 2}}, observe(member1Cluster))
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
		gomega.Eventually(func() string {
			return cmp.Diff(bounds{Engine: [2]int{2, 2}, Router: [2]int{1, 1}}, observe(member2Cluster))
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
	})

	ginkgo.It("caps each component on a member by its split.maxPerCluster key", func() {
		byName := func(name string) v1beta1.ClusterAffinityTerm {
			return v1beta1.ClusterAffinityTerm{MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}}
		}
		source := splitSourceISVC(isvcNS, isvcName, requirement(), &v1beta1.SplitSpec{MaxPerCluster: &v1beta1.SplitCeilings{Engine: ptr.To[int32](3), Router: ptr.To[int32](6)}})
		source.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{byName(wc1Name), byName(wc2Name)}
		source.Spec.Routing = &v1beta1.RoutingSpec{Enabled: ptr.To(false)}
		source.Spec.Engine.MinReplicas, source.Spec.Engine.MaxReplicas = ptr.To(4), 4
		source.Spec.Router = &v1beta1.RouterSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3), MaxReplicas: 3},
			Runner:                 &v1beta1.RunnerSpec{Container: corev1.Container{Name: "router", Image: "example/router:test"}},
		}
		mustCreate(controlCluster, source)

		ginkgo.By("letting each member's engines grow to 3 and its routers to 6, from shares of 2 engines and 2 or 1 routers")
		type bounds struct{ Engine, Router [2]int }
		observe := func(member cluster) bounds {
			return bounds{Engine: componentBounds(member, v1beta1.EngineComponent), Router: componentBounds(member, v1beta1.RouterComponent)}
		}
		gomega.Eventually(func() string {
			return cmp.Diff(bounds{Engine: [2]int{2, 3}, Router: [2]int{2, 6}}, observe(member1Cluster))
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
		gomega.Eventually(func() string {
			return cmp.Diff(bounds{Engine: [2]int{2, 3}, Router: [2]int{1, 6}}, observe(member2Cluster))
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())
	})

	ginkgo.It("retains a pending share despite surplus admission on another home", func() {
		mustCreate(controlCluster, splitSourceISVC(isvcNS, isvcName, requirement(),
			&v1beta1.SplitSpec{Replicas: ptr.To[int32](3)}))
		gomega.Eventually(func() string {
			return cmp.Diff([]int{2, 1}, []int{derivedEngineMin(member1Cluster), derivedEngineMin(member2Cluster)})
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.BeEmpty())

		upsertPlannedEngineStatusOn(member1Cluster, isvcNS, isvcName, admittedEngineInstances(3))
		upsertPlannedEngineStatusOn(member2Cluster, isvcNS, isvcName, nil)
		gomega.Eventually(func(g gomega.Gomega) {
			ps := placementStatusOf(isvcNS, isvcName)
			g.Expect(ps).NotTo(gomega.BeNil())
			g.Expect(ps.Plan).NotTo(gomega.BeNil())
			admitted, desired := map[string]int32{}, map[string]int32{}
			for _, c := range ps.Candidates {
				g.Expect(c.Allocation).NotTo(gomega.BeNil())
				admitted[c.Cluster], desired[c.Cluster] = c.AdmittedReplicas, c.Allocation.DesiredReplicas
			}
			g.Expect(cmp.Diff(map[string]int32{wc1Name: 3, wc2Name: 0}, admitted)).To(gomega.BeEmpty())
			g.Expect(cmp.Diff(map[string]int32{wc1Name: 2, wc2Name: 1}, desired)).To(gomega.BeEmpty())
		}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())
		gomega.Consistently(func() string {
			return cmp.Diff([]int{2, 1}, []int{derivedEngineMin(member1Cluster), derivedEngineMin(member2Cluster)})
		}, "1.5s", eventuallyPoll).Should(gomega.BeEmpty())
	})
})

// splitSourceISVC declares a fleet floor with one Engine per replica unit.
func splitSourceISVC(namespace, name, requirements string, split *v1beta1.SplitSpec) *v1beta1.InferenceService {
	source := sourceISVC(namespace, name, requirements)
	source.Spec.Placement.Mode = v1beta1.PlacementModeSplit
	source.Spec.Placement.Split = split
	return source
}
