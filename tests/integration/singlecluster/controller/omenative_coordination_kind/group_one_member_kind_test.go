package omenative_coordination_kind

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/tests/integration/util"
)

// Behavior: one member of a rollingUpdate group changes alone.
//
// A prefill/decode service lists engine and decoder in one rollingUpdate
// group. The operator changes one member's pod template and leaves the
// other as it is. The push lands, the changed member rolls to its new
// revision on its own budget, the unchanged member keeps every pod, the
// run closes Completed with the unchanged member pinned at the revision it
// already ran, and no hold is left behind. Four walks: an env change on the
// engine beside two routers outside the group under maintainRatio; a
// memory-limit change on the engine with both sides InPlaceIfPossible; an
// env change on the decoder in the RecreatePod batch shape; and a router
// change with the router inside the group. This suite runs no admission
// webhook, so the admission decision itself is proven by the webhook
// suites; here the push must land and the fleet must behave.

// memberPodUIDs maps each live pod of one Component to its UID.
func memberPodUIDs(g Gomega, namespace, isvcName string, comp v1beta1.ComponentType) map[string]types.UID {
	out := map[string]types.UID{}
	for _, pod := range listOMENativePods(g, namespace, isvcName) {
		if pod.Labels[constants.OMEComponentLabel] == string(comp) && pod.DeletionTimestamp == nil {
			out[pod.Name] = pod.UID
		}
	}
	return out
}

// livePods counts the live pods of one Component, whatever their revision.
func livePods(g Gomega, namespace, isvcName string, comp v1beta1.ComponentType) int {
	return len(memberPodUIDs(g, namespace, isvcName, comp))
}

// expectKeptEveryPod asserts a Component still runs exactly the pods it ran
// before the push: the same names with the same UIDs.
func expectKeptEveryPod(g Gomega, namespace, isvcName string, comp v1beta1.ComponentType, before map[string]types.UID) {
	g.Expect(memberPodUIDs(g, namespace, isvcName, comp)).To(Equal(before), "%s must keep every pod it had before the push", comp)
}

// expectRunClosedWithPins asserts no run is open, the last run closed
// Completed, and each named Component's record pins it at the revision it
// already ran, as target and as stable.
func expectRunClosedWithPins(g Gomega, c *v1beta1.InferenceService, pins map[v1beta1.ComponentType]string) {
	g.Expect(c.Status.Rollout).NotTo(BeNil())
	g.Expect(c.Status.Rollout.ActiveRun).To(BeNil(), "the run must close once the changed member converged")
	g.Expect(c.Status.Rollout.LastRun).NotTo(BeNil())
	g.Expect(c.Status.Rollout.LastRun.Outcome).To(Equal(v1beta1.RolloutRunCompleted))
	for comp, rev := range pins {
		found := false
		for _, target := range c.Status.Rollout.LastRun.TargetRevisions {
			if target.Component != comp {
				continue
			}
			found = true
			g.Expect(target.Revision).To(Equal(rev), "%s must be pinned at the revision it already ran", comp)
			g.Expect(target.StableRevision).To(Equal(rev), "%s must keep the revision it already ran as its stable", comp)
		}
		g.Expect(found).To(BeTrue(), "the run must pin %s", comp)
	}
}

// expectNoHold asserts no named Component's replica reports a rollout hold.
func expectNoHold(g Gomega, namespace, isvcName string, comps ...v1beta1.ComponentType) {
	for _, comp := range comps {
		ir := freshInferenceReplica(g, namespace, isvcName, comp)
		g.Expect(ir.Status.RolloutHold).To(BeNil(), "%s must be left with no hold", comp)
	}
}

// expectGroupIdle asserts the first group reads Idle with every listed
// Component fully serving.
func expectGroupIdle(g Gomega, c *v1beta1.InferenceService, serving map[v1beta1.ComponentType]int32) {
	g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
	g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
	g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).To(Equal(v1beta1.CoordinationPhaseIdle))
	for comp, n := range serving {
		g.Expect(c.Status.Components[comp].Lifecycle).NotTo(BeNil())
		g.Expect(c.Status.Components[comp].Lifecycle.ServingReplicas).To(Equal(n), "%s must be fully serving", comp)
	}
}

// podSpecOf is one Component's pod template on the service.
func podSpecOf(isvc *v1beta1.InferenceService, comp v1beta1.ComponentType) *v1beta1.PodSpec {
	switch comp {
	case v1beta1.EngineComponent:
		return &isvc.Spec.Engine.PodSpec
	case v1beta1.DecoderComponent:
		return &isvc.Spec.Decoder.PodSpec
	default:
		return &isvc.Spec.Router.PodSpec
	}
}

// pushOneMember lands a change on one Component's pod template alone.
func pushOneMember(namespace, name string, comp v1beta1.ComponentType, change func(*corev1.Container)) {
	Eventually(func(g Gomega) {
		cur := freshISVC(g, namespace, name)
		change(&podSpecOf(cur, comp).Containers[0])
		g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
}

// envChange appends an env value, the plain one-member change.
func envChange(c *corev1.Container) {
	c.Env = append(c.Env, corev1.EnvVar{Name: "CONFIG_VERSION", Value: "2"})
}

// memoryLimitChange sets a memory limit, a change beyond the container image.
func memoryLimitChange(c *corev1.Container) {
	c.Resources.Limits = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("256Mi")}
}

var _ = ginkgo.Describe("behavior — one member of a rollingUpdate group changes alone", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "gom-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	// settleAndRecord waits for the service to settle at the listed serving
	// counts and records each Component's revision hash and pod set.
	settleAndRecord := func(name string, serving map[v1beta1.ComponentType]int32) (map[v1beta1.ComponentType]string, map[v1beta1.ComponentType]map[string]types.UID) {
		Eventually(func(g Gomega) { expectGroupIdle(g, freshISVC(g, ns.Name, name), serving) }).
			WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		revs := map[v1beta1.ComponentType]string{}
		pods := map[v1beta1.ComponentType]map[string]types.UID{}
		Eventually(func(g Gomega) {
			for comp := range serving {
				revs[comp] = revisionHashOf(g, ns.Name, name, comp)
				pods[comp] = memberPodUIDs(g, ns.Name, name, comp)
				g.Expect(pods[comp]).To(HaveLen(int(serving[comp])))
			}
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		return revs, pods
	}

	// converged asserts the changed Component serves its count on a new
	// revision, the group is Idle, the run closed Completed with every
	// unchanged member pinned at its own revision, and no hold is left.
	converged := func(g Gomega, name string, changed v1beta1.ComponentType, serving map[v1beta1.ComponentType]int32, revs map[v1beta1.ComponentType]string, unchanged ...v1beta1.ComponentType) {
		c := freshISVC(g, ns.Name, name)
		expectGroupIdle(g, c, serving)
		g.Expect(readyPods(g, ns.Name, name, changed, revs[changed], false)).To(Equal(int(serving[changed])), "every %s must serve the new revision", changed)
		g.Expect(readyPods(g, ns.Name, name, changed, revs[changed], true)).To(BeZero(), "no %s may still serve the old revision", changed)
		pins := map[v1beta1.ComponentType]string{}
		for _, comp := range unchanged {
			pins[comp] = revs[comp]
		}
		expectRunClosedWithPins(g, c, pins)
		expectNoHold(g, ns.Name, name, append([]v1beta1.ComponentType{changed}, unchanged...)...)
	}

	ginkgo.It("an engine-only change under maintainRatio rolls the engine and leaves every decoder pod in place", func() {
		// Config: 6 engines and 2 decoders, both SurgeThenDrain, in one
		// rollingUpdate group with maintainRatio tolerance 20 and maxSurge
		// 1; two routers outside the group. Action: an env change on the
		// engine alone. Invariants: the push lands; the engine converges on
		// a new revision with six serving; every decoder pod keeps its UID;
		// the run closes Completed with the decoder pinned at its own
		// revision; no hold is left; the routers are never touched.
		const name = "gom-ratio"
		tol, one := int32(20), intstr.FromInt(1)
		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithEngineReplicas(6), WithDecoderReplicas(2), WithRouter(), WithRouterReplicas(2),
			WithEngineUpdateStrategy(v1beta1.UpdateStrategySurgeThenDrain),
			WithDecoderUpdateStrategy(v1beta1.UpdateStrategySurgeThenDrain),
			WithRouterUpdateStrategy(v1beta1.UpdateStrategySurgeThenDrain),
			WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
				Policy:     v1beta1.CoordinationPolicyRollingUpdate,
				Pacing: &v1beta1.CoordinationPacing{
					Type:                  v1beta1.CoordinationPacingRatioBalanced,
					RatioTolerancePercent: &tol,
					MaxSurge:              &one,
				},
			}),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		serving := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 6, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 2}
		revs, pods := settleAndRecord(name, serving)

		pushOneMember(ns.Name, name, v1beta1.EngineComponent, envChange)

		Eventually(func(g Gomega) {
			converged(g, name, v1beta1.EngineComponent, serving, revs, v1beta1.DecoderComponent)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		expectKeptEveryPod(Default, ns.Name, name, v1beta1.DecoderComponent, pods[v1beta1.DecoderComponent])
		expectKeptEveryPod(Default, ns.Name, name, v1beta1.RouterComponent, pods[v1beta1.RouterComponent])
	})

	ginkgo.It("a memory-limit change on the engine alone under in-place strategies rolls the engine and leaves every decoder pod in place", func() {
		// Config: 6 engines and 2 decoders, both InPlaceIfPossible with
		// maxUnavailable 1, in one rollingUpdate group with maintainRatio
		// tolerance 20. Action: a memory limit on the engine's container.
		// Invariants: the push lands; the engine converges on a new
		// revision; a memory limit is a change beyond the container image,
		// so the strategy rebuilds the engine's pods itself (an image-only
		// change would patch them in place), while the decoder keeps every
		// pod; the run closes Completed with the decoder pinned at its own
		// revision; no hold is left.
		const name = "gom-inplace"
		tol, one := int32(20), intstr.FromInt(1)
		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithEngineReplicas(6), WithDecoderReplicas(2),
			WithEngineUpdateStrategy(v1beta1.UpdateStrategyInPlaceIfPossible),
			WithDecoderUpdateStrategy(v1beta1.UpdateStrategyInPlaceIfPossible),
			WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
				Policy:     v1beta1.CoordinationPolicyRollingUpdate,
				Pacing: &v1beta1.CoordinationPacing{
					Type:                  v1beta1.CoordinationPacingRatioBalanced,
					RatioTolerancePercent: &tol,
					MaxUnavailable:        &one,
				},
			}),
			WithEngineImage("fake-serving:v1"))
		fix.ISVC.Spec.Engine.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{MaxUnavailable: &one}
		fix.ISVC.Spec.Decoder.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{MaxUnavailable: &one}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		serving := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 6, v1beta1.DecoderComponent: 2}
		revs, pods := settleAndRecord(name, serving)

		pushOneMember(ns.Name, name, v1beta1.EngineComponent, memoryLimitChange)

		Eventually(func(g Gomega) {
			converged(g, name, v1beta1.EngineComponent, serving, revs, v1beta1.DecoderComponent)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		after := memberPodUIDs(Default, ns.Name, name, v1beta1.EngineComponent)
		Expect(after).To(HaveLen(6))
		for podName, uid := range after {
			if before, ok := pods[v1beta1.EngineComponent][podName]; ok && before == uid {
				ginkgo.GinkgoWriter.Printf("engine pod %s was patched in place\n", podName)
			} else {
				ginkgo.GinkgoWriter.Printf("engine pod %s was rebuilt\n", podName)
			}
		}
		expectKeptEveryPod(Default, ns.Name, name, v1beta1.DecoderComponent, pods[v1beta1.DecoderComponent])
	})

	ginkgo.It("a decoder-only change in the RecreatePod batch shape rolls the decoder one at a time and leaves every engine pod in place", func() {
		// Config: the 6:2 RecreatePod shape, engines at a step of three and
		// decoders at a step of one, in one PerComponent rollingUpdate
		// group with maxUnavailable 3. Action: an env change on the decoder
		// alone. Invariants: the push lands; the decoder rolls one pod at a
		// time, so one decoder keeps serving throughout; the engine keeps
		// every pod and is never held, since the batch step counts an
		// unchanged member as promoted; the run closes Completed with the
		// engine pinned at its own revision; no hold is left.
		const name = "gom-batch"
		fix := newBatchStepFixture(ns.Name, name)
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		serving := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 6, v1beta1.DecoderComponent: 2}
		revs, pods := settleAndRecord(name, serving)

		stop := util.StartSampler(suiteCtx, 500*time.Millisecond, func(g Gomega) {
			snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, name)
			if err != nil {
				return
			}
			g.Expect(snap.Serving(v1beta1.DecoderComponent)).To(BeNumerically(">=", 1),
				"the decoder rolls one pod at a time, so one decoder must keep serving")
			g.Expect(snap.Serving(v1beta1.EngineComponent)).To(Equal(6), "the engine is not changed and must keep serving six")
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(ir.Status.RolloutHold).To(BeNil(), "the batch step must not hold the engine, which is promoted on its pin")
		})
		defer stop()

		pushOneMember(ns.Name, name, v1beta1.DecoderComponent, envChange)

		Eventually(func(g Gomega) {
			converged(g, name, v1beta1.DecoderComponent, serving, revs, v1beta1.EngineComponent)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		expectKeptEveryPod(Default, ns.Name, name, v1beta1.EngineComponent, pods[v1beta1.EngineComponent])
	})

	ginkgo.It("a router-only change with the router inside the group rolls the router on its own budget and leaves the pair in place", func() {
		// Config: 2 engines, 2 decoders and 2 routers, all SurgeThenDrain,
		// in one PerComponent rollingUpdate group with maxSurge 1 listing
		// all three. Action: an env change on the router alone.
		// Invariants: the push lands; the router converges on a new
		// revision never holding more than three pods (its own surge
		// budget); engine and decoder keep every pod; the run closes
		// Completed with engine and decoder pinned at their own revisions;
		// no hold is left.
		const name = "gom-router"
		one := intstr.FromInt(1)
		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithEngineReplicas(2), WithDecoderReplicas(2), WithRouter(), WithRouterReplicas(2),
			WithEngineUpdateStrategy(v1beta1.UpdateStrategySurgeThenDrain),
			WithDecoderUpdateStrategy(v1beta1.UpdateStrategySurgeThenDrain),
			WithRouterUpdateStrategy(v1beta1.UpdateStrategySurgeThenDrain),
			WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
				Policy:     v1beta1.CoordinationPolicyRollingUpdate,
				Pacing: &v1beta1.CoordinationPacing{
					Type:     v1beta1.CoordinationPacingPerComponent,
					MaxSurge: &one,
				},
			}),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		serving := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 2}
		revs, pods := settleAndRecord(name, serving)

		stop := util.StartSampler(suiteCtx, 500*time.Millisecond, func(g Gomega) {
			g.Expect(livePods(g, ns.Name, name, v1beta1.RouterComponent)).To(BeNumerically("<=", 3),
				"the router surges one pod at a time on its own budget")
		})
		defer stop()

		pushOneMember(ns.Name, name, v1beta1.RouterComponent, envChange)

		Eventually(func(g Gomega) {
			converged(g, name, v1beta1.RouterComponent, serving, revs, v1beta1.EngineComponent, v1beta1.DecoderComponent)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		expectKeptEveryPod(Default, ns.Name, name, v1beta1.EngineComponent, pods[v1beta1.EngineComponent])
		expectKeptEveryPod(Default, ns.Name, name, v1beta1.DecoderComponent, pods[v1beta1.DecoderComponent])
	})
})
