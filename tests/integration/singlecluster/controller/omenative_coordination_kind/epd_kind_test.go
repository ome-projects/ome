package omenative_coordination_kind

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/util"
)

// Behavior — EPD encoder pods and per-revision peer endpoints.
//
// An encoder-prefill-decode service runs the encoder as its own pod set,
// labelled component=encoder, beside the engine (prefill) and the decoder.
// Every pod carries OME_<PEER>_ENDPOINT for each other declared role and
// OME_<PEER>_REVISION_ENDPOINT naming the per-revision Service of the peer
// revision it pairs with: a pod minted for its role's roll target pairs with
// each peer's roll target, a pod minted earlier with the peer revision that
// was current when it rendered. The named Service exists while the pod does
// and selects pods of that one peer revision only.
var _ = ginkgo.Describe("behavior — EPD encoder peers", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "epd-peer-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	targetHash := func(g Gomega, isvcName string, component v1beta1.ComponentType) string {
		ir := freshInferenceReplica(g, ns.Name, isvcName, component)
		g.Expect(ir.Status.UpdateRevision).NotTo(BeEmpty(), "%s IR must report its roll target", component)
		return query.RevisionFromName(ir.Status.UpdateRevision).Hash()
	}
	envOf := func(ctr corev1.Container, name string) (string, bool) {
		for _, e := range ctr.Env {
			if e.Name == name {
				return e.Value, true
			}
		}
		return "", false
	}

	// assertPeers checks every pod of `component`: for each peer in
	// `pairing`, the pod's own revision hash maps to the peer revision hash
	// the pod must name, and each container carries both endpoint forms of
	// that peer. For pods whose own hash is in `serviceRequired` the named
	// per-revision Service must exist and select only that peer revision.
	// `absent` names roles whose variables must not appear at all.
	assertPeers := func(g Gomega, isvcName string, component v1beta1.ComponentType,
		pairing map[v1beta1.ComponentType]map[string]string, serviceRequired map[string]bool, absent ...v1beta1.ComponentType) {
		clusterDomain := configuredClusterDomain(g)
		seen := 0
		for _, pod := range listOMENativePods(g, ns.Name, isvcName) {
			if pod.Labels[constants.OMEComponentLabel] != string(component) {
				continue
			}
			seen++
			own := pod.Labels[query.LabelRevisionHash]
			for peer, byOwn := range pairing {
				want, known := byOwn[own]
				g.Expect(known).To(BeTrue(), "%s pod %s carries revision %q outside the expected set %v", component, pod.Name, own, byOwn)
				expected := coordination.BuildPeerEndpointEnv(isvcName, isvcName, ns.Name, clusterDomain, peer, want)
				for _, ctr := range pod.Spec.Containers {
					got, ok := envOf(ctr, expected.RevisionName)
					g.Expect(ok).To(BeTrue(), "pod %s container %s must carry %s", pod.Name, ctr.Name, expected.RevisionName)
					g.Expect(got).To(Equal(expected.RevisionValue), "pod %s (revision %s) must pair with %s revision %s", pod.Name, own, peer, want)
					generic, ok := envOf(ctr, expected.GenericName)
					g.Expect(ok).To(BeTrue(), "pod %s container %s must carry %s", pod.Name, ctr.Name, expected.GenericName)
					g.Expect(generic).To(Equal(expected.GenericValue))
				}
				if !serviceRequired[own] {
					continue
				}
				svc := &corev1.Service{}
				svcName := coordination.PerRevisionServiceName(isvcName, peer, want)
				g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: svcName}, svc)).
					To(Succeed(), "Service %s named by pod %s must exist while the pod does", svcName, pod.Name)
				g.Expect(svc.Spec.Selector).To(HaveKeyWithValue(constants.OMEComponentLabel, string(peer)))
				g.Expect(svc.Spec.Selector).To(HaveKeyWithValue(query.LabelRevisionHash, want),
					"Service %s must select only %s pods of revision %s", svcName, peer, want)
			}
			for _, role := range absent {
				missing := coordination.BuildPeerEndpointEnv(isvcName, isvcName, ns.Name, clusterDomain, role, "")
				for _, ctr := range pod.Spec.Containers {
					_, ok := envOf(ctr, missing.GenericName)
					g.Expect(ok).To(BeFalse(), "pod %s must not name the undeclared %s", pod.Name, role)
				}
			}
		}
		g.Expect(seen).To(BeNumerically(">", 0), "no %s pods observed", component)
	}

	serving := func(g Gomega, isvcName string, want map[v1beta1.ComponentType]int32) {
		c := freshISVC(g, ns.Name, isvcName)
		g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
		g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
		g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).To(Equal(v1beta1.CoordinationPhaseIdle))
		for component, n := range want {
			g.Expect(c.Status.Components[component].Lifecycle).NotTo(BeNil(), "%s has no lifecycle status", component)
			g.Expect(c.Status.Components[component].Lifecycle.ServingReplicas).To(Equal(n), "%s serving replicas", component)
		}
	}

	ginkgo.It("E+P+D: every role names the others, and each pod pairs with its own revision's peers through a roll of all three", func() {
		// Config: 2 encoders, 2 engines and 2 decoders in one blueGreen group.
		// Action: change all three images in one update.
		// Invariants: v1 pods name v1 peers and v2 pods v2 peers at every
		// sample; the named per-revision Services exist; the encoder reports
		// EncoderReady; convergence leaves every pod on v2.
		const isvcName = "epd-peer"
		fix := newCoordFixture(ns.Name, WithISVCName(isvcName),
			WithEngineReplicas(2),
			WithDecoderReplicas(2),
			WithEncoderReplicas(2),
			WithBlueGreenGroup(v1beta1.EncoderComponent, v1beta1.EngineComponent, v1beta1.DecoderComponent),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		all := map[v1beta1.ComponentType]int32{v1beta1.EncoderComponent: 2, v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2}
		Eventually(func(g Gomega) {
			serving(g, isvcName, all)
			c := freshISVC(g, ns.Name, isvcName)
			cond := c.Status.GetCondition(v1beta1.EncoderReady)
			g.Expect(cond).NotTo(BeNil(), "the encoder must report EncoderReady")
			g.Expect(cond.Status).To(Equal(corev1.ConditionTrue))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		v1 := map[v1beta1.ComponentType]string{}
		Eventually(func(g Gomega) {
			for c := range all {
				v1[c] = targetHash(g, isvcName, c)
			}
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// pairs maps a role's own revision hashes onto each peer's.
		pairs := func(revs ...map[v1beta1.ComponentType]string) map[v1beta1.ComponentType]map[v1beta1.ComponentType]map[string]string {
			out := map[v1beta1.ComponentType]map[v1beta1.ComponentType]map[string]string{}
			for self := range all {
				out[self] = map[v1beta1.ComponentType]map[string]string{}
				for peer := range all {
					if peer == self {
						continue
					}
					out[self][peer] = map[string]string{}
					for _, rev := range revs {
						out[self][peer][rev[self]] = rev[peer]
					}
				}
			}
			return out
		}

		ginkgo.By("v1 pods of every role name the v1 revision of each other role; encoder pods carry component=encoder")
		Eventually(func(g Gomega) {
			p := pairs(v1)
			for self := range all {
				assertPeers(g, isvcName, self, p[self], map[string]bool{v1[self]: true})
			}
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("changing all three images in one update")
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Decoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Encoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		v2 := map[v1beta1.ComponentType]string{}
		Eventually(func(g Gomega) {
			for c := range all {
				v2[c] = targetHash(g, isvcName, c)
				g.Expect(v2[c]).NotTo(Equal(v1[c]), "%s roll target must move", c)
			}
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("throughout the roll every pod names its own revision's peers; v2 pods find their peer Services present")
		Consistently(func(g Gomega) {
			p := pairs(v1, v2)
			for self := range all {
				assertPeers(g, isvcName, self, p[self], map[string]bool{v2[self]: true})
			}
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("after convergence every pod is on v2 and names v2 peers")
		Eventually(func(g Gomega) {
			serving(g, isvcName, all)
			p := pairs(v2)
			for self := range all {
				assertPeers(g, isvcName, self, p[self], map[string]bool{v2[self]: true})
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("E+P: engine pods name the encoder and encoder pods the engine, with no decoder variable anywhere", func() {
		const isvcName = "epd-ep"
		fix := newCoordFixture(ns.Name, WithISVCName(isvcName),
			WithoutDecoder(),
			WithEncoder(),
			WithBlueGreenGroup(v1beta1.EncoderComponent, v1beta1.EngineComponent),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		Eventually(func(g Gomega) {
			serving(g, isvcName, map[v1beta1.ComponentType]int32{v1beta1.EncoderComponent: 1, v1beta1.EngineComponent: 1})
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			encoder, engine := targetHash(g, isvcName, v1beta1.EncoderComponent), targetHash(g, isvcName, v1beta1.EngineComponent)
			assertPeers(g, isvcName, v1beta1.EngineComponent,
				map[v1beta1.ComponentType]map[string]string{v1beta1.EncoderComponent: {engine: encoder}},
				map[string]bool{engine: true}, v1beta1.DecoderComponent)
			assertPeers(g, isvcName, v1beta1.EncoderComponent,
				map[v1beta1.ComponentType]map[string]string{v1beta1.EngineComponent: {encoder: engine}},
				map[string]bool{encoder: true}, v1beta1.DecoderComponent)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})
