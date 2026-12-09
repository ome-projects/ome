package omenative_coordination_kind

import (
	"strings"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// Behavior — EPD rollouts over single-role groups.
//
// An encoder-prefill-decode service rolls its roles one at a time when it
// declares one single-role blueGreen group per role: the groups [decoder],
// [engine], [encoder] collapse into one Sequential chain that finishes each
// role before the next starts. A change to the encoder alone rolls only the
// encoder: the engine and the decoder keep their revisions.
var _ = ginkgo.Describe("behavior — EPD single-role group rollouts", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "epd-bg-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	roles := []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent, v1beta1.EncoderComponent}

	ginkgo.It("groups [decoder], [engine], [encoder] roll decoder, then engine, then encoder", func() {
		const isvcName = "epd-seq"
		fix := newCoordFixture(ns.Name, WithISVCName(isvcName),
			WithStartupDelay(10),
			WithEncoder(),
			WithSequentialGroup(v1beta1.DecoderComponent, v1beta1.EngineComponent, v1beta1.EncoderComponent),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		v1 := map[v1beta1.ComponentType]string{}
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, isvcName)
			for _, comp := range roles {
				cs := c.Status.Components[comp]
				g.Expect(cs.Lifecycle).NotTo(BeNil(), "Component %s missing OMENative status", comp)
				g.Expect(cs.Lifecycle.ServingReplicas).To(BeNumerically(">=", 1), "Component %s must serve before the change", comp)
				g.Expect(cs.Lifecycle.CurrentRevision).NotTo(BeEmpty(), "Component %s CurrentRevision must be promoted", comp)
				v1[comp] = cs.Lifecycle.CurrentRevision
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The chain shows as two windows: the decoder off v1 while the engine
		// and the encoder are on it, then the engine off v1 while the encoder
		// is on it.
		sawDecoderDoneFirst, sawEngineDoneBeforeEncoder := false, false
		stop := util.StartSampler(suiteCtx, kindPollInterval, func(_ Gomega) {
			c := &v1beta1.InferenceService{}
			if err := k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: isvcName}, c); err != nil {
				return
			}
			d := c.Status.Components[v1beta1.DecoderComponent].Lifecycle
			e := c.Status.Components[v1beta1.EngineComponent].Lifecycle
			x := c.Status.Components[v1beta1.EncoderComponent].Lifecycle
			if d == nil || e == nil || x == nil {
				return
			}
			if d.CurrentRevision != v1[v1beta1.DecoderComponent] &&
				e.CurrentRevision == v1[v1beta1.EngineComponent] &&
				x.CurrentRevision == v1[v1beta1.EncoderComponent] {
				sawDecoderDoneFirst = true
			}
			if e.CurrentRevision != v1[v1beta1.EngineComponent] && x.CurrentRevision == v1[v1beta1.EncoderComponent] {
				sawEngineDoneBeforeEncoder = true
			}
		})
		defer stop()

		ginkgo.By("changing all three images in one update")
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Decoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Encoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, isvcName)
			for _, comp := range roles {
				cs := c.Status.Components[comp]
				g.Expect(cs.Lifecycle).NotTo(BeNil())
				g.Expect(cs.Lifecycle.CurrentRevision).NotTo(Equal(v1[comp]), "%s CurrentRevision must advance off v1", comp)
			}
			g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
			g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
			g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).To(Equal(v1beta1.CoordinationPhaseIdle),
				"the chained rollout must finish and return to Idle")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		stop()

		Expect(sawDecoderDoneFirst).To(BeTrue(),
			"never observed the decoder off v1 while the engine and the encoder were on it: the decoder did not roll first")
		Expect(sawEngineDoneBeforeEncoder).To(BeTrue(),
			"never observed the engine off v1 while the encoder was on it: the engine did not roll before the encoder")
	})

	ginkgo.It("an encoder-only image change mints a new encoder revision and leaves the engine and decoder revisions alone", func() {
		const isvcName = "epd-enc-only"
		fix := newCoordFixture(ns.Name, WithISVCName(isvcName),
			WithEncoder(),
			WithSequentialGroup(v1beta1.DecoderComponent, v1beta1.EngineComponent, v1beta1.EncoderComponent),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		revisionsOf := func(g Gomega) map[v1beta1.ComponentType][]string {
			crs := &appsv1.ControllerRevisionList{}
			g.Expect(k8sClient.List(suiteCtx, crs,
				client.InNamespace(ns.Name),
				client.MatchingLabels{util.LabelManagedByKey: util.ManagedByOMENativeValue},
			)).To(Succeed())
			out := map[v1beta1.ComponentType][]string{}
			for _, cr := range crs.Items {
				for _, comp := range roles {
					if strings.HasPrefix(cr.Name, isvcName+"-"+string(comp)+"-") {
						out[comp] = append(out[comp], cr.Name)
					}
				}
			}
			return out
		}

		var initial map[v1beta1.ComponentType][]string
		Eventually(func(g Gomega) {
			initial = revisionsOf(g)
			for _, comp := range roles {
				g.Expect(initial[comp]).To(HaveLen(1), "expected one ControllerRevision for %s before any change; got %v", comp, initial[comp])
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("changing only the encoder image")
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			cur.Spec.Encoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			now := revisionsOf(g)
			g.Expect(len(now[v1beta1.EncoderComponent])).To(BeNumerically(">=", 2),
				"the encoder change must mint a second encoder ControllerRevision; got %v", now[v1beta1.EncoderComponent])
			g.Expect(now[v1beta1.EngineComponent]).To(Equal(initial[v1beta1.EngineComponent]), "the engine must keep its revision")
			g.Expect(now[v1beta1.DecoderComponent]).To(Equal(initial[v1beta1.DecoderComponent]), "the decoder must keep its revision")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})
