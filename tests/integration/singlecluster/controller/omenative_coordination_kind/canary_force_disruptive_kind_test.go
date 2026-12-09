package omenative_coordination_kind

import (
	"encoding/json"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/tests/integration/util"
)

// forceMaxDuration is the force's time limit the spec configures: far longer
// than the spec runs, so no force here ends on it.
const forceMaxDuration = "30m"

// A disruptive force (ome.io/rollout-force-mode=Disruptive) drives an open
// canary run to 100% at once. Four engine Instances wait at a manual first
// step, two on each version. The force replaces both version 1 Instances
// together instead of one at a time, the run completes, and OME removes the
// request. A second push is forced and then taken back by removing the mode
// key alone: the force ends as Removed, OME removes the keys it left, the
// replica gets its own update budget back, and the canary carries on from
// its first step with the Instances as they stand. Old Instances the force
// already deleted do not come back, so the run waits on its manual gate and
// does not complete by itself. The admission rules are not
// exercised here: this suite runs no admission webhooks.
var _ = ginkgo.Describe("OMENative disruptive canary force (KIND)", ginkgo.Ordered, func() {
	const name = "canary-force-disruptive"
	var ns *corev1.Namespace

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "canary-force-disruptive-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
		configureForceComplete(forceMaxDuration)
		// The startup delay keeps each new pod NotReady long enough for a
		// poll to see the moment every old pod is gone and the new ones are
		// still coming up.
		fix := newCoordFixture(ns.Name, WithISVCName(name),
			WithoutDecoder(),
			WithEngineReplicas(4),
			WithEngineUpdateStrategy(v1beta1.UpdateStrategyRecreatePod),
			WithEngineStartupDelay(20),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)
	})

	ginkgo.It("holds a manual canary at its first step", func() {
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, name)
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(4)))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		pushForcedRevision(ns.Name, name, "fake-serving:v2", "")
		expectHeldAtFirstStep(ns.Name, name)
	})

	ginkgo.It("replaces every old Instance together, completes the run and removes the request", func() {
		c := freshISVC(Default, ns.Name, name)
		stableHash, canaryHash := forcedUnit(c).StableRevisionHash, forcedUnit(c).CanaryRevisionHash
		runID := v1beta1.ActiveRolloutRunID(c)
		Expect(runID).NotTo(BeEmpty())

		since := eventsSince()
		writeForce(ns.Name, name, runID)

		Eventually(func(g Gomega) {
			f := forcedUnit(freshISVC(g, ns.Name, name)).Forced
			g.Expect(f).NotTo(BeNil())
			g.Expect(f.Mode).To(Equal(v1beta1.CanaryForceDisruptive))
			g.Expect(f.RunID).To(Equal(runID))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The replica releases every Instance under a 100% budget, so both
		// version 1 Instances go at once: a poll sees none left while the
		// version 2 pods that replace them are still coming up.
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			g.Expect(irprojector.IRPartition(ir)).To(Equal(int32(0)))
			s := ir.Spec.Lifecycle.UpdateStrategy
			g.Expect(s).NotTo(BeNil())
			g.Expect(s.Type).To(Equal(v1beta1.UpdateStrategyRecreatePod))
			g.Expect(s.RollingUpdate).NotTo(BeNil())
			g.Expect(s.RollingUpdate.MaxUnavailable.String()).To(Equal("100%"))

			old, newTotal, newReady := 0, 0, 0
			for _, pod := range listOMENativePods(g, ns.Name, name) {
				if pod.DeletionTimestamp != nil {
					continue
				}
				switch pod.Labels[query.LabelRevisionHash] {
				case stableHash:
					old++
				case canaryHash:
					newTotal++
					if podIsReady(&pod) {
						newReady++
					}
				}
			}
			g.Expect(old).To(Equal(0), "every version 1 pod is gone")
			g.Expect(newTotal).To(Equal(4), "every version 2 pod exists")
			g.Expect(newReady).To(BeNumerically("<", 4), "seen before every version 2 pod is Ready")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, name)
			cs := forcedUnit(c)
			g.Expect(cs.Forced.Running()).To(BeFalse())
			g.Expect(cs.Forced.EndReason).To(Equal(v1beta1.CanaryForceCompleted))
			g.Expect(c.Status.Components[v1beta1.EngineComponent].RolloutPhase).To(Equal(v1beta1.RolloutPhaseStable))
			for _, key := range []string{constants.RolloutForceModeAnnotation, constants.RolloutForceRunAnnotation, constants.RolloutForceReasonAnnotation} {
				g.Expect(c.Annotations).NotTo(HaveKey(key), "the controller removes %s once the force ends", key)
			}
			ready := 0
			for _, pod := range listOMENativePods(g, ns.Name, name) {
				if pod.DeletionTimestamp == nil && pod.Labels[query.LabelRevisionHash] == canaryHash && podIsReady(&pod) {
					ready++
				}
			}
			g.Expect(ready).To(Equal(4))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Expect(eventsRecorded(ns.Name, name, canary.EventReasonRolloutForceStarted, since)).To(HaveLen(1))
		ended := eventsRecorded(ns.Name, name, canary.EventReasonRolloutForceEnded, since)
		Expect(ended).To(HaveLen(1))
		Expect(ended[0]).To(ContainSubstring(string(v1beta1.CanaryForceCompleted)))
	})

	ginkgo.It("ends a force when only the mode key is removed, and the canary carries on from its step", func() {
		// The suite loads two images, so the second push changes an
		// environment variable to make a new revision.
		pushForcedRevision(ns.Name, name, "fake-serving:v2", "second")
		expectHeldAtFirstStep(ns.Name, name)
		runID := v1beta1.ActiveRolloutRunID(freshISVC(Default, ns.Name, name))
		Expect(runID).NotTo(BeEmpty())

		since := eventsSince()
		writeForce(ns.Name, name, runID)
		Eventually(func(g Gomega) {
			f := forcedUnit(freshISVC(g, ns.Name, name)).Forced
			g.Expect(f.Running()).To(BeTrue())
			g.Expect(f.RunID).To(Equal(runID))
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			delete(cur.Annotations, constants.RolloutForceModeAnnotation)
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, name)
			cs := forcedUnit(c)
			g.Expect(cs.Forced.Running()).To(BeFalse())
			g.Expect(cs.Forced.EndReason).To(Equal(v1beta1.CanaryForceEndedByRemoval))
			g.Expect(c.Annotations).NotTo(HaveKey(constants.RolloutForceRunAnnotation), "the run key left behind is removed")
			g.Expect(c.Annotations).NotTo(HaveKey(constants.RolloutForceReasonAnnotation), "the reason left behind is removed")
			g.Expect(cs.CurrentStep).To(Equal(int32(0)), "the canary returns to the step it was on")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ended := eventsRecorded(ns.Name, name, canary.EventReasonRolloutForceEnded, since)
		Expect(ended).To(HaveLen(1))
		Expect(ended[0]).To(ContainSubstring(string(v1beta1.CanaryForceEndedByRemoval)))

		// The force no longer drives the replica: the 100% budget is gone,
		// and the canary holds its first step under its manual gate.
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent)
			if s := ir.Spec.Lifecycle.UpdateStrategy; s != nil && s.RollingUpdate != nil && s.RollingUpdate.MaxUnavailable != nil {
				g.Expect(s.RollingUpdate.MaxUnavailable.String()).NotTo(Equal("100%"), "the force's budget is gone")
			}
			c := freshISVC(g, ns.Name, name)
			g.Expect(c.Status.Components[v1beta1.EngineComponent].RolloutPhase).To(Equal(v1beta1.RolloutPhasePaused))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		Consistently(func(g Gomega) {
			c := freshISVC(g, ns.Name, name)
			g.Expect(forcedUnit(c).CurrentStep).To(Equal(int32(0)), "a removed force does not complete the run")
			g.Expect(c.Status.Components[v1beta1.EngineComponent].RolloutPhase).To(Equal(v1beta1.RolloutPhasePaused))
		}, kindSteadyStateWindow, kindPollInterval).Should(Succeed())
	})
})

// forcedUnit is the engine's canary record.
func forcedUnit(c *v1beta1.InferenceService) *v1beta1.CanaryStatus {
	cs := rollout.CanaryStatusFor(&c.Status, v1beta1.EngineComponent)
	Expect(cs).NotTo(BeNil(), "the engine has a canary record")
	return cs
}

// pushForcedRevision sets a manual two-step canary on the engine and pushes
// image, with the environment variable FORCE_SPEC_PUSH set to push when it is
// not empty; the new revision opens a new rollout run.
func pushForcedRevision(namespace, name, image, push string) {
	Eventually(func(g Gomega) {
		cur := freshISVC(g, namespace, name)
		cur.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
				{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
				{Capacity: intstr.FromString("100%"), Traffic: 100},
			}},
		}}}
		container := &cur.Spec.Engine.PodSpec.Containers[0]
		container.Image = image
		if push != "" {
			container.Env = append(container.Env, corev1.EnvVar{Name: "FORCE_SPEC_PUSH", Value: push})
		}
		g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
}

// expectHeldAtFirstStep waits until the canary serves its first step's
// split under its manual gate: two Instances on each version.
func expectHeldAtFirstStep(namespace, name string) {
	Eventually(func(g Gomega) {
		c := freshISVC(g, namespace, name)
		cs := rollout.CanaryStatusFor(&c.Status, v1beta1.EngineComponent)
		g.Expect(cs).NotTo(BeNil())
		g.Expect(cs.CanaryRevisionHash).NotTo(BeEmpty())
		g.Expect(cs.CurrentStep).To(Equal(int32(0)))
		g.Expect(c.Status.Components[v1beta1.EngineComponent].RolloutPhase).To(Equal(v1beta1.RolloutPhasePaused))
		g.Expect(v1beta1.ActiveRolloutRunID(c)).NotTo(BeEmpty())
		expectIRStagedAt(g, namespace, name, v1beta1.EngineComponent, 2)
	}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
}

// writeForce asks for a disruptive force on runID.
func writeForce(namespace, name, runID string) {
	Eventually(func(g Gomega) {
		cur := freshISVC(g, namespace, name)
		if cur.Annotations == nil {
			cur.Annotations = map[string]string{}
		}
		cur.Annotations[constants.RolloutForceModeAnnotation] = constants.RolloutForceModeDisruptive
		cur.Annotations[constants.RolloutForceRunAnnotation] = runID
		cur.Annotations[constants.RolloutForceReasonAnnotation] = "version 1 fails every request"
		g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
}

// configureForceComplete sets rollout.forceComplete.maxDuration in the
// suite's inferenceservice-config, keeping the rest of the rollout block, and
// restores the block when the spec ends. The manager reads the block on every
// pass, so the change applies on the next reconcile.
func configureForceComplete(maxDuration string) {
	key := client.ObjectKey{Namespace: constants.OMENamespace, Name: constants.InferenceServiceConfigMapName}
	cm := &corev1.ConfigMap{}
	Expect(k8sClient.Get(suiteCtx, key, cm)).To(Succeed(), "read inferenceservice-config")
	prev, hadPrev := cm.Data[controllerconfig.RolloutConfigName]

	block := map[string]any{}
	if prev != "" {
		Expect(json.Unmarshal([]byte(prev), &block)).To(Succeed(), "parse the rollout block")
	}
	block["forceComplete"] = map[string]string{"maxDuration": maxDuration}
	next, err := json.Marshal(block)
	Expect(err).NotTo(HaveOccurred())

	set := func(value string, remove bool) {
		Eventually(func(g Gomega) {
			fresh := &corev1.ConfigMap{}
			g.Expect(k8sClient.Get(suiteCtx, key, fresh)).To(Succeed())
			if fresh.Data == nil {
				fresh.Data = map[string]string{}
			}
			if remove {
				delete(fresh.Data, controllerconfig.RolloutConfigName)
			} else {
				fresh.Data[controllerconfig.RolloutConfigName] = value
			}
			g.Expect(k8sClient.Update(suiteCtx, fresh)).To(Succeed())
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed(),
			"patch inferenceservice-config rollout key")
	}
	set(string(next), false)
	ginkgo.DeferCleanup(func() { set(prev, !hadPrev) })
}
