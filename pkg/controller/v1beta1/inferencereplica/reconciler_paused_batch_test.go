package inferencereplica

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// pausedTwelveEight pauses a group of 12 prefill and 8 decode Instances that updates decoders first.
// The caller sets how many new decoders serve and the prefill replica's last hold.
func pausedTwelveEight(t *testing.T, newDecoders int32, hold *v1beta1.RolloutHold) (*Reconciler, client.Client, client.ObjectKey) {
	t.Helper()
	tenPercent := &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type:          v1beta1.UpdateStrategyRecreatePod,
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: ptr.To(intstr.FromString("10%"))},
	}}
	engine := baselineIR("llama-engine", "default", 12)
	engine.Spec.Lifecycle = tenPercent
	target := targetRevisionNameFor(t, engine)
	engine.Status.CurrentRevision = "llama-engine-prior"
	engine.Status.ObservedGeneration = 1
	engine.Status.Replicas, engine.Status.ReadyReplicas, engine.Status.ServingReplicas = 12, 12, 12
	if hold != nil {
		engine.Status.UpdateRevision = target
		hold.Target = target
		engine.Status.RolloutHold = hold
	}
	objs := []client.Object{}
	for idx := int32(0); idx < 12; idx++ {
		engine.Status.InstanceStatuses = append(engine.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: idx, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "llama-engine-prior",
			PodCount: 1, ServingPodCount: 1,
		})
		pod := podForIR(engine, idx, "default", 0, true, true)
		objs = append(objs, pod, sliceForIRPod(engine, pod, true))
	}

	decoder := baselineIR("llama-decoder", "default", 8)
	decoder.Spec.Component = v1beta1.DecoderComponent
	decoder.Spec.Lifecycle = tenPercent
	decoder.Status.CurrentRevision = "llama-decoder-prior"
	decoder.Status.UpdateRevision = "llama-decoder-target"
	decoder.Status.ObservedGeneration = 1
	decoder.Status.Replicas, decoder.Status.ReadyReplicas, decoder.Status.ServingReplicas = 8, 8, 8
	decoder.Status.UpdatedReplicas, decoder.Status.UpdatedReadyReplicas = newDecoders, newDecoders
	for idx := int32(0); idx < 8; idx++ {
		running := "llama-decoder-prior"
		if idx < newDecoders {
			running = decoder.Status.UpdateRevision
		}
		decoder.Status.InstanceStatuses = append(decoder.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: idx, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: running, PodCount: 1, ServingPodCount: 1,
		})
	}

	parent := withRecordedRun(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: "llama", Namespace: "default", Generation: 1,
			Annotations: map[string]string{constants.PausedRolloutAnnotation: "true"},
		},
		Spec: v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			RollingUpdate: &v1beta1.GroupRollingUpdate{MaxUnavailable: ptr.To(intstr.FromString("10%"))},
			MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(20))},
		}}}},
	})
	// The run records both sides moving to a new revision, as the service controller records a push.
	parent.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: query.RevisionHashFromControllerRevisionName(target), StableRevision: "prior"},
		{Component: v1beta1.DecoderComponent, Revision: query.RevisionHashFromControllerRevisionName(decoder.Status.UpdateRevision), StableRevision: "prior"},
	}
	objs = append(objs, engine, decoder, parent)
	r, c := newReconciler(t, objs...)
	withLifecycleConfig(r, `{"prefillDecodeRoll":{"keepRatio":true,"firstSide":"decoder"}}`)
	return r, c, client.ObjectKeyFromObject(engine)
}

// startedPrefillIndexes lists the prefill Instances with an update attempt
// open.
func startedPrefillIndexes(ir *v1beta1.InferenceReplica) []int32 {
	var out []int32
	for idx := int32(0); idx < 12; idx++ {
		if row := statusByIndex(ir.Status.InstanceStatuses, idx); row != nil && row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationUpdate {
			out = append(out, idx)
		}
	}
	return out
}

// After the first new decoder serves, two prefill starts finish the batch.
// The next pass must keep batch 2 waiting.
func TestReconcile_PausedRollFinishesTheBatchItsGroupHadBegun(t *testing.T) {
	r, c, key := pausedTwelveEight(t, 1, nil)
	got := reconcileIR(t, r, c, key, "the prefill side's pass under the pause")
	if started := startedPrefillIndexes(got); len(started) != 2 || started[0] != 0 || started[1] != 1 {
		t.Fatalf("the pause landed after the first new decoder served, so the prefill's half of batch 1 (two Instances) opens under it and nothing more; got starts on %v", started)
	}
	got = reconcileIR(t, r, c, key, "the next pass under the pause")
	if started := startedPrefillIndexes(got); len(started) != 2 {
		t.Fatalf("with batch 1's prefill half open nothing of batch 2 starts under the pause; got starts on %v", started)
	}
}

// When the pause arrives before any start, the earlier budget hold is stale.
func TestReconcile_PausedRollClearsTheHoldWrittenBeforeThePause(t *testing.T) {
	hold := &v1beta1.RolloutHold{
		Gate:   v1beta1.RolloutHoldGateBudget,
		Reason: "unavailable budget 2 exhausted (current 2, in-flight 0, would become 3)",
		Since:  metav1.Now(),
	}
	r, c, key := pausedTwelveEight(t, 0, hold)
	got := reconcileIR(t, r, c, key, "the prefill side's pass under the pause")
	if started := startedPrefillIndexes(got); len(started) != 0 {
		t.Fatalf("with nothing started before the pause no batch is open, so nothing starts under it; got starts on %v", started)
	}
	if got.Status.RolloutHold != nil {
		t.Fatalf("the hold written before the pause must clear on the first paused pass, the pause being the roll's hold; got %+v", got.Status.RolloutHold)
	}
}
