package isvcreplay_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

type batchOrderRecoveries struct {
	replica  types.UID
	previous string
	target   string
	// Each entry follows one outage. Its value says the current attempt already filled a place.
	placed map[int32]bool
}

// The previous replica status and its pods show which instances were down when this push arrived.
func batchOrderDownAtPush(before replay.TickView, c v1beta1.ComponentType, now *v1beta1.InferenceReplica) *batchOrderRecoveries {
	ir := before.Replicas[c]
	if ir == nil || now == nil || ir.UID == "" || ir.UID != now.UID {
		return nil
	}
	previous, target := ir.Status.UpdateRevision, now.Status.UpdateRevision
	if previous == "" || target == "" || previous == target {
		return nil
	}
	rows, err := lossRows(ir)
	if err != nil {
		return nil
	}
	pods := batchOrderPods(before.Pods[c], batchOrderHash(previous))
	out := &batchOrderRecoveries{replica: ir.UID, previous: previous, target: target, placed: map[int32]bool{}}
	for _, row := range rows {
		instance := pods[row.Index]
		if row.ServingPodCount == 0 && instance.oldServing+instance.newServing == 0 && batchOrderNeedsRecovery(row, previous) {
			out.placed[row.Index] = false
		}
	}
	return out
}

func batchOrderNeedsRecovery(row v1beta1.OMENativeInstanceStatus, previous string) bool {
	op := row.Operation
	if op != nil && op.Type != v1beta1.InstanceOperationUpdate {
		return op.Type == v1beta1.InstanceOperationCreate || op.Type == v1beta1.InstanceOperationRestart
	}
	if op != nil && op.TargetRevision != previous && op.TargetRevision != batchOrderHash(previous) {
		return false
	}
	status := v1beta1convert.InstanceStatusToWorkload(row)
	return workloadtypes.FreshStartOnUnservingRow(&status)
}

// A stopped update on the old version occupies no place on the new one. Its first accepted update
// or completed rebuild counts once. An old pod that serves again needs the ordinary start check.
func (r *batchOrderRecoveries) read(ir *v1beta1.InferenceReplica, side *batchOrderSide) map[int32]bool {
	if r == nil || len(r.placed) == 0 {
		return nil
	}
	previous := r.placed
	r.placed = nil
	if ir == nil || ir.UID != r.replica || ir.Status.UpdateRevision != r.target ||
		side.target != batchOrderHash(r.target) || side.kind != batchOrderRebuilds {
		return nil
	}
	rows, err := lossRows(ir)
	if err != nil {
		return nil
	}
	r.placed = map[int32]bool{}
	starts := map[int32]bool{}
	for _, row := range rows {
		i := row.Index
		alreadyPlaced, tracked := previous[i]
		if !tracked || side.instances[i].oldServing > 0 {
			continue
		}
		promoted, opened := batchRowAttempt(row, ir.Status.UpdateRevision, side.target, ir.Status.RetryBlocks)
		if promoted || opened {
			if !alreadyPlaced {
				starts[i] = true
			}
			if !promoted || !side.instances[i].servesNew() {
				r.placed[i] = true
			}
			continue
		}
		if row.ServingPodCount == 0 && (alreadyPlaced || batchOrderNeedsRecovery(row, r.previous) || batchOrderNeedsRecovery(row, r.target)) {
			starts[i] = false
			r.placed[i] = alreadyPlaced && !batchOrderNeedsRecovery(row, r.target)
		}
	}
	return starts
}

func TestBatchOrderCountsAnEndedRecoveryForItsRecordedVersion(t *testing.T) {
	const c = v1beta1.EngineComponent
	const old, broken, fixed = "prefill-v1", "prefill-v2", "prefill-v3"
	failed := recoveryReplica(broken, v1beta1.OMENativeInstanceFailed, old, workloadtypes.UpdateStepParked)
	before := replay.TickView{Replicas: map[v1beta1.ComponentType]*v1beta1.InferenceReplica{c: failed}}
	open := recoveryReplica(fixed, v1beta1.OMENativeInstanceUpdating, old, workloadtypes.UpdateStepDrain)
	for _, record := range []string{"", broken, fixed} {
		t.Run("retry-"+record, func(t *testing.T) {
			finished := open.DeepCopy()
			status := irstatustest.LogicalStatus([]v1beta1.OMENativeInstanceStatus{{
				Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: old, TargetRevision: fixed,
			}})
			status.CurrentRevision, status.UpdateRevision = old, fixed
			if record != "" {
				status.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: record, State: v1beta1.RetryBlockBackoff}}
			}
			finished.Status = *status
			w := newBatchOrderWatch(nil)
			side := batchOrderSide{component: c, desired: 1, target: batchOrderHash(fixed),
				counts: true, kind: batchOrderRebuilds, step: 1, marks: []int32{1}}
			w.beginAfresh(&side)
			recovery := batchOrderDownAtPush(before, c, open)
			for pass, ir := range []*v1beta1.InferenceReplica{open, finished, open} {
				next := side
				next.recoveryStarts = recovery.read(ir, &next)
				w.countTheStarts(&next, []*batchOrderSide{&next}, false)
				_, placed := w.placed[c][0]
				if want := pass != 1 || record == fixed; placed != want {
					t.Fatalf("pass %d: recovery on %s fills a place = %t, want %t with retry for %q", pass+1, fixed, placed, want, record)
				}
			}
		})
	}
}

func TestBatchOrderRecoveryNeedsTheSameUnavailableInstance(t *testing.T) {
	const c = v1beta1.EngineComponent
	const old, broken, fixed = "prefill-v1", "prefill-v2", "prefill-v3"
	failed := recoveryReplica(broken, v1beta1.OMENativeInstanceFailed, old, workloadtypes.UpdateStepParked)
	before := replay.TickView{Replicas: map[v1beta1.ComponentType]*v1beta1.InferenceReplica{c: failed}}
	fresh := recoveryReplica(fixed, v1beta1.OMENativeInstanceUpdating, old, workloadtypes.UpdateStepDrain)
	side := &batchOrderSide{component: c, kind: batchOrderRebuilds, target: batchOrderHash(fixed)}
	for _, tc := range []struct {
		name   string
		change func(*v1beta1.InferenceReplica, *batchOrderSide)
	}{
		{"another replica", func(ir *v1beta1.InferenceReplica, _ *batchOrderSide) { ir.UID = "other" }},
		{"another push", func(ir *v1beta1.InferenceReplica, _ *batchOrderSide) { ir.Status.UpdateRevision = "prefill-v4" }},
		{"another push with its own update", func(ir *v1beta1.InferenceReplica, _ *batchOrderSide) {
			ir.Status = recoveryReplica("prefill-v4", v1beta1.OMENativeInstanceUpdating, old, workloadtypes.UpdateStepDrain).Status
		}},
		{"old pod serves again", func(_ *v1beta1.InferenceReplica, s *batchOrderSide) {
			s.instances = map[int32]batchOrderInstance{0: {oldPods: 1, oldServing: 1}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			waiting := batchOrderDownAtPush(before, c, fresh)
			ir, changed := fresh.DeepCopy(), *side
			tc.change(ir, &changed)
			if _, excused := waiting.read(ir, &changed)[0]; excused {
				t.Fatal("the new start must take the ordinary batch check")
			}
			if _, excused := waiting.read(fresh, side)[0]; excused {
				t.Fatal("a later start inherited the earlier outage")
			}
		})
	}
	waiting := batchOrderDownAtPush(before, c, fresh)
	if got := waiting.read(fresh, side); len(got) != 1 || !got[0] {
		t.Fatalf("one accepted recovery must fill exactly one place, got %v", got)
	}
	if got := waiting.read(fresh, side); len(got) != 0 {
		t.Fatalf("the same recovery earned credit a second time: %v", got)
	}
}

func recoveryReplica(target string, phase v1beta1.OMENativeInstancePhase, running, step string) *v1beta1.InferenceReplica {
	status := irstatustest.LogicalStatus([]v1beta1.OMENativeInstanceStatus{{
		Index: 0, Phase: phase, RunningRevision: running,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, TargetRevision: target, Step: step},
	}})
	status.CurrentRevision, status.UpdateRevision = running, target
	return &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{UID: "prefill"}, Status: *status}
}

func TestBatchOrderWaitsForADecoderStillBuildingItsPod(t *testing.T) {
	const decoder = v1beta1.DecoderComponent
	const old, broken, fixed = "decoder-v1", "decoder-v2", "decoder-v3"
	building := func(target string) *v1beta1.InferenceReplica {
		status := irstatustest.LogicalStatus([]v1beta1.OMENativeInstanceStatus{{
			Phase: v1beta1.OMENativeInstanceCreating, RunningRevision: old,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate, TargetRevision: target},
		}})
		status.UpdateRevision = target
		return &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{UID: "decoder"}, Status: *status}
	}
	before := replay.TickView{Replicas: map[v1beta1.ComponentType]*v1beta1.InferenceReplica{decoder: building(broken)}}
	current := building(fixed)
	recovery := batchOrderDownAtPush(before, decoder, current)
	watch := newBatchOrderWatch(nil)
	watch.protocol = true
	watch.gate = nil
	served := batchOrderInstance{newPods: 1, newServing: 1}
	oldPod := batchOrderInstance{oldPods: 1, oldServing: 1}
	for tick := 1; tick <= 2; tick++ {
		pre := &batchOrderSide{component: v1beta1.EngineComponent, counts: true, desired: 4,
			kind: batchOrderRebuilds, marks: []int32{2, 4}, step: 2,
			instances: map[int32]batchOrderInstance{0: served, 1: served, 2: oldPod, 3: oldPod}}
		dec := &batchOrderSide{component: decoder, counts: true, desired: 2, target: batchOrderHash(fixed),
			kind: batchOrderRebuilds, marks: []int32{1, 2}, step: 1,
			instances: map[int32]batchOrderInstance{0: {newPods: 1}, 1: oldPod}}
		if tick == 1 {
			watch.beginAfresh(pre)
			watch.beginAfresh(dec)
		} else {
			delete(pre.instances, 2)
		}
		sides := []*batchOrderSide{pre, dec}
		dec.recoveryStarts = recovery.read(current, dec)
		waiting, down := dec.recoveryStarts[0]
		if !down || waiting {
			t.Fatalf("the decoder is still building its first pod, got %v", dec.recoveryStarts)
		}
		watch.followTheServing(sides)
		findings := watch.readTheTick(replay.TickView{Tick: tick}, sides)
		watch.wasRead = true
		found := false
		for _, finding := range findings {
			found = found || finding.class == "next-batch-early[engine,decoder]"
		}
		if found != (tick == 2) {
			t.Fatalf("tick %d: two prefills serve and zero decoders serve, batch findings = %v", tick, findings)
		}
	}
}
