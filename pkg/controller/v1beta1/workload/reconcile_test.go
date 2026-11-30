package workload

import (
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestScaleDownPollResult(t *testing.T) {
	t.Run("due policy deadline requeues immediately", func(t *testing.T) {
		result := scaleDownPollResult(types.ReconcileInput{ScaleDownRequeueInterval: time.Hour}, 30*time.Minute, true)
		if !result.Requeue || result.RequeueAfter != 0 {
			t.Fatalf("result = %+v, want immediate requeue", result)
		}
	})

	t.Run("earliest configured or policy timer wins", func(t *testing.T) {
		result := scaleDownPollResult(types.ReconcileInput{ScaleDownRequeueInterval: time.Minute}, 30*time.Second, false)
		if result.Requeue || result.RequeueAfter != 30*time.Second {
			t.Fatalf("result = %+v, want 30s policy timer", result)
		}
		result = scaleDownPollResult(types.ReconcileInput{ScaleDownRequeueInterval: 10 * time.Second}, 30*time.Second, false)
		if result.Requeue || result.RequeueAfter != 10*time.Second {
			t.Fatalf("result = %+v, want 10s configured timer", result)
		}
	})

	t.Run("absent timers remain watch driven", func(t *testing.T) {
		if result := scaleDownPollResult(types.ReconcileInput{}, 0, false); !result.IsZero() {
			t.Fatalf("result = %+v, want zero", result)
		}
	})
}

func TestWithRestartDrainNote(t *testing.T) {
	first := ops.RestartDrain{Index: 0, Closed: 1, Observed: 1}
	second := ops.RestartDrain{Index: 1, Closed: 1, Observed: 1}
	third := ops.RestartDrain{Index: 2, Closed: 1, Observed: 1}
	hold := &types.RolloutHold{Gate: types.RolloutHoldGateBudget,
		Reason: "budget 0 exhausted; Instance 1 on revision rev serving, not yet proven (pod p, 10s left)", Target: "rev"}

	t.Run("a drained proving Instance carries the drain beside the observation", func(t *testing.T) {
		before := hold.Reason
		noted := withRestartDrainNote(hold, []ops.RestartDrain{second})
		if noted == hold {
			t.Fatal("the note must not rewrite the hold in place")
		}
		if hold.Reason != before {
			t.Fatalf("the published hold moved, got %q", hold.Reason)
		}
		want := before + "; restart took Instance 1 out of traffic after the roll read its pods as serving"
		if noted.Reason != want {
			t.Errorf("reason = %q, want %q", noted.Reason, want)
		}
		if noted.Gate != hold.Gate || noted.Target != hold.Target {
			t.Errorf("gate/target = %s/%s, want %s/%s", noted.Gate, noted.Target, hold.Gate, hold.Target)
		}
	})

	t.Run("an Instance the hold does not name as proving keeps its text", func(t *testing.T) {
		down := &types.RolloutHold{Gate: types.RolloutHoldGateBudget, Reason: "budget 0 exhausted; Instance 1 on revision rev not serving", Target: "rev"}
		if got := withRestartDrainNote(down, []ops.RestartDrain{second}); got != down {
			t.Errorf("a down Instance gained a note: %q", got.Reason)
		}
		partitionHeld := &types.RolloutHold{Gate: types.RolloutHoldGateRetryBlock, Reason: "update to rev waits on Instance 1, which the partition holds", Target: "rev"}
		if got := withRestartDrainNote(partitionHeld, []ops.RestartDrain{second}); got != partitionHeld {
			t.Errorf("a hold without the serving clause gained a note: %q", got.Reason)
		}
		if got := withRestartDrainNote(hold, []ops.RestartDrain{third}); got != hold {
			t.Errorf("an Instance the restart did not drain gained a note: %q", got.Reason)
		}
		if got := withRestartDrainNote(hold, nil); got != hold {
			t.Errorf("no drain gained a note: %q", got.Reason)
		}
	})

	t.Run("a drained down Instance beside a proving one gains no note", func(t *testing.T) {
		mixed := &types.RolloutHold{Gate: types.RolloutHoldGateRetryBlock,
			Reason: "update to rev in backoff after 1 failed attempt(s): Error; Instance 0 on revision rev serving, not yet proven (pod p, 10s left); Instance 1 on revision rev not serving", Target: "rev"}
		if got := withRestartDrainNote(mixed, []ops.RestartDrain{second}); got != mixed {
			t.Errorf("the down Instance gained a note: %q", got.Reason)
		}
		noted := withRestartDrainNote(mixed, []ops.RestartDrain{first, second})
		want := mixed.Reason + "; restart took Instance 0 out of traffic after the roll read its pods as serving"
		if noted.Reason != want {
			t.Errorf("reason = %q, want %q", noted.Reason, want)
		}
	})

	t.Run("Instance 1 never matches the clause of Instance 10", func(t *testing.T) {
		tenth := &types.RolloutHold{Gate: types.RolloutHoldGateBudget,
			Reason: "budget 0 exhausted; Instance 10 on revision rev serving, not yet proven (pod p, 10s left)", Target: "rev"}
		if got := withRestartDrainNote(tenth, []ops.RestartDrain{second}); got != tenth {
			t.Errorf("Instance 1 matched Instance 10's clause: %q", got.Reason)
		}
	})

	t.Run("a nil hold still clears", func(t *testing.T) {
		if got := withRestartDrainNote(nil, []ops.RestartDrain{second}); got != nil {
			t.Errorf("nil hold became %q", got.Reason)
		}
	})
}
