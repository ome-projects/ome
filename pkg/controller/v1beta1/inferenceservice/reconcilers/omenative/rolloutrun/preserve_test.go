package rolloutrun

import (
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/rollout"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLateWriteKeepsTheNewerPlanForBothComponents(t *testing.T) {
	first := isvcFixture(pdRollingGroup())
	first.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: first.Spec.Engine.ComponentExtensionSpec}
	if out := pass(t, first, irFixture(oldRev, newRev), decoderIR(decoderRev, decoderNewRev, 2, 0)); !out.Opened {
		t.Fatalf("the pair must have an open run before the revision changes, got %+v", out)
	}
	waitForPromotion := inlineCanary(10, 100)
	waitForPromotion.Canary.Steps[0].Pause = &v1beta1.RolloutPause{}
	early := retargetPairWithPlan(t, first, time.Minute, inlineCanary(80, 100))
	live := retargetPairWithPlan(t, first, 2*time.Minute, waitForPromotion)

	PreserveNewerRun(&early.Status, live.Status.Rollout, false)
	groups := rollout.Effective(early, rollout.Policies{}).Groups
	step := groups[0].Canary.Steps[0]
	if step.Traffic != 10 || step.Pause == nil {
		t.Fatalf("the first step asks for %d%% of traffic with pause %v, want 10%% and a manual pause", step.Traffic, step.Pause)
	}
	if got := early.Status.Rollout.ActiveRun.RunID; got != live.Status.Rollout.ActiveRun.RunID {
		t.Fatalf("the late write kept run %s, want %s", got, live.Status.Rollout.ActiveRun.RunID)
	}
}

func retargetPairWithPlan(t *testing.T, first *v1beta1.InferenceService, after time.Duration, group v1beta1.RolloutGroup) *v1beta1.InferenceService {
	t.Helper()
	service := first.DeepCopy()
	group.Components = service.Spec.Rollout.Groups[0].Components
	service.Spec.Rollout.Groups[0] = group
	engine := irFixture(oldRev, thirdRev)
	decoder := decoderIR(decoderRev, decoderNewRev, 2, 0)
	at := first.Status.Rollout.ActiveRun.OpenedAt.Add(after)
	if out := passAt(t, service, at, engine, decoder); !out.Opened || out.Closed == nil {
		t.Fatalf("the change of revision must close one run and open the next, got %+v", out)
	}
	return service
}

func TestRepeatedCloseKeepsTheNextRollout(t *testing.T) {
	service := isvcFixture(inlineBlueGreen())
	if out := pass(t, service, irFixture(oldRev, newRev)); !out.Opened {
		t.Fatal("the rollout to version 2 must open")
	}
	stale := service.DeepCopy()
	start := service.Status.Rollout.ActiveRun.OpenedAt
	ready := irFixture(newRev, newRev)
	passAt(t, service, start.Add(time.Minute), ready)
	closed := service.Status.Rollout.LastRun
	if closed == nil || closed.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatal("the rollout to version 2 must finish at minute one")
	}
	if out := passAt(t, service, start.Add(2*time.Minute), irFixture(newRev, thirdRev)); !out.Opened {
		t.Fatal("the rollout to version 3 must open at minute two")
	}
	want := service.Status.Rollout.ActiveRun.RunID

	passAt(t, stale, start.Add(3*time.Minute), ready)
	repeated := stale.Status.Rollout.LastRun
	if repeated == nil || repeated.RunID != closed.RunID || repeated.Outcome != closed.Outcome || !repeated.ClosedAt.After(closed.ClosedAt.Time) {
		t.Fatal("the older copy must report a second close for the rollout to version 2")
	}
	PreserveNewerRun(&stale.Status, service.Status.Rollout, false)
	if got := stale.Status.Rollout.ActiveRun; got == nil || got.RunID != want {
		t.Fatalf("the repeated close removed the rollout to version 3: got %+v, want %s", got, want)
	}
	if !stale.Status.Rollout.LastRun.ClosedAt.Equal(closed.ClosedAt) {
		t.Fatal("the rollout to version 2 must keep its first close time")
	}
}

// A status write keeps a run already opened by another pass.

// A conflict rebase of a parked pass onto a live object that pinned a run
// in the meantime keeps the live run: a copy with no run state has the
// zero clock, so any pin is newer.
//
// Cells: run/Parked/api.conflict/before
func TestPreserveNewerRunKeepsALivePinOverAParkedCopy(t *testing.T) {
	parked := &v1beta1.InferenceServiceStatus{Rollout: &v1beta1.RolloutStatus{Groups: []v1beta1.RolloutGroupResolution{{Index: 0}}}}
	opened := metav1.NewTime(time.Unix(2000, 0))
	live := &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "run-1", OpenedAt: opened, PinnedAt: opened}}
	PreserveNewerRun(parked, live, false)
	if parked.Rollout.ActiveRun == nil || parked.Rollout.ActiveRun.RunID != "run-1" {
		t.Fatalf("rebased status = %+v, want the live pin kept", parked.Rollout)
	}
	if len(parked.Rollout.Groups) != 1 {
		t.Fatal("the rebase dropped the pass's own resolution view")
	}
}
