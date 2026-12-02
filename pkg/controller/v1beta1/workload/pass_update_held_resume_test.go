package workload

import (
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A Held block with a proving Instance names both exits beside the
// countdown: the revision stays until a corrected one lands or an
// operator releases it.
func TestRetryScheduleHoldHeldWithProvingNamesHowToResume(t *testing.T) {
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-held"}}
	in := types.ReconcileInput{}
	in.ObservedState.RetryBlocks = []types.RetryBlock{{
		TargetRevision: target.Name, State: types.RetryBlockHeld,
		AttemptsStarted: 3, Reason: "CrashLoopBackOff",
	}}
	hold := retryScheduleHold(in, target, []int32{0}, nil, nil,
		map[int32]string{0: "pod p restarted since Ready, Ready again for less than the 60s window (50s left)"})
	if hold == nil {
		t.Fatal("a Held block denies the fresh start")
	}
	if hold.Gate != types.RolloutHoldGateHeld {
		t.Errorf("gate = %s, want %s", hold.Gate, types.RolloutHoldGateHeld)
	}
	if !strings.Contains(hold.Reason, "serving, not yet proven") {
		t.Errorf("the proving countdown is gone: %q", hold.Reason)
	}
	resume := "publish a corrected revision, or fix the cause and set annotation " +
		constants.ReleaseHeldRevisionAnnotationKey + "=" + target.Name + " to release the hold"
	if !strings.Contains(hold.Reason, resume) {
		t.Errorf("the hold names no way out, got %q, want it to carry %q", hold.Reason, resume)
	}
}

// A Held block with no proving Instance keeps its short text: nothing
// counts down, so the hold adds no countdown and no exits.
func TestRetryScheduleHoldHeldDownKeepsItsShortText(t *testing.T) {
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-held"}}
	in := types.ReconcileInput{}
	in.ObservedState.RetryBlocks = []types.RetryBlock{{
		TargetRevision: target.Name, State: types.RetryBlockHeld,
		AttemptsStarted: 3, Reason: "CrashLoopBackOff",
	}}
	hold := retryScheduleHold(in, target, []int32{0}, nil, nil, nil)
	if hold == nil {
		t.Fatal("a Held block denies the fresh start")
	}
	if strings.Contains(hold.Reason, "to release the hold") {
		t.Errorf("a hold with no countdown names exits: %q", hold.Reason)
	}
}

// A Backoff hold still waits on its timer, not on an operator, so it
// carries the proving countdown alone.
func TestRetryScheduleHoldBackoffWithProvingCarriesNoExits(t *testing.T) {
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-backoff"}}
	in := types.ReconcileInput{}
	due := metav1.NewTime(time.Now().Add(time.Hour))
	in.ObservedState.RetryBlocks = []types.RetryBlock{{
		TargetRevision: target.Name, State: types.RetryBlockBackoff,
		AttemptsStarted: 1, Reason: "Error", NextRetryAt: &due,
	}}
	hold := retryScheduleHold(in, target, []int32{0}, nil, nil,
		map[int32]string{0: "pod p restarted since Ready"})
	if hold == nil {
		t.Fatal("a Backoff block not yet due denies the fresh start")
	}
	if hold.Gate != types.RolloutHoldGateRetryBlock {
		t.Errorf("gate = %s, want %s", hold.Gate, types.RolloutHoldGateRetryBlock)
	}
	if strings.Contains(hold.Reason, "to release the hold") {
		t.Errorf("a Backoff hold names exits: %q", hold.Reason)
	}
}
