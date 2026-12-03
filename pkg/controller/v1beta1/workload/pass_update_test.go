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

// Explaining when an update can resume.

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

// Reporting the pods that still prevent an update.

// The hold includes each affected pod's report and tells the operator what ends the wait.
func TestRolledNotServingClause_NamesThePodsOnlyReadyKeepsOut(t *testing.T) {
	const rev = "svc-decoder-rev-b"
	for _, tc := range []struct {
		name       string
		selection  UpdateSelection
		downBeside string
		want       string
	}{
		{name: "no Instance", want: ""},
		{name: "an Instance that does not serve for another reason", selection: UpdateSelection{RolledNotServing: []int32{3}},
			want: "; Instance 3 on revision svc-decoder-rev-b not serving"},
		{name: "one pod on a stopped node", selection: UpdateSelection{RolledNotServing: []int32{0}, RolledPodReports: []string{"Pod svc-decoder-0-default-0 reports Ready=False (ExampleReason) Node A missed a report"}},
			want: "; Instance 0 on revision svc-decoder-rev-b not serving. Pod svc-decoder-0-default-0 reports Ready=False (ExampleReason) Node A missed a report. If a node stopped reporting, OME waits until it reports again, the pod is removed, or the force-delete policy frees it."},
		{name: "two pods on stopped nodes beside an Instance down for another reason", selection: UpdateSelection{RolledNotServing: []int32{0, 5}, RolledPodReports: []string{"Pod svc-decoder-0-default-0 reports Ready=False (ExampleReason) Node A missed a report", "Pod svc-decoder-5-default-1 reports Ready=False"}}, downBeside: "; Instance 2 not serving",
			want: "; Instances 0, 5 on revision svc-decoder-rev-b not serving; Instance 2 not serving. Pod svc-decoder-0-default-0 reports Ready=False (ExampleReason) Node A missed a report, Pod svc-decoder-5-default-1 reports Ready=False. If a node stopped reporting, OME waits until it reports again, the pod is removed, or the force-delete policy frees it."},
		{name: "a surge waits for an independent failure", selection: UpdateSelection{Strategy: types.UpdateStrategySurgeThenDrain, RolledNotServing: []int32{3}, RolledPodReports: []string{"Pod worker reports Ready=False"}},
			want: "; Instance 3 on revision svc-decoder-rev-b not serving"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.selection.rolledNotServingClause(tc.selection.RolledNotServing, rev, tc.downBeside); got != tc.want {
				t.Fatalf("clause = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestStandingSurgeHoldNamesTheInstanceUsingTheSlot(t *testing.T) {
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "version-2"}}
	selection := UpdateSelection{
		Strategy:             types.UpdateStrategySurgeThenDrain,
		SurgeBudget:          1,
		UnavailBudget:        2,
		RolledNotServing:     []int32{0, 1},
		RolledHoldingSurge:   []int32{1},
		CrashedNotServing:    []int32{1},
		CrashedOutOfRotation: []int32{1},
	}
	hold := standingHold(&selection, target, nil)
	if hold == nil || hold.Gate != types.RolloutHoldGateBudget {
		t.Fatalf("instance 1 still uses the only surge slot, got %+v", hold)
	}
	if !strings.Contains(hold.Reason, "Instance 1 on revision version-2") {
		t.Errorf("the budget should name only instance 1: %s", hold.Reason)
	}
	if !strings.Contains(hold.Reason, "check this component's updates and extra pods") {
		t.Errorf("the budget should say what to check while waiting: %s", hold.Reason)
	}
}
