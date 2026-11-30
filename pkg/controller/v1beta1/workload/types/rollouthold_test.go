package types

import "testing"

// DrainHolds keeps the first hold of a pass and tolerates a nil receiver, so an
// op can report through it whether or not the dispatcher allocated one.
func TestDrainHolds_KeepsTheFirstHold(t *testing.T) {
	var none *DrainHolds
	none.Observe(RolloutHold{Gate: RolloutHoldGatePairing})
	if none.First() != nil {
		t.Fatalf("a nil observer must report no hold")
	}

	holds := &DrainHolds{}
	if holds.First() != nil {
		t.Fatalf("a fresh observer must report no hold")
	}
	holds.Observe(RolloutHold{Gate: RolloutHoldGatePairing, Reason: "peer cohort not serving", Target: "rev-a"})
	holds.Observe(RolloutHold{Gate: RolloutHoldGateBudget, Reason: "later", Target: "rev-b"})
	got := holds.First()
	if got == nil || got.Gate != RolloutHoldGatePairing || got.Target != "rev-a" {
		t.Fatalf("the first hold must be kept, got %+v", got)
	}
}

// A parked attempt is an Update operation on the parked step; the wait it
// names is a rollout hold gate, never a hold authority's token.
func TestOperationParked_UpdateAttemptOnTheParkedStep(t *testing.T) {
	for _, gate := range []RolloutHoldGate{RolloutHoldGateRatio, RolloutHoldGateSequential, RolloutHoldGateBudget, RolloutHoldGateRetryBlock, RolloutHoldGateHeld, RolloutHoldGatePairing} {
		if !ParkedWaitingReason(string(gate)) {
			t.Errorf("%s names a wait a parked attempt stands behind", gate)
		}
		if !OperationParked(&InstanceOperation{Type: InstanceOperationUpdate, Step: UpdateStepParked, Waiting: string(gate)}) {
			t.Errorf("an Update attempt on the parked step waiting on %s is parked", gate)
		}
		if OperationParked(&InstanceOperation{Type: InstanceOperationUpdate, Step: UpdateStepDrain, Waiting: string(gate)}) {
			t.Errorf("an attempt on its Drain step is in flight whatever wait it names")
		}
		if OperationParked(&InstanceOperation{Type: InstanceOperationRestart, Step: UpdateStepParked, Waiting: string(gate)}) {
			t.Errorf("only an Update attempt parks")
		}
	}
	for _, token := range []string{"", WaitingReasonUnschedulable, WaitingReasonPaused, WaitingReasonPodGroupTerminating} {
		if ParkedWaitingReason(token) {
			t.Errorf("%q is a hold authority's token or none, not a wait a parked attempt names", token)
		}
	}
	if OperationParked(nil) {
		t.Error("no operation is not parked")
	}
}

// An Instance whose pods serve the revision but have not held Ready for
// the proving window reads as serving with why, never as down; one with
// no serving pod reads "not serving", in the same group form.
func TestInstancesNotServingClause_ServingUnprovenReadsAsProving(t *testing.T) {
	why := "pod engine-0 restarted since Ready, Ready again for less than the 60s window (50s left)"
	for _, tc := range []struct {
		name     string
		indices  []int32
		unproven map[int32]string
		want     string
	}{
		{name: "none", indices: nil, want: ""},
		{name: "one down", indices: []int32{3}, want: "; Instance 3 on revision rev-a not serving"},
		{name: "several down keep the group form", indices: []int32{0, 2}, want: "; Instances 0, 2 on revision rev-a not serving"},
		{name: "one proving", indices: []int32{3}, unproven: map[int32]string{3: why},
			want: "; Instance 3 on revision rev-a serving, not yet proven (" + why + ")"},
		{name: "mixed in index order", indices: []int32{0, 1}, unproven: map[int32]string{1: why},
			want: "; Instance 0 on revision rev-a not serving; Instance 1 on revision rev-a serving, not yet proven (" + why + ")"},
	} {
		if got := InstancesNotServingClause(tc.indices, "rev-a", tc.unproven); got != tc.want {
			t.Errorf("%s: clause = %q, want %q", tc.name, got, tc.want)
		}
	}
}
