package types

import (
	"slices"
	"testing"
)

// Readers recognize the readiness wait on either record.
func TestOperationReadinessWindow_ReadsTheTokenAlone(t *testing.T) {
	window := func(step string) *InstanceOperation {
		return &InstanceOperation{Type: InstanceOperationUpdate, Step: step, Waiting: WaitingReasonReadinessWindow}
	}
	for _, op := range []*InstanceOperation{window(UpdateStepSurge), window(UpdateStepGangSurgeTarget)} {
		if !OperationReadinessWindow(op) {
			t.Errorf("step %s with the window's token must read as waiting on the window", op.Step)
		}
	}
	others := []*InstanceOperation{
		nil,
		{Type: InstanceOperationUpdate, Step: UpdateStepSurge},
		{Type: InstanceOperationUpdate, Step: UpdateStepSurge, Waiting: WaitingReasonPaused},
		{Type: InstanceOperationUpdate, Step: UpdateStepSurgeDrain, Waiting: WaitingReasonSourceUnrouted},
	}
	for _, op := range others {
		if OperationReadinessWindow(op) {
			t.Errorf("%+v must not read as waiting on the window", op)
		}
	}
}

// The readiness wait keeps the deadline running and does not charge a retry.
func TestWaitingReasonReadinessWindow_StopsNoClockAndChargesNothing(t *testing.T) {
	op := &InstanceOperation{Type: InstanceOperationUpdate, Step: UpdateStepSurge, Waiting: WaitingReasonReadinessWindow}
	if OperationExternallyHeld(op) {
		t.Errorf("the window's token must not read as an external hold: the deadline clock does not stop for it")
	}
	if slices.Contains(ExternalHoldTokens(), WaitingReasonReadinessWindow) {
		t.Errorf("the window's token must not be listed among the external holds")
	}
	if IsWorkloadCausedReason(WaitingReasonReadinessWindow) || IsTerminalWaitingReason(WaitingReasonReadinessWindow) {
		t.Errorf("the window's token is a wait of the attempt in flight, not a failure reason")
	}
}
