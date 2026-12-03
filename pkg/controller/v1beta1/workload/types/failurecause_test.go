package types

import (
	"testing"
)

func TestIsWorkloadCausedReason(t *testing.T) {
	for reason, want := range map[string]bool{
		"ImagePullBackOff":           true,
		"ErrImagePull":               true,
		"InvalidImageName":           true,
		"CreateContainerConfigError": true,
		"CrashLoopBackOff":           false,
		"RunContainerError":          false,
		"CreateContainerError":       false,
		"DeadlineExceeded":           false,
		"":                           false,
	} {
		if got := IsWorkloadCausedReason(reason); got != want {
			t.Errorf("IsWorkloadCausedReason(%q) = %v, want %v", reason, got, want)
		}
	}
}

// TestFailureClassification checks the cause and the retry-in-place flag
// together for every named reason, plus an empty and an unlisted one.
func TestFailureClassification(t *testing.T) {
	for _, tc := range []struct {
		reason          string
		wantWorkload    bool
		wantEnvironment bool
		wantCause       FailureCause
		wantRetryHere   bool
	}{
		{"ImagePullBackOff", true, false, CauseWorkload, true},
		{"ErrImagePull", true, false, CauseWorkload, true},
		{"InvalidImageName", true, false, CauseWorkload, true},
		{"CreateContainerConfigError", true, false, CauseWorkload, true},
		{RejectionReasonInvalidPodSpec, true, false, CauseWorkload, false},
		{WaitingReasonUnschedulable, false, true, CauseEnvironment, false},
		{PodGroupOwnershipConflictReason, false, true, CauseEnvironment, false},
		{RejectionReasonAdmissionUnavailable, false, true, CauseEnvironment, false},
		{"", false, false, CauseUnattributed, false},
		{"CrashLoopBackOff", false, false, CauseUnattributed, false},
		{"RunContainerError", false, false, CauseUnattributed, false},
		{"CreateContainerError", false, false, CauseUnattributed, false},
		{"DeadlineExceeded", false, false, CauseUnattributed, false},
		{"ContainersNotReady", false, false, CauseUnattributed, false},
		{RejectionReasonNamespaceTerminating, false, false, CauseUnattributed, false},
		{RejectionReasonQuotaExceeded, false, false, CauseUnattributed, false},
	} {
		if got := IsWorkloadCausedReason(tc.reason); got != tc.wantWorkload {
			t.Errorf("IsWorkloadCausedReason(%q) = %v, want %v", tc.reason, got, tc.wantWorkload)
		}
		if got := IsEnvironmentCausedReason(tc.reason); got != tc.wantEnvironment {
			t.Errorf("IsEnvironmentCausedReason(%q) = %v, want %v", tc.reason, got, tc.wantEnvironment)
		}
		if got := FailureCauseOf(tc.reason); got != tc.wantCause {
			t.Errorf("FailureCauseOf(%q) = %v, want %v", tc.reason, got, tc.wantCause)
		}
		if got := KubeletRetriesInPlace(tc.reason); got != tc.wantRetryHere {
			t.Errorf("KubeletRetriesInPlace(%q) = %v, want %v", tc.reason, got, tc.wantRetryHere)
		}
	}
}
