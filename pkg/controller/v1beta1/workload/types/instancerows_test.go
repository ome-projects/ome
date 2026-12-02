package types

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The time an instance entered Ready still shows it served after a recreate clears its revision.
func TestNeverServed(t *testing.T) {
	ready := metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	cases := []struct {
		name string
		row  *InstanceStatus
		want bool
	}{
		{"no row", nil, true},
		{"no revision and never Ready", &InstanceStatus{Index: 4, Phase: InstancePhaseCreating}, true},
		{"a running revision", &InstanceStatus{Index: 1, Phase: InstancePhaseReady, RunningRevision: "rev-a"}, false},
		{"no revision but Ready once", &InstanceStatus{Index: 1, Phase: InstancePhaseUpdating, ReadySince: &ready}, false},
	}
	for _, tc := range cases {
		if got := NeverServed(tc.row); got != tc.want {
			t.Errorf("%s: NeverServed = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A move or gang surge can give one instance two rows.
func TestReplacementRow(t *testing.T) {
	cases := []struct {
		name string
		row  *InstanceStatus
		want bool
	}{
		{"no row", nil, false},
		{"no operation", &InstanceStatus{Index: 1, Phase: InstancePhaseReady}, false},
		{"a gang surge's replacement", &InstanceStatus{Index: 4, Phase: InstancePhaseCreating, Operation: &InstanceOperation{Type: InstanceOperationUpdate, Step: UpdateStepGangSurgeTarget}}, true},
		{"a move's replacement", &InstanceStatus{Index: 4, Phase: InstancePhaseCreating, Operation: &InstanceOperation{Type: InstanceOperationMigrate, Step: MigrateStepCreateSurge}}, true},
		{"a move's source", &InstanceStatus{Index: 1, Phase: InstancePhaseMigrating, Operation: &InstanceOperation{Type: InstanceOperationMigrate, Step: MigrateStepCreateSurge}}, false},
	}
	for _, tc := range cases {
		if got := ReplacementRow(tc.row); got != tc.want {
			t.Errorf("%s: ReplacementRow = %v, want %v", tc.name, got, tc.want)
		}
	}
}
