package types

import (
	"reflect"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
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

// A caller can keep its serving observations by the address of each supplied row.
func TestUnavailableServingInstancesChecksTheSuppliedRows(t *testing.T) {
	rows := []InstanceStatus{
		{Index: 0, Operation: &InstanceOperation{SurgeIndex: ptr.To(int32(2))}},
		{Index: 1, RunningRevision: "v1"},
		{Index: 2, Operation: &InstanceOperation{Step: UpdateStepGangSurgeTarget}},
	}
	observations := map[*InstanceStatus]bool{&rows[0]: true, &rows[2]: true}
	serves := func(row *InstanceStatus) bool { return observations[row] }
	unavailable, covered := UnavailableServingInstances(rows, 2, 2, serves)
	if unavailable != 1 || !reflect.DeepEqual(covered, map[int32]bool{0: true}) {
		t.Fatalf("unavailable = %d, covered = %v, want one outage and covered source 0", unavailable, covered)
	}
}

type unavailableServingCase struct {
	name        string
	rows        []InstanceStatus
	desired     int32
	published   int32
	unavailable int32
	covered     map[int32]bool
	calls       []int32
}

// Each case checks the outage count, the covered source indexes and the order of the serving checks.
func checkUnavailableServingCases(t *testing.T, cases []unavailableServingCase) {
	t.Helper()
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			var calls []int32
			serves := func(row *InstanceStatus) bool {
				calls = append(calls, row.Index)
				return row.ServingPodCount > 0 && row.ServingPodCount == row.PodCount
			}
			got, covered := UnavailableServingInstances(test.rows, test.desired, test.published, serves)
			if got != test.unavailable || !reflect.DeepEqual(covered, test.covered) {
				t.Errorf("unavailable = %d, covered = %#v, want %d and %#v", got, covered, test.unavailable, test.covered)
			}
			if !slices.Equal(calls, test.calls) {
				t.Errorf("serving checks visited %v, want %v", calls, test.calls)
			}
		})
	}
}

// An outage counts when a requested instance has served and its capacity is missing.
func TestUnavailableServingInstances(t *testing.T) {
	failed := InstanceStatus{Index: 7, Phase: InstancePhaseFailed}
	wasServing := failed
	wasServing.RunningRevision = "v1"
	wasReady := failed
	wasReady.ReadySince = &metav1.Time{}
	serving := InstanceStatus{Index: 2, Phase: InstancePhaseFailed, PodCount: 2, ServingPodCount: 2}
	partial := serving
	partial.ServingPodCount = 1
	checkUnavailableServingCases(t, []unavailableServingCase{
		{"no rows use the published count", nil, 5, 2, 3, nil, nil},
		{"extra serving capacity with no rows", []InstanceStatus{}, 2, 5, 0, nil, nil},
		{"failed before serving", []InstanceStatus{failed}, 1, 0, 0, nil, []int32{7}},
		{"missing a worker before serving", []InstanceStatus{partial}, 1, 0, 0, nil, []int32{2}},
		{"failed at a high index after serving", []InstanceStatus{wasServing}, 1, 0, 1, nil, []int32{7}},
		{"ready once with no revision", []InstanceStatus{wasReady}, 1, 0, 1, nil, []int32{7}},
		{"serves before its history is recorded", []InstanceStatus{serving}, 1, 0, 1, nil, []int32{2}},
		{"published capacity exceeds the rows", []InstanceStatus{wasReady}, 3, 2, 0, nil, []int32{7}},
		{"requested size limits the total", []InstanceStatus{wasServing, serving}, 1, 1, 0, nil, []int32{7, 2}},
	})
}

// A source and its serving replacement together supply one instance of capacity.
func TestUnavailableServingInstancesWithReplacements(t *testing.T) {
	source := InstanceStatus{Index: 1, Operation: &InstanceOperation{SurgeIndex: ptr.To(int32(4))}}
	activeSource := source
	activeSource.PodCount, activeSource.ServingPodCount = 1, 1
	target := InstanceStatus{Index: 4, Operation: &InstanceOperation{Step: UpdateStepGangSurgeTarget}, PodCount: 1, ServingPodCount: 1}
	pending := target
	pending.ServingPodCount = 0
	moved := target
	moved.Operation = &InstanceOperation{Type: InstanceOperationMigrate}
	other := InstanceStatus{Index: 2, RunningRevision: "v1"}
	secondTarget := target
	secondTarget.Index = 6
	secondSource := InstanceStatus{Index: 2, Operation: &InstanceOperation{SurgeIndex: ptr.To(int32(6))}}
	secondActiveSource := secondSource
	secondActiveSource.PodCount, secondActiveSource.ServingPodCount = 1, 1
	noIndex := InstanceStatus{Index: 3, Operation: &InstanceOperation{Type: InstanceOperationUpdate}}
	covered := map[int32]bool{1: true}
	checkUnavailableServingCases(t, []unavailableServingCase{
		{"waiting for the replacement", []InstanceStatus{source, pending}, 2, 0, 0, nil, []int32{4, 1}},
		{"source names a missing replacement", []InstanceStatus{source, other}, 2, 0, 1, nil, []int32{1, 2}},
		{"serving replacement alone", []InstanceStatus{target}, 1, 0, 0, map[int32]bool{}, []int32{4}},
		{"replacement supplies its source", []InstanceStatus{source, target}, 1, 1, 0, covered, []int32{4, 1}},
		{"move covers a source with no history", []InstanceStatus{moved, source, other}, 2, 1, 1, covered, []int32{4, 1, 2}},
		{"source and replacement both serve", []InstanceStatus{activeSource, other, target}, 2, 2, 1, covered, []int32{4, 1, 2}},
		{"another row at a covered index", []InstanceStatus{source, {Index: 1}, target}, 2, 1, 1, covered, []int32{4, 1, 1}},
		{"source names a different replacement", []InstanceStatus{secondSource, target}, 1, 0, 0, map[int32]bool{}, []int32{4, 2}},
		{"operation names no replacement", []InstanceStatus{noIndex, target}, 1, 0, 0, map[int32]bool{}, []int32{4, 3}},
		{"two pairs cover both sources", []InstanceStatus{secondTarget, source, secondSource, target}, 2, 2, 0, map[int32]bool{1: true, 2: true}, []int32{6, 4, 1, 2}},
		{
			name: "two serving pairs beside one failed instance",
			rows: []InstanceStatus{
				{Index: 0, Phase: InstancePhaseFailed, RunningRevision: "v1"},
				activeSource, secondActiveSource, target, secondTarget,
			},
			desired: 3, published: 4, unavailable: 1,
			covered: map[int32]bool{1: true, 2: true}, calls: []int32{4, 6, 0, 1, 2},
		},
	})
}
