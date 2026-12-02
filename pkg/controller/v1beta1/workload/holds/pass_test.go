package holds

import (
	"context"
	"flag"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"

	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
)

// TestRun_ReleasesBeforeRecording: a row that stops waiting on one
// authority and starts waiting on another hands over inside one pass.
// Left unheld for even one pass, the deadline-parking step reads the
// empty token as admission and restarts a whole InstanceReadyTimeout.
func TestRun_ReleasesBeforeRecording(t *testing.T) {
	// The row reports a quota refusal that has been retired, while a pod
	// of the same attempt has no placement.
	store, in := newStore(creatingRow(types.RejectionReasonQuotaExceeded))
	pods := map[int32][]*corev1.Pod{
		0: {fixture.UnschedulablePod("svc-a-engine-0-default-0", schedulerMessage, time.Now())},
	}
	apply(t, in, types.ComponentPlan{}, pods)
	if got := store.waiting(0); got != types.WaitingReasonUnschedulable {
		t.Errorf("waiting = %q, want the scheduler to take the row in the same pass", got)
	}
	if store.writes != 2 {
		t.Errorf("writes = %d, want 2 (one release, one record)", store.writes)
	}
}

// TestRun_SkipsRowsNoFactMayTouch: a deferred scale-down victim
// receives no lifecycle mutation before its wave admits it, and a Failed
// row has no attempt left for a fact to hold. The pause reaches both,
// because it releases its own token wherever it left one.
func TestRun_SkipsRowsNoFactMayTouch(t *testing.T) {
	pods := map[int32][]*corev1.Pod{
		0: {fixture.UnschedulablePod("svc-a-engine-0-default-0", schedulerMessage, time.Now())},
	}
	run := func(t *testing.T, row types.InstanceStatus, excluded bool) *rowStore {
		t.Helper()
		store, in := newStore(row)
		rows := rowsFor(in, 1)
		rows[0].Excluded = excluded
		if _, err := Run(context.Background(), PassInput{
			Input: in,
			Plan:  types.ComponentPlan{},
			Rows:  rows,
			Pods: func(context.Context) (map[int32][]*corev1.Pod, error) {
				return pods, nil
			},
		}); err != nil {
			t.Fatalf("Run: %v", err)
		}
		return store
	}

	t.Run("a deferred scale-down victim", func(t *testing.T) {
		if got := run(t, creatingRow(""), true).waiting(0); got != "" {
			t.Errorf("waiting = %q, want none before the wave admits the row", got)
		}
	})

	t.Run("a Failed row", func(t *testing.T) {
		row := creatingRow("")
		row.Phase = types.InstancePhaseFailed
		if got := run(t, row, false).waiting(0); got != "" {
			t.Errorf("waiting = %q, want none on a row with no attempt left", got)
		}
	})

	t.Run("a parked attempt in either phase", func(t *testing.T) {
		for _, phase := range []types.InstancePhase{types.InstancePhaseUpdating, types.InstancePhaseFailed} {
			row := types.InstanceStatus{Index: 0, Phase: phase, Operation: &types.InstanceOperation{
				Type: types.InstanceOperationUpdate, Step: types.UpdateStepParked, TargetRevision: "rev-b",
				Waiting: string(types.RolloutHoldGateRetryBlock),
			}}
			if got := run(t, row, false).waiting(0); got != string(types.RolloutHoldGateRetryBlock) {
				t.Errorf("%s: waiting = %q, want the parked attempt's own wait left alone", phase, got)
			}
		}
	})

	t.Run("the pause releases on both", func(t *testing.T) {
		row := creatingRow(types.WaitingReasonPaused)
		row.Phase = types.InstancePhaseFailed
		store, in := newStore(row)
		rows := rowsFor(in, 1)
		rows[0].Excluded = true
		if _, err := Run(context.Background(), PassInput{
			Input: in,
			Plan:  types.ComponentPlan{},
			Rows:  rows,
			Pods: func(context.Context) (map[int32][]*corev1.Pod, error) {
				return nil, nil
			},
		}); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if got := store.waiting(0); got != "" {
			t.Errorf("waiting = %q, want the pause's own token released", got)
		}
	})
}

// TestRun_NoWaitTouchesNoRow: the common case — every reconcile of
// every healthy row — reaches no mutation at all.
func TestRun_NoWaitTouchesNoRow(t *testing.T) {
	store, in := newStore(creatingRow(""))
	apply(t, in, types.ComponentPlan{}, nil)
	if store.writes != 0 {
		t.Errorf("writes = %d, want 0 on a row nothing is waiting on", store.writes)
	}
}

// TestRun_ARowsReadingNeverReachesTheRowAfterIt: what an authority reads
// on one row is that row's alone. The first row's attempt was refused for
// quota and waits on it; the row after it is one the quota hold never
// reads, a Failed row or a leaving Instance the wave has not admitted, and
// it carries no token after the pass.
func TestRun_ARowsReadingNeverReachesTheRowAfterIt(t *testing.T) {
	cases := map[string]struct {
		phase    types.InstancePhase
		excluded bool
	}{
		"a Failed row": {phase: types.InstancePhaseFailed},
		"a leaving Instance the wave has not admitted": {phase: types.InstancePhaseCreating, excluded: true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			second := creatingRow("")
			second.Index = 1
			second.Phase = c.phase
			second.Operation = operation("create-1", types.InstanceOperationCreate, "CreatePods", "")
			store, in := newStore(refused(creatingRow("")), second)
			rows := rowsFor(in, 1)
			rows[1].Excluded = c.excluded
			if _, err := Run(context.Background(), PassInput{
				Input: in,
				Plan:  types.ComponentPlan{},
				Rows:  rows,
				Pods: func(context.Context) (map[int32][]*corev1.Pod, error) {
					return nil, nil
				},
			}); err != nil {
				t.Fatalf("Run: %v", err)
			}
			if got := store.waiting(0); got != types.RejectionReasonQuotaExceeded {
				t.Errorf("waiting(0) = %q, want the quota refusal recorded", got)
			}
			if got := store.waiting(1); got != "" {
				t.Errorf("waiting(1) = %q, want no token on a row the quota hold never read", got)
			}
			if store.writes != 1 {
				t.Errorf("writes = %d, want 1 (the first row's record)", store.writes)
			}
		})
	}
}

// Each observed row is read against the plan without changing it.

// TestRowsForPlan_ReadsEachRowAgainstThePlan: the pass's rows follow the
// observed rows in order. Each reads the observed row in place; the plan's pod
// count for its index, or the observed count when the plan no longer
// covers the index; the plan's entry, or none; and whether the scale-down
// still holds the Instance out.
func TestRowsForPlan_ReadsEachRowAgainstThePlan(t *testing.T) {
	single := []types.RunnerPlan{{Name: types.RunnerDefault, Size: 1}}
	gang := []types.RunnerPlan{{Name: types.RunnerLeader, Size: 1}, {Name: types.RunnerWorker, Size: 3}}
	plan := types.ComponentPlan{Instances: []types.InstancePlan{{Index: 0, Runners: single}, {Index: 2, Runners: gang}}}
	statuses := []types.InstanceStatus{
		{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 4, ServingPodCount: 4},
		{Index: 5, Incarnation: 2, Phase: types.InstancePhaseDeleting, PodCount: 2, Operation: operation("delete-5", types.InstanceOperationDelete, "Drain", "")},
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseCreating, Operation: operation("create-0", types.InstanceOperationCreate, "CreatePods", "")},
		{Index: 7, Incarnation: 3, Phase: types.InstancePhaseReady, PodCount: 1},
	}
	want := []struct {
		desired  int32
		instance *types.InstancePlan
		excluded bool
	}{
		{desired: 4, instance: &plan.Instances[1]},
		{desired: 2, excluded: true},
		{desired: 1, instance: &plan.Instances[0]},
		{desired: 1},
	}
	rows := RowsForPlan(plan, statuses, map[int32]struct{}{5: {}})
	if len(rows) != len(want) {
		t.Fatalf("%d rows over %d observed rows", len(rows), len(statuses))
	}
	for i := range rows {
		if diff := cmp.Diff(statuses[i], *rows[i].Status); diff != "" {
			t.Errorf("row %d (-observed +row):\n%s", i, diff)
		}
		if rows[i].Status != &statuses[i] {
			t.Errorf("row %d is a copy of the observed row; the pass reads the observed row itself", i)
		}
		if rows[i].Desired != want[i].desired || rows[i].Instance != want[i].instance || rows[i].Excluded != want[i].excluded {
			t.Errorf("row %d reads %d desired pods, entry %p, excluded %t; want %d, %p, %t",
				i, rows[i].Desired, rows[i].Instance, rows[i].Excluded, want[i].desired, want[i].instance, want[i].excluded)
		}
	}

	t.Run("a plan with no entries reads every row at its observed count", func(t *testing.T) {
		for i, row := range RowsForPlan(types.ComponentPlan{}, statuses, nil) {
			if row.Desired != statuses[i].PodCount || row.Instance != nil || row.Excluded {
				t.Errorf("row %d reads %d desired pods, entry %p, excluded %t; want the observed %d, no entry, not excluded", i, row.Desired, row.Instance, row.Excluded, statuses[i].PodCount)
			}
		}
	})
	t.Run("no observed rows read as no rows", func(t *testing.T) {
		if rows := RowsForPlan(plan, nil, nil); len(rows) != 0 {
			t.Errorf("%d rows over no observed rows", len(rows))
		}
	})
}

// observedRows is a copy of the pass's observation, row for row.
func observedRows(in types.ReconcileInput) []types.InstanceStatus {
	out := make([]types.InstanceStatus, len(in.ObservedState.InstanceStatuses))
	for i, row := range in.ObservedState.InstanceStatuses {
		out[i] = copyRow(row)
	}
	return out
}

// TestRun_LeavesTheObservedRowsAsTheyWere: the hold pass writes through the
// row writer alone. The pass that records a pause on an attempt and the
// pass that releases it leave the observation they read as it was, while
// the store holds the writes.
func TestRun_LeavesTheObservedRowsAsTheyWere(t *testing.T) {
	store, in := newStore(
		types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating,
			Operation: operation("update-0", types.InstanceOperationUpdate, "InPlace", "")},
		types.InstanceStatus{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady},
		types.InstanceStatus{Index: 2, Incarnation: 1, Phase: types.InstancePhaseCreating,
			Operation: operation("create-2", types.InstanceOperationCreate, "CreatePods", "")},
	)

	before := observedRows(in)
	apply(t, in, types.ComponentPlan{Paused: true}, nil)
	if got := store.waiting(0); got != types.WaitingReasonPaused {
		t.Fatalf("the paused attempt waits on %q, want %q", got, types.WaitingReasonPaused)
	}
	if diff := cmp.Diff(before, in.ObservedState.InstanceStatuses); diff != "" {
		t.Errorf("recording the pause changed the observation (-before +after):\n%s", diff)
	}

	in = store.input()
	before = observedRows(in)
	apply(t, in, types.ComponentPlan{}, nil)
	if got := store.waiting(0); got != "" {
		t.Fatalf("the released attempt still waits on %q", got)
	}
	if diff := cmp.Diff(before, in.ObservedState.InstanceStatuses); diff != "" {
		t.Errorf("releasing the pause changed the observation (-before +after):\n%s", diff)
	}
	if store.writes != 2 {
		t.Errorf("the store took %d writes, want 2: the record and the release", store.writes)
	}
}

// Reading observed rows agrees with making a copy of each row.

// copiedRow is a pass row as RowsForPlan built it before it read the
// observed row in place: the row copied beside the same three readings.
type copiedRow struct {
	Status   types.InstanceStatus
	Desired  int32
	Instance *types.InstancePlan
	Excluded bool
}

// rowsForPlanCopied is the build RowsForPlan replaces, kept here as the
// reference.
func rowsForPlanCopied(plan types.ComponentPlan, statuses []types.InstanceStatus, excluded map[int32]struct{}) []copiedRow {
	desiredByIdx := make(map[int32]int32, len(plan.Instances))
	planned := make(map[int32]*types.InstancePlan, len(plan.Instances))
	for i := range plan.Instances {
		desiredByIdx[plan.Instances[i].Index] = plan.Instances[i].TotalPods()
		planned[plan.Instances[i].Index] = &plan.Instances[i]
	}
	rows := make([]copiedRow, 0, len(statuses))
	for _, row := range statuses {
		_, skip := excluded[row.Index]
		desired := row.PodCount
		if d, ok := desiredByIdx[row.Index]; ok {
			desired = d
		}
		rows = append(rows, copiedRow{
			Status:   row,
			Desired:  desired,
			Instance: planned[row.Index],
			Excluded: skip,
		})
	}
	return rows
}

// randomComponent is one plan over sparse indexes, each named once and in
// ascending order as a plan lists them, the observed rows in any order with
// repeated indexes, rows the plan covers or not in any phase with any pod
// count and an operation on some, and the rows the scale-down holds out.
func randomComponent(rng *rand.Rand) (types.ComponentPlan, []types.InstanceStatus, map[int32]struct{}) {
	phases := []types.InstancePhase{types.InstancePhaseReady, types.InstancePhaseCreating, types.InstancePhaseUpdating, types.InstancePhaseDeleting, types.InstancePhaseFailed, types.InstancePhaseRestarting}
	plan := types.ComponentPlan{}
	indexes := rng.Perm(16)[:rng.IntN(13)]
	slices.Sort(indexes)
	for _, idx := range indexes {
		plan.Instances = append(plan.Instances, types.InstancePlan{Index: int32(idx), Runners: []types.RunnerPlan{{Name: types.RunnerLeader, Size: 1}, {Name: types.RunnerWorker, Size: int32(rng.IntN(8))}}})
	}
	var statuses []types.InstanceStatus
	excluded := map[int32]struct{}{}
	for i, n := 0, rng.IntN(13); i < n; i++ {
		row := types.InstanceStatus{Index: int32(rng.IntN(16)), Incarnation: int64(rng.IntN(3)), Phase: phases[rng.IntN(len(phases))], PodCount: int32(rng.IntN(9)), ServingPodCount: int32(rng.IntN(9))}
		if rng.IntN(2) == 0 {
			row.Operation = &types.InstanceOperation{ID: "op", Type: types.InstanceOperationUpdate, Step: "InPlace", Waiting: types.WaitingReasonPaused}
		}
		if rng.IntN(4) == 0 {
			excluded[row.Index] = struct{}{}
		}
		statuses = append(statuses, row)
	}
	if rng.IntN(3) == 0 {
		excluded = nil
	}
	return plan, statuses, excluded
}

// TestRowsForPlan_AgreesWithTheCopyingFormOnRandomRows draws 100,000
// Components and holds every pass row to the copied one: the observed row
// itself, read in place; the same desired count, the same entry and the
// same exclusion, in the same order.
func TestRowsForPlan_AgreesWithTheCopyingFormOnRandomRows(t *testing.T) {
	rng := rand.New(rand.NewPCG(27, 1106))
	const draws = 100000
	var rows, covered, excludedRows int
	for draw := 0; draw < draws; draw++ {
		plan, statuses, excluded := randomComponent(rng)
		want := rowsForPlanCopied(plan, statuses, excluded)
		got := RowsForPlan(plan, statuses, excluded)
		if len(got) != len(want) {
			t.Fatalf("draw %d: %d rows, the copy built %d", draw, len(got), len(want))
		}
		for i := range got {
			if got[i].Status != &statuses[i] {
				t.Fatalf("draw %d, row %d: the row is not the observed row itself", draw, i)
			}
			if diff := cmp.Diff(want[i].Status, *got[i].Status); diff != "" {
				t.Fatalf("draw %d, row %d: (-copied +read):\n%s", draw, i, diff)
			}
			if got[i].Desired != want[i].Desired || got[i].Instance != want[i].Instance || got[i].Excluded != want[i].Excluded {
				t.Fatalf("draw %d, row %d: desired %d, entry %p, excluded %t; the copy reads %d, %p, %t", draw, i, got[i].Desired, got[i].Instance, got[i].Excluded, want[i].Desired, want[i].Instance, want[i].Excluded)
			}
			rows++
			if got[i].Instance != nil {
				covered++
			}
			if got[i].Excluded {
				excludedRows++
			}
		}
	}
	t.Logf("%d draws: %d rows, %d covered by the plan, %d held out", draws, rows, covered, excludedRows)
}

// Reading rows for an idle component has a fixed allocation budget.

var updateRowsGolden = flag.Bool("update-rows", false, "re-record testdata/rows_allocations.json from this run")

// rowsShape is one shape of a Component at rest: how many Instances it has
// and how many pods each runs.
type rowsShape struct {
	name            string
	instances, pods int
}

// rowsShapes are the budget's shapes: the largest reference replica of
// single-pod Instances and a quarter of it, 160 gangs of a leader and seven
// workers, and the largest reference gang service, 1,725 gangs of a
// leader and one worker.
func rowsShapes() []rowsShape {
	return []rowsShape{
		{name: "1000x1", instances: 1000, pods: 1},
		{name: "4000x1", instances: 4000, pods: 1},
		{name: "160x8", instances: 160, pods: 8},
		{name: "1725x2", instances: 1725, pods: 2},
	}
}

// restingComponent is a Component at rest as the hold pass reads it: the
// plan's entry for every Instance at the layout the shape runs, and every
// row Ready on the spec revision with every pod serving.
func restingComponent(shape rowsShape) (types.ComponentPlan, []types.InstanceStatus) {
	layout := []types.RunnerPlan{{Name: types.RunnerDefault, Size: 1}}
	if shape.pods > 1 {
		layout = []types.RunnerPlan{{Name: types.RunnerLeader, Size: 1}, {Name: types.RunnerWorker, Size: int32(shape.pods - 1)}}
	}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  int32(shape.instances),
		Instances: make([]types.InstancePlan, shape.instances),
		Runners:   layout,
	}
	statuses := make([]types.InstanceStatus, shape.instances)
	pods := int32(shape.pods)
	for i := range statuses {
		plan.Instances[i] = types.InstancePlan{Index: int32(i), Incarnation: 1, Runners: layout}
		statuses[i] = types.InstanceStatus{
			Index: int32(i), Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "svc-engine-rev-a",
			PodCount: pods, ReadyPodCount: pods, ServingPodCount: pods, AvailablePodCount: pods, ScheduledPodCount: pods,
			Admitted: true,
		}
	}
	return plan, statuses
}

// rowsSink keeps the rows a measured build makes from being optimized away.
var rowsSink []Row

// checkRowsAtRest holds what the rows read at rest: one row per observed
// row in order, each at the plan's pod count with the plan's entry, none
// held out by the scale-down.
func checkRowsAtRest(t *testing.T, shape rowsShape, plan types.ComponentPlan, statuses []types.InstanceStatus) {
	t.Helper()
	rows := RowsForPlan(plan, statuses, nil)
	if len(rows) != len(statuses) {
		t.Fatalf("%s: %d rows over %d observed rows", shape.name, len(rows), len(statuses))
	}
	for i := range rows {
		if rows[i].Status.Index != statuses[i].Index || rows[i].Desired != int32(shape.pods) || rows[i].Instance != &plan.Instances[i] || rows[i].Excluded {
			t.Fatalf("%s: row %d reads index %d, %d desired pods, the plan's entry %t, excluded %t; a resting row reads its own index, the plan's %d pods, the plan's entry and no exclusion",
				shape.name, i, rows[i].Status.Index, rows[i].Desired, rows[i].Instance == &plan.Instances[i], rows[i].Excluded, shape.pods)
		}
	}
}

// BenchmarkRowsForPlanAtRest is the cost of building the hold pass's rows
// over a Component at rest, per shape.
func BenchmarkRowsForPlanAtRest(b *testing.B) {
	for _, shape := range rowsShapes() {
		plan, statuses := restingComponent(shape)
		b.Run(shape.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rowsSink = RowsForPlan(plan, statuses, nil)
			}
		})
	}
}

// TestRowsForPlanAtRestStaysWithinBudget holds the allocations and the bytes
// of building the hold pass's rows over a Component at rest, as every pass
// builds them ahead of the hold pass, to the recorded golden, at 1,000 and
// 4,000 single-pod Instances, 160 gangs of eight and 1,725 gangs of two.
// Beside the golden: one row per observed row, in order, each at the plan's
// pod count with the plan's entry and none held out.
func TestRowsForPlanAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "rows_allocations.json"), *updateRowsGolden)
	defer golden.Close()
	for _, shape := range rowsShapes() {
		plan, statuses := restingComponent(shape)
		checkRowsAtRest(t, shape, plan, statuses)
		golden.Check(shape.name+"/rows/allocations", func() { rowsSink = RowsForPlan(plan, statuses, nil) })
		golden.CheckBytes(shape.name+"/rows/bytes", func() { rowsSink = RowsForPlan(plan, statuses, nil) })
	}
}
