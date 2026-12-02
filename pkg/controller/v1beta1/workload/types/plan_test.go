package types

import (
	"flag"
	randv1 "math/rand"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
)

// TestDeadlineAt pins the unconfigured case: with no readiness window an
// operation must open with NO deadline (the zero Time the backstop reads
// as "never expires"), never one equal to its own start time, which the
// very next pass would read as already elapsed.
func TestDeadlineAt(t *testing.T) {
	now := metav1.NewTime(time.Now().Truncate(time.Second))

	if got := DeadlineAt(now, 30*time.Minute); !got.Time.Equal(now.Add(30 * time.Minute)) {
		t.Errorf("configured window: got %v want %v", got, now.Add(30*time.Minute))
	}
	for _, timeout := range []time.Duration{0, -time.Minute} {
		if got := DeadlineAt(now, timeout); !got.IsZero() {
			t.Errorf("timeout %v: got deadline %v want the zero Time", timeout, got)
		}
	}
}

// A per-Instance topology key overrides the Component's; a row with none
// falls back so a plan need only name the exceptions.
func TestComponentPlanTopologyKeyForInstance(t *testing.T) {
	plan := ComponentPlan{
		TopologyKey:          "rack",
		InstanceTopologyKeys: map[int32]string{1: "island-a"},
	}
	if got := plan.TopologyKeyForInstance(1); got != "island-a" {
		t.Errorf("per-Instance key: got %q want %q", got, "island-a")
	}
	if got := plan.TopologyKeyForInstance(2); got != "rack" {
		t.Errorf("fallback: got %q want %q", got, "rack")
	}
}

func TestInstancePlanTotalPodsSumsEveryRunner(t *testing.T) {
	plan := InstancePlan{Runners: []RunnerPlan{{Size: 1}, {Size: 4}}}
	if got := plan.TotalPods(); got != 5 {
		t.Errorf("total pods: got %d want 5", got)
	}
	if got := (InstancePlan{}).TotalPods(); got != 0 {
		t.Errorf("no runners: got %d want 0", got)
	}
}

// The surge slot must avoid both the steady-state indices and the slots
// siblings claimed this pass but have not materialized yet: sharing one
// releases every source at once when the shared surge turns Ready.
func TestAllocateSurgeIndexExcludesClaimedSlots(t *testing.T) {
	claimed := int32(1)
	instances := []InstanceStatus{
		{Index: 0, Operation: &InstanceOperation{SurgeIndex: &claimed}},
		{Index: 2},
	}
	if got := AllocateSurgeIndex(instances); got != 3 {
		t.Errorf("lowest slot free of indices and claims: got %d want 3", got)
	}
	if got := AllocateSurgeIndex(nil); got != 0 {
		t.Errorf("an empty Component starts at 0: got %d", got)
	}
	if got := AllocateSurgeIndex([]InstanceStatus{{Index: 1}}); got != 0 {
		t.Errorf("a hole below the highest index is still the lowest free: got %d want 0", got)
	}
}

// TestSurgeIndexAllocator_ListsTheIndexesThePassClaimed: the allocator
// keeps the indexes the surges of its pass took apart from the ones the
// rows held when it was built, so the create pass can leave them to the
// surges; an index offered and never claimed is not among them.
func TestSurgeIndexAllocator_ListsTheIndexesThePassClaimed(t *testing.T) {
	surges := NewSurgeIndexAllocator([]InstanceStatus{{Index: 1}, {Index: 2}})
	if got := surges.Claimed(); got != nil {
		t.Fatalf("nothing claimed yet: got %v", got)
	}
	first := surges.Next()
	surges.Claim(first)
	second := surges.Next()
	if first != 0 || second != 3 {
		t.Fatalf("the pass takes 0 then is offered 3: got %d and %d", first, second)
	}
	if got := surges.Claimed(); len(got) != 1 {
		t.Fatalf("one index claimed, the offered one not among them: got %v", got)
	} else if _, ok := got[0]; !ok {
		t.Fatalf("index 0 should be the claimed one: got %v", got)
	}
}

// TestSurgeIndexAllocator_HandsOutTheLowestFreeIndexesInOrder: rows 0, 1,
// 2, 4 and 6 serve, row 1's surge in flight has claimed 3 and row 4's has
// claimed 8. The surges of one pass take 5, 7, 9, 10 and 11 in that order:
// the lowest index no row holds and no surge has claimed, each once. An
// index offered but not claimed is offered again. The index is in the
// replacement's pod names, so the sequence is part of what an operator
// sees.
func TestSurgeIndexAllocator_HandsOutTheLowestFreeIndexesInOrder(t *testing.T) {
	three, eight := int32(3), int32(8)
	rows := []InstanceStatus{
		{Index: 0},
		{Index: 1, Operation: &InstanceOperation{SurgeIndex: &three}},
		{Index: 2},
		{Index: 4, Operation: &InstanceOperation{SurgeIndex: &eight}},
		{Index: 6},
	}
	surges := NewSurgeIndexAllocator(rows)
	if got := surges.Next(); got != 5 {
		t.Fatalf("first surge: got %d want 5", got)
	}
	if got := surges.Next(); got != 5 {
		t.Fatalf("an index not yet claimed is offered again: got %d want 5", got)
	}
	var got []int32
	for i := 0; i < 5; i++ {
		idx := surges.Next()
		surges.Claim(idx)
		got = append(got, idx)
	}
	if diff := cmp.Diff([]int32{5, 7, 9, 10, 11}, got); diff != "" {
		t.Errorf("surge indexes of the pass (-want +got):\n%s", diff)
	}
	if got := AllocateSurgeIndex(rows); got != 5 {
		t.Errorf("one index outside a pass: got %d want 5", got)
	}
}

// TestSurgeIndexAllocator_AgreesWithOneReadOfTheRowsPerSurge: over random
// rows and claims, the indexes one pass's allocator hands out, each
// claimed in turn, are the ones a fresh read of the rows gives each surge
// once the earlier surges' claims are recorded on their sources, as the
// gang surge records its claim in the snapshot.
func TestSurgeIndexAllocator_AgreesWithOneReadOfTheRowsPerSurge(t *testing.T) {
	rng := randv1.New(randv1.NewSource(3137))
	for round := 0; round < 2000; round++ {
		var rows []InstanceStatus
		for idx := int32(0); idx < 48; idx++ {
			if rng.Intn(3) == 0 {
				continue
			}
			row := InstanceStatus{Index: idx}
			if rng.Intn(6) == 0 {
				claim := int32(rng.Intn(60))
				row.Operation = &InstanceOperation{SurgeIndex: &claim}
			}
			rows = append(rows, row)
		}
		surges := NewSurgeIndexAllocator(append([]InstanceStatus(nil), rows...))
		for i := range rows {
			if rows[i].Operation != nil {
				continue
			}
			want := AllocateSurgeIndex(rows)
			got := surges.Next()
			if got != want {
				t.Fatalf("round %d, source %d: the pass's allocator offers %d, one read of the rows gives %d", round, rows[i].Index, got, want)
			}
			surges.Claim(got)
			claimed := got
			rows[i].Operation = &InstanceOperation{SurgeIndex: &claimed}
		}
	}
}

// TestComponentPlan_RunnersFor pins how an Instance's layout is resolved for
// the revision it renders: the target's layout at the width that revision
// recorded, the target's own layout for the target or a revision recording
// no width, and the Instance's entry when the plan carries no target layout.
func TestComponentPlan_RunnersFor(t *testing.T) {
	gang := []RunnerPlan{{Name: RunnerLeader, Size: 1}, {Name: RunnerWorker, Size: 3}}
	plan := ComponentPlan{
		Runners:              gang,
		WorkerSizeByRevision: map[string]int32{"svc-engine-old00000": 2},
	}
	inst := InstancePlan{Index: 0, Runners: []RunnerPlan{{Name: RunnerLeader, Size: 1}, {Name: RunnerWorker, Size: 9}}}

	if got := plan.RunnersFor(inst, "svc-engine-old00000"); got[1].Size != 2 || got[0].Size != 1 || len(got) != 2 {
		t.Fatalf("a recorded width is rendered: got %+v", got)
	}
	if got := plan.RunnersFor(inst, "svc-engine-new00000"); got[1].Size != 3 {
		t.Fatalf("a revision recording no width renders the target's: got %+v", got)
	}
	if got := plan.RunnersFor(inst, ""); got[1].Size != 3 {
		t.Fatalf("no revision renders the target's layout: got %+v", got)
	}
	if plan.Runners[1].Size != 3 {
		t.Fatalf("RunnersFor must leave the target layout as it was: %+v", plan.Runners)
	}
	bare := ComponentPlan{WorkerSizeByRevision: map[string]int32{"svc-engine-old00000": 2}}
	if got := bare.RunnersFor(inst, "svc-engine-old00000"); got[1].Size != 2 {
		t.Fatalf("without a target layout the Instance's entry is the base: got %+v", got)
	}
	single := ComponentPlan{Runners: []RunnerPlan{{Name: RunnerDefault, Size: 1}}, WorkerSizeByRevision: map[string]int32{"svc-router-old00000": 2}}
	if got := single.RunnersFor(InstancePlan{}, "svc-router-old00000"); len(got) != 1 || got[0].Size != 1 {
		t.Fatalf("a single-pod layout has no width to set: got %+v", got)
	}
}

// TestComponentPlan_TotalPodsFor holds the count of the layout an Instance
// renders at a revision, read without building it: the target's layout at
// the width the revision recorded, the target's own width for a revision
// recording none or no revision, and the Instance's entry when the plan
// carries no target layout.
func TestComponentPlan_TotalPodsFor(t *testing.T) {
	plan := ComponentPlan{
		Runners:              []RunnerPlan{{Name: RunnerLeader, Size: 1}, {Name: RunnerWorker, Size: 3}},
		WorkerSizeByRevision: map[string]int32{"svc-engine-old00000": 2, "": 7},
	}
	inst := InstancePlan{Index: 0, Runners: []RunnerPlan{{Name: RunnerLeader, Size: 1}, {Name: RunnerWorker, Size: 9}}}
	cases := []struct {
		name string
		plan ComponentPlan
		rev  string
		want int32
	}{
		{name: "a recorded width is counted", plan: plan, rev: "svc-engine-old00000", want: 3},
		{name: "a revision recording no width counts the target's", plan: plan, rev: "svc-engine-new00000", want: 4},
		{name: "no revision counts the target's layout, whatever the map records under the empty name", plan: plan, rev: "", want: 4},
		{name: "without a target layout the Instance's entry is counted at the recorded width",
			plan: ComponentPlan{WorkerSizeByRevision: map[string]int32{"svc-engine-old00000": 2}}, rev: "svc-engine-old00000", want: 3},
		{name: "without a target layout the Instance's entry is counted as it is",
			plan: ComponentPlan{}, rev: "svc-engine-new00000", want: 10},
		{name: "a single-pod layout has no width to set",
			plan: ComponentPlan{Runners: []RunnerPlan{{Name: RunnerDefault, Size: 1}}, WorkerSizeByRevision: map[string]int32{"svc-router-old00000": 2}}, rev: "svc-router-old00000", want: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.plan.TotalPodsFor(inst, tc.rev); got != tc.want {
				t.Errorf("TotalPodsFor = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestComponentPlan_TotalPodsFor_CountsTheLayoutRunnersForBuilds draws
// 200,000 plans (a target layout of one default runner, a leader beside
// zero to seven workers, two worker runners, or none; an Instance entry of
// the same kinds; widths recorded for none, some or every revision, the
// empty name included) and holds TotalPodsFor at every revision, the empty
// and an unrecorded one included, to the pod count of the layout
// RunnersFor builds.
func TestComponentPlan_TotalPodsFor_CountsTheLayoutRunnersForBuilds(t *testing.T) {
	r := randv1.New(randv1.NewSource(25))
	layouts := func() []RunnerPlan {
		switch r.Intn(5) {
		case 0:
			return nil
		case 1:
			return []RunnerPlan{{Name: RunnerDefault, Size: 1}}
		case 2:
			return []RunnerPlan{{Name: RunnerLeader, Size: 1}, {Name: RunnerWorker, Size: int32(r.Intn(8))}}
		case 3:
			return []RunnerPlan{{Name: RunnerLeader, Size: 1}, {Name: RunnerWorker, Size: int32(r.Intn(8))}, {Name: RunnerWorker, Size: int32(r.Intn(8))}}
		default:
			return []RunnerPlan{{Name: RunnerWorker, Size: int32(r.Intn(8))}, {Name: RunnerDefault, Size: int32(r.Intn(3))}}
		}
	}
	revisions := []string{"", "svc-engine-rev-a", "svc-engine-rev-b", "svc-engine-rev-c"}
	var draws, counted int
	for draws < 200000 {
		plan := ComponentPlan{Runners: layouts(), WorkerSizeByRevision: map[string]int32{}}
		for _, rev := range revisions {
			if r.Intn(2) == 0 {
				plan.WorkerSizeByRevision[rev] = int32(r.Intn(9))
			}
		}
		inst := InstancePlan{Index: int32(r.Intn(4)), Runners: layouts()}
		for _, rev := range append(revisions, "svc-engine-rev-unrecorded") {
			want := InstancePlan{Runners: plan.RunnersFor(inst, rev)}.TotalPods()
			if got := plan.TotalPodsFor(inst, rev); got != want {
				t.Fatalf("plan %+v, Instance %+v, revision %q: TotalPodsFor = %d, the layout RunnersFor builds has %d pods", plan, inst, rev, got, want)
			}
			counted += int(want)
			draws++
		}
	}
	t.Logf("%d readings, %d pods counted", draws, counted)
}

// TestComponentPlan_InstanceAt holds the lookup to the plan: a dense plan,
// a sparse one (gaps below, above and between its entries, as a plan reads
// after a scale-down or during a surge), an empty one and an index the plan
// does not cover.
func TestComponentPlan_InstanceAt(t *testing.T) {
	entries := func(indexes ...int32) []InstancePlan {
		out := make([]InstancePlan, len(indexes))
		for i, idx := range indexes {
			out[i] = InstancePlan{Index: idx, Runners: []RunnerPlan{{Name: RunnerDefault, Size: idx + 1}}}
		}
		return out
	}
	tests := []struct {
		name    string
		plan    ComponentPlan
		covered []int32
		missing []int32
	}{
		{name: "dense", plan: ComponentPlan{Instances: entries(0, 1, 2, 3)}, covered: []int32{0, 1, 2, 3}, missing: []int32{-1, 4, 100}},
		{name: "sparse", plan: ComponentPlan{Instances: entries(0, 2, 5, 9)}, covered: []int32{0, 2, 5, 9}, missing: []int32{-1, 1, 3, 4, 6, 10}},
		{name: "sparse from above", plan: ComponentPlan{Instances: entries(3, 4, 5, 7)}, covered: []int32{3, 4, 5, 7}, missing: []int32{0, 1, 2, 6, 8}},
		{name: "empty", plan: ComponentPlan{}, missing: []int32{0, 1}},
	}
	for _, tc := range tests {
		for _, idx := range tc.covered {
			inst := tc.plan.InstanceAt(idx)
			if inst == nil || inst.Index != idx {
				t.Errorf("%s: InstanceAt(%d) = %v, want the entry with that index", tc.name, idx, inst)
				continue
			}
			if got := tc.plan.DesiredPodsFor(idx, 42); got != idx+1 {
				t.Errorf("%s: DesiredPodsFor(%d) = %d, want the entry's %d pods", tc.name, idx, got, idx+1)
			}
		}
		for _, idx := range tc.missing {
			if inst := tc.plan.InstanceAt(idx); inst != nil {
				t.Errorf("%s: InstanceAt(%d) = entry %d, want nil", tc.name, idx, inst.Index)
			}
			if got := tc.plan.DesiredPodsFor(idx, 42); got != 42 {
				t.Errorf("%s: DesiredPodsFor(%d) = %d, want the observed 42", tc.name, idx, got)
			}
		}
	}
}

// TestComponentPlan_InstanceAt_AliasesThePlan holds that the entry handed
// back is the plan's own, not a copy.
func TestComponentPlan_InstanceAt_AliasesThePlan(t *testing.T) {
	plan := ComponentPlan{Instances: []InstancePlan{{Index: 0}, {Index: 1}}}
	if got := plan.InstanceAt(1); got != &plan.Instances[1] {
		t.Fatalf("InstanceAt(1) = %p, want the plan's entry at %p", got, &plan.Instances[1])
	}
}

// The plan uses the worker count recorded for the requested revision when one is available.

// layoutOf is a leader beside workers wide workers.
func layoutOf(workers int32) []RunnerPlan {
	return []RunnerPlan{{Name: RunnerLeader, Size: 1}, {Name: RunnerWorker, Size: workers}}
}

// runnersForPicture is one reading of an Instance's layout at a revision.
type runnersForPicture struct {
	name string
	plan ComponentPlan
	inst InstancePlan
	rev  string
	want []RunnerPlan
}

// runnersForPictures are the layouts an Instance renders: the plan's
// layout, or the Instance's own entry when the plan carries none, every
// worker at the width the revision recorded when the plan knows it, in the
// layout's order, and nil when there is no layout.
func runnersForPictures() []runnersForPicture {
	single := []RunnerPlan{{Name: RunnerDefault, Size: 1}}
	widths := map[string]int32{"rev-a": 7, "rev-b": 3, "rev-z": 0}
	planned := ComponentPlan{Runners: layoutOf(7), WorkerSizeByRevision: widths}
	bare := ComponentPlan{WorkerSizeByRevision: widths}
	return []runnersForPicture{
		{name: "the plan's layout at the width the revision recorded", plan: planned, inst: InstancePlan{Runners: single}, rev: "rev-b", want: layoutOf(3)},
		{name: "the plan's layout at its own width when the revision recorded that width", plan: planned, inst: InstancePlan{Runners: layoutOf(2)}, rev: "rev-a", want: layoutOf(7)},
		{name: "the plan's layout as the target renders it at a revision with no recorded width", plan: planned, inst: InstancePlan{Runners: layoutOf(2)}, rev: "rev-unknown", want: layoutOf(7)},
		{name: "the plan's layout as the target renders it at no revision", plan: planned, inst: InstancePlan{Runners: layoutOf(2)}, rev: "", want: layoutOf(7)},
		{name: "the plan's layout at a recorded width of zero keeps the leader", plan: planned, inst: InstancePlan{}, rev: "rev-z", want: layoutOf(0)},
		{name: "the Instance's entry at the recorded width when the plan carries no layout", plan: bare, inst: InstancePlan{Runners: layoutOf(9)}, rev: "rev-b", want: layoutOf(3)},
		{name: "the Instance's entry at its own width at a revision with no recorded width", plan: bare, inst: InstancePlan{Runners: layoutOf(9)}, rev: "rev-unknown", want: layoutOf(9)},
		{name: "the Instance's entry at its own width at no revision", plan: bare, inst: InstancePlan{Runners: layoutOf(9)}, rev: "", want: layoutOf(9)},
		{name: "nil when neither the plan nor the Instance carries a layout", plan: bare, inst: InstancePlan{}, rev: "rev-a", want: nil},
		{name: "nil for an empty layout on both", plan: ComponentPlan{Runners: []RunnerPlan{}, WorkerSizeByRevision: widths}, inst: InstancePlan{Runners: []RunnerPlan{}}, rev: "rev-a", want: nil},
		{name: "the Instance's entry when the plan's layout is empty", plan: ComponentPlan{Runners: []RunnerPlan{}, WorkerSizeByRevision: widths}, inst: InstancePlan{Runners: layoutOf(9)}, rev: "rev-b", want: layoutOf(3)},
		{name: "a single-pod layout keeps its one runner at a recorded width", plan: ComponentPlan{Runners: single, WorkerSizeByRevision: widths}, inst: InstancePlan{Runners: layoutOf(9)}, rev: "rev-b", want: single},
		{name: "every worker takes the width, the rest keep theirs, in order", plan: ComponentPlan{Runners: []RunnerPlan{{Name: RunnerWorker, Size: 2}, {Name: RunnerLeader, Size: 1}, {Name: RunnerWorker, Size: 5}, {Name: RunnerDefault, Size: 4}}, WorkerSizeByRevision: widths}, inst: InstancePlan{}, rev: "rev-b", want: []RunnerPlan{{Name: RunnerWorker, Size: 3}, {Name: RunnerLeader, Size: 1}, {Name: RunnerWorker, Size: 3}, {Name: RunnerDefault, Size: 4}}},
		{name: "the plan's layout with no widths recorded at all", plan: ComponentPlan{Runners: layoutOf(7)}, inst: InstancePlan{Runners: layoutOf(2)}, rev: "rev-b", want: layoutOf(7)},
	}
}

// TestComponentPlan_RunnersFor_OnEveryPicture holds the layout an Instance
// renders at a revision on every picture, runner for runner and in order,
// and nil (not an empty layout) where there is nothing to render.
func TestComponentPlan_RunnersFor_OnEveryPicture(t *testing.T) {
	for _, c := range runnersForPictures() {
		t.Run(c.name, func(t *testing.T) {
			got := c.plan.RunnersFor(c.inst, c.rev)
			if diff := cmp.Diff(c.want, got); diff != "" {
				t.Errorf("layout (-want +got):\n%s", diff)
			}
			if c.want == nil && got != nil {
				t.Errorf("layout is %#v, want nil", got)
			}
			if count := c.plan.TotalPodsFor(c.inst, c.rev); count != (InstancePlan{Runners: got}).TotalPods() {
				t.Errorf("TotalPodsFor counts %d pods, the layout has %d", count, (InstancePlan{Runners: got}).TotalPods())
			}
		})
	}
}

// TestComponentPlan_RunnersFor_LeavesThePlanAndTheEntryAsTheyWere: reading
// a layout at another width changes neither the plan's layout nor the
// Instance's entry, and the layout read at another width is the caller's
// own, so writing into it reaches neither.
func TestComponentPlan_RunnersFor_LeavesThePlanAndTheEntryAsTheyWere(t *testing.T) {
	widths := map[string]int32{"rev-b": 3}
	plan := ComponentPlan{Runners: layoutOf(7), WorkerSizeByRevision: widths}
	inst := InstancePlan{Runners: layoutOf(5)}

	fromPlan := plan.RunnersFor(inst, "rev-b")
	if diff := cmp.Diff(layoutOf(3), fromPlan); diff != "" {
		t.Fatalf("layout at the recorded width (-want +got):\n%s", diff)
	}
	fromPlan[1].Size = 99
	fromPlan[0].Name = "elsewhere"
	if diff := cmp.Diff(layoutOf(7), plan.Runners); diff != "" {
		t.Errorf("the plan's layout after a reading at another width and a write into it (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(layoutOf(5), inst.Runners); diff != "" {
		t.Errorf("the Instance's entry after a reading at another width and a write into it (-want +got):\n%s", diff)
	}

	bare := ComponentPlan{WorkerSizeByRevision: widths}
	fromEntry := bare.RunnersFor(inst, "rev-b")
	if diff := cmp.Diff(layoutOf(3), fromEntry); diff != "" {
		t.Fatalf("entry at the recorded width (-want +got):\n%s", diff)
	}
	fromEntry[1].Size = 99
	if diff := cmp.Diff(layoutOf(5), inst.Runners); diff != "" {
		t.Errorf("the Instance's entry after its own reading at another width and a write into it (-want +got):\n%s", diff)
	}

	for _, rev := range []string{"rev-b", "rev-unknown", ""} {
		plan.RunnersFor(inst, rev)
		bare.RunnersFor(inst, rev)
	}
	if diff := cmp.Diff(layoutOf(7), plan.Runners); diff != "" {
		t.Errorf("the plan's layout after readings at every kind of revision (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(layoutOf(5), inst.Runners); diff != "" {
		t.Errorf("the Instance's entry after readings at every kind of revision (-want +got):\n%s", diff)
	}
}

// Reading a runner layout agrees with resolving it on a copy.

// runnersForCopied is the reading RunnersFor replaces, kept here as the
// reference: the layout copied for every Instance, then every worker set
// to the width the revision recorded.
func runnersForCopied(p ComponentPlan, inst InstancePlan, rev string) []RunnerPlan {
	base := p.Runners
	if len(base) == 0 {
		base = inst.Runners
	}
	out := append([]RunnerPlan(nil), base...)
	size, known := p.WorkerSizeByRevision[rev]
	if rev == "" || !known {
		return out
	}
	for i := range out {
		if out[i].Name == RunnerWorker {
			out[i].Size = size
		}
	}
	return out
}

// randomLayout is one of the layouts a plan or an Instance's entry carries:
// none, an empty one, a single runner, a leader and workers of any width,
// workers on both sides of a leader, or a leader alone.
func randomLayout(rng *rand.Rand) []RunnerPlan {
	switch rng.IntN(6) {
	case 0:
		return nil
	case 1:
		return []RunnerPlan{}
	case 2:
		return []RunnerPlan{{Name: RunnerDefault, Size: 1}}
	case 3:
		return layoutOf(int32(rng.IntN(9)))
	case 4:
		return []RunnerPlan{{Name: RunnerWorker, Size: int32(rng.IntN(5))}, {Name: RunnerLeader, Size: 1}, {Name: RunnerWorker, Size: int32(rng.IntN(5))}}
	default:
		return []RunnerPlan{{Name: RunnerLeader, Size: 1}}
	}
}

// randomLayoutDraw is one plan, one Instance and one revision: widths
// recorded for some revisions or none, the revision asked for among them or
// not, equal to the layout's width or not, and empty one draw in eight.
func randomLayoutDraw(rng *rand.Rand) (ComponentPlan, InstancePlan, string) {
	plan := ComponentPlan{Runners: randomLayout(rng)}
	inst := InstancePlan{Index: int32(rng.IntN(5000)), Runners: randomLayout(rng)}
	revisions := []string{"rev-a", "rev-b", "rev-c", "rev-d"}
	if rng.IntN(4) > 0 {
		plan.WorkerSizeByRevision = map[string]int32{}
		for _, revision := range revisions {
			if rng.IntN(2) == 0 {
				plan.WorkerSizeByRevision[revision] = int32(rng.IntN(9))
			}
		}
	}
	rev := revisions[rng.IntN(len(revisions))]
	if rng.IntN(8) == 0 {
		rev = ""
	}
	return plan, inst, rev
}

// sameLayout reports whether got is layout itself, not a copy of it.
func sameLayout(got, layout []RunnerPlan) bool {
	return len(got) > 0 && len(layout) > 0 && &got[0] == &layout[0]
}

// TestComponentPlan_RunnersFor_AgreesWithTheCopyingFormOnRandomPlans draws
// 200,000 plans and holds the layout RunnersFor reads to the copied one,
// runner for runner and nil where the copy is nil; the plan's and the
// Instance's layouts are as they were after the reading, and a layout read
// at another width is the caller's own, so a write into it reaches
// neither.
func TestComponentPlan_RunnersFor_AgreesWithTheCopyingFormOnRandomPlans(t *testing.T) {
	rng := rand.New(rand.NewPCG(27, 1106))
	const draws = 200000
	var shared, copied, none int
	for draw := 0; draw < draws; draw++ {
		plan, inst, rev := randomLayoutDraw(rng)
		planBefore := slices.Clone(plan.Runners)
		instBefore := slices.Clone(inst.Runners)
		want := runnersForCopied(plan, inst, rev)
		got := plan.RunnersFor(inst, rev)
		if diff := cmp.Diff(want, got); diff != "" || (want == nil) != (got == nil) {
			t.Fatalf("draw %d: plan %+v, entry %+v, revision %q: layout (-copied +read):\n%s\nnil: copied %t, read %t", draw, plan, inst, rev, diff, want == nil, got == nil)
		}
		if count := plan.TotalPodsFor(inst, rev); count != (InstancePlan{Runners: got}).TotalPods() {
			t.Fatalf("draw %d: TotalPodsFor counts %d, the layout has %d", draw, count, (InstancePlan{Runners: got}).TotalPods())
		}
		switch {
		case got == nil:
			none++
		case sameLayout(got, plan.Runners) || sameLayout(got, inst.Runners):
			shared++
		default:
			copied++
			got[0].Size = -1
		}
		if !slices.Equal(planBefore, plan.Runners) || !slices.Equal(instBefore, inst.Runners) {
			t.Fatalf("draw %d: the reading at %q changed the plan's layout (%+v, was %+v) or the entry (%+v, was %+v)", draw, rev, plan.Runners, planBefore, inst.Runners, instBefore)
		}
	}
	t.Logf("%d draws: %d read a layout itself, %d a copy at another width, %d none", draws, shared, copied, none)
}

// Reading runner layouts for an idle component has a fixed allocation budget.

var updateLayoutGolden = flag.Bool("update-layout", false, "re-record testdata/layout_allocations.json from this run")

// layoutShape is one shape of a Component at rest: how many Instances it
// has and how many pods each runs.
type layoutShape struct {
	name            string
	instances, pods int
}

// layoutShapes are the budget's shapes: the largest reference replica of
// single-pod Instances and a quarter of it, 160 gangs of a leader and seven
// workers, and the largest reference gang service, 1,725 gangs of a
// leader and one worker.
func layoutShapes() []layoutShape {
	return []layoutShape{
		{name: "1000x1", instances: 1000, pods: 1},
		{name: "4000x1", instances: 4000, pods: 1},
		{name: "160x8", instances: 160, pods: 8},
		{name: "1725x2", instances: 1725, pods: 2},
	}
}

// restingRevision is the revision every Instance of a resting Component
// runs, which is the roll's target.
const restingRevision = "svc-engine-rev-a"

// restingPlan is the plan of a Component at rest as BuildPlan builds it:
// the layout the spec revision renders, every Instance's entry at that
// layout, and the width the spec revision recorded for a gang.
func restingPlan(shape layoutShape) ComponentPlan {
	layout := []RunnerPlan{{Name: RunnerDefault, Size: 1}}
	widths := map[string]int32{}
	if shape.pods > 1 {
		layout = []RunnerPlan{{Name: RunnerLeader, Size: 1}, {Name: RunnerWorker, Size: int32(shape.pods - 1)}}
		widths[restingRevision] = int32(shape.pods - 1)
	}
	plan := ComponentPlan{
		Component:            ComponentEngine,
		Replicas:             int32(shape.instances),
		Instances:            make([]InstancePlan, shape.instances),
		Runners:              layout,
		WorkerSizeByRevision: widths,
	}
	for i := range plan.Instances {
		plan.Instances[i] = InstancePlan{Index: int32(i), Incarnation: 1, Runners: layout}
	}
	return plan
}

// layoutSink keeps the layouts a measured read builds from being optimized
// away.
var layoutSink int

// readEveryLayout reads every Instance's layout at the revision it runs, as
// the create pass does on every pass.
func readEveryLayout(plan ComponentPlan) {
	runners := 0
	for i := range plan.Instances {
		runners += len(plan.RunnersFor(plan.Instances[i], restingRevision))
	}
	layoutSink = runners
}

// checkLayoutsAtRest holds what every Instance reads at rest: the layout
// the plan renders, runner for runner.
func checkLayoutsAtRest(t *testing.T, shape layoutShape, plan ComponentPlan) {
	t.Helper()
	for i := range plan.Instances {
		got := plan.RunnersFor(plan.Instances[i], restingRevision)
		if diff := cmp.Diff(plan.Runners, got); diff != "" {
			t.Fatalf("%s: Instance %d reads another layout than the plan renders (-want +got):\n%s", shape.name, i, diff)
		}
	}
}

// BenchmarkRunnersForAtRest is the cost of reading every Instance's layout
// at the revision it runs over a Component at rest, per shape.
func BenchmarkRunnersForAtRest(b *testing.B) {
	for _, shape := range layoutShapes() {
		plan := restingPlan(shape)
		b.Run(shape.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				readEveryLayout(plan)
			}
		})
	}
}

// TestRunnersForAtRestStaysWithinBudget holds the allocations and the bytes
// of reading every Instance's layout at the revision it runs over a
// Component at rest, to the recorded golden, at 1,000 and 4,000 single-pod
// Instances, 160 gangs of eight and 1,725 gangs of two. Beside the golden:
// every Instance reads the layout the plan renders.
func TestRunnersForAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "layout_allocations.json"), *updateLayoutGolden)
	defer golden.Close()
	for _, shape := range layoutShapes() {
		plan := restingPlan(shape)
		checkLayoutsAtRest(t, shape, plan)
		golden.Check(shape.name+"/layout/allocations", func() { readEveryLayout(plan) })
		golden.CheckBytes(shape.name+"/layout/bytes", func() { readEveryLayout(plan) })
	}
}
