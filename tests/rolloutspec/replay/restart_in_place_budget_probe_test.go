package replay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// restartInPlaceWalk is one walk of six Instances rolled in place two at a
// time with the manager restarted mid-roll. held names, for every tick
// whose pass is a new manager's first, the Instances that hold the
// budget's slots once that pass has run.
type restartInPlaceWalk struct {
	scenario string
	held     map[int][]int32
}

const restartInPlacePrefix = "six-instances-in-place-two-at-a-time-the-manager-restarted-"

// restartInPlaceWalks are the orders the lane stages: the restart right
// after the gates went off, between the transition record and the patch,
// once the pods are patched, at the first new pod, twice in a row, with a
// pod read one tick behind, and with the new manager's first start refused
// by the apiserver. That last pass opens nothing, so one slot stays free.
var restartInPlaceWalks = []restartInPlaceWalk{
	{restartInPlacePrefix + "as-the-first-two-leave-rotation", map[int][]int32{3: {0, 1}}},
	{restartInPlacePrefix + "between-the-transition-record-and-the-patch", map[int][]int32{4: {0, 1}}},
	{restartInPlacePrefix + "once-the-first-two-are-patched", map[int][]int32{5: {0, 1}}},
	{restartInPlacePrefix + "at-the-first-new-pod", map[int][]int32{6: {1, 2}}},
	{restartInPlacePrefix + "twice-as-the-first-two-leave-rotation", map[int][]int32{3: {0, 1}, 4: {0, 1}}},
	{restartInPlacePrefix + "with-a-pod-read-one-tick-behind", map[int][]int32{5: {0, 1}}},
	{restartInPlacePrefix + "and-its-first-start-refused", map[int][]int32{6: {1}}},
}

// restartInPlaceTick is what the probe reads off one tick: the budget, the
// Instances whose row carries an open roll, the Instances whose pod has
// the serving gate off, the Instances that hold a slot of the budget (an
// open roll, or no pod serving in a routed rotation), and the budget's
// answer to one more start.
type restartInPlaceTick struct {
	tick      int
	budget    int32
	open      []int32
	gateOff   []int32
	held      []int32
	projected int32
	denied    bool
}

// readRestartInPlaceTick reads one tick with the engine's own budget
// functions: the slots the rows hold are escalation.CurrentUnavailableInFlight,
// and one more start is put to escalation.BudgetDenies against every slot
// held, the way the update pass projects a start.
func readRestartInPlaceTick(view replay.TickView) restartInPlaceTick {
	pt := restartInPlaceTick{
		tick:   view.Tick,
		budget: escalation.PerComponentMaxUnavailableBudget(&types.RollingUpdate{MaxUnavailable: view.Spec.MaxUnavailable}, view.Spec.Replicas),
	}
	holds := map[int32]bool{}
	for _, row := range view.Rows {
		if escalation.CurrentUnavailableInFlight([]types.InstanceStatus{row}) > 0 {
			pt.open = append(pt.open, row.Index)
			holds[row.Index] = true
		}
	}
	for index := int32(0); index < view.Spec.Replicas; index++ {
		gateOn, serving := false, false
		for _, pod := range view.Pods[index] {
			gateOn = gateOn || podreadiness.IsServing(pod)
			serving = serving || podreadiness.ReadyAndServing(pod) && view.Routed[pod.Name] != ""
		}
		if !gateOn {
			pt.gateOff = append(pt.gateOff, index)
		}
		if !serving {
			holds[index] = true
		}
		if holds[index] {
			pt.held = append(pt.held, index)
		}
	}
	pt.projected, pt.denied = escalation.BudgetDenies(pt.budget, int32(len(pt.held)), 0)
	return pt
}

func (pt restartInPlaceTick) String() string {
	answer := "fits"
	if pt.denied {
		answer = "denied"
	}
	return fmt.Sprintf("tick=%d budget=%d open-rolls=%v gates-off=%v slots-held=%v one-more-start=%s (would become %d)\n",
		pt.tick, pt.budget, pt.open, pt.gateOff, pt.held, answer, pt.projected)
}

// TestRestartInPlaceBudgetProbe replays each walk with the observer on and
// records, after every pass, who holds the budget's slots and the budget's
// answer to one more start. The record is held to golden/<scenario>.gates
// like a trace. On top of the record the probe holds every tick to the
// budget of two, holds every serving gate that is off to an open roll in
// status, and holds the first pass of every new manager to the slots the
// walk names: with two held, the third start is denied.
func TestRestartInPlaceBudgetProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, walk := range restartInPlaceWalks {
		tc, ok := byName[walk.scenario]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.scenario)
		}
		t.Run(walk.scenario, func(t *testing.T) {
			var out strings.Builder
			var ticks []restartInPlaceTick
			observe := func(view replay.TickView) {
				pt := readRestartInPlaceTick(view)
				out.WriteString(pt.String())
				ticks = append(ticks, pt)
			}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
			if err != nil {
				t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
			}
			if want, err := os.ReadFile(tc.golden); err != nil || trace != string(want) {
				t.Fatalf("the trace of %s is not its golden (read error: %v); record it before reading it", walk.scenario, err)
			}
			holdGateRecord(t, walk.scenario, out.String())
			assertRestartInPlaceBudget(t, walk, ticks)
		})
	}
}

// holdGateRecord compares the record with golden/<scenario>.gates, or
// writes it under -update.
func holdGateRecord(t *testing.T, scenario, record string) {
	t.Helper()
	gates := filepath.Join("golden", scenario+".gates")
	if *update {
		if err := os.WriteFile(gates, []byte(record), 0o644); err != nil {
			t.Fatalf("write %s: %v", gates, err)
		}
		return
	}
	recorded, err := os.ReadFile(gates)
	if err != nil {
		t.Fatalf("read %s (run with -update to record it): %v", gates, err)
	}
	if string(recorded) != record {
		t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", scenario, gates, recorded, record)
	}
}

// assertRestartInPlaceBudget holds the ticks of one walk to the budget.
func assertRestartInPlaceBudget(t *testing.T, walk restartInPlaceWalk, ticks []restartInPlaceTick) {
	t.Helper()
	seen := 0
	for _, pt := range ticks {
		if int32(len(pt.held)) > pt.budget {
			t.Errorf("tick %d: Instances %v hold slots of a budget of %d", pt.tick, pt.held, pt.budget)
		}
		for _, index := range pt.gateOff {
			if !slices.Contains(pt.open, index) {
				t.Errorf("tick %d: the serving gate of Instance %d is off and its row carries no open roll (open rolls %v)", pt.tick, index, pt.open)
			}
		}
		want, restart := walk.held[pt.tick]
		if !restart {
			continue
		}
		seen++
		if !slices.Equal(pt.held, want) {
			t.Errorf("tick %d: after the new manager's first pass Instances %v hold the slots, want %v", pt.tick, pt.held, want)
		}
		if full := int32(len(want)) >= pt.budget; pt.denied != full {
			t.Errorf("tick %d: one more start denied=%v with Instances %v holding a budget of %d", pt.tick, pt.denied, pt.held, pt.budget)
		}
	}
	if seen != len(walk.held) {
		t.Errorf("the walk ran a pass on %d of the %d restart ticks it names", seen, len(walk.held))
	}
}
