package rolloutspec

import (
	"slices"
	"testing"
	"time"
)

// TestHoldReasonsAreReadAsTheEngineWordsThem holds the two readers of a
// hold's reason to the sentences the engine and the group's gate write.
func TestHoldReasonsAreReadAsTheEngineWordsThem(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		budget       int
		named        bool
		notServing   []int32
		// window is the window the reason states for the first Instance it
		// names, zero when it states none.
		window time.Duration
	}{
		{
			name:   "a repair held by the side's own budget names the Instances beside it",
			reason: "per-Component unavailability budget 1 exhausted (would become 2); Instance 4 not serving (pod p restarted since Ready, Ready again for less than the 60s window (40s left))",
			budget: 1, named: true, notServing: []int32{4}, window: time.Minute,
		},
		{
			name:   "a roll held by the Instances already on its revision names them",
			reason: "per-Component surge budget 2 exhausted (would become 3); Instances 0, 2 on revision svc-a-engine-6f8b1e6c not serving",
			budget: 2, named: true, notServing: []int32{0, 2},
		},
		{
			name:   "one Instance on the roll's revision and one beside it",
			reason: "per-Component unavailability budget 2 exhausted; Instance 3 on revision svc-a-engine-12ab34cd not serving; Instance 7 not serving (the Instance has no pod set yet)",
			budget: 2, named: true, notServing: []int32{3, 7},
		},
		{
			name:   "an Instance proving on the roll's revision reads as charged with its window",
			reason: "per-Component unavailability budget 1 exhausted (would become 2); Instance 0 on revision svc-a-engine-6f8b1e6c serving, not yet proven (pod p restarted since Ready, Ready again for less than the 60s window (50s left))",
			budget: 1, named: true, notServing: []int32{0}, window: time.Minute,
		},
		{
			name:   "a proving Instance and a down one on the roll's revision",
			reason: "update to svc-a-engine-6f8b1e6c held after 2 failed attempt(s): Error; Instance 0 on revision svc-a-engine-6f8b1e6c serving, not yet proven (pod p rebuilt after the failure recorded at 2026-01-02T03:04:05Z, Ready again for less than the 30s window (20s left)); Instance 1 on revision svc-a-engine-6f8b1e6c not serving",
			named:  false, notServing: []int32{0, 1}, window: 30 * time.Second,
		},
		{
			name:   "a proving Instance the restart drained in the same pass reads once with its window",
			reason: "update to svc-a-engine-6f8b1e6c in backoff after 1 failed attempt(s): Error; Instance 1 on revision svc-a-engine-6f8b1e6c serving, not yet proven (pod p restarted since Ready, Ready again for less than the 60s window (15s left)); restart took Instance 1 out of traffic after the roll read its pods as serving",
			named:  false, notServing: []int32{1}, window: time.Minute,
		},
		{
			name:   "a Held proving Instance with its exits reads as charged with its window",
			reason: "update to svc-a-engine-6f8b1e6c held after 3 failed attempt(s): CrashLoopBackOff; Instance 0 on revision svc-a-engine-6f8b1e6c serving, not yet proven (pod p restarted since Ready, Ready again for less than the 60s window (1m0s left)); publish a corrected revision, or fix the cause and set annotation ome.io/release-held-revision=svc-a-engine-6f8b1e6c to release the hold",
			named:  false, notServing: []int32{0}, window: time.Minute,
		},
		{
			name:   "the group's budget lists what it counts, spans included",
			reason: "unavailable budget 3 exhausted (current 3, in-flight 0, would become 4); counted as unavailable: Instances 3, 12 to 14 still being created, Instance 0 being rebuilt; Instance 9 not serving (an attempt takes its pods out of rotation)",
			budget: 3, named: true, notServing: []int32{0, 3, 9, 12, 13, 14},
		},
		{name: "a hold that names no budget is not read", reason: "update to rev-2 in backoff after 1 failed attempt(s): CrashLoopBackOff; Instance 1 on revision rev-2 not serving", notServing: []int32{1}},
		{name: "a budget spent by operations alone names no Instance", reason: "per-Component unavailability budget 2 exhausted (would become 3)", budget: 2, named: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budget, named := HoldBudget(tc.reason)
			if budget != tc.budget || named != tc.named {
				t.Errorf("the budget reads as %d (named %t), want %d (named %t)", budget, named, tc.budget, tc.named)
			}
			if got := HoldNamesNotServing(tc.reason); !slices.Equal(got, tc.notServing) {
				t.Errorf("the Instances named as not serving read as %v, want %v", got, tc.notServing)
			}
			windows := HoldStatesWindows(tc.reason)
			if tc.window == 0 && len(windows) != 0 || tc.window != 0 && (len(windows) != 1 || windows[tc.notServing[0]].Duration != tc.window) {
				t.Errorf("the stated windows read as %v, want %s for the first Instance named and no other", windows, tc.window)
			}
		})
	}
}

// TestALossRunIsRefusedAtTheSettleSpan holds the run to its two ends: the
// third tick in a row, or a second tick 15 seconds after the first.
func TestALossRunIsRefusedAtTheSettleSpan(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		// at are the clock of each tick the picture stands on, in seconds.
		at     []int
		refuse []bool
	}{
		{name: "three ticks in a row with the clock still", at: []int{0, 0, 0, 0}, refuse: []bool{false, false, true, false}},
		{name: "two ticks 15 seconds apart", at: []int{0, 15}, refuse: []bool{false, true}},
		{name: "two ticks 10 seconds apart are within the span", at: []int{0, 10}, refuse: []bool{false, false}},
		{name: "one tick, however late, is no run", at: []int{600}, refuse: []bool{false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var run LossRun
			for i, at := range tc.at {
				if _, _, refuse := run.Stands(start.Add(time.Duration(at) * time.Second)); refuse != tc.refuse[i] {
					t.Errorf("tick %d of the run: refused %t, want %t", i+1, refuse, tc.refuse[i])
				}
			}
			run.Ends()
			if _, _, refuse := run.Stands(start); refuse || run.Refused() {
				t.Errorf("a run that ended starts again at its first tick")
			}
		})
	}
}

// TestALossTallyCountsRoomByWhatTheHoldCharges holds the tally to the two
// counts: the engine's, which charges the Instances a hold names, and the
// count of operations alone.
func TestALossTallyCountsRoomByWhatTheHoldCharges(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var tally LossTally
	var run LossRun
	// A budget of 1 with one Instance credited: no room, and the count of operations alone has room.
	if _, _, _, refuse := tally.Read(&run, now, []Charge{{Budget: 1, Credited: 1}}); refuse {
		t.Fatalf("a hold with no room is refused")
	}
	// No hold at all beside the idle Instance.
	tally.Read(&run, now, nil)
	// A budget of 2 with one operation: room, three ticks in a row.
	var refused []bool
	for range 3 {
		charge, _, _, refuse := tally.Read(&run, now, []Charge{{Budget: 1, Operations: 1}, {Budget: 2, Operations: 1}})
		if charge.Budget != 2 {
			t.Fatalf("the charge with room is the second hold's, and the tally returns a budget of %d", charge.Budget)
		}
		refused = append(refused, refuse)
	}
	if !slices.Equal(refused, []bool{false, false, true}) {
		t.Errorf("the third tick with room is the one refused, and the tally refuses %v", refused)
	}
	want := LossTally{Idle: 5, Held: 4, Room: 3, Paced: 1, Differs: 1, Longest: 2}
	if tally != want {
		t.Errorf("the tally reads %+v, want %+v", tally, want)
	}
}
