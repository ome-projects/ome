package replay_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/tests/rolloutspec"
)

// TestCreditsReaderReadsTheRowsWindow locks the credits reader to the
// window a row names, one golden excerpt per window. Each case is a row
// of the instance table and one tick as the lane reads it: the rows'
// states as the tick starts, the moves the pass committed with the arrows
// that describe them, and the latest earlier walk of the row the event is
// about. The excerpt is held to the recorded golden, so a re-recorded
// scenario that no longer shows the tick fails here before the record
// drifts.
func TestCreditsReaderReadsTheRowsWindow(t *testing.T) {
	machine, err := rolloutspec.Load(machineName)
	if err != nil {
		t.Fatalf("load %s machine: %v", machineName, err)
	}
	g := newTraceGate(t, machine, nil)
	rows, err := rolloutspec.CreditRows(machine)
	if err != nil {
		t.Fatalf("rows: %v", err)
	}
	byID := map[string]rolloutspec.CreditRow{}
	for _, r := range rows {
		byID[r.ID] = r
	}
	for _, c := range creditWindowCases() {
		t.Run(c.name, func(t *testing.T) {
			r, ok := byID[c.row]
			if !ok {
				t.Fatalf("the instance table has no decided row %s", c.row)
			}
			c.goldenShowsTheExcerpt(t)
			why := g.unreachedBy(c.scenarioOfOneTick(), c.latestWalks(), r, rolloutspec.WindowsOf(machine, r))
			if got := why == ""; got != c.want {
				t.Errorf("shown=%v, want %v (%s)", got, c.want, why)
			}
		})
	}
}

// creditWindowCase is one row and one tick, with the golden lines the tick
// stands for.
type creditWindowCase struct {
	name     string
	row      string
	scenario string
	golden   []string
	event    tickEvent
	// others are the other events the tick stages beside the row's.
	others []tickEvent
	before map[int32]rowState
	moves  []rowMove
	latest []string
	want   bool
}

// goldenShowsTheExcerpt holds the case's lines to the recorded golden.
func (c creditWindowCase) goldenShowsTheExcerpt(t *testing.T) {
	t.Helper()
	if c.scenario == "" {
		return
	}
	golden, err := os.ReadFile(filepath.Join("golden", c.scenario+".trace"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	for _, line := range c.golden {
		if !strings.Contains(string(golden), line) {
			t.Errorf("golden %s no longer shows %q", c.scenario, line)
		}
	}
}

// scenarioOfOneTick is the case's tick as the lane reads it.
func (c creditWindowCase) scenarioOfOneTick() *scenarioLedger {
	events := append([]tickEvent{c.event}, c.others...)
	tl := &tickLedger{tick: 1, hadView: true, events: events, before: c.before, moves: c.moves, replicas: int32(len(c.before)), writes: map[int32]int{}}
	return &scenarioLedger{name: "excerpt", ticks: []*tickLedger{tl}}
}

// latestWalks is the latest earlier walk of the row the event is about.
func (c creditWindowCase) latestWalks() []map[int32][]string {
	walks := []map[int32][]string{{}}
	if c.latest == nil {
		return walks
	}
	idx := int32(0)
	if c.event.pod != nil {
		idx = *c.event.pod
	} else if c.event.instance != nil {
		idx = *c.event.instance
	}
	walks[0][idx] = c.latest
	return walks
}

// creditWindowCases lists one golden excerpt per window, with the shapes
// that must not read as that window beside each.
func creditWindowCases() []creditWindowCase {
	var out []creditWindowCase
	out = append(out, beforeWindowCases()...)
	out = append(out, boundaryWindowCases()...)
	return append(out, afterAndEveryWindowCases()...)
}

// beforeWindowCases: the before window of an unkeyed row.
func beforeWindowCases() []creditWindowCase {
	pod := func(i int32) *int32 { return &i }
	return []creditWindowCase{
		{
			name:     "before: the event lands on a row in the state and the row walks the arrow the event itself fires",
			row:      "Ready/pod.deleted[source]/before",
			scenario: "ready-pod-deleted-restart",
			golden: []string{
				"tick=2 apply pod.deleted[source] pod=svc-a-engine-0-default-0 now=t+0s",
				"tick=2 row=0 write incarnation=2 phase=Restarting",
			},
			event:  tickEvent{id: "pod.deleted", variant: "source", pod: pod(0)},
			before: map[int32]rowState{0: {state: "Ready"}},
			moves:  []rowMove{{index: 0, from: "Ready", to: "Restart/Drain", walks: []string{"T-ready-restart"}}},
			want:   true,
		},
		{
			name:   "before: a tick in which the row walks an arrow another event fired, that event staged, is that arrow's boundary",
			row:    "Ready/pod.deleted[source]/before",
			event:  tickEvent{id: "pod.deleted", variant: "source", pod: pod(0)},
			others: []tickEvent{{id: "spec.revision"}},
			before: map[int32]rowState{0: {state: "Ready"}},
			moves:  []rowMove{{index: 0, from: "Ready", to: "Update/Surge", walks: []string{"T-ready-surge"}}},
			want:   false,
		},
		{
			name:   "before: the same move with no push staged is the row's own: the arrow's event did not land",
			row:    "Ready/pod.deleted[source]/before",
			event:  tickEvent{id: "pod.deleted", variant: "source", pod: pod(0)},
			before: map[int32]rowState{0: {state: "Ready"}},
			moves:  []rowMove{{index: 0, from: "Ready", to: "Update/Surge", walks: []string{"T-ready-surge"}}},
			want:   true,
		},
	}
}

// boundaryWindowCases: the boundary window of a keyed row, from the one-pass force delete.
func boundaryWindowCases() []creditWindowCase {
	pod := func(i int32) *int32 { return &i }
	return []creditWindowCase{
		{
			name:     "boundary: the force delete ahead of the wave and the wave's removal in one pass walk T-delete-done",
			row:      "Delete/Drain/pod.stuckTerminating/boundary@T-delete-done",
			scenario: "delete-force",
			golden: []string{
				"tick=3 apply pod.stuckTerminating pod=svc-a-engine-1-default-0 deletionDeadline=t+0s now=t+5m0s",
				"tick=3 pod delete name=svc-a-engine-1-default-0 grace=0 uidPrecondition=set",
				"tick=3 row=1 remove incarnation=1 phase=Deleting",
			},
			event:  tickEvent{id: "pod.stuckTerminating", pod: pod(1)},
			before: map[int32]rowState{0: {state: "Ready"}, 1: {state: "Delete/Drain"}},
			moves:  []rowMove{{index: 1, from: "Delete/Drain", to: "Empty", walks: []string{"T-delete-done"}}},
			want:   true,
		},
		{
			name:   "boundary: with the pod's disappearance staged in the same tick, the removal is that arrow's boundary and not the row's before window",
			row:    "Delete/Drain/pod.stuckTerminating/before",
			event:  tickEvent{id: "pod.stuckTerminating", pod: pod(1)},
			others: []tickEvent{{id: "pod.deleted", variant: "source", pod: pod(1)}},
			before: map[int32]rowState{0: {state: "Ready"}, 1: {state: "Delete/Drain"}},
			moves:  []rowMove{{index: 1, from: "Delete/Drain", to: "Empty", walks: []string{"T-delete-done"}}},
			want:   false,
		},
		{
			name:   "boundary: with nothing else staged, the removal the observation set off keeps the row's before window too",
			row:    "Delete/Drain/pod.stuckTerminating/before",
			event:  tickEvent{id: "pod.stuckTerminating", pod: pod(1)},
			before: map[int32]rowState{0: {state: "Ready"}, 1: {state: "Delete/Drain"}},
			moves:  []rowMove{{index: 1, from: "Delete/Drain", to: "Empty", walks: []string{"T-delete-done"}}},
			want:   true,
		},
		{
			name:     "boundary: the keyed arrow's event lands and the row leaves along its own event's arrow instead, a redirect",
			row:      "Ready/spec.revision/boundary@T-ready-restart",
			scenario: "ready-gang-member-lost-retarget",
			golden: []string{
				"tick=3 apply pod.deleted[source] pod=svc-a-engine-0-worker-0 now=t+0s",
				"tick=3 apply spec.revision image=registry.example.com/runtime:v2 generation=1 now=t+0s",
				"tick=3 row=0 write incarnation=1 phase=Updating runningRevision=svc-a-engine-72a34684 targetRevision=svc-a-engine-9af65970 readySince=t+0s op=op#2{type=Update step=Surge",
			},
			event:  tickEvent{id: "spec.revision"},
			others: []tickEvent{{id: "pod.deleted", variant: "source", pod: pod(0)}},
			before: map[int32]rowState{0: {state: "Ready"}},
			moves:  []rowMove{{index: 0, from: "Ready", to: "Update/Surge", walks: []string{"T-ready-surge"}}},
			want:   true,
		},
		{
			name:   "boundary: the state alone does not show a boundary row",
			row:    "Delete/Drain/pod.stuckTerminating/boundary@T-delete-done",
			event:  tickEvent{id: "pod.stuckTerminating", pod: pod(1)},
			before: map[int32]rowState{0: {state: "Ready"}, 1: {state: "Delete/Drain"}},
			want:   false,
		},
	}
}

// afterAndEveryWindowCases: the after window, a row of every window, and a row keyed on a self arrow.
func afterAndEveryWindowCases() []creditWindowCase {
	pod := func(i int32) *int32 { return &i }
	return []creditWindowCase{
		{
			name:     "after: the request lands on the slot the removal emptied the tick before",
			row:      "Delete/Drain/spec.migrateRequest/after@T-delete-done",
			scenario: "delete-migrate-request",
			golden: []string{
				"tick=4 row=1 remove incarnation=1 phase=Deleting",
				"tick=5 apply spec.migrateRequest uuid=uid#5 instance=1 fromNode=node-1 now=t+0s",
			},
			event:  tickEvent{id: "spec.migrateRequest", instance: pod(1)},
			before: map[int32]rowState{0: {state: "Ready"}},
			latest: []string{"T-delete-done"},
			want:   true,
		},
		{
			name:   "after: an emptied slot the row never left through the arrow is not its after window",
			row:    "Delete/Drain/spec.migrateRequest/after@T-delete-done",
			event:  tickEvent{id: "spec.migrateRequest", instance: pod(1)},
			before: map[int32]rowState{0: {state: "Ready"}},
			want:   false,
		},
		{
			name:     "every window: a row of every window is shown by its state with nothing walked",
			row:      "Delete/Drain/pod.nodeLost/*",
			scenario: "delete-drain-retired-pod-observations-and-edits",
			golden: []string{
				"tick=10 apply pod.nodeLost[UnreachableTaint] pod=svc-a-engine-1-default-0 node=node-1",
			},
			event:  tickEvent{id: "pod.nodeLost", variant: "UnreachableTaint", pod: pod(1)},
			before: map[int32]rowState{0: {state: "Ready"}, 1: {state: "Delete/Drain"}},
			want:   true,
		},
		{
			name:     "self arrow: a push landing on an in-place attempt is the retarget arrow's own tick, which writes no row",
			row:      "Update/InPlace/spec.revision/*@T-inplace-retarget",
			scenario: "inplace-retarget",
			golden: []string{
				"tick=5 apply spec.revision image=registry.example.com/runtime:v3 generation=2 now=t+0s",
				"tick=5 row=0 write incarnation=1 phase=Updating runningRevision=svc-a-engine-882059bb targetRevision=svc-a-engine-2dd013c9",
			},
			event:  tickEvent{id: "spec.revision"},
			before: map[int32]rowState{0: {state: "Update/InPlace"}},
			want:   true,
		},
	}
}
