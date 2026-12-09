package replay_test

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// tableStates reads a persisted row the way the instance table does: as
// the id of the state whose declared phase and operation the row carries.
//
// The engine's own reader, types.StateOf, answers for every state it
// drives. A planned state is a shape the table names more precisely than
// the engine does — a Failed row told apart by the spent operation it
// keeps, or a row with no operation in a phase the engine does not
// resolve — so it is matched on the phase and operation the table declares
// for it, with the operation read through the engine's reader as well, so
// a step the engine folds into another folds here too. Nothing in this
// reading is a second opinion on what a row is.
type tableStates struct {
	planned []rolloutspec.State
	byID    map[string]rolloutspec.State
}

func newTableStates(m *rolloutspec.Machine) tableStates {
	ts := tableStates{byID: make(map[string]rolloutspec.State, len(m.States))}
	for _, s := range m.States {
		ts.byID[s.ID] = s
		if s.Planned {
			ts.planned = append(ts.planned, s)
		}
	}
	return ts
}

// of resolves one row. A nil row is the Empty state: the slot before the
// first write and the slot a remove leaves behind.
func (ts tableStates) of(row *types.InstanceStatus) string {
	if row == nil {
		return string(types.StateEmpty)
	}
	for _, s := range ts.planned {
		if string(row.Phase) != s.Phase {
			continue
		}
		var declared *types.InstanceOperation
		if s.Op != nil {
			declared = &types.InstanceOperation{Type: types.InstanceOperationType(s.Op.Type), Step: s.Op.Step}
		}
		if operationState(row.Operation) == operationState(declared) {
			return s.ID
		}
	}
	return string(types.StateOf(row))
}

// seeded resolves a row the scenario seeds, from the phase and operation
// its spec declares, through the same reading.
func (ts tableStates) seeded(spec replay.RowSpec) string {
	row := &types.InstanceStatus{Index: spec.Index, Phase: types.InstancePhase(spec.Phase)}
	if spec.Operation != nil {
		row.Operation = &types.InstanceOperation{
			Type: types.InstanceOperationType(spec.Operation.Type),
			Step: spec.Operation.Step,
		}
	}
	return ts.of(row)
}

// operationState is the engine's reading of an operation on its own,
// apart from the phase of the row carrying it: the state a row in the
// Creating phase with that operation resolves to. Two operations are the
// same step when the engine reads them as the same state.
func operationState(op *types.InstanceOperation) types.RowState {
	if op == nil {
		return types.StateUnknown
	}
	return types.StateOf(&types.InstanceStatus{Phase: types.InstancePhaseCreating, Operation: op})
}

// failedShape reports whether a state id is a Failed row of any shape:
// the coarse Failed state or a planned refinement of it.
func (ts tableStates) failedShape(id string) bool {
	return ts.byID[id].Phase == string(types.InstancePhaseFailed)
}

// move is one committed row write that the table reads as a change of
// state: the row's state before the write and after it, and the tick it
// landed in.
type move struct {
	tick  int
	index int32
	from  string
	to    string
	// leftAsExtra marks a write that leaves the row with no operation
	// while its index is beyond the desired set, or the owner is being
	// torn down: a row with nothing left to drive it but the scale-down
	// pipeline, which reaps it on a later pass.
	leftAsExtra bool
	// purged marks a removal the owner's release past its teardown
	// deadline made: every row leaves at once and no pass runs in that
	// tick, so no other arrow is walked in it.
	purged bool
}

func (w move) String() string {
	return fmt.Sprintf("tick=%d row=%d %s→%s", w.tick, w.index, w.from, w.to)
}

// walk is what one recorded trace did to its rows: every change of state
// in commit order, and every state a row was seen in, seeded or written.
type walk struct {
	moves []move
	seen  map[string]struct{}
}

// walkReader reads one scenario's committed row writes as the arrows gate
// reads them: every change of state in commit order, and every state a
// row was seen in, seeded or written.
type walkReader struct {
	ts   tableStates
	walk walk
}

func newWalkReader(tc loaded, ts tableStates) *walkReader {
	b := &walkReader{ts: ts, walk: walk{seen: map[string]struct{}{}}}
	for _, spec := range tc.scenario.Initial.Rows {
		b.walk.seen[ts.seeded(spec)] = struct{}{}
	}
	return b
}

// observe reads every committed row write of one tick.
func (b *walkReader) observe(view replay.TickView) {
	for _, commit := range view.Commits {
		if commit.Outcome != replay.PreconditionOK {
			continue
		}
		m, changed := committedMove(b.ts, commit, view)
		b.walk.seen[m.from] = struct{}{}
		b.walk.seen[m.to] = struct{}{}
		if changed {
			b.walk.moves = append(b.walk.moves, m)
		}
	}
	for i := range view.Rows {
		b.walk.seen[b.ts.of(&view.Rows[i])] = struct{}{}
	}
}

// finish reads off the trace which ticks purged the owner, so the moves of
// those ticks are read as the release and no other.
func (b *walkReader) finish(trace string) walk {
	purged := purgedTicks(trace)
	for i := range b.walk.moves {
		b.walk.moves[i].purged = purged[b.walk.moves[i].tick]
	}
	return b.walk
}

// purgeLine is what the trace prints in the tick the owner's release past
// its teardown deadline removes every row at once.
var purgeLine = regexp.MustCompile(`^tick=(\d+) owner deleted `)

// purgedTicks lists the ticks of a trace in which the owner was purged.
func purgedTicks(trace string) map[int]bool {
	out := map[int]bool{}
	for _, line := range strings.Split(trace, "\n") {
		if m := purgeLine.FindStringSubmatch(line); m != nil {
			n, _ := strconv.Atoi(m[1])
			out[n] = true
		}
	}
	return out
}

// teardownDeadlineEvent fires the arrows of the owner's release: one per
// state, each into Empty, all walked by the purge alone.
const teardownDeadlineEvent = "timer.teardownDeadline"

// committedMove reads one committed row write as the table reads it: the
// state before, the state after (Empty for a remove) and whether the write
// leaves the row as a reapable extra. changed is false when the write kept
// the row's state.
func committedMove(ts tableStates, commit replay.RowCommit, view replay.TickView) (m move, changed bool) {
	from := ts.of(commit.Before)
	to := string(types.StateEmpty)
	if !commit.Remove {
		to = ts.of(commit.After)
	}
	m = move{tick: view.Tick, index: commit.Index, from: from, to: to,
		leftAsExtra: commit.After != nil && commit.After.Operation == nil &&
			(commit.Index >= view.Spec.Replicas || view.Spec.Teardown)}
	return m, from != to
}

// arrowMatcher joins the table's transitions with the moves a trace
// recorded.
type arrowMatcher struct {
	ts     tableStates
	arrows map[string]rolloutspec.Transition
	byFrom map[string][]rolloutspec.Transition
}

func newArrowMatcher(m *rolloutspec.Machine, ts tableStates) arrowMatcher {
	am := arrowMatcher{
		ts:     ts,
		arrows: make(map[string]rolloutspec.Transition, len(m.Transitions)),
		byFrom: map[string][]rolloutspec.Transition{},
	}
	for _, tr := range m.Transitions {
		am.arrows[tr.ID] = tr
		am.byFrom[tr.From] = append(am.byFrom[tr.From], tr)
	}
	return am
}

// explains reports whether a move walks the arrow.
//
// The move leaves the arrow's source state and lands in its destination.
// Two readings of the destination follow the table's own rules. An arrow
// into Failed lands in any Failed shape: the table lets only a planned
// state name a planned state as its destination, so an arrow out of a
// state the engine resolves can only say Failed, whichever operation the
// row keeps when it gets there. An arrow into Delete/Drain is also walked
// by the write that leaves the row with no operation beyond the desired
// set: the table writes such an arrow for the whole move, pin dropped and
// index reaped, and the reap is a later pass's write. The owner's purge
// walks the teardown-deadline arrow of each row's state and nothing
// else; a removal in any other tick is the wave's own completion, which
// the teardown-deadline arrow never describes.
func (am arrowMatcher) explains(tr rolloutspec.Transition, w move) bool {
	if w.from != tr.From || (tr.Event == teardownDeadlineEvent) != w.purged {
		return false
	}
	switch {
	case w.to == tr.To:
		return true
	case tr.To == string(types.StateFailed) && am.ts.failedShape(w.to):
		return true
	case tr.To == string(types.StateDeleteDrain) && w.leftAsExtra:
		return true
	}
	return false
}

// walksOf lists every arrow of the table that describes a row's move in a
// tick, in either lane.
func (am arrowMatcher) walksOf(mv rowMove, tick int, purged bool) []string {
	m := move{tick: tick, index: mv.index, from: mv.from, to: mv.to, leftAsExtra: mv.leftAsExtra, purged: purged}
	var ids []string
	for _, tr := range am.byFrom[m.from] {
		if am.explains(tr, m) {
			ids = append(ids, tr.ID)
		}
	}
	return ids
}

// candidates lists the arrows the replay lane could cite for a move: the
// workload-lane arrows the move walks. An adapter-lane arrow is left out
// because no scenario here may cite one.
func (am arrowMatcher) candidates(w move) []string {
	var ids []string
	for _, tr := range am.byFrom[w.from] {
		if tr.LaneOf() == rolloutspec.LaneWorkload && am.explains(tr, w) {
			ids = append(ids, tr.ID)
		}
	}
	return ids
}

// described reports whether any arrow of the table, in either lane,
// describes the move.
func (am arrowMatcher) described(w move) bool {
	for _, tr := range am.byFrom[w.from] {
		if am.explains(tr, w) {
			return true
		}
	}
	return false
}

// arrowTally sums over the corpus what the arrows gate reports without
// failing: the arrows the scenarios declare, and the moves no declared
// arrow accounts for, by states and by the arrow that would, with the
// moves no arrow of the table describes counted apart.
type arrowTally struct {
	declared     int
	undeclared   map[string]int
	undescribed  map[string]int
	undeclaredBy map[string]int
}

// TestArrowCitationsWalked holds every scenario's arrows: header to its
// recorded trace. An arrow a scenario declares must be walked by the
// golden: a committed row write that moves a row from the arrow's source
// state to its destination state, read the way the table reads a row. An
// arrow that returns to its own state writes no row, so it is held to the
// row having been in that state at all.
//
// The join reports two more things without failing on them: a move the
// trace took that no declared arrow accounts for, with the arrows that
// would, and a move no arrow of the table describes.
func TestArrowCitationsWalked(t *testing.T) {
	machine, err := rolloutspec.Load(machineName)
	if err != nil {
		t.Fatalf("load %s machine: %v", machineName, err)
	}
	am := newArrowMatcher(machine, newTableStates(machine))
	tally := &arrowTally{undeclared: map[string]int{}, undescribed: map[string]int{}, undeclaredBy: map[string]int{}}
	eachObservedReplay(t, func(t *testing.T, tc loaded, r *observedReplay) {
		cited := make(map[string]rolloutspec.Transition, len(tc.scenario.Arrows))
		for _, id := range tc.scenario.Arrows {
			tr, ok := am.arrows[id]
			if !ok {
				continue // TestArrowCoverage reports an arrow the table does not declare.
			}
			cited[id] = tr
		}
		tally.declared += len(cited)
		for _, id := range tc.scenario.Arrows {
			if tr, ok := cited[id]; ok {
				checkArrowWalked(t, id, tr, r.walk, am)
			}
		}
		tally.countUnaccounted(t, cited, r.walk, am)
	})
	t.Logf("arrow citations walked: %d", tally.declared)
	t.Logf("moves no declared arrow accounts for, by states: %s", renderCounts(tally.undeclared))
	t.Logf("moves no declared arrow accounts for, by the arrow that would: %s", renderCounts(tally.undeclaredBy))
	t.Logf("moves no arrow of the table describes, by states: %s", renderCounts(tally.undescribed))
}

// checkArrowWalked holds one declared arrow to the walk: a self arrow to
// a row having been in its state, any other arrow to a move that walks it.
func checkArrowWalked(t *testing.T, id string, tr rolloutspec.Transition, w walk, am arrowMatcher) {
	t.Helper()
	if tr.From == tr.To {
		if _, seen := w.seen[tr.From]; !seen {
			t.Errorf("declares %s (%s on %s) but no row of the trace was ever in %s", id, tr.From, eventKey(tr), tr.From)
		}
		return
	}
	for _, m := range w.moves {
		if am.explains(tr, m) {
			return
		}
	}
	t.Errorf("declares %s (%s→%s on %s) but the trace never walks it; the moves it took: %s",
		id, tr.From, tr.To, eventKey(tr), describeMoves(w.moves, am))
}

// countUnaccounted reports the moves of a walk no declared arrow accounts
// for and adds them to the tally.
func (a *arrowTally) countUnaccounted(t *testing.T, cited map[string]rolloutspec.Transition, w walk, am arrowMatcher) {
	t.Helper()
	for _, m := range w.moves {
		if explainedBy(cited, m, am) {
			continue
		}
		pair := m.from + "→" + m.to
		if !am.described(m) {
			a.undescribed[pair]++
			t.Logf("%s: no arrow of the table describes this move", m)
			continue
		}
		ids := am.candidates(m)
		a.undeclared[pair]++
		for _, id := range ids {
			a.undeclaredBy[id]++
		}
		if len(ids) == 0 {
			t.Logf("%s: not declared; only an adapter-lane arrow describes it", m)
			continue
		}
		t.Logf("%s: not declared; the table's arrows for it: %s", m, strings.Join(ids, " "))
	}
}

// explainedBy reports whether any of the cited arrows describes the move.
func explainedBy(cited map[string]rolloutspec.Transition, m move, am arrowMatcher) bool {
	for _, tr := range cited {
		if am.explains(tr, m) {
			return true
		}
	}
	return false
}

func eventKey(tr rolloutspec.Transition) string {
	if tr.Variant == "" {
		return tr.Event
	}
	return tr.Event + "[" + tr.Variant + "]"
}

// describeMoves renders a trace's moves with the arrows each one walks,
// for the failure message a scenario author reads.
func describeMoves(moves []move, am arrowMatcher) string {
	parts := make([]string, 0, len(moves))
	for _, m := range moves {
		parts = append(parts, fmt.Sprintf("%s [%s]", m, strings.Join(am.candidates(m), " ")))
	}
	return strings.Join(parts, "; ")
}

func renderCounts(counts map[string]int) string {
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, counts[k]))
	}
	return strings.Join(parts, " ")
}
