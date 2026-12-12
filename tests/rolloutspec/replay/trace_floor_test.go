package replay_test

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// The trace floor reads the instance table against the recorded goldens.
//
// The citation floor counts a row as covered when its coverage block names
// a test or a scenario that exists. This gate asks what the traces show.
// A row is trace-proven when some tick of some golden satisfies three
// things at once:
//
//  1. the tick stages the row's event, with a variant the row admits, and a
//     row sits in the row's state when it lands (for a pod event, the pod's
//     own row or its surge partner; for a migration request, the named
//     Instance or any slot the pass wrote; a tick with no staged event
//     counts as ctrl.resync; a gate's answer read off a consult line or a
//     published hold counts as gate.allow or gate.deny[<gate>], once per
//     tick per gate name);
//  2. the window matches: before is the row in the state with no arrow
//     walked in that tick; boundary is an arrow of the row's selector
//     walked by that row in that tick; after is the row sitting in the
//     arrow's destination having walked that arrow in an earlier tick;
//  3. the outcome matches: transition is a committed change into the named
//     state (any Failed shape when the row says Failed, and for Delete/Drain
//     also the write that leaves the row as a reapable extra, as the arrows
//     gate reads them); ignore and
//     defer are no change of state on that row in that tick; escalate is a
//     change into a Failed shape, or for a row naming no target a Failed
//     stamp on another row or a Warning event; reject is no change of state
//     plus a Warning event or a recorded hold.
//
// Rows are read with the same observer and row reader the arrows gate
// trusts, and the trace is held to the golden, so what the gate counts is
// what the golden records. The reading rules the table has not settled
// are applied as the floor file's header states them and their rows are
// counted apart, so settling one moves a pinned number rather than the
// proven count alone.

// tickEvent is one event a tick staged, or one the gate reads off the
// trace or stands in for a tick with no staged event.
type tickEvent struct {
	id, variant string
	pod         *int32 // the Instance a pod event is about
	instance    *int32 // the Instance a migration request names
	derived     bool
}

func (e tickEvent) key() string {
	if e.variant == "" {
		return e.id
	}
	return e.id + "[" + e.variant + "]"
}

// rowState is one row as the table reads it, with the surge partner it
// points at when it carries one.
type rowState struct {
	state string
	surge *int32
}

// rowMove is one committed write the table reads as a change of state,
// with every arrow of the table that describes it.
type rowMove struct {
	index       int32
	from, to    string
	leftAsExtra bool
	walks       []string
}

// lastWalk is the latest move a row made before a tick: the arrows it
// walked and the tick it landed in.
type lastWalk struct {
	arrows map[string]struct{}
	tick   int
}

// tickLedger is what one tick did to the rows.
type tickLedger struct {
	tick     int
	events   []tickEvent
	before   map[int32]rowState
	moves    []rowMove
	writes   map[int32]int
	holds    int
	after    map[int32]rowState
	replicas int32
	hadView  bool
	// teardown marks a tick whose pass ran against a deleted owner.
	teardown bool
	warnings int
	// effect records a pod created or deleted, an event or a warning: the
	// visible trace of a pass that wrote no row.
	effect bool
	walked map[int32]lastWalk
}

type scenarioLedger struct {
	name  string
	cells []string
	ticks []*tickLedger
}

// witness is one tick that shows a row: the window it shows it in, how,
// and where.
type witness struct {
	scenario string
	tick     int
	row      int32
	window   string
	kind     string
}

func (w witness) String() string {
	return fmt.Sprintf("%s tick %d row %d %s %s", w.scenario, w.tick, w.row, w.window, w.kind)
}

// Witness windows beyond the table's three: a boundary tick the gate does
// not accept, and an after tick whose arrow fired more than one tick ago.
const (
	windowBoundaryAmbiguous = "boundary-ambiguous"
	windowAfterLate         = "after-late"
)

// Row classes the gate reports.
const (
	classTraceProven = "trace-proven"
	classUnitCited   = "unit-cited"
	classCitedReplay = "cited-only(replay)"
	classCitedSpec   = "cited-only(cluster/kind)"
	classUnproven    = "unproven"
	classNA          = "n/a"
)

// tableRow is one authored cell with its selector resolved.
type tableRow struct {
	cell       *rolloutspec.Cell
	state      string
	event      string
	variants   map[string]struct{} // nil admits every variant
	windows    []string
	transition string
	outcome    string
	to         string
	keys       []string // the expanded grid keys the cell covers
}

func (r *tableRow) String() string {
	s := r.state + "/" + r.event
	if len(r.cell.Variants) > 0 {
		s += "[" + strings.Join(r.cell.Variants, "|") + "]"
	}
	s += "/" + strings.Join(r.windows, "|")
	if r.transition != "" {
		s += "@" + r.transition
	}
	s += " -> " + r.outcome
	if r.to != "" {
		s += " " + r.to
	}
	return s
}

func (r *tableRow) admits(variant string) bool {
	if r.variants == nil {
		return true
	}
	_, ok := r.variants[variant]
	return ok
}

// rowReading is what the gate concluded about one row.
type rowReading struct {
	row            *tableRow
	class          string
	witnesses      []witness
	loose          []witness
	ambiguousOnly  bool
	reason         string
	scenarioCites  []string
	trailerCites   []string
	selfArrowKeyed bool
}

func (r *rowReading) solid() []witness {
	var out []witness
	for _, w := range r.witnesses {
		if w.window != windowBoundaryAmbiguous {
			out = append(out, w)
		}
	}
	return out
}

// traceGate joins the table with the ledgers.
type traceGate struct {
	machine  *rolloutspec.Machine
	ts       tableStates
	am       arrowMatcher
	outgoing map[string][]string
	variants map[string][]string
	ledgers  []*scenarioLedger
	// byEvent indexes the ticks that ran a pass by the event key they
	// staged or showed.
	byEvent map[string][]hit
	// stagedWithoutPass counts, per event key, the ticks that staged the
	// event and ran no pass.
	stagedWithoutPass map[string]int
}

type hit struct {
	scenario int
	pos      int
}

var tickLine = regexp.MustCompile(`^tick=(\d+) (.*)$`)

// tickReader reads one scenario tick by tick, as the trace gate and the
// n/a-cell and credit gates read the goldens: the rows the scenario
// seeds, the events each tick stages and, through the observer, what each
// pass wrote.
type tickReader struct {
	ts     tableStates
	am     arrowMatcher
	seeded map[int32]rowState
	byTick map[int]*tickLedger
	out    *scenarioLedger
}

func newTickReader(tc loaded, ts tableStates, am arrowMatcher) *tickReader {
	b := &tickReader{ts: ts, am: am, seeded: map[int32]rowState{}, byTick: map[int]*tickLedger{},
		out: &scenarioLedger{name: tc.name, cells: tc.scenario.Cells}}
	for _, spec := range tc.scenario.Initial.Rows {
		var surge *int32
		if spec.Operation != nil && spec.Operation.SurgeIndex != nil {
			v := *spec.Operation.SurgeIndex
			surge = &v
		}
		b.seeded[spec.Index] = rowState{state: ts.seeded(spec), surge: surge}
	}
	for _, tk := range tc.scenario.Timeline {
		tl := &tickLedger{tick: tk.Tick, writes: map[int32]int{}, replicas: -1}
		for _, ev := range tk.Events {
			e := tickEvent{id: ev.ID, variant: ev.Variant}
			if ev.Args.Pod != nil {
				idx := ev.Args.Pod.Index
				e.pod = &idx
			}
			if ev.Args.Instance != nil {
				v := *ev.Args.Instance
				e.instance = &v
			}
			tl.events = append(tl.events, e)
		}
		b.byTick[tk.Tick] = tl
		b.out.ticks = append(b.out.ticks, tl)
	}
	return b
}

// observe records what one pass did to the rows: the writes that landed,
// the moves they made with the arrows that describe each, the holds and
// the rows after the pass.
func (b *tickReader) observe(view replay.TickView) {
	tl, ok := b.byTick[view.Tick]
	if !ok {
		return
	}
	tl.hadView = true
	tl.replicas = view.Spec.Replicas
	tl.teardown = view.Spec.Teardown
	for _, commit := range view.Commits {
		if commit.Outcome != replay.PreconditionOK {
			continue
		}
		tl.writes[commit.Index]++
		m, changed := committedMove(b.ts, commit, view)
		if !changed {
			continue
		}
		tl.moves = append(tl.moves, rowMove{index: m.index, from: m.from, to: m.to, leftAsExtra: m.leftAsExtra})
	}
	tl.holds = len(view.Holds)
	tl.after = map[int32]rowState{}
	for i := range view.Rows {
		r := &view.Rows[i]
		var surge *int32
		if r.Operation != nil && r.Operation.SurgeIndex != nil {
			v := *r.Operation.SurgeIndex
			surge = &v
		}
		tl.after[r.Index] = rowState{state: b.ts.of(r), surge: surge}
	}
}

// finish reads off the golden the signals a row write does not carry and
// threads the rows through the ticks: a tick that ran no pass keeps the
// rows it found, and a tick with no staged event is a resync. A move is
// read against the arrows here, once the tick is known to be a purge.
func (b *tickReader) finish(trace string) *scenarioLedger {
	readTraceSignals(trace, b.byTick)
	purged := purgedTicks(trace)
	prev := b.seeded
	walked := map[int32]lastWalk{}
	for _, tl := range b.out.ticks {
		for i := range tl.moves {
			tl.moves[i].walks = b.am.walksOf(tl.moves[i], tl.tick, purged[tl.tick])
		}
		tl.before = prev
		tl.walked = make(map[int32]lastWalk, len(walked))
		for k, v := range walked {
			tl.walked[k] = v
		}
		if !tl.hadView {
			tl.after = prev
			continue
		}
		staged := 0
		for _, e := range tl.events {
			if !e.derived {
				staged++
			}
		}
		if staged == 0 {
			tl.events = append([]tickEvent{{id: "ctrl.resync", derived: true}}, tl.events...)
		}
		for _, mv := range tl.moves {
			arrows := make(map[string]struct{}, len(mv.walks))
			for _, a := range mv.walks {
				arrows[a] = struct{}{}
			}
			walked[mv.index] = lastWalk{arrows: arrows, tick: tl.tick}
		}
		prev = tl.after
	}
	return b.out
}

func newTraceGate(t *testing.T, machine *rolloutspec.Machine, ledgers []*scenarioLedger) *traceGate {
	t.Helper()
	g := &traceGate{
		machine:           machine,
		ts:                newTableStates(machine),
		am:                newArrowMatcher(machine, newTableStates(machine)),
		outgoing:          map[string][]string{},
		variants:          map[string][]string{},
		ledgers:           ledgers,
		byEvent:           map[string][]hit{},
		stagedWithoutPass: map[string]int{},
	}
	for _, tr := range machine.Transitions {
		g.outgoing[tr.From] = append(g.outgoing[tr.From], tr.ID)
	}
	for _, ev := range machine.Events {
		g.variants[ev.ID] = ev.Variants
	}
	for si, s := range ledgers {
		for pos, tl := range s.ticks {
			for _, e := range tl.events {
				if !tl.hadView {
					g.stagedWithoutPass[e.key()]++
					continue
				}
				g.byEvent[e.key()] = append(g.byEvent[e.key()], hit{scenario: si, pos: pos})
			}
		}
	}
	return g
}

// rows resolves every authored cell with the grid keys it covers.
func (g *traceGate) rows(t *testing.T) []*tableRow {
	t.Helper()
	grid, err := g.machine.Expand()
	if err != nil {
		t.Fatalf("expand %s machine: %v", g.machine.Machine, err)
	}
	keysOf := map[*rolloutspec.Cell][]string{}
	for _, gc := range grid.Cells {
		if gc.Synthesized {
			continue
		}
		keysOf[gc.Cell] = append(keysOf[gc.Cell], g.machine.Machine+"/"+gc.Key())
	}
	out := make([]*tableRow, 0, len(g.machine.Cells))
	for i := range g.machine.Cells {
		c := &g.machine.Cells[i]
		r := &tableRow{cell: c, state: c.State, event: c.Event, transition: c.Transition, outcome: c.Outcome, to: c.To, keys: keysOf[c]}
		if len(c.Variants) > 0 {
			r.variants = map[string]struct{}{}
			for _, v := range c.Variants {
				r.variants[v] = struct{}{}
			}
		}
		r.windows = c.Windows
		if len(r.windows) == 0 {
			r.windows = rolloutspec.Windows
		}
		out = append(out, r)
	}
	return out
}

// hits lists the ticks that staged or showed the row's event with a
// variant the row admits, each once.
func (g *traceGate) hits(r *tableRow) []hit {
	variants := g.variants[r.event]
	if len(variants) == 0 {
		variants = []string{""}
	}
	var out []hit
	seen := map[hit]struct{}{}
	for _, v := range variants {
		if !r.admits(v) {
			continue
		}
		for _, h := range g.byEvent[tickEvent{id: r.event, variant: v}.key()] {
			if _, dup := seen[h]; dup {
				continue
			}
			seen[h] = struct{}{}
			out = append(out, h)
		}
	}
	return out
}

func stateBefore(tl *tickLedger, idx int32) string {
	if r, ok := tl.before[idx]; ok {
		return r.state
	}
	return string(types.StateEmpty)
}

func movesOf(tl *tickLedger, idx int32) []rowMove {
	var out []rowMove
	for _, mv := range tl.moves {
		if mv.index == idx {
			out = append(out, mv)
		}
	}
	return out
}

// candidates lists the rows an event could be about: the pod's own row and
// its surge partner, the named Instance of a migration request and every
// slot the pass wrote, or every row for an event about the owner.
func (g *traceGate) candidates(tl *tickLedger, e tickEvent) []int32 {
	set := map[int32]struct{}{}
	switch {
	case e.pod != nil:
		set[*e.pod] = struct{}{}
		for i, r := range tl.before {
			if r.surge != nil && *r.surge == *e.pod {
				set[i] = struct{}{}
			}
		}
		if r, ok := tl.before[*e.pod]; ok && r.surge != nil {
			set[*r.surge] = struct{}{}
		}
	case e.instance != nil:
		set[*e.instance] = struct{}{}
		for _, mv := range tl.moves {
			set[mv.index] = struct{}{}
		}
	default:
		for i := range tl.before {
			set[i] = struct{}{}
		}
		for i := int32(0); i < tl.replicas; i++ {
			set[i] = struct{}{}
		}
		for _, mv := range tl.moves {
			set[mv.index] = struct{}{}
		}
	}
	out := make([]int32, 0, len(set))
	for i := range set {
		out = append(out, i)
	}
	sort.Slice(out, func(a, b int) bool { return out[a] < out[b] })
	return out
}

// targetOK reports whether a landing state satisfies a decided target: the
// state itself, any Failed shape for Failed, and the write that leaves a
// row as a reapable extra for Delete/Drain.
func (g *traceGate) targetOK(to, want string, mv *rowMove) bool {
	switch {
	case want == to:
		return true
	case want == string(types.StateFailed) && g.ts.failedShape(to):
		return true
	case want == string(types.StateDeleteDrain) && mv != nil && mv.leftAsExtra:
		return true
	}
	return false
}

func (g *traceGate) anyFailed(moves []rowMove) bool {
	for _, mv := range moves {
		if g.ts.failedShape(mv.to) {
			return true
		}
	}
	return false
}

func (g *traceGate) movesInto(moves []rowMove, from, want string) bool {
	for i := range moves {
		if moves[i].from == from && g.targetOK(moves[i].to, want, &moves[i]) {
			return true
		}
	}
	return false
}

// witnessTick lists the witnesses one tick gives a row. loose reads the
// row without its window: its state, its event and its outcome in one tick,
// whatever arrow the table keyed the window on.
func (g *traceGate) witnessTick(r *tableRow, s *scenarioLedger, pos int, loose bool) []witness {
	tl := s.ticks[pos]
	windows := r.windows
	if r.transition != "" {
		var w []string
		for _, x := range windows {
			if x != rolloutspec.WindowBefore {
				w = append(w, x)
			}
		}
		windows = w
	}
	if loose {
		windows = []string{rolloutspec.WindowBefore}
	}
	has := func(w string) bool {
		for _, x := range windows {
			if x == w {
				return true
			}
		}
		return false
	}
	S, O, X, T := r.state, r.outcome, r.to, r.transition
	refused := tl.warnings > 0 || tl.holds > 0
	anyFailedMove := g.anyFailed(tl.moves)
	arrowsOf := func() []string {
		if T != "" {
			return []string{T}
		}
		return g.outgoing[S]
	}
	var out []witness
	add := func(idx int32, window, kind string) {
		out = append(out, witness{scenario: s.name, tick: tl.tick, row: idx, window: window, kind: kind})
	}
	for _, e := range tl.events {
		if e.id != r.event || !r.admits(e.variant) {
			continue
		}
		for _, idx := range g.candidates(tl, e) {
			st := stateBefore(tl, idx)
			moves := movesOf(tl, idx)
			final := st
			if len(moves) > 0 {
				final = moves[len(moves)-1].to
			}
			if st == S {
				if has(rolloutspec.WindowBefore) {
					switch {
					case (O == rolloutspec.OutcomeIgnore || O == rolloutspec.OutcomeDefer) && len(moves) == 0:
						if tl.writes[idx] > 0 {
							add(idx, rolloutspec.WindowBefore, "stays-written")
						} else {
							add(idx, rolloutspec.WindowBefore, "stays")
						}
					case O == rolloutspec.OutcomeTransition && g.movesInto(moves, S, X):
						add(idx, rolloutspec.WindowBefore, "moves")
					case O == rolloutspec.OutcomeTransition && X == S && len(moves) == 0 && tl.effect:
						add(idx, rolloutspec.WindowBefore, "self-effect")
					case O == rolloutspec.OutcomeEscalate:
						switch {
						case (X == "" || X == string(types.StateFailed)) && g.anyFailed(moves):
							add(idx, rolloutspec.WindowBefore, "fails")
						case X != "" && X != string(types.StateFailed) && movesTo(moves, X):
							add(idx, rolloutspec.WindowBefore, "fails")
						case X == string(types.StateFailed) && g.ts.failedShape(S) && len(moves) == 0 && refused:
							add(idx, rolloutspec.WindowBefore, "stays-failed-warned")
						case X == "" && len(moves) == 0 && anyFailedMove:
							add(idx, rolloutspec.WindowBefore, "fails-other-row")
						case X == "" && len(moves) == 0 && tl.warnings > 0:
							add(idx, rolloutspec.WindowBefore, "warned")
						}
					case O == rolloutspec.OutcomeReject && len(moves) == 0 && refused:
						add(idx, rolloutspec.WindowBefore, "refused")
					}
					if (O == rolloutspec.OutcomeTransition || O == rolloutspec.OutcomeEscalate) && len(moves) == 0 && X != "" && X != S {
						// The outcome may land a few ticks on, while only the clock moves.
						for _, later := range s.ticks[pos+1 : min(pos+6, len(s.ticks))] {
							if !later.hadView || !clockOnly(later.events) {
								break
							}
							lm := movesOf(later, idx)
							if len(lm) == 0 {
								continue
							}
							if (O == rolloutspec.OutcomeTransition && g.movesInto(lm, S, X)) ||
								(O == rolloutspec.OutcomeEscalate && g.anyFailed(lm)) {
								add(idx, rolloutspec.WindowBefore, fmt.Sprintf("later:tick%d", later.tick))
							}
							break
						}
					}
				}
				if has(rolloutspec.WindowBoundary) {
					for _, tid := range arrowsOf() {
						var walked []rowMove
						for _, mv := range moves {
							if containsString(mv.walks, tid) {
								walked = append(walked, mv)
							}
						}
						if len(walked) == 0 {
							// A redirect: the row left the state for the decided state instead.
							if O == rolloutspec.OutcomeTransition && X != "" && X != g.am.arrows[tid].To && g.movesInto(moves, S, X) {
								add(idx, rolloutspec.WindowBoundary, "redirect:"+tid)
							}
							continue
						}
						last := walked[len(walked)-1]
						tto := g.am.arrows[tid].To
						firedByEvent := false
						for _, a := range last.walks {
							if g.am.arrows[a].Event == r.event {
								firedByEvent = true
							}
						}
						switch {
						case (O == rolloutspec.OutcomeIgnore || O == rolloutspec.OutcomeDefer) && final == last.to:
							if firedByEvent {
								add(idx, windowBoundaryAmbiguous, "walks:"+tid)
							} else {
								add(idx, rolloutspec.WindowBoundary, "walks:"+tid)
							}
						case O == rolloutspec.OutcomeTransition && (g.targetOK(tto, X, nil) || g.targetOK(final, X, nil)):
							add(idx, rolloutspec.WindowBoundary, "walks:"+tid)
						case O == rolloutspec.OutcomeEscalate && g.ts.failedShape(final):
							add(idx, rolloutspec.WindowBoundary, "walks-fails:"+tid)
						case O == rolloutspec.OutcomeReject && refused:
							add(idx, rolloutspec.WindowBoundary, "walks-refused:"+tid)
						}
					}
				}
			}
			if has(rolloutspec.WindowAfter) {
				lw, ok := tl.walked[idx]
				if !ok {
					continue
				}
				for _, tid := range arrowsOf() {
					tto := g.am.arrows[tid].To
					if _, walkedIt := lw.arrows[tid]; !walkedIt {
						continue
					}
					if !(st == tto || (tto == string(types.StateFailed) && g.ts.failedShape(st))) {
						continue
					}
					tag := windowAfterLate
					if lw.tick == tl.tick-1 {
						tag = rolloutspec.WindowAfter
					}
					switch {
					case (O == rolloutspec.OutcomeIgnore || O == rolloutspec.OutcomeDefer) && len(moves) == 0:
						add(idx, tag, "stays:"+tid)
					case O == rolloutspec.OutcomeTransition && ((g.targetOK(st, X, nil) && len(moves) == 0) || g.movesInto(moves, st, X)):
						add(idx, tag, "moves:"+tid)
					case O == rolloutspec.OutcomeEscalate && g.anyFailed(moves):
						add(idx, tag, "fails:"+tid)
					case O == rolloutspec.OutcomeEscalate && X == "" && len(moves) == 0 && tl.warnings > 0:
						add(idx, tag, "warned:"+tid)
					case O == rolloutspec.OutcomeReject && len(moves) == 0 && refused:
						add(idx, tag, "refused:"+tid)
					}
				}
			}
		}
	}
	return out
}

func movesTo(moves []rowMove, to string) bool {
	for _, mv := range moves {
		if mv.to == to {
			return true
		}
	}
	return false
}

// clockOnly reports whether a tick staged nothing but timers and resyncs.
func clockOnly(events []tickEvent) bool {
	for _, e := range events {
		if e.derived || e.id == "ctrl.resync" || strings.HasPrefix(e.id, "timer.") {
			continue
		}
		return false
	}
	return true
}

func containsString(list []string, want string) bool {
	for _, x := range list {
		if x == want {
			return true
		}
	}
	return false
}

// diagnose says why no tick shows the row: the event is never staged, never
// staged while a row is in the state, or staged there with another
// outcome.
func (g *traceGate) diagnose(r *tableRow) string {
	hits := g.hits(r)
	variant := ""
	if len(r.cell.Variants) > 0 {
		variant = " (variant " + strings.Join(r.cell.Variants, "|") + ")"
	}
	if len(hits) == 0 {
		noPass := 0
		for key, n := range g.stagedWithoutPass {
			if strings.SplitN(key, "[", 2)[0] == r.event {
				noPass += n
			}
		}
		if noPass > 0 {
			return fmt.Sprintf("the event is staged only in %d ticks that ran no pass, so no row write exists to read", noPass)
		}
		return "no scenario stages this event" + variant
	}
	inState := 0
	finals := map[string]int{}
	for _, h := range hits {
		tl := g.ledgers[h.scenario].ticks[h.pos]
		for _, e := range tl.events {
			if e.id != r.event || !r.admits(e.variant) {
				continue
			}
			for _, idx := range g.candidates(tl, e) {
				if stateBefore(tl, idx) != r.state {
					continue
				}
				inState++
				if mv := movesOf(tl, idx); len(mv) > 0 {
					finals[mv[len(mv)-1].to]++
				} else {
					finals["(no state change)"]++
				}
			}
		}
	}
	if inState == 0 {
		return fmt.Sprintf("the event is staged in %d ticks but never while a row is in %s", len(hits), r.state)
	}
	return fmt.Sprintf("a row in %s got the event %d times and the pass did: %s", r.state, inState, topCounts(finals, 3))
}

func topCounts(counts map[string]int, n int) string {
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if counts[keys[i]] != counts[keys[j]] {
			return counts[keys[i]] > counts[keys[j]]
		}
		return keys[i] < keys[j]
	})
	if len(keys) > n {
		keys = keys[:n]
	}
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s x%d", k, counts[k]))
	}
	return strings.Join(parts, ", ")
}

// read classifies every row.
func (g *traceGate) read(t *testing.T, rows []*tableRow, trailers map[string][]string) []*rowReading {
	t.Helper()
	citedBy := map[string][]string{}
	for _, s := range g.ledgers {
		for _, id := range s.cells {
			citedBy[id] = append(citedBy[id], s.name)
		}
	}
	selfArrows := map[string]bool{}
	for _, tr := range g.machine.Transitions {
		selfArrows[tr.ID] = tr.From == tr.To
	}
	out := make([]*rowReading, 0, len(rows))
	for _, r := range rows {
		rr := &rowReading{row: r, selfArrowKeyed: r.transition != "" && selfArrows[r.transition]}
		for _, k := range r.keys {
			rr.scenarioCites = append(rr.scenarioCites, citedBy[k]...)
			rr.trailerCites = append(rr.trailerCites, trailers[k]...)
		}
		rr.scenarioCites = uniqueSorted(rr.scenarioCites)
		rr.trailerCites = uniqueSorted(rr.trailerCites)
		if r.outcome == rolloutspec.OutcomeNA {
			rr.class = classNA
			out = append(out, rr)
			continue
		}
		hits := g.hits(r)
		for _, h := range hits {
			rr.witnesses = append(rr.witnesses, g.witnessTick(r, g.ledgers[h.scenario], h.pos, false)...)
		}
		if len(rr.witnesses) == 0 && (len(r.cell.Windows) > 0 || r.transition != "") {
			for _, h := range hits {
				rr.loose = append(rr.loose, g.witnessTick(r, g.ledgers[h.scenario], h.pos, true)...)
			}
		}
		solid := rr.solid()
		rr.ambiguousOnly = len(rr.witnesses) > 0 && len(solid) == 0
		cov := r.cell.Coverage
		var unit, replay, cluster, kind []string
		if cov != nil {
			unit, replay, cluster, kind = cov.Unit, cov.Replay, cov.Cluster, cov.Kind
		}
		switch {
		case len(solid) > 0:
			rr.class = classTraceProven
		case len(unit) > 0 || len(rr.trailerCites) > 0:
			rr.class = classUnitCited
		case len(replay) > 0 || len(rr.scenarioCites) > 0:
			rr.class = classCitedReplay
		case len(cluster) > 0 || len(kind) > 0:
			rr.class = classCitedSpec
		default:
			rr.class = classUnproven
		}
		if rr.class != classTraceProven {
			var parts []string
			if rr.ambiguousOnly {
				parts = append(parts, "the only witness is a boundary tick in which the event itself fires an arrow to the same state")
			}
			if len(rr.loose) > 0 {
				parts = append(parts, "state, event and outcome are shown but not in the row's window ("+rr.loose[0].String()+")")
			}
			if rr.selfArrowKeyed {
				parts = append(parts, "keyed on a self arrow, which no committed write walks")
			}
			parts = append(parts, g.diagnose(r))
			rr.reason = strings.Join(parts, "; ")
		}
		out = append(out, rr)
	}
	return out
}

func uniqueSorted(in []string) []string {
	set := map[string]struct{}{}
	for _, s := range in {
		set[s] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

var (
	cellsTrailer = regexp.MustCompile(`^\s*//\s*Cells:(.*)$`)
	testFunc     = regexp.MustCompile(`^func\s+(Test\w+)`)
)

// cellsTrailers maps every cell id a Go test names in a Cells trailer to
// the tests naming it, across the test roots the citation checker reads.
func cellsTrailers(t *testing.T) map[string][]string {
	t.Helper()
	root, err := rolloutspec.FindRepoRoot()
	if err != nil {
		t.Fatalf("repo root: %v", err)
	}
	out := map[string][]string{}
	for _, dir := range []string{"pkg", "tests"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(path, "_test.go") {
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			lines := strings.Split(string(data), "\n")
			rel, _ := filepath.Rel(root, path)
			for i, line := range lines {
				m := cellsTrailer.FindStringSubmatch(line)
				if m == nil {
					continue
				}
				name := ""
				for j := i + 1; j < len(lines) && j < i+6; j++ {
					if fm := testFunc.FindStringSubmatch(lines[j]); fm != nil {
						name = fm[1]
						break
					}
				}
				for _, id := range strings.Split(m[1], ",") {
					id = strings.TrimSpace(id)
					if id == "" {
						continue
					}
					out[id] = append(out[id], fmt.Sprintf("%s:%d %s", rel, i+1, name))
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("scan %s for Cells trailers: %v", dir, err)
		}
	}
	return out
}

// looseKind names the loose reading a witness rests on, or "" for a
// strict witness: a before, boundary or next-tick after tick in which the
// keyed arrow itself was walked.
func looseKind(w witness) string {
	switch {
	case w.window == windowAfterLate:
		return "after-late"
	case w.kind == "self-effect":
		return "self-effect"
	case strings.HasPrefix(w.kind, "redirect:"):
		return "redirect"
	case strings.HasPrefix(w.kind, "later:"):
		return "later-tick"
	}
	return ""
}

// looseOnly names the one loose reading a proven row rests on, "mixed"
// when it rests on more than one, and "" when a strict witness proves it.
func looseOnly(solid []witness) string {
	kinds := map[string]struct{}{}
	for _, w := range solid {
		k := looseKind(w)
		if k == "" {
			return ""
		}
		kinds[k] = struct{}{}
	}
	if len(kinds) == 1 {
		for k := range kinds {
			return k
		}
	}
	return "mixed"
}

// traceCount tallies the readings into the numbers the floor file pins.
func traceCount(readings []*rowReading) rolloutspec.TraceCount {
	var c rolloutspec.TraceCount
	for _, rr := range readings {
		if rr.class == classNA {
			continue
		}
		if rr.selfArrowKeyed {
			c.Provisional.SelfArrowWindowRows++
		}
		if rr.ambiguousOnly {
			c.Provisional.BoundarySameDestinationOnly++
		}
		if rr.class != classTraceProven {
			continue
		}
		c.Proven++
		switch looseOnly(rr.solid()) {
		case "self-effect":
			c.Provisional.SelfTransitionByEffectOnly++
		case "redirect":
			c.Provisional.BoundaryRedirectOnly++
		case "after-late":
			c.Provisional.AfterLateOnly++
		case "later-tick":
			c.Provisional.LaterTickMoveOnly++
		case "mixed":
			c.Provisional.MixedLooseOnly++
		}
	}
	return c
}

// TestTraceFloorHolds is the trace floor of the instance machine: every
// row's class is written to the log, the per-machine summary follows, and
// the count of trace-proven rows is held to machines/instance.trace-floor.yaml
// together with the counts the provisional rules decide.
//
// The four tables the InferenceService pass drives (run, coordination,
// canary, revision) have no production state reader, so no gate can read
// their rows off a trace the way the engine reads them; they stay on the
// citation floor until one exists.
func TestTraceFloorHolds(t *testing.T) {
	machine, err := rolloutspec.Load(machineName)
	if err != nil {
		t.Fatalf("load %s machine: %v", machineName, err)
	}
	floor, err := rolloutspec.LoadTraceFloor(machineName)
	if err != nil {
		t.Fatalf("load trace floor: %v", err)
	}
	g := newTraceGate(t, machine, corpusRecords(t))
	rows := g.rows(t)
	readings := g.read(t, rows, cellsTrailers(t))

	for _, rr := range readings {
		switch rr.class {
		case classNA:
			t.Logf("%-22s %s", rr.class, rr.row)
		case classTraceProven:
			solid := rr.solid()
			reading := "strict"
			if k := looseOnly(solid); k != "" {
				reading = "loose:" + k
			}
			t.Logf("%-22s %s | %s, %d witnesses, first %s", rr.class, rr.row, reading, len(solid), solid[0])
		default:
			t.Logf("%-22s %s | %s", rr.class, rr.row, rr.reason)
		}
	}

	classes := map[string]int{}
	byOutcome := map[string]int{}
	windows := map[string]int{}
	live := 0
	for _, rr := range readings {
		classes[rr.class]++
		if rr.class == classNA {
			continue
		}
		live++
		byOutcome[rr.row.outcome+" "+rr.class]++
		seen := map[string]struct{}{}
		for _, w := range rr.witnesses {
			seen[w.window] = struct{}{}
		}
		for w := range seen {
			windows[w]++
		}
	}
	count := traceCount(readings)
	t.Logf("%s: %d authored rows, %d live (not n/a); %s", machineName, len(readings), live, renderCounts(classes))
	t.Logf("by outcome and class: %s", renderCounts(byOutcome))
	t.Logf("rows with a witness per window: %s", renderCounts(windows))
	t.Logf("trace-proven: %d (floor %d, set on %s); strict reading %d", count.Proven, floor.Proven, floor.SetOn, count.Strict())
	t.Logf("provisional: self transition by effect only %d, self-arrow window rows %d, boundary same-destination only %d, boundary redirect only %d, after-late only %d, later-tick move only %d, mixed loose only %d",
		count.Provisional.SelfTransitionByEffectOnly, count.Provisional.SelfArrowWindowRows, count.Provisional.BoundarySameDestinationOnly,
		count.Provisional.BoundaryRedirectOnly, count.Provisional.AfterLateOnly, count.Provisional.LaterTickMoveOnly, count.Provisional.MixedLooseOnly)
	looseOnly := 0
	for _, rr := range readings {
		if rr.class != classTraceProven && rr.class != classNA && len(rr.loose) > 0 {
			looseOnly++
		}
	}
	t.Logf("rows shown with state, event and outcome but not in their window: %d", looseOnly)
	g.logReach(t)
	floor = g.recordAfterUpdate(t, floor, count)
	if count.Proven > floor.Proven {
		t.Logf("the traces prove %d rows, floor %d (+%d): raise the floor in machines/%s.trace-floor.yaml with the rows this change proved",
			count.Proven, floor.Proven, count.Proven-floor.Proven, machineName)
	}
	for _, msg := range floor.Breaches(count) {
		t.Error(msg)
	}
}

// logReach reports the states, arrows and events the corpus never reaches.
func (g *traceGate) logReach(t *testing.T) {
	t.Helper()
	reached := map[string]struct{}{}
	walked := map[string]struct{}{}
	staged := map[string]struct{}{}
	noPass := 0
	for _, s := range g.ledgers {
		for _, tl := range s.ticks {
			if !tl.hadView {
				noPass++
			}
			for _, r := range tl.before {
				reached[r.state] = struct{}{}
			}
			for _, r := range tl.after {
				reached[r.state] = struct{}{}
			}
			for _, mv := range tl.moves {
				for _, a := range mv.walks {
					walked[a] = struct{}{}
				}
			}
			for _, e := range tl.events {
				staged[e.id] = struct{}{}
			}
		}
	}
	var states, workload, adapter, self, events []string
	for _, s := range g.machine.States {
		if _, ok := reached[s.ID]; !ok && s.ID != string(types.StateEmpty) {
			states = append(states, s.ID)
		}
	}
	for _, tr := range g.machine.Transitions {
		if _, ok := walked[tr.ID]; ok {
			continue
		}
		switch {
		case tr.From == tr.To:
			self = append(self, tr.ID)
		case tr.LaneOf() == rolloutspec.LaneAdapter:
			adapter = append(adapter, tr.ID)
		default:
			workload = append(workload, tr.ID)
		}
	}
	for _, ev := range g.machine.Events {
		if _, ok := staged[ev.ID]; !ok {
			events = append(events, ev.ID)
		}
	}
	t.Logf("states no scenario reaches: %v", states)
	t.Logf("arrows no trace walks: %d workload-lane %v; %d adapter-lane %v; %d self arrows (a self arrow writes no row)", len(workload), workload, len(adapter), adapter, len(self))
	t.Logf("events no scenario stages: %v", events)
	t.Logf("ticks that ran no pass: %d", noPass)
}
