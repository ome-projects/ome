package replay_test

import (
	"flag"
	"fmt"
	"strings"
	"testing"

	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

var updateCredits = flag.Bool("update-credits", false, "rewrite the golden classes of the coverage-credits record for the instance table from this run")

// TestCoverageCreditsReachTheGoldens holds every replay credit of the
// instance table to the golden it names: some tick of that scenario must
// show a row in the cell's state as the cell's event lands, read with the
// row reader the arrows gate trusts (the row's own state for the before
// and boundary windows, the arrow's destination for the after window, any
// Failed shape for Failed). The credits no golden backs are held to the
// record file: one the record does not list fails, and so does a listed
// one that a golden backs again. That the scenario exists and cites the
// row is the table package's test.
func TestCoverageCreditsReachTheGoldens(t *testing.T) {
	root, err := rolloutspec.FindRepoRoot()
	if err != nil {
		t.Fatalf("repo root: %v", err)
	}
	known, err := rolloutspec.LoadKnownCredits(root)
	if err != nil {
		t.Fatalf("%v", err)
	}
	machine, err := rolloutspec.Load(machineName)
	if err != nil {
		t.Fatalf("load %s machine: %v", machineName, err)
	}
	read := corpusRecords(t)
	byName := make(map[string]*scenarioLedger, len(read))
	for _, l := range read {
		byName[l.name] = l
	}
	g := newTraceGate(t, machine, read)

	found, credits := g.creditFindings(t, byName)
	t.Logf("%s: %d replay credits name a scenario of this lane; %d reach the row's state with its event, %d do not", machineName, credits, credits-len(found), len(found))
	for _, class := range rolloutspec.GoldenCreditClasses {
		if *updateCredits {
			known.Replace(machineName, class, found)
			continue
		}
		for _, msg := range known.Breaches(machineName, class, found) {
			t.Error(msg)
		}
	}
	if *updateCredits {
		if err := rolloutspec.SaveKnownCredits(root, known); err != nil {
			t.Fatalf("write %s: %v", rolloutspec.CoverageCreditsPath, err)
		}
	}
}

// creditFindings reads every replay credit of a decided row against the
// named scenario's ticks and returns the ones no tick backs, with the
// number of credits read.
func (g *traceGate) creditFindings(t *testing.T, byName map[string]*scenarioLedger) ([]rolloutspec.CreditFinding, int) {
	t.Helper()
	rows, err := rolloutspec.CreditRows(g.machine)
	if err != nil {
		t.Fatalf("rows of %s: %v", g.machine.Machine, err)
	}
	walks := map[*scenarioLedger][]map[int32][]string{}
	var found []rolloutspec.CreditFinding
	credits := 0
	for _, r := range rows {
		if r.Cell.Coverage == nil {
			continue
		}
		rw := rolloutspec.WindowsOf(g.machine, r)
		for _, name := range r.Cell.Coverage.Replay {
			s, ok := byName[name]
			if !ok {
				continue
			}
			if _, done := walks[s]; !done {
				walks[s] = g.creditWalks(s, rw)
			}
			credits++
			if why := g.unreachedBy(s, walks[s], r, rw); why != "" {
				f := rolloutspec.CreditFinding{Machine: g.machine.Machine, Row: r.ID, Name: name, Class: rolloutspec.CreditGoldenUnreached, Detail: why}
				found = append(found, f)
				t.Logf("%s %s: %s: %s", f.Machine, f.Class, f.Entry(), f.Detail)
			}
		}
	}
	return found, credits
}

// unreachedBy says why no tick of the scenario shows the row in one of its
// windows as the row's event lands, or "" when one does. The rows an event
// is about and the state they are in are read as the arrows gate reads
// them; the window is read from the arrows the row walked in the tick and
// before it (rolloutspec.RowWindows.Shown).
func (g *traceGate) unreachedBy(s *scenarioLedger, walks []map[int32][]string, r rolloutspec.CreditRow, rw rolloutspec.RowWindows) string {
	landed := 0
	for pos, tl := range s.ticks {
		if !tl.hadView {
			continue
		}
		for _, e := range tl.events {
			if e.id != r.Cell.Event || !admitsVariant(r.Cell.Variants, e.variant) {
				continue
			}
			landed++
			for _, idx := range g.candidates(tl, e) {
				if rw.Shown(g.unitTick(tl, idx, rw, walks[pos][idx]), g.sameState) {
					return ""
				}
			}
		}
	}
	event := r.Cell.Event
	if len(r.Cell.Variants) > 0 {
		event += "[" + strings.Join(r.Cell.Variants, "|") + "]"
	}
	if landed == 0 {
		return "no tick of the scenario stages or shows " + event
	}
	return fmt.Sprintf("%s lands in %d ticks of the scenario, never on a row inside the %s", event, landed, rw.Describe())
}

// unitTick reads one row of a tick for the window reading: its state as
// the tick starts, the arrows that describe its committed moves, the
// arrows out of its state whose event landed on it, and its latest
// earlier walk.
func (g *traceGate) unitTick(tl *tickLedger, idx int32, rw rolloutspec.RowWindows, latest []string) rolloutspec.UnitTick {
	state := stateBefore(tl, idx)
	unit := rolloutspec.UnitTick{State: state, Latest: latest}
	for _, mv := range movesOf(tl, idx) {
		unit.Moved = append(unit.Moved, mv.walks...)
	}
	unit.Fired = rw.ArrowsFired(state, g.landedOn(tl, idx))
	return unit
}

// creditWalks threads each row's latest walk through the scenario: per
// tick position, the arrows of the latest move the row made before that
// tick, and the self arrows fired on it since. A tick that ran no pass
// changes nothing.
func (g *traceGate) creditWalks(s *scenarioLedger, rw rolloutspec.RowWindows) []map[int32][]string {
	out := make([]map[int32][]string, len(s.ticks))
	latest := map[int32][]string{}
	for pos, tl := range s.ticks {
		out[pos] = make(map[int32][]string, len(latest))
		for idx, ids := range latest {
			out[pos][idx] = ids
		}
		if !tl.hadView {
			continue
		}
		for _, mv := range tl.moves {
			latest[mv.index] = append([]string(nil), mv.walks...)
		}
		for idx := range tl.before {
			if self := rw.SelfArrowsFired(stateBefore(tl, idx), g.landedOn(tl, idx)); len(self) > 0 {
				latest[idx] = append(append([]string(nil), latest[idx]...), self...)
			}
		}
	}
	return out
}

// landedOn reports, for one row of a tick, whether an event landed on it.
func (g *traceGate) landedOn(tl *tickLedger, idx int32) func(event, variant string) bool {
	return func(event, variant string) bool {
		for _, e := range tl.events {
			if e.id != event || (variant != "" && e.variant != variant) {
				continue
			}
			for _, i := range g.candidates(tl, e) {
				if i == idx {
					return true
				}
			}
		}
		return false
	}
}

// sameState reports whether a row's state is the one wanted; a wanted
// Failed admits every Failed shape, as the arrows gate reads it.
func (g *traceGate) sameState(want, got string) bool {
	return want == got || (want == string(types.StateFailed) && g.ts.failedShape(got))
}

// admitsVariant reports whether a row's variant list admits a staged
// variant; an empty list admits every one.
func admitsVariant(variants []string, variant string) bool {
	if len(variants) == 0 {
		return true
	}
	return containsString(variants, variant)
}
