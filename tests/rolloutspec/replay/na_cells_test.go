package replay_test

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// The table calls a cell n/a when the event cannot land on a row in that
// state. A golden can contradict that: a tick that stages the event while a
// row sits in the state shows the event landing there, and what the pass
// then did to the row is behaviour the table has not decided.
//
// naReach keys every n/a cell of the before window by state and event and
// walks every tick of every golden with the reader the trace floor uses.
// A key is reached when a tick that ran a pass stages the event, with a
// variant the cell names, and a row the event is about is in the state
// when the tick starts. A row of an owner already released past its
// teardown deadline is no row, so a late signal landing then is not a
// reach.
type naReach struct {
	key       string
	reason    string
	ticks     int
	scenarios []string
	outcomes  map[string]int
	first     string
}

func naReaches(t *testing.T, g *traceGate) []*naReach {
	t.Helper()
	grid, err := g.machine.Expand()
	if err != nil {
		t.Fatalf("expand %s machine: %v", g.machine.Machine, err)
	}
	na := map[string]*rolloutspec.Cell{}
	for _, gc := range grid.Cells {
		if gc.Cell.Outcome != rolloutspec.OutcomeNA || gc.Window != rolloutspec.WindowBefore {
			continue
		}
		na[gc.State+"/"+tickEvent{id: gc.Event, variant: gc.Variant}.key()] = gc.Cell
	}
	reached := map[string]*naReach{}
	for _, s := range g.ledgers {
		for _, tl := range s.ticks {
			if !tl.hadView {
				continue
			}
			for _, e := range tl.events {
				if e.derived {
					continue
				}
				for _, idx := range g.candidates(tl, e) {
					st := stateBefore(tl, idx)
					if st == string(types.StateEmpty) && tl.teardown && len(tl.after) == 0 {
						continue
					}
					key := st + "/" + e.key()
					cell, ok := na[key]
					if !ok {
						continue
					}
					did := "stays"
					if mv := movesOf(tl, idx); len(mv) > 0 {
						did = "-> " + mv[len(mv)-1].to
					} else if tl.writes[idx] > 0 {
						did = "stays, written"
					}
					r := reached[key]
					if r == nil {
						r = &naReach{key: key, reason: cell.Reason, outcomes: map[string]int{},
							first: fmt.Sprintf("%s tick %d row %d %s", s.name, tl.tick, idx, did)}
						reached[key] = r
					}
					r.ticks++
					r.outcomes[did]++
					if len(r.scenarios) == 0 || r.scenarios[len(r.scenarios)-1] != s.name {
						r.scenarios = append(r.scenarios, s.name)
					}
				}
			}
		}
	}
	out := make([]*naReach, 0, len(reached))
	for _, r := range reached {
		r.scenarios = uniqueSorted(r.scenarios)
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].key < out[j].key })
	t.Logf("%d n/a cells in the before window, %d reached by some golden tick", len(na), len(out))
	return out
}

// goldenReaches reads every scenario's replay with the trace reader and
// lists the n/a cells of the before window its ticks reach.
func goldenReaches(t *testing.T) []*naReach {
	t.Helper()
	machine, err := rolloutspec.Load(machineName)
	if err != nil {
		t.Fatalf("load %s machine: %v", machineName, err)
	}
	return naReaches(t, newTraceGate(t, machine, corpusRecords(t)))
}

// TestNotApplicableCellsAgainstTheGoldens lists every n/a cell the goldens
// reach, with what the pass did to the row, and holds their number to
// machines/instance.trace-floor.yaml. The number only goes down: a cell
// the goldens reach is decided into a row or the scenario is moved off it.
func TestNotApplicableCellsAgainstTheGoldens(t *testing.T) {
	floor, err := rolloutspec.LoadTraceFloor(machineName)
	if err != nil {
		t.Fatalf("load trace floor: %v", err)
	}
	reached := goldenReaches(t)
	for _, r := range reached {
		did := make([]string, 0, len(r.outcomes))
		for k, n := range r.outcomes {
			did = append(did, fmt.Sprintf("%s x%d", k, n))
		}
		sort.Strings(did)
		t.Logf("n/a reached: %s | %d ticks in %d scenarios | the pass did: %s | first %s | table reason: %s | scenarios: %s",
			r.key, r.ticks, len(r.scenarios), strings.Join(did, ", "), r.first, r.reason, strings.Join(r.scenarios, " "))
	}
	if len(reached) < floor.NotApplicableReached {
		t.Logf("the goldens reach %d n/a cells, floor %d (-%d): lower not_applicable_reached in machines/%s.trace-floor.yaml with the cells this change decided",
			len(reached), floor.NotApplicableReached, floor.NotApplicableReached-len(reached), machineName)
	}
	if msg := floor.NotApplicableBreach(len(reached)); msg != "" {
		t.Error(msg)
	}
}

// TestTargetVariantNamesAReplacementGeneration holds the scenarios to the
// event vocabulary: the target variant of a pod or endpoint event names the
// replacement generation of a surge or migration pair, so a scenario may
// stage it only while a row the event is about sits in a state that has
// such a pair. Everywhere else the pod is the row's own generation and the
// event is staged as source. A target tick on a row with no pair reaches a
// cell the table calls n/a, which is how this check reads it.
func TestTargetVariantNamesAReplacementGeneration(t *testing.T) {
	for _, r := range goldenReaches(t) {
		if !strings.HasSuffix(r.key, "[target]") {
			continue
		}
		t.Errorf("%s: the target variant is staged on a row with no surge or migration pair in %d ticks of %d scenarios (first %s); stage the pod's own generation as [source]: %s",
			r.key, r.ticks, len(r.scenarios), r.first, strings.Join(r.scenarios, " "))
	}
}
