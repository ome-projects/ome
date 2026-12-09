package gangplacement

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

type batchStart struct {
	free  room
	ways  int
	steps []event
}

// Distinct placements in a finished batch give distinct service endings.
// When they leave the same room, the next batch has the same choices for each.
func collectStart(starts []batchStart, add batchStart) []batchStart {
	for i, start := range starts {
		if start.free == add.free {
			starts[i].ways += add.ways
			if len(add.steps) < len(start.steps) {
				starts[i].steps = add.steps
			}
			return starts
		}
	}
	return append(starts, add)
}

func (r roll) searchRoll() endStates {
	if r.events != 0 {
		return r.search(nil)
	}
	starts := []batchStart{{free: r.spare, ways: 1}}
	var result endStates
	for i, batch := range r.batches {
		var next []batchStart
		for _, start := range starts {
			one := roll{domains: r.domains, policy: r.policy, spare: start.free, batches: [][]gang{batch}}
			one.search(func(s state, steps []event) {
				order := slices.Concat(start.steps, steps)
				if !one.settled(s) {
					result.total += start.ways
					result.stranded += start.ways
					result.rollStranded += start.ways
					if result.shortest == nil || len(order) < len(result.shortest) {
						result.shortest, result.shortestRoll = order, order
					}
					return
				}
				if i == len(r.batches)-1 {
					result.total += start.ways
					return
				}
				order = append(order, event{kind: nextBatch})
				next = collectStart(next, batchStart{s.free, start.ways, order})
			})
		}
		starts = next
	}
	return result
}

func (r roll) follow(t *testing.T, s state, e event) state {
	t.Helper()
	found := false
	var out state
	match := func(next state, candidate event) {
		if candidate == e {
			out, found = next, true
		}
	}
	r.steps(s, match)
	r.changes(s, match)
	if !found {
		t.Fatalf("cannot apply event %+v to %+v under %s", e, s, r.policy.name)
	}
	return out
}

func (r roll) words(t *testing.T, events []event) string {
	t.Helper()
	b := 0
	s := r.open(state{free: r.spare}, 0)
	steps := []string{fmt.Sprintf("start with %v free", r.spare[:r.domains])}
	for pos := 0; pos < len(events); pos++ {
		e := events[pos]
		s = r.follow(t, s, e)
		g := gang{name: "new gang", width: r.newWidth}
		if e.gang >= 0 {
			g = r.batches[b][e.gang]
		}
		d := 'A' + rune(e.domain)
		var step string
		switch e.kind {
		case releasePod, enterGate:
			count := 1
			for pos+1 < len(events) && events[pos+1] == e {
				pos++
				count++
				s = r.follow(t, s, e)
			}
			if e.kind == enterGate {
				step = fmt.Sprintf("admit %d more from %s in %c", count, g.name, d)
			} else {
				step = fmt.Sprintf("free %d from %s in %c", count, g.name, d)
			}
		case arrive:
			step = g.name + " arrives"
		case plan:
			step = fmt.Sprintf("first of %s enters the gate in %c", g.name, d)
		case waitForNodes:
			step = fmt.Sprintf("%s waits for reserved nodes in %c", g.name, d)
		case refusePlan:
			step = fmt.Sprintf("%s finds no fit and gives up its previous domain", g.name)
		case nextBatch:
			b++
			step = fmt.Sprintf("open batch %d", b+1)
		case forget:
			step = "scheduler restarts"
		case loseOccupied:
			step = fmt.Sprintf("lose a node still running %s in %c", g.name, d)
		case removeOnLostNode:
			step = fmt.Sprintf("remove the old pod of %s on the lost node", g.name)
		case loseForming:
			step = fmt.Sprintf("lose an unfilled place for %s in %c", g.name, d)
		case endWait:
			step = fmt.Sprintf("the wait for %s ends and its members return their places in %c", g.name, d)
		case lose:
			step = fmt.Sprintf("lose one node in %c", d)
			if e.gang >= 0 {
				step += " held for " + g.name
			}
		}
		steps = append(steps, step)
	}
	var waits []string
	for i, g := range r.batches[b] {
		if s.members[i] == waiting {
			waits = append(waits, g.name)
		}
	}
	if s.newGang == waiting {
		waits = append(waits, "new gang")
	}
	if len(waits) == 0 || s.occurred() != r.events {
		t.Fatalf("path ends with waiting gangs %v and outside events %d, want a waiting gang and %d", waits, s.occurred(), r.events)
	}
	r.steps(s, func(next state, e event) { t.Fatalf("path stops while event %+v can still run", e) })
	steps = append(steps, fmt.Sprintf("%s waiting with %v free", strings.Join(waits, "+"), s.free[:r.domains]))
	return strings.Join(steps, " / ")
}

func TestFullPoolCanLeaveFourNodesSplitBetweenTwoDomains(t *testing.T) {
	r := exampleRoll()
	if len(r.batches) != 5 {
		t.Fatalf("got %d batches, want five", len(r.batches))
	}
	got := r.searchRoll()
	if len(got.shortestRoll) == 0 {
		t.Fatalf("no replacement waited in any model ending (total %d)", got.total)
	}
	order := r.words(t, got.shortestRoll)
	const wantEvents = 20
	if len(got.shortestRoll) != wantEvents {
		t.Fatalf("shortest order has %d events, want %d: %s", len(got.shortestRoll), wantEvents, order)
	}
	for _, want := range []string{
		"free 2 from N3 in B / N3 arrives / free 2 from W1 in A / first of N3 enters the gate in A",
		"free 2 from W1 in A / W1 arrives / W1 waiting with [2 2 0] free",
	} {
		if !strings.Contains(order, want) {
			t.Fatalf("shortest order lacks %q: %s", want, order)
		}
	}
	t.Logf("one of five decode gangs waits after %d events: %s", len(got.shortestRoll), order)
}
