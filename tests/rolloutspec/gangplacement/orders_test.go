package gangplacement

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
)

// The scheduler's order test starts one four-pod gang in A. It selects
// the two-pod gangs alternately from B and C, preserving this queue order.
func orderRoll(pairs int, p policy) roll {
	batch := []gang{{"W1", 4, 0}}
	for i := range pairs {
		batch = append(batch, gang{fmt.Sprintf("N%d", i+1), 2, int8(1 + i%2)})
	}
	return roll{domains: 3, policy: p, batches: [][]gang{batch}}
}

type podTurn struct {
	gang   int
	remove bool
}

// Every old pod gets one removal turn. Its last removal puts all the new
// members in the queue, where each can take a scheduling turn separately.
func (r roll) sampleOrder(seed uint64, turns *[]podTurn) state {
	batch := r.batches[0]
	rng := rand.New(rand.NewPCG(seed, uint64(len(batch)-1)))
	s := r.open(state{}, 0)
	var ready, blocked []podTurn
	for id, g := range batch {
		for range g.width {
			ready = append(ready, podTurn{id, true})
		}
	}
	for len(ready) > 0 {
		i := rng.IntN(len(ready))
		pod := ready[i]
		if turns != nil {
			*turns = append(*turns, pod)
		}
		ready = slices.Delete(ready, i, i+1)
		id := pod.gang
		progress := false
		r.gangStep(s, id, batch[id], s.members[id], func(next state, e event) {
			s = next
			progress = e.kind != waitForNodes && e.kind != refusePlan
		})
		if !progress {
			blocked = append(blocked, pod)
			continue
		}
		if pod.remove && s.members[id] == 0 {
			s.setStatus(id, waiting)
			for range batch[id].width {
				ready = append(ready, podTurn{gang: id})
			}
		}
		ready = append(ready, blocked...)
		blocked = blocked[:0]
	}
	return s
}

type orderCounts struct{ tried, stranded int }

const schedulerOrderFile = "scheduler-orders.tsv"
const orderHeading = "policy\tpairs\tseed"

func TestGateOrdersMatchTheScheduler(t *testing.T) {
	data, err := os.ReadFile(schedulerOrderFile)
	if err != nil {
		t.Fatal(err)
	}
	stranded := make(map[string]bool)
	for _, row := range strings.Split(string(data), "\n") {
		stranded[row] = true
	}
	var result strings.Builder
	fmt.Fprintln(&result, orderHeading)
	for _, p := range []policy{wholeDomain, memberNodes} {
		for _, pairs := range []int{3, 4} {
			r := orderRoll(pairs, p)
			r.sampleOrders(t, func(seed uint64, waits bool) {
				key := fmt.Sprintf("%s\t%d\t%d", p.name, pairs, seed)
				if waits != stranded[key] {
					t.Fatalf("%s with %d pairs, seed %d: model waits = %t, scheduler waits = %t. Order: %s",
						p.name, pairs, seed, waits, stranded[key], r.orderText(seed))
				}
				if waits {
					fmt.Fprintln(&result, key)
				}
			})
		}
	}
	if result.String() != string(data) {
		t.Fatalf("%s contains a missing, extra or misplaced row", schedulerOrderFile)
	}
}

func (r roll) orderText(seed uint64) string {
	var turns []podTurn
	r.sampleOrder(seed, &turns)
	words := make([]string, 0, len(turns))
	for _, turn := range turns {
		action := "schedule "
		if turn.remove {
			action = "remove "
		}
		words = append(words, action+r.batches[0][turn.gang].name)
	}
	return strings.Join(words, ", ")
}

func (r roll) sampleOrders(t *testing.T, check func(uint64, bool)) orderCounts {
	t.Helper()
	const seeds = 2048
	counts := orderCounts{tried: seeds}
	for seed := range uint64(seeds) {
		s := r.sampleOrder(seed, nil)
		done := r.settled(s)
		if check != nil {
			check(seed, !done)
		}
		if done {
			r.checkBoundOrder(t, seed, s)
			continue
		}
		r.steps(s, func(_ state, e event) {
			t.Fatalf("%s, seed %d stopped with event %+v still possible. Order: %s", r.policy.name, seed, e, r.orderText(seed))
		})
		free := s.free
		slices.Sort(free[:])
		if s.members[0] != waiting || free != (room{0, 2, 2}) {
			t.Fatalf("seed %d under %s: expected the gang of four waiting with two pairs of free nodes, got %+v. Order: %s", seed, r.policy.name, s, r.orderText(seed))
		}
		counts.stranded++
	}
	return counts
}

func (r roll) checkBoundOrder(t *testing.T, seed uint64, s state) {
	t.Helper()
	if s.free != (room{}) {
		t.Fatalf("seed %d under %s finished on a full pool with %v nodes free. Order: %s", seed, r.policy.name, s.free, r.orderText(seed))
	}
	for id, g := range r.batches[0] {
		if r.policy.namedNodes && s.members[id] != placed(g.old) {
			t.Fatalf("seed %d placed %s outside its old domain. Order: %s", seed, g.name, r.orderText(seed))
		}
	}
}
