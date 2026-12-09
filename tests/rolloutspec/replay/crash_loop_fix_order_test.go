package replay_test

import (
	"os"
	"strconv"
	"strings"
	"testing"
)

// crashLoopFixOrder names a crash walk whose push is the fix, and the
// Instance the walk breaks. The broken Instance serves nothing while its
// peers serve, so a roll that reaches it last leaves the service short for
// the whole roll. The reading holds that the broken Instance is not the
// last one to complete its update. It needs two peers beside the broken
// Instance: with one peer the roll may have taken that peer before the
// break landed, and the order is then the break's timing.
type crashLoopFixOrder struct {
	scenario string
	broken   int
}

// crashLoopFixOrders are the walks read for the order; a family's rows
// file appends its walks from init.
var crashLoopFixOrders []crashLoopFixOrder

// TestCrashLoopWalksFixTheBrokenInstanceBeforeItsLastPeer replays each
// walk, holds the trace to its golden and reads the golden's event lines
// for the order in which the Instances complete their update: every
// Instance of the count completes once, and the broken one is not last.
func TestCrashLoopWalksFixTheBrokenInstanceBeforeItsLastPeer(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	seen := map[string]bool{}
	for _, reading := range crashLoopFixOrders {
		if seen[reading.scenario] {
			t.Fatalf("scenario %s is read twice", reading.scenario)
		}
		seen[reading.scenario] = true
		tc, ok := byName[reading.scenario]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", reading.scenario)
		}
		t.Run(reading.scenario, func(t *testing.T) {
			t.Parallel()
			holdFixOrder(t, tc, reading.broken)
		})
	}
}

// holdFixOrder replays one walk, holds the trace to its golden and holds
// the order of its update completions: every Instance of the count
// completes once, and the broken one is not last.
func holdFixOrder(t *testing.T, tc loaded, broken int) {
	t.Helper()
	trace := runScenario(t, tc.scenario)
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if trace != string(want) {
		t.Fatalf("the trace of %s is not its golden; record it before reading its order", tc.name)
	}
	order := updateCompletionOrder(trace)
	count := int(tc.scenario.Initial.Spec.Replicas)
	if count < 3 {
		t.Fatalf("the walk runs %d Instances; the order needs two peers beside the broken one", count)
	}
	if len(order) != count {
		t.Fatalf("%d of %d Instances complete their update (order %v)", len(order), count, order)
	}
	completed := map[int]bool{}
	for _, index := range order {
		if completed[index] {
			t.Errorf("Instance %d completes its update twice (order %v)", index, order)
		}
		completed[index] = true
	}
	if !completed[broken] {
		t.Fatalf("the broken Instance %d never completes its update (order %v)", broken, order)
	}
	if order[len(order)-1] == broken {
		t.Errorf("the broken Instance %d is the last to complete its update (order %v)", broken, order)
	}
	t.Logf("the Instances complete their update in the order %v; the broken one is %d", order, broken)
}

// updateCompletionOrder lists the Instances in the order the trace's
// RecreateUpdateCompleted events name them. The engine records that
// reason when an Instance reaches the pushed revision under either
// strategy.
func updateCompletionOrder(trace string) []int {
	var order []int
	for _, line := range strings.Split(trace, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 || !strings.HasPrefix(fields[0], "tick=") || fields[1] != "event" || fields[3] != "RecreateUpdateCompleted" {
			continue
		}
		for _, field := range fields[4:] {
			if value, ok := strings.CutPrefix(field, "instance="); ok {
				if index, err := strconv.Atoi(value); err == nil {
					order = append(order, index)
				}
			}
		}
	}
	return order
}
