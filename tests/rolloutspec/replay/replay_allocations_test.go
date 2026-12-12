package replay_test

import (
	"flag"
	"slices"
	"testing"

	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
)

var updateReplayAllocations = flag.Bool("update-replay-allocations", false, "record allocations for the selected walks")

func TestObservedReplayAllocations(t *testing.T) {
	walks := loadScenarios(t)
	states := newTableStates(corpus.machine)
	arrows := newArrowMatcher(corpus.machine, states)
	budget := allocbudget.Open(t, "testdata/replay_allocations.json", *updateReplayAllocations)
	defer budget.Close()
	for _, name := range []string{"drain-stale-cache-source-gone", "eight-engines-repair-during-an-annotation-rollout"} {
		index := slices.IndexFunc(walks, func(walk loaded) bool { return walk.name == name })
		if index < 0 {
			t.Fatalf("missing recorded walk %s", name)
		}
		budget.Check(name, func() {
			if result := observeScenario(walks[index], states, arrows); result.err != nil {
				t.Fatal(result.err)
			}
		})
	}
}
