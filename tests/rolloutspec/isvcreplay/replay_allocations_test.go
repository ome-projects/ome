package isvcreplay_test

import (
	"flag"
	"testing"

	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
)

var updateReplayAllocations = flag.Bool("update-replay-allocations", false, "record allocations for the selected walks")

func TestObservedReplayAllocations(t *testing.T) {
	budget := allocbudget.Open(t, "testdata/replay_allocations.json", *updateReplayAllocations)
	defer budget.Close()
	for _, name := range []string{"stale-read-misses-open", "engine-gangs-surge-one-at-a-time-under-the-default-budget"} {
		walk := scenarioNamed(t, name)
		budget.Check(name, func() {
			if result := observeScenario(walk); result.err != nil {
				t.Fatal(result.err)
			}
		})
	}
}
