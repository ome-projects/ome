package isvcreplay_test

import "testing"

// determinismRuns is how many times one scenario is replayed before its
// trace is believed: enough to catch a map-order or wall-clock dependence.
const determinismRuns = 10

// TestReplayIsDeterministic replays every scenario ten times and requires
// identical traces. A difference is a defect in an engine or the driver,
// never something to normalize away. The scenarios run in parallel: every
// replay builds its own driver, fake apiserver and clock from the parsed
// scenario, which no run writes to, so one scenario's runs never see
// another's state.
func TestReplayIsDeterministic(t *testing.T) {
	shard := scenarioShard(t)
	for i, tc := range loadScenarios(t) {
		if !shard.Owns(i) {
			continue
		}
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			first := runScenario(t, tc.scenario)
			for run := 2; run <= determinismRuns; run++ {
				got := runScenario(t, tc.scenario)
				if got != first {
					t.Fatalf("run %d differs from run 1\n--- run 1 ---\n%s--- run %d ---\n%s", run, first, run, got)
				}
			}
		})
	}
}
