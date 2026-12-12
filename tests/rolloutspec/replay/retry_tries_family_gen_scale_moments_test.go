// The gen-scale-moments family's rows of the table, written from the walks' facts.

package replay_test

import "testing"

// The operation and pod counts show how many times the workload controller
// starts an engine on a revision while rolling or changing size.
var retryTryReadingsGenScaleMoments = []retryTryReading{
	{scenario: "eight-engines-surge-one-scaled-to-twelve-at-the-first-new-pod", most: 1},
	{scenario: "eight-engines-surge-one-scaled-to-seven-at-the-first-drain", most: 1},
	{scenario: "eight-engines-surge-one-scaled-to-seven-after-the-next-surge-starts", most: 1},
	{scenario: "sixteen-engines-in-place-only-two-scaled-to-twenty-four-with-one-left", most: 1},
	{scenario: "sixteen-engines-in-place-only-two-scaled-to-twenty-four-as-the-roll-ends", most: 1},
	{scenario: "sixteen-engines-surge-ten-percent-scaled-to-twenty-four-at-the-first-drain", most: 1},
	{scenario: "sixteen-engines-surge-ten-percent-scaled-to-twenty-four-after-the-first-drain", most: 1},
	{scenario: "sixteen-engines-recreate-ten-percent-scaled-to-fourteen-at-the-first-new-pod", most: 1},
	{scenario: "eight-engines-surge-two-scaled-to-six-with-one-left", most: 1},
	{scenario: "eight-engines-surge-two-scaled-to-six-as-the-roll-ends", most: 1},
	{scenario: "four-gangs-of-two-in-place-one-scaled-to-two-at-the-first-drain", most: 1},
	{scenario: "four-gangs-of-two-in-place-a-quarter-scaled-to-two-at-the-first-new-pod", most: 1},
	{scenario: "four-gangs-of-two-in-place-one-scaled-to-six-at-the-first-drain", most: 1},
	{scenario: "four-gangs-of-two-in-place-one-scaled-to-six-the-rebuilt-gang-serves-first", most: 1},
	{scenario: "four-gangs-of-two-in-place-only-one-scaled-to-six-at-the-first-drain", most: 1},
	{scenario: "four-gangs-of-two-in-place-only-one-scaled-to-six-the-rebuilt-gang-serves-first", most: 1},
	{scenario: "four-gangs-of-two-in-place-only-one-scaled-to-three-at-the-first-drain", most: 1},
	{scenario: "gen-scale-moments-instance-bluegreen-16-recreate-25pct-to-24-finished", most: 1},
	{scenario: "gen-scale-moments-instance-bluegreen-16-recreate-25pct-to-24-one-left", most: 1},
	{scenario: "gen-scale-moments-instance-canary-16-recreate-10pct-to-8-after-stable", most: 1},
	{scenario: "gen-scale-moments-instance-canary-16-surge-10pct-to-24-after-stable", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-recreate-2-to-12-after-stable", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-recreate-25pct-to-6-second-split", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-recreate-25pct-to-6-pause-expired", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-recreate-25pct-to-6-timer-first", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-surge-1-to-12-after-stable", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-surge-1-to-4-after-stable", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-surge-1-to-4-second-split", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-surge-1-to-4-pause-expired", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-surge-1-to-4-timer-first", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-surge-1-to-7-after-stable", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-surge-1-to-7-second-split", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-surge-1-to-7-pause-expired", most: 1},
	{scenario: "gen-scale-moments-instance-canary-8-surge-1-to-7-timer-first", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenScaleMoments...)
}

// At least one in-place update starts. The trace shows at most one attempt per
// engine and revision, and the updates create no pods.
func TestGenScaleMomentsInPlaceStartsOnce(t *testing.T) {
	for _, name := range []string{
		"gen-scale-moments-instance-canary-8-in-place-2-to-4-after-stable",
		"gen-scale-moments-instance-canary-8-in-place-25pct-to-6-second-split",
		"gen-scale-moments-instance-canary-8-in-place-25pct-to-6-pause-expired",
		"gen-scale-moments-instance-canary-8-in-place-25pct-to-6-timer-first",
	} {
		t.Run(name, func(t *testing.T) {
			_, trace := recordedRetryWalk(t, name)
			tries := countRetryTries(trace)
			if len(tries.operations) == 0 || tries.most() != 1 || len(tries.podSets) != 0 {
				t.Errorf("saw %d engine updates, at most %d tries per engine and %d new pod sets", len(tries.operations), tries.most(), len(tries.podSets))
			}
		})
	}
}
