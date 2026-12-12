package isvcreplay_test

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// eventReading is what one scenario's golden shows among the Kubernetes
// events the pass records: every owed reason at least once, exactly its
// count when the term names one, and no forbidden reason at all. A term is
// a reason with an optional :count. The lane's trace names no object, so a
// term that names a Component is refused.
type eventReading struct {
	scenario string
	owes     []string
	forbids  []string
}

// eventReadings are the scenarios whose goldens are read for their events:
// the idle rollback and resume verbs on a settled service, each refused
// with its warning before a two-step canary walks to the end, and the
// three pushes of a prefill/decode pair beside two routers under a
// rollingUpdate group, a blueGreen group and no group.
var eventReadings = []eventReading{
	{scenario: "prefill-decode-idle-rollback-ignored-then-two-step-canary-completes",
		owes: []string{"CanaryRollbackIgnored", "CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{scenario: "prefill-decode-idle-resume-rejected-then-two-step-canary-completes",
		owes: []string{"RolloutResumeRejected", "CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{scenario: "engine-idle-rollback-ignored-then-two-step-canary-completes",
		owes: []string{"CanaryRollbackIgnored", "CanaryStepAdvanced", "CanaryCompleted", "RolloutRunOpened", "RolloutRunClosed"}},
	{scenario: "prefill-decode-two-two-rolling-group-surge-one-at-a-time-beside-two-routers",
		owes: []string{"CoordinationGroupSurging", "CoordinationGroupCompleted", "MixedPairingObserved"}},
	{scenario: "prefill-decode-two-two-bluegreen-group-surge-one-at-a-time-beside-two-routers",
		owes: []string{"CoordinationGroupSurging", "CoordinationGroupCompleted"}},
	{scenario: "prefill-decode-two-two-pushed-together-with-no-group-beside-two-routers",
		owes:    []string{"ConsiderCoordinationGroup"},
		forbids: []string{"CoordinationGroupSurging"}},
	// The canary stops at the last step on the reference prefill/decode
	// shapes: a ready timeout or a gate that never answers stops the unit
	// Failed and the pass records one warning naming the held roll.
	{scenario: "twelve-prefill-eight-decode-canary-stopped-at-the-last-step-holds-the-roll", owes: []string{"CanaryRollHeld"}},
	{scenario: "sixteen-prefill-eight-decode-canary-stopped-at-the-last-step-holds-the-roll", owes: []string{"CanaryRollHeld"}},
	{scenario: "twenty-four-prefill-eight-decode-canary-stopped-at-the-last-step-holds-the-roll", owes: []string{"CanaryRollHeld"}},
	{scenario: "twelve-prefill-eight-decode-canary-last-gate-never-answers-and-holds-the-roll", owes: []string{"CanaryRollHeld"}},
	{scenario: "sixteen-prefill-eight-decode-canary-last-gate-never-answers-and-holds-the-roll", owes: []string{"CanaryRollHeld"}},
}

// eventTerm is one term of a reading: a reason and an optional count.
var eventTerm = regexp.MustCompile(`^([A-Z][A-Za-z]+)(?::([1-9][0-9]*))?$`)

// TestServiceRecordsTheEventsItsScenariosOwe replays each scenario, holds
// the trace to its golden and reads the golden's event lines against the
// reading: every owed reason recorded, at its count where one is named,
// and no forbidden reason recorded.
//
// With ROLLOUT_LOCK_SCENARIO_SHARD=k/n the test replays the k-th of n parts
// of eventReadings, dealt out by position. Every run builds the list in the
// same order, so the n parts together replay every row once.
func TestServiceRecordsTheEventsItsScenariosOwe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	shard := scenarioShard(t)
	for i, reading := range eventReadings {
		if !shard.Owns(i) {
			continue
		}
		tc, ok := byName[reading.scenario]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", reading.scenario)
		}
		t.Run(reading.scenario, func(t *testing.T) {
			parallelRow(t)
			trace := runScenario(t, tc.scenario)
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the trace of %s is not its golden; record it before reading its events", reading.scenario)
			}
			recorded := recordedEventReasons(trace)
			for _, term := range reading.owes {
				reason, count := parseEventTerm(t, term)
				switch n := recorded[reason]; {
				case n == 0:
					t.Errorf("no %s event is recorded (recorded: %s)", reason, recordedWords(recorded))
				case count > 0 && n != count:
					t.Errorf("%s is recorded %d time(s); the reading expects exactly %d", reason, n, count)
				}
			}
			for _, term := range reading.forbids {
				reason, count := parseEventTerm(t, term)
				if count > 0 {
					t.Fatalf("forbidden term %q names a count; a forbidden reason is recorded no times", term)
				}
				if n := recorded[reason]; n > 0 {
					t.Errorf("%s is recorded %d time(s) where the reading forbids it", reason, n)
				}
			}
		})
	}
}

// parseEventTerm reads a term's reason and count; a term outside the
// grammar, or one naming a Component, fails the test.
func parseEventTerm(t *testing.T, term string) (string, int) {
	t.Helper()
	if strings.Contains(term, "@") {
		t.Fatalf("term %q names a Component; the lane's trace names no object, so the reading cannot hold it", term)
	}
	m := eventTerm.FindStringSubmatch(term)
	if m == nil {
		t.Fatalf("term %q is not a reason with an optional :count", term)
	}
	count, _ := strconv.Atoi(m[2])
	return m[1], count
}

// recordedEventReasons counts the trace's event lines by reason; a line
// reads `tick=N event <Type> <Reason> <message>`.
func recordedEventReasons(trace string) map[string]int {
	out := map[string]int{}
	for _, line := range strings.Split(trace, "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 4 && strings.HasPrefix(fields[0], "tick=") && fields[1] == "event" {
			out[fields[3]]++
		}
	}
	return out
}

// recordedWords spells the recorded reasons with their counts.
func recordedWords(recorded map[string]int) string {
	if len(recorded) == 0 {
		return "none"
	}
	reasons := make([]string, 0, len(recorded))
	for reason := range recorded {
		reasons = append(reasons, reason)
	}
	sort.Strings(reasons)
	words := make([]string, 0, len(reasons))
	for _, reason := range reasons {
		words = append(words, fmt.Sprintf("%s x%d", reason, recorded[reason]))
	}
	return strings.Join(words, ", ")
}
