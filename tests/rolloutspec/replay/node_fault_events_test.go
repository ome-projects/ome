package replay_test

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// nodeFaultEventReading is what one walk's golden shows among the
// Kubernetes events the engine records as a node refuses, loses or drains
// a pod: every owed reason at least once, exactly its count when the term
// names one, and no forbidden reason at all. A term is an event reason
// with an optional :count.
type nodeFaultEventReading struct {
	scenario string
	owes     []string
	forbids  []string
}

// nodeFaultEventReadings are the walks whose goldens are read for their
// events; a family's rows file appends them.
var nodeFaultEventReadings []nodeFaultEventReading

// nodeFaultEventTerm is one term of a reading: a reason and an optional count.
var nodeFaultEventTerm = regexp.MustCompile(`^([A-Z][A-Za-z]+)(?::([1-9][0-9]*))?$`)

// TestNodeFaultWalksRecordTheEventsTheyOwe replays each walk, holds the
// trace to its golden and reads the golden's event lines against the
// reading: a pod the kubelet refused is deleted and created again by the attempt
// that owns its name or rebuilt by the restart policy, a node gone has its pods
// force-deleted, and the reading says which the golden shows.
func TestNodeFaultWalksRecordTheEventsTheyOwe(t *testing.T) {
	checkWalksRecordTheEventsTheyOwe(t, nodeFaultEventReadings)
}

// checkWalksRecordTheEventsTheyOwe replays each reading's walk, holds the
// trace to its golden and counts the golden's event lines by reason: every
// owed reason is recorded, exactly its count when the term names one, and
// no forbidden reason is recorded at all. The node-fault and the plain-push
// tables are read by this one check.
func checkWalksRecordTheEventsTheyOwe(t *testing.T, readings []nodeFaultEventReading) {
	t.Helper()
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	seen := make(map[string]bool, len(readings))
	for _, reading := range readings {
		if seen[reading.scenario] {
			t.Fatalf("scenario %s has two event readings", reading.scenario)
		}
		seen[reading.scenario] = true
		tc, ok := byName[reading.scenario]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", reading.scenario)
		}
		t.Run(reading.scenario, func(t *testing.T) {
			t.Parallel()
			trace := runScenario(t, tc.scenario)
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the trace of %s is not its golden; record it before reading its events", reading.scenario)
			}
			recorded := nodeFaultEventCounts(trace)
			for _, term := range reading.owes {
				reason, count := nodeFaultTermOf(t, term)
				if n := recorded[reason]; n == 0 || (count > 0 && n != count) {
					t.Errorf("%s is recorded %d time(s); the reading owes it%s (recorded: %s)", reason, n, countWords(count), nodeFaultReasonWords(recorded))
				}
			}
			for _, term := range reading.forbids {
				reason, count := nodeFaultTermOf(t, term)
				if count != 0 {
					t.Fatalf("forbidden event %s specifies a positive count", term)
				}
				if n := recorded[reason]; n > 0 {
					t.Errorf("%s is recorded %d time(s) where the reading forbids it", reason, n)
				}
			}
		})
	}
}

func countWords(count int) string {
	if count == 0 {
		return ""
	}
	return fmt.Sprintf(" exactly %d time(s)", count)
}

// nodeFaultTermOf splits a term into its reason and count.
func nodeFaultTermOf(t *testing.T, term string) (string, int) {
	t.Helper()
	m := nodeFaultEventTerm.FindStringSubmatch(term)
	if m == nil {
		t.Fatalf("term %q is not a reason with an optional :count", term)
	}
	count, _ := strconv.Atoi(m[2])
	return m[1], count
}

// The adapter publishes a failed attempt as an InstanceFailed warning.
func nodeFaultEventCounts(trace string) map[string]int {
	out := map[string]int{}
	for _, line := range strings.Split(trace, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 || !strings.HasPrefix(fields[0], "tick=") {
			continue
		}
		switch fields[1] {
		case "event":
			if len(fields) >= 4 {
				out[fields[3]]++
			}
		case "warn":
			if fields[2] == "instanceFailed" {
				out["InstanceFailed"]++
			}
		}
	}
	return out
}

// nodeFaultReasonWords spells the recorded reasons with their counts.
func nodeFaultReasonWords(recorded map[string]int) string {
	reasons := make([]string, 0, len(recorded))
	for reason := range recorded {
		reasons = append(reasons, reason)
	}
	sort.Strings(reasons)
	words := make([]string, 0, len(reasons))
	for _, reason := range reasons {
		words = append(words, fmt.Sprintf("%s x%d", reason, recorded[reason]))
	}
	if len(words) == 0 {
		return "none"
	}
	return strings.Join(words, ", ")
}
