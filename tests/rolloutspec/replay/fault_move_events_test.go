package replay_test

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// faultMoveEventReading is what one move's golden shows among the events
// the pass records: every owed reason at least once and no forbidden
// reason at all. Each term is a bare event reason.
type faultMoveEventReading struct {
	scenario string
	owes     []string
	forbids  []string
}

// faultMoveEventReadings are the moves whose goldens are read for their
// events: a move under a quota with room for no further pod, which warns
// that the surge create is blocked on every pass and expires at its
// deadline; and the same with a second request once the quota is raised,
// which then completes.
var faultMoveEventReadings = []faultMoveEventReading{
	{scenario: "four-instances-move-under-a-full-quota-fails-at-its-deadline",
		owes:    []string{"MigrationSurgeCreateBlocked", "InstanceQuotaBlocked", "MigrationExpired"},
		forbids: []string{"MigrationCompleted"}},
	{scenario: "two-gangs-move-under-a-full-quota-fails-at-its-deadline",
		owes:    []string{"MigrationSurgeCreateBlocked", "InstanceQuotaBlocked", "MigrationExpired"},
		forbids: []string{"MigrationCompleted"}},
	{scenario: "four-instances-move-under-a-full-quota-fails-at-its-deadline-then-a-second-request-moves-it-once-the-quota-is-raised",
		owes: []string{"MigrationSurgeCreateBlocked", "InstanceQuotaBlocked", "MigrationExpired", "MigrationCompleted"}},
	{scenario: "two-gangs-move-under-a-full-quota-fails-at-its-deadline-then-a-second-request-moves-it-once-the-quota-is-raised",
		owes: []string{"MigrationSurgeCreateBlocked", "InstanceQuotaBlocked", "MigrationExpired", "MigrationCompleted"}},
}

// eventReasonWord is a bare event reason; the Instance lane's trace names
// no object, so a term carries neither a Component nor a count.
var eventReasonWord = regexp.MustCompile(`^[A-Z][A-Za-z]+$`)

// goldenEventLine reads the reason off a golden's event line, which reads
// `tick=N event <Type> <Reason> <message>`.
var goldenEventLine = regexp.MustCompile(`^tick=[0-9]+ event (?:Normal|Warning) ([A-Za-z]+)`)

// TestFaultMoveRecordsTheEventsItsScenariosOwe replays each move, holds
// its trace to the golden and reads the golden's event lines against the
// reading: every owed reason recorded and no forbidden reason recorded.
func TestFaultMoveRecordsTheEventsItsScenariosOwe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, reading := range faultMoveEventReadings {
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
			recorded := goldenEventReasons(trace)
			for _, term := range reading.owes {
				if !eventReasonWord.MatchString(term) {
					t.Fatalf("term %q is not a bare event reason", term)
				}
				if !recorded[term] {
					t.Errorf("no %s event is recorded; the golden records %s", term, strings.Join(sortedReasons(recorded), ", "))
				}
			}
			for _, term := range reading.forbids {
				if recorded[term] {
					t.Errorf("%s is recorded where the reading forbids it", term)
				}
			}
		})
	}
}

// goldenEventReasons is the set of event reasons a trace records.
func goldenEventReasons(trace string) map[string]bool {
	out := map[string]bool{}
	for _, line := range strings.Split(trace, "\n") {
		if m := goldenEventLine.FindStringSubmatch(line); m != nil {
			out[m[1]] = true
		}
	}
	return out
}

func sortedReasons(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for reason := range set {
		out = append(out, reason)
	}
	slices.Sort(out)
	return out
}
