package replay_test

import (
	"os"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// crashLoopEventReading names a scenario whose golden is read for its
// event reasons: the ones the engine must not record on it and the ones
// it must. The crash walks stage an Instance that crashes on the running
// revision as a push lands: the roll owns that Instance, so a repair
// (RestartTriggered) is the failure the reading forbids under either
// restart policy. A walk in which the restart policy has to rebuild an
// Instance owes that reason instead.
type crashLoopEventReading struct {
	scenario string
	forbids  []string
	owes     []string
}

// crashLoopEventReadings are the scenarios whose goldens are read for
// their events; a family's rows file appends its scenarios from init.
var crashLoopEventReadings []crashLoopEventReading

// TestCrashLoopWalksRecordNoRepair replays each scenario, holds the trace
// to its golden and reads the golden's event lines: no forbidden reason is
// recorded, and every owed reason is recorded at least once.
func TestCrashLoopWalksRecordNoRepair(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	seen := map[string]bool{}
	for _, reading := range crashLoopEventReadings {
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
			trace := runScenario(t, tc.scenario)
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the trace of %s is not its golden; record it before reading its events", reading.scenario)
			}
			recorded := crashLoopEventReasons(trace)
			for _, reason := range reading.forbids {
				if n := recorded[reason]; n > 0 {
					t.Errorf("%s is recorded %d time(s) where the reading forbids it", reason, n)
				}
			}
			for _, reason := range reading.owes {
				if recorded[reason] == 0 {
					t.Errorf("%s is not recorded where the reading owes it", reason)
				}
			}
		})
	}
}

// crashLoopEventReasons counts the trace's event lines by reason.
func crashLoopEventReasons(trace string) map[string]int {
	out := map[string]int{}
	for _, line := range strings.Split(trace, "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 4 && strings.HasPrefix(fields[0], "tick=") && fields[1] == "event" {
			out[fields[3]]++
		}
	}
	return out
}

func TestRunnerKeepsTheExitDuringTheKubeletWait(t *testing.T) {
	const walk = "three-instances-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed"
	var start, firstExit, secondExit time.Time
	seen := 0
	observeWalk(t, walk, func(v replay.TickView) {
		switch v.Tick {
		case 5:
			start = v.Now
			return
		case 9:
			firstExit = v.Now
		case 11:
			secondExit = v.Now
		case 12:
		default:
			return
		}
		pods := v.Pods[0]
		if len(pods) != 1 || len(pods[0].Status.ContainerStatuses) != 1 {
			t.Fatalf("tick %d: want the new pod and its runner", v.Tick)
		}
		seen++
		cs := pods[0].Status.ContainerStatuses[0]
		last := cs.LastTerminationState.Terminated
		wantStart, wantExit := start, firstExit
		if v.Tick != 9 {
			wantStart, wantExit = firstExit, secondExit
		}
		if last == nil || last.ExitCode != 1 || last.Message != "runner stopped" || !last.StartedAt.Time.Equal(wantStart) || !last.FinishedAt.Time.Equal(wantExit) {
			t.Errorf("tick %d: got last exit %v, want the run from %v to %v with its message", v.Tick, last, wantStart, wantExit)
		}
	})
	if seen != 3 {
		t.Errorf("checked %d exit observations, want three", seen)
	}
}
