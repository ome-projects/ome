package isvcreplay_test

import (
	"context"
	"os"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// canaryPairWalk is one four-step timed canary over a reference
// prefill/decode pair, read for three things: each version's
// prefill:decode picture stays on the fleet line through the steps (the
// lane's reading P, which its own watch reads only while no partition
// stands); every Instance of both sides ends on the new version with the
// run closed Completed; and the golden records every event the walk owes.
type canaryPairWalk struct {
	name string
	owes []string
}

// canaryPairWalks are the walks, registered by the family rows files.
var canaryPairWalks []canaryPairWalk

// TestPrefillDecodeCanaryPairWalks replays each walk with the observer on,
// holds the trace to its golden and holds the walk to the three readings.
func TestPrefillDecodeCanaryPairWalks(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, walk := range canaryPairWalks {
		tc, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.name)
		}
		walk := walk
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			watch := newRatioWatch(tc.scenario)
			read := 0
			var last replay.TickView
			observe := func(view replay.TickView) {
				last = view
				applies, findings := versionRatioThroughSteps(watch, view)
				if applies {
					read++
				}
				for _, finding := range findings {
					t.Error(finding)
				}
			}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
			if err != nil {
				t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
			}
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the probe changed the trace of %s", walk.name)
			}
			if read == 0 {
				t.Fatalf("%s: no tick had both sides pushed; the scenario drives no version-ratio reading", walk.name)
			}
			assertCanaryPairEnd(t, walk.name, last)
			assertWalkEvents(t, walk.owes, nil, recordedEventReasons(trace), nil)
		})
	}
}

func init() {
	declareHeld(versionRatioHeldThroughSteps("TestPrefillDecodeCanaryPairWalks", func() []string {
		var out []string
		for _, walk := range canaryPairWalks {
			out = append(out, walk.name)
		}
		return out
	}))
}

// assertCanaryPairEnd holds the last tick to the settled end of a
// completed canary: every Instance of both sides on the new version, each
// replica's current revision promoted to it, and the run closed Completed.
func assertCanaryPairEnd(t *testing.T, name string, last replay.TickView) {
	t.Helper()
	for _, c := range pairingSides {
		ir := last.Replicas[c]
		if ir == nil {
			t.Errorf("%s: at the end the %s replica is gone", name, c)
			continue
		}
		if ir.Status.CurrentRevision != ir.Status.UpdateRevision {
			t.Errorf("%s: at the end the %s replica has not promoted its current revision", name, c)
		}
		for _, row := range ir.Status.InstanceStatuses {
			if row.RunningRevision != ir.Status.UpdateRevision || row.TargetRevision != "" {
				t.Errorf("%s: at the end %s Instance %d is not on the new version", name, c, row.Index)
			}
		}
	}
	rollout := last.Service.Status.Rollout
	switch {
	case rollout == nil || rollout.LastRun == nil:
		t.Errorf("%s: at the end no run has closed", name)
	case rollout.ActiveRun != nil:
		t.Errorf("%s: at the end the run is still open", name)
	case rollout.LastRun.Outcome != v1beta1.RolloutRunCompleted:
		t.Errorf("%s: at the end the run closed %s, not Completed", name, rollout.LastRun.Outcome)
	}
}
