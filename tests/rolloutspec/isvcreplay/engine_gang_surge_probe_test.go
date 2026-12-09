package isvcreplay_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// engineGangSurgeScenarios are the timelines of an engine of gangs rolled
// under SurgeThenDrain in a group of the engine alone that names no budget:
// each gang's replacement is built as a row of its own beside its source,
// so the replica publishes one row more than its spec asks for while a pair
// stands.
var engineGangSurgeScenarios = []string{
	"engine-gangs-surge-one-at-a-time-under-the-default-budget",
}

// gangSurgeShape is that shape for the probe: SurgeThenDrain under the
// group's default budget, a quarter of four gangs rounded up, one gang.
var gangSurgeShape = probeShape{
	strategy: workloadtypes.UpdateStrategySurgeThenDrain,
	budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1},
	start:    "surge-start",
	already:  "surges-already-open",
}

// surgeGateAnswer is one answer of the production update gate on a tick, for a
// surge with inFlight surges already taken in the pass.
type surgeGateAnswer struct {
	inFlight int32
	allowed  bool
	gate     v1beta1.RolloutHoldGate
	reason   string
}

// gangTick is one tick of the probe: whether a run is open, the rows the
// engine's replica publishes, how many gang surges stand open (a source row
// at the Surge step), and the gate's answers for the engine.
type gangTick struct {
	tick    int
	runOpen bool
	rows    int32
	open    int32
	answers []surgeGateAnswer
}

func (gt gangTick) answer(t *testing.T, inFlight int32) surgeGateAnswer {
	t.Helper()
	for _, a := range gt.answers {
		if a.inFlight == inFlight {
			return a
		}
	}
	t.Fatalf("tick %d: the engine was not asked with %d surges open", gt.tick, inFlight)
	return surgeGateAnswer{}
}

// TestEngineGangSurgeGateProbe replays the gang surge scenarios with the
// observer on, records what the production update gate answers an engine
// surge with zero and one surge already open in the pass, holds the trace
// to its golden and the record to golden/<scenario>.gates, and holds the
// answers to the budget with assertGangSurgeBudget.
func TestEngineGangSurgeGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, name := range engineGangSurgeScenarios {
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		t.Run(name, func(t *testing.T) {
			parallelRow(t)
			var out strings.Builder
			var ticks []gangTick
			observe := func(view replay.TickView) {
				text, answers := describeTick(t, view, gangSurgeShape)
				out.WriteString(text)
				gt := gangTick{tick: view.Tick, runOpen: view.Service.Status.Rollout != nil && view.Service.Status.Rollout.ActiveRun != nil}
				if ir := view.Replicas[v1beta1.EngineComponent]; ir != nil {
					gt.rows = int32(len(ir.Status.InstanceStatuses))
					for _, row := range ir.Status.InstanceStatuses {
						if row.Operation != nil && row.Operation.Step == workloadtypes.UpdateStepSurge {
							gt.open++
						}
					}
				}
				for _, a := range answers {
					if a.component == v1beta1.EngineComponent {
						gt.answers = append(gt.answers, surgeGateAnswer{inFlight: a.inFlight, allowed: a.allowed, gate: a.gate, reason: a.reason})
					}
				}
				ticks = append(ticks, gt)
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
				t.Fatalf("the probe changed the trace of %s", name)
			}
			gates := filepath.Join("golden", name+".gates")
			if *update {
				if err := os.WriteFile(gates, []byte(out.String()), 0o644); err != nil {
					t.Fatalf("write %s: %v", gates, err)
				}
			} else {
				recorded, err := os.ReadFile(gates)
				if err != nil {
					t.Fatalf("read %s (run with -update to record it): %v", gates, err)
				}
				if string(recorded) != out.String() {
					t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", name, gates, recorded, out.String())
				}
			}
			assertGangSurgeBudget(t, name, ticks)
		})
	}
}

// assertGangSurgeBudget holds the record to the budget on every tick with
// the run open. While one pair stands the replica publishes five rows for
// four gangs, and the next surge is held under the Budget gate by the
// quarter of the four gangs the spec asks for: "surge budget 1 exhausted
// (current 1, in-flight 0, would become 2)". While no pair stands the
// replica publishes four rows, a surge is admitted, and a second one in the
// same pass is held by the same budget. The timeline opens one pair at a
// time, so a tick with two is a defect of the stand-in.
func assertGangSurgeBudget(t *testing.T, name string, ticks []gangTick) {
	t.Helper()
	withPair, withoutPair := 0, 0
	for _, gt := range ticks {
		if !gt.runOpen {
			continue
		}
		switch gt.open {
		case 1:
			withPair++
			if gt.rows != 5 {
				t.Errorf("tick %d: one pair stands, so the replica publishes five rows for four gangs; got %d", gt.tick, gt.rows)
			}
			a := gt.answer(t, 0)
			if a.allowed || a.gate != v1beta1.RolloutHoldGateBudget || !strings.Contains(a.reason, "surge budget 1 exhausted (current 1, in-flight 0, would become 2)") {
				t.Errorf("tick %d: with a pair standing the next surge is held by the budget of one; got allowed=%v gate=%s reason=%q", gt.tick, a.allowed, a.gate, a.reason)
			}
		case 0:
			withoutPair++
			if gt.rows != 4 {
				t.Errorf("tick %d: no pair stands, so the replica publishes four rows; got %d", gt.tick, gt.rows)
			}
			if a := gt.answer(t, 0); !a.allowed {
				t.Errorf("tick %d: with no pair standing a surge is admitted; got gate=%s reason=%q", gt.tick, a.gate, a.reason)
			}
			a := gt.answer(t, 1)
			if a.allowed || a.gate != v1beta1.RolloutHoldGateBudget || !strings.Contains(a.reason, "surge budget 1 exhausted (current 0, in-flight 1, would become 2)") {
				t.Errorf("tick %d: a second surge in the same pass is held by the budget of one; got allowed=%v gate=%s reason=%q", gt.tick, a.allowed, a.gate, a.reason)
			}
		default:
			t.Errorf("tick %d: %d pairs stand; the timeline opens one at a time", gt.tick, gt.open)
		}
	}
	if withPair == 0 || withoutPair == 0 {
		t.Fatalf("%s: the timeline no longer drives both pictures (ticks with a pair %d, without %d)", name, withPair, withoutPair)
	}
}
