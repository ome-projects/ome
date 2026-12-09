package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// The update strategies the push-back scenarios run under, named once so a
// table row reads the way a case header does.
var (
	surge    = workloadtypes.UpdateStrategySurgeThenDrain
	recreate = workloadtypes.UpdateStrategyRecreatePod
	inPlace  = workloadtypes.UpdateStrategyInPlaceIfPossible
)

// rollbackScenario is one push-back timeline: version 2 is pushed and version
// 1 is set back at a named moment of the roll. The row carries the update
// strategy and the budget of every pushed member (the budget is maxSurge for
// a surging member and maxUnavailable otherwise), whether 4 decode Instances
// and 2 routers stand beside the 4 prefill, whether one rollingUpdate group
// paces the push, whether an Instance was promoted on version 2 when the
// push came back (the replica then empties its current revision and a fresh
// run brings the Instances back; an attempt that has not served is turned
// back and ends on version 1, so a push back at the first new pod or while
// held reopens nothing), and the bounds the golden
// shows per member: the most live pods on any tick and the fewest serving
// once every Instance of the count has served. A member with maxSurge 2
// under a rollingUpdate group with no budget of its own peaks one over its
// count: the group's default budget of 25 percent admits one surge at a
// time.
type rollbackScenario struct {
	name     string
	strategy workloadtypes.UpdateStrategyType
	budget   string
	pd       bool
	grouped  bool
	reopens  bool
	bounds   map[v1beta1.ComponentType]memberBudget
}

// rollbackScenarios names every push-back scenario with its shape.
var rollbackScenarios = []rollbackScenario{
	{"four-engines-rolling-in-place-one-rolled-back-at-settling", inPlace, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-rolling-in-place-one-rolled-back-at-the-first-new-pod", inPlace, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-rolling-in-place-one-rolled-back-at-the-last-instance", inPlace, "1", false, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-rolling-in-place-one-rolled-back-while-held", inPlace, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-rolling-recreate-one-rolled-back-at-settling", recreate, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-rolling-recreate-one-rolled-back-at-the-first-new-pod", recreate, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-rolling-recreate-one-rolled-back-at-the-first-old-pod-draining", recreate, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-rolling-recreate-one-rolled-back-at-the-last-instance", recreate, "1", false, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-rolling-recreate-one-rolled-back-while-held", recreate, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-rolling-surge-one-rolled-back-at-settling", surge, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-rolling-surge-one-rolled-back-at-the-first-new-pod", surge, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-rolling-surge-one-rolled-back-at-the-first-old-pod-draining", surge, "1", false, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-rolling-surge-one-rolled-back-at-the-last-instance", surge, "1", false, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-rolling-surge-one-rolled-back-while-held", surge, "1", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-rolling-surge-two-rolled-back-at-settling", surge, "2", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-rolling-surge-two-rolled-back-at-the-first-new-pod", surge, "2", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-rolling-surge-two-rolled-back-at-the-first-old-pod-draining", surge, "2", false, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-rolling-surge-two-rolled-back-at-the-last-instance", surge, "2", false, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-rolling-surge-two-rolled-back-while-held", surge, "2", false, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-in-place-one-rolled-back-at-settling", inPlace, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-ungrouped-in-place-one-rolled-back-at-the-first-new-pod", inPlace, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-ungrouped-in-place-one-rolled-back-at-the-last-instance", inPlace, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-ungrouped-in-place-one-rolled-back-while-held", inPlace, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-ungrouped-recreate-one-rolled-back-at-settling", recreate, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-ungrouped-recreate-one-rolled-back-at-the-first-new-pod", recreate, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-ungrouped-recreate-one-rolled-back-at-the-first-old-pod-draining", recreate, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-ungrouped-recreate-one-rolled-back-at-the-last-instance", recreate, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-ungrouped-recreate-one-rolled-back-while-held", recreate, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}}},
	{"four-engines-ungrouped-surge-one-rolled-back-at-settling", surge, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-surge-one-rolled-back-at-the-first-new-pod", surge, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-surge-one-rolled-back-at-the-first-old-pod-draining", surge, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-surge-one-rolled-back-at-the-last-instance", surge, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-surge-one-rolled-back-while-held", surge, "1", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}}},
	{"four-engines-ungrouped-surge-two-rolled-back-at-settling", surge, "2", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}}},
	{"four-engines-ungrouped-surge-two-rolled-back-at-the-first-new-pod", surge, "2", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}}},
	{"four-engines-ungrouped-surge-two-rolled-back-at-the-first-old-pod-draining", surge, "2", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}}},
	{"four-engines-ungrouped-surge-two-rolled-back-at-the-last-instance", surge, "2", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}}},
	{"four-engines-ungrouped-surge-two-rolled-back-while-held", surge, "2", false, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}}},
	{"prefill-decode-four-four-rolling-in-place-one-rolled-back-at-settling", inPlace, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-in-place-one-rolled-back-at-the-first-new-pod", inPlace, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-in-place-one-rolled-back-at-the-last-instance", inPlace, "1", true, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-in-place-one-rolled-back-while-held", inPlace, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-recreate-one-rolled-back-at-settling", recreate, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-recreate-one-rolled-back-at-the-first-new-pod", recreate, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-recreate-one-rolled-back-at-the-first-old-pod-draining", recreate, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-recreate-one-rolled-back-at-the-last-instance", recreate, "1", true, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-recreate-one-rolled-back-while-held", recreate, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-surge-one-rolled-back-at-settling", surge, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-surge-one-rolled-back-at-the-first-new-pod", surge, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-surge-one-rolled-back-at-the-first-old-pod-draining", surge, "1", true, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-surge-one-rolled-back-at-the-last-instance", surge, "1", true, true, true, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-surge-one-rolled-back-while-held", surge, "1", true, true, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-surge-one-rolled-back-at-settling", surge, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-surge-one-rolled-back-at-the-first-new-pod", surge, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-surge-one-rolled-back-at-the-first-old-pod-draining", surge, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-surge-one-rolled-back-at-the-last-instance", surge, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ungrouped-surge-one-rolled-back-while-held", surge, "1", true, false, false, map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
}

// rollbackShapeOf is the shape the production gate is asked with: every
// side under the row's strategy and budget, the routers surging on their own
// budget of one.
func rollbackShapeOf(sc rollbackScenario) referenceShape {
	side := referenceShapeSide{strategy: sc.strategy, budget: intstr.Parse(sc.budget)}
	shape := referenceShape{sides: map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: side}, order: []v1beta1.ComponentType{v1beta1.EngineComponent}}
	if sc.pd {
		shape.sides[v1beta1.DecoderComponent] = side
		shape.order = append(shape.order, v1beta1.DecoderComponent)
		shape = withRouter(shape, intstr.FromInt32(1))
	}
	return shape
}

// rollbackTick is one tick as the push-back readings see it: the reference-shape
// probe's reading plus, per member, the revision pair, the live and serving
// pods, and the outcome of the last closed run.
type rollbackTick struct {
	referenceShapeTick
	current, update map[v1beta1.ComponentType]string
	live, serving   map[v1beta1.ComponentType]int32
	runID           string
	lastOutcome     v1beta1.RolloutRunOutcome
}

func describeRollbackTick(t *testing.T, view replay.TickView, shape referenceShape) (string, rollbackTick) {
	t.Helper()
	text, pt := describeReferenceShapeTick(t, view, shape)
	rt := rollbackTick{referenceShapeTick: pt, current: map[v1beta1.ComponentType]string{}, update: map[v1beta1.ComponentType]string{},
		live: map[v1beta1.ComponentType]int32{}, serving: map[v1beta1.ComponentType]int32{}}
	listed := readyRoutingUIDs(view, view.Services, view.EndpointSlices)
	for _, c := range shape.order {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		rt.current[c], rt.update[c] = ir.Status.CurrentRevision, ir.Status.UpdateRevision
		serving := map[int32]bool{}
		for _, pod := range view.Pods[c] {
			if pod.DeletionTimestamp != nil {
				continue
			}
			rt.live[c]++
			index, found := query.InstanceIdxFromLabels(pod)
			if found && podreadiness.ReadyAndServing(pod) && pod.Labels[query.LabelRunner] != workloadtypes.RunnerWorker &&
				(listed == nil || listed.Has(pod.UID)) {
				serving[index] = true
			}
		}
		rt.serving[c] = int32(len(serving))
	}
	if rollout := view.Service.Status.Rollout; rollout != nil {
		if rollout.ActiveRun != nil {
			rt.runID = rollout.ActiveRun.RunID
		}
		if rollout.LastRun != nil {
			rt.lastOutcome = rollout.LastRun.Outcome
		}
	}
	return text, rt
}

// TestRollbackGateProbe replays the push-back scenarios with the observer
// on and records, after every pass, the reference-shape probe's picture (pods by
// version, counters, group phase, the update gate's answer to a start of
// each side). The record is held to golden/<scenario>.gates. On top of it
// the walk is held to six readings: a member never runs more live pods than
// its ceiling and, once every Instance of its count has served, never serves
// fewer than its minimum; under a group every start the scenario staged was
// admitted on the previous tick's picture with the run open; from the push
// back on the group reads Idle exactly on the ticks where every member's
// revision pair is back on the starting revision, since the replica
// empties its current revision at the push back while an Instance is off
// it and the way back reads as a roll until it is restored; a service with
// no group never opens a run; the service ends with every Instance Ready and serving on
// the starting revision, the replica pair back on it, no pod of version 2
// left and no run open; and under a group the run that targeted version 2
// closed as replaced by a newer target, followed by a fresh run that closed
// Completed where an Instance had to come back from version 2.
func TestRollbackGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, sc := range rollbackScenarios {
		tc, ok := byName[sc.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", sc.name)
		}
		shape := rollbackShapeOf(sc)
		t.Run(sc.name, func(t *testing.T) {
			parallelRow(t)
			var out strings.Builder
			var ticks []rollbackTick
			var last replay.TickView
			observe := func(view replay.TickView) {
				text, rt := describeRollbackTick(t, view, shape)
				out.WriteString(text)
				ticks = append(ticks, rt)
				last = view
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
				t.Fatalf("the probe changed the trace of %s", sc.name)
			}
			gates := filepath.Join("golden", sc.name+".gates")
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
					t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", sc.name, gates, recorded, out.String())
				}
			}
			assertRollbackWalk(t, sc, shape, ticks)
			assertRollbackEnd(t, sc, shape, ticks, last)
		})
	}
}

// revertTickOf is the index of the first tick on which every pushed member's
// update revision is the starting revision again after having left it, or
// -1 when the push never came back.
func revertTickOf(sc rollbackScenario, shape referenceShape, ticks []rollbackTick) int {
	start := ticks[0].update
	left := false
	for i, rt := range ticks {
		away := rt.update[v1beta1.EngineComponent] != start[v1beta1.EngineComponent]
		if away {
			left = true
			continue
		}
		if left {
			return i
		}
	}
	return -1
}

// assertRollbackWalk holds the ticks to the bounds, the admitted starts, the
// group's reading after the push back and the absence of a run without a
// group.
func assertRollbackWalk(t *testing.T, sc rollbackScenario, shape referenceShape, ticks []rollbackTick) {
	t.Helper()
	revert := revertTickOf(sc, shape, ticks)
	if revert < 0 {
		t.Fatalf("%s: no tick shows the push back on the engine", sc.name)
	}
	stood := map[v1beta1.ComponentType]bool{}
	for i, rt := range ticks {
		for _, finding := range rollbackBoundFindings(sc, rt, stood) {
			t.Error(finding)
		}
		if !sc.grouped {
			if rt.runOpen || rt.closed {
				t.Errorf("%s: tick %d: a service with no rollout group records a run", sc.name, rt.tick)
			}
			continue
		}
		if i >= revert {
			assertRollbackPhaseFollowsThePair(t, sc, ticks[0], rt)
		}
		// A tick whose update revision moved reads every row anew against the
		// new target; the starts it shows are the push or the push back, not
		// Instances the gate was asked about.
		if i > 0 && ticks[i-1].update[v1beta1.EngineComponent] == rt.update[v1beta1.EngineComponent] {
			assertRollbackStartsAdmitted(t, sc.name, shape, ticks[i-1].referenceShapeTick, rt.referenceShapeTick)
		}
	}
	for c := range sc.bounds {
		if !stood[c] {
			t.Errorf("%s: no tick shows every %s Instance serving; the golden proves no serving minimum for it", sc.name, c)
		}
	}
}

// rollbackBoundFindings reads one tick against the row's bounds: each
// member's live pods against its ceiling and, once every Instance of its
// count has served, its distinct servers in rotation against its minimum. It returns the
// sentences assertRollbackWalk fails with.
func rollbackBoundFindings(sc rollbackScenario, rt rollbackTick, stood map[v1beta1.ComponentType]bool) []string {
	var findings []string
	for c, want := range sc.bounds {
		desired := rt.desired[c]
		if desired == 0 {
			continue
		}
		if rt.live[c] > want.ceiling {
			findings = append(findings, fmt.Sprintf("%s: tick %d: %s runs %d live pods, over its ceiling of %d", sc.name, rt.tick, c, rt.live[c], want.ceiling))
		}
		if rt.serving[c] >= desired {
			stood[c] = true
		}
		if stood[c] && rt.serving[c] < want.minimum {
			findings = append(findings, fmt.Sprintf("%s: tick %d: %d distinct %s servers are in rotation, under the serving minimum of %d", sc.name, rt.tick, rt.serving[c], c, want.minimum))
		}
	}
	return findings
}

func init() {
	declareHeld(heldReading{
		Reading: readingPairableCapacity, Probe: "TestRollbackGateProbe", By: "assertRollbackWalk",
		Counts:  "counts distinct servers in rotation on every tick after the component first serves its full size, against the row's minimum.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldWithoutProtocolChange,
		Walks: rollbackHeldWalks, Refuses: rollbackRefusesAMemberThatStopsServing,
	})
}

// rollbackHeldWalks are the rows whose bounds hold a serving minimum for
// every member of their walk.
func rollbackHeldWalks() []string {
	var out []string
	for _, sc := range rollbackScenarios {
		if boundsEveryMember(sc.name, sc.bounds) {
			out = append(out, sc.name)
		}
	}
	return out
}

// rollbackRefusesAMemberThatStopsServing replays a row's walk and, once a
// member has stood whole, reads the same ticks with every pod of that
// member gone.
func rollbackRefusesAMemberThatStopsServing(t *testing.T) []string {
	rows := map[string]rollbackScenario{}
	for _, sc := range rollbackScenarios {
		rows[sc.name] = sc
	}
	return refusedOnAWalk(rollbackHeldWalks(), func(walk string) []string {
		sc := rows[walk]
		shape := rollbackShapeOf(sc)
		return stoppedServingFindings(t, walk, sc.bounds, func(view replay.TickView, stood map[v1beta1.ComponentType]bool) []string {
			_, rt := describeRollbackTick(t, view, shape)
			return rollbackBoundFindings(sc, rt, stood)
		})
	})
}

// assertRollbackPhaseFollowsThePair holds the group's reading after the push
// back to the replica pairs: Idle once every member's current revision is
// back on the starting revision, and a roll in flight while one is still
// empty or on another revision. The replica empties its current revision at
// the push back while an Instance is off it, so the way back reads as a
// roll until the current revision is restored.
func assertRollbackPhaseFollowsThePair(t *testing.T, sc rollbackScenario, start, rt rollbackTick) {
	t.Helper()
	off := ""
	for c := range sc.bounds {
		if rt.current[c] != start.current[c] || rt.update[c] != start.update[c] {
			off = fmt.Sprintf("%s reads current=%q update=%q", c, rt.current[c], rt.update[c])
			break
		}
	}
	switch {
	case off == "" && rt.phase != v1beta1.CoordinationPhaseIdle:
		t.Errorf("%s: tick %d: the group reads %s with every member's pair back on the starting revision, want Idle", sc.name, rt.tick, rt.phase)
	case off != "" && rt.phase == v1beta1.CoordinationPhaseIdle:
		t.Errorf("%s: tick %d: the group reads Idle while %s; the way back is a roll in flight until the current revision is restored", sc.name, rt.tick, off)
	}
}

// assertRollbackStartsAdmitted holds one tick's starts of the two sides to
// the gate's answers of the tick before: a start is a row that neither ran
// the update revision nor moved toward it and now does one or the other,
// read on an Instance that served (one that served nothing is the
// workload's to rebuild without a consult); the run was open and the gate
// admitted the k-th start with k already taken.
func assertRollbackStartsAdmitted(t *testing.T, name string, shape referenceShape, prev, pt referenceShapeTick) {
	t.Helper()
	for _, c := range shape.order {
		if c == v1beta1.RouterComponent {
			continue
		}
		var starts int32
		for index, row := range pt.rows[c] {
			before, existed := prev.rows[c][index]
			if !existed || before.toward || before.promoted || !before.serving {
				continue
			}
			if row.toward || row.promoted {
				starts++
			}
		}
		if starts == 0 {
			continue
		}
		if !prev.runOpen {
			t.Errorf("%s: tick %d: %s started %d Instance(s) before the run was open", name, pt.tick, c, starts)
			continue
		}
		for k := int32(0); k < starts; k++ {
			v, ok := prev.answer(c, k)
			if !ok {
				t.Errorf("%s: tick %d: %s started %d Instance(s) but the record of tick %d has no answer with %d already taken", name, pt.tick, c, starts, prev.tick, k)
				continue
			}
			if !v.allowed {
				t.Errorf("%s: tick %d: %s started %d Instance(s), but on tick %d the gate refused the start with %d already taken: gate=%s reason=%q", name, pt.tick, c, starts, prev.tick, k, v.gate, v.reason)
			}
		}
	}
}

// assertRollbackEnd holds the last tick to the operator's end state after a
// push back: the replica pair of every member back on the starting
// revision, every row Ready with no operation and no target on it, the
// counters at the count, every pod Ready and serving with its label, no pod
// of another revision, no run open, and under a group the last run closed
// the way the scenario promises and the group Idle.
func assertRollbackEnd(t *testing.T, sc rollbackScenario, shape referenceShape, ticks []rollbackTick, last replay.TickView) {
	t.Helper()
	end := ticks[len(ticks)-1]
	for _, c := range shape.order {
		ir := last.Replicas[c]
		if ir == nil || ir.Spec.Replicas == nil {
			t.Errorf("%s: at the end the %s replica is missing or names no count", sc.name, c)
			continue
		}
		start := ticks[0].update[c]
		if ir.Status.CurrentRevision != start || ir.Status.UpdateRevision != start {
			t.Errorf("%s: at the end the %s replica reads current=%s update=%s, want both on the starting revision %s", sc.name, c, ir.Status.CurrentRevision, ir.Status.UpdateRevision, start)
		}
		desired := *ir.Spec.Replicas
		if ir.Status.Replicas != desired || ir.Status.ReadyReplicas != desired || ir.Status.UpdatedReplicas != desired {
			t.Errorf("%s: at the end the %s replica counts replicas=%d ready=%d updated=%d, want %d of each", sc.name, c, ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.UpdatedReplicas, desired)
		}
		for _, problem := range rowsOffTheStart(ir, start) {
			t.Errorf("%s: at the end %s %s", sc.name, c, problem)
		}
		hash := query.RevisionHashFromControllerRevisionName(start)
		var onStart int32
		for _, pod := range last.Pods[c] {
			switch {
			case pod.Labels[query.LabelRevisionHash] != hash:
				t.Errorf("%s: at the end %s pod %s carries revision %s, not the starting revision", sc.name, c, pod.Name, pod.Labels[query.LabelRevisionHash])
			case !podreadiness.ReadyAndServing(pod):
				t.Errorf("%s: at the end %s pod %s is not Ready and serving", sc.name, c, pod.Name)
			default:
				onStart++
			}
		}
		if onStart != desired {
			t.Errorf("%s: at the end %s has %d pods Ready and serving on the starting revision, want %d", sc.name, c, onStart, desired)
		}
	}
	if end.runOpen {
		t.Errorf("%s: at the end a run is still open", sc.name)
	}
	if !sc.grouped {
		return
	}
	if end.phase != v1beta1.CoordinationPhaseIdle {
		t.Errorf("%s: at the end the group reads %s, not Idle", sc.name, end.phase)
	}
	outcome := v1beta1.RolloutRunSuperseded
	if sc.reopens {
		outcome = v1beta1.RolloutRunCompleted
	}
	if !end.closed || end.lastOutcome != outcome {
		t.Errorf("%s: at the end the last run reads %q, want a closed run with the outcome %s", sc.name, end.lastOutcome, outcome)
	}
	runs := map[string]bool{}
	for _, rt := range ticks {
		if rt.runID != "" {
			runs[rt.runID] = true
		}
	}
	want := 1
	if sc.reopens {
		want = 2
	}
	if len(runs) != want {
		t.Errorf("%s: the record shows %d run id(s), want %d: the push's run%s", sc.name, len(runs), want, map[bool]string{true: " and the fresh run of the push back", false: " alone"}[sc.reopens])
	}
}

// rowsOffTheStart lists what keeps a member's published rows from the end
// state: a row not Ready, with an operation or a target on it, or running
// another revision than the starting one.
func rowsOffTheStart(ir *v1beta1.InferenceReplica, start string) []string {
	var out []string
	for _, row := range ir.Status.InstanceStatuses {
		switch {
		case row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil:
			out = append(out, fmt.Sprintf("row %d reads phase=%s op=%+v, want Ready with no operation", row.Index, row.Phase, row.Operation))
		case row.TargetRevision != "":
			out = append(out, fmt.Sprintf("row %d still targets %q", row.Index, row.TargetRevision))
		case row.RunningRevision != start:
			out = append(out, fmt.Sprintf("row %d runs %s, not the starting revision", row.Index, query.RevisionHashFromControllerRevisionName(row.RunningRevision)))
		}
	}
	sort.Strings(out)
	return out
}

func TestRolledBackPodKeepsItsExitUntilItIsReplaced(t *testing.T) {
	const walk = "prefill-decode-canary-push-reverted-after-the-crash-loop-stop"
	var uid string
	seen := 0
	observeWalk(t, walk, func(v replay.TickView) {
		if v.Tick != 11 && v.Tick != 14 && v.Tick != 15 {
			return
		}
		pods := podsByMemberInstance(v)[memberInstance{v1beta1.EngineComponent, 3}]
		if len(pods) != 1 || len(pods[0].Status.ContainerStatuses) != 1 || len(pods[0].Spec.Containers) != 1 {
			t.Fatalf("tick %d: want one engine pod with its runner", v.Tick)
		}
		seen++
		pod := pods[0]
		mode := ""
		for _, env := range pod.Spec.Containers[0].Env {
			if env.Name == "RUN_MODE" {
				mode = env.Value
			}
		}
		if v.Tick == 15 {
			if uid == string(pod.UID) || mode != "" || pod.Annotations["example.com/channel"] != "" {
				t.Errorf("tick %d: the restored pod must have its own identity and its version 1 template", v.Tick)
			}
			return
		}
		cs := pod.Status.ContainerStatuses[0]
		if v.Tick == 11 {
			uid = string(pod.UID)
		}
		last := cs.LastTerminationState.Terminated
		if uid == "" || string(pod.UID) != uid || cs.RestartCount != 1 || last == nil || last.ExitCode != 1 || last.Message != "runner stopped" {
			t.Errorf("tick %d: want the same runner with one restart and its recorded exit message, got %+v", v.Tick, cs)
		}
		if mode != "test" || pod.Annotations["example.com/channel"] != "test" {
			t.Errorf("tick %d: the pod must still carry the environment and annotation of version 2", v.Tick)
		}
	})
	if seen != 3 {
		t.Errorf("checked %d pod observations, want three", seen)
	}
}

func TestRollbackCapacityCountsEachRoutedServerOnce(t *testing.T) {
	const walk = "prefill-decode-two-two-rolling-surge-one-rolled-back-while-held-with-the-engine-promoted"
	const engine = v1beta1.EngineComponent
	at := slices.IndexFunc(rollbackScenarios, func(sc rollbackScenario) bool { return sc.name == walk })
	if at < 0 {
		t.Fatal("the prefill rollback has no budget")
	}
	shape := rollbackShapeOf(rollbackScenarios[at])
	views := operationViews(t, scenarioNamed(t, walk).scenario)
	for _, v := range views {
		survivor := otherServingPrefill(v)
		if survivor == "" {
			continue
		}
		check := func(t *testing.T, v replay.TickView) {
			t.Helper()
			_, got := describeRollbackTick(t, v, shape)
			if got.serving[engine] != 1 {
				t.Errorf("tick %d counts %d prefill servers with only server 0 in rotation", v.Tick, got.serving[engine])
			}
		}
		t.Run("server 1 stops serving", func(t *testing.T) {
			check(t, takenOutOfRotation(v, engine, []string{survivor}))
		})
		t.Run("the service stops listing server 1", func(t *testing.T) {
			v = withoutReadyRollbackEndpoint(v, survivor)
			check(t, v)
		})
		return
	}
	t.Fatal("the first prefill server never has both pods serving")
}

// The other prefill server provides one place when the first server has two pods in rotation.
func otherServingPrefill(v replay.TickView) string {
	var copies int
	var other string
	for _, pod := range v.Pods[v1beta1.EngineComponent] {
		if pod.DeletionTimestamp != nil || !podreadiness.ReadyAndServing(pod) {
			continue
		}
		index, found := query.InstanceIdxFromLabels(pod)
		if found && index == 0 {
			copies++
		} else if found && index == 1 {
			other = pod.Name
		}
	}
	if copies == 2 {
		return other
	}
	return ""
}

func withoutReadyRollbackEndpoint(v replay.TickView, name string) replay.TickView {
	v.EndpointSlices = slices.Clone(v.EndpointSlices)
	for i := range v.EndpointSlices {
		slice := v.EndpointSlices[i].DeepCopy()
		for j, ep := range slice.Endpoints {
			if ep.TargetRef != nil && ep.TargetRef.Name == name {
				ready := false
				slice.Endpoints[j].Conditions.Ready = &ready
			}
		}
		v.EndpointSlices[i] = *slice
	}
	return v
}
