package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A row supplies the component, strategy and budget for one recorded walk.
type oneComponentStartGateWalk struct {
	name      string
	component v1beta1.ComponentType
	strategy  workloadtypes.UpdateStrategyType
	budget    intstr.IntOrString
}

// Families can append walks to this table.
var oneComponentStartGateWalks = []oneComponentStartGateWalk{
	{name: "four-engines-no-group-pushed-by-surge-one-at-a-time", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromInt32(1)},
	{name: "two-engine-gangs-recreate-push-tight-room", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "three-engine-gangs-recreate-push-tight-room", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
	{name: "gen-rollback-four-engines-recreate-broken-readiness-set-back-at-first-new-pod", component: v1beta1.EngineComponent, strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromInt32(1)},
}

// oneComponentGateAnswer is the live gate's answer to starting one
// Instance, with the starts of the pass already admitted ahead of it.
type oneComponentGateAnswer struct {
	instance    int32
	inFlight    int32
	replacement *int32
	allowed     bool
	reason      string
}

// oneComponentStartTick is one tick as the start-admission reading sees
// it: each Instance's row facts and the gate's answer per Instance.
type oneComponentStartTick struct {
	tick           int
	target         string
	admittedTarget string
	rows           map[int32]oneComponentRow
	answers        []oneComponentGateAnswer
}

type oneComponentRow struct {
	running string
	target  string
}

// Each staged start needs an admission on the previous tick.
func TestOneComponentStartGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, walk := range oneComponentStartGateWalks {
		tc, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.name)
		}
		walk := walk
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			_, record, ticks := runOneComponentStartGateProbe(t, tc, walk)
			assertOneComponentStartsAdmitted(t, walk, ticks)
			for _, gap := range rolloutspec.ServiceStartGaps(tc.scenario, rolloutspec.ComponentName(walk.component), string(walk.strategy), []byte(record)) {
				t.Error(gap)
			}
			if !t.Failed() {
				holdGateRecord(t, filepath.Join("golden", walk.name+".gates"), walk.name, record)
			}
		})
	}
}

// runOneComponentStartGateProbe replays one walk with the probe on and
// returns its trace, its gate record and its ticks. The trace must equal
// the golden: the probe only reads.
func runOneComponentStartGateProbe(t *testing.T, tc loaded, walk oneComponentStartGateWalk) (string, string, []oneComponentStartTick) {
	t.Helper()
	trace, record, ticks := observeOneComponentStartGateProbe(t, tc.scenario, walk)
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if trace != string(want) {
		t.Fatalf("the probe changed the trace of %s", walk.name)
	}
	return trace, record, ticks
}

// observeOneComponentStartGateProbe replays one parsed walk with the
// probe on and returns its trace, its gate record and its ticks, with no
// golden to hold: the controls replay walks that live only in the test.
func observeOneComponentStartGateProbe(t *testing.T, scenario *replay.Scenario, walk oneComponentStartGateWalk) (string, string, []oneComponentStartTick) {
	t.Helper()
	var out strings.Builder
	var ticks []oneComponentStartTick
	observe := func(view replay.TickView) {
		text, tick := describeOneComponentStartTick(t, view, walk)
		out.WriteString(text)
		ticks = append(ticks, tick)
	}
	if declared := scenario.Initial.Service.Components[string(walk.component)].UpdateStrategy; declared != nil && declared.Type != "" {
		holdRowToDeclaredStrategy(t, walk.component, referenceShapeSide{strategy: walk.strategy, budget: walk.budget}, declared)
	}
	rolling := &v1beta1.RollingUpdate{MaxUnavailable: &walk.budget}
	if walk.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		rolling = &v1beta1.RollingUpdate{MaxSurge: &walk.budget}
	}
	preview := &replay.UpdatePreviewOptions{
		Component: walk.component,
		Strategy:  &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyType(walk.strategy), RollingUpdate: rolling},
	}
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe, UpdatePreview: preview})
	if err != nil {
		t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
	}
	return trace, out.String(), ticks
}

// describeOneComponentStartTick renders one tick of the probe: the pods
// and the group the gate reads, then the live gate's answer to each
// Instance the pass could start, in the order one pass consults them.
func describeOneComponentStartTick(t *testing.T, view replay.TickView, walk oneComponentStartGateWalk) (string, oneComponentStartTick) {
	t.Helper()
	if len(view.Replicas) != 1 || view.Replicas[walk.component] == nil {
		t.Fatalf("tick %d: %s is not a walk of one %s: the pass publishes %d replicas", view.Tick, walk.name, walk.component, len(view.Replicas))
	}
	var b strings.Builder
	tick := oneComponentStartTick{tick: view.Tick, rows: map[int32]oneComponentRow{}}
	at := view.Now.Sub(replay.DefaultOptions().Start)
	fmt.Fprintf(&b, "tick=%d now=t+%s\n", view.Tick, at)
	ir := view.Replicas[walk.component]
	fmt.Fprintf(&b, "tick=%d %s pods %s\n", view.Tick, walk.component, podsByVersion(view.Pods[walk.component]))
	fmt.Fprintf(&b, "tick=%d %s replica current=%s update=%s replicas=%d ready=%d serving=%d updated=%d\n", view.Tick, walk.component,
		query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision), query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision),
		ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.UpdatedReplicas)
	fmt.Fprintf(&b, "tick=%d group %s\n", view.Tick, groupSummary(view.Service))
	tick.target = ir.Status.UpdateRevision
	tick.admittedTarget = view.UpdatePreview.Target
	for _, row := range ir.Status.InstanceStatuses {
		target := row.TargetRevision
		if op := row.Operation; op != nil && op.Type == v1beta1.InstanceOperationUpdate {
			target = op.TargetRevision
			if op.SurgeIndex != nil {
				fmt.Fprintf(&b, "tick=%d %s updating instance=%d replacement=%d\n", view.Tick, walk.component, row.Index, *op.SurgeIndex)
			}
		}
		tick.rows[row.Index] = oneComponentRow{running: row.RunningRevision, target: target}
	}
	tick.answers = oneComponentStartAnswers(&b, view, walk, ir)
	return b.String(), tick
}

// Only the replica can accept a start. Its component hold describes the pass as a whole.
func oneComponentStartAnswers(b *strings.Builder, view replay.TickView, walk oneComponentStartGateWalk, ir *v1beta1.InferenceReplica) []oneComponentGateAnswer {
	pass := view.UpdatePreview
	if hold := pass.Hold; hold != nil {
		fmt.Fprintf(b, "tick=%d %s hold gate=%s reason=%q\n", view.Tick, walk.component, hold.Gate, hold.Reason)
	}
	if len(pass.Starts) > 0 && pass.Target != ir.Status.UpdateRevision {
		fmt.Fprintf(b, "tick=%d %s preview update=%s\n", view.Tick, walk.component, query.RevisionHashFromControllerRevisionName(pass.Target))
	}
	var answers []oneComponentGateAnswer
	accepted := map[int32]bool{}
	var prior int32
	for _, start := range pass.Starts {
		if start.Target != pass.Target {
			continue
		}
		answer := oneComponentGateAnswer{instance: start.Index, inFlight: prior, allowed: true, replacement: start.Replacement}
		answers = append(answers, answer)
		kind := walk.strategy
		if strategy, ok := declaredStrategy(ir); ok {
			kind = workloadtypes.UpdateStrategyType(strategy.Type)
		}
		writeOneComponentStartGateLine(b, view.Tick, walk.component, kind, start.Step, answer)
		accepted[start.Index] = true
		prior++
	}
	_, candidates := freshStartCandidates(view, walk.component, ir)
	for _, candidate := range candidates {
		if accepted[candidate.index] {
			continue
		}
		answer := oneComponentGateAnswer{instance: candidate.index, inFlight: prior, reason: "the replica did not start this Instance"}
		answers = append(answers, answer)
		writeOneComponentStartGateLine(b, view.Tick, walk.component, walk.strategy, "", answer)
	}
	return answers
}

// The recorded step distinguishes a patch to an existing pod from a start that creates a pod.
func writeOneComponentStartGateLine(b *strings.Builder, tick int, component v1beta1.ComponentType, strategy workloadtypes.UpdateStrategyType, step string, answer oneComponentGateAnswer) {
	start, already := "surge-start", "surges-already-open"
	if strategy == workloadtypes.UpdateStrategyRecreatePod {
		start, already = "recreate-start", "pods-already-out"
	}
	if step == workloadtypes.UpdateStepDrain {
		start, already = "recreate-start", "pods-already-out"
	}
	if step == workloadtypes.UpdateStepInPlace {
		start, already = "in-place-start", "pods-already-out"
	}
	decision := "deny"
	if answer.allowed {
		decision = "allow"
	}
	operation := ""
	if step != "" {
		operation = " step=" + step
	}
	if answer.replacement != nil {
		operation += fmt.Sprintf(" replacement=%d", *answer.replacement)
	}
	fmt.Fprintf(b, "tick=%d gate %s %s instance=%d%s %s=%d %s reason=%q\n", tick, component, start, answer.instance, operation, already, answer.inFlight, decision, answer.reason)
}

// A staged update needs an admission for its own revision on the preceding tick.
func assertOneComponentStartsAdmitted(t *testing.T, walk oneComponentStartGateWalk, ticks []oneComponentStartTick) {
	t.Helper()
	for i := 1; i < len(ticks); i++ {
		prev, current := ticks[i-1], ticks[i]
		for index, row := range current.rows {
			before, existed := prev.rows[index]
			if !existed || before.running == "" || before.running == current.target || before.target == current.target {
				continue
			}
			if row.target != current.target && row.running != current.target {
				continue
			}
			admitted, reason := prev.admissionOf(index)
			if !admitted || prev.admittedTarget != current.target {
				t.Errorf("tick %d: %s started instance %d on %s without admission on tick %d: %s", current.tick, walk.component, index, current.target, prev.tick, reason)
			}
		}
	}
}

// A missing admission identifies the Instance that has to wait.
func (tick oneComponentStartTick) admissionOf(index int32) (bool, string) {
	for _, answer := range tick.answers {
		if answer.instance == index {
			return answer.allowed, answer.reason
		}
	}
	return false, "the replica did not start this Instance"
}

func TestGangCanStartBeforeTheServiceReadsItsNewRevision(t *testing.T) {
	const walk = `scenario: gang-start-after-projection
cells: ["run/NoRun/spec.revision[new]/before"]
initial:
  service:
    components:
      engine: {replicas: 2, workers: 3, image: example.com/runtime:v1, updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 1}}}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: example.com/runtime:v2}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 0, replacement: 2, runner: worker, ordinal: 1}
`
	s, err := replay.Parse([]byte(walk), vocabularyOf(t))
	if err != nil {
		t.Fatal(err)
	}
	row := controlRow(s.Scenario, workloadtypes.UpdateStrategySurgeThenDrain)
	_, record, ticks := observeOneComponentStartGateProbe(t, s, row)
	if ticks[1].target == ticks[2].target {
		t.Fatal("the replica must publish its new revision between ticks 2 and 3")
	}
	assertOneComponentStartsAdmitted(t, row, ticks)
	for _, gap := range rolloutspec.ServiceStartGaps(s, rolloutspec.EngineComponent, string(row.strategy), []byte(record)) {
		t.Error(gap)
	}
}
