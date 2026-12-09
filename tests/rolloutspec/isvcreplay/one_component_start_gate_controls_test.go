package isvcreplay_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// The same walk with the first start staged after the admission passes
// the check: the run opens on tick 3, the gate admits on that tick, and
// the start lands on tick 4.
const controlStartStagedLate = `scenario: control-start-staged-late
cells:
  - coordination/Idle/member.targetChanged[first]/before
intentional: >-
  control: the same roll with every start staged after the gate admits
  it, so the grade's start-admission check passes
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
    groups:
      - components: [engine]
        blueGreen: {}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 5s
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - clock.advance: 5s
  - tick: 4
    events:
      - clock.advance: 5s
      - member.surgePodCreated: {component: engine, index: 0}
  - tick: 5
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: engine, index: 0}
      - member.oldPodsGone: {component: engine, index: 0}
  - tick: 6
    events:
      - clock.advance: 5s
      - member.surgePodCreated: {component: engine, index: 1}
  - tick: 7
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: engine, index: 1}
      - member.oldPodsGone: {component: engine, index: 1}
  - tick: 8
    events:
      - clock.advance: 5s
      - member.converged: {component: engine}
`

// Both pods of gang 0 start on tick 3. OME has yet to admit its rebuild.
const controlGangStartStagedEarly = `scenario: control-gang-start-staged-early
cells:
  - coordination/Idle/member.targetChanged[first]/before
intentional: >-
  control: the pods of gang 0, leader and worker, start one pass before
  the gate admits the gang's Instance, so the grade's start-admission
  check fails naming tick 3 and Instance 0
initial:
  service:
    components:
      engine:
        replicas: 2
        workers: 1
        image: registry.example.com/runtime:v1
        updateStrategy: {type: InPlaceIfPossible, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}
    groups:
      - components: [engine]
        rollingUpdate: {maxUnavailable: 1}
  replicas:
    engine: {nodeName: node-a}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 5s
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - clock.advance: 5s
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
      - member.surgePodCreated: {component: engine, index: 0}
  - tick: 4
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: engine, index: 0}
      - member.oldPodsGone: {component: engine, index: 0}
  - tick: 5
    events:
      - clock.advance: 5s
      - member.capacityLost[oldRevision]: {component: engine, index: 1, gone: true}
      - member.surgePodCreated: {component: engine, index: 1}
  - tick: 6
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: engine, index: 1}
      - member.oldPodsGone: {component: engine, index: 1}
  - tick: 7
    events:
      - clock.advance: 5s
      - member.converged: {component: engine}
`

// The first engine has no starts ahead of it. The second follows one start on the same pass.
const controlTwoStartsShareOnePass = `scenario: control-two-starts-share-one-pass
cells:
  - coordination/Idle/member.targetChanged[first]/before
intentional: >-
  control: two Instances start on the same pass and the pass admits
  both, so the grade's start-admission check passes
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
    groups:
      - components: [engine]
        rollingUpdate: {maxSurge: 2}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 5s
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - clock.advance: 5s
  - tick: 4
    events:
      - clock.advance: 5s
      - member.surgePodCreated: {component: engine, index: 0}
      - member.surgePodCreated: {component: engine, index: 1}
  - tick: 5
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: engine, index: 0}
      - member.oldPodsGone: {component: engine, index: 0}
      - member.readyOnTarget: {component: engine, index: 1}
      - member.oldPodsGone: {component: engine, index: 1}
  - tick: 6
    events:
      - clock.advance: 5s
      - member.converged: {component: engine}
`

// controlRow is the probe row a control replays with: the walk's name
// and the strategy the walk rolls under.
func controlRow(name string, strategy workloadtypes.UpdateStrategyType) oneComponentStartGateWalk {
	return oneComponentStartGateWalk{name: name, component: v1beta1.EngineComponent, strategy: strategy, budget: intstr.FromInt32(1)}
}

// The start check reads the order and tick of each start from the walk and its gate record alone.
func TestSingleComponentWalkChecksItsOwnStarts(t *testing.T) {
	for _, tc := range []struct {
		name, walk, want string
		strategy         workloadtypes.UpdateStrategyType
	}{
		{"early gang", controlGangStartStagedEarly, "instance 0 at tick 3", workloadtypes.UpdateStrategyInPlaceIfPossible},
		{"second engine first", controlTwoStartsShareOnePass, "instance 1 at tick 4", workloadtypes.UpdateStrategySurgeThenDrain},
		{"after admission", controlStartStagedLate, "", workloadtypes.UpdateStrategySurgeThenDrain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := replay.Parse([]byte(tc.walk), vocabularyOf(t))
			if err != nil {
				t.Fatal(err)
			}
			row := controlRow(s.Scenario, tc.strategy)
			if tc.name == "second engine first" {
				row.budget = intstr.FromInt32(2)
				events := s.Timeline[3].Events
				events[1], events[2] = events[2], events[1]
			}
			_, record, _ := observeOneComponentStartGateProbe(t, s, row)
			gaps := rolloutspec.ServiceStartGaps(s, rolloutspec.EngineComponent, string(tc.strategy), []byte(record))
			if len(gaps) == 0 && tc.want != "" || len(gaps) > 0 && (tc.want == "" || !strings.Contains(gaps[0], tc.want)) {
				t.Fatalf("start check reported %v, wanted %q", gaps, tc.want)
			}
		})
	}
}

func TestGangStartsOneRebuildAfterAdmission(t *testing.T) {
	scenario, err := replay.Parse([]byte(controlGangStartStagedEarly), vocabularyOf(t))
	if err != nil {
		t.Fatal(err)
	}
	// Leave one service pass between the push and the first rebuilt gang.
	scenario.Timeline = scenario.Timeline[:3]
	scenario.Timeline[2].Events = scenario.Timeline[2].Events[:1]
	row := controlRow(scenario.Scenario, workloadtypes.UpdateStrategyInPlaceIfPossible)
	_, record, ticks := observeOneComponentStartGateProbe(t, scenario, row)
	first, _ := ticks[2].admissionOf(0)
	second, _ := ticks[2].admissionOf(1)
	if !first || second || !strings.Contains(record, "tick=3 gate engine recreate-start instance=0 step=Drain pods-already-out=0 allow") {
		t.Fatalf("after the push, the replica must drain just the first of its two gangs:\n%s", record)
	}
}

func TestGangDropsItsOldPodsBeforeReplacement(t *testing.T) {
	for _, tc := range []struct {
		name string
		drop bool
	}{{"old pods remain", false}, {"old pods removed", true}} {
		t.Run(tc.name, func(t *testing.T) {
			scenario, err := replay.Parse([]byte(controlGangStartStagedEarly), vocabularyOf(t))
			if err != nil {
				t.Fatal(err)
			}
			first := scenario.Timeline[2].Events
			scenario.Timeline = scenario.Timeline[:4]
			scenario.Timeline[2].Events = first[:1]
			scenario.Timeline[3].Events = first
			if !tc.drop {
				scenario.Timeline[3].Events = append(first[:1:1], first[2])
			}
			opts := replay.Options{Observer: func(replay.TickView) {}, UpdatePreview: &replay.UpdatePreviewOptions{Component: v1beta1.EngineComponent}}
			_, err = replay.Run(context.Background(), scenario, opts)
			if tc.drop && err != nil {
				t.Fatal(err)
			}
			if !tc.drop && (err == nil || !strings.Contains(err.Error(), "must release its old pods")) {
				t.Fatalf("the first gang still has both old pods when its replacement starts: %v", err)
			}
		})
	}
}

// Each gang must release its own pods before its replacement can start during a pause.
func TestSurgeObserverKeepsGangDrainDecisions(t *testing.T) {
	scenario, err := replay.Parse([]byte(controlGangStartStagedEarly), vocabularyOf(t))
	if err != nil {
		t.Fatal(err)
	}
	budget := intstr.FromInt32(2)
	service := &scenario.Initial.Service
	service.Components["engine"].UpdateStrategy.RollingUpdate.MaxUnavailable = &budget
	service.Groups[0].RollingUpdate.MaxUnavailable = &budget

	scenario.Timeline = scenario.Timeline[:4]
	events := scenario.Timeline[2].Events
	advance, removeFirst, rebuildFirst := events[0], events[1], events[2]
	scenario.Timeline[2].Events = []replay.TimelineEvent{advance}
	rebuildSecond := rebuildFirst
	second, replacement := int32(1), int32(2)
	rebuildSecond.Args.Index, rebuildSecond.Args.Replacement = &second, &replacement
	scenario.Timeline[3].Events = []replay.TimelineEvent{advance, removeFirst, {ID: "spec.pause"}, rebuildFirst, rebuildSecond}

	observe := func(view replay.TickView) {
		if view.Tick == 3 {
			starts := view.UpdatePreview.Starts
			if len(starts) != 2 || starts[0].Step != workloadtypes.UpdateStepDrain || starts[1].Step != workloadtypes.UpdateStepDrain {
				t.Fatalf("the replica must drain both gangs on tick 3, got %+v", starts)
			}
		}
	}
	var calls int
	options := replay.Options{
		Observer:      observe,
		UpdatePreview: &replay.UpdatePreviewOptions{Component: v1beta1.EngineComponent},
		BeforeSurge: func(replay.TickView, replay.TimelineEvent) error {
			calls++
			return nil
		},
	}
	_, err = replay.Run(t.Context(), scenario, options)
	if err == nil || !strings.Contains(err.Error(), "engine instance 1 must release its old pods") {
		t.Fatalf("gang 1 still has its leader and worker, got %v", err)
	}
	if calls != 1 {
		t.Errorf("the surge observer saw %d starts, want only gang 0", calls)
	}
}

const replacementGangWalk = `scenario: gang-pods-start-in-turn
cells: ["run/NoRun/spec.revision[new]/before"]
initial:
  service:
    components:
      engine: {replicas: 2, workers: 3, image: registry.example.com/runtime:v1, restartPolicy: None, updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 1}}}
  config: {requeue: 5s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
  - tick: 4
    events:
      - member.surgePodCreated: {component: engine, index: 0, replacement: 2, runner: worker, ordinal: 1}
  - tick: 5
    events: [{member.readyOnTarget: {component: engine, index: 2, runner: worker, ordinal: 1, containersOnly: true}}]
  - tick: 6
    events:
      - member.surgePodCreated: {component: engine, index: 2}
      - member.readyOnTarget: {component: engine, index: 2}
      - member.oldPodsGone: {component: engine, index: 0}
`

func TestGangUpdateKeepsTheAssignedIndex(t *testing.T) {
	for _, tc := range []struct {
		name  string
		wrong bool
	}{{"each pod joins the same gang", false}, {"another gang index", true}} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := replay.Parse([]byte(replacementGangWalk), vocabularyOf(t))
			if err != nil {
				t.Fatal(err)
			}
			if tc.wrong {
				s.Timeline = s.Timeline[:4]
				event := &s.Timeline[3].Events[0].Args
				event.Runner, event.Ordinal = nil, nil
				other := int32(9)
				event.Replacement = &other
			}
			row := controlRow(s.Scenario, workloadtypes.UpdateStrategySurgeThenDrain)
			_, record, ticks := observeOneComponentStartGateProbe(t, s, row)
			assertOneComponentStartsAdmitted(t, row, ticks)
			if !strings.Contains(record, "step=Surge replacement=2") {
				t.Fatal("the replica should reserve index 2 for the first replacement")
			}
			gaps := rolloutspec.ServiceStartGaps(s, rolloutspec.EngineComponent, string(row.strategy), []byte(record))
			if tc.wrong {
				if len(gaps) != 1 || !strings.Contains(gaps[0], "instance 0 at tick 4") {
					t.Fatalf("expected one rejected start for gang 0, got %v", gaps)
				}
			} else if len(gaps) != 0 {
				t.Fatal(gaps)
			}
		})
	}
}

func TestDrainCreatesPodsAtTheSourceIndex(t *testing.T) {
	s, err := replay.Parse([]byte(controlGangStartStagedEarly), vocabularyOf(t))
	if err != nil {
		t.Fatal(err)
	}
	first := s.Timeline[2].Events
	s.Timeline = s.Timeline[:4]
	s.Timeline[2].Events = first[:1]
	s.Timeline[3].Events = first
	other := int32(2)
	first[2].Args.Replacement = &other
	row := controlRow(s.Scenario, workloadtypes.UpdateStrategyInPlaceIfPossible)
	_, record, _ := observeOneComponentStartGateProbe(t, s, row)
	gaps := rolloutspec.ServiceStartGaps(s, rolloutspec.EngineComponent, string(row.strategy), []byte(record))
	if len(gaps) != 1 || !strings.Contains(gaps[0], "instance 0 at tick 4") {
		t.Fatalf("a drain of gang 0 cannot create gang 2, got %v", gaps)
	}
}

// A rollback can delete a pod and create another under the same name within one service pass.
func TestStartAdmissionKeepsThePodUIDOnRollback(t *testing.T) {
	const name = "four-engines-rolling-in-place-one-rolled-back-at-the-last-instance"
	s := scenarioNamed(t, name).scenario
	views := operationViews(t, s)
	podAt := func(tick int) *corev1.Pod {
		t.Helper()
		pods := query.BucketPodsByInstanceIdx(views[tick-1].Pods[v1beta1.EngineComponent])[0]
		if len(pods) != 1 {
			t.Fatalf("tick %d has %d pods for engine 0", tick, len(pods))
		}
		return pods[0]
	}
	before, after := podAt(14), podAt(15)
	if before.Name != after.Name || before.UID == "" || after.UID == "" || before.UID == after.UID || query.RevisionFromPod(before) == query.RevisionFromPod(after) {
		t.Fatalf("expected one name and two UIDs across the rollback, got %s/%s and %s/%s", before.Name, before.UID, after.Name, after.UID)
	}
	record, err := os.ReadFile(filepath.Join("golden", name+".gates"))
	if err != nil {
		t.Fatal(err)
	}
	record = append(record, []byte("tick=14 gate engine in-place-start instance=0 pods-already-out=0 allow reason=\"\"\n")...)
	gaps := rolloutspec.ServiceStartGaps(s, rolloutspec.EngineComponent, string(workloadtypes.UpdateStrategyInPlaceIfPossible), record)
	if !slices.ContainsFunc(gaps, func(gap string) bool { return strings.Contains(gap, "engine instance 0 at tick 15 ") }) {
		t.Errorf("tick 15 replaced %s with %s under the name %s. A patch permit let it create a pod", before.UID, after.UID, after.Name)
	}
}

func TestServicePatchUsesTheReplicaDecision(t *testing.T) {
	const walk = `scenario: patch-one-pod
cells: ["run/NoRun/spec.revision[new]/before"]
initial:
  service:
    components:
      engine: {replicas: 1, image: example.com/runtime:v1, updateStrategy: {type: InPlaceIfPossible, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}}
timeline:
  - tick: 1
  - tick: 2
    events: [{spec.templateAnnotations: {annotations: {engine: {release: two}}}}]
  - tick: 3
  - tick: 4
    events: [{ir.converged: {component: engine}}]
`
	scenario, err := replay.Parse([]byte(walk), vocabularyOf(t))
	if err != nil {
		t.Fatal(err)
	}
	row := controlRow(scenario.Scenario, workloadtypes.UpdateStrategyInPlaceIfPossible)
	_, record, _ := observeOneComponentStartGateProbe(t, scenario, row)
	const permit = "tick=3 gate engine in-place-start instance=0 step=InPlace pods-already-out=0 allow"
	if !strings.Contains(record, permit) {
		t.Fatalf("tick 3 must admit a patch to engine 0: %s", record)
	}
	check := func(record string) []string {
		return rolloutspec.ServiceStartGaps(scenario, rolloutspec.EngineComponent, string(row.strategy), []byte(record))
	}
	if gaps := check(record); len(gaps) != 0 {
		t.Fatalf("the replica granted the patch: %v", gaps)
	}
	if gaps := check(strings.Replace(record, permit, strings.Replace(permit, " allow", " deny", 1), 1)); len(gaps) != 1 {
		t.Fatalf("tick 4 changed a pod after a denial: %v", gaps)
	}
}
