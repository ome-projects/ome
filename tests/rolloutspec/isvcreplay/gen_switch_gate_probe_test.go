package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// genSwitchGateWalk is one annotation-push service walk of the gen-switch
// batch: the scenario and the engine strategy it rolls under before any
// staged edit. The crash-after-load walks roll under a one-member rolling
// group; the recreate-to-surge walks roll ungrouped.
type genSwitchGateWalk struct {
	name                string
	strategy            workloadtypes.UpdateStrategyType
	withoutReplicaStart []genSwitchPodStart
}

type genSwitchPodStart struct {
	tick  int
	index int
}

// Each walk records the group answers and the starts the replica controller selects.
var genSwitchGateWalks = []genSwitchGateWalk{
	{"four-engines-rolling-highest-engine-crash-after-load-in-place-to-surge-as-the-first-new-pod-is-ready-annotation-push", workloadtypes.UpdateStrategyInPlaceIfPossible, []genSwitchPodStart{{5, 3}}},
	{"four-engines-rolling-highest-engine-broken-in-repair-in-place-to-surge-as-the-first-new-pod-starts-annotation-push", workloadtypes.UpdateStrategyInPlaceIfPossible, []genSwitchPodStart{{5, 3}}},
	{"four-engines-rolling-highest-engine-broken-in-repair-in-place-to-surge-as-the-first-new-pod-is-ready-annotation-push", workloadtypes.UpdateStrategyInPlaceIfPossible, []genSwitchPodStart{{5, 3}}},
	{"four-engines-recreate-to-surge-at-the-first-new-pod-held-by-a-runner-that-exits-after-ready-then-fixed-annotation-push", workloadtypes.UpdateStrategyRecreatePod, nil},
	{"two-engine-gangs-recreate-to-surge-at-first-new-pod-held-by-a-runner-that-exits-after-ready-then-fixed-annotation-push", workloadtypes.UpdateStrategyRecreatePod, []genSwitchPodStart{{11, 0}, {14, 1}}},
	{"two-engine-gangs-recreate-to-surge-at-first-new-pod-after-a-runner-that-exits-once-after-ready-annotation-push", workloadtypes.UpdateStrategyRecreatePod, []genSwitchPodStart{{7, 1}}},
}

// genSwitchGateShape is the engine side alone stepping one Instance at a
// time: surge 1 and unavailable 1, the budgets every walk declares, under
// no operator group rule.
func genSwitchGateShape(strategy workloadtypes.UpdateStrategyType) mixedShape {
	return mixedShape{
		strategies:  map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{v1beta1.EngineComponent: strategy},
		steps:       map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1},
		unavailable: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1},
		defaults:    coordination.GroupDefaults{},
	}
}

// genSwitchGateAnswer is one recorded answer of the production update gate.
type genSwitchGateAnswer struct {
	tick     int
	index    int32
	start    string
	inFlight int32
	allowed  bool
	gate     v1beta1.RolloutHoldGate
	reason   string
}

// Each service walk compares the group's answers with the replica's recorded writes.
func TestGenSwitchGateProbe(t *testing.T) {
	for _, walk := range genSwitchGateWalks {
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			checkGenSwitchGateWalk(t, walk, scenarioNamed(t, walk.name))
		})
	}
}

func checkGenSwitchGateWalk(t *testing.T, walk genSwitchGateWalk, tc loaded) {
	t.Helper()
	var group, replica strings.Builder
	var answers []genSwitchGateAnswer
	const engine = v1beta1.EngineComponent
	row := oneComponentStartGateWalk{component: engine, strategy: walk.strategy}
	observe := func(view replay.TickView) {
		answers = append(answers, askGenSwitchStarts(t, &group, view)...)
		record, _ := describeOneComponentStartTick(t, view, row)
		replica.WriteString(record)
	}
	trace, err := replay.Run(t.Context(), tc.scenario, replay.Options{
		Observer:      observe,
		UpdatePreview: &replay.UpdatePreviewOptions{Component: engine},
	})
	if err != nil {
		t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
	}
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatal(err)
	}
	if trace != string(want) {
		t.Fatalf("the probe changed the trace of %s", walk.name)
	}
	assertGenSwitchStartsAdmitted(t, tc, walk, answers)
	checkGenSwitchStartGaps(t, walk, tc, &replica)
	if !t.Failed() {
		holdGateRecord(t, filepath.Join("golden", walk.name+".group-gates"), walk.name, group.String())
		holdGateRecord(t, filepath.Join("golden", walk.name+".gates"), walk.name, replica.String())
	}
}

// These service steps stage a pod that the replica did not request. The walk's row lists those starts, and the gate record names each one.
func checkGenSwitchStartGaps(t *testing.T, walk genSwitchGateWalk, tc loaded, replica *strings.Builder) {
	t.Helper()
	gaps := genSwitchFreshStartGaps(tc.scenario, string(walk.strategy), []byte(replica.String()))
	var want []string
	for _, step := range walk.withoutReplicaStart {
		want = append(want, fmt.Sprintf("%s starts engine instance %d at tick %d without a surge-start admission on tick %d after 0 starts",
			walk.name, step.index, step.tick, step.tick-1))
	}
	if !slices.Equal(gaps, want) {
		t.Errorf("starts without a replica decision:\n%v\nwant:\n%v", gaps, want)
	}
	for _, gap := range gaps {
		fmt.Fprintf(replica, "# %s\n", gap)
	}
}

// A group answers separately for each candidate and strategy before another start spends its budget.
func askGenSwitchStarts(t *testing.T, b *strings.Builder, view replay.TickView) []genSwitchGateAnswer {
	t.Helper()
	var answers []genSwitchGateAnswer
	ir := view.Replicas[v1beta1.EngineComponent]
	if ir == nil {
		return nil
	}
	_, candidates := freshStartCandidates(view, v1beta1.EngineComponent, ir)
	target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
	for _, cand := range candidates {
		for _, mechanism := range []workloadtypes.UpdateStrategyType{workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.UpdateStrategyRecreatePod} {
			shape := genSwitchGateShape(mechanism)
			reads := mixedReader(t, view, shape)
			charged := workloadtypes.InFlightStarts{}
			start, already := "surge-start", "surges-already-open"
			if mechanism == workloadtypes.UpdateStrategyRecreatePod {
				start, already = "recreate-start", "pods-already-out"
			}
			allowed, gate, reason := coordination.EvaluateUpdateGateForPass(context.Background(), reads, view.Service,
				v1beta1.EngineComponent, cand.running, target, nil, shape.defaults, mechanism, charged, nil)
			answer := "allow"
			if !allowed {
				answer = "deny gate=" + string(gate)
			}
			fmt.Fprintf(b, "tick=%d gate %s %s instance=%d %s=%d %s reason=%q\n",
				view.Tick, v1beta1.EngineComponent, start, cand.index, already, 0, answer, reason)
			answers = append(answers, genSwitchGateAnswer{tick: view.Tick, index: cand.index, start: start, allowed: allowed, gate: gate, reason: reason})
		}
	}
	return answers
}

// stagedGenSwitchStart is one surge the walk stages: the tick, the
// Instance, and the kind of start the gate must admit for it.
type stagedGenSwitchStart struct {
	tick  int
	index int32
	kind  string
}

// stagedGenSwitchStarts reads the walk's staged starts off its timeline:
// every surge of the engine, with the strategy the walk carries there. A
// surge staged under RecreatePod reads as a recreate start, every other
// as a surge start, the way rolloutspec.ServiceStartGaps reads them.
func stagedGenSwitchStarts(scenario *replay.Scenario, initial workloadtypes.UpdateStrategyType) []stagedGenSwitchStart {
	var starts []stagedGenSwitchStart
	strategy := initial
	for _, tick := range scenario.Timeline {
		for _, ev := range tick.Events {
			if ev.ID == "spec.strategy" && ev.Args.Component == string(v1beta1.EngineComponent) && ev.Args.Strategy != "" {
				strategy = workloadtypes.UpdateStrategyType(ev.Args.Strategy)
			}
			if ev.ID != "member.surgePodCreated" && ev.ID != "member.recreateStarted" {
				continue
			}
			if ev.Args.Component != string(v1beta1.EngineComponent) || ev.Args.Index == nil {
				continue
			}
			kind := "surge-start"
			if ev.ID == "member.recreateStarted" || strings.HasPrefix(string(strategy), "RecreatePod") {
				kind = "recreate-start"
			}
			starts = append(starts, stagedGenSwitchStart{tick: tick.Tick, index: *ev.Args.Index, kind: kind})
		}
	}
	return starts
}

// Each scripted start must satisfy the group constraint on the preceding pass.
func assertGenSwitchStartsAdmitted(t *testing.T, tc loaded, walk genSwitchGateWalk, answers []genSwitchGateAnswer) {
	t.Helper()
	starts := stagedGenSwitchStarts(tc.scenario, walk.strategy)
	if len(starts) == 0 {
		t.Fatalf("%s stages no engine start", walk.name)
	}
	admitted := map[stagedGenSwitchStart]bool{}
	for _, a := range answers {
		if a.allowed && a.inFlight == 0 {
			admitted[stagedGenSwitchStart{tick: a.tick + 1, index: a.index, kind: a.start}] = true
		}
	}
	for _, s := range starts {
		if !admitted[s] {
			t.Errorf("tick %d: the walk starts engine instance %d while the gate holds a %s for it on tick %d", s.tick, s.index, s.kind, s.tick-1)
		}
	}
}

// The exit setting belongs to the pushed runner. Version 3 clears it from every pod.
func TestGenSwitchRunnerInputs(t *testing.T) {
	for _, name := range []string{"four-engines-recreate-to-surge-at-the-first-new-pod-held-by-a-runner-that-exits-after-ready-then-fixed-annotation-push", "two-engine-gangs-recreate-to-surge-at-first-new-pod-held-by-a-runner-that-exits-after-ready-then-fixed-annotation-push"} {
		t.Run(name, func(t *testing.T) {
			observed := map[string]bool{}
			observeWalk(t, name, func(view replay.TickView) {
				for _, p := range view.Pods[v1beta1.EngineComponent] {
					revision := p.Annotations["perm.test/rev"]
					if revision != "v2" && revision != "v3" {
						continue
					}
					observed[revision] = true
					checkGenSwitchRunnerSetting(t, p, revision, view.Tick)
				}
			})
			if !observed["v2"] || !observed["v3"] {
				t.Errorf("saw pods on revisions %v, want v2 and v3", observed)
			}
		})
	}
}

func checkGenSwitchRunnerSetting(t *testing.T, p *corev1.Pod, revision string, tick int) {
	t.Helper()
	if len(p.Spec.Containers) == 0 {
		t.Fatalf("pod %s has no runner", p.Name)
	}
	want := revision == "v2" && p.Labels[query.LabelRunner] != "worker"
	for _, env := range p.Spec.Containers[0].Env {
		if env.Name != "TEST_EXIT_AFTER" {
			continue
		}
		if !want || env.Value != "20" {
			t.Errorf("tick %d: pod %s on %s has an unexpected exit setting %q", tick, p.Name, revision, env.Value)
		}
		return
	}
	if want {
		t.Errorf("tick %d: pod %s on %s has no exit setting", tick, p.Name, revision)
	}
}

func TestGenSwitchRebuildUsesItsSourceIndex(t *testing.T) {
	const name = "two-engine-gangs-recreate-to-surge-at-first-new-pod-after-a-runner-that-exits-once-after-ready-annotation-push"
	tc := scenarioNamed(t, name)
	record, err := os.ReadFile(filepath.Join("golden", name+".gates"))
	if err != nil {
		t.Fatal(err)
	}

	// The first new pod rebuilds gang 0. Its drain cannot also start a gang at index 2.
	s := *tc.scenario
	s.Timeline = slices.Clone(s.Timeline[:4])
	last := &s.Timeline[len(s.Timeline)-1]
	last.Events = slices.Clone(last.Events)
	gaps := func() []string {
		return rolloutspec.ServiceStartGaps(&s, rolloutspec.EngineComponent, string(workloadtypes.UpdateStrategyRecreatePod), record)
	}
	if got := gaps(); len(got) != 0 {
		t.Fatalf("rebuilding gang 0 at its own index must be allowed: %v", got)
	}
	for i := range last.Events {
		event := &last.Events[i]
		if event.ID == "member.surgePodCreated" {
			other := int32(2)
			event.Args.Replacement = &other
		}
	}
	if got := gaps(); len(got) != 1 || !strings.Contains(got[0], "instance 0 at tick 4") {
		t.Fatalf("rebuilding gang 0 cannot admit a separate gang at index 2, got %v", got)
	}
}

// Each pod-creation tick in these walks starts a new instance or gang.
// A second version at the same index needs its own preceding decision.
func genSwitchFreshStartGaps(scenario *replay.Scenario, initial string, record []byte) []string {
	one := *scenario
	var lastEdit replay.Tick
	var gaps []string
	for _, tick := range scenario.Timeline {
		one.Timeline = []replay.Tick{lastEdit, tick}
		creates := false
		for _, ev := range tick.Events {
			if ev.Args.Component != string(v1beta1.EngineComponent) {
				continue
			}
			switch ev.ID {
			case "spec.strategy":
				lastEdit = replay.Tick{Tick: tick.Tick, Events: []replay.TimelineEvent{ev}}
			case "member.surgePodCreated", "member.recreateStarted":
				creates = true
			}
		}
		if creates {
			gaps = append(gaps, rolloutspec.ServiceStartGaps(&one, rolloutspec.EngineComponent, initial, record)...)
		}
	}
	return gaps
}

func TestGenSwitchNewVersionNeedsItsOwnStart(t *testing.T) {
	const name = "four-engines-recreate-to-surge-at-the-first-new-pod-held-by-a-runner-that-exits-after-ready-then-fixed-annotation-push"
	tc := scenarioNamed(t, name)
	data, err := os.ReadFile(filepath.Join("golden", name+".gates"))
	if err != nil {
		t.Fatal(err)
	}
	const grant = `tick=13 gate engine surge-start instance=1 step=Surge surges-already-open=0 allow reason=""`
	without := strings.Replace(string(data), grant+"\n", "", 1)
	if without == string(data) {
		t.Fatal("the controller did not select engine 1 on pass 13")
	}
	gaps := genSwitchFreshStartGaps(tc.scenario, string(workloadtypes.UpdateStrategyRecreatePod), []byte(without))
	if len(gaps) != 1 || !strings.Contains(gaps[0], "instance 1 at tick 14") {
		t.Fatalf("version 3 of engine 1 needs its own approval at pass 13, got %v", gaps)
	}
}
