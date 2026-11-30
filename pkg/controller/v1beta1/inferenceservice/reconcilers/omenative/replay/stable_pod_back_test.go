package replay

import (
	"context"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// stablePodBackWalk is three engines that serve version 1 with nothing
// rolling. Each test adds its own ticks.
const stablePodBackWalk = `scenario: stable-pod-back
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 3, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
`

// brokenEnginePod is the pod of engine Instance 1, the one the tests break.
const brokenEnginePod = "svc-a-engine-1-default-0"

// runStablePodBack plays the walk with the given ticks after its first one.
// It returns the view of every tick and the trace.
func runStablePodBack(t *testing.T, walk, ticks string) ([]TickView, string) {
	t.Helper()
	s, err := Parse([]byte(walk+ticks), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var views []TickView
	trace, err := Run(context.Background(), s, Options{Observer: func(view TickView) { views = append(views, view) }})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	return views, trace
}

// engineRow is the row the engine replica publishes for one Instance.
func engineRow(t *testing.T, view TickView, index int32) v1beta1.OMENativeInstanceStatus {
	t.Helper()
	ir := view.Replicas[v1beta1.EngineComponent]
	if ir == nil {
		t.Fatal("the view holds no engine replica")
	}
	for _, row := range ir.Status.InstanceStatuses {
		if row.Index == index {
			return row
		}
	}
	t.Fatalf("the engine replica publishes no row %d", index)
	return v1beta1.OMENativeInstanceStatus{}
}

// A broken pod leaves its Instance Restarting with no Ready pod. The event
// stands the Instance Ready again on version 1 under the same pod name, and
// the row's Ready time moves to the event. The pod is a new object with no
// restart recorded, and the row records no last failure.
func TestAStablePodComesBackOnTheCurrentRevision(t *testing.T) {
	views, trace := runStablePodBack(t, stablePodBackWalk, `  - tick: 2
    events:
      - pod.stableGone: {component: engine, index: 1}
  - tick: 3
    events:
      - clock.advance: 30s
      - pod.stableBack: {component: engine, index: 1}
`)
	out, back := views[1], views[2]
	if pod := enginePods(out)[brokenEnginePod]; pod == nil || isReady(pod) {
		t.Fatalf("the broken pod must stand unready at tick 2; it reads %+v", pod)
	}
	broken := engineRow(t, out, 1)
	if broken.Phase != v1beta1.OMENativeInstanceRestarting || broken.AvailablePodCount != 0 {
		t.Errorf("row 1 reads phase %s with %d Ready pods while its pod is out, want Restarting with none", broken.Phase, broken.AvailablePodCount)
	}

	pods := enginePods(back)
	if len(pods) != 3 || pods[brokenEnginePod] == nil || !isReady(pods[brokenEnginePod]) {
		t.Fatalf("engine pods after the event = %v, want three with %s Ready", podNames(pods), brokenEnginePod)
	}
	if got, want := pods[brokenEnginePod].Labels[query.LabelRevisionHash], pods["svc-a-engine-0-default-0"].Labels[query.LabelRevisionHash]; got == "" || got != want {
		t.Errorf("the pod that is back runs revision %q and its neighbour runs %q", got, want)
	}
	old, built := enginePods(out)[brokenEnginePod], pods[brokenEnginePod]
	if built.UID == old.UID || !built.CreationTimestamp.After(old.CreationTimestamp.Time) {
		t.Errorf("the pod that is back has UID %s and was created at %v; the broken pod had UID %s and was created at %v: the repair builds a new pod", built.UID, built.CreationTimestamp, old.UID, old.CreationTimestamp)
	}
	if runners := built.Status.ContainerStatuses; len(runners) != 1 || runners[0].RestartCount != 0 || runners[0].LastTerminationState.Terminated != nil || runners[0].State.Running == nil {
		t.Errorf("the runner of the new pod reads %+v, want a first run with no restart and no exit recorded", runners)
	}
	row, neighbour := engineRow(t, back, 1), engineRow(t, back, 0)
	if row.Phase != v1beta1.OMENativeInstanceReady || row.PodCount != 1 || row.AvailablePodCount != 1 || row.ServingPodCount != 1 || row.Operation != nil {
		t.Errorf("row 1 reads phase %s, %d pods, %d Ready, %d serving and operation %v; want Ready on one serving pod with no attempt open", row.Phase, row.PodCount, row.AvailablePodCount, row.ServingPodCount, row.Operation)
	}
	if row.RunningRevision == "" || row.RunningRevision != neighbour.RunningRevision || row.TargetRevision != "" {
		t.Errorf("row 1 runs %q toward %q and row 0 runs %q; the repair changes no revision", row.RunningRevision, row.TargetRevision, neighbour.RunningRevision)
	}
	if row.ReadySince == nil || (broken.ReadySince != nil && !row.ReadySince.After(broken.ReadySince.Time)) {
		t.Errorf("row 1 reads Ready since %v after the event and %v before it; the Ready time is the event's", row.ReadySince, broken.ReadySince)
	}
	if row.LastFailure != nil {
		t.Errorf("row 1 records the last failure %+v; the event writes none", row.LastFailure)
	}
	if lines := linesWith(trace, "tick=3", "apply pod.stableBack component=engine index=1 revision=registry.example.com/runtime:v1"); len(lines) != 1 {
		t.Errorf("the event is not traced as applied once: %v\n%s", lines, trace)
	}
}

// A pod that the repair deleted leaves its Instance with no pod. The event
// builds the pod again under its name.
func TestAStablePodComesBackAfterItWasDeleted(t *testing.T) {
	views, _ := runStablePodBack(t, stablePodBackWalk, `  - tick: 2
    events:
      - pod.stableGone: {component: engine, index: 1, gone: true}
  - tick: 3
    events:
      - pod.stableBack: {component: engine, index: 1}
`)
	if pods := enginePods(views[1]); len(pods) != 2 || pods[brokenEnginePod] != nil {
		t.Fatalf("engine pods after the delete = %v, want two without %s", podNames(pods), brokenEnginePod)
	}
	pods := enginePods(views[2])
	if len(pods) != 3 || pods[brokenEnginePod] == nil || !isReady(pods[brokenEnginePod]) {
		t.Fatalf("engine pods after the event = %v, want three with %s Ready", podNames(pods), brokenEnginePod)
	}
	if row := engineRow(t, views[2], 1); row.Phase != v1beta1.OMENativeInstanceReady || row.AvailablePodCount != 1 {
		t.Errorf("row 1 reads phase %s with %d Ready pods, want Ready with one", row.Phase, row.AvailablePodCount)
	}
}

// stableSideWalk is four engines under a canary of two steps. The first step
// runs Instance 3 on version 2 behind a pause of 20 seconds and keeps
// Instances 0 to 2 on version 1. The pod of Instance 0 breaks at tick 5.
// Tick 6 is the test's own.
const stableSideWalk = `scenario: stable-side-whole-again
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 4, image: registry.example.com/runtime:v1}
    groups:
      - components: [engine]
        canary:
          steps:
            - {capacity: "25%", traffic: 25, pause: {duration: 20s}}
            - {capacity: "100%", traffic: 100}
  config: {requeue: 10s, parkedRequeue: 1m, defaultReadyTimeout: 10m}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - ctrl.resync
  - tick: 4
    events:
      - capacity.reached: {component: engine}
  - tick: 5
    events:
      - pod.stableGone: {component: engine, index: 0}
  - tick: 6
    events:
      - clock.advance: 10s
`

// stableSideShort is the mark the canary record carries while version 1
// serves on fewer Instances than the step keeps there.
const stableSideShort = "stableSideShortSince="

// The canary reads version 1 short while the pod of Instance 0 is out, and
// says so once. After the event it reads version 1 whole again: all four
// engines are Ready and the record drops the mark. Without the event the
// mark stands.
func TestACanaryReadsItsVersionOneSideWholeAfterThePodIsBack(t *testing.T) {
	_, trace := runStablePodBack(t, stableSideWalk, "      - pod.stableBack: {component: engine, index: 0}\n")
	if lines := linesWith(trace, "tick=5", "dispatch unit=engine"); len(lines) != 1 || !strings.Contains(lines[0], stableSideShort) {
		t.Fatalf("the canary must read version 1 short on the tick the pod breaks: %v\n%s", lines, trace)
	}
	if warned := strings.Count(trace, "CanaryStableSideShort"); warned != 1 {
		t.Errorf("the walk warns CanaryStableSideShort %d times, want once\n%s", warned, trace)
	}
	if lines := linesWith(trace, "tick=6", "publish component=engine"); len(lines) != 1 || !strings.Contains(lines[0], " ready=4 ") {
		t.Errorf("the engine must publish four Ready Instances after the event: %v", lines)
	}
	if lines := linesWith(trace, "tick=6", "dispatch unit=engine"); len(lines) != 1 || strings.Contains(lines[0], stableSideShort) {
		t.Errorf("the canary must read version 1 whole after the event: %v", lines)
	}

	_, trace = runStablePodBack(t, stableSideWalk, "      - ctrl.resync\n")
	if lines := linesWith(trace, "tick=6", "dispatch unit=engine"); len(lines) != 1 || !strings.Contains(lines[0], stableSideShort) {
		t.Errorf("with the pod still out the canary must keep reading version 1 short: %v", lines)
	}
}

// The event loads under a vocabulary that does not declare it, as the other
// events of the harness do. The parser refuses one it cannot stage: a
// variant, no Component, no Instance, and an argument the event does not
// read.
func TestParseRefusesAStablePodBackItCannotStage(t *testing.T) {
	const event = "      - pod.stableBack: {component: engine, index: 0}\n"
	if _, err := Parse([]byte(scenarioHead+"  - tick: 1\n    events:\n"+event), testVocabulary()); err != nil {
		t.Errorf("%q does not load under a vocabulary that declares no such event: %v", strings.TrimSpace(event), err)
	}
	if !Stageable(StablePodBack) {
		t.Error("the driver lists no applier for the event")
	}
	cases := map[string]string{
		"a variant":           "      - pod.stableBack[some]: {component: engine, index: 0}\n",
		"no component":        "      - pod.stableBack: {index: 0}\n",
		"no index":            "      - pod.stableBack: {component: engine}\n",
		"a bare key":          "      - pod.stableBack\n",
		"the gone argument":   "      - pod.stableBack: {component: engine, index: 0, gone: true}\n",
		"an image to roll to": "      - pod.stableBack: {component: engine, index: 0, image: registry.example.com/runtime:v2}\n",
	}
	for name, refused := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(scenarioHead+"  - tick: 1\n    events:\n"+refused), testVocabulary()); err == nil {
				t.Fatalf("parsed %q", refused)
			}
		})
	}
}

// The driver refuses the event where no repair ended: on an Instance whose
// pod serves, on one the service does not have, on one a surge holds, and on
// one that runs version 2 while the current version is still version 1.
func TestAStablePodBackWithNoRepairToEndIsRefused(t *testing.T) {
	const push = "      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}\n"
	cases := map[string]struct{ events, want string }{
		"a pod that serves": {
			"      - pod.stableBack: {component: engine, index: 1}\n",
			"is Ready on the current revision",
		},
		"an Instance the service lacks": {
			"      - pod.stableBack: {component: engine, index: 7}\n",
			"no row 7",
		},
		"an Instance a surge holds": {
			push +
				"      - member.surgePodCreated: {component: engine, index: 0}\n" +
				"      - pod.stableBack: {component: engine, index: 0}\n",
			"an attempt holds Instance 0",
		},
		"an Instance on version 2": {
			push +
				"      - member.surgePodCreated: {component: engine, index: 0}\n" +
				"      - member.readyOnTarget: {component: engine, index: 0}\n" +
				"      - member.oldPodsGone: {component: engine, index: 0}\n" +
				"      - pod.stableBack: {component: engine, index: 0}\n",
			"rolls nothing",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			s, err := Parse([]byte(stablePodBackWalk+"  - tick: 2\n    events:\n"+tc.events), Vocabulary{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := Run(context.Background(), s, Options{}); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("run error = %v, want one that says %q", err, tc.want)
			}
		})
	}
}

// A roll by surge leaves the pod of an Instance under the second of its two
// pod names. The event builds the pod again under the name it had.
func TestAStablePodComesBackUnderTheNameItHad(t *testing.T) {
	const rolled = "svc-a-engine-0-default-1"
	views, _ := runStablePodBack(t, stablePodBackWalk, `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine}
      - member.readyOnTarget: {component: engine}
  - tick: 4
    events:
      - clock.advance: 10s
      - member.oldPodsGone: {component: engine}
      - member.converged: {component: engine}
  - tick: 5
    events:
      - clock.advance: 10s
      - pod.stableGone: {component: engine, index: 0}
  - tick: 6
    events:
      - clock.advance: 20s
      - pod.stableBack: {component: engine, index: 0}
`)
	if pod := enginePods(views[4])[rolled]; pod == nil || isReady(pod) {
		t.Fatalf("the broken pod must stand unready as %s at tick 5; the engine pods are %v", rolled, podNames(enginePods(views[4])))
	}
	pods := enginePods(views[5])
	if len(pods) != 3 || pods[rolled] == nil || !isReady(pods[rolled]) {
		t.Fatalf("engine pods after the event = %v, want three with %s Ready", podNames(pods), rolled)
	}
}
