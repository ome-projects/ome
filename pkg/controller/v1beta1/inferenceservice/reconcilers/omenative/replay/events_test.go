package replay

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A group can time out waiting for capacity after one of its replicas returns.

func TestCapacityTimeoutAfterAMemberReplicaReturns(t *testing.T) {
	const walk = `scenario: wait-for-engine-after-decoder-returns
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/engine:v1}
      decoder: {replicas: 2, image: registry.example.com/decoder:v1}
    groups:
      - components: [engine, decoder]
        canary:
          readyTimeout: 90s
          steps:
            - {capacity: "50%", traffic: 50}
            - {capacity: "100%", traffic: 100}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/engine:v2}
      - spec.revision[new]: {component: decoder, image: registry.example.com/decoder:v2}
  - tick: 3
    events:
      - ir.missing: {component: decoder}
  - tick: 4
  - tick: 5
    events:
      - clock.advance: 60s
      - capacity.reached: {component: decoder}
  - tick: 6
    events:
      - clock.advance: 30s
  - tick: 7
    events:
      - clock.advance: 60s
`
	trace, err := runWalk(t, walk, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"tick=3 run outcome=opened", "decoder=nil/stable=",
		"tick=5 apply capacity.reached component=decoder partition=1 staged=1",
		"tick=6 dispatch unit=engine state=Staging",
		"tick=7 event Warning CanaryRollHeld engine canary stopped at step 0 (CapacityTimeout)",
	} {
		if !strings.Contains(trace, want) {
			t.Fatalf("missing %q from the decoder's return at 60 seconds and the group's timeout at 150 seconds:\n%s", want, trace)
		}
	}
}

// Image changes and failed starts identify the gang leader regardless of pod order.

func TestGangImageAndFailedStartSelectTheLeader(t *testing.T) {
	const walk = `scenario: worker-listed-before-leader
cells: [run/example-cell]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, workers: 1, image: example.com/runner:v1}
  replicas:
    engine:
      pods:
        - {index: 0, runner: worker, ordinal: 0, ready: true}
        - {index: 0, runner: leader, ordinal: 0, ready: true}
timeline:
  - tick: 1
  - tick: 2
    events: [{pod.image: {component: engine, index: 0, image: example.com/runner:v2}}]
  - tick: 3
    events: [{pod.canaryRestarted: {component: engine, index: 0, waiting: CrashLoopBackOff, reason: StartError}}]
`
	views := recreateViews(t, walk)
	before, write, wait := enginePods(views[0]), enginePods(views[1]), enginePods(views[2])
	for _, name := range []string{"svc-a-engine-0-leader-0", "svc-a-engine-0-worker-0"} {
		want := "example.com/runner:v1"
		leader := name == "svc-a-engine-0-leader-0"
		if leader {
			want = "example.com/runner:v2"
		}
		spec, status := write[name].Spec.Containers[0], wait[name].Status.ContainerStatuses[0]
		if write[name].UID != before[name].UID || wait[name].UID != write[name].UID || spec.Image != want || status.Image != want {
			t.Errorf("%s requested %s and reported %s, want %s on the original pod", name, spec.Image, status.Image, want)
		}
		if (status.State.Waiting != nil) != leader {
			t.Errorf("%s has state %+v after the failed start", name, status.State)
		}
	}
	if len(views[2].Pods[v1beta1.EngineComponent]) != 2 {
		t.Fatal("the image change must keep both pods")
	}
}

func TestAnImageWriteAndRestartRequireTheGangLeader(t *testing.T) {
	const seed = `scenario: worker-without-a-leader
cells: [run/example-cell]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, workers: 1, image: example.com/runner:v1}
  replicas:
    engine:
      pods: [{index: 0, runner: worker, ordinal: 0, ready: true}]
timeline:
  - tick: 1
  - tick: 2
    events: [`
	for ev, message := range map[string]string{
		"pod.image: {component: engine, index: 0, image: example.com/runner:v2}":                            "no live pod",
		"pod.canaryRestarted: {component: engine, index: 0, waiting: CrashLoopBackOff, reason: StartError}": "no pod on the target",
	} {
		if _, err := runWalk(t, seed+"{"+ev+"}]\n", nil); err == nil || !strings.Contains(err.Error(), message) {
			t.Errorf("the leader event %s returned %v, want %q", ev, err, message)
		}
	}
}

// A replacement in a gang keeps its own container wait until it can start.

// gangSurgeWaitWalk is two engine gangs with no rollout group. Version 2 is
// pushed at tick 2, and the replacement of gang 0 finds no node: its row is
// built at index 2 with the wait the event names. At tick 3 the replacement
// reports Ready.
const gangSurgeWaitWalk = `scenario: gang-surge-waits-for-a-node
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - member.surgePodCreated: {component: engine, index: 0, replacement: 2, waiting: Unschedulable}
  - tick: 3
    events:
      - member.readyOnTarget: {component: engine, index: 2}
`

// A gang's replacement that finds no node carries the wait on its own row,
// as the engine names it there. The word leaves once the replacement is
// Ready.
func TestAGangSurgeReplacementCarriesItsWait(t *testing.T) {
	waits := map[int]string{}
	trace, err := runWalk(t, gangSurgeWaitWalk, func(view TickView) {
		for _, row := range view.Replicas[v1beta1.EngineComponent].Status.InstanceStatuses {
			if row.Index == 2 && row.Operation != nil {
				waits[view.Tick] = row.Operation.Waiting
			}
		}
	})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	if got, ok := waits[2]; !ok || got != "Unschedulable" {
		t.Errorf("on tick 2 the replacement's row names the wait %q (operation published: %v), want Unschedulable", got, ok)
	}
	if got := waits[3]; got != "" {
		t.Errorf("on tick 3 the replacement is Ready and its row still names the wait %q", got)
	}
	if !strings.Contains(trace, "replacement=2 waiting=Unschedulable") {
		t.Errorf("the trace does not name the wait of the replacement:\n%s", trace)
	}
}

func TestReadinessOnTheOldPodKeepsTheReplacementWait(t *testing.T) {
	const walk = `scenario: old-pod-ready
cells: ["run/example-cell"]
initial:
  service: {components: {engine: {replicas: 1, image: runner:v1}}}
timeline:
  - tick: 1
    events:
      - spec.revision[new]: {component: engine, image: runner:v2}
      - member.surgePodCreated: {component: engine, index: 0, waiting: Unschedulable}
  - tick: 2
    events:
      - member.readyOnTarget: {component: engine, index: 0, ordinal: 0}
  - tick: 3
    events:
      - member.readyOnTarget: {component: engine, index: 0, ordinal: 1}
`
	_, err := runWalk(t, walk, func(view TickView) {
		row := view.Replicas[v1beta1.EngineComponent].Status.InstanceStatuses[0]
		if row.Operation == nil {
			t.Fatalf("tick %d: missing update on Instance %d", view.Tick, row.Index)
		}
		want := "Unschedulable"
		if view.Tick == 3 {
			want = ""
		}
		if row.Operation.Waiting != want {
			t.Errorf("tick %d: replacement wait = %q, want %q", view.Tick, row.Operation.Waiting, want)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestAWaitingPodCanStartOnItsAssignedNode(t *testing.T) {
	const podName = "svc-a-engine-2-default-1"
	walk := strings.Replace(gangSurgeWaitWalk, "  service:", `  replicas:
    engine:
      nodeName: node-a
      headlessEndpoints: true
      podNodes: {svc-a-engine-2-default-1: [""]}
  service:`, 1)
	_, err := runWalk(t, walk, func(view TickView) {
		if view.Tick == 1 {
			return
		}
		pod := enginePods(view)[podName]
		if pod == nil {
			t.Fatalf("tick %d: missing replacement %s among %v", view.Tick, podName, podNames(enginePods(view)))
		}
		_, since, waiting := types.PodUnschedulable(pod)
		if view.Tick == 2 && (!waiting || since.IsZero() || pod.Spec.NodeName != "" || len(pod.Status.ContainerStatuses) != 0) {
			t.Errorf("tick 2: the pending pod reports node %q, wait %t since %v, and %d containers", pod.Spec.NodeName, waiting, since, len(pod.Status.ContainerStatuses))
		}
		if view.Tick == 3 && (waiting || pod.Spec.NodeName != "node-a" || pod.Status.PodIP == "" || len(pod.Status.ContainerStatuses) != 1) {
			t.Errorf("tick 3: the started pod reports node %q, address %q, wait %t, and %d containers", pod.Spec.NodeName, pod.Status.PodIP, waiting, len(pod.Status.ContainerStatuses))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A surge finishes on the replacement that the engine kept.

// keptReplacementWalk surges engine Instance 0 of two to version 2, sets
// the template back to version 1 once the new pod serves, and ends the
// surge on version 2: the old pod leaves and the new pod stays.
const keptReplacementWalk = `scenario: kept-replacement
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
    groups:
      - components: [engine]
        rollingUpdate: {}
  config: {requeue: 10s}
timeline:
  - tick: 1
    note: settled
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 0}
  - tick: 4
    events:
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 5
    events:
      - spec.revision[revert]: {component: engine, image: registry.example.com/runtime:v1}
  - tick: 6
    events:
      - member.oldPodsGone: {component: engine, index: 0, image: registry.example.com/runtime:v2}
`

// A surge whose replacement the engine keeps ends on the replacement's
// version: the old pod is gone, the row runs version 2 with no attempt
// open, and the member's target stays version 1.
func TestASurgeEndsOnTheReplacementTheEngineKept(t *testing.T) {
	view := lastTick(t, keptReplacementWalk)
	pods := enginePods(view)
	want := []string{"svc-a-engine-0-default-1", "svc-a-engine-1-default-0"}
	if got := podNames(pods); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("engine pods after the surge ended = %v, want %v", got, want)
	}
	version1 := pods["svc-a-engine-1-default-0"].Labels[query.LabelRevisionHash]
	version2 := pods["svc-a-engine-0-default-1"].Labels[query.LabelRevisionHash]
	if version2 == version1 || !isReady(pods["svc-a-engine-0-default-1"]) {
		t.Fatalf("Instance 0 must serve from its version 2 pod; its pod runs %s and version 1 is %s", version2, version1)
	}
	ir := view.Replicas[v1beta1.EngineComponent]
	if ir == nil {
		t.Fatal("the view holds no engine replica")
	}
	if got := query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision); got != version1 {
		t.Errorf("the update revision is %s, want version 1 (%s)", got, version1)
	}
	seen := false
	for _, row := range ir.Status.InstanceStatuses {
		if row.Index != 0 {
			continue
		}
		seen = true
		if got := query.RevisionHashFromControllerRevisionName(row.RunningRevision); got != version2 {
			t.Errorf("row 0 runs %s, want version 2 (%s)", got, version2)
		}
		if row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil {
			t.Errorf("row 0 reads phase %s with operation %v, want Ready with no attempt open", row.Phase, row.Operation)
		}
	}
	if !seen {
		t.Error("the engine replica publishes no row 0")
	}
}

// An Instance cannot end on a version none of its pods runs: the event
// fails the run and the error names the event and the version.
func TestEndingASurgeOnAVersionWithNoPodFailsTheEvent(t *testing.T) {
	walk := strings.Replace(keptReplacementWalk,
		"      - member.oldPodsGone: {component: engine, index: 0, image: registry.example.com/runtime:v2}\n",
		"      - member.oldPodsGone: {component: engine, index: 0, image: registry.example.com/runtime:v3}\n", 1)
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = Run(context.Background(), s, Options{})
	if err == nil || !strings.Contains(err.Error(), "member.oldPodsGone") || !strings.Contains(err.Error(), "runtime:v3") {
		t.Fatalf("run error = %v, want one that names member.oldPodsGone and the version with no pod", err)
	}
}

// A report from the old pod leaves its replacement waiting.

func TestAReportOnTheOldPodKeepsTheNewPodsWait(t *testing.T) {
	walk := podDeletionWalk + `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - member.surgePodCreated: {component: engine, index: 0, waiting: ImagePullBackOff}
  - tick: 3
    events:
      - member.readyOnTarget: {component: engine, index: 0, image: registry.example.com/runtime:v1}
`
	views := recreateViews(t, walk)
	for _, v := range views[1:] {
		ir := v.Replicas[v1beta1.EngineComponent]
		op := ir.Status.InstanceStatuses[0].Operation
		require.NotNil(t, op)
		require.Equal(t, "ImagePullBackOff", op.Waiting)
	}
}

// An image write follows the selected pod and runner through later updates.

func TestPodImageWritesOnlyTheNamedRunner(t *testing.T) {
	const walk = `scenario: one-pod-image
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 2, image: example.com/runner:v1}
      router: {replicas: 1, image: example.com/router:v1}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 5s
      - pod.image: {component: engine, index: 1, image: example.com/runner:v2}
  - tick: 3
    events:
      - pod.image: {component: engine, index: 1, image: example.com/runner:v2}
  - tick: 4
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 1}
  - tick: 5
    events:
      - pod.image: {component: engine, index: 1, uid: svc-a-engine-1-default-0-uid, image: example.com/runner:v1}
  - tick: 6
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 1}
`
	var views []TickView
	_, err := runWalk(t, walk, func(v TickView) { views = append(views, v) })
	if err != nil {
		t.Fatal(err)
	}
	engine, router := v1beta1.EngineComponent, v1beta1.RouterComponent
	first := views[0]
	original := first.Pods[engine][1]
	if original.UID == "" || original.Spec.Containers[0].Name != original.Status.ContainerStatuses[0].Name {
		t.Fatalf("the initial pod needs a UID and a status for its runner: %+v", original)
	}
	for i, v := range views[1:] {
		if !equality.Semantic.DeepEqual(v.Pods[engine][0], first.Pods[engine][0]) ||
			!equality.Semantic.DeepEqual(v.Pods[router], first.Pods[router]) ||
			!equality.Semantic.DeepEqual(v.Revisions, first.Revisions) ||
			!equality.Semantic.DeepEqual(v.Service.Spec, first.Service.Spec) || v.Service.Generation != first.Service.Generation ||
			!equality.Semantic.DeepEqual(v.Replicas[engine].Spec, first.Replicas[engine].Spec) ||
			v.Replicas[engine].Generation != first.Replicas[engine].Generation {
			t.Fatalf("tick %d changed a peer, a revision, or the desired service or replica spec", v.Tick)
		}
		pod := v.Pods[engine][1]
		prior := views[i].Pods[engine][1]
		want := prior.DeepCopy()
		switch v.Tick {
		case 2, 5:
			want.Spec.Containers[0].Image = "example.com/runner:v2"
			if v.Tick == 5 {
				want.Spec.Containers[0].Image = original.Spec.Containers[0].Image
			}
			want.Generation++
			if prior.ResourceVersion == pod.ResourceVersion {
				t.Errorf("tick %d did not publish the image write", v.Tick)
			}
			want.ResourceVersion = pod.ResourceVersion
		case 4, 6:
			cs := pod.Status.ContainerStatuses[0]
			if cs.Image != pod.Spec.Containers[0].Image || cs.RestartCount != prior.Status.ContainerStatuses[0].RestartCount+1 ||
				!cs.Ready || cs.State.Running == nil || cs.LastTerminationState.Terminated == nil {
				t.Fatalf("tick %d: unexpected restarted runner %+v", v.Tick, cs)
			}
			want.Status = pod.Status
			want.ResourceVersion = pod.ResourceVersion
		}
		if !equality.Semantic.DeepEqual(pod, want) {
			t.Fatalf("tick %d: pod = %+v, want %+v", v.Tick, pod, want)
		}
	}
}

func TestPodImageSurvivesMemberStatusPublication(t *testing.T) {
	const ticks = `  - tick: 1
    events:
      - pod.image: {component: engine, index: 0, image: broken}
  - tick: 2
    events:
      - ir.converged: {component: engine}
  - tick: 3
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
  - tick: 4
    events:
      - spec.revision[new]: {component: engine, image: new-template}
  - tick: 5
    events:
      - ir.converged: {component: engine}
  - tick: 6
    events:
      - pod.image: {component: engine, index: 0, image: restored, uid: svc-a-engine-0-default-0-uid}
`
	_, err := runWalk(t, podImageScenario()+ticks, func(v TickView) {
		p := v.Pods[v1beta1.EngineComponent][0]
		spec, reported := "broken", "registry.example.com/runtime:v1"
		switch v.Tick {
		case 3, 4:
			reported = spec
		case 5:
			spec, reported = "new-template", "new-template"
			if p.UID == "svc-a-engine-0-default-0-uid" {
				t.Fatal("the replacement has the original UID")
			}
		}
		if p.Spec.Containers[0].Image != spec || p.Status.ContainerStatuses[0].Image != reported {
			t.Fatalf("tick %d has requested image %q and reported image %q", v.Tick, p.Spec.Containers[0].Image, p.Status.ContainerStatuses[0].Image)
		}
	})
	if err == nil || !strings.Contains(err.Error(), "has UID") {
		t.Fatalf("restoring by the original UID = %v", err)
	}
}

func TestPodImageCanSelectANewSurgePod(t *testing.T) {
	const ticks = `  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: example.com/runner:v2}
      - member.surgePodCreated: {component: engine, index: 0}
      - pod.image: {component: engine, index: 0, ordinal: 1, image: example.com/runner:missing}
  - tick: 3
`
	_, err := runWalk(t, podImageScenario()+ticks, func(v TickView) {
		if v.Tick == 1 {
			return
		}
		pods := v.Pods[v1beta1.EngineComponent]
		if len(pods) != 2 {
			t.Fatalf("tick %d has %d pods, want two", v.Tick, len(pods))
		}
		old, surge := pods[0], pods[1]
		if old.Spec.Containers[0].Image != old.Status.ContainerStatuses[0].Image ||
			surge.Spec.Containers[0].Image != "example.com/runner:missing" ||
			surge.Status.ContainerStatuses[0].Image != "example.com/runner:v2" || surge.Status.ContainerStatuses[0].Ready {
			t.Fatalf("tick %d: unexpected source or surge pod: %+v, %+v", v.Tick, old.Spec, surge)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Two revisions can carry one image. A write stays with the revision of its pod.
func TestPodImageStaysWithItsRevisionWhenAnotherCarriesTheSameImage(t *testing.T) {
	const walk = `scenario: two-revisions-one-image
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
      decoder: {replicas: 1, image: registry.example.com/runtime:v1}
      router: {replicas: 1, image: registry.example.com/runtime:v1}
timeline:
  - tick: 1
  - tick: 2
    events:
      - pod.image: {component: engine, index: 0, image: broken}
  - tick: 3
    events:
      - spec.pairingProtocol: {protocol: pair-v1}
  - tick: 4
  - tick: 5
    events:
      - ir.straggling: {component: engine, trailing: 1}
  - tick: 6
    events:
      - ir.converged: {component: engine}
`
	const template = "registry.example.com/runtime:v1"
	_, err := runWalk(t, walk, func(v TickView) {
		if v.Tick == 1 {
			return
		}
		pods := v.Pods[v1beta1.EngineComponent]
		written, peer := pods[0], pods[1]
		replaced, want := v.Tick == 6, "broken"
		if replaced {
			want = template
		}
		if written.Spec.Containers[0].Image != want || (written.UID != "svc-a-engine-0-default-0-uid") != replaced || peer.Spec.Containers[0].Image != template {
			t.Fatalf("tick %d: the written pod has UID %s and requests %q, and its peer requests %q", v.Tick, written.UID, written.Spec.Containers[0].Image, peer.Spec.Containers[0].Image)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPodImageRefusesAnInvalidWrite(t *testing.T) {
	for _, tc := range []struct{ event, want string }{
		{"pod.image: {component: engine, image: app}", "needs a component and an Instance index"},
		{"pod.image: {index: 0, image: app}", "needs a component and an Instance index"},
		{"pod.image: {component: engine, index: 0}", "nonempty runner image"},
		{"pod.image: {component: engine, index: 0, image: 'app '}", "whitespace"},
		{"pod.image[x]: {component: engine, index: 0, image: app}", "takes no variant"},
		{"pod.image: {component: engine, index: 0, image: app, gone: true}", "not one of component, index, ordinal, image, uid"},
		{"pod.image: {component: decoder, index: 0, image: app}", "not declared by the service"},
		{"pod.image: {component: engine, index: 1, image: app}", "no live pod at ordinal 0"},
		{"pod.image: {component: engine, index: 0, ordinal: 1, image: app}", "no live pod at ordinal 1"},
		{"pod.image: {component: engine, index: 0, uid: original-pod, image: app}", "has UID"},
	} {
		t.Run(tc.event, func(t *testing.T) {
			s, err := Parse([]byte(podImageScenario()+"  - tick: 1\n    events:\n      - "+tc.event+"\n"), testVocabulary())
			if err == nil {
				_, err = Run(t.Context(), s, Options{})
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
	_, err := runWalk(t, scenarioHead+"  - tick: 1\n    events:\n      - pod.image: {component: engine, index: 0, image: app}\n", nil)
	if err == nil || !strings.Contains(err.Error(), "set initial.service.containerName") {
		t.Fatalf("writing a runner with a different name in status = %v", err)
	}
}

// A pod that replaces a written pod is a new pod on the template's image.
func TestPodImageLeavesWithAPodThatIsReplaced(t *testing.T) {
	const ticks = `  - tick: 1
    events:
      - pod.image: {component: engine, index: 0, image: broken}
  - tick: 2
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff}
  - tick: 3
    events:
      - pod.stableBack: {component: engine, index: 0}
  - tick: 4
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
`
	const template = "registry.example.com/runtime:v1"
	_, err := runWalk(t, podImageScenario()+ticks, func(v TickView) {
		if v.Tick < 3 {
			return
		}
		p := v.Pods[v1beta1.EngineComponent][0]
		cs := p.Status.ContainerStatuses[0]
		if p.UID == "svc-a-engine-0-default-0-uid" || p.Spec.Containers[0].Image != template || cs.Image != template || cs.RestartCount != int32(v.Tick-3) {
			t.Fatalf("tick %d: the new pod has UID %s, requests %q, reports %q and counts %d restarts", v.Tick, p.UID, p.Spec.Containers[0].Image, cs.Image, cs.RestartCount)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPodImageSurvivesAnAnnotationBatch(t *testing.T) {
	const start = `scenario: keep-the-pod-outside-the-batch
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1, updateStrategy: {type: RecreatePod}}
  replicas:
    engine:
      pods:
        - {index: 0, ordinal: 1, ready: true}
        - {index: 1, ready: true}
timeline:
  - tick: 1
    events:
      - pod.image: {component: engine, index: 0, ordinal: 1, image: example.com/runner:other}
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
  - tick: 2
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.straggling: {component: engine, trailing: 1}
  - tick: 5
    events:
      - ir.converged: {component: engine}
`
	for _, strategy := range []string{"RecreatePod", "InPlaceIfPossible"} {
		t.Run(strategy, func(t *testing.T) {
			var views []TickView
			walk := strings.Replace(start, "type: RecreatePod", "type: "+strategy, 1)
			if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
				t.Fatal(err)
			}
			engine := v1beta1.EngineComponent
			old, held := views[0].Pods[engine][0], views[3].Pods[engine][0]
			if old.Status.ContainerStatuses[0].Image != "example.com/runner:other" || !equality.Semantic.DeepEqual(old, held) {
				t.Fatalf("the batch changed the trailing pod from %s (%s) to %s (%s)",
					old.UID, old.Status.ContainerStatuses[0].Image, held.UID, held.Status.ContainerStatuses[0].Image)
			}
			if views[3].Pods[engine][1].Annotations["release"] != "two" {
				t.Fatal("the first batch missed its pod")
			}
			finished := views[4].Pods[engine][0]
			if (finished.UID == old.UID) != (strategy == "InPlaceIfPossible") || finished.Annotations["release"] != "two" {
				t.Fatalf("the final batch gave pod %s UID %s and release %q", finished.Name, finished.UID, finished.Annotations["release"])
			}
			template := views[4].Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].Image
			if strategy == "RecreatePod" && (finished.Spec.Containers[0].Image != template || finished.Status.ContainerStatuses[0].Image != template) {
				t.Fatalf("the replacement requests %s and reports %s, want %s", finished.Spec.Containers[0].Image, finished.Status.ContainerStatuses[0].Image, template)
			}
		})
	}
}

// Pod startup and kubelet reports depend on which node the scheduler selected.

func TestUnassignedPodHasNoKubeletToStop(t *testing.T) {
	_, err := runWalk(t, stablePodBackWalk+`  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 1, kubeletStopped: true}}]
`, nil)
	require.ErrorContains(t, err, "assigned to a node")
}

func TestAGangPodNeedsANodeThatExists(t *testing.T) {
	_, err := runWalk(t, gangWalk+`  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 1, kubeletStopped: true}}]
`, nil)
	require.ErrorContains(t, err, "read node svc-a-engine-1-worker-1")
}

func TestTheSchedulerCanBindAReplacementToAnotherNode(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "nodeName: node-a", "nodeName: node-b, podNodes: {"+firstEnginePod+": [node-a]}", 1)
	walk += `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}]
  - tick: 3
    events: [{member.capacityLost: {component: engine, index: 0, gone: true}}]
  - tick: 4
    events: [{pod.stableBack: {component: engine, index: 0}}]
`
	views := recreateViews(t, walk)
	old, next := enginePods(views[1])[firstEnginePod], enginePods(views[3])[firstEnginePod]
	require.Equal(t, "node-a", old.Spec.NodeName)
	require.Equal(t, "node-b", next.Spec.NodeName)
	require.NotEqual(t, old.UID, next.UID)
	require.False(t, podreadiness.IsPodReady(old))
	require.True(t, podreadiness.IsPodReady(next))
	for _, pod := range []*corev1.Pod{old, next} {
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodScheduled {
				require.Equal(t, corev1.ConditionTrue, cond.Status)
			}
		}
	}
}

func TestRebuiltPodNeedsANodeBeforeItReportsReady(t *testing.T) {
	seed := strings.Replace(recreateWalk, "timeline:", "  replicas:\n    engine: {nodeName: node-a}\ntimeline:", 1)
	created := "member.surgePodCreated: {component: engine, index: 0, unassigned: true}"
	bound := "pod.scheduled: {component: engine, index: 0, ordinal: 0, containerWaiting: ContainerCreating}"
	run := func(last ...[]string) string {
		ticks := [][]string{nil, {recreateStart}, {oldEngineGone}, {created}}
		return withRecreateTicks(seed, append(ticks, last...)...)
	}
	for _, event := range []string{engineReady, "member.readyOnTarget: {component: engine, index: 0, containersOnly: true}"} {
		_, err := runWalk(t, run([]string{event}), nil)
		require.ErrorContains(t, err, "needs a node before its kubelet can report status")
	}
	views := recreateViews(t, run([]string{bound}, []string{engineReady}))
	pod := requirePodSet(t, views[len(views)-1], firstEnginePod, 2)
	require.Equal(t, "node-a", pod.Spec.NodeName)
	require.True(t, podreadiness.ReadyAndServing(pod))
}

// Replacing a pod between passes gives the new pod a distinct identity.

func TestAReplacementGetsItsOwnUIDBetweenPasses(t *testing.T) {
	walk := podDeletionWalk + `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}]
  - tick: 3
    events:
      - member.capacityLost: {component: engine, index: 0, gone: true}
      - pod.stableBack: {component: engine, index: 0}
`
	v := recreateViews(t, walk)
	original := enginePods(v[1])[firstEnginePod]
	replacement := enginePods(v[2])[firstEnginePod]
	require.NotEmpty(t, original.UID)
	require.NotEqual(t, original.UID, replacement.UID)
	require.False(t, podreadiness.IsPodReady(original))
	require.True(t, podreadiness.IsPodReady(replacement))
}

// A readiness report identifies the pod by both its revision and its ordinal.

func TestReadinessUsesBothTheRevisionAndOrdinal(t *testing.T) {
	walk := podDeletionWalk + `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: registry.example.com/runtime:v2}}]
  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 0, ordinal: 1}}]
  - tick: 4
    events: [{member.readyOnTarget: {component: engine, index: 0, ordinal: 0, image: registry.example.com/runtime:v2}}]
`
	_, err := runWalk(t, walk, nil)
	require.ErrorContains(t, err, "no matching pod on revision")
}

// The group's readiness window runs from the most recent instance's first serving time.

const engineWaitsAfterDecoderServes = `scenario: engine-waits-after-decoder-serves
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/engine:v1}
      decoder: {replicas: 2, image: registry.example.com/decoder:v1}
    groups:
      - components: [engine, decoder]
        canary:
          readyTimeout: 90s
          steps:
            - {capacity: "50%", traffic: 50}
            - {capacity: "100%", traffic: 100}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/engine:v2}
      - spec.revision[new]: {component: decoder, image: registry.example.com/decoder:v2}
  - tick: 3
  - tick: 4
    events:
      - clock.advance: 60s
      - capacity.reached: {component: decoder}
  - tick: 5
    events:
      - clock.advance: 89s
  - tick: 6
    events:
      - timer.readyTimeout: {slack: 0s}
`

func TestReadyTimeoutTimerUsesTheLastInstanceToFirstServe(t *testing.T) {
	trace, err := runWalk(t, engineWaitsAfterDecoderServes, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(trace, "tick=5 dispatch unit=engine state=Staging") ||
		!strings.Contains(trace, "tick=6 apply timer.readyTimeout deadline=t+2m30s now=t+2m30s") ||
		!strings.Contains(trace, "tick=6 event Warning CanaryRollHeld engine canary stopped at step 0 (CapacityTimeout)") {
		t.Fatalf("the engine must wait 90 seconds after the decoder first served at second 60:\n%s", trace)
	}
}

func TestReadyTimeoutTimerUsesTheWaitingGroupsTimeout(t *testing.T) {
	for _, tc := range []struct{ name, annotation, deadline string }{
		{"group setting", "", "2m30s"},
		{"service annotation", "2m", "3m0s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scenario, err := Parse([]byte(engineWaitsAfterDecoderServes), Vocabulary{})
			if err != nil {
				t.Fatal(err)
			}
			service := &scenario.Initial.Service
			service.Components["router"] = ComponentState{Replicas: 2, Image: "registry.example.com/router:v1"}
			router := service.Groups[0].DeepCopy()
			router.Components = []v1beta1.ComponentType{v1beta1.RouterComponent}
			router.Canary.ReadyTimeout = &metav1.Duration{Duration: 5 * time.Minute}
			service.Groups = append(service.Groups, *router)
			if tc.annotation != "" {
				service.Annotations = map[string]string{constants.RolloutReadyTimeoutAnnotation: tc.annotation}
			}
			trace, err := Run(t.Context(), scenario, Options{})
			if err != nil {
				t.Fatal(err)
			}
			want := "tick=6 apply timer.readyTimeout deadline=t+" + tc.deadline
			if !strings.Contains(trace, want) || !strings.Contains(trace, "tick=6 event Warning CanaryRollHeld engine canary stopped at step 0 (CapacityTimeout)") {
				t.Fatalf("the decoder first served at 60 seconds. Expected %s and an engine timeout:\n%s", want, trace)
			}
		})
	}
}

// A rebuild drains the old pod before creating its replacement at the same name.

func TestRecreateDrainsBeforeBuildingAtTheSameName(t *testing.T) {
	walk := withRecreateTicks(recreateWalk, []string{recreateStart}, []string{oldEngineGone}, []string{newEnginePod},
		[]string{"member.readyOnTarget: {component: engine, index: 0}"}, []string{"member.oldPodsGone: {component: engine, index: 0}"})
	scenario, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var views []TickView
	if _, err := Run(context.Background(), scenario, Options{Observer: func(v TickView) { views = append(views, v) }}); err != nil {
		t.Fatal(err)
	}
	initial := views[1].Replicas[v1beta1.EngineComponent]
	started := metav1.NewTime(views[2].Now)
	wantOp := &v1beta1.InstanceOperation{
		ID: fmt.Sprintf("update-0-%d", started.Unix()), Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepDrain,
		Strategy: string(v1beta1.UpdateStrategyRecreatePod), TargetRevision: initial.Status.UpdateRevision,
		Reason:    fmt.Sprintf("revision %s -> %s", initial.Status.CurrentRevision, initial.Status.UpdateRevision),
		StartedAt: started, LastProgressAt: started,
	}
	const name = "svc-a-engine-0-default-0"
	before := enginePods(views[1])
	for i, v := range views[2:] {
		ir := v.Replicas[v1beta1.EngineComponent]
		rows := recreateRows(t, ir)
		row := rows[0]
		count := []int32{1, 0, 1, 1, 1}[i]
		available := []int32{1, 0, 0, 1, 1}[i]
		serving := []int32{0, 0, 0, 1, 1}[i]
		if row.Index != 0 || row.Incarnation != 2 || row.PodCount != count || row.ServingPodCount != serving || row.AvailablePodCount != available {
			t.Errorf("tick %d row = %+v, want pod set 2 and %d pods with %d available and %d serving", v.Tick, row, count, available, serving)
		}
		if i < 4 {
			if row.Phase != v1beta1.OMENativeInstanceUpdating || row.RunningRevision != initial.Status.CurrentRevision ||
				row.TargetRevision != initial.Status.UpdateRevision || !equality.Semantic.DeepEqual(row.Operation, wantOp) {
				t.Errorf("tick %d row = %+v, operation = %+v, want %+v", v.Tick, row, row.Operation, wantOp)
			}
		} else if row.Phase != v1beta1.OMENativeInstanceReady || row.RunningRevision != initial.Status.UpdateRevision ||
			row.TargetRevision != "" || row.Operation != nil || row.ReadySince == nil || !row.ReadySince.Time.Equal(v.Now) {
			t.Errorf("tick %d promotion = %+v", v.Tick, row)
		}
		pods := enginePods(v)
		if int32(len(pods)) != count+1 || pods["svc-a-engine-1-default-0"].UID != before["svc-a-engine-1-default-0"].UID ||
			!equality.Semantic.DeepEqual(rows[1], recreateRows(t, initial)[1]) {
			t.Fatalf("tick %d changed the other Instance or created an extra pod: %v", v.Tick, podNames(pods))
		}
		pod := pods[name]
		if count == 0 {
			if pod != nil {
				t.Errorf("tick %d still has %s", v.Tick, name)
			}
			continue
		}
		revision, setNumber := initial.Status.UpdateRevision, int64(2)
		if i == 0 {
			revision, setNumber = initial.Status.CurrentRevision, 1
		}
		if pod == nil {
			t.Fatalf("tick %d has no pod at %s", v.Tick, name)
		}
		got, ok := query.InstanceIncarnationFromLabels(pod)
		if !ok || got != setNumber || (pod.UID == before[name].UID) != (i == 0) ||
			pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(revision) {
			t.Errorf("tick %d pod %s identity = %s, labels = %v", v.Tick, name, pod.UID, pod.Labels)
		}
		checkRecreatePodReadiness(t, v.Tick, pod, available > 0, serving > 0)
	}
}

func TestDeletedPodAndReplacementPublishDrainTogether(t *testing.T) {
	view := lastTick(t, withRecreateTicks(recreateWalk, []string{oldEngineGone, newEnginePod}))
	row := recreateRows(t, view.Replicas[v1beta1.EngineComponent])[0]
	if row.Operation == nil || row.Operation.Step != types.UpdateStepDrain || row.Operation.SurgeIndex != nil ||
		row.Incarnation != 2 || row.PodCount != 1 || row.ServingPodCount != 0 || enginePods(view)["svc-a-engine-0-default-0"] == nil {
		t.Fatalf("replacement pods = %v, row = %+v, operation = %+v", podNames(enginePods(view)), row, row.Operation)
	}
}

func TestRecreateKeepsItsAttemptUntilTheReplicaSeesTheNextTarget(t *testing.T) {
	revert := "spec.revision[revert]: {component: engine, image: registry.example.com/runtime:v1}"
	walk := withRecreateTicks(recreateWalk, []string{recreateStart, oldEngineGone}, []string{revert})
	v := lastTick(t, walk)
	ir := v.Replicas[v1beta1.EngineComponent]
	row := recreateRows(t, ir)[0]
	if row.Incarnation != 2 || row.PodCount != 0 || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain ||
		row.TargetRevision == ir.Status.UpdateRevision || row.Operation.TargetRevision != row.TargetRevision {
		t.Fatalf("after the edit, row = %+v, operation = %+v", row, row.Operation)
	}
	v = lastTick(t, walk+"  - tick: 5\n    events:\n      - "+recreateStart+"\n      - "+newEnginePod+"\n")
	ir = v.Replicas[v1beta1.EngineComponent]
	row = recreateRows(t, ir)[0]
	if row.Incarnation != 3 || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain || row.Operation.TargetRevision != ir.Status.UpdateRevision ||
		row.RunningRevision != ir.Status.UpdateRevision || row.ServingPodCount != 0 || row.PodCount != 1 {
		t.Fatalf("after the rebuild, row = %+v, operation = %+v", row, row.Operation)
	}
}

func TestRecreateRefusesImpossibleStarts(t *testing.T) {
	for _, tc := range []struct {
		name, walk, want string
	}{
		{"serving old pod", withRecreateTicks(recreateWalk, []string{newEnginePod}), "old pod"},
		{"older set on restored revision", withRecreateTicks(recreateWalk, []string{recreateStart}, []string{revertEngine}, nil, []string{newEnginePod}), "old pod"},
		{"unused image", withRecreateTicks(recreateWalk, []string{"member.recreateStarted: {component: engine, index: 0, image: ignored}"}), `argument "image"`},
		{"wrong ordinal", withRecreateTicks(recreateWalk, []string{oldEngineGone, "member.surgePodCreated: {component: engine, index: 0, ordinal: 1}"}), "ordinal 0"},
		{"extra replacement row", withRecreateTicks(recreateWalk, []string{"member.surgePodCreated: {component: engine, index: 0, replacement: 2}"}), "own Instance"},
		{"no running revision", withRecreateTicks(recreateWalk, []string{"spec.replicas: {component: engine, to: 3}"}, []string{"member.recreateStarted: {component: engine, index: 2}"}), "no running revision"},
		{"variant", withRecreateTicks(recreateWalk, []string{"member.recreateStarted[other]: {component: engine, index: 0}"}), "takes no variant"},
		{"no index", withRecreateTicks(recreateWalk, []string{"member.recreateStarted: {component: engine}"}), "needs the index"},
		{"no component", withRecreateTicks(recreateWalk, []string{"member.recreateStarted: {index: 0}"}), "needs a component"},
		{"missing row", withRecreateTicks(recreateWalk, []string{"member.recreateStarted: {component: engine, index: 2}"}), "no row 2"},
		{"another strategy", withRecreateTicks(strings.Replace(recreateWalk, "RecreatePod", "SurgeThenDrain", 1), []string{recreateStart}), "requires RecreatePod"},
		{"before projection", recreateWalk + "      - " + recreateStart + "\n", "has not received the template"},
		{"no revision change", withRecreateTicks(strings.Replace(recreateWalk, "runtime:v2", "runtime:v1", 1), []string{recreateStart}), "already runs"},
		{"repeated start", withRecreateTicks(recreateWalk, []string{recreateStart}, []string{recreateStart}), "already draining"},
		{"early promotion", withRecreateTicks(recreateWalk, []string{oldEngineGone, newEnginePod}, []string{"member.oldPodsGone: {component: engine, index: 0}"}), "has not served"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc, err := Parse([]byte(tc.walk), Vocabulary{})
			if err == nil {
				_, err = Run(context.Background(), sc, Options{})
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestOpenRecreateTurnsOnTheReplicasFirstPassWithTheNextTarget(t *testing.T) {
	revert := "spec.revision[revert]: {component: engine, image: registry.example.com/runtime:v1}"
	started := []string{oldEngineGone, newEnginePod}
	v := lastTick(t, withRecreateTicks(recreateWalk, started, []string{revert}))
	ir := v.Replicas[v1beta1.EngineComponent]
	row := recreateRows(t, ir)[0]
	if row.Incarnation != 2 || row.Operation == nil || row.Operation.TargetRevision == ir.Status.UpdateRevision {
		t.Fatalf("on the pass that delivers the edit, row = %+v, operation = %+v", row, row.Operation)
	}
	v = lastTick(t, withRecreateTicks(recreateWalk, started, []string{revert}, nil))
	ir = v.Replicas[v1beta1.EngineComponent]
	row = recreateRows(t, ir)[0]
	if row.Incarnation != 3 || row.Phase != v1beta1.OMENativeInstanceUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain ||
		row.Operation.TargetRevision != ir.Status.UpdateRevision || row.TargetRevision != ir.Status.UpdateRevision || row.PodCount != 1 || ir.Status.UpdatedReplicas != 2 {
		t.Fatalf("on the replica's first pass with the next target, row = %+v, operation = %+v, updated = %d", row, row.Operation, ir.Status.UpdatedReplicas)
	}
}

func TestProbeRecreateRequiresTheReplicaToStartThatInstance(t *testing.T) {
	walk := withRecreateTicks(pushWithProbe, nil, []string{"member.recreateStarted: {component: engine, index: 2}"})
	_, err := runWalk(t, walk, nil)
	if err == nil || !strings.Contains(err.Error(), "did not admit") {
		t.Fatalf("expected the replica to refuse a third rebuild, got %v", err)
	}
}

// A scale request changes the selected replica count when the replica observes the write.

const scaleWalk = `scenario: scale-one-component
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 3, image: example.com/engine:v1, externalScaler: true}
      decoder: {replicas: 2, image: example.com/decoder:v1}
timeline:
  - tick: 1
`

func TestReplicaScalePublishesOnlyTheSelectedCount(t *testing.T) {
	ctx := t.Context()
	s, err := Parse([]byte(scaleWalk), testVocabulary())
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	replica := func(c v1beta1.ComponentType) *v1beta1.InferenceReplica {
		t.Helper()
		ir, err := d.replica(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return ir
	}
	service, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	peer := replica(v1beta1.DecoderComponent)
	ext := v1beta1.SpecOf(&service.Spec, v1beta1.EngineComponent).Extension
	if ext.MinReplicas == nil || *ext.MinReplicas != 3 || ext.MaxReplicas != 3 ||
		ext.Autoscaler == nil || ext.Autoscaler.Class != v1beta1.AutoscalerExternal {
		t.Fatalf("service declares bounds %v..%d and autoscaler %v", ext.MinReplicas, ext.MaxReplicas, ext.Autoscaler)
	}
	before := replica(v1beta1.EngineComponent)
	if before.Spec.Autoscaler == nil || before.Spec.Autoscaler.Class != v1beta1.AutoscalerExternal {
		t.Fatalf("projected autoscaler = %v, want External", before.Spec.Autoscaler)
	}
	scale := TimelineEvent{ID: "replica.scale", Args: EventArgs{Component: "engine", To: ptr.To(int32(2))}}
	if err := d.apply(ctx, scale); err != nil {
		t.Fatal(err)
	}
	after := replica(v1beta1.EngineComponent)
	want := before.DeepCopy()
	want.Spec.Replicas = scale.Args.To
	want.Generation++
	want.ResourceVersion = after.ResourceVersion
	if after.ResourceVersion == before.ResourceVersion || !equality.Semantic.DeepEqual(after, want) {
		t.Fatalf("replica after /scale = %+v, want %+v", after, want)
	}
	unchanged, err := d.liveService(ctx)
	if err != nil || !equality.Semantic.DeepEqual(service, unchanged) || !equality.Semantic.DeepEqual(peer, replica(v1beta1.DecoderComponent)) {
		t.Fatalf("/scale changed the service or the other replica: %v", err)
	}
	if err := d.apply(ctx, scale); err != nil || !equality.Semantic.DeepEqual(after, replica(v1beta1.EngineComponent)) {
		t.Fatalf("a repeat write changed the replica: %v", err)
	}
	for tick := 1; tick <= 2; tick++ {
		if err := d.runTick(ctx, Tick{Tick: tick}); err != nil {
			t.Fatal(err)
		}
		got := replica(v1beta1.EngineComponent)
		if *got.Spec.Replicas != 2 || got.Status.Replicas != 2 || got.Status.ReadyReplicas != 2 ||
			got.Generation != after.Generation || got.Status.ObservedGeneration != got.Generation || got.Status.LabelSelector != before.Status.LabelSelector {
			t.Fatalf("tick %d: engine generation %d, desired %d, status %+v", tick, got.Generation, *got.Spec.Replicas, got.Status)
		}
		if got := replica(v1beta1.DecoderComponent); *got.Spec.Replicas != 2 || got.Status.ReadyReplicas != 2 || got.Generation != peer.Generation {
			t.Fatalf("tick %d: decoder changed: %+v", tick, got)
		}
		live, err := d.liveService(ctx)
		if err != nil || live.Generation != service.Generation || !equality.Semantic.DeepEqual(live.Spec, service.Spec) {
			t.Fatalf("tick %d: service bounds or generation changed: %v", tick, err)
		}
	}
}

func TestReplicaScaleFollowsTheLastWriteAndTheProjector(t *testing.T) {
	const ticks = `  - tick: 2
    events:
      - replica.scale: {component: engine, to: 1}
      - replica.scale: {component: engine, to: 3}
      - replica.scale: {component: decoder, to: 4}
  - tick: 3
    events:
      - replica.scale: {component: engine, to: 0}
  - tick: 4
`
	_, err := runWalk(t, scaleWalk+ticks, func(v TickView) {
		engine, peer := v.Replicas[v1beta1.EngineComponent], v.Replicas[v1beta1.DecoderComponent]
		// Without a scale-to-zero policy OME plans one Instance for zero.
		// The projector then restores the service's count of three.
		wantEngine, wantPeer := int32(3), int32(2)
		if v.Tick == 2 {
			wantPeer = 4
			if engine.Status.ReadyReplicas != 3 {
				t.Errorf("two writes before a pass replaced a serving pod: %+v", engine.Status)
			}
		}
		if v.Tick == 3 {
			wantEngine = 1
		}
		if *engine.Spec.Replicas != 3 || engine.Status.Replicas != wantEngine || *peer.Spec.Replicas != 2 || peer.Status.Replicas != wantPeer {
			t.Errorf("tick %d: engine desired/observed %d/%d, decoder %d/%d", v.Tick, *engine.Spec.Replicas, engine.Status.Replicas, *peer.Spec.Replicas, peer.Status.Replicas)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestReplicaScaleRefusesInvalidWrites(t *testing.T) {
	for _, tc := range []struct{ event, want string }{
		{"replica.scale: {component: engine, to: 0}", ""},
		{"replica.scale: {component: engine}", "nonnegative"},
		{"replica.scale: {to: 2}", "component"},
		{"replica.scale: {component: engine, to: -1}", "nonnegative"},
		{"replica.scale[up]: {component: engine, to: 2}", "no variant"},
		{"replica.scale: {component: engine, to: 2, image: example.com/engine:v2}", "argument"},
	} {
		_, err := Parse([]byte(scenarioHead+"  - tick: 1\n    events:\n      - "+tc.event+"\n"), testVocabulary())
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %q", tc.event, err, tc.want)
		}
	}
	for _, tc := range []struct{ events, want string }{
		{"      - replica.scale: {component: router, to: 2}\n", "not declared"},
		{"      - ir.missing: {component: engine}\n      - replica.scale: {component: engine, to: 2}\n", "not found"},
	} {
		_, err := runWalk(t, scaleWalk+"  - tick: 2\n    events:\n"+tc.events, nil)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %q", tc.events, err, tc.want)
		}
	}
	s, err := Parse([]byte(scaleWalk), testVocabulary())
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(t.Context(), s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		to   *int32
		want string
	}{{nil, "needs the new replica count"}, {ptr.To(int32(-1)), "nonnegative"}} {
		err := d.apply(t.Context(), TimelineEvent{ID: "replica.scale", Args: EventArgs{Component: "engine", To: tc.to}})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("a write of %v: got %v, want %q", tc.to, err, tc.want)
		}
	}
}

// A walk can keep a member's status for one pass. The member then leaves its
// pods alone until its next publication reads the scaler's count.
func TestReplicaScaleWaitsWhileTheStatusIsKept(t *testing.T) {
	const ticks = `  - tick: 2
    events:
      - replica.scale: {component: engine, to: 2}
      - ir.stale: {component: engine, lag: status}
  - tick: 3
`
	_, err := runWalk(t, scaleWalk+ticks, func(v TickView) {
		if v.Tick == 1 {
			return
		}
		engine, pods := v.Replicas[v1beta1.EngineComponent], len(v.Pods[v1beta1.EngineComponent])
		want := 2
		if v.Tick == 2 {
			want = 3
		}
		if *engine.Spec.Replicas != 2 || int(engine.Status.Replicas) != want || pods != want {
			t.Errorf("tick %d: engine desired %d, published %d, pods %d, want 2, %d and %d", v.Tick, *engine.Spec.Replicas, engine.Status.Replicas, pods, want, want)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A replica deleted and projected again after a scaler's write is created at
// the service's count. Its member reads no count while no object exists.
func TestReplicaScaleWaitsForAReplicaProjectedAgain(t *testing.T) {
	const ticks = `  - tick: 2
    events:
      - replica.scale: {component: engine, to: 2}
  - tick: 3
    events:
      - replica.reprojected: {component: engine}
  - tick: 4
  - tick: 5
`
	_, err := runWalk(t, scaleWalk+ticks, func(v TickView) {
		if engine := v.Replicas[v1beta1.EngineComponent]; v.Tick == 5 && (engine == nil || *engine.Spec.Replicas != 3) {
			t.Errorf("tick 5: the replica projected again = %+v, want 3 replicas", engine)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// An edit of the service's bounds leaves a side alone whose count an external
// scaler owns. On a side the service owns, the member follows the count the
// projector writes, at the publication after that pass.
func TestReplicaScaleLeavesBoundsEditsToTheProjector(t *testing.T) {
	const ticks = `  - tick: 2
    events:
      - replica.scale: {component: decoder, to: 3}
  - tick: 3
  - tick: 4
    events:
      - spec.replicas[up]: {component: engine, to: 5}
      - spec.replicas[up]: {component: decoder, to: 4}
  - tick: 5
`
	desired := map[int]int32{2: 2, 3: 2, 4: 4, 5: 4}
	published := map[int]int32{2: 3, 3: 2, 4: 2, 5: 4}
	_, err := runWalk(t, scaleWalk+ticks, func(v TickView) {
		if v.Tick == 1 {
			return
		}
		engine, decoder := v.Replicas[v1beta1.EngineComponent], v.Replicas[v1beta1.DecoderComponent]
		if *engine.Spec.Replicas != 3 || engine.Status.Replicas != 3 {
			t.Errorf("tick %d: the external side moved: desired %d, published %d", v.Tick, *engine.Spec.Replicas, engine.Status.Replicas)
		}
		if *decoder.Spec.Replicas != desired[v.Tick] || decoder.Status.Replicas != published[v.Tick] {
			t.Errorf("tick %d: decoder desired %d, published %d, want %d and %d", v.Tick, *decoder.Spec.Replicas, decoder.Status.Replicas, desired[v.Tick], published[v.Tick])
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A runner reports its own starts, failures and restarts on the same pod.

const crashAfterServing = `scenario: crash-then-ready
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, ready: false}
  - tick: 3
    events:
      - clock.advance: 15s
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 4
    events:
      - clock.advance: 20s
      - pod.canaryCrashed[primary]: {component: engine, index: 0}
  - tick: 5
    events:
      - clock.advance: 10s
      - member.readyOnTarget: {component: engine, index: 0}
`

func TestCanaryCrashKeepsTheLastExitWhenReady(t *testing.T) {
	var exit corev1.ContainerState
	_, err := runWalk(t, crashAfterServing, func(view TickView) {
		pods := view.Pods[v1beta1.EngineComponent]
		if len(pods) != 1 || len(pods[0].Status.ContainerStatuses) != 1 {
			t.Fatalf("tick %d: expected one pod with one runner", view.Tick)
		}
		cs := pods[0].Status.ContainerStatuses[0]
		checkRunnerReadiness(t, pods[0], view.Tick != 2 && view.Tick != 4, metav1.NewTime(view.Now))
		switch view.Tick {
		case 2:
			if cs.Ready || cs.State.Running == nil || cs.RestartCount != 1 {
				t.Fatalf("the restarted runner must start before it serves: %+v", cs)
			}
		case 4:
			exit = cs.LastTerminationState
			if cs.Ready || cs.State.Waiting == nil || cs.State.Waiting.Reason != "CrashLoopBackOff" || cs.RestartCount != 1 || exit.Terminated == nil {
				t.Fatalf("expected the restarted runner's exit and backoff, got %+v", cs)
			}
			last := exit.Terminated
			if !last.StartedAt.Time.Equal(view.Now.Add(-35*time.Second)) || !last.FinishedAt.Time.Equal(view.Now) || last.Reason != "Error" || last.ExitCode != 1 {
				t.Errorf("expected 15 seconds of startup and 20 seconds serving: %+v", last)
			}
		case 5:
			if !cs.Ready || cs.State.Running == nil || cs.State.Waiting != nil || cs.RestartCount != 2 || !apiequality.Semantic.DeepEqual(cs.LastTerminationState, exit) {
				t.Errorf("expected a running, ready runner with two restarts and the same exit, got %+v", cs)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestCanaryCrashReportsTheCodeOfTheRunThatEnded(t *testing.T) {
	const event = "pod.canaryCrashed[primary]: {component: engine, index: 0"
	for _, tc := range []struct {
		detail, reason string
		code           int32
	}{
		{", reason: Completed, exitCode: 0", "Completed", 0},
		{", reason: OOMKilled, exitCode: 137", "OOMKilled", 137},
	} {
		walk := strings.Replace(crashAfterServing, event+"}", event+tc.detail+"}", 1)
		_, err := runWalk(t, walk, func(view TickView) {
			if view.Tick != 4 {
				return
			}
			cs := view.Pods[v1beta1.EngineComponent][0].Status.ContainerStatuses[0]
			last := cs.LastTerminationState.Terminated
			if cs.State.Waiting == nil || last == nil || last.Reason != tc.reason || last.ExitCode != tc.code {
				t.Errorf("expected %s with code %d during backoff, got %+v", tc.reason, tc.code, cs)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	walk := strings.Replace(crashAfterServing, event+"}", event+", reason: StartError}", 1)
	if _, err := runWalk(t, walk, nil); err == nil || !strings.Contains(err.Error(), "no running process") {
		t.Fatalf("a run that served cannot report a failed start, got %v", err)
	}
}

// runnerRestartsWalk stages three exits of one engine runner: a wait that
// lasts two ticks, a wait that the Ready event ends, and an exit with its
// restart in one tick.
const runnerRestartsWalk = `scenario: runner-restarts
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff}
  - tick: 3
    events: [{clock.advance: 5s}]
  - tick: 4
    events:
      - clock.advance: 5s
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
  - tick: 5
    events: [{clock.advance: 15s}]
  - tick: 6
    events:
      - clock.advance: 5s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff}
  - tick: 7
    events:
      - clock.advance: 10s
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 8
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
`

func TestRunnerRestartsOnTheSamePod(t *testing.T) {
	ctx := context.Background()
	s, err := Parse([]byte(runnerRestartsWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	pods, err := d.memberPods(ctx, d.members[v1beta1.EngineComponent])
	if err != nil || len(pods.Items) != 1 {
		t.Fatalf("expected one engine pod, got %+v, %v", pods, err)
	}
	bound := &pods.Items[0]
	bound.Spec.NodeName = "node-a"
	if err := d.cluster.cli.Update(ctx, bound); err != nil {
		t.Fatal(err)
	}

	at := func(seconds int) metav1.Time {
		return metav1.NewTime(d.opts.Start.Add(time.Duration(seconds) * time.Second))
	}
	for i, want := range []struct {
		ready                       bool
		restarts                    int32
		readyChanged, started       int
		previousStart, previousExit int
	}{
		{true, 0, 0, 0, 0, 0},
		{false, 0, 20, 0, 0, 20},
		{false, 0, 20, 0, 0, 20},
		{true, 1, 30, 30, 0, 20},
		{true, 1, 30, 30, 0, 20},
		{false, 1, 50, 0, 30, 50},
		{true, 2, 60, 60, 30, 50},
		{true, 3, 80, 80, 60, 80},
	} {
		tick := s.Timeline[i]
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatalf("tick %d: %v", tick.Tick, err)
		}
		var pod corev1.Pod
		if err := d.cluster.cli.Get(ctx, client.ObjectKeyFromObject(bound), &pod); err != nil {
			t.Fatal(err)
		}
		if pod.UID == "" || pod.UID != bound.UID || pod.Spec.NodeName != bound.Spec.NodeName || pod.Status.Phase != corev1.PodRunning {
			t.Fatalf("tick %d: pod %s uid=%q node=%q phase=%s", tick.Tick, pod.Name, pod.UID, pod.Spec.NodeName, pod.Status.Phase)
		}
		runner := corev1.ContainerStatus{Name: constants.MainContainerName, Image: bound.Spec.Containers[0].Image, RestartCount: want.restarts, Ready: want.ready}
		if want.ready {
			runner.State.Running = &corev1.ContainerStateRunning{StartedAt: at(want.started)}
		} else {
			runner.State.Waiting = &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}
		}
		if want.previousExit > 0 {
			runner.LastTerminationState.Terminated = &corev1.ContainerStateTerminated{
				Reason: "Error", ExitCode: 1, StartedAt: at(want.previousStart), FinishedAt: at(want.previousExit),
			}
		}
		if !apiequality.Semantic.DeepEqual(pod.Status.ContainerStatuses, []corev1.ContainerStatus{runner}) {
			t.Errorf("tick %d: runner = %+v, want %+v", tick.Tick, pod.Status.ContainerStatuses, runner)
		}
		checkRunnerReadiness(t, &pod, want.ready, at(want.readyChanged))
	}
}

const failedStartWalk = `scenario: failed-start-then-fix
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, image: registry.example.com/runner:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runner:v2, env: [{name: RUN_MODE, value: test}]}
      - member.surgePodCreated: {component: engine, index: 0}
      - pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff, reason: StartError, exitMessage: executable missing}
`

func TestFailedStartAndRecoveryOnAnOlderPod(t *testing.T) {
	const fix = `  - tick: 3
    events:
      - clock.advance: 10s
      - spec.revision[new]: {component: engine, image: registry.example.com/runner:v1, annotations: {example.com/release: three}, env: []}
      - pod.canaryRestarted[primary]: {component: engine, index: 0, ordinal: 1, waiting: CrashLoopBackOff, reason: StartError, exitMessage: executable missing}
  - tick: 4
    events:
      - clock.advance: 10s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, ordinal: 1, ready: false}
  - tick: 5
    events:
      - clock.advance: 15s
      - member.readyOnTarget: {component: engine, index: 0, ordinal: 1}
  - tick: 6
    events:
      - ir.converged: {component: engine}
`
	var revisions []string
	var bad *corev1.Pod
	var exit corev1.ContainerState
	trace, err := runWalk(t, failedStartWalk+fix, func(v TickView) {
		ir := v.Replicas[v1beta1.EngineComponent]
		pods := v.Pods[v1beta1.EngineComponent]
		revisions = append(revisions, ir.Status.UpdateRevision)
		if v.Tick == 1 {
			return
		}
		if v.Tick >= 3 {
			const annotation = "example.com/release"
			if revisions[2] == revisions[0] || revisions[2] == revisions[1] ||
				v.Service.Spec.Engine.Annotations[annotation] != "three" || ir.Spec.Runners[0].Template.Annotations[annotation] != "three" {
				t.Fatalf("the fix did not reach the component template on its own revision: %v", revisions)
			}
		}
		if v.Tick == 6 {
			checkFixedRunner(t, v, revisions[2], bad)
			return
		}
		if len(pods) != 2 {
			t.Fatalf("tick %d: expected the old and new pods, got %d", v.Tick, len(pods))
		}
		pod := pods[1]
		if v.Tick == 2 {
			bad = pod.DeepCopy()
		}
		if pod.UID == "" || pod.UID != bad.UID || pod.Name != bad.Name || pod.Annotations["example.com/release"] != "" ||
			pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(revisions[1]) ||
			pod.Spec.Containers[0].Image != "registry.example.com/runner:v2" {
			t.Fatalf("tick %d: wrong pod for the observation: %s %s %v", v.Tick, pod.Name, pod.UID, pod.Labels)
		}
		cs := pod.Status.ContainerStatuses[0]
		if cs.Name != pod.Spec.Containers[0].Name || cs.Name != constants.MainContainerName ||
			!slices.Contains(pod.Spec.Containers[0].Env, corev1.EnvVar{Name: "RUN_MODE", Value: "test"}) {
			t.Fatalf("the reported runner differs from its declared template: %+v", pod.Spec.Containers[0])
		}
		if v.Tick <= 3 {
			checkFailedRunnerStart(t, v, pod)
			exit = cs.LastTerminationState
			return
		}
		if cs.State.Running == nil || cs.Ready != (v.Tick == 5) || cs.RestartCount != 2 || !apiequality.Semantic.DeepEqual(cs.LastTerminationState, exit) {
			t.Errorf("tick %d: expected recovery on the same pod with its exit, got %+v", v.Tick, cs)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(trace, "tick=3 apply pod.canaryRestarted[primary] component=engine index=0 revision=registry.example.com/runner:v2") {
		t.Errorf("the failed start should name the older pod's revision:\n%s", trace)
	}
}

func checkFailedRunnerStart(t *testing.T, v TickView, pod *corev1.Pod) {
	t.Helper()
	cs := pod.Status.ContainerStatuses[0]
	if pod.Status.Phase != corev1.PodRunning || cs.Ready || cs.State.Waiting == nil ||
		cs.State.Waiting.Reason != "CrashLoopBackOff" || cs.RestartCount != int32(v.Tick-2) {
		t.Fatalf("tick %d: unexpected runner status: %+v", v.Tick, cs)
	}
	last := cs.LastTerminationState.Terminated
	if last == nil || last.ExitCode != 128 || last.Reason != "StartError" || last.Message != "executable missing" ||
		last.StartedAt.Unix() != 0 || !last.FinishedAt.Time.Equal(v.Now) {
		t.Fatalf("tick %d: unexpected last exit: %+v", v.Tick, last)
	}
}

func checkFixedRunner(t *testing.T, v TickView, revision string, failed *corev1.Pod) {
	t.Helper()
	pods := v.Pods[v1beta1.EngineComponent]
	if len(pods) != 1 || v.Replicas[v1beta1.EngineComponent].Status.CurrentRevision != revision {
		t.Fatalf("expected one pod serving revision %s, got %v", revision, pods)
	}
	pod := pods[0]
	runner := pod.Spec.Containers[0]
	if pod.UID == failed.UID || pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(revision) ||
		pod.Annotations["example.com/release"] != "three" || runner.Image != "registry.example.com/runner:v1" ||
		slices.ContainsFunc(runner.Env, func(e corev1.EnvVar) bool { return e.Name == "RUN_MODE" }) {
		t.Fatalf("unexpected pod on the fixed revision: %+v", pod)
	}
}

func TestRunnerRefusesImpossibleObservations(t *testing.T) {
	for _, tc := range []struct{ name, event, why string }{
		{"absent pod", "pod.canaryRestarted[primary]: {component: engine, index: 0, ordinal: 3}", "no pod at ordinal"},
		{"absent ready pod", "member.readyOnTarget: {component: engine, index: 0, ordinal: 3}", "no pod at ordinal"},
		{"unnamed Instance", "member.readyOnTarget: {component: engine, ordinal: 0}", "needs an Instance index"},
		{"ready while waiting", "pod.canaryRestarted[primary]: {component: engine, index: 0, ready: true, waiting: CrashLoopBackOff}", "cannot be Ready while waiting"},
		{"another exit while waiting", "pod.canaryCrashed[primary]: {component: engine, index: 0}", "waiting"},
		{"no second run", "pod.canaryCrashed[primary]: {component: engine, index: 0, ordinal: 0}", "stage pod.canaryRestarted"},
		{"unstarted process", "pod.canaryRestarted[primary]: {component: engine, index: 0, reason: Error}", "no running process"},
		{"closed serving gate", "pod.canaryRestarted[primary]: {component: engine, index: 0}", "serving gate is closed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := failedStartWalk + "  - tick: 3\n    events:\n      - clock.advance: 10s\n      - " + tc.event + "\n"
			_, err := runWalk(t, input, nil)
			if err == nil || !strings.Contains(err.Error(), tc.why) {
				t.Fatalf("expected %q, got %v", tc.why, err)
			}
		})
	}
}

func TestCanaryCrashRequiresTwoRunsAfterServiceBegins(t *testing.T) {
	const prefix = `scenario: crash-times
cells: ["run/example-cell"]
initial:
  service: {containerName: ome-container, components: {engine: {replicas: 1, image: runner:v1}}}
timeline:
  - tick: 1
    events:
`
	const restart = "      - pod.canaryRestarted[primary]: {component: engine, index: 0}\n"
	const crash = "      - pod.canaryCrashed[primary]: {component: engine, index: 0}\n"
	const advance = "      - clock.advance: 1s\n"
	for _, tc := range []struct{ events, why string }{
		{restart + advance + crash, "serve this revision"},
		{advance + restart + crash, "advance the clock"},
	} {
		_, err := runWalk(t, prefix+tc.events, nil)
		if err == nil || !strings.Contains(err.Error(), tc.why) {
			t.Errorf("expected %q, got %v", tc.why, err)
		}
	}
}

func TestRunnerEventsNeedTheRunnerTheCanaryReads(t *testing.T) {
	const prefix = `scenario: unread-runner
cells: ["run/example-cell"]
initial:
  service: {components: {engine: {replicas: 1, image: runner:v1}}}
timeline:
  - tick: 1
    events:
`
	for _, event := range []string{"pod.canaryRestarted[primary]", "pod.canaryCrashed[primary]"} {
		_, err := runWalk(t, prefix+"      - "+event+": {component: engine, index: 0}\n", nil)
		if err == nil || !strings.Contains(err.Error(), "set initial.service.containerName") {
			t.Errorf("%s: expected the event to ask for the runner's name, got %v", event, err)
		}
	}
}

func TestCapacityObservationKeepsTheRunningContainer(t *testing.T) {
	version := &memberVersion{}
	since := metav1.NewTime(time.Unix(100, 0))
	status := corev1.ContainerStatus{
		RestartCount:         1,
		State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: since}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, FinishedAt: since}},
	}
	m := member{pods: []podState{{index: 1, version: version, runner: status}}}
	row := rowState{index: 1, running: version}
	pod := m.readyPod(row)
	if !apiequality.Semantic.DeepEqual(pod.runner, status) {
		t.Errorf("the serving pod lost its running container or its last exit: got %+v, want %+v", pod.runner, status)
	}
	prior := &memberVersion{annotations: map[string]string{"release": "one"}}
	m.pods[0].patchFrom = prior
	pod = m.readyPod(row)
	if pod.patchFrom != prior || !apiequality.Semantic.DeepEqual(pod.runner, status) {
		t.Error("a capacity observation must keep the pod's pending annotation patch and its last run")
	}
	row.rebuilds++
	pod = m.readyPod(row)
	if pod.rebuilds != row.rebuilds || pod.patchFrom != nil || !apiequality.Semantic.DeepEqual(pod.runner, corev1.ContainerStatus{}) {
		t.Error("a new pod on the same revision must start with its own runner history")
	}
}

func TestRebuiltPodWaitsForItsFirstStart(t *testing.T) {
	const waiting = "member.surgePodCreated: {component: engine, index: 0, containerWaiting: ContainerCreating}"
	views := recreateViews(t, withRecreateTicks(recreateWalk, []string{recreateStart, oldEngineGone}, []string{waiting}, []string{engineReady}))
	old := requirePodSet(t, views[1], firstEnginePod, 1)
	pending := requirePodSet(t, views[3], old.Name, 2)
	cs := pending.Status.ContainerStatuses[0]
	if pending.UID == old.UID || pending.Status.Phase != corev1.PodPending || cs.State.Waiting == nil || cs.State.Waiting.Reason != "ContainerCreating" {
		t.Fatalf("replacement %s has phase %s and runner state %+v", pending.UID, pending.Status.Phase, cs.State)
	}
	ready := requirePodSet(t, views[4], old.Name, 2)
	cs = ready.Status.ContainerStatuses[0]
	if ready.UID != pending.UID || !cs.Ready || cs.RestartCount != 0 || cs.State.Running == nil || !cs.State.Running.StartedAt.Time.Equal(views[4].Now) {
		t.Errorf("first run on replacement %s has status %+v", ready.UID, cs)
	}
}

// A restart that states the code keeps it on the last termination: a
// shell that receives TERM during startup exits 0 beside reason
// Completed, and a restart that states no code keeps the default.
func TestCanaryRestartedKeepsTheStatedExitCode(t *testing.T) {
	const walk = `scenario: stated-exit-code
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, ready: false}
  - tick: 3
    events:
      - clock.advance: 15s
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 4
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff, reason: Completed, exitCode: 0}
`
	_, err := runWalk(t, walk, func(view TickView) {
		pods := view.Pods[v1beta1.EngineComponent]
		if len(pods) != 1 || len(pods[0].Status.ContainerStatuses) != 1 {
			t.Fatalf("tick %d: expected one pod with one runner", view.Tick)
		}
		last := pods[0].Status.ContainerStatuses[0].LastTerminationState.Terminated
		switch view.Tick {
		case 2:
			if last == nil || last.Reason != "Error" || last.ExitCode != 1 {
				t.Errorf("a restart that states no code should keep the default, got %+v", last)
			}
		case 4:
			if last == nil || last.Reason != "Completed" || last.ExitCode != 0 {
				t.Errorf("a restart that states 0 should keep the clean exit, got %+v", last)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A code outside the range a process returns, or any code beside a
// failed start that never ran, is refused.
func TestCanaryRestartedRefusesAnImpossibleExitCode(t *testing.T) {
	const prefix = `scenario: refused-exit-code
cells: ["run/example-cell"]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 20s
      - pod.canaryRestarted[primary]: {component: engine, index: 0, ready: false}
  - tick: 3
    events:
      - clock.advance: 15s
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 4
    events:
      - clock.advance: 20s
      - `
	for _, tc := range []struct{ name, event, why string }{
		{"code outside range", "pod.canaryRestarted[primary]: {component: engine, index: 0, reason: Completed, exitCode: 300, ready: false}", "outside the 0 to 255"},
		{"code without reason", "pod.canaryRestarted[primary]: {component: engine, index: 0, exitCode: 0, ready: false}", "needs the reason"},
		{"code with failed start", "pod.canaryRestarted[primary]: {component: engine, index: 0, waiting: CrashLoopBackOff, reason: StartError, exitCode: 0}", "never ran"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runWalk(t, prefix+tc.event+"\n", nil)
			if err == nil || !strings.Contains(err.Error(), tc.why) {
				t.Fatalf("expected %q, got %v", tc.why, err)
			}
		})
	}
}

func TestCanaryRestartCannotGiveAWaitingRunnerAnotherExit(t *testing.T) {
	for _, detail := range []string{"exitCode: 0", "reason: Completed, exitCode: 0"} {
		ev := "pod.canaryRestarted[primary]: {component: engine, index: 0"
		walk := strings.Replace(runnerRestartsWalk, ev+"}", ev+", "+detail+"}", 1)
		_, err := runWalk(t, walk, nil)
		if err == nil {
			t.Errorf("resume after backoff accepted a second exit with %s", detail)
		}
	}
}

// The current rollout determines which instances a scale request adds or removes.

// scaleUnderAPushWalk pushes version 2 on four engine Instances and rolls
// Instance 3, the highest index, onto it. Instances 0, 1 and 2 still run
// version 1.
const scaleUnderAPushWalk = `scenario: scale-under-a-push
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 4, image: registry.example.com/runtime:v1}
    groups:
      - components: [engine]
        rollingUpdate: {}
  config: {requeue: 10s}
timeline:
  - tick: 1
    note: settled
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 3}
      - member.readyOnTarget: {component: engine, index: 3}
      - member.oldPodsGone: {component: engine, index: 3}
`

// scaledTo adds one tick per count to a walk, each scaling the engine to
// that count.
func scaledTo(walk string, first int, counts ...int) string {
	current := 4
	for i, count := range counts {
		variant := "down"
		if count > current {
			variant = "up"
		}
		walk += fmt.Sprintf("  - tick: %d\n    events:\n      - spec.replicas[%s]: {component: engine, to: %d}\n", first+i, variant, count)
		current = count
	}
	return walk
}

// engineRows lists the engine's published rows as index@version, in the
// order the replica carries them: v1 for a row on the current revision, v2
// for a row on the pushed one, and none for a row that runs no revision yet.
func engineRows(t *testing.T, view TickView) string {
	t.Helper()
	ir := view.Replicas[v1beta1.EngineComponent]
	if ir == nil {
		t.Fatal("the engine replica is missing from the view")
	}
	rows := make([]string, 0, len(ir.Status.InstanceStatuses))
	for _, row := range ir.Status.InstanceStatuses {
		version := "another"
		switch row.RunningRevision {
		case "":
			version = "none"
		case ir.Status.CurrentRevision:
			version = "v1"
		case ir.Status.UpdateRevision:
			version = "v2"
		}
		rows = append(rows, fmt.Sprintf("%d@%s", row.Index, version))
	}
	return strings.Join(rows, " ")
}

// A scale-down under a push removes an Instance the push has not moved.
// Four engines, the highest index on version 2, scaled to three: Instance 2
// leaves, the highest one still on version 1, and Instance 3 keeps serving
// version 2 from its pod. The engine's planner decides it, so the replay
// shows what the cluster shows.
func TestAScaleDownRemovesAnInstanceThePushHasNotMoved(t *testing.T) {
	view := lastTick(t, scaledTo(scaleUnderAPushWalk, 4, 3))
	if got, want := engineRows(t, view), "0@v1 1@v1 3@v2"; got != want {
		t.Fatalf("engine rows after the scale to three = %q, want %q: the scale must remove an Instance on version 1, not the one the push moved", got, want)
	}
	pods := enginePods(view)
	want := []string{"svc-a-engine-0-default-0", "svc-a-engine-1-default-0", "svc-a-engine-3-default-1"}
	if got := podNames(pods); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("engine pods after the scale to three = %v, want %v", got, want)
	}
	if !isReady(pods["svc-a-engine-3-default-1"]) {
		t.Errorf("the version 2 pod of Instance 3 is not Ready after the scale")
	}
}

// A scale-down below the count the push has not moved ends the version 1
// side: scaled to one, the Instance on version 2 is the one that stays.
func TestAScaleDownToOneKeepsTheInstanceOnTheNewVersion(t *testing.T) {
	view := lastTick(t, scaledTo(scaleUnderAPushWalk, 4, 1))
	if got, want := engineRows(t, view), "3@v2"; got != want {
		t.Fatalf("engine rows after the scale to one = %q, want %q", got, want)
	}
}

// A scale-down under a push whose retry record counts a failure removes the
// Instances on the failing version first. Four engines, Instance 3 on
// version 2; then the replacement of Instance 0 never starts and its attempt
// ends. Scaled to two, Instance 0 and Instance 3 leave, and the two healthy
// Instances on version 1 stay. The planner reads the member's retry record
// to rank them so.
func TestAScaleDownOnAFailingVersionRemovesItsInstancesFirst(t *testing.T) {
	walk := scaleUnderAPushWalk + `  - tick: 4
    events:
      - member.surgePodCreated: {component: engine, index: 0}
      - member.surgeFailed: {component: engine, index: 0}
`
	view := lastTick(t, scaledTo(walk, 5, 2))
	if got, want := engineRows(t, view), "1@v1 2@v1"; got != want {
		t.Fatalf("engine rows after the scale to two = %q, want %q: the Instance whose attempt ended and the Instance on the failing version leave before a healthy one", got, want)
	}
}

// A scale-up fills the lowest free index, as the engine's planner does:
// after Instance 2 left, the next Instance is Instance 2 again, a Create
// attempt that runs no revision until its pod is Ready.
func TestAScaleUpFillsTheLowestFreeIndex(t *testing.T) {
	view := lastTick(t, scaledTo(scaleUnderAPushWalk, 4, 3, 4))
	if got, want := engineRows(t, view), "0@v1 1@v1 3@v2 2@none"; got != want {
		t.Fatalf("engine rows after the scale back to four = %q, want %q", got, want)
	}
}

// With no push in flight every Instance ranks alike, and the highest index
// leaves first.
func TestAScaleDownAtRestRemovesTheHighestIndex(t *testing.T) {
	settled := strings.SplitAfter(scaleUnderAPushWalk, "    note: settled\n")[0]
	view := lastTick(t, scaledTo(settled, 2, 2))
	if got, want := engineRows(t, view), "0@v1 1@v1"; got != want {
		t.Fatalf("engine rows after the scale to two at rest = %q, want %q", got, want)
	}
}

// engineVersions counts the engine's published rows by the image their
// running revision renders, as "v1=<n> v2=<n>". A pod's revision label
// names the image its revision renders.
func engineVersions(t *testing.T, view TickView) string {
	t.Helper()
	ir := view.Replicas[v1beta1.EngineComponent]
	if ir == nil {
		t.Fatal("the engine replica is missing from the view")
	}
	images := map[string]string{}
	for _, pod := range view.Pods[v1beta1.EngineComponent] {
		images[pod.Labels[query.LabelRevisionHash]] = pod.Spec.Containers[0].Image
	}
	counts := map[string]int{}
	for _, row := range ir.Status.InstanceStatuses {
		counts[images[query.RevisionFromName(row.RunningRevision).Hash()]]++
	}
	return fmt.Sprintf("v1=%d v2=%d", counts["registry.example.com/runtime:v1"], counts["registry.example.com/runtime:v2"])
}

// A scale-down while a rollback stands removes the Instances on the version
// the rollback leaves. Eight engines stand at a 50 percent step, four on
// each version, and the operator rolls back. One pass later the count drops
// to four: the four version 2 engines leave and version 1 keeps serving.
// The planner must hear that the rollout heads for version 1. Told the
// pushed version instead, it removes the four version 1 engines.
func TestAScaleDownUnderARollbackRemovesTheVersionRolledBackFrom(t *testing.T) {
	if got, want := engineVersions(t, lastTick(t, scaleUnderARollbackWalk)), "v1=4 v2=4"; got != want {
		t.Fatalf("engine rows when the rollback is asked = %q, want %q: the walk must hold both versions at the scale", got, want)
	}
	walk := scaleUnderARollbackWalk + "  - tick: 6\n    events:\n      - spec.replicas[down]: {component: engine, to: 4}\n"
	if got, want := engineVersions(t, lastTick(t, walk)), "v1=4 v2=0"; got != want {
		t.Fatalf("engine rows after the scale to four under the rollback = %q, want %q: the scale must remove the engines on the version the rollback leaves", got, want)
	}
}

// gangPushWalk pushes version 2 on two engine gangs. Gang 0 builds its
// replacement gang at the free index 2, the replacement never starts, and
// the third attempt ends with the retry record Held.
const gangPushWalk = `scenario: scale-after-a-failed-gang-surge
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
    groups:
      - components: [engine]
        rollingUpdate: {}
  config: {requeue: 10s}
timeline:
  - tick: 1
    note: settled
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 0, replacement: 2}
  - tick: 4
    events:
      - member.surgeFailed: {component: engine, index: 0, reason: ImagePullBackOff}
      - member.held[set]: {component: engine, attempts: 3}
`

// A gang surge that fails is given up whole, as the engine gives it up. The
// replacement gang's row and pod leave, and gang 0 reads Ready on version 1
// with no target and no operation, beside the reason the attempt ended on.
func TestAFailedGangSurgeIsGivenUp(t *testing.T) {
	view := lastTick(t, gangPushWalk)
	if got, want := engineRows(t, view), "0@v1 1@v1"; got != want {
		t.Fatalf("engine rows after the failed gang surge = %q, want %q: the replacement's row must leave", got, want)
	}
	row := view.Replicas[v1beta1.EngineComponent].Status.InstanceStatuses[0]
	if row.Phase != v1beta1.OMENativeInstanceReady || row.TargetRevision != "" || row.Operation != nil {
		t.Errorf("gang 0 reads phase=%s target=%q operation=%v, want Ready with no target and no operation", row.Phase, row.TargetRevision, row.Operation)
	}
	if row.LastFailure == nil || row.LastFailure.Reason != "ImagePullBackOff" {
		t.Errorf("gang 0 carries the failure %v, want the reason ImagePullBackOff", row.LastFailure)
	}
	want := []string{"svc-a-engine-0-default-0", "svc-a-engine-1-default-0"}
	if got := podNames(enginePods(view)); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("engine pods after the failed gang surge = %v, want %v: the replacement's pod must leave", got, want)
	}
}

// A scale-down after a failed gang surge removes the highest index. Two
// gangs, the surge of gang 0 failed three times and the retries stopped,
// scaled to one: both gangs read Ready on version 1, so gang 1 leaves and
// gang 0 stays, as the engine's planner ranks rows that read alike.
func TestAScaleDownAfterAFailedGangSurgeRemovesTheHighestIndex(t *testing.T) {
	view := lastTick(t, scaledTo(gangPushWalk, 5, 1))
	if got, want := engineRows(t, view), "0@v1"; got != want {
		t.Fatalf("engine rows after the scale to one = %q, want %q: a gang set back to Ready ranks with the healthy gang, and the highest index leaves", got, want)
	}
}

func TestDelayedScaleDownReadsThePodsAtTheReplicaPass(t *testing.T) {
	const walk = `scenario: delayed-engine-scale-down
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
timeline:
  - tick: 1
  - tick: 2
    events:
      - ir.stale: {component: engine, lag: status}
      - spec.replicas[down]: {component: engine, to: 1}
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 3
    events:
      - replica.scale: {component: engine, to: 1}
`
	_, err := runWalk(t, walk, func(v TickView) {
		switch v.Tick {
		case 2:
			if got := engineRows(t, v); got != "0@v1 1@v1" {
				t.Errorf("the service must see both published groups when it writes the count, got %q", got)
			}
		case 3:
			if got := engineRows(t, v); got != "1@v1" {
				t.Errorf("the replica must keep the group whose pod still serves, got %q", got)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A stopped kubelet keeps its last container reports while the service updates its pods.

func TestStoppedKubeletChangesOnlyPodReady(t *testing.T) {
	const ticks = `  - tick: 2
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 1}
  - tick: 3
    events:
      - clock.advance: 20s
      - member.capacityLost[oldRevision]: {component: engine, index: 1, kubeletStopped: true}
  - tick: 4
    events:
      - clock.advance: 10s
      - member.capacityLost[oldRevision]: {component: engine, index: 1, kubeletStopped: true}
  - tick: 5
    events:
      - clock.advance: 5s
      - ctrl.resync
  - tick: 6
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: engine, index: 1}
`
	ctx := t.Context()
	walk := strings.Replace(stablePodBackWalk, "  service:\n", "  service:\n    containerName: ome-container\n", 1)
	walk = strings.Replace(walk, "timeline:", "  replicas:\n    engine: {nodeName: node-b, podNodes: {"+brokenEnginePod+": [node-a]}}\ntimeline:", 1)
	s, err := Parse([]byte(walk+ticks), Vocabulary{})
	require.NoError(t, err)
	var view TickView
	d, err := newDriver(ctx, s, Options{Observer: func(v TickView) { view = v }})
	require.NoError(t, err)

	var original, peer *corev1.Pod
	var changed metav1.Time
	for _, tick := range s.Timeline {
		require.NoError(t, d.runTick(ctx, tick))
		pods := enginePods(view)
		pod := pods[brokenEnginePod]
		require.NotNil(t, pod)
		if tick.Tick < 2 {
			continue
		}
		if tick.Tick == 2 {
			original, peer = pod.DeepCopy(), view.Pods[v1beta1.EngineComponent][0].DeepCopy()
			require.NotEmpty(t, original.UID)
			require.Equal(t, "node-a", original.Spec.NodeName)
			require.Equal(t, "node-b", peer.Spec.NodeName)
			require.Positive(t, original.Status.ContainerStatuses[0].RestartCount)
			require.NotNil(t, original.Status.ContainerStatuses[0].LastTerminationState.Terminated)
		}
		want := original.DeepCopy()
		up := tick.Tick == 2 || tick.Tick == 6
		if tick.Tick == 3 || tick.Tick == 6 {
			changed = metav1.NewTime(view.Now)
		}
		for i := range want.Status.Conditions {
			c := &want.Status.Conditions[i]
			if c.Type == corev1.PodReady && tick.Tick > 2 {
				c.LastTransitionTime = changed
				if !up {
					c.Status = corev1.ConditionFalse
				}
			}
		}
		require.Equal(t, want.UID, pod.UID)
		require.Equal(t, want.Spec, pod.Spec)
		require.Equal(t, want.Labels, pod.Labels)
		require.Truef(t, apiequality.Semantic.DeepEqual(want.Status, pod.Status), "tick %d: want %+v, got %+v", tick.Tick, want.Status, pod.Status)
		require.Equal(t, peer.UID, pods[peer.Name].UID)
		require.Equal(t, peer.Status, pods[peer.Name].Status)
		checkStoppedPodCounts(t, d, view, pod, up)
	}
}

func checkStoppedPodCounts(t *testing.T, d *driver, view TickView, pod *corev1.Pod, up bool) {
	t.Helper()
	wantServing := int32(0)
	if up {
		wantServing = 1
	}
	one := []*corev1.Pod{pod}
	require.Equal(t, int32(1), status.CountReadyPods(one))
	require.Equal(t, wantServing, status.CountServingPods(one))
	require.Equal(t, up, coordination.PodReadyAndServing(pod))
	row := engineRow(t, view, 1)
	require.Equal(t, v1beta1.OMENativeInstanceReady, row.Phase)
	require.Nil(t, row.Operation)
	require.Equal(t, int32(1), row.PodCount)
	require.Equal(t, wantServing, row.ServingPodCount)
	require.Equal(t, wantServing, row.AvailablePodCount)
	replica := view.Replicas[v1beta1.EngineComponent].Status
	require.Equal(t, int32(3), replica.ReadyReplicas)
	require.Equal(t, int32(3), replica.UpdatedReadyReplicas)
	require.Equal(t, 2+wantServing, replica.AvailableReplicas)
	require.Equal(t, 2+wantServing, replica.ServingReplicas)

	var lists discoveryv1.EndpointSliceList
	require.NoError(t, d.cluster.cli.List(t.Context(), &lists))
	var names []string
	for _, list := range lists.Items {
		if !routedEngineEndpoints(d, list) {
			continue
		}
		for _, ep := range list.Endpoints {
			if ep.TargetRef != nil && ep.Conditions.Ready != nil && *ep.Conditions.Ready {
				names = append(names, ep.TargetRef.Name)
			}
		}
	}
	require.Len(t, names, int(2+wantServing))
	if up {
		require.Contains(t, names, pod.Name)
	} else {
		require.NotContains(t, names, pod.Name)
	}
}

func TestStoppedKubeletPreservesFalseReports(t *testing.T) {
	const walk = `scenario: kubelet-stops-between-reports
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
  replicas:
    engine:
      nodeName: node-a
      pods:
        - {index: 0, ready: false, serving: true}
        - {index: 1, ready: true, serving: false}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 20s
      - member.capacityLost: {component: engine, kubeletStopped: true}
`
	var before []*corev1.Pod
	_, err := runWalk(t, walk, func(v TickView) {
		pods := v.Pods[v1beta1.EngineComponent]
		require.Len(t, pods, 2)
		if v.Tick == 1 {
			before = pods
			return
		}
		for i, pod := range pods {
			want := before[i].DeepCopy()
			for j := range want.Status.Conditions {
				c := &want.Status.Conditions[j]
				if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
					c.Status, c.LastTransitionTime = corev1.ConditionFalse, metav1.NewTime(v.Now)
				}
			}
			require.Equal(t, want.UID, pod.UID)
			require.Truef(t, apiequality.Semantic.DeepEqual(want.Status, pod.Status), "pod %s: want %+v, got %+v", pod.Name, want.Status, pod.Status)
		}
	})
	require.NoError(t, err)
}

func TestStoppedKubeletOnOneGangPod(t *testing.T) {
	for _, tc := range []struct {
		runner  string
		ordinal int
		serving int32
	}{
		{"leader", 0, 0},
		{"worker", 1, 3},
	} {
		t.Run(tc.runner, func(t *testing.T) {
			name := fmt.Sprintf("svc-a-engine-1-%s-%d", tc.runner, tc.ordinal)
			seed := strings.Replace(gangWalk, "  config:", "  replicas:\n    engine: {nodeName: node-b, podNodes: {"+name+": [node-a]}}\n    decoder: {nodeName: node-b}\n  config:", 1)
			walk := seed + fmt.Sprintf(`  - tick: 2
    events:
      - clock.advance: 5s
      - member.capacityLost: {component: engine, index: 1, runner: %s, ordinal: %d, kubeletStopped: true}
  - tick: 3
    events: [{clock.advance: 5s}, {ctrl.resync: {}}]
  - tick: 4
    events: [{member.readyOnTarget: {component: engine, index: 1}}]
`, tc.runner, tc.ordinal)
			var original map[string]*corev1.Pod
			runGangTicks(t, walk, func(d *driver, tick int) {
				pods := gangWalkPods(t, d)
				checkGangEndpoints(t, d, pods)
				if tick == 1 {
					original = pods
					return
				}
				for other, peer := range original {
					if other != name {
						require.Equal(t, peer, pods[other])
					}
				}
				pod := pods[name]
				require.Equal(t, original[name].UID, pod.UID)
				require.Equal(t, original[name].Status.ContainerStatuses, pod.Status.ContainerStatuses)
				require.True(t, podreadiness.IsServing(pod))
				require.Equal(t, tick == 4, podreadiness.IsPodReady(pod))
				row, replica := engineGangRow(t, d, 1)
				require.Equal(t, int32(2), replica.ReadyReplicas)
				require.Equal(t, int32(2), replica.UpdatedReadyReplicas)
				require.Equal(t, v1beta1.OMENativeInstanceReady, row.Phase)
				if tick == 4 {
					checkGangRow(t, d, 4, 4, 4)
					return
				}
				require.Equal(t, int32(3), row.AvailablePodCount)
				require.Equal(t, tc.serving, row.ServingPodCount)
			})
		})
	}
}

func TestStoppedKubeletRequiresAPodThatStillExists(t *testing.T) {
	const push = "      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}\n"
	for _, tc := range []struct{ name, prior, args, reason string }{
		{"gone", "", ", index: 1, gone: true", "leaves its pod in the API"},
		{"missing Instance", "", ", index: 7", "no row 7"},
		{"revision without pods", push, "", "no pod on that revision"},
		{"Instance without a target pod", push, ", index: 1", "has no pod on that revision"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := stablePodBackWalk + "  - tick: 2\n    events:\n" + tc.prior +
				"      - member.capacityLost: {component: engine, kubeletStopped: true" + tc.args + "}\n"
			_, err := runWalk(t, walk, nil)
			require.ErrorContains(t, err, tc.reason)
		})
	}
}

func TestIdleServiceReadsTheResetAnnotation(t *testing.T) {
	for _, tc := range []struct{ name, annotations, want string }{
		{"absent", "", "false"},
		{"present and empty", "    annotations: {" + constants.ResetInstancesAnnotationKey + ": \"\"}\n", "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := strings.Replace(stablePodBackWalk, "  service:\n", "  service:\n"+tc.annotations, 1) +
				"  - tick: 2\n    readReset: true\n"
			trace, err := runWalk(t, walk, nil)
			require.NoError(t, err)
			require.Equal(t, 1, strings.Count(trace, "resetInstances present="))
			require.Contains(t, trace, "tick=2 resetInstances present="+tc.want)
		})
	}
}

func TestStoppedKubeletKeepsADeletingPodListed(t *testing.T) {
	const stop = "      - member.capacityLost: {component: engine, index: 0, kubeletStopped: true}\n"
	const remove = "      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 30}\n"
	const both = "      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 30, kubeletStopped: true}\n"
	for _, tc := range []struct{ name, first, second string }{
		{"delete before outage", remove, stop},
		{"outage before delete", stop, remove},
		{"delete during outage", both, "      - ctrl.resync\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := strings.Replace(withPodOnSeparateNode(podDeletionWalk, "node-a", firstEnginePod), "replicas: 1", "replicas: 2", 1) +
				"  - tick: 2\n    events:\n      - clock.advance: 1s\n" + tc.first +
				"  - tick: 3\n    events:\n      - clock.advance: 5s\n" + tc.second +
				"  - tick: 4\n    events:\n      - clock.advance: 1m\n      - ir.converged: {component: engine}\n"
			s, err := Parse([]byte(walk), Vocabulary{})
			require.NoError(t, err)
			var v TickView
			d, err := newDriver(t.Context(), s, Options{Observer: func(view TickView) { v = view }})
			require.NoError(t, err)
			var original, stopped *corev1.Pod
			for _, tick := range s.Timeline {
				require.NoError(t, d.runTick(t.Context(), tick))
				pod := v.Pods[v1beta1.EngineComponent][0]
				switch v.Tick {
				case 1:
					original = pod
				case 2:
					if tc.first == remove {
						checkDeletingEndpoint(t, d, pod.Name, ptr.To(true))
					}
				case 3:
					stopped = pod
					checkDeletingStoppedPod(t, d, v, original, pod)
				case 4:
					require.True(t, v.Now.After(stopped.DeletionTimestamp.Time))
					require.Equal(t, stopped, pod)
					checkDeletingStoppedPod(t, d, v, original, pod)
				}
			}
		})
	}
}

func checkDeletingStoppedPod(t *testing.T, d *driver, v TickView, original, pod *corev1.Pod) {
	t.Helper()
	require.Equal(t, original.UID, pod.UID)
	require.Equal(t, original.Spec, pod.Spec)
	require.Equal(t, original.Labels, pod.Labels)
	require.NotNil(t, pod.DeletionTimestamp)
	require.Equal(t, int64(30), *pod.DeletionGracePeriodSeconds)
	require.Equal(t, original.Status.ContainerStatuses, pod.Status.ContainerStatuses)
	require.False(t, podreadiness.IsPodReady(pod))
	require.True(t, podreadiness.IsServing(pod))
	pods := []*corev1.Pod{pod}
	require.Equal(t, int32(1), status.CountReadyPods(pods))
	require.Zero(t, status.CountServingPods(pods))
	require.False(t, query.PodSetFullyServing(pods, 1))
	checkDeletingEndpoint(t, d, pod.Name, ptr.To(false))
	row := engineRow(t, v, 0)
	require.Equal(t, v1beta1.OMENativeInstanceRestarting, row.Phase)
	require.Equal(t, int32(1), row.PodCount)
	require.Zero(t, row.AvailablePodCount)
	require.Zero(t, row.ServingPodCount)
	replica := v.Replicas[v1beta1.EngineComponent].Status
	require.Equal(t, int32(2), replica.ReadyReplicas)
	require.Equal(t, int32(2), replica.UpdatedReadyReplicas)
	require.Equal(t, int32(1), replica.AvailableReplicas)
	require.Equal(t, int32(1), replica.ServingReplicas)
}

func TestStoppedKubeletWaitsForAnAnnotationRoll(t *testing.T) {
	for _, strategy := range []string{"InPlaceOnly", "RecreatePod"} {
		for _, forceDelete := range []bool{false, true} {
			end := "kubelet returns"
			if forceDelete {
				end = "force delete"
			}
			t.Run(strategy+"/"+end, func(t *testing.T) {
				checkStoppedAnnotationRoll(t, strategy, forceDelete)
			})
		}
	}
}

func TestRecreateWaitsForAStoppedKubelet(t *testing.T) {
	const stop = "member.capacityLost[oldRevision]: {component: engine, index: 0, kubeletStopped: true}"
	seed := strings.Replace(recreateWalk, "timeline:", "  replicas:\n    engine: {nodeName: node-b, podNodes: {"+firstEnginePod+": [node-a]}}\ntimeline:", 1)
	walk := withRecreateTicks(seed, []string{recreateStart, stop},
		[]string{"pod.lastStableRolled[full]: {component: engine}"}, []string{"ir.converged: {component: engine}"},
		[]string{oldEngineGone, newEnginePod}, []string{engineReady, finishEngine})
	views := recreateViews(t, walk)
	old := requirePodSet(t, views[2], firstEnginePod, 1)
	started := engineRow(t, views[2], 0)
	require.NotNil(t, started.Operation)
	require.False(t, podreadiness.IsPodReady(old))
	require.True(t, old.Status.ContainerStatuses[0].Ready)
	for _, view := range views[3:5] {
		require.Equal(t, old, requirePodSet(t, view, old.Name, 1))
		row := engineRow(t, view, 0)
		require.Equal(t, started.Operation, row.Operation)
		require.Equal(t, started.RunningRevision, row.RunningRevision)
	}
	newPod := requirePodSet(t, views[5], old.Name, 2)
	require.NotEqual(t, old.UID, newPod.UID)
	require.False(t, podreadiness.IsPodReady(newPod))
	require.True(t, podreadiness.IsPodReady(requirePodSet(t, views[6], old.Name, 2)))
	require.Nil(t, engineRow(t, views[6], 0).Operation)
}

func checkStoppedAnnotationRoll(t *testing.T, strategy string, forceDelete bool) {
	t.Helper()
	const phases = `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0, kubeletStopped: true}
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events: [{ir.straggling: {component: engine, trailing: 1}}]
  - tick: 5
    events: [{ir.converged: {component: engine}}]
  - tick: 6
    events:
      - RECOVER
  - tick: 7
    events: [{ir.converged: {component: engine}}]
`
	recoverPod := "member.readyOnTarget: {component: engine, index: 0, image: ORIGINAL}"
	if forceDelete {
		recoverPod = "member.capacityLost: {component: engine, index: 0, image: ORIGINAL, gone: true}"
	}
	walk := strings.Replace(withPodOnSeparateNode(podDeletionWalk, "node-a", firstEnginePod), "replicas: 1", "replicas: 2, updateStrategy: {type: "+strategy+", rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}", 1)
	steps := strings.Replace(phases, "RECOVER", recoverPod, 1)
	if !forceDelete && strategy == "RecreatePod" {
		steps = strings.Replace(steps, "  - tick: 7\n    events: [{ir.converged:", "  - tick: 7\n    events: [{\"member.capacityLost[oldRevision]\": {component: engine, index: 0, gone: true}}, {ir.converged:", 1)
	}
	s, err := Parse([]byte(walk+steps), Vocabulary{})
	require.NoError(t, err)
	var views []TickView
	d, err := newDriver(t.Context(), s, Options{Observer: func(v TickView) { views = append(views, v) }})
	require.NoError(t, err)
	component := v1beta1.EngineComponent
	for _, tick := range s.Timeline {
		if tick.Tick == 6 {
			tick.Events[0].Args.Image = views[0].Replicas[component].Status.CurrentRevision
			if strategy == "InPlaceOnly" {
				tick.Events[0].Args.Image = views[4].Replicas[component].Status.UpdateRevision
			}
		}
		require.NoError(t, d.runTick(t.Context(), tick))
	}
	stopped := views[1].Pods[component][0]
	require.False(t, isReady(stopped))
	require.True(t, stopped.Status.ContainerStatuses[0].Ready)
	require.True(t, podreadiness.IsServing(stopped))
	for _, v := range views[2:5] {
		pod := enginePods(v)[firstEnginePod]
		require.Equal(t, stopped.UID, pod.UID)
		require.False(t, isReady(pod))
		require.Equal(t, stopped.Status.ContainerStatuses, pod.Status.ContainerStatuses)
		require.Empty(t, enginePods(v)[nextEnginePod].Annotations["release"])
	}
	if forceDelete {
		require.Len(t, views[5].Pods[component], 1)
	} else {
		recovered := views[5].Pods[component][0]
		require.Equal(t, stopped.UID, recovered.UID)
		require.Equal(t, views[4].Pods[component][0].Labels, recovered.Labels)
		require.True(t, isReady(recovered))
	}
	done := views[6]
	pod := done.Pods[component][0]
	require.Equal(t, !forceDelete && strategy == "InPlaceOnly", stopped.UID == pod.UID)
	require.Equal(t, "two", pod.Annotations["release"])
	require.True(t, isReady(pod))
	require.Equal(t, done.Replicas[component].Status.UpdateRevision, engineRow(t, done, 0).RunningRevision)
	require.Equal(t, int32(2), done.Replicas[component].Status.ServingReplicas)
}

// A stopped kubelet cannot report a restart or free its pod name for a repair.

func TestAStoppedKubeletCannotReportARunnerRestart(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "  service:\n", "  service:\n    containerName: ome-container\n", 1) + `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}]
  - tick: 3
    events: [{"pod.canaryRestarted[primary]": {component: engine, index: 0}}]
`
	_, err := runWalk(t, walk, nil)
	require.ErrorContains(t, err, "cannot report a runner restart")
}

func TestARepairMustWaitForTheStoppedPodsName(t *testing.T) {
	walk := podDeletionWalk + `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}]
  - tick: 3
    events: [{pod.stableBack: {component: engine, index: 0}}]
`
	_, err := runWalk(t, walk, nil)
	require.ErrorContains(t, err, "Report its return or stage the pod's removal")
}

// Each live replacement needs a distinct pod ordinal.

// secondReplacementWalk rolls engine Instance 0 of two to version 2 by a
// surge, drains its version 1 pod, sets the template back to version 1
// and surges Instance 0 again without naming the new pod's ordinal.
const secondReplacementWalk = `scenario: second-replacement
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
    groups:
      - components: [engine]
        rollingUpdate: {}
  config: {requeue: 10s}
timeline:
  - tick: 1
    note: settled
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 0}
  - tick: 4
    events:
      - member.readyOnTarget: {component: engine, index: 0}
      - member.oldPodsGone: {component: engine, index: 0}
  - tick: 5
    events:
      - spec.revision[revert]: {component: engine, image: registry.example.com/runtime:v1}
  - tick: 6
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`

// staleReplacementWalk pushes version 2, surges engine Instance 0 toward it,
// pushes version 3 before that pod is Ready and surges Instance 0 again.
const staleReplacementWalk = `scenario: stale-replacement
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
    groups:
      - components: [engine]
        rollingUpdate: {}
  config: {requeue: 10s}
timeline:
  - tick: 1
    note: settled
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 0}
  - tick: 4
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v3}
  - tick: 5
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`

// A second replacement of an Instance whose serving pod holds ordinal 1
// takes ordinal 0, so the cluster keeps the serving pod beside the new
// one: three engine pods, Instance 0 with one of each version.
func TestASecondReplacementTakesTheFreeOrdinal(t *testing.T) {
	pods := enginePods(lastTick(t, secondReplacementWalk))
	want := []string{"svc-a-engine-0-default-0", "svc-a-engine-0-default-1", "svc-a-engine-1-default-0"}
	if got := podNames(pods); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("engine pods after the second surge = %v, want %v", got, want)
	}
	version1 := pods["svc-a-engine-1-default-0"].Labels[query.LabelRevisionHash]
	switch {
	case pods["svc-a-engine-0-default-0"].Labels[query.LabelRevisionHash] != version1:
		t.Errorf("the new pod of Instance 0 does not run version 1")
	case pods["svc-a-engine-0-default-1"].Labels[query.LabelRevisionHash] == version1:
		t.Errorf("the serving pod of Instance 0 no longer runs version 2")
	case !isReady(pods["svc-a-engine-0-default-1"]) || isReady(pods["svc-a-engine-0-default-0"]):
		t.Errorf("Instance 0 must serve from its version 2 pod while the version 1 pod is not Ready")
	}
}

// A surge that names the ordinal of a pod the Instance already has fails
// the run, and the error names the event and the pod.
func TestANamedOrdinalHeldByAPodFailsTheEvent(t *testing.T) {
	walk := strings.Replace(secondReplacementWalk,
		"  - tick: 6\n    events:\n      - member.surgePodCreated: {component: engine, index: 0}\n",
		"  - tick: 6\n    events:\n      - member.surgePodCreated: {component: engine, index: 0, ordinal: 1}\n", 1)
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = Run(context.Background(), s, Options{})
	if err == nil {
		t.Fatal("a surge at the serving pod's ordinal ran; it must fail")
	}
	for _, want := range []string{"member.surgePodCreated", "svc-a-engine-0-default-1"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
}

// A replacement an earlier attempt left unready on another revision gives
// its ordinal to the new one: Instance 0 publishes two pods, the serving
// version 1 pod and the version 3 pod at the ordinal the version 2 pod held.
func TestAStaleReplacementGivesItsOrdinalUp(t *testing.T) {
	view := lastTick(t, staleReplacementWalk)
	pods := enginePods(view)
	want := []string{"svc-a-engine-0-default-0", "svc-a-engine-0-default-1", "svc-a-engine-1-default-0"}
	if got := podNames(pods); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("engine pods after the second surge = %v, want %v", got, want)
	}
	ir := view.Replicas[v1beta1.EngineComponent]
	if ir == nil {
		t.Fatal("the engine replica is missing from the view")
	}
	target := query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision)
	if got := pods["svc-a-engine-0-default-1"].Labels[query.LabelRevisionHash]; got != target {
		t.Errorf("the replacement of Instance 0 runs %s, want the update revision %s", got, target)
	}
	for _, row := range ir.Status.InstanceStatuses {
		if row.Index == 0 && row.PodCount != 2 {
			t.Errorf("Instance 0 publishes podCount=%d, want 2: the version 1 pod and the version 3 pod", row.PodCount)
		}
	}
}

// A template annotation edit reaches the pods as each batch updates.

func TestTemplateAnnotationsRollTwoMembersWithOneWrite(t *testing.T) {
	const events = `      - spec.templateAnnotations: {annotations: {engine: {release: two}, decoder: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - clock.advance: 10s
      - ir.converged: {component: engine}
      - ir.converged: {component: decoder}
`
	var views []TickView
	_, err := runWalk(t, templateEditWalk+events, func(v TickView) { views = append(views, v) })
	if err != nil {
		t.Fatal(err)
	}
	before, edit, published, done := views[0], views[1], views[2], views[3]
	wantSpec := before.Service.Spec.DeepCopy()
	want := map[string]string{"release": "two"}
	wantSpec.Engine.Annotations, wantSpec.Decoder.Annotations = want, want
	if edit.Service.Generation != before.Service.Generation+1 || !apiequality.Semantic.DeepEqual(edit.Service.Spec, *wantSpec) ||
		!maps.Equal(edit.Service.Annotations, before.Service.Annotations) {
		t.Fatalf("one template edit should change only the two annotation maps in generation %d: %+v", before.Service.Generation+1, edit.Service)
	}
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		next := checkAnnotationRevision(t, c, want, before, edit, published)
		if done.Replicas[c].Status.CurrentRevision != next {
			t.Fatalf("%s did not promote %s", c, next)
		}
		checkAnnotationPods(t, c, next, before, published, done)
	}
	router := v1beta1.RouterComponent
	if !apiequality.Semantic.DeepEqual(before.Replicas[router].Spec, done.Replicas[router].Spec) ||
		done.Pods[router][0].UID != before.Pods[router][0].UID || done.Replicas[router].Status.UpdateRevision != before.Replicas[router].Status.UpdateRevision {
		t.Error("the router should keep its template, pod and revision")
	}
}

func TestTemplateAnnotationsRefuseInvalidEdits(t *testing.T) {
	for _, tc := range []struct{ name, event, reason string }{
		{"missing patch", "spec.templateAnnotations", "needs an annotation patch"},
		{"variant", "spec.templateAnnotations[new]: {annotations: {engine: {release: two}}}", "takes no variant"},
		{"unknown component", "spec.templateAnnotations: {annotations: {worker: {release: two}}}", "not declared"},
		{"departed component", "spec.modeSwitch: {component: engine}\n      - spec.templateAnnotations: {annotations: {engine: {release: two}}}", "has left OMENative"},
		{"another deployment mode", "spec.templateAnnotations: {annotations: {engine: {ome.io/deploymentMode: RawDeployment}}}", "replica cannot roll"},
		{"invalid key", "spec.templateAnnotations: {annotations: {engine: {'bad key': two}}}", "Invalid value"},
		{"annotations too large", "spec.templateAnnotations: {annotations: {engine: {release: " + strings.Repeat("x", apivalidation.TotalAnnotationSizeLimitB) + "}}}", "Too long"},
		{"no revision change", "spec.templateAnnotations: {annotations: {engine: {release: null}}}", "does not change"},
		{"excluded key", "spec.templateAnnotations: {annotations: {engine: {ome.io/rollout-paused: 'true'}}}", "does not change"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Parse([]byte(templateEditWalk+"      - "+tc.event+"\n"), Vocabulary{})
			if err == nil {
				_, err = Run(context.Background(), s, Options{})
			}
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("got %v, want a refusal explaining %q", err, tc.reason)
			}
		})
	}
}

func TestTemplateAnnotationsClearOneTemplate(t *testing.T) {
	walk := strings.Replace(templateEditWalk, "engine: {replicas:", "engine: {annotations: {release: first}, replicas:", 1)
	walk += `      - spec.templateAnnotations: {annotations: {engine: null}}
  - tick: 3
  - tick: 4
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	_, err := runWalk(t, walk, func(v TickView) { views = append(views, v) })
	if err != nil {
		t.Fatal(err)
	}
	before, edit, done := views[0], views[1], views[3]
	engine := v1beta1.EngineComponent
	if edit.Service.Generation != before.Service.Generation+1 || len(edit.Service.Spec.Engine.Annotations) != 0 ||
		len(edit.Replicas[engine].Spec.Runners[0].Template.Annotations) != 0 || before.Service.Spec.Engine.Annotations["release"] != "first" {
		t.Fatal("clearing the engine template should remove its declared annotation in one write")
	}
	for i, pod := range done.Pods[engine] {
		want := maps.Clone(before.Pods[engine][i].Annotations)
		delete(want, "release")
		if !maps.Equal(pod.Annotations, want) || pod.UID != before.Pods[engine][i].UID ||
			pod.Labels[query.LabelRevisionHash] == before.Pods[engine][i].Labels[query.LabelRevisionHash] {
			t.Fatalf("%s kept the wrong annotations, identity or revision: %+v", pod.Name, pod.ObjectMeta)
		}
	}
}

func TestTemplateAnnotationsMergeAndReturnToTheFirstRevision(t *testing.T) {
	walk := strings.Replace(templateEditWalk, "engine: {replicas: 2,", "engine: {annotations: {keep: here, color: blue}, replicas: 2,", 1)
	walk = strings.Replace(walk, "  config:", `  replicas:
    engine:
      pods:
        - {index: 0, ordinal: 1, ready: true, serving: true}
        - {index: 1, ordinal: 1, ready: true, serving: true}
  config:`, 1)
	walk += `      - spec.templateAnnotations: {annotations: {engine: {color: green, temporary: ""}}}
  - tick: 3
  - tick: 4
    events:
      - ir.straggling: {component: engine, trailing: 1}
  - tick: 5
    events:
      - spec.templateAnnotations: {annotations: {engine: {color: blue, temporary: null}}}
  - tick: 6
  - tick: 7
    events:
      - ir.converged: {component: engine}
`
	ctx := context.Background()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var views []TickView
	d, err := newDriver(ctx, s, Options{Observer: func(v TickView) { views = append(views, v) }})
	if err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	pods, err := d.memberPods(ctx, d.members[engine])
	if err != nil {
		t.Fatal(err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		pod.Annotations["external"] = "keep"
		pod.Spec.NodeName = "node-a"
		if err := d.cluster.cli.Update(ctx, pod); err != nil {
			t.Fatal(err)
		}
	}
	for _, tick := range s.Timeline {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
	}
	original, partly, done := views[0], views[3], views[6]
	if was, now := original.Replicas[engine].Status.CurrentRevision, done.Replicas[engine].Status.CurrentRevision; was == "" || was != now ||
		len(done.Revisions) != len(original.Revisions)+1 {
		t.Fatalf("returning to the first template should reuse revision %s, got %s and %d revisions", was, now, len(done.Revisions))
	}
	for i, pod := range partly.Pods[engine] {
		was, now := original.Pods[engine][i], done.Pods[engine][i]
		want := maps.Clone(was.Annotations)
		if i == 1 {
			want["color"], want["temporary"] = "green", ""
		}
		if !maps.Equal(pod.Annotations, want) || !maps.Equal(now.Annotations, was.Annotations) || was.Annotations["external"] != "keep" ||
			pod.UID != was.UID || now.UID != was.UID || now.Spec.NodeName != "node-a" || !apiequality.Semantic.DeepEqual(was.Spec, now.Spec) ||
			!apiequality.Semantic.DeepEqual(was.Status.ContainerStatuses, now.Status.ContainerStatuses) {
			t.Errorf("pod %d across the edit and its return: %v, %v, %v", i, was, pod, now)
		}
	}
}

func TestTemplateAnnotationsRejectTheWholeWrite(t *testing.T) {
	s, err := Parse([]byte(templateEditWalk+"      - ctrl.resync\n"), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	before, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ev := TimelineEvent{}
	if err := ev.UnmarshalJSON([]byte(`{"spec.templateAnnotations":{"annotations":{"decoder":{"release":"two"},"worker":{"release":"two"}}}}`)); err != nil {
		t.Fatal(err)
	}
	if err := d.apply(ctx, ev); err == nil || !strings.Contains(err.Error(), "not declared") {
		t.Fatalf("expected a refusal for the unknown component, got %v", err)
	}
	after, err := d.liveService(ctx)
	if err != nil || !apiequality.Semantic.DeepEqual(before.Spec, after.Spec) || before.Generation != after.Generation {
		t.Fatalf("the rejected edit changed generation %d or its spec: %+v, %v", before.Generation, after, err)
	}
	projected := d.isvcSpec()
	if !apiequality.Semantic.DeepEqual(before.Spec, projected) {
		t.Error("the next service write would include part of the rejected edit")
	}
}

func TestTemplateAnnotationsLandOneBatchAfterAnother(t *testing.T) {
	walk := strings.Replace(templateEditWalk, "engine: {replicas: 2,", "engine: {replicas: 4,", 1)
	walk += `      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.straggling: {component: engine, trailing: 3}
  - tick: 5
    events:
      - ir.straggling: {component: engine, trailing: 2}
  - tick: 6
    events:
      - ir.straggling: {component: engine, trailing: 1}
  - tick: 7
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	before := views[0]
	old := before.Replicas[engine].Status.CurrentRevision
	for i, want := range []int32{1, 2, 3, 4} {
		v := views[3+i]
		status := v.Replicas[engine].Status
		var patched int32
		for j, pod := range v.Pods[engine] {
			if pod.UID != before.Pods[engine][j].UID {
				t.Fatalf("tick %d replaced pod %s", v.Tick, pod.Name)
			}
			if pod.Annotations["release"] == "two" {
				patched++
			}
		}
		current := old
		if want == 4 {
			current = status.UpdateRevision
		}
		if patched != want || status.UpdatedReplicas != want || status.CurrentRevision != current {
			t.Fatalf("tick %d: %d pods patched, %d Instances updated, current %s; want %d, %d and %s",
				v.Tick, patched, status.UpdatedReplicas, status.CurrentRevision, want, want, current)
		}
	}
}

func TestTemplateAnnotationsSurviveAnImagePush(t *testing.T) {
	const events = `      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.converged: {component: engine}
  - tick: 5
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 6
  - tick: 7
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, templateEditWalk+events, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	patched, pushed, done := views[3], views[4], views[6]
	if pushed.Service.Spec.Engine.Annotations["release"] != "two" || pushed.Replicas[engine].Spec.Runners[0].Template.Annotations["release"] != "two" {
		t.Fatalf("the image push dropped the template annotation: %+v", pushed.Service.Spec.Engine.Annotations)
	}
	for i, pod := range done.Pods[engine] {
		if pod.Annotations["release"] != "two" || pod.UID == patched.Pods[engine][i].UID || pod.Spec.Containers[0].Image != "registry.example.com/runtime:v2" {
			t.Fatalf("%s should be a new pod on the new image with the annotation: %+v", pod.Name, pod.ObjectMeta)
		}
	}
}

func TestTemplateAnnotationsRollBack(t *testing.T) {
	engine := v1beta1.EngineComponent
	const edit = "      - spec.templateAnnotations: {annotations: {engine: {release: two}}}\n"
	for _, tc := range []struct {
		name, events string
		// waits is true when the replica names the first revision only after the pass has projected it.
		waits bool
	}{
		{"the edit alone", edit, true},
		{"the edit with an image push", edit + "      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}\n", false},
		{"the edit with an environment change", edit + "      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v1, env: [{name: MODE, value: debug}]}\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := templateEditWalk + tc.events + `  - tick: 3
  - tick: 4
    events:
      - member.rollback: {component: engine}
  - tick: 5
`
			var views []TickView
			if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
				t.Fatal(err)
			}
			before, published, back, settled := views[0], views[2], views[3], views[4]
			first := before.Replicas[engine].Status.CurrentRevision
			next := published.Replicas[engine].Status.UpdateRevision
			if next == first || len(back.Service.Spec.Engine.Annotations) != 0 || back.Service.Generation <= published.Service.Generation {
				t.Fatalf("the rollback should write the first annotations back in a new generation: %+v", back.Service.Spec.Engine.Annotations)
			}
			want := first
			if tc.waits {
				want = next
			}
			if got := back.Replicas[engine].Status.UpdateRevision; got != want {
				t.Fatalf("in the pass of the rollback the replica names %s, want %s", got, want)
			}
			if got := settled.Replicas[engine].Status.UpdateRevision; got != first {
				t.Fatalf("after the rollback the replica names %s, want the first revision %s", got, first)
			}
			for i, pod := range settled.Pods[engine] {
				if _, ok := pod.Annotations["release"]; ok || pod.UID != before.Pods[engine][i].UID {
					t.Fatalf("the rollback touched %s before any batch landed: %+v", pod.Name, pod.ObjectMeta)
				}
			}
		})
	}
}

func TestTemplateAnnotationsInPlaceOnlyKeepsThePods(t *testing.T) {
	walk := strings.Replace(templateEditWalk, "type: InPlaceIfPossible", "type: InPlaceOnly", 1)
	walk += `      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	for i, pod := range views[3].Pods[engine] {
		if pod.UID != views[0].Pods[engine][i].UID || pod.Annotations["release"] != "two" {
			t.Fatalf("%s should keep its UID and take the annotation: %+v", pod.Name, pod.ObjectMeta)
		}
	}
}

func TestTemplateAnnotationsNameARevisionThatSharesItsImage(t *testing.T) {
	walk := templateEditWalk + `      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.straggling: {component: engine, trailing: 1}
`
	ctx := context.Background()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var views []TickView
	d, err := newDriver(ctx, s, Options{Observer: func(v TickView) { views = append(views, v) }})
	if err != nil {
		t.Fatal(err)
	}
	for _, tick := range s.Timeline {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
	}
	engine := v1beta1.EngineComponent
	first := views[0].Replicas[engine].Status.CurrentRevision
	lose := func(image string) error {
		ev := TimelineEvent{}
		if err := ev.UnmarshalJSON([]byte(`{"member.capacityLost":{"component":"engine","index":0,"image":"` + image + `"}}`)); err != nil {
			t.Fatal(err)
		}
		return d.apply(ctx, ev)
	}
	if err := lose("registry.example.com/runtime:v1"); err == nil || !strings.Contains(err.Error(), "name the ControllerRevision") {
		t.Fatalf("an image that two revisions share should be refused, got %v", err)
	}
	if err := lose(first); err != nil {
		t.Fatalf("the first revision's name should select its pod: %v", err)
	}
	for _, p := range d.members[engine].pods {
		if (p.index == 0) == p.ready {
			t.Fatalf("only the pod of Instance 0, on the first revision, should be out of readiness: %+v", p)
		}
	}
}

func TestTemplateAnnotationsMoveAnOpenSurgeToTheNewRevision(t *testing.T) {
	walk := strings.Replace(templateEditWalk, "engine: {replicas: 2, updateStrategy: {type: InPlaceIfPossible}}",
		"engine: {replicas: 3, updateStrategy: {type: SurgeThenDrain}}", 1)
	walk += `      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 2}
  - tick: 4
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 5
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	surging, named := views[2].Replicas[engine].Status, views[4].Replicas[engine].Status
	if surging.InstanceStatuses[2].TargetRevision != surging.UpdateRevision || named.UpdateRevision == surging.UpdateRevision {
		t.Fatalf("the surge should open on %s and the edit should name another revision, got %s", surging.UpdateRevision, named.UpdateRevision)
	}
	for _, row := range named.InstanceStatuses {
		if row.TargetRevision != "" && row.TargetRevision != named.UpdateRevision {
			t.Errorf("Instance %d still aims at %s after the replica named %s", row.Index, row.TargetRevision, named.UpdateRevision)
		}
		if row.Operation != nil && row.Operation.TargetRevision != named.UpdateRevision {
			t.Errorf("the open attempt of Instance %d still aims at %s after the replica named %s", row.Index, row.Operation.TargetRevision, named.UpdateRevision)
		}
	}
}

func TestTemplateAnnotationsKeepTheDeletingPodBesideASurge(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "replicas: 1,", "replicas: 1, updateStrategy: {type: SurgeThenDrain},", 1)
	walk += `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - member.surgePodCreated: {component: engine, index: 0}
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 3
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}
  - tick: 4
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 5
  - tick: 6
    events:
      - clock.advance: 5s
      - ir.converged: {component: engine}
  - tick: 7
    events:
      - member.oldPodsGone: {component: engine, index: 0}
  - tick: 8
    events:
      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 30}
  - tick: 9
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	old := views[2].Pods[engine][0]
	if old.DeletionTimestamp == nil || old.DeletionGracePeriodSeconds == nil || *old.DeletionGracePeriodSeconds != 30 || !isReady(old) {
		t.Fatalf("the old pod must be Ready with 30 seconds of grace, got %+v", old)
	}
	for _, v := range views[2:6] {
		status := v.Replicas[engine].Status
		row := engineRow(t, v, 0)
		if status.ReadyReplicas != 1 || status.AvailableReplicas != 1 || status.ServingReplicas != 1 ||
			row.PodCount != 2 || row.AvailablePodCount != 1 || row.ServingPodCount != 1 {
			t.Fatalf("tick %d: Ready, available, serving replicas = %d, %d, %d. Listed, available, serving pods = %d, %d, %d",
				v.Tick, status.ReadyReplicas, status.AvailableReplicas, status.ServingReplicas, row.PodCount, row.AvailablePodCount, row.ServingPodCount)
		}
		if len(v.Pods[engine]) != 2 || !apiequality.Semantic.DeepEqual(old, v.Pods[engine][0]) {
			t.Fatalf("tick %d: the old pod changed during its grace period", v.Tick)
		}
	}
	landed := views[5].Replicas[engine].Status
	if engineRow(t, views[5], 0).Phase != v1beta1.OMENativeInstanceReady || landed.CurrentRevision != landed.UpdateRevision {
		t.Error("the serving peer completed the roll while the old pod was deleting")
	}
	serving := views[5].Pods[engine][1]
	hash := query.RevisionHashFromControllerRevisionName(views[4].Replicas[engine].Status.UpdateRevision)
	if serving.Annotations["release"] != "two" || serving.Labels[query.LabelRevisionHash] != hash || !isReady(serving) ||
		serving.UID == views[2].Pods[engine][1].UID || serving.DeletionTimestamp != nil {
		t.Errorf("expected a fresh serving pod on the annotated revision, got %+v", serving)
	}
	final := views[6].Pods[engine]
	if len(final) != 1 || final[0].UID != serving.UID {
		t.Error("removing the old pod should leave its serving peer")
	}
	repair := views[8].Pods[engine]
	if views[7].Pods[engine][0].DeletionTimestamp == nil || len(repair) != 1 || repair[0].UID == serving.UID ||
		repair[0].DeletionTimestamp != nil || repair[0].Labels[query.LabelRevisionHash] != hash || !isReady(repair[0]) {
		t.Error("a later repair on the settled revision should finish with one fresh Ready pod")
	}
}

func TestTemplateAnnotationsWaitForADeletingPodWithNoReplacement(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "replicas: 1,", "replicas: 1, updateStrategy: {type: InPlaceOnly},", 1)
	walk += `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0}
      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 30}
  - tick: 3
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 4
  - tick: 5
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	old, done := views[1], views[4]
	status := done.Replicas[engine].Status
	if old.Pods[engine][0].DeletionTimestamp == nil || isReady(old.Pods[engine][0]) ||
		!apiequality.Semantic.DeepEqual(old.Pods[engine], done.Pods[engine]) {
		t.Fatal("the unready pod must keep its revision, UID and deletion deadline")
	}
	if status.UpdateRevision == old.Replicas[engine].Status.UpdateRevision ||
		engineRow(t, done, 0).RunningRevision != engineRow(t, old, 0).RunningRevision ||
		status.ReadyReplicas != 0 || status.AvailableReplicas != 0 || status.ServingReplicas != 0 {
		t.Fatalf("a deleting pod with no replacement cannot serve the edited template: %+v", status)
	}
}

func TestTemplateAnnotationsReplaceAPodOnItsRevisionImage(t *testing.T) {
	const ticks = `  - tick: 1
    events:
      - pod.image: {component: engine, index: 0, image: example.com/runner:other}
      - pod.canaryRestarted[primary]: {component: engine, index: 0}
  - tick: 2
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, podImageScenario()+ticks, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	old, fresh := views[2].Pods[engine][0], views[3].Pods[engine][0]
	template := views[3].Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].Image
	if old.Status.ContainerStatuses[0].Image != "example.com/runner:other" || old.Spec.Containers[0].Image == template {
		t.Fatal("the old runner must be running the image written directly to its pod")
	}
	if fresh.UID == old.UID || fresh.Annotations["release"] != "two" || fresh.Spec.Containers[0].Image != template ||
		fresh.Status.ContainerStatuses[0].Image != template || fresh.Status.ContainerStatuses[0].RestartCount != 0 {
		t.Fatalf("the replacement must request and report %q on its first run, got %+v", template, fresh)
	}
}

func TestPodImageOnAnInstanceThatTakesAnInPlacePatch(t *testing.T) {
	const ticks = `  - tick: 1
    events:
      - pod.image: {component: engine, index: 0, image: example.com/runner:other}
  - tick: 2
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events:
      - clock.advance: 2s
      - ir.converged: {component: engine}
`
	start := strings.Replace(podImageScenario(), "replicas: 1,", "replicas: 1, updateStrategy: {type: InPlaceIfPossible},", 1)
	for _, tc := range []struct {
		name, before, after string
		restarts            int32
	}{
		{name: "image request pending"},
		{name: "written image running", before: "      - pod.canaryRestarted[primary]: {component: engine, index: 0}\n", restarts: 2},
		{name: "image written after the batch", after: "      - pod.image: {component: engine, index: 0, image: example.com/runner:other}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := strings.Replace(start+ticks, "  - tick: 2", tc.before+"  - tick: 2", 1) + tc.after
			var views []TickView
			if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
				t.Fatal(err)
			}
			engine := v1beta1.EngineComponent
			original, done := views[2].Pods[engine][0], views[3].Pods[engine][0]
			template := views[3].Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].Image
			request := template
			generation := original.Generation + 1
			if tc.after != "" {
				request = original.Spec.Containers[0].Image
				generation++
			}
			status := done.Status.ContainerStatuses[0]
			if original.Spec.Containers[0].Image != "example.com/runner:other" || done.UID != original.UID ||
				done.Generation != generation || done.Annotations["release"] != "two" || done.Spec.Containers[0].Image != request ||
				status.Image != template || status.RestartCount != tc.restarts {
				t.Fatalf("pod %s requests %s and runs %s after %d restarts, want %s, %s and %d",
					done.UID, done.Spec.Containers[0].Image, status.Image, status.RestartCount, request, template, tc.restarts)
			}
		})
	}
}

func TestRollbackWaitsForTheReplicaToReceiveItsImageAndProbe(t *testing.T) {
	walk := templateEditWalk + `      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - spec.templateAnnotations: {readinessProbes: {engine: {exec: {command: ['false']}}}}
  - tick: 4
  - tick: 5
    events:
      - member.rollback: {component: engine}
  - tick: 6
`
	var views []TickView
	_, err := runWalk(t, walk, func(view TickView) { views = append(views, view) })
	require.NoError(t, err)
	engine := v1beta1.EngineComponent
	initial, pushed := views[0].Replicas[engine], views[3].Replicas[engine]
	restored, published := views[4].Replicas[engine], views[5].Replicas[engine]
	require.NotEqual(t, initial.Status.UpdateRevision, pushed.Status.UpdateRevision)
	require.Equal(t, initial.Spec.Runners[0].Template.Spec.Containers[0], restored.Spec.Runners[0].Template.Spec.Containers[0])
	require.Equal(t, pushed.Status.UpdateRevision, restored.Status.UpdateRevision)
	require.Equal(t, initial.Status.UpdateRevision, published.Status.UpdateRevision)
}

// A failed replacement can leave before the replica records its failed attempt.

// runFailedGangSurge plays the walk with the given events at ticks 3 and 4.
// It returns the retry records the engine's replica publishes before each
// of the two passes, and the trace.
func runFailedGangSurge(t *testing.T, third, fourth string) ([2][]v1beta1.RetryBlock, string) {
	t.Helper()
	walk := failedGangSurgeWalk + "  - tick: 3\n    events:\n" + third + "  - tick: 4\n"
	if fourth != "" {
		walk += "    events:\n" + fourth
	}
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var records [2][]v1beta1.RetryBlock
	trace, err := Run(context.Background(), s, Options{Observer: func(view TickView) {
		if view.Tick >= 3 {
			records[view.Tick-3] = view.Replicas[v1beta1.EngineComponent].Status.RetryBlocks
		}
	}})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	return records, trace
}

// publishedRowsAt is the rows text of the engine's publication on one tick.
func publishedRowsAt(t *testing.T, trace, tick string) string {
	t.Helper()
	for _, line := range strings.Split(trace, "\n") {
		if strings.HasPrefix(line, tick+" publish component=engine ") {
			_, rows, _ := strings.Cut(line, "rows=")
			return rows
		}
	}
	t.Fatalf("no publication of the engine on %s:\n%s", tick, trace)
	return ""
}

// Both rows of a failed gang surge read Failed while the replacement is
// torn down, and the retry record counts nothing yet. The record counts the
// failure once, when the surge is given up.
func TestAFailedGangSurgeIsCountedWhenItIsGivenUp(t *testing.T) {
	failed := "      - member.failed: {component: engine, index: 0, reason: DeadlineExceeded, unrecorded: true}\n" +
		"      - member.failed: {component: engine, index: 2, reason: DeadlineExceeded, unrecorded: true}\n"
	records, trace := runFailedGangSurge(t, failed, "      - member.surgeFailed: {component: engine, index: 0, reason: DeadlineExceeded}\n")
	if rows := publishedRowsAt(t, trace, "tick=3"); !strings.Contains(rows, "0:Failed@") || !strings.Contains(rows, "2:Failed@") {
		t.Errorf("the pair does not read Failed on tick 3: %s", rows)
	}
	if len(records[0]) != 0 {
		t.Errorf("the retry record counts %+v before the surge is given up", records[0])
	}
	if rows := publishedRowsAt(t, trace, "tick=4"); !strings.Contains(rows, "0:Ready@") || strings.Contains(rows, "2:") {
		t.Errorf("the surge is not given up on tick 4: %s", rows)
	}
	if len(records[1]) != 1 || records[1][0].State != v1beta1.RetryBlockBackoff || records[1][0].AttemptsStarted != 1 {
		t.Errorf("the retry record reads %+v after the surge is given up, want one failed attempt in backoff", records[1])
	}
	if !strings.Contains(trace, "tick=3 apply member.failed component=engine index=0 phase=Failed reason=DeadlineExceeded unrecorded") {
		t.Errorf("the trace does not name the failure as unrecorded:\n%s", trace)
	}
}

// A failed surge given up as unrecorded leaves no retry record, as the
// engine leaves none when the source started a newer attempt before the
// replacement was gone.
func TestAGangSurgeGivenUpUnrecordedLeavesNoRetryRecord(t *testing.T) {
	records, trace := runFailedGangSurge(t, "      - member.surgeFailed: {component: engine, index: 0, reason: DeadlineExceeded, unrecorded: true}\n", "")
	if rows := publishedRowsAt(t, trace, "tick=3"); !strings.Contains(rows, "0:Ready@") || strings.Contains(rows, "2:") {
		t.Errorf("the surge is not given up on tick 3: %s", rows)
	}
	for i, got := range records {
		if len(got) != 0 {
			t.Errorf("the retry record reads %+v on tick %d, and an unrecorded failure counts nothing", got, i+3)
		}
	}
}

// A failure with no mark is counted when it is staged, on a gang pair as on
// a single pod.
func TestAFailureWithNoMarkIsCountedAtOnce(t *testing.T) {
	records, _ := runFailedGangSurge(t, "      - member.failed: {component: engine, index: 0, reason: DeadlineExceeded}\n", "")
	if len(records[0]) != 1 || records[0][0].AttemptsStarted != 1 {
		t.Errorf("the retry record reads %+v, want one failed attempt", records[0])
	}
}

// The engine counts the failed attempt of a single pod in the pass that
// writes it Failed, so the mark is refused on a row outside a gang surge.
func TestAnUnrecordedFailureOutsideAGangSurgeIsRefused(t *testing.T) {
	for _, event := range []string{"member.failed", "member.surgeFailed"} {
		walk := singlePodSurgeWalk + "      - " + event + ": {component: engine, index: 0, reason: DeadlineExceeded, unrecorded: true}\n"
		_, err := runWalk(t, walk, nil)
		if err == nil || !strings.Contains(err.Error(), "unrecorded") || !strings.Contains(err.Error(), "gang surge") {
			t.Errorf("%s with the mark on a single pod: got %v, want a refusal that names the gang surge", event, err)
		}
	}
}

// The same failure with no mark is staged, and the retry record counts it
// in the same pass.
func TestAFailureOutsideAGangSurgeWithNoMarkIsCounted(t *testing.T) {
	for _, event := range []string{"member.failed", "member.surgeFailed"} {
		walk := singlePodSurgeWalk + "      - " + event + ": {component: engine, index: 0, reason: DeadlineExceeded}\n"
		var records []v1beta1.RetryBlock
		trace, err := runWalk(t, walk, func(view TickView) {
			if view.Tick == 3 {
				records = view.Replicas[v1beta1.EngineComponent].Status.RetryBlocks
			}
		})
		if err != nil {
			t.Errorf("%s with no mark on a single pod: %v\n%s", event, err, trace)
			continue
		}
		if len(records) != 1 || records[0].AttemptsStarted != 1 {
			t.Errorf("%s with no mark on a single pod: the retry record reads %+v, want one failed attempt", event, records)
		}
	}
}

// recreateBesideTheFailedReplacement is the third tick of a walk in which a
// recreate takes the source of a failed gang surge while its failed
// replacement still stands: both rows read Failed, then the source's old
// pod is gone and its new pod stands at its own index.
const recreateBesideTheFailedReplacement = "      - member.failed: {component: engine, index: 0, reason: DeadlineExceeded, unrecorded: true}\n" +
	"      - member.failed: {component: engine, index: 2, reason: DeadlineExceeded, unrecorded: true}\n" +
	"      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}\n" +
	"      - member.surgePodCreated: {component: engine, index: 0, ordinal: 0}\n"

// A recreate may take the source of a failed gang surge before the failed
// replacement is gone. The source then publishes its recreate with no
// replacement index. When the replacement leaves, the source stays on the
// recreate and no retry record counts the surge.
func TestAFailedReplacementLeavesBesideASourceARecreateTook(t *testing.T) {
	walk := failedGangSurgeWalk + "  - tick: 3\n    events:\n" + recreateBesideTheFailedReplacement +
		"  - tick: 4\n    events:\n      - member.surgeFailed: {component: engine, index: 0, reason: DeadlineExceeded, unrecorded: true}\n"
	type published struct {
		phase      v1beta1.OMENativeInstancePhase
		attempt    bool
		surgeIndex *int32
	}
	rows := map[int]map[int32]published{}
	records := map[int]int{}
	trace, err := runWalk(t, walk, func(view TickView) {
		status := view.Replicas[v1beta1.EngineComponent].Status
		rows[view.Tick] = map[int32]published{}
		for _, row := range status.InstanceStatuses {
			p := published{phase: row.Phase, attempt: row.Operation != nil}
			if row.Operation != nil {
				p.surgeIndex = row.Operation.SurgeIndex
			}
			rows[view.Tick][row.Index] = p
		}
		records[view.Tick] = len(status.RetryBlocks)
	})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	source, beside := rows[3][0], rows[3][2]
	if source.phase != v1beta1.OMENativeInstanceUpdating || !source.attempt || source.surgeIndex != nil {
		t.Errorf("tick 3: the source reads %+v, want Updating on an attempt with no replacement index", source)
	}
	if beside.phase != v1beta1.OMENativeInstanceFailed {
		t.Errorf("tick 3: the replacement row reads %+v, want Failed beside the source", beside)
	}
	if _, stands := rows[4][2]; stands {
		t.Errorf("tick 4: the replacement row still stands: %+v", rows[4])
	}
	if after := rows[4][0]; after.phase != v1beta1.OMENativeInstanceUpdating || after.surgeIndex != nil {
		t.Errorf("tick 4: the source reads %+v, want it still Updating on its recreate", after)
	}
	if records[3] != 0 || records[4] != 0 {
		t.Errorf("the retry record counts %d and %d failures on ticks 3 and 4, and no record counts this surge", records[3], records[4])
	}
}

// The engine never counts a failed surge whose source a recreate took, so
// a give-up without the mark is refused there.
func TestACountedGiveUpBesideARecreateIsRefused(t *testing.T) {
	walk := failedGangSurgeWalk + "  - tick: 3\n    events:\n" + recreateBesideTheFailedReplacement +
		"  - tick: 4\n    events:\n      - member.surgeFailed: {component: engine, index: 0, reason: DeadlineExceeded}\n"
	_, err := runWalk(t, walk, nil)
	if err == nil || !strings.Contains(err.Error(), "unrecorded: true") || !strings.Contains(err.Error(), "recreate") {
		t.Errorf("a counted give-up beside a recreate: got %v, want a refusal that asks for unrecorded: true", err)
	}
}
