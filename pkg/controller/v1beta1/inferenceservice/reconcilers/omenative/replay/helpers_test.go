package replay

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/drain"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A replay starts from a service and records what each pass observes.

func testVocabulary() Vocabulary {
	return Vocabulary{
		Events: map[string][]string{
			"ctrl.resync":          {},
			"ctrl.crash":           {},
			"spec.revision":        {"new", "revert", "rejected"},
			"ctrl.staleRead":       {"missesOpen", "missesClose", "missesRepin", "anchorMissing", "phaseRegressed"},
			"canary.parked":        {},
			"pod.replacementReady": {},
		},
		Cells: map[string]struct{}{"run/example-cell": {}},
	}
}

const scenarioHead = `scenario: t
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
timeline:
`

const plainWalk = `scenario: plain
cells: ["run/example-cell"]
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
    note: settled
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - ctrl.resync
`

// linesWith lists the trace lines of one tick that carry a text.
func linesWith(trace, tick, text string) []string {
	var out []string
	for _, line := range strings.Split(trace, "\n") {
		if strings.HasPrefix(line, tick+" ") && strings.Contains(line, text) {
			out = append(out, line)
		}
	}
	return out
}

// A replay can observe a failed read, a failed replacement and the next retry separately.

type observerReadClient struct {
	client.Client
	resource   reflect.Type
	remaining  int
	cause      error
	descending bool
}

func (reader *observerReadClient) failure(object runtime.Object) error {
	if reader.resource == reflect.TypeOf(object) {
		reader.remaining--
		if reader.remaining == 0 {
			return reader.cause
		}
	}
	return nil
}

func (reader *observerReadClient) Get(ctx context.Context, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
	if err := reader.failure(object); err != nil {
		return err
	}
	return reader.Client.Get(ctx, key, object, options...)
}

func (reader *observerReadClient) List(ctx context.Context, list client.ObjectList, options ...client.ListOption) error {
	if err := reader.failure(list); err != nil {
		return err
	}
	if err := reader.Client.List(ctx, list, options...); err != nil || !reader.descending {
		return err
	}
	switch objects := list.(type) {
	case *corev1.PodList:
		sort.Slice(objects.Items, func(i, j int) bool { return objects.Items[i].Name > objects.Items[j].Name })
	case *appsv1.ControllerRevisionList:
		sort.Slice(objects.Items, func(i, j int) bool { return objects.Items[i].Name > objects.Items[j].Name })
	}
	return nil
}

// failedGangSurgeWalk is two engine gangs with no rollout group. Version 2
// is pushed at tick 2 and gang 0 builds its replacement as a row of its own
// at index 2. The events of ticks 3 and 4 are the test's own.
const failedGangSurgeWalk = `scenario: failed-gang-surge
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
      - member.surgePodCreated: {component: engine, index: 0, replacement: 2}
`

// singlePodSurgeWalk is two single-pod engines with no rollout group.
// Version 2 is pushed at tick 2 and Instance 0 builds its surge pod on its
// own row. The event of tick 3 is the test's own.
const singlePodSurgeWalk = `scenario: failed-single-pod-surge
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
      - member.surgePodCreated: {component: engine, index: 0}
  - tick: 3
    events:
`

// runWalk parses and plays a walk of this file.
func runWalk(t *testing.T, walk string, observe func(TickView)) (string, error) {
	t.Helper()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	return Run(context.Background(), s, Options{Observer: observe})
}

const singlePodUpdateWalk = `scenario: three-engines-on-two-versions
cells: ["run/example-cell"]
initial:
  replicas:
    engine: {nodeName: node-a, terminationGracePeriodSeconds: 5}
  config:
    podFailureGrace: 60s
    instanceReadyTimeout: 2m
    updateRetry: {maxAttempts: 3, initialDelay: 1m, maxDelay: 30m, multiplier: 2}
  service:
    components:
      engine:
        replicas: 3
        image: example.com/runner:v1
        updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 2, maxUnavailable: 0}}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: example.com/runner:v2}
`

// The next event sees the objects and rows published by the walk's last tick.
func driverAfterWalk(t *testing.T, walk string) *driver {
	t.Helper()
	var last *driver
	runGangTicks(t, walk, func(d *driver, _ int) { last = d })
	return last
}

// The event must return the complete detail on success or the first refusal on failure.
func checkEventResult(t *testing.T, d *driver, event TimelineEvent, wantDetail, wantError string) {
	t.Helper()
	detail, err := eventAppliers[event.ID](t.Context(), d, event)
	message := ""
	if err != nil {
		message = err.Error()
	}
	if detail != wantDetail || message != wantError || (err != nil) != (wantError != "") {
		t.Fatalf("%s returned (%q, %v), want detail %q and error %q", event.Key(), detail, err, wantDetail, wantError)
	}
}

// Refusing a particular API read lets each event report the error at that step.
func refuseEventRead(d *driver, object runtime.Object, read int) {
	d.cluster.cli = &observerReadClient{Client: d.cluster.cli, resource: reflect.TypeOf(object), remaining: read, cause: errors.New("read refused")}
}

type publishedReplicaClient struct {
	client.Client
	replica *v1beta1.InferenceReplica
}

// A replica waiting for another finalizer keeps its last published operations during the consultation.
func (c publishedReplicaClient) List(ctx context.Context, list client.ObjectList, options ...client.ListOption) error {
	if replicas, ok := list.(*v1beta1.InferenceReplicaList); ok {
		replicas.Items = []v1beta1.InferenceReplica{*c.replica.DeepCopy()}
		return nil
	}
	return c.Client.List(ctx, list, options...)
}

// Give the consultation its own replica read so an earlier update revision can still be observed.
func lastPublishedReplica(t *testing.T, d *driver, m *member) *v1beta1.InferenceReplica {
	t.Helper()
	replica, err := d.replica(t.Context(), m.component)
	if err != nil {
		t.Fatal(err)
	}
	at := metav1.NewTime(d.clock.Now())
	replica.DeletionTimestamp = &at
	replica.Finalizers = []string{"example.com/cleanup"}
	d.cluster.cli = publishedReplicaClient{Client: d.cluster.cli, replica: replica}
	return replica
}

// Pod identity and placement determine which image and readiness reports belong to each pod.

func podImageScenario() string {
	return strings.Replace(scenarioHead, "  service:\n", "  service:\n    containerName: ome-container\n", 1)
}

func withPodOnSeparateNode(walk, peerNode, podName string) string {
	assignment := "nodeName: " + peerNode
	return strings.Replace(walk, assignment, assignment+", podNodes: {"+podName+": [node-c]}", 1)
}

// lastTick replays a walk and returns the view of its last tick.
func lastTick(t *testing.T, walk string) TickView {
	t.Helper()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var last TickView
	trace, err := Run(context.Background(), s, Options{Observer: func(view TickView) { last = view }})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	return last
}

// enginePods indexes the engine pods of a view by name.
func enginePods(view TickView) map[string]*corev1.Pod {
	pods := map[string]*corev1.Pod{}
	for _, pod := range view.Pods[v1beta1.EngineComponent] {
		pods[pod.Name] = pod
	}
	return pods
}

func podNames(pods map[string]*corev1.Pod) []string {
	names := make([]string, 0, len(pods))
	for name := range pods {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func isReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func checkRunnerReadiness(t *testing.T, pod *corev1.Pod, ready bool, since metav1.Time) {
	t.Helper()
	if pod.Status.Phase != corev1.PodRunning {
		t.Errorf("pod phase = %s, want Running", pod.Status.Phase)
	}
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	for _, kind := range []corev1.PodConditionType{corev1.PodReady, corev1.ContainersReady} {
		i := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == kind })
		if i < 0 || pod.Status.Conditions[i].Status != status || !pod.Status.Conditions[i].LastTransitionTime.Equal(&since) {
			t.Errorf("want %s=%s since %s, got %+v", kind, status, since.Time, pod.Status.Conditions)
		}
	}
	// A Ready pod is listed in its Service, so its serving gate is on.
	gate := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == query.ServingConditionType })
	if ready && (gate < 0 || pod.Status.Conditions[gate].Status != corev1.ConditionTrue) {
		t.Errorf("want the serving gate on while the pod is Ready, got %+v", pod.Status.Conditions)
	}
}

const rebuildProbeWalk = `scenario: rebuilt-prefill-waits-for-its-ready-report
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine:
        replicas: 12
        image: example.com/runner:v1
        updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: 10%}}
      decoder:
        replicas: 8
        image: example.com/runner:v1
        env: [{name: TEST_STARTUP_DELAY, value: "40"}]
        updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: 10%}}
    groups: [{components: [engine, decoder], rollingUpdate: {}, maintainRatio: {tolerance: 20}}]
  config: {requeue: 5s, ratioTolerancePercent: 5, instanceReadyTimeout: 30m}
  replicas:
    engine: {nodeName: node-a, terminationGracePeriodSeconds: 60}
    decoder: {nodeName: node-b, terminationGracePeriodSeconds: 60}
timeline:
  - tick: 1
  - tick: 2
    events: [{"spec.planEdit[allGroupsRemoved]": {groups: []}}]
  - tick: 3
    events:
      - spec.templateAnnotations: {annotations: {engine: {version: v2}, decoder: {version: v2}}}
  - tick: 4
  - tick: 5
    events: [{member.recreateStarted: {component: engine, index: 0}}]
  - tick: 6
    events: [{"member.capacityLost[oldRevision]": {component: engine, index: 0, gracePeriodSeconds: 60}}]
  - tick: 7
    events: [{clock.advance: 2s}, {"member.capacityLost[oldRevision]": {component: engine, index: 0, gone: true}}]
  - tick: 8
    events: [{member.surgePodCreated: {component: engine, index: 0, ordinal: 0}}]
  - tick: 9
    events: [{clock.advance: 15s}, {pod.containersReady: {component: engine, index: 0, ordinal: 0}}]
  - tick: 10
    events: [{clock.advance: 5s}]
  - tick: 11
    events: [{member.readyOnTarget: {component: engine, index: 0, ordinal: 0, listedAfter: 2s}}]
  - tick: 12
    events: [{clock.advance: 2s}, {member.oldPodsGone: {component: engine, index: 0}}]
`

func probePodRouted(t *testing.T, ctx context.Context, d *driver, pod *corev1.Pod) bool {
	t.Helper()
	component := v1beta1convert.ComponentTypeToWorkload(v1beta1.ComponentType(pod.Labels[constants.OMEComponentLabel]))
	service := query.PerRevisionServiceName(d.opts.ServiceName, component, pod.Labels[query.LabelRevisionHash])
	slices, err := drain.EndpointSlicesForService(ctx, d.cluster.cli, pod.Namespace, service)
	if err != nil {
		t.Fatal(err)
	}
	for _, slice := range slices {
		for _, ep := range slice.Endpoints {
			if ref := ep.TargetRef; ref != nil && ref.Namespace == pod.Namespace && ref.Name == pod.Name &&
				ref.UID == pod.UID && ptr.Deref(ep.Conditions.Ready, false) {
				return true
			}
		}
	}
	return false
}

// A rebuild follows the old pod through deletion and the replacement through startup.

const recreateWalk = `scenario: recreate-one-engine
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1, updateStrategy: {type: RecreatePod, rollingUpdate: {maxUnavailable: 1, maxSurge: 0}}}
    groups:
      - components: [engine]
        rollingUpdate: {}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
`

const recreateStart = "member.recreateStarted: {component: engine, index: 0}"

const oldEngineGone = "member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}"

const newEnginePod = "member.surgePodCreated: {component: engine, index: 0}"

func withRecreateTicks(walk string, ticks ...[]string) string {
	for i, events := range ticks {
		walk += fmt.Sprintf("  - tick: %d\n    events:\n      - clock.advance: 5s\n", i+3)
		for _, event := range events {
			walk += "      - " + event + "\n"
		}
	}
	return walk
}

func recreateRows(t *testing.T, ir *v1beta1.InferenceReplica) []v1beta1.OMENativeInstanceStatus {
	t.Helper()
	rows, _, err := irstatus.DecodeStatus(&ir.Status, uint64(ir.Status.Replicas))
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func checkRecreatePodReadiness(t *testing.T, tick int, pod *corev1.Pod, containersReady, serving bool) {
	t.Helper()
	for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady, query.ServingConditionType} {
		want := corev1.ConditionFalse
		if (kind == corev1.ContainersReady && containersReady) || (kind != corev1.ContainersReady && serving) {
			want = corev1.ConditionTrue
		}
		j := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == kind })
		if j < 0 || pod.Status.Conditions[j].Status != want {
			t.Errorf("tick %d conditions = %+v, want %s=%s", tick, pod.Status.Conditions, kind, want)
		}
	}
}

const firstEnginePod = "svc-a-engine-0-default-0"

const nextEnginePod = "svc-a-engine-1-default-0"

const revertEngine = "spec.revision[revert]: {component: engine, image: registry.example.com/runtime:v1}"

const engineReady = "member.readyOnTarget: {component: engine, index: 0}"

const finishEngine = "member.oldPodsGone: {component: engine, index: 0}"

func recreateViews(t *testing.T, walk string) []TickView {
	t.Helper()
	var views []TickView
	if _, err := runWalk(t, walk, func(view TickView) { views = append(views, view) }); err != nil {
		t.Fatal(err)
	}
	return views
}

func requirePodSet(t *testing.T, view TickView, name string, setNumber int64) *corev1.Pod {
	t.Helper()
	pod := enginePods(view)[name]
	if pod == nil {
		t.Fatalf("tick %d has no pod named %s", view.Tick, name)
	}
	if got, ok := query.InstanceIncarnationFromLabels(pod); !ok || got != setNumber {
		t.Fatalf("tick %d pod %s carries set number %d, want %d", view.Tick, name, got, setNumber)
	}
	return pod
}

func visitDrainTicks(t *testing.T, walk string, visit func(context.Context, *driver, int)) {
	t.Helper()
	ctx := context.Background()
	scenario, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(ctx, scenario, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tick := range scenario.Timeline {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
		visit(ctx, d, tick.Tick)
	}
}

const podDeletionWalk = `scenario: deleting-pod
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
  replicas:
    engine: {nodeName: node-a, terminationGracePeriodSeconds: 45}
timeline:
  - tick: 1
`

func routedEngineEndpoints(d *driver, slice discoveryv1.EndpointSlice) bool {
	m := d.members[v1beta1.EngineComponent]
	for _, cr := range m.revisions {
		name := query.PerRevisionServiceName(d.opts.ServiceName, v1beta1convert.ComponentTypeToWorkload(m.component), query.RevisionHashFromControllerRevisionName(cr.Name))
		if slice.Labels[discoveryv1.LabelServiceName] == name {
			return true
		}
	}
	return false
}

func checkDeletingEndpoint(t *testing.T, d *driver, name string, serving *bool) {
	t.Helper()
	var slices discoveryv1.EndpointSliceList
	if err := d.cluster.cli.List(context.Background(), &slices); err != nil {
		t.Fatal(err)
	}
	var matches int
	for _, slice := range slices.Items {
		if !routedEngineEndpoints(d, slice) {
			continue
		}
		for _, ep := range slice.Endpoints {
			if ep.TargetRef == nil || ep.TargetRef.Name != name {
				continue
			}
			matches++
			if serving == nil || !ptr.Equal(ep.Conditions.Serving, serving) || ptr.Deref(ep.Conditions.Ready, true) || !ptr.Deref(ep.Conditions.Terminating, false) {
				t.Errorf("unexpected endpoint for %s: %+v", name, ep.Conditions)
			}
		}
	}
	if (serving == nil && matches != 0) || (serving != nil && matches != 1) {
		t.Errorf("%d endpoints for %s, serving=%v", matches, name, serving)
	}
}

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

// A gang reports the state of each member and its endpoints.

const gangWalk = `scenario: a-gang-loses-one-pod
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 2, workers: 3, image: registry.example.com/runtime:v1, restartPolicy: None}
      decoder: {replicas: 2, workers: 3, image: registry.example.com/runtime:v1, restartPolicy: None}
  config: {requeue: 5s}
timeline:
  - tick: 1
`

const gangAnnotationWalk = `scenario: edit-the-engine-gangs
cells: [run/example-cell]
initial:
  service:
    components:
      engine:
        replicas: 2
        workers: 3
        image: registry.example.com/runtime:v1
        annotations: {release: one}
        updateStrategy: {type: InPlaceIfPossible}
timeline:
  - tick: 1
  - tick: 2
    events: [{spec.templateAnnotations: {annotations: {engine: {release: two}}}}]
  - tick: 3
`

func gangWalkPods(t *testing.T, d *driver) map[string]*corev1.Pod {
	t.Helper()
	list := &corev1.PodList{}
	if err := d.cluster.cli.List(t.Context(), list, client.InNamespace(d.opts.Namespace)); err != nil {
		t.Fatal(err)
	}
	pods := map[string]*corev1.Pod{}
	for i := range list.Items {
		pods[list.Items[i].Name] = &list.Items[i]
	}
	return pods
}

func checkGangRow(t *testing.T, d *driver, total, ready, serving int32) {
	t.Helper()
	checkGangRowDuringRefill(t, d, total, ready, serving, false)
}

func checkGangRowDuringRefill(t *testing.T, d *driver, total, ready, serving int32, refilling bool) {
	t.Helper()
	ir, err := d.replica(t.Context(), v1beta1.EngineComponent)
	if err != nil {
		t.Fatal(err)
	}
	if len(ir.Spec.Runners) != 2 || ir.Spec.Runners[0].Name != v1beta1.RunnerNameLeader || ir.Spec.Runners[0].Size != 1 ||
		ir.Spec.Runners[1].Name != v1beta1.RunnerNameWorker || ir.Spec.Runners[1].Size != 3 {
		t.Fatalf("projected runners = %+v", ir.Spec.Runners)
	}
	row := ir.Status.InstanceStatuses[1]
	phase, whole := v1beta1.OMENativeInstanceReady, int32(2)
	if serving < 4 {
		phase, whole = v1beta1.OMENativeInstanceRestarting, 1
	}
	if refilling {
		phase = v1beta1.OMENativeInstanceCreating
		op := row.Operation
		if op == nil || op.Type != v1beta1.InstanceOperationCreate || op.Step != workloadstatus.CreateStepCreatePods || op.TargetRevision != row.RunningRevision || op.ID == "" || op.StartedAt.IsZero() {
			t.Fatalf("expected a Create on the running revision, got %+v", op)
		}
	}
	if row.Index != 1 || !row.Admitted || row.PodCount != total || row.AvailablePodCount != ready || row.ServingPodCount != serving ||
		row.Phase != phase || (row.Operation != nil) != refilling || row.TargetRevision != "" || row.RunningRevision != ir.Status.CurrentRevision ||
		ir.Status.ReadyReplicas != whole || ir.Status.ServingReplicas != whole || ir.Status.AvailableReplicas != whole ||
		ir.Status.UpdatedReadyReplicas != whole || ir.Status.UpdatedReplicas != 2 || ir.Status.Replicas != 2 {
		t.Fatalf("expected %d present, %d Ready, %d serving and %d complete Instances: %+v", total, ready, serving, whole, ir.Status)
	}
}

func checkGangEndpoints(t *testing.T, d *driver, pods map[string]*corev1.Pod) {
	t.Helper()
	list := &discoveryv1.EndpointSliceList{}
	if err := d.cluster.cli.List(t.Context(), list); err != nil {
		t.Fatal(err)
	}
	listed := map[string][]string{}
	for _, slice := range list.Items {
		service := &corev1.Service{}
		key := client.ObjectKey{Namespace: slice.Namespace, Name: slice.Labels[discoveryv1.LabelServiceName]}
		if err := d.cluster.cli.Get(t.Context(), key, service); err != nil {
			t.Fatal(err)
		}
		headless := service.Spec.ClusterIP == corev1.ClusterIPNone
		if service.Spec.PublishNotReadyAddresses != headless {
			t.Errorf("%s publishes unready addresses = %v", service.Name, service.Spec.PublishNotReadyAddresses)
		}
		for _, endpoint := range slice.Endpoints {
			ref := endpoint.TargetRef
			if ref == nil || pods[ref.Name] == nil {
				t.Fatalf("unexpected endpoint %+v", endpoint)
			}
			listed[service.Name] = append(listed[service.Name], ref.Name)
			p := pods[ref.Name]
			if !labels.SelectorFromSet(service.Spec.Selector).Matches(labels.Set(p.Labels)) {
				t.Errorf("%s lists pod %s outside its selector", service.Name, p.Name)
			}
			c := endpoint.Conditions
			if ref.UID != p.UID || ref.Namespace != p.Namespace || ref.Kind != "Pod" || !slices.Equal(endpoint.Addresses, []string{p.Status.PodIP}) ||
				endpoint.NodeName == nil || *endpoint.NodeName != p.Spec.NodeName || c.Serving == nil || *c.Serving != isReady(p) ||
				c.Terminating == nil || *c.Terminating != (p.DeletionTimestamp != nil) ||
				c.Ready == nil || *c.Ready != (headless || (isReady(p) && p.DeletionTimestamp == nil)) {
				t.Fatalf("%s endpoint does not identify its pod: %+v", ref.Name, endpoint)
			}
		}
	}
	want := expectedGangEndpoints(t, d, pods)
	for _, names := range listed {
		slices.Sort(names)
	}
	if !maps.EqualFunc(listed, want, slices.Equal) {
		t.Fatalf("Services list %v, want %v", listed, want)
	}
}

func expectedGangEndpoints(t *testing.T, d *driver, pods map[string]*corev1.Pod) map[string][]string {
	t.Helper()
	want := map[string][]string{}
	for _, pod := range pods {
		if len(pod.Status.ContainerStatuses) == 0 {
			if pod.Status.Phase != corev1.PodPending || pod.Status.PodIP != "" || pod.Spec.NodeName != "" {
				t.Fatalf("expected %s to be Pending without a node or address", pod.Name)
			}
			continue
		}
		if pod.Spec.NodeName == "" || pod.Status.PodIP == "" {
			t.Fatalf("pod %s needs a node and address after its first kubelet report", pod.Name)
		}
		component := v1beta1.ComponentType(pod.Labels[constants.OMEComponentLabel])
		role := d.workloadKey(component).Component
		hash := pod.Labels[query.LabelRevisionHash]
		headless := query.PerRevisionHeadlessServiceName(d.opts.ServiceName, role, hash)
		want[headless] = append(want[headless], pod.Name)
		if d.members[component].publishesHeadlessEndpoints() {
			service := query.HeadlessServiceName(d.opts.ServiceName, role)
			want[service] = append(want[service], pod.Name)
		}
		if pod.Labels[query.LabelRunner] == types.RunnerLeader {
			service := query.PerRevisionServiceName(d.opts.ServiceName, role, hash)
			want[service] = append(want[service], pod.Name)
		}
	}
	for _, names := range want {
		slices.Sort(names)
	}
	return want
}

func checkGangRefusal(t *testing.T, walk, want string) {
	t.Helper()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err == nil {
		_, err = Run(t.Context(), s, Options{})
	}
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("want %q, got %v", want, err)
	}
}

// runGangTicks replays a walk and hands the driver to each after every tick.
func runGangTicks(t *testing.T, walk string, each func(d *driver, tick int)) {
	t.Helper()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(t.Context(), s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tick := range s.Timeline {
		if err := d.runTick(t.Context(), tick); err != nil {
			t.Fatal(err)
		}
		each(d, tick.Tick)
	}
}

// engineGangRow is the published row of one engine Instance.
func engineGangRow(t *testing.T, d *driver, index int32) (*v1beta1.OMENativeInstanceStatus, *v1beta1.InferenceReplicaStatus) {
	t.Helper()
	ir, err := d.replica(t.Context(), v1beta1.EngineComponent)
	if err != nil {
		t.Fatal(err)
	}
	for i := range ir.Status.InstanceStatuses {
		if ir.Status.InstanceStatuses[i].Index == index {
			return &ir.Status.InstanceStatuses[i], &ir.Status
		}
	}
	t.Fatalf("the engine publishes no row %d: %+v", index, ir.Status)
	return nil, nil
}

// Paired components coordinate rebuild starts, readiness and routing.

const pairedRebuildWalk = `scenario: paired-rebuild
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: example.com/runner:v1, updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}}
      decoder: {replicas: 6, image: example.com/runner:v1, updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 3, maxUnavailable: 0}}}
    pairingProtocol: pair-v1
    groups: [{components: [engine, decoder], blueGreen: {}}]
  config: {requeue: 10s, ratioTolerancePercent: 5, instanceReadyTimeout: 30m}
  replicas:
    engine: {nodeName: node-a, terminationGracePeriodSeconds: 60}
    decoder: {nodeName: node-a, terminationGracePeriodSeconds: 60}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 5s
      - spec.pairingProtocol: {protocol: null}
  - tick: 3
    events:
      - clock.advance: 5s
  - tick: 4
    events:
      - clock.advance: 5s
      - member.surgePodCreated: {component: decoder, index: 0}
  - tick: 5
    events:
      - clock.advance: 5s
      - member.recreateStarted: {component: engine, index: 0}
      - member.surgePodCreated: {component: decoder, index: 1}
  - tick: 6
    events:
      - clock.advance: 5s
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}
`

func checkSurgeDeadlines(t *testing.T, views []TickView, timeout time.Duration) {
	t.Helper()
	for i := 3; i < len(views); i++ {
		rows := recreateRows(t, views[i].Replicas[v1beta1.DecoderComponent])
		for index, start := range []TickView{views[3], views[4]} {
			if views[i].Tick < start.Tick {
				continue
			}
			op := rows[index].Operation
			if op == nil || op.Step != types.UpdateStepSurge {
				t.Fatalf("tick %d decoder %d has operation %+v", views[i].Tick, index, op)
			}
			want := metav1.Time{}
			if timeout > 0 {
				want = metav1.NewTime(start.Now.Add(timeout))
			}
			if !op.StartedAt.Time.Equal(start.Now) || !op.Deadline.Equal(&want) {
				t.Errorf("tick %d decoder %d opened at %s with deadline %s, want %s and %s", views[i].Tick, index, op.StartedAt, op.Deadline, start.Now, want)
			}
		}
	}
}

func pairedStartPermission(t *testing.T, walk string) error {
	t.Helper()
	ctx := context.Background()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		return err
	}
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		return err
	}
	for _, tick := range s.Timeline {
		starts := map[v1beta1.ComponentType]int32{}
		for _, ev := range tick.Events {
			if ev.ID != RecreateStarted && ev.ID != "member.surgePodCreated" {
				continue
			}
			c := v1beta1.ComponentType(ev.Args.Component)
			if err := pairedStartAllowed(ctx, t, d, c, *ev.Args.Index, starts[c]); err != nil {
				return fmt.Errorf("tick %d, %s Instance %d: %w", tick.Tick, c, *ev.Args.Index, err)
			}
			starts[c]++
		}
		if err := d.runTick(ctx, tick); err != nil {
			return err
		}
	}
	return nil
}

func pairedStartAllowed(ctx context.Context, t *testing.T, d *driver, c v1beta1.ComponentType, index, started int32) error {
	t.Helper()
	m := d.members[c]
	ir, err := d.replica(ctx, c)
	if err != nil {
		return err
	}
	if ir.Spec.Paused {
		return fmt.Errorf("the replica is paused")
	}
	if !m.target.projectedOn(ir) {
		return fmt.Errorf("the replica has not received the target")
	}
	strategy := v1beta1convert.UpdateStrategyToWorkload(*ir.Spec.Lifecycle.UpdateStrategy)
	rows := v1beta1convert.InstanceStatusSliceToWorkload(recreateRows(t, ir))
	size := *ir.Spec.Replicas
	prior := escalation.CurrentUnavailableInFlight(rows)
	budget := escalation.PerComponentMaxUnavailableBudget(strategy.RollingUpdate, size)
	surge, unavailable := int32(0), started
	if strategy.Type == types.UpdateStrategySurgeThenDrain {
		prior = escalation.CurrentSurgeInFlight(rows)
		budget = escalation.PerComponentMaxSurgeBudget(strategy.RollingUpdate, size)
		surge, unavailable = started, 0
	}
	if total, denied := escalation.BudgetDenies(budget, prior, started); denied {
		return fmt.Errorf("starting would use %d slots from a budget of %d", total, budget)
	}
	return pairedGroupAllows(ctx, d, m, index, strategy.Type, surge, unavailable)
}

func pairedGroupAllows(ctx context.Context, d *driver, m *member, index int32, strategy types.UpdateStrategyType, surge, unavailable int32) error {
	running, err := d.revisionName(ctx, m, m.row(index).running)
	if err != nil {
		return err
	}
	target, err := d.ensureRevision(ctx, m, m.target)
	if err != nil {
		return err
	}
	service, err := d.liveService(ctx)
	if err != nil {
		return err
	}
	defaults := coordination.GroupDefaults{RatioTolerancePercent: d.cfg.RatioTolerancePercent}
	allowed, gate, reason := coordination.EvaluateUpdateGate(ctx, irstatus.NewReader(d.cluster.cli, irstatus.Decoder{}),
		service, m.component, running, target, nil, defaults, strategy, surge, unavailable)
	if !allowed {
		return fmt.Errorf("%s refused the start: %s", gate, reason)
	}
	return nil
}

const pairingProbeWalk = `scenario: decoder-passes-its-probe-before-serving
cells: ["run/example-cell"]
initial:
  service:
    pairingProtocol: pair-v1
    groups: [{components: [engine, decoder], blueGreen: {}}]
    components:
      engine:
        replicas: 1
        image: example.com/runner:v1
        env: [{name: TEST_STARTUP_DELAY, value: "40"}]
        updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}
      decoder:
        replicas: 1
        image: example.com/runner:v1
        env: [{name: TEST_STARTUP_DELAY, value: "15"}]
        updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}
  config: {requeue: 10s, ratioTolerancePercent: 5, instanceReadyTimeout: 30m}
  replicas:
    engine: {nodeName: node-a, terminationGracePeriodSeconds: 60}
    decoder: {nodeName: node-b, terminationGracePeriodSeconds: 60}
timeline:
  - tick: 1
  - tick: 2
    events: [{clock.advance: 5s}, {spec.pairingProtocol: {protocol: pair-v2}}]
  - tick: 3
    events: [{clock.advance: 5s}]
  - tick: 4
    events: [{clock.advance: 5s}, {member.surgePodCreated: {component: decoder, index: 0, ordinal: 1}}]
  - tick: 5
    events: [{clock.advance: 5s}, {member.surgePodCreated: {component: engine, index: 0, ordinal: 1}}]
  - tick: 6
    events: [{clock.advance: 5s}]
  - tick: 7
    events: [{clock.advance: 5s}, {pod.containersReady: {component: decoder, index: 0, ordinal: 1}}]
  - tick: 8
    events: [{clock.advance: 5s}, {pod.ready: {component: decoder, index: 0, ordinal: 1}}]
  - tick: 9
    events: [{spec.pairingProtocol: {protocol: pair-v3}}]
`

func checkProbeConditions(t *testing.T, pod *corev1.Pod, tick int, containers, gate, ready bool) {
	t.Helper()
	gotContainers, gotGate, gotReady := podreadiness.IsContainersReady(pod), podreadiness.IsServing(pod), podreadiness.IsPodReady(pod)
	if gotContainers != containers || gotGate != gate || gotReady != ready {
		t.Errorf("tick %d %s ContainersReady/gate/PodReady = %t/%t/%t, want %t/%t/%t",
			tick, pod.Name, gotContainers, gotGate, gotReady, containers, gate, ready)
	}
	if len(pod.Status.ContainerStatuses) != 1 || pod.Status.ContainerStatuses[0].Ready != containers {
		t.Errorf("tick %d runner statuses %+v, want one runner with Ready=%t", tick, pod.Status.ContainerStatuses, containers)
	}
}

func checkProbeTime(t *testing.T, pod *corev1.Pod, kind corev1.PodConditionType, want time.Time) {
	t.Helper()
	for _, condition := range pod.Status.Conditions {
		if condition.Type == kind && condition.LastTransitionTime.Time.Equal(want) {
			return
		}
	}
	t.Errorf("%s needs %s transition at %v, got %+v", pod.Name, kind, want, pod.Status.Conditions)
}

const routingProtocolWalk = `scenario: routing-service-protocol
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: &side
        replicas: 3
        image: registry.example.com/runtime:v1
        updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}
      decoder: *side
    groups: [{components: [engine, decoder], blueGreen: {}}]
timeline:
  - tick: 1
  - tick: 2
    events: [{spec.pairingProtocol: {protocol: pair-v1}}]
  - tick: 3
  - tick: 4
    events: [{member.surgePodCreated: {component: decoder, index: 0}}]
  - tick: 5
    events: [{member.readyOnTarget: {component: decoder, index: 0}}]
  - tick: 6
`

func splitDecoderTraffic(t *testing.T, protocol string) (*driver, *corev1.Service, Tick) {
	t.Helper()
	s, err := Parse([]byte(routingProtocolWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	last := len(s.Timeline) - 1
	for _, tick := range s.Timeline[:last] {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
	}
	isvc, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	targets := isvc.Status.Components[v1beta1.DecoderComponent].Traffic
	if len(targets) != 2 {
		t.Fatalf("decoder publishes %v, want traffic on both revisions", targets)
	}
	for _, target := range targets {
		if target.PairingProtocol == protocol {
			svc := &corev1.Service{}
			if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: isvc.Namespace, Name: target.RevisionName}, svc); err != nil {
				t.Fatal(err)
			}
			return d, svc, s.Timeline[last]
		}
	}
	t.Fatalf("decoder traffic %v has no target using protocol %q", targets, protocol)
	return nil, nil, Tick{}
}

// An update selects images, environment and probes from the template for each revision.

// scaleUnderARollbackWalk stages eight engines at the first step of a
// canary, four on version 2 beside four on version 1, and then the operator
// rolls the canary back. The service pass of that tick points the replica
// at version 1 again while the four version 2 engines still run.
const scaleUnderARollbackWalk = `scenario: scale-under-a-rollback
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 8, image: registry.example.com/runtime:v1}
    groups:
      - components: [engine]
        canary:
          steps:
            - {capacity: "50%", traffic: 50, pause: {duration: 20s}}
            - {capacity: "100%", traffic: 100}
  config: {requeue: 10s, parkedRequeue: 1m, defaultReadyTimeout: 10m}
timeline:
  - tick: 1
    note: settled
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
      - verb.rollback
`

const templateEditWalk = `scenario: edit-serving-templates
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1, autoSync: true}
    annotations: {owner: team-a}
    components:
      engine: {replicas: 2, updateStrategy: {type: InPlaceIfPossible}}
      decoder: {replicas: 1, updateStrategy: {type: RecreatePod}}
      router: {replicas: 1}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
`

func checkAnnotationRevision(t *testing.T, c v1beta1.ComponentType, want map[string]string, before, edit, published TickView) string {
	t.Helper()
	oldIR := before.Replicas[c]
	old := oldIR.Status.CurrentRevision
	projected := edit.Replicas[c]
	template := projected.Spec.Runners[0].Template
	if !maps.Equal(template.Annotations, want) || !apiequality.Semantic.DeepEqual(template.Spec, oldIR.Spec.Runners[0].Template.Spec) ||
		projected.Status.UpdateRevision != old || len(edit.Revisions) != len(before.Revisions) {
		t.Fatalf("%s should project the annotation before publishing a revision: %+v", c, projected)
	}
	next := published.Replicas[c].Status.UpdateRevision
	if old == "" || next == "" || next == old || published.Replicas[c].Status.CurrentRevision != old {
		t.Fatalf("%s projected %q, then published current %q and target %q", c, old, published.Replicas[c].Status.CurrentRevision, next)
	}
	for _, cr := range published.Revisions {
		if cr.Name != next {
			continue
		}
		data, err := revision.PayloadFromControllerRevision(cr)
		if err != nil || data == nil || data.PodMeta == nil || !maps.Equal(data.PodMeta.Annotations, want) || !apiequality.Semantic.DeepEqual(data.PodSpec, &template.Spec) {
			t.Fatalf("%s stored the wrong template: %+v, %v", next, data, err)
		}
		return next
	}
	t.Fatalf("%s has no stored target revision %s", c, next)
	return ""
}

func checkAnnotationPods(t *testing.T, c v1beta1.ComponentType, next string, before, published, done TickView) {
	t.Helper()
	if len(published.Pods[c]) != len(before.Pods[c]) || len(done.Pods[c]) != len(before.Pods[c]) {
		t.Fatalf("%s changed its pod count during publication or convergence", c)
	}
	for i, pod := range done.Pods[c] {
		original := before.Pods[c][i]
		if _, ok := published.Pods[c][i].Annotations["release"]; ok || published.Pods[c][i].UID != original.UID {
			t.Fatalf("publishing the target changed an old pod: %+v", published.Pods[c][i])
		}
		if pod.Annotations["release"] != "two" || pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(next) ||
			!apiequality.Semantic.DeepEqual(original.Spec, pod.Spec) || !isReady(pod) {
			t.Fatalf("%s failed to serve the new annotations on the original spec: %+v", pod.Name, pod)
		}
		if (pod.UID == original.UID) != (c == v1beta1.EngineComponent) {
			t.Errorf("%s pod UID was %q and is %q", pod.Name, original.UID, pod.UID)
		}
		if c == v1beta1.EngineComponent && !apiequality.Semantic.DeepEqual(original.Status.ContainerStatuses, pod.Status.ContainerStatuses) {
			t.Errorf("patching %s restarted its runner: %+v", pod.Name, pod.Status.ContainerStatuses)
		}
	}
}

const failingCheck = `[ -z "$TEST_UNREADY" ] && [ ! -e /tmp/unready ] && wget -q -O /dev/null -T 2 http://127.0.0.1:8080/never-ready`

const pushWithProbe = `scenario: push-with-a-failing-prefill-probe
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1, autoSync: true}
    components:
      engine:
        replicas: 12
        annotations: {ome.io/deploymentMode: OMENative}
        instanceReadyTimeout: 90s
        updateStrategy: {type: RecreatePod, rollingUpdate: {maxUnavailable: 10%, maxSurge: 0}}
      decoder:
        replicas: 8
        annotations: {ome.io/deploymentMode: OMENative}
        instanceReadyTimeout: 90s
        updateStrategy: {type: RecreatePod, rollingUpdate: {maxUnavailable: 10%, maxSurge: 0}}
    groups:
      - {components: [engine, decoder], rollingUpdate: {}, maintainRatio: {tolerance: 5}}
  replicas:
    engine: {nodeName: node-a}
    decoder: {nodeName: node-b}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.templateAnnotations:
          annotations: {engine: {example.com/rev: v2}, decoder: {example.com/rev: v2}}
          readinessProbes:
            engine: {exec: {command: [sh, -c, '` + failingCheck + `']}, periodSeconds: 2, failureThreshold: 2}
`

const pushWalk = `scenario: push-that-carries-a-runner-and-annotations
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1, autoSync: true}
    components:
      engine: {replicas: 2}
      decoder: {replicas: 2}
      router: {replicas: 2}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
`

func pushViews(t *testing.T, events string) []TickView {
	t.Helper()
	var views []TickView
	if _, err := runWalk(t, pushWalk+events, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	return views
}

// runtimeWalk is a service whose engine renders the runtime it names and
// whose decoder names an image of its own.
const runtimeWalk = `scenario: runtime
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1}
    components:
      engine: {replicas: 2}
      decoder: {replicas: 2, image: registry.example.com/decoder:v1}
    groups:
      - components: [engine, decoder]
        rollingUpdate: {}
  config: {requeue: 10s}
timeline:
  - tick: 1
    note: settled
  - tick: 2
    events:
      - replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - ctrl.resync
`

func runText(t *testing.T, text string) string {
	t.Helper()
	s, err := Parse([]byte(text), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	trace, err := Run(context.Background(), s, Options{})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	return trace
}

func wantLines(t *testing.T, trace string, lines ...string) {
	t.Helper()
	for _, want := range lines {
		if !strings.Contains(trace, want) {
			t.Errorf("trace lacks %q\n%s", want, trace)
		}
	}
}

func wantNoLines(t *testing.T, trace string, lines ...string) {
	t.Helper()
	for _, unwanted := range lines {
		if strings.Contains(trace, unwanted) {
			t.Errorf("trace carries %q\n%s", unwanted, trace)
		}
	}
}

func runtimeEditWithSelection(selection string) string {
	text := strings.Replace(runtimeWalk, "runtime: {image:", "runtime: {components: [engine, decoder, router], image:", 1)
	return strings.Replace(text, "replica.targetBumped[runtime]: {image:", "replica.targetBumped[runtime]: {"+selection+", image:", 1)
}

const runtimeGang = `scenario: runtime-worker
cells: [run/example-cell]
initial:
  service:
    runtime: {image: example.com/runtime:v1}
    components:
      engine: {replicas: 2, workers: 1, restartPolicy: None}
timeline:
  - tick: 1
`

func hasEnv(env []corev1.EnvVar, name, value string) bool {
	return slices.Contains(env, corev1.EnvVar{Name: name, Value: value})
}
