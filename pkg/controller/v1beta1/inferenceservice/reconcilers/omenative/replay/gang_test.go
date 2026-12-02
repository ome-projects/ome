package replay

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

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

func TestGangTemplateAnnotationRoll(t *testing.T) {
	const batches = `  - tick: 4
    events: [{clock.advance: 5s}, {ir.straggling: {component: engine, trailing: 1}}]
  - tick: 5
    events: [{clock.advance: 5s}, {ir.converged: {component: engine}}]
`
	for _, strategy := range []string{"InPlaceIfPossible", "InPlaceOnly"} {
		t.Run(strategy, func(t *testing.T) {
			walk := strings.Replace(gangAnnotationWalk, "InPlaceIfPossible", strategy, 1) + batches
			var views []TickView
			if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
				t.Fatal(err)
			}
			engine := v1beta1.EngineComponent
			old := views[0].Replicas[engine].Status.CurrentRevision
			next := checkAnnotationRevision(t, engine, map[string]string{"release": "two"}, views[0], views[1], views[2])
			for i, view := range views[2:] {
				checkGangAnnotationBatch(t, views[i+1], view, i, old, next)
			}
		})
	}
}

func checkGangAnnotationBatch(t *testing.T, before, after TickView, updated int, old, next string) {
	t.Helper()
	prior, pods := enginePods(before), enginePods(after)
	if len(pods) != 8 {
		t.Fatalf("tick %d published %d engine pods, want two gangs of four", after.Tick, len(pods))
	}
	current := old
	if updated == 2 {
		current = next
	}
	status := after.Replicas[v1beta1.EngineComponent].Status
	if status.UpdatedReplicas != int32(updated) || status.ReadyReplicas != 2 || status.ServingReplicas != 2 ||
		status.CurrentRevision != current || status.UpdateRevision != next {
		t.Fatalf("tick %d should have %d updated gangs, both serving, current %s and target %s: %+v", after.Tick, updated, current, next, status)
	}
	for index := range 2 {
		release, revision := "one", old
		setNumber := int64(1)
		if index >= 2-updated {
			release, revision = "two", next
			setNumber = 2
		}
		if row := engineRow(t, after, int32(index)); row.Incarnation != setNumber {
			t.Fatalf("tick %d gang %d is on set %d, want %d", after.Tick, index, row.Incarnation, setNumber)
		}
		for _, member := range []string{"leader-0", "worker-0", "worker-1", "worker-2"} {
			name := fmt.Sprintf("svc-a-engine-%d-%s", index, member)
			pod := requirePodSet(t, after, name, setNumber)
			checkGangAnnotationPod(t, name, prior[name], pod, release, revision, index == 2-updated)
		}
	}
	t.Logf("tick %d: 8 pods, %d on release=one, %d on release=two, %d of 2 gangs updated", after.Tick, 8-4*updated, 4*updated, updated)
}

func checkGangAnnotationPod(t *testing.T, name string, before, after *corev1.Pod, release, revision string, replaced bool) {
	t.Helper()
	if before == nil || after == nil {
		t.Fatalf("expected pod %s before and after the batch", name)
	}
	if after.Annotations["release"] != release || after.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(revision) ||
		after.UID == "" || (before.UID != after.UID) != replaced || !isReady(after) ||
		before.Spec.Containers[0].Image != after.Spec.Containers[0].Image {
		t.Fatalf("%s should serve release=%s on %s, replaced=%t: UID %s became %s, annotations %v, labels %v",
			name, release, revision, replaced, before.UID, after.UID, after.Annotations, after.Labels)
	}
	if after.Status.PodIP == "" || (before.Status.PodIP != after.Status.PodIP) != replaced ||
		(!replaced && !apiequality.Semantic.DeepEqual(before.Status, after.Status)) {
		t.Fatalf("%s has unexpected address or runner history: before %+v, after %+v", name, before.Status, after.Status)
	}
}

func TestGangTemplateAnnotationWaitsForADeletingWorker(t *testing.T) {
	walk := gangAnnotationWalk + `  - tick: 4
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 1, runner: worker, ordinal: 1, gracePeriodSeconds: 30}
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	before, after := enginePods(views[2]), enginePods(views[3])
	status := views[3].Replicas[v1beta1.EngineComponent].Status
	if len(after) != 8 || status.UpdatedReplicas != 1 || status.ReadyReplicas != 2 || status.ServingReplicas != 1 ||
		status.CurrentRevision != views[2].Replicas[v1beta1.EngineComponent].Status.CurrentRevision {
		t.Fatalf("one gang should wait on its old revision with all four pods listed: %d pods, status %+v", len(after), status)
	}
	for name, p := range before {
		if p.Labels[query.LabelInstanceIdx] != "1" {
			continue
		}
		pod := after[name]
		deleting := name == "svc-a-engine-1-worker-1"
		if pod == nil || pod.UID != p.UID || pod.Labels[query.LabelRevisionHash] != p.Labels[query.LabelRevisionHash] ||
			pod.Annotations["release"] != "one" || (pod.DeletionTimestamp != nil) != deleting {
			t.Fatalf("expected %s to keep its UID and old template, deleting=%t: %+v", name, deleting, pod)
		}
	}
}

func TestGangRecreateWaitsForAllOldPods(t *testing.T) {
	walk := strings.Replace(gangAnnotationWalk, "InPlaceIfPossible", "RecreatePod", 1) + `  - tick: 4
    events: [{member.recreateStarted: {component: engine, index: 1}}]
  - tick: 5
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 1, runner: worker, ordinal: 1, gracePeriodSeconds: 30}
`
	build := "    events: [{member.surgePodCreated: {component: engine, index: 1}}]\n"
	if _, err := runWalk(t, walk+"  - tick: 6\n"+build, nil); err == nil || !strings.Contains(err.Error(), "old pod") {
		t.Fatalf("starting a replacement while the old gang is listed returned %v", err)
	}
	views := recreateViews(t, walk+`  - tick: 6
    events:
      - clock.advance: 30s
      - member.capacityLost[oldRevision]: {component: engine, index: 1, gone: true}
  - tick: 7
`+build+`  - tick: 8
    events:
      - member.readyOnTarget: {component: engine, index: 1}
      - member.oldPodsGone: {component: engine, index: 1}
`)
	for i, count := range []int32{4, 0, 4} {
		view := views[4+i]
		row := engineRow(t, view, 1)
		if row.Incarnation != 2 || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain ||
			row.PodCount != count || row.ServingPodCount != 0 {
			t.Fatalf("tick %d should publish an open drain with %d pods and none serving: %+v", view.Tick, count, row)
		}
	}
	for name, pod := range enginePods(views[3]) {
		if pod.Labels[query.LabelInstanceIdx] != "1" {
			continue
		}
		old := requirePodSet(t, views[4], name, 1)
		fresh := requirePodSet(t, views[6], name, 2)
		if old.UID != pod.UID || fresh.UID == old.UID || fresh.Annotations["release"] != "two" {
			t.Errorf("%s had UID %s during deletion and %s on the new template", name, old.UID, fresh.UID)
		}
	}
	if done := engineRow(t, views[7], 1); done.Operation != nil || done.ServingPodCount != 4 {
		t.Errorf("the four serving replacements should complete the rebuild: %+v", done)
	}
}

func TestGangLosesOnePod(t *testing.T) {
	for _, loss := range []struct {
		role    string
		ordinal int
		serving int32
	}{
		{"leader", 0, 0},
		{"worker", 1, 3},
	} {
		t.Run(loss.role, func(t *testing.T) {
			walk := gangWalk + fmt.Sprintf(`  - tick: 2
    events:
      - clock.advance: 5s
      - member.capacityLost[oldRevision]: {component: engine, index: 1, runner: %s, ordinal: %d, gone: true}
  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 1}}]
  - tick: 4
    events: [{member.readyOnTarget: {component: engine, index: 1}}]
`, loss.role, loss.ordinal)
			s, err := Parse([]byte(walk), Vocabulary{})
			if err != nil {
				t.Fatal(err)
			}
			d, err := newDriver(t.Context(), s, Options{})
			if err != nil {
				t.Fatal(err)
			}
			lostName := fmt.Sprintf("svc-a-engine-1-%s-%d", loss.role, loss.ordinal)
			var initial map[string]*corev1.Pod
			for _, tick := range s.Timeline {
				if err := d.runTick(t.Context(), tick); err != nil {
					t.Fatal(err)
				}
				pods := checkGangLossTick(t, d, tick.Tick, lostName, loss.serving, initial)
				if tick.Tick == 1 {
					checkGangNames(t, pods)
					initial = pods
				}
			}
		})
	}
}

// checkGangLossTick reads one tick of a walk that deletes one pod of engine
// gang 1 at tick 2, creates it again at tick 3 and readies it at tick 4.
// It returns the pods the tick left.
func checkGangLossTick(t *testing.T, d *driver, tick int, lostName string, lossServing int32, initial map[string]*corev1.Pod) map[string]*corev1.Pod {
	t.Helper()
	pods := gangWalkPods(t, d)
	ready, total, serving := int32(4), int32(4), int32(4)
	if tick == 2 || tick == 3 {
		ready, serving = 3, lossServing
	}
	if tick == 2 {
		total = 3
	}
	checkGangRow(t, d, total, ready, serving)
	checkGangEndpoints(t, d, pods)
	if tick == 1 {
		return pods
	}
	if len(pods) != 12+int(total) {
		t.Fatalf("tick %d: got %d pods with %d in the affected gang", tick, len(pods), total)
	}
	for name, before := range initial {
		if name != lostName && !apiequality.Semantic.DeepEqual(before, pods[name]) {
			t.Fatalf("tick %d changed peer %s: before %+v, after %+v", tick, name, before, pods[name])
		}
	}
	after := pods[lostName]
	if tick == 2 {
		if after != nil {
			t.Fatalf("deleted pod %s still exists", lostName)
		}
		return pods
	}
	if after == nil || after.UID == initial[lostName].UID || isReady(after) != (tick == 4) ||
		!apiequality.Semantic.DeepEqual(after.Labels, initial[lostName].Labels) {
		t.Fatalf("tick %d: expected the replacement of %s on its revision, got %+v", tick, lostName, after)
	}
	return pods
}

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

func checkGangNames(t *testing.T, pods map[string]*corev1.Pod) {
	t.Helper()
	if len(pods) != 16 {
		t.Fatalf("two gangs on each side need 16 pods, got %d", len(pods))
	}
	uids := map[string]bool{}
	addresses := map[string]bool{}
	for _, side := range []string{"engine", "decoder"} {
		for index := range 2 {
			for role, count := range map[string]int{"leader": 1, "worker": 3} {
				for ordinal := range count {
					checkGangMember(t, pods, uids, addresses, side, index, role, ordinal)
				}
			}
		}
	}
}

// checkGangMember reads one pod of a settled gang: its labels, a UID, a node
// and an address no other pod has, its conditions and its runner.
func checkGangMember(t *testing.T, pods map[string]*corev1.Pod, uids, addresses map[string]bool, side string, index int, role string, ordinal int) {
	t.Helper()
	name := fmt.Sprintf("svc-a-%s-%d-%s-%d", side, index, role, ordinal)
	p := pods[name]
	if p == nil || p.Labels[query.LabelRunner] != role || p.Labels[query.LabelPodOrdinal] != strconv.Itoa(ordinal) ||
		p.Labels[query.LabelPodGroup] != fmt.Sprintf("svc-a-%s-%d", side, index) ||
		p.Labels[query.LabelInstanceIdx] != strconv.Itoa(index) || p.Labels[query.LabelRevisionHash] == "" ||
		p.UID == "" || uids[string(p.UID)] || p.Spec.NodeName == "" || p.Status.PodIP == "" || addresses[p.Status.PodIP] || p.DeletionTimestamp != nil ||
		p.Status.Phase != corev1.PodRunning || !isReady(p) || metav1.GetControllerOf(p) == nil {
		t.Fatalf("unexpected pod at %s: %+v", name, p)
	}
	uids[string(p.UID)] = true
	addresses[p.Status.PodIP] = true
	if !slices.Equal(p.Status.PodIPs, []corev1.PodIP{{IP: p.Status.PodIP}}) {
		t.Fatalf("%s has different primary pod addresses: %s and %v", name, p.Status.PodIP, p.Status.PodIPs)
	}
	for _, condition := range []corev1.PodConditionType{corev1.PodScheduled, corev1.PodInitialized, corev1.ContainersReady, query.ServingConditionType} {
		if !slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == condition && c.Status == corev1.ConditionTrue
		}) {
			t.Fatalf("%s needs %s=True, got %v", name, condition, p.Status.Conditions)
		}
	}
	runner := p.Status.ContainerStatuses[0]
	if !runner.Ready || runner.State.Running == nil || runner.RestartCount != 0 ||
		runner.Name != p.Spec.Containers[0].Name || runner.Image != p.Spec.Containers[0].Image {
		t.Fatalf("%s runner = %+v", name, runner)
	}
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

func TestGangLossRefusesUnknownPods(t *testing.T) {
	for _, tc := range []struct{ name, args, want string }{
		{"missing index", "runner: leader", "needs an Instance index"},
		{"missing role", "index: 0, ordinal: 0", "needs runner leader or worker"},
		{"empty role", "index: 0, runner: ''", "needs runner leader or worker"},
		{"wrong role", "index: 0, runner: default", "needs runner leader or worker"},
		{"leader ordinal", "index: 0, runner: leader, ordinal: 1", "ordinal 1 does not exist"},
		{"worker ordinal", "index: 0, runner: worker, ordinal: 3", "ordinal 3 does not exist"},
		{"negative ordinal", "index: 0, runner: worker, ordinal: -1", "ordinal -1 does not exist"},
		{"missing row", "index: 2, runner: worker", "no row 2"},
		{"wrong revision", "index: 0, runner: worker, image: example:v2", "has no worker pod at ordinal 0 on example:v2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := "member.capacityLost: {component: engine, gone: true, " + tc.args + "}"
			checkGangRefusal(t, gangWalk+"  - tick: 2\n    events: ["+event+"]\n", tc.want)
		})
	}
	const loss = "member.capacityLost: {component: engine, index: 0, runner: leader, gone: true}"
	checkGangRefusal(t, gangWalk+"  - tick: 2\n    events: ["+loss+", "+loss+"]\n", "has no leader pod")
	checkGangRefusal(t, strings.ReplaceAll(gangWalk, "workers: 3, ", "")+"  - tick: 2\n    events: ["+loss+"]\n", "single default runner")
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

func TestGangPodShapes(t *testing.T) {
	seed := func(pods string) string {
		return strings.Replace(gangWalk, "  config:", "  replicas:\n    engine:\n      pods: "+pods+"\n  config:", 1)
	}
	for _, tc := range []struct{ walk, want string }{
		{strings.Replace(gangWalk, "workers: 3", "workers: -1", 1), "negative worker count"},
		{strings.Replace(gangWalk, "engine:", "router:", 1), "router has no leader or worker"},
		{seed("[{index: 1, ordinal: 0}]"), "needs runner leader or worker"},
		{seed("[{index: 1, runner: worker, ordinal: 3}]"), "ordinal 3 does not exist"},
		{seed("[{index: 5, runner: leader}]"), "needs an existing row"},
		{seed("[{index: 1, runner: leader}, {index: 1, runner: leader}]"), "leader pod at ordinal 0 twice"},
	} {
		checkGangRefusal(t, tc.walk, tc.want)
	}
	walk := seed("[{index: 1, runner: worker, ordinal: 2, ready: true}]")
	_, err := runWalk(t, walk, func(view TickView) {
		pods := view.Pods[v1beta1.EngineComponent]
		status := view.Replicas[v1beta1.EngineComponent].Status
		if len(pods) != 1 || pods[0].Name != "svc-a-engine-1-worker-2" || !isReady(pods[0]) ||
			status.InstanceStatuses[1].ServingPodCount != 0 || status.ServingReplicas != 0 || status.ReadyReplicas != 0 {
			t.Errorf("expected one Ready worker on a side with no complete gang: %+v, %+v", pods, status)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestGangPodRefill(t *testing.T) {
	const push = "      - spec.revision[new]: {component: engine, image: example:v2}\n"
	const surge = "      - member.surgePodCreated: {component: engine, index: 0, replacement: 2}\n"
	const remove = "      - member.capacityLost: {component: engine, index: 2, runner: worker, ordinal: 2, gone: true}\n"
	const refill = "      - member.surgePodCreated: {component: engine, index: 2}\n"
	const ready = "      - member.readyOnTarget: {component: engine, index: 2}\n"
	const promote = "      - member.oldPodsGone: {component: engine, index: 0}\n"
	start := gangWalk + "  - tick: 2\n    events:\n" + push + "  - tick: 3\n    events:\n"
	checkGangRefusal(t, start+"      - member.surgePodCreated: {component: engine, index: 0, ordinal: 1}\n", "own ordinals")
	checkGangRefusal(t, start+"      - member.surgePodCreated: {component: engine, index: 0}\n", "separate replacement index")
	checkGangRefusal(t, start+surge+remove+ready, "full set of container probes")
	checkGangRefusal(t, start+surge+ready+remove+promote, "every worker Ready")
	const drain = "      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}\n"
	const rebuild = "      - member.surgePodCreated: {component: engine, index: 0}\n"
	checkGangRefusal(t, start+drain+rebuild+promote, "every worker Ready")
	const giveUp = "      - member.surgeFailed: {component: engine, index: 0}\n"
	checkGangRefusal(t, start+surge+ready+giveUp, "replacement gang of Instance 0 of engine is Ready")
	if _, err := runWalk(t, start+surge+ready+remove+giveUp, nil); err != nil {
		t.Fatal(err)
	}
	walk := start + surge + "  - tick: 4\n    events:\n" + remove + refill + ready + promote
	var first map[string]*corev1.Pod
	_, err := runWalk(t, walk, func(v TickView) {
		pods := enginePods(v)
		if v.Tick == 3 {
			if len(pods) != 12 {
				t.Fatalf("expected three gangs of four, got %d pods", len(pods))
			}
			first = pods
		}
		if v.Tick != 4 {
			return
		}
		if len(pods) != 8 {
			t.Fatalf("expected two settled gangs, got %d pods", len(pods))
		}
		for name, p := range pods {
			old := first[name]
			replaced := name == "svc-a-engine-2-worker-2"
			if old == nil || !isReady(p) || p.UID == "" || (p.UID != old.UID) != replaced || p.Labels[query.LabelRevisionHash] != old.Labels[query.LabelRevisionHash] {
				t.Fatalf("unexpected replacement at %s: was %+v, now %+v", name, old, p)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestGangPodReadiness(t *testing.T) {
	walk := gangWalk + `  - tick: 2
    events:
      - clock.advance: 5s
      - member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 1}
`
	var before map[string]*corev1.Pod
	_, err := runWalk(t, walk, func(v TickView) {
		pods := enginePods(v)
		if v.Tick == 1 {
			before = pods
			return
		}
		const name = "svc-a-engine-1-worker-1"
		p, old := pods[name], before[name]
		if p == nil || old == nil || p.UID != old.UID || p.Spec.NodeName != old.Spec.NodeName ||
			p.Status.Phase != corev1.PodRunning || p.Status.ContainerStatuses[0].State.Running == nil || p.Status.ContainerStatuses[0].Ready {
			t.Fatalf("expected the same running worker, now unready: %+v", p)
		}
		checkRunnerReadiness(t, p, false, metav1.NewTime(v.Now))
		gate := slices.IndexFunc(p.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == query.ServingConditionType })
		if gate < 0 || p.Status.Conditions[gate].Status != corev1.ConditionFalse {
			t.Errorf("unready worker still has a serving gate: %+v", p.Status.Conditions)
		}
		row := v.Replicas[v1beta1.EngineComponent].Status.InstanceStatuses[1]
		if row.PodCount != 4 || row.ServingPodCount != 3 || row.AvailablePodCount != 3 || row.Phase != v1beta1.OMENativeInstanceRestarting {
			t.Errorf("expected four existing pods and three serving: %+v", row)
		}
		for name, peer := range before {
			if name != p.Name && !apiequality.Semantic.DeepEqual(peer, pods[name]) {
				t.Errorf("loss changed peer %s", name)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestGangEndpointReadiness(t *testing.T) {
	walk := gangWalk + `  - tick: 2
    events:
      - clock.advance: 1s
      - member.capacityLost: {component: engine, index: 1, runner: leader}
  - tick: 3
    events: [{member.readyOnTarget: {component: engine, index: 1, listedAfter: 5s}}]
  - tick: 4
    events: [{clock.advance: 5s}]
`
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(t.Context(), s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	const name = "svc-a-engine-1-leader-0"
	for _, tick := range s.Timeline {
		if err := d.runTick(t.Context(), tick); err != nil {
			t.Fatal(err)
		}
		list := &discoveryv1.EndpointSliceList{}
		if err := d.cluster.cli.List(t.Context(), list); err != nil {
			t.Fatal(err)
		}
		found := 0
		for _, slice := range list.Items {
			headless := strings.HasSuffix(slice.Labels[discoveryv1.LabelServiceName], "-headless")
			for _, ep := range slice.Endpoints {
				if ep.TargetRef.Name != name {
					continue
				}
				found++
				serving := tick.Tick != 2 && (headless || tick.Tick != 3)
				if *ep.Conditions.Serving != serving || *ep.Conditions.Ready != (headless || serving) {
					t.Errorf("tick %d: %s endpoint = %+v", tick.Tick, slice.Name, ep.Conditions)
				}
			}
		}
		if found != 2 {
			t.Errorf("tick %d: expected the leader in two Services, found it in %d", tick.Tick, found)
		}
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

var gangMemberNames = []string{"svc-a-engine-1-leader-0", "svc-a-engine-1-worker-0", "svc-a-engine-1-worker-1", "svc-a-engine-1-worker-2"}

// Under RecreateInstanceOnPodRestart, which a gang also has when it declares
// no policy, the engine answers a lost pod by building the whole gang again.
// A walk may not fill one name beside the pods that stayed.
func TestGangRefillFollowsTheRestartPolicy(t *testing.T) {
	const loss = "  - tick: 2\n    events:\n      - member.capacityLost[oldRevision]: {component: engine, index: 1, runner: worker, ordinal: 1, gone: true}\n"
	const rest = "      - member.capacityLost[oldRevision]: {component: engine, index: 1, gone: true}\n"
	const refill = "  - tick: 3\n    events: [{member.surgePodCreated: {component: engine, index: 1}}]\n"
	for _, policy := range []string{"", ", restartPolicy: RecreateInstanceOnPodRestart"} {
		walk := strings.ReplaceAll(gangWalk, ", restartPolicy: None", policy)
		checkGangRefusal(t, walk+loss+refill, "builds the whole gang again")
		var before map[string]*corev1.Pod
		runGangTicks(t, walk+loss+rest+refill, func(d *driver, tick int) {
			pods := gangWalkPods(t, d)
			if tick == 1 {
				before = pods
			}
			if tick != 3 {
				return
			}
			for _, name := range gangMemberNames {
				if pods[name] == nil || pods[name].UID == before[name].UID {
					t.Errorf("policy %q: %s is no new pod after the whole gang was built again: %+v", policy, name, pods[name])
				}
			}
		})
	}
}

func TestGangRefusesAnOldWorkerReturnDuringARollout(t *testing.T) {
	const push = "  - tick: 2\n    events:\n      - spec.revision[new]: {component: engine, image: example:v2}\n  - tick: 3\n    events:\n      - member.surgePodCreated: {component: engine, index: 0, replacement: 2}\n"
	const loss = "  - tick: 4\n    events:\n      - clock.advance: 5s\n      - member.capacityLost[oldRevision]: {component: engine, index: 1, runner: worker, ordinal: 1, gone: true}\n"
	const back = "    events: [{pod.stableBack: {component: engine, index: 1}}]\n"
	checkGangRefusal(t, gangWalk+push+loss+"  - tick: 5\n"+back, "old revision during a rollout")
	const surge = "    events: [{member.surgePodCreated: {component: engine, index: 1}}]\n"
	checkGangRefusal(t, gangWalk+push+loss+"  - tick: 5\n"+surge, "still has a pod on")
	unset := strings.ReplaceAll(gangWalk, ", restartPolicy: None", "")
	checkGangRefusal(t, unset+"  - tick: 2\n  - tick: 3\n"+loss+"  - tick: 5\n"+back, "builds the whole gang again")
	checkGangRefusal(t, gangWalk+"  - tick: 2\n"+back, "no pod is back")
}

func TestGangPodStaysListedDuringDeletion(t *testing.T) {
	for _, tc := range []struct {
		role    string
		ordinal int
		serving int32
	}{{"worker", 1, 3}, {"leader", 0, 0}} {
		t.Run(tc.role, func(t *testing.T) {
			walk := strings.Replace(gangWalk, "  config:", "  replicas:\n    engine: {nodeName: node-a}\n  config:", 1)
			pod := fmt.Sprintf("component: engine, index: 1, runner: %s, ordinal: %d", tc.role, tc.ordinal)
			walk += fmt.Sprintf(`  - tick: 2
    events:
      - clock.advance: 5s
      - member.capacityLost[oldRevision]: {%s, gracePeriodSeconds: 30}
  - tick: 3
    events: [{clock.advance: 30s}]
  - tick: 4
    events:
      - member.capacityLost[oldRevision]: {%s, gone: true}
`, pod, pod)
			name := fmt.Sprintf("svc-a-engine-1-%s-%d", tc.role, tc.ordinal)
			var before *corev1.Pod
			runGangTicks(t, walk, func(d *driver, tick int) {
				pods := gangWalkPods(t, d)
				checkGangEndpoints(t, d, pods)
				switch tick {
				case 1:
					before = pods[name]
					if before == nil || !isReady(before) || before.Spec.NodeName != "node-a" {
						t.Fatalf("expected a Ready pod on node-a, got %+v", before)
					}
				case 2, 3:
					checkDeletingGangMember(t, d, before, pods[name], tc.serving)
				case 4:
					if pods[name] != nil {
						t.Fatalf("%s is still listed after removal", name)
					}
					checkGangRow(t, d, 3, 3, tc.serving)
				}
			})
		})
	}
}

func checkDeletingGangMember(t *testing.T, d *driver, before, pod *corev1.Pod, serving int32) {
	t.Helper()
	deadline := d.opts.Start.Add(35 * time.Second)
	if pod == nil || pod.UID != before.UID || pod.DeletionTimestamp == nil || !pod.DeletionTimestamp.Time.Equal(deadline) ||
		pod.DeletionGracePeriodSeconds == nil || *pod.DeletionGracePeriodSeconds != 30 || !apiequality.Semantic.DeepEqual(before.Status, pod.Status) {
		t.Fatalf("expected %s to keep its UID and status with deadline %v, got %+v", before.Name, deadline, pod)
	}
	row, status := engineGangRow(t, d, 1)
	if row.Phase != v1beta1.OMENativeInstanceRestarting || row.PodCount != 4 || row.AvailablePodCount != 3 || row.ServingPodCount != serving ||
		status.ReadyReplicas != 2 || status.UpdatedReadyReplicas != 2 || status.AvailableReplicas != 1 || status.ServingReplicas != 1 {
		t.Fatalf("expected 4 listed pods, 3 available and %d serving, with 2 Ready gangs and 1 available and serving: %+v", serving, status)
	}
}

// pod.stableBack on a gang brings back the names the gang is short of: one
// leader at ordinal 0 and each worker at its own ordinal.
func TestGangStableBackKeepsTheGangsNames(t *testing.T) {
	walk := gangWalk + `  - tick: 2
    events:
      - clock.advance: 1s
      - member.capacityLost[oldRevision]: {component: engine, index: 1, runner: leader, gone: true}
      - member.capacityLost[oldRevision]: {component: engine, index: 1, runner: worker, ordinal: 0, gone: true}
      - member.capacityLost[oldRevision]: {component: engine, index: 1}
  - tick: 3
    events: [{pod.stableBack: {component: engine, index: 1}}]
`
	var before map[string]*corev1.Pod
	runGangTicks(t, walk, func(d *driver, tick int) {
		pods := gangWalkPods(t, d)
		if tick == 1 {
			before = pods
		}
		if tick != 3 {
			return
		}
		if len(pods) != 16 {
			t.Fatalf("expected the 16 pods the walk began with, got %d", len(pods))
		}
		for name, old := range before {
			p := pods[name]
			fresh := name == "svc-a-engine-1-leader-0" || name == "svc-a-engine-1-worker-0"
			if p == nil || !isReady(p) || (p.UID != old.UID) != fresh {
				t.Errorf("unexpected pod at %s after the gang came back: %+v", name, p)
			}
		}
	})
}

// A gang that is lost whole and comes back within one tick is four new pods.
func TestGangStableBackInOneTickBuildsNewPods(t *testing.T) {
	walk := gangWalk + `  - tick: 2
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 1, gone: true}
      - pod.stableBack: {component: engine, index: 1}
`
	var before map[string]*corev1.Pod
	runGangTicks(t, walk, func(d *driver, tick int) {
		pods := gangWalkPods(t, d)
		if tick == 1 {
			before = pods
			return
		}
		for _, name := range gangMemberNames {
			if p := pods[name]; p == nil || !isReady(p) || p.UID == before[name].UID {
				t.Errorf("expected a new Ready pod at %s, got %+v", name, p)
			}
		}
	})
}

// A pod that loses readiness keeps its address, on the pod and in both Services.
func TestGangPodKeepsItsAddress(t *testing.T) {
	walk := gangWalk + "  - tick: 2\n    events:\n      - clock.advance: 5s\n      - member.capacityLost[oldRevision]: {component: engine, index: 1, runner: leader}\n"
	const name = "svc-a-engine-1-leader-0"
	var address string
	runGangTicks(t, walk, func(d *driver, tick int) {
		pods := gangWalkPods(t, d)
		if tick == 1 {
			address = pods[name].Status.PodIP
			return
		}
		if p := pods[name]; address == "" || isReady(p) || p.Status.PodIP != address || len(p.Status.PodIPs) != 1 || p.Status.PodIPs[0].IP != address {
			t.Errorf("expected the unready leader to keep the address %q, got %+v", address, p.Status)
		}
		checkGangEndpoints(t, d, pods)
	})
}

// A gang pod whose runner is Ready while its serving gate is off is not Ready
// as Kubernetes reads it, and its gang is neither available nor serving.
func TestGangPodReadyWithItsGateOff(t *testing.T) {
	var list []string
	for index := range 2 {
		for _, member := range []string{"leader, ordinal: 0", "worker, ordinal: 0", "worker, ordinal: 1", "worker, ordinal: 2"} {
			gate := ""
			if index == 1 && member == "worker, ordinal: 2" {
				gate = ", serving: false"
			}
			list = append(list, fmt.Sprintf("{index: %d, runner: %s, ready: true%s}", index, member, gate))
		}
	}
	walk := strings.Replace(gangWalk, "  config:", "  replicas:\n    engine:\n      pods: ["+strings.Join(list, ", ")+"]\n  config:", 1)
	runGangTicks(t, walk, func(d *driver, _ int) {
		p := gangWalkPods(t, d)["svc-a-engine-1-worker-2"]
		if p == nil || isReady(p) || !p.Status.ContainerStatuses[0].Ready {
			t.Fatalf("expected a Ready runner on a pod that is not Ready: %+v", p)
		}
		row, status := engineGangRow(t, d, 1)
		if row.PodCount != 4 || row.AvailablePodCount != 3 || row.ServingPodCount != 3 ||
			status.ReadyReplicas != 2 || status.AvailableReplicas != 1 || status.ServingReplicas != 1 {
			t.Errorf("expected 3 of 4 pods available and serving, and 1 gang of 2 available: %+v", status)
		}
	})
}

// member.readyOnTarget readies the pod that came back and leaves the Ready
// pods of its gang as they are: a late listing of the new pod does not take
// the leader out of its Service.
func TestGangReadyOnTargetLeavesReadyPeers(t *testing.T) {
	walk := gangWalk + `  - tick: 2
    events:
      - clock.advance: 1s
      - member.capacityLost[oldRevision]: {component: engine, index: 1, runner: worker, ordinal: 1, gone: true}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 1}
      - member.readyOnTarget: {component: engine, index: 1, listedAfter: 5s}
`
	var before map[string]*corev1.Pod
	runGangTicks(t, walk, func(d *driver, tick int) {
		pods := gangWalkPods(t, d)
		if tick == 1 {
			before = pods
		}
		if tick != 3 {
			return
		}
		for name, old := range before {
			if name != "svc-a-engine-1-worker-1" && !apiequality.Semantic.DeepEqual(old, pods[name]) {
				t.Errorf("readying the returned worker changed %s", name)
			}
		}
		checkGangEndpoints(t, d, pods)
	})
}

// A gang that a roll builds again at its own index publishes the recreate step.
func TestGangRebuiltAtItsIndexPublishesTheRecreateStep(t *testing.T) {
	walk := gangWalk + `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: example:v2}
  - tick: 3
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
      - member.surgePodCreated: {component: engine, index: 0}
`
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick != 3 {
			return
		}
		row, _ := engineGangRow(t, d, 0)
		if row.Phase != v1beta1.OMENativeInstanceUpdating || row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationUpdate ||
			row.Operation.Step != types.UpdateStepDrain || row.PodCount != 4 || row.ServingPodCount != 0 {
			t.Errorf("expected gang 0 under an Update at the Drain step with four new pods: %+v", row)
		}
	})
}

// A gang that is being created counts as created when its leader and every
// worker are Ready, not when every pod that is present is.
func TestGangCreateAttemptWaitsForEveryMember(t *testing.T) {
	walk := strings.Replace(gangWalk, "  config:", "  replicas:\n    engine: {current: none}\n  config:", 1) + `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0, runner: worker, ordinal: 2, gone: true}
      - member.readyOnTarget: {component: engine, index: 0, runner: leader, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 0, runner: worker, ordinal: 0, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 0, runner: worker, ordinal: 1, containersOnly: true}
`
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick != 2 {
			return
		}
		row, status := engineGangRow(t, d, 0)
		if row.Phase != v1beta1.OMENativeInstanceCreating || row.RunningRevision != "" || row.PodCount != 3 || row.ServingPodCount != 0 || row.AvailablePodCount != 0 || status.ReadyReplicas != 0 {
			t.Errorf("expected gang 0 to keep creating with three ready container probes: %+v", row)
		}
	})
}

// The service declares the gang's leader and its width, as a cluster's does.
func TestGangServiceSpecDeclaresTheWorkers(t *testing.T) {
	runGangTicks(t, gangWalk, func(d *driver, _ int) {
		isvc, err := d.liveService(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if isvc.Spec.Engine == nil || isvc.Spec.Decoder == nil || isvc.Spec.Engine.Leader == nil || isvc.Spec.Decoder.Leader == nil {
			t.Fatalf("the service declares no leader on a side: %+v", isvc.Spec)
		}
		for side, workers := range map[string]*v1beta1.WorkerSpec{"engine": isvc.Spec.Engine.Worker, "decoder": isvc.Spec.Decoder.Worker} {
			if workers == nil || workers.Size == nil || *workers.Size != 3 {
				t.Errorf("the %s declares no three workers: %+v", side, workers)
			}
		}
	})
}
