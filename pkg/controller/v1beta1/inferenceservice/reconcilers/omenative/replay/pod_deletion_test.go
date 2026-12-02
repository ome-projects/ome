package replay

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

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

// deletingPodCase is one pod deleted with a grace period: the first pod of
// the Instance or the surge pod beside it, with its runner Ready or not.
type deletingPodCase struct {
	variant string
	ordinal int
	ready   bool
}

func (tc deletingPodCase) name() string {
	if tc.ready {
		return tc.variant
	}
	return tc.variant + "-unready"
}

// walk pushes a revision and creates the surge pod at tick 2, deletes the
// case's pod with 20 seconds of grace at tick 3 and removes it at tick 5.
func (tc deletingPodCase) walk() string {
	push := `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - member.surgePodCreated: {component: engine, index: 0}
`
	if tc.ready || tc.ordinal == 0 {
		push += "      - member.readyOnTarget: {component: engine, index: 0}\n"
	}
	event := "      - member.capacityLost[" + tc.variant + "]: {component: engine, index: 0, "
	return podDeletionWalk + push + "  - tick: 3\n    events:\n      - clock.advance: 2s\n" + event + "gracePeriodSeconds: 20}\n" +
		"  - tick: 4\n    events: [{clock.advance: 3s}]\n  - tick: 5\n    events:\n" + event + "gone: true}\n"
}

func TestPodDeletionKeepsTheListedRunner(t *testing.T) {
	for _, tc := range []deletingPodCase{
		{"oldRevision", 0, true},
		{"newRevision", 1, true},
		{"newRevision", 1, false},
	} {
		t.Run(tc.name(), func(t *testing.T) {
			ctx := context.Background()
			s, err := Parse([]byte(tc.walk()), Vocabulary{})
			if err != nil {
				t.Fatal(err)
			}
			d, err := newDriver(ctx, s, Options{})
			if err != nil {
				t.Fatal(err)
			}
			var original, peer *corev1.Pod
			for _, tick := range s.Timeline {
				if err := d.runTick(ctx, tick); err != nil {
					t.Fatal(err)
				}
				if tick.Tick == 1 {
					continue
				}
				pods, err := d.memberPods(ctx, d.members[v1beta1.EngineComponent])
				if err != nil {
					t.Fatal(err)
				}
				switch tick.Tick {
				case 2:
					original, peer = tc.podsBeforeDeletion(t, d, pods.Items)
				case 5:
					checkPodRemoved(t, d, original, peer, pods.Items)
				default:
					tc.checkDeletingPod(t, d, tick.Tick, original, peer, pods.Items)
				}
			}
		})
	}
}

// podsBeforeDeletion returns the case's pod and the pod beside it as tick 2
// lists them. It fails unless the case's pod is scheduled, running and not
// deleting.
func (tc deletingPodCase) podsBeforeDeletion(t *testing.T, d *driver, pods []corev1.Pod) (original, peer *corev1.Pod) {
	t.Helper()
	if len(pods) != 2 {
		t.Fatalf("expected a source and a replacement, got %d pods", len(pods))
	}
	for i := range pods {
		if pods[i].Name == d.podName(v1beta1.EngineComponent, podState{ordinal: int32(tc.ordinal)}) {
			original = &pods[i]
		} else {
			peer = &pods[i]
		}
	}
	if original == nil || peer == nil || original.UID == "" || original.Spec.NodeName != "node-a" || ptr.Deref(original.Spec.TerminationGracePeriodSeconds, 0) != 45 ||
		original.DeletionTimestamp != nil || original.DeletionGracePeriodSeconds != nil || original.Status.Phase != corev1.PodRunning ||
		len(original.Status.ContainerStatuses) != 1 || original.Status.ContainerStatuses[0].State.Running == nil ||
		original.Status.ContainerStatuses[0].Ready != tc.ready {
		t.Fatalf("unexpected pod before deletion: %+v", original)
	}
	checkRunnerReadiness(t, original, tc.ready, metav1.NewTime(d.opts.Start))
	return original, peer
}

// checkPodRemoved fails unless the deleted pod is gone from reads, lists and
// endpoints and the pod beside it is the only one left.
func checkPodRemoved(t *testing.T, d *driver, original, peer *corev1.Pod, pods []corev1.Pod) {
	t.Helper()
	err := d.cluster.cli.Get(context.Background(), client.ObjectKeyFromObject(original), &corev1.Pod{})
	if !apierrors.IsNotFound(err) || len(pods) != 1 || pods[0].UID != peer.UID {
		t.Fatalf("after removal: pods=%v, get=%v", pods, err)
	}
	checkDeletingEndpoint(t, d, original.Name, nil)
}

// checkDeletingPod fails unless a read and a list show the deleted pod as the
// same pod with a deletion time 20 seconds after the request, its endpoint is
// terminating, and the row counts it listed and neither available nor serving.
func (tc deletingPodCase) checkDeletingPod(t *testing.T, d *driver, tick int, original, peer *corev1.Pod, pods []corev1.Pod) {
	t.Helper()
	ctx := context.Background()
	pod := &corev1.Pod{}
	if err := d.cluster.cli.Get(ctx, client.ObjectKeyFromObject(original), pod); err != nil || len(pods) != 2 {
		t.Fatalf("tick %d: list returned %d pods, get returned %v", tick, len(pods), err)
	}
	deadline := metav1.NewTime(d.opts.Start.Add(22 * time.Second))
	if !pod.DeletionTimestamp.Equal(&deadline) || ptr.Deref(pod.DeletionGracePeriodSeconds, 0) != 20 ||
		pod.UID != original.UID || pod.Generation != original.Generation+1 || pod.ResourceVersion == original.ResourceVersion ||
		!equality.Semantic.DeepEqual(pod.Spec, original.Spec) || !equality.Semantic.DeepEqual(pod.Status, original.Status) ||
		!equality.Semantic.DeepEqual(pod.Labels, original.Labels) || !equality.Semantic.DeepEqual(pod.Finalizers, original.Finalizers) {
		t.Fatalf("tick %d: graceful deletion changed the pod beyond its metadata: %+v", tick, pod)
	}
	for _, listed := range pods {
		if listed.UID == original.UID && !equality.Semantic.DeepEqual(&listed, pod) ||
			listed.UID != original.UID && (listed.UID != peer.UID || listed.DeletionTimestamp != nil) {
			t.Errorf("tick %d: unexpected pod in list: %+v", tick, listed)
		}
	}
	checkDeletingEndpoint(t, d, original.Name, &tc.ready)
	ir, err := d.replica(ctx, v1beta1.EngineComponent)
	if err != nil {
		t.Fatal(err)
	}
	row := ir.Status.InstanceStatuses[0]
	if row.PodCount != 2 || row.AvailablePodCount != 1 || row.ServingPodCount != 1 {
		t.Errorf("tick %d: listed, available, serving = %d, %d, %d", tick, row.PodCount, row.AvailablePodCount, row.ServingPodCount)
	}
}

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

func TestPodDeletionEndsWithANewUID(t *testing.T) {
	var old *corev1.Pod
	_, err := runWalk(t, podDeletionWalk+`  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 15}}]
  - tick: 3
    events: [{ir.converged: {component: engine}}]
`, func(view TickView) {
		pod := view.Pods[v1beta1.EngineComponent][0]
		switch view.Tick {
		case 2:
			if pod.DeletionTimestamp == nil {
				t.Fatal("expected the deleting pod")
			}
			old = pod
		case 3:
			if pod.UID == old.UID || pod.UID == "" || pod.Name != old.Name || pod.Labels[query.LabelRevisionHash] != old.Labels[query.LabelRevisionHash] ||
				pod.DeletionTimestamp != nil || pod.DeletionGracePeriodSeconds != nil || !pod.Status.ContainerStatuses[0].Ready {
				t.Fatalf("unexpected replacement under the same name: %+v", pod)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPodDeletionStableBackRestoresServing(t *testing.T) {
	const walk = `scenario: repair-stable-pod
cells: [run/example-cell]
initial:
  service:
    containerName: ome-container
    components:
      engine: {replicas: 1, image: registry.example.com/runtime:v1}
  replicas:
    engine: {nodeName: node-a, pods: [{index: 0, ordinal: %[1]d, ready: true}]}
timeline:
  - tick: 1
  - tick: 2
    events:
      - pod.image: {component: engine, index: 0, ordinal: %[1]d, image: registry.example.com/runtime:other}
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}
  - tick: 3
    events:
      - %[2]s
  - tick: 4
    events: [{pod.stableBack: {component: engine, index: 0}}]
`
	for _, tc := range []struct {
		name, event string
		ordinal     int
		listed      int
	}{
		{"while listed", "clock.advance: 1s", 0, 1},
		{"after removal", "member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			views, _ := runStablePodBack(t, fmt.Sprintf(walk, tc.ordinal, tc.event), "")
			engine := v1beta1.EngineComponent
			old := views[1].Pods[engine][0]
			if !isReady(old) || old.DeletionTimestamp == nil || old.UID == "" {
				t.Fatalf("expected a listed Ready pod with a deletion deadline, got %+v", old)
			}
			if got := len(views[2].Pods[engine]); got != tc.listed {
				t.Fatalf("before repair, got %d pods, want %d", got, tc.listed)
			}
			pods := views[3].Pods[engine]
			if len(pods) != 1 {
				t.Fatalf("after repair, got %d pods, want one", len(pods))
			}
			p := pods[0]
			if p.Name != old.Name || p.UID == "" || p.UID == old.UID || p.Labels[query.LabelRevisionHash] != old.Labels[query.LabelRevisionHash] ||
				p.DeletionTimestamp != nil || p.DeletionGracePeriodSeconds != nil || !isReady(p) ||
				p.Spec.Containers[0].Image != views[0].Pods[engine][0].Spec.Containers[0].Image {
				t.Errorf("expected a fresh Ready pod under %s on its original revision, got %s uid=%s revision=%s image=%s ready=%t deadline=%v grace=%v",
					old.Name, p.Name, p.UID, p.Labels[query.LabelRevisionHash], p.Spec.Containers[0].Image, isReady(p), p.DeletionTimestamp, p.DeletionGracePeriodSeconds)
			}
			row := engineRow(t, views[3], 0)
			if row.Phase != v1beta1.OMENativeInstanceReady || row.AvailablePodCount != 1 || row.ServingPodCount != 1 {
				t.Errorf("after repair, phase=%s available=%d serving=%d", row.Phase, row.AvailablePodCount, row.ServingPodCount)
			}
		})
	}
}

func TestPodDeletionRefusesAnImpossibleObservation(t *testing.T) {
	const begin = "member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 10}"
	for _, tc := range []struct{ name, fixture, events, reason string }{
		{"zero grace", "", strings.Replace(begin, ": 10", ": 0", 1), "positive grace period"},
		{"negative grace", "", strings.Replace(begin, ": 10", ": -2", 1), "positive grace period"},
		{"clock overflow", "", strings.Replace(begin, ": 10", ": 9223372036854775807", 1), "fits the walk's clock"},
		{"gone", "", strings.Replace(begin, "index:", "gone: true, index:", 1), "gone and listed"},
		{"no index", "", strings.Replace(begin, "index: 0, ", "", 1), "needs the index"},
		{"no pod", "", strings.Replace(begin, "index: 0", "index: 1", 1), "has no pod"},
		{"two pods", "nodeName: node-a, pods: [{index: 0, ordinal: 0}, {index: 0, ordinal: 1}]", begin, "matches multiple pods"},
		{"unscheduled", "pods: [{index: 0}]", begin, "unscheduled or terminal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := podDeletionWalk
			if tc.fixture != "" {
				walk = strings.Replace(walk, "nodeName: node-a", tc.fixture, 1)
			}
			_, err := runWalk(t, walk+"  - tick: 2\n    events:\n      - "+tc.events+"\n", nil)
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Errorf("got %v, want refusal containing %q", err, tc.reason)
			}
		})
	}
}

func TestPodDeletionCanShortenGrace(t *testing.T) {
	const requests = `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 30}}]
  - tick: 3
    events:
      - clock.advance: 5s
      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: %d}
`
	for _, tc := range []struct {
		name                        string
		request, grace, secondsLeft int64
		writes                      bool
	}{
		{"same grace", 30, 30, 25, false},
		{"longer grace", 40, 30, 25, false},
		{"shorter grace", 10, 10, 5, true},
		{"deadline is now", 5, 5, 0, true},
		{"deadline has passed", 3, 1, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var want *corev1.Pod
			var last TickView
			_, err := runWalk(t, podDeletionWalk+fmt.Sprintf(requests, tc.request), func(view TickView) {
				if view.Tick == 2 {
					want = view.Pods[v1beta1.EngineComponent][0].DeepCopy()
				}
				last = view
			})
			if err != nil {
				t.Fatal(err)
			}
			pod := last.Pods[v1beta1.EngineComponent][0]
			if changed := pod.ResourceVersion != want.ResourceVersion; changed != tc.writes {
				t.Errorf("second delete changed resource version = %t, want %t", changed, tc.writes)
			}
			deadline := metav1.NewTime(last.Now.Add(time.Duration(tc.secondsLeft) * time.Second))
			want.DeletionTimestamp, want.DeletionGracePeriodSeconds = &deadline, &tc.grace
			want.ResourceVersion = pod.ResourceVersion
			if !equality.Semantic.DeepEqual(pod, want) {
				t.Errorf("pod after second delete = %+v, want %+v", pod, want)
			}
		})
	}
}

func TestPodDeletionCanFollowCreationBetweenPasses(t *testing.T) {
	for _, create := range []string{"member.surgePodCreated", "ir.converged"} {
		t.Run(create, func(t *testing.T) {
			var source *corev1.Pod
			_, err := runWalk(t, podDeletionWalk+`  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - `+create+`: {component: engine}
      - member.capacityLost[newRevision]: {component: engine, index: 0, gracePeriodSeconds: 10}
`, func(view TickView) {
				if view.Tick == 1 {
					source = view.Pods[v1beta1.EngineComponent][0]
					return
				}
				checkDeletingReplacement(t, view, source)
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// checkDeletingReplacement fails unless the view lists, beside the source
// pod, one pod of another revision on the source's node whose deletion time
// is 10 seconds after the tick, and the source pod is not deleting.
func checkDeletingReplacement(t *testing.T, view TickView, source *corev1.Pod) {
	t.Helper()
	var matches int
	for _, pod := range view.Pods[v1beta1.EngineComponent] {
		if pod.UID == source.UID {
			if pod.DeletionTimestamp != nil {
				t.Error("the source received the replacement's deadline")
			}
			continue
		}
		matches++
		want := metav1.NewTime(view.Now.Add(10 * time.Second))
		if !pod.DeletionTimestamp.Equal(&want) || ptr.Deref(pod.DeletionGracePeriodSeconds, 0) != 10 ||
			pod.Labels[query.LabelRevisionHash] == source.Labels[query.LabelRevisionHash] || pod.Spec.NodeName != source.Spec.NodeName {
			t.Fatalf("unexpected deleting replacement: %+v", pod)
		}
	}
	if matches != 1 {
		t.Fatalf("got %d replacements, want one", matches)
	}
}

func TestPodDeletionRefusesATerminalPod(t *testing.T) {
	s, err := Parse([]byte(podDeletionWalk+`  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 10}}]
`), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	m := d.members[v1beta1.EngineComponent]
	pods, err := d.memberPods(ctx, m)
	if err != nil || len(pods.Items) != 1 {
		t.Fatalf("expected one pod, got %v, %v", pods, err)
	}
	pod := &pods.Items[0]
	pod.Status.Phase = corev1.PodSucceeded
	if err := d.cluster.cli.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if err := d.runTick(ctx, s.Timeline[1]); err == nil || !strings.Contains(err.Error(), "unscheduled or terminal") {
		t.Fatalf("expected refusal for a terminal pod, got %v", err)
	}
}

// The replica controller counts an Instance Ready from its containers. A
// deleted pod that is still Ready keeps its Instance in the Ready count and
// leaves the available and the serving count.
func TestPodDeletionKeepsTheInstanceReady(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "replicas: 1", "replicas: 2", 1) + `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 30}}]
  - tick: 3
    events: [{clock.advance: 3s}]
`
	_, err := runWalk(t, walk, func(view TickView) {
		if view.Tick == 1 {
			return
		}
		status := view.Replicas[v1beta1.EngineComponent].Status
		if status.ReadyReplicas != 2 || status.UpdatedReadyReplicas != 2 || status.AvailableReplicas != 1 || status.ServingReplicas != 1 {
			t.Errorf("tick %d: ready, updated and ready, available, serving = %d, %d, %d, %d, want 2, 2, 1, 1", view.Tick,
				status.ReadyReplicas, status.UpdatedReadyReplicas, status.AvailableReplicas, status.ServingReplicas)
		}
		if ready := apimeta.FindStatusCondition(status.Conditions, "Ready"); ready == nil || ready.Status != metav1.ConditionTrue || ready.Reason != "AllInstancesReady" {
			t.Errorf("tick %d: the Ready condition is %+v, want True for AllInstancesReady", view.Tick, ready)
		}
		if ready := view.Service.Status.GetCondition(v1beta1.EngineReady); ready == nil || !ready.IsTrue() {
			t.Errorf("tick %d: the service's EngineReady condition is %+v, want True", view.Tick, ready)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A push moves the roll target while the new pod of an open attempt is
// deleted and still Ready. A deleting pod does not count as Ready on its
// revision, so the attempt turns toward the new target.
func TestPodDeletionLeavesAnAttemptUnserved(t *testing.T) {
	_, err := runWalk(t, podDeletionWalk+`  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - member.surgePodCreated: {component: engine, index: 0}
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 3
    events:
      - member.capacityLost[newRevision]: {component: engine, index: 0, gracePeriodSeconds: 20}
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v3}
`, func(view TickView) {
		status := view.Replicas[v1beta1.EngineComponent].Status
		if row := status.InstanceStatuses[0]; view.Tick == 3 && row.TargetRevision != status.UpdateRevision {
			t.Errorf("the attempt keeps %s after the push to %s", row.TargetRevision, status.UpdateRevision)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A surge roll deletes the old pod once the new pod serves. The Instance
// stays available and serving on the pod that stays.
func TestPodDeletionKeepsASurgingInstanceServing(t *testing.T) {
	_, err := runWalk(t, podDeletionWalk+`  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - member.surgePodCreated: {component: engine, index: 0}
      - member.readyOnTarget: {component: engine, index: 0}
  - tick: 3
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}
  - tick: 4
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0}
`, func(view TickView) {
		status := view.Replicas[v1beta1.EngineComponent].Status
		if view.Tick >= 3 && (status.ReadyReplicas != 1 || status.AvailableReplicas != 1 || status.ServingReplicas != 1) {
			t.Errorf("ready, available, serving = %d, %d, %d, want 1, 1, 1", status.ReadyReplicas, status.AvailableReplicas, status.ServingReplicas)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPodDeletionOutlastsANewCreateTarget(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "nodeName: node-a", "current: none, nodeName: node-a", 1)
	walk += `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 30}
  - tick: 3
    events:
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 4
  - tick: 5
    events:
      - clock.advance: 5s
      - ir.converged: {component: engine}
`
	var views []TickView
	if _, err := runWalk(t, walk, func(v TickView) { views = append(views, v) }); err != nil {
		t.Fatal(err)
	}
	engine := v1beta1.EngineComponent
	old := views[1].Pods[engine]
	if len(old) != 1 || old[0].DeletionTimestamp == nil || isReady(old[0]) {
		t.Fatal("the starting pod must be unready and deleting")
	}
	for _, v := range views[3:] {
		st := v.Replicas[engine].Status
		row := engineRow(t, v, 0)
		if !equality.Semantic.DeepEqual(v.Pods[engine], old) || row.PodCount != 1 || row.TargetRevision != st.UpdateRevision ||
			st.UpdateRevision == views[1].Replicas[engine].Status.UpdateRevision || st.ReadyReplicas != 0 || st.ServingReplicas != 0 {
			t.Errorf("tick %d: the new Create target has %d pods in status, %d listed and %d serving Instances while the first pod is deleting",
				v.Tick, row.PodCount, len(v.Pods[engine]), st.ServingReplicas)
		}
	}
}
