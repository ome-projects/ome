package replay

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const gangPicture = `scenario: observe-engine
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 1, workers: 2, image: example.com/runner:v2}
  replicas:
    engine:
      current: example.com/runner:v1
      target: example.com/runner:v2
      rows:
        - {index: 0, phase: %s, runningRevision: example.com/runner:v1%s}
      pods:
        - {index: 0, runner: leader, ordinal: 0, revision: example.com/runner:v1, ready: true}
        - {index: 0, runner: worker, ordinal: 0, revision: example.com/runner:v1, ready: true}
        - {index: 0, runner: worker, ordinal: 1, revision: example.com/runner:v2, ready: true}
timeline:
  - tick: 1
`

const scaledPicture = `scenario: one-kept-index
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 1, image: example.com/runner:v1}
  replicas:
    engine:
      nodeName: node-a
      rows: [{index: 0}, {index: 1}]
      pods:
        - {index: 0, ordinal: 0, revision: example.com/runner:v1, ready: true}
        - {index: 1, ordinal: 0, revision: example.com/runner:v1, ready: true}
        - {index: 1, ordinal: 1, revision: example.com/runner:v2, ready: false}
timeline:
  - tick: 1
`

func TestGangCountsDuringARebuild(t *testing.T) {
	for _, tc := range []struct {
		name, phase, target string
		want                int32
	}{
		{"settled", "Ready", "", 1},
		{"rebuilding", "Updating", ", targetRevision: example.com/runner:v2", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := recreateViews(t, fmt.Sprintf(gangPicture, tc.phase, tc.target))[0]
			row := engineRow(t, v, 0)
			if (row.Operation != nil) != (tc.target != "") || row.ServingPodCount != 3 {
				t.Fatalf("3 pods should serve during %s, got %+v", tc.name, row)
			}
			checkEngineCounts(t, v, tc.want)
		})
	}
}

func TestServingCountAfterAnIndexLeavesThePlan(t *testing.T) {
	v := recreateViews(t, scaledPicture)[0]
	row := engineRow(t, v, 1)
	if row.PodCount != 2 || row.ServingPodCount != 1 {
		t.Fatalf("the extra index should have 1 of 2 pods serving, got %+v", row)
	}
	checkEngineCounts(t, v, 1)
}

func checkEngineCounts(t *testing.T, v TickView, want int32) {
	t.Helper()
	s := v.Replicas[v1beta1.EngineComponent].Status
	if s.ReadyReplicas != want || s.AvailableReplicas != want || s.ServingReplicas != want {
		t.Errorf("tick %d has %d ready, %d available and %d serving Instances, want %d of each",
			v.Tick, s.ReadyReplicas, s.AvailableReplicas, s.ServingReplicas, want)
	}
}

const (
	countTarget = "svc-a-engine-aaaa1111"
	countOther  = "svc-a-engine-bbbb2222"
)

var countStart = DefaultOptions().Start

// countCase is one direct componentCounts call. The zero fields read as
// an engine with no workers, the target revision and unknown endpoints.
type countCase struct {
	name             string
	component        v1beta1.ComponentType
	serviceReplicas  int32
	replicas         *int32
	workers          int32
	heldAttempts     int32
	rollToTarget     bool
	rows             []v1beta1.OMENativeInstanceStatus
	observations     []podCounts
	target           *string
	endpointsKnown   bool
	minReadySeconds  int32
	replicaNamespace string
	objects          []client.Object
	want             workload.ComponentCounters
}

func countRow(index int32, running string) v1beta1.OMENativeInstanceStatus {
	return v1beta1.OMENativeInstanceStatus{Index: index, RunningRevision: running}
}

func readyCountRow(index int32, running string) v1beta1.OMENativeInstanceStatus {
	row := countRow(index, running)
	row.Phase, row.PodCount, row.ServingPodCount = v1beta1.OMENativeInstanceReady, 1, 1
	return row
}

func observed(total, runnersReady, serving, available int32) podCounts {
	return podCounts{total: total, runnersReady: runnersReady, serving: serving, available: available}
}

func counters(ready, serving, available, updated, updatedReady int32) workload.ComponentCounters {
	return workload.ComponentCounters{ReadyReplicas: ready, ServingReplicas: serving,
		AvailableReplicas: available, UpdatedReplicas: updated, UpdatedReadyReplicas: updatedReady}
}

func countPod(name string, index int32, runner string, containersReady, podReady, serving bool) *corev1.Pod {
	condition := func(kind corev1.PodConditionType, ok bool) corev1.PodCondition {
		status := corev1.ConditionFalse
		if ok {
			status = corev1.ConditionTrue
		}
		return corev1.PodCondition{Type: kind, Status: status,
			LastTransitionTime: metav1.NewTime(countStart.Add(-2 * time.Minute))}
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns-a", Labels: map[string]string{
			constants.InferenceServicePodLabelKey: "svc-a", constants.OMEComponentLabel: "engine",
			query.LabelManagedBy: query.ManagedByOMENative, query.LabelInstanceIdx: fmt.Sprint(index),
			query.LabelRunner: runner, query.LabelRevisionHash: "aaaa1111",
		}},
		Spec: corev1.PodSpec{NodeName: "node-a"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			condition(corev1.ContainersReady, containersReady), condition(corev1.PodReady, podReady),
			condition(podreadiness.ConditionType, serving),
		}},
	}
}

func fullCountPod(name string, index int32, runner string) *corev1.Pod {
	return countPod(name, index, runner, true, true, true)
}

func countSlice(namespace, service, pod string, ready, terminating bool) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{Name: service + "-slice", Namespace: namespace,
			Labels: map[string]string{discoveryv1.LabelServiceName: service}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.1"},
			Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(ready), Terminating: ptr.To(terminating)},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Name: pod, Namespace: namespace}}},
	}
}

func runCountCases(t *testing.T, cases []countCase) {
	t.Helper()
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := runCountCase(t, testCase, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got != testCase.want {
				t.Errorf("counts = %+v, want %+v", got, testCase.want)
			}
		})
	}
}

func countFixture(t *testing.T, testCase countCase) (*driver, *member, *v1beta1.InferenceReplica, *memberVersion) {
	t.Helper()
	component := testCase.component
	if component == "" {
		component = v1beta1.EngineComponent
	}
	clock := clocktesting.NewFakeClock(countStart)
	cluster, err := newCluster(clock)
	if err != nil {
		t.Fatal(err)
	}
	d := &driver{opts: DefaultOptions(), clock: clock, cluster: cluster, service: ServiceState{
		Components: map[string]ComponentState{string(component): {Replicas: testCase.serviceReplicas}}}}
	for _, object := range testCase.objects {
		deleting := object.GetDeletionTimestamp() != nil
		if err := cluster.cli.Create(context.Background(), object); err != nil {
			t.Fatal(err)
		}
		if deleting {
			if err := cluster.cli.Delete(context.Background(), object); err != nil {
				t.Fatal(err)
			}
		}
	}
	m := &member{component: component, workers: testCase.workers, heldAttempts: testCase.heldAttempts}
	namespace := testCase.replicaNamespace
	if namespace == "" {
		namespace = "ns-a"
	}
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "svc-a-" + string(component), Namespace: namespace},
		Spec: v1beta1.InferenceReplicaSpec{Component: component, Replicas: testCase.replicas,
			MinReadySeconds: testCase.minReadySeconds, ParentRef: &v1beta1.ParentReference{Name: "svc-a"}},
	}
	var rollTarget *memberVersion
	if testCase.rollToTarget {
		rollTarget = &memberVersion{image: "example.com/runner:v2"}
		revision := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: countTarget, Namespace: "ns-a"}}
		if err := cluster.cli.Create(context.Background(), revision); err != nil {
			t.Fatal(err)
		}
		m.revisions = map[*memberVersion]*appsv1.ControllerRevision{rollTarget: revision}
	}
	return d, m, ir, rollTarget
}

func TestComponentCountsForSinglePodsInThePlan(t *testing.T) {
	full := observed(1, 1, 1, 1)
	none := observed(0, 0, 0, 0)
	updateToOther := countRow(0, countTarget)
	updateToOther.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, TargetRevision: countOther}
	updateToTarget := countRow(1, countTarget)
	updateToTarget.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, TargetRevision: countTarget}
	createToOther := countRow(2, countTarget)
	createToOther.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate, TargetRevision: countOther}
	updateToNothing := countRow(3, countTarget)
	updateToNothing.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate}
	runCountCases(t, []countCase{
		{name: "no rows count nothing", replicas: ptr.To[int32](2)},
		{name: "one full row on the target counts in all five", replicas: ptr.To[int32](1),
			rows: []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget)}, observations: []podCounts{full},
			want: counters(1, 1, 1, 1, 1)},
		{name: "ready serving and available read separate pod counts", replicas: ptr.To[int32](3),
			rows:         []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget), countRow(1, countOther), countRow(2, countOther)},
			observations: []podCounts{observed(2, 1, 0, 1), observed(1, 0, 1, 0), observed(1, 0, 1, 0)},
			want:         counters(1, 2, 1, 1, 1)},
		{name: "a row with no pods meets no threshold", replicas: ptr.To[int32](1),
			rows: []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget)}, observations: []podCounts{observed(0, 5, 5, 5)},
			want: counters(0, 0, 0, 1, 0)},
		{name: "updated and ready needs the runner count", replicas: ptr.To[int32](2),
			rows:         []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget), countRow(1, countTarget)},
			observations: []podCounts{observed(1, 0, 1, 1), observed(1, 1, 0, 0)}, want: counters(1, 1, 1, 2, 1)},
		{name: "an empty target updates nothing", replicas: ptr.To[int32](1), target: ptr.To(""),
			rows: []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget)}, observations: []podCounts{full},
			want: counters(1, 1, 1, 0, 0)},
		{name: "a row running nothing is not updated", replicas: ptr.To[int32](1),
			rows: []v1beta1.OMENativeInstanceStatus{countRow(0, "")}, observations: []podCounts{full},
			want: counters(1, 1, 1, 0, 0)},
		{name: "the same hash under another name is not the target", replicas: ptr.To[int32](1),
			rows: []v1beta1.OMENativeInstanceStatus{countRow(0, "other-engine-aaaa1111")}, observations: []podCounts{full},
			want: counters(1, 1, 1, 0, 0)},
		{name: "only an update to another revision holds a row off the target", replicas: ptr.To[int32](4),
			rows:         []v1beta1.OMENativeInstanceStatus{updateToOther, updateToTarget, createToOther, updateToNothing},
			observations: []podCounts{none, none, none, none}, want: counters(0, 0, 0, 3, 0)},
		{name: "each row reads the observation in its own place", replicas: ptr.To[int32](2),
			rows:         []v1beta1.OMENativeInstanceStatus{countRow(1, countTarget), countRow(0, countOther)},
			observations: []podCounts{full, none}, want: counters(1, 1, 1, 1, 1)},
		{name: "two rows at one index both count", replicas: ptr.To[int32](1),
			rows:         []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget), countRow(0, countOther)},
			observations: []podCounts{full, full}, want: counters(2, 2, 2, 1, 1)},
		{name: "observations past the last row count nothing", replicas: ptr.To[int32](1),
			rows: []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget)}, observations: []podCounts{full, full},
			want: counters(1, 1, 1, 1, 1)},
		{name: "the service count stands when the replica names none", serviceReplicas: 2,
			rows:         []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget), countRow(1, countTarget)},
			observations: []podCounts{full, full}, want: counters(2, 2, 2, 2, 2)},
		{name: "the replica count wins over the service count", serviceReplicas: 3, replicas: ptr.To[int32](1),
			rows:         []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget), countRow(1, countTarget)},
			observations: []podCounts{full, full}, want: counters(1, 1, 1, 2, 1)},
		{name: "a replica count of zero plans one instance", serviceReplicas: 3, replicas: ptr.To[int32](0),
			rows:         []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget), countRow(1, countTarget)},
			observations: []podCounts{full, full}, want: counters(1, 1, 1, 2, 1)},
		{name: "a negative replica count plans one instance", serviceReplicas: 3, replicas: ptr.To[int32](-2),
			rows:         []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget), countRow(1, countTarget)},
			observations: []podCounts{full, full}, want: counters(1, 1, 1, 2, 1)},
		{name: "a negative worker count counts as a single pod", replicas: ptr.To[int32](1), workers: -1,
			rows: []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget)}, observations: []podCounts{full},
			want: counters(1, 1, 1, 1, 1)},
		{name: "known endpoints do not change a single pod count", replicas: ptr.To[int32](1), endpointsKnown: true,
			rows: []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget)}, observations: []podCounts{full},
			want: counters(1, 1, 1, 1, 1)},
		{name: "the roll target keeps its serving row in a smaller plan", replicas: ptr.To[int32](1), rollToTarget: true,
			rows:         []v1beta1.OMENativeInstanceStatus{readyCountRow(0, countOther), readyCountRow(1, countTarget)},
			observations: []podCounts{none, full}, want: counters(1, 1, 1, 1, 1)},
		{name: "a held retry record moves its row out of a smaller plan", replicas: ptr.To[int32](1), heldAttempts: 1,
			rows:         []v1beta1.OMENativeInstanceStatus{readyCountRow(0, countTarget), readyCountRow(1, countOther)},
			observations: []podCounts{full, none}, want: counters(0, 0, 0, 1, 0)},
	})
}

func gangCountCase(objects ...client.Object) countCase {
	return countCase{replicas: ptr.To[int32](1), workers: 2, objects: objects,
		rows:         []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget)},
		observations: []podCounts{observed(0, 0, 0, 0)}}
}

func outsideCountCase(objects ...client.Object) countCase {
	none := observed(0, 0, 0, 0)
	return countCase{replicas: ptr.To[int32](1), objects: objects,
		rows:         []v1beta1.OMENativeInstanceStatus{countRow(0, countOther), countRow(1, countTarget)},
		observations: []podCounts{none, none}}
}

func leaderCountPod() *corev1.Pod { return fullCountPod("pod-leader", 0, types.RunnerLeader) }
func workerCountPod(name string) *corev1.Pod {
	return fullCountPod(name, 0, types.RunnerWorker)
}
func singleCountPod() *corev1.Pod { return fullCountPod("pod-one", 1, types.RunnerDefault) }

func TestComponentCountsThroughThePublisher(t *testing.T) {
	gang, outside := gangCountCase, outsideCountCase
	leader, worker, single := leaderCountPod, workerCountPod, singleCountPod
	cases := []countCase{}
	add := func(name string, testCase countCase, want workload.ComponentCounters) {
		testCase.name, testCase.want = name, want
		cases = append(cases, testCase)
	}
	add("a full gang counts from its pods", gang(leader(), worker("pod-w0"), worker("pod-w1")), counters(1, 1, 1, 1, 1))
	add("a gang short one worker counts only as updated", gang(leader(), worker("pod-w0")), counters(0, 0, 0, 1, 0))
	add("workers with no leader are ready and available but do not serve",
		gang(worker("pod-w0"), worker("pod-w1"), worker("pod-w2")), counters(1, 0, 1, 1, 1))
	containersOnly := countPod("pod-leader", 0, types.RunnerLeader, true, false, false)
	add("a leader that is not pod ready leaves its gang ready alone",
		gang(containersOnly, worker("pod-w0"), worker("pod-w1")), counters(1, 0, 0, 1, 1))
	noPods := gang()
	noPods.observations = []podCounts{observed(3, 3, 3, 3)}
	add("a gang observation counts nothing without pods", noPods, counters(0, 0, 0, 1, 0))
	emptyTarget := gang(leader(), worker("pod-w0"), worker("pod-w1"))
	emptyTarget.target = ptr.To("")
	add("a gang with an empty target is not updated", emptyTarget, counters(1, 1, 1, 0, 0))
	wrongComponent, wrongNamespace, noIndex := worker("pod-w0"), worker("pod-w1"), worker("pod-w2")
	wrongComponent.Labels[constants.OMEComponentLabel] = "decoder"
	wrongNamespace.Namespace = "ns-b"
	delete(noIndex.Labels, query.LabelInstanceIdx)
	add("pods outside the member selection do not fill a gang",
		gang(leader(), wrongComponent, wrongNamespace, noIndex), counters(0, 0, 0, 1, 0))
	add("a row outside the plan counts from its pod", outside(single()), counters(1, 1, 1, 1, 1))
	notReady := countPod("pod-two", 1, types.RunnerDefault, false, false, false)
	add("a row outside the plan needs its whole observed group", outside(single(), notReady), counters(0, 0, 0, 1, 0))
	failed := fullCountPod("pod-two", 1, types.RunnerDefault)
	failed.Status.Phase = corev1.PodFailed
	add("a failed pod does not hold back readiness outside the plan", outside(single(), failed), counters(1, 0, 0, 1, 1))
	deleting := single()
	deleting.Finalizers = []string{"example.com/keep"}
	deleting.DeletionTimestamp = &metav1.Time{Time: countStart}
	add("a deleting pod is ready but neither serving nor available", outside(deleting), counters(1, 0, 0, 1, 1))
	listedDeleting := outside(deleting.DeepCopy(),
		countSlice("ns-a", "svc-a-engine-headless", "pod-one", true, false))
	listedDeleting.endpointsKnown = true
	add("a listed deleting pod is available when endpoints are known", listedDeleting, counters(1, 0, 1, 1, 1))
	runCountCases(t, cases)
}

func TestPublisherAvailabilityAndTotals(t *testing.T) {
	full, none := observed(1, 1, 1, 1), observed(0, 0, 0, 0)
	outside, single := outsideCountCase, singleCountPod
	cases := []countCase{}
	add := func(name string, testCase countCase, want workload.ComponentCounters) {
		testCase.name, testCase.want = name, want
		cases = append(cases, testCase)
	}
	known := func(objects ...client.Object) countCase {
		testCase := outside(objects...)
		testCase.endpointsKnown = true
		return testCase
	}
	add("known endpoints with no slice leave a pod unavailable", known(single()), counters(1, 1, 0, 1, 1))
	add("the headless slice lists an available pod",
		known(single(), countSlice("ns-a", "svc-a-engine-headless", "pod-one", true, false)), counters(1, 1, 1, 1, 1))
	add("a slice for another service lists nothing",
		known(single(), countSlice("ns-a", "svc-a-engine", "pod-one", true, false)), counters(1, 1, 0, 1, 1))
	add("a terminating endpoint is not available",
		known(single(), countSlice("ns-a", "svc-a-engine-headless", "pod-one", true, true)), counters(1, 1, 0, 1, 1))
	add("an endpoint that is not ready is not available",
		known(single(), countSlice("ns-a", "svc-a-engine-headless", "pod-one", false, false)), counters(1, 1, 0, 1, 1))
	add("a slice listing another pod leaves this pod unavailable",
		known(single(), countSlice("ns-a", "svc-a-engine-headless", "pod-other", true, false)), counters(1, 1, 0, 1, 1))
	replicaNamespace := known(single(), countSlice("ns-b", "svc-a-engine-headless", "pod-one", true, false))
	replicaNamespace.replicaNamespace = "ns-b"
	add("endpoints are read in the replica namespace", replicaNamespace, counters(1, 1, 1, 1, 1))
	decoderPod := single()
	decoderPod.Labels[constants.OMEComponentLabel] = "decoder"
	decoder := known(decoderPod, countSlice("ns-a", "svc-a-decoder-headless", "pod-one", true, false))
	decoder.component = v1beta1.DecoderComponent
	add("a decoder reads its own pods and headless service", decoder, counters(1, 1, 1, 1, 1))
	window := func(age time.Duration, minReady int32) countCase {
		pod := single()
		pod.Status.Conditions[1].LastTransitionTime = metav1.NewTime(countStart.Add(-age))
		testCase := outside(pod)
		testCase.minReadySeconds = minReady
		return testCase
	}
	add("a pod inside its ready window is not available", window(59*time.Second, 60), counters(1, 1, 0, 1, 1))
	add("a pod at the end of its ready window is available", window(60*time.Second, 60), counters(1, 1, 1, 1, 1))
	add("a negative ready window asks for no age", window(0, -5), counters(1, 1, 1, 1, 1))
	duplicate := outside(single())
	duplicate.rows = append(duplicate.rows, countRow(1, countTarget))
	duplicate.observations = append(duplicate.observations, full)
	add("two rows outside the plan at one index both count", duplicate, counters(2, 2, 2, 2, 2))
	add("single pods and publisher rows add into five different counts", countCase{
		replicas: ptr.To[int32](4), objects: []client.Object{fullCountPod("pod-four", 4, types.RunnerDefault)},
		rows: []v1beta1.OMENativeInstanceStatus{countRow(0, countOther), countRow(1, countTarget),
			countRow(2, countTarget), countRow(3, countTarget), countRow(4, countTarget),
			countRow(5, countTarget), countRow(6, countTarget)},
		observations: []podCounts{full, full, observed(1, 0, 1, 1), observed(1, 0, 0, 1), none, full, full},
	}, counters(3, 4, 5, 6, 2))
	runCountCases(t, cases)
}

func refuseCountList(d *driver, refuse func(client.ObjectList) error) {
	d.cluster.cli = interceptor.NewClient(d.cluster.cli.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := refuse(list); err != nil {
				return err
			}
			return c.List(ctx, list, opts...)
		}})
}

func runCountCase(t *testing.T, testCase countCase, change func(*driver, *member)) (workload.ComponentCounters, error) {
	t.Helper()
	d, m, ir, rollTarget := countFixture(t, testCase)
	if change != nil {
		change(d, m)
	}
	return d.componentCounts(context.Background(), m, ir, testCase.rows, testCase.observations,
		ptr.Deref(testCase.target, countTarget), rollTarget, testCase.endpointsKnown)
}

func TestComponentCountsErrors(t *testing.T) {
	full := observed(1, 1, 1, 1)
	mixed := countCase{replicas: ptr.To[int32](1),
		rows:         []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget), countRow(1, countTarget)},
		observations: []podCounts{full, full}}
	failList := refuseCountList
	call := func(testCase countCase, change func(*driver, *member)) (workload.ComponentCounters, error) {
		return runCountCase(t, testCase, change)
	}
	t.Run("a roll target with no replica counts nothing", func(t *testing.T) {
		d, m, ir, _ := countFixture(t, mixed)
		got, err := d.componentCounts(context.Background(), m, ir, mixed.rows, []podCounts{full},
			countTarget, &memberVersion{image: "example.com/runner:v2"}, false)
		missing := apierrors.NewNotFound(v1beta1.Resource("inferencereplicas"), ir.Name)
		want := "replay: read replica " + ir.Name + ": " + missing.Error()
		if got != counters(0, 0, 0, 0, 0) || !apierrors.IsNotFound(err) || err.Error() != want {
			t.Errorf("counts = %+v, error = %v", got, err)
		}
	})
	t.Run("a refused pod list keeps the single pod counts", func(t *testing.T) {
		refusal := errors.New("pod list refused")
		got, err := call(mixed, func(d *driver, _ *member) {
			failList(d, func(list client.ObjectList) error {
				if _, ok := list.(*corev1.PodList); ok {
					return refusal
				}
				return nil
			})
		})
		if got != counters(1, 1, 1, 1, 1) || !errors.Is(err, refusal) ||
			err.Error() != "replay: list pods of engine: pod list refused" {
			t.Errorf("counts = %+v, error = %v", got, err)
		}
	})
	sliceFailure := errors.New("slice list refused")
	sliceRefused := func(d *driver, _ *member) {
		failList(d, func(list client.ObjectList) error {
			if _, ok := list.(*discoveryv1.EndpointSliceList); ok {
				return sliceFailure
			}
			return nil
		})
	}
	t.Run("a refused slice list keeps the single pod counts", func(t *testing.T) {
		known := mixed
		known.endpointsKnown = true
		got, err := call(known, sliceRefused)
		if got != counters(1, 1, 1, 1, 1) || !errors.Is(err, sliceFailure) ||
			err.Error() != "list EndpointSlices for service ns-a/svc-a-engine-headless: slice list refused" {
			t.Errorf("counts = %+v, error = %v", got, err)
		}
	})
	t.Run("unknown endpoints read no slices", func(t *testing.T) {
		got, err := call(mixed, sliceRefused)
		if got != counters(1, 1, 1, 2, 1) || err != nil {
			t.Errorf("counts = %+v, error = %v", got, err)
		}
	})
	t.Run("rows the plan covers read no pods or slices", func(t *testing.T) {
		single := countCase{replicas: ptr.To[int32](1), endpointsKnown: true,
			rows: []v1beta1.OMENativeInstanceStatus{countRow(0, countTarget)}, observations: []podCounts{full}}
		got, err := call(single, func(d *driver, _ *member) { d.cluster, d.clock = nil, nil })
		if got != counters(1, 1, 1, 1, 1) || err != nil {
			t.Errorf("counts = %+v, error = %v", got, err)
		}
	})
	t.Run("a row with no observation stops the call", func(t *testing.T) {
		defer func() {
			if got := fmt.Sprint(recover()); !strings.Contains(got, "index out of range [1] with length 1") {
				t.Errorf("panic = %q", got)
			}
		}()
		short := mixed
		short.observations = []podCounts{full}
		_, _ = call(short, nil)
	})
}

func TestPublisherReadsPodsBeforeEndpoints(t *testing.T) {
	input := outsideCountCase(singleCountPod())
	replayDriver, component, replica, rollTarget := countFixture(t, input)
	var reads []string
	var refusal error
	refuseCountList(replayDriver, func(list client.ObjectList) error {
		reads = append(reads, fmt.Sprintf("%T", list))
		return refusal
	})
	for _, example := range []struct {
		name     string
		failure  error
		requests string
		want     workload.ComponentCounters
	}{
		{"both reads succeed", nil, "*v1.PodList,*v1.EndpointSliceList", counters(1, 1, 0, 1, 1)},
		{"both reads are refused", errors.New("list refused"), "*v1.PodList", workload.ComponentCounters{}},
	} {
		t.Run(example.name, func(t *testing.T) {
			reads, refusal = nil, example.failure
			got, err := replayDriver.componentCounts(t.Context(), component, replica, input.rows, input.observations, countTarget, rollTarget, true)
			if got != example.want || !errors.Is(err, refusal) || strings.Join(reads, ",") != example.requests {
				t.Errorf("counts %v, error %v, reads %v, want %v, %v, %s", got, err, reads, example.want, refusal, example.requests)
			}
		})
	}
}
