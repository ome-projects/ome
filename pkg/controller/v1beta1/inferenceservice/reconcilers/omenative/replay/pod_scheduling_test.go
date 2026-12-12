package replay

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Only a refusal for the staged Instance, revision and pod set becomes its diagnostic.
func TestObserveSchedulingWait(t *testing.T) {
	const noWait = "replay: engine Instance 1 has no scheduling wait"
	const noRefusal = "replay: the replica has no scheduling refusal for engine Instance 1"
	const readReplica = "replay: read replica svc-a-engine: read refused"
	for _, test := range []struct {
		name      string
		change    func(*driver, *member, *v1beta1.InferenceReplicaStatus)
		wantError string
	}{
		{"Instance absent", func(_ *driver, m *member, _ *v1beta1.InferenceReplicaStatus) { m.rows = nil }, noWait},
		{"Instance waiting for a container", func(_ *driver, m *member, _ *v1beta1.InferenceReplicaStatus) { m.row(1).waiting = "ContainerCreating" }, noWait},
		{"replica read fails", func(d *driver, _ *member, _ *v1beta1.InferenceReplicaStatus) {
			refuseEventRead(d, &v1beta1.InferenceReplica{}, 1)
		}, readReplica},
		{"replica pass fails", func(d *driver, _ *member, _ *v1beta1.InferenceReplicaStatus) {
			refuseEventRead(d, &corev1.PodList{}, 1)
		}, "read refused"},
		{"revision read fails", func(d *driver, m *member, _ *v1beta1.InferenceReplicaStatus) {
			delete(m.revisions, m.target)
			refuseEventRead(d, &v1beta1.InferenceReplica{}, 2)
		}, readReplica},
		{"no published rows", func(_ *driver, _ *member, status *v1beta1.InferenceReplicaStatus) { status.InstanceStatuses = nil }, noRefusal},
		{"different Instance", func(_ *driver, _ *member, status *v1beta1.InferenceReplicaStatus) { status.InstanceStatuses[1].Index++ }, noRefusal},
		{"different revision", func(_ *driver, _ *member, status *v1beta1.InferenceReplicaStatus) {
			status.InstanceStatuses[1].TargetRevision = "other"
		}, noRefusal},
		{"earlier pod set", func(_ *driver, _ *member, status *v1beta1.InferenceReplicaStatus) {
			status.InstanceStatuses[1].Incarnation--
		}, noRefusal},
		{"no operation", func(_ *driver, _ *member, status *v1beta1.InferenceReplicaStatus) {
			status.InstanceStatuses[1].Operation = nil
		}, noRefusal},
		{"operation waiting for a container", func(_ *driver, _ *member, status *v1beta1.InferenceReplicaStatus) {
			status.InstanceStatuses[1].Operation.Waiting = "ContainerCreating"
		}, noRefusal},
		{"no failure", func(_ *driver, _ *member, status *v1beta1.InferenceReplicaStatus) {
			status.InstanceStatuses[1].LastFailure = nil
		}, noRefusal},
		{"different failure", func(_ *driver, _ *member, status *v1beta1.InferenceReplicaStatus) {
			status.InstanceStatuses[1].LastFailure.Reason = "PodFailed"
		}, noRefusal},
		{"matching refusal after another Instance", nil, ""},
		{"component requests a newer revision than the waiting Instance", func(_ *driver, m *member, status *v1beta1.InferenceReplicaStatus) {
			m.row(1).target = m.current
			status.InstanceStatuses[1].TargetRevision = m.revisions[m.current].Name
		}, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := driverAfterWalk(t, singlePodUpdateWalk)
			m := d.members[v1beta1.EngineComponent]
			replica := lastPublishedReplica(t, d, m)
			want := publishSchedulingRefusal(d, m, &replica.Status)
			prior := m.row(1).placementFailure
			if test.change != nil {
				test.change(d, m, &replica.Status)
			}
			event := TimelineEvent{ID: RolloutConsult, Variant: "placement", Args: EventArgs{Component: "engine", Index: ptr.To(int32(1))}}
			detail := "component=engine index=1 pod=waiting-worker reason=Unschedulable"
			if test.wantError != "" {
				detail, want = "", prior
			}
			checkEventResult(t, d, event, detail, test.wantError)
			if row := m.row(1); row != nil {
				require.Truef(t, apiequality.Semantic.DeepEqual(want, row.placementFailure), "diagnostic = %+v, want %+v", row.placementFailure, want)
			}
		})
	}
}

// A scheduler diagnostic includes the pod, reason, message and observation time.
func publishSchedulingRefusal(d *driver, m *member, status *v1beta1.InferenceReplicaStatus) *v1beta1.InstanceTermination {
	row := m.row(1)
	row.waiting, row.rebuilds, row.target = types.WaitingReasonUnschedulable, 2, m.target
	row.placementFailure = &v1beta1.InstanceTermination{PodName: "earlier-pod"}
	failure := &v1beta1.InstanceTermination{PodName: "waiting-worker", Reason: types.WaitingReasonUnschedulable, Message: "all nodes are full", Time: metav1.NewTime(d.clock.Now())}
	match := v1beta1.OMENativeInstanceStatus{Index: 1, Incarnation: 3, TargetRevision: m.revisions[m.target].Name,
		Operation: &v1beta1.InstanceOperation{Waiting: types.WaitingReasonUnschedulable}, LastFailure: failure}
	other := match.DeepCopy()
	other.Index, other.LastFailure.PodName = 0, "other-worker"
	status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{*other, match}
	return failure.DeepCopy()
}

// An unassigned pod needs an admitted single-pod rebuild on the member's current target.
func TestValidateUnassignedPod(t *testing.T) {
	const rebuild = "replay: member.surgePodCreated needs one single-pod rebuild before the kubelet reports a container"
	const admitted = "replay: member.surgePodCreated needs an admitted rebuild for Instance 1"
	for _, test := range []struct {
		name      string
		change    func(*member, *v1beta1.InferenceReplica, *TimelineEvent)
		wantError string
	}{
		{"assignment bypasses all rebuild checks", func(m *member, ir *v1beta1.InferenceReplica, event *TimelineEvent) {
			event.Args.Unassigned, event.Args.Index, m.rows, ir.Spec.Lifecycle = false, nil, nil, nil
		}, ""},
		{"different strategy", func(_ *member, ir *v1beta1.InferenceReplica, _ *TimelineEvent) {
			ir.Spec.Lifecycle.UpdateStrategy.Type = v1beta1.UpdateStrategySurgeThenDrain
		}, rebuild},
		{"gang", func(m *member, _ *v1beta1.InferenceReplica, _ *TimelineEvent) { m.workers = 1 }, rebuild},
		{"negative worker count", func(m *member, _ *v1beta1.InferenceReplica, _ *TimelineEvent) { m.workers = -1 }, rebuild},
		{"kubelet already reported", func(_ *member, _ *v1beta1.InferenceReplica, event *TimelineEvent) {
			event.Args.ContainerWaiting = "ContainerCreating"
		}, rebuild},
		{"no index", func(_ *member, _ *v1beta1.InferenceReplica, event *TimelineEvent) { event.Args.Index = nil }, rebuild},
		{"no Instance", func(m *member, _ *v1beta1.InferenceReplica, _ *TimelineEvent) { m.rows = nil }, admitted},
		{"no admitted rebuild", func(m *member, _ *v1beta1.InferenceReplica, _ *TimelineEvent) { m.rows[0].recreate = nil }, admitted},
		{"another target with the same image", func(m *member, _ *v1beta1.InferenceReplica, _ *TimelineEvent) {
			m.target = &memberVersion{image: m.target.image}
		}, admitted},
		{"invalid pod before missing Instance", func(m *member, _ *v1beta1.InferenceReplica, event *TimelineEvent) {
			m.rows, event.Args.ContainerWaiting = nil, "ContainerCreating"
		}, rebuild},
		{"admitted rebuild", nil, ""},
		{"both targets unset", func(m *member, _ *v1beta1.InferenceReplica, _ *TimelineEvent) { m.target, m.rows[0].target = nil, nil }, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			target := &memberVersion{image: "runner:v2"}
			m := &member{target: target, rows: []rowState{{index: 1, target: target, recreate: &v1beta1.InstanceOperation{}}}}
			ir := &v1beta1.InferenceReplica{}
			ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod}}
			event := TimelineEvent{ID: "member.surgePodCreated", Args: EventArgs{Unassigned: true, Index: ptr.To(int32(1))}}
			if test.change != nil {
				test.change(m, ir, &event)
			}
			err := m.validateUnassignedPod(ir, event)
			if test.wantError == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, test.wantError)
			}
		})
	}
}

type schedulingPod struct {
	driver *driver
	member *member
	pod    *corev1.Pod
	peer   *corev1.Pod
	event  TimelineEvent
}

// A pending single pod uses the member's node. A gang pod has its own ordered list of destinations.
func pendingSchedulingPod(gang bool) schedulingPod {
	d := &driver{opts: DefaultOptions(), clock: clocktesting.NewFakeClock(time.Unix(100, 0).UTC()), cluster: &cluster{},
		endpointIP: netip.MustParseAddr("192.0.2.1")}
	m := &member{component: v1beta1.EngineComponent, target: &memberVersion{image: "runner:v2", workerImage: "worker:v2"}, nodeName: "node-a"}
	d.members = map[v1beta1.ComponentType]*member{m.component: m}
	event := TimelineEvent{ID: podScheduledEvent, Args: EventArgs{Component: "engine", Index: ptr.To(int32(1)), Ordinal: ptr.To(int32(0)), ContainerWaiting: "ContainerCreating"}}
	state := podState{index: 1, role: defaultRunner, version: m.target, awaitingNode: true, admitted: &corev1.PodTemplateSpec{}}
	if gang {
		m.workers = 1
		state.role, event.Args.Runner = types.RunnerWorker, ptr.To(types.RunnerWorker)
		state.runner.State.Terminated = &corev1.ContainerStateTerminated{ExitCode: 1}
		event.Args.ContainerWaiting = ""
	}
	m.rows = []rowState{{index: 1, waiting: types.WaitingReasonUnschedulable}}
	m.pods = []podState{state}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: d.opts.Namespace, Name: d.podName(m.component, state), Labels: d.selectorLabels(m.component)}}
	pod.Labels[query.LabelInstanceIdx] = "1"
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: types.WaitingReasonUnschedulable}}
	m.podNodes = map[string]podNodePlan{pod.Name: {next: []string{"node-b", "node-c"}}}
	return schedulingPod{driver: d, member: m, pod: pod, event: event}
}

// Refusals at individual writes expose which earlier effects have reached the API.
func schedulingWriteRefusal(step string) interceptor.Funcs {
	var calls interceptor.Funcs
	refused := errors.New("write refused")
	switch step {
	case "node":
		calls.Create = func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return refused }
	case "bind":
		calls.Update = func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error { return refused }
	case "status":
		calls.SubResourceUpdate = func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
			return refused
		}
	}
	return calls
}

// The event reads the stored pod, including any deletion that started before it could bind.
func (fixture schedulingPod) store(refusal string, peers ...client.Object) client.Client {
	if fixture.peer != nil {
		peers = append(peers, fixture.peer)
	}
	store := fake.NewClientBuilder().WithObjects(append(peers, fixture.pod)...).WithStatusSubresource(&corev1.Pod{}).Build()
	fixture.driver.cluster.cli = interceptor.NewClient(store, schedulingWriteRefusal(refusal))
	switch refusal {
	case "get":
		refuseEventRead(fixture.driver, &corev1.Pod{}, 1)
	case "list":
		refuseEventRead(fixture.driver, &corev1.PodList{}, 1)
	}
	return store
}

// A pending pod remains visible until its deletion finishes.
func (fixture schedulingPod) deleting() {
	at := metav1.NewTime(fixture.driver.clock.Now())
	fixture.pod.DeletionTimestamp = &at
	fixture.pod.Finalizers = []string{"example.com/cleanup"}
}

// Creating the destination node succeeds even when the next write refuses the binding.
func checkSchedulingNode(t *testing.T, store client.Client, name string) {
	t.Helper()
	var nodes corev1.NodeList
	require.NoError(t, store.List(t.Context(), &nodes))
	if name == "" {
		require.Empty(t, nodes.Items)
		return
	}
	require.Len(t, nodes.Items, 1)
	require.Equal(t, name, nodes.Items[0].Name)
}

func TestSchedulingReturnsTheMissingPodError(t *testing.T) {
	fixture := pendingSchedulingPod(false)
	store := fixture.store("")
	require.NoError(t, store.Delete(t.Context(), fixture.pod))

	detail, err := applyPodScheduled(t.Context(), fixture.driver, fixture.event)
	require.Empty(t, detail)
	require.Truef(t, apierrors.IsNotFound(err), "reading the missing pod returned %v", err)
}

// The scheduler binds a single pod before the kubelet can report its waiting reason.
func TestApplyPodScheduled(t *testing.T) {
	const pending = "replay: svc-a-engine-1-default-0 needs a pending pod, a node and the kubelet's waiting reason"
	for _, test := range []struct {
		name               string
		change             func(*schedulingPod)
		refusal, wantError string
	}{
		{"no component", func(fixture *schedulingPod) { fixture.event.Args.Component = "" }, "", "replay: event pod.scheduled needs a component"},
		{"undeclared component", func(fixture *schedulingPod) { fixture.event.Args.Component = "decoder" }, "", `replay: component "decoder" is not declared by the service`},
		{"runner selects gang binding", func(fixture *schedulingPod) { fixture.event.Args.Runner = ptr.To(types.RunnerWorker) }, "", "replay: pod.scheduled: engine has a single default runner per Instance"},
		{"gang without a runner", func(fixture *schedulingPod) { fixture.member.workers = 1 }, "", "replay: pod.scheduled: selecting a pod by ordinal requires a single-pod Instance because gang runners share ordinals"},
		{"index missing", func(fixture *schedulingPod) { fixture.event.Args.Index = nil }, "", "replay: pod.scheduled needs an Instance index to select a pod by ordinal"},
		{"other ordinal", func(fixture *schedulingPod) { fixture.event.Args.Ordinal = ptr.To(int32(2)) }, "", "replay: pod.scheduled: Instance 1 of engine has no pod at ordinal 2"},
		{"pod read fails", nil, "get", "read refused"},
		{"kubelet already reported", func(fixture *schedulingPod) { fixture.member.pods[0].ready = true }, "", pending},
		{"pod already bound", func(fixture *schedulingPod) { fixture.pod.Spec.NodeName = "node-c" }, "", pending},
		{"pod being deleted", func(fixture *schedulingPod) { fixture.deleting() }, "", pending},
		{"no node", func(fixture *schedulingPod) { fixture.member.nodeName = "" }, "", pending},
		{"no waiting reason", func(fixture *schedulingPod) { fixture.event.Args.ContainerWaiting = "" }, "", pending},
		{"node creation fails", nil, "node", "write refused"},
		{"binding fails", nil, "bind", "replay: bind pod svc-a-engine-1-default-0: write refused"},
		{"bound before container starts", nil, "", ""},
		{"pending container start", func(fixture *schedulingPod) {
			fixture.member.pods[0].pendingStart, fixture.member.pods[0].admitted = true, nil
			fixture.event.Args.ContainerWaiting = "ImagePullBackOff"
		}, "", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := pendingSchedulingPod(false)
			if test.change != nil {
				test.change(&fixture)
			}
			store := fixture.store(test.refusal)
			want := fixture.member.pods[0]
			node, detail := fixture.pod.Spec.NodeName, ""
			if test.wantError == "" {
				node, detail = "node-a", "pod=svc-a-engine-1-default-0 node=node-a"
				want.awaitingNode = false
				want.runner.State.Waiting = &corev1.ContainerStateWaiting{Reason: fixture.event.Args.ContainerWaiting}
			}
			checkEventResult(t, fixture.driver, fixture.event, detail, test.wantError)
			require.Equal(t, want, fixture.member.pods[0])
			live := &corev1.Pod{}
			require.NoError(t, store.Get(t.Context(), client.ObjectKeyFromObject(fixture.pod), live))
			require.Equal(t, node, live.Spec.NodeName)
			require.Equal(t, fixture.pod.Status, live.Status)
			createdNode := ""
			if test.wantError == "" || test.refusal == "bind" {
				createdNode = "node-a"
			}
			checkSchedulingNode(t, store, createdNode)
		})
	}
}

// A gang consumes one destination only after both its pod binding and its address are stored.
func TestBindGangMember(t *testing.T) {
	const destination = "replay: svc-a-engine-1-worker-0 needs a scheduling refusal and a destination"
	for _, test := range []struct {
		name               string
		change             func(*schedulingPod)
		refusal, wantError string
	}{
		{"index missing", func(fixture *schedulingPod) { fixture.event.Args.Index = nil }, "", "replay: pod.scheduled needs an Instance index to identify one gang pod"},
		{"unknown runner", func(fixture *schedulingPod) { fixture.event.Args.Runner = ptr.To("unknown") }, "",
			`replay: pod.scheduled: gang runners share ordinals, so a gang pod needs runner leader or worker, got "unknown"`},
		{"worker outside the gang", func(fixture *schedulingPod) { fixture.event.Args.Ordinal = ptr.To(int32(1)) }, "",
			"replay: pod.scheduled: engine has one leader and 1 workers per Instance, so worker ordinal 1 does not exist"},
		{"leader absent at the worker ordinal", func(fixture *schedulingPod) { fixture.event.Args.Runner = ptr.To(types.RunnerLeader) }, "",
			"replay: pod.scheduled: Instance 1 of engine has no leader pod at ordinal 0 on runner:v2"},
		{"different revision", func(fixture *schedulingPod) {
			fixture.member.pods[0].version = &memberVersion{image: fixture.member.target.image}
		}, "",
			"replay: pod.scheduled: Instance 1 of engine has no worker pod at ordinal 0 on runner:v2"},
		{"pod read fails", nil, "get", "read refused"},
		{"no scheduler refusal", func(fixture *schedulingPod) { fixture.pod.Status.Conditions = nil }, "", destination},
		{"already bound", func(fixture *schedulingPod) { fixture.pod.Spec.NodeName = "node-c" }, "", destination},
		{"pod being deleted", func(fixture *schedulingPod) { fixture.deleting() }, "", destination},
		{"plan already assigned", func(fixture *schedulingPod) {
			fixture.member.podNodes[fixture.pod.Name] = podNodePlan{current: "node-a", next: []string{"node-b"}}
		}, "", destination},
		{"no destination", func(fixture *schedulingPod) { delete(fixture.member.podNodes, fixture.pod.Name) }, "", destination},
		{"empty first destination", func(fixture *schedulingPod) {
			fixture.member.podNodes[fixture.pod.Name] = podNodePlan{next: []string{"", "node-c"}}
		}, "", destination},
		{"node creation fails", nil, "node", "write refused"},
		{"binding fails", nil, "bind", "replay: bind pod svc-a-engine-1-worker-0: write refused"},
		{"status write fails after binding", nil, "status", "write refused"},
		{"peer read fails after status", nil, "list", "replay: list pods of engine: read refused"},
		{"last pending worker starts", nil, "", ""},
		{"only one destination left", func(fixture *schedulingPod) {
			fixture.member.podNodes[fixture.pod.Name] = podNodePlan{next: []string{"node-b"}}
		}, "", ""},
		{"kubelet reports a wait", func(fixture *schedulingPod) { fixture.event.Args.ContainerWaiting = "ImagePullBackOff" }, "", ""},
		{"another gang member still waits", func(fixture *schedulingPod) {
			fixture.peer = fixture.pod.DeepCopy()
			fixture.peer.Name = "svc-a-engine-1-leader-0"
		}, "", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := pendingSchedulingPod(true)
			if test.change != nil {
				test.change(&fixture)
			}
			store := fixture.store(test.refusal)
			fixture.checkGangBinding(t, store, test.refusal, test.wantError)
		})
	}
}

// A peer read can fail after the pod, its node plan and the container state have all changed.
func (fixture schedulingPod) checkGangBinding(t *testing.T, store client.Client, refusal, wantError string) {
	t.Helper()
	wantPod, wantPlan := fixture.member.pods[0], fixture.member.podNodes[fixture.pod.Name]
	node, detail, address, wait := fixture.pod.Spec.NodeName, "", "", fixture.member.rows[0].waiting
	if wantError == "" || refusal == "list" {
		node, address, detail = "node-b", "192.0.2.2", "pod=svc-a-engine-1-worker-0 node=node-b"
		wantPlan = podNodePlan{current: node, next: wantPlan.next[1:]}
		wantPod.runner.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: fixture.event.Args.ContainerWaiting}}
		if fixture.event.Args.ContainerWaiting == "" {
			wantPod.runner.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(fixture.driver.clock.Now())}}
			wantPod.runner.Image = "worker:v2"
		}
		if refusal != "list" && fixture.peer == nil {
			wait = ""
		}
	} else if refusal == "status" {
		node = "node-b"
	}
	checkEventResult(t, fixture.driver, fixture.event, detail, wantError)
	require.Equal(t, wantPod, fixture.member.pods[0])
	require.Equal(t, wantPlan, fixture.member.podNodes[fixture.pod.Name])
	require.Equal(t, wait, fixture.member.rows[0].waiting)
	live := &corev1.Pod{}
	require.NoError(t, store.Get(t.Context(), client.ObjectKeyFromObject(fixture.pod), live))
	require.Equal(t, node, live.Spec.NodeName)
	require.Equal(t, address, live.Status.PodIP)
	if refusal == "status" {
		fixture.driver.cluster.cli = store
		checkEventResult(t, fixture.driver, fixture.event, "", "replay: svc-a-engine-1-worker-0 needs a scheduling refusal and a destination")
	}
	if address != "" {
		require.Equal(t, []corev1.PodIP{{IP: address}}, live.Status.PodIPs)
	}
	createdNode := ""
	if wantError == "" || refusal == "bind" || refusal == "status" || refusal == "list" {
		createdNode = "node-b"
	}
	checkSchedulingNode(t, store, createdNode)
}

func TestSchedulingStartsTheSelectedGangPod(t *testing.T) {
	fixture := pendingSchedulingPod(true)
	leader := fixture.member.pods[0]
	leader.role = types.RunnerLeader
	leader.runner = corev1.ContainerStatus{}
	fixture.member.pods = append([]podState{leader}, fixture.member.pods...)
	fixture.peer = fixture.pod.DeepCopy()
	fixture.peer.Name = fixture.driver.podName(fixture.member.component, leader)
	fixture.store("")

	checkEventResult(t, fixture.driver, fixture.event, "pod=svc-a-engine-1-worker-0 node=node-b", "")
	require.Equal(t, leader, fixture.member.pods[0])
	worker := fixture.member.pods[1].runner
	require.Equal(t, "worker:v2", worker.Image)
	require.NotNil(t, worker.State.Running)
	require.Equal(t, fixture.driver.clock.Now(), worker.State.Running.StartedAt.Time)
}
