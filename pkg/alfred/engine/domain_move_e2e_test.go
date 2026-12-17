package engine

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/alfred/podcache"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag"
	"sigs.k8s.io/ome/pkg/alfred/policy/nodehealth"
	"sigs.k8s.io/ome/pkg/alfred/scheduling"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// transformedReader reads pods as the command's pod cache holds them.
type transformedReader struct{ client.Reader }

func (r transformedReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.Reader.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if pod, ok := obj.(*corev1.Pod); ok {
		cached, err := podcache.Transform(pod)
		if err != nil {
			return err
		}
		*pod = *cached.(*corev1.Pod)
	}
	return nil
}

func (r transformedReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := r.Reader.List(ctx, list, opts...); err != nil {
		return err
	}
	if pods, ok := list.(*corev1.PodList); ok {
		for i := range pods.Items {
			cached, err := podcache.Transform(&pods.Items[i])
			if err != nil {
				return err
			}
			pods.Items[i] = *cached.(*corev1.Pod)
		}
	}
	return nil
}

const domainPolicyYAML = `mode: execute
policies:
  domainDefragmentation:
    enabled: true
    topologyKey: topology.kubernetes.io/zone
    gangSizes: [2]
    execute: true
`

var (
	acceleratorTaint      = corev1.Taint{Key: "example.com/accelerator", Value: "present", Effect: corev1.TaintEffectNoSchedule}
	acceleratorToleration = corev1.Toleration{Key: "example.com/accelerator", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}
)

// domainWorld is a cluster of 8-GPU nodes, each with a hard taint, in three
// zones: source-zone holds prod/a's single-node Instance on source and the
// free node source-2; target-zone and other-zone have one free node each.
// prod/gang is an Instance of two 8-GPU pods that the scheduler refused: no
// zone has two free nodes until prod/a moves out of source-zone. The decision
// loop observes the cluster through the command's pod transform at each pass.
type domainWorld struct {
	cl   *dispatchClient
	loop *DecisionLoop
	now  time.Time
	// cache is the reader the decision loop and the replays observe through.
	cache client.Reader
}

// observeThrough has the decision loop and the replays read through r.
func (w *domainWorld) observeThrough(r client.Reader) {
	w.cache = r
	w.loop.Dispatcher.(*Dispatcher).CacheReader = r
}

func newDomainWorld(t *testing.T) *domainWorld {
	t.Helper()
	ctx := context.Background()
	d, cl, _, _, _, _ := pinnedFixture(t, false)
	c := cl.Client
	var target corev1.Node
	getObject(t, c, "", "target", &target)
	for name, zone := range map[string]string{"source-2": "source-zone", "other": "other-zone"} {
		node := target.DeepCopy()
		node.ObjectMeta = metav1.ObjectMeta{Name: name, UID: types.UID(name), Labels: map[string]string{"kubernetes.io/hostname": name, "topology.kubernetes.io/zone": zone}}
		if err := c.Create(ctx, node); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"source", "source-2", "target", "other"} {
		var node corev1.Node
		getObject(t, c, "", name, &node)
		node.Spec.Taints = []corev1.Taint{acceleratorTaint}
		updateObject(t, c, &node)
	}
	var pod corev1.Pod
	getObject(t, c, "prod", "source-pod", &pod)
	pod.Spec.Tolerations = []corev1.Toleration{acceleratorToleration}
	updateObject(t, c, &pod)
	var ir v1beta1.InferenceReplica
	getObject(t, c, "prod", "a-engine", &ir)
	st := &ir.Status
	st.Replicas, st.ReadyReplicas, st.ServingReplicas, st.AvailableReplicas, st.UpdatedReplicas, st.UpdatedReadyReplicas = 1, 1, 1, 1, 1, 1
	updateObject(t, c, &ir)
	addGang(t, c, "gang", nil)

	w := &domainWorld{cl: cl, now: testNow, cache: transformedReader{Reader: c}}
	d.Now = func() time.Time { return w.now }
	// As in the command, the dispatcher's replays run their own instance,
	// which publishes no gauge.
	p := &domaindefrag.Policy{}
	d.Policies = []policy.Policy{&domaindefrag.Policy{}}
	d.CacheReader = w.cache
	w.loop, _, _ = newTestLoop(t, nil, p)
	if _, err := w.loop.Store.Update([]byte(schedulingProfilesYAML + domainPolicyYAML)); err != nil {
		t.Fatal(err)
	}
	p.Metrics = w.loop.Metrics
	w.loop.Dispatcher, w.loop.Now = d, d.Now
	src := w.loop.Snapshots.(*stubSource)
	src.onLatest = func() {
		snap, err := d.observationFrom(ctx, w.cache, w.loop.Store.Get())
		if err != nil {
			t.Fatal(err)
		}
		src.snap = snap
	}
	return w
}

// addGang adds prod/<name>, an OMENative Instance of a leader and worker of 8
// GPUs each, both pending and refused by the scheduler for ten minutes.
func addGang(t *testing.T, c client.Client, name string, edit func(*corev1.Pod)) {
	t.Helper()
	replica, runners := createGangOwnerAndReplica(t, c, name)
	createGangPods(t, c, name, replica, runners, edit)
}

func createGangOwnerAndReplica(t *testing.T, c client.Client, name string) (*v1beta1.InferenceReplica, []v1beta1.Runner) {
	t.Helper()
	var isvc v1beta1.InferenceService
	getObject(t, c, "prod", "a", &isvc)
	gang := isvc.DeepCopy()
	gang.ObjectMeta = metav1.ObjectMeta{Namespace: "prod", Name: name, UID: types.UID(name + "-uid"), Generation: 1}
	lifecycle := gang.Status.Components[v1beta1.EngineComponent]
	lifecycle.Lifecycle = &v1beta1.LifecycleStatus{ObservedGeneration: 1, CurrentRevision: name + "-engine-rev-a", UpdateRevision: name + "-engine-rev-a"}
	gang.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: lifecycle}
	createObject(t, c, gang)

	var ir v1beta1.InferenceReplica
	getObject(t, c, "prod", "a-engine", &ir)
	replica := ir.DeepCopy()
	replica.ObjectMeta = metav1.ObjectMeta{Namespace: "prod", Name: name + "-engine", UID: types.UID(name + "-ir-uid"), Generation: 1,
		OwnerReferences: []metav1.OwnerReference{{APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceService", Name: name, UID: gang.UID, Controller: ptr.To(true)}}}
	replica.Spec.ParentRef = &v1beta1.ParentReference{Name: name}
	replica.Spec.TopologyKey = ptr.To("topology.kubernetes.io/zone")
	leader := replica.Spec.Runners[0]
	leader.Name = v1beta1.RunnerNameLeader
	leader.Template.Spec.SchedulerName = "ome-scheduler"
	leader.Template.Spec.Tolerations = []corev1.Toleration{acceleratorToleration}
	leader.Template.Spec.Containers[0].Resources.Requests = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}
	worker := *leader.DeepCopy()
	worker.Name = v1beta1.RunnerNameWorker
	runners := []v1beta1.Runner{leader, worker}
	replica.Spec.Runners = runners
	replica.Status.CurrentRevision, replica.Status.UpdateRevision = name+"-engine-rev-a", name+"-engine-rev-a"
	replica.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
		TargetRevision: name + "-engine-rev-a", PodCount: 2, Admitted: true}}
	createObject(t, c, replica)
	return replica, runners
}

func createGangPods(t *testing.T, c client.Client, name string, replica *v1beta1.InferenceReplica, runners []v1beta1.Runner, edit func(*corev1.Pod)) {
	t.Helper()
	for _, runner := range runners {
		runnerName := string(runner.Name)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: name + "-engine-0-" + runnerName, UID: types.UID(name + "-" + runnerName),
				Labels: map[string]string{"ome.io/inferenceservice": name, "component": "engine", "ome.io/managed-by": "OMENative",
					"ome.io/instance-index": "0", "ome.io/instance-incarnation": "1", "ome.io/runner": runnerName, "ome.io/pod-ordinal": "0",
					"ome.io/revision-hash": "a", "scheduling.x-k8s.io/pod-group": name + "-engine-0"},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceReplica", Name: replica.Name, UID: replica.UID, Controller: ptr.To(true)}}},
			Spec: *runner.Template.Spec.DeepCopy(),
			Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
				Reason: corev1.PodReasonUnschedulable, LastTransitionTime: metav1.NewTime(testNow.Add(-10 * time.Minute))}}},
		}
		if edit != nil {
			edit(pod)
		}
		createObject(t, c, pod)
	}
}

// addLateGang adds prod/b in late-zone beside a free node, restricts prod/a to
// mainNodes and prod/gang to source-zone, and adds a gated gang prod/late
// restricted to late-zone.
func (w *domainWorld) addLateGang(t *testing.T, mainNodes ...string) {
	t.Helper()
	c := w.cl.Client
	addPinnedWorkload(t, c, "b")
	var node corev1.Node
	getObject(t, c, "", "b-node", &node)
	node.Labels["topology.kubernetes.io/zone"] = "late-zone"
	updateObject(t, c, &node)
	node.ObjectMeta = metav1.ObjectMeta{Name: "b-spare", UID: "b-spare", Labels: map[string]string{"kubernetes.io/hostname": "b-spare", "topology.kubernetes.io/zone": "late-zone"}}
	createObject(t, c, &node)
	for _, name := range mainNodes {
		getObject(t, c, "", name, &node)
		node.Labels["example.com/pool"] = "main"
		updateObject(t, c, &node)
	}
	var source corev1.Pod
	getObject(t, c, "prod", "source-pod", &source)
	source.Spec.NodeSelector = map[string]string{"example.com/pool": "main"}
	updateObject(t, c, &source)
	for _, runner := range []string{"leader", "worker"} {
		var pod corev1.Pod
		getObject(t, c, "prod", "gang-engine-0-"+runner, &pod)
		pod.Spec.NodeSelector = map[string]string{"topology.kubernetes.io/zone": "source-zone"}
		updateObject(t, c, &pod)
	}
	addGang(t, c, "late", func(pod *corev1.Pod) {
		pod.Spec.NodeSelector = map[string]string{"topology.kubernetes.io/zone": "late-zone"}
		pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/admission"}}
	})
}

// completeMove publishes e as completed in zone at completedAt, advances
// prod/a's replica to instance 1, and replaces source-pod with a-surge on
// destNode.
func (w *domainWorld) completeMove(t *testing.T, e dispatchEntry, zone, destNode string, completedAt time.Time) {
	t.Helper()
	c := w.cl.Client
	completed := metav1.NewTime(completedAt)
	w.setMigration(t, e.UUID, zone, v1beta1.MigrationPhaseCompleted, func(m *v1beta1.MigrationStatus) {
		m.SurgeInstance, m.CompletedAt = ptr.To[int32](1), &completed
	})
	removeRequest(t, c, "a", e.UUID)
	var ir v1beta1.InferenceReplica
	getObject(t, c, "prod", "a-engine", &ir)
	moved := ir.Status.InstanceStatuses[0]
	moved.Index = 1
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{moved}
	updateObject(t, c, &ir)
	var source corev1.Pod
	getObject(t, c, "prod", "source-pod", &source)
	if err := c.Delete(context.Background(), &source); err != nil {
		t.Fatal(err)
	}
	surge := source.DeepCopy()
	surge.ObjectMeta = metav1.ObjectMeta{Namespace: "prod", Name: "a-surge", UID: "surge-uid", Labels: maps.Clone(source.Labels), OwnerReferences: source.OwnerReferences}
	surge.Labels["ome.io/instance-index"] = "1"
	surge.Spec.NodeName = destNode
	createObject(t, c, surge)
}

// bindGang binds prod/<name>'s leader and worker pods onto the named nodes.
func (w *domainWorld) bindGang(t *testing.T, name, leaderNode, workerNode string) {
	t.Helper()
	for runner, node := range map[string]string{"leader": leaderNode, "worker": workerNode} {
		var pod corev1.Pod
		getObject(t, w.cl.Client, "prod", name+"-engine-0-"+runner, &pod)
		pod.Spec.NodeName = node
		pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}}}
		updateObject(t, w.cl.Client, &pod)
	}
}

func (w *domainWorld) ungateGang(t *testing.T, name string) {
	t.Helper()
	for _, runner := range []string{"leader", "worker"} {
		var pod corev1.Pod
		getObject(t, w.cl.Client, "prod", name+"-engine-0-"+runner, &pod)
		pod.Spec.SchedulingGates = nil
		updateObject(t, w.cl.Client, &pod)
	}
}

func getObject(t *testing.T, c client.Client, namespace, name string, obj client.Object) {
	t.Helper()
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: namespace, Name: name}, obj); err != nil {
		t.Fatal(err)
	}
}

func createObject(t *testing.T, c client.Client, obj client.Object) {
	t.Helper()
	if err := c.Create(context.Background(), obj); err != nil {
		t.Fatal(err)
	}
}

func updateObject(t *testing.T, c client.Client, obj client.Object) {
	t.Helper()
	if err := c.Update(context.Background(), obj); err != nil {
		t.Fatal(err)
	}
}

// pass runs one decision pass at the given time.
func (w *domainWorld) pass(at time.Time) {
	w.now = at
	w.loop.RunOnce(context.Background())
}

// gangStates returns the exported waiting-gang gauge counts by state for the
// test pool and two-node gang size.
func (w *domainWorld) gangStates(t *testing.T) map[string]float64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(w.loop.Metrics.DomainWaitingGangs)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, family := range families {
		for _, sample := range family.Metric {
			var pool, nodes, state string
			for _, label := range sample.Label {
				switch label.GetName() {
				case "pool":
					pool = label.GetValue()
				case "nodes":
					nodes = label.GetValue()
				case "state":
					state = label.GetValue()
				}
			}
			if pool == "nvidia.com/gpu" && nodes == "2" {
				got[state] = sample.GetGauge().GetValue()
			}
		}
	}
	return got
}

func (w *domainWorld) requireGangStates(t *testing.T, want map[string]float64) {
	t.Helper()
	if got := w.gangStates(t); !maps.Equal(got, want) {
		t.Fatalf("gang states = %v, want %v", got, want)
	}
}

// requested returns the journal's newest entry and the zone its request
// requires, checking that it is a version 2 domain move of prod/a for the gang.
func (w *domainWorld) requested(t *testing.T) (dispatchEntry, string) {
	t.Helper()
	j := loadedJournal(t, w.cl.Client)
	if len(j.Entries) == 0 {
		t.Fatal("no request journaled")
	}
	e := j.Entries[len(j.Entries)-1]
	if e.Workload.String() != "prod/a" {
		t.Fatalf("workload = %s, want prod/a", e.Workload)
	}
	req := decodeEntryRequest(t, e)
	if req.SchemaVersion != "v2" {
		t.Errorf("version = %q, want v2", req.SchemaVersion)
	}
	if req.Reason != policy.ReasonDomainFragmentation {
		t.Errorf("reason = %q, want %q", req.Reason, policy.ReasonDomainFragmentation)
	}
	if req.RequiredTarget == nil || req.RequiredTarget.TopologyKey != "topology.kubernetes.io/zone" || len(req.RequiredTarget.Values) != 1 {
		t.Fatalf("required target = %+v, want one topology.kubernetes.io/zone value", req.RequiredTarget)
	}
	if got := j.records.Requests[e.UUID].Beneficiary; got != "prod/gang/engine/0@source-zone" {
		t.Fatalf("request charged to %q, want prod/gang/engine/0@source-zone", got)
	}
	return e, req.RequiredTarget.Values[0]
}

// setMigration records the consumer's migration of prod/a's Instance 0.
func (w *domainWorld) setMigration(t *testing.T, id, zone string, phase v1beta1.MigrationPhase, edit func(*v1beta1.MigrationStatus)) {
	t.Helper()
	var ir v1beta1.InferenceReplica
	getObject(t, w.cl.Client, "prod", "a-engine", &ir)
	started := metav1.NewTime(testNow.Add(20 * time.Second))
	row := v1beta1.MigrationStatus{RequestUUID: id, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
		Phase: phase, Reason: policy.ReasonDomainFragmentation, StartedAt: started, Deadline: metav1.NewTime(started.Add(time.Hour)),
		RequiredTarget: &v1beta1.MigrationRequiredTarget{TopologyKey: "topology.kubernetes.io/zone", Values: []string{zone}}, PlacementTimeoutSeconds: 300}
	if edit != nil {
		edit(&row)
	}
	ir.Status.Migrations = []v1beta1.MigrationStatus{row}
	updateObject(t, w.cl.Client, &ir)
}

// requestAndAccept runs the pass that requests the move, then the consumer
// accepts it: the annotation goes and the record carries the target. The next
// pass asks for nothing more: the gang's zone is about to be free.
func requestAndAccept(t *testing.T, w *domainWorld) (dispatchEntry, string) {
	t.Helper()
	w.pass(testNow)
	e, zone := w.requested(t)
	if e.Phase != dispatchSubmitted {
		t.Fatalf("first pass phase = %s, want %s", e.Phase, dispatchSubmitted)
	}
	if got := requestsOn(t, w.cl.Client, "a"); !maps.Equal(got, map[string]string{e.UUID: e.Payload}) {
		t.Fatalf("first pass requests = %v, want payload for %s", got, e.UUID)
	}
	w.requireGangStates(t, map[string]float64{"Requested": 1})
	if zone != "target-zone" && zone != "other-zone" {
		t.Fatalf("move required into %s, want a zone with a free node", zone)
	}
	w.setMigration(t, e.UUID, zone, v1beta1.MigrationPhaseAccepted, nil)
	removeRequest(t, w.cl.Client, "a", e.UUID)
	patches := w.cl.patches
	w.pass(testNow.Add(time.Minute))
	if entries := loadedJournal(t, w.cl.Client).Entries; len(entries) != 1 {
		t.Fatalf("pass after acceptance: journal = %+v, want 1 entry", entries)
	}
	if w.cl.patches != patches {
		t.Fatalf("pass after acceptance: %d new writes, want 0", w.cl.patches-patches)
	}
	if got := requestsOn(t, w.cl.Client, "a"); len(got) != 0 {
		t.Fatalf("pass after acceptance: requests = %v, want none", got)
	}
	w.requireGangStates(t, map[string]float64{"Room": 1})
	return e, zone
}

// TestTheDomainPolicyMovesAnInstanceForAWaitingGang: the domain policy,
// observing pods through the command's cache transform, asks for one move
// that empties source-zone for the waiting gang. Once the consumer
// accepted it, nothing more is asked. When the move completes and the gang
// binds, nothing is asked either.
func TestTheDomainPolicyMovesAnInstanceForAWaitingGang(t *testing.T) {
	w := newDomainWorld(t)
	e, zone := requestAndAccept(t, w)

	c := w.cl.Client
	destNode := map[string]string{"target-zone": "target", "other-zone": "other"}[zone]
	w.completeMove(t, e, zone, destNode, testNow.Add(150*time.Second))
	w.bindGang(t, "gang", "source", "source-2")

	patches := w.cl.patches
	w.pass(testNow.Add(3 * time.Minute))
	j := loadedJournal(t, c)
	if len(j.Entries) != 1 {
		t.Fatalf("pass after the move: journal = %+v, want 1 entry", j.Entries)
	}
	if j.Entries[0].Phase != dispatchCompleted {
		t.Errorf("pass after the move: phase = %s, want %s", j.Entries[0].Phase, dispatchCompleted)
	}
	if w.cl.patches != patches {
		t.Errorf("pass after the move: %d new writes, want 0", w.cl.patches-patches)
	}
	w.requireGangStates(t, nil)
}

// TestADomainMoveThatMissesItsPlacementTimeoutMovesElsewhere: the move's
// replacement found no room in its zone in time. That zone is held off for
// an hour and the workload is not: right away nothing is asked while prod/a
// is in its cooldown, and once the cooldown is over the next move goes to the
// other zone.
func TestADomainMoveThatMissesItsPlacementTimeoutMovesElsewhere(t *testing.T) {
	w := newDomainWorld(t)
	e, zone := requestAndAccept(t, w)

	ended := testNow.Add(20*time.Second + 300*time.Second)
	w.setMigration(t, e.UUID, zone, v1beta1.MigrationPhaseFailed, func(m *v1beta1.MigrationStatus) {
		m.AllocatedAt, m.FailureReason, m.CompletedAt = ptr.To(m.StartedAt), reasonPlacementTimeout, ptr.To(metav1.NewTime(ended))
	})
	patches := w.cl.patches
	w.pass(testNow.Add(6 * time.Minute))
	ledger := w.loop.Arbiter.Ledger
	held := map[string]time.Time{"topology.kubernetes.io/zone=" + zone: ended.Add(time.Hour)}
	if got := loadedJournal(t, w.cl.Client).Entries; len(got) != 1 || got[0].Phase != dispatchFailed || got[0].Reason != reasonPlacementTimeout {
		t.Fatalf("journal %+v, want the move failed by its placement timeout", got)
	}
	if got := ledger.TargetHoldoffs(w.now); !maps.EqualFunc(got, held, time.Time.Equal) || ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, w.now) {
		t.Fatalf("target holdoffs %v, workload held off %t; want only %s held off", got, ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, w.now), zone)
	}
	if w.cl.patches != patches || len(requestsOn(t, w.cl.Client, "a")) != 0 {
		t.Fatalf("%d new writes right after the timeout, want none while prod/a cools down", w.cl.patches-patches)
	}

	w.pass(ended.Add(31 * time.Minute))
	next, other := w.requested(t)
	if next.UUID == e.UUID || other == zone {
		t.Fatalf("after the cooldown: request %s into %s; want a new request into another zone than %s", next.UUID, other, zone)
	}
	w.requireGangStates(t, map[string]float64{"Requested": 1})
	t.Logf("first move into %s, second into %s", zone, other)
}

// TestALostCheckpointStillCountsTheGangsDomain: the gang may have one zone a
// day. Its move is written, but the journal update that records the write
// fails; the move completes, then its workload's objects are recreated and
// the nodes of its zone are renamed into another zone. Forty-five minutes
// later the domain policy asks for no second zone: the recorded attempt
// still counts the first. The control has the update succeed.
func TestALostCheckpointStillCountsTheGangsDomain(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("checkpoint lost=%t", lost), func(t *testing.T) {
			ctx := context.Background()
			w := newDomainWorld(t)
			if _, err := w.loop.Store.Update([]byte(schedulingProfilesYAML + domainPolicyYAML + "    maxDomainsPerGang: 1\n")); err != nil {
				t.Fatal(err)
			}
			c := w.cl.Client
			if lost {
				w.cl.failSubmissionCheckpoint()
			}
			w.pass(testNow)
			w.cl.clearFaults()
			e, zone := w.requested(t)
			if len(requestsOn(t, c, "a")) != 1 || e.LastAttempt == nil || (e.Phase == dispatchPrepared) != lost {
				t.Fatalf("fixture: entry %+v, want the request written (lost=%t)", e, lost)
			}
			w.setMigration(t, e.UUID, zone, v1beta1.MigrationPhaseCompleted, func(m *v1beta1.MigrationStatus) {
				m.CompletedAt = ptr.To(metav1.NewTime(testNow.Add(2 * time.Minute)))
			})
			removeRequest(t, c, "a", e.UUID)
			var owner v1beta1.InferenceService
			var ir v1beta1.InferenceReplica
			var pod corev1.Pod
			getObject(t, c, "prod", "a", &owner)
			getObject(t, c, "prod", "a-engine", &ir)
			getObject(t, c, "prod", "source-pod", &pod)
			for _, obj := range []client.Object{&pod, &ir, &owner} {
				if err := c.Delete(ctx, obj); err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range []string{"source", "source-2"} {
				var node corev1.Node
				getObject(t, c, "", name, &node)
				if err := c.Delete(ctx, &node); err != nil {
					t.Fatal(err)
				}
				node.Name, node.UID, node.ResourceVersion = "new-"+name, types.UID("new-"+name), ""
				node.Labels[corev1.LabelHostname], node.Labels["topology.kubernetes.io/zone"] = node.Name, "new-zone"
				createObject(t, c, &node)
			}
			owner.UID, owner.ResourceVersion = "recreated-owner", ""
			ir.UID, ir.ResourceVersion, ir.Status.Migrations = "recreated-ir", "", nil
			ir.OwnerReferences[0].UID = owner.UID
			pod.UID, pod.ResourceVersion, pod.Spec.NodeName = "recreated-pod", "", "new-source"
			pod.OwnerReferences[0].UID = ir.UID
			for _, obj := range []client.Object{&owner, &ir, &pod} {
				createObject(t, c, obj)
			}
			w.loop.Arbiter = &Arbiter{Ledger: NewLedger()}
			w.pass(testNow.Add(45 * time.Minute))
			if w.cl.patches != 1 {
				t.Fatalf("%d writes, charges %v; want no second zone for the gang", w.cl.patches, beneficiaryRequests(loadedJournal(t, c)))
			}
			w.requireGangStates(t, map[string]float64{"DomainLimit": 1})
		})
	}
}

// staleReplicas serves InferenceReplicas as they were when it was made, as an
// informer that has fallen behind does, and every other object as it is.
type staleReplicas struct {
	client.Reader
	replicas map[types.NamespacedName]v1beta1.InferenceReplica
}

func newStaleReplicas(t *testing.T, c client.Reader) staleReplicas {
	t.Helper()
	var list v1beta1.InferenceReplicaList
	if err := c.List(context.Background(), &list); err != nil {
		t.Fatal(err)
	}
	r := staleReplicas{Reader: c, replicas: map[types.NamespacedName]v1beta1.InferenceReplica{}}
	for _, ir := range list.Items {
		r.replicas[types.NamespacedName{Namespace: ir.Namespace, Name: ir.Name}] = ir
	}
	return r
}

func (r staleReplicas) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if ir, ok := obj.(*v1beta1.InferenceReplica); ok {
		stale, found := r.replicas[key]
		if !found {
			return apierrors.NewNotFound(v1beta1.Resource("inferencereplicas"), key.Name)
		}
		*ir = *stale.DeepCopy()
		return nil
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func (r staleReplicas) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if irs, ok := list.(*v1beta1.InferenceReplicaList); ok {
		irs.Items = nil
		for _, ir := range r.replicas {
			irs.Items = append(irs.Items, *ir.DeepCopy())
		}
		return nil
	}
	return r.Reader.List(ctx, list, opts...)
}

// addOneReplacementQueue puts the GPU pods of prod/a and prod/b in a Kueue
// queue whose quota leaves room for one more GPU: one replacement.
func addOneReplacementQueue(t *testing.T, c client.Client) {
	t.Helper()
	active := []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue, Reason: "Ready"}}
	createObject(t, c, &kueue.ResourceFlavor{ObjectMeta: metav1.ObjectMeta{Name: "default"}})
	createObject(t, c, &kueue.LocalQueue{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "lq"},
		Spec: kueue.LocalQueueSpec{ClusterQueue: "cq"}, Status: kueue.LocalQueueStatus{Conditions: active}})
	createObject(t, c, &kueue.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq"},
		Spec: kueue.ClusterQueueSpec{ResourceGroups: []kueue.ResourceGroup{{CoveredResources: []corev1.ResourceName{"nvidia.com/gpu"},
			Flavors: []kueue.FlavorQuotas{{Name: "default", Resources: []kueue.ResourceQuota{{Name: "nvidia.com/gpu", NominalQuota: resource.MustParse("3")}}}}}}},
		Status: kueue.ClusterQueueStatus{Conditions: active, FlavorsReservation: []kueue.FlavorUsage{{Name: "default",
			Resources: []kueue.ResourceUsage{{Name: "nvidia.com/gpu", Total: resource.MustParse("2")}}}}}})
	for _, name := range []string{"source-pod", "b-pod"} {
		var pod corev1.Pod
		getObject(t, c, "prod", name, &pod)
		pod.Labels[constants.KueueQueueLabelKey] = "lq"
		updateObject(t, c, &pod)
	}
}

// TestARequestHoldsItsZoneWhileTheReplicaCacheLags: the move of prod/a, which
// runs only outside late-zone, for the first gang, which runs only in
// source-zone, is accepted; its annotation is removed and the replica's
// status row carries its required zone, which has one free node. With the
// replica cache lagging, the observation shows no move in flight. A second
// gang, restricted to the zone of prod/b, then needs prod/b moved: the
// domain policy sends it to another zone, not into the first move's
// node, as it does when nothing lags. When a queue has quota for one
// replacement only, which the first move holds, no second move is asked.
func TestARequestHoldsItsZoneWhileTheReplicaCacheLags(t *testing.T) {
	for _, lag := range []bool{false, true} {
		for _, quota := range []bool{false, true} {
			t.Run(fmt.Sprintf("lag=%t/quota for one replacement=%t", lag, quota), func(t *testing.T) {
				ctx := context.Background()
				w := newDomainWorld(t)
				c := w.cl.Client
				w.addLateGang(t, "source", "source-2", "target", "other")
				if quota {
					addOneReplacementQueue(t, c)
				}
				if lag {
					w.observeThrough(transformedReader{Reader: newStaleReplicas(t, c)})
				}

				w.pass(testNow)
				first, zone := w.requested(t)
				w.setMigration(t, first.UUID, zone, v1beta1.MigrationPhaseAccepted, nil)
				removeRequest(t, c, "a", first.UUID)
				for _, runner := range []string{"leader", "worker"} {
					var pod corev1.Pod
					getObject(t, c, "prod", "gang-engine-0-"+runner, &pod)
					if err := c.Delete(ctx, &pod); err != nil {
						t.Fatal(err)
					}
				}
				w.ungateGang(t, "late")

				w.pass(testNow.Add(time.Minute))
				entries := loadedJournal(t, c).Entries
				i := slices.IndexFunc(entries, func(e dispatchEntry) bool { return e.Workload.Name == "b" })
				if quota {
					if i >= 0 || len(requestsOn(t, c, "b")) != 0 {
						t.Fatalf("journal %+v, requests %v: want no second move while the first holds the queue's one replacement", entries, requestsOn(t, c, "b"))
					}
					w.requireGangStates(t, map[string]float64{"NoQuota": 1})
					return
				}
				if i < 0 || len(requestsOn(t, c, "b")) != 1 {
					t.Fatalf("journal of %d entries, requests %v: want a move of prod/b for the second gang", len(entries), requestsOn(t, c, "b"))
				}
				req := decodeEntryRequest(t, entries[i])
				if req.RequiredTarget == nil || len(req.RequiredTarget.Values) != 1 {
					t.Fatalf("prod/b required target = %+v, want one zone", req.RequiredTarget)
				}
				if req.RequiredTarget.Values[0] == zone {
					t.Fatalf("move of prod/b targeted %s, which the first move holds", zone)
				}
				w.requireGangStates(t, map[string]float64{"Requested": 1})
			})
		}
	}
}

// TestTheSecondMoveOfAStepRereadsItsGang: the gang's zone holds prod/a and
// prod/b, so the domain policy asks for both in one step. The gang is
// deleted while the first request is written; the cache still shows it. The
// second move reads the gang again and is not written. The control keeps the
// gang: both are written.
func TestTheSecondMoveOfAStepRereadsItsGang(t *testing.T) {
	for _, deleted := range []bool{false, true} {
		t.Run(fmt.Sprintf("deleted=%t", deleted), func(t *testing.T) {
			ctx := context.Background()
			w := newDomainWorld(t)
			c := w.cl.Client
			addPinnedWorkload(t, c, "b")
			var spare corev1.Node
			getObject(t, c, "", "source-2", &spare)
			if err := c.Delete(ctx, &spare); err != nil {
				t.Fatal(err)
			}
			var gang v1beta1.InferenceService
			getObject(t, c, "prod", "gang", &gang)
			gone := false
			w.observeThrough(transformedReader{Reader: interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
				List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if err := cl.List(ctx, list, opts...); err != nil {
						return err
					}
					if owners, ok := list.(*v1beta1.InferenceServiceList); ok && gone {
						owners.Items = append(owners.Items, *gang.DeepCopy())
					}
					return nil
				}})})
			w.cl.beforePatch = func() {
				if deleted && w.cl.patches == 1 {
					if err := c.Delete(ctx, &gang); err != nil {
						t.Fatal(err)
					}
					gone = true
				}
			}
			w.pass(testNow)
			want := map[bool]int{false: 2, true: 1}[deleted]
			if entries := loadedJournal(t, c).Entries; len(entries) != want || w.cl.patches != want {
				t.Fatalf("journal %+v, %d writes; want %d", entries, w.cl.patches, want)
			}
		})
	}
}

// TestAStalePlanAsksNothingForAGangThatDoesNotWait: when the cache still shows
// the gang waiting while a lossless read shows it deleted, scaled to zero,
// bound, missing its pods, or gated, the domain policy plans the move on the
// stale cache and the dispatcher writes nothing. With a current observation of
// a scaled-to-zero gang the policy plans nothing; when the gang still waits,
// the move is journaled and written.
func TestAStalePlanAsksNothingForAGangThatDoesNotWait(t *testing.T) {
	deleteGangPods := func(t *testing.T, c client.Client) {
		t.Helper()
		for _, runner := range []string{"leader", "worker"} {
			var pod corev1.Pod
			getObject(t, c, "prod", "gang-engine-0-"+runner, &pod)
			if err := c.Delete(context.Background(), &pod); err != nil {
				t.Fatal(err)
			}
		}
	}
	scaleGangToZero := func(t *testing.T, c client.Client) {
		t.Helper()
		deleteGangPods(t, c)
		var ir v1beta1.InferenceReplica
		getObject(t, c, "prod", "gang-engine", &ir)
		ir.Spec.Replicas, ir.Status.InstanceStatuses, ir.Status.Replicas = ptr.To[int32](0), nil, 0
		updateObject(t, c, &ir)
	}
	for _, tc := range []struct {
		name         string
		stale        bool
		mutate       func(*testing.T, client.Client)
		wantGang     map[string]float64
		wantEntries  int
		wantRequests int
	}{
		{
			name:         "waiting",
			stale:        true,
			wantGang:     map[string]float64{"Requested": 1},
			wantEntries:  1,
			wantRequests: 1,
		},
		{
			name:  "deleted",
			stale: true,
			mutate: func(t *testing.T, c client.Client) {
				deleteGangPods(t, c)
				var gang v1beta1.InferenceService
				getObject(t, c, "prod", "gang", &gang)
				if err := c.Delete(context.Background(), &gang); err != nil {
					t.Fatal(err)
				}
			},
			wantGang: map[string]float64{"Requested": 1},
		},
		{
			name:   "scaled to zero, current observation",
			stale:  false,
			mutate: scaleGangToZero,
		},
		{
			name:     "scaled to zero, cache behind",
			stale:    true,
			mutate:   scaleGangToZero,
			wantGang: map[string]float64{"Requested": 1},
		},
		{
			name:  "bound",
			stale: true,
			mutate: func(t *testing.T, c client.Client) {
				for _, runner := range []string{"leader", "worker"} {
					var pod corev1.Pod
					getObject(t, c, "prod", "gang-engine-0-"+runner, &pod)
					pod.Spec.NodeName = "source"
					updateObject(t, c, &pod)
				}
			},
			wantGang: map[string]float64{"Requested": 1},
		},
		{
			name:     "no pods",
			stale:    true,
			mutate:   deleteGangPods,
			wantGang: map[string]float64{"Requested": 1},
		},
		{
			name:  "all gated",
			stale: true,
			mutate: func(t *testing.T, c client.Client) {
				for _, runner := range []string{"leader", "worker"} {
					var pod corev1.Pod
					getObject(t, c, "prod", "gang-engine-0-"+runner, &pod)
					pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/quota"}}
					updateObject(t, c, &pod)
				}
			},
			wantGang: map[string]float64{"Requested": 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newDomainWorld(t)
			c := w.cl.Client
			if tc.stale {
				w.observeThrough(transformedReader{Reader: frozenCache(t, c)})
			}
			if tc.mutate != nil {
				tc.mutate(t, c)
			}
			w.pass(testNow)
			w.requireGangStates(t, tc.wantGang)
			entries := loadedJournal(t, c).Entries
			if len(entries) != tc.wantEntries {
				t.Fatalf("journal entries = %d (%+v), want %d", len(entries), entries, tc.wantEntries)
			}
			if w.cl.patches != tc.wantRequests {
				t.Fatalf("patches = %d, want %d", w.cl.patches, tc.wantRequests)
			}
			reqs := requestsOn(t, c, "a")
			if len(reqs) != tc.wantRequests {
				t.Fatalf("stored requests = %v, want %d", reqs, tc.wantRequests)
			}
			if tc.wantRequests == 1 && !maps.Equal(reqs, map[string]string{entries[0].UUID: entries[0].Payload}) {
				t.Fatalf("stored requests = %v, want payload for %s", reqs, entries[0].UUID)
			}
		})
	}
}

// TestARetiredComponentsPinFreesItsReceiver: prod/former's decoder had a
// domain move accepted into target-zone, the only zone with a free node; then
// the service dropped its decoder and the decoder's replica went. A month
// later the request ends, its pin goes, and the domain policy gives the
// waiting gang that zone; so it does when the owner went too.
func TestARetiredComponentsPinFreesItsReceiver(t *testing.T) {
	for _, ownerGone := range []bool{false, true} {
		t.Run(fmt.Sprintf("owner gone=%t", ownerGone), func(t *testing.T) {
			ctx := context.Background()
			w := newDomainWorld(t)
			c := w.cl.Client
			var other corev1.Node
			getObject(t, c, "", "other", &other)
			if err := c.Delete(ctx, &other); err != nil {
				t.Fatal(err)
			}
			former := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "former", UID: "former-owner", Generation: 2}}
			createObject(t, c, former)
			move := pinnedCandidate("prod/former", "prior-node", "target")
			move.Component = v1beta1.DecoderComponent
			move.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: "topology.kubernetes.io/zone", Values: []string{"target-zone"}}
			e, err := newDispatchEntry(move, former.UID, "former-decoder", "removed-decoder-uid", "fingerprint", testNow)
			if err != nil {
				t.Fatal(err)
			}
			e.Phase, e.AcknowledgedAt, e.LastAttempt = dispatchAcknowledged, &e.CreatedAt, &e.CreatedAt
			cm, j, err := loadDispatchJournal(ctx, c, "ome")
			if err != nil {
				t.Fatal(err)
			}
			j.Entries = append(j.Entries, e)
			deadline := testNow.Add(2 * time.Hour)
			j.records.Requests[e.UUID] = requestRecord{Domain: true, Nodes: 1, Stored: &e.CreatedAt, Attempted: &e.CreatedAt, Deadline: &deadline, Replica: e.IRUID}
			if err := saveDispatchJournal(ctx, c, cm, j); err != nil {
				t.Fatal(err)
			}
			if ownerGone {
				if err := c.Delete(ctx, former); err != nil {
					t.Fatal(err)
				}
			}
			w.loop.Arbiter = &Arbiter{Ledger: NewLedger()}
			w.pass(testNow.Add(31 * 24 * time.Hour))
			w.pass(testNow.Add(31*24*time.Hour + time.Minute))
			if _, pinned := w.loop.Arbiter.Ledger.PinnedRequests()[e.UUID]; pinned || len(requestsOn(t, c, "a")) != 1 {
				t.Fatalf("decoder's pin kept=%t, requests on prod/a %v, gang %v; want the pin gone and the gang's move written", pinned, requestsOn(t, c, "a"), w.gangStates(t))
			}
		})
	}
}

// hiddenPods hides the named pods from pod lists, as a pod cache that has
// not seen them yet does.
type hiddenPods struct {
	client.Reader
	names map[string]bool
}

func (r hiddenPods) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := r.Reader.List(ctx, list, opts...); err != nil {
		return err
	}
	if pods, ok := list.(*corev1.PodList); ok {
		pods.Items = slices.DeleteFunc(pods.Items, func(p corev1.Pod) bool { return r.names[p.Name] })
	}
	return nil
}

func assertNoRequestForB(t *testing.T, c client.Client) {
	t.Helper()
	if reqs := requestsOn(t, c, "b"); len(reqs) != 0 {
		t.Fatalf("requests on prod/b = %v, want none while completed move holds the zone", reqs)
	}
	for _, e := range loadedJournal(t, c).Entries {
		if e.Workload.Name == "b" {
			t.Fatalf("unexpected journal entry for prod/b: %+v", e)
		}
	}
}

func assertRequestedBInto(t *testing.T, c client.Client, zone string) {
	t.Helper()
	entries := loadedJournal(t, c).Entries
	i := slices.IndexFunc(entries, func(e dispatchEntry) bool { return e.Workload.Name == "b" })
	if i < 0 {
		t.Fatalf("journal = %+v, want prod/b requested into %s after pin expiry", entries, zone)
	}
	e := entries[i]
	req, err := requestForEntry(e)
	if err != nil {
		t.Fatal(err)
	}
	if req.RequiredTarget == nil || !slices.Equal(req.RequiredTarget.Values, []string{zone}) {
		t.Fatalf("prod/b target = %+v, want [%s]", req.RequiredTarget, zone)
	}
	if reqs := requestsOn(t, c, "b"); !maps.Equal(reqs, map[string]string{e.UUID: e.Payload}) {
		t.Fatalf("requests on prod/b = %v, want payload for %s", reqs, e.UUID)
	}
}

// TestACompletedMoveKeepsItsZoneWhileThePodCacheLags: the first gang's move of
// prod/a lands in other-zone and completes, the gang binds, and other-zone is
// full while the pod cache has not seen the replacement. The domain policy
// asks nothing for the second gang: the completed move keeps its pin for a
// minute after Alfred read it completed, also across a restart, and not after.
func TestACompletedMoveKeepsItsZoneWhileThePodCacheLags(t *testing.T) {
	ctx := context.Background()
	w := newDomainWorld(t)
	c := w.cl.Client
	var target corev1.Node
	getObject(t, c, "", "target", &target)
	if err := c.Delete(ctx, &target); err != nil {
		t.Fatal(err)
	}
	w.addLateGang(t, "source", "source-2", "other")

	w.pass(testNow)
	first, zone := w.requested(t)
	if zone != "other-zone" {
		t.Fatalf("first move into %s, want other-zone", zone)
	}
	w.completeMove(t, first, zone, "other", testNow.Add(20*time.Second))
	w.bindGang(t, "gang", "source", "source-2")
	w.ungateGang(t, "late")
	w.observeThrough(transformedReader{Reader: hiddenPods{Reader: c, names: map[string]bool{"a-surge": true}}})

	w.pass(testNow.Add(25 * time.Second))
	assertNoRequestForB(t, c)

	w.loop.Arbiter = &Arbiter{Ledger: NewLedger()}
	w.pass(testNow.Add(time.Minute))
	if _, pinned := w.loop.Arbiter.Ledger.PinnedRequests()[first.UUID]; !pinned {
		t.Fatal("restarted leader lost completed move pin 35s after read")
	}
	assertNoRequestForB(t, c)

	w.pass(testNow.Add(90 * time.Second))
	if _, pinned := w.loop.Arbiter.Ledger.PinnedRequests()[first.UUID]; pinned {
		t.Fatal("completed move still pinned 65s after read")
	}
	assertRequestedBInto(t, c, zone)
}

// TestAWaitingGangDoesNotHoldItsOwnMove: b-node reports an unhealthy GPU, so
// the node health policy evacuates prod/b; its simulation refuses while the
// waiting gang's pod group is pending. No replacement of Alfred's is pending,
// so the domain policy's move that makes the gang room is written
// in the first pass, beside the withheld evacuation.
func TestAWaitingGangDoesNotHoldItsOwnMove(t *testing.T) {
	ctx := context.Background()
	w := newDomainWorld(t)
	c := w.cl.Client
	d := w.loop.Dispatcher.(*Dispatcher)
	addPinnedWorkload(t, c, "b")
	var node corev1.Node
	getObject(t, c, "", "b-node", &node)
	node.Labels["topology.kubernetes.io/zone"] = "health-zone"
	updateObject(t, c, &node)
	getObject(t, c, "", "b-node", &node)
	node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{Type: "GpuUnhealthy", Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(testNow.Add(-time.Hour))})
	if err := c.Status().Update(ctx, &node); err != nil {
		t.Fatal(err)
	}
	policies := []policy.Policy{&nodehealth.Policy{}, d.Policies[0]}
	d.Policies = policies
	d.Simulator = simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
		return feasiblePrediction(r), nil
	})
	cfg := w.loop.Store.Get()
	w.now = testNow
	snap := w.loop.withJournal(ctx, w.loop.Snapshots.Latest())
	var candidates []policy.Candidate
	for _, p := range policies {
		candidates = append(candidates, p.Evaluate(snap, cfg)...)
	}
	_, decisions := d.Execute(ctx, snap, candidates, cfg, &Arbiter{Ledger: NewLedger()})
	evacuation, move := decisionFor(t, decisions, "prod/b"), decisionFor(t, decisions, "prod/a")
	if evacuation.DispatchReason != "PendingPodGroup" || move.DispatchStatus != "submitted" {
		t.Fatalf("evacuation %+v, gang's move %+v; want the evacuation withheld PendingPodGroup and the move submitted", evacuation, move)
	}
}

// TestAPrunedCompletedMoveKeepsItsZone: Alfred first reads a completed move 5 s,
// or two hours, after it ended. A second after that, an unrelated domain move
// of prod/c is written, which prunes the old completed entry from the journal.
// A new leader a second later still holds the completed move's zone from its
// record, and asks nothing for the second gang there until the pin expires.
func TestAPrunedCompletedMoveKeepsItsZone(t *testing.T) {
	for _, old := range []bool{false, true} {
		t.Run(fmt.Sprintf("old completion=%t", old), func(t *testing.T) {
			ctx := context.Background()
			w := newDomainWorld(t)
			c := w.cl.Client
			var target corev1.Node
			getObject(t, c, "", "target", &target)
			if err := c.Delete(ctx, &target); err != nil {
				t.Fatal(err)
			}
			w.addLateGang(t, "source", "source-2", "other")
			addPinnedWorkload(t, c, "c")
			var cNode corev1.Node
			getObject(t, c, "", "c-node", &cNode)
			delete(cNode.Labels, "topology.kubernetes.io/zone")
			updateObject(t, c, &cNode)

			w.pass(testNow)
			first, zone := w.requested(t)
			if zone != "other-zone" {
				t.Fatalf("first move into %s, want other-zone", zone)
			}
			w.completeMove(t, first, zone, "other", testNow.Add(20*time.Second))
			w.bindGang(t, "gang", "source", "source-2")
			w.ungateGang(t, "late")
			w.observeThrough(transformedReader{Reader: hiddenPods{Reader: c, names: map[string]bool{"a-surge": true}}})
			read := 25 * time.Second
			if old {
				read = 2 * time.Hour
			}
			w.pass(testNow.Add(read))
			if rec := loadedJournal(t, c).records.Requests[first.UUID]; rec.CompletedSeen == nil || rec.Receiver == nil {
				t.Fatalf("record %+v, want the completion read and its receiver kept", rec)
			}
			var node corev1.Node
			getObject(t, c, "", "other", &node)
			node.ObjectMeta = metav1.ObjectMeta{Name: "c-target", UID: "c-target", Labels: map[string]string{"kubernetes.io/hostname": "c-target", "example.com/aux-receiver": "yes"}}
			createObject(t, c, &node)
			unrelated := pinnedCandidate("prod/c", "c-node", "c-target")
			unrelated.Mode = entryCandidate(first).Mode
			unrelated.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: "example.com/aux-receiver", Values: []string{"yes"}}
			unrelated.Beneficiary, unrelated.PlacementTargetNodes = "waiting/gang/engine/0@aux", []string{"c-target"}
			aux := *w.loop.Dispatcher.(*Dispatcher)
			aux.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{unrelated}}}
			w.now = testNow.Add(read + time.Second)
			snap, err := aux.freshObservation(ctx, w.loop.Store.Get())
			if err != nil {
				t.Fatal(err)
			}
			if _, ds := aux.Execute(ctx, snap, []policy.Candidate{unrelated}, w.loop.Store.Get(), &Arbiter{Ledger: NewLedger()}); decisionFor(t, ds, "prod/c").DispatchStatus != "submitted" {
				t.Fatalf("unrelated move: %+v, want submitted", decisionFor(t, ds, "prod/c"))
			}
			entries := loadedJournal(t, c).Entries
			if pruned := !slices.ContainsFunc(entries, func(e dispatchEntry) bool { return e.UUID == first.UUID }); pruned != old {
				t.Fatalf("completed entry pruned=%t, want %t", pruned, old)
			}
			w.loop.Arbiter = &Arbiter{Ledger: NewLedger()}
			w.pass(testNow.Add(read + 2*time.Second))
			assertNoRequestForB(t, c)
			if _, pinned := w.loop.Arbiter.Ledger.PinnedRequests()[first.UUID]; !pinned {
				t.Fatal("the new leader holds no pin for the completed move")
			}
			w.pass(testNow.Add(read + completedPinSettle + time.Second))
			if _, pinned := w.loop.Arbiter.Ledger.PinnedRequests()[first.UUID]; pinned {
				t.Fatal("completed move pin survived past completedPinSettle")
			}
			assertRequestedBInto(t, c, zone)
		})
	}
}

// TestARetryIsPlannedWithoutItsOwnClaim: the write of a domain request fails
// before it applies, with the target's only free node planned for its
// replacement. The attempted request claims that node in the journal and is
// charged to its gang. The retry's replay leaves both out, so the policy
// plans the same move again and the same request is written, also when the
// gang may have one move only.
func TestARetryIsPlannedWithoutItsOwnClaim(t *testing.T) {
	for _, maxMoves := range []string{"10", "1"} {
		t.Run("maxMoves="+maxMoves, func(t *testing.T) {
			w := newDomainWorld(t)
			raw := schedulingProfilesYAML + strings.Replace(domainPolicyYAML, "    execute: true", "    execute: true\n    maxMoves: "+maxMoves, 1)
			if _, err := w.loop.Store.Update([]byte(raw)); err != nil {
				t.Fatal(err)
			}
			w.cl.failBeforeApply = true
			w.pass(testNow)
			first := onlyJournalEntry(t, w.cl.Client)
			if first.LastAttempt == nil || first.Phase != dispatchPrepared || len(requestsOn(t, w.cl.Client, "a")) != 0 {
				t.Fatalf("entry %+v, want a request attempted and not stored", first)
			}
			if _, claimed := journalPinnedRequests(loadedJournal(t, w.cl.Client), testNow)[first.UUID]; !claimed {
				t.Fatal("the attempted request claims no room in its target")
			}
			w.cl.failBeforeApply = false
			w.loop.Arbiter.Ledger = NewLedger()
			w.pass(testNow.Add(time.Minute))
			if requestsOn(t, w.cl.Client, "a")[first.UUID] == "" {
				t.Fatalf("after the retry: gang %v, journal %+v; want the same request written", w.gangStates(t), onlyJournalEntry(t, w.cl.Client))
			}
		})
	}
}
