package inferencereplica

import (
	"context"
	"flag"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	workloadgang "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/gang"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/utils/testing/fleetfixture"
)

var updateFleetPassGoldens = flag.Bool("update-fleet-pass", false, "re-record testdata/fleet_pass_allocations.json from this run")

// fleetReconciler wires the reconciler as cmd/manager does: cache for its
// reads and writes, live for its authoritative reads, and clientset for
// its operator configuration.
func fleetReconciler(cache client.Client, live client.Reader, clientset kubernetes.Interface) *Reconciler {
	return &Reconciler{
		Client:                   cache,
		APIReader:                live,
		Clientset:                clientset,
		ConfigCache:              controllerconfig.NewConfigCache(fleetfixture.ConfigCacheTTL),
		Log:                      fleetfixture.Logger("InferenceReplica"),
		Recorder:                 &record.FakeRecorder{},
		InstanceStatusDecoder:    irstatus.NewDecoder(fleetfixture.DecodeBound),
		InstanceStatusTarget:     irstatus.EncodingColumnarV2,
		Expectations:             workloadtypes.NewExpectations(),
		ScaleUpPodBatchSize:      ptr.To(int32(100)),
		ScaleDownPodBatchSize:    ptr.To(intstr.FromInt32(100)),
		ScaleDownRequeueInterval: 5 * time.Second,
		RepairBatchSize:          ptr.To(int32(10)),
	}
}

// newFleetPass seeds a replica at rest, its parent, its pods and their
// endpoint slices in a fake apiserver, fronts it with the manager's cache
// and its field indexes, and wires the reconciler as cmd/manager does. The
// replica is at rest: every Instance Ready on the spec revision with all its
// pods serving and available, nothing to create, move or repair.
func newFleetPass(tb testing.TB, shape fleetfixture.Shape, setup func(*Reconciler)) (*fleetfixture.Pass, *kubefake.Clientset) {
	tb.Helper()
	scheme := fakeclient.Scheme(tb, schedulingv1alpha1.AddToScheme)
	ir := fleetfixture.Replica(shape)
	ir.Finalizers = []string{TeardownFinalizer}
	revision := fleetRevisionName(tb, ir)
	fleetfixture.Counters(&ir.Status, shape, revision, ir.Generation)
	ir.Status.InstanceStatuses = fleetfixture.Rows(shape, revision)
	objects := []client.Object{ir, fleetfixture.Parent()}
	pods := fleetfixture.Pods(ir, shape, query.RevisionFromName(revision).Hash())
	objects = append(objects, pods...)
	objects = append(objects, fleetfixture.EndpointSlices(ir, pods)...)
	objects = append(objects, fleetfixture.Nodes()...)
	objects = append(objects, fleetGroups(ir, shape)...)

	base := fakeclient.New(tb, fakeclient.WithScheme(scheme), fakeclient.UIDsOnCreate(),
		fakeclient.WithObjects(objects...),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}))
	ops := fakeclient.NewOperations()
	cache := fakeclient.Cached(tb, base, ops,
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		fakeclient.WithIndex(&schedulingv1alpha1.PodGroup{}, workloadgang.PodGroupControllerUIDIndexField, workloadgang.PodGroupControllerUIDIndexExtractor),
		fakeclient.WithIndex(&v1beta1.InferenceReplica{}, irUIDIndexField, irUIDIndexExtractor),
		fakeclient.WithIndex(&corev1.Node{}, query.NodeUnschedulableField, query.NodeUnschedulableIndexExtractor))
	set := kubefake.NewSimpleClientset(fleetfixture.OperatorConfig())
	r := fleetReconciler(cache, fakeclient.CountingReader(base, ops), set)
	r.GangSchedulingAvailable = shape.Pods > 1
	if setup != nil {
		setup(r)
	}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	pass := &fleetfixture.Pass{Ops: ops, Reconcile: func(ctx context.Context) error {
		_, err := r.Reconcile(ctx, request)
		return err
	}}
	pass.Settle(tb)
	fleetAtRest(tb, cache, request.NamespacedName, shape, revision)
	return pass, set
}

// fleetAtRest requires the settled replica to be fully at rest: every
// Instance counted on every counter, both revisions the spec revision. A
// settle that stops at the first pass with no writes can stop early, and
// the budget would then lock the cost of a replica still converging.
func fleetAtRest(tb testing.TB, reads client.Reader, key client.ObjectKey, shape fleetfixture.Shape, revision string) {
	tb.Helper()
	got := &v1beta1.InferenceReplica{}
	if err := reads.Get(context.Background(), key, got); err != nil {
		tb.Fatalf("read the settled replica: %v", err)
	}
	n := int32(shape.Instances)
	counts := []struct {
		name  string
		count int32
	}{
		{"replicas", got.Status.Replicas},
		{"ready", got.Status.ReadyReplicas},
		{"serving", got.Status.ServingReplicas},
		{"available", got.Status.AvailableReplicas},
		{"updated", got.Status.UpdatedReplicas},
		{"updatedReady", got.Status.UpdatedReadyReplicas},
	}
	rested := true
	for _, c := range counts {
		if c.count != n {
			tb.Errorf("the settled replica holds %d %s of %d Instances; the budget measures a replica at rest", c.count, c.name, n)
			rested = false
		}
	}
	if got.Status.CurrentRevision != revision || got.Status.UpdateRevision != revision {
		tb.Errorf("the settled replica runs %s to %s, not the spec revision %s; the budget measures a replica at rest",
			got.Status.CurrentRevision, got.Status.UpdateRevision, revision)
		rested = false
	}
	if !rested {
		tb.FailNow()
	}
}

// fleetRevisionName is the ControllerRevision name the controller mints for
// the replica's spec, read from a scratch pass over an empty copy.
func fleetRevisionName(tb testing.TB, ir *v1beta1.InferenceReplica) string {
	tb.Helper()
	scratch := ir.DeepCopy()
	scratch.Spec.Replicas = ptr.To(int32(0))
	c := fakeclient.New(tb, fakeclient.WithObjects(scratch), fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}))
	r := fleetReconciler(c, c, kubefake.NewSimpleClientset(fleetfixture.OperatorConfig()))
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(scratch)}); err != nil {
		tb.Fatalf("scratch pass to mint the revision: %v", err)
	}
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(scratch), got); err != nil {
		tb.Fatal(err)
	}
	if got.Status.UpdateRevision == "" {
		tb.Fatal("the scratch pass recorded no update revision")
	}
	return got.Status.UpdateRevision
}

// BenchmarkFleetPass is the wall time, the allocations and the client calls
// of one pass over a replica at rest, per shape.
func BenchmarkFleetPass(b *testing.B) {
	for _, shape := range fleetfixture.Shapes() {
		b.Run(shape.Name, func(b *testing.B) {
			pass, _ := newFleetPass(b, shape, nil)
			pass.Ops.Reset()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				pass.Run(b)
			}
			b.StopTimer()
			fleetfixture.ReportOperations(b, pass.Ops)
		})
	}
}

// TestFleetPassAtRestStaysWithinBudget holds one pass of the replica
// controller over a replica at rest, at 1,000 and 4,000 single-pod Instances
// and at 160 gangs of eight: its allocations and its bytes at 10 percent,
// and every read the cache serves, every request the apiserver serves and
// every clientset call, each exactly. A pass over a replica at rest writes
// nothing. A change that makes the pass cheaper records the new cost with
// -update-fleet-pass and writes the reason in the golden's reason field.
func TestFleetPassAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "fleet_pass_allocations.json"), *updateFleetPassGoldens)
	for _, shape := range fleetfixture.Shapes() {
		pass, set := newFleetPass(t, shape, nil)
		set.ClearActions()
		samples := 0
		measurePass := func() {
			pass.Run(t)
			samples++
		}
		golden.Check(shape.Name+"/allocations", measurePass)
		golden.CheckBytes(shape.Name+"/bytes", measurePass)
		sampled := clientsetCallCounts(set)
		pass.Ops.Reset()
		set.ClearActions()
		pass.Run(t)
		fleetfixture.HoldOperations(golden, shape.Name, pass.Ops)
		calls := clientsetCallCounts(set)
		holdClientsetCalls(golden, shape.Name, calls)
		if !maps.EqualFunc(sampled, calls, func(total, one int) bool { return total == samples*one }) {
			t.Errorf("%s: %d memory passes made clientset calls %v, one counted pass made %v", shape.Name, samples, sampled, calls)
		}
		if writes := fleetfixture.Writes(pass.Ops.APIServer()); writes != 0 {
			t.Errorf("%s: the pass wrote %d times; a replica at rest is not written", shape.Name, writes)
		}
	}
	golden.Close()
}

// The fake clientset records ordinary requests, watches and proxy requests
// together. Read its history after the pass so counting adds no measured work.
func clientsetCallCounts(set *kubefake.Clientset) map[string]int {
	calls := map[string]int{}
	for _, action := range set.Actions() {
		calls[action.GetVerb()+"/"+action.GetResource().Resource]++
	}
	return calls
}

func holdClientsetCalls(golden *allocbudget.File, shape string, calls map[string]int) {
	for key, n := range calls {
		golden.CheckExactCount(shape+"/clientset/"+key, int64(n))
	}
	golden.CheckExactCount(shape+"/clientset/total", int64(fleetfixture.Total(calls)))
}

func TestFleetClientsetCountsGetsAndWatches(t *testing.T) {
	config := fleetfixture.OperatorConfig()
	set := kubefake.NewSimpleClientset(config)
	configMaps := set.CoreV1().ConfigMaps(config.Namespace)
	if _, err := configMaps.Get(t.Context(), config.Name, metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	stream, err := configMaps.Watch(t.Context(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stream.Stop()
	want := map[string]int{"get/configmaps": 1, "watch/configmaps": 1}
	if got := clientsetCallCounts(set); !maps.Equal(got, want) {
		t.Errorf("clientset calls = %v, want %v", got, want)
	}
}

func TestPodsControlledByReadsOwnersInPlace(t *testing.T) {
	ir := podGroupTestReplica()
	pods := statusPublicationPods(ir, statusPublicationShape{instances: 5, pods: 1})
	pods[1] = nil
	pods[2].OwnerReferences[0].UID = "other-replica"
	pods[3].OwnerReferences = nil
	want := []*corev1.Pod{pods[0], pods[4]}

	var got []*corev1.Pod
	resultAllocations := allocbudget.Measure(func() { got = slices.Clone(want) })
	ownerAllocations := allocbudget.Measure(func() { got = podsControlledBy(pods, ir.UID) })
	if !slices.Equal(got, want) {
		t.Fatal("the owner check must return both matching pods in their original order")
	}
	if ownerAllocations > resultAllocations {
		t.Errorf("checking %d pods made %d allocations, the result slice alone took %d", len(pods), ownerAllocations, resultAllocations)
	}
}

// fleetGroups are one PodGroup per gang of a gang shape, controlled by the
// replica and sized to the gang; the first passes bring them to what the
// plan asks for.
func fleetGroups(ir *v1beta1.InferenceReplica, shape fleetfixture.Shape) []client.Object {
	if shape.Pods <= 1 {
		return nil
	}
	component := v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component)
	var groups []client.Object
	for i := 0; i < shape.Instances; i++ {
		groups = append(groups, &schedulingv1alpha1.PodGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name:      query.PodGroupName(ir.NamePrefix(), component, int32(i)),
				Namespace: ir.Namespace,
				Labels:    map[string]string{query.LabelInstanceIdx: strconv.Itoa(i)},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ir,
					v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"))},
			},
			Spec: schedulingv1alpha1.PodGroupSpec{MinMember: int32(shape.Pods)},
		})
	}
	return groups
}
