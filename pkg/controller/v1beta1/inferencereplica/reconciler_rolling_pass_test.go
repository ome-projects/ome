package inferencereplica

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/utils/testing/fleetfixture"
)

var updateRollingPass = flag.Bool("update-rolling-pass", false, "record the cost of one pass during a pod replacement")

type rollingSize struct {
	instances, replacing int
}

func (s rollingSize) name() string {
	return fmt.Sprintf("%dx1/%d", s.instances, s.replacing)
}

func (s rollingSize) updated() int { return 3 * s.instances / 5 }

func (s rollingSize) pending(index int) bool {
	return s.updated() <= index && index < s.updated()+s.replacing
}

func rollingSizes() []rollingSize {
	var sizes []rollingSize
	for _, instances := range []int{1000, 2000, 4000} {
		for _, replacing := range []int{50, 100, 200, 400} {
			sizes = append(sizes, rollingSize{instances, replacing})
		}
	}
	return sizes
}

// The API server sends only the objects matching each selector. The fake client
// serializes the entire namespace before filtering, which charges that work to the pass.
type rollingAPIReader struct {
	client.Reader
	store *fakeclient.Cache
}

func (r rollingAPIReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	options := (&client.ListOptions{}).ApplyOptions(opts)
	if options.LabelSelector == nil || options.FieldSelector != nil || options.Limit != 0 || options.Continue != "" || options.Raw != nil {
		return r.Reader.List(ctx, list, opts...)
	}
	var field string
	switch list.(type) {
	case *corev1.PodList:
		field = query.LabelInstanceIdx
	case *discoveryv1.EndpointSliceList:
		field = discoveryv1.LabelServiceName
	default:
		return r.Reader.List(ctx, list, opts...)
	}
	index, ok := options.LabelSelector.RequiresExactMatch(field)
	if !ok {
		return r.Reader.List(ctx, list, opts...)
	}
	selected := list.DeepCopyObject().(client.ObjectList)
	if err := r.store.List(ctx, selected, options, client.MatchingFields{field: index}, client.UnsafeDisableDeepCopy); err != nil {
		return err
	}
	data, err := json.Marshal(selected)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, list)
}

func rollingRevision(tb testing.TB, r *Reconciler, ir *v1beta1.InferenceReplica) *appsv1.ControllerRevision {
	tb.Helper()
	input := workload.ReconcileInput{DesiredSpec: desiredFromIR(ir, ir.Spec.Runners)}
	rev, err := r.ensureRevisionWithCollisionRetry(tb.Context(), ir, input)
	if err != nil {
		tb.Fatal(err)
	}
	return rev
}

func rollingObjects(tb testing.TB, size rollingSize) (*v1beta1.InferenceReplica, []client.Object) {
	tb.Helper()
	shape := fleetfixture.Shape{Instances: size.instances, Pods: 1}
	ir := fleetfixture.Replica(shape)
	ir.Finalizers = []string{TeardownFinalizer}
	ir.Spec.Runners[0].Template.Spec.Containers[0].Ports = []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}
	ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxUnavailable = ptr.To(intstr.FromInt(size.replacing))
	ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(0))
	base := fakeclient.New(tb)
	r := fleetReconciler(base, base, kubefake.NewSimpleClientset(fleetfixture.OperatorConfig()))
	old := rollingRevision(tb, r, ir)
	ir.Spec.Runners[0].Template.Spec.Containers[0].Image = "serving:v2"
	ir.Generation++
	target := rollingRevision(tb, r, ir)
	if old.Name == target.Name {
		tb.Fatal("changing the serving image must create a second revision")
	}
	fleetfixture.Counters(&ir.Status, shape, old.Name, ir.Generation)
	ir.Status.UpdateRevision = target.Name
	rows := fleetfixture.Rows(shape, old.Name)
	pods := fleetfixture.Pods(ir, shape, query.RevisionFromName(old.Name).Hash())
	settings, err := controllerconfig.NewLifecycleConfig(r.Clientset)
	if err != nil {
		tb.Fatal(err)
	}
	timeout, err := settings.ToInstanceReadyTimeout()
	if err != nil {
		tb.Fatal(err)
	}
	ready := setRollingPods(ir, size, rows, pods, target.Name, timeout)
	ir.Status.InstanceStatuses = rows
	ir.Status.ReadyReplicas = int32(len(ready))
	ir.Status.ServingReplicas = ir.Status.ReadyReplicas
	ir.Status.AvailableReplicas = ir.Status.ReadyReplicas
	ir.Status.UpdatedReplicas = int32(size.updated())
	ir.Status.UpdatedReadyReplicas = ir.Status.UpdatedReplicas
	objects := []client.Object{ir, fleetfixture.Parent(), old, target}
	objects = append(objects, pods...)
	objects = append(objects, fleetfixture.EndpointSlices(ir, ready)...)
	objects = append(objects, rollingRoutes(ir, ready[:size.updated()])...)
	objects = append(objects, rollingRoutes(ir, ready[size.updated():])...)
	return ir, append(objects, fleetfixture.Nodes()...)
}

// Each revision's routing Service publishes its own ready pods.
func rollingRoutes(ir *v1beta1.InferenceReplica, ready []client.Object) []client.Object {
	if len(ready) == 0 {
		return nil
	}
	name := query.RoutedServiceForPod(ir.NamePrefix(), workload.ComponentEngine, ready[0].(*corev1.Pod))
	objects := fleetfixture.EndpointSlices(ir, ready)
	for _, obj := range objects {
		slice := obj.(*discoveryv1.EndpointSlice)
		slice.Name = name + "-" + slice.Name
		slice.Labels[discoveryv1.LabelServiceName] = name
	}
	return append(objects, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ir.Namespace}})
}

func setRollingPods(ir *v1beta1.InferenceReplica, size rollingSize, rows []v1beta1.OMENativeInstanceStatus, pods []client.Object, target string, timeout time.Duration) []client.Object {
	now := metav1.Now()
	hash := query.RevisionFromName(target).Hash()
	var ready []client.Object
	for i, obj := range pods {
		pod, row := obj.(*corev1.Pod), &rows[i]
		setRollingPodSpec(pod, ir)
		if i < size.updated()+size.replacing {
			pod.Labels[query.LabelRevisionHash] = hash
			pod.Labels[query.LabelInstanceIncarnation] = "2"
			pod.UID += "-2"
			pod.Spec.Containers[0].Image = ir.Spec.Runners[0].Template.Spec.Containers[0].Image
			row.Incarnation = 2
		}
		if i < size.updated() {
			row.RunningRevision = target
		}
		if !size.pending(i) {
			ready = append(ready, obj)
			continue
		}
		pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
		pod.Spec.NodeName = ""
		row.ServingPodCount, row.AvailablePodCount = 0, 0
		row.Phase, row.TargetRevision = v1beta1.OMENativeInstanceUpdating, target
		row.Operation = &v1beta1.InstanceOperation{
			ID: fmt.Sprintf("update-%d-%d", i, now.Unix()), Type: v1beta1.InstanceOperationUpdate,
			Step: workload.UpdateStepDrain, Strategy: string(v1beta1.UpdateStrategyRecreatePod), TargetRevision: target,
			Reason:    fmt.Sprintf("revision %s -> %s", row.RunningRevision, target),
			StartedAt: now, LastProgressAt: now, Deadline: workload.DeadlineAt(now, timeout),
		}
	}
	return ready
}

func setRollingPodSpec(pod *corev1.Pod, ir *v1beta1.InferenceReplica) {
	pod.Spec.Containers[0].Ports = ir.Spec.Runners[0].Template.Spec.Containers[0].Ports
	pod.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: podreadiness.ConditionType}}
}

type rollingFixture struct {
	*fleetfixture.Pass
	replica    *v1beta1.InferenceReplica
	reconciler *Reconciler
	set        *kubefake.Clientset
}

func newRollingPass(tb testing.TB, size rollingSize) *rollingFixture {
	tb.Helper()
	ir, objects := rollingObjects(tb, size)
	base := fakeclient.New(tb, fakeclient.UIDsOnCreate(), fakeclient.WithObjects(objects...),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}))
	server := fakeclient.Cached(tb, base, nil, rollingLabelIndex(&corev1.Pod{}, query.LabelInstanceIdx),
		rollingLabelIndex(&discoveryv1.EndpointSlice{}, discoveryv1.LabelServiceName))
	ops := fakeclient.NewOperations()
	cache := fakeclient.Cached(tb, server, ops,
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		fakeclient.WithIndex(&v1beta1.InferenceReplica{}, irUIDIndexField, irUIDIndexExtractor),
		fakeclient.WithIndex(&corev1.Node{}, query.NodeUnschedulableField, query.NodeUnschedulableIndexExtractor))
	set := kubefake.NewSimpleClientset(fleetfixture.OperatorConfig())
	r := fleetReconciler(cache, fakeclient.CountingReader(rollingAPIReader{Reader: base, store: server}, ops), set)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	pass := &fleetfixture.Pass{Ops: ops, Reconcile: func(ctx context.Context) error {
		_, err := r.Reconcile(ctx, req)
		return err
	}}
	pass.Settle(tb)
	checkRollingReplica(tb, r.cachedReader(), ir, size)
	checkRollingPods(tb, cache, ir, size, rollingPodIndexes(objects))
	pass.Ops.Reset()
	set.ClearActions()
	return &rollingFixture{Pass: pass, replica: ir, reconciler: r, set: set}
}

func rollingLabelIndex(obj client.Object, field string) fakeclient.Option {
	return fakeclient.WithIndex(obj, field, func(o client.Object) []string { return []string{o.GetLabels()[field]} })
}

func rollingPodIndexes(objects []client.Object) map[types.UID]int32 {
	indexes := make(map[types.UID]int32)
	for _, obj := range objects {
		if pod, ok := obj.(*corev1.Pod); ok {
			indexes[pod.UID], _ = query.InstanceIdxFromLabels(pod)
		}
	}
	return indexes
}

func checkRollingPods(tb testing.TB, reads client.Reader, ir *v1beta1.InferenceReplica, size rollingSize, indexes map[types.UID]int32) {
	tb.Helper()
	pods := &corev1.PodList{}
	if err := reads.List(tb.Context(), pods, client.InNamespace(ir.Namespace)); err != nil {
		tb.Fatal(err)
	}
	if len(pods.Items) != size.instances {
		tb.Fatalf("found %d pods for %d single-pod Instances", len(pods.Items), size.instances)
	}
	seen := make(map[int32]bool, size.instances)
	for i := range pods.Items {
		pod := &pods.Items[i]
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || index < 0 || int(index) >= size.instances || seen[index] || !metav1.IsControlledBy(pod, ir) ||
			pod.Labels[constants.OMEComponentLabel] != string(ir.Spec.Component) {
			tb.Fatalf("unexpected pod %s for Instance %d", pod.Name, index)
		}
		seen[index] = true
		original, found := indexes[pod.UID]
		if !found || original != index || pod.UID == "" || !query.PodNameIs(pod.Name, ir.NamePrefix(), workload.ComponentEngine, index, workload.RunnerDefault, 0) {
			tb.Fatalf("pod %s has the wrong name or UID at Instance %d", pod.Name, index)
		}
		rev, setNumber, image := ir.Status.CurrentRevision, 1, fleetfixture.Image
		if int(index) < size.updated()+size.replacing {
			rev, setNumber, image = ir.Status.UpdateRevision, 2, ir.Spec.Runners[0].Template.Spec.Containers[0].Image
		}
		pending := size.pending(int(index))
		phase := corev1.PodRunning
		if pending {
			phase = corev1.PodPending
		}
		if !query.RevisionFromPod(pod).Same(query.RevisionFromName(rev)) || pod.Labels[query.LabelInstanceIncarnation] != strconv.Itoa(setNumber) ||
			pod.Spec.Containers[0].Image != image || pod.Status.Phase != phase || podreadiness.ReadyAndServing(pod) == pending {
			tb.Fatalf("pod %s should run %s in set %d, pending=%t", pod.Name, image, setNumber, pending)
		}
	}
}

func checkRollingReplica(tb testing.TB, reads client.Reader, ir *v1beta1.InferenceReplica, size rollingSize) {
	tb.Helper()
	got := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(tb.Context(), reads, client.ObjectKeyFromObject(ir), got); err != nil {
		tb.Fatal(err)
	}
	wantReady := int32(size.instances - size.replacing)
	if got.Status.CurrentRevision != ir.Status.CurrentRevision || got.Status.UpdateRevision != ir.Status.UpdateRevision {
		tb.Fatalf("the replica reports revisions %s and %s, want %s and %s",
			got.Status.CurrentRevision, got.Status.UpdateRevision, ir.Status.CurrentRevision, ir.Status.UpdateRevision)
	}
	if got.Status.Replicas != int32(size.instances) || got.Status.ReadyReplicas != wantReady ||
		got.Status.ServingReplicas != wantReady || got.Status.AvailableReplicas != wantReady ||
		got.Status.UpdatedReplicas != int32(size.updated()) || got.Status.UpdatedReadyReplicas != int32(size.updated()) ||
		len(got.Status.InstanceStatuses) != size.instances {
		tb.Fatalf("wanted %d rows, %d ready, serving and available, and %d updated and ready. Got %d rows, %d replicas, %d ready, %d serving, %d available, %d updated and %d updated ready",
			size.instances, wantReady, size.updated(), len(got.Status.InstanceStatuses), got.Status.Replicas,
			got.Status.ReadyReplicas, got.Status.ServingReplicas, got.Status.AvailableReplicas, got.Status.UpdatedReplicas, got.Status.UpdatedReadyReplicas)
	}
	for i, row := range got.Status.InstanceStatuses {
		if row.Index != int32(i) {
			tb.Fatalf("row %d has index %d", i, row.Index)
		}
		if size.pending(i) {
			if row.Phase != v1beta1.OMENativeInstanceUpdating || row.TargetRevision != ir.Status.UpdateRevision ||
				row.Incarnation != 2 || row.RunningRevision != ir.Status.CurrentRevision || row.ServingPodCount != 0 ||
				row.Operation == nil || row.Operation.TargetRevision != row.TargetRevision ||
				row.Operation.Type != v1beta1.InstanceOperationUpdate || row.Operation.Step != workload.UpdateStepDrain {
				tb.Fatalf("Instance %d should be replacing its pod on %s, got %+v", i, ir.Status.UpdateRevision, row)
			}
			continue
		}
		want := ir.Status.CurrentRevision
		if i < size.updated() {
			want = ir.Status.UpdateRevision
		}
		if row.Phase != v1beta1.OMENativeInstanceReady || row.RunningRevision != want || row.Operation != nil {
			tb.Fatalf("Instance %d should be ready on %s, got %+v", i, want, row)
		}
	}
}

func BenchmarkFleetPassDuringRoll(b *testing.B) {
	for _, size := range rollingSizes() {
		b.Run(size.name(), func(b *testing.B) {
			pass := newRollingPass(b, size)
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

// The four pods of each group need different work in the same pass. One name
// is free, one old pod has drained, one replacement can serve, and one waits.
func (f *rollingFixture) stagePodChanges(tb testing.TB, size rollingSize) map[types.UID]int32 {
	tb.Helper()
	c := f.reconciler.Client
	shape := fleetfixture.Shape{Instances: size.instances, Pods: 1}
	old := fleetfixture.Pods(f.replica, shape, query.RevisionFromName(f.replica.Status.CurrentRevision).Hash())
	prior := make(map[types.UID]int32, size.replacing)
	for i, obj := range old[size.updated() : size.updated()+size.replacing] {
		pod := obj.(*corev1.Pod)
		current := &corev1.Pod{}
		if err := c.Get(tb.Context(), client.ObjectKeyFromObject(pod), current); err != nil {
			tb.Fatal(err)
		}
		prior[current.UID] = int32(size.updated() + i)
		switch i % 4 {
		case 0:
			if err := c.Delete(tb.Context(), pod); err != nil {
				tb.Fatal(err)
			}
		case 1:
			if err := c.Delete(tb.Context(), pod); err != nil {
				tb.Fatal(err)
			}
			setRollingPodSpec(pod, f.replica)
			for j, condition := range pod.Status.Conditions {
				if condition.Type != corev1.ContainersReady {
					pod.Status.Conditions[j].Status = corev1.ConditionFalse
				}
			}
			if err := c.Create(tb.Context(), pod); err != nil {
				tb.Fatal(err)
			}
		case 2:
			showRunningReplacement(tb, c, current, pod)
		}
	}
	return prior
}

func showRunningReplacement(tb testing.TB, c client.Client, pod, old *corev1.Pod) {
	tb.Helper()
	pod.Spec.NodeName = old.Spec.NodeName
	if err := c.Update(tb.Context(), pod); err != nil {
		tb.Fatal(err)
	}
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning, PodIP: old.Status.PodIP,
		Conditions: []corev1.PodCondition{
			{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
			{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.Now()},
		},
	}
	if err := c.Status().Update(tb.Context(), pod); err != nil {
		tb.Fatal(err)
	}
}

func (f *rollingFixture) checkPodChanges(t *testing.T, size rollingSize, prior map[types.UID]int32) {
	t.Helper()
	ir := f.replica
	for offset := range size.replacing {
		index := int32(size.updated() + offset)
		name := query.PodName(ir.NamePrefix(), workload.ComponentEngine, index, workload.RunnerDefault, 0)
		pod := &corev1.Pod{}
		err := f.reconciler.Client.Get(t.Context(), client.ObjectKey{Namespace: ir.Namespace, Name: name}, pod)
		if offset%4 == 1 {
			if err == nil || client.IgnoreNotFound(err) != nil {
				t.Fatalf("expected the drained pod %s to be gone, got %v", name, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		checkReplacementPod(t, pod, ir, prior, index, offset%4)
		if !query.RevisionFromPod(pod).Same(query.RevisionFromName(ir.Status.UpdateRevision)) ||
			pod.Spec.Containers[0].Image != ir.Spec.Runners[0].Template.Spec.Containers[0].Image ||
			podreadiness.IsServing(pod) != (offset%4 == 2) {
			t.Fatalf("pod %s should run the requested image with serving=%t", name, offset%4 == 2)
		}
	}
}

func checkReplacementPod(t *testing.T, pod *corev1.Pod, ir *v1beta1.InferenceReplica, prior map[types.UID]int32, index int32, group int) {
	t.Helper()
	label, ok := query.InstanceIdxFromLabels(pod)
	if !ok || label != index || !metav1.IsControlledBy(pod, ir) || pod.UID == "" {
		t.Fatalf("pod %s must belong to Instance %d of replica %s", pod.Name, index, ir.Name)
	}
	previousIndex, existed := prior[pod.UID]
	if existed != (group != 0) || (existed && previousIndex != index) {
		t.Fatalf("Instance %d has an unexpected pod UID %s after replacement", index, pod.UID)
	}
	if query.IsTerminalPod(pod) || (group == 2 && (pod.Status.Phase != corev1.PodRunning || !podreadiness.IsContainersReady(pod))) {
		t.Fatalf("Instance %d has unexpected pod phase %s or container readiness", index, pod.Status.Phase)
	}
}

// The samples include only Reconcile. In particular, staging a change to a
// pod and reading the published result both happen outside the counters.
func (f *rollingFixture) holdPass(t *testing.T, golden *allocbudget.File, name string) map[string]int {
	t.Helper()
	// Each sample begins with a fresh copy of the operator configuration.
	f.reconciler.ConfigCache = controllerconfig.NewConfigCache(fleetfixture.ConfigCacheTTL)
	if _, err := controllerconfig.NewLifecycleConfigCached(f.reconciler.ConfigCache, f.set); err != nil {
		t.Fatal(err)
	}
	f.Ops.Reset()
	f.set.ClearActions()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	start := time.Now()
	f.Run(t)
	wall := time.Since(start)
	runtime.ReadMemStats(&after)
	allocations, bytes := after.Mallocs-before.Mallocs, after.TotalAlloc-before.TotalAlloc
	golden.CheckCount(name+"/allocations", int64(allocations))
	golden.CheckCount(name+"/bytes", int64(bytes))
	fleetfixture.HoldOperations(golden, name, f.Ops)
	calls := clientsetCallCounts(f.set)
	holdClientsetCalls(golden, name, calls)
	requests := f.Ops.APIServer()
	t.Logf("%s: %s, %d allocations, %d bytes, cache %v, API %v, clientset %v",
		name, wall, allocations, bytes, f.Ops.Cache(), requests, calls)
	return requests
}

func TestFleetPassDuringRollStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "rolling_pass_allocations.json"), *updateRollingPass)
	for _, size := range rollingSizes() {
		pass := newRollingPass(t, size)
		requests := pass.holdPass(t, golden, size.name()+"/pending")
		if n := fleetfixture.Writes(requests); n != 0 {
			t.Fatalf("%s made %d writes while all replacements were pending", size.name(), n)
		}
		if size == (rollingSize{instances: 2000, replacing: 200}) {
			prior := pass.stagePodChanges(t, size)
			requests = pass.holdPass(t, golden, size.name()+"/changing-pods")
			for _, verb := range []string{"create/Pod", "delete/Pod", "status-patch/Pod"} {
				if requests[verb] != size.replacing/4 {
					t.Errorf("%s made %d %s requests, want %d", size.name(), requests[verb], verb, size.replacing/4)
				}
			}
			pass.checkPodChanges(t, size, prior)
		}
	}
	golden.Close()
}
