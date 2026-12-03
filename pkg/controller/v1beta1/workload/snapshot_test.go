package workload_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Reading cached and live observations of a workload.

// countingReader wraps a client.Reader and counts List calls, so tests can
// assert the snapshot Lists each source at most once (memoization).
type countingReader struct {
	client.Client
	lists   int
	listErr error
}

func (c *countingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	c.lists++
	if c.listErr != nil {
		return c.listErr
	}
	return c.Client.List(ctx, list, opts...)
}

func snapshotScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatalf("add corev1: %v", err)
	}
	return s
}

// TestObservedSnapshot_LivePodsMemoized: the live source is Listed at most
// once per snapshot no matter how many passes call LivePods — the property
// that keeps the read count identical to the per-pass helpers (and off the
// apiserver hot path on large clusters).
func TestObservedSnapshot_LivePodsMemoized(t *testing.T) {
	fc := fake.NewClientBuilder().WithScheme(snapshotScheme(t)).Build()
	cr := &countingReader{Client: fc}
	deps := types.Deps{Client: fc, APIReader: cr}
	input := types.ReconcileInput{Key: types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "own"}}

	snap := workload.NewObservedSnapshot(deps, input, types.ComponentEngine, nil)
	for i := 0; i < 3; i++ {
		if _, err := snap.LivePods(context.Background()); err != nil {
			t.Fatalf("LivePods: %v", err)
		}
	}
	if cr.lists != 1 {
		t.Errorf("live source Listed %d times across 3 LivePods calls, want 1 (memoized)", cr.lists)
	}

	// A fresh snapshot re-reads (memoization is per-reconcile, not global).
	snap2 := workload.NewObservedSnapshot(deps, input, types.ComponentEngine, nil)
	if _, err := snap2.LivePods(context.Background()); err != nil {
		t.Fatalf("LivePods (snap2): %v", err)
	}
	if cr.lists != 2 {
		t.Errorf("fresh snapshot must re-List: got %d want 2", cr.lists)
	}
}

func TestObservedSnapshotKeepsCachedAndLiveObservationsSeparate(t *testing.T) {
	scheme := snapshotScheme(t)
	cachedPod := snapshotPod("cached-pod", "0")
	livePod := snapshotPod("live-pod", "1")
	cachedClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(cachedPod).
		WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor).
		Build()
	liveClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(livePod).Build()
	cached := &countingReader{Client: cachedClient}
	live := &countingReader{Client: liveClient}
	input := types.ReconcileInput{
		Key: types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "own"},
		ObservedState: types.WorkloadObservedState{InstanceStatuses: []types.InstanceStatus{
			{Index: 0},
			{Index: 1},
		}},
	}
	snapshot := workload.NewObservedSnapshot(
		types.Deps{Client: cached, APIReader: live},
		input,
		types.ComponentEngine,
		input.ObservedState.InstanceStatuses,
	)

	for i := 0; i < 3; i++ {
		cachedObservation, err := snapshot.CachedObservation(context.Background())
		if err != nil {
			t.Fatalf("CachedObservation: %v", err)
		}
		if cachedObservation.PodSource() != workload.PodObservationSourceCache ||
			cachedObservation.PodScope() != workload.PodObservationScopeSelector {
			t.Fatalf("cached provenance = source %v scope %v", cachedObservation.PodSource(), cachedObservation.PodScope())
		}
		cachedZero, _ := cachedObservation.CurrentCounters(0)
		cachedOne, _ := cachedObservation.CurrentCounters(1)
		if cachedZero.PodCount != 1 || cachedOne.PodCount != 0 {
			t.Fatalf("cached observation used the wrong Pod set")
		}

		liveObservation, err := snapshot.LiveObservation(context.Background())
		if err != nil {
			t.Fatalf("LiveObservation: %v", err)
		}
		if liveObservation.PodSource() != workload.PodObservationSourceAPIReader ||
			liveObservation.PodScope() != workload.PodObservationScopeSelector {
			t.Fatalf("live provenance = source %v scope %v", liveObservation.PodSource(), liveObservation.PodScope())
		}
		liveZero, _ := liveObservation.CurrentCounters(0)
		liveOne, _ := liveObservation.CurrentCounters(1)
		if liveZero.PodCount != 0 || liveOne.PodCount != 1 {
			t.Fatalf("live observation used the wrong Pod set")
		}
	}
	if cached.lists != 1 || live.lists != 1 {
		t.Fatalf("Pod Lists = cached %d live %d, want 1 each", cached.lists, live.lists)
	}
}

func TestObservedSnapshotAuthoritativeEmptyObservationDoesNotList(t *testing.T) {
	fc := fake.NewClientBuilder().WithScheme(snapshotScheme(t)).WithObjects(snapshotPod("live-pod", "0")).Build()
	live := &countingReader{Client: fc}
	owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-uid"}}
	input := types.ReconcileInput{
		OwnerObject:   owner,
		Key:           types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "own"},
		ObservedState: types.WorkloadObservedState{InstanceStatuses: []types.InstanceStatus{{Index: 0}}},
		AuthoritativePods: &types.ComponentPodSnapshot{
			OwnerUID:   owner.UID,
			Pods:       []*corev1.Pod{},
			ByInstance: map[int32][]*corev1.Pod{},
		},
	}
	snapshot := workload.NewObservedSnapshot(
		types.Deps{Client: fc, APIReader: live},
		input,
		types.ComponentEngine,
		input.ObservedState.InstanceStatuses,
	)

	observation, err := snapshot.LiveObservation(context.Background())
	if err != nil {
		t.Fatalf("LiveObservation: %v", err)
	}
	if live.lists != 0 {
		t.Fatalf("authoritative empty observation performed %d Pod Lists", live.lists)
	}
	current, _ := observation.CurrentCounters(0)
	if observation.PodScope() != workload.PodObservationScopeOwnerUID || current.PodCount != 0 {
		t.Fatalf("authoritative empty observation = scope %v current %+v", observation.PodScope(), current)
	}
}

func TestObservedSnapshotReportsUnprovenAuthoritativeScopeAsUnknown(t *testing.T) {
	fc := fake.NewClientBuilder().WithScheme(snapshotScheme(t)).Build()
	owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-uid"}}
	tests := []struct {
		name     string
		ownerUID k8stypes.UID
	}{
		{name: "missing owner UID"},
		{name: "different owner UID", ownerUID: "other-owner"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := types.ReconcileInput{
				OwnerObject: owner,
				Key:         types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "own"},
				AuthoritativePods: &types.ComponentPodSnapshot{
					OwnerUID: test.ownerUID,
					ByInstance: map[int32][]*corev1.Pod{
						0: {snapshotPod("preloaded", "0")},
					},
				},
			}
			snapshot := workload.NewObservedSnapshot(types.Deps{Client: fc}, input, types.ComponentEngine, nil)
			observation, err := snapshot.LiveObservation(context.Background())
			if err != nil {
				t.Fatalf("LiveObservation: %v", err)
			}
			current, _ := observation.CurrentCounters(0)
			if observation.PodScope() != workload.PodObservationScopeUnknown || current.PodCount != 1 {
				t.Fatalf("scope=%v current=%+v", observation.PodScope(), current)
			}
		})
	}
}

func TestObservedSnapshotTagsLiveFallbackAsCache(t *testing.T) {
	fc := fake.NewClientBuilder().WithScheme(snapshotScheme(t)).WithObjects(snapshotPod("cached-pod", "0")).Build()
	cached := &countingReader{Client: fc}
	input := types.ReconcileInput{
		Key: types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "own"},
	}
	snapshot := workload.NewObservedSnapshot(types.Deps{Client: cached}, input, types.ComponentEngine, nil)

	observation, err := snapshot.LiveObservation(context.Background())
	if err != nil {
		t.Fatalf("LiveObservation: %v", err)
	}
	if observation.PodSource() != workload.PodObservationSourceCache ||
		observation.PodScope() != workload.PodObservationScopeSelector {
		t.Fatalf("fallback provenance = source %v scope %v", observation.PodSource(), observation.PodScope())
	}
	if cached.lists != 1 {
		t.Fatalf("fallback Lists = %d, want 1", cached.lists)
	}
}

func TestObservedSnapshotMemoizesReadErrors(t *testing.T) {
	wantErr := errors.New("pod list failed")
	fc := fake.NewClientBuilder().WithScheme(snapshotScheme(t)).Build()
	cached := &countingReader{Client: fc, listErr: wantErr}
	live := &countingReader{Client: fc, listErr: wantErr}
	input := types.ReconcileInput{Key: types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "own"}}
	snapshot := workload.NewObservedSnapshot(types.Deps{Client: cached, APIReader: live}, input, types.ComponentEngine, nil)

	for i := 0; i < 3; i++ {
		if _, err := snapshot.CachedObservation(context.Background()); !errors.Is(err, wantErr) {
			t.Fatalf("CachedObservation error = %v, want %v", err, wantErr)
		}
		if _, err := snapshot.LiveObservation(context.Background()); !errors.Is(err, wantErr) {
			t.Fatalf("LiveObservation error = %v, want %v", err, wantErr)
		}
	}
	if cached.lists != 1 || live.lists != 1 {
		t.Fatalf("failed Pod Lists = cached %d live %d, want 1 each", cached.lists, live.lists)
	}
}

func snapshotPod(name, index string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      name,
		Namespace: "ns",
		Labels: map[string]string{
			constants.InferenceServicePodLabelKey: "own",
			constants.OMEComponentLabel:           string(types.ComponentEngine),
			query.LabelManagedBy:                  query.ManagedByOMENative,
			query.LabelInstanceIdx:                index,
		},
	}}
}

// revisionGetCounter counts the ControllerRevision Gets a reader serves,
// so a test can assert how many times the snapshot read a revision.
type revisionGetCounter struct {
	client.Client
	gets int
}

func (c *revisionGetCounter) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*appsv1.ControllerRevision); ok {
		c.gets++
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// TestObservedSnapshot_RunningRevisionPodSpecMemoizedByRevision: the
// running revision an Instance names is read once per revision name,
// however many Instances share it and however many times Plan asks,
// through the revision-bookkeeping role (the live reader); a row that
// names no revision or a revision that is gone is no baseline and no
// error.
func TestObservedSnapshot_RunningRevisionPodSpecMemoizedByRevision(t *testing.T) {
	scheme := snapshotScheme(t)
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add appsv1: %v", err)
	}
	spec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}}
	raw, err := json.Marshal(revision.DataPayload{PodSpec: spec})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	shared := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "svc-engine-shared", Namespace: "ns"}}
	shared.Data.Raw = raw
	// The revision lives only behind the live reader: the cached client
	// must not be the one answering.
	live := &revisionGetCounter{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(shared).Build()}
	cached := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := types.Deps{Client: cached, APIReader: live}
	input := types.ReconcileInput{
		Key: types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "svc"},
		ObservedState: types.WorkloadObservedState{InstanceStatuses: []types.InstanceStatus{
			{Index: 0, RunningRevision: "svc-engine-shared"},
			{Index: 1, RunningRevision: "svc-engine-shared"},
			{Index: 2, RunningRevision: "svc-engine-gone"},
			{Index: 3},
		}},
	}
	snap := workload.NewObservedSnapshot(deps, input, types.ComponentEngine, input.ObservedState.InstanceStatuses)

	for _, idx := range []int32{0, 1, 0, 1} {
		got, err := snap.RunningRevisionPodSpec(context.Background(), idx)
		if err != nil {
			t.Fatalf("RunningRevisionPodSpec(%d): %v", idx, err)
		}
		if got == nil || got.Containers[0].Image != "test:v1" {
			t.Errorf("RunningRevisionPodSpec(%d) = %+v, want the recorded spec", idx, got)
		}
	}
	if live.gets != 1 {
		t.Errorf("shared revision read %d times across two Instances and repeated calls, want 1 (memoized)", live.gets)
	}
	for _, idx := range []int32{2, 3} {
		got, err := snap.RunningRevisionPodSpec(context.Background(), idx)
		if err != nil || got != nil {
			t.Errorf("RunningRevisionPodSpec(%d) = (%+v, %v), want no baseline and no error", idx, got, err)
		}
	}
	if live.gets != 2 {
		t.Errorf("a gone revision costs one read and a row without a revision none: got %d reads, want 2", live.gets)
	}
}

// snapshotBoundPod is a Running pod of Instance index bound to node.
func snapshotBoundPod(name, index, node string) *corev1.Pod {
	pod := snapshotPod(name, index)
	pod.UID = k8stypes.UID("uid-" + name)
	pod.Spec.NodeName = node
	pod.Status.Phase = corev1.PodRunning
	return pod
}

// TestObservedSnapshot_PodBoundToAMissingNodeIsLeftOutOfBothViews: a pod
// whose Node object no longer exists runs nowhere, so neither the cached
// nor the live view counts it; a pod on a Node the cluster holds, and an
// unbound pod, stay.
func TestObservedSnapshot_PodBoundToAMissingNodeIsLeftOutOfBothViews(t *testing.T) {
	scheme := snapshotScheme(t)
	onHeld := snapshotBoundPod("on-held", "0", "node-a")
	onMissing := snapshotBoundPod("on-missing", "1", "node-b")
	unbound := snapshotBoundPod("unbound", "2", "")
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(onHeld, onMissing, unbound, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}).
		WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor).
		Build()
	input := types.ReconcileInput{Key: types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "own"}}

	snapshot := workload.NewObservedSnapshot(types.Deps{Client: c, APIReader: c}, input, types.ComponentEngine, nil)
	for name, view := range map[string]func(context.Context) (map[int32][]*corev1.Pod, error){
		"cached": snapshot.CachedPods, "live": snapshot.LivePods,
	} {
		pods, err := view(context.Background())
		if err != nil {
			t.Fatalf("%s view: %v", name, err)
		}
		if len(pods[0]) != 1 || len(pods[2]) != 1 {
			t.Fatalf("%s view lost a pod it must keep: instance 0 has %d, instance 2 has %d", name, len(pods[0]), len(pods[2]))
		}
		if len(pods[1]) != 0 {
			t.Fatalf("%s view still counts pod %s, bound to a Node the cluster does not hold", name, pods[1][0].Name)
		}
	}
}

// TestObservedSnapshot_PodsLeftOutForAMissingNodeAreKeptAsideInNameOrder:
// the pods a view left out are what the pass removes, named once each
// across both views and in a fixed order.
func TestObservedSnapshot_PodsLeftOutForAMissingNodeAreKeptAsideInNameOrder(t *testing.T) {
	scheme := snapshotScheme(t)
	second := snapshotBoundPod("b-on-missing", "1", "node-b")
	first := snapshotBoundPod("a-on-missing", "2", "node-c")
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(snapshotBoundPod("on-held", "0", "node-a"), second, first, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}).
		WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor).
		Build()
	input := types.ReconcileInput{Key: types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "own"}}

	snapshot := workload.NewObservedSnapshot(types.Deps{Client: c, APIReader: c}, input, types.ComponentEngine, nil)
	if got := snapshot.GonePods(); len(got) != 0 {
		t.Fatalf("before any view is taken nothing is kept aside, got %d", len(got))
	}
	if _, err := snapshot.CachedPods(context.Background()); err != nil {
		t.Fatalf("cached view: %v", err)
	}
	if _, err := snapshot.LivePods(context.Background()); err != nil {
		t.Fatalf("live view: %v", err)
	}
	gone := snapshot.GonePods()
	if len(gone) != 2 || gone[0].Name != "a-on-missing" || gone[1].Name != "b-on-missing" {
		names := make([]string, 0, len(gone))
		for _, pod := range gone {
			names = append(names, pod.Name)
		}
		t.Fatalf("kept aside = %v; want the two pods on missing nodes once each, in name order", names)
	}
}

// TestObservedSnapshot_PreloadedPodsAreReadTheSameWay: the live view over
// the pods the adapter preloaded applies the same Node reading and keeps
// the adapter's buckets when nothing is gone.
func TestObservedSnapshot_PreloadedPodsAreReadTheSameWay(t *testing.T) {
	scheme := snapshotScheme(t)
	onHeld := snapshotBoundPod("on-held", "0", "node-a")
	onMissing := snapshotBoundPod("on-missing", "1", "node-b")
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}).Build()
	input := types.ReconcileInput{
		Key: types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "own"},
		AuthoritativePods: &types.ComponentPodSnapshot{
			Pods:       []*corev1.Pod{onHeld, onMissing},
			ByInstance: query.BucketPodsByInstanceIdx([]*corev1.Pod{onHeld, onMissing}),
		},
	}
	snapshot := workload.NewObservedSnapshot(types.Deps{Client: c, APIReader: c}, input, types.ComponentEngine, nil)
	pods, err := snapshot.LivePods(context.Background())
	if err != nil {
		t.Fatalf("live view: %v", err)
	}
	if len(pods[0]) != 1 || len(pods[1]) != 0 {
		t.Fatalf("preloaded view: instance 0 has %d pods, instance 1 has %d; want 1 and 0", len(pods[0]), len(pods[1]))
	}
	if gone := snapshot.GonePods(); len(gone) != 1 || gone[0] != onMissing {
		t.Fatalf("kept aside %d pods, want the preloaded pod on the missing node", len(gone))
	}
}

// TestObservedSnapshot_RevisionNumberMemoizedByName: a revision's number
// is read once per name through the revision-bookkeeping role (the live
// reader), however many times Plan asks; a revision that is gone reads as
// not found with no error, at one read; a snapshot built without a reader
// knows no numbers and reads nothing.
func TestObservedSnapshot_RevisionNumberMemoizedByName(t *testing.T) {
	scheme := snapshotScheme(t)
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add appsv1: %v", err)
	}
	second := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "svc-engine-second", Namespace: "ns"}, Revision: 2}
	live := &revisionGetCounter{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(second).Build()}
	cached := fake.NewClientBuilder().WithScheme(scheme).Build()
	input := types.ReconcileInput{Key: types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "svc"}}
	snap := workload.NewObservedSnapshot(types.Deps{Client: cached, APIReader: live}, input, types.ComponentEngine, nil)

	for range 3 {
		number, found, err := snap.RevisionNumber(context.Background(), "svc-engine-second")
		if err != nil || !found || number != 2 {
			t.Fatalf("RevisionNumber(second) = (%d, %v, %v), want (2, true, nil)", number, found, err)
		}
	}
	if live.gets != 1 {
		t.Errorf("one revision read %d times across repeated calls, want 1 (memoized)", live.gets)
	}
	for range 2 {
		number, found, err := snap.RevisionNumber(context.Background(), "svc-engine-gone")
		if err != nil || found || number != 0 {
			t.Fatalf("RevisionNumber(gone) = (%d, %v, %v), want (0, false, nil)", number, found, err)
		}
	}
	if live.gets != 2 {
		t.Errorf("a gone revision costs one read: got %d reads, want 2", live.gets)
	}

	readerless := workload.NewObservedSnapshot(types.Deps{}, input, types.ComponentEngine, nil)
	if number, found, err := readerless.RevisionNumber(context.Background(), "svc-engine-second"); err != nil || found || number != 0 {
		t.Errorf("RevisionNumber without a reader = (%d, %v, %v), want (0, false, nil)", number, found, err)
	}
}

// Grouping pods by instance and accounting for missing nodes.

var updatePodBucketsGoldens = flag.Bool("update-pod-buckets", false, "re-record testdata/pod_buckets_allocations.json from this run")

// podBucketShape is one shape of a Component at rest: how many Instances
// it has and how many pods each runs.
type podBucketShape struct {
	name            string
	instances, pods int
}

// podBucketShapes are the budget's shapes: the largest reference replica
// of single-pod Instances and a quarter of it, 160 gangs of a leader and
// seven workers, and the largest reference gang service, 1,725 gangs
// of a leader and one worker.
func podBucketShapes() []podBucketShape {
	return []podBucketShape{
		{name: "1000x1", instances: 1000, pods: 1},
		{name: "4000x1", instances: 4000, pods: 1},
		{name: "160x8", instances: 160, pods: 8},
		{name: "1725x2", instances: 1725, pods: 2},
	}
}

// nodesPresentExcept reads every Node as present but the ones it names.
type nodesPresentExcept map[string]struct{}

func (n nodesPresentExcept) NodeExists(_ context.Context, name string) (bool, error) {
	_, missing := n[name]
	return !missing, nil
}

// podBucketsFixture is one Component at rest as the readers of its pods see
// it in one pass: every row Ready on the spec revision with its pods
// serving, the pods as the cache lists them, the plan over the rows, the
// revision the rows run, and the pass's one cached list of the pods, taken
// once from the client and read first by the plan's observation.
type podBucketsFixture struct {
	ctx          context.Context
	client       client.Client
	input        workloadtypes.ReconcileInput
	plan         workloadtypes.ComponentPlan
	target       *appsv1.ControllerRevision
	expectations *workloadtypes.Expectations
	nodes        nodesPresentExcept
	// rows is the store the rows live in, which the create pass writes
	// through and the fixture reads back into the input.
	rows *testAtomicMutationStore
	// pods is the list the pass took from the client, the slice every
	// reader of the pass is handed.
	pods []*corev1.Pod
	// list is the pass's cached list, holding pods.
	list *workloadtypes.CachedPodList
}

// newPodBucketsFixture builds the Component of one shape behind a fake
// client that serves its pods through the OMENative pod index as the
// informer cache does, takes the pass's list once, and reads it through
// the plan's observation, as the first reader of a pass does.
func newPodBucketsFixture(tb testing.TB, shape podBucketShape) *podBucketsFixture {
	tb.Helper()
	const running = "svc-engine-rev-a"
	input := fleetInput(shape.instances, shape.instances, shape.pods, running)
	rows := installTestAtomicMutationStore(&input)
	applyToStore := input.ApplyInstanceMutationsWithRetryBlock
	// A batch whose every mutation the pass found unchanged on its copy
	// is answered as the controller's writer answers it: no read, no
	// Mutate call, no write.
	input.ApplyInstanceMutationsWithRetryBlock = func(ctx context.Context, mutations []workloadtypes.InstanceMutation, targetRevision string, mutateRetryBlock func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
		if mutateRetryBlock == nil && everyMutationUnchangedOnCopy(mutations) {
			return nil
		}
		return applyToStore(ctx, mutations, targetRevision, mutateRetryBlock)
	}
	input.ObservedState.IndexRows()
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, input.DesiredSpec, input.ObservedState)
	if err != nil {
		tb.Fatal(err)
	}
	target := revisionWithPodSpec(tb, running, input.Key.Namespace, input.DesiredSpec.PodSpec)
	objects := []client.Object{target}
	for i := 0; i < restingFleetNodes; i++ {
		objects = append(objects, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i)}})
	}
	for _, pod := range restingComponentPods(input, plan, running) {
		objects = append(objects, pod)
	}
	f := &podBucketsFixture{
		ctx:          logr.NewContext(context.Background(), logr.Discard()),
		input:        input,
		plan:         plan,
		target:       target,
		expectations: workloadtypes.NewExpectations(),
		nodes:        nodesPresentExcept{},
		rows:         rows,
	}
	f.client = fakeclient.New(tb, fakeclient.WithObjects(objects...),
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor))
	f.list = workloadtypes.NewCachedPodList(f.client)
	pods, err := f.list.Pods(f.ctx, func(ctx context.Context) ([]*corev1.Pod, error) {
		return query.ListOMENativePodsByName(ctx, f.client, input.Key.Namespace, input.Key.OwnerName, plan.Component, true)
	})
	if err != nil {
		tb.Fatalf("list the pods: %v", err)
	}
	f.pods = pods
	f.settle(tb)
	f.observation(tb, f.list)
	return f
}

// settle runs create passes until one writes no row, reading the rows the
// store holds back into the input after each: the first passes write what
// the fixture leaves to the engine, the Ready time of every row.
func (f *podBucketsFixture) settle(tb testing.TB) {
	tb.Helper()
	for i := 0; i < 8; i++ {
		writesBefore := f.rows.writes
		f.createPass(tb)
		f.rows.sync(&f.input)
		f.input.ObservedState.IndexRows()
		if f.rows.writes == writesBefore {
			return
		}
	}
	tb.Fatalf("the Component did not come to rest in 8 create passes")
}

// everyMutationUnchangedOnCopy reports whether the pass found every
// mutation of the batch unchanged on its copy of the row; an empty batch
// is one.
func everyMutationUnchangedOnCopy(mutations []workloadtypes.InstanceMutation) bool {
	for i := range mutations {
		if !mutations[i].UnchangedOnCopy {
			return false
		}
	}
	return true
}

// listed hands the pass's list out as the cache listed it, so a reader
// that takes a fresh cached list pays for no list of the client.
func (f *podBucketsFixture) listed(context.Context) ([]*corev1.Pod, error) {
	return f.pods, nil
}

// deps are what the pass's readers call out to: the list's client, the
// expectations and the Node reading.
func (f *podBucketsFixture) deps(list *workloadtypes.CachedPodList) workloadtypes.Deps {
	return workloadtypes.Deps{Client: list.Client(), Expectations: f.expectations, NodePresence: f.nodes}
}

// passInput is the input of one pass over list, with the per-pass records
// the engine's entry gives a pass.
func (f *podBucketsFixture) passInput(list *workloadtypes.CachedPodList) workloadtypes.ReconcileInput {
	input := f.input
	input.CachedPods = list
	input.Pacing = &workloadtypes.APIPacing{}
	input.PromoteWindow = &workloadtypes.PromoteWindow{}
	input.PassWake = &workloadtypes.PassWake{}
	input.Swept = &workloadtypes.SweptPods{}
	input.Held = &workloadtypes.HeldInstances{}
	return input
}

// observation reads the pass's pods through the plan's observation over
// list, the first reader of a pass, and returns its buckets by Instance.
func (f *podBucketsFixture) observation(tb testing.TB, list *workloadtypes.CachedPodList) map[int32][]*corev1.Pod {
	tb.Helper()
	input := f.passInput(list)
	snapshot := workload.NewObservedSnapshot(f.deps(list), input, f.plan.Component, input.ObservedState.InstanceStatuses)
	byInstance, err := snapshot.CachedPods(f.ctx)
	if err != nil {
		tb.Fatalf("observation: %v", err)
	}
	return byInstance
}

// freshListObservation is the plan's observation over a list no reader of
// the pass has read yet: the list is taken from the pods as listed, and
// the observation is the first to read it.
func (f *podBucketsFixture) freshListObservation(tb testing.TB) {
	tb.Helper()
	list := workloadtypes.NewCachedPodList(f.client)
	if _, err := list.Pods(f.ctx, f.listed); err != nil {
		tb.Fatalf("take the list: %v", err)
	}
	f.observation(tb, list)
}

// createPass is the create pass over the pass's list after the plan's
// observation read it.
func (f *podBucketsFixture) createPass(tb testing.TB) {
	tb.Helper()
	f.createPassOver(tb, f.list)
}

// createPassOver is the create pass over list.
func (f *podBucketsFixture) createPassOver(tb testing.TB, list *workloadtypes.CachedPodList) {
	tb.Helper()
	if _, err := workloadops.Create(f.ctx, f.deps(list), f.passInput(list), f.plan, f.target); err != nil {
		tb.Fatalf("create pass: %v", err)
	}
}

// freshListPass is the two readers in the order a pass runs them over a
// list no reader has read yet: the plan's observation, then the create
// pass.
func (f *podBucketsFixture) freshListPass(tb testing.TB) {
	tb.Helper()
	list := workloadtypes.NewCachedPodList(f.client)
	if _, err := list.Pods(f.ctx, f.listed); err != nil {
		tb.Fatalf("take the list: %v", err)
	}
	f.observation(tb, list)
	f.createPassOver(tb, list)
}

// checkAtRest holds what the readers of a pass at rest see: the
// observation's buckets hold every Instance's pods in list order, the pass
// hands every reader the one list it took, and the create pass over that
// list lists nothing and writes no pod and no row.
func (f *podBucketsFixture) checkAtRest(t *testing.T, shape podBucketShape) {
	t.Helper()
	byInstance := f.observation(t, f.list)
	if len(byInstance) != shape.instances {
		t.Errorf("%s: %d buckets for %d Instances", shape.name, len(byInstance), shape.instances)
	}
	for _, inst := range f.plan.Instances {
		if got := len(byInstance[inst.Index]); got != shape.pods {
			t.Errorf("%s: Instance %d has %d pods in its bucket, want %d", shape.name, inst.Index, got, shape.pods)
		}
	}
	// The list is in name order, not Instance order; each Instance's bucket
	// holds its pods in the order the list has them.
	seen := make(map[int32]int, shape.instances)
	for _, pod := range f.pods {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok {
			t.Fatalf("%s: %s carries no Instance index", shape.name, pod.Name)
		}
		at := seen[idx]
		seen[idx]++
		if bucket := byInstance[idx]; at >= len(bucket) || bucket[at] != pod {
			t.Errorf("%s: Instance %d's bucket does not hold %s at %d, the list's order", shape.name, idx, pod.Name, at)
		}
	}
	again, err := f.list.Pods(f.ctx, f.listed)
	if err != nil {
		t.Fatalf("%s: read the list again: %v", shape.name, err)
	}
	if len(again) != len(f.pods) || &again[0] != &f.pods[0] || f.list.Lists() != 1 {
		t.Errorf("%s: a later reader got a list of its own (%d lists)", shape.name, f.list.Lists())
	}
	listsBefore, podWritesBefore, rowWritesBefore := f.list.Lists(), f.list.PodWrites(), f.rows.writes
	f.createPass(t)
	if f.list.Lists() != listsBefore || f.list.PodWrites() != podWritesBefore || f.rows.writes != rowWritesBefore {
		t.Errorf("%s: the create pass listed %d times, wrote %d pods and %d rows; at rest it lists and writes nothing",
			shape.name, f.list.Lists()-listsBefore, f.list.PodWrites()-podWritesBefore, f.rows.writes-rowWritesBefore)
	}
}

// TestPodBucketsLeaveOutAPodOnAMissingNode: a pod bound to a Node the
// cluster no longer holds is in no bucket of the plan's observation and is
// read as gone, while the pass's list still holds it for the readers that
// take the list as the cache gave it.
func TestPodBucketsLeaveOutAPodOnAMissingNode(t *testing.T) {
	f := newPodBucketsFixture(t, podBucketShape{name: "8x1", instances: 8, pods: 1})
	gone := f.pods[3]
	f.nodes = nodesPresentExcept{gone.Spec.NodeName: {}}
	input := f.passInput(f.list)
	snapshot := workload.NewObservedSnapshot(f.deps(f.list), input, f.plan.Component, input.ObservedState.InstanceStatuses)
	byInstance, err := snapshot.CachedPods(f.ctx)
	if err != nil {
		t.Fatalf("observation: %v", err)
	}
	for idx, bucket := range byInstance {
		for _, pod := range bucket {
			if pod == gone {
				t.Errorf("Instance %d's bucket holds %s, a pod on a missing Node", idx, gone.Name)
			}
		}
	}
	if gonePods := snapshot.GonePods(); len(gonePods) != 1 || gonePods[0] != gone {
		t.Errorf("gone pods = %v, want [%s]", gonePods, gone.Name)
	}
	pods, err := f.list.Pods(f.ctx, f.listed)
	if err != nil {
		t.Fatalf("read the list: %v", err)
	}
	if len(pods) != len(f.pods) || pods[3] != gone {
		t.Errorf("the pass's list lost the pod on the missing Node: %d pods", len(pods))
	}
}

// BenchmarkPodBuckets is the cost of the two readers of a pass's pods
// at rest, per shape: the plan's observation over a list no reader has read
// yet, the create pass over the list the observation read, and the two in
// the order a pass runs them over a list no reader has read yet.
func BenchmarkPodBuckets(b *testing.B) {
	for _, shape := range podBucketShapes() {
		f := newPodBucketsFixture(b, shape)
		b.Run(shape.name+"/observation", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				f.freshListObservation(b)
			}
		})
		b.Run(shape.name+"/create-pass", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				f.createPass(b)
			}
		})
		b.Run(shape.name+"/observation-then-create-pass", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				f.freshListPass(b)
			}
		})
	}
}

// TestPodBucketsStayWithinBudget holds the allocations and the bytes of the
// two readers of a pass's pods at rest to the recorded golden: the plan's
// observation over a list no reader has read yet, which buckets the pods by
// Instance, the create pass over the list the observation read, each
// measured alone, and the two in the order a pass runs them over a list no
// reader has read yet, at 1,000 and 4,000 single-pod Instances, 160 gangs
// of eight and 1,725 gangs of two. Beside the golden: the buckets hold
// every Instance's pods in list order, every reader is handed the one list
// the pass took, and the create pass lists and writes nothing.
func TestPodBucketsStayWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "pod_buckets_allocations.json"), *updatePodBucketsGoldens)
	defer golden.Close()
	for _, shape := range podBucketShapes() {
		f := newPodBucketsFixture(t, shape)
		f.checkAtRest(t, shape)
		golden.Check(shape.name+"/observation/allocations", func() { f.freshListObservation(t) })
		golden.CheckBytes(shape.name+"/observation/bytes", func() { f.freshListObservation(t) })
		golden.Check(shape.name+"/create-pass/allocations", func() { f.createPass(t) })
		golden.CheckBytes(shape.name+"/create-pass/bytes", func() { f.createPass(t) })
		golden.Check(shape.name+"/observation-then-create-pass/allocations", func() { f.freshListPass(t) })
		golden.CheckBytes(shape.name+"/observation-then-create-pass/bytes", func() { f.freshListPass(t) })
	}
}
