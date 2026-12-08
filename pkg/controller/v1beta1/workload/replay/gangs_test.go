package replay

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// The gang.podGroup family writes only the group states the engine
// classifies. A scenario naming anything else has to fail with the list,
// or an author reads a silently inert event as a passing assertion.

func TestApplyPodGroupNeedsTheInstanceItsGroupBelongsTo(t *testing.T) {
	detail, err := applyPodGroup(context.Background(), nil, TimelineEvent{Variant: "Deleted"})
	require.Empty(t, detail)
	require.EqualError(t, err, "replay: gang.podGroup needs the Instance index its group belongs to")
}

func TestApplyPodGroupRefusesAnUnwrittenState(t *testing.T) {
	ctx := context.Background()
	scenario, err := Parse([]byte(minimalScenario), Vocabulary{})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	d, err := newDriver(ctx, scenario, Options{})
	if err != nil {
		t.Fatalf("newDriver: %v", err)
	}
	idx := int32(0)
	seeded := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Namespace: d.opts.Namespace, Name: d.podGroupName(idx)},
		Spec:       schedulingv1alpha1.PodGroupSpec{MinMember: 3},
	}
	if err := d.cli.Create(ctx, seeded); err != nil {
		t.Fatalf("announce the group: %v", err)
	}
	before := readPodGroup(t, d, d.opts.Namespace, seeded.Name)
	calls, restore := recordPodGroupCalls(d, "")
	ev := TimelineEvent{Variant: "Scheduled"}
	ev.Args.Instance = &idx
	detail, err := applyPodGroup(ctx, d, ev)
	restore()
	require.Empty(t, detail)
	require.Error(t, err)
	require.True(t, strings.HasPrefix(err.Error(), "replay: gang.podGroup[Scheduled]: the driver writes only the group states the engine classifies "+
		"(Terminating, Deleted, OwnershipConflict, PhaseFailed); a placement "), "got %v", err)
	require.True(t, strings.HasSuffix(err.Error(), " reaches the Instance on its member pods"), "got %v", err)
	// Recorded walks can surface this diagnostic verbatim. Its checksum covers every byte.
	require.Equal(t, "553331eb52545e337510a55c7aedf8189856902708399080cb79f23d8e093f26",
		fmt.Sprintf("%x", sha256.Sum256([]byte(err.Error()))), "full refusal: %s", err)
	require.Equal(t, podGroupGetOnly, *calls, "a refused state writes nothing")
	require.Equal(t, before, readPodGroup(t, d, d.opts.Namespace, seeded.Name))
}

func TestPodGroupNameMatchesTheEngineComposition(t *testing.T) {
	ctx := context.Background()
	scenario, err := Parse([]byte(minimalScenario), Vocabulary{})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	d, err := newDriver(ctx, scenario, Options{})
	if err != nil {
		t.Fatalf("newDriver: %v", err)
	}
	name := d.podGroupName(2)
	if !strings.HasPrefix(name, d.opts.OwnerName) || !strings.HasSuffix(name, "-2") {
		t.Fatalf("group name must compose owner and index: got %q for owner %q", name, d.opts.OwnerName)
	}
}

var (
	podGroupCallRefusal     = errors.New("refused")
	podGroupGetOnly         = []string{"get quiet=false"}
	podGroupGetUpdate       = []string{"get quiet=false", "update quiet=true"}
	podGroupGetDelete       = []string{"get quiet=false", "delete quiet=true"}
	podGroupGetUpdateDelete = []string{"get quiet=false", "update quiet=true", "delete quiet=true"}
)

func readPodGroup(test *testing.T, replay *driver, namespace, name string) *schedulingv1alpha1.PodGroup {
	test.Helper()
	group := &schedulingv1alpha1.PodGroup{}
	require.NoError(test, replay.cli.Get(test.Context(), client.ObjectKey{Namespace: namespace, Name: name}, group))
	return group
}

// recordPodGroupCalls notes each client call and whether recording was
// quiet during it. A named call fails instead of reaching the store.
func recordPodGroupCalls(replay *driver, failOn string) (*[]string, func()) {
	backend, calls := replay.cli, &[]string{}
	record := func(verb string) error {
		*calls = append(*calls, fmt.Sprintf("%s quiet=%t", verb, replay.quiet))
		if verb == failOn {
			return fmt.Errorf("%s %w", verb, podGroupCallRefusal)
		}
		return nil
	}
	replay.cli = interceptor.NewClient(backend.(client.WithWatch), interceptor.Funcs{
		Get: func(requestContext context.Context, next client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
			if failure := record("get"); failure != nil {
				return failure
			}
			return next.Get(requestContext, key, object, options...)
		},
		Update: func(requestContext context.Context, next client.WithWatch, object client.Object, options ...client.UpdateOption) error {
			if failure := record("update"); failure != nil {
				return failure
			}
			return next.Update(requestContext, object, options...)
		},
		Delete: func(requestContext context.Context, next client.WithWatch, object client.Object, options ...client.DeleteOption) error {
			if failure := record("delete"); failure != nil {
				return failure
			}
			return next.Delete(requestContext, object, options...)
		},
	})
	return calls, func() { replay.cli = backend }
}

// seedPodGroupEvent stores the group of Instance 2, plus the group of
// Instance 0 and a group of the same name in another namespace.
func seedPodGroupEvent(test *testing.T, change func(*schedulingv1alpha1.PodGroup)) (*driver, string, *schedulingv1alpha1.PodGroup) {
	test.Helper()
	replay := mustDriver(test, minimalScenario)
	name := replay.podGroupName(2)
	group := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Namespace: replay.opts.Namespace, Name: name, Labels: map[string]string{"example.com/keep": "yes"},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "ome.io/v1beta1", Kind: "InferenceReplica", Name: "owner", UID: "owner-uid", Controller: ptr.To(true)}}},
		Spec:   schedulingv1alpha1.PodGroupSpec{MinMember: 3},
		Status: schedulingv1alpha1.PodGroupStatus{Phase: schedulingv1alpha1.PodGroupRunning, OccupiedBy: "owner-uid", Running: 2, Succeeded: 1},
	}
	if change != nil {
		change(group)
	}
	require.NoError(test, replay.cli.Create(test.Context(), group))
	for _, key := range []client.ObjectKey{{Namespace: replay.opts.Namespace, Name: replay.podGroupName(0)}, {Namespace: "other-ns", Name: name}} {
		other := &schedulingv1alpha1.PodGroup{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}, Spec: schedulingv1alpha1.PodGroupSpec{MinMember: 9}}
		require.NoError(test, replay.cli.Create(test.Context(), other))
	}
	return replay, name, readPodGroup(test, replay, replay.opts.Namespace, name)
}

func requireOtherPodGroupsUnchanged(test *testing.T, replay *driver, name string) {
	test.Helper()
	for _, key := range []client.ObjectKey{{Namespace: replay.opts.Namespace, Name: replay.podGroupName(0)}, {Namespace: "other-ns", Name: name}} {
		other := readPodGroup(test, replay, key.Namespace, key.Name)
		require.Equal(test, int32(9), other.Spec.MinMember, key)
		require.Empty(test, other.Finalizers, key)
		require.Empty(test, other.OwnerReferences, key)
		require.Nil(test, other.DeletionTimestamp, key)
		require.Empty(test, other.Status.Phase, key)
	}
}

// requirePodGroupEquals compares the whole stored group, apart from the
// resource version, managed fields and deletion time the store owns.
func requirePodGroupEquals(test *testing.T, before, got, want *schedulingv1alpha1.PodGroup) {
	test.Helper()
	got.ResourceVersion, got.ManagedFields, got.DeletionTimestamp = before.ResourceVersion, before.ManagedFields, before.DeletionTimestamp
	require.Equal(test, want, got)
}

func TestApplyPodGroupWritesEachState(test *testing.T) {
	terminating := func(test *testing.T, replay *driver, name string, before *schedulingv1alpha1.PodGroup) {
		got := readPodGroup(test, replay, replay.opts.Namespace, name)
		require.NotNil(test, got.DeletionTimestamp)
		want := before.DeepCopy()
		want.Finalizers = []string{"example.com/keep", podGroupFinalizer}
		requirePodGroupEquals(test, before, got, want)
	}
	deleted := func(test *testing.T, replay *driver, name string, _ *schedulingv1alpha1.PodGroup) {
		failure := replay.cli.Get(test.Context(), client.ObjectKey{Namespace: replay.opts.Namespace, Name: name}, &schedulingv1alpha1.PodGroup{})
		require.True(test, apierrors.IsNotFound(failure), "got %v", failure)
	}
	conflict := func(test *testing.T, replay *driver, name string, before *schedulingv1alpha1.PodGroup) {
		want := before.DeepCopy()
		want.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "StatefulSet", Name: "other-owner", UID: "other-owner-uid", Controller: ptr.To(true)}}
		requirePodGroupEquals(test, before, readPodGroup(test, replay, replay.opts.Namespace, name), want)
	}
	failed := func(test *testing.T, replay *driver, name string, before *schedulingv1alpha1.PodGroup) {
		want := before.DeepCopy()
		want.Status.Phase, want.Status.Failed = schedulingv1alpha1.PodGroupFailed, 3
		requirePodGroupEquals(test, before, readPodGroup(test, replay, replay.opts.Namespace, name), want)
	}
	timeout := func(seconds int32) func(*schedulingv1alpha1.PodGroup) {
		return func(group *schedulingv1alpha1.PodGroup) { group.Spec.ScheduleTimeoutSeconds = ptr.To(seconds) }
	}
	for _, testCase := range []struct {
		name, variant, detail string
		calls                 []string
		change                func(*schedulingv1alpha1.PodGroup)
		check                 func(*testing.T, *driver, string, *schedulingv1alpha1.PodGroup)
	}{
		{"terminating keeps the group behind a finalizer", "Terminating", " state=Terminating", podGroupGetUpdateDelete,
			func(group *schedulingv1alpha1.PodGroup) {
				group.Finalizers = []string{"example.com/keep"}
				group.Spec.ScheduleTimeoutSeconds = ptr.To(int32(90))
			}, terminating},
		{"deleted removes the group", "Deleted", " state=Deleted", podGroupGetDelete, timeout(90), deleted},
		{"ownership conflict gives the group to another owner", "OwnershipConflict", " state=OwnershipConflict", podGroupGetUpdate, timeout(90), conflict},
		{"failed phase counts every member and names the timeout", "PhaseFailed", " scheduleTimeout=1m30s state=PhaseFailed", podGroupGetUpdate, timeout(90), failed},
		{"failed phase without a timeout names none", "PhaseFailed", " state=PhaseFailed", podGroupGetUpdate, nil, failed},
		{"failed phase names a zero timeout", "PhaseFailed", " scheduleTimeout=0s state=PhaseFailed", podGroupGetUpdate, timeout(0), failed},
	} {
		test.Run(testCase.name, func(test *testing.T) {
			replay, name, before := seedPodGroupEvent(test, testCase.change)
			calls, restore := recordPodGroupCalls(replay, "")
			index := int32(2)
			detail, failure := applyPodGroup(test.Context(), replay, TimelineEvent{Variant: testCase.variant, Args: EventArgs{Instance: &index}})
			restore()
			require.NoError(test, failure)
			require.Equal(test, "podGroup="+name+testCase.detail, detail)
			require.Equal(test, testCase.calls, *calls)
			require.False(test, replay.quiet)
			testCase.check(test, replay, name, before)
			requireOtherPodGroupsUnchanged(test, replay, name)
		})
	}
}

func TestApplyPodGroupNamesTheWriteThatFailed(test *testing.T) {
	for _, testCase := range []struct {
		variant, failOn, verb string
		calls                 []string
		finalizerWritten      bool
	}{
		{"Deleted", "get", "get", podGroupGetOnly, false},
		{"Scheduled", "get", "get", podGroupGetOnly, false},
		{"Terminating", "update", "terminate", podGroupGetUpdate, false},
		{"Terminating", "delete", "terminate", podGroupGetUpdateDelete, true},
		{"Deleted", "delete", "delete", podGroupGetDelete, false},
		{"OwnershipConflict", "update", "reassign", podGroupGetUpdate, false},
		{"PhaseFailed", "update", "fail", podGroupGetUpdate, false},
	} {
		test.Run(testCase.variant+" "+testCase.failOn, func(test *testing.T) {
			replay, name, before := seedPodGroupEvent(test, func(group *schedulingv1alpha1.PodGroup) {
				group.Spec.ScheduleTimeoutSeconds = ptr.To(int32(90))
			})
			calls, restore := recordPodGroupCalls(replay, testCase.failOn)
			index := int32(2)
			detail, failure := applyPodGroup(test.Context(), replay, TimelineEvent{Variant: testCase.variant, Args: EventArgs{Instance: &index}})
			restore()
			require.Empty(test, detail)
			require.EqualError(test, failure, fmt.Sprintf("replay: %s podgroup %s: %s refused", testCase.verb, name, testCase.failOn))
			require.ErrorIs(test, failure, podGroupCallRefusal)
			require.Equal(test, testCase.calls, *calls)
			require.False(test, replay.quiet)
			want := before.DeepCopy()
			if testCase.finalizerWritten {
				want.Finalizers = []string{podGroupFinalizer}
			}
			got := readPodGroup(test, replay, replay.opts.Namespace, name)
			require.Nil(test, got.DeletionTimestamp)
			requirePodGroupEquals(test, before, got, want)
			requireOtherPodGroupsUnchanged(test, replay, name)
		})
	}
}

func TestApplyPodGroupReadsTheGroupBeforeCheckingTheState(test *testing.T) {
	for _, variant := range []string{"Deleted", "Scheduled"} {
		test.Run(variant, func(test *testing.T) {
			replay, name, before := seedPodGroupEvent(test, nil)
			require.NoError(test, replay.cli.Delete(test.Context(), before))
			calls, restore := recordPodGroupCalls(replay, "")
			index := int32(2)
			detail, failure := applyPodGroup(test.Context(), replay, TimelineEvent{Variant: variant, Args: EventArgs{Instance: &index}})
			restore()
			require.Empty(test, detail)
			require.ErrorContains(test, failure, "replay: get podgroup "+name+": ")
			require.ErrorContains(test, failure, "not found")
			require.True(test, apierrors.IsNotFound(failure), "got %v", failure)
			require.Equal(test, podGroupGetOnly, *calls)
			requireOtherPodGroupsUnchanged(test, replay, name)
		})
	}
}

func TestApplyPodGroupReportsEachFailedMemberOnce(test *testing.T) {
	replay, name, _ := seedPodGroupEvent(test, func(group *schedulingv1alpha1.PodGroup) {
		group.Spec.MinMember = 8
	})
	event := TimelineEvent{Variant: "PhaseFailed", Args: EventArgs{Instance: ptr.To(int32(2))}}
	for range 2 {
		_, failure := applyPodGroup(test.Context(), replay, event)
		require.NoError(test, failure)
		group := readPodGroup(test, replay, replay.opts.Namespace, name)
		require.Equal(test, int32(8), group.Status.Failed)
	}
}

// retiringMarkerGroup walks a gang surge into a cleanup marker and then stages
// one gang.podGroup event on the retired group, named by the %s verb.
const retiringMarkerGroup = `
scenario: retiring-marker-group
arrows: [T-empty-gang-surge-target, T-gangtarget-cleanup-superseded, T-gangcleanup-done]
initial:
  spec:
    replicas: 1
    workers: 1
    topologyKey: topology.example.com/fabric-domain
    gangScheduling: true
    schedulerName: gang-scheduler
    strategy: SurgeThenDrain
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
timeline:
  - tick: 1
  - tick: 2
    events:
      - pod.ready[source]: {pod: {index: 0, runner: leader}}
      - pod.ready[source]: {pod: {index: 0, runner: worker}}
      - endpoint.rotationIn[source]: {pod: {index: 0, runner: leader}}
  - tick: 3
    events:
      - spec.revision: {image: registry.example.com/runtime:v2}
  - tick: 4
  - tick: 5
    events:
      - spec.revision: {image: registry.example.com/runtime:v3}
  - tick: 6
    events:
      - gang.podGroup[%s]: {instance: 1}
  - tick: 7
  - tick: 8
    events:
      - pod.deleted[target]: {pod: {index: 1, runner: leader}}
      - pod.deleted[target]: {pod: {index: 1, runner: worker}}
`

// A gang-surge cleanup marker finalizes its own PodGroup, so the pass neither
// re-creates the group once it is gone nor judges the marker on a foreign
// controller: the index is in the adapter's terminal-owned set.
func TestReconcileGangsSkipsARetiringMarkersGroup(t *testing.T) {
	opts := DefaultOptions()
	group := query.PodGroupName(opts.OwnerName, opts.Component, 1)
	for _, tc := range []struct {
		variant string
		absent  string
	}{
		{variant: "Deleted", absent: "podgroup create name=" + group},
		{variant: "OwnershipConflict", absent: "PodGroupOwnershipConflict"},
	} {
		t.Run(tc.variant, func(t *testing.T) {
			scenario, err := Parse([]byte(fmt.Sprintf(retiringMarkerGroup, tc.variant)), Vocabulary{})
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			trace, err := Run(context.Background(), scenario, opts)
			if err != nil {
				t.Fatalf("run: %v\ntrace:\n%s", err, trace)
			}
			staged := "apply gang.podGroup[" + tc.variant + "] podGroup=" + group
			at := strings.Index(trace, staged)
			if at < 0 {
				t.Fatalf("the group event was not staged:\n%s", trace)
			}
			before, after := trace[:at], trace[at:]
			if !strings.Contains(before, "step=GangSurgeTargetCleanup") {
				t.Fatalf("the marker must be a cleanup claim before the group event lands:\n%s", before)
			}
			if strings.Contains(after, tc.absent) {
				t.Fatalf("a retiring marker's group must not produce %q:\n%s", tc.absent, after)
			}
			if !strings.Contains(after, "row=1 remove") {
				t.Fatalf("the retirement must still remove the marker:\n%s", after)
			}
		})
	}
}

func TestEmptyGangPodsUseTheRequestedTopology(t *testing.T) {
	const row = "topology.example.com/row"
	t.Run("with PodGroups", func(t *testing.T) { requireEmptyGangTopology(t, true, row) })
	t.Run("without PodGroups", func(t *testing.T) { requireEmptyGangTopology(t, false, row) })
	t.Run("cleared with PodGroups", func(t *testing.T) { requireEmptyGangTopology(t, true, "") })
	t.Run("cleared without PodGroups", func(t *testing.T) { requireEmptyGangTopology(t, false, "") })
}

func requireEmptyGangTopology(t *testing.T, groupsAvailable bool, key string) {
	t.Helper()
	d := mustDriver(t, gangWithWindows)
	ctx := t.Context()
	stable, err := d.ensureRevision(ctx, d.spec.Image)
	require.NoError(t, err)
	d.currentRevision = stable.Name
	d.spec.CanaryPartition = ptr.To(int32(1))
	d.spec.GangScheduling = groupsAvailable
	d.spec.TopologyKey = key

	for tick := 1; tick <= 2; tick++ {
		require.NoError(t, d.runTick(ctx, Tick{Tick: tick}))
		if groupsAvailable {
			group := &schedulingv1alpha1.PodGroup{}
			require.NoError(t, d.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podGroupName(0)}, group))
			require.Equal(t, key, group.Annotations[query.AnnotationTopologyKey], "tick %d", tick)
		}
		require.Equal(t, key, d.plan.TopologyKeyForInstance(0), "tick %d", tick)
		requireGangMembersOnKey(t, readProtocolObjects(t, d).pods.Items, query.RevisionOf(stable).Hash(), key)
	}
}

func requireGangMembersOnKey(t *testing.T, pods []corev1.Pod, hash, key string) {
	t.Helper()
	require.Len(t, pods, 3)
	workers := 0
	for _, pod := range pods {
		require.Equal(t, hash, pod.Labels[query.LabelRevisionHash])
		if pod.Labels[query.LabelRunner] != RunnerWorker {
			require.Equal(t, RunnerLeader, pod.Labels[query.LabelRunner])
			continue
		}
		workers++
		var terms []corev1.PodAffinityTerm
		if affinity := pod.Spec.Affinity; affinity != nil && affinity.PodAffinity != nil {
			terms = affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution
		}
		if key == "" {
			require.Empty(t, terms, pod.Name)
			continue
		}
		require.Len(t, terms, 1, pod.Name)
		require.Equal(t, key, terms[0].TopologyKey, pod.Name)
	}
	require.Equal(t, 2, workers)
}
