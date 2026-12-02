package ops

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	clockutils "k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// fdNow is the pinned "wall clock" every force-delete test runs at.
var fdNow = time.Date(2026, 7, 23, 12, 0, 0, 0, time.UTC)

type fdSteppingClock struct {
	clockutils.RealClock
	next time.Time
	step time.Duration
}

func (c *fdSteppingClock) Now() time.Time {
	now := c.next
	c.next = c.next.Add(c.step)
	return now
}

func fdPolicy() *workload.ForceDeletePolicy {
	return &workload.ForceDeletePolicy{
		OverdueSlack:             2 * time.Minute,
		NodeUnreachableThreshold: 5 * time.Minute,
	}
}

// fdSkipGracePolicy is fdPolicy with SkipGracePeriodOnUnreachableNode set.
func fdSkipGracePolicy() *workload.ForceDeletePolicy {
	policy := fdPolicy()
	policy.SkipGracePeriodOnUnreachableNode = true
	return policy
}

// fdClassify classifies pod at fdNow with c as both the cache and the
// API server, as the escalation reads them once the cache has caught up.
func fdClassify(c client.Reader, pod *corev1.Pod, policy *workload.ForceDeletePolicy) evidence.TerminatingResult {
	return evidence.StuckTerminating(context.Background(), workload.NodeReaders{Cache: c, Live: c}, pod, policy, workload.Lifecycle{}, fdNow)
}

// fdFakeClient builds a fake client with the schemes the force-delete
// tests touch, optionally wrapped in interceptor funcs.
func fdFakeClient(t *testing.T, funcs *interceptor.Funcs, objs ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1: %v", err)
	}
	if err := discoveryv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add discoveryv1: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add appsv1: %v", err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("add v1beta1: %v", err)
	}
	b := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(objs...)
	if funcs != nil {
		b = b.WithInterceptorFuncs(*funcs)
	}
	return b.Build()
}

// recordedDeleteOpts is one Delete RPC as the escalation issued it —
// the options are reconstructed by applying every client.DeleteOption
// to a fresh client.DeleteOptions, which is exactly how the real client
// serializes them, so asserting on grace/uid here asserts what the
// apiserver would have received.
type recordedDeleteOpts struct {
	name  string
	grace *int64
	uid   *k8stypes.UID
}

// fdDeleteRecorder returns interceptor funcs that record every Pod deletion
// RPC's applied options before delegating to the inner client.
func fdDeleteRecorder(rec *[]recordedDeleteOpts) interceptor.Funcs {
	return interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				do := &client.DeleteOptions{}
				for _, o := range opts {
					o.ApplyToDelete(do)
				}
				var uid *k8stypes.UID
				if do.Preconditions != nil {
					uid = do.Preconditions.UID
				}
				*rec = append(*rec, recordedDeleteOpts{name: obj.GetName(), grace: do.GracePeriodSeconds, uid: uid})
			}
			return cl.Delete(ctx, obj, opts...)
		},
	}
}

// fdTerminatingPod fabricates the pod object as the live List would
// present it: Terminating since deletionTS, optionally finalizer-pinned.
func fdTerminatingPod(name, node string, deletionTS time.Time, finalizers ...string) *corev1.Pod {
	dt := metav1.NewTime(deletionTS)
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         "prod",
			UID:               k8stypes.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0001"),
			DeletionTimestamp: &dt,
			Finalizers:        finalizers,
		},
		Spec: corev1.PodSpec{
			NodeName:   node,
			Containers: []corev1.Container{{Name: "main", Image: "test:v1"}},
		},
	}
}

// fdStoredCopy strips the fields the fake client refuses to store
// (DeletionTimestamp without finalizers) so the same pod can be seeded
// as a deletable object while escalate receives the Terminating view.
func fdStoredCopy(pod *corev1.Pod) *corev1.Pod {
	stored := pod.DeepCopy()
	stored.DeletionTimestamp = nil
	stored.Finalizers = nil
	return stored
}

func fdNodeReady(name string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type:               corev1.NodeReady,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(fdNow.Add(-24 * time.Hour)),
		}}},
	}
}

func fdNodeNotReady(name string, since time.Duration) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type:               corev1.NodeReady,
			Status:             corev1.ConditionUnknown,
			LastTransitionTime: metav1.NewTime(fdNow.Add(-since)),
		}}},
	}
}

func fdNodeUnreachable(name string, since time.Duration) *corev1.Node {
	added := metav1.NewTime(fdNow.Add(-since))
	node := fdNodeNotReady(name, since)
	node.Spec.Taints = []corev1.Taint{{
		Key:       corev1.TaintNodeUnreachable,
		Effect:    corev1.TaintEffectNoExecute,
		TimeAdded: &added,
	}}
	return node
}

func fdISVC(name string) *v1beta1.InferenceService {
	return fixture.MinimalInferenceService(name, "prod", 1)
}

func fdInput(isvc *v1beta1.InferenceService, policy *workload.ForceDeletePolicy) workload.ReconcileInput {
	return workload.ReconcileInput{
		OwnerObject: isvc,
		OwnerGVK:    v1beta1.SchemeGroupVersion.WithKind("InferenceService"),
		EventTarget: isvc,
		Key: workload.Key{
			Namespace: isvc.Namespace,
			OwnerName: isvc.Name,
			Component: workload.ComponentEngine,
		},
		ForceDelete: policy,
		Clock:       clocktesting.NewFakeClock(fdNow),
	}
}

// fdDrainEvents empties the fake recorder's channel.
func fdDrainEvents(rec *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func fdCountEvents(events []string, reason workload.EventReason) int {
	n := 0
	for _, e := range events {
		if strings.Contains(e, string(reason)) {
			n++
		}
	}
	return n
}

func fdAuditEntries(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) []audit.Entry {
	t.Helper()
	auditRecord, err := audit.LoadLedgerForOwner(context.Background(), c, isvc)
	if err != nil {
		t.Fatalf("load the audit record: %v", err)
	}
	return auditRecord.Entries
}

// overdueTS is a DeletionTimestamp far enough in the past to be
// overdue under fdPolicy's 2m slack.
var overdueTS = fdNow.Add(-10 * time.Minute)

func TestForceDeleteRequeueTracksExactPolicyBoundaries(t *testing.T) {
	isvc := fdISVC("deadline-requeue")
	policy := fdPolicy()

	t.Run("pod overdue slack", func(t *testing.T) {
		pod := fdTerminatingPod("within-grace", "unread-node", fdNow.Add(-time.Minute))
		nodeGets := 0
		funcs := interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				nodeGets++
			}
			return cl.Get(ctx, key, obj, opts...)
		}}
		c := fdFakeClient(t, &funcs)
		next, err := escalateStuckTerminatingWithDeadline(context.Background(), workload.Deps{Client: c}, fdInput(isvc, policy), pod, 0)
		if err != nil {
			t.Fatal(err)
		}
		want := fdNow.Add(time.Minute + time.Nanosecond)
		if !next.Equal(want) || nodeGets != 0 {
			t.Fatalf("next/node reads = %s/%d, want %s/0", next, nodeGets, want)
		}
	})

	t.Run("node unreachable threshold inside the grace period, grace skipped", func(t *testing.T) {
		pod := fdTerminatingPod("young-unreachable-in-grace", "node-a", fdNow.Add(9*time.Minute))
		c := fdFakeClient(t, nil, fdNodeNotReady("node-a", 2*time.Minute))
		next, err := escalateStuckTerminatingWithDeadline(context.Background(), workload.Deps{Client: c}, fdInput(isvc, fdSkipGracePolicy()), pod, 0)
		if err != nil {
			t.Fatal(err)
		}
		if want := fdNow.Add(3 * time.Minute); !next.Equal(want) {
			t.Fatalf("next = %s, want %s, when the node has been unreachable for the threshold", next, want)
		}
	})

	t.Run("node unreachable threshold", func(t *testing.T) {
		pod := fdTerminatingPod("young-unreachable", "node-a", overdueTS)
		node := fdNodeNotReady("node-a", 2*time.Minute)
		c := fdFakeClient(t, nil, node)
		next, err := escalateStuckTerminatingWithDeadline(context.Background(), workload.Deps{Client: c}, fdInput(isvc, policy), pod, 0)
		if err != nil {
			t.Fatal(err)
		}
		want := fdNow.Add(3 * time.Minute)
		if !next.Equal(want) {
			t.Fatalf("next = %s, want %s", next, want)
		}
	})

	for _, test := range []struct {
		name string
		node *corev1.Node
	}{
		{name: "ready node recheck", node: fdNodeReady("node-a")},
		{name: "node without unreachable evidence recheck", node: &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			recheckPolicy := *policy
			recheckPolicy.NodeUnreachableThreshold = 7*time.Minute + 13*time.Second
			pod := fdTerminatingPod("overdue", "node-a", overdueTS)
			c := fdFakeClient(t, nil, test.node)
			next, err := escalateStuckTerminatingWithDeadline(context.Background(), workload.Deps{Client: c}, fdInput(isvc, &recheckPolicy), pod, 0)
			if err != nil {
				t.Fatal(err)
			}
			want := fdNow.Add(recheckPolicy.NodeUnreachableThreshold)
			if !next.Equal(want) {
				t.Fatalf("next = %s, want %s", next, want)
			}
		})
	}
}

func TestDeleteBatchComparesAbsolutePolicyDeadlinesAcrossLongPass(t *testing.T) {
	owner := deleteBatchOwner()
	status := deleteOwnedStatus(0, fdNow.Add(-time.Minute))
	first := fdTerminatingPod("first-deadline", "unread-node", fdNow.Add(-time.Minute))
	second := fdTerminatingPod("second-deadline", "unread-node", fdNow.Add(-30*time.Second))
	clock := &fdSteppingClock{next: fdNow, step: 40 * time.Second}
	store := newDeleteMutationStore(owner, []workload.InstanceStatus{status})
	input := deleteBatchInput(owner, []workload.InstanceStatus{status})
	input.Clock = clock
	input.ForceDelete = fdPolicy()
	input.ScaleDownRequeueInterval = 0
	input.ApplyInstanceMutationsWithRetryBlock = store.apply
	client := newDeleteFailureBaseClient(t)

	result, err := DeleteBatch(context.Background(), workload.Deps{
		Client: client, Expectations: workload.NewExpectations(),
	}, input, deleteBatchPlan(), nil, map[int32][]*corev1.Pod{0: {first, second}})
	if err != nil {
		t.Fatal(err)
	}
	if !result.InProgress || !result.PolicyDeadlineDue || result.RequeueAfter != 0 {
		t.Fatalf("result = %+v, want earliest absolute deadline already due", result)
	}
}

// Invariant 1: config absent → the predicate never evaluates; zero
// Node reads, pod untouched.
func TestForceDelete_NilPolicy_NoNodeReadsNoAction(t *testing.T) {
	nodeGets := 0
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	funcs.Get = func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.Node); ok {
			nodeGets++
		}
		return cl.Get(ctx, key, obj, opts...)
	}
	pod := fdTerminatingPod("wedge-0", "gone-node", overdueTS)
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod))
	isvc := fdISVC("llama")

	// escalate with nil policy: hard no-op.
	if err := escalateStuckTerminating(context.Background(), workload.Deps{Client: c}, fdInput(isvc, nil), pod, 0); err != nil {
		t.Fatalf("escalate: %v", err)
	}
	// the classifier with nil policy: NotConfigured before any read.
	if res := fdClassify(c, pod, nil); res.Kind != evidence.NotConfigured {
		t.Errorf("evidence kind: got %s want not-configured", res.Kind)
	}
	if nodeGets != 0 {
		t.Errorf("node reads with nil policy: got %d want 0", nodeGets)
	}
	if len(deletes) != 0 {
		t.Errorf("deletes with nil policy: got %d want 0", len(deletes))
	}
}

// Invariant 2: a pod inside its own grace window (long
// terminationGracePeriodSeconds ⇒ late DeletionTimestamp) is untouched
// even when its node is already gone.
func TestForceDelete_WithinOwnGrace_NodeGone_Untouched(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	// A 10-minute-drain pod deleted moments ago: DeletionTimestamp is
	// still ~10m in the future (request time + its own grace period).
	pod := fdTerminatingPod("wedge-0", "gone-node", fdNow.Add(9*time.Minute))
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod)) // node NOT seeded → NotFound if read
	isvc := fdISVC("llama")

	res := fdClassify(c, pod, fdPolicy())
	if res.Kind != evidence.WithinGrace {
		t.Errorf("evidence kind: got %s want within-grace", res.Kind)
	}
	if err := escalateStuckTerminating(context.Background(), workload.Deps{Client: c}, fdInput(isvc, fdPolicy()), pod, 0); err != nil {
		t.Fatalf("escalate: %v", err)
	}
	if len(deletes) != 0 {
		t.Errorf("deletes: got %d want 0", len(deletes))
	}

	// Boundary: exactly at DeletionTimestamp+OverdueSlack is still
	// within grace (predicate requires now strictly after).
	boundary := fdTerminatingPod("wedge-1", "gone-node", fdNow.Add(-fdPolicy().OverdueSlack))
	if res := fdClassify(c, boundary, fdPolicy()); res.Kind != evidence.WithinGrace {
		t.Errorf("boundary evidence kind: got %s want within-grace", res.Kind)
	}
}

// Invariant 2b: with SkipGracePeriodOnUnreachableNode, a pod inside its
// own grace window goes at once when its node has been unreachable for
// the threshold, and the event says how long before its own deletion
// deadline it went. Without the switch the same pod waits, and no Node
// is read for it.
func TestForceDelete_InsideGrace_UnreachableNodeSkipsTheGracePeriod(t *testing.T) {
	pod := fdTerminatingPod("drain-0", "lost-node", fdNow.Add(9*time.Minute))
	for _, tc := range []struct {
		name      string
		policy    *workload.ForceDeletePolicy
		deleted   bool
		nodeReads int
	}{
		{name: "grace skipped", policy: fdSkipGracePolicy(), deleted: true, nodeReads: 2},
		{name: "grace kept", policy: fdPolicy()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var deletes []recordedDeleteOpts
			funcs := fdDeleteRecorder(&deletes)
			nodeReads := 0
			funcs.Get = func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Node); ok {
					nodeReads++
				}
				return cl.Get(ctx, key, obj, opts...)
			}
			c := fdFakeClient(t, &funcs, fdStoredCopy(pod), fdNodeUnreachable("lost-node", tc.policy.NodeUnreachableThreshold))
			rec := record.NewFakeRecorder(16)

			next, err := escalateStuckTerminatingWithDeadline(context.Background(), workload.Deps{Client: c, Recorder: rec}, fdInput(fdISVC("llama"), tc.policy), pod, 0)
			if err != nil {
				t.Fatalf("escalate: %v", err)
			}
			// One Client stands for both the cache and the API server here,
			// so the screening read and the confirming read both land on it.
			if nodeReads != tc.nodeReads {
				t.Errorf("node reads: got %d want %d", nodeReads, tc.nodeReads)
			}
			events := fdDrainEvents(rec)
			if !tc.deleted {
				if want := pod.DeletionTimestamp.Add(tc.policy.OverdueSlack + time.Nanosecond); len(deletes) != 0 || len(events) != 0 || !next.Equal(want) {
					t.Fatalf("deletes=%v events=%v next=%v, want nothing done until %v", deletes, events, next, want)
				}
				return
			}
			if len(deletes) != 1 || deletes[0].grace == nil || *deletes[0].grace != 0 || deletes[0].uid == nil || *deletes[0].uid != pod.UID {
				t.Fatalf("deletes = %+v, want one grace-zero delete under the pod's UID", deletes)
			}
			if len(events) != 1 || !strings.Contains(events[0], "evidence=node-unreachable-taint, 9m0s before the pod's own deletion deadline") {
				t.Errorf("events = %v, want one PodForceDeleted saying how long before its deadline the pod went", events)
			}
			if !next.IsZero() {
				t.Errorf("next: got %v want zero, the pod is gone", next)
			}
		})
	}
}

// Invariant 2c: inside the grace window the cached Node screens the pod
// and the live Node decides. A Client cache that lags behind the API
// server in either direction can delay the force-delete, never cause it,
// and a node the cache shows reporting costs no API call.
func TestForceDelete_InsideGrace_CacheScreensAndTheLiveNodeDecides(t *testing.T) {
	pod := fdTerminatingPod("drain-0", "node-a", fdNow.Add(9*time.Minute))
	threshold := fdSkipGracePolicy().NodeUnreachableThreshold
	for _, tc := range []struct {
		name         string
		cached, live *corev1.Node
		liveReads    int
	}{
		{name: "both copies report Ready", cached: fdNodeReady("node-a"), live: fdNodeReady("node-a")},
		{name: "the cache still shows Ready", cached: fdNodeReady("node-a"), live: fdNodeUnreachable("node-a", threshold)},
		{name: "the cache still shows the node unreachable", cached: fdNodeUnreachable("node-a", threshold), live: fdNodeReady("node-a"), liveReads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var deletes []recordedDeleteOpts
			cacheFuncs := fdDeleteRecorder(&deletes)
			liveReads := 0
			liveFuncs := interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Node); ok {
					liveReads++
				}
				return cl.Get(ctx, key, obj, opts...)
			}}
			deps := workload.Deps{
				Client:    fdFakeClient(t, &cacheFuncs, fdStoredCopy(pod), tc.cached),
				APIReader: fdFakeClient(t, &liveFuncs, fdStoredCopy(pod), tc.live),
			}

			next, err := escalateStuckTerminatingWithDeadline(context.Background(), deps, fdInput(fdISVC("llama"), fdSkipGracePolicy()), pod, 0)
			if err != nil {
				t.Fatalf("escalate: %v", err)
			}
			if len(deletes) != 0 || liveReads != tc.liveReads {
				t.Fatalf("deletes=%v live node reads=%d, want no delete and %d live read(s)", deletes, liveReads, tc.liveReads)
			}
			if want := pod.DeletionTimestamp.Add(fdPolicy().OverdueSlack + time.Nanosecond); !next.Equal(want) {
				t.Errorf("next = %v, want the end of the grace period %v", next, want)
			}
		})
	}
}

// Invariant 2d: the PodForceDeleted event names what the node shows and
// how far the pod was from its own deletion deadline. Past the deadline
// plus the slack, the text is the same with the switch on or off, and
// NodeReady Unknown reads node-not-ready. Before that, only the switch
// lets the pod go, and the text says OME did not wait. There NodeReady
// Unknown reads node-ready-unknown, so an early force-delete never names
// the NotReady that keeps a pod waiting.
func TestForceDelete_EventNamesTheNodeStateAndTheDeadline(t *testing.T) {
	threshold := fdPolicy().NodeUnreachableThreshold
	insideGrace := fdNow.Add(9 * time.Minute)
	insideSlack := fdNow.Add(-time.Minute)
	const (
		waited = "force-deleted stuck-Terminating pod drain-0 on node lost-node (evidence="
		early  = "force-deleted Terminating pod drain-0 on node lost-node without waiting for its deletion deadline plus overdueSlack, because skipGracePeriodOnUnreachableNode is set (evidence="
	)
	for _, tc := range []struct {
		name     string
		policy   *workload.ForceDeletePolicy
		deadline time.Time
		node     *corev1.Node
		suffix   string
	}{
		{"past the deadline plus the slack, grace kept", fdPolicy(), overdueTS, fdNodeNotReady("lost-node", threshold), waited + "node-not-ready, 10m0s past the pod's own deletion deadline)"},
		{"past the deadline plus the slack, grace skipped", fdSkipGracePolicy(), overdueTS, fdNodeNotReady("lost-node", threshold), waited + "node-not-ready, 10m0s past the pod's own deletion deadline)"},
		{"past the deadline inside the slack, grace skipped", fdSkipGracePolicy(), insideSlack, fdNodeNotReady("lost-node", threshold), early + "node-ready-unknown, 1m0s past the pod's own deletion deadline)"},
		{"exactly at the deadline, grace skipped", fdSkipGracePolicy(), fdNow, fdNodeNotReady("lost-node", threshold), early + "node-ready-unknown, 0s past the pod's own deletion deadline)"},
		{"inside the grace period, NodeReady Unknown", fdSkipGracePolicy(), insideGrace, fdNodeNotReady("lost-node", threshold), early + "node-ready-unknown, 9m0s before the pod's own deletion deadline)"},
		{"inside the grace period, unreachable taint", fdSkipGracePolicy(), insideGrace, fdNodeUnreachable("lost-node", threshold), early + "node-unreachable-taint, 9m0s before the pod's own deletion deadline)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := fdTerminatingPod("drain-0", "lost-node", tc.deadline)
			c := fdFakeClient(t, nil, fdStoredCopy(pod), tc.node)
			rec := record.NewFakeRecorder(4)
			if _, err := escalateStuckTerminatingWithDeadline(context.Background(), workload.Deps{Client: c, Recorder: rec}, fdInput(fdISVC("llama"), tc.policy), pod, 0); err != nil {
				t.Fatalf("escalate: %v", err)
			}
			if events := fdDrainEvents(rec); len(events) != 1 || !strings.HasSuffix(events[0], tc.suffix) {
				t.Errorf("events = %v, want one PodForceDeleted ending %q", events, tc.suffix)
			}
		})
	}
}

// Invariant 2e: a Node read that fails inside the grace period keeps the
// pod waiting for its deletion deadline plus the slack, and does not fail
// the pass. OME logs it at verbosity 1 with the pod, the node and the
// error, so an operator can see why the grace period was not skipped.
func TestForceDelete_InsideGrace_FailedNodeReadIsLoggedAndThePodWaits(t *testing.T) {
	var logged strings.Builder
	ctx := logf.IntoContext(context.Background(), funcr.New(func(prefix, args string) {
		logged.WriteString(prefix + " " + args + "\n")
	}, funcr.Options{Verbosity: 1}))
	pod := fdTerminatingPod("drain-0", "lost-node", fdNow.Add(9*time.Minute))
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	funcs.Get = func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.Node); ok {
			return errors.New("cache not synced")
		}
		return cl.Get(ctx, key, obj, opts...)
	}
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod), fdNodeUnreachable("lost-node", 10*time.Minute))

	next, err := escalateStuckTerminatingWithDeadline(ctx, workload.Deps{Client: c, Recorder: record.NewFakeRecorder(4)}, fdInput(fdISVC("llama"), fdSkipGracePolicy()), pod, 0)
	if err != nil {
		t.Fatalf("escalate: %v, want the pod kept waiting and the pass not failed", err)
	}
	if want := pod.DeletionTimestamp.Add(fdPolicy().OverdueSlack + time.Nanosecond); len(deletes) != 0 || !next.Equal(want) {
		t.Fatalf("deletes=%v next=%v, want no delete and the pod waiting until %v", deletes, next, want)
	}
	out := logged.String()
	for _, want := range []string{"could not be read", `"pod"="drain-0"`, `"node"="lost-node"`, `"error"="cache not synced"`} {
		if !strings.Contains(out, want) {
			t.Errorf("log %q lacks %q", out, want)
		}
	}
}

// Invariant 3: overdue on a Ready node is the kubelet-slow case —
// force-deleting risks a double-running container. Untouched.
func TestForceDelete_Overdue_NodeReady_Untouched(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	pod := fdTerminatingPod("wedge-0", "healthy-node", overdueTS)
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod), fdNodeReady("healthy-node"))
	isvc := fdISVC("llama")

	res := fdClassify(c, pod, fdPolicy())
	if res.Kind != evidence.NodeHealthy {
		t.Errorf("evidence kind: got %s want node-healthy", res.Kind)
	}
	if want := fdNow.Add(fdPolicy().NodeUnreachableThreshold); !res.RequeueAt.Equal(want) {
		t.Errorf("requeueAt: got %s want %s", res.RequeueAt, want)
	}
	if err := escalateStuckTerminating(context.Background(), workload.Deps{Client: c}, fdInput(isvc, fdPolicy()), pod, 0); err != nil {
		t.Fatalf("escalate: %v", err)
	}
	if len(deletes) != 0 {
		t.Errorf("deletes: got %d want 0", len(deletes))
	}
}

// Invariant 4: unreachable evidence younger than the threshold is a
// blip, not a death. Untouched — for both the NotReady condition and
// the unreachable taint.
func TestForceDelete_Overdue_EvidenceYoungerThanThreshold_Untouched(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	pod := fdTerminatingPod("wedge-0", "dying-node", overdueTS)
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod), fdNodeNotReady("dying-node", 2*time.Minute))
	isvc := fdISVC("llama")

	res := fdClassify(c, pod, fdPolicy())
	if res.Kind != evidence.NodeNotDeadLongEnough {
		t.Errorf("evidence kind: got %s want node-not-dead-long-enough", res.Kind)
	}
	if err := escalateStuckTerminating(context.Background(), workload.Deps{Client: c}, fdInput(isvc, fdPolicy()), pod, 0); err != nil {
		t.Fatalf("escalate: %v", err)
	}
	if len(deletes) != 0 {
		t.Errorf("deletes: got %d want 0", len(deletes))
	}

	// Young taint (2m < 5m threshold) on a separate client.
	cTaint := fdFakeClient(t, nil, fdNodeUnreachable("dying-node", 2*time.Minute))
	if res := fdClassify(cTaint, pod, fdPolicy()); res.Kind != evidence.NodeNotDeadLongEnough {
		t.Errorf("young-taint evidence kind: got %s want node-not-dead-long-enough", res.Kind)
	}
	// Taint with nil TimeAdded can't prove the threshold elapsed.
	nilAdded := fdNodeUnreachable("dying-node", 10*time.Minute)
	nilAdded.Spec.Taints[0].TimeAdded = nil
	nilAdded.Status.Conditions[0].LastTransitionTime = metav1.NewTime(fdNow.Add(-time.Minute))
	cNil := fdFakeClient(t, nil, nilAdded)
	if res := fdClassify(cNil, pod, fdPolicy()); res.Kind != evidence.NodeNotDeadLongEnough {
		t.Errorf("nil-TimeAdded evidence kind: got %s want node-not-dead-long-enough", res.Kind)
	}
}

// Invariant 5: overdue + unreachable taint older than the threshold →
// force-deleted with BOTH grace 0 and the pod-UID precondition on the
// recorded DeleteOptions.
func TestForceDelete_Overdue_OldUnreachableTaint_DeletedWithOptions(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	pod := fdTerminatingPod("wedge-0", "dead-node", overdueTS)
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod), fdNodeUnreachable("dead-node", 10*time.Minute))
	isvc := fdISVC("llama")

	res := fdClassify(c, pod, fdPolicy())
	if res.Kind != evidence.NodeUnreachableTaint {
		t.Fatalf("evidence kind: got %s want node-unreachable-taint", res.Kind)
	}
	if err := escalateStuckTerminating(context.Background(), workload.Deps{Client: c}, fdInput(isvc, fdPolicy()), pod, 0); err != nil {
		t.Fatalf("escalate: %v", err)
	}
	if len(deletes) != 1 {
		t.Fatalf("deletes: got %d want 1", len(deletes))
	}
	d := deletes[0]
	if d.name != "wedge-0" {
		t.Errorf("deleted pod: got %q", d.name)
	}
	if d.grace == nil || *d.grace != 0 {
		t.Errorf("GracePeriodSeconds: got %v want 0", d.grace)
	}
	if d.uid == nil || *d.uid != pod.UID {
		t.Errorf("Preconditions.UID: got %v want %s", d.uid, pod.UID)
	}
	// Object actually gone.
	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); !apierrors.IsNotFound(err) {
		t.Errorf("expected pod gone, got err=%v", err)
	}
}

// Invariant 5b (recovered-node regression): a node can carry a
// lingering unreachable taint with an old TimeAdded after it recovered
// — kubelet rejoined and posted Ready=True itself while a degraded
// kube-controller-manager never removed the taint. Ready=True must
// veto the taint: not actionable, zero deletes. The identical stale
// taint with Ready=Unknown old stays actionable — the veto must not
// weaken the genuine dead-node case.
func TestForceDelete_StaleTaintOnRecoveredNode_ReadyTrueVetoes(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	pod := fdTerminatingPod("wedge-0", "recovered-node", overdueTS)
	// Unreachable taint 10m old (over the 5m threshold), but the node
	// posts Ready=True with a fresh heartbeat.
	node := fdNodeReady("recovered-node")
	added := metav1.NewTime(fdNow.Add(-10 * time.Minute))
	node.Spec.Taints = []corev1.Taint{{
		Key:       corev1.TaintNodeUnreachable,
		Effect:    corev1.TaintEffectNoExecute,
		TimeAdded: &added,
	}}
	node.Status.Conditions[0].LastHeartbeatTime = metav1.NewTime(fdNow.Add(-10 * time.Second))
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod), node)
	isvc := fdISVC("llama")

	res := fdClassify(c, pod, fdPolicy())
	if res.Kind != evidence.NodeHealthy {
		t.Errorf("evidence kind: got %s want node-healthy (Ready=True must veto the stale taint)", res.Kind)
	}
	if want := fdNow.Add(fdPolicy().NodeUnreachableThreshold); !res.RequeueAt.Equal(want) {
		t.Errorf("requeueAt: got %s want %s", res.RequeueAt, want)
	}
	if err := escalateStuckTerminating(context.Background(), workload.Deps{Client: c}, fdInput(isvc, fdPolicy()), pod, 0); err != nil {
		t.Fatalf("escalate: %v", err)
	}
	if len(deletes) != 0 {
		t.Errorf("deletes: got %d want 0 (pod on a live node)", len(deletes))
	}

	// Companion: same-age taint, Ready=Unknown just as old — the genuine
	// dead node. Still actionable.
	cDead := fdFakeClient(t, nil, fdNodeUnreachable("recovered-node", 10*time.Minute))
	if res := fdClassify(cDead, pod, fdPolicy()); res.Kind != evidence.NodeUnreachableTaint {
		t.Errorf("dead-node evidence kind: got %s want node-unreachable-taint", res.Kind)
	}
}

// Invariant 6: overdue + Node object gone → force-deleted.
func TestForceDelete_Overdue_NodeGone_Deleted(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	pod := fdTerminatingPod("wedge-0", "gone-node", overdueTS)
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod)) // no node object
	isvc := fdISVC("llama")

	res := fdClassify(c, pod, fdPolicy())
	if res.Kind != evidence.NodeGone {
		t.Fatalf("evidence kind: got %s want node-gone", res.Kind)
	}
	if err := escalateStuckTerminating(context.Background(), workload.Deps{Client: c}, fdInput(isvc, fdPolicy()), pod, 0); err != nil {
		t.Fatalf("escalate: %v", err)
	}
	if len(deletes) != 1 {
		t.Fatalf("deletes: got %d want 1", len(deletes))
	}

	// Overdue + NotReady long enough is the third actionable branch.
	pod2 := fdTerminatingPod("wedge-1", "notready-node", overdueTS)
	c2 := fdFakeClient(t, nil, fdNodeNotReady("notready-node", 10*time.Minute))
	if res := fdClassify(c2, pod2, fdPolicy()); res.Kind != evidence.NodeNotReady {
		t.Errorf("evidence kind: got %s want node-not-ready", res.Kind)
	}

	// Unscheduled pod: nothing to prove dead — never actionable.
	pod3 := fdTerminatingPod("wedge-2", "", overdueTS)
	if res := fdClassify(c2, pod3, fdPolicy()); res.Kind != evidence.Unscheduled {
		t.Errorf("evidence kind: got %s want unscheduled", res.Kind)
	}
}

// Invariant 7: a foreign finalizer blocks the delete — one Warning,
// no delete, and no repeat spam on subsequent passes (dedup on pod UID
// via the persisted record row).
func TestForceDelete_ForeignFinalizer_ReportOnceNoSpam(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	pod := fdTerminatingPod("wedge-0", "gone-node", overdueTS, "someone.else/finalizer")
	// Pod not seeded — the report path never touches the pod object.
	c := fdFakeClient(t, &funcs)
	isvc := fdISVC("llama")
	rec := record.NewFakeRecorder(16)
	deps := workload.Deps{Client: c, Recorder: rec}
	input := fdInput(isvc, fdPolicy())

	for pass := 0; pass < 2; pass++ {
		if err := escalateStuckTerminating(context.Background(), deps, input, pod, 0); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
	}
	if len(deletes) != 0 {
		t.Errorf("deletes: got %d want 0", len(deletes))
	}
	events := fdDrainEvents(rec)
	if n := fdCountEvents(events, workload.EventReasonPodDeleteBlockedByFinalizer); n != 1 {
		t.Errorf("finalizer warnings: got %d want 1 (events=%v)", n, events)
	}
	entries := fdAuditEntries(t, c, isvc)
	if len(entries) != 1 {
		t.Fatalf("record entries: got %d want 1", len(entries))
	}
	e := entries[0]
	if e.RequestUUID != string(pod.UID) || e.Reason != audit.ReasonForceDelete ||
		e.Outcome != audit.OutcomeForceDeleteFinalizerReport || e.Phase != audit.PhaseCompleted {
		t.Errorf("dedup marker shape: %+v", e)
	}
}

// Invariant 8: UID-precondition conflict and pod-already-gone are both
// success — the wedge object is gone or a successor exists; no error,
// no event, no audit row.
func TestForceDelete_PreconditionConflictAndNotFound_Success(t *testing.T) {
	isvc := fdISVC("llama")
	pod := fdTerminatingPod("wedge-0", "gone-node", overdueTS)

	// (a) precondition mismatch → 409 Conflict from the apiserver.
	conflictFuncs := interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			return apierrors.NewConflict(corev1.Resource("pods"), obj.GetName(),
				apierrors.NewBadRequest("the UID in the precondition does not match"))
		},
	}
	cConflict := fdFakeClient(t, &conflictFuncs, fdStoredCopy(pod))
	recConflict := record.NewFakeRecorder(16)
	if err := escalateStuckTerminating(context.Background(), workload.Deps{Client: cConflict, Recorder: recConflict}, fdInput(isvc, fdPolicy()), pod, 0); err != nil {
		t.Fatalf("conflict must be success: %v", err)
	}
	if events := fdDrainEvents(recConflict); len(events) != 0 {
		t.Errorf("conflict path events: %v", events)
	}
	if entries := fdAuditEntries(t, cConflict, isvc); len(entries) != 0 {
		t.Errorf("conflict path record entries: %d", len(entries))
	}

	// (b) pod already gone → NotFound.
	cGone := fdFakeClient(t, nil) // pod absent, node absent
	recGone := record.NewFakeRecorder(16)
	if err := escalateStuckTerminating(context.Background(), workload.Deps{Client: cGone, Recorder: recGone}, fdInput(isvc, fdPolicy()), pod, 0); err != nil {
		t.Fatalf("NotFound must be success: %v", err)
	}
	if events := fdDrainEvents(recGone); len(events) != 0 {
		t.Errorf("NotFound path events: %v", events)
	}
	if entries := fdAuditEntries(t, cGone, isvc); len(entries) != 0 {
		t.Errorf("NotFound path record entries: %d", len(entries))
	}
}

// Invariant 9: an action records exactly one event and one terminal
// record entry; the crash-replay pass (pod gone) never double-records.
func TestForceDelete_ActionRecordsOnce_NoDoubleEntryOnReplay(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	pod := fdTerminatingPod("wedge-0", "gone-node", overdueTS)
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod))
	isvc := fdISVC("llama")
	rec := record.NewFakeRecorder(16)
	deps := workload.Deps{Client: c, Recorder: rec}
	input := fdInput(isvc, fdPolicy())

	if err := escalateStuckTerminating(context.Background(), deps, input, pod, 3); err != nil {
		t.Fatalf("escalate: %v", err)
	}
	// Replay: the pod object is gone (delete succeeded), so a repeated
	// evaluation hits NotFound and records nothing new.
	if err := escalateStuckTerminating(context.Background(), deps, input, pod, 3); err != nil {
		t.Fatalf("replay: %v", err)
	}

	events := fdDrainEvents(rec)
	if n := fdCountEvents(events, workload.EventReasonPodForceDeleted); n != 1 {
		t.Errorf("PodForceDeleted events: got %d want 1 (events=%v)", n, events)
	}
	entries := fdAuditEntries(t, c, isvc)
	if len(entries) != 1 {
		t.Fatalf("record entries: got %d want 1: %+v", len(entries), entries)
	}
	e := entries[0]
	if e.RequestUUID != string(pod.UID) {
		t.Errorf("RequestUUID: got %q want pod UID %q", e.RequestUUID, pod.UID)
	}
	if e.Component != string(workload.ComponentEngine) || e.SourceInstance != 3 {
		t.Errorf("Component/SourceInstance: got %q/%d", e.Component, e.SourceInstance)
	}
	if e.Phase != audit.PhaseCompleted || e.Reason != audit.ReasonForceDelete || e.Outcome != audit.OutcomeForceDeleteUnreachable {
		t.Errorf("Phase/Reason/Outcome: got %q/%q/%q", e.Phase, e.Reason, e.Outcome)
	}
	if e.FromNode != "gone-node" {
		t.Errorf("FromNode: got %q", e.FromNode)
	}
	if e.StartedAt == "" || e.CompletedAt == "" {
		t.Errorf("timestamps: StartedAt=%q CompletedAt=%q", e.StartedAt, e.CompletedAt)
	}
}

// The teardown sweep applies the per-pod predicate to a whole slice, so
// it must not widen it: a Terminating pod on a long-dead node goes, a
// Terminating pod on a Ready node stays (the kubelet is merely slow),
// and a pod nobody deleted is never even classified.
func TestForceDeletePods_SweepsOnlyActionableTerminatingPods(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)

	wedged := fdTerminatingPod("wedge-0", "dead-node", overdueTS)
	wedged.UID = k8stypes.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0001")
	slow := fdTerminatingPod("slow-1", "live-node", overdueTS)
	slow.UID = k8stypes.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0002")
	serving := fdTerminatingPod("serving-2", "dead-node", overdueTS)
	serving.UID = k8stypes.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0003")
	serving.DeletionTimestamp = nil

	c := fdFakeClient(t, &funcs,
		fdStoredCopy(wedged), fdStoredCopy(slow), fdStoredCopy(serving),
		fdNodeUnreachable("dead-node", 10*time.Minute), fdNodeReady("live-node"))

	pods := []*corev1.Pod{wedged, slow, serving}
	if err := escalateStuckTerminatingPods(context.Background(), workload.Deps{Client: c}, fdInput(fdISVC("llama"), fdPolicy()), pods, 0); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if len(deletes) != 1 {
		t.Fatalf("deletes: got %d want 1 (%+v)", len(deletes), deletes)
	}
	if deletes[0].name != "wedge-0" {
		t.Errorf("deleted pod: got %q want wedge-0", deletes[0].name)
	}
	if deletes[0].grace == nil || *deletes[0].grace != 0 {
		t.Errorf("GracePeriodSeconds: got %v want 0", deletes[0].grace)
	}
}

// Unconfigured policy disables the sweep entirely — no node is read for
// any pod in the slice, matching the single-pod contract.
func TestForceDeletePods_NilPolicy_NoNodeReadsNoAction(t *testing.T) {
	nodeGets := 0
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	funcs.Get = func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.Node); ok {
			nodeGets++
		}
		return cl.Get(ctx, key, obj, opts...)
	}
	pod := fdTerminatingPod("wedge-0", "gone-node", overdueTS)
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod))

	if err := escalateStuckTerminatingPods(context.Background(), workload.Deps{Client: c}, fdInput(fdISVC("llama"), nil), []*corev1.Pod{pod}, 0); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if nodeGets != 0 {
		t.Errorf("node reads with nil policy: got %d want 0", nodeGets)
	}
	if len(deletes) != 0 {
		t.Errorf("deletes with nil policy: got %d want 0", len(deletes))
	}
}

// A failed Node read is the fail-safe branch: the sweep surfaces the
// error rather than guessing, so the caller can requeue with no pod
// touched on evidence it never obtained.
func TestForceDeletePods_NodeReadError_Propagates(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	funcs.Get = func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.Node); ok {
			return apierrors.NewServiceUnavailable("apiserver down")
		}
		return cl.Get(ctx, key, obj, opts...)
	}
	pod := fdTerminatingPod("wedge-0", "dead-node", overdueTS)
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod), fdNodeUnreachable("dead-node", 10*time.Minute))

	err := escalateStuckTerminatingPods(context.Background(), workload.Deps{Client: c}, fdInput(fdISVC("llama"), fdPolicy()), []*corev1.Pod{pod}, 0)
	if err == nil {
		t.Fatal("expected node-read error to propagate, got nil")
	}
	if !strings.Contains(err.Error(), "wedge-0") {
		t.Errorf("error should name the pod: %v", err)
	}
	if len(deletes) != 0 {
		t.Errorf("deletes on unreadable evidence: got %d want 0", len(deletes))
	}
}

// Every update mode tears pods down and then waits for them to go away,
// so the update pass runs the force-delete sweep over the Instance's pods
// before it dispatches a mode: a source pod left Terminating on a dead
// node is cleared whatever step the roll is parked at, and the wait that
// would never end is unblocked.
func TestUpdateWithPods_ForceDeletesStuckTerminatingSource(t *testing.T) {
	for _, step := range []string{
		workload.UpdateStepSurge,
		workload.UpdateStepSurgeDrain,
		workload.UpdateStepSurgeDrainSettle,
		workload.UpdateStepInPlace,
		workload.UpdateStepDrain,
	} {
		t.Run(step, func(t *testing.T) {
			f := newMidSurgeFixture(t, step, true /* surgeReady */, false /* sourceServing */)
			if err := f.client.Create(context.Background(), fdNodeUnreachable("dead-node", 10*time.Minute)); err != nil {
				t.Fatalf("seed dead node: %v", err)
			}

			// The live view the dispatcher would hand the pass: the source
			// is Terminating past its grace on the dead node. The stored
			// object carries no deletionTimestamp, which is how the fake
			// client represents a pod the apiserver has not yet collected.
			stuck := f.sourcePod.DeepCopy()
			dt := metav1.NewTime(time.Now().Add(-10 * time.Minute))
			stuck.DeletionTimestamp = &dt
			stuck.Spec.NodeName = "dead-node"

			rec := record.NewFakeRecorder(16)
			input := fixture.ReconcileInput(f.isvc, f.client, workload.ComponentEngine)
			input.ForceDelete = fdPolicy()
			plan := fixture.SinglePodPlan(workload.UpdateStrategySurgeThenDrain, nil)

			if _, err := UpdateWithPods(context.Background(), workload.Deps{Client: f.client, Recorder: rec},
				input, plan, plan.Instances[0], f.targetCR, f.targetSpec,
				[]*corev1.Pod{stuck, f.surgePod}); err != nil {
				t.Fatalf("UpdateWithPods: %v", err)
			}

			events := fdDrainEvents(rec)
			if n := fdCountEvents(events, workload.EventReasonPodForceDeleted); n != 1 {
				t.Fatalf("PodForceDeleted events: got %d want 1 (events=%v)", n, events)
			}
			if err := f.client.Get(context.Background(), client.ObjectKeyFromObject(stuck), &corev1.Pod{}); !apierrors.IsNotFound(err) {
				t.Fatalf("the wedged source must be gone after the pass; get returned %v", err)
			}
		})
	}
}

// A dead node is never an input of its own to the drain: it becomes
// actionable only through a pod already Terminating on it, aged from the
// taint's own TimeAdded. The same node under a pod nobody has deleted
// yet buys nothing — that pod is the ordinary drain's business.
func TestDeleteBatch_NodeDeathActsOnlyThroughATerminatingPod(t *testing.T) {
	for _, tc := range []struct {
		name        string
		terminating bool
		wantForced  bool
	}{
		{name: "terminating pod on the dead node", terminating: true, wantForced: true},
		{name: "live pod on the dead node", terminating: false, wantForced: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner := deleteBatchOwner()
			status := deleteOwnedStatus(0, fdNow.Add(-time.Minute))
			pod := fdTerminatingPod("wedge-0", "dead-node", overdueTS)
			if !tc.terminating {
				pod.DeletionTimestamp = nil
			}

			var deletes []recordedDeleteOpts
			funcs := fdDeleteRecorder(&deletes)
			c := fdFakeClient(t, &funcs, fdStoredCopy(pod), fdNodeUnreachable("dead-node", 10*time.Minute))

			input := deleteBatchInput(owner, []workload.InstanceStatus{status})
			input.Clock = clocktesting.NewFakeClock(fdNow)
			input.ForceDelete = fdPolicy()
			input.ApplyInstanceMutationsWithRetryBlock = newDeleteMutationStore(owner, []workload.InstanceStatus{status}).apply

			if _, err := DeleteBatch(context.Background(), workload.Deps{
				Client: c, Expectations: workload.NewExpectations(),
			}, input, deleteBatchPlan(), nil, map[int32][]*corev1.Pod{0: {pod}}); err != nil {
				t.Fatalf("DeleteBatch: %v", err)
			}

			var forced int
			for _, d := range deletes {
				if d.grace != nil && *d.grace == 0 {
					forced++
				}
			}
			if tc.wantForced && forced != 1 {
				t.Fatalf("force-deletes: got %d want 1 (%+v)", forced, deletes)
			}
			if !tc.wantForced {
				if forced != 0 {
					t.Fatalf("force-deletes: got %d want 0 (%+v)", forced, deletes)
				}
				if len(deletes) != 1 {
					t.Fatalf("deletes: got %+v want the ordinary drain's one", deletes)
				}
			}
		})
	}
}

// A drain reads the operator knobs that bound work it is not doing: a
// PodGroup is built by a create, not torn down by a delete; the
// migration caps bound requests the wave makes none of; and the
// RetryBlock prune never reads a Deleting row. The requeue cadence is
// read, but only to pace the next wake-up — the explicit wait this pass
// already holds, a node-death boundary, outranks it. None of them
// changes what the drain decides.
func TestDeleteBatch_OperatorConfigChangesDoNotChangeWhatTheDrainDecides(t *testing.T) {
	// A pod already Terminating on a node whose unreachable evidence is
	// younger than the threshold: the drain is waiting on a boundary it
	// computed, which is the case a cadence change could distort.
	run := func(t *testing.T, change func(*workload.ReconcileInput, *workload.ComponentPlan)) (DeleteBatchResult, []recordedDeleteOpts) {
		t.Helper()
		owner := deleteBatchOwner()
		status := deleteOwnedStatus(0, fdNow.Add(-time.Minute))
		pod := fdTerminatingPod("wedge-0", "node-a", overdueTS)
		var deletes []recordedDeleteOpts
		funcs := fdDeleteRecorder(&deletes)
		c := fdFakeClient(t, &funcs, fdStoredCopy(pod), fdNodeNotReady("node-a", 2*time.Minute))

		input := deleteBatchInput(owner, []workload.InstanceStatus{status})
		input.Clock = clocktesting.NewFakeClock(fdNow)
		input.ForceDelete = fdPolicy()
		input.ScaleDownRequeueInterval = 30 * time.Second
		input.ApplyInstanceMutationsWithRetryBlock = newDeleteMutationStore(owner, []workload.InstanceStatus{status}).apply
		plan := deleteBatchPlan()
		if change != nil {
			change(&input, &plan)
		}

		result, err := DeleteBatch(context.Background(), workload.Deps{
			Client: c, Expectations: workload.NewExpectations(),
		}, input, plan, nil, map[int32][]*corev1.Pod{0: {pod}})
		if err != nil {
			t.Fatalf("DeleteBatch: %v", err)
		}
		return result, deletes
	}

	baseline, baselineDeletes := run(t, nil)
	if len(baselineDeletes) != 0 {
		t.Fatalf("baseline deletes: got %+v want none; the node evidence is still young", baselineDeletes)
	}

	for _, tc := range []struct {
		name   string
		change func(*workload.ReconcileInput, *workload.ComponentPlan)
	}{
		{
			name: "requeue cadence",
			change: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.ScaleDownRequeueInterval = 10 * time.Minute
				in.Requeue = workload.RequeueIntervals{Operation: 9 * time.Minute, Gate: 8 * time.Minute}
			},
		},
		{
			name: "gang schedule clamp",
			change: func(_ *workload.ReconcileInput, plan *workload.ComponentPlan) {
				plan.GangScheduleTimeout = &workload.GangScheduleTimeoutClamp{Min: time.Minute, Max: 10 * time.Minute}
			},
		},
		{
			name: "migration audit caps",
			change: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.MigrationAudit = &workload.MigrationAuditPolicy{MaxInFlight: 1, MaxPerWindow: 2, Window: time.Hour}
			},
		},
		{
			name: "retry block history",
			change: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.ObservedState.RetryBlocks = []workload.RetryBlock{
					{TargetRevision: "llama-engine-stale001", State: workload.RetryBlockHeld},
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, deletes := run(t, tc.change)
			if len(deletes) != 0 {
				t.Errorf("deletes: got %+v want none", deletes)
			}
			if got != baseline {
				t.Errorf("result: got %+v want the baseline %+v", got, baseline)
			}
		})
	}
}

// A gang surge target marker is an index of its own, and the update pass
// sweeps only the pods of the row it dispatches. The marker's own pods
// are therefore outside every sweep the source's pass runs — the clock
// elapsing on one of them force-deletes nothing, whether the marker is
// still building its replacement gang or already retired. Which evidence
// would have applied does not enter into it: the pod is never a
// candidate, so neither node death nor deletion slack reaches it.
func TestUpdateWithPods_MarkerPodsAreOutsideTheSourcesSweep(t *testing.T) {
	f := newMidSurgeFixture(t, workload.UpdateStepSurge, false /* surgeReady */, true /* sourceServing */)
	if err := f.client.Create(context.Background(), fdNodeUnreachable("dead-node", 10*time.Minute)); err != nil {
		t.Fatalf("seed dead node: %v", err)
	}

	// A pod of the replacement gang's own index, wedged Terminating past
	// its grace on the dead node — exactly the evidence that clears a
	// source pod in TestUpdateWithPods_ForceDeletesStuckTerminatingSource.
	markerPod := f.sourcePod.DeepCopy()
	markerPod.ObjectMeta = metav1.ObjectMeta{
		Namespace: f.sourcePod.Namespace,
		Name:      f.sourcePod.Name + "-marker",
		Labels:    map[string]string{},
	}
	for k, v := range f.sourcePod.Labels {
		markerPod.Labels[k] = v
	}
	markerPod.Labels[query.LabelInstanceIdx] = "2"
	markerPod.Spec.NodeName = "dead-node"
	if err := f.client.Create(context.Background(), markerPod); err != nil {
		t.Fatalf("seed marker pod: %v", err)
	}
	dt := metav1.NewTime(time.Now().Add(-10 * time.Minute))
	markerPod.DeletionTimestamp = &dt

	rec := record.NewFakeRecorder(16)
	input := fixture.ReconcileInput(f.isvc, f.client, workload.ComponentEngine)
	input.ForceDelete = fdPolicy()
	plan := fixture.SinglePodPlan(workload.UpdateStrategySurgeThenDrain, nil)

	// The dispatcher hands the pass the pods of the row it dispatches —
	// the source's — so the marker's wedged pod is never a candidate.
	if _, err := UpdateWithPods(context.Background(), workload.Deps{Client: f.client, Recorder: rec},
		input, plan, plan.Instances[0], f.targetCR, f.targetSpec,
		[]*corev1.Pod{f.sourcePod, f.surgePod}); err != nil {
		t.Fatalf("UpdateWithPods: %v", err)
	}

	if n := fdCountEvents(fdDrainEvents(rec), workload.EventReasonPodForceDeleted); n != 0 {
		t.Errorf("PodForceDeleted events: got %d want 0", n)
	}
	if err := f.client.Get(context.Background(), client.ObjectKeyFromObject(markerPod), &corev1.Pod{}); err != nil {
		t.Fatalf("the marker's wedged pod must survive the source's sweep; get returned %v", err)
	}
}

// The Component-wide sweep visits every bucket the pass observed,
// Terminating pods only, in index then name order, and records each pod
// under its own index; a pod on a Ready node and one still inside the
// slack are left in place, and the earliest of their boundaries is what
// the pass wakes on.
func TestSweepStuckTerminatingPods_VisitsEveryBucketInOrderAndWakesOnTheEarliestBoundary(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)

	later := fdTerminatingPod("wedge-b", "dead-node", overdueTS)
	later.UID = k8stypes.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0001")
	first := fdTerminatingPod("wedge-a", "dead-node", overdueTS)
	first.UID = k8stypes.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0002")
	slow := fdTerminatingPod("slow", "live-node", overdueTS)
	slow.UID = k8stypes.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0003")
	fresh := fdTerminatingPod("fresh", "dead-node", fdNow.Add(-time.Minute))
	fresh.UID = k8stypes.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0004")
	live := fdTerminatingPod("live", "dead-node", overdueTS)
	live.UID = k8stypes.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0005")
	live.DeletionTimestamp = nil

	c := fdFakeClient(t, &funcs,
		fdStoredCopy(later), fdStoredCopy(first), fdStoredCopy(slow), fdStoredCopy(fresh), fdStoredCopy(live),
		fdNodeUnreachable("dead-node", 10*time.Minute), fdNodeReady("live-node"))
	rec := record.NewFakeRecorder(16)
	byInstance := map[int32][]*corev1.Pod{
		2: {later, first},
		0: {slow, live},
		1: {fresh},
	}

	at, err := SweepStuckTerminatingPods(context.Background(), workload.Deps{Client: c, Recorder: rec}, fdInput(fdISVC("llama"), fdPolicy()), byInstance)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if len(deletes) != 2 || deletes[0].name != "wedge-a" || deletes[1].name != "wedge-b" {
		t.Fatalf("deletes: got %+v want wedge-a then wedge-b, in name order within the index", deletes)
	}
	for _, d := range deletes {
		if d.grace == nil || *d.grace != 0 || d.uid == nil {
			t.Errorf("delete %s: grace=%v uid=%v, want grace 0 under a UID precondition", d.name, d.grace, d.uid)
		}
	}
	events := fdDrainEvents(rec)
	if fdCountEvents(events, workload.EventReasonPodForceDeleted) != 2 {
		t.Fatalf("events: %v, want two PodForceDeleted", events)
	}
	for _, e := range events {
		if !strings.Contains(e, "instance=2") {
			t.Errorf("event %q must record the pod's own index 2", e)
		}
	}
	// fresh turns actionable one nanosecond past its deadline plus the
	// slack; slow, on a Ready node, is re-read a threshold from now.
	if want := fdNow.Add(-time.Minute).Add(fdPolicy().OverdueSlack).Add(time.Nanosecond); !at.Equal(want) {
		t.Fatalf("boundary: got %v want %v", at, want)
	}
}

// Without a policy the sweep is not there: no node is read for any pod
// and nothing is deleted, whatever the buckets hold.
func TestSweepStuckTerminatingPods_NilPolicyReadsNothing(t *testing.T) {
	nodeGets := 0
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	funcs.Get = func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.Node); ok {
			nodeGets++
		}
		return cl.Get(ctx, key, obj, opts...)
	}
	pod := fdTerminatingPod("wedge-0", "gone-node", overdueTS)
	c := fdFakeClient(t, &funcs, fdStoredCopy(pod))

	at, err := SweepStuckTerminatingPods(context.Background(), workload.Deps{Client: c}, fdInput(fdISVC("llama"), nil), map[int32][]*corev1.Pod{0: {pod}})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if nodeGets != 0 || len(deletes) != 0 || !at.IsZero() {
		t.Fatalf("nil policy: nodeGets=%d deletes=%d boundary=%v, want none", nodeGets, len(deletes), at)
	}
}

// One pod whose node cannot be read neither stops the sweep nor hides
// the failure: the other pods are still judged and the error names it.
func TestSweepStuckTerminatingPods_OneUnreadableNodeDoesNotShieldTheRest(t *testing.T) {
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	funcs.Get = func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.Node); ok && key.Name == "broken-node" {
			return apierrors.NewServiceUnavailable("apiserver down")
		}
		return cl.Get(ctx, key, obj, opts...)
	}
	unreadable := fdTerminatingPod("unreadable", "broken-node", overdueTS)
	unreadable.UID = k8stypes.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0001")
	wedged := fdTerminatingPod("wedged", "dead-node", overdueTS)
	wedged.UID = k8stypes.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0002")
	c := fdFakeClient(t, &funcs, fdStoredCopy(unreadable), fdStoredCopy(wedged), fdNodeUnreachable("dead-node", 10*time.Minute))

	_, err := SweepStuckTerminatingPods(context.Background(), workload.Deps{Client: c}, fdInput(fdISVC("llama"), fdPolicy()),
		map[int32][]*corev1.Pod{0: {unreadable}, 1: {wedged}})
	if err == nil || !strings.Contains(err.Error(), "unreadable") {
		t.Fatalf("error must name the pod whose node could not be read, got %v", err)
	}
	if len(deletes) != 1 || deletes[0].name != "wedged" {
		t.Fatalf("deletes: got %+v want wedged alone", deletes)
	}
}

// The audit record is written after the force-delete lands, so an
// apiserver refusal of the record ConfigMap create - the name taken by a
// concurrent writer, a quota, a terminating namespace - costs the audit
// row and nothing else: the pod is gone and its Warning fired, the
// refusal returns as the escalation's error, and the next evaluation
// finds no pod to act on, so the row is never recorded and nothing is
// deleted twice.
func TestForceDelete_RecordCreateRefused_PodGoneAndRowLost(t *testing.T) {
	auditRecord := corev1.Resource("configmaps")
	terminating := apierrors.NewForbidden(auditRecord, "audit", errors.New("unable to create new content in namespace because it is being terminated"))
	terminating.ErrStatus.Details.Causes = append(terminating.ErrStatus.Details.Causes, metav1.StatusCause{
		Type: corev1.NamespaceTerminatingCause, Message: "namespace is being terminated", Field: "metadata.namespace",
	})
	for name, refusal := range map[string]error{
		"already exists":        apierrors.NewAlreadyExists(auditRecord, "audit"),
		"quota denied":          apierrors.NewForbidden(auditRecord, "audit", errors.New("exceeded quota: object-counts, requested: configmaps=1, used: configmaps=10, limited: configmaps=10")),
		"namespace terminating": terminating,
	} {
		t.Run(name, func(t *testing.T) {
			var deletes []recordedDeleteOpts
			funcs := fdDeleteRecorder(&deletes)
			funcs.Create = func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok {
					return refusal
				}
				return cl.Create(ctx, obj, opts...)
			}
			pod := fdTerminatingPod("wedge-0", "gone-node", overdueTS)
			c := fdFakeClient(t, &funcs, fdStoredCopy(pod))
			isvc := fdISVC("llama")
			rec := record.NewFakeRecorder(16)
			deps := workload.Deps{Client: c, Recorder: rec}
			input := fdInput(isvc, fdPolicy())

			if err := escalateStuckTerminating(context.Background(), deps, input, pod, 3); err == nil {
				t.Fatalf("escalate: nil error, want the refused record write returned")
			}
			if len(deletes) != 1 || deletes[0].grace == nil || *deletes[0].grace != 0 || deletes[0].uid == nil {
				t.Fatalf("deletes = %+v, want one grace-zero UID-preconditioned delete ahead of the record write", deletes)
			}
			// A later evaluation of the same observation meets NotFound on
			// the name, which the escalation reads as success.
			if err := escalateStuckTerminating(context.Background(), deps, input, pod, 3); err != nil {
				t.Fatalf("second evaluation: %v, want nothing to act on once the pod is gone", err)
			}
			if n := fdCountEvents(fdDrainEvents(rec), workload.EventReasonPodForceDeleted); n != 1 {
				t.Errorf("PodForceDeleted events: got %d want 1", n)
			}
			if entries := fdAuditEntries(t, c, isvc); len(entries) != 0 {
				t.Errorf("record entries = %+v, want none: the refused row is not written again", entries)
			}
		})
	}
}

// fdNeverRanPod fabricates a pod the scheduler bound to node that its
// kubelet has run nothing of: Pending with no container status, as a
// kubelet that stopped before the first start leaves it.
func fdNeverRanPod(name, node, uid string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "prod", UID: k8stypes.UID(uid)},
		Spec:       corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
}

// A repair's rebuilt pod that never ran a container is removed once the
// node under it has read unreachable or NotReady for the policy's
// threshold: grace zero under the pod's UID, an event that says the pod
// never ran and what the node reads, and an audit row. A pod whose node is
// inside the threshold waits until the node comes of age, a pod on a node
// that posts Ready waits, a pod whose Node object is missing is not this
// rule's (it has no age to measure), and a pod that ran a container keeps
// its name whatever its node reads.
func TestForceDeleteNeverRanPods_RemovesOnlyPodsThatNeverRanOnALostNode(t *testing.T) {
	threshold := fdPolicy().NodeUnreachableThreshold
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)

	notReady := fdNeverRanPod("rebuilt-0", "lost-node", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0001")
	young := fdNeverRanPod("rebuilt-1", "young-node", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0002")
	gone := fdNeverRanPod("rebuilt-2", "gone-node", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0003")
	ran := fdNeverRanPod("rebuilt-3", "lost-node", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0004")
	ran.Status.Phase = corev1.PodRunning
	ran.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
	live := fdNeverRanPod("rebuilt-4", "live-node", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0005")

	isvc := fdISVC("llama")
	c := fdFakeClient(t, &funcs, notReady, young, gone, ran, live,
		fdNodeNotReady("lost-node", threshold), fdNodeNotReady("young-node", threshold/2), fdNodeReady("live-node"))
	rec := record.NewFakeRecorder(8)

	removed, nextAt, err := forceDeleteNeverRanPodsOnNodeDeath(context.Background(), workload.Deps{Client: c, Recorder: rec},
		fdInput(isvc, fdPolicy()), 0, []*corev1.Pod{notReady, young, gone, ran, live})
	if err != nil {
		t.Fatalf("remove: %v", err)
	}
	if !removed {
		t.Fatalf("removed = false, want true")
	}
	if want := fdNow.Add(threshold / 2); !nextAt.Equal(want) {
		t.Errorf("nextAt = %v, want %v, when the young node comes of age", nextAt, want)
	}
	var names []string
	for _, d := range deletes {
		names = append(names, d.name)
		if d.grace == nil || *d.grace != 0 || d.uid == nil {
			t.Errorf("delete of %s: grace %v uid %v, want grace 0 under the pod's UID", d.name, d.grace, d.uid)
		}
	}
	if strings.Join(names, ",") != "rebuilt-0" {
		t.Fatalf("deleted %v, want rebuilt-0 alone (NotReady past the threshold)", names)
	}
	want := "force-deleted pod rebuilt-0, which never ran a container, because node lost-node has read NotReady for at least 5m0s (reading=node-not-ready); the repair rebuilds it on another node"
	if events := fdDrainEvents(rec); len(events) != 1 || !strings.Contains(events[0], want) {
		t.Errorf("events = %q, want one PodForceDeleted containing %q", events, want)
	}
	if entries := fdAuditEntries(t, c, isvc); len(entries) != 1 {
		t.Errorf("audit rows = %d, want 1", len(entries))
	}
}

// Without a force-delete policy no Node is read and no pod is touched: a
// pod that never ran waits for its kubelet like any other.
func TestForceDeleteNeverRanPods_NilPolicyReadsNothing(t *testing.T) {
	nodeGets := 0
	var deletes []recordedDeleteOpts
	funcs := fdDeleteRecorder(&deletes)
	funcs.Get = func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.Node); ok {
			nodeGets++
		}
		return cl.Get(ctx, key, obj, opts...)
	}
	pod := fdNeverRanPod("rebuilt-0", "gone-node", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0001")
	c := fdFakeClient(t, &funcs, pod)
	removed, nextAt, err := forceDeleteNeverRanPodsOnNodeDeath(context.Background(), workload.Deps{Client: c}, fdInput(fdISVC("llama"), nil), 0, []*corev1.Pod{pod})
	if err != nil || removed || !nextAt.IsZero() {
		t.Fatalf("removed=%v nextAt=%v err=%v, want nothing removed, no requeue and no error", removed, nextAt, err)
	}
	if nodeGets != 0 || len(deletes) != 0 {
		t.Errorf("node reads %d, deletes %d, want 0 and 0", nodeGets, len(deletes))
	}
}

// A repair visits a rebuilt pod that has not started on every pass, so
// the node under it is read from the informer cache and the live reader
// is asked only once the cache shows the threshold passed. A node the
// cache shows Ready, or NotReady for less than the threshold, costs no
// live read and the pod stays, with the next pass asked for when the
// cache's reading can change; a node the cache shows NotReady for the
// threshold costs one live read, and the live copy decides: it agrees
// and the pod goes, with its event and audit row, or it reports Ready
// and the pod stays.
func TestForceDeleteNeverRanPods_CacheScreensAndTheLiveNodeDecides(t *testing.T) {
	threshold := fdPolicy().NodeUnreachableThreshold
	for _, tc := range []struct {
		name         string
		cached, live *corev1.Node
		liveReads    int
		removed      bool
		nextAt       time.Time
	}{
		{name: "the cache shows the node Ready", cached: fdNodeReady("node-a"), live: fdNodeNotReady("node-a", threshold), nextAt: fdNow.Add(threshold)},
		{name: "the cache shows the node NotReady inside the threshold", cached: fdNodeNotReady("node-a", threshold/2), live: fdNodeNotReady("node-a", threshold), nextAt: fdNow.Add(threshold / 2)},
		{name: "the cache shows the threshold passed and the live node agrees", cached: fdNodeNotReady("node-a", threshold), live: fdNodeNotReady("node-a", threshold), liveReads: 1, removed: true},
		{name: "the cache shows the threshold passed and the live node reports Ready", cached: fdNodeNotReady("node-a", threshold), live: fdNodeReady("node-a"), liveReads: 1, nextAt: fdNow.Add(threshold)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := fdNeverRanPod("rebuilt-0", "node-a", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeee0001")
			var deletes []recordedDeleteOpts
			cacheFuncs := fdDeleteRecorder(&deletes)
			liveReads := 0
			liveFuncs := interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Node); ok {
					liveReads++
				}
				return cl.Get(ctx, key, obj, opts...)
			}}
			isvc := fdISVC("llama")
			rec := record.NewFakeRecorder(4)
			deps := workload.Deps{
				Client:    fdFakeClient(t, &cacheFuncs, pod, tc.cached),
				APIReader: fdFakeClient(t, &liveFuncs, tc.live),
				Recorder:  rec,
			}

			removed, nextAt, err := forceDeleteNeverRanPodsOnNodeDeath(context.Background(), deps, fdInput(isvc, fdPolicy()), 0, []*corev1.Pod{pod})
			if err != nil {
				t.Fatalf("remove: %v", err)
			}
			if liveReads != tc.liveReads {
				t.Errorf("live node reads = %d, want %d", liveReads, tc.liveReads)
			}
			if removed != tc.removed || (len(deletes) == 1) != tc.removed {
				t.Errorf("removed = %v with deletes %v, want removed %v", removed, deletes, tc.removed)
			}
			if !nextAt.Equal(tc.nextAt) {
				t.Errorf("nextAt = %v, want %v", nextAt, tc.nextAt)
			}
			wantEvents, wantRows := 0, 0
			if tc.removed {
				wantEvents, wantRows = 1, 1
			}
			if events := fdDrainEvents(rec); len(events) != wantEvents {
				t.Errorf("events = %q, want %d", events, wantEvents)
			}
			if rows := fdAuditEntries(t, deps.Client, isvc); len(rows) != wantRows {
				t.Errorf("audit rows = %d, want %d", len(rows), wantRows)
			}
		})
	}
}
