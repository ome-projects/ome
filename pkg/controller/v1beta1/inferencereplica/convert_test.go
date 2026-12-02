package inferencereplica

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/obsmetrics"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/render"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// buildRemoveInstance must Forget the SAME expectations bucket the
// workload ops populate: Key.OwnerName is ir.NamePrefix() (the parent
// InferenceService name for a projected replica). Keyed on the IR name,
// a projected replica's Forget deletes nothing, so a reused index
// inherits stale counters until the TTL.
func TestBuildRemoveInstance_ForgetsParentKeyedExpectations(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "default", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
	}
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(ir).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		Build()

	exp := workloadtypes.NewExpectations()
	key := buildKey(ir)
	exp.ExpectCreates(key.Namespace, key.OwnerName, key.Component, 0, 1)
	g.Expect(exp.Satisfied(key.Namespace, key.OwnerName, key.Component, 0)).To(gomega.BeFalse(),
		"an in-flight create must block the bucket before removal")

	removed, err := buildRemoveInstance(testStatusWriter(c), c, ir, exp)(context.Background(), 0)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(removed).To(gomega.BeTrue())

	g.Expect(exp.Satisfied(key.Namespace, key.OwnerName, key.Component, 0)).To(gomega.BeTrue(),
		"Forget must clear the bucket ExpectCreates populated (OwnerName = parent ISVC name)")
}

func newFailingStatusClient(t *testing.T, objs ...client.Object) (client.Client, *int) {
	t.Helper()
	writes := new(int)
	funcs := interceptor.Funcs{
		SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
			*writes++
			return fmt.Errorf("injected status write failure")
		},
	}
	return fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(objs...).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(funcs).
		Build(), writes
}

func newStatusOwnerGoneOnUpdateClient(t *testing.T, objs ...client.Object) (client.Client, *int) {
	t.Helper()
	writes := new(int)
	funcs := interceptor.Funcs{
		SubResourceUpdate: func(_ context.Context, _ client.Client, _ string, obj client.Object, _ ...client.SubResourceUpdateOption) error {
			*writes++
			return apierrors.NewNotFound(
				schema.GroupResource{Group: "ome.io", Resource: "inferencereplicas"},
				obj.GetName())
		},
	}
	return fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(objs...).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(funcs).
		Build(), writes
}

func newWireNormalizingStatusClient(t *testing.T, objs ...client.Object) (client.Client, *int) {
	t.Helper()
	writes := new(int)
	funcs := interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			*writes++
			wire := &v1beta1.InferenceReplica{}
			encoded, err := json.Marshal(obj)
			if err != nil {
				return fmt.Errorf("encode status update: %w", err)
			}
			if err := json.Unmarshal(encoded, wire); err != nil {
				return fmt.Errorf("decode status update: %w", err)
			}
			if err := c.SubResource(sub).Update(ctx, wire, opts...); err != nil {
				return err
			}
			persisted, ok := obj.(*v1beta1.InferenceReplica)
			if !ok {
				return fmt.Errorf("unexpected status object %T", obj)
			}
			wire.DeepCopyInto(persisted)
			return nil
		},
	}
	return fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(objs...).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(funcs).
		Build(), writes
}

func newCommitThenErrorStatusClient(t *testing.T, objs ...client.Object) (client.Client, *int) {
	t.Helper()
	writes := new(int)
	funcs := interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			*writes++
			wire := &v1beta1.InferenceReplica{}
			encoded, err := json.Marshal(obj)
			if err != nil {
				return err
			}
			if err := json.Unmarshal(encoded, wire); err != nil {
				return err
			}
			if err := c.SubResource(sub).Update(ctx, wire, opts...); err != nil {
				return err
			}
			return fmt.Errorf("injected response loss")
		},
	}
	return fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(objs...).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(funcs).
		Build(), writes
}

type driftingInstanceReader struct {
	client.Reader
	reads int
	index int32
}

func (r *driftingInstanceReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.Reader.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	r.reads++
	if r.reads < 2 {
		return nil
	}
	ir, ok := obj.(*v1beta1.InferenceReplica)
	if !ok {
		return fmt.Errorf("unexpected object %T", obj)
	}
	for i := range ir.Status.InstanceStatuses {
		if ir.Status.InstanceStatuses[i].Index == r.index {
			ir.Status.InstanceStatuses[i].Operation = &v1beta1.InstanceOperation{
				ID: "replacement-owner", Type: v1beta1.InstanceOperationUpdate,
			}
		}
	}
	return nil
}

type indexedPodCreateFailureClient struct {
	client.Client
	failIndex int32
	err       error
	attempted []int32
}

func (c *indexedPodCreateFailureClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if pod, ok := obj.(*corev1.Pod); ok {
		idx, err := strconv.ParseInt(pod.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			return err
		}
		c.attempted = append(c.attempted, int32(idx))
		if int32(idx) == c.failIndex {
			return c.err
		}
	}
	return c.Client.Create(ctx, obj, opts...)
}

// failedStamp is a canonical batchable mutation: flip the slot Failed.
func failedStamp(idx int32) workloadtypes.InstanceMutation {
	return workloadtypes.InstanceMutation{Index: idx, Mutate: func(s *workloadtypes.InstanceStatus) bool {
		if s.Phase == workloadtypes.InstancePhaseFailed {
			return false
		}
		s.Phase = workloadtypes.InstancePhaseFailed
		return true
	}}
}

func creatingStamp(idx int32, now metav1.Time) workloadtypes.InstanceMutation {
	return workloadtypes.InstanceMutation{Index: idx, Mutate: func(s *workloadtypes.InstanceStatus) bool {
		s.Incarnation = 1
		s.Phase = workloadtypes.InstancePhaseCreating
		s.Operation = &workloadtypes.InstanceOperation{
			ID:             fmt.Sprintf("create-%d-%d", idx, now.Unix()),
			Type:           workloadtypes.InstanceOperationCreate,
			Step:           "CreatePods",
			StartedAt:      now,
			LastProgressAt: now,
			Deadline:       metav1.NewTime(now.Add(30 * time.Minute)),
		}
		return true
	}}
}

func clearPodDerivedStatusForTest(status *v1beta1.OMENativeInstanceStatus) {
	status.ReadyPodCount = 0
	status.ScheduledPodCount = 0
	status.NodesOccupied = nil
}

// buildApplyInstanceMutations adapter contract: the batched sibling of
// buildMutateInstance — one fresh Get, every mutation applied, ONE
// Status().Update, retry-on-conflict as a whole, zero writes when no
// mutation reports a change, an owner-gone signal for guarded effects, and
// committed slots mirrored onto the caller's in-memory IR.

// TestBuildApplyInstanceMutations_OneWriteForBatch pins the headline
// contract: a batch touching several Instances lands in exactly ONE
// Status().Update, every mutation is persisted, and the committed slots
// are mirrored back onto the in-memory IR.
func TestBuildApplyInstanceMutations_OneWriteForBatch(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceRestarting, Incarnation: 2, Admitted: true},
		{Index: 1, Phase: v1beta1.OMENativeInstanceRestarting, Incarnation: 2, Admitted: true},
	}
	c, writes := newCountingStatusClient(t, 0, ir)

	apply := buildApplyInstanceMutations(testStatusWriter(c), ir)
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{
		failedStamp(0), failedStamp(1),
	})).To(gomega.Succeed())

	g.Expect(*writes).To(gomega.Equal(1),
		"a multi-instance batch must land in exactly ONE Status().Update")

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(2))
	for i, s := range got.Status.InstanceStatuses {
		g.Expect(s.Phase).To(gomega.Equal(v1beta1.OMENativeInstanceFailed), "instance %d", i)
		g.Expect(s.Incarnation).To(gomega.Equal(int64(2)), "instance %d untouched fields survive", i)
		g.Expect(s.Admitted).To(gomega.BeTrue(), "instance %d admission state survives", i)
	}
	g.Expect(ir.Status.InstanceStatuses).To(gomega.Equal(got.Status.InstanceStatuses),
		"committed slots must be mirrored onto the in-memory IR")
}

func TestBuildApplyInstanceMutations_PreservesEveryRetainedField(t *testing.T) {
	g := gomega.NewWithT(t)
	original := fullyPopulatedInstanceStatus(7)
	ir := baselineIR("llama-engine", "prod", 8)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{original}
	c, writes := newCountingStatusClient(t, 0, ir)
	before := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, before)).To(gomega.Succeed())

	apply := buildApplyInstanceMutations(testStatusWriter(c), ir)
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{failedStamp(7)})).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(1))

	want := *before.Status.InstanceStatuses[0].DeepCopy()
	want.Phase = v1beta1.OMENativeInstanceFailed
	clearPodDerivedStatusForTest(&want)
	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.Equal([]v1beta1.OMENativeInstanceStatus{want}),
		"the adapter must preserve retained counters, lifecycle state, conditions, ordinals, failure diagnostics, and every operation field")
	g.Expect(ir.Status.InstanceStatuses).To(gomega.Equal(got.Status.InstanceStatuses),
		"the in-memory mirror must contain the same complete committed status")
}

func TestBuildApplyInstanceMutations_DuplicateIndexMutationsCompose(t *testing.T) {
	g := gomega.NewWithT(t)
	original := fullyPopulatedInstanceStatus(3)
	ir := baselineIR("llama-engine", "prod", 4)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{original}
	c, writes := newCountingStatusClient(t, 0, ir)
	secondObservedFirst := false

	apply := buildApplyInstanceMutations(testStatusWriter(c), ir)
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{
		{Index: 3, Mutate: func(s *workloadtypes.InstanceStatus) bool {
			s.PodCount += 2
			s.Operation.RetryCount++
			return true
		}},
		{Index: 3, Mutate: func(s *workloadtypes.InstanceStatus) bool {
			secondObservedFirst = s.PodCount == original.PodCount+2 &&
				s.Operation != nil && s.Operation.RetryCount == original.Operation.RetryCount+1
			s.ReadyPodCount = s.PodCount
			s.Phase = workloadtypes.InstancePhaseReady
			return true
		}},
	})).To(gomega.Succeed())

	g.Expect(secondObservedFirst).To(gomega.BeTrue(), "duplicate-index callbacks must compose in batch order")
	g.Expect(*writes).To(gomega.Equal(1))
	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(1), "duplicate mutations must not append duplicate slots")
	status := got.Status.InstanceStatuses[0]
	g.Expect(status.PodCount).To(gomega.Equal(original.PodCount + 2))
	g.Expect(status.ReadyPodCount).To(gomega.BeZero())
	g.Expect(status.ScheduledPodCount).To(gomega.BeZero())
	g.Expect(status.NodesOccupied).To(gomega.BeNil())
	g.Expect(status.Phase).To(gomega.Equal(v1beta1.OMENativeInstanceReady))
	g.Expect(status.Operation.RetryCount).To(gomega.Equal(original.Operation.RetryCount + 1))
	g.Expect(ir.Status.InstanceStatuses).To(gomega.Equal(got.Status.InstanceStatuses))
}

// TestBuildApplyInstanceMutations_TwoThousandEntriesOneWrite guards the
// adapter's high-scale contract: appending a full 2,000-slot
// scale-up wave still performs one status update, not one full-IR rewrite per
// Instance. It also exercises the indexed slot lookup used by large batches.
func TestBuildApplyInstanceMutations_TwoThousandEntriesOneWrite(t *testing.T) {
	const replicas int32 = 2000

	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", replicas)
	c, writes := newCountingStatusClient(t, 0, ir)
	now := metav1.NewTime(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))

	mutations := make([]workloadtypes.InstanceMutation, 0, replicas)
	for idx := int32(0); idx < replicas; idx++ {
		mutations = append(mutations, creatingStamp(idx, now))
	}

	apply := buildApplyInstanceMutations(testStatusWriter(c), ir)
	g.Expect(apply(context.Background(), mutations)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(1),
		"2,000 mutations must coalesce into one Status().Update")

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(int(replicas)))
	expectedDeadline := now.Add(30 * time.Minute)
	for idx, status := range got.Status.InstanceStatuses {
		op := status.Operation
		if status.Index != int32(idx) || status.Incarnation != 1 || status.Phase != v1beta1.OMENativeInstanceCreating ||
			op == nil || op.ID != fmt.Sprintf("create-%d-%d", idx, now.Unix()) ||
			op.Type != v1beta1.InstanceOperationCreate || op.Step != "CreatePods" ||
			!op.StartedAt.Time.Equal(now.Time) || !op.LastProgressAt.Time.Equal(now.Time) ||
			!op.Deadline.Time.Equal(expectedDeadline) {
			t.Fatalf("status[%d] is not a complete production-shaped Creating stamp: %+v", idx, status)
		}
	}
	g.Expect(ir.Status.InstanceStatuses).To(gomega.HaveLen(int(replicas)),
		"all committed slots must be mirrored onto the in-memory IR")
	for idx, status := range ir.Status.InstanceStatuses {
		if status.Index != int32(idx) || status.Phase != v1beta1.OMENativeInstanceCreating || status.Operation == nil {
			t.Fatalf("mirrored status[%d] = {index:%d phase:%q}, want {index:%d phase:%q}",
				idx, status.Index, status.Phase, idx, v1beta1.OMENativeInstanceCreating)
		}
	}
}

// TestBuildApplyInstanceMutations_ConflictRetriesWholeBatch pins the
// conflict contract: a conflicted batch retries AS A WHOLE — the second
// attempt re-reads and re-applies every mutation, and the final state
// carries all of them.
func TestBuildApplyInstanceMutations_ConflictRetriesWholeBatch(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceRestarting},
		{Index: 1, Phase: v1beta1.OMENativeInstanceRestarting},
	}
	c, writes := newCountingStatusClient(t, 1, ir)
	callbackCalls := map[int32]int{}
	trackedFailedStamp := func(idx int32) workloadtypes.InstanceMutation {
		return workloadtypes.InstanceMutation{Index: idx, Mutate: func(s *workloadtypes.InstanceStatus) bool {
			callbackCalls[idx]++
			s.Phase = workloadtypes.InstancePhaseFailed
			return true
		}}
	}

	apply := buildApplyInstanceMutations(testStatusWriter(c), ir)
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{
		trackedFailedStamp(0), trackedFailedStamp(1),
	})).To(gomega.Succeed())

	g.Expect(*writes).To(gomega.Equal(2),
		"first write conflicts, the whole batch retries once")
	g.Expect(callbackCalls).To(gomega.Equal(map[int32]int{0: 2, 1: 2}),
		"every mutation callback must be reapplied on the fresh object after a conflict")

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	for i, s := range got.Status.InstanceStatuses {
		g.Expect(s.Phase).To(gomega.Equal(v1beta1.OMENativeInstanceFailed),
			"instance %d must carry its mutation after the batch retry", i)
	}
}

func TestBuildApplyInstanceMutations_OnCommitReportsSuccessfulConflictAttemptOnce(t *testing.T) {
	g := gomega.NewWithT(t)
	initial := fullyPopulatedInstanceStatus(0)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{initial}
	c, writes := newCountingStatusClient(t, 1, ir)
	storedBefore := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), storedBefore)).To(gomega.Succeed())
	wantPrevious := v1beta1convert.InstanceStatusToWorkload(instanceStatusAt(t, storedBefore, 0))
	commitCalls := 0
	var previous, current *workloadtypes.InstanceStatus
	mutationCalls := 0
	apply := buildApplyInstanceMutations(testStatusWriter(c), ir)

	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{{
		Index: 0,
		Mutate: func(status *workloadtypes.InstanceStatus) bool {
			mutationCalls++
			status.Phase = workloadtypes.InstancePhaseFailed
			status.Operation = nil
			return true
		},
		OnCommit: func(before, after *workloadtypes.InstanceStatus) {
			commitCalls++
			previous = before
			current = after
		},
	}})).To(gomega.Succeed())

	g.Expect(*writes).To(gomega.Equal(2))
	g.Expect(mutationCalls).To(gomega.Equal(2), "the mutation is replayed after conflict")
	g.Expect(commitCalls).To(gomega.Equal(1), "only the durable retry attempt is reported")
	g.Expect(previous).NotTo(gomega.BeNil())
	g.Expect(*previous).To(gomega.Equal(wantPrevious))
	g.Expect(current).NotTo(gomega.BeNil())
	g.Expect(current.Phase).To(gomega.Equal(workloadtypes.InstancePhaseFailed))
	g.Expect(current.Operation).To(gomega.BeNil())
}

func TestBuildApplyInstanceMutations_OnCommitUsesPersistedRepresentation(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	c, writes := newWireNormalizingStatusClient(t, ir)
	now := metav1.NewTime(time.Date(2026, time.August, 14, 12, 0, 0, 123456789, time.UTC))
	var committed *workloadtypes.InstanceStatus
	mutation := creatingStamp(0, now)
	mutation.OnCommit = func(_, current *workloadtypes.InstanceStatus) {
		committed = current
	}

	apply := buildApplyInstanceMutations(testStatusWriter(c), ir)
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{mutation})).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(1))
	g.Expect(committed).NotTo(gomega.BeNil())

	stored := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), stored)).To(gomega.Succeed())
	wantCommitted := v1beta1convert.InstanceStatusToWorkload(instanceStatusAt(t, stored, 0))
	g.Expect(*committed).To(gomega.Equal(wantCommitted),
		"OnCommit must expose the API-persisted value used by an exact rollback precondition")
	g.Expect(committed.Operation.StartedAt.Nanosecond()).To(gomega.Equal(0),
		"metav1.Time API serialization must be represented in the committed callback")
	g.Expect(ir.Status.InstanceStatuses).To(gomega.Equal(stored.Status.InstanceStatuses),
		"the in-memory mirror must use the API-persisted representation")

	wantRollbackValue := *committed
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{{
		Index:  0,
		Remove: true,
		Precondition: func(status *workloadtypes.InstanceStatus) bool {
			return reflect.DeepEqual(*status, wantRollbackValue)
		},
	}})).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(2))
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), stored)).To(gomega.Succeed())
	g.Expect(stored.Status.InstanceStatuses).To(gomega.BeEmpty(),
		"the exact rollback guard must survive an API timestamp round trip")
}

func TestBuildApplyInstanceMutations_ImmediateRollbackUsesAuthoritativeReader(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	live, writes := newCountingStatusClient(t, 0, ir)
	stale, _ := newCountingStatusClient(t, 0, ir.DeepCopy())
	writer := &staleReadingClient{Client: live, reader: stale}
	now := metav1.NewTime(time.Date(2026, time.August, 14, 12, 0, 0, 0, time.UTC))
	var committed *workloadtypes.InstanceStatus
	mutation := creatingStamp(0, now)
	mutation.OnCommit = func(_, current *workloadtypes.InstanceStatus) {
		committed = current
	}

	apply := instanceOnlyMutationAdapter(
		buildApplyInstanceMutationsWithRetryBlockFromReader(testStatusWriter(writer), live, ir, nil),
	)
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{mutation})).To(gomega.Succeed())
	g.Expect(committed).NotTo(gomega.BeNil())
	wantRollbackValue := *committed
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{{
		Index:  0,
		Remove: true,
		Precondition: func(status *workloadtypes.InstanceStatus) bool {
			return reflect.DeepEqual(*status, wantRollbackValue)
		},
	}})).To(gomega.Succeed())

	g.Expect(*writes).To(gomega.Equal(2),
		"an immediate rollback must read the status written earlier in the reconcile")
	stored := &v1beta1.InferenceReplica{}
	g.Expect(live.Get(context.Background(), client.ObjectKeyFromObject(ir), stored)).To(gomega.Succeed())
	g.Expect(stored.Status.InstanceStatuses).To(gomega.BeEmpty())
}

func TestCreate_MidBatchFailureRollsBackAPINormalizedStatus(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 3)
	c, writes := newWireNormalizingStatusClient(t, ir)
	clk := clocktesting.NewFakeClock(time.Date(2026, time.August, 14, 12, 0, 0, 123456789, time.UTC))
	r := &Reconciler{
		Client:               c,
		APIReader:            c,
		Clock:                clk,
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
	}
	input := r.buildReconcileInput(context.Background(), ir, ir.Spec.Runners, nil, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	podBatchSize := int32(3)
	input.ScaleUpPodBatchSize = &podBatchSize
	plan, err := workload.BuildPlan(input.Key.Component, input.DesiredSpec, input.ObservedState)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	createErr := errors.New("pod create unavailable")
	podClient := &indexedPodCreateFailureClient{Client: c, failIndex: 1, err: createErr}
	_, err = workloadops.Create(context.Background(), workloadtypes.Deps{
		Client:       podClient,
		APIReader:    c,
		Expectations: r.Expectations,
		Clock:        clk,
	}, input, plan, specTargetRevision(ir))
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring(createErr.Error())))
	g.Expect(podClient.attempted).To(gomega.Equal([]int32{0, 1}))
	g.Expect(*writes).To(gomega.Equal(2),
		"the status wave and conditional rollback must each use one write")

	stored := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), stored)).To(gomega.Succeed())
	indices := make([]int32, 0, len(stored.Status.InstanceStatuses))
	for _, status := range stored.Status.InstanceStatuses {
		indices = append(indices, status.Index)
	}
	g.Expect(indices).To(gomega.ConsistOf(int32(0), int32(1)),
		"the unattempted instance must not retain a speculative Creating status")
}

func TestBuildApplyInstanceMutations_MixedChangesWriteOnceWithoutPhantomSlots(t *testing.T) {
	g := gomega.NewWithT(t)
	unchanged := fullyPopulatedInstanceStatus(0)
	unchanged.Phase = v1beta1.OMENativeInstanceFailed
	changed := fullyPopulatedInstanceStatus(1)
	ir := baselineIR("llama-engine", "prod", 3)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{unchanged, changed}
	c, writes := newCountingStatusClient(t, 0, ir)
	before := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, before)).To(gomega.Succeed())
	ir.Status.InstanceStatuses = before.Status.DeepCopy().InstanceStatuses

	apply := buildApplyInstanceMutations(testStatusWriter(c), ir)
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{
		failedStamp(0), // existing no-op
		failedStamp(1), // existing change
		// A declined mutation on a missing index must not append a slot.
		{Index: 7, Mutate: func(*workloadtypes.InstanceStatus) bool { return false }},
		// A changed mutation on a missing index must append exactly one slot.
		{Index: 2, Mutate: func(s *workloadtypes.InstanceStatus) bool {
			s.Incarnation = 1
			s.Phase = workloadtypes.InstancePhaseCreating
			return true
		}},
	})).To(gomega.Succeed())

	g.Expect(*writes).To(gomega.Equal(1), "a mixed batch with changes must still use one write")
	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(3))
	wantUnchanged := instanceStatusAt(t, before, 0)
	clearPodDerivedStatusForTest(&wantUnchanged)
	g.Expect(instanceStatusAt(t, got, 0)).To(gomega.Equal(wantUnchanged),
		"an existing no-op slot keeps every retained field")
	wantChanged := instanceStatusAt(t, before, 1)
	wantChanged.Phase = v1beta1.OMENativeInstanceFailed
	clearPodDerivedStatusForTest(&wantChanged)
	g.Expect(instanceStatusAt(t, got, 1)).To(gomega.Equal(wantChanged))
	g.Expect(instanceStatusAt(t, got, 2)).To(gomega.Equal(v1beta1.OMENativeInstanceStatus{
		Index:       2,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceCreating,
	}))
	for _, status := range got.Status.InstanceStatuses {
		g.Expect(status.Index).NotTo(gomega.Equal(int32(7)), "a declined missing-slot mutation must not append a phantom")
	}
	mirrored := ir.DeepCopy()
	irstatus.ClearPodDerivedObservations(mirrored.Status.InstanceStatuses)
	g.Expect(mirrored.Status.InstanceStatuses).To(gomega.Equal(got.Status.InstanceStatuses),
		"the in-memory mirror may retain transient observations but must match every persisted field")
}

// TestBuildApplyInstanceMutations_NoChangeZeroWrites pins the no-op
// property: a batch whose mutations all report no change performs ZERO
// writes, and a probed-but-unchanged missing index is not appended as a
// phantom slot.
func TestBuildApplyInstanceMutations_NoChangeZeroWrites(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceFailed},
	}
	c, writes := newCountingStatusClient(t, 0, ir)

	apply := buildApplyInstanceMutations(testStatusWriter(c), ir)
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{
		failedStamp(0), // already Failed — reports no change
		{Index: 7, Mutate: func(s *workloadtypes.InstanceStatus) bool {
			// Missing-slot probe that declines: guard sentinel shape.
			return s.Phase != ""
		}},
	})).To(gomega.Succeed())

	g.Expect(*writes).To(gomega.Equal(0),
		"an all-no-op batch must perform ZERO status writes")

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(1),
		"a declined missing-index mutation must not append a phantom slot")
}

func TestBuildApplyInstanceMutations_NotFoundAbortsStaleReconcile(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	c, writes := newCountingStatusClient(t, 0) // IR never stored

	apply := buildApplyInstanceMutations(testStatusWriter(c), ir)
	err := apply(context.Background(), []workloadtypes.InstanceMutation{
		failedStamp(0),
	})
	g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())
	g.Expect(*writes).To(gomega.Equal(0))
}

func TestBuildReconcileInput_AtomicInstanceAndRetryBlockMutationOneWrite(t *testing.T) {
	g := gomega.NewWithT(t)
	targetRevision := "rev-target"
	now := metav1.NewTime(time.Date(2026, time.March, 1, 10, 0, 0, 0, time.UTC))
	nextRetry := metav1.NewTime(now.Add(5 * time.Minute))
	firstFailure := metav1.NewTime(now.Add(-time.Hour))
	lastFailure := metav1.NewTime(now.Add(-5 * time.Minute))
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.UpdateRevision = targetRevision
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index:           0,
		Phase:           v1beta1.OMENativeInstanceFailed,
		RunningRevision: "rev-old",
		Admitted:        true,
	}}
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{{
		TargetRevision:  targetRevision,
		State:           v1beta1.RetryBlockBackoff,
		AttemptsStarted: 2,
		NextRetryAt:     &nextRetry,
		FirstFailureAt:  &firstFailure,
		LastFailureAt:   &lastFailure,
		Reason:          "worker exited",
	}}
	c, writes := newCountingStatusClient(t, 0, ir)
	storedBefore := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), storedBefore)).To(gomega.Succeed())
	wantBlock := *storedBefore.Status.RetryBlocks[0].DeepCopy()
	wantBlock.State = v1beta1.RetryBlockRetryInProgress
	r := &Reconciler{Client: c, APIReader: c, InstanceStatusTarget: irstatus.EncodingDenseV1}
	input := r.buildReconcileInput(context.Background(), ir, ir.Spec.Runners, nil, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	g.Expect(input.ApplyInstanceMutationsWithRetryBlock).NotTo(gomega.BeNil(),
		"the production IR input must expose the atomic status capability")

	g.Expect(input.ApplyInstanceMutationsWithRetryBlock(
		context.Background(),
		[]workloadtypes.InstanceMutation{creatingStamp(0, now)},
		targetRevision,
		func(block *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
			g.Expect(block.State).To(gomega.Equal(workloadtypes.RetryBlockBackoff))
			block.State = workloadtypes.RetryBlockRetryInProgress
			return workloadtypes.RetryBlockPersist
		},
	)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(1),
		"the Creating stamp and retry authorization transition must share one status write")

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	instance := instanceStatusAt(t, got, 0)
	g.Expect(instance.Phase).To(gomega.Equal(v1beta1.OMENativeInstanceCreating))
	g.Expect(instance.RunningRevision).To(gomega.Equal("rev-old"))
	g.Expect(instance.Admitted).To(gomega.BeTrue())
	g.Expect(instance.Operation).NotTo(gomega.BeNil())
	g.Expect(got.Status.RetryBlocks).To(gomega.Equal([]v1beta1.RetryBlock{wantBlock}),
		"the retry transition must preserve every untouched block field")
	mirrored := instanceStatusAt(t, ir, 0)
	g.Expect(mirrored.Phase).To(gomega.Equal(instance.Phase))
	g.Expect(mirrored.RunningRevision).To(gomega.Equal(instance.RunningRevision))
	g.Expect(mirrored.Admitted).To(gomega.Equal(instance.Admitted))
	g.Expect(mirrored.Operation).NotTo(gomega.BeNil())
	g.Expect(mirrored.Operation.StartedAt.Time.Equal(instance.Operation.StartedAt.Time)).To(gomega.BeTrue())
	g.Expect(mirrored.Operation.Deadline.Time.Equal(instance.Operation.Deadline.Time)).To(gomega.BeTrue())
	g.Expect(ir.Status.RetryBlocks).To(gomega.Equal(got.Status.RetryBlocks))
}

func TestBuildApplyInstanceMutationsWithRetryBlock_AllNoOpZeroWrites(t *testing.T) {
	g := gomega.NewWithT(t)
	targetRevision := "rev-target"
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0,
		Phase: v1beta1.OMENativeInstanceFailed,
	}}
	c, writes := newCountingStatusClient(t, 0, ir)
	apply := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)

	g.Expect(apply(
		context.Background(),
		[]workloadtypes.InstanceMutation{failedStamp(0)},
		targetRevision,
		func(block *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
			g.Expect(block).To(gomega.Equal(&workloadtypes.RetryBlock{TargetRevision: targetRevision}),
				"a missing block must be presented as a revision-scoped zero value")
			return workloadtypes.RetryBlockUnchanged
		},
	)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(0))

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.Equal(ir.Status.InstanceStatuses))
	g.Expect(got.Status.RetryBlocks).To(gomega.BeEmpty(),
		"an unchanged missing block must not create a phantom entry")

	g.Expect(apply(context.Background(), nil, "", nil)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(0), "an empty optional mutation set must remain a zero-write no-op")
}

func TestBuildApplyInstanceMutationsWithRetryBlock_WriteFailureIsAtomic(t *testing.T) {
	g := gomega.NewWithT(t)
	targetRevision := "rev-target"
	ir := baselineIR("llama-engine", "prod", 1)
	originalInstance := fullyPopulatedInstanceStatus(0)
	originalBlock := v1beta1.RetryBlock{
		TargetRevision:  targetRevision,
		State:           v1beta1.RetryBlockBackoff,
		AttemptsStarted: 1,
		Reason:          "transient failure",
	}
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{originalInstance}
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{originalBlock}
	c, writes := newFailingStatusClient(t, ir)
	storedBefore := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), storedBefore)).To(gomega.Succeed())
	apply := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)

	err := apply(
		context.Background(),
		[]workloadtypes.InstanceMutation{failedStamp(0)},
		targetRevision,
		func(block *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
			block.State = workloadtypes.RetryBlockRetryInProgress
			return workloadtypes.RetryBlockPersist
		},
	)
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("injected status write failure")))
	g.Expect(*writes).To(gomega.Equal(1))

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.Equal(storedBefore.Status.InstanceStatuses),
		"a failed combined write must persist no InstanceStatus change")
	g.Expect(got.Status.RetryBlocks).To(gomega.Equal(storedBefore.Status.RetryBlocks),
		"a failed combined write must persist no RetryBlock change")
	g.Expect(ir.Status.InstanceStatuses).To(gomega.Equal([]v1beta1.OMENativeInstanceStatus{originalInstance}),
		"failed writes must not advance the in-memory instance mirror")
	g.Expect(ir.Status.RetryBlocks).To(gomega.Equal([]v1beta1.RetryBlock{originalBlock}),
		"failed writes must not advance the in-memory retry-block mirror")
}

func TestBuildApplyInstanceMutationsWithRetryBlock_ConflictRetriesBothMutations(t *testing.T) {
	g := gomega.NewWithT(t)
	targetRevision := "rev-target"
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0,
		Phase: v1beta1.OMENativeInstanceRestarting,
	}}
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{{
		TargetRevision:  targetRevision,
		State:           v1beta1.RetryBlockBackoff,
		AttemptsStarted: 3,
	}}
	c, writes := newCountingStatusClient(t, 1, ir)
	apply := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)
	instanceCalls := 0
	retryBlockCalls := 0

	g.Expect(apply(
		context.Background(),
		[]workloadtypes.InstanceMutation{{Index: 0, Mutate: func(status *workloadtypes.InstanceStatus) bool {
			instanceCalls++
			status.Phase = workloadtypes.InstancePhaseUpdating
			status.TargetRevision = targetRevision
			return true
		}}},
		targetRevision,
		func(block *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
			retryBlockCalls++
			block.State = workloadtypes.RetryBlockRetryInProgress
			return workloadtypes.RetryBlockPersist
		},
	)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(2))
	g.Expect(instanceCalls).To(gomega.Equal(2), "the instance mutation must be reapplied to the fresh retry snapshot")
	g.Expect(retryBlockCalls).To(gomega.Equal(2), "the RetryBlock mutation must be reapplied to the fresh retry snapshot")

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(instanceStatusAt(t, got, 0).Phase).To(gomega.Equal(v1beta1.OMENativeInstanceUpdating))
	g.Expect(instanceStatusAt(t, got, 0).TargetRevision).To(gomega.Equal(targetRevision))
	g.Expect(got.Status.RetryBlocks).To(gomega.HaveLen(1))
	g.Expect(got.Status.RetryBlocks[0].State).To(gomega.Equal(v1beta1.RetryBlockRetryInProgress))
	g.Expect(got.Status.RetryBlocks[0].AttemptsStarted).To(gomega.Equal(int32(3)))
}

func TestBuildApplyInstanceMutationsWithRetryBlock_MixedRestoreAndRemoveOneWrite(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 3)
	broken := fullyPopulatedInstanceStatus(0)
	broken.Phase = v1beta1.OMENativeInstanceFailed
	broken.Operation = nil
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		broken,
		fullyPopulatedInstanceStatus(1),
		fullyPopulatedInstanceStatus(2),
	}
	c, writes := newCountingStatusClient(t, 0, ir)
	storedBefore := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), storedBefore)).To(gomega.Succeed())
	restored := workloadtypes.InstanceStatus{
		Index:             0,
		Incarnation:       9,
		Phase:             workloadtypes.InstancePhaseReady,
		RunningRevision:   "rev-restored",
		PodCount:          8,
		ReadyPodCount:     8,
		ServingPodCount:   8,
		AvailablePodCount: 8,
		ScheduledPodCount: 8,
		Admitted:          true,
		NodesOccupied:     []string{"node-restored"},
	}
	apply := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)

	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{
		{Index: 0, Mutate: func(status *workloadtypes.InstanceStatus) bool {
			*status = restored
			return true
		}},
		{Index: 1, Remove: true},
		{Index: 99, Remove: true}, // Removing an absent slot is a no-op.
	}, "", nil)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(1), "restore and removal must share one status write")

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	wantRestored := v1beta1convert.InstanceStatusFromWorkload(restored)
	clearPodDerivedStatusForTest(&wantRestored)
	wantUntouched := storedBefore.Status.InstanceStatuses[2]
	clearPodDerivedStatusForTest(&wantUntouched)
	g.Expect(got.Status.InstanceStatuses).To(gomega.Equal([]v1beta1.OMENativeInstanceStatus{wantRestored, wantUntouched}))
	g.Expect(ir.Status.InstanceStatuses).To(gomega.Equal(got.Status.InstanceStatuses),
		"a committed removal must replace the complete in-memory slice")
}

func TestBuildApplyInstanceMutationsWithRetryBlock_RemovalConflictRetriesWholeBatch(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceFailed},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady},
	}
	c, writes := newCountingStatusClient(t, 1, ir)
	apply := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)
	restoreCalls := 0

	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{
		{Index: 0, Mutate: func(status *workloadtypes.InstanceStatus) bool {
			restoreCalls++
			status.Phase = workloadtypes.InstancePhaseReady
			return true
		}},
		{Index: 1, Remove: true},
	}, "", nil)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(2))
	g.Expect(restoreCalls).To(gomega.Equal(2), "the complete mixed batch must be reapplied after conflict")

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.Equal([]v1beta1.OMENativeInstanceStatus{{
		Index: 0,
		Phase: v1beta1.OMENativeInstanceReady,
	}}))
	g.Expect(ir.Status.InstanceStatuses).To(gomega.Equal(got.Status.InstanceStatuses))
}

func TestBuildApplyInstanceMutationsWithRetryBlock_PreconditionRejectsStaleRemoval(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index:           0,
		Phase:           v1beta1.OMENativeInstanceUpdating,
		RunningRevision: "revision-concurrent",
	}}
	c, writes := newCountingStatusClient(t, 0, ir)
	commitCalls := 0
	apply := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)

	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{{
		Index:  0,
		Remove: true,
		Precondition: func(status *workloadtypes.InstanceStatus) bool {
			return status.Phase == workloadtypes.InstancePhaseCreating
		},
		OnCommit: func(_, _ *workloadtypes.InstanceStatus) {
			commitCalls++
		},
	}}, "", nil)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(0), "a rejected conditional removal must not write status")
	g.Expect(commitCalls).To(gomega.Equal(0), "a rejected mutation must not report a commit")

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.Equal(ir.Status.InstanceStatuses))
}

func TestBuildApplyInstanceMutationsWithRetryBlock_OwnerGoneSentinel(t *testing.T) {
	t.Run("get", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := baselineIR("llama-engine", "prod", 1)
		c, writes := newCountingStatusClient(t, 0)

		atomicApply := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)
		err := atomicApply(context.Background(), []workloadtypes.InstanceMutation{failedStamp(0)}, "", nil)
		g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())
		g.Expect(*writes).To(gomega.Equal(0))

		instanceOnlyApply := buildApplyInstanceMutations(testStatusWriter(c), ir)
		err = instanceOnlyApply(context.Background(), []workloadtypes.InstanceMutation{failedStamp(0)})
		g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())
		g.Expect(*writes).To(gomega.Equal(0))
	})

	t.Run("status update", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := baselineIR("llama-engine", "prod", 1)
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
			Index: 0,
			Phase: v1beta1.OMENativeInstanceRestarting,
		}}
		original := ir.Status.DeepCopy()
		c, writes := newStatusOwnerGoneOnUpdateClient(t, ir)

		atomicApply := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)
		err := atomicApply(context.Background(), []workloadtypes.InstanceMutation{failedStamp(0)}, "", nil)
		g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())
		g.Expect(*writes).To(gomega.Equal(1))
		g.Expect(ir.Status).To(gomega.Equal(*original), "an uncommitted write must not advance the in-memory mirror")

		instanceOnlyApply := buildApplyInstanceMutations(testStatusWriter(c), ir)
		err = instanceOnlyApply(context.Background(), []workloadtypes.InstanceMutation{failedStamp(0)})
		g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())
		g.Expect(*writes).To(gomega.Equal(2))
	})
}

func TestBuildApplyInstanceMutationsWithRetryBlock_RejectsAmbiguousMutation(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	c, writes := newCountingStatusClient(t, 0, ir)
	apply := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)

	err := apply(context.Background(), []workloadtypes.InstanceMutation{{
		Index:  0,
		Remove: true,
		Mutate: func(*workloadtypes.InstanceStatus) bool { return true },
	}}, "", nil)
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("sets both Remove and Mutate")))

	err = apply(context.Background(), []workloadtypes.InstanceMutation{{Index: 0}}, "", nil)
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("sets neither Remove nor Mutate")))

	err = apply(context.Background(), []workloadtypes.InstanceMutation{
		{
			Index:    0,
			Mutate:   func(*workloadtypes.InstanceStatus) bool { return true },
			OnCommit: func(*workloadtypes.InstanceStatus, *workloadtypes.InstanceStatus) {},
		},
		{Index: 0, Mutate: func(*workloadtypes.InstanceStatus) bool { return true }},
	}, "", nil)
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("uses OnCommit but the index appears 2 times")))
	g.Expect(*writes).To(gomega.Equal(0), "invalid mutation shapes must fail before any status write")
}

func TestBuildApplyInstanceMutations_BatchPreconditionRejectsEverything(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceReady},
		{Index: 1, Incarnation: 3, Phase: v1beta1.OMENativeInstanceReady},
	}
	c, writes := newCountingStatusClient(t, 0, ir)
	apply := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)
	guardCalls := 0
	err := apply(context.Background(), []workloadtypes.InstanceMutation{
		{
			Index: 0,
			BatchPrecondition: func(snapshot workloadtypes.InstanceMutationSnapshot) bool {
				guardCalls++
				return snapshot.OwnerUID == ir.UID &&
					snapshot.Instances[1].Incarnation == 99
			},
			Mutate: func(status *workloadtypes.InstanceStatus) bool {
				status.Phase = workloadtypes.InstancePhaseDeleting
				return true
			},
		},
		failedStamp(1),
	}, "", nil)
	g.Expect(errors.Is(err, workloadtypes.ErrStatusMutationPrecondition)).To(gomega.BeTrue())
	g.Expect(guardCalls).To(gomega.Equal(1))
	g.Expect(*writes).To(gomega.Equal(0))

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.Equal(ir.Status.InstanceStatuses))
}

func TestBuildApplyInstanceMutations_BatchPreconditionIncludesOwnerIdentity(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Generation = 17
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceReady,
	}}
	c, writes := newCountingStatusClient(t, 0, ir)
	var observed workloadtypes.InstanceMutationSnapshot

	err := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)(context.Background(), []workloadtypes.InstanceMutation{{
		Index: 0,
		BatchPrecondition: func(snapshot workloadtypes.InstanceMutationSnapshot) bool {
			observed = snapshot
			return true
		},
		Mutate: func(status *workloadtypes.InstanceStatus) bool {
			status.Phase = workloadtypes.InstancePhaseDeleting
			return true
		},
	}}, "", nil)

	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(observed.OwnerUID).To(gomega.Equal(ir.UID))
	g.Expect(observed.OwnerGeneration).To(gomega.Equal(ir.Generation))
	g.Expect(*writes).To(gomega.Equal(1))
}

func TestBuildApplyInstanceMutations_BatchPreconditionRecheckedAfterConflict(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady}}
	c, writes := newCountingStatusClient(t, 1, ir)
	apply := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)
	guardCalls := 0
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{{
		Index: 0,
		BatchPrecondition: func(snapshot workloadtypes.InstanceMutationSnapshot) bool {
			guardCalls++
			return snapshot.OwnerUID == ir.UID
		},
		Mutate: func(status *workloadtypes.InstanceStatus) bool {
			status.Phase = workloadtypes.InstancePhaseDeleting
			return true
		},
	}}, "", nil)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(2))
	g.Expect(guardCalls).To(gomega.Equal(2))
}

func TestBuildApplyInstanceMutations_GuardedRemovalRejectsOwnershipDriftAfterConflict(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 4, Phase: v1beta1.OMENativeInstanceUpdating,
		Operation: &v1beta1.InstanceOperation{ID: "gang-source", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurgeDrain},
	}}
	c, writes := newCountingStatusClient(t, 1, ir)
	reads := &driftingInstanceReader{Reader: c, index: 0}
	apply := buildApplyInstanceMutationsWithRetryBlockFromReader(testStatusWriter(c), reads, ir, nil)
	metricBefore := make(map[string]float64)
	for _, result := range []string{obsmetrics.ResultSuccess, obsmetrics.ResultConflict, obsmetrics.ResultNotFound, obsmetrics.ResultError} {
		metricBefore[result] = irStatusUpdateMetric(t, result)
	}
	commits := 0
	err := apply(context.Background(), []workloadtypes.InstanceMutation{{
		Index:  0,
		Remove: true,
		BatchPrecondition: func(snapshot workloadtypes.InstanceMutationSnapshot) bool {
			status, found := snapshot.Instances[0]
			return found && snapshot.OwnerUID == ir.UID && status.Incarnation == 4 &&
				status.Operation != nil && status.Operation.ID == "gang-source" &&
				status.Operation.Type == workloadtypes.InstanceOperationUpdate
		},
		OnCommit: func(*workloadtypes.InstanceStatus, *workloadtypes.InstanceStatus) { commits++ },
	}}, "", nil)
	g.Expect(errors.Is(err, workloadtypes.ErrStatusMutationPrecondition)).To(gomega.BeTrue())
	g.Expect(*writes).To(gomega.Equal(1), "the retry must stop before a second status write")
	g.Expect(reads.reads).To(gomega.Equal(3), "conflict confirmation plus the retry must use authoritative snapshots")
	g.Expect(commits).To(gomega.Equal(0))
	for result, before := range metricBefore {
		g.Expect(irStatusUpdateMetric(t, result)).To(gomega.Equal(before),
			"a rejected replan must not report a terminal status-write outcome")
	}

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(1), "ownership drift must retain the incumbent status")
}

func TestBuildApplyInstanceMutations_AmbiguousCommitConfirmedAuthoritatively(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, Incarnation: 4, Phase: v1beta1.OMENativeInstanceReady}}
	c, writes := newCommitThenErrorStatusClient(t, ir)
	apply := buildApplyInstanceMutationsWithRetryBlockFromReader(testStatusWriter(c), c, ir, nil)
	now := metav1.NewTime(time.Date(2026, 4, 5, 6, 7, 8, 987654321, time.UTC))
	commits := 0
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{{
		Index: 0,
		Mutate: func(status *workloadtypes.InstanceStatus) bool {
			status.Phase = workloadtypes.InstancePhaseDeleting
			status.Operation = &workloadtypes.InstanceOperation{
				ID: "delete-0", Type: workloadtypes.InstanceOperationDelete, Step: "Drain", StartedAt: now,
			}
			return true
		},
		Postcondition: func(status *workloadtypes.InstanceStatus) bool {
			return status != nil && status.Phase == workloadtypes.InstancePhaseDeleting && status.Operation != nil && status.Operation.ID == "delete-0"
		},
		OnCommit: func(_, current *workloadtypes.InstanceStatus) {
			commits++
			g.Expect(current).NotTo(gomega.BeNil())
			g.Expect(current.Operation.StartedAt.Nanosecond()).To(gomega.Equal(0), "callback must receive the wire-normalized value")
		},
	}}, "", nil)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(1))
	g.Expect(commits).To(gomega.Equal(1))
	g.Expect(ir.Status.InstanceStatuses[0].Operation.StartedAt.Nanosecond()).To(gomega.Equal(0))
}

func TestBuildApplyInstanceMutations_AmbiguousRemovalForgetsOnlyAfterConfirmedAbsence(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 4, Phase: v1beta1.OMENativeInstanceDeleting,
		Operation: &v1beta1.InstanceOperation{ID: "delete-0", Type: v1beta1.InstanceOperationDelete},
	}}
	c, writes := newCommitThenErrorStatusClient(t, ir)
	apply := buildApplyInstanceMutationsWithRetryBlockFromReader(testStatusWriter(c), c, ir, nil)
	commits := 0
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{{
		Index:  0,
		Remove: true,
		BatchPrecondition: func(snapshot workloadtypes.InstanceMutationSnapshot) bool {
			status, found := snapshot.Instances[0]
			return found && snapshot.OwnerUID == ir.UID && status.Incarnation == 4 &&
				status.Operation != nil && status.Operation.ID == "delete-0"
		},
		OnCommit: func(previous, current *workloadtypes.InstanceStatus) {
			commits++
			g.Expect(previous).NotTo(gomega.BeNil())
			g.Expect(current).To(gomega.BeNil())
		},
	}}, "", nil)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(1))
	g.Expect(commits).To(gomega.Equal(1))
	g.Expect(ir.Status.InstanceStatuses).To(gomega.BeEmpty())
}

func TestBuildApplyInstanceMutations_AmbiguousCombinedCommitConfirmed(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating}}
	c, writes := newCommitThenErrorStatusClient(t, ir)
	apply := buildApplyInstanceMutationsWithRetryBlockFromReader(testStatusWriter(c), c, ir, nil)
	commits := 0

	err := apply(context.Background(), []workloadtypes.InstanceMutation{{
		Index: 0,
		Mutate: func(status *workloadtypes.InstanceStatus) bool {
			status.Phase = workloadtypes.InstancePhaseReady
			return true
		},
		Postcondition: func(status *workloadtypes.InstanceStatus) bool {
			return status != nil && status.Phase == workloadtypes.InstancePhaseReady
		},
		OnCommit: func(*workloadtypes.InstanceStatus, *workloadtypes.InstanceStatus) { commits++ },
	}}, "revision-b", func(block *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		block.State = workloadtypes.RetryBlockHeld
		block.AttemptsStarted = 2
		return workloadtypes.RetryBlockPersist
	})

	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(*writes).To(gomega.Equal(1))
	g.Expect(commits).To(gomega.Equal(1))
	g.Expect(ir.Status.RetryBlocks).To(gomega.ConsistOf(v1beta1.RetryBlock{
		TargetRevision:  "revision-b",
		State:           v1beta1.RetryBlockHeld,
		AttemptsStarted: 2,
	}))
}

// The status publication writes Restarting over a settled Ready row whose
// pod set serves nothing. A mutation reads that row as Ready; one that
// leaves the phase as it read it keeps the published Restarting in the
// write, and one that moves the phase writes the phase it chose. The
// batched adapter follows the same rule.
func TestBuildMutateInstance_KeepsPublishedPhaseWhenMutationLeavesIt(t *testing.T) {
	readySince := metav1.NewTime(time.Unix(1700000000, 0))
	published := func() *v1beta1.InferenceReplica {
		ir := baselineIR("llama-engine", "prod", 1)
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
			Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceRestarting,
			RunningRevision: "rev-a", PodCount: 1, ReadySince: &readySince,
		}}
		return ir
	}
	read := func(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) v1beta1.OMENativeInstanceStatus {
		t.Helper()
		got := &v1beta1.InferenceReplica{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), got); err != nil {
			t.Fatalf("get IR: %v", err)
		}
		return got.Status.InstanceStatuses[0]
	}

	t.Run("a mutation that leaves the phase keeps Restarting", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := published()
		r, c := newReconciler(t, ir)
		var seen workloadtypes.InstancePhase
		err := buildMutateInstance(r.statusWriter(), r.Client, ir)(context.Background(), 0, func(s *workloadtypes.InstanceStatus) bool {
			seen = s.Phase
			s.LastFailure = &workloadtypes.InstanceTermination{PodName: "llama-engine-0-default-0", Reason: "Error"}
			return true
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(seen).To(gomega.Equal(workloadtypes.InstancePhaseReady), "the engine reads the published row as Ready")
		row := read(t, c, ir)
		g.Expect(row.Phase).To(gomega.Equal(v1beta1.OMENativeInstanceRestarting))
		g.Expect(row.LastFailure).NotTo(gomega.BeNil())
		g.Expect(row.ReadySince).NotTo(gomega.BeNil())
	})

	t.Run("a mutation that moves the phase writes it", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := published()
		r, c := newReconciler(t, ir)
		err := buildMutateInstance(r.statusWriter(), r.Client, ir)(context.Background(), 0, func(s *workloadtypes.InstanceStatus) bool {
			s.Phase = workloadtypes.InstancePhaseFailed
			return true
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(read(t, c, ir).Phase).To(gomega.Equal(v1beta1.OMENativeInstanceFailed))
	})

	t.Run("the batched adapter keeps Restarting the same way", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := published()
		c, writes := newCountingStatusClient(t, 0, ir)
		apply := buildApplyInstanceMutations(testStatusWriter(c), ir)
		g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{{Index: 0, Mutate: func(s *workloadtypes.InstanceStatus) bool {
			s.Announced = append(s.Announced, "InstanceFailed")
			return true
		}}})).To(gomega.Succeed())
		g.Expect(*writes).To(gomega.Equal(1))
		g.Expect(read(t, c, ir).Phase).To(gomega.Equal(v1beta1.OMENativeInstanceRestarting))
	})
}

// The status publication writes Ready over a settled Failed row that still
// runs a revision and records a spent attempt at another, while the pods it
// runs serve. A mutation reads that row as Failed; one that leaves the phase
// as it read it keeps the published Ready in the write, and one that opens
// the next attempt writes the phase it chose.
func TestBuildMutateInstance_KeepsPublishedReadyOverAFailedAttempt(t *testing.T) {
	readySince := metav1.NewTime(time.Unix(1700000000, 0))
	failedAt := metav1.NewTime(time.Unix(1700000600, 0))
	published := func() *v1beta1.InferenceReplica {
		ir := baselineIR("llama-engine", "prod", 1)
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
			Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			RunningRevision: "rev-a", TargetRevision: "rev-b", PodCount: 2, ReadySince: &readySince,
			LastFailure: &v1beta1.InstanceTermination{PodName: "llama-engine-0-default-1", Reason: "CrashLoopBackOff", Time: failedAt},
		}}
		return ir
	}
	read := func(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) v1beta1.OMENativeInstanceStatus {
		t.Helper()
		got := &v1beta1.InferenceReplica{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), got); err != nil {
			t.Fatalf("get IR: %v", err)
		}
		return got.Status.InstanceStatuses[0]
	}

	t.Run("a mutation that leaves the phase keeps Ready", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := published()
		r, c := newReconciler(t, ir)
		var seen workloadtypes.InstancePhase
		err := buildMutateInstance(r.statusWriter(), r.Client, ir)(context.Background(), 0, func(s *workloadtypes.InstanceStatus) bool {
			seen = s.Phase
			s.LastFailure.Message = "back-off restarting the failed container"
			return true
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(seen).To(gomega.Equal(workloadtypes.InstancePhaseFailed), "the engine reads the published row as Failed")
		row := read(t, c, ir)
		g.Expect(row.Phase).To(gomega.Equal(v1beta1.OMENativeInstanceReady))
		g.Expect(row.TargetRevision).To(gomega.Equal("rev-b"))
		g.Expect(row.LastFailure.Message).To(gomega.Equal("back-off restarting the failed container"))
	})

	t.Run("the next attempt writes its own phase", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := published()
		r, c := newReconciler(t, ir)
		err := buildMutateInstance(r.statusWriter(), r.Client, ir)(context.Background(), 0, func(s *workloadtypes.InstanceStatus) bool {
			s.Phase = workloadtypes.InstancePhaseUpdating
			s.Operation = &workloadtypes.InstanceOperation{ID: "update-0", Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: "rev-b"}
			return true
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(read(t, c, ir).Phase).To(gomega.Equal(v1beta1.OMENativeInstanceUpdating))
	})
}

func TestBuildApplyInstanceMutations_SameNameReplacementAborts(t *testing.T) {
	g := gomega.NewWithT(t)
	original := baselineIR("llama-engine", "prod", 1)
	replacement := original.DeepCopy()
	replacement.UID = "replacement-uid"
	replacement.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady}}
	c, writes := newCountingStatusClient(t, 0, replacement)
	apply := buildApplyInstanceMutationsWithRetryBlockFromReader(testStatusWriter(c), c, original, nil)

	err := apply(context.Background(), []workloadtypes.InstanceMutation{{
		Index: 0,
		Mutate: func(status *workloadtypes.InstanceStatus) bool {
			status.Phase = workloadtypes.InstancePhaseDeleting
			return true
		},
	}}, "", nil)

	g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())
	g.Expect(*writes).To(gomega.BeZero())
	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(replacement), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses[0].Phase).To(gomega.Equal(v1beta1.OMENativeInstanceReady))
}

func TestBuildMutateInstance_SameNameReplacementAborts(t *testing.T) {
	g := gomega.NewWithT(t)
	original := baselineIR("llama-engine", "prod", 1)
	replacement := original.DeepCopy()
	replacement.UID = "replacement-uid"
	replacement.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady}}
	r, c := newReconciler(t, replacement)
	called := false

	mutate := buildMutateInstance(r.statusWriter(), r.Client, original)
	err := mutate(context.Background(), 0, func(*workloadtypes.InstanceStatus) bool {
		called = true
		return true
	})
	g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())
	g.Expect(called).To(gomega.BeFalse())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(replacement), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses[0].Phase).To(gomega.Equal(v1beta1.OMENativeInstanceReady))
}

func TestBuildRemoveInstance_SameNameReplacementAborts(t *testing.T) {
	g := gomega.NewWithT(t)
	original := baselineIR("llama-engine", "prod", 1)
	replacement := original.DeepCopy()
	replacement.UID = "replacement-uid"
	replacement.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady}}
	r, c := newReconciler(t, replacement)

	remove := buildRemoveInstance(r.statusWriter(), r.Client, original, workloadtypes.NewExpectations())
	removed, err := remove(context.Background(), 0)
	g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())
	g.Expect(removed).To(gomega.BeFalse())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(replacement), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.Equal(replacement.Status.InstanceStatuses))
}

func TestBuildWriteAggregateCondition_SameNameReplacementAborts(t *testing.T) {
	g := gomega.NewWithT(t)
	original := baselineIR("llama-engine", "prod", 1)
	replacement := original.DeepCopy()
	replacement.UID = "replacement-uid"
	r, c := newReconciler(t, replacement)

	write := buildWriteAggregateCondition(r.statusWriter(), r.Client, original)
	err := write(context.Background(), metav1.Condition{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Ready"})
	g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(replacement), got)).To(gomega.Succeed())
	g.Expect(got.Status.Conditions).To(gomega.BeEmpty())
}

func TestBuildApplyInstanceMutations_RecordsOneTerminalStatusOutcome(t *testing.T) {
	t.Run("conflict then success records success once", func(t *testing.T) {
		ir := baselineIR("metric-success", "prod", 1)
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady}}
		c, writes := newCountingStatusClient(t, 1, ir)
		beforeSuccess := irStatusUpdateMetric(t, obsmetrics.ResultSuccess)
		beforeConflict := irStatusUpdateMetric(t, obsmetrics.ResultConflict)

		err := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)(context.Background(), []workloadtypes.InstanceMutation{failedStamp(0)}, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if *writes != 2 {
			t.Fatalf("status attempts = %d, want 2", *writes)
		}
		if got := irStatusUpdateMetric(t, obsmetrics.ResultSuccess) - beforeSuccess; got != 1 {
			t.Fatalf("success metric delta = %g, want 1", got)
		}
		if got := irStatusUpdateMetric(t, obsmetrics.ResultConflict) - beforeConflict; got != 0 {
			t.Fatalf("terminal conflict metric delta = %g, want 0", got)
		}
	})

	t.Run("terminal error records error once", func(t *testing.T) {
		ir := baselineIR("metric-error", "prod", 1)
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady}}
		c, _ := newFailingStatusClient(t, ir)
		before := irStatusUpdateMetric(t, obsmetrics.ResultError)
		if err := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)(context.Background(), []workloadtypes.InstanceMutation{failedStamp(0)}, "", nil); err == nil {
			t.Fatal("expected status failure")
		}
		if got := irStatusUpdateMetric(t, obsmetrics.ResultError) - before; got != 1 {
			t.Fatalf("error metric delta = %g, want 1", got)
		}
	})

	t.Run("owner disappearance records notfound once", func(t *testing.T) {
		ir := baselineIR("metric-notfound", "prod", 1)
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady}}
		c, _ := newStatusOwnerGoneOnUpdateClient(t, ir)
		before := irStatusUpdateMetric(t, obsmetrics.ResultNotFound)
		err := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)(context.Background(), []workloadtypes.InstanceMutation{failedStamp(0)}, "", nil)
		if !errors.Is(err, workloadtypes.ErrStatusOwnerGone) {
			t.Fatalf("owner-gone error = %v", err)
		}
		if got := irStatusUpdateMetric(t, obsmetrics.ResultNotFound) - before; got != 1 {
			t.Fatalf("notfound metric delta = %g, want 1", got)
		}
	})

	t.Run("no-op records no outcome", func(t *testing.T) {
		ir := baselineIR("metric-noop", "prod", 1)
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady}}
		c, writes := newCountingStatusClient(t, 0, ir)
		before := map[string]float64{}
		for _, result := range []string{obsmetrics.ResultSuccess, obsmetrics.ResultConflict, obsmetrics.ResultNotFound, obsmetrics.ResultError} {
			before[result] = irStatusUpdateMetric(t, result)
		}
		err := buildApplyInstanceMutationsWithRetryBlock(testStatusWriter(c), ir, nil)(context.Background(), []workloadtypes.InstanceMutation{{
			Index: 0, Mutate: func(*workloadtypes.InstanceStatus) bool { return false },
		}}, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if *writes != 0 {
			t.Fatalf("no-op status writes = %d, want 0", *writes)
		}
		for result, value := range before {
			if got := irStatusUpdateMetric(t, result); got != value {
				t.Fatalf("%s metric changed on no-op: got %g want %g", result, got, value)
			}
		}
	})
}

// Every conflict-retry closure must re-read its base through the
// authoritative reader. Re-reading the informer cache cannot converge: a 409
// means the apiserver already holds a ResourceVersion the cache has not
// observed, so each attempt resubmits the same stale base until the backoff
// is spent.
func TestRetryClosuresReReadThroughLiveReader(t *testing.T) {
	scheme := testScheme(t)
	ctx := context.Background()

	newFixture := func(t *testing.T) (*Reconciler, *countingReader, *v1beta1.InferenceReplica) {
		t.Helper()
		ir := baselineIR("llama-engine", "default", 1)
		cached := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(ir).WithStatusSubresource(&v1beta1.InferenceReplica{}).Build()
		live := &countingReader{Reader: fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(ir).WithStatusSubresource(&v1beta1.InferenceReplica{}).Build()}
		return &Reconciler{
			Client:               cached,
			APIReader:            live,
			Log:                  ctrl.Log.WithName("test"),
			Expectations:         workloadtypes.NewExpectations(),
			InstanceStatusTarget: irstatus.EncodingDenseV1,
		}, live, ir
	}

	t.Run("MutateInstance", func(t *testing.T) {
		r, live, ir := newFixture(t)
		err := buildMutateInstance(r.statusWriter(), r.APIReader, ir)(ctx, 0, func(s *workloadtypes.InstanceStatus) bool {
			s.Phase = workloadtypes.InstancePhaseReady
			return true
		})
		if err != nil {
			t.Fatalf("mutate instance: %v", err)
		}
		if live.gets == 0 {
			t.Error("re-read must go through the live reader, not the cache")
		}
	})

	t.Run("PromoteCurrentRevision", func(t *testing.T) {
		r, live, ir := newFixture(t)
		// The copy's rows call for the promotion; the write is decided live.
		ir.Status.UpdateRevision = "llama-engine-abc123"
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
			Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "llama-engine-abc123",
		}}
		if err := buildPromoteCurrentRevision(r.statusWriter(), r.APIReader, r.Client, ir)(ctx, "llama-engine-abc123"); err != nil {
			t.Fatalf("promote: %v", err)
		}
		if live.gets == 0 {
			t.Error("re-read must go through the live reader, not the cache")
		}
	})

	t.Run("WriteAggregateCondition", func(t *testing.T) {
		r, live, ir := newFixture(t)
		err := buildWriteAggregateCondition(r.statusWriter(), r.APIReader, ir)(ctx, metav1.Condition{
			Type:    InferenceReplicaConditionReady,
			Status:  metav1.ConditionTrue,
			Reason:  ReasonAllInstancesReady,
			Message: "ready",
		})
		if err != nil {
			t.Fatalf("write aggregate condition: %v", err)
		}
		if live.gets == 0 {
			t.Error("re-read must go through the live reader, not the cache")
		}
	})

	t.Run("MutateRetryBlock", func(t *testing.T) {
		r, live, ir := newFixture(t)
		err := buildMutateRetryBlock(r.statusWriter(), r.APIReader, ir, nil)(ctx, "llama-engine-abc123",
			func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
				return workloadtypes.RetryBlockRemove
			})
		if err != nil {
			t.Fatalf("mutate retry block: %v", err)
		}
		if live.gets == 0 {
			t.Error("re-read must go through the live reader, not the cache")
		}
	})

	t.Run("RemoveInstance", func(t *testing.T) {
		r, live, ir := newFixture(t)
		if _, err := buildRemoveInstance(r.statusWriter(), r.APIReader, ir, r.Expectations)(ctx, 0); err != nil {
			t.Fatalf("remove instance: %v", err)
		}
		if live.gets == 0 {
			t.Error("re-read must go through the live reader, not the cache")
		}
	})
}

// withRecordedRun records the plan that the update gates require for a group.
func withRecordedRun(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
	if isvc.Spec.Rollout == nil {
		return isvc
	}
	groups := make([]v1beta1.RolloutRunGroup, 0, len(isvc.Spec.Rollout.Groups))
	for i := range isvc.Spec.Rollout.Groups {
		groups = append(groups, v1beta1.RolloutRunGroup{
			Source: v1beta1.RolloutPlanSourceInline,
			Group:  *isvc.Spec.Rollout.Groups[i].DeepCopy(),
		})
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID:    "test",
		OpenedAt: metav1.Now(),
		Plan:     v1beta1.RolloutRunPlan{Groups: groups},
	}}
	return isvc
}

// mkSequentialParent returns an ISVC named "llama" (the parent every
// baselineIR points at) declaring a Sequential rollout over [decoder,
// engine] in that order. In the v2 rollout API Sequential is spelled as a run
// of single-Component blueGreen groups, in list order; the controller's
// collapseSequential folds them back into one Sequential group whose Order
// is the list order (decoder→engine). Generation is 2; callers stamp
// each IR's parent-generation annotation and status to model in-flight
// vs converged (stamp ≠ 2 ⇒ projection lag, the moment-of-bump signal
// observeSequentialComponentsForGate keys on).
func mkSequentialParent() *v1beta1.InferenceService {
	return withRecordedRun(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama", Namespace: "default", Generation: 2},
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{
					{
						Components: []v1beta1.ComponentType{v1beta1.DecoderComponent},
						BlueGreen:  &v1beta1.GroupBlueGreen{},
					},
					{
						Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
						BlueGreen:  &v1beta1.GroupBlueGreen{},
					},
				},
			},
		},
	})
}

// mkIR creates an InferenceReplica for the given component of parent "llama".
// Callers stamp status fields to set up test scenarios.
func mkIR(c v1beta1.ComponentType, replicas int32) *v1beta1.InferenceReplica {
	return baselineIR("llama-"+string(c), "default", replicas)
}

// setParentGenStamp models the projector's parent-generation annotation
// on a fake IR — the stamp the Sequential gate's projection-lag signal
// reads.
func setParentGenStamp(ir *v1beta1.InferenceReplica, gen int64) {
	if ir.Annotations == nil {
		ir.Annotations = map[string]string{}
	}
	ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = strconv.FormatInt(gen, 10)
}

func setObservedGen(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, gen int64) {
	if isvc.Status.Components == nil {
		isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}
	}
	cs := isvc.Status.Components[c]
	if cs.Lifecycle == nil {
		cs.Lifecycle = &v1beta1.LifecycleStatus{}
	}
	cs.Lifecycle.ObservedGeneration = gen
	isvc.Status.Components[c] = cs
}

// specTargetRevision is the spec-target ControllerRevision of ir for a pass
// with no rollback pinned; it carries no pairing protocol.
func specTargetRevision(ir *v1beta1.InferenceReplica) *appsv1.ControllerRevision {
	return &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: ir.Namespace, Name: ir.Name + "-spec"}}
}

// TestWireCoordinationGates_WiresSequentialGate pins that the IR-managed
// path wires ReconcileInput.UpdateGate: with the gate nil the dispatcher
// skips CheckSequential entirely and both Components of a Sequential
// group roll concurrently (the engine starts before the decoder
// finishes). The gate must be wired AND deny the engine while the
// decoder (first in Order) is in flight.
func TestWireCoordinationGates_WiresSequentialGate(t *testing.T) {
	g := gomega.NewWithT(t)
	// Moment-of-bump: both Components' parent-generation stamps lag
	// isvc.Generation=2 (the projector hasn't re-applied them yet) ⇒
	// both in flight. The active selector picks decoder (first in
	// Order); the engine must wait.
	decoderIR := mkIR(v1beta1.DecoderComponent, 1)
	decoderIR.Generation = 1
	decoderIR.Status.ObservedGeneration = 1
	setParentGenStamp(decoderIR, 1)
	engineIR := mkIR(v1beta1.EngineComponent, 1)
	engineIR.Generation = 1
	engineIR.Status.ObservedGeneration = 1
	setParentGenStamp(engineIR, 1)
	r, _ := newReconciler(t, decoderIR, engineIR)

	parent := mkSequentialParent()

	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	r.wireCoordinationGates(context.Background(), &input, engineIR, parent, coordination.GroupDefaults{}, specTargetRevision(engineIR))
	g.Expect(input.UpdateGate).NotTo(gomega.BeNil(),
		"UpdateGate must be wired on the IR path when the parent declares coordination")
	g.Expect(input.DrainGate).NotTo(gomega.BeNil(),
		"DrainGate must be wired beside the update gate when the parent declares coordination")
	g.Expect(input.DrainHolds).NotTo(gomega.BeNil(),
		"a held drain must have a collector, or the gate holds without a RolloutHold")

	allowed, gate, reason := input.UpdateGate(0, "", workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.InFlightStarts{})
	g.Expect(allowed).To(gomega.BeFalse(),
		"engine must be denied while decoder (first in Sequential Order) is in flight")
	g.Expect(reason).To(gomega.ContainSubstring("Sequential waiting on decoder"))
	g.Expect(gate).To(gomega.Equal(workloadtypes.RolloutHoldGateSequential),
		"a Sequential denial must report gate=Sequential so the RolloutHold surface names the right layer")
}

// TestWireCoordinationGates_SequentialReleasesActiveComponent proves the
// gate is not a blanket block: once the decoder has converged, the engine
// becomes the active Sequential Component and is allowed to roll.
func TestWireCoordinationGates_SequentialReleasesActiveComponent(t *testing.T) {
	g := gomega.NewWithT(t)
	// Decoder converged: its parent-generation stamp matches parent
	// Generation=2 and its status has caught up to its own IR generation
	// ⇒ not in flight. Engine's projected spec just changed (IR
	// generation 2, status still at 1) ⇒ it is the active Sequential
	// Component. Seed BOTH IRs so the gate reads their fresh status
	// (the group is not idle — engine is genuinely in flight — so this exercises
	// the active-component release path, not the "Sequential group idle" bypass).
	decoderIR := mkIR(v1beta1.DecoderComponent, 1)
	decoderIR.Generation = 1
	decoderIR.Status.ObservedGeneration = 1
	setParentGenStamp(decoderIR, 2)
	engineIR := mkIR(v1beta1.EngineComponent, 1)
	engineIR.Generation = 2
	engineIR.Status.ObservedGeneration = 1
	setParentGenStamp(engineIR, 2)
	r, _ := newReconciler(t, decoderIR, engineIR)

	parent := mkSequentialParent()

	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	r.wireCoordinationGates(context.Background(), &input, engineIR, parent, coordination.GroupDefaults{}, specTargetRevision(engineIR))
	g.Expect(input.UpdateGate).NotTo(gomega.BeNil())

	allowed, _, _ := input.UpdateGate(0, "", workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.InFlightStarts{})
	g.Expect(allowed).To(gomega.BeTrue(),
		"engine is the active Sequential Component once decoder converged; it must be allowed")
}

// TestWireCoordinationGates_WiresPlanGate pins that the IR path wires the
// plan seam beside the update gate: it holds every start of a grouped
// Component while the parent pins no run and admits once one is pinned,
// so a start the workload admits without the capacity consult still
// answers the pin.
func TestWireCoordinationGates_WiresPlanGate(t *testing.T) {
	g := gomega.NewWithT(t)
	engineIR := mkIR(v1beta1.EngineComponent, 1)
	r, _ := newReconciler(t, engineIR)
	parent := mkSequentialParent()
	parent.Status.Rollout = nil

	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	r.wireCoordinationGates(context.Background(), &input, engineIR, parent, coordination.GroupDefaults{}, specTargetRevision(engineIR))
	g.Expect(input.PlanGate).NotTo(gomega.BeNil(), "the plan seam must be wired beside the update gate")

	allowed, gate, reason := input.PlanGate()
	g.Expect(allowed).To(gomega.BeFalse(), "no run pinned: every start of a grouped Component is held")
	g.Expect(gate).To(gomega.Equal(workloadtypes.RolloutHoldGate(v1beta1.RolloutHoldGatePlan)))
	g.Expect(reason).To(gomega.ContainSubstring("not pinned"))

	withRecordedRun(parent)
	allowed, _, _ = input.PlanGate()
	g.Expect(allowed).To(gomega.BeTrue(), "a pinned run admits the start to the capacity gates")
}

// TestWireCoordinationGates_NilParentLeavesGateNil pins that without a
// resolvable parent there is no RolloutCoordination block to enforce, so
// the gate stays nil and the dispatcher's "always allowed" fallback
// applies (matching the documented EventTarget fallback behavior).
func TestWireCoordinationGates_NilParentLeavesGateNil(t *testing.T) {
	g := gomega.NewWithT(t)
	r, _ := newReconciler(t)
	engineIR := baselineIR("llama-engine", "default", 1)

	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, nil, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	r.wireCoordinationGates(context.Background(), &input, engineIR, nil, coordination.GroupDefaults{}, specTargetRevision(engineIR))
	g.Expect(input.UpdateGate).To(gomega.BeNil(),
		"no parent ⇒ no coordination to enforce ⇒ gate stays nil")
	g.Expect(input.PlanGate).To(gomega.BeNil(),
		"no parent ⇒ no plan to pin ⇒ the plan seam stays nil")
}

// TestBuildReconcileInput_WiresMigrationWhenParentSet pins the migration
// wiring: the IR-managed path always wires MutateMigration (the executor's
// status.migrations write-back seam) and mirrors the persisted records
// onto ObservedState.Migrations (the dispatcher's work source); with a
// resolvable parent it points the migration audit ledger at the parent
// ISVC via LedgerOwner, while the IR still owns the pods.
func TestBuildReconcileInput_WiresMigrationWhenParentSet(t *testing.T) {
	g := gomega.NewWithT(t)
	r, _ := newReconciler(t)
	engineIR := baselineIR("llama-engine", "default", 1)
	engineIR.Status.Migrations = []v1beta1.MigrationStatus{{
		RequestUUID: "u-1", Trigger: v1beta1.MigrationTriggerManual,
		Phase: v1beta1.MigrationPhaseAccepted, SourceInstance: 0,
	}}

	parent := mkSequentialParent() // any non-nil ISVC named "llama"
	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})

	g.Expect(input.MutateMigration).NotTo(gomega.BeNil(),
		"MutateMigration must be wired on the IR path")
	g.Expect(input.AppendMigration).NotTo(gomega.BeNil(),
		"AppendMigration must be wired on the IR path (the disposition's Auto mirror)")
	g.Expect(input.ObservedState.Migrations).To(gomega.HaveLen(1),
		"status.migrations must mirror onto ObservedState.Migrations")
	g.Expect(input.ObservedState.Migrations[0].RequestUUID).To(gomega.Equal("u-1"))
	g.Expect(input.LedgerOwner).NotTo(gomega.BeNil(),
		"the migration ledger must be owned by the parent ISVC, not the IR")
	g.Expect(input.LedgerOwner.GetName()).To(gomega.Equal(parent.Name))
	g.Expect(input.LedgerOwnerGVK).To(gomega.Equal(isvcGVK))

	// Nil parent ⇒ ledger falls back to the IR (workload-side owner
	// resolution); the migration seam stays wired.
	nilInput := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, nil, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	g.Expect(nilInput.MutateMigration).NotTo(gomega.BeNil())
	g.Expect(nilInput.AppendMigration).NotTo(gomega.BeNil())
	g.Expect(nilInput.LedgerOwner).To(gomega.BeNil())
}

// mkRatioParent returns an ISVC named "llama" declaring a RatioBalanced
// (MaintainRatio) rollingUpdate group over [engine, decoder] anchored at a
// symmetric 4:4 original ratio. The per-Component projected Status reflects
// whatever the caller stamps — modeling the lagged irprojector rollup the
// gate reads for PEER Components.
func mkRatioParent(tol int32, engServing, decServing int32) *v1beta1.InferenceService {
	return withRecordedRun(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama", Namespace: "default", Generation: 1},
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:     v1beta1.CoordinationPolicyRollingUpdate,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent:  4,
							v1beta1.DecoderComponent: 4,
						},
					},
				}},
			},
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent:  {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: engServing}},
				v1beta1.DecoderComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: decServing}},
			},
		},
	})
}

// withRouterPeer turns mkRatioParent's engine+decoder group into an
// engine+router group, a pair the batch step does not govern, so a start
// reaches the ratio band through the full gate stack.
func withRouterPeer(parent *v1beta1.InferenceService) *v1beta1.InferenceService {
	dec, rtr := v1beta1.DecoderComponent, v1beta1.RouterComponent
	swap := func(comps []v1beta1.ComponentType) {
		for i := range comps {
			if comps[i] == dec {
				comps[i] = rtr
			}
		}
	}
	for i := range parent.Spec.Rollout.Groups {
		swap(parent.Spec.Rollout.Groups[i].Components)
	}
	for i := range parent.Status.RolloutCoordination.Groups {
		gs := &parent.Status.RolloutCoordination.Groups[i]
		swap(gs.Components)
		gs.ObservedRatio.Original[rtr] = gs.ObservedRatio.Original[dec]
		delete(gs.ObservedRatio.Original, dec)
	}
	parent.Status.Components[rtr] = parent.Status.Components[dec]
	delete(parent.Status.Components, dec)
	return withRecordedRun(parent)
}

// peerIR returns a sibling IR (e.g. the router) with the given fresh
// serving count stamped on its status — the authoritative count the
// gate should read for a PEER Component, not the parent's lagged
// projection.
func peerIR(component v1beta1.ComponentType, replicas, serving int32) *v1beta1.InferenceReplica {
	engineIR := baselineIR("llama-"+string(component), "default", replicas)
	engineIR.Spec.Component = component
	engineIR.Status.Replicas = replicas
	engineIR.Status.ServingReplicas = serving
	return engineIR
}

// TestWireCoordinationGates_GateReadsFreshPeerStatus is the regression guard
// for the cross-Component coordination stale-status race. The gate the IR
// path wires reads the GATED Component's counts from the IR's own fresh
// status, but it must ALSO read every PEER Component's counts from that
// peer's fresh IR status — not the parent ISVC's lagged projection.
//
// Scenario (RatioBalanced 4:4, tol 25% → band [0.75, 1.25], an engine beside
// a router, a pair the batch step does not govern): the engine is at full
// serving (4/4) and asks to surge one new-revision pod. The router is
// actually mid-roll with one pod already out of rotation (fresh router IR:
// serving 3/4), but the parent ISVC's projected status still reports the
// router fully serving (4/4) because the irprojector rollup lags.
//
//   - Reading the STALE projected router (4/4): engine surge projects
//     5/4 = 1.25, inside the strict band → engine ALLOWED to run ahead.
//   - Reading the FRESH router (3/4): engine surge projects 5/3 = 1.667,
//     past the band; the surge tiebreaker also refuses (the baseline 4/3 is
//     already out of band) → engine correctly DENIED until the router
//     catches up.
//
// A gate reading the stale projection would let the engine outrun the
// router past the RatioBalanced tolerance; the gate therefore overlays
// each peer's fresh IR status onto its view, so the engine is held.
func TestWireCoordinationGates_GateReadsFreshPeerStatus(t *testing.T) {
	g := gomega.NewWithT(t)

	// Router is genuinely behind: fresh IR serving 3/4 (one pod out).
	router := peerIR(v1beta1.RouterComponent, 4, 3)

	// Engine IR being reconciled: at full serving 4/4, about to surge. Seed it
	// into the client too, so the gate reads the engine's OWN fresh status (not
	// nil) and the denial is genuinely driven by the router's fresh 3/4.
	engineIR := baselineIR("llama-engine", "default", 4)
	engineIR.Status.Replicas = 4
	engineIR.Status.ServingReplicas = 4
	r, _ := newReconciler(t, router, engineIR)

	// Parent projection is STALE: it still reports the router fully
	// serving (4/4), which is the lagged irprojector rollup.
	parent := withRouterPeer(mkRatioParent(25, 4, 4))

	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	r.wireCoordinationGates(context.Background(), &input, engineIR, parent, coordination.GroupDefaults{}, specTargetRevision(engineIR))
	g.Expect(input.UpdateGate).NotTo(gomega.BeNil())

	allowed, gate, reason := input.UpdateGate(0, "", workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.InFlightStarts{})
	g.Expect(allowed).To(gomega.BeFalse(),
		"engine must be held while the router is genuinely behind (fresh router serving 3/4 → "+
			"engine surge 5/3 = 1.667 out of band); got allowed — the gate read the stale parent "+
			"projection (router 4/4) instead of the router's fresh IR status: "+reason)
	g.Expect(gate).To(gomega.Equal(workloadtypes.RolloutHoldGateRatio),
		"a RatioBalanced denial must report gate=Ratio so the RolloutHold surface names the right layer")
}

// TestWireCoordinationGates_GateFreshPeerReleasesWhenBalanced is the GREEN
// companion: when the router's fresh IR status shows it back in balance
// (4/4), the same engine surge projects 5/4 = 1.25 (in band) and must be
// ALLOWED. This pins that the peer-freshness overlay does not turn into a
// blanket block — it tracks the peer's true position both ways.
func TestWireCoordinationGates_GateFreshPeerReleasesWhenBalanced(t *testing.T) {
	g := gomega.NewWithT(t)

	// Router is caught up: fresh IR serving 4/4.
	router := peerIR(v1beta1.RouterComponent, 4, 4)
	engineIR := baselineIR("llama-engine", "default", 4)
	engineIR.Status.Replicas = 4
	engineIR.Status.ServingReplicas = 4
	r, _ := newReconciler(t, router, engineIR)

	// Parent projection is irrelevant here (stamp it stale-low to prove the
	// gate prefers the fresh peer IR): router projected at 3/4.
	parent := withRouterPeer(mkRatioParent(25, 4, 3))

	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	r.wireCoordinationGates(context.Background(), &input, engineIR, parent, coordination.GroupDefaults{}, specTargetRevision(engineIR))
	g.Expect(input.UpdateGate).NotTo(gomega.BeNil())

	allowed, _, reason := input.UpdateGate(0, "", workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.InFlightStarts{})
	g.Expect(allowed).To(gomega.BeTrue(),
		"engine surge must be allowed once the router's FRESH status is balanced (4/4 → engine 5/4 = "+
			"1.25 in band), even though the parent projection lags at 3/4: "+reason)
}

// TestWireCoordinationGates_RatioRecoveryFromZeroStartsUpToTheRecordedSurgeBudget
// verifies that authoritative positive desired state at zero serving admits
// recovery surges up to the surge budget the run recorded for the group, and
// that the budget is the only thing that paces them in one pass.
func TestWireCoordinationGates_RatioRecoveryFromZeroStartsUpToTheRecordedSurgeBudget(t *testing.T) {
	g := gomega.NewWithT(t)
	engineIR := peerIR(v1beta1.EngineComponent, 4, 0)
	decoderIR := peerIR(v1beta1.DecoderComponent, 4, 0)
	for i := int32(0); i < 4; i++ {
		engineIR.Status.InstanceStatuses = append(engineIR.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: i,
			Phase: v1beta1.OMENativeInstanceFailed,
		})
		decoderIR.Status.InstanceStatuses = append(decoderIR.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: i,
			Phase: v1beta1.OMENativeInstanceFailed,
		})
	}
	r, _ := newReconciler(t, engineIR, decoderIR)

	parent := mkRatioParent(25, 4, 1)
	maxSurge := intstr.FromInt32(4)
	parent.Spec.Rollout.Groups[0].RollingUpdate.MaxSurge = &maxSurge
	parent.Status.Rollout.ActiveRun.Plan.Groups[0].Group.RollingUpdate.MaxSurge = &maxSurge // the run recorded the budget of 4
	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	r.wireCoordinationGates(context.Background(), &input, engineIR, parent, coordination.GroupDefaults{}, specTargetRevision(engineIR))
	g.Expect(input.UpdateGate).NotTo(gomega.BeNil())

	allowed, _, reason := input.UpdateGate(0, "", workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.InFlightStarts{})
	g.Expect(allowed).To(gomega.BeTrue(),
		"positive authoritative shape at 0:0 serving must admit one recovery bootstrap: "+reason)

	allowed, _, reason = input.UpdateGate(0, "", workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.InFlightStarts{Surge: 1})
	g.Expect(allowed).To(gomega.BeTrue(),
		"a second recovery surge in the same pass is admitted under a recorded surge budget of 4: "+reason)

	allowed, gate, reason := input.UpdateGate(0, "", workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.InFlightStarts{Surge: 4})
	g.Expect(allowed).To(gomega.BeFalse(), "a fifth surge in the same pass exceeds the recorded budget of 4: "+reason)
	g.Expect(gate).To(gomega.Equal(workloadtypes.RolloutHoldGateBudget))
}

// TestWireCoordinationGates_SequentialGateReadsFreshPeerStatus is the
// Sequential analogue of the RatioBalanced peer-freshness guard. The
// decoder is first in Order; the engine must not start until the decoder
// finishes. Here the parent ISVC's projected status reports the decoder
// fully CONVERGED (UpdateRevision == CurrentRevision, ObservedGeneration
// caught up) because the irprojector rollup lags, but the decoder's OWN
// fresh IR status shows it still mid-rollout (UpdateRevision !=
// CurrentRevision).
//
//   - Reading the STALE projection: the decoder looks done, no Component
//     is in flight, the gate reports "Sequential group idle" → the engine
//     starts EARLY (before the decoder finishes).
//   - Reading the decoder's FRESH IR status: the decoder is in flight and
//     is the active Sequential Component → the engine is correctly DENIED.
func TestWireCoordinationGates_SequentialGateReadsFreshPeerStatus(t *testing.T) {
	g := gomega.NewWithT(t)

	// Fresh decoder IR: revision skew (v2 target, v1 current) ⇒ still
	// rolling, even though the parent projection will say it's done.
	decoder := baselineIR("llama-decoder", "default", 1)
	decoder.Spec.Component = v1beta1.DecoderComponent
	decoder.Status.ObservedGeneration = 2
	decoder.Status.CurrentRevision = "llama-decoder-v1"
	decoder.Status.UpdateRevision = "llama-decoder-v2"
	r, _ := newReconciler(t, decoder)

	engineIR := baselineIR("llama-engine", "default", 1) // Component=engine

	parent := mkSequentialParent() // Generation=2, Order=[decoder, engine]
	// STALE projection: both Components look converged (decoder "done").
	setObservedGen(parent, v1beta1.DecoderComponent, 2)
	setObservedGen(parent, v1beta1.EngineComponent, 2)

	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	r.wireCoordinationGates(context.Background(), &input, engineIR, parent, coordination.GroupDefaults{}, specTargetRevision(engineIR))
	g.Expect(input.UpdateGate).NotTo(gomega.BeNil())

	allowed, _, reason := input.UpdateGate(0, "", workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.InFlightStarts{})
	g.Expect(allowed).To(gomega.BeFalse(),
		"engine must wait while the decoder is genuinely still rolling (fresh decoder IR has "+
			"UpdateRevision != CurrentRevision); got allowed — the gate read the stale parent "+
			"projection (decoder converged) instead of the decoder's fresh IR status: "+reason)
	g.Expect(reason).To(gomega.ContainSubstring("Sequential waiting on decoder"))
}

// TestBuildReconcileInput_ThreadsGangSchedulingAvailable pins that
// buildReconcileInput threads the controller's GangSchedulingAvailable flag
// into DesiredSpec, because EnsurePodGroups gates per-Instance PodGroup
// creation on it. Without it, IR-managed multi-node pods render the gang
// reference but no PodGroup object is ever created, so the gang stays
// Pending forever ("PodGroup not found").
func TestBuildReconcileInput_ThreadsGangSchedulingAvailable(t *testing.T) {
	g := gomega.NewWithT(t)
	r, _ := newReconciler(t)
	engineIR := baselineIR("llama-engine", "default", 1)

	r.GangSchedulingAvailable = true
	g.Expect(r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, nil, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{}).DesiredSpec.GangSchedulingAvailable).To(gomega.BeTrue(),
		"DesiredSpec.GangSchedulingAvailable must follow the controller flag (true) so EnsurePodGroups runs")

	r.GangSchedulingAvailable = false
	g.Expect(r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, nil, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{}).DesiredSpec.GangSchedulingAvailable).To(gomega.BeFalse(),
		"flag false ⇒ DesiredSpec false ⇒ EnsurePodGroups skips (CRD absent / degradation surface)")
}

func TestBuildReconcileInput_RoutingServiceExpected(t *testing.T) {
	r, _ := newReconciler(t)
	for _, tc := range []struct {
		name      string
		hasParent bool
		hasPort   bool
	}{
		{"projected replica with a serving port", true, true},
		{"standalone replica with a serving port", false, true},
		{"projected replica without a serving port", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ir := baselineIR("engine", "default", 1)
			if !tc.hasParent {
				ir.Spec.ParentRef = nil
			}
			ctr := &ir.Spec.Runners[0].Template.Spec.Containers[0]
			ctr.Ports = nil
			if tc.hasPort {
				ctr.Ports = []corev1.ContainerPort{{ContainerPort: 8080}}
			}
			input := r.buildReconcileInput(t.Context(), ir, ir.Spec.Runners, nil, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
			if want := tc.hasParent && tc.hasPort; input.RequireRoutedEndpoint != want {
				t.Fatalf("routing Service required = %t, want %t", input.RequireRoutedEndpoint, want)
			}
		})
	}
}

func TestBuildReconcileInput_ParentPauseAnnotationIsAuthoritative(t *testing.T) {
	tests := []struct {
		name        string
		irPaused    bool
		irPauseMode v1beta1.PauseMode
		parent      *v1beta1.InferenceService
		wantPaused  bool
		wantFreeze  bool
	}{
		{
			name:       "readable parent pause overrides stale false IR projection",
			parent:     &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.PausedRolloutAnnotation: "true"}}},
			wantPaused: true,
		},
		{
			name:       "readable parent removal overrides stale true IR projection",
			irPaused:   true,
			parent:     &v1beta1.InferenceService{},
			wantPaused: false,
		},
		{
			name:       "unreadable parent falls back to projected IR value",
			irPaused:   true,
			wantPaused: true,
		},
		{
			name:       "readable parent freeze value sets both pause depths",
			parent:     &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.PausedRolloutAnnotation: constants.PausedRolloutFreezeValue}}},
			wantPaused: true,
			wantFreeze: true,
		},
		{
			name:        "readable parent plain pause overrides stale freeze IR projection",
			irPaused:    true,
			irPauseMode: v1beta1.PauseModeFreeze,
			parent:      &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.PausedRolloutAnnotation: "true"}}},
			wantPaused:  true,
			wantFreeze:  false,
		},
		{
			name:        "unreadable parent falls back to projected freeze",
			irPaused:    true,
			irPauseMode: v1beta1.PauseModeFreeze,
			wantPaused:  true,
			wantFreeze:  true,
		},
		{
			name:       "unknown parent annotation value is not paused",
			irPaused:   true,
			parent:     &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.PausedRolloutAnnotation: "True"}}},
			wantPaused: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := newReconciler(t)
			engineIR := baselineIR("llama-engine", "default", 1)
			engineIR.Spec.Paused = tc.irPaused
			engineIR.Spec.PauseMode = tc.irPauseMode
			desired := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, tc.parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{}).DesiredSpec
			if desired.Paused != tc.wantPaused {
				t.Fatalf("DesiredSpec.Paused: got %v want %v", desired.Paused, tc.wantPaused)
			}
			if desired.PauseFreeze != tc.wantFreeze {
				t.Fatalf("DesiredSpec.PauseFreeze: got %v want %v", desired.PauseFreeze, tc.wantFreeze)
			}
		})
	}
}

// TestWireCoordinationGates_GateUsesFreshIRStatus pins the IR-path
// gate-staleness guard: the gate must read the GATED Component's
// counts from the IR's OWN fresh status, not the parent ISVC's lagged
// projection. Here the IR's fresh status shows the engine already one pod
// down (serving 3/4); a RatioBalanced drain (RecreatePod → -1) must be
// DENIED — the tiebreaker bounds in-flight to one pod — even though the
// parent's projected status still reports a full 4/4 (which, if the gate
// read it, would let the tiebreaker fire again and over-drain).
func TestWireCoordinationGates_GateUsesFreshIRStatus(t *testing.T) {
	g := gomega.NewWithT(t)
	engineIR := baselineIR("llama-engine", "default", 4) // engine, parent llama
	engineIR.Status.Replicas = 4
	engineIR.Status.ServingReplicas = 3 // FRESH: one engine pod already out of rotation
	// Peer decoder is balanced at 4/4 (fresh); only the engine is down. Seed
	// both so the gate reads the engine's OWN fresh 3/4 (not nil) — the drain
	// denial must be driven by that, not by the engine being absent.
	decoderIR := peerIR(v1beta1.DecoderComponent, 4, 4)
	r, _ := newReconciler(t, engineIR, decoderIR)

	tol := int32(25)
	parent := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama", Namespace: "default", Generation: 1},
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
					// RatioBalanced pacing is expressed as MaintainRatio with a
					// 25% tolerance.
					MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
				}},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:       "0",
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					Policy:     v1beta1.CoordinationPolicyRollingUpdate,
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{
						Original: map[v1beta1.ComponentType]int32{
							v1beta1.EngineComponent:  4,
							v1beta1.DecoderComponent: 4,
						},
					},
				}},
			},
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				// STALE projection: still reports engine fully serving (4/4).
				v1beta1.EngineComponent:  {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 4}},
				v1beta1.DecoderComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 4, ServingReplicas: 4}},
			},
		},
	}
	withRecordedRun(parent)

	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	r.wireCoordinationGates(context.Background(), &input, engineIR, parent, coordination.GroupDefaults{}, specTargetRevision(engineIR))
	g.Expect(input.UpdateGate).NotTo(gomega.BeNil())

	allowed, _, reason := input.UpdateGate(0, "", workloadtypes.UpdateStrategyRecreatePod, workloadtypes.InFlightStarts{})
	g.Expect(allowed).To(gomega.BeFalse(),
		"with the IR's fresh status (engine serving 3/4 = one pod already out), the "+
			"RatioBalanced tiebreaker must refuse a second drain; got allowed — the gate "+
			"read the stale parent projection (4/4) instead of the IR's fresh status: "+reason)
}

const (
	promoteTargetRev = "llama-engine-aaaaaaaa"
	promotePriorRev  = "llama-engine-bbbbbbbb"
)

// getFreshIR re-reads the persisted IR so a test can assert the callback's
// Status().Update landed (or did not).
func getFreshIR(t *testing.T, r *Reconciler, ir *v1beta1.InferenceReplica) *v1beta1.InferenceReplica {
	t.Helper()
	fresh := &v1beta1.InferenceReplica{}
	if err := r.Client.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, fresh); err != nil {
		t.Fatalf("re-read IR: %v", err)
	}
	return fresh
}

// TestPromoteCurrentRevision_PartitionedRolloutDoesNotPromote pins the
// staged-rollout contract: an IR converged to a NON-zero partition (some
// Instances Ready on the target revision, the rest Ready-and-held on the
// prior one) must NOT promote CurrentRevision. The promotion gate is
// status.RolloutComplete, which is the partition-0 predicate
// (ReachedDesiredShape(...,0,replicas)); any held Instance makes it false,
// so partition>0 never triggers a promotion. Staged is surfaced downstream
// via the unchanged CurrentRevision != UpdateRevision, not by promoting.
func TestPromoteCurrentRevision_PartitionedRolloutDoesNotPromote(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.CurrentRevision = promotePriorRev
	ir.Status.UpdateRevision = promoteTargetRev
	// Staged shape at partition 1: Instance 0 rolled to the target, Instance
	// 1 intentionally held Ready on the prior revision.
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promoteTargetRev},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promotePriorRev},
	}

	r, _ := newReconciler(t, ir)
	promote := buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)
	g.Expect(promote(context.Background(), promoteTargetRev)).To(gomega.Succeed())

	// In-memory snapshot untouched.
	g.Expect(ir.Status.CurrentRevision).To(gomega.Equal(promotePriorRev),
		"a partitioned (staged) rollout must NOT promote CurrentRevision")
	// Persisted status untouched — no write happened.
	fresh := getFreshIR(t, r, ir)
	g.Expect(fresh.Status.CurrentRevision).To(gomega.Equal(promotePriorRev),
		"no Status().Update should have promoted CurrentRevision for a staged rollout")
}

// TestPromoteCurrentRevision_FullConvergePromotes is the positive control:
// every Instance Ready on the target revision (partition 0) → the callback
// promotes CurrentRevision to the target on both the in-memory snapshot and
// the persisted status.
func TestPromoteCurrentRevision_FullConvergePromotes(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.CurrentRevision = promotePriorRev
	ir.Status.UpdateRevision = promoteTargetRev
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promoteTargetRev},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promoteTargetRev},
	}

	r, _ := newReconciler(t, ir)
	promote := buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)
	g.Expect(promote(context.Background(), promoteTargetRev)).To(gomega.Succeed())

	g.Expect(ir.Status.CurrentRevision).To(gomega.Equal(promoteTargetRev),
		"full convergence must promote the in-memory CurrentRevision")
	fresh := getFreshIR(t, r, ir)
	g.Expect(fresh.Status.CurrentRevision).To(gomega.Equal(promoteTargetRev),
		"full convergence must persist the promoted CurrentRevision")
}

// TestPromoteCurrentRevision_RollbackOverGangSurgeWithdrawsUntilTheReplacementIsGone
// pins a rollback landing over a gang surge: every running revision names
// the update revision, yet CurrentRevision is withdrawn while the source
// or the marker is pinned to the withdrawn one, and lands once both are gone.
func TestPromoteCurrentRevision_RollbackOverGangSurgeWithdrawsUntilTheReplacementIsGone(t *testing.T) {
	g := gomega.NewWithT(t)
	surgeIdx := int32(2)
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.CurrentRevision = promotePriorRev
	ir.Status.UpdateRevision = promotePriorRev
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: promotePriorRev, Operation: &v1beta1.InstanceOperation{
			ID: "gangsurge-0", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge,
			SurgeIndex: &surgeIdx, TargetRevision: promoteTargetRev}},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promotePriorRev},
		{Index: surgeIdx, Phase: v1beta1.OMENativeInstanceCreating, TargetRevision: promoteTargetRev, Operation: &v1beta1.InstanceOperation{
			ID: "gangsurgetarget-2", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepGangSurgeTarget,
			TargetRevision: promoteTargetRev}},
	}

	r, _ := newReconciler(t, ir)
	promote := buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)
	g.Expect(promote(context.Background(), promotePriorRev)).To(gomega.Succeed())
	g.Expect(ir.Status.CurrentRevision).To(gomega.BeEmpty(),
		"a rollback over a pinned gang surge must withdraw the in-memory CurrentRevision")
	g.Expect(getFreshIR(t, r, ir).Status.CurrentRevision).To(gomega.BeEmpty(),
		"a rollback over a pinned gang surge must persist a withdrawn CurrentRevision")

	// The abandon resets the source and removes the marker; the withdrawn
	// revision lands on the next pass.
	settled := baselineIR("llama-engine", "prod", 2)
	settled.Status.CurrentRevision = ""
	settled.Status.UpdateRevision = promotePriorRev
	settled.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promotePriorRev},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promotePriorRev},
	}
	r, _ = newReconciler(t, settled)
	promote = buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, settled)
	g.Expect(promote(context.Background(), promotePriorRev)).To(gomega.Succeed())
	g.Expect(getFreshIR(t, r, settled).Status.CurrentRevision).To(gomega.Equal(promotePriorRev),
		"the starting revision lands once no row is pinned to the withdrawn one")
}

// TestPromoteCurrentRevision_HeldRevisionDoesNotLandByAttrition: every
// Instance is Ready on the pushed revision whose retry ladder holds, each
// row remembering a crash of its promoted set, the pause between crashes
// of a crash loop. The push has not landed: CurrentRevision keeps the
// prior revision, so the hold the ladder stands for keeps being reported
// and nothing reads the fleet as converged. The landing follows the
// block, not the rows: once an operator releases it the same rows land.
func TestPromoteCurrentRevision_HeldRevisionDoesNotLandByAttrition(t *testing.T) {
	g := gomega.NewWithT(t)
	readySince := metav1.NewTime(time.Unix(9000, 0))
	crashed := metav1.NewTime(readySince.Add(20 * time.Second))
	rows := []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promoteTargetRev, ReadySince: &readySince,
			LastFailure: &v1beta1.InstanceTermination{PodName: "llama-engine-0-default-0", Reason: "CrashLoopBackOff", Time: crashed}},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promoteTargetRev, ReadySince: &readySince,
			LastFailure: &v1beta1.InstanceTermination{PodName: "llama-engine-1-default-0", Reason: "CrashLoopBackOff", Time: crashed}},
	}
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.CurrentRevision = promotePriorRev
	ir.Status.UpdateRevision = promoteTargetRev
	ir.Status.InstanceStatuses = rows
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: promoteTargetRev, State: v1beta1.RetryBlockHeld, AttemptsStarted: 3, Reason: "CrashLoopBackOff"}}

	r, _ := newReconciler(t, ir)
	before := getFreshIR(t, r, ir).ResourceVersion
	promote := buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)
	g.Expect(promote(context.Background(), promoteTargetRev)).To(gomega.Succeed())
	g.Expect(ir.Status.CurrentRevision).To(gomega.Equal(promotePriorRev),
		"a revision whose ladder holds must not land while its rows read Ready between crashes")
	g.Expect(getFreshIR(t, r, ir).Status.CurrentRevision).To(gomega.Equal(promotePriorRev))
	g.Expect(getFreshIR(t, r, ir).ResourceVersion).To(gomega.Equal(before), "no write while the push has not landed")

	// The hold the ladder stands for is still what the status reports.
	fresh := getFreshIR(t, r, ir)
	hold := effectiveRolloutHold(false, nil, &fresh.Status, false, crashed.Time)
	g.Expect(hold).NotTo(gomega.BeNil(), "the Held hold must be reported while the push has not landed")
	g.Expect(hold.Gate).To(gomega.Equal(v1beta1.RolloutHoldGateHeld))

	// The operator releases the block: the pass answers the release through
	// its own retry record writer, which mirrors the committed records onto
	// the pass's copy, and the same rows land the push at the end of that
	// pass.
	release := buildMutateRetryBlock(r.statusWriter(), r.Client, ir, nil)
	g.Expect(release(context.Background(), promoteTargetRev, func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		return workloadtypes.RetryBlockRemove
	})).To(gomega.Succeed())
	g.Expect(ir.Status.RetryBlocks).To(gomega.BeEmpty(), "the release is mirrored onto the pass's copy")
	g.Expect(promote(context.Background(), promoteTargetRev)).To(gomega.Succeed())
	g.Expect(getFreshIR(t, r, ir).Status.CurrentRevision).To(gomega.Equal(promoteTargetRev),
		"once the ladder records no failure, every Instance Ready on the revision lands it")
}

// TestPromoteCurrentRevision_RollbackOntoCurrentWithdrawsIt: the spec rolled
// back onto the revision CurrentRevision already names while Instances still
// run the revision being rolled back from. Current equal to update is what
// every reader takes for "no rollout in flight", so the callback withdraws
// CurrentRevision until every Instance is Ready on the target again, and
// promotes it once they are.
func TestPromoteCurrentRevision_RollbackOntoCurrentWithdrawsIt(t *testing.T) {
	rolledBackTo, superseded := promotePriorRev, promoteTargetRev
	rolledBack := func(rows ...v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
		ir := baselineIR("llama-engine", "prod", int32(len(rows)))
		ir.Status.CurrentRevision = rolledBackTo
		ir.Status.UpdateRevision = rolledBackTo
		ir.Status.InstanceStatuses = rows
		return ir
	}

	t.Run("every Instance still on the superseded revision", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := rolledBack(
			v1beta1.OMENativeInstanceStatus{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: superseded},
			v1beta1.OMENativeInstanceStatus{Index: 1, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: superseded},
			v1beta1.OMENativeInstanceStatus{Index: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: superseded},
			v1beta1.OMENativeInstanceStatus{Index: 3, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: superseded},
		)
		r, _ := newReconciler(t, ir)
		promote := buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)
		g.Expect(promote(context.Background(), rolledBackTo)).To(gomega.Succeed())
		g.Expect(ir.Status.CurrentRevision).To(gomega.BeEmpty(),
			"a rollback onto the current revision must withdraw it while every Instance runs the superseded one")
		g.Expect(getFreshIR(t, r, ir).Status.CurrentRevision).To(gomega.BeEmpty(),
			"the withdrawal must be persisted, not only mirrored")
	})

	t.Run("the last Instance never left the target", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := rolledBack(
			v1beta1.OMENativeInstanceStatus{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: superseded},
			v1beta1.OMENativeInstanceStatus{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: superseded},
			v1beta1.OMENativeInstanceStatus{Index: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rolledBackTo},
		)
		r, _ := newReconciler(t, ir)
		promote := buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)
		g.Expect(promote(context.Background(), rolledBackTo)).To(gomega.Succeed())
		g.Expect(getFreshIR(t, r, ir).Status.CurrentRevision).To(gomega.BeEmpty(),
			"one Instance on the target does not make the fleet converged while others run the superseded revision")
	})

	t.Run("a restart on the target is not a superseded Instance", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := rolledBack(
			v1beta1.OMENativeInstanceStatus{Index: 0, Phase: v1beta1.OMENativeInstanceRestarting, RunningRevision: rolledBackTo},
			v1beta1.OMENativeInstanceStatus{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rolledBackTo},
		)
		r, _ := newReconciler(t, ir)
		before := getFreshIR(t, r, ir).ResourceVersion
		promote := buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)
		g.Expect(promote(context.Background(), rolledBackTo)).To(gomega.Succeed())
		g.Expect(getFreshIR(t, r, ir).Status.CurrentRevision).To(gomega.Equal(rolledBackTo),
			"a repair on the current revision is not a rollout; CurrentRevision stays")
		g.Expect(getFreshIR(t, r, ir).ResourceVersion).To(gomega.Equal(before), "no write on a steady fleet")
	})

	t.Run("promoted again once every Instance is back", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := rolledBack(
			v1beta1.OMENativeInstanceStatus{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rolledBackTo},
			v1beta1.OMENativeInstanceStatus{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rolledBackTo},
		)
		ir.Status.CurrentRevision = ""
		r, _ := newReconciler(t, ir)
		promote := buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)
		g.Expect(promote(context.Background(), rolledBackTo)).To(gomega.Succeed())
		g.Expect(getFreshIR(t, r, ir).Status.CurrentRevision).To(gomega.Equal(rolledBackTo),
			"the rollback reports done only once every Instance is Ready on its target")
	})
}

// TestPromoteCurrentRevision_AlreadyEqualNoWrite pins the no-op-write
// discipline: a converged IR already on the target performs ZERO writes
// (ResourceVersion unchanged), so a steady-state reconcile stays silent.
func TestPromoteCurrentRevision_AlreadyEqualNoWrite(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.CurrentRevision = promoteTargetRev
	ir.Status.UpdateRevision = promoteTargetRev
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promoteTargetRev},
	}

	r, _ := newReconciler(t, ir)
	before := getFreshIR(t, r, ir).ResourceVersion

	promote := buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)
	g.Expect(promote(context.Background(), promoteTargetRev)).To(gomega.Succeed())

	after := getFreshIR(t, r, ir).ResourceVersion
	g.Expect(after).To(gomega.Equal(before),
		"an already-converged IR must perform no Status().Update (ResourceVersion unchanged)")
}

// TestPromoteCurrentRevision_UsesAuthoritativeStatusAfterLifecycleWrite keeps
// a stale Ready cache view from racing a lifecycle status commit.
func TestPromoteCurrentRevision_UsesAuthoritativeStatusAfterLifecycleWrite(t *testing.T) {
	g := gomega.NewWithT(t)
	stale := baselineIR("llama-engine", "prod", 1)
	stale.Status.CurrentRevision = promotePriorRev
	stale.Status.UpdateRevision = promoteTargetRev
	stale.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promoteTargetRev,
	}}
	liveObject := stale.DeepCopy()
	liveObject.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceDeleting

	live, writes := newCountingStatusClient(t, 0, liveObject)
	staleReader, _ := newCountingStatusClient(t, 0, stale.DeepCopy())
	writer := &staleReadingClient{Client: live, reader: staleReader}

	promote := buildPromoteCurrentRevision(testStatusWriter(writer), live, live, stale)
	g.Expect(promote(context.Background(), promoteTargetRev)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(0),
		"a stale Ready cache view must not promote across a committed lifecycle transition")

	persisted := &v1beta1.InferenceReplica{}
	g.Expect(live.Get(context.Background(), types.NamespacedName{Name: stale.Name, Namespace: stale.Namespace}, persisted)).To(gomega.Succeed())
	g.Expect(persisted.Status.CurrentRevision).To(gomega.Equal(promotePriorRev))
	g.Expect(stale.Status.CurrentRevision).To(gomega.Equal(promotePriorRev))
}

// TestPromoteCurrentRevision_SameNameReplacementAborts: a copy whose rows
// call for a promotion over a replica that was deleted and created again
// under the same name writes nothing on the new object and says so.
func TestPromoteCurrentRevision_SameNameReplacementAborts(t *testing.T) {
	g := gomega.NewWithT(t)
	stale := baselineIR("llama-engine", "prod", 1)
	stale.Status.CurrentRevision = promotePriorRev
	stale.Status.UpdateRevision = promoteTargetRev
	stale.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promoteTargetRev,
	}}

	replacement := stale.DeepCopy()
	replacement.UID = types.UID("replacement-uid")
	live, writes := newCountingStatusClient(t, 0, replacement)

	promote := buildPromoteCurrentRevision(testStatusWriter(live), live, live, stale)
	err := promote(context.Background(), promoteTargetRev)
	g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())
	g.Expect(*writes).To(gomega.Equal(0))

	persisted := &v1beta1.InferenceReplica{}
	g.Expect(live.Get(context.Background(), types.NamespacedName{Name: stale.Name, Namespace: stale.Namespace}, persisted)).To(gomega.Succeed())
	g.Expect(persisted.UID).To(gomega.Equal(replacement.UID))
	g.Expect(persisted.Status.CurrentRevision).To(gomega.Equal(promotePriorRev))
}

// TestPromoteCurrentRevision_GenerationChangeAborts locks in the promotion's
// precondition: a spec that changed in something the pass read (here the
// replica count) since the pass planned refuses the write.
func TestPromoteCurrentRevision_GenerationChangeAborts(t *testing.T) {
	g := gomega.NewWithT(t)
	stale := baselineIR("llama-engine", "prod", 1)
	stale.Status.CurrentRevision = promotePriorRev
	stale.Status.UpdateRevision = promoteTargetRev
	stale.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promoteTargetRev,
	}}

	liveObject := stale.DeepCopy()
	liveObject.Generation++
	liveObject.Spec.Replicas = ptr.To(int32(2))
	live, writes := newCountingStatusClient(t, 0, liveObject)

	promote := buildPromoteCurrentRevision(testStatusWriter(live), live, live, stale)
	err := promote(context.Background(), promoteTargetRev)
	g.Expect(errors.Is(err, workloadtypes.ErrStatusMutationPrecondition)).To(gomega.BeTrue())
	g.Expect(*writes).To(gomega.Equal(0))
	g.Expect(stale.Status.CurrentRevision).To(gomega.Equal(promotePriorRev))

	persisted := &v1beta1.InferenceReplica{}
	g.Expect(live.Get(context.Background(), types.NamespacedName{Name: stale.Name, Namespace: stale.Namespace}, persisted)).To(gomega.Succeed())
	g.Expect(persisted.Generation).To(gomega.Equal(liveObject.Generation))
	g.Expect(persisted.Status.CurrentRevision).To(gomega.Equal(promotePriorRev))
}

// TestPromoteCurrentRevision_ExcludedAnnotationValueChangeLands locks in the
// other side of the precondition: a generation that moved for the value of
// an annotation the revision leaves out changed nothing the pass read, so
// the promotion lands on the live generation.
func TestPromoteCurrentRevision_ExcludedAnnotationValueChangeLands(t *testing.T) {
	g := gomega.NewWithT(t)
	const key = "editor.example.com/write-counter"
	stale := baselineIR("llama-engine", "prod", 1)
	stale.Annotations[constants.RevisionExcludedAnnotationKeysAnnotationKey] = key
	stale.Spec.Runners[0].Template.Annotations = map[string]string{key: "1"}
	stale.Status.CurrentRevision = promotePriorRev
	stale.Status.UpdateRevision = promoteTargetRev
	stale.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promoteTargetRev,
	}}

	liveObject := stale.DeepCopy()
	liveObject.Generation++
	liveObject.Spec.Runners[0].Template.Annotations[key] = "2"
	live, writes := newCountingStatusClient(t, 0, liveObject)

	promote := buildPromoteCurrentRevision(testStatusWriter(live), live, live, stale)
	g.Expect(promote(context.Background(), promoteTargetRev)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(1))
	g.Expect(stale.Status.CurrentRevision).To(gomega.Equal(promoteTargetRev))

	persisted := &v1beta1.InferenceReplica{}
	g.Expect(live.Get(context.Background(), types.NamespacedName{Name: stale.Name, Namespace: stale.Namespace}, persisted)).To(gomega.Succeed())
	g.Expect(persisted.Status.CurrentRevision).To(gomega.Equal(promoteTargetRev))
}

// TestRecordUpdateRevision_WritesTheRevisionPairAsOnePair pins the record
// write of the spec target as a writer of both halves of the revision pair:
// the current revision is recomputed from the fresh rows in the same write,
// so no status at rest reads current equal to update while an Instance is
// pinned to, or runs, another revision. A forward roll keeps the recorded
// current; a rollback onto it over a pinned surge withdraws it; a rollback
// no Instance ever left keeps it; a target already recorded writes nothing.
func TestRecordUpdateRevision_WritesTheRevisionPairAsOnePair(t *testing.T) {
	pinnedSource := func(target string) v1beta1.OMENativeInstanceStatus {
		return v1beta1.OMENativeInstanceStatus{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: promotePriorRev,
			Operation: &v1beta1.InstanceOperation{ID: "surge-0", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: target}}
	}
	readyOn := func(index int32, rev string) v1beta1.OMENativeInstanceStatus {
		return v1beta1.OMENativeInstanceStatus{Index: index, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rev}
	}
	withPair := func(current, update string, rows ...v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
		ir := baselineIR("llama-engine", "prod", 2)
		ir.Status.CurrentRevision = current
		ir.Status.UpdateRevision = update
		ir.Status.InstanceStatuses = rows
		return ir
	}
	expectPair := func(t *testing.T, r *Reconciler, ir *v1beta1.InferenceReplica, current, update string) {
		t.Helper()
		g := gomega.NewWithT(t)
		fresh := getFreshIR(t, r, ir)
		g.Expect(fresh.Status.UpdateRevision).To(gomega.Equal(update), "the stored update revision")
		g.Expect(fresh.Status.CurrentRevision).To(gomega.Equal(current), "the stored current revision")
		g.Expect(ir.Status.UpdateRevision).To(gomega.Equal(update), "the in-memory update revision")
		g.Expect(ir.Status.CurrentRevision).To(gomega.Equal(current), "the in-memory current revision")
	}

	t.Run("a rollback onto the current revision over a pinned surge withdraws it in the same write", func(t *testing.T) {
		ir := withPair(promotePriorRev, promoteTargetRev, pinnedSource(promoteTargetRev), readyOn(1, promotePriorRev))
		r, _ := newReconciler(t, ir)
		record := buildRecordUpdateRevision(r.statusWriter(), r.Client, r.Client, ir, workloadtypes.ComponentPlan{}, nil)
		gomega.NewWithT(t).Expect(record(context.Background(), promotePriorRev)).To(gomega.Succeed())
		expectPair(t, r, ir, "", promotePriorRev)
	})

	t.Run("a rollback over a pinned gang surge withdraws it in the same write", func(t *testing.T) {
		surgeIdx := int32(2)
		source := pinnedSource(promoteTargetRev)
		source.Operation.SurgeIndex = &surgeIdx
		marker := v1beta1.OMENativeInstanceStatus{Index: surgeIdx, Phase: v1beta1.OMENativeInstanceCreating, TargetRevision: promoteTargetRev,
			Operation: &v1beta1.InstanceOperation{ID: "gangsurgetarget-2", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepGangSurgeTarget, TargetRevision: promoteTargetRev}}
		ir := withPair(promotePriorRev, promoteTargetRev, source, readyOn(1, promotePriorRev), marker)
		r, _ := newReconciler(t, ir)
		record := buildRecordUpdateRevision(r.statusWriter(), r.Client, r.Client, ir, workloadtypes.ComponentPlan{}, nil)
		gomega.NewWithT(t).Expect(record(context.Background(), promotePriorRev)).To(gomega.Succeed())
		expectPair(t, r, ir, "", promotePriorRev)
	})

	t.Run("a forward roll keeps the recorded current revision", func(t *testing.T) {
		ir := withPair(promotePriorRev, promotePriorRev, readyOn(0, promotePriorRev), readyOn(1, promotePriorRev))
		r, _ := newReconciler(t, ir)
		record := buildRecordUpdateRevision(r.statusWriter(), r.Client, r.Client, ir, workloadtypes.ComponentPlan{}, nil)
		gomega.NewWithT(t).Expect(record(context.Background(), promoteTargetRev)).To(gomega.Succeed())
		expectPair(t, r, ir, promotePriorRev, promoteTargetRev)
	})

	t.Run("a rollback no Instance ever left keeps the current revision", func(t *testing.T) {
		ir := withPair(promotePriorRev, promoteTargetRev, readyOn(0, promotePriorRev), readyOn(1, promotePriorRev))
		r, _ := newReconciler(t, ir)
		record := buildRecordUpdateRevision(r.statusWriter(), r.Client, r.Client, ir, workloadtypes.ComponentPlan{}, nil)
		gomega.NewWithT(t).Expect(record(context.Background(), promotePriorRev)).To(gomega.Succeed())
		expectPair(t, r, ir, promotePriorRev, promotePriorRev)
	})

	t.Run("a target already recorded writes nothing", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := withPair(promotePriorRev, promotePriorRev, pinnedSource(promoteTargetRev), readyOn(1, promotePriorRev))
		r, _ := newReconciler(t, ir)
		before := getFreshIR(t, r, ir).ResourceVersion
		record := buildRecordUpdateRevision(r.statusWriter(), r.Client, r.Client, ir, workloadtypes.ComponentPlan{}, nil)
		g.Expect(record(context.Background(), promotePriorRev)).To(gomega.Succeed())
		g.Expect(getFreshIR(t, r, ir).ResourceVersion).To(gomega.Equal(before), "the record is not the per-pass rollup; an unchanged target writes nothing")
	})
}

// TestBuildMutateRetryBlock_PersistCreatesBlock pins the Persist path:
// the closure creates the status entry for a previously-absent target
// revision, the write lands on the apiserver (proven by a re-read from
// the fake client, not the in-memory IR), and the committed slice is
// mirrored back onto the caller's in-memory IR so later ops in the same
// pass observe the post-write state.
func TestBuildMutateRetryBlock_PersistCreatesBlock(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	r, c := newReconciler(t, ir)

	mutate := buildMutateRetryBlock(r.statusWriter(), r.Client, ir, nil)
	g.Expect(mutate(context.Background(), "rev-a", func(b *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		g.Expect(b.TargetRevision).To(gomega.Equal("rev-a"),
			"an absent block must be handed to the callback as a zero block with TargetRevision set")
		b.State = workloadtypes.RetryBlockBackoff
		b.AttemptsStarted = 1
		b.NextRetryAt = mt(10, 1)
		b.FirstFailureAt = mt(10, 0)
		b.LastFailureAt = mt(10, 0)
		b.Reason = "ImagePullBackOff"
		return workloadtypes.RetryBlockPersist
	})).To(gomega.Succeed())

	// Persistence proof: re-read from the fake client.
	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.RetryBlocks).To(gomega.HaveLen(1))
	b := got.Status.RetryBlocks[0]
	g.Expect(b.TargetRevision).To(gomega.Equal("rev-a"))
	g.Expect(b.State).To(gomega.Equal(v1beta1.RetryBlockBackoff))
	g.Expect(b.AttemptsStarted).To(gomega.Equal(int32(1)))
	g.Expect(b.NextRetryAt).To(gomega.Equal(mt(10, 1)))
	g.Expect(b.FirstFailureAt).To(gomega.Equal(mt(10, 0)))
	g.Expect(b.LastFailureAt).To(gomega.Equal(mt(10, 0)))
	g.Expect(b.Reason).To(gomega.Equal("ImagePullBackOff"))

	// In-memory mirror: the caller's IR snapshot observes the same state.
	g.Expect(ir.Status.RetryBlocks).To(gomega.Equal(got.Status.RetryBlocks),
		"the committed RetryBlocks must be mirrored back onto the in-memory IR")
}

func TestRetryRecordWritesKeepInstanceRows(t *testing.T) {
	for _, tc := range []struct {
		name       string
		action     workloadtypes.RetryBlockDisposition
		wantBlocks int
	}{
		{"save", workloadtypes.RetryBlockPersist, 1},
		{"remove", workloadtypes.RetryBlockRemove, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			ir := decodeFixtureIR()
			revision := ir.Status.UpdateRevision
			ir.Status.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: revision, State: v1beta1.RetryBlockHeld, AttemptsStarted: 1}}
			r, _ := newColumnarReconciler(t, columnarTwin(t, ir))
			write := buildMutateRetryBlock(r.statusWriter(), r.liveReader(), ir.DeepCopy(), nil)
			err := write(t.Context(), revision, func(block *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
				block.AttemptsStarted++
				return tc.action
			})
			g.Expect(err).To(gomega.Succeed())

			got := &v1beta1.InferenceReplica{}
			_, err = irstatus.GetDecoded(t.Context(), r.liveReader(), client.ObjectKeyFromObject(ir), got)
			g.Expect(err).To(gomega.Succeed())
			g.Expect(got.Status.RetryBlocks).To(gomega.HaveLen(tc.wantBlocks))
			if tc.wantBlocks == 1 {
				g.Expect(got.Status.RetryBlocks[0].AttemptsStarted).To(gomega.Equal(int32(2)))
			}
			if diff := cmp.Diff(ir.Status.InstanceStatuses, got.Status.InstanceStatuses); diff != "" {
				t.Errorf("instance rows differ after the retry record write (-want +got)\n%s", diff)
			}
		})
	}
}

// TestBuildMutateRetryBlock_RemoveDeletes pins the success-prune path:
// Remove deletes the entry from the persisted status and the mirror.
// Removing an absent block is a clean no-op with zero writes.
func TestBuildMutateRetryBlock_RemoveDeletes(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{
		{TargetRevision: "rev-a", State: v1beta1.RetryBlockBackoff, AttemptsStarted: 1, LastFailureAt: mt(10, 0)},
		{TargetRevision: "rev-b", State: v1beta1.RetryBlockHeld, AttemptsStarted: 3, LastFailureAt: mt(11, 0)},
	}
	r, c := newReconciler(t, ir)
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}

	mutate := buildMutateRetryBlock(r.statusWriter(), r.Client, ir, nil)
	g.Expect(mutate(context.Background(), "rev-a", func(_ *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		return workloadtypes.RetryBlockRemove
	})).To(gomega.Succeed())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.Status.RetryBlocks).To(gomega.HaveLen(1))
	g.Expect(got.Status.RetryBlocks[0].TargetRevision).To(gomega.Equal("rev-b"),
		"only the removed revision's block may disappear")
	g.Expect(ir.Status.RetryBlocks).To(gomega.Equal(got.Status.RetryBlocks))

	// Remove of an absent block: no write (ResourceVersion stable).
	rvBefore := got.ResourceVersion
	g.Expect(mutate(context.Background(), "rev-gone", func(_ *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		return workloadtypes.RetryBlockRemove
	})).To(gomega.Succeed())
	after := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, after)).To(gomega.Succeed())
	g.Expect(after.ResourceVersion).To(gomega.Equal(rvBefore),
		"removing an absent block must perform zero writes")
}

// TestBuildMutateRetryBlock_UnchangedWritesNothing pins the no-op
// short-circuit: a callback returning Unchanged must not touch the
// apiserver (ResourceVersion stable).
func TestBuildMutateRetryBlock_UnchangedWritesNothing(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{
		{TargetRevision: "rev-a", State: v1beta1.RetryBlockBackoff, AttemptsStarted: 1},
	}
	r, c := newReconciler(t, ir)
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}

	before := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, before)).To(gomega.Succeed())

	mutate := buildMutateRetryBlock(r.statusWriter(), r.Client, ir, nil)
	g.Expect(mutate(context.Background(), "rev-a", func(b *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		// Even a callback that scribbles on the block writes nothing when
		// it reports Unchanged.
		b.Reason = "scratch"
		return workloadtypes.RetryBlockUnchanged
	})).To(gomega.Succeed())

	after := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, after)).To(gomega.Succeed())
	g.Expect(after.ResourceVersion).To(gomega.Equal(before.ResourceVersion),
		"Unchanged must perform zero writes")
	g.Expect(after.Status.RetryBlocks[0].Reason).To(gomega.BeEmpty())
}

func TestBuildMutateRetryBlock_SameNameReplacementAborts(t *testing.T) {
	g := gomega.NewWithT(t)
	original := baselineIR("llama-engine", "prod", 1)
	replacement := original.DeepCopy()
	replacement.UID = "replacement-uid"
	replacement.Status.RetryBlocks = []v1beta1.RetryBlock{{
		TargetRevision: "rev-a", State: v1beta1.RetryBlockHeld, AttemptsStarted: 2,
	}}
	r, c := newReconciler(t, replacement)
	called := false

	mutate := buildMutateRetryBlock(r.statusWriter(), r.Client, original, nil)
	err := mutate(context.Background(), "rev-a", func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		called = true
		return workloadtypes.RetryBlockRemove
	})
	g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())
	g.Expect(called).To(gomega.BeFalse())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: replacement.Name, Namespace: replacement.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.RetryBlocks).To(gomega.Equal(replacement.Status.RetryBlocks))
}

// TestBuildMutateRetryBlock_RetentionPrunesOldest pins the retention
// rule: historical blocks (TargetRevision != Status.UpdateRevision) are
// capped at the configured retryBlockHistoryLimit, pruned oldest-first by
// LastFailureAt with nil LastFailureAt sorting oldest — while the block
// for the CURRENT UpdateRevision is NEVER pruned, even when it is the
// oldest block in the list.
func TestBuildMutateRetryBlock_RetentionPrunesOldest(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	// The current-target block is the OLDEST (nil LastFailureAt) — the
	// strongest form of the never-pruned guarantee.
	ir.Status.UpdateRevision = "rev-current"
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{
		{TargetRevision: "rev-current", State: v1beta1.RetryBlockBackoff, AttemptsStarted: 1},
		{TargetRevision: "rev-old-nil", State: v1beta1.RetryBlockHeld, AttemptsStarted: 3},
		{TargetRevision: "rev-old-1", State: v1beta1.RetryBlockHeld, AttemptsStarted: 3, LastFailureAt: mt(9, 0)},
		{TargetRevision: "rev-old-2", State: v1beta1.RetryBlockHeld, AttemptsStarted: 3, LastFailureAt: mt(10, 0)},
	}
	r, c := newReconciler(t, ir)

	// Persisting a 4th historical block pushes the historical count to 4
	// (> the configured cap of 3): the oldest historical — rev-old-nil,
	// nil LastFailureAt — must be pruned; rev-current must survive
	// despite being older than everything else.
	mutate := buildMutateRetryBlock(r.statusWriter(), r.Client, ir, ptr.To(int32(3)))
	g.Expect(mutate(context.Background(), "rev-old-3", func(b *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		b.State = workloadtypes.RetryBlockHeld
		b.AttemptsStarted = 3
		b.LastFailureAt = mt(11, 0)
		return workloadtypes.RetryBlockPersist
	})).To(gomega.Succeed())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	var revs []string
	for _, b := range got.Status.RetryBlocks {
		revs = append(revs, b.TargetRevision)
	}
	g.Expect(revs).To(gomega.ConsistOf("rev-current", "rev-old-1", "rev-old-2", "rev-old-3"),
		"nil-LastFailureAt historical block prunes first; the UpdateRevision block survives even as the oldest")
	g.Expect(ir.Status.RetryBlocks).To(gomega.Equal(got.Status.RetryBlocks),
		"the pruned slice must be mirrored back onto the in-memory IR")
}

// TestBuildMutateRetryBlock_UnconfiguredRetentionKeepsHistory pins the
// unset path: with no operator-configured history limit every
// historical block survives, rather than being pruned to a depth the
// binary picked.
func TestBuildMutateRetryBlock_UnconfiguredRetentionKeepsHistory(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.UpdateRevision = "rev-current"
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{
		{TargetRevision: "rev-current", State: v1beta1.RetryBlockBackoff, AttemptsStarted: 1},
		{TargetRevision: "rev-old-nil", State: v1beta1.RetryBlockHeld, AttemptsStarted: 3},
		{TargetRevision: "rev-old-1", State: v1beta1.RetryBlockHeld, AttemptsStarted: 3, LastFailureAt: mt(9, 0)},
		{TargetRevision: "rev-old-2", State: v1beta1.RetryBlockHeld, AttemptsStarted: 3, LastFailureAt: mt(10, 0)},
	}
	r, c := newReconciler(t, ir)

	mutate := buildMutateRetryBlock(r.statusWriter(), r.Client, ir, nil)
	g.Expect(mutate(context.Background(), "rev-old-3", func(b *workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		b.State = workloadtypes.RetryBlockHeld
		b.AttemptsStarted = 3
		b.LastFailureAt = mt(11, 0)
		return workloadtypes.RetryBlockPersist
	})).To(gomega.Succeed())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	var revs []string
	for _, b := range got.Status.RetryBlocks {
		revs = append(revs, b.TargetRevision)
	}
	g.Expect(revs).To(gomega.ConsistOf("rev-current", "rev-old-nil", "rev-old-1", "rev-old-2", "rev-old-3"),
		"no configured history limit must prune nothing")
}

// TestRetryBlocksFromIR_RoundTrip pins the observed-state mirror:
// observedFromIR converts IR.Status.RetryBlocks field-for-field onto the
// workload shape, and the v1beta1 -> workload -> v1beta1 round-trip is
// the identity (so the RMW closure cannot lose fields in conversion).
func TestRetryBlocksFromIR_RoundTrip(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	in := []v1beta1.RetryBlock{
		{
			TargetRevision:  "rev-a",
			State:           v1beta1.RetryBlockBackoff,
			AttemptsStarted: 2,
			NextRetryAt:     mt(10, 4),
			FirstFailureAt:  mt(10, 0),
			LastFailureAt:   mt(10, 2),
			Reason:          "CrashLoopBackOff",
		},
		{TargetRevision: "rev-b", State: v1beta1.RetryBlockHeld, AttemptsStarted: 3},
	}
	ir.Status.RetryBlocks = in

	observed := observedFromIR(ir)
	g.Expect(observed.RetryBlocks).To(gomega.HaveLen(2))
	w := observed.RetryBlocks[0]
	g.Expect(w.TargetRevision).To(gomega.Equal("rev-a"))
	g.Expect(w.State).To(gomega.Equal(workloadtypes.RetryBlockBackoff))
	g.Expect(w.AttemptsStarted).To(gomega.Equal(int32(2)))
	g.Expect(w.NextRetryAt).To(gomega.Equal(mt(10, 4)))
	g.Expect(w.FirstFailureAt).To(gomega.Equal(mt(10, 0)))
	g.Expect(w.LastFailureAt).To(gomega.Equal(mt(10, 2)))
	g.Expect(w.Reason).To(gomega.Equal("CrashLoopBackOff"))

	// Pointer safety: the mirror must not alias the IR's timestamps.
	g.Expect(w.NextRetryAt).NotTo(gomega.BeIdenticalTo(in[0].NextRetryAt))

	// Round-trip identity.
	for i := range observed.RetryBlocks {
		g.Expect(retryBlockFromWorkload(observed.RetryBlocks[i])).To(gomega.Equal(in[i]))
	}
}

func TestPlacementSurgeGate(t *testing.T) {
	policy := &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a", PauseSurge: true}
	released := policy.DeepCopy()
	released.PauseSurge = false
	for _, tt := range []struct {
		name       string
		policy     *v1beta1.PlacementExecutionPolicy
		strategy   workloadtypes.UpdateStrategyType
		sequential bool
		wantNil    bool
		wantPause  bool
		wantAllow  bool
		wantGate   workloadtypes.RolloutHoldGate
	}{
		{name: "local preserves nil gate", wantNil: true},
		{name: "placement holds surge", policy: policy, strategy: workloadtypes.UpdateStrategySurgeThenDrain, wantPause: true, wantGate: workloadtypes.RolloutHoldGateBudget},
		{name: "placement allows recreate", policy: policy, strategy: workloadtypes.UpdateStrategyRecreatePod, wantPause: true, wantAllow: true},
		{name: "placement release permits surge", policy: released, strategy: workloadtypes.UpdateStrategySurgeThenDrain, wantAllow: true},
		{name: "malformed policy holds surge", policy: &v1beta1.PlacementExecutionPolicy{}, strategy: workloadtypes.UpdateStrategySurgeThenDrain, wantPause: true, wantGate: workloadtypes.RolloutHoldGateBudget},
		{name: "release preserves sequential gate", policy: released, strategy: workloadtypes.UpdateStrategySurgeThenDrain, sequential: true, wantGate: workloadtypes.RolloutHoldGateSequential},
	} {
		t.Run(tt.name, func(t *testing.T) {
			engine := mkIR(v1beta1.EngineComponent, 1)
			decoder := mkIR(v1beta1.DecoderComponent, 1)
			for _, ir := range []*v1beta1.InferenceReplica{engine, decoder} {
				ir.Generation, ir.Status.ObservedGeneration = 1, 1
				setParentGenStamp(ir, 1)
			}
			engine.Spec.PlacementExecution = tt.policy.DeepCopy()
			r, _ := newReconciler(t, engine, decoder)
			var parent *v1beta1.InferenceService
			if tt.sequential {
				parent = mkSequentialParent()
			}
			before := engine.DeepCopy()
			input := r.buildReconcileInput(context.Background(), engine, engine.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
			r.wireCoordinationGates(context.Background(), &input, engine, parent, coordination.GroupDefaults{}, specTargetRevision(engine))
			if diff := cmp.Diff(tt.wantPause, input.PauseNewSurge); diff != "" {
				t.Errorf("migration pause (-want +got):\n%s", diff)
			}
			if (input.UpdateGate == nil) != tt.wantNil {
				t.Fatalf("nil gate = %t, want %t", input.UpdateGate == nil, tt.wantNil)
			}
			if input.UpdateGate != nil {
				allowed, gate, reason := input.UpdateGate(0, "", tt.strategy, workloadtypes.InFlightStarts{})
				if diff := cmp.Diff(tt.wantAllow, allowed); diff != "" {
					t.Errorf("allowed (-want +got):\n%s; reason: %s", diff, reason)
				}
				if diff := cmp.Diff(tt.wantGate, gate); diff != "" {
					t.Errorf("gate (-want +got):\n%s", diff)
				}
			}
			if diff := cmp.Diff(before, engine); diff != "" {
				t.Errorf("IR mutated (-want +got):\n%s", diff)
			}
		})
	}
}

func TestZeroFloorWorkloadProjection(t *testing.T) {
	for _, tt := range []struct {
		name      string
		requested *int32
		edit      func(*v1beta1.InferenceReplica)
		want      int32
	}{
		{name: "accepted zero", requested: ptr.To[int32](0)},
		{name: "external growth", requested: ptr.To[int32](3), want: 3},
		{name: "unresolved request", want: 1},
		{name: "negative request", requested: ptr.To[int32](-1), want: 1},
		{name: "local zero uses local policy", requested: ptr.To[int32](0), want: 1, edit: func(ir *v1beta1.InferenceReplica) { ir.Spec.PlacementExecution = nil }},
		{name: "positive contract uses existing policy", requested: ptr.To[int32](0), want: 1, edit: func(ir *v1beta1.InferenceReplica) { ir.Spec.PlacementExecution.ReplicaFloors[0].Replicas = 2 }},
		{name: "unbound component", requested: ptr.To[int32](0), want: 1, edit: func(ir *v1beta1.InferenceReplica) { ir.Spec.Component = v1beta1.DecoderComponent }},
		{name: "invalid authority", requested: ptr.To[int32](0), want: 1, edit: func(ir *v1beta1.InferenceReplica) { ir.Spec.PlacementExecution.SourceUID = "" }},
		{name: "paused zero cannot authorize projection", requested: ptr.To[int32](0), want: 1, edit: func(ir *v1beta1.InferenceReplica) { ir.Spec.PlacementExecution.PauseSurge = true }},
		{name: "independent zero router", requested: ptr.To[int32](0), edit: func(ir *v1beta1.InferenceReplica) {
			ir.Spec.Component = v1beta1.RouterComponent
			ir.Spec.PlacementExecution.ReplicaFloors = []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 2}, {Component: v1beta1.RouterComponent}}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ir := &v1beta1.InferenceReplica{Spec: v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent, Replicas: tt.requested,
				PlacementExecution: &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a",
					ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent}}}}}
			if tt.edit != nil {
				tt.edit(ir)
			}
			desired := desiredFromIR(ir, ir.Spec.Runners)
			if diff := cmp.Diff(tt.want, desired.Replicas); diff != "" {
				t.Fatal(diff)
			}
			plan, err := workload.BuildPlan(v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), desired, workloadtypes.WorkloadObservedState{})
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.want, plan.Replicas); diff != "" {
				t.Fatalf("workload count: %s", diff)
			}
		})
	}
}

func TestPlacementReplicaLimit(t *testing.T) {
	for _, tt := range []struct {
		name         string
		limit        *int32
		pause, local bool
		invalid      bool
		want         int32
		wantErr      bool
	}{
		{name: "paused autoscaler growth is deferred", limit: ptr.To[int32](2), pause: true, want: 2},
		{name: "released autoscaler request takes effect", limit: ptr.To[int32](2), want: 5},
		{name: "ordinary local ignores limit", limit: ptr.To[int32](2), local: true, want: 5},
		{name: "unused limit does not force growth", limit: ptr.To[int32](8), pause: true, want: 5},
		{name: "missing limit cannot acknowledge pause", pause: true, wantErr: true},
		{name: "zero limit cannot use replica fallback", limit: ptr.To[int32](0), pause: true, wantErr: true},
		{name: "negative limit cannot execute", limit: ptr.To[int32](-1), pause: true, wantErr: true},
		{name: "invalid authority cannot acknowledge pause", limit: ptr.To[int32](2), pause: true, invalid: true, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ir := &v1beta1.InferenceReplica{Spec: v1beta1.InferenceReplicaSpec{
				Replicas: ptr.To[int32](5), PlacementReplicaLimit: tt.limit,
				PlacementExecution: &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a", PauseSurge: tt.pause},
			}}
			if tt.local {
				ir.Spec.PlacementExecution = nil
			}
			if tt.invalid {
				ir.Spec.PlacementExecution.PlanID = ""
			}
			before := ir.DeepCopy()
			err := validatePlacementReplicaLimit(ir)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("%s: %v", diff, err)
			}
			if !tt.wantErr {
				if diff := cmp.Diff(tt.want, desiredFromIR(ir, ir.Spec.Runners).Replicas); diff != "" {
					t.Error(diff)
				}
			}
			if diff := cmp.Diff(before, ir); diff != "" {
				t.Errorf("scale request mutated:\n%s", diff)
			}
		})
	}
}

func TestStandaloneReplicaDerivesNamesFromItsOwnName(t *testing.T) {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "team-a"},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}

	key := buildKey(ir)
	if key.OwnerName != "pool-a" {
		t.Fatalf("Key.OwnerName = %q, want pool-a", key.OwnerName)
	}

	svc := buildHeadlessServiceSpec(ir)
	if svc.Name != "pool-a-engine-headless" {
		t.Fatalf("headless Service name = %q, want pool-a-engine-headless", svc.Name)
	}
	if got := svc.Selector[constants.InferenceServicePodLabelKey]; got != "pool-a" {
		t.Fatalf("headless Service selector = %q, want pool-a", got)
	}

	rk := irRevisionKey(ir)
	if rk.Name != "pool-a-engine" {
		t.Fatalf("revision key name = %q, want pool-a-engine", rk.Name)
	}
	if got := rk.Labels[constants.InferenceServicePodLabelKey]; got != "pool-a" {
		t.Fatalf("revision key label = %q, want pool-a", got)
	}
}

// The per-Component headless Service is peer discovery for distributed
// init, so it selects every pod of the Component, workers included; only
// routing Services narrow to the leader.
func TestHeadlessServiceSelectsEveryPodOfTheComponent(t *testing.T) {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "svc-engine", Namespace: "team-a"},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: "svc"},
			Component: v1beta1.EngineComponent,
		},
	}
	svc := buildHeadlessServiceSpec(ir)
	for _, key := range []string{query.LabelRunner, query.LabelPodOrdinal} {
		if _, ok := svc.Selector[key]; ok {
			t.Errorf("headless Service selector must not include %s: %v", key, svc.Selector)
		}
	}
	selector := labels.SelectorFromSet(svc.Selector)
	for _, runner := range []string{workloadtypes.RunnerLeader, workloadtypes.RunnerWorker, workloadtypes.RunnerDefault} {
		pod := labels.Set{
			constants.InferenceServicePodLabelKey: "svc",
			constants.OMEComponentLabel:           string(v1beta1.EngineComponent),
			query.LabelManagedBy:                  query.ManagedByOMENative,
			query.LabelRunner:                     runner,
			query.LabelPodOrdinal:                 "1",
		}
		if !selector.Matches(pod) {
			t.Errorf("headless Service must select %s pods: selector=%v", runner, svc.Selector)
		}
	}
}

func TestProjectedReplicaDerivesNamesFromItsParent(t *testing.T) {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "svc-engine", Namespace: "team-a"},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: "svc"},
			Component: v1beta1.EngineComponent,
		},
	}
	if key := buildKey(ir); key.OwnerName != "svc" {
		t.Fatalf("Key.OwnerName = %q, want svc", key.OwnerName)
	}
	if svc := buildHeadlessServiceSpec(ir); svc.Name != "svc-engine-headless" {
		t.Fatalf("headless Service name = %q, want svc-engine-headless", svc.Name)
	}
	if rk := irRevisionKey(ir); rk.Name != "svc-engine" {
		t.Fatalf("revision key name = %q, want svc-engine", rk.Name)
	}
}

// TestComposedFieldsAnnotationIsHashNeutral locks that the composed-fields
// annotation, which the referencing InferenceService writes on the replica
// object, never mints a revision in either replica form: a runners-based
// replica takes its pod-template metadata from its runners, and a
// refs-based replica, whose render inherits its object annotations, excludes
// every one of them from the hash.
func TestComposedFieldsAnnotationIsHashNeutral(t *testing.T) {
	const held = "svc:paused"

	t.Run("runners-based", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := baselineIR("pool-a", "team-a", 3)
		ir.OwnerReferences, ir.Spec.ParentRef, ir.Annotations = nil, nil, nil
		plain := desiredFromIR(ir, ir.Spec.Runners)

		annotated := ir.DeepCopy()
		annotated.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: held}
		withHolding := desiredFromIR(annotated, annotated.Spec.Runners)
		g.Expect(withHolding.PodTemplateObjectMeta).To(gomega.Equal(plain.PodTemplateObjectMeta),
			"the annotation on the replica object must not reach the pod template")

		plainHash, _, err := (&Reconciler{}).revisionHash(ir, workloadtypes.ReconcileInput{DesiredSpec: plain}, nil, "scope-uid")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		heldHash, _, err := (&Reconciler{}).revisionHash(annotated, workloadtypes.ReconcileInput{DesiredSpec: withHolding}, nil, "scope-uid")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(heldHash).To(gomega.Equal(plainHash), "the annotation must not move the revision hash")
	})

	t.Run("refs-based", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := refsReplica()
		ir.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: held}
		excluded := hashExcludedAnnotationKeys(ir)
		g.Expect(excluded).To(gomega.HaveKey(constants.InferenceReplicaComposedFieldsAnnotationKey))

		inherited := &metav1.ObjectMeta{Annotations: map[string]string{
			constants.InferenceReplicaComposedFieldsAnnotationKey: held,
			"ome.io/declared": "1",
		}}
		g.Expect(v1beta1convert.StripExcludedAnnotations(inherited, excluded).Annotations).To(gomega.Equal(map[string]string{"ome.io/declared": "1"}),
			"the inherited annotation is stripped before hashing while declared template annotations stay")
	})
}

// TestPromoteCurrentRevision_WithdrawalIsRecordedUntilEveryInstanceIsBack:
// the rollup write that withdraws the current revision raises the
// CurrentRevisionWithdrawn condition beside the empty current; while an
// Instance is off the revision nothing changes; the write that restores
// the current revision once every Instance is back on it, Ready or not,
// removes the condition.
func TestPromoteCurrentRevision_WithdrawalIsRecordedUntilEveryInstanceIsBack(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.CurrentRevision = promotePriorRev
	ir.Status.UpdateRevision = promotePriorRev
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: promotePriorRev, Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationUpdate, Step: "InPlace", TargetRevision: promoteTargetRev}},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promotePriorRev},
	}
	r, c := newReconciler(t, ir)

	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)(context.Background(), promotePriorRev)).To(gomega.Succeed())
	fresh := getFreshIR(t, r, ir)
	g.Expect(fresh.Status.CurrentRevision).To(gomega.BeEmpty(), "an Instance pinned to another revision withdraws the current revision")
	g.Expect(apimeta.IsStatusConditionTrue(fresh.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeTrue(),
		"the withdrawing write must record the withdrawal")

	// The attempt is retargeted onto the prior revision and disposed there:
	// the Instance is Failed on the revision every other Instance runs.
	fresh.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceFailed
	fresh.Status.InstanceStatuses[0].Operation.TargetRevision = promotePriorRev
	fresh.Status.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: promotePriorRev, State: v1beta1.RetryBlockHeld, AttemptsStarted: 1}}
	g.Expect(c.Status().Update(context.Background(), fresh)).To(gomega.Succeed())

	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, fresh)(context.Background(), promotePriorRev)).To(gomega.Succeed())
	back := getFreshIR(t, r, ir)
	g.Expect(back.Status.CurrentRevision).To(gomega.Equal(promotePriorRev),
		"every Instance is back on the withdrawn revision and none is pinned to another: the current revision comes back, the Held block notwithstanding")
	g.Expect(apimeta.FindStatusCondition(back.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeNil(),
		"the restoring write must drop the record")
}

// TestPromoteCurrentRevision_RestoresTheStartingRevisionOnceTheVictimsPodsRunIt:
// a rollback recreated an Instance on the starting revision, where its pods
// wedge, while its row still records the revision a repair rebuilt it on.
func TestPromoteCurrentRevision_RestoresTheStartingRevisionOnceTheVictimsPodsRunIt(t *testing.T) {
	starting, pushed := promotePriorRev, promoteTargetRev
	withdrawnOverTheVictim := func() *v1beta1.InferenceReplica {
		ir := baselineIR("llama-engine", "prod", 2)
		ir.Status.CurrentRevision = ""
		ir.Status.UpdateRevision = starting
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: starting, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
			{Index: 1, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: pushed, TargetRevision: starting, PodCount: 1,
				Operation: &v1beta1.InstanceOperation{ID: "update-1", Type: v1beta1.InstanceOperationUpdate,
					Step: workloadtypes.UpdateStepParked, TargetRevision: starting}},
		}
		ir.Status.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: starting, State: v1beta1.RetryBlockHeld, AttemptsStarted: 3}}
		apimeta.SetStatusCondition(&ir.Status.Conditions, metav1.Condition{
			Type: InferenceReplicaConditionCurrentRevisionWithdrawn, Status: metav1.ConditionTrue, Reason: ReasonInstanceOffRevision,
			Message: "current revision withdrawn while an Instance still runs, or is pinned to, another revision"})
		return ir
	}
	podOn := func(ir *v1beta1.InferenceReplica, idx int32, rev string, serving bool) *corev1.Pod {
		pod := podForIR(ir, idx, "default", 0, serving, serving)
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(rev).Hash()
		return pod
	}

	t.Run("the victim's pods on the starting revision bring the current revision back", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := withdrawnOverTheVictim()
		r, _ := newReconciler(t, ir, podOn(ir, 0, starting, true), podOn(ir, 1, starting, false))
		g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)(context.Background(), starting)).To(gomega.Succeed())
		fresh := getFreshIR(t, r, ir)
		g.Expect(fresh.Status.CurrentRevision).To(gomega.Equal(starting),
			"every Instance's pods carry the starting revision: the current revision comes back, whatever the victim's row still records and whatever the ladder holds")
		g.Expect(apimeta.FindStatusCondition(fresh.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeNil(),
			"the restoring write drops the withdrawal record")
	})

	t.Run("a pod of the pushed revision alive under the victim keeps it withdrawn", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := withdrawnOverTheVictim()
		r, _ := newReconciler(t, ir, podOn(ir, 0, starting, true), podOn(ir, 1, pushed, false))
		before := getFreshIR(t, r, ir).ResourceVersion
		g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)(context.Background(), starting)).To(gomega.Succeed())
		fresh := getFreshIR(t, r, ir)
		g.Expect(fresh.Status.CurrentRevision).To(gomega.BeEmpty(), "a live pod of the pushed revision keeps the rollback in flight")
		g.Expect(apimeta.IsStatusConditionTrue(fresh.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeTrue(),
			"the withdrawal record stands while the rollback is in flight")
		g.Expect(fresh.ResourceVersion).To(gomega.Equal(before), "nothing to write while the withdrawal stands")
	})
}

// TestPromoteCurrentRevision_FirstPassAfterARollbackKeepsTheWithdrawalRecord:
// the stored update revision still names the pushed revision when the first
// pass after a rollback withdraws current; the record names the pair written.
func TestPromoteCurrentRevision_FirstPassAfterARollbackKeepsTheWithdrawalRecord(t *testing.T) {
	g := gomega.NewWithT(t)
	starting, pushed := promotePriorRev, promoteTargetRev
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.CurrentRevision = starting
	ir.Status.UpdateRevision = pushed
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: starting, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
		{Index: 1, Phase: v1beta1.OMENativeInstanceRestarting, RunningRevision: pushed, PodCount: 1,
			Operation: &v1beta1.InstanceOperation{ID: "restart-1", Type: v1beta1.InstanceOperationRestart, Step: workloadtypes.RestartStepDrain}},
	}
	podOn := func(idx int32, rev string, serving bool) *corev1.Pod {
		pod := podForIR(ir, idx, "default", 0, serving, serving)
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(rev).Hash()
		return pod
	}
	rebuiltOnPushed := podOn(1, pushed, false)
	r, c := newReconciler(t, ir, podOn(0, starting, true), rebuiltOnPushed)

	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)(context.Background(), starting)).To(gomega.Succeed())
	fresh := getFreshIR(t, r, ir)
	g.Expect(fresh.Status.CurrentRevision).To(gomega.BeEmpty(), "a pod of the pushed revision is alive: the rollback withdraws the current revision")
	g.Expect(apimeta.IsStatusConditionTrue(fresh.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeTrue(),
		"the withdrawal is recorded against the revision the write records as update, not against the stale one")
	g.Expect(fresh.Status.UpdateRevision).To(gomega.Equal(starting), "the pair moves as one pair: the write records the starting revision as update")

	// The roll recreates the victim on the starting revision, where its pods
	// wedge: the attempt is parked and the ladder holds the revision.
	g.Expect(c.Delete(context.Background(), rebuiltOnPushed)).To(gomega.Succeed())
	g.Expect(c.Create(context.Background(), podOn(1, starting, false))).To(gomega.Succeed())
	fresh.Status.InstanceStatuses[1] = v1beta1.OMENativeInstanceStatus{Index: 1, Phase: v1beta1.OMENativeInstanceFailed,
		RunningRevision: pushed, TargetRevision: starting, PodCount: 1,
		Operation: &v1beta1.InstanceOperation{ID: "update-1", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: starting}}
	fresh.Status.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: starting, State: v1beta1.RetryBlockHeld, AttemptsStarted: 3}}
	g.Expect(c.Status().Update(context.Background(), fresh)).To(gomega.Succeed())

	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, fresh)(context.Background(), starting)).To(gomega.Succeed())
	back := getFreshIR(t, r, ir)
	g.Expect(back.Status.CurrentRevision).To(gomega.Equal(starting), "every pod is back on the starting revision: the current revision comes back")
	g.Expect(apimeta.FindStatusCondition(back.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeNil(),
		"the restoring write drops the withdrawal record")
}

// TestPromoteCurrentRevision_WaitsForTheLastInstanceToPromoteAfterARollback:
// three gangs of a leader and a worker roll back onto the starting revision
// by recreate, one at a time. Two gangs are Ready on it again. The third
// has lost its gang on the pushed revision and has a new gang on the
// starting revision that is created but not yet Ready, with its row still
// recording the pushed revision. The current revision stays withdrawn until
// that gang promotes, so no reader takes the rollback for done while an
// Instance has nothing Ready on the starting revision.
func TestPromoteCurrentRevision_WaitsForTheLastInstanceToPromoteAfterARollback(t *testing.T) {
	g := gomega.NewWithT(t)
	starting, pushed := promotePriorRev, promoteTargetRev
	ir := baselineIR("llama-engine", "prod", 3)
	ir.Status.CurrentRevision = ""
	ir.Status.UpdateRevision = starting
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: starting, PodCount: 2, ReadyPodCount: 2, ServingPodCount: 2},
		{Index: 1, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: pushed, TargetRevision: starting, PodCount: 2,
			Operation: &v1beta1.InstanceOperation{ID: "update-1", Type: v1beta1.InstanceOperationUpdate,
				Step: workloadtypes.UpdateStepDrain, TargetRevision: starting}},
		{Index: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: starting, PodCount: 2, ReadyPodCount: 2, ServingPodCount: 2},
	}
	apimeta.SetStatusCondition(&ir.Status.Conditions, metav1.Condition{
		Type: InferenceReplicaConditionCurrentRevisionWithdrawn, Status: metav1.ConditionTrue, Reason: ReasonInstanceOffRevision,
		Message: "current revision withdrawn while an Instance still runs, or is pinned to, another revision"})
	gangOn := func(idx int32, rev string, ready bool) []client.Object {
		members := make([]client.Object, 0, 2)
		for ordinal := int32(0); ordinal < 2; ordinal++ {
			pod := podForIR(ir, idx, "default", ordinal, ready, ready)
			pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(rev).Hash()
			members = append(members, pod)
		}
		return members
	}
	objs := append([]client.Object{ir}, gangOn(0, starting, true)...)
	objs = append(objs, gangOn(1, starting, false)...)
	objs = append(objs, gangOn(2, starting, true)...)
	r, c := newReconciler(t, objs...)
	before := getFreshIR(t, r, ir).ResourceVersion

	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)(context.Background(), starting)).To(gomega.Succeed())
	fresh := getFreshIR(t, r, ir)
	g.Expect(fresh.Status.CurrentRevision).To(gomega.BeEmpty(),
		"Instance 1 has nothing Ready on the starting revision yet and its row still records the pushed one: the rollback is in flight")
	g.Expect(apimeta.IsStatusConditionTrue(fresh.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeTrue(),
		"the withdrawal record stands while the last Instance starts")
	g.Expect(fresh.ResourceVersion).To(gomega.Equal(before), "nothing to write while the withdrawal stands")

	// The gang turns Ready and the recreate promotes the row.
	fresh.Status.InstanceStatuses[1] = v1beta1.OMENativeInstanceStatus{Index: 1, Phase: v1beta1.OMENativeInstanceReady,
		RunningRevision: starting, PodCount: 2, ReadyPodCount: 2, ServingPodCount: 2}
	g.Expect(c.Status().Update(context.Background(), fresh)).To(gomega.Succeed())
	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, fresh)(context.Background(), starting)).To(gomega.Succeed())
	back := getFreshIR(t, r, ir)
	g.Expect(back.Status.CurrentRevision).To(gomega.Equal(starting), "every Instance is Ready on the starting revision: the rollback is done")
	g.Expect(apimeta.FindStatusCondition(back.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeNil(),
		"the restoring write drops the withdrawal record")
}

// TestPromoteCurrentRevision_ARestoreWaitsForARebuiltInstanceToBeReady:
// version 2 landed on three Instances, the operator pushed back to version
// 1 and, with Instance 2 already back on version 1, pushed version 2 again.
// That push clears the current revision while Instance 2 is off version 2.
// Instance 2 then loses its pod before its turn and the Create pass rebuilds
// it toward version 2: its row keeps version 1 as running until the promote
// and its new pod carries version 2 before it is Ready. The current revision
// comes back only once that attempt ends with Instance 2 promoted Ready on
// version 2; a reader of the pair would otherwise take the roll for done
// while that Instance is still coming up.
func TestPromoteCurrentRevision_ARestoreWaitsForARebuiltInstanceToBeReady(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx := context.Background()
	pushedAgain, rolledBackTo := promoteTargetRev, promotePriorRev
	ir := baselineIR("llama-engine", "prod", 3)
	ir.Status.CurrentRevision = pushedAgain
	ir.Status.UpdateRevision = pushedAgain
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: pushedAgain, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: pushedAgain, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
		{Index: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rolledBackTo, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
	}
	podOn := func(idx int32, rev string, ready bool) *corev1.Pod {
		pod := podForIR(ir, idx, "default", 0, ready, ready)
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(rev).Hash()
		return pod
	}
	backOnOne := podOn(2, rolledBackTo, true)
	r, c := newReconciler(t, ir, podOn(0, pushedAgain, true), podOn(1, pushedAgain, true), backOnOne)

	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)(ctx, pushedAgain)).To(gomega.Succeed())
	cleared := getFreshIR(t, r, ir)
	g.Expect(cleared.Status.CurrentRevision).To(gomega.BeEmpty(),
		"version 2 pushed again while Instance 2 runs version 1: the current revision is cleared")
	g.Expect(apimeta.IsStatusConditionTrue(cleared.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeTrue(),
		"the clearing is recorded")

	// Instance 2 loses its pod before its turn; the Create pass rebuilds it
	// toward version 2 under a Create attempt, the row naming version 1 as
	// running until the promote, the new pod labelled version 2 and not Ready.
	g.Expect(c.Delete(ctx, backOnOne)).To(gomega.Succeed())
	g.Expect(c.Create(ctx, podOn(2, pushedAgain, false))).To(gomega.Succeed())
	cleared.Status.InstanceStatuses[2] = v1beta1.OMENativeInstanceStatus{Index: 2, Phase: v1beta1.OMENativeInstanceCreating,
		RunningRevision: rolledBackTo, TargetRevision: pushedAgain, PodCount: 1,
		Operation: &v1beta1.InstanceOperation{ID: "create-2", Type: v1beta1.InstanceOperationCreate,
			Step: workloadstatus.CreateStepCreatePods, TargetRevision: pushedAgain}}
	g.Expect(c.Status().Update(ctx, cleared)).To(gomega.Succeed())
	before := getFreshIR(t, r, ir).ResourceVersion
	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, cleared)(ctx, pushedAgain)).To(gomega.Succeed())
	rebuilding := getFreshIR(t, r, ir)
	g.Expect(rebuilding.Status.CurrentRevision).To(gomega.BeEmpty(),
		"every pod carries version 2 but the attempt rebuilding Instance 2 is still open: the current revision stays cleared")
	g.Expect(apimeta.IsStatusConditionTrue(rebuilding.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeTrue(),
		"the record of the cleared revision stands while the Instance comes up")
	g.Expect(rebuilding.ResourceVersion).To(gomega.Equal(before), "nothing to write while the Instance comes up")

	// The rebuilt Instance is promoted Ready on version 2: the attempt is
	// over, the current revision comes back and the record drops.
	rebuilding.Status.InstanceStatuses[2] = v1beta1.OMENativeInstanceStatus{Index: 2, Phase: v1beta1.OMENativeInstanceReady,
		RunningRevision: pushedAgain, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1}
	g.Expect(c.Status().Update(ctx, rebuilding)).To(gomega.Succeed())
	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, rebuilding)(ctx, pushedAgain)).To(gomega.Succeed())
	back := getFreshIR(t, r, ir)
	g.Expect(back.Status.CurrentRevision).To(gomega.Equal(pushedAgain), "every Instance is Ready on version 2: the push has landed again")
	g.Expect(apimeta.FindStatusCondition(back.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeNil(),
		"the restoring write drops the record")
}

// TestPromoteCurrentRevision_APushKeepsThePriorRevisionWhileAnInstanceIsRebuilt
// is the same three Instances under a plain push of version 2 over version
// 1: two Instances Ready on version 2, the third rebuilt toward it with its
// new pod labelled version 2 and not Ready. The push lands only once that
// Instance is Ready, so a push reads the same whether or not a cleared
// revision is ever restored.
func TestPromoteCurrentRevision_APushKeepsThePriorRevisionWhileAnInstanceIsRebuilt(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx := context.Background()
	pushed, prior := promoteTargetRev, promotePriorRev
	ir := baselineIR("llama-engine", "prod", 3)
	ir.Status.CurrentRevision = prior
	ir.Status.UpdateRevision = pushed
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: pushed, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: pushed, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
		{Index: 2, Phase: v1beta1.OMENativeInstanceCreating, RunningRevision: prior, TargetRevision: pushed, PodCount: 1,
			Operation: &v1beta1.InstanceOperation{ID: "create-2", Type: v1beta1.InstanceOperationCreate,
				Step: workloadstatus.CreateStepCreatePods, TargetRevision: pushed}},
	}
	podOn := func(idx int32, rev string, ready bool) *corev1.Pod {
		pod := podForIR(ir, idx, "default", 0, ready, ready)
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(rev).Hash()
		return pod
	}
	r, c := newReconciler(t, ir, podOn(0, pushed, true), podOn(1, pushed, true), podOn(2, pushed, false))
	before := getFreshIR(t, r, ir).ResourceVersion

	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)(ctx, pushed)).To(gomega.Succeed())
	fresh := getFreshIR(t, r, ir)
	g.Expect(fresh.Status.CurrentRevision).To(gomega.Equal(prior), "the push has not landed while Instance 2 is still coming up")
	g.Expect(fresh.ResourceVersion).To(gomega.Equal(before), "no write while the push has not landed")

	fresh.Status.InstanceStatuses[2] = v1beta1.OMENativeInstanceStatus{Index: 2, Phase: v1beta1.OMENativeInstanceReady,
		RunningRevision: pushed, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1}
	g.Expect(c.Status().Update(ctx, fresh)).To(gomega.Succeed())
	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, fresh)(ctx, pushed)).To(gomega.Succeed())
	g.Expect(getFreshIR(t, r, ir).Status.CurrentRevision).To(gomega.Equal(pushed), "every Instance is Ready on version 2: the push lands")
}

// TestPromoteCurrentRevision_ARollbackOverABrokenInstanceLandsOnceItsAttemptEnds:
// version 2 was pushed over three Instances on version 1 and pushed back
// before it landed, which cleared the current revision while Instance 2 ran
// version 2. Instance 2's recreate back onto version 1 is open on a pod
// that does not come up: the current revision stays cleared while that
// attempt runs, and comes back the moment the attempt ends with the
// Instance Failed, its pod on version 1 and a Held record on that revision.
// A roll back over a broken Instance reads landed; the Held record gates
// the next attempt, not the rollup.
func TestPromoteCurrentRevision_ARollbackOverABrokenInstanceLandsOnceItsAttemptEnds(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx := context.Background()
	starting, pushed := promotePriorRev, promoteTargetRev
	ir := baselineIR("llama-engine", "prod", 3)
	ir.Status.CurrentRevision = ""
	ir.Status.UpdateRevision = starting
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: starting, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: starting, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
		{Index: 2, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: pushed, TargetRevision: starting, PodCount: 1,
			Operation: &v1beta1.InstanceOperation{ID: "update-2", Type: v1beta1.InstanceOperationUpdate,
				Step: workloadtypes.UpdateStepDrain, TargetRevision: starting}},
	}
	apimeta.SetStatusCondition(&ir.Status.Conditions, metav1.Condition{
		Type: InferenceReplicaConditionCurrentRevisionWithdrawn, Status: metav1.ConditionTrue, Reason: ReasonInstanceOffRevision,
		Message: "the record the push back left"})
	podOn := func(idx int32, rev string, ready bool) *corev1.Pod {
		pod := podForIR(ir, idx, "default", 0, ready, ready)
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(rev).Hash()
		return pod
	}
	r, c := newReconciler(t, ir, podOn(0, starting, true), podOn(1, starting, true), podOn(2, starting, false))
	before := getFreshIR(t, r, ir).ResourceVersion

	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)(ctx, starting)).To(gomega.Succeed())
	open := getFreshIR(t, r, ir)
	g.Expect(open.Status.CurrentRevision).To(gomega.BeEmpty(), "the recreate of Instance 2 back onto version 1 is still open: the roll back has not landed")
	g.Expect(apimeta.IsStatusConditionTrue(open.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeTrue(),
		"the record stands while the attempt runs")
	g.Expect(open.ResourceVersion).To(gomega.Equal(before), "nothing to write while the attempt runs")

	// The attempt ends on the pod that does not come up: the Instance is
	// Failed with the attempt kept, the revision it ran still recorded, and
	// the retry record holds version 1.
	open.Status.InstanceStatuses[2] = v1beta1.OMENativeInstanceStatus{Index: 2, Phase: v1beta1.OMENativeInstanceFailed,
		RunningRevision: pushed, TargetRevision: starting, PodCount: 1,
		Operation: &v1beta1.InstanceOperation{ID: "update-2", Type: v1beta1.InstanceOperationUpdate,
			Step: workloadtypes.UpdateStepParked, TargetRevision: starting}}
	open.Status.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: starting, State: v1beta1.RetryBlockHeld, AttemptsStarted: 3}}
	g.Expect(c.Status().Update(ctx, open)).To(gomega.Succeed())
	g.Expect(buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, open)(ctx, starting)).To(gomega.Succeed())
	landed := getFreshIR(t, r, ir)
	g.Expect(landed.Status.CurrentRevision).To(gomega.Equal(starting),
		"no attempt is open and every pod carries version 1: the roll back has landed with Instance 2 Failed, the Held record notwithstanding")
	g.Expect(apimeta.FindStatusCondition(landed.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)).To(gomega.BeNil(),
		"the restoring write drops the record")
}

// The status publication writes Ready over a Failed row that still keeps
// the surge attempt it failed at, while the pods it runs serve beside the
// crash-looping replacement. A mutation reads that row as Failed; one that
// leaves the phase as it read it keeps the published Ready in the write,
// and the one that ends the attempt on the running revision writes Ready
// with no attempt.
func TestBuildMutateInstance_KeepsPublishedReadyOverASurgeSourceWhoseReplacementCrashes(t *testing.T) {
	readySince := metav1.NewTime(time.Unix(1700000000, 0))
	failedAt := metav1.NewTime(time.Unix(1700000600, 0))
	slot := int32(2)
	published := func() *v1beta1.InferenceReplica {
		ir := baselineIR("llama-engine", "prod", 2)
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
			Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			RunningRevision: "rev-a", TargetRevision: "rev-b", PodCount: 2, ReadySince: &readySince,
			Operation:   &v1beta1.InstanceOperation{ID: "gangsurge-0", Type: v1beta1.InstanceOperationUpdate, Step: "Surge", TargetRevision: "rev-b", SurgeIndex: &slot},
			LastFailure: &v1beta1.InstanceTermination{PodName: "llama-engine-2-leader-0", Reason: "CrashLoopBackOff", Time: failedAt},
		}}
		return ir
	}
	read := func(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) v1beta1.OMENativeInstanceStatus {
		t.Helper()
		got := &v1beta1.InferenceReplica{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), got); err != nil {
			t.Fatalf("get IR: %v", err)
		}
		return got.Status.InstanceStatuses[0]
	}

	t.Run("a mutation that leaves the phase keeps Ready", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := published()
		r, c := newReconciler(t, ir)
		var seen workloadtypes.InstancePhase
		err := buildMutateInstance(r.statusWriter(), r.Client, ir)(context.Background(), 0, func(s *workloadtypes.InstanceStatus) bool {
			seen = s.Phase
			s.LastFailure.Message = "back-off restarting the failed container"
			return true
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(seen).To(gomega.Equal(workloadtypes.InstancePhaseFailed), "the engine reads the published row as Failed")
		row := read(t, c, ir)
		g.Expect(row.Phase).To(gomega.Equal(v1beta1.OMENativeInstanceReady))
		g.Expect(row.Operation).NotTo(gomega.BeNil())
		g.Expect(row.Operation.Step).To(gomega.Equal("Surge"))
		g.Expect(row.LastFailure.Message).To(gomega.Equal("back-off restarting the failed container"))
	})

	t.Run("the end of the attempt writes Ready on the running revision", func(t *testing.T) {
		g := gomega.NewWithT(t)
		ir := published()
		r, c := newReconciler(t, ir)
		err := buildMutateInstance(r.statusWriter(), r.Client, ir)(context.Background(), 0, func(s *workloadtypes.InstanceStatus) bool {
			s.Phase = workloadtypes.InstancePhaseReady
			s.Operation = nil
			s.TargetRevision = ""
			return true
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		row := read(t, c, ir)
		g.Expect(row.Phase).To(gomega.Equal(v1beta1.OMENativeInstanceReady))
		g.Expect(row.Operation).To(gomega.BeNil())
		g.Expect(row.TargetRevision).To(gomega.BeEmpty())
	})
}

// TestBuildReconcileInput_SchedulerGracesFromSettings: both scheduler-hold
// windows the operator configured reach the workload engine, the general
// one and the shorter one for a gang held to a domain that cannot take it.
func TestBuildReconcileInput_SchedulerGracesFromSettings(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	c, _ := newWireNormalizingStatusClient(t, ir)
	r := &Reconciler{
		Client:               c,
		APIReader:            c,
		Clock:                clocktesting.NewFakeClock(time.Date(2026, time.August, 14, 12, 0, 0, 0, time.UTC)),
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
	}
	settings := lifecycleSettings{Unschedulable: 15 * time.Minute, GangDomainFull: 5 * time.Minute}
	input := r.buildReconcileInput(context.Background(), ir, ir.Spec.Runners, nil, nil, nil, settings, 0, coordination.GroupDefaults{})
	g.Expect(input.UnschedulableGrace).To(gomega.Equal(15 * time.Minute))
	g.Expect(input.GangDomainFullGrace).To(gomega.Equal(5 * time.Minute))
}

// TestBuildApplyInstanceMutationsWithRetryBlock_UnchangedBatchIsNotReadLive
// holds the writer's answer to a batch whose every mutation the caller found
// unchanged on the pass's copy: no live read, no write, no Mutate call and
// no commit callback. One mutation without the finding, or a retry record to
// move, reads the replica live as every batch does.
func TestBuildApplyInstanceMutationsWithRetryBlock_UnchangedBatchIsNotReadLive(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "llama-engine-aaaaaaaa"},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "llama-engine-aaaaaaaa"},
	}
	c, writes := newCountingStatusClient(t, 0, ir)
	live := &countingReader{Reader: c}
	apply := buildApplyInstanceMutationsWithRetryBlockFromReader(testStatusWriter(c), live, ir, nil)

	mutateCalls, commitCalls := 0, 0
	foundUnchanged := func(idx int32) workloadtypes.InstanceMutation {
		return workloadtypes.InstanceMutation{
			Index:           idx,
			UnchangedOnCopy: true,
			Mutate:          func(*workloadtypes.InstanceStatus) bool { mutateCalls++; return false },
			OnCommit:        func(_, _ *workloadtypes.InstanceStatus) { commitCalls++ },
		}
	}
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{foundUnchanged(0), foundUnchanged(1)}, "", nil)).To(gomega.Succeed())
	g.Expect(live.gets).To(gomega.Equal(0), "a batch found unchanged on the pass's copy is not read live")
	g.Expect(*writes).To(gomega.Equal(0), "a batch found unchanged on the pass's copy writes nothing")
	g.Expect(mutateCalls).To(gomega.Equal(0), "the writer takes the caller's finding; Mutate does not run again")
	g.Expect(commitCalls).To(gomega.Equal(0), "nothing committed, so no commit callback runs")

	// One mutation without the finding: the batch is read live and applied
	// to the live rows, the found-unchanged mutations with it.
	unmarked := workloadtypes.InstanceMutation{Index: 1, Mutate: func(*workloadtypes.InstanceStatus) bool { mutateCalls++; return false }}
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{foundUnchanged(0), unmarked}, "", nil)).To(gomega.Succeed())
	g.Expect(live.gets).To(gomega.Equal(1), "a batch with one mutation not found unchanged is read live")
	g.Expect(mutateCalls).To(gomega.Equal(2), "every mutation of a batch read live is applied")
	g.Expect(*writes).To(gomega.Equal(0))

	// A retry record to move: the batch is read live whatever its mutations
	// were found to be.
	g.Expect(apply(context.Background(), []workloadtypes.InstanceMutation{foundUnchanged(0)}, "llama-engine-bbbbbbbb",
		func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
			return workloadtypes.RetryBlockUnchanged
		},
	)).To(gomega.Succeed())
	g.Expect(live.gets).To(gomega.Equal(2), "a batch that moves a retry record is read live")
	g.Expect(*writes).To(gomega.Equal(0))
}

// TestWireCoordinationGates_ListsTheComponentsPodsOncePerPass proves the gate
// the pass wires reads the Component's own pods, for the group's unavailability
// budget, from one cached list: three drain-first consults in one pass list
// the pods once, and every consult reads the same picture.
func TestWireCoordinationGates_ListsTheComponentsPodsOncePerPass(t *testing.T) {
	g := gomega.NewWithT(t)
	router := peerIR(v1beta1.RouterComponent, 4, 4)
	engineIR := baselineIR("llama-engine", "default", 4)
	engineIR.Status.Replicas = 4
	engineIR.Status.ServingReplicas = 4
	objs := []client.Object{router, engineIR}
	for idx := int32(0); idx < 4; idx++ {
		engineIR.Status.InstanceStatuses = append(engineIR.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: idx, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ServingPodCount: 1,
			ReadySince: &metav1.Time{Time: time.Now().Add(-10 * time.Minute)},
		})
		objs = append(objs, podForIR(engineIR, idx, "default", 0, true, true))
	}
	podLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
	cache := fakeclient.New(t,
		fakeclient.WithObjects(objs...),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}),
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		podLists)
	r, _ := newReconciler(t)
	r.Client, r.APIReader = cache, cache
	base := mkRatioParent(25, 4, 4)
	base.Spec.Rollout.Groups[0].RollingUpdate.MaxUnavailable = ptr.To(intstr.FromInt32(1))
	parent := withRouterPeer(base)

	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	r.wireCoordinationGates(context.Background(), &input, engineIR, parent, coordination.GroupDefaults{}, specTargetRevision(engineIR))
	g.Expect(input.UpdateGate).NotTo(gomega.BeNil())
	listsBefore := podLists.Count()
	for consult := 0; consult < 3; consult++ {
		allowed, gate, reason := input.UpdateGate(0, "", workloadtypes.UpdateStrategyRecreatePod, workloadtypes.InFlightStarts{})
		g.Expect(allowed).To(gomega.BeTrue(), "consult %d held under %q: %s", consult, gate, reason)
	}
	g.Expect(podLists.Count()-listsBefore).To(gomega.Equal(1), "three consults of the gate in one pass must list the Component's pods once")
}

// The first gang is already rebuilding. A missing worker in another gang uses
// the second slot even while the replica still reports four serving gangs.
func TestGroupBudgetCountsAMissingWorkerAlongsideAStartedGang(t *testing.T) {
	for _, tc := range groupBudgetMissingWorkerCases() {
		t.Run(tc.name, func(t *testing.T) {
			runGroupBudgetMissingWorkerCase(t, tc)
		})
	}
}

// A groupBudgetMissingWorkerCase stages four gangs with the first one
// rebuilding and asks whether the group budget holds another drain.
type groupBudgetMissingWorkerCase struct {
	name             string
	missing          bool
	failed           bool
	running          string
	oldPodsGone      bool
	newLeader        string
	newSize          int32
	requestedWorkers int32
	secondWorker     bool
	hold             bool
}

func groupBudgetMissingWorkerCases() []groupBudgetMissingWorkerCase {
	return []groupBudgetMissingWorkerCase{
		{name: "all other gangs serve"},
		{name: "one worker disappeared", missing: true, hold: true},
		{name: "only a worker on the new version remains", running: "engine-v1", oldPodsGone: true, hold: true},
		{name: "replacement members on different versions", running: "engine-v1", oldPodsGone: true, newLeader: "v3", newSize: 2, hold: true},
		{name: "replacement members on the same version", running: "engine-v1", oldPodsGone: true, newLeader: "v2", newSize: 2},
		{name: "replacement members still need a second worker", running: "engine-v1", oldPodsGone: true, newLeader: "v2", newSize: 3, hold: true},
		{name: "one replacement worker after adding a second worker to the spec", running: "engine-v1", oldPodsGone: true, newLeader: "v2", newSize: 3, requestedWorkers: 2, hold: true},
		{name: "both replacement workers after adding a second worker to the spec", running: "engine-v1", oldPodsGone: true, newLeader: "v2", newSize: 3, requestedWorkers: 2, secondWorker: true},
		{name: "a worker from another revision remains", missing: true, running: "engine-v1", hold: true},
		{name: "a complete gang beside a worker from another revision", running: "engine-v1"},
		{name: "one worker failed with its ready condition set", failed: true, hold: true},
	}
}

// runGroupBudgetMissingWorkerCase stages one case and checks the gate's
// answer: a hold refuses the drain and names the gang, a free slot allows it.
func runGroupBudgetMissingWorkerCase(t *testing.T, tc groupBudgetMissingWorkerCase) {
	t.Helper()
	ir := peerIR(v1beta1.EngineComponent, 4, 4)
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1},
		{Name: v1beta1.RunnerNameWorker, Size: max(tc.requestedWorkers, 1)},
	}
	objects := append([]client.Object{ir}, groupBudgetMissingWorkerPods(ir, tc)...)
	if tc.running != "" {
		objects = append(objects, replacementMembersAtIndexThree(ir, tc.newLeader, tc.newSize, tc.secondWorker)...)
	}
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	ir.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		ID: "first", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain,
	}
	allowed, gate, reason := nextDrainWithTwoOutagesAllowed(t, ir, objects, tc.running, tc.requestedWorkers)
	g := gomega.NewWithT(t)
	if tc.hold {
		g.Expect(allowed).To(gomega.BeFalse(), "another drain would take three of four gangs out of service")
		g.Expect(gate).To(gomega.Equal(workloadtypes.RolloutHoldGateBudget))
		g.Expect(reason).To(gomega.ContainSubstring("current 1, in-flight 1, would become 3"))
		g.Expect(reason).To(gomega.ContainSubstring("Instance 3"))
		if tc.requestedWorkers > 0 {
			g.Expect(reason).NotTo(gomega.ContainSubstring("not serving"), "both unaffected gangs still serve at their recorded size")
		}
		return
	}
	g.Expect(allowed).To(gomega.BeTrue(), "one slot is free: "+reason)
}

// groupBudgetMissingWorkerPods builds the serving pods of every gang and
// records each gang's ready row, leaving out what the case takes away.
func groupBudgetMissingWorkerPods(ir *v1beta1.InferenceReplica, tc groupBudgetMissingWorkerCase) []client.Object {
	var objects []client.Object
	for i := int32(0); i < 4; i++ {
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: i, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: tc.running,
			PodCount: 2, ServingPodCount: 2,
		})
		if i == 3 && tc.oldPodsGone {
			continue
		}
		leader := podForIR(ir, i, "leader", 0, true, true)
		worker := podForIR(ir, i, "worker", 0, true, true)
		if tc.running != "" {
			hash := query.RevisionFromName(tc.running).Hash()
			leader.Labels[query.LabelRevisionHash] = hash
			worker.Labels[query.LabelRevisionHash] = hash
		}
		objects = append(objects, leader)
		if i == 3 && tc.missing {
			continue
		}
		if i == 3 && tc.failed {
			worker.Status.Phase = corev1.PodFailed
		}
		objects = append(objects, worker)
	}
	return objects
}

func nextDrainWithTwoOutagesAllowed(t *testing.T, ir *v1beta1.InferenceReplica, objects []client.Object, running string, requestedWorkers int32) (bool, workloadtypes.RolloutHoldGate, string) {
	t.Helper()
	parent := mkRatioParent(25, 4, 4)
	group := &parent.Spec.Rollout.Groups[0]
	group.Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
	group.MaintainRatio = nil
	group.RollingUpdate.MaxUnavailable = ptr.To(intstr.FromInt32(2))
	target := specTargetRevision(ir)
	if requestedWorkers > 0 {
		target.Name = ir.Name + "-v2"
		target.Annotations = map[string]string{query.AnnotationWorkerSize: fmt.Sprint(requestedWorkers)}
		older := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
			Name: running, Namespace: ir.Namespace, Annotations: map[string]string{query.AnnotationWorkerSize: "1"},
		}}
		objects = append(objects, older, target)
	}
	r, _ := newReconciler(t, objects...)
	pass := replicaPass{ir: ir, reconciler: r, rollTarget: target}
	pass.input.ObservedState = observedFromIR(ir)
	r.wireCoordinationGates(t.Context(), &pass.input, ir, withRecordedRun(parent), coordination.GroupDefaults{}, target)
	if _, err := pass.readRevisionContracts(t.Context()); err != nil {
		t.Fatal(err)
	}
	starts := workloadtypes.InFlightStarts{Unavailable: 1, Instances: []int32{0}}
	return pass.input.UpdateGate(0, "", workloadtypes.UpdateStrategyRecreatePod, starts)
}

func replacementMembersAtIndexThree(ir *v1beta1.InferenceReplica, leaderVersion string, size int32, secondWorker bool) []client.Object {
	if leaderVersion == "" {
		worker := podForIR(ir, 3, "worker", 1, false, false)
		worker.Labels[query.LabelRevisionHash] = "v2"
		return []client.Object{worker}
	}
	member := func(role string, index int32, version string) *corev1.Pod {
		pod := podForIR(ir, 3, role, index, true, true)
		pod.Labels[query.LabelRevisionHash] = version
		pod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: query.InstancePodCountEnv, Value: fmt.Sprint(size)}}
		return pod
	}
	pods := []client.Object{member("leader", 0, leaderVersion), member("worker", 0, "v2")}
	if secondWorker {
		pods = append(pods, member("worker", 1, "v2"))
	}
	return pods
}

// Gang 0 can drain while gang 1 serves. If gang 1 loses its worker,
// a spec edit cannot free its slot during the pass.
func TestGroupBudgetKeepsTheTargetSizeAcrossASpecEdit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		hasWorker bool
		onePod    bool
	}{
		{name: "missing worker"},
		{name: "serving worker", hasWorker: true},
		{name: "one pod requested with a missing worker", onePod: true},
		{name: "one pod requested with a serving worker", hasWorker: true, onePod: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pass := budgetPassWithTwoGangSizes(t, tc.hasWorker)
			g := gomega.NewWithT(t)
			check := func(step string) {
				t.Helper()
				allowed, gate, reason := pass.input.UpdateGate(0, pass.ir.Status.CurrentRevision, workloadtypes.UpdateStrategyRecreatePod, workloadtypes.InFlightStarts{})
				t.Logf("%s: allowed=%t gate=%s reason=%s", step, allowed, gate, reason)
				g.Expect(allowed).To(gomega.Equal(tc.hasWorker), step)
				if !tc.hasWorker {
					g.Expect(gate).To(gomega.Equal(workloadtypes.RolloutHoldGateBudget))
					g.Expect(reason).To(gomega.ContainSubstring("current 1, in-flight 0, would become 2"))
					g.Expect(reason).To(gomega.ContainSubstring("Instance 1 is missing a gang member"))
				}
			}
			check("before edit")
			live := &v1beta1.InferenceReplica{}
			g.Expect(pass.reconciler.Client.Get(t.Context(), client.ObjectKeyFromObject(pass.ir), live)).To(gomega.Succeed())
			if tc.onePod {
				live.Spec.Runners = render.Runners(render.Templates{Primary: &live.Spec.Runners[0].Template.Spec}, nil)
				live.Generation++
			} else {
				setGangWidth(live, 2)
			}
			g.Expect(pass.reconciler.Client.Update(t.Context(), live)).To(gomega.Succeed())
			check("after edit")
		})
	}
}

func budgetPassWithTwoGangSizes(t *testing.T, hasWorker bool) *replicaPass {
	t.Helper()
	ir := peerIR(v1beta1.EngineComponent, 2, 2)
	template := ir.Spec.Runners[0].Template
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1, Template: template},
		{Name: v1beta1.RunnerNameWorker, Size: 1, Template: template},
	}
	target := targetRevisionNameFor(t, ir)
	previous := seedControllerRevision(ir, "v1", 1)
	previous.Annotations = map[string]string{query.AnnotationWorkerSize: "2"}
	objects := seedReadyGang(ir, previous.Name, 2)
	ir.Status.UpdateRevision = target
	ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
		Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: target, PodCount: 2, ServingPodCount: 2,
	})
	leader := podForIR(ir, 1, "leader", 0, true, true)
	leader.Labels[query.LabelRevisionHash] = query.RevisionFromName(target).Hash()
	objects = append(objects, ir, previous, leader)
	if hasWorker {
		worker := podForIR(ir, 1, "worker", 0, true, true)
		worker.Labels[query.LabelRevisionHash] = leader.Labels[query.LabelRevisionHash]
		objects = append(objects, worker)
	}
	r, _ := newReconciler(t, objects...)
	parent := mkRatioParent(25, 2, 2)
	group := &parent.Spec.Rollout.Groups[0]
	group.Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
	group.MaintainRatio = nil
	group.RollingUpdate.MaxUnavailable = ptr.To(intstr.FromInt32(1))
	pass := &replicaPass{ir: ir, parent: withRecordedRun(parent), reconciler: r, runners: ir.Spec.Runners}
	g := gomega.NewWithT(t)
	_, err := pass.buildEngineInput(t.Context())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	_, err = pass.ensureSpecRevision(t.Context())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	_, err = pass.resolveRollbackTarget(t.Context())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(pass.rollTarget.Name).To(gomega.Equal(target))
	_, err = pass.wireCoordinationGates(t.Context())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	_, err = pass.readRevisionContracts(t.Context())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	return pass
}

// Revision and aggregate conditions use the time of the pass.

// TestCurrentRevisionWithdrawnConditionTakesThePassClock: the write that
// empties the current revision while an Instance is on another revision
// raises the CurrentRevisionWithdrawn condition at the pass's clock, never
// at the wall clock, from the promotion at the end of a pass and from the
// record of a rollback target ahead of it.
func TestCurrentRevisionWithdrawnConditionTakesThePassClock(t *testing.T) {
	readyOnPrior := v1beta1.OMENativeInstanceStatus{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: promotePriorRev}

	t.Run("the promotion that empties the current revision", func(t *testing.T) {
		ir := baselineIR("llama-engine", "prod", 2)
		ir.Status.CurrentRevision, ir.Status.UpdateRevision = promotePriorRev, promotePriorRev
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: promotePriorRev, Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepInPlace, TargetRevision: promoteTargetRev}},
			readyOnPrior,
		}
		r, _ := clockedReconciler(t, ir)
		if err := buildPromoteCurrentRevision(r.statusWriter(), r.Client, r.Client, ir)(context.Background(), promotePriorRev); err != nil {
			t.Fatalf("promote the current revision: %v", err)
		}
		fresh := getFreshIR(t, r, ir)
		if fresh.Status.CurrentRevision != "" {
			t.Fatalf("current revision %q, want it empty while an Instance is held on another revision", fresh.Status.CurrentRevision)
		}
		expectTransitionAtThePassClock(t, fresh.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)
	})

	t.Run("the record of a rollback target that empties the current revision", func(t *testing.T) {
		ir := baselineIR("llama-engine", "prod", 2)
		ir.Status.CurrentRevision, ir.Status.UpdateRevision = promotePriorRev, promoteTargetRev
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: promotePriorRev, Operation: &v1beta1.InstanceOperation{
				ID: "surge-0", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: promoteTargetRev}},
			readyOnPrior,
		}
		r, _ := clockedReconciler(t, ir)
		if err := buildRecordUpdateRevision(r.statusWriter(), r.Client, r.Client, ir, workloadtypes.ComponentPlan{}, nil)(context.Background(), promotePriorRev); err != nil {
			t.Fatalf("record the rollback target: %v", err)
		}
		fresh := getFreshIR(t, r, ir)
		if fresh.Status.CurrentRevision != "" || fresh.Status.UpdateRevision != promotePriorRev {
			t.Fatalf("revision pair current %q update %q, want an empty current revision under the rollback target", fresh.Status.CurrentRevision, fresh.Status.UpdateRevision)
		}
		expectTransitionAtThePassClock(t, fresh.Status.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn)
	})
}

// TestAggregateConditionWithNoTransitionTimeTakesThePassClock: a condition
// handed to the Component condition writer with no transition time
// transitions at the pass's clock, never at the wall clock; a time the
// caller names is kept.
func TestAggregateConditionWithNoTransitionTimeTakesThePassClock(t *testing.T) {
	condition := func() metav1.Condition {
		return metav1.Condition{
			Type:    string(workloadtypes.ConditionGangSchedulingUnavailable),
			Status:  metav1.ConditionTrue,
			Reason:  string(workloadtypes.ReasonPodGroupCRDNotInstalled),
			Message: "the PodGroup CRD is not installed",
		}
	}

	t.Run("a condition with no transition time", func(t *testing.T) {
		ir := baselineIR("llama-engine", "prod", 1)
		r, _ := clockedReconciler(t, ir)
		if err := buildWriteAggregateCondition(r.statusWriter(), r.Client, ir)(context.Background(), condition()); err != nil {
			t.Fatalf("write the condition: %v", err)
		}
		expectTransitionAtThePassClock(t, getFreshIR(t, r, ir).Status.Conditions, string(workloadtypes.ConditionGangSchedulingUnavailable))
	})

	t.Run("a condition whose caller names a time", func(t *testing.T) {
		ir := baselineIR("llama-engine", "prod", 1)
		r, _ := clockedReconciler(t, ir)
		named := condition()
		named.LastTransitionTime = metav1.NewTime(publicationClock.Add(-time.Hour))
		if err := buildWriteAggregateCondition(r.statusWriter(), r.Client, ir)(context.Background(), named); err != nil {
			t.Fatalf("write the condition: %v", err)
		}
		conditions := getFreshIR(t, r, ir).Status.Conditions
		cond := apimeta.FindStatusCondition(conditions, named.Type)
		if cond == nil {
			t.Fatalf("no %s condition was written: %+v", named.Type, conditions)
		}
		if !cond.LastTransitionTime.Time.Equal(named.LastTransitionTime.Time) {
			t.Errorf("condition %s transitioned at %s, want the caller's time %s", cond.Type, cond.LastTransitionTime.Time, named.LastTransitionTime.Time)
		}
	})
}

// Failed extra instances still count against reserved capacity.

func TestFailedSurgesRespectReservedCapacity(t *testing.T) {
	for _, tc := range []struct {
		name      string
		component int32
		group     int32
		paused    bool
		want      int
	}{
		{name: "group allows one extra instance", component: 2, group: 1, want: 1},
		{name: "component allows one extra instance", component: 1, group: 2, want: 1},
		{name: "both slots are free", component: 2, group: 2, want: 2},
		{name: "placement reserves all extra capacity", component: 2, group: 2, paused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const replicas = int32(2)
			engine := peerIR(v1beta1.EngineComponent, replicas, 0)
			componentLimit := intstr.FromInt32(tc.component)
			engine.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
				Type: v1beta1.UpdateStrategySurgeThenDrain, RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: &componentLimit},
			}}
			parent := mkRatioParent(25, 0, 0)
			parent.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
			parent.Spec.Rollout.Groups[0].MaintainRatio = nil
			groupLimit := intstr.FromInt32(tc.group)
			parent.Spec.Rollout.Groups[0].RollingUpdate.MaxSurge = &groupLimit
			withRecordedRun(parent)
			setParentGenStamp(engine, parent.Generation)
			if tc.paused {
				engine.Spec.PlacementExecution = &v1beta1.PlacementExecutionPolicy{
					PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a", PauseSurge: true,
				}
				engine.Spec.PlacementReplicaLimit = ptr.To(replicas)
			}
			objects := []client.Object{engine}
			prior := engine.Name + "-aaaaaaaa"
			engine.Status.CurrentRevision = prior
			for index := range replicas {
				engine.Status.InstanceStatuses = append(engine.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
					Index: index, Incarnation: 1, Phase: v1beta1.OMENativeInstanceFailed,
					RunningRevision: prior, PodCount: 1,
				})
				pod := podForIR(engine, index, string(v1beta1.RunnerNameDefault), 0, false, false)
				pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(prior).Hash()
				pod.Status.Phase = corev1.PodRunning
				objects = append(objects, pod)
			}
			r, c := newReconciler(t, objects...)
			target := specTargetRevision(engine)
			input := r.buildReconcileInput(t.Context(), engine, engine.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
			r.wireCoordinationGates(t.Context(), &input, engine, parent, coordination.GroupDefaults{}, target)
			plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, input.DesiredSpec, input.ObservedState)
			if err != nil {
				t.Fatal(err)
			}
			deps := workloadtypes.Deps{Client: c, APIReader: c, Expectations: workloadtypes.NewExpectations()}
			if _, err := workload.Reconcile(t.Context(), deps, input, plan, target); err != nil {
				t.Fatal(err)
			}
			var opened int
			fresh := &v1beta1.InferenceReplica{}
			if _, err := irstatus.GetDecoded(t.Context(), r.liveReader(), client.ObjectKeyFromObject(engine), fresh); err != nil {
				t.Fatal(err)
			}
			for _, row := range fresh.Status.InstanceStatuses {
				if row.Operation != nil && row.Operation.Step == workloadtypes.UpdateStepSurge {
					opened++
				}
			}
			if opened != tc.want {
				t.Errorf("OME opened %d replacements for %d Failed instances, want %d", opened, replicas, tc.want)
			}
		})
	}
}

// The engine reads the grace period for a missing leader from the replica.

// TestBuildReconcileInput_LeaderGoneGraceFromTheReplicasLifecycle: the grace
// a replica sets in its own spec.lifecycle.leaderGoneGracePeriod reaches the
// workload engine. A replica that sets none hands the engine none: the field
// has no fallback in the operator's configuration.
func TestBuildReconcileInput_LeaderGoneGraceFromTheReplicasLifecycle(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	c, _ := newWireNormalizingStatusClient(t, ir)
	r := &Reconciler{
		Client:               c,
		APIReader:            c,
		Clock:                clocktesting.NewFakeClock(time.Date(2026, time.August, 14, 12, 0, 0, 0, time.UTC)),
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
	}

	input := r.buildReconcileInput(context.Background(), ir, ir.Spec.Runners, nil, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	_, set := input.DesiredSpec.Lifecycle.LeaderGoneGrace()
	g.Expect(set).To(gomega.BeFalse(), "a replica that sets no grace hands the engine none")

	setLeaderGoneGrace(ir, 30*time.Second)
	input = r.buildReconcileInput(context.Background(), ir, ir.Spec.Runners, nil, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	grace, set := input.DesiredSpec.Lifecycle.LeaderGoneGrace()
	g.Expect(set).To(gomega.BeTrue())
	g.Expect(grace).To(gomega.Equal(30 * time.Second))
}

// A move checks its replacement protocol when the target revision changes.

func TestMoveChecksItsReplacementProtocolWhenTheRollTargetChanges(t *testing.T) {
	parent := mkRatioParent(20, 1, 1)
	engine := mkIR(v1beta1.EngineComponent, 1)
	engine.Spec.Component = v1beta1.EngineComponent
	pod := func(name string, component v1beta1.ComponentType, index, protocol string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: parent.Namespace, Labels: map[string]string{
				constants.InferenceServicePodLabelKey: parent.Name, constants.OMEComponentLabel: string(component),
				query.LabelManagedBy: query.ManagedByOMENative, query.LabelRunner: workloadtypes.RunnerDefault,
				query.LabelInstanceIdx: index, query.LabelRevisionHash: protocol, query.LabelPairingProtocol: protocol,
			}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue}, {Type: query.ServingConditionType, Status: corev1.ConditionTrue},
			}},
		}
	}
	source := pod("source", v1beta1.EngineComponent, "0", "v1")
	replacement := pod("replacement", v1beta1.EngineComponent, "1", "v3")
	r, c := newReconciler(t, source, replacement, pod("decoder", v1beta1.DecoderComponent, "0", "v1"))
	var input workloadtypes.ReconcileInput
	r.wireCoordinationGates(t.Context(), &input, engine, parent, coordination.GroupDefaults{}, specTargetRevision(engine))
	chosen := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "engine-v3", Annotations: map[string]string{query.LabelPairingProtocol: "v3"}}}
	mayDrain := input.DrainGateForRevision(chosen)
	names := []string{source.Name}
	if allowed, gate, reason := mayDrain(names); allowed || gate != workloadtypes.RolloutHoldGatePairing {
		t.Fatalf("the only version 1 pair still needs its source, got allowed=%t gate=%s reason=%s", allowed, gate, reason)
	}
	if err := c.Create(t.Context(), pod("new-decoder", v1beta1.DecoderComponent, "1", "v3")); err != nil {
		t.Fatal(err)
	}
	if allowed, _, reason := mayDrain(names); !allowed {
		t.Fatalf("both versions now have a decoder, but the source still waits: %s", reason)
	}
}

// Revision updates use the pods the engine lists.

// listedPodsPicture is a Component with one Instance under repair, whose
// pod carries the target or another revision, and what the two promotions
// that list the pods themselves must leave behind.
type listedPodsPicture struct {
	name       string
	podOnOther bool
	writes     int
	current    string
}

// listedPodsPictures: a live pod of another revision under an Instance
// under repair clears the current revision; a pod on the target keeps it.
func listedPodsPictures(target string) []listedPodsPicture {
	return []listedPodsPicture{
		{"a live pod of another revision under an Instance under repair clears the current revision", true, 1, ""},
		{"every pod on the target keeps the current revision", false, 0, target},
	}
}

// TestPromotionTheEngineAsksForReadsThePodsItLists: the promotion the
// engine asks for lists the Component's pods itself and decides from them
// as the end of the pass does from the pods it is handed.
func TestPromotionTheEngineAsksForReadsThePodsItLists(t *testing.T) {
	const target, other = irstatustest.Revision, irstatustest.OtherRevision
	for _, pic := range listedPodsPictures(target) {
		t.Run(pic.name, func(t *testing.T) {
			shape := publicationShape{name: "readySince/8", instances: 8}
			ir := publicationReplica(shape)
			rowRepairing(3)(&ir.Status)
			pods := publicationPods(ir, shape.instances)
			if pic.podOnOther {
				labelRevision(pods[3], other)
			}
			f := buildPublicationFixture(t, pic.name, ir, pods)
			r := f.pass.reconciler
			before := f.writes.Count()
			if err := buildPromoteCurrentRevision(r.statusWriter(), r.liveReader(), r.Client, f.pass.ir)(context.Background(), target); err != nil {
				t.Fatalf("promote the current revision: %v", err)
			}
			stored := f.storedStatus(t)
			if writes := f.writes.Count() - before; writes != pic.writes || stored.CurrentRevision != pic.current {
				t.Errorf("the promotion wrote %d times and left current=%q, want %d and %q", writes, stored.CurrentRevision, pic.writes, pic.current)
			}
		})
	}
}

// TestRecordUpdateRevisionReadsThePodsItLists: the record of a new update
// revision that the current revision already names lists the Component's
// pods itself and decides the current revision from them: cleared while
// a live pod of another revision runs under an Instance under repair, kept
// when every pod carries it. The update revision moves either way.
func TestRecordUpdateRevisionReadsThePodsItLists(t *testing.T) {
	const target, other = irstatustest.Revision, irstatustest.OtherRevision
	for _, pic := range listedPodsPictures(target) {
		t.Run(pic.name, func(t *testing.T) {
			shape := publicationShape{name: "readySince/8", instances: 8}
			ir := publicationReplica(shape)
			ir.Status.UpdateRevision = other
			rowRepairing(3)(&ir.Status)
			pods := publicationPods(ir, shape.instances)
			if pic.podOnOther {
				labelRevision(pods[3], other)
			}
			f := buildPublicationFixture(t, pic.name, ir, pods)
			r := f.pass.reconciler
			before := f.writes.Count()
			record := buildRecordUpdateRevision(r.statusWriter(), r.liveReader(), r.Client, f.pass.ir, f.pass.plan, everyNodePresent{})
			if err := record(context.Background(), target); err != nil {
				t.Fatalf("record the update revision: %v", err)
			}
			stored := f.storedStatus(t)
			if writes := f.writes.Count() - before; writes != 1 || stored.UpdateRevision != target || stored.CurrentRevision != pic.current {
				t.Errorf("the record wrote %d times and left current=%q update=%q, want 1 write, current=%q and update=%q", writes, stored.CurrentRevision, stored.UpdateRevision, pic.current, target)
			}
		})
	}
}

// An instance row owns the values in its snapshot.

func TestInstanceRowSnapshotOwnsItsFields(t *testing.T) {
	source := rowWithEveryFieldSet()
	before := source.DeepCopy()
	rows := indexInstanceRows([]v1beta1.OMENativeInstanceStatus{source}, 0)
	owner := &v1beta1.InferenceReplica{}
	first := rows.snapshot(owner).Instances[source.Index]
	second := rows.snapshot(owner).Instances[source.Index]
	first.NodesOccupied[0] = ""
	first.Conditions[0].Reason = ""
	first.Announced[0] = ""
	*first.ReadySince = metav1.Time{}
	first.Operation.Step = ""
	first.Operation.HintTargetNodes[0] = ""
	*first.Operation.SurgeIndex = -1
	*first.Operation.CapacityRefusedAt = metav1.Time{}
	*first.Operation.PlacementWaitSince = metav1.Time{}
	first.LastFailure.Reason = ""
	*first.LastFailure.ExitCode = -1
	if !reflect.DeepEqual(source, *before) {
		t.Fatal("changing a snapshot changed the stored row")
	}
	if !reflect.DeepEqual(second, v1beta1convert.InstanceStatusToWorkload(*before)) {
		t.Fatal("changing one snapshot changed another snapshot")
	}
}

// A replica waits while its spec trails the parent service.

// TestWireCoordinationGates_PlanGateHoldsWhileTheSpecTrailsTheService shows
// what a replica's pass answers when it runs between an operator's change
// of the service and the service controller's write of the changed spec.
// The service is at generation 2 and the replica still holds the spec
// written for generation 1, so its roll target may be one the operator has
// already replaced: the plan gate holds every start. Once the projector's
// write carries generation 2 the same gate admits.
func TestWireCoordinationGates_PlanGateHoldsWhileTheSpecTrailsTheService(t *testing.T) {
	g := gomega.NewWithT(t)
	engineIR := mkIR(v1beta1.EngineComponent, 1)
	setParentGenStamp(engineIR, 1)
	r, _ := newReconciler(t, engineIR)
	parent := mkSequentialParent()

	input := r.buildReconcileInput(context.Background(), engineIR, engineIR.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	r.wireCoordinationGates(context.Background(), &input, engineIR, parent, coordination.GroupDefaults{}, specTargetRevision(engineIR))
	g.Expect(input.PlanGate).NotTo(gomega.BeNil(), "the plan seam must be wired beside the update gate")

	allowed, gate, reason := input.PlanGate()
	g.Expect(allowed).To(gomega.BeFalse(), "the service changed and the changed spec has not arrived: no start is admitted")
	g.Expect(gate).To(gomega.Equal(workloadtypes.RolloutHoldGate(v1beta1.RolloutHoldGatePlan)))
	g.Expect(reason).To(gomega.And(gomega.ContainSubstring("generation 2"), gomega.ContainSubstring("generation 1")))

	setParentGenStamp(engineIR, 2)
	allowed, _, _ = input.PlanGate()
	g.Expect(allowed).To(gomega.BeTrue(), "a spec written for the service's generation is the plan again")
}
