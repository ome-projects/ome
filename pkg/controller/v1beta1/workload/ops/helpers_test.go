package ops

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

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
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	scheduling "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/gang"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podgroup"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// This package's test names for the fixture package's builders.
const testRevisionHashLegacy = fixture.InstanceRevisionHash

var (
	legacyBoolPtr                       = ptr.To[bool]
	legacyComponentPlan                 = fixture.SinglePodPlan
	legacyEngineRevisionKey             = fixture.EngineRevisionKey
	legacyEnsureTargetCR                = fixture.EnsureTargetRevision
	legacyEnsureTargetCRWithMeta        = fixture.EnsureTargetRevisionWithMeta
	legacyFoldServingIntoPodReady       = fixture.MarkPodReadyAt
	legacyFromV1beta1Op                 = fixture.OperationFromAPI
	legacyInstanceIR                    = fixture.InferenceReplica
	legacyInstanceStatuses              = fixture.InstanceStatuses
	legacyInstanceStatusesOnIR          = fixture.StoredInstanceStatuses
	legacyIRName                        = fixture.InferenceReplicaName
	legacyISVCReadyAtIncarnation        = fixture.ServiceWithReadyInstance
	legacyMinimalISVC                   = fixture.MinimalInferenceService
	legacyMultiPodComponentPlan         = fixture.LeaderWorkerPlan
	legacyNewFakeClient                 = fixture.FakeClient
	legacyNewFakeClientWithInterceptors = fixture.FakeClientWithInterceptors
	legacyPodAtIncarnation              = fixture.PodAtRecreation
	legacyPodForInstance                = fixture.PodForInstance
	legacyRemoveInstance                = fixture.RemoveInstanceOnReplica
	legacyResetExpectations             = fixture.ResetExpectations
	legacyRunningPodAtRevision          = fixture.ServingPodWithImage
	legacySeedRunningRevision           = fixture.SeedRunningRevision
	legacySeedRunningRevisionWithMeta   = fixture.SeedRunningRevisionWithMeta
	legacySliceWithEndpoint             = fixture.EndpointSliceForPod
	legacyStampPodRevisionHash          = fixture.LabelPodWithRevision
	legacyStoredRevision                = fixture.StoredRevision
	legacyTargetSpecImage               = fixture.PodSpecWithImage
	legacyTestDeps                      = fixture.Deps
	legacyTestInput                     = fixture.ReconcileInput
	legacyTestPodLabels                 = fixture.PodLabels
	legacyToV1beta1Op                   = fixture.OperationToAPI
)

type terminalMutationStore struct {
	ownerUID   k8stypes.UID
	statuses   map[int32]workload.InstanceStatus
	retryBlock map[string]workload.RetryBlock
	readErr    error
	applyErr   error
	applyCall  int
	writes     int
	log        *[]string
}

func (s *terminalMutationStore) apply(
	_ context.Context,
	mutations []workload.InstanceMutation,
	targetRevision string,
	mutateRetryBlock func(*workload.RetryBlock) workload.RetryBlockDisposition,
) error {
	s.applyCall++
	if s.log != nil {
		*s.log = append(*s.log, "status")
	}
	if s.readErr != nil {
		return s.readErr
	}
	snapshot := workload.InstanceMutationSnapshot{
		OwnerUID:  s.ownerUID,
		Instances: cloneTerminalStatuses(s.statuses),
	}
	for _, mutation := range mutations {
		if mutation.BatchPrecondition != nil && !mutation.BatchPrecondition(snapshot) {
			return workload.ErrStatusMutationPrecondition
		}
	}

	next := cloneTerminalStatuses(s.statuses)
	type callback struct {
		fn      func(*workload.InstanceStatus, *workload.InstanceStatus)
		before  *workload.InstanceStatus
		current *workload.InstanceStatus
	}
	callbacks := make([]callback, 0, len(mutations))
	changed := false
	for _, mutation := range mutations {
		current, found := next[mutation.Index]
		if mutation.Remove {
			if !found {
				continue
			}
			before := cloneTerminalStatus(current)
			if mutation.Precondition != nil && !mutation.Precondition(&before) {
				continue
			}
			delete(next, mutation.Index)
			changed = true
			if mutation.OnCommit != nil {
				callbacks = append(callbacks, callback{fn: mutation.OnCommit, before: &before})
			}
			continue
		}
		if !found {
			current = workload.InstanceStatus{Index: mutation.Index}
		}
		before := cloneTerminalStatus(current)
		if mutation.Precondition != nil && !mutation.Precondition(&before) {
			continue
		}
		if !mutation.Mutate(&current) {
			continue
		}
		next[mutation.Index] = current
		changed = true
		if mutation.OnCommit != nil {
			committed := cloneTerminalStatus(current)
			callbacks = append(callbacks, callback{fn: mutation.OnCommit, before: &before, current: &committed})
		}
	}
	nextRetryBlocks := cloneTerminalRetryBlocks(s.retryBlock)
	retryBlockChanged := false
	if mutateRetryBlock != nil {
		block, found := nextRetryBlocks[targetRevision]
		if !found {
			block = workload.RetryBlock{TargetRevision: targetRevision}
		}
		switch mutateRetryBlock(&block) {
		case workload.RetryBlockPersist:
			block.TargetRevision = targetRevision
			nextRetryBlocks[targetRevision] = block
			retryBlockChanged = true
		case workload.RetryBlockRemove:
			if found {
				delete(nextRetryBlocks, targetRevision)
				retryBlockChanged = true
			}
		}
	}
	if !changed && !retryBlockChanged {
		return nil
	}
	if s.applyErr != nil {
		return s.applyErr
	}
	s.statuses = next
	s.retryBlock = nextRetryBlocks
	s.writes++
	for _, callback := range callbacks {
		callback.fn(callback.before, callback.current)
	}
	return nil
}

func cloneTerminalRetryBlocks(in map[string]workload.RetryBlock) map[string]workload.RetryBlock {
	out := make(map[string]workload.RetryBlock, len(in))
	for revision, block := range in {
		copy := block
		if block.NextRetryAt != nil {
			next := *block.NextRetryAt
			copy.NextRetryAt = &next
		}
		if block.FirstFailureAt != nil {
			first := *block.FirstFailureAt
			copy.FirstFailureAt = &first
		}
		if block.LastFailureAt != nil {
			last := *block.LastFailureAt
			copy.LastFailureAt = &last
		}
		out[revision] = copy
	}
	return out
}

func cloneTerminalStatuses(in map[int32]workload.InstanceStatus) map[int32]workload.InstanceStatus {
	out := make(map[int32]workload.InstanceStatus, len(in))
	for index, status := range in {
		out[index] = cloneTerminalStatus(status)
	}
	return out
}

func cloneTerminalStatus(status workload.InstanceStatus) workload.InstanceStatus {
	out := status
	if status.Operation != nil {
		operation := *status.Operation
		operation.HintTargetNodes = append([]string(nil), status.Operation.HintTargetNodes...)
		if status.Operation.SurgeIndex != nil {
			surge := *status.Operation.SurgeIndex
			operation.SurgeIndex = &surge
		}
		out.Operation = &operation
	}
	out.NodesOccupied = append([]string(nil), status.NodesOccupied...)
	out.Conditions = append([]metav1.Condition(nil), status.Conditions...)
	return out
}

func terminalStatusFixture(index int32) workload.InstanceStatus {
	surge := int32(9)
	started := metav1.NewTime(time.Date(2026, time.August, 15, 10, 0, 0, 987654321, time.UTC))
	return workload.InstanceStatus{
		Index:           index,
		Incarnation:     7,
		Phase:           workload.InstancePhaseUpdating,
		RunningRevision: "rev-old",
		TargetRevision:  "rev-new",
		ActiveOrdinal:   1,
		PodCount:        8,
		ReadyPodCount:   7,
		Operation: &workload.InstanceOperation{
			ID:              "gang-update-7",
			Type:            workload.InstanceOperationUpdate,
			Step:            workload.UpdateStepSurge,
			RequestUUID:     "request-a",
			TargetRevision:  "rev-new",
			RetryCount:      2,
			Reason:          "rollout",
			FromNode:        "node-a",
			HintTargetNodes: []string{"node-b", "node-c"},
			SurgeIndex:      &surge,
			StartedAt:       started,
			LastProgressAt:  started,
			Deadline:        metav1.NewTime(started.Add(time.Hour)),
		},
	}
}

// minReadyWindowStart is the fake "now" every test below anchors on.
var minReadyWindowStart = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// podReadyAt appends a PodReady=True condition whose lastTransitionTime is
// readyAt — the timestamp the availability rule measures from.
func podReadyAt(pod *corev1.Pod, readyAt time.Time) {
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type:               corev1.PodReady,
		Status:             corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(readyAt),
	})
}

// nonSurgeFixture is one Instance with a roll in flight and one pod. The
// caller decorates the pod, edits the input or the plan, then runs a pass
// and reads the row back.
type nonSurgeFixture struct {
	isvc       *v1beta1.InferenceService
	c          client.Client
	targetCR   *appsv1.ControllerRevision
	targetSpec *corev1.PodSpec
	pod        *corev1.Pod
	strategy   workload.UpdateStrategyType
	// blocks records every RetryBlock the pass asked to write.
	blocks *[]string
}

// inPlaceInFlightFixture seeds an in-place patch already stamped on the
// row: Phase=Updating, Op{Update, InPlace} at the target, and the pod it
// is patching still on the running revision's image.
func inPlaceInFlightFixture(t *testing.T) *nonSurgeFixture {
	t.Helper()
	legacyResetExpectations(t)
	isvc, ir, _ := inPlaceRollWithoutPods(t)
	ir.Status.InstanceStatuses[0].Operation.Strategy = string(v1beta1.UpdateStrategyInPlaceIfPossible)
	targetSpec := legacyTargetSpecImage("llama:v2")
	pod := legacyPodAtIncarnation(isvc, 0, 1, false /* not ready */, false /* not serving */)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v1"}}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, targetSpec)
	return &nonSurgeFixture{
		isvc: isvc, c: c, targetCR: tcr, targetSpec: targetSpec, pod: pod,
		strategy: workload.UpdateStrategyInPlaceIfPossible,
	}
}

// recreateDrainInFlightFixture seeds a recreate already stamped on the
// row: Phase=Updating, Op{Update, Drain} at the bumped Incarnation. The
// pod the caller supplies decides which phase of the step the pass lands
// in — an old-incarnation pod keeps it in Phase A, a bumped one in C.
func recreateDrainInFlightFixture(t *testing.T) *nonSurgeFixture {
	t.Helper()
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 2)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod},
	}
	targetSpec := legacyTargetSpecImage("llama:v2")
	c := legacyNewFakeClient(t, isvc, ir)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, targetSpec)

	live := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), live); err != nil {
		t.Fatalf("re-read IR: %v", err)
	}
	live.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	live.Status.InstanceStatuses[0].Incarnation = 2
	live.Status.InstanceStatuses[0].TargetRevision = tcr.Name
	live.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		ID:             "update-0-1",
		Type:           v1beta1.InstanceOperationUpdate,
		Step:           workload.UpdateStepDrain,
		TargetRevision: tcr.Name,
		Strategy:       string(v1beta1.UpdateStrategyRecreatePod),
		StartedAt:      metav1.NewTime(time.Now().Add(-time.Minute)),
		LastProgressAt: metav1.NewTime(time.Now().Add(-time.Minute)),
		Deadline:       metav1.NewTime(time.Now().Add(29 * time.Minute)),
	}
	if err := c.Status().Update(context.Background(), live); err != nil {
		t.Fatalf("seed the in-flight recreate: %v", err)
	}
	return &nonSurgeFixture{
		isvc: isvc, c: c, targetCR: tcr, targetSpec: targetSpec,
		strategy: workload.UpdateStrategyRecreatePod,
	}
}

// input builds a fresh ReconcileInput and wires the RetryBlock recorder.
func (f *nonSurgeFixture) input() workload.ReconcileInput {
	in := legacyTestInput(f.isvc, f.c, workload.ComponentEngine)
	in.ObservedState.UpdateRevision = f.targetCR.Name
	blocks := &[]string{}
	f.blocks = blocks
	in.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		b := workload.RetryBlock{TargetRevision: rev}
		if d := mutate(&b); d != workload.RetryBlockUnchanged {
			*blocks = append(*blocks, rev)
		}
		return nil
	}
	return in
}

// nonSurgeOutcome is everything a pass over an in-flight roll may move.
type nonSurgeOutcome struct {
	done        bool
	phase       v1beta1.OMENativeInstancePhase
	step        string
	incarnation int64
	failed      bool
	blocks      int
	podSurvives bool
	// podImage is the image on the observed pod after the pass, so an
	// edit that silently changed what was written to it is visible.
	podImage string
}

// run drives one pass with pods and reports what moved. tweak may edit
// the input and the plan the way an operator config change would.
func (f *nonSurgeFixture) run(t *testing.T, pods []*corev1.Pod, tweak func(*workload.ReconcileInput, *workload.ComponentPlan)) nonSurgeOutcome {
	t.Helper()
	in := f.input()
	plan := legacyComponentPlan(f.strategy, nil)
	if tweak != nil {
		tweak(&in, &plan)
	}
	deps := workload.Deps{Client: f.c, Recorder: record.NewFakeRecorder(32)}
	done, err := UpdateWithPods(context.Background(), deps, in, plan, plan.Instances[0], f.targetCR, f.targetSpec, pods)
	if err != nil {
		t.Fatalf("UpdateWithPods: %v", err)
	}
	s := legacyInstanceStatusesOnIR(f.c, f.isvc, workload.ComponentEngine)[0]
	out := nonSurgeOutcome{
		done:        done,
		phase:       s.Phase,
		incarnation: s.Incarnation,
		failed:      s.LastFailure != nil,
		blocks:      len(*f.blocks),
		podSurvives: true,
	}
	if s.Operation != nil {
		out.step = s.Operation.Step
	}
	if len(pods) > 0 {
		fresh := &corev1.Pod{}
		err := f.c.Get(context.Background(), client.ObjectKeyFromObject(pods[0]), fresh)
		out.podSurvives = err == nil
		if err == nil && len(fresh.Spec.Containers) > 0 {
			out.podImage = fresh.Spec.Containers[0].Image
		}
	}
	return out
}

// terminatingPod deletes pod through a finalizer so the fake client keeps
// the object with a deletionTimestamp — what the live List hands a pass
// over a pod the apiserver has not collected yet.
func terminatingPod(t *testing.T, c client.Client, pod *corev1.Pod) *corev1.Pod {
	t.Helper()
	ctx := context.Background()
	live := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), live); err != nil {
		t.Fatalf("re-read pod %s: %v", pod.Name, err)
	}
	live.Finalizers = append(live.Finalizers, "ome.io/test-hold")
	if err := c.Update(ctx, live); err != nil {
		t.Fatalf("pin pod %s with a finalizer: %v", pod.Name, err)
	}
	if err := c.Delete(ctx, live); err != nil {
		t.Fatalf("delete pod %s: %v", pod.Name, err)
	}
	out := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), out); err != nil {
		t.Fatalf("re-read terminating pod %s: %v", pod.Name, err)
	}
	if out.DeletionTimestamp == nil {
		t.Fatalf("pod %s did not become Terminating", pod.Name)
	}
	return out
}

// configChange is one operator-config edit under a short name.
type configChange struct {
	name  string
	tweak func(*workload.ReconcileInput, *workload.ComponentPlan)
}

// configChangeCases is the set of knobs an in-flight roll must not read.
// retryBlockHistoryLimit has no field here on purpose:
// it is consumed by the status writer's end-of-pass prune, so what an
// update pass owes it is to write no RetryBlock at all — which every
// case here asserts through the outcome's block count.
func configChangeCases() []configChange {
	return []configChange{
		{
			name: "update retry policy",
			tweak: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.UpdateRetryPolicy = &workload.RetryPolicy{
					MaxAttempts: 7, InitialDelay: time.Minute, MaxDelay: time.Hour, Multiplier: 2,
				}
			},
		},
		{
			name: "force-delete policy",
			tweak: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.ForceDelete = fdPolicy()
			},
		},
		{
			name: "scale-down cadence",
			tweak: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.ScaleDownRequeueInterval = 90 * time.Second
			},
		},
		{
			name: "requeue cadence",
			tweak: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.Requeue = workload.RequeueIntervals{Operation: 11 * time.Minute, Gate: 7 * time.Minute}
			},
		},
		{
			name: "gang schedule clamp",
			tweak: func(_ *workload.ReconcileInput, plan *workload.ComponentPlan) {
				plan.GangScheduleTimeout = &workload.GangScheduleTimeoutClamp{Min: time.Minute, Max: 10 * time.Minute}
			},
		},
		{
			name: "migration audit caps",
			tweak: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.MigrationAudit = &workload.MigrationAuditPolicy{MaxInFlight: 1, MaxPerWindow: 2, Window: time.Hour}
			},
		},
		{
			name: "superseded RetryBlock history",
			tweak: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.ObservedState.RetryBlocks = []workload.RetryBlock{
					{TargetRevision: "llama-70b-engine-stale001", State: workload.RetryBlockHeld},
					{TargetRevision: "llama-70b-engine-stale002", State: workload.RetryBlockBackoff},
				}
			},
		},
	}
}

// gangSurgeTargetMarkerAt reports the live replacement marker as the row
// shows it: Creating at the GangSurgeTarget step, pinned to revision.
func gangSurgeTargetMarkerAt(row *workload.InstanceStatus, revision string) bool {
	return row != nil && row.Phase == workload.InstancePhaseCreating &&
		row.Operation != nil && row.Operation.Type == workload.InstanceOperationUpdate &&
		row.Operation.Step == workload.UpdateStepGangSurgeTarget &&
		row.Operation.TargetRevision == revision
}

// releaseTerminatingPod drops the finalizer terminatingPod pinned, so the
// fake client collects the object the way the apiserver does once the
// kubelet has acknowledged the deletion.
func releaseTerminatingPod(t *testing.T, c client.Client, pod *corev1.Pod) {
	t.Helper()
	ctx := context.Background()
	live := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), live); err != nil {
		t.Fatalf("re-read terminating pod %s: %v", pod.Name, err)
	}
	live.Finalizers = nil
	if err := c.Update(ctx, live); err != nil {
		t.Fatalf("release pod %s: %v", pod.Name, err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("pod %s still exists after its finalizer was released: %v", pod.Name, err)
	}
}

// gangPodNames names the leader and worker pods of a gang Instance the
// gang surge fixtures seed, as the drain gate is asked about them.
func gangPodNames(isvc *v1beta1.InferenceService, instanceIdx int32) []string {
	return []string{
		query.PodName(isvc.Name, workload.ComponentEngine, instanceIdx, "leader", 0),
		query.PodName(isvc.Name, workload.ComponentEngine, instanceIdx, "worker", 0),
	}
}

// sameNames reports whether two name lists hold the same names in any order.
func sameNames(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	seen := map[string]int{}
	for _, name := range got {
		seen[name]++
	}
	for _, name := range want {
		if seen[name] == 0 {
			return false
		}
		seen[name]--
	}
	return true
}

// Pod deletion tests share a clock, node conditions and a record of API calls.

// fdNow is the time the test clock reports for pod deletion.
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

// recordedDeleteOpts holds the grace period and pod identity sent to the API server.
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

// fdTerminatingPod represents a pod waiting for deletion with the given finalizers.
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

// Worker shutdown tests use the same pod labels and deletion times.

// leaderGoneBound is the grace the tests set on the replica's lifecycle.
const leaderGoneBound = 30 * time.Second

// memberPod is one pod of Instance 0 as a pass lists it: its runner, the
// count of the set it was built with, and a termination grace of 480 s in
// its spec.
func memberPod(name, runner string, built int64) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "prod",
			UID:       k8stypes.UID(name + "-uid"),
			Labels: map[string]string{
				query.LabelRunner:              runner,
				query.LabelInstanceIdx:         "0",
				query.LabelInstanceIncarnation: strconv.FormatInt(built, 10),
			},
		},
		Spec: corev1.PodSpec{
			NodeName:                      "node-a",
			TerminationGracePeriodSeconds: ptrInt64(480),
			Containers:                    []corev1.Container{{Name: "main", Image: "test:v1"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

// endingIn shows pod as a pod deleted with grace seconds to stop, of which
// left remain at fdNow.
func endingIn(pod *corev1.Pod, grace int64, left time.Duration) *corev1.Pod {
	at := metav1.NewTime(fdNow.Add(left))
	pod.DeletionTimestamp = &at
	pod.DeletionGracePeriodSeconds = &grace
	return pod
}

// Migration tests control deadlines, drain the source and record who receives each event.

// deleteExtraBatch reports whether one scale-down pass removed the extra instance from status.
func (f *migFixture) deleteExtraBatch(t *testing.T, idx int32) bool {
	t.Helper()
	legacyResetExpectations(t)
	for _, pod := range f.listPods(t) {
		if pod.UID != "" {
			continue
		}
		pod.UID = k8stypes.UID(pod.Name + "-uid")
		if err := f.c.Update(context.Background(), pod); err != nil {
			t.Fatalf("assign fake Pod UID: %v", err)
		}
	}
	input := f.input(t)
	input.ApplyInstanceMutationsWithRetryBlock = f.applyInstanceMutationsWithRetryBlock
	_, err := DeleteBatch(
		context.Background(),
		f.deps(),
		input,
		f.plan,
		[]int32{idx},
		query.BucketPodsByInstanceIdx(f.listPods(t)),
	)
	if err != nil {
		t.Fatalf("DeleteBatch extra %d: %v", idx, err)
	}
	return findInstanceStatusOnIRForFixture(t, f, idx) == nil
}

// withFakeClock wires a fake clock into the fixture and returns it.
func (f *migFixture) withFakeClock() *clocktesting.FakeClock {
	clk := clocktesting.NewFakeClock(time.Now())
	f.clk = clk
	return clk
}

// mkMigRecordWithDeadline uses the deadline from the test clock.
func mkMigRecordWithDeadline(uuid string, sourceIdx int32, fromNode string, deadline time.Time) workload.MigrationRecord {
	rec := mkMigRecord(uuid, sourceIdx, fromNode)
	rec.Deadline = metav1.NewTime(deadline)
	return rec
}

// driveToDrainingDrainIncomplete stops when the source begins draining and its endpoint still reports Ready.
func driveToDrainingDrainIncomplete(t *testing.T, f *migFixture, uuid string) {
	t.Helper()
	for i := 0; i < 8; i++ {
		done, accepted := f.pass(t, uuid)
		if done || !accepted {
			t.Fatalf("pass %d: got done=%v accepted=%v, want in-flight", i+1, done, accepted)
		}
		if f.record(t, uuid).Phase == workload.MigrationPhaseDraining {
			return
		}
		f.react(t)
	}
	t.Fatalf("fixture never reached Draining; record=%+v", *f.record(t, uuid))
}

// migrationEventRecipients keeps the object that each event is sent to.
type migrationEventRecipients struct {
	*record.FakeRecorder
	recipients []runtime.Object
}

// Eventf notes the receiving object before the recorder formats the event.
func (r *migrationEventRecipients) Eventf(object runtime.Object, eventType, reason, format string, arguments ...any) {
	r.recipients = append(r.recipients, object)
	r.FakeRecorder.Eventf(object, eventType, reason, format, arguments...)
}

// In-place update tests change the pod template's metadata while keeping the same image.

// labelRoll is a single-pod Instance, Ready and serving, whose running and
// target revisions record the same image under previous and target: a
// metadata-only diff an in-place step applies without replacing a container.
type labelRoll struct {
	isvc   *v1beta1.InferenceService
	pod    *corev1.Pod
	c      client.Client
	target *appsv1.ControllerRevision
	spec   *corev1.PodSpec
	plan   workload.ComponentPlan
}

func newLabelRoll(t *testing.T, podLabels, podAnnotations map[string]string, previous, target *metav1.ObjectMeta) *labelRoll {
	t.Helper()
	fixture.ResetExpectations(t)
	isvc, ir := fixture.ServiceWithReadyInstance("llama-70b", "prod", 1)
	spec := fixture.PodSpecWithImage("example.com/app:v1")
	pod := fixture.ServingPodWithImage(isvc, 0, 1, "example.com/app:v1")
	for k, v := range podLabels {
		pod.Labels[k] = v
	}
	pod.Annotations = podAnnotations
	c := fixture.FakeClient(t, isvc, ir, pod)
	fixture.SeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, spec, previous)
	targetCR := fixture.EnsureTargetRevisionWithMeta(t, c, isvc, spec, target)
	markNotReady := false
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: &markNotReady})
	return &labelRoll{isvc: isvc, pod: pod, c: c, target: targetCR, spec: spec, plan: plan}
}

func (r *labelRoll) livePod(t *testing.T) *corev1.Pod {
	t.Helper()
	got := &corev1.Pod{}
	if err := r.c.Get(context.Background(), client.ObjectKeyFromObject(r.pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	return got
}

// These helpers identify pods reported ready by the kubelet.

const (
	createNamesOwner     = "llama-70b"
	createNamesNamespace = "prod"
	createNamesRevision  = "llama-70b-engine-5f7d9c2b1a"
)

// reportedReadyPod is a pod whose kubelet reports it Running and Ready.
func reportedReadyPod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: createNamesNamespace},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
}

// These helpers build single pods and gangs with different readiness conditions.

// podOf is one pod of a single-pod Instance serving on rev's hash, with
// the given changes.
func podOf(index int32, hash string, changes ...func(*corev1.Pod)) *corev1.Pod {
	return gangPodOf(index, workload.RunnerDefault, hash, changes...)
}

func gangPodOf(index int32, runner, hash string, changes ...func(*corev1.Pod)) *corev1.Pod {
	pod := servingPodOf(workload.ComponentEngine, index, runner, 0)
	pod.Labels[query.LabelRevisionHash] = hash
	for _, change := range changes {
		change(pod)
	}
	return pod
}

// gateLost takes the serving gate away, as a drain or an operator's hold
// leaves a pod, with the kubelet's PodReady folded from it.
func gateLost(pod *corev1.Pod) {
	fixture.SetCondition(pod, podreadiness.ConditionType, corev1.ConditionFalse, createFinishNow.Add(-time.Minute))
	fixture.SetCondition(pod, corev1.PodReady, corev1.ConditionFalse, createFinishNow.Add(-time.Minute))
}

// Ready pods share a clock for testing availability times.

// createFinishNow is the pass's clock: an hour after every pod became Ready.
var createFinishNow = fixture.Epoch

// servingPodOf is one pod of an Instance as the renderer names and labels
// it, serving on the fixture's revision since an hour before the pass.
func servingPodOf(component workload.ComponentType, index int32, runner string, ordinal int32) *corev1.Pod {
	pod := fixture.ServingPod(query.PodName(createNamesOwner, component, index, runner, ordinal))
	pod.Namespace = createNamesNamespace
	pod.UID = k8stypes.UID("uid-" + pod.Name)
	for key, value := range fixture.PodLabels(createNamesOwner, component, index, runner, 1, ordinal) {
		pod.Labels[key] = value
	}
	return pod
}

// These helpers rebuild a gang and observe the placement of its replacement pods.

type domainRebuild struct {
	recreateRoll
	group *scheduling.PodGroup
	nodes []*corev1.Node
}

func runningGangOfTwo(t *testing.T) *domainRebuild {
	t.Helper()
	plan, inst, runners := multiPodPlanWithTopologyKey(1, "example.com/domain")
	owner := basicISVC()
	owner.Name, owner.Namespace = "example-model", "team-a"
	group, err := podgroup.BuildPodGroup(owner, testISVCGVK, owner.Name, plan, 0, inst)
	if err != nil {
		t.Fatal(err)
	}
	group.UID = "original-group"
	roll := &domainRebuild{recreateRoll: recreateRoll{
		plan: plan, inst: inst, recreationCount: 2,
		target: &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "example-model-engine-v2"}},
		input: workload.ReconcileInput{
			OwnerObject: owner, OwnerGVK: testISVCGVK, Key: testKey(owner, plan.Component),
			DesiredSpec: workload.WorkloadDesiredSpec{PodSpec: &corev1.PodSpec{
				Containers: []corev1.Container{{Name: "runner", Image: "example.com/runtime:v2"}},
			}, GangSchedulingAvailable: true},
			GangDomainFullGrace:     time.Minute,
			WriteAggregateCondition: func(context.Context, metav1.Condition) error { return nil },
		},
	}, group: group}
	objects := []client.Object{group}
	for i, name := range []string{"node-a", "node-b", "node-c"} {
		domain := "west"
		if i == len(runners) {
			domain = "east"
		}
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{plan.TopologyKey: domain}}}
		roll.nodes = append(roll.nodes, node)
		objects = append(objects, node)
		if i < len(runners) {
			spec := roll.input.DesiredSpec.PodSpec.DeepCopy()
			spec.Containers[0].Image = "example.com/runtime:v1"
			pod, err := testRenderWithRevision(owner, spec, nil, plan, inst, runners[i], 0, "v1")
			if err != nil {
				t.Fatal(err)
			}
			pod.Spec.NodeName, pod.Status.Phase = name, corev1.PodRunning
			objects = append(objects, pod)
			roll.oldPods = append(roll.oldPods, pod)
		}
	}
	roll.deps.Client = fakeclient.New(t, fakeclient.WithTypes(scheduling.AddToScheme), fakeclient.WithObjects(objects...),
		fakeclient.WithIndex(&scheduling.PodGroup{}, gang.PodGroupControllerUIDIndexField, gang.PodGroupControllerUIDIndexExtractor),
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor))
	roll.deps.Expectations = workload.NewExpectations()
	return roll
}

func (r *domainRebuild) observeGroup(t *testing.T) {
	t.Helper()
	r.input.Gangs = workload.NewGangObservations()
	r.deps.NodePresence = query.NewNodeLookup(r.deps.NodeReaders())
	keys, err := gang.EnsurePodGroupsWithState(t.Context(), r.deps, r.input, r.plan, gang.PodGroupReconcileState{})
	if err != nil {
		t.Fatal(err)
	}
	r.plan.InstanceTopologyKeys = keys
}

func (r *domainRebuild) removeOldGang(t *testing.T) {
	t.Helper()
	r.observeGroup(t)
	for _, pod := range r.oldPods {
		if err := r.deps.Client.Delete(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
	}
	r.oldPods = nil
	r.observeGroup(t)
	group := &scheduling.PodGroup{}
	if err := r.deps.Client.Get(t.Context(), client.ObjectKeyFromObject(r.group), group); err != nil || group.UID != r.group.UID {
		t.Fatalf("PodGroup after delete has UID %q, want %q: %v", group.UID, r.group.UID, err)
	}
}

func (r *domainRebuild) replacements(t *testing.T) []corev1.Pod {
	t.Helper()
	if _, err := r.planRebuiltSet(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.createMissingMembers(t.Context()); err != nil {
		t.Fatal(err)
	}
	var pods corev1.PodList
	if err := r.deps.Client.List(t.Context(), &pods); err != nil || len(pods.Items) != int(r.rebuilt.TotalPods()) {
		t.Fatalf("rebuilt %d pods, want %d: %v", len(pods.Items), r.rebuilt.TotalPods(), err)
	}
	return pods.Items
}

func (r *domainRebuild) keepOnlyRebuildLeader(t *testing.T, node int) {
	t.Helper()
	pods := r.replacements(t)
	for i := range pods {
		pod := &pods[i]
		r.deps.Expectations.ObservedCreate(r.input.Key.Namespace, r.input.Key.OwnerName, r.plan.Component, r.inst.Index)
		if pod.Labels[query.LabelRunner] == workload.RunnerWorker {
			if err := r.deps.Client.Delete(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			continue
		}
		pod.Spec.NodeName = r.nodes[node].Name
		if err := r.deps.Client.Update(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
		r.newPods = append(r.newPods, pod)
	}
}
