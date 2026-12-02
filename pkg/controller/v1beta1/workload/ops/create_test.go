package ops

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Every pod of a multi-pod Instance is stamped with its gang's
// deterministic PodGroup name. When that name is held by another
// controller, or by an object still being collected, a member created
// against it would join a group this owner does not control — so the
// create choke point withholds the members and leaves the row to the
// escalation pass instead of failing the whole reconcile.

// blockedGangFixture is the gang-surge fixture with its rejected member
// removed, so the pass reaches the create step, and the surge index
// classified as unusable.
func blockedGangFixture(t *testing.T, state workload.GangState) *gangRejectionFixture {
	t.Helper()
	legacyResetExpectations(t)
	f := newGangRejectionFixture(t, "OutOfmemory")
	if err := f.client.Delete(context.Background(), f.dead); err != nil {
		t.Fatalf("clear the pre-existing surge pod: %v", err)
	}
	f.input.Gangs = workload.NewGangObservations()
	f.input.Gangs.Record(f.surgeIndex, workload.GangObservation{
		Name:    query.PodGroupName(f.isvcName, workload.ComponentEngine, f.surgeIndex),
		State:   state,
		Message: "PodGroup is not usable by this owner",
	})
	return f
}

func gangPodCount(t *testing.T, f *gangRejectionFixture) int {
	t.Helper()
	pods := &corev1.PodList{}
	if err := f.client.List(context.Background(), pods, client.InNamespace(f.namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	return len(pods.Items)
}

// TestGangSurgeCreate_BlockedPodGroupNameWithholdsMembers: with no
// PodGroup callback wired, the create choke point itself is the gate —
// the replacement gang gets no members and the pass reports no progress
// rather than an error.
func TestGangSurgeCreate_BlockedPodGroupNameWithholdsMembers(t *testing.T) {
	f := blockedGangFixture(t, workload.GangStateOwnershipConflict)

	done, err := gangSurgeUpdate(context.Background(), f.deps, f.input, f.plan, f.plan.Instances[0], f.target)
	if err != nil {
		t.Fatalf("gangSurgeUpdate: %v", err)
	}
	if done {
		t.Fatal("gangSurgeUpdate reported done while its PodGroup name was unusable")
	}
	if got := gangPodCount(t, f); got != 0 {
		t.Fatalf("created %d members against a PodGroup name this owner cannot write", got)
	}
}

// TestGangSurgeCreate_BlockedPodGroupEnsureDefersToEscalation: the
// inline surge ensure reports the same collision as an error. That is
// classified evidence about one row, so the pass defers instead of
// taking every other Instance down with it.
func TestGangSurgeCreate_BlockedPodGroupEnsureDefersToEscalation(t *testing.T) {
	f := blockedGangFixture(t, workload.GangStateTerminating)
	f.deps.EnsureGangPodGroup = func(context.Context, workload.ReconcileInput, workload.ComponentPlan, workload.InstancePlan) (string, error) {
		return "", fmt.Errorf("%w: PodGroup is terminating", workload.ErrGangNameUnusable)
	}

	done, err := gangSurgeUpdate(context.Background(), f.deps, f.input, f.plan, f.plan.Instances[0], f.target)
	if err != nil {
		t.Fatalf("gangSurgeUpdate: got %v want the blocked name deferred, not an error", err)
	}
	if done {
		t.Fatal("gangSurgeUpdate reported done while its PodGroup name was still occupied")
	}
	if got := gangPodCount(t, f); got != 0 {
		t.Fatalf("created %d members while the PodGroup name was still occupied", got)
	}
}

// TestGangSurgeCreate_UnblockedGangStillCreates: the gate is scoped to
// the states that make a name unusable. A group this owner controls and
// can write gets its members, so the gate cannot quietly stall a healthy
// surge.
func TestGangSurgeCreate_UnblockedGangStillCreates(t *testing.T) {
	f := blockedGangFixture(t, workload.GangStateNone)

	if _, err := gangSurgeUpdate(context.Background(), f.deps, f.input, f.plan, f.plan.Instances[0], f.target); err != nil {
		t.Fatalf("gangSurgeUpdate: %v", err)
	}
	if got := gangPodCount(t, f); got == 0 {
		t.Fatal("a usable gang name must not withhold members")
	}
}

// Create-pass RetryBlock gate tests: a deadline-disposed create leaves
// its instance Failed-with-no-Operation — a fresh start — so without a
// gate the Create pass re-materializes pods at the same bad revision
// forever, bypassing the RetryBlock entirely. The gate applies ONLY to
// disposed fresh-starts (Phase=Failed with nil Operation, or no status
// slot at all) AND only when a block for the create's target revision
// exists — genuinely-new scale-ups with no block are untouched.

// createGateFixture builds the Create-pass analogue of retryGateFixture:
// an ISVC whose engine IR carries the supplied instance statuses (none →
// no IR seeded at all), the target CR matching DesiredSpec, a fake
// clock, and the recording MutateRetryBlock closure.
func createGateFixture(t *testing.T, t0 time.Time, insts ...v1beta1.OMENativeInstanceStatus) (*workload.ReconcileInput, workload.ComponentPlan, *appsv1.ControllerRevision, *[]retryBlockCall, client.Client, *v1beta1.InferenceService) {
	t.Helper()
	legacyResetExpectations(t)
	isvc := legacyMinimalISVC("llama-70b", "prod", 1)
	objs := []client.Object{isvc}
	if len(insts) > 0 {
		objs = append(objs, legacyInstanceIR(isvc, workload.ComponentEngine, insts...))
	}
	c := legacyNewFakeClient(t, objs...)
	tcr := legacyEnsureTargetCR(t, c, isvc, legacyTargetSpecImage("test:v1"))
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	input.Clock = clocktesting.NewFakeClock(t0)
	calls := &[]retryBlockCall{}
	input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		var b workload.RetryBlock
		if existing := workload.FindRetryBlock(input.ObservedState.RetryBlocks, rev); existing != nil {
			b = *existing
		} else {
			b = workload.RetryBlock{TargetRevision: rev}
		}
		d := mutate(&b)
		*calls = append(*calls, retryBlockCall{rev: rev, disposition: d, block: b})
		return nil
	}
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)
	return &input, plan, tcr, calls, c, isvc
}

// disposedFreshStart is the post-disposition instance status: Failed
// with no Operation.
func disposedFreshStart() v1beta1.OMENativeInstanceStatus {
	return v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceFailed}
}

// createGatePods lists every pod in the fixture namespace.
func createGatePods(t *testing.T, c client.Client, ns string) []corev1.Pod {
	t.Helper()
	list := &corev1.PodList{}
	if err := c.List(context.Background(), list, client.InNamespace(ns)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	return list.Items
}

// persistCalls filters the recorded MutateRetryBlock invocations down to
// actual writes (Persist / Remove) — idempotent Unchanged probes from
// the attempt-stamp flip don't count as block mutations.
func persistCalls(calls []retryBlockCall) []retryBlockCall {
	var out []retryBlockCall
	for _, c := range calls {
		if c.disposition != workload.RetryBlockUnchanged {
			out = append(out, c)
		}
	}
	return out
}

// TestCreate_RetryBlockHeld_DeniesFreshStart: (a) a Held block for the
// target revision denies re-materialization of a disposed fresh-start —
// no pods, no status writes, no requeue (Held has no time bound), and
// the operator warning stays the ONE emitted at the Held transition
// (the writer's dedup); repeated denied passes add nothing.
func TestCreate_RetryBlockHeld_DeniesFreshStart(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc := createGateFixture(t, t0, disposedFreshStart())

	// Arrive at Held the way production does: the disposition writer with
	// a nil (unconfigured) policy Holds on the first failure and emits
	// WarnRetryHeld exactly once.
	warns := &[]retryHeldWarning{}
	input.WarnRetryHeld = func(rev string, attempts int32, reason string) {
		*warns = append(*warns, retryHeldWarning{rev: rev, attempts: attempts, reason: reason})
	}
	if err := recordUpdateFailureInRetryBlock(context.Background(), *input, tcr.Name, "ImagePullBackOff", workload.CauseWorkload); err != nil {
		t.Fatalf("seed Held block: %v", err)
	}
	if len(*warns) != 1 {
		t.Fatalf("WarnRetryHeld at Held transition: got %d want 1", len(*warns))
	}
	input.ObservedState.RetryBlocks = []workload.RetryBlock{(*calls)[0].block}
	*calls = nil

	for pass := 0; pass < 2; pass++ {
		res, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr)
		if err != nil {
			t.Fatalf("create pass %d: %v", pass, err)
		}
		if res != (ctrl.Result{}) {
			t.Errorf("pass %d: Held denial must not requeue: got %+v", pass, res)
		}
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 0 {
		t.Errorf("Held block must deny materialization: got %d pod(s)", len(pods))
	}
	if len(*calls) != 0 {
		t.Errorf("denied create must not touch the block: %d MutateRetryBlock calls", len(*calls))
	}
	if len(*warns) != 1 {
		t.Errorf("denied passes must not re-warn: got %d want still 1", len(*warns))
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil {
		t.Errorf("denied instance mutated: phase=%q op=%v", s.Phase, s.Operation)
	}
}

// TestCreate_NoStatusHeldBlock_Denied: a Held block also gates an
// instance with NO status slot — scaling up onto a held revision would
// materialize the same wedged pods.
func TestCreate_NoStatusHeldBlock_Denied(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc := createGateFixture(t, t0)
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockHeld},
	}

	res, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if res != (ctrl.Result{}) {
		t.Errorf("Held denial must not requeue: got %+v", res)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 0 {
		t.Errorf("Held block must deny a no-status scale-up: got %d pod(s)", len(pods))
	}
	if len(*calls) != 0 {
		t.Errorf("denied create must not touch the block: %d calls", len(*calls))
	}
}

// TestCreate_RetryBlockOtherRevision_Allows: (b) a block for a DIFFERENT
// revision is a different RetrySubject — the create toward the current
// target proceeds.
func TestCreate_RetryBlockOtherRevision_Allows(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc := createGateFixture(t, t0, disposedFreshStart())
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: "some-OTHER-rev", State: workload.RetryBlockHeld},
	}

	if _, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr); err != nil {
		t.Fatalf("create: %v", err)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 1 {
		t.Fatalf("a block for another revision must not gate: got %d pod(s) want 1", len(pods))
	}
	if writes := persistCalls(*calls); len(writes) != 0 {
		t.Errorf("no block for the target — nothing to flip: %d write(s)", len(writes))
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceCreating {
		t.Errorf("allowed create must stamp Creating: got %q", s.Phase)
	}
}

// TestCreate_RetryBlockBackoffNotDue_Requeues: (c) a not-yet-due Backoff
// denies AND surfaces exactly the remaining interval as the pass
// wake-up, mirroring how the update path folds retryAfter.
func TestCreate_RetryBlockBackoffNotDue_Requeues(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc := createGateFixture(t, t0, disposedFreshStart())
	next := metav1.NewTime(t0.Add(37 * time.Second))
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockBackoff, NextRetryAt: &next},
	}

	res, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 0 {
		t.Errorf("not-yet-due Backoff must deny materialization: got %d pod(s)", len(pods))
	}
	if res.RequeueAfter != 37*time.Second {
		t.Errorf("RequeueAfter: got %v want exactly 37s", res.RequeueAfter)
	}
	if len(*calls) != 0 {
		t.Errorf("denied create must not touch the block: %d calls", len(*calls))
	}
}

// TestCreate_RetryBlockBackoffDue_AllowsAndFlips: (d) a due Backoff lets
// the create proceed, and the Creating attempt stamp — not the gate —
// flips the block to RetryInProgress so wave counting works for creates
// exactly as for updates.
func TestCreate_RetryBlockBackoffDue_AllowsAndFlips(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc := createGateFixture(t, t0, disposedFreshStart())
	next := metav1.NewTime(t0.Add(-1 * time.Second))
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockBackoff, AttemptsStarted: 1, NextRetryAt: &next},
	}

	if _, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr); err != nil {
		t.Fatalf("create: %v", err)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 1 {
		t.Fatalf("due Backoff must allow the create: got %d pod(s) want 1", len(pods))
	}
	writes := persistCalls(*calls)
	if len(writes) != 1 {
		t.Fatalf("attempt stamp must flip exactly once: got %d write(s)", len(writes))
	}
	w := writes[0]
	if w.rev != tcr.Name || w.disposition != workload.RetryBlockPersist {
		t.Errorf("flip write: got (rev=%q, disposition=%v) want (%q, Persist)", w.rev, w.disposition, tcr.Name)
	}
	if w.block.State != workload.RetryBlockRetryInProgress {
		t.Errorf("flipped state: got %q want %q", w.block.State, workload.RetryBlockRetryInProgress)
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceCreating {
		t.Errorf("allowed create must stamp Creating: got %q", s.Phase)
	}
}

// TestCreate_NewInstanceNoBlock_Unaffected: (e) a genuinely-new instance
// (no status slot, no block) passes the gate and creates — and its
// attempt stamp records nothing (a fresh start with no prior failure
// needs no block).
func TestCreate_NewInstanceNoBlock_Unaffected(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc := createGateFixture(t, t0)

	if _, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr); err != nil {
		t.Fatalf("create: %v", err)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 1 {
		t.Fatalf("fresh scale-up must materialize: got %d pod(s) want 1", len(pods))
	}
	if writes := persistCalls(*calls); len(writes) != 0 {
		t.Errorf("no-block start must persist nothing: %d write(s)", len(writes))
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceCreating {
		t.Errorf("fresh create must stamp Creating: got %q", s.Phase)
	}
}

// TestCreate_RetryBlockInProgressLive_Denies: while an authorized
// attempt is in flight elsewhere (a sibling's live Create attempt), a
// disposed fresh-start stays denied — exactly-one-attempt semantics,
// same as the update gate.
func TestCreate_RetryBlockInProgressLive_Denies(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc := createGateFixture(t, t0,
		disposedFreshStart(),
		v1beta1.OMENativeInstanceStatus{
			Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate},
		},
	)
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockRetryInProgress, AttemptsStarted: 1},
	}

	if _, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr); err != nil {
		t.Fatalf("create: %v", err)
	}
	for _, pod := range createGatePods(t, c, isvc.Namespace) {
		if pod.Labels[query.LabelInstanceIdx] == "0" {
			t.Errorf("live RetryInProgress must deny instance 0's fresh start: pod %s created", pod.Name)
		}
	}
	if writes := persistCalls(*calls); len(writes) != 0 {
		t.Errorf("denied create must not touch the block: %d write(s)", len(writes))
	}
}

// createGateGangPod fabricates one live gang member in the shape Render
// emits, addressed by runner and ordinal so a fixture can leave a named
// member of the set missing.
func createGateGangPod(t *testing.T, c client.Client, isvc *v1beta1.InferenceService, idx int32, runner string, ordinal int32) {
	t.Helper()
	labels := legacyTestPodLabels(isvc.Name, workload.ComponentEngine, idx, runner, 1, ordinal)
	labels[query.LabelRevisionHash] = testRevisionHashLegacy
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      query.PodName(isvc.Name, workload.ComponentEngine, idx, runner, ordinal),
			Namespace: isvc.Namespace,
			Labels:    labels,
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}},
	}
	if err := c.Create(context.Background(), pod); err != nil {
		t.Fatalf("seed live gang member %s: %v", pod.Name, err)
	}
}

// pendingGangMemberLost seeds the shape the missing-member rebuild starts
// from: a row that was serving, demoted with its counters intact, whose gang
// has lost one of its two members.
func pendingGangMemberLost(t *testing.T, t0 time.Time) (*workload.ReconcileInput, workload.ComponentPlan, *appsv1.ControllerRevision, *[]retryBlockCall, client.Client, *v1beta1.InferenceService) {
	t.Helper()
	input, _, tcr, calls, c, isvc := createGateFixture(t, t0, v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstancePending,
	})
	createGateGangPod(t, c, isvc, 0, "leader", 0)
	return input, legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain), tcr, calls, c, isvc
}

// TestCreate_RetryBlockHeld_DeniesMissingMemberRebuild: a Held block denies
// every pod at its revision, not only the first attempt at it. The rebuild of
// a member the row lost is held on the same record — nothing is created and
// the row is not stamped — and the pass keeps its cadence because a row short
// of its pod set has not converged.
func TestCreate_RetryBlockHeld_DeniesMissingMemberRebuild(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc := pendingGangMemberLost(t, t0)
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockHeld, AttemptsStarted: 1, Reason: "ImagePullBackOff"},
	}

	res, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 1 {
		t.Errorf("Held block must deny the missing member: got %d pod(s) want the 1 survivor", len(pods))
	}
	if res.RequeueAfter != input.Requeue.Operation {
		t.Errorf("a row short of its pod set must keep the create cadence: got %v want %v",
			res.RequeueAfter, input.Requeue.Operation)
	}
	if len(*calls) != 0 {
		t.Errorf("denied rebuild must not touch the block: %d MutateRetryBlock call(s)", len(*calls))
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstancePending || s.Operation != nil {
		t.Errorf("denied rebuild must not stamp an attempt: phase=%q op=%v", s.Phase, s.Operation)
	}
}

// TestCreate_RetryBlockReleased_RebuildsMissingMember: once the record
// releases the revision the rebuild proceeds unchanged — the missing member
// is created under a stamped Create attempt.
func TestCreate_RetryBlockReleased_RebuildsMissingMember(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, _, c, isvc := pendingGangMemberLost(t, t0)

	if _, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr); err != nil {
		t.Fatalf("create: %v", err)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 2 {
		t.Fatalf("released revision must rebuild the missing member: got %d pod(s) want 2", len(pods))
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceCreating {
		t.Errorf("allowed rebuild must stamp Creating: got %q", s.Phase)
	}
}

// TestCreate_RetryBlockBackoffNotDue_AllowsMissingMemberRebuild: the milder
// states gate the opening of an attempt, not the pods of a row already
// holding some. A not-yet-due Backoff therefore leaves the rebuild alone.
func TestCreate_RetryBlockBackoffNotDue_AllowsMissingMemberRebuild(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, _, c, isvc := pendingGangMemberLost(t, t0)
	next := metav1.NewTime(t0.Add(time.Hour))
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockBackoff, AttemptsStarted: 1, NextRetryAt: &next},
	}

	if _, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr); err != nil {
		t.Fatalf("create: %v", err)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 2 {
		t.Fatalf("a not-yet-due Backoff must not gate a rebuild: got %d pod(s) want 2", len(pods))
	}
}

// TestCreate_RetryBlockHeld_DeniesRemainderOfInFlightAttempt: a block that
// goes Held while an attempt is mid-materialization stops the rest of that
// attempt's set — the pods it has yet to create are pods at the held revision
// like any other. The attempt is left in place with no external wait
// recorded, so its own deadline stays the backstop.
func TestCreate_RetryBlockHeld_DeniesRemainderOfInFlightAttempt(t *testing.T) {
	t0 := time.Now()
	input, _, tcr, calls, c, isvc := createGateFixture(t, t0, v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate},
	})
	// The attempt pins the revision it materializes; the fixture learns the
	// target's name only once it is built.
	input.ObservedState.InstanceStatuses[0].Operation.TargetRevision = tcr.Name
	if err := input.MutateInstance(context.Background(), 0, func(s *workload.InstanceStatus) bool {
		s.Operation.TargetRevision = tcr.Name
		return true
	}); err != nil {
		t.Fatalf("pin the attempt's target revision: %v", err)
	}
	plan := legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain)
	createGateGangPod(t, c, isvc, 0, "leader", 0)
	pinPodRevision(t, c, isvc, query.PodName(isvc.Name, workload.ComponentEngine, 0, "leader", 0), tcr)
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockHeld, AttemptsStarted: 1, Reason: "ImagePullBackOff"},
	}

	if _, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr); err != nil {
		t.Fatalf("create: %v", err)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 1 {
		t.Errorf("Held block must deny the rest of the set: got %d pod(s) want the 1 already created", len(pods))
	}
	if len(*calls) != 0 {
		t.Errorf("denied create must not touch the block: %d MutateRetryBlock call(s)", len(*calls))
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Operation == nil || s.Operation.Waiting != "" {
		t.Errorf("a gate denial records no external wait, so the attempt deadline keeps running: op=%+v", s.Operation)
	}
}

func TestCreate_TheRemainingGangMemberUsesTheOriginalStartTime(t *testing.T) {
	for _, batched := range []bool{false, true} {
		for _, start := range []time.Duration{-10 * time.Second, 0} {
			t.Run(fmt.Sprintf("batched=%t/start=%v", batched, start), func(t *testing.T) {
				checkGangRetryWhenWorkerJoins(t, batched, start)
			})
		}
	}
}

func checkGangRetryWhenWorkerJoins(t *testing.T, batched bool, start time.Duration) {
	t.Helper()
	due := metav1.NewTime(time.Unix(120, 0).UTC())
	now := due.Add(5 * time.Second)
	opened := metav1.NewTime(due.Add(start))
	input, _, target, calls, c, owner := createGateFixture(t, now, v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate, Step: status.CreateStepCreatePods, StartedAt: opened},
	})
	input.ObservedState.InstanceStatuses[0].Operation.TargetRevision = target.Name
	err := input.MutateInstance(t.Context(), 0, func(row *workload.InstanceStatus) bool {
		row.Operation.TargetRevision = target.Name
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if batched {
		input.ApplyInstanceMutationsWithRetryBlock = func(ctx context.Context, mutations []workload.InstanceMutation, rev string, record func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
			for _, mutation := range mutations {
				if err := input.MutateInstance(ctx, mutation.Index, mutation.Mutate); err != nil {
					return err
				}
			}
			if record != nil {
				return input.MutateRetryBlock(ctx, rev, record)
			}
			return nil
		}
	}
	input.ObservedState.RetryBlocks = []workload.RetryBlock{{
		TargetRevision: target.Name, State: workload.RetryBlockBackoff, AttemptsStarted: 1, NextRetryAt: &due,
	}}
	plan := legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain)
	createGateGangPod(t, c, owner, 0, "leader", 0)
	pinPodRevision(t, c, owner, query.PodName(owner.Name, workload.ComponentEngine, 0, "leader", 0), target)
	if _, err := Create(t.Context(), legacyTestDeps(c), *input, plan, target); err != nil {
		t.Fatal(err)
	}
	if got := len(createGatePods(t, c, owner.Namespace)); got != 2 {
		t.Fatalf("got %d pods, want the leader and the missing worker", got)
	}
	if moved := len(persistCalls(*calls)) > 0; moved != (start == 0) {
		t.Errorf("gang opened at %v, retry due at %v, worker created at %v, marked in progress = %t", opened, due, now, moved)
	}
	if len(*calls) > 0 {
		input.ObservedState.RetryBlocks[0] = (*calls)[len(*calls)-1].block
	}
	denied, _, _ := retryRecordRefusesCreate(*input, workload.InstancePlan{Index: 1}, nil, target.Name)
	if denied != (start == 0) {
		t.Fatalf("the next instance's fresh start was denied = %t, want %t", denied, start == 0)
	}
}

func TestCreate_AReplacedAttemptCannotClaimTheEarlierVersionsRetry(t *testing.T) {
	for _, batched := range []bool{false, true} {
		t.Run(fmt.Sprintf("batched=%t", batched), func(t *testing.T) {
			checkRetryAfterCreateChangesVersion(t, batched)
		})
	}
}

func checkRetryAfterCreateChangesVersion(t *testing.T, batched bool) {
	t.Helper()
	due := metav1.NewTime(time.Unix(120, 0).UTC())
	start := metav1.NewTime(due.Add(-10 * time.Second))
	row := v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{ID: "first", Type: v1beta1.InstanceOperationCreate,
			Step: status.CreateStepCreatePods, StartedAt: start},
	}
	input, _, target, _, c, owner := createGateFixture(t, due.Time, row)
	input.ObservedState.InstanceStatuses[0].Operation.TargetRevision = target.Name
	input.ObservedState.RetryBlocks = []workload.RetryBlock{{
		TargetRevision: target.Name, State: workload.RetryBlockBackoff, AttemptsStarted: 1, NextRetryAt: &due,
	}}
	// The persisted Create belongs to the new version while the pass still sees the first attempt.
	plan := legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain)
	next := legacyEnsureTargetCR(t, c, owner, legacyTargetSpecImage("example:v2"))
	replace, ok := retireSupersededCreateMutation(*input, 0, nil, next, plan.InstanceReadyTimeout)
	live := cloneTerminalStatus(input.ObservedState.InstanceStatuses[0])
	if !ok || !replace.mutation.Mutate(&live) {
		t.Fatal("the new version did not open its Create operation")
	}
	input.Clock = clocktesting.NewFakeClock(due.Add(5 * time.Second))
	store := &terminalMutationStore{
		ownerUID: owner.UID, statuses: map[int32]workload.InstanceStatus{0: live},
		retryBlock: map[string]workload.RetryBlock{target.Name: input.ObservedState.RetryBlocks[0]},
	}
	if batched {
		input.ApplyInstanceMutationsWithRetryBlock = store.apply
	} else {
		input.ApplyInstanceMutations = func(ctx context.Context, mutations []workload.InstanceMutation) error {
			return store.apply(ctx, mutations, "", nil)
		}
		input.MutateRetryBlock = func(ctx context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
			return store.apply(ctx, nil, rev, mutate)
		}
	}
	createGateGangPod(t, c, owner, 0, "leader", 0)
	pinPodRevision(t, c, owner, query.PodName(owner.Name, workload.ComponentEngine, 0, "leader", 0), target)
	if _, err := Create(t.Context(), legacyTestDeps(c), *input, plan, target); err != nil {
		t.Fatal(err)
	}
	if store.applyCall == 0 {
		t.Fatal("the pass did not try to finish the gang")
	}
	got := store.retryBlock[target.Name]
	input.ObservedState.RetryBlocks[0] = got
	denied, _, _ := retryRecordRefusesCreate(*input, workload.InstancePlan{Index: 1}, nil, target.Name)
	if got.State != workload.RetryBlockBackoff || denied {
		t.Errorf("version 2 claimed the retry for version 1: state=%s, next instance denied=%t", got.State, denied)
	}
	if count := len(createGatePods(t, c, owner.Namespace)); count != 1 {
		t.Fatalf("the pass built a worker for the replaced gang: got %d pods, want only the existing leader", count)
	}
}

// pinPodRevision restamps a seeded pod with the target ControllerRevision's
// hash, so the pass reads it as a member of the attempt pinned to that
// revision rather than as wreckage a retired attempt left behind.
func pinPodRevision(t *testing.T, c client.Client, isvc *v1beta1.InferenceService, name string, target *appsv1.ControllerRevision) {
	t.Helper()
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: name}
	if err := c.Get(context.Background(), key, pod); err != nil {
		t.Fatalf("get seeded pod %s: %v", name, err)
	}
	pod.Labels[query.LabelRevisionHash] = query.RevisionOf(target).Hash()
	if err := c.Update(context.Background(), pod); err != nil {
		t.Fatalf("pin revision hash on %s: %v", name, err)
	}
}

func TestCreateTransitionRollbackPreservesPublicationOnlyFields(t *testing.T) {
	previous := workload.InstanceStatus{
		Index: 4, Incarnation: 3, Phase: workload.InstancePhaseFailed,
		RunningRevision: "revision-a", PodCount: 2, ServingPodCount: 1,
		AvailablePodCount: 1, Admitted: true, ActiveOrdinal: 1,
	}
	committed := previous
	committed.Phase = workload.InstancePhaseCreating
	committed.Operation = &workload.InstanceOperation{ID: "create-4", Type: workload.InstanceOperationCreate}
	transition := statusTransition{index: 4, previous: &previous, current: &committed}
	mutation, ok := transition.rollbackMutation()
	if !ok || mutation.Mutate == nil || mutation.Remove {
		t.Fatalf("rollback mutation = %+v, want restoring mutation", mutation)
	}

	current := committed
	current.ReadyPodCount = 2
	current.ScheduledPodCount = 2
	observedNodes := []string{"node-a", "node-b"}
	current.NodesOccupied = observedNodes
	if !mutation.Mutate(&current) {
		t.Fatal("publication-only changes blocked lifecycle rollback")
	}
	want := previous
	want.ReadyPodCount = 2
	want.ScheduledPodCount = 2
	want.NodesOccupied = []string{"node-a", "node-b"}
	if !reflect.DeepEqual(current, want) {
		t.Fatalf("restored status:\n got: %+v\nwant: %+v", current, want)
	}
	observedNodes[0] = "mutated"
	if current.NodesOccupied[0] != "node-a" {
		t.Fatal("restored node observation aliases the committed status")
	}
}

func TestCreateTransitionRollbackIgnoresExactlyRemovableFields(t *testing.T) {
	committed := workload.InstanceStatus{
		Index: 2, Incarnation: 7, Phase: workload.InstancePhaseCreating,
		RunningRevision: "revision-a", TargetRevision: "revision-b",
		PodCount: 2, ServingPodCount: 1, AvailablePodCount: 1, Admitted: true,
		Operation:     &workload.InstanceOperation{ID: "create-2", Type: workload.InstanceOperationCreate},
		ActiveOrdinal: 1,
	}
	transition := statusTransition{index: 2, current: &committed}
	mutation, ok := transition.rollbackMutation()
	if !ok || !mutation.Remove || mutation.Precondition == nil {
		t.Fatalf("rollback mutation = %+v, want conditional removal", mutation)
	}

	removable := []struct {
		name   string
		mutate func(*workload.InstanceStatus)
	}{
		{name: "ready pods", mutate: func(status *workload.InstanceStatus) { status.ReadyPodCount++ }},
		{name: "scheduled pods", mutate: func(status *workload.InstanceStatus) { status.ScheduledPodCount++ }},
		{name: "occupied nodes", mutate: func(status *workload.InstanceStatus) { status.NodesOccupied = []string{"node-a"} }},
	}
	for _, test := range removable {
		t.Run("allows "+test.name, func(t *testing.T) {
			current := committed
			test.mutate(&current)
			if !mutation.Precondition(&current) {
				t.Fatalf("%s changed rollback ownership", test.name)
			}
		})
	}

	retained := []struct {
		name   string
		mutate func(*workload.InstanceStatus)
	}{
		{name: "index", mutate: func(status *workload.InstanceStatus) { status.Index++ }},
		{name: "incarnation", mutate: func(status *workload.InstanceStatus) { status.Incarnation++ }},
		{name: "phase", mutate: func(status *workload.InstanceStatus) { status.Phase = workload.InstancePhaseReady }},
		{name: "running revision", mutate: func(status *workload.InstanceStatus) { status.RunningRevision = "revision-c" }},
		{name: "target revision", mutate: func(status *workload.InstanceStatus) { status.TargetRevision = "revision-c" }},
		{name: "pod count", mutate: func(status *workload.InstanceStatus) { status.PodCount++ }},
		{name: "serving pods", mutate: func(status *workload.InstanceStatus) { status.ServingPodCount++ }},
		{name: "available pods", mutate: func(status *workload.InstanceStatus) { status.AvailablePodCount++ }},
		{name: "admission", mutate: func(status *workload.InstanceStatus) { status.Admitted = false }},
		{name: "conditions", mutate: func(status *workload.InstanceStatus) {
			status.Conditions = []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}}
		}},
		{name: "operation", mutate: func(status *workload.InstanceStatus) { status.Operation = nil }},
		{name: "active ordinal", mutate: func(status *workload.InstanceStatus) { status.ActiveOrdinal++ }},
		{name: "last failure", mutate: func(status *workload.InstanceStatus) {
			status.LastFailure = &workload.InstanceTermination{Reason: "Error"}
		}},
	}
	for _, test := range retained {
		t.Run("rejects "+test.name, func(t *testing.T) {
			current := committed
			test.mutate(&current)
			if mutation.Precondition(&current) {
				t.Fatalf("%s did not fence lifecycle rollback", test.name)
			}
		})
	}
}

// Every create path in the engine funnels through createMissingPods, so a
// classified apiserver rejection must reach the SAME outcome whichever
// operation issued the create. These tests pin that for the sites the
// Create pass does not cover: Restart Phase B, RecreatePod Phase B, the
// per-pod surge, the gang surge, and the migration surge.

// rejectPodCreates wraps c so every Pod create is answered with err.
func rejectPodCreates(t *testing.T, c client.Client, err error) client.Client {
	t.Helper()
	base, ok := c.(client.WithWatch)
	if !ok {
		t.Fatalf("fixture client %T does not implement client.WithWatch", c)
	}
	return interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, isPod := obj.(*corev1.Pod); isPod {
				return err
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
}

// siteQuotaError is the ResourceQuota admission refusal the apiserver
// returns when a namespace is out of capacity.
func siteQuotaError() error {
	return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "engine-pod", errors.New(
		"exceeded quota: team-quota, requested: requests.nvidia.com/gpu=8, used: requests.nvidia.com/gpu=56, limited: requests.nvidia.com/gpu=64"))
}

// siteInvalidError is the apiserver refusing the pod object itself.
func siteInvalidError() error {
	return apierrors.NewInvalid(schema.GroupKind{Kind: "Pod"}, "engine-pod", nil)
}

// TestRestartPhaseB_QuotaExceeded_WaitsWithoutFailing: Restart's recreate
// phase hits the same quota wall as a fresh create. The pass must end
// without an error (so the dispatcher's restart interval owns the retry,
// not controller-runtime's escalating backoff) and record the quota as
// the operation's waiting reason rather than failing the Instance.
func TestRestartPhaseB_QuotaExceeded_WaitsWithoutFailing(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	// Phase A already completed: the instance is Restarting at the bumped
	// incarnation and its old pod is gone, so Phase B does the create.
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 2,
		Phase:       v1beta1.OMENativeInstanceRestarting,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationRestart, Step: "Recreate", Reason: "pod lost",
		},
	}
	base := legacyNewFakeClient(t, isvc, ir)
	c := rejectPodCreates(t, base, siteQuotaError())
	input := legacyTestInput(isvc, base, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)

	target := legacyEnsureTargetCR(t, base, isvc, input.DesiredSpec.PodSpec)
	done, err := Restart(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], target, "pod lost")
	if err != nil {
		t.Fatalf("Restart: %v (a quota refusal is a wait, not an error)", err)
	}
	if done {
		t.Fatal("Restart reported done while blocked on quota")
	}

	s := legacyInstanceStatusesOnIR(base, isvc, workload.ComponentEngine)[0]
	if s.Phase == v1beta1.OMENativeInstanceFailed {
		t.Fatalf("instance 0: got Failed want the restart still in flight")
	}
	if s.Operation == nil || !workload.OperationCapacityRefused(legacyFromV1beta1Op(s.Operation)) {
		t.Fatalf("Operation: got %+v want the quota refusal recorded", s.Operation)
	}
	// The restart's own cause must survive the wait: Reason says WHY the
	// operation exists and is part of the terminal-finalize identity
	// tuple, so a transient quota blip may not overwrite it.
	if s.Operation.Reason != "pod lost" {
		t.Errorf("Operation.Reason: got %q want the restart cause %q preserved", s.Operation.Reason, "pod lost")
	}
}

// TestRecreatePhaseB_Throttled_HonorsServerDelay: a 429 during the
// recreate rollout's Phase B is the apiserver pacing us. The pass ends
// clean and deposits the server's suggested delay on the pass pacing, so
// the dispatcher's requeue is floored by it instead of the error path
// escalating a backoff the server never asked for.
func TestRecreatePhaseB_Throttled_HonorsServerDelay(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod},
	}
	targetSpec := legacyTargetSpecImage("example.com/app:v2")
	base := legacyNewFakeClient(t, isvc, ir)
	tcr := legacyEnsureTargetCR(t, base, isvc, targetSpec)
	// Phase A already completed: Updating at the bumped incarnation with
	// no pods left, so Phase B does the create.
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 2,
		Phase:       v1beta1.OMENativeInstanceUpdating,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: tcr.Name,
		},
	}
	if err := base.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("seed Phase B status: %v", err)
	}
	c := rejectPodCreates(t, base, apierrors.NewTooManyRequests("apiserver is shedding load", 7))
	input := legacyTestInput(isvc, base, workload.ComponentEngine)
	input.Pacing = &workload.APIPacing{}
	plan := legacyComponentPlan(workload.UpdateStrategyRecreatePod, nil)

	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, targetSpec)
	if err != nil {
		t.Fatalf("Update: %v (throttling is paced, not failed)", err)
	}
	if done {
		t.Fatal("Update reported done while throttled")
	}
	if got := input.Pacing.Pending(); got != 7*time.Second {
		t.Fatalf("pass pacing: got %v want the server's suggested 7s", got)
	}
	s := legacyInstanceStatusesOnIR(base, isvc, workload.ComponentEngine)[0]
	if s.Phase == v1beta1.OMENativeInstanceFailed {
		t.Errorf("instance 0: got Failed want the rollout still in flight")
	}
	if s.Operation != nil && workload.OperationCapacityRefused(legacyFromV1beta1Op(s.Operation)) {
		t.Errorf("Operation.Waiting: got %q want unset (throttling writes no status)", s.Operation.Waiting)
	}
}

// recreatePhaseBFixture seeds a recreate whose Phase A is done: the
// Instance is Updating at the bumped incarnation with no pods left, so
// the pass's only work is the Phase B rebuild create. Returns the base
// client (unwrapped, for reading status back), the pass input and the
// target revision.
func recreatePhaseBFixture(t *testing.T) (client.Client, *v1beta1.InferenceService, workload.ReconcileInput, *appsv1.ControllerRevision, *corev1.PodSpec) {
	t.Helper()
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod},
	}
	targetSpec := legacyTargetSpecImage("example.com/app:v2")
	base := legacyNewFakeClient(t, isvc, ir)
	tcr := legacyEnsureTargetCR(t, base, isvc, targetSpec)
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 2,
		Phase:       v1beta1.OMENativeInstanceUpdating,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: tcr.Name,
		},
	}
	if err := base.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("seed Phase B status: %v", err)
	}
	input := legacyTestInput(isvc, base, workload.ComponentEngine)
	input.ObservedState.UpdateRevision = tcr.Name
	return base, isvc, input, tcr, targetSpec
}

// TestRecreatePhaseB_QuotaExceeded_WaitsWithoutFailing: the recreate has
// already drained and deleted the old incarnation, so a quota wall in
// front of the rebuild leaves the row serving nothing. It is still a
// wait, not a failure: the pass ends clean and the quota lands as the
// operation's waiting token, which is what parks the deadline clock
// while the namespace has no room.
func TestRecreatePhaseB_QuotaExceeded_WaitsWithoutFailing(t *testing.T) {
	base, isvc, input, tcr, targetSpec := recreatePhaseBFixture(t)
	c := rejectPodCreates(t, base, siteQuotaError())
	plan := legacyComponentPlan(workload.UpdateStrategyRecreatePod, nil)

	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, targetSpec)
	if err != nil {
		t.Fatalf("Update: %v (a quota refusal is a wait, not an error)", err)
	}
	if done {
		t.Fatal("Update reported done while blocked on quota")
	}

	s := legacyInstanceStatusesOnIR(base, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceUpdating {
		t.Fatalf("Phase: got %q want Updating (the recreate is still in flight)", s.Phase)
	}
	if s.Operation == nil || !workload.OperationCapacityRefused(legacyFromV1beta1Op(s.Operation)) {
		t.Fatalf("Operation: got %+v want the quota refusal recorded", s.Operation)
	}
}

// TestRecreatePhaseB_RejectionDispositions: the rebuild create meets the
// same classified rejections a fresh create does. A 422 is a statement
// about the revision, so the attempt ends with the revision blamed; a
// terminating namespace ends it with the revision blameless, since no
// corrected pod spec would be admitted either.
func TestRecreatePhaseB_RejectionDispositions(t *testing.T) {
	for _, tc := range []struct {
		name       string
		reject     error
		wantReason string
		wantBlocks int
	}{
		{
			name:       "invalid pod spec",
			reject:     siteInvalidError(),
			wantReason: workload.RejectionReasonInvalidPodSpec,
			wantBlocks: 1,
		},
		{
			name:       "namespace terminating",
			reject:     siteNamespaceTerminatingError("engine-pod"),
			wantReason: workload.RejectionReasonNamespaceTerminating,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, isvc, input, tcr, targetSpec := recreatePhaseBFixture(t)
			blocks := &[]string{}
			input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
				b := workload.RetryBlock{TargetRevision: rev}
				if d := mutate(&b); d != workload.RetryBlockUnchanged {
					*blocks = append(*blocks, rev)
				}
				return nil
			}
			c := rejectPodCreates(t, base, tc.reject)
			plan := legacyComponentPlan(workload.UpdateStrategyRecreatePod, nil)

			if _, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, targetSpec); err != nil {
				t.Fatalf("Update: %v (a classified rejection is disposed, not returned)", err)
			}

			s := legacyInstanceStatusesOnIR(base, isvc, workload.ComponentEngine)[0]
			if s.Phase != v1beta1.OMENativeInstanceFailed {
				t.Fatalf("Phase: got %q want Failed", s.Phase)
			}
			if s.Operation != nil {
				t.Errorf("Operation: got %+v want cleared", s.Operation)
			}
			if s.LastFailure == nil || s.LastFailure.Reason != tc.wantReason {
				t.Errorf("LastFailure: got %+v want reason %s", s.LastFailure, tc.wantReason)
			}
			if len(*blocks) != tc.wantBlocks {
				t.Errorf("RetryBlock writes: got %+v want %d", *blocks, tc.wantBlocks)
			}
		})
	}
}

// TestSurgeCreate_QuotaExceeded_WaitsWithoutFailing: the per-pod surge's
// Phase 1 create is quota-blocked. The source stays serving and the
// rollout waits with its clock parked — it must not surface an error.
func TestSurgeCreate_QuotaExceeded_WaitsWithoutFailing(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := surgeISVCReady("llama-70b", "prod", 1)
	base := legacyNewFakeClient(t, isvc, ir)
	tcr := makeCR(t, base, isvc, "llama-70b-engine-rev-abc12345")
	sourcePod := surgePodAtOrdinal(isvc, 0, 1, 0, true, true)
	if err := base.Create(context.Background(), sourcePod); err != nil {
		t.Fatalf("seed source pod: %v", err)
	}
	c := rejectPodCreates(t, base, siteQuotaError())
	input := legacyTestInput(isvc, base, workload.ComponentEngine)
	plan := surgePlan()

	done, err := surgeUpdate(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr,
		[]*corev1.Pod{sourcePod})
	if err != nil {
		t.Fatalf("surgeUpdate: %v (a quota refusal is a wait, not an error)", err)
	}
	if done {
		t.Fatal("surgeUpdate reported done while blocked on quota")
	}
	s := legacyInstanceStatusesOnIR(base, isvc, workload.ComponentEngine)[0]
	if s.Phase == v1beta1.OMENativeInstanceFailed {
		t.Fatalf("instance 0: got Failed want the surge still in flight")
	}
	if s.Operation == nil || !workload.OperationCapacityRefused(legacyFromV1beta1Op(s.Operation)) {
		t.Fatalf("Operation: got %+v want the quota refusal recorded", s.Operation)
	}
}

// gangSurgeSourceIndex is the source half of the gang surge fixture pair.
const gangSurgeSourceIndex = int32(0)

// gangSurgeRejectionFixture is a gang surge mid-flight: the source at
// index 0 pinned to the replacement gang's marker at index 2, both on
// the target revision, with a mutation store the pass writes through.
func gangSurgeRejectionFixture(t *testing.T) (workload.ReconcileInput, *terminalMutationStore, int32, string) {
	t.Helper()
	legacyResetExpectations(t)
	const isvcName, namespace = "gang-quota", "test-ns"
	surgeIndex := int32(2)
	revision := "gang-quota-engine-newrev"
	source := workload.InstanceStatus{
		Index:           0,
		Incarnation:     3,
		Phase:           workload.InstancePhaseUpdating,
		RunningRevision: "gang-quota-engine-oldrev",
		TargetRevision:  revision,
		Operation: &workload.InstanceOperation{
			ID:             "gang-update-0",
			Type:           workload.InstanceOperationUpdate,
			Step:           workload.UpdateStepSurge,
			TargetRevision: revision,
			SurgeIndex:     &surgeIndex,
		},
	}
	marker := workload.InstanceStatus{
		Index:          surgeIndex,
		Incarnation:    1,
		Phase:          workload.InstancePhaseCreating,
		TargetRevision: revision,
		Operation: &workload.InstanceOperation{
			ID:             "gang-update-target-2",
			Type:           workload.InstanceOperationUpdate,
			Step:           workload.UpdateStepGangSurgeTarget,
			TargetRevision: revision,
		},
	}
	store := &terminalMutationStore{
		ownerUID: "owner-a",
		statuses: map[int32]workload.InstanceStatus{
			source.Index: cloneTerminalStatus(source),
			surgeIndex:   cloneTerminalStatus(marker),
		},
	}
	input := workload.ReconcileInput{
		OwnerObject: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "owner-a"}},
		Key: workload.Key{
			Namespace: namespace,
			OwnerName: isvcName,
			Component: workload.ComponentEngine,
		},
		ObservedState: workload.WorkloadObservedState{
			InstanceStatuses: []workload.InstanceStatus{cloneTerminalStatus(source), cloneTerminalStatus(marker)},
		},
		DesiredSpec: workload.WorkloadDesiredSpec{
			PodSpec: legacyTargetSpecImage("example.com/app:v2"),
		},
		MutateInstance: func(_ context.Context, idx int32, mutate func(*workload.InstanceStatus) bool) error {
			return store.apply(context.Background(),
				[]workload.InstanceMutation{{Index: idx, Mutate: mutate}}, "", nil)
		},
		FinalizeInstanceResources:            func(context.Context, int32) (bool, error) { return true, nil },
		ApplyInstanceMutationsWithRetryBlock: store.apply,
	}
	return input, store, surgeIndex, revision
}

// TestGangSurgeCreate_QuotaExceeded_WaitsWithoutFailing: the gang surge
// creates a whole replacement gang at once, so it is the most likely site
// to exhaust a quota. It must wait like every other site rather than
// erroring the pass — AND the wait must reach the SOURCE, whose operation
// and deadline govern the rollout while the pods are created under the
// surge index. The test drives the two readers that consume it (the
// deadline park, the escalation skip) to prove the source is held.
func TestGangSurgeCreate_QuotaExceeded_WaitsWithoutFailing(t *testing.T) {
	input, store, surgeIndex, revision := gangSurgeRejectionFixture(t)
	base := legacyNewFakeClient(t)
	deps := legacyTestDeps(rejectPodCreates(t, base, siteQuotaError()))
	plan := legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: revision}}

	done, err := gangSurgeUpdate(context.Background(), deps, input, plan, plan.Instances[0], target)
	if err != nil {
		t.Fatalf("gangSurgeUpdate: %v (a quota refusal is a wait, not an error)", err)
	}
	if done {
		t.Fatal("gangSurgeUpdate reported done while blocked on quota")
	}
	blocked, found := store.statuses[surgeIndex]
	if !found {
		t.Fatalf("surge marker missing after the blocked pass")
	}
	if blocked.Phase == workload.InstancePhaseFailed {
		t.Fatalf("surge instance: got Failed want the surge still in flight")
	}
	if !workload.OperationCapacityRefused(blocked.Operation) {
		t.Fatalf("surge Operation: got %+v want the quota refusal recorded", blocked.Operation)
	}

	// The SOURCE carries the deadline the rollout is judged by, and the
	// readers that hold it (the deadline park, the escalation skip) live
	// in the parent workload package, which cannot be imported from here.
	// Their side of this contract is pinned by
	// TestGangSurgeSource_HeldWhileItsSurgeWaitsOnQuota.
	if blocked.Operation.SurgeIndex != nil {
		t.Errorf("surge row Operation.SurgeIndex: got %v want nil (the pin lives on the source)", blocked.Operation.SurgeIndex)
	}
	if src := store.statuses[gangSurgeSourceIndex]; src.Operation == nil || src.Operation.SurgeIndex == nil ||
		*src.Operation.SurgeIndex != surgeIndex {
		t.Errorf("source Operation: got %+v want the surge pin the readers follow", src.Operation)
	}
}

// TestMigrateSurge_InvalidPodSpec_FailsTheMigration: a surge pod the
// apiserver will never accept cannot be waited out, so the migration
// record is closed Failed immediately instead of idling to its deadline.
func TestMigrateSurge_InvalidPodSpec_FailsTheMigration(t *testing.T) {
	clk := clocktesting.NewFakeClock(time.Unix(1_700_000_000, 0))
	f := newSinglePodMigFixture(t)
	f.clk = clk
	const uuid = "mig-surge-invalid-spec"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(time.Minute)),
	}
	f.c = rejectPodCreates(t, f.c, siteInvalidError())

	// passResult builds its own input, so drive Migrate directly to
	// observe the RetryBlock seam this test is about.
	legacyResetExpectations(t)
	record := f.record(t, uuid)
	req := &audit.MigrationRequest{
		SchemaVersion: audit.SchemaV1,
		Component:     string(f.component),
		Instance:      record.SourceInstance,
		FromNode:      record.FromNode,
		Reason:        record.Reason,
	}
	in := f.input(t)
	blocks := &[]string{}
	in.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		b := workload.RetryBlock{TargetRevision: rev}
		if d := mutate(&b); d != workload.RetryBlockUnchanged {
			*blocks = append(*blocks, rev)
		}
		return nil
	}

	done, accepted, err := Migrate(context.Background(), f.deps(), in, f.plan, f.target, record.SourceInstance, uuid, req)
	if err != nil {
		t.Fatalf("migrate pass: %v", err)
	}
	if !accepted {
		t.Fatalf("migrate pass: accepted=false want true")
	}
	if !done {
		t.Fatalf("migrate pass: done=false want true (the request is closed, not waiting)")
	}
	rec := f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseFailed {
		t.Fatalf("record phase: got %s want Failed", rec.Phase)
	}
	if rec.CompletedAt == nil {
		t.Errorf("record CompletedAt: got nil want the close timestamp")
	}
	// The surge pod carries the request's placement overlay, so a 422 may
	// indict the overlay rather than the revision. Closing the request is
	// the whole remedy; holding the revision would wedge an innocent
	// rollout on an operator's bad migration request.
	if len(*blocks) != 0 {
		t.Errorf("RetryBlock writes: got %+v want none for an overlay-bearing surge", *blocks)
	}
}

// siteNamespaceTerminatingError is the apiserver refusing a create
// because the namespace is on its way out.
func siteNamespaceTerminatingError(name string) error {
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    403,
		Reason:  metav1.StatusReasonForbidden,
		Message: `pods "` + name + `" is forbidden: unable to create new content in namespace prod because it is being terminated`,
		Details: &metav1.StatusDetails{
			Kind: "pods", Name: name,
			Causes: []metav1.StatusCause{{Type: corev1.NamespaceTerminatingCause, Message: "namespace prod is being terminated"}},
		},
	}}
}

// restartPhaseBRow is a repair whose Phase A is done: the old pod is
// gone and the bumped incarnation is waiting for its rebuild create.
func restartPhaseBRow() v1beta1.OMENativeInstanceStatus {
	return v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 2,
		Phase:       v1beta1.OMENativeInstanceRestarting,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationRestart, Step: "Recreate", Reason: "pod lost",
		},
	}
}

// TestRestartPhaseB_RejectionDispositions: the rebuild create meets the
// same classified rejections a fresh create does, and the repair answers
// them the same way — a 422 is permanent and ends the attempt with the
// revision blamed, a terminating namespace ends it with the revision
// blameless, and a 429 is pacing that writes nothing at all.
func TestRestartPhaseB_RejectionDispositions(t *testing.T) {
	for _, tc := range []struct {
		name       string
		reject     error
		wantFailed bool
		wantReason string
		wantBlocks int
	}{
		{
			name:       "invalid pod spec",
			reject:     siteInvalidError(),
			wantFailed: true,
			wantReason: workload.RejectionReasonInvalidPodSpec,
			wantBlocks: 1,
		},
		{
			name:       "namespace terminating",
			reject:     siteNamespaceTerminatingError("engine-pod"),
			wantFailed: true,
			wantReason: workload.RejectionReasonNamespaceTerminating,
		},
		{
			name:   "throttled",
			reject: apierrors.NewTooManyRequests("apiserver is shedding load", 7),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacyResetExpectations(t)
			isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
			ir.Status.InstanceStatuses[0] = restartPhaseBRow()
			base := legacyNewFakeClient(t, isvc, ir)
			c := rejectPodCreates(t, base, tc.reject)
			input := legacyTestInput(isvc, base, workload.ComponentEngine)
			// A repair of a never-promoted row records the current version
			// before creating pods, so a rejection is charged to that version.
			input.ObservedState.UpdateRevision = "llama-70b-engine-newhash"
			blocks := &[]string{}
			input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
				b := workload.RetryBlock{TargetRevision: rev}
				if d := mutate(&b); d != workload.RetryBlockUnchanged {
					*blocks = append(*blocks, rev)
				}
				return nil
			}
			plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)

			target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: input.ObservedState.UpdateRevision, Namespace: isvc.Namespace}}
			if _, err := Restart(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], target, "pod lost"); err != nil {
				t.Fatalf("Restart: %v (a classified rejection is disposed, not returned)", err)
			}

			s := legacyInstanceStatusesOnIR(base, isvc, workload.ComponentEngine)[0]
			if tc.wantFailed {
				if s.Phase != v1beta1.OMENativeInstanceFailed {
					t.Fatalf("Phase: got %q want Failed", s.Phase)
				}
				if s.LastFailure == nil || s.LastFailure.Reason != tc.wantReason {
					t.Errorf("LastFailure: got %+v want reason %s", s.LastFailure, tc.wantReason)
				}
			} else {
				if s.Phase != v1beta1.OMENativeInstanceRestarting {
					t.Errorf("Phase: got %q want Restarting (throttling is paced, not failed)", s.Phase)
				}
				if s.LastFailure != nil {
					t.Errorf("LastFailure: got %+v want none (throttling writes no status)", s.LastFailure)
				}
				if s.Operation == nil || s.Operation.Reason != "pod lost" {
					t.Errorf("Operation: got %+v want the repair intact", s.Operation)
				}
			}
			if len(*blocks) != tc.wantBlocks {
				t.Errorf("RetryBlock writes: got %+v want %d", *blocks, tc.wantBlocks)
			}
		})
	}
}

// gangNamespaceTerminatingError is the apiserver refusing a gang member
// because the namespace is on its way out.
func gangNamespaceTerminatingError(name string) error {
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    403,
		Reason:  metav1.StatusReasonForbidden,
		Message: `pods "` + name + `" is forbidden: unable to create new content in namespace test-ns because it is being terminated`,
		Details: &metav1.StatusDetails{
			Kind: "pods", Name: name,
			Causes: []metav1.StatusCause{{Type: corev1.NamespaceTerminatingCause, Message: "namespace test-ns is being terminated"}},
		},
	}}
}

// TestGangSurgeCreate_RejectionDispositions: a quota refusal is the one
// gang-member rejection worth waiting out. The permanent ones are not —
// a 422 and a terminating namespace both dispose the surge row on the
// first rejection rather than idling it to the deadline, and they differ
// only in whether a revision is to blame. A 429 is neither: it is pacing,
// and it writes nothing at all.
func TestGangSurgeCreate_RejectionDispositions(t *testing.T) {
	for _, tc := range []struct {
		name       string
		reject     error
		wantFailed bool
		wantReason string
		wantBlocks int
	}{
		{
			name:       "invalid pod spec",
			reject:     siteInvalidError(),
			wantFailed: true,
			wantReason: workload.RejectionReasonInvalidPodSpec,
			wantBlocks: 1,
		},
		{
			name:       "namespace terminating",
			reject:     gangNamespaceTerminatingError("engine-pod"),
			wantFailed: true,
			wantReason: workload.RejectionReasonNamespaceTerminating,
		},
		{
			name:   "throttled",
			reject: apierrors.NewTooManyRequests("apiserver is shedding load", 7),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input, store, surgeIndex, revision := gangSurgeRejectionFixture(t)
			blocks := &[]string{}
			input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
				b := workload.RetryBlock{TargetRevision: rev}
				if d := mutate(&b); d != workload.RetryBlockUnchanged {
					*blocks = append(*blocks, rev)
				}
				return nil
			}
			base := legacyNewFakeClient(t)
			deps := legacyTestDeps(rejectPodCreates(t, base, tc.reject))
			plan := legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain)
			target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: revision}}

			if _, err := gangSurgeUpdate(context.Background(), deps, input, plan, plan.Instances[0], target); err != nil {
				t.Fatalf("gangSurgeUpdate: %v (a classified rejection is disposed, not returned)", err)
			}

			marker, found := store.statuses[surgeIndex]
			if !found {
				t.Fatalf("surge marker missing after the rejected pass")
			}
			if tc.wantFailed {
				if marker.Phase != workload.InstancePhaseFailed {
					t.Fatalf("marker Phase: got %q want Failed (the rejection is permanent)", marker.Phase)
				}
				if marker.LastFailure == nil || marker.LastFailure.Reason != tc.wantReason {
					t.Errorf("marker LastFailure: got %+v want reason %s", marker.LastFailure, tc.wantReason)
				}
				if marker.Operation != nil {
					t.Errorf("marker Operation: got %+v want cleared with the disposal", marker.Operation)
				}
			} else {
				if marker.Phase == workload.InstancePhaseFailed {
					t.Errorf("marker Phase: got Failed want the surge still in flight (throttling is paced)")
				}
				if marker.LastFailure != nil {
					t.Errorf("marker LastFailure: got %+v want none (throttling writes no failure accounting)", marker.LastFailure)
				}
			}
			if len(*blocks) != tc.wantBlocks {
				t.Errorf("RetryBlock writes: got %v want %d (only a bad pod spec blames the revision)", *blocks, tc.wantBlocks)
			}
		})
	}
}

// renderForSplitTest renders a pod through the same path the create loop
// uses, so the split-risk check sees the injector's real output (an
// injected topologyKey term, a preserved user term, or nothing).
func renderForSplitTest(t *testing.T, ps *corev1.PodSpec, plan workload.ComponentPlan, inst workload.InstancePlan, runner workload.RunnerPlan) *corev1.Pod {
	t.Helper()
	pod, err := testRender(basicISVC(), ps, plan, inst, runner, 0)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	return pod
}

// countGangSplitWarnings drains the recorder and returns how many
// GangSplitRisk Warning events it buffered.
func countGangSplitWarnings(rec *record.FakeRecorder) int {
	n := 0
	for drained := false; !drained; {
		select {
		case e := <-rec.Events:
			if strings.Contains(e, string(workload.EventReasonGangSplitRisk)) {
				n++
			}
		default:
			drained = true
		}
	}
	return n
}

// withUserPodAffinity stamps a hand-written required podAffinity term on
// ps — the "operator already co-located the gang themselves" shape.
func withUserPodAffinity(ps *corev1.PodSpec) *corev1.PodSpec {
	ps.Affinity = &corev1.Affinity{
		PodAffinity: &corev1.PodAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				TopologyKey:   "kubernetes.io/hostname",
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}},
			}},
		},
	}
	return ps
}

// splitRiskInput wires a one-row status store under the ReconcileInput so
// the announcement has a row to record itself on, which is what decides
// whether the warning fires.
func splitRiskInput(owner client.Object, idx int32) workload.ReconcileInput {
	rows := map[int32]workload.InstanceStatus{
		idx: {Index: idx, Phase: workload.InstancePhaseCreating,
			Operation: &workload.InstanceOperation{ID: "create-0", Type: workload.InstanceOperationCreate}},
	}
	return workload.ReconcileInput{
		OwnerObject: owner,
		MutateInstance: func(_ context.Context, index int32, mutate func(*workload.InstanceStatus) bool) error {
			row := rows[index]
			if mutate(&row) {
				rows[index] = row
			}
			return nil
		},
	}
}

func warnSplitRisk(t *testing.T, rec record.EventRecorder, input workload.ReconcileInput, plan workload.ComponentPlan, inst workload.InstancePlan, runner workload.RunnerPlan, pod *corev1.Pod) {
	t.Helper()
	if err := maybeWarnGangSplitRisk(context.Background(), workload.Deps{Recorder: rec}, input, plan, inst, runner, pod, false); err != nil {
		t.Fatalf("warn gang split risk: %v", err)
	}
}

func TestMaybeWarnGangSplitRisk(t *testing.T) {
	gangPlan, gangInst, gangRunners := multiPodPlan(3) // TopologyKey unset
	keyedPlan, keyedInst, keyedRunners := multiPodPlanWithTopologyKey(3, "topology.example.com/domain")
	singlePlan, singleInst, singleRunner := singlePodPlan()

	leader := gangRunners[0]
	worker := gangRunners[1]

	cases := []struct {
		name     string
		ps       *corev1.PodSpec
		plan     workload.ComponentPlan
		inst     workload.InstancePlan
		runner   workload.RunnerPlan
		wantWarn bool
	}{
		// The only risk shape: a gang worker that, after render, carries no
		// required podAffinity — no key resolved and no user term.
		{"gang worker, no key, no user affinity", basicPodSpec(), gangPlan, gangInst, worker, true},
		// A resolved topologyKey means the injector added a co-location term.
		{"gang worker, resolved topologyKey", basicPodSpec(), keyedPlan, keyedInst, keyedRunners[1], false},
		// A user-declared podAffinity is preserved on the pod — operator owns it.
		{"gang worker, user podAffinity", withUserPodAffinity(basicPodSpec()), gangPlan, gangInst, worker, false},
		// The leader is the domain anchor; it never carries the term.
		{"gang leader (anchor)", basicPodSpec(), gangPlan, gangInst, leader, false},
		// Single-pod Instances have nothing to co-locate.
		{"single-pod default", basicPodSpec(), singlePlan, singleInst, singleRunner, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := record.NewFakeRecorder(8)
			input := splitRiskInput(basicISVC(), tc.inst.Index)
			pod := renderForSplitTest(t, tc.ps, tc.plan, tc.inst, tc.runner)

			warnSplitRisk(t, rec, input, tc.plan, tc.inst, tc.runner, pod)

			got := countGangSplitWarnings(rec)
			want := 0
			if tc.wantWarn {
				want = 1
			}
			if got != want {
				t.Errorf("GangSplitRisk warnings: got %d want %d", got, want)
			}
		})
	}
}

// TestMaybeWarnGangSplitRisk_DedupPerRow pins that the warning fires
// once per episode on the Instance's own row — a 3-worker gang rendering
// three at-risk worker pods yields a single event, not three.
func TestMaybeWarnGangSplitRisk_DedupPerRow(t *testing.T) {
	rec := record.NewFakeRecorder(8)
	plan, inst, runners := multiPodPlan(3)
	input := splitRiskInput(basicISVC(), inst.Index)
	worker := runners[1]
	pod := renderForSplitTest(t, basicPodSpec(), plan, inst, worker)

	warnSplitRisk(t, rec, input, plan, inst, worker, pod)
	warnSplitRisk(t, rec, input, plan, inst, worker, pod)

	if got := countGangSplitWarnings(rec); got != 1 {
		t.Errorf("want exactly 1 warning after two calls (dedup), got %d", got)
	}
}

// TestMaybeWarnGangSplitRisk_NilSafe pins the nil-recorder / nil-target
// no-op contract so callers never have to branch.
func TestMaybeWarnGangSplitRisk_NilSafe(t *testing.T) {
	plan, inst, runners := multiPodPlan(3)
	worker := runners[1]
	pod := renderForSplitTest(t, basicPodSpec(), plan, inst, worker)

	// nil recorder, valid target → no panic.
	warnSplitRisk(t, nil, splitRiskInput(basicISVC(), inst.Index), plan, inst, worker, pod)
	// valid recorder, nil target (no OwnerObject/EventTarget) → no panic, no event.
	rec := record.NewFakeRecorder(8)
	warnSplitRisk(t, rec, workload.ReconcileInput{}, plan, inst, worker, pod)
	if got := countGangSplitWarnings(rec); got != 0 {
		t.Errorf("nil-target must emit nothing, got %d", got)
	}
}

func TestMaybeWarnGangSplitRisk_RecommendationIsProviderNeutral(t *testing.T) {
	rec := record.NewFakeRecorder(1)
	plan, inst, runners := multiPodPlan(2)
	pod := renderForSplitTest(t, basicPodSpec(), plan, inst, runners[1])

	warnSplitRisk(t, rec, splitRiskInput(basicISVC(), inst.Index), plan, inst, runners[1], pod)

	select {
	case event := <-rec.Events:
		if !strings.Contains(event, ".topologyKey") {
			t.Fatalf("recommendation does not name topologyKey: %q", event)
		}
		if strings.Contains(event, "cloud.google.com") {
			t.Fatalf("recommendation must not prescribe a provider-specific label: %q", event)
		}
	default:
		t.Fatal("expected GangSplitRisk event")
	}
}

// placer is a Provisioner that readies every slot not in withheld,
// confining each to selector, and records every slot it is asked to
// place. With queued set, it confines every slot through Confine instead,
// to selector and annotations, and records those slots in confined.
type placer struct {
	withheld    map[string]bool
	selector    map[string]string
	annotations map[string]string
	queued      bool
	err         error
	placed      []string
	confined    []string
}

func (p *placer) Queued(context.Context, workload.ReconcileInput, workload.ComponentPlan, workload.InstancePlan) (bool, error) {
	return p.queued, nil
}

func (p *placer) Confine(_ context.Context, _ workload.ReconcileInput, _ workload.ComponentPlan, _ workload.InstancePlan, runner workload.RunnerPlan, ordinal int32) (map[string]string, map[string]string, bool, error) {
	slot := placerSlot(runner.Name, ordinal)
	p.confined = append(p.confined, slot)
	if p.withheld[slot] {
		return nil, nil, false, nil
	}
	return p.selector, p.annotations, true, nil
}

func placerSlot(runner string, ordinal int32) string {
	return fmt.Sprintf("%s/%d", runner, ordinal)
}

func (p *placer) Place(_ context.Context, _ workload.ReconcileInput, _ workload.ComponentPlan, _ workload.InstancePlan, runner workload.RunnerPlan, ordinal int32) (map[string]string, bool, error) {
	slot := placerSlot(runner.Name, ordinal)
	p.placed = append(p.placed, slot)
	if p.err != nil {
		return nil, false, p.err
	}
	if p.withheld[slot] {
		return nil, false, nil
	}
	return p.selector, true, nil
}

func (p *placer) Pending(context.Context, workload.ReconcileInput, workload.ComponentPlan, workload.InstancePlan, workload.RunnerPlan, int32) (string, bool, error) {
	return "", false, nil
}

const provisionedSelectorKey = "example.com/capacity"

// TestCreate_ProvisionerWithholdsThePodUntilItsCapacityIsReady: the
// Create pass commits the attempt but creates nothing while the
// provisioner withholds the pod — no pod means nothing for the scheduler
// to place onto capacity that is not there — and once the capacity is
// ready the pod is created confined to it.
func TestCreate_ProvisionerWithholdsThePodUntilItsCapacityIsReady(t *testing.T) {
	input, plan, tcr, _, c, isvc := createGateFixture(t, time.Now())
	p := &placer{
		withheld: map[string]bool{placerSlot(workload.RunnerDefault, 0): true},
		selector: map[string]string{provisionedSelectorKey: "unit-a"},
	}
	deps := legacyTestDeps(c)
	deps.Provisioner = p

	if _, err := Create(context.Background(), deps, *input, plan, tcr); err != nil {
		t.Fatalf("withheld create: %v", err)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 0 {
		t.Fatalf("a withheld pod must not be created: got %d", len(pods))
	}
	if s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]; s.Phase != v1beta1.OMENativeInstanceCreating {
		t.Errorf("the attempt is committed while its pod waits: got %q", s.Phase)
	}
	if want := []string{placerSlot(workload.RunnerDefault, 0)}; !reflect.DeepEqual(p.placed, want) {
		t.Errorf("placed = %v, want %v", p.placed, want)
	}

	p.withheld = nil
	next := legacyTestInput(isvc, c, workload.ComponentEngine)
	next.Clock = input.Clock
	if _, err := Create(context.Background(), deps, next, plan, tcr); err != nil {
		t.Fatalf("ready create: %v", err)
	}
	pods := createGatePods(t, c, isvc.Namespace)
	if len(pods) != 1 {
		t.Fatalf("a ready pod must be created: got %d", len(pods))
	}
	if got := pods[0].Spec.NodeSelector[provisionedSelectorKey]; got != "unit-a" {
		t.Errorf("nodeSelector[%s] = %q, want the provisioned capacity", provisionedSelectorKey, got)
	}
}

// TestCreate_QueuedInstanceIsConfinedWithoutWaiting: an Instance whose pods
// wait on a queue is created at once, confined by the provisioner's Confine
// and carrying its annotations; Place is never asked, so nothing waits for
// capacity before the queue admits the pods.
func TestCreate_QueuedInstanceIsConfinedWithoutWaiting(t *testing.T) {
	input, plan, tcr, _, c, isvc := createGateFixture(t, time.Now())
	p := &placer{
		queued:      true,
		selector:    map[string]string{provisionedSelectorKey: "unit-a"},
		annotations: map[string]string{"example.com/created-before-capacity": "true"},
	}
	deps := legacyTestDeps(c)
	deps.Provisioner = p

	if _, err := Create(context.Background(), deps, *input, plan, tcr); err != nil {
		t.Fatalf("create: %v", err)
	}
	pods := createGatePods(t, c, isvc.Namespace)
	if len(pods) != 1 {
		t.Fatalf("a queued Instance's pod must be created at once: got %d", len(pods))
	}
	if got := pods[0].Spec.NodeSelector[provisionedSelectorKey]; got != "unit-a" {
		t.Errorf("nodeSelector[%s] = %q, want the confined capacity", provisionedSelectorKey, got)
	}
	if got := pods[0].Annotations["example.com/created-before-capacity"]; got != "true" {
		t.Errorf("annotation = %q, want the provisioner's annotation", got)
	}
	if len(p.placed) != 0 {
		t.Errorf("Place asked about %v, want never for a queued Instance", p.placed)
	}
	if want := []string{placerSlot(workload.RunnerDefault, 0)}; !reflect.DeepEqual(p.confined, want) {
		t.Errorf("confined = %v, want %v", p.confined, want)
	}
}

// TestCreate_UnqueuedInstanceWaitsForPlace: an Instance no queue governs
// waits for Place, and Confine is never asked.
func TestCreate_UnqueuedInstanceWaitsForPlace(t *testing.T) {
	input, plan, tcr, _, c, isvc := createGateFixture(t, time.Now())
	p := &placer{withheld: map[string]bool{placerSlot(workload.RunnerDefault, 0): true}}
	deps := legacyTestDeps(c)
	deps.Provisioner = p

	if _, err := Create(context.Background(), deps, *input, plan, tcr); err != nil {
		t.Fatalf("create: %v", err)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 0 {
		t.Fatalf("a withheld pod must not be created: got %d", len(pods))
	}
	if len(p.confined) != 0 {
		t.Errorf("Confine asked about %v, want never for an Instance no queue governs", p.confined)
	}
}

// TestConfineRefusesAConflictingAnnotation: an annotation the template sets
// to another value is not overwritten.
func TestConfineRefusesAConflictingAnnotation(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"example.com/a": "template"}}}
	if err := confine(pod, nil, map[string]string{"example.com/a": "provisioner"}); err == nil {
		t.Fatal("confine overwrote an annotation the template sets")
	}
	pod = &corev1.Pod{}
	if err := confine(pod, map[string]string{provisionedSelectorKey: "unit-a"}, map[string]string{"example.com/a": "true"}); err != nil {
		t.Fatalf("confine: %v", err)
	}
	if pod.Annotations["example.com/a"] != "true" || pod.Spec.NodeSelector[provisionedSelectorKey] != "unit-a" {
		t.Fatalf("confine = %+v, want the selector and the annotation merged", pod)
	}
}

// TestCreate_AConfinedGangIsNotWarnedAboutSplitting: a gang the
// provisioner confines shares one unit of capacity, so its workers are
// co-located without any podAffinity. The split-risk warning is for a
// gang nothing confines.
func TestCreate_AConfinedGangIsNotWarnedAboutSplitting(t *testing.T) {
	for _, tc := range []struct {
		name     string
		selector map[string]string
		wantWarn int
	}{
		{"confined", map[string]string{provisionedSelectorKey: "unit-a"}, 0},
		{"unconfined", nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input, _, tcr, _, c, isvc := createGateFixture(t, time.Now())
			rec := record.NewFakeRecorder(8)
			deps := legacyTestDeps(c)
			deps.Recorder = rec
			deps.Provisioner = &placer{selector: tc.selector}

			plan := legacyMultiPodComponentPlan(workload.UpdateStrategyRecreatePod)
			if _, err := Create(context.Background(), deps, *input, plan, tcr); err != nil {
				t.Fatalf("create: %v", err)
			}
			pods := createGatePods(t, c, isvc.Namespace)
			if len(pods) != 2 {
				t.Fatalf("the gang must be created: got %d pod(s)", len(pods))
			}
			for _, pod := range pods {
				if got, want := pod.Spec.NodeSelector[provisionedSelectorKey], tc.selector[provisionedSelectorKey]; got != want {
					t.Errorf("pod %s nodeSelector[%s] = %q, want %q", pod.Name, provisionedSelectorKey, got, want)
				}
			}
			if got := countGangSplitWarnings(rec); got != tc.wantWarn {
				t.Errorf("GangSplitRisk warnings = %d, want %d", got, tc.wantWarn)
			}
		})
	}
}

// TestCreate_ProvisionerErrorFailsThePass: a provisioner that cannot
// answer is not a withheld pod; the pass reports the error, names the
// pod, and creates nothing.
func TestCreate_ProvisionerErrorFailsThePass(t *testing.T) {
	input, plan, tcr, _, c, isvc := createGateFixture(t, time.Now())
	boom := errors.New("capacity read failed")
	deps := legacyTestDeps(c)
	deps.Provisioner = &placer{err: boom}

	_, err := Create(context.Background(), deps, *input, plan, tcr)
	if !errors.Is(err, boom) {
		t.Fatalf("Create err = %v, want the provisioner's error", err)
	}
	if !strings.Contains(err.Error(), query.PodName(isvc.Name, workload.ComponentEngine, 0, workload.RunnerDefault, 0)) {
		t.Errorf("error must name the pod: %v", err)
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 0 {
		t.Fatalf("no pod may be created when placement fails: got %d", len(pods))
	}
}

// TestProvisionPods_AnInstanceStartsTogether: every member is asked —
// so provisioning starts for all of them on the same pass — but one
// withheld member withholds the whole batch.
func TestProvisionPods_AnInstanceStartsTogether(t *testing.T) {
	plan := legacyMultiPodComponentPlan(workload.UpdateStrategyRecreatePod)
	inst := plan.Instances[0]
	targets := []podTarget{
		{Name: "leader-0", Runner: inst.Runners[0], Ordinal: 0},
		{Name: "worker-0", Runner: inst.Runners[1], Ordinal: 0},
	}

	t.Run("one withheld member withholds all", func(t *testing.T) {
		p := &placer{withheld: map[string]bool{placerSlot(workload.RunnerLeader, 0): true}}
		_, _, ready, err := provisionPods(context.Background(), workload.Deps{Provisioner: p}, workload.ReconcileInput{}, plan, inst, targets)
		if err != nil || ready {
			t.Fatalf("provisionPods = ready %v, err %v; want withheld", ready, err)
		}
		if len(p.placed) != len(targets) {
			t.Errorf("placed = %v, want every member asked", p.placed)
		}
	})

	t.Run("ready members carry their selectors in target order", func(t *testing.T) {
		p := &placer{selector: map[string]string{provisionedSelectorKey: "unit-a"}}
		selectors, _, ready, err := provisionPods(context.Background(), workload.Deps{Provisioner: p}, workload.ReconcileInput{}, plan, inst, targets)
		if err != nil || !ready {
			t.Fatalf("provisionPods = ready %v, err %v; want ready", ready, err)
		}
		if len(selectors) != len(targets) || selectors[1][provisionedSelectorKey] != "unit-a" {
			t.Errorf("selectors = %v, want one per target", selectors)
		}
	})

	t.Run("no provisioner places every member unconfined", func(t *testing.T) {
		selectors, _, ready, err := provisionPods(context.Background(), workload.Deps{}, workload.ReconcileInput{}, plan, inst, targets)
		if err != nil || !ready || len(selectors) != len(targets) {
			t.Fatalf("provisionPods = %v, ready %v, err %v; want every target ready and unconfined", selectors, ready, err)
		}
		for i, s := range selectors {
			if len(s) != 0 {
				t.Errorf("selectors[%d] = %v, want none", i, s)
			}
		}
	})
}

// TestConfine: the provisioned selector is merged into the pod, never
// aliased, and a template that selects the same key with another value
// is refused rather than overridden.
func TestConfine(t *testing.T) {
	selector := map[string]string{provisionedSelectorKey: "unit-a"}

	pod := &corev1.Pod{}
	if err := confine(pod, selector, nil); err != nil {
		t.Fatalf("confine: %v", err)
	}
	if pod.Spec.NodeSelector[provisionedSelectorKey] != "unit-a" {
		t.Errorf("nodeSelector = %v, want the provisioned key", pod.Spec.NodeSelector)
	}
	pod.Spec.NodeSelector["other"] = "x"
	if _, aliased := selector["other"]; aliased {
		t.Error("the pod must not share the provisioner's map")
	}

	agreeing := &corev1.Pod{Spec: corev1.PodSpec{NodeSelector: map[string]string{provisionedSelectorKey: "unit-a", "zone": "z1"}}}
	if err := confine(agreeing, selector, nil); err != nil {
		t.Errorf("an agreeing template: %v", err)
	}
	if agreeing.Spec.NodeSelector["zone"] != "z1" {
		t.Errorf("the template's own keys must survive: %v", agreeing.Spec.NodeSelector)
	}

	conflicting := &corev1.Pod{Spec: corev1.PodSpec{NodeSelector: map[string]string{provisionedSelectorKey: "unit-b"}}}
	if err := confine(conflicting, selector, nil); err == nil {
		t.Error("a template selecting other capacity must be refused")
	}

	if err := confine(&corev1.Pod{}, nil, nil); err != nil {
		t.Errorf("no selector is a no-op: %v", err)
	}
}

// TestCreate_ConflictingSelectorCreatesNothing: a template that already
// pins the provisioner's key to other capacity would never schedule, so
// the create fails instead of landing an unplaceable pod.
func TestCreate_ConflictingSelectorCreatesNothing(t *testing.T) {
	input, plan, tcr, _, c, isvc := createGateFixture(t, time.Now())
	input.DesiredSpec.PodSpec.NodeSelector = map[string]string{provisionedSelectorKey: "unit-b"}
	deps := legacyTestDeps(c)
	deps.Provisioner = &placer{selector: map[string]string{provisionedSelectorKey: "unit-a"}}

	if _, err := Create(context.Background(), deps, *input, plan, tcr); err == nil {
		t.Fatal("Create must refuse a template that selects other capacity")
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 0 {
		t.Fatalf("no pod may be created: got %d", len(pods))
	}
}

// The revision a Create attempt renders is the one its pods stamp. A member
// refilled into an Instance that still has live pods of its running revision
// joins that revision, whatever the roll target is; an Instance with no live
// pod left, and a first materialization, render the target.

// runningRevisionName is the stored revision the refill fixtures' Instance
// runs. Its hash differs from the roll target's, as does its template.
const runningRevisionName = "llama-70b-engine-0000000a"

// refillFixture is a gang Instance recorded on runningRevisionName while the
// roll target is the current template, with the stored revision's
// ControllerRevision seeded unless a test withholds it.
type refillFixture struct {
	input   *workload.ReconcileInput
	plan    workload.ComponentPlan
	target  *appsv1.ControllerRevision
	running *appsv1.ControllerRevision
	calls   *[]retryBlockCall
	client  client.Client
	isvc    *v1beta1.InferenceService
}

func newRefillFixture(t *testing.T, t0 time.Time, row v1beta1.OMENativeInstanceStatus, storeRunning bool) *refillFixture {
	t.Helper()
	row.RunningRevision = runningRevisionName
	input, _, target, calls, c, isvc := createGateFixture(t, t0, row)
	running := storedPayloadRevision(t, runningRevisionName, revision.DataPayload{
		PodSpec:         legacyTargetSpecImage("test:v0"),
		WorkerPodSpec:   legacyTargetSpecImage("test:v0-worker"),
		PairingProtocol: ptr.To("proto-v0"),
	})
	if storeRunning {
		if err := c.Create(context.Background(), running); err != nil {
			t.Fatalf("seed the running revision: %v", err)
		}
	}
	plan := legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain)
	plan.PairingProtocol = "proto-v1"
	return &refillFixture{input: input, plan: plan, target: target, running: running, calls: calls, client: c, isvc: isvc}
}

// seedLeader leaves the gang's leader up at the running revision: a member
// that is runtime-ready, which the refill of the rest of the set joins.
func (f *refillFixture) seedLeader(t *testing.T) {
	t.Helper()
	createGateGangPod(t, f.client, f.isvc, 0, "leader", 0)
	pinPodRevision(t, f.client, f.isvc, f.podName("leader"), f.running)
	pod := f.pod(t, f.podName("leader"))
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now()),
	})
	if err := f.client.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("mark the leader runtime-ready: %v", err)
	}
}

// seedDeadWorker leaves the gang's worker on its stable name, exited
// Succeeded at the running revision.
func (f *refillFixture) seedDeadWorker(t *testing.T) {
	t.Helper()
	createGateGangPod(t, f.client, f.isvc, 0, "worker", 0)
	pinPodRevision(t, f.client, f.isvc, f.podName("worker"), f.running)
	pod := f.pod(t, f.podName("worker"))
	pod.Status.Phase = corev1.PodSucceeded
	if err := f.client.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("kill the worker: %v", err)
	}
}

func (f *refillFixture) podName(runner string) string {
	return query.PodName(f.isvc.Name, workload.ComponentEngine, 0, runner, 0)
}

func (f *refillFixture) pod(t *testing.T, name string) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{}
	if err := f.client.Get(context.Background(), client.ObjectKey{Namespace: f.isvc.Namespace, Name: name}, pod); err != nil {
		t.Fatalf("get pod %s: %v", name, err)
	}
	return pod
}

func (f *refillFixture) run(t *testing.T, deps workload.Deps) ctrl.Result {
	t.Helper()
	res, err := Create(context.Background(), deps, *f.input, f.plan, f.target)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	return res
}

// reobserve starts the next pass from the persisted status, as the
// dispatcher does.
func (f *refillFixture) reobserve(t *testing.T) {
	t.Helper()
	legacyResetExpectations(t)
	f.input.ObservedState.InstanceStatuses = legacyInstanceStatuses(f.client, f.isvc, workload.ComponentEngine)
}

func (f *refillFixture) row(t *testing.T) v1beta1.OMENativeInstanceStatus {
	t.Helper()
	rows := legacyInstanceStatusesOnIR(f.client, f.isvc, workload.ComponentEngine)
	if len(rows) != 1 {
		t.Fatalf("rows = %+v, want exactly one", rows)
	}
	return rows[0]
}

// requireRenderedAt asserts pod is a render of rev's template: its revision
// label, its image and its pairing protocol are all that revision's.
func requireRenderedAt(t *testing.T, pod *corev1.Pod, rev *appsv1.ControllerRevision, image, protocol string) {
	t.Helper()
	if got := pod.Labels[query.LabelRevisionHash]; got != query.RevisionOf(rev).Hash() {
		t.Errorf("pod %s revision label = %q, want %s", pod.Name, got, query.RevisionOf(rev).Hash())
	}
	if got := pod.Spec.Containers[0].Image; got != image {
		t.Errorf("pod %s image = %q, want %q", pod.Name, got, image)
	}
	if got := pod.Labels[query.LabelPairingProtocol]; got != protocol {
		t.Errorf("pod %s pairing protocol = %q, want %q", pod.Name, got, protocol)
	}
}

// A Ready gang running one revision that lost its worker while the roll
// target is another: the refilled worker is the running revision's worker
// template, stamped with that revision, so the Instance never holds two
// revisions. The attempt pins the revision it renders and starts on that
// revision's RetryBlock, and the row keeps the revision it runs.
func TestCreate_MemberRefillKeepsTheRunningRevision(t *testing.T) {
	f := newRefillFixture(t, time.Now(), v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
	}, true)
	f.seedLeader(t)

	f.run(t, legacyTestDeps(f.client))

	if pods := createGatePods(t, f.client, f.isvc.Namespace); len(pods) != 2 {
		t.Fatalf("the lost worker must be refilled: got %d pod(s) want 2", len(pods))
	}
	requireRenderedAt(t, f.pod(t, f.podName("worker")), f.running, "test:v0-worker", "proto-v0")
	row := f.row(t)
	if row.Phase != v1beta1.OMENativeInstanceCreating || row.Operation == nil ||
		row.Operation.Type != v1beta1.InstanceOperationCreate || row.Operation.TargetRevision != runningRevisionName {
		t.Errorf("the refill must open a Create attempt pinned to the running revision, got %+v", row)
	}
	if row.RunningRevision != runningRevisionName {
		t.Errorf("RunningRevision = %q, want %s kept", row.RunningRevision, runningRevisionName)
	}
	for _, call := range *f.calls {
		if call.rev != runningRevisionName {
			t.Errorf("the attempt start touched the block of %s, want only %s", call.rev, runningRevisionName)
		}
	}
	if len(*f.calls) == 0 {
		t.Errorf("the attempt start must be recorded on the running revision's block")
	}
}

// The worker exited Succeeded on its stable name. The first pass recycles
// the dead pod and commits the attempt pinned to the running revision; the
// next pass, reading that pin, renders the worker at the running revision
// although the roll target has not changed.
func TestCreate_MemberRefillAfterTheRecycleKeepsTheRunningRevision(t *testing.T) {
	f := newRefillFixture(t, time.Now(), v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
	}, true)
	f.seedLeader(t)
	f.seedDeadWorker(t)
	deps := legacyTestDeps(f.client)

	f.run(t, deps)
	pods := createGatePods(t, f.client, f.isvc.Namespace)
	if len(pods) != 1 || pods[0].Name != f.podName("leader") {
		t.Fatalf("the first pass must recycle the dead worker and create nothing yet, got %d pod(s)", len(pods))
	}
	if row := f.row(t); row.Operation == nil || row.Operation.TargetRevision != runningRevisionName {
		t.Fatalf("the recycle pass must commit the attempt pinned to the running revision, got %+v", row)
	}

	f.reobserve(t)
	f.run(t, deps)
	if pods := createGatePods(t, f.client, f.isvc.Namespace); len(pods) != 2 {
		t.Fatalf("the second pass must rebuild the worker: got %d pod(s) want 2", len(pods))
	}
	requireRenderedAt(t, f.pod(t, f.podName("worker")), f.running, "test:v0-worker", "proto-v0")
}

// A roll target whose RetryBlock is Held denies pods at that revision, not a
// member refilled at the revision the Instance runs. A Held block on the
// running revision does deny the refill: the pod would be one more at a
// revision the block holds, and the row is left unstamped.
func TestCreate_MemberRefillAnswersToTheRunningRevisionsBlock(t *testing.T) {
	for _, tc := range []struct {
		name    string
		held    func(f *refillFixture) string
		created int
	}{
		{name: "held target", held: func(f *refillFixture) string { return f.target.Name }, created: 2},
		{name: "held running revision", held: func(f *refillFixture) string { return runningRevisionName }, created: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRefillFixture(t, time.Now(), v1beta1.OMENativeInstanceStatus{
				Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			}, true)
			f.seedLeader(t)
			f.input.ObservedState.RetryBlocks = []workload.RetryBlock{
				{TargetRevision: tc.held(f), State: workload.RetryBlockHeld, AttemptsStarted: 1, Reason: "ImagePullBackOff"},
			}

			f.run(t, legacyTestDeps(f.client))

			if pods := createGatePods(t, f.client, f.isvc.Namespace); len(pods) != tc.created {
				t.Fatalf("got %d pod(s) want %d", len(pods), tc.created)
			}
			row := f.row(t)
			if tc.created == 2 {
				requireRenderedAt(t, f.pod(t, f.podName("worker")), f.running, "test:v0-worker", "proto-v0")
				return
			}
			if row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil {
				t.Errorf("a denied refill must not stamp an attempt, got %+v", row)
			}
			if len(*f.calls) != 0 {
				t.Errorf("a denied refill must not touch any block: %d call(s)", len(*f.calls))
			}
		})
	}
}

// A refill whose running revision has no ControllerRevision left creates
// nothing: rendering the current template under that revision's label would
// put a pod of the target inside an Instance of the running revision. The
// attempt stays open on the pin and the row says why.
func TestCreate_MemberRefillHoldsWhenTheRunningRevisionIsGone(t *testing.T) {
	f := newRefillFixture(t, time.Now(), v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
	}, false)
	f.seedLeader(t)
	rec := record.NewFakeRecorder(8)

	f.run(t, workload.Deps{Client: f.client, Recorder: rec})

	if pods := createGatePods(t, f.client, f.isvc.Namespace); len(pods) != 1 {
		t.Fatalf("nothing may be rendered for a gone revision: got %d pod(s) want the 1 survivor", len(pods))
	}
	row := f.row(t)
	if row.Phase != v1beta1.OMENativeInstanceCreating || row.Operation == nil || row.Operation.TargetRevision != runningRevisionName {
		t.Errorf("the attempt must stay open on the running revision, got %+v", row)
	}
	var warnings []string
	for len(rec.Events) > 0 {
		if e := <-rec.Events; strings.Contains(e, string(workload.EventReasonRepairRevisionGone)) {
			warnings = append(warnings, e)
		}
	}
	if len(warnings) != 1 || !strings.Contains(warnings[0], runningRevisionName) || !strings.HasPrefix(warnings[0], "Warning ") {
		t.Fatalf("%s events = %v, want one Warning naming %s", workload.EventReasonRepairRevisionGone, warnings, runningRevisionName)
	}
}

// An Instance with no row at all renders the roll target: a first
// materialization has no revision of its own to keep.
func TestCreate_FirstMaterializationRendersTheTarget(t *testing.T) {
	input, _, target, _, c, isvc := createGateFixture(t, time.Now())
	plan := legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain)
	plan.PairingProtocol = "proto-v1"

	if _, err := Create(context.Background(), legacyTestDeps(c), *input, plan, target); err != nil {
		t.Fatalf("create: %v", err)
	}

	pods := createGatePods(t, c, isvc.Namespace)
	if len(pods) != 2 {
		t.Fatalf("got %d pod(s) want the whole gang", len(pods))
	}
	for i := range pods {
		requireRenderedAt(t, &pods[i], target, "test:v1", "proto-v1")
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Operation == nil || s.Operation.TargetRevision != target.Name {
		t.Errorf("a first materialization pins the target, got %+v", s.Operation)
	}
}

// A row demoted for losing every pod still records the revision it ran, but
// serves nothing: its rebuild renders the roll target as a unit, with no pod
// set torn down for it, and the row keeps its record until the promote.
func TestCreate_PodlessDemotedRowRendersTheTarget(t *testing.T) {
	f := newRefillFixture(t, time.Now(), v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstancePending,
	}, true)

	f.run(t, legacyTestDeps(f.client))

	pods := createGatePods(t, f.client, f.isvc.Namespace)
	if len(pods) != 2 {
		t.Fatalf("got %d pod(s) want the whole gang", len(pods))
	}
	for i := range pods {
		requireRenderedAt(t, &pods[i], f.target, "test:v1", "proto-v1")
	}
	row := f.row(t)
	if row.Operation == nil || row.Operation.TargetRevision != f.target.Name || row.RunningRevision != runningRevisionName {
		t.Errorf("a podless rebuild pins the target and keeps the recorded revision, got %+v", row)
	}
}

// A row that lost every pod while the roll is held on its target is rebuilt
// at the revision it ran, as a repair would rebuild it: the target's retry
// schedule admits no start this pass (a backoff not yet due, or the record
// Held), so a rebuild at the target would wait on the schedule or fail as
// the last attempt did, and the Instance would stay down until the roll
// moves. A target whose backoff is due is one the roll can start on, and
// the rebuild renders it as before.
func TestCreate_PodlessRowUnderAHeldRollRendersItsRevision(t *testing.T) {
	now := time.Now()
	at := func(d time.Duration) *metav1.Time { return ptr.To(metav1.NewTime(now.Add(d))) }
	for _, tc := range []struct {
		name  string
		block workload.RetryBlock
		// running is the revision the rebuild renders: the row's own while
		// the schedule holds the roll, the target otherwise.
		running bool
	}{
		{name: "backoff not yet due", block: workload.RetryBlock{State: workload.RetryBlockBackoff, NextRetryAt: at(5 * time.Minute)}, running: true},
		{name: "record held", block: workload.RetryBlock{State: workload.RetryBlockHeld}, running: true},
		{name: "backoff due", block: workload.RetryBlock{State: workload.RetryBlockBackoff, NextRetryAt: at(-time.Second)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRefillFixture(t, now, v1beta1.OMENativeInstanceStatus{
				Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstancePending,
			}, true)
			tc.block.TargetRevision = f.target.Name
			f.input.ObservedState.RetryBlocks = []workload.RetryBlock{tc.block}

			f.run(t, legacyTestDeps(f.client))

			pods := createGatePods(t, f.client, f.isvc.Namespace)
			if len(pods) != 2 {
				t.Fatalf("got %d pod(s) want the whole gang", len(pods))
			}
			rev, leaderImage, workerImage, protocol := f.target, "test:v1", "test:v1", "proto-v1"
			if tc.running {
				rev, leaderImage, workerImage, protocol = f.running, "test:v0", "test:v0-worker", "proto-v0"
			}
			for i := range pods {
				image := leaderImage
				if pods[i].Labels[query.LabelRunner] == "worker" {
					image = workerImage
				}
				requireRenderedAt(t, &pods[i], rev, image, protocol)
			}
			if row := f.row(t); row.Operation == nil || row.Operation.TargetRevision != rev.Name || row.RunningRevision != runningRevisionName {
				t.Errorf("the rebuild records %s and keeps the recorded revision, got %+v", rev.Name, row)
			}
		})
	}
}

// planGateHolds is a plan gate that admits no start: no run records the
// plan, or the plan does not resolve.
func planGateHolds() (bool, workload.RolloutHoldGate, string) {
	return false, workload.RolloutHoldGate(v1beta1.RolloutHoldGatePlan), "the plan gate admits no start: no run records the plan"
}

// A promoted Instance that lost every pod while the plan gate holds is
// rebuilt on the revision it ran and stays there pass after pass: the first
// pass opens the attempt on that revision and renders its whole set
// from the stored template, and the passes after neither retire the attempt
// onto the held target nor build a pod there. Once the gate admits a start,
// the refill in flight, nothing of it up, is retired onto the target.
func TestCreate_PodlessRowUnderAHeldPlanGateKeepsItsRevisionAcrossPasses(t *testing.T) {
	f := newRefillFixture(t, time.Now(), v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstancePending,
	}, true)
	f.input.PlanGate = planGateHolds
	rec := record.NewFakeRecorder(16)
	deps := legacyTestDeps(f.client)
	deps.Recorder = rec
	for pass := 1; pass <= 3; pass++ {
		if pass > 1 {
			f.reobserve(t)
		}
		f.run(t, deps)
		pods := createGatePods(t, f.client, f.isvc.Namespace)
		if len(pods) != 2 {
			t.Fatalf("pass %d: got %d pod(s), want the whole gang on the revision the Instance ran", pass, len(pods))
		}
		for i := range pods {
			image := "test:v0"
			if pods[i].Labels[query.LabelRunner] == "worker" {
				image = "test:v0-worker"
			}
			requireRenderedAt(t, &pods[i], f.running, image, "proto-v0")
		}
		row := f.row(t)
		if row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationCreate || row.Operation.TargetRevision != runningRevisionName {
			t.Fatalf("pass %d: the attempt must stay on %s while the plan gate holds, got %+v", pass, runningRevisionName, row.Operation)
		}
		for _, e := range drainEvents(rec) {
			if strings.Contains(e, string(workload.EventReasonCreateAttemptSuperseded)) {
				t.Fatalf("pass %d retired the attempt onto the held target: %q", pass, e)
			}
		}
	}
	f.input.PlanGate = nil
	f.reobserve(t)
	f.run(t, deps)
	if row := f.row(t); row.Operation == nil || row.Operation.TargetRevision != f.target.Name {
		t.Fatalf("once the gate admits a start the refill in flight is retired onto %s, got %+v", f.target.Name, row.Operation)
	}
}

// A row that lost every pod while the roll's partition holds its Instance
// is the held side of the split: the rebuild renders the revision the row
// records and pins it, so the held set keeps its size and only a release of
// the hold moves the Instance. The canary step's projected partition and
// the user's own rollingUpdate partition hold alike, and the roll target's
// retry record paces attempts at the target, not this rebuild. Released,
// the same row renders the roll target under that record; a Failed row
// whose attempt was disposed follows the same rule, and so does a held
// attempt whose pods are gone, in either phase its pods last gave it.
func TestCreate_PodlessHeldRowKeepsItsRevision(t *testing.T) {
	t0 := time.Now()
	for _, tc := range []struct {
		name  string
		phase v1beta1.OMENativeInstancePhase
		// parked keeps a held Update attempt on the row.
		parked bool
		// step is the canary step's projected partition; user is the
		// user's own rollingUpdate partition. nil leaves either unset.
		step, user *int32
		// targetBlocked seeds a Backoff block on the roll target that is
		// not due for an hour.
		targetBlocked bool
		keeps         bool
		// denied expects no pod and no write: the target's block holds a
		// rebuild at the target.
		denied bool
	}{
		{name: "demoted row the step holds", phase: v1beta1.OMENativeInstancePending, step: ptr.To[int32](1), keeps: true},
		{name: "demoted row the step released", phase: v1beta1.OMENativeInstancePending, step: ptr.To[int32](0)},
		{name: "disposed Failed row the step holds", phase: v1beta1.OMENativeInstanceFailed, step: ptr.To[int32](1), keeps: true},
		{name: "held attempt the step holds", phase: v1beta1.OMENativeInstanceFailed, parked: true, step: ptr.To[int32](1), keeps: true},
		{name: "parked attempt last read serving the step holds", phase: v1beta1.OMENativeInstanceUpdating, parked: true, step: ptr.To[int32](1), keeps: true},
		{name: "held attempt the step released", phase: v1beta1.OMENativeInstanceFailed, parked: true, step: ptr.To[int32](0)},
		{name: "demoted row under the user's own partition", phase: v1beta1.OMENativeInstancePending, user: ptr.To[int32](1), keeps: true},
		{name: "held attempt under the user's own partition", phase: v1beta1.OMENativeInstanceFailed, parked: true, user: ptr.To[int32](1), keeps: true},
		{name: "held attempt under the user's own partition with the target's block not due", phase: v1beta1.OMENativeInstanceFailed, parked: true, user: ptr.To[int32](1), targetBlocked: true, keeps: true},
		{name: "held attempt released with the target's block not due", phase: v1beta1.OMENativeInstanceFailed, parked: true, targetBlocked: true, denied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seed := v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: tc.phase}
			if tc.parked {
				seed.Operation = &v1beta1.InstanceOperation{
					ID: "op-parked", Type: v1beta1.InstanceOperationUpdate, Step: workload.UpdateStepParked,
					TargetRevision: "comp-rev-parked", Waiting: string(workload.RolloutHoldGateRetryBlock),
				}
			}
			f := newRefillFixture(t, t0, seed, true)
			if tc.step != nil {
				f.input.DesiredSpec.Pacing = &workload.WorkloadPacing{Partition: tc.step}
			}
			if tc.user != nil {
				f.plan.UpdateStrategy.RollingUpdate = &workload.RollingUpdate{Partition: tc.user}
			}
			if tc.targetBlocked {
				f.input.ObservedState.RetryBlocks = []workload.RetryBlock{{
					TargetRevision: f.target.Name, State: workload.RetryBlockBackoff, AttemptsStarted: 1,
					NextRetryAt: ptr.To(metav1.NewTime(t0.Add(time.Hour))), Reason: "DeadlineExceeded",
				}}
			}

			res := f.run(t, legacyTestDeps(f.client))

			if tc.denied {
				if pods := createGatePods(t, f.client, f.isvc.Namespace); len(pods) != 0 {
					t.Fatalf("the target's block must hold a rebuild at the target: got %d pod(s)", len(pods))
				}
				if row := f.row(t); row.Phase != tc.phase || row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationUpdate {
					t.Errorf("a held rebuild must leave the row as it was, got %+v", row)
				}
				if len(*f.calls) != 0 {
					t.Errorf("a held rebuild must not touch any block: %d call(s)", len(*f.calls))
				}
				if res.RequeueAfter <= 0 || res.RequeueAfter > time.Hour {
					t.Errorf("the pass must wait for the block, got %+v", res)
				}
				return
			}
			if pods := createGatePods(t, f.client, f.isvc.Namespace); len(pods) != 2 {
				t.Fatalf("got %d pod(s) want the whole gang", len(pods))
			}
			wantRev, wantPin := f.target, f.target.Name
			leaderImage, workerImage, protocol := "test:v1", "test:v1", "proto-v1"
			if tc.keeps {
				wantRev, wantPin = f.running, runningRevisionName
				leaderImage, workerImage, protocol = "test:v0", "test:v0-worker", "proto-v0"
			}
			requireRenderedAt(t, f.pod(t, f.podName("leader")), wantRev, leaderImage, protocol)
			requireRenderedAt(t, f.pod(t, f.podName("worker")), wantRev, workerImage, protocol)
			row := f.row(t)
			if row.Phase != v1beta1.OMENativeInstanceCreating || row.Operation == nil ||
				row.Operation.Type != v1beta1.InstanceOperationCreate || row.Operation.TargetRevision != wantPin {
				t.Errorf("the rebuild must open a Create attempt pinned to %s, got %+v", wantPin, row)
			}
			if row.RunningRevision != runningRevisionName {
				t.Errorf("RunningRevision = %q, want %s kept until the promote", row.RunningRevision, runningRevisionName)
			}
			if len(*f.calls) == 0 {
				t.Errorf("the attempt start must be recorded on the block of %s", wantPin)
			}
			for _, call := range *f.calls {
				if call.rev != wantPin {
					t.Errorf("the attempt start touched the block of %s, want only %s", call.rev, wantPin)
				}
			}
		})
	}
}

// Two Instances that lost every pod under a canary step holding one of them
// come back on different revisions in one pass: the held Instance on the
// revision it ran, the Instance the step promoted on the roll target.
func TestCreate_PodlessRowsRebuildOnTheirSideOfTheCanaryStep(t *testing.T) {
	input, _, target, _, c, isvc := createGateFixture(t, time.Now(),
		v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstancePending, RunningRevision: runningRevisionName},
		v1beta1.OMENativeInstanceStatus{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstancePending, RunningRevision: runningRevisionName},
	)
	running := storedPayloadRevision(t, runningRevisionName, revision.DataPayload{
		PodSpec:         legacyTargetSpecImage("test:v0"),
		WorkerPodSpec:   legacyTargetSpecImage("test:v0-worker"),
		PairingProtocol: ptr.To("proto-v0"),
	})
	if err := c.Create(context.Background(), running); err != nil {
		t.Fatalf("seed the running revision: %v", err)
	}
	plan := legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain)
	plan.Replicas = 2
	plan.Instances = append(plan.Instances, workload.InstancePlan{Index: 1, Incarnation: 1, Runners: plan.Instances[0].Runners})
	plan.PairingProtocol = "proto-v1"
	input.DesiredSpec.Pacing = &workload.WorkloadPacing{Partition: ptr.To[int32](1)}

	if _, err := Create(context.Background(), legacyTestDeps(c), *input, plan, target); err != nil {
		t.Fatalf("create: %v", err)
	}

	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 4 {
		t.Fatalf("got %d pod(s) want both gangs", len(pods))
	}
	podOf := func(idx int32, runner string) *corev1.Pod {
		pod := &corev1.Pod{}
		name := query.PodName(isvc.Name, workload.ComponentEngine, idx, runner, 0)
		if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: name}, pod); err != nil {
			t.Fatalf("get pod %s: %v", name, err)
		}
		return pod
	}
	requireRenderedAt(t, podOf(0, "leader"), running, "test:v0", "proto-v0")
	requireRenderedAt(t, podOf(0, "worker"), running, "test:v0-worker", "proto-v0")
	requireRenderedAt(t, podOf(1, "leader"), target, "test:v1", "proto-v1")
	requireRenderedAt(t, podOf(1, "worker"), target, "test:v1", "proto-v1")
	pins := map[int32]string{}
	for _, row := range legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine) {
		if row.Operation != nil {
			pins[row.Index] = row.Operation.TargetRevision
		}
	}
	if pins[0] != runningRevisionName || pins[1] != target.Name {
		t.Errorf("pins = %v, want Instance 0 on %s and Instance 1 on %s", pins, runningRevisionName, target.Name)
	}
}

// stepStableSideFixture is a Component mid-canary: the status reports the
// running revision as current while the roll target is another one, and the
// running revision is stored so an attempt can render it.
type stepStableSideFixture struct {
	input   *workload.ReconcileInput
	plan    workload.ComponentPlan
	target  *appsv1.ControllerRevision
	running *appsv1.ControllerRevision
	calls   *[]retryBlockCall
	client  client.Client
	isvc    *v1beta1.InferenceService
}

func newStepStableSideFixture(t *testing.T, rows ...v1beta1.OMENativeInstanceStatus) *stepStableSideFixture {
	t.Helper()
	input, _, target, calls, c, isvc := createGateFixture(t, time.Now(), rows...)
	running := storedPayloadRevision(t, runningRevisionName, revision.DataPayload{
		PodSpec:         legacyTargetSpecImage("test:v0"),
		WorkerPodSpec:   legacyTargetSpecImage("test:v0-worker"),
		PairingProtocol: ptr.To("proto-v0"),
	})
	if err := c.Create(context.Background(), running); err != nil {
		t.Fatalf("seed the running revision: %v", err)
	}
	plan := legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain)
	plan.PairingProtocol = "proto-v1"
	input.ObservedState.CurrentRevision = runningRevisionName
	input.ObservedState.UpdateRevision = target.Name
	return &stepStableSideFixture{input: input, plan: plan, target: target, running: running, calls: calls, client: c, isvc: isvc}
}

func (f *stepStableSideFixture) run(t *testing.T) {
	t.Helper()
	if _, err := Create(context.Background(), legacyTestDeps(f.client), *f.input, f.plan, f.target); err != nil {
		t.Fatalf("create: %v", err)
	}
}

func (f *stepStableSideFixture) row(t *testing.T) v1beta1.OMENativeInstanceStatus {
	t.Helper()
	rows := legacyInstanceStatusesOnIR(f.client, f.isvc, workload.ComponentEngine)
	if len(rows) == 0 {
		t.Fatalf("no row written for Instance 0")
	}
	return rows[0]
}

// requireGangRenderedAt asserts Instance 0's whole gang was rendered at rev.
func (f *stepStableSideFixture) requireGangRenderedAt(t *testing.T, rev *appsv1.ControllerRevision, leaderImage, workerImage, protocol string) {
	t.Helper()
	if pods := createGatePods(t, f.client, f.isvc.Namespace); len(pods) != 2 {
		t.Fatalf("got %d pod(s) want the whole gang", len(pods))
	}
	for runner, image := range map[string]string{"leader": leaderImage, "worker": workerImage} {
		pod := &corev1.Pod{}
		name := query.PodName(f.isvc.Name, workload.ComponentEngine, 0, runner, 0)
		if err := f.client.Get(context.Background(), client.ObjectKey{Namespace: f.isvc.Namespace, Name: name}, pod); err != nil {
			t.Fatalf("get pod %s: %v", name, err)
		}
		requireRenderedAt(t, pod, rev, image, protocol)
	}
}

// An Instance that has run no revision, built while a canary step holds the
// Component, joins the step's stable side: with no row at all, which is what
// a scale-up adds, and with a disposed attempt that never ran a revision, the
// attempt renders the revision the status reports as current, records it
// as its target and starts on that revision's retry record. The share of the fleet on the
// canary revision then stays what the step set, and the step's roll, not the
// Create pass, moves the Instance onto the target.
func TestCreate_FirstMaterializationUnderACanaryStepJoinsTheStableSide(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows []v1beta1.OMENativeInstanceStatus
	}{
		{name: "no row"},
		{name: "disposed attempt that never ran a revision", rows: []v1beta1.OMENativeInstanceStatus{disposedFreshStart()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newStepStableSideFixture(t, tc.rows...)
			f.input.DesiredSpec.Pacing = &workload.WorkloadPacing{Partition: ptr.To[int32](1)}

			f.run(t)

			f.requireGangRenderedAt(t, f.running, "test:v0", "test:v0-worker", "proto-v0")
			s := f.row(t)
			if s.Operation == nil || s.Operation.TargetRevision != runningRevisionName {
				t.Errorf("the attempt must record the step's stable revision %s as its target, got %+v", runningRevisionName, s.Operation)
			}
			if s.RunningRevision != "" {
				t.Errorf("RunningRevision = %q, want none until the promote", s.RunningRevision)
			}
			if len(*f.calls) == 0 {
				t.Errorf("the attempt start must be recorded on the record of %s", runningRevisionName)
			}
			for _, call := range *f.calls {
				if call.rev != runningRevisionName {
					t.Errorf("the attempt start touched the record of %s, want only %s", call.rev, runningRevisionName)
				}
			}
		})
	}
}

// A first materialization renders the roll target wherever no canary step
// keeps a stable side for it: under the user's own rollingUpdate partition,
// which is no step; under a step that released the Component; before the
// Component has promoted any revision; and while the roll returns to the
// revision the status reports as current.
func TestCreate_FirstMaterializationRendersTheTargetWithNoStepStableSide(t *testing.T) {
	for _, tc := range []struct {
		name string
		// step is the canary step's projected partition; user is the
		// user's own rollingUpdate partition. nil leaves either unset.
		step, user *int32
		// current is the revision the status reports as current: the
		// running revision, the target, or none.
		current string
	}{
		{name: "the user's own partition", user: ptr.To[int32](1), current: runningRevisionName},
		{name: "the step released the Component", step: ptr.To[int32](0), current: runningRevisionName},
		{name: "no revision promoted yet", step: ptr.To[int32](1)},
		{name: "the roll returns to the current revision", step: ptr.To[int32](1), current: "target"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newStepStableSideFixture(t)
			f.input.ObservedState.CurrentRevision = tc.current
			if tc.current == "target" {
				f.input.ObservedState.CurrentRevision = f.target.Name
			}
			if tc.step != nil {
				f.input.DesiredSpec.Pacing = &workload.WorkloadPacing{Partition: tc.step}
			}
			if tc.user != nil {
				f.plan.UpdateStrategy.RollingUpdate = &workload.RollingUpdate{Partition: tc.user}
			}

			f.run(t)

			f.requireGangRenderedAt(t, f.target, "test:v1", "test:v1", "proto-v1")
			if s := f.row(t); s.Operation == nil || s.Operation.TargetRevision != f.target.Name {
				t.Errorf("a first materialization records the target here, got %+v", s.Operation)
			}
		})
	}
}

// A committed attempt whose target is the step's stable revision is one the
// pass finishes while the step holds the Component: its pods are rendered under
// the same operation. Once the step releases the Component the attempt is
// retired into a fresh one at the roll target, as any attempt off the target.
func TestCreate_StableSideAttemptFinishesWhileTheStepHoldsAndIsRetiredOnRelease(t *testing.T) {
	now := time.Now()
	committed := func() v1beta1.OMENativeInstanceStatus {
		return v1beta1.OMENativeInstanceStatus{
			Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
			Operation: &v1beta1.InstanceOperation{
				ID: "create-0-stable", Type: v1beta1.InstanceOperationCreate, Step: status.CreateStepCreatePods,
				TargetRevision: runningRevisionName,
				StartedAt:      metav1.NewTime(now), LastProgressAt: metav1.NewTime(now), Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
			},
		}
	}
	t.Run("the step holds: the attempt finishes on the stable revision", func(t *testing.T) {
		f := newStepStableSideFixture(t, committed())
		f.input.DesiredSpec.Pacing = &workload.WorkloadPacing{Partition: ptr.To[int32](1)}
		if !createFinishableAt(*f.input, f.input.ObservedState.Instance(0), f.target) {
			t.Fatalf("an attempt on the step's stable side is one to finish")
		}

		f.run(t)

		f.requireGangRenderedAt(t, f.running, "test:v0", "test:v0-worker", "proto-v0")
		if s := f.row(t); s.Operation == nil || s.Operation.ID != "create-0-stable" || s.Operation.TargetRevision != runningRevisionName {
			t.Errorf("the attempt must be kept, got %+v", s.Operation)
		}
	})
	t.Run("the step released: the attempt is retired to the target", func(t *testing.T) {
		f := newStepStableSideFixture(t, committed())
		f.input.DesiredSpec.Pacing = &workload.WorkloadPacing{Partition: ptr.To[int32](0)}
		if createFinishableAt(*f.input, f.input.ObservedState.Instance(0), f.target) {
			t.Fatalf("an attempt off the target with no step holding is retired, not finished")
		}

		f.run(t)

		if s := f.row(t); s.Operation == nil || s.Operation.ID == "create-0-stable" || s.Operation.TargetRevision != f.target.Name {
			t.Errorf("the attempt must be retired into a fresh one at %s, got %+v", f.target.Name, s.Operation)
		}
	})
}

// A parked attempt is the fresh start a disposed attempt leaves behind: the
// Create pass opens a first attempt over it once its pods are gone, in
// whichever phase its pods last gave it. While a live pod of the set
// stands the row is the roll's, in either phase; a set left only in dead
// pods is gone.
func TestCreateFreshStart_StoppedAttemptIsAFreshStart(t *testing.T) {
	parked := func(phase workload.InstancePhase) *workload.InstanceStatus {
		return &workload.InstanceStatus{Index: 0, Phase: phase, Operation: &workload.InstanceOperation{
			Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepParked, TargetRevision: "rev-b",
			Waiting: string(workload.RolloutHoldGateRetryBlock),
		}}
	}
	live := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "live"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	dead := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "dead"}, Status: corev1.PodStatus{Phase: corev1.PodFailed}}
	for _, phase := range []workload.InstancePhase{workload.InstancePhaseFailed, workload.InstancePhaseUpdating} {
		if !createFreshStart(parked(phase), nil) {
			t.Errorf("%s: a parked attempt whose set is gone must read as a fresh start", phase)
		}
		if !createFreshStart(parked(phase), []*corev1.Pod{dead}) {
			t.Errorf("%s: a parked attempt left only dead pods must read as a fresh start", phase)
		}
		if createFreshStart(parked(phase), []*corev1.Pod{live, dead}) {
			t.Errorf("%s: a parked attempt with a live pod standing is the roll's, not a fresh start", phase)
		}
	}
	inFlight := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseUpdating, Operation: &workload.InstanceOperation{
		Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: "rev-b",
	}}
	if createFreshStart(inFlight, nil) {
		t.Errorf("an attempt in flight is not a fresh start")
	}
}

// TestCreate_AttemptEndedByTheGangVerdictIsLeftAlone: a row keeping a
// Create the gang verdict ended is not the Create pass's, whether the
// name is still foreign or free again: no member is built, nothing is
// written and no wake-up is asked for. The row waits for the reset
// mailbox or a corrective revision.
func TestCreate_AttemptEndedByTheGangVerdictIsLeftAlone(t *testing.T) {
	t0 := time.Now()
	ended := disposedFreshStart()
	ended.Operation = &v1beta1.InstanceOperation{ID: "create-0-1", Type: v1beta1.InstanceOperationCreate, Step: status.CreateStepCreatePods, StartedAt: metav1.NewTime(t0), Deadline: metav1.NewTime(t0.Add(30 * time.Minute))}
	ended.LastFailure = &v1beta1.InstanceTermination{Reason: workload.PodGroupOwnershipConflictReason, Message: "PodGroup llama-70b-engine-0 is controlled by StatefulSet/other-owner, not by this owner", Time: metav1.NewTime(t0)}
	input, plan, tcr, calls, c, isvc := createGateFixture(t, t0, ended)
	// The attempt pinned the revision the pass would otherwise build at.
	input.ObservedState.InstanceStatuses[0].Operation.TargetRevision = tcr.Name
	before := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]

	for _, gangs := range []*workload.GangObservations{
		gangObservationsFor(0, workload.GangStateOwnershipConflict),
		nil,
	} {
		input.Gangs = gangs
		for pass := 0; pass < 2; pass++ {
			res, err := Create(context.Background(), legacyTestDeps(c), *input, plan, tcr)
			if err != nil {
				t.Fatalf("create pass %d (gangs=%v): %v", pass, gangs != nil, err)
			}
			if res != (ctrl.Result{}) {
				t.Errorf("pass %d (gangs=%v): an ended attempt asks for no wake-up: got %+v", pass, gangs != nil, res)
			}
		}
	}
	if pods := createGatePods(t, c, isvc.Namespace); len(pods) != 0 {
		t.Errorf("no member may be built for an ended attempt: got %d pod(s)", len(pods))
	}
	if len(*calls) != 0 {
		t.Errorf("an ended attempt touches no RetryBlock: %d calls", len(*calls))
	}
	if after := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]; after.Phase != before.Phase || after.Operation == nil || after.Operation.ID != before.Operation.ID {
		t.Errorf("row after the passes = %+v, want the kept Create left as it was", after)
	}
}

// gangObservationsFor wires one Instance's PodGroup classification into
// the input, the way the PodGroup pass does ahead of the dispatcher.
func gangObservationsFor(idx int32, state workload.GangState) *workload.GangObservations {
	g := workload.NewGangObservations()
	g.Record(idx, workload.GangObservation{Name: "llama-70b-engine-0", State: state, Message: "PodGroup llama-70b-engine-0 is controlled by StatefulSet/other-owner, not by this owner"})
	return g
}

// TestCreate_PutsASourceBackIntoServiceByLiftingTheDrainHoldItsSurgeLeft
// pins the gate write of the Create pass on a row it re-proves. A single-pod
// surge disposed at its drain step left its source out of rotation under
// the drain's hold, and the roll target is back on the revision the source
// runs. The hold is lifted before the serving gate is written, so the source
// returns to rotation: with PodReady already folded the row promotes in the
// same pass, and without it the row waits on the promote bar with its pod
// routable again.
func TestCreate_PutsASourceBackIntoServiceByLiftingTheDrainHoldItsSurgeLeft(t *testing.T) {
	const running = "llama-70b-engine-rev-v1hash"
	for _, tc := range []struct {
		name     string
		podReady bool
	}{
		{"PodReady folded, the row promotes", true},
		{"PodReady not yet folded, the row waits with its pod routable", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacyResetExpectations(t)
			isvc, ir := surgeISVCReady("llama-70b", "prod", 1)
			ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
				Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: running,
			}
			source := surgePodAtOrdinal(isvc, 0, 1, 0, true, false)
			source.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(running)
			if tc.podReady {
				podReadyAt(source, time.Now().Add(-time.Minute))
			}
			c := legacyNewFakeClient(t, isvc, ir, source)
			holdSourceForDrain(t, c, source)
			target := makeCR(t, c, isvc, running)
			input := legacyTestInput(isvc, c, workload.ComponentEngine)
			if _, err := Create(context.Background(), legacyTestDeps(c), input, surgePlan(), target); err != nil {
				t.Fatalf("Create: %v", err)
			}

			fresh := &corev1.Pod{}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(source), fresh); err != nil {
				t.Fatalf("read the source: %v", err)
			}
			if !podreadiness.IsServing(fresh) || podreadiness.HeldNotServingBy(fresh, podreadiness.WriterUpdateSurgeDrain) {
				t.Fatalf("the source is still held out of rotation after the gate write: conditions=%+v", fresh.Status.Conditions)
			}
			s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
			wantPhase := v1beta1.OMENativeInstanceFailed
			if tc.podReady {
				wantPhase = v1beta1.OMENativeInstanceReady
			}
			if s.Phase != wantPhase || s.Operation != nil || s.RunningRevision != running {
				t.Fatalf("row after the pass: phase=%s running=%s op=%+v, want phase=%s on %s with no operation",
					s.Phase, s.RunningRevision, s.Operation, wantPhase, running)
			}
		})
	}
}

// A migration pair's two rows are the migration record's for as long as
// their pins stand: the drive moves them, and only the record's completion
// or expiry ends a pin. A migration mode set to Never plans no migrate
// pass, so the Create pass is the first to meet the pair. It leaves both
// rows as they are and writes nothing on their pods. Two shapes, the
// source serving under its pin in both: the surge still coming up, and the
// surge stamped Failed by the scheduler grace.
func TestCreate_MigrationPairStandsUnderModeNever(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failSurge bool
	}{
		{name: "surge pending"},
		{name: "surge Failed under the scheduler grace", failSurge: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSinglePodMigFixture(t)
			const uuid = "mig-mode-never"
			f.records = []workload.MigrationRecord{mkMigRecord(uuid, 0, "node-a")}
			surgePods := driveToSurgePods(t, f, uuid, 1)
			if tc.failSurge {
				ir := f.getIR(t)
				surge := migrationStatusByIndex(t, ir, 1)
				surge.Phase = v1beta1.OMENativeInstanceFailed
				surge.LastFailure = &v1beta1.InstanceTermination{PodName: surgePods[0].Name, Reason: "Unschedulable", Time: metav1.Now()}
				if err := f.c.Status().Update(context.Background(), ir); err != nil {
					t.Fatalf("seed Failed surge row: %v", err)
				}
			}
			// The source pod is PodReady past any availability window, the
			// shape the promote bar admits; the kubelet stand-in brings the
			// surge pod's containers up.
			legacyFoldServingIntoPodReady(t, f.c, migPodsForInstance(t, f, 0)[0], time.Now().Add(-time.Hour))
			f.react(t)
			before := f.getIR(t).Status.InstanceStatuses

			// The plan keeps the surge index as the pair's protected index,
			// as the engine's plan does, and the mode plans no migrate pass
			// ahead of the Create pass.
			plan := f.plan
			plan.MigrationMode = workload.MigrationModeNever
			plan.Instances = append(append([]workload.InstancePlan(nil), plan.Instances...),
				workload.InstancePlan{Index: 1, Incarnation: 1, Runners: []workload.RunnerPlan{{Name: "default", Size: 1}}})
			f.recorder = record.NewFakeRecorder(16)
			legacyResetExpectations(t)
			if _, err := Create(context.Background(), f.deps(), f.input(t), plan, f.target); err != nil {
				t.Fatalf("create pass: %v", err)
			}

			after := f.getIR(t).Status.InstanceStatuses
			if diff := cmp.Diff(before, after); diff != "" {
				t.Errorf("the pair rows stand as they were (-before +after):\n%s", diff)
			}
			if pods := migPodsForInstance(t, f, 1); len(pods) != 1 || podreadiness.IsServing(pods[0]) {
				t.Errorf("the surge pod's serving gate is the drive's to write; got %d pod(s), serving=%v",
					len(pods), len(pods) == 1 && podreadiness.IsServing(pods[0]))
			}
			select {
			case ev := <-f.recorder.Events:
				t.Errorf("event recorded for a pair the record owns: %s", ev)
			default:
			}
		})
	}
}

// A refill can choose a different width after the plan has sized the group.
func TestCreateMissingPods_SizesTheGangsGroupForTheSetItCreates(t *testing.T) {
	const plannedKey = "topology.example.com/planned"
	const groupKey = "topology.example.com/group"
	writeErr := errors.New("group write failed")
	cases := []struct {
		name        string
		setWorkers  int32
		index       int32
		ensureErr   error
		wantErr     error
		wantEnsured bool
		wantPods    int
	}{
		{name: "a set narrower than the plan's entry", setWorkers: 1, wantEnsured: true, wantPods: 2},
		{name: "a set wider than the plan's entry", setWorkers: 5, wantEnsured: true, wantPods: 6},
		{name: "a single pod needs no group", setWorkers: 0, wantPods: 1},
		{name: "a failed group write stops creation", setWorkers: 1, ensureErr: writeErr, wantEnsured: true, wantErr: writeErr},
		{name: "the set the plan sizes", setWorkers: 3, wantPods: 4},
		{name: "an index the plan has no entry for", setWorkers: 1, index: 7, wantPods: 2},
		{name: "a name this owner cannot write", setWorkers: 1, ensureErr: fmt.Errorf("%w: terminating", workload.ErrGangNameUnusable), wantEnsured: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			legacyResetExpectations(t)
			isvc := legacyMinimalISVC("example-model", "namespace-a", 1)
			c := legacyNewFakeClient(t, isvc)
			input := legacyTestInput(isvc, c, workload.ComponentEngine)
			plan := gangOfFourPlan(workload.UpdateStrategyRecreatePod)
			plan.InstanceTopologyKeys = map[int32]string{tc.index: plannedKey}
			set := plan.Instances[0]
			set.Index = tc.index
			set.Runners = append([]workload.RunnerPlan(nil), set.Runners...)
			set.Runners[1].Size = tc.setWorkers
			var ensured []int32
			deps := legacyTestDeps(c)
			deps.EnsureGangPodGroup = func(_ context.Context, _ workload.ReconcileInput, _ workload.ComponentPlan, inst workload.InstancePlan) (string, error) {
				ensured = append(ensured, inst.TotalPods())
				if n := len(createGatePods(t, c, isvc.Namespace)); n != 0 {
					t.Errorf("the group was ensured after %d member(s) were created", n)
				}
				return groupKey, tc.ensureErr
			}
			rev := query.RevisionFromName("example-model-engine-v1")
			created, err := createMissingPods(context.Background(), deps, input, plan, set, set.Index,
				expectedPodNamesForInstance(input, plan, set), nil, desiredTemplate(input, plan, rev))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("createMissingPods error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantEnsured && (len(ensured) != 1 || ensured[0] != set.TotalPods()) {
				t.Errorf("the group was ensured for sets of %v pods, want once for %d", ensured, set.TotalPods())
			}
			if !tc.wantEnsured && len(ensured) != 0 {
				t.Errorf("the group was ensured for sets of %v pods, want no ensure", ensured)
			}
			pods := createGatePods(t, c, isvc.Namespace)
			if created != tc.wantPods || len(pods) != tc.wantPods {
				t.Errorf("created=%d, %d pod(s) stored, want %d", created, len(pods), tc.wantPods)
			}
			if got := plan.TopologyKeyForInstance(tc.index); got != plannedKey {
				t.Errorf("creating the set changed the shared plan's topology key to %q", got)
			}
			wantKey := plannedKey
			if tc.wantEnsured {
				wantKey = groupKey
			}
			checkWorkerTopologyKey(t, pods, wantKey)
		})
	}
}

func checkWorkerTopologyKey(t *testing.T, pods []corev1.Pod, want string) {
	t.Helper()
	for i := range pods {
		if pods[i].Labels[query.LabelRunner] != workload.RunnerWorker {
			continue
		}
		terms := requiredPodAffinity(&pods[i])
		if len(terms) != 1 || terms[0].TopologyKey != want {
			t.Errorf("worker %s has affinity %v, want topology key %q", pods[i].Name, terms, want)
		}
	}
}

func TestCreateMissingPods_RequiresANamedRevision(t *testing.T) {
	for _, rev := range []query.RevisionID{{}, query.RevisionFromHash("v1"), query.RevisionFromName("example-engine-")} {
		t.Run(rev.String(), func(t *testing.T) {
			legacyResetExpectations(t)
			isvc := legacyMinimalISVC("example-model", "namespace-a", 1)
			c := legacyNewFakeClient(t, isvc)
			input := legacyTestInput(isvc, c, workload.ComponentEngine)
			plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)
			inst := plan.Instances[0]
			targets := expectedPodNamesForInstance(input, plan, inst)
			created, err := createMissingPods(context.Background(), workload.Deps{Client: c}, input, plan, inst, inst.Index, targets, nil, desiredTemplate(input, plan, rev))
			if created != 0 || !errors.Is(err, query.ErrRevisionUnknown) {
				t.Fatalf("created=%d error=%v, want no pods and an unknown revision error", created, err)
			}
			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
				t.Fatal(err)
			}
			if len(pods.Items) != 0 {
				t.Fatalf("unknown revision created %d pods", len(pods.Items))
			}
		})
	}
}

func TestCreateMissingPods_RejectsARevisionLabelChangedByTheRenderHook(t *testing.T) {
	for _, hash := range []string{"", "v2"} {
		t.Run(hash, func(t *testing.T) {
			legacyResetExpectations(t)
			isvc := legacyMinimalISVC("example-model", "namespace-a", 1)
			c := legacyNewFakeClient(t, isvc)
			input := legacyTestInput(isvc, c, workload.ComponentEngine)
			plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)
			inst := plan.Instances[0]
			deps := workload.Deps{Client: c, RenderHook: func(pod *corev1.Pod, _ string, _ int32, _ string) {
				pod.Labels[query.LabelRevisionHash] = hash
			}}
			rev := query.RevisionFromName("example-model-engine-v1")
			created, err := createMissingPods(context.Background(), deps, input, plan, inst, inst.Index, expectedPodNamesForInstance(input, plan, inst), nil, desiredTemplate(input, plan, rev))
			if created != 0 || err == nil || !strings.Contains(err.Error(), "revision label") {
				t.Fatalf("created=%d error=%v, want the changed label rejected", created, err)
			}
		})
	}
}

func TestCreate_PromotionRequiresTheActivePodsKnownRevision(t *testing.T) {
	const oldRevision = "example-model-engine-v1"
	const newRevision = "example-model-engine-v2"
	cases := []struct {
		name      string
		row       v1beta1.OMENativeInstanceStatus
		hash      string
		wantError bool
		wantReady bool
		wantRev   string
	}{
		{name: "first create keeps its version after the target moves", hash: "v1", wantReady: true, wantRev: oldRevision,
			row: v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
				Operation: &v1beta1.InstanceOperation{ID: "create-0", Type: v1beta1.InstanceOperationCreate, TargetRevision: oldRevision}}},
		{name: "unlabeled pods do not complete a create", wantError: true,
			row: v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
				Operation: &v1beta1.InstanceOperation{ID: "create-0", Type: v1beta1.InstanceOperationCreate, TargetRevision: oldRevision}}},
		{name: "mismatched pods do not complete a create", hash: "v3", wantError: true, wantRev: oldRevision,
			row: v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating, RunningRevision: oldRevision,
				Operation: &v1beta1.InstanceOperation{ID: "create-0", Type: v1beta1.InstanceOperationCreate, TargetRevision: oldRevision}}},
		{name: "legacy Ready pods stay in service", wantReady: true,
			row: v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			legacyResetExpectations(t)
			isvc := legacyMinimalISVC("example-model", "namespace-a", 1)
			pod := legacyPodForInstance(isvc, 0, true, true)
			pod.Status.Phase = corev1.PodRunning
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute))})
			if tc.hash != "" {
				pod.Labels[query.LabelRevisionHash] = tc.hash
			} else {
				delete(pod.Labels, query.LabelRevisionHash)
			}
			ir := legacyInstanceIR(isvc, workload.ComponentEngine, tc.row)
			c := legacyNewFakeClient(t, isvc, ir, pod)
			input := legacyTestInput(isvc, c, workload.ComponentEngine)
			plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)
			target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: newRevision, Namespace: isvc.Namespace}}
			_, err := Create(context.Background(), workload.Deps{Client: c}, input, plan, target)
			if errors.Is(err, query.ErrRevisionUnknown) != tc.wantError || (!tc.wantError && err != nil) {
				t.Fatalf("Create error = %v, want unknown revision=%t", err, tc.wantError)
			}
			rows := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)
			if len(rows) != 1 {
				t.Fatalf("rows = %+v, want one row", rows)
			}
			if (rows[0].Phase == v1beta1.OMENativeInstanceReady) != tc.wantReady || rows[0].RunningRevision != tc.wantRev {
				t.Fatalf("row = %+v, want Ready=%t revision=%q", rows[0], tc.wantReady, tc.wantRev)
			}
			if tc.wantError && !reflect.DeepEqual(rows[0], tc.row) {
				t.Fatalf("unverified promotion discarded or changed its attempt: %+v", rows[0])
			}
			freshPod := &corev1.Pod{}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), freshPod); err != nil {
				t.Fatalf("serving pod was removed: %v", err)
			}
			if freshPod.Labels[query.LabelRevisionHash] != tc.hash {
				t.Fatal("promotion invented or changed a revision label")
			}
		})
	}
}

func TestPodSetRevision_RequiresEveryGangMemberToMatch(t *testing.T) {
	const running = "example-model-engine-v1"
	row := &workload.InstanceStatus{Index: 0, RunningRevision: running}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "example-model-engine-v2"}}
	for _, tc := range []struct {
		name   string
		hashes []string
		want   string
	}{
		{name: "leader and worker run the old version", hashes: []string{"v1", "v1"}, want: running},
		{name: "worker has no label", hashes: []string{"v1", ""}},
		{name: "mixed versions", hashes: []string{"v1", "v2"}},
		{name: "no pods"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pods := make([]*corev1.Pod, 0, len(tc.hashes))
			for _, hash := range tc.hashes {
				pods = append(pods, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{query.LabelRevisionHash: hash}}})
			}
			if got := podSetRevision(pods, row, target); got != tc.want {
				t.Fatalf("verified revision = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCreate_RevisionVerificationIgnoresTheInactiveSurgePod(t *testing.T) {
	legacyResetExpectations(t)
	isvc := legacyMinimalISVC("example-model", "namespace-a", 1)
	row := v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
		RunningRevision: "example-model-engine-v1", ActiveOrdinal: 1}
	inactive := legacyPodForInstance(isvc, 0, true, true)
	inactive.Labels[query.LabelRevisionHash] = "v2"
	active := inactive.DeepCopy()
	active.Name = query.PodName(isvc.Name, workload.ComponentEngine, 0, "default", 1)
	active.Labels[query.LabelPodOrdinal] = "1"
	active.Labels[query.LabelRevisionHash] = "v1"
	for _, pod := range []*corev1.Pod{active, inactive} {
		pod.Status.Phase = corev1.PodRunning
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute))})
	}
	c := legacyNewFakeClient(t, isvc, legacyInstanceIR(isvc, workload.ComponentEngine, row), active, inactive)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "example-model-engine-v2", Namespace: isvc.Namespace}}
	if _, err := Create(context.Background(), workload.Deps{Client: c}, input, plan, target); err != nil {
		t.Fatalf("Create: %v", err)
	}
	rows := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)
	if len(rows) != 1 || rows[0].Phase != v1beta1.OMENativeInstanceReady || rows[0].RunningRevision != row.RunningRevision || rows[0].ActiveOrdinal != row.ActiveOrdinal {
		t.Fatalf("active version was not promoted: %+v", rows)
	}
}

// TestSurgeFreeIndex_AFailedRowJoinsTheFreshScopeOnTheTargetOrUnderTheHold:
// the fresh scope is for rows no Update of this pass could have moved. A
// Failed row with no operation belongs to it when it runs the roll target,
// or when the roll's partition holds it, so its own set can be proved again
// on the revision it records. A Failed row the roll may take is the roll's,
// one that keeps a target toward the roll is a failed surge source the roll
// holds on, and one that keeps an operation is its owner's.
func TestSurgeFreeIndex_AFailedRowJoinsTheFreshScopeOnTheTargetOrUnderTheHold(t *testing.T) {
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "svc-engine-target"}}
	failed := func(rev, kept string, op *workload.InstanceOperation) workload.InstanceStatus {
		return workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseFailed, RunningRevision: rev, TargetRevision: kept, Operation: op}
	}
	cases := []struct {
		name string
		row  workload.InstanceStatus
		held bool
		want bool
		pods []*corev1.Pod
	}{
		{name: "on the target it is the fresh scope's", row: failed(target.Name, "", nil), want: true},
		{name: "a failed first attempt with a live pod stays with the roll", row: failed("", "", nil), pods: []*corev1.Pod{{Status: corev1.PodStatus{Phase: corev1.PodRunning}}}},
		{name: "a failed first attempt with an active update stays with the roll", row: failed("", "", &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepDrain})},
		{name: "off the target and free it is the roll's", row: failed("svc-engine-prior", "", nil), want: false},
		{name: "off the target and held it is proved again on its revision", row: failed("svc-engine-prior", "", nil), held: true, want: true},
		{name: "held but keeping a target toward the roll it is the roll's", row: failed("svc-engine-prior", target.Name, nil), held: true, want: false},
		{name: "with a kept operation it is its owner's", row: failed("svc-engine-prior", "", &workload.InstanceOperation{Type: workload.InstanceOperationRestart}), held: true, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := workload.ReconcileInput{ObservedState: workload.WorkloadObservedState{InstanceStatuses: []workload.InstanceStatus{tc.row}}}
			if got := surgeFreeIndex(input, 0, tc.pods, target, tc.held); got != tc.want {
				t.Fatalf("surgeFreeIndex = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestStoppedUpdateRebuildsOnTheVersionTheInstanceKeeps(t *testing.T) {
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "svc-engine-target"}}
	update := func(step string) *workload.InstanceOperation {
		return &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: step, TargetRevision: "svc-engine-left",
			Waiting: string(workload.RolloutHoldGateRetryBlock)}
	}
	row := func(rev string, op *workload.InstanceOperation) workload.InstanceStatus {
		return workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseFailed, RunningRevision: rev, TargetRevision: "svc-engine-left", Operation: op}
	}
	live := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "live"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	exited := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "exited"}, Status: corev1.PodStatus{Phase: corev1.PodFailed}}
	cases := []struct {
		name   string
		row    workload.InstanceStatus
		pods   []*corev1.Pod
		target *appsv1.ControllerRevision
		held   bool
		want   bool
	}{
		{name: "on the target with its set gone it is rebuilt", row: row(target.Name, update(workload.UpdateStepParked)), target: target, want: true},
		{name: "on the target with only exited pods left it is rebuilt", row: row(target.Name, update(workload.UpdateStepParked)), pods: []*corev1.Pod{exited}, target: target, want: true},
		{name: "a live pod of the set keeps it the roll's", row: row(target.Name, update(workload.UpdateStepParked)), pods: []*corev1.Pod{live}, target: target, want: false},
		{name: "off the target it is the roll's to re-open", row: row("svc-engine-prior", update(workload.UpdateStepParked)), target: target, want: false},
		{name: "partition keeps the instance on its old version", row: row("svc-engine-prior", update(workload.UpdateStepParked)), target: target, held: true, want: true},
		{name: "held instance has no old version to rebuild", row: workload.InstanceStatus{
			Phase: workload.InstancePhaseUpdating, Operation: update(workload.UpdateStepParked),
		}, target: target, held: true},
		{name: "held instance still has a live pod", row: row("svc-engine-prior", update(workload.UpdateStepParked)), target: target, held: true, pods: []*corev1.Pod{live}},
		{name: "an Update in flight is its owner's", row: row(target.Name, update(workload.UpdateStepDrain)), target: target, want: false},
		{name: "with no target nothing is admitted", row: row(target.Name, update(workload.UpdateStepParked)), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := workload.ReconcileInput{ObservedState: workload.WorkloadObservedState{InstanceStatuses: []workload.InstanceStatus{tc.row}}}
			if got := stoppedUpdateNeedsPods(input, 0, tc.pods, tc.target, tc.held); got != tc.want {
				t.Fatalf("stoppedUpdateNeedsPods = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestCreateRevision_ALostPromotedInstanceKeepsItsRevisionWhileThePlanGateHolds:
// a promoted Instance that lost every pod is rebuilt at the roll target
// only when the plan gate admits a start on it. While no run records the
// plan, or the plan does not resolve, the refill renders the revision the
// Instance ran, as a repair does, and the roll takes it once a start is
// admitted.
func TestCreateRevision_ALostPromotedInstanceKeepsItsRevisionWhileThePlanGateHolds(t *testing.T) {
	const running = "svc-engine-v1"
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "svc-engine-v2"}}
	admits := func() (bool, workload.RolloutHoldGate, string) { return true, "", "" }
	holds := func() (bool, workload.RolloutHoldGate, string) {
		return false, workload.RolloutHoldGate(v1beta1.RolloutHoldGatePlan), "the plan gate admits no start: no run records the plan"
	}
	cases := []struct {
		name string
		gate func() (bool, workload.RolloutHoldGate, string)
		want string
	}{
		{name: "no plan gate wired", want: target.Name},
		{name: "the plan gate admits", gate: admits, want: target.Name},
		{name: "the plan gate holds", gate: holds, want: running},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := workload.ReconcileInput{PlanGate: tc.gate}
			input.ObservedState.InstanceStatuses = []workload.InstanceStatus{{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: running}}
			if got := createRevision(input, 0, nil, target, false); got != tc.want {
				t.Fatalf("createRevision = %q, want %q", got, tc.want)
			}
		})
	}
}
