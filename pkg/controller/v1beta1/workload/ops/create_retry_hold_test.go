package ops

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestGangSurgeCreatesCheckTheRevisionJustPutOnHold(t *testing.T) {
	refused := errors.New("retry record write refused")
	for _, tc := range []struct {
		name          string
		otherRevision bool
		writeErr      error
		wantPods      bool
	}{
		{name: "the pass holds the replacement"},
		{name: "the pass holds another revision", otherRevision: true, wantPods: true},
		{name: "the hold write fails", writeErr: refused, wantPods: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := blockedGangFixture(t, workload.GangStateNone)
			rev := f.target.Name
			if tc.otherRevision {
				rev += "-other"
			}
			f.input.RetryHolds = make(map[string]int32)
			f.input.UpdateRetryPolicy = nil
			f.input.WarnRetryHeld = nil
			f.input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
				block := workload.RetryBlock{TargetRevision: rev}
				if mutate(&block) != workload.RetryBlockPersist || block.State != workload.RetryBlockHeld {
					t.Fatalf("the failed revision should reach Held, got %+v", block)
				}
				return tc.writeErr
			}
			err := workload.RecordUpdateFailureInRetryBlock(t.Context(), f.input, rev, "image rejected", workload.CauseWorkload)
			if !errors.Is(err, tc.writeErr) {
				t.Fatalf("retry record write returned %v, want %v", err, tc.writeErr)
			}
			instance := f.plan.Instances[0]
			if _, err := gangSurgeUpdate(t.Context(), f.deps, f.input, f.plan, instance, f.target); err != nil {
				t.Fatal(err)
			}
			want := 0
			if tc.wantPods {
				want = int(instance.TotalPods())
			}
			if got := gangPodCount(t, f); got != want {
				t.Fatalf("the rollout created %d pods, want %d", got, want)
			}
		})
	}
}

func TestGangSurgeKeepsTheFailedAttemptWhenTheWorkerCannotStart(t *testing.T) {
	f := gangWaitingForItsWorker(t)
	revision := f.target.Name
	holdGangRevision(t, f, revision)

	runGangWorkerPass(t, f)
	if n := gangPodCount(t, f); n != 1 {
		t.Errorf("got %d pods at the hold, want the leader alone", n)
	}
	source := f.store.statuses[0]
	if source.Phase != workload.InstancePhaseFailed || source.Operation == nil || source.Operation.RetryCount != 0 {
		t.Errorf("no worker started, but the source is %s with operation %+v", source.Phase, source.Operation)
	}
	replacement := f.store.statuses[f.surgeIndex]
	if replacement.Operation == nil || replacement.Operation.PlacementWaitSince == nil {
		t.Error("the replacement lost its placement wait without starting a worker")
	}

	observeGangWorkerRows(f)
	f.input.ObservedState.RetryBlocks = []workload.RetryBlock{f.store.retryBlock[revision]}
	f.input.RetryHolds = nil
	runGangWorkerPass(t, f)
	worker := query.PodName(f.isvcName, f.plan.Component, f.surgeIndex, workload.RunnerWorker, 0)
	if err := f.client.Get(t.Context(), client.ObjectKey{Namespace: f.namespace, Name: worker}, &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Errorf("the worker must stay absent while its version is held, got %v", err)
	}
}

func TestGangSurgeWorkerAfterQuotaOpens(t *testing.T) {
	for _, tc := range []struct {
		name       string
		other      bool
		wantWrites int
	}{
		{name: "the worker's version is held"},
		{name: "another version is held", other: true, wantWrites: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := gangWaitingForItsWorker(t)
			quota := &podCountQuota{name: "pods", used: 1, hard: 1}
			f.deps.Client = quota.enforce(t, f.client)
			runGangWorkerPass(t, f)
			row := f.store.statuses[f.surgeIndex]
			if quota.attempts != 1 || quota.admitted != 0 || !workload.OperationCapacityRefused(row.Operation) {
				t.Fatalf("want one refused worker and its quota record, got %d attempts, %d admitted, %+v", quota.attempts, quota.admitted, row.Operation)
			}
			observeGangWorkerRows(f)
			revision := f.target.Name
			if tc.other {
				revision += "-other"
			}
			holdGangRevision(t, f, revision)
			runGangWorkerPass(t, f)
			observeGangWorkerRows(f)
			f.input.ObservedState.RetryBlocks = []workload.RetryBlock{f.store.retryBlock[revision]}
			f.input.RetryHolds = nil
			quota.hard = 2
			attempts := quota.attempts
			runGangWorkerPass(t, f)
			if quota.attempts-attempts != tc.wantWrites || quota.admitted != tc.wantWrites {
				t.Fatalf("quota opened with %s held: got %d worker writes, %d admitted, want %d", revision, quota.attempts-attempts, quota.admitted, tc.wantWrites)
			}
		})
	}
}

func holdGangRevision(t *testing.T, f *gangRejectionFixture, revision string) {
	t.Helper()
	f.input.RetryHolds = make(map[string]int32)
	f.input.UpdateRetryPolicy = &workload.RetryPolicy{MaxAttempts: 3}
	f.input.MutateRetryBlock = func(ctx context.Context, rev string, change func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		return f.store.apply(ctx, nil, rev, change)
	}
	block := workload.RetryBlock{TargetRevision: revision, State: workload.RetryBlockRetryInProgress, AttemptsStarted: 2}
	f.store.retryBlock = map[string]workload.RetryBlock{revision: block}
	f.input.ObservedState.RetryBlocks = []workload.RetryBlock{block}
	if err := workload.RecordUpdateFailureInRetryBlock(t.Context(), f.input, revision, "image rejected", workload.CauseWorkload); err != nil {
		t.Fatal(err)
	}
	if got := f.store.retryBlock[revision]; got.State != workload.RetryBlockHeld || got.AttemptsStarted != 3 {
		t.Fatalf("want the stored third failure, got %+v", got)
	}
}

func runGangWorkerPass(t *testing.T, f *gangRejectionFixture) {
	t.Helper()
	if _, err := gangSurgeUpdate(t.Context(), f.deps, f.input, f.plan, f.plan.Instances[0], f.target); err != nil {
		t.Fatal(err)
	}
}

func observeGangWorkerRows(f *gangRejectionFixture) {
	f.input.ObservedState.InstanceStatuses = []workload.InstanceStatus{
		cloneTerminalStatus(f.store.statuses[0]), cloneTerminalStatus(f.store.statuses[f.surgeIndex]),
	}
	f.input.ObservedState.IndexRows()
}

func gangWaitingForItsWorker(t *testing.T) *gangRejectionFixture {
	t.Helper()
	f := blockedGangFixture(t, workload.GangStateNone)
	now := metav1.NewTime(f.input.Now())
	source := f.input.ObservedState.Instance(0)
	source.Phase = workload.InstancePhaseFailed
	source.Operation.Step = workload.UpdateStepSurgeDrain
	source.Operation.StartedAt = metav1.NewTime(now.Add(-time.Minute))
	source.Operation.LastProgressAt = source.Operation.StartedAt
	source.LastFailure = replacementLostTermination(f.surgeIndex, 1, 2, now)
	replacement := f.input.ObservedState.Instance(f.surgeIndex)
	replacement.PodCount = 1
	replacement.Operation.PlacementWaitSince = &now
	f.store.statuses[0] = cloneTerminalStatus(*source)
	f.store.statuses[f.surgeIndex] = cloneTerminalStatus(*replacement)
	leader := gangSurgeReadyRecoveryPod(f.isvcName, f.namespace, f.surgeIndex, workload.RunnerLeader, query.RevisionOf(f.target).Hash())
	if err := f.client.Create(t.Context(), leader); err != nil {
		t.Fatal(err)
	}
	return f
}
