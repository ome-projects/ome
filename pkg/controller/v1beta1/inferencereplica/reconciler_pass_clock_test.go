package inferencereplica

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

var passClockStart = time.Date(2026, time.January, 2, 12, 0, 0, 0, time.UTC).Add(500 * time.Millisecond)

// One pod spends the last retry while another needs a repair. A second
// passes between those writes. The next pass must respect the hold.
func TestReconcile_SamePassHoldAndOpenAcrossASecondBoundary_StopsTheRepair(t *testing.T) {
	testSamePassRepair(t, nil, false)
}

func TestReconcile_StopsTheRepairOfTheVersionOnTheFailedPod(t *testing.T) {
	t.Run("status has no version", func(t *testing.T) {
		testSamePassRepair(t, ptr.To(""), false)
	})
	t.Run("a paused rollout still reports the older version", func(t *testing.T) {
		testSamePassRepair(t, ptr.To("example-older"), true)
	})
}

func testSamePassRepair(t *testing.T, recordedVersion *string, paused bool) {
	t.Helper()
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{
		RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance),
	}
	r, c := newReconciler(t, ir)
	r.Recorder = record.NewFakeRecorder(64)
	withLifecycleConfig(r, `{"instanceReadyTimeout":"30m","updateRetry":{"maxAttempts":3,"initialDelay":"1h","maxDelay":"2h","multiplier":2}}`)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}}

	rev := settleRevisionWithTwoPods(t, r, c, req, ir)
	if paused {
		stored := storedIR(t, c, ir)
		stored.Spec.Paused = true
		if err := c.Update(t.Context(), stored); err != nil {
			t.Fatal(err)
		}
	}
	readySince := metav1.NewTime(passClockStart.Add(-time.Hour))
	stagePassClockPods(t, c, ir, rev, readySince)
	seedPassClockRevisions(t, c, ir, rev, ptr.Deref(recordedVersion, rev), readySince)

	clk := clocktesting.NewFakeClock(passClockStart)
	r.Clock = clk
	r.Client = stepAfterRetryHold(t, c, rev, clk)
	r.Expectations = workloadtypes.NewExpectations()
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("pass 1 Reconcile: %v", err)
	}
	afterFirst := storedIR(t, c, ir)
	block := retryBlockFor(t, afterFirst, rev)
	firstRows := rowsByIndex(t, afterFirst)
	if block.State != v1beta1.RetryBlockHeld || block.AttemptsStarted != 3 {
		t.Fatalf("the first pass left the record %q at %d attempts, want Held at 3", block.State, block.AttemptsStarted)
	}
	if firstRows[0].Phase != v1beta1.OMENativeInstanceFailed {
		t.Fatalf("Instance 0 reads %q, want Failed under the held record", firstRows[0].Phase)
	}
	if firstRows[1].Phase != v1beta1.OMENativeInstanceRestarting || firstRows[1].Operation == nil {
		t.Fatalf("Instance 1 reads %+v, want an open repair", firstRows[1])
	}
	if got := firstRows[1].RunningRevision; got != rev {
		t.Fatalf("repair selected %q, want the version on the failed pod %q", got, rev)
	}
	if got := len(podsOfInstance(t, c, 1)); got != 0 {
		t.Fatalf("the first pass left %d Instance 1 pod(s), want the Failed pod deleted and nothing created", got)
	}
	opened := firstRows[1].Operation.StartedAt.Time
	if held := block.LastFailureAt.Time; !held.Equal(opened) {
		t.Errorf("one pass wrote two clock readings: the hold at %v, the repair opening at %v", held, opened)
	}
	if elapsed := clk.Since(passClockStart); elapsed != time.Second {
		t.Fatalf("the clock advanced by %v between the hold and the repair, want one second", elapsed)
	}

	// The API server keeps whole seconds only: what the next pass reads is
	// the truncated pair, as on a cluster.
	truncatePassClockTimes(t, c, afterFirst)

	r.Expectations = workloadtypes.NewExpectations()
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("pass 2 Reconcile: %v", err)
	}
	secondRows := rowsByIndex(t, storedIR(t, c, ir))
	if row := secondRows[1]; row.Phase != v1beta1.OMENativeInstanceFailed || row.Operation != nil {
		t.Errorf("Instance 1 reads phase %q operation %+v, want Failed with no operation: the repair stops before its first create", row.Phase, row.Operation)
	}
	if got := len(podsOfInstance(t, c, 1)); got != 0 {
		t.Errorf("the second pass built %d Instance 1 pod(s) on the held revision %s, want none", got, rev)
	}
}

func TestReconcile_RepairKeepsTheCurrentVersionFromLiveStatus(t *testing.T) {
	t.Run("cache has an older instance version", func(t *testing.T) {
		testRepairFromLiveStatus(t, false, false)
	})
	t.Run("cache has no current component version", func(t *testing.T) {
		testRepairFromLiveStatus(t, true, false)
	})
	t.Run("cache has no current component version after an earlier stop", func(t *testing.T) {
		testRepairFromLiveStatus(t, true, true)
	})
}

func testRepairFromLiveStatus(t *testing.T, componentVersionMissing, stoppedEarlier bool) {
	t.Helper()
	ir := baselineIR("example-engine", "prod", 2)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance)}
	targetImage := ir.Spec.Runners[0].Template.Spec.Containers[0].Image
	const currentImage = "registry.example.com/runtime:v1"
	ir.Spec.Runners[0].Template.Spec.Containers[0].Image = currentImage
	r, c := newReconciler(t, ir)
	withLifecycleConfig(r, `{"instanceReadyTimeout":"30m","updateRetry":{"maxAttempts":3,"initialDelay":"1h","maxDelay":"2h","multiplier":2}}`)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	current := settleRevisionWithTwoPods(t, r, c, req, ir)

	edit := storedIR(t, c, ir)
	edit.Spec.Runners[0].Template.Spec.Containers[0].Image = targetImage
	edit.Spec.Paused = true
	edit.Generation++
	if err := c.Update(t.Context(), edit); err != nil {
		t.Fatal(err)
	}
	target := reconcileIR(t, r, c, req.NamespacedName, "record the target version").Status.UpdateRevision
	if target == "" || target == current {
		t.Fatalf("expected two versions, got %q and %q", current, target)
	}
	ready := metav1.NewTime(passClockStart.Add(-time.Hour))
	stagePassClockPods(t, c, ir, target, ready)
	seedPassClockRevisions(t, c, ir, target, current, ready)
	stored := storedIR(t, c, ir)
	stored.Status.CurrentRevision = current
	if stoppedEarlier {
		held := metav1.NewTime(passClockStart.Add(-time.Second))
		b := &stored.Status.RetryBlocks[0]
		b.State, b.LastFailureAt, b.AttemptsStarted, b.NextRetryAt = v1beta1.RetryBlockHeld, &held, 3, nil
	}
	if err := c.Status().Update(t.Context(), stored); err != nil {
		t.Fatal(err)
	}

	clk := clocktesting.NewFakeClock(passClockStart)
	r.Clock = clk
	cache := c
	if !stoppedEarlier {
		cache = stepAfterRetryHold(t, c, target, clk)
	}
	r.Client = withOlderVersionOnce(t, cache, componentVersionMissing)
	r.Expectations = workloadtypes.NewExpectations()
	first := reconcileIR(t, r, c, req.NamespacedName, "open the repair")
	if b := retryBlockFor(t, first, target); b.State != v1beta1.RetryBlockHeld || b.AttemptsStarted != 3 {
		t.Fatalf("expected the third failure to stop retries on the target, got %+v", b)
	}
	if row := rowsByIndex(t, first)[1]; row.Operation == nil || row.RunningRevision != current {
		t.Errorf("the open repair should keep current version %q, got %+v", current, row)
	}
	r.Client = c
	r.Expectations = workloadtypes.NewExpectations()
	reconcileIR(t, r, c, req.NamespacedName, "rebuild on the current version")
	pods := podsOfInstance(t, c, 1)
	if len(pods) != 1 {
		t.Fatalf("built %d replacement pods, want one", len(pods))
	}
	if got := pods[0].Labels[query.LabelRevisionHash]; got != query.RevisionFromName(current).Hash() || pods[0].Spec.Containers[0].Image != currentImage {
		t.Errorf("replacement has version %q and image %q, want %q and %q", got, pods[0].Spec.Containers[0].Image, current, currentImage)
	}
}

func withOlderVersionOnce(t *testing.T, c client.Client, componentVersionMissing bool) client.Client {
	t.Helper()
	sent := false
	t.Cleanup(func() {
		if !sent {
			t.Error("expected the pass to read the older version from the cache")
		}
	})
	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, store client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := store.Get(ctx, key, obj, opts...)
			replica, ok := obj.(*v1beta1.InferenceReplica)
			if err != nil || !ok || sent {
				return err
			}
			row := statusByIndex(replica.Status.InstanceStatuses, 1)
			if row == nil {
				t.Fatal("expected a stored version for instance 1")
			}
			if componentVersionMissing {
				replica.Status.CurrentRevision = ""
			} else {
				row.RunningRevision = "example-older"
			}
			sent = true
			return nil
		},
	})
}

// Advance the clock after the store accepts the hold and before the repair opens.
func stepAfterRetryHold(t *testing.T, c client.Client, rev string, clk *clocktesting.FakeClock) client.Client {
	t.Helper()
	advanced := false
	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, store client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			err := store.SubResource(sub).Update(ctx, obj, opts...)
			ir, ok := obj.(*v1beta1.InferenceReplica)
			if err != nil || advanced || sub != "status" || !ok {
				return err
			}
			if retryBlockFor(t, ir, rev).State == v1beta1.RetryBlockHeld {
				if row := statusByIndex(ir.Status.InstanceStatuses, 1); row == nil || row.Operation != nil {
					t.Fatalf("the repair must still be waiting to open when the hold is written, got %+v", row)
				}
				clk.Step(time.Second)
				advanced = true
			}
			return nil
		},
	})
}

// settleRevisionWithTwoPods runs passes until the replica owns its revision
// and one pod per Instance, and returns the revision both run.
func settleRevisionWithTwoPods(t *testing.T, r *Reconciler, c client.Client, req ctrl.Request, ir *v1beta1.InferenceReplica) string {
	t.Helper()
	for i := 0; i < 8; i++ {
		if _, err := r.Reconcile(context.Background(), req); err != nil {
			t.Fatalf("settle Reconcile: %v", err)
		}
		fresh := storedIR(t, c, ir)
		if fresh.Status.UpdateRevision != "" && len(allPods(t, c)) == 2 {
			return fresh.Status.UpdateRevision
		}
	}
	t.Fatalf("no revision with two pods after settling: %+v", storedIR(t, c, ir).Status)
	return ""
}

// stagePassClockPods replaces the settled pods: Instance 0's runner waits
// in a crash loop after Ready, Instance 1's pod sits Failed.
func stagePassClockPods(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, rev string, readySince metav1.Time) {
	t.Helper()
	ctx := context.Background()
	for _, idx := range []int32{0, 1} {
		for _, p := range podsOfInstance(t, c, idx) {
			if err := c.Delete(ctx, &p); err != nil {
				t.Fatalf("delete settled pod %s: %v", p.Name, err)
			}
		}
	}
	hash := query.RevisionFromName(rev).Hash()
	crashAt := readySince.Add(20 * time.Minute)
	down := podForIR(ir, 0, string(v1beta1.RunnerNameDefault), 0, false, false)
	down.Labels[query.LabelRevisionHash] = hash
	down.CreationTimestamp = metav1.NewTime(readySince.Add(-5 * time.Minute))
	down.Status.Phase = corev1.PodRunning
	down.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: false, RestartCount: 1,
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error",
			StartedAt:  metav1.NewTime(crashAt.Add(-10 * time.Second)),
			FinishedAt: metav1.NewTime(crashAt),
		}},
	}}
	down.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(crashAt)},
		{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(crashAt)},
	}
	deathAt := readySince.Add(25 * time.Minute)
	failed := podForIR(ir, 1, string(v1beta1.RunnerNameDefault), 0, false, false)
	failed.Labels[query.LabelRevisionHash] = hash
	failed.CreationTimestamp = metav1.NewTime(readySince.Add(-5 * time.Minute))
	failed.Status.Phase = corev1.PodFailed
	failed.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: false,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error",
			StartedAt:  metav1.NewTime(deathAt.Add(-10 * time.Second)),
			FinishedAt: metav1.NewTime(deathAt),
		}},
	}}
	failed.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(deathAt)},
		{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(deathAt)},
	}
	for _, p := range []*corev1.Pod{down, failed} {
		if err := c.Create(ctx, p); err != nil {
			t.Fatalf("create staged pod %s: %v", p.Name, err)
		}
	}
}

// seedPassClockRows writes both Instances Ready on the revision, before the
// staged faults, and the revision's retry record two attempts in with its
// next attempt running, so the staged crash counts the third and holds.
func seedPassClockRows(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, rev string, readySince metav1.Time) {
	t.Helper()
	seedPassClockRevisions(t, c, ir, rev, rev, readySince)
}

func seedPassClockRevisions(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, rev, secondRevision string, readySince metav1.Time) {
	t.Helper()
	fresh := storedIR(t, c, ir)
	since := readySince
	fresh.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rev, PodCount: 1, ReadySince: &since},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: secondRevision, PodCount: 1, ReadySince: &since},
	}
	first := metav1.NewTime(readySince.Add(-2 * time.Hour))
	last := metav1.NewTime(readySince.Add(-90 * time.Minute))
	due := metav1.NewTime(readySince.Add(-time.Hour))
	fresh.Status.RetryBlocks = []v1beta1.RetryBlock{{
		TargetRevision: rev, State: v1beta1.RetryBlockRetryInProgress, AttemptsStarted: 2,
		FirstFailureAt: &first, LastFailureAt: &last, NextRetryAt: &due, Reason: "Error",
	}}
	if err := c.Status().Update(context.Background(), fresh); err != nil {
		t.Fatalf("seed the rows: %v", err)
	}
}

// truncatePassClockTimes drops the sub-second part of the two times the
// stop compares, as the API server's round trip does.
func truncatePassClockTimes(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) {
	t.Helper()
	at := func(tm metav1.Time) metav1.Time { return metav1.NewTime(tm.Truncate(time.Second)) }
	for i := range ir.Status.InstanceStatuses {
		if op := ir.Status.InstanceStatuses[i].Operation; op != nil {
			op.StartedAt = at(op.StartedAt)
		}
	}
	for i := range ir.Status.RetryBlocks {
		if ts := ir.Status.RetryBlocks[i].FirstFailureAt; ts != nil {
			truncated := at(*ts)
			ir.Status.RetryBlocks[i].FirstFailureAt = &truncated
		}
		if ts := ir.Status.RetryBlocks[i].LastFailureAt; ts != nil {
			truncated := at(*ts)
			ir.Status.RetryBlocks[i].LastFailureAt = &truncated
		}
	}
	if err := c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("truncate the times: %v", err)
	}
}

// storedIR reads the replica back off the fake client.
func storedIR(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) *v1beta1.InferenceReplica {
	t.Helper()
	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	return fresh
}

// rowsByIndex indexes the stored Instance rows by their index.
func rowsByIndex(t *testing.T, ir *v1beta1.InferenceReplica) map[int32]v1beta1.OMENativeInstanceStatus {
	t.Helper()
	rows := map[int32]v1beta1.OMENativeInstanceStatus{}
	for _, s := range ir.Status.InstanceStatuses {
		rows[s.Index] = s
	}
	if len(rows) != 2 {
		t.Fatalf("instance statuses: %+v, want one row per Instance", ir.Status.InstanceStatuses)
	}
	return rows
}

// retryBlockFor returns the stored retry record of the revision.
func retryBlockFor(t *testing.T, ir *v1beta1.InferenceReplica, rev string) v1beta1.RetryBlock {
	t.Helper()
	for _, b := range ir.Status.RetryBlocks {
		if b.TargetRevision == rev {
			return b
		}
	}
	t.Fatalf("no retry record for %s in %+v", rev, ir.Status.RetryBlocks)
	return v1beta1.RetryBlock{}
}

// allPods lists every pod of the test namespace.
func allPods(t *testing.T, c client.Client) []corev1.Pod {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	return pods.Items
}

// podsOfInstance lists the pods the Instance index label names.
func podsOfInstance(t *testing.T, c client.Client, idx int32) []corev1.Pod {
	t.Helper()
	var out []corev1.Pod
	for _, p := range allPods(t, c) {
		if p.Labels[query.LabelInstanceIdx] == intToLabel(int64(idx)) {
			out = append(out, p)
		}
	}
	return out
}
