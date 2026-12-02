package inferencereplica

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestReconcile_RetryAndRepairKeepTheirConfiguredWindows(t *testing.T) {
	ir := baselineIR("example-engine", "prod", 2)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance)}
	r, c := newReconciler(t, ir)
	withLifecycleConfig(r, `{"instanceReadyTimeout":"5s","updateRetry":{"maxAttempts":4,"initialDelay":"5s","maxDelay":"5s","multiplier":1}}`)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	rev := settleRevisionWithTwoPods(t, r, c, req, ir)
	ready := metav1.NewTime(passClockStart.Add(-time.Hour))
	seedPassClockRows(t, c, ir, rev, ready)
	clk := clocktesting.NewFakeClock(passClockStart.Truncate(time.Second))
	r.Clock = clk
	onFirstClockPodList(r, c, func() {
		clk.Step(10 * time.Second)
		stagePassClockPods(t, c, ir, rev, ready)
	})
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	fresh := storedIR(t, c, ir)
	block := retryBlockFor(t, fresh, rev)
	op := rowsByIndex(t, fresh)[1].Operation
	if block.State != v1beta1.RetryBlockBackoff || block.AttemptsStarted != 3 || block.NextRetryAt == nil || op == nil {
		t.Fatalf("expected a third failure in backoff and an open repair, got %+v and %+v", block, op)
	}
	want := clk.Now().Add(5 * time.Second)
	if got := block.NextRetryAt.Time; !got.Equal(want) {
		t.Errorf("retry due at %v, want %v for five seconds after the fault was observed at %v", got, want, clk.Now())
	}
	if got := op.Deadline.Time; !got.Equal(want) {
		t.Errorf("repair due at %v, want %v for five seconds after the repair opened at %v", got, want, clk.Now())
	}
}

func TestReconcile_RepairAdmittedAfterAnEarlierHold(t *testing.T) {
	ir := baselineIR("example-engine", "prod", 2)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance)}
	r, c := newReconciler(t, ir)
	withLifecycleConfig(r, `{"instanceReadyTimeout":"30m","updateRetry":{"maxAttempts":3,"initialDelay":"1h","maxDelay":"2h","multiplier":2}}`)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	rev := settleRevisionWithTwoPods(t, r, c, req, ir)
	ready := metav1.NewTime(passClockStart.Add(-time.Hour))
	seedPassClockRows(t, c, ir, rev, ready)
	fresh := storedIR(t, c, ir)
	held := metav1.NewTime(passClockStart.Truncate(time.Second))
	b := &fresh.Status.RetryBlocks[0]
	b.State, b.LastFailureAt, b.AttemptsStarted, b.NextRetryAt = v1beta1.RetryBlockHeld, &held, 3, nil
	if err := c.Status().Update(context.Background(), fresh); err != nil {
		t.Fatal(err)
	}
	clk := clocktesting.NewFakeClock(passClockStart)
	r.Clock = clk
	r.Expectations = workloadtypes.NewExpectations()
	onFirstClockPodList(r, c, func() {
		clk.Step(time.Second)
		stagePassClockPods(t, c, ir, rev, ready)
	})
	first := reconcileIR(t, r, c, req.NamespacedName, "open the repair")
	row := rowsByIndex(t, first)[1]
	if row.Operation == nil || row.Phase != v1beta1.OMENativeInstanceRestarting {
		t.Fatalf("want the repair open, got %+v", row)
	}
	if !row.Operation.StartedAt.After(held.Time) {
		t.Errorf("hold at %v, later repair opened at %v", held.Time, row.Operation.StartedAt.Time)
	}
	if got := len(podsOfInstance(t, c, 1)); got != 0 {
		t.Fatalf("first pass left %d pods for instance 1, want the failed pod removed", got)
	}
	r.Expectations = workloadtypes.NewExpectations()
	second := reconcileIR(t, r, c, req.NamespacedName, "rebuild the failed pod")
	if got := len(podsOfInstance(t, c, 1)); got != 1 {
		t.Errorf("second pass built %d pods, want 1 for the admitted repair, got %+v", got, rowsByIndex(t, second)[1])
	}
}

func onFirstClockPodList(r *Reconciler, c client.Client, observe func()) {
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, store client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, pods := list.(*corev1.PodList); pods && observe != nil {
				observe()
				observe = nil
			}
			return store.List(ctx, list, opts...)
		},
	})
}
