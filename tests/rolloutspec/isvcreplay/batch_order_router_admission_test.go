package isvcreplay_test

import (
	"context"
	"maps"
	"slices"
	"testing"

	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestBatchOrderCountsPublishedRouterStart(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode"
	co := v1beta1.RouterComponent
	w := newBatchOrderWatch(scenarioNamed(t, walk).scenario)
	w.gate = nil
	var seen []int
	var accepted *v1beta1.InferenceReplica
	observeWalk(t, walk, func(view replay.TickView) {
		if view.Tick == 4 {
			allowed, gate, reason, asked := batchOrderAskTheGate(view, w.kase, co, 0)
			if !asked || allowed || gate != v1beta1.RolloutHoldGateRatio {
				t.Fatalf("after the first router starts, OME must hold the second: %s", reason)
			}
		}
		started := view.Tick == 5 || view.Tick == 6
		if started {
			seen = append(seen, view.Tick)
			if accepted == nil {
				accepted = routerWithAcceptedRecreate(t, view, 1)
			}
			view.Replicas = maps.Clone(view.Replicas)
			view.Replicas[co] = accepted
			if !batchOrderPods(view.Pods[co], batchOrderHash(accepted.Status.UpdateRevision))[1].servesOld() {
				t.Fatal("the second router must still serve version 1 when its update appears")
			}
		}
		found := w.observe(view)
		if started && !slices.ContainsFunc(found, func(f batchOrderFinding) bool {
			return f.class == "next-batch-early[router,decoder]"
		}) {
			t.Errorf("tick %d records the second router start with 0 of 1 decoders serving version 2, got %v", view.Tick, found)
		}
	})
	if len(seen) != 2 {
		t.Fatalf("the walk needs two observations of the accepted start, got ticks %v", seen)
	}
}

// The replica accepts the recreate while the old pod still serves.
func routerWithAcceptedRecreate(t *testing.T, view replay.TickView, index int32) *v1beta1.InferenceReplica {
	t.Helper()
	copy := batchOrderCopyView(view)
	router := copy.Replicas[v1beta1.RouterComponent]
	row := memberRow(copy, memberInstance{component: v1beta1.RouterComponent, index: index})
	if row == nil {
		t.Fatalf("router Instance %d has no row before admission", index)
	}
	current := v1beta1convert.InstanceStatusToWorkload(*row)
	input := workloadtypes.ReconcileInput{
		Clock: clocktesting.NewFakeClock(view.Now),
		MutateInstance: func(_ context.Context, _ int32, write func(*workloadtypes.InstanceStatus) bool) error {
			write(&current)
			return nil
		},
	}
	_, err := status.StampRecreating(t.Context(), input, index, router.Status.UpdateRevision, "new revision", workloadtypes.UpdateStrategyRecreatePod, 0, false)
	if err != nil || current.Operation == nil {
		t.Fatalf("the router must accept the update before the pod changes: %v", err)
	}
	*row = v1beta1convert.InstanceStatusFromWorkload(current)
	return router
}

func TestRouterBatchCountsOnlyTheAcceptedUpdate(t *testing.T) {
	const revision = "service-router-rev-v2"
	for _, tc := range []struct {
		name, target, step string
		op                 v1beta1.InstanceOperationType
		phase              v1beta1.OMENativeInstancePhase
		retry              bool
		want               bool
	}{
		{name: "full revision", target: revision, op: v1beta1.InstanceOperationUpdate, want: true},
		{name: "revision hash", target: "v2", op: v1beta1.InstanceOperationUpdate, want: true},
		{name: "other revision", target: "v3", op: v1beta1.InstanceOperationUpdate},
		{name: "creation", target: revision, op: v1beta1.InstanceOperationCreate},
		{name: "replacement slot", target: revision, op: v1beta1.InstanceOperationUpdate, step: workloadtypes.UpdateStepGangSurgeTarget},
		{name: "failed attempt", target: revision, op: v1beta1.InstanceOperationUpdate, phase: v1beta1.OMENativeInstanceFailed},
		{name: "failed with a retry", target: revision, op: v1beta1.InstanceOperationUpdate, phase: v1beta1.OMENativeInstanceFailed, retry: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := v1beta1.OMENativeInstanceStatus{RunningRevision: "v1", Phase: tc.phase, Operation: &v1beta1.InstanceOperation{
				Type: tc.op, TargetRevision: tc.target, Step: tc.step,
			}}
			var retries []v1beta1.RetryBlock
			if tc.retry {
				retries = []v1beta1.RetryBlock{{TargetRevision: revision}}
			}
			_, started := batchRowAttempt(row, revision, "v2", retries)
			if started != tc.want {
				t.Errorf("router row counts as a start: got %t, want %t", started, tc.want)
			}
		})
	}
}
