package workload

import (
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Choosing the next pass after scale-down or repair.

func TestScaleDownPollResult(t *testing.T) {
	t.Run("due policy deadline requeues immediately", func(t *testing.T) {
		result := scaleDownPollResult(types.ReconcileInput{ScaleDownRequeueInterval: time.Hour}, 30*time.Minute, true)
		if !result.Requeue || result.RequeueAfter != 0 {
			t.Fatalf("result = %+v, want immediate requeue", result)
		}
	})

	t.Run("earliest configured or policy timer wins", func(t *testing.T) {
		result := scaleDownPollResult(types.ReconcileInput{ScaleDownRequeueInterval: time.Minute}, 30*time.Second, false)
		if result.Requeue || result.RequeueAfter != 30*time.Second {
			t.Fatalf("result = %+v, want 30s policy timer", result)
		}
		result = scaleDownPollResult(types.ReconcileInput{ScaleDownRequeueInterval: 10 * time.Second}, 30*time.Second, false)
		if result.Requeue || result.RequeueAfter != 10*time.Second {
			t.Fatalf("result = %+v, want 10s configured timer", result)
		}
	})

	t.Run("absent timers remain watch driven", func(t *testing.T) {
		if result := scaleDownPollResult(types.ReconcileInput{}, 0, false); !result.IsZero() {
			t.Fatalf("result = %+v, want zero", result)
		}
	})
}

func TestWithRestartDrainNote(t *testing.T) {
	first := ops.RestartDrain{Index: 0, Closed: 1, Observed: 1}
	second := ops.RestartDrain{Index: 1, Closed: 1, Observed: 1}
	third := ops.RestartDrain{Index: 2, Closed: 1, Observed: 1}
	hold := &types.RolloutHold{Gate: types.RolloutHoldGateBudget,
		Reason: "budget 0 exhausted; Instance 1 on revision rev serving, not yet proven (pod p, 10s left)", Target: "rev"}

	t.Run("a drained proving Instance carries the drain beside the observation", func(t *testing.T) {
		before := hold.Reason
		noted := withRestartDrainNote(hold, []ops.RestartDrain{second})
		if noted == hold {
			t.Fatal("the note must not rewrite the hold in place")
		}
		if hold.Reason != before {
			t.Fatalf("the published hold moved, got %q", hold.Reason)
		}
		want := before + "; restart took Instance 1 out of traffic after the roll read its pods as serving"
		if noted.Reason != want {
			t.Errorf("reason = %q, want %q", noted.Reason, want)
		}
		if noted.Gate != hold.Gate || noted.Target != hold.Target {
			t.Errorf("gate/target = %s/%s, want %s/%s", noted.Gate, noted.Target, hold.Gate, hold.Target)
		}
	})

	t.Run("an Instance the hold does not name as proving keeps its text", func(t *testing.T) {
		down := &types.RolloutHold{Gate: types.RolloutHoldGateBudget, Reason: "budget 0 exhausted; Instance 1 on revision rev not serving", Target: "rev"}
		if got := withRestartDrainNote(down, []ops.RestartDrain{second}); got != down {
			t.Errorf("a down Instance gained a note: %q", got.Reason)
		}
		partitionHeld := &types.RolloutHold{Gate: types.RolloutHoldGateRetryBlock, Reason: "update to rev waits on Instance 1, which the partition holds", Target: "rev"}
		if got := withRestartDrainNote(partitionHeld, []ops.RestartDrain{second}); got != partitionHeld {
			t.Errorf("a hold without the serving clause gained a note: %q", got.Reason)
		}
		if got := withRestartDrainNote(hold, []ops.RestartDrain{third}); got != hold {
			t.Errorf("an Instance the restart did not drain gained a note: %q", got.Reason)
		}
		if got := withRestartDrainNote(hold, nil); got != hold {
			t.Errorf("no drain gained a note: %q", got.Reason)
		}
	})

	t.Run("a drained down Instance beside a proving one gains no note", func(t *testing.T) {
		mixed := &types.RolloutHold{Gate: types.RolloutHoldGateRetryBlock,
			Reason: "update to rev in backoff after 1 failed attempt(s): Error; Instance 0 on revision rev serving, not yet proven (pod p, 10s left); Instance 1 on revision rev not serving", Target: "rev"}
		if got := withRestartDrainNote(mixed, []ops.RestartDrain{second}); got != mixed {
			t.Errorf("the down Instance gained a note: %q", got.Reason)
		}
		noted := withRestartDrainNote(mixed, []ops.RestartDrain{first, second})
		want := mixed.Reason + "; restart took Instance 0 out of traffic after the roll read its pods as serving"
		if noted.Reason != want {
			t.Errorf("reason = %q, want %q", noted.Reason, want)
		}
	})

	t.Run("Instance 1 never matches the clause of Instance 10", func(t *testing.T) {
		tenth := &types.RolloutHold{Gate: types.RolloutHoldGateBudget,
			Reason: "budget 0 exhausted; Instance 10 on revision rev serving, not yet proven (pod p, 10s left)", Target: "rev"}
		if got := withRestartDrainNote(tenth, []ops.RestartDrain{second}); got != tenth {
			t.Errorf("Instance 1 matched Instance 10's clause: %q", got.Reason)
		}
	})

	t.Run("a nil hold still clears", func(t *testing.T) {
		if got := withRestartDrainNote(nil, []ops.RestartDrain{second}); got != nil {
			t.Errorf("nil hold became %q", got.Reason)
		}
	})
}

// Shortening the grace period after a gang loses its leader.

// TestShortenGraceAfterLeaderGone_ThePassOfOneSideLeavesTheOtherSideAlone:
// one service has two sides, each a gang at Instance 0, and both set
// lifecycle.leaderGoneGracePeriod to 30 s. On the engine side the leader's
// pod is gone and two workers are being deleted. On the decoder side the
// leader runs, and its two workers are being deleted from outside. The pass
// of the engine side shortens the engine's workers only. The pass of the
// decoder side shortens nobody, because the decoder's own leader still
// runs.
func TestShortenGraceAfterLeaderGone_ThePassOfOneSideLeavesTheOtherSideAlone(t *testing.T) {
	now := time.Date(2026, 7, 23, 12, 0, 0, 0, time.UTC)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	objs := []client.Object{
		node,
		leaderGoneSidePod(types.ComponentEngine, types.RunnerWorker, 0, true, now),
		leaderGoneSidePod(types.ComponentEngine, types.RunnerWorker, 1, true, now),
		leaderGoneSidePod(types.ComponentDecoder, types.RunnerLeader, 0, false, now),
		leaderGoneSidePod(types.ComponentDecoder, types.RunnerWorker, 0, true, now),
		leaderGoneSidePod(types.ComponentDecoder, types.RunnerWorker, 1, true, now),
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	var deleted []string
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		Delete: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.DeleteOption) error {
			deleted = append(deleted, obj.GetName())
			return nil
		},
	}).Build()
	owner := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "prod", UID: "svc-uid"}}
	// passOf runs the step as the pass of one side does, and returns the
	// names of the pods it sent a delete.
	passOf := func(component types.ComponentType) string {
		deleted = nil
		deps := types.Deps{Client: c, Recorder: record.NewFakeRecorder(8)}
		input := types.ReconcileInput{
			OwnerObject: owner,
			OwnerGVK:    v1beta1.SchemeGroupVersion.WithKind("InferenceService"),
			EventTarget: owner,
			Key:         types.Key{Namespace: "prod", OwnerName: "svc", Component: component},
			Clock:       clocktesting.NewFakeClock(now),
		}
		input.DesiredSpec.Lifecycle.LeaderGoneGracePeriod = &metav1.Duration{Duration: 30 * time.Second}
		snapshot := NewObservedSnapshot(deps, input, component, nil)
		if err := shortenGraceAfterLeaderGone(context.Background(), deps, input, types.ComponentPlan{Component: component}, snapshot.CachedPods); err != nil {
			t.Fatalf("%s: %v", component, err)
		}
		sort.Strings(deleted)
		return strings.Join(deleted, " ")
	}
	if got, want := passOf(types.ComponentEngine), "svc-engine-0-worker-0 svc-engine-0-worker-1"; got != want {
		t.Errorf("the pass of the engine side sent deletes to %q, want %q", got, want)
	}
	if got := passOf(types.ComponentDecoder); got != "" {
		t.Errorf("the pass of the decoder side sent deletes to %q, want none: its own leader still runs", got)
	}
}
