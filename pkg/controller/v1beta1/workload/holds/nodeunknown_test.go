package holds

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// quietPod is a pod whose kubelet has stopped reporting: it still holds
// its stable name, and nothing but proven node death frees it.
func quietPod(name, node string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
		Spec:       corev1.PodSpec{NodeName: node},
		Status:     corev1.PodStatus{Phase: corev1.PodUnknown},
	}
}

// withdrawnPod is a pod the control plane marked not Ready while its own
// last report still says Ready: Running, ContainersReady and the serving
// gate True, PodReady False.
func withdrawnPod(name, node string) *corev1.Pod {
	pod := quietPod(name, node)
	pod.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: query.ServingConditionType}}
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{
			{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
			{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
			{Type: corev1.PodReady, Status: corev1.ConditionFalse},
		},
	}
	return pod
}

// nodeReader is a reader holding one Node whose Ready condition has had
// status for age.
func nodeReader(t *testing.T, name string, ready corev1.ConditionStatus, age time.Duration) types.Deps {
	t.Helper()
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type: corev1.NodeReady, Status: ready, LastTransitionTime: metav1.NewTime(time.Now().Add(-age)),
		}}},
	}
	return types.Deps{Client: fakeclient.New(t, fakeclient.WithObjects(node))}
}

// singlePodPlan is the plan entry for a one-Runner Instance.
func singlePodPlan(idx int32) *types.InstancePlan {
	return &types.InstancePlan{Index: idx, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}}
}

// applyPlanned runs the hold pass with the row's planned Instance
// attached, which is what says which pod names the rebuild needs.
func applyPlanned(t *testing.T, store *rowStore, pods map[int32][]*corev1.Pod) {
	t.Helper()
	applyPlannedUnder(t, store, pods, types.Deps{}, nil)
}

// applyPlannedUnder is applyPlanned with a force-delete policy in force
// and a reader the node-death reading can consult.
func applyPlannedUnder(t *testing.T, store *rowStore, pods map[int32][]*corev1.Pod, deps types.Deps, policy *types.ForceDeletePolicy) {
	t.Helper()
	in := store.input()
	in.ForceDelete = policy
	rows := rowsFor(in, 1)
	for i := range rows {
		rows[i].Instance = singlePodPlan(rows[i].Status.Index)
	}
	if _, err := Run(context.Background(), PassInput{
		Deps:  deps,
		Input: in,
		Plan:  types.ComponentPlan{Component: types.ComponentEngine},
		Rows:  rows,
		Pods: func(context.Context) (map[int32][]*corev1.Pod, error) {
			return pods, nil
		},
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// TestNodeUnknown_HoldsATargetNameASilentNodeKeeps: a pod of the rebuild
// whose phase went Unknown keeps its stable name — a returning kubelet
// may still be running it — so the row reports the wait instead of
// spending its deadline in silence, and LastFailure names the pod and
// its node. The token is released as soon as no target name is held in
// that phase, whether the sweep freed it or the kubelet came back.
//
// Cells: instance/Restart/Drain/pod.phaseTerminal[Unknown]/before, instance/Create/CreatePods/pod.phaseTerminal[Unknown]/before
func TestNodeUnknown_HoldsATargetNameASilentNodeKeeps(t *testing.T) {
	const target = "svc-a-engine-0-default-0"

	t.Run("records the wait on the held name", func(t *testing.T) {
		store, _ := newStore(creatingRow(""))
		applyPlanned(t, store, map[int32][]*corev1.Pod{0: {quietPod(target, "node-a")}})
		if got := store.waiting(0); got != types.WaitingReasonNodeUnknown {
			t.Errorf("waiting = %q, want %q", got, types.WaitingReasonNodeUnknown)
		}
		lf := store.lastFailure(0)
		if lf == nil || lf.PodName != target || !strings.Contains(lf.Message, "node-a") {
			t.Errorf("lastFailure = %+v, want the pod and its node named", lf)
		}
	})

	t.Run("a name the sweep frees this pass is not a wait", func(t *testing.T) {
		// No Node object behind the pod: the sweep's node-death reading is
		// NodeGone, so the create pass force-deletes the pod this pass and
		// the hold has nothing to report. Recording it anyway would park
		// the deadline for one pass and restart it on the next.
		policy := &types.ForceDeletePolicy{OverdueSlack: time.Minute, NodeUnreachableThreshold: 5 * time.Minute}
		store, _ := newStore(creatingRow(""))
		applyPlannedUnder(t, store, map[int32][]*corev1.Pod{0: {quietPod(target, "node-gone")}},
			types.Deps{Client: fakeclient.New(t)}, policy)
		if got := store.waiting(0); got != "" {
			t.Errorf("waiting = %q, want none: the sweep frees the name on this pass", got)
		}
		if store.writes != 0 {
			t.Errorf("writes = %d, want 0", store.writes)
		}
	})

	t.Run("a withdrawn Ready on a node that stopped reporting is a wait", func(t *testing.T) {
		policy := &types.ForceDeletePolicy{OverdueSlack: time.Minute, NodeUnreachableThreshold: 5 * time.Minute}
		store, _ := newStore(creatingRow(""))
		applyPlannedUnder(t, store, map[int32][]*corev1.Pod{0: {withdrawnPod(target, "node-dying")}},
			nodeReader(t, "node-dying", corev1.ConditionUnknown, time.Minute), policy)
		if got := store.waiting(0); got != types.WaitingReasonNodeUnknown {
			t.Errorf("waiting = %q, want %q", got, types.WaitingReasonNodeUnknown)
		}
	})

	t.Run("a withdrawn Ready on a node posting Ready is the kubelet's lag, not a wait", func(t *testing.T) {
		policy := &types.ForceDeletePolicy{OverdueSlack: time.Minute, NodeUnreachableThreshold: 5 * time.Minute}
		store, _ := newStore(creatingRow(""))
		applyPlannedUnder(t, store, map[int32][]*corev1.Pod{0: {withdrawnPod(target, "node-live")}},
			nodeReader(t, "node-live", corev1.ConditionTrue, time.Hour), policy)
		if got := store.waiting(0); got != "" {
			t.Errorf("waiting = %q, want none: the node is live and the kubelet is late folding the gate", got)
		}
		if store.writes != 0 {
			t.Errorf("writes = %d, want 0", store.writes)
		}
	})

	t.Run("a withdrawn Ready is not read without a policy", func(t *testing.T) {
		store, _ := newStore(creatingRow(""))
		applyPlanned(t, store, map[int32][]*corev1.Pod{0: {withdrawnPod(target, "node-a")}})
		if got := store.waiting(0); got != "" {
			t.Errorf("waiting = %q, want none: without a policy no Node is read, so the shape is not evidence", got)
		}
	})

	t.Run("a name the plan does not ask for holds nothing", func(t *testing.T) {
		store, _ := newStore(creatingRow(""))
		applyPlanned(t, store, map[int32][]*corev1.Pod{0: {quietPod("svc-a-engine-0-default-1", "node-a")}})
		if got := store.waiting(0); got != "" {
			t.Errorf("waiting = %q, want none: the rebuild needs no such name", got)
		}
	})

	t.Run("released once the name is free", func(t *testing.T) {
		store, _ := newStore(creatingRow(types.WaitingReasonNodeUnknown))
		applyPlanned(t, store, nil)
		if got := store.waiting(0); got != "" {
			t.Errorf("waiting = %q, want the token released", got)
		}
	})

	t.Run("a teardown row is left to DeleteBatch", func(t *testing.T) {
		row := creatingRow("")
		row.Phase = types.InstancePhaseDeleting
		row.Operation = operation("delete-0", types.InstanceOperationDelete, "Drain", "")
		store, _ := newStore(row)
		applyPlanned(t, store, map[int32][]*corev1.Pod{0: {quietPod(target, "node-a")}})
		if got := store.waiting(0); got != "" {
			t.Errorf("waiting = %q, want none on a row DeleteBatch owns", got)
		}
	})
}

// TestNodeUnknown_HoldsTheSurgeOrdinalOfASinglePodRow: the replacement of
// a single-pod surge is built at the ordinal opposite the active one, on
// the same row, so while the surge is in flight that name is one the
// rebuild needs. A silent node holding it is reported as the row's wait
// the way a held create target is; the same name on a row that is not
// surging is nobody's target, and a gang source, whose replacement is
// built under its own index, reads nothing at the other ordinal.
//
// Cells: instance/Update/Surge/pod.phaseTerminal[Unknown]/before
func TestNodeUnknown_HoldsTheSurgeOrdinalOfASinglePodRow(t *testing.T) {
	const surgeName = "svc-a-engine-0-default-1"

	t.Run("a surging row asks for the surge ordinal", func(t *testing.T) {
		store, _ := newStore(surgingRow(""))
		applyPlanned(t, store, map[int32][]*corev1.Pod{0: {quietPod(surgeName, "node-a")}})
		if got := store.waiting(0); got != types.WaitingReasonNodeUnknown {
			t.Errorf("waiting = %q, want %q: the surge ordinal is a target name", got, types.WaitingReasonNodeUnknown)
		}
		if lf := store.lastFailure(0); lf == nil || lf.PodName != surgeName {
			t.Errorf("lastFailure = %+v, want the replacement named", lf)
		}
	})

	t.Run("the surge ordinal is asked for through the drain step", func(t *testing.T) {
		row := surgingRow("")
		row.Operation.Step = types.UpdateStepSurgeDrain
		store, _ := newStore(row)
		applyPlanned(t, store, map[int32][]*corev1.Pod{0: {quietPod(surgeName, "node-a")}})
		if got := store.waiting(0); got != types.WaitingReasonNodeUnknown {
			t.Errorf("waiting = %q, want %q", got, types.WaitingReasonNodeUnknown)
		}
	})

	t.Run("a row that is not surging asks for the active ordinal only", func(t *testing.T) {
		store, _ := newStore(creatingRow(""))
		applyPlanned(t, store, map[int32][]*corev1.Pod{0: {quietPod(surgeName, "node-a")}})
		if got := store.waiting(0); got != "" {
			t.Errorf("waiting = %q, want none: no surge is building at that ordinal", got)
		}
	})

	t.Run("a gang source reads nothing at the other ordinal", func(t *testing.T) {
		row := surgingRow("")
		surgeIdx := int32(2)
		row.Operation.SurgeIndex = &surgeIdx
		store, _ := newStore(row)
		applyPlanned(t, store, map[int32][]*corev1.Pod{0: {quietPod(surgeName, "node-a")}})
		if got := store.waiting(0); got == types.WaitingReasonNodeUnknown {
			t.Errorf("waiting = %q, want not NodeUnknown: a gang replacement is built under its own index", got)
		}
	})
}

// A shortened deletion grace period can leave the kubelet waiting after the leader disappears.

// TestNodeUnknown_AShortenedWorkerIsReadOnItsKubeletsCount: the worker of a
// gang under rebuild stopped reporting and is being deleted. It shows 30 s
// of its 480 s, the grace a delete after its first one named. Its node is
// gone, the policy's slack is 10 s, and the pass comes 20 s past the
// deletion time the API server shows. With lifecycle.leaderGoneGracePeriod
// unset the force-delete frees the name on this pass, so the row has no
// wait to report. With the field at 30 s the worker's kubelet may still be
// counting until 40 s after that deletion time: the name is still held, and
// the row reports the wait.
func TestNodeUnknown_AShortenedWorkerIsReadOnItsKubeletsCount(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	policy := &types.ForceDeletePolicy{OverdueSlack: 10 * time.Second, NodeUnreachableThreshold: time.Minute}
	name := query.PodName("svc-a", types.ComponentEngine, 0, types.RunnerWorker, 0)
	deletionTime := metav1.NewTime(now.Add(-20 * time.Second))
	own, shown := int64(480), int64(30)
	worker := quietPod(name, "node-a")
	worker.Labels = map[string]string{query.LabelRunner: types.RunnerWorker}
	worker.Spec.TerminationGracePeriodSeconds = &own
	worker.DeletionTimestamp = &deletionTime
	worker.DeletionGracePeriodSeconds = &shown
	status := types.InstanceStatus{Index: 0}
	row := Row{
		Status:  &status,
		Desired: 3,
		Instance: &types.InstancePlan{Index: 0, Runners: []types.RunnerPlan{
			{Name: types.RunnerLeader, Size: 1},
			{Name: types.RunnerWorker, Size: 2},
		}},
	}
	for _, tc := range []struct {
		name        string
		field       time.Duration
		wantWaiting bool
	}{
		{name: "the field unset: the force-delete frees the name on this pass"},
		{name: "the field at 30 s: the kubelet may still be counting, so the name is held", field: 30 * time.Second, wantWaiting: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := PassInput{
				Deps: types.Deps{Client: fakeclient.New(t)},
				Input: types.ReconcileInput{
					Key:         types.Key{Namespace: "ns", OwnerName: "svc-a", Component: types.ComponentEngine},
					ForceDelete: policy,
					Clock:       clocktesting.NewFakeClock(now),
				},
				Plan: types.ComponentPlan{Component: types.ComponentEngine},
				Pods: func(context.Context) (map[int32][]*corev1.Pod, error) {
					return map[int32][]*corev1.Pod{0: {worker}}, nil
				},
			}
			if tc.field > 0 {
				in.Input.DesiredSpec.Lifecycle.LeaderGoneGracePeriod = &metav1.Duration{Duration: tc.field}
			}
			got, err := reportNodeUnknown(context.Background(), in, row)
			if err != nil {
				t.Fatal(err)
			}
			if got.waiting != tc.wantWaiting || got.release == tc.wantWaiting {
				t.Fatalf("waiting = %v, release = %v, want waiting = %v and release = %v", got.waiting, got.release, tc.wantWaiting, !tc.wantWaiting)
			}
			if _, named := got.nodeLost[name]; !named {
				t.Fatalf("the pods on a node that stopped reporting are %v, want %s among them", got.nodeLost, name)
			}
		})
	}
}
