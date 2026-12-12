package ops

import (
	"context"
	"errors"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func servingRebuildAtRollback() recreateRoll {
	isvc := fixture.MinimalInferenceService("model-a", "team-a", 1)
	row := workload.InstanceStatus{
		Incarnation: 2, Phase: workload.InstancePhaseUpdating,
		RunningRevision: "model-a-engine-v1", TargetRevision: "model-a-engine-v2",
		Operation: &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: "model-a-engine-v2"},
	}
	pod := fixture.PodAtRecreation(isvc, row.Index, row.Incarnation, true, true)
	pod.UID = "rebuilt"
	pod.Labels[query.LabelPairingProtocol] = "pair-v2"
	pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(row.TargetRevision).Hash()
	pod.Status.Phase = corev1.PodRunning
	podReadyAt(pod, minReadyWindowStart)
	plan := fixture.SinglePodPlan(workload.UpdateStrategyRecreatePod, nil)
	return recreateRoll{
		plan: plan, inst: plan.Instances[0], pods: []*corev1.Pod{pod},
		target: &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
			Name: row.RunningRevision, Annotations: map[string]string{query.LabelPairingProtocol: "pair-v1"},
		}},
		input: workload.ReconcileInput{
			Key:           workload.Key{OwnerName: isvc.Name, Namespace: isvc.Namespace, Component: plan.Component},
			ObservedState: workload.WorkloadObservedState{InstanceStatuses: []workload.InstanceStatus{row}},
		},
	}
}

func rebuildPodClient(t *testing.T, pods []*corev1.Pod) client.Client {
	t.Helper()
	var objects []client.Object
	for _, pod := range pods {
		objects = append(objects, pod)
	}
	return fixture.FakeClient(t, objects...)
}

func TestRecreateProtocolChangeKeepsOnlyTheRebuiltServingSinglePod(t *testing.T) {
	cases := []struct {
		name string
		edit func(*recreateRoll)
	}{
		{"same protocol", func(r *recreateRoll) { r.target.Annotations[query.LabelPairingProtocol] = "pair-v2" }},
		{"target pairs with any protocol", func(r *recreateRoll) { delete(r.target.Annotations, query.LabelPairingProtocol) }},
		{"pod pairs with any protocol", func(r *recreateRoll) { delete(r.pods[0].Labels, query.LabelPairingProtocol) }},
		{"rebuild finished", func(r *recreateRoll) { r.input.ObservedState.Instance(0).Operation = nil }},
		{"same target", func(r *recreateRoll) { r.target.Name = r.input.ObservedState.Instance(0).TargetRevision }},
		{"operation has a different target", func(r *recreateRoll) {
			r.input.ObservedState.Instance(0).Operation.TargetRevision = "model-a-engine-v3"
		}},
		{"another pod remains", func(r *recreateRoll) {
			other := r.pods[0].DeepCopy()
			other.Name += "-other"
			other.UID = "other"
			r.pods = append(r.pods, other)
		}},
		{"previous pod set", func(r *recreateRoll) { r.pods[0].Labels[query.LabelInstanceIncarnation] = "1" }},
		{"different revision", func(r *recreateRoll) { r.pods[0].Labels[query.LabelRevisionHash] = "v3" }},
		{"deleted pod", func(r *recreateRoll) {
			r.pods[0].Finalizers = []string{"example.com/cleanup"}
			r.pods[0].DeletionTimestamp = &metav1.Time{Time: minReadyWindowStart}
		}},
		{"failed pod still reporting ready", func(r *recreateRoll) { r.pods[0].Status.Phase = corev1.PodFailed }},
		{"pod missing", func(r *recreateRoll) { r.pods = nil }},
		{"serving gate closed", func(r *recreateRoll) {
			fixture.SetCondition(r.pods[0], query.ServingConditionType, corev1.ConditionFalse, minReadyWindowStart)
		}},
		{"readiness lost", func(r *recreateRoll) {
			fixture.GateNotFolded(r.pods[0])
		}},
		{"gang with only its leader left", func(r *recreateRoll) {
			r.plan = fixture.LeaderWorkerPlan(workload.UpdateStrategyRecreatePod)
			r.inst = r.plan.Instances[0]
			r.pods[0].Name = query.PodName(r.input.Key.OwnerName, r.plan.Component, r.inst.Index, workload.RunnerLeader, 0)
			r.pods[0].Labels[query.LabelRunner] = workload.RunnerLeader
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := servingRebuildAtRollback()
			tc.edit(&r)
			r.deps.Client = rebuildPodClient(t, r.pods)
			if stop, err := r.finishServingPodBeforeProtocolChange(t.Context()); stop || err != nil {
				t.Fatalf("the rebuild must follow the new target, got stop=%t, err=%v", stop, err)
			}
		})
	}
}

func TestRecreateProtocolChangeFinishesTheAvailableAttempt(t *testing.T) {
	for _, tc := range []struct {
		name  string
		newer bool
	}{
		{name: "same rebuild"},
		{name: "a newer rebuild already started", newer: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := servingRebuildAtRollback()
			r.deps.Client = rebuildPodClient(t, r.pods)
			r.plan.MinReadySeconds = 20
			clock := clocktesting.NewFakeClock(minReadyWindowStart.Add(19 * time.Second))
			r.input.Clock, r.input.PromoteWindow = clock, &workload.PromoteWindow{}
			read := r.input.ObservedState.Instance(0)
			live := status.Clone(*read)
			if tc.newer {
				live.Incarnation++
			}
			before := status.Capture(&live)
			r.input.MutateInstance = func(_ context.Context, _ int32, mutate func(*workload.InstanceStatus) bool) error {
				mutate(&live)
				return nil
			}
			run := func() {
				t.Helper()
				done, err := recreateUpdate(t.Context(), r.deps, r.input, r.plan, r.inst, r.target, r.pods)
				if err != nil || done {
					t.Fatalf("the move to version 1 still needs admission, got done=%t, err=%v", done, err)
				}
			}
			run()
			if !before.Matches(live) || r.input.PromoteWindow.Pending() != time.Second {
				t.Fatalf("the rebuild must wait one more second, got row %+v, wait %s", live, r.input.PromoteWindow.Pending())
			}
			clock.Step(time.Second)
			run()
			if tc.newer && !before.Matches(live) {
				t.Fatalf("the newer rebuild changed: %+v", live)
			}
			if !tc.newer && (live.Phase != workload.InstancePhaseReady || live.Operation != nil || live.RunningRevision != read.TargetRevision) {
				t.Fatalf("the available pod must finish on version 2, got %+v", live)
			}
		})
	}
}

func TestRecreateProtocolChangeChecksReadinessBeforeClosingTheGate(t *testing.T) {
	for _, readyDuringWrite := range []bool{false, true} {
		name := "pod still starting"
		if readyDuringWrite {
			name = "pod becomes Ready before the gate closes"
		}
		t.Run(name, func(t *testing.T) {
			r := servingRebuildAtRollback()
			pod := r.pods[0]
			fixture.GateNotFolded(pod)
			writes := interceptor.Funcs{}
			if readyDuringWrite {
				writes.SubResourcePatch = makePodReadyBeforeGatePatch
			}
			r.deps.Client = fixture.FakeClientWithInterceptors(t, writes, pod)
			stop, err := r.finishServingPodBeforeProtocolChange(t.Context())
			if readyDuringWrite && !apierrors.IsConflict(err) {
				t.Fatalf("the Ready write must prevent a change of target, got %v", err)
			}
			if !readyDuringWrite && (stop || err != nil) {
				t.Fatalf("the unready pod must take the new target, got stop=%t, err=%v", stop, err)
			}
			current := &corev1.Pod{}
			if err := r.deps.Client.Get(t.Context(), client.ObjectKeyFromObject(pod), current); err != nil {
				t.Fatal(err)
			}
			if podreadiness.IsServing(current) != readyDuringWrite {
				t.Fatalf("pod serving gate is open=%t, want %t", podreadiness.IsServing(current), readyDuringWrite)
			}
			if !readyDuringWrite {
				checkRebuildCanServeAgain(t, &r, current)
				return
			}
			if stop, err := r.finishServingPodBeforeProtocolChange(t.Context()); !stop || err != nil {
				t.Fatalf("the next pass must keep the live partner while its cached copy starts, got stop=%t, err=%v", stop, err)
			}
		})
	}
}

func makePodReadyBeforeGatePatch(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	current := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
		return err
	}
	fixture.SetCondition(current, corev1.PodReady, corev1.ConditionTrue, minReadyWindowStart)
	if err := c.Status().Update(ctx, current); err != nil {
		return err
	}
	return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
}

// If the target stays on version 2, the open rebuild can admit the pod again.
func checkRebuildCanServeAgain(t *testing.T, r *recreateRoll, pod *corev1.Pod) {
	t.Helper()
	r.newPods = []*corev1.Pod{pod}
	if wait, err := r.markPodsServing(t.Context()); wait || err != nil {
		t.Fatalf("reopening the serving gate: wait=%t, err=%v", wait, err)
	}
	if err := r.deps.Client.Get(t.Context(), client.ObjectKeyFromObject(pod), pod); err != nil {
		t.Fatal(err)
	}
	if !podreadiness.IsServing(pod) {
		t.Fatal("the rebuild could not reopen its pod's serving gate")
	}
}

func TestRecreateProtocolChangeWaitsForTheSameServingPodInTheCache(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*recreateRoll)
	}{
		{"pod missing from cache", func(r *recreateRoll) { r.pods = nil }},
		{"earlier pod with the same name", func(r *recreateRoll) { r.pods[0].UID = "earlier" }},
		{"pod still starting in cache", func(r *recreateRoll) { fixture.GateNotFolded(r.pods[0]) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := servingRebuildAtRollback()
			r.deps.APIReader = fixture.FakeClient(t, r.pods[0].DeepCopy())
			tc.edit(&r)
			r.deps.Client = rebuildPodClient(t, r.pods)
			r.input.MutateInstance = func(context.Context, int32, func(*workload.InstanceStatus) bool) error {
				t.Fatal("the rebuild finished before the cache saw the same serving pod")
				return nil
			}
			if stop, err := r.finishServingPodBeforeProtocolChange(t.Context()); !stop || err != nil {
				t.Fatalf("the live prefill must keep its open rebuild, got stop=%t, err=%v", stop, err)
			}
		})
	}
}

func TestRecreateProtocolChangeNeedsALiveReadOnlyWhenTheTargetMoves(t *testing.T) {
	r := servingRebuildAtRollback()
	unavailable := errors.New("pod list unavailable")
	r.deps.APIReader = fixture.FakeClientWithInterceptors(t, interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return unavailable
		},
	})
	if _, err := r.finishServingPodBeforeProtocolChange(t.Context()); !errors.Is(err, unavailable) {
		t.Fatalf("changing the target must stop on a failed pod read, got %v", err)
	}
	r.target.Name = r.input.ObservedState.Instance(0).TargetRevision
	if stop, err := r.finishServingPodBeforeProtocolChange(t.Context()); stop || err != nil {
		t.Fatalf("continuing on the same target needs no extra pod read, got stop=%t, err=%v", stop, err)
	}
}

// TestRecreateUpdate_WaitsForPodReadyAfterEnablingServing: with the old pods
// gone and the recreated pod ContainersReady + serving, promotion still waits
// for kubelet to fold the serving gate into PodReady. Promotion releases the
// Instance's unavailability budget slot, so promoting before the pod is
// routable would let the next Instance drain first.
//
// Cells: instance/Update/Drain/pod.containersReady[source]/before, instance/Update/Drain/pod.ready[source]/boundary@T-drain-ready, instance/Update/Drain/pod.servingOn[source]/before
func TestRecreateUpdate_WaitsForPodReadyAfterEnablingServing(t *testing.T) {
	tests := []struct {
		name      string
		podReady  bool
		wantDone  bool
		wantPhase v1beta1.OMENativeInstancePhase
	}{
		{name: "serving gate set but PodReady not observed", podReady: false, wantDone: false, wantPhase: v1beta1.OMENativeInstanceUpdating},
		{name: "PodReady observed", podReady: true, wantDone: true, wantPhase: v1beta1.OMENativeInstanceReady},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fixture.ResetExpectations(t)
			isvc, ir := fixture.ServiceWithReadyInstance("llama-70b", "prod", 1)
			c := fixture.FakeClient(t, isvc, ir)
			targetSpec := fixture.PodSpecWithImage("llama:v2")
			target := fixture.EnsureTargetRevision(t, c, isvc, targetSpec)

			// Mid-recreate state: Phase A drained and deleted the incarnation-1
			// pod, Phase B created the incarnation-2 pod; only Phase C is left.
			if err := fixture.MutateInstanceOnReplica(c, isvc, workload.ComponentEngine)(context.Background(), 0, func(s *workload.InstanceStatus) bool {
				s.Incarnation = 2
				s.Phase = workload.InstancePhaseUpdating
				s.TargetRevision = target.Name
				s.Operation = &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: target.Name}
				return true
			}); err != nil {
				t.Fatalf("seed in-flight recreate: %v", err)
			}

			pod := fixture.PodAtRecreation(isvc, 0, 2, true /* ContainersReady */, true /* serving */)
			pod.Spec = *targetSpec.DeepCopy()
			if tc.podReady {
				pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue})
			}
			if err := c.Create(context.Background(), pod); err != nil {
				t.Fatalf("create replacement pod: %v", err)
			}

			input := fixture.ReconcileInput(isvc, c, workload.ComponentEngine)
			plan := fixture.SinglePodPlan(workload.UpdateStrategyRecreatePod, nil)
			done, err := recreateUpdate(context.Background(), fixture.Deps(c), input, plan, plan.Instances[0], target, []*corev1.Pod{pod})
			if err != nil {
				t.Fatalf("recreateUpdate: %v", err)
			}
			if done != tc.wantDone {
				t.Fatalf("done: got %t, want %t", done, tc.wantDone)
			}
			statuses := fixture.StoredInstanceStatuses(c, isvc, workload.ComponentEngine)
			if len(statuses) != 1 {
				t.Fatalf("instance statuses: got %d, want 1", len(statuses))
			}
			if statuses[0].Phase != tc.wantPhase {
				t.Fatalf("phase: got %q, want %q", statuses[0].Phase, tc.wantPhase)
			}
		})
	}
}

// TestRecreateUpdate_PromotionWaitsForMinReadySeconds: with the old pods
// gone and the recreated pod serving and PodReady, promotion (which clears
// the Operation and releases the unavailability budget slot) waits until
// the pod has been Ready for the window.
//
// Cells: instance/Update/Drain/timer.minReady/before, instance/Update/Drain/pod.ready[source]/boundary@T-drain-ready
func TestRecreateUpdate_PromotionWaitsForMinReadySeconds(t *testing.T) {
	fixture.ResetExpectations(t)
	isvc, ir := fixture.ServiceWithReadyInstance("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod},
	}
	newPod := fixture.PodAtRecreation(isvc, 0, 2, true, true)
	newPod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v2"}}
	podReadyAt(newPod, minReadyWindowStart.Add(-5*time.Second))
	target := fixture.PodSpecWithImage("llama:v2")
	c := fixture.FakeClient(t, isvc, ir, newPod)
	tcr := fixture.EnsureTargetRevision(t, c, isvc, target)

	// Mid-recreate state: Phase A drained and deleted the incarnation-1 pod,
	// Phase B created the incarnation-2 pod; only Phase C (promotion) is left.
	fresh := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: fixture.InferenceReplicaName(isvc, workload.ComponentEngine)}
	if err := c.Get(context.Background(), key, fresh); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	fresh.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:          0,
		Incarnation:    2,
		Phase:          v1beta1.OMENativeInstanceUpdating,
		TargetRevision: tcr.Name,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: tcr.Name,
		},
	}
	if err := c.Status().Update(context.Background(), fresh); err != nil {
		t.Fatalf("seed mid-recreate status: %v", err)
	}

	clk := clocktesting.NewFakeClock(minReadyWindowStart)
	input := fixture.ReconcileInput(isvc, c, workload.ComponentEngine)
	input.Clock = clk
	plan := fixture.SinglePodPlan(workload.UpdateStrategyRecreatePod, nil)
	plan.MinReadySeconds = 20

	done, err := recreateUpdate(context.Background(), fixture.Deps(c), input, plan, plan.Instances[0], tcr, []*corev1.Pod{newPod})
	if err != nil {
		t.Fatalf("recreateUpdate inside window: %v", err)
	}
	if done {
		t.Fatalf("expected done=false while the recreated pod is inside the minReadySeconds window")
	}
	s := fixture.StoredInstanceStatuses(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceUpdating || s.Operation == nil {
		t.Fatalf("promoted inside the window: phase=%q operation=%+v", s.Phase, s.Operation)
	}

	clk.SetTime(minReadyWindowStart.Add(15 * time.Second))
	done, err = recreateUpdate(context.Background(), fixture.Deps(c), input, plan, plan.Instances[0], tcr, []*corev1.Pod{newPod})
	if err != nil {
		t.Fatalf("recreateUpdate after window: %v", err)
	}
	if !done {
		t.Fatalf("expected done=true once the recreated pod became Available")
	}
	s = fixture.StoredInstanceStatuses(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceReady || s.RunningRevision != tcr.Name || s.Operation != nil {
		t.Fatalf("promotion after window: phase=%q runningRevision=%q operation=%+v", s.Phase, s.RunningRevision, s.Operation)
	}
}

// TestRecreateDrain_ReadyOldIncarnationPodIsNotThePromoteSignal: Phase A
// still owns a pod of the superseded Incarnation. That pod being PodReady
// and serving is what makes it worth draining, not evidence the roll is
// done — so the pass drains and deletes it and promotes nothing.
//
// Cells: instance/Update/Drain/pod.ready[source]/before
func TestRecreateDrain_ReadyOldIncarnationPodIsNotThePromoteSignal(t *testing.T) {
	f := recreateDrainInFlightFixture(t)
	old := fixture.PodAtRecreation(f.isvc, 0, 1, true /* ready */, true /* serving */)
	old.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v1"}}
	if err := f.c.Create(context.Background(), old); err != nil {
		t.Fatalf("seed the old-incarnation pod: %v", err)
	}
	f.pod = old

	got := f.run(t, []*corev1.Pod{old}, nil)
	if got.done {
		t.Errorf("done: got true want false (Phase A is not finished)")
	}
	if got.phase != v1beta1.OMENativeInstanceUpdating {
		t.Errorf("Phase: got %q want Updating", got.phase)
	}
	if got.step != workload.UpdateStepDrain {
		t.Errorf("Operation.Step: got %q want %q", got.step, workload.UpdateStepDrain)
	}
	if got.podSurvives {
		t.Errorf("the ready old-incarnation pod survived Phase A; readiness does not exempt it from the drain")
	}
}

// TestRecreateDrain_PodObservationsThatDecideNothing: the recreate
// promotes over one bar — the bumped set complete, serving and PodReady
// past its availability window — and re-derives it every wake-up. A pod
// wedged Terminating and one whose node is gone both fail that bar in the
// same way: the roll waits, and only its operation deadline ends it.
//
// Cells: instance/Update/Drain/pod.stuckTerminating/before, instance/Update/Drain/pod.nodeLost[NodeGone]/before
func TestRecreateDrain_PodObservationsThatDecideNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		// incarnation the observed pod carries: 1 is a Phase A leftover,
		// 2 is a rebuilt member Phase C is waiting on.
		incarnation int64
		observe     func(t *testing.T, f *nonSurgeFixture, pod *corev1.Pod) *corev1.Pod
	}{
		{
			name:        "an old-incarnation pod wedged Terminating",
			incarnation: 1,
			observe: func(t *testing.T, f *nonSurgeFixture, pod *corev1.Pod) *corev1.Pod {
				return terminatingPod(t, f.c, pod)
			},
		},
		{
			name:        "a rebuilt pod whose node is gone",
			incarnation: 2,
			observe: func(_ *testing.T, _ *nonSurgeFixture, pod *corev1.Pod) *corev1.Pod {
				out := pod.DeepCopy()
				out.Spec.NodeName = "node-that-no-longer-exists"
				return out
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := recreateDrainInFlightFixture(t)
			pod := fixture.PodAtRecreation(f.isvc, 0, tc.incarnation, true /* ContainersReady */, false /* not serving */)
			pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v2"}}
			if err := f.c.Create(context.Background(), pod); err != nil {
				t.Fatalf("seed the observed pod: %v", err)
			}
			f.pod = pod

			got := f.run(t, []*corev1.Pod{tc.observe(t, f, pod)}, nil)
			if got.done {
				t.Errorf("done: got true want false (none of these clears the promote bar)")
			}
			if got.phase != v1beta1.OMENativeInstanceUpdating {
				t.Errorf("Phase: got %q want Updating", got.phase)
			}
			if got.step != workload.UpdateStepDrain {
				t.Errorf("Operation.Step: got %q want %q", got.step, workload.UpdateStepDrain)
			}
			if got.failed {
				t.Errorf("LastFailure: got one want none; only the operation deadline ends this roll")
			}
			if got.blocks != 0 {
				t.Errorf("RetryBlock writes: got %d want none", got.blocks)
			}
		})
	}
}

// TestRecreateDrain_OperatorConfigChangesDoNotChangeWhatItDecides: same
// claim as the in-place half — the recreate consults none of these knobs
// while it converges, so the row, the pod set and the pass's answer come
// out identical to the unedited pass.
//
// Cells: instance/Update/Drain/config.changed[updateRetry]/before, instance/Update/Drain/config.changed[forceDelete]/before, instance/Update/Drain/config.changed[scaleDownInterval]/before, instance/Update/Drain/config.changed[requeue]/before, instance/Update/Drain/config.changed[gangScheduleTimeout]/before, instance/Update/Drain/config.changed[retryBlockHistoryLimit]/before, instance/Update/Drain/config.changed[audit]/before
func TestRecreateDrain_OperatorConfigChangesDoNotChangeWhatItDecides(t *testing.T) {
	// A Phase C row: the rebuilt pod is ContainersReady but not yet
	// PodReady, so the pass has real work (the serving flip) and a real
	// wait to re-derive.
	seed := func(t *testing.T) (*nonSurgeFixture, *corev1.Pod) {
		t.Helper()
		f := recreateDrainInFlightFixture(t)
		pod := fixture.PodAtRecreation(f.isvc, 0, 2, true /* ContainersReady */, false /* not serving */)
		pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v2"}}
		if err := f.c.Create(context.Background(), pod); err != nil {
			t.Fatalf("seed the rebuilt pod: %v", err)
		}
		f.pod = pod
		return f, pod
	}

	baseline, basePod := seed(t)
	want := baseline.run(t, []*corev1.Pod{basePod}, nil)

	for _, tc := range configChangeCases() {
		t.Run(tc.name, func(t *testing.T) {
			f, pod := seed(t)
			got := f.run(t, []*corev1.Pod{pod}, tc.tweak)
			if got != want {
				t.Errorf("the %s edit moved the roll: got %+v want the unedited %+v", tc.name, got, want)
			}
		})
	}
}

// TestRecreateDrain_ConflictOnTheServingFlipRetriesFromAFreshRead: Phase
// C's serving flip pins the resourceVersion of the read it was computed
// from, so a concurrent writer on the same pod rejects the patch. The
// row is not a casualty of that: it keeps its phase, its operation and
// its Incarnation, and the pass simply has to run again.
//
// Cells: instance/Update/Drain/api.conflict/before
func TestRecreateDrain_ConflictOnTheServingFlipRetriesFromAFreshRead(t *testing.T) {
	f := recreateDrainInFlightFixture(t)
	pod := fixture.PodAtRecreation(f.isvc, 0, 2, true /* ContainersReady */, false /* not serving */)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v2"}}
	if err := f.c.Create(context.Background(), pod); err != nil {
		t.Fatalf("seed the rebuilt pod: %v", err)
	}

	base, ok := f.c.(client.WithWatch)
	if !ok {
		t.Fatalf("fixture client %T does not implement client.WithWatch", f.c)
	}
	conflicting := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, isPod := obj.(*corev1.Pod); isPod {
				return apierrors.NewConflict(corev1.Resource("pods"), obj.GetName(),
					errors.New("the object has been modified; please apply your changes to the latest version"))
			}
			return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})

	in := f.input()
	plan := fixture.SinglePodPlan(f.strategy, nil)
	deps := workload.Deps{Client: conflicting, Recorder: record.NewFakeRecorder(16)}
	done, err := UpdateWithPods(context.Background(), deps, in, plan, plan.Instances[0], f.targetCR, f.targetSpec,
		[]*corev1.Pod{pod})
	if done {
		t.Errorf("done: got true want false (the serving flip never landed)")
	}
	if err == nil {
		t.Errorf("error: got nil want the conflict surfaced so the pass runs again")
	}

	s := fixture.StoredInstanceStatuses(f.c, f.isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceUpdating {
		t.Errorf("Phase: got %q want Updating (a conflict costs a pass, not the attempt)", s.Phase)
	}
	if s.Operation == nil || s.Operation.Step != workload.UpdateStepDrain {
		t.Errorf("Operation: got %+v want the recreate intact", s.Operation)
	}
	if s.Incarnation != 2 {
		t.Errorf("Incarnation: got %d want 2", s.Incarnation)
	}
	if len(*f.blocks) != 0 {
		t.Errorf("RetryBlock writes: got %v want none (a conflict blames no revision)", *f.blocks)
	}
}

// failedDrainContinuation turns the fixture's in-flight recreate into the
// row the gang verdict leaves behind: Phase=Failed with the Update
// operation kept on its Drain step and the verdict on LastFailure. The
// update pass re-drives such a row as a continuation.
func failedDrainContinuation(t *testing.T, f *nonSurgeFixture) {
	t.Helper()
	ctx := context.Background()
	ir := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: f.isvc.Namespace, Name: fixture.InferenceReplicaName(f.isvc, workload.ComponentEngine)}
	if err := f.c.Get(ctx, key, ir); err != nil {
		t.Fatalf("re-read IR: %v", err)
	}
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceFailed
	ir.Status.InstanceStatuses[0].LastFailure = &v1beta1.InstanceTermination{
		Reason: workload.PodGroupOwnershipConflictReason, Message: "PodGroup held by another owner", Time: metav1.Now(),
	}
	if err := f.c.Status().Update(ctx, ir); err != nil {
		t.Fatalf("seed the Failed continuation: %v", err)
	}
}

// outstandingDelete is an expectations cache holding one unobserved delete
// for the fixture's Instance, on a clock the test can move past the TTL.
func outstandingDelete(f *nonSurgeFixture) (*workload.Expectations, *clocktesting.FakeClock) {
	fc := clocktesting.NewFakeClock(time.Now())
	exp := workload.NewExpectationsWithClock(fc)
	exp.ExpectDeletes(f.isvc.Namespace, f.isvc.Name, workload.ComponentEngine, 0, 1)
	return exp, fc
}

// runWithExpectations is nonSurgeFixture.run with the expectations cache
// the pass consults supplied by the test.
func runWithExpectations(f *nonSurgeFixture, exp *workload.Expectations, pods []*corev1.Pod) (bool, error) {
	in := f.input()
	plan := fixture.SinglePodPlan(f.strategy, nil)
	deps := workload.Deps{Client: f.c, Recorder: record.NewFakeRecorder(32), Expectations: exp}
	return UpdateWithPods(context.Background(), deps, in, plan, plan.Instances[0], f.targetCR, f.targetSpec, pods)
}

// TestRecreateUpdate_ExpiredExpectationsReleaseTheDrain: Phase A issues
// its deletes only once the Instance's earlier creates and deletes have
// been observed, so an unobserved delete holds the drain. The expectation
// is not held forever: once it ages past its TTL the cache reads as
// satisfied and the next pass re-derives Phase A from the live pod set,
// deleting the old-incarnation pod it still finds. A Failed row that
// kept its recreate is restamped as a continuation first and then waits
// on, or is released by, the same expectation.
//
// Cells: instance/Update/Drain/timer.expectationsTTL/before, instance/Failed/Drain/timer.expectationsTTL/before
func TestRecreateUpdate_ExpiredExpectationsReleaseTheDrain(t *testing.T) {
	for _, tc := range []struct {
		name   string
		failed bool
	}{
		{"an in-flight recreate", false},
		{"a Failed row re-driven as a continuation", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seed := func(t *testing.T) (*nonSurgeFixture, *corev1.Pod) {
				t.Helper()
				f := recreateDrainInFlightFixture(t)
				if tc.failed {
					failedDrainContinuation(t, f)
				}
				old := fixture.PodAtRecreation(f.isvc, 0, 1, true /* ready */, false /* not serving */)
				old.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v1"}}
				if err := f.c.Create(context.Background(), old); err != nil {
					t.Fatalf("seed the old-incarnation pod: %v", err)
				}
				return f, old
			}
			check := func(t *testing.T, f *nonSurgeFixture, done bool, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("UpdateWithPods: %v", err)
				}
				if done {
					t.Errorf("done: got true want false (Phase A is not finished)")
				}
				s := fixture.StoredInstanceStatuses(f.c, f.isvc, workload.ComponentEngine)[0]
				if s.Phase != v1beta1.OMENativeInstanceUpdating || s.Operation == nil || s.Operation.Step != workload.UpdateStepDrain {
					t.Errorf("row: got phase %q op %+v want Updating on the Drain step", s.Phase, s.Operation)
				}
			}

			t.Run("an outstanding delete holds the drain", func(t *testing.T) {
				f, old := seed(t)
				exp, _ := outstandingDelete(f)
				done, err := runWithExpectations(f, exp, []*corev1.Pod{old})
				check(t, f, done, err)
				if sitePodGone(t, f.c, old) {
					t.Errorf("Phase A deleted %s while a delete of the Instance is still unobserved", old.Name)
				}
			})

			t.Run("an expired delete releases it", func(t *testing.T) {
				f, old := seed(t)
				exp, fc := outstandingDelete(f)
				fc.Step(3 * time.Minute)
				done, err := runWithExpectations(f, exp, []*corev1.Pod{old})
				check(t, f, done, err)
				if !sitePodGone(t, f.c, old) {
					t.Errorf("Phase A left %s standing after the unobserved delete aged past its TTL", old.Name)
				}
			})
		})
	}
}

// TestRecreateUpdate_RefusedStatusRestampLeavesTheRowAlone: the re-drive
// of a Failed row that kept its recreate begins with the status restamp.
// An apiserver that refuses that write - a 422 on the status object, or a
// shed request - ends the pass through the generic error path with the
// refusal wrapped: the row keeps its Failed phase and its kept operation,
// no pod of the ended attempt is touched, and the next pass tries again.
//
// Cells: instance/Failed/Drain/api.invalid/before, instance/Failed/Drain/api.throttled[TooManyRequests]/before
func TestRecreateUpdate_RefusedStatusRestampLeavesTheRowAlone(t *testing.T) {
	for _, tc := range []struct {
		name   string
		refuse error
		is     func(error) bool
	}{
		{"a 422 on the status write", apierrors.NewInvalid(schema.GroupKind{Group: "ome.io", Kind: "InferenceReplica"}, "llama-70b-engine", nil), apierrors.IsInvalid},
		{"a shed status write", apierrors.NewTooManyRequests("the apiserver is shedding load", 1), apierrors.IsTooManyRequests},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := recreateDrainInFlightFixture(t)
			failedDrainContinuation(t, f)
			pod := fixture.PodAtRecreation(f.isvc, 0, 2, true /* ready */, false /* not serving */)
			pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v2"}}
			if err := f.c.Create(context.Background(), pod); err != nil {
				t.Fatalf("seed the ended attempt's pod: %v", err)
			}
			in := f.input()
			in.MutateInstance = func(context.Context, int32, func(*workload.InstanceStatus) bool) error { return tc.refuse }
			plan := fixture.SinglePodPlan(f.strategy, nil)
			deps := workload.Deps{Client: f.c, Recorder: record.NewFakeRecorder(32)}

			done, err := UpdateWithPods(context.Background(), deps, in, plan, plan.Instances[0], f.targetCR, f.targetSpec, []*corev1.Pod{pod})
			if err == nil || !tc.is(err) {
				t.Fatalf("UpdateWithPods: got done=%v err=%v, want the refusal wrapped", done, err)
			}
			if done {
				t.Errorf("done: got true want false")
			}
			s := fixture.StoredInstanceStatuses(f.c, f.isvc, workload.ComponentEngine)[0]
			if s.Phase != v1beta1.OMENativeInstanceFailed || s.Incarnation != 2 || s.Operation == nil || s.Operation.Step != workload.UpdateStepDrain {
				t.Errorf("row: got phase %q incarnation %d op %+v want the Failed row with its kept recreate untouched", s.Phase, s.Incarnation, s.Operation)
			}
			if sitePodGone(t, f.c, pod) {
				t.Errorf("pod %s was touched although the restamp never landed", pod.Name)
			}
		})
	}
}

// TestRecreateUpdate_RowWithNoRunningRevisionNamesWhatItRebuilds: a Failed
// row that names no running revision has no source revision to move from,
// and its members still stand, so the fresh attempt opens as a recreate
// that deletes them first rather than as a Create. The operation's reason
// and the event then say in words what the rebuild follows: a failed
// create when the Instance never served, a set that never served when the
// Instance served once before. Neither reads an empty source revision.
//
// Cells: instance/Failed/timer.retryAt/before
func TestRecreateUpdate_RowWithNoRunningRevisionNamesWhatItRebuilds(t *testing.T) {
	servedOnce := metav1.NewTime(fixture.Epoch.Add(-time.Hour))
	tests := []struct {
		name       string
		strategy   workload.UpdateStrategyType
		readySince *metav1.Time
		wantCause  string
	}{
		{name: "never served, recreate strategy", strategy: workload.UpdateStrategyRecreatePod, wantCause: "rebuild after a failed create"},
		{name: "never served, surge strategy", strategy: workload.UpdateStrategySurgeThenDrain, wantCause: "rebuild after a failed create"},
		{name: "served once, names no revision now", strategy: workload.UpdateStrategyRecreatePod, readySince: &servedOnce, wantCause: "rebuild of a set that never served"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fixture.ResetExpectations(t)
			isvc, ir := fixture.ServiceWithReadyInstance("llama-70b", "prod", 1)
			ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceFailed
			ir.Status.InstanceStatuses[0].LastFailure = &v1beta1.InstanceTermination{Reason: "DeadlineExceeded"}
			// The member the failed attempt left behind: bound, never running.
			standing := fixture.PodAtRecreation(isvc, 0, 1, false, false)
			fixture.Pending(standing)
			c := fixture.FakeClient(t, isvc, ir, standing)
			targetSpec := fixture.PodSpecWithImage("llama:v1")
			target := fixture.EnsureTargetRevision(t, c, isvc, targetSpec)

			input := fixture.ReconcileInput(isvc, c, workload.ComponentEngine)
			input.ObservedState.InstanceStatuses[0].ReadySince = tc.readySince
			plan := fixture.SinglePodPlan(tc.strategy, nil)
			rec := record.NewFakeRecorder(16)
			deps := fixture.Deps(c)
			deps.Recorder = rec

			if _, err := UpdateWithPods(context.Background(), deps, input, plan, plan.Instances[0], target, targetSpec, []*corev1.Pod{standing}); err != nil {
				t.Fatalf("UpdateWithPods: %v", err)
			}

			want := tc.wantCause + " -> " + target.Name
			row := fixture.StoredInstanceStatuses(c, isvc, workload.ComponentEngine)[0]
			if row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationUpdate || row.Operation.Step != workload.UpdateStepDrain {
				t.Fatalf("operation: got %+v, want the recreate's Update/Drain", row.Operation)
			}
			if row.Phase != v1beta1.OMENativeInstanceUpdating {
				t.Fatalf("phase: got %q, want Updating", row.Phase)
			}
			if row.Operation.Reason != want {
				t.Errorf("Operation.Reason: got %q, want %q", row.Operation.Reason, want)
			}
			if events := drainEvents(rec); !anyContains(events, "recreate ("+want+",") {
				t.Errorf("RecreateUpdateStarted must say what the rebuild follows; got %v", events)
			}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(standing), &corev1.Pod{}); !apierrors.IsNotFound(err) {
				t.Errorf("the standing member must be deleted before the rebuild; get: %v", err)
			}
		})
	}
}

// A recreate update waits for the pod watch to observe the old pod's deletion.

// TestRecreateUpdate_TheRebuildWaitsForTheCountOfTheOldPodsEnd: a recreate
// roll deletes an Instance's old pod and creates a new pod under the same
// name. The pod watch counts each create and delete that OME sent when it
// sees the pod change. The roll waits for the count of every create and
// delete of the Instance before it creates the new pod. A pass that finds
// the old pod gone while its delete is uncounted creates nothing. The first
// pass after the count creates the pod.
//
// Cells: instance/Update/Drain/pod.deleted[source]/before
func TestRecreateUpdate_TheRebuildWaitsForTheCountOfTheOldPodsEnd(t *testing.T) {
	f := recreateDrainInFlightFixture(t)
	exp, _ := outstandingDelete(f)
	pods := func() int {
		t.Helper()
		list := &corev1.PodList{}
		if err := f.c.List(context.Background(), list, client.InNamespace(f.isvc.Namespace)); err != nil {
			t.Fatalf("list pods: %v", err)
		}
		return len(list.Items)
	}

	done, err := runWithExpectations(f, exp, nil)
	if err != nil {
		t.Fatalf("UpdateWithPods with the delete uncounted: %v", err)
	}
	if done {
		t.Errorf("done: got true want false (the rebuilt pod does not exist yet)")
	}
	if got := pods(); got != 0 {
		t.Fatalf("pods while the old pod's delete is uncounted: got %d want 0", got)
	}

	exp.ObservedDelete(f.isvc.Namespace, f.isvc.Name, workload.ComponentEngine, 0)
	if _, err := runWithExpectations(f, exp, nil); err != nil {
		t.Fatalf("UpdateWithPods after the count: %v", err)
	}
	if got := pods(); got != 1 {
		t.Fatalf("pods after the count: got %d want 1", got)
	}
}
