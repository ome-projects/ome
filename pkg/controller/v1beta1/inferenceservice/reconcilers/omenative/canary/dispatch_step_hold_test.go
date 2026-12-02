package canary

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/rollout"
)

// Seven engines serve version 1 while the eighth waits for its ConfigMap key.
func budgetHeldFixture(t *testing.T, now time.Time) (*v1beta1.InferenceService, *v1beta1.InferenceReplica, DispatchDeps, *record.FakeRecorder) {
	t.Helper()
	ns, name := "default", "budget-held"
	n8 := 8
	pause := &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 20 * time.Second}}
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("10%"), Traffic: 10, Pause: pause},
		{Capacity: intstr.FromString("30%"), Traffic: 30, Pause: pause},
		{Capacity: intstr.FromString("60%"), Traffic: 60, Pause: pause},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
	isvc := canaryISVC(steps, nil)
	isvc.Spec.Rollout.Groups[0].Canary.ReadyTimeout = &metav1.Duration{Duration: 90 * time.Second}
	isvc.Namespace, isvc.Name = ns, name
	writeTraffic(isvc, v1beta1.EngineComponent, "new", "old", "", "", 0)
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n8}}
	runWithTargets(isvc, v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"})
	engineIR := ir(ns, name, v1beta1.EngineComponent, "new")
	engineIR.Status.CurrentRevision = name + "-engine-old"
	engineIR.Spec.Replicas = ptr.To(int32(8))
	engineIR.Status.RolloutHold = &v1beta1.RolloutHold{
		Gate:   v1beta1.RolloutHoldGateBudget,
		Reason: "per-Component unavailability budget 1 exhausted (would become 2)",
		Target: name + "-engine-new",
		Since:  metav1.NewTime(now),
	}
	engineIR.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: name + "-engine-old", PodCount: 1,
		LastFailure: &v1beta1.InstanceTermination{
			PodName: name + "-engine-0", ContainerName: "runner", Reason: "CreateContainerConfigError",
			Message: "couldn't find key value in ConfigMap default/budget-held-config", Time: metav1.NewTime(now),
		},
	}}
	objs := []runtime.Object{isvc, engineIR,
		canaryControllerRevision(ns, name, "engine", "old", 1),
		canaryControllerRevision(ns, name, "engine", "new", 2),
	}
	waiting := canaryPod(ns, name, "engine", "old", name+"-engine-0")
	waiting.Status.Phase = corev1.PodPending
	waiting.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	waiting.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "runner", State: corev1.ContainerState{
		Waiting: &corev1.ContainerStateWaiting{Reason: "CreateContainerConfigError", Message: "couldn't find key value in ConfigMap default/budget-held-config"},
	}}}
	objs = append(objs, waiting)
	for i := int32(1); i < 8; i++ {
		engineIR.Status.InstanceStatuses = append(engineIR.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: i, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: name + "-engine-old",
			PodCount: 1, ServingPodCount: 1, AvailablePodCount: 1,
		})
		objs = append(objs, canaryPod(ns, name, "engine", "old", name+"-engine-"+strconv.Itoa(int(i))))
	}
	c := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithStatusSubresource(&v1beta1.InferenceReplica{}).WithRuntimeObjects(objs...).Build()
	rec := record.NewFakeRecorder(16)
	deps := DispatchDeps{
		Client: c, Reader: c, Recorder: rec, ISVC: isvc, ComponentRunnerPorts: canaryRunnerPorts(), Group: rollout.CanaryGroup(isvc, rollout.Policies{}),
		Requeue: reconcileRequeue, Now: now,
	}
	return isvc, engineIR, deps, rec
}

func eventsWithReason(events []string, reason string) []string {
	var matches []string
	for _, event := range events {
		if strings.Contains(event, " "+reason+" ") {
			matches = append(matches, event)
		}
	}
	return matches
}

func TestDispatch_StepHeldBehindTheBudgetNamesTheBudgetAndTheDownInstanceOnce(t *testing.T) {
	now := time.Unix(1000, 0)
	isvc, _, deps, rec := budgetHeldFixture(t, now)
	ctx := context.Background()
	if _, err := Dispatch(ctx, deps); err != nil {
		t.Fatalf("Dispatch (first pass): %v", err)
	}
	if got := phaseOf(isvc); got != v1beta1.RolloutPhasePending {
		t.Fatalf("the step waits for its capacity, got phase %q", got)
	}
	held := eventsWithReason(drainEvents(rec), EventReasonCanaryStepHeld)
	if len(held) != 1 || !strings.HasPrefix(held[0], "Warning ") {
		t.Fatalf("the pass that first reads the hold records CanaryStepHeld once, got %d: %q", len(held), held)
	}
	for _, want := range []string{"step 0", "budget 1 exhausted (would become 2)", "engine Instance 0 is down (Failed: CreateContainerConfigError: couldn't find key value in ConfigMap default/budget-held-config)", "ready timeout of 1m30s"} {
		if !strings.Contains(held[0], want) {
			t.Errorf("the hold event names %q; got %q", want, held[0])
		}
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.StepHold == nil || cs.StepHold.Gate != v1beta1.RolloutHoldGateBudget || cs.StepHold.Target != "budget-held-engine-new" || !cs.StepHold.Since.Time.Equal(now) {
		t.Fatalf("the record carries the hold as the Budget gate's on the canary revision since this pass, got %+v", cs.StepHold)
	}
	if !strings.Contains(held[0], cs.StepHold.Reason) {
		t.Fatalf("the event carries the record's text; event %q record %q", held[0], cs.StepHold.Reason)
	}

	deps.Now = now.Add(89 * time.Second)
	if _, err := Dispatch(ctx, deps); err != nil {
		t.Fatalf("Dispatch (second pass): %v", err)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePending || cs.Failed != nil {
		t.Fatalf("the step stopped before its readiness deadline: %+v", cs.Failed)
	}
	checkBudgetWaitTraffic(t, isvc)
	if again := eventsWithReason(drainEvents(rec), EventReasonCanaryStepHeld); len(again) != 0 {
		t.Fatalf("a later pass of the same wait records nothing more, got %q", again)
	}
	if !cs.StepHold.Since.Time.Equal(now) {
		t.Fatalf("the hold keeps the start of its first pass, got %v", cs.StepHold.Since)
	}

	deps.Now = now.Add(90 * time.Second)
	if _, err := Dispatch(ctx, deps); err != nil {
		t.Fatalf("Dispatch (past the ready timeout): %v", err)
	}
	if got := phaseOf(isvc); got != v1beta1.RolloutPhaseFailed {
		t.Fatalf("the ready timeout stops the unit, got phase %q", got)
	}
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout {
		t.Fatalf("the stop is CapacityTimeout, got %+v", cs.Failed)
	}
	checkBudgetWaitTraffic(t, isvc)
	if stop := eventsWithReason(drainEvents(rec), EventReasonCanaryRollHeld); len(stop) != 1 {
		t.Fatalf("the stop records CanaryRollHeld once, got %q", stop)
	}
	if cs.StepHold == nil {
		t.Fatal("the stop keeps the hold text as its explanation")
	}
}

func TestDispatch_StepHoldClearsWhenTheReplicaAdmitsTheStart(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recovered bool
	}{{"current run", false}, {"recovered run", true}} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(1000, 0)
			isvc, engineIR, deps, rec := budgetHeldFixture(t, now)
			ctx := context.Background()
			if _, err := Dispatch(ctx, deps); err != nil {
				t.Fatalf("Dispatch (held): %v", err)
			}
			if held := eventsWithReason(drainEvents(rec), EventReasonCanaryStepHeld); len(held) != 1 {
				t.Fatalf("the hold is recorded once, got %q", held)
			}
			live := &v1beta1.InferenceReplica{}
			if err := deps.Client.Get(ctx, client.ObjectKeyFromObject(engineIR), live); err != nil {
				t.Fatal(err)
			}
			live.Status.RolloutHold = nil
			live.Status.InstanceStatuses[7].Phase = v1beta1.OMENativeInstanceUpdating
			live.Status.InstanceStatuses[7].TargetRevision = engineIR.Status.UpdateRevision
			live.Status.InstanceStatuses[7].ServingPodCount = 0
			if err := deps.Client.Status().Update(ctx, live); err != nil {
				t.Fatal(err)
			}
			deps.Adopted = tc.recovered
			deps.Now = now.Add(10 * time.Second)
			if _, err := Dispatch(ctx, deps); err != nil {
				t.Fatalf("Dispatch (admitted): %v", err)
			}
			cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
			if cs.StepHold != nil || phaseOf(isvc) != v1beta1.RolloutPhasePending {
				t.Fatalf("the admitted start clears the hold while the step still waits, got hold %+v phase %q", cs.StepHold, phaseOf(isvc))
			}
			if events := eventsWithReason(drainEvents(rec), EventReasonCanaryStepHeld); len(events) != 0 {
				t.Fatalf("the clearing pass records nothing, got %q", events)
			}
		})
	}
}

func checkBudgetWaitTraffic(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	var stable int32
	for _, target := range isvc.Status.Components[v1beta1.EngineComponent].Traffic {
		if strings.HasSuffix(target.RevisionName, "-rev-old") {
			stable += target.Percent
		} else if target.Percent != 0 {
			t.Errorf("the held step sent %d percent to %s", target.Percent, target.RevisionName)
		}
	}
	if stable != 100 {
		t.Errorf("version 1 received %d percent during the wait", stable)
	}
}

// One dispatch pass over the held fixture after a caller edits the replica.
func dispatchAfterReplicaChange(t *testing.T, change func(*v1beta1.InferenceReplica)) (*v1beta1.InferenceService, *v1beta1.InferenceReplica, []string) {
	t.Helper()
	isvc, ir, deps, recorder := budgetHeldFixture(t, time.Unix(1000, 0))
	live := &v1beta1.InferenceReplica{}
	ctx := context.Background()
	if err := deps.Client.Get(ctx, client.ObjectKeyFromObject(ir), live); err != nil {
		t.Fatal(err)
	}
	change(live)
	if err := deps.Client.Status().Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	if _, err := Dispatch(ctx, deps); err != nil {
		t.Fatal(err)
	}
	return isvc, live, eventsWithReason(drainEvents(recorder), EventReasonCanaryStepHeld)
}

func TestBudgetHoldReadsOnlyTheHeldRevision(t *testing.T) {
	cases := map[string]func(*v1beta1.InferenceReplica){
		"old revision":      func(ir *v1beta1.InferenceReplica) { ir.Status.RolloutHold.Target = ir.Status.CurrentRevision },
		"another component": func(ir *v1beta1.InferenceReplica) { ir.Status.RolloutHold.Target = "budget-held-decoder-new" },
		"old observation":   func(ir *v1beta1.InferenceReplica) { ir.Status.ObservedGeneration-- },
		"another gate":      func(ir *v1beta1.InferenceReplica) { ir.Status.RolloutHold.Gate = v1beta1.RolloutHoldGateHeld },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			isvc, _, events := dispatchAfterReplicaChange(t, change)
			cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
			if cs != nil && cs.StepHold != nil {
				t.Errorf("the step credited an unrelated hold: %+v", cs.StepHold)
			}
			if len(events) != 0 {
				t.Errorf("the step warned about an unrelated hold: %v", events)
			}
		})
	}
}

// The budget explanation stays while the broken instance serves or updates.
func TestBudgetHoldKeepsTheReplicasReasonBesideServingRows(t *testing.T) {
	cases := map[string]func(*v1beta1.InferenceReplica){
		"serving": func(ir *v1beta1.InferenceReplica) { ir.Status.InstanceStatuses[0].ServingPodCount = 1 },
		"update in progress": func(ir *v1beta1.InferenceReplica) {
			ir.Status.InstanceStatuses[0].TargetRevision = ir.Status.UpdateRevision
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			isvc, live, events := dispatchAfterReplicaChange(t, change)
			cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
			if cs == nil || cs.StepHold == nil {
				t.Fatal("the step lost the replica's budget explanation")
			}
			h := cs.StepHold
			if h.Target != live.Status.RolloutHold.Target || !strings.Contains(h.Reason, live.Status.RolloutHold.Reason) || strings.Contains(h.Reason, " is down (") {
				t.Errorf("the step should report just the replica's reason for this target, got %+v", h)
			}
			if len(events) != 1 || !strings.Contains(events[0], h.Reason) {
				t.Errorf("the step should warn once with the same explanation, got %v", events)
			}
		})
	}
}

func TestBudgetWaitIncludesTheReplicasReasonWithoutExtraRowDetails(t *testing.T) {
	for _, tc := range []struct {
		name   string
		row    v1beta1.OMENativeInstanceStatus
		reason string
	}{
		{name: "starting after scale-up", row: v1beta1.OMENativeInstanceStatus{Phase: v1beta1.OMENativeInstanceCreating},
			reason: "per-Component unavailability budget 1 exhausted (would become 2); Instance 4 not serving"},
		{name: "serving again during the readiness window", row: v1beta1.OMENativeInstanceStatus{RunningRevision: "svc-engine-old", ServingPodCount: 1},
			reason: "Instance 0 not serving (ready again for less than the configured window)"},
		{name: "an update has started", row: v1beta1.OMENativeInstanceStatus{RunningRevision: "svc-engine-old", TargetRevision: "svc-engine-new"},
			reason: "per-Component unavailability budget 1 exhausted (would become 2)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := observedCanaryRevisions{statusFresh: true, rows: []v1beta1.OMENativeInstanceStatus{tc.row},
				hold: &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateBudget, Target: "svc-engine-new", Reason: tc.reason}}
			h := r.startHold("new")
			if h == nil || h.Target != r.hold.Target || h.Reason != tc.reason || len(h.Down) != 0 {
				t.Fatalf("expected the replica's reason on its target without an additional down instance, got %+v", h)
			}
		})
	}
}

func writeEngineBudget(t *testing.T, deps DispatchDeps, replica *v1beta1.InferenceReplica, limit int32) {
	t.Helper()
	strategy := &v1beta1.UpdateStrategy{
		Type:          v1beta1.UpdateStrategyRecreatePod,
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: ptr.To(intstr.FromInt32(limit))},
	}
	deps.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: strategy}
	replica.Spec.Lifecycle = deps.ISVC.Spec.Engine.Lifecycle.DeepCopy()
	replica.Generation++
	replica.Annotations = map[string]string{
		constants.InferenceReplicaTemplateHashAnnotationKey: v1beta1convert.TemplateHash(replica, replica.Spec.Runners),
	}
	if err := deps.Client.Update(t.Context(), replica); err != nil {
		t.Fatal(err)
	}
}

func TestDispatchWaitsForTheReplicaToReportANewBudget(t *testing.T) {
	isvc, replica, deps, recorder := budgetHeldFixture(t, time.Unix(1000, 0))
	if err := deps.Client.Get(t.Context(), client.ObjectKeyFromObject(replica), replica); err != nil {
		t.Fatal(err)
	}
	writeEngineBudget(t, deps, replica, 1)
	replica.Status.ObservedTemplateHash = replica.Annotations[constants.InferenceReplicaTemplateHashAnnotationKey]
	replica.Status.ObservedGeneration = replica.Generation
	if err := deps.Client.Status().Update(t.Context(), replica); err != nil {
		t.Fatal(err)
	}
	writeEngineBudget(t, deps, replica, 2)
	if _, err := Dispatch(t.Context(), deps); err != nil {
		t.Fatal(err)
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	warnings := eventsWithReason(drainEvents(recorder), EventReasonCanaryStepHeld)
	if cs == nil || cs.CapacityWaitSince == nil {
		t.Fatal("the step still needs a serving engine on the current template")
	}
	if cs.StepHold != nil || len(warnings) != 0 {
		t.Fatalf("the budget allows 2 engines down, got hold %+v and warnings %q", cs.StepHold, warnings)
	}
}
