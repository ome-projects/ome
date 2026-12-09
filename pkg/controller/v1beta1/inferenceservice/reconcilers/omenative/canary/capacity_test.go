package canary

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// The count a canary sizes its steps against is the replica's own: its live
// spec.replicas when it carries one, else the Component's declared minimum,
// else its maximum; an undeclared Component is zero.
func TestDesiredReplicas(t *testing.T) {
	n := 4
	ext := &v1beta1.ComponentExtensionSpec{MinReplicas: &n, MaxReplicas: 6}
	if got := DesiredReplicas(ptr.To(int32(10)), ext); got != 10 {
		t.Fatalf("the live count wins → 10, got %d", got)
	}
	if got := DesiredReplicas(nil, ext); got != 4 {
		t.Fatalf("no live count → the declared minimum 4, got %d", got)
	}
	ext.MinReplicas = nil
	if got := DesiredReplicas(nil, ext); got != 6 {
		t.Fatalf("no minimum → the declared maximum 6, got %d", got)
	}
	if got := DesiredReplicas(nil, nil); got != 0 {
		t.Fatalf("an undeclared Component → 0, got %d", got)
	}
}

// freshStartFinalStep is an engine canary started again onto a fixed image after its
// first target stopped on an image that never started: the run toward the
// fixed revision is recorded, the canary sits at its final step with the first
// step's split still programmed, the capacity wait began longer ago than the
// plan's ready timeout, and the replica has rolled every Instance onto the
// fixed revision and promoted it. lagging is how many of those Instances'
// pods the pod view does not yet report Ready.
func freshStartFinalStep(t *testing.T, name string, lagging int) (*v1beta1.InferenceService, DispatchDeps) {
	t.Helper()
	ns := "default"
	const replicas = 8
	n := replicas
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 20 * time.Second}}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
	isvc := canaryISVC(steps, i32(60))
	isvc.Namespace, isvc.Name = ns, name
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n, MaxReplicas: replicas}}
	isvc.Spec.Rollout.Groups[0].Canary.ReadyTimeout = &metav1.Duration{Duration: 90 * time.Second}
	pinActiveRun(isvc)
	isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: "fixed", StableRevision: "old"},
	}
	isvc.Status.Rollout.LastRun = &v1beta1.RolloutRunRecord{
		Outcome:         v1beta1.RolloutRunSuperseded,
		TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "broken", StableRevision: "old"}},
	}
	g := rollout.CanaryGroup(isvc, rollout.Policies{})
	start := time.Unix(1000, 0)
	rollout.SetCanaryStatusFor(&isvc.Status, v1beta1.EngineComponent, &v1beta1.CanaryStatus{
		TargetID:              activeCanaryTargetID(isvc, g),
		CanaryRevisionHash:    "fixed",
		StableRevisionHash:    "old",
		CurrentStep:           1,
		StepEnteredTime:       &metav1.Time{Time: start},
		CapacityWaitSince:     &metav1.Time{Time: start.Add(10 * time.Second)},
		ObservedTrafficWeight: 50,
	})
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhasePending)
	setTraffic(isvc, v1beta1.EngineComponent, coordination.BuildTrafficTargets(isvc.Name, v1beta1.EngineComponent,
		canaryWeights("fixed", "old", "", "", 50)))

	engineIR := ir(ns, isvc.Name, v1beta1.EngineComponent, "fixed")
	engineIR.Status.CurrentRevision = engineIR.Status.UpdateRevision
	engineIR.Spec.Replicas = ptr.To(int32(replicas))
	objs := []client.Object{isvc, engineIR,
		canaryControllerRevision(ns, isvc.Name, "engine", "old", 1),
		canaryControllerRevision(ns, isvc.Name, "engine", "broken", 2),
		canaryControllerRevision(ns, isvc.Name, "engine", "fixed", 3),
	}
	for i := 0; i < replicas; i++ {
		row := v1beta1.OMENativeInstanceStatus{
			Index: int32(i), Phase: v1beta1.OMENativeInstanceReady,
			RunningRevision: engineIR.Status.UpdateRevision, PodCount: 1, ServingPodCount: 1, AvailablePodCount: 1,
		}
		// The Instances the first target surged keep its failure on record
		// and serve from the surge pod's slot (index 1).
		ordinal := "0"
		if i >= replicas/2 {
			ordinal = "1"
			row.LastFailure = &v1beta1.InstanceTermination{PodName: fmt.Sprintf("%s-engine-%d-default-1", isvc.Name, i), Reason: "ErrImagePull"}
		}
		engineIR.Status.InstanceStatuses = append(engineIR.Status.InstanceStatuses, row)
		pod := canaryRunnerPod(ns, isvc.Name, "engine", "fixed", fmt.Sprintf("%s-engine-%d-default-%s", isvc.Name, i, ordinal), v1beta1.RunnerNameDefault, ordinal)
		pod.Labels[query.LabelInstanceIdx] = strconv.Itoa(i)
		if i < lagging {
			pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		}
		objs = append(objs, pod)
	}
	c := fakeclient.New(t, fakeclient.WithObjects(objs...))
	deps := DispatchDeps{
		Client: c, Reader: c, ISVC: isvc, ComponentRunnerPorts: canaryRunnerPorts(), Group: g,
		Requeue: reconcileRequeue, ParkedRequeue: failedRequeue, Now: start.Add(2 * time.Minute),
	}
	return isvc, deps
}

// expectFinalStepCutover asserts one pass moved the final step's traffic
// onto the canary revision without stopping, and that the drain window then
// completes the canary.
func expectFinalStepCutover(t *testing.T, isvc *v1beta1.InferenceService, deps DispatchDeps) {
	t.Helper()
	ctx := context.Background()
	if _, err := Dispatch(ctx, deps); err != nil {
		t.Fatalf("Dispatch (final step): %v", err)
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.Failed != nil {
		t.Fatalf("a replica serving every Instance on the canary revision must not stop, got %+v", cs.Failed)
	}
	if got := phaseOf(isvc); got != v1beta1.RolloutPhasePromoting {
		t.Fatalf("the final step must shift traffic onto the canary revision, got phase %q", got)
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "fixed")
	if cs.ObservedTrafficWeight != 100 || cs.CurrentStep != 1 {
		t.Fatalf("100%% must be programmed at the final step, got %+v", cs)
	}
	deps.Now = deps.Now.Add(61 * time.Second)
	out, err := Dispatch(ctx, deps)
	if err != nil {
		t.Fatalf("Dispatch (drain elapsed): %v", err)
	}
	if got := phaseOf(isvc); got != v1beta1.RolloutPhaseStable {
		t.Fatalf("the elapsed drain window must complete the canary, got %q", got)
	}
	// The run layer closes the run only on a pass that reads this
	// completion, and the service's own status write wakes nothing.
	if out.RequeueAfter != reconcileRequeue {
		t.Fatalf("the completing pass must come back at the step cadence so the run can close, got %+v", out)
	}
}

// A pod Ready on the canary revision one workload reconcile before the
// replica publishes its row is not capacity yet. The pass does not wait on a
// pod event that already came: it comes back at the step cadence, and the
// replica's row write re-enqueues the service sooner than that.
// Cells: canary/Staging/capacity.reached[primary]/before
func TestDispatch_RowsOnePassBehindReadyPodsWakeAtTheStepCadence(t *testing.T) {
	ns, name := "default", "rows-behind"
	n4 := 4
	isvc := canaryISVC(twoStep(), nil)
	isvc.Namespace, isvc.Name = ns, name
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n4}}
	pinActiveRun(isvc)
	isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
	}
	engineIR := ir(ns, name, v1beta1.EngineComponent, "new")
	engineIR.Status.CurrentRevision = name + "-engine-old"
	engineIR.Spec.Replicas = ptr.To(int32(4))
	// The replica's account still has every Instance on the stable revision
	// while two pods already serve the canary revision.
	for i := int32(0); i < 4; i++ {
		engineIR.Status.InstanceStatuses = append(engineIR.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: i, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: name + "-engine-old",
			PodCount: 1, ServingPodCount: 1, AvailablePodCount: 1,
		})
	}
	objs := []client.Object{isvc, engineIR,
		canaryPod(ns, name, "engine", "old", name+"-engine-0"),
		canaryPod(ns, name, "engine", "old", name+"-engine-1"),
		canaryPod(ns, name, "engine", "new", name+"-engine-2"),
		canaryPod(ns, name, "engine", "new", name+"-engine-3"),
		canaryControllerRevision(ns, name, "engine", "old", 1),
		canaryControllerRevision(ns, name, "engine", "new", 2),
	}
	c := fakeclient.New(t, fakeclient.WithObjects(objs...))
	deps := DispatchDeps{
		Client: c, Reader: c, ISVC: isvc, ComponentRunnerPorts: canaryRunnerPorts(), Group: rollout.CanaryGroup(isvc, rollout.Policies{}),
		Requeue: reconcileRequeue, ParkedRequeue: failedRequeue, Now: time.Unix(1000, 0),
	}
	ctx := context.Background()
	out, err := Dispatch(ctx, deps)
	if err != nil {
		t.Fatalf("Dispatch (rows behind): %v", err)
	}
	if got := phaseOf(isvc); got != v1beta1.RolloutPhasePending {
		t.Fatalf("rows the replica has not published are not capacity, got phase %q", got)
	}
	if out.RequeueAfter != reconcileRequeue {
		t.Fatalf("a gate short on unpublished rows must come back at the step cadence, got %+v", out)
	}

	// The replica publishes the rows one pass later: the step serves.
	syncInstanceRows(t, c, isvc, v1beta1.EngineComponent)
	if _, err := Dispatch(ctx, deps); err != nil {
		t.Fatalf("Dispatch (rows published): %v", err)
	}
	if got := phaseOf(isvc); got != v1beta1.RolloutPhasePaused {
		t.Fatalf("the published rows fill the step, got phase %q", got)
	}
}

// A canary at its final step whose replica has rolled every Instance onto
// the canary revision and promoted it is at capacity: the step's gate passes
// and the final traffic write lands, however long the capacity wait ran
// before the fleet finished rolling. A capacity timeout is a verdict on
// capacity that never arrived, never on capacity that is serving.
// Cells: canary/Staging/Final/capacity.reached[primary]/before
func TestDispatch_FullyRolledReplicaCutsOverAtTheFinalStep(t *testing.T) {
	isvc, deps := freshStartFinalStep(t, "again", 0)
	expectFinalStepCutover(t, isvc, deps)
}

// The replica's account of its Instances is the final step's capacity: with
// every Instance serving on the canary revision, a pod view that has not yet
// folded the last surge pods' readiness gates neither holds the step nor
// spends the capacity budget on capacity that is already serving.
// Cells: canary/Staging/Final/capacity.reached[primary]/before, canary/Staging/Final/timer.readyTimeout[clocked]/before
func TestDispatch_FinalStepCountsServingInstancesOverALaggingPodView(t *testing.T) {
	isvc, deps := freshStartFinalStep(t, "again-lag", 2)
	expectFinalStepCutover(t, isvc, deps)
}

// finishedUnit is a completed canary whose run has closed, as the controller
// leaves it: the done sentinel, phase Stable, traffic on the canary revision
// and no pre-canary identity.
func finishedUnit(t *testing.T, name string) (*v1beta1.InferenceService, DispatchDeps) {
	t.Helper()
	isvc, deps := freshStartFinalStep(t, name, 0)
	expectFinalStepCutover(t, isvc, deps)
	isvc.Status.Rollout.LastRun = &v1beta1.RolloutRunRecord{
		Outcome:         v1beta1.RolloutRunCompleted,
		TargetRevisions: isvc.Status.Rollout.ActiveRun.TargetRevisions,
	}
	isvc.Status.Rollout.ActiveRun = nil
	deps.Now = deps.Now.Add(time.Minute)
	return isvc, deps
}

// expectFinishedUnitUntouched asserts a pass over a finished unit left it
// finished: the done sentinel, no pre-canary identity, phase Stable, all
// traffic on the canary revision, and nothing more asked of the controller.
func expectFinishedUnitUntouched(t *testing.T, isvc *v1beta1.InferenceService, out Outcome) {
	t.Helper()
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 2 || cs.StableRevisionHash != "" || cs.RolledBackRevisionHash != "" {
		t.Fatalf("a finished unit keeps the done sentinel and no pre-canary identity, got %+v", cs)
	}
	if got := phaseOf(isvc); got != v1beta1.RolloutPhaseStable {
		t.Fatalf("a finished unit keeps reading Stable, got %q", got)
	}
	expectSoleTarget(t, isvc, v1beta1.EngineComponent, "fixed")
	if out.RequeueAfter != 0 || out.Requeue {
		t.Fatalf("a finished unit asks for nothing more, got %+v", out)
	}
}

// A negative step written by hand into a finished unit's record is read back
// as the done sentinel on the next pass: nothing re-runs, the stable identity
// stays dropped and the pass asks for nothing more.
// Cells: canary/Done/record.legacy[negativeStep]/before
func TestDispatch_FinishedUnitReadsANegativeStepBackAsTheSentinel(t *testing.T) {
	isvc, deps := finishedUnit(t, "again-neg")
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CurrentStep = -1
	out, err := Dispatch(context.Background(), deps)
	if err != nil {
		t.Fatalf("Dispatch (negative step written): %v", err)
	}
	expectFinishedUnitUntouched(t, isvc, out)
}

// A stable identity equal to the canary hash written by hand into a finished
// unit's record is dropped again on the next pass, with no second completion:
// the record reads finished and the pass asks for nothing more.
// Cells: canary/Done/record.legacy[stableEqualsCanary]/before
func TestDispatch_FinishedUnitDropsAWrittenStableIdentity(t *testing.T) {
	isvc, deps := finishedUnit(t, "again-ident")
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).StableRevisionHash = "fixed"
	before := isvc.Status.Components[v1beta1.EngineComponent].PreviousRolledoutRevision
	out, err := Dispatch(context.Background(), deps)
	if err != nil {
		t.Fatalf("Dispatch (identity written): %v", err)
	}
	expectFinishedUnitUntouched(t, isvc, out)
	if got := isvc.Status.Components[v1beta1.EngineComponent].PreviousRolledoutRevision; got != before {
		t.Fatalf("a written identity must not record a second promotion, got %q after %q", got, before)
	}
}

// The step sets the replica counts, traffic shares and progress reported for a unit.

func TestResolveStepNewCount(t *testing.T) {
	cases := []struct {
		name    string
		step    v1beta1.RolloutGroupStep
		desired int32
		wantNew int32
	}{
		{"10pct", v1beta1.RolloutGroupStep{Capacity: intstr.FromString("10%")}, 10, 1},
		{"100pct", v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%")}, 4, 4},
		{"absolute-new", v1beta1.RolloutGroupStep{Capacity: intstr.FromInt(2)}, 10, 2},
		{"25pct-ceil", v1beta1.RolloutGroupStep{Capacity: intstr.FromString("25%")}, 4, 1},
		{"10pct-of-4-ceils-to-1", v1beta1.RolloutGroupStep{Capacity: intstr.FromString("10%")}, 4, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveStepNewCount(tc.step, tc.desired); got != tc.wantNew {
				t.Fatalf("resolveStepNewCount(%+v, %d) = %d, want %d", tc.step, tc.desired, got, tc.wantNew)
			}
		})
	}
}

// partitionForNewCount maps a desired new-revision count to the StatefulSet-style
// RollingUpdate.Partition the workload reconcile honors (instances with index <
// Partition are held on the old revision).
func TestPartitionForNewCount(t *testing.T) {
	if got := partitionForNewCount(10, 1); got != 9 {
		t.Fatalf("partition for 1 new of 10 = %d, want 9", got)
	}
	if got := partitionForNewCount(4, 4); got != 0 {
		t.Fatalf("partition for full roll = %d, want 0", got)
	}
	if got := partitionForNewCount(4, 7); got != 0 {
		t.Fatalf("partition clamps at 0 when newCount>desired, got %d", got)
	}
}

// A step can prepare instances before sending them traffic.

// A step at 0% traffic whose canary capacity is Ready is the capacity-ahead
// warm-up: the canary is validated in-cluster before it takes traffic. It is
// an ordinary canary step, Paused while its gate holds, with the
// stable revision still the only routed target; it has no phase of its own.
func TestReconcile_CapacityAheadStepIsAPausedStep(t *testing.T) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("100%"), Traffic: 0, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
	isvc := canaryISVC(steps, nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash: "new",
		StableRevisionHash: "old",
		StepEnteredTime:    &metav1.Time{Time: time.Unix(1000, 0)},
	}
	res, err := Reconcile(context.Background(), baseInputs(isvc, map[string]int32{"new": 4, "old": 4}))
	if err != nil {
		t.Fatal(err)
	}
	// The step stages its capacity on every instance but the held stable one:
	// the stable revision keeps its last instance (the serving minimum) while it
	// still carries traffic, so 100% capacity on 4 instances is partition 1.
	if !res.Active || res.Partition != 1 {
		t.Fatalf("a Ready capacity-ahead step is an active step staged on all but the held stable instance, got %+v", res)
	}
	if got := phaseOf(isvc); got != v1beta1.RolloutPhasePaused {
		t.Fatalf("phase = %q, want Paused: the 0%% step holds at its manual gate like any other step", got)
	}
	cs := isvc.Status.Canary
	if cs.CurrentStep != 0 || cs.ObservedTrafficWeight != 0 {
		t.Fatalf("status = %+v, want step 0 programmed at 0%%", cs)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
}

// Ready instances extend the time allowed to reach the required capacity.

func TestCapacityGateExpired_RunsFromTheLaterOfTheWaitsStartAndTheLastProgress(t *testing.T) {
	start := time.Unix(1000, 0)
	timeout := 90 * time.Second
	waiting := &v1beta1.CanaryStatus{CapacityWaitSince: &metav1.Time{Time: start}}
	progress := func(offset time.Duration) *v1beta1.CanaryStatus {
		cs := waiting.DeepCopy()
		cs.CapacityProgress = &v1beta1.CanaryCapacityProgress{LastReadyTime: metav1.NewTime(start.Add(offset))}
		return cs
	}
	for _, tc := range []struct {
		name    string
		cs      *v1beta1.CanaryStatus
		timeout time.Duration
		elapsed time.Duration
		expired bool
	}{
		{"before the first start", waiting, timeout, timeout - time.Second, false},
		{"blocked first start reaches the deadline", waiting, timeout, timeout, true},
		{"just before the renewed deadline", progress(time.Minute), timeout, 149 * time.Second, false},
		{"at the renewed deadline", progress(time.Minute), timeout, 150 * time.Second, true},
		{"after the renewed deadline", progress(time.Minute), timeout, 151 * time.Second, true},
		{"a fresh wait after a pause", progress(-time.Minute), timeout, timeout, true},
		{"no wait recorded", &v1beta1.CanaryStatus{}, timeout, time.Hour, false},
		{"no timeout configured", waiting, 0, time.Hour, false},
		{"nil status", nil, timeout, time.Hour, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := capacityGateExpired(tc.cs, tc.timeout, start.Add(tc.elapsed)); got != tc.expired {
				t.Fatalf("expired at %s = %t, want %t", tc.elapsed, got, tc.expired)
			}
		})
	}
}

func TestCapacityProgressCountsEachServingInstanceOnce(t *testing.T) {
	base := time.Unix(1000, 0)
	at := func(s int) *metav1.Time { return &metav1.Time{Time: base.Add(time.Duration(s) * time.Second)} }
	row := func(index int32, revision string, serving, available int32, since *metav1.Time) v1beta1.OMENativeInstanceStatus {
		return v1beta1.OMENativeInstanceStatus{
			Index: index, RunningRevision: revision, PodCount: 2, ServingPodCount: serving,
			AvailablePodCount: available, ReadySince: since,
		}
	}
	observed := observedCanaryRevisions{
		fromIR: true, targetHash: "target", runners: gateRunners(2), minReadySeconds: 1,
		rows: []v1beta1.OMENativeInstanceStatus{
			row(7, "svc-engine-stable", 2, 2, at(21)),
			row(6, "svc-engine-target", 1, 1, at(22)),
			row(5, "svc-engine-target", 2, 1, at(23)),
			row(4, "svc-engine-target", 2, 2, nil),
			row(2, "svc-engine-target", 2, 2, &metav1.Time{}),
			row(3, "svc-engine-target", 2, 2, at(20)),
		},
	}
	cs := &v1beta1.CanaryStatus{CapacityWaitSince: at(0)}
	observed.recordServingInstances(cs, v1beta1.EngineComponent)
	if p := cs.CapacityProgress; p == nil || !p.LastReadyTime.Equal(at(20)) || !slices.Equal(p.ServedInstances[v1beta1.EngineComponent], []v1beta1.CanaryInstanceRange{{First: 3, Last: 3}}) {
		t.Fatalf("only engine 3 served its target with both pods available: %+v", p)
	}
	wire, err := json.Marshal(cs)
	if err != nil {
		t.Fatal(err)
	}
	cs = &v1beta1.CanaryStatus{}
	if err := json.Unmarshal(wire, cs); err != nil {
		t.Fatal(err)
	}
	observed.rows = nil
	observed.recordServingInstances(cs, v1beta1.EngineComponent)
	observed.rows = []v1beta1.OMENativeInstanceStatus{row(3, "svc-engine-target", 2, 2, at(80))}
	observed.recordServingInstances(cs, v1beta1.EngineComponent)
	if start := cs.CapacityTimeoutStart(); !start.Equal(at(20)) {
		t.Fatalf("rebuilding engine 3 moved its first service from %s to %v", at(20), start)
	}
	observed.rows = []v1beta1.OMENativeInstanceStatus{row(2, "svc-engine-target", 2, 2, at(70))}
	observed.recordServingInstances(cs, v1beta1.EngineComponent)
	if p := cs.CapacityProgress; !p.LastReadyTime.Equal(at(70)) || !slices.Equal(p.ServedInstances[v1beta1.EngineComponent], []v1beta1.CanaryInstanceRange{{First: 2, Last: 3}}) {
		t.Fatalf("engine 2 first served while engine 3 was absent: %+v", p)
	}
	observed.rows = []v1beta1.OMENativeInstanceStatus{row(3, "svc-decoder-target", 2, 2, at(85))}
	observed.recordServingInstances(cs, v1beta1.DecoderComponent)
	if start := cs.CapacityTimeoutStart(); !start.Equal(at(85)) {
		t.Fatalf("decoder 3 first served at %s, got %v", at(85), start)
	}
}

func TestCapacityProgressJoinsRangesWhenTheMissingInstanceServes(t *testing.T) {
	var seen []v1beta1.CanaryInstanceRange
	for _, index := range []int32{0, 5, 4, 1, 2, 3} {
		var added bool
		if seen, added = includeServingIndex(seen, index); !added {
			t.Fatalf("index %d first served but was already in %v", index, seen)
		}
	}
	want := []v1beta1.CanaryInstanceRange{{First: 0, Last: 5}}
	if seen, added := includeServingIndex(seen, 3); added || !slices.Equal(seen, want) {
		t.Fatalf("rebuilding index 3 gave %v, want %v", seen, want)
	}
}

func TestCapacityProgressUsesEachComponentsCanaryRevision(t *testing.T) {
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	run := &v1beta1.RolloutRun{TargetRevisions: []v1beta1.RolloutRunTarget{
		{Component: engine, StableRevision: "engine-old", Revision: "engine-new"},
		{Component: decoder, StableRevision: "decoder-old", Revision: "decoder-old"},
	}}
	isvc := &v1beta1.InferenceService{}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: run}
	cs := &v1beta1.CanaryStatus{StableRevisionHash: "engine-old", CanaryRevisionHash: "engine-new"}
	for _, tc := range []struct {
		name      string
		component v1beta1.ComponentType
		target    string
		want      bool
	}{
		{"new engine", engine, "engine-new", true},
		{"stale engine revision", engine, "engine-old", false},
		{"unaccepted engine revision", engine, "engine-next", false},
		{"unchanged decoder", decoder, "decoder-old", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := observedCanaryRevisions{targetHash: tc.target}
			if got := r.tracksCapacityTarget(isvc, cs, tc.component, engine); got != tc.want {
				t.Fatalf("counting %s at %s = %t, want %t", tc.component, tc.target, got, tc.want)
			}
		})
	}
	run.TargetRevisions[1].StableRevision = ""
	r := observedCanaryRevisions{currentHash: "decoder-old", targetHash: "decoder-old"}
	if r.tracksCapacityTarget(isvc, cs, decoder, engine) {
		t.Fatal("the replica still serves the same decoder version when the run omits its stable version")
	}
	run.TargetRevisions = nil
	r = observedCanaryRevisions{currentHash: "engine-new", targetHash: "engine-new"}
	if !r.tracksCapacityTarget(isvc, cs, engine, engine) {
		t.Fatal("the canary record identifies the new engine version when the run omits its targets")
	}
	r.currentHash, r.targetHash = "decoder-old", "decoder-old"
	if r.tracksCapacityTarget(isvc, cs, decoder, engine) {
		t.Fatal("the decoder still serves its stable version")
	}
	r.targetHash = "decoder-new"
	if !r.tracksCapacityTarget(isvc, cs, decoder, engine) {
		t.Fatal("the replica identifies the decoder's new version")
	}
}

func TestCanaryCapacityDeadline_RecreatingPodsBeforeAnyInstanceServesStillTimesOut(t *testing.T) {
	w := newDeadlineWorld(t, deadlineConfigFor(deadlineShapes[0], deadlineGangs[0], v1beta1.UpdateStrategyRecreatePod, "four-timed", deadlineCaseTimeout, deadlineTimings[0]), canaryScheme(t))
	st := w.initial()
	for i := range st.members {
		w.takeCapacity(st, i)
	}
	w.settle(st)
	opened := st.now
	for _, elapsed := range []time.Duration{30 * time.Second, 60 * time.Second, deadlineCaseTimeout - time.Second, deadlineCaseTimeout} {
		st.now = opened.Add(elapsed)
		created := 0
		for _, member := range st.members {
			for i := range member.rows {
				r := &member.rows[i]
				if r.inFlight() {
					r.createdAt = st.now
					created++
				}
			}
		}
		if created == 0 {
			t.Fatal("the blocked rollout needs at least one replacement pod")
		}
		w.settle(st)
		reason := w.stopReason(st)
		if elapsed < deadlineCaseTimeout && reason != "" {
			t.Fatalf("blocked first start stopped at %s with %s", elapsed, reason)
		}
		if elapsed == deadlineCaseTimeout && reason != v1beta1.CanaryFailureCapacityTimeout {
			t.Fatalf("repeated creation kept the first step open at %s: %s", elapsed, w.describe(st))
		}
	}
}
