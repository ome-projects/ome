package canary

import (
	"testing"

	"k8s.io/client-go/tools/record"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/rollout"
)

// One of two engines serves version 2. When no version 1 pod serves,
// the first step sends all traffic to version 2 and warns once.
func TestFirstSplit_StableGoneAtOpenWarnsOnce(t *testing.T) {
	isvc := canaryISVC(fourSteps(), nil)
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
	)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 0})
	in.DesiredReplicas = 2
	in.TargetID = "t1"
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec

	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 100, latest: true},
	})
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "Warning", "engine canary step 0",
		"no pod serves engine stable revision old, so its 90% share of the traffic goes to engine revision new (1 pod serving)",
		"the traffic returns to a stable revision when a pod of it serves again")

	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 100, latest: true},
	})
	expectNoEvents(t, rec)
}

func TestFirstSplit_IntermediateRevisionReturnsDuringTheSamePause(t *testing.T) {
	isvc := canaryISVC(fourSteps(), nil)
	runWithTargets(isvc, v1beta1.RolloutRunTarget{
		Component: v1beta1.EngineComponent, Revision: "v3", StableRevision: "old",
	})
	in := baseInputs(isvc, map[string]int32{"v3": 1})
	in.CanaryRevisionHash, in.TargetID, in.DesiredReplicas = "v3", "t3", 2
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec

	mustReconcile(t, isvc, in)
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "90% share of the traffic goes to engine revision v3")

	in.PerRevisionPods["v2"] = 1
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"v3": {percent: 10, latest: true},
		"v2": {percent: 90},
	})
	expectNoEvents(t, rec)

	delete(in.PerRevisionPods, "v2")
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"v3": {percent: 100, latest: true}})
	if events := eventsFrom(rec); len(events) != 0 {
		t.Fatalf("version 1 served no traffic between the two losses of version 2, got %v", events)
	}
}

func inheritedEngineRoute(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	t.Helper()
	isvc, in, rec := eightByEight(fourSteps(), map[string]int32{"new": 1})
	in.StablePairingProtocol = pdCanaryProtocol
	decoderOf(&in, 1, 7, true, nil)
	initialDecoder := in.Secondaries[v1beta1.DecoderComponent]
	initialDecoder.StablePairingProtocol = pdCanaryProtocol
	in.Secondaries[v1beta1.DecoderComponent] = initialDecoder
	mustReconcile(t, isvc, in)
	unitAllOnCanary(t, isvc)
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "90% share")

	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
		v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "decold", StableRevision: "decold"},
	)
	isvc.Status.Rollout.ActiveRun.RunID = "run-2"
	group := &isvc.Spec.Rollout.Groups[0]
	if err := BindRun(t.Context(), nil, isvc, group, RunOpen{}); err != nil {
		t.Fatal(err)
	}
	in.TargetID = activeCanaryTargetID(isvc, group)
	decoder := in.Secondaries[v1beta1.DecoderComponent]
	decoder.CanaryRevisionHash = "decold"
	decoder.CanaryPairingProtocol = decoder.StablePairingProtocol
	decoder.ReadyCanaryCapacity = 7
	in.Secondaries[v1beta1.DecoderComponent] = decoder
	return isvc, in, rec
}

func TestFirstSplit_TheEngineRouteComesFromThePreviousRun(t *testing.T) {
	t.Run("capacity ready", func(t *testing.T) {
		isvc, in, rec := inheritedEngineRoute(t)
		checkInheritedFirstSplit(t, isvc, in, rec)
	})
	t.Run("one of two required engines serves", func(t *testing.T) {
		isvc, in, rec := inheritedEngineRoute(t)
		in.DesiredReplicas = 20
		mustReconcile(t, isvc, in)
		expectStaging(t, isvc, len(fourSteps()))
		expectNoEvents(t, rec)
		in.PerRevisionPods["new"] = 2
		checkInheritedFirstSplit(t, isvc, in, rec)
	})
}

func checkInheritedFirstSplit(t *testing.T, isvc *v1beta1.InferenceService, in ReconcileInputs, rec *record.FakeRecorder) {
	t.Helper()
	mustReconcile(t, isvc, in)
	if cs := isvc.Status.Canary; cs == nil || cs.CurrentStep != 0 || cs.ObservedTrafficWeight != 10 || cs.TargetID != in.TargetID {
		t.Fatalf("expected the first 10 percent step on the fresh target, got %+v", cs)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true, protocol: pdCanaryProtocol}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, latest: true, protocol: pdCanaryProtocol}})
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "no pod serves engine stable revision old", "90% share")
	mustReconcile(t, isvc, in)
	expectNoEvents(t, rec)
}

func TestFirstSplit_AWaitCanAlreadyHaveReportedTheLoss(t *testing.T) {
	t.Run("capacity returns", func(t *testing.T) { checkWarningAfterWait(t, false) })
	t.Run("operator pauses and resumes", func(t *testing.T) { checkWarningAfterWait(t, true) })
	t.Run("the operator takes the push back", func(t *testing.T) { checkFirstSplitAfterWaitEnds(t, false) })
	t.Run("the operator removes the group", func(t *testing.T) { checkFirstSplitAfterWaitEnds(t, true) })
	t.Run("saved warning names with no canary record", func(t *testing.T) {
		isvc := canaryISVC(fourSteps(), nil)
		in := baseInputs(isvc, nil)
		in.DesiredReplicas = 20
		rec := record.NewFakeRecorder(16)
		in.Recorder = rec
		setFirstWaitWarnings(&isvc.Status, firstWaitKey(in.Component), string(in.Component))
		checkSplitWithLateStableRevision(t, isvc, in, rec)
	})
}

func checkWarningAfterWait(t *testing.T, pause bool) {
	t.Helper()
	isvc, in, rec := firstWaitWithAnEngineWarning(t)
	if pause {
		annotate(isvc, constants.PausedRolloutAnnotation, "true")
		mustReconcile(t, isvc, in)
		expectNoEvents(t, rec)
		delete(isvc.Annotations, constants.PausedRolloutAnnotation)
	}
	in.PerRevisionPods["new"] = 2
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true}})
	expectNoEvents(t, rec)
}

func firstWaitWithAnEngineWarning(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	t.Helper()
	isvc := canaryISVC(fourSteps(), nil)
	runWithTargets(isvc, v1beta1.RolloutRunTarget{
		Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old",
	})
	writeTraffic(isvc, v1beta1.EngineComponent, "new", "old", "", "", 0)
	in := baseInputs(isvc, map[string]int32{"new": 1})
	in.TargetID, in.DesiredReplicas = "t1", 20
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec

	mustReconcile(t, isvc, in)
	expectStaging(t, isvc, len(fourSteps()))
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "100% share")
	return isvc, in, rec
}

func checkFirstSplitAfterWaitEnds(t *testing.T, removeGroup bool) {
	t.Helper()
	isvc, in, rec := firstWaitWithAnEngineWarning(t)
	if removeGroup {
		plan := isvc.Spec.Rollout
		isvc.Spec.Rollout, isvc.Status.Rollout = nil, nil
		ReleaseUndeclaredUnits(isvc, rollout.Policies{})
		isvc.Spec.Rollout = plan
	} else {
		openFirstWaitTestRun(t, isvc, &in, "old", "old")
		mustReconcile(t, isvc, in)
		expectOneEvent(t, rec, EventReasonCanaryTargetReverted)
	}
	if rollout.CanaryStatusFor(&isvc.Status, in.Component) != nil {
		t.Fatal("the engine still has a canary")
	}
	if members, ok := isvc.Status.Annotations[firstWaitKey(in.Component)]; ok {
		t.Errorf("the canary ended with warning members %q still on the service", members)
	}
	checkSplitWithLateStableRevision(t, isvc, in, rec)
}

func checkSplitWithLateStableRevision(t *testing.T, isvc *v1beta1.InferenceService, in ReconcileInputs, rec *record.FakeRecorder) {
	t.Helper()
	openFirstWaitTestRun(t, isvc, &in, "third", "")
	if rollout.CanaryStatusFor(&isvc.Status, in.Component) != nil {
		t.Fatal("the run must wait for the replica to identify the stable revision")
	}
	in.StableRevisionHash = "old"
	in.PerRevisionPods = map[string]int32{"third": 2}
	mustReconcile(t, isvc, in)
	expectTargets(t, isvc, in.Component, map[string]trafficWant{"third": {percent: 100, latest: true}})
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "90% share of the traffic goes to engine revision third")
}

func openFirstWaitTestRun(t *testing.T, isvc *v1beta1.InferenceService, in *ReconcileInputs, target, stable string) {
	t.Helper()
	runWithTargets(isvc, v1beta1.RolloutRunTarget{Component: in.Component, Revision: target, StableRevision: stable})
	isvc.Status.Rollout.ActiveRun.RunID = "run-" + target
	group := &isvc.Spec.Rollout.Groups[0]
	if err := BindRun(t.Context(), nil, isvc, group, RunOpen{}); err != nil {
		t.Fatal(err)
	}
	in.TargetID = activeCanaryTargetID(isvc, group)
	in.CanaryRevisionHash, in.StableRevisionHash = target, stable
}
