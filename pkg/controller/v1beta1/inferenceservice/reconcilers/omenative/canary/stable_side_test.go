package canary

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/rollout"
)

// The stable side of a serving split on the reference shape: twelve
// prefill and eight decode Instances under a four-step timed canary at 10,
// 30, 60 and 100 percent. The first step stages two engines and one decoder
// and keeps ten engines and seven decoders on the stable revision; the
// second stages four and three and keeps eight and five.

func fourStepTimed(d time.Duration) []v1beta1.RolloutGroupStep {
	pause := &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: d}}
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("10%"), Traffic: 10, Pause: pause},
		{Capacity: intstr.FromString("30%"), Traffic: 30, Pause: pause},
		{Capacity: intstr.FromString("60%"), Traffic: 60, Pause: pause},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// twelveEightServing walks a twelve-engine, eight-decoder unit to its first
// split serving at 10 percent with every stable Instance Ready, recording
// events.
func twelveEightServing(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	t.Helper()
	isvc, in := pdUnit(fourStepTimed(20*time.Second), nil, map[string]int32{"new": 2, "old": 10})
	in.DesiredReplicas = 12
	decoderServes(&in, 1, 7, true)
	m := in.Secondaries[v1beta1.DecoderComponent]
	m.DesiredReplicas = 8
	in.Secondaries[v1beta1.DecoderComponent] = m
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec
	mustReconcile(t, isvc, in)
	if got := rollout.StateOf(rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent), phaseOf(isvc), 4); got != rollout.CanaryStateServing {
		t.Fatalf("the first step must serve, state %s", got)
	}
	drainEvents(rec)
	return isvc, in, rec
}

// Cells: canary/Serving/Timed/pod.stableGone[some]/before
func TestReconcile_StableSideShortIsToldOnTwelvePrefillAndEightDecode(t *testing.T) {
	isvc, in, rec := twelveEightServing(t)
	// One stable engine pod crash-loops and another is deleted: eight of the
	// ten the step keeps are Ready, so the two canary Instances are a fifth
	// of the Ready engine capacity under a 10 percent split.
	enginePods(&in, map[string]int32{"new": 2, "old": 8}, nil)
	mustReconcile(t, isvc, in)
	expectEvent(t, rec, EventReasonCanaryStableSideShort,
		"engine canary step 0: stable side short",
		"8 of 10 engine Instances Ready on stable revision old, canary share 20 percent above the split's 10 percent",
		"the canary revision carries more than its step until the stable side is whole again")
	if got := isvc.Status.Components[v1beta1.EngineComponent].Traffic; len(got) != 2 || got[0].Percent != 10 {
		t.Fatalf("the split keeps the step's weight, got %+v", got)
	}
}

// Cells: canary/Serving/Timed/pod.stableGone[some]/before, canary/Serving/Timed/pass.resync/before
func TestReconcile_StableSideShortIsToldOnceWhileTheDipStands(t *testing.T) {
	isvc, in, rec := twelveEightServing(t)
	enginePods(&in, map[string]int32{"new": 2, "old": 8}, nil)
	mustReconcile(t, isvc, in)
	expectEvent(t, rec, EventReasonCanaryStableSideShort, "8 of 10 engine Instances")
	// The dip stands: the next passes say nothing more.
	for i := 0; i < 3; i++ {
		in.Now = in.Now.Add(5 * time.Second)
		mustReconcile(t, isvc, in)
		expectNoEvent(t, rec, EventReasonCanaryStableSideShort)
	}
	// The deleted pod is rebuilt and the other serves again: the record
	// clears quietly, and a later dip is told again with its own numbers.
	enginePods(&in, map[string]int32{"new": 2, "old": 10}, nil)
	mustReconcile(t, isvc, in)
	expectNoEvent(t, rec, EventReasonCanaryStableSideShort)
	enginePods(&in, map[string]int32{"new": 2, "old": 9}, nil)
	mustReconcile(t, isvc, in)
	expectEvent(t, rec, EventReasonCanaryStableSideShort, "9 of 10 engine Instances Ready on stable revision old, canary share 18 percent above the split's 10 percent")
}

// Cells: canary/Serving/Timed/pass.resync/before
func TestReconcile_WholeStableSideTellsNothing(t *testing.T) {
	isvc, in, rec := twelveEightServing(t)
	for i := 0; i < 3; i++ {
		in.Now = in.Now.Add(5 * time.Second)
		mustReconcile(t, isvc, in)
	}
	expectNoEvent(t, rec, EventReasonCanaryStableSideShort)
}

// Cells: canary/Serving/Timed/pod.stableGone[some]/before
func TestReconcile_StableSideShortNamesEachShortMember(t *testing.T) {
	isvc, in, rec := twelveEightServing(t)
	// Both members dip at once: the message lists the engine, then the
	// decoder, each in its own numbers.
	enginePods(&in, map[string]int32{"new": 2, "old": 8}, nil)
	decoderServes(&in, 1, 6, true)
	m := in.Secondaries[v1beta1.DecoderComponent]
	m.DesiredReplicas = 8
	in.Secondaries[v1beta1.DecoderComponent] = m
	in.GroupTotalPerRevisionPods[v1beta1.EngineComponent] = in.PerRevisionPods
	mustReconcile(t, isvc, in)
	expectEvent(t, rec, EventReasonCanaryStableSideShort,
		"8 of 10 engine Instances Ready on stable revision old, canary share 20 percent above the split's 10 percent; "+
			"6 of 7 decoder Instances Ready on stable revision decold, canary share 14 percent above the split's 10 percent")
}

// Cells: canary/Serving/Timed/pod.stableGone[some]/before, canary/Serving/Timed/capacity.dropped[primary]/before
func TestReconcile_StableSideShortWithTheCanaryDownTellsNothing(t *testing.T) {
	isvc, in, rec := twelveEightServing(t)
	// Both canary engine pods are down beside the two stable ones: the
	// canary revision carries nothing, so the dip distorts no split and the
	// capacity gate's own hold speaks for the step.
	enginePods(&in, map[string]int32{"new": 0, "old": 8}, nil)
	mustReconcile(t, isvc, in)
	expectNoEvent(t, rec, EventReasonCanaryStableSideShort)
}

// Cells: canary/Serving/Timed/pod.stableGone[some]/before, canary/Serving/Timed/timer.pauseElapsed[elapsed]/before, canary/Staging/pass.resync/before, canary/Staging/capacity.reached[primary]/before
func TestReconcile_StableSideShortIsToldAgainWhenTheNextStepServes(t *testing.T) {
	isvc, in, rec := twelveEightServing(t)
	enginePods(&in, map[string]int32{"new": 2, "old": 8}, nil)
	mustReconcile(t, isvc, in)
	expectEvent(t, rec, EventReasonCanaryStableSideShort, "8 of 10 engine Instances")
	// The pause elapses with the dip standing: the record advances to the
	// second step, whose staging retires stable Instances by design, so the
	// staging reads no stable side and the record clears without a word.
	in.Now = in.Now.Add(20 * time.Second)
	mustReconcile(t, isvc, in)
	in.Now = in.Now.Add(5 * time.Second)
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if got := rollout.StateOf(cs, phaseOf(isvc), 4); got != rollout.CanaryStateStaging || cs.StableSideShortSince != nil {
		t.Fatalf("a staging keeps no short stable side, state %s, stableSideShortSince %v", got, cs.StableSideShortSince)
	}
	expectNoEvent(t, rec, EventReasonCanaryStableSideShort)
	// The second step's capacity is met on both members with the dip still
	// there: six of the eight engines the step keeps are Ready, so the 30
	// percent split serves with the four canary engines at 40 percent of
	// the Ready engine capacity, and the step says so once in its numbers.
	enginePods(&in, map[string]int32{"new": 4, "old": 6}, nil)
	in.ReadyCanaryInstances = nil
	decoderServes(&in, 3, 5, true)
	m := in.Secondaries[v1beta1.DecoderComponent]
	m.DesiredReplicas = 8
	in.Secondaries[v1beta1.DecoderComponent] = m
	in.GroupTotalPerRevisionPods[v1beta1.EngineComponent] = in.PerRevisionPods
	mustReconcile(t, isvc, in)
	expectEvent(t, rec, EventReasonCanaryStableSideShort,
		"engine canary step 1: stable side short",
		"6 of 8 engine Instances Ready on stable revision old, canary share 40 percent above the split's 30 percent")
	if got := isvc.Status.Components[v1beta1.EngineComponent].Traffic; len(got) != 2 || got[0].Percent != 30 {
		t.Fatalf("the split keeps the step's weight, got %+v", got)
	}
	in.Now = in.Now.Add(5 * time.Second)
	mustReconcile(t, isvc, in)
	expectNoEvent(t, rec, EventReasonCanaryStableSideShort)
}

// Cells: canary/Serving/Timed/pod.stableGone[last]/before
func TestReconcile_AStableSideWithNothingReadyIsGoneNotShort(t *testing.T) {
	isvc, in, rec := twelveEightServing(t)
	// Every stable engine pod is lost: the split itself moves onto the
	// canary revision, which is that loss's own reading, and the record
	// carries no short stable side.
	enginePods(&in, map[string]int32{"new": 2, "old": 0}, nil)
	mustReconcile(t, isvc, in)
	expectNoEvent(t, rec, EventReasonCanaryStableSideShort)
	if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs.StableSideShortSince != nil {
		t.Fatalf("a stable side with nothing Ready is not short, got %v", cs.StableSideShortSince)
	}
}

func TestReconcile_StableSideShortIsNotCarriedPastTheSplit(t *testing.T) {
	isvc, in, rec := twelveEightServing(t)
	enginePods(&in, map[string]int32{"new": 2, "old": 8}, nil)
	mustReconcile(t, isvc, in)
	expectEvent(t, rec, EventReasonCanaryStableSideShort, "8 of 10 engine Instances")
	// A rollback request ends the split: the pass that records the revert
	// clears the dip from the record.
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}
	mustReconcile(t, isvc, in)
	if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs.StableSideShortSince != nil {
		t.Fatalf("a reverting unit keeps no short stable side, got %v", cs.StableSideShortSince)
	}
}

func TestStableSideShort(t *testing.T) {
	step := fourStepTimed(time.Minute)[0]
	base := func(canary, stable int32) ReconcileInputs {
		in := baseInputs(canaryISVC(fourStepTimed(time.Minute), nil), map[string]int32{"new": canary, "old": stable})
		in.DesiredReplicas = 12
		return in
	}
	cases := []struct {
		name  string
		in    ReconcileInputs
		short int
	}{
		{"whole", base(2, 10), 0},
		{"one stable Instance short", base(2, 9), 1},
		{"no stable Instance Ready", base(2, 0), 0},
		{"no pod view", func() ReconcileInputs { in := base(2, 9); in.PerRevisionPods = nil; return in }(), 0},
		{"the canary is the stable revision", func() ReconcileInputs { in := base(2, 9); in.CanaryRevisionHash = "old"; return in }(), 0},
		{"a Ready pod on a third revision", func() ReconcileInputs {
			in := base(2, 9)
			in.PerRevisionPods["older"] = 1
			return in
		}(), 0},
		{"the replica's rows count, not the pods", func() ReconcileInputs {
			in := base(2, 9)
			ten := int32(10)
			in.ReadyStableInstances = &ten
			return in
		}(), 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := stableSideShort(tc.in, step, 10); len(got) != tc.short {
				t.Fatalf("short members %+v, want %d", got, tc.short)
			}
		})
	}
}

// Both members of a group share the traffic change when one loses its stable pods.

// The fixtures, events and readers of the cases about the stable side of
// a split: a stable pod retired by the staging or lost, a pod lost while the
// operator's pause holds the unit, a resume while the fleet already stands
// past the first step (it continues at the final step, whose next pass
// opens the drain), and a push landing before the cutover. The unit has
// one stable side: a member whose stable revision has no serving pod left
// moves the whole unit's remainder onto the canary revision, the other
// member's with it, while the canary revision serves on every member.
// Whether a split's weight should move with the capacity that serves it
// while a stable pod still serves is left open; those rows record the
// current behaviour.

func init() {
	for id, reader := range map[string]func(t *testing.T, isvc *v1beta1.InferenceService){
		"canary/Staging/stableGone":                                noSplitWritten,
		"canary/Staging[serving]/stableGone":                       splitStandsAtQuarter,
		"canary/Staging[serving]/stableGone[last]":                 splitAllOnCanary,
		"canary/Staging[final,serving]/stableGone":                 splitStandsAtHalf,
		"canary/Staging[final,serving]/stableGone[last]":           splitAllOnCanary,
		"canary/Staging[final,pd]/stableGone":                      splitKeeps,
		"canary/Staging[final,pd]/stableGone[last]":                unitAllOnCanary,
		"canary/Staging[final,pd12]/stableGone":                    splitStandsAtSixtyForty,
		"canary/Staging[final,pd12]/stableGone[last]":              unitAllOnCanary,
		"canary/Staging[final,pd12]/stableGone[decoderLast]":       unitAllOnCanary,
		"canary/Serving/stableGone":                                splitStandsAtHalf,
		"canary/Serving/stableGone[last]":                          splitAllOnCanary,
		"canary/Serving[T]/stableGone":                             splitStandsAtHalf,
		"canary/Serving[T]/stableGone[last]":                       splitAllOnCanary,
		"canary/Serving[A]/stableGone":                             splitStandsAtHalf,
		"canary/Serving[A]/stableGone[last]":                       splitAllOnCanary,
		"canary/Serving[pd]/stableGone[last]":                      unitAllOnCanary,
		"canary/Serving[pd]/stableGone[decoderLast]":               unitAllOnCanary,
		"canary/PreHold/stableGone":                                splitStandsAtHalf,
		"canary/PreHold/stableGone[last]":                          splitAllOnCanary,
		"canary/Draining[retiring]/stableGone":                     splitAllOnCanary,
		"canary/Draining/stableGone[last]":                         splitAllOnCanary,
		"canary/Draining[M,retiring]/stableGone":                   splitAllOnCanary,
		"canary/Draining[M]/stableGone[last]":                      splitAllOnCanary,
		"canary/RollingBack/stableGone":                            splitAllOnStable,
		"canary/RollingBack/stableGone[last]":                      splitAllOnCanary,
		"canary/RolledBack/stableGone":                             splitAllOnStable,
		"canary/Failed/stableGone[last]":                           splitAllOnCanary,
		"canary/Failed[stableMissing]/stableGone[last]":            splitAllOnCanary,
		"canary/Serving[paused]/capacityDropped":                   splitStandsAtHalfUnclocked,
		"canary/Serving[T,paused]/capacityDropped":                 splitStandsAtHalfUnclocked,
		"canary/Serving[A,paused]/capacityDropped":                 splitStandsAtHalfUnclocked,
		"canary/PreHold[paused]/capacityDropped":                   splitStandsAtHalfUnclocked,
		"canary/Staging[final,paused]/capacityDropped":             splitStandsAtHalf,
		"canary/Serving[pd,paused]/capacityDropped":                splitKeeps,
		"canary/Draining[paused]/capacityDropped":                  splitAllOnCanaryUnclocked,
		"canary/Draining[M,paused]/capacityDropped":                splitAllOnCanaryUnclocked,
		"canary/Failed[fleetAhead]/resume[nextPass]":               splitAllOnCanary,
		"canary/Failed[stableMissing,fleetAhead]/resume[nextPass]": splitAllOnCanary,
		"canary/Draining[pd]/newTarget":                            splitsOnTheHeldStable,
	} {
		cellAlso[id] = reader
	}
}

func evRolledBackStablePodsGone(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{}
}

func noSplitWritten(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	if traffic := isvc.Status.Components[v1beta1.EngineComponent].Traffic; len(traffic) != 0 {
		t.Errorf("step 0 has written no split yet, got %+v", traffic)
	}
}

// splitStandsAtQuarter reads the widening step list's first split standing.
func splitStandsAtQuarter(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 25, latest: true},
		"old": {percent: 75},
	})
}

// splitAllOnCanary reads the whole split on the canary revision: a stable
// revision with no serving pod carries no weight.
func splitAllOnCanary(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, latest: true}})
}

func splitStandsAtHalfUnclocked(t *testing.T, isvc *v1beta1.InferenceService) {
	splitStandsAtHalf(t, isvc)
	waitCleared(t, isvc)
}

func splitAllOnCanaryUnclocked(t *testing.T, isvc *v1beta1.InferenceService) {
	splitAllOnCanary(t, isvc)
	waitCleared(t, isvc)
}

// splitsOnTheHeldStable reads both members' splits wholly on their stable
// revision after a push before the cutover: version 1 is still the stable
// identity, so each member's one version 1 pod carries everything while the
// three version 2 pods beside it carry nothing.
func splitsOnTheHeldStable(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100, protocol: pdStableProtocol}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, protocol: pdStableProtocol}})
}

// noServingPodCase is one grid row about a split and a revision with no
// serving pod: the fixture and event that make the picture, the member and
// revision that must serve no pod, the percent the member's traffic names
// for that revision after the pass, and the percent on readOn when the row
// names one.
type noServingPodCase struct {
	id      string
	fixture func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs)
	event   func(isvc *v1beta1.InferenceService, in *ReconcileInputs)
	state   rollout.CanaryState
	comp    v1beta1.ComponentType
	hash    string
	weight  int32
	why     string
	readOn  string
	readsAs int32
}

func runNoServingPodCase(t *testing.T, c noServingPodCase) {
	t.Helper()
	isvc, in := c.fixture(t)
	c.event(isvc, &in)
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	steps := len(isvc.Spec.Rollout.Groups[0].Canary.Steps)
	if got := rollout.StateOf(cs, phaseOf(isvc), steps); got != c.state {
		t.Fatalf("state %q, want %q", got, c.state)
	}
	serving := in.PerRevisionPods
	if c.comp != v1beta1.EngineComponent {
		serving = in.GroupReadyPerRevisionPods[c.comp]
	}
	if serving[c.hash] != 0 {
		t.Fatalf("the picture is wrong: %s must serve no pod of %q, got %v", c.comp, c.hash, serving)
	}
	if got := weightOn(isvc, c.comp, c.hash); got != c.weight {
		t.Fatalf("%s sends %d percent to %q, which has no serving pod; the decided reading is %d: %s", c.comp, got, c.hash, c.weight, c.why)
	}
	if c.readOn != "" {
		if got := weightOn(isvc, c.comp, c.readOn); got != c.readsAs {
			t.Fatalf("%s sends %d percent to %q, want %d: %s", c.comp, got, c.readOn, c.readsAs, c.why)
		}
	}
}

// TestTheSplitStandsOnARevisionWithNoServingPod reads the cells where the
// executor leaves a weighted target on a revision none of the member's pods
// serve, which the grid's own pass check refuses: a step's split under the
// operator's pause with every canary pod lost, where the paused pass writes
// nothing and whether the share should move is left open, and a
// settled revert with nothing serving on either side, where there is
// nothing to move the traffic onto. The paused cases record the current
// behaviour.
func TestTheSplitStandsOnARevisionWithNoServingPod(t *testing.T) {
	cases := []noServingPodCase{
		{id: "Serving[paused]/capacityDropped[allLost]", fixture: fixtureServingManualPaused, event: evCanaryPodsAllLost, state: rollout.CanaryStateServing,
			comp: v1beta1.EngineComponent, hash: "new", weight: 50, why: "the paused pass writes nothing, so the step's share stays on the canary revision while no pod of it serves"},
		{id: "Serving[pd,paused]/capacityDropped[allLost]", fixture: fixtureServingManualPDPaused, event: evDecoderCapacityLost, state: rollout.CanaryStateServing,
			comp: v1beta1.DecoderComponent, hash: "decnew", weight: 50, why: "the paused pass writes nothing, so the decoder's share stays on its canary revision while no pod of it serves"},
		{id: "RolledBack/stableGone[last]", fixture: fixtureRolledBack, event: evRolledBackStablePodsGone, state: rollout.CanaryStateRolledBack,
			comp: v1beta1.EngineComponent, hash: "old", weight: 100, why: "nothing serves on either side after the revert, so the settled hold has nothing to move the traffic onto and the 100 percent stands until a stable pod serves again"},
	}
	for _, c := range cases {
		t.Run(c.id, func(t *testing.T) { runNoServingPodCase(t, c) })
	}
}

// TestTheSplitFollowsTheServingPods reads the cells where a stable revision
// loses its last serving pod while the other revision serves, under a stop
// and under a revert: the member's traffic goes to the revision that
// serves, so no share names a revision with nothing behind it.
func TestTheSplitFollowsTheServingPods(t *testing.T) {
	cases := []noServingPodCase{
		{id: "Failed[release]/stableGone[last]", fixture: fixtureFailedAtTheRelease, event: evStablePodsGone, state: rollout.CanaryStateFailed,
			comp: v1beta1.EngineComponent, hash: "old", weight: 0, readOn: "new", readsAs: 100, why: "the stopped unit's traffic goes to the canary pods that serve when the last stable pod leaves"},
		{id: "RollingBack/stableGone[last]", fixture: fixtureRollingBack, event: evStablePodsGone, state: rollout.CanaryStateRollingBack,
			comp: v1beta1.EngineComponent, hash: "old", weight: 0, readOn: "new", readsAs: 100, why: "the revert rests the traffic on the rejected pods that serve while the stable revision has none"},
		{id: "Failed[stableMissing]/stableGone[last]", fixture: fixtureFailedStableMissing, event: evStablePodsGone, state: rollout.CanaryStateFailed,
			comp: v1beta1.EngineComponent, hash: "old", weight: 0, readOn: "new", readsAs: 100, why: "the stopped unit's traffic goes to the rejected pods that serve when the last stable pod leaves"},
	}
	for _, c := range cases {
		t.Run(c.id, func(t *testing.T) { runNoServingPodCase(t, c) })
	}
}

// evCanaryPodsAllLost: every canary pod of the step is lost at once while the
// stable pods serve.
func evCanaryPodsAllLost(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 2}
}
