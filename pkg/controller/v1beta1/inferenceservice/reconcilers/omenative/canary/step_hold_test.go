package canary

import (
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/tools/record"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/rollout"
)

func TestReconcile_DisruptiveForceClearsTheStepHold(t *testing.T) {
	isvc, in := fixtureStagingBudgetHeld(t)
	in.ForceMaxDuration = forceLimit
	requestForce(isvc, v1beta1.ActiveRolloutRunID(isvc))
	result := mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if !cs.Forced.Running() || result.Partition != 0 || cs.StepHold != nil {
		t.Fatalf("a force releases all instances, got partition %d, force %+v, hold %+v", result.Partition, cs.Forced, cs.StepHold)
	}
}

func TestReconcile_ForceAtTheFinalStepClearsTheStepHold(t *testing.T) {
	isvc, in := fixtureStagingFinal(t)
	evBudgetSpent(isvc, &in)
	mustReconcile(t, isvc, in)
	stepHoldNamesTheBudget(t, isvc)
	annotate(isvc, constants.RolloutPromoteForceAnnotation, in.CanaryRevisionHash)
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if phaseOf(isvc) != v1beta1.RolloutPhasePromoting || cs.StepHold != nil {
		t.Fatalf("a forced final step enters its drain, got phase %s and hold %+v", phaseOf(isvc), cs.StepHold)
	}
}

func TestReconcile_ReadyCapacityClearsTheStepHoldAtAManualStep(t *testing.T) {
	isvc, in := fixtureStagingBudgetHeld(t)
	evBudgetAdmitted(isvc, &in)
	evCapacityReached(isvc, &in)
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if phaseOf(isvc) != v1beta1.RolloutPhasePaused || cs.StepHold != nil {
		t.Fatalf("the step now waits for promotion, got phase %s and hold %+v", phaseOf(isvc), cs.StepHold)
	}
}

func TestReconcile_StepHoldIsRecordedOncePerWait(t *testing.T) {
	isvc, in := fixtureStaging(t)
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec
	evBudgetSpent(isvc, &in)
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.StepHold == nil || !cs.StepHold.Since.Time.Equal(in.Now) || cs.StepHold.Target != "svc-engine-new" {
		t.Fatalf("the first pass writes the hold with its own time and the held revision, got %+v", cs.StepHold)
	}
	first := eventsWithReason(drainEvents(rec), EventReasonCanaryStepHeld)
	if len(first) != 1 || !strings.Contains(first[0], cs.StepHold.Reason) {
		t.Fatalf("the first pass records the hold text once, got %q", first)
	}
	if cs.CapacityWaitSince == nil {
		t.Fatal("the capacity wait keeps its clock under the hold")
	}

	in.Now = in.Now.Add(reconcileRequeue)
	mustReconcile(t, isvc, in)
	if again := eventsWithReason(drainEvents(rec), EventReasonCanaryStepHeld); len(again) != 0 {
		t.Fatalf("a later pass of the same wait records nothing, got %q", again)
	}

	evBudgetAdmitted(isvc, &in)
	mustReconcile(t, isvc, in)
	if cs.StepHold != nil {
		t.Fatalf("the admitted start clears the hold, got %+v", cs.StepHold)
	}
	if cleared := eventsWithReason(drainEvents(rec), EventReasonCanaryStepHeld); len(cleared) != 0 {
		t.Fatalf("the clearing pass records nothing, got %q", cleared)
	}

	evBudgetSpent(isvc, &in)
	mustReconcile(t, isvc, in)
	if second := eventsWithReason(drainEvents(rec), EventReasonCanaryStepHeld); len(second) != 1 {
		t.Fatalf("a hold read again after it cleared is a new wait, recorded once, got %q", second)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("the step still waits, got %q", phaseOf(isvc))
	}
}

func TestReconcile_StepHeldBehindTheBudgetStillStopsOnTheReadyTimeout(t *testing.T) {
	isvc, in := fixtureStagingBudgetHeld(t)
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec
	evReadyTimeout(isvc, &in)
	res := mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout {
		t.Fatalf("the ready timeout stops the unit with CapacityTimeout, got phase %q failed %+v", phaseOf(isvc), cs.Failed)
	}
	if res.RequeueAfter != failedRequeue {
		t.Fatalf("a stopped unit comes back at its own cadence, got %+v", res)
	}
	if cs.StepHold == nil || !strings.Contains(cs.StepHold.Reason, "budget 1 exhausted") {
		t.Fatalf("the stop keeps the hold text as its explanation, got %+v", cs.StepHold)
	}
	messages := drainEvents(rec)
	if stop := eventsWithReason(messages, EventReasonCanaryRollHeld); len(stop) != 1 {
		t.Fatalf("the stop records CanaryRollHeld once, got %q", stop)
	}
	if held := eventsWithReason(messages, EventReasonCanaryStepHeld); len(held) != 0 {
		t.Fatalf("the stop pass records no hold, got %q", held)
	}
}

func TestReconcile_ForcedPromoteClearsTheStepHold(t *testing.T) {
	isvc, in := fixtureStagingBudgetHeld(t)
	isvc.Annotations = map[string]string{constants.RolloutPromoteForceAnnotation: "new"}
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != 1 || cs.StepHold != nil || cs.CapacityWaitSince != nil {
		t.Fatalf("the force advances the step and clears the wait and the hold, got step %d hold %+v wait %v", cs.CurrentStep, cs.StepHold, cs.CapacityWaitSince)
	}
}

func TestReconcile_RollbackClearsTheStepHold(t *testing.T) {
	isvc, in := fixtureStagingBudgetHeld(t)
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.RolledBackRevisionHash != "new" || cs.StepHold != nil {
		t.Fatalf("the rollback records the rejection and clears the hold, got %+v", cs)
	}
}

func TestReconcile_CrashDuringAStagingWaitClearsTheBudgetExplanation(t *testing.T) {
	isvc, in := fixtureStagingBudgetHeld(t)
	evBudgetAdmitted(isvc, &in)
	in.Now = in.Now.Add(reconcileRequeue)
	evCanaryCrashed(isvc, &in)
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop || cs.StepHold != nil {
		t.Fatalf("a canary pod crashed before the timeout, got failure %+v and budget explanation %+v", cs.Failed, cs.StepHold)
	}
}

func TestReconcile_StepHoldClearsAfterAPlanEditWhenTheReplicaAdmitsTheStart(t *testing.T) {
	isvc, in := fixtureStagingBudgetHeld(t)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	steps := twoStep()
	steps[0].Traffic++
	rollout.ClampStep(cs, phaseOf(isvc), twoStep(), steps)
	evBudgetAdmitted(isvc, &in)
	mustReconcile(t, isvc, in)
	if !cs.PreStepHold || cs.StepHold != nil {
		t.Fatalf("a raise in traffic needs promotion, and the replica admits the start, got %+v", cs)
	}
}

func TestReconcile_StepHoldWithoutAReadyTimeoutSaysSo(t *testing.T) {
	isvc, in := fixtureStaging(t)
	in.DefaultReadyTimeout = 0
	evBudgetSpent(isvc, &in)
	mustReconcile(t, isvc, in)
	hold := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).StepHold
	if hold == nil || !strings.Contains(hold.Reason, "no ready timeout is configured") {
		t.Fatalf("the text names the missing timeout, got %+v", hold)
	}
}

func TestReconcile_BudgetWaitNamesOnlyAMemberShortOfItsStep(t *testing.T) {
	for _, member := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		t.Run(string(member), func(t *testing.T) {
			isvc, in := fixtureStaging(t)
			evBudgetSpent(isvc, &in)
			decoder := MemberRevisions{CanaryRevisionHash: "new", StableRevisionHash: "old", DesiredReplicas: 4,
				StartHold: &StartHold{Target: "svc-decoder-new", Reason: "decoder budget"}}
			if member == v1beta1.EngineComponent {
				in.PerRevisionPods["new"] = stepStagedCount(twoStep()[0], in.DesiredReplicas)
				in.SecondaryCapacityReady = false
			} else {
				decoder.ReadyCanaryCapacity = stepStagedCount(twoStep()[0], decoder.DesiredReplicas)
				in.SecondaryCapacityReady = true
			}
			in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: decoder}
			mustReconcile(t, isvc, in)
			h := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).StepHold
			if h == nil || strings.Contains(h.Reason, "The "+string(member)+" replica reports") || strings.Count(h.Reason, " replica reports ") != 1 {
				t.Fatalf("the %s met its requested capacity and its peer is short, got %+v", member, h)
			}
		})
	}
}

func TestReconcile_WaitsForCurrentBudgetReportsFromEachMember(t *testing.T) {
	isvc, in := fixtureStaging(t)
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec
	evBudgetSpent(isvc, &in)
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if cs.StepHold == nil {
		t.Fatal("the engine reported its budget")
	}
	reported := cs.StepHold.DeepCopy()
	in.StartHold = &StartHold{Target: reported.Target, awaitingReport: true}
	in.Now = in.Now.Add(reconcileRequeue)
	mustReconcile(t, isvc, in)
	if cs.StepHold == nil || !cs.StepHold.Since.Equal(&reported.Since) || cs.StepHold.Reason != reported.Reason {
		t.Fatalf("the engine still owes a budget report, got %+v", cs.StepHold)
	}

	in.SecondaryCapacityReady = false
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{
		v1beta1.DecoderComponent: {CanaryRevisionHash: "new", StableRevisionHash: "old", DesiredReplicas: 4,
			StartHold: &StartHold{Target: "svc-decoder-new", Reason: "decoder budget"}},
	}
	mustReconcile(t, isvc, in)
	if cs.StepHold == nil || cs.StepHold.Target != "svc-decoder-new" || strings.Contains(cs.StepHold.Reason, "engine replica reports") {
		t.Fatalf("only the decoder reported a current budget, got %+v", cs.StepHold)
	}
	if warnings := eventsWithReason(drainEvents(rec), EventReasonCanaryStepHeld); len(warnings) != 1 {
		t.Fatalf("one continuous wait produced %d warnings, got %q", len(warnings), warnings)
	}
}

func TestReconcile_StepHoldNamesEveryHeldMember(t *testing.T) {
	isvc, in := fixtureStaging(t)
	evBudgetSpent(isvc, &in)
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{
		v1beta1.DecoderComponent: {
			CanaryRevisionHash: "new", StableRevisionHash: "old", DesiredReplicas: 4,
			StartHold: &StartHold{Target: "svc-decoder-new", Reason: "per-Component unavailability budget 1 exhausted (would become 2)", Down: []InstanceDown{{Index: 2, Detail: "Pending"}}},
		},
	}
	in.SecondaryCapacityReady = false
	mustReconcile(t, isvc, in)
	hold := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).StepHold
	if hold == nil {
		t.Fatal("the step hold must be recorded")
	}
	engine := strings.Index(hold.Reason, "The engine replica reports")
	decoder := strings.Index(hold.Reason, "The decoder replica reports")
	if engine < 0 || decoder < 0 || engine > decoder || !strings.Contains(hold.Reason, "decoder Instance 2 is down (Pending)") {
		t.Fatalf("the text names the engine then the decoder with their Instances down, got %q", hold.Reason)
	}
}

func TestReconcile_StepHoldFirstReadAtTheDeadline(t *testing.T) {
	isvc, in := fixtureStaging(t)
	mustReconcile(t, isvc, in)
	evBudgetSpent(isvc, &in)
	in.Now = in.Now.Add(cellReadyTimeout)
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout {
		t.Fatalf("the new explanation delayed the timeout: %+v", cs.Failed)
	}
	stepHoldNamesTheBudget(t, isvc)
	if !cs.StepHold.Since.Time.Equal(in.Now) {
		t.Errorf("the step first saw the budget at %v, got %v", in.Now, cs.StepHold.Since)
	}
}

func TestReconcile_StepHoldWarnsOnceWhileEitherMemberStillWaits(t *testing.T) {
	isvc, in := fixtureStaging(t)
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec
	evBudgetSpent(isvc, &in)
	in.SecondaryCapacityReady = false
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{
		v1beta1.DecoderComponent: {CanaryRevisionHash: "new", StableRevisionHash: "old", DesiredReplicas: 4,
			StartHold: &StartHold{Target: "svc-decoder-new", Reason: "decoder budget"}},
	}
	mustReconcile(t, isvc, in)
	evBudgetAdmitted(isvc, &in)
	in.Now = in.Now.Add(reconcileRequeue)
	mustReconcile(t, isvc, in)
	h := rollout.CanaryStatusFor(&isvc.Status, in.Component).StepHold
	if h == nil || h.Target != "svc-decoder-new" || strings.Contains(h.Reason, "The engine replica") || !h.Since.Time.Equal(in.Now) {
		t.Fatalf("only the decoder still reports a budget at %v, got %+v", in.Now, h)
	}
	if got := eventsWithReason(drainEvents(rec), EventReasonCanaryStepHeld); len(got) != 1 {
		t.Fatalf("one continuous wait for the step produced %d warnings: %v", len(got), got)
	}
}

func TestReconcile_PlanEditKeepsTheBudgetWhileTheReplicaStillRefusesTheStart(t *testing.T) {
	isvc, in := fixtureStagingBudgetHeld(t)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	since := cs.StepHold.Since
	steps := twoStep()
	steps[0].Traffic++
	repinLadder(isvc, steps)
	mustReconcile(t, isvc, in)
	if !cs.PreStepHold || cs.StepHold == nil || !cs.StepHold.Since.Equal(&since) {
		t.Errorf("the edited step still needs capacity and approval for more traffic, got budget %v", cs.StepHold)
	}
	in.Now = cs.CapacityWaitSince.Add(cellReadyTimeout)
	mustReconcile(t, isvc, in)
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout {
		t.Fatalf("the edited step reached its readiness deadline, got failure %v", cs.Failed)
	}
	stepHoldNamesTheBudget(t, isvc)
}

func TestReconcile_AnUnconfirmedDecoderCannotKeepAnAdmittedEngineHold(t *testing.T) {
	isvc, in := fixtureStagingBudgetHeld(t)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if cs.StepHold == nil || cs.StepHold.Target != "svc-engine-new" {
		t.Fatalf("the engine must report its refusal on the first pass, got %+v", cs.StepHold)
	}
	evBudgetAdmitted(isvc, &in)
	in.SecondaryCapacityReady = false
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{
		v1beta1.DecoderComponent: {CanaryRevisionHash: "new", StableRevisionHash: "old", DesiredReplicas: 4,
			StartHold: &StartHold{Target: "svc-decoder-new", awaitingReport: true}},
	}
	in.Now = in.Now.Add(reconcileRequeue)
	mustReconcile(t, isvc, in)
	if cs.CapacityWaitSince == nil || cs.StepHold != nil {
		t.Fatalf("the engine admitted its start and the decoder has yet to confirm a refusal, got wait %v and hold %+v", cs.CapacityWaitSince, cs.StepHold)
	}
}

func memberBudgetReport(component v1beta1.ComponentType, generation int64) *StartHold {
	replica := ir("default", "svc", component, "new")
	replica.Generation = generation
	replica.Status.ObservedGeneration = 1
	report := observedCanaryRevisions{stored: replica, statusFresh: true, hold: &v1beta1.RolloutHold{
		Target: replica.Name + "-new", Gate: v1beta1.RolloutHoldGateBudget, Reason: string(component) + " budget",
	}}
	return report.startHold("new")
}

func TestReconcile_AGroupKeepsOnlyItsConfirmedBudgetExplanation(t *testing.T) {
	isvc, in := fixtureStaging(t)
	in.StartHold = memberBudgetReport(in.Component, 1)
	decoder := MemberRevisions{CanaryRevisionHash: "new", StableRevisionHash: "old", DesiredReplicas: 4,
		StartHold: memberBudgetReport(v1beta1.DecoderComponent, 1)}
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: decoder}
	in.SecondaryCapacityReady = false
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if cs.StepHold == nil || !strings.Contains(cs.StepHold.Reason, "decoder budget") || cs.StepHold.Target != in.StartHold.Target {
		t.Fatalf("both members refused a start, got %+v", cs.StepHold)
	}
	confirmed := cs.StepHold.DeepCopy()
	in.StartHold = memberBudgetReport(in.Component, 2)
	decoder.StartHold = memberBudgetReport(v1beta1.DecoderComponent, 2)
	in.Secondaries[v1beta1.DecoderComponent] = decoder
	in.Now = in.Now.Add(reconcileRequeue)
	mustReconcile(t, isvc, in)
	if cs.StepHold == nil || cs.StepHold.Reason != confirmed.Reason || !cs.StepHold.Since.Equal(&confirmed.Since) {
		t.Fatalf("both members are checking the same requests, got %+v", cs.StepHold)
	}

	decoder.StartHold = nil
	in.Secondaries[v1beta1.DecoderComponent] = decoder
	in.Now = in.Now.Add(reconcileRequeue)
	mustReconcile(t, isvc, in)
	if cs.CapacityWaitSince == nil || (cs.StepHold != nil && strings.Contains(cs.StepHold.Reason, "decoder budget")) {
		t.Fatalf("the decoder admitted its start while the engine checks its settings, got %+v", cs.StepHold)
	}
}

func TestReconcile_AGroupKeepsTheBudgetReportsItAlreadyPublished(t *testing.T) {
	for _, tc := range []struct {
		name              string
		decoderGeneration int64
		decoderMentions   int
	}{
		{"the engine reported", 2, 1},
		{"the engine and decoder reported", 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc, in := fixtureStaging(t)
			in.StartHold = memberBudgetReport(in.Component, 1)
			// A pod failure can quote another replica's message.
			decoderReport := "The decoder replica reports decoder budget."
			down := []InstanceDown{{Index: 0, Detail: "Failed: " + decoderReport}}
			in.StartHold.Down = down
			decoder := MemberRevisions{CanaryRevisionHash: "new", StableRevisionHash: "old", DesiredReplicas: 4,
				StartHold: memberBudgetReport(v1beta1.DecoderComponent, tc.decoderGeneration)}
			in.SecondaryCapacityReady = false
			in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{
				v1beta1.DecoderComponent: decoder,
				v1beta1.RouterComponent:  {CanaryRevisionHash: "new", StableRevisionHash: "old", DesiredReplicas: 4},
			}
			mustReconcile(t, isvc, in)
			cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
			if cs.StepHold == nil || cs.StepHold.Target != in.StartHold.Target || strings.Count(cs.StepHold.Reason, decoderReport) != tc.decoderMentions {
				t.Fatalf("the router admits its start and each current refusal belongs in the report, got %+v", cs.StepHold)
			}
			confirmed := cs.StepHold.DeepCopy()
			in.StartHold = memberBudgetReport(in.Component, 2)
			in.StartHold.Down = down
			decoder.StartHold = memberBudgetReport(v1beta1.DecoderComponent, 2)
			in.Secondaries[v1beta1.DecoderComponent] = decoder
			in.Now = in.Now.Add(reconcileRequeue)
			mustReconcile(t, isvc, in)
			if cs.StepHold == nil || cs.StepHold.Reason != confirmed.Reason || !cs.StepHold.Since.Equal(&confirmed.Since) {
				t.Fatalf("the same members still owe their budget reports, got %+v", cs.StepHold)
			}
		})
	}
}

func TestReconcile_ReadyTimeoutEditKeepsTheReportedBudget(t *testing.T) {
	for _, group := range []struct {
		name  string
		peers map[v1beta1.ComponentType]MemberRevisions
	}{
		{name: "engine"},
		{name: "engine with a decoder", peers: map[v1beta1.ComponentType]MemberRevisions{
			v1beta1.DecoderComponent: {DesiredReplicas: 4, ReadyCanaryCapacity: 4},
		}},
	} {
		t.Run(group.name, func(t *testing.T) {
			isvc, in := fixtureStaging(t)
			in.Secondaries = group.peers
			rec := record.NewFakeRecorder(8)
			in.Recorder = rec
			annotate(isvc, constants.RolloutReadyTimeoutAnnotation, "90s")
			evBudgetSpent(isvc, &in)
			mustReconcile(t, isvc, in)
			cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
			if cs.StepHold == nil || !strings.HasSuffix(cs.StepHold.Reason, "timeout of 1m30s.") {
				t.Fatalf("the engine must report its budget and initial timeout, got %+v", cs.StepHold)
			}
			first := cs.StepHold.DeepCopy()
			start := in.Now
			in.StartHold.awaitingReport = true
			annotate(isvc, constants.RolloutReadyTimeoutAnnotation, "10s")
			in.Now = start.Add(10 * time.Second)
			mustReconcile(t, isvc, in)
			if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout || cs.CapacityWaitSince == nil || !cs.CapacityWaitSince.Time.Equal(start) {
				t.Fatalf("the canary must stop at the new deadline, got failure %+v and wait %v", cs.Failed, cs.CapacityWaitSince)
			}
			want := strings.TrimSuffix(first.Reason, "1m30s.") + "10s."
			if cs.StepHold == nil || cs.StepHold.Reason != want || cs.StepHold.Target != first.Target || !cs.StepHold.Since.Equal(&first.Since) {
				t.Fatalf("the budget report must keep its target and start time and show the 10s timeout, got %+v", cs.StepHold)
			}
			if events := eventsWithReason(drainEvents(rec), EventReasonCanaryStepHeld); len(events) != 1 {
				t.Fatalf("one budget refusal produced %d warnings", len(events))
			}
		})
	}
}

func TestReconcile_ShorterPlanKeepsTheBudgetOnItsCurrentStep(t *testing.T) {
	isvc, in := fixtureStagingFinal(t)
	evBudgetSpent(isvc, &in)
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{
		v1beta1.DecoderComponent: {DesiredReplicas: 4, ReadyCanaryCapacity: 4},
	}
	mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if cs.StepHold == nil || !strings.HasPrefix(cs.StepHold.Reason, "engine canary step 1 waits.") {
		t.Fatalf("the engine must report its budget at the second step, got %+v", cs.StepHold)
	}
	first := cs.StepHold.DeepCopy()
	repinLadder(isvc, finalStepHeldOnly())
	in.StartHold.awaitingReport = true
	in.Now = in.Now.Add(reconcileRequeue)
	mustReconcile(t, isvc, in)
	want := strings.Replace(first.Reason, "step 1", "step 0", 1)
	if cs.CurrentStep != 0 || !cs.PreStepHold || cs.StepHold == nil || cs.StepHold.Reason != want || !cs.StepHold.Since.Equal(&first.Since) {
		t.Fatalf("the remaining step must keep the engine report and its start time, got step %d and report %+v", cs.CurrentStep, cs.StepHold)
	}
}
