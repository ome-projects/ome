package isvcreplay_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// ruleOnRules are the operator settings the rule-edit scenarios run under:
// the ratio rule on with no default tolerance, so the group's own tolerance
// plans the batches, and both sides starting together inside a batch.
var ruleOnRules = coordination.GroupDefaults{PrefillDecode: coordination.PrefillDecodeRules{KeepRatio: true}}

// ruleEditShape is the 12:8 RecreatePod shape at 10 percent the rule-edit
// scenarios roll: 2 prefill and 1 decode per side's own step.
var ruleEditShape = probeShape{
	strategy: workloadtypes.UpdateStrategyRecreatePod, budgets: keepRatioBudgets, declared: true,
	start: "recreate-start", already: "pods-already-out", defaults: ruleOnRules,
}

// ruleEditTick is one tick of a rule-edit scenario as the assertions read
// it: the gate's answers with the picture, the run's identity, the
// tolerance the spec names (nil with no rule or no group), the group's
// maxUnavailable as the spec names it, whether a group is declared, and the
// closed run's outcome once it closes.
type ruleEditTick struct {
	probeTick
	runID     string
	tolerance *int32
	budget    string
	grouped   bool
	lastRun   v1beta1.RolloutRunOutcome
}

func ruleEditTickOf(view replay.TickView, answers []gateAnswer) ruleEditTick {
	rt := ruleEditTick{probeTick: probeTickOf(view, answers)}
	if rollout := view.Service.Status.Rollout; rollout != nil {
		if rollout.ActiveRun != nil {
			rt.runID = rollout.ActiveRun.RunID
		}
		if rollout.LastRun != nil {
			rt.lastRun = rollout.LastRun.Outcome
		}
	}
	if spec := view.Service.Spec.Rollout; spec != nil && len(spec.Groups) > 0 {
		rt.grouped = true
		if rule := spec.Groups[0].MaintainRatio; rule != nil {
			rt.tolerance = rule.Tolerance
		}
		if ru := spec.Groups[0].RollingUpdate; ru != nil && ru.MaxUnavailable != nil {
			rt.budget = ru.MaxUnavailable.String()
		}
	}
	return rt
}

// TestPrefillDecodeRuleEditGateProbe replays the scenarios in which the
// operator edits the rollout block while the run is open, with the observer
// on: it records what the production update gate answers each side's next
// start, holds the record to golden/<scenario>.gates, and holds the answers
// to the rule the edit leaves in force: a raised tolerance plans the next
// batch, a removed group holds nothing, and in both the run keeps its
// identity until it closes Completed once.
func TestPrefillDecodeRuleEditGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, sc := range []struct {
		name   string
		assert func(t *testing.T, ticks []ruleEditTick)
	}{
		{name: "prefill-decode-recreate-ratio-tolerance-raised-mid-roll", assert: assertToleranceRaisedWalk},
		{name: "prefill-decode-recreate-ratio-group-removed-mid-roll", assert: assertGroupRemovedWalk},
		{name: "prefill-decode-recreate-group-budget-lowered-mid-roll", assert: assertGroupBudgetLoweredWalk},
	} {
		tc, ok := byName[sc.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", sc.name)
		}
		t.Run(sc.name, func(t *testing.T) {
			parallelRow(t)
			var out strings.Builder
			var ticks []ruleEditTick
			observe := func(view replay.TickView) {
				text, answers := describeTick(t, view, ruleEditShape)
				out.WriteString(text)
				ticks = append(ticks, ruleEditTickOf(view, answers))
			}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
			if err != nil {
				t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
			}
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the probe changed the trace of %s", sc.name)
			}
			assertGateRecord(t, sc.name, filepath.Join("golden", sc.name+".gates"), out.String())
			assertEveryStagedStartWasAdmitted(t, ticks)
			sc.assert(t, ticks)
		})
	}
}

// assertEveryStagedStartWasAdmitted holds the scenario to the gate: every
// start a tick stages was admitted by the production gate on the picture of
// the tick before, with the starts staged beside it already out.
func assertEveryStagedStartWasAdmitted(t *testing.T, ticks []ruleEditTick) {
	t.Helper()
	for i := 1; i < len(ticks); i++ {
		prev, rt := ticks[i-1], ticks[i]
		if !prev.planRecorded {
			continue
		}
		for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			for k := int32(0); k < rt.started[c]-prev.started[c]; k++ {
				v, ok := prev.answer(c, k)
				if !ok {
					t.Fatalf("tick %d: the %s was not asked with %d already out", prev.tick, c, k)
				}
				if !v.allowed {
					t.Errorf("tick %d stages a %s start the gate refused on tick %d with %d already out: gate=%s reason=%q", rt.tick, c, prev.tick, k, v.gate, v.reason)
				}
			}
		}
	}
}

// The prefill Instances the plan has started after each decode Instance
// started, on the 12:8 shape at 10 percent: under tolerance 5 the prefill
// batches 2, 1, 2, 1, 2, 1, 2, 1 added up; under 20 the batches 2, 2, 2,
// 2, 1, 2, 1, 0.
var (
	prefillMarksAtFive   = []int32{0, 2, 3, 5, 6, 8, 9, 11, 12}
	prefillMarksAtTwenty = []int32{0, 2, 4, 6, 8, 9, 11, 12, 12}
)

// batchTwoInFlight is the picture the edits land on: the first batch
// serving (2 prefill and 1 decode) and the second batch under tolerance 5
// open (1 prefill and 1 decode), nothing else started.
func batchTwoInFlight(rt ruleEditTick) bool {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	return rt.promoted[eng] == 2 && rt.open(eng) == 1 && rt.promoted[dec] == 1 && rt.open(dec) == 1
}

// assertOneRunClosesCompleted holds the run to one identity for as long as
// it is open and to one Completed close with nothing open after it.
func assertOneRunClosesCompleted(t *testing.T, ticks []ruleEditTick) {
	t.Helper()
	var id string
	for _, rt := range ticks {
		if rt.runID == "" {
			continue
		}
		if id == "" {
			id = rt.runID
		}
		if rt.runID != id {
			t.Errorf("tick %d: the run was re-minted (%s then %s); an edit must not open a new run", rt.tick, id, rt.runID)
		}
	}
	if id == "" {
		t.Fatal("no tick had a run open")
	}
	last := ticks[len(ticks)-1]
	if last.runID != "" || last.lastRun != v1beta1.RolloutRunCompleted {
		t.Errorf("at the end the run must be closed Completed with nothing open; got active=%q lastRun=%q", last.runID, last.lastRun)
	}
}

// assertToleranceRaisedWalk holds the record to the rule at each moment:
// under tolerance 5 the prefill side never starts past the plan at 5 and,
// with the second batch in flight, its next start is refused as batch 3;
// under 20 the same start is admitted and the prefill side never starts
// past the plan at 20; the run keeps its identity through the edit.
func assertToleranceRaisedWalk(t *testing.T, ticks []ruleEditTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	refusedAtFive, admittedAtTwenty := 0, 0
	for _, rt := range ticks {
		if !rt.planRecorded || rt.tolerance == nil {
			continue
		}
		marks, name := prefillMarksAtFive, "5"
		if *rt.tolerance == 20 {
			marks, name = prefillMarksAtTwenty, "20"
		}
		if ps, ds := rt.started[eng], rt.started[dec]; ps > marks[ds] {
			t.Errorf("tick %d: %d prefill started beside %d decode started; the plan at %s allows %d", rt.tick, ps, ds, name, marks[ds])
		}
		if !batchTwoInFlight(rt) {
			continue
		}
		next, ok := rt.answer(eng, 0)
		if !ok {
			t.Fatalf("tick %d: the prefill side was not asked", rt.tick)
		}
		switch *rt.tolerance {
		case 5:
			refusedAtFive++
			if next.allowed || next.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(next.reason, "engine batch 3 waits for decoder batch 2 to serve") {
				t.Errorf("tick %d: under tolerance 5 the prefill side's next start is batch 3 and must wait for the decoder's batch 2; got allowed=%v gate=%s reason=%q", rt.tick, next.allowed, next.gate, next.reason)
			}
		case 20:
			admittedAtTwenty++
			if !next.allowed {
				t.Errorf("tick %d: under tolerance 20 the prefill side's next start is batch 2 and must be admitted; got gate=%s reason=%q", rt.tick, next.gate, next.reason)
			}
		}
	}
	if refusedAtFive == 0 || admittedAtTwenty == 0 {
		t.Fatalf("the scenario no longer drives the picture the rule is held to (refused at 5: %d, admitted at 20: %d)", refusedAtFive, admittedAtTwenty)
	}
	assertOneRunClosesCompleted(t, ticks)
}

// assertGroupRemovedWalk holds the record to the group's removal: while
// the group stands and the second batch is in flight, the prefill side's
// next start is refused as batch 3; once the group is gone no start of
// either side is held, and the run keeps its identity until both sides
// rest on version 2 and it closes Completed.
func assertGroupRemovedWalk(t *testing.T, ticks []ruleEditTick) {
	t.Helper()
	refusedUnderGroup, askedWithoutGroup := 0, 0
	for _, rt := range ticks {
		if !rt.planRecorded {
			continue
		}
		if rt.grouped {
			refusedUnderGroup += refusedAsBatchThreeUnderTheGroup(t, rt)
			continue
		}
		askedWithoutGroup += admittedWithoutTheGroup(t, rt)
	}
	if refusedUnderGroup == 0 || askedWithoutGroup == 0 {
		t.Fatalf("the scenario no longer drives the pictures the removal is held to (refused under the group: %d, asked without it: %d)", refusedUnderGroup, askedWithoutGroup)
	}
	assertOneRunClosesCompleted(t, ticks)
}

// assertGroupBudgetLoweredWalk holds the record to the budget's edit: the
// prefill attempts open at the edit finish although the budget no longer
// allows two, the prefill side's next start waits while the decode attempt
// open at the edit serves, and from then on no tick has more than one
// attempt open per side; the run keeps its identity and closes Completed.
func assertGroupBudgetLoweredWalk(t *testing.T, ticks []ruleEditTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	heldAtEdit, lowered := 0, 0
	settled := false
	for _, rt := range ticks {
		if !rt.planRecorded || rt.budget != "5%" {
			continue
		}
		lowered++
		if !settled {
			heldAtEdit += heldAtTheBudgetEdit(t, rt)
			settled = rt.open(eng) <= 1 && rt.open(dec) <= 1 && rt.promoted[dec] >= 1
			continue
		}
		if rt.open(eng) > 1 || rt.open(dec) > 1 {
			t.Errorf("tick %d: under the budget of 5 percent at most one attempt per side may be open; got %d prefill and %d decode", rt.tick, rt.open(eng), rt.open(dec))
		}
	}
	if heldAtEdit == 0 || !settled || lowered == 0 {
		t.Fatalf("the scenario no longer drives the pictures the budget edit is held to (held at the edit %d, settled %v, ticks under 5 percent %d)", heldAtEdit, settled, lowered)
	}
	assertOneRunClosesCompleted(t, ticks)
}

// assertGateRecord holds a probe's gate record to its golden, or rewrites
// the golden from this run under -update.
func assertGateRecord(t *testing.T, name, gates, got string) {
	t.Helper()
	if *update {
		if err := os.WriteFile(gates, []byte(got), 0o644); err != nil {
			t.Fatalf("write %s: %v", gates, err)
		}
		return
	}
	recorded, err := os.ReadFile(gates)
	if err != nil {
		t.Fatalf("read %s (run with -update to record it): %v", gates, err)
	}
	if string(recorded) != got {
		t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", name, gates, recorded, got)
	}
}

// refusedAsBatchThreeUnderTheGroup reads the prefill side's next start on a
// tick the group stands and the second batch is in flight: it is batch 3 and
// must wait under the Ratio gate. It returns the number of answers read.
func refusedAsBatchThreeUnderTheGroup(t *testing.T, rt ruleEditTick) int {
	t.Helper()
	if !batchTwoInFlight(rt) {
		return 0
	}
	next, ok := rt.answer(v1beta1.EngineComponent, 0)
	if !ok {
		t.Fatalf("tick %d: the prefill side was not asked", rt.tick)
	}
	if next.allowed || next.gate != v1beta1.RolloutHoldGateRatio {
		t.Errorf("tick %d: under the group the prefill side's next start is batch 3 and must wait; got allowed=%v gate=%s reason=%q", rt.tick, next.allowed, next.gate, next.reason)
	}
	return 1
}

// admittedWithoutTheGroup reads every answer of a tick with no group
// declared: nothing holds either side. It returns the number of answers
// read.
func admittedWithoutTheGroup(t *testing.T, rt ruleEditTick) int {
	t.Helper()
	asked := 0
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		for k := int32(0); k <= ruleEditShape.budgets[c]; k++ {
			v, ok := rt.answer(c, k)
			if !ok {
				continue
			}
			asked++
			if !v.allowed {
				t.Errorf("tick %d: with the group removed nothing holds the %s (%d already out); got gate=%s reason=%q", rt.tick, c, k, v.gate, v.reason)
			}
		}
	}
	return asked
}

// heldAtTheBudgetEdit reads the prefill side's next start while the attempts
// open at the budget edit are still finishing: the side is asked while its
// two attempts are open or while the decode attempt serves beside 2 prefill
// promoted, and in the latter picture the start is batch 3 of the plan at
// steps 1 and 1 and must wait. It returns the number of holds read.
func heldAtTheBudgetEdit(t *testing.T, rt ruleEditTick) int {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	decodeStillOpen := rt.open(dec) == 1 && rt.promoted[eng] == 2
	if rt.open(eng) != 2 && !decodeStillOpen {
		return 0
	}
	next, ok := rt.answer(eng, 0)
	if !ok {
		t.Fatalf("tick %d: the prefill side was not asked", rt.tick)
	}
	if !decodeStillOpen {
		return 0
	}
	if next.allowed || next.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(next.reason, "engine batch 3 waits for decoder batch 2 to serve") {
		t.Errorf("tick %d: with the attempts open at the edit still serving the prefill side's next start is batch 3 of the plan at steps 1 and 1 and must wait; got allowed=%v gate=%s reason=%q", rt.tick, next.allowed, next.gate, next.reason)
	}
	return 1
}
