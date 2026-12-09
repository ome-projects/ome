package coordination

import (
	"context"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// pauseGateOf asks the production pause gate whether comp's next start
// finishes the batch its group had begun.
func pauseGateOf(t *testing.T, isvc *v1beta1.InferenceService, c client.Client, comp v1beta1.ComponentType, defaults GroupDefaults) bool {
	t.Helper()
	return EvaluatePauseGate(context.Background(), c, isvc, comp, forwardTarget(isvc, comp), defaults)
}

// pausedBatchClient builds the group's replicas with the prefill side's
// serving count lowered by servingDown, an Instance down outside the roll.
func pausedBatchClient(t *testing.T, members map[v1beta1.ComponentType]batchMemberFixture, servingDown int32) client.Client {
	t.Helper()
	var objs []client.Object
	for comp, m := range members {
		ir := batchReplica(comp, m)
		if comp == v1beta1.EngineComponent {
			ir.Status.ServingReplicas -= servingDown
			ir.Status.ReadyReplicas -= servingDown
		}
		objs = append(objs, ir)
	}
	return fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(objs...).Build()
}

// pauseGateCase is one picture of a paused prefill/decode roll and what
// the pause gate, then the update gate, must answer the named side's next
// start.
type pauseGateCase struct {
	name          string
	engine        batchMemberFixture
	decoder       batchMemberFixture
	group         *batchGroupFixture // nil: the group names 10 percent
	defaults      *GroupDefaults     // nil: decoder first at tolerance 20
	mechanism     workloadtypes.UpdateStrategyType
	comp          v1beta1.ComponentType
	inFlight      int32
	servingDown   int32
	noRunRecorded bool
	wantOpen      bool
	wantAllowed   bool
	wantReason    string
}

// pausedAroundTheFirstNewDecoderCases: 12:8 under RecreatePod, the pause
// landing around the decoder's first start of batch 1.
func pausedAroundTheFirstNewDecoderCases() []pauseGateCase {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	recreate := v1beta1.UpdateStrategyRecreatePod
	return []pauseGateCase{
		{
			name:   "paused right after the first new decoder serves: the prefill's first start finishes batch 1",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 1},
			comp: eng, wantOpen: true, wantAllowed: true,
		},
		{
			name:   "paused right after the first new decoder serves: the prefill's second start, a pass later, finishes batch 1 too",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate, inFlight: 1}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 1},
			comp: eng, wantOpen: true, wantAllowed: true,
		},
		{
			name:   "paused right after the first new decoder serves: the decoder's next start opens batch 2 and waits for the unpause",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 1},
			comp: dec,
		},
		{
			name:   "the prefill's half still open: the decoder waits for the unpause, not for the prefill",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate, inFlight: 2}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 1},
			comp: dec,
		},
		{
			name:   "once the prefill's half serves nothing more starts: the prefill side",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate, promoted: 2}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 1},
			comp: eng,
		},
		{
			name:   "once the prefill's half serves nothing more starts: the decode side",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate, promoted: 2}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 1},
			comp: dec,
		},
		{
			name:   "paused before the first new decoder serves: the prefill's half is admitted by the pause and waits for the decoder",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, inFlight: 1},
			comp: eng, wantOpen: true, wantReason: "engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving)",
		},
		{
			name:   "a prefill Instance down outside the roll: the half's second start is held by the group budget, not the pause",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate, inFlight: 1}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 1},
			comp: eng, servingDown: 1, wantOpen: true, wantReason: "unavailable budget 2 exhausted (current 2, in-flight 0, would become 3)",
		},
	}
}

// pausedWithNothingToOpenCases: a pause with nothing started, at a batch
// boundary, on the plan's decode-only last batch, or on a side whose half
// of the open batch is empty.
func pausedWithNothingToOpenCases() []pauseGateCase {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	recreate := v1beta1.UpdateStrategyRecreatePod
	return []pauseGateCase{
		{
			name:   "a pause with nothing started opens nothing: the decode side",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate},
			comp: dec,
		},
		{
			name:   "a pause with nothing started opens nothing: the prefill side",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate},
			comp: eng,
		},
		{
			name:   "a pause at a batch boundary opens nothing: 6:3, the decode side",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate, promoted: 6}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 3},
			comp: dec,
		},
		{
			name:   "a pause at a batch boundary opens nothing: 6:3, the prefill side",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate, promoted: 6}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 3},
			comp: eng,
		},
		{
			name:   "the plan's decode-only last batch: a pause at 12:7 opens nothing",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate, promoted: 12}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 7},
			comp: dec,
		},
		{
			name:   "12:4 at 10 percent plans a prefill-only third batch: the decoder, whose half of it is empty, waits for the unpause",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate, promoted: 4, inFlight: 2}, decoder: batchMemberFixture{desired: 4, step: "10%", strategy: recreate, promoted: 2},
			comp: dec,
		},
	}
}

// pausedOnOtherShapesCases: a budget raised under the pause, a side the
// batch step does not govern, a plan no run has recorded, and the surge
// path.
func pausedOnOtherShapesCases() []pauseGateCase {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	return []pauseGateCase{
		{
			name:   "the decoder's budget raised under the pause re-plans the batches: its next start is in the open batch and waits for its own first batch",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate, promoted: 2, inFlight: 2}, decoder: batchMemberFixture{desired: 8, step: "25%", strategy: recreate, promoted: 1, inFlight: 1},
			group: &batchGroupFixture{}, comp: dec, wantOpen: true, wantReason: "decoder batch 2 waits for decoder batch 1 to serve (1 of 2 serving)",
		},
		{
			name:   "a side the batch step does not govern starts nothing while paused",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: v1beta1.UpdateStrategyInPlaceIfPossible}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 1},
			defaults: &GroupDefaults{}, mechanism: workloadtypes.UpdateStrategyInPlaceIfPossible, comp: eng,
		},
		{
			name:   "a plan no run has recorded starts nothing while paused",
			engine: batchMemberFixture{desired: 12, step: "10%", strategy: recreate}, decoder: batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: 1},
			comp: eng, noRunRecorded: true,
		},
		{
			name:   "SurgeThenDrain: paused once the first new decoder serves beside its old pod, the prefill's half is admitted by the pause and waits for the old decode pod to leave",
			engine: batchMemberFixture{desired: 12, surge: "10%", strategy: surge}, decoder: batchMemberFixture{desired: 8, surge: "10%", strategy: surge, handingOver: 1},
			group: &batchGroupFixture{maxUnavailable: "0", maxSurge: "10%"}, mechanism: workloadtypes.UpdateStrategySurgeThenDrain,
			comp: eng, wantOpen: true, wantReason: "engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving)",
		},
		{
			name:   "SurgeThenDrain: the decoder's second surge opens batch 2 and waits for the unpause",
			engine: batchMemberFixture{desired: 12, surge: "10%", strategy: surge}, decoder: batchMemberFixture{desired: 8, surge: "10%", strategy: surge, handingOver: 1},
			group: &batchGroupFixture{maxUnavailable: "0", maxSurge: "10%"}, mechanism: workloadtypes.UpdateStrategySurgeThenDrain,
			comp: dec,
		},
	}
}

// runPauseGateCase asks the pause gate for the side's next start and,
// where it says yes, the update gate the start then meets.
func runPauseGateCase(t *testing.T, tc pauseGateCase) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	tenPercent := batchGroupFixture{maxUnavailable: "10%"}
	decoderFirst := keepRatioDecoderFirst(20)
	group, defaults, mechanism := tc.group, tc.defaults, tc.mechanism
	if group == nil {
		group = &tenPercent
	}
	if defaults == nil {
		defaults = &decoderFirst
	}
	if mechanism == "" {
		mechanism = workloadtypes.UpdateStrategyRecreatePod
	}
	members := map[v1beta1.ComponentType]batchMemberFixture{eng: tc.engine, dec: tc.decoder}
	isvc := batchService(*group, members)
	if tc.noRunRecorded {
		isvc.Status.Rollout = nil
	}
	c := pausedBatchClient(t, members, tc.servingDown)
	if open := pauseGateOf(t, isvc, c, tc.comp, *defaults); open != tc.wantOpen {
		t.Fatalf("the pause gate answered %v for %s, want %v", open, tc.comp, tc.wantOpen)
	}
	if !tc.wantOpen {
		return
	}
	allowed, _, reason := batchGateWith(t, isvc, c, tc.comp, mechanism, tc.inFlight, *defaults)
	if allowed != tc.wantAllowed || !strings.Contains(reason, tc.wantReason) {
		t.Fatalf("the update gate answered allowed=%v reason=%q for the start the pause let through, want allowed=%v reason containing %q", allowed, reason, tc.wantAllowed, tc.wantReason)
	}
}

// A paused group may finish an open batch under its usual ordering and budgets.
//
// Cells: coordination/Paused/ratio.batchWait[firstSide]/before, coordination/Paused/ratio.batchWait[previousBatch]/before, coordination/Paused/budget.unavailableExhausted/before
func TestEvaluatePauseGate_APauseLetsTheOpenBatchFinish(t *testing.T) {
	t.Parallel()
	var cases []pauseGateCase
	cases = append(cases, pausedAroundTheFirstNewDecoderCases()...)
	cases = append(cases, pausedWithNothingToOpenCases()...)
	cases = append(cases, pausedOnOtherShapesCases()...)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { runPauseGateCase(t, tc) })
	}
}

// The two prefill starts finish batch 1 after its decoder serves. Both sides then wait for the resume.
//
// Cells: coordination/Paused/ratio.batchWait[firstSide]/before
func TestEvaluatePauseGate_NothingStartsAfterTheFinishedBatch(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	group := batchGroupFixture{maxUnavailable: "10%"}
	defaults := keepRatioDecoderFirst(20)
	engine := batchMemberFixture{desired: 12, step: "10%", strategy: v1beta1.UpdateStrategyRecreatePod}
	decoder := batchMemberFixture{desired: 8, step: "10%", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 1}
	ask := func(comp v1beta1.ComponentType, inFlight int32) (open, allowed bool, reason string) {
		members := map[v1beta1.ComponentType]batchMemberFixture{eng: engine, dec: decoder}
		isvc := batchService(group, members)
		c := batchClient(t, members)
		open = pauseGateOf(t, isvc, c, comp, defaults)
		allowed, _, reason = batchGateWith(t, isvc, c, comp, workloadtypes.UpdateStrategyRecreatePod, inFlight, defaults)
		return open, allowed, reason
	}

	// The paused passes right after the first new decoder serves: the
	// prefill side opens its half of batch 1, one start per pass, each
	// start on its row before the next question.
	for started := int32(0); started < 2; started++ {
		open, allowed, reason := ask(eng, 0)
		if !open || !allowed {
			t.Fatalf("prefill start %d of batch 1 under the pause: open=%v allowed=%v reason=%q, want it admitted", started+1, open, allowed, reason)
		}
		engine.inFlight++
	}
	if open, _, _ := ask(eng, 0); open {
		t.Fatal("a third prefill start would open batch 2; the pause must hold it")
	}
	if open, _, _ := ask(dec, 0); open {
		t.Fatal("the decoder's second start would open batch 2; the pause must hold it while the prefill's half is open")
	}

	// The two prefill replacements serve: batch 1 is finished.
	engine.promoted, engine.inFlight = 2, 0
	for pass := 0; pass < 3; pass++ {
		for _, comp := range []v1beta1.ComponentType{dec, eng} {
			if open, _, _ := ask(comp, 0); open {
				t.Fatalf("pass %d after batch 1 finished: the %s side's next start must wait for the unpause", pass, comp)
			}
		}
	}

	// The unpause: an unpaused Component asks the update gate alone, which
	// admits the decoder's second start as it does on any open roll.
	if _, allowed, reason := ask(dec, 0); !allowed {
		t.Fatalf("the first pass after the unpause must admit the decoder's second start, got %q", reason)
	}
	if _, allowed, reason := ask(eng, 0); allowed || !strings.Contains(reason, "engine batch 2 waits for decoder batch 2 to serve first") {
		t.Fatalf("after the unpause the prefill's batch 2 must wait for the decoder's batch 2 to serve first, got allowed=%v reason=%q", allowed, reason)
	}
}

// A rebuilt Instance on a side with a zero step cannot open a batch for its peer.
func TestBatchStep_AMemberWithoutAStepHasStartedIntoNoBatch(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	peer := batchMember{component: dec, desired: 8, step: 0, promoted: 1, offTarget: 7}
	if b := peer.startedBatch(); b != 0 {
		t.Fatalf("a member without a step has started into no batch, got batch %d", b)
	}
	if b := peer.nextBatch(); b != 1 {
		t.Fatalf("a member without a step stays at its first batch, got batch %d", b)
	}
	cases := []struct {
		name         string
		engine       batchMember
		wantOpen     int32
		wantFinishes bool
	}{
		{name: "the acting side has started nothing: no batch is open", engine: batchMember{component: eng, desired: 12, step: 2, offTarget: 12}},
		{name: "the acting side's first start is open: its second finishes batch 1", engine: batchMember{component: eng, desired: 12, step: 2, open: 1, offTarget: 12}, wantOpen: 1, wantFinishes: true},
		{name: "the acting side's batch 1 has started: its next start opens batch 2", engine: batchMember{component: eng, desired: 12, step: 2, open: 2, offTarget: 12}, wantOpen: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			step := batchStep{governs: true, acting: 0, members: []batchMember{tc.engine, peer}}
			if open := step.openBatch(); open != tc.wantOpen {
				t.Fatalf("open batch %d, want %d", open, tc.wantOpen)
			}
			if finishes := step.finishesOpenBatch(); finishes != tc.wantFinishes {
				t.Fatalf("finishesOpenBatch %v, want %v", finishes, tc.wantFinishes)
			}
		})
	}
}

// With a zero decode budget, the only open batch is the one prefill has already started.
func TestEvaluatePauseGate_APeerWithoutAStepOpensNoBatch(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	group := batchGroupFixture{maxUnavailable: "10%", maxSurge: "10%"}
	decoderFirst := keepRatioDecoderFirst(20)
	decoder := batchMemberFixture{desired: 8, step: "0", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 1}
	cases := []struct {
		name     string
		surging  int32
		defaults GroupDefaults
		want     bool
	}{
		{name: "no prefill surge open: the first start waits for the unpause"},
		{name: "one prefill surge open: the second finishes the prefill's batch 1", surging: 1, want: true},
		{name: "two prefill surges open: the third would open batch 2", surging: 2},
		{name: "the ratio rule on, one prefill surge open: the second finishes batch 1", surging: 1, defaults: decoderFirst, want: true},
		{name: "the ratio rule on, no prefill surge open: nothing is open", defaults: decoderFirst},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := batchMemberFixture{desired: 12, surge: "10%", strategy: v1beta1.UpdateStrategySurgeThenDrain, surging: tc.surging}
			members := map[v1beta1.ComponentType]batchMemberFixture{eng: engine, dec: decoder}
			isvc := batchService(group, members)
			if got := pauseGateOf(t, isvc, batchClient(t, members), eng, tc.defaults); got != tc.want {
				t.Fatalf("the pause gate answered %v for the prefill side beside a decoder without a step, want %v", got, tc.want)
			}
		})
	}
}
