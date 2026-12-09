package isvcreplay_test

import (
	"path/filepath"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// The operator edits a group while its Instances roll. Each side has its
// own limit on how many pods may stop serving in one batch.
type midRollWalk struct {
	budgetEditWalk
	steps   map[v1beta1.ComponentType]int32
	removed bool
}

const driftTwelveFourRecreateNoRatio = "the sides step 2 prefill beside 1 decode on a 3:1 pair with no ratio rule, so between batches version 2 runs two prefill for each decode: 25 points off at 6:3 and 33.3 at 8:4, past the tolerance of 20, until the decode side finishes"

var midRollWalksGenPDGroupEdits = []midRollWalk{
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-settling", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-settling-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-draining", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-draining-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-rotating", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-rotating-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-last", shape: recreateTen(20, ""), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-last-named-scheduler", shape: recreateTen(20, ""), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-ratio-group-at-settling", shape: recreateTen(20, driftTwelveEightRecreateRatio20), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-ratio-group-at-settling-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateRatio20), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-ratio-group-at-draining", shape: recreateTen(20, driftTwelveEightRecreateRatio20), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-ratio-group-at-draining-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateRatio20), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-ratio-group-at-rotating", shape: recreateTen(20, driftTwelveEightRecreateRatio20), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-ratio-group-at-rotating-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateRatio20), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-ratio-group-at-last", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-ratio-group-at-last-named-scheduler", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twenty-ten-add-ratio-group-at-settling", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twenty-ten-add-ratio-group-at-settling-named-scheduler", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twenty-ten-add-rolling-group-at-rotating", shape: recreateTen(20, ""), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twenty-ten-add-rolling-group-at-rotating-named-scheduler", shape: recreateTen(20, ""), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twenty-four-eight-add-rolling-group-at-last", shape: recreateTen(20, ""), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twenty-four-eight-add-rolling-group-at-last-named-scheduler", shape: recreateTen(20, ""), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-fifteen-fifteen-add-ratio-group-at-last", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-fifteen-fifteen-add-ratio-group-at-last-named-scheduler", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-four-add-rolling-group-at-draining", shape: recreateTen(20, driftTwelveFourRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-four-add-rolling-group-at-draining-named-scheduler", shape: recreateTen(20, driftTwelveFourRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "ConsiderCoordinationGroup"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-remove-rolling-group-at-last", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "RolloutGroupRemovedMidRun"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}, removed: true},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-remove-rolling-group-at-last-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed", "RolloutGroupRemovedMidRun"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}, removed: true},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twenty-ten-remove-ratio-group-at-rotating", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "RolloutGroupRemovedMidRun"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}, removed: true},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twenty-ten-remove-ratio-group-at-rotating-named-scheduler", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed", "RolloutGroupRemovedMidRun"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}, removed: true},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-ratio-rule-at-last", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-add-ratio-rule-at-last-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-tolerance-twenty-to-five-at-last", shape: recreateTen(20, driftTwelveEightRecreateRatio20), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-tolerance-twenty-to-five-at-last-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateRatio20), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-fifteen-fifteen-tolerance-five-to-twenty-at-settling", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-fifteen-fifteen-tolerance-five-to-twenty-at-settling-named-scheduler", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twenty-ten-tolerance-five-to-twenty-at-draining", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twenty-ten-tolerance-five-to-twenty-at-draining-named-scheduler", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-routers-four-remove-ratio-rule-at-settling", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-routers-four-remove-ratio-rule-at-settling-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-remove-ratio-rule-at-draining", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{budgetEditWalk: budgetEditWalk{name: "gen-pd-group-edits-twelve-eight-remove-ratio-rule-at-draining-named-scheduler", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}}, steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
}

// The recorded gate answers must admit each start on the previous tick,
// including when the service waits for a group plan.
func TestGenPDGroupEditsMidRollGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, walk := range midRollWalksGenPDGroupEdits {
		tc, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.name)
		}
		walk := walk
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			ticks, gateEvents, gateRecord, trace := replayBudgetEditWalk(t, tc, walk.budgetEditWalk)
			holdGateRecord(t, filepath.Join("golden", walk.name+".gates"), walk.name, gateRecord)
			assertMidRollWalk(t, walk, ticks)
			assertWalkEvents(t, walk.owes, walk.forbids, recordedEventReasons(trace), gateEvents)
		})
	}
}

func assertMidRollWalk(t *testing.T, walk midRollWalk, ticks []referenceShapeTick) {
	t.Helper()
	opened := 0
	var driftTicks []string
	for i := 1; i < len(ticks); i++ {
		prev, pt := ticks[i-1], ticks[i]
		if pt.runOpen && !prev.runOpen {
			opened++
		}
		assertMidRollStarts(t, walk, prev, pt)
		if picture, off := driftBetweenBatches(walk.budgetEditWalk, pt); off {
			driftTicks = append(driftTicks, picture)
		}
	}
	if walk.removed {
		assertMidRollRemovedEnd(t, walk, ticks[len(ticks)-1])
	} else {
		assertWalkEnd(t, walk.budgetEditWalk, ticks[len(ticks)-1])
	}
	if opened != 1 {
		t.Errorf("%s: the run opened %d times; the edit opens it once", walk.name, opened)
	}
	assertDriftNamed(t, walk.name, walk.shape, driftTicks)
}

// assertMidRollRemovedEnd holds a removal walk's last tick to its end: the
// Instances of both sides on the new version, the replicas' current
// revisions promoted, the run closed and no group standing.
func assertMidRollRemovedEnd(t *testing.T, walk midRollWalk, last referenceShapeTick) {
	t.Helper()
	for _, c := range walk.shape.order {
		for index, row := range last.rows[c] {
			if !row.promoted || row.toward {
				t.Errorf("%s: at the end %s Instance %d is not on the new version", walk.name, c, index)
			}
		}
		if !last.settled[c] {
			t.Errorf("%s: at the end the %s replica has not promoted its current revision", walk.name, c)
		}
	}
	if last.runOpen || !last.closed {
		t.Errorf("%s: at the end the run is still open", walk.name)
	}
	if last.phase != "" {
		t.Errorf("%s: at the end a group still reads %s", walk.name, last.phase)
	}
}

// Each start needs the gate's previous answer. While the service waits
// for a run, the remaining pods must also meet the side's minimum.
func assertMidRollStarts(t *testing.T, walk midRollWalk, prev, pt referenceShapeTick) {
	t.Helper()
	for _, c := range walk.shape.order {
		starts := startsOn(prev, pt, c)
		if starts == 0 {
			continue
		}
		if !prev.runOpen {
			serving := int32(0)
			for _, row := range pt.rows[c] {
				if row.serving {
					serving++
				}
			}
			if minimum := pt.desired[c] - walk.steps[c]; serving < minimum {
				t.Errorf("tick %d: %s started %d Instance(s) with no run open and serves %d of %d, below its own minimum of %d", pt.tick, c, starts, serving, pt.desired[c], minimum)
			}
		}
		for k := int32(0); k < starts; k++ {
			v, ok := prev.answer(c, k)
			if !ok {
				t.Errorf("tick %d: %s started %d Instance(s) but the record of tick %d has no answer with %d already taken", pt.tick, c, starts, prev.tick, k)
				continue
			}
			if !v.allowed {
				t.Errorf("tick %d: %s started %d Instance(s), but on tick %d the gate refused the start with %d already taken: gate=%s reason=%q", pt.tick, c, starts, prev.tick, k, v.gate, v.reason)
			}
		}
	}
}

func init() {
	declareCountedBetweenBatches("TestGenPDGroupEditsMidRollGateProbe", func() []driftRow {
		rows := make([]driftRow, 0, len(midRollWalksGenPDGroupEdits))
		for _, walk := range midRollWalksGenPDGroupEdits {
			rows = append(rows, driftRow{walk: walk.name, knownDrift: walk.shape.knownDrift})
		}
		return rows
	})
}
