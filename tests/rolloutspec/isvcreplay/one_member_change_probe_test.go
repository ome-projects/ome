package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// oneMemberChangeScenario is one timeline in which the template of one
// member of a group changes while the other members keep theirs: the
// members whose template changes, in the order the timeline changes them,
// and each member's own strategy. Every member steps one Instance at a
// time on its own budget (maxSurge 1 on a surging member, maxUnavailable 1
// otherwise) and the group names no budget.
type oneMemberChangeScenario struct {
	name       string
	changed    []v1beta1.ComponentType
	strategies map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType
}

var (
	surges   = workloadtypes.UpdateStrategySurgeThenDrain
	rebuilds = workloadtypes.UpdateStrategyRecreatePod
	patches  = workloadtypes.UpdateStrategyInPlaceIfPossible
	eng      = v1beta1.EngineComponent
	dec      = v1beta1.DecoderComponent
	rtr      = v1beta1.RouterComponent
)

// members are the Components a one-member scenario may carry, in the order
// the record lists them.
var members = []v1beta1.ComponentType{eng, dec, rtr}

// oneMemberChangeScenarios are the whole-service timelines of a change to
// one member alone, under each kind of group the engine coordinates: a
// rollingUpdate group paced per member, the same group with maintainRatio,
// a blueGreen group and a Sequential chain, with the routers outside the
// group, inside it, or absent; then the two changes in turn, the second
// change landing mid-roll, and a change beside a scale-up of the member
// that keeps its template.
var oneMemberChangeScenarios = []oneMemberChangeScenario{
	{"prefill-decode-rolling-decoder-only-change-routers-outside", []v1beta1.ComponentType{dec},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: rebuilds, dec: rebuilds, rtr: surges}},
	{"prefill-decode-rolling-engine-only-change-router-in-the-group", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: surges, rtr: surges}},
	{"prefill-decode-ratio-engine-only-change-router-in-the-group", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: surges, rtr: surges}},
	{"prefill-decode-ratio-decoder-only-change", []v1beta1.ComponentType{dec},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: rebuilds, dec: rebuilds}},
	{"prefill-decode-surge-twelve-eight-decoder-only-change", []v1beta1.ComponentType{dec},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: surges}},
	{"prefill-decode-ratio-router-in-the-group-changed-alone", []v1beta1.ComponentType{rtr},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: rebuilds, dec: rebuilds, rtr: surges}},
	{"prefill-decode-bluegreen-engine-only-change", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: rebuilds, dec: rebuilds}},
	{"prefill-decode-bluegreen-decoder-only-change-router-in-the-group", []v1beta1.ComponentType{dec},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: surges, rtr: surges}},
	{"prefill-decode-bluegreen-router-in-the-group-changed-alone", []v1beta1.ComponentType{rtr},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: patches, dec: patches, rtr: patches}},
	{"sequential-chain-first-member-changed-alone", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: rebuilds}},
	{"sequential-chain-later-member-changed-alone", []v1beta1.ComponentType{dec},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: rebuilds, dec: rebuilds}},
	{"sequential-chain-last-member-router-changed-alone", []v1beta1.ComponentType{rtr},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: rebuilds, rtr: surges}},
	{"prefill-decode-rolling-engine-then-decoder-changed-in-turn", []v1beta1.ComponentType{eng, dec},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: surges, rtr: surges}},
	{"prefill-decode-rolling-decoder-changed-while-the-engine-rolls", []v1beta1.ComponentType{eng, dec},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: surges, rtr: surges}},
	{"prefill-decode-rolling-engine-only-change-beside-a-decoder-scale-up", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: surges, rtr: surges}},
	// The walks at two more counts: 4 prefill and 4 decode, and 6 prefill
	// and 2 decode with the whole member moved in one step.
	{"prefill-decode-four-four-rolling-engine-only-change", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: rebuilds}},
	{"prefill-decode-four-four-rolling-decoder-only-change-router-in-the-group", []v1beta1.ComponentType{dec},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: surges, rtr: surges}},
	{"prefill-decode-four-four-ratio-engine-only-change", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: surges}},
	{"prefill-decode-four-four-ratio-engine-only-change-router-in-the-group", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: rebuilds, dec: rebuilds, rtr: surges}},
	{"prefill-decode-four-four-ratio-decoder-only-change", []v1beta1.ComponentType{dec},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: rebuilds, dec: rebuilds}},
	{"prefill-decode-four-four-bluegreen-engine-only-change", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: rebuilds, dec: rebuilds}},
	{"prefill-decode-four-four-bluegreen-engine-only-change-router-in-the-group", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: surges, dec: surges, rtr: surges}},
	{"prefill-decode-four-four-bluegreen-decoder-only-change", []v1beta1.ComponentType{dec},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: patches, dec: patches}},
	{"sequential-chain-four-four-first-member-changed-alone", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: patches, dec: patches}},
	{"sequential-chain-six-two-later-member-changed-alone", []v1beta1.ComponentType{dec},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: rebuilds, dec: rebuilds}},
	{"prefill-decode-six-two-rolling-engine-only-change", []v1beta1.ComponentType{eng},
		map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: rebuilds, dec: rebuilds}},
}

// shape is the mixed shape the probe reads the scenario with: each member
// on its own strategy, stepping one Instance at a time, no operator rule.
func (sc oneMemberChangeScenario) shape() mixedShape {
	steps := map[v1beta1.ComponentType]int32{}
	unavailable := map[v1beta1.ComponentType]int32{}
	for c, strategy := range sc.strategies {
		steps[c] = 1
		if strategy != surges {
			unavailable[c] = 1
		}
	}
	return mixedShape{strategies: sc.strategies, steps: steps, unavailable: unavailable, defaults: coordination.GroupDefaults{}}
}

// TestOneMemberChangeGateProbe replays the one-member timelines with the
// observer on, records what the production update gate answers a start of
// every member, the changed one and the ones that keep their template, on
// its own mechanism with none and then one of its own moves open, holds
// the record to golden/<scenario>.gates, and holds the walk to
// assertOneMemberRollsAlone.
func TestOneMemberChangeGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, sc := range oneMemberChangeScenarios {
		tc, ok := byName[sc.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", sc.name)
		}
		sc := sc
		t.Run(sc.name, func(t *testing.T) {
			parallelRow(t)
			var out strings.Builder
			var ticks []probeTick
			shape := sc.shape()
			observe := func(view replay.TickView) {
				text, answers := describeOneMemberTick(t, view, shape)
				out.WriteString(text)
				ticks = append(ticks, probeTickOf(view, answers))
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
				t.Fatalf("the probe changed the trace of %s", tc.name)
			}
			assertGateRecord(t, tc.name, filepath.Join("golden", tc.name+".gates"), out.String())
			assertOneMemberRollsAlone(t, sc, ticks)
		})
	}
}

// describeOneMemberTick renders one tick of the probe: every member's pods
// by revision and its published counters, the group's phase, and the
// gate's answer to a start of each member with none and with one of its
// own moves open; a member that keeps its template is asked about a start
// toward the revision it already runs, which is what the gate would hear
// from a replica controller that found nothing to move.
func describeOneMemberTick(t *testing.T, view replay.TickView, shape mixedShape) (string, []gateAnswer) {
	t.Helper()
	var b strings.Builder
	at := view.Now.Sub(replay.DefaultOptions().Start)
	fmt.Fprintf(&b, "tick=%d now=t+%s\n", view.Tick, at)
	for _, c := range members {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		fmt.Fprintf(&b, "tick=%d %s pods %s\n", view.Tick, c, podsByVersion(view.Pods[c]))
		fmt.Fprintf(&b, "tick=%d %s replica current=%s update=%s replicas=%d ready=%d serving=%d updated=%d\n", view.Tick, c,
			query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision), query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision),
			ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.UpdatedReplicas)
	}
	fmt.Fprintf(&b, "tick=%d group %s%s\n", view.Tick, groupSummary(view.Service), ratioHoldSummary(view.Service))
	reads := mixedReader(t, view, shape)
	answers := askUpdateGates(t, &b, view, shape, reads, members)
	return b.String(), answers
}

// ratioHoldSummary names the group's ratio-hold reading when the status
// carries one: the field the ratio event names.
func ratioHoldSummary(isvc *v1beta1.InferenceService) string {
	if isvc.Status.RolloutCoordination == nil || len(isvc.Status.RolloutCoordination.Groups) == 0 {
		return ""
	}
	if isvc.Status.RolloutCoordination.Groups[0].SurgeHeldByRatio {
		return " surgeHeldByRatio=true"
	}
	return ""
}

// assertOneMemberRollsAlone holds the record to the story of a change to
// one member alone. Every start the timeline stages for a changed member
// was admitted by the gate on the tick before it, asked with none of that
// member's own moves open. In a timeline with one changed member, on every
// tick with the run's plan recorded where that member has nothing open and
// an Instance left to move, its next start is admitted: no gate of the
// group, not the ratio rule, not the pairing rule, not the chain, holds it
// on a member that has nothing to roll. At the end of the timeline every
// member's Instances run its update revision and no run is open.
func assertOneMemberRollsAlone(t *testing.T, sc oneMemberChangeScenario, ticks []probeTick) {
	t.Helper()
	if len(ticks) == 0 {
		t.Fatalf("%s: no tick was observed", sc.name)
	}
	if staged := countStagedStartsAdmitted(t, sc, ticks); staged == 0 {
		t.Fatalf("%s: the timeline stages no start of a changed member under a recorded plan", sc.name)
	}
	if len(sc.changed) == 1 {
		if idle := countIdleStartsAdmitted(t, sc.changed[0], ticks); idle == 0 {
			t.Fatalf("%s: no tick with the plan recorded shows the %s with nothing open and an Instance left to move", sc.name, sc.changed[0])
		}
	}
	assertEveryMemberSettled(t, sc.name, ticks[len(ticks)-1])
}

// countStagedStartsAdmitted counts the starts the timeline stages for a
// changed member under a recorded plan and fails on one the gate denied on
// the tick before, asked with none of that member's own moves open.
func countStagedStartsAdmitted(t *testing.T, sc oneMemberChangeScenario, ticks []probeTick) int {
	t.Helper()
	staged := 0
	for i := 1; i < len(ticks); i++ {
		prev, pt := &ticks[i-1], &ticks[i]
		if !prev.planRecorded {
			continue
		}
		for _, c := range sc.changed {
			if pt.started[c] <= prev.started[c] {
				continue
			}
			staged++
			v, ok := prev.answer(c, 0)
			if !ok {
				t.Fatalf("tick %d: the %s was not asked", prev.tick, c)
			}
			if !v.allowed {
				t.Errorf("tick %d: the timeline starts a %s Instance that the gate denied on the tick before; got gate=%s reason=%q", pt.tick, c, v.gate, v.reason)
			}
		}
	}
	return staged
}

// countIdleStartsAdmitted counts the ticks with the plan recorded on which
// the changed member has nothing open and an Instance left to move, and
// fails on one where its next start is denied.
func countIdleStartsAdmitted(t *testing.T, c v1beta1.ComponentType, ticks []probeTick) int {
	t.Helper()
	idle := 0
	for i := range ticks {
		pt := &ticks[i]
		if !pt.planRecorded || pt.started[c] != pt.promoted[c] || pt.promoted[c] >= pt.desired[c] {
			continue
		}
		idle++
		v, ok := pt.answer(c, 0)
		if !ok {
			t.Fatalf("tick %d: the %s was not asked", pt.tick, c)
		}
		if !v.allowed {
			t.Errorf("tick %d: the %s rolls alone with nothing open and must be admitted its next start; got gate=%s reason=%q", pt.tick, c, v.gate, v.reason)
		}
	}
	return idle
}

// assertEveryMemberSettled holds the last tick: no run is open and every
// member's Instances run its update revision.
func assertEveryMemberSettled(t *testing.T, name string, last probeTick) {
	t.Helper()
	if last.planRecorded {
		t.Errorf("%s: the run is still open at the end of the timeline", name)
	}
	for c, desired := range last.desired {
		if last.promoted[c] != desired {
			t.Errorf("%s: %s ends with %d of %d Instances on its update revision", name, c, last.promoted[c], desired)
		}
	}
}
