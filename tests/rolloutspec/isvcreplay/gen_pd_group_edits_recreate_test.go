package isvcreplay_test

import (
	"context"
	"slices"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// A recreate idle walk with a group standing: the push opens one run under
// the edited plan, or no run when the edit removed the group. tolerance is
// nil when no ratio rule stands after the edit.
type genPDGroupEditsRecreateWalk struct {
	name      string
	tolerance *int64
}

func int64Ptr(v int64) *int64 { return &v }

var genPDGroupEditsRecreateWalks = []genPDGroupEditsRecreateWalk{
	{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-idle"},
	{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-idle-named-scheduler"},
	{name: "gen-pd-group-edits-twelve-eight-remove-ratio-rule-at-idle"},
	{name: "gen-pd-group-edits-twelve-eight-remove-ratio-rule-at-idle-named-scheduler"},
	{name: "gen-pd-group-edits-twelve-eight-add-ratio-rule-at-idle", tolerance: int64Ptr(20)},
	{name: "gen-pd-group-edits-twelve-eight-add-ratio-rule-at-idle-named-scheduler", tolerance: int64Ptr(20)},
	{name: "gen-pd-group-edits-twenty-four-eight-tolerance-five-to-twenty-at-idle", tolerance: int64Ptr(20)},
	{name: "gen-pd-group-edits-twenty-four-eight-tolerance-five-to-twenty-at-idle-named-scheduler", tolerance: int64Ptr(20)},
	{name: "gen-pd-group-edits-thirty-ten-remove-ratio-rule-at-idle"},
	{name: "gen-pd-group-edits-thirty-ten-remove-ratio-rule-at-idle-named-scheduler"},
}

// The operator edits the group while its pods serve version 1, then pushes
// version 2 to both sides. The run the push opens applies the edited plan.
func TestGenPDGroupEditsRecreateAtIdle(t *testing.T) {
	for _, walk := range genPDGroupEditsRecreateWalks {
		t.Run(walk.name, func(t *testing.T) {
			var ticks []ruleEditTick
			var quiet genPDGroupEditsQuiet
			s := scenarioNamed(t, walk.name).scenario
			genPDGroupEditsCheckPush(t, s)
			observe := func(view replay.TickView) {
				rt := ruleEditTickOf(view, nil)
				ticks = append(ticks, rt)
				genPDGroupEditsCheckQuiet(t, &quiet, view, s.Timeline[view.Tick-1], rt.runID)
				if rt.runID != "" {
					genPDGroupEditsCheckRecreateRun(t, view, walk.tolerance)
				}
				if view.Tick < len(s.Timeline) {
					genPDGroupEditsCheckRecreateSteps(t, view, s.Timeline[view.Tick], batchOrderCases()[walk.name])
				}
			}
			trace, err := replay.Run(context.Background(), s, replay.Options{Observer: observe})
			if err != nil {
				t.Fatal(err)
			}
			events := recordedEventReasons(trace)
			if events["RolloutRunOpened"] != 1 || events["RolloutRunClosed"] != 1 {
				t.Fatalf("the push opened %d runs and closed %d", events["RolloutRunOpened"], events["RolloutRunClosed"])
			}
			assertOneRunClosesCompleted(t, ticks)
		})
	}
}

func genPDGroupEditsCheckRecreateRun(t *testing.T, view replay.TickView, tolerance *int64) {
	t.Helper()
	groups := view.Service.Status.Rollout.ActiveRun.Plan.Groups
	if len(groups) != 1 {
		t.Fatalf("tick %d opened a run with %d groups", view.Tick, len(groups))
	}
	g := groups[0].Group
	if g.RollingUpdate == nil || !slices.Contains(g.Components, v1beta1.EngineComponent) ||
		!slices.Contains(g.Components, v1beta1.DecoderComponent) {
		t.Fatalf("tick %d run does not cover prefill and decode", view.Tick)
	}
	if tolerance == nil {
		if g.MaintainRatio != nil {
			t.Fatalf("tick %d run carries a ratio rule the edit removed", view.Tick)
		}
		return
	}
	if g.MaintainRatio == nil || g.MaintainRatio.Tolerance == nil ||
		int64(*g.MaintainRatio.Tolerance) != *tolerance {
		t.Fatalf("tick %d run does not apply the edited tolerance %d", view.Tick, *tolerance)
	}
}

// A removal walk: the edit takes the group away, so the push opens no run
// and the sides roll under their own budgets. steps names the side's own
// maxUnavailable count: the serving minimum below its full count.
type genPDGroupEditsRemovalWalk struct {
	name  string
	steps map[v1beta1.ComponentType]int32
}

var genPDGroupEditsRemovalWalks = []genPDGroupEditsRemovalWalk{
	{name: "gen-pd-group-edits-twelve-eight-remove-ratio-group-at-idle", steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{name: "gen-pd-group-edits-twelve-eight-remove-ratio-group-at-idle-named-scheduler", steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{name: "gen-pd-group-edits-twelve-eight-remove-rolling-group-at-idle", steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{name: "gen-pd-group-edits-twelve-eight-remove-rolling-group-at-idle-named-scheduler", steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{name: "gen-pd-group-edits-twenty-ten-remove-rolling-group-at-idle", steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{name: "gen-pd-group-edits-twenty-ten-remove-rolling-group-at-idle-named-scheduler", steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{name: "gen-pd-group-edits-twelve-four-remove-ratio-group-at-idle", steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
	{name: "gen-pd-group-edits-twelve-four-remove-ratio-group-at-idle-named-scheduler", steps: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1}},
}

// The operator removes the group while its pods serve version 1, then
// pushes version 2 to both sides. No run opens, and the sides keep their
// own 10 percent of pods out of service at most.
func TestGenPDGroupEditsRemovalAtIdle(t *testing.T) {
	for _, walk := range genPDGroupEditsRemovalWalks {
		t.Run(walk.name, func(t *testing.T) {
			var quiet genPDGroupEditsQuiet
			s := scenarioNamed(t, walk.name).scenario
			genPDGroupEditsCheckPush(t, s)
			observe := func(view replay.TickView) {
				rt := ruleEditTickOf(view, nil)
				if rt.runID != "" {
					t.Fatalf("tick %d opened a run with no group standing", view.Tick)
				}
				genPDGroupEditsCheckQuiet(t, &quiet, view, s.Timeline[view.Tick-1], rt.runID)
				genPDGroupEditsCheckOwnBudget(t, view, walk.steps)
				if view.Tick < len(s.Timeline) {
					genPDGroupEditsCheckRecreateSteps(t, view, s.Timeline[view.Tick], batchOrderCases()[walk.name])
				}
			}
			trace, err := replay.Run(context.Background(), s, replay.Options{Observer: observe})
			if err != nil {
				t.Fatal(err)
			}
			events := recordedEventReasons(trace)
			if events["RolloutRunOpened"] != 0 || events["RolloutRunClosed"] != 0 {
				t.Fatalf("the push opened %d runs and closed %d", events["RolloutRunOpened"], events["RolloutRunClosed"])
			}
		})
	}
}

// A replacement can start after OME publishes its target and admits the drain.
// It can finish after the new pod serves.
func genPDGroupEditsCheckRecreateSteps(t *testing.T, view replay.TickView, next replay.Tick, kase batchOrderCase) {
	t.Helper()
	taken := map[v1beta1.ComponentType]int32{}
	for _, event := range next.Events {
		if event.ID == replay.RecreateStarted {
			role := v1beta1.ComponentType(event.Args.Component)
			ir := view.Replicas[role]
			if ir == nil || ir.Status.UpdateRevision == "" || ir.Status.UpdateRevision == ir.Status.CurrentRevision {
				t.Fatalf("tick %d starts %s before the replica publishes a new revision", next.Tick, role)
			}
			checkServicePushStart(t, view, role, taken[role], kase)
			taken[role]++
		}
		if event.ID != "member.oldPodsGone" {
			continue
		}
		role := v1beta1.ComponentType(event.Args.Component)
		ir := view.Replicas[role]
		index := *event.Args.Index
		serves := false
		for _, pod := range view.Pods[role] {
			idx, ok := query.InstanceIdxFromLabels(pod)
			if !ok || idx != index || !servingPod(pod) {
				continue
			}
			if pod.Labels[query.LabelRevisionHash] == query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision) {
				serves = true
			}
		}
		if !serves {
			t.Fatalf("tick %d promotes %s %d before its replacement serves", next.Tick, role, index)
		}
	}
}

func genPDGroupEditsCheckOwnBudget(t *testing.T, view replay.TickView, steps map[v1beta1.ComponentType]int32) {
	t.Helper()
	for role, step := range steps {
		ir := view.Replicas[role]
		if ir == nil || ir.Spec.Replicas == nil {
			continue
		}
		serving := int32(0)
		for _, pod := range view.Pods[role] {
			if servingPod(pod) {
				serving++
			}
		}
		if minimum := *ir.Spec.Replicas - step; serving < minimum {
			t.Fatalf("tick %d serves %d of %d %s pods, below the side's own minimum of %d", view.Tick, serving, *ir.Spec.Replicas, role, minimum)
		}
	}
}

// Both pod templates receive the new revision annotation in one service write.
func genPDGroupEditsCheckPush(t *testing.T, s *replay.Scenario) {
	t.Helper()
	writes := 0
	for _, tick := range s.Timeline {
		for _, e := range tick.Events {
			switch e.ID {
			case "spec.revision":
				t.Fatalf("tick %d changes an individual image during the annotation roll", tick.Tick)
			case replay.TemplateAnnotations:
				writes++
				parts := e.Args.Annotations
				if len(parts) != 2 {
					t.Fatalf("tick %d must update the two pod templates", tick.Tick)
				}
				for _, side := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
					annotations := parts[string(side)]
					value := annotations["perm.test/rev"]
					mode := annotations[constants.DeploymentMode]
					if mode == nil || *mode != string(constants.OMENative) || value == nil || *value != "v2" || len(annotations) != 2 {
						t.Fatalf("tick %d must set the revision annotation on both pod templates", tick.Tick)
					}
				}
			}
		}
	}
	if writes != 1 {
		t.Fatalf("the service received %d template writes, want one", writes)
	}
}
