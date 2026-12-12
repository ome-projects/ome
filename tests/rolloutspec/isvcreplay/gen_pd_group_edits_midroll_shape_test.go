package isvcreplay_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/rolloutrun"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// midRollShape says when the edit lands and what the run records. moment is
// the case's moment; planTol is the tolerance the run's plan carries (-1 for
// no ratio rule), the pre-edit rule when the edit lands while the run is
// open; liveTol is the tolerance the live service carries after the edit
// (-1 for no ratio rule, -2 for no group); after carries the same asked
// tolerance as a pointer (nil for no ratio rule); drift is true when the
// status reads drift until the run closes, which only a group removal
// does: a rule edit mid-run changes neither the recorded plan nor the
// drift status.
type midRollShape struct {
	moment  string
	after   *int32
	planTol int64
	liveTol int64
	drift   bool
	routers bool
}

var midRollShapes = map[string]midRollShape{
	"gen-pd-group-edits-twelve-eight-add-rolling-group-at-settling":              {moment: "settling", planTol: -1, liveTol: -1},
	"gen-pd-group-edits-twelve-eight-add-rolling-group-at-draining":              {moment: "draining", planTol: -1, liveTol: -1},
	"gen-pd-group-edits-twelve-eight-add-rolling-group-at-rotating":              {moment: "rotating", planTol: -1, liveTol: -1},
	"gen-pd-group-edits-twelve-eight-add-rolling-group-at-last":                  {moment: "last", planTol: -1, liveTol: -1},
	"gen-pd-group-edits-twelve-eight-add-ratio-group-at-settling":                {after: ptr.To[int32](20), moment: "settling", planTol: 20, liveTol: 20},
	"gen-pd-group-edits-twelve-eight-add-ratio-group-at-draining":                {after: ptr.To[int32](20), moment: "draining", planTol: 20, liveTol: 20},
	"gen-pd-group-edits-twelve-eight-add-ratio-group-at-rotating":                {after: ptr.To[int32](20), moment: "rotating", planTol: 20, liveTol: 20},
	"gen-pd-group-edits-twelve-eight-add-ratio-group-at-last":                    {after: ptr.To[int32](20), moment: "last", planTol: 20, liveTol: 20},
	"gen-pd-group-edits-twenty-ten-add-ratio-group-at-settling":                  {after: ptr.To[int32](20), moment: "settling", planTol: 20, liveTol: 20},
	"gen-pd-group-edits-twenty-ten-add-rolling-group-at-rotating":                {moment: "rotating", planTol: -1, liveTol: -1},
	"gen-pd-group-edits-twenty-four-eight-add-rolling-group-at-last":             {moment: "last", planTol: -1, liveTol: -1},
	"gen-pd-group-edits-fifteen-fifteen-add-ratio-group-at-last":                 {after: ptr.To[int32](20), moment: "last", planTol: 20, liveTol: 20},
	"gen-pd-group-edits-twelve-four-add-rolling-group-at-draining":               {moment: "draining", planTol: -1, liveTol: -1},
	"gen-pd-group-edits-twelve-eight-remove-rolling-group-at-last":               {moment: "last", planTol: -1, liveTol: -2, drift: true},
	"gen-pd-group-edits-twenty-ten-remove-ratio-group-at-rotating":               {moment: "rotating", planTol: 20, liveTol: -2, drift: true},
	"gen-pd-group-edits-twelve-eight-add-ratio-rule-at-last":                     {after: ptr.To[int32](20), moment: "last", planTol: -1, liveTol: 20},
	"gen-pd-group-edits-twelve-eight-tolerance-twenty-to-five-at-last":           {after: ptr.To[int32](5), moment: "last", planTol: 20, liveTol: 5},
	"gen-pd-group-edits-fifteen-fifteen-tolerance-five-to-twenty-at-settling":    {after: ptr.To[int32](20), moment: "settling", planTol: 20, liveTol: 20},
	"gen-pd-group-edits-twenty-ten-tolerance-five-to-twenty-at-draining":         {after: ptr.To[int32](20), moment: "draining", planTol: 5, liveTol: 20},
	"gen-pd-group-edits-twelve-eight-routers-four-remove-ratio-rule-at-settling": {moment: "settling", planTol: -1, liveTol: -1, routers: true},
	"gen-pd-group-edits-twelve-eight-remove-ratio-rule-at-draining":              {moment: "draining", planTol: 5, liveTol: -1},
}

// TestGenPDGroupEditsMidRollShape holds the mid-roll walks to the case's
// moment: the push, the edit and the first starts sit on the ticks the
// moment names, the run the edit opens (or keeps) records the expected plan,
// the live service carries the edited group from the edit on, the run keeps
// one identity and closes Completed, and a removal walk shows the drift
// until the run closes.
//
// With ROLLOUT_LOCK_SCENARIO_SHARD=k/n the test replays the k-th of n parts
// of midRollWalksGenPDGroupEdits, dealt out by position. Every run reads the
// list in the same order, so the n parts together replay every walk once.
func TestGenPDGroupEditsMidRollShape(t *testing.T) {
	shard := scenarioShard(t)
	for i, walk := range midRollWalksGenPDGroupEdits {
		if !shard.Owns(i) {
			continue
		}
		stem := strings.TrimSuffix(walk.name, "-named-scheduler")
		shape, ok := midRollShapes[stem]
		if !ok {
			t.Fatalf("walk %s names no moment", walk.name)
		}
		t.Run(walk.name, func(t *testing.T) {
			runMidRollShapeWalk(t, walk, shape)
		})
	}
}

// runMidRollShapeWalk replays one mid-roll walk and holds the replay to the
// walk's shape: the staged ticks, the run's recorded plan, one run that
// closes Completed, and the drift the edit leaves.
func runMidRollShapeWalk(t *testing.T, walk midRollWalk, shape midRollShape) {
	t.Helper()
	s := scenarioNamed(t, walk.name).scenario
	genPDGroupEditsCheckPush(t, s)
	push, edit, firstStart, firstCreate := midRollStagedTicks(t, s)
	watch := &midRollShapeWatch{t: t, walk: walk, shape: shape, scenario: s, edit: edit}
	trace, err := replay.Run(context.Background(), s, replay.Options{Observer: watch.observe})
	if err != nil {
		t.Fatal(err)
	}
	assertMidRollMoment(t, walk.name, shape, watch.ticks, push, edit, firstStart, firstCreate)
	assertMidRollPlan(t, walk.name, shape, watch.firstRun)
	assertOneRunClosesCompleted(t, watch.ticks)
	assertMidRollOpeningEvents(t, trace, watch.firstRun.Service.Status.Rollout.ActiveRun.RunID)
	assertMidRollDriftTrace(t, shape, trace)
}

// The recorder can repeat an opening event. Every opening must name the run the service reported.
func assertMidRollOpeningEvents(t *testing.T, trace, runID string) {
	t.Helper()
	for line := range strings.SplitSeq(trace, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 || fields[1] != "event" || fields[3] != rolloutrun.EventRunOpened {
			continue
		}
		if len(fields) < 6 || fields[4] != "run" || fields[5] != runID {
			t.Errorf("opening event %q does not name the active run %s", line, runID)
		}
	}
}

// midRollShapeWatch gathers one walk's ticks while the replay runs.
type midRollShapeWatch struct {
	t        *testing.T
	walk     midRollWalk
	shape    midRollShape
	scenario *replay.Scenario
	edit     int
	ticks    []ruleEditTick
	firstRun replay.TickView
	foundRun bool
	routers  map[string]string
}

func (w *midRollShapeWatch) observe(view replay.TickView) {
	w.t.Helper()
	if view.Tick >= w.edit {
		genPDGroupEditsCheckRequest(w.t, view, !w.walk.removed, w.shape.after)
	}
	if view.Tick < len(w.scenario.Timeline) {
		genPDGroupEditsCheckRecreateSteps(w.t, view, w.scenario.Timeline[view.Tick], batchOrderCases()[w.walk.name])
	}
	rt := ruleEditTickOf(view, nil)
	w.ticks = append(w.ticks, rt)
	if rt.runID != "" && !w.foundRun {
		w.firstRun, w.foundRun = view, true
	}
	if view.Tick >= w.edit {
		assertMidRollLiveGroup(w.t, w.shape, view)
	}
	if w.shape.routers {
		w.routers = genPDGroupEditsCheckRoutersKept(w.t, w.routers, view)
	}
}

// assertMidRollDriftTrace holds the trace to the drift the edit leaves: a
// removal walk reads it, every other walk reads none.
func assertMidRollDriftTrace(t *testing.T, shape midRollShape, trace string) {
	t.Helper()
	if shape.drift && !strings.Contains(trace, "SpecNewerThanRun") {
		t.Errorf("the removal lands while the run is open but the trace never reads SpecNewerThanRun")
	}
	if !shape.drift && strings.Contains(trace, "SpecNewerThanRun") {
		t.Errorf("the trace reads SpecNewerThanRun where the walk expects none")
	}
}

func genPDGroupEditsCheckRequest(t *testing.T, view replay.TickView, grouped bool, tolerance *int32) {
	t.Helper()
	spec := view.Service.Spec.Rollout
	if (spec != nil && len(spec.Groups) > 0) != grouped {
		t.Fatalf("tick %d did not publish the edited group", view.Tick)
	}
	if !grouped {
		return
	}
	g := spec.Groups[0]
	if len(spec.Groups) != 1 || len(g.Components) != 2 || g.RollingUpdate == nil ||
		!slices.Contains(g.Components, v1beta1.EngineComponent) || !slices.Contains(g.Components, v1beta1.DecoderComponent) {
		t.Fatalf("tick %d must put prefill and decode in one rolling group", view.Tick)
	}
	if (g.MaintainRatio == nil) != (tolerance == nil) || g.MaintainRatio != nil && !ptr.Equal(g.MaintainRatio.Tolerance, tolerance) {
		t.Fatalf("tick %d did not publish the edited ratio tolerance", view.Tick)
	}
}

func midRollStagedTicks(t *testing.T, s *replay.Scenario) (push, edit, firstStart, firstCreate int) {
	t.Helper()
	for i, tick := range s.Timeline {
		for _, e := range tick.Events {
			switch e.ID {
			case replay.TemplateAnnotations:
				if push == 0 {
					push = i + 1
				}
			case "spec.planEdit":
				if edit == 0 {
					edit = i + 1
				}
			case "member.recreateStarted":
				if firstStart == 0 {
					firstStart = i + 1
				}
			case "member.surgePodCreated":
				if firstCreate == 0 {
					firstCreate = i + 1
				}
			}
		}
	}
	if push == 0 || edit == 0 || firstStart == 0 || firstCreate == 0 {
		t.Fatalf("staged ticks push=%d edit=%d firstStart=%d firstCreate=%d", push, edit, firstStart, firstCreate)
	}
	return push, edit, firstStart, firstCreate
}

func assertMidRollMoment(t *testing.T, name string, shape midRollShape, ticks []ruleEditTick, push, edit, firstStart, firstCreate int) {
	t.Helper()
	switch shape.moment {
	case "settling":
		if edit != push+1 || firstStart <= edit {
			t.Errorf("settling stages the edit the tick after the push and starts after it: push=%d edit=%d firstStart=%d", push, edit, firstStart)
		}
	case "draining":
		if firstStart != push+2 && firstStart != push+3 || edit != firstStart+1 {
			t.Errorf("draining starts the first batch, then stages the edit as the first version-1 pods leave: push=%d edit=%d firstStart=%d", push, edit, firstStart)
		}
	case "rotating":
		if firstCreate != firstStart+1 || edit != firstCreate+1 {
			t.Errorf("rotating stages the edit the tick after the first version-2 pods are created: firstStart=%d firstCreate=%d edit=%d", firstStart, firstCreate, edit)
		}
	case "last":
		if edit < 2 || edit-1 > len(ticks) {
			t.Fatalf("last stages the edit at tick %d of %d", edit, len(ticks))
		}
		var promoted, desired int32
		for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			promoted += ticks[edit-2].promoted[c]
			desired += ticks[edit-2].desired[c]
		}
		if promoted != desired-1 {
			t.Errorf("last stages the edit with one Instance still on version 1: %d of %d promoted on tick %d", promoted, desired, edit-1)
		}
	}
	_ = name
}

// assertMidRollPlan holds the run the walk opens to the expected recorded
// plan: one group over prefill and decode with the expected ratio tolerance,
// or none. A walk whose edit lands mid-run records the pre-edit rule; the trace check beside
// this one holds it to the drift the edit leaves.
func assertMidRollPlan(t *testing.T, name string, shape midRollShape, firstRun replay.TickView) {
	t.Helper()
	if firstRun.Service == nil {
		t.Fatalf("%s: no tick opened a run", name)
	}
	rollout := firstRun.Service.Status.Rollout
	if rollout == nil || rollout.ActiveRun == nil {
		t.Fatalf("%s: no tick opened a run", name)
	}
	groups := rollout.ActiveRun.Plan.Groups
	if len(groups) != 1 {
		t.Fatalf("tick %d opened a run with %d groups", firstRun.Tick, len(groups))
	}
	g := groups[0].Group
	if g.RollingUpdate == nil || !slices.Contains(g.Components, v1beta1.EngineComponent) ||
		!slices.Contains(g.Components, v1beta1.DecoderComponent) {
		t.Fatalf("tick %d run does not cover prefill and decode", firstRun.Tick)
	}
	if shape.planTol < 0 {
		if g.MaintainRatio != nil {
			t.Fatalf("tick %d run carries a ratio rule the walk's rule leaves out", firstRun.Tick)
		}
		return
	}
	if g.MaintainRatio == nil || g.MaintainRatio.Tolerance == nil ||
		int64(*g.MaintainRatio.Tolerance) != shape.planTol {
		t.Fatalf("tick %d run does not record tolerance %d", firstRun.Tick, shape.planTol)
	}
}

// assertMidRollLiveGroup holds the live service to the group the operator's
// edit leaves: one group over prefill and decode with the asked tolerance,
// no ratio rule when the edit removes it, and no group when the edit takes
// it away. The run keeps its own plan; this reads the operator's request.
func assertMidRollLiveGroup(t *testing.T, shape midRollShape, view replay.TickView) {
	t.Helper()
	rollout := view.Service.Spec.Rollout
	if shape.liveTol == -2 {
		if rollout != nil && len(rollout.Groups) != 0 {
			t.Fatalf("tick %d still names %d group(s) after the removal", view.Tick, len(rollout.Groups))
		}
		return
	}
	if rollout == nil || len(rollout.Groups) != 1 {
		t.Fatalf("tick %d names no group after the edit", view.Tick)
	}
	g := rollout.Groups[0]
	if len(g.Components) != 2 || !slices.Contains(g.Components, v1beta1.EngineComponent) ||
		!slices.Contains(g.Components, v1beta1.DecoderComponent) {
		t.Fatalf("tick %d group does not cover prefill and decode", view.Tick)
	}
	if shape.liveTol < 0 {
		if g.MaintainRatio != nil {
			t.Fatalf("tick %d service carries a ratio rule the edit leaves out", view.Tick)
		}
		return
	}
	if g.MaintainRatio == nil || g.MaintainRatio.Tolerance == nil ||
		int64(*g.MaintainRatio.Tolerance) != shape.liveTol {
		t.Fatalf("tick %d did not publish the edited ratio tolerance %d", view.Tick, shape.liveTol)
	}
}

// genPDGroupEditsCheckRoutersKept holds the routers outside the group to
// their idle posts: the 4 router pods serve version 1 from the first tick
// to the last, and no pod is created, deleted or relabelled.
func genPDGroupEditsCheckRoutersKept(t *testing.T, kept map[string]string, view replay.TickView) map[string]string {
	t.Helper()
	pods := map[string]string{}
	for _, pod := range view.Pods[v1beta1.RouterComponent] {
		if !servingPod(pod) {
			t.Fatalf("tick %d router pod %s stopped serving", view.Tick, pod.Name)
		}
		pods[pod.Name] = string(pod.UID) + "/" + pod.Labels[query.LabelRevisionHash]
	}
	if kept != nil {
		if len(pods) != len(kept) {
			t.Fatalf("tick %d runs %d router pods, want %d", view.Tick, len(pods), len(kept))
		}
		for name, id := range kept {
			if pods[name] != id {
				t.Fatalf("tick %d changed router pod %s", view.Tick, name)
			}
		}
	}
	return pods
}
