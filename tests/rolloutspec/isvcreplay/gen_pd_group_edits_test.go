package isvcreplay_test

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// The operator edits a group while its pods serve version 1. OME can drain a
// source only when the new pod serves and the pairing gate admits the drain.
func TestGenPDGroupEditsAtIdle(t *testing.T) {
	for _, walk := range budgetEditWalksGenPDGroupEdits {
		t.Run(walk.name, func(t *testing.T) {
			var ticks []ruleEditTick
			var quiet genPDGroupEditsQuiet
			s := scenarioNamed(t, walk.name).scenario
			observe := func(view replay.TickView) {
				rt := ruleEditTickOf(view, nil)
				ticks = append(ticks, rt)
				genPDGroupEditsCheckQuiet(t, &quiet, view, s.Timeline[view.Tick-1], rt.runID)
				if rt.runID != "" {
					genPDGroupEditsCheckRun(t, view, walk.shape.tolerance)
				}
				if view.Tick < len(s.Timeline) {
					genPDGroupEditsCheckDrains(t, view, s.Timeline[view.Tick])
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

type genPDGroupEditsQuiet struct {
	edited time.Time
	pushed bool
	pods   map[string]string
}

func genPDGroupEditsCheckQuiet(t *testing.T, q *genPDGroupEditsQuiet, view replay.TickView, tick replay.Tick, runID string) {
	t.Helper()
	if q.pushed {
		return
	}
	for _, event := range tick.Events {
		switch event.ID {
		case "spec.planEdit":
			q.edited = view.Now
		case "spec.revision", replay.TemplateAnnotations:
			if q.edited.IsZero() || view.Now.Sub(q.edited) < 30*time.Second {
				t.Fatalf("tick %d pushed before the edited service had settled for 30 seconds", view.Tick)
			}
			q.pushed = true
			return
		}
	}
	if runID != "" {
		t.Fatalf("tick %d opened a run before the push", view.Tick)
	}
	pods := genPDGroupEditsServingPods(t, view)
	if q.pods != nil && !maps.Equal(q.pods, pods) {
		t.Fatalf("tick %d changed the pods before the push", view.Tick)
	}
	q.pods = pods
}

func genPDGroupEditsCheckRun(t *testing.T, view replay.TickView, tolerance int64) {
	t.Helper()
	groups := view.Service.Status.Rollout.ActiveRun.Plan.Groups
	if len(groups) != 1 {
		t.Fatalf("tick %d opened a run with %d groups", view.Tick, len(groups))
	}
	g := groups[0].Group
	if g.RollingUpdate == nil || g.MaintainRatio == nil || g.MaintainRatio.Tolerance == nil ||
		int64(*g.MaintainRatio.Tolerance) != tolerance || !slices.Contains(g.Components, v1beta1.EngineComponent) ||
		!slices.Contains(g.Components, v1beta1.DecoderComponent) {
		t.Fatalf("tick %d run does not apply the edited ratio to prefill and decode", view.Tick)
	}
}

func genPDGroupEditsServingPods(t *testing.T, view replay.TickView) map[string]string {
	t.Helper()
	pods := map[string]string{}
	for role, side := range view.Pods {
		ir := view.Replicas[role]
		if ir == nil || ir.Spec.Replicas == nil || len(side) != int(*ir.Spec.Replicas) {
			t.Fatalf("tick %d has an incomplete set of %s pods before the push", view.Tick, role)
		}
		for _, pod := range side {
			if !servingPod(pod) {
				t.Fatalf("tick %d pod %s stopped serving before the push", view.Tick, pod.Name)
			}
			pods[pod.Name] = string(pod.UID) + "/" + pod.Labels[query.LabelRevisionHash]
		}
	}
	return pods
}

func genPDGroupEditsCheckDrains(t *testing.T, view replay.TickView, next replay.Tick) {
	t.Helper()
	var reads client.Reader
	for _, event := range next.Events {
		if event.ID != "member.oldPodsGone" {
			continue
		}
		role := v1beta1.ComponentType(event.Args.Component)
		ir := view.Replicas[role]
		index := *event.Args.Index
		if !slices.Contains(servingReplacementInstances(view.Pods[role], ir.Status.UpdateRevision), index) {
			t.Fatalf("tick %d removes the old pod of %s %d before its replacement serves", next.Tick, role, index)
		}
		source := servingPodsOff(view.Pods[role], index, ir.Status.UpdateRevision)
		if reads == nil {
			reads = referenceShapeReader(t, view, referenceShape{})
		}
		target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
		ok, gate, reason := coordination.EvaluatePairingDrain(context.Background(), reads, view.Service, role, target, chartRules(), source)
		if !ok {
			t.Fatalf("tick %d drains %s %d while %s holds its old pod: %s", next.Tick, role, index, gate, reason)
		}
	}
}
