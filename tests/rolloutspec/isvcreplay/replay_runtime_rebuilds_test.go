package isvcreplay_test

import (
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestRuntimeEditRebuildsWaitForAdmission(t *testing.T) {
	for _, row := range serviceBudgetsGenRuntimeEdits {
		t.Run(row.name, func(t *testing.T) {
			tc := scenarioNamed(t, row.name)
			w := runtimeRebuildWatch{scenario: tc.scenario, pending: map[runtimeRebuildSlot]string{}}
			_, err := replay.Run(t.Context(), tc.scenario, replay.Options{CheckRecreateStarts: true, Observer: func(view replay.TickView) {
				w.observe(t, view)
			}})
			if err != nil {
				t.Fatal(err)
			}
			if len(w.pending) > 0 {
				t.Fatalf("the walk ends with %d admitted replacements still missing", len(w.pending))
			}
		})
	}
}

type runtimeRebuildSlot struct {
	component v1beta1.ComponentType
	index     int32
}

type runtimeRebuildWatch struct {
	scenario *replay.Scenario
	previous replay.TickView
	pending  map[runtimeRebuildSlot]string
}

// The service pass sees the pods after the tick's events. A new drain
// therefore needs permission from the preceding pass.
func (w *runtimeRebuildWatch) observe(t *testing.T, view replay.TickView) {
	t.Helper()
	charged := map[v1beta1.ComponentType]int32{}
	for _, event := range w.scenario.Timeline[view.Tick-1].Events {
		switch event.ID {
		case "runtime.editRefused":
			checkGenRuntimeEditsAdmission(t, w.scenario.Initial.Service, event)
		case "member.recreateStarted", "member.surgePodCreated":
			if w.previous.Service == nil || event.Args.Index == nil {
				t.Fatalf("tick %d has a replacement without an earlier pass or an Instance index", view.Tick)
			}
			slot := runtimeRebuildSlot{v1beta1.ComponentType(event.Args.Component), *event.Args.Index}
			w.observeReplacement(t, view.Tick, event.ID, slot, charged)
		}
	}
	w.previous = view
}

func (w *runtimeRebuildWatch) observeReplacement(t *testing.T, tick int, event string, slot runtimeRebuildSlot, charged map[v1beta1.ComponentType]int32) {
	t.Helper()
	ir := w.previous.Replicas[slot.component]
	if ir == nil || ir.Status.UpdateRevision == "" || ir.Status.UpdateRevision == ir.Status.CurrentRevision {
		t.Fatalf("tick %d starts %s %d before its replica reports a new revision", tick, slot.component, slot.index)
	}
	if event == "member.surgePodCreated" {
		if w.pending[slot] != ir.Status.UpdateRevision {
			t.Fatalf("tick %d creates %s %d without an admitted drain for %s", tick, slot.component, slot.index, ir.Status.UpdateRevision)
		}
		delete(w.pending, slot)
		return
	}
	if _, exists := w.pending[slot]; exists {
		t.Fatalf("tick %d drains %s %d twice before its replacement starts", tick, slot.component, slot.index)
	}
	w.checkPermission(t, tick, slot, charged[slot.component])
	charged[slot.component]++
	w.pending[slot] = ir.Status.UpdateRevision
}

func (w *runtimeRebuildWatch) checkPermission(t *testing.T, tick int, slot runtimeRebuildSlot, taken int32) {
	t.Helper()
	strategy := w.scenario.Initial.Service.Components[string(slot.component)].UpdateStrategy
	if strategy == nil || strategy.Type != v1beta1.UpdateStrategyRecreatePod ||
		strategy.RollingUpdate == nil || strategy.RollingUpdate.MaxUnavailable == nil {
		t.Fatalf("tick %d drains %s %d without a declared rebuild budget", tick, slot.component, slot.index)
	}
	side := referenceShapeSide{strategy: workloadtypes.UpdateStrategyRecreatePod, budget: *strategy.RollingUpdate.MaxUnavailable}
	shape := referenceShape{order: []v1beta1.ComponentType{slot.component}, sides: map[v1beta1.ComponentType]referenceShapeSide{slot.component: side}}
	rules := coordination.GroupDefaults{RatioTolerancePercent: w.scenario.Initial.Config.RatioTolerancePercent}
	_, prev, _ := describeTickUnderRules(t, w.previous, shape, rules, nil)
	answer, ok := prev.answer(slot.component, taken)
	if (len(w.scenario.Initial.Service.Groups) > 0 && !prev.runOpen) || !ok || !answer.allowed {
		t.Fatalf("tick %d drains %s %d without permission on tick %d (run open %t, gate %s, reason %s)",
			tick, slot.component, slot.index, prev.tick, prev.runOpen, answer.gate, answer.reason)
	}
}
