// The gen-reference-shape family's rows of the table, written from the walks' facts.

package replay_test

import (
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Multiply the ceiling by the pods per Instance to get the component's live-pod limit.
// The minimum counts Instances serving in rotation.
var rollBudgetScenariosGenReferenceShape = []rollBudget{
	{"gen-reference-shape-twenty-four-recreate-ten-percent-annotation-push", 24, 21},
	{"gen-reference-shape-twenty-four-in-place-ten-percent-annotation-push", 24, 21},
	{"gen-reference-shape-twenty-four-in-place-to-surge-at-first-new-pod", 27, 21},
	{"gen-reference-shape-four-gangs-recreate-one-annotation-push", 4, 3},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenReferenceShape...)
}

// A gang serves when the routed leader and every worker serve the same revision.
func TestReferenceShapeRollKeepsCompleteGangs(t *testing.T) {
	const name = "gen-reference-shape-four-gangs-recreate-one-annotation-push"
	observeWalk(t, name, func(view replay.TickView) {
		ready := completeReferenceShapeGangs(view)
		if ready < 3 {
			t.Errorf("tick %d has %d complete gangs, want at least 3", view.Tick, ready)
		}
	})
}

func completeReferenceShapeGangs(view replay.TickView) int32 {
	defaults := replay.DefaultOptions()
	key := workloadtypes.Key{OwnerName: defaults.OwnerName}
	plan := workloadtypes.ComponentPlan{Component: defaults.Component, Runners: []workloadtypes.RunnerPlan{
		{Name: workloadtypes.RunnerLeader, Size: 1},
		{Name: workloadtypes.RunnerWorker, Size: view.Spec.PodsPerInstance - 1},
	}}
	var ready int32
	for i := range view.Rows {
		row := &view.Rows[i]
		pods := view.Pods[row.Index]
		if runtimeGangReady(view, pods) && ops.ServesWithRunningPods(key, plan, row, pods) {
			ready++
		}
	}
	return ready
}

func TestReferenceShapeGangRequiresEachWorker(t *testing.T) {
	const walk = "gen-reference-shape-four-gangs-recreate-one-annotation-push"
	observeWalk(t, walk, func(view replay.TickView) {
		if view.Tick != 1 {
			return
		}
		if got := completeReferenceShapeGangs(view); got != 4 {
			t.Fatalf("the walk starts with %d complete gangs, want 4", got)
		}
		for _, pods := range view.Pods {
			for i, pod := range pods {
				if pod.Labels[query.LabelRunner] == workloadtypes.RunnerWorker && pod.Labels[query.LabelPodOrdinal] == "2" {
					copy := pod.DeepCopy()
					copy.Labels[query.LabelPodOrdinal] = "1"
					pods[i] = copy
				}
			}
		}
		if got := completeReferenceShapeGangs(view); got != 0 {
			t.Errorf("%d gangs count worker 1 twice while worker 2 is missing", got)
		}
	})
}
