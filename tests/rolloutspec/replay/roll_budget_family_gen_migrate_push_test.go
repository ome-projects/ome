// The grouped move-beside-a-push walks' rows of the table, written from the walks' facts.

package replay_test

import (
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The grouped move-beside-a-push walks of the Instance lane: one Instance moves off its
// node beside an annotation push at six moments, under RecreatePod or
// in-place with one unavailable, the roll under a rolling group.
// The move's replacement is the one Instance over the count, and the roll
// takes one Instance out of service at a time.
var rollBudgetScenariosGenMigratePush = []rollBudget{
	{"gen-migrate-recreate-move-then-push-at-accept", 5, 3},
	{"gen-migrate-recreate-move-then-push-at-surge", 5, 3},
	{"gen-migrate-recreate-move-then-push-at-drain", 5, 3},
	{"gen-migrate-recreate-push-then-move-at-settling", 5, 3},
	{"gen-migrate-recreate-push-then-move-at-first-new-pod", 5, 3},
	{"gen-migrate-recreate-push-then-move-at-last-old-instance", 5, 3},
	{"gen-migrate-in-place-move-then-push-at-accept", 5, 3},
	{"gen-migrate-in-place-move-then-push-at-surge", 5, 3},
	{"gen-migrate-in-place-move-then-push-at-drain", 5, 3},
	{"gen-migrate-in-place-push-then-move-at-settling", 5, 3},
	{"gen-migrate-in-place-push-then-move-at-first-new-pod", 5, 3},
	{"gen-migrate-in-place-push-then-move-at-last-old-instance", 5, 3},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenMigratePush...)
}

// A rollout with zero surge may add a fifth pod only for the operator's move.
func TestGroupedMovesUseTheirExtraPodForTheMove(t *testing.T) {
	for _, budget := range rollBudgetScenariosGenMigratePush {
		t.Run(budget.name, func(t *testing.T) {
			observeWalk(t, budget.name, func(view replay.TickView) { checkExtraMovePod(t, view) })
		})
	}
}

func checkExtraMovePod(t *testing.T, v replay.TickView) {
	t.Helper()
	if v.Spec.MaxSurge == nil || v.Spec.MaxSurge.String() != "0" || v.Spec.MaxUnavailable == nil || v.Spec.MaxUnavailable.String() != "1" {
		t.Fatalf("tick %d: the roll must allow zero surge and one unavailable engine", v.Tick)
	}
	live := make(map[int32]bool)
	for index, pods := range v.Pods {
		for _, pod := range pods {
			if pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) {
				continue
			}
			if live[index] {
				t.Fatalf("tick %d: two live pods share engine %d", v.Tick, index)
			}
			live[index] = true
		}
	}
	if len(live) <= int(v.Spec.Replicas) {
		return
	}
	if len(live) != int(v.Spec.Replicas)+1 || len(v.Migrations) != 1 {
		t.Fatalf("tick %d: %d live pods for %d engines and %d moves", v.Tick, len(live), v.Spec.Replicas, len(v.Migrations))
	}
	for index := range v.Spec.Replicas {
		if !live[index] {
			t.Fatalf("tick %d: the move's extra pod is present while engine %d is missing", v.Tick, index)
		}
	}
	move := v.Migrations[0]
	if move.Phase.Terminal() || !move.SurgeAllocated() {
		t.Fatalf("tick %d: the fifth pod needs a move in progress with an allocated copy", v.Tick)
	}
	copyIndex := *move.SurgeInstance
	if copyIndex < v.Spec.Replicas || !live[copyIndex] || !live[move.SourceInstance] {
		t.Fatalf("tick %d: the extra pod must be the move's copy beside its source", v.Tick)
	}
	rows := types.WorkloadObservedState{InstanceStatuses: v.Rows}
	if !status.MigrationSourceOwnsRemoval(rows.Instance(move.SourceInstance), move.RequestUUID, copyIndex) ||
		!status.MigrationSurgeOwnsPromotion(rows.Instance(copyIndex), move.RequestUUID, move.SourceInstance) {
		t.Fatalf("tick %d: the source and copy must both belong to move %s", v.Tick, move.RequestUUID)
	}
}
