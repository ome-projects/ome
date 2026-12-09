package engine

import (
	"encoding/json"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/tpudefrag"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
)

// settledDrain fences partition A for drain d1; hosts 0 and 1 held a slice
// when they were fenced.
func settledDrain(i int) []testutil.NodeOption {
	raw, _ := json.Marshal(tpudefrag.Fence{Drain: "d1", Unit: "2x2x4", Partition: "A",
		Deadline: fenceNow.Add(time.Hour), FencedAt: fenceNow.Add(-5 * time.Minute), FreeAtFence: i > 1})
	return []testutil.NodeOption{testutil.NodeCordoned(), func(n *snapshot.Node) { n.DefragmentationFence = string(raw) }}
}

func TestArbiterHoldsOffTPUDrainMovesAfterAFailedMove(t *testing.T) {
	// prod/a's replacement could not pull its image. Its per-workload
	// cooldown has passed, so the drain would move it again; prod/b shares
	// the drain and has not failed.
	failed := fenceNow.Add(-50 * time.Minute)
	b := newFenceCluster().partition("A", settledDrain).partition("E").full("C").
		instance("prod/a", "A-0").instance("prod/b", "A-1")
	b.b.ConfigureWorkload("prod/a", func(w *snapshot.Workload) { w.LastMigration = &failed })
	snap := b.build()
	cfg := fenceConfig(config.ModeExecute)
	cands := (&tpudefrag.Policy{}).Evaluate(snap, cfg)
	if len(cands) != 2 || !cands[0].Executable || !cands[1].Executable {
		t.Fatalf("fixture must emit two executable drain moves: %+v", cands)
	}
	ledger := NewLedger()
	ledger.failedMoves = map[types.NamespacedName]time.Time{{Namespace: "prod", Name: "a"}: failed}
	a := &Arbiter{Ledger: ledger}

	decisions := a.Admit(snap, cands, cfg, fenceNow)
	if d := decisionFor(t, decisions, "prod/a"); d.Admitted || d.Reason != RejectRecentMoveFailed {
		t.Fatalf("failed workload's drain move: %+v, want rejected %s", d, RejectRecentMoveFailed)
	}
	if d := decisionFor(t, decisions, "prod/b"); !d.Admitted {
		t.Fatalf("a held-off move must not hold up the rest of the drain: %+v", d)
	}

	// Evacuations keep retrying the failed workload.
	for _, reason := range []string{policy.ReasonNodeUnhealthy, policy.ReasonNodeMaintenance} {
		evacuation := cands[0]
		if evacuation.Workload.Name != "a" {
			evacuation = cands[1]
		}
		evacuation.Policy, evacuation.Reason = "nodehealth", reason
		if d := a.Admit(snap, []policy.Candidate{evacuation}, cfg, fenceNow)[0]; !d.Admitted {
			t.Fatalf("%s move of the failed workload: %+v, want admitted", reason, d)
		}
	}

	// The holdoff ends a day after the failure.
	expired := failed.Add(failedMoveHoldoff)
	if !ledger.RecentMoveFailed(types.NamespacedName{Namespace: "prod", Name: "a"}, expired.Add(-time.Second)) ||
		ledger.RecentMoveFailed(types.NamespacedName{Namespace: "prod", Name: "a"}, expired) {
		t.Fatalf("holdoff must last exactly %s after the failure", failedMoveHoldoff)
	}
}
