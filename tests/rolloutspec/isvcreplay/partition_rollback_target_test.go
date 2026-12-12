package isvcreplay_test

import (
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

func TestPartitionKeepsTheRollbackTargetThroughReadinessLoss(t *testing.T) {
	var latest, previous string
	shares := []int32{50, 100, 50, 0, 50}
	checked := 0
	observeWalk(t, "partition-keeps-the-rollback-target-through-readiness-loss", func(view replay.TickView) {
		if view.Tick < 7 || view.Tick > 11 {
			return
		}
		rep := view.Replicas[v1beta1.EngineComponent]
		if rep == nil || rep.Status.Replicas != 2 || rep.Status.UpdatedReplicas != 1 {
			t.Fatalf("tick %d: the partition must keep one of two engines on each version", view.Tick)
		}
		run := view.Service.Status.Rollout
		if run == nil || run.ActiveRun != nil || run.LastRun == nil || run.LastRun.Outcome != v1beta1.RolloutRunCompleted {
			t.Fatalf("tick %d: the rollout must stay closed", view.Tick)
		}
		cs := view.Service.Status.Components[v1beta1.EngineComponent]
		if view.Tick == 7 {
			latest, previous = cs.LatestRolledoutRevision, cs.PreviousRolledoutRevision
			if latest == "" {
				t.Fatal("the closed rollout has no recorded revision")
			}
		}
		var targetShare int32
		for _, dest := range cs.Traffic {
			if dest.LatestRevision {
				targetShare += dest.Percent
			}
		}
		if want := shares[view.Tick-7]; targetShare != want {
			t.Errorf("tick %d: version 2 has %d%% of traffic, want %d%%", view.Tick, targetShare, want)
		}
		if cs.LatestRolledoutRevision != latest || cs.PreviousRolledoutRevision != previous {
			t.Errorf("tick %d: recorded latest %q, previous %q. The closed rollout recorded %q, %q",
				view.Tick, cs.LatestRolledoutRevision, cs.PreviousRolledoutRevision, latest, previous)
		}
		checked++
	})
	if checked != len(shares) {
		t.Fatalf("checked %d passes, want %d", checked, len(shares))
	}
}
