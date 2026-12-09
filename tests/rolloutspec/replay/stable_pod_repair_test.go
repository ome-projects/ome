package replay_test

import (
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// While a repair is open, OME can rebuild the broken pod on its old version.
// The other Instances can finish starts admitted before the repair.
func TestCanaryWaitsForTheStablePodRepair(t *testing.T) {
	for _, name := range rollEndScenariosGenCanaryCrash {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			repair := stablePodRepair{faultTick: firstStableFaultTick(t, name)}
			observeWalk(t, name, func(view replay.TickView) { repair.observe(t, name, view) })
			if repair.opened != 1 || repair.rebuilt != 1 {
				t.Errorf("OME opened %d repairs and built %d replacements on version 1, want one of each", repair.opened, repair.rebuilt)
			}
		})
	}
}

type stablePodRepair struct {
	faultTick       int
	revision        string
	created         time.Time
	opened, rebuilt int
}

func (r *stablePodRepair) observe(t *testing.T, name string, view replay.TickView) {
	t.Helper()
	if view.Tick < r.faultTick {
		serving := stableCanaryServingEngines(view)
		if serving != view.Spec.Replicas {
			t.Fatalf("tick %d serves %d of %d engines before the fault", view.Tick, serving, view.Spec.Replicas)
		}
	}
	for _, row := range view.Rows {
		if row.Index != 0 {
			continue
		}
		if r.revision == "" {
			r.revision = row.RunningRevision
			r.created = view.Pods[row.Index][0].CreationTimestamp.Time
		}
		if view.Spec.StepPartition != nil && *view.Spec.StepPartition > row.Index && row.RunningRevision != r.revision {
			t.Fatalf("tick %d moved Instance %d off %s before the step released it", view.Tick, row.Index, r.revision)
		}
		if repairing(&row) {
			r.rebuilt += stableRepairCreates(t, view, row.Index, r.revision)
		}
	}
	for _, write := range view.Commits {
		if write.Index != 0 || write.Outcome != replay.PreconditionOK {
			continue
		}
		if !repairing(write.Before) && repairing(write.After) {
			r.opened++
			checkYoungPodRepair(t, name, view, r.created)
		}
		if repairing(write.Before) && !repairing(write.After) && r.rebuilt == 0 {
			t.Fatalf("tick %d closed the repair before rebuilding Instance 0 on version 1", view.Tick)
		}
	}
}

func stableCanaryServingEngines(view replay.TickView) int32 {
	var serving int32
	for _, pods := range view.Pods {
		for _, pod := range pods {
			if podreadiness.ReadyAndServing(pod) && view.Routed[pod.Name] != "" {
				serving++
				break
			}
		}
	}
	return serving
}

func firstStableFaultTick(t *testing.T, name string) int {
	t.Helper()
	for _, walk := range loadScenarios(t) {
		if walk.name != name {
			continue
		}
		for _, tick := range walk.scenario.Timeline {
			for _, event := range tick.Events {
				if event.ID == "pod.image" || event.ID == "pod.containerRestart" {
					return tick.Tick
				}
			}
		}
	}
	t.Fatalf("%s never breaks the stable pod", name)
	return 0
}

func repairing(row *types.InstanceStatus) bool {
	return row != nil && row.Operation != nil && row.Operation.Type == types.InstanceOperationRestart
}

func stableRepairCreates(t *testing.T, view replay.TickView, repairing int32, stable string) int {
	t.Helper()
	creates := 0
	for _, write := range view.PodWrites {
		if write.Verb != "create" {
			continue
		}
		index, ok := query.InstanceIdxFromLabels(write.Pod)
		if !ok || index != repairing || write.Pod.Labels[query.LabelRevisionHash] != revisionHash(stable) {
			t.Fatalf("tick %d created pod %s while Instance %d was being repaired on %s", view.Tick, write.Pod.Name, repairing, stable)
		}
		creates++
	}
	return creates
}

func checkYoungPodRepair(t *testing.T, name string, view replay.TickView, created time.Time) {
	t.Helper()
	var partition int32
	switch {
	case strings.HasSuffix(name, "-repair-waits"):
		partition = 7
	case strings.HasSuffix(name, "-step-first"):
		partition = 5
	default:
		return
	}
	if age := view.Now.Sub(created); age != view.StuckPodGrace {
		t.Errorf("tick %d opened the repair at pod age %s, want %s", view.Tick, age, view.StuckPodGrace)
	}
	if view.Spec.StepPartition == nil || *view.Spec.StepPartition != partition {
		t.Errorf("tick %d opened the repair outside the step that keeps %d Instances on version 1", view.Tick, partition)
	}
}
