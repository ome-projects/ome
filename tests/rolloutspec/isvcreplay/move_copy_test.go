package isvcreplay_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
)

// A prefill and its replacement must show the same move in both rows.
func checkPublishedMove(t *testing.T, v replay.TickView, duringPush bool) string {
	t.Helper()
	for _, c := range pairingSides {
		ir := v.Replicas[c]
		if ir == nil || ir.Spec.Replicas == nil || *ir.Spec.Replicas != 2 {
			t.Fatalf("tick %d needs two %s Instances", v.Tick, c)
		}
	}
	if v1beta1.RolloutRunActive(v.Service) != duringPush {
		t.Fatalf("tick %d: the move starts with the wrong rollout status", v.Tick)
	}
	source := memberRow(v, memberInstance{v1beta1.EngineComponent, 0})
	copyRow := memberRow(v, memberInstance{v1beta1.EngineComponent, 2})
	if source == nil || copyRow == nil || source.Operation == nil || source.Operation.RequestUUID == "" {
		t.Fatalf("tick %d needs a move request on the source and a replacement row", v.Tick)
	}
	a, b := v1beta1convert.InstanceStatusToWorkload(*source), v1beta1convert.InstanceStatusToWorkload(*copyRow)
	id := a.Operation.RequestUUID
	if !status.MigrationSourceOwnsRemoval(&a, id, b.Index) || !status.MigrationSurgeOwnsPromotion(&b, id, a.Index) {
		t.Fatalf("tick %d: the two rows do not belong to the same move: %+v, %+v", v.Tick, a.Operation, b.Operation)
	}
	if a.Operation.TargetRevision != "" || b.Operation.TargetRevision != "" || a.RunningRevision != v.Replicas[v1beta1.EngineComponent].Status.UpdateRevision {
		t.Fatalf("tick %d: the copy must build the version its source serves", v.Tick)
	}
	startupPod(t, v, memberInstance{v1beta1.EngineComponent, 2}, a.RunningRevision)
	return a.RunningRevision
}

func checkPromotedMove(t *testing.T, v replay.TickView, version string) {
	t.Helper()
	c := v1beta1.EngineComponent
	copyRow := memberRow(v, memberInstance{c, 2})
	if copyRow == nil || copyRow.Operation != nil || copyRow.RunningRevision != version || !instanceServesRevision(v.Pods[c], 2, version) {
		t.Fatalf("tick %d: the replacement must serve the version of the move", v.Tick)
	}
	if memberRow(v, memberInstance{c, 0}) != nil {
		t.Fatalf("tick %d: the source still has a row", v.Tick)
	}
	for _, pod := range v.Pods[c] {
		if index, ok := query.InstanceIdxFromLabels(pod); ok && index == 0 {
			t.Fatalf("tick %d: source pod %s still exists", v.Tick, pod.Name)
		}
	}
}

func checkMoveBeforeSourceLeaves(t *testing.T, v replay.TickView, version string) {
	t.Helper()
	c := v1beta1.EngineComponent
	listed := readyRoutingUIDs(v, v.Services, v.EndpointSlices)
	for _, index := range []int32{0, 2} {
		pod := startupPod(t, v, memberInstance{c, index}, version)
		if !listed.Has(pod.UID) {
			t.Fatalf("tick %d: the Service must list pod %s before the source leaves", v.Tick, pod.Name)
		}
	}
	row := memberRow(v, memberInstance{c, 2})
	if row == nil || row.PodCount == 0 || row.AvailablePodCount != row.PodCount {
		t.Fatalf("tick %d: the replica has not reported the copy available", v.Tick)
	}
}

func TestMovingAPrefillBesideAPush(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		start, promotion, runs int
		duringPush             bool
	}{
		{"closed-run-holds-while-a-copy-builds-on-its-target", 7, 10, 1, false},
		{"copy-building-then-a-push-opens-one-run", 7, 9, 2, false},
		{"push-then-a-copy-building-opens-one-run", 10, 12, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			views := operationViews(t, scenarioNamed(t, tc.name).scenario)
			var version string
			var opened int
			for _, v := range views {
				if v.Run.Opened {
					opened++
				}
				switch v.Tick {
				case tc.start:
					version = checkPublishedMove(t, v, tc.duringPush)
				case tc.promotion - 1:
					checkMoveBeforeSourceLeaves(t, v, version)
				case tc.promotion:
					checkPromotedMove(t, v, version)
				}
			}
			last := views[len(views)-1].Service.Status.Rollout
			if version == "" || opened != tc.runs || last == nil || last.ActiveRun != nil ||
				last.LastRun == nil || last.LastRun.Outcome != v1beta1.RolloutRunCompleted {
				t.Fatalf("observed %d rollouts and a move on %q: %+v", opened, version, last)
			}
		})
	}
}

func TestMoveWaitsForItsReplacementEndpoint(t *testing.T) {
	sc := *scenarioNamed(t, "copy-building-then-a-push-opens-one-run").scenario
	sc.Timeline = slices.Clone(sc.Timeline)
	for i := range sc.Timeline {
		events := slices.Clone(sc.Timeline[i].Events)
		for j := range events {
			ev := &events[j]
			if ev.ID == "member.readyOnTarget" && ev.Args.Component == "engine" && ev.Args.Index != nil && *ev.Args.Index == 2 {
				ev.Args.ListedAfter = "5m"
			}
		}
		sc.Timeline[i].Events = events
	}
	_, err := replay.Run(context.Background(), &sc, replay.Options{})
	if err == nil || !strings.Contains(err.Error(), "waits for the published endpoint") {
		t.Fatalf("removing the source before the Service lists the copy returned %v", err)
	}
}

func TestMoveWaitsForTheReplicaToReportItsCopyAvailable(t *testing.T) {
	sc := *scenarioNamed(t, "closed-run-holds-while-a-copy-builds-on-its-target").scenario
	sc.Timeline = slices.Clone(sc.Timeline[:10])
	// Report readiness and remove the source before the replica can publish again.
	sc.Timeline[8].Events = append(slices.Clone(sc.Timeline[8].Events), sc.Timeline[9].Events...)
	sc.Timeline = sc.Timeline[:9]
	_, err := replay.Run(context.Background(), &sc, replay.Options{})
	if err == nil || !strings.Contains(err.Error(), "waits for the replica to report") {
		t.Fatalf("removing the source in the same tick as readiness returned %v", err)
	}
}
