package replay

import (
	"fmt"
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	instance "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func resizeAcrossRebuilds(e resizeExample, paused bool) instance.Scenario {
	walk := e.workloadWalk()
	walk.Initial.Spec.Strategy, walk.Initial.Spec.MaxSurge, walk.Initial.Spec.MaxUnavailable = "RecreatePod", "0", "2"
	walk.Initial.Config.GroupMaxUnavailable = "2"
	walk.Initial.Spec.InstanceReadyTimeout = "30m"
	for i := range walk.Initial.Pods {
		walk.Initial.Pods[i].Node = fmt.Sprintf("node-%d", i)
	}
	pod := func(i int32, id string) instance.TimelineEvent {
		return instance.TimelineEvent{ID: id, Variant: "source", Args: instance.EventArgs{Pod: &instance.PodRef{Index: i}, Message: fmt.Sprintf("node-%d", i)}}
	}
	scale := []instance.TimelineEvent{{ID: instance.ReplicaScale, Args: instance.EventArgs{To: ptr.To(e.to)}}}
	if paused {
		scale = append(scale, instance.TimelineEvent{ID: "spec.pauseTrue"})
	}
	events := [][]instance.TimelineEvent{
		nil, {{ID: "spec.revision", Args: instance.EventArgs{Image: heldImage}}},
		{pod(0, "endpoint.rotationOut"), pod(1, "endpoint.rotationOut")}, {pod(0, "pod.deleted"), pod(1, "pod.deleted")}, scale,
		{pod(0, "pod.scheduled"), pod(1, "pod.scheduled")}, {pod(0, "pod.containersReady")}, {pod(0, "pod.ready"), pod(0, "endpoint.rotationIn")},
		{pod(1, "pod.containersReady")}, {pod(1, "pod.ready"), pod(1, "endpoint.rotationIn")},
	}
	walk.Timeline = nil
	for i, ev := range events {
		walk.Timeline = append(walk.Timeline, instance.Tick{Tick: i + 1, Events: ev})
	}
	return walk
}

func serviceResizeAcrossRebuilds(paused bool) string {
	walk := strings.Replace(recreateWalk, "replicas: 2", "replicas: 16", 1)
	walk = strings.Replace(walk, "maxUnavailable: 1", "maxUnavailable: 2", 1)
	walk = strings.Replace(walk, "rollingUpdate: {}", "blueGreen: {}", 1)
	walk = strings.Replace(walk, "timeline:", "  replicas:\n    engine: {workloadResize: true}\ntimeline:", 1)
	second := func(ev string) string { return strings.Replace(ev, "index: 0", "index: 1", 1) }
	var hold []string
	if paused {
		hold = []string{"spec.pause"}
	}
	ticks := [][]string{{recreateStart, second(recreateStart)}, {oldEngineGone, second(oldEngineGone)},
		{newEnginePod, second(newEnginePod), "spec.replicas[down]: {component: engine, to: 8}"}, hold, {engineReady}}
	if !paused {
		third := []string{strings.Replace(recreateStart, "index: 0", "index: 2", 1), "member.capacityLost[oldRevision]: {component: engine, index: 2}"}
		ticks = append(ticks, third)
	}
	ticks = append(ticks, []string{second(engineReady)})
	return withRecreateTicks(walk, ticks...)
}

func TestResizeChecksEveryRebuildTheWorkloadStarts(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 16, 1, 8, false}
	for _, paused := range []bool{true, false} {
		t.Run(fmt.Sprintf("paused=%t", paused), func(t *testing.T) {
			native := e.workloadViews(t, resizeAcrossRebuilds(e, paused))
			service := recreateViews(t, serviceResizeAcrossRebuilds(paused))
			op := native[8].Rows[2].Operation
			third := op != nil && op.Type == types.InstanceOperationUpdate
			if third == paused {
				t.Fatalf("the workload started a third rebuild=%t while paused=%t", third, paused)
			}
			serviceOp := recreateRows(t, service[7].Replicas[e.component])[2].Operation
			if started := serviceOp != nil && serviceOp.Type == v1beta1.InstanceOperationUpdate; started != third {
				t.Errorf("the service started a third rebuild=%t, workload=%t", started, third)
			}
			reads := [][2]int{{5, 4}, {6, 7}}
			if !paused {
				reads = append(reads, [2]int{7, 8})
			}
			reads = append(reads, [2]int{len(service) - 1, 9})
			for _, at := range reads {
				got, want := e.serviceReading(t, service[at[0]]), workloadReading(native[at[1]])
				t.Logf("service tick %d %+v, workload pass %d %+v", at[0]+1, got, at[1]+1, want)
				if got != want {
					t.Errorf("service and workload disagree")
				}
			}
			want := 0
			if paused {
				want = 8
			}
			if got := workloadReading(native[9]).deletes; got != want {
				t.Errorf("workload opens %d Deletes, want %d", got, want)
			}
		})
	}
}
