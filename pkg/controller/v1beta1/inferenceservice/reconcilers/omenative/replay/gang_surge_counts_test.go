package replay

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const decoderSurgeCountWalk = `scenario: decoder-serves-during-a-surge
cells: ["run/example-cell"]
initial:
  service:
    pairingProtocol: pair-v1
    groups: [{components: [engine, decoder], blueGreen: {}}]
    components:
      engine: {replicas: 1, image: example.com/runner:v1, updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}}
      decoder: {replicas: 1, image: example.com/runner:v1, updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}}
  replicas:
    engine: {nodeName: node-a, headlessEndpoints: true}
    decoder: {nodeName: node-b, headlessEndpoints: true}
timeline:
  - tick: 1
  - tick: 2
    events: [{clock.advance: 5s}, {spec.pairingProtocol: {protocol: pair-v2}}]
  - tick: 3
    events: [{clock.advance: 5s}]
  - tick: 4
    events: [{clock.advance: 5s}, {member.surgePodCreated: {component: decoder, index: 0, containerWaiting: ContainerCreating}}]
  - tick: 5
    events: [{clock.advance: 5s}, {member.surgePodCreated: {component: engine, index: 0}}]
`

func TestDecoderServesWhileItsReplacementStarts(t *testing.T) {
	t.Run("waiting container", func(t *testing.T) {
		checkDecoderSurgeWalk(t, decoderSurgeCountWalk)
	})
	t.Run("running container", func(t *testing.T) {
		walk := strings.Replace(decoderSurgeCountWalk, ", containerWaiting: ContainerCreating", "", 1)
		checkDecoderSurgeWalk(t, walk)
	})
}

func checkDecoderSurgeWalk(t *testing.T, walk string) {
	t.Helper()
	if err := pairedStartPermission(t, walk); err != nil {
		t.Fatal(err)
	}
	const ready = `  - tick: 7
    events: [{clock.advance: 10s}, {member.readyOnTarget: {component: decoder, index: 0}}]
`
	for _, tc := range []struct {
		name, sixthTick string
		oldStaysReady   bool
	}{
		{"old pod keeps serving", "  - tick: 6\n    events: [{clock.advance: 5s}]\n", true},
		{"old pod loses readiness", "  - tick: 6\n    events: [{clock.advance: 5s}, {'member.capacityLost[oldRevision]': {component: decoder, index: 0}}]\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			views := recreateViews(t, walk+tc.sixthTick+ready)
			source := views[0].Pods[v1beta1.DecoderComponent][0]
			for _, view := range views[3:] {
				checkDecoderSurgeCount(t, view, source, view.Tick < 6 || tc.oldStaysReady, view.Tick == 7)
			}
		})
	}
}

func checkDecoderSurgeCount(t *testing.T, v TickView, source *corev1.Pod, oldServes, replacementServes bool) {
	t.Helper()
	decoder := v1beta1.DecoderComponent
	status := v.Replicas[decoder].Status
	if len(status.InstanceStatuses) != 1 || len(v.Pods[decoder]) != 2 {
		t.Fatalf("tick %d has %d decoder Instances and %d pods, want 1 and 2", v.Tick, len(status.InstanceStatuses), len(v.Pods[decoder]))
	}
	row := status.InstanceStatuses[0]
	if row.Operation == nil || row.Operation.Step != types.UpdateStepSurge || row.RunningRevision == row.TargetRevision {
		t.Fatalf("tick %d needs an open decoder surge to a different revision, got %+v", v.Tick, row)
	}
	old, replacement := v.Pods[decoder][0], v.Pods[decoder][1]
	checkDecoderSurgePods(t, v.Tick, row, source, old, replacement)
	if old.DeletionTimestamp != nil || replacement.DeletionTimestamp != nil ||
		podreadiness.ReadyAndServing(old) != oldServes || podreadiness.ReadyAndServing(replacement) != replacementServes {
		t.Fatalf("tick %d has unexpected readiness on the old decoder or its replacement", v.Tick)
	}
	var servingPods int32
	if oldServes {
		servingPods++
	}
	if replacementServes {
		servingPods++
	}
	if row.PodCount != 2 || row.ServingPodCount != servingPods || row.AvailablePodCount != servingPods {
		t.Fatalf("tick %d shows %d present, %d serving, %d available decoder pods, want 2 present and %d serving and available",
			v.Tick, row.PodCount, row.ServingPodCount, row.AvailablePodCount, servingPods)
	}
	want := min(servingPods, 1)
	if status.ReadyReplicas != want || status.AvailableReplicas != want || status.ServingReplicas != want {
		t.Errorf("tick %d with %d of 2 decoder pods serving: %d Ready, %d available, %d serving Instances, want %d of each",
			v.Tick, servingPods, status.ReadyReplicas, status.AvailableReplicas, status.ServingReplicas, want)
	}
}
