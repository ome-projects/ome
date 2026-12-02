package replay

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const pairingProbeWalk = `scenario: decoder-passes-its-probe-before-serving
cells: ["run/example-cell"]
initial:
  service:
    pairingProtocol: pair-v1
    groups: [{components: [engine, decoder], blueGreen: {}}]
    components:
      engine:
        replicas: 1
        image: example.com/runner:v1
        env: [{name: TEST_STARTUP_DELAY, value: "40"}]
        updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}
      decoder:
        replicas: 1
        image: example.com/runner:v1
        env: [{name: TEST_STARTUP_DELAY, value: "15"}]
        updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}
  config: {requeue: 10s, ratioTolerancePercent: 5, instanceReadyTimeout: 30m}
  replicas:
    engine: {nodeName: node-a, terminationGracePeriodSeconds: 60}
    decoder: {nodeName: node-b, terminationGracePeriodSeconds: 60}
timeline:
  - tick: 1
  - tick: 2
    events: [{clock.advance: 5s}, {spec.pairingProtocol: {protocol: pair-v2}}]
  - tick: 3
    events: [{clock.advance: 5s}]
  - tick: 4
    events: [{clock.advance: 5s}, {member.surgePodCreated: {component: decoder, index: 0, ordinal: 1}}]
  - tick: 5
    events: [{clock.advance: 5s}, {member.surgePodCreated: {component: engine, index: 0, ordinal: 1}}]
  - tick: 6
    events: [{clock.advance: 5s}]
  - tick: 7
    events: [{clock.advance: 5s}, {pod.containersReady: {component: decoder, index: 0, ordinal: 1}}]
  - tick: 8
    events: [{clock.advance: 5s}, {pod.ready: {component: decoder, index: 0, ordinal: 1}}]
  - tick: 9
    events: [{spec.pairingProtocol: {protocol: pair-v3}}]
`

func TestReplacementProbePrecedesPodReady(t *testing.T) {
	const name = "svc-a-decoder-0-default-1"
	var first *corev1.Pod
	var started time.Time
	visitDrainTicks(t, pairingProbeWalk, func(ctx context.Context, d *driver, tick int) {
		if tick < 4 {
			return
		}
		pod := &corev1.Pod{}
		if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, pod); err != nil {
			t.Fatal(err)
		}
		if first == nil {
			first, started = pod, d.clock.Now()
		}
		if first.UID == "" || pod.UID != first.UID || pod.Labels[query.LabelPairingProtocol] != "pair-v2" || pod.Spec.NodeName == "" {
			t.Fatalf("tick %d replacement is %s on node %s with labels %v", tick, pod.UID, pod.Spec.NodeName, pod.Labels)
		}
		ready := tick >= 8
		checkProbeConditions(t, pod, tick, tick >= 7, ready, ready)
		if listed := probePodRouted(t, ctx, d, pod); listed != ready {
			t.Errorf("tick %d replacement listed=%t, want %t", tick, listed, ready)
		}
		promotable, _ := query.PodSetPromotable([]*corev1.Pod{pod}, 0, d.clock.Now())
		if promotable != ready {
			t.Errorf("tick %d replacement promotable=%t, want %t", tick, promotable, ready)
		}
		if tick >= 8 {
			checkProbeTime(t, pod, corev1.ContainersReady, started.Add(15*time.Second))
			checkProbeTime(t, pod, corev1.PodReady, started.Add(20*time.Second))
		}
		ir, err := d.replica(ctx, v1beta1.DecoderComponent)
		if err != nil {
			t.Fatal(err)
		}
		row := recreateRows(t, ir)[0]
		want := int32(1)
		if ready {
			want++
		}
		if row.Operation == nil || row.PodCount != 2 || row.ServingPodCount != want || row.AvailablePodCount != want {
			t.Errorf("tick %d decoder has %d pods, %d serving, %d available and operation %+v", tick, row.PodCount, row.ServingPodCount, row.AvailablePodCount, row.Operation)
		}
	})
}

func checkProbeConditions(t *testing.T, pod *corev1.Pod, tick int, containers, gate, ready bool) {
	t.Helper()
	gotContainers, gotGate, gotReady := podreadiness.IsContainersReady(pod), podreadiness.IsServing(pod), podreadiness.IsPodReady(pod)
	if gotContainers != containers || gotGate != gate || gotReady != ready {
		t.Errorf("tick %d %s ContainersReady/gate/PodReady = %t/%t/%t, want %t/%t/%t",
			tick, pod.Name, gotContainers, gotGate, gotReady, containers, gate, ready)
	}
	if len(pod.Status.ContainerStatuses) != 1 || pod.Status.ContainerStatuses[0].Ready != containers {
		t.Errorf("tick %d runner statuses %+v, want one runner with Ready=%t", tick, pod.Status.ContainerStatuses, containers)
	}
}

func checkProbeTime(t *testing.T, pod *corev1.Pod, kind corev1.PodConditionType, want time.Time) {
	t.Helper()
	for _, condition := range pod.Status.Conditions {
		if condition.Type == kind && condition.LastTransitionTime.Time.Equal(want) {
			return
		}
	}
	t.Errorf("%s needs %s transition at %v, got %+v", pod.Name, kind, want, pod.Status.Conditions)
}
