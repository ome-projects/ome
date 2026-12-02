package replay

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const pairedRebuildWalk = `scenario: paired-rebuild
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: example.com/runner:v1, updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}}
      decoder: {replicas: 6, image: example.com/runner:v1, updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 3, maxUnavailable: 0}}}
    pairingProtocol: pair-v1
    groups: [{components: [engine, decoder], blueGreen: {}}]
  config: {requeue: 10s, ratioTolerancePercent: 5, instanceReadyTimeout: 30m}
  replicas:
    engine: {nodeName: node-a, terminationGracePeriodSeconds: 60}
    decoder: {nodeName: node-a, terminationGracePeriodSeconds: 60}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 5s
      - spec.pairingProtocol: {protocol: null}
  - tick: 3
    events:
      - clock.advance: 5s
  - tick: 4
    events:
      - clock.advance: 5s
      - member.surgePodCreated: {component: decoder, index: 0}
  - tick: 5
    events:
      - clock.advance: 5s
      - member.recreateStarted: {component: engine, index: 0}
      - member.surgePodCreated: {component: decoder, index: 1}
  - tick: 6
    events:
      - clock.advance: 5s
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}
`

func TestRecreateStopsServingBeforePodDeletion(t *testing.T) {
	views := recreateViews(t, pairedRebuildWalk)
	before, draining := views[3], views[4]
	old := requirePodSet(t, before, firstEnginePod, 1)
	pod := requirePodSet(t, draining, old.Name, 1)
	row := engineRow(t, draining, 0)
	if pod.UID != old.UID || pod.DeletionTimestamp != nil || !podreadiness.IsContainersReady(pod) ||
		!pod.Status.ContainerStatuses[0].Ready || podreadiness.IsPodReady(pod) || podreadiness.IsServing(pod) {
		t.Errorf("old pod before deletion: same UID=%t, deleting=%t, ContainersReady=%t, PodReady=%t, serving=%t",
			pod.UID == old.UID, pod.DeletionTimestamp != nil, podreadiness.IsContainersReady(pod), podreadiness.IsPodReady(pod), podreadiness.IsServing(pod))
	}
	status := draining.Replicas[v1beta1.EngineComponent].Status
	if status.ReadyReplicas != 2 || status.AvailableReplicas != 2 || status.ServingReplicas != 1 {
		t.Errorf("drain published %d Ready, %d available, %d serving, want 2, 2, 1",
			status.ReadyReplicas, status.AvailableReplicas, status.ServingReplicas)
	}
	deadline := metav1.NewTime(draining.Now.Add(30 * time.Minute))
	if row.Operation == nil || row.Operation.Step != types.UpdateStepDrain || !row.Operation.Deadline.Equal(&deadline) ||
		row.PodCount != 1 || row.AvailablePodCount != 1 || row.ServingPodCount != 0 {
		t.Errorf("draining row has %d pods, %d available, %d serving and operation %+v", row.PodCount, row.AvailablePodCount, row.ServingPodCount, row.Operation)
	}
}

func TestSurgePublishesItsOpeningDeadline(t *testing.T) {
	for _, tc := range []struct {
		name, walk string
		timeout    time.Duration
	}{
		{"operator setting", pairedRebuildWalk, 30 * time.Minute},
		{"component setting", strings.Replace(pairedRebuildWalk, "decoder: {replicas: 6", "decoder: {instanceReadyTimeout: 47s, replicas: 6", 1), 47 * time.Second},
		{"without a readiness window", strings.Replace(pairedRebuildWalk, ", instanceReadyTimeout: 30m", "", 1), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkSurgeDeadlines(t, recreateViews(t, tc.walk), tc.timeout)
		})
	}
}

func TestRecreateLosesAvailabilityAfterTheServingGateCloses(t *testing.T) {
	walk := strings.Replace(pairedRebuildWalk, "      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}", "", 1)
	views := recreateViews(t, walk)
	pod := requirePodSet(t, views[5], firstEnginePod, 1)
	status := views[5].Replicas[v1beta1.EngineComponent].Status
	if pod.DeletionTimestamp != nil || !podreadiness.IsContainersReady(pod) || podreadiness.IsPodReady(pod) ||
		status.ReadyReplicas != 2 || status.AvailableReplicas != 1 || status.ServingReplicas != 1 {
		t.Errorf("the same pod is still draining: deleting=%t, counts %d Ready, %d available, %d serving",
			pod.DeletionTimestamp != nil, status.ReadyReplicas, status.AvailableReplicas, status.ServingReplicas)
	}
}

func TestSurgeKeepsTheOpeningTimeAcrossTwoObservationsInOneTick(t *testing.T) {
	const surge = "      - member.surgePodCreated: {component: decoder, index: 0}"
	walk := strings.Replace(pairedRebuildWalk, surge, surge+"\n      - clock.advance: 3s\n"+surge, 1)
	views := recreateViews(t, walk)
	start := views[3].Now.Add(-3 * time.Second)
	deadline := metav1.NewTime(start.Add(30 * time.Minute))
	for _, v := range views[3:] {
		row := recreateRows(t, v.Replicas[v1beta1.DecoderComponent])[0]
		if row.Operation == nil || !row.Operation.StartedAt.Time.Equal(start) || !row.Operation.Deadline.Equal(&deadline) {
			t.Errorf("tick %d should keep the first surge's start and deadline, got %+v", v.Tick, row.Operation)
		}
	}
}

func checkSurgeDeadlines(t *testing.T, views []TickView, timeout time.Duration) {
	t.Helper()
	for i := 3; i < len(views); i++ {
		rows := recreateRows(t, views[i].Replicas[v1beta1.DecoderComponent])
		for index, start := range []TickView{views[3], views[4]} {
			if views[i].Tick < start.Tick {
				continue
			}
			op := rows[index].Operation
			if op == nil || op.Step != types.UpdateStepSurge {
				t.Fatalf("tick %d decoder %d has operation %+v", views[i].Tick, index, op)
			}
			want := metav1.Time{}
			if timeout > 0 {
				want = metav1.NewTime(start.Now.Add(timeout))
			}
			if !op.StartedAt.Time.Equal(start.Now) || !op.Deadline.Equal(&want) {
				t.Errorf("tick %d decoder %d opened at %s with deadline %s, want %s and %s", views[i].Tick, index, op.StartedAt, op.Deadline, start.Now, want)
			}
		}
	}
}

func TestAReplicaCanReportAnOlderGenerationDuringAnAnnotationEdit(t *testing.T) {
	walk := podDeletionWalk + `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0, kubeletStopped: true}
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
    events: [{ir.stale: {component: engine, lag: generation}}]
  - tick: 4
`
	views := recreateViews(t, walk)
	replica := views[2].Replicas[v1beta1.EngineComponent]
	if replica.Status.ObservedGeneration != replica.Generation-1 || replica.Status.ObservedTemplateHash != "" {
		t.Fatalf("tick 3 reports generation %d and template hash %q, want generation %d and an empty hash", replica.Status.ObservedGeneration, replica.Status.ObservedTemplateHash, replica.Generation-1)
	}
	next := views[3].Replicas[v1beta1.EngineComponent]
	if next.Status.ObservedGeneration != next.Generation {
		t.Fatalf("tick 4 reports generation %d, want %d", next.Status.ObservedGeneration, next.Generation)
	}
}

func TestDelayedEndpointRecordsTheReadyChange(t *testing.T) {
	walk := pairedRebuildWalk + `  - tick: 7
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: decoder, index: 0, listedAfter: 25s}
  - tick: 8
    events:
      - clock.advance: 25s
`
	views := recreateViews(t, walk)
	ready := views[6].Now.UTC().Format(time.RFC3339Nano)
	for i, want := range []int{0, 1} {
		v := views[6+i]
		observed := false
		for _, slice := range v.EndpointSlices {
			if slice.Annotations[corev1.EndpointsLastChangeTriggerTime] != ready {
				continue
			}
			observed = true
			if n := len(slice.Endpoints); n != want {
				t.Errorf("tick %d Service %s lists %d endpoints, want %d", v.Tick, slice.Labels[discoveryv1.LabelServiceName], n, want)
			}
		}
		if !observed {
			t.Errorf("tick %d has no endpoint slice that records the decoder's Ready at %s", v.Tick, ready)
		}
	}
}
