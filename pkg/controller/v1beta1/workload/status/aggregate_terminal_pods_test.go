package status_test

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
)

// terminalPodGang is one gang of a leader and three workers, every member
// Ready with the serving gate True. leader changes the leader and worker
// changes the second worker; nil leaves the member as it is.
func terminalPodGang(leader, worker fixture.PodOption) []*corev1.Pod {
	keep := func(*corev1.Pod) {}
	if leader == nil {
		leader = keep
	}
	if worker == nil {
		worker = keep
	}
	return fixture.Pods(
		fixture.Pod("svc-a-engine-3-leader-0", fixture.AsLeader, leader),
		fixture.Pod("svc-a-engine-3-worker-0", fixture.AsWorker),
		fixture.Pod("svc-a-engine-3-worker-1", fixture.AsWorker, worker),
		fixture.Pod("svc-a-engine-3-worker-2", fixture.AsWorker),
	)
}

// A Failed or Succeeded pod runs no container again, and no Service lists
// it. A status write that moves the phase alone leaves the pod's Ready
// condition and its serving gate True, so the serving count reads the
// phase: such a pod counts for nothing. A gang serves through its leader,
// so a gang whose leader is terminal counts 0 whatever its workers read,
// and a gang with a terminal worker counts its leader and its live workers.
func TestCountServingPods_ATerminalPodServesNothing(t *testing.T) {
	single := func(opts ...fixture.PodOption) []*corev1.Pod {
		return fixture.Pods(fixture.Pod("svc-a-engine-3-default-0", opts...))
	}
	for _, tc := range []struct {
		name string
		pods []*corev1.Pod
		want int32
	}{
		{name: "a healthy single-pod Instance counts its pod", pods: single(), want: 1},
		{name: "a Failed pod with Ready and the gate still True counts 0", pods: single(fixture.Failed), want: 0},
		{name: "a Succeeded pod with Ready and the gate still True counts 0", pods: single(fixture.Succeeded), want: 0},
		{name: "a healthy gang counts its leader and its three workers", pods: terminalPodGang(nil, nil), want: 4},
		{name: "a gang with a Failed worker counts the leader and the two live workers", pods: terminalPodGang(nil, fixture.Failed), want: 3},
		{name: "a gang with a Succeeded worker counts the leader and the two live workers", pods: terminalPodGang(nil, fixture.Succeeded), want: 3},
		{name: "a gang with a Failed leader counts 0", pods: terminalPodGang(fixture.Failed, nil), want: 0},
		{name: "a gang with a Succeeded leader counts 0", pods: terminalPodGang(fixture.Succeeded, nil), want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := status.CountServingPods(tc.pods); got != tc.want {
				t.Fatalf("CountServingPods = %d, want %d", got, tc.want)
			}
		})
	}
}

// The counters an Instance publishes read the phase as the serving count
// does. A refused pod that the headless Service's slice still lists is
// neither serving nor Available, and it asks for no later pass on account
// of a Ready window it can never clear. A gang of four with a Failed worker
// publishes 4 pods, 3 serving and 3 Available, and is short of the serving
// threshold of 4.
func TestCountersForInstance_ATerminalPodIsNeitherServingNorAvailable(t *testing.T) {
	now := fixture.Epoch
	refused := fixture.Pod("svc-a-engine-3-default-0", fixture.ReadySince(now.Add(-5*time.Second)), fixture.Failed)
	listed := map[string]struct{}{refused.Name: {}}
	for _, window := range []status.AvailabilityWindow{{Now: now}, {MinReadySeconds: 20, Now: now}} {
		got, _ := status.CountersForInstance(fixture.Pods(refused), listed, window, nil)
		if got.PodCount != 1 || got.ServingPodCount != 0 || got.AvailablePodCount != 0 || got.NextAvailableIn != 0 {
			t.Fatalf("refused pod under a %ds window: %s, want pods=1 serving=0 available=0 nextAvailableIn=0s", window.MinReadySeconds, got)
		}
	}

	gang := terminalPodGang(nil, fixture.Failed)
	listed = map[string]struct{}{}
	for _, pod := range gang {
		listed[pod.Name] = struct{}{}
	}
	got, _ := status.CountersForInstance(gang, listed, status.AvailabilityWindow{Now: now}, nil)
	if got.PodCount != 4 || got.ServingPodCount != 3 || got.AvailablePodCount != 3 {
		t.Fatalf("gang with a Failed worker: %s, want pods=4 serving=3 available=3", got)
	}
	if status.InstanceMeetsThreshold(got.PodCount, got.ServingPodCount, 4) {
		t.Fatalf("a gang with a Failed worker meets the serving threshold of 4, want an Instance short of it")
	}

	whole, _ := status.CountersForInstance(terminalPodGang(nil, nil), listed, status.AvailabilityWindow{Now: now}, nil)
	if whole.PodCount != 4 || whole.ServingPodCount != 4 || whole.AvailablePodCount != 4 {
		t.Fatalf("healthy gang: %s, want pods=4 serving=4 available=4", whole)
	}
}
