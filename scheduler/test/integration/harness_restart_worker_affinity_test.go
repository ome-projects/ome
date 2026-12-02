package integration

import (
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

func workerForNode(name, ns, node string) *v1.Pod {
	pod := makeGangPod(name, ns, "gang")
	term := v1.NodeSelectorTerm{MatchFields: []v1.NodeSelectorRequirement{{
		Key: "metadata.name", Operator: v1.NodeSelectorOpIn, Values: []string{node},
	}}}
	affinity := &v1.NodeAffinity{}
	if name == "worker-a" {
		affinity.RequiredDuringSchedulingIgnoredDuringExecution = &v1.NodeSelector{NodeSelectorTerms: []v1.NodeSelectorTerm{term}}
	} else {
		// A flexible worker would prefer the very node its sibling needs.
		affinity.PreferredDuringSchedulingIgnoredDuringExecution = []v1.PreferredSchedulingTerm{{Weight: 100, Preference: term}}
	}
	pod.Spec.Affinity = &v1.Affinity{NodeAffinity: affinity}
	return pod
}

func TestRestartWithABoundLeaderLeavesTheOnlySuitableNodeForItsWorker(t *testing.T) {
	for _, order := range [][]string{
		{"worker-a", "worker-b", "worker-c"}, {"worker-a", "worker-c", "worker-b"},
		{"worker-b", "worker-a", "worker-c"}, {"worker-b", "worker-c", "worker-a"},
		{"worker-c", "worker-a", "worker-b"}, {"worker-c", "worker-b", "worker-a"},
	} {
		t.Run(strings.Join(order, "_"), func(t *testing.T) {
			restartWithWorkersInOrder(t, order)
		})
	}
}

func restartWithWorkersInOrder(t *testing.T, order []string) {
	t.Helper()
	const ns = "worker-affinity"
	tc := startScheduler(t, globalKubeConfig, gangPackOptions(t)...)
	defer func() { tc.teardown(t) }()
	createNamespace(t, tc, ns)
	nodes := createGPUNodes(t, tc, "worker-node", "a", 4)
	createPodGroupOf(t, tc, ns, "gang", 4, time.Minute)
	createPod(t, tc, makeGangPod("leader", ns, "gang"))
	for _, name := range order {
		createPod(t, tc, workerForNode(name, ns, nodes[0]))
	}
	names := append([]string{"leader"}, order...)
	first := boundNodes(t, tc, ns, names, 30*time.Second)
	if first["worker-a"] != nodes[0] {
		t.Fatalf("before restart the constrained worker bound to %s, want %s", first["worker-a"], nodes[0])
	}
	deleteAtOnce(t, tc, ns, order)
	waitForCachedPods(t, tc, 1, 30*time.Second)
	tc.stop(t)

	tc = startScheduler(t, globalKubeConfig, gangPackOptions(t)...)
	waitForCachedPods(t, tc, 1, 30*time.Second)
	for _, name := range order {
		pod := workerForNode(name, ns, nodes[0])
		pod.Spec.SchedulingGates = []v1.PodSchedulingGate{{Name: heldBackGate}}
		createPod(t, tc, pod)
	}
	for i, name := range order {
		letIn(t, tc, ns, []string{name})
		if i == len(order)-1 {
			break
		}
		waiting := waitForMembersAtGate(t, tc, ns, i+1, 30*time.Second)
		if waiting[name] == "" || len(boundNow(t, tc, ns, order)) != 0 {
			t.Fatalf("after worker %s arrived: waiting %v, want every arrival waiting and no worker bound", name, waiting)
		}
	}
	after := boundNodes(t, tc, ns, names, 30*time.Second)
	occupied := sets.New[string]()
	for _, node := range after {
		occupied.Insert(node)
	}
	if occupied.Len() != len(names) || after["leader"] != first["leader"] || after["worker-a"] != nodes[0] {
		t.Fatalf("after restart: nodes %v, want four distinct nodes, leader on %s and worker-a on %s", after, first["leader"], nodes[0])
	}
}
