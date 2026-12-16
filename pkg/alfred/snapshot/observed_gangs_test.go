package snapshot

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// Build marks the accelerator pods that never preempt.
func TestBuildMarksThePodsThatNeverPreempt(t *testing.T) {
	never, lower := corev1.PreemptNever, corev1.PreemptLowerPriority
	a := omePod("prod", "never", "node1", "svc", "engine", 4, true)
	a.Spec.PreemptionPolicy = &never
	b := omePod("prod", "lower", "node1", "svc", "engine", 4, true)
	b.Spec.PreemptionPolicy = &lower
	reader := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(gpuNode("node1", "8", nil), a, b).Build()
	snap, err := Build(context.Background(), reader, Options{Now: func() time.Time { return buildNow }})
	if err != nil {
		t.Fatal(err)
	}
	for _, pod := range snap.Nodes["node1"].OMEPods {
		if pod.NeverPreempts != (pod.Name == "never") {
			t.Errorf("pod %s: NeverPreempts = %v", pod.Name, pod.NeverPreempts)
		}
	}
}

// A waiting gang carries the required node affinity of its pods.
func TestBuildKeepsTheRequiredNodeAffinityOfAWaitingGang(t *testing.T) {
	f := waitingGangFixture("4")
	required := &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
		{Key: "example.com/reserved", Operator: corev1.NodeSelectorOpDoesNotExist},
	}}}}
	for _, pod := range f.pods {
		pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: required}}
	}
	snap := buildOMENativeFixtureSnapshot(t, f)
	if len(snap.WaitingGangs) != 1 || len(snap.WaitingGangs[0].Scheduling) != 1 {
		t.Fatalf("waiting gangs = %+v, want one gang with one node selection", snap.WaitingGangs)
	}
	got := snap.WaitingGangs[0].Scheduling[0].RequiredNodeAffinity
	if got == nil || len(got.NodeSelectorTerms) != 1 || got.NodeSelectorTerms[0].MatchExpressions[0].Key != "example.com/reserved" {
		t.Errorf("required node affinity = %+v, want that of the gang's pods", got)
	}
}

// A waiting gang carries the topology key its component names, if any.
func TestBuildReadsTheTopologyKeyOfAWaitingGang(t *testing.T) {
	for _, key := range []string{"", "example.com/rack"} {
		f := waitingGangFixture("4")
		if key != "" {
			f.ir.Spec.TopologyKey = &key
		}
		snap := buildOMENativeFixtureSnapshot(t, f)
		if len(snap.WaitingGangs) != 1 || snap.WaitingGangs[0].TopologyKey != key {
			t.Errorf("component key %q: waiting gangs = %+v, want one gang with that key", key, snap.WaitingGangs)
		}
	}
}
