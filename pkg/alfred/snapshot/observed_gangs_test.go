package snapshot

import (
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// A waiting gang carries the required node affinity of its pods.
func TestBuildKeepsTheRequiredNodeAffinityOfAWaitingGang(t *testing.T) {
	f := waitingGangFixture("4")
	required := requiredAffinity("example.com/reserved", corev1.NodeSelectorOpDoesNotExist)
	for _, pod := range f.pods {
		pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: required}}
	}
	snap := buildOMENativeFixtureSnapshot(t, f)
	if len(snap.WaitingGangs) != 1 || len(snap.WaitingGangs[0].Scheduling) != 1 {
		t.Fatalf("waiting gangs = %+v, want one gang with one node selection", snap.WaitingGangs)
	}
	if got := snap.WaitingGangs[0].Scheduling[0].RequiredNodeAffinity; !reflect.DeepEqual(got, required) {
		t.Errorf("required affinity = %+v, want %+v", got, required)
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
