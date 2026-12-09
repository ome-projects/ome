package replay_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

func TestGangMembersOnTheSameImageShareARevision(t *testing.T) {
	first, second := unityPod("v1"), unityPod("v1")
	first.Labels = map[string]string{query.LabelRevisionHash: "a"}
	second.Labels = map[string]string{query.LabelRevisionHash: "b"}
	var view replay.TickView
	view.Spec.PodsPerInstance = 2
	view.Pods = map[int32][]*corev1.Pod{0: {first, second}}
	if got := gangUnityProblems(view); len(got) != 1 {
		t.Errorf("two revisions of one image give %v, want one split gang", got)
	}
}
