package gangpack

import (
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeaffinity"
)

func TestHeldGangCanWaitForANodeRequiredByItsProfile(t *testing.T) {
	f, leader, _ := leaderWithBusyPorts(t, false)
	leader.Spec.Containers[0].Ports = nil
	f.nodes[len(f.nodes)-1].Node().Labels["example.com/eligible"] = "yes"
	terms := []v1.NodeSelectorTerm{{MatchExpressions: []v1.NodeSelectorRequirement{
		{Key: "example.com/eligible", Operator: v1.NodeSelectorOpIn, Values: []string{"yes"}},
	}}}
	args := &config.NodeAffinityArgs{AddedAffinity: &v1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{NodeSelectorTerms: terms},
	}}
	plugin, err := nodeaffinity.New(t.Context(), args, nil, feature.Features{})
	if err != nil {
		t.Fatal(err)
	}
	affinity := plugin.(*nodeaffinity.NodeAffinity)
	state := newCycleState()
	if _, st := affinity.PreFilter(t.Context(), state, leader, f.nodes); !st.IsSuccess() {
		t.Fatal(st)
	}
	f.h.filters = []framework.FilterPlugin{f.g, affinity}
	checkEvictionAfterPrivateNodesFail(t, f, leader, state)
}

func TestHeldGangCanUseAPrivatePortWhenItsWorkerMovesToTheSharedNode(t *testing.T) {
	f, leader, _ := leaderWithBusyPorts(t, false)
	first := f.nodes[0].Node()
	last := len(f.nodes) - 1
	shared := f.nodes[last].Node()
	first.Labels["example.com/worker"] = "yes"
	shared.Labels["example.com/worker"] = "yes"
	worker := f.g.podLister.(fakeGangPodLister).pods[1]
	worker.Spec.NodeSelector = map[string]string{"example.com/worker": "yes"}
	listener := f.nodes[0].GetPods()[0].GetPod().DeepCopy()
	listener.Name, listener.Spec.NodeName = "shared-listener", shared.Name
	f.nodes[0], f.nodes[last] = nodeInfo(first), nodeInfo(shared, listener)
	state := newCycleState()
	enableSharedNodePortFilter(t, f, state, leader)
	checkEvictionAfterPrivateNodesFail(t, f, leader, state)
}

func checkEvictionAfterPrivateNodesFail(t *testing.T, f *preemptionFixture, leader *v1.Pod, state framework.CycleState) {
	t.Helper()
	res, st := f.g.PreFilter(t.Context(), state, leader, f.nodes)
	if !st.IsSuccess() || res == nil || res.NodeNames.Len() == 0 {
		t.Fatalf("missing private candidates: %v %v", res, st)
	}
	for _, n := range f.nodes {
		if res.NodeNames.Has(n.Node().Name) && !f.h.RunFilterPluginsWithNominatedPods(t.Context(), state, leader, n).IsRejected() {
			t.Fatalf("expected %s to fail its configured filter", n.Node().Name)
		}
	}
	f.g.PostFilter(t.Context(), state, leader, nil)
	if !f.g.assignments.Reserving("team/h") || !f.g.assignments.Reserving("team/second") {
		t.Fatal("the gang can use its four places once the shared node is available")
	}
	releasePortTestGroup(t, f, "team/second")
	if f.h.activated[podAttemptKey(leader)] != leader {
		t.Fatal("releasing the shared node must retry the leader")
	}
}
