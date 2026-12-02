package gangpack

import (
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"
)

func TestHeldGangChecksThePortWhenItNeedsAFourthNode(t *testing.T) {
	for _, tc := range []struct {
		name                                  string
		sharedBusy, expire, workerNeedsShared bool
		wantHold                              bool
	}{
		{"a free shared port keeps the workers' nodes", false, false, false, true},
		{"four busy ports release the gang", true, false, false, false},
		{"the expired reservation cannot retry", false, true, false, false},
		{"the leader must leave the shared node for its worker", false, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, leader, _ := leaderWithBusyPorts(t, false)
			shared := f.nodes[len(f.nodes)-1]
			f.nodes[3].Node().Spec.Unschedulable = true
			if tc.sharedBusy {
				listener := f.nodes[0].GetPods()[0].GetPod().DeepCopy()
				listener.Name, listener.Spec.NodeName = "shared-listener", shared.Node().Name
				f.nodes[len(f.nodes)-1] = nodeInfo(shared.Node(), listener)
			}
			if tc.workerNeedsShared {
				pods := f.g.podLister.(fakeGangPodLister).pods
				pods[1].Spec.NodeSelector = map[string]string{v1.LabelHostname: shared.Node().Name}
				shared.Node().Labels[v1.LabelHostname] = shared.Node().Name
			}
			checkFourthNode(t, f, leader, tc.expire, tc.wantHold)
		})
	}
}

func checkFourthNode(t *testing.T, f *preemptionFixture, leader *v1.Pod, expire, wantHold bool) {
	t.Helper()
	state := newCycleState()
	_, status := f.g.PreFilter(t.Context(), state, leader, f.nodes)
	if status.Code() != framework.Unschedulable || readAssignment(state) != nil {
		t.Fatalf("three private nodes must leave the four-pod gang waiting, got %v", status)
	}
	enableSharedNodePortFilter(t, f, state, leader)
	if expire {
		releasePortTestGroup(t, f, "team/h")
	}
	f.g.PostFilter(t.Context(), state, leader, nil)
	if f.g.assignments.Reserving("team/h") != wantHold || !f.g.assignments.Reserving("team/second") {
		t.Fatalf("first reservation held=%t, want %t with the other gang still holding its nodes", f.g.assignments.Reserving("team/h"), wantHold)
	}
	releasePortTestGroup(t, f, "team/second")
	if got := f.h.activated[podAttemptKey(leader)] == leader; got != wantHold {
		t.Fatalf("releasing the shared node retried the leader=%t, want %t", got, wantHold)
	}
	if wantHold && !nodeports.Fits(leader, f.nodes[len(f.nodes)-1]) {
		t.Fatal("the shared node must have the port the leader is waiting for")
	}
}
