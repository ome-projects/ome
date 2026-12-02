package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler"
	schedulerframework "k8s.io/kubernetes/pkg/scheduler/framework"
	fwkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"

	"sigs.k8s.io/ome/scheduler/pkg/plugins/gangpack"
)

const changedDomainKey = "example.com/room"

type topologyChange struct {
	*testContext
	plugin  *testedGangPack
	profile schedulerframework.Framework
	nodes   []fwk.NodeInfo
	pods    []*v1.Pod
}

// The leader has the least time left at the gate. Shorten its framework timer
// so its timeout and the two siblings' rejections are separate events.
type leaderNearTimeout struct{ *testedGangPack }

func (p leaderNearTimeout) Permit(ctx context.Context, state fwk.CycleState, pod *v1.Pod, node string) (*fwk.Status, time.Duration) {
	status, timeout := p.testedGangPack.Permit(ctx, state, pod, node)
	if pod.Name == "leader" && status.IsWait() {
		return status, min(timeout, time.Second)
	}
	return status, timeout
}

func newTopologyChange(t *testing.T, shortenLeaderWait bool) *topologyChange {
	t.Helper()
	s := &topologyChange{}
	opts := append(gangPackOptions(t), scheduler.WithFrameworkOutOfTreeRegistry(fwkruntime.Registry{
		gangpack.Name: func(ctx context.Context, args runtime.Object, h fwk.Handle) (fwk.Plugin, error) {
			p, err := newGangPack(ctx, args, h)
			if err != nil {
				return nil, err
			}
			s.plugin = p.(*testedGangPack)
			if shortenLeaderWait {
				return leaderNearTimeout{s.plugin}, nil
			}
			return s.plugin, nil
		},
	}))
	s.testContext = startScheduler(t, globalKubeConfig, opts...)
	t.Cleanup(func() { s.teardown(t) })
	s.profile = s.Scheduler.Profiles[v1.DefaultSchedulerName]
	const ns = "group-key"
	createNamespace(t, s.testContext, ns)
	for i, name := range []string{"original-node", "added-node"} {
		node := makeGPUNode(name, "a", 4)
		node.Labels[changedDomainKey] = "b"
		if i == 1 {
			delete(node.Labels, domainLabelKey)
		}
		node, err := s.ClientSet.CoreV1().Nodes().Create(s.Ctx, node, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		info := schedulerframework.NewNodeInfo()
		info.SetNode(node)
		s.nodes = append(s.nodes, info)
	}
	createPodGroupOf(t, s.testContext, ns, "gang", 4, time.Minute)
	for _, name := range []string{"leader", "worker-a", "worker-b", "worker-c"} {
		pod := makeGangPod(name, ns, "gang")
		// The scheduling gate keeps these pods out of the scheduler's queue.
		// The test chooses when each member gives up its reserved node.
		pod.Spec.SchedulingGates = []v1.PodSchedulingGate{{Name: heldBackGate}}
		pod, err := s.ClientSet.CoreV1().Pods(ns).Create(s.Ctx, pod, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		s.pods = append(s.pods, pod)
	}
	return s
}

type waitingMember struct {
	pod   *v1.Pod
	state fwk.CycleState
	node  fwk.NodeInfo
}

func (s *topologyChange) waitAtPermit(t *testing.T, member, node int) waitingMember {
	t.Helper()
	c := waitingMember{pod: s.pods[member].DeepCopy(), state: schedulerframework.NewCycleState(), node: s.nodes[node]}
	// The first pass may precede delivery of the four pods or their PodGroup.
	var status *fwk.Status
	err := wait.PollUntilContextTimeout(s.Ctx, 20*time.Millisecond, 10*time.Second, true, func(context.Context) (bool, error) {
		var result *fwk.PreFilterResult
		result, status = s.plugin.PreFilter(s.Ctx, c.state, c.pod, s.nodes)
		return status.IsSuccess() && !result.AllNodes() && result.NodeNames.Has(c.node.Node().Name), nil
	})
	if err != nil {
		t.Fatalf("member %s could not use node %s: %v, %v", c.pod.Name, c.node.Node().Name, status, err)
	}
	c.pod.Spec.NodeName = c.node.Node().Name
	info, err := schedulerframework.NewPodInfo(c.pod)
	if err != nil {
		t.Fatal(err)
	}
	c.node.AddPodInfo(info)
	if status := s.plugin.Reserve(s.Ctx, c.state, c.pod, c.pod.Spec.NodeName); !status.IsSuccess() {
		t.Fatalf("Reserve for %s: %v", c.pod.Name, status)
	}
	if status := s.waitOnProfile(c); !status.IsWait() {
		t.Fatalf("Permit for %s: %v, want Wait", c.pod.Name, status)
	}
	return c
}

func (s *topologyChange) finishUnreserve(t *testing.T, c waitingMember) {
	t.Helper()
	s.plugin.Unreserve(s.Ctx, c.state, c.pod, c.pod.Spec.NodeName)
	if err := c.node.RemovePod(klog.Background(), c.pod); err != nil {
		t.Fatal(err)
	}
}

func (s *topologyChange) changeKey(t *testing.T) {
	t.Helper()
	groups := s.SchedClient.SchedulingV1alpha1().PodGroups(s.pods[0].Namespace)
	group, err := groups.Get(s.Ctx, "gang", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	group.Annotations[topologyKeyAnnotation] = changedDomainKey
	updated, err := groups.Update(s.Ctx, group, metav1.UpdateOptions{})
	if err != nil || updated.UID != group.UID {
		t.Fatalf("update of PodGroup %s: %v, want the same UID", group.UID, err)
	}
}

// A pod outside the gang can use the second node under the original key.
// Under the edited key the same node belongs to the gang's reservation.
func (s *topologyChange) checkSecondNode(t *testing.T, held bool) {
	t.Helper()
	status := s.plugin.Filter(s.Ctx, schedulerframework.NewCycleState(), &v1.Pod{}, s.nodes[1])
	if status.IsSuccess() == held || (held && !strings.Contains(status.Message(), "reserved for a forming gang")) {
		t.Fatalf("another pod's Filter on the second node = %v, want reserved %t", status, held)
	}
}

func (s *topologyChange) expectRejection(t *testing.T, c waitingMember, reason string) {
	t.Helper()
	status := s.profile.WaitOnPermit(s.Ctx, c.pod)
	if !status.IsRejected() || !strings.Contains(status.Message(), reason) {
		t.Fatalf("%s received %v, want a rejection for %q", c.pod.Name, status, reason)
	}
}

type groupEditOrder struct {
	name              string
	useFrameworkTimer bool
	finishLeaderFirst bool
}

func TestPodGroupKeyChangesWhileThreeMembersWait(t *testing.T) {
	for _, order := range []groupEditOrder{
		{name: "timeout cleanup first", useFrameworkTimer: true, finishLeaderFirst: true},
		{name: "key read before timeout cleanup", useFrameworkTimer: true},
		{name: "key read while all three wait"},
		{name: "leader rejected after the edit", finishLeaderFirst: true},
	} {
		t.Run(order.name, func(t *testing.T) {
			s := newTopologyChange(t, order.useFrameworkTimer)
			old := []waitingMember{s.waitAtPermit(t, 0, 0), s.waitAtPermit(t, 1, 0), s.waitAtPermit(t, 2, 0)}
			if n := len(membersAtGate(s.testContext, s.pods[0].Namespace)); n != 3 {
				t.Fatalf("%d members at Permit before the edit or timeout, want 3", n)
			}
			s.checkSecondNode(t, false)
			s.changeKey(t)
			late := s.releaseOldLeader(t, old, order)
			for _, c := range old[1:] {
				s.expectRejection(t, c, "unwound")
				if c.pod.UID != late.pod.UID {
					s.finishUnreserve(t, c)
				}
			}
			if n := len(membersAtGate(s.testContext, old[0].pod.Namespace)); n != 0 {
				t.Fatalf("%d former waiters still at Permit", n)
			}
			fourth := s.waitAtPermit(t, 3, 1)
			s.checkSecondNode(t, true)
			s.finishUnreserve(t, late)
			s.checkSecondNode(t, true)
			if waiting := membersAtGate(s.testContext, old[0].pod.Namespace); len(waiting) != 1 || waiting[fourth.pod.Name] != fourth.pod.Spec.NodeName {
				t.Fatalf("members at Permit after the old callback: %v, want the fourth member on the second node", waiting)
			}
			// A waiter stays in the framework map until its binding cycle reads
			// the answer. A rejection already sent by the old callback wins here.
			s.profile.GetWaitingPod(fourth.pod.UID).Reject(gangpack.Name, "test finished")
			s.expectRejection(t, fourth, "test finished")
			s.finishUnreserve(t, fourth)
		})
	}
}

// The returned member finishes cleanup after the fourth member reserves its node.
func (s *topologyChange) releaseOldLeader(t *testing.T, old []waitingMember, order groupEditOrder) waitingMember {
	t.Helper()
	leader := old[0]
	switch {
	case order.useFrameworkTimer:
		s.expectRejection(t, leader, "rejected due to timeout")
	case order.finishLeaderFirst:
		s.rejectLeaderAfterEdit(t, leader)
	default:
		s.waitForChangedKeyToRejectOldAttempt(t)
		s.expectRejection(t, leader, "unwound")
		return leader
	}
	if order.finishLeaderFirst {
		s.finishUnreserve(t, leader)
		return old[2]
	}
	s.waitForChangedKeyToRejectOldAttempt(t)
	return leader
}

func (s *topologyChange) rejectLeaderAfterEdit(t *testing.T, leader waitingMember) {
	t.Helper()
	// The timer calls Reject. A distinct reason shows the leader was still
	// waiting when the API accepted the edit.
	const reason = "leader timeout delivered after the group edit"
	waiter := s.profile.GetWaitingPod(leader.pod.UID)
	if waiter == nil {
		t.Fatal("the leader already left the gate before the test delivered its timeout")
	}
	waiter.Reject(gangpack.Name, reason)
	s.expectRejection(t, leader, reason)
}

func (s *topologyChange) waitForChangedKeyToRejectOldAttempt(t *testing.T) {
	t.Helper()
	var status *fwk.Status
	err := wait.PollUntilContextTimeout(s.Ctx, 20*time.Millisecond, 10*time.Second, true, func(context.Context) (bool, error) {
		_, status = s.plugin.PreFilter(s.Ctx, schedulerframework.NewCycleState(), s.pods[3], s.nodes)
		return status.Code() == fwk.Unschedulable && strings.Contains(status.Message(), "topology key changed"), nil
	})
	if err != nil {
		t.Fatalf("fourth member did not see the key edit release the old attempt: %v, %v", status, err)
	}
}
