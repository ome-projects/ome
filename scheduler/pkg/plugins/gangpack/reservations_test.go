package gangpack

import (
	"slices"
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
)

// Both leaders could take the only node a worker needs. Each gang promises
// its worker a node before the other leader is admitted to the gate.
func TestTwoReturningGangsKeepTheirWorkersNodesUnderDifferentKeys(t *testing.T) {
	f := newPermitFleet(t, fleetShape{domains: 1, gangs: 2, gangSize: 2})
	f.snapshot = f.snapshot[:4]
	const otherKey = "topology.example.com/zone"
	for _, info := range f.snapshot {
		info.Node().Labels[otherKey] = "zone-a"
	}
	reader := f.plugin.pgReader.(fleetReader)
	facts := reader[fleetGangKey(1)]
	facts.topologyKey = otherKey
	reader[fleetGangKey(1)] = facts
	for g := range 2 {
		if !f.placeTogether(f.byGang[fleetGangKey(g)]) {
			t.Fatalf("gang %d found no original place", g)
		}
	}
	for g := range 2 {
		replacePair(f, g)
	}
	// The second leader could take the first worker's node. The second worker
	// needs the third node, so its flexible leader must use the fourth.
	firstWorker := f.snapshot[1].Node().Name
	secondWorker := f.snapshot[2].Node().Name
	f.member(0, 1).Spec.NodeSelector = map[string]string{v1.LabelHostname: firstWorker}
	f.member(1, 1).Spec.NodeSelector = map[string]string{v1.LabelHostname: secondWorker}
	requireMemberCycle(t, f, 0, 0, cycleWaiting)
	state := newCycleState()
	result, status := f.plugin.PreFilter(t.Context(), state, f.member(1, 0), f.snapshot)
	if !status.IsSuccess() || result.NodeNames.Len() != 1 || !result.NodeNames.Has(f.snapshot[3].Node().Name) {
		t.Fatalf("the second leader's candidates were %v, status %v", result, status)
	}
	if got := f.plugin.Filter(t.Context(), state, f.member(1, 0), f.entries[firstWorker]); got.IsSuccess() {
		t.Fatal("Filter offered the first worker's promised node under the other topology key")
	}
	requireMemberCycle(t, f, 1, 0, cycleWaiting)
	if len(f.handle.waiting) != 2 || len(f.bound) != 0 {
		t.Fatalf("both leaders must wait: %d waiting, %d bound", len(f.handle.waiting), len(f.bound))
	}
	for g, name := range []string{firstWorker, secondWorker} {
		result, st := f.plugin.PreFilter(t.Context(), newCycleState(), f.member(g, 1), f.snapshot)
		if !st.IsSuccess() || result.NodeNames.Len() != 1 || !result.NodeNames.Has(name) {
			t.Fatalf("worker %d must be able to finish while both leaders wait: %v, %v", g, result, st)
		}
	}
	requireMemberCycle(t, f, 0, 1, cycleBound)
	requireMemberCycle(t, f, 1, 1, cycleBound)
	f.checkBoundGangs()
}

// Each pair needs the same node for one member. Both members of the second
// pair wait outside the gate, so the first pair can finish or give its nodes back.
func TestReturningGangRetriesWhenItsReservationDrainsOrUnwinds(t *testing.T) {
	for _, unwind := range []bool{false, true} {
		name := "drain_fills_the_node_and_the_gang_uses_another_domain"
		if unwind {
			name = "unwind_frees_the_node_and_the_gang_returns_to_its_domain"
		}
		t.Run(name, func(t *testing.T) {
			f := newRollFleet(t, []int{4, 4}, []int{2, 2})
			for g := range 2 {
				replacePair(f, g)
			}
			key := "example.com/worker"
			for _, index := range []int{1, 5} {
				f.snapshot[index].Node().Labels[key] = "yes"
			}
			f.member(0, 1).Spec.NodeSelector = map[string]string{key: "yes"}
			f.member(1, 0).Spec.NodeSelector = map[string]string{key: "yes"}
			requireMemberCycle(t, f, 0, 0, cycleWaiting)
			blockedPairWaits(t, f)
			f.addGang(2, 1)
			requireMemberCycle(t, f, 2, 0, cycleBound)
			if len(f.handle.activated) != 0 {
				t.Fatal("a reservation in the other domain requeued the waiting pair")
			}
			if unwind {
				waiter := f.handle.waiting[f.member(0, 0).UID]
				f.plugin.Unreserve(t.Context(), waiter.state, waiter.pod, waiter.node)
				f.finishReleased()
			} else {
				requireMemberCycle(t, f, 0, 1, cycleBound)
			}
			checkRetriedPair(t, f, unwind)
		})
	}
}

func blockedPairWaits(t *testing.T, f *permitFleet) {
	t.Helper()
	key := fleetGangKey(1)
	previous, token, _, _ := f.plugin.assignments.GetOwned(key)
	f.handle.activated = nil
	for range 2 {
		for _, pod := range f.byGang[key] {
			state := newCycleState()
			_, status := f.plugin.PreFilter(t.Context(), state, pod, f.snapshot)
			if status.Code() != framework.Unschedulable || readAssignment(state) != nil || readNoRoom(state) != nil {
				t.Fatalf("%s did not wait outside the gate: %v", pod.UID, status)
			}
		}
	}
	domain, id, remaining, found := f.plugin.assignments.GetOwned(key)
	if !found || domain != previous || id != token || remaining != 0 {
		t.Fatalf("waiting pair lost its domain or claimed a node: %v, token %d, %d promised", domain, id, remaining)
	}
}

func checkRetriedPair(t *testing.T, f *permitFleet, unwind bool) {
	t.Helper()
	key := fleetGangKey(1)
	requeued := slices.Clone(f.handle.activated)
	if len(requeued) != 2 || !slices.Contains(requeued, f.member(1, 0)) || !slices.Contains(requeued, f.member(1, 1)) {
		t.Fatalf("one reservation release must requeue each of the two blocked members once, got %v", requeued)
	}
	start := f.cycles
	for _, pod := range requeued {
		f.scheduleOne(pod)
	}
	if !f.bound[f.member(1, 0).UID] || !f.bound[f.member(1, 1).UID] || f.cycles-start != len(requeued) {
		t.Fatalf("the pair did not bind in its %d requeued cycles", len(requeued))
	}
	domain, _ := assignedDomain(f.plugin.assignments, key)
	if (domain == fleetDomainName(0)) != unwind {
		t.Fatalf("the pair chose %s after unwind=%v", domain, unwind)
	}
	t.Logf("one reservation requeued %d pods in %d scheduling cycles", len(requeued), f.cycles-start)
}

func TestReturningGangsLeaveRoomForAWorkersHostPort(t *testing.T) {
	f := newRollFleet(t, []int{4}, []int{2, 2})
	for g := range 2 {
		replacePair(f, g)
	}
	worker := f.member(0, 1)
	occupyWorkersHostPort(f, worker, 1, 3)

	requireMemberCycle(t, f, 0, 0, cycleWaiting)
	other := f.member(1, 0)
	start := f.scheduleOne(other)
	if start == cycleWaiting {
		requireMemberCycle(t, f, 1, 1, cycleBound)
	}
	node := scheduleWorkerWithHostPort(t, f, worker)
	if want := f.snapshot[2].Node().Name; node != want {
		t.Fatalf("the first worker needs %s, the only free node with its port available. The second leader took %s", want, f.assumed[other.UID])
	}
	if start == cycleUnschedulable {
		requireMemberCycle(t, f, 1, 0, cycleWaiting)
		requireMemberCycle(t, f, 1, 1, cycleBound)
	}
	f.checkBoundGangs()
}

func scheduleWorkerWithHostPort(t *testing.T, f *permitFleet, worker *v1.Pod) string {
	t.Helper()
	state := newCycleState()
	result, st := f.plugin.PreFilter(t.Context(), state, worker, f.snapshot)
	if !st.IsSuccess() {
		return ""
	}
	for _, name := range f.candidates(result) {
		info := f.infos[name]
		if !nodeports.Fits(worker, info) || !f.plugin.Filter(t.Context(), state, worker, info).IsSuccess() {
			continue
		}
		info.AddPod(worker)
		f.assumed[worker.UID] = name
		if st := f.plugin.Reserve(t.Context(), state, worker, name); !st.IsSuccess() {
			t.Fatalf("Reserve refused the worker on %s: %v", name, st)
		}
		if got := f.permitOne(state, worker, name); got != cycleBound {
			t.Fatalf("the worker could take %s but its gang did not bind", name)
		}
		return name
	}
	return ""
}

func TestReturningWorkerWaitsForAReservedNodeWithItsHostPort(t *testing.T) {
	f := newRollFleet(t, []int{4}, []int{2, 2})
	for g := range 2 {
		replacePair(f, g)
	}
	worker := f.member(1, 1)
	occupyWorkersHostPort(f, worker, 2, 3)
	requireMemberCycle(t, f, 0, 0, cycleWaiting)
	requireMemberCycle(t, f, 1, 0, cycleUnschedulable)
	leader := f.handle.waiting[f.member(0, 0).UID]
	f.plugin.Unreserve(t.Context(), leader.state, leader.pod, leader.node)
	f.finishReleased()
	requireMemberCycle(t, f, 1, 0, cycleWaiting)
	if node := scheduleWorkerWithHostPort(t, f, worker); node != f.snapshot[1].Node().Name {
		t.Fatalf("the worker could not use the released node, got %q", node)
	}
}

func occupyWorkersHostPort(f *permitFleet, worker *v1.Pod, indices ...int) {
	ports := []v1.ContainerPort{{HostPort: 8080, Protocol: v1.ProtocolTCP}}
	worker.Spec.Containers[0].Ports = ports
	for _, index := range indices {
		name := f.snapshot[index].Node().Name
		f.infos[name].AddPod(&v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("listener-" + name)},
			Spec:       v1.PodSpec{NodeName: name, Containers: []v1.Container{{Name: "listener", Ports: ports}}},
		})
	}
}

func TestGangWithOtherNodeRequirementsKeepsItsDomain(t *testing.T) {
	for _, tc := range []struct {
		name     string
		spec     v1.PodSpec
		canShare bool
	}{
		{"projected volume", v1.PodSpec{Volumes: []v1.Volume{{VolumeSource: v1.VolumeSource{Projected: &v1.ProjectedVolumeSource{}}}}}, true},
		{"volume claim", v1.PodSpec{Volumes: []v1.Volume{{VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "disk"}}}}}, false},
		{"resource claim", v1.PodSpec{ResourceClaims: []v1.PodResourceClaim{{Name: "device"}}}, false},
		{"required spread", v1.PodSpec{TopologySpreadConstraints: []v1.TopologySpreadConstraint{{WhenUnsatisfiable: v1.DoNotSchedule}}}, false},
		{"preferred spread", v1.PodSpec{TopologySpreadConstraints: []v1.TopologySpreadConstraint{{WhenUnsatisfiable: v1.ScheduleAnyway}}}, true},
		{"required pod affinity", v1.PodSpec{Affinity: &v1.Affinity{PodAffinity: &v1.PodAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{TopologyKey: v1.LabelHostname}},
		}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRollFleet(t, []int{4}, []int{2, 2})
			for g := range 2 {
				replacePair(f, g)
			}
			worker := f.member(0, 1)
			worker.Spec.Affinity, worker.Spec.Volumes = tc.spec.Affinity, tc.spec.Volumes
			worker.Spec.ResourceClaims, worker.Spec.TopologySpreadConstraints = tc.spec.ResourceClaims, tc.spec.TopologySpreadConstraints
			requireMemberCycle(t, f, 0, 0, cycleWaiting)
			_, st := f.plugin.PreFilter(t.Context(), newCycleState(), f.member(1, 0), f.snapshot)
			if st.IsSuccess() != tc.canShare {
				t.Fatalf("the worker's domain can be shared=%t, got %v", tc.canShare, st)
			}
		})
	}
}

func TestRunningPodCanLimitAnIncomingWorkersNodes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		namespace string
		canShare  bool
	}{
		{"same namespace", fleetNamespace, false},
		{"another namespace", "team-b", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRollFleet(t, []int{4}, []int{2, 2})
			for g := range 2 {
				replacePair(f, g)
			}
			worker := f.member(0, 1)
			worker.Labels["role"] = "reader"
			node := f.snapshot[1].Node().Name
			f.infos[node].AddPod(&v1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: tc.namespace, Name: "resident", UID: "resident"},
				Spec: v1.PodSpec{NodeName: node, Affinity: &v1.Affinity{PodAntiAffinity: &v1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{
						TopologyKey:   v1.LabelHostname,
						LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "reader"}},
					}},
				}}},
			})
			requireMemberCycle(t, f, 0, 0, cycleWaiting)
			_, st := f.plugin.PreFilter(t.Context(), newCycleState(), f.member(1, 0), f.snapshot)
			if st.IsSuccess() != tc.canShare {
				t.Fatalf("the worker's domain can be shared=%t, got %v", tc.canShare, st)
			}
		})
	}
}

func TestReservationChangesExplainWhenTheSchedulerWillRetry(t *testing.T) {
	g := &GangPack{}
	pod := gangMember("first", "member", "1")
	for _, tc := range []struct {
		claims placement.NodeClaims
		next   string
	}{
		{nil, "scheduler to try again"},
		{placement.NodeClaims{"node-a": 1}, "scheduler will retry when it releases them"},
	} {
		st := g.waitForClaims(pod, tc.claims)
		if st.Code() != framework.Unschedulable || !strings.Contains(st.Message(), tc.next) {
			t.Errorf("the scheduling condition should explain the retry, got %v", st)
		}
	}
}

func TestReturningPairRetriesWhenANodeItCanUseIsReleased(t *testing.T) {
	f := newRollFleet(t, []int{6}, []int{2, 2, 2})
	for g := range 3 {
		replacePair(f, g)
	}
	selectNode := func(g, m, node int) {
		f.member(g, m).Spec.NodeSelector = map[string]string{v1.LabelHostname: f.snapshot[node].Node().Name}
	}
	selectNode(0, 1, 1)
	selectNode(1, 0, 1)
	selectNode(1, 1, 4)
	selectNode(2, 1, 3)
	requireMemberCycle(t, f, 0, 0, cycleWaiting)
	requireMemberCycle(t, f, 2, 0, cycleWaiting)
	blockedPairWaits(t, f)

	requireMemberCycle(t, f, 2, 1, cycleBound)
	pair := f.byGang[fleetGangKey(1)]
	for _, pod := range pair {
		if slices.Contains(f.handle.activated, pod) {
			t.Errorf("completing a gang on nodes 2 and 3 retried %s, which can only use node 1 or 4", pod.Name)
		}
	}
	f.handle.activated = nil
	leader := f.handle.waiting[f.member(0, 0).UID]
	f.plugin.Unreserve(t.Context(), leader.state, leader.pod, leader.node)
	f.finishReleased()
	for _, pod := range pair {
		if !slices.Contains(f.handle.activated, pod) {
			t.Errorf("releasing node 1 did not retry %s", pod.Name)
		}
	}
	requireMemberCycle(t, f, 1, 0, cycleWaiting)
	requireMemberCycle(t, f, 1, 1, cycleBound)
}
