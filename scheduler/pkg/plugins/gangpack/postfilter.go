package gangpack

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"k8s.io/kube-scheduler/framework"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

// PostFilter keeps an eviction reservation when another gang holds a node the pod could still use.
// Once all possible nodes have failed, the gang releases its reservation so other pods can use it.
//
// A member vetoed in a domain new to its gang is activated here while another
// domain is untried: the vetoing filters register no event for a retry that only
// the plugin's failed-domain memory changes, and waiting siblings cannot plan for it.
//
// A gang that holds no assignment because no domain has room may preempt
// lower-priority work instead, when preemption is configured (see preemption.go).
func (g *GangPack) PostFilter(ctx context.Context, state framework.CycleState, pod *v1.Pod, _ framework.NodeToStatusReader) (*framework.PostFilterResult, *framework.Status) {
	assignment := readAssignment(state)
	if assignment == nil {
		wait := cycleStateValue[evictionRoomWait](state, evictionRoomWaitKey)
		if wait == nil {
			return g.preempt(ctx, state, pod)
		}
		assignment = wait.assignment
		if status := g.checkEvictionRoom(ctx, state, wait, pod); status != nil {
			return nil, status
		}
	} else if status := g.waitForSharedNode(ctx, state, assignment, pod); status != nil {
		return nil, status
	}
	if _, newDomain := g.releaseAttempt(assignment, pod, true); newDomain && !assignment.soleFit && g.handle != nil {
		gangActivationTotal.WithLabelValues(activationTriggerDomainFailed).Inc()
		g.handle.Activate(klog.Background(), map[string]*v1.Pod{pod.Namespace + "/" + pod.Name: pod})
	}
	return nil, framework.NewStatus(framework.Unschedulable, "gang reservation released after all candidate nodes were filtered")
}

func sharedNodesForMember(nodes []domainNode, claims placement.NodeClaims, member memberNeed) []string {
	var names []string
	for _, dn := range nodes {
		if claims[dn.node.Name] != 0 && member.fits(dn.info, dn.node) {
			names = append(names, dn.node.Name)
		}
	}
	return names
}

// Test a shared node as if its reservation had ended. Only a rejection by another
// filter rules it out. A failed read leaves the gang's reservation in place.
func (g *GangPack) possibleSharedNodes(ctx context.Context, state framework.CycleState, pod *v1.Pod, names []string) []string {
	if len(names) == 0 || g.handle == nil {
		return names
	}
	probe := state.Clone()
	probe.SetSkipFilterPlugins(state.GetSkipFilterPlugins().Union(sets.New(Name)))
	nodes := g.handle.SnapshotSharedLister().NodeInfos()
	var possible []string
	for _, name := range names {
		info, err := nodes.Get(name)
		if err == nil && info != nil && g.handle.RunFilterPluginsWithNominatedPods(ctx, probe, pod, info).IsRejected() {
			continue
		}
		possible = append(possible, name)
	}
	return possible
}

func (g *GangPack) waitForSharedNode(ctx context.Context, state framework.CycleState, a *assignmentState, pod *v1.Pod) *framework.Status {
	names := g.usableEvictionClaims(ctx, state, pod, a)
	if len(names) == 0 {
		return nil
	}
	return g.waitForEvictionClaims(a, pod, names)
}

func (g *GangPack) waitForEvictionClaims(a *assignmentState, pod *v1.Pod, names []string) *framework.Status {
	g.blockedMu.Lock()
	if !g.assignments.HoldsEviction(a.commitment) {
		g.blockedMu.Unlock()
		return nil
	}
	domain := placement.Domain{TopologyKey: a.topologyKey, Name: a.domain}
	claims := g.assignments.OtherClaims(a.commitment, domain, names)
	if len(claims) == len(names) {
		status := g.waitForReservedNodes(reservationWait{pod: pod, eviction: a.commitment}, claims)
		g.blockedMu.Unlock()
		return status
	}
	g.blockedMu.Unlock()
	// A reservation ended while the other filters ran. Its release could not requeue this pod yet.
	if g.handle != nil {
		g.activate(activationTriggerReservationReleased, map[string]*v1.Pod{podAttemptKey(pod): pod})
	}
	return framework.NewStatus(framework.Unschedulable, "a shared node became available. The scheduler will retry this pod")
}

func failedDomainKey(gang gangInfo) string {
	return gang.key + "\x00" + gang.uid
}

// markFailedDomain records a domain whose candidates all failed another Filter
// and reports whether the gang had not failed it before.
func (g *GangPack) markFailedDomain(gang gangInfo, domain placement.Domain) bool {
	g.failedMu.Lock()
	defer g.failedMu.Unlock()
	if g.failedDomains == nil {
		g.failedDomains = make(map[string]sets.Set[placement.Domain])
	}
	key := failedDomainKey(gang)
	if g.failedDomains[key] == nil {
		g.failedDomains[key] = sets.New[placement.Domain]()
	}
	if g.failedDomains[key].Has(domain) {
		return false
	}
	g.failedDomains[key].Insert(domain)
	return true
}

func (g *GangPack) clearFailedDomains(gang gangInfo) {
	g.failedMu.Lock()
	delete(g.failedDomains, failedDomainKey(gang))
	g.failedMu.Unlock()
}

// withoutFailedDomains returns a copy with failed domains removed. The caller
// retries the unfiltered map after this set is exhausted, producing a stable
// best-fit order rather than selecting the same failing domain forever.
func (g *GangPack) withoutFailedDomains(gang gangInfo, free topology.FreeByDomain) (topology.FreeByDomain, bool) {
	g.failedMu.Lock()
	failed := g.failedDomains[failedDomainKey(gang)].Clone()
	g.failedMu.Unlock()
	if len(failed) == 0 {
		return free, false
	}
	out := make(topology.FreeByDomain, len(free))
	for name, capacity := range free {
		if !failed.Has(placement.Domain{TopologyKey: gang.topologyKey, Name: name}) {
			out[name] = capacity
		}
	}
	return out, true
}
