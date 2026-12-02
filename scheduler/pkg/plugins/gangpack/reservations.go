package gangpack

import (
	"slices"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/kube-scheduler/framework"
	schedutil "k8s.io/kubernetes/pkg/scheduler/util"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

// A running pod can exclude a worker that has no placement rules of its own.
func residentRulesMayExclude(rules []framework.AffinityTerm, members []*v1.Pod) bool {
	for _, rule := range rules {
		_, byNamespaceLabel := rule.NamespaceSelector.Requirements()
		for _, member := range members {
			if member != nil && (byNamespaceLabel || rule.Namespaces.Has(member.Namespace)) &&
				rule.Selector.Matches(labels.Set(member.Labels)) {
				return true
			}
		}
	}
	return false
}

// The other scheduler filters choose the nodes for pods with these requirements.
func needsOtherFilters(pod *v1.Pod) bool {
	if pod == nil {
		return false
	}
	spec := &pod.Spec
	if len(schedutil.GetHostPorts(pod)) > 0 || len(spec.ResourceClaims) > 0 || len(spec.SchedulingGates) > 0 {
		return true
	}
	if len(framework.GetPodAffinityTerms(spec.Affinity)) > 0 || len(framework.GetPodAntiAffinityTerms(spec.Affinity)) > 0 {
		return true
	}
	for _, rule := range spec.TopologySpreadConstraints {
		if rule.WhenUnsatisfiable == v1.DoNotSchedule {
			return true
		}
	}
	for _, v := range spec.Volumes {
		if v.EmptyDir == nil && v.Secret == nil && v.ConfigMap == nil && v.Projected == nil && v.DownwardAPI == nil {
			return true
		}
	}
	return false
}

// A member can take any node that leaves room for its siblings. Once the
// framework picks one, these names protect a feasible place for each sibling.
func (r *gangRoom) siblingNodes(node, count int) []string {
	r.room[node]--
	defer func() { r.room[node]++ }()
	names := make([]string, 0, count)
	if len(r.members.classes) == 1 {
		for n, slots := range r.room {
			if slots > 0 {
				names = append(names, r.nodes[n].node.Name)
				count -= slots
				if count <= 0 {
					return names
				}
			}
		}
		return nil
	}
	matched, assigned := r.matchSiblings(r.room, count)
	if matched < count {
		return nil
	}
	for n, members := range assigned {
		if len(members) > 0 {
			names = append(names, r.nodes[n].node.Name)
		}
	}
	return names
}

func (r *gangRoom) nodesForGang(need int) []string {
	for n, dn := range r.nodes {
		if r.room[n] == 0 || !r.fit(n, 0) {
			continue
		}
		if need == 1 {
			return []string{dn.node.Name}
		}
		if siblings := r.siblingNodes(n, need-1); len(siblings) > 0 {
			return append(siblings, dn.node.Name)
		}
	}
	return nil
}

func unclaimedNodes(nodes []domainNode, claims placement.NodeClaims) []domainNode {
	if len(claims) == 0 {
		return nodes
	}
	free := make([]domainNode, 0, len(nodes))
	for _, dn := range nodes {
		if claims[dn.node.Name] == 0 {
			free = append(free, dn)
		}
	}
	return free
}

// Register the pods before a drain or an unwind can requeue them. A retry that
// still needs a promised node registers for the reservations it finds then.
func (g *GangPack) reserveInDomain(c *gangCycle, old uint64, domain string, remaining int, alternatives topology.FreeByDomain) *framework.Status {
	nodes := c.view.byDomain[domain]
	var names map[string][]string
	if alternatives == nil {
		names = map[string][]string{domain: nodeNames(nodes)}
	} else {
		names = c.view.namesByDomain()
	}
	match := func(claims placement.NodeClaims) []string {
		if c.need > 1 && c.members.wholeDomain && len(claims) > 0 {
			return nil
		}
		return newGangRoom(unclaimedNodes(nodes, claims), c.members, c.need).nodesForGang(c.need)
	}
	g.blockedMu.Lock()
	defer g.blockedMu.Unlock()
	id, claims := g.assignments.ReserveInDomain(c.gang.placementGang(), old, domain, remaining, alternatives, names, match)
	if id == 0 {
		return g.waitForUsableNodes(c, nodes, claims)
	}
	delete(g.waitingForNodes, podAttemptKey(c.pod))
	c.assignment = &assignmentState{domain: domain, topologyKey: c.gang.topologyKey, gang: c.gang, commitment: id,
		soleFit: g.assignments.SoleFit(c.gang.key, id)}
	return nil
}

const reservedNodeMessage = "node is reserved for a forming gang. The scheduler can try another node or retry when the reservation ends"

type reservationWait struct {
	pod      *v1.Pod
	ids      []uint64
	eviction uint64
}

// Releasing a node that cannot take any pending member gives the pod no new place to go.
func (g *GangPack) waitForUsableNodes(c *gangCycle, nodes []domainNode, claims placement.NodeClaims) *framework.Status {
	var usable placement.NodeClaims
	for _, dn := range nodes {
		owner := claims[dn.node.Name]
		if owner != 0 && slices.ContainsFunc(c.members.classes, func(m memberNeed) bool {
			return m.fits(dn.info, dn.node)
		}) {
			if usable == nil {
				usable = make(placement.NodeClaims)
			}
			usable[dn.node.Name] = owner
		}
	}
	if len(usable) > 0 {
		return g.waitForClaims(c.pod, usable)
	}
	return g.waitForClaims(c.pod, claims)
}

// The caller holds blockedMu so the last member's Reserve cannot miss this wait.
func (g *GangPack) waitForClaims(pod *v1.Pod, claims placement.NodeClaims) *framework.Status {
	return g.waitForReservedNodes(reservationWait{pod: pod}, claims)
}

func (g *GangPack) waitForReservedNodes(wait reservationWait, claims placement.NodeClaims) *framework.Status {
	for _, id := range claims {
		if !slices.Contains(wait.ids, id) {
			wait.ids = append(wait.ids, id)
		}
	}
	if len(wait.ids) == 0 {
		return framework.NewStatus(framework.Unschedulable, "the gang's node assignment changed. Wait for the scheduler to try again")
	}
	if g.waitingForNodes == nil {
		g.waitingForNodes = make(map[string]reservationWait)
	}
	key := podAttemptKey(wait.pod)
	delete(g.reservationBlocked, key)
	g.waitingForNodes[key] = wait
	gangAssignmentTotal.WithLabelValues("reserved").Inc()
	return framework.NewStatus(framework.Unschedulable, "another gang has reserved the needed nodes. The scheduler will retry when it releases them")
}
