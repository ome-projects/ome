package gangpack

import (
	"context"
	"maps"
	"slices"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/kube-scheduler/framework"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
)

type evictionPlacements struct {
	nodes   []domainNode
	members gangMembers
	need    int
}

// A node can become available to this pod when another gang releases space for a sibling.
func (g *GangPack) usableEvictionClaims(ctx context.Context, state framework.CycleState, pod *v1.Pod, a *assignmentState) []string {
	if a.eviction == nil {
		return nil
	}
	byCandidate := a.eviction.claimsForCandidates(a.claims, a.candidates)
	possible := g.possibleSharedNodes(ctx, state, pod, slices.Sorted(maps.Keys(byCandidate)))
	needed := sets.New[string]()
	for _, name := range possible {
		needed.Insert(byCandidate[name]...)
	}
	return sets.List(needed)
}

func (e *evictionPlacements) claimsForCandidates(claims placement.NodeClaims, offered sets.Set[string]) map[string][]string {
	member := e.members.classes[0]
	byCandidate := make(map[string][]string)
	for _, name := range sharedNodesForMember(e.nodes, claims, member) {
		byCandidate[name] = []string{name}
	}
	private := unclaimedNodes(e.nodes, claims)
	var untried []string
	for _, dn := range private {
		if !offered.Has(dn.node.Name) && member.fits(dn.info, dn.node) {
			untried = append(untried, dn.node.Name)
		}
	}
	if len(untried) > 0 {
		e.addWorkerClaims(private, claims, untried, byCandidate)
	}
	return byCandidate
}

// The whole gang fits on its private nodes. Moving this pod onto a sibling's place
// can displace one sibling, so try each shared node as the extra place.
func (e *evictionPlacements) addWorkerClaims(private []domainNode, claims placement.NodeClaims, untried []string, byCandidate map[string][]string) {
	options := append(slices.Clone(private), domainNode{})
	last := len(private)
	for _, dn := range e.nodes {
		name := dn.node.Name
		if claims[name] == 0 {
			continue
		}
		options[last] = dn
		possible := candidateNodes(options, e.members, e.need)
		for _, node := range untried {
			if possible.Has(node) {
				byCandidate[node] = append(byCandidate[node], name)
			}
		}
	}
}
