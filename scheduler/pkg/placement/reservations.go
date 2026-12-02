package placement

import (
	"slices"
	"time"

	v1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

// NodeClaims names the reservations that a member must leave room for.
type NodeClaims map[string]uint64

// EvictionPod names the pod and the PodGroup it belonged to when the scheduler selected it.
type EvictionPod struct {
	v1.ObjectReference
	Group string
}

// EvictionRequests keeps the outstanding pods with the priority of the most important group selected.
type EvictionRequests struct {
	Pods            []EvictionPod
	HighestPriority int32
}

type evictionHold struct {
	domain       Domain
	currentNodes map[string]struct{}
	pending      EvictionRequests
}

// PendingEvictions returns the original pods whose eviction failed while this gang still owns the reservation.
func (p *DomainAssignments) PendingEvictions(gang Gang, now time.Time) (string, uint64, EvictionRequests) {
	p.mu.Lock()
	defer p.mu.Unlock()
	c := p.byGroup[gang.Group]
	if c == nil || c.owner != gang.Owner || c.domain.TopologyKey != gang.TopologyKey || !now.Before(c.heldUntil) {
		return "", 0, EvictionRequests{}
	}
	requests := p.evictions[c.id].pending
	requests.Pods = slices.Clone(requests.Pods)
	return c.domain.Name, c.id, requests
}

// EvictionActive reports whether this reservation can still send a pod eviction.
func (p *DomainAssignments) EvictionActive(group string, id uint64, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	c := p.byGroup[group]
	return c != nil && c.id == id && c.remaining > 0 && now.Before(c.heldUntil)
}

// SetPendingEvictions keeps failed requests with the reservation that selected the pods.
func (p *DomainAssignments) SetPendingEvictions(id uint64, requests EvictionRequests) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if hold, ok := p.evictions[id]; ok {
		requests.Pods = slices.Clone(requests.Pods)
		hold.pending = requests
		p.evictions[id] = hold
	}
}

// RefreshEvictionNodes includes nodes that joined a held domain while its pods were leaving.
func (p *DomainAssignments) RefreshEvictionNodes(read func(Domain, map[string]struct{})) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, hold := range p.evictions {
		clear(hold.currentNodes)
		read(hold.domain, hold.currentNodes)
	}
}

func (p *DomainAssignments) otherEviction(id uint64, node string) uint64 {
	for owner, hold := range p.evictions {
		_, present := hold.currentNodes[node]
		if owner != id && (present || p.nodeOwner[node] == owner) {
			return owner
		}
	}
	return 0
}

func (p *DomainAssignments) claimedByAnother(id uint64, node string) bool {
	owner := p.nodeOwner[node]
	return owner != 0 && owner != id || p.otherEviction(id, node) != 0
}

func (p *DomainAssignments) reservedByAnother(own *commitment, domain Domain, names []string) bool {
	if len(names) == 0 {
		return false
	}
	var id uint64
	if own != nil {
		id = own.id
	}
	for _, c := range p.byGroup {
		if c != own && c.remaining > 0 && c.domain == domain && len(c.nodes) > 0 {
			return true
		}
	}
	return slices.ContainsFunc(names, func(name string) bool { return p.claimedByAnother(id, name) })
}

// HoldsEviction reports whether this attempt still reserves nodes while lower-priority pods leave.
func (p *DomainAssignments) HoldsEviction(id uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, held := p.evictions[id]
	return held
}

// OtherClaims reads the owners of just the nodes this member might use.
func (p *DomainAssignments) OtherClaims(id uint64, domain Domain, names []string) NodeClaims {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.otherClaims(id, domain, names)
}

func (p *DomainAssignments) otherClaims(id uint64, domain Domain, names []string) NodeClaims {
	var claims NodeClaims
	whole := p.domainOwner[domain]
	// Two reserved domains can gain a shared node. Each gang can still use
	// the nodes that belong to its reservation alone.
	_, holding := p.evictions[id]
	if !holding && len(p.evictions) != 0 {
		for _, name := range names {
			if owner := p.otherEviction(id, name); owner != 0 {
				whole = owner
				break
			}
		}
	}
	for _, owner := range p.unnamedOwners[domain] {
		if owner != id {
			whole = owner
			break
		}
	}
	for _, name := range names {
		owner := whole
		if owner == 0 || owner == id {
			owner = p.nodeOwner[name]
		}
		if holding && (owner == 0 || owner == id) {
			owner = p.otherEviction(id, name)
		}
		if owner == 0 || owner == id {
			continue
		}
		if claims == nil {
			claims = make(NodeClaims)
		}
		claims[name] = owner
	}
	return claims
}

// Caller holds the lock while exchanging a domain claim for the physical
// nodes that still have places for the gang's members.
func (p *DomainAssignments) indexClaims(c *commitment, add bool) {
	setOwner := func(node string) {
		if add {
			p.nodeOwner[node] = c.id
		} else if p.nodeOwner[node] == c.id {
			delete(p.nodeOwner, node)
		}
	}
	if len(c.promised) > 0 {
		for _, node := range c.promised {
			setOwner(node)
		}
		return
	}
	if len(c.nodes) == 0 {
		p.indexUnnamed(c, add)
		return
	}
	if add {
		p.domainOwner[c.domain] = c.id
	} else if p.domainOwner[c.domain] == c.id {
		delete(p.domainOwner, c.domain)
	}
	for node := range c.nodes {
		setOwner(node)
	}
}

func (p *DomainAssignments) indexUnnamed(c *commitment, add bool) {
	owners := p.unnamedOwners[c.domain]
	if add {
		p.unnamedOwners[c.domain] = append(owners, c.id)
		return
	}
	owners = slices.DeleteFunc(owners, func(id uint64) bool { return id == c.id })
	if len(owners) == 0 {
		delete(p.unnamedOwners, c.domain)
	} else {
		p.unnamedOwners[c.domain] = owners
	}
}

// ReserveInDomain reserves room where the gang ran. It replaces only the
// completed attempt the caller read. A gang that must wait keeps its previous
// domain and promises no nodes until all the remaining members fit.
func (p *DomainAssignments) ReserveInDomain(gang Gang, previous uint64, domain string, remaining int,
	free topology.FreeByDomain, names map[string][]string, fit func(NodeClaims) []string) (uint64, NodeClaims) {
	p.mu.Lock()
	defer p.mu.Unlock()
	old := p.byGroup[gang.Group]
	if !completedAttempt(old, previous, gang.Owner) {
		return 0, nil
	}
	d := Domain{TopologyKey: gang.TopologyKey, Name: domain}
	nodes := nodeSet(names[domain])
	var promised []string
	if p.blocked(d, names[domain]) {
		claims := p.otherClaims(previous, d, names[domain])
		if promised = fit(claims); len(promised) == 0 {
			return 0, claims
		}
		for _, name := range promised {
			if _, inDomain := nodes[name]; !inDomain || claims[name] != 0 {
				return 0, claims
			}
		}
	}
	c := &commitment{domain: d, owner: gang.Owner, id: p.nextCommitmentID(), nodes: nodes, promised: promised,
		soleFit: !p.hasAlternative(d, remaining, free, names)}
	p.byGroup[gang.Group] = c
	p.setRemaining(c, remaining)
	return c.id, nil
}

func completedAttempt(c *commitment, id uint64, owner string) bool {
	if c == nil {
		return id == 0
	}
	return c.id == id && c.owner == owner && c.remaining == 0
}

func (p *DomainAssignments) hasAlternative(domain Domain, size int, free topology.FreeByDomain, names map[string][]string) bool {
	for name, room := range free {
		if name != domain.Name && room >= size && !p.blocked(Domain{TopologyKey: domain.TopologyKey, Name: name}, names[name]) {
			return true
		}
	}
	return false
}
