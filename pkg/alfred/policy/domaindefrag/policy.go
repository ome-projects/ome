// Package domaindefrag implements Alfred's topology-domain defragmentation
// policy (OEP-0008.2). A gang, an Instance whose pods run on several nodes,
// needs all of those nodes in one topology domain, such as a rack. Work spread
// thin over many domains leaves none with room for a large gang, although the
// pool has that room in total. The policy plans the Instance moves that leave
// more domains with room for a large gang, and reports them. Told to, it
// also asks for the moves that make room for a gang that is waiting. It is
// pure: it reads the snapshot and writes nothing but its gauge.
package domaindefrag

import (
	"cmp"
	"maps"
	"slices"
	"strconv"
	"time"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/metrics"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag/plan"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// PolicyName is the stable policy label used by metrics and reports.
const PolicyName = "domaindefragmentation"

// Policy is the topology-domain defragmentation policy.
type Policy struct {
	// Metrics, when set, receives how many gangs wait, by what each
	// evaluation does for them.
	Metrics *metrics.Metrics
}

var _ policy.Policy = &Policy{}

// Name implements policy.Policy.
func (*Policy) Name() string { return PolicyName }

// Enabled reports whether the policy is switched on.
func Enabled(cfg *config.Config) bool {
	enabled := cfg.Policies.DomainDefragmentation.Enabled
	return enabled != nil && *enabled
}

// poolPlan is the plan for one hardware pool. current, planned and bound
// count, for each size, the gangs that fit now, once the moves are done, and
// with the free nodes packed perfectly. moves are the plan it reports.
type poolPlan struct {
	layout                  *layout
	sizes                   []int
	sites                   []site
	current, planned, bound []int
	moves                   []plan.Move
	// requests are the moves Alfred asks for, and gangs says, for each
	// waiting gang of the pool, what the pass does for it. Both are empty
	// unless the policy may ask for moves.
	requests []request
	gangs    map[string]string
}

// report plans every hardware pool, keyed by pool, and returns the quota that
// moves in flight claim. The largest gang size ranks first.
func report(snap *snapshot.ClusterSnapshot, cfg *config.Config) (map[string]*poolPlan, *claims) {
	d := &cfg.Policies.DomainDefragmentation
	sizes := slices.Clone(d.GangSizes)
	slices.SortFunc(sizes, func(a, b int) int { return cmp.Compare(b, a) })
	// Replacements of every pool draw on the same queues.
	claimed := pending(snap)
	limits := plan.Limits{Moves: d.MaxMoves, PerOwner: d.MaxMovesPerWorkload, Spent: claimed.held}

	plans := map[string]*poolPlan{}
	for pool, l := range buildLayouts(snap, cfg) {
		domains := make([]plan.Domain, 0, len(l.domains))
		for _, domain := range l.domains {
			domains = append(domains, *domain)
		}
		p := &poolPlan{
			layout: l, sizes: sizes, sites: l.sites(snap, d.TopologyKey, claimed),
			current: plan.Headroom(domains, sizes), bound: plan.Packed(domains, sizes),
		}
		p.moves, p.planned = plan.Plan(reported(p.sites), sizes, limits)
		// A closed domain takes no work, and its room still counts.
		for _, s := range p.sites {
			if s.closed {
				for i, fits := range plan.Headroom([]plan.Domain{s.Domain}, sizes) {
					p.planned[i] += fits
				}
			}
		}
		plans[pool] = p
	}
	return plans, claimed
}

// build plans every hardware pool and, when the policy may ask for moves,
// serves the pool's waiting gangs.
func build(snap *snapshot.ClusterSnapshot, cfg *config.Config) map[string]*poolPlan {
	plans, claimed := report(snap, cfg)
	if executing(snap, cfg) {
		for _, pool := range slices.Sorted(maps.Keys(plans)) {
			p := plans[pool]
			p.requests, p.gangs = p.layout.requests(snap, cfg, pool, p.sizes, p.sites, claimed)
		}
	}
	return plans
}

// Evaluate returns the moves Alfred asks for and, as advisories, the rest of
// the plan. A move it asks for makes room for a gang that is waiting: its
// replacement must land in the planned domain, within the placement timeout.
// An advisory names the Instance to move, the node it would leave, and free
// nodes of the domain it would move to. The score is the negated number of
// the move's step, so earlier steps rank first and the moves of one step
// share a score.
func (p *Policy) Evaluate(snap *snapshot.ClusterSnapshot, cfg *config.Config) []policy.Candidate {
	if p.Metrics != nil {
		p.Metrics.DomainWaitingGangs.Reset()
	}
	if snap == nil || cfg == nil || !Enabled(cfg) {
		return nil
	}
	d := &cfg.Policies.DomainDefragmentation
	plans := build(snap, cfg)
	if p.Metrics != nil {
		for _, g := range snap.WaitingGangs {
			if pool := plans[g.GPUPool]; pool != nil && pool.gangs[g.Key] != "" {
				p.Metrics.DomainWaitingGangs.WithLabelValues(g.GPUPool, strconv.Itoa(g.Nodes), pool.gangs[g.Key]).Inc()
			}
		}
	}
	var out []policy.Candidate
	for _, name := range slices.Sorted(maps.Keys(plans)) {
		pool := plans[name]
		asked := map[string]bool{}
		for _, r := range pool.requests {
			c := pool.layout.candidate(r.Move)
			c.Executable, c.AdvisoryReason = true, ""
			c.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: d.TopologyKey, Values: []string{r.To}}
			c.PlacementTimeout = time.Duration(d.PlacementTimeoutSeconds) * time.Second
			c.Beneficiary = r.beneficiary.String()
			c.Nodes = r.Size
			c.HintTargetNodes = c.HintTargetNodes[:min(len(c.HintTargetNodes), policy.MaxHintTargets)]
			out = append(out, c)
			asked[r.Unit] = true
		}
		for _, move := range pool.moves {
			if !asked[move.Unit] {
				c := pool.layout.candidate(move)
				c.HintTargetNodes = c.HintTargetNodes[:min(len(c.HintTargetNodes), policy.MaxHintTargets)]
				out = append(out, c)
			}
		}
	}
	return out
}

// candidate describes the move as an advisory, which its caller may make a
// request: the Instance, the node it leaves and, as hints, free nodes of the
// planned domain, as many as the Instance needs. It takes those nodes, so no
// other move of the evaluation gets them.
func (l *layout) candidate(move plan.Move) policy.Candidate {
	target := l.instances[move.Unit]
	nodes := l.take(move.To, move.Size)
	return policy.Candidate{
		Policy:          PolicyName,
		Workload:        target.workload.NamespacedName,
		Component:       target.component.Type,
		Instance:        target.inst.Index,
		Mode:            target.component.DeploymentMode,
		Reason:          policy.ReasonDomainFragmentation,
		FromNode:        target.nodes[0],
		HintTargetNodes: nodes,
		AdvisoryReason:  policy.AdvisoryDomainMovePlanned,
		SurgeShaped:     true,
		FootprintGPUs:   target.inst.TotalGPUs,
		Score:           float64(-move.Step),
	}
}
