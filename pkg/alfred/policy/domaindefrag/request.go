package domaindefrag

import (
	"cmp"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag/plan"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// moveGrace is how long a move in flight is taken to make room once its
// replacement exists. A move that has not started to drain its source by
// then is no longer waited for.
const moveGrace = 30 * time.Minute

// attempts bounds the plans made for one group of gangs because no gang of
// the group may take a step's moves out of its domain.
const attempts = 3

// executing reports whether the policy may ask for moves: Alfred executes,
// the policy is told to, the migration API takes a required target, and the
// snapshot says which GPU pods are in a Kueue queue.
func executing(snap *snapshot.ClusterSnapshot, cfg *config.Config) bool {
	d := &cfg.Policies.DomainDefragmentation
	return cfg.Mode == config.ModeExecute && d.Requests() && snap.GPUQueuesRead &&
		snap.OMENativeExecutor.Available && snap.OMENativeExecutor.WireVersion == snapshot.MigrationRequestV2
}

// makesRoom reports whether a move in flight is taken to free its source
// soon. It is once its source drains. Before that, it is for moveGrace once
// its replacement exists, and for the placement timeout while it has none.
func makesRoom(m *snapshot.InFlight, cfg *config.Config, now time.Time) bool {
	if m.Phase == v1beta1.MigrationPhaseSurgeReady || m.Phase == v1beta1.MigrationPhaseDraining {
		return true
	}
	age := now.Sub(m.RequestedAt)
	if m.SurgeInstance != nil {
		return age < moveGrace
	}
	return age < time.Duration(cfg.Policies.DomainDefragmentation.PlacementTimeoutSeconds)*time.Second
}

// What a pass does for a waiting gang.
const (
	// gangHasRoom: a domain has room for the gang, or is about to.
	gangHasRoom = "Room"
	// gangRequested: Alfred asks for the moves of one step for the gang.
	gangRequested = "Requested"
	// gangAtLimit: the gang had its domains for the day.
	gangAtLimit = "DomainLimit"
	// gangNoQuota: Kueue could not admit the replacements of the Instances
	// that would have to move.
	gangNoQuota = "NoQuota"
	// gangNoPlan: no step within the limits frees a domain for the gang.
	gangNoPlan = "NoPlan"
)

// request is a move Alfred asks for, and what it makes room for.
type request struct {
	plan.Move
	beneficiary snapshot.Beneficiary
}

// beneficiary names the gang and a domain freed for it.
func beneficiary(g snapshot.WaitingGang, domain string) snapshot.Beneficiary {
	return snapshot.Beneficiary{Workload: g.Workload, Component: g.Component, Instance: g.Instance, Domain: domain}
}

// site is one domain as a pass sees it. Free is its room for a gang: the
// nodes that are free or about to be, less those that replacements in flight
// must still take and those that gangs and steps of the pass took.
type site struct {
	plan.Domain
	// now is the room for a replacement, which lands only on a node that is
	// free now: the free nodes, less those that replacements in flight and
	// steps of the pass take. A gang may have taken some of them.
	now int
	// closed is set for a domain that takes no work and in which no new
	// step starts: an Instance is moving out of it, it is held off as a
	// target, or a step of the pass frees it.
	closed bool
	// spent is set for a domain that gives no work: a replacement lands in
	// it.
	spent bool
	// short holds the Instances of the domain that could move but whose
	// replacement Kueue could not admit.
	short []plan.Unit
	// settled counts the nodes that waiting gangs took as room in the pass.
	settled int
}

// room is the number of nodes a plan may count as free in the domain: those
// a replacement may take now and, in a domain being finished, also those
// that are about to be free.
func (s *site) room(finishing bool) int {
	if finishing {
		return s.Free
	}
	return min(s.Free, s.now)
}

// donor says which domains a plan may free.
type donor struct {
	// finish names the one domain a plan finishes for the gang it was
	// started for. Empty, a plan may start on any domain that is not
	// closed and that allowed holds.
	finish string
	// allowed holds the domains the gangs may run on. Nil allows any.
	allowed map[string]bool
}

func (d donor) gives(s *site) bool {
	if d.finish != "" {
		return s.Name == d.finish
	}
	return !s.closed && (d.allowed == nil || d.allowed[s.Name])
}

// serving is the state of one pool while its waiting gangs are served.
type serving struct {
	l     *layout
	snap  *snapshot.ClusterSnapshot
	cfg   *config.DomainDefragmentation
	sizes []int
	sites []site
	// allowed holds, per waiting gang, the domains it may run on. Nil
	// allows any.
	allowed map[string]map[string]bool
	// moves and steps count what was asked for so far, and owners the moves
	// of each workload.
	moves, steps int
	owners       map[string]int
	claims       *claims
}

// requests returns the moves that give the pool's waiting gangs a domain, and
// what the pass does for each gang. Gangs are handled oldest first, in two
// rounds.
//
// The first round is for the gangs a domain was started for within the last
// day. Such a gang takes the room of a domain started for it, else other
// room, else it gets the step that finishes a domain started for it. A gang
// with none of these waits for the second round, which is for every other
// gang: it takes room that exists, or that moves in flight are about to
// free, or it gets one step that starts a new domain, unless it had its
// domains for the day. Room and steps go to one gang each: what a gang
// takes of a domain is not free for the next.
func (l *layout) requests(snap *snapshot.ClusterSnapshot, cfg *config.Config, pool string, sizes []int, sites []site, claimed *claims) ([]request, map[string]string) {
	d := &cfg.Policies.DomainDefragmentation
	var gangs []snapshot.WaitingGang
	for _, g := range snap.WaitingGangs {
		if g.GPUPool == pool {
			gangs = append(gangs, g)
		}
	}
	slices.SortFunc(gangs, func(a, b snapshot.WaitingGang) int {
		return cmp.Or(a.Since.Compare(b.Since), strings.Compare(a.Key, b.Key))
	})
	s := &serving{
		l: l, snap: snap, cfg: d, sizes: sizes, sites: slices.Clone(sites),
		allowed: map[string]map[string]bool{}, owners: map[string]int{}, claims: claimed,
	}
	state := map[string]string{}
	var out []request
	var others []snapshot.WaitingGang
	for _, g := range gangs {
		// Free nodes may hold pods that the gang would not preempt.
		if below := d.ReclaimableBelowPriority; below != nil && (g.NeverPreempts || g.Priority < *below) {
			state[g.Key] = gangNoPlan
			continue
		}
		// A gang its component places by another label needs room in a
		// domain of that label, which these moves do not make.
		if g.TopologyKey != "" && g.TopologyKey != d.TopologyKey {
			state[g.Key] = gangNoPlan
			continue
		}
		s.allowed[g.Key] = l.usableBy(snap, g)
		started := s.started(g)
		switch {
		case len(started) == 0:
			others = append(others, g)
		case s.settle(g, started) || s.settle(g, nil):
			state[g.Key] = gangHasRoom
		default:
			step, why := s.finish(g, started)
			if step == nil {
				state[g.Key] = why
				others = append(others, g)
				continue
			}
			out = append(out, step...)
			state[g.Key] = gangRequested
		}
	}

	// Gangs of one size that may run on the same domains are planned for
	// together.
	var groups [][]snapshot.WaitingGang
	index := map[string]int{}
	for _, g := range others {
		switch {
		case s.settle(g, nil):
			state[g.Key] = gangHasRoom
		case s.domains(g) >= d.MaxDomainsPerGang:
			state[g.Key] = gangAtLimit
		default:
			key := strconv.Itoa(g.Nodes) + " *"
			if allowed := s.allowed[g.Key]; allowed != nil {
				key = strconv.Itoa(g.Nodes) + " " + strings.Join(slices.Sorted(maps.Keys(allowed)), ",")
			}
			i, ok := index[key]
			if !ok {
				i, index[key] = len(groups), len(groups)
				groups = append(groups, nil)
			}
			groups[i] = append(groups[i], g)
		}
	}
	for _, group := range groups {
		steps, served, why := s.free(group, donor{allowed: s.allowed[group[0].Key]})
		out = append(out, steps...)
		for _, g := range group {
			switch {
			case served[g.Key]:
				state[g.Key] = gangRequested
			case state[g.Key] != gangNoQuota:
				state[g.Key] = why
			}
		}
	}
	return out, state
}

// started lists the pool's domains that were started for the gang within the
// last day and that it may run on, by name.
func (s *serving) started(g snapshot.WaitingGang) []string {
	allowed := s.allowed[g.Key]
	var domains []string
	for i := range s.sites {
		name := s.sites[i].Name
		if s.snap.BeneficiaryMoves[beneficiary(g, name).String()] > 0 && (allowed == nil || allowed[name]) {
			domains = append(domains, name)
		}
	}
	return domains
}

// domains counts the domains that were started for the gang within the last
// day, whether or not the pool still has them.
func (s *serving) domains(g snapshot.WaitingGang) int {
	started := 0
	for key, moves := range s.snap.BeneficiaryMoves {
		if b, ok := snapshot.ParseBeneficiary(key); ok && moves > 0 && b == beneficiary(g, b.Domain) {
			started++
		}
	}
	return started
}

// allowance is the number of moves that may still be asked for the gang out
// of the domain: a domain takes at most MaxMoves moves for a gang in a day.
func (s *serving) allowance(g snapshot.WaitingGang, domain string) int {
	return s.cfg.MaxMoves - s.snap.BeneficiaryMoves[beneficiary(g, domain).String()]
}

// settle gives the gang the room of the tightest domain that fits it, and
// reports whether one does. With domains given, only those count. A domain
// that holds nodes the gang may not run on has room for it when enough of
// its free nodes suit the gang. Which of them a move would take is not
// known, so such a domain then takes no work in the pass.
func (s *serving) settle(g snapshot.WaitingGang, only []string) bool {
	allowed := s.allowed[g.Key]
	var best *site
	mixed := false
	for i := range s.sites {
		domain := &s.sites[i]
		room, partly := domain.Free, allowed != nil && !allowed[domain.Name]
		if partly {
			// Replacements in flight, steps of the pass and the gangs
			// before it may have taken the nodes that suit it.
			landed := s.l.domains[domain.Name].Free - domain.now
			room = min(room, s.l.suiting(s.snap, g, domain.Name)-landed-domain.settled)
		}
		if room < g.Nodes || (only != nil && !slices.Contains(only, domain.Name)) {
			continue
		}
		if best == nil || domain.Free < best.Free {
			best, mixed = domain, partly
		}
	}
	if best == nil {
		return false
	}
	best.Free -= g.Nodes
	best.settled += g.Nodes
	best.closed = best.closed || mixed
	return true
}

// finish asks for the step that frees one of the domains started for the
// gang, the first by name that has one.
func (s *serving) finish(g snapshot.WaitingGang, started []string) ([]request, string) {
	why := gangNoPlan
	for _, domain := range started {
		step, served, reason := s.free([]snapshot.WaitingGang{g}, donor{finish: domain})
		if served[g.Key] {
			return step, ""
		}
		if reason == gangNoQuota {
			why = reason
		}
	}
	return nil, why
}

// free asks for the steps that free a domain for each of the gangs, which
// are of one size: at most one step each. It returns
// the moves, the gangs they serve, and what kept it from serving the others.
// A step goes to the oldest gang that may still take its moves out of the
// step's domain. When none may, the domain is left out and the plan is made
// again.
func (s *serving) free(gangs []snapshot.WaitingGang, d donor) (out []request, served map[string]bool, why string) {
	waiting := slices.Clone(gangs)
	served, barred := map[string]bool{}, map[string]bool{}
	for range attempts {
		moves := s.planSteps(gangs[0].Nodes, len(waiting), d, barred)
		retry := false
		for len(moves) > 0 {
			step := moves[:stepLen(moves)]
			moves = moves[len(step):]
			next := slices.IndexFunc(waiting, func(g snapshot.WaitingGang) bool {
				return s.allowance(g, step[0].From) >= len(step)
			})
			if next < 0 {
				barred[step[0].From], retry = true, true
				continue
			}
			out = append(out, s.commit(waiting[next], step)...)
			served[waiting[next].Key] = true
			waiting = slices.Delete(waiting, next, next+1)
		}
		if !retry || len(waiting) == 0 {
			break
		}
	}
	why = gangNoPlan
	if len(waiting) > 0 && s.lacksQuota(gangs[0].Nodes, d, barred) {
		why = gangNoQuota
	}
	return out, served, why
}

// planSteps returns the steps that free a domain for as many gangs of the size
// as count says, out of the domains d gives that are not barred. A closed domain
// takes no unit and a spent one gives none. A domain takes only as many units
// as it has room for now. So a node that is about to be free counts for no
// one, except in a domain being finished, which takes no unit: it is the
// only one the plan frees.
func (s *serving) planSteps(size, count int, d donor, barred map[string]bool) []plan.Move {
	sizes := s.sizes
	if !slices.Contains(sizes, size) {
		sizes = append(slices.Clone(sizes), size)
		slices.SortFunc(sizes, func(a, b int) int { return cmp.Compare(b, a) })
	}
	// The plan bounds every workload alike, so it gets what the workload
	// that moved most so far, of those that may still move, has left.
	used := 0
	domains := make([]plan.Domain, len(s.sites))
	for i := range s.sites {
		site := &s.sites[i]
		domains[i] = plan.Domain{Name: site.Name}
		switch {
		case d.gives(site) && !barred[site.Name]:
			domains[i].Free = site.room(d.finish != "")
			if !site.spent {
				domains[i].Units = site.Units
			}
			for _, unit := range domains[i].Units {
				used = max(used, s.owners[unit.Owner])
			}
		case !site.closed:
			domains[i].Free = site.room(false)
		}
	}
	moves, _ := plan.Plan(domains, sizes, plan.Limits{
		Moves: s.cfg.MaxMoves - s.moves, PerOwner: s.cfg.MaxMovesPerWorkload - used,
		Demand: map[int]int{size: count}, Spent: s.claims.held,
	})
	return moves
}

// commit records the step for the gang and returns its requests. The step's
// units are gone from their domain, which takes no work, and the gang takes
// its nodes there. The domains the units move to give no work, their room
// there is taken, and what their replacements draw on is claimed. A workload
// that reached its limit moves nothing more.
func (s *serving) commit(g snapshot.WaitingGang, step []plan.Move) []request {
	out := make([]request, len(step))
	from := s.siteNamed(step[0].From)
	from.closed = true
	from.Free -= g.Nodes
	for i, move := range step {
		move.Step = s.steps
		out[i] = request{Move: move, beneficiary: beneficiary(g, move.From)}
		s.owners[move.Owner]++
		from.Free += move.Size
		to := s.siteNamed(move.To)
		to.spent = true
		to.Free -= move.Size
		to.now -= move.Size
		for _, unit := range from.Units {
			if unit.Key == move.Unit {
				s.claims.add(unit.Draws)
			}
		}
	}
	s.moves += len(step)
	s.steps++
	movesNoMore := func(unit plan.Unit) bool {
		return s.owners[unit.Owner] >= s.cfg.MaxMovesPerWorkload ||
			slices.ContainsFunc(step, func(move plan.Move) bool { return move.Unit == unit.Key })
	}
	for i := range s.sites {
		s.sites[i].Units = slices.DeleteFunc(slices.Clone(s.sites[i].Units), movesNoMore)
		s.sites[i].short = slices.DeleteFunc(slices.Clone(s.sites[i].short), movesNoMore)
	}
	return out
}

func (s *serving) siteNamed(name string) *site {
	return &s.sites[slices.IndexFunc(s.sites, func(domain site) bool { return domain.Name == name })]
}

// lacksQuota reports whether quota alone keeps a gang of the size from a
// step: one exists once every replacement is taken to be admitted.
func (s *serving) lacksQuota(size int, d donor, barred map[string]bool) bool {
	admitted := *s
	admitted.sites = slices.Clone(s.sites)
	for i := range admitted.sites {
		units := slices.Concat(admitted.sites[i].Units, admitted.sites[i].short)
		for j := range units {
			units[j].Draws = nil
		}
		admitted.sites[i].Units = units
	}
	return len(admitted.planSteps(size, 1, d, barred)) > 0
}

// stepLen is the number of leading moves that share the first move's step.
func stepLen(moves []plan.Move) int {
	n := 1
	for n < len(moves) && moves[n].Step == moves[0].Step {
		n++
	}
	return n
}

// claims is the GPU quota that replacements need and Kueue does not hold for
// them yet.
type claims struct {
	// held is what is claimed of each quota, by the name a plan.Draw gives
	// it.
	held map[string]int64
	// unsized is set when a move in flight shows no pod to read its claim
	// from. While it is, no replacement that needs quota is asked for.
	unsized bool
}

func (c *claims) add(draws []plan.Draw) {
	for _, draw := range draws {
		c.held[draw.Quota] += draw.Cost
	}
}

// admits reports whether Kueue could admit a replacement of the unit beside
// what is claimed.
func (c *claims) admits(unit plan.Unit) bool {
	total := map[string]int64{}
	for _, draw := range unit.Draws {
		total[draw.Quota] += draw.Cost
	}
	for _, draw := range unit.Draws {
		if c.unsized || c.held[draw.Quota]+total[draw.Quota] > draw.Ceiling {
			return false
		}
	}
	return true
}

// quotaName names the quota that the Instances of a ClusterQueue compete for
// with a GPU resource: its cohort tree's, or its own when it is in none. What
// every queue of a cohort tree could admit counts what the tree could lend
// it, so claims add up per tree.
func quotaName(snap *snapshot.ClusterSnapshot, queue string, resource corev1.ResourceName) string {
	if cohort := snap.Kueue.ClusterQueues[queue].Cohort; cohort != "" {
		return "cohort/" + cohort + " " + string(resource)
	}
	return "queue/" + queue + " " + string(resource)
}

// draws returns what a replacement of the Instance draws on, and how many of
// the Instance's pods it read. A replacement runs beside its original until
// it serves, so it needs quota of its own; pods that hold no GPU or name no
// queue need none. ok is false for a pod whose queue is not active: it
// admits nothing.
func draws(snap *snapshot.ClusterSnapshot, inst *snapshot.Instance) (out []plan.Draw, pods int, ok bool) {
	type key struct {
		queue    string
		resource corev1.ResourceName
	}
	costs := map[key]int64{}
	pods = len(inst.Pods)
	for _, pod := range inst.Pods {
		if pod.GPUs == 0 || pod.KueueQueue == "" {
			continue
		}
		queue, active, _ := snap.Kueue.ClusterQueue(pod.Namespace, pod.KueueQueue)
		if !active {
			return nil, pods, false
		}
		if node := snap.Nodes[pod.Node]; node != nil {
			costs[key{queue, corev1.ResourceName(node.GPUResource)}] += pod.GPUs
			continue
		}
		// Which GPU resource the pod asks for is not known: it may be any
		// that its queue has.
		for resource := range snap.Kueue.ClusterQueues[queue].GPUs {
			costs[key{queue, resource}] += pod.GPUs
		}
	}
	for k, cost := range costs {
		out = append(out, plan.Draw{Quota: quotaName(snap, k.queue, k.resource), Cost: cost, Ceiling: snap.Kueue.GPUHeadroom(k.queue, k.resource)})
	}
	slices.SortFunc(out, func(a, b plan.Draw) int {
		return cmp.Or(strings.Compare(a.Quota, b.Quota), cmp.Compare(a.Ceiling, b.Ceiling), cmp.Compare(a.Cost, b.Cost))
	})
	return out, pods, true
}

// pending returns the quota that replacements of moves in flight need and
// Kueue does not hold yet: those of moves whose replacement does not exist
// or is not admitted. A replacement needs what its Instance's pods hold or
// what its own pods ask for. Pods of either may be gone: read from fewer
// pods than the Instance asks for, the claim is scaled up to all of them,
// and read from none, it is unsized.
func pending(snap *snapshot.ClusterSnapshot) *claims {
	claimed := &claims{held: map[string]int64{}}
	for comp, m := range inFlight(snap) {
		source, surge := ends(comp, m)
		if surge != nil && surge.Admitted {
			continue
		}
		var needs []plan.Draw
		read, want := 0, 0
		for _, inst := range []*snapshot.Instance{source, surge} {
			if inst == nil {
				continue
			}
			want = max(want, int(inst.DesiredPods))
			if own, pods, _ := draws(snap, inst); pods > read {
				needs, read = own, pods
			}
		}
		if read == 0 {
			claimed.unsized = true
			continue
		}
		for _, draw := range needs {
			if read < want {
				draw.Cost = (draw.Cost*int64(want) + int64(read) - 1) / int64(read)
			}
			claimed.held[draw.Quota] += draw.Cost
		}
	}
	return claimed
}

// usableBy returns the domains whose every usable node the gang's pods may
// run on, by their node selectors, required node affinity and tolerations,
// or nil when that is every domain. The gang needs every pod on a node of
// its own, so one node that a pod may not run on rules its domain out.
func (l *layout) usableBy(snap *snapshot.ClusterSnapshot, g snapshot.WaitingGang) map[string]bool {
	rules := gangRules(g)
	usable := map[string]bool{}
	for domain := range l.domains {
		if !slices.ContainsFunc(l.nodes[domain], func(name string) bool { return !suits(rules, g, name, snap.Nodes[name]) }) {
			usable[domain] = true
		}
	}
	if len(usable) == len(l.domains) {
		return nil
	}
	return usable
}

// suiting counts the domain's free nodes that every pod of the gang may run
// on.
func (l *layout) suiting(snap *snapshot.ClusterSnapshot, g snapshot.WaitingGang, domain string) int {
	rules, n := gangRules(g), 0
	for _, name := range l.free[domain] {
		if suits(rules, g, name, snap.Nodes[name]) {
			n++
		}
	}
	return n
}

// gangRules are the rules that the node selectors and required node
// affinities of the gang's pods put on their nodes.
func gangRules(g snapshot.WaitingGang) []nodeaffinity.RequiredNodeAffinity {
	rules := make([]nodeaffinity.RequiredNodeAffinity, len(g.Scheduling))
	for i, pod := range g.Scheduling {
		rules[i] = nodeRule(pod.NodeSelector, pod.RequiredNodeAffinity)
	}
	return rules
}

// suits reports whether every pod of the gang may run on the node: every
// rule admits it, and every pod tolerates its hard taints.
func suits(rules []nodeaffinity.RequiredNodeAffinity, g snapshot.WaitingGang, name string, node *snapshot.Node) bool {
	return admits(rules, name, node) && !slices.ContainsFunc(g.Scheduling, func(pod snapshot.PodScheduling) bool {
		return slices.ContainsFunc(node.HardTaints, func(taint corev1.Taint) bool {
			return !snapshot.Tolerates(pod.Tolerations, taint)
		})
	})
}

// nodeRule is the rule a pod's node selector and required node affinity put
// on its node.
func nodeRule(selector map[string]string, affinity *corev1.NodeSelector) nodeaffinity.RequiredNodeAffinity {
	spec := corev1.PodSpec{NodeSelector: selector}
	if affinity != nil {
		spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: affinity}}
	}
	return nodeaffinity.GetRequiredNodeAffinity(&corev1.Pod{Spec: spec})
}

// admits reports whether every rule lets a pod run on the node.
func admits(rules []nodeaffinity.RequiredNodeAffinity, name string, node *snapshot.Node) bool {
	object := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: node.Labels}}
	return !slices.ContainsFunc(rules, func(rule nodeaffinity.RequiredNodeAffinity) bool {
		match, err := rule.Match(object)
		return err != nil || !match
	})
}

// sites returns the pool's domains as a pass sees them while moves are in
// flight. A node that such a move is about to leave counts as room for a
// gang, and a node that the replacement of such a move must still take is
// room for no one. A domain is closed when an Instance with a move in flight
// runs in it or it is held off as a target. An Instance whose replacement
// Kueue could not admit, alone and beside what is claimed, is no unit.
func (l *layout) sites(snap *snapshot.ClusterSnapshot, key string, claimed *claims) []site {
	sites := make([]site, 0, len(l.domains))
	for _, name := range slices.Sorted(maps.Keys(l.domains)) {
		domain := l.domains[name]
		until, heldOff := snap.TargetHoldoffs[snapshot.TargetHoldoffKey(key, name)]
		s := site{
			Domain: plan.Domain{Name: name, Free: max(0, domain.Free+l.leaving[name]-l.landing[name])},
			now:    max(0, domain.Free-l.landing[name]),
			closed: l.sources[name] || (heldOff && snap.Timestamp.Before(until)),
			spent:  l.landing[name] > 0,
		}
		for _, unit := range domain.Units {
			needs, _, ok := draws(snap, l.instances[unit.Key].inst)
			unit.Draws = needs
			if !ok || !claimed.admits(unit) {
				s.short = append(s.short, unit)
				continue
			}
			s.Units = append(s.Units, unit)
		}
		sites = append(sites, s)
	}
	return sites
}

// reported returns the domains as the reported plan reads them: a closed
// domain has no room and no unit.
func reported(sites []site) []plan.Domain {
	out := make([]plan.Domain, len(sites))
	for i, s := range sites {
		out[i] = plan.Domain{Name: s.Name}
		if !s.closed {
			out[i].Free, out[i].Units = s.Free, s.Units
		}
	}
	return out
}
