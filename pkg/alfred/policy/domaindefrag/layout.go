package domaindefrag

import (
	"fmt"
	"iter"
	"maps"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag/plan"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// instance is an Instance the plan may move, with the first sorted node its
// GPU pods run on.
type instance struct {
	workload  *snapshot.Workload
	component *snapshot.Component
	inst      *snapshot.Instance
	fromNode  string
}

// layout is one hardware pool as the planner reads it.
type layout struct {
	domains map[string]*plan.Domain
	// free lists each domain's free nodes: those that hold no accelerator
	// pod first, then those that hold reclaimable pods, each group by name.
	free map[string][]string
	// instances maps each unit's key to the Instance it stands for.
	instances map[string]instance
	// reach caches the class and allowed domains of reachableDomains.
	reach map[restriction]reachability
	// nextClass numbers restricted classes from 1.
	nextClass int
	// taints are the distinct hard taints of the free nodes.
	taints []corev1.Taint
	// leaving counts, per domain, the nodes that are about to be free: an
	// Instance with a move in flight that makes progress is leaving them,
	// or every accelerator pod on them is terminating.
	leaving map[string]int
	// sources lists the domains an Instance with a move in flight runs in.
	sources map[string]bool
	// landing counts, per domain, the nodes that replacements of moves in
	// flight must still take there.
	landing map[string]int
	// nodes lists each domain's usable nodes, by name.
	nodes map[string][]string
	// narrow caches, per node selector or affinity, whether a node of the
	// pool does not match it.
	narrow map[string]bool
}

// reachability caches the planner class and allowed domains for one
// restriction. Unrestricted instances cache an empty class and nil only.
type reachability struct {
	class string
	only  map[string]bool
}

// restriction is what limits the nodes a workload's Instances may run on.
type restriction struct {
	model snapshot.ModelKey
	// noSpot is set for a workload that avoids preemptible nodes.
	noSpot bool
	// untolerated names the taints of free nodes that a pod of the Instance
	// does not tolerate.
	untolerated string
	// selectors names the node selectors and required node affinities of
	// the Instance's pods that some node of the pool does not match.
	selectors string
}

// buildLayouts reads each hardware pool's domains from the snapshot: their
// free nodes, and the Instances that could move out of them. A node with no
// topology label is in no domain.
func buildLayouts(snap *snapshot.ClusterSnapshot, cfg *config.Config) map[string]*layout {
	// The plan is reported whether or not Alfred is set up to request
	// moves.
	planned := *snap
	planned.OMENativeExecutor.Available = true
	snap = &planned

	key := cfg.Policies.DomainDefragmentation.TopologyKey
	pools := poolFacts(snap, key)
	layouts, departing := nodeLayouts(snap, cfg, key, pools)
	for comp, m := range inFlight(snap) {
		moving(layouts, snap, key, comp, m)
	}
	addUnits(layouts, snap, cfg, pools, departing)
	return layouts
}

// nodeLayouts reads the nodes: each pool's domains, their usable and free
// nodes, and the taints of the free ones. It also returns the nodes that
// are about to be free because every accelerator pod on them is terminating.
func nodeLayouts(snap *snapshot.ClusterSnapshot, cfg *config.Config, key string, pools map[string]poolInfo) (map[string]*layout, map[string]bool) {
	below := cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority
	layouts := map[string]*layout{}
	// reclaimable holds the free nodes that hold pods below the reclaim
	// priority: they are named after the empty ones.
	reclaimable := map[*layout]map[string][]string{}
	departing := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(snap.Nodes)) {
		node := snap.Nodes[name]
		if node == nil || node.TotalGPUs == 0 || node.Labels[key] == "" {
			continue
		}
		l := layouts[node.GPUPool]
		if l == nil {
			l = &layout{
				domains: map[string]*plan.Domain{}, free: map[string][]string{},
				instances: map[string]instance{}, reach: map[restriction]reachability{},
				leaving: map[string]int{}, sources: map[string]bool{}, landing: map[string]int{},
				nodes: map[string][]string{}, narrow: map[string]bool{},
			}
			layouts[node.GPUPool] = l
			reclaimable[l] = map[string][]string{}
		}
		domain := l.domains[node.Labels[key]]
		if domain == nil {
			domain = &plan.Domain{Name: node.Labels[key]}
			l.domains[domain.Name] = domain
		}
		if !usable(node, cfg, pools[node.GPUPool]) {
			continue
		}
		l.nodes[domain.Name] = append(l.nodes[domain.Name], name)
		if freeForGang(node, below) {
			if len(node.OtherOccupants) == 0 {
				l.free[domain.Name] = append(l.free[domain.Name], name)
			} else {
				reclaimable[l][domain.Name] = append(reclaimable[l][domain.Name], name)
			}
		} else if emptying(node) {
			l.leaving[domain.Name]++
			departing[name] = true
		}
	}
	for l, domains := range reclaimable {
		for name, nodes := range domains {
			l.free[name] = append(l.free[name], nodes...)
		}
		for name, domain := range l.domains {
			domain.Free = len(l.free[name])
		}
		l.taints = freeNodeTaints(snap, l.free)
	}
	return layouts, departing
}

// freeNodeTaints returns the distinct hard taints carried by free nodes, in
// canonical string order.
func freeNodeTaints(snap *snapshot.ClusterSnapshot, free map[string][]string) []corev1.Taint {
	seen := map[corev1.Taint]bool{}
	for _, nodes := range free {
		for _, name := range nodes {
			for _, taint := range snap.Nodes[name].HardTaints {
				seen[taint] = true
			}
		}
	}
	return slices.SortedFunc(maps.Keys(seen), func(a, b corev1.Taint) int {
		return strings.Compare(a.ToString(), b.ToString())
	})
}

// addUnits reads the Instances: the nodes that a move in flight is about to
// free, each counted once beside departing, and the units of each domain.
func addUnits(layouts map[string]*layout, snap *snapshot.ClusterSnapshot, cfg *config.Config, pools map[string]poolInfo, departing map[string]bool) {
	for _, w := range snap.Workloads {
		for _, comp := range w.Components {
			for _, inst := range comp.Instances {
				pool, name, nodes, ok := home(snap, cfg, pools, w, comp, inst)
				l := layouts[pool]
				// A node with no topology label is in no domain.
				if !ok || l == nil || l.domains[name] == nil {
					continue
				}
				if m := migration(w, comp, inst); m != nil && makesRoom(m, cfg, snap.Timestamp) {
					l.markDeparting(name, nodes, departing)
				}
				if movable(snap, cfg, w, comp, inst) {
					src := instance{workload: w, component: comp, inst: inst, fromNode: nodes[0]}
					l.addUnit(snap, l.domains[name], src, len(nodes))
				}
			}
		}
	}
}

func (l *layout) markDeparting(domain string, nodes []string, seen map[string]bool) {
	for _, name := range nodes {
		if !seen[name] {
			seen[name] = true
			l.leaving[domain]++
		}
	}
}

func (l *layout) addUnit(snap *snapshot.ClusterSnapshot, domain *plan.Domain, src instance, size int) {
	reach := l.reachableDomains(snap, src.workload, src.component, src.inst)
	unit := plan.Unit{
		Key:   fmt.Sprintf("%s/%s/%d", src.workload.NamespacedName, src.component.Type, src.inst.Index),
		Owner: src.workload.NamespacedName.String(),
		Size:  size,
		Only:  reach.only,
		Class: reach.class,
	}
	domain.Units = append(domain.Units, unit)
	l.instances[unit.Key] = src
}

// emptying reports whether every accelerator pod on the node is terminating.
func emptying(node *snapshot.Node) bool {
	running := func(pod snapshot.PodInfo) bool { return !pod.Terminating }
	return !slices.ContainsFunc(node.OMEPods, running) && !slices.ContainsFunc(node.OtherOccupants, running)
}

// migration returns the migration in flight that moves the Instance away, or
// nil.
func migration(w *snapshot.Workload, comp *snapshot.Component, inst *snapshot.Instance) *snapshot.InFlight {
	i := slices.IndexFunc(w.ActiveMigrations, func(m snapshot.InFlight) bool {
		return m.Component == comp.Type && m.Instance == inst.Index
	})
	if i < 0 {
		return nil
	}
	return &w.ActiveMigrations[i]
}

// inFlight yields the moves in flight with their components: the migrations
// the snapshot shows, and the requests that the engine holds and the snapshot
// does not show yet. Such a request comes with its component, or with an
// empty one when the snapshot does not hold it.
func inFlight(snap *snapshot.ClusterSnapshot) iter.Seq2[*snapshot.Component, *snapshot.InFlight] {
	return func(yield func(*snapshot.Component, *snapshot.InFlight) bool) {
		shown := map[string]bool{}
		for _, w := range snap.Workloads {
			for i := range w.ActiveMigrations {
				m := &w.ActiveMigrations[i]
				shown[m.UUID] = true
				if comp := w.Components[m.Component]; comp != nil && !yield(comp, m) {
					return
				}
			}
		}
		for uuid, pin := range snap.PinnedRequests {
			if shown[uuid] {
				continue
			}
			comp := &snapshot.Component{}
			if w := snap.Workloads[pin.Workload]; w != nil && w.Components[pin.Component] != nil {
				comp = w.Components[pin.Component]
			}
			if !yield(comp, &snapshot.InFlight{UUID: uuid, Component: pin.Component, Instance: pin.Instance, RequiredTarget: &pin.Target}) {
				return
			}
		}
	}
}

// ends returns the Instance a move in flight moves, and its replacement:
// each is nil when the component does not list it.
func ends(comp *snapshot.Component, m *snapshot.InFlight) (source, surge *snapshot.Instance) {
	for _, inst := range comp.Instances {
		switch {
		case inst.Index == m.Instance:
			source = inst
		case m.SurgeInstance != nil && inst.Index == *m.SurgeInstance:
			surge = inst
		}
	}
	return source, surge
}

// moving records one move in flight: the domains its Instance runs in, and
// the nodes its replacement must still take in its required target. The
// replacement is as large as the Instance, whether or not the snapshot still
// holds the Instance's pods and their nodes. A node counts as taken once the
// snapshot holds the replacement's pod on it, whatever the move's phase.
func moving(layouts map[string]*layout, snap *snapshot.ClusterSnapshot, key string, comp *snapshot.Component, m *snapshot.InFlight) {
	source, surge := ends(comp, m)
	size := snap.PinnedRequests[m.UUID].Nodes
	if source != nil {
		size = max(size, markSourceNodes(layouts, snap, key, source))
	} else if surge != nil {
		size = max(size, int(surge.DesiredPods))
	}
	if m.RequiredTarget == nil {
		return
	}
	landed := landedNodes(snap, surge, *m.RequiredTarget)
	land(layouts, snap, key, *m.RequiredTarget, max(size, 1)-landed)
}

// markSourceNodes records each domain holding a bound GPU pod of source and
// returns the node-count estimate for the moving Instance.
func markSourceNodes(layouts map[string]*layout, snap *snapshot.ClusterSnapshot, key string, source *snapshot.Instance) int {
	nodes, boundPods := map[string]bool{}, 0
	for _, pod := range source.Pods {
		if pod.GPUs == 0 || pod.Node == "" {
			continue
		}
		boundPods++
		nodes[pod.Node] = true
		node := snap.Nodes[pod.Node]
		if node == nil {
			continue
		}
		if l := layouts[node.GPUPool]; l != nil && node.Labels[key] != "" {
			l.sources[node.Labels[key]] = true
		}
	}
	size := len(nodes)
	// Pods of the Instance are gone: it had one for each it asks for.
	if boundPods < int(source.DesiredPods) {
		size = max(size, int(source.DesiredPods))
	}
	return size
}

// landedNodes counts distinct nodes inside target that already hold a GPU pod
// of surge.
func landedNodes(snap *snapshot.ClusterSnapshot, surge *snapshot.Instance, target snapshot.MigrationTarget) int {
	if surge == nil {
		return 0
	}
	landed := map[string]bool{}
	for _, pod := range surge.Pods {
		if node := snap.Nodes[pod.Node]; pod.GPUs > 0 && node != nil && slices.Contains(target.Values, node.Labels[target.TopologyKey]) {
			landed[pod.Node] = true
		}
	}
	return len(landed)
}

// land counts the nodes that a replacement must still take in its target.
// Which pool and which of several domains the scheduler picks is not known,
// so every domain that has a node the target names takes them, in every
// pool.
func land(layouts map[string]*layout, snap *snapshot.ClusterSnapshot, key string, t snapshot.MigrationTarget, nodes int) {
	if nodes <= 0 {
		return
	}
	domains := t.Values
	if t.TopologyKey != key {
		named := map[string]bool{}
		for _, node := range snap.Nodes {
			if node != nil && node.Labels[key] != "" && slices.Contains(t.Values, node.Labels[t.TopologyKey]) {
				named[node.Labels[key]] = true
			}
		}
		domains = slices.Collect(maps.Keys(named))
	}
	for _, l := range layouts {
		for _, domain := range domains {
			if l.domains[domain] != nil {
				l.landing[domain] += nodes
			}
		}
	}
}

// poolInfo is what the policy reads off one hardware pool's nodes.
type poolInfo struct {
	// tolerated lists the hard taints a gang is taken to tolerate: those
	// that at least half of the pool's healthy nodes that run an Instance
	// carry. A taint on fewer nodes marks nodes set apart for some workload.
	// It is nil in a pool where no healthy node runs an Instance.
	tolerated map[corev1.Taint]bool
	// nodeGPUs is the GPU count of a whole node.
	nodeGPUs int64
}

// poolFacts reads off each hardware pool what the policy needs to tell a
// node a gang could use from one it could not.
func poolFacts(snap *snapshot.ClusterSnapshot, key string) map[string]poolInfo {
	hosts, carriers := map[string]int{}, map[string]map[corev1.Taint]int{}
	for _, node := range snap.Nodes {
		if node == nil || node.TotalGPUs == 0 || node.Labels[key] == "" ||
			len(node.OMEPods) == 0 || node.NotReady || node.UnavailableAsTarget() {
			continue
		}
		hosts[node.GPUPool]++
		if carriers[node.GPUPool] == nil {
			carriers[node.GPUPool] = map[corev1.Taint]int{}
		}
		for _, taint := range node.HardTaints {
			carriers[node.GPUPool][taint]++
		}
	}
	pools := map[string]poolInfo{}
	for name, gpus := range snapshot.WholeNodeGPUs(snap) {
		p := poolInfo{nodeGPUs: gpus}
		if hosts[name] > 0 {
			p.tolerated = map[corev1.Taint]bool{}
			for taint, nodes := range carriers[name] {
				if 2*nodes >= hosts[name] {
					p.tolerated[taint] = true
				}
			}
		}
		pools[name] = p
	}
	return pools
}

// usable reports whether a gang could run on the node once the node is empty.
// A node is not usable when the snapshot does not hold it, when it offers
// fewer GPUs than a whole node of its pool, when it is not Ready, or when it
// has a taint a gang is not taken to tolerate. Where the pool shows no such
// taints, only the node.kubernetes.io taints rule a node out: Kubernetes sets
// those on a node in trouble.
func usable(node *snapshot.Node, cfg *config.Config, p poolInfo) bool {
	avoidSpot := cfg.SpotPolicy.AvoidAsTarget != nil && *cfg.SpotPolicy.AvoidAsTarget
	return !node.UnavailableAsTarget() && !node.NotReady && node.TotalGPUs > 0 && node.TotalGPUs >= p.nodeGPUs &&
		!(avoidSpot && node.Preemptible) &&
		!slices.ContainsFunc(node.HardTaints, func(taint corev1.Taint) bool {
			return strings.HasPrefix(taint.Key, "node.kubernetes.io/") || (p.tolerated != nil && !p.tolerated[taint])
		})
}

// freeForGang reports whether a usable node can be taken now: it holds no OME
// pod and only other occupants below the reclaim priority.
func freeForGang(node *snapshot.Node, below *int32) bool {
	if len(node.OMEPods) > 0 {
		return false
	}
	return !slices.ContainsFunc(node.OtherOccupants, func(pod snapshot.PodInfo) bool {
		return below == nil || pod.Priority >= *below
	})
}

// movable reports whether Alfred could move the Instance now. Only an
// OMENative Instance passes the eligibility check. A workload that moved
// within its cooldown, or whose last move failed, waits.
func movable(snap *snapshot.ClusterSnapshot, cfg *config.Config, w *snapshot.Workload,
	comp *snapshot.Component, inst *snapshot.Instance) bool {

	var uid types.UID
	if w.ISVC != nil {
		uid = w.ISVC.UID
	}
	return cfg.OMENativeMigrationEnabled != nil && *cfg.OMENativeMigrationEnabled &&
		!policy.InCooldown(w, cfg, snap.Timestamp) && !snap.MoveHeldOff(w.NamespacedName, uid, snap.Timestamp) &&
		policy.ModelAdvisoryReason(snap, w) == "" &&
		policy.OMENativeEligibility(snap, w, comp, inst) == ""
}

// home returns the pool and the domain that hold every GPU pod of the
// Instance, and the nodes those pods run on. ok is false when moving the
// Instance would free no whole node of one domain for a gang: the Instance
// spans pools or domains, shares a node, or runs on a node that is not
// usable. It is false when a GPU pod of the Instance asks for more GPUs than
// a whole node of the pool has: a free node may be too small for it. It is
// also false when a GPU pod of the Instance ranks below the
// reclaim priority, or never preempts while pods below that priority count
// as free, because its replacement could not take every free node.
func home(snap *snapshot.ClusterSnapshot, cfg *config.Config, pools map[string]poolInfo, w *snapshot.Workload,
	comp *snapshot.Component, inst *snapshot.Instance) (pool, domain string, nodes []string, ok bool) {

	key := cfg.Policies.DomainDefragmentation.TopologyKey
	below := cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority
	for i := range inst.Pods {
		pod := &inst.Pods[i]
		if pod.GPUs == 0 {
			continue
		}
		node := snap.Nodes[pod.Node]
		if node == nil || !usable(node, cfg, pools[node.GPUPool]) || !holdsAlone(node, w, comp, inst) ||
			pod.GPUs > pools[node.GPUPool].nodeGPUs ||
			(below != nil && (pod.Priority < *below || pod.NeverPreempts)) {
			return "", "", nil, false
		}
		if len(nodes) > 0 && (node.GPUPool != pool || node.Labels[key] != domain) {
			return "", "", nil, false
		}
		pool, domain = node.GPUPool, node.Labels[key]
		if !slices.Contains(nodes, pod.Node) {
			nodes = append(nodes, pod.Node)
		}
	}
	slices.Sort(nodes)
	return pool, domain, nodes, len(nodes) > 0
}

// holdsAlone reports whether every accelerator pod on the node belongs to the
// Instance.
func holdsAlone(node *snapshot.Node, w *snapshot.Workload, comp *snapshot.Component, inst *snapshot.Instance) bool {
	return len(node.OtherOccupants) == 0 && !slices.ContainsFunc(node.OMEPods, func(pod snapshot.PodInfo) bool {
		return pod.ISVC != w.NamespacedName || pod.Component != comp.Type ||
			!pod.InstanceIndexValid || pod.InstanceIndex != inst.Index
	})
}

// reachableDomains returns the planner class and allowed domains for the
// Instance, or empty class and nil domains when it may move to any. The
// scheduler picks the nodes of a replacement. So a domain is out when one of
// its free nodes lacks the workload's model, is preemptible while the workload
// avoids such nodes, has a taint a pod of the Instance does not tolerate, or
// does not match a pod's node selector or the required node affinity of a
// runner's template. A replacement is made from the template: the affinity of
// a pod may also carry the rules of the move that placed it.
func (l *layout) reachableDomains(snap *snapshot.ClusterSnapshot, w *snapshot.Workload, comp *snapshot.Component, inst *snapshot.Instance) reachability {
	limit, untolerated, rules := l.buildRestriction(snap, w, comp, inst)
	if got, ok := l.reach[limit]; ok {
		return got
	}
	only := l.domainsMatching(snap, w, limit, untolerated, rules)
	var got reachability
	if only != nil {
		l.nextClass++
		got = reachability{class: strconv.Itoa(l.nextClass), only: only}
	}
	l.reach[limit] = got
	return got
}

// buildRestriction collects the untolerated free-node taints, narrowing pod
// node selectors, and runner template required node affinities into a
// canonical cache key and its compiled rules.
func (l *layout) buildRestriction(snap *snapshot.ClusterSnapshot, w *snapshot.Workload, comp *snapshot.Component, inst *snapshot.Instance) (restriction, []string, []nodeaffinity.RequiredNodeAffinity) {
	var untolerated []string
	for _, taint := range l.taints {
		if slices.ContainsFunc(inst.Pods, func(pod snapshot.PodInfo) bool { return pod.GPUs > 0 && !pod.Tolerates(taint) }) {
			untolerated = append(untolerated, taint.ToString())
		}
	}
	var selectors []string
	var rules []nodeaffinity.RequiredNodeAffinity
	add := func(text string, rule nodeaffinity.RequiredNodeAffinity) {
		if !slices.Contains(selectors, text) && l.narrows(snap, text, rule) {
			selectors = append(selectors, text)
			rules = append(rules, rule)
		}
	}
	for _, pod := range inst.Pods {
		if pod.GPUs > 0 && len(pod.NodeSelector) > 0 {
			add(labels.Set(pod.NodeSelector).String(), nodeRule(pod.NodeSelector, nil))
		}
	}
	if comp.IR != nil {
		for _, runner := range comp.IR.Spec.Runners {
			if a := runner.Template.Spec.Affinity; a != nil && a.NodeAffinity != nil && a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
				required := a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
				add(required.String(), nodeRule(nil, required))
			}
		}
	}
	slices.Sort(selectors)
	limit := restriction{
		model: w.ModelKey, noSpot: w.SpotPolicy == "avoid",
		untolerated: strings.Join(untolerated, " "), selectors: strings.Join(selectors, ";"),
	}
	return limit, untolerated, rules
}

// domainsMatching returns the domains whose every free node satisfies the
// workload's model, spot policy, placement rules and tolerations, or nil when
// nothing constrains placement.
func (l *layout) domainsMatching(snap *snapshot.ClusterSnapshot, w *snapshot.Workload, limit restriction, untolerated []string, rules []nodeaffinity.RequiredNodeAffinity) map[string]bool {
	allowed, constrained := policy.ModelTargetNodes(snap, w)
	if !constrained && !limit.noSpot && len(untolerated) == 0 && len(rules) == 0 {
		return nil
	}
	rejects := func(name string) bool {
		node := snap.Nodes[name]
		if _, ok := allowed[name]; constrained && !ok {
			return true
		}
		if limit.noSpot && node.Preemptible {
			return true
		}
		if !admits(rules, name, node) {
			return true
		}
		for _, taint := range node.HardTaints {
			if slices.Contains(untolerated, taint.ToString()) {
				return true
			}
		}
		return false
	}
	only := map[string]bool{}
	for domain, nodes := range l.free {
		if !slices.ContainsFunc(nodes, rejects) {
			only[domain] = true
		}
	}
	return only
}

// narrows reports whether some node of the pool does not match the rule,
// which text names. A rule that every node matches limits nothing.
func (l *layout) narrows(snap *snapshot.ClusterSnapshot, text string, rule nodeaffinity.RequiredNodeAffinity) bool {
	narrow, known := l.narrow[text]
	if !known {
		rules := []nodeaffinity.RequiredNodeAffinity{rule}
		for _, nodes := range l.nodes {
			if slices.ContainsFunc(nodes, func(name string) bool { return !admits(rules, name, snap.Nodes[name]) }) {
				narrow = true
				break
			}
		}
		l.narrow[text] = narrow
	}
	return narrow
}

// take hands out the domain's next free nodes, as many as a unit of the size
// needs, so that two moves into one domain name different nodes.
func (l *layout) take(domain string, size int) []string {
	nodes := l.free[domain]
	size = min(size, len(nodes))
	l.free[domain] = nodes[size:]
	return nodes[:size]
}
