package domaindefrag

import (
	"fmt"
	"maps"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag/plan"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

const (
	domainLabel = "topology.example.com/domain"
	testPool    = "h100"
	nodeGPUs    = 4
)

// cluster builds a synthetic pool of 4-GPU nodes. Domain D has nodes D-0,
// D-1 and so on.
type cluster struct {
	b     *testutil.SnapshotBuilder
	gangs []snapshot.WaitingGang
	moves map[string]int
	// queues is set when the snapshot read the GPU queues.
	queues bool
}

func newCluster() *cluster {
	return &cluster{b: testutil.NewSnapshot().WithOMENative(true)}
}

// blocked is two domains of 4 nodes: moving prod/small from a to b makes room
// in a for a gang of 4 while prod/big leaves b two free nodes.
func blocked() *cluster {
	return newCluster().domain("a", 4).domain("b", 4).
		instance("prod/small", "a-0").
		instance("prod/big", "b-0", "b-1")
}

// domain adds the domain's nodes.
func (c *cluster) domain(name string, nodes int, opts ...testutil.NodeOption) *cluster {
	for i := 0; i < nodes; i++ {
		c.node(fmt.Sprintf("%s-%d", name, i), name, opts...)
	}
	return c
}

// node adds one node to the domain. An empty domain leaves it unlabelled.
func (c *cluster) node(name, domain string, opts ...testutil.NodeOption) *cluster {
	if domain != "" {
		opts = append(opts, testutil.NodeLabels(map[string]string{domainLabel: domain}))
	}
	c.b.WithNode(name, testPool, nodeGPUs, opts...)
	return c
}

// terminating marks every accelerator pod on the node as terminating.
func (c *cluster) terminating(node string) *cluster {
	c.b.ConfigureNode(node, func(n *snapshot.Node) {
		for i := range n.OMEPods {
			n.OMEPods[i].Terminating = true
		}
		for i := range n.OtherOccupants {
			n.OtherOccupants[i].Terminating = true
		}
	})
	return c
}

// instance adds an OMENative Instance of the workload with one pod on each
// node. Each pod takes its whole node.
func (c *cluster) instance(workload string, nodes ...string) *cluster {
	c.b.WithMultiPodInstance(workload, v1beta1.EngineComponent, constants.OMENative, nodeGPUs, nodes...)
	return c
}

// occupant adds a pod outside OME that takes the whole node at priority 0.
func (c *cluster) occupant(node string) *cluster {
	return c.occupantAt(node, 0)
}

// occupantAt adds a pod outside OME that takes the whole node at the priority.
func (c *cluster) occupantAt(node string, priority int32) *cluster {
	c.b.WithOtherOccupant(node, nodeGPUs)
	c.b.ConfigureNode(node, func(n *snapshot.Node) {
		n.OtherOccupants[len(n.OtherOccupants)-1].Priority = priority
	})
	return c
}

// podWithoutGPUs adds one more ready pod without GPUs to the workload's first
// Instance.
func (c *cluster) podWithoutGPUs(workload, node string) *cluster {
	c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
		inst := w.Components[v1beta1.EngineComponent].Instances[0]
		pod := inst.Pods[0]
		pod.Name, pod.Node, pod.GPUs = fmt.Sprintf("%s-extra-%d", w.NamespacedName.Name, len(inst.Pods)), node, 0
		inst.Pods = append(inst.Pods, pod)
		inst.NodesSet[node]++
		inst.DesiredPods++
		inst.StatusPods++
		inst.ObservedPods++
		inst.ReadyPods++
		inst.ServingPods++
		inst.AvailablePods++
	})
	return c
}

// queued gives every pod of the workload's first Instance the LocalQueue.
func (c *cluster) queued(workload, queue string) *cluster {
	c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
		pods := w.Components["engine"].Instances[0].Pods
		for i := range pods {
			pods[i].KueueQueue = queue
		}
	})
	return c
}

// immovable marks the workloads as not eligible to move.
func (c *cluster) immovable(workloads ...string) *cluster {
	for _, workload := range workloads {
		c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) { w.Movable = false })
	}
	return c
}

// migrating marks the workload's first Instance as leaving through a
// migration requested ten seconds ago.
func (c *cluster) migrating(workload string, opts ...func(*snapshot.InFlight)) *cluster {
	c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
		m := snapshot.InFlight{
			UUID: "in-flight", Component: v1beta1.EngineComponent, RequestedAt: testutil.ReferenceTime.Add(-10 * time.Second),
		}
		for _, opt := range opts {
			opt(&m)
		}
		w.ActiveMigrations = []snapshot.InFlight{m}
	})
	return c
}

// migratingTo is migrating with the replacement confined to the domain.
func (c *cluster) migratingTo(workload, domain string, opts ...func(*snapshot.InFlight)) *cluster {
	target := func(m *snapshot.InFlight) {
		m.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{domain}}
	}
	return c.migrating(workload, append([]func(*snapshot.InFlight){target}, opts...)...)
}

// waiting adds a gang of prod/name that found no room a minute ago.
func (c *cluster) waiting(name string, nodes int, opts ...func(*snapshot.WaitingGang)) *cluster {
	gang := snapshot.WaitingGang{
		Key: gangKey(name), Workload: prod(name), Component: v1beta1.EngineComponent,
		GPUPool: testPool, Nodes: nodes, Since: testutil.ReferenceTime.Add(-time.Minute),
	}
	for _, opt := range opts {
		opt(&gang)
	}
	c.gangs = append(c.gangs, gang)
	return c
}

// started records that a domain was started for the waiting gang of
// prod/name.
func (c *cluster) started(name, domain string) *cluster {
	return c.moved(name, domain, 1)
}

// moved records how many moves out of the domain were asked for the waiting
// gang of prod/name today.
func (c *cluster) moved(name, domain string, moves int) *cluster {
	if c.moves == nil {
		c.moves = map[string]int{}
	}
	c.moves[gangKey(name)+"@"+domain] += moves
	return c
}

// requestable enables the v2 migration API and marks GPU queues as read so
// the policy may request moves.
func (c *cluster) requestable() *cluster {
	c.b.WithOMENativeExecutor(snapshot.OMENativeExecutorState{Available: true, WireVersion: "v2"})
	c.queues = true
	return c
}

func (c *cluster) build() *snapshot.ClusterSnapshot {
	snap := c.b.Build()
	snap.WaitingGangs = c.gangs
	snap.GPUQueuesRead = c.queues
	if len(c.moves) > 0 {
		snap.BeneficiaryMoves = maps.Clone(c.moves)
	}
	return snap
}

// nodeLabel sets one label on a node.
func nodeLabel(key, value string) testutil.NodeOption {
	return testutil.NodeLabels(map[string]string{key: value})
}

// zone labels a node with its zone.
func zone(name string) testutil.NodeOption {
	return nodeLabel("zone", name)
}

// waited sets how long the gang has found no room.
func waited(d time.Duration) func(*snapshot.WaitingGang) {
	return func(g *snapshot.WaitingGang) { g.Since = testutil.ReferenceTime.Add(-d) }
}

// inZone lets every pod of the gang run only on nodes of the zone.
func inZone(name string) func(*snapshot.WaitingGang) {
	return scheduling(snapshot.PodScheduling{NodeSelector: map[string]string{"zone": name}})
}

// scheduling sets the pod placement rules of the waiting gang.
func scheduling(rules ...snapshot.PodScheduling) func(*snapshot.WaitingGang) {
	return func(g *snapshot.WaitingGang) { g.Scheduling = rules }
}

// requestedAgo sets how long ago the migration was requested.
func requestedAgo(d time.Duration) func(*snapshot.InFlight) {
	return func(m *snapshot.InFlight) { m.RequestedAt = testutil.ReferenceTime.Add(-d) }
}

// replacement sets the Instance index of the migration's replacement.
func replacement(index int32) func(*snapshot.InFlight) {
	return func(m *snapshot.InFlight) { m.SurgeInstance = &index }
}

// prod names a workload or queue in namespace prod.
func prod(name string) types.NamespacedName {
	return types.NamespacedName{Namespace: "prod", Name: name}
}

// gangKey is the key of the waiting gang of prod/name.
func gangKey(name string) string { return "prod/" + name + "/engine/0" }

// requestConfig is testConfig with Alfred told to request moves, for gangs
// of the sizes when any are given.
func requestConfig(sizes ...int) *config.Config {
	cfg := testConfig(sizes...)
	cfg.Mode = config.ModeExecute
	on := true
	cfg.Policies.DomainDefragmentation.Execute = &on
	return cfg
}

// testConfig enables the policy for gangs of 4 and 2 nodes, or the sizes when
// any are given.
func testConfig(sizes ...int) *config.Config {
	cfg := config.Default()
	d := &cfg.Policies.DomainDefragmentation
	on := true
	d.Enabled = &on
	d.TopologyKey = domainLabel
	d.GangSizes = []int{2, 4}
	if len(sizes) > 0 {
		d.GangSizes = sizes
	}
	return cfg
}

// ask returns the moves Alfred asks for in one pass over the snapshot.
func ask(snap *snapshot.ClusterSnapshot, cfg *config.Config) []string {
	return asked((&Policy{}).Evaluate(snap, cfg))
}

// states returns what one pass does for each waiting gang of the test pool.
func states(snap *snapshot.ClusterSnapshot, cfg *config.Config) map[string]string {
	return build(snap, cfg)[testPool].gangs
}

// poolLayout returns the test pool's layout for snap.
func poolLayout(snap *snapshot.ClusterSnapshot, cfg *config.Config) *layout {
	return buildLayouts(snap, cfg)[testPool]
}

// units returns the pool's units by key.
func units(l *layout) map[string]plan.Unit {
	out := map[string]plan.Unit{}
	for _, domain := range l.domains {
		for _, unit := range domain.Units {
			out[unit.Key] = unit
		}
	}
	return out
}

// unitKeys lists, per domain, the keys of the pool's units.
func unitKeys(l *layout) map[string][]string {
	keys := map[string][]string{}
	for name, domain := range l.domains {
		for _, unit := range domain.Units {
			keys[name] = append(keys[name], unit.Key)
		}
	}
	return keys
}
