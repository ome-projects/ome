package domaindefrag

import (
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/config"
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
	keys  []string
	// queues is set when the snapshot read the GPU queues.
	queues bool
}

func newCluster() *cluster {
	return &cluster{b: testutil.NewSnapshot().WithOMENative(true)}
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

// instance adds an OMENative Instance of the workload with one pod on each
// node. Each pod takes its whole node.
func (c *cluster) instance(workload string, nodes ...string) *cluster {
	c.b.WithMultiPodInstance(workload, v1beta1.EngineComponent, constants.OMENative, nodeGPUs, nodes...)
	return c
}

// occupant adds a pod outside OME that takes the whole node.
func (c *cluster) occupant(node string, priority int32) *cluster {
	c.b.WithOtherOccupant(node, nodeGPUs)
	c.b.ConfigureNode(node, func(n *snapshot.Node) {
		n.OtherOccupants[len(n.OtherOccupants)-1].Priority = priority
	})
	return c
}

// pod adds one more ready pod to the workload's first Instance.
func (c *cluster) pod(workload, node string, gpus int64) *cluster {
	c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
		inst := w.Components[v1beta1.EngineComponent].Instances[0]
		pod := inst.Pods[0]
		pod.Name, pod.Node, pod.GPUs = fmt.Sprintf("%s-extra-%d", w.NamespacedName.Name, len(inst.Pods)), node, gpus
		inst.Pods = append(inst.Pods, pod)
		inst.NodesSet[node]++
		inst.TotalGPUs += gpus
		inst.DesiredPods++
		inst.StatusPods++
		inst.ObservedPods++
		inst.ReadyPods++
		inst.ServingPods++
		inst.AvailablePods++
	})
	return c
}

func (c *cluster) build() *snapshot.ClusterSnapshot {
	snap := c.b.Build()
	snap.WaitingGangs = c.gangs
	snap.GPUQueuesRead = c.queues
	for _, key := range c.keys {
		if snap.BeneficiaryMoves == nil {
			snap.BeneficiaryMoves = map[string]int{}
		}
		snap.BeneficiaryMoves[key]++
	}
	return snap
}

// waiting adds a gang of prod/name that found no room a minute ago.
func (c *cluster) waiting(name string, nodes int) *cluster {
	workload := types.NamespacedName{Namespace: "prod", Name: name}
	c.gangs = append(c.gangs, snapshot.WaitingGang{
		Key: workload.String() + "/engine/0", Workload: workload, Component: v1beta1.EngineComponent,
		GPUPool: testPool, Nodes: nodes, Since: testutil.ReferenceTime.Add(-time.Minute),
	})
	return c
}

// migrating marks the workload's first Instance as leaving through a
// migration requested ten seconds ago.
func (c *cluster) migrating(workload string) *cluster {
	c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
		w.ActiveMigrations = []snapshot.InFlight{{
			UUID: "in-flight", Component: v1beta1.EngineComponent, RequestedAt: testutil.ReferenceTime.Add(-10 * time.Second),
		}}
	})
	return c
}

// started records that a domain was started for the waiting gang of
// prod/name.
func (c *cluster) started(name, domain string) *cluster {
	c.keys = append(c.keys, "prod/"+name+"/engine/0@"+domain)
	return c
}

// migratingTo is migrating with the replacement confined to the domain. With
// surge set, the replacement is the workload's Instance of that index.
func (c *cluster) migratingTo(workload, domain string, surge ...int32) *cluster {
	c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
		m := snapshot.InFlight{UUID: "in-flight", Component: v1beta1.EngineComponent, RequestedAt: testutil.ReferenceTime.Add(-10 * time.Second),
			RequiredTarget: &snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{domain}}}
		if len(surge) == 1 {
			m.SurgeInstance = &surge[0]
		}
		w.ActiveMigrations = []snapshot.InFlight{m}
	})
	return c
}

// v2 sets the migration API that takes a required target, on a snapshot that
// read the GPU queues.
func (c *cluster) v2() *cluster {
	c.b.WithOMENativeExecutor(snapshot.OMENativeExecutorState{Available: true, WireVersion: "v2"})
	c.queues = true
	return c
}

// requestConfig is testConfig with Alfred told to request moves.
func requestConfig() *config.Config {
	cfg := testConfig()
	cfg.Mode = config.ModeExecute
	on := true
	cfg.Policies.DomainDefragmentation.Execute = &on
	return cfg
}

// testConfig enables the policy for gangs of 4 and 2 nodes.
func testConfig() *config.Config {
	cfg := config.Default()
	d := &cfg.Policies.DomainDefragmentation
	on := true
	d.Enabled = &on
	d.TopologyKey = domainLabel
	d.GangSizes = []int{2, 4}
	return cfg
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
