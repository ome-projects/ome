package domaindefrag

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag/plan"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

func TestFreeNodes(t *testing.T) {
	c := newCluster().
		node("empty", "a").
		node("cordoned", "a", testutil.NodeCordoned()).
		node("spot", "a", testutil.NodePreemptible()).
		node("batch", "a").occupant("batch", -50).
		node("notebook", "a").occupant("notebook", 0).
		node("serving", "a").instance("prod/svc", "serving").
		node("unlabelled", "")
	c.b.WithNode("no-gpus", testPool, 0, testutil.NodeLabels(map[string]string{domainLabel: "cpu"}))
	snap := c.build()

	for name, tc := range map[string]struct {
		below *int32
		want  []string
	}{
		"only an empty node that can take work is free":                 {nil, []string{"empty"}},
		"a node whose pods all rank below the reclaim priority is free": {new(int32), []string{"empty", "batch"}},
	} {
		cfg := testConfig()
		cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = tc.below
		l := buildLayouts(snap, cfg)[testPool]
		if got := l.free["a"]; !slices.Equal(got, tc.want) || l.domains["a"].Free != len(tc.want) {
			t.Errorf("%s: free nodes = %v, counted %d; want %v", name, got, l.domains["a"].Free, tc.want)
		}
		if _, ok := l.domains[""]; ok || len(l.domains) != 1 {
			t.Errorf("%s: domains = %v, want only a: a node with no topology label or no GPUs is in no domain", name, slices.Collect(maps.Keys(l.domains)))
		}
	}
}

func TestUnits(t *testing.T) {
	half := int64(nodeGPUs / 2)
	for name, tc := range map[string]struct {
		cluster func(c *cluster)
		want    map[string][]string
	}{
		"an Instance on one node": {
			func(c *cluster) { c.instance("prod/svc", "a-0") },
			map[string][]string{"a": {"prod/svc/engine/0"}},
		},
		"a gang on nodes of one domain": {
			func(c *cluster) { c.instance("prod/svc", "a-1", "a-0") },
			map[string][]string{"a": {"prod/svc/engine/0"}},
		},
		"a gang that spans two domains": {
			func(c *cluster) { c.instance("prod/svc", "a-0", "b-0") },
			nil,
		},
		"a gang that spans two hardware pools": {
			func(c *cluster) { c.instance("prod/svc", "a-0", "other-0") },
			nil,
		},
		"a pod without GPUs does not count, wherever it runs": {
			func(c *cluster) { c.instance("prod/svc", "a-0").pod("prod/svc", "b-0", 0) },
			map[string][]string{"a": {"prod/svc/engine/0"}},
		},
		"a workload that opted out of moves": {
			func(c *cluster) {
				c.instance("prod/svc", "a-0")
				c.b.ConfigureWorkload("prod/svc", func(w *snapshot.Workload) { w.Movable = false })
			},
			nil,
		},
		"a workload that moved within its cooldown": {
			func(c *cluster) {
				c.instance("prod/svc", "a-0")
				c.b.ConfigureWorkload("prod/svc", func(w *snapshot.Workload) {
					moved := testutil.ReferenceTime.Add(-time.Minute)
					w.LastMigration = &moved
				})
			},
			nil,
		},
		"a workload whose model sits on a volume that cannot move": {
			func(c *cluster) {
				c.instance("prod/svc", "a-0")
				c.b.WithModel("prod/svc", &snapshot.ModelAvailability{
					Key:          snapshot.ModelKey{Kind: snapshot.ModelKindClusterBaseModel, Name: "on-a-volume"},
					Backend:      snapshot.BackendPVC,
					VolumePinned: true,
				})
			},
			nil,
		},
		"an Instance OME does not move": {
			func(c *cluster) {
				c.b.WithInstance("prod/svc", v1beta1.EngineComponent, constants.RawDeployment, "a-0", nodeGPUs)
			},
			nil,
		},
		"a node shared with another workload": {
			func(c *cluster) {
				c.b.WithInstance("prod/svc", v1beta1.EngineComponent, constants.OMENative, "a-0", half)
				c.b.WithInstance("prod/other", v1beta1.EngineComponent, constants.OMENative, "a-0", half)
			},
			nil,
		},
		"a node shared with another component of the workload": {
			func(c *cluster) {
				c.b.WithInstance("prod/svc", v1beta1.EngineComponent, constants.OMENative, "a-0", half)
				c.b.WithInstance("prod/svc", v1beta1.DecoderComponent, constants.OMENative, "a-0", half)
			},
			nil,
		},
		"a node shared with another Instance of the component": {
			func(c *cluster) {
				c.b.WithInstance("prod/svc", v1beta1.EngineComponent, constants.OMENative, "a-0", half)
				c.b.WithInstance("prod/svc", v1beta1.EngineComponent, constants.OMENative, "a-0", half)
			},
			nil,
		},
		"a node shared with a pod outside OME": {
			func(c *cluster) {
				c.b.WithInstance("prod/svc", v1beta1.EngineComponent, constants.OMENative, "a-0", half)
				c.b.WithOtherOccupant("a-0", half)
			},
			nil,
		},
		"a node with no topology label": {
			func(c *cluster) { c.instance("prod/svc", "unlabelled") },
			nil,
		},
	} {
		c := newCluster().domain("a", 2).domain("b", 2).node("unlabelled", "")
		c.b.WithNode("other-0", "a100", nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a"}))
		tc.cluster(c)
		got := map[string][]string{}
		for _, l := range buildLayouts(c.build(), testConfig()) {
			maps.Copy(got, unitKeys(l))
		}
		if !maps.EqualFunc(got, tc.want, slices.Equal) {
			t.Errorf("%s: units = %v, want %v", name, got, tc.want)
		}
	}
}

func TestAUnitHasTheSizeAndTheNodesOfItsInstance(t *testing.T) {
	c := newCluster().domain("a", 4).instance("prod/gang", "a-2", "a-1")
	c.b.WithMultiPodInstance("prod/dense", v1beta1.EngineComponent, constants.OMENative, nodeGPUs/2, "a-0", "a-0")
	l := buildLayouts(c.build(), testConfig())[testPool]

	units := map[string]plan.Unit{}
	for _, unit := range l.domains["a"].Units {
		units[unit.Key] = unit
	}
	if gang := units["prod/gang/engine/0"]; gang.Size != 2 || gang.Owner != "prod/gang" || gang.Only != nil {
		t.Errorf("gang unit = %+v, want 2 nodes, owner prod/gang, any domain", gang)
	}
	if nodes := l.instances["prod/gang/engine/0"].nodes; !slices.Equal(nodes, []string{"a-1", "a-2"}) {
		t.Errorf("gang nodes = %v, want [a-1 a-2], in name order", nodes)
	}
	if dense := units["prod/dense/engine/0"]; dense.Size != 1 {
		t.Errorf("unit of two pods on one node = %+v, want 1 node", dense)
	}
}

func TestAnInstanceOnAnUnknownNodeIsNotAUnit(t *testing.T) {
	snap := newCluster().domain("a", 2).instance("prod/svc", "a-0").build()
	delete(snap.Nodes, "a-0")
	if got := unitKeys(buildLayouts(snap, testConfig())[testPool]); len(got) != 0 {
		t.Fatalf("units = %v, want none", got)
	}
}

func TestAWorkloadHeldOffAfterAFailedMoveIsNotPlanned(t *testing.T) {
	snap := newCluster().domain("a", 2).instance("prod/svc", "a-0").build()
	workload := types.NamespacedName{Namespace: "prod", Name: "svc"}
	snap = snap.WithMoveHoldoffs(map[types.NamespacedName]map[types.UID]time.Time{
		workload: {"": snap.Timestamp.Add(time.Hour)},
	}, true)
	if got := unitKeys(buildLayouts(snap, testConfig())[testPool]); len(got) != 0 {
		t.Fatalf("units = %v, want none", got)
	}
}

func TestAnInstanceOnANodeNoGangCouldUseIsNotAUnit(t *testing.T) {
	for name, opt := range map[string]testutil.NodeOption{
		"cordoned":          testutil.NodeCordoned(),
		"unhealthy":         testutil.NodeUnhealthy("GpuUnhealthy"),
		"under maintenance": testutil.NodeMaintenance("patching"),
		"marked scale-down": testutil.NodeScaleDownMarked(),
		"spot":              testutil.NodePreemptible(),
		"GPU-less":          func(n *snapshot.Node) { n.TotalGPUs = 0 },
	} {
		c := newCluster().domain("a", 2).node("source", "a", opt).instance("prod/svc", "source")
		if got := unitKeys(buildLayouts(c.build(), testConfig())[testPool]); len(got) != 0 {
			t.Errorf("%s node: units = %v, want none: the node would not be free after the move", name, got)
		}
	}
}

func TestOnlyInstancesAtOrAboveTheReclaimPriorityAreUnits(t *testing.T) {
	five := int32(5)
	for name, tc := range map[string]struct {
		below *int32
		// priorities of the gang's two GPU pods, then of its pod without GPUs.
		priorities [3]int32
		want       int
	}{
		"no reclaim priority":                                {nil, [3]int32{0, 0, 0}, 1},
		"every GPU pod ranks at the priority":                {&five, [3]int32{5, 5, 5}, 1},
		"the second GPU pod ranks below the priority":        {&five, [3]int32{5, 4, 5}, 0},
		"only the pod without GPUs ranks below the priority": {&five, [3]int32{5, 5, 4}, 1},
	} {
		c := newCluster().domain("a", 4).instance("prod/svc", "a-0", "a-1").pod("prod/svc", "a-2", 0)
		c.b.ConfigureWorkload("prod/svc", func(w *snapshot.Workload) {
			pods := w.Components[v1beta1.EngineComponent].Instances[0].Pods
			for i, priority := range tc.priorities {
				pods[i].Priority = priority
			}
		})
		cfg := testConfig()
		cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = tc.below
		if got := unitKeys(buildLayouts(c.build(), cfg)[testPool]); len(got["a"]) != tc.want {
			t.Errorf("%s: units = %v, want %d: a replacement takes a node only from pods below its own priority", name, got, tc.want)
		}
	}
}

func TestAHoldoffAppliesToTheInferenceServiceWhoseMoveFailed(t *testing.T) {
	c := newCluster().domain("a", 2).instance("prod/svc", "a-0")
	c.b.ConfigureWorkload("prod/svc", func(w *snapshot.Workload) {
		w.ISVC = &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{UID: "recreated"}}
	})
	snap := c.build()
	workload := types.NamespacedName{Namespace: "prod", Name: "svc"}
	for uid, want := range map[types.UID]int{"deleted": 1, "recreated": 0} {
		held := snap.WithMoveHoldoffs(map[types.NamespacedName]map[types.UID]time.Time{
			workload: {uid: snap.Timestamp.Add(time.Hour)},
		}, true)
		if got := unitKeys(buildLayouts(held, testConfig())[testPool]); len(got["a"]) != want {
			t.Errorf("the move of InferenceService %q failed: units = %v, want %d", uid, got, want)
		}
	}
}

func TestUnitsArePlannedBeforeAlfredIsSetUpToRequestMoves(t *testing.T) {
	c := newCluster().domain("a", 2).instance("prod/svc", "a-0")
	c.b.WithOMENative(false)
	snap := c.build()
	if got := unitKeys(buildLayouts(snap, testConfig())[testPool]); len(got["a"]) != 1 {
		t.Fatalf("units = %v, want the Instance: the policy only reports its plan", got)
	}
	if snap.OMENativeExecutor.Available {
		t.Fatal("the snapshot was changed")
	}
}

func TestNoUnitsWhileOMENativeMovesAreSwitchedOff(t *testing.T) {
	cfg := testConfig()
	off := false
	cfg.OMENativeMigrationEnabled = &off
	l := buildLayouts(newCluster().domain("a", 2).instance("prod/svc", "a-0").build(), cfg)[testPool]
	if got := unitKeys(l); len(got) != 0 {
		t.Fatalf("units = %v, want none", got)
	}
}

func TestAWorkloadThatAvoidsSpotNodesMovesOnlyWhereNoneIsFree(t *testing.T) {
	c := newCluster().domain("a", 2).domain("b", 2).
		node("c-0", "c").node("c-1", "c", testutil.NodePreemptible()).
		instance("prod/avoids", "a-0").
		instance("prod/any", "b-0")
	c.b.ConfigureWorkload("prod/avoids", func(w *snapshot.Workload) { w.SpotPolicy = "avoid" })
	c.b.ConfigureWorkload("prod/any", func(w *snapshot.Workload) { w.SpotPolicy = "migrate" })
	cfg := testConfig()
	off := false
	cfg.SpotPolicy.AvoidAsTarget = &off

	l := buildLayouts(c.build(), cfg)[testPool]
	if got, want := l.domains["a"].Units[0].Only, map[string]bool{"a": true, "b": true}; !maps.Equal(got, want) {
		t.Errorf("domains prod/avoids may move to = %v, want %v: c has a free preemptible node", got, want)
	}
	if got := l.domains["b"].Units[0].Only; got != nil {
		t.Errorf("domains prod/any may move to = %v, want any", got)
	}
}

func TestAUnitMovesOnlyWhereItsModelIs(t *testing.T) {
	model := func(name string, nodes ...string) *snapshot.ModelAvailability {
		return &snapshot.ModelAvailability{
			Key:        snapshot.ModelKey{Kind: snapshot.ModelKindClusterBaseModel, Name: name},
			Backend:    snapshot.BackendPerNode,
			NodesReady: nodes,
		}
	}
	c := newCluster().domain("a", 2).domain("b", 2).domain("c", 2).
		instance("prod/wide", "a-0").
		instance("prod/narrow", "b-0")
	c.b.WithModel("prod/wide", model("wide", "a-0", "a-1", "b-0", "b-1", "c-0"))
	c.b.WithModel("prod/narrow", model("narrow", "b-0", "c-0", "c-1"))

	// The free nodes are a-1, b-1, c-0 and c-1.
	l := buildLayouts(c.build(), testConfig())[testPool]
	for unit, want := range map[string]map[string]bool{
		"prod/wide/engine/0":   {"a": true, "b": true},
		"prod/narrow/engine/0": {"c": true},
	} {
		domain := "a"
		if unit == "prod/narrow/engine/0" {
			domain = "b"
		}
		if got := l.domains[domain].Units[0].Only; l.domains[domain].Units[0].Key != unit || !maps.Equal(got, want) {
			t.Errorf("domains %s may move to = %v, want %v: a domain with a free node that lacks the model is out", unit, got, want)
		}
	}
}

func TestANodeInTroubleIsNotFree(t *testing.T) {
	const gpu, fenced, lost = "gpu=:NoSchedule", "team=blue:NoSchedule", "node.kubernetes.io/unreachable=:NoExecute"
	c := newCluster().
		node("a-ready", "a").
		node("a-notready", "a", testutil.NodeNotReady()).
		node("a-fenced", "a", testutil.NodeTainted(gpu, fenced)).
		node("a-gpu", "a", testutil.NodeTainted(gpu)).
		node("a-lost", "a", testutil.NodeTainted(gpu, lost)).
		node("b-0", "b", testutil.NodeTainted(gpu, lost)).
		node("b-1", "b", testutil.NodeTainted(gpu)).
		node("b-2", "b", testutil.NodeTainted(gpu, lost)).
		node("b-3", "b", testutil.NodeTainted(gpu, fenced, lost)).
		node("b-4", "b", testutil.NodeNotReady()).
		instance("prod/lost", "b-0").
		instance("prod/ok", "b-1").
		instance("prod/lost-too", "b-2").
		instance("prod/fenced", "b-3").
		instance("prod/notready", "b-4")
	l := buildLayouts(c.build(), testConfig())[testPool]
	// Four of the five nodes that run an Instance carry the gpu taint, so a
	// gang is taken to tolerate it. One of five carries the team taint: that
	// node is set apart. Three of five are unreachable, but a taint
	// Kubernetes sets on a node in trouble counts on no number of them.
	if got := l.free["a"]; !slices.Equal(got, []string{"a-gpu", "a-ready"}) {
		t.Errorf("free nodes of a = %v, want a-gpu and a-ready", got)
	}
	if got := unitKeys(l); len(got["a"]) != 0 || !slices.Equal(got["b"], []string{"prod/ok/engine/0"}) {
		t.Errorf("units = %v, want only prod/ok: an Instance on a node in trouble frees nothing by moving", got)
	}
}

func TestATaintCountsWithinItsHardwarePool(t *testing.T) {
	const gpu = "gpu=:NoSchedule"
	c := newCluster().node("a-0", "a").node("a-1", "a", testutil.NodeTainted(gpu))
	c.b.WithNode("other-0", "other-pool", nodeGPUs, testutil.NodeTainted(gpu), testutil.NodeLabels(map[string]string{domainLabel: "o"}))
	c.b.WithMultiPodInstance("prod/elsewhere", v1beta1.EngineComponent, constants.OMENative, nodeGPUs, "other-0")
	c.instance("prod/here", "a-0")
	l := buildLayouts(c.build(), testConfig())[testPool]
	if got := l.free["a"]; len(got) != 0 {
		t.Fatalf("free nodes of a = %v, want none: only another pool's Instances run under the taint of a-1", got)
	}
}

func TestHintsNameNodesThatHoldNoPodFirst(t *testing.T) {
	c := newCluster().domain("a", 2).domain("b", 4).
		instance("prod/svc", "a-0").
		occupant("b-0", -1).occupant("b-1", -1).
		instance("prod/other", "b-3")
	// A pod with no GPUs that still takes the node, as a TPU pod would.
	c.b.ConfigureNode("b-1", func(n *snapshot.Node) { n.AllocatedGPUs = 0 })
	cfg := testConfig()
	below := int32(0)
	cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
	l := buildLayouts(c.build(), cfg)[testPool]
	if got := l.free["b"]; !slices.Equal(got, []string{"b-2", "b-0", "b-1"}) {
		t.Fatalf("free nodes of b = %v, want the node that holds no pod first", got)
	}
}

func TestAPoolWithNoInstanceKeepsItsTaintedNodes(t *testing.T) {
	c := newCluster().
		node("a-0", "a", testutil.NodeTainted("gpu=:NoSchedule")).
		node("a-1", "a", testutil.NodeTainted("gpu=:NoSchedule", "node.kubernetes.io/unreachable=:NoExecute"))
	l := buildLayouts(c.build(), testConfig())[testPool]
	// Nothing shows which taints a gang tolerates here, so only the taint
	// Kubernetes sets on a node in trouble rules a node out.
	if got := l.free["a"]; !slices.Equal(got, []string{"a-0"}) {
		t.Fatalf("free nodes of a = %v, want a-0", got)
	}
}

func TestANodeInTroubleHasNoSayOnTaints(t *testing.T) {
	const reserved = "vendor/reserved=:NoExecute"
	c := newCluster().
		node("a-0", "a").
		node("a-1", "a").
		node("a-dead", "a", testutil.NodeNotReady(), testutil.NodeTainted(reserved)).
		node("a-booting", "a", testutil.NodeTainted(reserved)).
		instance("prod/ok", "a-0").
		instance("prod/dead", "a-dead")
	l := buildLayouts(c.build(), testConfig())[testPool]
	// The Instance on the dead node says nothing about a gang tolerating the
	// taint its node carries.
	if got := l.free["a"]; !slices.Equal(got, []string{"a-1"}) {
		t.Fatalf("free nodes of a = %v, want a-1", got)
	}
}

func TestOnlyNodesThatRunAnInstanceVoteOnATaint(t *testing.T) {
	const verify, pressure = "verify=:NoSchedule", "node.kubernetes.io/disk-pressure=:NoSchedule"
	c := newCluster().
		node("a-0", "a").
		node("a-1", "a", testutil.NodeTainted(pressure)).
		node("a-2", "a", testutil.NodeTainted(verify)).
		node("b-0", "b", testutil.NodeTainted(verify)).occupant("b-0", -1).
		node("b-1", "b", testutil.NodeTainted(verify)).occupant("b-1", -1).
		node("b-2", "b", testutil.NodeTainted(verify)).occupant("b-2", -1).
		node("c-0", "c", testutil.NodeTainted(pressure)).
		node("c-1", "c", testutil.NodeTainted(pressure)).
		node("c-2", "c").
		instance("prod/pressed", "c-0").instance("prod/pressed-too", "c-1").instance("prod/fine", "c-2")
	cfg := testConfig()
	below := int32(0)
	cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
	l := buildLayouts(c.build(), cfg)[testPool]
	// Three nodes run an Instance. None of them carries the verify taint:
	// the three nodes that do hold pods outside OME, and those have no vote.
	// Two of the three are under disk pressure, a taint Kubernetes sets.
	if got := l.free["a"]; !slices.Equal(got, []string{"a-0"}) {
		t.Errorf("free nodes of a = %v, want only a-0", got)
	}
	if got := l.free["b"]; len(got) != 0 {
		t.Errorf("free nodes of b = %v, want none", got)
	}
	if got := unitKeys(l); len(got) != 1 || !slices.Equal(got["c"], []string{"prod/fine/engine/0"}) {
		t.Errorf("units = %v, want only prod/fine", got)
	}
}

func TestATaintIsToleratedFromHalfOfTheNodesThatRunAnInstance(t *testing.T) {
	const gpu = "gpu=:NoSchedule"
	for name, tc := range map[string]struct {
		plain int
		want  []string
	}{
		"one of two":   {1, []string{"a-0"}},
		"one of three": {2, nil},
	} {
		c := newCluster().
			node("a-0", "a", testutil.NodeTainted(gpu)).
			node("b-0", "b", testutil.NodeTainted(gpu)).instance("prod/tainted", "b-0")
		for i := 0; i < tc.plain; i++ {
			node := fmt.Sprintf("c-%d", i)
			c.node(node, "c").instance("prod/plain", node)
		}
		l := buildLayouts(c.build(), testConfig())[testPool]
		if got := l.free["a"]; !slices.Equal(got, tc.want) {
			t.Errorf("%s nodes that run an Instance carry the taint: free nodes of a = %v, want %v", name, got, tc.want)
		}
	}
}

func TestAHeldNodeIsFreeOnlyInItsOwnPool(t *testing.T) {
	c := newCluster().domain("x", 2).occupant("x-1", -1)
	c.b.WithNode("other-0", "a100", nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "x"}))
	cfg := testConfig()
	below := int32(0)
	cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
	layouts := buildLayouts(c.build(), cfg)
	for pool, want := range map[string][]string{testPool: {"x-0", "x-1"}, "a100": {"other-0"}} {
		l := layouts[pool]
		if got := l.free["x"]; !slices.Equal(got, want) || l.domains["x"].Free != len(want) {
			t.Errorf("pool %s: free nodes of x = %v, counted %d; want %v", pool, got, l.domains["x"].Free, want)
		}
	}
}

func TestAUnitMovesOnlyWhereItsPodsTolerateTheTaints(t *testing.T) {
	const blue = "team=blue:NoSchedule"
	c := newCluster().domain("a", 4).
		domain("b", 4, testutil.NodeTainted(blue)).
		instance("prod/plain", "a-0").
		instance("prod/blue", "b-0").instance("prod/blue-too", "b-1")
	for _, workload := range []string{"prod/blue", "prod/blue-too"} {
		c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
			pods := w.Components[v1beta1.EngineComponent].Instances[0].Pods
			pods[0].Tolerations = []corev1.Toleration{{Key: "team", Operator: corev1.TolerationOpEqual, Value: "blue", Effect: corev1.TaintEffectNoSchedule}}
		})
	}
	l := buildLayouts(c.build(), testConfig())[testPool]
	// Two of the three nodes that run an Instance carry the taint, so the
	// free nodes of b count for a gang. prod/plain does not tolerate it.
	if got := l.free["b"]; !slices.Equal(got, []string{"b-2", "b-3"}) {
		t.Fatalf("free nodes of b = %v, want b-2 and b-3", got)
	}
	for unit, want := range map[string]map[string]bool{
		"prod/plain/engine/0": {"a": true},
		"prod/blue/engine/0":  nil,
	} {
		domain := "a"
		if unit != "prod/plain/engine/0" {
			domain = "b"
		}
		i := slices.IndexFunc(l.domains[domain].Units, func(u plan.Unit) bool { return u.Key == unit })
		if i < 0 {
			t.Fatalf("no unit %s in %s: %v", unit, domain, unitKeys(l))
		}
		if got := l.domains[domain].Units[i].Only; !maps.Equal(got, want) {
			t.Errorf("domains %s may move to = %v, want %v", unit, got, want)
		}
	}
}

func TestANodeWithFewerGPUsThanAWholeNodeIsNotFree(t *testing.T) {
	c := newCluster().domain("a", 3)
	c.b.WithNode("a-short", testPool, nodeGPUs-1, testutil.NodeLabels(map[string]string{domainLabel: "a"}))
	c.b.WithNode("a-large", testPool, 2*nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a"}))
	l := buildLayouts(c.build(), testConfig())[testPool]
	if got := l.free["a"]; !slices.Equal(got, []string{"a-0", "a-1", "a-2", "a-large"}) {
		t.Fatalf("free nodes of a = %v, want every node but a-short", got)
	}
}

func TestNodesOfAMigratingInstanceCountAsLeaving(t *testing.T) {
	c := newCluster().domain("a", 4).domain("b", 4).
		instance("prod/svc", "a-0").instance("prod/svc", "a-1").
		instance("prod/pair", "b-0", "b-1").
		instance("prod/steady", "b-2")
	c.b.ConfigureWorkload("prod/svc", func(w *snapshot.Workload) {
		w.ActiveMigrations = []snapshot.InFlight{{
			UUID: "u", Component: v1beta1.EngineComponent, Instance: 1, RequestedAt: testutil.ReferenceTime.Add(-time.Minute),
		}}
	})
	c.migrating("prod/pair")
	// A move that got no replacement within the placement timeout frees
	// nothing soon.
	c.b.ConfigureWorkload("prod/steady", func(w *snapshot.Workload) {
		w.ActiveMigrations = []snapshot.InFlight{{
			UUID: "stalled", Component: v1beta1.EngineComponent, RequestedAt: testutil.ReferenceTime.Add(-time.Hour),
		}}
	})
	l := buildLayouts(c.build(), testConfig())[testPool]
	if want := map[string]int{"a": 1, "b": 2}; !maps.Equal(l.leaving, want) {
		t.Fatalf("leaving nodes = %v, want %v", l.leaving, want)
	}
}

func TestAMoveInFlightMakesRoomOnlyWhileItProgresses(t *testing.T) {
	cfg := testConfig() // the placement timeout is 5 minutes
	now := testutil.ReferenceTime
	surge := int32(1)
	for name, tc := range map[string]struct {
		move snapshot.InFlight
		want bool
	}{
		"requested a minute ago":                       {snapshot.InFlight{RequestedAt: now.Add(-time.Minute)}, true},
		"no replacement after the placement timeout":   {snapshot.InFlight{RequestedAt: now.Add(-5 * time.Minute)}, false},
		"accepted, no replacement after the timeout":   {snapshot.InFlight{RequestedAt: now.Add(-time.Hour), Phase: v1beta1.MigrationPhaseAccepted}, false},
		"a replacement for 29 minutes":                 {snapshot.InFlight{RequestedAt: now.Add(-29 * time.Minute), SurgeInstance: &surge, Phase: v1beta1.MigrationPhaseSurgePending}, true},
		"a replacement that is not ready after 30 min": {snapshot.InFlight{RequestedAt: now.Add(-30 * time.Minute), SurgeInstance: &surge, Phase: v1beta1.MigrationPhaseSurgePending}, false},
		"the replacement serves, however long it took": {snapshot.InFlight{RequestedAt: now.Add(-time.Hour), SurgeInstance: &surge, Phase: v1beta1.MigrationPhaseSurgeReady}, true},
		"the source drains, however long it took":      {snapshot.InFlight{RequestedAt: now.Add(-time.Hour), SurgeInstance: &surge, Phase: v1beta1.MigrationPhaseDraining}, true},
		"a request that does not say when it was made": {snapshot.InFlight{}, false},
	} {
		if got := makesRoom(&tc.move, cfg, now); got != tc.want {
			t.Errorf("%s: makes room = %t, want %t", name, got, tc.want)
		}
	}
}

func TestANodeWhosePodsAllTerminateCountsAsLeaving(t *testing.T) {
	c := newCluster().domain("a", 4).
		instance("prod/going", "a-0").
		instance("prod/half", "a-1").instance("prod/other-half", "a-1").
		instance("prod/staying", "a-2").
		node("a-sick", "a", testutil.NodeNotReady()).instance("prod/lost", "a-sick")
	terminate := func(node string, pods ...int) {
		c.b.ConfigureNode(node, func(n *snapshot.Node) {
			for _, i := range pods {
				n.OMEPods[i].Terminating = true
			}
		})
	}
	terminate("a-0", 0)
	terminate("a-1", 0)
	terminate("a-sick", 0)
	l := buildLayouts(c.build(), testConfig())[testPool]
	// a-0 is about to be free. One pod of a-1 still runs, and a-sick is not
	// usable once it is empty.
	if want := map[string]int{"a": 1}; !maps.Equal(l.leaving, want) {
		t.Fatalf("leaving nodes = %v, want %v", l.leaving, want)
	}
	if got := l.free["a"]; !slices.Equal(got, []string{"a-3"}) {
		t.Fatalf("free nodes of a = %v, want a-3 alone", got)
	}
}

func TestMovesInFlightAreReadOncePerNode(t *testing.T) {
	landed := func() *snapshot.ClusterSnapshot {
		return newCluster().domain("a", 4).domain("c", 4).
			instance("prod/pair", "a-0", "a-1").instance("prod/pair", "c-0", "c-1").
			migratingTo("prod/pair", "c", 1).build()
	}
	pair := types.NamespacedName{Namespace: "prod", Name: "pair"}
	source := func(snap *snapshot.ClusterSnapshot) *snapshot.Instance {
		return snap.Workloads[pair].Components[v1beta1.EngineComponent].Instances[0]
	}

	// The replacement holds both of its nodes in c: nothing more lands.
	snap := landed()
	l := buildLayouts(snap, testConfig())[testPool]
	if l.landing["c"] != 0 || l.leaving["a"] != 2 || !l.sources["a"] || l.sources["c"] {
		t.Fatalf("landing %v, leaving %v, sources %v; want none landing, 2 leaving a, a the source", l.landing, l.leaving, l.sources)
	}

	// The source lost a member while it drains: still nothing lands.
	snap = landed()
	source(snap).Pods = source(snap).Pods[:1]
	if l := buildLayouts(snap, testConfig())[testPool]; l.landing["c"] != 0 {
		t.Errorf("a source with one member left: landing = %v, want none", l.landing)
	}

	// A pod of the source terminates on its node: the node leaves once.
	snap = landed()
	source(snap).Pods[0].Terminating = true
	for i := range snap.Nodes["a-0"].OMEPods {
		snap.Nodes["a-0"].OMEPods[i].Terminating = true
	}
	if l := buildLayouts(snap, testConfig())[testPool]; l.leaving["a"] != 2 {
		t.Errorf("a terminating source pod: leaving = %v, want 2 nodes of a", l.leaving)
	}

	// Before the replacement holds a node, both nodes are still to land,
	// also when a node of the source is cordoned.
	fresh := func() *snapshot.ClusterSnapshot {
		return newCluster().domain("a", 4).domain("c", 4).
			instance("prod/pair", "a-0", "a-1").migratingTo("prod/pair", "c").build()
	}
	snap = fresh()
	snap.Nodes["a-0"].Cordoned = true
	l = buildLayouts(snap, testConfig())[testPool]
	if l.landing["c"] != 2 || !l.sources["a"] || l.leaving["a"] != 0 {
		t.Errorf("a cordoned source: landing %v, leaving %v, sources %v; want 2 landing in c, a the source, none leaving", l.landing, l.leaving, l.sources)
	}

	// A replacement that serves claims its nodes until the snapshot holds
	// its pods on them: the pods may reach the snapshot after the status.
	for _, phase := range []v1beta1.MigrationPhase{v1beta1.MigrationPhaseSurgeReady, v1beta1.MigrationPhaseDraining} {
		snap = fresh()
		snap.Workloads[pair].ActiveMigrations[0].Phase = phase
		if l := buildLayouts(snap, testConfig())[testPool]; l.landing["c"] != 2 {
			t.Errorf("%s, pods not in the snapshot: landing = %v, want 2 in c", phase, l.landing)
		}
		snap = landed()
		snap.Workloads[pair].ActiveMigrations[0].Phase = phase
		if l := buildLayouts(snap, testConfig())[testPool]; l.landing["c"] != 0 {
			t.Errorf("%s, pods on their nodes: landing = %v, want none", phase, l.landing)
		}
	}
}

func TestWhereAReplacementInFlightLands(t *testing.T) {
	pair := types.NamespacedName{Namespace: "prod", Name: "pair"}
	pool := func() *snapshot.ClusterSnapshot {
		c := newCluster().domain("a", 4).domain("c", 4).domain("d", 4).
			instance("prod/pair", "a-0", "a-1").migratingTo("prod/pair", "c")
		c.b.WithNode("o-0", "other-pool", nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "c"}))
		return c.build()
	}
	// Which pool the replacement lands in is not known: the domain takes
	// its nodes in each.
	layouts := buildLayouts(pool(), testConfig())
	if got := layouts[testPool].landing["c"]; got != 2 {
		t.Errorf("landing in c = %d, want 2", got)
	}
	if got := layouts["other-pool"].landing["c"]; got != 2 {
		t.Errorf("landing in c of another pool = %d, want 2", got)
	}

	// It is as large as its Instance, whether or not the snapshot still
	// holds the nodes the Instance runs on.
	snap := pool()
	delete(snap.Nodes, "a-0")
	if got := buildLayouts(snap, testConfig())[testPool].landing["c"]; got != 2 {
		t.Errorf("a node of the source is gone: landing in c = %d, want 2", got)
	}

	// A target of two domains takes the nodes in each.
	snap = pool()
	snap.Workloads[pair].ActiveMigrations[0].RequiredTarget.Values = []string{"c", "d"}
	l := buildLayouts(snap, testConfig())[testPool]
	if l.landing["c"] != 2 || l.landing["d"] != 2 {
		t.Errorf("a target of c or d: landing = %v, want 2 in each", l.landing)
	}
}

func TestARequestHoldsItsNodesWhateverTheSnapshotShows(t *testing.T) {
	pair := types.NamespacedName{Namespace: "prod", Name: "pair"}
	// pair is on its way into c. Its replacement, Instance 1, holds no node.
	pool := func() (*snapshot.ClusterSnapshot, *snapshot.Component) {
		snap := newCluster().domain("a", 4).domain("c", 4).domain("d", 4).
			instance("prod/pair", "a-0", "a-1").migratingTo("prod/pair", "c", 1).build()
		comp := snap.Workloads[pair].Components[v1beta1.EngineComponent]
		comp.Instances = append(comp.Instances, &snapshot.Instance{Index: 1, DesiredPods: 2})
		return snap, comp
	}
	landing := func(snap *snapshot.ClusterSnapshot) map[string]int {
		return buildLayouts(snap, testConfig())[testPool].landing
	}
	two := map[string]int{"c": 2}

	snap, comp := pool()
	if got := landing(snap); !maps.Equal(got, two) {
		t.Fatalf("landing = %v, want %v", got, two)
	}
	// The pods of the source are gone, then its row too: the replacement is
	// as large as before.
	comp.Instances[0].Pods = comp.Instances[0].Pods[:1]
	if got := landing(snap); !maps.Equal(got, two) {
		t.Errorf("a pod of the source is gone: landing = %v, want %v", got, two)
	}
	comp.Instances = comp.Instances[1:]
	if got := landing(snap); !maps.Equal(got, two) {
		t.Errorf("the source is gone: landing = %v, want %v", got, two)
	}

	// The engine holds the request as one for three nodes.
	snap, _ = pool()
	snap.PinnedRequests = map[string]snapshot.PinnedRequest{"in-flight": {
		Workload: pair, Component: v1beta1.EngineComponent,
		Target: snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{"c"}}, Nodes: 3,
	}}
	if got, want := landing(snap), map[string]int{"c": 3}; !maps.Equal(got, want) {
		t.Errorf("a request held for three nodes: landing = %v, want %v", got, want)
	}

	// A request the snapshot does not show claims its nodes too: as many
	// as the engine says, or as its Instance holds, or one.
	snap, _ = pool()
	snap.Workloads[pair].ActiveMigrations = nil
	snap.PinnedRequests = map[string]snapshot.PinnedRequest{
		"unseen":  {Workload: pair, Component: v1beta1.EngineComponent, Target: snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{"d"}}},
		"unknown": {Workload: types.NamespacedName{Namespace: "prod", Name: "gone"}, Target: snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{"c", "none"}}},
		"sized":   {Target: snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{"c"}}, Nodes: 3},
	}
	l := buildLayouts(snap, testConfig())[testPool]
	if want := map[string]int{"c": 4, "d": 2}; !maps.Equal(l.landing, want) {
		t.Errorf("requests the snapshot does not show: landing = %v, want %v", l.landing, want)
	}
	if !l.sources["a"] {
		t.Errorf("sources = %v, want a: the engine asked for a move out of it", l.sources)
	}

	// A target on another label takes its nodes in the domains of the nodes
	// it names.
	snap, _ = pool()
	for name, node := range snap.Nodes {
		node.Labels["rack"] = "rack-" + name[:1]
	}
	target := snap.Workloads[pair].ActiveMigrations[0].RequiredTarget
	target.TopologyKey, target.Values = "rack", []string{"rack-d"}
	if got, want := landing(snap), map[string]int{"d": 2}; !maps.Equal(got, want) {
		t.Errorf("a target on another label: landing = %v, want %v", got, want)
	}
	target.Values = []string{"rack-none"}
	if got := landing(snap); len(got) != 0 {
		t.Errorf("a target that names no node: landing = %v, want none", got)
	}

	// The replacement holds a node the target names: one is still to land.
	snap, comp = pool()
	comp.Instances[1].Pods = []snapshot.PodInfo{{Node: "c-0", GPUs: nodeGPUs}, {Node: "d-0", GPUs: nodeGPUs}}
	if got, want := landing(snap), map[string]int{"c": 1}; !maps.Equal(got, want) {
		t.Errorf("a replacement with one node in c: landing = %v, want %v", got, want)
	}
	// It holds more nodes there than its Instance does: none is to land.
	comp.Instances[1].Pods = []snapshot.PodInfo{{Node: "c-0", GPUs: nodeGPUs}, {Node: "c-1", GPUs: nodeGPUs}, {Node: "c-2", GPUs: nodeGPUs}}
	if got := landing(snap); len(got) != 0 {
		t.Errorf("a replacement with three nodes in c: landing = %v, want none", got)
	}
}

// Every node of the pool carries one hard taint, which the pods tolerate with
// operator Exists and no effect.
func TestATaintEveryPodToleratesLimitsNothing(t *testing.T) {
	gpu := testutil.NodeTainted("example.com/accelerator=true:NoSchedule")
	c := newCluster().domain("a", 4, gpu).domain("b", 4, gpu).
		// c's free nodes are set apart for someone else.
		domain("c", 4, gpu, testutil.NodeTainted("example.com/reserved=team-x:NoExecute")).
		instance("prod/small", "a-0").instance("prod/big", "b-0", "b-1")
	for _, workload := range []string{"prod/small", "prod/big"} {
		c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
			pods := w.Components[v1beta1.EngineComponent].Instances[0].Pods
			for i := range pods {
				pods[i].Tolerations = []corev1.Toleration{
					{Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
					{Key: "example.com/accelerator", Operator: corev1.TolerationOpExists},
				}
			}
		})
	}
	l := buildLayouts(c.build(), testConfig())[testPool]
	if got := l.free["c"]; len(got) != 0 || l.domains["c"].Free != 0 {
		t.Errorf("free nodes of c = %v: nodes set apart by a taint must not count", got)
	}
	if got := l.free["b"]; !slices.Equal(got, []string{"b-2", "b-3"}) {
		t.Errorf("free nodes of b = %v, want b-2 and b-3", got)
	}
	for name, domain := range l.domains {
		for _, unit := range domain.Units {
			if unit.Only != nil {
				t.Errorf("unit %s of %s may move only to %v, want anywhere: it tolerates the taint", unit.Key, name, unit.Only)
			}
		}
	}
}

// A pool whose node sizes are split evenly: the larger size is the whole
// node, and the smaller nodes drop out of the plan.
func TestEvenlySplitNodeSizes(t *testing.T) {
	c := newCluster().domain("a", 2)
	for _, name := range []string{"a-big-0", "a-big-1"} {
		c.b.WithNode(name, testPool, 2*nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a"}))
	}
	l := buildLayouts(c.instance("prod/small", "a-0").build(), testConfig())[testPool]
	t.Logf("two nodes of 4 GPUs and two of 8: free = %v, units = %v", l.free["a"], unitKeys(l))
	if got := l.free["a"]; !slices.Equal(got, []string{"a-big-0", "a-big-1"}) || len(l.domains["a"].Units) != 0 {
		t.Errorf("free = %v, units = %v, want only the 8-GPU nodes free and no unit", got, unitKeys(l))
	}
}

// An Instance whose workload moved within its cooldown, or migrates now, is
// not asked to move.
func TestNoMoveOfAnInstanceThatCoolsOrMigrates(t *testing.T) {
	recent := testutil.ReferenceTime.Add(-5 * time.Minute)
	for name, mark := range map[string]func(*snapshot.Workload){
		"moved five minutes ago": func(w *snapshot.Workload) { w.LastMigration = &recent },
		"migrates now": func(w *snapshot.Workload) {
			w.ActiveMigrations = []snapshot.InFlight{{UUID: "u", Component: v1beta1.EngineComponent, Instance: 7, RequestedAt: recent}}
		},
	} {
		c := newCluster().domain("a", 4).domain("b", 4).
			instance("prod/small", "a-0").occupant("b-0", 100).occupant("b-1", 100).
			v2().waiting("gang", 4)
		if got := asked((&Policy{}).Evaluate(c.build(), requestConfig())); len(got) != 1 {
			t.Fatalf("%s: before, Alfred asks for %v, want the move of prod/small", name, got)
		}
		c.b.ConfigureWorkload("prod/small", mark)
		if got := asked((&Policy{}).Evaluate(c.build(), requestConfig())); len(got) != 0 {
			t.Errorf("%s: Alfred asks for %v, want nothing", name, got)
		}
	}
}

func TestUnitsWithOneRestrictionAreOneClass(t *testing.T) {
	c := newCluster()
	for node, labels := range map[string]map[string]string{
		"a-0": {"zone": "west", "tier": "gold"}, "a-1": {"zone": "west", "tier": "gold"},
		"a-2": {"zone": "west", "tier": "gold"}, "a-3": {"zone": "west", "tier": "gold"},
		"b-0": {"zone": "east", "tier": "gold"}, "c-0": {"zone": "west", "tier": "silver"},
	} {
		labels[domainLabel] = node[:1]
		c.b.WithNode(node, testPool, nodeGPUs, testutil.NodeLabels(labels))
	}
	c.instance("prod/p1", "a-0").instance("prod/p2", "a-1").instance("prod/p3", "a-2").instance("prod/p4", "a-3")
	for workload, selector := range map[string]map[string]string{
		"prod/p1": {"tier": "gold"}, "prod/p2": {"zone": "west"}, "prod/p3": {"tier": "gold"},
	} {
		c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
			w.Components[v1beta1.EngineComponent].Instances[0].Pods[0].NodeSelector = selector
		})
	}
	units := map[string]plan.Unit{}
	for _, unit := range buildLayouts(c.build(), testConfig())[testPool].domains["a"].Units {
		units[unit.Key] = unit
	}
	p1, p2, p3, p4 := units["prod/p1/engine/0"], units["prod/p2/engine/0"], units["prod/p3/engine/0"], units["prod/p4/engine/0"]
	if !maps.Equal(p1.Only, map[string]bool{"b": true}) || !maps.Equal(p2.Only, map[string]bool{"c": true}) {
		t.Fatalf("p1 may move to %v and p2 to %v; want b, and c", p1.Only, p2.Only)
	}
	if p1.Class == "" || p1.Class != p3.Class || p1.Class == p2.Class || p2.Class == "" {
		t.Errorf("classes = %q, %q, %q; want p1 and p3 alike, p2 apart, none empty", p1.Class, p2.Class, p3.Class)
	}
	if p4.Class != "" || p4.Only != nil {
		t.Errorf("an Instance that may run anywhere: class %q, only %v; want neither", p4.Class, p4.Only)
	}
}

func TestADomainThatWorkLeavesAndLandsIn(t *testing.T) {
	cfg := requestConfig()
	// m is moving out of c, and the replacement of x, which runs in a, must
	// still take a node of c.
	snap := newCluster().domain("a", 4).domain("c", 4).
		instance("prod/x", "a-0").instance("prod/m", "c-0").
		migratingTo("prod/x", "c").migrating("prod/m").v2().build()
	l := buildLayouts(snap, cfg)[testPool]
	for _, got := range l.sites(snap, domainLabel, pending(snap)) {
		if got.Name != "c" {
			continue
		}
		// Three nodes of c are free: with m gone it has four, and x takes
		// one of them. A replacement finds two free now.
		if got.Free != 3 || got.now != 2 || !got.closed || !got.spent {
			t.Errorf("c = %+v; want room for 3 nodes of a gang, 2 free now, closed and spent", got)
		}
		return
	}
	t.Fatal("the pool has no domain c")
}
