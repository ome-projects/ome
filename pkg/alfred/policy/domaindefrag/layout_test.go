package domaindefrag

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag/plan"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

func TestWhichNodesAreFree(t *testing.T) {
	c := newCluster().
		node("empty", "a").
		node("cordoned", "a", testutil.NodeCordoned()).
		node("spot", "a", testutil.NodePreemptible()).
		node("batch", "a").occupantAt("batch", -50).
		node("notebook", "a").occupantAt("notebook", 0).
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
		t.Run(name, func(t *testing.T) {
			cfg := testConfig()
			cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = tc.below
			l := poolLayout(snap, cfg)
			if got := l.free["a"]; !slices.Equal(got, tc.want) || l.domains["a"].Free != len(tc.want) {
				t.Errorf("free nodes = %v, counted %d; want %v", got, l.domains["a"].Free, tc.want)
			}
			if _, ok := l.domains[""]; ok || len(l.domains) != 1 {
				t.Errorf("domains = %v, want only a: a node with no topology label or no GPUs is in no domain",
					slices.Collect(maps.Keys(l.domains)))
			}
		})
	}
}

func TestWhichInstancesAreUnits(t *testing.T) {
	// Domains a and b in h100, unlabelled with no domain, and other-0 in a100.
	base := func() *cluster {
		c := newCluster().domain("a", 2).domain("b", 2).node("unlabelled", "")
		c.b.WithNode("other-0", "a100", nodeGPUs, nodeLabel(domainLabel, "a"))
		return c
	}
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
			func(c *cluster) { c.instance("prod/svc", "a-0").podWithoutGPUs("prod/svc", "b-0") },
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
		t.Run(name, func(t *testing.T) {
			c := base()
			tc.cluster(c)
			got := map[string][]string{}
			for _, l := range buildLayouts(c.build(), testConfig()) {
				maps.Copy(got, unitKeys(l))
			}
			if !maps.EqualFunc(got, tc.want, slices.Equal) {
				t.Errorf("units = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAUnitHasTheSizeAndTheNodesOfItsInstance(t *testing.T) {
	c := newCluster().domain("a", 4).instance("prod/gang", "a-2", "a-1")
	c.b.WithMultiPodInstance("prod/dense", v1beta1.EngineComponent, constants.OMENative, nodeGPUs/2, "a-0", "a-0")
	l := poolLayout(c.build(), testConfig())

	got := units(l)
	wantGang := plan.Unit{Key: "prod/gang/engine/0", Owner: "prod/gang", Size: 2}
	if diff := cmp.Diff(wantGang, got["prod/gang/engine/0"]); diff != "" {
		t.Errorf("gang unit (-want +got):\n%s", diff)
	}
	if from := l.instances["prod/gang/engine/0"].fromNode; from != "a-1" {
		t.Errorf("gang fromNode = %q, want a-1, the first node in name order", from)
	}
	if dense := got["prod/dense/engine/0"]; dense.Size != 1 {
		t.Errorf("unit of two pods on one node = %+v, want 1 node", dense)
	}
}

func TestAnInstanceOnAnUnknownNodeIsNotAUnit(t *testing.T) {
	snap := newCluster().domain("a", 2).instance("prod/svc", "a-0").build()
	delete(snap.Nodes, "a-0")
	if got := unitKeys(poolLayout(snap, testConfig())); len(got) != 0 {
		t.Fatalf("units = %v, want none", got)
	}
}

func TestAWorkloadHeldOffAfterAFailedMoveIsNotPlanned(t *testing.T) {
	workload := prod("svc")
	for name, tc := range map[string]struct {
		isvcUID    types.UID
		holdoffUID types.UID
		want       int
	}{
		"no InferenceService UID":                  {"", "", 0},
		"holdoff for a deleted InferenceService":   {"recreated", "deleted", 1},
		"holdoff for the current InferenceService": {"recreated", "recreated", 0},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster().domain("a", 2).instance("prod/svc", "a-0")
			if tc.isvcUID != "" {
				c.b.ConfigureWorkload("prod/svc", func(w *snapshot.Workload) {
					w.ISVC = &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{UID: tc.isvcUID}}
				})
			}
			snap := c.build()
			held := snap.WithMoveHoldoffs(map[types.NamespacedName]map[types.UID]time.Time{
				workload: {tc.holdoffUID: snap.Timestamp.Add(time.Hour)},
			}, true)
			if got := unitKeys(poolLayout(held, testConfig())); len(got["a"]) != tc.want {
				t.Errorf("units = %v, want %d", got, tc.want)
			}
		})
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
		t.Run(name, func(t *testing.T) {
			c := newCluster().domain("a", 2).node("source", "a", opt).instance("prod/svc", "source")
			if got := unitKeys(poolLayout(c.build(), testConfig())); len(got) != 0 {
				t.Errorf("units = %v, want none: the node would not be free after the move", got)
			}
		})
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
		t.Run(name, func(t *testing.T) {
			c := newCluster().domain("a", 4).instance("prod/svc", "a-0", "a-1").podWithoutGPUs("prod/svc", "a-2")
			c.b.ConfigureWorkload("prod/svc", func(w *snapshot.Workload) {
				pods := w.Components[v1beta1.EngineComponent].Instances[0].Pods
				for i, priority := range tc.priorities {
					pods[i].Priority = priority
				}
			})
			cfg := testConfig()
			cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = tc.below
			if got := unitKeys(poolLayout(c.build(), cfg)); len(got["a"]) != tc.want {
				t.Errorf("units = %v, want %d: a replacement takes a node only from pods below its own priority", got, tc.want)
			}
		})
	}
}

func TestUnitsArePlannedBeforeAlfredIsSetUpToRequestMoves(t *testing.T) {
	c := newCluster().domain("a", 2).instance("prod/svc", "a-0")
	c.b.WithOMENative(false)
	snap := c.build()
	if got := unitKeys(poolLayout(snap, testConfig())); len(got["a"]) != 1 {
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
	l := poolLayout(newCluster().domain("a", 2).instance("prod/svc", "a-0").build(), cfg)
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

	got := units(poolLayout(c.build(), cfg))
	if only, want := got["prod/avoids/engine/0"].Only, map[string]bool{"a": true, "b": true}; !maps.Equal(only, want) {
		t.Errorf("domains prod/avoids may move to = %v, want %v: c has a free preemptible node", only, want)
	}
	if any, ok := got["prod/any/engine/0"]; !ok || any.Only != nil {
		t.Errorf("unit prod/any = %+v, %t; want a unit that may move anywhere", any, ok)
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
	got := units(poolLayout(c.build(), testConfig()))
	for unit, want := range map[string]map[string]bool{
		"prod/wide/engine/0":   {"a": true, "b": true},
		"prod/narrow/engine/0": {"c": true},
	} {
		if only := got[unit].Only; !maps.Equal(only, want) {
			t.Errorf("domains %s may move to = %v, want %v: a domain with a free node lacking the model is out",
				unit, only, want)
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
	l := poolLayout(c.build(), testConfig())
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
	c.b.WithNode("other-0", "other-pool", nodeGPUs,
		testutil.NodeTainted(gpu), nodeLabel(domainLabel, "o"))
	c.b.WithMultiPodInstance("prod/elsewhere", v1beta1.EngineComponent, constants.OMENative, nodeGPUs, "other-0")
	c.instance("prod/here", "a-0")
	l := poolLayout(c.build(), testConfig())
	if got := l.free["a"]; len(got) != 0 {
		t.Fatalf("free nodes of a = %v, want none: only another pool's Instances run under the taint of a-1", got)
	}
}

func TestHintsNameNodesThatHoldNoPodFirst(t *testing.T) {
	c := newCluster().domain("a", 2).domain("b", 4).
		instance("prod/svc", "a-0").
		occupantAt("b-0", -1).occupantAt("b-1", -1).
		instance("prod/other", "b-3")
	// A pod with no GPUs that still takes the node, as a TPU pod would.
	c.b.ConfigureNode("b-1", func(n *snapshot.Node) { n.AllocatedGPUs = 0 })
	cfg := testConfig()
	below := int32(0)
	cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
	l := poolLayout(c.build(), cfg)
	if got := l.free["b"]; !slices.Equal(got, []string{"b-2", "b-0", "b-1"}) {
		t.Fatalf("free nodes of b = %v, want the node that holds no pod first", got)
	}
}

func TestAPoolWithNoInstanceKeepsItsTaintedNodes(t *testing.T) {
	c := newCluster().
		node("a-0", "a", testutil.NodeTainted("gpu=:NoSchedule")).
		node("a-1", "a", testutil.NodeTainted("gpu=:NoSchedule", "node.kubernetes.io/unreachable=:NoExecute"))
	l := poolLayout(c.build(), testConfig())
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
	l := poolLayout(c.build(), testConfig())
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
		node("b-0", "b", testutil.NodeTainted(verify)).occupantAt("b-0", -1).
		node("b-1", "b", testutil.NodeTainted(verify)).occupantAt("b-1", -1).
		node("b-2", "b", testutil.NodeTainted(verify)).occupantAt("b-2", -1).
		node("c-0", "c", testutil.NodeTainted(pressure)).
		node("c-1", "c", testutil.NodeTainted(pressure)).
		node("c-2", "c").
		instance("prod/pressed", "c-0").instance("prod/pressed-too", "c-1").instance("prod/fine", "c-2")
	cfg := testConfig()
	below := int32(0)
	cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority = &below
	l := poolLayout(c.build(), cfg)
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
		t.Run(name, func(t *testing.T) {
			c := newCluster().
				node("a-0", "a", testutil.NodeTainted(gpu)).
				node("b-0", "b", testutil.NodeTainted(gpu)).instance("prod/tainted", "b-0")
			for i := 0; i < tc.plain; i++ {
				node := fmt.Sprintf("c-%d", i)
				c.node(node, "c").instance("prod/plain", node)
			}
			l := poolLayout(c.build(), testConfig())
			if got := l.free["a"]; !slices.Equal(got, tc.want) {
				t.Errorf("free nodes of a = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAHeldNodeIsFreeOnlyInItsOwnPool(t *testing.T) {
	c := newCluster().domain("x", 2).occupantAt("x-1", -1)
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
			pods[0].Tolerations = []corev1.Toleration{{
				Key: "team", Operator: corev1.TolerationOpEqual, Value: "blue", Effect: corev1.TaintEffectNoSchedule,
			}}
		})
	}
	l := poolLayout(c.build(), testConfig())
	// Two of the three nodes that run an Instance carry the taint, so the
	// free nodes of b count for a gang. prod/plain does not tolerate it.
	if got := l.free["b"]; !slices.Equal(got, []string{"b-2", "b-3"}) {
		t.Fatalf("free nodes of b = %v, want b-2 and b-3", got)
	}
	got := units(l)
	if only, want := got["prod/plain/engine/0"].Only, map[string]bool{"a": true}; !maps.Equal(only, want) {
		t.Errorf("domains prod/plain may move to = %v, want %v", only, want)
	}
	if blue, ok := got["prod/blue/engine/0"]; !ok || blue.Only != nil {
		t.Errorf("unit prod/blue = %+v, %t; want a unit that may move anywhere", blue, ok)
	}
}

func TestANodeWithFewerGPUsThanAWholeNodeIsNotFree(t *testing.T) {
	c := newCluster().domain("a", 3)
	c.b.WithNode("a-short", testPool, nodeGPUs-1, testutil.NodeLabels(map[string]string{domainLabel: "a"}))
	c.b.WithNode("a-large", testPool, 2*nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a"}))
	l := poolLayout(c.build(), testConfig())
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
	c.migrating("prod/steady", requestedAgo(time.Hour))
	l := poolLayout(c.build(), testConfig())
	if want := map[string]int{"a": 1, "b": 2}; !maps.Equal(l.leaving, want) {
		t.Fatalf("leaving nodes = %v, want %v", l.leaving, want)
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
	l := poolLayout(c.build(), testConfig())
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
	pair := prod("pair")
	source := func(snap *snapshot.ClusterSnapshot) *snapshot.Instance {
		return snap.Workloads[pair].Components[v1beta1.EngineComponent].Instances[0]
	}
	landed := func() *snapshot.ClusterSnapshot {
		return newCluster().domain("a", 4).domain("c", 4).
			instance("prod/pair", "a-0", "a-1").instance("prod/pair", "c-0", "c-1").
			migratingTo("prod/pair", "c", replacement(1)).build()
	}
	fresh := func() *snapshot.ClusterSnapshot {
		return newCluster().domain("a", 4).domain("c", 4).
			instance("prod/pair", "a-0", "a-1").migratingTo("prod/pair", "c").build()
	}
	withPhase := func(base func() *snapshot.ClusterSnapshot, phase v1beta1.MigrationPhase) func() *snapshot.ClusterSnapshot {
		return func() *snapshot.ClusterSnapshot {
			snap := base()
			snap.Workloads[pair].ActiveMigrations[0].Phase = phase
			return snap
		}
	}
	for name, tc := range map[string]struct {
		build   func() *snapshot.ClusterSnapshot
		landing map[string]int
		leaving map[string]int
		sources map[string]bool
	}{
		"replacement holds both nodes": {
			build:   landed,
			leaving: map[string]int{"a": 2},
			sources: map[string]bool{"a": true},
		},
		"source lost a member while draining": {
			build: func() *snapshot.ClusterSnapshot {
				snap := landed()
				source(snap).Pods = source(snap).Pods[:1]
				return snap
			},
			leaving: map[string]int{"a": 1},
			sources: map[string]bool{"a": true},
		},
		"terminating source pod leaves once": {
			build: func() *snapshot.ClusterSnapshot {
				snap := landed()
				source(snap).Pods[0].Terminating = true
				for i := range snap.Nodes["a-0"].OMEPods {
					snap.Nodes["a-0"].OMEPods[i].Terminating = true
				}
				return snap
			},
			leaving: map[string]int{"a": 2},
			sources: map[string]bool{"a": true},
		},
		"cordoned source before replacement lands": {
			build: func() *snapshot.ClusterSnapshot {
				snap := fresh()
				snap.Nodes["a-0"].Cordoned = true
				return snap
			},
			landing: map[string]int{"c": 2},
			sources: map[string]bool{"a": true},
		},
		"SurgeReady before pods reach snapshot": {
			build:   withPhase(fresh, v1beta1.MigrationPhaseSurgeReady),
			landing: map[string]int{"c": 2},
			leaving: map[string]int{"a": 2},
			sources: map[string]bool{"a": true},
		},
		"Draining before pods reach snapshot": {
			build:   withPhase(fresh, v1beta1.MigrationPhaseDraining),
			landing: map[string]int{"c": 2},
			leaving: map[string]int{"a": 2},
			sources: map[string]bool{"a": true},
		},
		"SurgeReady with pods on nodes": {
			build:   withPhase(landed, v1beta1.MigrationPhaseSurgeReady),
			leaving: map[string]int{"a": 2},
			sources: map[string]bool{"a": true},
		},
		"Draining with pods on nodes": {
			build:   withPhase(landed, v1beta1.MigrationPhaseDraining),
			leaving: map[string]int{"a": 2},
			sources: map[string]bool{"a": true},
		},
	} {
		t.Run(name, func(t *testing.T) {
			l := poolLayout(tc.build(), testConfig())
			if !maps.Equal(l.landing, tc.landing) {
				t.Errorf("landing = %v, want %v", l.landing, tc.landing)
			}
			if !maps.Equal(l.leaving, tc.leaving) {
				t.Errorf("leaving = %v, want %v", l.leaving, tc.leaving)
			}
			if !maps.Equal(l.sources, tc.sources) {
				t.Errorf("sources = %v, want %v", l.sources, tc.sources)
			}
		})
	}
}

func TestAReplacementInFlightClaimsEveryCandidateDomainAndPool(t *testing.T) {
	pair := prod("pair")
	for name, tc := range map[string]struct {
		edit func(*snapshot.ClusterSnapshot)
		want map[string]map[string]int
	}{
		"each hardware pool with the target domain": {
			edit: func(*snapshot.ClusterSnapshot) {},
			want: map[string]map[string]int{testPool: {"c": 2}, "other-pool": {"c": 2}},
		},
		"a node of the source is gone": {
			edit: func(snap *snapshot.ClusterSnapshot) { delete(snap.Nodes, "a-0") },
			want: map[string]map[string]int{testPool: {"c": 2}, "other-pool": {"c": 2}},
		},
		"a target of two domains": {
			edit: func(snap *snapshot.ClusterSnapshot) {
				snap.Workloads[pair].ActiveMigrations[0].RequiredTarget.Values = []string{"c", "d"}
			},
			want: map[string]map[string]int{testPool: {"c": 2, "d": 2}, "other-pool": {"c": 2}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster().domain("a", 4).domain("c", 4).domain("d", 4).
				instance("prod/pair", "a-0", "a-1").migratingTo("prod/pair", "c")
			c.b.WithNode("o-0", "other-pool", nodeGPUs, nodeLabel(domainLabel, "c"))
			snap := c.build()
			tc.edit(snap)

			layouts := buildLayouts(snap, testConfig())
			for pool, want := range tc.want {
				if got := layouts[pool].landing; !maps.Equal(got, want) {
					t.Errorf("pool %s: landing = %v, want %v", pool, got, want)
				}
			}
		})
	}
}

func TestARequestHoldsItsNodesWhateverTheSnapshotShows(t *testing.T) {
	pair := prod("pair")
	for name, tc := range map[string]struct {
		edit    func(snap *snapshot.ClusterSnapshot, comp *snapshot.Component)
		landing map[string]int
		sources map[string]bool
	}{
		"replacement holds no node yet": {
			edit:    func(*snapshot.ClusterSnapshot, *snapshot.Component) {},
			landing: map[string]int{"c": 2},
			sources: map[string]bool{"a": true},
		},
		"a pod of the source is gone": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) {
				comp.Instances[0].Pods = comp.Instances[0].Pods[:1]
			},
			landing: map[string]int{"c": 2},
			sources: map[string]bool{"a": true},
		},
		"the source is gone": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) {
				comp.Instances = comp.Instances[1:]
			},
			landing: map[string]int{"c": 2},
		},
		"a request held for three nodes": {
			edit: func(snap *snapshot.ClusterSnapshot, _ *snapshot.Component) {
				snap.PinnedRequests = map[string]snapshot.PinnedRequest{"in-flight": {
					Workload: pair, Component: v1beta1.EngineComponent,
					Target: snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{"c"}}, Nodes: 3,
				}}
			},
			landing: map[string]int{"c": 3},
			sources: map[string]bool{"a": true},
		},
		"requests the snapshot does not show": {
			edit: func(snap *snapshot.ClusterSnapshot, _ *snapshot.Component) {
				snap.Workloads[pair].ActiveMigrations = nil
				snap.PinnedRequests = map[string]snapshot.PinnedRequest{
					"unseen": {
						Workload: pair, Component: v1beta1.EngineComponent,
						Target: snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{"d"}},
					},
					"unknown": {
						Workload: prod("gone"),
						Target:   snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{"c", "none"}},
					},
					"sized": {
						Target: snapshot.MigrationTarget{TopologyKey: domainLabel, Values: []string{"c"}},
						Nodes:  3,
					},
				}
			},
			landing: map[string]int{"c": 4, "d": 2},
			sources: map[string]bool{"a": true},
		},
		"a target on another label": {
			edit: func(snap *snapshot.ClusterSnapshot, _ *snapshot.Component) {
				for name, node := range snap.Nodes {
					node.Labels["rack"] = "rack-" + name[:1]
				}
				target := snap.Workloads[pair].ActiveMigrations[0].RequiredTarget
				target.TopologyKey, target.Values = "rack", []string{"rack-d"}
			},
			landing: map[string]int{"d": 2},
			sources: map[string]bool{"a": true},
		},
		"a target that names no node": {
			edit: func(snap *snapshot.ClusterSnapshot, _ *snapshot.Component) {
				for name, node := range snap.Nodes {
					node.Labels["rack"] = "rack-" + name[:1]
				}
				target := snap.Workloads[pair].ActiveMigrations[0].RequiredTarget
				target.TopologyKey, target.Values = "rack", []string{"rack-none"}
			},
			sources: map[string]bool{"a": true},
		},
		"a replacement with one node in c": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) {
				comp.Instances[1].Pods = []snapshot.PodInfo{{Node: "c-0", GPUs: nodeGPUs}, {Node: "d-0", GPUs: nodeGPUs}}
			},
			landing: map[string]int{"c": 1},
			sources: map[string]bool{"a": true},
		},
		"a replacement with three nodes in c": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) {
				comp.Instances[1].Pods = []snapshot.PodInfo{
					{Node: "c-0", GPUs: nodeGPUs},
					{Node: "c-1", GPUs: nodeGPUs},
					{Node: "c-2", GPUs: nodeGPUs},
				}
			},
			sources: map[string]bool{"a": true},
		},
	} {
		t.Run(name, func(t *testing.T) {
			// pair is on its way into c. Its replacement, Instance 1, holds no node.
			snap := newCluster().domain("a", 4).domain("c", 4).domain("d", 4).
				instance("prod/pair", "a-0", "a-1").migratingTo("prod/pair", "c", replacement(1)).build()
			comp := snap.Workloads[pair].Components[v1beta1.EngineComponent]
			comp.Instances = append(comp.Instances, &snapshot.Instance{Index: 1, DesiredPods: 2})
			tc.edit(snap, comp)

			l := poolLayout(snap, testConfig())
			if !maps.Equal(l.landing, tc.landing) {
				t.Errorf("landing = %v, want %v", l.landing, tc.landing)
			}
			if !maps.Equal(l.sources, tc.sources) {
				t.Errorf("sources = %v, want %v", l.sources, tc.sources)
			}
		})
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
	l := poolLayout(c.build(), testConfig())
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
func TestEvenlySplitNodeSizesUseTheLargerAsAWholeNode(t *testing.T) {
	c := newCluster().domain("a", 2)
	for _, name := range []string{"a-big-0", "a-big-1"} {
		c.b.WithNode(name, testPool, 2*nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: "a"}))
	}
	l := poolLayout(c.instance("prod/small", "a-0").build(), testConfig())
	if got := l.free["a"]; !slices.Equal(got, []string{"a-big-0", "a-big-1"}) || len(l.domains["a"].Units) != 0 {
		t.Errorf("free = %v, units = %v, want only the 8-GPU nodes free and no unit", got, unitKeys(l))
	}
}

func TestUnitsWithOneRestrictionAreOneClass(t *testing.T) {
	c := newCluster().
		domain("a", 4, zone("west"), nodeLabel("tier", "gold")).
		node("b-0", "b", zone("east"), nodeLabel("tier", "gold")).
		node("c-0", "c", zone("west"), nodeLabel("tier", "silver")).
		instance("prod/p1", "a-0").instance("prod/p2", "a-1").instance("prod/p3", "a-2").instance("prod/p4", "a-3")
	for workload, selector := range map[string]map[string]string{
		"prod/p1": {"tier": "gold"}, "prod/p2": {"zone": "west"}, "prod/p3": {"tier": "gold"},
	} {
		c.b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
			w.Components[v1beta1.EngineComponent].Instances[0].Pods[0].NodeSelector = selector
		})
	}
	got := units(poolLayout(c.build(), testConfig()))
	p1, p2, p3, p4 := got["prod/p1/engine/0"], got["prod/p2/engine/0"], got["prod/p3/engine/0"], got["prod/p4/engine/0"]
	if !maps.Equal(p1.Only, map[string]bool{"b": true}) || !maps.Equal(p2.Only, map[string]bool{"c": true}) {
		t.Fatalf("p1 may move to %v and p2 to %v; want b, and c", p1.Only, p2.Only)
	}
	if p1.Class == "" || p2.Class == "" {
		t.Errorf("classes = %q, %q; want both non-empty", p1.Class, p2.Class)
	}
	if p1.Class != p3.Class || p1.Class == p2.Class {
		t.Errorf("classes = %q, %q, %q; want p1 and p3 alike, p2 apart", p1.Class, p2.Class, p3.Class)
	}
	if p4.Class != "" || p4.Only != nil {
		t.Errorf("an Instance that may run anywhere: class %q, only %v; want neither", p4.Class, p4.Only)
	}
}

func TestANodeBeingLeftCountsOnce(t *testing.T) {
	cfg := requestConfig(4)
	pool := func() *cluster {
		return newCluster().domain("a", 4).domain("c", 4).
			instance("prod/s1", "a-0").instance("prod/s2", "a-1").
			occupant("c-0").
			requestable().waiting("gang", 4)
	}
	want := []string{"s1 a-0>c prod/gang/engine/0@a", "s2 a-1>c prod/gang/engine/0@a"}
	if got := ask(pool().build(), cfg); !slices.Equal(got, want) {
		t.Fatalf("s1 is not leaving: Alfred asks for %v, want %v", got, want)
	}
	// s1 drains: its replacement serves and its pod terminates. a will have
	// three free nodes, so s2 must still leave, and a is left alone while an
	// unattributed move is in flight out of it.
	snap := pool().migrating("prod/s1").terminating("a-0").build()
	l := poolLayout(snap, cfg)
	if l.leaving["a"] != 1 {
		t.Errorf("leaving nodes of a = %d, want 1", l.leaving["a"])
	}
	if got := ask(snap, cfg); len(got) != 0 {
		t.Errorf("s1 drains out of a: Alfred asks for %v, want nothing", got)
	}
	if got, want := states(snap, cfg), map[string]string{gangKey("gang"): gangNoPlan}; !maps.Equal(got, want) {
		t.Errorf("s1 drains out of a: states = %v, want %v", got, want)
	}
}

func TestOnlyTheMigratingComponentLeaves(t *testing.T) {
	c := newCluster().domain("a", 4).domain("b", 4).instance("prod/svc", "a-0")
	c.b.WithMultiPodInstance("prod/svc", v1beta1.DecoderComponent, constants.OMENative, nodeGPUs, "b-0")
	c.b.ConfigureWorkload("prod/svc", func(w *snapshot.Workload) {
		w.ActiveMigrations = []snapshot.InFlight{{
			UUID: "u", Component: v1beta1.DecoderComponent, RequestedAt: testutil.ReferenceTime.Add(-10 * time.Second),
		}}
	})
	l := poolLayout(c.build(), testConfig())
	if want := map[string]int{"b": 1}; !maps.Equal(l.leaving, want) {
		t.Errorf("leaving nodes = %v, want %v", l.leaving, want)
	}
}

func TestEveryPodOfAGangMoverMustTolerateTheTaint(t *testing.T) {
	const blue = "team=blue:NoSchedule"
	c := newCluster().domain("a", 4).domain("b", 4, testutil.NodeTainted(blue)).
		instance("prod/pair", "a-0", "a-1").
		instance("prod/blue1", "b-0").instance("prod/blue2", "b-1")
	c.b.ConfigureWorkload("prod/pair", func(w *snapshot.Workload) {
		pods := w.Components[v1beta1.EngineComponent].Instances[0].Pods
		pods[0].Tolerations = []corev1.Toleration{{Key: "team", Operator: corev1.TolerationOpExists}}
	})
	got := units(poolLayout(c.build(), testConfig()))
	if only, want := got["prod/pair/engine/0"].Only, map[string]bool{"a": true}; !maps.Equal(only, want) {
		t.Errorf("domains prod/pair may move to = %v, want %v: its worker does not tolerate %s", only, want, blue)
	}
}
