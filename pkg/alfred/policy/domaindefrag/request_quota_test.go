package domaindefrag

import (
	"maps"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag/plan"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// kueue is one ClusterQueue per LocalQueue of namespace prod, each with the
// given GPUs to admit.
func kueue(headroom map[string]int64) snapshot.KueueQuota {
	q := snapshot.KueueQuota{
		LocalQueues:   map[types.NamespacedName]snapshot.KueueLocalQueue{},
		ClusterQueues: map[string]snapshot.KueueClusterQueue{},
	}
	for queue, gpus := range headroom {
		q.LocalQueues[prod(queue)] = snapshot.KueueLocalQueue{ClusterQueue: "cq-" + queue, Active: true}
		q.ClusterQueues["cq-"+queue] = snapshot.KueueClusterQueue{
			Active: true,
			GPUs:   map[corev1.ResourceName]map[string]int64{constants.NvidiaGPUResourceType: {"flavor": gpus}},
		}
	}
	return q
}

func TestAMoveNeedsQuotaForItsReplacement(t *testing.T) {
	two := func() *cluster {
		return twoBlocked().requestable().waiting("g0", 4).waiting("g1", 4).
			queued("prod/s1", "lq").queued("prod/s2", "lq").queued("prod/big", "lq")
	}
	for name, tc := range map[string]struct {
		kueue snapshot.KueueQuota
		want  []string
	}{
		"room for three nodes of replacements": {
			kueue: kueue(map[string]int64{"lq": 12}),
			want:  []string{"s1 a-0>b prod/g0/engine/0@a", "big c-0>b prod/g1/engine/0@c"},
		},
		// The second gang's step moves big, whose replacement needs two
		// nodes of quota beside the one of s1's.
		"room for two nodes of replacements": {kueue(map[string]int64{"lq": 8}), []string{"s1 a-0>b prod/g0/engine/0@a"}},
		"room for one replacement":           {kueue(map[string]int64{"lq": 7}), []string{"s1 a-0>c prod/g0/engine/0@a"}},
		"room for none":                      {kueue(map[string]int64{"lq": 3}), nil},
		"the queue is unknown":               {kueue(map[string]int64{"other": 100}), nil},
		"the queues cannot be read":          {snapshot.KueueQuota{Error: "boom"}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			snap := two().build()
			snap.Kueue = tc.kueue
			if got := ask(snap, requestConfig()); !slices.Equal(got, tc.want) {
				t.Errorf("Alfred asks for %v, want %v", got, tc.want)
			}
		})
	}

	// s1 cannot be replaced, so the plan frees b instead of a.
	snap := twoBlocked().requestable().waiting("g0", 4).queued("prod/s1", "lq").build()
	snap.Kueue = kueue(map[string]int64{"lq": 3})
	want := []string{"s2 b-0>a prod/g0/engine/0@b"}
	if got := ask(snap, requestConfig()); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestAnInactiveQueueAdmitsNothing(t *testing.T) {
	lq := prod("lq")
	for name, deactivate := range map[string]func(*snapshot.KueueQuota){
		"ClusterQueue": func(k *snapshot.KueueQuota) {
			k.ClusterQueues["cq-lq"] = snapshot.KueueClusterQueue{GPUs: k.ClusterQueues["cq-lq"].GPUs}
		},
		"LocalQueue": func(k *snapshot.KueueQuota) { k.LocalQueues[lq] = snapshot.KueueLocalQueue{ClusterQueue: "cq-lq"} },
	} {
		t.Run(name, func(t *testing.T) {
			snap := blocked().requestable().waiting("gang", 4).queued("prod/small", "lq").queued("prod/big", "lq").build()
			snap.Kueue = kueue(map[string]int64{"lq": 100})
			want := []string{"small a-0>b prod/gang/engine/0@a"}
			if got := ask(snap, requestConfig()); !slices.Equal(got, want) {
				t.Fatalf("active queues: Alfred asks for %v, want %v", got, want)
			}
			deactivate(&snap.Kueue)
			if got := ask(snap, requestConfig()); len(got) != 0 {
				t.Errorf("inactive %s: Alfred asks for %v, want nothing", name, got)
			}
		})
	}
}

func TestAStepWhoseReplacementsLackQuotaIsPlannedAgainWithoutItsUnits(t *testing.T) {
	// a, b and c are each one move away from room for a gang, and d takes
	// the moves. s1 and s2 share a queue with room for one replacement.
	c := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).domain("d", 4).
		instance("prod/s1", "a-0").instance("prod/s2", "b-0").instance("prod/s3", "c-0").
		occupant("d-0").
		requestable().waiting("g0", 4).waiting("g1", 4).
		queued("prod/s1", "shared").queued("prod/s2", "shared").queued("prod/s3", "own")
	cfg := requestConfig(4)
	snap := c.build()
	snap.Kueue = kueue(map[string]int64{"shared": 4, "own": 4})
	// The second gang's cheapest step moves s2. Its replacement does not fit
	// beside that of s1, so the step that moves s3 is taken.
	want := []string{"s1 a-0>d prod/g0/engine/0@a", "s3 c-0>d prod/g1/engine/0@c"}
	if got := ask(snap, cfg); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestReplacementsOfOneCohortShareItsQuota(t *testing.T) {
	cfg := requestConfig(4)
	pool := func() *snapshot.ClusterSnapshot {
		snap := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
			instance("prod/s1", "a-0").instance("prod/s2", "b-0").
			occupant("c-0").
			requestable().waiting("g0", 4).waiting("g1", 4).
			queued("prod/s1", "one").queued("prod/s2", "two").build()
		// Each queue could admit one replacement.
		snap.Kueue = kueue(map[string]int64{"one": 4, "two": 4})
		return snap
	}
	both := []string{"s1 a-0>c prod/g0/engine/0@a", "s2 b-0>c prod/g1/engine/0@b"}
	if got := ask(pool(), cfg); !slices.Equal(got, both) {
		t.Errorf("two queues in no cohort: Alfred asks for %v, want %v", got, both)
	}
	// In one cohort, the four GPUs each queue could admit are the same four.
	shared := pool()
	for name, queue := range shared.Kueue.ClusterQueues {
		queue.Cohort = "tree"
		shared.Kueue.ClusterQueues[name] = queue
	}
	want := []string{"s1 a-0>c prod/g0/engine/0@a"}
	if got := ask(shared, cfg); !slices.Equal(got, want) {
		t.Errorf("two queues of one cohort: Alfred asks for %v, want %v", got, want)
	}
	if got := states(shared, cfg)[gangKey("g1")]; got != gangNoQuota {
		t.Errorf("the second gang's state = %q, want %q", got, gangNoQuota)
	}
}

func TestAMoveInFlightHoldsItsQuotaUntilItsReplacementIsAdmitted(t *testing.T) {
	cfg := requestConfig(4)
	s1 := prod("s1")
	// s1 is leaving a for c. The queue could admit one replacement: its.
	for name, tc := range map[string]struct {
		hasReplacement bool
		admitted       bool
		want           []string
	}{
		"no replacement yet":                   {},
		"a replacement Kueue has not admitted": {hasReplacement: true},
		// Once Kueue admitted the replacement, what the queue could admit no
		// longer counts it.
		"the replacement is admitted": {
			hasReplacement: true,
			admitted:       true,
			want:           []string{"s2 b-0>c prod/g1/engine/0@b"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster().domain("a", 4).domain("b", 4).domain("c", 5).
				instance("prod/s1", "a-0").instance("prod/s2", "b-0").
				occupant("c-0").occupant("c-1")
			if tc.hasReplacement {
				c.instance("prod/s1", "c-2").migratingTo("prod/s1", "c", replacement(1))
			} else {
				c.migratingTo("prod/s1", "c")
			}
			snap := c.requestable().waiting("g0", 4).waiting("g1", 4).queued("prod/s1", "lq").queued("prod/s2", "lq").build()
			if tc.hasReplacement {
				snap.Workloads[s1].Components[v1beta1.EngineComponent].Instances[1].Admitted = tc.admitted
			}
			snap.Kueue = kueue(map[string]int64{"lq": 4})
			if got := ask(snap, cfg); !slices.Equal(got, tc.want) {
				t.Errorf("Alfred asks for %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTheMovesOfOneStepNeedQuotaTogether(t *testing.T) {
	cfg := requestConfig(4)
	singleQueue := func(gpus int64) *snapshot.ClusterSnapshot {
		snap := newCluster().domain("m", 4).domain("c", 4).
			instance("prod/y1", "m-0").instance("prod/y2", "m-1").
			occupant("c-0").
			requestable().waiting("gang", 4).queued("prod/y1", "lq").queued("prod/y2", "lq").build()
		snap.Kueue = kueue(map[string]int64{"lq": gpus})
		return snap
	}
	cohortQueues := func(cohort string) *snapshot.ClusterSnapshot {
		snap := newCluster().domain("a", 4).domain("c", 4).
			instance("prod/s1", "a-0").instance("prod/s2", "a-1").
			occupant("c-0").
			requestable().waiting("gang", 4).queued("prod/s1", "one").queued("prod/s2", "two").build()
		snap.Kueue = kueue(map[string]int64{"one": 4, "two": 4})
		if cohort != "" {
			for name, queue := range snap.Kueue.ClusterQueues {
				queue.Cohort = cohort
				snap.Kueue.ClusterQueues[name] = queue
			}
		}
		return snap
	}
	splitPodQueues := func(headroom int64) *snapshot.ClusterSnapshot {
		snap := newCluster().domain("a", 4).domain("c", 3).domain("d", 3).
			instance("prod/p", "a-0", "a-1").instance("prod/q", "a-2", "a-3").
			occupant("c-0").occupant("d-0").
			requestable().waiting("gang", 4).build()
		for _, name := range []string{"p", "q"} {
			pods := snap.Workloads[prod(name)].Components[v1beta1.EngineComponent].Instances[0].Pods
			pods[0].KueueQueue, pods[1].KueueQueue = "one", "two"
		}
		snap.Kueue = kueue(map[string]int64{"one": headroom, "two": headroom})
		return snap
	}
	for name, tc := range map[string]struct {
		snap  *snapshot.ClusterSnapshot
		want  []string
		state string
	}{
		"one queue with room for both": {
			snap:  singleQueue(8),
			want:  []string{"y1 m-0>c prod/gang/engine/0@m", "y2 m-1>c prod/gang/engine/0@m"},
			state: gangRequested,
		},
		"one queue with room for one": {
			snap:  singleQueue(7),
			state: gangNoQuota,
		},
		"two queues in no cohort": {
			snap:  cohortQueues(""),
			want:  []string{"s1 a-0>c prod/gang/engine/0@a", "s2 a-1>c prod/gang/engine/0@a"},
			state: gangRequested,
		},
		"two queues of one cohort": {
			snap:  cohortQueues("tree"),
			state: gangNoQuota,
		},
		"pods in two queues with room for both": {
			snap:  splitPodQueues(2 * nodeGPUs),
			want:  []string{"p a-0>c prod/gang/engine/0@a", "q a-2>d prod/gang/engine/0@a"},
			state: gangRequested,
		},
		"pods in two queues with room for one": {
			snap:  splitPodQueues(nodeGPUs),
			state: gangNoQuota,
		},
	} {
		t.Run(name, func(t *testing.T) {
			if got := ask(tc.snap, cfg); !slices.Equal(got, tc.want) {
				t.Errorf("Alfred asks for %v, want %v", got, tc.want)
			}
			if got := states(tc.snap, cfg)[gangKey("gang")]; got != tc.state {
				t.Errorf("state = %q, want %q", got, tc.state)
			}
		})
	}
}

func TestLackingQuotaIsReportedOnlyWhereItKeptADomainFromAGang(t *testing.T) {
	cfg := requestConfig(4)
	// s1 could free a, in zone west, but its queue admits nothing. The gang
	// east may run in zone east only, where nothing can move.
	snap := newCluster().domain("a", 4, zone("west")).domain("b", 4, zone("east")).
		instance("prod/s1", "a-0").occupant("b-0").
		requestable().waiting("any", 4).waiting("east", 4, inZone("east")).queued("prod/s1", "lq").build()
	snap.Kueue = kueue(map[string]int64{"lq": 0})
	want := map[string]string{gangKey("any"): gangNoQuota, gangKey("east"): gangNoPlan}
	if got := states(snap, cfg); !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}
}

func TestQuotaThatKeptADomainFromBeingFinishedStaysReported(t *testing.T) {
	cfg := requestConfig(4)
	// m was started for the gang. x is leaving it, so it takes no new step,
	// and y, which must still go, has no quota for its replacement.
	snap := newCluster().domain("m", 4).domain("r", 4).
		instance("prod/x", "m-0").instance("prod/y", "m-1").
		occupant("r-0").occupant("r-1").
		requestable().waiting("gang", 4).started("gang", "m").migrating("prod/x").
		queued("prod/y", "lq").build()
	snap.Kueue = kueue(map[string]int64{"lq": 0})
	want := map[string]string{gangKey("gang"): gangNoQuota}
	if got := states(snap, cfg); !maps.Equal(got, want) {
		t.Errorf("states = %v, want %v", got, want)
	}
}

func TestStepsWithoutQuotaDoNotStarveTheGang(t *testing.T) {
	c := newCluster()
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		c.domain(name, 4).instance("prod/"+name+"1", name+"-0").instance("prod/"+name+"2", name+"-1")
		if name != "e" {
			c.queued("prod/"+name+"1", "lq").queued("prod/"+name+"2", "lq")
		}
	}
	cfg := requestConfig(4)
	snap := c.requestable().waiting("gang", 4).build()
	snap.Kueue = kueue(map[string]int64{"lq": 4})
	// lq can admit one replacement. Emptying a, b, c or d needs two. Emptying
	// e needs no quota.
	want := []string{"e1 e-0>a prod/gang/engine/0@e", "e2 e-1>a prod/gang/engine/0@e"}
	if got := ask(snap, cfg); !slices.Equal(got, want) {
		t.Errorf("Alfred asks for %v, want %v", got, want)
	}
}

func TestTwoPoolsDrawOnOneQueue(t *testing.T) {
	cfg := requestConfig(4)
	// Each pool has a gang one move away from a domain, and the queue of
	// both movers could admit one replacement.
	c := newCluster().domain("a", 4).domain("b", 4).instance("prod/s1", "a-0").occupant("b-0")
	for _, node := range []string{"x-0", "x-1", "x-2", "x-3", "y-0", "y-1", "y-2", "y-3"} {
		c.b.WithNode(node, "other-pool", nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1]}))
	}
	snap := c.instance("prod/s2", "x-0").occupant("y-0").
		requestable().waiting("g0", 4).waiting("g1", 4, func(g *snapshot.WaitingGang) { g.GPUPool = "other-pool" }).
		queued("prod/s1", "lq").queued("prod/s2", "lq").build()
	snap.Kueue = kueue(map[string]int64{"lq": nodeGPUs})
	wantOne := []string{"s1 a-0>b prod/g0/engine/0@a"}
	if got := ask(snap, cfg); !slices.Equal(got, wantOne) {
		t.Errorf("room for one: Alfred asks for %v, want %v", got, wantOne)
	}
	snap.Kueue = kueue(map[string]int64{"lq": 2 * nodeGPUs})
	wantBoth := []string{"s1 a-0>b prod/g0/engine/0@a", "s2 x-0>y prod/g1/engine/0@x"}
	if got := ask(snap, cfg); !slices.Equal(got, wantBoth) {
		t.Errorf("room for two: Alfred asks for %v, want %v", got, wantBoth)
	}
}

func TestTheQuotaAMoveInFlightHolds(t *testing.T) {
	s1 := prod("s1")
	const quota = "queue/cq-lq " + constants.NvidiaGPUResourceType
	pod := snapshot.PodInfo{Namespace: "prod", GPUs: nodeGPUs, KueueQueue: "lq"}
	held := snapshot.PinnedRequest{Workload: s1, Component: v1beta1.EngineComponent}
	// replace adds the replacement of s1, Instance 1, with the pods.
	replace := func(comp *snapshot.Component, pods ...snapshot.PodInfo) *snapshot.Instance {
		surge := &snapshot.Instance{Index: 1, Pods: pods}
		comp.Instances = append(comp.Instances, surge)
		return surge
	}
	for name, tc := range map[string]struct {
		edit    func(snap *snapshot.ClusterSnapshot, comp *snapshot.Component)
		want    int64
		unsized bool
	}{
		"no replacement yet": {
			edit: func(*snapshot.ClusterSnapshot, *snapshot.Component) {},
			want: nodeGPUs,
		},
		"the node of the source is gone": {
			edit: func(snap *snapshot.ClusterSnapshot, _ *snapshot.Component) { delete(snap.Nodes, "a-0") },
			want: nodeGPUs,
		},
		"a replacement that is not admitted": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) { replace(comp, pod) },
			want: nodeGPUs,
		},
		"an admitted replacement": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) { replace(comp, pod).Admitted = true },
			want: 0,
		},
		"the pods of the source are gone": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) {
				comp.Instances[0].Pods = nil
				replace(comp, pod)
			},
			want: nodeGPUs,
		},
		"the source is gone": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) {
				comp.Instances = nil
				replace(comp, pod)
			},
			want: nodeGPUs,
		},
		"the replacement shows more pods than the source": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) { replace(comp, pod, pod) },
			want: 2 * nodeGPUs,
		},
		"one pod of three is read": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) {
				comp.Instances[0].Pods = nil
				replace(comp, pod).DesiredPods = 3
			},
			want: 3 * nodeGPUs,
		},
		"two pods of three are read, and the claim rounds up": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) {
				comp.Instances[0].Pods = nil
				one, two := pod, pod
				one.GPUs, two.GPUs = 1, 2
				replace(comp, one, two).DesiredPods = 3
			},
			want: 5,
		},
		"no pod of either is read": {
			edit: func(_ *snapshot.ClusterSnapshot, comp *snapshot.Component) {
				comp.Instances[0].Pods = nil
				replace(comp)
			},
			unsized: true,
		},
		"no move": {
			edit: func(snap *snapshot.ClusterSnapshot, _ *snapshot.Component) { snap.Workloads[s1].ActiveMigrations = nil },
			want: 0,
		},
		"a request the engine holds and the snapshot does not show": {
			edit: func(snap *snapshot.ClusterSnapshot, _ *snapshot.Component) {
				snap.Workloads[s1].ActiveMigrations = nil
				snap.PinnedRequests = map[string]snapshot.PinnedRequest{"held": held}
			},
			want: nodeGPUs,
		},
		"a request the snapshot shows too is counted once": {
			edit: func(snap *snapshot.ClusterSnapshot, _ *snapshot.Component) {
				snap.PinnedRequests = map[string]snapshot.PinnedRequest{"in-flight": held}
			},
			want: nodeGPUs,
		},
		"a request for an Instance the snapshot does not hold": {
			edit: func(snap *snapshot.ClusterSnapshot, _ *snapshot.Component) {
				snap.PinnedRequests = map[string]snapshot.PinnedRequest{"unsized": {Workload: prod("gone")}}
			},
			want:    nodeGPUs,
			unsized: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			// s1 is on its way from a into c, and its queue has room.
			snap := newCluster().domain("a", 4).domain("c", 4).
				instance("prod/s1", "a-0").migratingTo("prod/s1", "c", replacement(1)).queued("prod/s1", "lq").build()
			snap.Kueue = kueue(map[string]int64{"lq": 8})
			tc.edit(snap, snap.Workloads[s1].Components[v1beta1.EngineComponent])

			want := map[string]int64{}
			if tc.want > 0 {
				want[quota] = tc.want
			}
			got := pending(snap)
			if !maps.Equal(got.held, want) {
				t.Errorf("held = %v, want %v", got.held, want)
			}
			if got.unsized != tc.unsized {
				t.Errorf("unsized = %t, want %t", got.unsized, tc.unsized)
			}
		})
	}
}

func TestDrawsComputesQuotaForAReplacement(t *testing.T) {
	s1 := prod("s1")
	const gpu = constants.NvidiaGPUResourceType
	for name, tc := range map[string]struct {
		edit   func(snap *snapshot.ClusterSnapshot, inst *snapshot.Instance)
		want   []plan.Draw
		wantOK bool
	}{
		"pods in no queue": {
			edit:   func(*snapshot.ClusterSnapshot, *snapshot.Instance) {},
			wantOK: true,
		},
		"two pods of one queue": {
			edit: func(_ *snapshot.ClusterSnapshot, inst *snapshot.Instance) {
				inst.Pods[0].KueueQueue, inst.Pods[1].KueueQueue = "one", "one"
			},
			want:   []plan.Draw{{Quota: "queue/cq-one " + gpu, Cost: 2 * nodeGPUs, Ceiling: 8}},
			wantOK: true,
		},
		"pods of two queues": {
			edit: func(_ *snapshot.ClusterSnapshot, inst *snapshot.Instance) {
				inst.Pods[0].KueueQueue, inst.Pods[1].KueueQueue = "one", "two"
			},
			want: []plan.Draw{
				{Quota: "queue/cq-one " + gpu, Cost: nodeGPUs, Ceiling: 8},
				{Quota: "queue/cq-two " + gpu, Cost: nodeGPUs, Ceiling: 12},
			},
			wantOK: true,
		},
		"two queues of one cohort": {
			edit: func(snap *snapshot.ClusterSnapshot, inst *snapshot.Instance) {
				inst.Pods[0].KueueQueue, inst.Pods[1].KueueQueue = "one", "two"
				for name, queue := range snap.Kueue.ClusterQueues {
					queue.Cohort = "tree"
					snap.Kueue.ClusterQueues[name] = queue
				}
			},
			want: []plan.Draw{
				{Quota: "cohort/tree " + gpu, Cost: nodeGPUs, Ceiling: 8},
				{Quota: "cohort/tree " + gpu, Cost: nodeGPUs, Ceiling: 12},
			},
			wantOK: true,
		},
		"a pod in an inactive queue": {
			edit: func(snap *snapshot.ClusterSnapshot, inst *snapshot.Instance) {
				inst.Pods[0].KueueQueue = "one"
				queue := snap.Kueue.LocalQueues[prod("one")]
				queue.Active = false
				snap.Kueue.LocalQueues[prod("one")] = queue
			},
			wantOK: false,
		},
	} {
		t.Run(name, func(t *testing.T) {
			snap := newCluster().domain("a", 4).instance("prod/s1", "a-0", "a-1").build()
			snap.Kueue = kueue(map[string]int64{"one": 8, "two": 12})
			inst := snap.Workloads[s1].Components[v1beta1.EngineComponent].Instances[0]
			tc.edit(snap, inst)

			got, ok := draws(snap, inst)
			if ok != tc.wantOK {
				t.Errorf("ok = %t, want %t", ok, tc.wantOK)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("draws = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestClaimsAdmit(t *testing.T) {
	four := plan.Draw{Quota: "q", Cost: 4, Ceiling: 8}
	for name, tc := range map[string]struct {
		held  claims
		draws []plan.Draw
		want  bool
	}{
		"no draw":                       {claims{}, nil, true},
		"within the ceiling":            {claims{held: map[string]int64{"q": 4}}, []plan.Draw{four}, true},
		"beside what is held":           {claims{held: map[string]int64{"q": 5}}, []plan.Draw{four}, false},
		"beside what another quota has": {claims{held: map[string]int64{"p": 8}}, []plan.Draw{four}, true},
		"two draws on one quota":        {claims{held: map[string]int64{"q": 1}}, []plan.Draw{four, four}, false},
		"two draws within it":           {claims{}, []plan.Draw{four, four}, true},
		"over the lower ceiling":        {claims{}, []plan.Draw{four, {Quota: "q", Cost: 1, Ceiling: 4}}, false},
		"a claim that is not sized":     {claims{unsized: true}, []plan.Draw{four}, false},
		"no draw beside one not sized":  {claims{unsized: true}, nil, true},
	} {
		t.Run(name, func(t *testing.T) {
			if got := tc.held.admits(plan.Unit{Draws: tc.draws}); got != tc.want {
				t.Errorf("admits = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestTheReportedPlanStaysWithinQuotaBesideMovesInFlight(t *testing.T) {
	cfg := testConfig(4)
	// a and b are each one move away from room for a gang. The engine holds
	// a request for prod/m, whose replacement needs as much of the queue as
	// each of theirs.
	pool := func(headroom int64) *snapshot.ClusterSnapshot {
		snap := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).domain("e", 4).
			instance("prod/s1", "a-0").instance("prod/s2", "b-0").instance("prod/m", "e-0").
			occupant("c-0").occupant("c-1").
			queued("prod/s1", "lq").queued("prod/s2", "lq").queued("prod/m", "lq").build()
		snap.Kueue = kueue(map[string]int64{"lq": headroom})
		snap.PinnedRequests = map[string]snapshot.PinnedRequest{
			"held": {Workload: prod("m"), Component: v1beta1.EngineComponent},
		}
		return snap
	}
	wantBoth := []plan.Move{
		{Unit: "prod/s1/engine/0", Owner: "prod/s1", Size: 1, From: "a", To: "c", Step: 0, Gains: 4},
		{Unit: "prod/s2/engine/0", Owner: "prod/s2", Size: 1, From: "b", To: "c", Step: 1, Gains: 4},
	}
	if got := build(pool(3*nodeGPUs), cfg)[testPool].moves; !slices.Equal(got, wantBoth) {
		t.Fatalf("quota for all three: the plan moves %+v, want %+v", got, wantBoth)
	}
	if got := build(pool(2*nodeGPUs), cfg)[testPool].moves; !slices.Equal(got, wantBoth[:1]) {
		t.Errorf("quota for two replacements: the plan moves %+v, want %+v", got, wantBoth[:1])
	}
}

func TestLackingQuotaIsNotWhyAGangWithNowhereToMoveWorkWaits(t *testing.T) {
	cfg := requestConfig()
	// a needs one of its two Instances gone for the gang. Their queue could
	// admit the replacement of one, not of both.
	pool := func(headroom int64, receiver func(*cluster) *cluster) *snapshot.ClusterSnapshot {
		c := newCluster().domain("a", 6).domain("b", 2).
			instance("prod/x", "a-0").instance("prod/y", "a-1").occupant("b-0")
		snap := receiver(c).requestable().waiting("gang", 5).queued("prod/x", "lq").queued("prod/y", "lq").build()
		snap.Kueue = kueue(map[string]int64{"lq": headroom})
		return snap
	}
	full := func(c *cluster) *cluster { return c.occupant("b-1") }
	room := func(c *cluster) *cluster { return c }
	for name, tc := range map[string]struct {
		snap  *snapshot.ClusterSnapshot
		want  []string
		state string
	}{
		"room in b, quota for one":    {pool(nodeGPUs, room), []string{"x a-0>b prod/gang/engine/0@a"}, gangRequested},
		"no room in b, quota for one": {pool(nodeGPUs, full), nil, gangNoPlan},
		"room in b, no quota":         {pool(0, room), nil, gangNoQuota},
	} {
		t.Run(name, func(t *testing.T) {
			if got := ask(tc.snap, cfg); !slices.Equal(got, tc.want) {
				t.Errorf("Alfred asks for %v, want %v", got, tc.want)
			}
			if got := states(tc.snap, cfg)[gangKey("gang")]; got != tc.state {
				t.Errorf("state = %q, want %q", got, tc.state)
			}
		})
	}
}

func TestAWorkloadAtItsLimitIsNotWhyQuotaIsLacking(t *testing.T) {
	cfg := requestConfig(4)
	// a and b each need one Instance gone, and a workload moves one Instance
	// a pass. prod/w has one in a, which may only move to r, and one in c
	// that lacks quota. b holds the Instance named by other.
	pool := func(other string) *snapshot.ClusterSnapshot {
		c := newCluster().
			domain("a", 4, nodeLabel("side", "a")).domain("r", 4, nodeLabel("side", "a")).
			domain("b", 4).domain("c", 4).
			instance("prod/w", "a-0").instance("prod/w", "c-0").instance(other, "b-0").
			occupant("r-0").occupant("r-1")
		c.b.ConfigureWorkload("prod/w", func(w *snapshot.Workload) {
			instances := w.Components[v1beta1.EngineComponent].Instances
			instances[0].Pods[0].NodeSelector = map[string]string{"side": "a"}
			instances[1].Pods[0].KueueQueue = "lq"
		})
		c.b.ConfigureWorkload(other, func(w *snapshot.Workload) {
			instances := w.Components[v1beta1.EngineComponent].Instances
			instances[len(instances)-1].Pods[0].KueueQueue = "lq"
		})
		snap := c.requestable().waiting("g1", 4).waiting("g2", 4).build()
		snap.Kueue = kueue(map[string]int64{"lq": 0})
		return snap
	}
	for name, tc := range map[string]struct {
		other, state string
	}{
		// With quota, prod/w could still not move another Instance.
		"b holds an Instance of prod/w too": {"prod/w", gangNoPlan},
		// With quota, prod/v could move out of b.
		"b holds an Instance of prod/v": {"prod/v", gangNoQuota},
	} {
		t.Run(name, func(t *testing.T) {
			snap := pool(tc.other)
			if got, want := ask(snap, cfg), []string{"w a-0>r prod/g1/engine/0@a"}; !slices.Equal(got, want) {
				t.Fatalf("Alfred asks for %v, want %v", got, want)
			}
			if got := states(snap, cfg)[gangKey("g2")]; got != tc.state {
				t.Errorf("the second gang's state = %q, want %q", got, tc.state)
			}
		})
	}
}

func TestAMigrationOfAnInstanceWithoutGPUsClaimsNoGPUQuota(t *testing.T) {
	cfg := requestConfig()
	// prod/other runs on TPUs. The gang needs prod/small gone, whose queue
	// could admit its replacement.
	pool := func(migrating bool) *snapshot.ClusterSnapshot {
		c := blocked().domain("z", 1).instance("prod/other", "z-0").
			requestable().waiting("gang", 4).queued("prod/small", "lq").queued("prod/big", "lq")
		c.b.ConfigureWorkload("prod/other", func(w *snapshot.Workload) {
			inst := w.Components[v1beta1.EngineComponent].Instances[0]
			for i := range inst.Pods {
				inst.Pods[i].GPUs, inst.Pods[i].TPUs = 0, 4
			}
			inst.TotalGPUs = 0
		})
		if migrating {
			c.migrating("prod/other")
		}
		snap := c.build()
		snap.Kueue = kueue(map[string]int64{"lq": 4 * nodeGPUs})
		return snap
	}
	want := []string{"small a-0>b prod/gang/engine/0@a"}
	for name, migrating := range map[string]bool{
		"other workload steady":    false,
		"other workload migrating": true,
	} {
		t.Run(name, func(t *testing.T) {
			snap := pool(migrating)
			if got := pending(snap); got.unsized || len(got.held) != 0 {
				t.Errorf("claims = %+v, want none", got)
			}
			if got := ask(snap, cfg); !slices.Equal(got, want) {
				t.Errorf("Alfred asks for %v, want %v", got, want)
			}
		})
	}
}
