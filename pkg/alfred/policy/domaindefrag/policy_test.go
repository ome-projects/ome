package domaindefrag

import (
	"math"
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// blockedPool is two domains of 4 nodes. One pod of prod/small keeps domain a
// from taking a gang of 4. A gang of 2 of prod/big leaves b two free nodes.
func blockedPool() *snapshot.ClusterSnapshot {
	return newCluster().domain("a", 4).domain("b", 4).
		instance("prod/small", "a-0").
		instance("prod/big", "b-0", "b-1").
		build()
}

func TestEvaluateReportsThePlannedMove(t *testing.T) {
	got := (&Policy{}).Evaluate(blockedPool(), testConfig())
	want := policy.Candidate{
		Policy:          PolicyName,
		Workload:        types.NamespacedName{Namespace: "prod", Name: "small"},
		Component:       v1beta1.EngineComponent,
		Instance:        0,
		Mode:            constants.OMENative,
		Reason:          policy.ReasonDomainFragmentation,
		FromNode:        "a-0",
		HintTargetNodes: []string{"b-2"},
		AdvisoryReason:  policy.AdvisoryDomainMovePlanned,
		SurgeShaped:     true,
		FootprintGPUs:   nodeGPUs,
	}
	if len(got) != 1 || got[0].Executable || !sameCandidate(got[0], want) || math.Signbit(got[0].Score) {
		t.Fatalf("Evaluate = %+v, want one advisory %+v", got, want)
	}
}

func sameCandidate(a, b policy.Candidate) bool {
	hints := slices.Equal(a.HintTargetNodes, b.HintTargetNodes)
	a.HintTargetNodes, b.HintTargetNodes = nil, nil
	return hints && a.Policy == b.Policy && a.Workload == b.Workload && a.Component == b.Component &&
		a.Instance == b.Instance && a.Mode == b.Mode && a.Reason == b.Reason && a.FromNode == b.FromNode &&
		a.AdvisoryReason == b.AdvisoryReason && a.SurgeShaped == b.SurgeShaped &&
		a.FootprintGPUs == b.FootprintGPUs && a.Score == b.Score && a.Executable == b.Executable
}

func TestEvaluateNamesDifferentNodesForMovesIntoOneDomain(t *testing.T) {
	snap := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/first", "a-0").
		instance("prod/second", "b-0").
		occupant("c-0", 0).occupant("c-1", 0).
		build()
	cfg := testConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}

	got := (&Policy{}).Evaluate(snap, cfg)
	if len(got) != 2 {
		t.Fatalf("Evaluate = %+v, want two moves into domain c", got)
	}
	first, second := got[0], got[1]
	if first.Workload.Name != "first" || !slices.Equal(first.HintTargetNodes, []string{"c-2"}) || first.Score != 0 ||
		second.Workload.Name != "second" || !slices.Equal(second.HintTargetNodes, []string{"c-3"}) || second.Score != -1 {
		t.Fatalf("moves = %s to %v (score %v), %s to %v (score %v); want first to [c-2] then second to [c-3]",
			first.Workload.Name, first.HintTargetNodes, first.Score, second.Workload.Name, second.HintTargetNodes, second.Score)
	}
}

func TestEvaluateGivesTheMovesOfOneStepOneScore(t *testing.T) {
	// Domain a needs both of its Instances gone to take a gang of 4.
	snap := newCluster().domain("a", 4).domain("b", 4).
		instance("prod/first", "a-0").
		instance("prod/second", "a-1").
		occupant("b-0", 0).occupant("b-1", 0).
		build()
	cfg := testConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}

	got := (&Policy{}).Evaluate(snap, cfg)
	if len(got) != 2 || got[0].Score != 0 || got[1].Score != 0 {
		t.Fatalf("Evaluate = %+v, want two moves with score 0", got)
	}
}

func TestEvaluateNamesTheFirstNodeAGangLeaves(t *testing.T) {
	snap := newCluster().domain("a", 4).domain("b", 4).
		instance("prod/gang", "a-1", "a-0").
		occupant("b-0", 0).occupant("b-1", 0).
		build()
	cfg := testConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}

	if got := (&Policy{}).Evaluate(snap, cfg); len(got) != 1 || got[0].FromNode != "a-0" {
		t.Fatalf("Evaluate = %+v, want the gang's move reported from a-0", got)
	}
}

func TestEvaluatePlansEachHardwarePoolOnItsOwn(t *testing.T) {
	c := newCluster()
	for _, pool := range []string{"z100", "a100"} {
		for _, node := range []string{"x-0", "x-1", "y-0", "y-1"} {
			c.b.WithNode(pool+"-"+node, pool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1]}))
		}
		c.instance("prod/"+pool, pool+"-x-0").occupant(pool+"-y-0", 0)
	}
	cfg := testConfig()
	d := &cfg.Policies.DomainDefragmentation
	d.GangSizes, d.MaxMoves = []int{2}, 1

	got := (&Policy{}).Evaluate(c.build(), cfg)
	if len(got) != 2 || got[0].Workload.Name != "a100" || !slices.Equal(got[0].HintTargetNodes, []string{"a100-y-1"}) ||
		got[1].Workload.Name != "z100" || !slices.Equal(got[1].HintTargetNodes, []string{"z100-y-1"}) {
		t.Fatalf("Evaluate = %+v, want one move inside each pool, a100 first", got)
	}
}

func TestEvaluateNamesAtMostThreeNodesOfTheDestination(t *testing.T) {
	snap := newCluster().domain("a", 8).domain("b", 8).
		instance("prod/gang", "a-0", "a-1", "a-2", "a-3").
		occupant("b-0", 0).occupant("b-1", 0).occupant("b-2", 0).occupant("b-3", 0).
		build()
	cfg := testConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{8}

	got := (&Policy{}).Evaluate(snap, cfg)
	if len(got) != 1 || !slices.Equal(got[0].HintTargetNodes, []string{"b-4", "b-5", "b-6"}) || got[0].FootprintGPUs != 4*nodeGPUs {
		t.Fatalf("Evaluate = %+v, want the gang of 4 moved to b with its first three free nodes named", got)
	}
}

func TestEvaluateMakesRoomForTheLargestGangFirst(t *testing.T) {
	// One move frees a gang of 2 in domain a, or a gang of 4 in domain b.
	snap := newCluster().domain("a", 2).domain("b", 4).domain("c", 4).
		instance("prod/in-a", "a-0").
		instance("prod/in-b", "b-0").
		occupant("c-0", 0).occupant("c-1", 0).occupant("c-2", 0).
		build()
	cfg := testConfig()
	d := &cfg.Policies.DomainDefragmentation
	d.GangSizes, d.MaxMoves = []int{2, 4}, 1

	got := (&Policy{}).Evaluate(snap, cfg)
	if len(got) != 1 || got[0].Workload.Name != "in-b" {
		t.Fatalf("Evaluate = %+v, want the one move out of domain b, whatever the order of gangSizes", got)
	}
}

func TestEvaluateStopsAtItsLimits(t *testing.T) {
	// Two Instances of one workload each keep a domain of 4 from taking a
	// gang of 4. Domain c has room for both.
	snap := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/svc", "a-0").
		instance("prod/svc", "b-0").
		occupant("c-0", 0).occupant("c-1", 0).
		build()
	for name, tc := range map[string]struct {
		moves, perWorkload, want int
	}{
		"one Instance of a workload by default":     {10, 1, 1},
		"as many as the per-workload limit allows":  {10, 2, 2},
		"no more than the plan's limit in one pool": {1, 2, 1},
	} {
		cfg := testConfig()
		d := &cfg.Policies.DomainDefragmentation
		d.GangSizes, d.MaxMoves, d.MaxMovesPerWorkload = []int{4}, tc.moves, tc.perWorkload
		if got := (&Policy{}).Evaluate(snap, cfg); len(got) != tc.want {
			t.Errorf("%s: %d moves, want %d", name, len(got), tc.want)
		}
	}
}

func TestEvaluateIsOffByDefault(t *testing.T) {
	cfg := testConfig()
	off := false
	cfg.Policies.DomainDefragmentation.Enabled = &off
	if got := (&Policy{}).Evaluate(blockedPool(), cfg); got != nil {
		t.Fatalf("Evaluate of a disabled policy = %+v, want nothing", got)
	}
}
