package domaindefrag

import (
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// advised returns the moves the plan reports, as "workload from>hints score".
func advised(cands []policy.Candidate) []string {
	var out []string
	for _, c := range cands {
		if !c.Executable {
			out = append(out, fmt.Sprintf("%s %s>%v score %v", c.Workload.Name, c.FromNode, c.HintTargetNodes, c.Score))
		}
	}
	return out
}

func TestEvaluateReportsThePlannedMove(t *testing.T) {
	got := (&Policy{}).Evaluate(blocked().build(), testConfig())
	want := []policy.Candidate{{
		Policy:          PolicyName,
		Workload:        prod("small"),
		Component:       v1beta1.EngineComponent,
		Mode:            constants.OMENative,
		Reason:          policy.ReasonDomainFragmentation,
		FromNode:        "a-0",
		HintTargetNodes: []string{"b-2"},
		AdvisoryReason:  policy.AdvisoryDomainMovePlanned,
		SurgeShaped:     true,
		FootprintGPUs:   nodeGPUs,
	}}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("Evaluate (-want +got):\n%s", diff)
	}
	if math.Signbit(got[0].Score) {
		t.Errorf("score is -0, want 0")
	}
}

func TestEvaluateNamesDifferentNodesForMovesIntoOneDomain(t *testing.T) {
	snap := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/first", "a-0").
		instance("prod/second", "b-0").
		occupant("c-0").occupant("c-1").
		build()
	want := []string{"first a-0>[c-2] score 0", "second b-0>[c-3] score -1"}
	if got := advised((&Policy{}).Evaluate(snap, testConfig(4))); !slices.Equal(got, want) {
		t.Fatalf("Evaluate reports %v, want %v", got, want)
	}
}

func TestEvaluateGivesTheMovesOfOneStepOneScore(t *testing.T) {
	// Domain a needs both of its Instances gone to take a gang of 4.
	snap := newCluster().domain("a", 4).domain("b", 4).
		instance("prod/first", "a-0").
		instance("prod/second", "a-1").
		occupant("b-0").occupant("b-1").
		build()
	want := []string{"first a-0>[b-2] score 0", "second a-1>[b-3] score 0"}
	if got := advised((&Policy{}).Evaluate(snap, testConfig(4))); !slices.Equal(got, want) {
		t.Fatalf("Evaluate reports %v, want %v", got, want)
	}
}

func TestEvaluateNamesTheFirstNodeAGangLeaves(t *testing.T) {
	snap := newCluster().domain("a", 4).domain("b", 4).
		instance("prod/gang", "a-1", "a-0").
		occupant("b-0").occupant("b-1").
		build()
	want := []string{"gang a-0>[b-2 b-3] score 0"}
	if got := advised((&Policy{}).Evaluate(snap, testConfig(4))); !slices.Equal(got, want) {
		t.Fatalf("Evaluate reports %v, want %v", got, want)
	}
}

func TestEvaluatePlansEachHardwarePoolOnItsOwn(t *testing.T) {
	c := newCluster()
	for _, pool := range []string{"z100", "a100"} {
		for _, node := range []string{"x-0", "x-1", "y-0", "y-1"} {
			c.b.WithNode(pool+"-"+node, pool, nodeGPUs, testutil.NodeLabels(map[string]string{domainLabel: node[:1]}))
		}
		c.instance("prod/"+pool, pool+"-x-0").occupant(pool + "-y-0")
	}
	cfg := testConfig(2)
	cfg.Policies.DomainDefragmentation.MaxMoves = 1

	want := []string{"a100 a100-x-0>[a100-y-1] score 0", "z100 z100-x-0>[z100-y-1] score 0"}
	if got := advised((&Policy{}).Evaluate(c.build(), cfg)); !slices.Equal(got, want) {
		t.Fatalf("Evaluate reports %v, want %v", got, want)
	}
}

func TestEvaluateNamesAtMostThreeNodesOfTheDestination(t *testing.T) {
	snap := newCluster().domain("a", 8).domain("b", 8).
		instance("prod/gang", "a-0", "a-1", "a-2", "a-3").
		occupant("b-0").occupant("b-1").occupant("b-2").occupant("b-3").
		build()

	got := (&Policy{}).Evaluate(snap, testConfig(8))
	want := []string{"gang a-0>[b-4 b-5 b-6] score 0"}
	if moves := advised(got); !slices.Equal(moves, want) {
		t.Fatalf("Evaluate reports %v, want %v", moves, want)
	}
	if got[0].FootprintGPUs != 4*nodeGPUs {
		t.Errorf("FootprintGPUs = %d, want %d", got[0].FootprintGPUs, 4*nodeGPUs)
	}
}

func TestEvaluateMakesRoomForTheLargestGangFirst(t *testing.T) {
	// One move frees a gang of 2 in domain a, or a gang of 4 in domain b.
	snap := newCluster().domain("a", 2).domain("b", 4).domain("c", 4).
		instance("prod/in-a", "a-0").
		instance("prod/in-b", "b-0").
		occupant("c-0").occupant("c-1").occupant("c-2").
		build()
	cfg := testConfig(2, 4)
	cfg.Policies.DomainDefragmentation.MaxMoves = 1

	want := []string{"in-b b-0>[c-3] score 0"}
	if got := advised((&Policy{}).Evaluate(snap, cfg)); !slices.Equal(got, want) {
		t.Fatalf("Evaluate reports %v, want %v", got, want)
	}
}

func TestEvaluateStopsAtItsLimits(t *testing.T) {
	// Two Instances of one workload each keep a domain of 4 from taking a
	// gang of 4. Domain c has room for both.
	snap := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/svc", "a-0").
		instance("prod/svc", "b-0").
		occupant("c-0").occupant("c-1").
		build()
	for name, tc := range map[string]struct {
		moves, perWorkload, want int
	}{
		"one Instance of a workload by default":     {10, 1, 1},
		"as many as the per-workload limit allows":  {10, 2, 2},
		"no more than the plan's limit in one pool": {1, 2, 1},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(4)
			d := &cfg.Policies.DomainDefragmentation
			d.MaxMoves, d.MaxMovesPerWorkload = tc.moves, tc.perWorkload
			if got := (&Policy{}).Evaluate(snap, cfg); len(got) != tc.want {
				t.Errorf("%d moves, want %d", len(got), tc.want)
			}
		})
	}
}

func TestEvaluateIsOffByDefault(t *testing.T) {
	if got := (&Policy{}).Evaluate(blocked().build(), config.Default()); got != nil {
		t.Fatalf("Evaluate = %+v, want nothing", got)
	}
}
