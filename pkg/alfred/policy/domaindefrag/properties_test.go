package domaindefrag

import (
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// TestRequestsHoldTheirRulesOnRandomPools evaluates pools drawn from fixed
// seeds. Two evaluations of one snapshot agree, and the moves Alfred asks
// for hold the rules that checkRequests lists.
func TestRequestsHoldTheirRulesOnRandomPools(t *testing.T) {
	const pools = 3000
	cfg := requestConfig(8, 4, 2)
	asked := 0
	for seed := range pools {
		snap := randomPool(rand.New(rand.NewSource(int64(seed))))
		got := (&Policy{}).Evaluate(snap, cfg)
		if again := (&Policy{}).Evaluate(snap, cfg); !reflect.DeepEqual(got, again) {
			t.Fatalf("seed %d: two evaluations of one snapshot differ: %+v and %+v", seed, got, again)
		}
		asked += checkRequests(t, seed, snap, cfg, got)
	}
	if asked < pools/10 {
		t.Fatalf("%d moves asked for in %d pools, so the rules were hardly exercised", asked, pools)
	}
}

// randomPool draws 3 to 10 domains of 4 to 10 nodes. A node is free, holds a
// single Instance of one of twelve workloads, holds half of a gang of 2, or
// holds a pod outside OME. One Instance in eight migrates. Up to three gangs
// of 2, 4 or 8 nodes wait, for one to eleven minutes.
func randomPool(r *rand.Rand) *snapshot.ClusterSnapshot {
	c := newCluster().requestable()
	var workloads []string
	for d := range 3 + r.Intn(8) {
		domain := fmt.Sprintf("d%02d", d)
		nodes := 4 + r.Intn(7)
		c.domain(domain, nodes)
		for n := 0; n < nodes; n++ {
			node := fmt.Sprintf("%s-%d", domain, n)
			switch k := r.Intn(10); {
			case k < 4:
			case k < 7:
				workloads = append(workloads, fmt.Sprintf("prod/w%d", r.Intn(12)))
				c.instance(workloads[len(workloads)-1], node)
			case k < 8 && n+1 < nodes:
				workloads = append(workloads, fmt.Sprintf("prod/p%d", len(workloads)))
				n++
				c.instance(workloads[len(workloads)-1], node, fmt.Sprintf("%s-%d", domain, n))
			default:
				c.occupant(node)
			}
		}
	}
	for _, workload := range workloads {
		if r.Intn(8) == 0 {
			c.migrating(workload)
		}
	}
	for g := range r.Intn(4) {
		wait := time.Minute + time.Duration(r.Intn(600))*time.Second
		c.waiting(fmt.Sprintf("g%d", g), []int{2, 4, 8}[r.Intn(3)], waited(wait))
	}
	return c.build()
}

// checkRequests checks the moves Alfred asks for, and returns their number:
//   - an Instance is asked to move once, while its workload does not migrate,
//     and claims as many nodes of its target as it holds;
//   - a move is for a gang that waits, and names the domain it leaves;
//   - a gang is given one domain;
//   - the moves into a domain fit its free nodes, and no work is leaving it;
//   - no domain takes work and gives work;
//   - the moves stay within MaxMoves and MaxMovesPerWorkload.
func checkRequests(
	t *testing.T, seed int, snap *snapshot.ClusterSnapshot, cfg *config.Config, cands []policy.Candidate,
) int {
	t.Helper()
	d := &cfg.Policies.DomainDefragmentation
	layout := poolLayout(snap, cfg)
	waits := map[string]bool{}
	for _, g := range snap.WaitingGangs {
		waits[g.Key] = true
	}
	moved, perWorkload := map[string]bool{}, map[types.NamespacedName]int{}
	given := map[string]string{}
	into, gives := map[string]int{}, map[string]bool{}
	requests := 0
	for _, c := range cands {
		if !c.Executable {
			continue
		}
		requests++
		w := snap.Workloads[c.Workload]
		unit := fmt.Sprintf("%s/%s/%d", c.Workload, c.Component, c.Instance)
		size := len(w.Components[c.Component].Instances[c.Instance].NodesSet)
		from, to := snap.Nodes[c.FromNode].Labels[domainLabel], c.RequiredTarget.Values[0]

		if moved[unit] {
			t.Fatalf("seed %d: %s is asked to move twice", seed, unit)
		}
		if len(w.ActiveMigrations) > 0 {
			t.Fatalf("seed %d: %s is asked to move while its workload migrates", seed, unit)
		}
		if c.Nodes != size {
			t.Fatalf("seed %d: %s of %d nodes claims %d nodes of its target", seed, unit, size, c.Nodes)
		}
		gang, ok := strings.CutSuffix(c.Beneficiary, "@"+from)
		if !ok || !waits[gang] {
			t.Fatalf("seed %d: beneficiary %q of a move out of %s; want a waiting gang and that domain",
				seed, c.Beneficiary, from)
		}
		if other, ok := given[gang]; ok && other != from {
			t.Fatalf("seed %d: gang %s is given two domains in one pass, %s and %s", seed, gang, other, from)
		}
		if layout.leaving[to] > 0 {
			t.Fatalf("seed %d: %s is asked to move into %s, which is being emptied", seed, unit, to)
		}
		moved[unit], given[gang], gives[from] = true, from, true
		into[to] += size
		perWorkload[c.Workload]++
	}
	for to, nodes := range into {
		if free := layout.domains[to].Free; nodes > free {
			t.Fatalf("seed %d: %d nodes are asked to move into %s, which has %d free", seed, nodes, to, free)
		}
		if gives[to] {
			t.Fatalf("seed %d: work is asked to move into %s and out of it", seed, to)
		}
	}
	for workload, moves := range perWorkload {
		if moves > d.MaxMovesPerWorkload {
			t.Fatalf("seed %d: %d Instances of %s asked to move, limit %d",
				seed, moves, workload, d.MaxMovesPerWorkload)
		}
	}
	if requests > d.MaxMoves {
		t.Fatalf("seed %d: %d moves are asked for, the limit is %d", seed, requests, d.MaxMoves)
	}
	return requests
}
