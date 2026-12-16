package domaindefrag

import (
	"fmt"
	"math/rand"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestRandomPoolsKeepTheInvariants(t *testing.T) {
	runs := 3000
	if testing.Short() {
		runs = 200
	}
	if v, err := strconv.Atoi(os.Getenv("RANDOM_POOLS")); err == nil {
		runs = v
	}
	cfg := requestConfig()
	d := &cfg.Policies.DomainDefragmentation
	d.GangSizes = []int{8, 4, 2}
	asks, pools, both := 0, 0, 0
	for seed := 0; seed < runs; seed++ {
		r := rand.New(rand.NewSource(int64(seed)))
		c := newCluster()
		var workloads []string
		for i := 0; i < 3+r.Intn(8); i++ {
			name := fmt.Sprintf("d%02d", i)
			nodes := 4 + r.Intn(7)
			c.domain(name, nodes)
			for n := 0; n < nodes; {
				switch k := r.Intn(10); {
				case k < 4:
					n++
				case k < 7:
					w := fmt.Sprintf("prod/w%d", r.Intn(12))
					c.instance(w, fmt.Sprintf("%s-%d", name, n))
					workloads = append(workloads, w)
					n++
				case k < 8 && n+1 < nodes:
					w := fmt.Sprintf("prod/p%d", len(workloads))
					c.instance(w, fmt.Sprintf("%s-%d", name, n), fmt.Sprintf("%s-%d", name, n+1))
					workloads = append(workloads, w)
					n += 2
				default:
					c.occupant(fmt.Sprintf("%s-%d", name, n), 100)
					n++
				}
			}
		}
		for _, w := range workloads {
			if r.Intn(8) == 0 {
				c.b.ConfigureWorkload(w, func(w *snapshot.Workload) {
					w.ActiveMigrations = []snapshot.InFlight{{UUID: "u", Component: v1beta1.EngineComponent, RequestedAt: testutil.ReferenceTime.Add(-10 * time.Second)}}
				})
			}
		}
		c.v2()
		for i := 0; i < r.Intn(4); i++ {
			c.waiting(fmt.Sprintf("g%d", i), []int{2, 4, 8}[r.Intn(3)])
		}
		snap := c.build()
		for i := range snap.WaitingGangs {
			snap.WaitingGangs[i].Since = snap.WaitingGangs[i].Since.Add(-time.Duration(r.Intn(600)) * time.Second)
		}
		layout := buildLayouts(snap, cfg)[testPool]
		got := (&Policy{}).Evaluate(snap, cfg)
		again := (&Policy{}).Evaluate(snap, cfg)
		pools++

		into, owners, units, from := map[string]int{}, map[types.NamespacedName]int{}, map[string]bool{}, map[string]bool{}
		gangFrom := map[string]string{}
		var requests int
		for i, cand := range got {
			if len(again) != len(got) || !reflect.DeepEqual(cand, again[i]) {
				t.Fatalf("seed %d: two evaluations of one snapshot differ: %+v and %+v", seed, cand, again[i])
			}
			if !cand.Executable {
				continue
			}
			requests++
			to := cand.RequiredTarget.Values[0]
			w := snap.Workloads[cand.Workload]
			inst := w.Components[cand.Component].Instances[cand.Instance]
			size := len(inst.NodesSet)
			key := fmt.Sprintf("%s/%s/%d", cand.Workload, cand.Component, cand.Instance)
			into[to] += size
			owners[cand.Workload]++
			source := snap.Nodes[cand.FromNode].Labels[domainLabel]
			from[source] = true
			switch {
			case units[key]:
				t.Errorf("seed %d: %s is asked to move twice", seed, key)
			case len(w.ActiveMigrations) > 0:
				t.Errorf("seed %d: %s is asked to move while its workload migrates", seed, key)
			case layout.leaving[to] > 0:
				t.Errorf("seed %d: %s is asked to move into %s, which is being emptied", seed, key, to)
			case cand.Nodes != size:
				t.Errorf("seed %d: %s of %d nodes claims %d nodes of its target", seed, key, size, cand.Nodes)
			}
			units[key] = true
			gang := cand.Beneficiary[:len(cand.Beneficiary)-len("@"+source)]
			if cand.Beneficiary != gang+"@"+source {
				t.Errorf("seed %d: beneficiary %q does not name the source domain %s", seed, cand.Beneficiary, source)
			}
			if other, ok := gangFrom[gang]; ok && other != source {
				t.Errorf("seed %d: gang %s is given two domains in one pass, %s and %s", seed, gang, other, source)
			}
			gangFrom[gang] = source
			waits := false
			for _, g := range snap.WaitingGangs {
				waits = waits || g.Key == gang
			}
			if !waits {
				t.Errorf("seed %d: a move is asked for %q, which does not wait", seed, gang)
			}
		}
		asks += requests
		for to, nodes := range into {
			if nodes > layout.domains[to].Free {
				t.Errorf("seed %d: %d nodes are asked to move into %s, which has %d free", seed, nodes, to, layout.domains[to].Free)
			}
			if from[to] {
				both++
				if both == 1 {
					t.Logf("seed %d: work is asked to move into %s and out of it: %v; free nodes per domain: %v", seed, to, asked(got), freeOf(layout))
				}
			}
		}
		for w, n := range owners {
			if n > d.MaxMovesPerWorkload {
				t.Errorf("seed %d: %d Instances of %s are asked to move, the limit is %d", seed, n, w, d.MaxMovesPerWorkload)
			}
		}
		if requests > d.MaxMoves {
			t.Errorf("seed %d: %d moves are asked for, the limit is %d", seed, requests, d.MaxMoves)
		}
		if len(gangFrom) > len(snap.WaitingGangs) {
			t.Errorf("seed %d: %d gangs are served, %d wait", seed, len(gangFrom), len(snap.WaitingGangs))
		}
		if t.Failed() {
			t.FailNow()
		}
	}
	t.Logf("%d pools, %d moves asked for", pools, asks)
	if both > 0 {
		t.Errorf("in %d of %d pools, work is asked to move into a domain and out of it in one pass", both, pools)
	}
}

func freeOf(l *layout) map[string]int {
	free := map[string]int{}
	for name, domain := range l.domains {
		free[name] = domain.Free
	}
	return free
}
