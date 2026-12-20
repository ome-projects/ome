package engine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func stallOwner(cl client.WithWatch, name string, hit *atomic.Bool) client.Reader {
	return interceptor.NewClient(cl, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1beta1.InferenceService); ok && k.Name == name {
				hit.Store(true)
				<-ctx.Done()
				return ctx.Err()
			}
			return c.Get(ctx, k, obj, opts...)
		},
	})
}

// TestASlowDomainReadLeavesTheEvacuationItsDeadline: every read of prod/a,
// whose domain move is pending, hangs until the pass's deadline. An
// unrelated health evacuation of prod/b is still submitted in that pass, and
// the domain move keeps its slot.
func TestASlowDomainReadLeavesTheEvacuationItsDeadline(t *testing.T) {
	f := newDomainCase(t, "b")
	f.runPlanAt(t, 0, f.moves[0])
	f.now = testNow.Add(time.Minute)
	f.d.Simulator = feasibleSimulator(nil)
	evacuation := evacuationOf(f.moves[1], policy.ReasonNodeUnhealthy)
	f.d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{evacuation}}}
	observed := f.observe(t)
	var hit atomic.Bool
	f.d.Reader = stallOwner(f.cl.Client.(client.WithWatch), "a", &hit)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, ds := f.d.Execute(ctx, observed, []policy.Candidate{evacuation}, f.cfg, f.leader)
	if !hit.Load() {
		t.Fatal("owner read not reached")
	}
	if got := decisionFor(t, ds, "prod/b"); got.DispatchStatus != "submitted" {
		t.Fatalf("evacuation: %+v, want submitted", got)
	}
	j := loadedJournal(t, f.cl.Client)
	if len(j.Entries) != 2 || j.Entries[0].Phase != dispatchSubmitted {
		t.Fatalf("journal %+v, want the domain move still pending beside the evacuation", j.Entries)
	}
}

// TestDomainEntriesReadAfterTheEvacuationReadmitOnlyDomainMoves: a pending
// domain move of prod/a failed, the fourth failure of its kind. The pass
// submits an evacuation of prod/c first, then reads the failure, which trips
// the domain breaker: the domain move of prod/b is admitted afresh and
// rejected, and the evacuation's row stays submitted.
func TestDomainEntriesReadAfterTheEvacuationReadmitOnlyDomainMoves(t *testing.T) {
	f := newDomainCase(t, "b", "c")
	cm, j, err := loadDispatchJournal(context.Background(), f.cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	if err := saveDispatchJournalWithBreakers(context.Background(), f.cl.Client, cm, j, breakerState{}, breakerState{outcomes: []bool{false, false, false}}); err != nil {
		t.Fatal(err)
	}
	f.runPlanAt(t, 0, f.moves[0])
	id := onlyJournalEntry(t, f.cl.Client).UUID
	recordStatus(t, f.cl.Client, id, v1beta1.MigrationPhaseFailed, testNow.Add(time.Minute))
	removeRequest(t, f.cl.Client, "a", id)
	f.d.Simulator = feasibleSimulator(nil)
	evacuation := evacuationOf(f.moves[2], policy.ReasonNodeMaintenance)
	ds := f.runPlanAt(t, 2*time.Minute, evacuation, f.moves[1])
	if got := decisionFor(t, ds, "prod/c"); got.DispatchStatus != "submitted" {
		t.Fatalf("evacuation: %+v, want its row submitted", got)
	}
	if got := decisionFor(t, ds, "prod/b"); got.Admitted || got.Reason != RejectCircuitBreakerOpen {
		t.Fatalf("domain move: %+v, want it rejected %s", got, RejectCircuitBreakerOpen)
	}
}

// clusterWidePodLists runs during on every lossless list of all Pods.
func clusterWidePodLists(cl client.WithWatch, during func(context.Context) error) client.Reader {
	return interceptor.NewClient(cl, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*corev1.PodList); ok && (&client.ListOptions{}).ApplyOptions(opts).LabelSelector == nil {
			if err := during(ctx); err != nil {
				return err
			}
		}
		return c.List(ctx, list, opts...)
	}})
}

// TestASlowEvacuationLeavesTheDomainLaneItsShare: an evacuation's read of
// every Pod hangs until its lane's share of the pass is spent. The domain
// move behind it is still submitted in that pass.
func TestASlowEvacuationLeavesTheDomainLaneItsShare(t *testing.T) {
	f := newDomainCase(t, "b")
	f.d.Simulator = feasibleSimulator(nil)
	evacuation := evacuationOf(f.moves[0], policy.ReasonNodeMaintenance)
	f.d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{evacuation, f.moves[1]}}}
	observed := f.observe(t)
	f.d.CacheReader = f.cl.Client
	var hit atomic.Bool
	f.d.Reader = clusterWidePodLists(f.cl.Client.(client.WithWatch), func(ctx context.Context) error {
		if hit.CompareAndSwap(false, true) {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, ds := f.d.Execute(ctx, observed, []policy.Candidate{f.moves[1], evacuation}, f.cfg, f.leader)
	if !hit.Load() {
		t.Fatal("wide Pod list not reached")
	}
	if got := decisionFor(t, ds, "prod/a"); got.DispatchStatus != "withheld" || got.DispatchReason != "ObservationUnavailable" {
		t.Fatalf("evacuation: %+v, want withheld ObservationUnavailable", got)
	}
	if got := decisionFor(t, ds, "prod/b"); got.DispatchStatus != "submitted" {
		t.Fatalf("domain move behind the slow evacuation: %+v, want submitted", got)
	}
}

// TestAnEvacuationWithoutASimulatorReadsNothingClusterWide: with no
// simulation worker an evacuation is withheld before it reads every Pod.
func TestAnEvacuationWithoutASimulatorReadsNothingClusterWide(t *testing.T) {
	f := newDomainCase(t)
	evacuation := evacuationOf(f.moves[0], policy.ReasonNodeMaintenance)
	f.d.Simulator = nil
	f.d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{evacuation}}}
	observed := f.observe(t)
	wide := 0
	f.d.Reader = clusterWidePodLists(f.cl.Client.(client.WithWatch), func(context.Context) error {
		wide++
		return nil
	})
	_, ds := f.d.Execute(context.Background(), observed, []policy.Candidate{evacuation}, f.cfg, f.leader)
	if got := decisionFor(t, ds, "prod/a"); got.DispatchReason != "SimulationUnavailable" || wide != 0 {
		t.Fatalf("evacuation without a simulator: %+v after %d lists of every Pod, want withheld SimulationUnavailable and none", got, wide)
	}
}

// TestASlowDomainReadOfOneEvacuationLeavesTheOther: workload A has a domain
// request journaled and never written; evacuations of A and of B, B ranked
// higher, are both admitted, to different targets. Reading A's owner hangs
// until the deadline. B is submitted, alone or beside A, with A's read fast
// or slow: A's domain entry is not read before the evacuations go out.
func TestASlowDomainReadOfOneEvacuationLeavesTheOther(t *testing.T) {
	for _, tc := range []struct {
		name       string
		both, slow bool
	}{{"B alone, slow read", false, true}, {"A and B, fast read", true, false}, {"A and B, slow read", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newDomainCase(t, "b")
			f.cl.failAttemptWrite()
			f.runPlanAt(t, 0, f.moves[0])
			f.cl.clearFaults()
			if e := onlyJournalEntry(t, f.cl.Client); e.LastAttempt != nil || e.Phase != dispatchPrepared {
				t.Fatalf("fixture: %+v, want A's domain request journaled and never written", e)
			}
			f.d.Simulator = feasibleSimulator(nil)
			evs := evacuationsOf(f.moves, policy.ReasonNodeUnhealthy)
			var target corev1.Node
			getObject(t, f.cl.Client, "", "target", &target)
			target.Name, target.UID, target.ResourceVersion = "target-a", "target-a", ""
			target.Labels["kubernetes.io/hostname"] = "target-a"
			createObject(t, f.cl.Client, &target)
			evs[0].HintTargetNodes, evs[0].PlacementTargetNodes = []string{"target-a"}, []string{"target-a"}
			evs[1].Score = evs[0].Score + 100
			if !tc.both {
				evs = evs[1:]
			}
			f.d.Policies = []policy.Policy{&stubPolicy{out: evs}}
			f.now = testNow.Add(time.Minute)
			observed := f.observe(t)
			var hit atomic.Bool
			if tc.slow {
				f.d.Reader = stallOwner(f.cl.Client.(client.WithWatch), "a", &hit)
			}
			deadline, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer cancel()
			f.leader = &Arbiter{Ledger: NewLedger()}
			if _, err := f.d.LoadLedger(ctx, f.leader.Ledger); err != nil {
				t.Fatal(err)
			}
			admitted := f.d.admit(observed, evs, f.cfg, f.leader)
			if len(admitted) != len(evs) {
				t.Fatalf("fixture: decisions = %d, want %d", len(admitted), len(evs))
			}
			for _, ev := range evs {
				dec := decisionFor(t, admitted, ev.Workload.String())
				if !dec.Admitted {
					t.Fatalf("fixture: %s not admitted: %s", dec.Candidate.Workload, dec.Reason)
				}
			}
			_, ds := f.d.Execute(deadline, observed, evs, f.cfg, f.leader)
			if tc.slow && !hit.Load() {
				t.Fatal("owner read not reached")
			}
			if got := decisionFor(t, ds, "prod/b"); got.DispatchStatus != "submitted" {
				t.Fatalf("evacuation of B: %+v, want submitted", got)
			}
		})
	}
}
