package engine

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// TestASlowDomainReadLeavesTheEvacuationItsDeadline: every read of prod/a,
// whose domain move is pending, hangs until the pass's deadline. An
// unrelated health evacuation of prod/b is still submitted in that pass, and
// the domain move keeps its slot.
func TestASlowDomainReadLeavesTheEvacuationItsDeadline(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	now = testNow.Add(time.Minute)
	evacuation := evacuations(d, moves)[1]
	evacuation.Reason = policy.ReasonNodeUnhealthy
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{evacuation}}}
	observed, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
		if _, ok := o.(*v1beta1.InferenceService); ok && k.Name == "a" {
			<-ctx.Done()
			return ctx.Err()
		}
		return c.Get(ctx, k, o, opts...)
	}})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, ds := d.Execute(ctx, observed, []policy.Candidate{evacuation}, cfg, a)
	if got := decisionFor(t, ds, "prod/b"); got.DispatchStatus != "submitted" {
		t.Fatalf("evacuation: %+v, want submitted", got)
	}
	j := loadedJournal(t, cl.Client)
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
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b", "c")
	now := testNow
	d.Now = func() time.Time { return now }
	cm, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	if err := saveDispatchJournalWithBreakers(context.Background(), cl.Client, cm, j, breakerState{}, breakerState{outcomes: []bool{false, false, false}}); err != nil {
		t.Fatal(err)
	}
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	id := onlyJournalEntry(t, cl.Client).UUID
	recordStatus(t, cl.Client, id, v1beta1.MigrationPhaseFailed, testNow.Add(time.Minute))
	removeRequest(t, cl.Client, "a", id)
	evacuation := evacuations(d, moves)[2]
	ds := clockedPass(t, d, cfg, a, &now, 2*time.Minute, evacuation, moves[1])
	if got := decisionFor(t, ds, "prod/c"); got.DispatchStatus != "submitted" {
		t.Fatalf("evacuation: %+v, want its row submitted", got)
	}
	if got := decisionFor(t, ds, "prod/b"); got.Admitted || got.Reason != RejectCircuitBreakerOpen {
		t.Fatalf("domain move: %+v, want it rejected %s", got, RejectCircuitBreakerOpen)
	}
}

// clusterWidePodLists runs during on every lossless list of all Pods.
func clusterWidePodLists(cl client.WithWatch, during func(context.Context)) client.Reader {
	return interceptor.NewClient(cl, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*corev1.PodList); ok && (&client.ListOptions{}).ApplyOptions(opts).LabelSelector == nil {
			during(ctx)
		}
		return c.List(ctx, list, opts...)
	}})
}

// TestASlowEvacuationLeavesTheDomainLaneItsShare: an evacuation's read of
// every Pod hangs until its lane's share of the pass is spent. The domain
// move behind it is still submitted in that pass.
func TestASlowEvacuationLeavesTheDomainLaneItsShare(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
	evacuation := evacuations(d, moves)[0]
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{evacuation, moves[1]}}}
	observed, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	d.CacheReader = cl.Client
	d.Reader = clusterWidePodLists(cl.Client.(client.WithWatch), func(ctx context.Context) { <-ctx.Done() })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, ds := d.Execute(ctx, observed, []policy.Candidate{moves[1], evacuation}, cfg, a)
	if got := decisionFor(t, ds, "prod/a"); got.DispatchStatus == "submitted" {
		t.Fatalf("evacuation: %+v, want it withheld by its read", got)
	}
	if got := decisionFor(t, ds, "prod/b"); got.DispatchStatus != "submitted" {
		t.Fatalf("domain move behind the slow evacuation: %+v, want submitted", got)
	}
}

// TestAnEvacuationWithoutASimulatorReadsNothingClusterWide: with no
// simulation worker an evacuation is withheld before it reads every Pod.
func TestAnEvacuationWithoutASimulatorReadsNothingClusterWide(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	evacuation := evacuations(d, moves)[0]
	d.Simulator = nil
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{evacuation}}}
	observed, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	wide := 0
	d.Reader = clusterWidePodLists(cl.Client.(client.WithWatch), func(context.Context) { wide++ })
	_, ds := d.Execute(context.Background(), observed, []policy.Candidate{evacuation}, cfg, a)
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
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			now := testNow
			d.Now = func() time.Time { return now }
			cl.failJournalAt = cl.journalWrites + 2
			clockedPass(t, d, cfg, a, &now, 0, moves[0])
			cl.failJournalAt = 0
			if e := onlyJournalEntry(t, cl.Client); e.LastAttempt != nil || e.Phase != dispatchPrepared {
				t.Fatalf("fixture: %+v, want A's domain request journaled and never written", e)
			}
			evs := evacuations(d, moves)
			for i := range evs {
				evs[i].Reason = policy.ReasonNodeUnhealthy
			}
			var target corev1.Node
			getObject(t, cl.Client, "", "target", &target)
			target.Name, target.UID, target.ResourceVersion = "target-a", "target-a", ""
			target.Labels["kubernetes.io/hostname"] = "target-a"
			createObject(t, cl.Client, &target)
			evs[0].HintTargetNodes, evs[0].PlacementTargetNodes = []string{"target-a"}, []string{"target-a"}
			evs[1].Score = evs[0].Score + 100
			if !tc.both {
				evs = evs[1:]
			}
			d.Policies = []policy.Policy{&stubPolicy{out: evs}}
			now = testNow.Add(time.Minute)
			observed, err := d.freshObservation(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if tc.slow {
				d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
					if _, ok := o.(*v1beta1.InferenceService); ok && k.Name == "a" {
						<-ctx.Done()
						return ctx.Err()
					}
					return c.Get(ctx, k, o, opts...)
				}})
			}
			deadline, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer cancel()
			a = &Arbiter{Ledger: NewLedger()}
			if _, err := d.LoadLedger(ctx, a.Ledger); err != nil {
				t.Fatal(err)
			}
			for _, dec := range d.admit(observed, evs, cfg, a) {
				if !dec.Admitted {
					t.Fatalf("fixture: %s not admitted: %s", dec.Candidate.Workload, dec.Reason)
				}
			}
			_, ds := d.Execute(deadline, observed, evs, cfg, a)
			if got := decisionFor(t, ds, "prod/b"); got.DispatchStatus != "submitted" {
				t.Fatalf("evacuation of B: %+v, want submitted", got)
			}
		})
	}
}
