package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// refusingAdmission refuses every owner patch, as an older consumer's
// validating webhook refuses a request schema it does not know.
type refusingAdmission struct {
	client.Client
	refusals int
}

func (c *refusingAdmission) Patch(_ context.Context, o client.Object, _ client.Patch, _ ...client.PatchOption) error {
	c.refusals++
	return apierrors.NewForbidden(schema.GroupResource{Group: "ome.io", Resource: "inferenceservices"}, o.GetName(), errors.New("admission webhook denied the request"))
}

// TestARefusedRequestIsAFailedMove: the API server's admission refuses every
// request. Each refusal ends its request as failed at once, counts one failure
// toward the breaker of its kind and backs its kind off; it charges nothing,
// takes no hourly slot and holds no workload off. The fourth opens the
// breaker, which holds the next move.
func TestARefusedRequestIsAFailedMove(t *testing.T) {
	for _, domain := range []bool{true, false} {
		t.Run(fmt.Sprintf("domain=%t", domain), func(t *testing.T) {
			f := newDomainCase(t, "b")
			moves := f.moves
			if !domain {
				f.d.Simulator = feasibleSimulator(nil)
				moves = evacuationsOf(f.moves, policy.ReasonNodeMaintenance)
			}
			// The cooldowns would space the refusals further. A request that
			// was never stored takes no slot of an hourly cap of one.
			f.cfg.PerWorkloadCooldownMinutes, f.cfg.PerNodeCooldownMinutes = 1, 1
			f.cfg.MaxMigrationsPerHour, f.cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 1, 1
			admission := &refusingAdmission{Client: f.cl}
			f.d.Client = admission
			var wantDomain, wantOther []bool
			if domain {
				wantDomain = []bool{false}
			} else {
				wantOther = []bool{false}
			}
			got := decisionFor(t, f.runPlanAt(t, 0, moves[0]), "prod/a")
			if got.DispatchStatus != dispatchFailed {
				t.Fatalf("refused move = %+v, want failed", got)
			}
			if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchFailed || e.Reason != reasonRequestRefused {
				t.Fatalf("entry = %+v, want failed %s", e, reasonRequestRefused)
			}
			assertBreakerOutcomes(t, f.leader.Ledger, wantDomain, wantOther)
			if got := decisionFor(t, f.runPlanAt(t, time.Minute, moves[1]), "prod/b"); got.DispatchReason != "FailureBackoff" || admission.refusals != 1 {
				t.Fatalf("next move during the backoff: %+v refusals=%d, want withheld FailureBackoff", got, admission.refusals)
			}
			for _, at := range []time.Duration{11, 23, 35} {
				f.runPlanAt(t, at*time.Minute, moves[0])
			}
			got = decisionFor(t, f.runPlanAt(t, 47*time.Minute, moves[1]), "prod/b")
			if admission.refusals != 4 || got.Reason != RejectCircuitBreakerOpen {
				t.Fatalf("after %d refusals the next move is %+v, want the fourth to open the breaker", admission.refusals, got)
			}
			if len(requestsOn(t, f.cl.Client, "a")) != 0 || len(f.leader.Ledger.BeneficiaryMoves(f.now)) != 0 {
				t.Fatalf("requests %v, beneficiary counts %v; want nothing stored and nothing charged", requestsOn(t, f.cl.Client, "a"), f.leader.Ledger.BeneficiaryMoves(f.now))
			}
		})
	}
}

// TestARefusalHoldsTheDomainMovesBehindIt: two domain moves are planned in
// one pass and admission refuses the first. The second is not written: its
// kind is backing off.
func TestARefusalHoldsTheDomainMovesBehindIt(t *testing.T) {
	f := newDomainCase(t, "b")
	admission := &refusingAdmission{Client: f.cl}
	f.d.Client = admission
	decisions := f.runPlanAt(t, 0, f.moves[0], f.moves[1])
	if first := decisionFor(t, decisions, "prod/a"); first.DispatchStatus != "failed" {
		t.Fatalf("first move: %+v, want it refused", first)
	}
	if got := decisionFor(t, decisions, "prod/b"); got.DispatchReason != "FailureBackoff" || admission.refusals != 1 {
		t.Fatalf("second move: %+v after %d refusals, want it withheld FailureBackoff", got, admission.refusals)
	}
}

// TestABreakerTripWhoseReplyWasLostIsKept: three evacuations failed. Admission
// refuses a fourth, and the journal write that counts it and opens the
// evacuations' breaker commits while its reply is lost, so the leader's own
// count stays at three. In the same pass the domain lane writes an outcome
// with both breakers: a domain move that ended, or one that admission
// refuses too. That write keeps the breaker the journal holds: a new leader
// finds it open.
func TestABreakerTripWhoseReplyWasLostIsKept(t *testing.T) {
	for _, domainOutcome := range []string{"a domain move ended", "a domain move is refused"} {
		t.Run(domainOutcome, func(t *testing.T) {
			f := newDomainCase(t, "b")
			f.d.Simulator = feasibleSimulator(nil)
			evacuation := evacuationOf(f.moves[0], policy.ReasonNodeMaintenance)
			planned := []policy.Candidate{evacuation, f.moves[1]}
			if domainOutcome == "a domain move ended" {
				f.runPlanAt(t, 0, f.moves[1])
				setReplacementPhase(t, f.cl.Client, "b", onlyJournalEntry(t, f.cl.Client), v1beta1.MigrationPhaseCompleted, f.now.Add(time.Second))
				planned = planned[:1]
			}
			ctx := context.Background()
			cm, j, err := loadDispatchJournal(ctx, f.cl.Client, "ome")
			if err != nil {
				t.Fatal(err)
			}
			if err := saveDispatchJournalWithBreakers(ctx, f.cl.Client, cm, j, breakerState{outcomes: []bool{false, false, false}}, breakerState{}); err != nil {
				t.Fatal(err)
			}
			lost := false
			writer := interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if err := c.Update(ctx, obj, opts...); err != nil {
						return err
					}
					if cp, ok := checkpointedBreaker(journalConfigMap(t, c), dispatchBreakerAnnotation); ok && !lost && cp.til.Equal(f.now.Add(breakerPause)) {
						lost = true
						return errors.New("the reply was lost")
					}
					return nil
				},
			})
			f.d.Client = &refusingAdmission{Client: writer}
			decisions := f.runPlanAt(t, time.Minute, planned...)
			if refused := decisionFor(t, decisions, "prod/a"); !lost || refused.DispatchReason != reasonRequestRefused {
				t.Fatalf("refused evacuation %+v, reply lost: %t; want the breaker's write committed and its reply lost", refused, lost)
			}
			counted := 0
			for _, rec := range loadedJournal(t, f.cl.Client).records.Requests {
				if rec.Counted {
					counted++
				}
			}
			if counted != 2 {
				t.Fatalf("%d outcomes counted, want the evacuation's and the domain move's", counted)
			}
			f.d.Client = f.cl
			f.leader = &Arbiter{Ledger: NewLedger()}
			next := decisionFor(t, f.runPlanAt(t, 10*time.Minute, evacuation), "prod/a")
			if next.Reason != RejectCircuitBreakerOpen || len(requestsOn(t, f.cl.Client, "a")) != 0 {
				t.Fatalf("a new leader nine minutes after the breaker opened: %+v, want %s and no write", next, RejectCircuitBreakerOpen)
			}
		})
	}
}
