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
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			if !domain {
				moves = evacuations(d, moves)
			}
			// The cooldowns would space the refusals further. A request that
			// was never stored takes no slot of an hourly cap of one.
			cfg.PerWorkloadCooldownMinutes, cfg.PerNodeCooldownMinutes = 1, 1
			cfg.MaxMigrationsPerHour, cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 1, 1
			admission := &refusingAdmission{Client: cl}
			d.Client = admission
			now := testNow
			d.Now = func() time.Time { return now }
			outcomes := func() []bool {
				if domain {
					return a.Ledger.domainBreaker.outcomes
				}
				return a.Ledger.outcomes
			}
			got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 0, moves[0]), "prod/a")
			if e := onlyJournalEntry(t, cl.Client); got.DispatchStatus != "failed" || e.Phase != dispatchFailed || e.Reason != reasonRequestRefused || fmt.Sprint(outcomes()) != "[false]" {
				t.Fatalf("refused move: %+v, entry %+v, outcomes %v; want it failed %s, one failure counted", got, e, outcomes(), reasonRequestRefused)
			}
			if got := decisionFor(t, clockedPass(t, d, cfg, a, &now, time.Minute, moves[1]), "prod/b"); got.DispatchReason != "FailureBackoff" || admission.refusals != 1 {
				t.Fatalf("next move during the backoff: %+v refusals=%d, want withheld FailureBackoff", got, admission.refusals)
			}
			for _, at := range []time.Duration{11, 23, 35} {
				clockedPass(t, d, cfg, a, &now, at*time.Minute, moves[0])
			}
			got = decisionFor(t, clockedPass(t, d, cfg, a, &now, 47*time.Minute, moves[1]), "prod/b")
			if admission.refusals != 4 || got.Reason != RejectCircuitBreakerOpen {
				t.Fatalf("after %d refusals the next move is %+v, want the fourth to open the breaker", admission.refusals, got)
			}
			if len(requestsOn(t, cl.Client, "a")) != 0 || len(a.Ledger.BeneficiaryMoves(now)) != 0 {
				t.Fatalf("requests %v, beneficiary counts %v; want nothing stored and nothing charged", requestsOn(t, cl.Client, "a"), a.Ledger.BeneficiaryMoves(now))
			}
		})
	}
}

// TestARefusalHoldsTheDomainMovesBehindIt: two domain moves are planned in
// one pass and admission refuses the first. The second is not written: its
// kind is backing off.
func TestARefusalHoldsTheDomainMovesBehindIt(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
	admission := &refusingAdmission{Client: cl}
	d.Client = admission
	now := testNow
	d.Now = func() time.Time { return now }
	decisions := clockedPass(t, d, cfg, a, &now, 0, moves[0], moves[1])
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
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			now := testNow
			d.Now = func() time.Time { return now }
			evacuation := evacuations(d, moves)[0]
			planned := []policy.Candidate{evacuation, moves[1]}
			if domainOutcome == "a domain move ended" {
				clockedPass(t, d, cfg, a, &now, 0, moves[1])
				setReplacementPhase(t, cl.Client, "b", onlyJournalEntry(t, cl.Client), v1beta1.MigrationPhaseCompleted, now.Add(time.Second))
				planned = planned[:1]
			}
			ctx := context.Background()
			cm, j, err := loadDispatchJournal(ctx, cl.Client, "ome")
			if err != nil {
				t.Fatal(err)
			}
			if err := saveDispatchJournalWithBreakers(ctx, cl.Client, cm, j, breakerState{outcomes: []bool{false, false, false}}, breakerState{}); err != nil {
				t.Fatal(err)
			}
			lost := false
			writer := interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if err := c.Update(ctx, obj, opts...); err != nil {
						return err
					}
					if cp, ok := checkpointedBreaker(journalConfigMap(t, c), dispatchBreakerAnnotation); ok && !lost && cp.til.Equal(now.Add(breakerPause)) {
						lost = true
						return errors.New("the reply was lost")
					}
					return nil
				},
			})
			d.Client = &refusingAdmission{Client: writer}
			decisions := clockedPass(t, d, cfg, a, &now, time.Minute, planned...)
			if refused := decisionFor(t, decisions, "prod/a"); !lost || refused.DispatchReason != reasonRequestRefused {
				t.Fatalf("refused evacuation %+v, reply lost: %t; want the breaker's write committed and its reply lost", refused, lost)
			}
			counted := 0
			for _, rec := range loadedJournal(t, cl.Client).records.Requests {
				if rec.Counted {
					counted++
				}
			}
			if counted != 2 {
				t.Fatalf("%d outcomes counted, want the evacuation's and the domain move's", counted)
			}
			d.Client = cl
			next := decisionFor(t, clockedPass(t, d, cfg, &Arbiter{Ledger: NewLedger()}, &now, 10*time.Minute, evacuation), "prod/a")
			if next.Reason != RejectCircuitBreakerOpen || len(requestsOn(t, cl.Client, "a")) != 0 {
				t.Fatalf("a new leader nine minutes after the breaker opened: %+v, want %s and no write", next, RejectCircuitBreakerOpen)
			}
		})
	}
}
