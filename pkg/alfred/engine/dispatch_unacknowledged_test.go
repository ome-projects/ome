package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/scheduling"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// clockedPass runs one dispatcher pass at now on a fresh observation, with
// the replay policy planning moves.
func clockedPass(t *testing.T, d *Dispatcher, cfg *config.Config, a *Arbiter, now *time.Time, at time.Duration, moves ...policy.Candidate) []Decision {
	t.Helper()
	*now = testNow.Add(at)
	d.Policies = []policy.Policy{&stubPolicy{out: moves}}
	observed, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, decisions := d.Execute(context.Background(), observed, moves, cfg, a)
	return decisions
}

// removeRequest removes the migration request id from prod/<name>, as OME does
// with a request it answers or rejects.
func removeRequest(t *testing.T, cl client.Client, name, id string) {
	t.Helper()
	var owner v1beta1.InferenceService
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: name}, &owner); err != nil {
		t.Fatal(err)
	}
	delete(owner.Annotations, migrationRequestPrefix+id)
	if err := cl.Update(context.Background(), &owner); err != nil {
		t.Fatal(err)
	}
}

// recordStatus has OME record the migration of request id of prod/a in phase.
func recordStatus(t *testing.T, cl client.Client, id string, phase v1beta1.MigrationPhase, at time.Time) {
	t.Helper()
	var ir v1beta1.InferenceReplica
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	m := v1beta1.MigrationStatus{RequestUUID: id, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
		Phase: phase, StartedAt: metav1.NewTime(testNow), Deadline: metav1.NewTime(testNow.Add(2 * time.Hour))}
	if phase.Terminal() {
		done := metav1.NewTime(at)
		m.CompletedAt = &done
	}
	ir.Status.Migrations = []v1beta1.MigrationStatus{m}
	if err := cl.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
}

// evacuations turns the moves of domainMovesFixture into maintenance
// evacuations, which need no version 2 request and are simulated.
func evacuations(d *Dispatcher, moves []policy.Candidate) []policy.Candidate {
	d.Simulator = simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
		return feasiblePrediction(r), nil
	})
	out := make([]policy.Candidate, len(moves))
	for i, m := range moves {
		m.Policy, m.Reason = "nodehealth", policy.ReasonNodeMaintenance
		m.RequiredTarget, m.PlacementTimeout, m.Beneficiary = nil, 0, ""
		out[i] = m
	}
	return out
}

// TestARequestShownAbsentEndsAtTheAcknowledgementTimeout: Alfred's first
// request is never acknowledged, and reads show it gone: an older consumer
// rejected a version 2 request and removed it, or its workload was deleted.
// It ends as failed at the acknowledgement timeout, and the next move of its
// kind is requested once the failure backoff and the cooldowns are over: it
// takes no slot of a cap of one in flight. Its write may have stored it, so
// it keeps its slot of the hourly cap.
func TestARequestShownAbsentEndsAtTheAcknowledgementTimeout(t *testing.T) {
	for _, tc := range []struct {
		name   string
		domain bool
		// answer is what becomes of the first request.
		answer func(t *testing.T, cl client.Client, id string)
		// next is when the second move is requested.
		next time.Duration
	}{
		{name: "a domain move an older consumer rejects", domain: true,
			answer: func(t *testing.T, cl client.Client, id string) { removeRequest(t, cl, "a", id) }, next: 9 * time.Minute},
		{name: "an evacuation whose workload is deleted", answer: func(t *testing.T, cl client.Client, _ string) {
			if err := cl.Delete(context.Background(), &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a"}}); err != nil {
				t.Fatal(err)
			}
		}, next: 14 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b", "c")
			if !tc.domain {
				moves = evacuations(d, moves)
			}
			cfg.Policies.DomainDefragmentation.MaxInFlight, cfg.MaxInFlightMigrations = 1, 1
			cfg.Policies.DomainDefragmentation.MaxMovesPerHour, cfg.MaxMigrationsPerHour = 2, 2
			now := testNow
			d.Now = func() time.Time { return now }
			if got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 0, moves[0]), "prod/a"); got.DispatchStatus != "submitted" {
				t.Fatalf("first move: %+v, want submitted", got)
			}
			first := onlyJournalEntry(t, cl.Client)
			tc.answer(t, cl.Client, first.UUID)

			clockedPass(t, d, cfg, a, &now, 3*time.Minute)
			e := onlyJournalEntry(t, cl.Client)
			if e.Phase != dispatchFailed || e.Reason != reasonRequestNotAcknowledged {
				t.Fatalf("entry after the acknowledgement timeout = %+v, want failed %s", e, reasonRequestNotAcknowledged)
			}
			domainOutcomes, otherOutcomes := fmt.Sprint(a.Ledger.domainBreaker.outcomes), fmt.Sprint(a.Ledger.outcomes)
			if tc.domain && (domainOutcomes != "[false]" || otherOutcomes != "[]") || !tc.domain && (domainOutcomes != "[]" || otherOutcomes != "[false]") {
				t.Fatalf("breaker outcomes: domain %s, other %s; want one failure in the breaker of its kind", domainOutcomes, otherOutcomes)
			}
			if held := a.Ledger.RecentMoveFailed(first.Workload, first.WorkloadUID, now); held != tc.domain {
				t.Fatalf("workload held off = %t, want %t as after any failed move of its kind", held, tc.domain)
			}

			got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 4*time.Minute, moves[1]), "prod/b")
			if got.DispatchStatus != "withheld" || got.DispatchReason != "FailureBackoff" {
				t.Fatalf("second move during the backoff: %+v, want withheld FailureBackoff", got)
			}
			got = decisionFor(t, clockedPass(t, d, cfg, a, &now, tc.next, moves[1]), "prod/b")
			if got.DispatchStatus != "submitted" || cl.patches != 2 {
				t.Fatalf("second move after the backoff: %+v patches=%d, want submitted", got, cl.patches)
			}
			second := loadedJournal(t, cl.Client).Entries
			acceptRequest(t, cl.Client, "b", second[len(second)-1].UUID, moves[1].FromNode, now)
			var ir v1beta1.InferenceReplica
			getObject(t, cl.Client, "prod", "b-engine", &ir)
			done := metav1.NewTime(now.Add(time.Minute))
			ir.Status.Migrations[0].Phase, ir.Status.Migrations[0].CompletedAt = v1beta1.MigrationPhaseCompleted, &done
			updateObject(t, cl.Client, &ir)
			clockedPass(t, d, cfg, a, &now, tc.next+10*time.Minute)
			got = decisionFor(t, clockedPass(t, d, cfg, a, &now, tc.next+20*time.Minute, moves[2]), "prod/c")
			if reason := got.Reason + got.DispatchReason; got.DispatchStatus == "submitted" || reason != RejectHourlyCap {
				t.Fatalf("third move within the hour: %+v, want it withheld by the hourly cap", got)
			}
		})
	}
}

// acceptRequest has OME accept request id of prod/<name> at, then remove its
// annotation, in the order OME writes them.
func acceptRequest(t *testing.T, cl client.Client, name, id, from string, at time.Time) {
	t.Helper()
	var ir v1beta1.InferenceReplica
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: name + "-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: id, Trigger: v1beta1.MigrationTriggerManual, FromNode: from,
		Phase: v1beta1.MigrationPhaseAccepted, StartedAt: metav1.NewTime(at), Deadline: metav1.NewTime(at.Add(time.Hour))}}
	if err := cl.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	removeRequest(t, cl, name, id)
}

// TestARequestNotAcknowledgedStaysChargedWhileItCanRun: no consumer answers
// Alfred's first request, whose annotation stays. At the acknowledgement
// timeout it is marked and counts one failure, but it keeps its slot under
// caps of one, in either lane and across a leader change. The consumer
// accepts it late; it is tracked to its end and counts no second outcome.
func TestARequestNotAcknowledgedStaysChargedWhileItCanRun(t *testing.T) {
	for _, domain := range []bool{true, false} {
		t.Run(fmt.Sprintf("domain=%t", domain), func(t *testing.T) {
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			if !domain {
				moves = evacuations(d, moves)
			}
			cfg.Policies.DomainDefragmentation.MaxInFlight, cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 1, 1
			cfg.MaxInFlightMigrations, cfg.MaxMigrationsPerHour = 1, 1
			now := testNow
			d.Now = func() time.Time { return now }
			clockedPass(t, d, cfg, a, &now, 0, moves[0])
			first := onlyJournalEntry(t, cl.Client)
			outcomes := func(a *Arbiter) string {
				if domain {
					return fmt.Sprint(a.Ledger.domainBreaker.outcomes)
				}
				return fmt.Sprint(a.Ledger.outcomes)
			}

			clockedPass(t, d, cfg, a, &now, 2*time.Minute)
			if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchStalled || e.Reason != reasonAcknowledgementTimeout || outcomes(a) != "[false]" {
				t.Fatalf("entry at the timeout = %+v, outcomes %s; want it stalled %s and one failure", e, outcomes(a), reasonAcknowledgementTimeout)
			}
			if got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 12*time.Minute, moves[1]), "prod/b"); got.DispatchStatus == "submitted" {
				t.Fatalf("second move beside the pending request: %+v, want it withheld under caps of one", got)
			}

			acceptRequest(t, cl.Client, "a", first.UUID, moves[0].FromNode, testNow.Add(13*time.Minute))
			leader := &Arbiter{Ledger: NewLedger()}
			if got := decisionFor(t, clockedPass(t, d, cfg, leader, &now, 14*time.Minute, moves[1]), "prod/b"); got.DispatchStatus == "submitted" || cl.patches != 1 {
				t.Fatalf("a new leader's second move beside the accepted request: %+v patches=%d, want it withheld", got, cl.patches)
			}
			if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchAcknowledged {
				t.Fatalf("entry after the late acceptance = %+v, want acknowledged", e)
			}

			var ir v1beta1.InferenceReplica
			if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
				t.Fatal(err)
			}
			done := metav1.NewTime(testNow.Add(20 * time.Minute))
			ir.Status.Migrations[0].Phase, ir.Status.Migrations[0].CompletedAt = v1beta1.MigrationPhaseCompleted, &done
			if err := cl.Client.Update(context.Background(), &ir); err != nil {
				t.Fatal(err)
			}
			clockedPass(t, d, cfg, leader, &now, 21*time.Minute)
			if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchCompleted || outcomes(leader) != "[false]" {
				t.Fatalf("entry = %+v, outcomes %s; want it completed and its one outcome counted once", e, outcomes(leader))
			}
			if got := decisionFor(t, clockedPass(t, d, cfg, leader, &now, 81*time.Minute, moves[1]), "prod/b"); got.DispatchStatus != "submitted" {
				t.Fatalf("second move an hour after the first migration ended: %+v, want submitted", got)
			}
		})
	}
}

// TestALateStatusOfARequestShownAbsentStillCounts: OME takes a domain move
// after reads showed its request gone and it ended. The journal keeps it
// failed and counts its outcome once, but its live migration holds a cap of
// one.
func TestALateStatusOfARequestShownAbsentStillCounts(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
	cfg.Policies.DomainDefragmentation.MaxInFlight = 1
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	first := onlyJournalEntry(t, cl.Client)
	removeRequest(t, cl.Client, "a", first.UUID)
	clockedPass(t, d, cfg, a, &now, 3*time.Minute)
	if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchFailed || e.Reason != reasonRequestNotAcknowledged {
		t.Fatalf("entry = %+v, want it failed %s", e, reasonRequestNotAcknowledged)
	}

	recordStatus(t, cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, now)
	got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 9*time.Minute, moves[1]), "prod/b")
	if got.DispatchStatus == "submitted" || cl.patches != 1 {
		t.Fatalf("domain move beside the late migration: %+v patches=%d, want it withheld under a cap of one", got, cl.patches)
	}
	if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchFailed || fmt.Sprint(a.Ledger.domainBreaker.outcomes) != "[false]" {
		t.Fatalf("entry = %+v, domain outcomes %v; want it still failed, counted once", e, a.Ledger.domainBreaker.outcomes)
	}
}

// TestAFailedReadDoesNotGiveUpARequest: only a definitive read marks an
// unacknowledged request; while reads of its workload fail it stalls.
func TestAFailedReadDoesNotGiveUpARequest(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	moves = evacuations(d, moves)
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	failing := true
	lossless := d.Reader
	d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1beta1.InferenceService); ok && failing {
				return errors.New("connection refused")
			}
			return w.Get(ctx, key, obj, opts...)
		},
	})
	now = testNow.Add(3 * time.Minute)
	_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	d.reconcileDispatches(context.Background(), j, func(dispatchEntry) bool { return true })
	if e := j.Entries[0]; e.Phase != dispatchStalled || e.Reason != "OwnerUnavailable" {
		t.Fatalf("entry while reads fail = %+v, want stalled OwnerUnavailable", e)
	}
	failing = false
	d.Reader = lossless
	d.reconcileDispatches(context.Background(), j, func(dispatchEntry) bool { return true })
	if e := j.Entries[0]; e.Phase != dispatchStalled || e.Reason != reasonAcknowledgementTimeout {
		t.Fatalf("entry once reads succeed = %+v, want stalled %s while its annotation stays", e, reasonAcknowledgementTimeout)
	}
}

// TestAnAcknowledgedRequestIsNotGivenUpAsUnacknowledged: OME acknowledged the
// request, then its workload was deleted. The request was taken, so it is not
// given up as unacknowledged.
func TestAnAcknowledgedRequestIsNotGivenUpAsUnacknowledged(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	moves = evacuations(d, moves)
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	first := onlyJournalEntry(t, cl.Client)
	recordStatus(t, cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, now)
	clockedPass(t, d, cfg, a, &now, time.Minute)
	if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchAcknowledged {
		t.Fatalf("entry = %+v, want acknowledged", e)
	}
	if err := cl.Client.Delete(context.Background(), &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a"}}); err != nil {
		t.Fatal(err)
	}
	clockedPass(t, d, cfg, a, &now, 3*time.Minute)
	if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchStalled || e.Reason != "OwnerUnavailable" {
		t.Fatalf("acknowledged entry whose workload is gone = %+v, want stalled OwnerUnavailable", e)
	}
}

// TestAnUnreadableReplicaKeepsARequestCharged: a written request's annotation
// is gone and no status row shows it, past the acknowledgement timeout, while
// its replica cannot be read: the request stays stalled and charged. Once the
// replica reads, it is shown absent and ends as failed.
func TestAnUnreadableReplicaKeepsARequestCharged(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	e := onlyJournalEntry(t, cl.Client)
	removeRequest(t, cl.Client, "a", e.UUID)
	reader := d.Reader
	d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*v1beta1.InferenceReplica); ok {
			return errors.New("replica read timed out")
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	clockedPass(t, d, cfg, a, &now, 5*time.Minute)
	if got := onlyJournalEntry(t, cl.Client); got.terminal() {
		t.Fatalf("entry %+v with its replica unreadable, want it unresolved", got)
	}
	d.Reader = reader
	clockedPass(t, d, cfg, a, &now, 6*time.Minute)
	if got := onlyJournalEntry(t, cl.Client); got.Phase != dispatchFailed || got.Reason != "RequestNotAcknowledged" {
		t.Fatalf("entry %+v once its replica reads, want it failed RequestNotAcknowledged", got)
	}
}

func getObject(t *testing.T, c client.Client, namespace, name string, obj client.Object) {
	t.Helper()
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: namespace, Name: name}, obj); err != nil {
		t.Fatal(err)
	}
}

func createObject(t *testing.T, c client.Client, obj client.Object) {
	t.Helper()
	if err := c.Create(context.Background(), obj); err != nil {
		t.Fatal(err)
	}
}

func updateObject(t *testing.T, c client.Client, obj client.Object) {
	t.Helper()
	if err := c.Update(context.Background(), obj); err != nil {
		t.Fatal(err)
	}
}
