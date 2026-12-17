package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// removeRequest removes the migration request id from prod/<name>, as OME does
// with a request it answers or rejects.
func removeRequest(t *testing.T, cl client.Client, name, id string) {
	t.Helper()
	var owner v1beta1.InferenceService
	getObject(t, cl, "prod", name, &owner)
	delete(owner.Annotations, migrationRequestPrefix+id)
	updateObject(t, cl, &owner)
}

// recordStatus has OME record the migration of request id of prod/a in phase.
func recordStatus(t *testing.T, cl client.Client, id string, phase v1beta1.MigrationPhase, at time.Time) {
	t.Helper()
	var ir v1beta1.InferenceReplica
	getObject(t, cl, "prod", "a-engine", &ir)
	m := v1beta1.MigrationStatus{RequestUUID: id, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
		Phase: phase, StartedAt: metav1.NewTime(testNow), Deadline: metav1.NewTime(testNow.Add(2 * time.Hour))}
	if phase.Terminal() {
		done := metav1.NewTime(at)
		m.CompletedAt = &done
	}
	ir.Status.Migrations = []v1beta1.MigrationStatus{m}
	updateObject(t, cl, &ir)
}

func assertBreakerOutcomes(t *testing.T, l *Ledger, wantDomain, wantOther []bool) {
	t.Helper()
	if !slices.Equal(l.domainBreaker.outcomes, wantDomain) {
		t.Errorf("domain breaker outcomes = %v, want %v", l.domainBreaker.outcomes, wantDomain)
	}
	if !slices.Equal(l.outcomes, wantOther) {
		t.Errorf("other breaker outcomes = %v, want %v", l.outcomes, wantOther)
	}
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
		next                  time.Duration
		wantDomain, wantOther []bool
	}{
		{name: "a domain move an older consumer rejects", domain: true,
			answer: func(t *testing.T, cl client.Client, id string) { removeRequest(t, cl, "a", id) }, next: 9 * time.Minute,
			wantDomain: []bool{false}},
		{name: "an evacuation whose workload is deleted", answer: func(t *testing.T, cl client.Client, _ string) {
			if err := cl.Delete(context.Background(), &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a"}}); err != nil {
				t.Fatal(err)
			}
		}, next: 14 * time.Minute, wantOther: []bool{false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDomainCase(t, "b", "c")
			moves := f.moves
			if !tc.domain {
				f.d.Simulator = feasibleSimulator(nil)
				moves = evacuationsOf(f.moves, policy.ReasonNodeMaintenance)
			}
			f.cfg.Policies.DomainDefragmentation.MaxInFlight, f.cfg.MaxInFlightMigrations = 1, 1
			f.cfg.Policies.DomainDefragmentation.MaxMovesPerHour, f.cfg.MaxMigrationsPerHour = 2, 2
			if got := decisionFor(t, f.runPlanAt(t, 0, moves[0]), "prod/a"); got.DispatchStatus != "submitted" {
				t.Fatalf("first move: %+v, want submitted", got)
			}
			first := onlyJournalEntry(t, f.cl.Client)
			tc.answer(t, f.cl.Client, first.UUID)

			f.runPlanAt(t, 3*time.Minute)
			e := onlyJournalEntry(t, f.cl.Client)
			if e.Phase != dispatchFailed || e.Reason != reasonRequestNotAcknowledged {
				t.Fatalf("entry after the acknowledgement timeout = %+v, want failed %s", e, reasonRequestNotAcknowledged)
			}
			assertBreakerOutcomes(t, f.leader.Ledger, tc.wantDomain, tc.wantOther)
			if held := f.leader.Ledger.RecentMoveFailed(first.Workload, first.WorkloadUID, f.now); held != tc.domain {
				t.Fatalf("workload held off = %t, want %t as after any failed move of its kind", held, tc.domain)
			}

			got := decisionFor(t, f.runPlanAt(t, 4*time.Minute, moves[1]), "prod/b")
			if got.DispatchStatus != "withheld" || got.DispatchReason != "FailureBackoff" {
				t.Fatalf("second move during the backoff: %+v, want withheld FailureBackoff", got)
			}
			got = decisionFor(t, f.runPlanAt(t, tc.next, moves[1]), "prod/b")
			if got.DispatchStatus != "submitted" || f.cl.patches != 2 {
				t.Fatalf("second move after the backoff: %+v patches=%d, want submitted", got, f.cl.patches)
			}
			second := loadedJournal(t, f.cl.Client).Entries
			acceptRequest(t, f.cl.Client, "b", second[len(second)-1].UUID, moves[1].FromNode, f.now)
			var ir v1beta1.InferenceReplica
			getObject(t, f.cl.Client, "prod", "b-engine", &ir)
			done := metav1.NewTime(f.now.Add(time.Minute))
			ir.Status.Migrations[0].Phase, ir.Status.Migrations[0].CompletedAt = v1beta1.MigrationPhaseCompleted, &done
			updateObject(t, f.cl.Client, &ir)
			f.runPlanAt(t, tc.next+10*time.Minute)
			got = decisionFor(t, f.runPlanAt(t, tc.next+20*time.Minute, moves[2]), "prod/c")
			requireRejectedOrWithheld(t, got, RejectHourlyCap)
			if f.cl.patches != 2 {
				t.Fatalf("patches = %d, want 2", f.cl.patches)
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
			f := newDomainCase(t, "b")
			moves := f.moves
			if !domain {
				f.d.Simulator = feasibleSimulator(nil)
				moves = evacuationsOf(f.moves, policy.ReasonNodeMaintenance)
			}
			f.cfg.Policies.DomainDefragmentation.MaxInFlight, f.cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 1, 1
			f.cfg.MaxInFlightMigrations, f.cfg.MaxMigrationsPerHour = 1, 1
			f.runPlanAt(t, 0, moves[0])
			first := onlyJournalEntry(t, f.cl.Client)
			var wantDomain, wantOther []bool
			if domain {
				wantDomain = []bool{false}
			} else {
				wantOther = []bool{false}
			}

			f.runPlanAt(t, 2*time.Minute)
			if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchStalled || e.Reason != reasonAcknowledgementTimeout {
				t.Fatalf("entry at the timeout = %+v, want stalled %s", e, reasonAcknowledgementTimeout)
			}
			assertBreakerOutcomes(t, f.leader.Ledger, wantDomain, wantOther)
			requireRejectedOrWithheld(t, decisionFor(t, f.runPlanAt(t, 12*time.Minute, moves[1]), "prod/b"), RejectInFlightCap)
			if f.cl.patches != 1 {
				t.Fatalf("patches = %d, want 1", f.cl.patches)
			}

			acceptRequest(t, f.cl.Client, "a", first.UUID, moves[0].FromNode, testNow.Add(13*time.Minute))
			f.leader = &Arbiter{Ledger: NewLedger()}
			requireRejectedOrWithheld(t, decisionFor(t, f.runPlanAt(t, 14*time.Minute, moves[1]), "prod/b"), RejectInFlightCap)
			if f.cl.patches != 1 {
				t.Fatalf("patches = %d, want 1", f.cl.patches)
			}
			if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchAcknowledged {
				t.Fatalf("entry after the late acceptance = %+v, want acknowledged", e)
			}

			var ir v1beta1.InferenceReplica
			if err := f.cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
				t.Fatal(err)
			}
			done := metav1.NewTime(testNow.Add(20 * time.Minute))
			ir.Status.Migrations[0].Phase, ir.Status.Migrations[0].CompletedAt = v1beta1.MigrationPhaseCompleted, &done
			if err := f.cl.Client.Update(context.Background(), &ir); err != nil {
				t.Fatal(err)
			}
			f.runPlanAt(t, 21*time.Minute)
			if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchCompleted {
				t.Fatalf("entry = %+v, want completed", e)
			}
			assertBreakerOutcomes(t, f.leader.Ledger, wantDomain, wantOther)
			if got := decisionFor(t, f.runPlanAt(t, 81*time.Minute, moves[1]), "prod/b"); got.DispatchStatus != "submitted" {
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
	f := newDomainCase(t, "b")
	f.cfg.Policies.DomainDefragmentation.MaxInFlight = 1
	f.runPlanAt(t, 0, f.moves[0])
	first := onlyJournalEntry(t, f.cl.Client)
	removeRequest(t, f.cl.Client, "a", first.UUID)
	f.runPlanAt(t, 3*time.Minute)
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchFailed || e.Reason != reasonRequestNotAcknowledged {
		t.Fatalf("entry = %+v, want it failed %s", e, reasonRequestNotAcknowledged)
	}

	recordStatus(t, f.cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, f.now)
	got := decisionFor(t, f.runPlanAt(t, 9*time.Minute, f.moves[1]), "prod/b")
	requireRejectedOrWithheld(t, got, RejectInFlightCap)
	if f.cl.patches != 1 {
		t.Fatalf("patches = %d, want 1", f.cl.patches)
	}
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchFailed {
		t.Fatalf("entry = %+v, want failed", e)
	}
	assertBreakerOutcomes(t, f.leader.Ledger, []bool{false}, nil)
}

// TestAFailedReadDoesNotGiveUpARequest: only a definitive read marks an
// unacknowledged request; while reads of its workload fail it stalls.
func TestAFailedReadDoesNotGiveUpARequest(t *testing.T) {
	f := newDomainCase(t)
	f.d.Simulator = feasibleSimulator(nil)
	f.runPlanAt(t, 0, evacuationOf(f.moves[0], policy.ReasonNodeMaintenance))
	failing := true
	lossless := f.d.Reader
	f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1beta1.InferenceService); ok && failing {
				return errors.New("connection refused")
			}
			return w.Get(ctx, key, obj, opts...)
		},
	})
	f.now = testNow.Add(3 * time.Minute)
	_, j, err := loadDispatchJournal(context.Background(), f.cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	f.d.reconcileDispatches(context.Background(), j, func(dispatchEntry) bool { return true })
	if e := j.Entries[0]; e.Phase != dispatchStalled || e.Reason != "OwnerUnavailable" {
		t.Fatalf("entry while reads fail = %+v, want stalled OwnerUnavailable", e)
	}
	failing = false
	f.d.Reader = lossless
	f.d.reconcileDispatches(context.Background(), j, func(dispatchEntry) bool { return true })
	if e := j.Entries[0]; e.Phase != dispatchStalled || e.Reason != reasonAcknowledgementTimeout {
		t.Fatalf("entry once reads succeed = %+v, want stalled %s while its annotation stays", e, reasonAcknowledgementTimeout)
	}
}

// TestAnAcknowledgedRequestIsNotGivenUpAsUnacknowledged: OME acknowledged the
// request, then its workload was deleted. The request was taken, so it is not
// given up as unacknowledged.
func TestAnAcknowledgedRequestIsNotGivenUpAsUnacknowledged(t *testing.T) {
	f := newDomainCase(t)
	f.d.Simulator = feasibleSimulator(nil)
	f.runPlanAt(t, 0, evacuationOf(f.moves[0], policy.ReasonNodeMaintenance))
	first := onlyJournalEntry(t, f.cl.Client)
	recordStatus(t, f.cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, f.now)
	f.runPlanAt(t, time.Minute)
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchAcknowledged {
		t.Fatalf("entry = %+v, want acknowledged", e)
	}
	if err := f.cl.Client.Delete(context.Background(), &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a"}}); err != nil {
		t.Fatal(err)
	}
	f.runPlanAt(t, 3*time.Minute)
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchStalled || e.Reason != "OwnerUnavailable" {
		t.Fatalf("acknowledged entry whose workload is gone = %+v, want stalled OwnerUnavailable", e)
	}
}

// TestAnUnreadableReplicaKeepsARequestCharged: a written request's annotation
// is gone and no status row shows it, past the acknowledgement timeout, while
// its replica cannot be read: the request stays stalled and charged. Once the
// replica reads, it is shown absent and ends as failed.
func TestAnUnreadableReplicaKeepsARequestCharged(t *testing.T) {
	f := newDomainCase(t)
	f.runPlanAt(t, 0, f.moves[0])
	e := onlyJournalEntry(t, f.cl.Client)
	if e.Phase != dispatchSubmitted {
		t.Fatalf("before read failure: entry = %+v, want submitted", e)
	}
	removeRequest(t, f.cl.Client, "a", e.UUID)
	reader := f.d.Reader
	failedRead := false
	f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*v1beta1.InferenceReplica); ok {
			failedRead = true
			return errors.New("replica read timed out")
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	f.runPlanAt(t, 5*time.Minute)
	if !failedRead {
		t.Fatal("replica read was not intercepted")
	}
	if got := onlyJournalEntry(t, f.cl.Client); got.Phase != dispatchStalled || got.Reason != "ReplicaUnavailable" {
		t.Fatalf("entry %+v with its replica unreadable, want stalled ReplicaUnavailable", got)
	}
	f.d.Reader = reader
	f.runPlanAt(t, 6*time.Minute)
	if got := onlyJournalEntry(t, f.cl.Client); got.Phase != dispatchFailed || got.Reason != "RequestNotAcknowledged" {
		t.Fatalf("entry %+v once its replica reads, want it failed RequestNotAcknowledged", got)
	}
}
