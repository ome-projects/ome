package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/scheduling/input"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// TestAnAcknowledgedRequestEndsOnlyWhenNothingCanRunIt: OME accepted a move;
// a month later, a new leader looks again. A migration still recorded keeps
// its slot, though past its deadline. One whose status row is gone past its
// deadline, or whose owner and replica are both gone, ends, with no outcome
// counted and nothing held off, and the next move is requested.
func TestAnAcknowledgedRequestEndsOnlyWhenNothingCanRunIt(t *testing.T) {
	for _, domain := range []bool{false, true} {
		for _, state := range []string{"still recorded", "status row gone", "owner and replica gone"} {
			t.Run(fmt.Sprintf("domain=%t/%s", domain, state), func(t *testing.T) {
				d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
				if !domain {
					moves = evacuations(d, moves)
				}
				cfg.Policies.DomainDefragmentation.MaxInFlight = 1
				now := testNow
				d.Now = func() time.Time { return now }
				clockedPass(t, d, cfg, a, &now, 0, moves[0])
				first := onlyJournalEntry(t, cl.Client)
				recordStatus(t, cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, now)
				removeRequest(t, cl.Client, "a", first.UUID)
				clockedPass(t, d, cfg, a, &now, time.Minute)
				ctx := context.Background()
				var ir v1beta1.InferenceReplica
				if err := cl.Client.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
					t.Fatal(err)
				}
				switch state {
				case "status row gone":
					ir.Status.Migrations = nil
					if err := cl.Client.Update(ctx, &ir); err != nil {
						t.Fatal(err)
					}
				case "owner and replica gone":
					owner := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a"}}
					for _, o := range []client.Object{&ir, owner} {
						if err := cl.Client.Delete(ctx, o); err != nil {
							t.Fatal(err)
						}
					}
				}

				a = &Arbiter{Ledger: NewLedger()}
				clockedPass(t, d, cfg, a, &now, 30*24*time.Hour)
				e := onlyJournalEntry(t, cl.Client)
				backoff, held := loadedJournal(t, cl.Client).BackoffUntil, a.Ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, now)
				got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 31*24*time.Hour, moves[1]), "prod/b")
				if state == "still recorded" {
					if e.Phase != dispatchStalled || got.DispatchStatus == "submitted" {
						t.Fatalf("entry %+v, next move %+v; want the entry stalled and holding its slot", e, got)
					}
					return
				}
				reason := map[string]string{"status row gone": reasonMigrationOutcomeUnknown, "owner and replica gone": reasonRequestOwnerGone}[state]
				if e.Phase != dispatchFailed || e.Reason != reason || got.DispatchStatus != "submitted" {
					t.Fatalf("entry %+v, next move %+v; want the entry ended %s and the next move submitted", e, got, reason)
				}
				if len(a.Ledger.outcomes) != 0 || len(a.Ledger.domainBreaker.outcomes) != 0 || backoff != nil || held {
					t.Fatalf("outcomes %v / %v, backoff %v; want nothing counted or held off", a.Ledger.outcomes, a.Ledger.domainBreaker.outcomes, backoff)
				}
			})
		}
	}
}

// TestAStatusTimeWithinTheClockSkewResolves: OME's clock runs behind
// Alfred's. A completed row that starts two seconds before the request was
// made resolves it; one that starts two minutes before stays invalid.
func TestAStatusTimeWithinTheClockSkewResolves(t *testing.T) {
	for _, tc := range []struct {
		behind time.Duration
		want   string
	}{{2 * time.Second, dispatchCompleted}, {2 * time.Minute, dispatchStalled}} {
		t.Run(tc.behind.String(), func(t *testing.T) {
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			now := testNow
			d.Now = func() time.Time { return now }
			clockedPass(t, d, cfg, a, &now, 0, moves[0])
			id := onlyJournalEntry(t, cl.Client).UUID
			var ir v1beta1.InferenceReplica
			if err := cl.Client.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
				t.Fatal(err)
			}
			done := metav1.NewTime(testNow.Add(time.Minute))
			ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: id, Trigger: v1beta1.MigrationTriggerManual, FromNode: "source",
				Phase: v1beta1.MigrationPhaseCompleted, StartedAt: metav1.NewTime(testNow.Add(-tc.behind)), Deadline: metav1.NewTime(testNow.Add(time.Hour)), CompletedAt: &done}}
			if err := cl.Client.Update(context.Background(), &ir); err != nil {
				t.Fatal(err)
			}
			removeRequest(t, cl.Client, "a", id)
			clockedPass(t, d, cfg, &Arbiter{Ledger: NewLedger()}, &now, 24*time.Hour)
			if e := onlyJournalEntry(t, cl.Client); e.Phase != tc.want {
				t.Fatalf("entry = %+v, want %s", e, tc.want)
			}
		})
	}
}

// TestTheBudgetAcceptsAStatusWithinTheClockSkew: a status row that starts
// half a minute ahead of Alfred's clock is a migration, not invalid state; one
// two minutes ahead is invalid.
func TestTheBudgetAcceptsAStatusWithinTheClockSkew(t *testing.T) {
	for _, tc := range []struct {
		ahead time.Duration
		want  string
	}{{30 * time.Second, "WorkloadBusy"}, {2 * time.Minute, "MigrationStateInvalid"}} {
		yes := true
		s := &input.Snapshot{
			InferenceServices: []v1beta1.InferenceService{{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a", UID: "prod/a-uid"}}},
			InferenceReplicas: []v1beta1.InferenceReplica{{
				ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a-engine", OwnerReferences: []metav1.OwnerReference{{Kind: "InferenceService", Name: "a", UID: "prod/a-uid", Controller: &yes}}},
				Status: v1beta1.InferenceReplicaStatus{Migrations: []v1beta1.MigrationStatus{{RequestUUID: "2f1c7c1e-8f5e-4d55-9a53-3c3f8b7c2d10",
					Phase: v1beta1.MigrationPhaseAccepted, StartedAt: metav1.NewTime(testNow.Add(tc.ahead))}}},
			}},
		}
		c := cand("prod/a", "source", "target")
		c.Reason = policy.ReasonNodeMaintenance
		j := &dispatchJournal{Version: "v1", Entries: []dispatchEntry{}}
		if got := dispatchBudget(s, j, c, config.Default(), testNow, nil); got != tc.want {
			t.Errorf("status %v ahead: %q, want %q", tc.ahead, got, tc.want)
		}
	}
}
