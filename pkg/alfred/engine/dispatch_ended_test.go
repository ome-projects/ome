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
				f := newDomainCase(t, "b")
				moves := f.moves
				if !domain {
					f.d.Simulator = feasibleSimulator(nil)
					moves = evacuationsOf(f.moves, policy.ReasonNodeMaintenance)
				}
				f.cfg.Policies.DomainDefragmentation.MaxInFlight = 1
				f.runPlanAt(t, 0, moves[0])
				first := onlyJournalEntry(t, f.cl.Client)
				recordStatus(t, f.cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, f.now)
				removeRequest(t, f.cl.Client, "a", first.UUID)
				f.runPlanAt(t, time.Minute)
				ctx := context.Background()
				var ir v1beta1.InferenceReplica
				if err := f.cl.Client.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
					t.Fatal(err)
				}
				switch state {
				case "status row gone":
					ir.Status.Migrations = nil
					if err := f.cl.Client.Update(ctx, &ir); err != nil {
						t.Fatal(err)
					}
				case "owner and replica gone":
					owner := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a"}}
					for _, o := range []client.Object{&ir, owner} {
						if err := f.cl.Client.Delete(ctx, o); err != nil {
							t.Fatal(err)
						}
					}
				}

				f.leader = &Arbiter{Ledger: NewLedger()}
				f.runPlanAt(t, 30*24*time.Hour)
				e := onlyJournalEntry(t, f.cl.Client)
				backoff, held := loadedJournal(t, f.cl.Client).BackoffUntil, f.leader.Ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, f.now)
				got := decisionFor(t, f.runPlanAt(t, 31*24*time.Hour, moves[1]), "prod/b")
				if state == "still recorded" {
					if e.Phase != dispatchStalled || e.Reason != "ConsumerDeadlineExceeded" {
						t.Fatalf("entry = %+v, want stalled ConsumerDeadlineExceeded", e)
					}
					if domain {
						requireRejectedOrWithheld(t, got, RejectInFlightCap)
					} else {
						requireWithheld(t, got, "UnresolvedRequest")
					}
					if f.cl.patches != 1 {
						t.Fatalf("patches = %d, want 1", f.cl.patches)
					}
					return
				}
				reason := map[string]string{"status row gone": reasonMigrationOutcomeUnknown, "owner and replica gone": reasonRequestOwnerGone}[state]
				if e.Phase != dispatchFailed || e.Reason != reason {
					t.Fatalf("entry = %+v, want failed %s", e, reason)
				}
				if got.DispatchStatus != dispatchSubmitted {
					t.Fatalf("next move = %+v, want submitted", got)
				}
				assertBreakerOutcomes(t, f.leader.Ledger, nil, nil)
				if backoff != nil {
					t.Errorf("backoff = %v, want nil", backoff)
				}
				if held {
					t.Errorf("workload held off after %s", reason)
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
			f := newDomainCase(t, "b")
			f.runPlanAt(t, 0, f.moves[0])
			id := onlyJournalEntry(t, f.cl.Client).UUID
			var ir v1beta1.InferenceReplica
			if err := f.cl.Client.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
				t.Fatal(err)
			}
			done := metav1.NewTime(testNow.Add(time.Minute))
			ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: id, Trigger: v1beta1.MigrationTriggerManual, FromNode: "source",
				Phase: v1beta1.MigrationPhaseCompleted, StartedAt: metav1.NewTime(testNow.Add(-tc.behind)), Deadline: metav1.NewTime(testNow.Add(time.Hour)), CompletedAt: &done}}
			if err := f.cl.Client.Update(context.Background(), &ir); err != nil {
				t.Fatal(err)
			}
			removeRequest(t, f.cl.Client, "a", id)
			f.leader = &Arbiter{Ledger: NewLedger()}
			f.runPlanAt(t, 24*time.Hour)
			if e := onlyJournalEntry(t, f.cl.Client); e.Phase != tc.want {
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
