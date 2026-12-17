package engine

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/scheduling/input"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// TestARequestThatNeverRanLeavesNoCooldown: a request was given up three
// minutes ago with no migration of it ever seen, or refused at admission. It
// holds back no evacuation of its workload, and no move off its source node.
func TestARequestThatNeverRanLeavesNoCooldown(t *testing.T) {
	for _, tc := range []struct {
		name, workload, reason, outcome, evacuation string
	}{
		{"domain move given up, health evacuation", "prod/a", policy.ReasonDomainFragmentation, reasonRequestNotAcknowledged, policy.ReasonNodeUnhealthy},
		{"domain move given up, maintenance evacuation", "prod/a", policy.ReasonDomainFragmentation, reasonRequestNotAcknowledged, policy.ReasonNodeMaintenance},
		{"evacuation given up, maintenance evacuation", "prod/a", policy.ReasonNodeMaintenance, reasonRequestNotAcknowledged, policy.ReasonNodeMaintenance},
		{"another workload refused off the node", "prod/x", policy.ReasonNodeMaintenance, reasonRequestRefused, policy.ReasonNodeMaintenance},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cl, snap, c, cfg, a := dispatchFixture(t, false)
			c.Reason = tc.evacuation
			d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
			d.Options.APIVersion = "v2"
			dead := journalMove(t, tc.workload, "source", tc.reason, false, testNow.Add(-3*time.Minute))
			dead.Reason = tc.outcome
			saveJournalEntries(t, cl.Client, dead)
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" {
				t.Fatalf("evacuation three minutes after a request that never ran: %+v, want submitted", got)
			}
		})
	}
}

// TestADomainMoveLeavesAnEvacuationNoCooldown: a domain move of prod/a ended
// three minutes ago, and another domain move left its node a minute ago.
// Health and maintenance evacuations of prod/a are submitted; a domain move
// of prod/a still waits for its workload's cooldown.
func TestADomainMoveLeavesAnEvacuationNoCooldown(t *testing.T) {
	for _, reason := range []string{policy.ReasonNodeUnhealthy, policy.ReasonNodeMaintenance, policy.ReasonDomainFragmentation} {
		t.Run(reason, func(t *testing.T) {
			f := newDomainCase(t)
			f.runPlanAt(t, 0, f.moves[0])
			id := onlyJournalEntry(t, f.cl.Client).UUID
			recordStatus(t, f.cl.Client, id, v1beta1.MigrationPhaseCompleted, testNow.Add(time.Minute))
			removeRequest(t, f.cl.Client, "a", id)
			f.runPlanAt(t, 2*time.Minute)
			saveJournalEntries(t, f.cl.Client, unresolvedMove(t, "prod/x1", "source", policy.ReasonDomainFragmentation))
			next := f.moves[0]
			if reason != policy.ReasonDomainFragmentation {
				f.d.Simulator = feasibleSimulator(nil)
				next = evacuationOf(f.moves[0], reason)
			}
			got := decisionFor(t, f.runPlanAt(t, 4*time.Minute, next), "prod/a")
			if reason == policy.ReasonDomainFragmentation {
				requireRejected(t, got, RejectCooldown)
				if f.cl.patches != 1 {
					t.Fatalf("patches = %d, want 1", f.cl.patches)
				}
				return
			}
			if got.DispatchStatus != dispatchSubmitted {
				t.Fatalf("%s evacuation after domain moves of its workload and node: %+v, want submitted", reason, got)
			}
		})
	}
}

// TestTheBudgetCoolsByWhoseMoveItWas: three minutes after a domain move of
// prod/a ended, the budget holds a domain move of prod/a and of its source
// node, but no evacuation of either.
func TestTheBudgetCoolsByWhoseMoveItWas(t *testing.T) {
	ended := journalMove(t, "prod/a", "source", policy.ReasonDomainFragmentation, true, testNow.Add(-3*time.Minute))
	j := &dispatchJournal{Version: "v1", Entries: []dispatchEntry{ended}}
	for _, tc := range []struct {
		workload, reason, want string
	}{
		{"prod/a", policy.ReasonDomainFragmentation, "Cooldown"},
		{"prod/b", policy.ReasonDomainFragmentation, "NodeCooldown"},
		{"prod/a", policy.ReasonNodeMaintenance, ""},
		{"prod/b", policy.ReasonNodeMaintenance, ""},
	} {
		c := pinnedCandidate(tc.workload, "source", "target")
		if tc.reason != policy.ReasonDomainFragmentation {
			c.Reason, c.RequiredTarget = tc.reason, nil
		}
		if got := dispatchBudget(capturedOwnersOf("prod/a", "prod/b"), j, c, config.Default(), testNow, nil); got != tc.want {
			t.Errorf("%s move of %s: %q, want %q", tc.reason, tc.workload, got, tc.want)
		}
	}
}

// capturedOwnersOf is a capture of InferenceServices named namespace/name,
// with the UIDs journalMove gives them.
func capturedOwnersOf(names ...string) *input.Snapshot {
	s := &input.Snapshot{}
	for _, name := range names {
		key := types.NamespacedName{Namespace: strings.Split(name, "/")[0], Name: strings.Split(name, "/")[1]}
		s.InferenceServices = append(s.InferenceServices, v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name, UID: types.UID(name + "-uid")}})
	}
	return s
}
