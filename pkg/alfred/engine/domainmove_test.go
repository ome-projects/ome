package engine

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag"
)

func readCycleRecord(t *testing.T, cl client.Reader) cycleRecord {
	t.Helper()
	var cm corev1.ConfigMap
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ome", Name: "alfred-recommendations"}, &cm); err != nil {
		t.Fatal(err)
	}
	var doc cycleRecord
	if err := json.Unmarshal([]byte(cm.Data[recommendationsKey]), &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestAFailedDomainMoveInTheJournalHoldsItsWorkloadOff(t *testing.T) {
	twoHours := testNow.Add(-2 * time.Hour)
	failed := journalMove(t, "prod/held", "n1", policy.ReasonDomainFragmentation, false, twoHours)
	evacuation := journalMove(t, "prod/evacuated", "n2", policy.ReasonNodeMaintenance, false, twoHours)
	ledger := NewLedger()
	ledger.failedMoves = journalFailedMoves(&dispatchJournal{Entries: []dispatchEntry{failed, evacuation}})
	if !ledger.RecentMoveFailed(failed.Workload, failed.WorkloadUID, testNow) {
		t.Error("a failed domain move in the journal does not hold its workload off")
	}
	if ledger.RecentMoveFailed(evacuation.Workload, evacuation.WorkloadUID, testNow) {
		t.Error("a failed evacuation holds its workload off")
	}
}

// TestARequestedDomainMoveIsReportedUnderItsPolicy follows a domain move from
// its request to the next pass. The journal entry of the request must be
// matched with the policy's own candidate, so the move is listed once.
func TestARequestedDomainMoveIsReportedUnderItsPolicy(t *testing.T) {
	loop, reporter, cl := domainMoveLoop(t, config.ModeExecute, &executableDomainMoves{})
	now := testNow
	loop.Now = func() time.Time { return now }
	var firstUUID string
	for pass := 1; pass <= 2; pass++ {
		if pass == 2 {
			now = testNow.Add(time.Second)
		}
		loop.RunOnce(context.Background())
		doc := readCycleRecord(t, reporter.Client)
		if !doc.Timestamp.Equal(now) {
			t.Fatalf("pass %d: timestamp = %v, want %v", pass, doc.Timestamp, now)
		}
		if len(doc.Recommendations) != 1 {
			t.Fatalf("pass %d: recommendations = %+v, want the one move", pass, doc.Recommendations)
		}
		got := doc.Recommendations[0]
		if got.Policy != domaindefrag.PolicyName || got.DispatchStatus != dispatchSubmitted || got.RequestUUID == "" {
			t.Fatalf("pass %d: recommendation = %+v, want the submitted request of %s", pass, got, domaindefrag.PolicyName)
		}
		if pass == 1 {
			firstUUID = got.RequestUUID
		} else if got.RequestUUID != firstUUID {
			t.Fatalf("pass 2: request UUID = %q, want %q", got.RequestUUID, firstUUID)
		}
	}
	if cl.patches != 1 {
		t.Fatalf("%d InferenceService patches, want the move requested once", cl.patches)
	}
}

// plannedMove is the advisory the domain defragmentation policy emits.
func plannedMove(workload, from string, instance int32) policy.Candidate {
	c := cand(workload, from, "target")
	c.Policy, c.Reason = domaindefrag.PolicyName, policy.ReasonDomainFragmentation
	c.Instance, c.Executable, c.AdvisoryReason = instance, false, policy.AdvisoryDomainMovePlanned
	return c
}

func TestAPlannedDomainMoveHasOneEventForEachStayInThePlan(t *testing.T) {
	r, _, recorder, cl := newTestReporter(t, recommendationsCM(nil))
	cfg := config.Default()
	now := testNow
	type advisoryRow struct {
		workload       string
		instance       int32
		fromNode       string
		advisoryReason string
	}
	// report runs one pass over the plan and counts its DomainMovePlanned
	// Events. Every move of the plan must be listed, with or without an Event.
	report := func(plan ...policy.Candidate) int {
		t.Helper()
		now = now.Add(time.Second)
		r.ReportCycle(context.Background(), plan, nil, cfg, now)
		doc := readCycleRecord(t, cl)
		if !doc.Timestamp.Equal(now) {
			t.Fatalf("timestamp = %v, want %v", doc.Timestamp, now)
		}
		want := make([]advisoryRow, len(plan))
		for i, c := range plan {
			want[i] = advisoryRow{c.Workload.String(), c.Instance, c.FromNode, c.AdvisoryReason}
		}
		got := make([]advisoryRow, len(doc.Recommendations))
		for i, rec := range doc.Recommendations {
			got[i] = advisoryRow{rec.Workload, rec.Instance, rec.FromNode, rec.AdvisoryReason}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("listed rows = %+v, want %+v", got, want)
		}
		events := 0
		for _, e := range drainEvents(recorder) {
			if strings.Contains(e, policy.AdvisoryDomainMovePlanned) {
				events++
			}
		}
		return events
	}
	first, sibling := plannedMove("prod/a", "node1", 0), plannedMove("prod/a", "node3", 1)
	other := plannedMove("prod/b", "node5", 0)

	if got := report(first); got != 1 {
		t.Fatalf("a new move: %d Events, want 1", got)
	}
	if got := report(first, sibling, other); got != 2 {
		t.Fatalf("another Instance of the workload and another workload join the plan: %d Events, want one for each new move", got)
	}
	if got := report(first, sibling, other); got != 0 {
		t.Fatalf("the plan is unchanged: %d Events, want none", got)
	}
	if got := report(sibling, other); got != 0 {
		t.Fatalf("a move left the plan: %d Events, want none", got)
	}
	if got := report(first, sibling, other); got != 1 {
		t.Fatalf("the move is planned again: %d Events, want 1", got)
	}
}

func TestOtherAdvisoriesHaveAnEventOnEveryPass(t *testing.T) {
	r, _, recorder, _ := newTestReporter(t, recommendationsCM(nil))
	lws := cand("prod/lws", "node1")
	lws.Executable, lws.AdvisoryReason = false, policy.AdvisoryLWSMigrationUnsupported
	for pass := 1; pass <= 2; pass++ {
		r.ReportCycle(context.Background(), []policy.Candidate{lws}, nil, config.Default(), testNow)
		if events := drainEvents(recorder); !hasEvent(events, policy.AdvisoryLWSMigrationUnsupported) {
			t.Fatalf("pass %d: events = %q, want the advisory reported again", pass, events)
		}
	}
}

func TestAPlannedDomainMoveHasANewEventWhenAnyHintedNodeChanges(t *testing.T) {
	r, _, recorder, _ := newTestReporter(t, recommendationsCM(nil))
	move := plannedMove("prod/gang", "node1", 0)
	for i, pass := range []struct {
		hints []string
		want  bool
	}{
		{[]string{"node2", "node3"}, true},
		{[]string{"node2", "node3"}, false},
		{[]string{"node2", "node4"}, true},
	} {
		move.HintTargetNodes = pass.hints
		r.ReportCycle(context.Background(), []policy.Candidate{move}, nil, config.Default(), testNow)
		if got := hasEvent(drainEvents(recorder), policy.AdvisoryDomainMovePlanned); got != pass.want {
			t.Fatalf("pass %d, hints %v: Event = %t, want %t", i, pass.hints, got, pass.want)
		}
	}
}
