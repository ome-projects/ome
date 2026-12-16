package engine

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// trimStatus removes every migration status row of prod/a's replica, as the
// consumer trims finished records.
func trimStatus(t *testing.T, cl client.Client) {
	t.Helper()
	var ir v1beta1.InferenceReplica
	getObject(t, cl, "prod", "a-engine", &ir)
	ir.Status.Migrations = nil
	updateObject(t, cl, &ir)
}

// TestATrimmedStatusEndsItsRequestAfterTheDeadline: OME accepted a domain
// move, whose migration it ends two hours after it started, and later its
// status row is gone. Until the deadline and the clock skew have passed the
// request keeps its slot; then it ends at its deadline, with no outcome
// counted and its workload not held off, and the next move is requested. A
// new leader between the acceptance and the trim reads the deadline from the
// journal's records. A request accepted before deadlines were recorded keeps
// its slot.
func TestATrimmedStatusEndsItsRequestAfterTheDeadline(t *testing.T) {
	deadline := testNow.Add(2 * time.Hour)
	for _, tc := range []struct {
		name       string
		after      time.Duration
		restart    bool
		noDeadline bool
		ends       bool
	}{
		{name: "before the deadline", after: time.Hour},
		{name: "within the clock skew", after: 2*time.Hour + 30*time.Second},
		{name: "past the deadline", after: 2*time.Hour + 2*time.Minute, ends: true},
		{name: "new leader before the trim", after: 2*time.Hour + 2*time.Minute, restart: true, ends: true},
		{name: "no recorded deadline", after: 2*time.Hour + 2*time.Minute, noDeadline: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			cfg.Policies.DomainDefragmentation.MaxInFlight = 1
			now := testNow
			d.Now = func() time.Time { return now }
			clockedPass(t, d, cfg, a, &now, 0, moves[0])
			first := onlyJournalEntry(t, cl.Client)
			recordStatus(t, cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, now)
			removeRequest(t, cl.Client, "a", first.UUID)
			clockedPass(t, d, cfg, a, &now, time.Minute)

			cm, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
			if err != nil {
				t.Fatal(err)
			}
			if got := j.records.Requests[first.UUID].Deadline; got == nil || !got.Equal(deadline) || strings.Contains(cm.Data[dispatchStateKey], "deadline") {
				t.Fatalf("recorded deadline %v, state %s; want %v in the records only", got, cm.Data[dispatchStateKey], deadline)
			}
			if tc.noDeadline {
				rec := j.records.Requests[first.UUID]
				rec.Deadline = nil
				j.records.Requests[first.UUID] = rec
				if err := saveDispatchJournal(context.Background(), cl.Client, cm, j); err != nil {
					t.Fatal(err)
				}
			}
			if tc.restart {
				a = &Arbiter{Ledger: NewLedger()}
			}
			trimStatus(t, cl.Client)
			got := decisionFor(t, clockedPass(t, d, cfg, a, &now, tc.after, moves[1]), "prod/b")
			e := loadedJournal(t, cl.Client).Entries[0]
			if !tc.ends {
				if e.Phase != dispatchStalled || e.Reason != "AcknowledgedStatusMissing" || got.DispatchStatus == "submitted" {
					t.Fatalf("entry %+v, next move %+v; want the entry stalled and holding its slot", e, got)
				}
				return
			}
			if e.Phase != dispatchFailed || e.Reason != reasonMigrationOutcomeUnknown || !e.CompletedAt.Equal(deadline) || got.DispatchStatus != "submitted" {
				t.Fatalf("entry %+v, next move %+v; want the entry ended at its deadline and the next move submitted", e, got)
			}
			if len(a.Ledger.domainBreaker.outcomes) != 0 || a.Ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, now) {
				t.Fatalf("domain breaker outcomes %v; want none counted and prod/a not held off", a.Ledger.domainBreaker.outcomes)
			}
		})
	}
}

// TestAShortDeadlineBehindAlfredsClockEndsCleanly: OME's clock runs 50 s
// behind Alfred's and its readiness timeout is 30 s, so the deadline of the
// row it writes is 20 s before Alfred journaled the request. Once the row is
// trimmed the request ends at its creation time, the records keep the real
// deadline, and two hours later a health evacuation is submitted.
func TestAShortDeadlineBehindAlfredsClockEndsCleanly(t *testing.T) {
	for _, skew := range []time.Duration{0, 50 * time.Second} {
		t.Run(skew.String(), func(t *testing.T) {
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			evacuations := evacuations(d, moves)
			now := testNow
			d.Now = func() time.Time { return now }
			clockedPass(t, d, cfg, a, &now, 0, evacuations[0])
			e := onlyJournalEntry(t, cl.Client)
			started := testNow.Add(-skew)
			deadline := started.Add(30 * time.Second)
			var ir v1beta1.InferenceReplica
			getObject(t, cl.Client, "prod", "a-engine", &ir)
			ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: e.Instance, FromNode: e.FromNode,
				Phase: v1beta1.MigrationPhaseAccepted, StartedAt: metav1.NewTime(started), Deadline: metav1.NewTime(deadline)}}
			updateObject(t, cl.Client, &ir)
			removeRequest(t, cl.Client, "a", e.UUID)
			clockedPass(t, d, cfg, a, &now, time.Second)
			trimStatus(t, cl.Client)
			a = &Arbiter{Ledger: NewLedger()}
			clockedPass(t, d, cfg, a, &now, 2*time.Hour)
			j := loadedJournal(t, cl.Client)
			if ended := j.Entries[0]; ended.Reason != reasonMigrationOutcomeUnknown || ended.CompletedAt.Before(ended.CreatedAt) || !j.records.Requests[e.UUID].Deadline.Equal(deadline) {
				t.Fatalf("entry %+v, recorded deadline %v; want it ended no earlier than its creation and the real deadline kept", ended, j.records.Requests[e.UUID].Deadline)
			}
			health := evacuations[1]
			health.Reason = policy.ReasonNodeUnhealthy
			if got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 2*time.Hour+time.Minute, health), "prod/b"); got.DispatchStatus != "submitted" {
				t.Fatalf("health evacuation %+v, want submitted", got)
			}
		})
	}
}

// replaceReplica deletes prod/a's replica and creates its replacement under
// the same name, with no migration rows; published says whether the
// consumer has published the replacement's status.
func replaceReplica(t *testing.T, cl client.Client, published bool) {
	t.Helper()
	var ir v1beta1.InferenceReplica
	getObject(t, cl, "prod", "a-engine", &ir)
	if err := cl.Delete(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	ir.UID, ir.ResourceVersion, ir.Status.Migrations = "replacement", "", nil
	if !published {
		ir.Status.ObservedGeneration = 0
	}
	createObject(t, cl, &ir)
}

// TestARequestOnAReplacedReplicaWaitsForTheImport: OME accepted evacuation A
// with a two-hour deadline, at an in-flight cap of one; later A's replica is
// replaced by one with no migration rows yet. OME imports unfinished moves
// into a replacement from its audit record, with a fresh deadline, so its
// empty status alone does not end A: A keeps its slot until the replacement's
// status is published and it was seen for the import's settle time. When OME
// imports A, A is acknowledged again with the new deadline.
func TestARequestOnAReplacedReplicaWaitsForTheImport(t *testing.T) {
	for _, tc := range []string{"imported", "nothing to import", "status not published"} {
		t.Run(tc, func(t *testing.T) {
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			evacuations := evacuations(d, moves)
			cfg.MaxInFlightMigrations = 1
			now := testNow
			d.Now = func() time.Time { return now }
			clockedPass(t, d, cfg, a, &now, 0, evacuations[0])
			first := onlyJournalEntry(t, cl.Client)
			recordStatus(t, cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, now)
			removeRequest(t, cl.Client, "a", first.UUID)
			clockedPass(t, d, cfg, a, &now, time.Minute)
			replaceReplica(t, cl.Client, tc != "status not published")

			a = &Arbiter{Ledger: NewLedger()}
			second := func(after time.Duration) Decision {
				return decisionFor(t, clockedPass(t, d, cfg, a, &now, after, evacuations[1]), "prod/b")
			}
			if got := second(3 * time.Hour); got.DispatchStatus == "submitted" {
				t.Fatalf("second evacuation beside A on a replica not yet imported: %+v, want it withheld", got)
			}
			switch tc {
			case "imported":
				var ir v1beta1.InferenceReplica
				getObject(t, cl.Client, "prod", "a-engine", &ir)
				deadline := testNow.Add(5*time.Hour + time.Minute)
				ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: first.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
					Phase: v1beta1.MigrationPhaseAccepted, Reason: policy.ReasonNodeMaintenance, StartedAt: metav1.NewTime(testNow), Deadline: metav1.NewTime(deadline)}}
				updateObject(t, cl.Client, &ir)
				got := second(3*time.Hour + 2*time.Minute)
				j := loadedJournal(t, cl.Client)
				rec := j.records.Requests[first.UUID]
				if got.DispatchStatus == "submitted" || j.Entries[0].Phase != dispatchAcknowledged || rec.Replica != "replacement" || !rec.Deadline.Equal(deadline) {
					t.Fatalf("second evacuation %+v, A %+v, record %+v; want A acknowledged on the replacement with its new deadline", got, j.Entries[0], rec)
				}
			case "nothing to import":
				if got := second(3*time.Hour + 9*time.Minute); got.DispatchStatus == "submitted" {
					t.Fatalf("second evacuation before the import settled: %+v, want it withheld", got)
				}
				got := second(3*time.Hour + 11*time.Minute)
				// Pruning removes only ended entries.
				entries := loadedJournal(t, cl.Client).Entries
				if i := slices.IndexFunc(entries, func(e dispatchEntry) bool { return e.UUID == first.UUID }); got.DispatchStatus != "submitted" || i >= 0 && entries[i].Reason != reasonMigrationOutcomeUnknown {
					t.Fatalf("journal %+v, second evacuation %+v; want A ended and the second submitted", entries, got)
				}
			case "status not published":
				if got := second(4 * time.Hour); got.DispatchStatus == "submitted" {
					t.Fatalf("second evacuation beside a replacement whose status OME has not published: %+v, want it withheld", got)
				}
			}
		})
	}
}

// TestAPassThatChangesNothingWritesNothing: with an acknowledged request
// whose records hold its deadline and replica, a pass that reads the same
// status row writes no journal.
func TestAPassThatChangesNothingWritesNothing(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	first := onlyJournalEntry(t, cl.Client)
	recordStatus(t, cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, now)
	removeRequest(t, cl.Client, "a", first.UUID)
	clockedPass(t, d, cfg, a, &now, time.Minute)
	writes := cl.journalWrites
	clockedPass(t, d, cfg, a, &now, 2*time.Minute)
	if cl.journalWrites != writes {
		t.Fatalf("%d journal writes in a pass that changed nothing, want none", cl.journalWrites-writes)
	}
}

// TestARequestOfARetiredComponentEnds: OME accepted a domain move of
// prod/a's decoder, with a two-hour deadline, at an in-flight cap of one.
// The service then drops its decoder, and the decoder's replica goes. A day
// later the request ends with its outcome unknown, its pin goes, and the
// next domain move is submitted; so it does when the owner goes too. It keeps
// its slot while the spec still has the decoder, or while a replacement
// decoder replica is left.
func TestARequestOfARetiredComponentEnds(t *testing.T) {
	for _, state := range []string{"retired", "owner gone", "still in the spec", "retired, a replacement left"} {
		t.Run(state, func(t *testing.T) {
			ctx := context.Background()
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			cfg.Policies.DomainDefragmentation.MaxInFlight = 1
			now := testNow
			d.Now = func() time.Time { return now }
			var owner v1beta1.InferenceService
			getObject(t, cl.Client, "prod", "a", &owner)
			owner.Spec.Decoder = &v1beta1.DecoderSpec{}
			updateObject(t, cl.Client, &owner)
			var decoder v1beta1.InferenceReplica
			getObject(t, cl.Client, "prod", "a-engine", &decoder)
			decoder.Name, decoder.UID, decoder.ResourceVersion, decoder.Spec.Component = "a-decoder", "a-decoder-uid", "", v1beta1.DecoderComponent
			createObject(t, cl.Client, &decoder)
			move := moves[0]
			move.Component = v1beta1.DecoderComponent
			e, err := newDispatchEntry(move, owner.UID, decoder.Name, decoder.UID, "fingerprint", now)
			if err != nil {
				t.Fatal(err)
			}
			e.LastAttempt, e.Phase = &e.CreatedAt, dispatchSubmitted
			saveEntryFor(t, cl.Client, e, move.Beneficiary)
			getObject(t, cl.Client, "prod", "a-decoder", &decoder)
			decoder.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: e.Instance, FromNode: e.FromNode,
				Phase: v1beta1.MigrationPhaseAccepted, StartedAt: metav1.NewTime(now), Deadline: metav1.NewTime(now.Add(2 * time.Hour))}}
			updateObject(t, cl.Client, &decoder)
			clockedPass(t, d, cfg, a, &now, time.Minute)
			if got := onlyJournalEntry(t, cl.Client); got.Phase != dispatchAcknowledged {
				t.Fatalf("fixture: %+v, want the decoder's move acknowledged", got)
			}

			getObject(t, cl.Client, "prod", "a", &owner)
			if state != "still in the spec" {
				owner.Spec.Decoder = nil
				updateObject(t, cl.Client, &owner)
			}
			if err := cl.Client.Delete(ctx, &decoder); err != nil {
				t.Fatal(err)
			}
			switch state {
			case "owner gone":
				if err := cl.Client.Delete(ctx, &owner); err != nil {
					t.Fatal(err)
				}
			case "retired, a replacement left":
				decoder.UID, decoder.ResourceVersion, decoder.Status.Migrations, decoder.Status.ObservedGeneration = "replacement-decoder-uid", "", nil, 0
				createObject(t, cl.Client, &decoder)
			}
			a = &Arbiter{Ledger: NewLedger()}
			clockedPass(t, d, cfg, a, &now, 24*time.Hour)
			fresh := NewLedger()
			if _, err := d.LoadLedger(ctx, fresh); err != nil {
				t.Fatal(err)
			}
			entry := onlyJournalEntry(t, cl.Client)
			next := decisionFor(t, clockedPass(t, d, cfg, a, &now, 24*time.Hour+time.Minute, moves[1]), "prod/b")
			want, ends := map[string]string{"retired": reasonMigrationOutcomeUnknown, "owner gone": reasonRequestOwnerGone}[state]
			if !ends {
				if entry.terminal() || len(fresh.PinnedRequests()) != 1 || next.DispatchStatus == "submitted" {
					t.Fatalf("decoder's request %+v, pins %v, next move %+v; want the request still holding its slot", entry, fresh.PinnedRequests(), next)
				}
				return
			}
			if !entry.terminal() || entry.Reason != want || len(fresh.PinnedRequests()) != 0 || next.DispatchStatus != "submitted" {
				t.Fatalf("decoder's request %+v, pins %v, next move %+v; want it ended %s, unpinned, and the next move submitted", entry, fresh.PinnedRequests(), next, want)
			}
		})
	}
}

// TestAFreshDeadlineIsKeptWhileTheRequestStaysAcknowledged: the consumer
// imports an acknowledged request again with a later deadline; the entry
// stays acknowledged, and the records keep the later deadline.
func TestAFreshDeadlineIsKeptWhileTheRequestStaysAcknowledged(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	e := onlyJournalEntry(t, cl.Client)
	recordStatus(t, cl.Client, e.UUID, v1beta1.MigrationPhaseAccepted, now)
	removeRequest(t, cl.Client, "a", e.UUID)
	clockedPass(t, d, cfg, a, &now, time.Minute)
	var ir v1beta1.InferenceReplica
	getObject(t, cl.Client, "prod", "a-engine", &ir)
	later := metav1.NewTime(testNow.Add(5 * time.Hour))
	ir.Status.Migrations[0].Deadline = later
	updateObject(t, cl.Client, &ir)
	clockedPass(t, d, cfg, a, &now, 2*time.Minute)
	j := loadedJournal(t, cl.Client)
	if rec := j.records.Requests[e.UUID]; j.Entries[0].Phase != dispatchAcknowledged || rec.Deadline == nil || !rec.Deadline.Equal(later.Time) {
		t.Fatalf("entry %+v, record deadline %v; want it acknowledged with deadline %v", j.Entries[0], rec.Deadline, later.Time)
	}
}

// TestARequestNeverSeenAcknowledgedWaitsForTheImport: OME accepted evacuation
// A and removed its annotation, and A's replica was replaced before Alfred
// read its status. No annotation and no row do not show A refused: OME
// imports an unfinished move into the replacement. A keeps its slot, at an
// in-flight cap of one, while the replacement's status is not published, and
// for the import's settle time from when Alfred first reads it published,
// whatever it reads in between; only then does it end as not acknowledged.
func TestARequestNeverSeenAcknowledgedWaitsForTheImport(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
	evacuations := evacuations(d, moves)
	d.Options.APIVersion = "v1"
	cfg.MaxInFlightMigrations = 1
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, evacuations[0])
	first := onlyJournalEntry(t, cl.Client)
	removeRequest(t, cl.Client, "a", first.UUID)
	replaceReplica(t, cl.Client, false)

	a = &Arbiter{Ledger: NewLedger()}
	entry := func() dispatchEntry {
		entries := loadedJournal(t, cl.Client).Entries
		return entries[slices.IndexFunc(entries, func(e dispatchEntry) bool { return e.UUID == first.UUID })]
	}
	held := func(after time.Duration) {
		t.Helper()
		got := decisionFor(t, clockedPass(t, d, cfg, a, &now, after, evacuations[1]), "prod/b")
		if e := entry(); got.DispatchStatus == "submitted" || e.Phase != dispatchStalled {
			t.Fatalf("%s in: A %+v, second evacuation %+v; want A stalled with its slot while OME may import it", after, e, got)
		}
	}
	held(3 * time.Minute)
	// OME publishes the replacement's status thirteen minutes in.
	var ir v1beta1.InferenceReplica
	getObject(t, cl.Client, "prod", "a-engine", &ir)
	ir.Status.ObservedGeneration = ir.Generation
	updateObject(t, cl.Client, &ir)
	held(13 * time.Minute)
	// The replacement scales: its status is behind its spec, which does
	// not start the settle time again, and nothing ends while it is.
	getObject(t, cl.Client, "prod", "a-engine", &ir)
	ir.Generation++
	updateObject(t, cl.Client, &ir)
	held(18 * time.Minute)
	held(13*time.Minute + replicaImportSettle)
	ir.Status.ObservedGeneration = ir.Generation
	updateObject(t, cl.Client, &ir)
	clockedPass(t, d, cfg, a, &now, 14*time.Minute+replicaImportSettle, evacuations[1])
	if e := entry(); e.Phase != dispatchFailed || e.Reason != reasonRequestNotAcknowledged {
		t.Fatalf("after the import settled: A %+v, want it ended %s", e, reasonRequestNotAcknowledged)
	}
}

// TestASecondReplacementStartsTheImportWaitAgain: the replica that replaced
// A's is replaced in turn nine minutes after its status was read published.
// OME may import A into the newer one: the settle time counts from the first
// published read of that one.
func TestASecondReplacementStartsTheImportWaitAgain(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
	evacuations := evacuations(d, moves)
	d.Options.APIVersion = "v1"
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, evacuations[0])
	first := onlyJournalEntry(t, cl.Client)
	removeRequest(t, cl.Client, "a", first.UUID)
	replaceReplica(t, cl.Client, true)
	clockedPass(t, d, cfg, a, &now, 3*time.Minute)

	var ir v1beta1.InferenceReplica
	getObject(t, cl.Client, "prod", "a-engine", &ir)
	if err := cl.Client.Delete(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	ir.UID, ir.ResourceVersion = "second-replacement", ""
	createObject(t, cl.Client, &ir)
	for _, tc := range []struct {
		after time.Duration
		want  string
	}{{12 * time.Minute, dispatchStalled}, {21 * time.Minute, dispatchStalled}, {12*time.Minute + replicaImportSettle, dispatchFailed}} {
		clockedPass(t, d, cfg, a, &now, tc.after)
		if e := onlyJournalEntry(t, cl.Client); e.Phase != tc.want {
			t.Fatalf("%s in, the second replacement first read at 12 minutes: A %+v, want it %s", tc.after, e, tc.want)
		}
	}
}
