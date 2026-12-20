package engine

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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
			f := newDomainCase(t, "b")
			f.cfg.Policies.DomainDefragmentation.MaxInFlight = 1
			f.runPlanAt(t, 0, f.moves[0])
			first := onlyJournalEntry(t, f.cl.Client)
			recordStatus(t, f.cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, f.now)
			removeRequest(t, f.cl.Client, "a", first.UUID)
			f.runPlanAt(t, time.Minute)

			cm, j, err := loadDispatchJournal(context.Background(), f.cl.Client, "ome")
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
				if err := saveDispatchJournal(context.Background(), f.cl.Client, cm, j); err != nil {
					t.Fatal(err)
				}
			}
			if tc.restart {
				f.leader = &Arbiter{Ledger: NewLedger()}
			}
			trimStatus(t, f.cl.Client)
			got := decisionFor(t, f.runPlanAt(t, tc.after, f.moves[1]), "prod/b")
			e := loadedJournal(t, f.cl.Client).Entries[0]
			if !tc.ends {
				if e.Phase != dispatchStalled || e.Reason != "AcknowledgedStatusMissing" {
					t.Fatalf("entry = %+v, want stalled AcknowledgedStatusMissing", e)
				}
				requireRejectedOrWithheld(t, got, RejectInFlightCap)
				if f.cl.patches != 1 {
					t.Fatalf("patches = %d, want 1", f.cl.patches)
				}
				return
			}
			if e.Phase != dispatchFailed || e.Reason != reasonMigrationOutcomeUnknown || !e.CompletedAt.Equal(deadline) || got.DispatchStatus != "submitted" {
				t.Fatalf("entry %+v, next move %+v; want the entry ended at its deadline and the next move submitted", e, got)
			}
			assertBreakerOutcomes(t, f.leader.Ledger, nil, nil)
			if f.leader.Ledger.RecentMoveFailed(e.Workload, e.WorkloadUID, f.now) {
				t.Errorf("prod/a held off after %s", reasonMigrationOutcomeUnknown)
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
			f := newDomainCase(t, "b")
			f.d.Simulator = feasibleSimulator(nil)
			evacuations := evacuationsOf(f.moves, policy.ReasonNodeMaintenance)
			f.runPlanAt(t, 0, evacuations[0])
			e := onlyJournalEntry(t, f.cl.Client)
			started := testNow.Add(-skew)
			deadline := started.Add(30 * time.Second)
			var ir v1beta1.InferenceReplica
			getObject(t, f.cl.Client, "prod", "a-engine", &ir)
			ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: e.Instance, FromNode: e.FromNode,
				Phase: v1beta1.MigrationPhaseAccepted, StartedAt: metav1.NewTime(started), Deadline: metav1.NewTime(deadline)}}
			updateObject(t, f.cl.Client, &ir)
			removeRequest(t, f.cl.Client, "a", e.UUID)
			f.runPlanAt(t, time.Second)
			trimStatus(t, f.cl.Client)
			f.leader = &Arbiter{Ledger: NewLedger()}
			f.runPlanAt(t, 2*time.Hour)
			j := loadedJournal(t, f.cl.Client)
			if ended := j.Entries[0]; ended.Reason != reasonMigrationOutcomeUnknown || ended.CompletedAt.Before(ended.CreatedAt) || !j.records.Requests[e.UUID].Deadline.Equal(deadline) {
				t.Fatalf("entry %+v, recorded deadline %v; want it ended no earlier than its creation and the real deadline kept", ended, j.records.Requests[e.UUID].Deadline)
			}
			health := evacuationOf(f.moves[1], policy.ReasonNodeUnhealthy)
			if got := decisionFor(t, f.runPlanAt(t, 2*time.Hour+time.Minute, health), "prod/b"); got.DispatchStatus != "submitted" {
				t.Fatalf("health evacuation %+v, want submitted", got)
			}
		})
	}
}

// replaceReplica deletes prod/a's replica and creates its replacement under
// the same name with uid and no migration rows; published says whether the
// consumer has published the replacement's status.
func replaceReplica(t *testing.T, cl client.Client, uid types.UID, published bool) {
	t.Helper()
	var ir v1beta1.InferenceReplica
	getObject(t, cl, "prod", "a-engine", &ir)
	if err := cl.Delete(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	ir.UID, ir.ResourceVersion, ir.Status.Migrations = uid, "", nil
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
			f := newDomainCase(t, "b")
			f.d.Simulator = feasibleSimulator(nil)
			evacuations := evacuationsOf(f.moves, policy.ReasonNodeMaintenance)
			f.cfg.MaxInFlightMigrations = 1
			f.runPlanAt(t, 0, evacuations[0])
			first := onlyJournalEntry(t, f.cl.Client)
			recordStatus(t, f.cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, f.now)
			removeRequest(t, f.cl.Client, "a", first.UUID)
			f.runPlanAt(t, time.Minute)
			replaceReplica(t, f.cl.Client, "replacement", tc != "status not published")

			f.leader = &Arbiter{Ledger: NewLedger()}
			second := func(after time.Duration) Decision {
				return decisionFor(t, f.runPlanAt(t, after, evacuations[1]), "prod/b")
			}
			requireWithheld(t, second(3*time.Hour), "UnresolvedRequest")
			if f.cl.patches != 1 {
				t.Fatalf("patches = %d, want 1", f.cl.patches)
			}
			switch tc {
			case "imported":
				var ir v1beta1.InferenceReplica
				getObject(t, f.cl.Client, "prod", "a-engine", &ir)
				deadline := testNow.Add(5*time.Hour + time.Minute)
				ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: first.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
					Phase: v1beta1.MigrationPhaseAccepted, Reason: policy.ReasonNodeMaintenance, StartedAt: metav1.NewTime(testNow), Deadline: metav1.NewTime(deadline)}}
				updateObject(t, f.cl.Client, &ir)
				got := second(3*time.Hour + 2*time.Minute)
				requireRejected(t, got, RejectInFlightCap)
				if f.cl.patches != 1 {
					t.Fatalf("patches = %d, want 1", f.cl.patches)
				}
				j := loadedJournal(t, f.cl.Client)
				rec := j.records.Requests[first.UUID]
				if j.Entries[0].Phase != dispatchAcknowledged || rec.Replica != "replacement" || !rec.Deadline.Equal(deadline) {
					t.Fatalf("A %+v, record %+v; want A acknowledged on the replacement with its new deadline", j.Entries[0], rec)
				}
			case "nothing to import":
				requireWithheld(t, second(3*time.Hour+9*time.Minute), "UnresolvedRequest")
				if f.cl.patches != 1 {
					t.Fatalf("patches = %d, want 1", f.cl.patches)
				}
				got := second(3*time.Hour + 11*time.Minute)
				// Pruning removes only ended entries.
				entries := loadedJournal(t, f.cl.Client).Entries
				if i := slices.IndexFunc(entries, func(e dispatchEntry) bool { return e.UUID == first.UUID }); got.DispatchStatus != "submitted" || i >= 0 && entries[i].Reason != reasonMigrationOutcomeUnknown {
					t.Fatalf("journal %+v, second evacuation %+v; want A ended and the second submitted", entries, got)
				}
			case "status not published":
				requireWithheld(t, second(4*time.Hour), "UnresolvedRequest")
				if f.cl.patches != 1 {
					t.Fatalf("patches = %d, want 1", f.cl.patches)
				}
			}
		})
	}
}

// TestAPassThatChangesNothingWritesNothing: with an acknowledged request
// whose records hold its deadline and replica, a pass that reads the same
// status row writes no journal.
func TestAPassThatChangesNothingWritesNothing(t *testing.T) {
	f := newDomainCase(t)
	f.runPlanAt(t, 0, f.moves[0])
	first := onlyJournalEntry(t, f.cl.Client)
	recordStatus(t, f.cl.Client, first.UUID, v1beta1.MigrationPhaseAccepted, f.now)
	removeRequest(t, f.cl.Client, "a", first.UUID)
	f.runPlanAt(t, time.Minute)
	j := loadedJournal(t, f.cl.Client)
	rec := j.records.Requests[first.UUID]
	if len(j.Entries) != 1 || j.Entries[0].UUID != first.UUID || j.Entries[0].Phase != dispatchAcknowledged {
		t.Fatalf("before steady pass: entries = %+v, want acknowledged %s", j.Entries, first.UUID)
	}
	if rec.Replica != first.IRUID || rec.Deadline == nil || !rec.Deadline.Equal(testNow.Add(2*time.Hour)) {
		t.Fatalf("before steady pass: record = %+v, want replica %s and 2h deadline", rec, first.IRUID)
	}
	writes := f.cl.journalWrites
	ds := f.runPlanAt(t, 2*time.Minute)
	if got := decisionFor(t, ds, "prod/a"); got.RequestUUID != first.UUID || got.DispatchStatus != dispatchAcknowledged {
		t.Fatalf("steady pass decision = %+v, want acknowledged %s", got, first.UUID)
	}
	if f.cl.journalWrites != writes {
		t.Fatalf("%d journal writes in a pass that changed nothing, want none", f.cl.journalWrites-writes)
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
			f := newDomainCase(t, "b")
			f.cfg.Policies.DomainDefragmentation.MaxInFlight = 1
			var owner v1beta1.InferenceService
			getObject(t, f.cl.Client, "prod", "a", &owner)
			owner.Spec.Decoder = &v1beta1.DecoderSpec{}
			updateObject(t, f.cl.Client, &owner)
			var decoder v1beta1.InferenceReplica
			getObject(t, f.cl.Client, "prod", "a-engine", &decoder)
			decoder.Name, decoder.UID, decoder.ResourceVersion, decoder.Spec.Component = "a-decoder", "a-decoder-uid", "", v1beta1.DecoderComponent
			createObject(t, f.cl.Client, &decoder)
			move := f.moves[0]
			move.Component = v1beta1.DecoderComponent
			e, err := newDispatchEntry(move, owner.UID, decoder.Name, decoder.UID, "fingerprint", f.now)
			if err != nil {
				t.Fatal(err)
			}
			e.LastAttempt, e.Phase = &e.CreatedAt, dispatchSubmitted
			saveEntryFor(t, f.cl.Client, e, move.Beneficiary)
			getObject(t, f.cl.Client, "prod", "a-decoder", &decoder)
			decoder.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: e.Instance, FromNode: e.FromNode,
				Phase: v1beta1.MigrationPhaseAccepted, StartedAt: metav1.NewTime(f.now), Deadline: metav1.NewTime(f.now.Add(2 * time.Hour))}}
			updateObject(t, f.cl.Client, &decoder)
			f.runPlanAt(t, time.Minute)
			if got := onlyJournalEntry(t, f.cl.Client); got.Phase != dispatchAcknowledged {
				t.Fatalf("fixture: %+v, want the decoder's move acknowledged", got)
			}

			getObject(t, f.cl.Client, "prod", "a", &owner)
			if state != "still in the spec" {
				owner.Spec.Decoder = nil
				updateObject(t, f.cl.Client, &owner)
			}
			if err := f.cl.Client.Delete(ctx, &decoder); err != nil {
				t.Fatal(err)
			}
			switch state {
			case "owner gone":
				if err := f.cl.Client.Delete(ctx, &owner); err != nil {
					t.Fatal(err)
				}
			case "retired, a replacement left":
				decoder.UID, decoder.ResourceVersion, decoder.Status.Migrations, decoder.Status.ObservedGeneration = "replacement-decoder-uid", "", nil, 0
				createObject(t, f.cl.Client, &decoder)
			}
			f.leader = &Arbiter{Ledger: NewLedger()}
			f.runPlanAt(t, 24*time.Hour)
			fresh := NewLedger()
			if _, err := f.d.LoadLedger(ctx, fresh); err != nil {
				t.Fatal(err)
			}
			entry := onlyJournalEntry(t, f.cl.Client)
			next := decisionFor(t, f.runPlanAt(t, 24*time.Hour+time.Minute, f.moves[1]), "prod/b")
			want, ends := map[string]string{"retired": reasonMigrationOutcomeUnknown, "owner gone": reasonRequestOwnerGone}[state]
			if !ends {
				if entry.Phase != dispatchStalled || entry.Reason != "AcknowledgedStatusMissing" || len(fresh.PinnedRequests()) != 1 {
					t.Fatalf("decoder's request %+v, pins %v; want stalled AcknowledgedStatusMissing and pinned", entry, fresh.PinnedRequests())
				}
				requireRejectedOrWithheld(t, next, RejectInFlightCap)
				if f.cl.patches != 0 {
					t.Fatalf("patches = %d, want 0", f.cl.patches)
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
	f := newDomainCase(t)
	f.runPlanAt(t, 0, f.moves[0])
	e := onlyJournalEntry(t, f.cl.Client)
	recordStatus(t, f.cl.Client, e.UUID, v1beta1.MigrationPhaseAccepted, f.now)
	removeRequest(t, f.cl.Client, "a", e.UUID)
	f.runPlanAt(t, time.Minute)
	j := loadedJournal(t, f.cl.Client)
	if rec := j.records.Requests[e.UUID]; j.Entries[0].Phase != dispatchAcknowledged || rec.Deadline == nil || !rec.Deadline.Equal(testNow.Add(2*time.Hour)) {
		t.Fatalf("before update: entry %+v, record deadline %v; want acknowledged with initial 2h deadline", j.Entries[0], rec.Deadline)
	}
	var ir v1beta1.InferenceReplica
	getObject(t, f.cl.Client, "prod", "a-engine", &ir)
	later := metav1.NewTime(testNow.Add(5 * time.Hour))
	ir.Status.Migrations[0].Deadline = later
	updateObject(t, f.cl.Client, &ir)
	f.runPlanAt(t, 2*time.Minute)
	j = loadedJournal(t, f.cl.Client)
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
	f := newDomainCase(t, "b")
	f.d.Simulator = feasibleSimulator(nil)
	evacuations := evacuationsOf(f.moves, policy.ReasonNodeMaintenance)
	f.d.Options.APIVersion = "v1"
	f.cfg.MaxInFlightMigrations = 1
	f.runPlanAt(t, 0, evacuations[0])
	first := onlyJournalEntry(t, f.cl.Client)
	removeRequest(t, f.cl.Client, "a", first.UUID)
	replaceReplica(t, f.cl.Client, "replacement", false)

	f.leader = &Arbiter{Ledger: NewLedger()}
	entry := func() dispatchEntry {
		t.Helper()
		return journalEntry(t, f.cl.Client, first.UUID)
	}
	held := func(after time.Duration) {
		t.Helper()
		got := decisionFor(t, f.runPlanAt(t, after, evacuations[1]), "prod/b")
		if e := entry(); e.Phase != dispatchStalled || e.Reason != "ReplicaUnavailable" {
			t.Fatalf("%s in: A %+v, want stalled ReplicaUnavailable", after, e)
		}
		requireWithheld(t, got, "UnresolvedRequest")
		if f.cl.patches != 1 {
			t.Fatalf("%s in: patches = %d, want 1", after, f.cl.patches)
		}
	}
	held(3 * time.Minute)
	// OME publishes the replacement's status thirteen minutes in.
	var ir v1beta1.InferenceReplica
	getObject(t, f.cl.Client, "prod", "a-engine", &ir)
	ir.Status.ObservedGeneration = ir.Generation
	updateObject(t, f.cl.Client, &ir)
	held(13 * time.Minute)
	// The replacement scales: its status is behind its spec, which does
	// not start the settle time again, and nothing ends while it is.
	getObject(t, f.cl.Client, "prod", "a-engine", &ir)
	ir.Generation++
	updateObject(t, f.cl.Client, &ir)
	held(18 * time.Minute)
	held(13*time.Minute + replicaImportSettle)
	ir.Status.ObservedGeneration = ir.Generation
	updateObject(t, f.cl.Client, &ir)
	f.runPlanAt(t, 14*time.Minute+replicaImportSettle, evacuations[1])
	if e := entry(); e.Phase != dispatchFailed || e.Reason != reasonRequestNotAcknowledged {
		t.Fatalf("after the import settled: A %+v, want it ended %s", e, reasonRequestNotAcknowledged)
	}
}

// TestASecondReplacementStartsTheImportWaitAgain: the replica that replaced
// A's is replaced in turn nine minutes after its status was read published.
// OME may import A into the newer one: the settle time counts from the first
// published read of that one.
func TestASecondReplacementStartsTheImportWaitAgain(t *testing.T) {
	f := newDomainCase(t, "b")
	f.d.Simulator = feasibleSimulator(nil)
	evacuations := evacuationsOf(f.moves, policy.ReasonNodeMaintenance)
	f.d.Options.APIVersion = "v1"
	f.runPlanAt(t, 0, evacuations[0])
	first := onlyJournalEntry(t, f.cl.Client)
	removeRequest(t, f.cl.Client, "a", first.UUID)
	replaceReplica(t, f.cl.Client, "replacement", true)
	f.runPlanAt(t, 3*time.Minute)

	replaceReplica(t, f.cl.Client, "second-replacement", true)
	for _, tc := range []struct {
		after time.Duration
		want  string
	}{{12 * time.Minute, dispatchStalled}, {21 * time.Minute, dispatchStalled}, {12*time.Minute + replicaImportSettle, dispatchFailed}} {
		f.runPlanAt(t, tc.after)
		if e := onlyJournalEntry(t, f.cl.Client); e.Phase != tc.want {
			t.Fatalf("%s in, the second replacement first read at 12 minutes: A %+v, want it %s", tc.after, e, tc.want)
		}
	}
}
