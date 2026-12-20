package engine

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// failAttemptWrite fails the journal update that records a new intent's write
// attempt: the entry stays prepared with LastAttempt nil and nothing written.
func (c *dispatchClient) failAttemptWrite() { c.failJournalAt = c.journalWrites + 2 }

// failSubmissionCheckpoint fails the journal update that records a new intent's
// completed owner patch: the annotation is stored while the entry stays prepared.
func (c *dispatchClient) failSubmissionCheckpoint() { c.failJournalAt = c.journalWrites + 3 }

// failRetryCheckpoint fails the journal update that records a retried entry's
// completed owner patch: the annotation is stored while the entry stays prepared.
func (c *dispatchClient) failRetryCheckpoint() { c.failJournalAt = c.journalWrites + 2 }

// clearFaults clears injected journal and patch failures on the client.
func (c *dispatchClient) clearFaults() { c.failJournalAt, c.failBeforeApply = 0, false }

// abandonRig runs the dispatcher over the prediction fixture on a clock the
// test moves. Its one policy plans the candidates of each pass.
type abandonRig struct {
	t       *testing.T
	d       *Dispatcher
	cl      *dispatchClient
	reads   *ownerReads
	cfg     *config.Config
	arbiter *Arbiter
	planner *stubPolicy
	now     time.Time
	// evacuation is the fixture's maintenance evacuation of prod/a; move is
	// a domain move of the same Instance.
	evacuation, move policy.Candidate
}

func newAbandonRig(t *testing.T) *abandonRig {
	t.Helper()
	d, cl, _, evacuation, cfg, arbiter := dispatchFixture(t, false)
	r := &abandonRig{t: t, d: d, cl: cl, reads: &ownerReads{Reader: cl.Client}, cfg: cfg, arbiter: arbiter,
		planner: d.Policies[0].(*stubPolicy), now: testNow, evacuation: evacuation, move: evacuation}
	r.move.Policy, r.move.Reason = domaindefrag.PolicyName, policy.ReasonDomainFragmentation
	d.Reader = r.reads
	d.Now = func() time.Time { return r.now }
	r.move.Beneficiary = "prod/gang/engine/0@source-zone"
	addBeneficiaryGang(t, cl.Client, "prod", "gang")
	return r
}

// pass plans cs and runs one dispatcher pass on a fresh observation.
func (r *abandonRig) pass(cs ...policy.Candidate) []Decision {
	r.t.Helper()
	r.planner.out = cs
	observed, err := r.d.freshObservation(context.Background(), r.cfg)
	if err != nil {
		r.t.Fatal(err)
	}
	_, decisions := r.d.Execute(context.Background(), observed, cs, r.cfg, r.arbiter)
	return decisions
}

func (r *abandonRig) journal() *dispatchJournal {
	r.t.Helper()
	return loadedJournal(r.t, r.cl.Client)
}

// entry returns the retained journal entry id.
func (r *abandonRig) entry(id string) dispatchEntry {
	r.t.Helper()
	return journalEntry(r.t, r.cl.Client, id)
}

// assertAbandoned checks that id was reported abandoned in ds, removed from the
// journal entries, and recorded as having departed without being stored.
func (r *abandonRig) assertAbandoned(ds []Decision, id string) {
	r.t.Helper()
	row := decisionOf(r.t, ds, domaindefrag.PolicyName)
	if row.RequestUUID != id || row.DispatchStatus != dispatchAbandoned {
		r.t.Fatalf("abandonment = %s %s, want %s %s", row.RequestUUID, brief(row), id, dispatchAbandoned)
	}
	if row.DispatchReason != "SubmissionAbandoned" {
		r.t.Fatalf("reason = %s, want SubmissionAbandoned", row.DispatchReason)
	}
	j := r.journal()
	if slices.ContainsFunc(j.Entries, func(e dispatchEntry) bool { return e.UUID == id }) {
		r.t.Fatalf("abandoned entry %s retained in journal", id)
	}
	rec, ok := j.records.Requests[id]
	if !ok || rec.Left == nil || !rec.Left.Equal(r.now) {
		r.t.Fatalf("departure record = %+v (present=%t), want Left=%v", rec, ok, r.now)
	}
	if rec.Stored != nil {
		r.t.Fatalf("stored = %v, want nil", rec.Stored)
	}
}

// only is the journal's one entry.
func (r *abandonRig) only() dispatchEntry {
	r.t.Helper()
	return onlyJournalEntry(r.t, r.cl.Client)
}

// requests lists the sorted UUIDs of the migration requests on prod/a.
func (r *abandonRig) requests() []string {
	r.t.Helper()
	return slices.Sorted(maps.Keys(requestsOn(r.t, r.cl.Client, "a")))
}

// consume has OME remove the request annotation id, as it does once it
// answers the request.
func (r *abandonRig) consume(id string) {
	r.t.Helper()
	removeRequest(r.t, r.cl.Client, "a", id)
}

// record has OME record the migration of request id in phase.
func (r *abandonRig) record(id string, phase v1beta1.MigrationPhase) {
	r.t.Helper()
	recordStatus(r.t, r.cl.Client, id, phase, r.now)
}

// ownerReads fails every read of an InferenceService while fail is set.
type ownerReads struct {
	client.Reader
	fail bool
}

func (r *ownerReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1beta1.InferenceService); ok && r.fail {
		return errors.New("connection refused")
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

// decisionOf is the decision on the candidate of the named policy.
func decisionOf(t *testing.T, ds []Decision, name string) Decision {
	t.Helper()
	for _, d := range ds {
		if d.Candidate.Policy == name {
			return d
		}
	}
	t.Fatalf("no decision on a %s candidate in %+v", name, ds)
	return Decision{}
}

// TestAbandonedDomainRequestReleasesEvacuationNextPass follows a domain move
// whose write failed before applying and whose policy then stopped planning it.
// It holds its workload until abandoned after dispatchAbandonTimeout, releasing
// the workload's evacuation on the next pass with no migration outcome recorded.
func TestAbandonedDomainRequestReleasesEvacuationNextPass(t *testing.T) {
	r := newAbandonRig(t)
	r.cl.failBeforeApply = true
	r.pass(r.move)
	stale := r.only()
	if stale.Phase != dispatchPrepared || stale.LastAttempt == nil || len(r.requests()) != 0 {
		t.Fatalf("entry = %+v, requests %v: want a prepared entry and no request", stale, r.requests())
	}
	r.cl.failBeforeApply = false

	// A write of the retried entry may still land, so it holds its own
	// workload, evacuations included.
	r.now = testNow.Add(5 * time.Minute)
	ds := r.pass(r.evacuation)
	if row := decisionOf(t, ds, domaindefrag.PolicyName); row.DispatchStatus != "withheld" || row.DispatchReason != "PolicyNoLongerEligible" || row.RequestUUID != stale.UUID {
		t.Fatalf("journal row = %+v, want the retried request withheld", row)
	}
	got := decisionOf(t, ds, "nodehealth")
	if got.DispatchStatus != "withheld" || got.DispatchReason != "WorkloadBusy" {
		t.Fatalf("evacuation = %+v, want it withheld while a write of its workload may land", got)
	}
	if e := r.entry(stale.UUID); e.Phase != dispatchPrepared {
		t.Fatalf("entry = %+v, want it prepared within the abandon timeout", e)
	}

	r.now = testNow.Add(dispatchAbandonTimeout)
	ds = r.pass(r.evacuation)
	r.assertAbandoned(ds, stale.UUID)
	// The domain entry is read after the evacuations of the pass, so its
	// workload's evacuation goes out in the next pass.
	if got = decisionOf(t, ds, "nodehealth"); got.DispatchReason != "WorkloadBusy" {
		t.Fatalf("evacuation in the pass that abandons its workload's entry = %+v, want it withheld WorkloadBusy", got)
	}
	r.now = testNow.Add(dispatchAbandonTimeout + time.Minute)
	got = decisionOf(t, r.pass(r.evacuation), "nodehealth")
	if got.DispatchStatus != "submitted" || !slices.Equal(r.requests(), []string{got.RequestUUID}) {
		t.Fatalf("evacuation = %+v, requests %v: want the evacuation requested, and only it", got, r.requests())
	}
	assertBreakerOutcomes(t, r.arbiter.Ledger, nil, nil)
	if r.journal().BackoffUntil != nil {
		t.Errorf("backoff = %v, want nil", r.journal().BackoffUntil)
	}
	if until := domainBackoffUntil(r.journal(), r.d.Options.FailureBackoff); !until.IsZero() {
		t.Errorf("domain backoff = %v, want zero", until)
	}

	// The domain move's record keeps its lane for a day after it left.
	j := r.journal()
	left := testNow.Add(dispatchAbandonTimeout)
	if j.syncRecords(left.Add(beneficiaryMoveWindow - time.Second)); j.records.Requests[stale.UUID].Left == nil {
		t.Fatal("the abandoned move's record went before a day")
	}
	j.syncRecords(left.Add(beneficiaryMoveWindow))
	if _, kept := j.records.Requests[got.RequestUUID]; len(j.records.Requests) != 1 || !kept {
		t.Fatalf("records = %v, want only evacuation %s", j.records.Requests, got.RequestUUID)
	}
}

// TestEveryCrashWindowOfASubmissionResolves leaves the journal as a crash at
// each step of a submission leaves it, lets OME answer what reached it, and
// reads the entry after the abandon timeout. Only an entry none of whose
// writes is in effect is abandoned, so a move planned again is requested
// while no earlier request of it can still take effect. A request written
// and never acknowledged stays charged while its annotation stays, so its
// workload is not moved again, and its late status is taken.
func TestEveryCrashWindowOfASubmissionResolves(t *testing.T) {
	for _, tc := range []struct {
		name string
		// crash ends the first pass the way a crash in this window does.
		crash func(*dispatchClient)
		// attempted says whether LastAttempt was recorded before the crash.
		attempted bool
		// written says whether the request reached the InferenceService.
		written bool
		// answer is what OME does with the request before Alfred looks again.
		answer func(r *abandonRig, id string)
		want   string
	}{
		{name: "after journalling, before recording a write attempt", crash: (*dispatchClient).failAttemptWrite, want: dispatchAbandoned},
		{name: "after recording a write attempt, before the write applied", crash: func(cl *dispatchClient) { cl.failBeforeApply = true }, attempted: true, want: dispatchAbandoned},
		{name: "after the write applied, before the journal recorded it", crash: (*dispatchClient).failSubmissionCheckpoint, attempted: true, written: true, want: dispatchStalled},
		{name: "after the write applied, which OME then accepted", crash: (*dispatchClient).failSubmissionCheckpoint, attempted: true, written: true,
			answer: func(r *abandonRig, id string) {
				r.consume(id)
				r.record(id, v1beta1.MigrationPhaseAccepted)
			}, want: dispatchAcknowledged},
		{name: "after the write applied, which OME then rejected", crash: (*dispatchClient).failSubmissionCheckpoint, attempted: true, written: true,
			answer: func(r *abandonRig, id string) { r.consume(id) }, want: dispatchAbandoned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newAbandonRig(t)
			tc.crash(r.cl)
			r.pass(r.move)
			first := r.only()
			var written []string
			if tc.written {
				written = []string{first.UUID}
			}
			if first.Phase != dispatchPrepared || (first.LastAttempt != nil) != tc.attempted || !slices.Equal(r.requests(), written) {
				t.Fatalf("after the crash: entry %+v (attempted=%t), requests %v; want prepared (attempted=%t) and requests %v",
					first, first.LastAttempt != nil, r.requests(), tc.attempted, written)
			}
			r.cl.clearFaults()
			if tc.answer != nil {
				tc.answer(r, first.UUID)
			}

			r.now = testNow.Add(dispatchAbandonTimeout)
			ds := r.pass()
			if tc.want == dispatchAbandoned {
				r.assertAbandoned(ds, first.UUID)
			} else if got := r.entry(first.UUID); got.Phase != tc.want {
				t.Fatalf("entry = %+v, want phase %s", got, tc.want)
			}

			// The move is planned again.
			ds = r.pass(r.move)
			j := r.journal()
			if tc.want == dispatchAbandoned {
				got := decisionOf(t, ds, r.move.Policy)
				if got.DispatchStatus != dispatchSubmitted || got.RequestUUID == "" || got.RequestUUID == first.UUID {
					t.Fatalf("planned again = %s (uuid=%s), want submitted under a new UUID (not %s)", brief(got), got.RequestUUID, first.UUID)
				}
				entry := onlyJournalEntry(t, r.cl.Client)
				if entry.UUID != got.RequestUUID || entry.Phase != dispatchSubmitted {
					t.Fatalf("journal entry = %+v, want submitted %s", entry, got.RequestUUID)
				}
				want := map[string]string{entry.UUID: entry.Payload}
				if reqs := requestsOn(t, r.cl.Client, "a"); !maps.Equal(reqs, want) {
					t.Fatalf("requests = %v, want %v", reqs, want)
				}
				return
			}
			if len(j.Entries) != 1 || j.Entries[0].UUID != first.UUID {
				t.Fatalf("journal = %+v, want only %s", j.Entries, first.UUID)
			}
			wantReqs := map[string]string{}
			if tc.answer == nil {
				wantReqs[first.UUID] = first.Payload
			}
			if reqs := requestsOn(t, r.cl.Client, "a"); !maps.Equal(reqs, wantReqs) {
				t.Fatalf("requests = %v, want %v", reqs, wantReqs)
			}
			if tc.answer == nil {
				r.consume(first.UUID)
			}
			r.now = r.now.Add(time.Minute)
			r.record(first.UUID, v1beta1.MigrationPhaseCompleted)
			r.pass()
			if got := r.entry(first.UUID); got.Phase != dispatchCompleted {
				t.Fatalf("entry = %+v, want its late status taken", got)
			}
		})
	}
}

// TestAnEntryIsAbandonedTenMinutesAfterItsLastWriteAttempt retries a move
// whose writes keep failing. Retries stop at the abandon timeout, and the
// entry is abandoned only once its last write attempt is as old, when no
// write of it can still land.
func TestAnEntryIsAbandonedTenMinutesAfterItsLastWriteAttempt(t *testing.T) {
	r := newAbandonRig(t)
	r.cl.failBeforeApply = true
	r.pass(r.move)
	r.now = testNow.Add(5 * time.Minute)
	r.pass(r.move)
	first := r.only()
	if first.Phase != dispatchPrepared || !first.LastAttempt.Equal(r.now) || r.cl.patches != 2 {
		t.Fatalf("entry = %+v after %d write attempts, want a retry at five minutes", first, r.cl.patches)
	}
	r.cl.failBeforeApply = false

	r.now = testNow.Add(dispatchAbandonTimeout)
	row := decisionOf(t, r.pass(r.move), domaindefrag.PolicyName)
	if e := r.entry(first.UUID); e.Phase != dispatchPrepared || row.DispatchReason != "UnresolvedRequest" || r.cl.patches != 2 {
		t.Fatalf("entry = %+v, row %+v, %d write attempts: want no retry and no abandonment yet", e, row, r.cl.patches)
	}

	r.now = first.LastAttempt.Add(dispatchAbandonTimeout)
	r.assertAbandoned(r.pass(), first.UUID)
	ds := r.pass(r.move)
	got := decisionOf(t, ds, r.move.Policy)
	if got.DispatchStatus != dispatchSubmitted || got.RequestUUID == "" || got.RequestUUID == first.UUID {
		t.Fatalf("planned again = %s (uuid=%s), want submitted under a new UUID (not %s)", brief(got), got.RequestUUID, first.UUID)
	}
	entry := r.only()
	if entry.UUID != got.RequestUUID || entry.Phase != dispatchSubmitted {
		t.Fatalf("journal = %+v, want submitted %s", entry, got.RequestUUID)
	}
	want := map[string]string{entry.UUID: entry.Payload}
	if reqs := requestsOn(t, r.cl.Client, "a"); !maps.Equal(reqs, want) {
		t.Fatalf("requests = %v, want %v", reqs, want)
	}
}

// TestAnEntryIsAbandonedOnlyOnADefinitiveRead abandons an entry whose write
// may have applied only when a read shows that no request of it is in
// effect, such as its InferenceService being gone. A failed read shows
// nothing, unless no write was ever attempted. Nor does a replica that is
// gone or replaced: OME may have taken the request on it, and imports an
// unfinished move into its replacement.
func TestAnEntryIsAbandonedOnlyOnADefinitiveRead(t *testing.T) {
	failReads := func(r *abandonRig) { r.reads.fail = true }
	deleteObject := func(obj client.Object) func(*abandonRig) {
		return func(r *abandonRig) {
			if err := r.cl.Client.Delete(context.Background(), obj); err != nil {
				r.t.Fatal(err)
			}
		}
	}
	deleteReplica := deleteObject(&v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a-engine"}})
	disownReplica := func(r *abandonRig) {
		var ir v1beta1.InferenceReplica
		if err := r.cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
			r.t.Fatal(err)
		}
		ir.OwnerReferences = nil
		if err := r.cl.Client.Update(context.Background(), &ir); err != nil {
			r.t.Fatal(err)
		}
	}
	replaceIt := func(r *abandonRig) { replaceReplica(r.t, r.cl.Client, "replacement", true) }
	attempted := func(cl *dispatchClient) { cl.failBeforeApply = true }
	for _, tc := range []struct {
		name      string
		crash     func(*dispatchClient)
		attempted bool
		written   bool
		change    func(*abandonRig)
		want      string
		// recovered is the phase once owner reads succeed again, after wait.
		recovered string
		wait      time.Duration
	}{
		{name: "write attempted, owner read fails", crash: attempted, attempted: true, change: failReads, want: dispatchPrepared, recovered: dispatchAbandoned},
		{name: "write attempted, owner deleted", crash: attempted, attempted: true,
			change: deleteObject(&v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a"}}), want: dispatchAbandoned},
		{name: "write attempted, replica deleted", crash: attempted, attempted: true, change: deleteReplica, want: dispatchPrepared},
		{name: "write attempted, replica replaced", crash: attempted, attempted: true, change: replaceIt, want: dispatchPrepared,
			recovered: dispatchAbandoned, wait: replicaImportSettle},
		{name: "write applied, replica deleted", crash: (*dispatchClient).failSubmissionCheckpoint, attempted: true, written: true, change: deleteReplica, want: dispatchStalled},
		{name: "write attempted, replica no longer owned", crash: attempted, attempted: true, change: disownReplica, want: dispatchPrepared},
		{name: "never attempted, owner read fails", crash: (*dispatchClient).failAttemptWrite, change: failReads, want: dispatchAbandoned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newAbandonRig(t)
			tc.crash(r.cl)
			r.pass(r.move)
			first := r.only()
			if first.Phase != dispatchPrepared || (first.LastAttempt != nil) != tc.attempted || (len(r.requests()) == 1) != tc.written {
				t.Fatalf("after crash: entry %+v (attempted=%t), requests %v; want prepared (attempted=%t, written=%t)",
					first, first.LastAttempt != nil, r.requests(), tc.attempted, tc.written)
			}
			r.cl.clearFaults()
			tc.change(r)

			r.now = testNow.Add(dispatchAbandonTimeout)
			ds := r.pass()
			if tc.want == dispatchAbandoned {
				r.assertAbandoned(ds, first.UUID)
			} else if got := r.entry(first.UUID); got.Phase != tc.want {
				t.Fatalf("entry = %+v, want phase %s", got, tc.want)
			}
			if tc.recovered == "" {
				return
			}
			r.reads.fail = false
			r.now = r.now.Add(tc.wait)
			ds = r.pass()
			if tc.recovered == dispatchAbandoned {
				r.assertAbandoned(ds, first.UUID)
			} else if got := r.entry(first.UUID); got.Phase != tc.recovered {
				t.Fatalf("entry = %+v once reads succeed, %s later, want phase %s", got, tc.wait, tc.recovered)
			}
		})
	}
}

func TestDispatchEntryAbandonableNeedsTheTimeoutSinceCreationAndLastAttempt(t *testing.T) {
	attempt := dispatchTestTime.Add(4 * time.Minute)
	for _, tc := range []struct {
		name    string
		phase   string
		attempt *time.Time
		since   time.Duration
		want    bool
	}{
		{name: "never attempted, before the timeout", phase: dispatchPrepared, since: dispatchAbandonTimeout - time.Nanosecond},
		{name: "never attempted, at the timeout", phase: dispatchPrepared, since: dispatchAbandonTimeout, want: true},
		{name: "attempted, the timeout after creation", phase: dispatchPrepared, attempt: &attempt, since: dispatchAbandonTimeout},
		{name: "attempted, the timeout after the attempt", phase: dispatchPrepared, attempt: &attempt, since: 4*time.Minute + dispatchAbandonTimeout, want: true},
		{name: "submitted", phase: dispatchSubmitted, attempt: &attempt, since: 24 * time.Hour},
		{name: "stalled", phase: dispatchStalled, attempt: &attempt, since: 24 * time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := validDispatchEntry()
			e.Phase, e.LastAttempt = tc.phase, tc.attempt
			if got := e.abandonable(dispatchTestTime.Add(tc.since)); got != tc.want {
				t.Fatalf("abandonable = %t, want %t", got, tc.want)
			}
		})
	}
}
