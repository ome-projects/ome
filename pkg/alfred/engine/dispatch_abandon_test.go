package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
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
	_, j, err := loadDispatchJournal(context.Background(), r.cl.Client, "ome")
	if err != nil {
		r.t.Fatal(err)
	}
	return j
}

// entry is the journal entry id. An entry that left the journal without its
// request stored, as an abandoned one does, is returned in phase
// dispatchAbandoned, completed when it left.
func (r *abandonRig) entry(id string) dispatchEntry {
	r.t.Helper()
	j := r.journal()
	for _, e := range j.Entries {
		if e.UUID == id {
			return e
		}
	}
	if rec, ok := j.records.Requests[id]; ok && rec.Left != nil && rec.Stored == nil {
		return dispatchEntry{UUID: id, Phase: dispatchAbandoned, CompletedAt: rec.Left}
	}
	r.t.Fatalf("no journal entry or record %s", id)
	return dispatchEntry{}
}

// only is the journal's one entry.
func (r *abandonRig) only() dispatchEntry {
	r.t.Helper()
	j := r.journal()
	if len(j.Entries) != 1 {
		r.t.Fatalf("journal entries = %+v, want one", j.Entries)
	}
	return j.Entries[0]
}

// requests lists the UUIDs of the migration requests on prod/a.
func (r *abandonRig) requests() []string {
	r.t.Helper()
	var ids []string
	for key := range r.owner().Annotations {
		if id, ok := strings.CutPrefix(key, migrationRequestPrefix); ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func (r *abandonRig) owner() *v1beta1.InferenceService {
	r.t.Helper()
	owner := &v1beta1.InferenceService{}
	if err := r.cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a"}, owner); err != nil {
		r.t.Fatal(err)
	}
	return owner
}

// consume has OME remove the request annotation id, as it does once it
// answers the request.
func (r *abandonRig) consume(id string) {
	r.t.Helper()
	owner := r.owner()
	delete(owner.Annotations, migrationRequestPrefix+id)
	if err := r.cl.Client.Update(context.Background(), owner); err != nil {
		r.t.Fatal(err)
	}
}

// record has OME record the migration of request id in phase.
func (r *abandonRig) record(id string, phase v1beta1.MigrationPhase) {
	r.t.Helper()
	var ir v1beta1.InferenceReplica
	if err := r.cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		r.t.Fatal(err)
	}
	m := v1beta1.MigrationStatus{RequestUUID: id, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
		Phase: phase, StartedAt: metav1.NewTime(testNow), Deadline: metav1.NewTime(testNow.Add(2 * time.Hour))}
	if phase.Terminal() {
		done := metav1.NewTime(r.now)
		m.CompletedAt = &done
	}
	ir.Status.Migrations = []v1beta1.MigrationStatus{m}
	if err := r.cl.Client.Update(context.Background(), &ir); err != nil {
		r.t.Fatal(err)
	}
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

// TestAPreparedRequestNoLongerWedgesDispatch follows a domain move whose
// write never reached the API server, after which its policy stopped planning
// it, so its retry cannot pass. Such an entry used to hold the serial gate
// forever, evacuations included. It is now abandoned ten minutes after its
// write attempt: kept for the record, never retried, and holding nothing.
func TestAPreparedRequestNoLongerWedgesDispatch(t *testing.T) {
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
	if e := r.entry(stale.UUID); e.Phase != dispatchAbandoned || !e.CompletedAt.Equal(r.now) {
		t.Fatalf("entry = %+v, want it abandoned now", e)
	}
	if row := decisionOf(t, ds, domaindefrag.PolicyName); row.DispatchStatus != dispatchAbandoned || row.DispatchReason != "SubmissionAbandoned" || row.RequestUUID != stale.UUID {
		t.Fatalf("journal row = %+v, want the abandoned request", row)
	}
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
	if outcomes := r.arbiter.Ledger.breaker().outcomes; len(outcomes) != 0 || r.journal().BackoffUntil != nil {
		t.Fatalf("breaker %v, backoff %v: an abandoned entry is no migration outcome", outcomes, r.journal().BackoffUntil)
	}

	// The domain move's record keeps its lane for a day after it left.
	j := r.journal()
	left := testNow.Add(dispatchAbandonTimeout)
	if j.settle(left.Add(beneficiaryMoveWindow - time.Second)); j.records.Requests[stale.UUID].Left == nil {
		t.Fatal("the abandoned move's record went before a day")
	}
	if j.settle(left.Add(beneficiaryMoveWindow)); len(j.records.Requests) != 1 {
		t.Fatalf("records = %v, want only the evacuation's", j.records.Requests)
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
		// written says whether the request reached the InferenceService.
		written bool
		// answer is what OME does with the request before Alfred looks again.
		answer func(r *abandonRig, id string)
		want   string
	}{
		{name: "after journalling, before recording a write attempt", crash: func(cl *dispatchClient) { cl.failJournalAt = 2 }, want: dispatchAbandoned},
		{name: "after recording a write attempt, before the write applied", crash: func(cl *dispatchClient) { cl.failBeforeApply = true }, want: dispatchAbandoned},
		{name: "after the write applied, before the journal recorded it", crash: func(cl *dispatchClient) { cl.failJournalAt = 3 }, written: true, want: dispatchStalled},
		{name: "after the write applied, which OME then accepted", crash: func(cl *dispatchClient) { cl.failJournalAt = 3 }, written: true,
			answer: func(r *abandonRig, id string) {
				r.consume(id)
				r.record(id, v1beta1.MigrationPhaseAccepted)
			}, want: dispatchAcknowledged},
		{name: "after the write applied, which OME then rejected", crash: func(cl *dispatchClient) { cl.failJournalAt = 3 }, written: true,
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
			if first.Phase != dispatchPrepared || !slices.Equal(r.requests(), written) {
				t.Fatalf("after the crash: entry %+v, requests %v, want a prepared entry and requests %v", first, r.requests(), written)
			}
			r.cl.failJournalAt, r.cl.failBeforeApply = 0, false
			if tc.answer != nil {
				tc.answer(r, first.UUID)
			}

			r.now = testNow.Add(dispatchAbandonTimeout)
			r.pass()
			if got := r.entry(first.UUID); got.Phase != tc.want {
				t.Fatalf("entry = %+v, want phase %s", got, tc.want)
			}

			// The move is planned again.
			r.pass(r.move)
			j := r.journal()
			if tc.want == dispatchAbandoned {
				requests := r.requests()
				if len(j.Entries) != 1 || len(requests) != 1 || requests[0] == first.UUID || requests[0] != j.Entries[0].UUID {
					t.Fatalf("journal %+v, requests %v: want the move requested once, under a new UUID", j.Entries, requests)
				}
				return
			}
			if len(j.Entries) != 1 || len(r.requests()) > 1 {
				t.Fatalf("journal %+v, requests %v: want no second request while the first is in effect", j.Entries, r.requests())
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
	r.pass()
	if e := r.entry(first.UUID); e.Phase != dispatchAbandoned {
		t.Fatalf("entry = %+v, want it abandoned ten minutes after its last write attempt", e)
	}
	r.pass(r.move)
	if requests := r.requests(); len(requests) != 1 || requests[0] == first.UUID {
		t.Fatalf("requests = %v, want the move requested once, under a new UUID", requests)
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
	replaceIt := func(r *abandonRig) { replaceReplica(r.t, r.cl.Client, true) }
	attempted := func(cl *dispatchClient) { cl.failBeforeApply = true }
	for _, tc := range []struct {
		name   string
		crash  func(*dispatchClient)
		change func(*abandonRig)
		want   string
		// recovered is the phase once owner reads succeed again, after wait.
		recovered string
		wait      time.Duration
	}{
		{name: "write attempted, owner read fails", crash: attempted, change: failReads, want: dispatchPrepared, recovered: dispatchAbandoned},
		{name: "write attempted, owner deleted", crash: attempted,
			change: deleteObject(&v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a"}}), want: dispatchAbandoned},
		{name: "write attempted, replica deleted", crash: attempted, change: deleteReplica, want: dispatchPrepared},
		{name: "write attempted, replica replaced", crash: attempted, change: replaceIt, want: dispatchPrepared,
			recovered: dispatchAbandoned, wait: replicaImportSettle},
		{name: "write applied, replica deleted", crash: func(cl *dispatchClient) { cl.failJournalAt = 3 }, change: deleteReplica, want: dispatchStalled},
		{name: "write attempted, replica no longer owned", crash: attempted, change: disownReplica, want: dispatchPrepared},
		{name: "never attempted, owner read fails", crash: func(cl *dispatchClient) { cl.failJournalAt = 2 }, change: failReads, want: dispatchAbandoned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newAbandonRig(t)
			tc.crash(r.cl)
			r.pass(r.move)
			first := r.only()
			r.cl.failJournalAt, r.cl.failBeforeApply = 0, false
			tc.change(r)

			r.now = testNow.Add(dispatchAbandonTimeout)
			r.pass()
			if got := r.entry(first.UUID); got.Phase != tc.want {
				t.Fatalf("entry = %+v, want phase %s", got, tc.want)
			}
			if tc.recovered == "" {
				return
			}
			r.reads.fail = false
			r.now = r.now.Add(tc.wait)
			r.pass()
			if got := r.entry(first.UUID); got.Phase != tc.recovered {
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
