package engine

import (
	"cmp"
	"context"
	"reflect"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// reconcileDispatches reconciles the unresolved entries want selects.
func (d *Dispatcher) reconcileDispatches(ctx context.Context, j *dispatchJournal, want func(dispatchEntry) bool) []dispatchEntry {
	var reports []dispatchEntry
	for i := range j.Entries {
		e := &j.Entries[i]
		if e.terminal() || !want(*e) {
			continue
		}
		before, was := *e, j.record(*e)
		rec := was
		d.reconcileDispatch(ctx, e, &rec)
		if !reflect.DeepEqual(was, rec) {
			if j.records == nil {
				j.records = newDispatchRecords()
			}
			j.records.Requests[e.UUID] = rec
		}
		// A domain defragmentation move backs off only its own kind
		// (domainBackoffUntil).
		if (e.failedMove() || e.Phase == dispatchStalled) && !j.domain(*e) {
			if before.Phase != e.Phase {
				until := d.now().Add(d.Options.FailureBackoff)
				j.BackoffUntil = &until
			}
		}
		if !reflect.DeepEqual(before, *e) || !e.terminal() {
			reports = append(reports, *e)
		}
	}
	j.Entries = slices.DeleteFunc(j.Entries, func(e dispatchEntry) bool { return e.Phase == dispatchAbandoned })
	return reports
}

// breakerOutcome is the outcome e counts toward its kind's circuit breaker:
// its terminal one, or a failure once it was not acknowledged in time. Each
// request counts once (requestRecord.Counted).
func breakerOutcome(e dispatchEntry) (success, counts bool) {
	switch {
	case e.Phase == dispatchCompleted:
		return true, true
	case e.failedMove(), e.Phase == dispatchStalled && e.Reason == reasonAcknowledgementTimeout:
		return false, true
	}
	return false, false
}

// requestEvidence is what reads show of a request on its owner.
type requestEvidence int

const (
	// evidenceUnknown: no read shows whether the request is there.
	evidenceUnknown requestEvidence = iota
	// evidencePresent: its annotation is on its owner.
	evidencePresent
	// evidenceAbsent: definitive reads show no annotation and no status of
	// it, so it cannot run.
	evidenceAbsent
)

// reconcileDispatch reconciles entry e with what reads show of its request,
// and keeps in its record rec what later passes need.
func (d *Dispatcher) reconcileDispatch(ctx context.Context, e *dispatchEntry, rec *requestRecord) {
	var owner v1beta1.InferenceService
	if err := d.Reader.Get(ctx, e.Workload, &owner); err != nil || owner.UID != e.WorkloadUID {
		// A request lives and ends with the object it was written to.
		evidence := evidenceUnknown
		if err == nil || apierrors.IsNotFound(err) {
			evidence = evidenceAbsent
		}
		if evidence == evidenceAbsent && e.AcknowledgedAt != nil && d.replicaGone(ctx, e) {
			now := d.now()
			e.Phase, e.Reason, e.CompletedAt = dispatchFailed, reasonRequestOwnerGone, &now
			return
		}
		d.stallOrEnd(e, reasonOwnerUnavailable, evidence)
		return
	}
	got := d.requestRows(ctx, &owner, e)
	rows, stall := got.rows, got.stall
	if !got.definitive {
		d.stallOrEnd(e, stall, evidenceUnknown)
		return
	}
	if len(rows) > 1 {
		d.stallAfterDeadline(e, reasonMigrationStatusInvalid)
		return
	}
	if len(rows) == 1 {
		rec.Replica = got.carriers[0]
		d.observeStatus(e, rec, &rows[0])
		return
	}
	retired := v1beta1.ServiceRoles(&owner.Spec).View(e.Component) == nil
	if e.AcknowledgedAt != nil {
		d.noteReplacements(e, rec, got.view)
		if d.migrationEnded(e, rec, got.view, retired) {
			// The journal's completion time is never before the request.
			ended := *rec.Deadline
			if ended.Before(e.CreatedAt) {
				ended = e.CreatedAt
			}
			e.Phase, e.Reason, e.CompletedAt = dispatchFailed, reasonMigrationOutcomeUnknown, &ended
			return
		}
		e.Phase = dispatchStalled
		e.Reason = reasonAcknowledgedStatusMissing
		return
	}
	payload, present := owner.Annotations[migrationRequestPrefix+e.UUID]
	if !present {
		// The consumer may have taken the request on the replica it was
		// written for, and import it on a replacement: no row there shows
		// it absent only once the replacement has settled.
		evidence := evidenceAbsent
		d.noteReplacements(e, rec, got.view)
		if !d.importSettled(e, rec, got.view, retired) {
			evidence = evidenceUnknown
		}
		d.stallOrEnd(e, stall, evidence)
		return
	}
	if payload != e.Payload {
		e.Phase = dispatchStalled
		e.Reason = reasonRequestPayloadChanged
		return
	}
	if e.Phase != dispatchStalled {
		e.Phase = dispatchSubmitted
		e.Reason = reasonRequestAnnotationObserved
	}
	d.stallOrEnd(e, stall, evidencePresent)
}

// replicaView is what a definitive read of a request's replicas showed: the
// UIDs of the replicas read, sorted, and whether the consumer has published
// the status of each for its current spec.
type replicaView struct {
	uids      []types.UID
	published bool
}

func (v *replicaView) add(r *v1beta1.InferenceReplica) {
	v.uids = append(v.uids, r.UID)
	slices.Sort(v.uids)
	v.published = (len(v.uids) == 1 || v.published) && r.Generation > 0 && r.Status.ObservedGeneration == r.Generation
}

func (v replicaView) key() string {
	names := make([]string, len(v.uids))
	for i, uid := range v.uids {
		names[i] = string(uid)
	}
	return strings.Join(names, ",")
}

// requestReading is what reads of a request's replicas show.
type requestReading struct {
	// rows are the request's migration status rows, carriers the replica each
	// row is on, and view the replicas read.
	rows     []v1beta1.MigrationStatus
	carriers []types.UID
	view     replicaView
	// definitive is false when the reads cannot show the request absent;
	// stall names why the entry would stall.
	definitive bool
	stall      string
}

// requestRows reads the migration status rows of e's request: on its replica,
// or, once that replica is gone, on every replica of its component the owner
// controls, as the consumer may record it on a replacement.
func (d *Dispatcher) requestRows(ctx context.Context, owner *v1beta1.InferenceService, e *dispatchEntry) requestReading {
	var got requestReading
	read := func(r *v1beta1.InferenceReplica) {
		for _, row := range requestStatusRows(r, e.UUID) {
			got.rows, got.carriers = append(got.rows, row), append(got.carriers, r.UID)
		}
		got.view.add(r)
	}
	var ir v1beta1.InferenceReplica
	err := d.Reader.Get(ctx, types.NamespacedName{Namespace: e.Workload.Namespace, Name: e.IRName}, &ir)
	switch {
	case err == nil && ir.UID == e.IRUID:
		if !controlledBy(&ir, owner) || ir.Spec.Component != e.Component {
			return requestReading{stall: reasonReplicaIdentityChanged}
		}
		read(&ir)
		got.definitive, got.stall = true, reasonAcknowledgementTimeout
		return got
	case err != nil && !apierrors.IsNotFound(err):
		return requestReading{stall: reasonReplicaUnavailable}
	}
	var replicas v1beta1.InferenceReplicaList
	if err := d.Reader.List(ctx, &replicas, client.InNamespace(e.Workload.Namespace)); err != nil {
		return requestReading{stall: reasonReplicaUnavailable}
	}
	for i := range replicas.Items {
		if r := &replicas.Items[i]; controlledBy(r, owner) && r.Spec.Component == e.Component {
			read(r)
		}
	}
	got.definitive, got.stall = true, reasonReplicaUnavailable
	return got
}

// migrationEnded reports whether the migration of acknowledged entry e, whose
// replicas in view show no row of it, can no longer run: its deadline has
// passed and the replicas would show a row if the consumer had one. On
// replacement replicas the consumer first imports unfinished migrations from
// its audit record, which Alfred does not read and no status marks done.
func (d *Dispatcher) migrationEnded(e *dispatchEntry, rec *requestRecord, view replicaView, retired bool) bool {
	now := d.now()
	if rec.Deadline == nil || !now.After(rec.Deadline.Add(statusClockSkew)) {
		return false
	}
	return d.importSettled(e, rec, view, retired)
}

// importSettled reports whether the replicas in view, which noteReplacements
// has noted, would show a row of e's request if the consumer had one: the
// replica that carried or was to carry it is among them, or its component is
// retired with all its replicas, or their status is published and
// replicaImportSettle has passed since it was first seen published.
func (d *Dispatcher) importSettled(e *dispatchEntry, rec *requestRecord, view replicaView, retired bool) bool {
	onCarrier := slices.Contains(view.uids, cmp.Or(rec.Replica, e.IRUID))
	return onCarrier || retired && len(view.uids) == 0 ||
		len(view.uids) > 0 && view.published && d.now().Sub(*rec.ReplacementSeen) >= replicaImportSettle
}

// noteReplacements records in rec when the replicas in view, if they replace
// the one that carried or was to carry e's row, were first seen with their
// status published: the import's settle time counts from then. A later view
// of the same replicas that is not published, as while one scales, keeps it.
func (d *Dispatcher) noteReplacements(e *dispatchEntry, rec *requestRecord, view replicaView) {
	if slices.Contains(view.uids, cmp.Or(rec.Replica, e.IRUID)) {
		return
	}
	if key := view.key(); key != rec.Replacement {
		rec.Replacement, rec.ReplacementSeen = key, nil
	}
	if rec.ReplacementSeen == nil && view.published {
		now := d.now()
		rec.ReplacementSeen = &now
	}
}

// replicaGone reports whether a read shows e's replica gone: not found, or
// another object under its name.
func (d *Dispatcher) replicaGone(ctx context.Context, e *dispatchEntry) bool {
	var ir v1beta1.InferenceReplica
	err := d.Reader.Get(ctx, types.NamespacedName{Namespace: e.Workload.Namespace, Name: e.IRName}, &ir)
	return apierrors.IsNotFound(err) || err == nil && ir.UID != e.IRUID
}

func controlledBy(ir *v1beta1.InferenceReplica, owner *v1beta1.InferenceService) bool {
	for _, ref := range ir.OwnerReferences {
		if ref.Kind == "InferenceService" && ref.Name == owner.Name && ref.UID == owner.UID && ref.Controller != nil && *ref.Controller {
			return true
		}
	}
	return false
}

func requestStatusRows(ir *v1beta1.InferenceReplica, id string) []v1beta1.MigrationStatus {
	var rows []v1beta1.MigrationStatus
	for _, m := range ir.Status.Migrations {
		if m.RequestUUID == id {
			rows = append(rows, m)
		}
	}
	return rows
}

// observeStatus takes the consumer's status row m of e's request.
func (d *Dispatcher) observeStatus(e *dispatchEntry, rec *requestRecord, m *v1beta1.MigrationStatus) {
	// metav1.Time is serialized at second precision by the API. The
	// write-ahead journal retains nanoseconds; compare at wire precision.
	if m.Trigger != v1beta1.MigrationTriggerManual || m.SourceInstance != e.Instance || m.FromNode != e.FromNode || m.StartedAt.IsZero() ||
		m.StartedAt.After(d.now().Add(statusClockSkew)) || m.StartedAt.Time.Before(e.CreatedAt.Truncate(time.Second).Add(-statusClockSkew)) {
		d.stallAfterDeadline(e, reasonMigrationStatusInvalid)
		return
	}
	switch m.Phase {
	case v1beta1.MigrationPhaseCompleted, v1beta1.MigrationPhaseFailed:
		if m.CompletedAt == nil || m.CompletedAt.Before(&m.StartedAt) || m.CompletedAt.After(d.now().Add(statusClockSkew)) {
			d.stallAfterDeadline(e, reasonMigrationStatusInvalid)
			return
		}
		completed := m.CompletedAt.Time
		if now := d.now(); completed.After(now) {
			completed = now
		}
		if completed.Before(e.CreatedAt) {
			completed = e.CreatedAt
		}
		e.CompletedAt = &completed
		e.acknowledge(m.StartedAt.Time)
		if rec.CompletedSeen == nil && m.Phase == v1beta1.MigrationPhaseCompleted {
			now := d.now()
			rec.CompletedSeen = &now
			if pin, ok := entryPin(*e, rec.Nodes); ok {
				rec.Receiver = &pin
			}
		}
		e.Phase = dispatchCompleted
		if m.Phase == v1beta1.MigrationPhaseFailed {
			e.Phase = dispatchFailed
		}
		e.Reason = reasonTerminalStatusObserved
		if m.Phase == v1beta1.MigrationPhaseFailed && m.FailureReason == reasonPlacementTimeout && m.AllocatedAt != nil {
			e.Reason = reasonPlacementTimeout
		}
	case v1beta1.MigrationPhaseAccepted, v1beta1.MigrationPhaseSurgePending, v1beta1.MigrationPhaseSurgeReady, v1beta1.MigrationPhaseDraining:
		// The consumer clears the deadline while the Component is paused.
		paused := m.Deadline.IsZero()
		if !paused && !m.Deadline.After(m.StartedAt.Time) || m.CompletedAt != nil {
			d.stallAfterDeadline(e, reasonMigrationStatusInvalid)
			return
		}
		e.acknowledge(m.StartedAt.Time)
		e.Phase = dispatchAcknowledged
		e.Reason = reasonUUIDStatusObserved
		if paused {
			return
		}
		deadline := m.Deadline.Time
		rec.Deadline = &deadline
		if d.now().After(m.Deadline.Time) {
			e.Phase = dispatchStalled
			e.Reason = reasonConsumerDeadlineExceeded
		}
	default:
		d.stallAfterDeadline(e, reasonMigrationStatusInvalid)
	}
}

func sameTime(a, b *time.Time) bool {
	return a == nil && b == nil || a != nil && b != nil && a.Equal(*b)
}

// acknowledge records, once, when the consumer started e's request.
func (e *dispatchEntry) acknowledge(started time.Time) {
	if e.AcknowledgedAt != nil {
		return
	}
	if started.Before(e.CreatedAt) {
		started = e.CreatedAt
	}
	e.AcknowledgedAt = &started
}

// stallOrEnd times out an entry whose request shows no progress: a request
// never seen submitted is abandoned once none of its writes can be in effect,
// and a request not acknowledged in time stays charged while it can still
// run, stalled as AcknowledgementTimeout, and fails as RequestNotAcknowledged
// once reads show it absent.
func (d *Dispatcher) stallOrEnd(e *dispatchEntry, reason string, evidence requestEvidence) {
	now := d.now()
	switch {
	case e.Phase == dispatchPrepared:
		// Nothing acknowledges a request never seen submitted. It is abandoned
		// once none of its writes can be in effect: none was made, or it is absent.
		if (evidence == evidenceAbsent || e.LastAttempt == nil) && e.abandonable(now) {
			e.Phase, e.Reason, e.CompletedAt = dispatchAbandoned, reasonSubmissionAbandoned, &now
		}
	case evidence == evidenceUnknown || e.AcknowledgedAt != nil || now.Sub(e.storedAt()) < d.Options.AcknowledgementTimeout:
		d.stallAfterDeadline(e, reason)
	case evidence == evidenceAbsent:
		// The consumer did not take a request it never acknowledged: a
		// consumer without version 2 rejects such a request and writes no
		// status. The request ends as a failed move.
		e.Phase, e.Reason, e.CompletedAt = dispatchFailed, reasonRequestNotAcknowledged, &now
	default:
		e.Phase, e.Reason = dispatchStalled, reasonAcknowledgementTimeout
	}
}

func (d *Dispatcher) stallAfterDeadline(e *dispatchEntry, reason string) {
	if d.now().Sub(e.storedAt()) >= d.Options.AcknowledgementTimeout {
		e.Phase = dispatchStalled
		e.Reason = reason
	}
}

// attemptDispatch writes the request of entry want, if the journal still holds
// it prepared with the same attempt time: an entry another leader tried or
// ended meanwhile is reported as the journal holds it, and one it removed is
// reported as want was, abandoned.
func (d *Dispatcher) attemptDispatch(ctx context.Context, p *lanePass, want dispatchEntry, proof dispatchEvidence) dispatchEntry {
	cm, j, cfg, arbiter := p.cm, p.j, p.cfg, p.arbiter
	index := slices.IndexFunc(j.Entries, func(e dispatchEntry) bool { return e.UUID == want.UUID })
	if index < 0 {
		want.Phase, want.Reason = dispatchAbandoned, reasonEntryChanged
		return want
	}
	e := j.Entries[index]
	if e.Phase != dispatchPrepared || !sameTime(e.LastAttempt, want.LastAttempt) {
		return e
	}
	if err := d.executionEnabled(ctx, cfg); err != nil {
		e.Reason = err.Error()
		return e
	}
	// Check owner RV after the journal roundtrip too, so the actual patch is
	// conditioned on the same source object that passed final preflight.
	var owner v1beta1.InferenceService
	if err := d.Reader.Get(ctx, e.Workload, &owner); err != nil || owner.UID != proof.owner.UID || owner.ResourceVersion != proof.owner.ResourceVersion {
		e.Reason = reasonOwnerChanged
		return e
	}
	now := d.now()
	e.LastAttempt = &now
	e.Reason = reasonSubmissionPrepared
	j.Entries[index] = e
	j.settle(now)
	if err := d.saveJournal(ctx, cm, j); err != nil {
		e.Reason = reasonJournalUnavailable
		return e
	}
	if err := d.executionEnabled(ctx, cfg); err != nil {
		e.Reason = err.Error()
		return e
	}
	err := submitDispatch(ctx, d.Client, &owner, e)
	switch {
	case err == nil:
		e.Phase = dispatchSubmitted
		e.Reason = reasonRequestSubmitted
	case apierrors.IsForbidden(err):
		// The API server's admission refused the write, as an older
		// consumer's validating webhook does: nothing was stored.
		e.Phase, e.Reason, e.CompletedAt = dispatchFailed, reasonRequestRefused, &now
	default:
		e.Reason = reasonSubmissionUncertain
	}
	// Failure to persist the response leaves the prior attempted intent durable.
	// Reconciliation reads the actual annotation/status before considering retry.
	// The response is merged only into the state this attempt left: an entry
	// another leader advanced meanwhile is never moved back.
	fresh, state, loadErr := d.loadJournal(ctx)
	if loadErr != nil {
		return e
	}
	i := slices.IndexFunc(state.Entries, func(s dispatchEntry) bool { return s.UUID == e.UUID })
	if i < 0 || state.Entries[i].Phase != dispatchPrepared || state.Entries[i].LastAttempt == nil || !state.Entries[i].LastAttempt.Equal(now) {
		return e
	}
	state.Entries[i] = e
	state.settle(d.now())
	if e.Reason != reasonRequestRefused || arbiter.Ledger == nil {
		if saveErr := d.saveJournal(ctx, fresh, state); saveErr != nil && e.Reason != reasonRequestRefused {
			e.Reason = reasonSubmissionJournalUncertain
		}
		return e
	}
	// A refused request is a failed move of its kind: it counts toward its
	// breaker and backs its kind off.
	if !j.domain(e) {
		until := now.Add(d.Options.FailureBackoff)
		state.BackoffUntil = &until
	}
	breaker, domainBreaker := countOutcomes(state, arbiter.Ledger, []dispatchEntry{e}, now)
	if d.saveJournalWithBreakers(ctx, fresh, state, breaker, domainBreaker) == nil {
		arbiter.Ledger.setBreaker(breaker)
		arbiter.Ledger.domainBreaker = domainBreaker
	}
	return e
}
