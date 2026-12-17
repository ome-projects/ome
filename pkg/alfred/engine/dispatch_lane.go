package engine

import (
	"context"
	"slices"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// lane is one kind of move: domain defragmentation moves, or every other
// move. Each kind has its own journal entries, budgets and share of a pass.
type lane struct{ domain bool }

var (
	serialLane = lane{domain: false}
	domainLane = lane{domain: true}
)

// owns reports whether entry e of journal j is the lane's.
func (l lane) owns(j *dispatchJournal, e dispatchEntry) bool { return j.domain(e) == l.domain }

// sends reports whether candidate c is the lane's.
func (l lane) sends(c policy.Candidate) bool { return domainMove(c.Reason) == l.domain }

// fresh reports whether row d is an admitted move of the lane to preflight. A
// row that reports a journaled request is not: preflighting it would replace
// the reason the journal records.
func (l lane) fresh(d Decision) bool {
	c := d.Candidate
	return d.RequestUUID == "" && d.Admitted && c.Executable && c.Mode == constants.OMENative && l.sends(c)
}

// withhold marks each admitted, undispatched move of the lane as withheld for
// reason.
func (l lane) withhold(ds []Decision, reason string) []Decision {
	for i := range ds {
		if l.sends(ds[i].Candidate) && ds[i].Admitted && (ds[i].DispatchStatus == "" || ds[i].DispatchStatus == dispatchWithheld) {
			ds[i].DispatchStatus = dispatchWithheld
			ds[i].DispatchReason = reason
		}
	}
	return ds
}

// hasWork reports whether the lane has an unresolved entry in journal j or an
// admitted move to dispatch.
func (l lane) hasWork(j *dispatchJournal, decisions []Decision) bool {
	for _, e := range j.Entries {
		if !e.terminal() && l.owns(j, e) {
			return true
		}
	}
	for _, d := range decisions {
		if d.Admitted && d.RequestUUID == "" && l.sends(d.Candidate) {
			return true
		}
	}
	return false
}

// lanePass is one lane's turn in a dispatch pass: the journal as last read,
// the candidates and decisions it reports into, and why the lane's remaining
// moves wait, once they do.
type lanePass struct {
	lane
	observed  *snapshot.ClusterSnapshot
	cfg       *config.Config
	arbiter   *Arbiter
	cm        *corev1.ConfigMap
	j         *dispatchJournal
	out       []policy.Candidate
	decisions []Decision

	// wait stamps every remaining row of the lane immediately; stop stamps
	// each later row in submitNew without touching rows already decided.
	stop         string
	held         bool
	livenessRead bool
}

// report reports journal entry e as the decision on its move.
func (p *lanePass) report(e dispatchEntry) {
	p.out, p.decisions = reportDispatchEntry(p.out, p.decisions, e)
}

// wait withholds the lane's remaining moves for reason; the lane goes no
// further in this pass.
func (p *lanePass) wait(reason string) {
	p.decisions = p.withhold(p.decisions, reason)
}

// yields reports whether a domain write waits: an evacuation is held by a
// pending pod group, and a domain move of Alfred's may still have an unbound
// replacement. Such replacements bind or fail within their placement timeout.
// A waiting gang is a pending group too; with no such replacement left,
// domain moves go on, since they make it room.
func (p *lanePass) yields() bool {
	return p.held && slices.ContainsFunc(p.j.Entries, func(e dispatchEntry) bool {
		return p.j.domain(e) && replacementMayBeUnbound(e, p.observed)
	})
}

// dispatchLane gives lane p its turn: it retries the lane's prepared request,
// if any, alone, then submits new moves. The other moves keep one request
// unresolved at a time, so one is submitted per pass. Domain moves are
// submitted in the arbiter's order until their budget is spent, each after
// its own preflight.
func (d *Dispatcher) dispatchLane(ctx context.Context, p *lanePass) ([]policy.Candidate, []Decision) {
	p.held = p.domain && slices.ContainsFunc(p.decisions, func(dec Decision) bool {
		return evacuationCause(dec.Candidate.Reason) && dec.DispatchReason == reasonPendingPodGroup
	})
	pending := -1
	for i, e := range p.j.Entries {
		if e.terminal() || !p.owns(p.j, e) || (p.domain && e.Phase != dispatchPrepared) {
			continue
		}
		if pending >= 0 {
			p.wait(reasonMultipleUnresolvedRequests)
			return p.out, p.decisions
		}
		pending = i
	}
	if p.domain && d.now().Before(domainBackoffUntil(p.j, d.Options.FailureBackoff)) {
		p.wait(reasonFailureBackoff)
		return p.out, p.decisions
	}
	if pending < 0 || d.retryPrepared(ctx, p, pending) {
		d.submitNew(ctx, p)
	}
	return p.out, p.decisions
}

// retryPrepared retries the lane's prepared request, entry i of the journal,
// after a full preflight. It reports whether the lane goes on to new moves:
// only once it dropped a request never sent that can no longer be sent.
func (d *Dispatcher) retryPrepared(ctx context.Context, p *lanePass, i int) bool {
	e := p.j.Entries[i]
	p.report(e)
	evidence, reason := d.preflightRetry(ctx, p, e)
	switch {
	case reason == "":
		recordAcceptedCandidate(p.out, p.decisions, evidence.candidate)
		p.report(d.attemptDispatch(ctx, p, e, evidence))
	case e.LastAttempt == nil && unsendable(reason):
		return d.dropPrepared(ctx, p, i, reason)
	default:
		p.wait(reason)
	}
	return false
}

// unsendable reports whether reason withholds a prepared request for good:
// its move is no longer planned, or the configured API cannot carry it.
func unsendable(reason string) bool {
	switch reason {
	case reasonPolicyNoLongerEligible, RejectMigrationAPIVersion, reasonBeneficiaryGone, reasonBeneficiaryInvalid:
		return true
	}
	return false
}

// preflightRetry is the full preflight of prepared entry e before its request
// is written again under the same UUID: the evidence for the write, or why it
// waits.
func (d *Dispatcher) preflightRetry(ctx context.Context, p *lanePass, e dispatchEntry) (dispatchEvidence, string) {
	var none dispatchEvidence
	// An applied annotation, acknowledged or stalled request only waits, and
	// so does a prepared one past the abandon timeout, to be abandoned.
	if e.Phase != dispatchPrepared || d.now().Sub(e.CreatedAt) >= dispatchAbandonTimeout {
		return none, reasonUnresolvedRequest
	}
	if p.yields() {
		return none, reasonEvacuationWaiting
	}
	if reason := d.executionGate(ctx, p.cfg); reason != "" {
		return none, reason
	}
	req, err := requestForEntry(e)
	if err != nil {
		return none, reasonJournalPayloadInvalid
	}
	// The configured migration API version never carries a request of a later
	// one.
	if req.SchemaVersion != snapshot.MigrationRequestV1 && d.Options.APIVersion != snapshot.MigrationRequestV2 {
		return none, RejectMigrationAPIVersion
	}
	c := entryCandidate(e)
	c.HintTargetNodes = req.HintTargetNodes
	c.Beneficiary = p.j.records.Requests[e.UUID].Beneficiary
	evidence, reason := d.preflight(ctx, nil, c, p.cfg, p.arbiter, p.j, &e)
	if reason == "" && p.domain {
		reason = d.beneficiaryWaits(ctx, c.Beneficiary)
	}
	return evidence, reason
}

// dropPrepared removes entry i, a request never sent, from the journal and
// reports it abandoned for reason. It reports whether the journal took the
// change, so that the lane goes on with new moves.
func (d *Dispatcher) dropPrepared(ctx context.Context, p *lanePass, i int, reason string) bool {
	e := p.j.Entries[i]
	p.j.Entries = slices.Delete(p.j.Entries, i, i+1)
	p.j.syncRecords(d.now())
	err := d.saveJournal(ctx, p.cm, p.j)
	if err == nil {
		p.cm, p.j, err = d.loadJournal(ctx)
	}
	if err != nil {
		p.wait(reasonJournalUnavailable)
		return false
	}
	now := d.now()
	e.Phase, e.Reason, e.CompletedAt = dispatchAbandoned, reason, &now
	p.report(e)
	return true
}

// submitNew preflights the lane's admitted candidates in the arbiter's order
// and submits those that pass: one of the other moves, and domain moves until
// their budget or the lane's share of the pass is spent.
func (d *Dispatcher) submitNew(ctx context.Context, p *lanePass) {
	if reason := d.executionGate(ctx, p.cfg); reason != "" {
		p.wait(reason)
		return
	}
	if !observationFresh(p.observed, d.now()) {
		p.wait(reasonObservationStale)
		return
	}
	if !p.domain && p.j.BackoffUntil != nil && d.now().Before(*p.j.BackoffUntil) {
		p.wait(reasonFailureBackoff)
		return
	}
	for i := range p.decisions {
		if !p.fresh(p.decisions[i]) {
			continue
		}
		candidate := p.decisions[i].Candidate
		if p.stop == "" {
			p.stop = d.laneGate(ctx, p)
		}
		if p.stop != "" {
			p.decisions[i].DispatchReason = p.stop
			continue
		}
		evidence, reason := d.preflight(ctx, p.observed, candidate, p.cfg, p.arbiter, p.j, nil)
		if reason == "" && p.domain {
			// The gang is read again before each domain write: an earlier write
			// of the pass may have outlived it.
			reason = d.beneficiaryWaits(ctx, evidence.candidate.Beneficiary)
		}
		if reason != "" {
			p.decisions[i].DispatchReason = reason
			// The caps hold every domain move alike; a move's own reason does not.
			if p.domain && (reason == RejectInFlightCap || reason == RejectHourlyCap) {
				p.stop = reason
			}
			continue
		}
		if !d.submit(ctx, p, i, evidence) {
			return
		}
	}
}

// laneGate returns why the lane's next new move, and those after it, must
// wait: the lane's share of the pass is spent, an evacuation waits, or the
// records are full. Expired records are pruned in memory first and persisted
// on the next journal write.
func (d *Dispatcher) laneGate(ctx context.Context, p *lanePass) string {
	switch {
	case p.domain && ctx.Err() != nil:
		return reasonDispatchDeadline
	case p.yields():
		return reasonEvacuationWaiting
	}
	p.j.syncRecords(d.now())
	if !p.domain || !p.j.recordsFull() {
		return ""
	}
	if p.j.retainsLive() && !p.livenessRead {
		// Marks of requests read live long ago may be all that fills the
		// records: read them again once. A failed read keeps them.
		p.livenessRead = true
		if live, err := d.liveRequestsNow(ctx); err == nil {
			p.j.markLive(live)
			p.j.syncRecords(d.now())
		}
	}
	if p.j.recordsFull() {
		// A charge is never forgotten to make room for another.
		return reasonDispatchRecordsFull
	}
	return ""
}

// submit journals the request of candidate i, which passed its preflight with
// evidence, and writes it. It reports whether the lane goes on with its next
// candidate.
func (d *Dispatcher) submit(ctx context.Context, p *lanePass, i int, evidence dispatchEvidence) bool {
	recordAcceptedCandidate(p.out, p.decisions, evidence.candidate)
	e, err := newDispatchEntry(evidence.candidate, evidence.owner.UID, evidence.ir.Name, evidence.ir.UID, evidence.fingerprint, d.now())
	if err != nil {
		p.decisions[i].DispatchReason = reasonInvalidRequest
		return true
	}
	e.Targets = evidence.targets
	pruneDispatchHistory(p.j, evidence.historyWindow, d.now())
	room := p.j.makeRoom(p.lane, d.now())
	if p.domain && !room {
		p.decisions[i].DispatchReason = reasonDomainJournalFull
		p.stop = reasonDomainJournalFull
		return true
	}
	p.j.Entries = append(p.j.Entries, e)
	p.j.syncRecords(d.now())
	p.j.setRecord(e.UUID, requestRecord{Domain: p.domain, Beneficiary: evidence.candidate.Beneficiary, Nodes: pinnedNodes(evidence.candidate)})
	if err := d.saveJournal(ctx, p.cm, p.j); err != nil {
		p.decisions[i].DispatchReason = reasonJournalUnavailable
		return false
	}
	if p.cm, p.j, err = d.loadJournal(ctx); err != nil {
		p.decisions[i].DispatchReason = reasonJournalUnavailable
		return false
	}
	d.countUnresolved(p.j)
	// A bounded intent is durable before the first potentially applied write.
	e = d.attemptDispatch(ctx, p, e, evidence)
	p.report(e)
	if !p.domain {
		p.wait(reasonSerialDispatchLimit)
		return false
	}
	p.stop = d.afterDomainWrite(ctx, p, e)
	return true
}

// afterDomainWrite reads the journal again after the write of domain request
// e, so that the next move's preflight counts it in its budget. It returns why
// the rest wait, if they do: a write that may not have applied settles in the
// next pass.
func (d *Dispatcher) afterDomainWrite(ctx context.Context, p *lanePass, e dispatchEntry) string {
	switch {
	case e.Reason == reasonRequestRefused:
		return reasonFailureBackoff
	case e.Phase != dispatchSubmitted:
		return reasonUnresolvedRequest
	}
	cm, j, err := d.loadJournal(ctx)
	if err != nil {
		return reasonJournalUnavailable
	}
	if i := slices.IndexFunc(j.Entries, func(s dispatchEntry) bool { return s.UUID == e.UUID }); i < 0 || j.Entries[i].Phase != dispatchSubmitted {
		return reasonSubmissionJournalUncertain
	}
	p.cm, p.j = cm, j
	// The next move's replay sees the counts with this request in them.
	d.refreshLedger(j, p.arbiter)
	return ""
}

// evacuationCause reports a health or maintenance evacuation.
func evacuationCause(reason string) bool {
	return reason == policy.ReasonNodeUnhealthy || reason == policy.ReasonNodeMaintenance
}

// replacementMayBeUnbound reports whether domain entry e's replacement may
// exist and not be bound yet: its request is submitted, or acknowledged with
// its migration not seen at SurgeReady or later. A stalled entry counts only
// while the observation shows a status of its migration before SurgeReady: a
// read that failed does not show its replacement bound, and a request that
// only its annotation shows has no replacement to wait for.
func replacementMayBeUnbound(e dispatchEntry, observed *snapshot.ClusterSnapshot) bool {
	if e.Phase == dispatchSubmitted {
		return true
	}
	if e.Phase != dispatchAcknowledged && e.Phase != dispatchStalled {
		return false
	}
	if observed != nil && observed.Workloads[e.Workload] != nil {
		for _, m := range observed.Workloads[e.Workload].ActiveMigrations {
			if m.UUID != e.UUID || m.Phase == "" {
				continue
			}
			return m.Phase != v1beta1.MigrationPhaseSurgeReady && m.Phase != v1beta1.MigrationPhaseDraining
		}
	}
	return e.Phase == dispatchAcknowledged
}
