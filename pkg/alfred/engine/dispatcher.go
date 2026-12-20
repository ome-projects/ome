package engine

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/metrics"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag"
	"sigs.k8s.io/ome/pkg/alfred/policy/tpudefrag"
	"sigs.k8s.io/ome/pkg/alfred/scheduling"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/constants"
)

// DispatchOptions is immutable startup opt-in, independent of hot policy mode.
// APIVersion asserts operator-verified compatibility, not executor liveness.
type DispatchOptions struct {
	APIVersion             string
	AcknowledgementTimeout time.Duration
	FailureBackoff         time.Duration
}

// Dispatcher submits public migration requests: version 2 for a move with a
// required target or a placement timeout, version 1 for every other move. One
// serial leader owns Execute; the persisted write-ahead journal carries
// uncertainty across leaders.
type Dispatcher struct {
	// Reader is lossless (manager.GetAPIReader()). CacheReader, when set,
	// serves the policy replay of moves Alfred does not simulate instead (onto
	// a new TPU slice, or pinned to a required target), so their preflight
	// lists no Pod cluster-wide from the API server; it may be Alfred's
	// transformed cache.
	Reader      client.Reader
	CacheReader client.Reader
	Client      client.Client
	// Simulator is nil without a simulation worker; then only moves that need
	// no simulation, onto a new TPU slice or pinned, can be submitted.
	Simulator scheduling.Simulator
	Guard     func(context.Context) error
	Namespace string
	Options   DispatchOptions
	Now       func() time.Time
	Policies  []policy.Policy
	Store     *config.Store
	// MaintenanceFence, when set, withholds every submission while it returns
	// an error: a replacement may land on any schedulable node, so moves wait
	// until the nodes under cordon maintenance rules are cordoned.
	MaintenanceFence func() error
	// Metrics, when set, receives the count of unresolved requests.
	Metrics *metrics.Metrics
}

func (d *Dispatcher) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

// Execute preserves advisory candidates, reconciles retained UUIDs, then may
// submit freshly authorized complete-instance requests: at most one of the
// other moves, and domain moves up to their budget (dispatchLane). Admission is
// not submission. An acknowledgement timeout cancels nothing and frees
// nothing: a request no status acknowledged in time stays charged while it
// can still run.
func (d *Dispatcher) Execute(ctx context.Context, observed *snapshot.ClusterSnapshot, candidates []policy.Candidate, cfg *config.Config, arbiter *Arbiter) ([]policy.Candidate, []Decision) {
	out := append([]policy.Candidate(nil), candidates...)
	decisions := d.admit(observed, candidates, cfg, arbiter)
	if d.Reader == nil || d.Client == nil || d.Namespace == "" {
		return out, decisions
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	// Each lane has a bounded share of the pass. The other moves get at most
	// two thirds: an evacuation's simulated preflight reads the whole cluster.
	// The domain moves keep at least a third, ample for pinned preflights.
	deadline, _ := ctx.Deadline()
	otherCtx, cancelOther := context.WithDeadline(ctx, time.Now().Add(time.Until(deadline)*2/3))
	defer cancelOther()
	cm, j, err := d.loadJournal(ctx)
	if err != nil {
		return out, withholdDecisions(decisions, reasonJournalUnavailable)
	}
	if syncBreakers(arbiter.Ledger, cm, d.now()) {
		// Admission ran against breakers the journal no longer holds, as on a
		// new leader. Admitting again is safe: its only Ledger write,
		// AbsorbSnapshot, is idempotent for one snapshot.
		decisions = d.admit(observed, candidates, cfg, arbiter)
	}
	// Evacuations and the other moves go first: no read of a domain entry,
	// however slow, takes their share of the deadline. A domain entry not yet
	// read keeps its slot, and its workload is busy for this pass.
	cm, j, reports, err := d.reconcileLane(otherCtx, cm, j, arbiter, serialLane)
	if err != nil {
		return out, withholdDecisions(decisions, reasonJournalUnavailable)
	}
	d.countUnresolved(j)
	if d.refreshLedger(j, arbiter) {
		decisions = d.admit(observed, candidates, cfg, arbiter)
	}
	// Pending/transition rows remain visible even after policy stops emitting.
	for _, e := range reports {
		out, decisions = reportDispatchEntry(out, decisions, e)
	}
	out, decisions = d.dispatchLane(otherCtx, &lanePass{lane: serialLane, observed: observed, cfg: cfg, arbiter: arbiter, cm: cm, j: j, out: out, decisions: decisions})
	if !domainLane.hasWork(j, decisions) {
		return out, decisions
	}
	// The other moves' lane may have written the journal, and a write of
	// its that counted an outcome may have committed without its reply.
	if cm, j, err = d.loadJournal(ctx); err != nil {
		return out, domainLane.withhold(decisions, reasonJournalUnavailable)
	}
	syncBreakers(arbiter.Ledger, cm, d.now())
	if cm, j, reports, err = d.reconcileLane(ctx, cm, j, arbiter, domainLane); err != nil {
		return out, domainLane.withhold(decisions, reasonJournalUnavailable)
	}
	d.countUnresolved(j)
	if d.refreshLedger(j, arbiter) {
		decisions = readmitDomainMoves(decisions, d.admit(observed, candidates, cfg, arbiter))
	}
	for _, e := range reports {
		out, decisions = reportDispatchEntry(out, decisions, e)
	}
	return d.dispatchLane(ctx, &lanePass{lane: domainLane, observed: observed, cfg: cfg, arbiter: arbiter, cm: cm, j: j, out: out, decisions: decisions})
}

// reconcileLane reconciles the journal's unresolved entries owned by lane l
// and writes what changed. The outcomes count, in the Ledger and in the
// journal's breaker checkpoints, only if the write that records them succeeds.
// A domain defragmentation move's outcome counts toward its own breaker.
func (d *Dispatcher) reconcileLane(ctx context.Context, cm *corev1.ConfigMap, j *dispatchJournal, arbiter *Arbiter, l lane) (*corev1.ConfigMap, *dispatchJournal, []dispatchEntry, error) {
	before := *j
	before.Entries = slices.Clone(j.Entries)
	records := maps.Clone(j.records.Requests)
	reports := d.reconcileDispatches(ctx, j, func(e dispatchEntry) bool { return l.owns(j, e) })
	if reflect.DeepEqual(before, *j) && reflect.DeepEqual(records, j.records.Requests) {
		return cm, j, reports, nil
	}
	j.syncRecords(d.now())
	if err := d.saveCounted(ctx, cm, j, arbiter.Ledger, reports, d.now()); err != nil {
		return nil, nil, nil, err
	}
	// A successful CAS also refreshes resourceVersion for another write below.
	cm, j, err := d.loadJournal(ctx)
	return cm, j, reports, err
}

// saveCounted writes journal j and, in the same write, checkpoints the
// breakers with the outcomes of es counted. Ledger l takes those counts only
// if the write succeeds.
func (d *Dispatcher) saveCounted(ctx context.Context, cm *corev1.ConfigMap, j *dispatchJournal, l *Ledger, es []dispatchEntry, now time.Time) error {
	if l == nil {
		return d.saveJournal(ctx, cm, j)
	}
	breaker, domainBreaker := countOutcomes(j, l, es, now)
	if err := d.saveJournalWithBreakers(ctx, cm, j, breaker, domainBreaker); err != nil {
		return err
	}
	l.setBreaker(breaker)
	l.domainBreaker = domainBreaker
	return nil
}

// pinnedNodes is how many nodes the replacement of a candidate with a required
// target takes: as the policy counted them, and at least one per hint.
func pinnedNodes(c policy.Candidate) int {
	if c.RequiredTarget == nil {
		return 0
	}
	return max(c.Nodes, len(c.HintTargetNodes), 1)
}

// loadJournal reads the journal. A failed read leaves what is unresolved
// unknown: the gauge of it loses its series until a read succeeds.
func (d *Dispatcher) loadJournal(ctx context.Context) (*corev1.ConfigMap, *dispatchJournal, error) {
	cm, j, err := loadDispatchJournal(ctx, d.Reader, d.Namespace)
	if err != nil {
		d.resetUnresolvedGauge()
	}
	return cm, j, err
}

// saveJournal writes the journal. A failed write may have committed, so it
// leaves what is unresolved unknown too.
func (d *Dispatcher) saveJournal(ctx context.Context, cm *corev1.ConfigMap, j *dispatchJournal) error {
	return d.resetUnresolvedGaugeOnError(saveDispatchJournal(ctx, d.Client, cm, j))
}

func (d *Dispatcher) saveJournalWithBreakers(ctx context.Context, cm *corev1.ConfigMap, j *dispatchJournal, breaker, domainBreaker breakerState) error {
	return d.resetUnresolvedGaugeOnError(saveDispatchJournalWithBreakers(ctx, d.Client, cm, j, breaker, domainBreaker))
}

func (d *Dispatcher) resetUnresolvedGaugeOnError(err error) error {
	if err != nil {
		d.resetUnresolvedGauge()
	}
	return err
}

func (d *Dispatcher) resetUnresolvedGauge() {
	if d.Metrics != nil {
		d.Metrics.DispatchUnresolvedRequests.Reset()
	}
}

// countUnresolved publishes how many requests of the journal j just read have
// not ended, by request schema version; "unknown" counts a payload that does
// not parse.
func (d *Dispatcher) countUnresolved(j *dispatchJournal) {
	if d.Metrics == nil {
		return
	}
	counts := map[string]int{snapshot.MigrationRequestV1: 0, snapshot.MigrationRequestV2: 0, "unknown": 0}
	for _, e := range j.Entries {
		if e.terminal() {
			continue
		}
		if req, err := requestForEntry(e); err == nil {
			counts[req.SchemaVersion]++
		} else {
			counts["unknown"]++
		}
	}
	for version, n := range counts {
		d.Metrics.DispatchUnresolvedRequests.WithLabelValues(version).Set(float64(n))
	}
}

// countOutcomes counts the breaker outcome of each entry of es, once per
// request (requestRecord.Counted), on copies of l's breakers, which it
// returns for the write that checkpoints them.
func countOutcomes(j *dispatchJournal, l *Ledger, es []dispatchEntry, now time.Time) (breaker, domainBreaker breakerState) {
	breaker, domainBreaker = l.breaker(), l.domainBreaker.clone()
	for _, e := range es {
		success, counts := breakerOutcome(e)
		rec := j.records.Requests[e.UUID]
		if !counts || rec.Counted {
			continue
		}
		rec.Counted = true
		j.setRecord(e.UUID, rec)
		if j.domain(e) {
			domainBreaker.record(success, now)
		} else {
			breaker.record(success, now)
		}
	}
	return breaker, domainBreaker
}

// refreshLedger reads the holdoffs, the journaled requests and the counts
// from the journal into the arbiter's Ledger. Admission ran before the
// journal was read: it reports whether the holdoffs or the requests changed,
// as on a new leader, so that admitting again reports them as admission does.
func (d *Dispatcher) refreshLedger(j *dispatchJournal, arbiter *Arbiter) bool {
	if arbiter.Ledger == nil {
		return false
	}
	l := arbiter.Ledger
	held, requests := l.failedMoves, l.requests
	l.load(j, d.now())
	return mapsDiffer(held, l.failedMoves) || mapsDiffer(requests, l.requests)
}

// mapsDiffer reports whether a and b differ, treating nil and empty as equal.
func mapsDiffer[K comparable, V any](a, b map[K]V) bool {
	return (len(a) != 0 || len(b) != 0) && !reflect.DeepEqual(a, b)
}

// readmitDomainMoves takes from admitted the new admission of each domain move
// in decisions not yet dispatched, and keeps every other row as it is.
func readmitDomainMoves(decisions, admitted []Decision) []Decision {
	for i := range decisions {
		if decisions[i].RequestUUID != "" || !domainMove(decisions[i].Candidate.Reason) {
			continue
		}
		for _, a := range admitted {
			if reflect.DeepEqual(a.Candidate, decisions[i].Candidate) {
				decisions[i] = a
				break
			}
		}
	}
	return decisions
}

// LoadLedger reads into l what the journal says: the holdoffs of failed
// defragmentation moves, the journaled requests by kind for the arbiter's
// budgets, the requests per beneficiary, the targets held off after a
// placement timeout, and the pinned requests. The fencer and the policies so
// see them before a pass decides anything; Execute loads them again after it
// reconciles. It reports whether l's holdoffs are known, and the error that
// kept it from reading the journal: an unreadable journal leaves what was last
// read, and a leader that never read it does not know them. Without a journal
// nothing is ever held off.
func (d *Dispatcher) LoadLedger(ctx context.Context, l *Ledger) (bool, error) {
	if l == nil {
		return false, nil
	}
	if d.Reader == nil || d.Client == nil || d.Namespace == "" {
		return true, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, j, err := d.loadJournal(ctx)
	if err == nil {
		l.load(j, d.now())
	}
	return l.failedMovesLoaded, err
}

// syncBreakers sets l's circuit breakers to the ones checkpointed on the
// journal read in cm, before each lane's turn: the journal holds what
// committed, also after a write whose reply was lost. A breaker without a
// usable checkpoint keeps its state, which starts empty. It reports whether
// either breaker changed.
func syncBreakers(l *Ledger, cm *corev1.ConfigMap, now time.Time) bool {
	if l == nil {
		return false
	}
	changed := false
	if s, ok := restoredBreaker(cm, dispatchBreakerAnnotation, now); ok && !s.equal(l.breaker()) {
		l.setBreaker(s)
		changed = true
	}
	if s, ok := restoredBreaker(cm, domainBreakerAnnotation, now); ok && !s.equal(l.domainBreaker) {
		l.domainBreaker = s
		changed = true
	}
	return changed
}

// admit runs the arbiter; an admitted candidate stays withheld until a
// dispatch decision replaces its status. Admission is repeatable: its only
// Ledger write, AbsorbSnapshot, is idempotent for one snapshot.
func (d *Dispatcher) admit(observed *snapshot.ClusterSnapshot, candidates []policy.Candidate, cfg *config.Config, arbiter *Arbiter) []Decision {
	decisions := arbiter.Admit(observed, candidates, cfg, d.now())
	for i := range decisions {
		if decisions[i].Admitted {
			decisions[i].DispatchStatus = dispatchWithheld
			decisions[i].DispatchReason = reasonExecutionDisabled
		}
	}
	return decisions
}

// KnownMigrationAPIVersion reports whether version is a migration request API
// version Alfred can dispatch.
func KnownMigrationAPIVersion(version string) bool {
	return version == snapshot.MigrationRequestV1 || version == snapshot.MigrationRequestV2
}

// executionGate returns why execution is withheld, or "".
func (d *Dispatcher) executionGate(ctx context.Context, cfg *config.Config) string {
	switch {
	case !KnownMigrationAPIVersion(d.Options.APIVersion) || cfg.Mode != config.ModeExecute ||
		cfg.OMENativeMigrationEnabled == nil || !*cfg.OMENativeMigrationEnabled:
		return reasonExecutionDisabled
	case d.Options.AcknowledgementTimeout <= 0 || d.Options.AcknowledgementTimeout > time.Hour ||
		d.Options.FailureBackoff <= 0 || d.Options.FailureBackoff > time.Hour:
		return reasonInvalidDispatchOptions
	case !dispatchConfigCooldownsValid(cfg):
		return reasonInvalidCooldown
	case d.Store != nil && d.Store.Get() != cfg:
		return reasonConfigurationChanged
	case len(d.Policies) == 0:
		return reasonPolicyReplayUnavailable
	case ctx.Err() != nil:
		return reasonDispatchDeadline
	case d.MaintenanceFence != nil && d.MaintenanceFence() != nil:
		return reasonMaintenanceCordonFailed
	case d.Guard == nil || d.Guard(ctx) != nil:
		return reasonGuardUnavailable
	default:
		return ""
	}
}

func withholdDecisions(ds []Decision, reason string) []Decision {
	for i := range ds {
		if ds[i].Admitted && (ds[i].DispatchStatus == "" || ds[i].DispatchStatus == dispatchWithheld) {
			ds[i].DispatchStatus = dispatchWithheld
			ds[i].DispatchReason = reason
		}
	}
	return ds
}

func entryCandidate(e dispatchEntry) policy.Candidate {
	c := policy.Candidate{Policy: "migration-dispatch", Workload: e.Workload, Component: e.Component, Instance: e.Instance, Mode: constants.OMENative, FromNode: e.FromNode, Executable: true, SurgeShaped: true}
	// The immutable public request already retains the original cause. Recover
	// it without changing the journal schema, so a restarted leader cannot
	// retry maintenance under another policy's health cooldown exemption.
	if req, err := requestForEntry(e); err == nil {
		c.Reason = req.Reason
		c.HintTargetNodes = append([]string(nil), req.HintTargetNodes...)
		c.PlacementTimeout = time.Duration(req.PlacementTimeoutSeconds) * time.Second
		if t := req.RequiredTarget; t != nil {
			c.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: t.TopologyKey, Values: append([]string(nil), t.Values...)}
		}
		switch req.Reason {
		case policy.ReasonNodeUnhealthy, policy.ReasonNodeMaintenance:
			c.Policy = "nodehealth"
		case policy.ReasonFragmentation:
			c.Policy = "defragmentation"
		case policy.ReasonTPUFragmentation:
			c.Policy = tpudefrag.PolicyName
		case policy.ReasonDomainFragmentation:
			c.Policy = domaindefrag.PolicyName
		}
	}
	return c
}

func reportDispatchEntry(cs []policy.Candidate, ds []Decision, e dispatchEntry) ([]policy.Candidate, []Decision) {
	c := entryCandidate(e)
	status := e.Phase
	if status == dispatchPrepared {
		status = dispatchWithheld
	}
	decision := Decision{Candidate: c, Admitted: true, DispatchStatus: status, RequestUUID: e.UUID, DispatchReason: e.Reason}
	for i := range ds {
		if sameDispatchSource(ds[i].Candidate, c) && sameDispatchCause(ds[i].Candidate, c) {
			if e.Reason == reasonSubmissionAbandoned && ds[i].Admitted && ds[i].RequestUUID == "" {
				// A request never sent is no move. The move planned again is
				// dispatched in this pass and reports its own request.
				return cs, ds
			}
			decision.Candidate = ds[i].Candidate
			ds[i] = decision
			return cs, ds
		}
	}
	for _, existing := range cs {
		if sameDispatchSource(existing, c) && sameDispatchCause(existing, c) {
			decision.Candidate = existing
			return cs, append(ds, decision)
		}
	}
	return append(cs, c), append(ds, decision)
}

// A successful preflight may rescore a candidate or reconstruct it on retry.
// Report that accepted assessment, retaining the separate advisory simulation's
// diagnostics. Journal reconciliation alone does not establish a fresh score.
func recordAcceptedCandidate(cs []policy.Candidate, ds []Decision, c policy.Candidate) {
	for i := range cs {
		if sameDispatchSource(cs[i], c) && sameDispatchCause(cs[i], c) {
			if c.Scheduling == nil {
				c.Scheduling = cs[i].Scheduling
			}
			cs[i] = c
		}
	}
	for i := range ds {
		if sameDispatchSource(ds[i].Candidate, c) && sameDispatchCause(ds[i].Candidate, c) {
			ds[i].Candidate = c
		}
	}
}

func sameDispatchSource(a, b policy.Candidate) bool {
	return a.Workload == b.Workload && a.Component == b.Component && a.Instance == b.Instance && a.FromNode == b.FromNode
}

func sameDispatchCause(a, b policy.Candidate) bool {
	return a.Policy == b.Policy && a.Reason == b.Reason
}
