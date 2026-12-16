package engine

import (
	"context"
	"errors"
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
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
}

func (d *Dispatcher) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

// Execute preserves advisory candidates, reconciles retained UUIDs, then may
// submit at most one freshly authorized complete-instance request. Admission is
// not submission, and acknowledgement timeouts never imply cancellation.
func (d *Dispatcher) Execute(ctx context.Context, observed *snapshot.ClusterSnapshot, candidates []policy.Candidate, cfg *config.Config, arbiter *Arbiter) ([]policy.Candidate, []Decision) {
	out := append([]policy.Candidate(nil), candidates...)
	decisions := d.admit(observed, candidates, cfg, arbiter)
	if d.Reader == nil || d.Client == nil || d.Namespace == "" {
		return out, decisions
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cm, j, err := loadDispatchJournal(ctx, d.Reader, d.Namespace)
	if err != nil {
		return out, withholdDecisions(decisions, reasonJournalUnavailable)
	}
	if restoreBreaker(arbiter.Ledger, cm, d.now()) {
		// Admission ran against the empty breaker of a new Ledger. Admitting
		// again is safe: its only Ledger write, AbsorbSnapshot, is idempotent
		// for one snapshot.
		decisions = d.admit(observed, candidates, cfg, arbiter)
	}
	before := *j
	before.Entries = make([]dispatchEntry, len(j.Entries))
	copy(before.Entries, j.Entries)
	reports := d.reconcileDispatches(ctx, j)
	if !reflect.DeepEqual(before, *j) {
		// The outcomes count, in the Ledger and in the journal's breaker
		// checkpoint, only if the write that makes them terminal succeeds.
		var breaker breakerState
		if arbiter.Ledger != nil {
			breaker = arbiter.Ledger.breaker()
			for _, e := range reports {
				if e.terminal() {
					breaker.record(e.Phase == dispatchCompleted, d.now())
				}
			}
			err = saveDispatchJournalWithBreaker(ctx, d.Client, cm, j, breaker)
		} else {
			err = saveDispatchJournal(ctx, d.Client, cm, j)
		}
		if err != nil {
			return out, withholdDecisions(decisions, reasonJournalUnavailable)
		}
		if arbiter.Ledger != nil {
			arbiter.Ledger.setBreaker(breaker)
		}
		// A successful CAS also refreshes resourceVersion for another write below.
		cm, j, err = loadDispatchJournal(ctx, d.Reader, d.Namespace)
		if err != nil {
			return out, withholdDecisions(decisions, reasonJournalUnavailable)
		}
	}
	// Admission ran before the journal was read. If the journal holds off a
	// workload the ledger did not, as on a new leader, or ends a holdoff it
	// had, admit again so this pass reports the holdoff as admission does.
	if arbiter.Ledger != nil {
		held := journalFailedMoves(j)
		changed := (len(held) != 0 || len(arbiter.Ledger.failedMoves) != 0) && !reflect.DeepEqual(held, arbiter.Ledger.failedMoves)
		arbiter.Ledger.setFailedMoves(held)
		if changed {
			decisions = d.admit(observed, candidates, cfg, arbiter)
		}
	}
	// Pending/transition rows remain visible even after policy stops emitting.
	for _, e := range reports {
		out, decisions = reportDispatchEntry(out, decisions, e)
	}
	pending := -1
	for i, e := range j.Entries {
		if !e.terminal() {
			if pending >= 0 {
				return out, withholdDecisions(decisions, reasonMultipleUnresolvedRequests)
			}
			pending = i
		}
	}
	if pending >= 0 {
		e := j.Entries[pending]
		out, decisions = reportDispatchEntry(out, decisions, e)
		// An applied annotation, acknowledged or stalled request only waits. A
		// prepared uncertain attempt may retry the exact UUID after full preflight.
		if e.Phase != dispatchPrepared {
			return out, withholdDecisions(decisions, reasonUnresolvedRequest)
		}
		if err := d.executionEnabled(ctx, cfg); err != nil {
			return out, withholdDecisions(decisions, err.Error())
		}
		req, err := requestForEntry(e)
		if err != nil {
			return out, withholdDecisions(decisions, reasonJournalPayloadInvalid)
		}
		// The configured migration API version never carries a request of a
		// later one.
		if req.SchemaVersion != snapshot.MigrationRequestV1 && d.Options.APIVersion != snapshot.MigrationRequestV2 {
			return out, withholdDecisions(decisions, RejectMigrationAPIVersion)
		}
		c := entryCandidate(e)
		c.HintTargetNodes = req.HintTargetNodes
		evidence, reason := d.preflight(ctx, nil, c, cfg, arbiter, j, &e)
		if reason != "" {
			return out, withholdDecisions(decisions, reason)
		}
		recordAcceptedCandidate(out, decisions, evidence.candidate)
		e = d.attemptDispatch(ctx, cm, j, pending, evidence, cfg)
		return reportDispatchEntry(out, decisions, e)
	}
	if err := d.executionEnabled(ctx, cfg); err != nil {
		return out, withholdDecisions(decisions, err.Error())
	}
	if !observationFresh(observed, d.now()) {
		return out, withholdDecisions(decisions, reasonObservationStale)
	}
	if j.BackoffUntil != nil && d.now().Before(*j.BackoffUntil) {
		return out, withholdDecisions(decisions, reasonFailureBackoff)
	}
	for i := range decisions {
		candidate := decisions[i].Candidate
		// A row that reports a journaled request is not a fresh candidate, and
		// preflighting it would replace the reason the journal records.
		if decisions[i].RequestUUID != "" || !decisions[i].Admitted || !candidate.Executable || candidate.Mode != constants.OMENative {
			continue
		}
		evidence, reason := d.preflight(ctx, observed, candidate, cfg, arbiter, j, nil)
		if reason != "" {
			decisions[i].DispatchReason = reason
			continue
		}
		recordAcceptedCandidate(out, decisions, evidence.candidate)
		e, err := newDispatchEntry(evidence.candidate, evidence.owner.UID, evidence.ir.Name, evidence.ir.UID, evidence.fingerprint, d.now())
		if err != nil {
			decisions[i].DispatchReason = reasonInvalidRequest
			continue
		}
		e.Targets = evidence.targets
		pruneDispatchHistory(j, evidence.historyWindow, d.now())
		j.Entries = append(j.Entries, e)
		if err := saveDispatchJournal(ctx, d.Client, cm, j); err != nil {
			decisions[i].DispatchReason = reasonJournalUnavailable
			return out, decisions
		}
		cm, j, err = loadDispatchJournal(ctx, d.Reader, d.Namespace)
		if err != nil {
			decisions[i].DispatchReason = reasonJournalUnavailable
			return out, decisions
		}
		// A bounded intent is durable before the first potentially applied write.
		e = d.attemptDispatch(ctx, cm, j, len(j.Entries)-1, evidence, cfg)
		out, decisions = reportDispatchEntry(out, decisions, e)
		return out, withholdDecisions(decisions, reasonSerialDispatchLimit)
	}
	return out, decisions
}

// RefreshHoldoffs reads the holdoffs of failed defragmentation moves from the
// journal into l, so the fencer and the policies see them before the pass
// decides anything; Execute refreshes them again after it reconciles. It
// reports whether l's holdoffs are known, and the error that kept it from
// reading the journal. An unreadable journal leaves those last read, and a
// leader that never read them does not know them. Without a journal nothing
// is ever held off.
func (d *Dispatcher) RefreshHoldoffs(ctx context.Context, l *Ledger) (bool, error) {
	if l == nil {
		return false, nil
	}
	if d.Reader == nil || d.Client == nil || d.Namespace == "" {
		return true, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, j, err := loadDispatchJournal(ctx, d.Reader, d.Namespace)
	if err == nil {
		l.setFailedMoves(journalFailedMoves(j))
	}
	return l.failedMovesLoaded, err
}

// restoreBreaker gives a new leader the circuit breaker its predecessors
// checkpointed on the journal, once per Ledger. Without a usable checkpoint
// the breaker starts empty, as it did before checkpoints existed.
func restoreBreaker(l *Ledger, cm *corev1.ConfigMap, now time.Time) bool {
	if l == nil || l.breakerRestored {
		return false
	}
	l.breakerRestored = true
	s, ok := restoredBreaker(cm, now)
	if ok {
		l.setBreaker(s)
	}
	return ok
}

// admit runs the arbiter; an admitted candidate stays withheld until a
// dispatch decision replaces its status. Admission is repeatable: its only
// Ledger write, AbsorbSnapshot, is idempotent for one snapshot.
func (d *Dispatcher) admit(observed *snapshot.ClusterSnapshot, candidates []policy.Candidate, cfg *config.Config, arbiter *Arbiter) []Decision {
	decisions := arbiter.Admit(observed, candidates, cfg, d.now())
	for i := range decisions {
		if decisions[i].Admitted {
			decisions[i].DispatchStatus = "withheld"
			decisions[i].DispatchReason = reasonExecutionDisabled
		}
	}
	return decisions
}

func (d *Dispatcher) executionEnabled(ctx context.Context, cfg *config.Config) error {
	if (d.Options.APIVersion != snapshot.MigrationRequestV1 && d.Options.APIVersion != snapshot.MigrationRequestV2) || cfg.Mode != config.ModeExecute || cfg.OMENativeMigrationEnabled == nil || !*cfg.OMENativeMigrationEnabled {
		return errors.New(reasonExecutionDisabled)
	}
	if d.Options.AcknowledgementTimeout <= 0 || d.Options.AcknowledgementTimeout > time.Hour || d.Options.FailureBackoff <= 0 || d.Options.FailureBackoff > time.Hour {
		return errors.New(reasonInvalidDispatchOptions)
	}
	if !dispatchConfigCooldownsValid(cfg) {
		return errors.New(reasonInvalidCooldown)
	}
	if d.Store != nil && d.Store.Get() != cfg {
		return errors.New(reasonConfigurationChanged)
	}
	if len(d.Policies) == 0 {
		return errors.New(reasonPolicyReplayUnavailable)
	}
	if ctx.Err() != nil {
		return errors.New(reasonDispatchDeadline)
	}
	if d.MaintenanceFence != nil && d.MaintenanceFence() != nil {
		return errors.New(reasonMaintenanceCordonFailed)
	}
	if d.Guard == nil {
		return errors.New(reasonGuardUnavailable)
	}
	if err := d.Guard(ctx); err != nil {
		return errors.New(reasonGuardUnavailable)
	}
	return nil
}

func withholdDecisions(ds []Decision, reason string) []Decision {
	for i := range ds {
		if ds[i].Admitted && (ds[i].DispatchStatus == "" || ds[i].DispatchStatus == "withheld") {
			ds[i].DispatchStatus = "withheld"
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
		status = "withheld"
	}
	decision := Decision{Candidate: c, Admitted: true, DispatchStatus: status, RequestUUID: e.UUID, DispatchReason: e.Reason}
	for i := range ds {
		if sameDispatchSource(ds[i].Candidate, c) && sameDispatchCause(ds[i].Candidate, c) {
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
