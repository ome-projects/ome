package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/metrics"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// SnapshotSource yields the freshest observation-loop snapshot; nil before
// the first pass. observer.Loop implements it.
type SnapshotSource interface {
	Latest() *snapshot.ClusterSnapshot
}

// snapshotRefresher is kept internal so Latest-only SnapshotSource
// implementations remain source-compatible. Early decisions fail closed when
// the configured source cannot also coordinate a refresh.
type snapshotRefresher interface {
	Refresh(context.Context) error
}

// MigrationDispatcher reconciles requests and gates new submissions. It also
// returns outstanding request observations that no policy currently emits.
type MigrationDispatcher interface {
	Execute(context.Context, *snapshot.ClusterSnapshot, []policy.Candidate, *config.Config, *Arbiter) ([]policy.Candidate, []Decision)
}

// holdoffRefresher is the optional half of a MigrationDispatcher that reads
// the holdoffs of failed defragmentation moves into the Ledger.
type holdoffRefresher interface {
	RefreshHoldoffs(context.Context, *Ledger) (bool, error)
}

// DecisionLoop is the leader-only decision Runnable: policies → optional
// dispatch and arbitration → reporter on the configured cadence.
// One pass at a time by construction — a single goroutine runs RunOnce, so
// an overrunning pass delays the next tick and never overlaps it: every
// safety bound assumes admissions are totally ordered.
type DecisionLoop struct {
	Snapshots SnapshotSource
	Store     *config.Store
	Policies  []policy.Policy
	// Predictions is optional and can only enrich non-executable advice.
	Predictions *PredictionStage
	Dispatcher  MigrationDispatcher
	// Cordoner is optional; it fences nodes under cordon maintenance rules
	// before moves are decided.
	Cordoner *MaintenanceCordoner
	// Fencer is optional; it maintains the TPU defragmentation fence before
	// moves are decided.
	Fencer   *DefragmentationFencer
	Arbiter  *Arbiter
	Reporter *Reporter
	Metrics  *metrics.Metrics
	Log      logr.Logger

	// EarlyTick requests a fresh supplemental pass without postponing the
	// regular deadline or interrupting a running pass. The channel has capacity
	// one so event storms coalesce.
	EarlyTick <-chan struct{}

	// timerClock drives the regular decision timer. Nil uses the real clock.
	timerClock clock.Clock

	// Now overrides the clock in tests.
	Now func() time.Time
}

var _ manager.Runnable = &DecisionLoop{}
var _ manager.LeaderElectionRunnable = &DecisionLoop{}

// NeedLeaderElection returns true: exactly one replica decides and acts.
func (l *DecisionLoop) NeedLeaderElection() bool { return true }

// Start runs a first pass once a configuration has been accepted, then
// regular passes at decisionLoopInterval; before that no policy runs. Early
// signals add fresh, serialized passes without moving the current regular
// deadline. The interval is reloaded when a regular deadline is consumed,
// including a deadline coincident with an early signal, and when the active
// configuration changes: the pending deadline is then recomputed under the
// new interval from the point the current one was armed, running at once if
// that instant has already passed.
func (l *DecisionLoop) Start(ctx context.Context) error {
	if !l.firstPass(ctx) {
		return nil
	}
	// Subscribe before reading the interval so an update landing between the
	// two still wakes the loop.
	changed := l.Store.Changed()
	clk := l.decisionClock()
	interval := l.Store.Get().DecisionLoopInterval.Duration
	armedAt := clk.Now()
	timer := clk.NewTimer(interval)
	defer timer.Stop()
	// resetCadence arms the next regular deadline one freshly loaded interval
	// after the consumed one.
	resetCadence := func() {
		interval = l.Store.Get().DecisionLoopInterval.Duration
		armedAt = clk.Now()
		timer.Reset(interval)
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C():
			l.runRegularPass(ctx)
			resetCadence()
		case <-l.EarlyTick:
			// The timer may become ready either just before the early signal or
			// while its refresh is in flight. Drain it in either case and count the
			// fresh attempt as the regular pass; otherwise leave the still-running
			// timer completely untouched.
			regularDue := false
			select {
			case <-timer.C():
				regularDue = true
			default:
			}
			l.runFreshDecisionLogged(ctx)
			if !regularDue {
				select {
				case <-timer.C():
					regularDue = true
				default:
				}
			}
			if regularDue {
				resetCadence()
			}
		case <-changed:
			changed = l.Store.Changed()
			next := l.Store.Get().DecisionLoopInterval.Duration
			if next == interval {
				continue
			}
			// Move the pending deadline to where the new interval places it
			// from the point the current one was armed. A deadline that has
			// already expired under the old interval is superseded by the
			// recomputed one.
			interval = next
			select {
			case <-timer.C():
			default:
			}
			if wait := armedAt.Add(interval).Sub(clk.Now()); wait > 0 {
				timer.Reset(wait)
			} else {
				l.runRegularPass(ctx)
				resetCadence()
			}
		}
	}
}

// firstPass runs the first decision pass once the store holds an accepted
// configuration. It returns false if ctx ends before one is accepted.
func (l *DecisionLoop) firstPass(ctx context.Context) bool {
	changed := l.Store.Changed()
	if !l.Store.Loaded() {
		l.Log.Info("no configuration accepted yet; no policy runs until one is")
		select {
		case <-ctx.Done():
			return false
		case <-changed:
		}
	}
	l.RunOnce(ctx)
	return true
}

// runRegularPass runs the pass owed at a regular deadline. An early signal
// already pending is folded into one fresh pass; a failed refresh skips that
// pass, but the consumed deadline still resets normal cadence.
func (l *DecisionLoop) runRegularPass(ctx context.Context) {
	if l.takeEarlyTick() {
		l.runFreshDecisionLogged(ctx)
	} else {
		l.RunOnce(ctx)
	}
}

func (l *DecisionLoop) takeEarlyTick() bool {
	select {
	case <-l.EarlyTick:
		return true
	default:
		return false
	}
}

func (l *DecisionLoop) runFreshDecisionLogged(ctx context.Context) {
	if err := l.runFreshDecision(ctx); err != nil {
		l.Log.Error(err, "snapshot refresh failed; skipping decision pass")
	}
}

func (l *DecisionLoop) runFreshDecision(ctx context.Context) error {
	if err := l.refresh(ctx); err != nil {
		return err
	}
	l.RunOnce(ctx)
	return nil
}

func (l *DecisionLoop) refresh(ctx context.Context) error {
	refresher, ok := l.Snapshots.(snapshotRefresher)
	if !ok {
		return fmt.Errorf("snapshot source does not support refresh")
	}
	if err := refresher.Refresh(ctx); err != nil {
		return fmt.Errorf("refresh snapshot: %w", err)
	}
	return nil
}

// RunOnce executes one decision pass against a snapshot observed under the
// configuration in force. Exported for tests; Start is its only production
// caller.
func (l *DecisionLoop) RunOnce(ctx context.Context) {
	started := l.now()
	snap, err := l.observation(ctx)
	if err != nil {
		l.Log.Error(err, "skipping decision pass")
		return
	}
	cfg := snap.Config
	snap = l.withMoveHoldoffs(ctx, snap)

	l.Reporter.ReportOMENativeState(snap.OMENativeExecutor.Available)
	l.Cordoner.Reconcile(ctx, snap, cfg)
	l.Fencer.Reconcile(ctx, snap, cfg)

	var candidates []policy.Candidate
	for _, p := range l.Policies {
		candidates = append(candidates, p.Evaluate(snap, cfg)...)
	}
	if l.Dispatcher == nil || cfg.Mode != config.ModeExecute {
		if l.Predictions != nil {
			candidates = l.Predictions.Annotate(ctx, snap, cfg, candidates)
		} else {
			for i, candidate := range candidates {
				candidates[i] = gateSchedulingCandidate(snap, cfg, candidate)
			}
		}
	}
	var decisions []Decision
	if l.Dispatcher != nil {
		// Execute also reconciles outstanding requests in recommend-only
		// mode, without submitting annotations in that mode.
		candidates, decisions = l.Dispatcher.Execute(ctx, snap, candidates, cfg, l.Arbiter)
	} else {
		decisions = l.Arbiter.Admit(snap, candidates, cfg, l.now())
	}

	if l.Arbiter.Ledger != nil && l.Arbiter.Ledger.BreakerOpen(l.now()) {
		l.Metrics.CircuitBreakerState.Set(1)
	} else {
		l.Metrics.CircuitBreakerState.Set(0)
	}

	l.Reporter.ReportCycle(ctx, candidates, decisions, cfg, l.now(), snap.Timestamp)

	l.Metrics.DecisionLoopDuration.Observe(l.now().Sub(started).Seconds())
}

// observation returns a snapshot observed under the configuration in force.
// The latest snapshot is refreshed once when absent or observed under another
// configuration, such as the built-in defaults before the first accepted
// document; if the refresh fails, there is nothing to decide on.
func (l *DecisionLoop) observation(ctx context.Context) (*snapshot.ClusterSnapshot, error) {
	if snap := l.matchingSnapshot(); snap != nil {
		return snap, nil
	}
	if err := l.refresh(ctx); err != nil {
		return nil, err
	}
	if snap := l.matchingSnapshot(); snap != nil {
		return snap, nil
	}
	return nil, errors.New("no snapshot observed under the configuration in force")
}

// matchingSnapshot returns the latest snapshot if it was observed under the
// configuration in force. The snapshot is read before the configuration so an
// observation started before a reload and published after it never matches.
func (l *DecisionLoop) matchingSnapshot() *snapshot.ClusterSnapshot {
	snap := l.Snapshots.Latest()
	cfg := l.Store.Get()
	if snap == nil || snap.Config != cfg {
		return nil
	}
	return snap
}

func (l *DecisionLoop) now() time.Time {
	if l.Now == nil {
		return time.Now()
	}
	return l.Now()
}

func (l *DecisionLoop) decisionClock() clock.Clock {
	if l.timerClock == nil {
		return clock.RealClock{}
	}
	return l.timerClock
}

// withMoveHoldoffs adds the holdoffs of failed defragmentation moves to snap,
// so the fencer, the policies and the dispatcher's replay judge a held-off
// Instance alike, on a new leader's first pass too. Without a dispatcher that
// keeps a journal, nothing is held off.
func (l *DecisionLoop) withMoveHoldoffs(ctx context.Context, snap *snapshot.ClusterSnapshot) *snapshot.ClusterSnapshot {
	r, ok := l.Dispatcher.(holdoffRefresher)
	if !ok || l.Arbiter == nil || l.Arbiter.Ledger == nil {
		return snap
	}
	known, err := r.RefreshHoldoffs(ctx, l.Arbiter.Ledger)
	if err != nil {
		// A leader that never read the holdoffs opens no drain; say why.
		l.Log.Error(err, "reading failed-move holdoffs from the dispatch journal", "holdoffsKnown", known)
	}
	holdoffs, _ := l.Arbiter.Ledger.MoveHoldoffs()
	return snap.WithMoveHoldoffs(holdoffs, known)
}
