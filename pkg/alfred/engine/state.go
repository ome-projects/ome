// Package engine is Alfred's decision core: the Arbiter that admits or
// rejects the merged candidate stream under the global safety bounds, and the
// Ledger that carries the little cross-pass state arbitration needs.
// Everything here is pure and
// clock-injected: methods take `now`, hold no client, and re-derive whatever
// they can from the snapshot so leader failover degrades safety margins,
// never correctness.
package engine

import (
	"maps"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// Breaker parameters (OEP-fixed): trip when more than half of the recent
// outcomes failed, pause everything for an hour.
const (
	breakerWindow   = 10
	breakerPause    = 60 * time.Minute
	breakerMinTrips = 4 // outcomes required before the breaker may trip
)

// failedMoveHoldoff is how long defragmentation leaves a workload alone after
// a defragmentation move of it failed. A failed move tends to fail again, and
// the next maintenance window is usually a day later.
const failedMoveHoldoff = 24 * time.Hour

// targetHoldoff is how long no move is planned into a required target after a
// move into it failed for a placement timeout: the room it was planned on was
// taken, and the plan needs a fresh look at that target.
const targetHoldoff = time.Hour

// ledgerRetention bounds how long a dispatch record matters: the hourly cap
// looks back one hour, the node cooldown far less, and the dispatcher's
// abandon timeout for a stalled migration is also one hour.
const ledgerRetention = time.Hour

// DispatchRecord is one actuation the engine performed: who moved, from
// where, toward which claimed target, and under which policy class.
type DispatchRecord struct {
	Workload types.NamespacedName
	FromNode string
	// Target is the claimed placement (first feasible hint at admission);
	// empty for an eviction expected to reuse its source.
	Target string
	// GPUs is the replacement footprint the migration will occupy on
	// Target while in flight.
	GPUs int64
	// Health marks a node-health evacuation (class-aware rules).
	Health bool
	At     time.Time

	// absorbed is set once the snapshot reflects the migration's outcome;
	// the record then stops claiming capacity but still counts toward the
	// hourly ledger.
	absorbed bool
}

// Ledger is the Arbiter's cross-pass memory. In-flight state is
// authoritative in the snapshot (request annotations + non-terminal
// MigrationHistory, rebuilt every pass); the ledger adds only what the
// cluster cannot carry: dispatch claims not yet visible in the snapshot, the
// rolling hourly window, the outcome ring, the breaker clock, and what it
// loads from the dispatch journal (load). On leader failover a fresh ledger
// under-counts toward safety (caps re-derive from the snapshot via max) and
// never resumes stale claims.
type Ledger struct {
	// dispatches holds every actuation of the last hour (ledgerRetention),
	// appended by RecordDispatch after the Dispatcher writes a request and
	// reconciled by AbsorbSnapshot each pass. One list feeds three reads
	// with different lifetimes: the rolling-hour cap counts every record,
	// absorbed or not (DispatchesWithinHour); the per-node cooldown reads
	// target landings and defrag-class sources inside its 10m window
	// (NodeCooling); and the capacity arithmetic counts only records whose
	// migration is still in flight — AbsorbSnapshot marks a record
	// absorbed once its workload shows a newer terminal migration or has
	// left the cluster, releasing the claim (ActiveClaims).
	dispatches []DispatchRecord

	// outcomes is the circuit breaker's evidence: one bool per terminal
	// migration outcome (true = completed), newest last, capped at
	// breakerWindow. RecordOutcome trips the breaker when at least
	// breakerMinTrips outcomes are held and more than half are failures,
	// then clears the slice so the post-pause window starts fresh instead
	// of re-tripping on stale failures. The Dispatcher checkpoints it and
	// breakerTil on the dispatch journal in the write that makes the
	// outcomes terminal, and every journal load restores them
	// (syncBreakers). Without a usable checkpoint a new leader starts with
	// an empty window, and the caps still bound churn while it refills.
	outcomes []bool

	// breakerTil is the instant execution resumes after a breaker trip
	// (now + breakerPause at trip time); the zero value means the breaker
	// has never tripped. BreakerOpen is simply now < breakerTil — nothing
	// resets it early, and RecordOutcome may push it further out.
	breakerTil time.Time

	// domainBreaker is the circuit breaker of domain defragmentation moves,
	// checkpointed beside the one above. Their outcomes count only here, and
	// the breaker above holds only the other moves.
	domainBreaker breakerState

	// failedMoves maps each workload, by name and then InferenceService UID,
	// to the completion time of its newest failed defragmentation move when
	// no successful move of that object completed since. The Dispatcher
	// replaces it from the dispatch journal on every pass that loads the
	// journal, so it survives failover with the journal.
	failedMoves map[types.NamespacedName]map[types.UID]time.Time
	// failedMovesLoaded is set once failedMoves has been read from the
	// journal. Until then a new leader does not know which workloads are
	// held off.
	failedMovesLoaded bool

	// requests maps the UUID of each request the dispatch journal holds to
	// its kind and request time, read with failedMoves. Domain defragmentation
	// moves and the other moves budget apart; a migration missing here is
	// another requester's.
	requests map[string]journaledRequest

	// beneficiaryRequests holds when the journal's submitted requests for
	// each beneficiary were made.
	beneficiaryRequests map[string][]time.Time

	// targetHoldoffs holds until when each required target is held off, read
	// from the journal with failedMoves (journalTargetHoldoffs).
	targetHoldoffs map[string]time.Time

	// pinnedRequests holds the room each request with a required target that
	// may be running claims, read from the journal (journalPinnedRequests).
	pinnedRequests map[string]snapshot.PinnedRequest
}

// journaledRequest is the arbiter's view of one request Alfred journaled.
type journaledRequest struct {
	domain bool      // a domain defragmentation move
	at     time.Time // when it was made; zero for a request never sent
}

// breakerState is the circuit breaker's state: the outcome window and the
// instant execution resumes after a trip.
type breakerState struct {
	outcomes []bool
	til      time.Time
}

func (s breakerState) clone() breakerState {
	return breakerState{outcomes: slices.Clone(s.outcomes), til: s.til}
}

func (l *Ledger) breaker() breakerState {
	return breakerState{outcomes: l.outcomes, til: l.breakerTil}.clone()
}

func (l *Ledger) setBreaker(s breakerState) { l.outcomes, l.breakerTil = s.outcomes, s.til }

// NewLedger returns an empty ledger.
func NewLedger() *Ledger { return &Ledger{} }

// RecordDispatch appends one performed actuation.
func (l *Ledger) RecordDispatch(rec DispatchRecord) {
	l.dispatches = append(l.dispatches, rec)
}

// RecordOutcome appends one terminal migration outcome and trips the breaker
// when the recent window is majority-failure. The minimum-sample floor keeps
// one unlucky first move from freezing execution for an hour.
func (l *Ledger) RecordOutcome(success bool, now time.Time) {
	s := l.breaker()
	s.record(success, now)
	l.setBreaker(s)
}

func (s breakerState) equal(o breakerState) bool {
	return slices.Equal(s.outcomes, o.outcomes) && s.til.Equal(o.til)
}

func (s *breakerState) record(success bool, now time.Time) {
	s.outcomes = append(s.outcomes, success)
	if len(s.outcomes) > breakerWindow {
		s.outcomes = s.outcomes[len(s.outcomes)-breakerWindow:]
	}
	failures := 0
	for _, ok := range s.outcomes {
		if !ok {
			failures++
		}
	}
	if len(s.outcomes) >= breakerMinTrips && failures*2 > len(s.outcomes) {
		s.til = now.Add(breakerPause)
		// A fresh window after the pause: stale failures must not
		// re-trip the breaker off the first post-resume outcome.
		s.outcomes = nil
	}
}

// RecentMoveFailed reports whether a defragmentation move of the workload
// failed within failedMoveHoldoff of now with no successful move since. The
// holdoff belongs to the object whose move failed, so a workload recreated
// under the same name with a new uid is not held off. An empty uid, when the
// current object is unknown, matches every object of that name.
func (l *Ledger) RecentMoveFailed(workload types.NamespacedName, uid types.UID, now time.Time) bool {
	for failedUID, at := range l.failedMoves[workload] {
		if (uid == "" || uid == failedUID) && now.Sub(at) < failedMoveHoldoff {
			return true
		}
	}
	return false
}

// load sets what l knows from journal j as of now: the failed moves that hold
// workloads off, the journaled requests, the requests per beneficiary, the
// target holdoffs and the pinned requests.
func (l *Ledger) load(j *dispatchJournal, now time.Time) {
	l.failedMoves, l.failedMovesLoaded = journalFailedMoves(j), true
	l.requests = journalRequests(j)
	l.beneficiaryRequests = beneficiaryRequests(j)
	l.targetHoldoffs = journalTargetHoldoffs(j)
	l.pinnedRequests = journalPinnedRequests(j, now)
}

// annotate returns snap with what l loaded from the journal as of now: the
// move holdoffs, the moves per beneficiary, the targets held off and the
// pinned requests. The decision pass and the dispatcher's policy replays so
// judge alike.
func (l *Ledger) annotate(snap *snapshot.ClusterSnapshot, now time.Time) *snapshot.ClusterSnapshot {
	snap = snap.WithMoveHoldoffs(l.MoveHoldoffs())
	snap.BeneficiaryMoves = l.BeneficiaryMoves(now)
	snap.TargetHoldoffs = l.TargetHoldoffs(now)
	snap.PinnedRequests = l.PinnedRequests()
	return snap
}

// MoveHoldoffs returns, for the snapshot, the instant each held-off workload
// may be moved again. known is false until the holdoffs have been read from
// the journal.
func (l *Ledger) MoveHoldoffs() (holdoffs map[types.NamespacedName]map[types.UID]time.Time, known bool) {
	if l == nil {
		return nil, false
	}
	holdoffs = make(map[types.NamespacedName]map[types.UID]time.Time, len(l.failedMoves))
	for workload, byUID := range l.failedMoves {
		holdoffs[workload] = make(map[types.UID]time.Time, len(byUID))
		for uid, at := range byUID {
			holdoffs[workload][uid] = at.Add(failedMoveHoldoff)
		}
	}
	return holdoffs, l.failedMovesLoaded
}

// BeneficiaryMoves counts, for the snapshot, the requests submitted for each
// beneficiary in the day before now.
func (l *Ledger) BeneficiaryMoves(now time.Time) map[string]int {
	moves := map[string]int{}
	for beneficiary, times := range l.beneficiaryRequests {
		for _, at := range times {
			if now.Sub(at) < beneficiaryMoveWindow {
				moves[beneficiary]++
			}
		}
	}
	return moves
}

// PinnedRequests returns, for the snapshot, the room each journaled request
// with a required target claims until it ends, by request UUID.
func (l *Ledger) PinnedRequests() map[string]snapshot.PinnedRequest {
	return maps.Clone(l.pinnedRequests)
}

// TargetHoldoffs returns, for the snapshot, the required targets held off at
// now, by "<topology key>=<value>", and until when.
func (l *Ledger) TargetHoldoffs(now time.Time) map[string]time.Time {
	holdoffs := map[string]time.Time{}
	for target, until := range l.targetHoldoffs {
		if now.Before(until) {
			holdoffs[target] = until
		}
	}
	return holdoffs
}

// BreakerOpen reports whether the circuit breaker is holding execution of
// every move but domain defragmentation moves.
func (l *Ledger) BreakerOpen(now time.Time) bool { return now.Before(l.breakerTil) }

// DomainBreakerOpen reports whether the circuit breaker of domain
// defragmentation moves is holding them.
func (l *Ledger) DomainBreakerOpen(now time.Time) bool { return now.Before(l.domainBreaker.til) }

// BreakerOpenUntil exposes the hold deadline for reporting.
func (l *Ledger) BreakerOpenUntil() time.Time { return l.breakerTil }

// AbsorbSnapshot reconciles the ledger against a fresh snapshot: records
// older than the retention window drop out entirely, and a record stops
// claiming capacity once its migration can no longer occupy the target —
// the workload shows a terminal migration newer than the dispatch (the
// replacement pod, if any, is now real occupancy), or the workload is gone
// from the cluster altogether. Absorbed records still count toward the
// hourly ledger.
func (l *Ledger) AbsorbSnapshot(snap *snapshot.ClusterSnapshot, now time.Time) {
	kept := l.dispatches[:0]
	for _, rec := range l.dispatches {
		if now.Sub(rec.At) > ledgerRetention {
			continue
		}
		if !rec.absorbed {
			if w, ok := snap.Workloads[rec.Workload]; !ok {
				rec.absorbed = true
			} else if w.LastMigration != nil && w.LastMigration.After(rec.At) {
				rec.absorbed = true
			}
		}
		kept = append(kept, rec)
	}
	l.dispatches = kept
}

// DispatchesWithinHour counts this ledger's actuations in the rolling hour.
func (l *Ledger) DispatchesWithinHour(now time.Time) int {
	count := 0
	for _, rec := range l.dispatches {
		if now.Sub(rec.At) <= time.Hour {
			count++
		}
	}
	return count
}

// NodeCooling reports the target-scoped per-node cooldown: a node an action
// landed on as a target — or left as the source of a routine (defrag-class)
// move — within the window. Health-evacuation sources are exempt: the point
// of a drain is outflow, bounded by the in-flight cap instead.
func (l *Ledger) NodeCooling(node string, window time.Duration, now time.Time) bool {
	if node == "" {
		// Eviction records carry an empty Target; an empty query must
		// not match them.
		return false
	}
	for _, rec := range l.dispatches {
		if now.Sub(rec.At) >= window {
			continue
		}
		if rec.Target == node {
			return true
		}
		if rec.FromNode == node && !rec.Health {
			return true
		}
	}
	return false
}

// ActiveClaims sums the replacement GPUs of unabsorbed dispatches per target
// node — capacity a still-running migration will occupy, which must count as
// allocated so two admissions can never both "fit" into the same free block.
func (l *Ledger) ActiveClaims() map[string]int64 {
	claims := map[string]int64{}
	for _, rec := range l.dispatches {
		if rec.absorbed || rec.Target == "" {
			continue
		}
		claims[rec.Target] += rec.GPUs
	}
	return claims
}
