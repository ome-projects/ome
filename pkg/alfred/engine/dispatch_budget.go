package engine

import (
	"context"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/scheduling/input"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// migrationKey identifies one migration request across cluster objects and the
// journal by owner InferenceService UID and request UUID.
type migrationKey struct{ owner, id string }

// dispatchBudget unions UUID identities, not counts from disjoint caches.
// Every migration its reads show live counts, whatever the journal says of
// its request. An unresolved migration of the candidate's workload blocks it.
// Domain defragmentation moves and the other moves budget apart: a request
// Alfred made for one kind never counts toward the other's caps. For the
// other moves any unresolved migration, another requester's too, blocks this
// conservative serial path. For a domain move an unresolved migration counts
// toward the domain policy's in-flight cap.
func dispatchBudget(s *input.Snapshot, j *dispatchJournal, c policy.Candidate, cfg *config.Config, now time.Time, existing *dispatchEntry) string {
	if !dispatchConfigCooldownsValid(cfg) {
		return reasonInvalidCooldown
	}
	active, hourly := map[migrationKey]bool{}, map[migrationKey]bool{}
	workloadWindow := cfg.PerWorkloadCooldown()
	own, workloadUID := migrationKey{}, ""
	if existing != nil {
		own = migrationKey{string(existing.WorkloadUID), existing.UUID}
	}
	for _, owner := range s.InferenceServices {
		window, valid := dispatchWorkloadCooldown(&owner, cfg)
		if !valid {
			return reasonInvalidCooldown
		}
		if owner.Namespace == c.Workload.Namespace && owner.Name == c.Workload.Name {
			workloadWindow, workloadUID = window, string(owner.UID)
		}
		for annotation := range owner.Annotations {
			if id, ok := strings.CutPrefix(annotation, migrationRequestPrefix); ok {
				k := migrationKey{string(owner.UID), id}
				active[k] = true
				hourly[k] = true
			}
		}
	}
	if c.Reason == policy.ReasonNodeUnhealthy {
		workloadWindow = cfg.HealthCooldownFloor()
	}
	for _, ir := range s.InferenceReplicas {
		owner := ""
		for _, ref := range ir.OwnerReferences {
			if ref.Kind == "InferenceService" {
				owner = string(ref.UID)
				break
			}
		}
		if owner == "" && len(ir.Status.Migrations) > 0 {
			return RejectMigrationStateInvalid
		}
		for _, m := range ir.Status.Migrations {
			if m.RequestUUID == "" || m.StartedAt.IsZero() || m.StartedAt.After(now.Add(statusClockSkew)) {
				return RejectMigrationStateInvalid
			}
			k := migrationKey{owner, m.RequestUUID}
			switch m.Phase {
			case v1beta1.MigrationPhaseCompleted, v1beta1.MigrationPhaseFailed, v1beta1.MigrationPhaseRelocated:
				// A terminal row and a still-present annotation are not cancellation;
				// pending annotations conservatively continue to occupy the serial gate.
			case v1beta1.MigrationPhaseAccepted, v1beta1.MigrationPhaseSurgePending, v1beta1.MigrationPhaseSurgeReady, v1beta1.MigrationPhaseDraining:
				active[k] = true
			default:
				return RejectMigrationStateInvalid
			}
			if now.Sub(m.StartedAt.Time) <= time.Hour {
				hourly[k] = true
			}
		}
	}
	for _, e := range j.Entries {
		k := migrationKey{string(e.WorkloadUID), e.UUID}
		if !e.terminal() {
			active[k] = true
		}
		if now.Sub(e.storedAt()) <= time.Hour && e.charged() {
			hourly[k] = true
		}
		if e.UUID == existingUUID(existing) || !j.leavesCooldown(e, c.Reason) {
			continue
		}
		if e.Workload == c.Workload && e.CompletedAt != nil && now.Sub(*e.CompletedAt) < workloadWindow {
			return RejectCooldown
		}
	}
	delete(active, own)
	delete(hourly, own)
	for k := range active {
		if k.owner == workloadUID {
			return RejectWorkloadBusy
		}
	}
	if reason := laneCapReason(active, hourly, c, cfg, j, now); reason != "" {
		return reason
	}
	if c.Reason != policy.ReasonNodeUnhealthy && journalNodeCooling(j, c.FromNode, cfg.PerNodeCooldown(), now, existing, c.Reason) {
		return RejectNodeCooldown
	}
	return ""
}

// laneCapReason applies the in-flight cap, hourly cap and failure backoff of
// c's lane, excluding migrations Alfred requested for the other lane.
func laneCapReason(active, hourly map[migrationKey]bool, c policy.Candidate, cfg *config.Config, j *dispatchJournal, now time.Time) string {
	domain := domainMove(c.Reason)
	requests := journalRequests(j)
	for _, set := range []map[migrationKey]bool{active, hourly} {
		for k := range set {
			if r, ok := requests[k.id]; ok && r.domain != domain {
				delete(set, k)
			}
		}
	}
	if domain {
		policyCaps := cfg.Policies.DomainDefragmentation
		moves := 0
		for k := range hourly {
			if requests[k.id].domain {
				moves++
			}
		}
		switch {
		case len(active) >= policyCaps.MaxInFlight:
			return RejectInFlightCap
		case moves >= policyCaps.MaxMovesPerHour:
			return RejectHourlyCap
		}
		return ""
	}
	switch {
	case len(active) > 0:
		return RejectInFlightCap
	case len(hourly) >= cfg.MaxMigrationsPerHour:
		return RejectHourlyCap
	case j.BackoffUntil != nil && now.Before(*j.BackoffUntil):
		return reasonFailureBackoff
	}
	return ""
}

// liveRequests returns the UUIDs of the requests the capture shows live: an
// annotation on an owner, or a status row that has not ended.
func liveRequests(s *input.Snapshot) map[string]bool {
	live := map[string]bool{}
	for _, owner := range s.InferenceServices {
		for annotation := range owner.Annotations {
			if id, ok := strings.CutPrefix(annotation, migrationRequestPrefix); ok {
				live[id] = true
			}
		}
	}
	for _, ir := range s.InferenceReplicas {
		for _, m := range ir.Status.Migrations {
			if !m.Phase.Terminal() {
				live[m.RequestUUID] = true
			}
		}
	}
	return live
}

// liveRequestsNow reads which requests are live on the lossless reader.
func (d *Dispatcher) liveRequestsNow(ctx context.Context) (map[string]bool, error) {
	var owners v1beta1.InferenceServiceList
	var replicas v1beta1.InferenceReplicaList
	if err := d.Reader.List(ctx, &owners); err != nil {
		return nil, err
	}
	if err := d.Reader.List(ctx, &replicas); err != nil {
		return nil, err
	}
	return liveRequests(&input.Snapshot{InferenceServices: owners.Items, InferenceReplicas: replicas.Items}), nil
}

// domain reports whether entry e requests a domain defragmentation move, as
// its record says.
func (journal *dispatchJournal) domain(e dispatchEntry) bool {
	if rec, ok := journal.records.Requests[e.UUID]; ok {
		return rec.Domain
	}
	return payloadIsDomain(e)
}

// payloadIsDomain reads from its payload whether e requests a domain
// defragmentation move, for an entry that has no record yet.
func payloadIsDomain(e dispatchEntry) bool {
	req, err := requestForEntry(e)
	return err == nil && domainMove(req.Reason)
}

// journalRequests is the Ledger's view of the requests the journal holds, and
// of those whose entries left it.
func journalRequests(j *dispatchJournal) map[string]journaledRequest {
	requests := map[string]journaledRequest{}
	for id, rec := range j.records.Requests {
		if r := (journaledRequest{domain: rec.Domain}); rec.Left != nil {
			if at := rec.chargedAt(); at != nil {
				r.at = *at
			}
			requests[id] = r
		}
	}
	for _, e := range j.Entries {
		r := journaledRequest{domain: j.domain(e)}
		if e.charged() {
			r.at = e.storedAt()
		}
		requests[e.UUID] = r
	}
	return requests
}

// domainBackoffUntil is when the failure backoff of domain defragmentation
// moves ends: backoff after the newest failed one the journal holds.
func domainBackoffUntil(j *dispatchJournal, backoff time.Duration) time.Time {
	var until time.Time
	for _, e := range j.Entries {
		if e.failedMove() && e.CompletedAt != nil && j.domain(e) && e.CompletedAt.Add(backoff).After(until) {
			until = e.CompletedAt.Add(backoff)
		}
	}
	return until
}

// Validate raw minutes before conversion: a wrapped duration would erase
// required history and turn a cooldown into permission to move immediately.
func dispatchConfigCooldownsValid(cfg *config.Config) bool {
	for _, minutes := range []int{cfg.PerNodeCooldownMinutes, cfg.PerWorkloadCooldownMinutes, cfg.Policies.NodeHealth.HealthCooldownFloorMinutes, cfg.RecentPlacementCooldownMinutes} {
		if _, valid := dispatchCooldownDuration(int64(minutes)); !valid {
			return false
		}
	}
	return true
}

func dispatchCooldownDuration(minutes int64) (time.Duration, bool) {
	if minutes < 0 || minutes > math.MaxInt64/int64(time.Minute) {
		return 0, false
	}
	return time.Duration(minutes) * time.Minute, true
}

// Use admission's public override, including zero. Unlike advisory projection,
// execution fails closed on malformed or unrepresentable explicit values.
func dispatchWorkloadCooldown(owner *v1beta1.InferenceService, cfg *config.Config) (time.Duration, bool) {
	if raw, present := owner.Annotations[constants.AlfredCooldownMinutesAnnotationKey]; present {
		minutes, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return 0, false
		}
		return dispatchCooldownDuration(minutes)
	}
	return dispatchCooldownDuration(int64(cfg.PerWorkloadCooldownMinutes))
}

// Retain enough terminal history for both the hourly budget and every current
// cooldown, including another workload's override. A later unrelated dispatch
// must not erase a node/workload cooldown still needed after leader failover.
func dispatchHistoryWindow(s *input.Snapshot, cfg *config.Config) (time.Duration, bool) {
	if !dispatchConfigCooldownsValid(cfg) {
		return 0, false
	}
	window := max(dispatchHistoryTTL, cfg.PerNodeCooldown(), cfg.PerWorkloadCooldown(), cfg.HealthCooldownFloor())
	for i := range s.InferenceServices {
		override, valid := dispatchWorkloadCooldown(&s.InferenceServices[i], cfg)
		if !valid {
			return 0, false
		}
		window = max(window, override)
	}
	return window, true
}

// failedMoveHoldoffEntries bounds the failed moves the journal keeps beyond
// its history window for the holdoff, so the holdoff cannot fill the journal
// and withhold evacuations. Past the bound the oldest holdoffs end early.
const failedMoveHoldoffEntries = 16

func pruneDispatchHistory(j *dispatchJournal, window time.Duration, now time.Time) {
	// prune drops terminal entries that completed before horizon. Failures
	// at or after it stay anyway, so they take none of the cap.
	horizon := now.Add(-max(dispatchHistoryTTL, window))
	var failed []dispatchEntry
	for _, e := range failedDefragmentationMoves(j) {
		if now.Sub(*e.CompletedAt) < failedMoveHoldoff && e.CompletedAt.Before(horizon) {
			failed = append(failed, e)
		}
	}
	sort.Slice(failed, func(a, b int) bool {
		if !failed[a].CompletedAt.Equal(*failed[b].CompletedAt) {
			return failed[a].CompletedAt.After(*failed[b].CompletedAt)
		}
		return failed[a].UUID < failed[b].UUID
	})
	held := map[string]bool{}
	for _, e := range failed[:min(len(failed), failedMoveHoldoffEntries)] {
		held[e.UUID] = true
	}
	keep := func(e dispatchEntry) bool { return held[e.UUID] }
	// Keep the journal's fixed one-hour pruning contract unchanged. Moving
	// its effective clock backwards extends retention; the existing size and
	// entry bounds fail closed if all remaining history is still needed.
	j.prune(horizon.Add(dispatchHistoryTTL), keep)
}

// dispatchDomainEntriesMax bounds the journal entries of domain moves, so
// they leave the rest of the journal to every other move.
const dispatchDomainEntriesMax = dispatchMaxEntries / 2

// makeRoom evicts terminal domain entries, oldest first, until the journal
// has room for another entry of one kind. Room for a domain move comes only
// from entries that hold no workload off, within the domain lane's share.
// Room for any other move may take every terminal domain entry: finished
// domain moves never withhold an evacuation. Charges and target holdoffs
// live in the records, which keep them. Other entries stay. It reports
// whether there is room.
func (journal *dispatchJournal) makeRoom(l lane, now time.Time) bool {
	held := map[string]bool{}
	for _, e := range failedDefragmentationMoves(journal) {
		if now.Sub(*e.CompletedAt) < failedMoveHoldoff {
			held[e.UUID] = true
		}
	}
	holdsNothing := func(e dispatchEntry) bool { return journal.domain(e) && !held[e.UUID] }
	for journal.full(l) {
		if journal.evictOldest(holdsNothing) {
			continue
		}
		if l.domain || !journal.evictOldest(journal.domain) {
			return false
		}
	}
	return true
}

// full reports whether the journal has no room for another entry of lane l:
// it holds dispatchMaxEntries, or, for a domain move, the domain lane's share.
func (journal *dispatchJournal) full(l lane) bool {
	if len(journal.Entries) >= dispatchMaxEntries {
		return true
	}
	if !l.domain {
		return false
	}
	domain := 0
	for _, e := range journal.Entries {
		if journal.domain(e) {
			domain++
		}
	}
	return domain >= dispatchDomainEntriesMax
}

// evictOldest drops the terminal entry may selects that completed first, and
// reports whether there was one.
func (journal *dispatchJournal) evictOldest(may func(dispatchEntry) bool) bool {
	oldest := -1
	for i, e := range journal.Entries {
		if e.terminal() && may(e) && (oldest < 0 || e.CompletedAt.Before(*journal.Entries[oldest].CompletedAt)) {
			oldest = i
		}
	}
	if oldest < 0 {
		return false
	}
	journal.Entries = slices.Delete(journal.Entries, oldest, oldest+1)
	return true
}

// workloadObject is one InferenceService object: a workload deleted and
// recreated under the same name is another object, with another UID. Journal
// entries always carry the UID (validateDispatchEntry).
type workloadObject struct {
	workload types.NamespacedName
	uid      types.UID
}

// failedDefragmentationMoves returns, for each workload object, its newest
// failed defragmentation move when no successful move of the object, of any
// cause, completed at or after it. A later failed move, an evacuation
// included, does not end the holdoff. A move that failed for a placement
// timeout says nothing about its workload: it holds nothing off, and ends no
// holdoff either. The journaled request keeps the move's cause, so the journal
// schema is unchanged.
func failedDefragmentationMoves(j *dispatchJournal) map[workloadObject]dispatchEntry {
	failed := map[workloadObject]dispatchEntry{}
	succeeded := map[workloadObject]time.Time{}
	for _, e := range j.Entries {
		if !e.terminal() {
			continue
		}
		object := workloadObject{workload: e.Workload, uid: e.WorkloadUID}
		if e.Phase == dispatchCompleted {
			if at, seen := succeeded[object]; !seen || e.CompletedAt.After(at) {
				succeeded[object] = *e.CompletedAt
			}
			continue
		}
		if req, err := requestForEntry(e); !e.failedMove() || e.Reason == reasonPlacementTimeout || e.Reason == reasonRequestRefused || err != nil || !defragmentationCause(req.Reason) {
			continue
		}
		if prev, seen := failed[object]; !seen || !e.CompletedAt.Before(*prev.CompletedAt) {
			failed[object] = e
		}
	}
	for object, e := range failed {
		if at, seen := succeeded[object]; seen && !at.Before(*e.CompletedAt) {
			delete(failed, object)
		}
	}
	return failed
}

// entryTargetHoldoffs maps each value of the required target of a move that
// failed for a placement timeout, as "<topology key>=<value>", to targetHoldoff
// after that failure.
func entryTargetHoldoffs(e dispatchEntry) map[string]time.Time {
	if !e.terminal() || e.Phase != dispatchFailed || e.Reason != reasonPlacementTimeout {
		return nil
	}
	req, err := requestForEntry(e)
	if err != nil || req.RequiredTarget == nil {
		return nil
	}
	holdoffs := map[string]time.Time{}
	for _, value := range req.RequiredTarget.Values {
		holdoffs[snapshot.TargetHoldoffKey(req.RequiredTarget.TopologyKey, value)] = e.CompletedAt.Add(targetHoldoff)
	}
	return holdoffs
}

// journalPinnedRequests maps each request with a required target that may be
// running to what it claims: written or acknowledged, and not ended, or
// completed within completedPinSettle of when Alfred read it so, which its
// record keeps after the entry is pruned.
func journalPinnedRequests(j *dispatchJournal, now time.Time) map[string]snapshot.PinnedRequest {
	pinned := map[string]snapshot.PinnedRequest{}
	for _, e := range j.Entries {
		if e.terminal() || (e.Phase == dispatchPrepared && e.LastAttempt == nil) {
			continue
		}
		if pin, ok := entryPin(e, j.records.Requests[e.UUID].Nodes); ok {
			pinned[e.UUID] = pin.pinned()
		}
	}
	for id, rec := range j.records.Requests {
		if rec.Receiver != nil && now.Sub(*rec.CompletedSeen) < completedPinSettle {
			pinned[id] = rec.Receiver.pinned()
		}
	}
	return pinned
}

// journalTargetHoldoffs merges the target holdoffs of the journal's entries
// and its records: the latest when several moves into a target failed.
func journalTargetHoldoffs(j *dispatchJournal) map[string]time.Time {
	holdoffs := map[string]time.Time{}
	maps.Copy(holdoffs, j.records.Targets)
	for _, e := range j.Entries {
		for key, until := range entryTargetHoldoffs(e) {
			if until.After(holdoffs[key]) {
				holdoffs[key] = until
			}
		}
	}
	return holdoffs
}

// journalFailedMoves is the Ledger's view of failedDefragmentationMoves.
func journalFailedMoves(j *dispatchJournal) map[types.NamespacedName]map[types.UID]time.Time {
	out := map[types.NamespacedName]map[types.UID]time.Time{}
	for object, e := range failedDefragmentationMoves(j) {
		if out[object.workload] == nil {
			out[object.workload] = map[types.UID]time.Time{}
		}
		out[object.workload][object.uid] = *e.CompletedAt
	}
	return out
}

func existingUUID(e *dispatchEntry) string {
	if e == nil {
		return ""
	}
	return e.UUID
}

// leavesCooldown reports whether the move of e starts a cooldown for a move
// for reason: a request that never ran starts none, and a domain move none
// for an evacuation.
func (journal *dispatchJournal) leavesCooldown(e dispatchEntry, reason string) bool {
	return !e.neverRan() && (defragmentationCause(reason) || !journal.domain(e))
}

func journalNodeCooling(j *dispatchJournal, node string, window time.Duration, now time.Time, existing *dispatchEntry, reason string) bool {
	for _, e := range j.Entries {
		if e.UUID == existingUUID(existing) || !j.leavesCooldown(e, reason) {
			continue
		}
		at := e.CreatedAt
		if e.CompletedAt != nil {
			at = *e.CompletedAt
		}
		if now.Sub(at) >= window {
			continue
		}
		if e.FromNode == node {
			return true
		}
		for _, target := range e.Targets {
			if target == node {
				return true
			}
		}
	}
	return false
}
