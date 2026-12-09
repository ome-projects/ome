package canary

import (
	"k8s.io/apimachinery/pkg/api/equality"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/rollout"
)

// unitState is what the executor projects for one Component: the canary
// record, the phase and traffic derived from it, and the rolled-out revision
// fields it publishes at the canary's start and end.
type unitState struct {
	canary       *v1beta1.CanaryStatus
	phase        v1beta1.RolloutPhase
	traffic      []v1beta1.ComponentTrafficTarget
	revisions    rolledOutRevisions
	waitWarnings string
	tracksWait   bool
}

// rolledOutRevisions is the executor-published revision triple of one
// Component.
type rolledOutRevisions struct {
	ready, latest, previous string
}

func unitStateOf(cs v1beta1.ComponentStatusSpec) unitState {
	return unitState{
		canary:    cs.Canary.DeepCopy(),
		phase:     cs.RolloutPhase,
		traffic:   copyTraffic(cs.Traffic),
		revisions: rolledOutRevisions{ready: cs.LatestReadyRevision, latest: cs.LatestRolledoutRevision, previous: cs.PreviousRolledoutRevision},
	}
}

func copyTraffic(in []v1beta1.ComponentTrafficTarget) []v1beta1.ComponentTrafficTarget {
	if in == nil {
		return nil
	}
	out := make([]v1beta1.ComponentTrafficTarget, 0, len(in))
	for i := range in {
		out = append(out, *in[i].DeepCopy())
	}
	return out
}

func (u unitState) equal(o unitState) bool {
	return u.phase == o.phase && u.revisions == o.revisions &&
		u.tracksWait == o.tracksWait && u.waitWarnings == o.waitWarnings &&
		equality.Semantic.DeepEqual(u.canary, o.canary) &&
		equality.Semantic.DeepEqual(u.traffic, o.traffic)
}

// Base is the executor-owned state a reconcile pass read before it decided
// anything. The status flush re-bases the pass's in-memory status onto the
// live object, so a pass that read a stale copy would otherwise write its
// decisions over a newer record; comparing the live record with the base is
// what tells the two apart. A nil Base guards nothing.
type Base struct {
	// owned is every Component a canary group governs. The executor writes
	// each one's traffic and rolled-out revision fields, and the primary's
	// record and phase, so a secondary is guarded like the primary although
	// it carries no record of its own.
	owned         map[v1beta1.ComponentType]struct{}
	units         map[v1beta1.ComponentType]unitState
	alias         *v1beta1.CanaryStatus
	stale         bool
	runID         string
	waitingStatus *v1beta1.InferenceServiceStatus
	writtenStatus *v1beta1.InferenceServiceStatus
	readVersion   string
}

// NewBase snapshots the executor-owned state of an InferenceService as read.
func NewBase(isvc *v1beta1.InferenceService) *Base {
	b := &Base{owned: rollout.CanaryOwnedComponents(isvc)}
	if isvc == nil {
		b.snapshot(nil)
		return b
	}
	b.waitingStatus = irprojector.WaitingStatusAtRead(&isvc.Status)
	b.readVersion = isvc.ResourceVersion
	b.snapshot(&isvc.Status)
	return b
}

// WaitingStatusForWrite returns the status a newer service should hold after this pass.
// A cache read can confirm that the pass already saved its edits.
func (b *Base) WaitingStatusForWrite(cached, desired *v1beta1.InferenceService) func(*v1beta1.InferenceService) *v1beta1.InferenceServiceStatus {
	cacheWait := irprojector.OnlyReadyExplanationChanged(&cached.Status, &desired.Status)
	var change *irprojector.WaitingStatusChange
	var version string
	if b != nil && b.waitingStatus != nil {
		change = irprojector.WaitingChangeFromRead(b.waitingStatus, &desired.Status).RemainingAfter(b.writtenStatus)
		version = b.readVersion
	}
	if change == nil && !cacheWait {
		return nil
	}
	if version != cached.ResourceVersion {
		change = change.RemainingAfter(&cached.Status)
	}
	var previous *v1beta1.InferenceServiceStatus
	return func(live *v1beta1.InferenceService) *v1beta1.InferenceServiceStatus {
		if cacheWait && cached.ResourceVersion != live.ResourceVersion {
			return &live.Status
		}
		if version == live.ResourceVersion {
			if b != nil {
				previous = b.waitingStatus
			}
			return nil
		}
		change = change.RemainingAfterConflict(previous, &live.Status)
		merged := change.WithEdits(&live.Status)
		if merged != nil && merged != &live.Status {
			// The next read can show which conditions changed while this write was pending.
			previous = live.Status.DeepCopy()
		}
		return merged
	}
}

func (b *Base) snapshot(s *v1beta1.InferenceServiceStatus) {
	b.units = map[v1beta1.ComponentType]unitState{}
	b.alias = nil
	b.runID = ""
	if s == nil {
		return
	}
	if s.Rollout != nil && s.Rollout.ActiveRun != nil {
		b.runID = s.Rollout.ActiveRun.RunID
	}
	b.alias = s.Canary.DeepCopy()
	for c, cs := range s.Components {
		unit := unitStateOf(cs)
		unit.waitWarnings, unit.tracksWait = s.Annotations[firstWaitKey(c)]
		b.units[c] = unit
	}
}

// ownedUnits lists the Components whose projection the executor owns: every
// member of a canary group, and any Component that carries a canary record on
// either side.
func (b *Base) ownedUnits(o *Base) map[v1beta1.ComponentType]struct{} {
	units := map[v1beta1.ComponentType]struct{}{}
	for c := range b.owned {
		units[c] = struct{}{}
	}
	for _, side := range []*Base{b, o} {
		for c, u := range side.units {
			if u.canary != nil {
				units[c] = struct{}{}
			}
		}
	}
	return units
}

func (b *Base) equal(o *Base) bool {
	if !equality.Semantic.DeepEqual(b.alias, o.alias) {
		return false
	}
	for c := range b.ownedUnits(o) {
		if !b.units[c].equal(o.units[c]) {
			return false
		}
	}
	return true
}

// Current reports whether the live executor state still matches the base.
// A pass whose copy no longer matches it decided from a stale copy of the
// record: its decisions are not written, and nothing it decided reaches a
// replica. A nil Base guards nothing and reads as current.
func (b *Base) Current(live *v1beta1.InferenceServiceStatus) bool {
	if b == nil || live == nil {
		return true
	}
	current := &Base{}
	current.snapshot(live)
	return !b.missedRemoval(live.Rollout) && b.equal(current)
}

// PreserveFresh keeps the live executor state in dst when it no longer
// matches the base: the pass decided from a stale copy of the record, and a
// decision made from a stale record is not written; the next pass makes it
// again from the current one. It reports whether it kept the live state.
func (b *Base) PreserveFresh(dst, live *v1beta1.InferenceServiceStatus) bool {
	if b == nil || dst == nil || live == nil {
		return false
	}
	if b.Current(live) {
		return false
	}
	current := &Base{}
	current.snapshot(live)
	if dst.Components == nil {
		dst.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}
	}
	for c := range b.ownedUnits(current) {
		entry := dst.Components[c]
		u := current.units[c]
		entry.Canary = u.canary.DeepCopy()
		entry.RolloutPhase = u.phase
		entry.Traffic = copyTraffic(u.traffic)
		entry.LatestReadyRevision = u.revisions.ready
		entry.LatestRolledoutRevision = u.revisions.latest
		entry.PreviousRolledoutRevision = u.revisions.previous
		dst.Components[c] = entry
		key := firstWaitKey(c)
		if u.tracksWait {
			setFirstWaitWarnings(dst, key, u.waitWarnings)
		} else {
			delete(dst.Annotations, key)
		}
	}
	dst.Canary = current.alias.DeepCopy()
	b.stale = true
	return true
}

// CarryBinding saves the step and its revisions with the run, including a step stored only on the service.
// Once the pass sees newer progress, each attempt keeps the step and revisions it reads from the API.
func (b *Base) CarryBinding(dst, src *v1beta1.InferenceServiceStatus) {
	if b == nil || b.stale || dst == nil || src == nil {
		return
	}
	current := &Base{}
	current.snapshot(src)
	if !equality.Semantic.DeepEqual(b.alias, src.Canary) {
		dst.Canary = src.Canary.DeepCopy()
	}
	if dst.Components == nil {
		dst.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}
	}
	for c := range b.ownedUnits(current) {
		entry, ok := src.Components[c]
		if !ok {
			continue
		}
		carried, present := dst.Components[c]
		if !present && current.units[c].equal(unitState{}) {
			continue
		}
		carried.Canary = entry.Canary.DeepCopy()
		carried.RolloutPhase = entry.RolloutPhase
		carried.LatestReadyRevision = entry.LatestReadyRevision
		carried.LatestRolledoutRevision = entry.LatestRolledoutRevision
		carried.PreviousRolledoutRevision = entry.PreviousRolledoutRevision
		dst.Components[c] = carried
	}
}

// Advance records the state a successful write persisted, the base of every
// later decision in the same pass.
func (b *Base) Advance(written *v1beta1.InferenceServiceStatus) {
	if b == nil {
		return
	}
	if b.waitingStatus != nil {
		b.writtenStatus = written.DeepCopy()
	}
	b.snapshot(written)
}

// RetryWithFreshStatus stops the pass when its service or rollout has changed.
func (b *Base) RetryWithFreshStatus() {
	if b != nil {
		b.stale = true
	}
}

// Stale reports whether a flush in this pass kept the live state over the
// pass's decisions; the pass requeues to decide again from that state.
func (b *Base) Stale() bool {
	return b != nil && b.stale
}

// RetryAfterServiceChange asks for a fresh pass when the service or its requested size may have changed.
func (b *Base) RetryAfterServiceChange(read, live *v1beta1.InferenceService) bool {
	if read.UID == live.UID && read.Generation == live.Generation {
		return false
	}
	if b != nil {
		b.stale = true
	}
	return true
}

// StaleForCompletion marks a pass for retry if a different run already owns the service.
// The next run can open before its progress changes any canary field.
func (b *Base) StaleForCompletion(runID string, live *v1beta1.RolloutStatus) bool {
	if b != nil && (b.runID == runID || len(b.owned) > 0) &&
		live != nil && live.ActiveRun != nil && live.ActiveRun.RunID != runID {
		b.stale = true
	}
	return b.Stale()
}

// A run can disappear while its saved step and traffic still match what the pass read.
func (b *Base) missedRemoval(live *v1beta1.RolloutStatus) bool {
	if b == nil || len(b.owned) == 0 || b.runID == "" {
		return false
	}
	if live == nil {
		return true
	}
	if live.ActiveRun != nil && live.ActiveRun.RunID == b.runID {
		return false
	}
	return live.LastRun == nil || live.LastRun.RunID != b.runID
}

// RetryAfterRunRemoval leaves the live service with the writer that removed the run.
func (b *Base) RetryAfterRunRemoval(live *v1beta1.RolloutStatus) bool {
	if !b.missedRemoval(live) {
		return false
	}
	b.stale = true
	return true
}
