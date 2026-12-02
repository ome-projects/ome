package coordination

import (
	"fmt"
	"slices"
	"strings"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils"
)

// The batch step paces a rollout group that lists both the engine and the
// decoder: each member's starts are counted in batches of its step, and no
// member opens batch b+1 until every member's batch b serves.
//
// A drain-first member (RecreatePod, or in-place on a multi-pod gang) steps
// on drains by its maxUnavailable budget; a SurgeThenDrain member steps on
// surges by its maxSurge budget, both as the budget gates resolve them.
//
// With 12 prefill beside 8 decode, both surging under the default budget,
// batch 0 creates 3 prefill and 2 decode, and the prefill's fourth surge
// waits until the 2 new decode serve. A hand-over is never a start.
//
// A pairing member that patches single pods in place leaves the other gates
// in charge. A router joins when it steps the way a pairing member does.
// Governed members are not consulted against the serving band.
//
// One wait is waived: a wait on a pairing peer the pairing gate holds still
// (EvaluateUpdateGate), since that peer moves only once this member has: a
// peer whose open attempts are all hand-overs that gate holds, or one with
// no attempt open whose every start that gate holds and this member's
// start releases. A failed peer that lost its serving pod can retry without
// this start. A peer that kept its serving pod may still need a new partner.
//
// Two operator settings layer on this (GroupDefaults.PrefillDecode). Under
// keepRatio a pairing member that patches single pods in place steps on
// its maxUnavailable like a drain-first one, and the engine's and decoder's
// batches are planned together so the share of each side started toward
// the new version stays within the group's tolerance of the other side's
// (pairedBatchPlan). When firstSide names a side, the other side's starts
// of a batch wait until the named side's new Instances of that batch serve.
// While the named side's retry record for its target is Held it opens no
// attempt, so that wait would never end: it reads under the Held gate
// instead, naming the held side and its record, and the roll is held as a
// whole until a corrected revision or a release of the record on that side.
// While the record is Held only the named side's served Instances settle
// its batches for the other side: an ended attempt no retry will re-open
// settles nothing, so the other side's start of the same batch reads Held
// too instead of opening beside a held side.
//
// When both sides start together, either may retry its failed instance.
// A fresh start on the other side waits for recovery.
//
// A member's batches cover the Instances the roll may move: its count less
// the Instances its partition holds on their revision, read with the same
// rule the roll holds them by. A member whose movable Instances have all
// served is done, whatever its partition keeps back, and no peer waits on
// it; a partition lowered later starts the held Instances as a new batch.
//
// A member whose Instances still on their old revision have no partner of
// that revision left is not paced at all: its pairing peer, which this run
// moved to a new revision, runs the target on every Instance (its last old
// Instance rolled, or lost its pod and was rebuilt onto the target), so the
// batch step holds none of the member's starts and its own budget paces
// them. A configured ratio tolerance keeps the pacing, since the ratio rule
// governs then; only the setting's absence releases the member. A peer the
// run did not move keeps its one revision for both of the member's versions
// and is never a lost partner.
//
// A peer's roll target is read off its own status, which a push reaches
// one status write after the spec. A peer whose status was not written
// for the spec it holds, or whose spec was projected from another service
// generation than the acting member's, may still record the previous
// target, with the Instances of the previous push promoted on it. Such a
// peer is read as not yet observed toward the push: nothing started, its
// count and step from its spec, so a wait on it is a wait on its first
// batch until its status records the push (peerStatusPredatesPush).

// batchMember is one member of the group as the batch step reads its
// replica: its desired count, the Instances its partition holds, its step,
// its planned batch marks when the ratio rule planned them, and its
// movable Instances by what the roll has done to them.
type batchMember struct {
	component     v1beta1.ComponentType
	desired       int32
	held          int32 // Instances the partition keeps on their revision; the roll never moves them
	step          int32
	marks         []int32 // the count started after each planned batch; nil means batches of step
	target        string  // the revision the member moves its Instances to
	promoted      int32   // Instances running the target revision
	offTarget     int32   // Instances not running it: still to move, moving, ended, held, or awaiting retirement
	open          int32   // Instances with an update attempt toward the target in flight
	openElsewhere int32   // Instances whose row names the target while their accepted update finishes on another version
	ended         int32   // Instances whose attempt toward the target ended without serving, with a retry record standing
	retry         bool    // the candidate already started this update and its attempt failed
	otherVersion  bool    // A movable instance runs or is moving to another version.
	failedStart   bool    // a failed start on this member still needs to reach its target
	waitForRetry  bool    // a failed update can recover independently or needs an operator release
	comingUp      int32   // Instances that can still reach the target while new attempts are held
	// Instances on a target the active run does not move cannot open a batch during a pause.
	outsideRun bool
	// priorStarts counts starts a previous rollout made toward this target.
	priorStarts int32
	// heldReason is the member's retry record for the target while it is
	// Held, in the record's own words: no fresh start opens on the member
	// while the record stands. Empty otherwise.
	heldReason string
	// waits names the member's Instances whose attempt waits on the
	// cluster rather than on the roll, in index order: an open attempt
	// with a waiting token and an ended attempt the member starts again
	// at once, each with its reason. A hold that waits on the member
	// carries them.
	waits []string
}

// movable is the number of Instances the roll may move: the desired count
// less the Instances the partition holds.
func (m batchMember) movable() int32 {
	if m.held >= m.desired {
		return 0
	}
	return m.desired - m.held
}

// started is the number of starts the member has opened, counted from zero:
// every Instance on the target, moving to it, or whose move ended with a
// retry record standing. The starts of the current pass are among them,
// since each is written on its row, where the gate reads, before the next
// start is consulted. An ended attempt the member starts again at once
// is not among them: its next start is that attempt.
func (m batchMember) started() int32 { return m.promoted + m.open + m.openElsewhere + m.ended }

// settled includes attempts that reached the target or ended under its retry schedule.
func (m batchMember) settled() int32 { return m.promoted + m.ended }

// settledForTheOtherSide is what the other pairing side may stop waiting
// on when this member is the named first side: settled, unless the
// member's retry record is Held, when no retry re-opens an ended attempt
// and only the Instances serving the target count.
func (m batchMember) settledForTheOtherSide() int32 {
	if m.heldReason != "" {
		return m.promoted
	}
	return m.settled()
}

// mark is the cumulative count batch b should have started: the planned
// mark when the ratio rule planned the batches, else b steps, either way
// capped at the movable count.
func (m batchMember) mark(b int32) int32 {
	if b <= 0 {
		return 0
	}
	movable := m.movable()
	if m.marks != nil {
		if int(b) > len(m.marks) {
			return movable
		}
		return min32(m.marks[b-1], movable)
	}
	if t := b * m.step; t < movable {
		return t
	}
	return movable
}

// A member with neither planned marks nor a positive step cannot open a batch.
func (m batchMember) hasBatches() bool { return m.marks != nil || m.step > 0 }

// nextBatch returns the first batch with room for another start, counting from one.
// A member without batches stays at one so its zero marks need no search.
func (m batchMember) nextBatch() int32 {
	if !m.hasBatches() {
		return 1
	}
	started, movable := m.started(), m.movable()
	for b := int32(1); ; b++ {
		mark := m.mark(b)
		if mark > started {
			return b
		}
		if mark >= movable {
			return b + 1
		}
	}
}

// pauseCounts leaves out Instances that reached the target before this rollout began.
func (m batchMember) pauseCounts() batchMember {
	m.promoted = max(0, m.started()-m.priorStarts)
	m.open, m.openElsewhere, m.ended = 0, 0, 0
	return m
}

// startedBatch returns the batch containing the member's latest start.
// Zero means the member has no start in any batch. A member the run does
// not move has none.
func (m batchMember) startedBatch() int32 {
	started, movable := m.started(), m.movable()
	if started <= 0 || !m.hasBatches() || m.outsideRun {
		return 0
	}
	for b := int32(1); ; b++ {
		if mark := m.mark(b); mark >= started || mark >= movable {
			return b
		}
	}
}

// batchStep is one group's reading for one start: the members in group
// order, the acting member's position among them, and the pairing side
// that moves first inside each batch, empty when both start together.
// governs is false when the ratio and budget gates decide on their own.
type batchStep struct {
	governs   bool
	acting    int
	members   []batchMember
	firstSide v1beta1.ComponentType
	replicas  map[v1beta1.ComponentType]*v1beta1.InferenceReplica
	// released is true when the acting member's Instances still on their
	// old revision have no partner of that revision left and no ratio
	// tolerance is configured: the step then holds none of its starts.
	released bool
}

// stepKind is what a member counts its starts in: drains for a drain-first
// member, surges for a SurgeThenDrain member, nothing for one that patches
// single pods in place or has no replica.
type stepKind int

const (
	stepNone stepKind = iota
	stepDrain
	stepSurge
)

// stepKindOf reads a replica's step kind off its declared update strategy;
// an unset strategy is the SurgeThenDrain default.
func stepKindOf(ir *v1beta1.InferenceReplica) stepKind {
	switch {
	case ir == nil:
		return stepNone
	case drainsFirst(ir):
		return stepDrain
	case surgeStrategy(ir):
		return stepSurge
	}
	return stepNone
}

// BatchGroupMembers lists the members whose progress can open a batch for a sibling.
func (ctx GateContext) BatchGroupMembers() []v1beta1.ComponentType {
	if ctx.ShortCircuit || ctx.Scope == RecordedGroupPairing || ctx.Group.Policy == v1beta1.CoordinationPolicySequential || !groupPairsEngineAndDecoder(ctx.Group) {
		return nil
	}
	return ctx.Group.Components
}

// readBatchStep reads the group's replicas and decides whether the batch
// step governs this start: the group rolls its members together (not
// Sequential), lists both engine and decoder, both of them step, and the
// acting member is a batched member with a step to count in. A member of
// another kind is batched when it steps the way some pairing member does and
// is left out otherwise. Under keepRatio a pairing member that patches
// single pods in place steps on drains too, and the pairing members' marks
// are planned to the group's tolerance. A recorded group the spec no longer
// declares is read by the pairing gates alone and is not batched. A read
// error is returned for the caller to fail closed on.
func (ctx GateContext) readBatchStep() (batchStep, error) {
	if ctx.BatchGroupMembers() == nil {
		return batchStep{}, nil
	}
	rules := ctx.Defaults.PrefillDecode
	type read struct {
		comp v1beta1.ComponentType
		ir   *v1beta1.InferenceReplica
		kind stepKind
	}
	reads := make([]read, 0, len(ctx.Group.Components))
	pairingKinds := map[stepKind]bool{}
	for _, comp := range ctx.Group.Components {
		ir, _, err := irprojector.DecodedComponentIRFor(ctx.Ctx, ctx.Reads, ctx.ISVC, comp)
		if err != nil {
			return batchStep{}, fmt.Errorf("cannot read %s IR status, failing closed: %w", comp, err)
		}
		kind := stepKindOf(ir)
		if comp == v1beta1.EngineComponent || comp == v1beta1.DecoderComponent {
			if kind == stepNone && ir != nil && rules.KeepRatio {
				kind = stepDrain
			}
			if kind == stepNone {
				return batchStep{}, nil
			}
			pairingKinds[kind] = true
		}
		reads = append(reads, read{comp: comp, ir: ir, kind: kind})
	}
	step := batchStep{acting: -1, firstSide: rules.namedFirstSide(), replicas: make(map[v1beta1.ComponentType]*v1beta1.InferenceReplica, len(reads))}
	var acting *v1beta1.InferenceReplica
	for _, r := range reads {
		if r.comp == ctx.Component {
			acting = r.ir
		}
	}
	groupChangedTarget := ctx.groupChangedTarget()
	pair := map[v1beta1.ComponentType]int{}
	for _, r := range reads {
		step.replicas[r.comp] = r.ir
		if !pairingKinds[r.kind] {
			continue
		}
		target := rollTarget(r.ir)
		var candidate *int32
		if r.comp == ctx.Component {
			step.acting = len(step.members)
			candidate = ctx.candidateIndex
			if ctx.TargetRevision != nil {
				target = ctx.TargetRevision.Name
			}
		}
		if r.comp == v1beta1.EngineComponent || r.comp == v1beta1.DecoderComponent {
			pair[r.comp] = len(step.members)
		}
		member := readBatchMember(r.ir, r.comp, target, ctx.Group.Pacing, r.kind, candidate)
		if r.comp != ctx.Component && peerStatusPredatesPush(r.ir, acting) {
			member = member.notYetObserved()
		}
		recorded := ctx.recordedTarget(r.comp, query.RevisionHashFromControllerRevisionName(target))
		member.outsideRun = recorded == nil || recorded.Revision == recorded.StableRevision || groupChangedTarget
		if recorded != nil && recorded.StartsBeforeRun != nil {
			member.outsideRun = false
			member.priorStarts = *recorded.StartsBeforeRun
		}
		step.members = append(step.members, member)
	}
	if step.acting < 0 || !step.members[step.acting].hasBatches() {
		return batchStep{}, nil
	}
	if rules.KeepRatio {
		if tolerance := ctx.batchTolerance(); tolerance != nil {
			engine, decoder := &step.members[pair[v1beta1.EngineComponent]], &step.members[pair[v1beta1.DecoderComponent]]
			engine.marks, decoder.marks = pairedBatchPlan(engine.movable(), decoder.movable(), engine.step, decoder.step, *tolerance)
		}
	}
	step.released = ctx.partnerless(step, pair)
	step.governs = true
	return step, nil
}

// partnerless reports whether the acting member's Instances still on their
// old revision have no partner of that revision left: the member is a
// pairing side, no ratio tolerance is configured for the group, and its
// pairing peer, which this run moved to a new revision, runs the target on
// every Instance with none still to create. A peer with nothing on the
// target, one still growing to its count, or one whose status predates the
// push is never read this way.
func (ctx GateContext) partnerless(step batchStep, pair map[v1beta1.ComponentType]int) bool {
	me := step.members[step.acting].component
	if me != v1beta1.EngineComponent && me != v1beta1.DecoderComponent {
		return false
	}
	i, ok := pair[pairingPeer(me)]
	if !ok || ctx.ratioToleranceConfigured() {
		return false
	}
	peer := step.members[i]
	return peer.desired > 0 && peer.offTarget == 0 && peer.promoted >= peer.desired && ctx.runMoved(peer.component, peer.target)
}

// ratioToleranceConfigured reports whether the group has a ratio tolerance
// to keep: one on its maintainRatio, written or filled from the operator's
// default, or the operator's default under keepRatio, which plans the
// batches to it. A tolerance of 100, the band's opt-out, is configured;
// only the setting's absence is not.
func (ctx GateContext) ratioToleranceConfigured() bool {
	return ctx.Group.Pacing.RatioTolerancePercent != nil ||
		(ctx.Defaults.PrefillDecode.KeepRatio && ctx.Defaults.RatioTolerancePercent != nil)
}

// runMoved reports whether the active run moves comp to a new revision: the
// target it records for comp is the revision comp rolls to and differs from
// the stable revision comp had when the run opened. A run that records a
// member at the revision it already runs did not move it.
func (ctx GateContext) runMoved(comp v1beta1.ComponentType, target string) bool {
	recorded := ctx.recordedTarget(comp, query.RevisionHashFromControllerRevisionName(target))
	return recorded != nil && recorded.Revision != recorded.StableRevision
}

func (ctx GateContext) recordedTarget(comp v1beta1.ComponentType, hash string) *v1beta1.RolloutRunTarget {
	if ctx.ISVC == nil || ctx.ISVC.Status.Rollout == nil || ctx.ISVC.Status.Rollout.ActiveRun == nil {
		return nil
	}
	targets := ctx.ISVC.Status.Rollout.ActiveRun.TargetRevisions
	for i := range targets {
		if t := &targets[i]; t.Component == comp && t.Revision != "" && t.Revision == hash {
			return t
		}
	}
	return nil
}

// A group that changed targets can finish its batch only if the run kept the earlier
// start counts. An older stored run can resume when the operator resumes the rollout.
func (ctx GateContext) groupChangedTarget() bool {
	return slices.ContainsFunc(ctx.replacedRunTargets(), func(prior v1beta1.RolloutRunTarget) bool {
		return slices.Contains(ctx.Group.Components, prior.Component) && ctx.recordedTarget(prior.Component, prior.Revision) == nil
	})
}

// The previous run supplies the old targets only if this rollout replaced it in the same pass.
func (ctx GateContext) replacedRunTargets() []v1beta1.RolloutRunTarget {
	if ctx.ISVC == nil || ctx.ISVC.Status.Rollout == nil {
		return nil
	}
	active, last := ctx.ISVC.Status.Rollout.ActiveRun, ctx.ISVC.Status.Rollout.LastRun
	if active == nil || last == nil || last.Outcome != v1beta1.RolloutRunSuperseded || !last.ClosedAt.Equal(&active.OpenedAt) {
		return nil
	}
	return last.TargetRevisions
}

// batchTolerance is the tolerance the ratio rule sizes batches to: the
// group's maintainRatio tolerance, else the operator's configured default.
// Nil leaves each side on its own step.
func (ctx GateContext) batchTolerance() *int32 {
	if t := ctx.Group.Pacing.RatioTolerancePercent; t != nil {
		return t
	}
	return ctx.Defaults.RatioTolerancePercent
}

// Each start checks the preceding batch. A failed instance may retry beside
// its partner while fresh starts wait for that partner to recover.
func (s batchStep) hold(waived v1beta1.ComponentType) (v1beta1.RolloutHoldGate, string) {
	if s.released {
		return "", ""
	}
	me := s.members[s.acting]
	b := me.nextBatch()
	peer := s.peerStartingTogether()
	for _, x := range s.members {
		if x.component == me.component || x.component == waived {
			continue
		}
		// A fresh partner waits for this retry to serve, even after a resize.
		if x.component == peer && me.retry && x.heldReason == "" {
			continue
		}
		settled := x.settled()
		if x.component == peer && !me.retry {
			settled = x.promoted
		}
		if mark := x.mark(b - 1); settled < mark {
			return s.wait(me, b, x, b-1, mark)
		}
	}
	if mark := me.mark(b - 1); me.settled() < mark {
		return s.wait(me, b, me, b-1, mark)
	}
	for _, x := range s.members {
		if x.component == waived {
			continue
		}
		if x.component == peer && !me.retry && x.failedStart {
			return s.wait(me, b, x, b, x.promoted+1)
		}
		if x.component == s.firstSide && me.component == pairingPeer(s.firstSide) {
			if mark := x.mark(b); x.settledForTheOtherSide() < mark {
				return s.wait(me, b, x, b, mark)
			}
		}
	}
	return "", ""
}

func (s batchStep) waitsForPeerRetry(peer v1beta1.ComponentType) bool {
	for _, m := range s.members {
		if m.component == peer {
			return m.waitForRetry
		}
	}
	return false
}

// A prefill and decoder can start together when the operator leaves their order open.
func (s batchStep) peerStartingTogether() v1beta1.ComponentType {
	acting := s.members[s.acting].component
	if s.firstSide == "" && (acting == v1beta1.EngineComponent || acting == v1beta1.DecoderComponent) {
		return pairingPeer(acting)
	}
	return ""
}

// wait names the acting member's wait on batch `on` of member x, whose
// settled count is short of mark: under the Ratio gate with the serving
// count, as "engine batch 2 waits for decoder batch 1 to serve (0 of 1
// serving)", with "to serve first" when the batch is the member's own,
// the first-side wait. A held peer cannot start another Instance. A retry
// that needs such a start names the peer and the way to resume, as does a
// wait on the named first side while it is held.
func (s batchStep) wait(me batchMember, b int32, x batchMember, on, mark int32) (v1beta1.RolloutHoldGate, string) {
	first := ""
	if on == b && s.firstSide != "" {
		first = " first"
	}
	text := fmt.Sprintf("%s batch %d waits for %s batch %d to serve%s (%d of %d serving%s%s%s)",
		me.component, b, x.component, on, first, x.promoted, mark, failedNote(x), movableNote(x), waitsNote(x))
	retryNeedsPeerStart := (me.retry || me.ended > 0) && x.settled()+x.open+x.comingUp < mark
	if !me.retry && x.component == s.peerStartingTogether() && x.failedStart {
		retryNeedsPeerStart = x.promoted+x.open+x.comingUp < mark
	}
	if x.heldReason != "" && x.component != me.component && (x.component == s.firstSide || retryNeedsPeerStart) {
		if x.component != s.firstSide {
			return v1beta1.RolloutHoldGateHeld, fmt.Sprintf("%s. The %s is held (%s). Deploy a corrected revision. To retry this revision, fix the cause and set %s=%s on the %s InferenceReplica.",
				text, x.component, x.heldReason, constants.ReleaseHeldRevisionAnnotationKey, x.target, x.component)
		}
		return v1beta1.RolloutHoldGateHeld, fmt.Sprintf("%s, and the %s is held: %s; a corrected revision, or a release of the held revision on the %s, resumes both sides",
			text, x.component, x.heldReason, x.component)
	}
	return v1beta1.RolloutHoldGateRatio, text
}

// openBatch is the highest batch any member has started into, zero while
// nothing has started.
func (s batchStep) openBatch() int32 {
	var open int32
	for _, m := range s.members {
		if b := m.pauseCounts().startedBatch(); b > open {
			open = b
		}
	}
	return open
}

// A paused member may start the rest of a batch that any member has begun.
func (s batchStep) finishesOpenBatch() bool {
	acting := s.members[s.acting].pauseCounts()
	return !acting.outsideRun && acting.nextBatch() <= s.openBatch()
}

// failedNote names a member's ended attempts in a hold reason.
func failedNote(m batchMember) string {
	if m.ended > 0 {
		return fmt.Sprintf(", %d failed", m.ended)
	}
	return ""
}

// waitsNote names, in a hold reason, the member's Instances whose attempt
// waits on the cluster: "; decoder Instance 0 Unschedulable, starts again".
func waitsNote(m batchMember) string {
	if len(m.waits) == 0 {
		return ""
	}
	return "; " + strings.Join(m.waits, ", ")
}

// movableNote names the Instances a member's partition lets the roll move
// in a hold reason, when it holds any.
func movableNote(m batchMember) string {
	if m.held > 0 {
		return fmt.Sprintf(", %d of %d movable", m.movable(), m.desired)
	}
	return ""
}

// StartsBeforeTargetChange counts the updates a replacement rollout inherits on a decoded replica.
// An operation already returning to the new target belongs to the replacement rollout.
func StartsBeforeTargetChange(ir *v1beta1.InferenceReplica, unchanged bool) int32 {
	target := rollTarget(ir)
	if unchanged {
		return readBatchMember(ir, ir.Spec.Component, target, v1beta1.CoordinationPacing{}, stepKindOf(ir), nil).started()
	}
	var prior int32
	for i := range ir.Status.InstanceStatuses {
		row := &ir.Status.InstanceStatuses[i]
		op := row.Operation
		returning := op != nil && op.Type == v1beta1.InstanceOperationUpdate && op.TargetRevision == target
		if classifyBatchRow(row, target) == batchRowPromoted && !returning {
			prior++
		}
	}
	return prior
}

// readBatchMember classifies a replica's Instances against its roll target.
// The step is the member's own budget of its kind capped by the group's, as
// the budget gates resolve it. An Instance the partition holds is counted
// as held and nowhere else. A member with no roll target has nothing to
// move and reads as settled. The member's Held retry record for the
// target, when one stands, travels with it. An ended attempt counts as
// ended only while a retry record for the target stands; otherwise the
// member starts it again at once and the Instance is still to start.
func readBatchMember(ir *v1beta1.InferenceReplica, comp v1beta1.ComponentType, target string, pacing v1beta1.CoordinationPacing, kind stepKind, candidate *int32) batchMember {
	m := batchMember{component: comp, target: target}
	if kind == stepSurge {
		m.desired, m.step = resolveSurgeStep(ir, pacing)
	} else {
		floor := resolvePairFloor(ir, pacing)
		m.desired, m.step = floor.desired, floor.maxUnavailable
	}
	if target == "" {
		m.promoted = m.desired
		return m
	}
	block, recorded := irprojector.RetryBlockFor(&ir.Status, target)
	if recorded && block.State == v1beta1.RetryBlockHeld {
		m.heldReason = irprojector.HeldUpdateReason(block)
	}
	rows := ir.Status.InstanceStatuses
	held := partitionHeldRows(ir, rows, target)
	width := podsPerInstance(ir)
	var openSource bool
	for i := range rows {
		row := &rows[i]
		openSource = openSource || (rowAttemptOpen(row) && !gangSurgeSlot(row))
		if held[row.Index] {
			m.held++
			m.offTarget++
			continue
		}
		class := classifyBatchRow(row, target)
		if class == batchRowPromoted {
			m.promoted++
			continue
		}
		m.offTarget++
		m.otherVersion = m.otherVersion || rowHasOtherVersion(row, target)
		m.countUnmovedRow(row, comp, target, class, block, recorded, width, candidate)
	}
	// An open surge can still need this start to release its old pod,
	// including a surge that the replica accepted on another revision.
	m.waitForRetry = m.waitForRetry && m.open == 0 && !openSource
	return m
}

// A new row can begin at the requested version. A row that runs or targets a different version still has work to finish.
func rowHasOtherVersion(row *v1beta1.OMENativeInstanceStatus, target string) bool {
	if row.RunningRevision != "" && row.RunningRevision != target {
		return true
	}
	if row.TargetRevision != "" && row.TargetRevision != target {
		return true
	}
	op := row.Operation
	return op != nil && op.TargetRevision != "" && op.TargetRevision != target
}

// countUnmovedRow counts one row that has not reached the target: an open
// attempt, an ended attempt the retry record still owns, or an untouched
// row already coming up on the target while new attempts are held.
func (m *batchMember) countUnmovedRow(row *v1beta1.OMENativeInstanceStatus, comp v1beta1.ComponentType, target string, class batchRowClass, block v1beta1.RetryBlock, recorded bool, width int32, candidate *int32) {
	op := row.Operation
	sameTarget := op == nil || op.TargetRevision == "" || op.TargetRevision == target
	switch class {
	case batchRowOpen:
		if !sameTarget {
			m.openElsewhere++
			break
		}
		m.open++
		if recorded && block.State == v1beta1.RetryBlockRetryInProgress {
			m.failedStart = true
		}
	case batchRowEnded:
		if sameTarget {
			m.failedStart = true
			m.waitForRetry = m.waitForRetry || row.ServingPodCount == 0 || m.heldReason != ""
			m.retry = m.retry || (candidate != nil && row.Index == *candidate)
		}
		if recorded {
			m.ended++
			return
		}
	case batchRowUntouched:
		if m.heldReason != "" && comingUpOnTarget(row, target, width) {
			m.comingUp++
		}
	}
	if note, ok := rowWaitNote(row, comp, class); ok {
		m.waits = append(m.waits, note)
	}
}

// A scale-up can finish while retries are held if all its pods exist.
// An accepted migration can still build missing pods on the revision it chose.
func comingUpOnTarget(row *v1beta1.OMENativeInstanceStatus, target string, width int32) bool {
	op := row.Operation
	if row.Phase != v1beta1.OMENativeInstanceCreating || op == nil {
		return false
	}
	if op.Type != v1beta1.InstanceOperationCreate && op.Type != v1beta1.InstanceOperationMigrate {
		return false
	}
	if row.PodCount < width {
		return op.Type == v1beta1.InstanceOperationMigrate && op.TargetRevision == target
	}
	return op.TargetRevision == target || (op.TargetRevision == "" && row.TargetRevision == target)
}

// A stopped update can keep its old pods running while it waits to retry.
func attemptStoppedWithItsPods(row *v1beta1.OMENativeInstanceStatus) bool {
	op := row.Operation
	return op != nil && op.Type == v1beta1.InstanceOperationUpdate && op.Step == workloadtypes.UpdateStepParked
}

// rowWaitNote names an Instance whose attempt waits on the cluster: an
// open attempt with a waiting token ("decoder Instance 0 Unschedulable"),
// or an ended attempt the member starts again at once, with the reason
// its last failure recorded ("decoder Instance 0 Unschedulable, starts
// again"). The token alone is named, never the cluster's message, which
// moves from pass to pass and would churn the hold.
func rowWaitNote(row *v1beta1.OMENativeInstanceStatus, comp v1beta1.ComponentType, class batchRowClass) (string, bool) {
	switch {
	case class == batchRowOpen && row.Operation != nil && row.Operation.Waiting == workloadtypes.WaitingReasonReadinessWindow:
		return fmt.Sprintf("wait for the replacement of %s Instance %d to stay Ready for the configured time", comp, row.Index), true
	case class == batchRowOpen && row.Operation != nil && row.Operation.Waiting != "":
		return fmt.Sprintf("%s Instance %d %s", comp, row.Index, row.Operation.Waiting), true
	case class == batchRowEnded:
		if row.LastFailure != nil && row.LastFailure.Reason != "" {
			return fmt.Sprintf("%s Instance %d %s, starts again", comp, row.Index, row.LastFailure.Reason), true
		}
		return fmt.Sprintf("%s Instance %d starts again", comp, row.Index), true
	}
	return "", false
}

// partitionHeldRows is the set of a replica's Instances its partition holds
// on their revision, read as the roll reads it: the effective partition off
// the replica's spec (irprojector.IRPartition) and the lowest-indexed
// Instances still off the target that no attempt is moving
// (query.PartitionHeldIndices), each row decoded as the engine holds it.
func partitionHeldRows(ir *v1beta1.InferenceReplica, rows []v1beta1.OMENativeInstanceStatus, target string) map[int32]bool {
	partition := irprojector.IRPartition(ir)
	if partition <= 0 {
		return nil
	}
	observed := make([]*workloadtypes.InstanceStatus, 0, len(rows))
	for i := range rows {
		s := v1beta1convert.InstanceStatusToWorkload(rows[i])
		observed = append(observed, &s)
	}
	return query.PartitionHeldIndices(&partition, observed, target)
}

// resolveSurgeStep is a surging member's step: its own rollingUpdate.maxSurge
// against its desired count, capped by the group's surge budget, the way the
// surge gate resolves it. Zero when the replica records no count.
func resolveSurgeStep(ir *v1beta1.InferenceReplica, pacing v1beta1.CoordinationPacing) (desired, step int32) {
	desired = effectiveDesiredReplicas(ir)
	if desired <= 0 {
		return 0, 0
	}
	step = MaxSurgeBudget(pacing, desired)
	if lc := ir.Spec.Lifecycle; lc != nil && lc.UpdateStrategy != nil && lc.UpdateStrategy.RollingUpdate != nil && lc.UpdateStrategy.RollingUpdate.MaxSurge != nil {
		if own := utils.ScaledCountFromIntOrString(lc.UpdateStrategy.RollingUpdate.MaxSurge, desired, true); own < step {
			step = own
		}
	}
	return desired, step
}

// effectiveDesiredReplicas is the count the replica's workload runs toward:
// spec.replicas, held at the placement replica limit while a placement surge
// pause defers growth, the cap desiredFromIR applies. An autoscaler can raise
// spec.replicas above the limit, and no Instance is created for the excess,
// so a batch counted against it could never settle. Zero when unresolved.
func effectiveDesiredReplicas(ir *v1beta1.InferenceReplica) int32 {
	if ir == nil || ir.Spec.Replicas == nil || *ir.Spec.Replicas <= 0 {
		return 0
	}
	desired := *ir.Spec.Replicas
	if policy := ir.Spec.PlacementExecution; policy != nil && policy.PauseSurge && ir.Spec.PlacementReplicaLimit != nil {
		desired = min(desired, *ir.Spec.PlacementReplicaLimit)
	}
	return max(desired, 0)
}

type batchRowClass int

const (
	batchRowUntouched batchRowClass = iota
	batchRowPromoted
	batchRowOpen
	batchRowEnded
)

// classifyBatchRow reads what the roll has done to one Instance. It is
// promoted when it runs the target with no attempt pinned elsewhere, the
// reading of the UpdatedReplicas counter. An attempt toward the target stays
// on the row from its first stamp to the promote: a Failed row or a parked
// attempt ended without serving, any other is open. The phase is read as
// the engine holds it (v1beta1convert.InstanceStatusToWorkload): the status
// publication writes Ready over a failed replacement while the old pod it
// was to replace still serves, and that attempt ended all the same. A
// Create or Migrate on the target is a new Instance, not a start of this
// roll, and the slot a gang surge builds its replacement in belongs to the
// source row's start.
func classifyBatchRow(row *v1beta1.OMENativeInstanceStatus, target string) batchRowClass {
	if target == "" {
		return batchRowUntouched
	}
	op := row.Operation
	update := op != nil && op.Type == v1beta1.InstanceOperationUpdate
	if update && (op.Step == workloadtypes.UpdateStepGangSurgeTarget || op.Step == workloadtypes.UpdateStepGangSurgeTargetCleanup) {
		return batchRowUntouched
	}
	pinnedElsewhere := update && op.TargetRevision != "" && op.TargetRevision != target
	if row.RunningRevision == target && !pinnedElsewhere {
		return batchRowPromoted
	}
	toward := row.TargetRevision == target || (update && op.TargetRevision == target)
	if !toward || (op != nil && !update) {
		return batchRowUntouched
	}
	phase := v1beta1convert.InstanceStatusToWorkload(*row).Phase
	if phase == workloadtypes.InstancePhaseFailed || attemptStoppedWithItsPods(row) {
		return batchRowEnded
	}
	return batchRowOpen
}

// drainsFirst reports whether a replica's update takes an Instance out of
// rotation before anything returns: RecreatePod, or an in-place strategy on
// a multi-pod Instance, which rebuilds the whole gang. An unset strategy is
// the SurgeThenDrain default; a shape with no stored runners reads as
// single-pod.
func drainsFirst(ir *v1beta1.InferenceReplica) bool {
	if ir.Spec.Lifecycle == nil || ir.Spec.Lifecycle.UpdateStrategy == nil {
		return false
	}
	switch ir.Spec.Lifecycle.UpdateStrategy.Type {
	case v1beta1.UpdateStrategyRecreatePod:
		return true
	case v1beta1.UpdateStrategyInPlaceIfPossible, v1beta1.UpdateStrategyInPlaceOnly:
		var pods int32
		for _, r := range ir.Spec.Runners {
			pods += r.Size
		}
		return pods > 1
	}
	return false
}

// rollTarget is the revision a replica moves its Instances to: the rollback
// revision while one is pinned, else its update revision.
func rollTarget(ir *v1beta1.InferenceReplica) string {
	if p := ir.Spec.Pacing; p != nil && p.RollbackToRevision != nil && *p.RollbackToRevision != "" {
		return *p.RollbackToRevision
	}
	return ir.Status.UpdateRevision
}

// peerStatusPredatesPush reports a peer replica whose recorded roll target
// may still be the previous push's: its status was not written for the
// pod templates its spec holds (StatusObservedTemplates), or its spec was
// projected from another service generation than the acting replica's
// (the parent-generation record the projector writes on both). A spec
// write that changes no template leaves the peer current. Two replicas
// with no record are compared on their status alone. A missing peer
// predates nothing.
func peerStatusPredatesPush(peer, acting *v1beta1.InferenceReplica) bool {
	if peer == nil {
		return false
	}
	if !StatusObservedTemplates(peer) {
		return true
	}
	if acting == nil {
		return false
	}
	peerGeneration, peerRecorded := peer.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey]
	actingGeneration, actingRecorded := acting.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey]
	return peerRecorded && actingRecorded && peerGeneration != actingGeneration
}

// notYetObserved is the member as the batch step reads it while its status
// predates the push: its count and step stand, nothing is started toward
// the target, every Instance reads off it, and no Instance reads held, so
// a peer waits on its first batch until the status records the push.
func (m batchMember) notYetObserved() batchMember {
	return batchMember{component: m.component, desired: m.desired, step: m.step, target: m.target, offTarget: m.desired}
}
