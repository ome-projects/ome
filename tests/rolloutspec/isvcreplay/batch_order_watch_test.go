package isvcreplay_test

import (
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A replica pass can reserve several gangs. Only reservations from an earlier pass permit pod creation.
type gangPassInput struct {
	before replay.TickView
	writes []gangReserveWrite
}

type gangReserveWrite struct {
	before  replay.TickView
	indices []int32
}

// batchOrderKey names one Instance of one side.
type batchOrderKey struct {
	side  v1beta1.ComponentType
	index int32
}

// batchOrderPair names a wait: the side that opens a batch and the side it
// waits on.
type batchOrderPair struct {
	opener, peer v1beta1.ComponentType
}

// batchOrderState says what the reading did with one tick.
type batchOrderState int

const (
	// batchOrderNothing: the reading is off on the tick.
	batchOrderNothing batchOrderState = iota
	// batchOrderRead: the reading counted the tick's pods and checked them.
	batchOrderRead
	// batchOrderAside: the reading would be on, and it stands aside because
	// the walk has staged a fault of its own.
	batchOrderAside
	// batchOrderUnstated: a group rolls both sides together, and the walk
	// does not state how a side rolls, so no batch can be sized.
	batchOrderUnstated
)

var batchOrderStateWords = map[batchOrderState]string{
	batchOrderNothing:  "not read",
	batchOrderRead:     "read",
	batchOrderAside:    "aside after the walk's own fault",
	batchOrderUnstated: "the walk does not state how a side rolls",
}

// batchOrderPlaced is where one start was placed on the tick that first
// showed it.
type batchOrderPlaced struct {
	// batch is the batch the start lies in, counted from zero. asks is what
	// that batch asks every side to serve, under the batch sizes of that
	// tick.
	batch int32
	asks  map[v1beta1.ComponentType]int32
	// later marks the later of two starts that one picture shows together.
	// The reading sets it aside, and it asks nothing while it stands.
	later bool
}

// batchOrderWatch follows one walk tick by tick. It keeps whether a roll of
// both sides is open and which Instances have served the new version. It
// keeps the batch every start was placed in, and how the walk moves its
// Instances.
type batchOrderWatch struct {
	moveRows moveBatchRows
	// kase is the walk's budgets and operator settings its scenario leaves out.
	kase batchOrderCase
	// protocol reports a walk that changes the pairing protocol.
	protocol bool
	// twin reports a twin replay, where both controllers run and each
	// replica publishes its own hold.
	twin bool
	// An unaccounted loss ends the reading. A matched deletion excuses its own repair.
	faultTicks map[int]bool
	quiet      bool
	loss       *stagedLoss
	// A twin records the UID the walk removed or the kubelet refused.
	taken map[instanceKey]*stagedLoss
	// Twin replays publish the operation that owns each pod.
	builtByRepair map[instanceKey]string

	// A surging gang can replace an old group at any free index. Each set
	// names the complete serving gangs on that side in the current sample.
	wholeSurgeGangs map[v1beta1.ComponentType]map[int32]bool
	// Each pass keeps the storage reads for its own reservation writes.
	gangPassInputs map[v1beta1.ComponentType][]gangPassInput

	// gate asks the production update gate about one more start of a side.
	// Nil leaves the gate out.
	gate batchOrderGate

	// open reports a roll of both sides in flight. rested is the revision
	// each side last stood on whole, and target the one it rolls to.
	open bool
	// A router can publish its new target a pass after both pairing sides.
	routerMayJoin, routerInRoll bool
	routerExpected              string
	rested                      map[v1beta1.ComponentType]string
	target                      map[v1beta1.ComponentType]string
	// retargeted lists the ticks on which a side's target moved while the
	// roll was open. rolledBack reports that one such move went back to the
	// revision the side rested on.
	retargeted []int
	rolledBack bool
	// pushing reports a push that some side has taken and not finished
	// rolling.
	pushing bool
	// atPush is each side's count when its roll began: an Instance a later
	// scale-up adds is never a start.
	atPush map[v1beta1.ComponentType]int32
	// served lists the Instances that have served the new version whole. An
	// Instance stays listed until it serves an old version whole again.
	served map[v1beta1.ComponentType]map[int32]bool
	// placed is where each start was placed on the tick that first showed
	// it. fresh marks a side whose count began on this tick.
	placed map[v1beta1.ComponentType]map[int32]batchOrderPlaced
	fresh  map[v1beta1.ComponentType]bool
	// A corrected push may find instances already down. Follow each to its first start on that version.
	recoveries map[v1beta1.ComponentType]*batchOrderRecoveries
	// stood is, per side and Instance, the revision the tick before showed
	// the Instance whole on. before is that tick's whole picture. It is kept
	// when the tick was read, as hasBefore reports.
	stood     map[v1beta1.ComponentType]map[int32]string
	before    replay.TickView
	hasBefore bool
	// group is the rollout group of this tick. budget is the group's budget
	// as the last tick with such a group showed it. editTicks are the ticks
	// that stage an edit of the groups' pacing. edited reports an edit of
	// the group's budget while a push was rolling.
	group     batchOrderGroup
	budget    string
	editTicks map[int]bool
	edited    bool
	// wasRead reports that the previous tick was read, and tracking that a
	// group rolled both sides together on it. tracked counts such ticks.
	wasRead, tracking bool
	tracked           int
	// flying lists the Instances a tick saw between two revisions, and
	// landed the ones a tick saw serving the new version. shownInFlight and
	// landedWhole count the Instances that reached the new version while a
	// group rolled both sides together.
	flying, landed             map[batchOrderKey]bool
	shownInFlight, landedWhole int
	// waived is, per wait, the most starts the opener had made while its
	// peer stood held. still is the last tick read. startedBefore is its
	// start count, for the tick after it.
	waived        map[batchOrderPair]int
	still         map[v1beta1.ComponentType]bool
	startedBefore map[v1beta1.ComponentType]int

	// What the watch saw over the walk: the ticks read, the ticks stood
	// aside, the ticks no batch could be sized, the waits excused, and the
	// findings. setAside keeps the later starts seen together on one tick.
	lastTick                 int
	read                     []int
	aside, unstated, excused int
	findings                 []batchOrderFinding
	setAside                 []batchOrderFinding
	// askedOther and askedOwn count the questions to the gate: about a start
	// that waits on the other side, and about one that waits on its own
	// side's previous batch alone.
	askedOther, askedOwn int
	// mostBatches is the most batches a side's plan had on a tick the
	// reading read.
	mostBatches int
	// unrecorded reports a finding the walks file does not name.
	unrecorded bool
	// tracing keeps one line per tick in trace, for a person who replays a
	// walk by name. gateWords is what the gate answered on this tick.
	tracing   bool
	trace     []string
	gateWords string
}

// newBatchOrderWatch starts a watch over one walk, with the production
// update gate on. A twin supplies its fault and rows as it runs.
func newBatchOrderWatch(s *replay.Scenario) *batchOrderWatch {
	kase := batchOrderCase{}
	faultTicks, editTicks := map[int]bool{}, map[int]bool{}
	if s != nil {
		kase, faultTicks, editTicks = batchOrderCases()[s.Scenario], batchOrderFaultTicks(s), batchOrderEditTicks(s)
	}
	return &batchOrderWatch{
		kase:          kase,
		protocol:      s != nil && changesPairingProtocol(s),
		faultTicks:    faultTicks,
		loss:          walkLoss(s),
		editTicks:     editTicks,
		gate:          batchOrderAskTheGate,
		rested:        map[v1beta1.ComponentType]string{},
		target:        map[v1beta1.ComponentType]string{},
		atPush:        map[v1beta1.ComponentType]int32{},
		served:        map[v1beta1.ComponentType]map[int32]bool{},
		placed:        map[v1beta1.ComponentType]map[int32]batchOrderPlaced{},
		recoveries:    map[v1beta1.ComponentType]*batchOrderRecoveries{},
		fresh:         map[v1beta1.ComponentType]bool{},
		flying:        map[batchOrderKey]bool{},
		landed:        map[batchOrderKey]bool{},
		waived:        map[batchOrderPair]int{},
		still:         map[v1beta1.ComponentType]bool{},
		startedBefore: map[v1beta1.ComponentType]int{},
	}
}

// batchOrderFaultEvents are the events with which a walk stages a fault of
// its own. They are a pod lost or failed outside the roll's own moves, a
// ready timer that fires because started pods never served, and a replica
// projected again.
var batchOrderFaultEvents = map[string]bool{
	"member.failed": true, "member.surgeFailed": true, "member.dark": true,
	"pod.stableGone": true, "pod.canaryCrashed": true, "capacity.dropped": true,
	"timer.readyTimeout": true, "replica.reprojected": true,
}

// batchOrderFaultTicks lists the ticks on which a walk stages a fault of its
// own.
func batchOrderFaultTicks(s *replay.Scenario) map[int]bool {
	out := map[int]bool{}
	loss := walkLoss(s)
	for at, tick := range s.Timeline {
		for pos, ev := range tick.Events {
			if batchOrderFaultEvents[ev.ID] || (ev.ID == "member.capacityLost" && !rollOrderedTheDeparture(s.Timeline, at, pos) && !loss.covers(tick.Tick, pos)) {
				out[tick.Tick] = true
			}
		}
	}
	return out
}

// The event with which a walk edits its rollout groups, and the variant
// that edits their pacing: the budgets and the ratio tolerance.
const (
	batchOrderPlanEdit      = "spec.planEdit"
	batchOrderPacingVariant = "pacing"
)

// batchOrderEditTicks lists the ticks on which a walk stages an edit of its
// groups' pacing.
func batchOrderEditTicks(s *replay.Scenario) map[int]bool {
	out := map[int]bool{}
	for _, tick := range s.Timeline {
		for _, ev := range tick.Events {
			if ev.ID == batchOrderPlanEdit && ev.Variant == batchOrderPacingVariant {
				out[tick.Tick] = true
			}
		}
	}
	return out
}

// A create on the loss tick identifies a paired move. Across ticks, the
// same Instance must have an open rebuild when its old pod leaves.
func rollOrderedTheDeparture(ticks []replay.Tick, at, pos int) bool {
	lost := ticks[at].Events[pos]
	if lost.Variant != "oldRevision" && lost.Args.Image == "" {
		return false
	}
	if sameTickReplacement(ticks[at].Events, pos, lost) {
		return true
	}
	if lost.Args.Index == nil || (!lost.Args.Gone && lost.Args.GracePeriodSeconds == nil) {
		return false
	}
	return orderedRebuildSpansLoss(ticks, at, pos, lost)
}

// A surge may already stand beside the old pod that leaves. Losing the
// newly created pod is a fault even when both events share a tick.
func sameTickReplacement(events []replay.TimelineEvent, pos int, lost replay.TimelineEvent) bool {
	old := lost.Variant == "oldRevision" && lost.Args.Image == ""
	for i, ev := range events {
		if !departureInstance(lost, ev) {
			continue
		}
		if i > pos && ev.ID == replay.RecreateStarted {
			return false
		}
		if ev.ID == "member.surgePodCreated" && (i > pos || old) {
			return true
		}
	}
	return false
}

func departureInstance(lost, ev replay.TimelineEvent) bool {
	return ev.Args.Component == lost.Args.Component &&
		(ev.Args.Index == nil || lost.Args.Index != nil && *ev.Args.Index == *lost.Args.Index)
}

// The last step before the loss must open the rebuild. The first step
// after it must create the missing pod on that attempt.
func orderedRebuildSpansLoss(ticks []replay.Tick, at, pos int, lost replay.TimelineEvent) bool {
	open := false
	for i, tick := range ticks {
		for j, ev := range tick.Events {
			step := recreateStepFor(lost, ev)
			if step == "" {
				continue
			}
			if i > at || i == at && j > pos {
				return open && step == "member.surgePodCreated" && ev.Args.Replacement == nil
			}
			open = step == replay.RecreateStarted
		}
	}
	return false
}

// A replacement belongs to the row and target of its rebuild. A new
// template or a reset of the row ends the sequence that identifies it.
func recreateStepFor(lost, ev replay.TimelineEvent) string {
	if ev.ID == "verb.rollback" || ev.ID == "runtime.synced" || ev.ID == replay.PairingProtocolEdit || ev.Args.Protocol != "" {
		return ev.ID
	}
	if ev.ID == "replica.targetBumped" && ev.Args.Component == "" {
		return ev.ID
	}
	if _, ok := ev.Args.Annotations[lost.Args.Component]; ok {
		return ev.ID
	}
	if _, ok := ev.Args.ReadinessProbes[lost.Args.Component]; ok {
		return ev.ID
	}
	if ev.Args.Component != lost.Args.Component {
		return ""
	}
	switch ev.ID {
	case "spec.revision", "member.targetChanged", "replica.targetBumped", "member.rollback",
		replay.RevisionWithAnnotations, "replica.reprojected", "ir.missing", "ir.converged":
		return ev.ID
	case "spec.replicas", replay.ReplicaScale:
		if ev.Args.To != nil && *lost.Args.Index >= *ev.Args.To {
			return ev.ID
		}
	}
	if departureInstance(lost, ev) {
		switch ev.ID {
		case replay.RecreateStarted, "member.surgePodCreated", "member.oldPodsGone",
			"member.failed", "member.recovered", replay.StablePodBack:
			return ev.ID
		}
	}
	return ""
}

// observe reads one tick and returns what the reading found on it.
func (w *batchOrderWatch) observe(view replay.TickView) []batchOrderFinding {
	w.lastTick, w.gateWords = view.Tick, ""
	if w.faultTicks[view.Tick] || !w.loss.observe(view) {
		w.quiet = true
	}
	sides, ok := batchOrderSidesOf(view)
	if !ok {
		clear(w.recoveries)
		w.stood, w.hasBefore, w.before = nil, false, replay.TickView{}
		return nil
	}
	group := batchOrderGroupOf(view, w.kase.rules)
	w.followTheRoll(view, sides, group)
	w.group = group
	w.followTheBudget(view)
	state := w.stateOf(view, sides)
	counted := batchOrderCounted(sides)
	if state != batchOrderNothing {
		w.followTheMoves(counted, !w.tracking)
		w.tracked++
	}
	w.tracking = state != batchOrderNothing
	var found []batchOrderFinding
	if state == batchOrderRead {
		for _, side := range counted {
			side.recoveryStarts = w.recoveries[side.component].read(view.Replicas[side.component], side)
		}
		found = w.readTheTick(view, sides)
	}
	w.wasRead = state == batchOrderRead
	if !w.wasRead {
		w.forgetTheBatches()
	}
	w.keepThePicture(view, sides)
	if w.tracing {
		w.trace = append(w.trace, batchOrderTickWords(view.Tick, state, counted)+w.gateWords)
	}
	for i := range found {
		found[i].tick = view.Tick
	}
	w.findings = append(w.findings, found...)
	return found
}

// keepThePicture keeps what the next tick needs of this one. That is the
// revision every Instance stands on whole, of every member the tick shows.
// A tick that was read also supplies the status from before the next start.
func (w *batchOrderWatch) keepThePicture(view replay.TickView, sides []*batchOrderSide) {
	w.stood = map[v1beta1.ComponentType]map[int32]string{}
	for _, side := range sides {
		w.stood[side.component] = batchOrderStanding(view.Pods[side.component])
	}
	w.hasBefore, w.before = w.wasRead, replay.TickView{}
	if w.hasBefore {
		w.before = batchOrderCopyView(view)
	}
}

// sidePushed reports a side whose replica rolls to a revision the side did
// not stand on.
func (w *batchOrderWatch) sidePushed(side *batchOrderSide) bool {
	rested := w.rested[side.component]
	return side.target != "" && rested != "" && rested != side.target
}

// A group keeps checking the router selected at the push, including while only its last batch is rolling.
func (w *batchOrderWatch) followTheRoll(view replay.TickView, sides []*batchOrderSide, group batchOrderGroup) {
	w.readExpectedRouter(view, group, sides)
	arrived, pushed := 0, 0
	routerArrived := false
	for _, side := range sides {
		whole := w.observeTarget(view, side)
		if side.component == v1beta1.RouterComponent {
			routerArrived = whole || side.desired == 0
			continue
		}
		if whole {
			arrived++
		}
		if w.sidePushed(side) {
			pushed++
		}
	}
	opens := !w.open && pushed == len(pairingSides)
	w.followRouter(view, group, sides, opens)
	switch {
	case w.open && arrived == len(pairingSides) && (!w.routerInRoll || routerArrived):
		w.open, w.routerMayJoin, w.routerInRoll = false, false, false
		w.routerExpected = ""
		for _, side := range sides {
			w.rested[side.component] = side.target
		}
	case opens:
		w.open = true
		for _, side := range sides {
			w.beginAfresh(side)
		}
	}
	w.pushing = w.open || pushed > 0
	if w.open {
		w.followTheServing(sides)
	}
}

// The run can name the router's target before the replica publishes it. Count its pods against the recorded target.
func (w *batchOrderWatch) readExpectedRouter(view replay.TickView, group batchOrderGroup, sides []*batchOrderSide) {
	if !group.tied {
		w.routerExpected = ""
		return
	}
	if len(sides) <= len(pairingSides) {
		return
	}
	router := sides[2]
	if view.Run.Opened && (w.routerMayJoin || (!w.open && group.router)) {
		w.routerExpected = ""
		for _, target := range view.Run.Targets {
			if target.Component == router.component && target.Revision != target.StableRevision {
				w.routerExpected = target.Revision
			}
		}
	}
	if w.routerExpected == "" {
		return
	}
	if router.target == w.routerExpected || (router.target != "" && router.target != w.rested[router.component]) {
		w.routerExpected = ""
		return
	}
	router.target = w.routerExpected
	router.instances = batchOrderPods(view.Pods[router.component], router.target)
}

// The group selects its router at the push. The run record can confirm the push before the replica publishes its target.
func (w *batchOrderWatch) followRouter(view replay.TickView, group batchOrderGroup, sides []*batchOrderSide, opens bool) {
	if !group.tied {
		w.routerMayJoin, w.routerInRoll = false, false
		return
	}
	if opens || (w.open && !w.group.tied) {
		w.routerMayJoin = group.router
	}
	if w.routerMayJoin && view.Run.Opened {
		w.routerMayJoin = slices.ContainsFunc(view.Run.Targets, func(target v1beta1.RolloutRunTarget) bool {
			return target.Component == v1beta1.RouterComponent && target.Revision != target.StableRevision
		})
	}
	if w.routerMayJoin && len(sides) > len(pairingSides) && sides[2].desired > 0 && w.sidePushed(sides[2]) {
		w.routerMayJoin, w.routerInRoll = false, true
	}
}

// A change of target starts a fresh count for this member. Its pods show when every Instance has arrived.
func (w *batchOrderWatch) observeTarget(view replay.TickView, side *batchOrderSide) bool {
	c := side.component
	revision, stands := batchOrderStoodOn(view.Pods[c])
	if whole, surges := w.wholeSurgeGangs[c]; surges {
		stands = stands && len(whole) == int(side.desired) && len(side.instances) == len(whole)
	} else {
		stands = stands && everyInstanceHasAPod(side.desired, side.instances)
	}
	switch {
	case stands && !w.open:
		w.rested[c] = revision
	case w.rested[c] == "":
		if current := batchOrderHash(view.Replicas[c].Status.CurrentRevision); current != side.target {
			w.rested[c] = current
		}
	}
	if w.open && w.target[c] != side.target {
		w.retargeted = append(w.retargeted, view.Tick)
		w.rolledBack = w.rolledBack || side.target == w.rested[c]
		w.beginAfresh(side)
		w.recoveries[c] = batchOrderDownAtPush(w.before, c, view.Replicas[c])
	}
	return stands && revision == side.target
}

// beginAfresh starts one side's count from nothing: at the push, and when
// the side's target moves mid-roll. The Instances that already serve the
// new target have landed without a start of this roll.
func (w *batchOrderWatch) beginAfresh(side *batchOrderSide) {
	c := side.component
	delete(w.recoveries, c)
	w.target[c], w.atPush[c] = side.target, side.desired
	w.served[c], w.placed[c] = map[int32]bool{}, map[int32]batchOrderPlaced{}
	w.startedBefore[c], w.fresh[c] = 0, true
	for key := range w.builtByRepair {
		if key.side == c {
			delete(w.builtByRepair, key)
		}
	}
	for key := range w.flying {
		if key.side == c {
			delete(w.flying, key)
		}
	}
	for key := range w.landed {
		if key.side == c {
			delete(w.landed, key)
		}
	}
	for pair := range w.waived {
		if pair.opener == c || pair.peer == c {
			delete(w.waived, pair)
		}
	}
	whole, surges := w.wholeSurgeGangs[c]
	for index, inst := range side.instances {
		if inst.servesNew() && (!surges || whole[index]) {
			w.landed[batchOrderKey{side: c, index: index}] = true
		}
	}
}

// followTheServing keeps, per side, the Instances that have served the new
// version whole, and counts the ones within the count the service asks for.
func (w *batchOrderWatch) followTheServing(sides []*batchOrderSide) {
	for _, side := range sides {
		served := w.served[side.component]
		if whole, surges := w.wholeSurgeGangs[side.component]; surges {
			clear(served)
			for index := range whole {
				if side.instances[index].servesNew() {
					served[index] = true
				}
			}
			side.serving = int32(len(served))
			continue
		}
		w.readLossOnSide(side, served)
		for index, inst := range side.instances {
			switch {
			case inst.servesNew():
				served[index] = true
			case inst.servesOld():
				delete(served, index)
			}
		}
		for index := range served {
			if index < side.desired {
				side.serving++
			}
		}
	}
}

// followTheBudget keeps the rollout group of the tick and its budget. The
// walk edits the group's budget in the middle of its roll in two ways. A
// tick stages an edit of the pacing while a push is rolling, even one that
// names the value the engine's default already gave. Or the budget differs
// from the last one seen while a push is rolling.
func (w *batchOrderWatch) followTheBudget(view replay.TickView) {
	if !w.group.tied {
		return
	}
	budget := batchOrderBudget(w.group.pacing)
	changed := w.budget != "" && w.budget != budget
	if w.pushing && (changed || w.editTicks[view.Tick]) {
		w.edited = true
	}
	w.budget = budget
}

// stateOf says whether the reading is on for the tick, and sizes each
// counted member's batches when it is.
func (w *batchOrderWatch) stateOf(view replay.TickView, sides []*batchOrderSide) batchOrderState {
	if !w.open {
		return batchOrderNothing
	}
	if !w.group.tied || batchOrderPartitioned(view) || sides[0].desired <= 0 || sides[1].desired <= 0 {
		return batchOrderNothing
	}
	group := w.group
	group.router = w.routerInRoll
	if !w.kase.size(view, sides[:2], group) {
		w.unstated++
		return batchOrderUnstated
	}
	if w.routerInRoll && (len(sides) <= len(pairingSides) || !w.sizeRouter(view, sides)) {
		// The router's batch is unknown. The two pairing sides still owe each other their previous batch.
		w.unstated++
	}
	if sides[0].kind == batchOrderNoStep || sides[1].kind == batchOrderNoStep {
		return batchOrderNothing
	}
	if w.quiet {
		w.aside++
		return batchOrderAside
	}
	return batchOrderRead
}

// A router that took the push uses its own budget when its strategy matches either pairing side.
// A different strategy leaves the router outside the batches, where a batch hold is an error.
func (w *batchOrderWatch) sizeRouter(view replay.TickView, sides []*batchOrderSide) bool {
	router := sides[2]
	if router.desired <= 0 {
		return true
	}
	declared, stated := w.kase.side(view.Replicas[router.component], router.component)
	if !stated {
		return false
	}
	kind, step := batchOrderStep(declared, w.group.pacing, router.desired)
	if kind == batchOrderNoStep || (kind != sides[0].kind && kind != sides[1].kind) {
		router.outside = true
		return true
	}
	if router.updates == nil || batchOrderRolePartitioned(view, router.component) {
		return false
	}
	router.kind, router.step = kind, step
	router.marks = batchOrderOwnMarks(router.desired, step)
	router.counts = true
	return true
}

// forgetTheBatches drops the batch every start was placed in. The next tick
// the reading is on takes the starts already made as the first batch, as
// when a group is added over sides already rolling.
func (w *batchOrderWatch) forgetTheBatches() {
	clear(w.recoveries)
	for c := range w.placed {
		w.placed[c] = map[int32]batchOrderPlaced{}
		w.startedBefore[c] = 0
	}
	w.still = map[v1beta1.ComponentType]bool{}
}

// readTheTick counts the counted members' starts and places each new start
// in its batch. It sets aside the later of two starts on one picture, and
// returns the waits the tick breaks.
func (w *batchOrderWatch) readTheTick(view replay.TickView, sides []*batchOrderSide) []batchOrderFinding {
	late := !w.wasRead
	counted := batchOrderCounted(sides)
	w.read = append(w.read, view.Tick)
	var starts []batchOrderFinding
	held := w.twinHoldsAtStart(view, counted)
	for _, side := range counted {
		c := side.component
		if w.builtByRepair != nil {
			w.readAttempts(view.Replicas[c], side)
		}
		w.readTwinUpdates(view.Replicas[c], side)
		w.readMoveBatch(view, side)
		numbered := w.countTheStarts(side, counted, late || w.fresh[c])
		starts = append(starts, w.checkGangStarts(view, side, numbered)...)
		starts = append(starts, w.checkGangPasses(view, c)...)
		w.setAsideTheLater(view, side, numbered)
		w.excuseTwinStarts(side, numbered, held)
		w.sumTheAsks(side)
		w.fresh[c] = false
		w.mostBatches = max(w.mostBatches, len(side.marks))
	}
	w.followTheHeldPeer(counted)
	found, broken := w.brokenWaits(counted)
	for _, short := range batchOrderLaterShortfalls(counted) {
		if broken[batchOrderPair{opener: short.opener.component, peer: short.peer.component}] {
			continue
		}
		picture := short.early(counted)
		picture.tick = view.Tick
		w.setAside = append(w.setAside, picture)
	}
	if w.gate != nil && !w.protocol {
		found = append(found, w.askTheGate(view, counted)...)
	}
	found = append(found, starts...)
	return append(found, w.holdNoOutsideRouter(view, sides)...)
}

// A pod created during a pass cannot use a worker's readiness report from the end of that pass.
func (w *batchOrderWatch) checkGangStarts(view replay.TickView, side *batchOrderSide, starts []int32) []batchOrderFinding {
	c := side.component
	if _, gang := w.wholeSurgeGangs[c]; !gang || w.gate == nil || !w.hasBefore || len(starts) == 0 || len(w.gangPassInputs[c]) > 0 {
		return nil
	}
	before, now := w.before.Replicas[c], view.Replicas[c]
	if before == nil || now == nil || before.Status.UpdateRevision != now.Status.UpdateRevision {
		return nil
	}
	accepted, err := gangReservedIndices(before)
	if err != nil {
		return []batchOrderFinding{gangStartProblem(c, err.Error())}
	}
	var found []batchOrderFinding
	var taken int32
	for _, index := range starts {
		if accepted[index] {
			continue
		}
		admitted, _, reason, asked := w.gate(w.before, w.kase, c, taken)
		if asked && !admitted {
			detail := fmt.Sprintf("%s Instance %d started while its gate was closed: %s", c, index, reason)
			found = append(found, batchOrderFinding{side: c, class: batchOrderEarlyBatch + "-gang", detail: detail, picture: detail})
		}
		taken++
	}
	return found
}

// A pass can settle one batch before it reserves the next gang.
func (w *batchOrderWatch) checkGangPasses(view replay.TickView, c v1beta1.ComponentType) []batchOrderFinding {
	if _, gang := w.wholeSurgeGangs[c]; !gang || !w.hasBefore || w.gate == nil {
		return nil
	}
	inputs := w.gangPassInputs[c]
	if len(inputs) == 0 {
		inputs = []gangPassInput{{before: w.before}}
	}
	var found []batchOrderFinding
	for i, pass := range inputs {
		after := view
		if i+1 < len(inputs) {
			after = inputs[i+1].before
		}
		found = append(found, w.checkGangPass(pass, after, c)...)
	}
	return found
}

func (w *batchOrderWatch) checkGangPass(pass gangPassInput, after replay.TickView, c v1beta1.ComponentType) []batchOrderFinding {
	var found []batchOrderFinding
	checked := map[int32]bool{}
	for _, write := range pass.writes {
		found = append(found, w.checkGangReserves(write, c, true)...)
		for _, idx := range write.indices {
			checked[idx] = true
		}
	}
	prev, now := pass.before.Replicas[c], after.Replicas[c]
	if prev == nil || now == nil || prev.Status.UpdateRevision == "" || prev.Status.UpdateRevision != now.Status.UpdateRevision || prev.Status.CurrentRevision == prev.Status.UpdateRevision {
		return found
	}
	prior, err := gangReservedIndices(prev)
	if err != nil {
		return append(found, gangStartProblem(c, err.Error()))
	}
	current, err := gangReservedIndices(now)
	if err != nil {
		return append(found, gangStartProblem(c, err.Error()))
	}
	// Scripted views can show a new reservation without observing its API write.
	var added []int32
	for idx := range current {
		if !prior[idx] && !checked[idx] {
			added = append(added, idx)
		}
	}
	slices.Sort(added)
	found = append(found, w.checkGangReserves(gangReserveWrite{before: pass.before, indices: added}, c, false)...)
	previousPods := gangTargetIndices(pass.before, c)
	for index := range gangTargetIndices(after, c) {
		if !previousPods[index] && !prior[index] {
			detail := fmt.Sprintf("%s Instance %d has new pods before an earlier pass reserved its index", c, index)
			found = append(found, gangStartProblem(c, detail))
		}
	}
	return found
}

func (w *batchOrderWatch) checkGangReserves(write gangReserveWrite, c v1beta1.ComponentType, observed bool) []batchOrderFinding {
	var found []batchOrderFinding
	for taken, index := range write.indices {
		open, _, why, asked := w.gate(write.before, w.kase, c, int32(taken))
		if !asked && observed {
			detail := fmt.Sprintf("%s reserved Instance %d without enough information to check its gate", c, index)
			found = append(found, gangStartProblem(c, detail))
		} else if asked && !open {
			detail := fmt.Sprintf("%s reserved Instance %d while its gate was closed: %s", c, index, why)
			found = append(found, gangStartProblem(c, detail))
		}
	}
	return found
}

func gangReservedIndices(ir *v1beta1.InferenceReplica) (map[int32]bool, error) {
	rows, err := lossRows(ir)
	if err != nil {
		return nil, err
	}
	return gangIndicesForRevision(rows, ir.Status.UpdateRevision), nil
}

func gangIndicesForRevision(rows []v1beta1.OMENativeInstanceStatus, revision string) map[int32]bool {
	indices := map[int32]bool{}
	for _, row := range rows {
		op := row.Operation
		if op != nil && op.Type == v1beta1.InstanceOperationUpdate && op.TargetRevision == revision && op.SurgeIndex != nil {
			indices[*op.SurgeIndex] = true
		}
	}
	return indices
}

func gangTargetIndices(view replay.TickView, c v1beta1.ComponentType) map[int32]bool {
	target := query.RevisionHashFromControllerRevisionName(view.Replicas[c].Status.UpdateRevision)
	indices := map[int32]bool{}
	for _, p := range view.Pods[c] {
		index, ok := query.InstanceIdxFromLabels(p)
		if ok && p.Labels[query.LabelRevisionHash] == target {
			indices[index] = true
		}
	}
	return indices
}

func gangStartProblem(c v1beta1.ComponentType, detail string) batchOrderFinding {
	return batchOrderFinding{side: c, class: batchOrderEarlyBatch + "-gang", detail: detail, picture: detail}
}

// brokenWaits returns the waits the tick breaks as findings. It also
// returns every pair of sides with a broken wait, excused or not.
func (w *batchOrderWatch) brokenWaits(sides []*batchOrderSide) ([]batchOrderFinding, map[batchOrderPair]bool) {
	var found []batchOrderFinding
	broken := map[batchOrderPair]bool{}
	for _, short := range batchOrderShortfalls(sides) {
		pair := batchOrderPair{opener: short.opener.component, peer: short.peer.component}
		broken[pair] = true
		if short.opener != short.peer && w.waived[pair] >= len(short.opener.started) {
			w.excused++
			continue
		}
		found = append(found, short.early(sides))
	}
	return found, broken
}

// A gang surge builds its replacement at a free index, which can lie above
// the replica count. A plain gang push keeps each new group at that index.
func (w *batchOrderWatch) instanceIndices(side *batchOrderSide) iter.Seq[int32] {
	if _, surges := w.wholeSurgeGangs[side.component]; surges {
		return slices.Values(slices.Sorted(maps.Keys(side.instances)))
	}
	return func(yield func(int32) bool) {
		for i := int32(0); i < min(side.desired, w.atPush[side.component]); i++ {
			if !yield(i) {
				return
			}
		}
	}
}

// countTheStarts lists the Instances of one side the roll has started and
// places every start it has not seen. A start is placed by its number among
// the starts that stand, under the batch sizes of this tick. It keeps its
// batch and what that batch asks, so a later change of a count or a budget
// sizes the later starts only. A start the tick stops showing leaves the
// count.
//
// late reports a tick on which the count begins: the first tick read, or
// the tick a side's target moved. Such a tick may show starts made before
// it. Those are the Instances that the tick before did not show whole on a
// version the side leaves. They go first and ask nothing. Every other start
// is numbered after them. countTheStarts returns the starts it numbered.
func (w *batchOrderWatch) countTheStarts(side *batchOrderSide, sides []*batchOrderSide, late bool) []int32 {
	c := side.component
	for index := range w.instanceIndices(side) {
		inst := side.instances[index]
		if _, other := side.otherOperation[index]; other || w.excusesOld(c, index) {
			continue
		}
		begun := !inst.servesOld()
		if side.kind == batchOrderSurges {
			begun = inst.newPods > 0 || w.served[c][index] || w.hasUpdate(c, index)
		}
		started := begun || (side.updatesFor == side.target && side.updates[index])
		if accepted, recovering := side.recoveryStarts[index]; recovering {
			started = accepted
		}
		if started {
			side.started = append(side.started, index)
		}
	}
	placed := w.placed[c]
	for index := range placed {
		if !slices.Contains(side.started, index) {
			delete(placed, index)
		}
	}
	var numbered []int32
	for _, index := range side.started {
		if _, seen := placed[index]; seen {
			continue
		}
		if side.recoveryStarts[index] || (late && !w.restedBefore(side, index)) {
			placed[index] = batchOrderPlaced{asks: batchOrderAsks(sides, 0)}
			continue
		}
		numbered = append(numbered, index)
	}
	places := w.repairPlaces(side)
	for _, index := range numbered {
		batch := batchOrderBatchOfStart(side.marks, int32(len(placed))+1+places) - 1
		placed[index] = batchOrderPlaced{batch: batch, asks: batchOrderAsks(sides, batch)}
	}
	return numbered
}

func (w *batchOrderWatch) lossesOn(c v1beta1.ComponentType) iter.Seq[*stagedLoss] {
	return func(yield func(*stagedLoss) bool) {
		if w.loss != nil && w.loss.active(c, w.loss.key.index) && !yield(w.loss) {
			return
		}
		for key, loss := range w.taken {
			if key.side == c && !yield(loss) {
				return
			}
		}
	}
}

func (w *batchOrderWatch) readLossOnSide(side *batchOrderSide, served map[int32]bool) {
	for loss := range w.lossesOn(side.component) {
		i := loss.key.index
		if loss.gone.tick >= 0 && w.lastTick >= loss.gone.tick && side.instances[i].servesOld() {
			loss.returned = true
		}
		if loss.promoted && !loss.returned {
			served[i] = true
		}
	}
}

func (w *batchOrderWatch) lossAt(c v1beta1.ComponentType, i int32) *stagedLoss {
	if w.loss.active(c, i) {
		return w.loss
	}
	return w.taken[instanceKey{c, i}]
}

func (w *batchOrderWatch) excusesOld(c v1beta1.ComponentType, i int32) bool {
	loss := w.lossAt(c, i)
	return loss != nil && loss.hash != loss.target && !loss.returned
}

func (w *batchOrderWatch) hasUpdate(c v1beta1.ComponentType, i int32) bool {
	loss := w.lossAt(c, i)
	return loss != nil && loss.updating && !loss.returned
}

// A repair fills a batch place when its update is on the row or the Instance has served the target.
func (w *batchOrderWatch) repairPlaces(side *batchOrderSide) int32 {
	var places int32
	limit := min(side.desired, w.atPush[side.component])
	for index, promoted := range side.otherOperation {
		if promoted && index < limit {
			places++
		}
	}
	for loss := range w.lossesOn(side.component) {
		i := loss.key.index
		if i < limit && !side.otherOperation[i] && w.excusesOld(side.component, i) &&
			(loss.updating || w.served[side.component][i]) {
			places++
		}
	}
	return places
}

// restedBefore reports an Instance that the tick before showed whole and
// serving on another version than the one its side rolls to now.
func (w *batchOrderWatch) restedBefore(side *batchOrderSide, index int32) bool {
	revision, whole := w.stood[side.component][index]
	return whole && revision != side.target
}

// setAsideTheLater marks the later of two starts that one picture shows
// together. The engine writes each start on the Instance's status row
// before it asks the gate about the next one. A walk recorded with both
// asks on one set of rows shows two starts where the engine makes one.
//
// A start is set aside on two conditions. The same tick first shows a
// start of the same side in an earlier batch. And the production gate holds
// one more start on the picture of the tick before, once those earlier
// starts stand on their rows. The earliest start of a tick is never set
// aside, so a side that starts too early is still found.
func (w *batchOrderWatch) setAsideTheLater(view replay.TickView, side *batchOrderSide, numbered []int32) {
	placed := w.placed[side.component]
	for _, index := range numbered {
		var earlier []int32
		for _, other := range numbered {
			if placed[other].batch < placed[index].batch {
				earlier = append(earlier, other)
			}
		}
		if len(earlier) == 0 || !w.heldOnceWritten(view, side.component, earlier) || w.updateAfterRepair(view, side, index) {
			continue
		}
		start := placed[index]
		start.later = true
		placed[index] = start
	}
}

// heldOnceWritten asks the production gate about one more start of a side
// on the picture of the tick before. The starts named are written on their
// rows as this tick shows them. It reports that the gate holds that start.
func (w *batchOrderWatch) heldOnceWritten(view replay.TickView, c v1beta1.ComponentType, started []int32) bool {
	if w.gate == nil || !w.hasBefore {
		return false
	}
	before, now := w.before.Replicas[c], view.Replicas[c]
	if before == nil || now == nil || now.Status.UpdateRevision == "" || before.Status.UpdateRevision != now.Status.UpdateRevision {
		return false
	}
	written, shown := batchOrderWithStartsWritten(before, now, started)
	if !shown {
		return false
	}
	picture := w.before
	picture.Replicas = maps.Clone(w.before.Replicas)
	picture.Replicas[c] = written
	admitted, _, _, asked := w.gate(picture, w.kase, c, int32(len(started)))
	return asked && !admitted
}

// sumTheAsks sums what one side's placed starts ask. The starts that count
// go into batch and asks, and the starts set aside into laterBatch and
// laterAsks.
func (w *batchOrderWatch) sumTheAsks(side *batchOrderSide) {
	side.asks, side.laterAsks = map[v1beta1.ComponentType]int32{}, map[v1beta1.ComponentType]int32{}
	for _, start := range w.placed[side.component] {
		batch, asks := &side.batch, side.asks
		if start.later {
			batch, asks = &side.laterBatch, side.laterAsks
		}
		*batch = max(*batch, start.batch)
		for peer, ask := range start.asks {
			asks[peer] = max(asks[peer], ask)
		}
	}
}

// followTheMoves keeps whether every Instance that moves shows between two
// revisions on some tick. It needs no step, so it reads every tick on which
// a group rolls both sides together. An Instance is shown in flight when a
// tick saw it neither whole on the old version nor serving the new one. It
// lands whole when one tick shows it on the old version and the next shows
// it serving the new one. late reports the first such tick after a gap: the
// Instances that landed in the gap are not counted either way.
func (w *batchOrderWatch) followTheMoves(sides []*batchOrderSide, late bool) {
	for _, side := range sides {
		c := side.component
		for index := range w.instanceIndices(side) {
			key := batchOrderKey{side: c, index: index}
			switch served := w.served[c][index]; {
			case !served && !side.instances[index].servesOld():
				w.flying[key] = true
			case !served, w.landed[key]:
			case late:
				w.landed[key] = true
			case w.flying[key]:
				w.landed[key] = true
				w.shownInFlight++
			default:
				w.landed[key] = true
				w.landedWhole++
			}
		}
	}
}

// movesWord says how the walk moves its Instances while a group rolls both
// sides together.
func (w *batchOrderWatch) movesWord() string {
	switch {
	case w.landedWhole > 0:
		return "some Instance lands whole between two ticks"
	case w.shownInFlight > 0:
		return "every Instance that lands shows in flight first"
	}
	return "no Instance lands"
}

// heldStill reports a side with no start in flight but the ones whose old
// pod still serves beside its serving replacement. During a change of
// pairing protocol the pairing gate keeps such a side still until the other
// side has moved.
func (w *batchOrderWatch) heldStill(side *batchOrderSide) bool {
	// A member rebuilding an unavailable instance can make progress before it fills a batch place.
	for index, accepted := range side.recoveryStarts {
		if !accepted && index < min(side.desired, w.atPush[side.component]) {
			return false
		}
	}
	for _, index := range side.started {
		if !w.served[side.component][index] && !side.instances[index].bothServe() {
			return false
		}
	}
	return true
}

// A replica can publish a surge before the new pod appears. Each start belongs to its first visible tick.
func (w *batchOrderWatch) readTwinUpdates(ir *v1beta1.InferenceReplica, side *batchOrderSide) {
	if !w.twin || side.updates == nil || ir == nil {
		return
	}
	for _, row := range twinLogicalRows(ir) {
		op := row.Operation
		if op == nil || op.Type != v1beta1.InstanceOperationUpdate {
			continue
		}
		_, started := batchRowAttempt(row, ir.Status.UpdateRevision, side.target, ir.Status.RetryBlocks)
		if !started {
			continue
		}
		if side.kind == batchOrderSurges && op.Step == workload.UpdateStepSurge && op.SurgeIndex == nil {
			side.updates[row.Index] = true
		}
		w.forgetRetriedTwinStart(side.component, row)
	}
}

// A retry needs the partners present when that update started.
func (w *batchOrderWatch) forgetRetriedTwinStart(c v1beta1.ComponentType, row v1beta1.OMENativeInstanceStatus) {
	start, seen := w.placed[c][row.Index]
	if _, needsPartner := start.asks[pairingPeerOf(c)]; !seen || needsPartner || batchAttemptEnded(row) {
		return
	}
	for _, prior := range twinLogicalRows(w.before.Replicas[c]) {
		if prior.Index != row.Index || prior.Operation == nil {
			continue
		}
		if batchAttemptEnded(prior) || !prior.Operation.StartedAt.Equal(&row.Operation.StartedAt) {
			delete(w.placed[c], row.Index)
		}
		return
	}
}

// A start can first appear on the same tick as the published hold or on the next tick.
func (w *batchOrderWatch) twinHoldsAtStart(view replay.TickView, sides []*batchOrderSide) map[v1beta1.ComponentType]bool {
	if !w.twin {
		return nil
	}
	atStart := map[v1beta1.ComponentType]bool{}
	for _, side := range sides {
		c := side.component
		if c == v1beta1.RouterComponent {
			continue
		}
		previous := w.hasBefore && w.before.Tick+1 == view.Tick && w.still[c]
		ir := view.Replicas[c]
		w.still[c] = ir != nil && batchPeerHeld(ir, side.kind)
		atStart[c] = previous || w.still[c]
	}
	return atStart
}

// Each start keeps the partners its batch required when that Instance first appeared.
func (w *batchOrderWatch) excuseTwinStarts(side *batchOrderSide, starts []int32, held map[v1beta1.ComponentType]bool) {
	c := side.component
	peer := pairingPeerOf(c)
	if c == v1beta1.RouterComponent || !held[peer] {
		return
	}
	for _, index := range starts {
		start := w.placed[c][index]
		if !start.later {
			delete(start.asks, peer)
		}
	}
}

// A hand-written protocol walk infers a pairing hold from the pods on each side.
func (w *batchOrderWatch) followTheHeldPeer(sides []*batchOrderSide) {
	if !w.protocol {
		return
	}
	still := map[v1beta1.ComponentType]bool{}
	for _, side := range sides {
		still[side.component] = w.heldStill(side)
	}
	for _, opener := range sides {
		if opener.component == v1beta1.RouterComponent {
			continue
		}
		peer := pairingPeerOf(opener.component)
		pair := batchOrderPair{opener: opener.component, peer: peer}
		started := len(opener.started)
		w.waived[pair] = min(w.waived[pair], started)
		if started > w.startedBefore[opener.component] && (still[peer] || w.still[peer]) {
			w.waived[pair] = started
		}
		w.startedBefore[opener.component] = started
	}
	w.still = still
}

// nextStartIsEarly reports a next start in a batch too early. A twin's
// next start does not wait on a pairing side held on this tick, because it
// would first show on the tick after the hold.
func (w *batchOrderWatch) nextStartIsEarly(opener *batchOrderSide, sides []*batchOrderSide) (batchOrderShortfall, bool) {
	c := opener.component
	if left := int(min(opener.desired, w.atPush[c])) - len(opener.started); left <= 0 {
		return batchOrderShortfall{}, false
	}
	placed := int32(len(w.placed[c])) + w.repairPlaces(opener)
	if placed >= min(opener.desired, w.atPush[c]) {
		return batchOrderShortfall{}, false
	}
	next := batchOrderBatchOfStart(opener.marks, placed+1) - 1
	for _, peer := range sides {
		if w.twin && c != v1beta1.RouterComponent && peer.component == pairingPeerOf(c) && w.still[peer.component] {
			continue
		}
		if need := batchOrderNeed(peer.marks, next); peer != opener && peer.serving < need {
			return batchOrderShortfall{opener: opener, peer: peer, batch: next, need: need}, true
		}
	}
	if need := batchOrderNeed(opener.marks, next); opener.finishedFor(opener) < need && !w.leftToItsBudget(opener, sides) {
		return batchOrderShortfall{opener: opener, peer: opener, batch: next, need: need}, true
	}
	return batchOrderShortfall{}, false
}

// leftToItsBudget reports a side the engine paces by its budget alone. The
// other side then serves the new version on every Instance it asks for, and
// the group keeps no ratio tolerance. The engine's batch step holds none of
// such a side's starts. So the reading asks the gate nothing about that
// side's own previous batch.
func (w *batchOrderWatch) leftToItsBudget(opener *batchOrderSide, sides []*batchOrderSide) bool {
	rules := w.kase.rules
	if opener.component == v1beta1.RouterComponent || w.group.pacing.RatioTolerancePercent != nil || (rules.PrefillDecode.KeepRatio && rules.RatioTolerancePercent != nil) {
		return false
	}
	for _, peer := range sides {
		if peer != opener && peer.serving < peer.desired {
			return false
		}
	}
	return true
}

// askTheGate holds the production update gate to the count. Where one more
// start of a side would lie in a batch too early, the gate must hold it. A
// gate that admits it after the walk's own rollback is the one finding the
// walks file may name.
func (w *batchOrderWatch) askTheGate(view replay.TickView, sides []*batchOrderSide) []batchOrderFinding {
	var found []batchOrderFinding
	for _, opener := range sides {
		short, early := w.nextStartIsEarly(opener, sides)
		if !early {
			continue
		}
		admitted, _, reason, asked := w.gate(view, w.kase, opener.component, 0)
		if !asked {
			continue
		}
		if short.peer == opener {
			w.askedOwn++
		} else {
			w.askedOther++
		}
		if w.tracing {
			w.gateWords += fmt.Sprintf("; the gate, asked about one more %s start that waits on the %s side, admits it: %v (%s)",
				batchOrderWord(opener.component), batchOrderWord(short.peer.component), admitted, reason)
		}
		if admitted {
			finding := short.admitted(sides, reason)
			finding.afterRollback = w.rolledBack
			found = append(found, finding)
		}
	}
	return found
}

// A router outside the batches may carry a budget or capacity hold. A batch hold on its status
// or in the answer to its next start breaks the group's promise.
func (w *batchOrderWatch) holdNoOutsideRouter(view replay.TickView, sides []*batchOrderSide) []batchOrderFinding {
	if len(sides) < 3 || !sides[2].outside {
		return nil
	}
	router := sides[2]
	if hold := view.Replicas[router.component].Status.RolloutHold; hold != nil && routerHeldForBatch(hold.Gate, hold.Reason) {
		return []batchOrderFinding{router.heldOutside(batchOrderCounted(sides), hold.Reason)}
	}
	if w.gate != nil {
		admitted, gate, reason, asked := w.gate(view, w.kase, router.component, 0)
		if asked && !admitted && routerHeldForBatch(gate, reason) {
			return []batchOrderFinding{router.heldOutside(batchOrderCounted(sides), reason)}
		}
	}
	return nil
}

func routerHeldForBatch(gate v1beta1.RolloutHoldGate, reason string) bool {
	return gate == v1beta1.RolloutHoldGateRatio && strings.Contains(strings.ToLower(reason), "batch")
}

// batchOrderTickWords says one tick in one line, for a person who replays a
// walk by name.
func batchOrderTickWords(tick int, state batchOrderState, sides []*batchOrderSide) string {
	line := fmt.Sprintf("tick %d:", tick)
	for _, side := range sides {
		line += fmt.Sprintf(" %s %d started and %d serving of %d,", batchOrderWord(side.component), len(side.started), side.serving, side.desired)
		if state == batchOrderRead {
			line += fmt.Sprintf(" newest start in batch %d (%s),", side.batch+1, batchOrderSizes(side.marks))
		}
	}
	return line + " " + batchOrderStateWords[state]
}
