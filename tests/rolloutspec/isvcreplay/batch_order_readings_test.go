package isvcreplay_test

import (
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
)

// A service runs a prefill side and a decode side and rolls both to a new
// version in batches. Example: 12 prefill and 8 decode Instances roll 3 and
// 2 at a time. The fourth prefill Instance may start only once the first 3
// prefill and the first 2 decode Instances serve the new version. The
// reading fails when a side opens its next batch earlier than that. It is
// reading O, the batch order.
//
// The batch_order files count that picture from the pods on every tick of
// every walk that runs both sides, and the router where it rolls with them.
// The rule, in the units a tick shows:
//
//   - An Instance is one numbered slot of a side. It serves the new version
//     when every pod it has runs the revision its side rolls to, and every
//     one of them serves. A pod serves when it is Ready, carries the serving
//     gate and is not being deleted.
//   - An Instance has started when the roll has touched it. On a side that
//     rebuilds, the old pod goes first, so the Instance has started once it
//     stops serving the old version whole. On a side that surges, the new
//     pod comes first, so the Instance has started once a pod of the new
//     revision exists. A published drain or router update counts from the pass that accepts it.
//   - Each side's starts are numbered in the order the ticks show them and
//     cut into batches of the side's step. A start is placed once, under the
//     batch sizes of the tick that first shows it. It keeps its batch and
//     what that batch asks.
//   - When a side's start lies in batch k, every side, itself included,
//     must serve the new version on all the Instances that batches 1 to k-1
//     bring up.
//
// The reading is on while one rollout group rolls both sides together and
// one push has moved both. Each side must ask for Instances, hold no
// partition, and rebuild or surge. A group that rolls its members together
// is a rollingUpdate or blueGreen group. A chain of groups that rolls one
// side after the other leaves the reading off, and so does a canary group.
// A side that patches a pod in place leaves it off too.
//
// The step is the side's own budget capped by the group's budget:
// maxUnavailable for a side that rebuilds, maxSurge for a side that surges.
// Where the operator's ratio rule is on, the two sides' batches are planned
// together to the group's tolerance, and the planned sizes replace the
// steps (batchOrderPairedPlan).
//
// A router in the group that takes the push rolls in the batches when it
// steps the way some pairing side does: it rebuilds beside a side that
// rebuilds, or it surges beside a side that surges. Its starts are placed
// and asked like any side's, under its own step: the ratio rule plans the
// two pairing sides alone. A router the group does not list, one that keeps
// its revision, or one that steps another way than both pairing sides is
// left out. The reading fails when a Ratio hold with a batch reason stands
// on a pushed router whose update method differs from both sides.
//
// A walk stages every pod of the members it counts, so the count alone
// cannot tell what the controller would do next. The reading therefore also
// asks the production update gate, on walks that keep their pairing
// protocol. It
// asks on every tick on which one more start of a side would lie in a batch
// too early, and the gate must hold that start. The start may wait on the
// other side's previous batch or on its own side's.
//
// What the reading excuses, and what it does with each:
//
//   - A pod the walk deletes. Its old-version repair skips the start check.
//     An open or completed update still takes a batch place. Once the old
//     version serves again, its next start needs the usual batch check.
//   - An instance already down when a corrected push lands. Its first
//     update or completed rebuild on that version fills a place. The
//     recovery can start while its partner is still coming up.
//   - A wait on a side that the pairing gate holds still while the pairing
//     protocol changes. A replica of this lane does not publish that hold.
//     The reading excuses the wait from the pods alone, and a walk that
//     needs the excuse is not counted as held.
//   - One sample. A reader that polls a live service reads pods and status
//     a moment apart, so it asks for the picture on two samples in a row. A
//     tick has no such gap, so one tick is enough here.
//
// Three places where the reading has to choose how to count:
//
//   - A count or a budget that changes under starts already placed. The
//     reading keeps what the batch asked when the start was placed. It does
//     not size a batch that stood open with the new step.
//   - A rollback, or a third version, in the middle of a roll. The count
//     begins afresh on the new target. The reading takes an Instance as
//     moved already unless the tick before showed it whole on a version the
//     side leaves. It numbers the others after those, as the engine does.
//   - Two starts of one side that one tick shows together, the later in a
//     later batch. The engine writes each start on the Instance's status
//     row before it asks the gate about the next one. A walk recorded with
//     both asks on one set of rows shows a picture the engine cannot
//     make. The reading sets the later start aside when the gate holds it
//     once the earlier one stands on its row
//     (batchOrderWatch.setAsideTheLater).
const batchOrderReading = "O batch-order"

// batchOrderInstance is one Instance's pods on one tick. A pod is new when
// it runs the revision its side rolls to, and old otherwise.
type batchOrderInstance struct {
	newPods, newServing, oldPods, oldServing int
}

// servesNew reports an Instance whose pods all run the new revision and all
// serve. An Instance with a pod of each revision counts for neither.
func (i batchOrderInstance) servesNew() bool {
	return i.oldPods == 0 && i.newPods > 0 && i.newServing == i.newPods
}

// servesOld reports an Instance whose pods all run an old revision and all
// serve.
func (i batchOrderInstance) servesOld() bool {
	return i.newPods == 0 && i.oldPods > 0 && i.oldServing == i.oldPods
}

// bothServe reports an Instance whose old pod still serves beside its
// serving replacement.
func (i batchOrderInstance) bothServe() bool {
	return i.newServing > 0 && i.oldServing > 0
}

// batchOrderPods groups one side's pods by Instance. A pod being deleted is
// left out.
func batchOrderPods(pods []*corev1.Pod, target string) map[int32]batchOrderInstance {
	out := map[int32]batchOrderInstance{}
	for _, pod := range pods {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || pod.DeletionTimestamp != nil {
			continue
		}
		inst, serving := out[index], 0
		if servingPod(pod) {
			serving = 1
		}
		if pod.Labels[query.LabelRevisionHash] == target {
			inst.newPods++
			inst.newServing += serving
		} else {
			inst.oldPods++
			inst.oldServing += serving
		}
		out[index] = inst
	}
	return out
}

// batchOrderStoodOn returns the one revision every pod of a side runs while
// every pod serves. It returns false while the side is between two
// revisions or has a pod that does not serve.
func batchOrderStoodOn(pods []*corev1.Pod) (string, bool) {
	revision := ""
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			continue
		}
		hash := pod.Labels[query.LabelRevisionHash]
		if !servingPod(pod) || (revision != "" && hash != revision) {
			return "", false
		}
		revision = hash
	}
	return revision, revision != ""
}

// batchOrderStanding lists, per Instance of a side, the one revision all
// its pods run while all of them serve. An Instance between two revisions,
// or with a pod that does not serve, is left out.
func batchOrderStanding(pods []*corev1.Pod) map[int32]string {
	out, between := map[int32]string{}, map[int32]bool{}
	for _, pod := range pods {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || pod.DeletionTimestamp != nil {
			continue
		}
		hash := pod.Labels[query.LabelRevisionHash]
		if revision, seen := out[index]; !servingPod(pod) || (seen && revision != hash) {
			between[index] = true
		}
		out[index] = hash
	}
	for index := range between {
		delete(out, index)
	}
	return out
}

// batchOrderHash is a revision's name as a pod labels it, empty for no name.
func batchOrderHash(revision string) string {
	if revision == "" {
		return ""
	}
	return query.RevisionHashFromControllerRevisionName(revision)
}

// batchOrderKind is what a side counts its starts in.
type batchOrderKind int

const (
	// batchOrderNoStep: the side patches a pod in place, and the reading is
	// off.
	batchOrderNoStep batchOrderKind = iota
	// batchOrderRebuilds: the old pod goes down first.
	batchOrderRebuilds
	// batchOrderSurges: the new pod comes up first.
	batchOrderSurges
)

// batchOrderSide is one side on one tick as the reading counts it.
type batchOrderSide struct {
	component v1beta1.ComponentType
	// counts reports a member the reading counts on this tick. The pairing
	// sides always count. The router counts while it rolls in the group's
	// batches, and stands outside them otherwise (batchOrderWatch.sizeRouter).
	counts bool
	// outside reports a router the group lists and the push moves that
	// steps another way than both pairing sides. The batches neither count
	// nor wait on it, and a Ratio hold with a batch reason on it fails.
	outside bool
	// desired is the count the service asks for now, and target the revision
	// the side rolls to, as a pod labels it.
	desired int32
	target  string
	// instances lists the side's Instances with their pods.
	instances map[int32]batchOrderInstance
	// A recovery counts once its row shows work on the requested version.
	recoveryStarts map[int32]bool
	// The replica records a start before the old pod begins to drain.
	updates    map[int32]bool
	updatesFor string
	kind       batchOrderKind
	// step is how many Instances the side may start at once. marks is the
	// count the side has started after each batch: 3, 6, 9, 12 for 12
	// Instances at a step of 3.
	step  int32
	marks []int32
	// started lists the Instances the roll has started, in index order, and
	// serving counts the Instances that serve the new version.
	started []int32
	serving int32
	// An ended update fills this side's batch place while its revision has a retry record.
	ended int32
	// Each index owned by another operation records whether it has reached the target.
	otherOperation map[int32]bool
	// batch is the batch the side's newest start that counts lies in. It is
	// counted from zero, and -1 while nothing has started.
	batch int32
	// asks is what the side's starts that count ask every side to serve.
	// Each start asks for what the batches before its own bring up, under
	// the batch sizes of the tick that first showed it.
	asks map[v1beta1.ComponentType]int32
	// laterBatch and laterAsks are the same for the starts the reading set
	// aside as the later of two starts on one picture.
	laterBatch int32
	laterAsks  map[v1beta1.ComponentType]int32
}

func (side *batchOrderSide) finishedFor(opener *batchOrderSide) int32 {
	if side == opener {
		return side.serving + side.ended
	}
	return side.serving
}

// Each requested instance needs a pod, including one whose old pod left
// before the replacement could take its name.
func everyInstanceHasAPod[T any](desired int32, instances map[int32]T) bool {
	for index := int32(0); index < desired; index++ {
		if _, has := instances[index]; !has {
			return false
		}
	}
	return true
}

// The two pairing sides come first in each finding. The router follows when it takes part in the batches.
var batchOrderMembers = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent}

// batchOrderSideOf reads one member off one tick: the count it asks for,
// the revision it rolls to and its pods.
func batchOrderSideOf(view replay.TickView, ir *v1beta1.InferenceReplica, c v1beta1.ComponentType) *batchOrderSide {
	side := &batchOrderSide{component: c, target: batchOrderHash(ir.Status.UpdateRevision), batch: -1, laterBatch: -1}
	if ir.Spec.Replicas != nil {
		side.desired = *ir.Spec.Replicas
	}
	side.instances = batchOrderPods(view.Pods[c], side.target)
	if side.target != "" {
		side.updates = batchOrderPublishedUpdates(ir, c, side.target)
		side.updatesFor = side.target
	}
	return side
}

// A pod can still serve the old version when its replica accepts the update.
func batchOrderPublishedUpdates(ir *v1beta1.InferenceReplica, c v1beta1.ComponentType, target string) map[int32]bool {
	rows, err := lossRows(ir)
	if err != nil {
		return nil
	}
	updates := map[int32]bool{}
	for _, row := range rows {
		op := row.Operation
		if c != v1beta1.RouterComponent && (op == nil || op.Type != v1beta1.InstanceOperationUpdate || op.Step != workloadtypes.UpdateStepDrain) {
			continue
		}
		_, started := batchRowAttempt(row, ir.Status.UpdateRevision, target, ir.Status.RetryBlocks)
		if started {
			updates[row.Index] = true
		}
	}
	return updates
}

// batchOrderSidesOf reads the members off one tick. False when a pairing
// side has no replica. The router joins where the walk runs one; whether
// the reading counts it is sized later.
func batchOrderSidesOf(view replay.TickView) ([]*batchOrderSide, bool) {
	sides := make([]*batchOrderSide, 0, len(batchOrderMembers))
	for _, c := range batchOrderMembers {
		ir := view.Replicas[c]
		if ir == nil {
			if c == v1beta1.RouterComponent {
				continue
			}
			return nil, false
		}
		side := batchOrderSideOf(view, ir, c)
		side.counts = c != v1beta1.RouterComponent
		sides = append(sides, side)
	}
	return sides, true
}

// batchOrderCounted keeps the members the reading counts on the tick.
func batchOrderCounted(sides []*batchOrderSide) []*batchOrderSide {
	var out []*batchOrderSide
	for _, side := range sides {
		if side.counts {
			out = append(out, side)
		}
	}
	return out
}

// batchOrderWord is the prose name of a counted member.
func batchOrderWord(c v1beta1.ComponentType) string {
	if c == v1beta1.RouterComponent {
		return "router"
	}
	return sideWords[c]
}

// batchOrderGroup is the rollout group that rolls the two sides together on
// one tick, as the operator wrote it.
type batchOrderGroup struct {
	// tied reports a rollingUpdate or blueGreen group that lists both sides.
	tied bool
	// router reports that the tied group also lists the router.
	router bool
	// pacing carries the group's budgets, with the engine's default where
	// the group names none.
	pacing v1beta1.CoordinationPacing
	// tolerance is the percentage the group's ratio rule allows, nil when
	// the group keeps no ratio.
	tolerance *int32
}

// batchOrderGroupOf reads the group off the spec as the operator wrote it,
// with policy references resolved. A chain that rolls one side after the
// other and a canary group never tie the two sides.
func batchOrderGroupOf(view replay.TickView, defaults coordination.GroupDefaults) batchOrderGroup {
	if view.Service == nil {
		return batchOrderGroup{}
	}
	written := *view.Service
	written.Status.Rollout = nil
	spec := rollout.Effective(&written, view.Policies)
	if spec == nil {
		return batchOrderGroup{}
	}
	for _, resolved := range coordination.ResolveGroups(spec, defaults) {
		listsBoth := slices.Contains(resolved.Components, v1beta1.EngineComponent) && slices.Contains(resolved.Components, v1beta1.DecoderComponent)
		if resolved.Policy == v1beta1.CoordinationPolicySequential || !listsBoth {
			continue
		}
		group := batchOrderGroup{tied: true, pacing: resolved.Pacing, router: slices.Contains(resolved.Components, v1beta1.RouterComponent)}
		if resolved.Pacing.Type == v1beta1.CoordinationPacingRatioBalanced {
			group.tolerance = resolved.Pacing.RatioTolerancePercent
		}
		return group
	}
	return batchOrderGroup{}
}

// batchOrderPartitioned reports a partition above zero that the operator
// set on either side.
func batchOrderPartitioned(view replay.TickView) bool {
	for _, c := range pairingSides {
		if batchOrderRolePartitioned(view, c) {
			return true
		}
	}
	return false
}

// batchOrderRolePartitioned reports a partition above zero that the operator
// set on one member.
func batchOrderRolePartitioned(view replay.TickView, c v1beta1.ComponentType) bool {
	if view.Service == nil {
		return false
	}
	role := v1beta1.SpecOf(&view.Service.Spec, c)
	if role == nil || role.Extension == nil || role.Extension.Lifecycle == nil || role.Extension.Lifecycle.UpdateStrategy == nil {
		return false
	}
	rolling := role.Extension.Lifecycle.UpdateStrategy.RollingUpdate
	return rolling != nil && rolling.Partition != nil && *rolling.Partition > 0
}

// batchOrderOwnMarks is the count a side has started after each batch when
// it walks its own step: 3, 6, 7 for 7 Instances at a step of 3.
func batchOrderOwnMarks(count, step int32) []int32 {
	var marks []int32
	for started := int32(0); step > 0 && started < count; {
		started = min(count, started+step)
		marks = append(marks, started)
	}
	return marks
}

// batchOrderChoice is one candidate for the next planned batch. It says how
// many Instances each side moves and whether the picture after it lies
// within the tolerance. skew is how far that picture lies from the fleet's
// ratio.
type batchOrderChoice struct {
	prefill, decode int32
	fits            bool
	skew            int64
}

// beats ranks two candidates. One within the tolerance wins over one
// outside it. Within it the larger batch wins, then the smaller skew.
// Outside it the smaller skew wins, then the larger batch. The batch that
// moves more decode Instances breaks the last tie.
func (c batchOrderChoice) beats(o batchOrderChoice) bool {
	size, other := c.prefill+c.decode, o.prefill+o.decode
	switch {
	case c.fits != o.fits:
		return c.fits
	case c.fits && size != other:
		return size > other
	case c.skew != o.skew:
		return c.skew < o.skew
	case size != other:
		return size > other
	}
	return c.decode > o.decode
}

// batchOrderFit picks the next planned batch from the picture p:d, with the
// full steps fp and fd on offer. It tries every batch up to the full one,
// never an empty one, and ranks them by beats.
func batchOrderFit(prefill, decode, p, d, fp, fd, tolerance int32) (int32, int32) {
	limit := int64(tolerance) * int64(prefill) * int64(decode)
	var best batchOrderChoice
	for bp := fp; bp >= 0; bp-- {
		for bd := fd; bd >= 0; bd-- {
			skew := (int64(p+bp)*int64(decode) - int64(d+bd)*int64(prefill)) * 100
			if skew < 0 {
				skew = -skew
			}
			candidate := batchOrderChoice{prefill: bp, decode: bd, fits: skew <= limit, skew: skew}
			if bp+bd > 0 && (best.prefill+best.decode == 0 || candidate.beats(best)) {
				best = candidate
			}
		}
	}
	return best.prefill, best.decode
}

// batchOrderPairedPlan is the count each side has started after every batch
// when the operator's ratio rule plans the two sides together. Before each
// batch both full steps are on offer. A batch whose picture would lie past
// the tolerance shrinks to the largest one within it. Example: 12 prefill
// beside 8 decode, steps of 2 and 1, tolerance 10. The decode side moves 1
// a batch. The prefill side moves 2, 2, 1, 2, 1, 2, 1, 1. The arithmetic is
// in whole numbers.
func batchOrderPairedPlan(prefill, decode, prefillStep, decodeStep, tolerance int32) (prefillMarks, decodeMarks []int32) {
	var p, d int32
	for p < prefill || d < decode {
		bp, bd := batchOrderFit(prefill, decode, p, d, min(prefillStep, prefill-p), min(decodeStep, decode-d), tolerance)
		if bp+bd == 0 {
			break
		}
		p, d = p+bp, d+bd
		prefillMarks, decodeMarks = append(prefillMarks, p), append(decodeMarks, d)
	}
	return prefillMarks, decodeMarks
}

// batchOrderBatchOfStart is the batch, counted from one, that a side's
// start number s belongs to. It is the first batch whose mark reaches s. A
// start beyond the plan lies one past the last batch.
func batchOrderBatchOfStart(marks []int32, s int32) int32 {
	for b, mark := range marks {
		if mark >= s {
			return int32(b) + 1
		}
	}
	return int32(len(marks)) + 1
}

// batchOrderNeed is how many Instances a side must serve on the new version
// before any side's start may lie in batch b, counted from zero. That is
// what the first b batches bring up.
func batchOrderNeed(marks []int32, b int32) int32 {
	if b <= 0 || len(marks) == 0 {
		return 0
	}
	return marks[min(int(b), len(marks))-1]
}

// batchOrderAsks is what a start in the batch numbered b from zero asks of
// every side, under the batch sizes the sides carry on this tick.
func batchOrderAsks(sides []*batchOrderSide, b int32) map[v1beta1.ComponentType]int32 {
	asks := make(map[v1beta1.ComponentType]int32, len(sides))
	for _, side := range sides {
		asks[side.component] = batchOrderNeed(side.marks, b)
	}
	return asks
}

// batchOrderSizes says a side's batches in words: "3 a batch", or "batches
// of 2, 2, 1" when they differ.
func batchOrderSizes(marks []int32) string {
	sizes := make([]string, 0, len(marks))
	before := int32(0)
	for _, mark := range marks {
		sizes = append(sizes, fmt.Sprint(mark-before))
		before = mark
	}
	if len(slices.Compact(slices.Clone(sizes))) == 1 {
		return sizes[0] + " a batch"
	}
	return "batches of " + strings.Join(sizes, ", ")
}

// batchOrderShortfall is one broken wait. opener is the side whose start
// lies in a batch. peer is the side that does not yet serve what the
// batches before it bring up. batch is that batch, counted from zero, and
// need the count the peer must serve.
type batchOrderShortfall struct {
	opener, peer *batchOrderSide
	batch, need  int32
}

// batchOrderShortfalls checks one tick's counts against the starts that
// count. It returns every pair of a side with a start in batch k and a side
// that serves too few Instances on the new version. Too few is less than
// batches 1 to k-1 bring up, and never more than the side asks for now.
func batchOrderShortfalls(sides []*batchOrderSide) []batchOrderShortfall {
	return batchOrderShort(sides, func(s *batchOrderSide) (int32, map[v1beta1.ComponentType]int32) { return s.batch, s.asks })
}

// batchOrderLaterShortfalls is the same check for the starts the reading
// set aside as the later of two starts on one picture.
func batchOrderLaterShortfalls(sides []*batchOrderSide) []batchOrderShortfall {
	return batchOrderShort(sides, func(s *batchOrderSide) (int32, map[v1beta1.ComponentType]int32) { return s.laterBatch, s.laterAsks })
}

// batchOrderShort lists the sides that serve less than some starts of a
// side ask of them. starts gives the newest batch those starts lie in and
// what they ask.
func batchOrderShort(sides []*batchOrderSide, starts func(*batchOrderSide) (int32, map[v1beta1.ComponentType]int32)) []batchOrderShortfall {
	var out []batchOrderShortfall
	for _, opener := range sides {
		batch, asks := starts(opener)
		if batch < 1 {
			continue
		}
		for _, peer := range sides {
			if need := min(asks[peer.component], peer.desired); peer.finishedFor(opener) < need {
				out = append(out, batchOrderShortfall{opener: opener, peer: peer, batch: batch, need: need})
			}
		}
	}
	return out
}

// batchOrderPicture is one tick's counts in a few numbers, prefill before
// decode, then the router where the reading counts it.
func batchOrderPicture(sides []*batchOrderSide) string {
	eng, dec := sides[0], sides[1]
	if len(sides) < 3 {
		return fmt.Sprintf("started %d:%d, serving %d:%d, asked %d:%d", len(eng.started), len(dec.started), eng.serving, dec.serving, eng.desired, dec.desired)
	}
	router := sides[2]
	return fmt.Sprintf("started %d:%d:%d, serving %d:%d:%d, asked %d:%d:%d", len(eng.started), len(dec.started), len(router.started), eng.serving, dec.serving, router.serving, eng.desired, dec.desired, router.desired)
}

// batchOrderFinding is one tick on which the reading found the picture it
// forbids. It keeps the tick, the side whose batch opened early, the class,
// the counts and the whole sentence.
type batchOrderFinding struct {
	tick    int
	side    v1beta1.ComponentType
	class   string
	picture string
	detail  string
	// afterRollback marks what the gate admits after the walk's own
	// rollback. It is the one finding the walks file may name.
	afterRollback bool
}

// The reader checks the starts it sees, the next start OME would allow, and the hold on an independent router.
const (
	batchOrderEarlyBatch  = "next-batch-early"
	batchOrderGateAdmits  = "gate-admits-an-early-batch"
	batchOrderOutsideHeld = "batch-holds-an-outside-router"
)

// unnamed says why the corpus pass fails on the finding.
func (f batchOrderFinding) unnamed() string {
	if f.afterRollback {
		return batchOrderWalksFileName + " names no such finding for this walk"
	}
	return "no rule sets this finding aside, and " + batchOrderWalksFileName + " may name only what the gate admits after a walk's own rollback"
}

// early is the finding for a start that already lies in a batch whose
// previous batches some side does not serve.
func (s batchOrderShortfall) early(sides []*batchOrderSide) batchOrderFinding {
	opener, peer := s.opener, s.peer
	return batchOrderFinding{
		side:    opener.component,
		class:   fmt.Sprintf("%s[%s,%s]", batchOrderEarlyBatch, opener.component, peer.component),
		picture: batchOrderPicture(sides),
		detail: fmt.Sprintf("the %s side opened batch %d with %d of its %d Instances started (%s) while the %s side serves the new version on %d of the %d Instances that the batches before it bring up: %s",
			batchOrderWord(opener.component), s.batch+1, len(opener.started), opener.desired, batchOrderSizes(opener.marks),
			batchOrderWord(peer.component), peer.serving, s.need, batchOrderPicture(sides)),
	}
}

// admitted is the finding for a start the gate admits although it would
// lie in a batch whose previous batches some side does not serve.
func (s batchOrderShortfall) admitted(sides []*batchOrderSide, reason string) batchOrderFinding {
	opener, peer := s.opener, s.peer
	return batchOrderFinding{
		side:    opener.component,
		class:   fmt.Sprintf("%s[%s,%s]", batchOrderGateAdmits, opener.component, peer.component),
		picture: batchOrderPicture(sides),
		detail: fmt.Sprintf("the production update gate admits one more start of the %s side, which lies in batch %d (%s) while the %s side serves the new version on %d of the %d Instances that the batches before it bring up: %s; the gate says %q",
			batchOrderWord(opener.component), s.batch+1, batchOrderSizes(opener.marks),
			batchOrderWord(peer.component), peer.serving, s.need, batchOrderPicture(sides), reason),
	}
}

// heldOutside is the finding for a router the batches leave out that the
// production update gate holds with a batch reason.
func (s *batchOrderSide) heldOutside(sides []*batchOrderSide, reason string) batchOrderFinding {
	return batchOrderFinding{
		side:    s.component,
		class:   batchOrderOutsideHeld,
		picture: batchOrderPicture(sides),
		detail: fmt.Sprintf("the router is held for a batch even though its strategy leaves it outside the batches (%q)",
			reason),
	}
}
