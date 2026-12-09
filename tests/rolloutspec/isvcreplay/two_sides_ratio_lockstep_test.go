package isvcreplay_test

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// Reading N, the two sides in step.
//
// A service asks for 12 prefill and 8 decode Instances. Its rollout group
// keeps their ratio with a tolerance of 5 percent. Version 2 serves on 9 of
// the 12 prefill Instances and on 2 of the 8 decode Instances: prefill is 75
// percent done and decode 25. The roll let one side run 50 points ahead of
// the other.
//
// The reading counts this on every tick while a push rolls both sides
// under a group that keeps the ratio and names its tolerance. It stands
// aside under a partition the operator set, and for a side whose push goes
// back to a revision the side ran before. It stops when the group goes or
// loses its tolerance in the middle of the roll, starts when such a group
// arrives, and follows a tolerance that is edited.
//
// The rule: each side's share of its Instances that serve the new version
// may lead the other side's share by the tolerance plus one step of the
// leading side. A lead past that fails on the fourth tick in a row. A side
// that the other has caught up with is not ahead. Instances that a scale-up
// adds in the middle of the roll come up on the new version at once, and
// count for neither share.
//
// The step is what the engine's gate lets a side start at once from a
// settled group, before it reads the lead. It depends on how the side
// replaces a pod, and the reading fixes it on the first tick it reads.
//   - A side that starts the new pod beside the old one takes its surge
//     budget.
//   - A side that restarts the same pod takes its drain budget: the gate
//     does not hold such a start to the serving ratio.
//   - A side that takes the old pod down first takes as many drains as the
//     serving ratio admits at once, never more than its drain budget and at
//     least one. Example: 8 prefill and 4 decode at a tolerance of 20
//     percent, the decode side with a budget of 2. One decode pod down
//     leaves 8 beside 3, a ratio of 2.67 against 2, which is 33 percent
//     off. The ratio admits no decode pod at once, so the step is the one
//     pod the gate always admits, and not the budget of 2.
//
// Each budget is the side's own, capped by the group's.
//
// Two limits of the lane. A walk's file does not say how a side replaces a
// pod, and a pod restarted in place looks like a pod taken down first. The
// reading asks the row the walk's probe keeps for the walk, which names
// each side's strategy and own budget. A walk with no such row gets the
// group's budget, and the smaller step for a pod replaced in one tick. And
// after the walk's own fault the reading stands aside: it does not read on
// from the status rows. Across a matched deletion, the lost Instance counts
// on the revision its published row runs.

// settleSamples is how many ticks in a row a lead stands before the
// reading fails it: a batch that lands on one side settles within them.
const settleSamples = 4

// startKind is how a side replaces a pod of the old version.
type startKind int

const (
	// oldPodDownFirst: the old pod leaves before its replacement starts.
	oldPodDownFirst startKind = iota
	// samePodRestarted: the pod is patched in place and restarts.
	samePodRestarted
	// newPodBesideTheOld: the replacement starts while the old pod serves.
	newPodBesideTheOld
)

// startWords says a kind of start in a few words.
var startWords = map[startKind]string{
	oldPodDownFirst:    "takes its old pod down first",
	samePodRestarted:   "restarts the same pod",
	newPodBesideTheOld: "starts the new pod beside the old one",
}

// probeSides keeps, per walk, the strategy and the own budget each side
// rolls under, as the walk's probe names them in its row.
var probeSides struct {
	once   sync.Once
	byWalk map[string]map[v1beta1.ComponentType]referenceShapeSide
}

// probeSidesOf is each side's strategy and own budget on a walk, nil for a
// walk no probe keeps such a row for. The rows are the probes' own tables:
// a walk's file names the group's budgets and nothing of a side's own.
func probeSidesOf(s *replay.Scenario) map[v1beta1.ComponentType]referenceShapeSide {
	if s == nil {
		return nil
	}
	probeSides.once.Do(func() {
		byWalk := map[string]map[v1beta1.ComponentType]referenceShapeSide{}
		for name, shape := range referenceShapeScenarios {
			byWalk[name] = shape.sides
		}
		for _, walk := range referenceShapeWalks {
			byWalk[walk.name] = walk.shape.sides
		}
		for _, walk := range groupPolicyFaultWalks {
			byWalk[walk.name] = walk.shape.sides
		}
		for _, walk := range batchStepWalks {
			byWalk[walk.name] = walk.shape.sides
		}
		for _, walk := range keepRatioWalks {
			byWalk[walk.name] = walk.shape.sides
		}
		for _, walk := range budgetEditWalks {
			byWalk[walk.name] = walk.shape.sides
		}
		for _, walk := range nodeFaultServiceWalks {
			byWalk[walk.name] = walk.shape().sides
		}
		probeSides.byWalk = byWalk
	})
	return probeSides.byWalk[s.Scenario]
}

// sidesThatAddAGangFirst lists the sides for which a walk builds a
// replacement gang at an index of its own beside the old gang. Such a side
// adds before it takes away, and no Instance of it shows an old pod beside
// a new one.
func sidesThatAddAGangFirst(s *replay.Scenario) map[v1beta1.ComponentType]bool {
	out := map[v1beta1.ComponentType]bool{}
	if s == nil {
		return out
	}
	for _, tick := range s.Timeline {
		for _, ev := range tick.Events {
			if ev.ID == "member.surgePodCreated" && ev.Args.Replacement != nil {
				out[v1beta1.ComponentType(ev.Args.Component)] = true
			}
		}
	}
	return out
}

// startKindOf says how a side replaces a pod. A side seen with a new pod
// beside its serving old pod adds first, whatever its row says. Else the
// row the walk's probe keeps decides: a strategy that patches in place
// restarts the same pod, unless the side runs gangs, which it rebuilds
// whole. A side with no row takes the old pod down first.
func (w *twoSidesWatch) startKindOf(c v1beta1.ComponentType) startKind {
	side, named := w.sides[c]
	inPlace := side.strategy == workloadtypes.UpdateStrategyInPlaceIfPossible || side.strategy == workloadtypes.UpdateStrategyInPlaceOnly
	switch {
	case w.surges[c] || (named && side.strategy == workloadtypes.UpdateStrategySurgeThenDrain):
		return newPodBesideTheOld
	case named && inPlace && !w.gang[c]:
		return samePodRestarted
	default:
		return oldPodDownFirst
	}
}

// lockstepTerms is what reading N fixes on the first tick it reads a roll.
type lockstepTerms struct {
	// counts is the count the service asks of each member of the group that
	// has Instances: the settled group the gate starts from.
	counts map[v1beta1.ComponentType]int32
	// band is the group's tolerance as a share of the ratio.
	band float64
	// surge and drain are, per side, how many Instances it may add at once
	// and how many it may take down at once: its own budget where the walk's
	// probe names one, capped by the group's.
	surge, drain map[v1beta1.ComponentType]int32
}

// ownBudget resolves a side's own budget against its count the way the
// engine resolves it: a percentage rounds up and never exceeds the count.
func ownBudget(budget intstr.IntOrString, count int32) int32 {
	value, err := intstr.GetScaledValueFromIntOrPercent(&budget, int(count), true)
	if err != nil {
		return count
	}
	return min(max(int32(value), 0), count)
}

// termsOfTheRoll reads off one tick what reading N fixes for a roll.
func termsOfTheRoll(w *twoSidesWatch, p *twoSidesPicture) lockstepTerms {
	terms := lockstepTerms{
		counts: map[v1beta1.ComponentType]int32{},
		band:   float64(*p.group.tolerance) / 100,
		surge:  map[v1beta1.ComponentType]int32{},
		drain:  map[v1beta1.ComponentType]int32{},
	}
	for _, member := range p.group.raw.Components {
		if p.desired[member] > 0 {
			terms.counts[member] = p.desired[member]
		}
	}
	for _, c := range pairingSides {
		terms.surge[c] = coordination.MaxSurgeBudget(p.group.pacing, p.desired[c])
		terms.drain[c] = coordination.MaxUnavailableBudget(p.group.pacing, p.desired[c])
		if side, named := w.sides[c]; named {
			own := ownBudget(side.budget, p.desired[c])
			if side.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
				terms.surge[c] = min(terms.surge[c], own)
			} else {
				terms.drain[c] = min(terms.drain[c], own)
			}
		}
	}
	return terms
}

// servingRatioHolds is the gate's serving band over a group. For every two
// members, the ratio of the larger projected count to the smaller stays
// within the settled ratio times one plus or minus the band. A member
// projected to nothing is out.
func servingRatioHolds(settled, projected map[v1beta1.ComponentType]int32, band float64) bool {
	members := slices.Sorted(maps.Keys(settled))
	for i, first := range members {
		for _, second := range members[i+1:] {
			larger, smaller := first, second
			if settled[larger] < settled[smaller] {
				larger, smaller = smaller, larger
			}
			high, low := float64(projected[larger]), float64(projected[smaller])
			if high < low {
				high, low = low, high
			}
			if low <= 0 {
				return false
			}
			start := float64(settled[larger]) / float64(settled[smaller])
			if ratio := high / low; ratio < start*(1-band) || ratio > start*(1+band) {
				return false
			}
		}
	}
	return true
}

// drainsAdmittedAtOnce is how many Instances of one side the serving band
// lets stand down together from a settled group. The k-th drain is asked
// for with k-1 already out, and the band must hold with one more out. The
// answer is never more than the budget, and at least one: the gate admits
// one pod alone.
func drainsAdmittedAtOnce(settled map[v1beta1.ComponentType]int32, side v1beta1.ComponentType, band float64, budget int32) int32 {
	admitted := int32(0)
	for admitted < budget {
		projected := maps.Clone(settled)
		projected[side] = settled[side] - admitted - 1
		if !servingRatioHolds(settled, projected, band) {
			break
		}
		admitted++
	}
	return max(admitted, 1)
}

// wholeBudget is the most Instances a side starts together: its surge
// budget when it starts the new pod beside the old one, else its drain
// budget.
func wholeBudget(kind startKind, side v1beta1.ComponentType, terms lockstepTerms) int32 {
	if kind == newPodBesideTheOld {
		return max(terms.surge[side], 1)
	}
	return max(terms.drain[side], 1)
}

// lockstepStep is the step of one side: how many Instances the gate lets it
// start at once from a settled group before it reads the lead.
func lockstepStep(kind startKind, side v1beta1.ComponentType, terms lockstepTerms) int32 {
	if kind == oldPodDownFirst {
		return drainsAdmittedAtOnce(terms.counts, side, terms.band, wholeBudget(kind, side, terms))
	}
	return wholeBudget(kind, side, terms)
}

// ratioLockstep is reading N over one walk.
type ratioLockstep struct {
	// twin is the part of the reading that a twin walk adds. It is nil on a
	// scripted walk.
	twin twinLockstep
	// atOpen is each side's count when the reading first read the roll, nil
	// before that, and terms what the reading fixed on that tick.
	atOpen map[v1beta1.ComponentType]int32
	terms  lockstepTerms
	// leadTicks counts, per side, the ticks in a row it led past the bound,
	// and leadSince is when the first of them was.
	leadTicks map[v1beta1.ComponentType]int
	leadSince map[v1beta1.ComponentType]time.Duration
	// last is what the reading fixed for the roll it read last. It outlives
	// the roll, for the controls.
	last *lockstepTerms
}

// twinLockstep is the part of reading N that a twin walk adds. The twin
// walks declare it beside themselves.
type twinLockstep interface {
	// read reads the change the walk made to both templates, then returns
	// the reading that counts the pods in service.
	read(r *ratioLockstep, w *twoSidesWatch, view replay.TickView, p *twoSidesPicture) *ratioLockstep
	// sampled keeps one comparison made under batch limits. It returns how
	// many samples in a row a lead must stand, and the sample in words.
	sampled(s lockstepSample) (settle int, words fmt.Stringer)
}

// lockstepSample is one comparison of the side ahead with its peer, made
// under batch limits.
type lockstepSample struct {
	tick, consecutive int
	side              v1beta1.ComponentType
	on, count         int32
	peerOn, peerCount int32
	step, batchLimit  int32
	allowance         float64
}

func init() {
	twoSidesReadings[readingRatioLockstep] = func() twoSidesReading { return &ratioLockstep{} }
	declareTwoSides(readingRatioLockstep, "ratioLockstep.read",
		"counts, on every tick while a group that keeps the ratio rolls both sides, each side's Instances that serve the new version from the pods, against the group's tolerance plus one step of the side ahead.",
		ratioLockstepRefusesABrokenStretch)
}

// lockstepReading is the watch's reading N, nil when the watch runs none.
func (w *twoSidesWatch) lockstepReading() *ratioLockstep {
	for _, reading := range w.readings {
		if lockstep, ok := reading.(*ratioLockstep); ok {
			return lockstep
		}
	}
	return nil
}

// lockstepClass names a finding of reading N by the side ahead.
func lockstepClass(ahead v1beta1.ComponentType) string {
	return fmt.Sprintf("%s/side-ahead-of-the-other[%s]", invariantLockstep, sideWords[ahead])
}

// lockstepState says what reading N does with a tick. It reads while a
// roll of both sides is open under a group that keeps the ratio and names
// its tolerance, each side rolls to a revision it did not run before, and
// no partition of the operator stands.
func lockstepState(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture) readState {
	for _, c := range pairingSides {
		if p.desired[c] <= 0 || !w.pushed(view, c) {
			return nothingToRead
		}
	}
	switch {
	case !w.open || !p.group.lockstep || p.userPartition:
		return nothingToRead
	case w.quiet:
		return asideAfterOwnFault
	default:
		return readTheTick
	}
}

// leadOf is reading N's arithmetic for one side ahead of the other: its
// lead in shares of the two counts, and the bound, which is the tolerance
// plus one step of the side ahead as a share of its count.
func leadOf(onAhead, countAhead, onBehind, countBehind, step, tolerance int32) (lead, bound float64) {
	lead = float64(onAhead)/float64(countAhead) - float64(onBehind)/float64(countBehind)
	bound = float64(tolerance)/100 + float64(step)/float64(countAhead)
	return lead, bound
}

// openRoll fixes the reading's numbers on the first tick it reads a roll.
func (r *ratioLockstep) openRoll(w *twoSidesWatch, p *twoSidesPicture) {
	terms := termsOfTheRoll(w, p)
	r.atOpen, r.terms, r.last = maps.Clone(p.desired), terms, &terms
	r.leadTicks, r.leadSince = map[v1beta1.ComponentType]int{}, map[v1beta1.ComponentType]time.Duration{}
}

// kindOf names what the walk does around a lead. A lead within the whole
// budget of the side ahead is one batch ahead: the side started as many
// Instances together as its budget lets it, and more than its step.
func (r *ratioLockstep) kindOf(w *twoSidesWatch, p *twoSidesPicture, ahead v1beta1.ComponentType, lead float64, batch, count int32) string {
	if _, bound := leadOf(0, count, 0, count, batch, *p.group.tolerance); lead <= bound+1e-9 {
		return w.kindOf(p, "", r.leadSince[ahead], false, kindOneBatchAhead)
	}
	return w.kindOf(p, "", r.leadSince[ahead], true, kindOutOfStep)
}

// read is reading N on one tick.
func (r *ratioLockstep) read(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture) ([]twoSidesFinding, readState) {
	if r.twin != nil {
		r = r.twin.read(r, w, view, p)
	}
	state := lockstepState(w, view, p)
	if state != readTheTick {
		*r = ratioLockstep{last: r.last}
		return nil, state
	}
	if r.atOpen == nil {
		r.openRoll(w, p)
	}
	count, on := map[v1beta1.ComponentType]int32{}, map[v1beta1.ComponentType]int32{}
	for _, c := range pairingSides {
		count[c] = min(p.desired[c], r.atOpen[c])
		// Only a scale-up bounds the count by index. A gang that surges
		// builds its replacement at a free index above the side's count.
		below := int32(math.MaxInt32)
		if p.desired[c] > r.atOpen[c] {
			below = r.atOpen[c]
		}
		on[c] = min(p.inRotationOn(c, targetOf(view, c), below), count[c])
	}
	return r.compare(w, view, p, on, count, nil), readTheTick
}

func (r *ratioLockstep) compare(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture, on, count, limits map[v1beta1.ComponentType]int32) []twoSidesFinding {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	tolerance := *p.group.tolerance
	unit := "ticks"
	if w.passPictures {
		unit = "samples"
	}
	var findings []twoSidesFinding
	for _, ahead := range pairingSides {
		behind := pairingPeerOf(ahead)
		kind := w.startKindOf(ahead)
		step, batch := lockstepStep(kind, ahead, r.terms), wholeBudget(kind, ahead, r.terms)
		lead, bound := leadOf(on[ahead], count[ahead], on[behind], count[behind], step, tolerance)
		withinBatch := on[ahead] <= limits[ahead]
		if limits == nil && w.batchAllows != nil {
			withinBatch = w.batchAllows(view, ahead, on)
		}
		if on[behind] < count[behind] && lead > bound+1e-9 && !withinBatch {
			if r.leadTicks[ahead]++; r.leadTicks[ahead] == 1 {
				r.leadSince[ahead] = p.at
			}
		} else {
			r.leadTicks[ahead] = 0
		}
		settle := settleSamples
		var sample fmt.Stringer
		if limits != nil {
			settle, sample = r.twin.sampled(lockstepSample{
				tick: view.Tick, side: ahead,
				on: on[ahead], count: count[ahead], peerOn: on[behind], peerCount: count[behind],
				step: step, allowance: bound, batchLimit: limits[ahead], consecutive: r.leadTicks[ahead],
			})
		}
		if !w.stoodForTicks(settle, r.leadTicks[ahead], r.leadSince[ahead], p.at) {
			continue
		}
		f := twoSidesFinding{
			side: ahead, class: lockstepClass(ahead), kind: r.kindOf(w, p, ahead, lead, batch, count[ahead]),
			picture: fmt.Sprintf("%d/%d beside %d/%d", on[eng], count[eng], on[dec], count[dec]),
			detail: fmt.Sprintf("%s serves the new version on %d of %d Instances and %s on %d of %d: %s leads by %.1f points against a tolerance of %d points plus one step of %d Instance(s), %.1f points in all, on %d %s in a row; the %s side %s, with a budget of %d",
				sideWords[ahead], on[ahead], count[ahead], sideWords[behind], on[behind], count[behind],
				sideWords[ahead], lead*100, tolerance, step, bound*100, r.leadTicks[ahead], unit, sideWords[ahead], startWords[kind], batch),
		}
		if limits != nil {
			f.detail = sample.String()
		}
		findings = append(findings, f)
	}
	return findings
}

// withSomeOfOneSideServing is a tick's view in which some Instances of one
// side serve the revision their side rolls to and nothing else, the side's
// other Instances serve the old version, and the other side has no pod of
// a new revision. maxServing is how many Instances of the side serve the new
// revision.
func withSomeOfOneSideServing(w *twoSidesWatch, view replay.TickView, ahead v1beta1.ComponentType, maxServing int) replay.TickView {
	behind := pairingPeerOf(ahead)
	target, old := targetOf(view, ahead), ""
	if ran := slices.Sorted(maps.Keys(w.old[ahead])); len(ran) > 0 {
		old = ran[0]
	}
	pods := maps.Clone(view.Pods)
	pods[behind], pods[ahead] = nil, nil
	for _, pod := range view.Pods[behind] {
		if w.old[behind][pod.Labels[query.LabelRevisionHash]] {
			pods[behind] = append(pods[behind], pod)
		}
	}
	moved := map[int32]bool{}
	for _, pod := range view.Pods[ahead] {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || moved[index] || !servingPod(pod) {
			continue
		}
		moved[index] = true
		relabeled := pod.DeepCopy()
		relabeled.Labels[query.LabelRevisionHash] = target
		if len(moved) > maxServing {
			relabeled.Labels[query.LabelRevisionHash] = old
		}
		pods[ahead] = append(pods[ahead], relabeled)
	}
	view.Pods = pods
	return view
}

// withOneSideServingAlone is a tick's view in which every Instance of one
// side serves the revision its side rolls to and nothing else, and the
// other side has no pod of a new revision. It is the picture of a side
// that moved its whole count while the other side moved nothing.
func withOneSideServingAlone(w *twoSidesWatch, view replay.TickView, ahead v1beta1.ComponentType) replay.TickView {
	return withSomeOfOneSideServing(w, view, ahead, math.MaxInt)
}

// prefillServingAlone breaks a tick for the readings that count serving
// Instances: every prefill Instance serves version 2 and no decode
// Instance does.
func prefillServingAlone(w *twoSidesWatch, view replay.TickView) replay.TickView {
	return withOneSideServingAlone(w, view, v1beta1.EngineComponent)
}

// ratioLockstepRefusesABrokenStretch is the control of the declaration. It
// breaks four ticks in a row in the middle of a roll and returns the
// findings reading N makes on the fourth.
func ratioLockstepRefusesABrokenStretch(t *testing.T) []string {
	_, broken, findings := firstWalkBroken(t, readingRatioLockstep, ticksInARow(settleSamples), prefillServingAlone)
	if broken == nil {
		return nil
	}
	return findingsOn(findings, broken[len(broken)-1])
}

// TestRatioLockstepControls proves that reading N refuses what its rule
// forbids: the arithmetic on pictures of 12 prefill and 8 decode, the step
// of each way to replace a pod, two pods down where the serving ratio
// admits one, and a lead that stands for four ticks in the middle of a
// roll.
func TestRatioLockstepControls(t *testing.T) {
	loadScenarios(t)
	t.Run("the arithmetic refuses a lead past the tolerance and one step", lockstepArithmeticControl)
	t.Run("the step follows how a side replaces a pod", lockstepStepControl)
	t.Run("two pods down where the serving ratio admits one are refused", lockstepTwoDownControl)
	t.Run("one Instance more than the step in the middle of a roll is found on the fourth tick", lockstepOneTooManyControl)
	t.Run("four broken ticks in the middle of a roll are found on the fourth", lockstepMidRollControl)
}

// lockstepArithmeticControl holds the arithmetic to pictures of 12 prefill
// and 8 decode Instances at a tolerance of 5 percent. Prefill moves 2 at a
// time, so it may lead by 5 points plus 2 of 12, which is 21.7 points.
// Decode moves 1 at a time, so it may lead by 5 points plus 1 of 8, which
// is 17.5 points.
func lockstepArithmeticControl(t *testing.T) {
	for _, picture := range []struct {
		prefill, decode int32
		prefillAhead    bool
		past            bool
	}{
		{2, 0, true, false},
		{4, 0, true, true},
		{6, 3, true, false},
		{9, 2, true, true},
		{0, 1, false, false},
		{0, 2, false, true},
		{3, 4, false, true},
	} {
		lead, bound := leadOf(picture.prefill, 12, picture.decode, 8, 2, 5)
		if !picture.prefillAhead {
			lead, bound = leadOf(picture.decode, 8, picture.prefill, 12, 1, 5)
		}
		if past := lead > bound+1e-9; past != picture.past {
			t.Errorf("%d/12 prefill beside %d/8 decode: a lead of %.1f points against %.1f, past=%v, want %v", picture.prefill, picture.decode, lead*100, bound*100, past, picture.past)
		}
	}
}

// termsFor is what reading N fixes for a group of two sides in which one
// side has the same budget of both kinds.
func termsFor(prefill, decode, tolerance int32, side v1beta1.ComponentType, budget int32) lockstepTerms {
	return lockstepTerms{
		counts: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: prefill, v1beta1.DecoderComponent: decode},
		band:   float64(tolerance) / 100,
		surge:  map[v1beta1.ComponentType]int32{side: budget},
		drain:  map[v1beta1.ComponentType]int32{side: budget},
	}
}

// lockstepStepControl holds the step to its rule on ten groups. A side
// that takes its old pod down first gets the drains the serving ratio
// admits at once: one of 4 decode beside 8 prefill at 20 percent, two of 12
// prefill beside 8 decode at 20 percent, and its whole budget of three at
// 100 percent. A side that restarts the same pod, or that starts the new
// pod beside the old one, gets its whole budget.
func lockstepStepControl(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	for _, group := range []struct {
		prefill, decode, tolerance int32
		side                       v1beta1.ComponentType
		kind                       startKind
		budget, want               int32
	}{
		{8, 4, 20, dec, oldPodDownFirst, 2, 1},
		{8, 4, 20, eng, oldPodDownFirst, 4, 1},
		{10, 2, 0, eng, oldPodDownFirst, 5, 1},
		{15, 15, 10, eng, oldPodDownFirst, 3, 1},
		{12, 8, 20, eng, oldPodDownFirst, 3, 2},
		{12, 8, 20, dec, oldPodDownFirst, 2, 1},
		{12, 8, 100, eng, oldPodDownFirst, 3, 3},
		{12, 12, 5, eng, samePodRestarted, 6, 6},
		{10, 2, 0, dec, newPodBesideTheOld, 1, 1},
		{12, 8, 20, eng, newPodBesideTheOld, 3, 3},
	} {
		terms := termsFor(group.prefill, group.decode, group.tolerance, group.side, group.budget)
		if got := lockstepStep(group.kind, group.side, terms); got != group.want {
			t.Errorf("%d prefill beside %d decode at a tolerance of %d: the %s side %s with a budget of %d, and its step is %d, want %d",
				group.prefill, group.decode, group.tolerance, sideWords[group.side], startWords[group.kind], group.budget, got, group.want)
		}
	}
}

// lockstepTwoDownControl is the picture of a side that takes two pods down
// where the serving ratio admits one: 8 prefill and 4 decode at a tolerance
// of 20 percent, the decode side with a budget of 2. Two decode Instances
// on version 2 beside no prefill lead by 50 points. The step is one
// Instance, so the bound is 45 points and the reading refuses the picture.
// One decode Instance leads by 25 points and passes. A side that restarts
// the same pod, or starts the new pod beside the old one, may move its
// whole budget, so the same two Instances pass there.
func lockstepTwoDownControl(t *testing.T) {
	dec := v1beta1.DecoderComponent
	terms := termsFor(8, 4, 20, dec, 2)
	for _, picture := range []struct {
		kind   startKind
		decode int32
		past   bool
	}{
		{oldPodDownFirst, 2, true},
		{oldPodDownFirst, 1, false},
		{samePodRestarted, 2, false},
		{newPodBesideTheOld, 2, false},
	} {
		lead, bound := leadOf(picture.decode, 4, 0, 8, lockstepStep(picture.kind, dec, terms), 20)
		if past := lead > bound+1e-9; past != picture.past {
			t.Errorf("%d of 4 decode beside 0 of 8 prefill, the decode side %s: a lead of %.1f points against %.1f, past=%v, want %v",
				picture.decode, startWords[picture.kind], lead*100, bound*100, past, picture.past)
		}
	}
}

// drainFirstSide picks, from a walk's replay, a side that takes its old pod
// down first, whose budget is larger than its step, on a group whose
// tolerance is smaller than one Instance of that side. One Instance more
// than the step is then past the bound, and the budget alone would have
// allowed it.
func drainFirstSide(replayed *twoSidesWatch) (side v1beta1.ComponentType, step int32, found bool) {
	lockstep := replayed.lockstepReading()
	if lockstep == nil || lockstep.last == nil {
		return "", 0, false
	}
	terms := *lockstep.last
	for _, c := range pairingSides {
		kind := replayed.startKindOf(c)
		step, count := lockstepStep(kind, c, terms), terms.counts[c]
		if kind == oldPodDownFirst && step < wholeBudget(kind, c, terms) && step < count && 1/float64(count) > terms.band+1e-9 {
			return c, step, true
		}
	}
	return "", 0, false
}

// lockstepWalksReplayed is how many walks the control of the step replays
// in search of a side that takes its old pod down first.
const lockstepWalksReplayed = 200

// lockstepOneTooManyControl hands the reading one Instance more than the
// step on a walk the file counts every tick. A side that takes its old pod
// down first serves version 2 on that many Instances for four ticks in the
// middle of a roll, and the other side on none. The fourth tick must carry
// a finding. The same four ticks with as many Instances as the step carry
// none.
func lockstepOneTooManyControl(t *testing.T) {
	for i, walk := range twoSidesWalksCounted(readingRatioLockstep, rolloutspec.CountedEveryTick) {
		if i == lockstepWalksReplayed {
			break
		}
		side, step, found := drainFirstSide(replayTwoSides(t, walk, nil))
		if !found {
			continue
		}
		serving := func(instances int32) func(w *twoSidesWatch, view replay.TickView) replay.TickView {
			return func(w *twoSidesWatch, view replay.TickView) replay.TickView {
				return withSomeOfOneSideServing(w, view, side, int(instances))
			}
		}
		broken, findings := brokenInTheMiddle(t, walk, readingRatioLockstep, ticksInARow(settleSamples), serving(step+1))
		if broken == nil {
			continue
		}
		fourth := broken[len(broken)-1]
		named := findingsOn(findings, fourth)
		if len(named) == 0 {
			t.Fatalf("%s: %d %s Instance(s) served version 2 alone on ticks %v, one more than the step of %d, and no finding names tick %d", walk, step+1, sideWords[side], broken, step, fourth)
		}
		same, allowed := brokenInTheMiddle(t, walk, readingRatioLockstep, ticksInARow(settleSamples), serving(step))
		if within := findingsOn(allowed, same...); len(within) > 0 {
			t.Errorf("%s: %d %s Instance(s) served version 2 alone on ticks %v, as many as the step, and a finding names them: %v", walk, step, sideWords[side], same, within)
		}
		t.Logf("%s: the %s side takes its old pod down first with a step of %d; %d Instance(s) on ticks %v are found on tick %d: %s", walk, sideWords[side], step, step+1, broken, fourth, named[0])
		return
	}
	t.Fatalf("%s counts reading N every tick on no walk with a side that takes its old pod down first, a budget above its step and four ticks in a row to break", twoSidesWalksFileName)
}

// lockstepMidRollControl breaks four ticks in a row in the middle of a roll
// on a walk the file counts every tick: every prefill Instance serves
// version 2 and no decode Instance does. The fourth tick must carry a
// finding, and the three before it none.
func lockstepMidRollControl(t *testing.T) {
	walk, broken, findings := firstWalkBroken(t, readingRatioLockstep, ticksInARow(settleSamples), prefillServingAlone)
	if broken == nil {
		t.Fatalf("%s counts reading N every tick on no walk with four ticks in a row to break", twoSidesWalksFileName)
	}
	fourth := broken[len(broken)-1]
	if early := findingsOn(findings, broken[:len(broken)-1]...); len(early) > 0 {
		t.Errorf("%s: a finding names a tick before the fourth broken tick %d: %v", walk, fourth, early)
	}
	named := findingsOn(findings, fourth)
	if len(named) == 0 {
		t.Fatalf("%s: every prefill Instance served version 2 alone on ticks %v, and no finding names tick %d", walk, broken, fourth)
	}
	t.Logf("%s: ticks %v broken, found on tick %d: %s", walk, broken, fourth, named[0])
}

// On pictures after every pass a lead fails reading N when it has stood
// past its bound for twenty seconds, and not at nineteen.
func TestLeadCountsSecondsOnPassPictures(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	w := &twoSidesWatch{passPictures: true}
	r := &ratioLockstep{
		terms: lockstepTerms{
			counts: map[v1beta1.ComponentType]int32{eng: 12, dec: 8}, band: 0.2,
			surge: map[v1beta1.ComponentType]int32{eng: 1, dec: 1},
			drain: map[v1beta1.ComponentType]int32{eng: 1, dec: 1},
		},
		leadTicks: map[v1beta1.ComponentType]int{}, leadSince: map[v1beta1.ComponentType]time.Duration{},
	}
	on := map[v1beta1.ComponentType]int32{eng: 9, dec: 2}
	count := map[v1beta1.ComponentType]int32{eng: 12, dec: 8}
	for seconds := range 21 {
		p := &twoSidesPicture{at: time.Duration(seconds) * time.Second, desired: count}
		tolerance := int32(20)
		p.group.tolerance = &tolerance
		found := r.compare(w, replay.TickView{}, p, on, count, nil)
		if len(found) > 0 && !strings.Contains(found[0].detail, "on 21 samples in a row") {
			t.Fatalf("one picture per second from 0s through 20s gave %q", found[0].detail)
		}
		if (len(found) > 0) != (seconds == 20) {
			t.Fatalf("prefill served the new version on 9 of 12 beside decode on 2 of 8 for %ds: %v, want a finding only at 20s", seconds, found)
		}
	}
}
