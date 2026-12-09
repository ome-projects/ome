package isvcreplay_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// Reading P, the ratio inside each version.
//
// A service asks for 12 prefill and 8 decode Instances and rolls both sides
// from version 1 to version 2. A prefill pod hands its work to a decode pod
// of its own version. If version 2 holds 6 prefill Instances beside 3
// decode, the 3 decode Instances carry the load of 4.5 prefill, and 1.5
// prefill Instances have no decode capacity behind them.
//
// The reading counts this on every tick once a push rolls both sides
// under one rollout group that paces them together. It stands aside when
// the group runs the sides one after the other, when the operator set a
// partition, and while a side's status holds the push after failed
// attempts. A deleted Instance counts on its last serving version until
// it serves again or another version appears.
//
// The rule: a version's prefill and decode Instances keep the ratio of the
// two counts the service asks for. One side may stand ahead by its
// allowance: the group's tolerance percentage of that side's count,
// rounded up, and at least one Instance. The new version counts every
// Instance that has a pod of it, and fails on the second tick in a row.
// One tick past the group's tolerance alone fails nothing. The reading
// notes it all the same, and the record gives such a scripted walk a word
// that holds nothing. A scripted tick is no five-second poll: a start that
// takes one tick on a walk takes several polls on a live cluster.
// The old version counts complete serving Instances. A ratio outside its allowance for the slower side's
// startup window fails on a sample during the wait or on the sample that ends it.
// A protocol rollback gets a fresh window. Only moves needed to free the
// last rebuilding partner extend it. The partner then has one start window.
//
// With the operator's ratio rule off the allowance is one Instance and the
// tolerance is not read. A scripted walk does not say whether that rule is
// on. So the reading holds every tick to both allowances, and names what
// only the one-Instance allowance refuses in a class of its own. A walk on
// which both find nothing holds the reading with the rule on or off. A walk
// on which only the one-Instance allowance finds something holds it only
// with the rule on, and the record says so in a word of its own.

// sideCounts is a count of Instances per side: one version's, or the two
// counts the service asks for.
type sideCounts struct {
	prefill, decode int32
}

func (c sideCounts) of(side v1beta1.ComponentType) int32 {
	if side == v1beta1.EngineComponent {
		return c.prefill
	}
	return c.decode
}

// aheadOfTheLine is one version's picture against the ratio the service
// asks for: the side that stands farther past its allowance, how many
// Instances it is ahead, and its allowance.
type aheadOfTheLine struct {
	version, fleet sideCounts
	side           v1beta1.ComponentType
	ahead          float64
	allowance      int32
	inStep         bool
}

// past reports a side ahead by more than its allowance.
func (a aheadOfTheLine) past() bool { return !a.inStep && a.ahead > float64(a.allowance)+1e-9 }

// picture is the version's counts beside the counts the service asks for.
func (a aheadOfTheLine) picture() string {
	return fmt.Sprintf("%d:%d of %d:%d", a.version.prefill, a.version.decode, a.fleet.prefill, a.fleet.decode)
}

// words says the picture in one sentence.
func (a aheadOfTheLine) words(version, counted string) string {
	other := pairingPeerOf(a.side)
	allowed := float64(a.version.of(other)) * float64(a.fleet.of(a.side)) / float64(a.fleet.of(other))
	return fmt.Sprintf("the %s version has %d prefill and %d decode Instances %s, and the service asks for %d and %d: %d %s Instances allow %.2f %s, so %s stands %.2f ahead against an allowance of %d",
		version, a.version.prefill, a.version.decode, counted, a.fleet.prefill, a.fleet.decode,
		a.version.of(other), sideWords[other], allowed, sideWords[a.side], sideWords[a.side], a.ahead, a.allowance)
}

// versionAgainstTheLine is reading P's arithmetic. The other side's
// Instances allow this side their number times the ratio the service asks
// for. What a side holds beyond that is how far it is ahead. The side
// named is the one farther past its own allowance.
func versionAgainstTheLine(version, fleet sideCounts, tolerance *int32) aheadOfTheLine {
	return versionAgainstAllowances(version, fleet, sideCounts{allowanceOf(tolerance, fleet.prefill), allowanceOf(tolerance, fleet.decode)})
}

func versionAgainstAllowances(version, fleet, limits sideCounts) aheadOfTheLine {
	out := aheadOfTheLine{version: version, fleet: fleet}
	margin := 0.0
	for i, side := range pairingSides {
		other := pairingPeerOf(side)
		ahead := float64(version.of(side)) - float64(version.of(other))*float64(fleet.of(side))/float64(fleet.of(other))
		allowance := limits.of(side)
		if past := ahead - float64(allowance); i == 0 || past > margin {
			margin = past
			out.side, out.ahead, out.allowance = side, ahead, allowance
		}
	}
	return out
}

// startWait follows a picture that may stand for one start window: while a
// replacement pod starts, the old version is off its ratio, and it comes
// back when the pod serves.
type startWait struct {
	// since is when the picture first stood, nil while no wait is open.
	since *time.Duration
	// back is when the picture last cleared, nil while it stands.
	back *time.Duration
}

// The tick watch waits for a new start or a full recovery window. The pass watch times each uninterrupted excursion.
// The nearest pod event dates the observed change.
func (s *startWait) stood(at, moment time.Duration, stands bool, lastStart *time.Duration, window time.Duration, insideEnds bool) (lasted, start time.Duration, failed bool) {
	if stands {
		if s.since == nil {
			s.since = &moment
		}
		s.back = nil
		lasted := at - *s.since
		return lasted, *s.since, lasted >= window
	}
	if s.since == nil {
		return 0, 0, false
	}
	if s.back == nil {
		within := max(moment, *s.since)
		s.back = &within
	}
	if !insideEnds && (lastStart == nil || *lastStart < *s.back) && at-*s.back < window {
		return 0, 0, false
	}
	lasted, start = *s.back-*s.since, *s.since
	*s = startWait{}
	return lasted, start, lasted >= window
}

// versionRatio is reading P over one walk: every tick held to the
// tolerance the group names, and to an allowance of one Instance.
type versionRatio struct {
	starts                     []*versionStarts
	allPushes                  versionStarts
	byTolerance, byOneInstance versionLine
	byOwnStep                  versionLine
	clusterOld                 versionLine
	rollback                   ratioReturn
}

// The original serving fleet gets one startup window under each allowance.
type versionLine struct {
	old      startWait
	oldStood aheadOfTheLine
}

type versionStarts struct {
	target               versionTargets
	tolerance, one, step versionStreak
}

type versionStreak struct {
	// newTicks counts the ticks in a row the new version stood past its
	// allowance, and newSince is when the first of them was. first is the
	// note of that first tick, kept until the next tick says whether the
	// version stood past the allowance on one tick alone.
	newTicks int
	newSince time.Duration
	first    *twoSidesFinding
}

func init() {
	twoSidesReadings[readingVersionRatio] = func() twoSidesReading { return &versionRatio{} }
	declareTwoSides(readingVersionRatio, "versionRatio.read",
		"counts, on every tick while one group rolls both sides, each version's prefill and decode Instances from the pods, against the ratio of the two counts the service asks for and the side's allowance. A walk that shows the new version past the group's tolerance on one tick has no such line.",
		versionRatioRefusesABrokenStretch)
	for _, limit := range twoSidesLimitWords {
		declareHeld(heldReading{
			Reading: readingVersionRatio, Probe: "TestServiceInvariantsOverTheCorpus", By: "versionRatio.read",
			Counts:  "counts the same on every tick, and holds each version to the group's tolerance of its side's count: on some ticks of the walk a version stands more than one Instance ahead, and the new version stands past the tolerance on none. " + twoSidesLimitCounts[limit],
			Counted: rolloutspec.CountedToTolerance, Limit: limit,
			Walks:   func() []string { return twoSidesWalksUnder(readingVersionRatio, rolloutspec.CountedToTolerance, limit) },
			Refuses: versionRatioRefusesABrokenStretch,
		})
	}
}

// The classes of reading P. A version past its allowance is past the
// group's tolerance. A version past one Instance has exceeded that allowance
// for long enough to trigger the check when the operator's ratio rule is off. The third class is a note and no finding:
// the new version stood past the tolerance on one tick alone.
const (
	pastItsAllowance          = "version-past-its-allowance"
	pastOneInstance           = "version-past-one-instance"
	pastItsAllowanceOnOneTick = "version-past-its-allowance-on-one-tick"
)

// versionRatioNotes names, per allowance, the class of the note of a tick
// on which the new version stood past it alone. Only the tolerance has
// one. Reading P fails on the second tick in a row, so one tick is no
// finding. The reading notes it because a walk's tick is no five-second
// poll: a start that takes one tick on a walk takes several polls on a
// live cluster.
var versionRatioNotes = map[string]string{pastItsAllowance: pastItsAllowanceOnOneTick}

// allowanceWords says, per class, which allowance a finding is past.
var allowanceWords = map[string]string{
	pastItsAllowance: "the allowance is the group's tolerance",
	pastOneInstance:  "the allowance is one Instance, which applies when ratio pacing is off",
}

// aheadKinds names, per class, the kind of a picture that nothing on the
// tick explains.
var aheadKinds = map[string]string{
	pastItsAllowance: kindAheadPastTheTolerance,
	pastOneInstance:  kindAheadWithinTheTolerance,
}

// versionRatioClass names a finding of reading P by allowance, version and
// side.
func versionRatioClass(rule, version string, side v1beta1.ComponentType) string {
	return fmt.Sprintf("%s/%s[%s,%s]", invariantVersionRatio, rule, version, sideWords[side])
}

// The one-instance check can reach its required duration before the percentage check does.
func onlyPastOneInstance(class string) bool {
	return strings.HasPrefix(class, invariantVersionRatio+"/"+pastOneInstance+"[")
}

// pastTheToleranceOnOneTick reports the class of a note: the new version
// stood past the group's tolerance on one tick alone.
func pastTheToleranceOnOneTick(class string) bool {
	return strings.HasPrefix(class, invariantVersionRatio+"/"+pastItsAllowanceOnOneTick+"[")
}

// read is reading P on one tick. Where both allowances refuse a version's
// picture, the finding is the tolerance's. A tick on which the new version
// stood past the tolerance alone comes back as a note: on the next tick
// the reading reads, or on the tick it stops reading.
func (r *versionRatio) read(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture) ([]twoSidesFinding, readState) {
	state := p.versions
	closing := state == nothingToRead && !w.open && !p.userPartition && !w.quiet && p.group.coupled && !p.group.sequential && r.rollback.missingPartner(view, p)
	if closing {
		state = readTheTick
	}
	if state == readTheTick && p.pushHeld {
		ended := r.atTheEnd()
		r.rollback.hold(view, p)
		*r = versionRatio{rollback: r.rollback}
		return ended, nothingToRead
	}
	if state != readTheTick {
		ended := r.atTheEnd()
		*r = versionRatio{}
		return ended, state
	}
	if r.rollback.held {
		r.rollback.held = false
		r.rollback.changedAt = p.at
		if r.rollback.last != nil {
			r.rollback.last.since = p.at
		}
	}
	requested := r.rollback.retargeted(view, p)
	began := r.rollback.begins(w, view, p)
	if (requested || began) && r.rollback.windows == nil {
		r.byTolerance.old.beginReturn(r.rollback.changedAt)
		r.byOneInstance.old.beginReturn(r.rollback.changedAt)
		r.byOwnStep.old.beginReturn(r.rollback.changedAt)
		r.clusterOld.old.beginReturn(r.rollback.changedAt)
		r.rollback.windows = map[v1beta1.ComponentType]time.Duration{}
		for _, side := range pairingSides {
			r.rollback.windows[side] = w.startWindow(side)
		}
	}
	sample := r.rollback.sample(w, view, p, began)
	var findings []twoSidesFinding
	if began && r.rollback.beforeStatus != nil {
		findings = append(findings, *r.rollback.beforeStatus)
		r.rollback.beforeStatus = nil
	}
	if closing && sample.ahead == "" && len(findings) == 0 {
		ended := r.atTheEnd()
		*r = versionRatio{}
		return ended, nothingToRead
	}
	if w.twinVersion != nil && w.twinVersion.ownSteps && len(findings) > 0 {
		w.twinVersion.confirmed = true
	}
	findings = append(findings, r.readCounts(w, view, p, sample)...)
	return findings, readTheTick
}

func (s *startWait) beginReturn(at time.Duration) {
	if s.since != nil && s.back == nil {
		s.since = &at
		return
	}
	*s = startWait{}
}

// Each old-version wait keeps the last serving counts that exceeded its allowance.
func (l *versionLine) readOld(w *twoSidesWatch, p *twoSidesPicture, serving aheadOfTheLine, tolerance *int32, rule string, sample returnSample) *twoSidesFinding {
	return l.readOldStretch(w, p, serving, tolerance, rule, sample, w.passPictures)
}

func (l *versionLine) readOldStretch(w *twoSidesWatch, p *twoSidesPicture, serving aheadOfTheLine, tolerance *int32, rule string, sample returnSample, insideEnds bool) (onOld *twoSidesFinding) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	if serving.past() {
		l.oldStood = serving
	}
	window := max(w.startWindow(eng), w.startWindow(dec))
	lasted, start, failed := l.old.stood(p.at, p.recentEvent(p.rollEvent(eng, dec)), serving.past(), w.lastStart, window, insideEnds)
	allowed := sample.needsAllowance(p, tolerance)
	covered := allowed && !sample.peersChanged && sample.ahead == serving.side && serving.past()
	if covered && serving.version.of(sample.ahead) > sample.limit && failed {
		onOld = &twoSidesFinding{
			side: sample.ahead, class: versionRatioClass(rule, versionOld, sample.ahead), kind: kindPushBack, picture: serving.picture(),
			detail: fmt.Sprintf("%s. Only %d %s instances are needed for the last partner to rebuild. Check how many %[3]s instances serve the original protocol against the rollout budget.", serving.words(versionOld, "serving"), sample.limit, sideWords[sample.ahead]),
		}
	} else if allowed && sample.why != "" {
		onOld = sample.missedDeadline(rule, serving)
	} else if failed && !covered {
		onOld = &twoSidesFinding{
			side: l.oldStood.side, class: versionRatioClass(rule, versionOld, l.oldStood.side),
			kind: w.kindOf(p, versionOld, start, false, aheadKinds[rule]), picture: l.oldStood.picture(),
			detail: fmt.Sprintf("%s, for %s against a start window of %s; %s", l.oldStood.words(versionOld, "serving"), lasted, window, allowanceWords[rule]),
		}
	}
	return onOld
}

func (p *twoSidesPicture) originalServingLine(tolerance *int32) aheadOfTheLine {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	serving := sideCounts{prefill: p.versionCount(eng, versionOld), decode: p.versionCount(dec, versionOld)}
	fleet := sideCounts{prefill: p.desired[eng], decode: p.desired[dec]}
	return versionAgainstTheLine(serving, fleet, tolerance)
}

// Keep the serving counts and elapsed time from the late move until both replicas confirm the rollback.
func (s returnSample) missedBeforeStatus(p *twoSidesPicture) *twoSidesFinding {
	if s.needsAllowance(p, p.group.tolerance) {
		return s.missedDeadline(pastItsAllowance, p.originalServingLine(p.group.tolerance))
	}
	if s.needsAllowance(p, nil) {
		return s.missedDeadline(pastOneInstance, p.originalServingLine(nil))
	}
	return nil
}

func (s returnSample) missedDeadline(rule string, serving aheadOfTheLine) *twoSidesFinding {
	return &twoSidesFinding{
		side: s.ahead, class: versionRatioClass(rule, versionOld, s.ahead),
		kind: kindPushBack, picture: serving.picture(), detail: s.why,
	}
}

// followTheNew counts the ticks in a row the new version stands past the
// allowance. On the first of them it keeps a note of the picture. It
// returns that note on the tick that shows the version back within the
// allowance, when the stretch was one tick long.
func (l *versionStreak) followTheNew(w *twoSidesWatch, p *twoSidesPicture, started aheadOfTheLine, rule string, returning bool) *twoSidesFinding {
	if !started.past() || (!returning && lastMoveOfARebuiltSide(w, p, started.side)) {
		alone := l.stoodAlone()
		l.newTicks = 0
		return alone
	}
	l.newTicks++
	if l.newTicks > 1 {
		l.first = nil
		return nil
	}
	l.newSince = p.at
	if class, noted := versionRatioNotes[rule]; noted {
		l.first = &twoSidesFinding{
			alone: true, tick: p.tick, side: started.side, class: versionRatioClass(class, versionNew, started.side),
			kind: w.kindOf(p, versionNew, p.at, false, aheadKinds[rule]), picture: started.picture(),
			detail: fmt.Sprintf("%s, on this tick alone; %s%s", started.words(versionNew, "started"), allowanceWords[rule], w.moment(p.tick, p.now)),
		}
	}
	return nil
}

// stoodAlone hands out, once, the note of a stretch that was one tick
// long.
func (l *versionStreak) stoodAlone() *twoSidesFinding {
	first := l.first
	l.first = nil
	if l.newTicks != 1 {
		return nil
	}
	return first
}

// atTheEnd returns the note of a tick past the tolerance that still waits
// for its next tick. The reading stops reading or the walk ends, so the
// tick stood alone. A second call returns nothing.
func (r *versionRatio) atTheEnd() []twoSidesFinding {
	var ended []twoSidesFinding
	for _, starts := range r.starts {
		if alone := starts.tolerance.stoodAlone(); alone != nil {
			ended = append(ended, *alone)
		}
	}
	return ended
}

// lastMoveOfARebuiltSide reports the one lead reading P excuses on the
// new version. A change of pairing protocol is in flight. The other side
// replaces each pod in the place of the old one, and exactly one of its
// Instances is left to start: its old pod is the last partner of every old
// pod across from it. The side ahead has started some of its own Instances
// and still keeps its pairable minimum on the old version: its count less
// its unavailable budget. A walk names no budget of a side's own, so a
// side that adds each replacement beside the old pod keeps its whole
// count, and any other side the budget of its group.
func lastMoveOfARebuiltSide(w *twoSidesWatch, p *twoSidesPicture, ahead v1beta1.ComponentType) bool {
	rebuilt := pairingPeerOf(ahead)
	if !p.protocolChange || w.surges[rebuilt] || p.desired[rebuilt]-p.started(rebuilt) != 1 {
		return false
	}
	lead := p.started(ahead)
	if lead <= 0 {
		return false
	}
	return w.surges[ahead] || lead <= p.desired[ahead]-coordination.MaxUnavailableBudget(p.group.pacing, p.desired[ahead])
}

// withOneSideStartedAlone is a tick's view in which every Instance of one
// side has a pod of the revision its side rolls to, not yet serving, and
// the other side has no pod of a new revision. It is the picture of a side
// that started its whole count at once while the other side started
// nothing.
func withOneSideStartedAlone(w *twoSidesWatch, view replay.TickView, ahead v1beta1.ComponentType) replay.TickView {
	behind := pairingPeerOf(ahead)
	pods := maps.Clone(view.Pods)
	var kept []*corev1.Pod
	for _, pod := range view.Pods[behind] {
		if w.old[behind][pod.Labels[query.LabelRevisionHash]] {
			kept = append(kept, pod)
		}
	}
	pods[behind] = kept
	target := targetOf(view, ahead)
	started := map[int32]bool{}
	for _, pod := range view.Pods[ahead] {
		if index, ok := query.InstanceIdxFromLabels(pod); ok && pod.Labels[query.LabelRevisionHash] == target {
			started[index] = true
		}
	}
	all := slices.Clone(view.Pods[ahead])
	for _, pod := range view.Pods[ahead] {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || started[index] {
			continue
		}
		started[index] = true
		starting := pod.DeepCopy()
		starting.Name += "-started-by-the-control"
		starting.Labels[query.LabelRevisionHash] = target
		starting.DeletionTimestamp = nil
		starting.Status.Conditions = nil
		all = append(all, starting)
	}
	pods[ahead] = all
	view.Pods = pods
	return view
}

// prefillStartedAlone breaks a tick for reading P: version 2 holds every
// prefill Instance and no decode Instance.
func prefillStartedAlone(w *twoSidesWatch, view replay.TickView) replay.TickView {
	return withOneSideStartedAlone(w, view, v1beta1.EngineComponent)
}

// versionRatioRefusesABrokenStretch is the control of the declaration. It
// breaks two ticks in a row in the middle of a roll and returns the
// findings reading P makes on the second of them.
func versionRatioRefusesABrokenStretch(t *testing.T) []string {
	_, broken, findings := firstWalkBroken(t, readingVersionRatio, ticksInARow(newVersionSustainTicks), prefillStartedAlone)
	if broken == nil {
		return nil
	}
	return findingsOn(findings, broken[len(broken)-1])
}

// These controls count consecutive samples where new starts exceed the group's ratio.
// They also time how long the old version serves above its allowance.
func TestVersionRatioControls(t *testing.T) {
	loadScenarios(t)
	t.Run("the arithmetic names the side ahead and whether it is past its allowance", versionRatioArithmeticControl)
	t.Run("the old version may stand for one start window", startWaitControl)
	t.Run("two broken ticks in the middle of a roll are found on the second", versionRatioMidRollControl)
	t.Run("an old version off its ratio past the configured window is found", versionOldDriftControl)
}

// The control needs two prefills to exceed a one-Instance allowance. A slow staged
// start lets it check whether the reader uses the delay declared by the pod.
func stagesSlowStart(s *replay.Scenario) bool {
	starts := walkStartTimes(s)
	slow := starts[v1beta1.EngineComponent] >= 25*time.Second || starts[v1beta1.DecoderComponent] >= 25*time.Second
	return slow && s.Initial.Service.Components[string(v1beta1.EngineComponent)].Replicas >= 2
}

// oldPrefillHolding breaks a tick for reading P: every prefill pod serves
// the old version, and no decode pod of the old version serves.
func oldPrefillHolding(w *twoSidesWatch, view replay.TickView) replay.TickView {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	old := ""
	if ran := slices.Sorted(maps.Keys(w.old[eng])); len(ran) > 0 {
		old = ran[0]
	}
	pods := map[v1beta1.ComponentType][]*corev1.Pod{}
	for c, ps := range view.Pods {
		pods[c] = ps
	}
	pods[eng] = nil
	for _, pod := range view.Pods[eng] {
		holding := pod.DeepCopy()
		holding.Labels[query.LabelRevisionHash] = old
		markServing(holding)
		pods[eng] = append(pods[eng], holding)
	}
	pods[dec] = nil
	for _, pod := range view.Pods[dec] {
		if !w.old[dec][pod.Labels[query.LabelRevisionHash]] {
			pods[dec] = append(pods[dec], pod)
		}
	}
	view.Pods = pods
	return view
}

// Ten observations five seconds apart span the full 45-second start window.
const oldDriftTicks = 10

// The control needs a walk with a serving prefill on each tick of the interval it changes.
func firstDriftWalkBroken(t *testing.T) (string, []int, []twoSidesFinding) {
	t.Helper()
	tried := 0
	for _, walk := range twoSidesWalksCounted(readingVersionRatio, rolloutspec.CountedEveryTick) {
		s := scenarioNamed(t, walk).scenario
		if !stagesSlowStart(s) || len(s.Timeline) < oldDriftTicks+4 {
			continue
		}
		if tried == controlWalksTried {
			break
		}
		tried++
		first := replayTwoSides(t, walk, nil)
		desired := s.Initial.Service.Components[string(v1beta1.EngineComponent)].Replicas
		if len(first.old[v1beta1.EngineComponent]) == 0 || allowanceOf(first.tolerance, desired) > 1 {
			continue
		}
		applied := first.result(readingVersionRatio).applied
		broken := middleStretch(applied, oldDriftTicks)
		if broken == nil || broken[0] <= applied[0] || !prefillServesOn(t, walk, broken) {
			continue
		}
		_, watch := replayBrokenInTheMiddle(t, walk, readingVersionRatio, ticksInARow(oldDriftTicks), oldPrefillHolding)
		return walk, broken, watch.result(readingVersionRatio).findings
	}
	return "", nil, nil
}

// The old version's count must return to its allowed ratio within the slower side's window.
func versionOldDriftControl(t *testing.T) {
	walk, broken, findings := firstDriftWalkBroken(t)
	if broken == nil {
		t.Fatalf("%s counts reading P every tick on no walk with a slow start and a stretch of %d ticks to break", twoSidesWalksFileName, oldDriftTicks)
	}
	first, last := broken[0], broken[len(broken)-1]
	for _, f := range findingsOn(findings, first) {
		if strings.Contains(f, "["+versionOld+",") {
			t.Errorf("%s: a finding names tick %d, the first tick the old version stood off its ratio: %v", walk, first, f)
		}
	}
	named := findingsOn(findings, last)
	held := false
	for _, f := range named {
		held = held || strings.Contains(f, "["+versionOld+",")
	}
	if !held {
		t.Fatalf("%s: the old version stood off its ratio on ticks %d to %d, and no finding of it names tick %d: %v", walk, first, last, last, named)
	}
	t.Logf("%s: ticks %d to %d broken, found on tick %d: %s", walk, first, last, last, named[0])
}

// versionRatioArithmeticControl holds the arithmetic to pictures of 12
// prefill and 8 decode Instances. At 5 percent each side's allowance is one
// Instance. At 20 percent prefill may stand 3 ahead and decode 2.
func versionRatioArithmeticControl(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	fleet := sideCounts{prefill: 12, decode: 8}
	five, twenty := ptr.To(int32(5)), ptr.To(int32(20))
	for _, picture := range []struct {
		version   sideCounts
		tolerance *int32
		side      v1beta1.ComponentType
		past      bool
	}{
		{sideCounts{6, 3}, five, eng, true},
		{sideCounts{10, 5}, five, eng, true},
		{sideCounts{9, 6}, five, eng, false},
		{sideCounts{10, 6}, five, eng, false},
		{sideCounts{10, 7}, five, dec, false},
		{sideCounts{9, 4}, twenty, eng, false},
		{sideCounts{2, 4}, twenty, dec, true},
		{sideCounts{0, 2}, nil, dec, true},
	} {
		got := versionAgainstTheLine(picture.version, fleet, picture.tolerance)
		if got.side != picture.side || got.past() != picture.past {
			t.Errorf("%s: names %s, past its allowance %v; want %s, %v (%s)", got.picture(), sideWords[got.side], got.past(), sideWords[picture.side], picture.past, got.words(versionNew, "started"))
		}
	}
}

// A full window off the ratio fails. A brief recovery clears the wait when a new pod starts.
func startWaitControl(t *testing.T) {
	window := clusterSample + rolloutspec.ClusterStartSlack
	at := func(tick int) time.Duration { return time.Duration(tick) * clusterSample }
	stands := &startWait{}
	for tick := 0; tick <= 7; tick++ {
		if _, _, got := stands.stood(at(tick), at(tick), true, nil, window, false); got != (tick == 7) {
			t.Errorf("a picture that stands from tick 0: tick %d failed=%v, want %v", tick, got, tick == 7)
		}
	}
	flickers := &startWait{}
	for tick := 0; tick <= 7; tick++ {
		if _, _, got := flickers.stood(at(tick), at(tick), tick != 3, nil, window, false); got != (tick == 7) {
			t.Errorf("a picture that clears on tick 3 with no pod started: tick %d failed=%v, want %v", tick, got, tick == 7)
		}
	}
	restarted := &startWait{}
	started := at(3)
	for tick := 0; tick <= 11; tick++ {
		var lastStart *time.Duration
		if tick >= 3 {
			lastStart = &started
		}
		lasted, _, got := restarted.stood(at(tick), at(tick), tick != 3, lastStart, window, false)
		if got != (tick == 11) || (got && lasted != window) {
			t.Errorf("a picture that clears on tick 3 as a pod starts and stands again from tick 4: tick %d failed=%v after %s, want %v", tick, got, lasted, tick == 11)
		}
	}
	ended := &startWait{}
	cleared := at(7)
	for tick := 0; tick <= 8; tick++ {
		var lastStart *time.Duration
		if tick >= 7 {
			lastStart = &cleared
		}
		lasted, start, got := ended.stood(at(tick), at(tick), tick < 7, lastStart, window, false)
		if got != (tick == 7) || (got && (lasted != window || start != 0)) {
			t.Errorf("a picture that stands to tick 6 and clears on tick 7 as a pod starts: tick %d failed=%v after %s from %s, want %v", tick, got, lasted, start, tick == 8)
		}
	}
}

// versionRatioMidRollControl breaks ticks in the middle of a roll on walks
// the file counts every tick. Two broken ticks in a row must give a finding
// that names the second and none that names the first, and neither tick is
// noted as one that stood alone. One broken tick alone is the other half:
// oneTickAloneControl.
func versionRatioMidRollControl(t *testing.T) {
	tried := 0
	for _, walk := range twoSidesWalksCounted(readingVersionRatio, rolloutspec.CountedEveryTick) {
		if tried == controlWalks {
			break
		}
		broken, watch := replayBrokenInTheMiddle(t, walk, readingVersionRatio, ticksInARow(newVersionSustainTicks), prefillStartedAlone)
		if broken == nil {
			continue
		}
		tried++
		first, second := broken[0], broken[len(broken)-1]
		result := watch.result(readingVersionRatio)
		if early := findingsOn(result.findings, first); len(early) > 0 {
			t.Errorf("%s: a finding names tick %d, the first broken tick: %v", walk, first, early)
		}
		if noted := findingsOn(result.lone, first, second); len(noted) > 0 {
			t.Errorf("%s: ticks %d and %d are broken in a row, and one is noted as a tick that stood alone: %v", walk, first, second, noted)
		}
		named := findingsOn(result.findings, second)
		if len(named) == 0 {
			t.Errorf("%s: every prefill Instance started alone on ticks %d and %d, and no finding names tick %d", walk, first, second, second)
			continue
		}
		oneTickAloneControl(t, walk)
		t.Logf("%s: ticks %d and %d broken, found on tick %d: %s", walk, first, second, second, named[0])
	}
	if tried == 0 {
		t.Fatalf("%s counts reading P every tick on no walk with two ticks in a row to break", twoSidesWalksFileName)
	}
}

// oneTickAloneControl breaks one tick in the middle of a roll on a walk the
// file counts every tick. The reading must fail nothing, because one tick
// past the tolerance is no finding. It must note the tick, and the walk
// must lose the two words that hold reading P.
func oneTickAloneControl(t *testing.T, walk string) {
	t.Helper()
	one, watch := replayBrokenInTheMiddle(t, walk, readingVersionRatio, ticksInARow(1), prefillStartedAlone)
	if one == nil {
		t.Errorf("%s: no tick in the middle of the roll to break alone", walk)
		return
	}
	result := watch.result(readingVersionRatio)
	word := watch.countedWord(result)
	if found := findingsOn(result.findings, one...); len(found) > 0 {
		t.Errorf("%s: one broken tick alone gives a finding: %v", walk, found)
	}
	noted := findingsOn(result.lone, one...)
	if len(noted) != 1 || !strings.Contains(noted[0], pastItsAllowanceOnOneTick) {
		t.Errorf("%s: tick %d is broken alone, and the reading notes %v; want one note of %s", walk, one[0], noted, pastItsAllowanceOnOneTick)
	}
	if word == rolloutspec.CountedEveryTick || word == rolloutspec.CountedToTolerance {
		t.Errorf("%s: tick %d shows the new version past the tolerance alone, and the walk keeps the word %s", walk, one[0], word)
	}
	t.Logf("%s: tick %d broken alone: no finding, noted as %v, and the walk's word is %s", walk, one[0], noted, word)
}

func TestOldRatioReportsTheFirstClearSampleWithAStart(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	w := newTwoSidesWatch(nil)
	reader := twoSidesReadings[readingVersionRatio]()
	p := strandedClosePicture(0, true, true)
	old := map[string]int{"v1": 1}
	for i := int32(0); i < 5; i++ {
		p.pods[eng][i] = &instancePods{pods: old, ready: old, serving: old}
	}
	for i := range int32(7) {
		p.pods[dec][i] = &instancePods{pods: old, ready: old, serving: old}
	}
	reader.read(w, replay.TickView{}, p)
	p = strandedClosePicture(45*time.Second, true, true)
	w.lastStart = &p.at
	found, _ := reader.read(w, replay.TickView{}, p)
	for _, f := range found {
		if strings.Contains(f.class, "[old,decode]") && strings.Contains(f.detail, "45s") {
			return
		}
	}
	t.Errorf("five old prefill and seven old decode served for 45s and a replacement started as the ratio recovered: %v", found)
}

// A reader that polls a live service every five seconds fails on two polls in
// a row. A lead longer than one poll interval can fail there even when it
// occupies a single replay tick.
func TestPrefillScaleKeepsTheVersionRatioAtTheFiveSecondPoll(t *testing.T) {
	const walk = "thirty-ten-recreate-ten-percent-both-rules-prefill-scaled-up-at-batch-two"
	const sampleInterval = 5 * time.Second
	times := map[int]time.Time{}
	watch := replayTwoSides(t, walk, func(_ *twoSidesWatch, view replay.TickView) replay.TickView {
		times[view.Tick] = view.Now
		return view
	})
	result := watch.result(readingVersionRatio)
	if result == nil || !slices.Contains(result.applied, 12) || !slices.Contains(result.applied, 13) {
		t.Fatal("the version-ratio reader missed the prefill scale or the next decoder start")
	}
	for _, f := range result.findings {
		if !onlyPastOneInstance(f.class) {
			t.Errorf("tick %d: %s", f.tick, f.detail)
		}
	}
	for _, note := range result.lone {
		if onlyPastOneInstance(note.class) {
			continue
		}
		end, ok := times[note.tick+1]
		if !ok {
			t.Fatalf("the walk ended before the version ratio recovered after tick %d", note.tick)
		}
		if duration := end.Sub(times[note.tick]); duration > sampleInterval {
			t.Errorf("tick %d: %s stayed beyond the allowance for %s, long enough for two five-second polls", note.tick, note.picture, duration)
		}
	}
}

// On pictures after every pass the new version fails reading P when it
// has stood past its allowance for ten seconds, and not at nine.
func TestNewVersionPastAllowanceCountsSecondsOnPassPictures(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	w := &twoSidesWatch{passPictures: true}
	starts := &versionStarts{}
	picture := func(at time.Duration) *twoSidesPicture {
		p := &twoSidesPicture{
			at: at, desired: map[v1beta1.ComponentType]int32{eng: 12, dec: 8},
			old:  map[v1beta1.ComponentType]map[string]bool{eng: {"v1": true}, dec: {"v1": true}},
			pods: map[v1beta1.ComponentType]map[int32]*instancePods{eng: {}, dec: {}},
		}
		p.group.tolerance = ptr.To(int32(20))
		for i := range int32(6) {
			p.pods[eng][i] = &instancePods{pods: map[string]int{"v2": 1}}
		}
		for i := range int32(8) {
			p.pods[dec][i] = &instancePods{pods: map[string]int{"v1": 1}}
		}
		return p
	}
	for seconds := range 11 {
		found, _, _ := starts.count(w, picture(time.Duration(seconds)*time.Second), false)
		named := 0
		for _, f := range found {
			if !f.alone {
				named++
			}
		}
		if (named > 0) != (seconds == 10) {
			t.Fatalf("six new prefill and no new decode stood past the allowance for %ds: %d findings, want a finding only at 10s", seconds, named)
		}
	}
}

// On pictures after every pass one picture inside the allowance ends the
// old version's stretch. The next stretch past it counts from zero.
func TestOldVersionStretchEndsInsideAllowanceOnPassPictures(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	w := newTwoSidesWatch(nil)
	w.passPictures = true
	w.configuredStart = map[v1beta1.ComponentType]time.Duration{eng: 15 * time.Second, dec: 40 * time.Second}
	tolerance := ptr.To(int32(20))
	line := &versionLine{}
	for seconds := range 97 {
		p := &twoSidesPicture{
			at: time.Duration(seconds) * time.Second, desired: map[v1beta1.ComponentType]int32{eng: 12, dec: 8},
		}
		p.group.tolerance = tolerance
		serving := versionAgainstTheLine(sideCounts{prefill: 8, decode: 3}, sideCounts{prefill: 12, decode: 8}, tolerance)
		if seconds == 25 {
			serving = versionAgainstTheLine(sideCounts{prefill: 8, decode: 4}, sideCounts{prefill: 12, decode: 8}, tolerance)
		}
		found := line.readOld(w, p, serving, tolerance, pastItsAllowance, returnSample{})
		if seconds < 96 && found != nil {
			t.Fatalf("old serving was 8:3, inside at 8:4 on the picture at 25s, then 8:3 again: at %ds found %s, want no finding before the second stretch reaches 70s", seconds, found.detail)
		}
		if seconds == 96 && (found == nil || !strings.Contains(found.detail, "for 1m10s against a start window of 1m10s")) {
			t.Fatalf("the second stretch stood past the allowance from 26s to 96s: found %v, want one finding for 70s", found)
		}
	}
}

func TestBriefReturnsToTheRatioCannotEarnAFullRollReading(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	w := newTwoSidesWatch(nil)
	w.passPictures = true
	w.twinVersion = &twinVersionSamples{keepRatio: true, targets: []versionTargets{{"v2", "v2"}}}
	total := sideCounts{prefill: 12, decode: 8}
	p := &twoSidesPicture{
		desired:  map[v1beta1.ComponentType]int32{eng: total.prefill, dec: total.decode},
		required: map[v1beta1.ComponentType]int{eng: 1, dec: 1},
		old:      map[v1beta1.ComponentType]map[string]bool{eng: {"v1": true}, dec: {"v1": true}},
		pods:     map[v1beta1.ComponentType]map[int32]*instancePods{eng: {}, dec: {}},
	}
	p.group.tolerance = ptr.To(int32(20))
	for c, n := range map[v1beta1.ComponentType]int32{eng: 8, dec: 4} {
		for i := range n {
			p.pods[c][i] = &instancePods{pods: map[string]int{"v1": 1}, serving: map[string]int{"v1": 1}}
		}
	}
	reader := &versionRatio{}
	for second := range 52 {
		p.at = time.Duration(second) * time.Second
		p.now = time.Unix(int64(second), 0)
		p.previous = p.now.Add(-time.Second)
		p.pods[dec][3].serving["v1"] = 1
		if second%10 == 1 {
			p.pods[dec][3].serving["v1"] = 0
		}
		for _, f := range reader.readCounts(w, replay.TickView{}, p, returnSample{}) {
			if !onlyPastOneInstance(f.class) {
				t.Fatalf("a one-second excursion gave %s", f.detail)
			}
		}
	}
	result := &twoSidesResult{pictures: w.twinVersion.samples}
	if word := w.twinVersion.word(result, rolloutspec.CountedEveryTick, rolloutspec.CountedEveryTick); word != "" {
		t.Fatalf("old serving alternated between 8:4 and 8:3 for 51 seconds without a pod start and earned %q", word)
	}
}
