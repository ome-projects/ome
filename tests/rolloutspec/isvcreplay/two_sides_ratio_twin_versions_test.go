package isvcreplay_test

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// Each pace keeps the serving counts at each version's largest excursion.
// On the new version the ratio also counts instances with a replacement on the way.
type twinVersionSamples struct {
	targets         []versionTargets
	allPushFindings []twoSidesFinding
	keepRatio       bool
	ownSteps        bool
	first           v1beta1.ComponentType
	startedInStep   bool
	stepsStopped    bool
	oldLimits       sideCounts
	confirmed       bool
	samples         int
	onePast         bool
	missed          bool
	old, new        twinVersionPeak
}

type twinVersionPeak struct {
	target  versionTargets
	tick    int
	counted aheadOfTheLine
	serving sideCounts
}

func (s *twinVersionSamples) String() string {
	if s.samples == 0 {
		return "0 eligible samples"
	}
	return fmt.Sprintf("%d eligible samples, old %s, new %s", s.samples, s.old, s.new)
}

func (peak twinVersionPeak) String() string {
	p := peak.counted
	picture := fmt.Sprintf("tick %d: %d:%d serving, %s counted, %s %.2f ahead with %d allowed",
		peak.tick, peak.serving.prefill, peak.serving.decode, p.picture(), sideWords[p.side], p.ahead, p.allowance)
	if peak.target != (versionTargets{}) {
		picture += fmt.Sprintf(" on prefill %s and decode %s", peak.target.prefill, peak.target.decode)
	}
	if p.inStep {
		return picture + " within the declared batch"
	}
	return picture
}

func (s *twinVersionSamples) sample(p *twoSidesPicture, old aheadOfTheLine, onePast bool) {
	s.samples++
	s.missed = s.missed || (s.onePast || onePast) && p.now.Sub(p.previous) > clusterSample
	s.onePast = onePast
	s.old.observe(p, versionOld, old)
}

func (peak *twinVersionPeak) observe(p *twoSidesPicture, version string, counted aheadOfTheLine) {
	// The ratio can keep a place for a lost server. The serving count follows the routed pods.
	serving := sideCounts{
		prefill: p.inRotation(v1beta1.EngineComponent, version) - p.takenCredit(v1beta1.EngineComponent, version),
		decode:  p.inRotation(v1beta1.DecoderComponent, version) - p.takenCredit(v1beta1.DecoderComponent, version),
	}
	if peak.counted.side != "" && !largerVersionExcursion(counted, peak.counted) {
		return
	}
	*peak = twinVersionPeak{target: p.target, tick: p.tick, counted: counted, serving: serving}
}

func largerVersionExcursion(next, peak aheadOfTheLine) bool {
	if next.past() != peak.past() {
		return next.past()
	}
	return next.ahead-float64(next.allowance) > peak.ahead-float64(peak.allowance)
}

func (s *twinVersionSamples) word(result *twoSidesResult, counted, cadence string) string {
	if s.confirmed {
		return rolloutspec.CountedNamed
	}
	if s.ownSteps && counted != "" {
		counted = cadence
	} else if counted == rolloutspec.CountedNamed || (!s.keepRatio && len(result.findings) > 0) {
		return rolloutspec.CountedNamed
	}
	if s.samples == 0 || s.samples != result.pictures || s.missed {
		return ""
	}
	if counted != countedOneTickPast {
		return counted
	}
	// One sample beyond the new version's allowance is no finding: reading P needs two in a row.
	if len(result.findings) > 0 {
		return rolloutspec.CountedToTolerance
	}
	return rolloutspec.CountedEveryTick
}

// When each side has its own step, either side may start its share of a
// batch once the previous batch serves on both sides.
type twinVersionSteps struct {
	marks    map[v1beta1.ComponentType][]int32
	finished map[v1beta1.ComponentType]bool
	first    v1beta1.ComponentType
	batches  int
}

func versionSteps(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture, served sideCounts) *twinVersionSteps {
	steps := &twinVersionSteps{first: w.twinVersion.first, marks: map[v1beta1.ComponentType][]int32{}, finished: map[v1beta1.ComponentType]bool{}}
	for _, c := range pairingSides {
		side, ok := w.sides[c]
		if !ok {
			return nil
		}
		if pairsByDraining(side, view.Replicas[c], coordination.GroupDefaults{}) {
			side.strategy = workloadtypes.UpdateStrategyRecreatePod
		}
		_, size := batchOrderStep(side, p.group.pacing, p.desired[c])
		steps.marks[c] = batchOrderOwnMarks(p.desired[c], size)
		if len(steps.marks[c]) == 0 {
			return nil
		}
		steps.batches = max(steps.batches, len(steps.marks[c]))
		if p.group.raw != nil && p.group.raw.MaintainRatio != nil && p.group.raw.MaintainRatio.Tolerance != nil {
			continue
		}
		steps.finished[c] = served.of(c) >= p.desired[c]
		for index := range p.pods[c] {
			if p.hasPodsOf(c, index, versionOld) {
				steps.finished[c] = false
				break
			}
		}
	}
	return steps
}

func (s *twinVersionSteps) mark(c v1beta1.ComponentType, batch int) int32 {
	if batch < 0 {
		return 0
	}
	marks := s.marks[c]
	return marks[min(batch, len(marks)-1)]
}

func (s *twinVersionSteps) admits(started, served sideCounts, independent v1beta1.ComponentType) bool {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	batch := 0
	for batch+1 < s.batches && served.prefill >= s.mark(eng, batch) && served.decode >= s.mark(dec, batch) {
		batch++
	}
	for _, c := range pairingSides {
		peer := pairingPeerOf(c)
		allowed := batch
		switch {
		case s.finished[peer]:
			allowed = s.batches - 1
		case c == independent:
			for allowed+1 < s.batches && served.of(c) >= s.mark(c, allowed) {
				allowed++
			}
		case s.first == peer && served.of(peer) < s.mark(peer, batch):
			allowed--
		}
		if started.of(c) > s.mark(c, allowed) {
			return false
		}
	}
	return true
}

// A side that keeps enough old partners can finish its own batch while the last peer rebuilds.
func independentVersionSide(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture, served, started sideCounts) v1beta1.ComponentType {
	if !p.protocolChange {
		return ""
	}
	for _, c := range pairingSides {
		peer := pairingPeerOf(c)
		if w.surges[peer] || served.of(peer) != p.desired[peer]-1 || served.of(c) <= 0 {
			continue
		}
		_, minimum, known := w.returnStrategy(view, p, c)
		if known && served.of(c) <= minimum && started.of(c) <= minimum {
			return c
		}
	}
	return ""
}

// Each planned batch leaves a corresponding count on the old version.
func (s *twinVersionSteps) oldAllowance(fleet sideCounts) sideCounts {
	limits := sideCounts{1, 1}
	for batch := range s.batches {
		left := sideCounts{max(0, fleet.prefill-s.mark(v1beta1.EngineComponent, batch)), max(0, fleet.decode-s.mark(v1beta1.DecoderComponent, batch))}
		line := versionAgainstAllowances(left, fleet, sideCounts{})
		limit := int32(math.Ceil(line.ahead - 1e-9))
		if line.side == v1beta1.EngineComponent {
			limits.prefill = max(limits.prefill, limit)
		} else {
			limits.decode = max(limits.decode, limit)
		}
	}
	return limits
}

func (s *twinVersionSamples) readSteps(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture) {
	if s == nil || !s.ownSteps {
		return
	}
	s.startedInStep, s.oldLimits = false, sideCounts{}
	s.stepsStopped = s.stepsStopped || p.goesBack
	if s.stepsStopped || p.group.raw == nil {
		return
	}
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	served := sideCounts{p.inRotation(eng, versionNew), p.inRotation(dec, versionNew)}
	steps := versionSteps(w, view, p, served)
	if steps == nil {
		return
	}
	started := sideCounts{p.versionCount(eng, versionNew), p.versionCount(dec, versionNew)}
	s.startedInStep = steps.admits(started, served, independentVersionSide(w, view, p, served, started))
	fleet := sideCounts{p.desired[eng], p.desired[dec]}
	left := sideCounts{max(0, fleet.prefill-p.inRotation(eng, versionOld)), max(0, fleet.decode-p.inRotation(dec, versionOld))}
	settled := sideCounts{min(left.prefill, served.prefill), min(left.decode, served.decode)}
	if !steps.admits(left, settled, "") {
		return
	}
	s.oldLimits = steps.oldAllowance(fleet)
	for _, c := range pairingSides {
		pending := pendingVersionSurges(w, view, p, c)
		after := left
		if c == eng {
			after.prefill += pending
		} else {
			after.decode += pending
		}
		if pending > 0 && steps.admits(after, settled, "") {
			if c == eng {
				s.oldLimits.prefill += pending
			} else {
				s.oldLimits.decode += pending
			}
		}
	}
}

// An old instance can serve while its admitted replacement is still starting.
func pendingVersionSurges(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture, c v1beta1.ComponentType) int32 {
	if !w.surges[c] {
		return 0
	}
	pending := map[int32]bool{}
	for _, pod := range view.Pods[c] {
		index, ok := query.InstanceIdxFromLabels(pod)
		hash := pod.Labels[query.LabelRevisionHash]
		age := view.Now.Sub(pod.CreationTimestamp.Time)
		if ok && pod.DeletionTimestamp == nil && hash != "" && p.versionOf(c, hash) == versionNew && age >= 0 && age <= w.startWindow(c) &&
			p.instanceInRotation(c, index, versionOld) && !p.instanceInRotation(c, index, versionNew) {
			pending[index] = true
		}
	}
	return int32(len(pending))
}

// Both revisions belong to the same service request. Either side may still serve an earlier request.
type versionTargets struct {
	prefill, decode string
}

func (t versionTargets) hash(c v1beta1.ComponentType) string {
	if c == v1beta1.EngineComponent {
		return t.prefill
	}
	return t.decode
}

func (s *twinVersionSamples) followTargets(v replay.TickView, p *twoSidesPicture, opening bool) {
	if opening {
		s.targets = nil
	}
	pair := versionTargets{targetOf(v, v1beta1.EngineComponent), targetOf(v, v1beta1.DecoderComponent)}
	if slices.Contains(s.targets, pair) || v.Service == nil || v.Service.UID == "" {
		return
	}
	for _, side := range pairingSides {
		ir := v.Replicas[side]
		if pair.hash(side) == "" || p.old[side][pair.hash(side)] || ir == nil || ir.Spec.Component != side ||
			!metav1.IsControlledBy(ir, v.Service) || !coordination.StatusObservedTemplates(ir) ||
			ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] != strconv.FormatInt(v.Service.Generation, 10) {
			return
		}
	}
	s.targets = append(s.targets, pair)
}

// A pod whose replacement revision has no known request cannot establish a per-version measurement.
func (s *twinVersionSamples) knowsPodVersions(p *twoSidesPicture) bool {
	for _, side := range pairingSides {
		for _, instance := range p.pods[side] {
			for hash := range instance.pods {
				if !p.old[side][hash] && !slices.ContainsFunc(s.targets, func(t versionTargets) bool { return t.hash(side) == hash }) {
					return false
				}
			}
		}
	}
	return len(s.targets) > 0
}

func (r *versionRatio) startsFor(pair versionTargets) *versionStarts {
	for _, starts := range r.starts {
		if starts.target == pair {
			return starts
		}
	}
	starts := &versionStarts{target: pair}
	r.starts = append(r.starts, starts)
	return starts
}

func (r *versionRatio) readCounts(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture, sample returnSample) []twoSidesFinding {
	pairs := []versionTargets{{}}
	s := w.twinVersion
	if s != nil {
		pairs = s.targets
		s.observeAllPushes(&r.allPushes, w, p, r.rollback.protocol != "")
		if !s.knowsPodVersions(p) {
			s.missed = true
		}
	}
	var findings []twoSidesFinding
	var onePast bool
	var oldLimits sideCounts
	current := versionTargets{targetOf(view, v1beta1.EngineComponent), targetOf(view, v1beta1.DecoderComponent)}
	for _, pair := range pairs {
		scoped := *p
		scoped.target = pair
		starts := r.startsFor(pair)
		found, first := starts.read(w, view, &scoped, r.rollback.protocol != "")
		findings = append(findings, found...)
		onePast = onePast || first
		if s != nil && pair == current {
			oldLimits = s.oldLimits
		}
	}
	oldTolerance := p.originalServingLine(p.group.tolerance)
	oldOne := p.originalServingLine(nil)
	tolerant := r.byTolerance.readOld(w, p, oldTolerance, p.group.tolerance, pastItsAllowance, sample)
	fixed := r.byOneInstance.readOld(w, p, oldOne, nil, pastOneInstance, sample)
	if tolerant != nil {
		findings = append(findings, *tolerant)
	} else if fixed != nil {
		findings = append(findings, *fixed)
	}
	if s == nil {
		return findings
	}
	old := oldOne
	if s.keepRatio {
		old = oldTolerance
	} else if s.ownSteps {
		// The current request's completed batches determine how many original servers may drain.
		old = versionAgainstAllowances(oldOne.version, oldOne.fleet, sideCounts{max(1, oldLimits.prefill), max(1, oldLimits.decode)})
		if r.byOwnStep.readOld(w, p, old, nil, pastOneInstance, sample) != nil {
			s.confirmed = true
		}
	}
	if w.passPictures && r.oldRatioMayFailOnCluster(w, p, old, sample) {
		s.missed = true
	}
	s.sample(p, old, onePast)
	return findings
}

// observeAllPushes counts each instance once across all revisions pushed since the rollout began.
func (s *twinVersionSamples) observeAllPushes(starts *versionStarts, w *twoSidesWatch, p *twoSidesPicture, returning bool) {
	findings, _, _ := starts.count(w, p, returning)
	for _, f := range findings {
		if !f.alone {
			f.tick, f.reading = p.tick, readingVersionRatio
			f.detail += w.moment(p.tick, p.now)
			s.allPushFindings = append(s.allPushFindings, f)
		}
	}
}

func (s *versionStarts) count(w *twoSidesWatch, p *twoSidesPicture, returning bool) ([]twoSidesFinding, aheadOfTheLine, aheadOfTheLine) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	counts := sideCounts{p.versionCount(eng, versionNew), p.versionCount(dec, versionNew)}
	fleet := sideCounts{p.desired[eng], p.desired[dec]}
	percentage := versionAgainstTheLine(counts, fleet, p.group.tolerance)
	fixed := versionAgainstTheLine(counts, fleet, nil)
	alone := s.tolerance.followTheNew(w, p, percentage, pastItsAllowance, returning)
	s.one.followTheNew(w, p, fixed, pastOneInstance, returning)
	var findings []twoSidesFinding
	if alone != nil {
		findings = append(findings, *alone)
	}
	switch {
	case w.stoodForTicks(newVersionSustainTicks, s.tolerance.newTicks, s.tolerance.newSince, p.at):
		findings = append(findings, s.finding(w, p, percentage, pastItsAllowance, s.tolerance.newSince))
	case w.stoodForTicks(newVersionSustainTicks, s.one.newTicks, s.one.newSince, p.at):
		findings = append(findings, s.finding(w, p, fixed, pastOneInstance, s.one.newSince))
	}
	return findings, percentage, fixed
}

func (s *versionStarts) read(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture, returning bool) ([]twoSidesFinding, bool) {
	findings, percentage, fixed := s.count(w, p, returning)
	twin := w.twinVersion
	if twin == nil {
		return findings, false
	}
	measured, ticks := fixed, s.one.newTicks
	if twin.keepRatio {
		measured, ticks = percentage, s.tolerance.newTicks
	} else if twin.ownSteps {
		twin.readSteps(w, view, p)
		measured.inStep = twin.startedInStep
		s.step.followTheNew(w, p, measured, pastOneInstance, returning)
		ticks = s.step.newTicks
		twin.confirmed = twin.confirmed || w.stoodForTicks(newVersionSustainTicks, ticks, s.step.newSince, p.at)
	}
	twin.new.observe(p, versionNew, measured)
	return findings, ticks == 1
}

func (s *versionStarts) finding(w *twoSidesWatch, p *twoSidesPicture, line aheadOfTheLine, rule string, since time.Duration) twoSidesFinding {
	detail := fmt.Sprintf("%s. The one-instance allowance has been exceeded for %d consecutive samples. The group allowance of %d has been exceeded for %d consecutive samples.",
		line.words(versionNew, "started"), s.one.newTicks, allowanceOf(p.group.tolerance, line.fleet.of(line.side)), s.tolerance.newTicks)
	if p.target != (versionTargets{}) {
		detail += fmt.Sprintf(" The requested revisions are %s for prefill and %s for decode.", p.target.prefill, p.target.decode)
	}
	kind := aheadKinds[rule]
	if rule == pastOneInstance && versionAgainstTheLine(line.version, line.fleet, p.group.tolerance).past() {
		kind = kindAheadPastTheTolerance
	}
	return twoSidesFinding{
		side: line.side, class: versionRatioClass(rule, versionNew, line.side),
		kind: w.kindOf(p, versionNew, since, false, kind), picture: line.picture(), detail: detail,
	}
}

// A short return inside the ratio ends the measured stretch. A five-second poll can still
// count the next excursion with the first until a pod starts or the recovery lasts a full window.
func (r *versionRatio) oldRatioMayFailOnCluster(w *twoSidesWatch, p *twoSidesPicture, serving aheadOfTheLine, sample returnSample) bool {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	within := r.clusterOld.old.back
	window := max(w.startWindow(eng), w.startWindow(dec))
	if serving.past() && within != nil && p.recentEvent(p.rollEvent(eng, dec))-*within >= window {
		r.clusterOld.old = startWait{}
	}
	rule := pastOneInstance
	var tolerance *int32
	if w.twinVersion.keepRatio {
		tolerance, rule = p.group.tolerance, pastItsAllowance
	}
	return r.clusterOld.readOldStretch(w, p, serving, tolerance, rule, sample, false) != nil
}

// A version's ratio follows the batch that opened before the fault. The partner reading uses the pods in rotation.
func (p *twoSidesPicture) versionCount(c v1beta1.ComponentType, version string) int32 {
	var count int32
	if version == versionNew {
		count = p.started(c)
	} else {
		count = p.inRotation(c, version)
	}
	for key, alreadyStarted := range p.originalPlaces {
		if key.side != c {
			continue
		}
		if version == versionNew && !alreadyStarted && p.hasPodsOf(c, key.index, versionNew) {
			count--
		}
		if version == versionOld && p.servingHash(c, key.index, versionOld) == "" {
			count++
		}
	}
	return count
}
