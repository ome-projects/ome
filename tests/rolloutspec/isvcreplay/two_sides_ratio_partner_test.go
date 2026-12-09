package isvcreplay_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/ome/pkg/constants"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// Reading T, no side of a version without the other.
//
// A service runs 8 prefill and 2 decode pods and rolls both to version 2.
// Both decode pods have moved, and 4 prefill pods still serve version 1.
// Those 4 pods hand their work to a decode pod of their own version, and
// none is left: the old version is stranded.
//
// The reading counts this on the same ticks as the ratio inside each
// version: once a push rolls both sides under one rollout group that paces
// them together. A deleted Instance counts on its last serving version until
// it serves again or another version appears. The reading continues while
// a side's status holds the push.
//
// The new version gets its missing partner's startup window. The old version gets the slower side's window.
// A pod's Ready time dates its arrival. Two overdue samples with a Ready partner outside rotation fail.
//
// One limit of the lane. A walk may stage no start for the missing side. A
// finding on such a walk records that the side's real start time was
// unavailable.

// strandedPartner is reading T over one walk: per version, the side that
// stands alone and since when.
type strandedPartner struct {
	alone map[string]*strandedSide
}

// Each version remembers when one side began serving alone and when its missing partner first became Ready.
type strandedSide struct {
	side         v1beta1.ComponentType
	since        time.Duration
	have         int32
	readySince   *time.Duration
	overdue      int
	overdueSince time.Duration
}

// overduePartnerTicks is how many ticks in a row a partner stands Ready and
// out of rotation before reading T fails it: one tick of lag between a pod
// turning Ready and its endpoint is the read's own.
const overduePartnerTicks = 2

func init() {
	twoSidesReadings[readingStrandedPartner] = func() twoSidesReading { return &strandedPartner{alone: map[string]*strandedSide{}} }
	declareTwoSides(readingStrandedPartner, "strandedPartner.read",
		"counts each version's prefill and decode Instances in rotation on every tick while one group rolls both sides. The new version may stand alone for the missing side's start window. The old version gets the longer window of the two sides.",
		strandedPartnerRefusesABrokenStretch)
}

// strandedClass names a finding of reading T by version and by the side
// that stands alone.
func strandedClass(version string, alone v1beta1.ComponentType) string {
	return fmt.Sprintf("%s/side-without-the-other[%s,%s]", invariantPartner, version, sideWords[alone])
}

// aloneSide returns the side of a version that is in rotation while the
// other side is not, and false when both are or neither is.
func aloneSide(serving sideCounts) (v1beta1.ComponentType, bool) {
	switch {
	case serving.prefill > 0 && serving.decode == 0:
		return v1beta1.EngineComponent, true
	case serving.decode > 0 && serving.prefill == 0:
		return v1beta1.DecoderComponent, true
	}
	return "", false
}

// strandedKind names what the walk does around a finding of reading T. A
// pause comes first. Then come the two kinds only this reading has: the
// side the version lacks has Ready pods the walk has not listed yet, or the
// walk stages no start for that side.
func strandedKind(w *twoSidesWatch, p *twoSidesPicture, version string, missing v1beta1.ComponentType, since time.Duration) string {
	kind := w.kindOf(p, version, since, true, kindFirstSideAlone)
	switch {
	case kind == kindPaused:
		return kind
	case p.readyNotListed(missing, version):
		return kindPartnerNotListed
	case !w.stagesStart[missing]:
		return kindNoStartStaged
	}
	return kind
}

// strandedWindow gives the old pods time for their replacements to serve.
// The new version needs its missing partner to start.
func strandedWindow(w *twoSidesWatch, version string, missing v1beta1.ComponentType) (time.Duration, string) {
	window := w.startWindow(missing)
	if version == versionOld {
		window = max(window, w.startWindow(pairingPeerOf(missing)))
		return window, fmt.Sprintf("the longer start window of %s for the two sides. Check whether a replacement %s pod is Ready and serving.",
			window, sideWords[pairingPeerOf(missing)])
	}
	return window, fmt.Sprintf("the %s start window of the %s side. Check whether a new %s pod is Ready and serving.",
		window, sideWords[missing], sideWords[missing])
}

// read is reading T on one tick.
func (r *strandedPartner) read(w *twoSidesWatch, _ replay.TickView, p *twoSidesPicture) ([]twoSidesFinding, readState) {
	if p.versions != readTheTick {
		r.alone = map[string]*strandedSide{}
		return nil, p.versions
	}
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	var findings []twoSidesFinding
	for _, version := range []string{versionOld, versionNew} {
		serving := sideCounts{prefill: p.inRotation(eng, version), decode: p.inRotation(dec, version)}
		alone, stranded := aloneSide(serving)
		wait := r.alone[version]
		if !stranded || wait == nil || wait.side != alone {
			if wait != nil {
				findings = append(findings, r.closeWait(w, p, version, wait)...)
			}
			delete(r.alone, version)
			if stranded {
				since := p.recentEvent(p.rollEvent(pairingPeerOf(alone)))
				if version == versionNew {
					since = p.recentEvent(p.times[alone].lastReady)
				}
				wait = &strandedSide{side: alone, since: since}
				r.alone[version] = wait
			} else {
				continue
			}
		}
		wait.have = serving.of(alone)
		findings = append(findings, r.standing(w, p, version, wait, serving)...)
	}
	return findings, readTheTick
}

// The first Ready or the pod's departure dates the end of the wait, even between samples.
func (r *strandedPartner) closeWait(w *twoSidesWatch, p *twoSidesPicture, version string, wait *strandedSide) []twoSidesFinding {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	missing := pairingPeerOf(wait.side)
	window, windowWords := strandedWindow(w, version, missing)
	came := p.recentEvent(p.rollEvent(wait.side))
	if version == versionNew && p.readyOf(missing, version) > 0 {
		came = p.timeOf(p.times[missing].firstReady)
	}
	if wait.readySince != nil {
		came = *wait.readySince
	}
	if came-wait.since <= window {
		return nil
	}
	serving := sideCounts{}
	if wait.side == eng {
		serving.prefill = wait.have
	} else {
		serving.decode = wait.have
	}
	late := ""
	if wait.readySince != nil {
		late = fmt.Sprintf(": its first %s turned Ready %s after the %s side came up", sideWords[missing], came-wait.since, sideWords[wait.side])
	}
	return []twoSidesFinding{{
		side: wait.side, class: strandedClass(version, wait.side), kind: strandedKind(w, p, version, missing, wait.since),
		picture: fmt.Sprintf("%d:%d of %d:%d", serving.prefill, serving.decode, p.desired[eng], p.desired[dec]),
		detail: fmt.Sprintf("the %s version stood with %d %s Instance(s) in rotation and no %s of its own for %s%s, past %s",
			version, wait.have, sideWords[wait.side], sideWords[missing], came-wait.since, late, windowWords),
	}}
}

// A late first Ready fails immediately. An already Ready pod gets one sample to enter rotation.
func (r *strandedPartner) standing(w *twoSidesWatch, p *twoSidesPicture, version string, wait *strandedSide, serving sideCounts) []twoSidesFinding {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	missing := pairingPeerOf(wait.side)
	stood := p.at - wait.since
	window, windowWords := strandedWindow(w, version, missing)
	readyNow := version == versionNew && p.readyOf(missing, version) > 0
	if readyNow && wait.readySince == nil {
		at := p.timeOf(p.times[missing].firstReady)
		wait.readySince = &at
	}
	late := time.Duration(-1)
	if wait.readySince != nil {
		late = *wait.readySince - wait.since
	}
	words := func(why string) []twoSidesFinding {
		return []twoSidesFinding{{
			side: wait.side, class: strandedClass(version, wait.side), kind: strandedKind(w, p, version, missing, wait.since),
			picture: fmt.Sprintf("%d:%d of %d:%d", serving.prefill, serving.decode, p.desired[eng], p.desired[dec]),
			detail: fmt.Sprintf("the %s version has %d %s Instance(s) in rotation and no %s of its own for %s%s",
				version, wait.have, sideWords[wait.side], sideWords[missing], stood, why),
		}}
	}
	switch {
	case late > window:
		return words(fmt.Sprintf(": its first %s turned Ready %s after the %s side came up, past %s", sideWords[missing], late, sideWords[wait.side], windowWords))
	case !readyNow:
		wait.overdue = 0
		if stood <= window {
			return nil
		}
		return words(fmt.Sprintf(", past %s", windowWords))
	case p.at-*wait.readySince <= clusterSample:
		wait.overdue = 0
		return nil
	default:
		if wait.overdue++; wait.overdue == 1 {
			wait.overdueSince = p.at
		}
		if !w.stoodForTicks(overduePartnerTicks, wait.overdue, wait.overdueSince, p.at) {
			return nil
		}
		return words(fmt.Sprintf(": its first %s turned Ready %s ago and still has no serving Instance in rotation", sideWords[missing], p.at-*wait.readySince))
	}
}

// ticksPastTheDecodeWindow is how many ticks in a row a version must stand
// without decode before reading T fails it on a walk: the decode side's
// start window in samples, and two more.
func ticksPastTheDecodeWindow(first *twoSidesWatch) int {
	return int(first.startWindow(v1beta1.DecoderComponent)/clusterSample) + 2
}

// strandedPartnerRefusesABrokenStretch is the control of the declaration.
// It leaves version 2 without decode for longer than the decode side's
// start window in the middle of a roll, and returns the findings reading T
// makes on the last of those ticks.
func strandedPartnerRefusesABrokenStretch(t *testing.T) []string {
	_, broken, findings := firstWalkBroken(t, readingStrandedPartner, ticksPastTheDecodeWindow, prefillServingAlone)
	if broken == nil {
		return nil
	}
	return findingsOn(findings, broken[len(broken)-1])
}

// A version needs both partners in rotation. The controls exercise a missing decoder,
// a late arrival and a Ready decoder that its Service has yet to list.
func TestStrandedPartnerControls(t *testing.T) {
	loadScenarios(t)
	t.Run("the arithmetic names the side that stands alone", strandedArithmeticControl)
	t.Run("a version left without decode in the middle of a roll is found past the start window", strandedMidRollControl)
	t.Run("a partner that joins past the configured window is found", strandedSlowJoinControl)
	t.Run("a Ready partner out of rotation is found on its second overdue tick", strandedUnlistedControl)
	t.Run("a partner that joins inside the configured window passes", strandedInsideWindowControl)
}

// Eleven samples span 50 seconds, long enough to exceed the default 45-second start window.
const slowJoinTicks = 11

// A staged decoder start of at least 25 seconds lets this control check whether
// the 50-second partner wait uses the delay declared by the pod.
func stagesSlowDecode(s *replay.Scenario) bool {
	return walkStartTimes(s)[v1beta1.DecoderComponent] >= 25*time.Second
}

// prefillServingWhileDecodeOut breaks a tick for reading T: every prefill
// Instance with a pod serves version 2, and decode keeps only its old pods.
func prefillServingWhileDecodeOut(w *twoSidesWatch, view replay.TickView) replay.TickView {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pods := map[v1beta1.ComponentType][]*corev1.Pod{}
	for c, ps := range view.Pods {
		pods[c] = ps
	}
	pods[eng] = nil
	seen := map[int32]bool{}
	for _, pod := range view.Pods[eng] {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || seen[index] {
			continue
		}
		seen[index] = true
		serving := pod.DeepCopy()
		serving.Labels[query.LabelRevisionHash] = targetOf(view, eng)
		markServing(serving)
		pods[eng] = append(pods[eng], serving)
	}
	pods[dec] = nil
	for _, pod := range view.Pods[dec] {
		if w.old[dec][pod.Labels[query.LabelRevisionHash]] {
			pods[dec] = append(pods[dec], pod)
		}
	}
	view.Pods = pods
	return view
}

// The missing decoder gets its declared window even on a walk that stages a slower start.
func strandedSlowJoinControl(t *testing.T) {
	walk, broken, findings := firstSlowWalkBroken(t, readingStrandedPartner, stagesSlowDecode, slowJoinTicks, prefillServingWhileDecodeOut)
	if broken == nil {
		t.Fatalf("%s counts reading T every tick on no walk with a slow decode start and a stretch of %d ticks to break", twoSidesWalksFileName, slowJoinTicks)
	}
	first, last := broken[0], broken[len(broken)-1]
	if early := findingsOn(findings, first); len(early) > 0 {
		t.Errorf("%s: a finding names tick %d, the first tick version 2 stood without decode: %v", walk, first, early)
	}
	held := false
	for _, f := range findingsOn(findings, last) {
		held = held || strings.Contains(f, "["+versionNew+",")
	}
	if !held {
		t.Fatalf("%s: version 2 stood without decode on ticks %d to %d, and no finding of it names tick %d", walk, first, last, last)
	}
	t.Logf("%s: ticks %d to %d broken, found on tick %d", walk, first, last, last)
}

// markServing makes a pod Ready behind the serving gate.
func markServing(pod *corev1.Pod) {
	set := func(condType corev1.PodConditionType) {
		for i := range pod.Status.Conditions {
			if pod.Status.Conditions[i].Type == condType {
				pod.Status.Conditions[i].Status = corev1.ConditionTrue
				return
			}
		}
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: condType, Status: corev1.ConditionTrue})
	}
	set(corev1.PodReady)
	set(corev1.PodConditionType(query.ServingConditionType))
}

// decodeReadyUnlisted breaks a tick for reading T: every prefill Instance
// serves version 2, and every decode Instance has a Ready pod of version 2
// with no Ready endpoint.
func decodeReadyUnlisted(w *twoSidesWatch, view replay.TickView) replay.TickView {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	broken := withOneSideServingAlone(w, view, eng)
	target := targetOf(view, dec)
	pods := map[v1beta1.ComponentType][]*corev1.Pod{}
	for c, ps := range broken.Pods {
		pods[c] = ps
	}
	pods[dec] = nil
	seen := map[int32]bool{}
	for _, pod := range view.Pods[dec] {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || seen[index] {
			continue
		}
		seen[index] = true
		unlisted := pod.DeepCopy()
		unlisted.Labels[query.LabelRevisionHash] = target
		markServing(unlisted)
		pods[dec] = append(pods[dec], unlisted)

	}
	broken.Pods = pods
	setControlEndpoints(&broken, false)
	return broken
}

// The endpoint controller has processed this sample. The control chooses whether it lists decode.
func setControlEndpoints(view *replay.TickView, decodeListed bool) {
	view.Services, view.EndpointSlices = nil, nil
	for _, c := range pairingSides {
		if len(view.Pods[c]) == 0 {
			continue
		}
		pod := view.Pods[c][0]
		name := string(c)
		svc := corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: name},
			Spec: corev1.ServiceSpec{Selector: map[string]string{query.LabelRevisionHash: targetOf(*view, c), constants.OMEComponentLabel: name}}}
		slice := discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace,
			Labels:      map[string]string{discoveryv1.LabelServiceName: name},
			Annotations: map[string]string{corev1.EndpointsLastChangeTriggerTime: view.Now.Format(time.RFC3339Nano)}}}
		if c == v1beta1.EngineComponent || decodeListed {
			for _, p := range view.Pods[c] {
				slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{TargetRef: &corev1.ObjectReference{UID: p.UID}})
			}
		}
		view.Services = append(view.Services, svc)
		view.EndpointSlices = append(view.EndpointSlices, slice)
	}
}

// On five-second samples the missing endpoint fails after 15 seconds, with no finding at the start.
func strandedUnlistedControl(t *testing.T) {
	walk, broken, findings := firstWalkBroken(t, readingStrandedPartner, ticksInARow(4), decodeReadyUnlisted)
	if broken == nil {
		t.Fatalf("%s counts reading T every tick on no walk with four ticks in a row to break", twoSidesWalksFileName)
	}
	first, last := broken[0], broken[len(broken)-1]
	if early := findingsOn(findings, first); len(early) > 0 {
		t.Errorf("%s: a finding names tick %d, the first tick decode stood Ready and out of rotation: %v", walk, first, early)
	}
	named := findingsOn(findings, last)
	if len(named) == 0 {
		t.Fatalf("%s: decode stood Ready and out of rotation on ticks %d to %d, and no finding names tick %d", walk, first, last, last)
	}
	held := false
	for _, f := range named {
		held = held || strings.Contains(f, "["+versionNew+",")
	}
	if !held {
		t.Fatalf("%s: tick %d names %v, want a finding of the new version left without its partner", walk, last, named)
	}
	t.Logf("%s: ticks %d to %d broken, found on tick %d: %s", walk, first, last, last, named[0])
}

// A decoder that joins inside its window leaves no partner finding.
func strandedInsideWindowControl(t *testing.T) {
	walk, broken, findings := firstWalkBroken(t, readingStrandedPartner, ticksInARow(7), prefillServingAlone)
	if broken == nil {
		t.Fatalf("%s counts reading T every tick on no walk with seven ticks in a row to break", twoSidesWalksFileName)
	}
	if named := findingsOn(findings, broken...); len(named) > 0 {
		t.Errorf("%s: version 2 stood without decode for seven ticks, inside its window, and findings name %v", walk, named)
	}
	t.Logf("%s: ticks %d to %d broken, no finding", walk, broken[0], broken[len(broken)-1])
}

func TestOnlyTheOldVersionWaitsForTheSlowerSide(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	w := &twoSidesWatch{
		configuredStart: map[v1beta1.ComponentType]time.Duration{eng: 60 * time.Second, dec: 15 * time.Second},
		stagesStart:     map[v1beta1.ComponentType]bool{eng: true, dec: true},
	}
	for _, tc := range []struct {
		alone, paired string
		limit         time.Duration
		words         string
	}{
		{versionOld, versionNew, 90 * time.Second, "longer start window of 1m30s for the two sides. Check whether a replacement prefill pod is Ready and serving."},
		{versionNew, versionOld, 45 * time.Second, "45s start window of the decode side. Check whether a new decode pod is Ready and serving."},
	} {
		p := &twoSidesPicture{
			versions: readTheTick, desired: map[v1beta1.ComponentType]int32{eng: 12, dec: 8},
			old:  map[v1beta1.ComponentType]map[string]bool{eng: {versionOld: true}, dec: {versionOld: true}},
			pods: map[v1beta1.ComponentType]map[int32]*instancePods{},
		}
		for side, n := range p.desired {
			p.pods[side] = map[int32]*instancePods{}
			for i := range n {
				version := tc.paired
				if side == eng && i == 0 {
					version = tc.alone
				}
				count := map[string]int{version: 1}
				p.pods[side][i] = &instancePods{pods: count, ready: count, serving: count}
			}
		}
		reader := twoSidesReadings[readingStrandedPartner]()
		for _, seconds := range []time.Duration{0, 45, 46, 65, 90, 95} {
			p.at = seconds * time.Second
			found, state := reader.read(w, replay.TickView{}, p)
			if state != readTheTick || (p.at <= tc.limit && len(found) != 0) {
				t.Fatalf("%s version at %s: found %v, want a clean reading through %s", tc.alone, p.at, found, tc.limit)
			}
			if p.at > tc.limit && (len(found) != 1 || found[0].class != strandedClass(tc.alone, eng) || !strings.Contains(found[0].detail, tc.words)) {
				t.Fatalf("%s version at %s: found %v, want one stranded prefill past the %s", tc.alone, p.at, found, tc.words)
			}
		}
	}
}

// strandedClosePicture is one tick of 12 prefill serving the new version
// while decode joins it: serving and Ready as told. The old version serves
// nowhere.
func strandedClosePicture(at time.Duration, decodeServing, decodeReady bool) *twoSidesPicture {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	p := &twoSidesPicture{
		versions: readTheTick, at: at, desired: map[v1beta1.ComponentType]int32{eng: 12, dec: 8},
		old:  map[v1beta1.ComponentType]map[string]bool{eng: {"v1": true}, dec: {"v1": true}},
		pods: map[v1beta1.ComponentType]map[int32]*instancePods{eng: {}, dec: {}},
	}
	for i := range int32(12) {
		p.pods[eng][i] = &instancePods{pods: map[string]int{"v2": 1}, ready: map[string]int{"v2": 1}, serving: map[string]int{"v2": 1}}
	}
	for i := range int32(8) {
		ready, serving := map[string]int{}, map[string]int{}
		if decodeReady {
			ready = map[string]int{"v2": 1}
		}
		if decodeServing {
			serving = map[string]int{"v2": 1}
		}
		p.pods[dec][i] = &instancePods{pods: map[string]int{"v2": 1}, ready: ready, serving: serving}
	}
	return p
}

// A decoder with a 40-second startup gets 70 seconds, including the sample when it joins.
func TestStrandedPartnerReadsTheWaitAtClose(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	for _, tc := range []struct {
		name        string
		join, ready time.Duration
		wantFinding bool
	}{
		{"a partner that joins past its window fails at close", 75 * time.Second, 75 * time.Second, true},
		{"a partner that joins inside its window passes", 65 * time.Second, 65 * time.Second, false},
		{"a partner Ready inside its window passes when it serves", 65 * time.Second, 60 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &twoSidesWatch{
				configuredStart: map[v1beta1.ComponentType]time.Duration{eng: 15 * time.Second, dec: 40 * time.Second},
				stagesStart:     map[v1beta1.ComponentType]bool{eng: true, dec: true},
			}
			reader := twoSidesReadings[readingStrandedPartner]()
			for at := time.Duration(0); at < tc.join; at += clusterSample {
				p := strandedClosePicture(at, false, at >= tc.ready)
				if found, _ := reader.read(w, replay.TickView{}, p); len(found) != 0 {
					t.Fatalf("at %s, before decode joins: found %v, want a clean reading", at, found)
				}
			}
			found, _ := reader.read(w, replay.TickView{}, strandedClosePicture(tc.join, true, true))
			if tc.wantFinding && (len(found) != 1 || found[0].class != strandedClass(versionNew, eng) ||
				!strings.Contains(found[0].detail, "past the 1m10s start window of the decode side")) {
				t.Fatalf("at %s, decode joins: found %v, want one late partner past its window", tc.join, found)
			}
			if !tc.wantFinding && len(found) != 0 {
				t.Fatalf("at %s, decode joins: found %v, want a clean reading", tc.join, found)
			}
		})
	}
}

// strandedArithmeticControl holds the side that stands alone to four
// pictures of a version's Instances in rotation.
func strandedArithmeticControl(t *testing.T) {
	for _, picture := range []struct {
		serving  sideCounts
		alone    v1beta1.ComponentType
		stranded bool
	}{
		{sideCounts{4, 0}, v1beta1.EngineComponent, true},
		{sideCounts{0, 2}, v1beta1.DecoderComponent, true},
		{sideCounts{4, 1}, "", false},
		{sideCounts{0, 0}, "", false},
	} {
		if alone, stranded := aloneSide(picture.serving); alone != picture.alone || stranded != picture.stranded {
			t.Errorf("%d prefill and %d decode in rotation: alone=%q stranded=%v, want %q, %v",
				picture.serving.prefill, picture.serving.decode, alone, stranded, picture.alone, picture.stranded)
		}
	}
}

// strandedMidRollControl breaks a stretch in the middle of a roll on a walk
// the file counts every tick: every prefill Instance serves version 2 and
// no decode Instance does. The last broken tick must carry a finding, and
// the first none: the version may stand one-sided for a start window.
func strandedMidRollControl(t *testing.T) {
	walk, broken, findings := firstWalkBroken(t, readingStrandedPartner, ticksPastTheDecodeWindow, prefillServingAlone)
	if broken == nil {
		t.Fatalf("%s counts reading T every tick on no walk with a stretch longer than a start window to break", twoSidesWalksFileName)
	}
	first, last := broken[0], broken[len(broken)-1]
	if early := findingsOn(findings, first); len(early) > 0 {
		t.Errorf("%s: a finding names tick %d, the first tick version 2 stood without decode: %v", walk, first, early)
	}
	named := findingsOn(findings, last)
	if len(named) == 0 {
		t.Fatalf("%s: version 2 stood without decode on ticks %d to %d, and no finding names tick %d", walk, first, last, last)
	}
	t.Logf("%s: ticks %d to %d broken, found on tick %d: %s", walk, first, last, last, named[0])
}

// A pass sees the two pods, the kubelet's Ready times and the last endpoint update.
func partnerView(start time.Time, sample, engineReady, decodeReady int, listed bool) replay.TickView {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	v := replay.TickView{Tick: sample + 1, Now: start.Add(time.Duration(sample) * time.Second),
		Pods: map[v1beta1.ComponentType][]*corev1.Pod{}, Replicas: map[v1beta1.ComponentType]*v1beta1.InferenceReplica{}}
	for _, side := range []struct {
		c  v1beta1.ComponentType
		at int
	}{{eng, engineReady}, {dec, decodeReady}} {
		name := string(side.c)
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name), Labels: map[string]string{
			query.LabelRevisionHash: "v2", query.LabelInstanceIdx: "0", constants.OMEComponentLabel: name}}}
		p.Spec.Containers = []corev1.Container{{Env: []corev1.EnvVar{{Name: startDelayEnv, Value: "40"}}}}
		if side.at >= 0 {
			markServing(p)
			for i := range p.Status.Conditions {
				p.Status.Conditions[i].LastTransitionTime = metav1.NewTime(start.Add(time.Duration(side.at) * time.Second))
			}
		}
		ir := &v1beta1.InferenceReplica{}
		ir.Spec.Replicas = ptr.To(int32(1))
		ir.Status.CurrentRevision, ir.Status.UpdateRevision = "test-v1", "test-v2"
		v.Pods[side.c], v.Replicas[side.c] = []*corev1.Pod{p}, ir

	}
	setControlEndpoints(&v, listed)
	return v
}

func partnerWatch() *twoSidesWatch {
	w := newTwoSidesWatch(nil)
	w.open, w.coupled = true, true
	for _, c := range pairingSides {
		w.old[c] = map[string]bool{"v1": true}
	}
	return w
}

func TestPartnerReadsReadyThroughTheRoutedService(t *testing.T) {
	start := time.Unix(1000, 0)
	for _, tc := range []struct {
		name            string
		processed, gate bool
		first           int
	}{
		{"the endpoint writer has seen the Ready pod", true, true, 15},
		{"the endpoint writer still has the earlier view", false, true, -1},
		{"the kubelet still reports Ready after the serving gate closes", true, false, 15},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := partnerWatch()
			for _, s := range []int{0, 5, 10, 15, 20} {
				v := partnerView(start, s, 0, 0, false)
				if !tc.processed {
					v.EndpointSlices[1].Annotations[corev1.EndpointsLastChangeTriggerTime] = start.Add(-time.Second).Format(time.RFC3339Nano)
				}
				if !tc.gate {
					v.Pods[v1beta1.DecoderComponent][0].Status.Conditions[1].Status = corev1.ConditionFalse
				}
				w.observe(v)
				bad := len(w.result(readingStrandedPartner).findings) > 0
				if bad != (tc.first >= 0 && s >= tc.first) {
					t.Fatalf("at %ds the reader reports a missing decode partner=%t, first wanted at %ds", s, bad, tc.first)
				}
			}
		})
	}
}

func TestPartnerUsesThePodTimeOnTheLastPass(t *testing.T) {
	for _, tc := range []struct {
		ready int
		fails bool
	}{{69, false}, {70, false}, {71, true}, {75, true}} {
		t.Run(fmt.Sprintf("decode-ready-at-%ds", tc.ready), func(t *testing.T) {
			start := time.Unix(1000, 0)
			w := partnerWatch()
			w.observe(partnerView(start, 0, 0, -1, false))
			w.observe(partnerView(start, 60, 0, -1, false))
			w.observe(partnerView(start, 80, 0, tc.ready, true))
			found := w.result(readingStrandedPartner).findings
			if (len(found) > 0) != tc.fails || (len(found) > 0 && found[0].class != strandedClass(versionNew, v1beta1.EngineComponent)) {
				t.Fatalf("decode became Ready at %ds and both sides served at the 80s sample: found %v", tc.ready, found)
			}
		})
	}
}

func TestPartnerTimesTheOpeningFromTheServingPod(t *testing.T) {
	start := time.Unix(1000, 0)
	w := partnerWatch()
	for _, v := range []replay.TickView{
		partnerView(start, 0, -1, -1, false),
		partnerView(start, 40, 5, -1, false),
		partnerView(start, 80, 5, -1, false),
	} {
		w.observe(v)
	}
	if got := w.result(readingStrandedPartner).findings; len(got) != 1 || got[0].tick != 81 {
		t.Errorf("prefill became Ready at 5s and still lacks decode at 80s: found %v", got)
	}
}

func TestPartnerNeedsTheWholeInstanceInRotation(t *testing.T) {
	start := time.Unix(1000, 0)
	w := partnerWatch()
	for _, s := range []int{0, 5, 10, 15} {
		v := partnerView(start, s, 0, 0, true)
		ir := v.Replicas[v1beta1.DecoderComponent]
		ir.Spec.Runners = []v1beta1.Runner{{Name: v1beta1.RunnerNameLeader, Size: 1}, {Name: v1beta1.RunnerNameWorker, Size: 1}}
		w.observe(v)
	}
	if got := w.result(readingStrandedPartner).findings; len(got) != 1 {
		t.Errorf("one of two decode pods is present and listed for 15s: found %v", got)
	}
}

func TestPartnerReadsTheOpeningReadySample(t *testing.T) {
	w := newTwoSidesWatch(nil)
	reader := twoSidesReadings[readingStrandedPartner]()
	for _, s := range []int{0, 5, 10, 15} {
		p := strandedClosePicture(time.Duration(s)*time.Second, false, true)
		found, _ := reader.read(w, replay.TickView{}, p)
		if (len(found) != 0) != (s == 15) {
			t.Fatalf("decode was Ready from 0s: at %ds found %v", s, found)
		}
	}
}

func TestRepeatedReadyKeepsThePublishedEndpoint(t *testing.T) {
	dec := v1beta1.DecoderComponent
	event := replay.TimelineEvent{ID: "member.readyOnTarget", Args: replay.EventArgs{Component: string(dec), ListedAfter: "5s"}}
	s := &replay.Scenario{Timeline: []replay.Tick{{Tick: 2, Events: []replay.TimelineEvent{event}}, {Tick: 3, Events: []replay.TimelineEvent{event}}}}
	w := newTwoSidesWatch(s)
	start := time.Unix(1000, 0)
	for i, seconds := range []int{0, 5, 10} {
		ready := -1
		if i > 0 {
			ready = 5
		}
		v := partnerView(start, seconds, 0, ready, i == 2)
		v.Tick = i + 1
		p, ok := w.picture(v)
		if !ok {
			t.Fatal("both replicas must be visible")
		}
		w.followThePods(p, true)
		if got := p.inRotation(dec, versionNew); (got == 1) != (i == 2) {
			t.Fatalf("at %ds the Service lists decode=%t, reader counts %d", seconds, i == 2, got)
		}
	}
}

// A Ready partner has five seconds to join rotation. At one sample per second, its overdue stretch runs from 6s to 16s.
func TestReadyPartnerCountsSecondsOnPassPictures(t *testing.T) {
	w := newTwoSidesWatch(nil)
	w.passPictures = true
	reader := twoSidesReadings[readingStrandedPartner]()
	for seconds := range 17 {
		p := strandedClosePicture(time.Duration(seconds)*time.Second, false, true)
		found, _ := reader.read(w, replay.TickView{}, p)
		if (len(found) > 0) != (seconds == 16) {
			t.Fatalf("decode was Ready and out of rotation from 0s: at %ds found %v, want a finding only at 16s, ten seconds into the overdue stretch", seconds, found)
		}
	}
}
