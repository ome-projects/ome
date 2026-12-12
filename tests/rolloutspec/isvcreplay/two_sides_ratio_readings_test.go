package isvcreplay_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A service that runs a prefill side and a decode side rolls both at once.
// OME keeps promises about the two sides while they roll, and a reader that
// polls a live service every five seconds must see none broken. Example: 12
// prefill and 8 decode pods roll from version 1 to version 2, and no poll
// may show version 2 with 6 prefill pods beside 3 decode pods.
//
// The readings of the two_sides_ratio files count those promises on every
// tick of every walk that runs both sides. Each count comes from the pods
// of the tick: which Instance has a pod of which revision, and whether
// that pod serves. Each limit comes from the walk's own settings: the two
// counts the service asks for, the tolerance its rollout group names, and
// the group's budgets. A walk's file does not say how a side replaces a pod,
// or what budget the side names for itself. Reading N takes those two from
// the row the walk's own probe keeps for the walk.
//
// A pod serves when it is Ready, carries the serving gate, is not being
// deleted, and the walk lists it: a walk may list a pod in its routed
// Service some time after the pod turns Ready. An Instance is one numbered
// slot of a side. A revision that a side ran when the roll opened is the
// old version, and any other revision is the new version.

// A tick counts at least five seconds, the interval of the poll the readings
// model. A pod on a live cluster may take the longer of its declared startup
// and 15 seconds to start, plus 30 seconds for scheduling.
const clusterSample = 5 * time.Second

// Tick pictures count consecutive samples. Pass pictures measure elapsed time from the first sample outside the limit.
func (w *twoSidesWatch) stoodForTicks(ticks, pictures int, since, at time.Duration) bool {
	if w.passPictures {
		return pictures > 0 && at-since >= time.Duration(ticks)*clusterSample
	}
	return pictures >= ticks
}

// A pass finding includes its clock time because several passes can share a tick.
func (w *twoSidesWatch) moment(tick int, now time.Time) string {
	if !w.passPictures || w.epoch.IsZero() {
		return ""
	}
	return fmt.Sprintf(" (tick %d at t+%s)", tick, now.Sub(w.epoch))
}

const (
	versionOld = "old"
	versionNew = "new"
)

// instancePods is one Instance's pods on one tick: per revision, how many
// pods it has, how many of them are Ready behind the serving gate, and how
// many of those serve because the walk lists them.
type instancePods struct {
	pods, ready, serving map[string]int
}

// restsOn returns the one revision an Instance stands on with every pod
// serving, and false while the Instance is between two revisions or has a
// pod that does not serve.
func (i *instancePods) restsOn() (string, bool) {
	if len(i.pods) != 1 {
		return "", false
	}
	for hash, n := range i.pods {
		return hash, i.serving[hash] == n
	}
	return "", false
}

// twoSidesPicture is one tick as the readings count it.
type twoSidesPicture struct {
	target         versionTargets
	originalPlaces map[instanceKey]bool
	tick           int
	// at is the walk's time since its first tick.
	at            time.Duration
	now, previous time.Time
	times         map[v1beta1.ComponentType]sidePodTimes
	required      map[v1beta1.ComponentType]int
	finishing     bool
	// desired is the count the service asks for now, per Component.
	desired map[v1beta1.ComponentType]int32
	// pods lists each side's Instances with their pods.
	pods map[v1beta1.ComponentType]map[int32]*instancePods
	// loss keeps the version the deleted Instance last served.
	loss *stagedLoss
	// During a pod loss the readings count progress from the running revision each replica publishes.
	running map[v1beta1.ComponentType]map[int32]string
	// old is, per side, the revisions it ran when the roll opened.
	old map[v1beta1.ComponentType]map[string]bool
	// group is the rollout group that ties the two sides on this tick.
	group pairGroup
	// versions says whether the two readings of a version apply to the
	// tick.
	versions readState
	// userPartition reports a partition the operator set on either side.
	userPartition bool
	// pushHeld reports a side whose status holds the push after failed
	// attempts: the pods such a side started are attempts, not a picture
	// the engine chose.
	pushHeld bool
	// protocolChange reports serving pods on two different pairing
	// protocols.
	protocolChange bool
	// goesBack reports a side that rolls back to a revision it ran when the
	// roll opened. asksMore and asksFewer report a side of which the service
	// asks for more, or for fewer, Instances than when the roll opened.
	goesBack, asksMore, asksFewer bool
}

// versionOf says whether a revision is old or new for a side.
func (p *twoSidesPicture) versionOf(c v1beta1.ComponentType, hash string) string {
	if p.old[c][hash] {
		return versionOld
	}
	if p.target != (versionTargets{}) && hash != p.target.hash(c) {
		return ""
	}
	return versionNew
}

// inRotation counts a side's Instances that serve on a version: the
// Instance has a complete set of serving pods for that version. An Instance whose old pod still serves beside its serving
// replacement counts on both versions.
func (p *twoSidesPicture) inRotation(c v1beta1.ComponentType, version string) int32 {
	var n int32
	for index := range p.pods[c] {
		if p.instanceInRotation(c, index, version) {
			n++
		}
	}
	return n + p.takenCredit(c, version)
}

func (p *twoSidesPicture) instanceInRotation(c v1beta1.ComponentType, index int32, version string) bool {
	inst := p.pods[c][index]
	if inst == nil {
		return false
	}
	pods, serving := 0, 0
	for hash, count := range inst.pods {
		if p.versionOf(c, hash) == version {
			pods += count
			serving += inst.serving[hash]
		}
	}
	return pods >= max(1, p.required[c]) && serving == pods
}

// readyOf counts a side's Instances with a Ready pod of a version, listed
// or not. The kubelet's Ready condition can still hold while a serving gate closes.
func (p *twoSidesPicture) readyOf(c v1beta1.ComponentType, version string) int32 {
	var n int32
	for _, inst := range p.pods[c] {
		pods, ready := 0, 0
		for hash, has := range inst.pods {
			if p.versionOf(c, hash) == version {
				pods += has
				ready += inst.ready[hash]
			}
		}
		if pods > 0 && ready > 0 {
			n++
		}
	}
	return n
}

// Credit the last serving version while the lost Instance is absent from both cohorts.
func (p *twoSidesPicture) takenCredit(c v1beta1.ComponentType, version string) int32 {
	loss := p.loss
	if loss == nil || !loss.active(c, loss.key.index) || p.versionOf(c, loss.credit) != version {
		return 0
	}
	if version == versionNew && p.target != (versionTargets{}) {
		if inst := p.pods[c][loss.key.index]; inst != nil {
			for hash, n := range inst.pods {
				if n > 0 && hash != loss.credit {
					return 0
				}
			}
		}
	}
	other := versionNew
	if version == versionNew {
		other = versionOld
	}
	if p.servingHash(c, loss.key.index, version) != "" || p.hasPodsOf(c, loss.key.index, other) {
		return 0
	}
	return 1
}

func (p *twoSidesPicture) servingHash(c v1beta1.ComponentType, index int32, version string) string {
	inst := p.pods[c][index]
	if inst == nil {
		return ""
	}
	for hash, n := range inst.pods {
		if p.versionOf(c, hash) == version && n > 0 && inst.serving[hash] == n {
			return hash
		}
	}
	return ""
}

func (p *twoSidesPicture) rememberLossVersion() {
	loss := p.loss
	if loss == nil || loss.uid == "" {
		return
	}
	for _, version := range []string{versionOld, versionNew} {
		if hash := p.servingHash(loss.key.side, loss.key.index, version); hash != "" {
			loss.credit = hash
		}
	}
}

// hasPodsOf reports an Instance with a pod of a version.
func (p *twoSidesPicture) hasPodsOf(c v1beta1.ComponentType, index int32, version string) bool {
	inst := p.pods[c][index]
	if inst == nil {
		return false
	}
	for hash, has := range inst.pods {
		if has > 0 && p.versionOf(c, hash) == version {
			return true
		}
	}
	return false
}

// Across a staged deletion, count the running revisions each replica publishes.
// Other walks use the revision of the whole serving Instance.
func (p *twoSidesPicture) inRotationOn(c v1beta1.ComponentType, hash string, below int32) int32 {
	var n int32
	if p.running != nil {
		for index, revision := range p.running[c] {
			if index < below && revision == hash {
				n++
			}
		}
		return n
	}
	for index, inst := range p.pods[c] {
		if index < below && inst.pods[hash] > 0 && inst.serving[hash] == inst.pods[hash] {
			n++
		}
	}
	return n
}

// atRest reports a tick on which no pod of either side is starting or
// leaving: every Instance the service asks for stands on one revision with
// every pod serving.
func (p *twoSidesPicture) atRest() bool {
	for _, c := range pairingSides {
		if int32(len(p.pods[c])) < p.desired[c] {
			return false
		}
		for _, inst := range p.pods[c] {
			if _, rests := inst.restsOn(); !rests {
				return false
			}
		}
	}
	return true
}

// started counts a side's Instances that have a pod of the new version,
// serving or not. The engine's choice shows the moment it creates a pod,
// so a batch reads as one picture from its first pod.
func (p *twoSidesPicture) started(c v1beta1.ComponentType) int32 {
	var n int32
	for _, inst := range p.pods[c] {
		for hash := range inst.pods {
			if p.versionOf(c, hash) == versionNew {
				n++
				break
			}
		}
	}
	if loss := p.loss; p.takenCredit(c, versionNew) > 0 && !p.hasPodsOf(c, loss.key.index, versionNew) {
		n++
	}
	return n
}

// readyNotListed reports a side with a pod of a version that is Ready and
// that the walk has not listed yet.
func (p *twoSidesPicture) readyNotListed(c v1beta1.ComponentType, version string) bool {
	for _, inst := range p.pods[c] {
		for hash, ready := range inst.ready {
			if p.versionOf(c, hash) == version && ready > inst.serving[hash] {
				return true
			}
		}
	}
	return false
}

// words says the tick in one line: the new version's prefill and decode
// Instances started and serving, the old version's serving, the two counts
// the service asks for, and what the two readings of a version do with the
// tick.
func (p *twoSidesPicture) words() string {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	state := map[readState]string{nothingToRead: "not read", readTheTick: "read", asideAfterOwnFault: "aside after the walk's own fault"}[p.versions]
	if p.pushHeld {
		state += ", a side holds the push"
	}
	return fmt.Sprintf("tick %d at %s: new %d:%d started and %d:%d serving, old %d:%d serving, asked %d:%d, %s",
		p.tick, p.at, p.started(eng), p.started(dec), p.inRotation(eng, versionNew), p.inRotation(dec, versionNew),
		p.inRotation(eng, versionOld), p.inRotation(dec, versionOld), p.desired[eng], p.desired[dec], state)
}

// pairGroup is the rollout group that ties the two sides, as the operator
// wrote it.
type pairGroup struct {
	// coupled reports a group that paces the two sides together: a canary
	// group or a coordination group that lists both.
	coupled bool
	// sequential reports a group that orders the two sides one after the
	// other, so each version is one-sided by that order.
	sequential bool
	// canary reports a canary group that lists both sides.
	canary bool
	// lockstep reports a coordination group that keeps the ratio between
	// the two sides and names its tolerance.
	lockstep bool
	// tolerance is the percentage the group's ratio rule allows: the
	// group's own, else the operator's default.
	tolerance *int32
	// pacing carries the group's budgets as the engine resolves them.
	pacing v1beta1.CoordinationPacing
	// raw is the coordination group as the spec declares it, nil when no
	// coordination group lists both sides.
	raw *v1beta1.RolloutGroup
}

// listsBothSides reports a member list that names the prefill side and the
// decode side.
func listsBothSides(components []v1beta1.ComponentType) bool {
	listed := map[v1beta1.ComponentType]bool{}
	for _, c := range components {
		listed[c] = true
	}
	return listed[v1beta1.EngineComponent] && listed[v1beta1.DecoderComponent]
}

// listsEitherSide reports a member list that names the prefill side or the
// decode side.
func listsEitherSide(components []v1beta1.ComponentType) bool {
	for _, c := range components {
		if c == v1beta1.EngineComponent || c == v1beta1.DecoderComponent {
			return true
		}
	}
	return false
}

// operatorDefaultTolerance is the tolerance the operator configures for a
// group that names none: the walk's own configuration, else the value the
// chart ships.
func operatorDefaultTolerance(s *replay.Scenario) *int32 {
	if s != nil && s.Initial.Config.RatioTolerancePercent != nil {
		return s.Initial.Config.RatioTolerancePercent
	}
	return chartRules().RatioTolerancePercent
}

// pairGroupOf reads the group that ties the two sides off the spec as the
// operator wrote it, with policy references resolved.
func pairGroupOf(view replay.TickView, defaultTolerance *int32) pairGroup {
	defaults := coordination.GroupDefaults{RatioTolerancePercent: defaultTolerance}
	group := pairGroup{tolerance: defaultTolerance, pacing: defaultPacing(defaults)}
	if view.Service == nil {
		return group
	}
	written := *view.Service
	written.Status.Rollout = nil
	spec := rollout.Effective(&written, view.Policies)
	if spec == nil {
		return group
	}
	for i := range spec.Groups {
		if spec.Groups[i].Canary != nil && listsBothSides(spec.Groups[i].Components) {
			group.coupled, group.canary = true, true
		}
	}
	for _, resolved := range coordination.ResolveGroups(spec, defaults) {
		switch {
		case resolved.Policy == v1beta1.CoordinationPolicySequential:
			group.sequential = group.sequential || listsEitherSide(resolved.Components)
		case listsBothSides(resolved.Components):
			group.coupled = true
			group.pacing = resolved.Pacing
			group.raw = &spec.Groups[resolved.Index]
			if resolved.Pacing.Type == v1beta1.CoordinationPacingRatioBalanced && resolved.Pacing.RatioTolerancePercent != nil {
				group.tolerance = resolved.Pacing.RatioTolerancePercent
				group.lockstep = group.raw.MaintainRatio != nil && group.raw.MaintainRatio.Tolerance != nil
			}
		}
	}
	return group
}

// ownStrategy is the update strategy the service declares for a side, nil
// when it declares none.
func ownStrategy(view replay.TickView, c v1beta1.ComponentType) *v1beta1.UpdateStrategy {
	if view.Service == nil {
		return nil
	}
	role := v1beta1.SpecOf(&view.Service.Spec, c)
	if role == nil || role.Extension == nil || role.Extension.Lifecycle == nil {
		return nil
	}
	return role.Extension.Lifecycle.UpdateStrategy
}

// sidePods groups one side's pods by Instance and revision, and lists the
// pairing protocols its live serving pods carry. Only routed pods need an endpoint.
func sidePods(pods []*corev1.Pod, protocols map[string]bool, listed sets.Set[types.UID]) map[int32]*instancePods {
	byInstance := map[int32]*instancePods{}
	for _, pod := range pods {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || pod.DeletionTimestamp != nil {
			continue
		}
		inst := byInstance[index]
		if inst == nil {
			inst = &instancePods{pods: map[string]int{}, ready: map[string]int{}, serving: map[string]int{}}
			byInstance[index] = inst
		}
		hash := pod.Labels[query.LabelRevisionHash]
		inst.pods[hash]++
		if podreadiness.IsPodReady(pod) {
			inst.ready[hash]++
		}
		if !podreadiness.ReadyAndServing(pod) {
			continue
		}
		if listed == nil || listed.Has(pod.UID) || pod.Labels[query.LabelRunner] == string(v1beta1.RunnerNameWorker) {
			inst.serving[hash]++
		}
		if protocol := pod.Labels[query.LabelPairingProtocol]; protocol != "" {
			protocols[protocol] = true
		}
	}
	return byInstance
}

// holdsThePush reports a side whose status holds the push after failed
// attempts: a hold of the retry gates, a retry record that waits or is
// held, or an Instance row the controller holds Failed.
func holdsThePush(ir *v1beta1.InferenceReplica) bool {
	if hold := ir.Status.RolloutHold; hold != nil && (hold.Gate == v1beta1.RolloutHoldGateRetryBlock || hold.Gate == v1beta1.RolloutHoldGateHeld) {
		return true
	}
	for _, record := range ir.Status.RetryBlocks {
		if record.State == v1beta1.RetryBlockBackoff || record.State == v1beta1.RetryBlockHeld {
			return true
		}
	}
	for _, row := range ir.Status.InstanceStatuses {
		if row.Phase == v1beta1.OMENativeInstanceFailed {
			return true
		}
	}
	return false
}

// userPartitionOn reports a partition above zero that the operator set on
// a side's own update strategy.
func userPartitionOn(view replay.TickView, c v1beta1.ComponentType) bool {
	strategy := ownStrategy(view, c)
	return strategy != nil && strategy.RollingUpdate != nil && strategy.RollingUpdate.Partition != nil && *strategy.RollingUpdate.Partition > 0
}

// twoSidesFinding is one tick on which a reading found the picture it
// forbids: the reading and the tick, the side that is ahead or alone, the
// class of the finding, the kind that says what the walk does around it,
// the picture in a few numbers and the whole sentence.
type twoSidesFinding struct {
	reading string
	tick    int
	side    v1beta1.ComponentType
	class   string
	kind    string
	picture string
	detail  string
	// alone marks a note and no finding: the new version stood past the
	// group's tolerance on this tick, and within it on the tick before and
	// the tick after. The reading that notes it sets the tick itself.
	alone bool
}

// readState says what a reading did with one tick.
type readState int

const (
	// nothingToRead: the reading's rule does not apply to the tick.
	nothingToRead readState = iota
	// readTheTick: the reading counted the tick's pods.
	readTheTick
	// asideAfterOwnFault: the rule would apply, and the reading stands aside
	// because the walk has staged a fault of its own.
	asideAfterOwnFault
)

// twoSidesReading is one reading over a walk's ticks. read returns what it
// found on a tick and what it did with the tick.
type twoSidesReading interface {
	read(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture) ([]twoSidesFinding, readState)
}

// twoSidesReadings lists the readings every watch runs, under the name
// rolloutspec.Readings gives each. Each reading's file adds its own
// from init.
var twoSidesReadings = map[string]func() twoSidesReading{}

// Each reading records every eligible picture and the ticks that supplied them. Several pass pictures can share a tick.
type twoSidesResult struct {
	reading  string
	applied  []int
	pictures int
	aside    int
	findings []twoSidesFinding
	// lone are the notes of ticks on which the new version stood past the
	// group's tolerance alone. They are no findings: reading P fails on the
	// second tick in a row.
	lone []twoSidesFinding
}

// instanceKey names one Instance of one side.
type instanceKey struct {
	side  v1beta1.ComponentType
	index int32
}

// podsKey names one Instance's pods on one revision.
func podsKey(c v1beta1.ComponentType, index int32, hash string) string {
	return fmt.Sprintf("%s/%d/%s", c, index, hash)
}

// Each side's pods date the changes that can start or end a wait.
type sidePodTimes struct {
	firstReady, lastReady time.Time
	created, oldDelete    time.Time
}

func laterTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func (p *twoSidesPicture) podTimes(view replay.TickView, createdAt map[types.UID]time.Duration) *time.Duration {
	var latest *time.Duration
	p.times = map[v1beta1.ComponentType]sidePodTimes{}
	for _, c := range pairingSides {
		var side sidePodTimes
		for _, pod := range view.Pods[c] {
			at := pod.CreationTimestamp.Time
			started, known := createdAt[pod.UID]
			if !known && !at.IsZero() {
				started = p.timeOf(at)
				createdAt[pod.UID] = started
			}
			if p.versionOf(c, pod.Labels[query.LabelRevisionHash]) == versionOld {
				if pod.DeletionTimestamp != nil {
					gone := pod.DeletionTimestamp.Time
					if grace := pod.DeletionGracePeriodSeconds; grace != nil {
						gone = gone.Add(-time.Duration(*grace) * time.Second)
					}
					side.oldDelete = laterTime(side.oldDelete, gone)
				}
				continue
			}
			if !at.IsZero() {
				side.created = laterTime(side.created, at)
				if latest == nil || started > *latest {
					latest = &started
				}
			}
			if pod.DeletionTimestamp == nil {
				side.noteReady(pod)
			}
		}
		p.times[c] = side
	}
	return latest
}

func (s *sidePodTimes) noteReady(pod *corev1.Pod) {
	for _, cond := range pod.Status.Conditions {
		if cond.Type != corev1.PodReady || cond.Status != corev1.ConditionTrue || cond.LastTransitionTime.IsZero() {
			continue
		}
		at := cond.LastTransitionTime.Time
		s.lastReady = laterTime(s.lastReady, at)
		if s.firstReady.IsZero() || at.Before(s.firstReady) {
			s.firstReady = at
		}
	}
}

// The delete request dates an old pod's departure. The replacement's start or Ready time dates it when the old pod has gone.
func (p *twoSidesPicture) rollEvent(sides ...v1beta1.ComponentType) time.Time {
	var gone, newest time.Time
	for _, c := range sides {
		side := p.times[c]
		gone = laterTime(gone, side.oldDelete)
		newest = laterTime(newest, laterTime(side.created, side.lastReady))
	}
	if !gone.IsZero() {
		return gone
	}
	return newest
}

func (p *twoSidesPicture) timeOf(eventTime time.Time) time.Duration {
	if eventTime.IsZero() || eventTime.After(p.now) {
		return p.at
	}
	return p.at - p.now.Sub(eventTime)
}

// A pod event between two samples dates the change. With no such event the reader uses the current sample.
func (p *twoSidesPicture) recentEvent(eventTime time.Time) time.Duration {
	if !eventTime.After(p.previous) {
		return p.at
	}
	return p.timeOf(eventTime)
}

// A routed Service also covers a Ready pod when its endpoint controller has yet to process that Ready transition.
func pairRotationUIDs(view replay.TickView) sets.Set[types.UID] {
	listed := readyRoutingUIDs(view, view.Services, view.EndpointSlices)
	if listed == nil {
		return nil
	}
	acted := map[types.NamespacedName]time.Time{}
	for _, slice := range view.EndpointSlices {
		key := types.NamespacedName{Namespace: slice.Namespace, Name: slice.Labels[discoveryv1.LabelServiceName]}
		eventTime, err := time.Parse(time.RFC3339Nano, slice.Annotations[corev1.EndpointsLastChangeTriggerTime])
		if err == nil {
			acted[key] = laterTime(acted[key], eventTime)
		}
	}
	for i := range view.Services {
		svc := &view.Services[i]
		if sampledRoutingService(svc) {
			includePendingEndpoints(view, svc, acted[types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name}], listed)
		}
	}
	return listed
}

func includePendingEndpoints(view replay.TickView, svc *corev1.Service, acted time.Time, listed sets.Set[types.UID]) {
	for c, pods := range view.Pods {
		for _, pod := range pods {
			if pod.Namespace != svc.Namespace || pod.UID == "" || pod.DeletionTimestamp != nil ||
				!podreadiness.ReadyAndServing(pod) || !sampledServiceSelects(svc, c, pod) {
				continue
			}
			for _, cond := range pod.Status.Conditions {
				if cond.Type == corev1.PodReady && cond.LastTransitionTime.After(acted) {
					listed.Insert(pod.UID)
				}
			}
		}
	}
}

// twoSidesWatch follows one walk tick by tick for the readings: which
// revisions are old, whether a roll of both sides is open, the walk's
// clock, how long each side's pods take to start, and how the walk moves
// its Instances.
type twoSidesWatch struct {
	twinVersion    *twinVersionSamples
	originalPlaces map[instanceKey]bool
	// passPictures reports pictures taken after every pass of the
	// controllers, as a twin at the event pace gives them. epoch is the
	// start of that world's clock.
	passPictures bool
	epoch        time.Time
	// batchAllows reports a side that may finish its admitted batch while its peer starts.
	batchAllows      func(replay.TickView, v1beta1.ComponentType, map[v1beta1.ComponentType]int32) bool
	defaultTolerance *int32
	// faultTicks are the ticks that stage a fault the walk brings itself.
	faultTicks map[int]bool
	loss       *stagedLoss
	// old is, per side, the revisions it ran when the roll opened.
	old map[v1beta1.ComponentType]map[string]bool
	// open reports a roll of both sides in flight; coupled and sequential
	// are the group's two facts as they stood when it opened.
	open, coupled, sequential bool
	// quiet reports that the walk's own fault has happened.
	quiet bool
	// tolerance is the last tolerance a group over both sides named.
	tolerance *int32
	clockSet  bool
	lastNow   time.Time
	at        time.Duration
	// lastTick is the last tick the watch read.
	lastTick int
	// A pod's start keeps its place on the sample clock when a tick leaves the walk's clock still.
	createdAt       map[types.UID]time.Duration
	lastStart       *time.Duration
	configuredStart map[v1beta1.ComponentType]time.Duration
	versionCloses   int
	// surges reports a side seen with an old pod serving beside a pod of
	// the new version: the side adds its replacement before the old pod
	// leaves.
	surges map[v1beta1.ComponentType]bool
	// sides is each side's strategy and own budget as the walk's probe names
	// them, nil for a walk no probe keeps a row for. gang reports a side seen
	// with more than one pod of a revision in one Instance.
	sides  map[v1beta1.ComponentType]referenceShapeSide
	matrix *mixedShape
	gang   map[v1beta1.ComponentType]bool
	// openPictures counts the pictures on which a roll of both sides was
	// open.
	openPictures int
	// budget is the budget the group over both sides declares, as the last
	// tick showed it. edited reports a change of that budget while a roll
	// of both sides was open.
	budget string
	edited bool
	// stagesStart lists the sides for which the walk stages a start: a
	// create event followed by its ready event.
	stagesStart map[v1beta1.ComponentType]bool
	// askedAtOpen is the count the service asked for on each side when the
	// roll opened, and pausedAt the last time a pause of the operator stood
	// while the roll was open.
	askedAtOpen map[v1beta1.ComponentType]int32
	pausedAt    *time.Duration
	// rest is the revision each Instance last stood on, and inFlight the
	// Instances seen between two revisions since. shownInFlight and
	// landedWhole count the moves that ended while a roll was open.
	rest                       map[instanceKey]string
	inFlight                   map[instanceKey]bool
	shownInFlight, landedWhole int
	readings                   []twoSidesReading
	results                    []*twoSidesResult
	// unrecorded lists the readings with a finding the walks file does not
	// name.
	unrecorded map[string]bool
	// tracing keeps one line per tick in trace, for a person who replays a
	// walk by name.
	tracing bool
	trace   []string
}

// newTwoSidesWatch starts a watch over one walk with every reading on.
func newTwoSidesWatch(s *replay.Scenario) *twoSidesWatch {
	w := &twoSidesWatch{
		defaultTolerance: operatorDefaultTolerance(s),
		faultTicks:       ownFaultTicks(s),
		loss:             walkLoss(s),
		old:              map[v1beta1.ComponentType]map[string]bool{},
		createdAt:        map[types.UID]time.Duration{},
		configuredStart:  map[v1beta1.ComponentType]time.Duration{},
		surges:           sidesThatAddAGangFirst(s),
		sides:            probeSidesOf(s),
		gang:             map[v1beta1.ComponentType]bool{},
		stagesStart:      map[v1beta1.ComponentType]bool{},
		rest:             map[instanceKey]string{},
		inFlight:         map[instanceKey]bool{},
		unrecorded:       map[string]bool{},
	}
	if s != nil {
		for _, walk := range pairingMatrixWalks {
			if walk.scenario == s.Scenario {
				shape := walk.shape()
				w.matrix = &shape
				break
			}
		}
	}
	for c := range walkStartTimes(s) {
		w.stagesStart[c] = true
	}
	names := make([]string, 0, len(twoSidesReadings))
	for name := range twoSidesReadings {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		w.readings = append(w.readings, twoSidesReadings[name]())
		w.results = append(w.results, &twoSidesResult{reading: name})
	}
	return w
}

// result is what the named reading saw, nil when the watch does not run it.
func (w *twoSidesWatch) result(reading string) *twoSidesResult {
	for _, result := range w.results {
		if result.reading == reading {
			return result
		}
	}
	return nil
}

// ownFaultEvents are the events with which a walk stages a fault of its
// own. Most take a pod, or its readiness, away outside the roll's own
// moves. The ready timer fires only because pods the walk started never
// served. A replica projected again was deleted, and its pods with it.
var ownFaultEvents = map[string]bool{
	"member.failed": true, "member.surgeFailed": true, "member.dark": true,
	"pod.stableGone": true, "pod.canaryCrashed": true, "capacity.dropped": true,
	"timer.readyTimeout": true, "replica.reprojected": true,
}

// A walk's fault stops the two readings, except a staged loss, which they
// read across. A runner can restart immediately after its first exit or
// wait for the kubelet to start it again.
func ownFaultTicks(s *replay.Scenario) map[int]bool {
	out := map[int]bool{}
	if s == nil {
		return out
	}
	loss := walkLoss(s)
	for at, tick := range s.Timeline {
		for i, ev := range tick.Events {
			lost := ev.ID == "member.capacityLost" && !rollOrderedTheDeparture(s.Timeline, at, i) && !loss.covers(tick.Tick, i)
			cannotStart := ev.ID == "member.surgePodCreated" && ev.Args.Waiting != ""
			exited := ev.ID == "pod.canaryRestarted" && (ev.Args.Waiting != "" || (ev.Args.Ready != nil && !*ev.Args.Ready))
			if (ownFaultEvents[ev.ID] && !stagesAStart(i, tick.Events)) || lost || cannotStart || exited {
				out[tick.Tick] = true
			}
		}
	}
	return out
}

// stagesAStart reports whether the event at index at is a capacity.dropped
// that follows the same component's capacity.reached on its tick. A walk
// stages a runner that has started and has not passed its probe this way.
func stagesAStart(at int, events []replay.TimelineEvent) bool {
	if events[at].ID != "capacity.dropped" {
		return false
	}
	for _, ev := range events[:at] {
		if ev.ID == "capacity.reached" && ev.Args.Component == events[at].Args.Component {
			return true
		}
	}
	return false
}

func TestTwoSidesReadUntilTheFirstRunnerExit(t *testing.T) {
	const walk = `scenario: runner-starts-and-exits
cells: ["run/example-cell"]
initial:
  service: {containerName: ome-container, components: {engine: {replicas: 1, image: runner:v1}}}
timeline:
  - tick: 1
    events:
      - capacity.reached: {component: engine}
      - capacity.dropped: {component: engine, index: 0}
  - tick: 2
    events:
      - pod.canaryRestarted: {component: engine, index: 0, ready: false}
  - tick: 3
    events:
      - pod.canaryRestarted: {component: engine, index: 0, waiting: CrashLoopBackOff}
`
	s, err := replay.Parse([]byte(walk), replay.Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	if got := ownFaultTicks(s); !maps.Equal(got, map[int]bool{2: true, 3: true}) {
		t.Errorf("faults at ticks %v, want the two exits at ticks 2 and 3", got)
	}
}

// The time between creating and readying a pod tells the controls which walks stage a slow start.
func walkStartTimes(s *replay.Scenario) map[v1beta1.ComponentType]time.Duration {
	out := map[v1beta1.ComponentType]time.Duration{}
	if s == nil {
		return out
	}
	created := map[instanceKey]time.Duration{}
	at := time.Duration(0)
	for i, tick := range s.Timeline {
		if i > 0 {
			at += max(clockMove(tick), clusterSample)
		}
		for _, ev := range tick.Events {
			c := v1beta1.ComponentType(ev.Args.Component)
			switch ev.ID {
			case "member.surgePodCreated":
				created[instanceKey{side: c, index: indexOr(ev.Args.Index, everyInstance)}] = at
			case "member.readyOnTarget":
				for key, since := range created {
					if key.side == c && (key.index == everyInstance || ev.Args.Index == nil || key.index == *ev.Args.Index) {
						out[c] = max(out[c], at-since)
						delete(created, key)
					}
				}
			}
		}
	}
	return out
}

// everyInstance stands for the index of an event that names none: the
// event is about every Instance of its side.
const everyInstance = int32(-1)

// indexOr is an event's index, or the fallback when the event names none.
func indexOr(index *int32, fallback int32) int32 {
	if index == nil {
		return fallback
	}
	return *index
}

// clockMove is how far a tick's events move the walk's clock: the durations
// the walk advances it by, and the wait for the leader lease after a
// manager restart.
func clockMove(tick replay.Tick) time.Duration {
	var moved time.Duration
	for _, ev := range tick.Events {
		value := ""
		switch ev.ID {
		case replay.ClockAdvance:
			value = ev.Args.Duration
		case "ctrl.crash":
			value = ev.Args.LeaseWait
		}
		if d, err := replay.ParseDuration("duration", value); err == nil {
			moved += d
		}
	}
	return moved
}

// settledOn reports a side whose pods all serve one revision with nothing
// else running, and that revision.
func settledOn(pods map[int32]*instancePods) (string, bool) {
	revision := ""
	for _, inst := range pods {
		hash, rests := inst.restsOn()
		if !rests || (revision != "" && hash != revision) {
			return "", false
		}
		revision = hash
	}
	return revision, revision != ""
}

// revisionHash is a revision's name as a pod labels it, empty for no name.
func revisionHash(name string) string {
	if name == "" {
		return ""
	}
	return query.RevisionHashFromControllerRevisionName(name)
}

// targetOf is the revision a side's replica rolls to, as a pod labels it.
func targetOf(view replay.TickView, c v1beta1.ComponentType) string {
	if ir := view.Replicas[c]; ir != nil {
		return revisionHash(ir.Status.UpdateRevision)
	}
	return ""
}

// observe reads one tick: the picture, the roll, the pods, then every
// reading. It returns what the readings found on the tick.
func (w *twoSidesWatch) observe(view replay.TickView) []twoSidesFinding {
	w.lastTick = view.Tick
	if w.faultTicks[view.Tick] || !w.loss.observe(view) {
		w.quiet = true
	}
	p, ok := w.picture(view)
	if !ok {
		return nil
	}
	wasOpen := w.open
	w.followTheRoll(view, p)
	p.rememberLossVersion()
	p.finishing = wasOpen && !w.open
	if w.twinVersion != nil && (w.open || p.finishing) {
		w.twinVersion.followTargets(view, p, !wasOpen)
	}
	w.lastStart = p.podTimes(view, w.createdAt)
	if w.open {
		w.openPictures++
	}
	w.followTheWalk(view, p)
	w.followTheBudget(p, wasOpen || w.open)
	w.followThePods(p, wasOpen || w.open)
	w.followConfiguredStart(view)
	p.versions = w.versionsState(p)
	if p.finishing && p.versions == readTheTick {
		w.versionCloses++
	}
	if w.tracing {
		w.trace = append(w.trace, p.words())
	}
	var out []twoSidesFinding
	for i, reading := range w.readings {
		result := w.results[i]
		findings, state := reading.read(w, view, p)
		switch state {
		case readTheTick:
			result.pictures++
			if !w.passPictures || len(result.applied) == 0 || result.applied[len(result.applied)-1] != view.Tick {
				result.applied = append(result.applied, view.Tick)
			}
		case asideAfterOwnFault:
			result.aside++
		}
		for _, f := range findings {
			f.reading = result.reading
			if !f.alone {
				f.detail += w.moment(view.Tick, view.Now)
			}
			if f.alone {
				result.lone = append(result.lone, f)
				continue
			}
			f.tick = view.Tick
			result.findings = append(result.findings, f)
			out = append(out, f)
		}
	}
	return out
}

// picture counts one tick from the pods; false when a side has no replica.
func (w *twoSidesWatch) picture(view replay.TickView) (*twoSidesPicture, bool) {
	p := &twoSidesPicture{
		originalPlaces: w.originalPlaces,
		tick:           view.Tick,
		now:            view.Now, previous: w.lastNow,
		required: map[v1beta1.ComponentType]int{},
		desired:  map[v1beta1.ComponentType]int32{},
		pods:     map[v1beta1.ComponentType]map[int32]*instancePods{},
		loss:     w.loss,
		old:      w.old,
		group:    pairGroupOf(view, w.defaultTolerance),
	}
	protocols := map[string]bool{}
	listed := pairRotationUIDs(view)
	for c, ir := range view.Replicas {
		if ir == nil {
			continue
		}
		p.desired[c] = ir.Status.Replicas
		if ir.Spec.Replicas != nil {
			p.desired[c] = *ir.Spec.Replicas
		}
	}
	for _, c := range pairingSides {
		ir := view.Replicas[c]
		if ir == nil {
			return nil, false
		}
		p.pods[c] = sidePods(view.Pods[c], protocols, listed)
		if w.loss != nil && !p.readRunning(c, ir) {
			w.quiet = true
		}
		for _, runner := range ir.Spec.Runners {
			p.required[c] += int(runner.Size)
		}
		p.pushHeld = p.pushHeld || holdsThePush(ir)
		p.userPartition = p.userPartition || userPartitionOn(view, c)
	}
	p.protocolChange = len(protocols) > 1
	if w.clockSet {
		elapsed := view.Now.Sub(w.lastNow)
		if w.twinVersion == nil {
			elapsed = max(elapsed, clusterSample)
		}
		w.at += elapsed
	}
	w.clockSet, w.lastNow = true, view.Now
	p.at = w.at
	if p.group.coupled {
		w.tolerance = p.group.tolerance
	} else if w.tolerance != nil {
		p.group.tolerance = w.tolerance
	}
	return p, true
}

// followTheRoll opens a roll once both sides are pushed: each side's
// replica rolls to a revision the side did not run. It closes the roll
// once every pod of both sides serves the revision its side rolls to.
// While no roll is open, the revision a settled side stands on is its old
// version. A side that is between two revisions on the walk's first tick
// has the current revision of its replica as its old version.
func (w *twoSidesWatch) followTheRoll(view replay.TickView, p *twoSidesPicture) {
	arrived := 0
	for _, c := range pairingSides {
		revision, settled := settledOn(p.pods[c])
		switch {
		case settled && (!w.open || w.old[c] == nil):
			w.old[c] = map[string]bool{revision: true}
		case w.old[c] == nil:
			if current := revisionHash(view.Replicas[c].Status.CurrentRevision); current != "" && current != targetOf(view, c) {
				w.old[c] = map[string]bool{current: true}
			}
		}
		if settled && revision == targetOf(view, c) && p.rebuildsHavePods(c, view.Replicas[c]) {
			arrived++
		}
	}
	if w.open && arrived == len(pairingSides) {
		w.open = false
		w.old = map[v1beta1.ComponentType]map[string]bool{}
		for _, c := range pairingSides {
			w.old[c] = map[string]bool{targetOf(view, c): true}
		}
	}
	if !w.open && w.pushed(view, v1beta1.EngineComponent) && w.pushed(view, v1beta1.DecoderComponent) {
		w.open, w.coupled, w.sequential = true, p.group.coupled, p.group.sequential
		w.askedAtOpen, w.pausedAt = maps.Clone(p.desired), nil
	}
}

// A roll still needs every member of a gang. A side replacing pods under their original names also needs every requested Instance.
func (p *twoSidesPicture) rebuildsHavePods(c v1beta1.ComponentType, ir *v1beta1.InferenceReplica) bool {
	for _, inst := range p.pods[c] {
		for _, count := range inst.pods {
			if count < p.required[c] {
				return false
			}
		}
	}

	lifecycle := ir.Spec.Lifecycle
	if lifecycle == nil || lifecycle.UpdateStrategy == nil || lifecycle.UpdateStrategy.Type != v1beta1.UpdateStrategyRecreatePod {
		return true
	}
	return everyInstanceHasAPod(p.desired[c], p.pods[c])
}

// pushed reports a side whose replica rolls to a revision the side did not
// run when the last roll closed.
func (w *twoSidesWatch) pushed(view replay.TickView, c v1beta1.ComponentType) bool {
	target := targetOf(view, c)
	return target != "" && w.old[c] != nil && !w.old[c][target]
}

// followTheWalk keeps what a finding's kind is read from while a roll is
// open: whether a side rolls back to a revision it ran when the roll
// opened, whether the service asks for other counts than it did then, and
// when a pause of the operator last stood.
func (w *twoSidesWatch) followTheWalk(view replay.TickView, p *twoSidesPicture) {
	if !w.open {
		return
	}
	for _, c := range pairingSides {
		target := targetOf(view, c)
		p.goesBack = p.goesBack || (target != "" && w.old[c][target])
		p.asksMore = p.asksMore || p.desired[c] > w.askedAtOpen[c]
		p.asksFewer = p.asksFewer || p.desired[c] < w.askedAtOpen[c]
	}
	if view.Service == nil {
		return
	}
	if paused, _ := constants.RolloutPauseState(view.Service.Annotations); paused {
		at := p.at
		w.pausedAt = &at
	}
}

// versionsState says whether the two readings of a version apply to a
// tick: a roll of both sides is open under a group that paces them
// together, no partition of the operator stands, and the service asks for
// Instances on both sides. From the walk's own fault on they stand aside.
func (w *twoSidesWatch) versionsState(p *twoSidesPicture) readState {
	rolling := (w.open || p.finishing) && w.coupled && !w.sequential && !p.userPartition &&
		p.desired[v1beta1.EngineComponent] > 0 && p.desired[v1beta1.DecoderComponent] > 0
	switch {
	case !rolling:
		return nothingToRead
	case w.quiet:
		return asideAfterOwnFault
	default:
		return readTheTick
	}
}

// Follow each change of revision through the closing sample so the reader can tell which moves it observed.
func (w *twoSidesWatch) followThePods(p *twoSidesPicture, rolling bool) {
	for _, c := range pairingSides {
		for index, inst := range p.pods[c] {
			w.followMove(instanceKey{side: c, index: index}, inst, rolling)
			if surgesBesideTheOldPod(p, c, inst) {
				w.surges[c] = true
			}
			if runsAGang(inst) {
				w.gang[c] = true
			}
		}
	}
	for key := range w.rest {
		if _, has := p.pods[key.side][key.index]; !has {
			w.inFlight[key] = true
		}
	}
}

// surgesBesideTheOldPod reports an Instance with an old pod serving beside
// a pod of the new version.
func surgesBesideTheOldPod(p *twoSidesPicture, c v1beta1.ComponentType, inst *instancePods) bool {
	oldServes, newStarted := false, false
	for hash := range inst.pods {
		if p.versionOf(c, hash) == versionNew {
			newStarted = true
		} else if inst.serving[hash] > 0 {
			oldServes = true
		}
	}
	return oldServes && newStarted
}

// runsAGang reports an Instance with more than one pod of one revision.
func runsAGang(inst *instancePods) bool {
	for _, has := range inst.pods {
		if has > 1 {
			return true
		}
	}
	return false
}

// followMove counts an Instance's move once it stands on another revision:
// shown in flight when a tick saw it between the two, landed whole when one
// tick shows it on one revision and the next on the other.
func (w *twoSidesWatch) followMove(key instanceKey, inst *instancePods, rolling bool) {
	revision, rests := inst.restsOn()
	if !rests {
		w.inFlight[key] = true
		return
	}
	before, stood := w.rest[key]
	w.rest[key] = revision
	flew := w.inFlight[key]
	delete(w.inFlight, key)
	if !rolling || !stood || before == revision {
		return
	}
	if flew {
		w.shownInFlight++
	} else {
		w.landedWhole++
	}
}

// A side gets the longer of its declared startup delay and the minimum start time, plus time for scheduling.
func (w *twoSidesWatch) startWindow(c v1beta1.ComponentType) time.Duration {
	return rolloutspec.ClusterStartWindow(w.configuredStart[c])
}

// Each side takes the longest delay declared by any of its pod containers.
func (w *twoSidesWatch) followConfiguredStart(view replay.TickView) {
	for _, c := range pairingSides {
		delete(w.configuredStart, c)
		for _, pod := range view.Pods[c] {
			for _, containers := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
				w.configuredStart[c] = max(w.configuredStart[c], declaredPodStart(containers))
			}
		}
	}
}

// startDelayEnv is the variable in which a pod's container
// declares its start: the runner sleeps that many seconds before it serves.
const startDelayEnv = "TEST_STARTUP_DELAY"

func declaredPodStart(containers []corev1.Container) time.Duration {
	var delay time.Duration
	for _, ctr := range containers {
		var value string
		for _, env := range ctr.Env {
			if env.Name == startDelayEnv && env.ValueFrom == nil {
				value = env.Value
			}
		}
		seconds, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
		if err == nil && seconds >= 0 && !math.IsInf(seconds, 0) {
			delay = max(delay, time.Duration(seconds*float64(time.Second)))
		}
	}
	return delay
}

// twoSidesCorpus keeps the watch of every walk the corpus pass has read,
// by walk name.
var twoSidesCorpus sync.Map

// twoSidesFindings is the readings' place in the corpus pass. It reads one
// tick of one walk and returns every finding the walks file does not name
// for that walk. On the walk's last tick it also returns what the file
// says of the walk that the replay did not show.
func twoSidesFindings(tc loaded, view replay.TickView) []replay.Finding {
	timeline := tc.scenario.Timeline
	if len(timeline) == 0 || !runsBothSides(tc.scenario) {
		return nil
	}
	if view.Tick == timeline[0].Tick {
		twoSidesCorpus.Store(tc.name, newTwoSidesWatch(tc.scenario))
	}
	stored, ok := twoSidesCorpus.Load(tc.name)
	if !ok {
		return nil
	}
	watch := stored.(*twoSidesWatch)
	record := twoSidesWalksFile()
	var out []replay.Finding
	for _, f := range watch.observe(view) {
		if record.names(tc.name, f.reading, f.class, f.kind) {
			continue
		}
		watch.unrecorded[f.reading] = true
		out = append(out, replay.Finding{
			Invariant: f.reading[:1], Component: f.side, Class: f.class,
			Detail: fmt.Sprintf("%s; the kind is %s; %s names no such finding for this walk", f.detail, f.kind, twoSidesWalksFileName),
		})
	}
	if view.Tick == timeline[len(timeline)-1].Tick {
		out = append(out, watch.leftTheRecord(tc.name, record)...)
	}
	return out
}

// runsBothSides reports a walk whose service declares a prefill side and a
// decode side with Instances.
func runsBothSides(s *replay.Scenario) bool {
	components := s.Initial.Service.Components
	return components[string(v1beta1.EngineComponent)].Replicas > 0 && components[string(v1beta1.DecoderComponent)].Replicas > 0
}

// twoSidesBudgetWords is the budget a rollout group declares, as one text,
// so that two ticks compare. It is empty for no group.
func twoSidesBudgetWords(group *v1beta1.RolloutGroup) string {
	if group == nil {
		return ""
	}
	text, err := json.Marshal(group.RollingUpdate)
	if err != nil {
		return err.Error()
	}
	return string(text)
}

// followTheBudget notes an edit of the budget of the group over both sides
// while a roll of both sides is open: the budget the group declares differs
// from the last tick's. A change of the group's tolerance leaves the budget
// as it is, and is no such edit.
func (w *twoSidesWatch) followTheBudget(p *twoSidesPicture, rolling bool) {
	budget := twoSidesBudgetWords(p.group.raw)
	if budget == "" {
		return
	}
	if rolling && w.budget != "" && w.budget != budget {
		w.edited = true
	}
	w.budget = budget
}

// rolloutGroupFrom reads a rollout group as a scenario writes it.
func rolloutGroupFrom(t *testing.T, text string) *v1beta1.RolloutGroup {
	t.Helper()
	group := &v1beta1.RolloutGroup{}
	if err := json.Unmarshal([]byte(text), group); err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	return group
}

func TestPodStartKeepsItsTimeAcrossSamples(t *testing.T) {
	start := time.Unix(1000, 0)
	w := partnerWatch()
	for _, tick := range []int{1, 2, 3, 4} {
		v := partnerView(start, 0, 0, -1, false)
		v.Tick = tick
		pod := v.Pods[v1beta1.DecoderComponent][0]
		pod.CreationTimestamp = metav1.NewTime(start)
		var want time.Duration
		if tick == 4 {
			pod.UID = "replacement"
			want = 3 * clusterSample
		}
		w.observe(v)
		if w.lastStart == nil || *w.lastStart != want {
			t.Fatalf("tick %d should date decoder %s at %s", tick, pod.UID, want)
		}
	}
}

// TestTheWatchNotesAnEditOfTheGroupsBudgetMidRoll holds followTheBudget to
// what the limit column of the walks file says. A change of the budget the
// group declares, while both sides roll, is an edit. The same change while
// nothing rolls is none, and nor is a change of the group's tolerance.
func TestTheWatchNotesAnEditOfTheGroupsBudgetMidRoll(t *testing.T) {
	const (
		plain    = `{"components":["engine","decoder"],"rollingUpdate":{},"maintainRatio":{"tolerance":20}}`
		widened  = `{"components":["engine","decoder"],"rollingUpdate":{"maxSurge":"25%"},"maintainRatio":{"tolerance":20}}`
		loosened = `{"components":["engine","decoder"],"rollingUpdate":{},"maintainRatio":{"tolerance":40}}`
	)
	for name, tc := range map[string]struct {
		before, after   string // the group on two ticks in a row, "" for no group over both sides
		rolling, edited bool
	}{
		"the budget changes while both sides roll":   {plain, widened, true, true},
		"the budget changes while nothing rolls":     {plain, widened, false, false},
		"the tolerance changes and the budget stays": {plain, loosened, true, false},
		"the group stays as it is":                   {plain, plain, true, false},
		"no group over both sides":                   {"", "", true, false},
	} {
		t.Run(name, func(t *testing.T) {
			w := &twoSidesWatch{}
			for _, text := range []string{tc.before, tc.after} {
				p := &twoSidesPicture{}
				if text != "" {
					p.group.raw = rolloutGroupFrom(t, text)
				}
				w.followTheBudget(p, tc.rolling)
			}
			if w.edited != tc.edited {
				t.Errorf("the watch says edited=%v, want %v", w.edited, tc.edited)
			}
		})
	}
}

// closeTheWalk tells every reading that the walk has ended. A reading that
// still waits to see whether a tick past the tolerance stood alone notes it
// now. A second call changes nothing.
func (w *twoSidesWatch) closeTheWalk() {
	for i, reading := range w.readings {
		last, waits := reading.(interface{ atTheEnd() []twoSidesFinding })
		if !waits {
			continue
		}
		for _, f := range last.atTheEnd() {
			f.reading = w.results[i].reading
			w.results[i].lone = append(w.results[i].lone, f)
		}
	}
}

func TestStartupKeepsThePodThatFirstReceivesTheNewVersion(t *testing.T) {
	for _, name := range []string{
		"thirty-ten-canary-manual-steps-pod-crash-looping-at-the-manual-step",
		"thirty-ten-canary-pod-crash-looping-at-the-final-step",
		"thirty-ten-canary-pod-crash-looping-in-the-drain-window",
		"twelve-eight-canary-held-final-pod-crash-looping-behind-the-held-gate",
		"twelve-eight-canary-pod-crash-looping-during-the-timed-wait",
		"twelve-eight-canary-pod-crash-looping-under-the-pre-step-hold",
	} {
		t.Run(name, func(t *testing.T) {
			scenario := scenarioNamed(t, name).scenario
			served := map[string]bool{}
			starts := 0
			observeWalk(t, name, func(v replay.TickView) {
				starts += checkStartupPods(t, scenario.Timeline[v.Tick-1].Events, v, served)
				for _, pods := range v.Pods {
					for _, pod := range pods {
						if podreadiness.IsContainersReady(pod) {
							served[string(pod.UID)] = true
						}
					}
				}
			})
			if starts != 1 {
				t.Errorf("saw %d first startups, want one", starts)
			}
		})
	}
}

func checkStartupPods(t *testing.T, events []replay.TimelineEvent, v replay.TickView, served map[string]bool) int {
	t.Helper()
	starts := 0
	for i, event := range events {
		if !stagesAStart(i, events) || event.Args.Index == nil {
			continue
		}
		key := memberInstance{v1beta1.ComponentType(event.Args.Component), *event.Args.Index}
		pods := podsByMemberInstance(v)[key]
		if len(pods) != 1 || pods[0].UID == "" {
			t.Fatalf("tick %d: want the new pod for %v", v.Tick, key)
		}
		starts++
		if served[string(pods[0].UID)] {
			t.Errorf("tick %d: %s already served before its first startup", v.Tick, pods[0].Name)
		}
	}
	return starts
}

func TestBothReadingsObserveTheHealthyStepBeforeTheExit(t *testing.T) {
	cases := []struct {
		walk            string
		prefill, decode int32
		observations    int
	}{
		{"thirty-ten-canary-manual-steps-pod-crash-looping-at-the-manual-step", 9, 3, 1},
		{"thirty-ten-canary-pod-crash-looping-at-the-final-step", 18, 6, 3},
		{"thirty-ten-canary-pod-crash-looping-in-the-drain-window", 29, 9, 1},
		{"twelve-eight-canary-held-final-pod-crash-looping-behind-the-held-gate", 11, 7, 1},
		{"twelve-eight-canary-pod-crash-looping-during-the-timed-wait", 4, 3, 1},
	}
	for _, tc := range cases {
		t.Run(tc.walk, func(t *testing.T) {
			watch := newTwoSidesWatch(scenarioNamed(t, tc.walk).scenario)
			counts := map[string]int{}
			observeWalk(t, tc.walk, func(v replay.TickView) {
				watch.observe(v)
				p, ok := watch.picture(v)
				if !ok || p.started(v1beta1.EngineComponent) != tc.prefill || p.started(v1beta1.DecoderComponent) != tc.decode {
					return
				}
				if p.inRotation(v1beta1.EngineComponent, versionNew) != tc.prefill || p.inRotation(v1beta1.DecoderComponent, versionNew) != tc.decode {
					return
				}
				for _, result := range watch.results {
					applied := result.applied
					if len(applied) > 0 && applied[len(applied)-1] == v.Tick {
						counts[result.reading]++
					}
				}
			})
			for _, reading := range []string{readingVersionRatio, readingStrandedPartner} {
				if counts[reading] < tc.observations {
					t.Errorf("%s checked %d healthy observations with %d prefill and %d decode instances serving, want at least %d before the crash", reading, counts[reading], tc.prefill, tc.decode, tc.observations)
				}
			}
		})
	}
}

func TestRecreateReadersStayOpenUntilTheMissingPodsReturn(t *testing.T) {
	const name = "sixteen-prefill-eight-decode-recreate-after-a-pause"
	watch := newTwoSidesWatch(scenarioNamed(t, name).scenario)
	observeWalk(t, name, func(view replay.TickView) { watch.observe(view) })
	for _, result := range watch.results {
		for _, tick := range []int{72, 73, 74, 75} {
			if !slices.Contains(result.applied, tick) {
				t.Errorf("%s skipped tick %d while the last two engine pods were rebuilding", result.reading, tick)
			}
		}
	}
}

func TestStartWindowReadsEachRenderedContainer(t *testing.T) {
	t.Setenv("OME_TEST_STARTUP_DELAY_S", "15")
	t.Setenv("OME_TEST_TIMEOUT_MULT", "1")
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	declared := func(value string) corev1.Container {
		return corev1.Container{Env: []corev1.EnvVar{{Name: startDelayEnv, Value: value}}}
	}
	pod := &corev1.Pod{Spec: corev1.PodSpec{
		InitContainers: []corev1.Container{declared("40")},
		Containers:     []corev1.Container{declared("20")},
	}}
	view := replay.TickView{Pods: map[v1beta1.ComponentType][]*corev1.Pod{dec: {pod}}}
	w := newTwoSidesWatch(nil)
	for _, test := range []struct {
		name       string
		init, main []corev1.Container
		want       time.Duration
	}{
		{"the slowest container sets the delay", pod.Spec.InitContainers, pod.Spec.Containers, 70 * time.Second},
		{"the main container can set the delay", nil, []corev1.Container{declared("32.5")}, 62500 * time.Millisecond},
		{"a shorter delay keeps the minimum start time", nil, []corev1.Container{declared("2")}, 45 * time.Second},
		{"an invalid delay uses the minimum start time", nil, []corev1.Container{declared("soon")}, 45 * time.Second},
	} {
		pod.Spec.InitContainers, pod.Spec.Containers = test.init, test.main
		w.followConfiguredStart(view)
		if got := w.startWindow(dec); got != test.want {
			t.Errorf("%s: decode allows %s, want %s", test.name, got, test.want)
		}
		if got := w.startWindow(eng); got != 45*time.Second {
			t.Errorf("%s: prefill allows %s with no declaration, want 45s", test.name, got)
		}
	}
}

// Two environment settings change the start window: one sets the minimum
// start time, the other multiplies the 30 seconds allowed for scheduling.
func TestStartWindowReadsItsTwoSettings(t *testing.T) {
	t.Setenv("OME_TEST_STARTUP_DELAY_S", "5")
	w := newTwoSidesWatch(nil)
	t.Setenv("OME_TEST_TIMEOUT_MULT", "1")
	if got := w.startWindow(v1beta1.EngineComponent); got != 35*time.Second {
		t.Errorf("a 5s minimum start with 30s for scheduling gives %s, want 35s", got)
	}
	t.Setenv("OME_TEST_TIMEOUT_MULT", "2")
	if got := w.startWindow(v1beta1.EngineComponent); got != 65*time.Second {
		t.Errorf("a 5s minimum start with a 60s scheduling allowance gives %s, want 65s", got)
	}
}
