package isvcreplay_test

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// The three prefill/decode readings of a roll, read on every tick off the
// replicas and the pods the observer sees. A version is old when the side
// ran it before the push and new otherwise; the old set is taken while the
// side is settled and held while it rolls, so a third version pushed into
// an open roll counts with the second.
//
//   - N, the version-progress check between the two sides: while a group
//     with maintainRatio rolls both sides, neither side's share of
//     Instances on the new version runs ahead of the other side's by more
//     than the group's tolerance plus one step of the leading side, read on
//     the Instances that finished their move and on the ones that started
//     it. The step is what the group's budget admits at once.
//   - P, each version's prefill:decode ratio: a version holds at most its
//     allowance more on one side than the fleet ratio allows given its other
//     side. The allowance is the group's tolerance of the side that is
//     ahead, in that side's own Instances, else one Instance. The new
//     version counts the Instances already moving to it, may stand its step
//     ahead on the side that moves first inside a batch, may stand the
//     pairable minimum of the side ahead past the line during the other
//     side's last move of a pairing-protocol change, and must stand past
//     the line two ticks to be read; the old version counts the Instances
//     still serving it and may stand past the line until the next batch
//     lands.
//   - T, a side without a partner: a version's serving Instances of one side
//     need a serving Instance of the other side whose pairing protocol pairs
//     with theirs (equal, or either empty). The new version may stand without
//     one while its own batch is in flight, not once it starts another; the
//     old version may stand without one until its own next batch lands.
const (
	invariantLockstep     = "N"
	invariantVersionRatio = "P"
	invariantPartner      = "T"
)

// newVersionSustainTicks is how many consecutive ticks the new version
// stands past the line before P reads it: the two sides of one batch are
// staged a tick apart, as the two controllers create them a pass apart.
const newVersionSustainTicks = 2

// pairingSides are the two sides of the readings, in the order the
// findings list them.
var pairingSides = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}

// sideWords are the prose names of the two sides.
var sideWords = map[v1beta1.ComponentType]string{v1beta1.EngineComponent: "prefill", v1beta1.DecoderComponent: "decode"}

// sideReading is one side on one tick.
type sideReading struct {
	component v1beta1.ComponentType
	// desired is the count the spec asks for now.
	desired int32
	// pushed reports a target revision the side did not run before.
	pushed bool
	// started counts the Instances moving to or on a new revision; finished
	// the ones on it.
	started, finished int32
	// step is the Instances the group's budget admits at once.
	step int32
	// pairableMinimum is the serving Instances with a partner the pairing
	// gate keeps the side at: its count less the group's unavailable budget.
	pairableMinimum int32
	// serving counts, per version, the Instances with a serving pod on it,
	// and protocols lists the pairing protocols those pods carry.
	serving   map[string]int32
	protocols map[string]map[string]bool
	// servingProtocols is every pairing protocol a serving pod of the side
	// carries, on any version.
	servingProtocols map[string]bool
}

// batchesStarted is the batches the side has opened: a batch counts from
// its first start.
func (s sideReading) batchesStarted() int32 {
	return int32(math.Ceil(float64(s.started) / float64(s.step)))
}

// batchesLanded is the batches the side has finished whole.
func (s sideReading) batchesLanded() int32 {
	return s.finished / s.step
}

// standing is one picture that opened on a tick and is still read: the
// tick it opened and the batch counts then.
type standing struct {
	openedAt       int
	landings       int
	batchesStarted int32
	batchesLanded  int32
}

// strandKey names a version's side without a partner.
type strandKey struct {
	version string
	side    v1beta1.ComponentType
}

// ratioWatch reads N, P and T over one scenario's ticks.
type ratioWatch struct {
	defaultTolerance *int32
	// old is, per side, the revision hashes it ran before its push.
	old map[v1beta1.ComponentType]map[string]bool
	// lastFinished is each side's finished count on the previous tick, and
	// landings counts the ticks a side's finished count rose.
	lastFinished map[v1beta1.ComponentType]int32
	landings     int
	// newOverTicks counts the consecutive ticks the new version stood past
	// the line; oldOver is the old version's open standing past it.
	newOverTicks int
	oldOver      *standing
	// stranded is each version's side standing without a partner.
	stranded map[strandKey]*standing
	// leadTicks counts the consecutive ticks a lead stood past the bound,
	// per class.
	leadTicks map[string]int
}

func newRatioWatch(s *replay.Scenario) *ratioWatch {
	return ratioWatchWithTolerance(s.Initial.Config.RatioTolerancePercent)
}

func ratioWatchWithTolerance(tolerance *int32) *ratioWatch {
	return &ratioWatch{
		defaultTolerance: tolerance,
		old:              map[v1beta1.ComponentType]map[string]bool{},
		lastFinished:     map[v1beta1.ComponentType]int32{},
		stranded:         map[strandKey]*standing{},
		leadTicks:        map[string]int{},
	}
}

// pairingGroup is the resolved group listing both sides, with the group as
// the spec declares it; nil when no coordination group lists both.
func pairingGroup(isvc *v1beta1.InferenceService, defaults coordination.GroupDefaults) (*coordination.ResolvedGroup, *v1beta1.RolloutGroup) {
	if isvc == nil || isvc.Spec.Rollout == nil {
		return nil, nil
	}
	for _, g := range coordination.ResolveGroups(isvc.Spec.Rollout, defaults) {
		listed := map[v1beta1.ComponentType]bool{}
		for _, c := range g.Components {
			listed[c] = true
		}
		if listed[v1beta1.EngineComponent] && listed[v1beta1.DecoderComponent] {
			g := g
			return &g, &isvc.Spec.Rollout.Groups[g.Index]
		}
	}
	return nil, nil
}

// stepOf is the Instances the group's budget admits a side at once: the
// budget the group names (its maxUnavailable, its maxSurge, the larger when
// it names both), else the larger of the engine's defaults; at least one.
func stepOf(group *v1beta1.RolloutGroup, pacing v1beta1.CoordinationPacing, desired int32) int32 {
	surge, unavailable := coordination.MaxSurgeBudget(pacing, desired), coordination.MaxUnavailableBudget(pacing, desired)
	step := max(surge, unavailable)
	if group != nil && group.RollingUpdate != nil {
		switch {
		case group.RollingUpdate.MaxUnavailable != nil && group.RollingUpdate.MaxSurge == nil:
			step = unavailable
		case group.RollingUpdate.MaxSurge != nil && group.RollingUpdate.MaxUnavailable == nil:
			step = surge
		}
	}
	return max(step, 1)
}

// allowanceOf is how many Instances past the fleet line a side may stand:
// the tolerance of the side's own count, rounded up, else one.
func allowanceOf(tolerance *int32, desired int32) int32 {
	if tolerance == nil {
		return 1
	}
	return max(1, int32(math.Ceil(float64(*tolerance)*float64(desired)/100-1e-9)))
}

// protocolsPair reports whether two pairing protocols pair: equal, or
// either empty.
func protocolsPair(a, b string) bool {
	return a == "" || b == "" || a == b
}

// protocolChangeInFlight reports a roll whose old and new revisions carry
// two different pairing protocols on either side.
func protocolChangeInFlight(sides map[v1beta1.ComponentType]sideReading) bool {
	for _, s := range sides {
		for old := range s.protocols["old"] {
			for new := range s.protocols["new"] {
				if old != "" && new != "" && old != new {
					return true
				}
			}
		}
	}
	return false
}

// readSide reads one side off its replica and pods against the old set.
func (w *ratioWatch) readSide(c v1beta1.ComponentType, ir *v1beta1.InferenceReplica, pods []*corev1.Pod, group *v1beta1.RolloutGroup, pacing v1beta1.CoordinationPacing) sideReading {
	old := w.old[c]
	isNew := func(name string) bool { return !old[query.RevisionHashFromControllerRevisionName(name)] }
	s := sideReading{
		component:        c,
		desired:          ir.Status.Replicas,
		pushed:           ir.Status.UpdateRevision != "" && isNew(ir.Status.UpdateRevision),
		serving:          map[string]int32{"old": 0, "new": 0},
		protocols:        map[string]map[string]bool{"old": {}, "new": {}},
		servingProtocols: map[string]bool{},
	}
	if ir.Spec.Replicas != nil {
		s.desired = *ir.Spec.Replicas
	}
	s.step = stepOf(group, pacing, s.desired)
	s.pairableMinimum = max(s.desired-coordination.MaxUnavailableBudget(pacing, s.desired), 0)
	for _, row := range ir.Status.InstanceStatuses {
		switch {
		case isNew(row.RunningRevision):
			s.finished++
			s.started++
		case row.TargetRevision != "" && isNew(row.TargetRevision):
			s.started++
		}
	}
	seen := map[string]map[int32]bool{"old": {}, "new": {}}
	for _, pod := range pods {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || !servingPod(pod) {
			continue
		}
		version := "old"
		if !old[pod.Labels[query.LabelRevisionHash]] {
			version = "new"
		}
		protocol := pod.Labels[query.LabelPairingProtocol]
		s.servingProtocols[protocol] = true
		s.protocols[version][protocol] = true
		if !seen[version][index] {
			seen[version][index] = true
			s.serving[version]++
		}
	}
	return s
}

// settled reports a side with every row on its current revision and no
// move open, the moment its old set is taken.
func settled(ir *v1beta1.InferenceReplica) bool {
	if ir.Status.UpdateRevision == "" || ir.Status.CurrentRevision != ir.Status.UpdateRevision {
		return false
	}
	for _, row := range ir.Status.InstanceStatuses {
		if row.RunningRevision != ir.Status.UpdateRevision || (row.TargetRevision != "" && row.TargetRevision != row.RunningRevision) {
			return false
		}
	}
	return true
}

// tickReading is one tick's picture of both sides with the settings the
// readings hold it to.
type tickReading struct {
	sides map[v1beta1.ComponentType]sideReading
	// tolerance is the group's, else the operator's default where a group
	// lists both sides; nil leaves P one Instance.
	tolerance *int32
	// lockstep reports a group with maintainRatio and a tolerance, which N
	// reads.
	lockstep bool
	// applies reports a tick the readings hold: both sides pushed, and
	// neither held back by a Sequential group or a partition.
	applies bool
}

// read takes one tick's picture; false when a side has no replica.
func (w *ratioWatch) read(view replay.TickView) (tickReading, bool) {
	irs := map[v1beta1.ComponentType]*v1beta1.InferenceReplica{}
	for _, c := range pairingSides {
		ir := view.Replicas[c]
		if ir == nil {
			return tickReading{}, false
		}
		irs[c] = ir
		if settled(ir) || w.old[c] == nil {
			w.old[c] = map[string]bool{query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision): true}
		}
	}
	defaults := coordination.GroupDefaults{RatioTolerancePercent: w.defaultTolerance}
	resolved, group := pairingGroup(view.Service, defaults)
	pacing := defaultPacing(defaults)
	if resolved != nil {
		pacing = resolved.Pacing
	}
	r := tickReading{sides: map[v1beta1.ComponentType]sideReading{}}
	for _, c := range pairingSides {
		r.sides[c] = w.readSide(c, irs[c], view.Pods[c], group, pacing)
	}
	landed := false
	for _, c := range pairingSides {
		if r.sides[c].finished > w.lastFinished[c] {
			landed = true
		}
		w.lastFinished[c] = r.sides[c].finished
	}
	if landed {
		w.landings++
	}
	eng, dec := r.sides[v1beta1.EngineComponent], r.sides[v1beta1.DecoderComponent]
	r.applies = eng.pushed && dec.pushed && eng.desired > 0 && dec.desired > 0 &&
		(resolved == nil || resolved.Policy != v1beta1.CoordinationPolicySequential) &&
		irprojector.IRPartition(irs[v1beta1.EngineComponent]) == 0 && irprojector.IRPartition(irs[v1beta1.DecoderComponent]) == 0
	switch {
	case resolved != nil && resolved.Pacing.Type == v1beta1.CoordinationPacingRatioBalanced && resolved.Pacing.RatioTolerancePercent != nil:
		r.tolerance = resolved.Pacing.RatioTolerancePercent
		r.lockstep = true
	case resolved != nil:
		r.tolerance = w.defaultTolerance
	}
	return r, true
}

// Observe reads one tick and returns the findings of N, P and T on it.
func (w *ratioWatch) Observe(view replay.TickView) []replay.Finding {
	_, findings := w.observe(view)
	return findings
}

func (w *ratioWatch) observe(view replay.TickView) (tickReading, []replay.Finding) {
	r, ok := w.read(view)
	if !ok {
		return r, nil
	}
	if !r.applies {
		w.reset()
		return r, nil
	}
	var findings []replay.Finding
	if r.lockstep {
		findings = append(findings, w.lockstepFindings(r.sides, *r.tolerance)...)
	}
	findings = append(findings, w.versionRatio(view.Tick, r.sides, r.tolerance)...)
	findings = append(findings, w.partners(view.Tick, r.sides)...)
	return r, findings
}

// defaultPacing is the pacing the engine fills in for a group that names
// none, for the step of a pair no coordination group lists.
func defaultPacing(defaults coordination.GroupDefaults) v1beta1.CoordinationPacing {
	spec := &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{Components: pairingSides, BlueGreen: &v1beta1.GroupBlueGreen{}}}}
	groups := coordination.ResolveGroups(spec, defaults)
	if len(groups) == 0 {
		return v1beta1.CoordinationPacing{}
	}
	return groups[0].Pacing
}

// reset forgets every open standing: the readings are off until the next
// push of both sides.
func (w *ratioWatch) reset() {
	w.newOverTicks = 0
	w.oldOver = nil
	w.stranded = map[strandKey]*standing{}
	w.leadTicks = map[string]int{}
}

// countOf is a side's Instances in one of N's two readings.
func countOf(s sideReading, reading string) int32 {
	if reading == "finished" {
		return s.finished
	}
	return s.started
}

// leadPastBound is N's arithmetic for one ordered pair: the lead of a over
// b in shares of their counts, and the bound, the tolerance plus one step
// of a over its count.
func leadPastBound(a, b sideReading, tolerance int32, reading string) (lead, bound float64) {
	lead = float64(countOf(a, reading))/float64(a.desired) - float64(countOf(b, reading))/float64(b.desired)
	bound = float64(tolerance)/100 + float64(a.step)/float64(a.desired)
	return lead, bound
}

// lockstepFindings is N on one tick: each side ahead on the new version,
// against the side behind and not yet done, on the finished and on the
// started Instances, sustained two ticks.
func (w *ratioWatch) lockstepFindings(sides map[v1beta1.ComponentType]sideReading, tolerance int32) []replay.Finding {
	var findings []replay.Finding
	seen := map[string]bool{}
	for _, reading := range []string{"finished", "started"} {
		for _, ahead := range pairingSides {
			a, b := sides[ahead], sides[pairingPeerOf(ahead)]
			if countOf(b, reading) >= b.desired {
				continue
			}
			lead, bound := leadPastBound(a, b, tolerance, reading)
			if lead <= bound+1e-9 {
				continue
			}
			class := fmt.Sprintf("%s/lead-past-tolerance[%s,%s]", invariantLockstep, ahead, reading)
			seen[class] = true
			w.leadTicks[class]++
			if w.leadTicks[class] < newVersionSustainTicks {
				continue
			}
			findings = append(findings, replay.Finding{
				Invariant: invariantLockstep,
				Component: ahead,
				Class:     class,
				Detail: fmt.Sprintf("%s has %d of %d Instances %s on the new version while %s has %d of %d: a lead of %.1f points against a tolerance of %d%% plus one step of %d Instance(s) (%.1f points)",
					ahead, countOf(a, reading), a.desired, reading, b.component, countOf(b, reading), b.desired, lead*100, tolerance, a.step, bound*100),
			})
		}
	}
	for class := range w.leadTicks {
		if !seen[class] {
			delete(w.leadTicks, class)
		}
	}
	return findings
}

// pastTheLine is how far a version's picture stands past the fleet line on
// the side that is farther past its allowance: the Instances over, the side,
// and its allowance. The new version is read with newVersion set: each
// side's allowance widens to its step, since the side named first stands
// its whole step ahead inside every batch, and, during a pairing-protocol
// change, by the side's pairable minimum while the other side is on its
// last move, since the pairing gate holds that side's last Instances until
// this one has wholly moved.
func pastTheLine(prefill, decode int32, sides map[v1beta1.ComponentType]sideReading, tolerance *int32, newVersion bool) (over float64, side v1beta1.ComponentType, allowance int32) {
	ne, nd := float64(sides[v1beta1.EngineComponent].desired), float64(sides[v1beta1.DecoderComponent].desired)
	overBy := map[v1beta1.ComponentType]float64{
		v1beta1.EngineComponent:  float64(prefill) - float64(decode)*ne/nd,
		v1beta1.DecoderComponent: float64(decode) - float64(prefill)*nd/ne,
	}
	allowed := func(c v1beta1.ComponentType) int32 {
		a := allowanceOf(tolerance, sides[c].desired)
		if !newVersion {
			return a
		}
		a = max(a, sides[c].step)
		if other := sides[pairingPeerOf(c)]; protocolChangeInFlight(sides) && other.started >= other.desired-other.step {
			a += sides[c].pairableMinimum
		}
		return a
	}
	side = v1beta1.EngineComponent
	for _, c := range pairingSides {
		if overBy[c]-float64(allowed(c)) > overBy[side]-float64(allowed(side)) {
			side = c
		}
	}
	return overBy[side], side, allowed(side)
}

// versionRatio is P on one tick.
func (w *ratioWatch) versionRatio(tick int, sides map[v1beta1.ComponentType]sideReading, tolerance *int32) []replay.Finding {
	var findings []replay.Finding
	eng, dec := sides[v1beta1.EngineComponent], sides[v1beta1.DecoderComponent]
	detail := func(version, how string, prefill, decode int32, over float64, side v1beta1.ComponentType, allowance int32) string {
		other := pairingPeerOf(side)
		counts := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: prefill, v1beta1.DecoderComponent: decode}
		allows := float64(counts[other]) * float64(sides[side].desired) / float64(sides[other].desired)
		return fmt.Sprintf("the %s version holds %d prefill beside %d decode, %s, against a fleet of %d:%d: %d %s allow %.1f %s and %d more, and %d is %.1f over",
			version, prefill, decode, how, eng.desired, dec.desired, counts[other], sideWords[other], allows, sideWords[side], allowance, counts[side], over)
	}
	// The new version, on the Instances moving to it, sustained.
	over, side, allowance := pastTheLine(eng.started, dec.started, sides, tolerance, true)
	if over > float64(allowance)+1e-9 {
		w.newOverTicks++
		if w.newOverTicks >= newVersionSustainTicks {
			findings = append(findings, replay.Finding{
				Invariant: invariantVersionRatio, Component: side,
				Class:  fmt.Sprintf("%s/version-off-the-line[new,%s]", invariantVersionRatio, side),
				Detail: detail("new", "started or serving", eng.started, dec.started, over, side, allowance),
			})
		}
	} else {
		w.newOverTicks = 0
	}
	// The old version, on the Instances still serving it, read once the next
	// batch has landed.
	over, side, allowance = pastTheLine(eng.serving["old"], dec.serving["old"], sides, tolerance, false)
	switch {
	case over <= float64(allowance)+1e-9:
		w.oldOver = nil
	case w.oldOver == nil:
		w.oldOver = &standing{openedAt: tick, landings: w.landings}
	case w.landings > w.oldOver.landings:
		findings = append(findings, replay.Finding{
			Invariant: invariantVersionRatio, Component: side,
			Class: fmt.Sprintf("%s/version-off-the-line[old,%s]", invariantVersionRatio, side),
			Detail: detail("old", "serving", eng.serving["old"], dec.serving["old"], over, side, allowance) +
				fmt.Sprintf(", past the line since tick %d with a batch landed since", w.oldOver.openedAt),
		})
	}
	return findings
}

// partners is T on one tick.
func (w *ratioWatch) partners(tick int, sides map[v1beta1.ComponentType]sideReading) []replay.Finding {
	var findings []replay.Finding
	open := map[strandKey]bool{}
	for _, version := range []string{"old", "new"} {
		for _, c := range pairingSides {
			side, peer := sides[c], sides[pairingPeerOf(c)]
			if side.serving[version] == 0 {
				continue
			}
			var unpaired []string
			for protocol := range side.protocols[version] {
				paired := false
				for other := range peer.servingProtocols {
					if protocolsPair(protocol, other) {
						paired = true
						break
					}
				}
				if !paired {
					unpaired = append(unpaired, protocol)
				}
			}
			if len(unpaired) == 0 {
				continue
			}
			sort.Strings(unpaired)
			key := strandKey{version: version, side: c}
			open[key] = true
			st := w.stranded[key]
			if st == nil {
				w.stranded[key] = &standing{openedAt: tick, batchesStarted: side.batchesStarted(), batchesLanded: side.batchesLanded()}
				continue
			}
			var moved string
			switch {
			case version == "new" && side.batchesStarted() > st.batchesStarted:
				moved = fmt.Sprintf("the %s side started batch %d since", sideWords[c], side.batchesStarted())
			case version == "old" && side.batchesLanded() > st.batchesLanded:
				moved = fmt.Sprintf("the %s side landed batch %d since", sideWords[c], side.batchesLanded())
			default:
				continue
			}
			findings = append(findings, replay.Finding{
				Invariant: invariantPartner, Component: c,
				Class: fmt.Sprintf("%s/side-without-partner[%s,%s]", invariantPartner, version, c),
				Detail: fmt.Sprintf("the %s version has %d %s Instance(s) serving on pairing protocol %q and no %s whose protocol pairs with it, since tick %d; %s",
					version, side.serving[version], sideWords[c], strings.Join(unpaired, ","), sideWords[pairingPeerOf(c)], st.openedAt, moved),
			})
		}
	}
	for key := range w.stranded {
		if !open[key] {
			delete(w.stranded, key)
		}
	}
	return findings
}

// protocolChangeWalks are the walks of both pairing sides that change the
// pairing protocol. T pairs pods by protocol, so it can find a side without
// a partner on these walks alone: where no protocol changes, every pod
// pairs with every pod of the other side.
func protocolChangeWalks() []string {
	var out []string
	for _, tc := range corpus.scenarios {
		components := tc.scenario.Initial.Service.Components
		if components[string(v1beta1.EngineComponent)].Replicas > 0 && components[string(v1beta1.DecoderComponent)].Replicas > 0 && changesPairingProtocol(tc.scenario) {
			out = append(out, tc.name)
		}
	}
	return out
}

// partnerFindingsWithoutDecodePods replays a walk with the decode side's
// pods gone and returns what T finds: every serving prefill pod then
// stands without a partner.
func partnerFindingsWithoutDecodePods(t *testing.T, walk string) []replay.Finding {
	t.Helper()
	var findings []replay.Finding
	watch := newRatioWatch(scenarioNamed(t, walk).scenario)
	observeWalk(t, walk, func(view replay.TickView) {
		for _, f := range watch.Observe(withoutPods(view, v1beta1.DecoderComponent)) {
			if f.Invariant == invariantPartner {
				findings = append(findings, f)
			}
		}
	})
	return findings
}
