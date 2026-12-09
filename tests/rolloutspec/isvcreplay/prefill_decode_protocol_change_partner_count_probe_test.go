package isvcreplay_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A prefill pod serves a request only together with a decode pod that
// speaks the same pairing protocol. While a push changes the protocol, an
// old pod pairs only with an old pod and a new pod only with a new one. A
// service of 24 prefill and 8 decode pods whose last two old decode pods
// leave while six old prefill pods still serve has 18 of 24 prefill pods
// that can take a request, however many pods read Ready.
//
// This file counts partners on the walks of a protocol change. On every
// tick it reads the pods, and for each side and each version it counts the
// pods in rotation that have a pod of the other side in rotation on the
// same protocol. The count never comes from a status the engine writes. An
// Instance with at least one such pod has a partner, and each side must
// keep at least its minimum of those: its count less the stricter of its
// own maxUnavailable and the group's budget, the rule the engine's pairing
// gates hold. Each walk runs under the update strategy its scenario
// declares.
//
// The minimum is read three ways, and the three must agree. The walk's row
// names it. The probe rebuilds it on every tick from the specs the gates
// read, with the engine's own budget arithmetic. And whenever a pairing
// gate holds a step for the minimum, the gate's reason names the number the
// engine computed, and the probe reads it there.

// partnerShortfall is a side of a walk that stands below its minimum, kept
// on the walk's row so that the probe holds the walk to exactly this
// picture: the fewest Instances of the side that keep a partner on any
// tick, the number of ticks the side stands below its minimum, and one
// sentence saying what leaves and what lets it leave.
type partnerShortfall struct {
	side   v1beta1.ComponentType
	fewest int32
	ticks  int
	why    string
}

// partnerCountWalk is one walk of a pairing-protocol change read for the
// partners its pods have: the scenario, the fewest Instances of each side
// that must keep a partner on every tick, and the shortfalls the walk
// shows. A walk with no shortfall keeps both minimums on every tick. A
// named shortfall that the walk does not show fails the probe, so a row
// names exactly the shortfalls its walk shows.
type partnerCountWalk struct {
	name    string
	prefill int32
	decode  int32
	short   []partnerShortfall
}

// minimum is the fewest Instances of side c that must keep a partner.
func (w partnerCountWalk) minimum(c v1beta1.ComponentType) int32 {
	if c == v1beta1.EngineComponent {
		return w.prefill
	}
	return w.decode
}

// shortfall is the shortfall the row names for side c, if it names one.
func (w partnerCountWalk) shortfall(c v1beta1.ComponentType) (partnerShortfall, bool) {
	for _, s := range w.short {
		if s.side == c {
			return s, true
		}
	}
	return partnerShortfall{}, false
}

// versionPartners is one version of one side on one tick: its pods in
// rotation, and how many of them have a partner.
type versionPartners struct {
	partnered int32
	rotation  int32
}

// sidePartners is one side on one tick: the Instances with at least one
// pod in rotation that has a partner, and the pods of each version.
type sidePartners struct {
	instances int32
	versions  map[string]versionPartners
}

// askedDrain is one question the probe puts to the drain gate: an Instance
// whose replacement serves beside its old pod on a tick, the old pods that
// would leave rotation, and the gate's answer, asked in the order the
// engine asks.
type askedDrain struct {
	drainAnswer
	source []string
}

// namedMinimum is a minimum one pairing gate names in a reason: the side a
// step would leave short, and the number the engine computed for it.
type namedMinimum struct {
	side    v1beta1.ComponentType
	minimum int32
}

// partnerTick is one tick as the partner count reads it: per side the
// count the service asks for, the partners counted off the pods, the
// minimum by the gates' own rule where the gates resolve the group on this
// tick, the drains in flight with the drain gate's answers, the update
// gate's answer to each side's first start, the minimums those answers
// name, and the reasons that speak of a minimum the probe cannot read.
type partnerTick struct {
	tick     int
	desired  map[v1beta1.ComponentType]int32
	partners map[v1beta1.ComponentType]sidePartners
	byRule   map[v1beta1.ComponentType]int32
	drains   []askedDrain
	starts   []gateAnswer
	named    []namedMinimum
	unread   []string
	rotation map[string]bool
}

// minimumInAReason matches the minimum a pairing gate names in a reason:
// the side, the minimum, the count the side asks for and the unavailable
// budget the engine applied to it. The word between "its" and "of" is the
// engine's own name for the minimum and is not read.
var minimumInAReason = regexp.MustCompile(`the (engine|decoder) (?:with \d+ pairable serving Instance\(s\), below|below|keeps \d+ of) its \S+ of (\d+) \(desired (\d+) minus maxUnavailable (\d+)\)`)

// budgetInAReason is the phrase every reason that names a minimum carries.
const budgetInAReason = "minus maxUnavailable"

// minimumsNamedIn lists the minimums one gate reason names. It reports
// false for a reason that names a budget in words the pattern does not
// read, or a minimum that is not the count less the budget, so that a
// reworded reason fails the probe instead of passing it by.
func minimumsNamedIn(reason string) ([]namedMinimum, bool) {
	var named []namedMinimum
	for _, m := range minimumInAReason.FindAllStringSubmatch(reason, -1) {
		var numbers [3]int32
		for i, text := range m[2:5] {
			n, err := strconv.ParseInt(text, 10, 32)
			if err != nil {
				return nil, false
			}
			numbers[i] = int32(n)
		}
		minimum, desired, budget := numbers[0], numbers[1], numbers[2]
		if minimum != max(desired-budget, 0) {
			return nil, false
		}
		named = append(named, namedMinimum{side: v1beta1.ComponentType(m[1]), minimum: minimum})
	}
	return named, len(named) == strings.Count(reason, budgetInAReason)
}

// readPartners counts, for both sides, the pods in rotation that have a
// partner. A pod is in rotation when it is Ready and its serving gate is
// open. It has a partner when a pod of the other side is in rotation on
// the same pairing protocol; a pod that carries no protocol pairs with any
// pod in rotation, and any pod pairs with one that carries none.
func readPartners(pods map[v1beta1.ComponentType][]*corev1.Pod) map[v1beta1.ComponentType]sidePartners {
	protocols := map[v1beta1.ComponentType]map[string]bool{}
	for _, c := range pairingSides {
		protocols[c] = map[string]bool{}
		for _, pod := range pods[c] {
			if podreadiness.ReadyAndServing(pod) {
				protocols[c][pod.Labels[query.LabelPairingProtocol]] = true
			}
		}
	}
	out := map[v1beta1.ComponentType]sidePartners{}
	for _, c := range pairingSides {
		peer := protocols[pairingPeerOf(c)]
		side := sidePartners{versions: map[string]versionPartners{}}
		partnered := map[int32]bool{}
		for _, pod := range pods[c] {
			index, ok := query.InstanceIdxFromLabels(pod)
			if !ok || !podreadiness.ReadyAndServing(pod) {
				continue
			}
			version := side.versions[pod.Labels[query.LabelRevisionHash]]
			version.rotation++
			protocol := pod.Labels[query.LabelPairingProtocol]
			if peer[protocol] || (len(peer) > 0 && (protocol == "" || peer[""])) {
				version.partnered++
				partnered[index] = true
			}
			side.versions[pod.Labels[query.LabelRevisionHash]] = version
		}
		side.instances = int32(len(partnered))
		out[c] = side
	}
	return out
}

// minimumByTheGatesRule is the fewest Instances of side c the engine's
// pairing gates keep with a partner, read off the specs the gates read: the
// count the replica asks for, less the stricter of the replica's own
// maxUnavailable and the group's unavailability budget. The members of a
// canary unit carry no group budget, so their own budget stands alone. It
// reports false on a tick where the gates resolve no group for the side:
// before a run records its plan, and on a service with no group.
func minimumByTheGatesRule(view replay.TickView, reads client.Reader, c v1beta1.ComponentType, rules coordination.GroupDefaults) (int32, bool) {
	ir := view.Replicas[c]
	if ir == nil || ir.Spec.Replicas == nil || *ir.Spec.Replicas <= 0 {
		return 0, false
	}
	gate := coordination.ResolveGateContextWithDefaults(context.Background(), reads, view.Service, c, rules)
	if gate.ShortCircuit || gate.Hold {
		return 0, false
	}
	desired := *ir.Spec.Replicas
	budget := desired
	if gate.Scope != coordination.CanaryUnit {
		budget = coordination.MaxUnavailableBudget(gate.Group.Pacing, desired)
	}
	if declared, ok := declaredStrategy(ir); ok && declared.RollingUpdate != nil && declared.RollingUpdate.MaxUnavailable != nil {
		budget = min(budget, utils.ScaledCountFromIntOrString(declared.RollingUpdate.MaxUnavailable, desired, true))
	}
	return max(desired-budget, 0), true
}

// takenOutOfRotation is the view after a drain took the named pods of side
// c out of rotation: each carries the serving gate written closed by the
// surge drain, and still reads Ready, as it does until its kubelet reports.
func takenOutOfRotation(view replay.TickView, c v1beta1.ComponentType, names []string) replay.TickView {
	leaving := map[string]bool{}
	for _, name := range names {
		leaving[name] = true
	}
	held, _ := json.Marshal([]podreadiness.Message{{UserAgent: podreadiness.WriterUpdateSurgeDrain, Key: "drain"}})
	out := view
	out.Pods = map[v1beta1.ComponentType][]*corev1.Pod{}
	for side, pods := range view.Pods {
		if side != c {
			out.Pods[side] = pods
			continue
		}
		for _, pod := range pods {
			if !leaving[pod.Name] {
				out.Pods[side] = append(out.Pods[side], pod)
				continue
			}
			drained := pod.DeepCopy()
			for i := range drained.Status.Conditions {
				if drained.Status.Conditions[i].Type == podreadiness.ConditionType {
					drained.Status.Conditions[i].Status = corev1.ConditionFalse
					drained.Status.Conditions[i].Reason = "NotReady"
					drained.Status.Conditions[i].Message = string(held)
				}
			}
			out.Pods[side] = append(out.Pods[side], drained)
		}
	}
	return out
}

// askDrainsInOrder asks the production drain gate about every Instance
// whose replacement serves beside its old pod, the way the engine asks: one
// Instance at a time, the prefill side's Instances and then the decode
// side's, each released pod taken out of rotation before the next
// question. The gate answers its second question of a tick on the picture
// its first release left, so two releases that are each safe alone show
// what they do together.
func askDrainsInOrder(t *testing.T, view replay.TickView, shape referenceShape, rules coordination.GroupDefaults) []askedDrain {
	t.Helper()
	var out []askedDrain
	applied := view
	for _, c := range pairingSides {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
		for _, index := range servingReplacementInstances(view.Pods[c], ir.Status.UpdateRevision) {
			source := servingPodsOff(applied.Pods[c], index, ir.Status.UpdateRevision)
			allowed, gate, reason := coordination.EvaluatePairingDrain(context.Background(), referenceShapeReader(t, applied, shape), applied.Service, c, target, rules, source)
			out = append(out, askedDrain{drainAnswer: drainAnswer{component: c, instance: index, allowed: allowed, gate: gate, reason: reason}, source: source})
			if allowed {
				applied = takenOutOfRotation(applied, c, source)
			}
		}
	}
	return out
}

// askFirstStarts asks the production update gate, for each side whose
// scenario declares an update strategy, whether the side may start the
// first replacement of a pass: nothing of the side is in flight yet.
func askFirstStarts(view replay.TickView, reads client.Reader, rules coordination.GroupDefaults) []gateAnswer {
	var out []gateAnswer
	for _, c := range pairingSides {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		declared, ok := declaredStrategy(ir)
		if !ok {
			continue
		}
		target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
		allowed, gate, reason := coordination.EvaluateUpdateGate(context.Background(), reads, view.Service, c,
			ir.Status.CurrentRevision, target, nil, rules, workloadtypes.UpdateStrategyType(declared.Type), 0, 0)
		out = append(out, gateAnswer{component: c, allowed: allowed, gate: gate, reason: reason})
	}
	return out
}

// describeSidePartners writes one side of one tick to the record and reads
// it into the tick: the pods by version, the pods in rotation, the partners
// counted off them, and the minimum by the gates' rule.
func describeSidePartners(b *strings.Builder, pt *partnerTick, view replay.TickView, reads client.Reader, c v1beta1.ComponentType, rules coordination.GroupDefaults) {
	ir := view.Replicas[c]
	if ir == nil {
		return
	}
	if ir.Spec.Replicas != nil {
		pt.desired[c] = *ir.Spec.Replicas
	}
	for _, pod := range view.Pods[c] {
		if podreadiness.ReadyAndServing(pod) {
			pt.rotation[pod.Name] = true
		}
	}
	fmt.Fprintf(b, "tick=%d %s pods %s\n", view.Tick, c, podsByVersion(view.Pods[c]))
	side := pt.partners[c]
	hashes := make([]string, 0, len(side.versions))
	for hash := range side.versions {
		hashes = append(hashes, hash)
	}
	sort.Strings(hashes)
	versions := make([]string, 0, len(hashes))
	for _, hash := range hashes {
		versions = append(versions, fmt.Sprintf("%s=%d/%d", hash, side.versions[hash].partnered, side.versions[hash].rotation))
	}
	minimum := "unresolved"
	if n, ok := minimumByTheGatesRule(view, reads, c, rules); ok {
		pt.byRule[c] = n
		minimum = fmt.Sprint(n)
	}
	fmt.Fprintf(b, "tick=%d %s partners instances=%d of %d minimum=%s pods-with-a-partner/in-rotation %s\n", view.Tick, c, side.instances, pt.desired[c], minimum, strings.Join(versions, " "))
}

// readNamedMinimums keeps on the tick every minimum the reason names, and
// the reason itself when it speaks of one the probe cannot read.
func (pt *partnerTick) readNamedMinimums(reason string) {
	named, ok := minimumsNamedIn(reason)
	if !ok {
		pt.unread = append(pt.unread, reason)
	}
	pt.named = append(pt.named, named...)
}

// describePartnerTick reads one tick and renders it for the record: each
// side's pods by version, the partners counted off them, the minimum by
// the gates' rule where the gates resolve the group, the drain gate's
// answer about every old pod whose replacement serves, asked in order, and
// the update gate's answer to each side's first start.
func describePartnerTick(t *testing.T, view replay.TickView, shape referenceShape, rules coordination.GroupDefaults) (string, partnerTick) {
	t.Helper()
	var b strings.Builder
	pt := partnerTick{
		tick:     view.Tick,
		desired:  map[v1beta1.ComponentType]int32{},
		partners: readPartners(view.Pods),
		byRule:   map[v1beta1.ComponentType]int32{},
		rotation: map[string]bool{},
	}
	reads := referenceShapeReader(t, view, shape)
	fmt.Fprintf(&b, "tick=%d now=t+%s\n", view.Tick, view.Now.Sub(replay.DefaultOptions().Start))
	for _, c := range pairingSides {
		describeSidePartners(&b, &pt, view, reads, c, rules)
	}
	pt.drains = askDrainsInOrder(t, view, shape, rules)
	for _, h := range pt.drains {
		answer := "release"
		if !h.allowed {
			answer = "keep gate=" + string(h.gate)
		}
		fmt.Fprintf(&b, "tick=%d drain %s instance=%d source=%s %s reason=%q\n", view.Tick, h.component, h.instance, strings.Join(h.source, ","), answer, h.reason)
		pt.readNamedMinimums(h.reason)
	}
	pt.starts = askFirstStarts(view, reads, rules)
	for _, s := range pt.starts {
		answer := "allow"
		if !s.allowed {
			answer = "hold gate=" + string(s.gate)
		}
		fmt.Fprintf(&b, "tick=%d first-start %s %s reason=%q\n", view.Tick, s.component, answer, s.reason)
		pt.readNamedMinimums(s.reason)
	}
	return b.String(), pt
}

// gatesOfWalk is the shape and the rules the gates are consulted under for
// one walk: the row of the keep-ratio walk probe when the walk is one of
// its rows, and no row otherwise. A walk with no row is consulted on the
// strategy its scenario declares, under no operator rule.
func gatesOfWalk(name string) (referenceShape, coordination.GroupDefaults) {
	for _, walk := range keepRatioWalks {
		if walk.name == name {
			return walk.shape, walk.rules
		}
	}
	return referenceShape{}, coordination.GroupDefaults{}
}

// replayPartnerWalk replays one walk with the observer on and returns the
// ticks the partner count read and their record; the trace must equal the
// golden.
func replayPartnerWalk(t *testing.T, tc loaded, stage func(replay.TickView) replay.TickView) ([]partnerTick, string) {
	t.Helper()
	shape, rules := gatesOfWalk(tc.name)
	var out strings.Builder
	var ticks []partnerTick
	observe := func(view replay.TickView) {
		if stage != nil {
			view = stage(view)
		}
		text, pt := describePartnerTick(t, view, shape, rules)
		out.WriteString(text)
		ticks = append(ticks, pt)
	}
	trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
	}
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if trace != string(want) {
		t.Fatalf("the probe changed the trace of %s", tc.name)
	}
	return ticks, out.String()
}

// partnerFindings reads a walk's ticks against its row and returns what is
// wrong, one sentence each: a minimum on the row that is not the one the
// gates' rule gives or not the one a gate names, a side below its minimum
// that the row does not name, a named shortfall whose numbers the walk no
// longer shows, an old pod that left rotation while the drain gate kept
// it, and an old pod the drain gate released that the walk keeps.
func partnerFindings(walk partnerCountWalk, ticks []partnerTick) []string {
	var findings []string
	for _, c := range pairingSides {
		findings = append(findings, minimumFindings(walk, c, ticks)...)
		findings = append(findings, shortfallFindings(walk, c, ticks)...)
	}
	findings = append(findings, namedMinimumFindings(walk, ticks)...)
	return append(findings, drainFindings(ticks)...)
}

// namedMinimumFindings holds the row's minimums to the numbers the engine
// computed: every minimum a pairing gate names in a reason is the row's,
// and no reason speaks of a minimum in words the probe does not read.
func namedMinimumFindings(walk partnerCountWalk, ticks []partnerTick) []string {
	var findings []string
	for _, pt := range ticks {
		for _, reason := range pt.unread {
			findings = append(findings, fmt.Sprintf("tick %d: a gate's reason names a minimum in words the probe does not read: %s", pt.tick, reason))
		}
		for _, named := range pt.named {
			if named.minimum != walk.minimum(named.side) {
				findings = append(findings, fmt.Sprintf("tick %d: a pairing gate names a minimum of %d Instances with a partner for the %s side, and the row holds the side to %d", pt.tick, named.minimum, sideWords[named.side], walk.minimum(named.side)))
			}
		}
	}
	return findings
}

// minimumFindings holds the row's minimum for side c to the gates' own
// rule on every tick where the gates resolve the group.
func minimumFindings(walk partnerCountWalk, c v1beta1.ComponentType, ticks []partnerTick) []string {
	var findings []string
	resolved := false
	for _, pt := range ticks {
		byRule, ok := pt.byRule[c]
		if !ok {
			continue
		}
		resolved = true
		if byRule != walk.minimum(c) {
			findings = append(findings, fmt.Sprintf("tick %d: the row holds the %s side to %d Instances with a partner, and the gates' rule gives %d under the strategy the scenario declares", pt.tick, sideWords[c], walk.minimum(c), byRule))
			break
		}
	}
	if !resolved {
		findings = append(findings, fmt.Sprintf("the gates resolve no group for the %s side on any tick, so the row's minimum of %d is held to nothing", sideWords[c], walk.minimum(c)))
	}
	return findings
}

// shortfallFindings counts the ticks side c stands below its minimum and
// holds them to the row: none without a named shortfall, and exactly the
// named numbers with one.
func shortfallFindings(walk partnerCountWalk, c v1beta1.ComponentType, ticks []partnerTick) []string {
	minimum := walk.minimum(c)
	fewest, short := minimum, []string{}
	for _, pt := range ticks {
		have := pt.partners[c].instances
		if have >= minimum {
			continue
		}
		fewest = min(fewest, have)
		short = append(short, fmt.Sprintf("tick %d: %d of %d %s Instances have a partner", pt.tick, have, pt.desired[c], sideWords[c]))
	}
	named, ok := walk.shortfall(c)
	switch {
	case !ok && len(short) > 0:
		return []string{fmt.Sprintf("the %s side stands below its minimum of %d Instances with a partner on %d tick(s), and the row names no shortfall:\n  %s", sideWords[c], minimum, len(short), strings.Join(short, "\n  "))}
	case ok && len(short) == 0:
		return []string{fmt.Sprintf("the row names a shortfall of the %s side that the walk does not show; remove it from the row: %s", sideWords[c], named.why)}
	case ok && (named.fewest != fewest || named.ticks != len(short)):
		return []string{fmt.Sprintf("the row names a shortfall of the %s side down to %d Instances on %d tick(s), and the walk shows %d on %d:\n  %s", sideWords[c], named.fewest, named.ticks, fewest, len(short), strings.Join(short, "\n  "))}
	}
	return nil
}

// drainFindings holds every old pod the drain gate was asked about to the
// gate's answer on the tick before: an old pod the gate kept still serves,
// and an old pod the gate released has left rotation.
func drainFindings(ticks []partnerTick) []string {
	var findings []string
	for i := 1; i < len(ticks); i++ {
		prev, cur := ticks[i-1], ticks[i]
		for _, h := range prev.drains {
			gone := true
			for _, name := range h.source {
				if cur.rotation[name] {
					gone = false
				}
			}
			switch {
			case gone && !h.allowed:
				findings = append(findings, fmt.Sprintf("tick %d: the old pod of %s Instance %d leaves rotation, and on tick %d the drain gate kept it under %s: %s", cur.tick, sideWords[h.component], h.instance, prev.tick, h.gate, h.reason))
			case !gone && h.allowed:
				findings = append(findings, fmt.Sprintf("tick %d: the old pod of %s Instance %d still serves, and on tick %d the drain gate released it; the walk is short of what the engine does", cur.tick, sideWords[h.component], h.instance, prev.tick))
			}
		}
	}
	return findings
}

// TestProtocolChangeWalksKeepAPartnerForEveryPod replays each walk with
// the observer on, records per tick the pods of both sides, the partners
// counted off them and the drain gate's answers asked in order, holds the
// record to golden/<scenario>.partners, and holds the walk to its row.
func TestProtocolChangeWalksKeepAPartnerForEveryPod(t *testing.T) {
	for _, walk := range partnerCountWalks {
		tc := scenarioNamed(t, walk.name)
		t.Run(walk.name, func(t *testing.T) {
			ticks, record := replayPartnerWalk(t, tc, nil)
			holdGateRecord(t, filepath.Join("golden", walk.name+".partners"), walk.name, record)
			for _, finding := range partnerFindings(walk, ticks) {
				t.Error(finding)
			}
		})
	}
}

// partnerCountControl is one break staged on a walk that keeps its
// minimums: on one tick, an old pod that the drain gate keeps leaves
// rotation all the same. The count must refuse the walk with the finding
// the row names.
type partnerCountControl struct {
	walk    string
	tick    int
	leaving v1beta1.ComponentType
	want    string
}

// partnerCountControls are the staged breaks. The walk is one whose last
// old decode pod the drain gate keeps for many ticks while nine old prefill
// pods still serve; the break is staged on the second of those ticks, so
// the tick before carries the gate's answer.
var partnerCountControls = []partnerCountControl{
	{
		walk:    "ten-two-surge-one-at-a-time-tolerance-twenty-decoder-first-slow-prefill-protocol-change",
		tick:    13,
		leaving: v1beta1.DecoderComponent,
		want:    "tick 13: 1 of 10 prefill Instances have a partner",
	},
}

// TestPartnerCountRefusesAnOldPodThatLeavesBeforeItsPartners stages each
// control's break on the pods the count reads and holds the count to the
// refusal: the side whose partner left stands below its minimum on the
// staged tick, and the pod left while the drain gate kept it.
func TestPartnerCountRefusesAnOldPodThatLeavesBeforeItsPartners(t *testing.T) {
	for _, control := range partnerCountControls {
		t.Run(control.walk, func(t *testing.T) {
			walk, ticks, staged := stagedBreak(t, control)
			if staged == "" {
				t.Fatalf("tick %d has no old %s pod that the drain gate keeps, so the control staged nothing", control.tick, sideWords[control.leaving])
			}
			findings := strings.Join(partnerFindings(walk, ticks), "\n")
			for _, want := range []string{
				"the row names no shortfall",
				control.want,
				fmt.Sprintf("tick %d: the old pod of %s Instance", control.tick, sideWords[control.leaving]),
			} {
				if !strings.Contains(findings, want) {
					t.Errorf("with %s out of rotation on tick %d the count must report %q, and it reports:\n%s", staged, control.tick, want, findings)
				}
			}
		})
	}
}

// stagedBreak stages one control's break on the pods the count reads. It
// returns the walk's row, the ticks as the count then reads them, and the
// pods it took out of rotation, none when the tick has no old pod that the
// drain gate keeps.
func stagedBreak(t *testing.T, control partnerCountControl) (walk partnerCountWalk, ticks []partnerTick, staged string) {
	t.Helper()
	tc := scenarioNamed(t, control.walk)
	walk = partnerCountWalkNamed(t, control.walk)
	if len(walk.short) > 0 {
		t.Fatalf("the control needs a walk that keeps its minimums, and the row of %s names a shortfall", control.walk)
	}
	shape, rules := gatesOfWalk(control.walk)
	stage := func(view replay.TickView) replay.TickView {
		if view.Tick != control.tick {
			return view
		}
		for _, h := range askDrainsInOrder(t, view, shape, rules) {
			if h.component == control.leaving && !h.allowed {
				staged = strings.Join(h.source, ",")
				return takenOutOfRotation(view, h.component, h.source)
			}
		}
		return view
	}
	ticks, _ = replayPartnerWalk(t, tc, stage)
	return walk, ticks, staged
}

// shortTickFindings is what the count alone finds on a walk: each side's
// ticks below its minimum, held to the row. The declaration's control reads
// these and nothing else, so a count that misses a short tick cannot pass
// the control on what the probe reads beside the count.
func shortTickFindings(walk partnerCountWalk, ticks []partnerTick) []string {
	var findings []string
	for _, c := range pairingSides {
		findings = append(findings, shortfallFindings(walk, c, ticks)...)
	}
	return findings
}

// The count holds the pairing minimum on every walk whose row names no
// shortfall. A row that names one accepts the break its walk records, so
// the count holds nothing on that walk and the declaration lists it apart.
// The control stages a break on a walk the count holds and takes the short
// ticks the count reports, and nothing else, for the refusal.
func init() {
	declareHeld(heldReading{
		Reading: readingPairableCapacity, Probe: "TestProtocolChangeWalksKeepAPartnerForEveryPod", By: "partnerFindings",
		Counts:  "counts, per side and tick, off the pods alone, the Instances with a pod in rotation beside a pod of the other side in rotation on the same protocol, against the side's count less the stricter of its own maxUnavailable and the group's budget.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string { return partnerCountWalksWhere(false) },
		Named: func() []string { return partnerCountWalksWhere(true) },
		Refuses: func(t *testing.T) []string {
			for _, control := range partnerCountControls {
				walk, ticks, _ := stagedBreak(t, control)
				if short := shortTickFindings(walk, ticks); len(short) > 0 {
					return short
				}
			}
			return nil
		},
	})
}

// partnerCountWalksWhere lists the rows' walks by whether the row names a
// shortfall.
func partnerCountWalksWhere(short bool) []string {
	var out []string
	for _, walk := range partnerCountWalks {
		if (len(walk.short) > 0) == short {
			out = append(out, walk.name)
		}
	}
	return out
}

// partnerCountWalkNamed is the row of one walk.
func partnerCountWalkNamed(t *testing.T, name string) partnerCountWalk {
	t.Helper()
	for _, walk := range partnerCountWalks {
		if walk.name == name {
			return walk
		}
	}
	t.Fatalf("no row of the partner count names %s", name)
	return partnerCountWalk{}
}

// The breaks the rows name, one sentence each. Both are the walks' own and
// no serving fault. The engine asks its update gate and its drain gate once
// per Instance, and those gates keep the minimum. A canary walk lands a
// whole step of one side in one call and asks no gate, so only the walk
// shows the pass between the two sides, and no time passes on its clock.
const (
	canaryStepLeavesPrefillPodsBehind = "Only the walk shows this: it lands a canary step's decode pods in one call, a pass before its prefill pods, where the engine asks its gates once per Instance, so the prefill pods of the version the decode pods left have no partner for that pass."
	canaryStepLandsDecodePodsAlone    = "Only the walk shows this: it lands a canary step's decode pods in one call, a pass before its prefill pods, where the engine asks its gates once per Instance, so the new decode pods have no prefill pod on their protocol for that pass."
)

// partnerCountWalks are the walks the probe reads: walks of a
// pairing-protocol change, each held to the pairing minimum its row names.
// The first fifteen run under a group that pauses for no canary; the last
// nine are canary walks, whose members keep their own budget alone.
var partnerCountWalks = []partnerCountWalk{
	{name: "twelve-twelve-surge-and-recreate-ten-percent-tolerance-ten-engine-first-slow-prefill-protocol-change", prefill: 12, decode: 10},
	{name: "thirteen-eleven-surge-whole-fleet-tolerance-five-both-rules-slow-decode-protocol-change", prefill: 13, decode: 11},
	{name: "two-six-recreate-and-surge-twenty-percent-tolerance-zero-decoder-first-slow-decode-protocol-change", prefill: 1, decode: 6},
	{name: "twelve-four-recreate-and-surge-twenty-five-percent-tolerance-one-hundred-both-rules-slow-prefill-protocol-change", prefill: 9, decode: 4},
	{name: "three-three-recreate-and-surge-two-at-a-time-tolerance-twenty-no-rules-slow-decode-protocol-change", prefill: 2, decode: 3},
	{name: "six-two-recreate-thirty-four-percent-default-tolerance-decoder-first-slow-decode-protocol-change", prefill: 4, decode: 1},
	{name: "twelve-eight-recreate-and-surge-fifty-percent-tolerance-zero-ratio-rule-only-slow-decode-protocol-change", prefill: 9, decode: 8},
	{name: "fifteen-fifteen-surge-and-recreate-one-at-a-time-tolerance-five-engine-first-slow-prefill-protocol-change", prefill: 15, decode: 14},
	{name: "ten-two-surge-one-at-a-time-tolerance-twenty-decoder-first-slow-prefill-protocol-change", prefill: 10, decode: 2},
	{name: "sixteen-eight-recreate-thirty-four-percent-tolerance-zero-decoder-first-slow-decode-protocol-change", prefill: 12, decode: 6},
	{name: "twenty-one-fourteen-recreate-and-surge-whole-fleet-tolerance-one-hundred-engine-first-slow-prefill-protocol-change", prefill: 15, decode: 14},
	{name: "twenty-four-eight-surge-thirty-four-percent-tolerance-zero-no-rules-slow-prefill-protocol-change", prefill: 24, decode: 8},
	{name: "five-five-surge-whole-fleet-tolerance-ten-both-rules-slow-prefill-protocol-change", prefill: 5, decode: 5},
	{name: "two-six-recreate-whole-fleet-tolerance-ten-both-rules-slow-prefill-protocol-change", prefill: 1, decode: 4},
	{name: "twelve-four-recreate-whole-fleet-tolerance-five-decoder-first-slow-prefill-protocol-change", prefill: 9, decode: 3},
	{name: "thirty-ten-canary-protocol-changed-before-the-push", prefill: 27, decode: 9},
	{name: "twelve-eight-canary-protocol-retargeted-under-the-pre-step-hold", prefill: 12, decode: 8, short: []partnerShortfall{
		{side: v1beta1.EngineComponent, fewest: 8, ticks: 2, why: canaryStepLeavesPrefillPodsBehind},
		{side: v1beta1.DecoderComponent, fewest: 5, ticks: 2, why: canaryStepLandsDecodePodsAlone},
	}},
	{name: "thirty-ten-canary-held-final-protocol-retargeted-behind-the-held-gate", prefill: 27, decode: 9, short: []partnerShortfall{
		{side: v1beta1.EngineComponent, fewest: 19, ticks: 1, why: canaryStepLeavesPrefillPodsBehind},
	}},
	{name: "thirty-ten-canary-protocol-retargeted-in-the-drain-window", prefill: 30, decode: 10, short: []partnerShortfall{
		{side: v1beta1.EngineComponent, fewest: 19, ticks: 1, why: canaryStepLeavesPrefillPodsBehind},
		{side: v1beta1.DecoderComponent, fewest: 9, ticks: 2, why: canaryStepLandsDecodePodsAlone},
	}},
	{name: "twelve-eight-canary-protocol-retargeted-at-the-final-step", prefill: 10, decode: 7, short: []partnerShortfall{
		{side: v1beta1.EngineComponent, fewest: 8, ticks: 1, why: canaryStepLeavesPrefillPodsBehind},
	}},
	{name: "twelve-eight-canary-protocol-retargeted-while-staging", prefill: 12, decode: 8, short: []partnerShortfall{
		{side: v1beta1.DecoderComponent, fewest: 7, ticks: 1, why: canaryStepLandsDecodePodsAlone},
	}},
	{name: "thirty-ten-canary-protocol-retargeted-during-the-timed-wait", prefill: 27, decode: 9, short: []partnerShortfall{
		{side: v1beta1.EngineComponent, fewest: 24, ticks: 1, why: canaryStepLeavesPrefillPodsBehind},
	}},
	{name: "thirty-ten-canary-manual-steps-protocol-retargeted-at-the-manual-step", prefill: 30, decode: 10, short: []partnerShortfall{
		{side: v1beta1.EngineComponent, fewest: 24, ticks: 1, why: canaryStepLeavesPrefillPodsBehind},
		{side: v1beta1.DecoderComponent, fewest: 9, ticks: 2, why: canaryStepLandsDecodePodsAlone},
	}},
	{name: "twelve-eight-canary-metric-protocol-retargeted-at-the-metric-step", prefill: 10, decode: 7},
}
