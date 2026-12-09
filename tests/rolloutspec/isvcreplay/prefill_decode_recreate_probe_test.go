package isvcreplay_test

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/validation"
)

// prefillDecodeRecreateScenarios are the whole-service prefill/decode
// recreate timelines the gate probe reads: six prefill pods rolled three
// at a time and two decode pods rolled one at a time, the decode
// replacement Ready first.
var prefillDecodeRecreateScenarios = []string{
	"prefill-decode-recreate-per-component-fast-decode-slow-prefill",
	"prefill-decode-recreate-ratio-tolerance-fifty-fast-decode-slow-prefill",
	"prefill-decode-recreate-ratio-tolerance-twenty-first-decode-drain",
	"prefill-decode-recreate-per-component-with-pairing-protocol",
	"manager-restart-prefill-decode-first-batch-open",
	"manager-restart-prefill-decode-between-batches",
}

// probeShape is one prefill/decode shape the gate probe asks about: the
// mechanism every start runs on, the step of each side, whether the replica
// copies declare that step as their own rollingUpdate field (else the
// group's default is the step), each side's own maxUnavailable when the
// shape declares one (the pair floor the pairing gates hold), and the
// words a verdict line uses for the start and for the starts already taken
// in the wake-up.
type probeShape struct {
	retryFailed bool // ask about the failed instance when the walk retries it
	strategy    workloadtypes.UpdateStrategyType
	budgets     map[v1beta1.ComponentType]int32
	declared    bool
	unavailable map[v1beta1.ComponentType]int32
	start       string
	already     string
	// defaults are the operator's group defaults the gate runs with: the
	// prefill/decode settings and the default tolerance.
	defaults coordination.GroupDefaults
	// perSide names a side's own mechanism where it differs from strategy:
	// the ratio-band shape patches its prefill pods in place beside a decode
	// side recreated one at a time, the pair this tree hands to the band.
	perSide map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType
}

// mechanism is the start mechanism the probe asks about for c.
func (s probeShape) mechanism(c v1beta1.ComponentType) workloadtypes.UpdateStrategyType {
	if m, ok := s.perSide[c]; ok {
		return m
	}
	return s.strategy
}

// words are the verdict line's words for a start of c and for the starts
// already taken in the wake-up.
func (s probeShape) words(c v1beta1.ComponentType) (start, already string) {
	m, ok := s.perSide[c]
	if !ok {
		return s.start, s.already
	}
	switch m {
	case workloadtypes.UpdateStrategySurgeThenDrain:
		return "surge-start", "surges-already-open"
	case workloadtypes.UpdateStrategyInPlaceIfPossible, workloadtypes.UpdateStrategyInPlaceOnly:
		return "in-place-start", "pods-already-out"
	}
	return "recreate-start", "pods-already-out"
}

// recreateShape is the prefill/decode recreate shape: six prefill pods
// rolled three at a time and two decode pods one at a time. The replay's
// replica projection carries no update strategy, so the probe writes the
// strategy and the budgets onto its copy of each replica before it asks the
// gate, the way the replica controller would read them off the service spec.
var recreateShape = probeShape{
	strategy: workloadtypes.UpdateStrategyRecreatePod,
	budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 1},
	declared: true,
	start:    "recreate-start",
	already:  "pods-already-out",
}

// TestPrefillDecodeRecreateGateProbe replays the prefill/decode recreate
// scenarios with the observer on and records, after every pass, the pods
// of each Component by version with their Ready and serving flags, the
// replica counters, the group phase, and the answer the production update
// gate gives a RecreatePod start of each Component, asked once per pod the
// Component could take out in one wake-up. The gate reads the group's
// budget, not a Component's own maxUnavailable, which the replica controller
// enforces on its own; so a line with pods-already-out above the side's own
// budget is the coordination gate's answer alone. The record is held to
// golden/<scenario>.gates like a trace: it describes what the gates answer
// on this state. On top of the record, assertBatchStep holds one answer to
// the batch step, the rule that keeps the two sides in step.
//
// The member stand-in promotes a row only when its old pods are gone, so a
// side whose new pods are Ready still reads as unserved to the gate until
// then; the record shows the gate's reading of that stand-in state, and
// the stand-in's starts are the ones the gate counts, not the pods-already-
// out of the question.
func TestPrefillDecodeRecreateGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, name := range prefillDecodeRecreateScenarios {
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		t.Run(name, func(t *testing.T) {
			parallelRow(t)
			ticks := recordGateProbe(t, tc, recreateShape)
			assertBatchStep(t, name, ticks)
		})
	}
}

// gateAnswer is one answer of the gate the probe recorded, with the
// event the gate raised on the service while answering, if any.
type gateAnswer struct {
	retry     bool
	component v1beta1.ComponentType
	inFlight  int32
	allowed   bool
	gate      v1beta1.RolloutHoldGate
	reason    string
	event     string
}

// probeTick is what the batch-step assertion reads off one tick: whether a
// run is pinned, per Component the Instances the roll has started (on the
// target, moving to it, or whose move ended), the Instances serving on the
// target, the Instances whose move toward it ended without serving, read
// as the engine reads a published row, and whether the Component's retry
// record for its target is Held; the first group's phase and message; and
// per replica the partition and rollback revision it carries and whether
// its status was written for the spec it holds.
type probeTick struct {
	tick         int
	planRecorded bool
	started      map[v1beta1.ComponentType]int32
	promoted     map[v1beta1.ComponentType]int32
	ended        map[v1beta1.ComponentType]int32
	held         map[v1beta1.ComponentType]bool
	// recorded is whether a retry record for the replica's update revision
	// stands in any state: the schedule counted a failure and owns the
	// next try, so an ended attempt counts as ended for the batch step.
	recorded     map[v1beta1.ComponentType]bool
	groupPhase   v1beta1.CoordinationPhase
	groupMessage string
	verdicts     []gateAnswer
	desired      map[v1beta1.ComponentType]int32
	// partition is the partition each replica carries, rollbackTo the
	// rollback revision it carries, empty when it carries none, and fresh
	// whether its status was written for the spec it holds.
	partition  map[v1beta1.ComponentType]int32
	rollbackTo map[v1beta1.ComponentType]string
	fresh      map[v1beta1.ComponentType]bool
}

func probeTickOf(view replay.TickView, verdicts []gateAnswer) probeTick {
	pt := probeTick{
		tick:         view.Tick,
		planRecorded: view.Service.Status.Rollout != nil && view.Service.Status.Rollout.ActiveRun != nil,
		started:      map[v1beta1.ComponentType]int32{},
		promoted:     map[v1beta1.ComponentType]int32{},
		ended:        map[v1beta1.ComponentType]int32{},
		held:         map[v1beta1.ComponentType]bool{},
		recorded:     map[v1beta1.ComponentType]bool{},
		verdicts:     verdicts,
		desired:      map[v1beta1.ComponentType]int32{},
		partition:    map[v1beta1.ComponentType]int32{},
		rollbackTo:   map[v1beta1.ComponentType]string{},
		fresh:        map[v1beta1.ComponentType]bool{},
	}
	if groups := view.Service.Status.RolloutCoordination; groups != nil && len(groups.Groups) > 0 {
		pt.groupPhase, pt.groupMessage = groups.Groups[0].Phase, groups.Groups[0].Message
	}
	for c, ir := range view.Replicas {
		target := ir.Status.UpdateRevision
		pt.desired[c] = ir.Status.Replicas
		if _, ok := irprojector.HeldRetryBlock(&ir.Status, target); ok {
			pt.held[c] = true
		}
		if _, ok := irprojector.RetryBlockFor(&ir.Status, target); ok {
			pt.recorded[c] = true
		}
		pt.partition[c] = irprojector.IRPartition(ir)
		pt.rollbackTo[c] = rollbackTargetOf(ir)
		pt.fresh[c] = ir.Status.ObservedGeneration == ir.Generation
		for _, row := range ir.Status.InstanceStatuses {
			switch {
			case row.RunningRevision == target:
				pt.promoted[c]++
				pt.started[c]++
			case row.TargetRevision == target:
				pt.started[c]++
				if v1beta1convert.InstanceStatusToWorkload(row).Phase == workloadtypes.InstancePhaseFailed {
					pt.ended[c]++
				}
			}
		}
	}
	return pt
}

// open is the Instances of c whose move toward the target is in flight.
func (pt probeTick) open(c v1beta1.ComponentType) int32 {
	return pt.started[c] - pt.promoted[c] - pt.ended[c]
}

// verdict is the gate's answer to one more drain of c with inFlight pods
// already out this wake-up.
func (pt probeTick) answer(c v1beta1.ComponentType, inFlight int32) (gateAnswer, bool) {
	return pt.startAnswer(c, inFlight, false)
}

func (pt probeTick) startAnswer(c v1beta1.ComponentType, inFlight int32, retry bool) (gateAnswer, bool) {
	for _, v := range pt.verdicts {
		if v.component == c && v.inFlight == inFlight && v.retry == retry {
			return v, true
		}
	}
	return gateAnswer{}, false
}

// assertBatchStep holds the record to the batch step on the one picture
// every rolling scenario here passes through: one decode Instance has
// started (its new pod Ready or still starting) while none of the first
// three new prefill pods serves, and the decode side asks to take its
// second old pod out. That drain opens decode batch 2, which waits for
// prefill batch 1 to serve. In the first-decode-drain scenario nothing is
// staged and the question is the decode side's first drain: it opens batch
// 1 beside prefill batch 1 and is admitted, the serving band having no say
// over a group whose members all roll drain-first.
func assertBatchStep(t *testing.T, name string, ticks []probeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	if name == "prefill-decode-recreate-ratio-tolerance-twenty-first-decode-drain" {
		asked := 0
		for _, pt := range ticks {
			if !pt.planRecorded {
				continue
			}
			v, ok := pt.answer(dec, 0)
			if !ok {
				continue
			}
			asked++
			if !v.allowed {
				t.Errorf("tick %d: the decode side's first drain opens batch 1 beside prefill batch 1 and must be admitted; got gate=%s reason=%q", pt.tick, v.gate, v.reason)
			}
		}
		if asked == 0 {
			t.Fatalf("%s: no tick with the run pinned asked the gate about the decode side", name)
		}
		return
	}
	window := 0
	for _, pt := range ticks {
		if pt.started[dec] != 1 || pt.promoted[eng] >= 3 {
			continue
		}
		window++
		v, ok := pt.answer(dec, 0)
		if !ok {
			t.Fatalf("tick %d: the decode side was not asked", pt.tick)
		}
		if v.allowed || v.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(v.reason, "decoder batch 2 waits for engine batch 1 to serve") {
			t.Errorf("tick %d: the decode side's second drain must wait for prefill batch 1 under the Ratio gate; got allowed=%v gate=%s reason=%q", pt.tick, v.allowed, v.gate, v.reason)
		}
	}
	if window == 0 {
		t.Fatalf("%s: no tick shows one decode Instance started while prefill batch 1 is unserved; the scenario no longer drives the picture", name)
	}
}

// A failed instance still carries the revision it tried. A fresh request can
// stand for any untouched instance because none has an earlier start to retry.
func (s probeShape) retryIndex(ir *v1beta1.InferenceReplica, target string) *int32 {
	if !s.retryFailed {
		return nil
	}
	rows := ir.Status.InstanceStatuses
	for i := range rows {
		row := &rows[i]
		if row.TargetRevision == target && v1beta1convert.InstanceStatusToWorkload(*row).Phase == workloadtypes.InstancePhaseFailed {
			return &row.Index
		}
	}
	return nil
}

// describeTick renders one tick of the probe for the shape and returns the
// gate's answers on it.
func describeTick(t *testing.T, view replay.TickView, shape probeShape) (string, []gateAnswer) {
	t.Helper()
	var b strings.Builder
	var verdicts []gateAnswer
	at := view.Now.Sub(replay.DefaultOptions().Start)
	fmt.Fprintf(&b, "tick=%d now=t+%s\n", view.Tick, at)
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		fmt.Fprintf(&b, "tick=%d %s pods %s\n", view.Tick, c, podsByVersion(view.Pods[c]))
		fmt.Fprintf(&b, "tick=%d %s replica current=%s update=%s replicas=%d ready=%d serving=%d updated=%d\n", view.Tick, c,
			query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision), query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision),
			ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.UpdatedReplicas)
	}
	fmt.Fprintf(&b, "tick=%d group %s\n", view.Tick, groupSummary(view.Service))
	reads := probeReader(t, view, shape)
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		// The roll's target is the rollback revision while the replica
		// carries one, else the update revision, as the replica controller
		// hands it to the gate.
		targetName := rollbackTargetOf(ir)
		if targetName == "" {
			targetName = ir.Status.UpdateRevision
		}
		target := revisionNamed(view, ir.Namespace, targetName)
		current := ir.Status.CurrentRevision
		verdicts = append(verdicts, writeStartAnswers(&b, view, reads, c, current, target, shape, nil)...)
		if index := shape.retryIndex(ir, targetName); index != nil {
			verdicts = append(verdicts, writeStartAnswers(&b, view, reads, c, current, target, shape, index)...)
		}
	}
	return b.String(), verdicts
}

// A fresh instance and a retry can get different answers on the same tick.
func writeStartAnswers(b *strings.Builder, view replay.TickView, reads client.Reader, c v1beta1.ComponentType, current string, target *appsv1.ControllerRevision, shape probeShape, index *int32) []gateAnswer {
	var answers []gateAnswer
	mechanism := shape.mechanism(c)
	start, already := shape.words(c)
	if index != nil {
		start = fmt.Sprintf("retry instance=%d", *index)
	}
	for inFlight := int32(0); inFlight <= shape.budgets[c]; inFlight++ {
		inFlightSurge, inFlightUnavail := int32(0), inFlight
		if mechanism == workloadtypes.UpdateStrategySurgeThenDrain {
			inFlightSurge, inFlightUnavail = inFlight, 0
		}
		// The gate says some admissions out loud on the service; the
		// record keeps what it said beside the answer.
		rec := record.NewFakeRecorder(8)
		allowed, gate, reason := coordination.EvaluateInstanceUpdateGate(context.Background(), reads, view.Service, c,
			index, current, target, rec, shape.defaults, mechanism, inFlightSurge, inFlightUnavail, nil)
		event := ""
		select {
		case event = <-rec.Events:
		default:
		}
		answers = append(answers, gateAnswer{retry: index != nil, component: c, inFlight: inFlight, allowed: allowed, gate: gate, reason: reason, event: event})
		decision := "allow"
		if !allowed {
			decision = "deny gate=" + string(gate)
		}
		line := fmt.Sprintf("tick=%d gate %s %s %s=%d %s reason=%q", view.Tick, c, start, already, inFlight, decision, reason)
		if event != "" {
			line += fmt.Sprintf(" event=%q", event)
		}
		fmt.Fprintln(b, line)
	}
	return answers
}

// rollbackTargetOf is the rollback revision a replica carries, empty when
// it carries none.
func rollbackTargetOf(ir *v1beta1.InferenceReplica) string {
	if ir.Spec.Pacing != nil && ir.Spec.Pacing.RollbackToRevision != nil {
		return *ir.Spec.Pacing.RollbackToRevision
	}
	return ""
}

// podsByVersion lists a Component's pods grouped by revision hash, each
// with its Ready and serving flags.
func podsByVersion(pods []*corev1.Pod) string {
	groups := map[string][]string{}
	for _, pod := range pods {
		hash := pod.Labels[query.LabelRevisionHash]
		flags := "notReady"
		if podreadiness.IsPodReady(pod) {
			flags = "Ready"
		}
		serving := "notServing"
		for _, cond := range pod.Status.Conditions {
			if cond.Type == query.ServingConditionType && cond.Status == corev1.ConditionTrue {
				serving = "serving"
			}
		}
		groups[hash] = append(groups[hash], fmt.Sprintf("%s:%s/%s", pod.Name, flags, serving))
	}
	hashes := make([]string, 0, len(groups))
	for h := range groups {
		hashes = append(hashes, h)
	}
	sort.Strings(hashes)
	parts := make([]string, 0, len(hashes))
	for _, h := range hashes {
		sort.Strings(groups[h])
		parts = append(parts, h+"=["+strings.Join(groups[h], " ")+"]")
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, " ")
}

// groupSummary renders the first coordination group's phase and ratio
// anchor, and whether a run is pinned.
func groupSummary(isvc *v1beta1.InferenceService) string {
	pinned := "run=unpinned"
	if isvc.Status.Rollout != nil && isvc.Status.Rollout.ActiveRun != nil {
		pinned = "run=pinned"
	}
	if isvc.Status.RolloutCoordination == nil || len(isvc.Status.RolloutCoordination.Groups) == 0 {
		return "phase=none " + pinned
	}
	g := isvc.Status.RolloutCoordination.Groups[0]
	anchor := "nil"
	if g.ObservedRatio != nil && len(g.ObservedRatio.Original) > 0 {
		keys := make([]string, 0, len(g.ObservedRatio.Original))
		for k := range g.ObservedRatio.Original {
			keys = append(keys, string(k))
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s:%d", k, g.ObservedRatio.Original[v1beta1.ComponentType(k)]))
		}
		anchor = "{" + strings.Join(parts, " ") + "}"
	}
	return fmt.Sprintf("phase=%s anchor=%s %s", g.Phase, anchor, pinned)
}

// revisionNamed is the revision object the gate orients by: the one the
// replay minted under that name, which carries the pairing protocol its
// template was minted under, else a bare object of that name.
func revisionNamed(view replay.TickView, namespace, name string) *appsv1.ControllerRevision {
	for _, cr := range view.Revisions {
		if cr.Name == name {
			return cr.DeepCopy()
		}
	}
	return &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
}

// probeReader is the live reader the gate consults: the service, the
// replicas as published, every pod, and a revision object per revision a
// replica names, the minted one when the replay holds it (it carries the
// pairing protocol the scenario declared for its image, none otherwise)
// and a bare one else. Each replica copy carries the shape's strategy
// and, when the shape declares them, the budgets of its side on that path
// (maxSurge for a surging shape, maxUnavailable otherwise), else its own
// maxUnavailable when the shape names one; the projection the replay runs
// writes neither. It also carries the partition the projection did stamp,
// which the batch step reads.
func probeReader(t *testing.T, view replay.TickView, shape probeShape) client.Reader {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, v1beta1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatalf("scheme: %v", err)
		}
	}
	objs := []client.Object{view.Service.DeepCopy()}
	seen := map[string]bool{}
	for _, cr := range view.Revisions {
		seen[cr.Name] = true
		objs = append(objs, cr.DeepCopy())
	}
	for c, ir := range view.Replicas {
		copy := ir.DeepCopy()
		// A strategy the scenario declares stands as the projection wrote
		// it, partition included; the shape fills in for a scenario that
		// declares none.
		if _, carried := declaredStrategy(ir); carried {
			objs = append(objs, copy)
			objs = appendReplicaRevisionsAndPods(objs, seen, view, c, ir)
			continue
		}
		copy.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyType(shape.mechanism(c))}}
		if shape.declared {
			budget := &intstr.IntOrString{Type: intstr.Int, IntVal: shape.budgets[c]}
			none := &intstr.IntOrString{Type: intstr.Int, IntVal: 0}
			rolling := &v1beta1.RollingUpdate{MaxUnavailable: budget, MaxSurge: none}
			if shape.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
				rolling = &v1beta1.RollingUpdate{MaxUnavailable: none, MaxSurge: budget}
			}
			copy.Spec.Lifecycle.UpdateStrategy.RollingUpdate = rolling
		} else if own, ok := shape.unavailable[c]; ok {
			copy.Spec.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{
				MaxUnavailable: &intstr.IntOrString{Type: intstr.Int, IntVal: own},
			}
		}
		if partition := irprojector.IRPartition(ir); partition > 0 {
			if copy.Spec.Lifecycle.UpdateStrategy.RollingUpdate == nil {
				copy.Spec.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{}
			}
			copy.Spec.Lifecycle.UpdateStrategy.RollingUpdate.Partition = &partition
		}
		objs = append(objs, copy)
		objs = appendReplicaRevisionsAndPods(objs, seen, view, c, ir)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

// appendReplicaRevisionsAndPods adds what the gate reads beside one
// replica: a bare revision object for each revision the replica names that
// the replay did not mint, and a copy of every pod of the Component.
func appendReplicaRevisionsAndPods(objs []client.Object, seen map[string]bool, view replay.TickView, c v1beta1.ComponentType, ir *v1beta1.InferenceReplica) []client.Object {
	for _, name := range []string{ir.Status.CurrentRevision, ir.Status.UpdateRevision} {
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		objs = append(objs, &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: ir.Namespace, Name: name}})
	}
	for _, pod := range view.Pods[c] {
		objs = append(objs, podForGateRead(pod))
	}
	return objs
}

// TestPrefillDecodeRecreateRatioAdmission records what admission says to
// the prefill/decode recreate shape under RatioBalanced pacing: admitted at
// tolerance 20 when both sides roll drain-first, when the prefill side
// surges instead, and when the prefill side declares no strategy, which the
// rollout runs as SurgeThenDrain, since the batch step paces each of those
// pairs and the serving band is not consulted; with a prefill side that
// patches its single pods in place, which the step does not count, the band
// paces the decode side's drains, and the shape is refused below the
// smallest tolerance the rule names.
func TestPrefillDecodeRecreateRatioAdmission(t *testing.T) {
	spec := func(tolerance int32, prefill v1beta1.UpdateStrategyType) *v1beta1.InferenceServiceSpec {
		lifecycle := func(kind v1beta1.UpdateStrategyType, maxUnavailable, maxSurge int32) *v1beta1.LifecycleSpec {
			return &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
				Type: kind,
				RollingUpdate: &v1beta1.RollingUpdate{
					MaxUnavailable: &intstr.IntOrString{Type: intstr.Int, IntVal: maxUnavailable},
					MaxSurge:       &intstr.IntOrString{Type: intstr.Int, IntVal: maxSurge},
				},
			}}
		}
		prefillLifecycle := lifecycle(prefill, 3, 0)
		switch prefill {
		case v1beta1.UpdateStrategySurgeThenDrain:
			prefillLifecycle = lifecycle(prefill, 0, 3)
		case "":
			prefillLifecycle = nil
		}
		six, two := 6, 2
		return &v1beta1.InferenceServiceSpec{
			Engine:  &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &six, MaxReplicas: 6, Lifecycle: prefillLifecycle}},
			Decoder: &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &two, MaxReplicas: 2, Lifecycle: lifecycle(v1beta1.UpdateStrategyRecreatePod, 1, 0)}},
			Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
				Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
				RollingUpdate: &v1beta1.GroupRollingUpdate{MaxUnavailable: &intstr.IntOrString{Type: intstr.Int, IntVal: 3}},
				MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tolerance},
			}}},
		}
	}
	recreate, surge, inPlace := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible
	if err := validation.ValidateRatioDrainFeasibility(spec(20, recreate), validation.RatioDrainDefaults{}); err != nil {
		t.Fatalf("tolerance 20 was refused with both sides drain-first; the batch step paces that group and the band is not consulted: %v", err)
	}
	t.Logf("tolerance 20, both sides RecreatePod: accepted")
	if err := validation.ValidateRatioDrainFeasibility(spec(20, surge), validation.RatioDrainDefaults{}); err != nil {
		t.Fatalf("tolerance 20 was refused with the prefill side surging; the batch step paces the mixed pair too and the band is not consulted: %v", err)
	}
	t.Logf("tolerance 20, prefill surging: accepted")
	if err := validation.ValidateRatioDrainFeasibility(spec(20, ""), validation.RatioDrainDefaults{}); err != nil {
		t.Fatalf("tolerance 20 was refused with the prefill side declaring no strategy; the rollout runs an undeclared strategy as SurgeThenDrain, so the batch step paces this pair as it paces the surging one: %v", err)
	}
	t.Logf("tolerance 20, prefill with no declared strategy: accepted")
	refused := validation.ValidateRatioDrainFeasibility(spec(20, inPlace), validation.RatioDrainDefaults{})
	if refused == nil {
		t.Fatalf("tolerance 20 was accepted with the prefill side patching single pods in place; the band paces the drain-first decode side of two beside six prefill pods, and it cannot take its first step")
	}
	t.Logf("tolerance 20, prefill in place: %v", refused)
	if !strings.Contains(refused.Error(), validation.ReasonRatioDrainInfeasible) {
		t.Fatalf("the refusal does not carry %s", validation.ReasonRatioDrainInfeasible)
	}
	if err := validation.ValidateRatioDrainFeasibility(spec(49, inPlace), validation.RatioDrainDefaults{}); err == nil {
		t.Fatalf("tolerance 49 was accepted with the prefill side in place; one decode pod out reads six to one, 100 points off, which needs twice the tolerance to reach 100")
	}
	if err := validation.ValidateRatioDrainFeasibility(spec(50, inPlace), validation.RatioDrainDefaults{}); err != nil {
		t.Fatalf("tolerance 50 was refused with the prefill side in place: %v", err)
	}
	t.Logf("tolerance 50, prefill in place: accepted")
}

func TestStrategyEditStartsWhenBothSidesCanAdvance(t *testing.T) {
	walk := scenarioNamed(t, "prefill-decode-four-four-rolling-surge-to-recreate-at-the-first-new-pod").scenario
	events := map[int][]replay.TimelineEvent{}
	for _, step := range walk.Timeline {
		events[step.Tick] = step.Events
	}
	started := map[v1beta1.ComponentType]map[int32]bool{
		v1beta1.EngineComponent: {}, v1beta1.DecoderComponent: {},
	}
	var before replay.TickView
	_, err := replay.Run(t.Context(), walk, replay.Options{Observer: func(view replay.TickView) {
		taken := map[v1beta1.ComponentType]int32{}
		for _, event := range events[view.Tick] {
			if event.ID != "member.surgePodCreated" && event.ID != replay.RecreateStarted {
				continue
			}
			side := v1beta1.ComponentType(event.Args.Component)
			component := started[side]
			if event.Args.Index == nil || component == nil {
				t.Fatalf("tick %d needs an instance on the prefill or decode side", view.Tick)
			}
			index := *event.Args.Index
			if component[index] {
				t.Fatalf("tick %d starts %s instance %d twice", view.Tick, side, index)
			}
			allowed, _, reason, asked := batchOrderAskTheGate(before, batchOrderCase{}, side, taken[side])
			if !asked || !allowed {
				t.Errorf("tick %d starts %s instance %d without permission from tick %d: %s", view.Tick, side, index, before.Tick, reason)
			}
			component[index] = true
			taken[side]++
		}
		before = batchOrderCopyView(view)
	}})
	if err != nil {
		t.Fatal(err)
	}
	for side, instances := range started {
		want := walk.Initial.Service.Components[string(side)].Replicas
		for index := range want {
			if !instances[index] {
				t.Errorf("%s instance %d never started", side, index)
			}
		}
	}
}
