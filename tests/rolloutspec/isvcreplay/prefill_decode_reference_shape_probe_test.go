package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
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
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils"
)

// referenceShapeSide is one Component's update path as the reference specs
// declare it: the strategy and the budget in that strategy's branch of
// rollingUpdate, the Component's own maxUnavailable for a drain-first side
// or its maxSurge for a surging one, as a percent or a count. The probe
// writes it onto its copy of the replica, which the replay's projection
// leaves blank, and asks the gate about one start with zero up to the
// resolved step of starts already taken in the pass.
type referenceShapeSide struct {
	strategy workloadtypes.UpdateStrategyType
	budget   intstr.IntOrString
}

// referenceShape is one scenario's shape: the sides in the order the
// record prints them, the group's ratio tolerance, and, where the batch
// step leaves the per-version ratio outside that tolerance between
// batches, one sentence saying why.
type referenceShape struct {
	rules      coordination.GroupDefaults
	sides      map[v1beta1.ComponentType]referenceShapeSide
	order      []v1beta1.ComponentType
	tolerance  int64
	knownDrift string
}

func recreateTen(tolerance int64, drift string) referenceShape {
	side := referenceShapeSide{strategy: workloadtypes.UpdateStrategyRecreatePod, budget: intstr.FromString("10%")}
	return referenceShape{
		sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: side, v1beta1.DecoderComponent: side},
		order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		tolerance:  tolerance,
		knownDrift: drift,
	}
}

func surgeTen(tolerance int64, drift string) referenceShape {
	side := referenceShapeSide{strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: intstr.FromString("10%")}
	return referenceShape{
		sides:      map[v1beta1.ComponentType]referenceShapeSide{v1beta1.EngineComponent: side, v1beta1.DecoderComponent: side},
		order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		tolerance:  tolerance,
		knownDrift: drift,
	}
}

// withRouter adds a router outside the group that surges on its own budget.
func withRouter(shape referenceShape, budget intstr.IntOrString) referenceShape {
	shape.sides[v1beta1.RouterComponent] = referenceShapeSide{strategy: workloadtypes.UpdateStrategySurgeThenDrain, budget: budget}
	shape.order = append(shape.order, v1beta1.RouterComponent)
	return shape
}

// The drift the batch step leaves between batches on the shapes
// whose rounded steps are not the sides' ratio, measured on the Instances
// each version runs between batches against the counts the spec asks for.
const (
	driftTwelveFour        = "the steps of 2 prefill and 1 decode are not the sides' 3:1, so from the third batch version 2 runs two prefill for each decode: 25 points off at 6:3 and 33 at 8:4, past the tolerance of 20, until the decode side finishes"
	driftTwelveEight       = "the steps of 2 prefill and 1 decode are not the sides' 3:2, so version 2 runs two prefill for each decode and the gap grows one twenty-fourth a batch: 21 points off at 10:5, past the tolerance of 20, until the prefill side finishes"
	driftTwelveFourResized = "the decode side resized from 8 to 4 keeps its step of 1 beside the prefill's 2, so from the third batch version 2 runs two prefill for each decode on a 3:1 fleet: 25 points off at 6:3, past the tolerance of 20"
	driftCreatedOnTarget   = "the Instances a scale-up creates come up on version 2 at once and count for that version, so right after the resize version 2 runs far more prefill than decode, past the tolerance of 20, until the decode side catches up batch by batch"
	driftEighteenTwelve    = "at 18:12 the steps round to 2 prefill and 2 decode, the sides' 3:2 is not kept, and the gap grows one eighteenth a batch: 22 points off at 8:8, past the tolerance of 20, until the decode side finishes"
	driftEighteenSix       = "at 18:6 the steps round to 2 prefill and 1 decode, the sides' 3:1 is not kept, and the gap grows one eighteenth a batch: 22 points off at 8:4, past the tolerance of 20, until the decode side finishes"
)

// referenceShapeScenarios names every reference-shape scenario with its shape.
var referenceShapeScenarios = map[string]referenceShape{
	"prefill-decode-recreate-fifteen-fifteen-ten-percent-tolerance-twenty":                     recreateTen(20, ""),
	"prefill-decode-recreate-fifteen-fifteen-ten-percent-tolerance-five":                       recreateTen(5, ""),
	"prefill-decode-recreate-twenty-ten-ten-percent-tolerance-twenty":                          recreateTen(20, ""),
	"prefill-decode-recreate-twenty-four-eight-ten-percent-tolerance-twenty":                   recreateTen(20, ""),
	"prefill-decode-recreate-thirty-ten-ten-percent-tolerance-twenty":                          recreateTen(20, ""),
	"prefill-decode-recreate-twelve-four-ten-percent-tolerance-twenty":                         recreateTen(20, driftTwelveFour),
	"prefill-decode-surge-fifteen-fifteen-ten-percent-tolerance-twenty":                        surgeTen(20, ""),
	"prefill-decode-surge-fifteen-fifteen-ten-percent-tolerance-five":                          surgeTen(5, ""),
	"prefill-decode-surge-twenty-ten-ten-percent-tolerance-twenty":                             surgeTen(20, ""),
	"prefill-decode-surge-twenty-four-eight-ten-percent-tolerance-twenty":                      surgeTen(20, ""),
	"prefill-decode-surge-thirty-ten-ten-percent-tolerance-twenty":                             surgeTen(20, ""),
	"prefill-decode-surge-twelve-four-ten-percent-tolerance-twenty":                            surgeTen(20, driftTwelveFour),
	"prefill-decode-surge-fifteen-fifteen-resized-to-thirty-ten-while-rotating":                surgeTen(20, driftCreatedOnTarget),
	"prefill-decode-recreate-twelve-eight-resized-one-side-to-twelve-four-at-idle":             recreateTen(20, driftTwelveFourResized),
	"prefill-decode-recreate-twelve-eight-resized-both-sides-to-eighteen-twelve-at-idle":       recreateTen(20, driftEighteenTwelve),
	"prefill-decode-recreate-twelve-eight-resized-the-ratio-to-twenty-ten-at-idle":             recreateTen(20, ""),
	"prefill-decode-recreate-twenty-four-eight-resized-one-side-to-sixteen-eight-at-idle":      recreateTen(20, ""),
	"prefill-decode-recreate-twenty-four-eight-resized-both-sides-to-eighteen-six-at-idle":     recreateTen(20, driftEighteenSix),
	"prefill-decode-recreate-twenty-four-eight-resized-the-ratio-to-twenty-ten-at-idle":        recreateTen(20, ""),
	"prefill-decode-recreate-twelve-eight-resized-one-side-to-twelve-four-at-rotating":         recreateTen(20, driftTwelveFourResized),
	"prefill-decode-recreate-twelve-eight-resized-both-sides-to-eighteen-twelve-at-rotating":   recreateTen(20, driftEighteenTwelve),
	"prefill-decode-recreate-twelve-eight-resized-the-ratio-to-twenty-ten-at-rotating":         recreateTen(20, ""),
	"prefill-decode-recreate-twenty-four-eight-resized-one-side-to-sixteen-eight-at-rotating":  recreateTen(20, ""),
	"prefill-decode-recreate-twenty-four-eight-resized-both-sides-to-eighteen-six-at-rotating": recreateTen(20, driftEighteenSix),
	"prefill-decode-recreate-twenty-four-eight-resized-the-ratio-to-twenty-ten-at-rotating":    recreateTen(20, ""),
	"prefill-decode-recreate-sixteen-eight-prefill-version-one-pod-lost-at-rotating":           recreateTen(20, ""),
	"prefill-decode-recreate-sixteen-eight-decode-version-two-pod-lost-at-rotating":            recreateTen(20, ""),
	"prefill-decode-recreate-twenty-ten-prefill-version-two-pod-lost-at-rotating":              recreateTen(20, ""),
	"prefill-decode-recreate-twenty-ten-decode-version-one-pod-lost-at-rotating":               recreateTen(20, ""),
	"prefill-decode-recreate-twelve-eight-ten-percent-with-four-routers":                       withRouter(recreateTen(20, driftTwelveEight), intstr.FromString("10%")),
	"prefill-decode-recreate-twelve-eight-decode-pod-unplaceable-past-the-grace":               recreateTen(20, driftTwelveEight),
	"prefill-decode-surge-thirty-ten-ten-percent-with-four-routers":                            withRouter(surgeTen(20, ""), intstr.FromInt32(1)),
}

// TestPrefillDecodeReferenceShapeGateProbe replays the reference-shape
// scenarios with the observer on and records, after every pass, the pods
// of each Component by version, the replica counters, the group phase and
// the answer the production update gate gives a start of each Component,
// asked with zero up to the side's own step of starts already taken in the
// pass. The record is held to golden/<scenario>.gates like a trace. On
// top of the record, assertReferenceShapeWalk holds the scenario to four
// readings: every start the scenario stages was admitted on the picture the
// previous tick left (a start on an Instance that served nothing is the
// workload's to make and is not consulted), both sides end on the new
// version with the run closed and no hold standing, the batch step holds a
// start while the group reads ScalingDown between batches, and the
// Instances each version runs between batches stay within the group's
// tolerance of the fleet's ratio unless the shape names the drift the
// batch step leaves.
func TestPrefillDecodeReferenceShapeGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	names := make([]string, 0, len(referenceShapeScenarios))
	for name := range referenceShapeScenarios {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		shape := referenceShapeScenarios[name]
		t.Run(name, func(t *testing.T) {
			parallelRow(t)
			var out strings.Builder
			var ticks []referenceShapeTick
			observe := func(view replay.TickView) {
				text, pt := describeReferenceShapeTick(t, view, shape)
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
				t.Fatalf("the probe changed the trace of %s", name)
			}
			gates := filepath.Join("golden", name+".gates")
			if *update {
				if err := os.WriteFile(gates, []byte(out.String()), 0o644); err != nil {
					t.Fatalf("write %s: %v", gates, err)
				}
			} else {
				recorded, err := os.ReadFile(gates)
				if err != nil {
					t.Fatalf("read %s (run with -update to record it): %v", gates, err)
				}
				if string(recorded) != out.String() {
					t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", name, gates, recorded, out.String())
				}
			}
			assertReferenceShapeWalk(t, name, shape, ticks)
		})
	}
}

// rowFacts is what the walk's readings need of one published row.
type rowFacts struct {
	promoted bool // runs the target revision
	toward   bool // an update attempt toward the target is on the row
	serving  bool // at least one pod of the Instance serves
	pods     int  // live pods of the Instance on the tick
}

// referenceShapeTick is one tick as the walk's readings see it.
type referenceShapeTick struct {
	tick    int
	runOpen bool // the service records an active run
	phase   v1beta1.CoordinationPhase
	closed  bool // no run is open and the service has closed one
	desired map[v1beta1.ComponentType]int32
	rows    map[v1beta1.ComponentType]map[int32]rowFacts
	settled map[v1beta1.ComponentType]bool // the replica promoted its current revision to the target
	answers []gateAnswer
}

func (pt referenceShapeTick) answer(c v1beta1.ComponentType, inFlight int32) (gateAnswer, bool) {
	for _, v := range pt.answers {
		if v.component == c && v.inFlight == inFlight {
			return v, true
		}
	}
	return gateAnswer{}, false
}

func (pt referenceShapeTick) promoted(c v1beta1.ComponentType) int32 {
	var n int32
	for _, r := range pt.rows[c] {
		if r.promoted {
			n++
		}
	}
	return n
}

func (pt referenceShapeTick) open(c v1beta1.ComponentType) int32 {
	var n int32
	for _, r := range pt.rows[c] {
		if r.toward && !r.promoted {
			n++
		}
	}
	return n
}

// Each shape supplies the operator's group rules for the gate consultation.
func describeReferenceShapeTick(t *testing.T, view replay.TickView, shape referenceShape) (string, referenceShapeTick) {
	text, pt, _ := describeTickUnderRules(t, view, shape, shape.rules, nil)
	return text, pt
}

// describeTickUnderRules renders one tick of the probe for the shape with
// the gate consulted under the operator's rules. A recorder, when given, is
// drained after every consult: the reasons it recorded are written on the
// gate's line and returned, so a probe can hold the gate's own events.
func describeTickUnderRules(t *testing.T, view replay.TickView, shape referenceShape, rules coordination.GroupDefaults, recorder *record.FakeRecorder) (string, referenceShapeTick, []string) {
	t.Helper()
	var fired []string
	var b strings.Builder
	pt := referenceShapeTick{
		tick:    view.Tick,
		runOpen: view.Service.Status.Rollout != nil && view.Service.Status.Rollout.ActiveRun != nil,
		closed:  view.Service.Status.Rollout != nil && view.Service.Status.Rollout.ActiveRun == nil && view.Service.Status.Rollout.LastRun != nil,
		desired: map[v1beta1.ComponentType]int32{},
		rows:    map[v1beta1.ComponentType]map[int32]rowFacts{},
		settled: map[v1beta1.ComponentType]bool{},
	}
	if view.Service.Status.RolloutCoordination != nil && len(view.Service.Status.RolloutCoordination.Groups) > 0 {
		pt.phase = view.Service.Status.RolloutCoordination.Groups[0].Phase
	}
	at := view.Now.Sub(replay.DefaultOptions().Start)
	fmt.Fprintf(&b, "tick=%d now=t+%s\n", view.Tick, at)
	for _, c := range shape.order {
		if ir := view.Replicas[c]; ir != nil {
			readSideRows(&b, &pt, view, c, ir)
		}
	}
	fmt.Fprintf(&b, "tick=%d group %s\n", view.Tick, groupSummary(view.Service))
	reads := referenceShapeReader(t, view, shape)
	for _, c := range shape.order {
		if ir := view.Replicas[c]; ir != nil {
			fired = append(fired, consultSideGate(&b, &pt, view, reads, c, ir, shape.sides[c], rules, recorder)...)
		}
	}
	return b.String(), pt, fired
}

// readSideRows writes one side's pods and replica counters to the record
// and reads its dense rows into the tick: the count the spec asks for,
// whether the replica has promoted its target, and per Instance whether it
// runs the target, moves toward it, or serves.
func readSideRows(b *strings.Builder, pt *referenceShapeTick, view replay.TickView, c v1beta1.ComponentType, ir *v1beta1.InferenceReplica) {
	fmt.Fprintf(b, "tick=%d %s pods %s\n", view.Tick, c, podsByVersion(view.Pods[c]))
	fmt.Fprintf(b, "tick=%d %s replica current=%s update=%s replicas=%d ready=%d serving=%d updated=%d\n", view.Tick, c,
		query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision), query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision),
		ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.UpdatedReplicas)
	if ir.Spec.Replicas != nil {
		pt.desired[c] = *ir.Spec.Replicas
	}
	pt.settled[c] = ir.Status.CurrentRevision == ir.Status.UpdateRevision
	pt.rows[c] = map[int32]rowFacts{}
	target := ir.Status.UpdateRevision
	podsByIndex := map[int32]int{}
	for _, pod := range view.Pods[c] {
		if idx, ok := query.InstanceIdxFromLabels(pod); ok {
			podsByIndex[idx]++
		}
	}
	for _, row := range ir.Status.InstanceStatuses {
		pt.rows[c][row.Index] = rowFacts{
			promoted: row.RunningRevision == target,
			toward:   row.TargetRevision == target || (row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationUpdate && row.Operation.TargetRevision == target),
			serving:  row.ServingPodCount > 0,
			pods:     podsByIndex[row.Index],
		}
	}
}

// consultSideGate asks the production update gate, under the rules, whether
// one side may start a replacement with none to its whole step already in
// flight, writes each answer and the events the gate recorded on it to the
// record, keeps the answers on the tick, and returns the reasons the gate
// recorded.
func consultSideGate(b *strings.Builder, pt *referenceShapeTick, view replay.TickView, reads client.Reader, c v1beta1.ComponentType, ir *v1beta1.InferenceReplica, side referenceShapeSide, rules coordination.GroupDefaults, recorder *record.FakeRecorder) []string {
	var fired []string
	target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
	step := int32(0)
	if ir.Spec.Replicas != nil {
		step = utils.ScaledCountFromIntOrString(&side.budget, *ir.Spec.Replicas, true)
	}
	surge := side.strategy == workloadtypes.UpdateStrategySurgeThenDrain
	start, already := "recreate-start", "pods-already-out"
	if surge {
		start, already = "surge-start", "surges-already-open"
	}
	var events record.EventRecorder
	if recorder != nil {
		events = recorder
	}
	for inFlight := int32(0); inFlight <= step; inFlight++ {
		inFlightSurge, inFlightUnavail := int32(0), inFlight
		if surge {
			inFlightSurge, inFlightUnavail = inFlight, 0
		}
		allowed, gate, reason := coordination.EvaluateUpdateGate(context.Background(), reads, view.Service, c,
			ir.Status.CurrentRevision, target, events, rules, side.strategy, inFlightSurge, inFlightUnavail)
		pt.answers = append(pt.answers, gateAnswer{component: c, inFlight: inFlight, allowed: allowed, gate: gate, reason: reason})
		result := "allow"
		if !allowed {
			result = "deny gate=" + string(gate)
		}
		recorded := drainRecordedReasons(recorder)
		fired = append(fired, recorded...)
		line := fmt.Sprintf("tick=%d gate %s %s %s=%d %s reason=%q", view.Tick, c, start, already, inFlight, result, reason)
		if len(recorded) > 0 {
			line += " events=" + strings.Join(recorded, ",")
		}
		b.WriteString(line + "\n")
	}
	return fired
}

// drainRecordedReasons empties a fake recorder and lists the reasons of
// the events it recorded, in order; nil for no recorder.
func drainRecordedReasons(recorder *record.FakeRecorder) []string {
	if recorder == nil {
		return nil
	}
	var reasons []string
	for {
		select {
		case event := <-recorder.Events:
			if fields := strings.Fields(event); len(fields) >= 2 {
				reasons = append(reasons, fields[1])
			}
		default:
			return reasons
		}
	}
}

// declaredStrategy is the update strategy the scenario declares for a
// side, as the projection wrote it on the replica: the type and the
// budgets of the service's own lifecycle block. It reports false for a
// replica that carries no strategy or a partition alone, which is every
// scenario that declares none.
func declaredStrategy(ir *v1beta1.InferenceReplica) (*v1beta1.UpdateStrategy, bool) {
	if ir.Spec.Lifecycle == nil || ir.Spec.Lifecycle.UpdateStrategy == nil {
		return nil, false
	}
	strategy := ir.Spec.Lifecycle.UpdateStrategy
	rolling := strategy.RollingUpdate
	if strategy.Type == "" && (rolling == nil || (rolling.MaxSurge == nil && rolling.MaxUnavailable == nil)) {
		return nil, false
	}
	return strategy, true
}

// holdRowToDeclaredStrategy fails a probe whose row names another update
// path than the scenario declares for the side: the strategy, and the
// budget in that strategy's branch of rollingUpdate. The gates read the
// scenario's strategy off the replica, and the probe sizes its questions
// by the row, so the two must agree.
func holdRowToDeclaredStrategy(t *testing.T, c v1beta1.ComponentType, side referenceShapeSide, declared *v1beta1.UpdateStrategy) {
	t.Helper()
	if declared.Type != v1beta1.UpdateStrategyType(side.strategy) {
		t.Fatalf("the row names %s for %s and the scenario declares %s", side.strategy, c, declared.Type)
	}
	var own *intstr.IntOrString
	if rolling := declared.RollingUpdate; rolling != nil {
		own = rolling.MaxUnavailable
		if side.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
			own = rolling.MaxSurge
		}
	}
	if own == nil || own.String() != side.budget.String() {
		t.Fatalf("the row names a budget of %s for %s under %s and the scenario declares %v", side.budget.String(), c, side.strategy, own)
	}
}

// referenceShapeReader is the live reader the gate consults. A replica whose
// scenario declares an update strategy is handed on as the projection
// wrote it, with both budgets of the service's own block. A replica whose
// scenario declares none carries its side's strategy and the budget in
// that strategy's branch of rollingUpdate from the probe's row, and no
// other budget: a surging side then has no maxUnavailable of its own, and
// the gates keep it at its count less the group's budget.
func referenceShapeReader(t *testing.T, view replay.TickView, shape referenceShape) client.Reader {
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
		side, ok := shape.sides[c]
		declared, carried := declaredStrategy(ir)
		switch {
		case ok && carried:
			holdRowToDeclaredStrategy(t, c, side, declared)
		case ok:
			budget := side.budget
			rolling := &v1beta1.RollingUpdate{}
			if side.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
				rolling.MaxSurge = &budget
			} else {
				rolling.MaxUnavailable = &budget
			}
			copy.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyType(side.strategy), RollingUpdate: rolling}}
		}
		objs = append(objs, copy)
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
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

// skewPoints is how far the Instances each version runs sit from the
// fleet's ratio, in percentage points of the two sides' shares, with the
// comparison kept in integers: |p/P - d/D| * 100 against the tolerance.
func skewPoints(p, P, d, D int64) (num, den int64) {
	diff := p*D - d*P
	if diff < 0 {
		diff = -diff
	}
	return diff * 100, P * D
}

// assertReferenceShapeWalk holds one scenario's record to the four readings.
func assertReferenceShapeWalk(t *testing.T, name string, shape referenceShape, ticks []referenceShapeTick) {
	t.Helper()
	holdsInScalingDown := 0
	skew := newSkewReading()
	for i, pt := range ticks {
		if i == 0 {
			continue
		}
		holdStartsToTheAnswersBefore(t, shape, ticks[i-1], pt)
		holdsInScalingDown += batchHoldsInScalingDown(pt)
		skew.read(pt, shape.tolerance)
	}
	holdWalkEnd(t, name, shape, ticks[len(ticks)-1])
	if holdsInScalingDown == 0 {
		t.Errorf("%s: the record shows no batch hold while the group reads ScalingDown; the roll no longer passes between batches there", name)
	}
	if len(skew.driftTicks) > 0 && shape.knownDrift == "" {
		t.Errorf("%s: between batches version 2 left the tolerance of %d points and the shape names no drift:\n  %s", name, shape.tolerance, strings.Join(skew.driftTicks, "\n  "))
	}
	if len(skew.driftTicks) == 0 && shape.knownDrift != "" {
		t.Errorf("%s: the shape names a drift that the record no longer shows: %s", name, shape.knownDrift)
	}
	t.Logf("%s: batch holds while ScalingDown %d; worst between batches %s; worst within a batch %s; ticks outside the tolerance between batches %d",
		name, holdsInScalingDown, orNone(skew.between.picture), orNone(skew.within.picture), len(skew.driftTicks))
}

// exemptStartsBetween counts the Instances of c that were not serving and
// untouched on the tick before and moved toward the target on this one. The
// gate is not asked about those.
func exemptStartsBetween(prev, pt referenceShapeTick, c v1beta1.ComponentType) int32 {
	var exempt int32
	for index, row := range pt.rows[c] {
		before, existed := prev.rows[c][index]
		if existed && !before.serving && !before.toward && !before.promoted && (row.toward || row.promoted) {
			exempt++
		}
	}
	return exempt
}

// holdStartsToTheAnswersBefore holds every start the scenario staged on a tick
// to the previous tick's picture: the gate admitted each one there, in the
// order it was asked.
func holdStartsToTheAnswersBefore(t *testing.T, shape referenceShape, prev, pt referenceShapeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	for _, c := range shape.order {
		starts := startsBetween(prev, pt, c)
		if starts == 0 {
			continue
		}
		exempt := exemptStartsBetween(prev, pt, c)
		if !prev.runOpen && (c == eng || c == dec) {
			t.Errorf("tick %d: %s started %d Instance(s) before the run was open", pt.tick, c, starts)
			continue
		}
		for k := int32(0); k < starts; k++ {
			v, ok := prev.answer(c, k)
			if !ok {
				t.Errorf("tick %d: %s started %d Instance(s) but the record of tick %d has no answer with %d already taken", pt.tick, c, starts, prev.tick, k)
				continue
			}
			if !v.allowed {
				t.Errorf("tick %d: %s started %d Instance(s) (%d exempt), but on tick %d the gate refused the start with %d already taken: gate=%s reason=%q", pt.tick, c, starts, exempt, prev.tick, k, v.gate, v.reason)
			}
		}
	}
}

// batchHoldsInScalingDown counts the sides whose next start the batch step
// holds on a tick where the run is open and the group reads ScalingDown.
func batchHoldsInScalingDown(pt referenceShapeTick) int {
	if !pt.runOpen || pt.phase != v1beta1.CoordinationPhaseScalingDown {
		return 0
	}
	holds := 0
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		if v, ok := pt.answer(c, 0); ok && !v.allowed && v.gate == v1beta1.RolloutHoldGateRatio && strings.Contains(v.reason, "to serve") {
			holds++
		}
	}
	return holds
}

// worstSkew is the widest gap a walk showed between the per-version ratio and
// the fleet's, as the fraction num/den in points, with the tick that showed it.
type worstSkew struct {
	num, den int64
	picture  string
}

// take keeps the gap it is shown when that gap is wider than the one it holds.
func (w *worstSkew) take(num, den int64, picture string) {
	if num*w.den > w.num*den {
		w.num, w.den, w.picture = num, den, picture
	}
}

// skewReading follows the per-version ratio against the fleet's over a walk:
// the widest gap within a batch, the widest gap between batches, and every
// tick between batches whose gap is outside the tolerance.
type skewReading struct {
	within, between worstSkew
	driftTicks      []string
}

func newSkewReading() skewReading {
	return skewReading{within: worstSkew{den: 1}, between: worstSkew{den: 1}}
}

// read takes one tick. It counts a tick only while the run is open, a side
// has not promoted its revision, and both sides want Instances. A tick with
// no start in flight on either side stands between batches.
func (r *skewReading) read(pt referenceShapeTick, tolerance int64) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	if !pt.runOpen || (pt.settled[eng] && pt.settled[dec]) || pt.desired[eng] <= 0 || pt.desired[dec] <= 0 {
		return
	}
	num, den := skewPoints(int64(pt.promoted(eng)), int64(pt.desired[eng]), int64(pt.promoted(dec)), int64(pt.desired[dec]))
	picture := fmt.Sprintf("tick %d: version 2 runs %d of %d prefill and %d of %d decode (%.1f points)", pt.tick, pt.promoted(eng), pt.desired[eng], pt.promoted(dec), pt.desired[dec], float64(num)/float64(den))
	r.within.take(num, den, picture)
	if pt.open(eng) != 0 || pt.open(dec) != 0 {
		return
	}
	r.between.take(num, den, picture)
	if num > tolerance*den {
		r.driftTicks = append(r.driftTicks, picture)
	}
}

// holdWalkEnd holds the last tick to a finished roll: every Instance runs the
// new version, each side promoted its revision, the run is closed and the
// group reads Idle.
func holdWalkEnd(t *testing.T, name string, shape referenceShape, last referenceShapeTick) {
	t.Helper()
	for _, c := range shape.order {
		for index, row := range last.rows[c] {
			if !row.promoted || row.toward {
				t.Errorf("%s: at the end %s Instance %d is not on the new version", name, c, index)
			}
		}
		if !last.settled[c] {
			t.Errorf("%s: at the end the %s replica has not promoted its current revision", name, c)
		}
	}
	if last.runOpen || !last.closed {
		t.Errorf("%s: at the end the run is still open", name)
	}
	if last.phase != v1beta1.CoordinationPhaseIdle {
		t.Errorf("%s: at the end the group reads %s, not Idle", name, last.phase)
	}
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}
