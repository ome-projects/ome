package isvcreplay_test

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A pairing-protocol change rolls both sides of a prefill/decode service,
// and the pairing gates keep every side at its pairable minimum while it
// does: at every moment at least desired less maxUnavailable of a side's
// Instances keep a serving pod that some serving pod of the other side
// can pair with. The walks of prefill_decode_pairing_matrix_walks_test.go
// cross the shapes, the strategy pairs, the budgets and the change
// sequences of the pairing matrix, under the operator's rules (the ratio
// rule at a tolerance of 5, no side named to move first). The stand-in
// stages what the gates admit, consulted the way one pass of the replica
// controller consults them: every fresh start in the order the pass lists
// them, the oldest running revision first, each asked with its own row's
// revision as the cohort it leaves and the starts admitted ahead of it
// counted as open; every drain in Instance order, each reading the pods an
// earlier drain of the pass already took out of rotation. This probe asks
// the production gates that way at every tick, records their answers, and
// holds each walk to what its row states:
// every staged start and every pod leaving rotation was admitted on the
// tick before; the side named as keeping its first old pods keeps them
// under the Pairing gate while the other side serves the old protocol
// alone, and lets them go once a pod of that side serves the new protocol
// or that side has no serving pod at all; no side drops below its
// pairable minimum, except the side the row names as recorded, and only
// while the other side has an Instance with no pod in rotation (one pod a
// side beside a rebuilt or patched peer, where no order of steps can keep
// it), and except both sides on the ticks a row records as showing no pair
// at all; and the roll ends with every Instance promoted. Where neither
// side takes its old pod down first, some prefill pod and some decode pod
// can pair on every tick, so a walk of one pod a side keeps its only pair
// although its minimum is zero.

// pairingMatrixWalk is one walk: the scenario, each side's strategy, its
// step (maxSurge for a surging side, maxUnavailable for a rebuilt or
// patched one) and its own maxUnavailable, prefill then decode; the side
// whose first old pods the drain gate keeps for want of a partner, "" when
// the walk shows no such hold; the side whose pairable minimum the walk
// records rather than holds, "" when both hold it; and whether the walk
// records ticks on which no Instance of either side has a partner.
type pairingMatrixWalk struct {
	scenario        string
	engine          workloadtypes.UpdateStrategyType
	decoder         workloadtypes.UpdateStrategyType
	steps           [2]int32
	unavailable     [2]int32
	keeper          v1beta1.ComponentType
	waits           v1beta1.ComponentType // The side that must wait for a partner on rollback.
	minimumRecorded v1beta1.ComponentType
	noPairRecorded  bool
}

// holdsItsMinimum reports a row whose walk keeps both sides at their
// pairable minimum on every tick: it names no side as recorded and records
// no tick without a pair.
func (w pairingMatrixWalk) holdsItsMinimum() bool {
	return w.minimumRecorded == "" && !w.noPairRecorded
}

// shape is the walk's two sides under the ratio rule at a tolerance of 5
// with no side named to move first.
func (w pairingMatrixWalk) shape() mixedShape {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	return mixedShape{
		strategies:  map[v1beta1.ComponentType]workloadtypes.UpdateStrategyType{eng: w.engine, dec: w.decoder},
		steps:       map[v1beta1.ComponentType]int32{eng: w.steps[0], dec: w.steps[1]},
		unavailable: map[v1beta1.ComponentType]int32{eng: w.unavailable[0], dec: w.unavailable[1]},
		defaults:    chartRules(),
	}
}

// pairingMatrixTick is one tick as this probe reads it: the pairable
// reading; per side, the Instances whose fresh start the update gate
// admitted, in the order the pass consults them; the drain answers that
// retire a replacement the roll target moved past, with its old pod
// staying, rather than drain an old pod beside its serving replacement;
// the answers on an Instance's own pods where the gate kept such a
// replacement and the engine ends the surge on it; the pods the drain gate
// let go, by Instance; and every pod of every
// Instance, serving or not.
type pairingMatrixTick struct {
	pairableMinimumTick
	admitted map[v1beta1.ComponentType][]int32
	retired  map[v1beta1.ComponentType]map[int32]bool
	ownPods  []pairingMatrixOwnPodAnswer
	letGo    map[v1beta1.ComponentType]map[int32][]string
	allPods  map[v1beta1.ComponentType]map[int32]map[string]bool
	rebuilds map[memberInstance]matrixPodBuild
	sources  map[memberInstance]map[string]bool
	podBuild map[string]matrixPodBuild
}

// A rebuild creates a pod for the revision and pod set on its open update.
type matrixPodBuild struct {
	hash   string
	podSet int64
}

// pairingMatrixOwnPodAnswer is the drain gate's answer on an Instance's own
// pods, the ones on the update revision, asked after the gate refused to
// let the Instance's replacement go: the answer and the pods asked about.
type pairingMatrixOwnPodAnswer struct {
	drainAnswer
	names []string
}

// letGo names the pods the answer lets leave rotation: none when the gate
// keeps them.
func (a pairingMatrixOwnPodAnswer) letGo() []string {
	if !a.allowed {
		return nil
	}
	return a.names
}

// ownPodAnswer is the answer on the own pods of Instance index of c, if the
// probe asked for one and the named pod is among them.
func (pt pairingMatrixTick) ownPodAnswer(c v1beta1.ComponentType, index int32, name string) (drainAnswer, bool) {
	for _, a := range pt.ownPods {
		if a.component != c || a.instance != index {
			continue
		}
		for _, n := range a.names {
			if n == name {
				return a.drainAnswer, true
			}
		}
	}
	return drainAnswer{}, false
}

// keptReplacement reports an Instance of c whose drain question on this
// tick was about its replacement, which the gate kept: the probe then
// asked about the Instance's own pods.
func (pt pairingMatrixTick) keptReplacement(c v1beta1.ComponentType, index int32) bool {
	for _, a := range pt.ownPods {
		if a.component == c && a.instance == index {
			return true
		}
	}
	return false
}

// TestPrefillDecodePairingMatrixGateProbe replays every walk of the matrix
// with the observer on, holds the gate record to golden/<scenario>.gates,
// and holds the walk to its row.
//
// With ROLLOUT_LOCK_SCENARIO_SHARD=k/n the test replays the k-th of n parts
// of pairingMatrixWalks, dealt out by position. Every run reads the list in
// the same order, so the n parts together replay every walk once. Each walk
// has a gate record of its own, so a part reads or writes only its own
// files.
func TestPrefillDecodePairingMatrixGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, c := range loadScenarios(t) {
		byName[c.name] = c
	}
	shard := scenarioShard(t)
	for i, w := range pairingMatrixWalks {
		if !shard.Owns(i) {
			continue
		}
		w := w
		t.Run(w.scenario, func(t *testing.T) {
			tc, ok := byName[w.scenario]
			if !ok {
				t.Fatalf("scenario %s is not in the corpus", w.scenario)
			}
			ticks, record := recordPairingMatrixWalk(t, tc, w.shape())
			assertGateRecord(t, tc.name, filepath.Join("golden", tc.name+".gates"), record)
			assertPairingMatrixFollowsTheGates(t, w, ticks)
			assertPairingMatrixStagesTheAnswers(t, w, ticks)
			if w.keeper != "" {
				assertKeeperHoldsUntilThePeerServes(t, w, ticks)
			}
			if w.waits != "" {
				assertTheNamedSideWaitsAtTheTakeBack(t, w, ticks)
			}
			assertPairingMatrixMinimumHeld(t, w, ticks)
			assertAPairStaysWhereNoSideRebuilds(t, w, ticks)
			plain := make([]pairableMinimumTick, 0, len(ticks))
			for _, pt := range ticks {
				plain = append(plain, pt.pairableMinimumTick)
			}
			assertRollComplete(t, pairableMinimumWalk{scenario: w.scenario, shape: w.shape()}, plain)
		})
	}
}

// recordPairingMatrixWalk replays one walk with the probe on and returns
// the ticks it read and the gate record it wrote; the trace must equal the
// golden, so the probe changed nothing the pass writes.
func recordPairingMatrixWalk(t *testing.T, tc loaded, shape mixedShape) ([]pairingMatrixTick, string) {
	t.Helper()
	var out strings.Builder
	var ticks []pairingMatrixTick
	var before pairingMatrixTick
	checkRoutes := slices.ContainsFunc(tc.scenario.Timeline, matrixRebuildTick)
	observe := func(view replay.TickView) {
		pt, text := readPairingMatrixTick(t, view, shape)
		if checkRoutes {
			checkMatrixRoutedPairs(t, view, pt.desired, shape)
		}
		if err := matrixRebuildStartError(tc.scenario.Timeline[view.Tick-1], before); err != nil {
			t.Error(err)
		}
		pt.rememberRebuildSources(tc.scenario.Timeline[view.Tick-1], before)
		before = pt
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

func matrixRebuildTick(step replay.Tick) bool {
	return slices.ContainsFunc(step.Events, func(event replay.TimelineEvent) bool { return event.ID == replay.RecreateStarted })
}

// Each counted Instance needs a reachable pod. Its partner may serve behind
// a different routing Service.
func checkMatrixRoutedPairs(t *testing.T, view replay.TickView, desired map[v1beta1.ComponentType]int32, shape mixedShape) {
	t.Helper()
	listed := readyRoutingUIDs(view, view.Services, view.EndpointSlices)
	live := map[v1beta1.ComponentType][]*corev1.Pod{}
	routed := map[v1beta1.ComponentType][]*corev1.Pod{}
	for _, c := range pairingSides {
		for _, pod := range view.Pods[c] {
			if !matrixServingPod(pod) || pod.Labels[query.LabelRunner] == workloadtypes.RunnerWorker {
				continue
			}
			live[c] = append(live[c], pod)
			if listed == nil || listed.Has(pod.UID) {
				routed[c] = append(routed[c], pod)
			}
		}
	}
	for _, c := range pairingSides {
		peer := pairingPeerOf(c)
		pods := map[v1beta1.ComponentType][]*corev1.Pod{c: routed[c], peer: live[peer]}
		count := pairableInstancesByComponent(pods)[c]
		if minimum := int(desired[c] - shape.unavailable[c]); count < minimum {
			t.Errorf("tick %d has %d routed %s Instances with a partner, want at least %d", view.Tick, count, c, minimum)
		}
	}
}

func matrixServingPod(pod *corev1.Pod) bool {
	return pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded && pairChangeInRotation(pod)
}

// A rebuild first takes the old pod out of service. Its replacement can
// appear several ticks after the gate admitted that Instance.
func matrixRebuildStartError(step replay.Tick, before pairingMatrixTick) error {
	taken := map[v1beta1.ComponentType]int{}
	for _, event := range step.Events {
		if event.ID != replay.RecreateStarted {
			continue
		}
		side := v1beta1.ComponentType(event.Args.Component)
		index := *event.Args.Index
		allowed := before.admitted[side]
		at := taken[side]
		if at >= len(allowed) || allowed[at] != index {
			return fmt.Errorf("tick %d starts %s Instance %d. At tick %d the gate admitted %v", step.Tick, side, index, before.tick, allowed)
		}
		taken[side]++
	}
	return nil
}

// An open rebuild can reuse the names of the pods it took out of service.
func (pt *pairingMatrixTick) rememberRebuildSources(step replay.Tick, before pairingMatrixTick) {
	pt.sources = make(map[memberInstance]map[string]bool, len(pt.rebuilds))
	for member := range pt.rebuilds {
		pt.sources[member] = before.sources[member]
	}
	for _, event := range step.Events {
		if event.ID == replay.RecreateStarted {
			member := memberInstance{v1beta1.ComponentType(event.Args.Component), *event.Args.Index}
			pt.sources[member] = before.allPods[member.component][member.index]
		}
	}
}

func (pt pairingMatrixTick) expectsRebuiltPod(next pairingMatrixTick, member memberInstance, name string) bool {
	target, open := pt.rebuilds[member]
	pod, found := next.podBuild[name]
	return open && found && pt.sources[member][name] && pod == target
}

// readPairingMatrixTick reads one tick and renders its record: the pods,
// the replicas and the group, the update gate's answers to each side's
// fresh starts, the drain gate's answers, and the pairable reading.
func readPairingMatrixTick(t *testing.T, view replay.TickView, shape mixedShape) (pairingMatrixTick, string) {
	t.Helper()
	var b strings.Builder
	holdPairingMatrixRowToDeclaredStrategy(t, view, shape)
	describePairingMatrixPods(&b, view)
	answers, admitted := askPairingMatrixStarts(t, &b, view, shape, mixedReader(t, view, shape))
	drains, retired, ownPods, letGo := askPairingMatrixDrains(t, &b, view, shape)
	pt := pairingMatrixTick{
		pairableMinimumTick: pairableMinimumTickOf(view, shape, answers, drains),
		admitted:            admitted,
		retired:             retired,
		ownPods:             ownPods,
		letGo:               letGo,
		allPods:             map[v1beta1.ComponentType]map[int32]map[string]bool{},
		rebuilds:            map[memberInstance]matrixPodBuild{},
		podBuild:            map[string]matrixPodBuild{},
	}
	for _, c := range pairingSides {
		pt.allPods[c] = map[int32]map[string]bool{}
		if ir := view.Replicas[c]; ir != nil && shape.strategies[c] == pairingMatrixRebuild {
			for _, row := range ir.Status.InstanceStatuses {
				if op := row.Operation; op != nil && op.Type == v1beta1.InstanceOperationUpdate {
					pt.rebuilds[memberInstance{c, row.Index}] = matrixPodBuild{query.RevisionHashFromControllerRevisionName(op.TargetRevision), row.Incarnation}
				}
			}
		}
		for _, pod := range view.Pods[c] {
			index, ok := query.InstanceIdxFromLabels(pod)
			if !ok {
				continue
			}
			if pt.allPods[c][index] == nil {
				pt.allPods[c][index] = map[string]bool{}
			}
			pt.allPods[c][index][pod.Name] = true
			if inc, ok := query.InstanceIncarnationFromLabels(pod); ok {
				pt.podBuild[pod.Name] = matrixPodBuild{pod.Labels[query.LabelRevisionHash], inc}
			}
		}
	}
	fmt.Fprintf(&b, "tick=%d pairable engine=%d decoder=%d\n", view.Tick, pt.pairable[v1beta1.EngineComponent], pt.pairable[v1beta1.DecoderComponent])
	return pt, b.String()
}

// holdPairingMatrixRowToDeclaredStrategy fails a walk whose row names
// another update path than its scenario declares for a side: the strategy,
// the step in that strategy's branch of rollingUpdate, and the side's own
// maxUnavailable. The gates read a declared strategy off the replica, and
// the probe sizes its questions and the pairable minimum by the row, so
// the two must agree. A walk that declares none takes all three from its
// row.
func holdPairingMatrixRowToDeclaredStrategy(t *testing.T, view replay.TickView, shape mixedShape) {
	t.Helper()
	for _, c := range pairingSides {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		declared, carried := declaredStrategy(ir)
		if !carried {
			continue
		}
		step := intstr.IntOrString{Type: intstr.Int, IntVal: shape.steps[c]}
		holdRowToDeclaredStrategy(t, c, referenceShapeSide{strategy: shape.strategies[c], budget: step}, declared)
		var own *intstr.IntOrString
		if rolling := declared.RollingUpdate; rolling != nil {
			own = rolling.MaxUnavailable
		}
		unavailable := intstr.IntOrString{Type: intstr.Int, IntVal: shape.unavailable[c]}
		if own == nil || own.String() != unavailable.String() {
			t.Fatalf("the row names a maxUnavailable of %s for %s and the scenario declares %v", unavailable.String(), c, own)
		}
	}
}

// freshStart is an Instance a pass may start: not on the update revision,
// with no attempt open.
type freshStart struct {
	index   int32
	running string
	row     *v1beta1.OMENativeInstanceStatus
}

// freshStartCandidates lists a side's fresh starts in the order one pass
// consults them, the oldest running revision first and then by index, and
// counts the slots of the side's budget already taken: the attempts the
// side has open, and the Instances on the update revision that have no pod
// of it or whose pods of it do not all serve.
func freshStartCandidates(view replay.TickView, c v1beta1.ComponentType, ir *v1beta1.InferenceReplica) (open int32, candidates []freshStart) {
	number := map[string]int64{}
	for _, cr := range view.Revisions {
		number[cr.Name] = cr.Revision
	}
	serves := instancesServingRevision(view.Pods[c], ir.Status.UpdateRevision)
	rows := ir.Status.InstanceStatuses
	for i := range rows {
		row := &rows[i]
		switch {
		case row.Operation != nil:
			open++
		case row.RunningRevision != ir.Status.UpdateRevision:
			candidates = append(candidates, freshStart{index: row.Index, running: row.RunningRevision, row: row})
		case !serves[row.Index]:
			// An Instance on the update revision with no pod of it, or whose
			// pods of it do not all serve, holds a slot of the side's budget
			// until they do, as the update pass counts it
			// (ops.RolledInstanceNotServing).
			open++
		}
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		if number[candidates[i].running] != number[candidates[j].running] {
			return number[candidates[i].running] < number[candidates[j].running]
		}
		return candidates[i].index < candidates[j].index
	})
	return open, candidates
}

// instancesServingRevision reports, for every Instance with a live pod of
// the revision, whether all of those pods are Ready and serving.
func instancesServingRevision(pods []*corev1.Pod, revision string) map[int32]bool {
	hash := query.RevisionHashFromControllerRevisionName(revision)
	serves := map[int32]bool{}
	for _, pod := range pods {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || pod.DeletionTimestamp != nil || pod.Labels[query.LabelRevisionHash] != hash {
			continue
		}
		if _, seen := serves[index]; !seen {
			serves[index] = true
		}
		serves[index] = serves[index] && servingPod(pod)
	}
	return serves
}

// Each side makes one pass. Its next request sees the rows its own pass has
// written and the number of starts the pass has already admitted.
func askPairingMatrixStarts(t *testing.T, b *strings.Builder, view replay.TickView, shape mixedShape, reads client.Reader) ([]gateAnswer, map[v1beta1.ComponentType][]int32) {
	t.Helper()
	var answers []gateAnswer
	admitted := map[v1beta1.ComponentType][]int32{}
	for _, c := range pairingSides {
		if view.Replicas[c] == nil {
			continue
		}
		consults, starts := pairingMatrixStartPass(t, b, view, shape, reads, c)
		answers = append(answers, consults...)
		if len(starts) != 0 {
			admitted[c] = starts
		}
	}
	return answers, admitted
}

func pairingMatrixStartPass(t *testing.T, b *strings.Builder, view replay.TickView, shape mixedShape, reads client.Reader, c v1beta1.ComponentType) ([]gateAnswer, []int32) {
	t.Helper()
	view.Replicas = maps.Clone(view.Replicas)
	ir := view.Replicas[c].DeepCopy()
	view.Replicas[c] = ir
	target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
	open, candidates := freshStartCandidates(view, c, ir)
	var answers []gateAnswer
	var started []int32
	for i, cand := range candidates {
		inFlight := int32(len(started))
		if open+inFlight >= shape.steps[c] {
			break
		}
		// The pass names the starts it already admitted, so the gate
		// counts each through either its row or the pass, never both.
		charged := workloadtypes.InFlightStarts{Unavailable: inFlight, Instances: started}
		if shape.surges(c) {
			charged = workloadtypes.InFlightStarts{Surge: inFlight, Instances: started}
		}
		allowed, gate, reason := coordination.EvaluateUpdateGateForPass(context.Background(), reads, view.Service, c,
			cand.running, target, shape.startEvents, shape.defaults, shape.strategies[c], charged, nil)
		answer := gateAnswer{component: c, inFlight: inFlight, allowed: allowed, gate: gate, reason: reason}
		answers = append(answers, answer)
		writePairingStart(b, view.Tick, shape, ir.Status.CurrentRevision, cand, answer)
		if !allowed {
			continue
		}
		started = append(started, cand.index)
		if open+int32(len(started)) < shape.steps[c] && i+1 < len(candidates) {
			cand.publishStart(t, view, shape.strategies[c], ir)
			reads = mixedReader(t, view, shape)
		}
	}
	return answers, started
}

// The workload writes the update to the acting replica before the next consult.
// Only the private copy of the row receives that write.
func (cand freshStart) publishStart(t *testing.T, view replay.TickView, strategy workloadtypes.UpdateStrategyType, ir *v1beta1.InferenceReplica) {
	t.Helper()
	row := v1beta1convert.InstanceStatusToWorkload(*cand.row)
	input := workloadtypes.ReconcileInput{
		Clock: clocktesting.NewFakeClock(view.Now),
		MutateInstance: func(_ context.Context, _ int32, change func(*workloadtypes.InstanceStatus) bool) error {
			if change(&row) {
				*cand.row = v1beta1convert.InstanceStatusFromWorkload(row)
			}
			return nil
		},
	}
	ctx, target := context.Background(), ir.Status.UpdateRevision
	var timeout time.Duration
	if life := ir.Spec.Lifecycle; life != nil && life.InstanceReadyTimeout != nil {
		timeout = life.InstanceReadyTimeout.Duration
	}
	var err error
	switch strategy {
	case workloadtypes.UpdateStrategySurgeThenDrain:
		err = status.StampSurging(ctx, input, cand.index, target, strategy, timeout)
	case workloadtypes.UpdateStrategyRecreatePod:
		_, err = status.StampRecreating(ctx, input, cand.index, target, "", strategy, timeout, false)
	default:
		_, err = status.StampUpdatingInPlace(ctx, input, cand.index, target, strategy, timeout, &row)
	}
	if err != nil {
		t.Fatalf("publish the %s start of Instance %d: %v", strategy, cand.index, err)
	}
}

func writePairingStart(b *strings.Builder, tick int, shape mixedShape, current string, cand freshStart, a gateAnswer) {
	start, already := "recreate-start", "pods-already-out"
	switch {
	case shape.surges(a.component):
		start, already = "surge-start", "surges-already-open"
	case shape.patchesInPlace(a.component):
		start = "in-place-start"
	}
	from := ""
	if cand.running != current {
		from = " from=" + query.RevisionHashFromControllerRevisionName(cand.running)
	}
	answer := "allow"
	if !a.allowed {
		answer = "deny gate=" + string(a.gate)
	}
	fmt.Fprintf(b, "tick=%d gate %s %s instance=%d%s %s=%d %s reason=%q\n", tick, a.component, start, cand.index, from, already, a.inFlight, answer, a.reason)
}

// askPairingMatrixDrains asks the production drain gate, on every surging
// side in Instance order, about the old pods of an Instance whose
// replacement serves beside them, or about a serving replacement the roll
// target moved past, which the roll retires with its old pod staying.
// Each consult reads the pods the consults before it, on either side,
// admitted out of rotation, as a pass reads what an earlier pass or an
// earlier item of its own unrouted. Where the gate keeps, under the
// Pairing gate, the replacement of an Instance that itself runs the update
// revision, the probe asks next about the Instance's own pods
// (askPairingMatrixFinish). It writes each answer to the record, naming
// the pods already out, and returns the answers, which of them retire a
// replacement, the answers on own pods, and the pods each question lets go.
func askPairingMatrixDrains(t *testing.T, b *strings.Builder, view replay.TickView, shape mixedShape) ([]drainAnswer, map[v1beta1.ComponentType]map[int32]bool, []pairingMatrixOwnPodAnswer, map[v1beta1.ComponentType]map[int32][]string) {
	t.Helper()
	var drains []drainAnswer
	var ownPods []pairingMatrixOwnPodAnswer
	retired := map[v1beta1.ComponentType]map[int32]bool{}
	letGo := map[v1beta1.ComponentType]map[int32][]string{}
	out := map[string]bool{}
	reads := mixedReader(t, view, shape)
	for _, c := range pairingSides {
		ir := view.Replicas[c]
		if ir == nil || !shape.surges(c) {
			continue
		}
		target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
		replacing := map[int32]bool{}
		for _, index := range servingReplacementInstances(view.Pods[c], ir.Status.UpdateRevision) {
			replacing[index] = true
		}
		leftovers := map[int32]string{}
		for _, left := range leftoverReplacements(ir, view.Pods[c]) {
			leftovers[left.index] = left.pod
		}
		for _, row := range ir.Status.InstanceStatuses {
			index := row.Index
			var source []string
			kind := "drain"
			switch {
			case replacing[index]:
				source = servingPodsOff(view.Pods[c], index, ir.Status.UpdateRevision)
			case leftovers[index] != "":
				source, kind = []string{leftovers[index]}, "retire"
				if retired[c] == nil {
					retired[c] = map[int32]bool{}
				}
				retired[c][index] = true
			default:
				continue
			}
			allowed, gate, reason := coordination.EvaluatePairingDrain(context.Background(), reads, view.Service, c, target, shape.defaults, source)
			asked := drainAnswer{component: c, instance: index, allowed: allowed, gate: gate, reason: reason}
			drains = append(drains, asked)
			writePairingMatrixDrainAnswer(b, view.Tick, kind, asked, source, "", out)
			if !allowed {
				kept := source
				source = nil
				if kind == "drain" && gate == v1beta1.RolloutHoldGatePairing && row.RunningRevision == ir.Status.UpdateRevision {
					own := askPairingMatrixFinish(b, view, shape, reads, asked, kept[0], out)
					ownPods = append(ownPods, own)
					source = own.letGo()
				}
			}
			letGo[c] = withLetGo(letGo[c], index, source)
			for _, name := range source {
				out[name] = true
			}
			reads = pairingMatrixReaderOut(t, view, shape, out)
		}
	}
	return drains, retired, ownPods, letGo
}

// writePairingMatrixDrainAnswer writes one answer of the drain gate to the
// record: the kind of question, the pods asked about, the replacement the
// gate kept when the question follows from one, the pods already out, and
// the answer.
func writePairingMatrixDrainAnswer(b *strings.Builder, tick int, kind string, d drainAnswer, source []string, kept string, out map[string]bool) {
	seen := ""
	if kept != "" {
		seen = " kept=" + kept
	}
	if len(out) > 0 {
		seen += " out=" + strings.Join(sortedNames(out), ",")
	}
	answer := "allow"
	if !d.allowed {
		answer = "deny gate=" + string(d.gate)
	}
	fmt.Fprintf(b, "tick=%d %s %s instance=%d source=%s%s %s reason=%q\n", tick, kind, d.component, d.instance, strings.Join(source, ","), seen, answer, d.reason)
}

// askPairingMatrixFinish asks the drain gate what the engine asks after the
// gate refused, under the Pairing gate, to let go a serving replacement
// that the roll target moved past. The engine keeps that pod and ends the
// surge on the pod's revision, so the question is about the Instance's own
// pods, the ones on the update revision, leaving beside the kept pod. It
// writes the answer to the record as a finish.
func askPairingMatrixFinish(b *strings.Builder, view replay.TickView, shape mixedShape, reads client.Reader, refused drainAnswer, keptPod string, out map[string]bool) pairingMatrixOwnPodAnswer {
	c, index := refused.component, refused.instance
	ir := view.Replicas[c]
	update := query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision)
	own := pairingMatrixOwnPodAnswer{drainAnswer: drainAnswer{component: c, instance: index}}
	keptHash := ""
	for _, pod := range view.Pods[c] {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || idx != index {
			continue
		}
		switch {
		case pod.Name == keptPod:
			keptHash = pod.Labels[query.LabelRevisionHash]
		case servingPod(pod) && pod.Labels[query.LabelRevisionHash] == update:
			own.names = append(own.names, pod.Name)
		}
	}
	sort.Strings(own.names)
	kept := revisionNamed(view, ir.Namespace, strings.TrimSuffix(ir.Status.UpdateRevision, update)+keptHash)
	own.allowed, own.gate, own.reason = coordination.EvaluatePairingDrain(context.Background(), reads, view.Service, c, kept, shape.defaults, own.names)
	writePairingMatrixDrainAnswer(b, view.Tick, "finish", own.drainAnswer, own.names, keptPod, out)
	return own
}

// leftoverReplacement is a serving pod of an Instance on a revision that is
// neither the one the Instance runs nor the Component's update revision:
// a replacement whose attempt the roll target moved past.
type leftoverReplacement struct {
	index int32
	pod   string
}

// leftoverReplacements lists a Component's leftover replacements in Instance
// order; an Instance that already serves a pod on the update revision has
// its leftover read as a plain drain instead.
func leftoverReplacements(ir *v1beta1.InferenceReplica, pods []*corev1.Pod) []leftoverReplacement {
	running := map[int32]string{}
	for _, row := range ir.Status.InstanceStatuses {
		running[row.Index] = query.RevisionHashFromControllerRevisionName(row.RunningRevision)
	}
	update := query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision)
	onUpdate := map[int32]bool{}
	for _, pod := range pods {
		if index, ok := query.InstanceIdxFromLabels(pod); ok && servingPod(pod) && pod.Labels[query.LabelRevisionHash] == update {
			onUpdate[index] = true
		}
	}
	var out []leftoverReplacement
	for _, pod := range pods {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || !servingPod(pod) || onUpdate[index] {
			continue
		}
		if hash := pod.Labels[query.LabelRevisionHash]; hash != update && hash != running[index] {
			out = append(out, leftoverReplacement{index: index, pod: pod.Name})
		}
	}
	return out
}

// assertPairingMatrixFollowsTheGates holds the staging to the gates'
// answers: every Instance that opened an attempt on a tick, read as a pod
// of its own it did not have the tick before, was admitted by the update
// gate on the tick before; and every pod of a surging side that left
// rotation was allowed to leave by the drain gate on the tick before,
// whether it was an old pod beside its replacement or a replacement the
// roll target moved past. A push moves the target and restarts the counts
// under it, so the tick after a push is not read for starts.
func assertPairingMatrixFollowsTheGates(t *testing.T, w pairingMatrixWalk, ticks []pairingMatrixTick) {
	t.Helper()
	shape := w.shape()
	for i := 1; i < len(ticks); i++ {
		prev, cur := ticks[i-1], ticks[i]
		for _, c := range pairingSides {
			if cur.target[c] == prev.target[c] {
				assertStartsWereAdmitted(t, prev, cur, c)
			}
			if shape.surges(c) {
				assertDrainsWereAllowed(t, prev, cur, c)
			}
		}
	}
}

// assertStartsWereAdmitted holds every pod of side c that is new on cur to
// an admitted start of its Instance on prev.
func assertStartsWereAdmitted(t *testing.T, prev, cur pairingMatrixTick, c v1beta1.ComponentType) {
	t.Helper()
	for index, names := range cur.allPods[c] {
		for name := range names {
			member := memberInstance{c, index}
			if prev.allPods[c][index][name] || containsIndex(prev.admitted[c], index) || prev.expectsRebuiltPod(cur, member, name) {
				continue
			}
			t.Errorf("tick %d: %s %d opened an attempt (pod %s) that the update gate did not admit at tick %d", cur.tick, c, index, name, prev.tick)
		}
	}
}

// assertDrainsWereAllowed holds every pod of side c that left rotation on
// cur to an allowed drain answer on its Instance on prev: the answer on
// the Instance's own pods where the pod is one of them, else the answer on
// the drain of its old pods or of its replacement.
func assertDrainsWereAllowed(t *testing.T, prev, cur pairingMatrixTick, c v1beta1.ComponentType) {
	t.Helper()
	for index, pods := range prev.podsOf[c] {
		for name := range pods {
			if cur.podsOf[c][index][name] {
				continue
			}
			d, asked := prev.drain(c, index)
			if own, ok := prev.ownPodAnswer(c, index, name); ok {
				d = own
			}
			switch {
			case !asked:
				t.Errorf("tick %d: pod %s of %s %d left rotation, but the drain gate was not asked about it at tick %d; stage the replacement Ready one tick before the old pod leaves", cur.tick, name, c, index, prev.tick)
			case !d.allowed:
				t.Errorf("tick %d: pod %s of %s %d left rotation, but the drain gate kept it at tick %d (gate=%s reason=%q)", cur.tick, name, c, index, prev.tick, d.gate, d.reason)
			}
		}
	}
}

// assertPairingMatrixStagesTheAnswers holds the staging to the gates'
// answers the other way round: the walk stages every start the update gate
// admitted and every drain the drain gate allowed, on the tick after. A
// gate that admits more than the walk stages therefore fails the walk,
// whatever its gate record says, unless the answer falls on the tick
// before a push.
func assertPairingMatrixStagesTheAnswers(t *testing.T, w pairingMatrixWalk, ticks []pairingMatrixTick) {
	t.Helper()
	for _, finding := range pairingMatrixUnstagedAnswers(w, ticks) {
		t.Error(finding)
	}
}

// pairingMatrixUnstagedAnswers lists the answers a walk does not stage, tick
// by tick. A push moves the target and restarts the counts under it, so the
// tick after a push is not read for starts.
func pairingMatrixUnstagedAnswers(w pairingMatrixWalk, ticks []pairingMatrixTick) []string {
	shape := w.shape()
	var findings []string
	for i := 1; i < len(ticks); i++ {
		prev, cur := ticks[i-1], ticks[i]
		for _, c := range pairingSides {
			if cur.target[c] == prev.target[c] {
				findings = append(findings, unstagedStarts(prev, cur, c)...)
			}
			if shape.surges(c) {
				findings = append(findings, undrainedPods(prev, cur, c)...)
			}
		}
	}
	return findings
}

// unstagedStarts lists the Instances of side c that the update gate
// admitted on prev and that are the same on cur: no pod came or went, none
// entered or left rotation, and the Instance was not promoted.
func unstagedStarts(prev, cur pairingMatrixTick, c v1beta1.ComponentType) []string {
	var findings []string
	for _, index := range prev.admitted[c] {
		moved := !sameNames(prev.allPods[c][index], cur.allPods[c][index]) ||
			!sameNames(prev.podsOf[c][index], cur.podsOf[c][index]) ||
			prev.promotedAt[c][index] != cur.promotedAt[c][index]
		if !moved {
			findings = append(findings, fmt.Sprintf("tick %d: the update gate admitted a start of %s %d at tick %d, and the walk opened no attempt", cur.tick, c, index, prev.tick))
		}
	}
	return findings
}

// undrainedPods lists the pods of side c that the drain gate let go on prev
// and that are still in rotation on cur.
func undrainedPods(prev, cur pairingMatrixTick, c v1beta1.ComponentType) []string {
	indexes := make([]int32, 0, len(prev.letGo[c]))
	for index := range prev.letGo[c] {
		indexes = append(indexes, index)
	}
	sort.Slice(indexes, func(i, j int) bool { return indexes[i] < indexes[j] })
	var findings []string
	for _, index := range indexes {
		for _, name := range prev.letGo[c][index] {
			if cur.podsOf[c][index][name] {
				findings = append(findings, fmt.Sprintf("tick %d: the drain gate let pod %s of %s %d go at tick %d, and the walk keeps it in rotation", cur.tick, name, c, index, prev.tick))
			}
		}
	}
	return findings
}

// withLetGo notes the pods that the drain gate lets go for one Instance,
// and returns the side's notes. A question that lets no pod go notes
// nothing.
func withLetGo(byInstance map[int32][]string, index int32, pods []string) map[int32][]string {
	if len(pods) == 0 {
		return byInstance
	}
	if byInstance == nil {
		byInstance = map[int32][]string{}
	}
	byInstance[index] = pods
	return byInstance
}

// sameNames reports whether two sets of pod names are equal.
func sameNames(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for name := range a {
		if !b[name] {
			return false
		}
	}
	return true
}

func containsIndex(list []int32, index int32) bool {
	for _, i := range list {
		if i == index {
			return true
		}
	}
	return false
}

// assertKeeperHoldsUntilThePeerServes holds the last change of the walk to
// the story its row states: while the other side serves and none of its
// pods serves the keeper's new protocol, every drain of a keeper's old pod
// beside its serving replacement is denied under the Pairing gate because
// the replacement cannot pair yet; once one does, every kept Instance's
// drain is admitted the last time it is asked, and any hold in between is
// the Pairing gate's own (the pairable minimum of the other side, or the
// last pair). While the other side has no serving pod at all, no pair is
// left to protect, so the gate lets the old pod go, and a kept pod that
// leaves then counts as let go. The last change begins at the last push
// that moved the target. A question about a replacement that the roll
// target moved past is no drain of an old pod, so its answer is not read
// here where the gate kept that replacement.
func assertKeeperHoldsUntilThePeerServes(t *testing.T, w pairingMatrixWalk, ticks []pairingMatrixTick) {
	t.Helper()
	other := pairingPeerOf(w.keeper)
	first := 0
	for i := 1; i < len(ticks); i++ {
		if ticks[i].target[w.keeper] != ticks[i-1].target[w.keeper] {
			first = i
		}
	}
	kept, released := 0, 0
	keptInstances := map[int32]bool{}
	lastAnswer := map[int32]drainAnswer{}
	for _, pt := range ticks[first:] {
		for _, d := range pt.drains {
			if d.component != w.keeper || pt.retired[w.keeper][d.instance] || pt.keptReplacement(d.component, d.instance) {
				continue
			}
			switch {
			case len(pt.podsOf[other]) == 0:
				if !d.allowed {
					t.Errorf("tick %d: no %s pod serves at all, so no pair is left to protect and the old pod of %s %d may go; got gate=%s reason=%q", pt.tick, other, w.keeper, d.instance, d.gate, d.reason)
					continue
				}
				if keptInstances[d.instance] {
					lastAnswer[d.instance] = d
					released++
					delete(keptInstances, d.instance)
				}
			case !pt.servesNew[other]:
				kept++
				keptInstances[d.instance] = true
				want := fmt.Sprintf("the replacement %s cannot pair because no serving %s runs cohort", w.keeper, other)
				if d.allowed || d.gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(d.reason, want) {
					t.Errorf("tick %d: no %s pod of the new protocol serves, so the old pod of %s %d must stay in rotation under the Pairing gate; got allowed=%v gate=%s reason=%q", pt.tick, other, w.keeper, d.instance, d.allowed, d.gate, d.reason)
				}
			case keptInstances[d.instance]:
				lastAnswer[d.instance] = d
				if d.allowed {
					released++
					delete(keptInstances, d.instance)
				} else if d.gate != v1beta1.RolloutHoldGatePairing {
					t.Errorf("tick %d: the kept old pod of %s %d is held by gate %s, not the Pairing gate: %q", pt.tick, w.keeper, d.instance, d.gate, d.reason)
				}
			}
		}
	}
	for index, d := range lastAnswer {
		if !d.allowed {
			t.Errorf("the kept old pod of %s %d was still held when last asked (gate=%s reason=%q)", w.keeper, index, d.gate, d.reason)
		}
	}
	if kept == 0 || released == 0 {
		t.Fatalf("%s: the scenario does not drive the pictures its row states (kept while the other side served the old protocol alone %d, let go afterwards %d)", w.scenario, kept, released)
	}
}

// The first start on the waiting side must keep every pair from the rollback
// until the gate admits it. The walk must show both the refusal and the release.
func assertTheNamedSideWaitsAtTheTakeBack(t *testing.T, w pairingMatrixWalk, ticks []pairingMatrixTick) {
	t.Helper()
	side := w.waits
	first := len(ticks) - 1
	for first > 0 && ticks[first-1].target[side] == ticks[first].target[side] {
		first--
	}
	if first <= 0 || ticks[first].target[side] == "" || ticks[first].target[side] != ticks[0].target[side] {
		t.Fatalf("the %s side must return to its original revision", side)
	}
	for i, pt := range ticks[first:] {
		start, asked := pt.answer(side, 0)
		if !asked {
			t.Fatalf("tick %d: the %s side did not ask to start", pt.tick, side)
		}
		if start.allowed && i > 0 {
			return
		}
		if start.allowed || start.gate != v1beta1.RolloutHoldGatePairing {
			t.Fatalf("tick %d: the %s side must wait for a partner (allowed=%v gate=%s reason=%q)", pt.tick, side, start.allowed, start.gate, start.reason)
		}
	}
	t.Errorf("the %s side never resumes after the rollback", side)
}

// assertPairingMatrixMinimumHeld holds every tick to each side's pairable
// minimum, its desired count less its own maxUnavailable. The side the
// row names as recorded may dip below it only while the other side gives
// it no partner at all: an Instance of the other side has no pod in
// rotation, for its rebuild, or the two sides serve no protocol in common,
// the rebuilt side having moved first and alone. With one pod a side
// beside a rebuilt peer no order of steps keeps a partner through either,
// and the walk records the dips it passes through on its way to the end.
// A row that records ticks with no pair lets both sides dip on a tick
// where no Instance of either side has a partner, for the same two
// reasons, and its walk must show such a tick.
func assertPairingMatrixMinimumHeld(t *testing.T, w pairingMatrixWalk, ticks []pairingMatrixTick) {
	t.Helper()
	findings, recorded := pairingMatrixMinimumFindings(w, ticks)
	for _, dip := range recorded {
		t.Log(dip)
	}
	for _, finding := range findings {
		t.Error(finding)
	}
}

// pairingMatrixMinimumFindings is assertPairingMatrixMinimumHeld's reading
// of the ticks: the sentences the check fails with, and the dips the row
// records.
func pairingMatrixMinimumFindings(w pairingMatrixWalk, ticks []pairingMatrixTick) (findings, recorded []string) {
	shape := w.shape()
	noPairTicks := 0
	for _, pt := range ticks {
		noPair := pt.pairable[v1beta1.EngineComponent] == 0 && pt.pairable[v1beta1.DecoderComponent] == 0
		if noPair {
			noPairTicks++
		}
		for _, c := range pairingSides {
			minimum := int(pt.desired[c] - shape.unavailable[c])
			if pt.pairable[c] >= minimum {
				continue
			}
			if c == w.minimumRecorded || (w.noPairRecorded && noPair) {
				if why := recordedDip(pt, c); why != "" {
					recorded = append(recorded, fmt.Sprintf("tick %d: %d %s Instance(s) have a partner, below the side's pairable minimum of %d, %s; the row records this dip", pt.tick, pt.pairable[c], c, minimum, why))
					continue
				}
			}
			findings = append(findings, fmt.Sprintf("tick %d: %d %s Instance(s) have a partner, below the side's pairable minimum of %d (%d less maxUnavailable %d)", pt.tick, pt.pairable[c], c, minimum, pt.desired[c], shape.unavailable[c]))
		}
	}
	if w.noPairRecorded && noPairTicks == 0 {
		findings = append(findings, "the row records ticks on which no Instance of either side has a partner, and the walk shows none")
	}
	return findings, recorded
}

// assertAPairStaysWhereNoSideRebuilds holds every tick of a walk on which
// both sides surge or patch in place to one pair at least: some prefill
// Instance and some decode Instance have a partner. A rebuilt side takes
// its old pod down first, so with one pod on it no order of steps keeps
// the pair, and such a walk is not read.
func assertAPairStaysWhereNoSideRebuilds(t *testing.T, w pairingMatrixWalk, ticks []pairingMatrixTick) {
	t.Helper()
	if w.engine == pairingMatrixRebuild || w.decoder == pairingMatrixRebuild {
		return
	}
	for _, pt := range ticks {
		for _, c := range pairingSides {
			if pt.pairable[c] < 1 {
				t.Errorf("tick %d: no %s Instance has a partner, and neither side takes its old pod down first", pt.tick, c)
			}
		}
	}
}

// The matrix probe counts the Instances with a partner on every tick of
// every walk, so it holds reading L, the pairable minimum, on walks that
// change the pairing protocol. A row that names a side as recorded,
// or records ticks with no pair, shows a side under its minimum and is
// named for it. A row whose minimum is zero on both sides, one pod a side
// with one allowed out on each, can fail on nothing, so it is declared for
// neither.
func init() {
	declareHeld(heldReading{
		Reading: readingPairableCapacity, Probe: "TestPrefillDecodePairingMatrixGateProbe", By: "assertPairingMatrixMinimumHeld",
		Counts:  "counts, per side and tick, the Instances whose serving pod has a serving partner it can pair with, against the side's count less its own maxUnavailable.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string {
			return pairingMatrixWalksWhere(func(w pairingMatrixWalk) bool { return w.holdsItsMinimum() && pairingMatrixRowBoundsASide(w) })
		},
		Named: func() []string {
			return pairingMatrixWalksWhere(func(w pairingMatrixWalk) bool { return !w.holdsItsMinimum() })
		},
		Refuses: pairingMatrixMinimumRefusesASideWithNoPartner,
	})
}

// pairingMatrixWalksWhere lists the matrix walks whose row passes keep.
func pairingMatrixWalksWhere(keep func(pairingMatrixWalk) bool) []string {
	var out []string
	for _, w := range pairingMatrixWalks {
		if keep(w) {
			out = append(out, w.scenario)
		}
	}
	return out
}

// pairingMatrixRowBoundsASide reports a row that holds some side to a
// minimum above zero: the side's count is larger than its own
// maxUnavailable.
func pairingMatrixRowBoundsASide(w pairingMatrixWalk) bool {
	scenario := corpusScenario(w.scenario)
	if scenario == nil {
		return false
	}
	shape := w.shape()
	for _, c := range pairingSides {
		if scenario.Initial.Service.Components[string(c)].Replicas > shape.unavailable[c] {
			return true
		}
	}
	return false
}

// pairingMatrixMinimumRefusesASideWithNoPartner hands the reading a walk
// with the decode side's pods gone on every tick, so no prefill Instance
// has a partner, and returns what it finds.
func pairingMatrixMinimumRefusesASideWithNoPartner(t *testing.T) []string {
	held := map[string]pairingMatrixWalk{}
	var names []string
	for _, w := range pairingMatrixWalks {
		if w.holdsItsMinimum() && pairingMatrixRowBoundsASide(w) {
			held[w.scenario] = w
			names = append(names, w.scenario)
		}
	}
	return refusedOnAWalk(names, func(name string) []string {
		w := held[name]
		var ticks []pairingMatrixTick
		observeWalk(t, name, func(view replay.TickView) {
			gone := withoutPods(view, v1beta1.DecoderComponent)
			ticks = append(ticks, pairingMatrixTick{pairableMinimumTick: pairableMinimumTickOf(gone, w.shape(), nil, nil)})
		})
		findings, _ := pairingMatrixMinimumFindings(w, ticks)
		return findings
	})
}

// recordedDip says why a dip of side c is one the row may record: an
// Instance of the other side has no pod in rotation, or no serving pod of
// either side pairs with one of the other, the sides serving no protocol
// in common. "" when neither holds: pairs exist and the side is short of
// its minimum all the same.
func recordedDip(pt pairingMatrixTick, c v1beta1.ComponentType) string {
	other := pairingPeerOf(c)
	switch {
	case len(pt.podsOf[other]) < int(pt.desired[other]):
		return fmt.Sprintf("while the %s side has an Instance with no pod in rotation", other)
	case pt.pairable[c] == 0 && pt.pairable[other] == 0 && len(pt.podsOf[c]) > 0:
		return fmt.Sprintf("while the %s and %s pods in rotation serve no protocol in common", c, other)
	}
	return ""
}

// describePairingMatrixPods writes the tick's clock, each side's pods by
// version, what each replica publishes, and the group's state.
func describePairingMatrixPods(b *strings.Builder, view replay.TickView) {
	at := view.Now.Sub(replay.DefaultOptions().Start)
	fmt.Fprintf(b, "tick=%d now=t+%s\n", view.Tick, at)
	for _, c := range pairingSides {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		fmt.Fprintf(b, "tick=%d %s pods %s\n", view.Tick, c, podsByVersion(view.Pods[c]))
		fmt.Fprintf(b, "tick=%d %s replica current=%s update=%s replicas=%d ready=%d serving=%d updated=%d\n", view.Tick, c,
			query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision), query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision),
			ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.UpdatedReplicas)
	}
	fmt.Fprintf(b, "tick=%d group %s\n", view.Tick, groupSummary(view.Service))
}

// pairingMatrixReaderOut is mixedReader with the named pods already out of
// rotation. A consult later in a pass reads the pods that an earlier drain
// of the same pass took out.
func pairingMatrixReaderOut(t *testing.T, view replay.TickView, shape mixedShape, out map[string]bool) client.Reader {
	t.Helper()
	for _, c := range pairingSides {
		var names []string
		for _, pod := range view.Pods[c] {
			if out[pod.Name] {
				names = append(names, pod.Name)
			}
		}
		if len(names) > 0 {
			view = takenOutOfRotation(view, c, names)
		}
	}
	return mixedReader(t, view, shape)
}
