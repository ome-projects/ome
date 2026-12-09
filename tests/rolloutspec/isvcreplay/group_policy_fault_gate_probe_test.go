package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Each walk names its group policy and the batch waits that OME must report.
type groupPolicyFaultWalk struct {
	name  string
	shape referenceShape
	// policy is the group's pacing: none, rolling, ratio, bluegreen or
	// sequential.
	policy string
	// op is idle, push or held.
	op string
	// batchHold says whether the record shows the batch step holding a
	// start while the group reads ScalingDown.
	batchHold bool
}

// Each family adds the walks whose batch starts it checks.
var groupPolicyFaultWalks []groupPolicyFaultWalk

// Rebuilding a lost instance on version 2 can put its side ahead of the next batch.
const driftRebuiltOnTheTarget = "the Instance the fault took is rebuilt onto version 2 outside the batch plan, so its side runs one Instance of version 2 ahead of the plan between batches, past the tolerance, until the next batch lands"

// Rounding a batch to whole instances can move the two sides outside the ratio band.
const (
	gpfDriftTwelveEight = "the steps of 2 prefill and 1 decode are not the sides' 3:2, so between batches version 2 runs two prefill for each decode, past the group's tolerance, until the prefill side finishes. Rebuilding a lost instance on version 2 adds to the gap"
	gpfDriftTwelveFour  = "the steps of 2 prefill and 1 decode are not the sides' 3:1, so from the third batch version 2 runs two prefill for each decode, past the group's tolerance, until the decode side finishes. Rebuilding a lost instance on version 2 adds to the gap"
)

// A proposed start must fit the previous pass's gate answer. Each walk also checks batch waits, ratio and completion.
func TestGroupPolicyFaultGateProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	seen := map[string]bool{}
	for _, walk := range groupPolicyFaultWalks {
		if seen[walk.name] {
			t.Fatalf("walk %s is read twice", walk.name)
		}
		seen[walk.name] = true
		tc, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.name)
		}
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			requireGroupStrategies(t, tc.scenario, walk.shape)
			var ticks []referenceShapeTick
			var prior groupReplicaChoices
			observe := func(view replay.TickView) {
				checkGroupPodAssignments(t, view, tc.scenario.Timeline[view.Tick-1])
				prior = checkGroupReplicaChoices(t, view, prior)
				_, pt := describeReferenceShapeTick(t, view, walk.shape)
				ticks = append(ticks, pt)
			}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe, ObserveReplicaUpdates: true})
			if err != nil {
				t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
			}
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the probe changed the trace of %s", walk.name)
			}
			assertGroupPolicyFaultWalk(t, walk, ticks)
		})
	}
}

// assertGroupPolicyFaultWalk holds one walk's record to the readings.
func assertGroupPolicyFaultWalk(t *testing.T, walk groupPolicyFaultWalk, ticks []referenceShapeTick) {
	t.Helper()
	runOpened := false
	holdsInScalingDown := 0
	band := gpfBand{worstDen: 1}
	for i, pt := range ticks {
		if pt.runOpen {
			runOpened = true
		}
		if i == 0 {
			continue
		}
		holdGroupPolicyStarts(t, walk, ticks[i-1], pt)
		holdsInScalingDown += batchHoldsWhileScalingDown(pt)
		band.read(walk, pt)
	}
	holdGroupPolicyEnd(t, walk, ticks[len(ticks)-1], runOpened)
	holdGroupPolicyPacing(t, walk, holdsInScalingDown, band)
}

// A missing pod can be rebuilt under either strategy. Drain-first updates can also rebuild a pod that remains present but cannot serve.
func gatedStartsBetween(prev, pt referenceShapeTick, c v1beta1.ComponentType, strategy workloadtypes.UpdateStrategyType) (starts, exempt int32) {
	for index, row := range pt.rows[c] {
		before, existed := prev.rows[c][index]
		if !existed || before.toward || before.promoted || (!row.toward && !row.promoted) {
			continue
		}
		if before.pods == 0 || (!before.serving && strategy != workloadtypes.UpdateStrategySurgeThenDrain) {
			exempt++
			continue
		}
		starts++
	}
	return starts, exempt
}

// holdGroupPolicyStarts holds every start the tick shows to the gate's
// answer on the previous tick's picture.
func holdGroupPolicyStarts(t *testing.T, walk groupPolicyFaultWalk, prev, pt referenceShapeTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	grouped := walk.policy != "none"
	for _, c := range walk.shape.order {
		starts, exempt := gatedStartsBetween(prev, pt, c, walk.shape.sides[c].strategy)
		if starts == 0 {
			continue
		}
		if grouped && !prev.runOpen && (c == eng || c == dec) {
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

// batchHoldsWhileScalingDown counts the sides the batch step holds on the
// tick while the group reads ScalingDown.
func batchHoldsWhileScalingDown(pt referenceShapeTick) int {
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

// gpfBand is what the record shows between batches of a ratio group: the
// worst skew of version 2 across the sides and the ticks past the
// tolerance.
type gpfBand struct {
	worstNum, worstDen int64
	worstBetween       string
	driftTicks         []string
}

// read takes the tick's picture where both sides are between batches.
func (b *gpfBand) read(walk groupPolicyFaultWalk, pt referenceShapeTick) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	if walk.policy != "ratio" || !pt.runOpen || (pt.settled[eng] && pt.settled[dec]) || pt.desired[eng] == 0 || pt.desired[dec] == 0 || pt.open(eng) != 0 || pt.open(dec) != 0 {
		return
	}
	num, den := skewPoints(int64(pt.promoted(eng)), int64(pt.desired[eng]), int64(pt.promoted(dec)), int64(pt.desired[dec]))
	picture := fmt.Sprintf("tick %d: version 2 runs %d of %d prefill and %d of %d decode (%.1f points)", pt.tick, pt.promoted(eng), pt.desired[eng], pt.promoted(dec), pt.desired[dec], float64(num)/float64(den))
	if num*b.worstDen > b.worstNum*den {
		b.worstNum, b.worstDen, b.worstBetween = num, den, picture
	}
	if num > walk.shape.tolerance*den {
		b.driftTicks = append(b.driftTicks, picture)
	}
}

// holdGroupPolicyEnd holds the walk's last tick: every Instance on its
// revision, the run closed where one opened, the group Idle.
func holdGroupPolicyEnd(t *testing.T, walk groupPolicyFaultWalk, last referenceShapeTick, runOpened bool) {
	t.Helper()
	for _, c := range walk.shape.order {
		if got := len(last.rows[c]); got != int(last.desired[c]) {
			t.Errorf("%s: at the end %s reports %d instances, want %d", walk.name, c, got, last.desired[c])
		}
		for index := range last.desired[c] {
			row := last.rows[c][index]
			if !row.promoted || row.toward || !row.serving {
				t.Errorf("%s: at the end %s instance %d must serve on its requested revision", walk.name, c, index)
			}
		}
		if !last.settled[c] {
			t.Errorf("%s: at the end the %s replica has not promoted its current revision", walk.name, c)
		}
	}
	grouped := walk.policy != "none"
	switch {
	case walk.op == "idle":
		if runOpened || last.closed {
			t.Errorf("%s: a run opened on a service nobody pushed", walk.name)
		}
	case !grouped:
		// a push with no rollout group rolls each side under its own budget
		// and opens no run
		if runOpened || last.closed {
			t.Errorf("%s: a run opened on a push with no group", walk.name)
		}
	default:
		if last.runOpen || !last.closed {
			t.Errorf("%s: at the end the run is still open", walk.name)
		}
	}
	if grouped && last.phase != v1beta1.CoordinationPhaseIdle {
		t.Errorf("%s: at the end the group reads %s, not Idle", walk.name, last.phase)
	}
}

// holdGroupPolicyPacing holds the batch holds and the band between batches
// to what the row says.
func holdGroupPolicyPacing(t *testing.T, walk groupPolicyFaultWalk, holdsInScalingDown int, band gpfBand) {
	t.Helper()
	if walk.batchHold && holdsInScalingDown == 0 {
		t.Errorf("%s: the row expects a batch hold while the group reads ScalingDown and the record shows none", walk.name)
	}
	if !walk.batchHold && holdsInScalingDown > 0 {
		t.Errorf("%s: the record shows %d batch hold(s) while the group reads ScalingDown and the row expects none", walk.name, holdsInScalingDown)
	}
	if len(band.driftTicks) > 0 && walk.shape.knownDrift == "" {
		t.Errorf("%s: between batches version 2 left the tolerance of %d points and the row names no drift:\n  %s", walk.name, walk.shape.tolerance, strings.Join(band.driftTicks, "\n  "))
	}
	if len(band.driftTicks) == 0 && walk.shape.knownDrift != "" {
		t.Errorf("%s: the row names a drift that the record does not show: %s", walk.name, walk.shape.knownDrift)
	}
	t.Logf("%s: batch holds while ScalingDown %d; worst between batches %s; ticks outside the tolerance between batches %d", walk.name, holdsInScalingDown, orNone(band.worstBetween), len(band.driftTicks))
}

// A kubelet reports containers only after the scheduler binds their pod.
func checkGroupPodAssignments(t *testing.T, view replay.TickView, step replay.Tick) {
	t.Helper()
	for _, pods := range view.Pods {
		for _, pod := range pods {
			if pod.Spec.NodeName == "" && (len(pod.Status.ContainerStatuses) != 0 || podreadiness.IsPodReady(pod)) {
				t.Fatalf("tick %d: pod %s reported containers or readiness before it had a node", view.Tick, pod.Name)
			}
		}
	}
	for _, event := range step.Events {
		if event.ID == "member.surgePodCreated" && event.Args.Waiting == corev1.PodReasonUnschedulable {
			checkGroupSchedulingRefusal(t, view, event)
		}
	}
}

func checkGroupSchedulingRefusal(t *testing.T, view replay.TickView, event replay.TimelineEvent) {
	t.Helper()
	side := v1beta1.ComponentType(event.Args.Component)
	ir := view.Replicas[side]
	target := query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision)
	pods := query.BucketPodsByInstanceIdx(view.Pods[side])
	check := func(index int32) {
		if !hasUnassignedReplacement(pods[index], target) {
			t.Fatalf("tick %d: %s instance %d needs a pending pod on revision %s waiting for placement", view.Tick, side, index, target)
		}
	}
	if event.Args.Index != nil {
		check(*event.Args.Index)
		return
	}
	for _, row := range publishedStartRows(t, ir) {
		check(row.Index)
	}
}

func hasUnassignedReplacement(pods []*corev1.Pod, target string) bool {
	for _, pod := range pods {
		_, _, waiting := workloadtypes.PodUnschedulable(pod)
		if waiting && pod.Labels[query.LabelRevisionHash] == target && pod.Status.Phase == corev1.PodPending && pod.Spec.NodeName == "" && len(pod.Status.ContainerStatuses) == 0 {
			return true
		}
	}
	return false
}

// The replica uses the strategy and budget declared on the service.
func requireGroupStrategies(t *testing.T, scenario *replay.Scenario, shape referenceShape) {
	t.Helper()
	for _, side := range shape.order {
		if scenario.Initial.Service.Components[string(side)].UpdateStrategy == nil {
			t.Fatalf("%s needs an update strategy and budget in the service specification", side)
		}
	}
}

type groupReplicaChoice struct {
	running  string
	selected string
}

type groupReplicaChoices map[memberInstance]groupReplicaChoice

// A healthy instance can start an update only on the revision its replica selected on the preceding pass.
func checkGroupReplicaChoices(t *testing.T, view replay.TickView, prior groupReplicaChoices) groupReplicaChoices {
	t.Helper()
	next := groupReplicaChoices{}
	for side, ir := range view.Replicas {
		if _, ok := declaredStrategy(ir); !ok {
			t.Fatalf("tick %d: the %s replica is missing the service's update strategy", view.Tick, side)
		}
		selected := make(map[int32]string)
		for _, row := range view.NextReplicaRows[side] {
			if op := row.Operation; op != nil && op.Type == v1beta1.InstanceOperationUpdate {
				selected[row.Index] = op.TargetRevision
			}
		}
		for _, row := range publishedStartRows(t, ir) {
			member := memberInstance{side, row.Index}
			revision := groupMemberRevision(row)
			if before, ok := prior[member]; ok && revision != "" && revision != before.running && revision != before.selected {
				t.Errorf("tick %d starts %s instance %d on %s before its replica selects it", view.Tick, side, row.Index, revision)
			}
			if row.Phase == v1beta1.OMENativeInstanceReady && row.ServingPodCount > 0 && row.Operation == nil && row.TargetRevision == "" {
				next[member] = groupReplicaChoice{running: row.RunningRevision, selected: selected[row.Index]}
			}
		}
	}
	return next
}

func groupMemberRevision(row v1beta1.OMENativeInstanceStatus) string {
	if op := row.Operation; op != nil && op.Type == v1beta1.InstanceOperationUpdate {
		return op.TargetRevision
	}
	if row.TargetRevision != "" {
		return row.TargetRevision
	}
	return row.RunningRevision
}
