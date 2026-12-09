package isvcreplay_test

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
)

// Instance 0 returns to version 1 before the second traffic split.
// It keeps serving there until the canary sends all traffic to version 2.
func TestCanaryRestoresTheStablePodBeforeTakingMoreTraffic(t *testing.T) {
	checkCanaryStablePodReturn(t, settledEndScenariosGenCanaryCrash, false)
}

// The second step can send traffic to three ready engines while the original engine recovers.
func TestCanaryTakesMoreTrafficWhileTheStablePodRecovers(t *testing.T) {
	checkCanaryStablePodReturn(t, stableReturnsDuringSecondSplit, true)
}

func TestDecoderResumeWaitsForItsReplicaToReleaseHeldInstances(t *testing.T) {
	const walk = "eight-prefill-eight-decode-and-two-routers-canary-decoder-push-rolled-back-then-resumed"
	var previous *v1beta1.InferenceReplica
	observeWalk(t, walk, func(view replay.TickView) {
		current := view.Replicas[v1beta1.DecoderComponent]
		if current == nil {
			t.Fatalf("tick %d has no decoder replica", view.Tick)
		}
		if previous != nil {
			checkDecoderPartition(t, view.Tick, previous, current)
		}
		previous = current
	})
}

// A pod that changes version between service passes follows the last partition its replica received.
func checkDecoderPartition(t *testing.T, tick int, previous, current *v1beta1.InferenceReplica) {
	t.Helper()
	target := previous.Status.UpdateRevision
	if pacing := previous.Spec.Pacing; pacing != nil && pacing.RollbackToRevision != nil {
		target = *pacing.RollbackToRevision
	}
	statuses := v1beta1convert.InstanceStatusSliceToWorkload(publishedStartRows(t, previous))
	held := heldCanaryInstances(previous, statuses, target)
	for _, row := range publishedStartRows(t, current) {
		if held[row.Index] && row.RunningRevision == target {
			t.Errorf("tick %d moves decoder %d to %s while its replica still holds it", tick, row.Index, target)
		}
	}
}

func checkCanaryStablePodReturn(t *testing.T, scenarios []string, secondSplitFirst bool) {
	t.Helper()
	for _, name := range scenarios {
		t.Run(name, func(t *testing.T) {
			parallelRow(t)
			repair := stablePodReturn{faultTick: stableLossTick(t, name), secondSplitFirst: secondSplitFirst}
			var previous replay.TickView
			observeWalk(t, name, func(view replay.TickView) {
				if view.Tick == repair.faultTick {
					checkFirstSplitAtFault(t, previous)
				}
				repair.observe(t, view)
				checkStableCanaryStarts(t, previous, view)
				previous = view
			})
			if !repair.returned || !slices.Equal(repair.weights, []int32{10, 30, 60, 100}) {
				t.Errorf("stable pod returned=%t, version 2 traffic shares=%v", repair.returned, repair.weights)
			}
		})
	}
}

func checkFirstSplitAtFault(t *testing.T, previous replay.TickView) {
	t.Helper()
	const engine = v1beta1.EngineComponent
	if previous.Service == nil {
		t.Fatal("engine 0 lost its pod before the service published the first split")
	}
	step := rollout.CanaryStatusFor(&previous.Service.Status, engine)
	phase := previous.Service.Status.Components[engine].RolloutPhase
	if step == nil || step.CurrentStep != 0 || step.ObservedTrafficWeight != 10 || phase != v1beta1.RolloutPhasePaused {
		t.Fatalf("tick %d did not serve the first timed split before engine 0 lost its pod", previous.Tick)
	}
}

type stablePodReturn struct {
	faultTick        int
	original         types.UID
	stable           string
	lost             bool
	returned         bool
	weights          []int32
	secondSplitFirst bool
}

func (r *stablePodReturn) observe(t *testing.T, view replay.TickView) {
	t.Helper()
	status := view.Service.Status.Components[v1beta1.EngineComponent]
	if status.RolloutPhase == v1beta1.RolloutPhaseFailed {
		t.Fatalf("tick %d marked the canary Failed", view.Tick)
	}
	count, onStable := r.servingEngines(t, view)
	minimum := int(*view.Replicas[v1beta1.EngineComponent].Spec.Replicas)
	if view.Tick >= r.faultTick {
		minimum--
	}
	if count < minimum {
		t.Fatalf("tick %d has %d distinct engines serving, want at least %d", view.Tick, count, minimum)
	}
	for _, target := range status.Traffic {
		if target.Percent <= 0 || revisionHash(target.RevisionName) == r.stable {
			continue
		}
		if target.Percent == 10 && onStable == "" {
			r.lost = true
		}
		if r.lost && onStable != "" && onStable != r.original {
			r.returned = true
		}
		if len(r.weights) > 0 && r.weights[len(r.weights)-1] == target.Percent {
			continue
		}
		r.checkSplit(t, view, target.Percent, count, onStable)
		r.weights = append(r.weights, target.Percent)
	}
}

func (r *stablePodReturn) checkSplit(t *testing.T, view replay.TickView, percent int32, count int, onStable types.UID) {
	t.Helper()
	if percent <= 10 {
		return
	}
	desired := int(*view.Replicas[v1beta1.EngineComponent].Spec.Replicas)
	if r.secondSplitFirst && percent == 30 {
		if !r.lost || r.returned || onStable != "" || count != desired-1 {
			t.Fatalf("tick %d sent 30%% to version 2 with %d engines serving and stable pod %q", view.Tick, count, onStable)
		}
		return
	}
	if !r.returned || onStable == "" || count != desired {
		t.Fatalf("tick %d sent %d%% to version 2 with %d engines serving and Instance 0 on stable pod %q", view.Tick, percent, count, onStable)
	}
}

func stableLossTick(t *testing.T, name string) int {
	t.Helper()
	for _, tick := range scenarioNamed(t, name).scenario.Timeline {
		for _, event := range tick.Events {
			if event.ID == "pod.stableGone" && event.Args.Index != nil && *event.Args.Index == 0 {
				return tick.Tick
			}
		}
	}
	t.Fatalf("%s never takes the stable pod out of service", name)
	return 0
}

// A pod staged before a pass can only use permission the replica received on an earlier pass.
func checkStableCanaryStarts(t *testing.T, previous, current replay.TickView) {
	t.Helper()
	const engine = v1beta1.EngineComponent
	ir := previous.Replicas[engine]
	if ir == nil {
		return
	}
	target := current.Replicas[engine].Status.UpdateRevision
	before := enginesOnRevision(previous, target)
	starts := enginesOnRevision(current, target)
	for index := range before {
		delete(starts, index)
	}
	if len(starts) == 0 {
		return
	}
	if ir.Status.UpdateRevision != target {
		t.Fatalf("tick %d starts engines before the replica observes their target", current.Tick)
	}
	statuses := v1beta1convert.InstanceStatusSliceToWorkload(publishedStartRows(t, ir))
	held := heldCanaryInstances(ir, statuses, target)
	for index := range starts {
		if held[index] {
			t.Errorf("tick %d starts engine %d while tick %d still holds it on version 1", current.Tick, index, previous.Tick)
		}
	}
	checkCanarySurgeAdmission(t, previous, current.Tick, statuses, int32(len(starts)))
}

func heldCanaryInstances(ir *v1beta1.InferenceReplica, statuses []workloadtypes.InstanceStatus, target string) map[int32]bool {
	rows := make([]*workloadtypes.InstanceStatus, len(statuses))
	for i := range statuses {
		rows[i] = &statuses[i]
	}
	partition := irprojector.IRPartition(ir)
	return query.PartitionHeldIndices(&partition, rows, target)
}

func enginesOnRevision(view replay.TickView, revision string) map[int32]bool {
	engines := map[int32]bool{}
	for _, pod := range view.Pods[v1beta1.EngineComponent] {
		index, ok := query.InstanceIdxFromLabels(pod)
		if ok && pod.Labels[query.LabelRevisionHash] == revisionHash(revision) {
			engines[index] = true
		}
	}
	return engines
}

func checkCanarySurgeAdmission(t *testing.T, previous replay.TickView, tick int, rows []workloadtypes.InstanceStatus, starts int32) {
	t.Helper()
	const engine = v1beta1.EngineComponent
	ir := previous.Replicas[engine]
	declared, ok := declaredStrategy(ir)
	if !ok || declared.RollingUpdate == nil || declared.RollingUpdate.MaxSurge == nil {
		t.Fatalf("tick %d has no declared surge budget", previous.Tick)
	}
	strategy := v1beta1convert.UpdateStrategyToWorkload(*declared)
	budget := escalation.PerComponentMaxSurgeBudget(strategy.RollingUpdate, *ir.Spec.Replicas)
	open := escalation.CurrentSurgeInFlight(rows)
	if open+starts > budget {
		t.Errorf("tick %d starts %d engines with %d surges open and room for %d", tick, starts, open, budget)
	}
	shape := referenceShape{
		order: []v1beta1.ComponentType{engine},
		sides: map[v1beta1.ComponentType]referenceShapeSide{engine: {strategy: strategy.Type, budget: *declared.RollingUpdate.MaxSurge}},
	}
	_, decision := describeReferenceShapeTick(t, previous, shape)
	assertStartsAnswered(t, decision, referenceShapeTick{tick: tick}, engine, starts)
}

func (r *stablePodReturn) servingEngines(t *testing.T, view replay.TickView) (int, types.UID) {
	t.Helper()
	serving := map[int32]bool{}
	var onStable types.UID
	for _, pod := range view.Pods[v1beta1.EngineComponent] {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok {
			t.Fatalf("tick %d pod %s has no Instance index", view.Tick, pod.Name)
		}
		hash := pod.Labels[query.LabelRevisionHash]
		if index == 0 && r.original == "" {
			r.original, r.stable = pod.UID, hash
		}
		if index == 0 && hash != r.stable && (len(r.weights) == 0 || r.weights[len(r.weights)-1] != 100) {
			t.Fatalf("tick %d started Instance 0 on version 2 before all traffic moved", view.Tick)
		}
		if pod.DeletionTimestamp == nil && podreadiness.ReadyAndServing(pod) {
			serving[index] = true
			if index == 0 && hash == r.stable {
				onStable = pod.UID
			}
		}
	}
	return len(serving), onStable
}
