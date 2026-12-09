package isvcreplay_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/utils"
)

// The walk supplies pod starts. They must fit the engine's remaining budget
// and the service must allow them before the pods appear.
func TestGenScaleMomentsStarts(t *testing.T) {
	for _, row := range serviceBudgetGenScaleMoments {
		t.Run(row.name, func(t *testing.T) {
			parallelRow(t)
			checkGenScaleMomentsWalk(t, scenarioNamed(t, row.name))
		})
	}
}

func checkGenScaleMomentsWalk(t *testing.T, tc loaded) {
	t.Helper()
	c := v1beta1.EngineComponent
	component := tc.scenario.Initial.Service.Components[string(c)]
	spec := component.UpdateStrategy
	budget := spec.RollingUpdate.MaxUnavailable
	if spec.Type == v1beta1.UpdateStrategySurgeThenDrain {
		budget = spec.RollingUpdate.MaxSurge
	}
	shape := referenceShape{
		order: []v1beta1.ComponentType{c},
		sides: map[v1beta1.ComponentType]referenceShapeSide{c: {strategy: workloadtypes.UpdateStrategyType(spec.Type), budget: *budget}},
	}
	var previous replay.TickView
	var firstRevision string
	var settledSince time.Time
	started := map[int32]bool{}
	original := component.Replicas
	observe := func(view replay.TickView) {
		if previous.Service != nil {
			events := tc.scenario.Timeline[view.Tick-1].Events
			checkGenScaleMomentsStarts(t, previous, view, events, shape, spec.Type, original, started)
			if canary := tc.scenario.Initial.Service.Groups[0].Canary; canary != nil {
				checkGenScaleMomentsCanary(t, previous, view, canary.Steps, original)
			}
		}
		target := view.Replicas[c].Status.UpdateRevision
		if previous.Service == nil {
			firstRevision = target
		}
		if target != firstRevision {
			settled := checkGenScaleMomentsPods(t, view, original, started)
			if !settled {
				settledSince = time.Time{}
			} else if settledSince.IsZero() {
				settledSince = view.Now
			}
		}
		previous = view
	}
	if _, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatal(err)
	}
	if len(started) == 0 {
		t.Error("the push started no replacement")
	}
	// The final engines must serve the new version for five seconds after the run closes.
	if settledSince.IsZero() || previous.Now.Sub(settledSince) < 5*time.Second {
		t.Error("the final engines did not serve the new version for five seconds after the run closed")
	}
	t.Logf("%d replacement starts, %d engines serving the target at completion", len(started), *previous.Replicas[c].Spec.Replicas)
}

func checkGenScaleMomentsCanary(t *testing.T, previous, view replay.TickView, steps []v1beta1.RolloutGroupStep, original int32) {
	t.Helper()
	c := v1beta1.EngineComponent
	before := rollout.CanaryStatusFor(&previous.Service.Status, c)
	if before == nil {
		return
	}
	after := rollout.CanaryStatusFor(&view.Service.Status, c)
	if after == nil || after.TargetID != before.TargetID {
		t.Fatalf("tick %d lost the canary for target %s", view.Tick, before.TargetID)
	}
	desired := *view.Replicas[c].Spec.Replicas
	if int(before.CurrentStep) == len(steps) {
		checkGenScaleMomentsCompletedCanary(t, previous, view, before, after, desired < original)
		return
	}
	if before.CurrentStep < 0 || int(before.CurrentStep) > len(steps) {
		t.Fatalf("tick %d reported step %d in a canary with %d steps", previous.Tick, before.CurrentStep, len(steps))
	}
	step := steps[before.CurrentStep]
	if after.CurrentStep > before.CurrentStep && step.Pause != nil && step.Pause.Duration != nil {
		if before.ObservedTrafficWeight != step.Traffic || before.StepEnteredTime == nil {
			t.Fatalf("tick %d advanced step %d without a start time at %d percent traffic", view.Tick, before.CurrentStep, step.Traffic)
		}
		elapsed := view.Now.Sub(before.StepEnteredTime.Time)
		if elapsed < step.Pause.Duration.Duration {
			t.Errorf("tick %d left step %d after %s, before its %s pause ended", view.Tick, before.CurrentStep, elapsed, step.Pause.Duration.Duration)
		}
		t.Logf("tick %d advanced step %d after %s at %d percent traffic", view.Tick, before.CurrentStep, elapsed, step.Traffic)
	}
	if desired != *previous.Replicas[c].Spec.Replicas {
		want := desired - utils.ScaledCountFromIntOrString(&step.Capacity, desired, true)
		if got := irprojector.IRPartition(view.Replicas[c]); got != want {
			t.Errorf("tick %d held %d engines on the old version after scaling to %d, want %d", view.Tick, got, desired, want)
		}
	}
}

func checkGenScaleMomentsCompletedCanary(t *testing.T, previous, view replay.TickView, before, after *v1beta1.CanaryStatus, scaledDown bool) {
	t.Helper()
	c := v1beta1.EngineComponent
	if previous.Service.Status.Components[c].RolloutPhase != v1beta1.RolloutPhaseStable {
		return
	}
	if after.CurrentStep != before.CurrentStep || view.Service.Status.Components[c].RolloutPhase != v1beta1.RolloutPhaseStable {
		t.Errorf("tick %d restarted the completed canary", view.Tick)
	}
	if scaledDown && view.Run.Opened {
		t.Errorf("tick %d opened a new run after the scale-down", view.Tick)
	}
}

func checkGenScaleMomentsStarts(t *testing.T, previous, view replay.TickView, events []replay.TimelineEvent,
	shape referenceShape, strategy v1beta1.UpdateStrategyType, original int32, started map[int32]bool) {
	t.Helper()
	c := v1beta1.EngineComponent
	ir := previous.Replicas[c]
	var starts []int32
	for _, e := range events {
		// A surge starts with the new pod. A rebuild or in-place update
		// starts when the old pod leaves rotation. Creates use empty rows.
		start := e.ID == "member.surgePodCreated" && strategy == v1beta1.UpdateStrategySurgeThenDrain
		start = start || e.ID == "member.capacityLost" && !e.Args.Gone && strategy != v1beta1.UpdateStrategySurgeThenDrain
		if start && e.Args.Index != nil && *e.Args.Index < original {
			index := *e.Args.Index
			if started[index] {
				t.Errorf("tick %d starts a second replacement for engine %d", view.Tick, index)
			}
			started[index] = true
			starts = append(starts, index)
		}
	}
	if len(starts) == 0 {
		return
	}
	checkGenScaleMomentsBudget(t, previous, view.Tick, int32(len(starts)), shape.sides[c])
	_, answers, _ := describeTickUnderRules(t, previous, shape, coordination.GroupDefaults{ProvingGrace: time.Minute}, nil)
	assertStartsAnswered(t, answers, referenceShapeTick{tick: view.Tick}, c, int32(len(starts)))
	for _, index := range starts {
		if p := ir.Spec.Pacing; p != nil && p.Partition != nil && index < *p.Partition {
			t.Errorf("tick %d starts engine %d while the canary holds the first %d", view.Tick, index, *p.Partition)
		}
	}
}

// An engine uses a surge slot while its two pods overlap. With a drain-first
// update it uses an unavailable slot until a pod serves again.
func checkGenScaleMomentsBudget(t *testing.T, previous replay.TickView, tick int, starts int32, side referenceShapeSide) {
	t.Helper()
	c := v1beta1.EngineComponent
	desired := *previous.Replicas[c].Spec.Replicas
	var serving, extra int32
	for _, pods := range query.BucketPodsByInstanceIdx(previous.Pods[c]) {
		extra += max(0, int32(query.LivePodCount(pods))-1)
		if status.CountServingPods(pods) > 0 {
			serving++
		}
	}
	used := max(0, desired-serving)
	if side.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		used = extra
	}
	limit := utils.ScaledCountFromIntOrString(&side.budget, desired, true)
	if used+starts > limit {
		t.Errorf("tick %d starts %d engines with %d slots already used, exceeding the budget of %d for %d engines", tick, starts, used, limit, desired)
	}
}

// A Ready pod on the new revision proves that its original engine started an
// update. Engines created by a scale-up have no old pod to replace.
func checkGenScaleMomentsPods(t *testing.T, view replay.TickView, original int32, started map[int32]bool) bool {
	t.Helper()
	c := v1beta1.EngineComponent
	ir := view.Replicas[c]
	target := query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision)
	pods := view.Pods[c]
	settled := !v1beta1.RolloutRunActive(view.Service) && len(pods) == int(*ir.Spec.Replicas)
	for _, p := range pods {
		if p.Labels[query.LabelRevisionHash] != target || !podreadiness.ReadyAndServing(p) {
			settled = false
			continue
		}
		index, err := strconv.ParseInt(p.Labels[query.LabelInstanceIdx], 10, 32)
		if err != nil {
			t.Fatal(err)
		}
		if int32(index) < original && !started[int32(index)] {
			t.Errorf("tick %d shows engine %d serving the new version before an admitted start", view.Tick, index)
		}
	}
	return settled
}
