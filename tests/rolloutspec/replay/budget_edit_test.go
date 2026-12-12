package replay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// budgetEdit is what one scenario's golden shows of a rolling-update
// budget moved while the roll is in flight: the budget that paces the
// roll (maxSurge under SurgeThenDrain, maxUnavailable under a drain-first
// strategy), the tick the edit lands on, that budget in Instances before
// and after the edit as the gates read it (a grouped roll's drain budget
// capped by the group's fill), the Instances in flight when the edit
// lands, and the Instances in flight once the edit's own pass has run.
//
// In flight is read as an operator reads it: under maxSurge, the pods
// standing beyond one per Instance, a pod on its way out included; under
// maxUnavailable, the Instances none of whose pods is Ready and serving
// by the pod's own conditions. The routed rotation follows the serving
// gate a tick later and is read by the capacity invariant, not here.
type budgetEdit struct {
	name       string
	field      string
	editTick   int
	before     int32
	after      int32
	openAtEdit int32
	afterEdit  int32
}

// budgetEditScenarios are the budget-edit walks: sixteen and twenty-four
// single-pod Instances under each strategy, the Component's own budget
// raised or lowered between a count and a percent right after the push,
// at the first new pod, at the first drain, at the last batch, under a
// canary partition while the first step comes up and while the second
// step serves, alone and under a group whose fill caps the drain budget.
// The numbers are the goldens' own.
var budgetEditScenarios = []budgetEdit{
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-as-the-push-lands", "maxSurge", 3, 1, 4, 1, 4},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-as-the-push-lands", "maxUnavailable", 3, 1, 4, 1, 4},
	{"sixteen-in-place-max-unavailable-one-to-twenty-five-percent-as-the-push-lands", "maxUnavailable", 3, 1, 4, 1, 4},
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-at-the-first-new-pod", "maxSurge", 5, 1, 4, 1, 4},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-first-new-pod", "maxUnavailable", 6, 1, 4, 0, 4},
	{"sixteen-in-place-max-unavailable-one-to-twenty-five-percent-at-the-first-new-pod", "maxUnavailable", 6, 1, 4, 0, 4},
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-at-the-first-drain", "maxSurge", 6, 1, 4, 1, 4},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-first-drain", "maxUnavailable", 4, 1, 4, 1, 4},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-as-the-push-lands", "maxSurge", 3, 4, 1, 4, 4},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-as-the-push-lands", "maxUnavailable", 3, 4, 1, 4, 4},
	{"sixteen-in-place-max-unavailable-twenty-five-percent-to-one-as-the-push-lands", "maxUnavailable", 3, 4, 1, 4, 4},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-at-the-first-new-pod", "maxSurge", 5, 4, 1, 4, 4},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", "maxUnavailable", 6, 4, 1, 0, 1},
	{"sixteen-in-place-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", "maxUnavailable", 6, 4, 1, 0, 1},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-at-the-first-drain", "maxSurge", 6, 4, 1, 4, 4},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-at-the-first-drain", "maxUnavailable", 4, 4, 1, 4, 4},
	{"sixteen-surge-max-surge-two-to-one-as-the-push-lands", "maxSurge", 3, 2, 1, 2, 2},
	{"sixteen-recreate-max-unavailable-two-to-one-as-the-push-lands", "maxUnavailable", 3, 2, 1, 2, 2},
	{"sixteen-in-place-max-unavailable-two-to-one-as-the-push-lands", "maxUnavailable", 3, 2, 1, 2, 2},
	{"sixteen-surge-max-surge-two-to-one-at-the-first-new-pod", "maxSurge", 5, 2, 1, 2, 2},
	{"sixteen-recreate-max-unavailable-two-to-one-at-the-first-new-pod", "maxUnavailable", 6, 2, 1, 0, 1},
	{"sixteen-in-place-max-unavailable-two-to-one-at-the-first-new-pod", "maxUnavailable", 6, 2, 1, 0, 1},
	{"sixteen-surge-max-surge-two-to-one-at-the-first-drain", "maxSurge", 6, 2, 1, 2, 2},
	{"sixteen-recreate-max-unavailable-two-to-one-at-the-first-drain", "maxUnavailable", 4, 2, 1, 2, 2},
	{"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-as-the-push-lands", "maxSurge", 3, 2, 6, 2, 6},
	{"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", "maxUnavailable", 3, 2, 6, 2, 6},
	{"sixteen-in-place-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", "maxUnavailable", 3, 2, 6, 2, 6},
	{"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-at-the-first-new-pod", "maxSurge", 5, 2, 6, 2, 6},
	{"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-at-the-first-new-pod", "maxUnavailable", 6, 2, 6, 0, 6},
	{"sixteen-in-place-max-unavailable-ten-percent-to-thirty-four-percent-at-the-first-new-pod", "maxUnavailable", 6, 2, 6, 0, 6},
	{"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-at-the-first-drain", "maxSurge", 6, 2, 6, 2, 6},
	{"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-at-the-first-drain", "maxUnavailable", 4, 2, 6, 2, 6},
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-at-the-last-batch", "maxSurge", 78, 1, 4, 1, 1},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-last-batch", "maxUnavailable", 63, 1, 4, 1, 1},
	{"sixteen-in-place-max-unavailable-one-to-twenty-five-percent-at-the-last-batch", "maxUnavailable", 63, 1, 4, 1, 1},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-at-the-last-batch", "maxSurge", 18, 4, 1, 4, 4},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-at-the-last-batch", "maxUnavailable", 15, 4, 1, 4, 4},
	{"sixteen-in-place-max-unavailable-twenty-five-percent-to-one-at-the-last-batch", "maxUnavailable", 15, 4, 1, 4, 4},
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-while-the-first-canary-step-comes-up", "maxSurge", 3, 1, 4, 1, 4},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 1, 4, 1, 4},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-while-the-first-canary-step-comes-up", "maxSurge", 3, 4, 1, 4, 4},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 4, 1, 4, 4},
	{"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up", "maxSurge", 3, 2, 6, 2, 4},
	{"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up", "maxUnavailable", 3, 2, 6, 2, 4},
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-while-the-second-canary-step-serves", "maxSurge", 42, 1, 4, 0, 0},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-while-the-second-canary-step-serves", "maxUnavailable", 34, 1, 4, 0, 0},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-while-the-second-canary-step-serves", "maxSurge", 12, 4, 1, 0, 0},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-while-the-second-canary-step-serves", "maxUnavailable", 10, 4, 1, 0, 0},
	{"sixteen-surge-max-surge-two-to-one-while-the-second-canary-step-serves", "maxSurge", 22, 2, 1, 0, 0},
	{"sixteen-recreate-max-unavailable-two-to-one-while-the-second-canary-step-serves", "maxUnavailable", 18, 2, 1, 0, 0},
	{"sixteen-surge-max-unavailable-one-to-twenty-five-percent-as-the-push-lands", "maxSurge", 3, 1, 1, 1, 1},
	{"sixteen-surge-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", "maxSurge", 5, 1, 1, 1, 1},
	{"twenty-four-surge-max-surge-ten-percent-to-thirty-four-percent-as-the-push-lands", "maxSurge", 3, 3, 9, 3, 9},
	{"twenty-four-surge-max-surge-twenty-five-percent-to-one-at-the-first-new-pod", "maxSurge", 5, 6, 1, 6, 6},
	{"twenty-four-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", "maxUnavailable", 3, 3, 9, 3, 9},
	{"twenty-four-recreate-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", "maxUnavailable", 6, 6, 1, 0, 1},
	{"twenty-four-in-place-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", "maxUnavailable", 3, 3, 9, 3, 9},
	{"twenty-four-in-place-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", "maxUnavailable", 6, 6, 1, 0, 1},
	{"twenty-four-recreate-max-unavailable-one-to-twenty-five-percent-as-the-push-lands", "maxUnavailable", 3, 1, 6, 1, 6},
	{"grouped-sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", "maxUnavailable", 3, 2, 4, 2, 4},
	{"grouped-sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-first-new-pod", "maxUnavailable", 6, 1, 4, 0, 3},
	{"grouped-sixteen-in-place-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", "maxUnavailable", 3, 2, 4, 2, 4},
	{"grouped-sixteen-in-place-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", "maxUnavailable", 8, 4, 1, 0, 0},
	// The edit lands while the pushed revision is held: the first batch's image
	// cannot be pulled, so the failed rows stand as the attempts open at the edit
	// and the corrected push resumes under the new budget.
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-while-the-revision-is-held", "maxSurge", 5, 1, 4, 1, 1},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-while-the-revision-is-held", "maxSurge", 5, 4, 1, 4, 4},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-while-the-revision-is-held", "maxUnavailable", 7, 1, 4, 1, 1},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-while-the-revision-is-held", "maxUnavailable", 7, 4, 1, 4, 4},
	{"grouped-twenty-four-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", "maxUnavailable", 3, 3, 6, 3, 6},
}

// Each walk checks the exact counts before and after the pass that applies the
// budget edit. A group can make another start wait. Once open work fits the new
// budget, every remaining pass must stay within it.
func TestBudgetEditBindsTheNextStart(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range budgetEditScenarios {
		scenario, ok := byName[tc.name]
		if !ok {
			t.Fatalf("scenario %s not found", tc.name)
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkBudgetEdit(t, scenario, tc)
		})
	}
}

// checkBudgetEdit runs one scenario and reads the Instances in flight on
// every tick against the table's numbers.
func checkBudgetEdit(t *testing.T, scenario *replay.Scenario, want budgetEdit) {
	t.Helper()
	fitted := false
	var peakBefore, peakAfter int32
	observe := func(view replay.TickView) {
		flight := instancesInFlight(view, want.field)
		switch {
		case view.Tick < want.editTick:
			peakBefore = max(peakBefore, flight)
			if flight > want.before {
				t.Errorf("tick %d: %d Instance(s) in flight before the edit, over the budget of %d", view.Tick, flight, want.before)
			}
			if view.Tick == want.editTick-1 && flight != want.openAtEdit {
				t.Errorf("tick %d: %d Instance(s) open as the edit lands, the table says %d", view.Tick, flight, want.openAtEdit)
			}
		case view.Tick == want.editTick:
			if flight != want.afterEdit {
				t.Errorf("tick %d: the edit's own pass leaves %d Instance(s) in flight, the table says %d", view.Tick, flight, want.afterEdit)
			}
		}
		if view.Tick < want.editTick {
			return
		}
		peakAfter = max(peakAfter, flight)
		if flight > want.after+want.openAtEdit {
			t.Errorf("tick %d: %d Instance(s) in flight after the edit, over the new budget of %d plus the %d open at the edit", view.Tick, flight, want.after, want.openAtEdit)
		}
		if fitted && flight > want.after {
			t.Errorf("tick %d: %d Instance(s) in flight after the attempts open at the edit had landed, over the new budget of %d", view.Tick, flight, want.after)
		}
		if flight <= want.after {
			fitted = true
		}
	}
	if trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	if !fitted {
		t.Errorf("no tick after the edit shows the roll within the new budget of %d", want.after)
	}
	t.Logf("%s %d -> %d at tick %d: peak %d before the edit, %d from it on", want.field, want.before, want.after, want.editTick, peakBefore, peakAfter)
}

// instancesInFlight reads one tick's picture under the pacing budget: the
// Instances' worth of pods beyond the count (a pod on its way out
// included, as the engine's surge slots count it) under maxSurge, the
// Instances with no pod Ready and serving under maxUnavailable.
func instancesInFlight(view replay.TickView, field string) int32 {
	per := max(view.Spec.PodsPerInstance, 1)
	if field == "maxSurge" {
		var present int32
		for _, pods := range view.Pods {
			for _, pod := range pods {
				if !query.IsTerminalPod(pod) {
					present++
				}
			}
		}
		return max((present+per-1)/per-view.Spec.Replicas, 0)
	}
	serving := map[int32]bool{}
	for index, pods := range view.Pods {
		for _, pod := range pods {
			if podreadiness.ReadyAndServing(pod) {
				serving[index] = true
			}
		}
	}
	return max(view.Spec.Replicas-int32(len(serving)), 0)
}
