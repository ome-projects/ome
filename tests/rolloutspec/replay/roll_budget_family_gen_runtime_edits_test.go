// The gen-runtime-edits family's rows of the table, written from the walks' facts.

package replay_test

import (
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// The family's walks of four single-pod Instances. The runtime the service
// inherits is edited at rest, at a moment of a push, on an open repair or
// while a scale-up starts. Each row gives the most Instances' worth of live
// pods the golden shows and the fewest Instances serving. A surge peaks at
// five pods and keeps four Instances serving, three when a crash took one. A
// recreate stays at four pods and keeps three serving. The in-place walk
// with a crashed Instance keeps three as well: no second Instance goes down
// beside the broken one. The scale-up walk counts the fifth Instance from
// its first service. The minimum rises from three to four at that point.
var rollBudgetScenariosGenRuntimeEditsSinglePods = []rollBudget{
	{"four-instances-in-place-crash-at-start-then-env-edit-as-the-rebuilt-pod-starts", 4, 3},
	{"four-instances-recreate-push-then-runtime-edit-as-the-first-new-pod-starts", 4, 3},
	{"four-instances-recreate-push-then-runtime-edit-as-the-first-old-pod-goes", 4, 3},
	{"four-instances-recreate-scaled-to-five-then-runtime-edit-as-the-new-pod-starts", 5, 3},
	{"four-instances-surge-crash-at-start-then-runtime-edit-as-the-rebuilt-pod-starts", 5, 3},
	{"four-instances-surge-push-then-runtime-edit-as-the-first-old-pod-goes", 5, 4},
	{"four-instances-surge-push-then-runtime-edit-as-the-last-new-pod-starts", 5, 4},
	{"four-instances-surge-push-then-runtime-edit-as-the-second-new-pod-starts", 5, 4},
	{"four-instances-surge-push-then-runtime-edit-as-the-third-old-pod-goes", 5, 4},
	{"four-instances-surge-runtime-edit-five-seconds-after-ready", 5, 4},
}

func TestRuntimeEditKeepsFourServingAfterTheFifthFirstServes(t *testing.T) {
	const walk = "four-instances-recreate-scaled-to-five-then-runtime-edit-as-the-new-pod-starts"
	starting := rollBudgetReader{want: rollBudget{walk, 5, 3}, stood: true, fewest: -1}
	joined := rollBudgetReader{want: rollBudget{walk, 5, 4}, stood: true, fewest: -1}
	active := &starting
	observeWalk(t, walk, func(view replay.TickView) {
		if view.Spec.Replicas != 5 {
			return
		}
		for _, pod := range view.Pods[4] {
			if podreadiness.ReadyAndServing(pod) && view.Routed[pod.Name] != "" {
				active = &joined
			}
		}
		for _, problem := range active.read(view) {
			t.Error(problem)
		}
	})
	if starting.fewest != 3 || joined.fewest != 4 {
		t.Fatalf("fewest serving before and after the fifth joined: got %d and %d, want 3 and 4", starting.fewest, joined.fewest)
	}
}

// The family's walks of two gangs of a leader and one worker, with the same
// edits at rest, at a moment of a push or on an open repair. A surge peaks
// at three gangs' worth of pods and keeps both gangs serving, one when a
// crash took the other. A recreate or an in-place roll stays at two gangs'
// worth and keeps one serving.
var rollBudgetScenariosGenRuntimeEditsGangs = []rollBudget{
	{"two-gangs-in-place-push-then-env-edit-as-the-first-new-gang-starts", 2, 1},
	{"two-gangs-in-place-push-then-env-edit-as-the-first-old-gang-goes", 2, 1},
	{"two-gangs-in-place-push-then-env-edit-as-the-last-new-gang-starts", 2, 1},
	{"two-gangs-in-place-push-then-env-edit-as-the-last-old-gang-goes", 2, 1},
	{"two-gangs-in-place-push-then-image-edit-as-the-first-new-gang-starts", 2, 1},
	{"two-gangs-in-place-push-then-image-edit-as-the-first-old-gang-goes", 2, 1},
	{"two-gangs-recreate-push-then-runtime-edit-as-the-last-new-gang-starts", 2, 1},
	{"two-gangs-recreate-push-then-runtime-edit-as-the-last-old-gang-goes", 2, 1},
	{"two-gangs-recreate-runtime-edit-five-seconds-after-ready", 2, 1},
	{"two-gangs-surge-crash-at-start-then-runtime-edit-as-the-rebuilt-gang-starts", 3, 1},
	{"two-gangs-surge-push-then-runtime-edit-as-the-first-new-gang-starts", 3, 2},
	{"two-gangs-surge-runtime-edit-five-seconds-after-ready", 3, 2},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenRuntimeEditsSinglePods...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenRuntimeEditsGangs...)
}
