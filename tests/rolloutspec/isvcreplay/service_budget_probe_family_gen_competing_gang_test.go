package isvcreplay_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// One gang can wait for room while the other gangs keep their serving leaders.
var serviceBudgetsGenCompetingGang = []serviceBudget{
	{"gen-competing-gang-three-gangs-four-pods-in-place-first-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 8}}},
	{"gen-competing-gang-three-gangs-four-pods-recreate-first-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 8}}},
	{"gen-competing-gang-three-gangs-two-pods-in-place-first-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}}},
	{"gen-competing-gang-three-gangs-two-pods-recreate-first-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}}},
	{"gen-competing-gang-two-gangs-eight-pods-in-place-first-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 8}}},
	{"gen-competing-gang-two-gangs-eight-pods-in-place-second-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 8}}},
	{"gen-competing-gang-two-gangs-eight-pods-recreate-first-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 8}}},
	{"gen-competing-gang-two-gangs-eight-pods-recreate-second-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 8}}},
	{"gen-competing-gang-two-gangs-four-pods-in-place-first-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-competing-gang-two-gangs-four-pods-in-place-second-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-competing-gang-two-gangs-four-pods-recreate-first-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-competing-gang-two-gangs-four-pods-recreate-second-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-competing-gang-two-gangs-two-pods-in-place-first-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"gen-competing-gang-two-gangs-two-pods-in-place-second-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"gen-competing-gang-two-gangs-two-pods-recreate-first-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"gen-competing-gang-two-gangs-two-pods-recreate-second-held-placed-no-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetsGenCompetingGang...)
	for _, row := range serviceBudgetsGenCompetingGang {
		routedGangBudgetWalks[row.name] = true
	}
}

// A gang occupies one place from its first live pod. Only its routed leader can serve traffic.
func checkRoutedGangBudget(t *testing.T, view replay.TickView, c v1beta1.ComponentType, ceiling, minimum int32) {
	t.Helper()
	live, serving := routedGangCounts(view, c)
	if live > ceiling {
		t.Errorf("tick %d: %d %s Instances have live pods, over the ceiling of %d", view.Tick, live, c, ceiling)
	}
	if serving < minimum {
		t.Errorf("tick %d: %d %s Instances have a serving leader in rotation, need %d", view.Tick, serving, c, minimum)
	}
}

func routedGangCounts(view replay.TickView, c v1beta1.ComponentType) (int32, int32) {
	listed := readyRoutingUIDs(view, view.Services, view.EndpointSlices)
	live, serving := map[int32]bool{}, map[int32]bool{}
	for _, pod := range view.Pods[c] {
		if pod.DeletionTimestamp != nil {
			continue
		}
		index, ok := query.InstanceIdxFromLabels(pod)
		live[index] = true
		if ok && pod.Labels[query.LabelRunner] == types.RunnerLeader &&
			podreadiness.ReadyAndServing(pod) && (listed == nil || listed.Has(pod.UID)) {
			serving[index] = true
		}
	}
	return int32(len(live)), int32(len(serving))
}

func TestGangCeilingCountsIncompleteGangs(t *testing.T) {
	component := v1beta1.EngineComponent
	view := replay.TickView{Pods: map[v1beta1.ComponentType][]*corev1.Pod{}}
	for _, index := range []string{"0", "1", "1", "2"} {
		pod := &corev1.Pod{}
		pod.Labels = map[string]string{query.LabelInstanceIdx: index}
		view.Pods[component] = append(view.Pods[component], pod)
	}
	if live, serving := routedGangCounts(view, component); live != 3 || serving != 0 {
		t.Fatalf("four pending pods occupy %d gangs and %d serve, want three gangs and none serving", live, serving)
	}
	view.Pods[component][3].DeletionTimestamp = &metav1.Time{}
	if live, _ := routedGangCounts(view, component); live != 2 {
		t.Fatalf("after the last pod of gang 2 starts deleting, %d gangs remain, want two", live)
	}
}

func TestGangPodsLeaveAfterReplicaDeletes(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !routedGangBudgetWalks[tc.name] {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			parallelRow(t)
			reports := gangDeleteReports(tc.scenario)
			original := map[k8stypes.UID]int32{}
			removed := 0
			observeWalk(t, tc.name, func(view replay.TickView) {
				removed += countGangRemovals(t, view, original, reports[view.Tick])
			})
			spec := tc.scenario.Initial.Service.Components[string(v1beta1.EngineComponent)]
			if want := int(spec.Replicas * (1 + spec.Workers)); removed != want {
				t.Errorf("observed %d original pods disappear, want %d", removed, want)
			}
		})
	}
}

func countGangRemovals(t *testing.T, view replay.TickView, original map[k8stypes.UID]int32, checked map[int32]bool) int {
	t.Helper()
	present := map[k8stypes.UID]bool{}
	for _, pod := range view.Pods[v1beta1.EngineComponent] {
		present[pod.UID] = true
		if view.Tick == 1 {
			index, ok := query.InstanceIdxFromLabels(pod)
			if !ok {
				t.Fatalf("original pod %s has no Instance index", pod.Name)
			}
			original[pod.UID] = index
		}
	}
	removed := 0
	for uid, index := range original {
		if present[uid] {
			continue
		}
		if !checked[index] {
			t.Errorf("tick %d: original pod %s disappeared from Instance %d without a checked replica deletion", view.Tick, uid, index)
		}
		delete(original, uid)
		removed++
	}
	return removed
}

// The driver checks every selected pod's UID against the real replica's delete requests.
func gangDeleteReports(s *replay.Scenario) map[int]map[int32]bool {
	reports := map[int]map[int32]bool{}
	for _, tick := range s.Timeline {
		reports[tick.Tick] = map[int32]bool{}
		for _, event := range tick.Events {
			args := event.Args
			if event.ID == "member.capacityLost" && event.Variant == "oldRevision" &&
				args.Component == string(v1beta1.EngineComponent) && args.Gone && args.AfterDeleteRequest && args.Index != nil {
				reports[tick.Tick][*args.Index] = true
			}
		}
	}
	return reports
}
