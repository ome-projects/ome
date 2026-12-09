package rolloutspec

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// CheckWholeGangs counts each live index once. A gang can serve when its routed
// leader and every required worker are Ready on the same revision.
func CheckWholeGangs(tick int, pods []*corev1.Pod, width, ceiling, minimum int32, requireMinimum bool, routed func(*corev1.Pod) bool) []string {
	if !requireMinimum {
		routed = nil
	}
	live, serving := CountGangInstances(pods, width, routed)
	var problems []string
	if live > int(ceiling) {
		problems = append(problems, fmt.Sprintf("tick %d: %d live gang indexes exceed the maximum of %d", tick, live, ceiling))
	}
	if requireMinimum && serving < int(minimum) {
		problems = append(problems, fmt.Sprintf("tick %d: %d complete gangs serve, below the minimum of %d", tick, serving, minimum))
	}
	return problems
}

// CountGangInstances counts occupied indexes and those with a whole serving revision.
// Pass a route check to count serving leaders and their required worker ordinals.
func CountGangInstances(pods []*corev1.Pod, width int32, routed func(*corev1.Pod) bool) (int, int) {
	live := sets.New[string]()
	whole := sets.New[string]()
	members := servingGangMembers{}
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) {
			continue
		}
		index := pod.Labels[query.LabelInstanceIdx]
		live.Insert(index)
		revision := pod.Labels[query.LabelRevisionHash]
		if routed == nil || index == "" || revision == "" || !podreadiness.ReadyAndServing(pod) {
			continue
		}
		ordinal, ok := query.PodOrdinalFromLabels(pod)
		leader := query.RoutedRunner(pod)
		if !ok || leader && (ordinal != 0 || !routed(pod)) {
			continue
		}
		if members.complete(index, revision, ordinal, width, leader) {
			whole.Insert(index)
		}
	}
	return live.Len(), whole.Len()
}

type gangRevision struct{ index, revision string }
type servingGangMembers map[gangRevision]sets.Set[int32]

// A routed leader fills position zero. Each worker fills its own position on the same revision.
func (members servingGangMembers) complete(index, revision string, ordinal, width int32, leader bool) bool {
	if ordinal < 0 || leader && ordinal != 0 || !leader && ordinal >= width-1 {
		return false
	}
	position := ordinal + 1
	if leader {
		position = 0
	}
	gang := gangRevision{index, revision}
	if members[gang] == nil {
		members[gang] = sets.New[int32]()
	}
	return members[gang].Insert(position).Len() == int(width)
}
