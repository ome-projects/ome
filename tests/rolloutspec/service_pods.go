package rolloutspec

import (
	"context"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

type servicePodChange struct {
	row              startedInstance
	samePod          bool
	revision, target string
}

type podChanges map[int]map[ComponentName][]servicePodChange

func changesPodTemplate(event string, replacesAnnotations bool) bool {
	return event == replay.TemplateAnnotations || event == replay.RevisionWithAnnotations || (event == "spec.revision" && replacesAnnotations)
}

// A pod can keep its name through a rebuild. The API gives each new pod a different UID.
func readPodChanges(s *replay.Scenario) (podChanges, error) {
	if !slices.ContainsFunc(s.Timeline, func(t replay.Tick) bool {
		return slices.ContainsFunc(t.Events, func(e replay.TimelineEvent) bool {
			return changesPodTemplate(e.ID, e.Args.TemplateAnnotations != nil)
		})
	}) {
		return nil, nil
	}
	changes := podChanges{}
	var previous replay.TickView
	_, err := replay.Run(context.Background(), s, replay.Options{Observer: func(v replay.TickView) {
		changes[v.Tick] = changesSince(previous, v)
		previous = v
	}})
	return changes, err
}

func changesSince(previous, current replay.TickView) map[ComponentName][]servicePodChange {
	changes := map[ComponentName][]servicePodChange{}
	for component, pods := range current.Pods {
		ir := previous.Replicas[component]
		if ir == nil {
			continue
		}
		target := query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision)
		side := ComponentName(component)
		old := query.BucketPodsByInstanceIdx(previous.Pods[component])
		for _, p := range pods {
			index, ok := query.InstanceIdxFromLabels(p)
			if !ok || p.DeletionTimestamp != nil || query.IsTerminalPod(p) {
				continue
			}
			if change, found := podRevisionChange(startedInstance{side, int(index)}, old[index], p, target); found {
				changes[side] = append(changes[side], change)
			}
		}
		slices.SortFunc(changes[side], func(a, b servicePodChange) int { return a.row.index - b.row.index })
	}
	return changes
}

func podRevisionChange(row startedInstance, old []*corev1.Pod, pod *corev1.Pod, target string) (servicePodChange, bool) {
	for _, before := range old {
		if before.Name != pod.Name || before.UID == "" || pod.UID == "" {
			continue
		}
		prior, fresh := query.RevisionFromPod(before).Hash(), query.RevisionFromPod(pod).Hash()
		if prior != "" && fresh != "" && prior != fresh {
			return servicePodChange{row, before.UID == pod.UID, fresh, target}, true
		}
	}
	return servicePodChange{}, false
}
