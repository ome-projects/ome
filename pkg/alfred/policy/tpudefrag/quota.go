package tpudefrag

import (
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// quotaReason returns "" when Kueue can admit the Instance's replacement, or
// the advisory reason it cannot. A move is surge-only: the replacement runs
// beside the original until it serves, so the Component briefly holds one
// Instance more. The pods that name a queue are grouped by the ClusterQueue
// their LocalQueue submits to, since LocalQueues of one ClusterQueue share
// its headroom. Each ClusterQueue must have room for its group's TPU chips,
// borrowing included, in one flavor that Kueue could assign to every pod of
// the group as the revision the Instance runs renders it. Pods that name no
// queue need no quota; a queue or revision whose state is unknown fails
// closed.
//
// Distinct ClusterQueues are checked independently, so two that borrow from
// one cohort may each be counted against the same unused cohort quota. Pods
// of one Instance rarely name more than one queue.
func quotaReason(snap *snapshot.ClusterSnapshot, inst *snapshot.Instance, sliceLabel string) string {
	byQueue := map[string][]snapshot.PodInfo{}
	var tmpl *snapshot.KueueTemplate
	short := false
	for _, pod := range inst.Pods {
		if pod.KueueQueue == "" {
			continue
		}
		queue, active, resolved := snap.Kueue.ClusterQueue(pod.Namespace, pod.KueueQueue)
		if !resolved {
			return policy.AdvisoryQuotaUnresolved
		}
		if tmpl == nil {
			if tmpl, resolved = snap.Kueue.Template(pod.Namespace, inst.RunningRevision); !resolved {
				return policy.AdvisoryQuotaUnresolved
			}
		}
		if !active {
			short = true
			continue
		}
		byQueue[queue] = append(byQueue[queue], pod)
	}
	for queue, pods := range byQueue {
		var chips int64
		for _, pod := range pods {
			chips += pod.TPUs
		}
		if snap.Kueue.TPUHeadroom(queue, pods, tmpl, sliceLabel) < chips {
			short = true
		}
	}
	if short {
		return policy.AdvisoryNoQuotaHeadroom
	}
	return ""
}
