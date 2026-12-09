package tpudefrag

import (
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// quotaReason returns "" when Kueue can admit the Instance's replacement, or
// the advisory reason it cannot. A move is surge-only: the replacement runs
// beside the original until it serves, so the Component briefly holds one
// Instance more. For each LocalQueue the Instance's pods name, its
// ClusterQueue must have room in one flavor for those pods' TPU chips,
// borrowing included. Pods that name no queue need no quota; a queue whose
// state is unknown fails closed.
func quotaReason(snap *snapshot.ClusterSnapshot, inst *snapshot.Instance) string {
	need := map[types.NamespacedName]int64{}
	for _, pod := range inst.Pods {
		if pod.KueueQueue != "" {
			need[types.NamespacedName{Namespace: pod.Namespace, Name: pod.KueueQueue}] += pod.TPUs
		}
	}
	short := false
	for queue, chips := range need {
		headroom, resolved := snap.Kueue.TPUHeadroom(queue.Namespace, queue.Name)
		if !resolved {
			return policy.AdvisoryQuotaUnresolved
		}
		if headroom < chips {
			short = true
		}
	}
	if short {
		return policy.AdvisoryNoQuotaHeadroom
	}
	return ""
}
