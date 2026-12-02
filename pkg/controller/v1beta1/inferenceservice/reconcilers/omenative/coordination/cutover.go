package coordination

import (
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
)

// DesiredCanaryReplicas reads the replica's desired size or the service's declared bounds.
func DesiredCanaryReplicas(live *int32, ext *v1beta1.ComponentExtensionSpec) int32 {
	if live != nil && *live >= 0 {
		return *live
	}
	if ext == nil {
		return 0
	}
	if ext.MinReplicas != nil {
		return int32(*ext.MinReplicas)
	}
	return int32(ext.MaxReplicas)
}

// CanaryInstanceShape counts the pods that have to serve together for one Instance.
func CanaryInstanceShape(runners []v1beta1.Runner) int32 {
	var pods int32
	for _, runner := range runners {
		if runner.Size < 1 {
			return 0
		}
		pods += runner.Size
	}
	return pods
}

// RowServesRevision counts an Instance only when its required pods serve the same revision.
func RowServesRevision(row *v1beta1.OMENativeInstanceStatus, target query.RevisionID, shape, minReadySeconds int32) bool {
	return query.RevisionFromName(row.RunningRevision).Same(target) &&
		workloadstatus.InstanceMeetsThreshold(row.PodCount, row.ServingPodCount, shape) &&
		(minReadySeconds <= 0 || workloadstatus.InstanceMeetsThreshold(row.PodCount, row.AvailablePodCount, shape))
}

// AllServeRevision requires full capacity on the promoted version and no ready pod on another version.
func AllServeRevision(serving, desired int32, readyPods map[string]int32, hash string) bool {
	if serving < desired {
		return false
	}
	for h, n := range readyPods {
		if h != "" && h != hash && n > 0 {
			return false
		}
	}
	return true
}
