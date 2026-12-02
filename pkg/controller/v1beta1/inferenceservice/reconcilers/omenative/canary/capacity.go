package canary

import (
	"slices"
	"sort"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/utils"
)

// When a run omits a revision, the canary status and the replica identify
// whether this component is serving a new version.
func (r observedCanaryRevisions) tracksCapacityTarget(isvc *v1beta1.InferenceService, cs *v1beta1.CanaryStatus, comp, primary v1beta1.ComponentType) bool {
	if target, ok := activeRunTarget(isvc, comp); ok {
		if target.Revision != "" && target.Revision != r.targetHash {
			return false
		}
		if target.StableRevision != "" {
			return target.StableRevision != r.targetHash
		}
	}
	if comp == primary {
		return cs.CanaryRevisionHash == r.targetHash && cs.StableRevisionHash != "" && cs.StableRevisionHash != r.targetHash
	}
	stable := componentStableRevisionHash(isvc, comp, primary)
	if stable == "" {
		stable = r.currentHash
	}
	return stable != "" && stable != r.targetHash
}

// recordServingInstances counts each instance once on this component's target.
// The saved indexes survive a pod loss and the replica's next Ready timestamp.
func (r observedCanaryRevisions) recordServingInstances(cs *v1beta1.CanaryStatus, comp v1beta1.ComponentType) {
	if !r.fromIR || r.targetHash == "" {
		return
	}
	target, shape := query.RevisionFromHash(r.targetHash), instanceShape(r.runners)
	for i := range r.rows {
		row := &r.rows[i]
		if row.Index < 0 || row.ReadySince.IsZero() || !r.rowServesTarget(row, target, shape) {
			continue
		}
		if cs.CapacityProgress == nil {
			cs.CapacityProgress = &v1beta1.CanaryCapacityProgress{}
		}
		p := cs.CapacityProgress
		seen, added := includeServingIndex(p.ServedInstances[comp], row.Index)
		if !added {
			continue
		}
		if p.ServedInstances == nil {
			p.ServedInstances = make(map[v1beta1.ComponentType][]v1beta1.CanaryInstanceRange)
		}
		p.ServedInstances[comp] = seen
		if row.ReadySince.After(p.LastReadyTime.Time) {
			p.LastReadyTime = *row.ReadySince
		}
	}
}

// Consecutive instances share one range so a large canary can store and
// compare its status without a separate entry for every serving instance.
func includeServingIndex(seen []v1beta1.CanaryInstanceRange, index int32) ([]v1beta1.CanaryInstanceRange, bool) {
	i := sort.Search(len(seen), func(i int) bool { return seen[i].Last >= index })
	if i < len(seen) && seen[i].First <= index {
		return seen, false
	}
	next := i < len(seen) && int64(seen[i].First) == int64(index)+1
	switch {
	case i > 0 && int64(seen[i-1].Last)+1 == int64(index):
		seen[i-1].Last = index
		if next {
			seen[i-1].Last = seen[i].Last
			seen = slices.Delete(seen, i, i+1)
		}
	case next:
		seen[i].First = index
	default:
		seen = slices.Insert(seen, i, v1beta1.CanaryInstanceRange{First: index, Last: index})
	}
	return seen, true
}

// DesiredReplicas is the Instance count a canary sizes its steps against: the
// count the Component's InferenceReplica is scaled to (its spec.replicas, the
// value the projector or an autoscaler writes) when the replica carries one,
// else the Component's declared minimum, falling back to its maximum. The
// declared minimum alone is a floor an autoscaler may sit above, and a step
// sized from it would stage too little and hold back too little.
func DesiredReplicas(live *int32, ext *v1beta1.ComponentExtensionSpec) int32 {
	return coordination.DesiredCanaryReplicas(live, ext)
}

// resolveStepNewCount resolves a step's Capacity against the Instance count
// the component is scaled to, returning the concrete new-revision Instance
// count. Rounds up (so a Traffic>0 step always gets at least one new
// Instance) and clamps to [0, desired]. The old revision runs the complement
// (desired - newCount) via the partition.
func resolveStepNewCount(step v1beta1.RolloutGroupStep, desired int32) int32 {
	return utils.ClampInt32(utils.ScaledCountFromIntOrString(&step.Capacity, desired, true), 0, desired)
}

// partitionForNewCount maps a desired new-revision count to the StatefulSet-style
// partition the workload reconcile honors: instances with index <
// Partition are held on the old revision, so (desired - newCount) old instances
// are held and newCount roll to the canary revision. Clamped to [0, desired].
func partitionForNewCount(desired, newCount int32) int32 {
	p := desired - newCount
	if p < 0 {
		return 0
	}
	return p
}

// heldFloor is the least number of instances a step keeps on the stable
// revision while the canary is in flight. The stable revision carries traffic
// until the final 100% write lands and drains in-flight requests through the
// drain window after it, so its last serving instance is not released by a
// step; the done sentinel releases it, and the unit reads Stable once that
// instance has rolled. A Component with a single instance has no instance to
// spare and stages in place.
func heldFloor(desired int32) int32 {
	if desired > 1 {
		return 1
	}
	return 0
}

// stepPartition is the partition a step projects while the canary is in
// flight: the complement of its resolved new count, never below the held
// floor.
func stepPartition(step v1beta1.RolloutGroupStep, desired int32) int32 {
	p := partitionForNewCount(desired, resolveStepNewCount(step, desired))
	if floor := heldFloor(desired); p < floor {
		p = floor
	}
	return p
}

// stepStagedCount is the new-revision instance count a step can reach under
// its partition, the count its capacity gate waits for.
func stepStagedCount(step v1beta1.RolloutGroupStep, desired int32) int32 {
	return desired - stepPartition(step, desired)
}
