package placement

import (
	"fmt"
	"math"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// MemberGuaranteedReplicas is a serving cluster's guaranteed replica count,
// the capacity StaticWeights routing weighs the cluster by: the sum, over the
// source's scaled components (the engine and the decoder), of the replicas the
// cluster's member copy is guaranteed, which are the maxReplicas it gets for
// each. When every replica uses the same accelerators, the sum is in
// proportion to the accelerators the cluster is guaranteed.
//
// A Split member divides each component's maxReplicas over the plan's
// allocations exactly as its member copy's bounds do (splitPlannedBounds with
// no held minimums, applied as setPlannedReplicas applies them), so a member
// without a local ceiling is guaranteed its minimum share. Every other
// placement runs each component's whole maxReplicas in every cluster. A
// component that declares no maxReplicas contributes its minimum, its fixed
// size. The count is zero when any scaled component is guaranteed none in the
// cluster, because the cluster cannot serve without it.
func MemberGuaranteedReplicas(source *v1beta1.InferenceService, member v1beta1.CandidatePlacement) (int32, error) {
	guarantees, err := MemberGuaranteedComponentReplicas(source, member)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, count := range guarantees {
		if count <= 0 {
			return 0, nil
		}
		total += int64(count)
	}
	return int32(min(total, math.MaxInt32)), nil
}

// MemberGuaranteedComponentReplicas is the guaranteed replica count of each
// scaled component in the member's cluster, by the rules of
// MemberGuaranteedReplicas. A caller that weighs components differently, for
// example by the accelerators each replica uses, sums them itself.
func MemberGuaranteedComponentReplicas(source *v1beta1.InferenceService, member v1beta1.CandidatePlacement) (map[v1beta1.ComponentType]int32, error) {
	components := placementScaleComponents(source)
	if len(components) == 0 {
		// Nothing declares a size, so there is no guaranteed count to weigh; the
		// caller keeps the cluster's replica-based weight rather than zeroing it.
		return nil, fmt.Errorf("%s declares no scaled component to read a guaranteed count from", source.Name)
	}
	guarantees, err := memberGuarantees(source, member, components)
	if err != nil {
		return nil, err
	}
	out := make(map[v1beta1.ComponentType]int32, len(components))
	for _, component := range components {
		out[component] = guarantees[component]
	}
	return out, nil
}

// memberGuarantees is each scaled component's guaranteed replica count in the
// member's cluster.
func memberGuarantees(source *v1beta1.InferenceService, member v1beta1.CandidatePlacement, components []v1beta1.ComponentType) (map[v1beta1.ComponentType]int32, error) {
	if mode := placementMode(source); mode == v1beta1.PlacementModeSplit || mode == v1beta1.PlacementModeSplitByCapacity {
		if source.Status.Placement == nil {
			return nil, fmt.Errorf("split member %q has no placement status to divide its guaranteed count by", member.Cluster)
		}
		bounds, err := splitPlannedBounds(source, source.Status.Placement.Candidates, member, nil)
		if err != nil {
			return nil, err
		}
		out := make(map[v1beta1.ComponentType]int32, len(bounds))
		for component, bound := range bounds {
			out[component] = bound.Floor
			if bound.Ceiling > 0 {
				out[component] = max(bound.Ceiling, bound.Floor)
			}
		}
		return out, nil
	}
	out := make(map[v1beta1.ComponentType]int32, len(components))
	for _, component := range components {
		guaranteed := componentMaxReplicas(source, component)
		if guaranteed <= 0 {
			guaranteed = componentMinReplicas(source, component)
		}
		out[component] = guaranteed
	}
	return out, nil
}
