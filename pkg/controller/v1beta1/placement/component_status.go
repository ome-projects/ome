package placement

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"knative.dev/pkg/apis"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// componentOrder lists the scaled components in the order status reports them.
var componentOrder = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent}

// splitDesired returns the accepted plan's desired primary targets and the
// allocations its weights are read from.
func splitDesired(source *v1beta1.InferenceService) (map[string]int32, map[string]v1beta1.CandidateAllocationStatus) {
	targets := map[string]int32{}
	allocations := map[string]v1beta1.CandidateAllocationStatus{}
	for _, candidate := range source.Status.Placement.Candidates {
		if candidate.Allocation == nil || candidate.Cluster == "" {
			continue
		}
		targets[candidate.Cluster] = candidate.Allocation.DesiredReplicas
		allocations[candidate.Cluster] = *candidate.Allocation
	}
	return targets, allocations
}

// componentFloorsFor reports current and desired minimums for members of a split
// when the service divides more than one component.
func componentFloorsFor(source *v1beta1.InferenceService, observations map[string]plannedMemberObservation) map[string][]v1beta1.CandidateComponentFloor {
	mode := placementMode(source)
	if (mode != v1beta1.PlacementModeSplit && mode != v1beta1.PlacementModeSplitByCapacity) || source.Status.Placement == nil {
		return nil
	}
	minimums, err := splitComponentMinimums(source)
	if err != nil || len(minimums.secondaries()) == 0 {
		return nil
	}
	targets, allocations := splitDesired(source)
	desired, err := apportionSplitFloors(minimums, targets, splitWeightsOf(source, allocations))
	if err != nil {
		return nil
	}
	out := map[string][]v1beta1.CandidateComponentFloor{}
	for name := range targets {
		if counts := minimums.memberComponentCounts(observations[name].Member, desired[name]); counts != nil {
			out[name] = counts
		}
	}
	return out
}

// memberComponentCounts includes every scaled component in status order if the member
// has a positive current or desired minimum for any of them.
func (minimums splitMinimums) memberComponentCounts(member *v1beta1.InferenceService, desired []v1beta1.PlacementComponentFloor) []v1beta1.CandidateComponentFloor {
	current := memberFloors(member)
	wanted := floorMap(desired)
	var counts []v1beta1.CandidateComponentFloor
	hasReplicas := false
	for _, component := range componentOrder {
		if _, scaled := minimums.floors[component]; !scaled {
			continue
		}
		count := v1beta1.CandidateComponentFloor{Component: component, Current: current[component], Desired: wanted[component]}
		hasReplicas = hasReplicas || count.Current > 0 || count.Desired > 0
		counts = append(counts, count)
	}
	if !hasReplicas {
		return nil
	}
	return counts
}

// componentSharesCondition reports how a weighted Split divides its components and which weights go unused.
// It clears the condition when there is nothing to report.
func componentSharesCondition(source *v1beta1.InferenceService) policyCondition {
	condition := policyCondition{condType: apis.ConditionType(v1beta1.PlacementComponentShares), clear: true}
	if placementMode(source) != v1beta1.PlacementModeSplit || !usesRatioForm(source) || source.Status.Placement == nil {
		return condition
	}
	minimums, err := splitComponentMinimums(source)
	if err != nil {
		return condition
	}
	targets, allocations := splitDesired(source)
	weights := splitWeightsOf(source, allocations)
	parts, reason := secondaryShareMessages(minimums, weights)
	var unused []string
	for _, component := range componentOrder {
		unused = append(unused, weights.unusedMemberWeights(component, minimums.primary, targets)...)
	}
	if len(unused) > 0 {
		parts = append(parts, fmt.Sprintf("unused because the cluster holds no %s: %s", minimums.primary, strings.Join(unused, ", ")))
	}
	if len(parts) == 0 {
		return condition
	}
	condition.clear = false
	condition.cond = apis.Condition{Status: corev1.ConditionTrue, Reason: reason, Message: strings.Join(parts, "; ")}
	return condition
}

// secondaryShareMessages describes each scaled secondary in status order.
// Any secondary with independent weights sets the reason for the whole condition.
func secondaryShareMessages(minimums splitMinimums, weights splitWeights) ([]string, string) {
	secondaries := minimums.secondaries()
	independent := weights.ownWeights()
	reason := "FollowEngineShares"
	var parts []string
	for _, component := range componentOrder {
		if _, scaled := secondaries[component]; !scaled {
			continue
		}
		if _, own := independent[component]; own {
			parts = append(parts, fmt.Sprintf("%s is split by its own weights", component))
			reason = "OwnWeights"
			continue
		}
		parts = append(parts, fmt.Sprintf("%s follows the %s shares", component, minimums.primary))
	}
	return parts, reason
}

// unusedMemberWeights names members in alphabetical order when a component has a positive weight
// and the plan assigns that member zero primary replicas.
func (weights splitWeights) unusedMemberWeights(component, primary v1beta1.ComponentType, targets map[string]int32) []string {
	byCluster := weights.components[component]
	if component == primary {
		byCluster = weights.primary
	}
	var unused []string
	for _, name := range slices.Sorted(maps.Keys(byCluster)) {
		if byCluster[name] > 0 && targets[name] == 0 {
			unused = append(unused, fmt.Sprintf("%s weight on %s", component, name))
		}
	}
	return unused
}
