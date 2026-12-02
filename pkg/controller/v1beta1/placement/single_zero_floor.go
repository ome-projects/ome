package placement

import (
	"context"
	"errors"
	"fmt"

	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/placement/plan"
	"sigs.k8s.io/ome/pkg/placement/protocol"
)

var errPositiveMovementFloor = errors.New("placement movement requires positive component floors")

func hasZeroReplicaFloor(policy *v1beta1.PlacementHomePolicy) bool {
	if policy == nil {
		return false
	}
	for _, floor := range policy.ReplicaFloors {
		if floor.Replicas == 0 {
			return true
		}
	}
	return false
}

func positiveMovementFloor(policy *v1beta1.PlacementHomePolicy) error {
	if policy == nil {
		return nil
	}
	if err := protocol.ValidatePositiveReplicaFloors(policy.ReplicaFloors); err != nil {
		return fmt.Errorf("%w: %v", errPositiveMovementFloor, err)
	}
	return nil
}

// retainZeroFloorWinner distinguishes idle demand and pending policy application
// from admission loss. Unverified inventory cannot authorize a new race.
func (r *Reconciler) retainZeroFloorWinner(ctx context.Context, source *v1beta1.InferenceService, winner string) (bool, error) {
	if source.Status.Placement == nil || source.Status.Placement.Plan == nil || source.Status.Placement.Plan.PauseSurge {
		return false, nil
	}
	for _, candidate := range source.Status.Placement.Candidates {
		if candidate.Cluster != winner || candidate.Allocation == nil || !hasZeroReplicaFloor(candidate.Allocation.CurrentHome) {
			continue
		}
		observed, err := r.observePlannedMember(ctx, source, candidate, declaredComponents(source))
		if err != nil {
			return false, err
		}
		return observed.IdleZeroFloor || observed.ScalingToZero || (observed.Member != nil && !observed.MemberState.Applied), nil
	}
	return false, nil
}

// refreshSingleMovementFloor updates the chosen member's replica minimums before a move can start.
func (r *Reconciler) refreshSingleMovementFloor(ctx context.Context, source *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster, standing *placementObservations) (bool, ctrl.Result, error) {
	chosen := winnerCluster(source)
	if !needsMinimumBeforeMove(source.Status.Placement, chosen) {
		return false, ctrl.Result{}, nil
	}
	result, err := r.updateMinimumBeforeMove(ctx, source, clusters, standing, chosen)
	return true, result, err
}

// needsMinimumBeforeMove checks for a zero component minimum on the chosen member
// before its plan starts a move.
func needsMinimumBeforeMove(placement *v1beta1.PlacementStatus, chosen string) bool {
	if placement == nil || placement.Plan == nil || placement.Plan.SingleMove != nil {
		return false
	}
	for _, candidate := range placement.Candidates {
		if candidate.Cluster == chosen && candidate.Allocation != nil && hasZeroReplicaFloor(candidate.Allocation.CurrentHome) {
			return true
		}
	}
	return false
}

// updateMinimumBeforeMove saves the positive minimums before changing the member.
// Once the member accepts the update, cleanup and a fresh observation precede the status report.
func (r *Reconciler) updateMinimumBeforeMove(ctx context.Context, source *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster, standing *placementObservations, chosen string) (ctrl.Result, error) {
	proposal, err := r.singleProposal(ctx, source, clusters, chosen, []string{chosen})
	if err == nil {
		err = positiveMovementFloor(proposal.Assignments[chosen].CurrentHome)
	}
	if err != nil {
		reason := reasonClusterPolicyUnresolved
		if errors.Is(err, errPositiveMovementFloor) {
			reason = reasonPositiveMinimumRequired
		}
		return r.writeSplitHold(ctx, source, standing, reason, err)
	}
	accepted, err := (plan.Store{Client: r.Client, Reader: r.APIReader}).Persist(ctx, source, proposal)
	if err != nil {
		return r.writeSplitHold(ctx, source, standing, reasonPlanNotPersisted, err)
	}
	if err := r.applyMinimumToChosenMember(ctx, accepted, chosen); err != nil {
		return r.writeSplitHold(ctx, accepted, standing, reasonMemberApplicationFailed, err)
	}
	r.sweepPlannedRace(ctx, accepted)
	standing.refresh(ctx, r, accepted, chosen)
	return r.writeSinglePlanStatus(ctx, accepted, standing, reasonAwaitingMemberConvergence, "")
}

// applyMinimumToChosenMember updates the existing copy in the chosen cluster within its configured time limit.
func (r *Reconciler) applyMinimumToChosenMember(ctx context.Context, accepted *v1beta1.InferenceService, chosen string) error {
	for _, candidate := range accepted.Status.Placement.Candidates {
		if candidate.Cluster != chosen {
			continue
		}
		memberContext, cancel := context.WithTimeout(ctx, r.placeTimeout())
		err := r.placePlannedMember(memberContext, accepted, candidate, true, nil)
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}
