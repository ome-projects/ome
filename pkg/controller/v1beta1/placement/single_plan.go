package placement

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/placement/plan"
	"sigs.k8s.io/ome/pkg/placement/protocol"
)

// reconcileSinglePlanned continues a move, reports why the chosen cluster must wait,
// or runs the admission race.
func (r *Reconciler) reconcileSinglePlanned(ctx context.Context, source *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster, eligible []string, observations *placementObservations) (ctrl.Result, error) {
	if singlePlanHasMove(source) {
		return r.reconcileSingleMove(ctx, source, clusters, eligible, observations)
	}
	standing := r.readChosenCluster(ctx, source, eligible, observations)
	if standing.moves {
		return r.reconcileSingleMove(ctx, source, clusters, eligible, observations)
	}
	if standing.held {
		return r.writeSinglePlanStatus(ctx, source, observations, standing.reason, "")
	}
	return r.runSinglePlacementRace(ctx, source, clusters, eligible, standing.chosen, observations)
}

// singlePlanHasMove reports whether the stored plan includes a move between clusters.
func singlePlanHasMove(source *v1beta1.InferenceService) bool {
	return source.Status.Placement != nil && source.Status.Placement.Plan != nil && source.Status.Placement.Plan.SingleMove != nil
}

// runSinglePlacementRace saves the nominees before writing any member copies.
// It reports the accepted cluster or the reason placement must wait.
func (r *Reconciler) runSinglePlacementRace(ctx context.Context, source *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster, eligible []string, chosen string, observations *placementObservations) (ctrl.Result, error) {
	nominated, roundWait := r.singleNominations(source, eligible, chosen)
	proposal, err := r.singleProposal(ctx, source, clusters, chosen, nominated)
	if err != nil {
		r.Log.Error(err, "Single home policy unresolved")
		return r.writeSinglePlanStatus(ctx, source, observations, "HomePolicyUnresolved", err.Error())
	}
	store := plan.Store{Client: r.Client, Reader: r.APIReader}
	accepted, err := store.Persist(ctx, source, proposal)
	if err != nil {
		r.Log.Error(err, "Single plan persistence held")
		return r.writeSinglePlanStatus(ctx, source, observations, "PlanNotPersisted", "")
	}
	applied := r.applySingleNominees(ctx, accepted, nominated, chosen, observations)
	accepted, chosen, err = r.selectClusterAndCleanUpRace(ctx, store, accepted, proposal, applied, observations, chosen)
	if err != nil {
		r.Log.Error(err, "Single winner persistence held")
		return r.writeSinglePlanStatus(ctx, accepted, observations, "WinnerNotPersisted", "")
	}
	return r.writeSingleRaceStatus(ctx, accepted, chosen, nominated, applied, observations, roundWait)
}

// selectClusterAndCleanUpRace saves the first admitted member among the successful writes, in name order.
// A saved choice permits cleanup of copies that the plan marked for removal.
func (r *Reconciler) selectClusterAndCleanUpRace(ctx context.Context, store plan.Store, accepted *v1beta1.InferenceService, proposal plan.Proposal, applied map[string]bool, observations *placementObservations, chosen string) (*v1beta1.InferenceService, string, error) {
	if chosen == "" {
		var err error
		accepted, chosen, err = r.commitElectedMember(ctx, store, accepted, proposal, applied, observations)
		if err != nil {
			return accepted, chosen, err
		}
	}
	if chosen != "" {
		r.sweepPlannedRace(ctx, accepted)
	}
	return accepted, chosen, nil
}

// writeSingleRaceStatus waits for member events when every nominee in an open race has received its copy.
// The next nomination round can shorten that wait.
func (r *Reconciler) writeSingleRaceStatus(ctx context.Context, accepted *v1beta1.InferenceService, chosen string, nominated []string, applied map[string]bool, observations *placementObservations, roundWait time.Duration) (ctrl.Result, error) {
	waiting := singleRaceWaiting(chosen, nominated, applied, observations)
	result, err := r.writePlacement(ctx, accepted, r.singlePlanStatus(ctx, accepted, observations, "", ""))
	if !waiting && result.RequeueAfter > 0 {
		result.RequeueAfter = r.requeue()
	}
	if chosen == "" && roundWait > 0 {
		result.RequeueAfter = min(result.RequeueAfter, roundWait)
	}
	return result, err
}

// singleStanding is what the chosen cluster's observation decides for the
// pass: keep it, reopen the race without one (chosen empty), hold the pass
// with a reason, or move it because it stopped matching the affinity.
type singleStanding struct {
	chosen string
	held   bool
	reason string
	moves  bool
}

// readChosenCluster decides whether to keep the chosen cluster, wait for it,
// move the service, or let other clusters compete.
func (r *Reconciler) readChosenCluster(ctx context.Context, source *v1beta1.InferenceService, eligible []string, observations *placementObservations) singleStanding {
	chosen := winnerCluster(source)
	if chosen == "" {
		return singleStanding{}
	}
	member, ok := observations.get(chosen)
	if !ok {
		member = observations.refresh(ctx, r, source, chosen)
	}
	if member.state == memberUnknown || member.terminal {
		return singleStanding{held: true}
	}
	retainZero, err := r.retainZeroFloorWinner(ctx, source, chosen)
	if err != nil {
		r.Log.Error(err, "planned member observation failed", "cluster", chosen)
		return singleStanding{held: true, reason: "AwaitingMemberConvergence"}
	}
	if chosenClusterNeedsRecovery(member, retainZero) {
		return r.waitForRecoveryOrReopenRace(source.UID, eligible)
	}
	r.clearGrace(source.UID)
	if !observations.matches[chosen] {
		return singleStanding{chosen: chosen, moves: true}
	}
	if !slices.Contains(eligible, chosen) {
		return singleStanding{held: true, reason: "AwaitingHomeInputs"}
	}
	return singleStanding{chosen: chosen}
}

// chosenClusterNeedsRecovery reports a missing copy or an unadmitted copy
// without a zero-replica policy that lets it stay.
func chosenClusterNeedsRecovery(member memberObservation, retainZero bool) bool {
	return member.state == memberAbsent || (member.candidate.Phase != v1beta1.CandidatePhaseAdmitted && !retainZero)
}

// waitForRecoveryOrReopenRace allows another race when the recovery period ends
// and at least one cluster is eligible.
func (r *Reconciler) waitForRecoveryOrReopenRace(sourceIdentity types.UID, eligible []string) singleStanding {
	if r.graceRemaining(sourceIdentity, time.Now()) > 0 || len(eligible) == 0 {
		return singleStanding{held: true, reason: "AwaitingWinnerRecovery"}
	}
	r.clearGrace(sourceIdentity)
	return singleStanding{}
}

// singleNominations names the members this pass writes: the chosen cluster
// alone, or the dispatcher's nominees plus every race candidate the accepted
// race already holds, so a restart keeps its nominations.
func (r *Reconciler) singleNominations(source *v1beta1.InferenceService, eligible []string, chosen string) ([]string, time.Duration) {
	if chosen != "" {
		return []string{chosen}, 0
	}
	nominated, roundWait := r.nominate().Nominate(source.UID, eligible, time.Now())
	if source.Status.Placement != nil && source.Status.Placement.Plan != nil && source.Status.Placement.Plan.Mode == v1beta1.PlacementModeSingle && source.Status.Placement.Plan.Winner == "" {
		for _, candidate := range source.Status.Placement.Candidates {
			if candidate.Allocation != nil && candidate.Allocation.RaceCandidate && candidate.Allocation.DesiredHome != nil && slices.Contains(eligible, candidate.Cluster) && !slices.Contains(nominated, candidate.Cluster) {
				nominated = append(nominated, candidate.Cluster)
			}
		}
		slices.Sort(nominated)
	}
	return nominated, roundWait
}

// applySingleNominees writes the accepted allocation onto every nominated
// member that holds a policy and is neither draining nor waiting for its
// inputs, refreshes each member's observation after the write, and reports
// which writes landed.
func (r *Reconciler) applySingleNominees(ctx context.Context, accepted *v1beta1.InferenceService, nominated []string, chosen string, observations *placementObservations) map[string]bool {
	applied := map[string]bool{}
	for _, candidate := range accepted.Status.Placement.Candidates {
		a := candidate.Allocation
		if a.CurrentHome == nil || a.DrainRequested || a.HomeInputsPending || !slices.Contains(nominated, candidate.Cluster) {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, r.placeTimeout())
		err := r.placePlannedMember(cctx, accepted, candidate, chosen != "", nil)
		cancel()
		if err != nil {
			if isMemberWriteRace(err) {
				r.Log.V(1).Info("Single member application conflicted; retrying", "cluster", candidate.Cluster)
			} else {
				r.Log.Error(err, "Single member application held", "cluster", candidate.Cluster)
			}
			observations.refresh(ctx, r, accepted, candidate.Cluster)
			continue
		}
		applied[candidate.Cluster] = true
		observations.refresh(ctx, r, accepted, candidate.Cluster)
	}
	return applied
}

// commitElectedMember persists the first applied member, by name, that is
// present, not terminal and admitted as the plan's chosen cluster: it keeps
// its replica minimums and every other member drains. The accepted service
// and the chosen name come back unchanged when no applied member qualifies.
func (r *Reconciler) commitElectedMember(ctx context.Context, store plan.Store, accepted *v1beta1.InferenceService, proposal plan.Proposal, applied map[string]bool, observations *placementObservations) (*v1beta1.InferenceService, string, error) {
	for _, name := range slices.Sorted(maps.Keys(applied)) {
		member := observations.members[name]
		if member.state != memberPresent || member.terminal || member.candidate.Phase != v1beta1.CandidatePhaseAdmitted {
			continue
		}
		proposal.Winner = name
		for cluster, a := range proposal.Assignments {
			if cluster == name {
				a.RaceCandidate = false
				a.OriginalReplicas = a.DesiredReplicas
			} else {
				a.OriginalReplicas, a.CurrentReplicas, a.DesiredReplicas = 0, 0, 0
				a.DesiredHome = nil
				a.DrainRequested = true
			}
			proposal.Assignments[cluster] = a
		}
		selected, err := store.Persist(ctx, accepted, proposal)
		if err != nil {
			return accepted, "", err
		}
		return selected, name, nil
	}
	return accepted, "", nil
}

// singleRaceWaiting reports a race whose every nominee was written and is
// present: the pass then waits for member events or the configured backstop
// instead of retrying promptly.
func singleRaceWaiting(chosen string, nominated []string, applied map[string]bool, observations *placementObservations) bool {
	if chosen != "" || len(nominated) == 0 {
		return false
	}
	for _, name := range nominated {
		if !applied[name] || observations.members[name].state != memberPresent {
			return false
		}
	}
	return true
}

// singleProposal builds the Single plan for the nominated clusters: every
// identified registration gets an assignment, the standing assignments
// carry over, and each nominee's policy is resolved against its member.
func (r *Reconciler) singleProposal(ctx context.Context, source *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster, chosen string, nominated []string) (plan.Proposal, error) {
	out := plan.Proposal{Mode: v1beta1.PlacementModeSingle, Winner: chosen, Assignments: map[string]v1beta1.CandidateAllocationStatus{}}
	registered, err := singleRegistrations(clusters)
	if err != nil {
		return out, err
	}
	if err := carryStandingSingleAssignments(source, out.Assignments); err != nil {
		return out, err
	}
	// Every registered copy is accounted for before the race cleanup. An
	// unobserved registration grants no positive workload authority.
	for name, uid := range registered {
		if _, exists := out.Assignments[name]; !exists {
			out.Assignments[name] = v1beta1.CandidateAllocationStatus{ClusterUID: uid, RaceCandidate: name != chosen}
		}
	}
	targets, err := singleTargets(nominated, registered, out.Assignments)
	if err != nil {
		return out, err
	}
	out.InputDigest, err = singleInputDigest(source, targets, chosen)
	if err != nil {
		return out, err
	}
	desired, err := r.derivedFor(source)
	if err != nil {
		return out, err
	}
	if err := r.resolveSingleAssignments(ctx, source, desired, chosen, targets, &out); err != nil {
		return out, err
	}
	return out, nil
}

// resolveSingleAssignments settles every assignment in the proposal, one
// member policy request per member, and stops at the first refusal.
func (r *Reconciler) resolveSingleAssignments(ctx context.Context, source, desired *v1beta1.InferenceService, chosen string, targets map[string]types.UID, out *plan.Proposal) error {
	for name, a := range out.Assignments {
		request := memberPolicyRequest{
			source:               source,
			desired:              desired,
			memberName:           name,
			registrationIdentity: a.ClusterUID,
			inputDigest:          out.InputDigest,
		}
		a, err := r.resolveSingleAssignment(ctx, request, chosen, a, targets)
		if err != nil {
			return err
		}
		out.Assignments[name] = a
	}
	return nil
}

// singleRegistrations maps each cluster to its UID; a nameless, unidentified
// or repeated registration refuses the whole plan.
func singleRegistrations(clusters []v1beta1.WorkloadCluster) (map[string]types.UID, error) {
	registered := map[string]types.UID{}
	for _, cluster := range clusters {
		if cluster.Name == "" || cluster.UID == "" || registered[cluster.Name] != "" {
			return nil, fmt.Errorf("Single placement requires distinct identified registrations")
		}
		registered[cluster.Name] = cluster.UID
	}
	return registered, nil
}

// carryStandingSingleAssignments copies the accepted plan's allocations into
// assignments. Only an unpaused Single plan of this source may enter a race.
func carryStandingSingleAssignments(source *v1beta1.InferenceService, assignments map[string]v1beta1.CandidateAllocationStatus) error {
	previous := source.Status.Placement
	if previous == nil || previous.Plan == nil {
		return nil
	}
	if previous.Plan.Mode != v1beta1.PlacementModeSingle || previous.Plan.SourceUID != source.UID || previous.Plan.PauseSurge {
		return fmt.Errorf("standing authority cannot enter an unpaused Single race")
	}
	for _, candidate := range previous.Candidates {
		if candidate.Allocation == nil {
			return fmt.Errorf("standing Single home lacks allocation authority")
		}
		assignments[candidate.Cluster] = *candidate.Allocation.DeepCopy()
	}
	return nil
}

// singleTargets maps each nominee to the UID its assignment was accepted
// with; a nominee whose registration changed identity refuses the plan.
func singleTargets(nominated []string, registered map[string]types.UID, assignments map[string]v1beta1.CandidateAllocationStatus) (map[string]types.UID, error) {
	targets := map[string]types.UID{}
	for _, name := range nominated {
		if name == "" {
			continue
		}
		if registered[name] == "" || assignments[name].ClusterUID != registered[name] {
			return nil, fmt.Errorf("Single target %q incarnation is unverified", name)
		}
		targets[name] = registered[name]
	}
	return targets, nil
}

// singleInputDigest names the plan's inputs: the spec, the labels, the
// intent annotations, the targets and the chosen cluster.
func singleInputDigest(source *v1beta1.InferenceService, targets map[string]types.UID, chosen string) (string, error) {
	encoded, err := json.Marshal(struct {
		Spec                v1beta1.InferenceServiceSpec
		Labels, Annotations map[string]string
		Targets             map[string]types.UID
		Winner              string
	}{source.Spec, source.Labels, planIntentAnnotations(source.Annotations), targets, chosen})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

// resolveSingleAssignment settles one cluster's assignment. A target takes
// the policy resolved on its member, or waits for its inputs when the
// resolution fails; the chosen cluster's failure refuses the plan. A cluster
// left without a policy drains whatever it held.
func (r *Reconciler) resolveSingleAssignment(ctx context.Context, request memberPolicyRequest, chosen string, a v1beta1.CandidateAllocationStatus, targets map[string]types.UID) (v1beta1.CandidateAllocationStatus, error) {
	name := request.memberName
	a.Matched = targets[name] != ""
	a.DesiredHome = nil
	a.DesiredReplicas = 0
	a.HomeInputsPending = false
	if chosen == "" {
		a.RaceCandidate = true
	}
	if targets[name] != "" {
		var err error
		if a, err = r.resolveSingleTarget(ctx, request, chosen, a); err != nil {
			return a, err
		}
	}
	if a.DesiredHome == nil {
		a.CurrentReplicas = 0
		a.DrainRequested = a.CurrentHome != nil || chosen != ""
	}
	return a, nil
}

// resolveSingleTarget resolves a nominee's policy on its member. A failure
// refuses the plan when the nominee is the chosen cluster and leaves any
// other nominee waiting for its inputs.
func (r *Reconciler) resolveSingleTarget(ctx context.Context, request memberPolicyRequest, chosen string, a v1beta1.CandidateAllocationStatus) (v1beta1.CandidateAllocationStatus, error) {
	name := request.memberName
	cctx, cancel := context.WithTimeout(ctx, r.placeTimeout())
	member, err := r.resolveMemberPolicy(cctx, request)
	cancel()
	if err != nil {
		if name == chosen {
			return a, fmt.Errorf("home policy is unresolved on %s: %w", name, err)
		}
		a.HomeInputsPending = true
		return a, nil
	}
	a.CurrentHome, a.DesiredHome = member.DeepCopy(), member
	a.CurrentReplicas, _ = protocol.ValidateReplicaFloors(member.ReplicaFloors)
	a.DesiredReplicas = a.CurrentReplicas
	a.DrainRequested = false
	if name == chosen {
		a.OriginalReplicas = a.CurrentReplicas
		a.RaceCandidate = false
	}
	return a, nil
}

// sweepPlannedRace uses only persisted race-loser permission. A retained member
// cannot acquire this cleanup permission merely by changing affinity.
func (r *Reconciler) sweepPlannedRace(ctx context.Context, source *v1beta1.InferenceService) {
	for _, candidate := range source.Status.Placement.Candidates {
		if candidate.Cluster == winnerCluster(source) || !candidate.Allocation.RaceCandidate {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, r.placeTimeout())
		err := r.deletePlannedRaceLoser(cctx, source, candidate)
		cancel()
		if err != nil {
			r.Log.Error(err, "Single race loser cleanup held", "cluster", candidate.Cluster)
		}
	}
}

func (r *Reconciler) deletePlannedRaceLoser(ctx context.Context, source *v1beta1.InferenceService, candidate v1beta1.CandidatePlacement) error {
	if source.Status.Placement == nil || source.Status.Placement.Plan == nil || source.Status.Placement.Plan.Mode != v1beta1.PlacementModeSingle || source.Status.Placement.Plan.Winner == "" || candidate.Cluster == source.Status.Placement.Plan.Winner || candidate.Allocation == nil || !candidate.Allocation.RaceCandidate || candidate.Allocation.DesiredReplicas != 0 || candidate.Allocation.DesiredHome != nil {
		return fmt.Errorf("race cleanup requires a committed winner and explicit loser authority")
	}
	return r.deletePlannedOn(ctx, source, candidate, true)
}

func (r *Reconciler) writeSinglePlanStatus(ctx context.Context, source *v1beta1.InferenceService, observations *placementObservations, reason, message string) (ctrl.Result, error) {
	result, err := r.writePlacement(ctx, source, r.singlePlanStatus(ctx, source, observations, reason, message))
	if result.RequeueAfter > 0 {
		result.RequeueAfter = r.requeue()
	}
	return result, err
}

// singleStatusFlags are the facts the Single status sums over its members
// and decides its reason from.
type singleStatusFlags struct {
	cleanupPending   bool // a race candidate still holds resources or could not be read
	chosenApplied    bool // the chosen cluster acknowledged the accepted plan in this pass
	chosenIdle       bool // the applied chosen cluster idles at a zero minimum
	chosenKeptPlaced bool // an unreadable chosen cluster keeps the last readable pass's Placed phase
}

// singlePlanStatus reads every member the plan names and sums them into the
// status: the rows to publish, the phase the chosen cluster earns, and the
// reason the plan has not converged.
func (r *Reconciler) singlePlanStatus(ctx context.Context, source *v1beta1.InferenceService, observations *placementObservations, reason, message string) placementResult {
	chosen := winnerCluster(source)
	res := placementResult{winner: chosen, phase: v1beta1.PlacementPhasePending}
	flags := &singleStatusFlags{}
	for _, name := range singleStatusNames(source, observations, chosen) {
		candidate, member := r.singleMemberCandidate(ctx, source, observations, name)
		if candidate.Allocation != nil {
			r.observeSingleAllocation(ctx, source, name, chosen, &candidate, flags)
		}
		recordSingleMember(&res, source, name, chosen, candidate, member, flags)
	}
	if reason != "" || (source.Status.Placement != nil && source.Status.Placement.Plan != nil) {
		res.conditions = []policyCondition{splitProgressCondition(singleStatusReason(source, chosen, reason, flags), message)}
	}
	return res
}

// singleStatusNames lists the members the status reports: the accepted
// plan's candidates, else the standing members, with the chosen cluster
// always among them.
func singleStatusNames(source *v1beta1.InferenceService, observations *placementObservations, chosen string) []string {
	names := observations.standing
	if source.Status.Placement != nil && source.Status.Placement.Plan != nil {
		names = nil
		for _, candidate := range source.Status.Placement.Candidates {
			names = append(names, candidate.Cluster)
		}
	}
	if chosen != "" && !slices.Contains(names, chosen) {
		names = append(slices.Clone(names), chosen)
	}
	return names
}

// singleMemberCandidate reads one member's row: the observation's row, or an
// identity row for an unobserved member, with the stored allocation copied
// in. A pass that cannot read the member keeps the plan it last acknowledged;
// a conclusively absent member acknowledges nothing.
func (r *Reconciler) singleMemberCandidate(ctx context.Context, source *v1beta1.InferenceService, observations *placementObservations, name string) (v1beta1.CandidatePlacement, memberObservation) {
	member, ok := observations.get(name)
	if !ok {
		member = observations.refresh(ctx, r, source, name)
	}
	candidate := member.candidate
	if candidate.Cluster == "" {
		candidate = identityCandidate(name)
	}
	var stored v1beta1.CandidatePlacement
	if source.Status.Placement != nil {
		for _, previous := range source.Status.Placement.Candidates {
			if previous.Cluster == name {
				stored = previous
				candidate.Allocation = previous.Allocation.DeepCopy()
				break
			}
		}
	}
	candidate.ObservationKnown = member.state != memberUnknown
	candidate.AppliedPlanID = ""
	if candidate.Allocation != nil && member.state != memberAbsent {
		candidate.AppliedPlanID = stored.AppliedPlanID
	}
	return candidate, member
}

// observeSingleAllocation reads an allocated member's acknowledgement of the
// plan and notes what it proves. A race candidate that still holds resources
// or could not be read keeps cleanup pending. The chosen cluster counts as
// applied only when this pass read its acknowledgement, never from a kept
// value. An unreadable chosen cluster at a zero minimum keeps the Placed
// phase the last readable pass reached for the same plan instead of
// retracting proof the pass did not disprove.
func (r *Reconciler) observeSingleAllocation(ctx context.Context, source *v1beta1.InferenceService, name, chosen string, candidate *v1beta1.CandidatePlacement, flags *singleStatusFlags) {
	observed, err := r.observePlannedMember(ctx, source, *candidate, declaredComponents(source))
	if err != nil {
		r.Log.Error(err, "planned member observation failed", "cluster", name)
	} else {
		candidate.AppliedPlanID = observed.Candidate.AppliedPlanID
	}
	if candidate.Allocation.RaceCandidate && (err != nil || !observed.MemberState.Absent) {
		flags.cleanupPending = true
	}
	if err == nil && name == chosen && candidate.AppliedPlanID == source.Status.Placement.Plan.ID {
		flags.chosenApplied = true
		flags.chosenIdle = observed.IdleZeroFloor
	}
	if err != nil && name == chosen && candidate.AppliedPlanID == source.Status.Placement.Plan.ID && hasZeroReplicaFloor(candidate.Allocation.CurrentHome) {
		flags.chosenKeptPlaced = source.Status.Placement.Phase == v1beta1.PlacementPhasePlaced
	}
}

// recordSingleMember publishes the member's status when needed. Once a cluster
// is chosen, only that cluster can set the placement phase.
func recordSingleMember(res *placementResult, source *v1beta1.InferenceService, name, chosen string, candidate v1beta1.CandidatePlacement, member memberObservation, flags *singleStatusFlags) {
	if shouldPublishSingleMember(source, candidate, member) {
		res.candidates = append(res.candidates, candidate)
	}
	if chosen == "" {
		recordSingleRaceMember(res, member)
		return
	}
	if name != chosen {
		return
	}
	recordSingleChosenMember(res, source, candidate, member, flags)
}

// shouldPublishSingleMember includes every allocated member. Without an allocation,
// a missing copy or a pending cluster identity suppresses the row.
func shouldPublishSingleMember(source *v1beta1.InferenceService, candidate v1beta1.CandidatePlacement, member memberObservation) bool {
	return candidate.Allocation != nil || (member.state != memberAbsent && !sourceHasPendingWinnerIdentity(source))
}

// recordSingleRaceMember marks the race Admitting for a present or unreadable copy.
func recordSingleRaceMember(result *placementResult, member memberObservation) {
	if member.state != memberAbsent {
		result.phase = v1beta1.PlacementPhaseAdmitting
	}
	result.readinessUnknown = result.readinessUnknown || member.state == memberUnknown
}

// recordSingleChosenMember keeps the last phase for an unreadable copy and
// publishes the endpoint when the chosen cluster can keep its placement.
func recordSingleChosenMember(result *placementResult, source *v1beta1.InferenceService, candidate v1beta1.CandidatePlacement, member memberObservation, flags *singleStatusFlags) {
	switch {
	case member.terminal:
		result.phase = v1beta1.PlacementPhaseFailed
	case member.state == memberAbsent:
		result.placementLost = true
	case member.state == memberUnknown:
		result.phase = source.Status.Placement.Phase
		result.readinessUnknown = true
		result.url = candidate.Endpoint
	case candidate.Phase == v1beta1.CandidatePhaseAdmitted || flags.chosenIdle || flags.chosenKeptPlaced:
		result.phase = v1beta1.PlacementPhasePlaced
		result.ready = member.serving
		result.url = candidate.Endpoint
	default:
		result.phase = v1beta1.PlacementPhaseAdmitting
	}
}

// singleStatusReason names why the plan has not converged: no chosen cluster
// yet, a move in flight, race cleanup still pending, or a chosen cluster that
// has not applied the plan; a converged plan has none. A reason the caller
// passed stands.
func singleStatusReason(source *v1beta1.InferenceService, chosen, reason string, flags *singleStatusFlags) string {
	if reason != "" {
		return reason
	}
	switch {
	case chosen == "":
		return "AwaitingSingleWinner"
	case source.Status.Placement.Plan.SingleMove != nil:
		return "AwaitingMemberConvergence"
	case flags.cleanupPending:
		return "AwaitingRaceCleanup"
	case !flags.chosenApplied:
		return "AwaitingMemberConvergence"
	}
	return ""
}
