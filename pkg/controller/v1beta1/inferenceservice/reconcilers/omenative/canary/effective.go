package canary

import (
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/rollout"
)

// EffectivePartition returns how many instances the replica should hold at their current revisions.
// It returns nil and false if no canary with steps governs the component.
func EffectivePartition(isvc *v1beta1.InferenceService, policies rollout.Policies, component v1beta1.ComponentType, desiredReplicas int32) (*int32, bool) {
	group := governingCanaryGroup(isvc, policies, component)
	if group == nil {
		return nil, false
	}
	record := rollout.GroupCanaryStatusFor(isvc, policies, component)
	phase := isvc.Status.Components[rollout.PrimaryOf(group)].RolloutPhase
	steps := group.Canary.Steps
	switch {
	case disruptiveForceRunning(record):
		return zeroPartition(), true
	case unitStopped(record, phase, len(steps)):
		return &desiredReplicas, true
	case hasRejectedRevision(record):
		return zeroPartition(), true
	case rollingBackWithoutTargetChange(isvc, group, record, phase):
		return zeroPartition(), true
	}
	step := currentStepIndex(record, phase, steps)
	if pastLastStep(step, len(steps)) {
		return zeroPartition(), true
	}
	partition := stepPartition(steps[step], desiredReplicas)
	return &partition, true
}

// Engines and decoders can share a canary record. Only listed group members use its partition.
func governingCanaryGroup(isvc *v1beta1.InferenceService, policies rollout.Policies, component v1beta1.ComponentType) *v1beta1.RolloutGroup {
	group := rollout.CanaryGroupFor(isvc, policies, component)
	if group == nil || group.Canary == nil || len(group.Canary.Steps) == 0 {
		return nil
	}
	if !groupHasComponent(group, component) {
		return nil
	}
	return group
}

// A Failed phase alone stops even the last live step. A completed group ignores that phase.
func unitStopped(record *v1beta1.CanaryStatus, phase v1beta1.RolloutPhase, stepCount int) bool {
	return rollout.StateOf(record, phase, stepCount) == rollout.CanaryStateFailed
}

// The group records the rejected revision when rollback begins and keeps it after completion.
func hasRejectedRevision(record *v1beta1.CanaryStatus) bool {
	return record != nil && record.RolledBackRevisionHash != ""
}

// During rollback without a step record, check the open run's targets for the group.
// Release all instances when at least one target exists and every listed target matches its stable revision.
func rollingBackWithoutTargetChange(isvc *v1beta1.InferenceService, group *v1beta1.RolloutGroup, record *v1beta1.CanaryStatus, phase v1beta1.RolloutPhase) bool {
	return record == nil && phase == v1beta1.RolloutPhaseRollingBack &&
		v1beta1.RolloutRunActive(isvc) && !groupRetargeted(isvc, group, rollout.PrimaryOf(group))
}

// A group without a record starts at its first step. The phase and traffic recover a negative step index.
func currentStepIndex(record *v1beta1.CanaryStatus, phase v1beta1.RolloutPhase, steps []v1beta1.RolloutGroupStep) int32 {
	if record == nil {
		return 0
	}
	return rollout.StepOf(record, phase, steps)
}

// An index at or beyond the number of steps releases the last stable instance.
func pastLastStep(step int32, stepCount int) bool {
	return int(step) >= stepCount
}

// Each caller can change its returned partition independently.
func zeroPartition() *int32 {
	zero := int32(0)
	return &zero
}

// StepPartition returns the current canary step's partition for a Component,
// the value the projector writes to the InferenceReplica's rollout-control
// spec.pacing.partition so the engine's partition hold stages the split. The
// Component's lifecycle is left untouched: it is the user's update strategy.
// nil when no canary is active for the Component. desiredReplicas is the
// Instance count the Component's replica is scaled to (DesiredReplicas), so
// the partition and the replica count it is stamped beside describe the same
// fleet.
func StepPartition(isvc *v1beta1.InferenceService, policies rollout.Policies, component v1beta1.ComponentType, desiredReplicas int32) *int32 {
	p, ok := EffectivePartition(isvc, policies, component, desiredReplicas)
	if !ok {
		return nil
	}
	return p
}

// UpdateStrategyOverride is the update strategy a Component's replica rolls
// under while its canary unit runs a disruptive force: RecreatePod with every
// Instance allowed down at once, so the Component's own surge or
// unavailability budget cannot pace the replacement. nil leaves the
// Component's own strategy. The 100% budget is the definition of the
// disruptive mode, not a tunable value.
func UpdateStrategyOverride(isvc *v1beta1.InferenceService, policies rollout.Policies, component v1beta1.ComponentType) *v1beta1.UpdateStrategy {
	g := rollout.CanaryGroupFor(isvc, policies, component)
	if g == nil || g.Canary == nil || !groupHasComponent(g, component) {
		return nil
	}
	if !disruptiveForceRunning(rollout.GroupCanaryStatusFor(isvc, policies, component)) {
		return nil
	}
	all := intstr.FromString("100%")
	return &v1beta1.UpdateStrategy{
		Type:          v1beta1.UpdateStrategyRecreatePod,
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: &all},
	}
}

// PartitionResolver is the rollout-control partition a canary projects for
// a Component, sized by the projector against the Instance count it stamps:
// the current step's hold under an effective plan, else the full plan-gate
// hold. nil when no canary governs the Component.
func PartitionResolver(isvc *v1beta1.InferenceService, policies rollout.Policies, component v1beta1.ComponentType) irprojector.PartitionResolver {
	if !Governs(isvc, policies, component) {
		return nil
	}
	return func(desiredReplicas int32) *int32 {
		if p := StepPartition(isvc, policies, component, desiredReplicas); p != nil {
			return p
		}
		return PlanGateHoldPartition(isvc, policies, component, desiredReplicas)
	}
}

// StableSideTarget is the ControllerRevision name of the revision a replica
// the projection creates for the Component comes up on while its unit keeps
// a stable side: under a standing rollback, the revision the operator rolled
// back to, which every Instance runs while the rejected revision stays the
// spec's; under a live step or a stop, the step's stable revision, because
// a fleet that has run no revision has no side of its own for the step's
// partition to hold it on. The service owns the revision, so it is there to
// come back to. Empty when no canary governs the Component, when its unit
// keeps no stable side (no record, the cutover's release, a stop for want
// of a stable revision), when the run left the member at its stable
// revision, or when no stable revision is recorded for the Component.
func StableSideTarget(isvc *v1beta1.InferenceService, policies rollout.Policies, component v1beta1.ComponentType) string {
	g := rollout.CanaryGroupFor(isvc, policies, component)
	if g == nil || g.Canary == nil || !groupHasComponent(g, component) {
		return ""
	}
	primary := rollout.PrimaryOf(g)
	cs := rollout.GroupCanaryStatusFor(isvc, policies, component)
	if cs == nil || !holdsStableSide(cs, isvc.Status.Components[primary].RolloutPhase, len(g.Canary.Steps)) {
		return ""
	}
	if cs.RolledBackRevisionHash == "" && !memberRetargeted(isvc, component) {
		return ""
	}
	stable := componentStableRevisionHash(isvc, component, primary)
	if stable == "" {
		return ""
	}
	return coordination.ControllerRevisionName(irprojector.RoleReplicaPrefix(isvc, component), component, stable)
}

// holdsStableSide reports whether the unit's state keeps a stable side: a
// standing rollback (RollingBack, RolledBack), a step short of the last
// that holds Instances on the stable revision (Staging, Serving, PreHold),
// or a stop that holds every Instance where it stands (Failed). The final
// step keeps none (its Staging and the drain, Draining): its share is the
// whole fleet, and a member rebuilt on the stable side there would break
// the unit's canary path and rest the other members' traffic on their one
// held Instance for two load rounds. A unit with no record, one whose
// cutover released the last held Instance (Done), and a stop for want of a
// stable revision keep none either.
func holdsStableSide(cs *v1beta1.CanaryStatus, phase v1beta1.RolloutPhase, steps int) bool {
	switch rollout.StateOf(cs, phase, steps) {
	case rollout.CanaryStateRollingBack, rollout.CanaryStateRolledBack,
		rollout.CanaryStateServing, rollout.CanaryStatePreHold:
		return true
	case rollout.CanaryStateStaging:
		return !finalStep(cs, steps)
	case rollout.CanaryStateFailed:
		return !stoppedWithoutStable(cs)
	}
	return false
}

// finalStep reports whether the record stands at its last step, whose
// share is the whole fleet but for the Instances a hold keeps back.
func finalStep(cs *v1beta1.CanaryStatus, steps int) bool {
	return steps > 0 && int(cs.CurrentStep) == steps-1
}

// Governs reports whether a canary governs the Component's partition: an
// effective canary group drives it (StepPartition), or a declared
// canary-kind spec group holds it while no plan is effective
// (PlanGateHoldPartition).
func Governs(isvc *v1beta1.InferenceService, policies rollout.Policies, component v1beta1.ComponentType) bool {
	if isvc == nil {
		return false
	}
	if rollout.CanaryGroupFor(isvc, policies, component) != nil {
		return true
	}
	return declaredCanaryMember(isvc, component)
}

// declaredCanaryMember reports whether the raw spec places the Component in
// a canary-kind group: an inline canary or a policyRef declaring canary.
func declaredCanaryMember(isvc *v1beta1.InferenceService, component v1beta1.ComponentType) bool {
	if isvc.Spec.Rollout == nil {
		return false
	}
	for i := range isvc.Spec.Rollout.Groups {
		g := &isvc.Spec.Rollout.Groups[i]
		if g.DeclaredProgression() == v1beta1.RolloutProgressionCanary && groupHasComponent(g, component) {
			return true
		}
	}
	return false
}

// groupHasComponent reports whether c is a member of the group.
func groupHasComponent(g *v1beta1.RolloutGroup, c v1beta1.ComponentType) bool {
	for _, gc := range g.Components {
		if gc == c {
			return true
		}
	}
	return false
}

// PlanGateHoldPartition returns a full-hold partition (every instance held
// on its current revision) for a Component that belongs to a canary-KIND
// spec group — an inline canary or a policyRef declaring canary — while NO
// effective canary plan is resolvable (a reference whose policy cannot be
// resolved). It is the projection-side twin of the update gates' plan hold:
// the projected spec stays DETERMINISTIC across the pre-open and parked
// states, so a transiently lost pin cannot flap the projected IR between a
// step partition and no partition (which churns the IR generation and
// starves every fresh-snapshot gate downstream). nil when a canary plan IS
// effective (StepPartition owns that) or the Component is not in a
// canary-kind group. desiredReplicas is the Instance count the Component's
// replica is scaled to: a hold at the declared minimum would release every
// Instance an autoscaler added above it.
func PlanGateHoldPartition(isvc *v1beta1.InferenceService, policies rollout.Policies, component v1beta1.ComponentType, desiredReplicas int32) *int32 {
	if rollout.CanaryGroupFor(isvc, policies, component) != nil || !declaredCanaryMember(isvc, component) {
		return nil
	}
	return &desiredReplicas
}
