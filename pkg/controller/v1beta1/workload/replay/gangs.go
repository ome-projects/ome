package replay

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	workloadgang "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/gang"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// podGroupFinalizer holds a deleted PodGroup as a Terminating object, the
// way the pod finalizer holds a deleted pod: the gang's Terminating state
// is a real reading the engine acts on, and a group that vanished on the
// delete call could never produce it.
const podGroupFinalizer = "replay.workload.ome.io/podgroup-lifecycle"

// reconcileGangs is the PodGroup pass that runs ahead of the dispatcher:
// it observes the owner's PodGroups once, announces the group of every
// multi-pod Instance in the plan before any member is created, records
// what each group says into input.Gangs, and wires the inline surge
// prerequisite the gang-surge op reaches back through. An index a
// terminal owner finalizes itself is skipped, as the adapter skips it, so
// a retiring marker's group is neither re-created nor judged. A
// single-pod Component has no gangs and the whole pass is inert.
func (d *driver) reconcileGangs(ctx context.Context, deps *types.Deps, input types.ReconcileInput, plan *types.ComponentPlan) error {
	if !d.spec.GangScheduling && !input.DesiredSpec.MultiPod {
		return nil
	}
	state := workloadgang.PodGroupReconcileState{TerminalOwned: inferencereplica.TerminalFinalizationOwned(input.ObservedState)}
	if d.spec.GangScheduling {
		inventory, err := workloadgang.ObservePodGroups(ctx, d.cli, d.owner)
		if err != nil {
			return fmt.Errorf("replay: observe podgroups: %w", err)
		}
		state.Inventory = inventory
	} else {
		// Scenarios that enable PodGroups record their availability condition.
		input.WriteAggregateCondition = func(context.Context, metav1.Condition) error { return nil }
	}
	deps.EnsureGangPodGroup = workloadgang.EnsureSurgePodGroupWithState(*deps, state)
	effective, err := workloadgang.EnsurePodGroupsWithState(ctx, *deps, input, *plan, state)
	if err != nil {
		return fmt.Errorf("replay: ensure podgroups: %w", err)
	}
	plan.InstanceTopologyKeys = effective
	return nil
}

// podGroupName resolves the deterministic PodGroup name of one Instance,
// exactly as the engine composes it.
func (d *driver) podGroupName(index int32) string {
	return query.PodGroupName(d.opts.OwnerName, d.opts.Component, index)
}

// applyPodGroup is the gang.podGroup family: what an Instance's PodGroup
// says about its gang, written onto the object so the classification the
// engine reads is the one it derives itself.
func applyPodGroup(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.Instance == nil {
		return "", fmt.Errorf("replay: gang.podGroup needs the Instance index its group belongs to")
	}
	name := d.podGroupName(*ev.Args.Instance)
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: name}
	group := &schedulingv1alpha1.PodGroup{}
	if err := d.cli.Get(ctx, key, group); err != nil {
		return "", fmt.Errorf("replay: get podgroup %s: %w", name, err)
	}
	state, known := podGroupStates[ev.Variant]
	if !known {
		return "", fmt.Errorf("replay: gang.podGroup[%s]: the driver writes only the group states the engine classifies "+
			"(Terminating, Deleted, OwnershipConflict, PhaseFailed); a placement verdict reaches the Instance on its member pods", ev.Variant)
	}
	detail := "podGroup=" + name + state.scheduleTimeoutDetail(group)
	if err := d.staging(func() error { return state.write(ctx, d, group) }); err != nil {
		return "", fmt.Errorf("replay: %s podgroup %s: %w", state.errorVerb, name, err)
	}
	return detail + " state=" + ev.Variant, nil
}

type podGroupState struct {
	write               func(context.Context, *driver, *schedulingv1alpha1.PodGroup) error
	errorVerb           string
	showScheduleTimeout bool
}

var podGroupStates = map[string]podGroupState{
	"Terminating":       {write: terminatePodGroup, errorVerb: "terminate"},
	"Deleted":           {write: deletePodGroup, errorVerb: "delete"},
	"OwnershipConflict": {write: reassignPodGroup, errorVerb: "reassign"},
	"PhaseFailed":       {write: failPodGroup, errorVerb: "fail", showScheduleTimeout: true},
}

func (state podGroupState) scheduleTimeoutDetail(group *schedulingv1alpha1.PodGroup) string {
	seconds := group.Spec.ScheduleTimeoutSeconds
	if !state.showScheduleTimeout || seconds == nil {
		return ""
	}
	return " scheduleTimeout=" + (time.Duration(*seconds) * time.Second).String()
}

// The finalizer keeps the group visible while the controller waits for deletion.
func terminatePodGroup(requestContext context.Context, replay *driver, group *schedulingv1alpha1.PodGroup) error {
	group.Finalizers = append(group.Finalizers, podGroupFinalizer)
	if failure := replay.cli.Update(requestContext, group); failure != nil {
		return failure
	}
	return replay.cli.Delete(requestContext, group)
}

func deletePodGroup(requestContext context.Context, replay *driver, group *schedulingv1alpha1.PodGroup) error {
	return replay.cli.Delete(requestContext, group)
}

func reassignPodGroup(requestContext context.Context, replay *driver, group *schedulingv1alpha1.PodGroup) error {
	group.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "apps/v1",
		Kind:       "StatefulSet",
		Name:       "other-owner",
		UID:        "other-owner-uid",
		Controller: boolPtr(true),
	}}
	return replay.cli.Update(requestContext, group)
}

// The fake API server accepts PodGroup status through a whole-object update.
func failPodGroup(requestContext context.Context, replay *driver, group *schedulingv1alpha1.PodGroup) error {
	group.Status.Phase = schedulingv1alpha1.PodGroupFailed
	group.Status.Failed = group.Spec.MinMember
	return replay.cli.Update(requestContext, group)
}
