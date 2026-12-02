package workload

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// executeUpdatePass runs the Update op for the Decision's selected
// Instances, throttled by the within-pass counters, the per-Component
// budget, and the coordination UpdateGate. The gate consult lives HERE,
// not in Plan: it reads live peer/self state, so it must run at the
// update pass's position — after earlier passes' effects (a restart
// completion, a finished scale-down) have landed — to observe the same
// state the pass pipeline showed it. stop=true means the pass consumed
// the reconcile (the caller returns res without running the full Create
// pass).
func executeUpdatePass(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, snapshot *ObservedSnapshot, selection *UpdateSelection, retryBlockWait time.Duration) (res ctrl.Result, stop bool, err error) {
	anyUpdating := false
	anyGated := false
	// First StartingFresh denial this pass (Budget or UpdateGate), for
	// RecordRolloutHold — one Component has one hold slot, so the first
	// denial found (selection order) wins, matching the gate stack's own
	// first-denial-wins precedence, except a Held answer (heldDenial).
	var firstDenial *types.RolloutHold
	// heldDenial is the pass's first denial under the Held gate: the
	// coordination gate's answer that the roll is held as a whole until a
	// corrected revision or an operator release. It is the Component's
	// hold whichever start was denied first: every start of this side
	// waits on it, and a budget wait whose slot frees only through a held
	// start has no way out of its own.
	var heldDenial *types.RolloutHold
	// anyUpdateRan tracks whether ANY Update call fired this pass,
	// including one that returned done=true: even a done Update mutates
	// the row. Create must not run on an ObservedState an Update just
	// mutated — its Ready-promote and its ordinal read would both act on
	// the pre-Update row — so the pass requeues instead and the next
	// reconcile reads fresh state.
	anyUpdateRan := false
	// admitted marks a fresh start the admission let through this pass.
	admitted := false
	admission := newUpdateAdmission(input, selection, target)
	if selection.Strategy != types.UpdateStrategySurgeThenDrain && selection.UnavailBudget != escalation.BudgetNoLimit {
		input.SurgeReplacementRouted = snapshot.surgeReplacementRouted
	}
	// A surge source leaves rotation only while the Instances already on
	// the target that do not serve it fit the unavailability budget; past
	// it every drain is held back and the hold says why.
	if hold := drainHold(selection, target); hold != nil {
		input.DrainGate = func([]string) (bool, types.RolloutHoldGate, string) {
			return false, hold.Gate, hold.Reason
		}
	}
	// The update ops report the holds they observe through the collector;
	// a caller that wired none still has the pass report them.
	if input.DrainHolds == nil {
		input.DrainHolds = &types.DrainHolds{}
	}
	// Same memoized cached read Plan selected from — the pods handed to
	// the Update op are the pods the selection read.
	updateByInstance, listErr := snapshot.CachedPods(ctx)
	if listErr != nil {
		return ctrl.Result{}, false, fmt.Errorf("workload.Reconcile: list pods for update pass (component=%s): %w", plan.Component, listErr)
	}
	for _, item := range selection.Items {
		if item.AdoptRevision {
			if backfillErr := workloadops.BackfillRunningRevision(ctx, input, item.Instance.Index, target.Name); backfillErr != nil {
				return ctrl.Result{}, false, fmt.Errorf("workload.Reconcile: detect update trigger (instance=%d): %w", item.Instance.Index, backfillErr)
			}
			continue
		}
		if item.CleanupOnly {
			// Cleanup starts no new instance. A leftover pod that still
			// serves traffic must pass the drain check before it leaves.
			done, cleanupErr := workloadops.CleanupWreckage(ctx, deps, input, plan, item.Instance, target, updateByInstance[item.Instance.Index])
			if cleanupErr != nil {
				return ctrl.Result{}, false, fmt.Errorf("workload.Reconcile: cleanup wreckage (instance=%d): %w", item.Instance.Index, cleanupErr)
			}
			if !done {
				anyUpdating = true
				anyUpdateRan = true
			}
			continue
		}
		// Only a fresh start is admitted; an Instance already in
		// Phase=Updating from a prior wake-up is anchored in the
		// selection's Prior* counts, and charging it again would hold the
		// in-flight pod forever.
		if item.StartingFresh {
			// Only starts in the open batch reach the usual plan and budget checks during a pause.
			if plan.Paused && (input.PauseGate == nil || !input.PauseGate()) {
				continue
			}
			allowed, denial := admission.admit(ctx, plan, item)
			if !allowed {
				anyGated = true
				if firstDenial == nil {
					firstDenial = denial
				}
				if heldDenial == nil && denial.Gate == types.RolloutHoldGateHeld {
					heldDenial = denial
				}
				// A stopped attempt (step Parked) names the wait its next
				// attempt stands behind; a denial here is that wait once the
				// retry schedule admits.
				if row := input.ObservedState.Instance(item.Instance.Index); row != nil && types.OperationParked(row.Operation) && row.Operation.Waiting != string(denial.Gate) {
					if _, err := status.ApplyStamp(ctx, input, item.Instance.Index, status.ParkedAttemptWaits(string(denial.Gate))); err != nil {
						return ctrl.Result{}, false, fmt.Errorf("workload.Reconcile: record the wait on the parked attempt (instance=%d): %w", item.Instance.Index, err)
					}
				}
				continue
			}
		}
		done, updateErr := admission.update(ctx, deps, input, plan, item, updateByInstance)
		if updateErr != nil {
			return ctrl.Result{}, false, fmt.Errorf("workload.Reconcile: update instance %d: %w", item.Instance.Index, updateErr)
		}
		anyUpdateRan = true
		if item.StartingFresh {
			admission.charge(item)
			admitted = true
		}
		if !done {
			anyUpdating = true
		}
	}
	if heldDenial != nil {
		firstDenial = heldDenial
	}
	// A start the target's RetryBlock denied at the trigger stage never
	// reached the admission above; the block is the denial it stands on,
	// cleared by progress on the same terms as any other.
	if firstDenial == nil && len(selection.RetryBlockDenied) > 0 {
		firstDenial = selection.RetryScheduleHold
	}
	// The Instances already on the target that do not serve it hold the
	// roll whether or not a start reached the admission: with nothing
	// admitted, the hold they stand behind is what the pass reports.
	if firstDenial == nil && !admitted {
		firstDenial = selection.StandingHold
	}
	if anyUpdateRan && len(selection.RolledNotServing) == 0 && firstDenial != admission.surgeWait {
		// Progress clears a hold unless a start still waits for a rolled
		// Instance or a surge to serve. Polling that Instance keeps it busy.
		firstDenial = nil
	}
	// A drain the gate held is progress held back, not an admission denial,
	// and so is a start the op did not make on a copy of the row older than
	// the row: either is reported even when another Instance moved this
	// pass.
	if hold := input.DrainHolds.First(); hold != nil {
		firstDenial = hold
	}
	if input.RecordRolloutHold != nil {
		// A nil denial clears an earlier hold, including when a pause skipped all candidate starts.
		input.RecordRolloutHold(firstDenial)
	}
	if anyUpdating {
		return types.PassRequeue(workloadops.UpdateRequeueInterval(input), retryBlockWait), true, nil
	}
	if anyGated {
		return types.PassRequeue(input.Requeue.Gate, retryBlockWait), true, nil
	}
	// All Updates that ran returned done=true (steady-state for those
	// instances). Requeue without running Create so the next pass
	// sees fresh ObservedState (see anyUpdateRan above). Immediate
	// requeue is already sooner than any retryBlockWait.
	if anyUpdateRan {
		return types.RequeueNow(), true, nil
	}
	return ctrl.Result{}, false, nil
}

// updateAdmission paces the fresh update starts of one pass. The plan
// gate is asked first and for every start: a roll executes a plan a run
// has recorded, and no outage of the Instance being replaced waives that.
// The two capacity layers a start then answers to are consulted in order,
// against the same numbers repairAdmission uses: the per-Component budget
// the strategy uses (surge or unavailability), then the cross-Component
// coordination gate. Starts already in flight from a prior wake-up are
// anchored in the selection's Prior* counts, and the Instances the roll
// already moved onto the target that do not serve it hold a slot of the
// same budget; the pass's own starts are charged here as they open, so
// every later consult in the pass projects against the post-this-pass
// shape rather than firing every Instance in one shot.
type updateAdmission struct {
	selection *UpdateSelection
	target    *appsv1.ControllerRevision
	// observed holds the rows the pass read; a start is consulted with the
	// revision its row runs now.
	observed              types.WorkloadObservedState
	gate                  types.UpdateGate
	recoverySurgeCapacity func() (bool, string)
	// planGate is the adapter's plan precondition; planAsked and planHold
	// keep its one answer per pass, since the recorded plan does not
	// change within one.
	planGate  func() (bool, types.RolloutHoldGate, string)
	planAsked bool
	planHold  *types.RolloutHold
	// surgeWait is the first local budget hold that counted a surge outage.
	// The pass can still report a higher-priority hold from another gate.
	surgeWait *types.RolloutHold

	inFlightSurge int32
	// unavailableStarts keeps each place this pass has spent, including a start
	// refused on an older copy. A live update on the same Instance uses that place.
	unavailableStarts map[int32]bool
	// replacedExtraSlots are the surge slots held by live extra pods that
	// a start admitted this pass replaces: that start is charged for the
	// slot, so the pods stop holding it against the starts after it.
	replacedExtraSlots int32
	// gateUnavail is the coordination gate's within-pass delta: fresh
	// starts that pull a SERVING pod from rotation. It diverges from
	// the count of unavailable starts on CoordGateExempt starts — a Failed zero-serving
	// Instance's recreate takes nothing additional offline, and its
	// outage is already inside the gate's serving-based count, so
	// charging it here would over-project every later consult in the
	// same pass. A start on an Instance Ready only inside the proven
	// window (UpdateItem.ServingUnproven) is not charged either: the gate
	// reads that Instance as down on its own, through the pass's one pod
	// list and through the row once the attempt is written on it, so a
	// charge would count it twice and a Component allowed two down would
	// open one start.
	gateUnavail int32
	// gateStarts identifies the instances covered by the surge or unavailability count.
	gateStarts []int32
}

func newUpdateAdmission(input types.ReconcileInput, selection *UpdateSelection, target *appsv1.ControllerRevision) *updateAdmission {
	return &updateAdmission{
		selection: selection, target: target, observed: input.ObservedState, gate: input.UpdateGate,
		planGate: input.PlanGate, recoverySurgeCapacity: input.RecoverySurgeCapacity,
		unavailableStarts: map[int32]bool{},
	}
}

func (a *updateAdmission) update(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, item UpdateItem, pods map[int32][]*corev1.Pod) (bool, error) {
	if a.selection.UnavailBudget != escalation.BudgetNoLimit && (input.ApplyInstanceMutations != nil || input.ApplyInstanceMutationsWithRetryBlock != nil) {
		return a.updateWithStopBudget(ctx, deps, input, plan, item, pods)
	}
	return workloadops.UpdateWithPods(ctx, deps, input, plan, item.Instance, a.target, input.DesiredSpec.PodSpec, pods[item.Instance.Index])
}

func (a *updateAdmission) updateWithStopBudget(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, item UpdateItem, pods map[int32][]*corev1.Pod) (bool, error) {
	var hold *types.RolloutHold
	var readErr error
	input.UpdateStartPrecondition = func(live types.InstanceMutationSnapshot) bool {
		hold, readErr = a.stopBudgetHold(ctx, deps, input, plan, item, live, pods)
		return readErr == nil && hold == nil
	}
	done, err := workloadops.UpdateWithPods(ctx, deps, input, plan, item.Instance, a.target, input.DesiredSpec.PodSpec, pods[item.Instance.Index])
	if readErr != nil {
		return false, readErr
	}
	if hold != nil && errors.Is(err, types.ErrStatusMutationPrecondition) {
		input.DrainHolds.Observe(*hold)
		return false, nil
	}
	return done, err
}

// Count each Instance once. The pass knows which pods are out of service, and
// the status write sees every open update, including starts the cache has missed.
func (a *updateAdmission) stopBudgetHold(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, item UpdateItem, live types.InstanceMutationSnapshot, pods map[int32][]*corev1.Pod) (*types.RolloutHold, error) {
	row := live.Instances[item.Instance.Index]
	rebuildingFailedCreate := a.rebuildOfANeverPromotedInstance(item) && row.Phase == types.InstancePhaseFailed && row.RunningRevision == ""
	if rebuildingFailedCreate || escalation.UnavailableUpdateInFlight(&row) {
		return nil, nil
	}
	countPeers, err := a.countPeerOutagesAtWrite(ctx, deps, input, plan, item, live)
	if err != nil {
		return nil, err
	}
	unavailable := maps.Clone(a.unavailableStarts)
	for _, idx := range a.selection.RolledNotServing {
		unavailable[idx] = true
	}
	if countPeers {
		for _, idx := range a.selection.NotServingOutsideRoll {
			unavailable[idx] = true
		}
	}
	for idx, peer := range live.Instances {
		if escalation.UnavailableUpdateInFlight(&peer) {
			unavailable[idx] = true
		}
	}
	if a.selection.PriorUnavailInFlight > 0 {
		a.countPodsAfterFinishedUpdates(input, plan, item, live, pods, unavailable, countPeers)
	}
	if countPeers {
		if err := a.countHeldFailures(ctx, deps, input, plan, item, live, unavailable); err != nil {
			return nil, err
		}
	}
	delete(unavailable, item.Instance.Index)
	used := int32(len(unavailable))
	if _, denied := escalation.BudgetDenies(a.selection.UnavailBudget, used, 0); !denied {
		return nil, nil
	}
	return &types.RolloutHold{
		Gate:   types.RolloutHoldGateBudget,
		Reason: fmt.Sprintf("Instance %d waits to update. Starting it would exceed maxUnavailable (%d in use, limit %d).", item.Instance.Index, used, a.selection.UnavailBudget),
		Target: a.target.Name,
	}, nil
}

// Updating an instance that is already out of service can help it recover.
// Before using that exception beside a held failure, check whether its pod serves again.
func (a *updateAdmission) countPeerOutagesAtWrite(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, item UpdateItem, live types.InstanceMutationSnapshot) (bool, error) {
	idx := item.Instance.Index
	if !a.selection.downOutsideRoll(idx) {
		return true, nil
	}
	partition := workloadops.EffectivePartition(input.DesiredSpec.Pacing, plan.UpdateStrategy.RollingUpdate)
	if partition == nil || *partition <= 0 {
		return false, nil
	}
	held := heldAtUpdateWrite(partition, plan, live, a.target.Name)
	for peer := range held {
		row := live.Instances[peer]
		if peer == idx || !workloadops.HeldInstanceMayBeRecovering(&row) {
			continue
		}
		down, err := a.instanceDownAtWrite(ctx, deps, input, plan, live, idx, held[idx])
		if err != nil {
			return false, fmt.Errorf("read pods for instance %d before updating it: %w", idx, err)
		}
		return !down, nil
	}
	return false, nil
}

// A stopped update can keep serving on its old pod. Before spending its place,
// check which pods still exist when the replica records the next start.
func (a *updateAdmission) countHeldFailures(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, item UpdateItem, live types.InstanceMutationSnapshot, unavailable map[int32]bool) error {
	partition := workloadops.EffectivePartition(input.DesiredSpec.Pacing, plan.UpdateStrategy.RollingUpdate)
	if partition == nil || *partition <= 0 {
		return nil
	}
	var held map[int32]bool
	for idx, row := range live.Instances {
		if idx == item.Instance.Index || unavailable[idx] || !workloadops.HeldInstanceMayBeRecovering(&row) {
			continue
		}
		if held == nil {
			held = heldAtUpdateWrite(partition, plan, live, a.target.Name)
		}
		if !held[idx] {
			continue
		}
		down, err := a.instanceDownAtWrite(ctx, deps, input, plan, live, idx, true)
		if err != nil {
			return fmt.Errorf("read pods for held instance %d: %w", idx, err)
		}
		if down {
			unavailable[idx] = true
		}
	}
	return nil
}

func (a *updateAdmission) instanceDownAtWrite(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, live types.InstanceMutationSnapshot, idx int32, held bool) (bool, error) {
	pods, err := query.LiveListPodsForInstance(ctx, deps.Reader(), input.Key.Namespace, input.Key.OwnerName, plan.Component, idx)
	if err != nil {
		return false, err
	}
	row := live.Instances[idx]
	down, _, _ := workloadops.InstanceNotServingOutsideRoll(&row, a.target.Name, pods, provenWindowSeconds(input, plan), input.Now(), held)
	return down, nil
}

// The planner charges an open update for its pods. If the live row has
// finished, check those same pods against the usual serving rules.
func (a *updateAdmission) countPodsAfterFinishedUpdates(input types.ReconcileInput, plan types.ComponentPlan, item UpdateItem, live types.InstanceMutationSnapshot, pods map[int32][]*corev1.Pod, unavailable map[int32]bool, countOutside bool) {
	partition := workloadops.EffectivePartition(input.DesiredSpec.Pacing, plan.UpdateStrategy.RollingUpdate)
	var held map[int32]bool
	window := provenWindowSeconds(input, plan)
	for i := range a.observed.InstanceStatuses {
		read := &a.observed.InstanceStatuses[i]
		if read.Index == item.Instance.Index || unavailable[read.Index] || !escalation.UnavailableUpdateInFlight(read) {
			continue
		}
		inst := plan.InstanceAt(read.Index)
		if inst == nil {
			continue
		}
		row := live.Instances[read.Index]
		set := pods[read.Index]
		// A failed update can join the partition between the cache read and this write.
		if countOutside && held == nil && partition != nil && *partition > 0 {
			held = heldAtUpdateWrite(partition, plan, live, a.target.Name)
		}
		down, _, _ := workloadops.InstanceNotServingOutsideRoll(&row, a.target.Name, set, window, input.Now(), held[read.Index])
		if (countOutside && down) || rolledPodsUsePlace(input, plan, a.target, *inst, &row, set, window) {
			unavailable[read.Index] = true
		}
	}
}

func heldAtUpdateWrite(partition *int32, plan types.ComponentPlan, live types.InstanceMutationSnapshot, target string) map[int32]bool {
	rows := make([]*types.InstanceStatus, 0, len(plan.Instances))
	for _, inst := range plan.Instances {
		if row, ok := live.Instances[inst.Index]; ok {
			rows = append(rows, &row)
		}
	}
	return query.PartitionHeldIndices(partition, rows, target)
}

func rolledPodsUsePlace(input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, inst types.InstancePlan, row *types.InstanceStatus, pods []*corev1.Pod, window int32) bool {
	desired := plan.TotalPodsFor(inst, target.Name)
	now, born := input.Now(), target.CreationTimestamp.Time
	down, _, _ := workloadops.RolledInstanceNotServing(row, target.Name, born, pods, desired, window, now)
	if !down {
		return false
	}
	outsideRoll, _ := workloadops.RolledInstanceDark(row, target.Name, born, pods, desired, window, input.StuckPodGrace, now)
	return !outsideRoll
}

// fromRevision is the ControllerRevision the candidate's row runs now, the
// cohort a fresh start takes it out of; empty when the row records none.
func (a *updateAdmission) fromRevision(item UpdateItem) string {
	if row := a.observed.Instance(item.Instance.Index); row != nil {
		return row.RunningRevision
	}
	return ""
}

// surgeStart reports whether item's start adds a pod beside the ones it
// replaces: the per-Component budget it answers to, surge or
// unavailability, follows the mechanism the start runs on, not the
// Component's strategy, since a surge strategy rebuilds an Instance that
// never ran a revision in place.
func (a *updateAdmission) surgeStart(item UpdateItem) bool {
	return a.mechanism(item) == types.UpdateStrategySurgeThenDrain
}

// rebuildOfANeverPromotedInstance reports whether item's start rebuilds
// in place an Instance that never ran a revision: its create failed, and
// the pod it left waiting on its image is what keeps the row out of the
// create pass. The start takes nothing out of service and adds no pod, so
// neither per-Component budget projects it; it is charged as in flight so
// the starts after it in the pass project against it. A promoted Instance
// whose set crashed is not one: its rebuild spends the unavailability
// budget like any drain-first start.
func (a *updateAdmission) rebuildOfANeverPromotedInstance(item UpdateItem) bool {
	row := a.observed.Instance(item.Instance.Index)
	return !a.surgeStart(item) && row != nil && row.RunningRevision == "" && row.Phase == types.InstancePhaseFailed
}

// admit reports whether item may start this pass. The per-Component
// budget and the coordination gate are independent capacities and both
// must allow; the first denial is returned as the hold that produced
// it, so the caller can report which layer is holding the Component.
// Both layers project (prior + this pass + 1) against their budget, the
// way the coordination group budget is projected. Which budget a start
// answers to follows the mechanism it runs on, and a rebuild in place of
// an Instance that never ran a revision is projected on neither.
func (a *updateAdmission) admit(ctx context.Context, plan types.ComponentPlan, item UpdateItem) (bool, *types.RolloutHold) {
	// The plan gate is asked for every start, the ones that skip the
	// capacity consult included: a start that takes nothing further out of
	// serving still rolls on the plan, and a plan no run has recorded
	// admits no roll.
	if hold := a.recordedPlanHold(); hold != nil {
		return false, hold
	}
	rolled := int32(len(a.selection.RolledHoldingSurge))
	switch {
	case a.rebuildOfANeverPromotedInstance(item):
		// Nothing to project: the start adds no pod and takes nothing out
		// of service. The charge below still counts it for the pass.
	case a.surgeStart(item):
		// An extra pod still listed holds a slot: a Terminating one inside
		// its grace, a live one until a start on its Instance evicts it.
		// The hold names them so the wait reads as the pods'.
		prior := a.selection.PriorSurgeInFlight + rolled + a.unreplacedExtraSlots(item)
		if projected, denied := escalation.BudgetDenies(a.selection.SurgeBudget, prior, a.inFlightSurge); denied {
			return false, &types.RolloutHold{
				Gate:   types.RolloutHoldGateBudget,
				Reason: fmt.Sprintf("per-Component surge budget %d exhausted (would become %d)%s%s", a.selection.SurgeBudget, projected, types.InstancesNotServingClause(a.selection.RolledHoldingSurge, a.target.Name, a.selection.RolledUnprovenReasons), a.extraPodClause()) + a.selection.surgeWaitAdvice(a.selection.RolledHoldingSurge),
				Target: a.target.Name,
			}
		}
		if item.CoordGateExempt && a.recoverySurgeCapacity != nil {
			if allowed, reason := a.recoverySurgeCapacity(); !allowed {
				return false, &types.RolloutHold{Gate: types.RolloutHoldGateBudget, Reason: reason, Target: a.target.Name}
			}
		}
	default:
		beside := a.downOutsideRollBeside(item)
		prior := a.selection.PriorUnavailInFlight + a.rolledBeside(item)
		hold := UnavailableStartHold(a.target.Name, a.selection.UnavailBudget, prior, int32(len(a.unavailableStarts)),
			a.selection.RolledNotServing, beside, a.selection.NotServingOutsideRollReasons, a.selection.RolledUnprovenReasons)
		if hold != nil {
			hold.Reason = a.selection.withRolledPodReports(hold.Reason)
			// A denial the partition's held attempts cause alone is
			// reported as their hold, which names the way out.
			if a.heldAttemptsHoldTheBudget(item, beside) {
				return false, a.selection.StandingHold
			}
			return false, a.unavailableHold(hold, beside)
		}
		if hold := a.rebuildRetryHold(item, prior+int32(len(beside))); hold != nil {
			return false, hold
		}
	}
	// An instance the group already counts as down can recover while its peers wait.
	// A surge on that instance needs the space checked above.
	if a.gate != nil && !item.CoordGateExempt {
		mechanism := a.mechanism(item)
		from := a.fromRevision(item)
		inFlight := a.inFlight()
		if allowed, gate, reason := a.gate(item.Instance.Index, from, mechanism, inFlight); !allowed {
			logf.FromContext(ctx).V(1).Info("update start denied by coordination gate",
				"component", plan.Component, "instance", item.Instance.Index, "from", from,
				"target", a.target.Name, "gate", gate, "reason", reason, "mechanism", mechanism,
				"inFlightSurge", inFlight.Surge, "gateUnavail", inFlight.Unavailable)
			return false, &types.RolloutHold{Gate: gate, Reason: reason, Target: a.target.Name}
		}
	}
	return true, nil
}

// inFlight is what the pass has opened so far for the coordination gate:
// the within-pass counters and the Instances they stand for.
func (a *updateAdmission) inFlight() types.InFlightStarts {
	return types.InFlightStarts{Surge: a.inFlightSurge, Unavailable: a.gateUnavail, Instances: a.gateStarts}
}

// When both starts already fit, each pass can start its own work. If only the
// replacement could take the due retry, let its status write claim it first.
func (a *updateAdmission) rebuildRetryHold(item UpdateItem, prior int32) *types.RolloutHold {
	rebuilds := a.selection.rebuildsWithDueRetry
	if len(rebuilds) == 0 || a.selection.downOutsideRoll(item.Instance.Index) {
		return nil
	}
	if _, denied := escalation.BudgetDenies(a.selection.UnavailBudget, prior+int32(len(rebuilds)), int32(len(a.unavailableStarts))); !denied {
		return nil
	}
	return &types.RolloutHold{
		Gate: types.RolloutHoldGateRetryBlock, Target: a.target.Name,
		Reason: fmt.Sprintf("Waiting for instance %d to start its replacement. Check its pods and retry status.", rebuilds[0]),
	}
}

// UnavailableStartHold explains a refused start. Instances down beside the roll
// spend one slot each in addition to earlier updates and the starts admitted this pass.
// An Instance the unproven map names reads as serving with its wait, never as down.
func UnavailableStartHold(target string, budget, prior, inFlight int32, rolled, beside []int32, reasons map[int32]string, unproven map[int32]string) *types.RolloutHold {
	projected, denied := escalation.BudgetDenies(budget, prior+int32(len(beside)), inFlight)
	if !denied {
		return nil
	}
	return &types.RolloutHold{
		Gate: types.RolloutHoldGateBudget, Target: target,
		Reason: fmt.Sprintf("per-Component unavailability budget %d exhausted (would become %d)%s%s", budget, projected,
			types.InstancesNotServingClause(rolled, target, unproven), instancesDownClause(beside, reasons)),
	}
}

// unavailableHold is the hold a refused start stands on. It remembers
// the first such hold that counted a surge outage, so the pass keeps
// reporting the wait instead of clearing it as progress.
func (a *updateAdmission) unavailableHold(hold *types.RolloutHold, beside []int32) *types.RolloutHold {
	if a.surgeWait == nil {
		for _, idx := range a.selection.SurgingNotServing {
			if slices.Contains(beside, idx) {
				a.surgeWait = hold
				break
			}
		}
	}
	return hold
}

// recordedPlanHold is the plan gate's answer for the pass: nil while a
// run has recorded the plan or no gate is wired, else the hold every
// fresh start stands behind.
func (a *updateAdmission) recordedPlanHold() *types.RolloutHold {
	if a.planGate == nil {
		return nil
	}
	if !a.planAsked {
		a.planAsked = true
		if allowed, gate, reason := a.planGate(); !allowed {
			a.planHold = &types.RolloutHold{Gate: gate, Reason: reason, Target: a.target.Name}
		}
	}
	return a.planHold
}

// mechanism is the strategy item's start runs on, which is what the
// coordination gate paces by: the Component's strategy, or RecreatePod
// when an in-place strategy resolves to a rebuild on this Instance. The
// gate waives its capacity checks for an in-place start only because the
// patch returns the same pod; a fallback recreate drains the pods first,
// like any other drain-first start, and is consulted as one.
func (a *updateAdmission) mechanism(item UpdateItem) types.UpdateStrategyType {
	if item.RecreateFallback {
		return types.UpdateStrategyRecreatePod
	}
	return a.selection.Strategy
}

// drainHold is the hold that keeps every surge source in rotation this
// pass: the Instances already on the target revision that do not serve
// it exceed the unavailability budget, so no further source may leave
// it. Nil under a non-surge strategy, an uncapped budget, or while those
// Instances fit the budget.
func drainHold(selection *UpdateSelection, target *appsv1.ControllerRevision) *types.RolloutHold {
	rolled := int32(len(selection.RolledNotServing))
	if selection.Strategy != types.UpdateStrategySurgeThenDrain || selection.UnavailBudget == escalation.BudgetNoLimit || rolled <= selection.UnavailBudget {
		return nil
	}
	return &types.RolloutHold{
		Gate:   types.RolloutHoldGateBudget,
		Reason: fmt.Sprintf("per-Component unavailability budget %d exhausted%s; no source leaves rotation", selection.UnavailBudget, types.InstancesNotServingClause(selection.RolledNotServing, target.Name, selection.RolledUnprovenReasons)),
		Target: target.Name,
	}
}

// retryScheduleHold is the hold the target's RetryBlock stands for when
// it denies a fresh start this pass: the Held gate for a block in the
// Held state, the RetryBlock gate for an attempt already in flight (the
// schedule admits one at a time) or a Backoff not yet due. Nil when the
// target carries no block in a denying state, by the trigger gate's own
// reading (workloadops.RetryBlockDenyingFreshStart), unless Instances
// already on the target crashed after promotion (crashedNotServing): the
// block counts their crash and its attempt is their rebuild, so while
// that attempt is due or under way (workloadops.RetryBlockOfCrashedAttempt)
// the retry schedule stays the hold the roll stands behind, through the
// rebuild and while the rebuilt set proves itself. Plan computes it once
// per pass: the update pass reports it for a start the trigger denied,
// and the idle reading yields to it. The wording is the status layer's
// own reading of the block, with the Instances the roll waits on named
// and the Instances whose crashed set the next attempt rebuilds
// (retryRebuilds), so the operator reads one account whichever layer
// reports it and a reader pacing on the block's nextRetryAt knows every
// rebuild the attempt admits. A Held hold that names a proving Instance
// also names how to resume, since its countdown alone releases nothing.
func retryScheduleHold(input types.ReconcileInput, target *appsv1.ControllerRevision, rolledNotServing, crashedNotServing, retryRebuilds []int32, rolledUnproven map[int32]string) *types.RolloutHold {
	b := workloadops.RetryBlockDenyingFreshStart(input, target)
	attemptOfCrashed := false
	if b == nil && len(crashedNotServing) > 0 {
		b, attemptOfCrashed = workloadops.RetryBlockOfCrashedAttempt(input, target), true
	}
	if b == nil {
		return nil
	}
	gate, state := types.RolloutHoldGateRetryBlock, ""
	switch b.State {
	case types.RetryBlockHeld:
		gate, state = types.RolloutHoldGateHeld, "held"
	case types.RetryBlockRetryInProgress:
		state = "retrying one attempt at a time"
	case types.RetryBlockBackoff:
		state = "in backoff"
		if attemptOfCrashed {
			state = "retrying one attempt at a time"
		}
	default:
		return nil
	}
	reason := fmt.Sprintf("update to %s %s after %d failed attempt(s): %s%s%s", b.TargetRevision, state, b.AttemptsStarted, b.Reason,
		types.InstancesNotServingClause(rolledNotServing, target.Name, rolledUnproven), retryRebuildsClause(retryRebuilds))
	if gate == types.RolloutHoldGateHeld && anyProvingClause(rolledNotServing, rolledUnproven) {
		reason += fmt.Sprintf("; publish a corrected revision, or fix the cause and set annotation %s=%s to release the hold",
			constants.ReleaseHeldRevisionAnnotationKey, b.TargetRevision)
	}
	return &types.RolloutHold{
		Gate:   gate,
		Reason: reason,
		Target: target.Name,
	}
}

// anyProvingClause reports whether the hold names a rolled Instance as
// serving but not yet proven: the clause carries a countdown, so a Held
// hold names how to resume beside it.
func anyProvingClause(rolled []int32, unproven map[int32]string) bool {
	for _, idx := range rolled {
		if unproven[idx] != "" {
			return true
		}
	}
	return false
}

// standingHold is the hold the roll stands behind on account of the
// Instances already on the target that do not serve it (UpdateSelection.
// StandingHold), read as the update pass would report it with nothing
// admitted: the retry schedule's when the target's block denies a fresh
// start or counts their crash, which already names them; under
// SurgeThenDrain the drain hold's when they exceed the unavailability
// budget and no source may leave rotation; else the budget the strategy
// uses, projected as the admission projects a start, when those
// Instances and the starts in flight leave it no room. It stands only
// while one of them crashed after promotion, and the budget's only while
// one of those is out of rotation: a crashed set back in rotation is
// unproven, not down, and the window it has yet to hold Ready for paces
// a further start at the admission, which reports its own denial. With
// no crashed Instance on the target, it is the hold on the Instances the
// partition holds whose failed replacement the roll still wants
// (heldAttemptHold). Nil otherwise, or when a further start would still
// be admitted: the roll is then moving or complete, and holds nothing.
func standingHold(selection *UpdateSelection, target *appsv1.ControllerRevision, partition *int32) *types.RolloutHold {
	if len(selection.CrashedNotServing) == 0 {
		return heldAttemptHold(selection.HeldFailedAttempts, target, partition)
	}
	if selection.RetryScheduleHold != nil {
		return selection.RetryScheduleHold
	}
	if len(selection.CrashedOutOfRotation) == 0 {
		return nil
	}
	if hold := drainHold(selection, target); hold != nil {
		return hold
	}
	rolled := int32(len(selection.RolledNotServing))
	budgetName, budget, prior := "unavailability", selection.UnavailBudget, selection.PriorUnavailInFlight+rolled+int32(len(selection.NotServingOutsideRoll))
	downBeside := instancesDownClause(selection.NotServingOutsideRoll, selection.NotServingOutsideRollReasons)
	charged := selection.RolledNotServing
	if selection.Strategy == types.UpdateStrategySurgeThenDrain {
		budgetName, budget, prior = "surge", selection.SurgeBudget, selection.PriorSurgeInFlight+int32(len(selection.RolledHoldingSurge))+selection.ExtraPodSurge.Slots
		downBeside = ""
		charged = selection.RolledHoldingSurge
	}
	if _, denied := escalation.BudgetDenies(budget, prior, 0); !denied {
		return nil
	}
	return &types.RolloutHold{
		Gate:   types.RolloutHoldGateBudget,
		Reason: fmt.Sprintf("per-Component %s budget %d exhausted%s", budgetName, budget, selection.rolledNotServingClause(charged, target.Name, downBeside)),
		Target: target.Name,
	}
}

// heldAttemptHold is the hold on the Instances the partition holds whose
// failed replacement toward the target still stands (HeldFailedAttempts):
// the retry is a start on the Instance, which the partition refuses, so the
// hold names the Instances and the two exits. It is reported under the
// RetryBlock gate, the gate of a retry that waits. Nil when the partition
// holds no such Instance.
func heldAttemptHold(indices []int32, target *appsv1.ControllerRevision, partition *int32) *types.RolloutHold {
	if len(indices) == 0 || target == nil || partition == nil {
		return nil
	}
	noun, list := types.InstanceNoun(indices)
	return &types.RolloutHold{
		Gate: types.RolloutHoldGateRetryBlock,
		Reason: fmt.Sprintf("update to %s waits on %s %s, which the partition of %d holds with a failed replacement toward it; lower the partition to retry it, or push another revision to remove the failed pod",
			target.Name, noun, list, *partition),
		Target: target.Name,
	}
}

// retryRebuildsClause names, for a retry-schedule denial, the Instances
// whose crashed set the next attempt rebuilds when it opens, one rebuild
// per Instance named; empty when the attempt rebuilds none.
func retryRebuildsClause(rebuilds []int32) string {
	if len(rebuilds) == 0 {
		return ""
	}
	noun, indices := types.InstanceNoun(rebuilds)
	return fmt.Sprintf("; the attempt rebuilds %s %s", noun, indices)
}

// rolledBeside is what the Instances already on the target that do not
// serve it hold against the unavailability budget when item is consulted
// for a drain-first start: every one the selection listed, less item's
// own Instance when it is one. That start replaces the set whose outage
// holds the slot, so it is charged as any start and no further; charging
// both would deny the rebuild of the one Instance the budget already
// allows down.
func (a *updateAdmission) rolledBeside(item UpdateItem) int32 {
	rolled := int32(len(a.selection.RolledNotServing))
	if a.selection.rolledNotServing(item.Instance.Index) {
		rolled--
	}
	return rolled
}

// The partition explains the wait when failed replacements alone use every available place.
// A zero budget prevents a start even after every instance can serve.
func (a *updateAdmission) heldAttemptsHoldTheBudget(item UpdateItem, beside []int32) bool {
	if a.selection.UnavailBudget == 0 || len(beside) == 0 || a.selection.PriorUnavailInFlight > 0 || len(a.unavailableStarts) > 0 ||
		a.rolledBeside(item) > 0 || len(a.selection.CrashedNotServing) > 0 || a.selection.StandingHold == nil ||
		a.selection.StandingHold.Gate != types.RolloutHoldGateRetryBlock {
		return false
	}
	held := make(map[int32]struct{}, len(a.selection.HeldFailedAttempts))
	for _, idx := range a.selection.HeldFailedAttempts {
		held[idx] = struct{}{}
	}
	for _, idx := range beside {
		if _, ok := held[idx]; !ok {
			return false
		}
	}
	return true
}

// downOutsideRollBeside lists the Instances down outside the roll that hold
// a slot against the unavailability budget when item is consulted, in plan
// order: every one the selection listed, less the ones starts admitted this
// pass replace, and none of them when item's own Instance is one: that
// start takes over the slot its outage holds, so it is charged as any
// start and no further.
func (a *updateAdmission) downOutsideRollBeside(item UpdateItem) []int32 {
	if a.selection.downOutsideRoll(item.Instance.Index) {
		return nil
	}
	var beside []int32
	for _, idx := range a.selection.NotServingOutsideRoll {
		if !a.unavailableStarts[idx] {
			beside = append(beside, idx)
		}
	}
	return beside
}

// The node controller can clear Ready without writing a reason. Include the pod's report
// and explain how a wait for a stopped node ends even when that report has no message.
func (s *UpdateSelection) rolledNotServingClause(charged []int32, revision, downBeside string) string {
	return s.withRolledPodReports(types.InstancesNotServingClause(charged, revision, s.RolledUnprovenReasons)+downBeside) + s.surgeWaitAdvice(charged)
}

// The deleting instance can disappear while another update still needs the extra space.
func (s *UpdateSelection) surgeWaitAdvice(charged []int32) string {
	if len(charged) == len(s.RolledNotServing) {
		return ""
	}
	return ". Wait for room for another replacement. If the wait continues, check this component's updates and extra pods."
}

func (s *UpdateSelection) withRolledPodReports(clause string) string {
	if s.Strategy != types.UpdateStrategySurgeThenDrain && len(s.RolledPodReports) > 0 {
		clause += ". " + strings.TrimSuffix(strings.Join(s.RolledPodReports, ", "), ".") +
			". If a node stopped reporting, OME waits until it reports again, the pod is removed, or the force-delete policy frees it."
	}
	return clause
}

// instancesDownClause names the Instances down beside the roll that a hold
// counts, each with why, in the order given: "; Instance 0 not serving (pod
// X restarted since Ready, Ready again for less than the 30s window (25s
// left)); Instance 4 not serving (the Instance has no pod set yet)". Empty
// when the hold counts none.
func instancesDownClause(indices []int32, reasons map[int32]string) string {
	if len(indices) == 0 {
		return ""
	}
	parts := make([]string, 0, len(indices))
	for _, idx := range indices {
		if why := reasons[idx]; why != "" {
			parts = append(parts, fmt.Sprintf("Instance %d not serving (%s)", idx, why))
			continue
		}
		parts = append(parts, fmt.Sprintf("Instance %d not serving", idx))
	}
	return "; " + strings.Join(parts, "; ")
}

// unreplacedExtraSlots is what the Component's extra pods hold against
// the surge budget when item is consulted. A start on an Instance with no
// live extra pod answers for every slot counted, less the ones starts
// admitted this pass already replace. A start on an Instance whose live
// extra pods hold slots evicts them before it creates anything, so it
// adds no pod: it answers for the Terminating pods alone, which free on
// their own. The other Instances' live extra pods free only through a
// start on their own Instance, so charging them here would deny every
// start that can free one once the budget is below their number.
func (a *updateAdmission) unreplacedExtraSlots(item UpdateItem) int32 {
	extra := a.selection.ExtraPodSurge
	if extra.LiveSlotsByInstance[item.Instance.Index] > 0 {
		return extra.TerminatingSlots()
	}
	return extra.Slots - a.replacedExtraSlots
}

// extraPodClause names, for a surge denial, the extra pods still counted
// against the budget; empty when none are.
func (a *updateAdmission) extraPodClause() string {
	var clauses []string
	switch terminating := a.selection.ExtraPodSurge.Terminating; len(terminating) {
	case 0:
	case 1:
		clauses = append(clauses, fmt.Sprintf("Terminating pod %s still counts against the surge budget until its deletion grace elapses", terminating[0]))
	default:
		clauses = append(clauses, fmt.Sprintf("Terminating pods %s still count against the surge budget until their deletion grace elapses", strings.Join(terminating, ", ")))
	}
	switch live := a.selection.ExtraPodSurge.Live; len(live) {
	case 0:
	case 1:
		clauses = append(clauses, fmt.Sprintf("extra pod %s holds a surge slot until a start on its Instance replaces it", live[0]))
	default:
		clauses = append(clauses, fmt.Sprintf("extra pods %s hold surge slots until a start on their Instance replaces them", strings.Join(live, ", ")))
	}
	if len(clauses) == 0 {
		return ""
	}
	return "; " + strings.Join(clauses, "; ")
}

// charge records each fresh start for the next decision. A surge takes over any
// slots its own extra pods already occupy. An exempt rebuild leaves its outage on the live row.
func (a *updateAdmission) charge(item UpdateItem) {
	if a.surgeStart(item) {
		a.inFlightSurge++
		a.gateStarts = append(a.gateStarts, item.Instance.Index)
		a.replacedExtraSlots += a.selection.ExtraPodSurge.LiveSlotsByInstance[item.Instance.Index]
		return
	}
	a.unavailableStarts[item.Instance.Index] = true
	if !item.CoordGateExempt {
		a.gateUnavail++
		a.gateStarts = append(a.gateStarts, item.Instance.Index)
	}
}
