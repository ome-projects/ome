// Workload-side per-Component dispatcher. Reconcile is the single entry
// point the ISVC OMENative dispatcher and the InferenceReplica
// controller call into; it drives one logical workload (one Component
// of one owner) through the Create / Update / Restart / Migrate /
// scale-down pipelines by way of the workload/ops state machines.
//
// What this dispatcher does NOT own (the caller runs these around
// Reconcile):
//   - PodMonitor — handled by the top-level podmonitor reconciler.
//   - ensureRevisionWithCollisionRetry — ISVC-shape collision-counter
//     bookkeeping; the caller computes the target ControllerRevision
//     and passes it in.
//   - AggregateAndWriteStatus — ISVC-shape counters + top-level
//     EngineReady / DecoderReady / RouterReady condition.
//   - service.ReconcileHeadlessService — invoked by the caller before
//     Reconcile so both the ISVC adapter and the IR adapter can share
//     the Service renderer.
//
// Cross-Component coordination gates reach the dispatcher via the
// UpdateGate callback on ReconcileInput; the workload package itself
// never imports `inferenceservice/reconcilers/omenative/coordination/`.
package workload

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/holds"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Reconcile drives one workload (one Component of one owner) toward its
// desired state. The caller constructs a fully populated ReconcileInput
// + Deps + plan + target and calls Reconcile once per per-Component
// reconcile pass.
//
// Shape: observe → plan → execute. One ObservedSnapshot is built up
// front; Plan (plan_decision.go) evaluates every pass trigger against
// it and produces the Decision; Execute applies the Decision through
// the workload/ops state machines and runs the escalation pass.
//
// Execute runs the force-delete sweep, the hold pass, then the op
// actions in the order executeActions numbers them (scale-down, demotion,
// migration expiry, restart, migration, update, create), then escalation.
// Which pass may advance a row is the ownership table's answer, never the
// order's.
//
// target may be nil when DesiredSpec.PodSpec is nil (MinReplicas=0).
// Restart / Update passes short-circuit on nil target; Create returns
// immediately.
func Reconcile(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision) (ctrl.Result, error) {
	return RetryContendedDrain(ReconcileOperations(ctx, deps, input, plan, target))
}

// ReconcileOperations returns the operation's error so a caller can defer cleanup when a drain write fails.
func ReconcileOperations(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision) (ctrl.Result, error) {
	if deps.Client == nil {
		return ctrl.Result{}, fmt.Errorf("workload.Reconcile: nil client (component=%s)", plan.Component)
	}
	// One row index per pass: every copy of the input the pass hands down
	// shares it, so a row lookup costs the same at 4,000 Instances as at 4.
	input.ObservedState.IndexRows()
	// One pacing sink per pass. The op state machines report progress as
	// (done, error) and a throttled write is neither, so the server's
	// suggested delay is deposited here and is the least requeue delay below.
	if target != nil {
		input.RevisionBorn = target.CreationTimestamp.Time
	}
	if input.Pacing == nil {
		input.Pacing = &types.APIPacing{}
	}
	// One promote-window sink per pass, for the same reason: a pod crossing
	// its minReadySeconds window raises no watch event, so a promote waiting
	// on it deposits the remainder here and wakes the pass below.
	if input.PromoteWindow == nil {
		input.PromoteWindow = &types.PromoteWindow{}
	}
	// One owed-wake sink per pass, for the same reason: an operator
	// supplying a missing configuration key, or a stuck-pod grace ending,
	// raises no watch event, so a pass waiting on either deposits its
	// wake-up here.
	if input.PassWake == nil {
		input.PassWake = &types.PassWake{}
	}
	// One record of the pods the force-delete sweep removed, so the
	// operation passes reading the same observation delete none of them
	// a second time.
	if input.Swept == nil {
		input.Swept = &types.SweptPods{}
	}
	// One held set per pass: the Instances the roll's partition keeps on
	// the revision they run, read once against the roll target by the
	// first of the restart selection, the update selection and the create
	// pass to ask, and taken as read by the others.
	if input.Held == nil {
		input.Held = &types.HeldInstances{}
	}

	// Teardown: the owner is being deleted, so every observed Instance is
	// a scale-down extra and nothing else runs. The caller owns completion
	// detection and finalizer decisions.
	if input.Teardown {
		return reconcileTeardown(ctx, deps, input, plan)
	}

	// Single observation for this reconcile: pod reads are lazy + memoized
	// per source (live for destructive planning, cached otherwise), so each
	// source is Listed at most once and only when a pass needs it.
	snapshot := NewObservedSnapshot(deps, input, plan.Component, input.ObservedState.InstanceStatuses)

	decision, err := Plan(ctx, input, plan, target, snapshot)
	if err != nil {
		return ctrl.Result{}, err
	}
	res, err := Execute(ctx, deps, input, plan, target, snapshot, decision)
	res = input.PassWake.Result(types.EarliestWake(res, input.PromoteWindow.Pending()))
	return types.NoSoonerThan(res, input.Pacing.Pending()), err
}

// RetryContendedDrain queues another pass when competing writes prevented the drain and every other operation succeeded.
func RetryContendedDrain(result ctrl.Result, err error) (ctrl.Result, error) {
	if podreadiness.OnlyDrainConflicts(err) {
		return types.RequeueNow(), nil
	}
	return result, err
}

// Execute applies the Decision: the removal of the pods the observation
// read as bound to a Node that no longer exists, the force-delete sweep
// over every Terminating pod of the Component, the shorter grace for the
// pods of a gang whose leader has gone, the hold pass, then the
// op-pass action loop, then the end-of-pass bookkeeping
// (endOfPassBookkeeping). A scale-down status commit is a pass boundary
// because it invalidates the plan. While an admitted wave is polling,
// escalation still runs for retained Instances but excludes every
// scale-down extra; a leaving Instance the wave has not admitted must
// receive no lifecycle mutation before admission. Other operation
// requeues keep the escalation running, so a surge or gang past its
// deadline can fail while its operation keeps polling. Teardown never
// reaches Execute.
//
// An errored op pass does NOT suspend that bookkeeping. Both end-of-pass
// steps are per-Instance and re-derive their own reading from the
// snapshot, so one Instance's failed operation — a rejected write, a
// throttled apiserver — would otherwise freeze every other Instance's
// deadline clock and leak the RetryBlocks of replaced targets for as long
// as the failure persists. The op error is the pass's primary failure: it
// is reported first and an end-of-pass error is appended to it, never
// substituted for it.
func Execute(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, snapshot *ObservedSnapshot, decision Decision) (ctrl.Result, error) {
	// The decision layer grouped the rows by owner once; every pass below
	// reads its own list out of that one answer. The rows are indexed for
	// the same reason, for a caller that enters here directly.
	input.ObservedState.IndexRows()
	input.Owned = &decision.Owned
	input.RetryHolds = make(map[string]int32)
	// One allocator of surge indexes per pass: every surge the pass opens
	// takes the next free index from one reading of the rows.
	input.SurgeIndexes = types.NewSurgeIndexAllocator(input.ObservedState.InstanceStatuses)
	if input.Held == nil {
		input.Held = &types.HeldInstances{}
	}
	// The pods bound to a Node that no longer exists go first: the plan
	// was decided without them, so their objects must be gone before any
	// verb reuses a name. A failed removal ends the pass here, and the
	// backoff supplies another reading.
	freed, err := freePodsOnMissingNodes(ctx, deps, input, plan, snapshot, snapshot.CachedPods)
	if err != nil {
		return ctrl.Result{}, err
	}
	// The force-delete sweep runs ahead of every pass, over every
	// Terminating pod of the Component: a drained pod no operation waits
	// on has no verb pass to re-read it, and the node under it raises no
	// event. The hold pass reads the same memoized list and
	// asks the sweep's own question, so a pod freed here is not held. A
	// sweep error neither suspends the verb passes nor outranks their
	// error; it is appended, and the pass fails on it so the backoff
	// supplies another reading.
	sweepAt, sweepErr := sweepStuckTerminatingPods(ctx, deps, input, plan, snapshot.CachedPods)
	// The pods of a multi-pod Instance left terminating after their leader
	// pod has gone take the configured shorter grace next, from the same
	// memoized list and under the sweep's error rule.
	graceErr := shortenGraceAfterLeaderGone(ctx, deps, input, plan, snapshot.CachedPods)
	res, err := executeDecision(ctx, deps, input, plan, target, snapshot, decision)
	if sweepErr != nil {
		err = errors.Join(err, sweepErr)
	}
	if graceErr != nil {
		err = errors.Join(err, graceErr)
	}
	return wakeForPolicyBoundary(requeueAfterFreedPods(res, freed), input.Now(), sweepAt), err
}

// freePodsOnMissingNodes removes the pods the snapshot's views read as
// bound to a Node the cluster no longer holds, after taking the named
// view so a pass that listed nothing yet still reads them. A view that
// cannot be read frees nothing here; the passes that read it report the
// failure, and this step never adds a reading of its own. Reports how
// many pods it removed.
func freePodsOnMissingNodes(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, snapshot *ObservedSnapshot, view func(context.Context) (map[int32][]*corev1.Pod, error)) (int, error) {
	if _, err := view(ctx); err != nil {
		return 0, nil
	}
	gone := snapshot.GonePods()
	if len(gone) == 0 {
		return 0, nil
	}
	if err := workloadops.FreePodsOnMissingNodes(ctx, deps, input, gone); err != nil {
		return 0, fmt.Errorf("workload.Reconcile: missing-node sweep (component=%s): %w", plan.Component, err)
	}
	return len(gone), nil
}

// requeueAfterFreedPods asks for the controller's backoff when the pass
// removed pods and had no requeue of its own: the verbs that list the
// cache themselves may have read the objects still present this pass,
// and the next pass finds the names free.
func requeueAfterFreedPods(res ctrl.Result, freed int) ctrl.Result {
	if freed == 0 || res.Requeue || res.RequeueAfter > 0 { //nolint:staticcheck // the bare backoff has no non-deprecated spelling
		return res
	}
	return types.RequeueNow()
}

// executeDecision is Execute past the sweep: the hold pass, the action
// loop and the end-of-pass bookkeeping.
func executeDecision(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, snapshot *ObservedSnapshot, decision Decision) (ctrl.Result, error) {
	// Holds first, for every row, before any verb pass: a token is
	// written as soon as its condition is observed. What the owner does
	// about it — abandon the step now or finish to its boundary — is the
	// ownership table's answer, not the hold pass's.
	//
	// An errored hold pass does not suspend the verb passes, for the same
	// reason an errored op pass does not suspend the bookkeeping below:
	// every row derives its own holds, so one row's failed read must not
	// freeze another row's operation. The op error stays the pass's
	// primary failure and is reported first.
	heldRows, holdErr := runHoldPass(ctx, deps, input, plan, snapshot, scaleDownExtras(decision))
	res, endsPass, err := executeActions(ctx, deps, input, plan, target, snapshot, decision)
	if holdErr != nil {
		err = errors.Join(err, holdErr)
	}
	// A scale-down status commit is a pass boundary: it invalidates the
	// plan, so nothing that reads the plan runs after it.
	if endsPass {
		return res, err
	}
	endOfPass := endOfPassBookkeeping(ctx, deps, input, plan, target, snapshot, decision, heldRows)
	if endOfPass == nil {
		return res, err
	}
	if err == nil {
		return ctrl.Result{}, endOfPass
	}
	return res, errors.Join(err, endOfPass)
}

// endOfPassBookkeeping runs the end-of-pass steps the Decision allows:
// the terminal-failure escalation pass, which repairs from the pod
// readings and from the holds this pass already recorded, followed by
// the prune of the RetryBlocks of replaced targets and the prune of a
// block its rows outlived.
//
// A paused Component runs neither. A pause suspends repair, not
// observation — the hold authorities ran at the top of the pass and
// reported what they found, so the row still names the wait an operator
// needs to see — and the prune is held-back work in the same sense, not
// an observation a pause hides. The phases of the stopped attempts (step
// Parked) follow their pods on every pass, paused included: that is
// observation of a set no pass drives, not repair.
func endOfPassBookkeeping(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, snapshot *ObservedSnapshot, decision Decision, held holds.Result) error {
	pass := escalation.PassInput{
		Deps:     deps,
		Input:    input,
		Plan:     plan,
		Target:   target,
		Pods:     snapshot.CachedPods,
		Excluded: scaleDownExtras(decision),
		Held:     held,
	}
	if decision.Escalate {
		if err := escalation.Run(ctx, pass); err != nil {
			return err
		}
		if err := escalation.PruneSupersededRetryBlocks(ctx, input, target); err != nil {
			return err
		}
		if err := escalation.PruneOutlivedRetryBlocks(ctx, input, plan, target, snapshot.CachedPods); err != nil {
			return err
		}
	}
	return escalation.FollowStoppedAttempts(ctx, pass)
}

// sweepStuckTerminatingPods is the Component-wide force-delete sweep:
// every Terminating pod of the Component, from the pass's one memoized
// pod read, is read against the signals and thresholds the per-operation
// escalations use, whether or not an operation still waits on it. With
// no policy configured nothing is read. Reports the earliest policy
// boundary among the pods left in place.
func sweepStuckTerminatingPods(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, pods func(context.Context) (map[int32][]*corev1.Pod, error)) (time.Time, error) {
	if input.ForceDelete == nil {
		return time.Time{}, nil
	}
	byIdx, err := pods(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("workload.Reconcile: list pods for the force-delete sweep (component=%s): %w", plan.Component, err)
	}
	at, err := workloadops.SweepStuckTerminatingPods(ctx, deps, input, byIdx)
	if err != nil {
		return at, fmt.Errorf("workload.Reconcile: force-delete sweep (component=%s): %w", plan.Component, err)
	}
	return at, nil
}

// shortenGraceAfterLeaderGone is the Component-wide step that shortens the
// termination grace of the pods of a multi-pod Instance left terminating
// once their leader pod has gone, over the pass's one memoized pod read,
// whichever operation deleted them. With lifecycle.leaderGoneGracePeriod
// unset nothing is read.
func shortenGraceAfterLeaderGone(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, pods func(context.Context) (map[int32][]*corev1.Pod, error)) error {
	if _, set := input.DesiredSpec.Lifecycle.LeaderGoneGrace(); !set {
		return nil
	}
	byIdx, err := pods(ctx)
	if err != nil {
		return fmt.Errorf("workload.Reconcile: list pods for the leader-gone grace (component=%s): %w", plan.Component, err)
	}
	if err := workloadops.ShortenGraceAfterLeaderGone(ctx, deps, input, byIdx); err != nil {
		return fmt.Errorf("workload.Reconcile: leader-gone grace (component=%s): %w", plan.Component, err)
	}
	return nil
}

// wakeForPolicyBoundary folds the sweep's next policy boundary into the
// pass result. The reading turns actionable on a clock and a node that
// has stopped reporting emits no event, so a pass with no sooner wake-up
// comes back exactly at the boundary. A pass already asking for the
// immediate requeue re-runs the sweep sooner than any boundary and is
// left as it is; a boundary already reached asks for that requeue itself.
func wakeForPolicyBoundary(res ctrl.Result, now, at time.Time) ctrl.Result {
	if at.IsZero() || res.Requeue { //nolint:staticcheck // the bare backoff has no non-deprecated spelling
		return res
	}
	if !at.After(now) {
		if res.RequeueAfter > 0 {
			return res
		}
		return types.RequeueNow()
	}
	return types.EarliestWake(res, at.Sub(now))
}

// runHoldPass evaluates every external hold once, for every observed
// row, before the verb passes run. It supplies the pass observation the
// authorities judge on — the persisted row, the plan's desired shape,
// and the reconcile's one memoized cached pod read — and the holds
// package owns everything decided from it.
func runHoldPass(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, snapshot *ObservedSnapshot, excluded map[int32]struct{}) (holds.Result, error) {
	return holds.Run(ctx, holds.PassInput{
		Deps:  deps,
		Input: input,
		Plan:  plan,
		Rows:  holds.RowsForPlan(plan, input.ObservedState.InstanceStatuses, excluded),
		Pods:  snapshot.CachedPods,
	})
}

// executeActions runs the Decision's selected actions in order; the
// numbered actions below are the pass's one step list. The bool result
// marks a scale-down status-commit boundary — the only return that
// suppresses the caller's end-of-pass escalation and prune.
//
// Every early return below encodes an ordering constraint, and each one
// says which. None of them fences a row off from a later pass: which pass
// may advance a row is the ownership table's answer, asked per row, not
// something the action order has to arrange. Two constraints recur:
//   - the observation a later pass would read is stale, because this
//     action committed a status change the plan was computed without;
//   - this action consumed the reconcile and owns its wake-up, so a later
//     action must not overwrite the interval it asked for.
func executeActions(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, snapshot *ObservedSnapshot, decision Decision) (ctrl.Result, bool, error) {
	for actionIndex, action := range decision.Actions {
		switch action.Kind {
		// 1. Scale-down. Constraint: a status commit ends the pass — the
		// wave's own write is what the plan below was computed without —
		// and an admitted wave polling the Instances it removes must see no
		// lifecycle mutation from a later action before it completes.
		case ActionScaleDown:
			outcome, err := deleteExtraInstances(ctx, deps, input, plan, snapshot, action.Extras)
			if err != nil {
				return ctrl.Result{}, false, err
			}
			if res, stop, endsPass := scaleDownResult(input, outcome); stop {
				return res, endsPass, nil
			}

		// 2. Truth pass: status-only, never a scheduling or lifecycle
		// effect — apply and continue the pipeline.
		case ActionDemote:
			if err := demoteUnbackedInstances(ctx, deps, input, plan, action.Demotions); err != nil {
				return ctrl.Result{}, false, err
			}

		// 3. Migration expiry pass, ahead of the restart pass: a repair in
		// flight consumes the pass, and a record past its deadline closes
		// the pass the deadline comes due whatever else the Instance set
		// is doing. Constraint: the plan is stale when anything expired —
		// ObservedState and plan carry the pre-expiry record (record
		// terminal, pair ops cleared) — and the rebuilt plan drops the
		// surge index the record released so the scale-down action (1)
		// tears it down.
		case ActionMigrateExpiry:
			if expiredCount, err := workloadops.ExpireMigrations(ctx, deps, input, plan); err != nil {
				return ctrl.Result{}, false, fmt.Errorf("workload.Reconcile: expire migrations: %w", err)
			} else if expiredCount > 0 {
				return types.RequeueNow(), false, nil
			}

		// 4. Per-Instance restart pass. Constraint: a repair opened or
		// held owns the wake-up — nothing in the cluster changes while a
		// denial stands, so no watch event is coming — and the pass ends
		// on it after materializing the surge-free indices itself and
		// advancing the update attempts already in flight elsewhere.
		case ActionRestart:
			createFollows := hasActionKind(decision.Actions[actionIndex+1:], ActionCreate)
			res, stop, drains, err := executeRestartPass(ctx, deps, input, plan, target, snapshot, action.Restarts, createFollows)
			if err != nil {
				return res, false, err
			}
			if stop {
				res, err := advanceUpdatesBesideRepair(ctx, deps, input, plan, target, snapshot, decision, action.Restarts, res, drains)
				return res, false, err
			}

		// 5. Per-Component migration pass: the records waiting on their
		// source teardown, tended in order, then the one head record.
		// Constraint: a migration making progress paces the pass and a
		// completed one leaves the plan stale, so both end it; a
		// fresh-record defer falls through so the in-flight op it waits on
		// converges, and a record waiting on its kubelet falls through with
		// its cadence in PassWake, so one Instance's lost kubelet holds no
		// other Instance's push or create.
		case ActionMigrate:
			res, stop, err := executeMigratePass(ctx, deps, input, plan, target, *action.Migration)
			if err != nil {
				return res, false, err
			}
			if stop {
				return res, false, nil
			}

		// 6. Per-Instance update pass. Constraint: an Update that ran
		// leaves the observation stale for Create — see executeUpdatePass's
		// anyUpdateRan — so stop=true ends the pass with the interval the
		// update asked for, after materializing the surge-free indices.
		case ActionUpdate:
			res, stop, err := executeUpdatePass(ctx, deps, input, plan, target, snapshot, action.Update, decision.RequeueAfter)
			if err != nil {
				return res, false, err
			}
			if stop {
				// Surge-free indices — brand-new ones, rows demoted for
				// losing every pod, and Failed rows the roll's partition
				// holds — bypass the skip-Create gate: no Update this pass
				// could have moved their ordinal or their running revision,
				// so the stale-observation hazard does not apply — see
				// ops.CreateFreshIndices. Materialize them now so a
				// concurrent scale-up isn't starved behind the in-flight
				// rollout, and so a row that lost its pods is rebuilt whether
				// or not a start is admitted around it: a podless row on the
				// target holds a slot in the budget that denies the start, and
				// nothing but its rebuild releases it. The full Create pass
				// still owns surge-sensitive (touched) indices once the
				// rollout drains.
				if _, err := createPass(ctx, deps, input, plan, target, createScopeFresh, indicesOpenedThisPass(input, action.Update)); err != nil {
					return ctrl.Result{}, false, err
				}
				return res, false, nil
			}

		// 7. Create pass, always last: nothing after it reads the
		// observation it changes. The decision's RetryBlock wake-up merges
		// into its result. A roll with nothing left to do planned no update
		// pass; its hold is reported here, at the position that pass would
		// have held.
		case ActionCreate:
			reportIdleUpdate(input, decision)
			res, err := createPass(ctx, deps, input, plan, target, createScopeFull, nil)
			if err != nil {
				return res, false, err
			}
			return types.EarliestWake(res, decision.RequeueAfter), false, nil
		}
	}

	// Every Decision ends with the Create action, so the loop returns from
	// inside; a Decision without one has run what it planned.
	return ctrl.Result{}, false, nil
}

// reportIdleUpdate stands in for the update pass on a Decision that
// planned none. A roll with nothing left to do (Decision.UpdateIdle)
// reports a nil hold where the update pass would have, so a hold a prior
// pass recorded clears; a roll waiting on the target's retry schedule
// with nothing to run (Decision.RetryScheduleHold) reports that hold
// there, every pass, so the hold names what the next attempt rebuilds as
// the wait goes on; a roll with nothing to run whose Instances on the
// target crashed after promotion, are out of rotation and hold its budget
// (Decision.StandingHold) reports that hold there. A pass that ends
// before the update position, on a scale wave or a repair, never reaches
// it and leaves the hold standing, except the repair, which reports the
// update pass's hold when it advances update attempts in flight, and the
// standing hold itself otherwise (reportStandingHold).
func reportIdleUpdate(input types.ReconcileInput, decision Decision) {
	if input.RecordRolloutHold == nil {
		return
	}
	switch {
	case decision.UpdateIdle:
		input.RecordRolloutHold(nil)
	case decision.RetryScheduleHold != nil:
		input.RecordRolloutHold(decision.RetryScheduleHold)
	case decision.StandingHold != nil:
		input.RecordRolloutHold(decision.StandingHold)
	}
}

// reportStandingHold stands in for the update pass on a pass the restart
// pass consumed with no update attempt in flight to advance
// (advanceUpdatesBesideRepair): the repair owns the wake-up, but the
// Instances already on the target that do not serve it hold the roll
// whether or not its pass runs, so the hold they stand behind is
// reported where the update pass would have reported it — the
// selection's when the pass had Instances to run, the Decision's when it
// had none. When none stands nothing is reported, and a hold a prior pass
// recorded waits for the pass that reaches the update position to
// replace or clear it.
func reportStandingHold(input types.ReconcileInput, decision Decision) {
	if input.RecordRolloutHold == nil {
		return
	}
	hold := decision.StandingHold
	if selection := decision.updateSelection(); selection != nil {
		hold = selection.StandingHold
	}
	if hold == nil {
		return
	}
	input.RecordRolloutHold(hold)
}

// Another writer can close a gang member's gate between planning and restart.
// Report the gates the restart closed when it drained only part of the set.
func withRestartDrainNote(hold *types.RolloutHold, drains []workloadops.RestartDrain) *types.RolloutHold {
	if hold == nil || len(drains) == 0 {
		return hold
	}
	var notes []string
	for _, drain := range drains {
		if !provingClauseFor(hold.Reason, drain.Index) {
			continue
		}
		if drain.Closed == drain.Observed {
			notes = append(notes, fmt.Sprintf("restart took Instance %d out of traffic after the roll read its pods as serving", drain.Index))
		} else {
			notes = append(notes, fmt.Sprintf("restart drained %d of the %d target pods the roll observed for Instance %d", drain.Closed, drain.Observed, drain.Index))
		}
	}
	if len(notes) == 0 {
		return hold
	}
	noted := *hold
	noted.Reason = hold.Reason + "; " + strings.Join(notes, "; ")
	return &noted
}

// provingClauseFor reports whether the hold names idx as serving but not
// yet proven on its revision. The index match is exact, so Instance 1
// never matches the clause of Instance 10.
func provingClauseFor(reason string, idx int32) bool {
	needle := "Instance " + strconv.Itoa(int(idx)) + " on revision "
	at := strings.Index(reason, needle)
	if at < 0 {
		return false
	}
	after := reason[at+len(needle):]
	space := strings.IndexByte(after, ' ')
	if space < 0 {
		return false
	}
	return strings.HasPrefix(after[space+1:], "serving, not yet proven")
}

// advanceUpdatesBesideRepair runs, on a pass the restart pass consumed,
// the update attempts already in flight on the Instances no repair
// selected, and folds their wake-up into the repair's. Such an attempt's
// next step — the serving gate on a ContainersReady replacement, the
// drain, the promote — waits on nothing a repair changes, while its
// deadline runs whether or not a pass drives it: held until every repair
// finishes, a healthy attempt is failed by the escalation pass. A fresh
// start still waits for a pass the restart pass does not consume, since
// its admission projects against counts Plan read before this pass's
// repairs opened. A hold published here reads the plan's pods, so an
// Instance the restart took out of traffic this pass carries that drain
// beside the earlier serving observation.
func advanceUpdatesBesideRepair(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, snapshot *ObservedSnapshot, decision Decision, restarts []RestartSelection, res ctrl.Result, drains []workloadops.RestartDrain) (ctrl.Result, error) {
	selection := decision.updateSelection()
	if input.RecordRolloutHold != nil && len(drains) > 0 {
		record := input.RecordRolloutHold
		input.RecordRolloutHold = func(hold *types.RolloutHold) {
			record(withRestartDrainNote(hold, drains))
		}
	}
	var inFlight []UpdateItem
	if selection != nil {
		inFlight = updateAttemptsInFlight(selection.Items, restarts)
	}
	if len(inFlight) == 0 {
		reportStandingHold(input, decision)
		return res, nil
	}
	advancing := *selection
	advancing.Items = inFlight
	updateRes, _, err := executeUpdatePass(ctx, deps, input, plan, target, snapshot, &advancing, decision.RequeueAfter)
	if err != nil {
		return updateRes, err
	}
	return types.EarliestWake(res, updateRes.RequeueAfter), nil
}

// updateAttemptsInFlight keeps the update items that continue an attempt
// already in flight on an Instance no repair selected. A fresh start, a
// revision backfill and a leftover-pod cleanup each begin something, and
// wait for a pass the restart pass does not consume.
func updateAttemptsInFlight(items []UpdateItem, restarts []RestartSelection) []UpdateItem {
	repairing := make(map[int32]struct{}, len(restarts))
	for _, restart := range restarts {
		repairing[restart.Instance.Index] = struct{}{}
	}
	var kept []UpdateItem
	for _, item := range items {
		if item.StartingFresh || item.AdoptRevision || item.CleanupOnly {
			continue
		}
		if _, ok := repairing[item.Instance.Index]; ok {
			continue
		}
		kept = append(kept, item)
	}
	return kept
}

// demoteUnbackedInstances applies the truth pass: the status-only
// Ready→Pending transition for the Instances Plan proved unbacked. It
// lives at the dispatcher and not under a verb because no verb owns it —
// it is what the pass says about rows no operation is advancing.
func demoteUnbackedInstances(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, selections []types.DemotionSelection) error {
	for _, selection := range selections {
		demoted, err := status.DemoteUnbacked(ctx, input, selection.Index)
		if err != nil {
			return fmt.Errorf("workload.Reconcile: demote instance %d (component=%s): %w", selection.Index, plan.Component, err)
		}
		if demoted {
			types.RecordWarning(deps.Recorder, types.EventTarget(input), types.EventReasonInstanceDemoted,
				"Instance %d (component=%s) demoted Ready→Pending: %s", selection.Index, plan.Component, selection.Reason)
		}
	}
	return nil
}

// createScope names how much of the Create pass a caller asks for.
type createScope int

const (
	// createScopeFull materializes every planned index — the Create
	// pass at its own position in the pipeline.
	createScopeFull createScope = iota
	// createScopeFresh materializes only surge-free indices, so a
	// scale-up, or the rebuild of a row that lost every pod, is not
	// starved behind another Instance's in-flight rollout or held repair.
	createScopeFresh
)

// freshStartsOf lists the Instances the update selection opens a fresh
// start on this pass. The Create pass at the fresh scope leaves them to
// that start, admitted or held: the pass's observation still shows the
// row the start replaces, a Failed row with no operation on the target
// reads surge-free, and the start's drain empties the index at once when
// its pods had no placement. A start the budget held leaves pods the
// Create pass could only wait on, so leaving it out costs nothing.
func freshStartsOf(selection *UpdateSelection) map[int32]struct{} {
	var opened map[int32]struct{}
	for _, item := range selection.Items {
		if !item.StartingFresh {
			continue
		}
		if opened == nil {
			opened = map[int32]struct{}{}
		}
		opened[item.Instance.Index] = struct{}{}
	}
	return opened
}

// indicesOpenedThisPass lists the Instances the update pass opened this
// pass, which the fresh scope leaves alone: the fresh starts of its
// selection, and the replacement indexes its gang surges claimed, which
// the plan was computed without. A fresh Instance the plan placed on a
// claimed index is built on the next pass, at the index that pass's plan
// finds free.
func indicesOpenedThisPass(input types.ReconcileInput, selection *UpdateSelection) map[int32]struct{} {
	opened := freshStartsOf(selection)
	for idx := range input.SurgeIndexAllocator().Claimed() {
		if opened == nil {
			opened = map[int32]struct{}{}
		}
		opened[idx] = struct{}{}
	}
	return opened
}

// createPass runs the Create pass at the requested scope. A paused
// Component narrows either scope to the indices whose create is already
// committed: the pause finishes a materialization under way and begins
// none, whichever caller reaches the pass. The sweep that frees a lost
// node's names runs for every planned Instance at every scope, the paused
// one included. opened lists the Instances the update pass opened this
// pass, a fresh start or a surge's replacement index, which the fresh
// scope leaves to that start.
func createPass(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, scope createScope, opened map[int32]struct{}) (ctrl.Result, error) {
	switch {
	case plan.Paused:
		return workloadops.CreateCommittedIndices(ctx, deps, input, plan, target)
	case scope == createScopeFresh:
		return workloadops.CreateFreshIndicesOutside(ctx, deps, input, plan, target, opened)
	default:
		return workloadops.Create(ctx, deps, input, plan, target)
	}
}

func hasActionKind(actions []PlannedAction, kind ActionKind) bool {
	for _, action := range actions {
		if action.Kind == kind {
			return true
		}
	}
	return false
}

// scaleDownResult maps one scale-down batch outcome onto the pass. A
// status commit ends the pass at a boundary (the wave's own write is
// what the plan was computed without); a wave still polling the
// Instances it removes returns its wake-up and stops the actions without
// ending the pass; a finished wave lets the actions continue.
func scaleDownResult(input types.ReconcileInput, outcome workloadops.DeleteBatchResult) (res ctrl.Result, stop, endsPass bool) {
	if outcome.ImmediateRequeue {
		return types.RequeueNow(), true, true
	}
	if outcome.InProgress {
		return scaleDownPollResult(input, outcome.RequeueAfter, outcome.PolicyDeadlineDue), true, false
	}
	return ctrl.Result{}, false, false
}

// reconcileTeardown runs the scale-down pipeline over every observed
// Instance. Not the Paused gate, not Restart / Migrate / Update / Create,
// not the escalation pass: the scale-down pipeline owns the force-delete
// escalation through lifecycle.forceDelete for the rows it drives, and the
// force-delete sweep covers a pod of an index with no row left, from the
// live read the wave already took, so no pod holds the teardown open
// past the policy's boundary. The pods of a gang whose leader has gone take
// their shorter grace from the same read.
func reconcileTeardown(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan) (ctrl.Result, error) {
	extras := TeardownExtras(input.ObservedState.InstanceStatuses)
	snapshot := NewObservedSnapshot(deps, input, plan.Component, input.ObservedState.InstanceStatuses)
	// The wave reads the live view without the pods on a Node that no
	// longer exists; their objects are removed here so the teardown's own
	// completion check, which lists every pod, does not wait on them.
	freed, err := freePodsOnMissingNodes(ctx, deps, input, plan, snapshot, snapshot.LivePods)
	if err != nil {
		return ctrl.Result{}, err
	}
	outcome, err := deleteExtraInstances(ctx, deps, input, plan, snapshot, extras)
	if err != nil {
		return ctrl.Result{}, err
	}
	res, _, _ := scaleDownResult(input, outcome)
	sweepAt, sweepErr := sweepStuckTerminatingPods(ctx, deps, input, plan, snapshot.LivePods)
	graceErr := shortenGraceAfterLeaderGone(ctx, deps, input, plan, snapshot.LivePods)
	return wakeForPolicyBoundary(requeueAfterFreedPods(res, freed), input.Now(), sweepAt), errors.Join(sweepErr, graceErr)
}

func scaleDownPollResult(input types.ReconcileInput, policyRequeueAfter time.Duration, policyDeadlineDue bool) ctrl.Result {
	if policyDeadlineDue {
		return types.RequeueNow()
	}
	return types.EarliestWake(ctrl.Result{}, input.ScaleDownRequeueInterval, policyRequeueAfter)
}

func scaleDownExtras(decision Decision) map[int32]struct{} {
	for _, action := range decision.Actions {
		if action.Kind != ActionScaleDown || len(action.Extras) == 0 {
			continue
		}
		extras := make(map[int32]struct{}, len(action.Extras))
		for _, index := range action.Extras {
			extras[index] = struct{}{}
		}
		return extras
	}
	return nil
}

// deleteExtraInstances advances the Component's one durable scale-down wave.
// The snapshot supplies the single authoritative Pod observation shared by
// selection, drain, deletion, and completion.
func deleteExtraInstances(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, snapshot *ObservedSnapshot, extras []int32) (workloadops.DeleteBatchResult, error) {
	pods, err := snapshot.LivePods(ctx)
	if err != nil {
		return workloadops.DeleteBatchResult{}, fmt.Errorf("workload.Reconcile: list pods for scale-down (component=%s): %w", plan.Component, err)
	}
	outcome, err := workloadops.DeleteBatch(ctx, deps, input, plan, extras, pods)
	if err != nil {
		return workloadops.DeleteBatchResult{}, fmt.Errorf("workload.Reconcile: delete batch: %w", err)
	}
	return outcome, nil
}

// ScaleDownExtras returns the observed indices the plan does not
// cover — the scale-down targets. Set-difference framing handles
// sparse indices from surge migration (index 7 is extra only when no
// InstancePlan covers it, regardless of replica count). A mid-migration
// pair — the Phase=Migrating source and its Operation.Type=Migrate
// surge — is not extra, so it is not scale-down-deleted out from under
// Migrate.
func ScaleDownExtras(observed []types.InstanceStatus, plan types.ComponentPlan) []int32 {
	var extras []int32
	for i := range observed {
		row := &observed[i]
		if plan.InstanceAt(row.Index) != nil || migrationPinned(row) {
			continue
		}
		extras = append(extras, row.Index)
	}
	return extras
}

// A change of selection can remove the last decoder a prefill can use.
// Check the proposed removals together before replacing the original selection.
func scaleDownKeepsServingPartners(input types.ReconcileInput, prior, next types.ComponentPlan, pods map[int32][]*corev1.Pod) bool {
	if input.DrainGate == nil {
		return true
	}
	var sources []string
	changed := false
	for _, idx := range ScaleDownExtras(input.ObservedState.InstanceStatuses, next) {
		for _, pod := range pods[idx] {
			if pod.DeletionTimestamp != nil || !query.RoutedRunner(pod) {
				continue
			}
			sources = append(sources, pod.Name)
			if prior.InstanceAt(idx) != nil {
				changed = true
			}
		}
	}
	if !changed {
		return true
	}
	allowed, _, _ := input.DrainGate(sources)
	return allowed
}

// TeardownExtras returns every observed index: under teardown the
// planned set is empty and a mid-migration pair is removed like
// everything else. Source and surge each carry their own InstanceStatus,
// so both run the full scale-down pipeline; excluding the pair would
// leave its pods with no scale-down operation and the teardown would
// never finish.
func TeardownExtras(observed []types.InstanceStatus) []int32 {
	var extras []int32
	for _, row := range observed {
		extras = append(extras, row.Index)
	}
	return extras
}
