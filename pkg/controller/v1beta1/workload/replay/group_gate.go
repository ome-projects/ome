package replay

import (
	"fmt"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils"
)

// A group consult uses the pod list from the start of the replica's pass.
type groupGateStandIn struct {
	pods    map[int32][]*corev1.Pod
	podsErr error
	window  int32
	target  *appsv1.ControllerRevision
}

func (d *driver) groupBudgetHold(gate groupGateStandIn, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) startTimeHold {
	if strategy == types.UpdateStrategySurgeThenDrain || strategy == "" {
		return d.groupSurgeHold(inFlight)
	}
	return d.groupUnavailabilityHold(gate, inFlight)
}

// rowsOutsideThePass keeps rows whose starts the pass has not charged to its counters.
func rowsOutsideThePass(rows []types.InstanceStatus, started []int32) []types.InstanceStatus {
	if len(started) == 0 {
		return rows
	}
	startedIndices := sets.New(started...)
	keep := make([]types.InstanceStatus, 0, len(rows))
	for i := range rows {
		if !startedIndices.Has(rows[i].Index) {
			keep = append(keep, rows[i])
		}
	}
	return keep
}

func (d *driver) groupSurgeHold(inFlight types.InFlightStarts) startTimeHold {
	if d.cfg.GroupMaxSurge == "" {
		return startTimeHold{}
	}
	limit := intstr.Parse(d.cfg.GroupMaxSurge)
	budget := coordination.MaxSurgeBudget(v1beta1.CoordinationPacing{MaxSurge: &limit}, d.spec.Replicas)
	var current int32
	for _, row := range rowsOutsideThePass(d.store.rows, inFlight.Instances) {
		if row.Operation != nil && status.SurgeUpdateStep(row.Operation.Step) {
			current++
		}
	}
	if projected := current + inFlight.Surge + 1; projected > budget {
		reason := fmt.Sprintf("surge budget %d exhausted (current %d, in-flight %d, would become %d)", budget, current, inFlight.Surge, projected)
		return startTimeHold{gate: types.RolloutHoldGateBudget, reason: reason}
	}
	return startTimeHold{gate: types.RolloutHoldGateBudget}
}

func (d *driver) desiredPodCount(row *types.InstanceStatus) int32 {
	return d.plan.DesiredPodsFor(row.Index, row.PodCount)
}

func (d *driver) instanceServes(row *types.InstanceStatus) bool {
	return status.InstanceMeetsThreshold(row.PodCount, row.ServingPodCount, d.desiredPodCount(row))
}

// The group charges a drain against the published serving count, the pods
// unavailable since publication, and the earlier drains in this pass.
func (d *driver) groupUnavailabilityHold(gate groupGateStandIn, inFlight types.InFlightStarts) startTimeHold {
	if d.cfg.GroupMaxUnavailable == "" {
		return startTimeHold{}
	}
	budgetSpec := intstr.Parse(d.cfg.GroupMaxUnavailable)
	budget := utils.ScaledCountFromIntOrString(&budgetSpec, d.spec.Replicas, true)
	rows := d.overlayPublished(d.store.Rows())
	var serving int32
	for i := range rows {
		if d.instanceServes(&rows[i]) {
			serving++
		}
	}
	if gate.podsErr != nil {
		return startTimeHold{gate: types.RolloutHoldGateBudget, reason: fmt.Sprintf("cannot list %s pods, failing closed: %v", d.opts.Component, gate.podsErr)}
	}
	targetName, targetBorn := "", time.Time{}
	if gate.target != nil {
		targetName, targetBorn = gate.target.Name, gate.target.CreationTimestamp.Time
	}
	down, reasons, _ := workloadops.ServingInstancesDown(rowsOutsideThePass(rows, inFlight.Instances), gate.pods,
		d.desiredPodCount, targetName, targetBorn, gate.window, d.clock.Now())
	unavailable, _ := types.UnavailableServingInstances(rows, d.spec.Replicas, serving, d.instanceServes)
	first := coordination.FirstRebuildsOutsideBudget(rows, gate.pods, d.spec.Replicas, serving, d.desiredPodCount)
	stopped, why := workloadops.StoppedGroupInstances(rows, gate.pods, d.spec.Replicas, d.instanceServes, first)
	reasons = append(reasons, why...)
	unavailable += int32(len(down) + len(stopped))
	if unavailable+inFlight.Unavailable+1 > budget {
		reason := coordination.UnavailableBudgetHold(budget, unavailable, inFlight.Unavailable, "", reasons)
		return startTimeHold{gate: types.RolloutHoldGateBudget, reason: reason}
	}
	room := budget - unavailable - inFlight.Unavailable - 1
	if int32(len(first)) > room {
		block := types.FindRetryBlock(d.store.retryBlocks, targetName)
		if reason := first.RetryHold(room, block, d.currentRevision, d.spec.CanaryPartition, d.clock.Now()); reason != "" {
			return startTimeHold{gate: types.RolloutHoldGateBudget, reason: reason}
		}
	}
	return startTimeHold{gate: types.RolloutHoldGateBudget}
}

// Each entry describes the replica rows and both counters that the group's
// decision used. An unexpected, extra or missing request fails the walk.
type orderedStartConsults struct {
	remaining []StartConsult
	err       error
}

// A startQuestion is one request a replica asks its group before starting
// an update, with the budget answer the group gave it.
type startQuestion struct {
	rows           []types.InstanceStatus
	targetRevision string
	sourceRevision string
	strategy       types.UpdateStrategyType
	surge          int32
	unavailable    int32
	budget         startTimeHold
}

// answer checks one question against the next recorded entry. The first
// error is kept and returned for every later question.
func (list *orderedStartConsults) answer(rows []types.InstanceStatus, target, from string, strategy types.UpdateStrategyType, surge, unavailable int32, budget startTimeHold) startTimeHold {
	question := startQuestion{
		rows: rows, targetRevision: target, sourceRevision: from,
		strategy: strategy, surge: surge, unavailable: unavailable, budget: budget,
	}
	if list.err != nil {
		return startTimeHold{reason: list.err.Error()}
	}
	if len(list.remaining) == 0 {
		list.err = fmt.Errorf("unexpected start request for %s with %d surges and %d unavailable", question.strategy, question.surge, question.unavailable)
		return startTimeHold{reason: list.err.Error()}
	}
	want := list.remaining[0]
	if requestError := want.checkStartRequest(question); requestError != nil {
		list.err = requestError
		return startTimeHold{reason: requestError.Error()}
	}
	list.remaining = list.remaining[1:]
	return startTimeHold{gate: types.RolloutHoldGate(want.Gate), reason: want.Reason}
}

func (want StartConsult) checkStartRequest(question startQuestion) error {
	if want.Strategy != string(question.strategy) || want.Surge != question.surge || want.Unavailable != question.unavailable {
		return fmt.Errorf("expected %s with %d surges and %d unavailable, got %s with %d surges and %d unavailable",
			want.Strategy, want.Surge, want.Unavailable, question.strategy, question.surge, question.unavailable)
	}
	sourcePosition := indexPosition(question.rows, want.SourceIndex)
	if sourcePosition < 0 || question.rows[sourcePosition].RunningRevision != question.sourceRevision {
		return fmt.Errorf("source row %d does not run the requested revision %q", want.SourceIndex, question.sourceRevision)
	}
	updates := rowsUpdatingTo(question.rows, question.targetRevision)
	if !slices.Equal(want.UpdateRows, updates) {
		return fmt.Errorf("expected update rows %v before the request, got %v", want.UpdateRows, updates)
	}
	return want.checkAnswer(question.budget)
}

// rowsUpdatingTo lists the indexes of rows with an update operation to
// the target revision, in rising order.
func rowsUpdatingTo(rows []types.InstanceStatus, targetRevision string) []int32 {
	var updates []int32
	for _, row := range rows {
		if operation := row.Operation; operation != nil && operation.Type == types.InstanceOperationUpdate && operation.TargetRevision == targetRevision {
			updates = append(updates, row.Index)
		}
	}
	slices.Sort(updates)
	return updates
}

// A budgetReasonCheck says how a gate's refusal reads the budget answer.
type budgetReasonCheck int

const (
	budgetReasonUnchecked budgetReasonCheck = iota
	budgetReasonMustMatch
	budgetMustAllow
)

// Every group gate requires a recorded reason. Its entry selects the budget check.
var groupGateBudgetChecks = map[types.RolloutHoldGate]budgetReasonCheck{
	types.RolloutHoldGateRatio:      budgetReasonUnchecked,
	types.RolloutHoldGatePairing:    budgetReasonUnchecked,
	types.RolloutHoldGateHeld:       budgetReasonUnchecked,
	types.RolloutHoldGateSequential: budgetMustAllow,
	types.RolloutHoldGateBudget:     budgetReasonMustMatch,
}

// checkAnswer checks a recorded admission or refusal against the budget
// answer. A refusal reads the budget before its own gate and reason.
func (want StartConsult) checkAnswer(budget startTimeHold) error {
	if want.Allow {
		return want.checkAdmission(budget)
	}
	budgetCheck, isGroupGate := groupGateBudgetChecks[types.RolloutHoldGate(want.Gate)]
	if budgetError := want.checkBudgetReason(budgetCheck, budget); budgetError != nil {
		return budgetError
	}
	if isGroupGate && want.Reason != "" {
		return nil
	}
	return fmt.Errorf("a refused request needs a group gate and its reason, got %q and %q", want.Gate, want.Reason)
}

func (want StartConsult) checkAdmission(budget startTimeHold) error {
	if want.Gate != "" || want.Reason != "" {
		return fmt.Errorf("an admitted request also declares a refusal under %q with reason %q", want.Gate, want.Reason)
	}
	if budget.reason != "" {
		return fmt.Errorf("the request expects admission while %s refuses it: %s", budget.gate, budget.reason)
	}
	return nil
}

// checkBudgetReason applies one gate's budget check. Only an answer from
// the budget gate is read, and an unchecked gate reads nothing.
func (want StartConsult) checkBudgetReason(budgetCheck budgetReasonCheck, budget startTimeHold) error {
	if budget.gate != types.RolloutHoldGateBudget {
		return nil
	}
	switch budgetCheck {
	case budgetReasonMustMatch:
		if budget.reason == "" {
			return fmt.Errorf("the group budget allows the request, but the ordered answer names Budget")
		}
		reported := budgetReasonCounts(budget.reason)
		recorded := budgetReasonCounts(want.Reason)
		if reported != recorded {
			return fmt.Errorf("the group budget reports %q, but the ordered answer says %q", reported, recorded)
		}
	case budgetMustAllow:
		if budget.reason != "" {
			return fmt.Errorf("the group budget refuses the request before the sequential check: %s", budget.reason)
		}
	}
	return nil
}

// The service can also name the instances it counts as unavailable.
// Both replay drivers read the same budget and counts before that explanation.
func budgetReasonCounts(reason string) string {
	counts, _, _ := strings.Cut(reason, ";")
	return counts
}

func (list orderedStartConsults) finish(tick int) error {
	if list.err != nil {
		return fmt.Errorf("replay: tick %d start consult: %w", tick, list.err)
	}
	if len(list.remaining) != 0 {
		return fmt.Errorf("replay: tick %d has %d unasked start requests", tick, len(list.remaining))
	}
	return nil
}
