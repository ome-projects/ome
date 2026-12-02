package canary

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// StartHold is a replica's answer when its budget prevents a canary start.
type StartHold struct {
	Target string
	Reason string
	Down   []InstanceDown

	// The replica has yet to check this target with its current settings.
	awaitingReport bool
}

// InstanceDown describes an unavailable instance on another revision.
type InstanceDown struct {
	Index  int32
	Detail string
}

type heldStart struct {
	component v1beta1.ComponentType
	hold      *StartHold
}

// Report a new wait once. Refresh its explanation as the unavailable instances change.
func holdStepBehindBudget(in ReconcileInputs, cs *v1beta1.CanaryStatus, step v1beta1.RolloutGroupStep, timeout time.Duration) {
	held := heldStarts(in, step)
	if !slices.ContainsFunc(held, func(h heldStart) bool { return !h.hold.awaitingReport }) {
		cs.StepHold = lastBudgetHold(in, cs, held, timeout)
		return
	}
	held = slices.DeleteFunc(held, func(h heldStart) bool { return h.hold.awaitingReport })
	reports := make([]string, 0, len(held))
	for _, h := range held {
		reports = append(reports, h.budgetReport())
	}
	reason := stepHoldReason(in, cs, strings.Join(reports, " "), timeout)
	target := held[0].hold.Target
	if cs.StepHold != nil && cs.StepHold.Gate == v1beta1.RolloutHoldGateBudget && cs.StepHold.Target == target {
		cs.StepHold.Reason = reason
		return
	}
	newWait := cs.StepHold == nil || cs.StepHold.Gate != v1beta1.RolloutHoldGateBudget
	cs.StepHold = &v1beta1.RolloutHold{
		Gate:   v1beta1.RolloutHoldGateBudget,
		Reason: reason,
		Target: target,
		Since:  metav1.NewTime(in.Now),
	}
	if newWait {
		emit(in.Recorder, in.ISVC, corev1.EventTypeWarning, EventReasonCanaryStepHeld, "%s", reason)
	}
}

// Keep the last refusal while its members check their budgets. The service sets the step and timeout.
func lastBudgetHold(in ReconcileInputs, cs *v1beta1.CanaryStatus, waiting []heldStart, timeout time.Duration) *v1beta1.RolloutHold {
	previous := cs.StepHold
	if previous == nil || previous.Gate != v1beta1.RolloutHoldGateBudget {
		return nil
	}
	first := slices.IndexFunc(waiting, func(h heldStart) bool { return h.hold.Target == previous.Target })
	if first < 0 {
		return nil
	}

	// The service writes the first and last sentences. All replica reports and pod details lie between them.
	_, body, _ := strings.Cut(previous.Reason, ". ")
	reports := ""
	if end := strings.LastIndex(body, ". "); end >= 0 {
		reports = body[:end+1]
	}
	if len(waiting) != 1+len(in.Secondaries) && !membersStillWaiting(reports, waiting[first:]) {
		return nil
	}
	if reports != "" {
		previous.Reason = stepHoldReason(in, cs, reports, timeout)
	}
	return previous
}

// A pod error can quote another member. Match each member together with its pod details.
func membersStillWaiting(reports string, waiting []heldStart) bool {
	rest, ok := strings.CutPrefix(reports, waiting[0].budgetReport())
	if !ok {
		return false
	}
	for _, peer := range waiting[1:] {
		rest = strings.TrimPrefix(rest, " "+peer.budgetReport())
	}
	return rest == ""
}

func (h heldStart) budgetReport() string {
	parts := []string{fmt.Sprintf("The %s replica reports %s.", h.component, h.hold.Reason)}
	for _, d := range h.hold.Down {
		parts = append(parts, fmt.Sprintf("%s Instance %d is down (%s).", h.component, d.Index, d.Detail))
	}
	return strings.Join(parts, " ")
}

// List the primary first and the remaining members by name for a stable status message.
func heldStarts(in ReconcileInputs, step v1beta1.RolloutGroupStep) []heldStart {
	var held []heldStart
	if in.StartHold != nil && readyCanaryCapacity(in) < stepStagedCount(step, in.DesiredReplicas) {
		held = append(held, heldStart{component: in.Component, hold: in.StartHold})
	}
	names := make([]v1beta1.ComponentType, 0, len(in.Secondaries))
	for c, m := range in.Secondaries {
		if m.StartHold != nil && m.ReadyCanaryCapacity < stepStagedCount(step, m.DesiredReplicas) {
			names = append(names, c)
		}
	}
	sort.Slice(names, func(i, j int) bool { return names[i] < names[j] })
	for _, c := range names {
		held = append(held, heldStart{component: c, hold: in.Secondaries[c].StartHold})
	}
	return held
}

func stepHoldReason(in ReconcileInputs, cs *v1beta1.CanaryStatus, reports string, timeout time.Duration) string {
	deadline := "The step waits until the budget permits a start because no ready timeout is configured."
	if timeout > 0 {
		deadline = fmt.Sprintf("The step fails with %s at the ready timeout of %s.", v1beta1.CanaryFailureCapacityTimeout, timeout)
	}
	return fmt.Sprintf("%s canary step %d waits. %s %s", in.Component, cs.CurrentStep, reports, deadline)
}
