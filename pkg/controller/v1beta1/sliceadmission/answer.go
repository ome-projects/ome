package sliceadmission

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueapply "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
)

// fieldOwner is the server-side apply identity of the check states this
// controller writes on Workloads.
const fieldOwner = "ome-tpu-slice-admission"

// Answer writes a changed admission check. The Workload identifier and resource
// version tie the write to the Workload that supplied the decision.
func Answer(requestContext context.Context, writer client.Client, workload *kueue.Workload, decision Decision, answer sliceprovision.CheckAnswer, retryDelay time.Duration, now time.Time) error {
	entry, failure := planCheckWrite(workload, decision, answer, retryDelay, now)
	if failure != nil || entry == nil {
		return failure
	}
	state := *entry.State
	patch := kueueapply.Workload(workload.Name, workload.Namespace).
		WithUID(workload.UID).
		WithResourceVersion(workload.ResourceVersion).
		WithStatus(kueueapply.WorkloadStatus().WithAdmissionChecks(entry))
	if failure := writer.Status().Apply(requestContext, patch, client.FieldOwner(fieldOwner), client.ForceOwnership); failure != nil {
		return fmt.Errorf("set check %s of workload %s/%s to %s: %w", decision.Check, workload.Namespace, workload.Name, state, failure)
	}
	recordAnswerMetrics(decision, state, now)
	return nil
}

// planCheckWrite returns the entry for the selected check, or nil when the state
// and message match. Retry requires a quota reservation even for a repeated answer.
func planCheckWrite(workload *kueue.Workload, decision Decision, answer sliceprovision.CheckAnswer, retryDelay time.Duration, now time.Time) (*kueueapply.AdmissionCheckStateApplyConfiguration, error) {
	state, failure := kueueState(answer.State)
	if failure != nil {
		return nil, failure
	}
	if state == kueue.CheckStateRetry && !decision.Reserved {
		return nil, fmt.Errorf("workload %s/%s holds no quota reservation, so Kueue would ignore Retry on check %s", workload.Namespace, workload.Name, decision.Check)
	}
	if state == decision.State && answer.Message == decision.Message {
		return nil, nil
	}
	since := now
	if state == decision.State {
		since = transitionTime(workload, decision.Check, now)
	}
	entry := kueueapply.AdmissionCheckState().
		WithName(kueue.AdmissionCheckReference(decision.Check)).
		WithState(state).
		WithMessage(answer.Message).
		WithLastTransitionTime(metav1.NewTime(since))
	if state == kueue.CheckStateRetry && retryDelay > 0 {
		entry.WithRequeueAfterSeconds(int32(retryDelay / time.Second))
	}
	return entry, nil
}

// recordAnswerMetrics counts a successful write and measures the first transition
// to Ready when the Workload has a quota reservation with a known start time.
func recordAnswerMetrics(decision Decision, state kueue.CheckState, now time.Time) {
	answersWritten.WithLabelValues(string(state)).Inc()
	if state == kueue.CheckStateReady && decision.State != kueue.CheckStateReady && decision.Reserved && !decision.ReservedSince.IsZero() {
		readySeconds.Observe(now.Sub(decision.ReservedSince).Seconds())
	}
}

// kueueState is the Kueue check state of s.
func kueueState(s sliceprovision.CheckState) (kueue.CheckState, error) {
	switch s {
	case sliceprovision.CheckPending:
		return kueue.CheckStatePending, nil
	case sliceprovision.CheckReady:
		return kueue.CheckStateReady, nil
	case sliceprovision.CheckRetry:
		return kueue.CheckStateRetry, nil
	}
	return "", fmt.Errorf("unknown admission check state %q", s)
}

// transitionTime is the stored transition time of wl's check, or now when
// it has none.
func transitionTime(wl *kueue.Workload, check string, now time.Time) time.Time {
	for _, s := range wl.Status.AdmissionChecks {
		if string(s.Name) == check && !s.LastTransitionTime.IsZero() {
			return s.LastTransitionTime.Time
		}
	}
	return now
}
