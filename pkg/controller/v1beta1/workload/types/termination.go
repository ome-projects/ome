package types

import (
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/constants"
)

// DrainOverdueReason is the LastFailure.Reason that records an
// announced overdue drain. It is not a failure: the row keeps draining
// and keeps its phase, and the record exists so the announcement is
// made exactly once per episode and so readers of the status can see
// which Instances are past their drain deadline. Time carries the
// elapsed deadline, which both keys the episode and keeps the record
// byte-stable across reconciles.
const DrainOverdueReason = "DrainOverdue"

// RunnerExitUnobservedReason is the LastFailure.Reason of a promoted pod
// set whose runner restarted after the Instance entered Ready while the
// kubelet showed no termination for the run that ended: the exit is
// known from the new run's start alone, so no exit code or kubelet
// reason is recorded with it.
const RunnerExitUnobservedReason = "RunnerExitUnobserved"

// RunnerExitUnobservedMessage is the message that record carries.
const RunnerExitUnobservedMessage = "the runner restarted after the Instance entered Ready; the kubelet showed no termination for the run that ended"

// PodFailedReason identifies a failed pod whose container report is missing.
const PodFailedReason = "PodFailed"

// PodTermination prefers a nonzero exit, a terminal wait, any exit, then a failed pod's message.
// Each container rule reads regular containers before init containers. Without a match it returns nil.
// The recorded finish time takes precedence over the observation time.
func PodTermination(pod *corev1.Pod, now metav1.Time) *InstanceTermination {
	if pod == nil {
		return nil
	}
	statuses := slices.Concat(pod.Status.ContainerStatuses, pod.Status.InitContainerStatuses)
	if crash := firstContainerCrash(pod, statuses, now); crash != nil {
		return crash
	}
	if wait := firstTerminalWait(pod, statuses, now); wait != nil {
		return wait
	}
	if exit := firstContainerExit(pod, statuses, now); exit != nil {
		return exit
	}
	return failedPodTermination(pod, now)
}

// RunnerWaitingTermination reports why the node is delaying the runner's restart.
// A nonzero runner exit carries its own failure details.
func RunnerWaitingTermination(pod *corev1.Pod, now metav1.Time) *InstanceTermination {
	if pod == nil {
		return nil
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == constants.MainContainerName && nonZeroTerminated(status) == nil {
			return firstTerminalWait(pod, []corev1.ContainerStatus{status}, now)
		}
	}
	return nil
}

// RunnerRestartTermination records a restart that the replica already observed after Ready.
// An exit from another container cannot explain that restart.
func RunnerRestartTermination(pod *corev1.Pod, readySince, now metav1.Time) *InstanceTermination {
	for _, container := range pod.Status.ContainerStatuses {
		if container.Name != constants.MainContainerName {
			continue
		}
		for _, exit := range []*corev1.ContainerStateTerminated{container.State.Terminated, container.LastTerminationState.Terminated} {
			if exit != nil && (exit.FinishedAt.IsZero() || exit.FinishedAt.After(readySince.Time)) {
				return terminationFromTerminated(pod, container.Name, exit, now)
			}
		}
	}
	return &InstanceTermination{
		PodName:       pod.Name,
		ContainerName: constants.MainContainerName,
		Reason:        RunnerExitUnobservedReason,
		Message:       RunnerExitUnobservedMessage,
		Time:          now,
	}
}

// firstContainerCrash reports a nonzero exit even when the container is already waiting to restart.
func firstContainerCrash(pod *corev1.Pod, statuses []corev1.ContainerStatus, now metav1.Time) *InstanceTermination {
	for _, status := range statuses {
		if exit := nonZeroTerminated(status); exit != nil {
			return terminationFromTerminated(pod, status.Name, exit, now)
		}
	}
	return nil
}

// firstTerminalWait records why a container cannot start. Its previous finish time can date the wait.
func firstTerminalWait(pod *corev1.Pod, statuses []corev1.ContainerStatus, now metav1.Time) *InstanceTermination {
	for _, status := range statuses {
		if waiting := status.State.Waiting; IsTerminalWaiting(waiting) {
			return &InstanceTermination{
				PodName:       pod.Name,
				ContainerName: status.Name,
				Reason:        waiting.Reason,
				Message:       waiting.Message,
				Time:          lastTerminationTimeOr(status, now),
			}
		}
	}
	return nil
}

// firstContainerExit reports even a successful exit, preferring the current exit to the previous one.
func firstContainerExit(pod *corev1.Pod, statuses []corev1.ContainerStatus, now metav1.Time) *InstanceTermination {
	for _, status := range statuses {
		if exit := status.State.Terminated; exit != nil {
			return terminationFromTerminated(pod, status.Name, exit, now)
		}
		if exit := status.LastTerminationState.Terminated; exit != nil {
			return terminationFromTerminated(pod, status.Name, exit, now)
		}
	}
	return nil
}

// failedPodTermination uses the pod's failure message when no container explains the failure.
func failedPodTermination(pod *corev1.Pod, now metav1.Time) *InstanceTermination {
	if pod.Status.Phase != corev1.PodFailed {
		return nil
	}
	return &InstanceTermination{
		PodName: pod.Name,
		Reason:  PodFailedReason,
		Message: pod.Status.Message,
		Time:    now,
	}
}

// PodTerminationWithReason is PodTermination with an explicit reason
// override used by the stuck-pod escalator, which has already classified
// the wedge reason from the live waiting state. When PodTermination can't
// extract any per-container detail (e.g. the status snapshot raced the
// kubelet write), the override still gives operators the classified reason
// + pod name rather than an empty record. When PodTermination DID extract a
// record but with an empty Reason, the override fills it in.
func PodTerminationWithReason(pod *corev1.Pod, reason string, now metav1.Time) *InstanceTermination {
	t := PodTermination(pod, now)
	if t == nil {
		name := ""
		if pod != nil {
			name = pod.Name
		}
		return &InstanceTermination{PodName: name, Reason: reason, Time: now}
	}
	if t.Reason == "" {
		t.Reason = reason
	}
	return t
}

// nonZeroTerminated returns the terminated state (live or last) carrying a
// non-zero exit code, or nil. Live State wins over LastTerminationState so
// the freshest crash is reported.
func nonZeroTerminated(cs corev1.ContainerStatus) *corev1.ContainerStateTerminated {
	if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
		return cs.State.Terminated
	}
	if cs.LastTerminationState.Terminated != nil && cs.LastTerminationState.Terminated.ExitCode != 0 {
		return cs.LastTerminationState.Terminated
	}
	return nil
}

// terminationFromTerminated builds an InstanceTermination from a terminated
// container state. Reason falls back to "Error" when kubelet left it blank
// (it occasionally does for OOM races) so the record is never reason-less.
// Time is kubelet's FinishedAt; `now` is used only when kubelet left it zero.
func terminationFromTerminated(pod *corev1.Pod, container string, t *corev1.ContainerStateTerminated, now metav1.Time) *InstanceTermination {
	reason := t.Reason
	if reason == "" {
		reason = "Error"
	}
	exit := t.ExitCode
	return &InstanceTermination{
		PodName:       pod.Name,
		ContainerName: container,
		Reason:        reason,
		ExitCode:      &exit,
		Message:       t.Message,
		Time:          finishedAtOr(t, now),
	}
}

// finishedAtOr returns kubelet's recorded termination time, or `fallback`
// when it is absent. A zero FinishedAt means kubelet never stamped one, so
// there is no event time to report and the observation time is the best
// available answer.
func finishedAtOr(t *corev1.ContainerStateTerminated, fallback metav1.Time) metav1.Time {
	if t != nil && !t.FinishedAt.IsZero() {
		return t.FinishedAt
	}
	return fallback
}

// lastTerminationTimeOr returns the FinishedAt of the container's previous
// termination, or `fallback` when there is none. Used by the waiting-state
// branch, where the live state carries no timestamp but a backoff-looping
// container has one from the crash that put it there.
func lastTerminationTimeOr(cs corev1.ContainerStatus, fallback metav1.Time) metav1.Time {
	return finishedAtOr(cs.LastTerminationState.Terminated, fallback)
}

// ShortString renders an InstanceTermination as a compact, grep-friendly
// fragment for K8s event messages, e.g. `pod foo-0 container main failed
// (OOMKilled, exit 137)` or `pod foo-0 container main stuck
// (ImagePullBackOff)`. Returns "" for a nil receiver so callers can embed
// it unconditionally.
func (t *InstanceTermination) ShortString() string {
	if t == nil {
		return ""
	}
	var b string
	if t.PodName != "" {
		b = "pod " + t.PodName
	} else {
		b = "pod <unknown>"
	}
	if t.ContainerName != "" {
		b += " container " + t.ContainerName
	}
	switch {
	case t.ExitCode != nil:
		b += fmt.Sprintf(" failed (%s, exit %d)", reasonOrUnknown(t.Reason), *t.ExitCode)
	case t.Reason == PodFailedReason:
		b += " failed (PodFailed)"
	case t.Reason == RunnerExitUnobservedReason:
		b += " restarted (exit unobserved)"
	default:
		b += fmt.Sprintf(" stuck (%s)", reasonOrUnknown(t.Reason))
	}
	return b
}

func reasonOrUnknown(reason string) string {
	if reason == "" {
		return "unknown"
	}
	return reason
}
