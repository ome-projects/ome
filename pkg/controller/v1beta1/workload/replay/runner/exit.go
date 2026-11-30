// Package runner records the container exits observed by both replay drivers.
package runner

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/constants"
)

// StartError is the runtime's report of an attempt that failed before the process started.
const StartError = "StartError"

// DefaultExitCode is the last exit code recorded when the walk omits it.
const DefaultExitCode = 1

// RecordExit keeps the start of the process that exited. For a failed start,
// containerd reports code 128 and zero start time, which the kubelet reads as Unix time.
func RecordExit(cs *corev1.ContainerStatus, reason, message string, now time.Time) {
	RecordExitWithCode(cs, reason, message, DefaultExitCode, now)
}

// RecordExitWithCode keeps the code and times of the run the kubelet observed.
func RecordExitWithCode(cs *corev1.ContainerStatus, reason, message string, exitCode int32, now time.Time) {
	if reason == "" {
		reason = constants.StateReasonError
	}
	exit := &corev1.ContainerStateTerminated{Reason: reason, Message: message, ExitCode: exitCode, FinishedAt: metav1.NewTime(now)}
	if reason == StartError {
		if cs.State.Running != nil || cs.LastTerminationState.Terminated != nil {
			cs.RestartCount++
		}
		exit.ExitCode = 128
		exit.StartedAt = metav1.NewTime(time.Unix(0, 0))
	} else if running := cs.State.Running; running != nil {
		exit.StartedAt = running.StartedAt
	}
	cs.LastTerminationState = corev1.ContainerState{Terminated: exit}
}

// ResolveExitCode checks the code against the termination the walk describes.
func ResolveExitCode(reason string, stated *int32) (int32, error) {
	if stated == nil {
		return DefaultExitCode, nil
	}
	if reason == "" {
		return 0, fmt.Errorf("an exit code needs the reason for the observed exit")
	}
	if reason == StartError {
		return 0, fmt.Errorf("a failed start never ran, so it keeps exit code 128 and takes no stated code")
	}
	if *stated < 0 || *stated > 255 {
		return 0, fmt.Errorf("exit code %d is outside the 0 to 255 a process returns", *stated)
	}
	return *stated, nil
}
