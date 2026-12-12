package replay

import (
	"cmp"
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/constants"
)

const imageRestarted = "pod.imageRestarted"

func validateImageRestart(ev TimelineEvent) error {
	ref, err := requirePod(ev)
	if err != nil {
		return err
	}
	switch {
	case ev.Variant != "":
		return fmt.Errorf("replay: %s takes no variant", ev.ID)
	case ref.Index < 0 || ref.Ordinal < 0:
		return fmt.Errorf("replay: %s needs a nonnegative pod index and ordinal", ev.ID)
	case strings.TrimSpace(ev.Args.Image) != ev.Args.Image:
		return fmt.Errorf("replay: %s: the reported image has leading or trailing whitespace", ev.ID)
	}
	return nil
}

// rememberImagePatch records the runner image a write patched into a
// pod under an in-place image transition. The restart event reads the
// record, so a write under a different transition empties it first.
func (d *driver) rememberImagePatch(before, after *corev1.Pod) {
	if d.imagePatches == nil {
		return
	}
	d.emptyImagePatchForChangedTransition(before, after)
	if image := d.changedRunnerImage(before, after); image != "" {
		d.imagePatches[after.UID] = image
	}
}

// emptyImagePatchForChangedTransition empties a remembered image when
// the write moved the pod to a different transition. The entry itself
// stays, as it does after a restart.
func (d *driver) emptyImagePatchForChangedTransition(before, after *corev1.Pod) {
	remembered := d.imagePatches[after.UID]
	if remembered != "" && imageTransition(after) != imageTransition(before) {
		d.imagePatches[after.UID] = ""
	}
}

// changedRunnerImage returns the runner image a write changed under a
// transition, or empty when the write changed no runner image there.
func (d *driver) changedRunnerImage(before, after *corev1.Pod) string {
	if imageTransition(after) == "" {
		return ""
	}
	runner := d.containerName()
	image := podImage(after, runner)
	if image == "" || image == podImage(before, runner) {
		return ""
	}
	return image
}

func imageTransition(pod *corev1.Pod) string {
	return pod.Annotations[constants.InferenceServiceInPlaceImageTransitionAnnotationKey]
}

// A restart consumes the remembered image after the status write succeeds.
// The kubelet can report a different image from the one in the pod spec.
func applyImageRestarted(requestContext context.Context, d *driver, event TimelineEvent) (string, error) {
	pod, err := readMatchingRestartPod(requestContext, d, event)
	if err != nil {
		return "", err
	}
	runner := d.containerName()
	image, err := d.patchedImageForRestart(event, pod, runner)
	if err != nil {
		return "", err
	}
	if !liveBoundRunningPod(pod) {
		return "", fmt.Errorf("replay: %s needs a live, bound, running pod", event.ID)
	}
	status := runningContainerStatus(pod, runner)
	if status == nil {
		return "", fmt.Errorf("replay: %s needs a running container %s on pod %s", event.ID, runner, pod.Name)
	}
	detail := recordPodImageRestart(pod, status, event.Args.Image, image, metav1.NewTime(d.clock.Now()))
	if err := d.staging(func() error { return d.cli.Status().Update(requestContext, pod) }); err != nil {
		return "", err
	}
	d.imagePatches[pod.UID] = ""
	return detail, nil
}

func readMatchingRestartPod(requestContext context.Context, d *driver, event TimelineEvent) (*corev1.Pod, error) {
	podReference, err := requirePod(event)
	if err != nil {
		return nil, err
	}
	pod, err := d.getPod(requestContext, d.podName(podReference))
	if err != nil {
		return nil, err
	}
	if event.Args.UID != "" && event.Args.UID != string(pod.UID) {
		return nil, fmt.Errorf("replay: %s has UID %s, expected %s", pod.Name, pod.UID, event.Args.UID)
	}
	return pod, nil
}

// patchedImageForRestart returns the image remembered for a pod when
// the pod still carries it under a transition. A restart before that
// patch has nothing to restart onto, so it fails the event.
func (d *driver) patchedImageForRestart(event TimelineEvent, pod *corev1.Pod, runner string) (string, error) {
	image := d.imagePatches[pod.UID]
	patched := image != "" && image == podImage(pod, runner) && imageTransition(pod) != ""
	if !patched {
		return "", fmt.Errorf("replay: %s needs the replica to patch the image on pod %s first", event.ID, pod.Name)
	}
	return image, nil
}

func liveBoundRunningPod(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp == nil && pod.Spec.NodeName != "" && pod.Status.Phase == corev1.PodRunning
}

// runningContainerStatus returns the first status of the named
// container that reports it running, or nil when none does.
func runningContainerStatus(pod *corev1.Pod, runner string) *corev1.ContainerStatus {
	for index := range pod.Status.ContainerStatuses {
		status := &pod.Status.ContainerStatuses[index]
		if status.Name == runner && status.State.Running != nil {
			return status
		}
	}
	return nil
}

// The old run ends when the new run starts. The status update carries
// both the runner's restart and the resulting loss of readiness.
func recordPodImageRestart(pod *corev1.Pod, status *corev1.ContainerStatus, reported, patched string, now metav1.Time) string {
	status.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		StartedAt: status.State.Running.StartedAt, FinishedAt: now,
	}}
	status.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}}
	status.Image, status.Ready = cmp.Or(reported, patched), false
	status.RestartCount++
	reportImageRestartReadiness(pod, now)
	return fmt.Sprintf("pod=%s image=%s restarts=%d", pod.Name, status.Image, status.RestartCount)
}

func reportImageRestartReadiness(pod *corev1.Pod, now metav1.Time) {
	var unready []string
	for _, cs := range pod.Status.ContainerStatuses {
		if !cs.Ready {
			unready = append(unready, cs.Name)
		}
	}
	message := fmt.Sprintf(containersNotReadyMessage, unready)
	for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
		setPodCondition(pod, kind, corev1.ConditionFalse, now.Time)
		cond := findCondition(pod, kind)
		cond.Reason, cond.Message = containersNotReadyReason, message
	}
}
