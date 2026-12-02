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

func (d *driver) rememberImagePatch(before, after *corev1.Pod) {
	if d.imagePatches == nil {
		return
	}
	key := constants.InferenceServiceInPlaceImageTransitionAnnotationKey
	if d.imagePatches[after.UID] != "" && after.Annotations[key] != before.Annotations[key] {
		d.imagePatches[after.UID] = ""
	}
	if after.Annotations[key] == "" {
		return
	}
	runner := d.containerName()
	if image := podImage(after, runner); image != "" && image != podImage(before, runner) {
		d.imagePatches[after.UID] = image
	}
}

func applyImageRestarted(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	pod, err := d.getPod(ctx, d.podName(ref))
	if err != nil {
		return "", err
	}
	if ev.Args.UID != "" && ev.Args.UID != string(pod.UID) {
		return "", fmt.Errorf("replay: %s has UID %s, expected %s", pod.Name, pod.UID, ev.Args.UID)
	}
	runner := d.containerName()
	image := d.imagePatches[pod.UID]
	if image == "" || image != podImage(pod, runner) || pod.Annotations[constants.InferenceServiceInPlaceImageTransitionAnnotationKey] == "" {
		return "", fmt.Errorf("replay: %s needs the replica to patch the image on pod %s first", ev.ID, pod.Name)
	}
	if pod.DeletionTimestamp != nil || pod.Spec.NodeName == "" || pod.Status.Phase != corev1.PodRunning {
		return "", fmt.Errorf("replay: %s needs a live, bound, running pod", ev.ID)
	}
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.Name != runner || cs.State.Running == nil {
			continue
		}
		now := metav1.NewTime(d.clock.Now())
		cs.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			StartedAt: cs.State.Running.StartedAt, FinishedAt: now,
		}}
		cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}}
		cs.Image, cs.Ready = cmp.Or(ev.Args.Image, image), false
		cs.RestartCount++
		reportImageRestartReadiness(pod, now)
		detail := fmt.Sprintf("pod=%s image=%s restarts=%d", pod.Name, cs.Image, cs.RestartCount)
		if err := d.staging(func() error { return d.cli.Status().Update(ctx, pod) }); err != nil {
			return "", err
		}
		d.imagePatches[pod.UID] = ""
		return detail, nil
	}
	return "", fmt.Errorf("replay: %s needs a running container %s on pod %s", ev.ID, runner, pod.Name)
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
