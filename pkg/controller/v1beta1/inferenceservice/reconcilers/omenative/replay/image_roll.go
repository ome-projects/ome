package replay

import (
	"cmp"
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

const (
	inPlaceImageRoll = "member.inPlaceImageRoll"
	imageRestarted   = "pod.imageRestarted"
)

func validateImageRollEvent(ev TimelineEvent) error {
	if ev.Args.Component == "" || ev.Variant != "" {
		return fmt.Errorf("replay: %s needs a component and takes no variant", ev.ID)
	}
	if ev.ID == imageRestarted && (ev.Args.Index == nil || *ev.Args.Index < 0 || ev.Args.Ordinal == nil || *ev.Args.Ordinal < 0) {
		return fmt.Errorf("replay: %s needs a nonnegative index and ordinal", ev.ID)
	}
	return nil
}

// The replica chooses which pod to patch and when to start the next Instance.
// The walk supplies the kubelet reports between those passes.
func applyInPlaceImageRoll(ctx context.Context, d *driver, event TimelineEvent) (string, error) {
	member, err := requireMember(d, event)
	if err != nil {
		return "", err
	}
	replica, err := d.replica(ctx, member.component)
	if err != nil {
		return "", err
	}
	if !member.supportsInPlaceImageRoll(replica) {
		return "", fmt.Errorf("replay: %s needs single-pod Instances with an in-place update strategy", event.ID)
	}
	if !member.hasProjectedImageChange(replica) {
		return "", fmt.Errorf("replay: %s needs a projected image change on %s", event.ID, member.component)
	}
	member.imageRoll = true
	return fmt.Sprintf("component=%s image=%s", member.component, member.target.image), nil
}

// Only a single-pod Instance with an explicit in-place strategy can roll its image this way.
func (m *member) supportsInPlaceImageRoll(replica *v1beta1.InferenceReplica) bool {
	if m.workers != 0 {
		return false
	}
	lifecycle := replica.Spec.Lifecycle
	if lifecycle == nil || lifecycle.UpdateStrategy == nil {
		return false
	}
	strategy := lifecycle.UpdateStrategy.Type
	return strategy == v1beta1.UpdateStrategyInPlaceIfPossible || strategy == v1beta1.UpdateStrategyInPlaceOnly
}

// The replica must carry the target template, and the current version must use a different image.
func (m *member) hasProjectedImageChange(replica *v1beta1.InferenceReplica) bool {
	if !m.target.projectedOn(replica) {
		return false
	}
	return m.current != nil && m.current.image != m.target.image
}

// The kubelet reports the restart of the container whose image the replica patched.
func applyImageRestarted(ctx context.Context, d *driver, event TimelineEvent) (string, error) {
	member, err := requireMember(d, event)
	if err != nil {
		return "", err
	}
	state, err := member.podAtOrdinal(event)
	if err != nil {
		return "", err
	}
	name := d.podName(member.component, *state)
	pod := &corev1.Pod{}
	if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, pod); err != nil {
		return "", err
	}
	if event.Args.UID != "" && string(pod.UID) != event.Args.UID {
		return "", fmt.Errorf("replay: %s has UID %s, expected %s", name, pod.UID, event.Args.UID)
	}
	if !state.hasMatchingImagePatch(pod) {
		return "", fmt.Errorf("replay: %s needs the replica to patch the image on pod %s first", event.ID, name)
	}
	if !state.canReportContainerRestart(pod) {
		return "", fmt.Errorf("replay: %s needs a running container on a live, bound pod", event.ID)
	}
	state.recordImageRestart(d.clock.Now(), cmp.Or(event.Args.Image, pod.Spec.Containers[0].Image))
	return fmt.Sprintf("pod=%s image=%s restarts=%d", name, state.runner.Image, state.runner.RestartCount), nil
}

// The patched pod must still carry the transition annotation and request the target image.
func (p *podState) hasMatchingImagePatch(pod *corev1.Pod) bool {
	if p.imagePatchUID == "" || pod.UID != p.imagePatchUID {
		return false
	}
	return pod.Annotations[constants.InferenceServiceInPlaceImageTransitionAnnotationKey] != "" &&
		pod.Spec.Containers[0].Image == p.version.image
}

// A restart report needs a live kubelet and a running container on its assigned node.
func (p *podState) canReportContainerRestart(pod *corev1.Pod) bool {
	if p.kubeletStopped || p.terminating {
		return false
	}
	return pod.Spec.NodeName != "" && p.runner.State.Running != nil
}

// One image patch accounts for one restart. The new container must pass its readiness checks again.
func (p *podState) recordImageRestart(now time.Time, image string) {
	at := metav1.NewTime(now)
	p.runner.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		StartedAt: p.runner.State.Running.StartedAt, FinishedAt: at,
	}}
	p.runner.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at}}
	p.runner.Image = image
	p.runner.RestartCount++
	p.imagePatchUID = ""
	setReadinessCondition(&p.ready, &p.readyAt, false, now)
	if p.probe != nil && p.probe.ready.Status != corev1.ConditionFalse {
		p.probe.ready = podCondition(corev1.PodReady, false, now)
	}
	setReadinessCondition(&p.runner.Ready, &p.containersReadyAt, false, now)
	p.probeReady = false
}
