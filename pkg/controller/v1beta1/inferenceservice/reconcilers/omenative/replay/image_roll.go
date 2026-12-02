package replay

import (
	"cmp"
	"context"
	"fmt"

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
func applyInPlaceImageRoll(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	lc := ir.Spec.Lifecycle
	if m.workers != 0 || lc == nil || lc.UpdateStrategy == nil ||
		(lc.UpdateStrategy.Type != v1beta1.UpdateStrategyInPlaceIfPossible && lc.UpdateStrategy.Type != v1beta1.UpdateStrategyInPlaceOnly) {
		return "", fmt.Errorf("replay: %s needs single-pod Instances with an in-place update strategy", ev.ID)
	}
	if m.target == nil || !m.target.projectedOn(ir) || m.current == nil || m.current.image == m.target.image {
		return "", fmt.Errorf("replay: %s needs a projected image change on %s", ev.ID, m.component)
	}
	m.imageRoll = true
	return fmt.Sprintf("component=%s image=%s", m.component, m.target.image), nil
}

func applyImageRestarted(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	p, err := m.podAtOrdinal(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(m.component, *p)
	pod := &corev1.Pod{}
	if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, pod); err != nil {
		return "", err
	}
	if ev.Args.UID != "" && string(pod.UID) != ev.Args.UID {
		return "", fmt.Errorf("replay: %s has UID %s, expected %s", name, pod.UID, ev.Args.UID)
	}
	if p.imagePatchUID == "" || pod.UID != p.imagePatchUID || pod.Annotations[constants.InferenceServiceInPlaceImageTransitionAnnotationKey] == "" ||
		pod.Spec.Containers[0].Image != p.version.image {
		return "", fmt.Errorf("replay: %s needs the replica to patch the image on pod %s first", ev.ID, name)
	}
	if p.kubeletStopped || p.terminating || pod.Spec.NodeName == "" || p.runner.State.Running == nil {
		return "", fmt.Errorf("replay: %s needs a running container on a live, bound pod", ev.ID)
	}
	now := d.clock.Now()
	at := metav1.NewTime(now)
	p.runner.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		StartedAt: p.runner.State.Running.StartedAt, FinishedAt: at,
	}}
	p.runner.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at}}
	p.runner.Image = cmp.Or(ev.Args.Image, pod.Spec.Containers[0].Image)
	p.runner.RestartCount++
	p.imagePatchUID = ""
	setReadinessCondition(&p.ready, &p.readyAt, false, now)
	if p.probe != nil && p.probe.ready.Status != corev1.ConditionFalse {
		p.probe.ready = podCondition(corev1.PodReady, false, now)
	}
	setReadinessCondition(&p.runner.Ready, &p.containersReadyAt, false, now)
	p.probeReady = false
	return fmt.Sprintf("pod=%s image=%s restarts=%d", name, p.runner.Image, p.runner.RestartCount), nil
}
