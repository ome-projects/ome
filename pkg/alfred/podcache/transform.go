// Package podcache holds the transform Alfred's pod informer cache applies.
package podcache

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/constants"
)

// Transform strips the pod fields the snapshot never reads before
// they enter the informer cache. Caching every pod in a large cluster is
// Alfred's dominant memory cost; this keeps only scheduling-relevant state:
// labels, node name, node selector, priority, container resources, phase,
// conditions, start/deletion timestamps. A pod that requests TPUs also keeps the
// slice-provisioning annotation, which TPU slice moves read. A pod that
// requests GPUs or TPUs keeps its required node affinity and its tolerations,
// which say where it may run.
func Transform(obj interface{}) (interface{}, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	controllerOwner := metav1.GetControllerOf(pod)
	tpu := snapshot.PodTPURequest(pod) > 0
	accelerated := tpu || snapshot.PodGPURequest(pod) > 0
	sliceProvisioning, hasSliceProvisioning := pod.Annotations[constants.TPUSliceProvisioningAnnotationKey]
	var requiredNodeAffinity *corev1.NodeSelector
	if a := pod.Spec.Affinity; accelerated && a != nil && a.NodeAffinity != nil {
		requiredNodeAffinity = a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	}
	pod.ManagedFields = nil
	pod.Annotations = nil
	if tpu && hasSliceProvisioning {
		pod.Annotations = map[string]string{constants.TPUSliceProvisioningAnnotationKey: sliceProvisioning}
	}
	if controllerOwner == nil {
		pod.OwnerReferences = nil
	} else {
		pod.OwnerReferences = []metav1.OwnerReference{*controllerOwner}
	}

	trimContainers := func(containers []corev1.Container) {
		for i := range containers {
			c := &containers[i]
			c.Command = nil
			c.Args = nil
			c.Env = nil
			c.EnvFrom = nil
			c.VolumeMounts = nil
			c.VolumeDevices = nil
			c.Ports = nil
			c.Lifecycle = nil
			c.LivenessProbe = nil
			c.ReadinessProbe = nil
			c.StartupProbe = nil
			c.SecurityContext = nil
		}
	}
	trimContainers(pod.Spec.Containers)
	trimContainers(pod.Spec.InitContainers)
	pod.Spec.EphemeralContainers = nil
	pod.Spec.Volumes = nil
	pod.Spec.ImagePullSecrets = nil
	pod.Spec.Affinity = nil
	if requiredNodeAffinity != nil {
		pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: requiredNodeAffinity,
		}}
	}
	if !accelerated {
		pod.Spec.Tolerations = nil
	}

	pod.Status.ContainerStatuses = nil
	pod.Status.InitContainerStatuses = nil
	pod.Status.EphemeralContainerStatuses = nil
	return pod, nil
}
