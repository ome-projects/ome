package runner

import (
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// AdmitReadinessProbes keeps the two readiness rules the API server applies on
// creation. A probe names exactly one action, and an unset timeout reads as one second.
func AdmitReadinessProbes(pod *corev1.Pod) error {
	if invalid := readinessProbeActionErrors(pod.Spec.Containers); len(invalid) != 0 {
		return apierrors.NewInvalid(corev1.SchemeGroupVersion.WithKind("Pod").GroupKind(), pod.Name, invalid)
	}
	setUnsetReadinessProbeTimeouts(pod.Spec.Containers)
	return nil
}

// readinessProbeActionErrors returns one error for each readiness probe that
// names no action or more than one action, in container order.
func readinessProbeActionErrors(containers []corev1.Container) field.ErrorList {
	path := field.NewPath("spec", "containers")
	var invalid field.ErrorList
	for index := range containers {
		probe := containers[index].ReadinessProbe
		if probe == nil {
			continue
		}
		if readinessProbeActionCount(probe) != 1 {
			invalid = append(invalid, field.Invalid(path.Index(index).Child("readinessProbe"), "", "must name exactly one action"))
		}
	}
	return invalid
}

func readinessProbeActionCount(probe *corev1.Probe) int {
	actions := 0
	for _, set := range []bool{probe.Exec != nil, probe.HTTPGet != nil, probe.TCPSocket != nil, probe.GRPC != nil} {
		if set {
			actions++
		}
	}
	return actions
}

// setUnsetReadinessProbeTimeouts gives each unset readiness timeout one
// second on a copy, so the authored probe stays as written.
func setUnsetReadinessProbeTimeouts(containers []corev1.Container) {
	for index := range containers {
		probe := containers[index].ReadinessProbe
		if probe == nil {
			continue
		}
		if probe.TimeoutSeconds != 0 {
			continue
		}
		admitted := probe.DeepCopy()
		admitted.TimeoutSeconds = 1
		containers[index].ReadinessProbe = admitted
	}
}
