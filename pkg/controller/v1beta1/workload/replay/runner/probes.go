package runner

import (
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// AdmitReadinessProbes keeps the two readiness rules the API server applies on
// creation. A probe names exactly one action, and an unset timeout reads as one second.
func AdmitReadinessProbes(pod *corev1.Pod) error {
	containers := field.NewPath("spec", "containers")
	var invalid field.ErrorList
	for i := range pod.Spec.Containers {
		probe := pod.Spec.Containers[i].ReadinessProbe
		if probe == nil {
			continue
		}
		actions := 0
		for _, set := range []bool{probe.Exec != nil, probe.HTTPGet != nil, probe.TCPSocket != nil, probe.GRPC != nil} {
			if set {
				actions++
			}
		}
		if actions != 1 {
			invalid = append(invalid, field.Invalid(containers.Index(i).Child("readinessProbe"), "", "must name exactly one action"))
		}
	}
	if len(invalid) != 0 {
		return apierrors.NewInvalid(corev1.SchemeGroupVersion.WithKind("Pod").GroupKind(), pod.Name, invalid)
	}
	for i := range pod.Spec.Containers {
		probe := pod.Spec.Containers[i].ReadinessProbe
		if probe == nil {
			continue
		}
		if probe.TimeoutSeconds == 0 {
			admitted := probe.DeepCopy()
			admitted.TimeoutSeconds = 1
			pod.Spec.Containers[i].ReadinessProbe = admitted
		}
	}
	return nil
}
