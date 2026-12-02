package deployment

import (
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
)

// shippedDeployDefaults supplies the Service and readiness probe settings used
// by these fixtures.
func shippedDeployDefaults() *controllerconfig.DeployConfig {
	return &controllerconfig.DeployConfig{
		DefaultContainerPort: ptr.To[int32](8080),
		DefaultReadinessProbe: &controllerconfig.ReadinessProbeDefaultsConfig{
			TimeoutSeconds: 1, PeriodSeconds: 10, SuccessThreshold: 1, FailureThreshold: 3,
		},
	}
}
