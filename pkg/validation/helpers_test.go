package validation

import (
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// The rollout group pairs the engine and decoder for protocol checks.

func pairedGroup(progression string) v1beta1.RolloutGroup {
	g := v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
	}
	switch progression {
	case "blueGreen":
		g.BlueGreen = &v1beta1.GroupBlueGreen{}
	case "canary":
		g.Canary = &v1beta1.GroupCanary{}
	case "rollingUpdate":
		g.RollingUpdate = &v1beta1.GroupRollingUpdate{}
	case "policyRef-rollingUpdate":
		g.PolicyRef = &v1beta1.RolloutPolicyRef{Name: "paced", Progression: v1beta1.RolloutProgressionRollingUpdate}
	}
	return g
}
