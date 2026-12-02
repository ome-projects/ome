package protocol

import (
	"strings"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// Member policies carry and validate the demand for each component.

func demandPolicy() *v1beta1.PlacementExecutionPolicy {
	p := executionPolicy()
	p.Demand = &v1beta1.PlacementDemandContract{Fingerprint: strings.Repeat("a", 64), Components: []v1beta1.PlacementComponentDemand{
		{Component: v1beta1.EngineComponent, RenderingHash: strings.Repeat("b", 64)},
	}}
	return p
}

// Member policy tests share execution settings.

func executionPolicy() *v1beta1.PlacementExecutionPolicy {
	return &v1beta1.PlacementExecutionPolicy{
		PlanID: "plan-a", Revision: 2, SourceUID: "source-a", ClusterUID: "cluster-a", PauseSurge: true,
	}
}
