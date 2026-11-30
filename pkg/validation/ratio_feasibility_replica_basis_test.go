package validation

import (
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestComponentReplicaBasis_MinimumFromTheDeployBlock(t *testing.T) {
	spec := &v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}}
	if got := componentReplicaBasis(spec, v1beta1.EngineComponent, ptr.To(2)); got != 2 {
		t.Fatalf("configured minimum 2: got %d", got)
	}
	if got := componentReplicaBasis(spec, v1beta1.EngineComponent, nil); got != 1 {
		t.Fatalf("replica API count: want 1, got %d", got)
	}
}
