package autoscaler

import (
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestRawEffectiveComponentBounds(t *testing.T) {
	minimumOne := Defaults{MinReplicas: ptr.To(1)}
	cases := []struct {
		name     string
		ext      *v1beta1.ComponentExtensionSpec
		defaults Defaults
		want     Bounds
	}{
		{"nil spec, configured minimum", nil, minimumOne, Bounds{Min: 1, Max: 1}},
		{"omitted bounds, configured minimum", &v1beta1.ComponentExtensionSpec{}, minimumOne, Bounds{Min: 1, Max: 1}},
		{"nil spec, no minimum", nil, Defaults{}, Bounds{Min: 0, Max: 0}},
		{"omitted bounds, no minimum", &v1beta1.ComponentExtensionSpec{}, Defaults{}, Bounds{Min: 0, Max: 0}},
		{"configured minimum of two", &v1beta1.ComponentExtensionSpec{}, Defaults{MinReplicas: ptr.To(2)}, Bounds{Min: 2, Max: 2}},
		{"min zero is preserved", &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(0), MaxReplicas: 4}, minimumOne, Bounds{Min: 0, Max: 4}},
		{"scale to zero with an omitted maximum", &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(0)}, Defaults{MinReplicas: ptr.To(3)}, Bounds{Min: 0, Max: 3}},
		{"max zero clamps up to min", &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2)}, minimumOne, Bounds{Min: 2, Max: 2}},
		{"max below min clamps up", &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3), MaxReplicas: 2}, minimumOne, Bounds{Min: 3, Max: 3}},
		{"declared band passes through", &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2), MaxReplicas: 8}, Defaults{}, Bounds{Min: 2, Max: 8}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := RawEffectiveComponentBounds(tc.ext, tc.defaults); got != tc.want {
				t.Fatalf("RawEffectiveComponentBounds = %+v, want %+v", got, tc.want)
			}
		})
	}

	// Only a Deployment with a KEDA scaler can use an explicit minimum of zero.
	ext := &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(0), MaxReplicas: 4}
	if got := EffectiveComponentBounds(ext, minimumOne); got.Min != 1 {
		t.Fatalf("EffectiveComponentBounds takes the configured minimum, got %+v", got)
	}
	if got := RawEffectiveComponentBounds(ext, minimumOne); got.Min != 0 {
		t.Fatalf("RawEffectiveComponentBounds must keep min 0, got %+v", got)
	}
}

func TestMinReplicasComesFromTheDeployBlock(t *testing.T) {
	ext := &v1beta1.ComponentExtensionSpec{MaxReplicas: 4}
	hpa := &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA}

	minR, maxR, minSet := minMaxReplicas(ext, Defaults{MinReplicas: ptr.To(2)})
	if minR != 2 || maxR != 4 || !minSet {
		t.Fatalf("configured minimum: got min %d max %d set %v, want 2 4 true", minR, maxR, minSet)
	}
	minR, maxR, minSet = minMaxReplicas(ext, Defaults{})
	if minR != 0 || maxR != 4 || minSet {
		t.Fatalf("no minimum: got min %d max %d set %v, want 0 4 false", minR, maxR, minSet)
	}

	minR, maxR, err := rawMinMaxReplicas(ext, hpa, Defaults{MinReplicas: ptr.To(2)})
	if err != nil || minR != 2 || maxR != 4 {
		t.Fatalf("raw configured minimum: got min %d max %d err %v", minR, maxR, err)
	}
	if _, _, err := rawMinMaxReplicas(ext, hpa, Defaults{}); err == nil || err.Error() != noMinReplicas {
		t.Fatalf("raw HPA without a minimum must refuse naming the field, got %v", err)
	}
	if _, _, err := rawMinMaxReplicas(&v1beta1.ComponentExtensionSpec{}, nil, Defaults{}); err != nil {
		t.Fatalf("a Component without a scaler needs no minimum, got %v", err)
	}
}
