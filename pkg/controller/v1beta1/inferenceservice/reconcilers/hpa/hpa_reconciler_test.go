package hpa

import (
	"context"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	settings "sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig/testdata"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/ownedscaler"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestAutoscalerWithoutMetricsUsesTheInstalledCPUTarget(t *testing.T) {
	target := autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "engine"}
	for _, tc := range []struct {
		name       string
		cm         *v1.ConfigMap
		wantMetric bool
	}{
		{"shipped", settings.ShippedConfigMap(t), true},
		{"earlier installation", settings.EarlierConfigMap(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := controllerconfig.ParseDeployConfig(tc.cm)
			require.NoError(t, err)
			hpa := createHPA(metav1.ObjectMeta{}, target, nil, 1, 3, cfg.DefaultCPUUtilizationPercent)
			if !tc.wantMetric {
				require.Empty(t, hpa.Spec.Metrics)
				return
			}
			require.Len(t, hpa.Spec.Metrics, 1)
			require.Equal(t, autoscalingv2.ResourceMetricSourceType, hpa.Spec.Metrics[0].Type)
			resource := hpa.Spec.Metrics[0].Resource
			require.NotNil(t, resource)
			require.Equal(t, autoscalingv2.UtilizationMetricType, resource.Target.Type)
			require.Equal(t, v1.ResourceCPU, resource.Name)
			require.Equal(t, ptr.To[int32](80), resource.Target.AverageUtilization)
		})
	}
}

// TestCreateHPA_IRScaleTarget verifies the IR-managed wiring: when the
// caller passes an InferenceReplica scaleTargetRef and a nil HPAAutoscaler,
// the generator emits an HPA targeting the IR with the default CPU=80% metric.
func TestCreateHPA_IRScaleTarget(t *testing.T) {
	componentMeta := metav1.ObjectMeta{
		Name:      "foo-engine",
		Namespace: "ns",
	}
	scaleTargetRef := autoscalingv2.CrossVersionObjectReference{
		APIVersion: "ome.io/v1beta1",
		Kind:       "InferenceReplica",
		Name:       "foo-engine",
	}

	got := createHPA(componentMeta, scaleTargetRef, nil, 1, 5, ptr.To[int32](80))

	if diff := cmp.Diff(scaleTargetRef, got.Spec.ScaleTargetRef); diff != "" {
		t.Errorf("ScaleTargetRef mismatch (-want +got): %s", diff)
	}
	if got.Spec.MinReplicas == nil || *got.Spec.MinReplicas != 1 {
		t.Errorf("MinReplicas: want 1, got %v", got.Spec.MinReplicas)
	}
	if got.Spec.MaxReplicas != 5 {
		t.Errorf("MaxReplicas: want 5, got %d", got.Spec.MaxReplicas)
	}
	if len(got.Spec.Metrics) != 1 {
		t.Fatalf("Expected 1 default metric, got %d", len(got.Spec.Metrics))
	}
	m := got.Spec.Metrics[0]
	if m.Type != autoscalingv2.ResourceMetricSourceType {
		t.Errorf("Expected Resource metric, got %v", m.Type)
	}
	if m.Resource == nil || m.Resource.Name != v1.ResourceCPU {
		t.Errorf("Expected default Resource=cpu, got %+v", m.Resource)
	}
	if m.Resource.Target.AverageUtilization == nil || *m.Resource.Target.AverageUtilization != 80 {
		t.Errorf("Expected default AverageUtilization=80, got %v", m.Resource.Target.AverageUtilization)
	}
	if got.Spec.Behavior == nil {
		t.Error("Expected non-nil Behavior (empty stub), got nil")
	}
}

// TestCreateHPA_CustomMetrics verifies that custom Metrics (Object,
// External, etc.) on HPAAutoscaler are forwarded verbatim, displacing the
// default CPU=80% fallback. Two metrics included so the test catches any
// accidental single-element collapse.
func TestCreateHPA_CustomMetrics(t *testing.T) {
	componentMeta := metav1.ObjectMeta{Name: "foo-engine", Namespace: "ns"}
	scaleTargetRef := autoscalingv2.CrossVersionObjectReference{
		APIVersion: "ome.io/v1beta1",
		Kind:       "InferenceReplica",
		Name:       "foo-engine",
	}
	avg := int32(60)
	memUtil := int32(75)
	hpaSpec := &v1beta1.HPAAutoscaler{
		Metrics: []autoscalingv2.MetricSpec{
			{
				Type: autoscalingv2.ResourceMetricSourceType,
				Resource: &autoscalingv2.ResourceMetricSource{
					Name: v1.ResourceCPU,
					Target: autoscalingv2.MetricTarget{
						Type:               autoscalingv2.UtilizationMetricType,
						AverageUtilization: &avg,
					},
				},
			},
			{
				Type: autoscalingv2.ResourceMetricSourceType,
				Resource: &autoscalingv2.ResourceMetricSource{
					Name: v1.ResourceMemory,
					Target: autoscalingv2.MetricTarget{
						Type:               autoscalingv2.UtilizationMetricType,
						AverageUtilization: &memUtil,
					},
				},
			},
		},
	}

	got := createHPA(componentMeta, scaleTargetRef, hpaSpec, 2, 8, ptr.To[int32](80))

	if diff := cmp.Diff(hpaSpec.Metrics, got.Spec.Metrics); diff != "" {
		t.Errorf("Metrics not passed verbatim (-want +got): %s", diff)
	}
}

// TestCreateHPA_Behavior verifies that the HPA Behavior block is forwarded
// verbatim. The Behavior field exists on the generated HPA only when the
// caller supplies one; absent caller-supplied Behavior the generator emits
// an empty stub (preserves legacy semantics).
func TestCreateHPA_Behavior(t *testing.T) {
	componentMeta := metav1.ObjectMeta{Name: "foo-engine", Namespace: "ns"}
	scaleTargetRef := autoscalingv2.CrossVersionObjectReference{
		APIVersion: "ome.io/v1beta1",
		Kind:       "InferenceReplica",
		Name:       "foo-engine",
	}
	stabilization := int32(300)
	behavior := &autoscalingv2.HorizontalPodAutoscalerBehavior{
		ScaleDown: &autoscalingv2.HPAScalingRules{
			StabilizationWindowSeconds: &stabilization,
		},
	}
	hpaSpec := &v1beta1.HPAAutoscaler{
		Behavior: behavior,
	}

	got := createHPA(componentMeta, scaleTargetRef, hpaSpec, 1, 3, nil)

	if diff := cmp.Diff(behavior, got.Spec.Behavior); diff != "" {
		t.Errorf("Behavior not passed verbatim (-want +got): %s", diff)
	}
}

func TestMatchesComparesManagedMetadataSpecAndController(t *testing.T) {
	assert.True(t, kind.Matches(
		&autoscalingv2.HorizontalPodAutoscaler{
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{},
		},
		&autoscalingv2.HorizontalPodAutoscaler{
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{},
		}))

	assert.False(t, kind.Matches(
		&autoscalingv2.HorizontalPodAutoscaler{
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		},
		&autoscalingv2.HorizontalPodAutoscaler{
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](4)},
		}))

	assert.False(t, kind.Matches(
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.AutoscalerClass: "hpa"}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		},
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.AutoscalerClass: "external"}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		}))

	assert.False(t, kind.Matches(
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		},
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.AutoscalerClass: "external"}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		}))

	assert.True(t, kind.Matches(
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.AutoscalerClass: "hpa"}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		},
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.AutoscalerClass: "hpa"}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		}))

	assert.True(t, kind.Matches(
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		},
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		}))

	assert.False(t, kind.Matches(
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"unrelated": "true"}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		},
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"unrelated": "false"}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		}))

	assert.False(t, kind.Matches(
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"component": "engine"}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		},
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"component": "decoder"}},
			Spec:       autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		}))

	assert.True(t, kind.Matches(
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{
				Labels:      map[string]string{"component": "engine"},
				Annotations: map[string]string{"example.com/managed": "true"},
			},
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		},
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					"component":            "engine",
					"example.com/injected": "keep",
				},
				Annotations: map[string]string{
					"example.com/managed":  "true",
					"example.com/injected": "keep",
				},
			},
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: ptr.To[int32](3)},
		}))

	controller := true
	desiredOwner := metav1.OwnerReference{
		APIVersion: "ome.io/v1beta1",
		Kind:       "InferenceService",
		Name:       "demo",
		UID:        "isvc-uid",
		Controller: &controller,
	}
	staleOwner := desiredOwner
	staleOwner.Name = "stale"
	assert.False(t, kind.Matches(
		&autoscalingv2.HorizontalPodAutoscaler{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{desiredOwner}}},
		&autoscalingv2.HorizontalPodAutoscaler{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{staleOwner}}},
	))

	nonControllerOwner := desiredOwner
	nonControllerOwner.Controller = nil
	assert.True(t, kind.Matches(
		&autoscalingv2.HorizontalPodAutoscaler{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{desiredOwner}}},
		&autoscalingv2.HorizontalPodAutoscaler{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{desiredOwner, nonControllerOwner}}},
	))
}

func TestHPAReconcilerUpdatePreservesUnmanagedMetadata(t *testing.T) {
	controller := true
	owner := metav1.OwnerReference{
		APIVersion: v1beta1.SchemeGroupVersion.String(),
		Kind:       "InferenceService",
		Name:       "demo",
		UID:        "isvc-uid",
		Controller: &controller,
	}
	nonController := owner
	nonController.Name = "observer"
	nonController.UID = "observer-uid"
	nonController.Controller = nil

	existing := &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "demo-engine",
			Namespace:   "test-ns",
			UID:         "hpa-uid",
			Labels:      map[string]string{"component": "decoder", "example.com/injected": "keep"},
			Annotations: map[string]string{"example.com/managed": "old", "example.com/injected": "keep"},
			Finalizers:  []string{"example.com/finalizer"},
			OwnerReferences: []metav1.OwnerReference{
				owner,
				nonController,
			},
		},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{MaxReplicas: 3},
	}
	desired := &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{
			Name:            existing.Name,
			Namespace:       existing.Namespace,
			Labels:          map[string]string{"component": "engine"},
			Annotations:     map[string]string{"example.com/managed": "new"},
			OwnerReferences: []metav1.OwnerReference{owner},
		},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{MaxReplicas: 5},
	}

	cl := fakeclient.New(t, fakeclient.WithObjects(existing))
	r := ownedscaler.New(cl, kind, desired)
	if err := r.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}

	got := &autoscalingv2.HorizontalPodAutoscaler{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: existing.Namespace, Name: existing.Name}, got); err != nil {
		t.Fatal(err)
	}
	assert.Equal(t, int32(5), got.Spec.MaxReplicas)
	assert.Equal(t, "engine", got.Labels["component"])
	assert.Equal(t, "keep", got.Labels["example.com/injected"])
	assert.Equal(t, "new", got.Annotations["example.com/managed"])
	assert.Equal(t, "keep", got.Annotations["example.com/injected"])
	assert.Equal(t, []string{"example.com/finalizer"}, got.Finalizers)
	assert.Contains(t, got.OwnerReferences, nonController)
}

func TestHPAReconcilerRejectsForeignController(t *testing.T) {
	controller := true
	expectedOwner := metav1.OwnerReference{
		APIVersion: "ome.io/v1beta1",
		Kind:       "InferenceService",
		Name:       "demo",
		UID:        "expected-uid",
		Controller: &controller,
	}
	foreignOwner := expectedOwner
	foreignOwner.Name = "other"
	foreignOwner.UID = "foreign-uid"

	tests := []struct {
		name   string
		owners []metav1.OwnerReference
	}{
		{name: "ownerless"},
		{name: "different controller", owners: []metav1.OwnerReference{foreignOwner}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			desired := &autoscalingv2.HorizontalPodAutoscaler{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:       "test-ns",
					Name:            "demo-engine",
					OwnerReferences: []metav1.OwnerReference{expectedOwner},
				},
			}
			existing := desired.DeepCopy()
			existing.UID = types.UID("hpa-uid")
			existing.OwnerReferences = tt.owners

			cl := fakeclient.New(t, fakeclient.WithObjects(existing))
			r := ownedscaler.New(cl, kind, desired)

			err := r.Reconcile(context.Background())
			assert.ErrorContains(t, err, "not controlled by expected owner")

			got := &autoscalingv2.HorizontalPodAutoscaler{}
			if err := cl.Get(context.Background(), types.NamespacedName{Namespace: desired.Namespace, Name: desired.Name}, got); err != nil {
				t.Fatal(err)
			}
			assert.Equal(t, tt.owners, got.OwnerReferences)
		})
	}
}

// TestMatchesIgnoresServerDefaultedBehavior holds the no-write rule: OME's
// HPA carries a nil or empty spec.behavior, while the live HPA always has the
// apiserver-defaulted scaleUp and scaleDown policies. kind.Matches must read
// that as equal (the reconciler reports Existed, not Update) and still catch a
// real spec difference.
func TestMatchesIgnoresServerDefaultedBehavior(t *testing.T) {
	stab := int32(300)
	selectPolicy := autoscalingv2.MaxChangePolicySelect
	// The block the apiserver injects when behavior is omitted.
	serverDefaulted := &autoscalingv2.HorizontalPodAutoscalerBehavior{
		ScaleDown: &autoscalingv2.HPAScalingRules{
			StabilizationWindowSeconds: &stab,
			SelectPolicy:               &selectPolicy,
		},
	}

	baseSpec := func(behavior *autoscalingv2.HorizontalPodAutoscalerBehavior) autoscalingv2.HorizontalPodAutoscalerSpec {
		return autoscalingv2.HorizontalPodAutoscalerSpec{
			MinReplicas: ptr.To[int32](1),
			MaxReplicas: 5,
			Behavior:    behavior,
		}
	}

	t.Run("nil desired behavior ignores server default -> equal", func(t *testing.T) {
		desired := &autoscalingv2.HorizontalPodAutoscaler{Spec: baseSpec(nil)}
		existing := &autoscalingv2.HorizontalPodAutoscaler{Spec: baseSpec(serverDefaulted)}
		assert.True(t, kind.Matches(desired, existing),
			"a steady HPA with only server-defaulted behavior must report Existed")
	})

	t.Run("empty-stub desired behavior ignores server default -> equal", func(t *testing.T) {
		desired := &autoscalingv2.HorizontalPodAutoscaler{
			Spec: baseSpec(&autoscalingv2.HorizontalPodAutoscalerBehavior{}),
		}
		existing := &autoscalingv2.HorizontalPodAutoscaler{Spec: baseSpec(serverDefaulted)}
		assert.True(t, kind.Matches(desired, existing),
			"empty-stub behavior (createHPA default) must still report Existed")
	})

	t.Run("real spec diff still detected despite server-defaulted behavior", func(t *testing.T) {
		desired := &autoscalingv2.HorizontalPodAutoscaler{Spec: baseSpec(nil)}
		existing := &autoscalingv2.HorizontalPodAutoscaler{
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
				MinReplicas: ptr.To[int32](2), // drift
				MaxReplicas: 5,
				Behavior:    serverDefaulted,
			},
		}
		assert.False(t, kind.Matches(desired, existing),
			"a real MinReplicas drift must report Update even when behavior is server-defaulted")
	})

	t.Run("explicit desired behavior is compared, not ignored", func(t *testing.T) {
		desired := &autoscalingv2.HorizontalPodAutoscaler{Spec: baseSpec(serverDefaulted)}
		existing := &autoscalingv2.HorizontalPodAutoscaler{
			Spec: baseSpec(&autoscalingv2.HorizontalPodAutoscalerBehavior{
				ScaleDown: &autoscalingv2.HPAScalingRules{StabilizationWindowSeconds: ptr.To[int32](60)},
			}),
		}
		assert.False(t, kind.Matches(desired, existing),
			"a managed (non-empty) behavior block must still be compared")
	})

	t.Run("does not mutate inputs", func(t *testing.T) {
		desired := &autoscalingv2.HorizontalPodAutoscaler{Spec: baseSpec(nil)}
		existing := &autoscalingv2.HorizontalPodAutoscaler{Spec: baseSpec(serverDefaulted)}
		_ = kind.Matches(desired, existing)
		assert.NotNil(t, existing.Spec.Behavior, "kind.Matches must not mutate the existing HPA")
	})
}

// The deploy settings supply the CPU target.

func TestCreateHPA_CPUTargetFromTheDeployBlock(t *testing.T) {
	componentMeta := metav1.ObjectMeta{Name: "foo-engine", Namespace: "ns"}
	scaleTargetRef := autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "foo-engine"}

	got := createHPA(componentMeta, scaleTargetRef, nil, 1, 5, ptr.To[int32](60))
	if len(got.Spec.Metrics) != 1 || got.Spec.Metrics[0].Resource == nil || got.Spec.Metrics[0].Resource.Name != v1.ResourceCPU ||
		*got.Spec.Metrics[0].Resource.Target.AverageUtilization != 60 {
		t.Fatalf("configured target 60: got metrics %+v", got.Spec.Metrics)
	}

	bare := createHPA(componentMeta, scaleTargetRef, nil, 1, 5, nil)
	if len(bare.Spec.Metrics) != 0 {
		t.Fatalf("no configured target: want no metric, got %+v", bare.Spec.Metrics)
	}
	live := bare.DeepCopy()
	live.Spec.Metrics = defaultHPAMetrics(ptr.To[int32](80))
	if !specEqual(bare, live) {
		t.Fatal("a server-defaulted metric must not read as a change when OME writes none")
	}
}
