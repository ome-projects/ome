package autoscaler

import (
	"context"
	"reflect"
	"testing"

	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	settings "sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig/testdata"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
)

func TestScalerWithoutAMinimumNeedsTheInstalledReplicaDefault(t *testing.T) {
	earlier := settings.EarlierConfigMap()
	key := "deploy.replicas.defaultMinReplicas"
	for _, tc := range []struct {
		name      string
		cm        *corev1.ConfigMap
		wantError bool
	}{
		{"earlier installation", earlier, false},
		{"minimum omitted from earlier settings", settings.WithValue(t, earlier, key, ""), true},
		{"minimum omitted from chart settings", settings.WithValue(t, settings.ChartDeployConfigMap(t, reflect.TypeFor[controllerconfig.DeployConfig]()), key, ""), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := controllerconfig.ParseDeployConfig(tc.cm)
			require.NoError(t, err)
			scheme := dispatchScheme(t)
			cl := fake.NewClientBuilder().WithScheme(scheme).Build()
			meta := rawDispatchComponentMeta()
			input := RawDispatchInput{Client: cl, Scheme: scheme, ISVC: rawDispatchISVC(), ComponentMeta: meta,
				ComponentExt: &v1beta1.ComponentExtensionSpec{}, ResolvedAutoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA},
				Defaults: DefaultsFromDeployConfig(cfg)}
			err = DispatchForRawComponent(t.Context(), input)
			if tc.wantError {
				message := settings.ErrorAfterStartup(t, settings.Rows(t)[key].Absent)
				require.EqualError(t, err, "DispatchForRawComponent: invalid replica bounds: "+message)
				t.Log(err)
				replica := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: "engine", UID: "engine-uid"}}
				err = DispatchForIRComponent(t.Context(), IRDispatchInput{IR: replica, ComponentExt: input.ComponentExt,
					ResolvedAutoscaler: input.ResolvedAutoscaler, Defaults: input.Defaults, Client: cl, Scheme: scheme})
				require.EqualError(t, err, "DispatchForIRComponent: "+message)
				return
			}
			require.NoError(t, err)
			hpa := &autoscalingv2.HorizontalPodAutoscaler{}
			require.NoError(t, cl.Get(t.Context(), client.ObjectKey{Namespace: meta.Namespace, Name: meta.Name}, hpa))
			require.Equal(t, ptr.To[int32](1), hpa.Spec.MinReplicas)
		})
	}
}

func rawDispatchISVC() *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo",
			Namespace: "test-ns",
			UID:       types.UID("isvc-uid-12345"),
		},
	}
}

func rawDispatchComponentMeta() metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:      "demo-engine",
		Namespace: "test-ns",
	}
}

func rawDispatchOwner() metav1.OwnerReference {
	return *metav1.NewControllerRef(rawDispatchISVC(), v1beta1.SchemeGroupVersion.WithKind("InferenceService"))
}

func rawDispatchComponentExt() *v1beta1.ComponentExtensionSpec {
	return &v1beta1.ComponentExtensionSpec{
		MinReplicas: ptr.To(2),
		MaxReplicas: 7,
	}
}

func rawDispatchHPAAutoscaler() *v1beta1.ComponentAutoscaler {
	return &v1beta1.ComponentAutoscaler{
		Class: v1beta1.AutoscalerHPA,
		HPA: &v1beta1.HPAAutoscaler{
			Metrics: []autoscalingv2.MetricSpec{
				{
					Type: autoscalingv2.ResourceMetricSourceType,
					Resource: &autoscalingv2.ResourceMetricSource{
						Name: corev1.ResourceMemory,
						Target: autoscalingv2.MetricTarget{
							Type:               autoscalingv2.UtilizationMetricType,
							AverageUtilization: ptr.To(int32(65)),
						},
					},
				},
			},
		},
	}
}

func rawDispatchKEDAAutoscaler() *v1beta1.ComponentAutoscaler {
	return &v1beta1.ComponentAutoscaler{
		Class: v1beta1.AutoscalerKEDA,
		Keda: &v1beta1.KedaAutoscaler{
			Triggers: []kedav1.ScaleTriggers{
				{
					Type: "cron",
					Metadata: map[string]string{
						"timezone":        "UTC",
						"start":           "0 9 * * *",
						"end":             "0 17 * * *",
						"desiredReplicas": "3",
					},
				},
			},
		},
	}
}

// TestDispatchForRawComponent_BranchesAndTransitions covers every typed class
// plus the stale-resource cleanup required for class transitions.
func TestDispatchForRawComponent_BranchesAndTransitions(t *testing.T) {
	componentMeta := rawDispatchComponentMeta()
	tests := []struct {
		name       string
		autoscaler *v1beta1.ComponentAutoscaler
		preHPA     bool
		preSO      bool
		wantHPA    bool
		wantSO     bool
		// wantPending: the ScaledObject waits for KEDA to take the HPA over.
		wantPending bool
	}{
		{
			name:       "typed HPA creates Deployment-targeted HPA",
			autoscaler: rawDispatchHPAAutoscaler(),
			wantHPA:    true,
		},
		{
			name:       "typed KEDA creates Deployment-targeted ScaledObject",
			autoscaler: rawDispatchKEDAAutoscaler(),
			wantSO:     true,
		},
		{
			name:        "HPA to KEDA hands the HPA to KEDA",
			autoscaler:  rawDispatchKEDAAutoscaler(),
			preHPA:      true,
			wantHPA:     true,
			wantSO:      true,
			wantPending: true,
		},
		{
			name:       "KEDA to HPA deletes stale ScaledObject",
			autoscaler: rawDispatchHPAAutoscaler(),
			preSO:      true,
			wantHPA:    true,
		},
		{
			name:       "HPA to None deletes stale HPA",
			autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone},
			preHPA:     true,
		},
		{
			name:       "KEDA to None deletes stale ScaledObject",
			autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone},
			preSO:      true,
		},
		{
			name:       "HPA to External deletes stale HPA",
			autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal},
			preHPA:     true,
		},
		{
			name:       "KEDA to External deletes stale ScaledObject",
			autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal},
			preSO:      true,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			scheme := dispatchScheme(t)
			builder := fake.NewClientBuilder().WithScheme(scheme)
			if tt.preHPA {
				hpa := existingHPA(componentMeta.Namespace, componentMeta.Name, rawDispatchOwner())
				hpa.Spec.ScaleTargetRef = dispatchDeploymentTargetRef(componentMeta.Name)
				if tt.wantHPA && tt.autoscaler.HPA == nil {
					hpa.Spec.MinReplicas = ptr.To(int32(2))
					hpa.Spec.MaxReplicas = 7
					hpa.Spec.Metrics = rawDispatchHPAAutoscaler().HPA.Metrics
				}
				builder = builder.WithObjects(hpa)
			}
			if tt.preSO {
				builder = builder.WithObjects(existingScaledObject(componentMeta.Namespace, componentMeta.Name, rawDispatchOwner()))
			}
			cl := builder.Build()

			err := DispatchForRawComponent(context.Background(), RawDispatchInput{
				Client:             cl,
				Scheme:             scheme,
				ISVC:               rawDispatchISVC(),
				ComponentMeta:      componentMeta,
				ResolvedAutoscaler: tt.autoscaler,
				ComponentExt:       rawDispatchComponentExt(),
			})
			if tt.wantPending {
				require.True(t, IsTransitionPending(err), "expected a pending switch, got %v", err)
			} else {
				require.NoError(t, err)
			}

			hpa := &autoscalingv2.HorizontalPodAutoscaler{}
			hpaErr := cl.Get(context.Background(), types.NamespacedName{
				Namespace: componentMeta.Namespace,
				Name:      componentMeta.Name,
			}, hpa)
			if tt.wantHPA {
				require.NoError(t, hpaErr)
				assert.Equal(t, autoscalingv2.CrossVersionObjectReference{
					APIVersion: appsv1.SchemeGroupVersion.String(),
					Kind:       "Deployment",
					Name:       componentMeta.Name,
				}, hpa.Spec.ScaleTargetRef)
				require.NotNil(t, hpa.Spec.MinReplicas)
				assert.Equal(t, int32(2), *hpa.Spec.MinReplicas)
				assert.Equal(t, int32(7), hpa.Spec.MaxReplicas)
				wantMetrics := rawDispatchHPAAutoscaler().HPA.Metrics
				if tt.autoscaler.HPA != nil {
					wantMetrics = tt.autoscaler.HPA.Metrics
				}
				assert.Equal(t, wantMetrics, hpa.Spec.Metrics)
				assertRawAutoscalerOwner(t, hpa.OwnerReferences)
			} else {
				assert.True(t, apierrors.IsNotFound(hpaErr), "expected HPA to be absent, got %v", hpaErr)
			}

			so := &kedav1.ScaledObject{}
			soErr := cl.Get(context.Background(), types.NamespacedName{
				Namespace: componentMeta.Namespace,
				Name:      utils.GetScaledObjectName(componentMeta.Name),
			}, so)
			if tt.wantSO {
				require.NoError(t, soErr)
				require.NotNil(t, so.Spec.ScaleTargetRef)
				assert.Equal(t, appsv1.SchemeGroupVersion.String(), so.Spec.ScaleTargetRef.APIVersion)
				assert.Equal(t, "Deployment", so.Spec.ScaleTargetRef.Kind)
				assert.Equal(t, componentMeta.Name, so.Spec.ScaleTargetRef.Name)
				require.NotNil(t, so.Spec.MinReplicaCount)
				assert.Equal(t, int32(2), *so.Spec.MinReplicaCount)
				require.NotNil(t, so.Spec.MaxReplicaCount)
				assert.Equal(t, int32(7), *so.Spec.MaxReplicaCount)
				assert.Equal(t, tt.autoscaler.Keda.Triggers, so.Spec.Triggers)
				assertRawAutoscalerOwner(t, so.OwnerReferences)
				if tt.wantPending {
					assert.Equal(t, "true", so.Annotations[kedav1.ScaledObjectTransferHpaOwnershipAnnotation])
					require.NotNil(t, so.Spec.Advanced)
					require.NotNil(t, so.Spec.Advanced.HorizontalPodAutoscalerConfig)
					assert.Equal(t, componentMeta.Name, so.Spec.Advanced.HorizontalPodAutoscalerConfig.Name)
				}
			} else {
				assert.True(t, apierrors.IsNotFound(soErr), "expected ScaledObject to be absent, got %v", soErr)
			}
		})
	}
}

func TestDispatchForRawComponent_PropagatesDeepOwnedMetadata(t *testing.T) {
	const kedaControlAnnotation = "scaledobject.keda.sh/transfer-hpa-ownership"

	tests := []struct {
		name                string
		autoscaler          *v1beta1.ComponentAutoscaler
		wantAutoscalerClass string
	}{
		{
			name:                "HPA",
			autoscaler:          rawDispatchHPAAutoscaler(),
			wantAutoscalerClass: string(constants.AutoscalerClassHPA),
		},
		{
			name:                "typed KEDA overrides legacy HPA annotation",
			autoscaler:          rawDispatchKEDAAutoscaler(),
			wantAutoscalerClass: string(constants.AutoscalerClassKEDA),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			componentMeta := rawDispatchComponentMeta()
			componentMeta.Labels = map[string]string{
				constants.InferenceServicePodLabelKey: "demo",
				constants.OMEComponentLabel:           string(v1beta1.EngineComponent),
				"example.com/custom-label":            "label-value",
			}
			componentMeta.Annotations = map[string]string{
				constants.AutoscalerClass: string(constants.AutoscalerClassHPA),
				kedaControlAnnotation:     "true",
				"example.com/custom-note": "annotation-value",
			}

			var createdLabels, createdAnnotations map[string]string
			scheme := dispatchScheme(t)
			cl := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					createdLabels = cloneStringMap(obj.GetLabels())
					createdAnnotations = cloneStringMap(obj.GetAnnotations())

					labels := obj.GetLabels()
					if labels == nil {
						labels = map[string]string{}
					}
					labels["example.com/interceptor-label"] = "mutated"
					obj.SetLabels(labels)

					annotations := obj.GetAnnotations()
					if annotations == nil {
						annotations = map[string]string{}
					}
					annotations["example.com/interceptor-note"] = "mutated"
					obj.SetAnnotations(annotations)
					return c.Create(ctx, obj, opts...)
				},
			}).Build()

			require.NoError(t, DispatchForRawComponent(context.Background(), RawDispatchInput{
				Client:             cl,
				Scheme:             scheme,
				ISVC:               rawDispatchISVC(),
				ComponentMeta:      componentMeta,
				ResolvedAutoscaler: tt.autoscaler,
				ComponentExt:       rawDispatchComponentExt(),
			}))

			assert.Equal(t, componentMeta.Labels, createdLabels)
			expectedAnnotations := cloneStringMap(componentMeta.Annotations)
			expectedAnnotations[constants.AutoscalerClass] = tt.wantAutoscalerClass
			for key, value := range expectedAnnotations {
				assert.Equal(t, value, createdAnnotations[key])
			}
			assert.Len(t, createdAnnotations, len(expectedAnnotations)+1)
			assert.NotEmpty(t, createdAnnotations[constants.AutoscalerPropagatedMetadataKeys])
			assert.NotContains(t, componentMeta.Labels, "example.com/interceptor-label")
			assert.NotContains(t, componentMeta.Annotations, "example.com/interceptor-note")
		})
	}
}

func TestDispatchForIRComponent_PropagatesStableMetadata(t *testing.T) {
	const kedaControlAnnotation = "autoscaling.keda.sh/paused"
	labels := map[string]string{
		constants.InferenceServicePodLabelKey: "demo",
		constants.OMEComponentLabel:           string(v1beta1.EngineComponent),
		"example.com/custom-label":            "label-value",
	}
	annotations := map[string]string{
		kedaControlAnnotation:     "true",
		"example.com/custom-note": "annotation-value",
	}
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "demo-engine",
			Namespace:   "test-ns",
			UID:         types.UID("ir-uid-12345"),
			Labels:      labels,
			Annotations: map[string]string{"example.com/object-note": "ignore"},
		},
		Spec: v1beta1.InferenceReplicaSpec{
			Runners: []v1beta1.Runner{
				{
					Name: v1beta1.RunnerNameDefault,
					Size: 1,
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Annotations: annotations},
					},
				},
			},
		},
	}

	var createdLabels, createdAnnotations map[string]string
	scheme := dispatchScheme(t)
	cl := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			createdLabels = cloneStringMap(obj.GetLabels())
			createdAnnotations = cloneStringMap(obj.GetAnnotations())
			got := obj.GetLabels()
			if got == nil {
				got = map[string]string{}
			}
			got["example.com/interceptor-label"] = "mutated"
			obj.SetLabels(got)
			return c.Create(ctx, obj, opts...)
		},
	}).Build()

	require.NoError(t, DispatchForIRComponent(context.Background(), IRDispatchInput{
		Client:             cl,
		Scheme:             scheme,
		IR:                 ir,
		ResolvedAutoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA},
		ComponentExt:       &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1), MaxReplicas: 3},
		Defaults:           Defaults{CPUUtilizationPercent: ptr.To[int32](80)},
	}))

	assert.Equal(t, labels, createdLabels)
	for key, value := range annotations {
		assert.Equal(t, value, createdAnnotations[key])
	}
	assert.Len(t, createdAnnotations, len(annotations)+1)
	assert.NotEmpty(t, createdAnnotations[constants.AutoscalerPropagatedMetadataKeys])
	assert.NotContains(t, createdAnnotations, "example.com/object-note")
	assert.NotContains(t, ir.Labels, "example.com/interceptor-label")
	assert.Equal(t, annotations, ir.Spec.Runners[0].Template.Annotations)
}

func TestDispatchForIRComponent_RawHandoffRetainsRunnerAnnotations(t *testing.T) {
	const (
		ns                    = "test-ns"
		isvcName              = "demo"
		name                  = "demo-engine"
		kedaControlAnnotation = "autoscaling.keda.sh/paused"
	)
	labels := dispatchManagementLabels(isvcName, v1beta1.EngineComponent)
	annotations := map[string]string{
		kedaControlAnnotation:     "true",
		"example.com/custom-note": "annotation-value",
	}

	tests := []struct {
		name       string
		autoscaler *v1beta1.ComponentAutoscaler
		resource   string
	}{
		{name: "HPA", autoscaler: rawDispatchHPAAutoscaler(), resource: "HPA"},
		{name: "KEDA", autoscaler: rawDispatchKEDAAutoscaler(), resource: "ScaledObject"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := dispatchScheme(t)
			cl := fake.NewClientBuilder().WithScheme(scheme).Build()
			require.NoError(t, DispatchForRawComponent(context.Background(), RawDispatchInput{
				Client: cl,
				Scheme: scheme,
				ISVC:   rawDispatchISVC(),
				ComponentMeta: metav1.ObjectMeta{
					Name:        name,
					Namespace:   ns,
					Labels:      cloneStringMap(labels),
					Annotations: cloneStringMap(annotations),
				},
				ResolvedAutoscaler: tt.autoscaler,
				ComponentExt:       rawDispatchComponentExt(),
			}))

			ir := dispatchModeBridgeIR(ns, isvcName, name)
			ir.Annotations = map[string]string{"example.com/object-note": "ignore"}
			ir.Spec.Runners = []v1beta1.Runner{
				{
					Name: v1beta1.RunnerNameDefault,
					Size: 1,
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Annotations: cloneStringMap(annotations)},
					},
				},
			}
			require.NoError(t, cl.Create(context.Background(), ir))
			require.NoError(t, DispatchForIRComponent(context.Background(), IRDispatchInput{
				Client:             cl,
				Scheme:             scheme,
				IR:                 ir,
				ResolvedAutoscaler: tt.autoscaler,
				ComponentExt:       rawDispatchComponentExt(),
			}))

			var live client.Object
			key := types.NamespacedName{Namespace: ns, Name: name}
			if tt.resource == "HPA" {
				live = &autoscalingv2.HorizontalPodAutoscaler{}
			} else {
				live = &kedav1.ScaledObject{}
				key.Name = utils.GetScaledObjectName(name)
			}
			require.NoError(t, cl.Get(context.Background(), key, live))
			for key, value := range annotations {
				assert.Equal(t, value, live.GetAnnotations()[key])
			}
			assert.NotContains(t, live.GetAnnotations(), "example.com/object-note")
			assert.Equal(t, dispatchOwner(name), *metav1.GetControllerOf(live))
		})
	}
}

func TestIRRunnerAnnotations(t *testing.T) {
	tests := []struct {
		name string
		ir   *v1beta1.InferenceReplica
	}{
		{name: "nil IR"},
		{name: "no runners", ir: &v1beta1.InferenceReplica{}},
		{
			name: "runner without annotations",
			ir: &v1beta1.InferenceReplica{
				Spec: v1beta1.InferenceReplicaSpec{Runners: []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Nil(t, irRunnerAnnotations(tt.ir))
		})
	}

	source := map[string]string{"autoscaling.keda.sh/paused": "true"}
	ir := &v1beta1.InferenceReplica{
		Spec: v1beta1.InferenceReplicaSpec{
			Runners: []v1beta1.Runner{
				{
					Name: v1beta1.RunnerNameDefault,
					Size: 1,
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Annotations: source},
					},
				},
			},
		},
	}
	got := irRunnerAnnotations(ir)
	assert.Equal(t, source, got)
	got["example.com/mutated"] = "true"
	assert.NotContains(t, source, "example.com/mutated")
}

func TestDispatchForIRComponent_TerminatingIRPreservesRawScalers(t *testing.T) {
	const (
		ns       = "test-ns"
		isvcName = "demo"
		name     = "demo-engine"
	)
	labels := dispatchManagementLabels(isvcName, v1beta1.EngineComponent)
	now := metav1.Now()
	ir := dispatchModeBridgeIR(ns, isvcName, name)
	ir.DeletionTimestamp = &now
	ir.Finalizers = []string{"example.com/finalizer"}

	tests := []struct {
		name       string
		autoscaler *v1beta1.ComponentAutoscaler
	}{
		{name: "HPA", autoscaler: rawDispatchHPAAutoscaler()},
		{name: "KEDA", autoscaler: rawDispatchKEDAAutoscaler()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hpa := existingHPA(ns, name, rawDispatchOwner())
			hpa.Labels = cloneStringMap(labels)
			so := existingScaledObject(ns, name, rawDispatchOwner())
			so.Labels = cloneStringMap(labels)
			scheme := dispatchScheme(t)
			cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ir.DeepCopy(), hpa, so).Build()

			err := DispatchForIRComponent(context.Background(), IRDispatchInput{
				Client:             cl,
				Scheme:             scheme,
				IR:                 ir.DeepCopy(),
				ResolvedAutoscaler: tt.autoscaler,
				ComponentExt:       &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1), MaxReplicas: 5},
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "terminating")

			gotHPA := &autoscalingv2.HorizontalPodAutoscaler{}
			require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, gotHPA))
			assert.Equal(t, rawDispatchOwner(), *metav1.GetControllerOf(gotHPA))
			gotSO := &kedav1.ScaledObject{}
			require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: utils.GetScaledObjectName(name)}, gotSO))
			assert.Equal(t, rawDispatchOwner(), *metav1.GetControllerOf(gotSO))
		})
	}
}

func TestDispatchForRawComponent_TakesOwnershipFromTerminatingIR(t *testing.T) {
	const (
		ns       = "test-ns"
		isvcName = "demo"
		name     = "demo-engine"
	)
	labels := dispatchManagementLabels(isvcName, v1beta1.EngineComponent)
	now := metav1.Now()
	ir := dispatchModeBridgeIR(ns, isvcName, name)
	ir.DeletionTimestamp = &now
	ir.Finalizers = []string{"example.com/finalizer"}

	tests := []struct {
		name       string
		autoscaler *v1beta1.ComponentAutoscaler
		resource   string
	}{
		{name: "HPA", autoscaler: rawDispatchHPAAutoscaler(), resource: "HPA"},
		{name: "KEDA", autoscaler: rawDispatchKEDAAutoscaler(), resource: "ScaledObject"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := dispatchScheme(t)
			builder := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ir.DeepCopy())
			if tt.resource == "HPA" {
				hpa := existingHPA(ns, name, dispatchOwner(name))
				hpa.Labels = cloneStringMap(labels)
				builder = builder.WithObjects(hpa)
			} else {
				so := existingScaledObject(ns, name, dispatchOwner(name))
				so.Labels = cloneStringMap(labels)
				builder = builder.WithObjects(so)
			}
			cl := builder.Build()

			require.NoError(t, DispatchForRawComponent(context.Background(), RawDispatchInput{
				Client: cl,
				Scheme: scheme,
				ISVC:   rawDispatchISVC(),
				ComponentMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
					Labels:    cloneStringMap(labels),
				},
				ResolvedAutoscaler: tt.autoscaler,
				ComponentExt:       rawDispatchComponentExt(),
			}))

			if tt.resource == "HPA" {
				got := &autoscalingv2.HorizontalPodAutoscaler{}
				require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, got))
				assert.Equal(t, rawDispatchOwner(), *metav1.GetControllerOf(got))
			} else {
				got := &kedav1.ScaledObject{}
				require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: utils.GetScaledObjectName(name)}, got))
				assert.Equal(t, rawDispatchOwner(), *metav1.GetControllerOf(got))
			}
		})
	}
}

func TestDispatchForRawComponent_ReplicaBounds(t *testing.T) {
	for _, tt := range []struct {
		name    string
		maximum int
		wantMax int32
	}{
		{name: "explicit maximum", maximum: 6, wantMax: 6},
		{name: "omitted maximum", wantMax: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			scheme := dispatchScheme(t)
			cl := fake.NewClientBuilder().WithScheme(scheme).Build()
			componentMeta := rawDispatchComponentMeta()

			require.NoError(t, DispatchForRawComponent(context.Background(), RawDispatchInput{
				Client:             cl,
				Scheme:             scheme,
				ISVC:               rawDispatchISVC(),
				ComponentMeta:      componentMeta,
				ResolvedAutoscaler: rawDispatchKEDAAutoscaler(),
				ComponentExt: &v1beta1.ComponentExtensionSpec{
					MinReplicas: ptr.To(0),
					MaxReplicas: tt.maximum,
				},
				Defaults: Defaults{MinReplicas: ptr.To(1)},
			}))

			got := &kedav1.ScaledObject{}
			require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: componentMeta.Namespace, Name: utils.GetScaledObjectName(componentMeta.Name)}, got))
			require.NotNil(t, got.Spec.MinReplicaCount)
			require.NotNil(t, got.Spec.MaxReplicaCount)
			assert.Equal(t, int32(0), *got.Spec.MinReplicaCount)
			assert.Equal(t, tt.wantMax, *got.Spec.MaxReplicaCount)
		})
	}
}

func TestDispatchForRawComponent_DefaultsOmittedReplicaBounds(t *testing.T) {
	tests := []struct {
		name      string
		component *v1beta1.ComponentExtensionSpec
		wantMin   int32
		wantMax   int32
	}{
		{
			name:      "both bounds omitted",
			component: &v1beta1.ComponentExtensionSpec{},
			wantMin:   3,
			wantMax:   3,
		},
		{
			name:      "minimum omitted",
			component: &v1beta1.ComponentExtensionSpec{MaxReplicas: 4},
			wantMin:   3,
			wantMax:   4,
		},
		{
			name:      "maximum omitted",
			component: &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2)},
			wantMin:   2,
			wantMax:   2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := dispatchScheme(t)
			cl := fake.NewClientBuilder().WithScheme(scheme).Build()
			componentMeta := rawDispatchComponentMeta()

			require.NoError(t, DispatchForRawComponent(context.Background(), RawDispatchInput{
				Client:             cl,
				Scheme:             scheme,
				ISVC:               rawDispatchISVC(),
				ComponentMeta:      componentMeta,
				ResolvedAutoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA},
				ComponentExt:       tt.component,
				Defaults:           Defaults{MinReplicas: ptr.To(3), CPUUtilizationPercent: ptr.To[int32](60)},
			}))

			got := &autoscalingv2.HorizontalPodAutoscaler{}
			require.NoError(t, cl.Get(context.Background(), types.NamespacedName{
				Namespace: componentMeta.Namespace,
				Name:      componentMeta.Name,
			}, got))
			require.NotNil(t, got.Spec.MinReplicas)
			assert.Equal(t, tt.wantMin, *got.Spec.MinReplicas)
			assert.Equal(t, tt.wantMax, got.Spec.MaxReplicas)
			require.Len(t, got.Spec.Metrics, 1)
			require.NotNil(t, got.Spec.Metrics[0].Resource)
			assert.Equal(t, ptr.To[int32](60), got.Spec.Metrics[0].Resource.Target.AverageUtilization)
		})
	}
}

func TestDispatchForIRComponent_ConfiguredDefaults(t *testing.T) {
	scheme := dispatchScheme(t)
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()
	ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: "service-engine", Namespace: "serving", UID: "replica-uid"}}
	input := IRDispatchInput{
		Client: cl, Scheme: scheme, IR: ir,
		ComponentExt:       &v1beta1.ComponentExtensionSpec{},
		ResolvedAutoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA},
	}
	require.ErrorContains(t, DispatchForIRComponent(t.Context(), input), "deploy.replicas.defaultMinReplicas")
	input.Defaults = Defaults{MinReplicas: ptr.To(2), CPUUtilizationPercent: ptr.To[int32](60)}
	require.NoError(t, DispatchForIRComponent(t.Context(), input))
	got := &autoscalingv2.HorizontalPodAutoscaler{}
	require.NoError(t, cl.Get(t.Context(), types.NamespacedName{Namespace: ir.Namespace, Name: ir.Name}, got))
	assert.Equal(t, ptr.To[int32](2), got.Spec.MinReplicas)
	assert.EqualValues(t, 2, got.Spec.MaxReplicas)
	require.Len(t, got.Spec.Metrics, 1)
	require.NotNil(t, got.Spec.Metrics[0].Resource)
	assert.Equal(t, ptr.To[int32](60), got.Spec.Metrics[0].Resource.Target.AverageUtilization)
}

func TestDispatchForRawComponent_InvalidReplicaBounds(t *testing.T) {
	tests := []struct {
		name       string
		autoscaler *v1beta1.ComponentAutoscaler
		component  *v1beta1.ComponentExtensionSpec
		wantError  string
	}{
		{
			name:       "nil component extension",
			autoscaler: rawDispatchHPAAutoscaler(),
			wantError:  "replica bounds are required",
		},
		{
			name:       "negative minimum",
			autoscaler: rawDispatchHPAAutoscaler(),
			component:  &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(-1), MaxReplicas: 3},
			wantError:  "minReplicas must be non-negative",
		},
		{
			name:       "negative maximum",
			autoscaler: rawDispatchHPAAutoscaler(),
			component:  &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1), MaxReplicas: -1},
			wantError:  "maxReplicas must be non-negative",
		},
		{
			name:       "HPA zero minimum",
			autoscaler: rawDispatchHPAAutoscaler(),
			component:  &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(0), MaxReplicas: 3},
			wantError:  "minReplicas=0 requires typed KEDA",
		},
		{
			name:       "None zero minimum",
			autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone},
			component:  &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(0), MaxReplicas: 3},
			wantError:  "minReplicas=0 requires typed KEDA",
		},
		{
			name:       "KEDA without typed configuration zero minimum",
			autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerKEDA},
			component:  &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(0), MaxReplicas: 3},
			wantError:  "minReplicas=0 requires typed KEDA",
		},
		{
			name:       "minimum exceeds maximum",
			autoscaler: rawDispatchHPAAutoscaler(),
			component:  &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(5), MaxReplicas: 3},
			wantError:  "minReplicas must not exceed maxReplicas",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := dispatchScheme(t)
			cl := fake.NewClientBuilder().WithScheme(scheme).Build()
			componentMeta := rawDispatchComponentMeta()

			err := DispatchForRawComponent(context.Background(), RawDispatchInput{
				Client:             cl,
				Scheme:             scheme,
				ISVC:               rawDispatchISVC(),
				ComponentMeta:      componentMeta,
				ResolvedAutoscaler: tt.autoscaler,
				ComponentExt:       tt.component,
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantError)

			hpaErr := cl.Get(context.Background(), types.NamespacedName{Namespace: componentMeta.Namespace, Name: componentMeta.Name}, &autoscalingv2.HorizontalPodAutoscaler{})
			assert.True(t, apierrors.IsNotFound(hpaErr), "invalid bounds must not emit an HPA")
			soErr := cl.Get(context.Background(), types.NamespacedName{Namespace: componentMeta.Namespace, Name: utils.GetScaledObjectName(componentMeta.Name)}, &kedav1.ScaledObject{})
			assert.True(t, apierrors.IsNotFound(soErr), "invalid bounds must not emit a ScaledObject")
		})
	}
}

func assertRawAutoscalerOwner(t *testing.T, refs []metav1.OwnerReference) {
	t.Helper()
	require.Len(t, refs, 1)
	owner := refs[0]
	assert.Equal(t, v1beta1.SchemeGroupVersion.String(), owner.APIVersion)
	assert.Equal(t, "InferenceService", owner.Kind)
	assert.Equal(t, "demo", owner.Name)
	assert.Equal(t, types.UID("isvc-uid-12345"), owner.UID)
	require.NotNil(t, owner.Controller)
	assert.True(t, *owner.Controller)
}

// TestDispatchForRawComponent_Guards rejects incomplete owner input before
// shared dispatch can stamp an orphaned autoscaler.
func TestDispatchForRawComponent_Guards(t *testing.T) {
	scheme := dispatchScheme(t)
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()
	valid := RawDispatchInput{
		Client:             cl,
		Scheme:             scheme,
		ISVC:               rawDispatchISVC(),
		ComponentMeta:      rawDispatchComponentMeta(),
		ResolvedAutoscaler: rawDispatchHPAAutoscaler(),
		ComponentExt:       rawDispatchComponentExt(),
	}

	tests := []struct {
		name      string
		mutate    func(*RawDispatchInput)
		wantError string
	}{
		{
			name: "nil ISVC",
			mutate: func(input *RawDispatchInput) {
				input.ISVC = nil
			},
			wantError: "nil ISVC",
		},
		{
			name: "empty ISVC UID",
			mutate: func(input *RawDispatchInput) {
				input.ISVC = rawDispatchISVC()
				input.ISVC.UID = ""
			},
			wantError: "empty UID",
		},
		{
			name: "empty ISVC name",
			mutate: func(input *RawDispatchInput) {
				input.ISVC = rawDispatchISVC()
				input.ISVC.Name = ""
			},
			wantError: "empty ISVC name",
		},
		{
			name: "empty ISVC namespace",
			mutate: func(input *RawDispatchInput) {
				input.ISVC = rawDispatchISVC()
				input.ISVC.Namespace = ""
			},
			wantError: "empty ISVC namespace",
		},
		{
			name: "empty component name",
			mutate: func(input *RawDispatchInput) {
				input.ComponentMeta.Name = ""
			},
			wantError: "empty component name",
		},
		{
			name: "empty component namespace",
			mutate: func(input *RawDispatchInput) {
				input.ComponentMeta.Namespace = ""
			},
			wantError: "empty component namespace",
		},
		{
			name: "namespace mismatch",
			mutate: func(input *RawDispatchInput) {
				input.ComponentMeta.Namespace = "other-ns"
			},
			wantError: "namespace mismatch",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := valid
			tt.mutate(&input)
			err := DispatchForRawComponent(context.Background(), input)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantError)
		})
	}
}

// TestDispatchForRawComponent_PendingSwitchRecordsLastRendered pins that a
// policy render applied while the switch to KEDA waits for KEDA is recorded
// as last-known-good, and the pending result still reaches the caller.
func TestDispatchForRawComponent_PendingSwitchRecordsLastRendered(t *testing.T) {
	componentMeta := rawDispatchComponentMeta()
	scheme := dispatchScheme(t)
	require.NoError(t, appsv1.AddToScheme(scheme))
	working := existingHPA(componentMeta.Namespace, componentMeta.Name, rawDispatchOwner())
	working.Spec.ScaleTargetRef = dispatchDeploymentTargetRef(componentMeta.Name)
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: componentMeta.Namespace, Name: componentMeta.Name}}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(working, deployment).Build()

	err := DispatchForRawComponent(context.Background(), RawDispatchInput{
		Client:             cl,
		Scheme:             scheme,
		ISVC:               rawDispatchISVC(),
		ComponentMeta:      componentMeta,
		ResolvedAutoscaler: rawDispatchKEDAAutoscaler(),
		ComponentExt:       rawDispatchComponentExt(),
		PolicySourced:      true,
	})
	require.True(t, IsTransitionPending(err), "expected a pending switch, got %v", err)

	stored := &appsv1.Deployment{}
	require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: componentMeta.Namespace, Name: componentMeta.Name}, stored))
	recorded, err := UnmarshalLastRendered(stored.Annotations[constants.AutoscalerPolicyLastRendered])
	require.NoError(t, err)
	assert.Equal(t, rawDispatchKEDAAutoscaler(), recorded)
}

// Component dispatch reads the default minimum replica count from the deploy settings.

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

// A component keeps its running autoscaler while its policy cannot be resolved.

// rawHoldScheme extends the dispatch scheme with appsv1: the hold path
// reads the last-known-good record off the component's Deployment.
func rawHoldScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := dispatchScheme(t)
	require.NoError(t, appsv1.AddToScheme(scheme))
	return scheme
}

// rawHoldDeployment materializes the component Deployment carrying the
// encoded last-known-good policy render.
func rawHoldDeployment(t *testing.T, namespace, name string, lkg *v1beta1.ComponentAutoscaler) *appsv1.Deployment {
	t.Helper()
	encoded, err := MarshalLastRendered(lkg)
	require.NoError(t, err)
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   namespace,
			Name:        name,
			Annotations: map[string]string{constants.AutoscalerPolicyLastRendered: encoded},
		},
	}
}

// TestDispatchForRawComponent_HoldRedispatchesLastRendered pins the hold
// recovery path: the ScaledObject was deleted externally, but the
// Deployment still carries the last-known-good record — a hold pass must
// re-create the SO from that record so bounds keep flowing to a live
// scaler through the freeze.
func TestDispatchForRawComponent_HoldRedispatchesLastRendered(t *testing.T) {
	componentMeta := rawDispatchComponentMeta()
	lkg := rawDispatchKEDAAutoscaler()
	scheme := rawHoldScheme(t)
	cl := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(rawHoldDeployment(t, componentMeta.Namespace, componentMeta.Name, lkg)).
		Build()

	require.NoError(t, DispatchForRawComponent(context.Background(), RawDispatchInput{
		Client:             cl,
		Scheme:             scheme,
		ISVC:               rawDispatchISVC(),
		ComponentMeta:      componentMeta,
		ResolvedAutoscaler: nil,
		ComponentExt:       rawDispatchComponentExt(),
		PolicyHold:         true,
	}))

	so := &kedav1.ScaledObject{}
	require.NoError(t, cl.Get(context.Background(), types.NamespacedName{
		Namespace: componentMeta.Namespace,
		Name:      utils.GetScaledObjectName(componentMeta.Name),
	}, so), "the hold must re-create the ScaledObject from the record")
	assert.Equal(t, lkg.Keda.Triggers, so.Spec.Triggers,
		"trigger content comes from the last-known-good record, not the (nil) pass block")
	require.NotNil(t, so.Spec.ScaleTargetRef)
	assert.Equal(t, "Deployment", so.Spec.ScaleTargetRef.Kind)
	assert.Equal(t, componentMeta.Name, so.Spec.ScaleTargetRef.Name)
	require.NotNil(t, so.Spec.MinReplicaCount)
	assert.Equal(t, int32(2), *so.Spec.MinReplicaCount,
		"bounds keep flowing from the component spec during the freeze")
	require.NotNil(t, so.Spec.MaxReplicaCount)
	assert.Equal(t, int32(7), *so.Spec.MaxReplicaCount)
	assertRawAutoscalerOwner(t, so.OwnerReferences)
}

// TestDispatchForRawComponent_HoldWithoutRecordDoesNothing pins the
// no-record hold: with no Deployment (hence no last-known-good) the
// dispatch must do nothing at all — no ScaledObject appears, no default
// HPA substitutes the broken policy, and objects that would fall to the
// nil-block delete branch on an ordinary pass survive untouched.
func TestDispatchForRawComponent_HoldWithoutRecordDoesNothing(t *testing.T) {
	componentMeta := rawDispatchComponentMeta()
	scheme := rawHoldScheme(t)
	// The pre-ref scaler (ISVC-owned HPA) and a foreign SO both live at the
	// canonical keys; an ordinary nil-block dispatch would delete the owned
	// HPA, so their survival proves the hold short-circuits before dispatch.
	ownedHPA := existingHPA(componentMeta.Namespace, componentMeta.Name, rawDispatchOwner())
	foreignSO := existingScaledObject(componentMeta.Namespace, componentMeta.Name, foreignDispatchOwner(componentMeta.Name))
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ownedHPA, foreignSO).Build()

	require.NoError(t, DispatchForRawComponent(context.Background(), RawDispatchInput{
		Client:             cl,
		Scheme:             scheme,
		ISVC:               rawDispatchISVC(),
		ComponentMeta:      componentMeta,
		ResolvedAutoscaler: nil,
		ComponentExt:       rawDispatchComponentExt(),
		PolicyHold:         true,
	}))

	hpa := &autoscalingv2.HorizontalPodAutoscaler{}
	require.NoError(t, cl.Get(context.Background(), types.NamespacedName{
		Namespace: componentMeta.Namespace,
		Name:      componentMeta.Name,
	}, hpa), "a hold without a record must not tear down the existing scaler")

	so := &kedav1.ScaledObject{}
	require.NoError(t, cl.Get(context.Background(), types.NamespacedName{
		Namespace: componentMeta.Namespace,
		Name:      utils.GetScaledObjectName(componentMeta.Name),
	}, so), "foreign objects must be untouched by a no-record hold")
	assert.Equal(t, foreignSO.Spec.Triggers, so.Spec.Triggers,
		"the foreign ScaledObject must not be rewritten")
}

// TestDispatchForRawComponent_HoldDoesNotAdvanceLastRendered pins that a
// hold never overwrites the record it is standing on: the re-dispatched
// block is the record itself, and PolicySourced stamping is reserved for
// fresh renders.
func TestDispatchForRawComponent_HoldDoesNotAdvanceLastRendered(t *testing.T) {
	componentMeta := rawDispatchComponentMeta()
	lkg := rawDispatchKEDAAutoscaler()
	scheme := rawHoldScheme(t)
	deployment := rawHoldDeployment(t, componentMeta.Namespace, componentMeta.Name, lkg)
	original := deployment.Annotations[constants.AutoscalerPolicyLastRendered]
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deployment).Build()

	require.NoError(t, DispatchForRawComponent(context.Background(), RawDispatchInput{
		Client:             cl,
		Scheme:             scheme,
		ISVC:               rawDispatchISVC(),
		ComponentMeta:      componentMeta,
		ResolvedAutoscaler: nil,
		ComponentExt:       rawDispatchComponentExt(),
		PolicySourced:      true,
		PolicyHold:         true,
	}))

	stored := &appsv1.Deployment{}
	require.NoError(t, cl.Get(context.Background(), types.NamespacedName{
		Namespace: componentMeta.Namespace,
		Name:      componentMeta.Name,
	}, stored))
	assert.Equal(t, original, stored.Annotations[constants.AutoscalerPolicyLastRendered],
		"the record must be byte-identical after a hold pass")
}

// TestDispatchForRawComponent_HoldWithMissingDeploymentIsNoError pins the
// missing-Deployment read: a hold before the Deployment exists reads as
// "no record" and dispatches nothing rather than failing the reconcile.
func TestDispatchForRawComponent_HoldWithMissingDeploymentIsNoError(t *testing.T) {
	componentMeta := rawDispatchComponentMeta()
	scheme := rawHoldScheme(t)
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()

	require.NoError(t, DispatchForRawComponent(context.Background(), RawDispatchInput{
		Client:             cl,
		Scheme:             scheme,
		ISVC:               rawDispatchISVC(),
		ComponentMeta:      componentMeta,
		ResolvedAutoscaler: nil,
		ComponentExt:       rawDispatchComponentExt(),
		PolicyHold:         true,
	}))

	so := &kedav1.ScaledObject{}
	err := cl.Get(context.Background(), types.NamespacedName{
		Namespace: componentMeta.Namespace,
		Name:      utils.GetScaledObjectName(componentMeta.Name),
	}, so)
	assert.True(t, apierrors.IsNotFound(err), "no ScaledObject may appear without a record, got %v", err)
	hpa := &autoscalingv2.HorizontalPodAutoscaler{}
	err = cl.Get(context.Background(), types.NamespacedName{
		Namespace: componentMeta.Namespace,
		Name:      componentMeta.Name,
	}, hpa)
	assert.True(t, apierrors.IsNotFound(err), "no default HPA may substitute a held policy, got %v", err)
}

// rawLastRenderedAnnotation returns the last-rendered annotation on the
// component Deployment and whether it is present.
func rawLastRenderedAnnotation(t *testing.T, cl client.Client, componentMeta metav1.ObjectMeta) (string, bool) {
	t.Helper()
	stored := &appsv1.Deployment{}
	require.NoError(t, cl.Get(context.Background(), types.NamespacedName{
		Namespace: componentMeta.Namespace,
		Name:      componentMeta.Name,
	}, stored))
	value, ok := stored.Annotations[constants.AutoscalerPolicyLastRendered]
	return value, ok
}

// TestDispatchForRawComponent_PassWithoutPolicyDropsLastRendered checks that the
// record only describes a scaler a policy rendered: an inline, default or
// absent autoscaler removes it, and a later pass writes nothing more.
func TestDispatchForRawComponent_PassWithoutPolicyDropsLastRendered(t *testing.T) {
	cases := map[string]*v1beta1.ComponentAutoscaler{
		"inline hpa":    rawDispatchHPAAutoscaler(),
		"inline keda":   rawDispatchKEDAAutoscaler(),
		"external":      {Class: v1beta1.AutoscalerExternal},
		"no autoscaler": nil,
	}
	for name, block := range cases {
		t.Run(name, func(t *testing.T) {
			componentMeta := rawDispatchComponentMeta()
			scheme := rawHoldScheme(t)
			deployment := rawHoldDeployment(t, componentMeta.Namespace, componentMeta.Name, rawDispatchKEDAAutoscaler())
			deployment.Annotations["unrelated"] = "kept"
			cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deployment).Build()

			input := RawDispatchInput{
				Client:             cl,
				Scheme:             scheme,
				ISVC:               rawDispatchISVC(),
				ComponentMeta:      componentMeta,
				ResolvedAutoscaler: block,
				ComponentExt:       rawDispatchComponentExt(),
			}
			deploymentKey := types.NamespacedName{Namespace: componentMeta.Namespace, Name: componentMeta.Name}
			dispatch := func() *appsv1.Deployment {
				t.Helper()
				if err := DispatchForRawComponent(context.Background(), input); err != nil {
					require.True(t, IsTransitionPending(err), "unexpected dispatch error: %v", err)
				}
				stored := &appsv1.Deployment{}
				require.NoError(t, cl.Get(context.Background(), deploymentKey, stored))
				return stored
			}

			first := dispatch()
			_, ok := first.Annotations[constants.AutoscalerPolicyLastRendered]
			assert.False(t, ok, "a pass whose scaler no policy rendered must drop the record")
			assert.Equal(t, "kept", first.Annotations["unrelated"])

			second := dispatch()
			assert.Equal(t, first.ResourceVersion, second.ResourceVersion, "a pass with no record to drop leaves the Deployment untouched")
		})
	}
}

// TestDispatchForRawComponent_HoldAfterPolicyRefRemovedKeepsRunningHPA covers
// policy A rendering a ScaledObject, the operator removing the ref so OME runs
// its default HPA, and then a ref to a missing policy B: the hold keeps the
// running HPA and never brings back policy A's ScaledObject.
func TestDispatchForRawComponent_HoldAfterPolicyRefRemovedKeepsRunningHPA(t *testing.T) {
	ctx := context.Background()
	componentMeta := rawDispatchComponentMeta()
	scheme := rawHoldScheme(t)
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: componentMeta.Namespace, Name: componentMeta.Name}}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deployment).Build()
	base := RawDispatchInput{
		Client:        cl,
		Scheme:        scheme,
		ISVC:          rawDispatchISVC(),
		ComponentMeta: componentMeta,
		ComponentExt:  rawDispatchComponentExt(),
	}
	dispatch := func(input RawDispatchInput) {
		t.Helper()
		if err := DispatchForRawComponent(ctx, input); err != nil {
			require.True(t, IsTransitionPending(err), "unexpected dispatch error: %v", err)
		}
	}

	policyA := base
	policyA.ResolvedAutoscaler = rawDispatchKEDAAutoscaler()
	policyA.PolicySourced = true
	dispatch(policyA)
	_, ok := rawLastRenderedAnnotation(t, cl, componentMeta)
	require.True(t, ok, "a policy render is recorded")

	refRemoved := base
	refRemoved.ResolvedAutoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA}
	for i := 0; i < 3; i++ {
		dispatch(refRemoved)
	}
	soKey := types.NamespacedName{Namespace: componentMeta.Namespace, Name: utils.GetScaledObjectName(componentMeta.Name)}
	require.True(t, apierrors.IsNotFound(cl.Get(ctx, soKey, &kedav1.ScaledObject{})), "the default HPA replaced policy A's ScaledObject")
	hpaKey := types.NamespacedName{Namespace: componentMeta.Namespace, Name: componentMeta.Name}
	before := &autoscalingv2.HorizontalPodAutoscaler{}
	require.NoError(t, cl.Get(ctx, hpaKey, before))

	hold := base
	hold.PolicyHold = true
	for i := 0; i < 3; i++ {
		dispatch(hold)
	}
	assert.True(t, apierrors.IsNotFound(cl.Get(ctx, soKey, &kedav1.ScaledObject{})),
		"a hold on a new broken ref must not bring back policy A's ScaledObject")
	after := &autoscalingv2.HorizontalPodAutoscaler{}
	require.NoError(t, cl.Get(ctx, hpaKey, after), "the running HPA keeps scaling through the hold")
	assert.Equal(t, before.ResourceVersion, after.ResourceVersion, "the hold leaves the running HPA untouched")
}

// TestDispatchForRawComponent_HoldDuringSwitchToHPAKeepsPolicyScaledObject
// covers policy A rendering a ScaledObject, the operator removing the ref while
// KEDA still holds the ScaledObject, and then a ref to a missing policy B. The
// HPA was never created, so the hold must keep policy A's ScaledObject rather
// than leave the Deployment without any scaler.
func TestDispatchForRawComponent_HoldDuringSwitchToHPAKeepsPolicyScaledObject(t *testing.T) {
	ctx := context.Background()
	componentMeta := rawDispatchComponentMeta()
	scheme := rawHoldScheme(t)
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: componentMeta.Namespace, Name: componentMeta.Name}}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deployment).Build()
	base := RawDispatchInput{
		Client:        cl,
		Scheme:        scheme,
		ISVC:          rawDispatchISVC(),
		ComponentMeta: componentMeta,
		ComponentExt:  rawDispatchComponentExt(),
	}
	soKey := types.NamespacedName{Namespace: componentMeta.Namespace, Name: utils.GetScaledObjectName(componentMeta.Name)}
	hpaKey := types.NamespacedName{Namespace: componentMeta.Namespace, Name: componentMeta.Name}

	policyA := base
	policyA.ResolvedAutoscaler = rawDispatchKEDAAutoscaler()
	policyA.PolicySourced = true
	require.NoError(t, DispatchForRawComponent(ctx, policyA))

	// KEDA's finalizer keeps the ScaledObject until KEDA finishes deleting it.
	so := &kedav1.ScaledObject{}
	require.NoError(t, cl.Get(ctx, soKey, so))
	so.Finalizers = []string{"finalizer.keda.sh"}
	require.NoError(t, cl.Update(ctx, so))

	refRemoved := base
	refRemoved.ResolvedAutoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA}
	err := DispatchForRawComponent(ctx, refRemoved)
	require.True(t, IsTransitionPending(err), "the switch to the HPA waits for KEDA, got %v", err)
	require.True(t, apierrors.IsNotFound(cl.Get(ctx, hpaKey, &autoscalingv2.HorizontalPodAutoscaler{})), "no HPA exists while KEDA deletes the ScaledObject")
	_, ok := rawLastRenderedAnnotation(t, cl, componentMeta)
	assert.True(t, ok, "a switch that has not put the HPA in place keeps the policy record")

	hold := base
	hold.PolicyHold = true
	err = DispatchForRawComponent(ctx, hold)
	require.True(t, err == nil || IsTransitionPending(err), "unexpected hold error: %v", err)

	terminating := &kedav1.ScaledObject{}
	require.NoError(t, cl.Get(ctx, soKey, terminating))
	terminating.Finalizers = nil
	require.NoError(t, cl.Update(ctx, terminating))
	require.True(t, apierrors.IsNotFound(cl.Get(ctx, soKey, &kedav1.ScaledObject{})), "KEDA finished deleting the old ScaledObject")

	for i := 0; i < 3; i++ {
		err = DispatchForRawComponent(ctx, hold)
		require.True(t, err == nil || IsTransitionPending(err), "unexpected hold error: %v", err)
	}
	restored := &kedav1.ScaledObject{}
	require.NoError(t, cl.Get(ctx, soKey, restored), "the hold restores policy A's ScaledObject so the Deployment keeps a scaler")
	assert.Equal(t, rawDispatchKEDAAutoscaler().Keda.Triggers, restored.Spec.Triggers)
	assert.True(t, apierrors.IsNotFound(cl.Get(ctx, hpaKey, &autoscalingv2.HorizontalPodAutoscaler{})), "the hold creates no default HPA")
}
