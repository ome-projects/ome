package components

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	"github.com/onsi/gomega"
	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	lws "sigs.k8s.io/lws/api/leaderworkerset/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	policyrender "sigs.k8s.io/ome/pkg/autoscalerpolicy/render"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/autoscaler"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/pdb"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/status"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/render"
	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestCoordinatorFollowerDefaultAutoscalerOwnership(t *testing.T) {
	ext := &v1beta1.ComponentExtensionSpec{}
	fields := &BaseComponentFields{}
	service := &v1beta1.InferenceService{}
	resolved, err := resolveComponentAutoscaling(context.Background(), fields, service, v1beta1.DecoderComponent, ext)
	if err != nil || resolved.Resolved == nil || resolved.Resolved.Class != v1beta1.AutoscalerHPA {
		t.Fatalf("unowned follower should retain its default HPA: %+v, %v", resolved, err)
	}
	fields.CoordinatorFollower = true
	resolved, err = resolveComponentAutoscaling(context.Background(), fields, service, v1beta1.DecoderComponent, ext)
	if err != nil || resolved.Resolved == nil || resolved.Resolved.Class != v1beta1.AutoscalerNone {
		t.Fatalf("coordinator-owned follower should suppress its default HPA: %+v, %v", resolved, err)
	}
}

// A scaling-policy follower with no autoscaler block runs class None, and its
// status says so: a status that re-resolves without the follower rule would
// report the default HPA as managed by OME while nothing runs it.
func TestCoordinatorFollowerStatusReportsTheClassThatRuns(t *testing.T) {
	cl := componentClient(t)
	fields := &BaseComponentFields{
		Piece:               render.Piece{DeploymentMode: constants.OMENative},
		Client:              cl,
		PolicyResolver:      holdTestResolver(t, 0),
		CoordinatorFollower: true,
	}
	ext := v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1), MaxReplicas: 8}
	isvc := holdTestISVC(ext)

	dispatched, err := resolveComponentAutoscaling(context.Background(), fields, isvc, v1beta1.EngineComponent, &ext)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeComponentAutoscalerStatus(fields, isvc, v1beta1.EngineComponent, metav1.ObjectMeta{Name: "llm-a-engine", Namespace: "default"}, &ext); err != nil {
		t.Fatal(err)
	}
	status := isvc.Status.Components[v1beta1.EngineComponent].Autoscaler
	if dispatched.Resolved.Class != v1beta1.AutoscalerNone || status.Class != v1beta1.AutoscalerNone {
		t.Fatalf("follower dispatch runs class %q; status reports class %q managedBy %q, want None for both",
			dispatched.Resolved.Class, status.Class, status.ManagedBy)
	}
}

func TestUpdatePodSpecNodeSelector(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	tests := []struct {
		name                              string
		baseModel                         *v1beta1.BaseModelSpec
		baseModelMeta                     *metav1.ObjectMeta
		fineTunedServingWithMergedWeights bool
		existingNodeSelector              map[string]string
		expectedLabelKey                  string
		expectNodeSelector                bool
	}{
		{
			name: "BaseModel with namespace adds node selector",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name: "safetensors",
				},
			},
			baseModelMeta: &metav1.ObjectMeta{
				Name:      "llama-3-8b",
				Namespace: "default",
			},
			expectedLabelKey:   "models.ome.io/default.basemodel.llama-3-8b",
			expectNodeSelector: true,
		},
		{
			name: "ClusterBaseModel without namespace adds node selector",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name: "safetensors",
				},
			},
			baseModelMeta: &metav1.ObjectMeta{
				Name: "mixtral-8x7b",
				// No namespace for ClusterBaseModel
			},
			expectedLabelKey:   "models.ome.io/clusterbasemodel.mixtral-8x7b",
			expectNodeSelector: true,
		},
		{
			name: "Existing node selector should be preserved",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name: "safetensors",
				},
			},
			baseModelMeta: &metav1.ObjectMeta{
				Name:      "model-1",
				Namespace: "test-ns",
			},
			existingNodeSelector: map[string]string{
				"existing-key": "existing-value",
			},
			expectedLabelKey:   "models.ome.io/test-ns.basemodel.model-1",
			expectNodeSelector: true,
		},
		{
			name: "Skip node selector for merged fine-tuned weights",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name: "safetensors",
				},
			},
			baseModelMeta: &metav1.ObjectMeta{
				Name:      "base-model",
				Namespace: "default",
			},
			fineTunedServingWithMergedWeights: true,
			expectNodeSelector:                false,
		},
		{
			name: "Skip model node selector for sharded model",
			baseModel: &v1beta1.BaseModelSpec{
				Distribution: distributionPtr(v1beta1.DistributionSharded),
				ModelFormat: v1beta1.ModelFormat{
					Name: "safetensors",
				},
			},
			baseModelMeta: &metav1.ObjectMeta{
				Name:      "sharded-model",
				Namespace: "default",
			},
			expectNodeSelector: false,
		},
		{
			name:               "No base model",
			baseModel:          nil,
			baseModelMeta:      nil,
			expectNodeSelector: false,
		},
		{
			name: "Long model names should be handled",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name: "safetensors",
				},
			},
			baseModelMeta: &metav1.ObjectMeta{
				Name:      "very-long-model-name-that-exceeds-normal-length-limits-and-should-be-truncated",
				Namespace: "long-namespace-name",
			},
			expectedLabelKey:   constants.GetBaseModelLabel("long-namespace-name", "very-long-model-name-that-exceeds-normal-length-limits-and-should-be-truncated"),
			expectNodeSelector: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create BaseComponentFields
			b := &BaseComponentFields{Piece: render.Piece{
				BaseModel:                         tt.baseModel,
				BaseModelMeta:                     tt.baseModelMeta,
				FineTunedServingWithMergedWeights: tt.fineTunedServingWithMergedWeights,
				Log:                               ctrl.Log.WithName("test"),
			}}

			// Create pod spec with existing node selector if provided
			podSpec := &corev1.PodSpec{}
			if tt.existingNodeSelector != nil {
				podSpec.NodeSelector = make(map[string]string)
				for k, v := range tt.existingNodeSelector {
					podSpec.NodeSelector[k] = v
				}
			}

			// Create inference service
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
			}

			// Call the function
			render.UpdatePodSpecNodeSelector(&b.Piece, isvc, podSpec, "")

			// Verify the result
			if !tt.expectNodeSelector {
				// Should not have added any node selector for model
				if podSpec.NodeSelector == nil {
					return // OK - no node selector added
				}
				// Make sure we didn't add model node selector
				for key := range podSpec.NodeSelector {
					g.Expect(key).NotTo(gomega.HavePrefix("models.ome.io/"))
				}
				return
			}

			// Should have node selector
			g.Expect(podSpec.NodeSelector).NotTo(gomega.BeNil())

			// Check that the expected label key exists with value "Ready"
			value, found := podSpec.NodeSelector[tt.expectedLabelKey]
			g.Expect(found).To(gomega.BeTrue(), "Model node selector label not found: %s", tt.expectedLabelKey)
			g.Expect(value).To(gomega.Equal("Ready"))

			// If there was existing node selector, verify it's preserved
			if tt.existingNodeSelector != nil {
				for k, v := range tt.existingNodeSelector {
					existingValue, existingFound := podSpec.NodeSelector[k]
					g.Expect(existingFound).To(gomega.BeTrue(), "Existing node selector should be preserved")
					g.Expect(existingValue).To(gomega.Equal(v))
				}
				// Should have existing labels + new model label
				g.Expect(podSpec.NodeSelector).To(gomega.HaveLen(len(tt.existingNodeSelector) + 1))
			}
		})
	}
}

func TestUpdatePodSpecNodeSelectorWithoutModel(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	b := &BaseComponentFields{Piece: render.Piece{
		Runtime: &v1beta1.ServingRuntimeSpec{
			ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
				NodeSelector: map[string]string{
					"accelerator": "gpu",
					"zone":        "runtime-zone",
				},
			},
		},
	}}
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{
				PodSpec: v1beta1.PodSpec{
					NodeSelector: map[string]string{
						"zone": "isvc-zone",
					},
				},
			},
		},
	}
	podSpec := &corev1.PodSpec{}

	render.UpdatePodSpecNodeSelector(&b.Piece, isvc, podSpec, v1beta1.EngineComponent)

	g.Expect(podSpec.NodeSelector).To(gomega.Equal(map[string]string{
		"accelerator": "gpu",
		"zone":        "isvc-zone",
	}))
}

func TestUpdateModelMountsSkipShardedModel(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	modelPath := "/models/sharded-model"
	b := &BaseComponentFields{Piece: render.Piece{
		BaseModel: &v1beta1.BaseModelSpec{
			Storage: &v1beta1.StorageSpec{
				Path: &modelPath,
			},
			Distribution: distributionPtr(v1beta1.DistributionSharded),
		},
		BaseModelMeta: &metav1.ObjectMeta{
			Name:      "sharded-model",
			Namespace: "default",
		},
		Log: ctrl.Log.WithName("test"),
	}}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
		},
	}
	objectMeta := &metav1.ObjectMeta{}
	container := &corev1.Container{}
	podSpec := &corev1.PodSpec{}

	g.Expect(render.UpdateVolumeMounts(&b.Piece, isvc, container, objectMeta)).To(gomega.Succeed())
	render.UpdatePodSpecVolumes(&b.Piece, isvc, podSpec, objectMeta)

	g.Expect(container.VolumeMounts).To(gomega.BeEmpty())
	g.Expect(podSpec.Volumes).To(gomega.BeEmpty())
}

func distributionPtr(distribution v1beta1.Distribution) *v1beta1.Distribution {
	return &distribution
}

func TestProcessBaseLabels(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	// Test that ProcessBaseLabels adds the correct labels
	b := &BaseComponentFields{Piece: render.Piece{
		BaseModel: &v1beta1.BaseModelSpec{
			ModelExtensionSpec: v1beta1.ModelExtensionSpec{
				Vendor: stringPtr("meta"),
			},
		},
		BaseModelMeta: &metav1.ObjectMeta{
			Name:      "test-model",
			Namespace: "default",
			Annotations: map[string]string{
				constants.ModelCategoryAnnotation: "LARGE",
			},
		},
		RuntimeName:      "test-runtime",
		FineTunedServing: true,
		Log:              logr.Discard(),
	}}

	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
		},
	}

	existingLabels := map[string]string{
		"custom-label": "custom-value",
	}

	labels, err := render.ProcessBaseLabels(&b.Piece, isvc, v1beta1.EngineComponent, existingLabels)
	g.Expect(err).To(gomega.BeNil())

	// Check expected labels
	g.Expect(labels).To(gomega.HaveKeyWithValue("custom-label", "custom-value"))
	g.Expect(labels).To(gomega.HaveKeyWithValue(constants.InferenceServicePodLabelKey, "test-isvc"))
	g.Expect(labels).To(gomega.HaveKeyWithValue(constants.OMEComponentLabel, "engine"))
	g.Expect(labels).To(gomega.HaveKeyWithValue(constants.ServingRuntimeLabelKey, "test-runtime"))
	g.Expect(labels).To(gomega.HaveKeyWithValue(constants.FTServingLabelKey, "true"))
	g.Expect(labels).To(gomega.HaveKeyWithValue(constants.InferenceServiceBaseModelNameLabelKey, "test-model"))
	g.Expect(labels).To(gomega.HaveKeyWithValue(constants.InferenceServiceBaseModelSizeLabelKey, "LARGE"))
	g.Expect(labels).To(gomega.HaveKeyWithValue(constants.BaseModelTypeLabelKey, string(constants.ServingBaseModel)))
	g.Expect(labels).To(gomega.HaveKeyWithValue(constants.BaseModelVendorLabelKey, "meta"))
}

// TestProcessBaseAnnotationsFTStrategy pins the fine-tuned strategy
// annotation contract: a string strategy is stamped; an absent or
// non-string strategy is a loud error (never a silent nil annotations
// map, never a type-assertion panic).
func TestProcessBaseAnnotationsFTStrategy(t *testing.T) {
	mkFields := func(hyperParameters string) *BaseComponentFields {
		return &BaseComponentFields{Piece: render.Piece{
			FineTunedServing: true,
			FineTunedWeights: []*v1beta1.FineTunedWeight{{
				ObjectMeta: metav1.ObjectMeta{Name: "ftw-1"},
				Spec: v1beta1.FineTunedWeightSpec{
					HyperParameters: runtime.RawExtension{Raw: []byte(hyperParameters)},
				},
			}},
			Log: logr.Discard(),
		}}
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
	}

	tests := []struct {
		name            string
		hyperParameters string
		wantErr         bool
		wantStrategy    string
	}{
		{
			name:            "string strategy stamped",
			hyperParameters: `{"strategy":"tfew"}`,
			wantStrategy:    "tfew",
		},
		{
			name:            "absent strategy is an error, not silent success",
			hyperParameters: `{"other":"x"}`,
			wantErr:         true,
		},
		{
			name:            "non-string strategy is an error, not a panic",
			hyperParameters: `{"strategy":42}`,
			wantErr:         true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			var annotations map[string]string
			var err error
			g.Expect(func() {
				annotations, err = render.ProcessBaseAnnotations(&mkFields(tt.hyperParameters).Piece, isvc, map[string]string{})
			}).NotTo(gomega.Panic())
			if tt.wantErr {
				g.Expect(err).To(gomega.HaveOccurred())
				g.Expect(annotations).To(gomega.BeNil())
			} else {
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(annotations).To(gomega.HaveKeyWithValue(constants.FineTunedWeightFTStrategyKey, tt.wantStrategy))
			}
		})
	}
}

// TestProcessBaseLabelsNonStringStrategy verifies a non-string strategy
// hyper-parameter is a returned error rather than a reconcile panic.
func TestProcessBaseLabelsNonStringStrategy(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	b := &BaseComponentFields{Piece: render.Piece{
		FineTunedServing: true,
		FineTunedWeights: []*v1beta1.FineTunedWeight{{
			ObjectMeta: metav1.ObjectMeta{Name: "ftw-1"},
			Spec: v1beta1.FineTunedWeightSpec{
				HyperParameters: runtime.RawExtension{Raw: []byte(`{"strategy":{"nested":true}}`)},
			},
		}},
		Log: logr.Discard(),
	}}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
	}

	var err error
	g.Expect(func() {
		_, err = render.ProcessBaseLabels(&b.Piece, isvc, v1beta1.EngineComponent, nil)
	}).NotTo(gomega.Panic())
	g.Expect(err).To(gomega.HaveOccurred())
}

// TestProcessComponentLabelsDoesNotMutateISVCLabels guards the copy
// semantics: the per-Component label build must never write through to
// the live ISVC label map.
func TestProcessComponentLabelsDoesNotMutateISVCLabels(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	b := &BaseComponentFields{Piece: render.Piece{
		RuntimeName: "test-runtime",
		Log:         logr.Discard(),
	}}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
			Labels:    map[string]string{"user-label": "user-value"},
		},
	}

	labels, err := render.ProcessComponentLabels(&b.Piece, isvc, v1beta1.EngineComponent, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(labels).To(gomega.HaveKeyWithValue("user-label", "user-value"))
	g.Expect(labels).To(gomega.HaveKey(constants.OMEComponentLabel))
	g.Expect(isvc.Labels).To(gomega.Equal(map[string]string{"user-label": "user-value"}),
		"component label stamping must not leak into isvc.Labels")
}

func TestProcessComponentAnnotationsReservesInPlaceImageTransition(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	b := &BaseComponentFields{Piece: render.Piece{RuntimeName: "test-runtime", Log: logr.Discard()}}
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "test-isvc", Namespace: "default",
		Annotations: map[string]string{
			constants.InferenceServiceInPlaceImageTransitionAnnotationKey: "isvc-forged",
			"example.com/isvc": "keep",
		},
	}}
	component := map[string]string{
		constants.InferenceServiceInPlaceImageTransitionAnnotationKey: "component-forged",
		"example.com/component": "keep",
	}

	annotations, err := render.ProcessComponentAnnotations(&b.Piece, isvc, component)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(annotations).NotTo(gomega.HaveKey(constants.InferenceServiceInPlaceImageTransitionAnnotationKey))
	g.Expect(annotations).To(gomega.HaveKeyWithValue("example.com/isvc", "keep"))
	g.Expect(annotations).To(gomega.HaveKeyWithValue("example.com/component", "keep"))
	g.Expect(isvc.Annotations).To(gomega.HaveKeyWithValue(constants.InferenceServiceInPlaceImageTransitionAnnotationKey, "isvc-forged"))
	g.Expect(component).To(gomega.HaveKeyWithValue(constants.InferenceServiceInPlaceImageTransitionAnnotationKey, "component-forged"))
}

// TestUpdateComponentStatusLeanModel verifies that UpdateComponentStatus does
// NOT touch isvc.Status.ModelStatus when spec.model is nil — the "lean"
// runtime-only ISVC shape supported by the webhook. Prior to the fix, the
// model status writer would stamp transitionStatus=InProgress and
// modelRevisionStates.{activeModelState,targetModelState}=Pending — values
// that never advanced because no model load was in progress, lying to
// operators inspecting status.
//
// Regression matrix: spec.model present → modelStatus IS populated (pods
// gate the exact value); spec.model nil → modelStatus left as zero value.
func TestUpdateComponentStatusLeanModel(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := runtime.NewScheme()
	g.Expect(corev1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	// UpdateComponentStatus resolves + writes the per-Component
	// autoscaler status, which Gets the live HPA / SO. Both types must
	// be registered in the test scheme so the live-mirror path returns
	// NotFound cleanly (which the writer treats as "no scaler yet" —
	// exercises the graceful-degradation branch).
	g.Expect(autoscalingv2.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(kedav1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	tests := []struct {
		name                       string
		isvc                       *v1beta1.InferenceService
		wantModelStatusUntouched   bool
		wantTransitionStatusActive bool
	}{
		{
			name: "lean ISVC (no spec.model) — modelStatus untouched",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: "srt-test"},
					// Model is nil — lean runtime-only path.
				},
			},
			wantModelStatusUntouched: true,
		},
		{
			name: "with-model ISVC — modelStatus IS populated (Pending, no pods)",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: "srt-test"},
					Model:   &v1beta1.ModelRef{Name: "test-model"},
				},
			},
			wantTransitionStatusActive: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cl := ctrlclientfake.NewClientBuilder().WithScheme(scheme).Build()
			b := &BaseComponentFields{
				Piece:         render.Piece{DeploymentMode: constants.RawDeployment, Log: logr.Discard()},
				Client:        cl,
				StatusManager: status.NewStatusReconciler(),
			}

			err := UpdateComponentStatus(b, tt.isvc, v1beta1.EngineComponent, metav1.ObjectMeta{}, &v1beta1.ComponentExtensionSpec{})
			g.Expect(err).NotTo(gomega.HaveOccurred())

			if tt.wantModelStatusUntouched {
				// The zero-value ModelStatus must remain — no transitionStatus,
				// no modelRevisionStates. This is the "doesn't lie" contract.
				g.Expect(tt.isvc.Status.ModelStatus.TransitionStatus).To(
					gomega.BeEmpty(),
					"modelStatus.transitionStatus should NOT be written for lean (no-model) ISVCs",
				)
				g.Expect(tt.isvc.Status.ModelStatus.ModelRevisionStates).To(
					gomega.BeNil(),
					"modelStatus.modelRevisionStates should NOT be written for lean (no-model) ISVCs",
				)
				g.Expect(tt.isvc.Status.ModelStatus.ModelCopies).To(
					gomega.BeNil(),
					"modelStatus.modelCopies should NOT be written for lean (no-model) ISVCs",
				)
			}
			if tt.wantTransitionStatusActive {
				// Regression guard: with-model path still writes the lifecycle.
				// Zero pods → Pending → InProgress.
				g.Expect(tt.isvc.Status.ModelStatus.TransitionStatus).To(
					gomega.Equal(v1beta1.InProgress),
					"with-model ISVC must still drive the model-loading lifecycle",
				)
				g.Expect(tt.isvc.Status.ModelStatus.ModelRevisionStates).NotTo(gomega.BeNil())
				g.Expect(tt.isvc.Status.ModelStatus.ModelRevisionStates.TargetModelState).To(
					gomega.Equal(v1beta1.Pending),
				)
			}

			// Lock-in: the autoscaler status writer runs BEFORE the
			// lean-path return, so BOTH cases (model-less and with-model)
			// must have a populated ComponentAutoscalerStatus.
			// DeploymentMode=RawDeployment + no Autoscaler block anywhere →
			// resolved Class=hpa, SpecSource=default, ManagedBy=ome.
			engineStatus, ok := tt.isvc.Status.Components[v1beta1.EngineComponent]
			g.Expect(ok).To(gomega.BeTrue(),
				"every UpdateComponentStatus call must produce a Components entry")
			g.Expect(engineStatus.Autoscaler).NotTo(gomega.BeNil(),
				"ComponentAutoscalerStatus must be populated even on lean ISVCs")
			g.Expect(engineStatus.Autoscaler.Class).To(gomega.Equal(v1beta1.AutoscalerHPA))
			g.Expect(engineStatus.Autoscaler.SpecSource).To(gomega.Equal("default"))
			g.Expect(engineStatus.Autoscaler.ManagedBy).To(gomega.Equal(v1beta1.AutoscalerManagedByOME))
			// RawDeployment scale target is the underlying Deployment.
			g.Expect(engineStatus.ScaleTargetRef).NotTo(gomega.BeNil())
			g.Expect(engineStatus.ScaleTargetRef.APIVersion).To(gomega.Equal("apps/v1"))
			g.Expect(engineStatus.ScaleTargetRef.Kind).To(gomega.Equal("Deployment"))
		})
	}
}

// TestUpdateComponentStatus_OMENativePodsAreNotListed holds which modes list
// the pods for the model-loading state. RawDeployment pods and MultiNode
// leaders carry the app label the list asks for, so those modes list once.
// An OMENative pod carries the workload's ome.io labels and never the app
// label, so the list, which would return nothing, is not made, and the state
// reads Pending with the load in progress, Ready service or not.
func TestUpdateComponentStatus_OMENativePodsAreNotListed(t *testing.T) {
	for _, tt := range []struct {
		mode      constants.DeploymentModeType
		wantLists int
	}{
		{mode: constants.RawDeployment, wantLists: 1},
		{mode: constants.MultiNode, wantLists: 1},
		{mode: constants.OMENative, wantLists: 0},
	} {
		for _, ready := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/ready=%t", tt.mode, ready), func(t *testing.T) {
				g := gomega.NewGomegaWithT(t)
				podLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
				b := &BaseComponentFields{
					Piece:         render.Piece{DeploymentMode: tt.mode, Log: logr.Discard()},
					Client:        componentClient(t, podLists),
					StatusManager: status.NewStatusReconciler(),
				}
				isvc := modelStatusServiceObject(modelStatusShape{mode: tt.mode, instances: 1})
				if !ready {
					isvc.Status.Conditions = nil
				}
				objectMeta := metav1.ObjectMeta{Name: render.ComponentName(isvc, v1beta1.EngineComponent), Namespace: isvc.Namespace}
				g.Expect(UpdateComponentStatus(b, isvc, v1beta1.EngineComponent, objectMeta, &isvc.Spec.Engine.ComponentExtensionSpec)).To(gomega.Succeed())
				g.Expect(podLists.Count()).To(gomega.Equal(tt.wantLists))
				if tt.mode != constants.OMENative {
					return
				}
				g.Expect(isvc.Status.ModelStatus.TransitionStatus).To(gomega.Equal(v1beta1.InProgress))
				g.Expect(isvc.Status.ModelStatus.ModelRevisionStates.TargetModelState).To(gomega.Equal(v1beta1.Pending))
				g.Expect(isvc.Status.ModelStatus.ModelCopies).To(gomega.BeNil())
			})
		}
	}
}

// Switching autoscalers keeps the current one serving until the replacement takes over.

// TestDispatchIRAutoscaler_PendingSwitchRequeues pins that a switch from the
// InferenceReplica's HPA to KEDA, which waits for KEDA to take the HPA over,
// requeues the pass instead of failing it, so the component status is still
// written.
func TestDispatchIRAutoscaler_PendingSwitchRequeues(t *testing.T) {
	ext := v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1), MaxReplicas: 4}
	isvc := holdTestISVC(ext)
	ir := holdTestIR("llm-a-engine", nil)
	working := &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ir.Namespace,
			Name:      ir.Name,
			UID:       "working-hpa-uid",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1beta1.SchemeGroupVersion.String(),
				Kind:       "InferenceReplica",
				Name:       ir.Name,
				UID:        ir.UID,
				Controller: ptr.To(true),
			}},
		},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
			ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{
				APIVersion: v1beta1.SchemeGroupVersion.String(),
				Kind:       "InferenceReplica",
				Name:       ir.Name,
			},
			MaxReplicas: 4,
		},
	}
	cl := componentClient(t, fakeclient.WithObjects(working))
	b := &BaseComponentFields{Client: cl, Scheme: cl.Scheme()}

	result, err := dispatchIRAutoscaler(context.Background(), b, isvc, ir, &ext,
		ComponentAutoscaling{Resolved: storedIRBlock(), Source: autoscaler.SpecSourceISVC})
	require.NoError(t, err)
	assert.Equal(t, ctrl.Result{Requeue: true}, result)

	so := &kedav1.ScaledObject{}
	require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: ir.Namespace, Name: isvcutils.GetScaledObjectName(ir.Name)}, so))
	assert.Equal(t, "true", so.Annotations[kedav1.ScaledObjectTransferHpaOwnershipAnnotation])
	kept := &autoscalingv2.HorizontalPodAutoscaler{}
	require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: ir.Namespace, Name: ir.Name}, kept))
	assert.Equal(t, working.UID, kept.UID, "the HPA keeps scaling until KEDA takes it over")
}

// Configured prefixes select which annotations reach pods.

func ownAnnotations() map[string]string {
	return map[string]string{
		"rdma.ome.io/auto-inject":          "true",
		"runtime.ome.io/shm-profile":       "default",
		"ome.io/inject-model-init":         "true",
		"ome.io/inject-fine-tuned-adapter": "adapter-a",
		"ome.io/inject-serving-sidecar":    "true",
	}
}

// storedTemplates reads the pod templates that the controller stored for this component.
func storedTemplates(t *testing.T, cl client.Client, mode constants.DeploymentModeType, key types.NamespacedName) map[string]map[string]string {
	t.Helper()
	ctx := context.Background()
	out := map[string]map[string]string{}
	switch mode {
	case constants.OMENative:
		replica := &v1beta1.InferenceReplica{}
		require.NoError(t, cl.Get(ctx, key, replica))
		for _, runner := range replica.Spec.Runners {
			out[string(runner.Name)+" runner"] = runner.Template.Annotations
		}
	case constants.RawDeployment:
		deployment := &appsv1.Deployment{}
		require.NoError(t, cl.Get(ctx, key, deployment))
		out["Deployment"] = deployment.Spec.Template.Annotations
	case constants.MultiNode:
		set := &lws.LeaderWorkerSet{}
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Namespace: key.Namespace, Name: constants.LWSName(key.Name)}, set))
		out["leader"] = set.Spec.LeaderWorkerTemplate.LeaderTemplate.Annotations
		out["worker"] = set.Spec.LeaderWorkerTemplate.WorkerTemplate.Annotations
	}
	return out
}

func TestRolesWithoutConfiguredPrefixes(t *testing.T) {
	ctx := context.Background()
	onService := unlistedAnnotations()
	for key, value := range listedAnnotations() {
		if _, own := ownAnnotations()[key]; !own {
			onService[key] = value
		}
	}
	for _, mode := range []constants.DeploymentModeType{constants.OMENative, constants.RawDeployment, constants.MultiNode} {
		cl := componentClient(t, fakeclient.WithTypes(lws.AddToScheme))
		roles := rolesUnderTest(cl, mode, &controllerconfig.InferenceServicesConfig{})
		if mode == constants.MultiNode {
			// The router and the encoder run no gang.
			roles = roles[:2]
		}
		for _, role := range roles {
			if mode == constants.OMENative {
				role.seedReplica(t, cl)
			}
			key := role.deploy(t, mode)
			templates := storedTemplates(t, cl, mode, key)
			require.NotEmpty(t, templates, "%s %s pod templates", mode, role.component)
			for name, got := range templates {
				require.Equal(t, ownAnnotations(), got, "%s %s %s template", mode, role.component, name)
			}
			if mode == constants.OMENative {
				isvc, meta := role.service()
				require.NoError(t, role.steps.reconcileOMENativeSubresources(ctx, isvc, meta, servingPod()), "%s Service step", role.component)
			}
			service := &corev1.Service{}
			require.NoError(t, cl.Get(ctx, key, service))
			require.Equal(t, onService, service.Annotations, "%s %s Service", mode, role.component)
		}
	}
}

func TestPrefixListChangesMintNoRevision(t *testing.T) {
	ctx := context.Background()
	const key = "prometheus.io/port"
	tc := goldenCases()[0]
	tc.service.Annotations[key] = "8080"
	c := goldenClient(t, tc)
	configKey := client.ObjectKey{Namespace: goldenNamespace, Name: constants.InferenceServiceConfigMapName}
	// setList writes the operator ConfigMap with the given list, or without
	// the key when the list is empty.
	setList := func(list string) {
		cm := &corev1.ConfigMap{}
		require.NoError(t, c.Get(ctx, configKey, cm))
		delete(cm.Data, controllerconfig.PodOnlyAnnotationPrefixesConfigName)
		if list != "" {
			cm.Data[controllerconfig.PodOnlyAnnotationPrefixesConfigName] = list
		}
		require.NoError(t, c.Update(ctx, cm))
	}

	listed := renderThroughProjector(t, ctx, c, tc)
	require.Equal(t, "8080", listed.Runners[0].Template.Annotations[key], "under the chart's list the annotation reaches the runner template")

	setList("")
	absent := renderThroughProjector(t, ctx, c, tc)
	require.NotContains(t, absent.Runners[0].Template.Annotations, key, "with no configured prefix the stored template loses the annotation")
	require.Equal(t, listed.RevisionHash, absent.RevisionHash, "the missing list mints no revision")

	setList(chartPodOnlyPrefixesJSON(t))
	back := renderThroughProjector(t, ctx, c, tc)
	require.Equal(t, "8080", back.Runners[0].Template.Annotations[key], "the list's return writes the annotation back")
	require.Equal(t, listed.RevisionHash, back.RevisionHash, "the list's return mints no revision")
}

// Model storage settings supply the paths that containers use.

func TestModelMountPathComesFromTheModelPathsBlock(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	b := newPVCBaseComponent(t, "pvc://my-pvc/models/llama")
	b.InferenceServiceConfig = &controllerconfig.InferenceServicesConfig{ModelPaths: controllerconfig.ModelPathsConfig{ModelMountPath: "/models/primary"}}

	container := &corev1.Container{Name: "main"}
	g.Expect(render.UpdateVolumeMounts(&b.Piece, &v1beta1.InferenceService{}, container, &metav1.ObjectMeta{})).To(gomega.Succeed())
	g.Expect(render.UpdateEnvVariables(&b.Piece, &v1beta1.InferenceService{}, container, &metav1.ObjectMeta{})).To(gomega.Succeed())
	g.Expect(container.VolumeMounts).To(gomega.HaveLen(1))
	g.Expect(container.VolumeMounts[0].MountPath).To(gomega.Equal("/models/primary"))
	g.Expect(container.Env).To(gomega.ContainElement(corev1.EnvVar{Name: constants.ModelPathEnvVarKey, Value: "/models/primary"}))

	bare := newPVCBaseComponent(t, "pvc://my-pvc/models/llama")
	bare.InferenceServiceConfig = &controllerconfig.InferenceServicesConfig{}
	err := render.UpdateVolumeMounts(&bare.Piece, &v1beta1.InferenceService{}, &corev1.Container{Name: "main"}, &metav1.ObjectMeta{})
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("modelPaths.modelMountPath")))
	err = render.UpdateEnvVariables(&bare.Piece, &v1beta1.InferenceService{}, &corev1.Container{Name: "main"}, &metav1.ObjectMeta{})
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("modelPaths.modelMountPath")))
	pod, err := render.EnginePodSpec(&bare.Piece, &v1beta1.InferenceService{}, &v1beta1.EngineSpec{Runner: &v1beta1.RunnerSpec{}}, &metav1.ObjectMeta{})
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("modelPaths.modelMountPath")))
	g.Expect(pod).To(gomega.BeNil())
}

func TestOverlayMountPrefixComesFromTheModelPathsBlock(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	overlays := []isvcutils.ResolvedOverlay{pvcOverlay("foo-pvc", "default", "data-pvc", "weights/v1")}
	piece := &render.Piece{InferenceServiceConfig: &controllerconfig.InferenceServicesConfig{ModelPaths: controllerconfig.ModelPathsConfig{OverlayMountPathPrefix: "/overlays"}}}
	c := &corev1.Container{}
	g.Expect(render.AppendOverlayVolumeMounts(piece, overlays, c)).To(gomega.Succeed())
	g.Expect(render.AppendOverlayEnvVars(piece, overlays, c)).To(gomega.Succeed())
	g.Expect(c.VolumeMounts[0].MountPath).To(gomega.Equal("/overlays/foo-pvc"))
	g.Expect(c.Env[0].Value).To(gomega.Equal("/overlays/foo-pvc"))

	empty := &render.Piece{}
	err := render.AppendOverlayVolumeMounts(empty, overlays, &corev1.Container{})
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("modelPaths.overlayMountPathPrefix")))
	g.Expect(render.AppendOverlayVolumeMounts(empty, []isvcutils.ResolvedOverlay{shardedOverlay("foo-sharded", "s3://bucket/tree")}, &corev1.Container{})).To(gomega.Succeed())
	g.Expect(render.AppendOverlayEnvVars(empty, overlays, &corev1.Container{})).To(gomega.MatchError(gomega.ContainSubstring("modelPaths.overlayMountPathPrefix")))
	mounted, err := render.MountedOverlays("/overlays", overlays)
	g.Expect(err).ToNot(gomega.HaveOccurred())
	g.Expect(mounted[0].MountPath).To(gomega.Equal("/overlays/foo-pvc"))
	g.Expect(render.MountedOverlaySummary("/overlays", overlays)).To(gomega.Equal(mounted))
	remote := &corev1.Container{}
	sharded := []isvcutils.ResolvedOverlay{shardedOverlay("foo-sharded", "s3://bucket/tree")}
	g.Expect(render.AppendOverlayEnvVars(empty, sharded, remote)).To(gomega.Succeed())
	g.Expect(remote.Env[0].Value).To(gomega.Equal("s3://bucket/tree"))
}

func TestHostModelPathComesFromStorage(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	host := "/node/weights"
	p := &render.Piece{
		BaseModel:     &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{Path: &host}},
		BaseModelMeta: &metav1.ObjectMeta{Name: "weights"},
	}
	pod := &corev1.Container{}
	isvc, meta := &v1beta1.InferenceService{}, &metav1.ObjectMeta{}
	g.Expect(render.UpdateVolumeMounts(p, isvc, pod, meta)).To(gomega.Succeed())
	g.Expect(render.UpdateEnvVariables(p, isvc, pod, meta)).To(gomega.Succeed())
	g.Expect(pod.VolumeMounts).To(gomega.ContainElement(corev1.VolumeMount{Name: "weights", MountPath: host, ReadOnly: true}))
	g.Expect(pod.Env).To(gomega.ContainElement(corev1.EnvVar{Name: constants.ModelPathEnvVarKey, Value: host}))
}

func TestFineTunedRunnerPathsComeFromTheModelPathsBlock(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	paths := controllerconfig.ModelPathsConfig{
		ModelMountPath: "/models", ServedModelNamePrefix: "/served",
		TFewWeightMountPath: "/adapters", TFewWeightPath: "/adapters/format/version",
	}
	vendor := string(constants.Meta)
	p := &render.Piece{
		FineTunedServing:       true,
		BaseModel:              &v1beta1.BaseModelSpec{},
		InferenceServiceConfig: &controllerconfig.InferenceServicesConfig{ModelPaths: paths},
	}
	p.BaseModel.Vendor = &vendor
	isvc := &v1beta1.InferenceService{}
	meta := &metav1.ObjectMeta{Annotations: map[string]string{constants.FineTunedAdapterInjectionKey: "weight"}}
	container := &corev1.Container{}
	g.Expect(render.UpdateVolumeMounts(p, isvc, container, meta)).To(gomega.Succeed())
	g.Expect(render.UpdateEnvVariables(p, isvc, container, meta)).To(gomega.Succeed())
	g.Expect(container.VolumeMounts).To(gomega.ContainElement(corev1.VolumeMount{Name: constants.ModelEmptyDirVolumeName, MountPath: "/models"}))
	g.Expect(container.Env).To(gomega.ContainElements(
		corev1.EnvVar{Name: constants.ModelPathEnvVarKey, Value: "/models"},
		corev1.EnvVar{Name: constants.ServedModelNameEnvVarKey, Value: "/served/weight"},
	))

	vendor = string(constants.Cohere)
	meta.Annotations[constants.BaseModelVendorAnnotationKey] = vendor
	meta.Annotations[constants.FineTunedWeightFTStrategyKey] = string(constants.TFewTrainingStrategy)
	meta.Annotations[constants.BaseModelFormat] = "format"
	container = &corev1.Container{}
	g.Expect(render.UpdateVolumeMounts(p, isvc, container, meta)).To(gomega.Succeed())
	g.Expect(render.UpdateEnvVariables(p, isvc, container, meta)).To(gomega.Succeed())
	g.Expect(container.VolumeMounts).To(gomega.ContainElements(
		corev1.VolumeMount{Name: constants.ModelEmptyDirVolumeName, MountPath: "/models/format", SubPath: constants.BaseModelVolumeMountSubPath},
		corev1.VolumeMount{Name: constants.ModelEmptyDirVolumeName, MountPath: "/adapters/format", SubPath: constants.FineTunedWeightVolumeMountSubPath, ReadOnly: true},
	))
	g.Expect(container.Env).To(gomega.ContainElement(corev1.EnvVar{Name: constants.TFewWeightPathEnvVarKey, Value: "/adapters/format/version"}))
}

func TestFineTunedRunnerNamesMissingPaths(t *testing.T) {
	for _, tc := range []struct {
		name, vendor string
		clear        func(*controllerconfig.ModelPathsConfig)
	}{
		{"servedModelNamePrefix", string(constants.Meta), func(p *controllerconfig.ModelPathsConfig) { p.ServedModelNamePrefix = "" }},
		{"tfewWeightMountPath", string(constants.Cohere), func(p *controllerconfig.ModelPathsConfig) { p.TFewWeightMountPath = "" }},
		{"tfewWeightPath", string(constants.Cohere), func(p *controllerconfig.ModelPathsConfig) { p.TFewWeightPath = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			p := &render.Piece{FineTunedServing: true, BaseModel: &v1beta1.BaseModelSpec{}, InferenceServiceConfig: testModelPathsConfig(t)}
			p.BaseModel.Vendor = &tc.vendor
			tc.clear(&p.InferenceServiceConfig.ModelPaths)
			meta := &metav1.ObjectMeta{Annotations: map[string]string{
				constants.FineTunedAdapterInjectionKey: "weight", constants.BaseModelVendorAnnotationKey: tc.vendor,
				constants.BaseModelFormat: "format", constants.FineTunedWeightFTStrategyKey: string(constants.TFewTrainingStrategy),
			}}
			spec := &v1beta1.EngineSpec{Runner: &v1beta1.RunnerSpec{Container: corev1.Container{Name: "runner"}}}
			pod, err := render.EnginePodSpec(p, &v1beta1.InferenceService{}, spec, meta)
			g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("modelPaths." + tc.name)))
			g.Expect(pod).To(gomega.BeNil())
		})
	}
}

// Model status reads stay within their allocation and API budgets.

var updateModelStatusGoldens = flag.Bool("update-model-status", false, "re-record testdata/model_status_allocations.json from this run")

const (
	modelStatusNamespace   = "fleet"
	modelStatusServiceName = "fleet"
	// modelStatusGangSize is the pods of one MultiNode group: a leader and
	// seven workers, the reference shape.
	modelStatusGangSize = 8
)

// modelStatusShape is one engine whose status the component reconciler
// writes at the end of its pass: the deployment mode, which decides what its
// pods carry, and how many pods of it the namespace holds.
type modelStatusShape struct {
	name      string
	mode      constants.DeploymentModeType
	instances int
}

// modelStatusShapes are the budget's shapes: every deployment mode at the
// largest reference replica of 4,000 pods and a quarter of it.
func modelStatusShapes() []modelStatusShape {
	var shapes []modelStatusShape
	for _, mode := range []constants.DeploymentModeType{constants.RawDeployment, constants.MultiNode, constants.OMENative} {
		for _, instances := range []int{1000, 4000} {
			shapes = append(shapes, modelStatusShape{name: fmt.Sprintf("%s/%d", mode, instances), mode: mode, instances: instances})
		}
	}
	return shapes
}

// replicas is the engine's replica count: one Instance per pod, or one per
// MultiNode group.
func (s modelStatusShape) replicas() int {
	if s.mode == constants.MultiNode {
		return s.instances / modelStatusGangSize
	}
	return s.instances
}

// modelState is what the model status writer leaves on the service: the
// transition status, the target model state and the copies it counted, -1
// when it wrote no count.
type modelState struct {
	transition v1beta1.TransitionStatus
	target     v1beta1.ModelState
	copies     int
}

func modelStateOf(s *v1beta1.InferenceServiceStatus) modelState {
	state := modelState{transition: s.ModelStatus.TransitionStatus, copies: -1}
	if s.ModelStatus.ModelRevisionStates != nil {
		state.target = s.ModelStatus.ModelRevisionStates.TargetModelState
	}
	if s.ModelStatus.ModelCopies != nil {
		state.copies = s.ModelStatus.ModelCopies.TotalCopies
	}
	return state
}

// wantModelState is the state the pods the list returns feed on a Ready
// service. RawDeployment pods and MultiNode leaders carry the app label the
// list asks for, so the service reads Loaded with the matched pods as its
// copies. An OMENative pod carries the ome.io labels alone, so the writer
// lists none and writes Pending, whatever the pods do.
func (s modelStatusShape) wantModelState(tb testing.TB) modelState {
	tb.Helper()
	switch s.mode {
	case constants.RawDeployment, constants.MultiNode:
		return modelState{transition: v1beta1.UpToDate, target: v1beta1.Loaded, copies: s.replicas()}
	case constants.OMENative:
		return modelState{transition: v1beta1.InProgress, target: v1beta1.Pending, copies: -1}
	}
	tb.Fatalf("no model state is expected for the %s mode", s.mode)
	return modelState{}
}

// namespacePods answers a List of pods the way the manager's informer cache
// answers it: it walks every pod of the namespace, keeps the ones the label
// selector matches and deep-copies those into the list. It records every pod
// list by its selector and counts the pods it copied. Every other call
// reaches the fake client it wraps.
type namespacePods struct {
	client.Client
	pods      []*corev1.Pod
	selectors []labels.Selector
	copied    int
}

func (c *namespacePods) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	podList, ok := list.(*corev1.PodList)
	if !ok {
		return c.Client.List(ctx, list, opts...)
	}
	options := client.ListOptions{}
	options.ApplyOptions(opts)
	selector := labels.Everything()
	if options.LabelSelector != nil {
		selector = options.LabelSelector
	}
	c.selectors = append(c.selectors, selector)
	podList.Items = podList.Items[:0]
	for _, pod := range c.pods {
		if options.Namespace != "" && pod.Namespace != options.Namespace {
			continue
		}
		if !selector.Matches(labels.Set(pod.Labels)) {
			continue
		}
		podList.Items = append(podList.Items, *pod.DeepCopy())
		c.copied++
	}
	return nil
}

// modelStatusFixture is one engine behind the stand-in cache: the component
// fields the reconciler hands its status writer, the service as the pass
// holds it, the engine's object metadata, and the counts of the pod lists,
// the pods copied and the writes the status writer makes.
type modelStatusFixture struct {
	fields     *BaseComponentFields
	isvc       *v1beta1.InferenceService
	objectMeta metav1.ObjectMeta
	cache      *namespacePods
	writes     *fakeclient.Calls
}

func newModelStatusFixture(tb testing.TB, shape modelStatusShape) *modelStatusFixture {
	tb.Helper()
	isvc := modelStatusServiceObject(shape)
	objectMeta := metav1.ObjectMeta{
		Name:      render.ComponentName(isvc, v1beta1.EngineComponent),
		Namespace: isvc.Namespace,
		Labels:    modelStatusComponentLabels(),
	}
	writes := fakeclient.CountingWrites()
	cache := &namespacePods{
		Client: componentClient(tb, writes),
		pods:   modelStatusFixturePods(shape, objectMeta.Name),
	}
	return &modelStatusFixture{
		fields: &BaseComponentFields{
			Piece:         render.Piece{DeploymentMode: shape.mode, Log: logr.Discard()},
			Client:        cache,
			StatusManager: status.NewStatusReconciler(),
		},
		isvc:       isvc,
		objectMeta: objectMeta,
		cache:      cache,
		writes:     writes,
	}
}

// modelStatusServiceObject is the service at rest: a model, a runtime, one
// engine in the shape's mode with no autoscaler, and a status that reads
// Ready, so the pods the list returns are read as Loaded.
func modelStatusServiceObject(shape modelStatusShape) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: modelStatusServiceName, Namespace: modelStatusNamespace,
			UID: types.UID(modelStatusServiceName + "-isvc-uid"), Generation: 1,
		},
		Spec: v1beta1.InferenceServiceSpec{
			DeploymentMode: ptr.To(shape.mode),
			Model:          &v1beta1.ModelRef{Name: "example-model"},
			Runtime:        &v1beta1.ServingRuntimeRef{Name: "example-runtime"},
			Engine: &v1beta1.EngineSpec{
				ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
					MinReplicas: ptr.To(shape.replicas()),
					MaxReplicas: shape.replicas(),
					Autoscaler:  &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone},
				},
			},
		},
	}
	for _, conditionType := range []apis.ConditionType{apis.ConditionReady, v1beta1.EngineReady, v1beta1.IngressReady} {
		isvc.Status.Conditions = append(isvc.Status.Conditions, apis.Condition{Type: conditionType, Status: corev1.ConditionTrue})
	}
	return isvc
}

// modelStatusComponentLabels are the labels the render layer puts on the
// engine's object metadata, which every mode's pods inherit.
func modelStatusComponentLabels() map[string]string {
	return map[string]string{
		constants.InferenceServicePodLabelKey: modelStatusServiceName,
		constants.OMEComponentLabel:           string(v1beta1.EngineComponent),
		constants.ServingRuntimeLabelKey:      "example-runtime",
		constants.FTServingLabelKey:           "false",
	}
}

// modelStatusFixturePods are the engine's pods as the mode renders them,
// every one Running with its main container Ready, created one second apart
// so the newest-first sort of the list has work to do. RawDeployment pods
// carry the app label; of a MultiNode group only the leader carries it; an
// OMENative pod carries the ome.io labels of the workload instead.
func modelStatusFixturePods(shape modelStatusShape, componentName string) []*corev1.Pod {
	appLabel := constants.GetRawServiceLabel(componentName)
	workloadComponent := v1beta1convert.ComponentTypeToWorkload(v1beta1.EngineComponent)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pods := make([]*corev1.Pod, 0, shape.instances)
	for i := 0; i < shape.instances; i++ {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:         modelStatusNamespace,
				Labels:            modelStatusComponentLabels(),
				CreationTimestamp: metav1.NewTime(start.Add(time.Duration(i) * time.Second)),
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: constants.MainContainerName, Image: "example.com/runtime:test"}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: constants.MainContainerName, Ready: true,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}},
			},
		}
		switch shape.mode {
		case constants.RawDeployment:
			pod.Name = fmt.Sprintf("%s-%d", componentName, i)
			pod.Labels[constants.RawDeploymentAppLabel] = appLabel
		case constants.MultiNode:
			group, member := i/modelStatusGangSize, i%modelStatusGangSize
			pod.Name = fmt.Sprintf("%s-%d-%d", componentName, group, member)
			if member == 0 {
				pod.Labels[constants.RawDeploymentAppLabel] = appLabel
			}
		case constants.OMENative:
			pod.Name = query.PodName(modelStatusServiceName, workloadComponent, int32(i), string(v1beta1.RunnerNameDefault), 0)
			pod.Labels[query.LabelManagedBy] = query.ManagedByOMENative
			pod.Labels[query.LabelInstanceIdx] = fmt.Sprint(i)
			pod.Labels[query.LabelRunner] = string(v1beta1.RunnerNameDefault)
			pod.Labels[query.LabelPodOrdinal] = "0"
			pod.Labels[query.LabelRevisionHash] = "0123456789ab"
		}
		pods = append(pods, pod)
	}
	return pods
}

// appLabelSelector is the selector the status writer lists the pods by.
func (f *modelStatusFixture) appLabelSelector() string {
	return constants.RawDeploymentAppLabel + "=" + constants.GetRawServiceLabel(f.objectMeta.Name)
}

// update runs the status writer once, as the engine reconciler does at the
// end of its pass.
func (f *modelStatusFixture) update(tb testing.TB) {
	tb.Helper()
	if err := UpdateComponentStatus(f.fields, f.isvc, v1beta1.EngineComponent, f.objectMeta, &f.isvc.Spec.Engine.ComponentExtensionSpec); err != nil {
		tb.Fatalf("UpdateComponentStatus: %v", err)
	}
}

// updateCounting runs the status writer once and returns the selectors of
// the pod lists it made, the pods those lists copied and the writes it made.
func (f *modelStatusFixture) updateCounting(tb testing.TB) (selectors []string, copied, writes int) {
	tb.Helper()
	listsBefore, copiedBefore, writesBefore := len(f.cache.selectors), f.cache.copied, f.writes.Count()
	f.update(tb)
	for _, selector := range f.cache.selectors[listsBefore:] {
		selectors = append(selectors, selector.String())
	}
	return selectors, f.cache.copied - copiedBefore, f.writes.Count() - writesBefore
}

// BenchmarkModelStatusPods is the cost of the component status writer's pod
// list per deployment mode at fleet size, with the pod lists it makes and
// the pods those lists copy beside the time.
func BenchmarkModelStatusPods(b *testing.B) {
	for _, shape := range modelStatusShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newModelStatusFixture(b, shape)
			b.ReportAllocs()
			lists, copied := len(f.cache.selectors), f.cache.copied
			b.ResetTimer()
			for b.Loop() {
				f.update(b)
			}
			b.StopTimer()
			b.ReportMetric(float64(len(f.cache.selectors)-lists)/float64(b.N), "pod-lists/op")
			b.ReportMetric(float64(f.cache.copied-copied)/float64(b.N), "pods-copied/op")
		})
	}
}

// TestModelStatusPodsStayWithinBudget holds the component status writer, per
// deployment mode at 1,000 and 4,000 pods, to the recorded golden: its
// allocations, the pod lists it makes by the app label and the pods those
// lists copy. Beside the golden: every pod list asks for the app label and
// nothing else, an OMENative status writer lists no pods, a status writer
// writes nothing to the apiserver, and the model state it leaves is the one
// the mode's pods feed.
func TestModelStatusPodsStayWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "model_status_allocations.json"), *updateModelStatusGoldens)
	defer golden.Close()
	for _, shape := range modelStatusShapes() {
		f := newModelStatusFixture(t, shape)
		golden.Check(shape.name+"/allocations", func() { f.update(t) })
		selectors, copied, writes := f.updateCounting(t)
		golden.CheckCount(shape.name+"/app-label-pod-lists", int64(len(selectors)))
		golden.CheckCount(shape.name+"/pods-copied", int64(copied))
		for _, selector := range selectors {
			if selector != f.appLabelSelector() {
				t.Errorf("%s: a pod list asked for %q; the status writer lists by %q alone", shape.name, selector, f.appLabelSelector())
			}
		}
		if shape.mode == constants.OMENative && len(selectors) != 0 {
			t.Errorf("%s: the status writer listed the pods %d times; an OMENative pod never carries the app label, so the list is not made", shape.name, len(selectors))
		}
		if writes != 0 {
			t.Errorf("%s: the status writer wrote %d times; it writes the pass's copy of the service, never the apiserver", shape.name, writes)
		}
		if got, want := modelStateOf(&f.isvc.Status), shape.wantModelState(t); got != want {
			t.Errorf("%s: model state %+v, want %+v", shape.name, got, want)
		}
	}
}

// Pod templates and Services receive different sets of annotations.

// listedAnnotations includes one key for each shipped prefix and each of OME's pod settings.
func listedAnnotations() map[string]string {
	return map[string]string{
		"k8s.grafana.com/scrape":           "true",
		"loki.grafana.com/scrape":          "true",
		"prometheus.io/scrape":             "true",
		"networking.gke.io/interfaces":     `[{"interfaceName":"eth0"}]`,
		"rdma.ome.io/auto-inject":          "true",
		"runtime.ome.io/shm-profile":       "default",
		"ome.io/inject-model-init":         "true",
		"ome.io/inject-fine-tuned-adapter": "adapter-a",
		"ome.io/inject-serving-sidecar":    "true",
	}
}

func unlistedAnnotations() map[string]string {
	return map[string]string{
		"editor.example.com/write-counter": "1",
		"scrape.example.com/port":          "8080",
	}
}

func chartPodOnlyPrefixes(t testing.TB) *controllerconfig.InferenceServicesConfig {
	t.Helper()
	return &controllerconfig.InferenceServicesConfig{PodOnlyAnnotationPrefixes: testingutils.ShippedPodOnlyAnnotationPrefixes(t)}
}

// roleSteps covers the component calls that create pod templates and the stable Service.
type roleSteps interface {
	reconcileDeployment(ctx context.Context, isvc *v1beta1.InferenceService, objectMeta metav1.ObjectMeta, podSpec *corev1.PodSpec, workerSize int, workerPodSpec *corev1.PodSpec, pdbRequest pdb.Request) (ctrl.Result, error)
	reconcileOMENativeSubresources(ctx context.Context, isvc *v1beta1.InferenceService, objectMeta metav1.ObjectMeta, podSpec *corev1.PodSpec) error
}

type routerSteps struct{ *Router }

func (r routerSteps) reconcileDeployment(ctx context.Context, isvc *v1beta1.InferenceService, objectMeta metav1.ObjectMeta, podSpec *corev1.PodSpec, _ int, _ *corev1.PodSpec, pdbRequest pdb.Request) (ctrl.Result, error) {
	return r.Router.reconcileDeployment(ctx, isvc, objectMeta, podSpec, pdbRequest)
}

// The encoder shares the decoder's deployment path and supplies its own reconciler.
type encoderSteps struct{ *Encoder }

func (e encoderSteps) reconcileDeployment(ctx context.Context, isvc *v1beta1.InferenceService, objectMeta metav1.ObjectMeta, podSpec *corev1.PodSpec, workerSize int, workerPodSpec *corev1.PodSpec, pdbRequest pdb.Request) (ctrl.Result, error) {
	return reconcilePairedRoleDeployment(ctx, &e.BaseComponentFields, e.deploymentReconciler, isvc, e.role(), objectMeta, podSpec, workerSize, workerPodSpec, pdbRequest)
}

func (e encoderSteps) reconcileOMENativeSubresources(ctx context.Context, isvc *v1beta1.InferenceService, objectMeta metav1.ObjectMeta, podSpec *corev1.PodSpec) error {
	return ReconcileOMENativeSubresources(ctx, &e.BaseComponentFields, isvc, v1beta1.EncoderComponent, e.role().ext, objectMeta, podSpec, false)
}

type roleUnderTest struct {
	component v1beta1.ComponentType
	workers   int
	steps     roleSteps
	base      *BaseComponentFields
	ext       *v1beta1.ComponentExtensionSpec
}

// The engine and decoder use gangs. The encoder and router each use a single pod.
func rolesUnderTest(cl client.Client, mode constants.DeploymentModeType, cfg *controllerconfig.InferenceServicesConfig) []roleUnderTest {
	// The roles omit their own minimum, so the dispatch reads the configured
	// one. The chart ships 1.
	deps := &ComponentDeps{Client: cl, APIReader: cl, Clientset: rawAutoscalerTestClientset(), Scheme: cl.Scheme(), Config: cfg, AutoscalerDefaults: autoscaler.Defaults{MinReplicas: ptr.To(1)}}
	in := ComponentInputs{DeploymentMode: mode}
	engineSpec := &v1beta1.EngineSpec{ComponentExtensionSpec: rawPDBTestExtension(), Leader: &v1beta1.LeaderSpec{}, Worker: &v1beta1.WorkerSpec{Size: ptr.To(7)}}
	decoderSpec := &v1beta1.DecoderSpec{ComponentExtensionSpec: rawPDBTestExtension(), Leader: &v1beta1.LeaderSpec{}, Worker: &v1beta1.WorkerSpec{Size: ptr.To(7)}}
	routerSpec := &v1beta1.RouterSpec{ComponentExtensionSpec: rawPDBTestExtension()}
	encoderSpec := &v1beta1.EncoderSpec{ComponentExtensionSpec: rawPDBTestExtension()}
	engine := NewEngine(deps, in, engineSpec).(*Engine)
	decoder := NewDecoder(deps, in, decoderSpec).(*Decoder)
	router := NewRouter(deps, in, routerSpec).(*Router)
	encoder := NewEncoder(deps, in, encoderSpec).(*Encoder)
	return []roleUnderTest{
		{v1beta1.EngineComponent, 7, engine, &engine.BaseComponentFields, &engineSpec.ComponentExtensionSpec},
		{v1beta1.DecoderComponent, 7, decoder, &decoder.BaseComponentFields, &decoderSpec.ComponentExtensionSpec},
		{v1beta1.RouterComponent, 0, routerSteps{router}, &router.BaseComponentFields, &routerSpec.ComponentExtensionSpec},
		{v1beta1.EncoderComponent, 0, encoderSteps{encoder}, &encoder.BaseComponentFields, &encoderSpec.ComponentExtensionSpec},
	}
}

func (r roleUnderTest) service() (*v1beta1.InferenceService, metav1.ObjectMeta) {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a", UID: types.UID("service-uid")}}
	annotations := listedAnnotations()
	maps.Copy(annotations, unlistedAnnotations())
	return isvc, metav1.ObjectMeta{
		Name: isvc.Name + "-" + string(r.component), Namespace: isvc.Namespace,
		Labels:      map[string]string{constants.InferenceServicePodLabelKey: isvc.Name},
		Annotations: annotations,
	}
}

func servingPod() *corev1.PodSpec {
	return &corev1.PodSpec{Containers: []corev1.Container{{
		Name: constants.MainContainerName, Image: "example.com/serving:v1",
		Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}},
	}}}
}

func (r roleUnderTest) deploy(t *testing.T, mode constants.DeploymentModeType) types.NamespacedName {
	t.Helper()
	isvc, meta := r.service()
	request := mustComponentPDBRequest(t, r.base, isvc, mode, r.component, meta, r.ext)
	var worker *corev1.PodSpec
	if r.workers > 0 {
		worker = servingPod()
	}
	_, err := r.steps.reconcileDeployment(context.Background(), isvc, meta, servingPod(), r.workers, worker, request)
	require.NoError(t, err, "%s deployment step", r.component)
	return types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}
}

// Give the replica a UID so the autoscaler can refer to it after the controller fills in its runners.
func (r roleUnderTest) seedReplica(t *testing.T, cl client.Client) {
	t.Helper()
	isvc, meta := r.service()
	require.NoError(t, cl.Create(context.Background(), &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name: meta.Name, Namespace: meta.Namespace, UID: types.UID(meta.Name + "-uid"),
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))},
		},
		Spec: v1beta1.InferenceReplicaSpec{ParentRef: &v1beta1.ParentReference{Name: isvc.Name}},
	}))
}

func TestProjectedRunnerTemplatesCarryEveryListedEntry(t *testing.T) {
	cl := componentClient(t)
	for _, role := range rolesUnderTest(cl, constants.OMENative, chartPodOnlyPrefixes(t)) {
		role.seedReplica(t, cl)
		key := role.deploy(t, constants.OMENative)
		replica := &v1beta1.InferenceReplica{}
		require.NoError(t, cl.Get(context.Background(), key, replica))
		wantRunners := 1
		if role.workers > 0 {
			wantRunners = 2
		}
		require.Len(t, replica.Spec.Runners, wantRunners, "%s runners", role.component)
		for _, runner := range replica.Spec.Runners {
			require.Equal(t, listedAnnotations(), runner.Template.Annotations, "%s %s runner template", role.component, runner.Name)
		}
	}
}

func TestStableServiceDropsEveryListedEntry(t *testing.T) {
	cl := componentClient(t)
	for _, role := range rolesUnderTest(cl, constants.OMENative, chartPodOnlyPrefixes(t)) {
		isvc, meta := role.service()
		require.NoError(t, role.steps.reconcileOMENativeSubresources(context.Background(), isvc, meta, servingPod()), "%s Service step", role.component)
		service := &corev1.Service{}
		require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, service))
		require.Equal(t, unlistedAnnotations(), service.Annotations, "%s stable Service", role.component)
	}
}

func TestRawDeploymentCarriesEveryListedEntryAndItsServiceDropsThem(t *testing.T) {
	cl := componentClient(t)
	for _, role := range rolesUnderTest(cl, constants.RawDeployment, chartPodOnlyPrefixes(t)) {
		key := role.deploy(t, constants.RawDeployment)
		deployment := &appsv1.Deployment{}
		require.NoError(t, cl.Get(context.Background(), key, deployment))
		require.Equal(t, listedAnnotations(), deployment.Spec.Template.Annotations, "%s Deployment pod template", role.component)
		service := &corev1.Service{}
		require.NoError(t, cl.Get(context.Background(), key, service))
		require.Equal(t, unlistedAnnotations(), service.Annotations, "%s Service", role.component)
	}
}

func TestLeaderWorkerSetCarriesEveryListedEntryAndItsServiceDropsThem(t *testing.T) {
	cl := componentClient(t, fakeclient.WithTypes(lws.AddToScheme))
	for _, role := range rolesUnderTest(cl, constants.MultiNode, chartPodOnlyPrefixes(t))[:2] {
		key := role.deploy(t, constants.MultiNode)
		set := &lws.LeaderWorkerSet{}
		require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: key.Namespace, Name: constants.LWSName(key.Name)}, set))
		templates := set.Spec.LeaderWorkerTemplate
		require.Equal(t, listedAnnotations(), templates.LeaderTemplate.Annotations, "%s leader template", role.component)
		onWorkers := listedAnnotations()
		delete(onWorkers, constants.PrometheusScrapeAnnotationKey)
		require.Equal(t, onWorkers, templates.WorkerTemplate.Annotations, "%s worker template", role.component)
		service := &corev1.Service{}
		require.NoError(t, cl.Get(context.Background(), key, service))
		require.Equal(t, unlistedAnnotations(), service.Annotations, "%s Service", role.component)
	}
}

func TestListedServiceAnnotationStaysOutsideTheRevision(t *testing.T) {
	ctx := context.Background()
	const key = "prometheus.io/port"
	tc := goldenCases()[0]
	tc.service.Annotations[key] = "8080"
	c := goldenClient(t, tc)

	first := renderThroughProjector(t, ctx, c, tc)
	require.Equal(t, "8080", first.Runners[0].Template.Annotations[key], "the listed service annotation reaches the runner template")
	require.Contains(t, first.ExcludedAnnotationKeys, key, "the revision hash leaves the service's key out")

	tc.service.Annotations[key] = "9090"
	second := renderThroughProjector(t, ctx, c, tc)
	require.Equal(t, "9090", second.Runners[0].Template.Annotations[key], "the new value reaches the stored runner template")
	require.Equal(t, first.RevisionHash, second.RevisionHash, "the new value mints no revision")
}

// The stable Service and PodMonitor follow the service configuration.

func stableSubresourcesService() *v1beta1.InferenceService {
	return &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns", UID: types.UID("svc-uid")}}
}

// reconcileEngineSubresources writes the stable Service and the PodMonitor
// of svc's engine over cl for the given pod under the given operator
// configuration and annotations, and returns the write's error.
func reconcileEngineSubresources(t *testing.T, cl client.Client, cfg *controllerconfig.InferenceServicesConfig, svc *v1beta1.InferenceService, pod *corev1.PodSpec, annotations map[string]string) error {
	t.Helper()
	b := &BaseComponentFields{Piece: render.Piece{Log: logr.Discard(), InferenceServiceConfig: cfg},
		Client: cl, Scheme: cl.Scheme(), DeployConfig: testDeployDefaults()}
	meta := metav1.ObjectMeta{Name: svc.Name + "-engine", Namespace: svc.Namespace, Annotations: annotations}
	return ReconcileOMENativeSubresources(context.Background(), b, svc, v1beta1.EngineComponent, &v1beta1.ComponentExtensionSpec{}, meta, pod, false)
}

// enginePodMonitor reads the PodMonitor reconcileEngineSubresources wrote.
func enginePodMonitor(t *testing.T, cl client.Client) *monitoringv1.PodMonitor {
	t.Helper()
	monitor := &monitoringv1.PodMonitor{}
	require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Name: "svc-engine", Namespace: "ns"}, monitor))
	return monitor
}

// The test: the PodMonitor scrapes the port the podMonitor block names (the
// chart's metrics) wherever it stands among the first container's ports,
// else the first port when it is named, else the block's fallback port (the
// chart's http).
func TestReconcileOMENativeSubresources_PodMonitorScrapePort(t *testing.T) {
	cases := []struct {
		name string
		pod  *corev1.PodSpec
		want string
	}{
		{"metrics after a named port", stableSubresourcesPod("http", "metrics"), "metrics"},
		{"metrics after an unnamed port", stableSubresourcesPod("", "metrics"), "metrics"},
		{"first port named, no metrics port", stableSubresourcesPod("grpc", "http"), "grpc"},
		{"first port unnamed, no metrics port", stableSubresourcesPod("", "grpc"), "http"},
		{"no ports", stableSubresourcesPod(), "http"},
		{"no containers", &corev1.PodSpec{}, "http"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cl := componentClient(t)
			require.NoError(t, reconcileEngineSubresources(t, cl, chartScrapeValues(t), stableSubresourcesService(), c.pod, nil))
			require.Equal(t, c.want, *enginePodMonitor(t, cl).Spec.PodMetricsEndpoints[0].Port)
		})
	}
}

// The test: with the chart's podMonitor block the PodMonitor carries OME's
// own endpoint first, on the scrape port at /metrics every 10s, then the
// endpoints the extra-endpoints annotation declares at the same interval.
func TestReconcileOMENativeSubresources_PodMonitorScrapeEndpoints(t *testing.T) {
	cl := componentClient(t)
	require.NoError(t, reconcileEngineSubresources(t, cl, chartScrapeValues(t), stableSubresourcesService(), stableSubresourcesPod("http", "metrics"), extraEndpointsAnnotation()))
	require.Equal(t, []monitoringv1.PodMetricsEndpoint{
		{Port: ptr.To("metrics"), Path: "/metrics", Interval: "10s"},
		{Port: ptr.To("http"), Path: "/engine_metrics", Interval: "10s"},
	}, enginePodMonitor(t, cl).Spec.PodMetricsEndpoints)
}

// The test: a podMonitor block without the scrape values writes no endpoint
// of OME's own. A Component with an extra-endpoints annotation keeps those
// endpoints; one without gets a PodMonitor with no endpoint, and the pass
// does not fail.
func TestReconcileOMENativeSubresources_PodMonitorWithoutScrapeValues(t *testing.T) {
	for _, cfg := range []*controllerconfig.InferenceServicesConfig{nil, {}} {
		cl := componentClient(t)
		require.NoError(t, reconcileEngineSubresources(t, cl, cfg, stableSubresourcesService(), stableSubresourcesPod("http", "metrics"), extraEndpointsAnnotation()))
		require.Equal(t, []monitoringv1.PodMetricsEndpoint{{Port: ptr.To("http"), Path: "/engine_metrics"}}, enginePodMonitor(t, cl).Spec.PodMetricsEndpoints)

		cl = componentClient(t)
		require.NoError(t, reconcileEngineSubresources(t, cl, cfg, stableSubresourcesService(), stableSubresourcesPod("http", "metrics"), nil))
		require.Empty(t, enginePodMonitor(t, cl).Spec.PodMetricsEndpoints)
	}
}

// The test: the service controls the stable Service and the PodMonitor, so
// both go when the service goes.
func TestReconcileOMENativeSubresources_ObjectsAreControlledByTheService(t *testing.T) {
	cl := componentClient(t)
	svc := stableSubresourcesService()
	require.NoError(t, reconcileEngineSubresources(t, cl, chartScrapeValues(t), svc, stableSubresourcesPod("http"), nil))
	key := types.NamespacedName{Name: "svc-engine", Namespace: "ns"}
	service := &corev1.Service{}
	require.NoError(t, cl.Get(context.Background(), key, service))
	require.True(t, metav1.IsControlledBy(service, svc), "the service controls its stable Service")
	require.True(t, metav1.IsControlledBy(enginePodMonitor(t, cl), svc), "the service controls its PodMonitor")
}

// The test: a refused stable Service write is reported, not swallowed, so
// the pass retries instead of writing a PodMonitor for a Service that does
// not exist.
func TestReconcileOMENativeSubresources_ReportsARefusedServiceWrite(t *testing.T) {
	refused := errors.New("refused by the test")
	cl := componentClient(t, fakeclient.FailingVerb(fakeclient.Create, fakeclient.EveryCall, refused).OnKind(&corev1.Service{}))
	err := reconcileEngineSubresources(t, cl, chartScrapeValues(t), stableSubresourcesService(), stableSubresourcesPod("http"), nil)
	require.ErrorContains(t, err, "refused by the test")
	require.ErrorContains(t, err, "stable service")
	require.Error(t, cl.Get(context.Background(), types.NamespacedName{Name: "svc-engine", Namespace: "ns"}, &monitoringv1.PodMonitor{}), "no PodMonitor is written for a Service that was not")
}

// The stable Service can run without the PodMonitor resource.

// TestReconcileOMENativeSubresources_SkipsPodMonitorWhenSchemeAbsent pins
// that an OMENative ISVC reconciles on a cluster without the Prometheus
// operator: creating the per-component PodMonitor returns "no kind is
// registered for the type v1.PodMonitor in scheme" (OME registers that
// scheme only when the CRD is present), which must not abort the reconcile
// before status is written. The stable Service must still be created; the
// PodMonitor is skipped, not fatal.
func TestReconcileOMENativeSubresources_SkipsPodMonitorWhenSchemeAbsent(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	// NOTE: monitoringv1 (PodMonitor) is deliberately NOT registered.

	cl := ctrlclientfake.NewClientBuilder().WithScheme(scheme).Build()
	b := &BaseComponentFields{Piece: render.Piece{Log: logr.Discard()}, Client: cl, Scheme: scheme}

	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "dummy", Namespace: "prod"}}
	objectMeta := metav1.ObjectMeta{Name: "dummy-engine", Namespace: "prod"}
	podSpec := &corev1.PodSpec{Containers: []corev1.Container{{
		Name:  "ome-container",
		Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8000}},
	}}}

	err := ReconcileOMENativeSubresources(context.Background(), b, isvc,
		v1beta1.EngineComponent, &v1beta1.ComponentExtensionSpec{}, objectMeta, podSpec, false)
	require.NoError(t, err, "reconcile must not fail when the PodMonitor CRD/scheme is absent")

	// The stable Service (which runs before the PodMonitor) must still exist.
	svc := &corev1.Service{}
	require.NoError(t, cl.Get(context.Background(),
		types.NamespacedName{Name: "dummy-engine", Namespace: "prod"}, svc),
		"stable Service should be created even when PodMonitor is skipped")
}

// An unresolved autoscaling policy controls when OME retries.

func holdTestResolver(t *testing.T, holdRequeue time.Duration, objs ...client.Object) *autoscaler.PolicyResolver {
	t.Helper()
	return &autoscaler.PolicyResolver{
		Client:           componentClient(t, fakeclient.WithObjects(objs...)),
		Providers:        policyrender.Providers{"cluster-prometheus": {ServerAddress: "http://prometheus.example.com:9090"}},
		Enabled:          true,
		KedaAvailable:    true,
		HoldRequeueAfter: holdRequeue,
	}
}

// holdTestPolicy renders a KEDA trigger whose query embeds {{ .MinReplicas }}
// so the bounds fed to the render are observable in the output.
func holdTestPolicy(namespace string) *v1beta1.AutoscalerPolicy {
	return &v1beta1.AutoscalerPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "request-activity-v1", Namespace: namespace, Generation: 1},
		Spec: v1beta1.AutoscalerPolicySpec{
			Class: v1beta1.AutoscalerKEDA,
			Keda: &v1beta1.KedaPolicyTemplate{
				Triggers: []v1beta1.KedaTriggerTemplate{{
					Type:        "prometheus",
					ProviderRef: &v1beta1.MetricProviderRef{Name: "cluster-prometheus"},
					Metadata: map[string]string{
						"threshold":        "1",
						"ignoreNullValues": "false",
						"query":            `((sum({inferenceservice="{{ .ISVCName }}"}) > bool 0) * {{ .MinReplicas }})`,
					},
				}},
			},
		},
	}
}

func TestResolveComponentAutoscaling_HoldRequeueAfter(t *testing.T) {
	cases := []struct {
		name string
		ttl  time.Duration
		want time.Duration
	}{
		{"config TTL drives the hold requeue", 42 * time.Second, 42 * time.Second},
		{"disabled TTL carries no periodic requeue", 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// No stored policy: the ref holds with PolicyNotFound.
			b := &BaseComponentFields{PolicyResolver: holdTestResolver(t, tc.ttl)}
			ext := refExt(1)
			isvc := holdTestISVC(ext)

			res, err := resolveComponentAutoscaling(context.Background(), b, isvc, v1beta1.EngineComponent, &ext)
			require.NoError(t, err)
			assert.True(t, res.Hold)
			assert.Equal(t, tc.want, res.RequeueAfter)

			raw, err := resolveRawComponentAutoscaling(context.Background(), b, isvc, v1beta1.EngineComponent, &ext, nil)
			require.NoError(t, err)
			assert.True(t, raw.Hold)
			assert.Equal(t, tc.want, raw.RequeueAfter)
		})
	}

	// A successful render never asks for the periodic requeue.
	t.Run("rendered outcome carries no requeue", func(t *testing.T) {
		b := &BaseComponentFields{PolicyResolver: holdTestResolver(t, 42*time.Second, holdTestPolicy("default"))}
		ext := refExt(1)
		isvc := holdTestISVC(ext)

		res, err := resolveComponentAutoscaling(context.Background(), b, isvc, v1beta1.EngineComponent, &ext)
		require.NoError(t, err)
		assert.False(t, res.Hold)
		assert.Zero(t, res.RequeueAfter)
	})
}

func TestMergeRequeueAfter(t *testing.T) {
	cases := []struct {
		name   string
		result ctrl.Result
		after  time.Duration
		want   time.Duration
	}{
		{"zero hold requeue keeps the result", ctrl.Result{RequeueAfter: 10 * time.Second}, 0, 10 * time.Second},
		{"hold requeue fills an empty result", ctrl.Result{}, 30 * time.Second, 30 * time.Second},
		{"sooner dispatcher poll wins", ctrl.Result{RequeueAfter: 10 * time.Second}, 30 * time.Second, 10 * time.Second},
		{"sooner hold requeue wins", ctrl.Result{RequeueAfter: 30 * time.Second}, 10 * time.Second, 10 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, mergeRequeueAfter(tc.result, tc.after).RequeueAfter)
		})
	}
}

// A raw component declaring min 0 with a typed-KEDA policy must render its
// {{ .MinReplicas }} literal as 0 — the same value the dispatch stamps.
func TestResolveRawComponentAutoscaling_MinZeroRendersZero(t *testing.T) {
	b := &BaseComponentFields{PolicyResolver: holdTestResolver(t, 0, holdTestPolicy("default"))}
	ext := refExt(0)
	isvc := holdTestISVC(ext)

	raw, err := resolveRawComponentAutoscaling(context.Background(), b, isvc, v1beta1.EngineComponent, &ext, nil)
	require.NoError(t, err)
	assert.False(t, raw.Hold)
	assert.True(t, raw.FromPolicy)
	require.NotNil(t, raw.Autoscaler)
	require.NotNil(t, raw.Autoscaler.Keda)
	require.NotEmpty(t, raw.Autoscaler.Keda.Triggers)
	assert.Contains(t, raw.Autoscaler.Keda.Triggers[0].Metadata["query"], "* 0)")
}

// The AutoscalerPolicyHold warning fires on transition only: once the
// component status reports the same hold reason, later passes stay silent.
func TestHoldEventDedupedByStatusCondition(t *testing.T) {
	recorder := record.NewFakeRecorder(8)
	b := &BaseComponentFields{
		Recorder:       recorder,
		PolicyResolver: holdTestResolver(t, 0),
	}
	ext := refExt(1)
	isvc := holdTestISVC(ext)

	drain := func() []string {
		var events []string
		for {
			select {
			case e := <-recorder.Events:
				events = append(events, e)
			default:
				return events
			}
		}
	}

	_, err := resolveComponentAutoscaling(context.Background(), b, isvc, v1beta1.EngineComponent, &ext)
	require.NoError(t, err)
	first := drain()
	require.Len(t, first, 1)
	assert.Contains(t, first[0], "AutoscalerPolicyHold")

	// The status writer stamps AutoscalerResolved=False with the hold reason;
	// with that recorded, a second pass over the same hold is not a transition.
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Autoscaler: &v1beta1.ComponentAutoscalerStatus{
				Conditions: []metav1.Condition{{
					Type:   v1beta1.AutoscalerResolvedCondition,
					Status: metav1.ConditionFalse,
					Reason: v1beta1.AutoscalerResolvedReasonPolicyNotFound,
				}},
			},
		},
	}
	_, err = resolveComponentAutoscaling(context.Background(), b, isvc, v1beta1.EngineComponent, &ext)
	require.NoError(t, err)
	assert.Empty(t, drain(), "same hold reason must not re-fire the event")

	raw, err := resolveRawComponentAutoscaling(context.Background(), b, isvc, v1beta1.EngineComponent, &ext, nil)
	require.NoError(t, err)
	assert.True(t, raw.Hold)
	assert.Empty(t, drain(), "raw path shares the dedupe")

	// A different hold reason is a fresh transition and must be reported.
	status := isvc.Status.Components[v1beta1.EngineComponent]
	status.Autoscaler.Conditions[0].Reason = v1beta1.AutoscalerResolvedReasonClassUnavailable
	isvc.Status.Components[v1beta1.EngineComponent] = status
	_, err = resolveComponentAutoscaling(context.Background(), b, isvc, v1beta1.EngineComponent, &ext)
	require.NoError(t, err)
	assert.Len(t, drain(), 1)
}

// Autoscaler status records which policy and settings apply.

func holdTestIR(name string, block *v1beta1.ComponentAutoscaler) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name + "-uid")},
		Spec:       v1beta1.InferenceReplicaSpec{Autoscaler: block},
	}
}

// TestDispatchIRAutoscaler_HoldRedispatchesStoredBlock pins the IR-managed
// hold: the ScaledObject is gone (deleted externally) but the IR still
// carries the stored last-known-good block, so a hold pass re-creates the
// SO from ir.Spec.Autoscaler — trigger content frozen, bounds still
// flowing from the component spec.
func TestDispatchIRAutoscaler_HoldRedispatchesStoredBlock(t *testing.T) {
	cl := componentClient(t)
	b := &BaseComponentFields{Client: cl, Scheme: cl.Scheme()}
	ext := refExt(1)
	isvc := holdTestISVC(ext)
	ir := holdTestIR("llm-a-engine", storedIRBlock())

	holdResult, holdErr := dispatchIRAutoscaler(context.Background(), b, isvc, ir,
		&ext, ComponentAutoscaling{Hold: true})
	require.NoError(t, holdErr)
	assert.Zero(t, holdResult, "a hold pass needs no requeue")

	so := &kedav1.ScaledObject{}
	require.NoError(t, cl.Get(context.Background(), types.NamespacedName{
		Namespace: ir.Namespace,
		Name:      isvcutils.GetScaledObjectName(ir.Name),
	}, so), "the hold must dispatch the SO from the IR's stored block")
	assert.Equal(t, storedIRBlock().Keda.Triggers, so.Spec.Triggers,
		"trigger content comes from ir.Spec.Autoscaler, not the (nil) pass block")
	require.NotNil(t, so.Spec.ScaleTargetRef)
	assert.Equal(t, "InferenceReplica", so.Spec.ScaleTargetRef.Kind)
	assert.Equal(t, ir.Name, so.Spec.ScaleTargetRef.Name)
	require.NotNil(t, so.Spec.MinReplicaCount)
	assert.Equal(t, int32(1), *so.Spec.MinReplicaCount)
	require.NotNil(t, so.Spec.MaxReplicaCount)
	assert.Equal(t, int32(4), *so.Spec.MaxReplicaCount)
}

// TestDispatchIRAutoscaler_HoldWithoutStoredBlockDispatchesNothing pins the
// held-first-reconcile shape: with no stored block there is nothing to
// stand on, so the hold dispatches nothing — no ScaledObject, no default
// HPA.
func TestDispatchIRAutoscaler_HoldWithoutStoredBlockDispatchesNothing(t *testing.T) {
	cl := componentClient(t)
	b := &BaseComponentFields{Client: cl, Scheme: cl.Scheme()}
	ext := refExt(1)
	isvc := holdTestISVC(ext)
	ir := holdTestIR("llm-a-engine", nil)

	holdResult, holdErr := dispatchIRAutoscaler(context.Background(), b, isvc, ir,
		&ext, ComponentAutoscaling{Hold: true})
	require.NoError(t, holdErr)
	assert.Zero(t, holdResult, "a hold pass needs no requeue")

	so := &kedav1.ScaledObject{}
	err := cl.Get(context.Background(), types.NamespacedName{
		Namespace: ir.Namespace,
		Name:      isvcutils.GetScaledObjectName(ir.Name),
	}, so)
	assert.True(t, apierrors.IsNotFound(err), "no ScaledObject may appear without a stored block, got %v", err)
	hpa := &autoscalingv2.HorizontalPodAutoscaler{}
	err = cl.Get(context.Background(), types.NamespacedName{Namespace: ir.Namespace, Name: ir.Name}, hpa)
	assert.True(t, apierrors.IsNotFound(err), "no default HPA may substitute a held policy, got %v", err)
}

// resolvedCondition extracts the AutoscalerResolved condition from the
// component's mirrored autoscaler status.
func resolvedCondition(t *testing.T, isvc *v1beta1.InferenceService, component v1beta1.ComponentType) *metav1.Condition {
	t.Helper()
	status := isvc.Status.Components[component]
	require.NotNil(t, status.Autoscaler)
	cond := apimeta.FindStatusCondition(status.Autoscaler.Conditions, v1beta1.AutoscalerResolvedCondition)
	require.NotNil(t, cond, "the AutoscalerResolved condition must be stamped for a ref-carrying component")
	return cond
}

// TestWriteComponentAutoscalerStatus_RenderedPolicyProvenance pins the
// rendered variant: specSource=policy, the provenance block carries the
// digests, the condition is True/RenderedFromPolicy, and a second
// identical pass keeps the condition's LastTransitionTime byte-stable.
func TestWriteComponentAutoscalerStatus_RenderedPolicyProvenance(t *testing.T) {
	cl := componentClient(t)
	b := &BaseComponentFields{
		Piece:          render.Piece{DeploymentMode: constants.OMENative},
		Client:         cl,
		PolicyResolver: holdTestResolver(t, 0, holdTestPolicy("default")),
	}
	ext := refExt(1)
	isvc := holdTestISVC(ext)
	objectMeta := metav1.ObjectMeta{Name: "llm-a-engine", Namespace: "default"}

	require.NoError(t, writeComponentAutoscalerStatus(b, isvc, v1beta1.EngineComponent, objectMeta, &ext))

	status := isvc.Status.Components[v1beta1.EngineComponent]
	require.NotNil(t, status.Autoscaler)
	assert.Equal(t, string(autoscaler.SpecSourcePolicy), status.Autoscaler.SpecSource)
	assert.Equal(t, v1beta1.AutoscalerKEDA, status.Autoscaler.Class)
	require.NotNil(t, status.Autoscaler.Policy)
	assert.Equal(t, "request-activity-v1", status.Autoscaler.Policy.Name)
	assert.True(t, strings.HasPrefix(status.Autoscaler.Policy.PortableDigest, "pv1:"),
		"PortableDigest = %q", status.Autoscaler.Policy.PortableDigest)
	assert.NotEmpty(t, status.Autoscaler.Policy.ResolvedDigest)
	assert.Nil(t, status.Autoscaler.ShadowedPolicyRef,
		"a rendered ref has no inline block to shadow it")

	cond := resolvedCondition(t, isvc, v1beta1.EngineComponent)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, v1beta1.AutoscalerResolvedReasonRenderedFromPolicy, cond.Reason)
	firstTransition := cond.LastTransitionTime

	require.NotNil(t, status.ScaleTargetRef)
	assert.Equal(t, "InferenceReplica", status.ScaleTargetRef.Kind)
	assert.Equal(t, "llm-a-engine", status.ScaleTargetRef.Name)

	// Second identical pass: the seeded previous condition must keep its
	// LastTransitionTime, or the mirrored status would differ every
	// reconcile and storm status updates.
	require.NoError(t, writeComponentAutoscalerStatus(b, isvc, v1beta1.EngineComponent, objectMeta, &ext))
	again := resolvedCondition(t, isvc, v1beta1.EngineComponent)
	assert.Equal(t, metav1.ConditionTrue, again.Status)
	assert.True(t, again.LastTransitionTime.Equal(&firstTransition),
		"an unchanged condition must keep its LastTransitionTime across passes")
}

// TestWriteComponentAutoscalerStatus_HoldKeepsLastClassAndProvenance pins
// the hold variant: the live scaler (last-known-good) keeps reporting
// through the previously observed class, the last successful provenance
// stays visible, and the condition flips False with the hold reason.
func TestWriteComponentAutoscalerStatus_HoldKeepsLastClassAndProvenance(t *testing.T) {
	cl := componentClient(t)
	b := &BaseComponentFields{
		Piece:          render.Piece{DeploymentMode: constants.OMENative},
		Client:         cl,
		PolicyResolver: holdTestResolver(t, 0, holdTestPolicy("default")),
	}
	ext := refExt(1)
	isvc := holdTestISVC(ext)
	objectMeta := metav1.ObjectMeta{Name: "llm-a-engine", Namespace: "default"}

	// Pass 1: the policy renders and seeds the provenance.
	require.NoError(t, writeComponentAutoscalerStatus(b, isvc, v1beta1.EngineComponent, objectMeta, &ext))
	rendered := isvc.Status.Components[v1beta1.EngineComponent].Autoscaler
	require.NotNil(t, rendered.Policy)

	// Pass 2: the policy object is gone — the resolver holds.
	b.PolicyResolver = holdTestResolver(t, 0)
	require.NoError(t, writeComponentAutoscalerStatus(b, isvc, v1beta1.EngineComponent, objectMeta, &ext))

	status := isvc.Status.Components[v1beta1.EngineComponent]
	require.NotNil(t, status.Autoscaler)
	assert.Equal(t, v1beta1.AutoscalerKEDA, status.Autoscaler.Class,
		"the hold mirrors through the previously reported class, not ManagedBy=none")
	assert.Equal(t, string(autoscaler.SpecSourcePolicy), status.Autoscaler.SpecSource)
	require.NotNil(t, status.Autoscaler.Policy,
		"the last successful provenance stays visible so operators see WHICH render is standing")
	assert.Equal(t, rendered.Policy.PortableDigest, status.Autoscaler.Policy.PortableDigest)
	assert.Equal(t, rendered.Policy.ResolvedDigest, status.Autoscaler.Policy.ResolvedDigest)

	cond := resolvedCondition(t, isvc, v1beta1.EngineComponent)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, v1beta1.AutoscalerResolvedReasonPolicyNotFound, cond.Reason)
	assert.Contains(t, cond.Message, "holding last-known-good")
}

// TestWriteComponentAutoscalerStatus_InlineShadowsPolicy pins the
// inline-precedence variant: the inline block wins (specSource=isvc,
// condition True/InlinePrecedence) and the shadow fields preview what the
// ref WOULD render.
func TestWriteComponentAutoscalerStatus_InlineShadowsPolicy(t *testing.T) {
	cl := componentClient(t)
	b := &BaseComponentFields{
		Piece:          render.Piece{DeploymentMode: constants.OMENative},
		Client:         cl,
		PolicyResolver: holdTestResolver(t, 0, holdTestPolicy("default")),
	}
	ext := refExt(1)
	ext.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA}
	isvc := holdTestISVC(ext)
	objectMeta := metav1.ObjectMeta{Name: "llm-a-engine", Namespace: "default"}

	require.NoError(t, writeComponentAutoscalerStatus(b, isvc, v1beta1.EngineComponent, objectMeta, &ext))

	status := isvc.Status.Components[v1beta1.EngineComponent]
	require.NotNil(t, status.Autoscaler)
	assert.Equal(t, string(autoscaler.SpecSourceISVC), status.Autoscaler.SpecSource)
	assert.Equal(t, v1beta1.AutoscalerHPA, status.Autoscaler.Class,
		"the inline block outranks the rendered policy")
	require.NotNil(t, status.Autoscaler.ShadowedPolicyRef)
	assert.Equal(t, "request-activity-v1", status.Autoscaler.ShadowedPolicyRef.Name)
	assert.True(t, strings.HasPrefix(status.Autoscaler.ShadowedPolicyRef.PortableDigest, "pv1:"),
		"PortableDigest = %q", status.Autoscaler.ShadowedPolicyRef.PortableDigest)
	assert.NotEmpty(t, status.Autoscaler.ShadowedPolicyRef.WouldRenderDigest,
		"the shadow previews what removing the inline block would dispatch")

	cond := resolvedCondition(t, isvc, v1beta1.EngineComponent)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, v1beta1.AutoscalerResolvedReasonInlinePrecedence, cond.Reason)
}

// TestWriteComponentAutoscalerStatus_MultiNodeRefIsInert pins the
// unsupported-mode variant: MultiNode has no autoscaler dispatch, so a ref
// never reaches the resolver (nil PolicyResolver proves it) and surfaces
// only as False/UnsupportedDeploymentMode with no published scale target.
func TestWriteComponentAutoscalerStatus_MultiNodeRefIsInert(t *testing.T) {
	cl := componentClient(t)
	b := &BaseComponentFields{Piece: render.Piece{DeploymentMode: constants.MultiNode}, Client: cl}
	ext := refExt(1)
	isvc := holdTestISVC(ext)
	objectMeta := metav1.ObjectMeta{Name: "llm-a-engine", Namespace: "default"}

	require.NoError(t, writeComponentAutoscalerStatus(b, isvc, v1beta1.EngineComponent, objectMeta, &ext))

	status := isvc.Status.Components[v1beta1.EngineComponent]
	require.NotNil(t, status.Autoscaler)
	assert.Equal(t, string(autoscaler.SpecSourceDefault), status.Autoscaler.SpecSource,
		"with the ref inert the ordinary chain resolves below the policy layer")
	assert.Nil(t, status.Autoscaler.Policy)
	assert.Nil(t, status.ScaleTargetRef,
		"MultiNode publishes no scale target")

	cond := resolvedCondition(t, isvc, v1beta1.EngineComponent)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, v1beta1.AutoscalerResolvedReasonUnsupportedMode, cond.Reason)
	assert.Contains(t, cond.Message, "inert")
}

// Models on persistent volumes supply mounts and paths to containers.

func newPVCBaseComponent(t *testing.T, uri string) *BaseComponentFields {
	return &BaseComponentFields{Piece: render.Piece{
		InferenceServiceConfig: testModelPathsConfig(t),
		BaseModel: &v1beta1.BaseModelSpec{
			Storage: &v1beta1.StorageSpec{StorageUri: ptr.To(uri)},
		},
		BaseModelMeta: &metav1.ObjectMeta{Name: "llama-7b", Namespace: "models"},
		Log:           ctrl.Log.WithName("test"),
	}}
}

func TestUpdatePodSpecVolumes_PVC(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	b := newPVCBaseComponent(t, "pvc://my-pvc/models/llama")

	podSpec := &corev1.PodSpec{}
	render.UpdatePodSpecVolumes(&b.Piece, &v1beta1.InferenceService{}, podSpec, &metav1.ObjectMeta{})

	g.Expect(podSpec.Volumes).To(gomega.HaveLen(1))
	vol := podSpec.Volumes[0]
	g.Expect(vol.Name).To(gomega.Equal("llama-7b"))
	g.Expect(vol.PersistentVolumeClaim).NotTo(gomega.BeNil())
	g.Expect(vol.PersistentVolumeClaim.ClaimName).To(gomega.Equal("my-pvc"))
	g.Expect(vol.PersistentVolumeClaim.ReadOnly).To(gomega.BeTrue())
	g.Expect(vol.HostPath).To(gomega.BeNil())
}

func TestUpdatePodSpecVolumes_PVC_ClusterScoped(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	b := newPVCBaseComponent(t, "pvc://shared:my-pvc/models/llama")

	podSpec := &corev1.PodSpec{}
	render.UpdatePodSpecVolumes(&b.Piece, &v1beta1.InferenceService{}, podSpec, &metav1.ObjectMeta{})

	g.Expect(podSpec.Volumes).To(gomega.HaveLen(1))
	g.Expect(podSpec.Volumes[0].PersistentVolumeClaim.ClaimName).To(gomega.Equal("my-pvc"))
}

func TestUpdatePodSpecVolumes_HostPath_Unchanged(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	path := "/mnt/data/models/llama"
	b := &BaseComponentFields{Piece: render.Piece{
		BaseModel: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{
			StorageUri: ptr.To("oci://n/ns/b/bucket/o/path"),
			Path:       &path,
		}},
		BaseModelMeta: &metav1.ObjectMeta{Name: "llama-7b", Namespace: "models"},
		Log:           ctrl.Log.WithName("test"),
	}}

	podSpec := &corev1.PodSpec{}
	render.UpdatePodSpecVolumes(&b.Piece, &v1beta1.InferenceService{}, podSpec, &metav1.ObjectMeta{})

	g.Expect(podSpec.Volumes).To(gomega.HaveLen(1))
	g.Expect(podSpec.Volumes[0].HostPath).NotTo(gomega.BeNil())
	g.Expect(podSpec.Volumes[0].HostPath.Path).To(gomega.Equal(path))
	g.Expect(podSpec.Volumes[0].PersistentVolumeClaim).To(gomega.BeNil())
}

func TestUpdateVolumeMounts_PVC(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	b := newPVCBaseComponent(t, "pvc://my-pvc/models/llama")

	container := &corev1.Container{Name: "main"}
	g.Expect(render.UpdateVolumeMounts(&b.Piece, &v1beta1.InferenceService{}, container, &metav1.ObjectMeta{})).To(gomega.Succeed())

	g.Expect(container.VolumeMounts).To(gomega.HaveLen(1))
	vm := container.VolumeMounts[0]
	g.Expect(vm.Name).To(gomega.Equal("llama-7b"))
	g.Expect(vm.MountPath).To(gomega.Equal("/opt/ml/model"))
	g.Expect(vm.SubPath).To(gomega.Equal("models/llama"))
	g.Expect(vm.ReadOnly).To(gomega.BeTrue())
}

func TestUpdatePodSpecNodeSelector_PVC_Skipped(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	b := newPVCBaseComponent(t, "pvc://my-pvc/models/llama")

	podSpec := &corev1.PodSpec{}
	render.UpdatePodSpecNodeSelector(&b.Piece, &v1beta1.InferenceService{}, podSpec, "")

	if podSpec.NodeSelector != nil {
		for k := range podSpec.NodeSelector {
			g.Expect(k).NotTo(gomega.HavePrefix("models.ome.io/"),
				"PVC-backed BaseModel must not get model node selector")
		}
	}
	if podSpec.Affinity != nil && podSpec.Affinity.NodeAffinity != nil {
		g.Expect(podSpec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution).
			To(gomega.BeEmpty(), "PVC-backed BaseModel must not get preferred node affinity")
	}
}

func TestUpdateEnvVariables_PVC_SetsModelPath(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	b := newPVCBaseComponent(t, "pvc://my-pvc/models/llama")

	container := &corev1.Container{Name: "main"}
	g.Expect(render.UpdateEnvVariables(&b.Piece, &v1beta1.InferenceService{}, container, &metav1.ObjectMeta{})).To(gomega.Succeed())

	var got string
	for _, e := range container.Env {
		if e.Name == constants.ModelPathEnvVarKey {
			got = e.Value
		}
	}
	g.Expect(got).To(gomega.Equal("/opt/ml/model"))
}

// Deployment autoscalers follow the component settings.

func TestRawComponentDeployment_UsesTypedKEDAForEveryComponent(t *testing.T) {
	for _, component := range []v1beta1.ComponentType{
		v1beta1.EngineComponent,
		v1beta1.DecoderComponent,
		v1beta1.RouterComponent,
	} {
		t.Run(string(component), func(t *testing.T) {
			cl := componentClient(t)
			clientset := rawAutoscalerTestClientset()
			minReplicas := 1
			ext := v1beta1.ComponentExtensionSpec{
				MinReplicas: &minReplicas,
				MaxReplicas: 4,
				Autoscaler: &v1beta1.ComponentAutoscaler{
					Class: v1beta1.AutoscalerKEDA,
					Keda: &v1beta1.KedaAutoscaler{
						Triggers: []kedav1.ScaleTriggers{{
							Type: "prometheus",
							Metadata: map[string]string{
								"serverAddress": "https://metrics.example.com",
								"query":         "requests_in_flight",
								"threshold":     "5",
							},
						}},
					},
				},
			}
			isvc := rawAutoscalerTestISVC(component, ext)
			componentMeta := metav1.ObjectMeta{
				Name:        isvc.Name + "-" + string(component),
				Namespace:   isvc.Namespace,
				Annotations: map[string]string{},
			}
			podSpec := &corev1.PodSpec{
				Containers: []corev1.Container{{Name: constants.MainContainerName, Image: "example.com/runtime:test"}},
			}
			deps := &ComponentDeps{
				DeployConfig: testDeployDefaults(),
				Client:       cl,
				Clientset:    clientset,
				Scheme:       cl.Scheme(),
				Config:       &controllerconfig.InferenceServicesConfig{},
			}

			var err error
			switch component {
			case v1beta1.EngineComponent:
				engine := NewEngine(deps, ComponentInputs{DeploymentMode: constants.RawDeployment}, isvc.Spec.Engine).(*Engine)
				request := mustComponentPDBRequest(t, &engine.BaseComponentFields, isvc, constants.RawDeployment, component, componentMeta, &isvc.Spec.Engine.ComponentExtensionSpec)
				_, err = engine.reconcileDeployment(context.Background(), isvc, componentMeta, podSpec, 0, nil, request)
			case v1beta1.DecoderComponent:
				decoder := NewDecoder(deps, ComponentInputs{DeploymentMode: constants.RawDeployment}, isvc.Spec.Decoder).(*Decoder)
				request := mustComponentPDBRequest(t, &decoder.BaseComponentFields, isvc, constants.RawDeployment, component, componentMeta, &isvc.Spec.Decoder.ComponentExtensionSpec)
				_, err = decoder.reconcileDeployment(context.Background(), isvc, componentMeta, podSpec, 0, nil, request)
			case v1beta1.RouterComponent:
				router := NewRouter(deps, ComponentInputs{DeploymentMode: constants.RawDeployment}, isvc.Spec.Router).(*Router)
				request := mustComponentPDBRequest(t, &router.BaseComponentFields, isvc, constants.RawDeployment, component, componentMeta, &isvc.Spec.Router.ComponentExtensionSpec)
				_, err = router.reconcileDeployment(context.Background(), isvc, componentMeta, podSpec, request)
			}
			require.NoError(t, err)

			so := &kedav1.ScaledObject{}
			require.NoError(t, cl.Get(context.Background(), types.NamespacedName{
				Namespace: componentMeta.Namespace,
				Name:      isvcutils.GetScaledObjectName(componentMeta.Name),
			}, so))
			assert.Equal(t, "apps/v1", so.Spec.ScaleTargetRef.APIVersion)
			assert.Equal(t, "Deployment", so.Spec.ScaleTargetRef.Kind)
			assert.Equal(t, componentMeta.Name, so.Spec.ScaleTargetRef.Name)

			hpa := &autoscalingv2.HorizontalPodAutoscaler{}
			err = cl.Get(context.Background(), types.NamespacedName{Namespace: componentMeta.Namespace, Name: componentMeta.Name}, hpa)
			assert.True(t, apierrors.IsNotFound(err), "typed KEDA must not leave an HPA")
		})
	}
}

func TestWriteComponentAutoscalerStatus_RawCompatibilityResolution(t *testing.T) {
	tests := []struct {
		name          string
		autoscaler    *v1beta1.ComponentAutoscaler
		annotations   map[string]string
		wantClass     v1beta1.AutoscalerClass
		wantManagedBy v1beta1.AutoscalerManagedBy
		wantSource    string
		wantErr       string
	}{
		{
			name:          "typed None overrides legacy HPA",
			autoscaler:    &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone},
			annotations:   map[string]string{constants.AutoscalerClass: string(constants.AutoscalerClassHPA)},
			wantClass:     v1beta1.AutoscalerNone,
			wantManagedBy: v1beta1.AutoscalerManagedByNone,
			wantSource:    "isvc",
		},
		{
			name:          "legacy HPA reports legacy source",
			annotations:   map[string]string{constants.AutoscalerClass: string(constants.AutoscalerClassHPA)},
			wantClass:     v1beta1.AutoscalerHPA,
			wantManagedBy: v1beta1.AutoscalerManagedByOME,
			wantSource:    "legacy",
		},
		{
			name:        "invalid legacy class returns an error",
			annotations: map[string]string{constants.AutoscalerClass: "unsupported"},
			wantErr:     "unknown legacy autoscaler class",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cl := componentClient(t)
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "status-raw", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{Autoscaler: tt.autoscaler},
					},
				},
			}
			base := &BaseComponentFields{Piece: render.Piece{DeploymentMode: constants.RawDeployment}, Client: cl}
			objectMeta := metav1.ObjectMeta{Name: "status-raw-engine", Namespace: "default", Annotations: tt.annotations}

			err := writeComponentAutoscalerStatus(base, isvc, v1beta1.EngineComponent, objectMeta, &v1beta1.ComponentExtensionSpec{})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			status := isvc.Status.Components[v1beta1.EngineComponent]
			require.NotNil(t, status.Autoscaler)
			assert.Equal(t, tt.wantClass, status.Autoscaler.Class)
			assert.Equal(t, tt.wantManagedBy, status.Autoscaler.ManagedBy)
			assert.Equal(t, tt.wantSource, status.Autoscaler.SpecSource)
			require.NotNil(t, status.ScaleTargetRef)
			assert.Equal(t, "apps/v1", status.ScaleTargetRef.APIVersion)
			assert.Equal(t, "Deployment", status.ScaleTargetRef.Kind)
			assert.Equal(t, objectMeta.Name, status.ScaleTargetRef.Name)
		})
	}
}
