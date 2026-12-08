package isvc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/validation"
)

// =============================================================================
// VALIDATOR INTERFACE TESTS
// =============================================================================

func TestValidateClusterBaseModelPVCNamespace(t *testing.T) {
	pvc := func(uri string) *v1beta1.BaseModelSpec {
		return &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: stringPtr(uri)}}
	}
	clusterMeta := &metav1.ObjectMeta{Name: "shared-llama"}
	namespacedMeta := &metav1.ObjectMeta{Name: "llama", Namespace: "models"}
	isvc := func(ns string) *v1beta1.InferenceService {
		return &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: ns},
			Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "shared-llama"}},
		}
	}

	tests := []struct {
		name    string
		spec    *v1beta1.BaseModelSpec
		meta    *metav1.ObjectMeta
		isvc    *v1beta1.InferenceService
		wantErr bool
	}{
		{name: "namespaced BaseModel: skip", spec: pvc("pvc://my-pvc/p"), meta: namespacedMeta, isvc: isvc("models")},
		{name: "ClusterBaseModel non-PVC: skip", spec: pvc("oci://n/ns/b/bucket/o/path"), meta: clusterMeta, isvc: isvc("team-foo")},
		{name: "ClusterBaseModel PVC same ns: ok", spec: pvc("pvc://team-foo:my-pvc/p"), meta: clusterMeta, isvc: isvc("team-foo")},
		{name: "ClusterBaseModel PVC missing ns prefix: defer to BaseModel webhook", spec: pvc("pvc://my-pvc/p"), meta: clusterMeta, isvc: isvc("team-foo")},
		{name: "ClusterBaseModel PVC cross-ns: reject", spec: pvc("pvc://shared:my-pvc/p"), meta: clusterMeta, isvc: isvc("team-foo"), wantErr: true},
		{name: "spec nil: skip", spec: nil, meta: clusterMeta, isvc: isvc("team-foo")},
		{name: "spec storage nil: skip", spec: &v1beta1.BaseModelSpec{}, meta: clusterMeta, isvc: isvc("team-foo")},
		{name: "spec storage uri nil: skip", spec: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{}}, meta: clusterMeta, isvc: isvc("team-foo")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateClusterBaseModelPVCNamespace(tc.spec, tc.meta, tc.isvc)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestInferenceServiceValidator_ValidateCreate(t *testing.T) {
	tests := []struct {
		name    string
		isvc    *v1beta1.InferenceService
		wantErr bool
	}{
		{
			name: "valid inference service",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime"},
				},
			},
			wantErr: false,
		},
		{
			name: "invalid name format",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "Test-ISVC", // Invalid name format
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime"},
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := &InferenceServiceValidator{}
			warnings, err := v.ValidateCreate(context.Background(), tt.isvc)

			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Nil(t, warnings)
			}
		})
	}
}

func TestInferenceServiceValidator_ValidateUpdate(t *testing.T) {
	tests := []struct {
		name    string
		oldIsvc *v1beta1.InferenceService
		newIsvc *v1beta1.InferenceService
		wantErr bool
	}{
		{
			name: "valid update",
			oldIsvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime"},
				},
			},
			newIsvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime"},
				},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := &InferenceServiceValidator{}
			warnings, err := v.ValidateUpdate(context.Background(), tt.oldIsvc, tt.newIsvc)

			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Nil(t, warnings)
			}
		})
	}
}

// A terminating InferenceService is admitted on UPDATE whatever its spec
// resolves to. Removing the controller's finalizer is an UPDATE, so it is
// ValidateUpdate — not the no-op ValidateDelete — that gates teardown, and
// this webhook is failurePolicy=fail: rejecting that write leaves the object
// stuck in Terminating forever with its children never garbage-collected.
// Regression test for the report that disabling a referenced BaseModel made
// every InferenceService pointing at it undeletable.
func TestInferenceServiceValidator_ValidateUpdate_Terminating(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	disabledModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{Name: "disabled-model"},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture: stringPtr("llama"),
			ModelFormat:       v1beta1.ModelFormat{Name: "llama", Version: stringPtr("1")},
			ModelExtensionSpec: v1beta1.ModelExtensionSpec{
				Disabled: boolPtr(true),
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(disabledModel).
		Build()
	validator := &InferenceServiceValidator{
		Client:          fakeClient,
		RuntimeSelector: runtimeselector.New(fakeClient),
	}

	// modelRef names the model the ISVC points at; terminating stamps the
	// deletionTimestamp the apiserver sets once `kubectl delete` has run,
	// and finalizers is the list the controller is about to empty.
	isvc := func(modelRef string, terminating bool, finalizers ...string) *v1beta1.InferenceService {
		obj := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "test-isvc",
				Namespace:  "default",
				Finalizers: finalizers,
			},
			Spec: v1beta1.InferenceServiceSpec{
				Model: &v1beta1.ModelRef{Name: modelRef},
				// Engine present with no runner config so the validator
				// takes the model/runtime resolution path.
				Engine: &v1beta1.EngineSpec{},
			},
		}
		if terminating {
			now := metav1.Now()
			obj.DeletionTimestamp = &now
		}
		return obj
	}

	const finalizer = "inferenceservice.finalizers"

	t.Run("live isvc still rejected", func(t *testing.T) {
		// The guard is scoped to teardown: on an object that is not being
		// deleted the disabled-model rule keeps firing as before.
		_, err := validator.ValidateUpdate(context.Background(),
			isvc("disabled-model", false, finalizer),
			isvc("disabled-model", false, finalizer))

		assert.Error(t, err)
		assert.Contains(t, err.Error(), "model disabled-model is disabled")
	})

	t.Run("finalizer removal on terminating isvc admitted", func(t *testing.T) {
		warnings, err := validator.ValidateUpdate(context.Background(),
			isvc("disabled-model", true, finalizer),
			isvc("disabled-model", true))

		assert.NoError(t, err)
		assert.Nil(t, warnings)
	})

	t.Run("terminating isvc whose model is gone admitted", func(t *testing.T) {
		// Same wedge, other cause: the model was deleted rather than
		// disabled, so resolution fails outright. Teardown must not care.
		warnings, err := validator.ValidateUpdate(context.Background(),
			isvc("deleted-model", true, finalizer),
			isvc("deleted-model", true))

		assert.NoError(t, err)
		assert.Nil(t, warnings)
	})

	t.Run("terminating isvc with spec.model removed admitted", func(t *testing.T) {
		// Not a dangling reference but no reference at all. With neither
		// spec.model nor spec.runtime set, a live ISVC is rejected by the
		// structural "at least one of" rule — which runs well before any
		// cluster lookup — so this pins that the guard clears structural
		// rules too, not just the ones that resolve cluster state.
		noModel := func(terminating bool, finalizers ...string) *v1beta1.InferenceService {
			obj := isvc("disabled-model", terminating, finalizers...)
			obj.Spec.Model = nil
			return obj
		}

		_, err := validator.ValidateUpdate(context.Background(),
			noModel(false, finalizer), noModel(false, finalizer))
		assert.Error(t, err, "a live ISVC with no model and no runtime must still be rejected")
		assert.Contains(t, err.Error(), "at least one of spec.model or spec.runtime must be set")

		warnings, err := validator.ValidateUpdate(context.Background(),
			noModel(true, finalizer), noModel(true))

		assert.NoError(t, err)
		assert.Nil(t, warnings)
	})
}

func TestInferenceServiceValidator_ValidateDelete(t *testing.T) {
	tests := []struct {
		name    string
		isvc    *v1beta1.InferenceService
		wantErr bool
	}{
		{
			name: "valid inference service",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := &InferenceServiceValidator{}
			warnings, err := v.ValidateDelete(context.Background(), tt.isvc)

			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Nil(t, warnings)
			}
		})
	}
}

// Traffic capability gate: the validator receives the active
// translator's typed spec.traffic capability tokens and rejects intent
// no translator can honor (reserved Metadata override) or that the
// active translator would only partially apply (multi-header hashing).
func TestValidateTrafficCapabilityGate(t *testing.T) {
	trafficISVC := func(traffic *v1beta1.TrafficSpec) *v1beta1.InferenceService {
		return &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
			Spec: v1beta1.InferenceServiceSpec{
				Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime"},
				Traffic: traffic,
			},
		}
	}
	consistentHash := v1beta1.LoadBalancingTypeConsistentHash
	multiHeaderTraffic := &v1beta1.TrafficSpec{
		Algorithm: &consistentHash,
		ConsistentHash: &v1beta1.ConsistentHashSpec{
			Type:    v1beta1.HashTypeHeader,
			Headers: []v1beta1.HashHeader{{Name: "x-tenant"}, {Name: "x-session"}},
		},
	}
	metadataTraffic := &v1beta1.TrafficSpec{
		EndpointOverride: &v1beta1.EndpointOverrideSpec{
			Type: v1beta1.EndpointOverrideTypeMetadata,
		},
	}

	t.Run("Metadata endpoint override rejected with no capability wiring", func(t *testing.T) {
		v := &InferenceServiceValidator{}
		_, err := v.ValidateCreate(context.Background(), trafficISVC(metadataTraffic))
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "ReservedEndpointOverrideType")
	})

	t.Run("Metadata endpoint override rejected when the active translator does not declare it", func(t *testing.T) {
		v := &InferenceServiceValidator{
			SupportedTrafficFields: []string{constants.TrafficCapabilityEndpointOverrideHeader},
		}
		_, err := v.ValidateCreate(context.Background(), trafficISVC(metadataTraffic))
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "ReservedEndpointOverrideType")
	})

	t.Run("multi-header hash rejected when the active translator hashes one header", func(t *testing.T) {
		v := &InferenceServiceValidator{
			SupportedTrafficFields: []string{
				constants.TrafficCapabilityAlgorithm,
				constants.TrafficCapabilityHashHeader,
			},
		}
		_, err := v.ValidateCreate(context.Background(), trafficISVC(multiHeaderTraffic))
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "UnsupportedMultiHeaderHash")
	})

	t.Run("multi-header hash admitted when the active translator declares it", func(t *testing.T) {
		v := &InferenceServiceValidator{
			SupportedTrafficFields: []string{
				constants.TrafficCapabilityAlgorithm,
				constants.TrafficCapabilityHashHeader,
				constants.TrafficCapabilityHashMultipleHeaders,
			},
		}
		_, err := v.ValidateCreate(context.Background(), trafficISVC(multiHeaderTraffic))
		assert.NoError(t, err)
	})

	t.Run("multi-header hash admitted when the provider is unknown (empty set)", func(t *testing.T) {
		// The reconciler-side BackendPolicyUnsupportedFields condition
		// covers surfacing in this configuration.
		v := &InferenceServiceValidator{}
		_, err := v.ValidateCreate(context.Background(), trafficISVC(multiHeaderTraffic))
		assert.NoError(t, err)
	})
}

// =============================================================================
// NAME VALIDATION TESTS
// =============================================================================

func TestInferenceService_NameValidation(t *testing.T) {
	tests := []struct {
		name    string
		isvc    *v1beta1.InferenceService
		wantErr bool
	}{
		{
			name: "valid name",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name: "valid-name",
				},
			},
			wantErr: false,
		},
		{
			name: "invalid name with uppercase",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name: "Invalid-Name",
				},
			},
			wantErr: true,
		},
		{
			name: "invalid name with special characters",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name: "invalid@name",
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validation.ValidateInferenceServiceName(tt.isvc.Name)

			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// =============================================================================
// AUTOSCALER VALIDATION TESTS
// =============================================================================

func TestInferenceService_AutoscalerValidation(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		wantErr     bool
		errMsg      string
	}{
		{
			name:        "no autoscaler class",
			annotations: nil,
			wantErr:     false,
		},
		{
			name:        "missing annotations map entirely",
			annotations: nil,
			wantErr:     false,
		},
		{
			name: "valid HPA autoscaler class",
			annotations: map[string]string{
				constants.AutoscalerClass: string(constants.AutoscalerClassHPA),
			},
			wantErr: false,
		},
		{
			name: "valid external autoscaler class",
			annotations: map[string]string{
				constants.AutoscalerClass: string(constants.AutoscalerClassExternal),
			},
			wantErr: false,
		},
		{
			name: "invalid autoscaler class",
			annotations: map[string]string{
				constants.AutoscalerClass: "invalid-class",
			},
			wantErr: true,
			errMsg:  "is not a supported autoscaler class type",
		},
		{
			name: "HPA autoscaler with valid CPU metric",
			annotations: map[string]string{
				constants.AutoscalerClass:   string(constants.AutoscalerClassHPA),
				constants.AutoscalerMetrics: string(constants.AutoScalerMetricsCPU),
			},
			wantErr: false,
		},
		{
			name: "HPA autoscaler with valid Memory metric",
			annotations: map[string]string{
				constants.AutoscalerClass:   string(constants.AutoscalerClassHPA),
				constants.AutoscalerMetrics: string(constants.AutoScalerMetricsMemory),
			},
			wantErr: false,
		},
		{
			name: "HPA autoscaler with invalid metrics",
			annotations: map[string]string{
				constants.AutoscalerClass:   string(constants.AutoscalerClassHPA),
				constants.AutoscalerMetrics: "invalid-metric",
			},
			wantErr: true,
			errMsg:  "is not a supported metric",
		},
		{
			name: "valid KEDA autoscaler class",
			annotations: map[string]string{
				constants.AutoscalerClass: string(constants.AutoscalerClassKEDA),
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "test-isvc",
					Namespace:   "default",
					Annotations: tt.annotations,
				},
			}

			err := func() error { _, err := validation.ValidateAutoscalerConfig(isvc); return err }()

			if tt.wantErr {
				assert.Error(t, err)
				if tt.errMsg != "" {
					assert.Contains(t, err.Error(), tt.errMsg)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestInferenceService_TargetUtilizationValidation(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		wantErr     bool
	}{
		{
			name:        "no target utilization percentage",
			annotations: nil,
			wantErr:     false,
		},
		{
			name: "valid target utilization percentage",
			annotations: map[string]string{
				constants.TargetUtilizationPercentage: "50",
			},
			wantErr: false,
		},
		{
			name: "invalid target utilization percentage (too low)",
			annotations: map[string]string{
				constants.TargetUtilizationPercentage: "0",
			},
			wantErr: true,
		},
		{
			name: "invalid target utilization percentage (too high)",
			annotations: map[string]string{
				constants.TargetUtilizationPercentage: "150",
			},
			wantErr: true,
		},
		{
			name: "invalid target utilization percentage (not a number)",
			annotations: map[string]string{
				constants.TargetUtilizationPercentage: "not-a-number",
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "test-isvc",
					Namespace:   "default",
					Annotations: tt.annotations,
				},
			}

			err := validation.ValidateAutoscalerTargetUtilizationPercentage(isvc)

			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// Test missing branches in validateHPAMetrics
func TestValidateHPAMetrics_AllMetrics(t *testing.T) {
	validMetrics := []string{
		string(constants.AutoScalerMetricsCPU),
		string(constants.AutoScalerMetricsMemory),
	}

	for _, metric := range validMetrics {
		t.Run(metric, func(t *testing.T) {
			err := validation.ValidateHPAMetrics(metric)
			assert.NoError(t, err)
		})
	}

	t.Run("invalid metric", func(t *testing.T) {
		err := validation.ValidateHPAMetrics("invalid-metric")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "is not a supported metric")
	})
}

// =============================================================================
// ENGINE/DECODER VALIDATION TESTS
// =============================================================================

func TestInferenceService_EngineDecoderValidation(t *testing.T) {
	tests := []struct {
		name       string
		hasEngine  bool
		hasDecoder bool
		wantErr    bool
		errMsg     string
	}{
		{
			name:       "no decoder, no engine - should pass",
			hasEngine:  false,
			hasDecoder: false,
			wantErr:    false,
		},
		{
			name:       "has engine, has decoder - should pass",
			hasEngine:  true,
			hasDecoder: true,
			wantErr:    false,
		},
		{
			name:       "no engine, has decoder - should fail",
			hasEngine:  false,
			hasDecoder: true,
			wantErr:    true,
			errMsg:     "decoder cannot be specified without engine",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{},
			}

			// Add engine if needed
			if tt.hasEngine {
				isvc.Spec.Engine = &v1beta1.EngineSpec{}
			}

			// Add decoder if needed
			if tt.hasDecoder {
				isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
			}

			err := validation.ValidateEngineDecoderConfig(&isvc.Spec)

			if tt.wantErr {
				assert.Error(t, err)
				if tt.errMsg != "" {
					assert.Contains(t, err.Error(), tt.errMsg)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestInferenceService_OMENativeEngineDecoderCoupling(t *testing.T) {
	annot := func(mode string) v1beta1.ComponentExtensionSpec {
		return v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{constants.DeploymentMode: mode},
		}
	}
	withRunner := &v1beta1.RunnerSpec{Container: v1.Container{Image: "test-image:latest"}}

	tests := []struct {
		name    string
		isvc    *v1beta1.InferenceService
		wantErr bool
		errMsg  string
	}{
		{
			name: "engine and decoder both OMENative - passes",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime", AutoSync: boolPtr(false)},
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: annot(string(constants.OMENative)),
						Runner:                 withRunner,
					},
					Decoder: &v1beta1.DecoderSpec{
						ComponentExtensionSpec: annot(string(constants.OMENative)),
					},
				},
			},
		},
		{
			name: "engine OMENative, decoder unset - rejected",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: annot(string(constants.OMENative)),
						Runner:                 withRunner,
					},
					Decoder: &v1beta1.DecoderSpec{},
				},
			},
			wantErr: true,
			errMsg:  "InvalidDeploymentModeCombination",
		},
		{
			name: "engine OMENative, decoder MultiNode - rejected",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: annot(string(constants.OMENative)),
						Runner:                 withRunner,
					},
					Decoder: &v1beta1.DecoderSpec{
						ComponentExtensionSpec: annot(string(constants.MultiNode)),
					},
				},
			},
			wantErr: true,
			errMsg:  "InvalidDeploymentModeCombination",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := &InferenceServiceValidator{}
			_, err := v.ValidateCreate(context.Background(), tt.isvc)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errMsg != "" {
					assert.Contains(t, err.Error(), tt.errMsg)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestInferenceService_LeaderWorkerPairing(t *testing.T) {
	sizePtr := func(v int) *int { return &v }
	withRunner := &v1beta1.RunnerSpec{Container: v1.Container{Image: "test-image:latest"}}

	tests := []struct {
		name    string
		isvc    *v1beta1.InferenceService
		wantErr bool
		errSub  string
	}{
		{
			name: "engine: leader + worker(size=3) - valid",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime", AutoSync: boolPtr(false)},
					Engine: &v1beta1.EngineSpec{
						Runner: withRunner,
						Leader: &v1beta1.LeaderSpec{},
						Worker: &v1beta1.WorkerSpec{Size: sizePtr(3)},
					},
				},
			},
		},
		{
			name: "engine: leader only - rejected",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						Runner: withRunner,
						Leader: &v1beta1.LeaderSpec{},
					},
				},
			},
			wantErr: true,
			errSub:  "InvalidLeaderWorkerPairing",
		},
		{
			name: "engine: worker only - rejected",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						Runner: withRunner,
						Worker: &v1beta1.WorkerSpec{Size: sizePtr(3)},
					},
				},
			},
			wantErr: true,
			errSub:  "InvalidLeaderWorkerPairing",
		},
		{
			name: "decoder: leader only - rejected",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{Runner: withRunner},
					Decoder: &v1beta1.DecoderSpec{
						Leader: &v1beta1.LeaderSpec{},
					},
				},
			},
			wantErr: true,
			errSub:  "decoder.leader",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := &InferenceServiceValidator{}
			_, err := v.ValidateCreate(context.Background(), tt.isvc)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errSub != "" {
					assert.Contains(t, err.Error(), tt.errSub)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestHasFullRunnerConfig(t *testing.T) {
	tests := []struct {
		name     string
		engine   *v1beta1.EngineSpec
		expected bool
	}{
		{
			name:     "nil engine",
			engine:   nil,
			expected: false,
		},
		{
			name:     "empty engine",
			engine:   &v1beta1.EngineSpec{},
			expected: false,
		},
		{
			name: "engine with runner but no image",
			engine: &v1beta1.EngineSpec{
				Runner: &v1beta1.RunnerSpec{},
			},
			expected: false,
		},
		{
			name: "engine with runner and image",
			engine: &v1beta1.EngineSpec{
				Runner: &v1beta1.RunnerSpec{
					Container: v1.Container{
						Image: "test-image:latest",
					},
				},
			},
			expected: true,
		},
		{
			name: "engine with leader and worker with images",
			engine: &v1beta1.EngineSpec{
				Leader: &v1beta1.LeaderSpec{
					Runner: &v1beta1.RunnerSpec{
						Container: v1.Container{
							Image: "leader-image:latest",
						},
					},
				},
				Worker: &v1beta1.WorkerSpec{
					Runner: &v1beta1.RunnerSpec{
						Container: v1.Container{
							Image: "worker-image:latest",
						},
					},
				},
			},
			expected: true,
		},
		{
			name: "engine with leader but no worker",
			engine: &v1beta1.EngineSpec{
				Leader: &v1beta1.LeaderSpec{
					Runner: &v1beta1.RunnerSpec{
						Container: v1.Container{
							Image: "leader-image:latest",
						},
					},
				},
			},
			expected: false,
		},
		{
			name: "has worker but no leader",
			engine: &v1beta1.EngineSpec{
				Worker: &v1beta1.WorkerSpec{
					Runner: &v1beta1.RunnerSpec{
						Container: v1.Container{
							Image: "worker-image:latest",
						},
					},
				},
				// No leader
			},
			expected: false,
		},
		{
			name: "has leader and worker but leader has no image",
			engine: &v1beta1.EngineSpec{
				Leader: &v1beta1.LeaderSpec{
					Runner: &v1beta1.RunnerSpec{
						Container: v1.Container{
							// No image
						},
					},
				},
				Worker: &v1beta1.WorkerSpec{
					Runner: &v1beta1.RunnerSpec{
						Container: v1.Container{
							Image: "worker-image:latest",
						},
					},
				},
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := hasFullRunnerConfig(tt.engine)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// =============================================================================
// RUNTIME RESOLUTION TESTS
// =============================================================================

type runtimeLookupSpy struct {
	runtimeselector.Selector
	getRuntimeCalls int
}

func (s *runtimeLookupSpy) GetRuntime(_ context.Context, _, _, _ string) (*v1beta1.ServingRuntimeSpec, bool, error) {
	s.getRuntimeCalls++
	return nil, false, errors.New("runtime lookup must not be called")
}

func TestInferenceService_RuntimeOnlyRuntimeState(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	enabledRuntime := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "enabled-runtime"},
	}
	disabledRuntime := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "disabled-runtime"},
		Spec: v1beta1.ServingRuntimeSpec{
			Disabled: boolPtr(true),
		},
	}

	tests := []struct {
		name     string
		objects  []client.Object
		runtime  *v1beta1.ServingRuntimeRef
		wantErr  string
		noLookup bool
	}{
		{
			name:    "enabled live-synced runtime is allowed",
			objects: []client.Object{enabledRuntime},
			runtime: &v1beta1.ServingRuntimeRef{Name: "enabled-runtime"},
		},
		{
			name:    "disabled live-synced runtime is rejected",
			objects: []client.Object{disabledRuntime},
			runtime: &v1beta1.ServingRuntimeRef{Name: "disabled-runtime", AutoSync: boolPtr(true)},
			wantErr: "disabled",
		},
		{
			name:    "missing live-synced runtime is allowed",
			runtime: &v1beta1.ServingRuntimeRef{Name: "missing-runtime"},
		},
		{
			name:     "disabled source with autoSync false is allowed",
			objects:  []client.Object{disabledRuntime},
			runtime:  &v1beta1.ServingRuntimeRef{Name: "disabled-runtime", AutoSync: boolPtr(false)},
			noLookup: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tt.objects...).
				Build()
			var selector runtimeselector.Selector = runtimeselector.New(fakeClient)
			var lookupSpy *runtimeLookupSpy
			if tt.noLookup {
				lookupSpy = &runtimeLookupSpy{Selector: selector}
				selector = lookupSpy
			}
			validator := &InferenceServiceValidator{
				Client:          fakeClient,
				RuntimeSelector: selector,
			}
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "runtime-only", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: tt.runtime,
					Engine:  &v1beta1.EngineSpec{},
				},
			}

			_, err := validator.validateRuntimeAndModelResolution(context.Background(), isvc)
			if tt.noLookup {
				assert.Zero(t, lookupSpy.getRuntimeCalls)
			}
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestInferenceService_RuntimeResolution(t *testing.T) {
	// Create test models with different configurations
	enabledModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name: "enabled-model",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelType:          stringPtr("text-generation"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1"),
			},
		},
	}

	disabledModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name: "disabled-model",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelType:          stringPtr("text-generation"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1"),
			},
			ModelExtensionSpec: v1beta1.ModelExtensionSpec{
				Disabled: boolPtr(true),
			},
		},
	}

	explicitlyEnabledModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name: "explicitly-enabled-model",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelType:          stringPtr("text-generation"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1"),
			},
			ModelExtensionSpec: v1beta1.ModelExtensionSpec{
				Disabled: boolPtr(false), // Explicitly enabled
			},
		},
	}

	modelWithEmptyFormat := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name: "model-empty-format",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelType:          stringPtr("text-generation"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name: "", // Empty name
			},
		},
	}

	// Create test runtimes
	testRuntime := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-runtime",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					Name:    "llama",
					Version: stringPtr("1"),
				},
			},
		},
	}

	runtimeWithWrongVersion := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "wrong-version-runtime",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					Name:    "llama",
					Version: stringPtr("2"), // Wrong version
				},
			},
		},
	}

	runtimeWithNoNameMatch := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "no-name-match-runtime",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					Name:    "gpt", // Different name
					Version: stringPtr("1"),
				},
			},
		},
	}

	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	tests := []struct {
		name    string
		objects []client.Object
		isvc    *v1beta1.InferenceService
		wantErr bool
		errMsg  string
	}{
		{
			name:    "no engine - should skip validation",
			objects: []client.Object{enabledModel, testRuntime},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{},
			},
			wantErr: false,
		},
		{
			name:    "engine with runtime specified - should pass",
			objects: []client.Object{enabledModel, testRuntime},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{
						Name: "test-runtime",
					},
					Engine: &v1beta1.EngineSpec{
						Runner: &v1beta1.RunnerSpec{
							Container: v1.Container{
								Image: "test-image:latest",
							},
						},
					},
				},
			},
			wantErr: false,
		},
		{
			name:    "engine with complete runner config - should pass",
			objects: []client.Object{enabledModel, testRuntime},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						Runner: &v1beta1.RunnerSpec{
							Container: v1.Container{
								Image: "test-image:latest",
							},
						},
					},
				},
			},
			wantErr: false,
		},
		{
			name:    "engine without runtime and no model - should fail",
			objects: []client.Object{enabledModel, testRuntime},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						// No runner, incomplete config
					},
				},
			},
			wantErr: true,
			errMsg:  "model reference is required when runtime is not specified and engine does not have complete runner configuration",
		},
		{
			name:    "model not found",
			objects: []client.Object{}, // Empty - no model
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "nonexistent-model",
					},
					Engine: &v1beta1.EngineSpec{
						// Incomplete config to trigger resolution
					},
				},
			},
			wantErr: true,
			errMsg:  "failed to resolve model nonexistent-model",
		},
		{
			name:    "disabled model",
			objects: []client.Object{disabledModel},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "disabled-model",
					},
					Engine: &v1beta1.EngineSpec{
						// Incomplete config to trigger resolution
					},
				},
			},
			wantErr: true,
			errMsg:  "model disabled-model is disabled",
		},
		{
			name:    "explicitly enabled model",
			objects: []client.Object{explicitlyEnabledModel, testRuntime},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "explicitly-enabled-model",
					},
					Engine: &v1beta1.EngineSpec{
						// Incomplete config to trigger resolution
					},
				},
			},
			wantErr: true, // Still fails because runtime matching is complex
			errMsg:  "no supporting runtime found",
		},
		{
			name:    "enabled model with no supporting runtimes",
			objects: []client.Object{enabledModel}, // No runtime
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "enabled-model",
					},
					Engine: &v1beta1.EngineSpec{
						// Incomplete config to trigger resolution
					},
				},
			},
			wantErr: true,
			errMsg:  "no supporting runtime found for model enabled-model",
		},
		{
			name:    "model with empty format name",
			objects: []client.Object{modelWithEmptyFormat, testRuntime},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "model-empty-format",
					},
					Engine: &v1beta1.EngineSpec{
						// Incomplete config to trigger resolution
					},
				},
			},
			wantErr: true,
			errMsg:  "no supporting runtime found",
		},
		{
			name:    "runtime with wrong version",
			objects: []client.Object{enabledModel, runtimeWithWrongVersion},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "enabled-model",
					},
					Engine: &v1beta1.EngineSpec{
						// Incomplete config to trigger resolution
					},
				},
			},
			wantErr: true,
			errMsg:  "no supporting runtime found",
		},
		{
			name:    "runtime with no name match",
			objects: []client.Object{enabledModel, runtimeWithNoNameMatch},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "enabled-model",
					},
					Engine: &v1beta1.EngineSpec{
						// Incomplete config to trigger resolution
					},
				},
			},
			wantErr: true,
			errMsg:  "no supporting runtime found",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tt.objects...).
				Build()

			validator := &InferenceServiceValidator{
				Client:          fakeClient,
				RuntimeSelector: runtimeselector.New(fakeClient),
			}

			_, err := validator.validateRuntimeAndModelResolution(context.Background(), tt.isvc)

			if tt.wantErr {
				assert.Error(t, err)
				if tt.errMsg != "" {
					assert.Contains(t, err.Error(), tt.errMsg)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// =============================================================================
// COMPREHENSIVE VALIDATION TESTS
// =============================================================================

func TestValidateInferenceService_ComprehensiveErrorPaths(t *testing.T) {
	// Create fake client with test data
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()

	validator := &InferenceServiceValidator{
		Client:          fakeClient,
		RuntimeSelector: runtimeselector.New(fakeClient),
	}

	tests := []struct {
		name    string
		isvc    *v1beta1.InferenceService
		wantErr bool
		errMsg  string
	}{
		{
			name: "invalid name should fail",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "Invalid-Name", // Invalid format
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{},
			},
			wantErr: true,
			errMsg:  "invalid InferenceService name",
		},
		{
			name: "invalid autoscaler should fail",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					Annotations: map[string]string{
						constants.AutoscalerClass: "invalid-class",
					},
				},
				Spec: v1beta1.InferenceServiceSpec{},
			},
			wantErr: true,
			errMsg:  "is not a supported autoscaler class type",
		},
		{
			name: "invalid target utilization should fail",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					Annotations: map[string]string{
						constants.TargetUtilizationPercentage: "150", // Invalid
					},
				},
				Spec: v1beta1.InferenceServiceSpec{},
			},
			wantErr: true,
			errMsg:  "target utilization percentage should be a [1-100] integer",
		},
		{
			name: "decoder without engine should fail",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Decoder: &v1beta1.DecoderSpec{}, // Decoder without engine
				},
			},
			wantErr: true,
			errMsg:  "decoder cannot be specified without engine",
		},
		{
			name: "engine without runtime and model should fail",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						// Incomplete config, no runtime, no model
					},
				},
			},
			wantErr: true,
			errMsg:  "at least one of spec.model or spec.runtime must be set",
		},
		{
			// Lean path: model omitted, runtime named explicitly. The
			// validator must accept this — model parsing + runtime
			// auto-select is skipped by the controller, and the runtime
			// is fetched as-is.
			name: "no model + runtime named (lean path) - passes",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "test-lean", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime"},
					Engine:  &v1beta1.EngineSpec{},
				},
			},
		},
		{
			// Lean path failure: only spec.runtime.name=="" — caught by
			// the same Model-OR-Runtime rule.
			name: "no model + empty runtime name should fail",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "test-lean-bad", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: ""},
					Engine:  &v1beta1.EngineSpec{},
				},
			},
			wantErr: true,
			errMsg:  "at least one of spec.model or spec.runtime must be set",
		},
		// Explicit-pin admission validation.
		{
			name: "explicit revision pin with autoSync=false (cluster) passes",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "pin-ok", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{
						Name:     "srt-llama-pd",
						AutoSync: boolPtr(false),
						Revision: stringPtr("cr-srt-llama-pd-abc12345"),
					},
					Engine: &v1beta1.EngineSpec{},
				},
			},
		},
		{
			name: "explicit revision pin with autoSync=true rejected",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "pin-conflict", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{
						Name:     "srt-llama-pd",
						AutoSync: boolPtr(true),
						Revision: stringPtr("cr-srt-llama-pd-abc12345"),
					},
					Engine: &v1beta1.EngineSpec{},
				},
			},
			wantErr: true,
			errMsg:  "AutoSync=true would silently ignore the pin",
		},
		{
			name: "explicit revision pin with autoSync omitted (defaults true) rejected",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "pin-defaultsync", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{
						Name:     "srt-llama-pd",
						Revision: stringPtr("cr-srt-llama-pd-abc12345"),
					},
					Engine: &v1beta1.EngineSpec{},
				},
			},
			wantErr: true,
			errMsg:  "AutoSync=true would silently ignore the pin",
		},
		{
			name: "explicit revision pin naming a DIFFERENT runtime rejected",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "pin-wrong-runtime", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{
						Name:     "srt-llama-pd",
						AutoSync: boolPtr(false),
						Revision: stringPtr("cr-srt-other-abc12345"),
					},
					Engine: &v1beta1.EngineSpec{},
				},
			},
			wantErr: true,
			errMsg:  "does not match the expected naming convention",
		},
		{
			name: "explicit revision pin with malformed hash rejected",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "pin-bad-hash", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{
						Name:     "srt-llama-pd",
						AutoSync: boolPtr(false),
						Revision: stringPtr("cr-srt-llama-pd-XYZ"),
					},
					Engine: &v1beta1.EngineSpec{},
				},
			},
			wantErr: true,
			errMsg:  "does not match the expected naming convention",
		},
		{
			name: "explicit revision pin for namespaced runtime (correct scope) passes",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "pin-ns-ok", Namespace: "team-a"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{
						Name:     "srt-foo",
						Kind:     stringPtr("ServingRuntime"),
						AutoSync: boolPtr(false),
						Revision: stringPtr("r-team-a-srt-foo-abc12345"),
					},
					Engine: &v1beta1.EngineSpec{},
				},
			},
		},
		{
			name: "explicit revision pin for namespaced runtime, wrong namespace prefix rejected",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "pin-ns-bad", Namespace: "team-a"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{
						Name:     "srt-foo",
						Kind:     stringPtr("ServingRuntime"),
						AutoSync: boolPtr(false),
						Revision: stringPtr("r-team-b-srt-foo-abc12345"),
					},
					Engine: &v1beta1.EngineSpec{},
				},
			},
			wantErr: true,
			errMsg:  "does not match the expected naming convention",
		},
		{
			name: "no explicit revision pin → validator no-op",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "no-pin", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: "srt-llama-pd", AutoSync: boolPtr(false)},
					Engine:  &v1beta1.EngineSpec{},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			warnings, err := validator.validateInferenceService(context.Background(), tt.isvc)

			if tt.wantErr {
				assert.Error(t, err)
				if tt.errMsg != "" {
					assert.Contains(t, err.Error(), tt.errMsg)
				}
			} else {
				assert.NoError(t, err)
				assert.Empty(t, warnings)
			}
		})
	}
}

// =============================================================================
// COMPREHENSIVE RESOLVEMODELANDRUNTIME TESTS
// =============================================================================

func TestResolveModelAndRuntime_Comprehensive(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	// Simple model that will generate label "mt:llama:1:llama"
	simpleModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name: "simple-model",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1.0.0"),
			},
		},
	}

	// Disabled model
	disabledModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name: "disabled-model",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1.0.0"),
			},
			ModelExtensionSpec: v1beta1.ModelExtensionSpec{
				Disabled: boolPtr(true),
			},
		},
	}

	// Runtime that matches the simple model with AutoSelect=true
	matchingRuntime := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "matching-runtime",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat: &v1beta1.ModelFormat{
						Name:    "llama",
						Version: stringPtr("1.0.0"),
						Weight:  int64(1), // Optional weight
					},
					ModelArchitecture: stringPtr("llama"),
					AutoSelect:        boolPtr(true), // Critical for matching
				},
			},
		},
	}

	// Runtime without AutoSelect (won't match)
	nonAutoSelectRuntime := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "non-autoselect-runtime",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat: &v1beta1.ModelFormat{
						Name:    "llama",
						Version: stringPtr("1.0.0"),
						Weight:  int64(1),
					},
					ModelArchitecture: stringPtr("llama"),
					AutoSelect:        boolPtr(false), // Won't match
				},
			},
		},
	}

	tests := []struct {
		name         string
		objects      []client.Object
		isvc         *v1beta1.InferenceService
		wantErr      bool
		errMsg       string
		wantWarnings int
	}{
		{
			name:    "model not found",
			objects: []client.Object{},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "nonexistent-model",
					},
				},
			},
			wantErr: true,
			errMsg:  "failed to resolve model nonexistent-model",
		},
		{
			name:    "model disabled",
			objects: []client.Object{disabledModel},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "disabled-model",
					},
				},
			},
			wantErr: true,
			errMsg:  "model disabled-model is disabled",
		},
		{
			name:    "successful runtime resolution",
			objects: []client.Object{simpleModel, matchingRuntime},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "simple-model",
					},
				},
			},
			wantErr:      false,
			wantWarnings: 1,
		},
		{
			name:    "no supporting runtime found",
			objects: []client.Object{simpleModel, nonAutoSelectRuntime},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "simple-model",
					},
				},
			},
			wantErr: true,
			errMsg:  "no supporting runtime found for model simple-model",
		},
		{
			name:    "no runtimes at all",
			objects: []client.Object{simpleModel},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "simple-model",
					},
				},
			},
			wantErr: true,
			errMsg:  "no supporting runtime found for model simple-model",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tt.objects...).
				Build()

			validator := &InferenceServiceValidator{
				Client:          fakeClient,
				RuntimeSelector: runtimeselector.New(fakeClient),
			}

			warnings, err := validator.resolveModelAndRuntime(context.Background(), tt.isvc, admission.Warnings{})

			if tt.wantErr {
				assert.Error(t, err)
				if tt.errMsg != "" {
					assert.Contains(t, err.Error(), tt.errMsg)
				}
			} else {
				assert.NoError(t, err)
				if tt.wantWarnings > 0 {
					assert.Len(t, warnings, tt.wantWarnings)
					assert.Contains(t, warnings[0], "will be auto-selected for model")
				}
			}
		})
	}
}

func TestResolveModelAndRuntime_ExplicitShardedRuntimeRequiresConfiguredCacheProvider(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	distribution := v1beta1.DistributionSharded
	model := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sharded-model",
			Namespace: "default",
		},
		Spec: v1beta1.BaseModelSpec{
			Distribution: &distribution,
			ModelFormat:  v1beta1.ModelFormat{Name: "safetensors"},
		},
	}
	cacheRuntime := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "cache-runtime",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat:         &v1beta1.ModelFormat{Name: "safetensors"},
					ModelCacheProviders: []v1beta1.ModelCacheProvider{v1beta1.DragonFly},
				},
			},
		},
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
		},
		Spec: v1beta1.InferenceServiceSpec{
			Model: &v1beta1.ModelRef{Name: "sharded-model"},
			Runtime: &v1beta1.ServingRuntimeRef{
				Name: "cache-runtime",
			},
		},
	}

	tests := []struct {
		name          string
		cacheProvider string
		wantErr       bool
		errMsg        string
	}{
		{
			name:          "configured provider accepts explicit runtime",
			cacheProvider: string(v1beta1.DragonFly),
		},
		{
			name:    "missing provider rejects explicit runtime",
			wantErr: true,
			errMsg:  "no model cache provider is configured",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(model.DeepCopy(), cacheRuntime.DeepCopy()).
				Build()
			selectorConfig := runtimeselector.NewConfig(fakeClient)
			selectorConfig.ModelCacheProvider = tt.cacheProvider
			validator := &InferenceServiceValidator{
				Client:          fakeClient,
				RuntimeSelector: runtimeselector.NewWithConfig(selectorConfig),
			}

			warnings, err := validator.resolveModelAndRuntime(context.Background(), isvc.DeepCopy(), admission.Warnings{})

			if tt.wantErr {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tt.errMsg)
				return
			}
			assert.NoError(t, err)
			// A valid explicit runtime emits no advisory warning — the
			// redundant "is valid for model" Warning was dropped.
			assert.Empty(t, warnings)
		})
	}
}

// TestResolveModelAndRuntime_ExplicitRuntimeCompatIsAdvisory pins the
// behavior change: when a runtime is named explicitly, a pure
// supportedModelFormats mismatch (format / architecture / framework) is
// downgraded from a hard admission error to an advisory warning and the
// ISVC is admitted. The auto-select path (no explicit runtime) must still
// hard-fail when nothing supports the model.
func TestResolveModelAndRuntime_ExplicitRuntimeCompatIsAdvisory(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	// llama model.
	llamaModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-model"},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1.0.0"),
			},
		},
	}

	// A generic runtime that only *declares* support for a different
	// architecture/format ("gpt"). It does not enumerate "llama", so the
	// compatibility matcher reports a mismatch — but the operator named it
	// explicitly, so admission should warn-and-admit rather than reject.
	genericRuntime := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "generic-runtime"},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat:       &v1beta1.ModelFormat{Name: "gpt", Version: stringPtr("1.0.0")},
					ModelArchitecture: stringPtr("gpt"),
					AutoSelect:        boolPtr(true),
				},
			},
		},
	}

	// A runtime that genuinely declares support for llama.
	matchingRuntime := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "matching-runtime"},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat:       &v1beta1.ModelFormat{Name: "llama", Version: stringPtr("1.0.0"), Weight: int64(1)},
					ModelArchitecture: stringPtr("llama"),
					AutoSelect:        boolPtr(true),
				},
			},
		},
	}

	t.Run("explicit runtime + format mismatch is admitted with advisory warning", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(llamaModel.DeepCopy(), genericRuntime.DeepCopy()).
			Build()
		validator := &InferenceServiceValidator{
			Client:          fakeClient,
			RuntimeSelector: runtimeselector.New(fakeClient),
		}
		isvc := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
			Spec: v1beta1.InferenceServiceSpec{
				Model:   &v1beta1.ModelRef{Name: "llama-model"},
				Runtime: &v1beta1.ServingRuntimeRef{Name: "generic-runtime"},
			},
		}

		warnings, err := validator.resolveModelAndRuntime(context.Background(), isvc, admission.Warnings{})

		assert.NoError(t, err, "explicit-runtime compat mismatch must be admitted, not rejected")
		assert.Len(t, warnings, 1)
		assert.Contains(t, warnings[0], "does not declare support for model")
		assert.Contains(t, warnings[0], "proceeding because the runtime was named explicitly")
		// The dropped success-warning phrasing must not reappear.
		assert.NotContains(t, warnings[0], "is valid for model")
	})

	t.Run("explicit runtime that matches is admitted with no warning", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(llamaModel.DeepCopy(), matchingRuntime.DeepCopy()).
			Build()
		validator := &InferenceServiceValidator{
			Client:          fakeClient,
			RuntimeSelector: runtimeselector.New(fakeClient),
		}
		isvc := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
			Spec: v1beta1.InferenceServiceSpec{
				Model:   &v1beta1.ModelRef{Name: "llama-model"},
				Runtime: &v1beta1.ServingRuntimeRef{Name: "matching-runtime"},
			},
		}

		warnings, err := validator.resolveModelAndRuntime(context.Background(), isvc, admission.Warnings{})

		assert.NoError(t, err)
		assert.Empty(t, warnings, "a matching explicit runtime emits no advisory warning")
	})

	t.Run("explicit runtime not found still hard-fails", func(t *testing.T) {
		// A non-existent runtime is not a declared-format mismatch; it must
		// stay a hard error even on the explicit path.
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(llamaModel.DeepCopy()).
			Build()
		validator := &InferenceServiceValidator{
			Client:          fakeClient,
			RuntimeSelector: runtimeselector.New(fakeClient),
		}
		isvc := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
			Spec: v1beta1.InferenceServiceSpec{
				Model:   &v1beta1.ModelRef{Name: "llama-model"},
				Runtime: &v1beta1.ServingRuntimeRef{Name: "does-not-exist"},
			},
		}

		_, err := validator.resolveModelAndRuntime(context.Background(), isvc, admission.Warnings{})

		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not found")
	})

	t.Run("auto-select with no matching runtime still hard-fails", func(t *testing.T) {
		// Same model, only the non-matching generic runtime present, and NO
		// explicit runtime named: OME is choosing, so compat MUST gate.
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(llamaModel.DeepCopy(), genericRuntime.DeepCopy()).
			Build()
		validator := &InferenceServiceValidator{
			Client:          fakeClient,
			RuntimeSelector: runtimeselector.New(fakeClient),
		}
		isvc := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
			Spec: v1beta1.InferenceServiceSpec{
				Model: &v1beta1.ModelRef{Name: "llama-model"},
			},
		}

		_, err := validator.resolveModelAndRuntime(context.Background(), isvc, admission.Warnings{})

		assert.Error(t, err, "auto-select must still reject when nothing supports the model")
		assert.Contains(t, err.Error(), "no supporting runtime found for model llama-model")
	})
}

func TestValidateCreate_ExplicitShardedRuntimeRequiresConfiguredCacheProvider(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	distribution := v1beta1.DistributionSharded
	model := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sharded-model",
			Namespace: "default",
		},
		Spec: v1beta1.BaseModelSpec{
			Distribution: &distribution,
			ModelFormat:  v1beta1.ModelFormat{Name: "safetensors"},
		},
	}
	cacheRuntime := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "cache-runtime",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat:         &v1beta1.ModelFormat{Name: "safetensors"},
					ModelCacheProviders: []v1beta1.ModelCacheProvider{v1beta1.DragonFly},
				},
			},
		},
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
		},
		Spec: v1beta1.InferenceServiceSpec{
			Model: &v1beta1.ModelRef{Name: "sharded-model"},
			Runtime: &v1beta1.ServingRuntimeRef{
				Name: "cache-runtime",
			},
			Engine: &v1beta1.EngineSpec{
				Runner: &v1beta1.RunnerSpec{
					Container: v1.Container{
						Image: "example.com/runtime:latest",
					},
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(model, cacheRuntime).
		Build()
	selectorConfig := runtimeselector.NewConfig(fakeClient)
	validator := &InferenceServiceValidator{
		Client:          fakeClient,
		RuntimeSelector: runtimeselector.NewWithConfig(selectorConfig),
	}

	_, err := validator.ValidateCreate(context.Background(), isvc)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no model cache provider is configured")
}

// Test edge cases and warning scenarios
func TestResolveModelAndRuntime_EdgeCases(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	// Model with no disabled field (should be treated as enabled)
	enabledModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name: "enabled-model",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1.0.0"),
			},
			// No Disabled field - should be treated as enabled
		},
	}

	// Model explicitly enabled
	explicitlyEnabledModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name: "explicitly-enabled-model",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1.0.0"),
			},
			ModelExtensionSpec: v1beta1.ModelExtensionSpec{
				Disabled: boolPtr(false), // Explicitly enabled
			},
		},
	}

	matchingRuntime := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "matching-runtime",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat: &v1beta1.ModelFormat{
						Name:    "llama",
						Version: stringPtr("1.0.0"),
						Weight:  int64(1), // default value is 1
					},
					ModelArchitecture: stringPtr("llama"),
					AutoSelect:        boolPtr(true),
				},
			},
		},
	}

	tests := []struct {
		name         string
		objects      []client.Object
		modelName    string
		wantErr      bool
		wantWarnings int
	}{
		{
			name:         "model with no disabled field",
			objects:      []client.Object{enabledModel, matchingRuntime},
			modelName:    "enabled-model",
			wantErr:      false,
			wantWarnings: 1,
		},
		{
			name:         "explicitly enabled model",
			objects:      []client.Object{explicitlyEnabledModel, matchingRuntime},
			modelName:    "explicitly-enabled-model",
			wantErr:      false,
			wantWarnings: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tt.objects...).
				Build()

			validator := &InferenceServiceValidator{
				Client:          fakeClient,
				RuntimeSelector: runtimeselector.New(fakeClient),
			}

			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: tt.modelName,
					},
				},
			}

			warnings, err := validator.resolveModelAndRuntime(context.Background(), isvc, admission.Warnings{})

			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				if tt.wantWarnings > 0 {
					assert.Len(t, warnings, tt.wantWarnings)
				}
			}
		})
	}
}

// Test warning preservation and multiple runtimes
func TestResolveModelAndRuntime_WarningHandling(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	model := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-model",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1.0.0"),
			},
		},
	}

	runtime1 := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "runtime-1",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat: &v1beta1.ModelFormat{
						Name:    "llama",
						Version: stringPtr("1.0.0"),
						Weight:  int64(1),
					},
					ModelArchitecture: stringPtr("llama"),
					AutoSelect:        boolPtr(true),
				},
			},
		},
	}

	runtime2 := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "runtime-2",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat: &v1beta1.ModelFormat{
						Name:    "llama",
						Version: stringPtr("1.0.0"),
						Weight:  int64(1),
					},
					ModelArchitecture: stringPtr("llama"),
					AutoSelect:        boolPtr(true),
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(model, runtime1, runtime2).
		Build()

	validator := &InferenceServiceValidator{
		Client:          fakeClient,
		RuntimeSelector: runtimeselector.New(fakeClient),
	}

	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
		},
		Spec: v1beta1.InferenceServiceSpec{
			Model: &v1beta1.ModelRef{
				Name: "test-model",
			},
		},
	}

	t.Run("multiple runtimes found", func(t *testing.T) {
		warnings, err := validator.resolveModelAndRuntime(context.Background(), isvc, admission.Warnings{})
		assert.NoError(t, err)
		assert.Len(t, warnings, 1)
		assert.Contains(t, warnings[0], "will be auto-selected for model test-model")
	})

	t.Run("existing warnings preserved", func(t *testing.T) {
		initialWarnings := admission.Warnings{"existing warning"}
		warnings, err := validator.resolveModelAndRuntime(context.Background(), isvc, initialWarnings)
		assert.NoError(t, err)
		assert.Len(t, warnings, 2)
		assert.Equal(t, "existing warning", warnings[0])
		assert.Contains(t, warnings[1], "will be auto-selected")
	})
}

// Test namespace vs cluster model precedence
func TestResolveModelAndRuntime_NamespacePrecedence(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	// Namespace-scoped model
	namespacedModel := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-model",
			Namespace: "test-namespace",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1.0.0"),
			},
		},
	}

	// Cluster-scoped model with same name
	clusterModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-model",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("different"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "different",
				Version: stringPtr("1.0.0"),
			},
		},
	}

	runtime := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-runtime",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat: &v1beta1.ModelFormat{
						Name:    "llama",
						Version: stringPtr("1.0.0"),
						Weight:  int64(1),
					},
					ModelArchitecture: stringPtr("llama"),
					AutoSelect:        boolPtr(true),
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(namespacedModel, clusterModel, runtime).
		Build()

	validator := &InferenceServiceValidator{
		Client:          fakeClient,
		RuntimeSelector: runtimeselector.New(fakeClient),
	}

	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "test-namespace",
		},
		Spec: v1beta1.InferenceServiceSpec{
			Model: &v1beta1.ModelRef{
				Name: "test-model",
			},
		},
	}

	warnings, err := validator.resolveModelAndRuntime(context.Background(), isvc, admission.Warnings{})
	assert.NoError(t, err)
	assert.Len(t, warnings, 1)
	assert.Contains(t, warnings[0], "will be auto-selected for model test-model")
}

// =============================================================================
// MODEL EXISTS VALIDATION TESTS
// =============================================================================

func TestValidateModelExists(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	// Create test models
	clusterModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name: "existing-cluster-model",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1.0.0"),
			},
		},
	}

	namespaceModel := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "existing-namespace-model",
			Namespace: "test-namespace",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture:  stringPtr("llama"),
			ModelParameterSize: stringPtr("7B"),
			ModelFormat: v1beta1.ModelFormat{
				Name:    "llama",
				Version: stringPtr("1.0.0"),
			},
		},
	}

	tests := []struct {
		name    string
		objects []client.Object
		isvc    *v1beta1.InferenceService
		wantErr bool
		errMsg  string
	}{
		{
			name:    "no model reference - should pass",
			objects: []client.Object{},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					// No Model reference
				},
			},
			wantErr: false,
		},
		{
			name:    "model reference with empty name - should pass",
			objects: []client.Object{},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "", // Empty name
					},
				},
			},
			wantErr: false,
		},
		{
			name:    "referenced ClusterBaseModel exists - should pass",
			objects: []client.Object{clusterModel},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "existing-cluster-model",
					},
				},
			},
			wantErr: false,
		},
		{
			name:    "referenced BaseModel exists in namespace - should pass",
			objects: []client.Object{namespaceModel},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "test-namespace",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "existing-namespace-model",
					},
				},
			},
			wantErr: false,
		},
		{
			name:    "referenced model does not exist - should fail",
			objects: []client.Object{}, // No models
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "nonexistent-model",
					},
				},
			},
			wantErr: true,
			errMsg:  "referenced model \"nonexistent-model\" not found in namespace \"default\"",
		},
		{
			name:    "referenced BaseModel exists but in different namespace - should fail",
			objects: []client.Object{namespaceModel}, // Model is in test-namespace
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "different-namespace", // Different namespace
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "existing-namespace-model",
					},
				},
			},
			wantErr: true,
			errMsg:  "referenced model \"existing-namespace-model\" not found in namespace \"different-namespace\"",
		},
		{
			name:    "ClusterBaseModel is accessible from any namespace - should pass",
			objects: []client.Object{clusterModel},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "any-namespace",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "existing-cluster-model",
					},
				},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tt.objects...).
				Build()

			validator := &InferenceServiceValidator{
				Client:          fakeClient,
				RuntimeSelector: runtimeselector.New(fakeClient),
			}

			err := validator.validateModelExists(tt.isvc)

			if tt.wantErr {
				assert.Error(t, err)
				if tt.errMsg != "" {
					assert.Contains(t, err.Error(), tt.errMsg)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// Test that validateModelExists is called during full validation
func TestValidateInferenceService_ModelExistsIntegration(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)

	tests := []struct {
		name    string
		objects []client.Object
		isvc    *v1beta1.InferenceService
		wantErr bool
		errMsg  string
	}{
		{
			name:    "full validation rejects missing model",
			objects: []client.Object{},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "nonexistent-model",
					},
				},
			},
			wantErr: true,
			errMsg:  "referenced model \"nonexistent-model\" not found in namespace \"default\"",
		},
		{
			name: "full validation passes with existing model",
			objects: []client.Object{
				&v1beta1.ClusterBaseModel{
					ObjectMeta: metav1.ObjectMeta{
						Name: "existing-model",
					},
					Spec: v1beta1.BaseModelSpec{
						ModelArchitecture:  stringPtr("llama"),
						ModelParameterSize: stringPtr("7B"),
						ModelFormat: v1beta1.ModelFormat{
							Name:    "llama",
							Version: stringPtr("1.0.0"),
						},
					},
				},
			},
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "existing-model",
					},
					// No Engine, so runtime resolution won't be triggered
				},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tt.objects...).
				Build()

			validator := &InferenceServiceValidator{
				Client:          fakeClient,
				RuntimeSelector: runtimeselector.New(fakeClient),
			}

			_, err := validator.validateInferenceService(context.Background(), tt.isvc)

			if tt.wantErr {
				assert.Error(t, err)
				if tt.errMsg != "" {
					assert.Contains(t, err.Error(), tt.errMsg)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// =============================================================================
// HELPER FUNCTIONS
// =============================================================================

func boolPtr(b bool) *bool {
	return &b
}

// TestValidateOverlays_StructuralChecks covers the schema-level overlay
// rejections (duplicates, self-reference, env-name collision) that fire
// before any apiserver lookups happen — no fake client needed.
func TestValidateOverlays_StructuralChecks(t *testing.T) {
	v := &InferenceServiceValidator{}
	clusterKind := "ClusterBaseModel"
	apiGroup := "ome.io"
	tests := []struct {
		name     string
		overlays []v1beta1.ModelOverlayRef
		wantErr  string // empty = expect success
	}{
		{
			name:     "empty overlays accepted",
			overlays: nil,
		},
		{
			name: "single overlay accepted",
			overlays: []v1beta1.ModelOverlayRef{
				{Name: "foo-pvc", Kind: &clusterKind, APIGroup: &apiGroup},
			},
		},
		{
			name: "empty overlay name rejected",
			overlays: []v1beta1.ModelOverlayRef{
				{Name: "", Kind: &clusterKind, APIGroup: &apiGroup},
			},
			wantErr: "overlay name cannot be empty",
		},
		{
			name: "overlay matching primary rejected",
			overlays: []v1beta1.ModelOverlayRef{
				{Name: "primary", Kind: &clusterKind, APIGroup: &apiGroup},
			},
			wantErr: "must not reference the primary model",
		},
		{
			name: "duplicate overlay name rejected",
			overlays: []v1beta1.ModelOverlayRef{
				{Name: "foo-pvc"}, {Name: "foo-pvc"},
			},
			wantErr: "declared more than once",
		},
		{
			name: "sanitized env-var collision rejected",
			overlays: []v1beta1.ModelOverlayRef{
				{Name: "foo-bar"}, {Name: "foo_bar"},
			},
			wantErr: "both sanitize to env var OVERLAY_FOO_BAR_MODEL_PATH",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: "default"},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{Name: "primary", Overlays: tc.overlays},
				},
			}
			err := v.validateOverlays(isvc)
			if tc.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
			}
		})
	}
}

// TestDeploymentStrategyWarnings pins the footgun warning: deploymentStrategy is
// raw-only, so setting it on an OMENative/PD component is a silent no-op and must
// warn (pointing at lifecycle.updateStrategy); raw and no-strategy must not warn.
func TestDeploymentStrategyWarnings(t *testing.T) {
	strategy := func() *appsv1.DeploymentStrategy {
		return &appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType}
	}
	engineWith := &v1beta1.EngineSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{DeploymentStrategy: strategy()},
	}
	modeAnn := func(m constants.DeploymentModeType) map[string]string {
		return map[string]string{constants.DeploymentMode: string(m)}
	}

	tests := []struct {
		name    string
		isvc    *v1beta1.InferenceService
		wantLen int
	}{
		{
			name: "OMENative engine with deploymentStrategy warns",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Annotations: modeAnn(constants.OMENative)},
				Spec:       v1beta1.InferenceServiceSpec{Engine: engineWith},
			},
			wantLen: 1,
		},
		{
			name: "RawDeployment engine with deploymentStrategy does not warn (honored)",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Annotations: modeAnn(constants.RawDeployment)},
				Spec:       v1beta1.InferenceServiceSpec{Engine: engineWith},
			},
			wantLen: 0,
		},
		{
			name: "OMENative without deploymentStrategy does not warn",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Annotations: modeAnn(constants.OMENative)},
				Spec:       v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}},
			},
			wantLen: 0,
		},
		{
			name: "no resolved mode does not warn",
			isvc: &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{Engine: engineWith},
			},
			wantLen: 0,
		},
		{
			name: "PD decoder with deploymentStrategy warns",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Annotations: modeAnn(constants.PDDisaggregated)},
				Spec: v1beta1.InferenceServiceSpec{
					Decoder: &v1beta1.DecoderSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{DeploymentStrategy: strategy()},
					},
				},
			},
			wantLen: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Len(t, deploymentStrategyWarnings(tt.isvc), tt.wantLen)
		})
	}
}

func TestPlacementMaxSurgeWarnings(t *testing.T) {
	tests := []struct {
		name      string
		placement *v1beta1.PlacementSpec
		wantLen   int
	}{
		{name: "no placement does not warn"},
		{name: "placement without maxSurge does not warn", placement: &v1beta1.PlacementSpec{}},
		{name: "maxSurge warns", placement: &v1beta1.PlacementSpec{MaxSurge: ptr.To[int32](20)}, wantLen: 1},
		{name: "zero maxSurge warns", placement: &v1beta1.PlacementSpec{MaxSurge: ptr.To[int32](0)}, wantLen: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isvc := &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{Placement: tt.placement}}
			assert.Len(t, placementMaxSurgeWarnings(isvc), tt.wantLen)
		})
	}
}

// =============================================================================
// MIGRATION-REQUEST ANNOTATION VALIDATION (mailbox admission)
// =============================================================================

// migrationAnnISVC builds a minimal ISVC that passes every other
// validation rule (runtime-only, no model, no client lookups) so each
// case exercises only the migration-request annotation checks.
// withDecoder adds Engine+Decoder so the decoder component exists.
func migrationAnnISVC(annotations map[string]string, withDecoder bool) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "mig-isvc",
			Namespace:   "default",
			Annotations: annotations,
		},
		Spec: v1beta1.InferenceServiceSpec{
			Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime", AutoSync: boolPtr(false)},
		},
	}
	if withDecoder {
		isvc.Spec.Engine = &v1beta1.EngineSpec{
			PodSpec: v1beta1.PodSpec{
				Containers: []v1.Container{{Name: "ome-container", Image: "x"}},
			},
		}
		isvc.Spec.Decoder = &v1beta1.DecoderSpec{
			PodSpec: v1beta1.PodSpec{
				Containers: []v1.Container{{Name: "ome-container", Image: "x"}},
			},
		}
	}
	return isvc
}

func TestValidateUpdate_MigrationRequestAnnotations(t *testing.T) {
	const prefix = "ome.io/migration-request-v1-"
	validEngineReq := `{"schemaVersion":"v1","component":"engine","instance":0,"from_node":"node-a"}`

	tests := []struct {
		name        string
		oldAnn      map[string]string
		newAnn      map[string]string
		withDecoder bool
		wantErr     string // empty = admitted
	}{
		{
			name:    "valid engine request added is accepted",
			newAnn:  map[string]string{prefix + "u1": validEngineReq},
			wantErr: "",
		},
		{
			name:    "garbage JSON denied with the request UUID named",
			newAnn:  map[string]string{prefix + "u2": `{not-json`},
			wantErr: "migration request u2",
		},
		{
			name:    "unknown schemaVersion denied",
			newAnn:  map[string]string{prefix + "u3": `{"schemaVersion":"v9","component":"engine","instance":0,"from_node":"n"}`},
			wantErr: "UnsupportedSchemaVersion",
		},
		{
			name:    "component the ISVC lacks is denied",
			newAnn:  map[string]string{prefix + "u4": `{"schemaVersion":"v1","component":"decoder","instance":0,"from_node":"n"}`},
			wantErr: `component "decoder" does not exist`,
		},
		{
			name:        "decoder request accepted when the spec declares a decoder",
			newAnn:      map[string]string{prefix + "u5": `{"schemaVersion":"v1","component":"decoder","instance":0,"from_node":"n"}`},
			withDecoder: true,
			wantErr:     "",
		},
		{
			name:    "unknown component name denied",
			newAnn:  map[string]string{prefix + "u6": `{"schemaVersion":"v1","component":"sidecar","instance":0,"from_node":"n"}`},
			wantErr: `component "sidecar" does not exist`,
		},
		{
			name:    "negative instance denied",
			newAnn:  map[string]string{prefix + "u7": `{"schemaVersion":"v1","component":"engine","instance":-1,"from_node":"n"}`},
			wantErr: "instance must be >= 0",
		},
		{
			name:    "bare prefix key (no UUID) denied",
			newAnn:  map[string]string{prefix: validEngineReq},
			wantErr: "carries no request UUID",
		},
		{
			name:    "pre-existing unchanged annotation is NOT re-validated",
			oldAnn:  map[string]string{prefix + "u8": `{not-json`},
			newAnn:  map[string]string{prefix + "u8": `{not-json`},
			wantErr: "",
		},
		{
			name:    "changed value of an existing key IS re-validated",
			oldAnn:  map[string]string{prefix + "u9": validEngineReq},
			newAnn:  map[string]string{prefix + "u9": `{not-json`},
			wantErr: "migration request u9",
		},
		{
			name:    "deletion of an annotation is always allowed",
			oldAnn:  map[string]string{prefix + "u10": `{not-json`},
			newAnn:  nil,
			wantErr: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := &InferenceServiceValidator{}
			oldIsvc := migrationAnnISVC(tt.oldAnn, tt.withDecoder)
			newIsvc := migrationAnnISVC(tt.newAnn, tt.withDecoder)
			_, err := v.ValidateUpdate(context.Background(), oldIsvc, newIsvc)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

// TestValidateCreate_MigrationRequestAnnotations pins CREATE parity:
// migration-request annotations present at object creation get the
// same validation as ones added by an update (old=nil semantics —
// every present annotation is an add).
func TestValidateCreate_MigrationRequestAnnotations(t *testing.T) {
	const prefix = "ome.io/migration-request-v1-"
	tests := []struct {
		name    string
		ann     map[string]string
		wantErr string
	}{
		{
			name:    "valid engine request on create is accepted",
			ann:     map[string]string{prefix + "c1": `{"schemaVersion":"v1","component":"engine","instance":0,"from_node":"node-a"}`},
			wantErr: "",
		},
		{
			name:    "garbage JSON on create is denied",
			ann:     map[string]string{prefix + "c2": `{not-json`},
			wantErr: "migration request c2",
		},
		{
			name:    "unknown schemaVersion on create is denied",
			ann:     map[string]string{prefix + "c3": `{"schemaVersion":"v9","component":"engine","instance":0,"from_node":"n"}`},
			wantErr: "UnsupportedSchemaVersion",
		},
		{
			name:    "component the ISVC lacks on create is denied",
			ann:     map[string]string{prefix + "c4": `{"schemaVersion":"v1","component":"decoder","instance":0,"from_node":"n"}`},
			wantErr: `component "decoder" does not exist`,
		},
		{
			name:    "negative instance on create is denied",
			ann:     map[string]string{prefix + "c5": `{"schemaVersion":"v1","component":"engine","instance":-1,"from_node":"n"}`},
			wantErr: "instance must be >= 0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := &InferenceServiceValidator{}
			_, err := v.ValidateCreate(context.Background(), migrationAnnISVC(tt.ann, false))
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

// =============================================================================
// REPLICA BOUNDS + POD DISRUPTION BUDGET VALIDATION TESTS
// =============================================================================

// componentExtISVC builds a minimal valid ISVC whose engine skips
// runtime/model resolution (explicit runtime ref with autoSync=false plus a
// full runner config), so per-Component extension checks are exercised in
// isolation. mutate applies the per-case component fields.
func componentExtISVC(mutate func(isvc *v1beta1.InferenceService)) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime", AutoSync: boolPtr(false)},
			Engine: &v1beta1.EngineSpec{
				Runner: &v1beta1.RunnerSpec{Container: v1.Container{Image: "test-image:latest"}},
			},
		},
	}
	if mutate != nil {
		mutate(isvc)
	}
	return isvc
}

// runCreateAndUpdate asserts the same admission outcome for both the
// create and the update webhook paths (old object is a valid baseline).
func runCreateAndUpdate(t *testing.T, newIsvc *v1beta1.InferenceService, errMsg string) {
	t.Helper()
	v := &InferenceServiceValidator{}
	oldIsvc := componentExtISVC(nil)
	ops := []struct {
		name string
		run  func() error
	}{
		{"create", func() error {
			_, err := v.ValidateCreate(context.Background(), newIsvc)
			return err
		}},
		{"update", func() error {
			_, err := v.ValidateUpdate(context.Background(), oldIsvc, newIsvc)
			return err
		}},
	}
	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) {
			err := op.run()
			if errMsg == "" {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), errMsg)
			}
		})
	}
}

func TestInferenceService_ComponentReplicaBoundsValidation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(isvc *v1beta1.InferenceService)
		errMsg string // empty = expect admission
	}{
		{
			name: "engine negative minReplicas rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.MinReplicas = intPtr(-1)
			},
			errMsg: "spec.engine.minReplicas must be >= 0",
		},
		{
			name: "engine explicit maxReplicas below 1 rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.MaxReplicas = -1
			},
			errMsg: "spec.engine.maxReplicas must be >= 1",
		},
		{
			name: "engine minReplicas greater than maxReplicas rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.MinReplicas = intPtr(5)
				isvc.Spec.Engine.MaxReplicas = 2
			},
			errMsg: "spec.engine.minReplicas (5) must be <= maxReplicas (2)",
		},
		{
			name: "decoder negative minReplicas rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Decoder = &v1beta1.DecoderSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(-2)},
				}
			},
			errMsg: "spec.decoder.minReplicas must be >= 0",
		},
		{
			name: "decoder minReplicas greater than maxReplicas rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Decoder = &v1beta1.DecoderSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(4), MaxReplicas: 3},
				}
			},
			errMsg: "spec.decoder.minReplicas (4) must be <= maxReplicas (3)",
		},
		{
			name: "router negative minReplicas rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Router = &v1beta1.RouterSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(-1)},
				}
			},
			errMsg: "spec.router.minReplicas must be >= 0",
		},
		{
			name: "router explicit maxReplicas below 1 rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Router = &v1beta1.RouterSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MaxReplicas: -3},
				}
			},
			errMsg: "spec.router.maxReplicas must be >= 1",
		},
		{
			name: "router minReplicas greater than maxReplicas rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Router = &v1beta1.RouterSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(2), MaxReplicas: 1},
				}
			},
			errMsg: "spec.router.minReplicas (2) must be <= maxReplicas (1)",
		},
		{
			name: "valid engine bounds accepted",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.MinReplicas = intPtr(1)
				isvc.Spec.Engine.MaxReplicas = 3
			},
		},
		{
			name: "valid decoder bounds accepted",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Decoder = &v1beta1.DecoderSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(2), MaxReplicas: 4},
				}
			},
		},
		{
			name: "valid router bounds accepted",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Router = &v1beta1.RouterSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(1), MaxReplicas: 2},
				}
			},
		},
		{
			name: "engine minReplicas above unset maxReplicas accepted",
			mutate: func(isvc *v1beta1.InferenceService) {
				// MaxReplicas zero value means "not set"; the min<=max
				// check must not treat it as an explicit bound of 0.
				isvc.Spec.Engine.MinReplicas = intPtr(5)
			},
		},
		{
			name: "engine minReplicas zero stays legal for scale-to-zero",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.MinReplicas = intPtr(0)
				// KEDA opt-in satisfies the separate scale-to-zero gate;
				// the bounds check itself must admit minReplicas=0.
				isvc.Annotations = map[string]string{
					constants.AutoscalerClass: string(constants.AutoscalerClassKEDA),
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runCreateAndUpdate(t, componentExtISVC(tt.mutate), tt.errMsg)
		})
	}
}

func TestInferenceService_ComponentPodDisruptionBudgetValidation(t *testing.T) {
	budget := func(v intstr.IntOrString) *intstr.IntOrString { return &v }

	tests := []struct {
		name   string
		mutate func(isvc *v1beta1.InferenceService)
		errMsg string // empty = expect admission
	}{
		{
			name: "engine with both budgets rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.MinAvailable = budget(intstr.FromInt(1))
				isvc.Spec.Engine.MaxUnavailable = budget(intstr.FromInt(1))
			},
			errMsg: "spec.engine.minAvailable and spec.engine.maxUnavailable cannot both be set",
		},
		{
			name: "decoder with both budgets rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Decoder = &v1beta1.DecoderSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
						MinAvailable:   budget(intstr.FromString("50%")),
						MaxUnavailable: budget(intstr.FromInt(1)),
					},
				}
			},
			errMsg: "spec.decoder.minAvailable and spec.decoder.maxUnavailable cannot both be set",
		},
		{
			name: "router with both budgets rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Router = &v1beta1.RouterSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
						MinAvailable:   budget(intstr.FromInt(2)),
						MaxUnavailable: budget(intstr.FromString("25%")),
					},
				}
			},
			errMsg: "spec.router.minAvailable and spec.router.maxUnavailable cannot both be set",
		},
		{
			name: "engine minAvailable percentage above 100 rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.MinAvailable = budget(intstr.FromString("150%"))
			},
			errMsg: "spec.engine.minAvailable must be a non-negative integer or a percentage",
		},
		{
			name: "engine negative maxUnavailable rejected",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.MaxUnavailable = budget(intstr.FromInt(-1))
			},
			errMsg: "spec.engine.maxUnavailable must be a non-negative integer or a percentage",
		},
		{
			name: "engine minAvailable alone accepted",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.MinAvailable = budget(intstr.FromInt(1))
			},
		},
		{
			name: "engine maxUnavailable alone accepted",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.MaxUnavailable = budget(intstr.FromString("25%"))
			},
		},
		{
			name: "decoder and router with one budget each accepted",
			mutate: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Decoder = &v1beta1.DecoderSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
						MinAvailable: budget(intstr.FromInt(1)),
					},
				}
				isvc.Spec.Router = &v1beta1.RouterSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
						MaxUnavailable: budget(intstr.FromInt(1)),
					},
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runCreateAndUpdate(t, componentExtISVC(tt.mutate), tt.errMsg)
		})
	}
}

func TestValidateNoStandaloneReplicaCollision(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	standalone := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "team-a"},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}
	standaloneEngine := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "svc2-engine", Namespace: "team-a"},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}
	projected := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "svc-engine", Namespace: "team-a"},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: "svc"},
			Component: v1beta1.EngineComponent,
		},
	}
	v := &InferenceServiceValidator{Reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(standalone, standaloneEngine, projected).Build()}

	collides := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "team-a"}}
	if err := v.validateNoStandaloneReplicaCollision(context.Background(), collides); err == nil {
		t.Fatal("an InferenceService named like a standalone replica must be rejected")
	}
	collidesViaComponent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc2", Namespace: "team-a"}}
	if err := v.validateNoStandaloneReplicaCollision(context.Background(), collidesViaComponent); err == nil {
		t.Fatal("an InferenceService whose engine replica name is taken by a standalone replica must be rejected")
	}
	free := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "pool-b", Namespace: "team-a"}}
	if err := v.validateNoStandaloneReplicaCollision(context.Background(), free); err != nil {
		t.Fatalf("unrelated name rejected: %v", err)
	}
	sameAsProjected := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "team-a"}}
	if err := v.validateNoStandaloneReplicaCollision(context.Background(), sameAsProjected); err != nil {
		t.Fatalf("a projected replica's name is not a collision: %v", err)
	}

	// A lookup that fails for any reason but NotFound is the webhook's
	// failure, not the request's: an internal error naming the replica.
	failing := &InferenceServiceValidator{Reader: fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("connection refused")
		},
	}).Build()}
	err := failing.validateNoStandaloneReplicaCollision(context.Background(), free)
	if !apierrors.IsInternalError(err) {
		t.Fatalf("a failed lookup must be an internal error, got %v", err)
	}
	assert.ErrorContains(t, err, "check for a standalone InferenceReplica named team-a/pool-b")
}

// ValidateCreate runs the standalone-replica collision check through the
// validator's Reader.
func TestValidateCreateRejectsAStandaloneReplicaName(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)
	standalone := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "team-a"},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(standalone).Build()
	validator := &InferenceServiceValidator{
		Client:          fakeClient,
		Reader:          fakeClient,
		RuntimeSelector: runtimeselector.New(fakeClient),
	}

	_, err := validator.ValidateCreate(context.Background(), &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "team-a"},
	})
	assert.ErrorContains(t, err, "a standalone InferenceReplica named pool-a exists in namespace team-a")
	assert.ErrorContains(t, err, "would share names")
	assert.False(t, apierrors.IsInternalError(err))
}

// ValidateCreate rejects an InferenceService whose projected engine replica
// name is already held by a standalone InferenceReplica: a different
// collision reason than the bare-name case above.
func TestValidateCreateRejectsAProjectedReplicaNameHeldByAStandaloneReplica(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)
	standalone := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a-engine", Namespace: "team-a"},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(standalone).Build()
	validator := &InferenceServiceValidator{
		Client:          fakeClient,
		Reader:          fakeClient,
		RuntimeSelector: runtimeselector.New(fakeClient),
	}

	_, err := validator.ValidateCreate(context.Background(), &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "team-a"},
	})
	assert.ErrorContains(t, err, "would project a replica of that name")
	assert.False(t, apierrors.IsInternalError(err))
}

// Service admission checks operator writes across rollout configurations.

// This file drives the production InferenceService webhook (ValidateCreate
// and ValidateUpdate, the rule list over pkg/validation) over the writes
// an operator makes to a prefill/decode service. The validator is built the
// way cmd/manager builds it, with the chart's operator configuration (a
// ratio tolerance of 5, one replica, SurgeThenDrain fills), and twice more
// with a changed configuration, the state a restarted manager is in after
// the ConfigMap moved under a stored object.
//
// Every configuration (a reference shape, pods per Instance, routers
// beside the pair, a strategy per side at ten percent, a rollout group of
// each kind with or without a ratio rule, a pairing protocol, a partition,
// a scaling policy, and the moment admission can see: idle, a run open in
// status, or paused) is written once as a create. On the stored object
// every operator write is then tried one at a time: the object written back
// unchanged, the verbs (pause, resume, roll back, promote), a push, a scale
// of one side, both or the ratio, a partition set, raised, lowered or
// cleared, a protocol change, a scaling policy added, edited or removed, a
// group or a ratio rule added or removed, a strategy change, an autoscaler,
// a backend change. Seeded random runs chain admitted writes.
//
// At every state the model checks that the unchanged object is admitted,
// that every verb is admitted, that a refusal names a reason the write's
// own fields are read by and carries a reason token, that an admitted write
// can be undone by writing the stored object back, that the ways out a
// ratio refusal names are themselves admitted, and that a first drain the
// drain feasibility rule refuses is one the engine's own ratio band
// (coordination.EvaluateSurge) refuses too. OME_ADMISSION_HUNT=full widens
// the configurations and the random runs; OME_ADMISSION_HUNT_ONLY=<text>
// keeps the configurations whose name carries the text.

const (
	admissionModelFullEnv = "OME_ADMISSION_HUNT"
	admissionModelOnlyEnv = "OME_ADMISSION_HUNT_ONLY"

	admissionModelImageV1 = "runtime-image:v1"
	admissionModelImageV2 = "runtime-image:v2"
	// admissionModelHash is a well-formed canary revision hash for the
	// promote and resume verbs.
	admissionModelHash = "abcdef0123"
)

// admissionModelOperatorConfig is what the manager loads once at start and
// hands the validator: the tolerance a ratio group runs under when it names
// none, the replica count a Component without replica fields is sized at,
// and the update strategy a Component without one rolls by.
type admissionModelOperatorConfig struct {
	name        string
	tolerance   *int32
	minReplicas *int
	fills       *controllerconfig.UpdateStrategyDefaultsConfig
}

func (c admissionModelOperatorConfig) validator() *InferenceServiceValidator {
	return &InferenceServiceValidator{
		DefaultRatioTolerancePercent: c.tolerance,
		DefaultMinReplicas:           c.minReplicas,
		DefaultUpdateStrategy:        c.fills,
	}
}

// admissionModelSurgeFills is the chart's deploy.updateStrategy block: every
// Component rolls SurgeThenDrain when it declares no strategy.
func admissionModelSurgeFills() *controllerconfig.UpdateStrategyDefaultsConfig {
	surge := &controllerconfig.ComponentUpdateStrategyDefaults{Type: string(v1beta1.UpdateStrategySurgeThenDrain)}
	return &controllerconfig.UpdateStrategyDefaultsConfig{Router: surge, Engine: surge, Decoder: surge, Encoder: surge}
}

var (
	// admissionModelChartConfig is the chart's values as the manager loads
	// them: coordination.defaultRatioTolerancePercent 5,
	// deploy.replicas.defaultMinReplicas 1, SurgeThenDrain fills.
	admissionModelChartConfig = admissionModelOperatorConfig{name: "chart", tolerance: ptr.To[int32](5), minReplicas: ptr.To(1), fills: admissionModelSurgeFills()}
	// admissionModelWideConfig is the chart with a tolerance of 20: the
	// operator configuration a stored object may have been written under
	// before the tolerance was narrowed.
	admissionModelWideConfig = admissionModelOperatorConfig{name: "tolerance-20", tolerance: ptr.To[int32](20), minReplicas: ptr.To(1), fills: admissionModelSurgeFills()}
	// admissionModelUnfilledConfig is the chart with no strategy fill: a
	// Component without a strategy then rolls as the engine reads an unset
	// one, SurgeThenDrain.
	admissionModelUnfilledConfig = admissionModelOperatorConfig{name: "no-fill", tolerance: ptr.To[int32](5), minReplicas: ptr.To(1)}
)

// admissionModelGroupKind is the rollout group a configuration declares
// over the engine and the decoder.
type admissionModelGroupKind int

const (
	admissionModelNoGroup admissionModelGroupKind = iota
	admissionModelRollingGroup
	admissionModelRatioGroup
	admissionModelBlueGreenGroup
	admissionModelCanaryGroup
)

func (k admissionModelGroupKind) String() string {
	return [...]string{"ungrouped", "rolling", "ratio", "bluegreen", "canary"}[k]
}

// admissionModelMoment is what admission can see of a roll: nothing (idle),
// a run open in status, or the pause annotation on the object.
type admissionModelMoment int

const (
	admissionModelIdle admissionModelMoment = iota
	admissionModelRunOpen
	admissionModelPaused
)

func (m admissionModelMoment) String() string {
	return [...]string{"idle", "run-open", "paused"}[m]
}

// admissionModelConfiguration is one stored object: the service as the
// operator wrote it, before any later write.
type admissionModelConfiguration struct {
	prefill, decode int
	// pods is the pods per Instance on both sides: one is a single pod, more
	// is a leader with pods-1 workers.
	pods    int
	routers int
	// engineStrategy and decoderStrategy are the declared update strategy
	// types; empty leaves the field unset for the operator fill.
	engineStrategy, decoderStrategy v1beta1.UpdateStrategyType
	group                           admissionModelGroupKind
	// tolerance is the ratio group's own tolerance; nil leaves it to the
	// operator configuration.
	tolerance *int32
	protocol  string
	// partitionOn names the side that holds its first two Instances back,
	// empty for none.
	partitionOn v1beta1.ComponentType
	policy      bool
	moment      admissionModelMoment
	// under names the operator configuration the object was written under;
	// empty is the chart's. The other configurations are what a restarted
	// manager may load instead.
	under string
}

// admissionModelOperatorConfigs lists the operator configurations by name.
var admissionModelOperatorConfigs = []admissionModelOperatorConfig{admissionModelChartConfig, admissionModelWideConfig, admissionModelUnfilledConfig}

// writtenUnder is the operator configuration the object was written under,
// and the others a restarted manager may load.
func (c admissionModelConfiguration) writtenUnder() (admissionModelOperatorConfig, []admissionModelOperatorConfig) {
	under := admissionModelChartConfig
	var others []admissionModelOperatorConfig
	for _, config := range admissionModelOperatorConfigs {
		if config.name == c.under {
			under = config
		}
	}
	for _, config := range admissionModelOperatorConfigs {
		if config.name != under.name {
			others = append(others, config)
		}
	}
	return under, others
}

func (c admissionModelConfiguration) String() string {
	strategy := func(s v1beta1.UpdateStrategyType) string {
		if s == "" {
			return "unset"
		}
		return string(s)
	}
	parts := []string{
		fmt.Sprintf("%d:%d", c.prefill, c.decode), fmt.Sprintf("pods%d", c.pods), fmt.Sprintf("routers%d", c.routers),
		strategy(c.engineStrategy) + "+" + strategy(c.decoderStrategy), c.group.String(),
	}
	if c.tolerance != nil {
		parts = append(parts, fmt.Sprintf("tol%d", *c.tolerance))
	}
	if c.protocol != "" {
		parts = append(parts, "protocol")
	}
	if c.partitionOn != "" {
		parts = append(parts, "partition-"+string(c.partitionOn))
	}
	if c.policy {
		parts = append(parts, "policy")
	}
	parts = append(parts, c.moment.String())
	if c.under != "" {
		parts = append(parts, "under-"+c.under)
	}
	return strings.Join(parts, " ")
}

// admissionModelRunner is a runner block carrying image.
func admissionModelRunner(image string) *v1beta1.RunnerSpec {
	return &v1beta1.RunnerSpec{Container: v1.Container{Image: image}}
}

// admissionModelLifecycle is a Component's lifecycle at a ten percent budget
// under the strategy: maxSurge for a surge, maxUnavailable for the rest. An
// empty strategy leaves the lifecycle unset.
func admissionModelLifecycle(strategy v1beta1.UpdateStrategyType) *v1beta1.LifecycleSpec {
	if strategy == "" {
		return nil
	}
	budget := &v1beta1.RollingUpdate{}
	if strategy == v1beta1.UpdateStrategySurgeThenDrain {
		budget.MaxSurge = ptr.To(intstr.FromString("10%"))
	} else {
		budget.MaxUnavailable = ptr.To(intstr.FromString("10%"))
	}
	return &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: strategy, RollingUpdate: budget}}
}

// admissionModelExtension is the common block of a Component: OMENative,
// sized at replicas, under the strategy.
func admissionModelExtension(replicas int, strategy v1beta1.UpdateStrategyType) v1beta1.ComponentExtensionSpec {
	return v1beta1.ComponentExtensionSpec{
		Annotations: map[string]string{constants.DeploymentMode: string(constants.OMENative)},
		MinReplicas: ptr.To(replicas), MaxReplicas: replicas,
		Lifecycle: admissionModelLifecycle(strategy),
	}
}

// admissionModelGang fills a Component's pod shape: a single runner, or a
// leader with pods-1 workers, every pod carrying the image.
func admissionModelGang(pods int, image string) (runner *v1beta1.RunnerSpec, leader *v1beta1.LeaderSpec, worker *v1beta1.WorkerSpec) {
	if pods <= 1 {
		return admissionModelRunner(image), nil, nil
	}
	return nil, &v1beta1.LeaderSpec{Runner: admissionModelRunner(image)}, &v1beta1.WorkerSpec{Size: ptr.To(pods - 1), Runner: admissionModelRunner(image)}
}

// admissionModelGroup is the configuration's rollout group over the engine
// and the decoder, nil for none.
func (c admissionModelConfiguration) rolloutGroup() *v1beta1.RolloutGroup {
	g := &v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}}
	switch c.group {
	case admissionModelNoGroup:
		return nil
	case admissionModelRollingGroup:
		g.RollingUpdate = &v1beta1.GroupRollingUpdate{}
	case admissionModelRatioGroup:
		g.RollingUpdate = &v1beta1.GroupRollingUpdate{}
		g.MaintainRatio = &v1beta1.MaintainRatio{Tolerance: c.tolerance}
	case admissionModelBlueGreenGroup:
		g.BlueGreen = &v1beta1.GroupBlueGreen{}
	case admissionModelCanaryGroup:
		g.Canary = admissionModelCanaryPlan()
	}
	return g
}

// admissionModelCanaryPlan is a three-step canary: a tenth, a half, all.
func admissionModelCanaryPlan() *v1beta1.GroupCanary {
	return &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("10%"), Traffic: 10},
		{Capacity: intstr.FromString("50%"), Traffic: 50},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}}
}

// admissionModelPolicy is a proportional scaling policy anchored on the
// engine with the decoder following at the configuration's ratio.
func (c admissionModelConfiguration) scalingPolicy() *v1beta1.ScalingPolicy {
	ratio := resource.MustParse(strconv.FormatFloat(float64(c.decode)/float64(c.prefill), 'f', 3, 64))
	return &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingProportional, Proportional: &v1beta1.ProportionalPolicy{
		Anchor: v1beta1.EngineComponent, Ratios: map[v1beta1.ComponentType]resource.Quantity{v1beta1.DecoderComponent: ratio},
	}}
}

// build is the service as the operator writes it: a named runtime that is
// not kept in sync (so admission resolves no runtime), an OMENative engine
// and decoder at the shape, routers beside them under SurgeThenDrain, and
// the configuration's group, protocol, partition, policy and moment.
func (c admissionModelConfiguration) build() *v1beta1.InferenceService {
	isvc := readyPolicyISVC(nil)
	isvc.Name = "model-service"
	engine := &v1beta1.EngineSpec{ComponentExtensionSpec: admissionModelExtension(c.prefill, c.engineStrategy)}
	engine.Runner, engine.Leader, engine.Worker = admissionModelGang(c.pods, admissionModelImageV1)
	decoder := &v1beta1.DecoderSpec{ComponentExtensionSpec: admissionModelExtension(c.decode, c.decoderStrategy)}
	decoder.Runner, decoder.Leader, decoder.Worker = admissionModelGang(c.pods, admissionModelImageV1)
	isvc.Spec.Engine, isvc.Spec.Decoder = engine, decoder
	if c.routers > 0 {
		isvc.Spec.Router = &v1beta1.RouterSpec{
			ComponentExtensionSpec: admissionModelExtension(c.routers, v1beta1.UpdateStrategySurgeThenDrain),
			Runner:                 admissionModelRunner(admissionModelImageV1),
		}
	}
	if g := c.rolloutGroup(); g != nil || c.protocol != "" {
		isvc.Spec.Rollout = &v1beta1.RolloutSpec{}
		if g != nil {
			isvc.Spec.Rollout.Groups = []v1beta1.RolloutGroup{*g}
		}
		if c.protocol != "" {
			isvc.Spec.Rollout.PairingProtocol = ptr.To(c.protocol)
		}
	}
	if c.partitionOn != "" {
		admissionModelSetPartition(isvc, c.partitionOn, ptr.To[int32](2))
	}
	if c.policy {
		isvc.Spec.ScalingPolicy = c.scalingPolicy()
	}
	switch c.moment {
	case admissionModelRunOpen:
		g := c.rolloutGroup()
		if g == nil {
			g = &v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}}
		}
		isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
			RunID: "run-1", OpenedAt: metav1.Now(),
			Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Source: v1beta1.RolloutPlanSourceInline, Group: *g}}},
		}}
	case admissionModelPaused:
		admissionModelAnnotate(isvc, constants.PausedRolloutAnnotation, "true")
	}
	return isvc
}

// admissionModelAnnotate sets one annotation on the object.
func admissionModelAnnotate(isvc *v1beta1.InferenceService, key, value string) {
	if isvc.Annotations == nil {
		isvc.Annotations = map[string]string{}
	}
	isvc.Annotations[key] = value
}

// admissionModelUnannotate removes the annotations and reports whether any
// was present.
func admissionModelUnannotate(isvc *v1beta1.InferenceService, keys ...string) bool {
	present := false
	for _, key := range keys {
		if _, ok := isvc.Annotations[key]; ok {
			present = true
			delete(isvc.Annotations, key)
		}
	}
	return present
}

// admissionModelExtensionOf is the common block of a declared Component,
// nil for one the spec does not declare.
func admissionModelExtensionOf(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) *v1beta1.ComponentExtensionSpec {
	switch c {
	case v1beta1.EngineComponent:
		if isvc.Spec.Engine != nil {
			return &isvc.Spec.Engine.ComponentExtensionSpec
		}
	case v1beta1.DecoderComponent:
		if isvc.Spec.Decoder != nil {
			return &isvc.Spec.Decoder.ComponentExtensionSpec
		}
	case v1beta1.RouterComponent:
		if isvc.Spec.Router != nil {
			return &isvc.Spec.Router.ComponentExtensionSpec
		}
	}
	return nil
}

// admissionModelReplicas is the count a side is written at.
func admissionModelReplicas(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) int {
	ext := admissionModelExtensionOf(isvc, c)
	if ext == nil || ext.MinReplicas == nil {
		return 0
	}
	return *ext.MinReplicas
}

// admissionModelSetReplicas writes a side's count on both replica fields,
// the way the configurations are written.
func admissionModelSetReplicas(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, n int) bool {
	ext := admissionModelExtensionOf(isvc, c)
	if ext == nil {
		return false
	}
	ext.MinReplicas, ext.MaxReplicas = ptr.To(n), n
	return true
}

// admissionModelRollingUpdate is a side's rollingUpdate block, created when
// create is set.
func admissionModelRollingUpdate(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, create bool) *v1beta1.RollingUpdate {
	ext := admissionModelExtensionOf(isvc, c)
	if ext == nil {
		return nil
	}
	if ext.Lifecycle == nil || ext.Lifecycle.UpdateStrategy == nil || ext.Lifecycle.UpdateStrategy.RollingUpdate == nil {
		if !create {
			return nil
		}
		if ext.Lifecycle == nil {
			ext.Lifecycle = &v1beta1.LifecycleSpec{}
		}
		if ext.Lifecycle.UpdateStrategy == nil {
			ext.Lifecycle.UpdateStrategy = &v1beta1.UpdateStrategy{}
		}
		ext.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{}
	}
	return ext.Lifecycle.UpdateStrategy.RollingUpdate
}

// admissionModelPartition is a side's partition, nil for none.
func admissionModelPartition(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) *int32 {
	ru := admissionModelRollingUpdate(isvc, c, false)
	if ru == nil {
		return nil
	}
	return ru.Partition
}

// admissionModelSetPartition writes a side's partition; nil clears it.
func admissionModelSetPartition(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, p *int32) bool {
	ru := admissionModelRollingUpdate(isvc, c, p != nil)
	if ru == nil {
		return false
	}
	ru.Partition = p
	return true
}

// admissionModelSetStrategy writes a side's update strategy at ten percent,
// keeping its partition; an empty strategy unsets the lifecycle block.
func admissionModelSetStrategy(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, strategy v1beta1.UpdateStrategyType) bool {
	ext := admissionModelExtensionOf(isvc, c)
	if ext == nil {
		return false
	}
	partition := admissionModelPartition(isvc, c)
	ext.Lifecycle = admissionModelLifecycle(strategy)
	if partition != nil {
		admissionModelSetPartition(isvc, c, partition)
	}
	return true
}

// admissionModelStrategy is a side's declared strategy type, empty when unset.
func admissionModelStrategy(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) v1beta1.UpdateStrategyType {
	ext := admissionModelExtensionOf(isvc, c)
	if ext == nil || ext.Lifecycle == nil || ext.Lifecycle.UpdateStrategy == nil {
		return ""
	}
	return ext.Lifecycle.UpdateStrategy.Type
}

// admissionModelSetImage writes the image on every pod of a side.
func admissionModelSetImage(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, image string) bool {
	var runner *v1beta1.RunnerSpec
	var leader *v1beta1.LeaderSpec
	var worker *v1beta1.WorkerSpec
	switch c {
	case v1beta1.EngineComponent:
		if isvc.Spec.Engine == nil {
			return false
		}
		runner, leader, worker = isvc.Spec.Engine.Runner, isvc.Spec.Engine.Leader, isvc.Spec.Engine.Worker
	case v1beta1.DecoderComponent:
		if isvc.Spec.Decoder == nil {
			return false
		}
		runner, leader, worker = isvc.Spec.Decoder.Runner, isvc.Spec.Decoder.Leader, isvc.Spec.Decoder.Worker
	case v1beta1.RouterComponent:
		if isvc.Spec.Router == nil {
			return false
		}
		runner = isvc.Spec.Router.Runner
	}
	if runner != nil {
		runner.Image = image
	}
	if leader != nil && leader.Runner != nil {
		leader.Runner.Image = image
	}
	if worker != nil && worker.Runner != nil {
		worker.Runner.Image = image
	}
	return true
}

// admissionModelWorkers is the worker block of the engine, nil on a single pod.
func admissionModelWorkers(isvc *v1beta1.InferenceService) *v1beta1.WorkerSpec {
	if isvc.Spec.Engine == nil {
		return nil
	}
	return isvc.Spec.Engine.Worker
}

// admissionModelGroupOf is the first rollout group, nil for none.
func admissionModelGroupOf(isvc *v1beta1.InferenceService) *v1beta1.RolloutGroup {
	if isvc.Spec.Rollout == nil || len(isvc.Spec.Rollout.Groups) == 0 {
		return nil
	}
	return &isvc.Spec.Rollout.Groups[0]
}

// admissionModelSetGroups replaces the rollout groups, keeping the protocol;
// with none left and no protocol the rollout block goes.
func admissionModelSetGroups(isvc *v1beta1.InferenceService, groups ...v1beta1.RolloutGroup) {
	if isvc.Spec.Rollout == nil {
		isvc.Spec.Rollout = &v1beta1.RolloutSpec{}
	}
	isvc.Spec.Rollout.Groups = groups
	if len(groups) == 0 && isvc.Spec.Rollout.PairingProtocol == nil {
		isvc.Spec.Rollout = nil
	}
}

// admissionModelGroupKindOf reads the kind a group declares.
func admissionModelGroupKindOf(g *v1beta1.RolloutGroup) v1beta1.RolloutProgressionKind {
	return g.DeclaredProgression()
}

// admissionModelMakeGroup rewrites a group's kind, keeping its members and
// ratio rule.
func admissionModelMakeGroup(g *v1beta1.RolloutGroup, kind v1beta1.RolloutProgressionKind) {
	g.Canary, g.BlueGreen, g.RollingUpdate = nil, nil, nil
	switch kind {
	case v1beta1.RolloutProgressionCanary:
		g.Canary = admissionModelCanaryPlan()
	case v1beta1.RolloutProgressionBlueGreen:
		g.BlueGreen = &v1beta1.GroupBlueGreen{}
	case v1beta1.RolloutProgressionRollingUpdate:
		g.RollingUpdate = &v1beta1.GroupRollingUpdate{}
	}
}

// admissionModelHasMember reports whether a group names the Component.
func admissionModelHasMember(g *v1beta1.RolloutGroup, c v1beta1.ComponentType) bool {
	for _, m := range g.Components {
		if m == c {
			return true
		}
	}
	return false
}

// admissionModelMode is a side's declared backend annotation.
func admissionModelMode(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) string {
	if ext := admissionModelExtensionOf(isvc, c); ext != nil {
		return ext.Annotations[constants.DeploymentMode]
	}
	return ""
}

// admissionModelSetMode writes a side's backend annotation.
func admissionModelSetMode(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, mode constants.DeploymentModeType) bool {
	ext := admissionModelExtensionOf(isvc, c)
	if ext == nil {
		return false
	}
	if ext.Annotations == nil {
		ext.Annotations = map[string]string{}
	}
	ext.Annotations[constants.DeploymentMode] = string(mode)
	return true
}

// admissionModelWrite is one write an operator makes to a stored object.
type admissionModelWrite struct {
	name string
	// apply edits the object and reports whether the write applies to it (a
	// partition cannot be cleared where none is set).
	apply func(isvc *v1beta1.InferenceService) bool
	// owns lists the reason tokens, and message fragments, of the rules that
	// read the fields this write changes; a refusal outside them is a
	// refusal for an untouched field.
	owns []string
	// verb marks the operator verbs, which must always be admitted on a
	// stored object, and the unchanged rewrite.
	verb bool
}

// The rules each family of fields is read by, named by the reason token
// their refusal carries, or by a fragment of the text when it carries none.
var (
	admissionModelReplicaRules = []string{"minReplicas", "maxReplicas", "InvalidScaleToZero", validation.ReasonRatioDrainInfeasible}
	admissionModelRolloutRules = []string{
		validation.ReasonCanaryInvalid, validation.ReasonCanaryRequiresOMENative, validation.ReasonMultipleCanaryGroups,
		validation.ReasonMaintainRatioUnpaired, validation.ReasonRatioToleranceOutOfRange, validation.ReasonZeroBudgetPacingUnstartable,
		validation.ReasonOrderNotHonored, validation.ReasonGroupOrderingNotHonored,
		validation.ReasonRatioDrainInfeasible, validation.ReasonRouteProviderUnsupported,
		validation.ReasonInvalidRollingUpdatePercent, validation.ReasonInvalidRollingUpdateInteger,
		validation.ReasonCoordinationRequiresOMENative,
		validation.ReasonInvalidComponentInCoordinationGroup, validation.ReasonDuplicateComponentInCoordinationGroups,
		validation.ReasonInvalidCoordinationOrder, validation.ReasonRolloutPolicyRefInvalid, validation.ReasonRolloutPolicyRefUnsupported,
		validation.ReasonRolloutPlanTooLarge,
	}
	admissionModelProtocolRules = []string{validation.ReasonPairingProtocolChangeUncoordinated, validation.ReasonPairingProtocolChangeWithEncoder, validation.ReasonEncoderAddedWithPairingProtocol}
	admissionModelPolicyRules   = []string{"spec.scalingPolicy", "Proportional scaling", "follower", validation.ReasonScalingModeNotImplemented}
	admissionModelStrategyRules = []string{validation.ReasonRatioDrainInfeasible, validation.ReasonRollingUpdateZeroBudget, validation.ReasonInvalidRollingUpdatePercent, validation.ReasonInvalidRollingUpdateInteger, validation.ReasonInvalidMinReadySeconds}
	admissionModelScalerRules   = []string{
		validation.ReasonAutoscalerClassUnknown, validation.ReasonKedaTriggersRequired, validation.ReasonHPAMetricMalformed,
		validation.ReasonKedaIdleBelowMin, validation.ReasonKedaHPANameInvalid, validation.ReasonAutoscalerAnnotationConflict,
		"follower autoscaler", "Proportional scaling",
	}
	admissionModelBackendRules = []string{
		ReasonDeploymentModeChangeUnderOpenRun, "InvalidDeploymentModeCombination", validation.ReasonCoordinationRequiresOMENative,
		validation.ReasonCanaryRequiresOMENative, "Proportional scaling requires OMENative", "readyPolicy",
	}
	admissionModelReadyPolicyRules = []string{"readyPolicy"}
	admissionModelGangRules        = []string{validation.ReasonWorkerSizeMustBePositive, validation.ReasonInvalidLeaderWorkerPairing, validation.ReasonLeaderRequiresWorker, validation.ReasonWorkerRequiresLeader}
)

// admissionModelHalf is half a count, at least one.
func admissionModelHalf(n int) int {
	if n/2 < 1 {
		return 1
	}
	return n / 2
}

// admissionModelScale is a write that moves one side's count by delta.
func admissionModelScale(name string, c v1beta1.ComponentType, delta int) admissionModelWrite {
	return admissionModelWrite{name: name, owns: admissionModelReplicaRules, apply: func(isvc *v1beta1.InferenceService) bool {
		n := admissionModelReplicas(isvc, c) + delta
		return n >= 1 && admissionModelSetReplicas(isvc, c, n)
	}}
}

// admissionModelPartitionWrites are the partition moves on one side.
func admissionModelPartitionWrites(c v1beta1.ComponentType) []admissionModelWrite {
	side := string(c)
	return []admissionModelWrite{
		{name: "set a partition of two on the " + side, apply: func(isvc *v1beta1.InferenceService) bool {
			return admissionModelReplicas(isvc, c) > 2 && admissionModelSetPartition(isvc, c, ptr.To[int32](2))
		}},
		{name: "raise the " + side + " partition to half", apply: func(isvc *v1beta1.InferenceService) bool {
			if admissionModelPartition(isvc, c) == nil {
				return false
			}
			return admissionModelSetPartition(isvc, c, ptr.To(int32(admissionModelHalf(admissionModelReplicas(isvc, c)))))
		}},
		{name: "raise the " + side + " partition to the whole side", apply: func(isvc *v1beta1.InferenceService) bool {
			return admissionModelPartition(isvc, c) != nil && admissionModelSetPartition(isvc, c, ptr.To(int32(admissionModelReplicas(isvc, c))))
		}},
		{name: "lower the " + side + " partition to one", apply: func(isvc *v1beta1.InferenceService) bool {
			p := admissionModelPartition(isvc, c)
			return p != nil && *p > 1 && admissionModelSetPartition(isvc, c, ptr.To[int32](1))
		}},
		{name: "clear the " + side + " partition", apply: func(isvc *v1beta1.InferenceService) bool {
			return admissionModelPartition(isvc, c) != nil && admissionModelSetPartition(isvc, c, nil)
		}},
	}
}

// admissionModelStrategyWrites are the strategy changes on one side.
func admissionModelStrategyWrites(c v1beta1.ComponentType, strategies ...v1beta1.UpdateStrategyType) []admissionModelWrite {
	var out []admissionModelWrite
	for _, s := range strategies {
		s := s
		name := fmt.Sprintf("give the %s the %s strategy", c, s)
		if s == "" {
			name = fmt.Sprintf("unset the %s strategy", c)
		}
		out = append(out, admissionModelWrite{name: name, owns: admissionModelStrategyRules, apply: func(isvc *v1beta1.InferenceService) bool {
			return admissionModelStrategy(isvc, c) != s && admissionModelSetStrategy(isvc, c, s)
		}})
	}
	return out
}

// admissionModelGroupWrites are the writes on the rollout group and its
// ratio rule.
func admissionModelGroupWrites() []admissionModelWrite {
	pair := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	withGroup := func(name string, edit func(isvc *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool) admissionModelWrite {
		return admissionModelWrite{name: name, owns: admissionModelRolloutRules, apply: func(isvc *v1beta1.InferenceService) bool {
			g := admissionModelGroupOf(isvc)
			return g != nil && edit(isvc, g)
		}}
	}
	return []admissionModelWrite{
		{name: "add a rollingUpdate group over the pair", owns: admissionModelRolloutRules, apply: func(isvc *v1beta1.InferenceService) bool {
			if admissionModelGroupOf(isvc) != nil {
				return false
			}
			admissionModelSetGroups(isvc, v1beta1.RolloutGroup{Components: pair, RollingUpdate: &v1beta1.GroupRollingUpdate{}})
			return true
		}},
		{name: "add a canary group over the pair", owns: admissionModelRolloutRules, apply: func(isvc *v1beta1.InferenceService) bool {
			if admissionModelGroupOf(isvc) != nil {
				return false
			}
			admissionModelSetGroups(isvc, v1beta1.RolloutGroup{Components: pair, Canary: admissionModelCanaryPlan()})
			return true
		}},
		withGroup("remove the group", func(isvc *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			admissionModelSetGroups(isvc)
			return true
		}),
		withGroup("make the group blueGreen", func(_ *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if admissionModelGroupKindOf(g) == v1beta1.RolloutProgressionBlueGreen {
				return false
			}
			admissionModelMakeGroup(g, v1beta1.RolloutProgressionBlueGreen)
			return true
		}),
		withGroup("make the group rollingUpdate", func(_ *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if admissionModelGroupKindOf(g) == v1beta1.RolloutProgressionRollingUpdate {
				return false
			}
			admissionModelMakeGroup(g, v1beta1.RolloutProgressionRollingUpdate)
			return true
		}),
		withGroup("make the group a canary", func(_ *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if admissionModelGroupKindOf(g) == v1beta1.RolloutProgressionCanary {
				return false
			}
			admissionModelMakeGroup(g, v1beta1.RolloutProgressionCanary)
			return true
		}),
		withGroup("add the routers to the group", func(isvc *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if isvc.Spec.Router == nil || admissionModelHasMember(g, v1beta1.RouterComponent) {
				return false
			}
			g.Components = append(g.Components, v1beta1.RouterComponent)
			return true
		}),
		withGroup("take the routers out of the group", func(_ *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if !admissionModelHasMember(g, v1beta1.RouterComponent) {
				return false
			}
			g.Components = pair
			return true
		}),
		withGroup("add a second group for the routers", func(isvc *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if isvc.Spec.Router == nil || admissionModelHasMember(g, v1beta1.RouterComponent) || len(isvc.Spec.Rollout.Groups) > 1 {
				return false
			}
			isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.RouterComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}})
			return true
		}),
		withGroup("add the ratio rule", func(_ *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if g.MaintainRatio != nil {
				return false
			}
			g.MaintainRatio = &v1beta1.MaintainRatio{}
			return true
		}),
		withGroup("remove the ratio rule", func(_ *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if g.MaintainRatio == nil {
				return false
			}
			g.MaintainRatio = nil
			return true
		}),
		withGroup("widen the tolerance to 20", func(_ *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if g.MaintainRatio == nil {
				return false
			}
			g.MaintainRatio.Tolerance = ptr.To[int32](20)
			return true
		}),
		withGroup("narrow the tolerance to 5", func(_ *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if g.MaintainRatio == nil {
				return false
			}
			g.MaintainRatio.Tolerance = ptr.To[int32](5)
			return true
		}),
		withGroup("set the tolerance to zero", func(_ *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if g.MaintainRatio == nil {
				return false
			}
			g.MaintainRatio.Tolerance = ptr.To[int32](0)
			return true
		}),
		withGroup("set the tolerance to 101", func(_ *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if g.MaintainRatio == nil {
				return false
			}
			g.MaintainRatio.Tolerance = ptr.To[int32](101)
			return true
		}),
		withGroup("leave the tolerance to the operator configuration", func(_ *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
			if g.MaintainRatio == nil || g.MaintainRatio.Tolerance == nil {
				return false
			}
			g.MaintainRatio.Tolerance = nil
			return true
		}),
	}
}

// admissionModelWrites lists every write tried on a stored object, built
// from its counts so a half step is half of what it holds.
func admissionModelWrites(stored *v1beta1.InferenceService) []admissionModelWrite {
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	prefill, decode := admissionModelReplicas(stored, engine), admissionModelReplicas(stored, decoder)
	verb := func(name string, apply func(isvc *v1beta1.InferenceService) bool) admissionModelWrite {
		return admissionModelWrite{name: name, apply: apply, verb: true}
	}
	annotate := func(key, value string) func(isvc *v1beta1.InferenceService) bool {
		return func(isvc *v1beta1.InferenceService) bool {
			if isvc.Annotations[key] == value {
				return false
			}
			admissionModelAnnotate(isvc, key, value)
			return true
		}
	}
	push := func(name string, sides ...v1beta1.ComponentType) admissionModelWrite {
		return admissionModelWrite{name: name, apply: func(isvc *v1beta1.InferenceService) bool {
			applied := false
			for _, c := range sides {
				applied = admissionModelSetImage(isvc, c, admissionModelImageV2) || applied
			}
			return applied
		}}
	}
	writes := []admissionModelWrite{
		verb("write it back unchanged", func(*v1beta1.InferenceService) bool { return true }),
		verb("pause", annotate(constants.PausedRolloutAnnotation, "true")),
		verb("resume", func(isvc *v1beta1.InferenceService) bool {
			return admissionModelUnannotate(isvc, constants.PausedRolloutAnnotation)
		}),
		verb("roll back", annotate(constants.RolloutRollbackAnnotation, "true")),
		verb("promote the canary", annotate(constants.RolloutPromoteAnnotation, admissionModelHash)),
		verb("resume the canary", annotate(constants.RolloutResumeAnnotation, admissionModelHash)),
		verb("clear the verbs", func(isvc *v1beta1.InferenceService) bool {
			return admissionModelUnannotate(isvc, constants.RolloutRollbackAnnotation, constants.RolloutPromoteAnnotation, constants.RolloutResumeAnnotation)
		}),
		push("push both sides", engine, decoder),
		push("push the engine", engine),
		push("push the decoder", decoder),
		push("push the routers", v1beta1.RouterComponent),
		{name: "add a worker to every gang", apply: func(isvc *v1beta1.InferenceService) bool {
			w := admissionModelWorkers(isvc)
			if w == nil || w.Size == nil {
				return false
			}
			w.Size = ptr.To(*w.Size + 1)
			if isvc.Spec.Decoder != nil && isvc.Spec.Decoder.Worker != nil && isvc.Spec.Decoder.Worker.Size != nil {
				isvc.Spec.Decoder.Worker.Size = ptr.To(*isvc.Spec.Decoder.Worker.Size + 1)
			}
			return true
		}},
		{name: "set the engine worker size to zero", owns: admissionModelGangRules, apply: func(isvc *v1beta1.InferenceService) bool {
			w := admissionModelWorkers(isvc)
			if w == nil {
				return false
			}
			w.Size = ptr.To(0)
			return true
		}},
		admissionModelScale("scale the engine up by one", engine, 1),
		admissionModelScale("scale the engine down by one", engine, -1),
		admissionModelScale("scale the engine up by half", engine, admissionModelHalf(prefill)),
		admissionModelScale("scale the engine down by half", engine, -admissionModelHalf(prefill)),
		admissionModelScale("scale the decoder up by one", decoder, 1),
		admissionModelScale("scale the decoder down by one", decoder, -1),
		admissionModelScale("scale the decoder up by half", decoder, admissionModelHalf(decode)),
		admissionModelScale("scale the decoder down by half", decoder, -admissionModelHalf(decode)),
		{name: "scale both sides up by one", owns: admissionModelReplicaRules, apply: func(isvc *v1beta1.InferenceService) bool {
			return admissionModelSetReplicas(isvc, engine, prefill+1) && admissionModelSetReplicas(isvc, decoder, decode+1)
		}},
		{name: "scale both sides down by one", owns: admissionModelReplicaRules, apply: func(isvc *v1beta1.InferenceService) bool {
			return prefill > 1 && decode > 1 && admissionModelSetReplicas(isvc, engine, prefill-1) && admissionModelSetReplicas(isvc, decoder, decode-1)
		}},
		{name: "change the ratio: engine up by half, decoder down by half", owns: admissionModelReplicaRules, apply: func(isvc *v1beta1.InferenceService) bool {
			return decode > 1 && admissionModelSetReplicas(isvc, engine, prefill+admissionModelHalf(prefill)) && admissionModelSetReplicas(isvc, decoder, decode-admissionModelHalf(decode))
		}},
		{name: "scale the decoder to one", owns: admissionModelReplicaRules, apply: func(isvc *v1beta1.InferenceService) bool {
			return decode != 1 && admissionModelSetReplicas(isvc, decoder, 1)
		}},
		{name: "scale the engine to one", owns: admissionModelReplicaRules, apply: func(isvc *v1beta1.InferenceService) bool {
			return prefill != 1 && admissionModelSetReplicas(isvc, engine, 1)
		}},
		{name: "scale the decoder to zero", owns: admissionModelReplicaRules, apply: func(isvc *v1beta1.InferenceService) bool {
			return admissionModelSetReplicas(isvc, decoder, 0)
		}},
		{name: "set the pairing protocol to v2", owns: admissionModelProtocolRules, apply: func(isvc *v1beta1.InferenceService) bool {
			if isvc.Spec.Rollout == nil {
				isvc.Spec.Rollout = &v1beta1.RolloutSpec{}
			}
			isvc.Spec.Rollout.PairingProtocol = ptr.To("v2")
			return true
		}},
		{name: "clear the pairing protocol", owns: admissionModelProtocolRules, apply: func(isvc *v1beta1.InferenceService) bool {
			if isvc.Spec.Rollout == nil || isvc.Spec.Rollout.PairingProtocol == nil {
				return false
			}
			isvc.Spec.Rollout.PairingProtocol = nil
			if len(isvc.Spec.Rollout.Groups) == 0 {
				isvc.Spec.Rollout = nil
			}
			return true
		}},
		{name: "add a scaling policy", owns: admissionModelPolicyRules, apply: func(isvc *v1beta1.InferenceService) bool {
			if isvc.Spec.ScalingPolicy != nil {
				return false
			}
			isvc.Spec.ScalingPolicy = admissionModelConfiguration{prefill: prefill, decode: decode}.scalingPolicy()
			return true
		}},
		{name: "remove the scaling policy", owns: admissionModelPolicyRules, apply: func(isvc *v1beta1.InferenceService) bool {
			if isvc.Spec.ScalingPolicy == nil {
				return false
			}
			isvc.Spec.ScalingPolicy = nil
			return true
		}},
		{name: "double the follower ratio", owns: admissionModelPolicyRules, apply: func(isvc *v1beta1.InferenceService) bool {
			p := isvc.Spec.ScalingPolicy
			if p == nil || p.Proportional == nil {
				return false
			}
			ratio := p.Proportional.Ratios[decoder]
			ratio.Add(ratio)
			p.Proportional.Ratios[decoder] = ratio
			return true
		}},
		{name: "anchor the policy on the decoder", owns: admissionModelPolicyRules, apply: func(isvc *v1beta1.InferenceService) bool {
			p := isvc.Spec.ScalingPolicy
			if p == nil || p.Proportional == nil || p.Proportional.Anchor == decoder {
				return false
			}
			p.Proportional.Anchor = decoder
			p.Proportional.Ratios = map[v1beta1.ComponentType]resource.Quantity{engine: resource.MustParse("1.5")}
			return true
		}},
		{name: "let the routers follow the policy", owns: admissionModelPolicyRules, apply: func(isvc *v1beta1.InferenceService) bool {
			p := isvc.Spec.ScalingPolicy
			if p == nil || p.Proportional == nil || isvc.Spec.Router == nil {
				return false
			}
			p.Proportional.Ratios[v1beta1.RouterComponent] = resource.MustParse("0.1")
			return true
		}},
		{name: "let an undeclared encoder follow the policy", owns: admissionModelPolicyRules, apply: func(isvc *v1beta1.InferenceService) bool {
			p := isvc.Spec.ScalingPolicy
			if p == nil || p.Proportional == nil {
				return false
			}
			p.Proportional.Ratios[v1beta1.EncoderComponent] = resource.MustParse("0.1")
			return true
		}},
		{name: "zero both budgets on the decoder", owns: admissionModelStrategyRules, apply: func(isvc *v1beta1.InferenceService) bool {
			ru := admissionModelRollingUpdate(isvc, decoder, true)
			if ru == nil {
				return false
			}
			ru.MaxSurge, ru.MaxUnavailable = ptr.To(intstr.FromInt(0)), ptr.To(intstr.FromInt(0))
			return true
		}},
		{name: "add an HPA autoscaler to the decoder", owns: admissionModelScalerRules, apply: func(isvc *v1beta1.InferenceService) bool {
			ext := admissionModelExtensionOf(isvc, decoder)
			if ext == nil || ext.Autoscaler != nil {
				return false
			}
			ext.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA}
			return true
		}},
		{name: "remove the decoder autoscaler", owns: admissionModelScalerRules, apply: func(isvc *v1beta1.InferenceService) bool {
			ext := admissionModelExtensionOf(isvc, decoder)
			if ext == nil || ext.Autoscaler == nil {
				return false
			}
			ext.Autoscaler = nil
			return true
		}},
		{name: "move the decoder to RawDeployment", owns: admissionModelBackendRules, apply: func(isvc *v1beta1.InferenceService) bool {
			return admissionModelMode(isvc, decoder) != string(constants.RawDeployment) && admissionModelSetMode(isvc, decoder, constants.RawDeployment)
		}},
		{name: "move both sides to RawDeployment", owns: admissionModelBackendRules, apply: func(isvc *v1beta1.InferenceService) bool {
			return admissionModelSetMode(isvc, engine, constants.RawDeployment) && admissionModelSetMode(isvc, decoder, constants.RawDeployment)
		}},
		{name: "move the decoder back to OMENative", owns: admissionModelBackendRules, apply: func(isvc *v1beta1.InferenceService) bool {
			return admissionModelMode(isvc, decoder) != string(constants.OMENative) && admissionModelSetMode(isvc, decoder, constants.OMENative)
		}},
		{name: "set readyPolicy None on the engine", owns: admissionModelReadyPolicyRules, apply: func(isvc *v1beta1.InferenceService) bool {
			ext := admissionModelExtensionOf(isvc, engine)
			if ext.Lifecycle == nil {
				ext.Lifecycle = &v1beta1.LifecycleSpec{}
			}
			if ext.Lifecycle.ReadyPolicy != nil {
				return false
			}
			ext.Lifecycle.ReadyPolicy = ptr.To(v1beta1.InstanceReadyPolicyNone)
			return true
		}},
		{name: "clear the engine readyPolicy", owns: admissionModelReadyPolicyRules, apply: func(isvc *v1beta1.InferenceService) bool {
			ext := admissionModelExtensionOf(isvc, engine)
			if ext.Lifecycle == nil || ext.Lifecycle.ReadyPolicy == nil {
				return false
			}
			ext.Lifecycle.ReadyPolicy = nil
			return true
		}},
	}
	writes = append(writes, admissionModelPartitionWrites(decoder)...)
	writes = append(writes, admissionModelPartitionWrites(engine)...)
	writes = append(writes, admissionModelStrategyWrites(engine, v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible, "")...)
	writes = append(writes, admissionModelStrategyWrites(decoder, v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, "")...)
	writes = append(writes, admissionModelGroupWrites()...)
	return writes
}

// admissionModelFinding is the first state a class was seen in.
type admissionModelFinding struct {
	class, message, write, state string
}

// admissionModelWorld drives one configuration: the validator of the
// operator configuration it was written under, and the validators of the
// configurations a restarted manager may load instead.
type admissionModelWorld struct {
	t         *testing.T
	cfg       admissionModelConfiguration
	config    admissionModelOperatorConfig
	v         *InferenceServiceValidator
	restarted []admissionModelOperatorConfig
	counts    map[string]int
	findings  map[string]admissionModelFinding
	seen      map[string]struct{}
	probes    int
	// write names the write under way, for the record of a finding.
	write string
}

func newAdmissionModelWorld(t *testing.T, cfg admissionModelConfiguration, config admissionModelOperatorConfig, restarted ...admissionModelOperatorConfig) *admissionModelWorld {
	return &admissionModelWorld{t: t, cfg: cfg, config: config, v: config.validator(), restarted: restarted,
		counts: map[string]int{}, findings: map[string]admissionModelFinding{}, seen: map[string]struct{}{}}
}

// note records a state in its class: the count, and the first one with the
// write and the picture.
func (w *admissionModelWorld) note(class string, isvc *v1beta1.InferenceService, format string, args ...any) {
	w.counts[class]++
	if _, ok := w.findings[class]; ok {
		return
	}
	w.findings[class] = admissionModelFinding{class: class, message: fmt.Sprintf(format, args...), write: w.write, state: admissionModelPicture(isvc)}
}

// admissionModelPicture is the object in one line: each side's count,
// strategy and backend, the group, the protocol, the policy, the verbs.
func admissionModelPicture(isvc *v1beta1.InferenceService) string {
	var parts []string
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent} {
		ext := admissionModelExtensionOf(isvc, c)
		if ext == nil {
			continue
		}
		side := fmt.Sprintf("%s %d", c, admissionModelReplicas(isvc, c))
		if s := admissionModelStrategy(isvc, c); s != "" {
			side += " " + string(s)
		}
		if p := admissionModelPartition(isvc, c); p != nil {
			side += fmt.Sprintf(" partition %d", *p)
		}
		if m := admissionModelMode(isvc, c); m != string(constants.OMENative) {
			side += " " + m
		}
		if ext.Autoscaler != nil {
			side += " autoscaler " + string(ext.Autoscaler.Class)
		}
		parts = append(parts, side)
	}
	if w := admissionModelWorkers(isvc); w != nil && w.Size != nil {
		parts = append(parts, fmt.Sprintf("%d workers", *w.Size))
	}
	for i, g := range isvc.Spec.GetRolloutGroups() {
		desc := fmt.Sprintf("group %d %s %v", i, g.DeclaredProgression(), g.Components)
		if g.MaintainRatio != nil {
			desc += " ratio"
			if g.MaintainRatio.Tolerance != nil {
				desc += fmt.Sprintf(" tol %d", *g.MaintainRatio.Tolerance)
			}
		}
		parts = append(parts, desc)
	}
	if p := isvc.Spec.RolloutPairingProtocol(); p != "" {
		parts = append(parts, "protocol "+p)
	}
	if p := isvc.Spec.ScalingPolicy; p != nil && p.Proportional != nil {
		parts = append(parts, fmt.Sprintf("policy anchor %s ratios %v", p.Proportional.Anchor, p.Proportional.Ratios))
	}
	if v1beta1.RolloutRunActive(isvc) {
		parts = append(parts, "run open")
	}
	var verbs []string
	for key, value := range isvc.Annotations {
		if strings.HasPrefix(key, "ome.io/rollout-") {
			verbs = append(verbs, strings.TrimPrefix(key, "ome.io/")+"="+value)
		}
	}
	sort.Strings(verbs)
	parts = append(parts, verbs...)
	return strings.Join(parts, "; ")
}

// admissionModelKey identifies a state by its spec and annotations.
func admissionModelKey(isvc *v1beta1.InferenceService) string {
	raw, _ := json.Marshal(struct {
		Spec        v1beta1.InferenceServiceSpec
		Annotations map[string]string
	}{isvc.Spec, isvc.Annotations})
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("%x", sum[:12])
}

// seeState records a state and reports whether it is new.
func (w *admissionModelWorld) seeState(isvc *v1beta1.InferenceService) bool {
	key := admissionModelKey(isvc)
	if _, ok := w.seen[key]; ok {
		return false
	}
	w.seen[key] = struct{}{}
	return true
}

func (w *admissionModelWorld) create(isvc *v1beta1.InferenceService) error {
	w.probes++
	_, err := w.v.ValidateCreate(context.Background(), isvc)
	return err
}

func (w *admissionModelWorld) update(v *InferenceServiceValidator, stored, next *v1beta1.InferenceService) error {
	w.probes++
	_, err := v.ValidateUpdate(context.Background(), stored, next)
	return err
}

var (
	admissionModelTrailingReason = regexp.MustCompile(`\(([A-Za-z]+)\)\s*$`)
	admissionModelLeadingReason  = regexp.MustCompile(`^([A-Za-z]+): `)
	admissionModelToleranceWay   = regexp.MustCompile(`widen maintainRatio\.tolerance to at least (\d+)`)
	admissionModelSurgeWay       = regexp.MustCompile(`give the (engine|decoder|router|encoder) the SurgeThenDrain update strategy`)
	admissionModelStepWay        = regexp.MustCompile(`give the (engine|decoder)(?: and the (engine|decoder))? a SurgeThenDrain or RecreatePod update strategy`)
	admissionModelReplicaWay     = regexp.MustCompile(`add (engine|decoder|router|encoder) replicas`)
	admissionModelDrainMember    = regexp.MustCompile(`the (engine|decoder|router|encoder) rolls drain-first`)
)

// admissionModelReason is the reason token a refusal carries: the
// parenthesised word that ends it, or the word that opens it before a colon.
func admissionModelReason(err error) string {
	msg := err.Error()
	if m := admissionModelTrailingReason.FindStringSubmatch(msg); m != nil {
		return m[1]
	}
	if m := admissionModelLeadingReason.FindStringSubmatch(msg); m != nil {
		return m[1]
	}
	return ""
}

// admissionModelOwned reports whether the refusal comes from a rule that
// reads a field the write changed.
func admissionModelOwned(write admissionModelWrite, err error) bool {
	msg := err.Error()
	for _, rule := range write.owns {
		if strings.Contains(msg, rule) {
			return true
		}
	}
	return false
}

// checkWrite applies one write to the stored object and asks the webhook.
// An admitted write must be undoable: the stored object written back over
// it is admitted. A refused write is classified by refusal.
func (w *admissionModelWorld) checkWrite(stored *v1beta1.InferenceService, write admissionModelWrite) (*v1beta1.InferenceService, bool) {
	next := stored.DeepCopy()
	if !write.apply(next) {
		return nil, false
	}
	w.write = write.name
	err := w.update(w.v, stored, next)
	if err == nil {
		if undo := w.update(w.v, next, stored.DeepCopy()); undo != nil {
			w.note("no-way-back", next, "after %q the stored object written back is refused: %v", write.name, undo)
		}
		return next, true
	}
	w.refusal(stored, next, write, err)
	return nil, false
}

// refusal classifies one refused write: a verb refused, a refusal for a
// field the write did not touch, a refusal without a reason token, and for
// a ratio refusal the ways out it names and the engine's own reading.
func (w *admissionModelWorld) refusal(stored, next *v1beta1.InferenceService, write admissionModelWrite, err error) {
	token := admissionModelReason(err)
	if token == "" {
		w.note("refusal-without-a-reason", next, "%q: %v", write.name, err)
		w.counts["no-reason:"+write.name]++
	}
	switch {
	case write.verb:
		w.note("verb-refused", next, "%q is refused on a stored object: %v", write.name, err)
	case !admissionModelOwned(write, err):
		w.note("refused-for-an-untouched-field", next, "%q is refused by a rule about a field it did not touch: %v", write.name, err)
	}
	if token == validation.ReasonRatioDrainInfeasible {
		w.waysOut(stored, next, err)
		w.bandAgrees(next, err)
	}
}

// waysOut tries every way out a ratio refusal names, each on top of the
// refused write; a named way out that is refused too is a finding. stored
// is nil for a refused create.
func (w *admissionModelWorld) waysOut(stored, refused *v1beta1.InferenceService, refusal error) {
	msg := refusal.Error()
	if m := admissionModelToleranceWay.FindStringSubmatch(msg); m != nil {
		n, _ := strconv.Atoi(m[1])
		try := refused.DeepCopy()
		if g := admissionModelRatioGroupOf(try); g != nil {
			g.MaintainRatio.Tolerance = ptr.To(int32(n))
			w.expectWayOut(stored, try, "widen the tolerance to "+m[1], refusal)
		}
	}
	for _, m := range admissionModelSurgeWay.FindAllStringSubmatch(msg, -1) {
		try := refused.DeepCopy()
		admissionModelSetStrategy(try, v1beta1.ComponentType(m[1]), v1beta1.UpdateStrategySurgeThenDrain)
		w.expectWayOut(stored, try, "give the "+m[1]+" SurgeThenDrain", refusal)
	}
	if m := admissionModelStepWay.FindStringSubmatch(msg); m != nil {
		for _, strategy := range []v1beta1.UpdateStrategyType{v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyRecreatePod} {
			try := refused.DeepCopy()
			for _, side := range m[1:] {
				if side != "" {
					admissionModelSetStrategy(try, v1beta1.ComponentType(side), strategy)
				}
			}
			w.expectWayOut(stored, try, fmt.Sprintf("hand the pacing to the batch step with %s", strategy), refusal)
		}
	}
	for _, m := range admissionModelReplicaWay.FindAllStringSubmatch(msg, -1) {
		side := v1beta1.ComponentType(m[1])
		have := admissionModelReplicas(refused, side)
		limit := 4*have + 4
		if g := admissionModelRatioGroupOf(refused); g != nil {
			for _, c := range g.Components {
				if peer := 2*admissionModelReplicas(refused, c) + 2; peer > limit {
					limit = peer
				}
			}
		}
		admitted := false
		for n := have + 1; n <= limit && !admitted; n++ {
			try := refused.DeepCopy()
			admissionModelSetReplicas(try, side, n)
			admitted = w.attempt(stored, try) == nil
		}
		if !admitted {
			w.note("named-way-out-refused", refused, "the refusal names %q as a way out, and no count up to %d is admitted: %v", "add "+m[1]+" replicas", limit, refusal)
		}
	}
}

// attempt asks the webhook for try as an update of stored, or as a create
// when stored is nil.
func (w *admissionModelWorld) attempt(stored, try *v1beta1.InferenceService) error {
	if stored == nil {
		return w.create(try)
	}
	return w.update(w.v, stored, try)
}

func (w *admissionModelWorld) expectWayOut(stored, try *v1beta1.InferenceService, way string, refusal error) {
	if err := w.attempt(stored, try); err != nil {
		w.note("named-way-out-refused", try, "the refusal names %q as a way out, and that write is refused too: %v (the refusal: %v)", way, err, refusal)
	}
}

// admissionModelRatioGroupOf is the first group with a ratio rule.
func admissionModelRatioGroupOf(isvc *v1beta1.InferenceService) *v1beta1.RolloutGroup {
	if isvc.Spec.Rollout == nil {
		return nil
	}
	for i := range isvc.Spec.Rollout.Groups {
		if isvc.Spec.Rollout.Groups[i].MaintainRatio != nil {
			return &isvc.Spec.Rollout.Groups[i]
		}
	}
	return nil
}

// bandAgrees asks the engine's own ratio band the question the drain
// feasibility rule answered: the first drain of the member the refusal
// names, from a group whose every Instance serves. A drain the band admits
// and admission refuses is a finding.
func (w *admissionModelWorld) bandAgrees(refused *v1beta1.InferenceService, refusal error) {
	m := admissionModelDrainMember.FindStringSubmatch(refusal.Error())
	g := admissionModelRatioGroupOf(refused)
	if m == nil || g == nil {
		return
	}
	member := v1beta1.ComponentType(m[1])
	tolerance := g.MaintainRatio.Tolerance
	if tolerance == nil {
		tolerance = w.config.tolerance
	}
	if tolerance == nil {
		return
	}
	counts := map[v1beta1.ComponentType]int32{}
	none := map[v1beta1.ComponentType]int32{}
	for _, c := range g.Components {
		if n := admissionModelReplicas(refused, c); n > 0 {
			counts[c], none[c] = int32(n), 0
		}
	}
	state := coordination.RatioState{Original: counts, Serving: counts, Desired: counts, NewPods: none,
		InFlightSurge: map[v1beta1.ComponentType]int32{}, InFlightUnavail: map[v1beta1.ComponentType]int32{}}
	pacing := v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: tolerance}
	decision := coordination.EvaluateSurge(pacing, state, member, -1)
	if decision.AllowedSurgeDelta != 0 {
		w.note("refused-drain-the-band-admits", refused, "admission refuses the %s's first drain while the engine's ratio band admits it (%q, outside the tolerance: %v): %v",
			member, decision.Reason, decision.OutsideTolerance, refusal)
	}
}

// checkVerbs asks validator v every verb on the stored object and records a
// refusal in class.
func (w *admissionModelWorld) checkVerbs(v *InferenceServiceValidator, stored *v1beta1.InferenceService, class, under string) {
	for _, write := range admissionModelWrites(stored) {
		if !write.verb {
			continue
		}
		next := stored.DeepCopy()
		if !write.apply(next) {
			continue
		}
		w.write = write.name
		if err := w.update(v, stored, next); err != nil {
			w.note(class, next, "%q is refused %s: %v", write.name, under, err)
		}
	}
}

// checkRestarted is the manager restarted with a changed ConfigMap: the
// verbs on the stored object under each other operator configuration.
func (w *admissionModelWorld) checkRestarted(stored *v1beta1.InferenceService) {
	for _, c := range w.restarted {
		w.checkVerbs(c.validator(), stored, "verb-refused-after-a-config-change", "once the manager restarts with the "+c.name+" configuration")
	}
}

// checkStored tries every write on one stored object.
func (w *admissionModelWorld) checkStored(stored *v1beta1.InferenceService) {
	for _, write := range admissionModelWrites(stored) {
		if next, ok := w.checkWrite(stored, write); ok {
			w.seeState(next)
		}
	}
	w.checkRestarted(stored)
}

// explore writes the configuration as a create, then tries every write on
// it and plays seeded random runs of admitted writes.
func (w *admissionModelWorld) explore(seed int64, runs, depth int) {
	stored := w.cfg.build()
	w.write = "create"
	if err := w.create(stored); err != nil {
		token := admissionModelReason(err)
		if token == "" {
			w.note("refusal-without-a-reason", stored, "create: %v", err)
		}
		w.counts["create-refused:"+token]++
		if token == validation.ReasonRatioDrainInfeasible {
			w.waysOut(nil, stored, err)
			w.bandAgrees(stored, err)
		}
		// The same object written by an older manager, before the rule that
		// refuses it: the verbs must still be admitted on it.
		w.checkVerbs(w.v, stored, "verb-refused-on-an-object-stored-before-its-rule", "on an object stored before the rule that refuses it")
		return
	}
	w.seeState(stored)
	w.checkStored(stored)
	w.randomRuns(stored, seed, runs, depth)
}

// randomRuns chains admitted writes from the stored object under a fixed
// seed; every new state is checked for its verbs and the restart.
func (w *admissionModelWorld) randomRuns(stored *v1beta1.InferenceService, seed int64, runs, depth int) {
	rng := rand.New(rand.NewSource(seed))
	for r := 0; r < runs; r++ {
		current := stored
		for d := 0; d < depth; d++ {
			writes := admissionModelWrites(current)
			write := writes[rng.Intn(len(writes))]
			if write.verb {
				continue
			}
			next, ok := w.checkWrite(current, write)
			if !ok {
				continue
			}
			if w.seeState(next) {
				w.checkVerbs(w.v, next, "verb-refused", "on a stored object")
				w.checkRestarted(next)
			}
			current = next
		}
	}
}

// admissionModelShapes are the reference prefill:decode shapes.
var admissionModelShapes = [][2]int{{12, 8}, {15, 15}, {16, 8}, {20, 10}, {24, 8}, {30, 10}, {12, 4}}

// admissionModelSettings is everything but the shape, the pods and the
// routers of a configuration.
type admissionModelSettings struct {
	engine, decoder v1beta1.UpdateStrategyType
	group           admissionModelGroupKind
	tolerance       *int32
	protocol        string
	partitionOn     v1beta1.ComponentType
	policy          bool
	moment          admissionModelMoment
	under           string
}

// admissionModelReferenceSettings are the settings every run explores on
// every shape: the reference pairs, each group kind, the in-place engine
// the ratio rule reads, the unset strategies the operator fill decides, a
// protocol, a partition, a policy, a run open and a pause.
var admissionModelReferenceSettings = []admissionModelSettings{
	{engine: v1beta1.UpdateStrategyRecreatePod, decoder: v1beta1.UpdateStrategyRecreatePod, group: admissionModelRatioGroup},
	{engine: v1beta1.UpdateStrategySurgeThenDrain, decoder: v1beta1.UpdateStrategyRecreatePod, group: admissionModelRatioGroup},
	{engine: v1beta1.UpdateStrategySurgeThenDrain, decoder: v1beta1.UpdateStrategySurgeThenDrain, group: admissionModelRatioGroup, protocol: "v1"},
	{engine: v1beta1.UpdateStrategyInPlaceIfPossible, decoder: v1beta1.UpdateStrategyRecreatePod, group: admissionModelRatioGroup},
	{engine: v1beta1.UpdateStrategyInPlaceIfPossible, decoder: v1beta1.UpdateStrategyRecreatePod, group: admissionModelRatioGroup, tolerance: ptr.To[int32](20)},
	{group: admissionModelRatioGroup},
	{engine: v1beta1.UpdateStrategyRecreatePod, decoder: v1beta1.UpdateStrategyRecreatePod, group: admissionModelRollingGroup, protocol: "v1"},
	{engine: v1beta1.UpdateStrategySurgeThenDrain, decoder: v1beta1.UpdateStrategySurgeThenDrain, group: admissionModelBlueGreenGroup, protocol: "v1"},
	{engine: v1beta1.UpdateStrategySurgeThenDrain, decoder: v1beta1.UpdateStrategySurgeThenDrain, group: admissionModelCanaryGroup},
	{engine: v1beta1.UpdateStrategyRecreatePod, decoder: v1beta1.UpdateStrategyRecreatePod},
	{engine: v1beta1.UpdateStrategyRecreatePod, decoder: v1beta1.UpdateStrategyRecreatePod, group: admissionModelRatioGroup, partitionOn: v1beta1.DecoderComponent, policy: true},
	{engine: v1beta1.UpdateStrategySurgeThenDrain, decoder: v1beta1.UpdateStrategySurgeThenDrain, group: admissionModelRollingGroup, policy: true, moment: admissionModelRunOpen},
	{engine: v1beta1.UpdateStrategyRecreatePod, decoder: v1beta1.UpdateStrategyRecreatePod, group: admissionModelRatioGroup, moment: admissionModelPaused},
	{engine: v1beta1.UpdateStrategyInPlaceIfPossible, decoder: v1beta1.UpdateStrategyRecreatePod, group: admissionModelRatioGroup, under: admissionModelWideConfig.name},
	{engine: v1beta1.UpdateStrategyRecreatePod, decoder: v1beta1.UpdateStrategyRecreatePod, group: admissionModelRatioGroup, under: admissionModelWideConfig.name},
	{group: admissionModelRatioGroup, under: admissionModelUnfilledConfig.name},
}

func admissionModelConfigurationOf(shape [2]int, pods, routers int, s admissionModelSettings) admissionModelConfiguration {
	return admissionModelConfiguration{prefill: shape[0], decode: shape[1], pods: pods, routers: routers,
		engineStrategy: s.engine, decoderStrategy: s.decoder, group: s.group, tolerance: s.tolerance,
		protocol: s.protocol, partitionOn: s.partitionOn, policy: s.policy, moment: s.moment, under: s.under}
}

// admissionModelReferenceConfigs are the bounded run's configurations: every
// shape, single pods and gangs of four, with and without routers, under the
// reference settings.
func admissionModelReferenceConfigs() []admissionModelConfiguration {
	var out []admissionModelConfiguration
	for _, shape := range admissionModelShapes {
		for _, pods := range []int{1, 4} {
			for _, routers := range []int{0, 2} {
				for _, s := range admissionModelReferenceSettings {
					out = append(out, admissionModelConfigurationOf(shape, pods, routers, s))
				}
			}
		}
	}
	return out
}

// admissionModelAllConfigs is the full run: the whole product of the axes.
func admissionModelAllConfigs() []admissionModelConfiguration {
	var out []admissionModelConfiguration
	engines := []v1beta1.UpdateStrategyType{v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible, ""}
	decoders := []v1beta1.UpdateStrategyType{v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, ""}
	groups := []admissionModelGroupKind{admissionModelNoGroup, admissionModelRollingGroup, admissionModelRatioGroup, admissionModelBlueGreenGroup, admissionModelCanaryGroup}
	partitions := []v1beta1.ComponentType{"", v1beta1.DecoderComponent, v1beta1.EngineComponent}
	moments := []admissionModelMoment{admissionModelIdle, admissionModelRunOpen, admissionModelPaused}
	for _, shape := range admissionModelShapes {
		for _, pods := range []int{1, 2, 4, 8} {
			for _, routers := range []int{0, 2} {
				for _, engine := range engines {
					for _, decoder := range decoders {
						for _, group := range groups {
							tolerances := []*int32{nil}
							unders := []string{""}
							if group == admissionModelRatioGroup {
								tolerances = append(tolerances, ptr.To[int32](20))
								unders = append(unders, admissionModelWideConfig.name, admissionModelUnfilledConfig.name)
							}
							for _, tolerance := range tolerances {
								for _, under := range unders {
									for _, protocol := range []string{"", "v1"} {
										for _, partition := range partitions {
											for _, policy := range []bool{false, true} {
												for _, moment := range moments {
													out = append(out, admissionModelConfigurationOf(shape, pods, routers, admissionModelSettings{
														engine: engine, decoder: decoder, group: group, tolerance: tolerance, under: under,
														protocol: protocol, partitionOn: partition, policy: policy, moment: moment}))
												}
											}
										}
									}
								}
							}
						}
					}
				}
			}
		}
	}
	return out
}

// admissionModelKnownClasses are the finding classes the model currently
// reports, each with the behaviour behind it. A finding in a known class is
// reported and does not fail the run; a change of behaviour removes its entry and the test
// that holds the behaviour.
var admissionModelKnownClasses = map[string]string{
	"refused-drain-the-band-admits":                    "the drain feasibility rule refuses a drain-first member whose first drain lies outside twice the tolerance and says the rollout would stop for good; the engine's band admits that first drain from a fully serving group and raises the outside-tolerance warning event instead (held by TestAdmission_TheDrainFeasibilityRuleRefusesAFirstDrainTheBandAdmits)",
	"verb-refused-after-a-config-change":               "the drain feasibility rule reads the whole stored spec on every write, so once the configured tolerance narrows under a stored object every write to it is refused, the pause and the roll back included, until one write also changes the tolerance or a strategy (held by TestAdmission_AStoredObjectRefusesItsPauseOnceTheToleranceNarrows)",
	"verb-refused-on-an-object-stored-before-its-rule": "the same rule on an object an older manager admitted: every write is refused until one also changes the tolerance or a strategy",
	"refusal-without-a-reason":                         "the scaling policy, readyPolicy and backend refusals carry no reason token",
}

// admissionModelExpectedEnd reports a class that is an end of the walk, not
// a finding: a configuration the webhook refuses at create, by token.
func admissionModelExpectedEnd(class string) bool {
	return strings.HasPrefix(class, "create-refused:") || strings.HasPrefix(class, "no-reason:")
}

type admissionModelExample struct {
	cfg     admissionModelConfiguration
	finding admissionModelFinding
}

// admissionModelResult is what one configuration's exploration found.
type admissionModelResult struct {
	cfg            admissionModelConfiguration
	states, probes int
	counts         map[string]int
	findings       map[string]admissionModelFinding
}

// admissionModelExplore runs the model over the configurations, one subtest
// per shape, pod count and router count in parallel, and reports every
// class, failing on the classes that are neither expected ends nor known.
func admissionModelExplore(t *testing.T) {
	t.Helper()
	full := os.Getenv(admissionModelFullEnv) == "full"
	only := os.Getenv(admissionModelOnlyEnv)
	runs, depth := 1, 12
	configs := admissionModelReferenceConfigs()
	if full {
		runs, depth = 4, 24
		configs = admissionModelAllConfigs()
	}
	if only != "" {
		var kept []admissionModelConfiguration
		for _, cfg := range configs {
			if strings.Contains(cfg.String(), only) {
				kept = append(kept, cfg)
			}
		}
		configs = kept
	}
	start := time.Now()
	lanes := map[string][]int{}
	var laneNames []string
	for i, cfg := range configs {
		lane := fmt.Sprintf("%d:%d pods%d routers%d", cfg.prefill, cfg.decode, cfg.pods, cfg.routers)
		if _, ok := lanes[lane]; !ok {
			laneNames = append(laneNames, lane)
		}
		lanes[lane] = append(lanes[lane], i)
	}
	results := make([]admissionModelResult, len(configs))
	t.Run("configurations", func(t *testing.T) {
		for _, lane := range laneNames {
			indices := lanes[lane]
			t.Run(strings.ReplaceAll(lane, " ", "_"), func(t *testing.T) {
				t.Parallel()
				began := time.Now()
				var states, probes int
				for _, i := range indices {
					under, others := configs[i].writtenUnder()
					w := newAdmissionModelWorld(t, configs[i], under, others...)
					w.explore(1, runs, depth)
					results[i] = admissionModelResult{cfg: configs[i], states: len(w.seen), probes: w.probes, counts: w.counts, findings: w.findings}
					states += len(w.seen)
					probes += w.probes
				}
				t.Logf("%s: %d configurations, %d states, %d probes, %s", lane, len(indices), states, probes, time.Since(began).Round(time.Millisecond))
			})
		}
	})
	totals := map[string]int{}
	configurations := map[string]int{}
	examples := map[string][]admissionModelExample{}
	var states, probes int
	for _, res := range results {
		states += res.states
		probes += res.probes
		for class, c := range res.counts {
			totals[class] += c
		}
		for class, f := range res.findings {
			configurations[class]++
			if len(examples[class]) < 4 {
				examples[class] = append(examples[class], admissionModelExample{cfg: res.cfg, finding: f})
			}
		}
	}
	classes := make([]string, 0, len(totals))
	for class := range totals {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	t.Logf("%d configurations, %d states, %d probes, %s", len(configs), states, probes, time.Since(start).Round(time.Second))
	for _, class := range classes {
		t.Logf("%s: %d states in %d configurations", class, totals[class], configurations[class])
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    write: %s\n    %s\n    state: %s", ex.cfg, ex.finding.write, ex.finding.message, ex.finding.state)
		}
		switch {
		case admissionModelExpectedEnd(class):
		case admissionModelKnownClasses[class] != "":
			t.Logf("  known: %s", admissionModelKnownClasses[class])
		default:
			t.Errorf("%s: %d states (first: %s: %s)", class, totals[class], examples[class][0].cfg, examples[class][0].finding.message)
		}
	}
}

// TestAdmission_EveryOperatorWriteIsAdmittedOrRefusedForItsOwnField
// explores every configuration: on every stored object the unchanged
// rewrite and the verbs are admitted, every other write is admitted or
// refused by a rule about a field it changed with a reason token, an
// admitted write can be undone, the ways out a ratio refusal names are
// admitted, and a first drain admission refuses is one the engine's own
// band refuses too, before and after the manager restarts with a changed
// ConfigMap.
func TestAdmission_EveryOperatorWriteIsAdmittedOrRefusedForItsOwnField(t *testing.T) {
	admissionModelExplore(t)
}

// admissionModelFirstDrain is the engine's own answer to the first drain of
// member from a group whose every Instance serves, at the tolerance.
func admissionModelFirstDrain(counts map[v1beta1.ComponentType]int32, member v1beta1.ComponentType, tolerance int32) coordination.RatioDecision {
	none := map[v1beta1.ComponentType]int32{}
	for c := range counts {
		none[c] = 0
	}
	state := coordination.RatioState{Original: counts, Serving: counts, Desired: counts, NewPods: none,
		InFlightSurge: map[v1beta1.ComponentType]int32{}, InFlightUnavail: map[v1beta1.ComponentType]int32{}}
	pacing := v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: ptr.To(tolerance)}
	return coordination.EvaluateSurge(pacing, state, member, -1)
}

// admissionModelInPlacePair is 12 prefill patched in place beside 8 decode
// under RecreatePod at ten percent, one rollingUpdate group with the ratio
// rule at the operator's tolerance: the shape the drain feasibility rule
// reads, since the engine does not step.
func admissionModelInPlacePair(tolerance *int32, under string) admissionModelConfiguration {
	return admissionModelConfiguration{prefill: 12, decode: 8, pods: 1,
		engineStrategy: v1beta1.UpdateStrategyInPlaceIfPossible, decoderStrategy: v1beta1.UpdateStrategyRecreatePod,
		group: admissionModelRatioGroup, tolerance: tolerance, under: under}
}

// TestAdmission_TheDrainFeasibilityRuleRefusesAFirstDrainTheBandAdmits
// holds the picture the model found: at the chart's tolerance of 5,
// admission refuses the in-place pair, saying the decoder's first drain
// could never be admitted and the rollout would stop for good. The engine's
// own band admits that drain (7 of 8 serving beside 12, 14 points off the
// ratio) and raises the outside-tolerance warning event. When the two
// agree, this test fails, and the known class and this lock go with it.
func TestAdmission_TheDrainFeasibilityRuleRefusesAFirstDrainTheBandAdmits(t *testing.T) {
	cfg := admissionModelInPlacePair(nil, "")
	w := newAdmissionModelWorld(t, cfg, admissionModelChartConfig)
	err := w.create(cfg.build())
	require.Error(t, err)
	require.Contains(t, err.Error(), validation.ReasonRatioDrainInfeasible)
	require.Contains(t, err.Error(), "could never be admitted")
	decision := admissionModelFirstDrain(map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 12, v1beta1.DecoderComponent: 8}, v1beta1.DecoderComponent, 5)
	if decision.AllowedSurgeDelta == 0 {
		t.Fatalf("the picture moved: the band refuses the first drain too (%s); remove the known class and this lock", decision.Reason)
	}
	if !decision.OutsideTolerance {
		t.Fatalf("the picture moved: the band admits the first drain inside the tolerance (%s); if admission admits the pair now, remove the known class and this lock", decision.Reason)
	}
	t.Logf("admission: %v", err)
	t.Logf("the band: %s (outside the tolerance: %v)", decision.Reason, decision.OutsideTolerance)
}

// TestAdmission_AStoredObjectRefusesItsPauseOnceTheToleranceNarrows holds
// the picture: the in-place pair written while the configured tolerance was
// 20, admitted; the manager restarts with the chart's 5; the operator's
// pause, and the roll back, are refused by the drain feasibility rule,
// which reads the whole stored spec on every write. When a verb is
// admitted on such an object, this test fails, and the known classes and
// this lock go with it.
func TestAdmission_AStoredObjectRefusesItsPauseOnceTheToleranceNarrows(t *testing.T) {
	cfg := admissionModelInPlacePair(nil, admissionModelWideConfig.name)
	under, _ := cfg.writtenUnder()
	w := newAdmissionModelWorld(t, cfg, under)
	stored := cfg.build()
	require.NoError(t, w.create(stored))
	narrowed := admissionModelChartConfig.validator()
	for key, value := range map[string]string{constants.PausedRolloutAnnotation: "true", constants.RolloutRollbackAnnotation: "true"} {
		next := stored.DeepCopy()
		admissionModelAnnotate(next, key, value)
		_, err := narrowed.ValidateUpdate(context.Background(), stored, next)
		if err == nil {
			t.Fatalf("the picture moved: %s is admitted under the narrowed tolerance; remove the known classes and this lock", key)
		}
		require.Contains(t, err.Error(), validation.ReasonRatioDrainInfeasible)
		t.Logf("%s=%s: %v", key, value, err)
	}
}

// An operator can resubmit the service with any tolerance or strategy the refusal suggests.
func TestAdmission_ARatioRefusalAtToleranceZeroNamesOnlyWaysOutThatAreAdmitted(t *testing.T) {
	cfg := admissionModelInPlacePair(ptr.To[int32](0), "")
	w := newAdmissionModelWorld(t, cfg, admissionModelChartConfig)
	refused := cfg.build()
	err := w.create(refused)
	require.Error(t, err)
	require.Contains(t, err.Error(), validation.ReasonRatioDrainInfeasible)
	for n := 9; n <= 64; n++ {
		try := cfg.build()
		admissionModelSetReplicas(try, v1beta1.DecoderComponent, n)
		if w.create(try) == nil {
			t.Fatalf("admission accepted %d decoders at zero tolerance", n)
		}
	}
	if strings.Contains(err.Error(), "add decoder replicas") {
		t.Fatalf("the refusal names adding decoder replicas, and no count up to 64 is admitted: %v", err)
	}
	for _, way := range []string{"widen maintainRatio.tolerance to at least 8", "give the decoder the SurgeThenDrain update strategy", "give the engine a SurgeThenDrain or RecreatePod update strategy"} {
		require.Contains(t, err.Error(), way)
	}
	w.waysOut(nil, refused, err)
	for _, f := range w.findings {
		t.Errorf("%s: %s", f.class, f.message)
	}
	t.Logf("%v", err)
}

// Admission warns when an update changes only part of a rollout group.

// groupedPDISVC is an OMENative prefill/decode pair under SurgeThenDrain in
// one rollingUpdate group, with a router beside it when withRouter is set
// and inside the group when routerInGroup is set as well.
func groupedPDISVC(withRouter, routerInGroup bool) *v1beta1.InferenceService {
	return readyPolicyISVC(func(isvc *v1beta1.InferenceService) {
		omeNative := map[string]string{constants.DeploymentMode: string(constants.OMENative)}
		runner := &v1beta1.RunnerSpec{Container: v1.Container{Image: "runtime-image:v1"}}
		surge := &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategySurgeThenDrain}}
		isvc.Spec.Engine = &v1beta1.EngineSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{Annotations: omeNative,
				MinReplicas: ptr.To(6), MaxReplicas: 6, Lifecycle: surge.DeepCopy()},
			Runner: runner.DeepCopy(),
		}
		isvc.Spec.Decoder = &v1beta1.DecoderSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{Annotations: omeNative,
				MinReplicas: ptr.To(2), MaxReplicas: 2, Lifecycle: surge.DeepCopy()},
			Runner: runner.DeepCopy(),
		}
		members := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
		if withRouter {
			isvc.Spec.Router = &v1beta1.RouterSpec{
				ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{Annotations: omeNative,
					MinReplicas: ptr.To(2), MaxReplicas: 2, Lifecycle: surge.DeepCopy()},
				Runner: runner.DeepCopy(),
			}
			if routerInGroup {
				members = append(members, v1beta1.RouterComponent)
			}
		}
		isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components:    members,
			RollingUpdate: &v1beta1.GroupRollingUpdate{},
		}}}
	})
}

// runnerOf is the runner block of one member of the pair.
func runnerOf(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) *v1beta1.RunnerSpec {
	switch c {
	case v1beta1.EngineComponent:
		return isvc.Spec.Engine.Runner
	case v1beta1.DecoderComponent:
		return isvc.Spec.Decoder.Runner
	case v1beta1.RouterComponent:
		return isvc.Spec.Router.Runner
	}
	return nil
}

// podTemplateChanges is every kind of change an operator makes to one
// member's pod template, each a change that rolls that member.
var podTemplateChanges = map[string]func(isvc *v1beta1.InferenceService, c v1beta1.ComponentType){
	"cpu and memory resources": func(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) {
		runnerOf(isvc, c).Resources = v1.ResourceRequirements{Limits: v1.ResourceList{
			v1.ResourceCPU:    resource.MustParse("2"),
			v1.ResourceMemory: resource.MustParse("4Gi"),
		}}
	},
	"env": func(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) {
		runnerOf(isvc, c).Env = []v1.EnvVar{{Name: "CONFIG_VERSION", Value: "2"}}
	},
	"image": func(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) {
		runnerOf(isvc, c).Image = "runtime-image:v2"
	},
	"args": func(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) {
		runnerOf(isvc, c).Args = []string{"--fast"}
	},
	"pod-template label": func(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) {
		labels := map[string]string{"tier": "canary"}
		switch c {
		case v1beta1.EngineComponent:
			isvc.Spec.Engine.Labels = labels
		case v1beta1.DecoderComponent:
			isvc.Spec.Decoder.Labels = labels
		}
	},
	"volume": func(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) {
		volumes := []v1.Volume{{Name: "scratch"}}
		switch c {
		case v1beta1.EngineComponent:
			isvc.Spec.Engine.PodSpec.Volumes = volumes
		case v1beta1.DecoderComponent:
			isvc.Spec.Decoder.PodSpec.Volumes = volumes
		}
	},
}

// partialChangeWarning is the one warning an update that changes some
// members of a rollingUpdate group and not others carries.
func partialChangeWarning(t *testing.T, warnings []string) string {
	t.Helper()
	var found []string
	for _, w := range warnings {
		if strings.HasPrefix(w, "spec.rollout.groups[") && strings.Contains(w, "keep") {
			found = append(found, w)
		}
	}
	require.Len(t, found, 1, "warnings = %v", warnings)
	return found[0]
}

// A change to one member's pod template alone is admitted and warned about:
// the warning names the member that changes and the one that keeps its
// revision, for every kind of change, on the engine alone and on the
// decoder alone.
func TestValidateUpdate_OneMemberChangeIsAdmittedWithAWarning(t *testing.T) {
	want := map[v1beta1.ComponentType]string{
		v1beta1.EngineComponent:  "spec.rollout.groups[0]: only the engine changes; the decoder keeps its revision and rolls nothing (RollingUpdatePartialChange)",
		v1beta1.DecoderComponent: "spec.rollout.groups[0]: only the decoder changes; the engine keeps its revision and rolls nothing (RollingUpdatePartialChange)",
	}
	for _, member := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		for name, change := range podTemplateChanges {
			t.Run(string(member)+"/"+name, func(t *testing.T) {
				v := &InferenceServiceValidator{}
				old := groupedPDISVC(false, false)
				updated := groupedPDISVC(false, false)
				change(updated, member)
				warnings, err := v.ValidateUpdate(context.Background(), old, updated)
				require.NoError(t, err, "a %s change on the %s alone must be admitted", name, member)
				assert.Equal(t, want[member], partialChangeWarning(t, warnings))
			})
		}
	}
}

// The same change on both members is admitted with no such warning: every
// member of the group rolls.
func TestValidateUpdate_BothMembersChangedIsAdmittedSilently(t *testing.T) {
	v := &InferenceServiceValidator{}
	old := groupedPDISVC(false, false)
	updated := groupedPDISVC(false, false)
	podTemplateChanges["env"](updated, v1beta1.EngineComponent)
	podTemplateChanges["env"](updated, v1beta1.DecoderComponent)
	warnings, err := v.ValidateUpdate(context.Background(), old, updated)
	require.NoError(t, err)
	for _, w := range warnings {
		assert.NotContains(t, w, "keeps its revision", "warnings = %v", warnings)
	}
}

// With the router inside the group, an engine-only change names both the
// decoder and the router as the members that keep their revisions; a change
// to the engine and the decoder together names the router alone.
func TestValidateUpdate_OneMemberChangeNamesEveryMemberThatKeepsItsRevision(t *testing.T) {
	v := &InferenceServiceValidator{}
	old := groupedPDISVC(true, true)
	updated := groupedPDISVC(true, true)
	podTemplateChanges["env"](updated, v1beta1.EngineComponent)
	warnings, err := v.ValidateUpdate(context.Background(), old, updated)
	require.NoError(t, err)
	assert.Equal(t, "spec.rollout.groups[0]: only the engine changes; the decoder and the router keep their revisions and roll nothing (RollingUpdatePartialChange)",
		partialChangeWarning(t, warnings))

	updated = groupedPDISVC(true, true)
	podTemplateChanges["env"](updated, v1beta1.EngineComponent)
	podTemplateChanges["env"](updated, v1beta1.DecoderComponent)
	warnings, err = v.ValidateUpdate(context.Background(), old, updated)
	require.NoError(t, err)
	assert.Equal(t, "spec.rollout.groups[0]: only the engine and the decoder change; the router keeps its revision and rolls nothing (RollingUpdatePartialChange)",
		partialChangeWarning(t, warnings))
}

// A router outside the group changing alone is nobody's business in the
// group: admitted, no warning.
func TestValidateUpdate_UngroupedRouterChangeIsAdmittedSilently(t *testing.T) {
	v := &InferenceServiceValidator{}
	old := groupedPDISVC(true, false)
	updated := groupedPDISVC(true, false)
	podTemplateChanges["env"](updated, v1beta1.RouterComponent)
	warnings, err := v.ValidateUpdate(context.Background(), old, updated)
	require.NoError(t, err)
	for _, w := range warnings {
		assert.NotContains(t, w, "keeps its revision", "warnings = %v", warnings)
	}
}

// A one-member change that also moves spec.rollout.pairingProtocol is judged
// by the protocol rule, whatever the pod templates do: one rollingUpdate
// group over engine and decoder admits the protocol change, and a group over
// the engine alone refuses it with the protocol rule's own reason.
func TestValidateUpdate_OneMemberChangeWithProtocolChangeFollowsTheProtocolRule(t *testing.T) {
	v := &InferenceServiceValidator{}
	old := groupedPDISVC(false, false)
	old.Spec.Rollout.PairingProtocol = ptr.To("kv-v1")
	updated := groupedPDISVC(false, false)
	updated.Spec.Rollout.PairingProtocol = ptr.To("kv-v2")
	podTemplateChanges["env"](updated, v1beta1.EngineComponent)
	_, err := v.ValidateUpdate(context.Background(), old, updated)
	require.NoError(t, err, "a protocol change under one rollingUpdate group over both members is admitted")

	engineOnly := []v1beta1.ComponentType{v1beta1.EngineComponent}
	old.Spec.Rollout.Groups[0].Components = engineOnly
	updated.Spec.Rollout.Groups[0].Components = engineOnly
	_, err = v.ValidateUpdate(context.Background(), old, updated)
	require.Error(t, err)
	assert.Contains(t, err.Error(), validation.ReasonPairingProtocolChangeUncoordinated)
}

// Admission checks whether a group can drain at the requested ratio.

// ratioGroupISVC is an OMENative engine+decoder pair under RecreatePod on
// both sides in one rollingUpdate group with maintainRatio; tolerance nil
// omits it. Every member rolls drain-first, the shape the batch step paces.
func ratioGroupISVC(engineReplicas, decoderReplicas int, tolerance *int32) *v1beta1.InferenceService {
	return readyPolicyISVC(func(isvc *v1beta1.InferenceService) {
		omeNative := map[string]string{constants.DeploymentMode: string(constants.OMENative)}
		runner := &v1beta1.RunnerSpec{Container: v1.Container{Image: "runtime-image:v1"}}
		recreate := &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod}}
		isvc.Spec.Engine = &v1beta1.EngineSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{Annotations: omeNative,
				MinReplicas: ptr.To(engineReplicas), MaxReplicas: engineReplicas, Lifecycle: recreate.DeepCopy()},
			Runner: runner.DeepCopy(),
		}
		isvc.Spec.Decoder = &v1beta1.DecoderSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{Annotations: omeNative,
				MinReplicas: ptr.To(decoderReplicas), MaxReplicas: decoderReplicas, Lifecycle: recreate.DeepCopy()},
			Runner: runner.DeepCopy(),
		}
		isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			RollingUpdate: &v1beta1.GroupRollingUpdate{},
			MaintainRatio: &v1beta1.MaintainRatio{Tolerance: tolerance},
		}}}
	})
}

// mixedRatioGroupISVC is ratioGroupISVC with a SurgeThenDrain engine beside
// the RecreatePod decoder: the engine steps on its surges and the decoder on
// its drains, so the batch step paces the pair.
func mixedRatioGroupISVC(engineReplicas, decoderReplicas int, tolerance *int32) *v1beta1.InferenceService {
	isvc := ratioGroupISVC(engineReplicas, decoderReplicas, tolerance)
	isvc.Spec.Engine.Lifecycle.UpdateStrategy.Type = v1beta1.UpdateStrategySurgeThenDrain
	return isvc
}

// inPlaceEngineRatioGroupISVC is ratioGroupISVC with an engine that patches
// its single pods in place beside the RecreatePod decoder: the engine does
// not step, so the ratio check, not the batch step, paces the decoder's
// drains.
func inPlaceEngineRatioGroupISVC(engineReplicas, decoderReplicas int, tolerance *int32) *v1beta1.InferenceService {
	isvc := ratioGroupISVC(engineReplicas, decoderReplicas, tolerance)
	isvc.Spec.Engine.Lifecycle.UpdateStrategy.Type = v1beta1.UpdateStrategyInPlaceIfPossible
	return isvc
}

// undeclaredEngineRatioGroupISVC is ratioGroupISVC with an engine that
// declares no update strategy beside the RecreatePod decoder: the engine
// rolls by the operator's fill for it, else as SurgeThenDrain, the rollout's
// reading of no strategy.
func undeclaredEngineRatioGroupISVC(engineReplicas, decoderReplicas int, tolerance *int32) *v1beta1.InferenceService {
	isvc := ratioGroupISVC(engineReplicas, decoderReplicas, tolerance)
	isvc.Spec.Engine.Lifecycle = nil
	return isvc
}

// engineFill is a deploy block that fills the engine's update strategy type
// alone.
func engineFill(strategy v1beta1.UpdateStrategyType) *controllerconfig.UpdateStrategyDefaultsConfig {
	return &controllerconfig.UpdateStrategyDefaultsConfig{Engine: &controllerconfig.ComponentUpdateStrategyDefaults{Type: string(strategy)}}
}

// withSurgingRouters adds two routers under SurgeThenDrain to the group. A
// router does not decide whether the batch step paces the engine and the
// decoder: one that surges rolls on the ratio and surge gates.
func withSurgingRouters(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
	isvc.Spec.Router = &v1beta1.RouterSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{constants.DeploymentMode: string(constants.OMENative)},
			MinReplicas: ptr.To(2), MaxReplicas: 2,
			Lifecycle: &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategySurgeThenDrain}},
		},
		Runner: &v1beta1.RunnerSpec{Container: v1.Container{Image: "runtime-image:v1"}},
	}
	isvc.Spec.Rollout.Groups[0].Components = append(isvc.Spec.Rollout.Groups[0].Components, v1beta1.RouterComponent)
	return isvc
}

// withoutDecoderReplicas clears the decoder's replica fields, the shape the
// reconciler sizes at the configured minReplicas default, else one.
func withoutDecoderReplicas(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
	isvc.Spec.Decoder.MinReplicas = nil
	isvc.Spec.Decoder.MaxReplicas = 0
	return isvc
}

func TestValidateCreate_RatioDrainFeasibility(t *testing.T) {
	tests := []struct {
		name               string
		isvc               *v1beta1.InferenceService
		defaultTolerance   *int32
		defaultMinReplicas *int
		// defaultUpdateStrategy is the operator's per-Component strategy fill.
		defaultUpdateStrategy *controllerconfig.UpdateStrategyDefaultsConfig
		wantErr               bool
	}{
		{
			name: "6:2 RecreatePod on both sides at tolerance 20 is admitted: the batch step paces the group",
			isvc: ratioGroupISVC(6, 2, ptr.To[int32](20)),
		},
		{
			name: "6:2 with a SurgeThenDrain engine and a RecreatePod decoder at tolerance 20 is admitted: the batch step paces the mixed pair",
			isvc: mixedRatioGroupISVC(6, 2, ptr.To[int32](20)),
		},
		{
			name:    "6:2 with an in-place single-pod engine and a RecreatePod decoder at tolerance 20 is refused on create: the engine does not step",
			isvc:    inPlaceEngineRatioGroupISVC(6, 2, ptr.To[int32](20)),
			wantErr: true,
		},
		{
			name: "the same in-place pair at tolerance 50 is admitted",
			isvc: inPlaceEngineRatioGroupISVC(6, 2, ptr.To[int32](50)),
		},
		{
			name: "6:2 with an engine that declares no strategy and a RecreatePod decoder at tolerance 20 is admitted: the engine rolls as SurgeThenDrain, the rollout's reading of no strategy, and the batch step paces the pair",
			isvc: undeclaredEngineRatioGroupISVC(6, 2, ptr.To[int32](20)),
		},
		{
			name:                  "the same pair under an operator fill of InPlaceIfPossible for the engine is refused: the fill makes the engine patch single pods in place, which does not step",
			isvc:                  undeclaredEngineRatioGroupISVC(6, 2, ptr.To[int32](20)),
			defaultUpdateStrategy: engineFill(v1beta1.UpdateStrategyInPlaceIfPossible),
			wantErr:               true,
		},
		{
			name:                  "the same pair under an operator fill of RecreatePod for the engine is admitted: both roll drain-first and the batch step paces the pair",
			isvc:                  undeclaredEngineRatioGroupISVC(6, 2, ptr.To[int32](20)),
			defaultUpdateStrategy: engineFill(v1beta1.UpdateStrategyRecreatePod),
		},
		{
			name:                  "the in-place pair under an operator fill of RecreatePod for the engine is still refused: the declared in-place strategy wins over the fill",
			isvc:                  inPlaceEngineRatioGroupISVC(6, 2, ptr.To[int32](20)),
			defaultUpdateStrategy: engineFill(v1beta1.UpdateStrategyRecreatePod),
			wantErr:               true,
		},
		{
			name: "6:2 RecreatePod on both sides with two SurgeThenDrain routers in the group at tolerance 20 is admitted: the routers do not decide the batch step",
			isvc: withSurgingRouters(ratioGroupISVC(6, 2, ptr.To[int32](20))),
		},
		{
			name: "the mixed group with two SurgeThenDrain routers at tolerance 20 is admitted: the batch step paces the pair and the routers join",
			isvc: withSurgingRouters(mixedRatioGroupISVC(6, 2, ptr.To[int32](20))),
		},
		{
			name:    "the in-place pair with two SurgeThenDrain routers at tolerance 20 is refused: the engine does not step, so the ratio check keeps the decoder",
			isvc:    withSurgingRouters(inPlaceEngineRatioGroupISVC(6, 2, ptr.To[int32](20))),
			wantErr: true,
		},
		{
			name: "omitted tolerance with no operator default is admitted",
			isvc: inPlaceEngineRatioGroupISVC(6, 2, nil),
		},
		{
			name:             "omitted tolerance under an operator default of 20 refuses the in-place pair",
			isvc:             inPlaceEngineRatioGroupISVC(6, 2, nil),
			defaultTolerance: ptr.To[int32](20),
			wantErr:          true,
		},
		{
			name:             "omitted tolerance under an operator default of 20 admits the mixed pair",
			isvc:             mixedRatioGroupISVC(6, 2, nil),
			defaultTolerance: ptr.To[int32](20),
		},
		{
			name:             "omitted tolerance under an operator default of 20 admits the all-RecreatePod group",
			isvc:             ratioGroupISVC(6, 2, nil),
			defaultTolerance: ptr.To[int32](20),
		},
		{
			name:               "a RecreatePod decoder with no replica fields beside an in-place single-pod engine is sized at the configured minimum of one and refused",
			isvc:               withoutDecoderReplicas(inPlaceEngineRatioGroupISVC(6, 2, ptr.To[int32](50))),
			defaultMinReplicas: ptr.To(1),
			wantErr:            true,
		},
		{
			name:    "a decoder with no bounds cannot drain its only replica",
			isvc:    withoutDecoderReplicas(inPlaceEngineRatioGroupISVC(6, 2, ptr.To[int32](50))),
			wantErr: true,
		},
		{
			name: "a RecreatePod decoder with no replica fields beside a SurgeThenDrain engine is sized at one and admitted: the batch step takes the side of one in its first batch",
			isvc: withoutDecoderReplicas(mixedRatioGroupISVC(6, 2, ptr.To[int32](50))),
		},
		{
			name: "a RecreatePod decoder with no replica fields beside a RecreatePod engine is sized at one and admitted: the batch step takes the side of one in its first batch",
			isvc: withoutDecoderReplicas(ratioGroupISVC(6, 2, ptr.To[int32](50))),
		},
		{
			name:               "the in-place pair's decoder under a configured minReplicas default of 2 is sized at 2 and admitted at tolerance 50",
			isvc:               withoutDecoderReplicas(inPlaceEngineRatioGroupISVC(6, 2, ptr.To[int32](50))),
			defaultMinReplicas: ptr.To(2),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := &InferenceServiceValidator{DefaultRatioTolerancePercent: tt.defaultTolerance, DefaultMinReplicas: tt.defaultMinReplicas, DefaultUpdateStrategy: tt.defaultUpdateStrategy}
			_, err := v.ValidateCreate(context.Background(), tt.isvc)
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), validation.ReasonRatioDrainInfeasible)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestValidateUpdate_RatioDrainFeasibilityScaleDown(t *testing.T) {
	v := &InferenceServiceValidator{}
	old := inPlaceEngineRatioGroupISVC(4, 4, ptr.To[int32](20))
	_, err := v.ValidateCreate(context.Background(), old)
	require.NoError(t, err, "4:4 at tolerance 20 is admitted on create")

	scaled := inPlaceEngineRatioGroupISVC(4, 1, ptr.To[int32](20))
	_, err = v.ValidateUpdate(context.Background(), old, scaled)
	require.Error(t, err, "scaling the decoder to one under RecreatePod beside an in-place single-pod engine leaves it no admissible drain")
	assert.Contains(t, err.Error(), validation.ReasonRatioDrainInfeasible)

	unchanged := inPlaceEngineRatioGroupISVC(4, 4, ptr.To[int32](20))
	_, err = v.ValidateUpdate(context.Background(), old, unchanged)
	assert.NoError(t, err)

	for name, pair := range map[string]func(int, int, *int32) *v1beta1.InferenceService{
		"RecreatePod on both sides":                       ratioGroupISVC,
		"a surging engine beside the RecreatePod decoder": mixedRatioGroupISVC,
	} {
		batched := pair(4, 4, ptr.To[int32](20))
		_, err = v.ValidateUpdate(context.Background(), batched, pair(4, 1, ptr.To[int32](20)))
		assert.NoError(t, err, "under %s the batch step paces the group, so the scale to one is admitted", name)
	}
}

// configuredUpdateStrategyTypes hands the drain feasibility rule the type
// the deploy block fills per Component: a nil block fills nothing, an entry
// with no type fills nothing for its Component, and only typed entries
// reach the rule.
func TestConfiguredUpdateStrategyTypes_DeployBlock_FillsOnlyTypedEntries(t *testing.T) {
	assert.Nil(t, configuredUpdateStrategyTypes(nil))
	got := configuredUpdateStrategyTypes(&controllerconfig.UpdateStrategyDefaultsConfig{
		Engine:  &controllerconfig.ComponentUpdateStrategyDefaults{Type: string(v1beta1.UpdateStrategyRecreatePod)},
		Decoder: &controllerconfig.ComponentUpdateStrategyDefaults{},
	})
	assert.Equal(t, map[v1beta1.ComponentType]v1beta1.UpdateStrategyType{v1beta1.EngineComponent: v1beta1.UpdateStrategyRecreatePod}, got)
}

// Admission checks the routing features available to a service.

// routeCapabilityValidator builds a validator whose runtime lookup succeeds,
// so the only rule left to decide a canary's fate is the route-provider gate.
func routeCapabilityValidator(cfg *controllerconfig.IngressConfig) *InferenceServiceValidator {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)
	csr := &v1beta1.ClusterServingRuntime{ObjectMeta: metav1.ObjectMeta{Name: "test-runtime"}}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(csr).Build()
	return &InferenceServiceValidator{
		Client:          fakeClient,
		RuntimeSelector: runtimeselector.New(fakeClient),
		IngressConfig:   cfg,
	}
}

// canaryISVC is an OMENative engine canary with a 10% traffic step; router
// adds a router in front of the engine, annotations are applied verbatim.
func canaryISVC(router bool, annotations map[string]string) *v1beta1.InferenceService {
	mode := constants.OMENative
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default", Annotations: annotations},
		Spec: v1beta1.InferenceServiceSpec{
			DeploymentMode: &mode,
			Runtime:        &v1beta1.ServingRuntimeRef{Name: "test-runtime"},
			Engine:         &v1beta1.EngineSpec{},
			Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
				Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
					{Capacity: intstr.FromString("50%"), Traffic: 10, Pause: &v1beta1.RolloutPause{}},
					{Capacity: intstr.FromString("100%"), Traffic: 100},
				}},
			}}},
		},
	}
	if router {
		isvc.Spec.Router = &v1beta1.RouterSpec{}
	}
	return isvc
}

// gatewayAPICluster renders Gateway API routes and declares that provider
// able to weight revisions, while an InferenceService that disables its own
// ingress creation resolves to the None provider, declared unable.
func gatewayAPICluster() *controllerconfig.IngressConfig {
	return &controllerconfig.IngressConfig{
		EnableGatewayAPI: true,
		RouteProviderCapabilities: map[string][]string{
			string(controllerconfig.RouteProviderGatewayAPI): {constants.RouteCapabilityWeightedRevisionRouting},
			string(controllerconfig.RouteProviderNone):       {},
		},
	}
}

func TestValidateCreate_RouteProviderCapabilityGate(t *testing.T) {
	ingressDisabled := map[string]string{constants.IngressDisableCreation: "true"}

	t.Run("canary rejected when the provider declares it cannot weight revisions", func(t *testing.T) {
		v := routeCapabilityValidator(&controllerconfig.IngressConfig{
			RouteProviderCapabilities: map[string][]string{string(controllerconfig.RouteProviderKubernetesIngress): {}},
		})
		_, err := v.ValidateCreate(context.Background(), canaryISVC(false, nil))
		require.Error(t, err)
		assert.Contains(t, err.Error(), validation.ReasonRouteProviderUnsupported)
		assert.Contains(t, err.Error(), `"KubernetesIngress"`)
		assert.Contains(t, err.Error(), constants.RouteCapabilityWeightedRevisionRouting)
		assert.Contains(t, err.Error(), "spec.rollout.groups[0].canary.steps[].traffic")
	})

	t.Run("canary rejected when the InferenceService itself disables ingress creation and None is declared unable", func(t *testing.T) {
		v := routeCapabilityValidator(gatewayAPICluster())
		_, err := v.ValidateCreate(context.Background(), canaryISVC(false, ingressDisabled))
		require.Error(t, err)
		assert.Contains(t, err.Error(), validation.ReasonRouteProviderUnsupported)
		assert.Contains(t, err.Error(), `"None"`)
	})

	t.Run("canary admitted when the provider declares weighted revision routing", func(t *testing.T) {
		v := routeCapabilityValidator(gatewayAPICluster())
		_, err := v.ValidateCreate(context.Background(), canaryISVC(false, nil))
		assert.NoError(t, err)
	})

	t.Run("canary admitted when the provider's capabilities are not declared", func(t *testing.T) {
		v := routeCapabilityValidator(&controllerconfig.IngressConfig{})
		_, err := v.ValidateCreate(context.Background(), canaryISVC(false, nil))
		assert.NoError(t, err)
	})

	t.Run("canary admitted when the validator has no ingress config", func(t *testing.T) {
		v := routeCapabilityValidator(nil)
		_, err := v.ValidateCreate(context.Background(), canaryISVC(false, ingressDisabled))
		assert.NoError(t, err)
	})

	t.Run("engine canary behind a router admitted on a provider that cannot weight revisions", func(t *testing.T) {
		v := routeCapabilityValidator(gatewayAPICluster())
		_, err := v.ValidateCreate(context.Background(), canaryISVC(true, ingressDisabled))
		assert.NoError(t, err)
	})
}

func TestValidateUpdate_RouteProviderCapabilityGateRatchets(t *testing.T) {
	v := routeCapabilityValidator(&controllerconfig.IngressConfig{
		RouteProviderCapabilities: map[string][]string{string(controllerconfig.RouteProviderKubernetesIngress): {}},
	})
	stored := canaryISVC(false, nil)

	t.Run("an edit that leaves the intent and provider alone is admitted", func(t *testing.T) {
		scaled := stored.DeepCopy()
		one := 1
		scaled.Spec.Engine.MinReplicas = &one
		_, err := v.ValidateUpdate(context.Background(), stored, scaled)
		assert.NoError(t, err)
	})

	t.Run("an edit that changes the rollout is gated", func(t *testing.T) {
		edited := stored.DeepCopy()
		edited.Spec.Rollout.Groups[0].Canary.Steps[0].Traffic = 20
		_, err := v.ValidateUpdate(context.Background(), stored, edited)
		require.Error(t, err)
		assert.Contains(t, err.Error(), validation.ReasonRouteProviderUnsupported)
	})

	t.Run("adding the canary is gated", func(t *testing.T) {
		plain := stored.DeepCopy()
		plain.Spec.Rollout = nil
		_, err := v.ValidateUpdate(context.Background(), plain, stored)
		require.Error(t, err)
		assert.Contains(t, err.Error(), validation.ReasonRouteProviderUnsupported)
	})
}

// A service keeps its placement mode on update.

// placementModeFixedText opens every refusal of a placement mode change.
const placementModeFixedText = "spec.placement.mode is fixed for the life of the service"

// noPlacementBlockWord is how the refusal names a service without a
// spec.placement block.
const noPlacementBlockWord = "unset (no spec.placement block)"

// placementISVC is a service with the given placement block (nil for a
// service that lives on this cluster alone) and a runtime name, which is all
// the unrelated rules read.
func placementISVC(placement *v1beta1.PlacementSpec) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			Runtime:   &v1beta1.ServingRuntimeRef{Name: "test-runtime"},
			Placement: placement,
		},
	}
}

// placedIn is a valid placement block for one mode; the two Split modes
// carry the fleet count they distribute.
func placedIn(mode v1beta1.PlacementMode) *v1beta1.PlacementSpec {
	p := &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: mode}
	if mode == v1beta1.PlacementModeSplit || mode == v1beta1.PlacementModeSplitByCapacity {
		p.Split = &v1beta1.SplitSpec{Replicas: ptr.To[int32](2)}
	}
	return p
}

// placementValues is every value a stored service's spec.placement.mode can
// hold, the missing block among them, with the word the refusal uses for it.
var placementValues = []struct {
	word      string
	placement *v1beta1.PlacementSpec
}{
	{word: noPlacementBlockWord},
	{word: "Single", placement: placedIn(v1beta1.PlacementModeSingle)},
	{word: "All", placement: placedIn(v1beta1.PlacementModeAll)},
	{word: "Split", placement: placedIn(v1beta1.PlacementModeSplit)},
	{word: "SplitByCapacity", placement: placedIn(v1beta1.PlacementModeSplitByCapacity)},
}

// TestInferenceService_PlacementModeChangeIsRefused: a running service keeps
// the placement mode it was created with. For every ordered pair of the four
// modes, and for the placement block added to a service created without one
// or removed from one that has it, the update is refused; the refusal names
// the mode the service has, the one the update asked for, and its reason
// code. The same value on both sides is admitted.
func TestInferenceService_PlacementModeChangeIsRefused(t *testing.T) {
	for _, from := range placementValues {
		for _, to := range placementValues {
			t.Run(from.word+" to "+to.word, func(t *testing.T) {
				_, err := placementValidator(t).ValidateUpdate(context.Background(), placementISVC(from.placement), placementISVC(to.placement))
				if from.word == to.word {
					require.NoError(t, err, "the mode is kept")
					return
				}
				require.Error(t, err, "the mode changes")
				assert.Contains(t, err.Error(), placementModeFixedText)
				assert.Contains(t, err.Error(), "from "+from.word+" to "+to.word)
				assert.Contains(t, err.Error(), validation.ReasonPlacementModeImmutable)
			})
		}
	}
}

// TestInferenceService_PlacementModeKeptAdmitsOtherEdits: with the mode kept,
// the rest of the spec stays editable, the placement block included.
func TestInferenceService_PlacementModeKeptAdmitsOtherEdits(t *testing.T) {
	modes := []v1beta1.PlacementMode{"", v1beta1.PlacementModeSingle, v1beta1.PlacementModeAll, v1beta1.PlacementModeSplit, v1beta1.PlacementModeSplitByCapacity}
	for _, mode := range modes {
		name := string(mode)
		if mode == "" {
			name = "no placement block"
		}
		t.Run(name, func(t *testing.T) {
			var placement *v1beta1.PlacementSpec
			if mode != "" {
				placement = placedIn(mode)
			}
			oldIsvc := placementISVC(placement)
			newIsvc := oldIsvc.DeepCopy()
			newIsvc.Spec.Runtime = &v1beta1.ServingRuntimeRef{Name: "another-runtime"}
			if p := newIsvc.Spec.Placement; p != nil {
				p.ClusterAffinity = []v1beta1.ClusterAffinityTerm{{MatchFields: []v1beta1.ClusterSelectorRequirement{
					{Key: "metadata.name", Operator: v1.NodeSelectorOpIn, Values: []string{"member-a"}},
				}}}
				if p.Split != nil {
					p.Split.Replicas = ptr.To[int32](3)
				}
			}
			_, err := placementValidator(t).ValidateUpdate(context.Background(), oldIsvc, newIsvc)
			require.NoError(t, err)
		})
	}
}

// TestInferenceService_PlacementModeCreateAdmitsEveryMode: the mode is the
// operator's choice at create.
func TestInferenceService_PlacementModeCreateAdmitsEveryMode(t *testing.T) {
	for _, mode := range []v1beta1.PlacementMode{v1beta1.PlacementModeSingle, v1beta1.PlacementModeAll, v1beta1.PlacementModeSplit, v1beta1.PlacementModeSplitByCapacity} {
		t.Run(string(mode), func(t *testing.T) {
			_, err := placementValidator(t).ValidateCreate(context.Background(), placementISVC(placedIn(mode)))
			require.NoError(t, err)
		})
	}
}

// Admission checks the routing options a service supplies.

func TestValidateCreateRejectsInvalidRouting(t *testing.T) {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime"},
			Routing: &v1beta1.RoutingSpec{Probe: &v1beta1.RoutingProbeSpec{}},
		},
	}

	_, err := (&InferenceServiceValidator{}).ValidateCreate(context.Background(), isvc)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "spec.routing.probe.path is required")
}

func TestValidateCreateRejectsRoutingPublisherOptionSetTwice(t *testing.T) {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default", Annotations: map[string]string{
			constants.RoutingPublisherOptionAnnotationPrefix + "routingClass": "premium",
		}},
		Spec: v1beta1.InferenceServiceSpec{
			Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime"},
			Routing: &v1beta1.RoutingSpec{Publisher: &v1beta1.RoutingPublisherSpec{
				Options: map[string]string{"routingClass": "standard"},
			}},
		},
	}

	_, err := (&InferenceServiceValidator{}).ValidateCreate(context.Background(), isvc)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is set both in spec.routing.publisher.options and in annotation")
}

func TestValidateUpdateRejectsBlankRoutingPublisherOptionAnnotation(t *testing.T) {
	old := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
		Spec:       v1beta1.InferenceServiceSpec{Runtime: &v1beta1.ServingRuntimeRef{Name: "test-runtime"}},
	}
	updated := old.DeepCopy()
	updated.Annotations = map[string]string{constants.RoutingPublisherOptionAnnotationPrefix + "routingClass": " "}

	_, err := (&InferenceServiceValidator{}).ValidateUpdate(context.Background(), old, updated)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must not be empty or whitespace-only")
}

// Admission checks the scaling policy on service creation and updates.

// scalingPolicyISVC declares both roles for a proportional policy.
func scalingPolicyISVC(policy *v1beta1.ScalingPolicy) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			Runtime:       &v1beta1.ServingRuntimeRef{Name: "test-runtime"},
			ScalingPolicy: policy,
		},
	}
	if policy != nil && policy.Mode == v1beta1.ScalingProportional {
		native := constants.OMENative
		isvc.Spec.DeploymentMode = &native
		isvc.Spec.Engine = &v1beta1.EngineSpec{}
		isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	}
	return isvc
}

func scalingPolicyValidator(t *testing.T) *InferenceServiceValidator {
	t.Helper()
	c := fakeclient.New(t)
	return &InferenceServiceValidator{Client: c, Reader: c, RuntimeSelector: runtimeselector.New(c)}
}

func isvcProportionalPolicy(decoderRatio string) *v1beta1.ScalingPolicy {
	return &v1beta1.ScalingPolicy{
		Mode: v1beta1.ScalingProportional,
		Proportional: &v1beta1.ProportionalPolicy{
			Anchor: v1beta1.EngineComponent,
			Ratios: map[v1beta1.ComponentType]resource.Quantity{
				v1beta1.DecoderComponent: resource.MustParse(decoderRatio),
			},
		},
	}
}

func TestInferenceService_ScalingPolicyCreate(t *testing.T) {
	tests := []struct {
		name    string
		policy  *v1beta1.ScalingPolicy
		wantErr bool
	}{
		{name: "nil policy allowed", policy: nil},
		{name: "Independent allowed", policy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingIndependent}},
		{name: "Proportional accepted", policy: isvcProportionalPolicy("1")},
		{name: "Pinned rejected", policy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingPinned}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := scalingPolicyValidator(t)
			_, err := v.ValidateCreate(context.Background(), scalingPolicyISVC(tt.policy))
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), validation.ReasonScalingModeNotImplemented)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestInferenceService_ScalingPolicyUpdate(t *testing.T) {
	tests := []struct {
		name      string
		oldPolicy *v1beta1.ScalingPolicy
		newPolicy *v1beta1.ScalingPolicy
		wantErr   bool
	}{
		{name: "nil to nil allowed", oldPolicy: nil, newPolicy: nil},
		{name: "nil to Independent allowed", oldPolicy: nil, newPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingIndependent}},
		{name: "newly set Proportional accepted", oldPolicy: nil, newPolicy: isvcProportionalPolicy("1")},
		{name: "newly set Pinned rejected", oldPolicy: nil, newPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingPinned}, wantErr: true},
		{name: "Independent to Proportional accepted", oldPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingIndependent}, newPolicy: isvcProportionalPolicy("1")},
		{name: "unchanged stored Proportional ratchets through", oldPolicy: isvcProportionalPolicy("1"), newPolicy: isvcProportionalPolicy("1")},
		{name: "unchanged stored Pinned ratchets through", oldPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingPinned}, newPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingPinned}},
		{name: "changed Proportional ratio accepted", oldPolicy: isvcProportionalPolicy("1"), newPolicy: isvcProportionalPolicy("2")},
		{name: "Proportional to Independent allowed", oldPolicy: isvcProportionalPolicy("1"), newPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingIndependent}},
		{name: "Proportional removed allowed", oldPolicy: isvcProportionalPolicy("1"), newPolicy: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := scalingPolicyValidator(t)
			_, err := v.ValidateUpdate(context.Background(), scalingPolicyISVC(tt.oldPolicy), scalingPolicyISVC(tt.newPolicy))
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), validation.ReasonScalingModeNotImplemented)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestInferenceService_ScalingPolicyRatchetAllowsUnrelatedUpdate pins the
// ratchet's purpose: a stored object carrying a rejected mode still accepts
// writes that do not touch the policy.
func TestInferenceService_ScalingPolicyRatchetAllowsUnrelatedUpdate(t *testing.T) {
	oldIsvc := scalingPolicyISVC(isvcProportionalPolicy("1"))
	newIsvc := scalingPolicyISVC(isvcProportionalPolicy("1"))
	newIsvc.Spec.Runtime = &v1beta1.ServingRuntimeRef{Name: "another-runtime"}

	v := scalingPolicyValidator(t)
	_, err := v.ValidateUpdate(context.Background(), oldIsvc, newIsvc)
	require.NoError(t, err)
}

func TestInferenceService_ScalingPolicyRejectsFollowerAutoscalerPolicyRef(t *testing.T) {
	v := scalingPolicyValidator(t)
	v.AutoscalerPolicyEnabled = true
	old := scalingPolicyISVC(isvcProportionalPolicy("1"))
	withRef := old.DeepCopy()
	withRef.Spec.Decoder.AutoscalerPolicyRef = &v1beta1.AutoscalerPolicyRef{Name: "decoder-keda"}
	_, err := v.ValidateCreate(context.Background(), withRef)
	require.ErrorContains(t, err, "decoder follower cannot reference AutoscalerPolicy \"decoder-keda\"")
	_, err = v.ValidateUpdate(context.Background(), old, withRef)
	require.ErrorContains(t, err, "decoder follower cannot reference AutoscalerPolicy \"decoder-keda\"")
}

// Each sample covers one handler call, from the raw object to the completed response.
// The fake clients serve reads in memory. HTTP and TLS run outside the handler.

var updateAdmissionAllocations = flag.Bool("update", false, "re-record testdata/admission_allocations.json from this run")

// admissionCostShape is one size of the measured service: the prefill
// (engine) and decode (decoder) Instance counts, in the ratio of three to
// two, so the two shapes total 1,000 and 4,000 Instances.
type admissionCostShape struct {
	prefill, decode int
}

func (s admissionCostShape) name() string {
	return fmt.Sprintf("prefill-%d-decode-%d", s.prefill, s.decode)
}

func admissionCostShapes() []admissionCostShape {
	return []admissionCostShape{{prefill: 600, decode: 400}, {prefill: 2400, decode: 1600}}
}

// The model and runtime come from the cache. A create also checks live replica names.
// A weighted route provider admits the canary at both sizes.
type admissionCostFixture struct {
	handler *admission.Webhook
	ops     *fakeclient.Operations
}

func newAdmissionCostFixture(tb testing.TB) *admissionCostFixture {
	tb.Helper()
	model := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{Name: "example-model"},
		Spec: v1beta1.BaseModelSpec{
			ModelArchitecture: stringPtr("example-architecture"),
			ModelFormat:       v1beta1.ModelFormat{Name: "example-format", Version: stringPtr("1")},
		},
	}
	runtimeObject := &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "example-runtime"},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{{
				ModelFormat:       &v1beta1.ModelFormat{Name: "example-format", Version: stringPtr("1")},
				ModelArchitecture: stringPtr("example-architecture"),
			}},
		},
	}
	base := fakeclient.New(tb, fakeclient.WithObjects(model, runtimeObject))
	ops := fakeclient.NewOperations()
	cached := fakeclient.Cached(tb, base, ops)
	selectorConfig := runtimeselector.NewConfig(cached)
	selectorConfig.InheritMaxDepth = 5
	validator := &InferenceServiceValidator{
		Client:          cached,
		Reader:          fakeclient.CountingReader(base, ops),
		RuntimeSelector: runtimeselector.NewWithConfig(selectorConfig),
		KnownPassthroughPrefixes: []string{
			constants.PassthroughEnvoyGatewayPrefix,
		},
		SupportedTrafficFields: []string{
			constants.TrafficCapabilityAlgorithm,
			constants.TrafficCapabilityEndpointOverrideHeader,
			constants.TrafficCapabilityHashCookie,
			constants.TrafficCapabilityHashHeader,
			constants.TrafficCapabilityHashMultipleHeaders,
			constants.TrafficCapabilityHashSourceIP,
		},
		IngressConfig:                gatewayAPICluster(),
		RolloutPolicyEnabled:         true,
		RolloutMaxPlanBytes:          16384,
		ForceCompleteConfigured:      true,
		AutoscalerPolicyEnabled:      true,
		DefaultRatioTolerancePercent: ptr.To[int32](5),
		DefaultMinReplicas:           ptr.To(1),
		DefaultUpdateStrategy:        admissionModelSurgeFills(),
	}
	return &admissionCostFixture{
		handler: admission.WithValidator[*v1beta1.InferenceService](base.Scheme(), validator),
		ops:     ops,
	}
}

// Each side runs one pod per Instance. Both share a three-step canary and use
// SurgeThenDrain at ten percent. The API server supplies the reference kinds.
func admissionCostService(shape admissionCostShape, image string) *v1beta1.InferenceService {
	mode := constants.OMENative
	return &v1beta1.InferenceService{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceService"},
		ObjectMeta: metav1.ObjectMeta{Name: "example-service", Namespace: "team-a", Generation: 1},
		Spec: v1beta1.InferenceServiceSpec{
			DeploymentMode: &mode,
			Model: &v1beta1.ModelRef{
				Name: "example-model", Kind: stringPtr("ClusterBaseModel"), APIGroup: stringPtr("ome.io"),
			},
			Runtime: &v1beta1.ServingRuntimeRef{
				Name: "example-runtime", Kind: stringPtr("ClusterServingRuntime"),
				APIGroup: stringPtr("ome.io"), AutoSync: ptr.To(true),
			},
			Engine: &v1beta1.EngineSpec{
				ComponentExtensionSpec: admissionModelExtension(shape.prefill, v1beta1.UpdateStrategySurgeThenDrain),
				Runner:                 admissionModelRunner(image),
			},
			Decoder: &v1beta1.DecoderSpec{
				ComponentExtensionSpec: admissionModelExtension(shape.decode, v1beta1.UpdateStrategySurgeThenDrain),
				Runner:                 admissionModelRunner(image),
			},
			Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
				Canary:     admissionModelCanaryPlan(),
			}}},
		},
	}
}

// A create submits version 1. An update changes the image on both sides.
func admissionCostRequest(tb testing.TB, shape admissionCostShape, update bool) admission.Request {
	tb.Helper()
	raw := func(isvc *v1beta1.InferenceService) runtime.RawExtension {
		data, err := json.Marshal(isvc)
		if err != nil {
			tb.Fatalf("marshal the service: %v", err)
		}
		return runtime.RawExtension{Raw: data}
	}
	request := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		UID:       types.UID("admission-cost-request"),
		Kind:      metav1.GroupVersionKind{Group: "ome.io", Version: "v1beta1", Kind: "InferenceService"},
		Resource:  metav1.GroupVersionResource{Group: "ome.io", Version: "v1beta1", Resource: "inferenceservices"},
		Name:      "example-service",
		Namespace: "team-a",
		Operation: admissionv1.Create,
		Object:    raw(admissionCostService(shape, admissionModelImageV1)),
	}}
	if update {
		stored := admissionCostService(shape, admissionModelImageV1)
		stored.ResourceVersion = "1000"
		next := admissionCostService(shape, admissionModelImageV2)
		next.ResourceVersion = stored.ResourceVersion
		next.Generation = stored.Generation + 1
		request.Operation = admissionv1.Update
		request.OldObject = raw(stored)
		request.Object = raw(next)
	}
	return request
}

// A refusal or warning would measure a different path through the rules.
func (f *admissionCostFixture) admit(tb testing.TB, request admission.Request) {
	tb.Helper()
	response := f.handler.Handle(context.Background(), request)
	if !response.Allowed {
		tb.Fatalf("the service was refused: %v", response.Result)
	}
	if len(response.Warnings) != 0 {
		tb.Fatalf("the service was admitted with warnings %q", response.Warnings)
	}
}

// reads runs one request and counts the reads admission made: the reads
// the cache served and the live reads the apiserver served.
func (f *admissionCostFixture) reads(tb testing.TB, request admission.Request) (cacheReads, liveReads int) {
	tb.Helper()
	f.ops.Reset()
	f.admit(tb, request)
	for _, count := range f.ops.Cache() {
		cacheReads += count
	}
	for _, count := range f.ops.APIServer() {
		liveReads += count
	}
	return cacheReads, liveReads
}

// admissionCostWrites lists the two writes measured at each shape.
func admissionCostWrites() []struct {
	name   string
	update bool
} {
	return []struct {
		name   string
		update bool
	}{{"create", false}, {"update", true}}
}

// BenchmarkInferenceServiceAdmission measures creates and updates at both service sizes.
func BenchmarkInferenceServiceAdmission(b *testing.B) {
	for _, write := range admissionCostWrites() {
		for _, shape := range admissionCostShapes() {
			b.Run(write.name+"/"+shape.name(), func(b *testing.B) {
				fixture := newAdmissionCostFixture(b)
				request := admissionCostRequest(b, shape, write.update)
				cacheReads, liveReads := fixture.reads(b, request)
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					fixture.admit(b, request)
				}
				b.StopTimer()
				b.ReportMetric(float64(cacheReads), "cache-reads/op")
				b.ReportMetric(float64(liveReads), "live-reads/op")
			})
		}
	}
}

// Both sizes exercise the same fields. Building an object per Instance adds cost at each size.
func TestInferenceServiceAdmissionStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "admission_allocations.json"), *updateAdmissionAllocations)
	defer golden.Close()
	fixture := newAdmissionCostFixture(t)
	for _, write := range admissionCostWrites() {
		for _, shape := range admissionCostShapes() {
			name := write.name + "/" + shape.name()
			request := admissionCostRequest(t, shape, write.update)
			golden.Check(name+"/allocations", func() { fixture.admit(t, request) })
			golden.CheckBytes(name+"/bytes", func() { fixture.admit(t, request) })
			cacheReads, liveReads := fixture.reads(t, request)
			golden.CheckExactCount(name+"/cache-reads", int64(cacheReads))
			golden.CheckExactCount(name+"/live-reads", int64(liveReads))
		}
	}
}

// A control-plane-only validator reads no catalog and makes no live API reads:
// it admits a service whose model, runtime or referenced replicas exist only
// on workload clusters, and still applies the rules that read the spec alone.
func TestControlPlaneOnlyValidatorReadsNoCatalog(t *testing.T) {
	failReads := fakeclient.New(t, fakeclient.WithInterceptors(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("unexpected API get")
		},
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("unexpected API list")
		},
	}))
	v := &InferenceServiceValidator{
		Client:           failReads,
		Reader:           failReads,
		RuntimeSelector:  runtimeselector.New(failReads),
		ControlPlaneOnly: true,
	}
	source := func(mutate func(isvc *v1beta1.InferenceService)) *v1beta1.InferenceService {
		return componentExtISVC(func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Model = &v1beta1.ModelRef{Name: "model-on-members"}
			isvc.Spec.Runtime = &v1beta1.ServingRuntimeRef{Name: "runtime-on-members"}
			isvc.Spec.Engine.Runner = nil
			if mutate != nil {
				mutate(isvc)
			}
		})
	}
	ctx := context.Background()

	_, err := v.ValidateCreate(ctx, source(nil))
	require.NoError(t, err, "the model and runtime are looked up on workload clusters")
	_, err = v.ValidateUpdate(ctx, source(nil), source(nil))
	require.NoError(t, err)

	referenced := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "fronted", Namespace: "default"},
		Spec:       v1beta1.InferenceServiceSpec{ReplicaRefs: &v1beta1.ReplicaRefs{Engine: []string{"standalone-engine"}}},
	}
	_, err = v.ValidateCreate(ctx, referenced)
	require.NoError(t, err, "live InferenceReplica reads stay on workload clusters")

	_, err = v.ValidateCreate(ctx, source(func(isvc *v1beta1.InferenceService) {
		isvc.Spec.Engine.MinReplicas = intPtr(5)
		isvc.Spec.Engine.MaxReplicas = 2
	}))
	require.ErrorContains(t, err, "spec.engine.minReplicas (5) must be <= maxReplicas (2)")

	_, err = v.ValidateCreate(ctx, source(func(isvc *v1beta1.InferenceService) {
		isvc.Spec.Model.Overlays = []v1beta1.ModelOverlayRef{{Name: "adapter"}, {Name: "adapter"}}
	}))
	require.ErrorContains(t, err, `overlay "adapter" is declared more than once`)
}

// A control-plane-only validator skips per-cluster ratio drain feasibility:
// placement splits replicas before workload clusters check whether a drain can
// start.
func TestControlPlaneOnlyValidatorSkipsPerClusterRatioDrain(t *testing.T) {
	mode := constants.OMENative
	split := componentExtISVC(func(isvc *v1beta1.InferenceService) {
		isvc.Spec.DeploymentMode = &mode
		isvc.Spec.Placement = &v1beta1.PlacementSpec{
			Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: v1beta1.PlacementModeSplit,
			Split: &v1beta1.SplitSpec{Replicas: ptr.To[int32](20)},
			ClusterAffinity: []v1beta1.ClusterAffinityTerm{{
				MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: v1.NodeSelectorOpIn, Values: []string{"member-a"}}},
			}},
		}
		isvc.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod}}
		isvc.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			MinReplicas: intPtr(4),
			Lifecycle:   &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyInPlaceIfPossible}},
		}}
		isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.RouterComponent}, RollingUpdate: &v1beta1.GroupRollingUpdate{},
			MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To[int32](10)},
		}}}
	})
	require.ErrorContains(t, (&InferenceServiceValidator{}).validateRatioDrainFeasibility(&split.Spec), validation.ReasonRatioDrainInfeasible)
	_, err := (&InferenceServiceValidator{ControlPlaneOnly: true}).ValidateCreate(context.Background(), split)
	require.NoError(t, err)
}
