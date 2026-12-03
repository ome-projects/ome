package runtimeselector

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/validation"
)

func TestRuntimeSupportsModel(t *testing.T) {
	strPtr := ptr[string]
	boolPtr := ptr[bool]
	ptrToModelQuant := quantPtr

	tests := []struct {
		name          string
		baseModel     *v1beta1.BaseModelSpec
		srSpec        *v1beta1.ServingRuntimeSpec
		runtimeName   string
		expectError   bool
		errorContains string
	}{
		{
			name: "supported model format",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "pytorch",
					Version: strPtr("1.0.0"),
				},
				ModelParameterSize: strPtr("7B"),
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "pytorch",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "pytorch",
							Version: strPtr("1.0.0"),
						},
					},
				},
			},
			runtimeName: "test-runtime",
			expectError: false,
		},
		{
			name: "supported model format with all attributes matching",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "pytorch",
					Version: strPtr("1.0.0"),
				},
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "pytorch",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "pytorch",
							Version: strPtr("1.0.0"),
						},
						AutoSelect: boolPtr(true),
					},
				},
			},
			runtimeName: "test-runtime",
			expectError: false,
		},
		{
			name: "unsupported model format",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "tensorflow",
					Version: strPtr("2.0.0"),
				},
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "pytorch",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "pytorch",
							Version: strPtr("1.0.0"),
						},
					},
				},
			},
			runtimeName:   "test-runtime",
			expectError:   true,
			errorContains: "model format 'mt:tensorflow:2.0.0' not in supported formats",
		},
		{
			name: "model size out of range",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "pytorch",
					Version: strPtr("1.0.0"),
				},
				ModelParameterSize: strPtr("70B"),
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "pytorch",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "pytorch",
							Version: strPtr("1.0.0"),
						},
					},
				},
				ModelSizeRange: &v1beta1.ModelSizeRangeSpec{
					Min: strPtr("1B"),
					Max: strPtr("13B"),
				},
			},
			runtimeName:   "test-runtime",
			expectError:   true,
			errorContains: "model size 70B is outside supported range [1B, 13B]",
		},
		{
			name: "model with architecture and quantization match",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "safetensors",
					Version: strPtr("1.0.0"),
				},
				ModelArchitecture: strPtr("LlamaForCausalLM"),
				Quantization:      ptrToModelQuant("fp8"),
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "safetensors",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "safetensors",
							Version: strPtr("1.0.0"),
						},
						ModelArchitecture: strPtr("LlamaForCausalLM"),
						Quantization:      ptrToModelQuant("fp8"),
					},
				},
			},
			runtimeName: "test-runtime",
			expectError: false,
		},
		{
			name: "model with nil parameter size",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "safetensors",
					Version: strPtr("1.0.0"),
				},
				ModelArchitecture:  strPtr("LlamaForCausalLM"),
				Quantization:       ptrToModelQuant("fp8"),
				ModelParameterSize: nil,
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "safetensors",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "safetensors",
							Version: strPtr("1.0.0"),
						},
						ModelArchitecture: strPtr("LlamaForCausalLM"),
						Quantization:      ptrToModelQuant("fp8"),
					},
				},
				ModelSizeRange: &v1beta1.ModelSizeRangeSpec{
					Min: strPtr("1B"),
					Max: strPtr("13B"),
				},
			},
			runtimeName: "test-runtime",
			expectError: false,
		},
		{
			name: "runtime with nil size range",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "safetensors",
					Version: strPtr("1.0.0"),
				},
				ModelArchitecture: strPtr("LlamaForCausalLM"),
				Quantization:      ptrToModelQuant("fp8"),
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "safetensors",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "safetensors",
							Version: strPtr("1.0.0"),
						},
						ModelArchitecture: strPtr("LlamaForCausalLM"),
						Quantization:      ptrToModelQuant("fp8"),
					},
				},
				ModelSizeRange: nil,
			},
			runtimeName: "test-runtime",
			expectError: false,
		},
		{
			name: "model size at minimum boundary",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "safetensors",
					Version: strPtr("1.0.0"),
				},
				ModelArchitecture:  strPtr("LlamaForCausalLM"),
				Quantization:       ptrToModelQuant("fp8"),
				ModelParameterSize: strPtr("1B"),
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "safetensors",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "safetensors",
							Version: strPtr("1.0.0"),
						},
						ModelArchitecture: strPtr("LlamaForCausalLM"),
						Quantization:      ptrToModelQuant("fp8"),
					},
				},
				ModelSizeRange: &v1beta1.ModelSizeRangeSpec{
					Min: strPtr("1B"),
					Max: strPtr("13B"),
				},
			},
			runtimeName: "test-runtime",
			expectError: false,
		},
		{
			name: "model size at maximum boundary",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "safetensors",
					Version: strPtr("1.0.0"),
				},
				ModelArchitecture:  strPtr("LlamaForCausalLM"),
				Quantization:       ptrToModelQuant("fp8"),
				ModelParameterSize: strPtr("13B"),
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "safetensors",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "safetensors",
							Version: strPtr("1.0.0"),
						},
						ModelArchitecture: strPtr("LlamaForCausalLM"),
						Quantization:      ptrToModelQuant("fp8"),
					},
				},
				ModelSizeRange: &v1beta1.ModelSizeRangeSpec{
					Min: strPtr("1B"),
					Max: strPtr("13B"),
				},
			},
			runtimeName: "test-runtime",
			expectError: false,
		},
		{
			name: "diffusion pipeline match",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "diffusers",
					Version: strPtr("1.0.0"),
				},
				DiffusionPipeline: &v1beta1.DiffusionPipelineSpec{
					ClassName: strPtr("QwenImagePipeline"),
					Scheduler: &v1beta1.DiffusionComponentSpec{
						Library: "diffusers",
						Type:    "FlowMatchEulerDiscreteScheduler",
					},
				},
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "diffusers",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "diffusers",
							Version: strPtr("1.0.0"),
						},
						DiffusionPipeline: &v1beta1.DiffusionPipelineSpec{
							ClassName: strPtr("QwenImagePipeline"),
							Scheduler: &v1beta1.DiffusionComponentSpec{
								Library: "diffusers",
								Type:    "FlowMatchEulerDiscreteScheduler",
							},
						},
					},
				},
			},
			runtimeName: "diffusion-runtime",
			expectError: false,
		},
		{
			name: "diffusion pipeline runtime wildcard requirements",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "diffusers",
					Version: strPtr("1.0.0"),
				},
				DiffusionPipeline: &v1beta1.DiffusionPipelineSpec{
					ClassName: strPtr("QwenImagePipeline"),
					Scheduler: &v1beta1.DiffusionComponentSpec{
						Library: "diffusers",
						Type:    "FlowMatchEulerDiscreteScheduler",
					},
				},
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "diffusers",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "diffusers",
							Version: strPtr("1.0.0"),
						},
						DiffusionPipeline: &v1beta1.DiffusionPipelineSpec{
							Scheduler: &v1beta1.DiffusionComponentSpec{
								Library: "diffusers",
							},
						},
					},
				},
			},
			runtimeName: "diffusion-runtime",
			expectError: false,
		},
		{
			name: "diffusion pipeline runtime with no requirements",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "diffusers",
					Version: strPtr("1.0.0"),
				},
				DiffusionPipeline: &v1beta1.DiffusionPipelineSpec{
					ClassName: strPtr("QwenImagePipeline"),
					Scheduler: &v1beta1.DiffusionComponentSpec{
						Library: "diffusers",
						Type:    "FlowMatchEulerDiscreteScheduler",
					},
				},
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "diffusers",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "diffusers",
							Version: strPtr("1.0.0"),
						},
						DiffusionPipeline: &v1beta1.DiffusionPipelineSpec{},
					},
				},
			},
			runtimeName: "diffusion-runtime",
			expectError: false,
		},
		{
			name: "diffusion pipeline mismatch",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "diffusers",
					Version: strPtr("1.0.0"),
				},
				DiffusionPipeline: &v1beta1.DiffusionPipelineSpec{
					ClassName: strPtr("QwenImagePipeline"),
					Scheduler: &v1beta1.DiffusionComponentSpec{
						Library: "diffusers",
						Type:    "FlowMatchEulerDiscreteScheduler",
					},
				},
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						Name: "diffusers",
						ModelFormat: &v1beta1.ModelFormat{
							Name:    "diffusers",
							Version: strPtr("1.0.0"),
						},
						DiffusionPipeline: &v1beta1.DiffusionPipelineSpec{
							ClassName: strPtr("StableDiffusionPipeline"),
							Scheduler: &v1beta1.DiffusionComponentSpec{
								Library: "diffusers",
								Type:    "DPMSolverMultistepScheduler",
							},
						},
					},
				},
			},
			runtimeName:   "diffusion-runtime",
			expectError:   true,
			errorContains: "pipeline class mismatch",
		},
		{
			name: "empty supported formats",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name: "pytorch",
				},
			},
			srSpec: &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{},
			},
			runtimeName:   "test-runtime",
			expectError:   true,
			errorContains: "model format 'mt:pytorch' not in supported formats",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			matcher := NewDefaultRuntimeMatcher(NewConfig(nil))
			isvc := &v1beta1.InferenceService{}
			report, err := matcher.GetCompatibilityDetails(tt.srSpec, tt.baseModel, isvc, tt.runtimeName)

			assert.NoError(t, err)

			if tt.expectError {
				assert.False(t, report.IsCompatible)
				if tt.errorContains != "" {
					assert.NotEmpty(t, report.IncompatibilityReasons)
					found := false
					for _, reason := range report.IncompatibilityReasons {
						if assert.Contains(t, reason, tt.errorContains) {
							found = true
							break
						}
					}
					assert.True(t, found, "Expected error message not found in reasons: %v", report.IncompatibilityReasons)
				}
			} else {
				assert.True(t, report.IsCompatible)
				assert.Empty(t, report.IncompatibilityReasons)
			}
		})
	}
}

func TestCompareSupportedModelFormats(t *testing.T) {
	ptrToString := ptr[string]
	ptrToModelQuant := quantPtr
	ptrToRuntimeOp := opPtr

	tests := []struct {
		name            string
		baseModel       *v1beta1.BaseModelSpec
		supportedFormat v1beta1.SupportedModelFormat
		expected        bool
	}{
		{
			name: "matching model format names",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptrToString("1.0.0"),
				},
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name: "test-format",
				ModelFormat: &v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptrToString("1.0.0"),
				},
			},
			expected: true,
		},
		{
			name: "non-matching model format names",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptrToString("1.0.0"),
				},
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name: "test-format",
				ModelFormat: &v1beta1.ModelFormat{
					Name:    "PyTorch",
					Version: ptrToString("1.0.0"),
				},
			},
			expected: false,
		},
		{
			name: "matching quantization",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptrToString("1.0.0"),
				},
				Quantization: ptrToModelQuant("int8"),
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name: "test-format",
				ModelFormat: &v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptrToString("1.0.0"),
				},
				Quantization: ptrToModelQuant("int8"),
			},
			expected: true,
		},
		{
			name: "non-matching quantization",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptrToString("1.0.0"),
				},
				Quantization: ptrToModelQuant("int8"),
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name: "test-format",
				ModelFormat: &v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptrToString("1.0.0"),
				},
				Quantization: ptr(v1beta1.ModelQuantization("fp16")),
			},
			expected: false,
		},
		{
			name: "equal version comparison",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptrToString("1.8.0"),
				},
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name:        "test-format",
				ModelFormat: &v1beta1.ModelFormat{Name: "ONNX", Version: ptrToString("1.8.0"), Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpEqual))},
			},
			expected: true,
		},
		{
			name: "equal version comparison - not equal",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptrToString("1.8.0"),
				},
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name:        "test-format",
				ModelFormat: &v1beta1.ModelFormat{Name: "ONNX", Version: ptrToString("1.9.0"), Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpEqual))},
			},
			expected: false,
		},
		{
			name: "greater than version comparison - true",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptr("1.7.0"),
				},
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name:        "test-format",
				ModelFormat: &v1beta1.ModelFormat{Name: "ONNX", Version: ptrToString("1.8.0"), Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan))},
			},
			expected: true,
		},
		{
			name: "greater than version comparison - false",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptr("1.7.0"),
				},
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name:        "test-format",
				ModelFormat: &v1beta1.ModelFormat{Name: "ONNX", Version: ptrToString("1.7.0"), Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan))},
			},
			expected: false,
		},
		{
			name: "unofficial version comparison - forces equality",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptr("1.8.0-dev"),
				},
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name:        "test-format",
				ModelFormat: &v1beta1.ModelFormat{Name: "ONNX", Version: ptrToString("1.8.0-dev"), Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan))},
			},
			expected: true,
		},
		{
			name: "unofficial version comparison - not equal",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptr("1.8.0-dev"),
				},
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name:        "test-format",
				ModelFormat: &v1beta1.ModelFormat{Name: "ONNX", Version: ptrToString("1.8.0-alpha"), Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan))},
			},
			expected: false,
		},
		{
			name: "framework comparison - matching",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptrToString("1.0.0"),
				},
				ModelFramework: &v1beta1.ModelFrameworkSpec{
					Name:    "ONNXRuntime",
					Version: ptrToString("1.10.0"),
				},
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name:           "test-format",
				ModelFormat:    &v1beta1.ModelFormat{Name: "ONNX", Version: ptrToString("1.0.0"), Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpEqual))},
				ModelFramework: &v1beta1.ModelFrameworkSpec{Name: "ONNXRuntime", Version: ptr("1.10.0"), Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpEqual))},
			},
			expected: true,
		},
		{
			name: "framework comparison - non-matching name",
			baseModel: &v1beta1.BaseModelSpec{
				ModelFormat: v1beta1.ModelFormat{
					Name:    "ONNX",
					Version: ptrToString("1.0.0"),
				},
				ModelFramework: &v1beta1.ModelFrameworkSpec{
					Name:    "ONNXRuntime",
					Version: ptrToString("1.10.0"),
				},
			},
			supportedFormat: v1beta1.SupportedModelFormat{
				Name:           "test-format",
				ModelFormat:    &v1beta1.ModelFormat{Name: "ONNX", Version: ptrToString("1.0.0")},
				ModelFramework: &v1beta1.ModelFrameworkSpec{Name: "PyTorch", Version: ptr("1.10.0")},
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			matcher := NewDefaultRuntimeMatcher(NewConfig(nil)).(*DefaultRuntimeMatcher)
			result := matcher.compareSupportedModelFormats(tt.baseModel, tt.supportedFormat)
			assert.Equal(t, tt.expected, result, "Test case: %s", tt.name)
		})
	}
}

func TestGetCompatibilityDetails(t *testing.T) {
	matcher := NewDefaultRuntimeMatcher(NewConfig(nil))

	t.Run("disabled runtime", func(t *testing.T) {
		runtime := &v1beta1.ServingRuntimeSpec{
			Disabled: ptr(true),
		}
		baseModel := &v1beta1.BaseModelSpec{
			ModelFormat: v1beta1.ModelFormat{Name: "pytorch"},
		}

		isvc := &v1beta1.InferenceService{}
		report, err := matcher.GetCompatibilityDetails(runtime, baseModel, isvc, "test-runtime")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		assert.Contains(t, report.IncompatibilityReasons, "runtime is disabled")
	})

	t.Run("no auto-select enabled", func(t *testing.T) {
		runtime := &v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat: &v1beta1.ModelFormat{
						Name:   "pytorch",
						Weight: 10,
					},
					AutoSelect: ptr(false),
				},
			},
		}
		baseModel := &v1beta1.BaseModelSpec{
			ModelFormat: v1beta1.ModelFormat{Name: "pytorch"},
		}

		isvc := &v1beta1.InferenceService{}
		report, err := matcher.GetCompatibilityDetails(runtime, baseModel, isvc, "test-runtime")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible) // Runtime is compatible, just not auto-selectable
		assert.Empty(t, report.IncompatibilityReasons)
		score, err := NewDefaultRuntimeScorer(NewConfig(nil)).CalculateScore(runtime, baseModel)
		assert.NoError(t, err)
		assert.Zero(t, score, "a runtime with no auto-select format scores nothing")
	})

	t.Run("model size warning", func(t *testing.T) {
		runtime := &v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat: &v1beta1.ModelFormat{
						Name:   "pytorch",
						Weight: 10,
					},
					AutoSelect: ptr(true),
				},
			},
			ModelSizeRange: &v1beta1.ModelSizeRangeSpec{
				Min: ptr("1B"),
				Max: ptr("10B"),
			},
		}
		baseModel := &v1beta1.BaseModelSpec{
			ModelFormat: v1beta1.ModelFormat{Name: "pytorch"},
			// No ModelParameterSize specified
		}

		isvc := &v1beta1.InferenceService{}
		report, err := matcher.GetCompatibilityDetails(runtime, baseModel, isvc, "test-runtime")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
		assert.Empty(t, report.IncompatibilityReasons, "a model without a size fits every size range")
	})
}

func TestGetCompatibilityDetailsRequiresModelCacheProviderForShardedModels(t *testing.T) {
	config := NewConfig(nil)
	config.ModelCacheProvider = string(v1beta1.DragonFly)
	matcher := NewDefaultRuntimeMatcher(config)
	distribution := v1beta1.DistributionSharded

	baseModel := &v1beta1.BaseModelSpec{
		Distribution: &distribution,
		ModelFormat:  v1beta1.ModelFormat{Name: "safetensors"},
	}
	isvc := &v1beta1.InferenceService{}

	t.Run("rejects runtime format without cache provider", func(t *testing.T) {
		runtime := &v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat: &v1beta1.ModelFormat{Name: "safetensors"},
					AutoSelect:  ptr(true),
				},
			},
		}

		report, err := matcher.GetCompatibilityDetails(runtime, baseModel, isvc, "runtime")

		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		assert.NotEmpty(t, report.IncompatibilityReasons)
		assert.Contains(t, report.IncompatibilityReasons[0], string(v1beta1.DragonFly))
	})

	t.Run("accepts runtime format with configured cache provider", func(t *testing.T) {
		runtime := &v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat:         &v1beta1.ModelFormat{Name: "safetensors"},
					ModelCacheProviders: []v1beta1.ModelCacheProvider{v1beta1.DragonFly},
					AutoSelect:          ptr(true),
				},
			},
		}

		report, err := matcher.GetCompatibilityDetails(runtime, baseModel, isvc, "runtime")

		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
		assert.Empty(t, report.IncompatibilityReasons)
	})

	t.Run("rejects cache-capable runtime when no provider is configured", func(t *testing.T) {
		matcher := NewDefaultRuntimeMatcher(NewConfig(nil))
		runtime := &v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat:         &v1beta1.ModelFormat{Name: "safetensors"},
					ModelCacheProviders: []v1beta1.ModelCacheProvider{v1beta1.DragonFly},
					AutoSelect:          ptr(true),
				},
			},
		}

		report, err := matcher.GetCompatibilityDetails(runtime, baseModel, isvc, "runtime")

		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		assert.NotEmpty(t, report.IncompatibilityReasons)
		assert.Contains(t, report.IncompatibilityReasons[0], "no model cache provider is configured")
	})
}

func TestMatcherPicksRuntimeByModelSize(t *testing.T) {
	matcher := NewDefaultRuntimeMatcher(NewConfig(nil))
	isvc := &v1beta1.InferenceService{}

	model := &v1beta1.BaseModelSpec{
		ModelFormat:        v1beta1.ModelFormat{Name: "diffusers"},
		ModelParameterSize: ptr("7B"),
	}

	smallRuntime := &v1beta1.ServingRuntimeSpec{
		SupportedModelFormats: []v1beta1.SupportedModelFormat{
			{
				ModelFormat: &v1beta1.ModelFormat{Name: "diffusers"},
				AutoSelect:  ptr(true),
			},
		},
		ModelSizeRange: &v1beta1.ModelSizeRangeSpec{
			Min: ptr("1B"),
			Max: ptr("5B"),
		},
	}

	midRuntime := &v1beta1.ServingRuntimeSpec{
		SupportedModelFormats: []v1beta1.SupportedModelFormat{
			{
				ModelFormat: &v1beta1.ModelFormat{Name: "diffusers"},
				AutoSelect:  ptr(true),
			},
		},
		ModelSizeRange: &v1beta1.ModelSizeRangeSpec{
			Min: ptr("6B"),
			Max: ptr("13B"),
		},
	}

	smallReport, err := matcher.GetCompatibilityDetails(smallRuntime, model, isvc, "small-runtime")
	assert.NoError(t, err)
	assert.False(t, smallReport.IsCompatible)
	assert.NotEmpty(t, smallReport.IncompatibilityReasons)
	assert.Contains(t, smallReport.IncompatibilityReasons[0], "is outside supported range")

	midReport, err := matcher.GetCompatibilityDetails(midRuntime, model, isvc, "mid-runtime")
	assert.NoError(t, err)
	assert.True(t, midReport.IsCompatible)
	assert.Empty(t, midReport.IncompatibilityReasons)

	selected := ""
	if smallReport.IsCompatible {
		selected = "small-runtime"
	} else if midReport.IsCompatible {
		selected = "mid-runtime"
	}

	assert.Equal(t, "mid-runtime", selected)
}

func TestGetCompatibilityDetails_AcceleratorClasses(t *testing.T) {
	matcher := NewDefaultRuntimeMatcher(NewConfig(nil))

	mkRuntime := func(classes []string) *v1beta1.ServingRuntimeSpec {
		return &v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat: &v1beta1.ModelFormat{
						Name:   "pytorch",
						Weight: 10,
					},
					AutoSelect: ptr(true),
				},
			},
			AcceleratorRequirements: &v1beta1.AcceleratorRequirements{AcceleratorClasses: classes},
		}
	}

	baseModel := &v1beta1.BaseModelSpec{
		ModelFormat: v1beta1.ModelFormat{Name: "pytorch"},
	}

	t.Run("isvc selector matches class", func(t *testing.T) {
		rt := mkRuntime([]string{"nvidia-a100", "nvidia-tesla-t4"})
		cls := "nvidia-a100"
		isvc := &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{AcceleratorSelector: &v1beta1.AcceleratorSelector{AcceleratorClass: &cls}}}

		report, err := matcher.GetCompatibilityDetails(rt, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
	})

	t.Run("isvc selector mismatches class", func(t *testing.T) {
		rt := mkRuntime([]string{"nvidia-a100", "nvidia-tesla-t4"})
		cls := "H100"
		isvc := &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{AcceleratorSelector: &v1beta1.AcceleratorSelector{AcceleratorClass: &cls}}}

		report, err := matcher.GetCompatibilityDetails(rt, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		assert.NotEmpty(t, report.IncompatibilityReasons)
		found := false
		for _, r := range report.IncompatibilityReasons {
			if strings.Contains(r, "required accelerator class") {
				found = true
				break
			}
		}
		assert.True(t, found)
	})

	t.Run("engine override matches class", func(t *testing.T) {
		rt := mkRuntime([]string{"H100"})
		cls := "H100"
		isvc := &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{AcceleratorOverride: &v1beta1.AcceleratorSelector{AcceleratorClass: &cls}}}}

		report, err := matcher.GetCompatibilityDetails(rt, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
	})

	t.Run("decoder override mismatches class", func(t *testing.T) {
		rt := mkRuntime([]string{"nvidia-a100"})
		cls := "H100"
		isvc := &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{Decoder: &v1beta1.DecoderSpec{AcceleratorOverride: &v1beta1.AcceleratorSelector{AcceleratorClass: &cls}}}}

		report, err := matcher.GetCompatibilityDetails(rt, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
	})

	t.Run("no accelerator classes in runtime => compatible", func(t *testing.T) {
		rt := mkRuntime([]string{}) // empty means no restriction
		isvc := &v1beta1.InferenceService{}
		report, err := matcher.GetCompatibilityDetails(rt, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
	})
}

func TestServiceRefusal_DisabledAndAcceleratorErrors(t *testing.T) {
	matcher := NewDefaultRuntimeMatcher(NewConfig(nil))

	baseModel := &v1beta1.BaseModelSpec{ModelFormat: v1beta1.ModelFormat{Name: "pytorch"}}
	isvc := &v1beta1.InferenceService{}

	t.Run("disabled runtime returns error", func(t *testing.T) {
		rt := &v1beta1.ServingRuntimeSpec{Disabled: ptr(true)}
		report, err := matcher.GetCompatibilityDetails(rt, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		refusal := report.serviceRefusal("rt", baseModel)
		assert.Error(t, refusal)
		var disabled *RuntimeDisabledError
		assert.ErrorAs(t, refusal, &disabled)
	})

	t.Run("accelerator mismatch returns compatibility error", func(t *testing.T) {
		rt := &v1beta1.ServingRuntimeSpec{
			SupportedModelFormats:   []v1beta1.SupportedModelFormat{{ModelFormat: &v1beta1.ModelFormat{Name: "pytorch"}}},
			AcceleratorRequirements: &v1beta1.AcceleratorRequirements{AcceleratorClasses: []string{"A100"}},
		}
		cls := "H100"
		isvc := &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{AcceleratorSelector: &v1beta1.AcceleratorSelector{AcceleratorClass: &cls}}}

		report, err := matcher.GetCompatibilityDetails(rt, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		refusal := report.serviceRefusal("rt", baseModel)
		assert.Error(t, refusal)
		assert.True(t, IsRuntimeCompatibilityError(refusal))
	})

	t.Run("size mismatch does not return error, only false", func(t *testing.T) {
		rt := &v1beta1.ServingRuntimeSpec{
			SupportedModelFormats:   []v1beta1.SupportedModelFormat{{ModelFormat: &v1beta1.ModelFormat{Name: "pytorch"}}},
			ModelSizeRange:          &v1beta1.ModelSizeRangeSpec{Min: ptr("1B"), Max: ptr("2B")},
			AcceleratorRequirements: &v1beta1.AcceleratorRequirements{},
		}
		model := &v1beta1.BaseModelSpec{ModelFormat: v1beta1.ModelFormat{Name: "pytorch"}, ModelParameterSize: ptr("70B")}
		report, err := matcher.GetCompatibilityDetails(rt, model, isvc, "rt")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		assert.NoError(t, report.serviceRefusal("rt", model))
	})
}

// TestFormatAndFrameworkVersionsMatchByOneRule drives validation.VersionsMatch, the one rule
// behind versionsMatch, through the rule itself and through the wrapper as the format and the
// framework entries call it, so every row reads the same on all three.
func TestFormatAndFrameworkVersionsMatchByOneRule(t *testing.T) {
	tests := []struct {
		name             string
		supportedVersion string
		modelVersion     string
		operator         *v1beta1.RuntimeSelectorOperator
		expected         bool
	}{
		{name: "Equal versions with Equal operator", supportedVersion: "1.0.0", modelVersion: "1.0.0", operator: opPtr(string(v1beta1.RuntimeSelectorOpEqual)), expected: true},
		{name: "Equal versions with GreaterThan operator", supportedVersion: "1.0.0", modelVersion: "1.0.0", operator: opPtr(string(v1beta1.RuntimeSelectorOpGreaterThan)), expected: false},
		{name: "GreaterThan - supported version is greater", supportedVersion: "1.8.0", modelVersion: "1.7.0", operator: opPtr(string(v1beta1.RuntimeSelectorOpGreaterThan)), expected: true},
		{name: "GreaterThan - supported version is not greater", supportedVersion: "1.7.0", modelVersion: "1.8.0", operator: opPtr(string(v1beta1.RuntimeSelectorOpGreaterThan)), expected: false},
		{name: "GreaterThanOrEqual - equal versions", supportedVersion: "1.8.0", modelVersion: "1.8.0", operator: opPtr(string(v1beta1.RuntimeSelectorOpGreaterThanOrEqual)), expected: true},
		{name: "GreaterThanOrEqual - supported version is greater", supportedVersion: "1.9.0", modelVersion: "1.8.0", operator: opPtr(string(v1beta1.RuntimeSelectorOpGreaterThanOrEqual)), expected: true},
		{name: "GreaterThanOrEqual - supported version is less", supportedVersion: "1.7.0", modelVersion: "1.8.0", operator: opPtr(string(v1beta1.RuntimeSelectorOpGreaterThanOrEqual)), expected: false},
		{name: "Unofficial version forces equality check", supportedVersion: "1.8.0-dev", modelVersion: "1.8.0-dev", operator: opPtr(string(v1beta1.RuntimeSelectorOpGreaterThan)), expected: true},
		{name: "Unofficial version not equal", supportedVersion: "1.8.0-dev", modelVersion: "1.8.0-alpha", operator: opPtr(string(v1beta1.RuntimeSelectorOpGreaterThan)), expected: false},
		{name: "Equal versions with precision 1 and nil operator", supportedVersion: "1", modelVersion: "1", expected: true},
		{name: "Precision mismatch", supportedVersion: "1.0", modelVersion: "1.0.0", operator: opPtr(string(v1beta1.RuntimeSelectorOpGreaterThan)), expected: false},
		{name: "Major prefix mismatch", supportedVersion: "v1.0.0", modelVersion: "1.0.0", operator: opPtr(string(v1beta1.RuntimeSelectorOpGreaterThan)), expected: false},
		{name: "Nil operator defaults to Equal", supportedVersion: "v2.0.0", modelVersion: "v2.0.0", expected: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotRaw := validation.VersionsMatch(tt.modelVersion, tt.supportedVersion, tt.operator)
			format := fmtVersion(tt.supportedVersion, tt.operator)
			gotFormat := versionsMatch(ptr(tt.modelVersion), format.Version, format.Operator)
			framework := fwVersion(tt.supportedVersion, tt.operator)
			gotFramework := versionsMatch(ptr(tt.modelVersion), framework.Version, framework.Operator)
			assert.Equal(t, tt.expected, gotRaw, "validation.VersionsMatch")
			assert.Equal(t, tt.expected, gotFormat, "versionsMatch for the format")
			assert.Equal(t, tt.expected, gotFramework, "versionsMatch for the framework")
		})
	}
}

func TestGetFormatMismatchReason(t *testing.T) {
	matcher := NewDefaultRuntimeMatcher(NewConfig(nil)).(*DefaultRuntimeMatcher)

	t.Run("architecture mismatch", func(t *testing.T) {
		model := &v1beta1.BaseModelSpec{
			ModelFormat:       v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			ModelArchitecture: ptr("LlamaForCausalLM"),
		}
		format := v1beta1.SupportedModelFormat{
			ModelFormat:       &v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			ModelArchitecture: ptr("MistralForCausalLM"),
		}
		reason := matcher.getFormatMismatchReason(model, format)
		assert.Contains(t, reason, "architecture mismatch")
		assert.Contains(t, reason, "LlamaForCausalLM")
		assert.Contains(t, reason, "MistralForCausalLM")
	})

	t.Run("model has architecture but runtime does not", func(t *testing.T) {
		model := &v1beta1.BaseModelSpec{
			ModelFormat:       v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			ModelArchitecture: ptr("LlamaForCausalLM"),
		}
		format := v1beta1.SupportedModelFormat{
			ModelFormat:       &v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			ModelArchitecture: nil,
		}
		reason := matcher.getFormatMismatchReason(model, format)
		assert.Contains(t, reason, "model has architecture LlamaForCausalLM but runtime has no architecture requirement")
	})

	t.Run("quantization mismatch", func(t *testing.T) {
		model := &v1beta1.BaseModelSpec{
			ModelFormat:  v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			Quantization: ptr(v1beta1.ModelQuantization("fp8")),
		}
		format := v1beta1.SupportedModelFormat{
			ModelFormat:  &v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			Quantization: ptr(v1beta1.ModelQuantization("int4")),
		}
		reason := matcher.getFormatMismatchReason(model, format)
		assert.Contains(t, reason, "quantization mismatch")
	})

	t.Run("format name mismatch", func(t *testing.T) {
		model := &v1beta1.BaseModelSpec{
			ModelFormat: v1beta1.ModelFormat{Name: "pytorch", Version: ptr("1.0.0")},
		}
		format := v1beta1.SupportedModelFormat{
			ModelFormat: &v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
		}
		reason := matcher.getFormatMismatchReason(model, format)
		assert.Contains(t, reason, "format name mismatch")
	})

	t.Run("framework mismatch", func(t *testing.T) {
		model := &v1beta1.BaseModelSpec{
			ModelFormat:    v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			ModelFramework: &v1beta1.ModelFrameworkSpec{Name: "transformers", Version: ptr("4.0.0")},
		}
		format := v1beta1.SupportedModelFormat{
			ModelFormat:    &v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			ModelFramework: &v1beta1.ModelFrameworkSpec{Name: "pytorch", Version: ptr("2.0.0")},
		}
		reason := matcher.getFormatMismatchReason(model, format)
		assert.Contains(t, reason, "framework name mismatch")
	})

	t.Run("model has framework but runtime does not", func(t *testing.T) {
		model := &v1beta1.BaseModelSpec{
			ModelFormat:    v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			ModelFramework: &v1beta1.ModelFrameworkSpec{Name: "transformers", Version: ptr("4.0.0")},
		}
		format := v1beta1.SupportedModelFormat{
			ModelFormat:    &v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			ModelFramework: nil,
		}
		reason := matcher.getFormatMismatchReason(model, format)
		assert.Contains(t, reason, "model has framework transformers but runtime has no framework requirement")
	})

	t.Run("multiple mismatches combined", func(t *testing.T) {
		model := &v1beta1.BaseModelSpec{
			ModelFormat:       v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			ModelArchitecture: ptr("LlamaForCausalLM"),
			Quantization:      ptr(v1beta1.ModelQuantization("fp8")),
		}
		format := v1beta1.SupportedModelFormat{
			ModelFormat:       &v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			ModelArchitecture: ptr("MistralForCausalLM"),
			Quantization:      ptr(v1beta1.ModelQuantization("int4")),
		}
		reason := matcher.getFormatMismatchReason(model, format)
		assert.Contains(t, reason, "architecture mismatch")
		assert.Contains(t, reason, "quantization mismatch")
	})
}

// TestModelSizeRangePartialBounds pins partial ModelSizeRange handling: a
// ServingRuntime may set only Min or only Max (both are *string and
// +optional in the CRD). A missing Min must behave as "no lower bound" and
// a missing Max as "no upper bound" — never a panic. Each row is driven
// through all three call sites that read both pointers:
// GetCompatibilityDetails, the size check (via IsCompatible), and
// calculateSizeScore (via CompareRuntimes).
func TestModelSizeRangePartialBounds(t *testing.T) {
	tests := []struct {
		name      string
		sizeRange *v1beta1.ModelSizeRangeSpec
		modelSize string
		// want reports whether the model size should be considered in range
		// (compatible) for the given runtime size range.
		want bool
	}{
		{
			name:      "only Min set, model above min",
			sizeRange: &v1beta1.ModelSizeRangeSpec{Min: ptr("1B")},
			modelSize: "7B",
			want:      true,
		},
		{
			name:      "only Min set, model below min",
			sizeRange: &v1beta1.ModelSizeRangeSpec{Min: ptr("10B")},
			modelSize: "7B",
			want:      false,
		},
		{
			name:      "only Min set, model at min boundary",
			sizeRange: &v1beta1.ModelSizeRangeSpec{Min: ptr("7B")},
			modelSize: "7B",
			want:      true,
		},
		{
			name:      "only Max set, model below max",
			sizeRange: &v1beta1.ModelSizeRangeSpec{Max: ptr("13B")},
			modelSize: "7B",
			want:      true,
		},
		{
			name:      "only Max set, model above max",
			sizeRange: &v1beta1.ModelSizeRangeSpec{Max: ptr("3B")},
			modelSize: "7B",
			want:      false,
		},
		{
			name:      "only Max set, model at max boundary",
			sizeRange: &v1beta1.ModelSizeRangeSpec{Max: ptr("7B")},
			modelSize: "7B",
			want:      true,
		},
		{
			name:      "both bounds set, model in range",
			sizeRange: &v1beta1.ModelSizeRangeSpec{Min: ptr("1B"), Max: ptr("13B")},
			modelSize: "7B",
			want:      true,
		},
		{
			name:      "both bounds set, model out of range",
			sizeRange: &v1beta1.ModelSizeRangeSpec{Min: ptr("1B"), Max: ptr("5B")},
			modelSize: "7B",
			want:      false,
		},
		{
			name:      "neither bound set, always in range",
			sizeRange: &v1beta1.ModelSizeRangeSpec{},
			modelSize: "7B",
			want:      true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			matcher := NewDefaultRuntimeMatcher(NewConfig(nil))
			scorer := NewDefaultRuntimeScorer(NewConfig(nil))
			isvc := &v1beta1.InferenceService{}

			model := &v1beta1.BaseModelSpec{
				ModelFormat:        v1beta1.ModelFormat{Name: "pytorch"},
				ModelParameterSize: ptr(tt.modelSize),
			}
			runtime := &v1beta1.ServingRuntimeSpec{
				SupportedModelFormats: []v1beta1.SupportedModelFormat{
					{
						ModelFormat: &v1beta1.ModelFormat{Name: "pytorch"},
						AutoSelect:  ptr(true),
					},
				},
				ModelSizeRange: tt.sizeRange,
			}

			// Site 1: GetCompatibilityDetails (matcher.go ~80-81).
			assert.NotPanics(t, func() {
				report, err := matcher.GetCompatibilityDetails(runtime, model, isvc, "rt")
				assert.NoError(t, err)
				assert.Equal(t, tt.want, report.IsCompatible, "GetCompatibilityDetails IsCompatible")
				assert.Equal(t, tt.want, len(report.IncompatibilityReasons) == 0, "GetCompatibilityDetails reasons")
			})

			// Site 2: calculateSizeScore, reached through CompareRuntimes
			// (scorer.go ~155-156). The actual ordering is irrelevant here;
			// we only need it not to panic on a partial range.
			assert.NotPanics(t, func() {
				rm := RuntimeMatch{
					Name: "rt", Spec: runtime, Score: 10,
				}
				other := RuntimeMatch{
					Name: "other",
					Spec: &v1beta1.ServingRuntimeSpec{
						ModelSizeRange: &v1beta1.ModelSizeRangeSpec{Min: ptr("1B"), Max: ptr("13B")},
					},
					Score: 10,
				}
				scorer.CompareRuntimes(rm, other, model)
			})
		})
	}
}

// TestCalculateSizeScorePartialBounds checks the size-distance metric directly
// for partial ranges: an unset bound contributes no distance.
func TestCalculateSizeScorePartialBounds(t *testing.T) {
	scorer := NewDefaultRuntimeScorer(NewConfig(nil)).(*DefaultRuntimeScorer)
	model := &v1beta1.BaseModelSpec{
		ModelFormat:        v1beta1.ModelFormat{Name: "pytorch"},
		ModelParameterSize: ptr("7B"),
	}

	tests := []struct {
		name      string
		sizeRange *v1beta1.ModelSizeRangeSpec
		want      float64
	}{
		{
			name:      "only Min set",
			sizeRange: &v1beta1.ModelSizeRangeSpec{Min: ptr("1B")},
			want:      6e9, // |1B - 7B|
		},
		{
			name:      "only Max set",
			sizeRange: &v1beta1.ModelSizeRangeSpec{Max: ptr("13B")},
			want:      6e9, // |13B - 7B|
		},
		{
			name:      "both bounds set",
			sizeRange: &v1beta1.ModelSizeRangeSpec{Min: ptr("1B"), Max: ptr("13B")},
			want:      12e9, // |1B - 7B| + |13B - 7B|
		},
		{
			name:      "neither bound set",
			sizeRange: &v1beta1.ModelSizeRangeSpec{},
			want:      0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rm := RuntimeMatch{
				Name: "rt",
				Spec: &v1beta1.ServingRuntimeSpec{ModelSizeRange: tt.sizeRange},
			}
			var got float64
			assert.NotPanics(t, func() {
				got = scorer.calculateSizeScore(rm, model)
			})
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestGetCompatibilityDetails_DetailedFormatMismatch(t *testing.T) {
	matcher := NewDefaultRuntimeMatcher(NewConfig(nil))

	t.Run("architecture mismatch provides detailed reason", func(t *testing.T) {
		runtime := &v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat:       &v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
					ModelArchitecture: ptr("MistralForCausalLM"),
				},
			},
		}
		model := &v1beta1.BaseModelSpec{
			ModelFormat:       v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
			ModelArchitecture: ptr("LlamaForCausalLM"),
		}

		isvc := &v1beta1.InferenceService{}
		report, err := matcher.GetCompatibilityDetails(runtime, model, isvc, "test-runtime")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		assert.NotEmpty(t, report.IncompatibilityReasons)
		assert.Contains(t, report.IncompatibilityReasons[0], "architecture mismatch")
		assert.Contains(t, report.IncompatibilityReasons[0], "LlamaForCausalLM")
		assert.Contains(t, report.IncompatibilityReasons[0], "MistralForCausalLM")
	})

	t.Run("empty supported formats provides clear reason", func(t *testing.T) {
		runtime := &v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{},
		}
		model := &v1beta1.BaseModelSpec{
			ModelFormat: v1beta1.ModelFormat{Name: "safetensors", Version: ptr("1.0.0")},
		}

		isvc := &v1beta1.InferenceService{}
		report, err := matcher.GetCompatibilityDetails(runtime, model, isvc, "test-runtime")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		assert.NotEmpty(t, report.IncompatibilityReasons)
		assert.Contains(t, report.IncompatibilityReasons[0], "no supported formats defined")
	})
}

func TestGetCompatibilityDetails_DeploymentMode(t *testing.T) {
	matcher := NewDefaultRuntimeMatcher(NewConfig(nil))
	boolPtr := ptr[bool]

	baseModel := &v1beta1.BaseModelSpec{
		ModelFormat: v1beta1.ModelFormat{Name: "pytorch"},
	}

	makeRuntime := func(engine *v1beta1.EngineSpec, decoder *v1beta1.DecoderSpec) *v1beta1.ServingRuntimeSpec {
		return &v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					ModelFormat: &v1beta1.ModelFormat{
						Name:   "pytorch",
						Weight: 10,
					},
					AutoSelect: boolPtr(true),
				},
			},
			EngineConfig:  engine,
			DecoderConfig: decoder,
		}
	}

	engineWithDeploymentMode := func(deploymentMode constants.DeploymentModeType) *v1beta1.EngineSpec {
		return &v1beta1.EngineSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
				Annotations: map[string]string{
					constants.DeploymentMode: string(deploymentMode),
				},
			},
		}
	}
	decoderWithDeploymentMode := func(deploymentMode constants.DeploymentModeType) *v1beta1.DecoderSpec {
		return &v1beta1.DecoderSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
				Annotations: map[string]string{
					constants.DeploymentMode: string(deploymentMode),
				},
			},
		}
	}
	isvcWithEngineDeploymentMode := func(deploymentMode string) *v1beta1.InferenceService {
		return &v1beta1.InferenceService{
			Spec: v1beta1.InferenceServiceSpec{
				Engine: &v1beta1.EngineSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
						Annotations: map[string]string{
							constants.DeploymentMode: deploymentMode,
						},
					},
				},
			},
		}
	}
	isvcWithDecoderDeploymentMode := func(deploymentMode string) *v1beta1.InferenceService {
		return &v1beta1.InferenceService{
			Spec: v1beta1.InferenceServiceSpec{
				Decoder: &v1beta1.DecoderSpec{
					ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
						Annotations: map[string]string{
							constants.DeploymentMode: deploymentMode,
						},
					},
				},
			},
		}
	}

	t.Run("metadata-level isvc deployment mode annotation is ignored", func(t *testing.T) {
		servingRuntime := makeRuntime(engineWithDeploymentMode(constants.RawDeployment), nil)
		isvc := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{
				Annotations: map[string]string{
					constants.DeploymentMode: string(constants.MultiNode),
				},
			},
		}

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
	})

	t.Run("empty isvc engine deployment mode is not used for filtering", func(t *testing.T) {
		servingRuntime := makeRuntime(engineWithDeploymentMode(constants.MultiNode), nil)

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvcWithEngineDeploymentMode(""), "rt")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
	})

	t.Run("isvc engine deployment mode matches runtime engine annotation", func(t *testing.T) {
		servingRuntime := makeRuntime(engineWithDeploymentMode(constants.MultiNode), nil)

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvcWithEngineDeploymentMode(string(constants.MultiNode)), "rt")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
	})

	t.Run("runtime engine without deployment mode annotation is not used for filtering", func(t *testing.T) {
		servingRuntime := makeRuntime(&v1beta1.EngineSpec{
			Leader: &v1beta1.LeaderSpec{},
			Worker: &v1beta1.WorkerSpec{Size: ptr(1)},
		}, nil)

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvcWithEngineDeploymentMode(string(constants.MultiNode)), "rt")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
	})

	t.Run("invalid isvc engine deployment mode is not used for filtering", func(t *testing.T) {
		servingRuntime := makeRuntime(engineWithDeploymentMode(constants.MultiNode), nil)

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvcWithEngineDeploymentMode("InvalidMode"), "rt")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
	})

	t.Run("isvc engine deployment mode rejects runtime engine with different deployment mode", func(t *testing.T) {
		servingRuntime := makeRuntime(engineWithDeploymentMode(constants.MultiNode), nil)

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvcWithEngineDeploymentMode(string(constants.RawDeployment)), "rt")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		assert.Contains(t, report.IncompatibilityReasons[0], "engine deployment mode")
	})

	t.Run("isvc decoder deployment mode matches runtime decoder annotation", func(t *testing.T) {
		servingRuntime := makeRuntime(nil, decoderWithDeploymentMode(constants.MultiNode))

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvcWithDecoderDeploymentMode(string(constants.MultiNode)), "rt")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
	})

	t.Run("isvc decoder deployment mode rejects runtime decoder with different deployment mode", func(t *testing.T) {
		servingRuntime := makeRuntime(nil, decoderWithDeploymentMode(constants.RawDeployment))

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvcWithDecoderDeploymentMode(string(constants.MultiNode)), "rt")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		assert.Contains(t, report.IncompatibilityReasons[0], "decoder deployment mode")
	})

	t.Run("runtime is rejected when decoder mismatches even if engine matches", func(t *testing.T) {
		servingRuntime := makeRuntime(engineWithDeploymentMode(constants.MultiNode), decoderWithDeploymentMode(constants.RawDeployment))
		isvc := &v1beta1.InferenceService{
			Spec: v1beta1.InferenceServiceSpec{
				Engine:  engineWithDeploymentMode(constants.MultiNode),
				Decoder: decoderWithDeploymentMode(constants.MultiNode),
			},
		}

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		assert.Contains(t, report.IncompatibilityReasons[0], "decoder deployment mode")
	})

	t.Run("typed spec.deploymentMode counts as an explicit engine declaration", func(t *testing.T) {
		servingRuntime := makeRuntime(engineWithDeploymentMode(constants.MultiNode), nil)
		mode := constants.RawDeployment
		isvc := &v1beta1.InferenceService{
			Spec: v1beta1.InferenceServiceSpec{DeploymentMode: &mode},
		}

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.False(t, report.IsCompatible)
		assert.Contains(t, report.IncompatibilityReasons[0], "engine deployment mode")
	})

	t.Run("per-component annotation overrides the typed spec field", func(t *testing.T) {
		servingRuntime := makeRuntime(engineWithDeploymentMode(constants.MultiNode), nil)
		mode := constants.RawDeployment
		isvc := isvcWithEngineDeploymentMode(string(constants.MultiNode))
		isvc.Spec.DeploymentMode = &mode

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
	})

	t.Run("typed spec field does not constrain an undeclared decoder", func(t *testing.T) {
		servingRuntime := makeRuntime(nil, decoderWithDeploymentMode(constants.MultiNode))
		mode := constants.RawDeployment
		isvc := &v1beta1.InferenceService{
			Spec: v1beta1.InferenceServiceSpec{DeploymentMode: &mode},
		}

		report, err := matcher.GetCompatibilityDetails(servingRuntime, baseModel, isvc, "rt")
		assert.NoError(t, err)
		assert.True(t, report.IsCompatible)
	})
}

func TestCompareModelFormatVersions(t *testing.T) {
	ptrToString := func(s string) *string { return &s }
	ptrToRuntimeOp := func(s string) *v1beta1.RuntimeSelectorOperator {
		op := v1beta1.RuntimeSelectorOperator(s)
		return &op
	}

	tests := []struct {
		name            string
		supportedFormat *v1beta1.ModelFormat
		modelFormat     *v1beta1.ModelFormat
		expected        bool
	}{
		{
			name: "Equal versions with Equal operator",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("1.0.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpEqual)),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1.0.0"),
			},
			expected: true,
		},
		{
			name: "Equal versions with GreaterThan operator",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("1.0.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1.0.0"),
			},
			expected: false,
		},
		{
			name: "GreaterThan - supported version is greater",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("1.8.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1.7.0"),
			},
			expected: true,
		},
		{
			name: "GreaterThan - supported version is not greater",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("1.7.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1.8.0"),
			},
			expected: false,
		},
		{
			name: "GreaterThanOrEqual - equal versions",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("1.8.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThanOrEqual)),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1.8.0"),
			},
			expected: true,
		},
		{
			name: "GreaterThanOrEqual - supported version is greater",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("1.9.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThanOrEqual)),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1.8.0"),
			},
			expected: true,
		},
		{
			name: "GreaterThanOrEqual - supported version is less",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("1.7.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThanOrEqual)),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1.8.0"),
			},
			expected: false,
		},
		{
			name: "Unofficial version forces equality check",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("1.8.0-dev"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1.8.0-dev"),
			},
			expected: true,
		},
		{
			name: "Unofficial version not equal",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("1.8.0-dev"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1.8.0-alpha"),
			},
			expected: false,
		},
		{
			name: "Equal versions with precision 1 and Equal operator",
			supportedFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1"),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1"),
			},
			expected: true,
		},
		{
			name: "Precision mismatch",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("1.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1.0.0"),
			},
			expected: false,
		},
		{
			name: "Major prefix mismatch",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("v1.0.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("1.0.0"),
			},
			expected: false,
		},
		{
			name: "Nil operator defaults to Equal",
			supportedFormat: &v1beta1.ModelFormat{
				Name:     "pytorch",
				Version:  ptrToString("v2.0.0"),
				Operator: nil,
			},
			modelFormat: &v1beta1.ModelFormat{
				Name:    "pytorch",
				Version: ptrToString("v2.0.0"),
			},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := versionsMatch(tt.modelFormat.Version, tt.supportedFormat.Version, tt.supportedFormat.Operator)
			assert.Equal(t, tt.expected, result, "Test case: %s", tt.name)
		})
	}
}

func TestCompareModelFrameworkVersions(t *testing.T) {
	ptrToString := func(s string) *string { return &s }
	ptrToRuntimeOp := func(s string) *v1beta1.RuntimeSelectorOperator {
		op := v1beta1.RuntimeSelectorOperator(s)
		return &op
	}

	tests := []struct {
		name               string
		supportedFramework *v1beta1.ModelFrameworkSpec
		modelFramework     *v1beta1.ModelFrameworkSpec
		expected           bool
	}{
		{
			name: "Equal versions with Equal operator",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("1.10.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpEqual)),
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "transformers",
				Version: ptrToString("1.10.0"),
			},
			expected: true,
		},
		{
			name: "Equal versions with GreaterThan operator",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("1.10.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "transformers",
				Version: ptrToString("1.10.0"),
			},
			expected: false,
		},
		{
			name: "GreaterThan - supported version is greater",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("1.15.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "transformers",
				Version: ptrToString("1.10.0"),
			},
			expected: true,
		},
		{
			name: "GreaterThan - supported version is not greater",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("1.10.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "transformers",
				Version: ptrToString("1.15.0"),
			},
			expected: false,
		},
		{
			name: "GreaterThanOrEqual - equal versions",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("1.10.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThanOrEqual)),
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "transformers",
				Version: ptrToString("1.10.0"),
			},
			expected: true,
		},
		{
			name: "GreaterThanOrEqual - supported version is greater",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("1.15.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThanOrEqual)),
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "transformers",
				Version: ptrToString("1.10.0"),
			},
			expected: true,
		},
		{
			name: "GreaterThanOrEqual - supported version is less",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("1.10.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThanOrEqual)),
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "transformers",
				Version: ptrToString("1.15.0"),
			},
			expected: false,
		},
		{
			name: "Unofficial version forces equality check",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("1.10.0-dev"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "transformers",
				Version: ptrToString("1.10.0-dev"),
			},
			expected: true,
		},
		{
			name: "Unofficial version not equal",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("1.10.0-dev"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "transformers",
				Version: ptrToString("1.10.0-alpha"),
			},
			expected: false,
		},
		{
			name: "Precision mismatch",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("1.10"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "transformers",
				Version: ptrToString("1.10.0"),
			},
			expected: false,
		},
		{
			name: "Major prefix mismatch",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("v1.10.0"),
				Operator: ptrToRuntimeOp(string(v1beta1.RuntimeSelectorOpGreaterThan)),
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "transformers",
				Version: ptrToString("1.10.0"),
			},
			expected: false,
		},
		{
			name: "Nil operator defaults to Equal",
			supportedFramework: &v1beta1.ModelFrameworkSpec{
				Name:     "transformers",
				Version:  ptrToString("v1.10.0"),
				Operator: nil,
			},
			modelFramework: &v1beta1.ModelFrameworkSpec{
				Name:    "onnxruntime",
				Version: ptrToString("v1.10.0"),
			},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := versionsMatch(tt.modelFramework.Version, tt.supportedFramework.Version, tt.supportedFramework.Operator)
			assert.Equal(t, tt.expected, result, "Test case: %s", tt.name)
		})
	}
}

func TestServiceRefusal_DisabledRuntime(t *testing.T) {
	matcher := NewDefaultRuntimeMatcher(NewConfig(nil))

	baseModel := &v1beta1.BaseModelSpec{ModelFormat: v1beta1.ModelFormat{Name: "pytorch"}}
	isvc := &v1beta1.InferenceService{}

	rt := &v1beta1.ServingRuntimeSpec{Disabled: ptr(true)}
	report, err := matcher.GetCompatibilityDetails(rt, baseModel, isvc, "rt")
	assert.NoError(t, err)
	assert.False(t, report.IsCompatible)
	refusal := report.serviceRefusal("rt", baseModel)
	assert.Error(t, refusal)
	var disabled *RuntimeDisabledError
	assert.ErrorAs(t, refusal, &disabled)
}

func TestServiceRefusal_SizeMismatchNoError(t *testing.T) {
	matcher := NewDefaultRuntimeMatcher(NewConfig(nil))

	isvc := &v1beta1.InferenceService{}
	rt := &v1beta1.ServingRuntimeSpec{
		SupportedModelFormats: []v1beta1.SupportedModelFormat{{ModelFormat: &v1beta1.ModelFormat{Name: "pytorch"}}},
		ModelSizeRange:        &v1beta1.ModelSizeRangeSpec{Min: ptr("1B"), Max: ptr("2B")},
	}
	model := &v1beta1.BaseModelSpec{ModelFormat: v1beta1.ModelFormat{Name: "pytorch"}, ModelParameterSize: ptr("70B")}
	report, err := matcher.GetCompatibilityDetails(rt, model, isvc, "rt")
	assert.NoError(t, err)
	assert.False(t, report.IsCompatible)
	assert.NoError(t, report.serviceRefusal("rt", model))
}

// runtimeWithClasses keeps the requirements block present even for a nil or empty list.
func runtimeWithClasses(classes []string) *v1beta1.ServingRuntimeSpec {
	return &v1beta1.ServingRuntimeSpec{
		AcceleratorRequirements: &v1beta1.AcceleratorRequirements{AcceleratorClasses: classes},
	}
}

// isvcWithAnnotation sets the annotation key even when its value is empty.
func isvcWithAnnotation(class string) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.AcceleratorClassAnnotationKey: class}},
	}
}

// isvcWithSelector sets the class pointer even when the name is empty.
func isvcWithSelector(class string) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
		AcceleratorSelector: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr(class)},
	}}
}

var compareAcceleratorClassCases = []struct {
	name    string
	runtime *v1beta1.ServingRuntimeSpec
	isvc    *v1beta1.InferenceService
	want    bool
}{
	{
		name:    "missing service fits any runtime",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc:    nil,
		want:    true,
	},
	{
		name:    "service without classes fits runtime without requirements",
		runtime: &v1beta1.ServingRuntimeSpec{},
		isvc:    &v1beta1.InferenceService{},
		want:    true,
	},
	{
		name:    "service without classes fits runtime with empty class list",
		runtime: runtimeWithClasses([]string{}),
		isvc:    &v1beta1.InferenceService{},
		want:    true,
	},
	{
		name:    "service without classes fits runtime with classes",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc:    &v1beta1.InferenceService{},
		want:    true,
	},
	{
		name:    "annotation class listed by runtime fits",
		runtime: runtimeWithClasses([]string{"class-a", "class-b"}),
		isvc:    isvcWithAnnotation("class-a"),
		want:    true,
	},
	{
		name:    "annotation class missed by runtime is refused",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc:    isvcWithAnnotation("class-b"),
		want:    false,
	},
	{
		name:    "selector class listed by runtime fits",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc:    isvcWithSelector("class-a"),
		want:    true,
	},
	{
		name:    "selector class missed by runtime is refused",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc:    isvcWithSelector("class-b"),
		want:    false,
	},
	{
		name:    "listed top-level class still requires the engine override class",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc: &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
			AcceleratorSelector: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr("class-a")},
			Engine:              &v1beta1.EngineSpec{AcceleratorOverride: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr("class-b")}},
		}},
		want: false,
	},
	{
		name:    "engine override class listed by runtime fits",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc: &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{AcceleratorOverride: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr("class-a")}},
		}},
		want: true,
	},
	{
		name:    "decoder override class missed by runtime is refused",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc: &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
			Decoder: &v1beta1.DecoderSpec{AcceleratorOverride: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr("class-b")}},
		}},
		want: false,
	},
	{
		name:    "encoder override class missed by runtime is refused",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc: &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
			Encoder: &v1beta1.EncoderSpec{AcceleratorOverride: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr("class-b")}},
		}},
		want: false,
	},
	{
		name:    "declared router adds no requirement",
		runtime: runtimeWithClasses([]string{}),
		isvc: &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
			Router: &v1beta1.RouterSpec{},
		}},
		want: true,
	},
	{
		name:    "required class with runtime requirements missing is refused",
		runtime: &v1beta1.ServingRuntimeSpec{},
		isvc:    isvcWithSelector("class-a"),
		want:    false,
	},
	{
		name:    "required class with empty runtime class list is refused",
		runtime: runtimeWithClasses([]string{}),
		isvc:    isvcWithSelector("class-a"),
		want:    false,
	},
	{
		name:    "two classes from two sources both listed fit",
		runtime: runtimeWithClasses([]string{"class-a", "class-b"}),
		isvc: &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.AcceleratorClassAnnotationKey: "class-a"}},
			Spec: v1beta1.InferenceServiceSpec{
				AcceleratorSelector: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr("class-b")},
			},
		},
		want: true,
	},
	{
		name:    "listed annotation still requires the top-level selector class",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc: &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.AcceleratorClassAnnotationKey: "class-a"}},
			Spec: v1beta1.InferenceServiceSpec{
				AcceleratorSelector: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr("class-b")},
			},
		},
		want: false,
	},
	{
		name:    "two classes from two roles with one missed is refused",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc: &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
			Engine:  &v1beta1.EngineSpec{AcceleratorOverride: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr("class-a")}},
			Decoder: &v1beta1.DecoderSpec{AcceleratorOverride: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr("class-b")}},
		}},
		want: false,
	},
	{
		name:    "same class from two sources listed once fits",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc: &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.AcceleratorClassAnnotationKey: "class-a"}},
			Spec: v1beta1.InferenceServiceSpec{
				AcceleratorSelector: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr("class-a")},
			},
		},
		want: true,
	},
	{
		name:    "empty annotation value still counts as a requirement",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc:    isvcWithAnnotation(""),
		want:    false,
	},
	{
		name:    "selector naming an empty class still requires that class",
		runtime: runtimeWithClasses([]string{"class-a"}),
		isvc:    isvcWithSelector(""),
		want:    false,
	},
	{
		name:    "selector with no class adds no requirement",
		runtime: runtimeWithClasses([]string{}),
		isvc: &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
			AcceleratorSelector: &v1beta1.AcceleratorSelector{},
		}},
		want: true,
	},
	{
		name:    "role override with no class adds no requirement",
		runtime: runtimeWithClasses([]string{}),
		isvc: &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{AcceleratorOverride: &v1beta1.AcceleratorSelector{}},
		}},
		want: true,
	},
}

func TestCompareAcceleratorClass(t *testing.T) {
	matcher := &DefaultRuntimeMatcher{}
	for _, testCase := range compareAcceleratorClassCases {
		t.Run(testCase.name, func(t *testing.T) {
			assert.Equal(t, testCase.want, matcher.compareAcceleratorClass(testCase.runtime, testCase.isvc))
		})
	}
}

// Runtime matching checks the model's diffusion pipeline.

// diffusionModel builds a BaseModelSpec whose format always matches the
// runtime fixture, so the diffusion-pipeline comparison is the only
// discriminating dimension in each case.
func diffusionModel(pipeline *v1beta1.DiffusionPipelineSpec) *v1beta1.BaseModelSpec {
	return &v1beta1.BaseModelSpec{
		ModelFormat:       v1beta1.ModelFormat{Name: "onnx"},
		DiffusionPipeline: pipeline,
	}
}

func diffusionRuntime(pipeline *v1beta1.DiffusionPipelineSpec) *v1beta1.ServingRuntimeSpec {
	return &v1beta1.ServingRuntimeSpec{
		SupportedModelFormats: []v1beta1.SupportedModelFormat{
			{
				Name:              "onnx",
				ModelFormat:       &v1beta1.ModelFormat{Name: "onnx"},
				DiffusionPipeline: pipeline,
			},
		},
	}
}

func TestDiffusionPipelineMatching(t *testing.T) {
	matcher := NewDefaultRuntimeMatcher(NewConfig(nil))
	isvc := &v1beta1.InferenceService{}

	tests := []struct {
		name           string
		model          *v1beta1.BaseModelSpec
		runtime        *v1beta1.ServingRuntimeSpec
		wantCompatible bool
		reasonContains string
	}{
		{
			name:           "runtime with no pipeline requirement accepts a diffusion model",
			model:          diffusionModel(&v1beta1.DiffusionPipelineSpec{ClassName: ptr("StableDiffusionXLPipeline")}),
			runtime:        diffusionRuntime(nil),
			wantCompatible: true,
		},
		{
			name:           "runtime requires a pipeline the model does not declare",
			model:          diffusionModel(nil),
			runtime:        diffusionRuntime(&v1beta1.DiffusionPipelineSpec{ClassName: ptr("StableDiffusionXLPipeline")}),
			wantCompatible: false,
			reasonContains: "diffusion pipeline required by runtime but not specified in model",
		},
		{
			name:           "matching class name",
			model:          diffusionModel(&v1beta1.DiffusionPipelineSpec{ClassName: ptr("QwenImagePipeline")}),
			runtime:        diffusionRuntime(&v1beta1.DiffusionPipelineSpec{ClassName: ptr("QwenImagePipeline")}),
			wantCompatible: true,
		},
		{
			name:           "class name mismatch",
			model:          diffusionModel(&v1beta1.DiffusionPipelineSpec{ClassName: ptr("QwenImagePipeline")}),
			runtime:        diffusionRuntime(&v1beta1.DiffusionPipelineSpec{ClassName: ptr("StableDiffusionXLPipeline")}),
			wantCompatible: false,
			reasonContains: "pipeline class mismatch",
		},
		{
			name:           "runtime requires a class the model leaves unset",
			model:          diffusionModel(&v1beta1.DiffusionPipelineSpec{}),
			runtime:        diffusionRuntime(&v1beta1.DiffusionPipelineSpec{ClassName: ptr("StableDiffusionXLPipeline")}),
			wantCompatible: false,
			reasonContains: "pipeline class mismatch (model=<nil>",
		},
		{
			name: "component library mismatch (vae)",
			model: diffusionModel(&v1beta1.DiffusionPipelineSpec{
				VAE: &v1beta1.DiffusionComponentSpec{Library: "diffusers", Type: "AutoencoderKL"},
			}),
			runtime: diffusionRuntime(&v1beta1.DiffusionPipelineSpec{
				VAE: &v1beta1.DiffusionComponentSpec{Library: "transformers"},
			}),
			wantCompatible: false,
			reasonContains: "vae library mismatch",
		},
		{
			name: "component type mismatch (transformer)",
			model: diffusionModel(&v1beta1.DiffusionPipelineSpec{
				Transformer: &v1beta1.DiffusionComponentSpec{Library: "diffusers", Type: "UNet2DConditionModel"},
			}),
			runtime: diffusionRuntime(&v1beta1.DiffusionPipelineSpec{
				Transformer: &v1beta1.DiffusionComponentSpec{Type: "FluxTransformer2DModel"},
			}),
			wantCompatible: false,
			reasonContains: "transformer type mismatch",
		},
		{
			name: "runtime requires a component the model omits (tokenizer)",
			model: diffusionModel(&v1beta1.DiffusionPipelineSpec{
				Scheduler: &v1beta1.DiffusionComponentSpec{Library: "diffusers"},
			}),
			runtime: diffusionRuntime(&v1beta1.DiffusionPipelineSpec{
				Tokenizer: &v1beta1.DiffusionComponentSpec{Library: "transformers"},
			}),
			wantCompatible: false,
			reasonContains: "component tokenizer required by runtime but not specified in model",
		},
		{
			name: "component with empty runtime constraints matches any model component",
			model: diffusionModel(&v1beta1.DiffusionPipelineSpec{
				Scheduler: &v1beta1.DiffusionComponentSpec{Library: "diffusers", Type: "FlowMatchEulerDiscreteScheduler"},
			}),
			runtime: diffusionRuntime(&v1beta1.DiffusionPipelineSpec{
				Scheduler: &v1beta1.DiffusionComponentSpec{},
			}),
			wantCompatible: true,
		},
		{
			name:  "runtime requires additional components the model lacks entirely",
			model: diffusionModel(&v1beta1.DiffusionPipelineSpec{}),
			runtime: diffusionRuntime(&v1beta1.DiffusionPipelineSpec{
				AdditionalComponents: map[string]v1beta1.DiffusionComponentSpec{
					"image_encoder": {Library: "transformers"},
				},
			}),
			wantCompatible: false,
			reasonContains: "diffusion pipeline missing required additional components",
		},
		{
			name: "runtime requires an additional component key missing in the model",
			model: diffusionModel(&v1beta1.DiffusionPipelineSpec{
				AdditionalComponents: map[string]v1beta1.DiffusionComponentSpec{
					"feature_extractor": {Library: "transformers"},
				},
			}),
			runtime: diffusionRuntime(&v1beta1.DiffusionPipelineSpec{
				AdditionalComponents: map[string]v1beta1.DiffusionComponentSpec{
					"image_encoder": {Library: "transformers"},
				},
			}),
			wantCompatible: false,
			reasonContains: "diffusion component image_encoder missing in model",
		},
		{
			name: "additional component present but mismatched",
			model: diffusionModel(&v1beta1.DiffusionPipelineSpec{
				AdditionalComponents: map[string]v1beta1.DiffusionComponentSpec{
					"image_encoder": {Library: "diffusers", Type: "CLIPVisionModel"},
				},
			}),
			runtime: diffusionRuntime(&v1beta1.DiffusionPipelineSpec{
				AdditionalComponents: map[string]v1beta1.DiffusionComponentSpec{
					"image_encoder": {Library: "transformers"},
				},
			}),
			wantCompatible: false,
			reasonContains: "image_encoder library mismatch",
		},
		{
			name: "full pipeline match across class, named components, and additional components",
			model: diffusionModel(&v1beta1.DiffusionPipelineSpec{
				ClassName:   ptr("StableDiffusionXLPipeline"),
				Scheduler:   &v1beta1.DiffusionComponentSpec{Library: "diffusers", Type: "EulerDiscreteScheduler"},
				TextEncoder: &v1beta1.DiffusionComponentSpec{Library: "transformers", Type: "CLIPTextModel"},
				VAE:         &v1beta1.DiffusionComponentSpec{Library: "diffusers", Type: "AutoencoderKL"},
				AdditionalComponents: map[string]v1beta1.DiffusionComponentSpec{
					"image_encoder": {Library: "transformers", Type: "CLIPVisionModel"},
				},
			}),
			runtime: diffusionRuntime(&v1beta1.DiffusionPipelineSpec{
				ClassName:   ptr("StableDiffusionXLPipeline"),
				Scheduler:   &v1beta1.DiffusionComponentSpec{Library: "diffusers"},
				TextEncoder: &v1beta1.DiffusionComponentSpec{Type: "CLIPTextModel"},
				VAE:         &v1beta1.DiffusionComponentSpec{Library: "diffusers", Type: "AutoencoderKL"},
				AdditionalComponents: map[string]v1beta1.DiffusionComponentSpec{
					"image_encoder": {Library: "transformers"},
				},
			}),
			wantCompatible: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			report, err := matcher.GetCompatibilityDetails(tt.runtime, tt.model, isvc, "diffusion-rt")
			assert.NoError(t, err)
			assert.Equal(t, tt.wantCompatible, report.IsCompatible)

			if tt.wantCompatible {
				assert.Empty(t, report.IncompatibilityReasons)
				return
			}
			assert.NotEmpty(t, report.IncompatibilityReasons)
			if tt.reasonContains != "" {
				assert.Contains(t, report.IncompatibilityReasons[0], tt.reasonContains)
			}
		})
	}
}
