package modelparser

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/ome/pkg/modelconfig"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// mockHuggingFaceModel implements the modelconfig.HuggingFaceModel interface for testing
type mockHuggingFaceModel struct {
	modelType          string
	architecture       string
	parameterCount     int64
	contextLength      int
	transformerVersion string
	quantizationType   string
	torchDtype         string
	modelSizeBytes     int64
	hasVision          bool
	isEmbedding        bool
}

type mockDiffusionModel struct {
	mockHuggingFaceModel
	diffusionModel *modelconfig.DiffusionPipelineSpec
}

func (m *mockDiffusionModel) GetDiffusionModel() *modelconfig.DiffusionPipelineSpec {
	return m.diffusionModel
}

// Implement all methods of the HuggingFaceModel interface
func (m *mockHuggingFaceModel) GetModelType() string                         { return m.modelType }
func (m *mockHuggingFaceModel) GetArchitecture() string                      { return m.architecture }
func (m *mockHuggingFaceModel) GetParameterCount() int64                     { return m.parameterCount }
func (m *mockHuggingFaceModel) GetContextLength() int                        { return m.contextLength }
func (m *mockHuggingFaceModel) GetTransformerVersion() string                { return m.transformerVersion }
func (m *mockHuggingFaceModel) GetQuantizationType() string                  { return m.quantizationType }
func (m *mockHuggingFaceModel) GetTorchDtype() string                        { return m.torchDtype }
func (m *mockHuggingFaceModel) GetModelSizeBytes() int64                     { return m.modelSizeBytes }
func (m *mockHuggingFaceModel) HasVision() bool                              { return m.hasVision }
func (m *mockHuggingFaceModel) IsEmbedding() bool                            { return m.isEmbedding }
func (m *mockHuggingFaceModel) GetHFQuantConfig() *modelconfig.HFQuantConfig { return nil }
func (m *mockHuggingFaceModel) GetCapabilities() []modelconfig.Capability {
	// Synthesize capabilities approximating what modelconfig's
	// classifier would return for this mock's flags. Covers the
	// simple cases the existing mock-driven tests exercise; richer
	// scenarios should route through the real classifier via
	// modelconfig.LoadModelConfig + a fixture.
	if m.isEmbedding {
		return []modelconfig.Capability{modelconfig.CapabilityEmbedding}
	}
	if strings.Contains(strings.ToLower(m.modelType), "bert") ||
		strings.Contains(m.architecture, "Bert") {
		return []modelconfig.Capability{modelconfig.CapabilityEmbedding}
	}
	if m.hasVision {
		return []modelconfig.Capability{modelconfig.CapabilityImageTextToText}
	}
	return []modelconfig.Capability{modelconfig.CapabilityTextToText}
}

// Define a helper function to create a mock model with default values
func createDefaultMockModel() *mockHuggingFaceModel {
	return &mockHuggingFaceModel{
		modelType:          "llama",
		architecture:       "LlamaForCausalLM",
		parameterCount:     7000000000, // 7B
		contextLength:      4096,
		transformerVersion: "4.33.2",
		quantizationType:   "",
		torchDtype:         "float16",
		modelSizeBytes:     14000000000, // 14GB
		hasVision:          false,
		isEmbedding:        false,
	}
}

func TestExtractModelMetadataFromHF(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	defer func() { _ = logger.Sync() }()
	parser := &ModelConfigParser{logger: logger.Sugar()}

	testCases := []struct {
		name                 string
		mockModel            *mockHuggingFaceModel
		expectedMetadata     func(metadata ModelMetadata) bool
		expectedCapability   string
		expectedQuantization v1beta1.ModelQuantization
	}{
		{
			name:      "Standard LLM Model",
			mockModel: createDefaultMockModel(),
			expectedMetadata: func(metadata ModelMetadata) bool {
				return metadata.ModelType == "llama" &&
					metadata.ModelArchitecture == "LlamaForCausalLM" &&
					metadata.ModelParameterSize == "7B" &&
					metadata.MaxTokens == 4096 &&
					metadata.ModelFramework.Name == "transformers" &&
					*metadata.ModelFramework.Version == "4.33.2" &&
					metadata.ModelFormat.Name == "safetensors" &&
					*metadata.ModelFormat.Version == "1.0.0"
			},
			expectedCapability:   string(v1beta1.ModelCapabilityTextToText),
			expectedQuantization: "", // No quantization
		},
		{
			name: "INT4 Quantized Model",
			mockModel: &mockHuggingFaceModel{
				modelType:          "mixtral",
				architecture:       "MixtralForCausalLM",
				parameterCount:     8000000000, // 8B
				contextLength:      32768,
				transformerVersion: "4.35.0",
				quantizationType:   "gptq_int4",
				torchDtype:         "int4",
				modelSizeBytes:     4000000000, // 4GB (reduced due to quantization)
				hasVision:          false,
			},
			expectedMetadata: func(metadata ModelMetadata) bool {
				return metadata.ModelType == "mixtral" &&
					metadata.ModelArchitecture == "MixtralForCausalLM" &&
					metadata.ModelParameterSize == "8B" &&
					metadata.MaxTokens == 32768
			},
			expectedCapability:   string(v1beta1.ModelCapabilityTextToText),
			expectedQuantization: v1beta1.ModelQuantizationINT4,
		},
		{
			name: "FP8 Quantized Model",
			mockModel: &mockHuggingFaceModel{
				modelType:          "phi",
				architecture:       "PhiForCausalLM",
				parameterCount:     2800000000, // 2.8B
				contextLength:      2048,
				transformerVersion: "4.34.1",
				quantizationType:   "fp8-e4m3",
				torchDtype:         "float8",
				modelSizeBytes:     6000000000,
				hasVision:          false,
			},
			expectedMetadata: func(metadata ModelMetadata) bool {
				return metadata.ModelType == "phi" &&
					metadata.ModelArchitecture == "PhiForCausalLM" &&
					metadata.ModelParameterSize == "2.8B"
			},
			expectedCapability:   string(v1beta1.ModelCapabilityTextToText),
			expectedQuantization: v1beta1.ModelQuantizationFP8,
		},
		{
			name: "Compressed-Tensors Model",
			mockModel: &mockHuggingFaceModel{
				modelType:          "llama",
				architecture:       "LlamaForCausalLM",
				parameterCount:     8000000000, // 8B
				contextLength:      131072,
				transformerVersion: "4.44.0",
				quantizationType:   "compressed-tensors",
				torchDtype:         "bfloat16",
				modelSizeBytes:     8000000000,
				hasVision:          false,
			},
			expectedMetadata: func(metadata ModelMetadata) bool {
				return metadata.ModelType == "llama" &&
					metadata.ModelArchitecture == "LlamaForCausalLM"
			},
			expectedCapability:   string(v1beta1.ModelCapabilityTextToText),
			expectedQuantization: v1beta1.ModelQuantizationCompressedTensors,
		},
		{
			name: "Vision Model",
			mockModel: &mockHuggingFaceModel{
				modelType:          "clip",
				architecture:       "CLIPModel",
				parameterCount:     400000000, // 400M
				contextLength:      77,        // CLIP typically uses smaller context
				transformerVersion: "4.32.0",
				quantizationType:   "",
				torchDtype:         "float16",
				modelSizeBytes:     1500000000,
				hasVision:          true,
			},
			expectedMetadata: func(metadata ModelMetadata) bool {
				return metadata.ModelType == "clip" &&
					metadata.ModelArchitecture == "CLIPModel" &&
					metadata.ModelParameterSize == "400M"
			},
			expectedCapability:   string(v1beta1.ModelCapabilityImageTextToText),
			expectedQuantization: "",
		},
		{
			name: "Missing Transformer Version",
			mockModel: &mockHuggingFaceModel{
				modelType:          "bert",
				architecture:       "BertModel",
				parameterCount:     110000000, // 110M
				contextLength:      512,
				transformerVersion: "", // Missing transformer version
				quantizationType:   "",
				torchDtype:         "float32",
				modelSizeBytes:     440000000,
				hasVision:          false,
			},
			expectedMetadata: func(metadata ModelMetadata) bool {
				return metadata.ModelType == "bert" &&
					metadata.ModelArchitecture == "BertModel" &&
					metadata.ModelFramework.Name == "transformers" &&
					metadata.ModelFramework.Version == nil // Should be nil when missing
			},
			expectedCapability:   string(v1beta1.ModelCapabilityEmbedding),
			expectedQuantization: "",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			quantConfig := syntheticQuantConfig(tc.mockModel.quantizationType)
			metadata := parser.extractModelMetadata(tc.mockModel, quantConfig, nil)
			// extractModelMetadata leaves Quantization to
			// applyQuantizationFromConfig, as the parse entry points do.
			applyQuantizationFromConfig(&metadata, quantConfig, parser.logger)

			if !tc.expectedMetadata(metadata) {
				t.Errorf("Metadata does not match expected values for test case %s", tc.name)
			}

			hasCapability := false
			for _, cap := range metadata.ModelCapabilities {
				if cap == tc.expectedCapability {
					hasCapability = true
					break
				}
			}
			assert.True(t, hasCapability, "Expected capability %s not found", tc.expectedCapability)

			assert.Equal(t, tc.expectedQuantization, metadata.Quantization,
				"Quantization mismatch for test case %s", tc.name)

			if len(metadata.ModelConfiguration) > 0 {
				var configData map[string]interface{}
				require.NoError(t, json.Unmarshal(metadata.ModelConfiguration, &configData))
				assert.Equal(t, tc.mockModel.GetModelType(), configData["model_type"])
				assert.Equal(t, tc.mockModel.GetArchitecture(), configData["architecture"])
				assert.Equal(t, tc.mockModel.GetContextLength(), int(configData["context_length"].(float64)))
				assert.Equal(t, tc.mockModel.HasVision(), configData["has_vision"])
			}
		})
	}
}

func TestNewModelConfigParser(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	sugar := logger.Sugar()

	parser := NewModelConfigParser(sugar)
	assert.NotNil(t, parser)
	assert.Equal(t, sugar, parser.logger)
	assert.NotNil(t, parser.loadModelConfig)
}

func TestFindConfigFile(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "config-test")
	require.NoError(t, err)
	defer func() { _ = os.RemoveAll(tempDir) }()

	// Config in the root.
	configPath := filepath.Join(tempDir, DefaultConfigFileName)
	_, err = os.Create(configPath)
	require.NoError(t, err)
	resultPath, err := findFile(tempDir, DefaultConfigFileName, commonConfigSubdirs)
	assert.NoError(t, err)
	assert.Equal(t, configPath, resultPath)

	// Config nested under model/.
	_ = os.Remove(configPath)
	modelDir := filepath.Join(tempDir, "model")
	require.NoError(t, os.Mkdir(modelDir, 0755))
	configPath = filepath.Join(modelDir, DefaultConfigFileName)
	_, err = os.Create(configPath)
	require.NoError(t, err)
	resultPath, err = findFile(tempDir, DefaultConfigFileName, commonConfigSubdirs)
	assert.NoError(t, err)
	assert.Equal(t, configPath, resultPath)

	// No config file anywhere.
	require.NoError(t, os.RemoveAll(tempDir))
	require.NoError(t, os.Mkdir(tempDir, 0755))
	_, err = findFile(tempDir, DefaultConfigFileName, commonConfigSubdirs)
	assert.ErrorContains(t, err, "config.json not found in")
}

func TestShouldSkipConfigParsing(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	parser := &ModelConfigParser{logger: logger.Sugar()}

	baseModel := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "test-base-model",
			Annotations: map[string]string{ConfigParsingAnnotation: "true"},
		},
	}
	assert.True(t, parser.shouldSkipConfigParsing(baseModel, nil))

	baseModel.Annotations = map[string]string{}
	assert.False(t, parser.shouldSkipConfigParsing(baseModel, nil))

	clusterBaseModel := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "test-cluster-base-model",
			Annotations: map[string]string{ConfigParsingAnnotation: "true"},
		},
	}
	assert.True(t, parser.shouldSkipConfigParsing(nil, clusterBaseModel))

	clusterBaseModel.Annotations = map[string]string{}
	assert.False(t, parser.shouldSkipConfigParsing(nil, clusterBaseModel))

	// Case-insensitive truthy.
	baseModel.Annotations = map[string]string{ConfigParsingAnnotation: "TRUE"}
	assert.True(t, parser.shouldSkipConfigParsing(baseModel, nil))
}

func TestUpdateModelSpec(t *testing.T) {
	parser := &ModelConfigParser{logger: zap.NewNop().Sugar()}
	metadata := ModelMetadata{
		ModelType:          "llama",
		ModelArchitecture:  "LlamaForCausalLM",
		ModelParameterSize: "7B",
		MaxTokens:          4096,
		ModelCapabilities:  []string{string(v1beta1.ModelCapabilityTextToText)},
	}

	// Empty spec gets every field filled.
	emptySpec := &v1beta1.BaseModelSpec{}
	parser.updateModelSpec(emptySpec, metadata)
	assert.Equal(t, "llama", *emptySpec.ModelType)
	assert.Equal(t, "LlamaForCausalLM", *emptySpec.ModelArchitecture)
	assert.Equal(t, "7B", *emptySpec.ModelParameterSize)
	assert.Equal(t, int32(4096), *emptySpec.MaxTokens)
	assert.Equal(t, []string{string(v1beta1.ModelCapabilityTextToText)}, emptySpec.ModelCapabilities)

	// Pre-set fields stay; nil fields are filled.
	existingType := "something-else"
	existingArch := "different-arch"
	existingMaxTokens := int32(2048)
	existingSpec := &v1beta1.BaseModelSpec{
		ModelType:         &existingType,
		ModelArchitecture: &existingArch,
		MaxTokens:         &existingMaxTokens,
		ModelCapabilities: []string{"EXISTING_CAP"},
	}
	parser.updateModelSpec(existingSpec, metadata)
	assert.Equal(t, "something-else", *existingSpec.ModelType)
	assert.Equal(t, "different-arch", *existingSpec.ModelArchitecture)
	assert.Equal(t, int32(2048), *existingSpec.MaxTokens)
	assert.Equal(t, []string{"EXISTING_CAP"}, existingSpec.ModelCapabilities)
	assert.Equal(t, "7B", *existingSpec.ModelParameterSize)
}

func TestParseDiffusionPipelineSpec(t *testing.T) {
	data := []byte(`{
  "_class_name": "StableDiffusionPipeline",
  "_diffusers_version": "0.24.0",
  "scheduler": ["diffusers", "EulerDiscreteScheduler"],
  "text_encoder": ["transformers", "CLIPTextModel"],
  "tokenizer": ["transformers", "CLIPTokenizer"],
  "unet": ["diffusers", "UNet2DConditionModel"],
  "vae": ["diffusers", "AutoencoderKL"],
  "safety_checker": ["diffusers", "StableDiffusionSafetyChecker"]
}`)

	parsed, err := modelconfig.ParseDiffusionPipelineSpec(data)
	assert.NoError(t, err)
	pipeline := convertDiffusionPipelineSpec(parsed)
	if assert.NotNil(t, pipeline) {
		if assert.NotNil(t, pipeline.ClassName) {
			assert.Equal(t, "StableDiffusionPipeline", *pipeline.ClassName)
		}
		if assert.NotNil(t, pipeline.Scheduler) {
			assert.Equal(t, "diffusers", pipeline.Scheduler.Library)
			assert.Equal(t, "EulerDiscreteScheduler", pipeline.Scheduler.Type)
		}
		if assert.NotNil(t, pipeline.TextEncoder) {
			assert.Equal(t, "transformers", pipeline.TextEncoder.Library)
			assert.Equal(t, "CLIPTextModel", pipeline.TextEncoder.Type)
		}
		if assert.NotNil(t, pipeline.Tokenizer) {
			assert.Equal(t, "transformers", pipeline.Tokenizer.Library)
			assert.Equal(t, "CLIPTokenizer", pipeline.Tokenizer.Type)
		}
		if assert.NotNil(t, pipeline.Transformer) {
			assert.Equal(t, "diffusers", pipeline.Transformer.Library)
			assert.Equal(t, "UNet2DConditionModel", pipeline.Transformer.Type)
		}
		if assert.NotNil(t, pipeline.VAE) {
			assert.Equal(t, "diffusers", pipeline.VAE.Library)
			assert.Equal(t, "AutoencoderKL", pipeline.VAE.Type)
		}
		if assert.NotNil(t, pipeline.AdditionalComponents) {
			component, ok := pipeline.AdditionalComponents["safety_checker"]
			assert.True(t, ok)
			assert.Equal(t, "diffusers", component.Library)
			assert.Equal(t, "StableDiffusionSafetyChecker", component.Type)
		}
	}
}

// TestParseModelConfig covers the shouldSkipConfigParsing and
// missing-directory branches of ParseModelConfig that don't need a
// modelconfig.LoadModelConfig override. The success path is covered
// by TestParseModelConfig_PrefersModelIndex and the From-Files
// variants below, which install a mock loader.
func TestParseModelConfig(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "model-config-test")
	require.NoError(t, err)
	defer func() { _ = os.RemoveAll(tempDir) }()

	logger, _ := zap.NewDevelopment()
	parser := &ModelConfigParser{logger: logger.Sugar()}

	configDir := filepath.Join(tempDir, "model")
	require.NoError(t, os.MkdirAll(configDir, 0755))
	require.NoError(t, os.WriteFile(
		filepath.Join(configDir, DefaultConfigFileName),
		[]byte(`{"model_type":"llama","architectures":["LlamaForCausalLM"]}`),
		0o644,
	))

	// Non-existent directory: parse returns (nil, nil).
	metadata, err := parser.ParseModelConfig("/non-existent", nil, nil)
	assert.NoError(t, err)
	assert.Nil(t, metadata)

	// Skip annotation: parse returns (nil, nil).
	baseModel := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{ConfigParsingAnnotation: "true"},
		},
	}
	metadata, err = parser.ParseModelConfig(tempDir, baseModel, nil)
	assert.NoError(t, err)
	assert.Nil(t, metadata)
}

func TestParseModelConfig_PrefersModelIndex(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "model-index-test")
	assert.NoError(t, err)
	defer func(path string) {
		_ = os.RemoveAll(path)
	}(tempDir)

	logger, _ := zap.NewDevelopment()
	sugar := logger.Sugar()

	modelIndex := []byte(`{
  "_class_name": "StableDiffusionPipeline",
  "scheduler": ["diffusers", "EulerDiscreteScheduler"]
}`)
	modelIndexPath := filepath.Join(tempDir, DefaultModelIndexFileName)
	err = os.WriteFile(modelIndexPath, modelIndex, 0644)
	assert.NoError(t, err)

	vaeDir := filepath.Join(tempDir, "vae")
	err = os.MkdirAll(vaeDir, 0755)
	assert.NoError(t, err)
	configPath := filepath.Join(vaeDir, DefaultConfigFileName)
	err = os.WriteFile(configPath, []byte(`{"model_type":"vae","architectures":["AutoencoderKL"]}`), 0644)
	assert.NoError(t, err)

	loadCalled := false
	parser := &ModelConfigParser{
		logger: sugar,
		loadModelConfig: func(configPath string) (modelconfig.HuggingFaceModel, error) {
			loadCalled = true
			return &mockDiffusionModel{
				mockHuggingFaceModel: mockHuggingFaceModel{
					modelType:    "diffusers",
					architecture: "StableDiffusionPipeline",
					hasVision:    true,
				},
				diffusionModel: &modelconfig.DiffusionPipelineSpec{
					ClassName: "StableDiffusionPipeline",
					Scheduler: &modelconfig.DiffusionComponentSpec{Library: "diffusers", Type: "EulerDiscreteScheduler"},
				},
			}, nil
		},
	}

	metadata, parseErr := parser.ParseModelConfig(tempDir, nil, nil)
	assert.NoError(t, parseErr)
	if assert.NotNil(t, metadata) {
		assert.NotNil(t, metadata.DiffusionPipeline)
		if metadata.DiffusionPipeline != nil && metadata.DiffusionPipeline.ClassName != nil {
			assert.Equal(t, "StableDiffusionPipeline", *metadata.DiffusionPipeline.ClassName)
		}
		if assert.NotNil(t, metadata.ModelFramework) {
			assert.Equal(t, "diffusers", metadata.ModelFramework.Name)
		}
		assert.Equal(t, "diffusers", metadata.ModelFormat.Name)
	}
	assert.True(t, loadCalled, "loadModelConfig should be called when model_index.json is present")
}

func TestParseModelConfigFromFiles(t *testing.T) {
	logger := zap.NewNop().Sugar()
	parser := &ModelConfigParser{
		logger:          logger,
		loadModelConfig: modelconfig.LoadModelConfig,
	}

	modelDir := filepath.Join("testdata", "tiny-random-PhiModel")
	files := []ModelConfigFileInput{
		{Path: DefaultConfigFileName, Data: mustReadTestFile(t, filepath.Join(modelDir, DefaultConfigFileName))},
		{Path: "model-1-of-2.safetensors", Data: mustReadSafetensorsHeader(t, filepath.Join(modelDir, "model-1-of-2.safetensors"))},
		{Path: "model-2-of-2.safetensors", Data: mustReadSafetensorsHeader(t, filepath.Join(modelDir, "model-2-of-2.safetensors"))},
	}

	metadata, err := parser.ParseModelConfigFromFiles(context.Background(), files, nil, nil)
	assert.NoError(t, err)
	if assert.NotNil(t, metadata) {
		assert.Equal(t, "phi", metadata.ModelType)
		assert.Equal(t, "PhiModel", metadata.ModelArchitecture)
		assert.Equal(t, modelconfig.FormatParamCount(92564), metadata.ModelParameterSize)
		assert.Equal(t, int32(512), metadata.MaxTokens)
		assert.NotNil(t, metadata.ModelFramework)
		assert.Equal(t, "transformers", metadata.ModelFramework.Name)
		assert.NotNil(t, metadata.ModelFramework.Version)
		assert.Equal(t, "4.40.0.dev0", *metadata.ModelFramework.Version)
		assert.Equal(t, "safetensors", metadata.ModelFormat.Name)
	}
}

// safetensorsHeaderBytesForTest builds an in-memory safetensors file
// (8-byte length prefix + JSON header). Used by parser-level tests
// that need to exercise the safetensors counting path with synthesized
// tensor metadata rather than shipping multi-GB binary fixtures.
func safetensorsHeaderBytesForTest(t *testing.T, tensors map[string]map[string]any) []byte {
	t.Helper()
	jsonBytes, err := json.Marshal(tensors)
	require.NoError(t, err)
	out := make([]byte, 8+len(jsonBytes))
	binary.LittleEndian.PutUint64(out[:8], uint64(len(jsonBytes)))
	copy(out[8:], jsonBytes)
	return out
}

func TestParseModelConfigFP8WeightSize(t *testing.T) {
	parser := NewModelConfigParser(zap.NewNop().Sugar())
	files := []ModelConfigFileInput{
		{Path: DefaultConfigFileName, Data: []byte(`{
			"model_type":"glm_moe_dsa", "dtype":"bfloat16",
			"quantization_config":{"quant_method":"fp8"}
		}`)},
		{Path: "model.safetensors", Data: safetensorsHeaderBytesForTest(t, map[string]map[string]any{
			"proj.weight": {"shape": []int64{32, 64}, "dtype": "F8_E4M3", "data_offsets": []int64{0, 2048}},
		})},
	}
	dir := t.TempDir()
	for _, file := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, file.Path), file.Data, 0o600))
	}
	fromDir, err := parser.ParseModelConfig(dir, nil, nil)
	require.NoError(t, err)
	fromFiles, err := parser.ParseModelConfigFromFiles(context.Background(), files, nil, nil)
	require.NoError(t, err)
	for _, metadata := range []*ModelMetadata{fromDir, fromFiles} {
		var snapshot modelConfigurationSnapshot
		require.NoError(t, json.Unmarshal(metadata.ModelConfiguration, &snapshot))
		assert.Equal(t, "bfloat16", snapshot.TorchDtype)
		assert.Equal(t, int64(2048), snapshot.ModelSizeBytes)
		assert.Equal(t, v1beta1.ModelQuantizationFP8, metadata.Quantization)
	}
}

// A mixed-precision checkpoint's payload cannot be derived from its top-level
// dtype. Missing shards must fall back to the whole model's architecture.
func TestModelSizeFromCompleteShardHeaders(t *testing.T) {
	config := ModelConfigFileInput{Path: "config.json", Data: []byte(`{"model_type":"llama","dtype":"bfloat16","hidden_size":2,"num_hidden_layers":1,"vocab_size":4}`)}
	first := ModelConfigFileInput{Path: "model-00001-of-00002.safetensors", Data: safetensorsHeaderBytesForTest(t, map[string]map[string]any{
		"__metadata__": {"shape": "arbitrary user metadata"},
		"empty":        {"dtype": "U8", "shape": []int{0}, "data_offsets": []int{14, 14}},
		"proj.weight":  {"dtype": "F8_E4M3", "shape": []int{10}, "data_offsets": []int{0, 10}},
		"proj.scale":   {"dtype": "F32", "shape": []int{}, "data_offsets": []int{10, 14}},
	})}
	second := ModelConfigFileInput{Path: "model-00002-of-00002.safetensors", Data: safetensorsHeaderBytesForTest(t, map[string]map[string]any{
		"norm.weight": {"dtype": "BF16", "shape": []int{3}, "data_offsets": []int{0, 6}},
	})}
	index := ModelConfigFileInput{Path: modelconfig.SafetensorsIndexFileName, Data: []byte(`{"weight_map":{
        "empty":"model-00001-of-00002.safetensors","proj.weight":"model-00001-of-00002.safetensors","proj.scale":"model-00001-of-00002.safetensors",
        "norm.weight":"model-00002-of-00002.safetensors"}}`)}
	const configEstimate = 112 // (4*2 embedding + 12*2*2 layer parameters) * 2 bytes.
	for _, tc := range []struct {
		name    string
		weights []ModelConfigFileInput
		want    int64
	}{
		{"complete indexed headers", []ModelConfigFileInput{index, first, second}, 20},
		{"complete numbered headers without index", []ModelConfigFileInput{first, second}, 20},
		{"indexed zero-based exporter", []ModelConfigFileInput{
			{Path: index.Path, Data: []byte(`{"weight_map":{"proj.weight":"model-00000-of-00001.safetensors","proj.scale":"model-00000-of-00001.safetensors","empty":"model-00000-of-00001.safetensors","norm.weight":"model-00001-of-00001.safetensors"}}`)},
			{Path: "model-00000-of-00001.safetensors", Data: first.Data}, {Path: "model-00001-of-00001.safetensors", Data: second.Data}}, 20},
		{"missing indexed shard", []ModelConfigFileInput{index, first}, configEstimate},
		{"missing numbered shard without index", []ModelConfigFileInput{second}, configEstimate},
		{"header missing an indexed tensor", []ModelConfigFileInput{index, first, {Path: second.Path, Data: first.Data}}, configEstimate},
		{"truncated second header", []ModelConfigFileInput{index, first, {Path: second.Path, Data: second.Data[:10]}}, configEstimate},
		{"config only", nil, configEstimate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkModelSize(t, append([]ModelConfigFileInput{config}, tc.weights...), config.Path, tc.want)
		})
	}
}

func TestModelSizeRejectsInconsistentOffsetLength(t *testing.T) {
	// The config uses FP32 so an estimate is distinguishable from the exact BF16 size.
	config := ModelConfigFileInput{Path: DefaultConfigFileName, Data: []byte(`{"model_type":"llama","torch_dtype":"float32"}`)}
	for _, tc := range []struct {
		name string
		end  int
		want int64
	}{
		{"valid BF16 span", 8, 8},
		{"short BF16 span falls back to FP32 estimate", 4, 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := safetensorsHeaderBytesForTest(t, map[string]map[string]any{
				"weight": {"dtype": "BF16", "shape": []int{4}, "data_offsets": []int{0, tc.end}},
			})
			weights := ModelConfigFileInput{Path: "model.safetensors", Data: append(header, make([]byte, 8)...)}
			checkModelSize(t, []ModelConfigFileInput{config, weights}, config.Path, tc.want)
		})
	}
}

func writeModelInputs(t *testing.T, files []ModelConfigFileInput) string {
	t.Helper()
	dir := t.TempDir()
	for _, file := range files {
		filename := filepath.Join(dir, file.Path)
		require.NoError(t, os.MkdirAll(filepath.Dir(filename), 0o700))
		require.NoError(t, os.WriteFile(filename, file.Data, 0o600))
	}
	return dir
}

func checkModelSize(t *testing.T, files []ModelConfigFileInput, configPath string, want int64) {
	t.Helper()
	dir := writeModelInputs(t, files)
	model, err := modelconfig.LoadModelConfig(filepath.Join(dir, configPath))
	require.NoError(t, err)
	require.Equal(t, want, model.GetModelSizeBytes(), "modelconfig")
	parser := NewModelConfigParser(zap.NewNop().Sugar())
	disk, err := parser.ParseModelConfig(dir, nil, nil)
	require.NoError(t, err)
	memory, err := parser.ParseModelConfigFromFiles(t.Context(), files, nil, nil)
	require.NoError(t, err)
	for _, meta := range []*ModelMetadata{disk, memory} {
		var snapshot modelConfigurationSnapshot
		require.NoError(t, json.Unmarshal(meta.ModelConfiguration, &snapshot))
		require.Equal(t, want, snapshot.ModelSizeBytes)
	}
}

func TestModelSizeFromDiffusionComponentHeaders(t *testing.T) {
	files := []ModelConfigFileInput{{Path: DefaultModelIndexFileName, Data: lockValidManifest}}
	for _, name := range []string{"text_encoder", "unet", "vae"} {
		files = append(files,
			ModelConfigFileInput{Path: name + "/config.json", Data: []byte(`{}`)},
			ModelConfigFileInput{Path: name + "/model.safetensors.index.json", Data: []byte(`{"weight_map":{"w":"w.safetensors"}}`)},
			ModelConfigFileInput{Path: name + "/w.safetensors", Data: lockWeightForCase(t, 1, 3)})
	}
	checkModelSize(t, files, DefaultModelIndexFileName, 18)
}

func TestDiffusionWithoutSafetensorsPreservesMetadata(t *testing.T) {
	files := []ModelConfigFileInput{
		{Path: DefaultModelIndexFileName, Data: lockValidManifest},
		{Path: "text_encoder/pytorch_model.bin", Data: []byte{1}},
		{Path: "unet/diffusion_pytorch_model.bin", Data: []byte{2}},
		{Path: "vae/diffusion_pytorch_model.bin", Data: []byte{3}},
	}
	parser := NewModelConfigParser(zap.NewNop().Sugar())
	disk, err := parser.ParseModelConfig(writeModelInputs(t, files), nil, nil)
	require.NoError(t, err)
	// Object storage callers can supply just the manifest when no headers are available.
	memory, err := parser.ParseModelConfigFromFiles(t.Context(), files[:1], nil, nil)
	require.NoError(t, err)
	for _, metadata := range []*ModelMetadata{disk, memory} {
		require.NotNil(t, metadata.DiffusionPipeline)
		require.NotNil(t, metadata.DiffusionPipeline.Transformer)
		var snapshot modelConfigurationSnapshot
		require.NoError(t, json.Unmarshal(metadata.ModelConfiguration, &snapshot))
		require.Equal(t, "StableDiffusionPipeline", snapshot.Architecture)
		require.Zero(t, snapshot.ModelSizeBytes)
	}
}

func TestDiffusionRefinerComponents(t *testing.T) {
	manifest := ModelConfigFileInput{Path: DefaultModelIndexFileName, Data: []byte(`{
		"_class_name":"StableDiffusionXLImg2ImgPipeline",
		"text_encoder":[null,null], "text_encoder_2":["transformers","CLIPTextModelWithProjection"],
		"unet":["diffusers","UNet2DConditionModel"], "vae":["diffusers","AutoencoderKL"],
		"tokenizer_2":["transformers","CLIPTokenizer"], "scheduler":["diffusers","EulerDiscreteScheduler"]
	}`)}
	files := []ModelConfigFileInput{
		manifest,
		{Path: "text_encoder_2/config.json", Data: []byte(`{}`)},
	}
	for _, name := range []string{"unet", "vae"} {
		files = append(files, ModelConfigFileInput{Path: name + "/model.safetensors", Data: lockWeightForCase(t, 1, 3)})
	}
	parser := NewModelConfigParser(zap.NewNop().Sugar())
	_, err := parser.ParseModelConfigFromFiles(t.Context(), files, nil, nil)
	require.ErrorContains(t, err, "text_encoder_2")

	dir := writeModelInputs(t, files)
	_, err = parser.ParseModelConfig(dir, nil, nil)
	require.ErrorContains(t, err, "text_encoder_2")

	files = append(files, ModelConfigFileInput{Path: "text_encoder_2/model.safetensors", Data: lockWeightForCase(t, 1, 3)})
	checkModelSize(t, files, manifest.Path, 18)
}

func TestParseModelConfigFromFiles_QuantAwareSafetensorsCount(t *testing.T) {
	// End-to-end through ParseModelConfigFromFiles: config.json (no
	// quantization_config) + hf_quant_config.json (NVFP4) + a synthetic
	// safetensors file with one packed U8 tensor + one excluded F16
	// tensor + block and scalar scales. Verify the resulting metadata.ModelParameterSize
	// reflects the quant-aware count, not the legacy naive sum.
	logger := zap.NewNop().Sugar()
	parser := &ModelConfigParser{
		logger:          logger,
		loadModelConfig: modelconfig.LoadModelConfig,
	}

	// Tensors:
	//   layers.0.self_attn.k_proj.weight: F16 [4, 8] = 32 params, EXCLUDED → naive
	//   layers.30.mlp.gate_proj.weight:   U8  [8, 8] = 64 storage, NVFP4 → ×2 = 128 logical
	//   The F32 block scales and scalar scale occupy 36 bytes together.
	// Quant-aware total: 32 + 128 = 160. Legacy naive: 32 + 64 + 8 = 104.
	safetensorsBytes := safetensorsHeaderBytesForTest(t, map[string]map[string]any{
		"model.layers.0.self_attn.k_proj.weight": {
			"shape": []int64{4, 8}, "dtype": "F16", "data_offsets": []int64{0, 64},
		},
		"model.layers.30.mlp.gate_proj.weight": {
			"shape": []int64{8, 8}, "dtype": "U8", "data_offsets": []int64{64, 128},
		},
		"model.layers.30.mlp.gate_proj.weight_scale": {
			"shape": []int64{8}, "dtype": "F32", "data_offsets": []int64{128, 160},
		},
		"model.layers.30.mlp.gate_proj.weight_scale_2": {
			"shape": []int64{}, "dtype": "F32", "data_offsets": []int64{160, 164},
		},
	})

	files := []ModelConfigFileInput{
		{Path: DefaultConfigFileName, Data: []byte(`{"model_type":"examplemoe_text","architectures":["ExampleMoeForCausalLM"]}`)},
		{Path: "model.safetensors", Data: safetensorsBytes},
		{Path: modelconfig.HFQuantConfigFileName, Data: []byte(`{
			"quant_method": "modelopt",
			"quantization": {
				"quant_algo": "NVFP4",
				"exclude_modules": ["self_attn"]
			}
		}`)},
	}

	metadata, err := parser.ParseModelConfigFromFiles(context.Background(), files, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, metadata)

	// Quant-aware: 32 (excluded F16) + 128 (NVFP4 ×2) = 160.
	dir := writeModelInputs(t, files)
	model, err := modelconfig.LoadModelConfig(filepath.Join(dir, DefaultConfigFileName))
	require.NoError(t, err)
	assert.Equal(t, int64(160), model.GetParameterCount())

	// FormatParamCount renders 160 as "160" — no SI suffix because <1000.
	assert.Equal(t, modelconfig.FormatParamCount(160), metadata.ModelParameterSize,
		"hf_quant_config.json + NVFP4 + excluded module + scale tensor must yield quant-aware count, not naive sum")
	assert.Equal(t, v1beta1.ModelQuantizationNVFP4, metadata.Quantization,
		"sanity: spec.Quantization should also be set from the same hf_quant_config.json")
	var snapshot modelConfigurationSnapshot
	require.NoError(t, json.Unmarshal(metadata.ModelConfiguration, &snapshot))
	assert.Equal(t, int64(164), snapshot.ModelSizeBytes) // 64 F16 bytes + 64 NVFP4 bytes + 36 scale bytes.
}

func TestParseModelConfigMixedPrecisionWeightSize(t *testing.T) {
	parser := NewModelConfigParser(zap.NewNop().Sugar())
	files := []ModelConfigFileInput{
		{Path: DefaultConfigFileName, Data: []byte(`{"model_type":"llama","dtype":"float32",
			"quantization_config":{"quant_method":"gptq","bits":8,"modules_to_not_convert":["lm_head"]}}`)},
		{Path: modelconfig.SafetensorsIndexFileName, Data: []byte(`{"weight_map":{
			"proj.qweight":"a.safetensors","lm_head.weight":"b.safetensors"}}`)},
		{Path: "a.safetensors", Data: safetensorsHeaderBytesForTest(t, map[string]map[string]any{
			"proj.qweight": {"shape": []int64{25}, "dtype": "I32", "data_offsets": []int64{0, 100}},
		})},
		{Path: "b.safetensors", Data: safetensorsHeaderBytesForTest(t, map[string]map[string]any{
			"lm_head.weight": {"shape": []int64{100}, "dtype": "BF16", "data_offsets": []int64{0, 200}},
		})},
	}
	dir := t.TempDir()
	for _, file := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, file.Path), file.Data, 0o600))
	}
	model, err := modelconfig.LoadModelConfig(filepath.Join(dir, DefaultConfigFileName))
	require.NoError(t, err)
	assert.Equal(t, int64(300), model.GetModelSizeBytes())

	fromDir, err := parser.ParseModelConfig(dir, nil, nil)
	require.NoError(t, err)
	fromFiles, err := parser.ParseModelConfigFromFiles(context.Background(), files, nil, nil)
	require.NoError(t, err)
	for _, metadata := range []*ModelMetadata{fromDir, fromFiles} {
		var snapshot modelConfigurationSnapshot
		require.NoError(t, json.Unmarshal(metadata.ModelConfiguration, &snapshot))
		assert.Equal(t, "200", metadata.ModelParameterSize)
		assert.Equal(t, int64(300), snapshot.ModelSizeBytes) // 100 packed INT8 + 100 excluded BF16.
	}
}

func TestParseModelConfigDir_HFQuantConfigFallbackFromDisk(t *testing.T) {
	// PVC agent path: model dir on disk has config.json (no
	// quantization_config) + hf_quant_config.json (NVFP4).
	// ParseModelConfig is the function the agent's
	// MetadataExtractor calls; this proves the fallback wiring works
	// when the file lives on a real filesystem (not just in-memory
	// inputs through ParseModelConfigFromFiles).
	tempDir, err := os.MkdirTemp("", "hf-quant-fallback")
	require.NoError(t, err)
	defer os.RemoveAll(tempDir)

	require.NoError(t, os.WriteFile(
		filepath.Join(tempDir, DefaultConfigFileName),
		[]byte(`{"model_type":"examplemoe_text","architectures":["ExampleMoeForCausalLM"],"max_position_embeddings":32768}`),
		0o644,
	))
	require.NoError(t, os.WriteFile(
		filepath.Join(tempDir, modelconfig.HFQuantConfigFileName),
		[]byte(`{"quant_method":"modelopt","quantization":{"quant_algo":"NVFP4","group_size":16}}`),
		0o644,
	))

	logger, _ := zap.NewDevelopment()
	parser := &ModelConfigParser{
		logger:          logger.Sugar(),
		loadModelConfig: modelconfig.LoadModelConfig,
	}

	metadata, err := parser.ParseModelConfig(tempDir, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, metadata)
	assert.Equal(t, v1beta1.ModelQuantizationNVFP4, metadata.Quantization,
		"hf_quant_config.json on disk should populate metadata.Quantization via ParseModelConfig")
}

func TestParseModelConfigFromFiles_HFQuantConfigFallback(t *testing.T) {
	// config.json without a quantization_config block + a sibling
	// hf_quant_config.json with NVFP4 → metadata.Quantization should
	// pick up NVFP4 from the hf_quant_config fallback path.
	logger := zap.NewNop().Sugar()
	parser := &ModelConfigParser{
		logger:          logger,
		loadModelConfig: modelconfig.LoadModelConfig,
	}

	configJSON := []byte(`{"model_type":"examplemoe_text","architectures":["ExampleMoeForCausalLM"],"max_position_embeddings":32768}`)
	hfQuantJSON := []byte(`{"quant_method":"modelopt","quantization":{"quant_algo":"NVFP4","group_size":16,"kv_cache_quant_algo":"FP8"}}`)

	files := []ModelConfigFileInput{
		{Path: DefaultConfigFileName, Data: configJSON},
		{Path: modelconfig.HFQuantConfigFileName, Data: hfQuantJSON},
	}

	metadata, err := parser.ParseModelConfigFromFiles(context.Background(), files, nil, nil)
	assert.NoError(t, err)
	if assert.NotNil(t, metadata) {
		assert.Equal(t, v1beta1.ModelQuantizationNVFP4, metadata.Quantization,
			"hf_quant_config.json's NVFP4 should populate metadata.Quantization when config.json has no quantization_config")
	}
}

func TestParseModelConfigFromFiles_StandaloneHFQuantConfigWinsOverEmbedded(t *testing.T) {
	// Standalone hf_quant_config.json + embedded quantization_config:
	// standalone is the higher-priority signal (richer schema —
	// group_size, kv_cache_quant_algo, etc.), and unifying spec.Quantization
	// with the safetensors counting source prevents NVFP4-count +
	// FP8-spec asymmetry on models that ship both.
	logger := zap.NewNop().Sugar()
	parser := &ModelConfigParser{
		logger:          logger,
		loadModelConfig: modelconfig.LoadModelConfig,
	}

	configJSON := []byte(`{
		"model_type":"llama",
		"architectures":["LlamaForCausalLM"],
		"max_position_embeddings":4096,
		"hidden_size":2, "num_hidden_layers":1,
		"quantization_config":{"quant_method":"fp8"}
	}`)
	hfQuantJSON := []byte(`{"quant_method":"modelopt","quantization":{"quant_algo":"NVFP4"}}`)

	files := []ModelConfigFileInput{
		{Path: DefaultConfigFileName, Data: configJSON},
		{Path: modelconfig.HFQuantConfigFileName, Data: hfQuantJSON},
	}

	metadata, err := parser.ParseModelConfigFromFiles(context.Background(), files, nil, nil)
	assert.NoError(t, err)
	if assert.NotNil(t, metadata) {
		assert.Equal(t, v1beta1.ModelQuantizationNVFP4, metadata.Quantization,
			"standalone hf_quant_config.json must win — same source as parameter counting, no spec/count divergence")
	}
	checkModelSize(t, files, DefaultConfigFileName, 24) // 48 parameters at 4 bits.
}

func TestParseModelConfigFromFiles_EmbeddedQuantConfigDrivesParameterCount(t *testing.T) {
	// HF-native path: config.json has quantization_config: {quant_method: mxfp4,
	// modules_to_not_convert: ["lm_head"]}, NO standalone hf_quant_config.json.
	// Verifies the embedded fallback synthesizes an HFQuantConfig and the
	// safetensors counting picks up the 2x MXFP4 multiplier on the U8 tensor.
	logger := zap.NewNop().Sugar()
	parser := &ModelConfigParser{
		logger:          logger,
		loadModelConfig: modelconfig.LoadModelConfig,
	}

	// Tensors:
	//   lm_head.weight:                  F16 [4, 8] = 32 params, EXCLUDED → naive
	//   model.layers.5.mlp.gate_up.weight: U8 [8, 8] = 64 storage, MXFP4 → ×2 = 128 logical
	// Quant-aware total: 32 + 128 = 160. Naive baseline: 32 + 64 = 96.
	safetensorsBytes := safetensorsHeaderBytesForTest(t, map[string]map[string]any{
		"lm_head.weight": {
			"shape": []int64{4, 8}, "dtype": "F16", "data_offsets": []int64{0, 64},
		},
		"model.layers.5.mlp.gate_up.weight": {
			"shape": []int64{8, 8}, "dtype": "U8", "data_offsets": []int64{0, 64},
		},
	})

	files := []ModelConfigFileInput{
		{Path: DefaultConfigFileName, Data: []byte(`{
			"model_type": "gpt_oss",
			"architectures": ["GptOssForCausalLM"],
			"quantization_config": {
				"quant_method": "mxfp4",
				"modules_to_not_convert": ["lm_head"]
			}
		}`)},
		{Path: "model.safetensors", Data: safetensorsBytes},
		// NO hf_quant_config.json — the embedded quantization_config
		// alone must drive the quant-aware counting path.
	}

	metadata, err := parser.ParseModelConfigFromFiles(context.Background(), files, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, metadata)

	assert.Equal(t, modelconfig.FormatParamCount(160), metadata.ModelParameterSize,
		"embedded quantization_config (mxfp4) must trigger quant-aware counting just like standalone hf_quant_config.json")
	assert.Equal(t, v1beta1.ModelQuantizationMXFP4, metadata.Quantization,
		"sanity: spec.Quantization should also be set from the embedded block")
}

func TestParseModelConfigFromFiles_CompressedTensorsPackedInt4Count(t *testing.T) {
	// compressed-tensors W4A16 declares its weight width only inside
	// config_groups. weight_packed is I32 holding 8 int4 weights per
	// element, so the logical count is 8x the stored one.
	logger := zap.NewNop().Sugar()
	parser := &ModelConfigParser{
		logger:          logger,
		loadModelConfig: modelconfig.LoadModelConfig,
	}

	// Tensors:
	//   lm_head.weight:                       BF16 [4, 8] = 32 params, ignored → naive
	//   model.layers.0.mlp.down_proj.weight_packed: I32 [8, 2] = 16 storage → ×8 = 128
	//   model.layers.0.mlp.down_proj.weight_scale:  BF16 [8, 1], skipped
	//   model.layers.0.mlp.down_proj.weight_shape:  I64 [2], skipped
	// Quant-aware total: 32 + 128 = 160.
	safetensorsBytes := safetensorsHeaderBytesForTest(t, map[string]map[string]any{
		"lm_head.weight": {
			"shape": []int64{4, 8}, "dtype": "BF16", "data_offsets": []int64{0, 64},
		},
		"model.layers.0.mlp.down_proj.weight_packed": {
			"shape": []int64{8, 2}, "dtype": "I32", "data_offsets": []int64{64, 128},
		},
		"model.layers.0.mlp.down_proj.weight_scale": {
			"shape": []int64{8, 1}, "dtype": "BF16", "data_offsets": []int64{128, 144},
		},
		"model.layers.0.mlp.down_proj.weight_shape": {
			"shape": []int64{2}, "dtype": "I64", "data_offsets": []int64{144, 160},
		},
	})

	files := []ModelConfigFileInput{
		{Path: DefaultConfigFileName, Data: []byte(`{
			"model_type": "qwen2",
			"architectures": ["Qwen2ForCausalLM"],
			"torch_dtype": "bfloat16",
			"quantization_config": {
				"quant_method": "compressed-tensors",
				"format": "pack-quantized",
				"ignore": ["lm_head"],
				"config_groups": {
					"group_0": {
						"targets": ["Linear"],
						"weights": {"num_bits": 4, "type": "int", "strategy": "group", "group_size": 128}
					}
				}
			}
		}`)},
		{Path: "model.safetensors", Data: safetensorsBytes},
	}

	metadata, err := parser.ParseModelConfigFromFiles(context.Background(), files, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, metadata)

	assert.Equal(t, modelconfig.FormatParamCount(160), metadata.ModelParameterSize)
	assert.Equal(t, v1beta1.ModelQuantizationCompressedTensors, metadata.Quantization,
		"the label stays the container format")
}

func TestParseModelConfigFromFiles_HFQuantConfigUnknownAlgoLeavesEmpty(t *testing.T) {
	// hf_quant_config.json with a quant_algo OME doesn't recognize
	// (e.g., a future format) → metadata.Quantization stays empty.
	// The parser should NOT write a placeholder enum value for an
	// unknown algorithm — operators should see "unset" and fix the
	// CR by hand, not see a misleading value that suggests OME knows
	// what's going on.
	logger := zap.NewNop().Sugar()
	parser := &ModelConfigParser{
		logger:          logger,
		loadModelConfig: modelconfig.LoadModelConfig,
	}

	configJSON := []byte(`{"model_type":"llama","architectures":["LlamaForCausalLM"]}`)
	hfQuantJSON := []byte(`{"quant_method":"modelopt","quantization":{"quant_algo":"some-future-format-ome-doesnt-know"}}`)

	files := []ModelConfigFileInput{
		{Path: DefaultConfigFileName, Data: configJSON},
		{Path: modelconfig.HFQuantConfigFileName, Data: hfQuantJSON},
	}

	metadata, err := parser.ParseModelConfigFromFiles(context.Background(), files, nil, nil)
	assert.NoError(t, err)
	if assert.NotNil(t, metadata) {
		assert.Equal(t, v1beta1.ModelQuantization(""), metadata.Quantization,
			"unknown quant_algo must NOT map to a placeholder enum value")
	}
}

// qwen3EmbeddingConfigJSON is the config.json of a decoder-based embedding
// model: the same shape as a causal LM, told apart only by the
// config_sentence_transformers.json shipped beside it.
var qwen3EmbeddingConfigJSON = []byte(`{"model_type":"qwen3","architectures":["Qwen3ForCausalLM"],"max_position_embeddings":40960}`)

func TestParseModelConfigDir_SentenceTransformersEmbedding(t *testing.T) {
	// PVC agent path: the model dir on disk holds config.json and
	// config_sentence_transformers.json. ParseModelConfig must read the
	// latter to classify the model as an embedding model.
	tempDir, err := os.MkdirTemp("", "sentence-transformers")
	require.NoError(t, err)
	defer os.RemoveAll(tempDir)

	require.NoError(t, os.WriteFile(
		filepath.Join(tempDir, DefaultConfigFileName),
		qwen3EmbeddingConfigJSON,
		0o644,
	))
	require.NoError(t, os.WriteFile(
		filepath.Join(tempDir, modelconfig.SentenceTransformersConfigFileName),
		[]byte(`{"similarity_fn_name":"cosine"}`),
		0o644,
	))

	logger := zap.NewNop().Sugar()
	parser := &ModelConfigParser{
		logger:          logger,
		loadModelConfig: modelconfig.LoadModelConfig,
	}

	metadata, err := parser.ParseModelConfig(tempDir, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, metadata)
	assert.Equal(t, []string{string(v1beta1.ModelCapabilityEmbedding)}, metadata.ModelCapabilities,
		"config_sentence_transformers.json on disk should classify the model as an embedding model")
}

func TestParseModelConfigFromFiles_SentenceTransformersEmbedding(t *testing.T) {
	// In-memory path: config_sentence_transformers.json describes only
	// the config.json in its own directory, so it rides along with the
	// chosen config.json and counts for nothing anywhere else.
	cases := []struct {
		name        string
		sidecarPath string
		want        v1beta1.ModelCapability
	}{
		{
			name:        "beside config.json",
			sidecarPath: modelconfig.SentenceTransformersConfigFileName,
			want:        v1beta1.ModelCapabilityEmbedding,
		},
		{
			name:        "in another directory",
			sidecarPath: "other/" + modelconfig.SentenceTransformersConfigFileName,
			want:        v1beta1.ModelCapabilityTextToText,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parser := &ModelConfigParser{logger: zap.NewNop().Sugar()}
			files := []ModelConfigFileInput{
				{Path: DefaultConfigFileName, Data: qwen3EmbeddingConfigJSON},
				{Path: tc.sidecarPath, Data: []byte(`{"similarity_fn_name":"cosine"}`)},
			}

			metadata, err := parser.ParseModelConfigFromFiles(context.Background(), files, nil, nil)
			require.NoError(t, err)
			require.NotNil(t, metadata)
			assert.Equal(t, []string{string(tc.want)}, metadata.ModelCapabilities)
		})
	}
}

func TestParseModelConfigFromFiles_PrefersRootConfig(t *testing.T) {
	// sentence-transformers repos keep each module in a numbered folder
	// with its own config.json. 1_Pooling/config.json sorts before the
	// model's config.json but is not a model config.
	parser := &ModelConfigParser{logger: zap.NewNop().Sugar()}
	files := []ModelConfigFileInput{
		{Path: DefaultConfigFileName, Data: qwen3EmbeddingConfigJSON},
		{Path: "1_Pooling/" + DefaultConfigFileName, Data: []byte(`{"word_embedding_dimension":4096,"pooling_mode_lasttoken":true}`)},
		{Path: modelconfig.SentenceTransformersConfigFileName, Data: []byte(`{"similarity_fn_name":"cosine"}`)},
	}

	metadata, err := parser.ParseModelConfigFromFiles(context.Background(), files, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, metadata)
	assert.Equal(t, "Qwen3ForCausalLM", metadata.ModelArchitecture,
		"the model's own config.json must win over a module folder's")
	assert.Equal(t, []string{string(v1beta1.ModelCapabilityEmbedding)}, metadata.ModelCapabilities)
}

func TestParseModelConfigFromFiles_CountsOnlyConfigDirectory(t *testing.T) {
	tensor := func(rows int64) []byte {
		return safetensorsHeaderBytesForTest(t, map[string]map[string]any{
			"w": {"shape": []int64{rows, 10}, "dtype": "F16", "data_offsets": []int64{0, rows * 20}},
		})
	}
	config := []byte(`{"model_type":"llama","architectures":["LlamaForCausalLM"]}`)
	cases := []struct {
		name  string
		files []ModelConfigFileInput
	}{
		{
			name: "unindexed weights in a subfolder",
			files: []ModelConfigFileInput{
				{Path: "config.json", Data: config},
				{Path: "model.safetensors", Data: tensor(10)},
				{Path: "lora/adapter_model.safetensors", Data: tensor(5)},
			},
		},
		{
			name: "subfolder index sorts before the model index",
			files: []ModelConfigFileInput{
				{Path: "config.json", Data: config},
				{Path: "model.safetensors.index.json", Data: []byte(`{"weight_map":{"w":"model.safetensors"}}`)},
				{Path: "model.safetensors", Data: tensor(10)},
				{Path: "a/model.safetensors.index.json", Data: []byte(`{"weight_map":{"w":"s.safetensors"}}`)},
				{Path: "a/s.safetensors", Data: tensor(5)},
			},
		},
		{
			name: "config and weights in the same subfolder",
			files: []ModelConfigFileInput{
				{Path: "model/config.json", Data: config},
				{Path: "model/model.safetensors", Data: tensor(10)},
				{Path: "other/adapter_model.safetensors", Data: tensor(5)},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parser := &ModelConfigParser{logger: zap.NewNop().Sugar()}
			metadata, err := parser.ParseModelConfigFromFiles(context.Background(), tc.files, nil, nil)
			require.NoError(t, err)
			require.NotNil(t, metadata)
			assert.Equal(t, "100", metadata.ModelParameterSize)
		})
	}
}

func TestSplitModelConfigFileInputs_PrefersFileNearestRoot(t *testing.T) {
	// Among in-memory inputs that share a base name, the one nearest the
	// model root wins: root, then the common subdirectories in order,
	// then any other folder, shallowest first; ties keep sort order.
	cases := []struct {
		name      string
		paths     []string
		wantInput string // path of the returned model_index.json or config.json
		wantQuant string // path of the hf_quant_config.json whose data is returned
	}{
		{
			name:      "root config.json beats a module folder that sorts first",
			paths:     []string{"1_Pooling/config.json", "config.json"},
			wantInput: "config.json",
		},
		{
			name:      "common subdirectory beats other folders",
			paths:     []string{"1_Pooling/config.json", "model/config.json"},
			wantInput: "model/config.json",
		},
		{
			name:      "shallower folder beats deeper folder",
			paths:     []string{"a/b/config.json", "z/config.json"},
			wantInput: "z/config.json",
		},
		{
			name:      "same depth keeps sort order",
			paths:     []string{"b/config.json", "a/config.json"},
			wantInput: "a/config.json",
		},
		{
			name:      "root model_index.json beats a subfolder",
			paths:     []string{"a/model_index.json", "model_index.json"},
			wantInput: "model_index.json",
		},
		{
			name:      "root hf_quant_config.json beats a subfolder",
			paths:     []string{"a/hf_quant_config.json", "config.json", "hf_quant_config.json"},
			wantInput: "config.json",
			wantQuant: "hf_quant_config.json",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			files := make([]ModelConfigFileInput, 0, len(tc.paths))
			for _, p := range tc.paths {
				// Each file holds its own path, so the test can tell which one won.
				files = append(files, ModelConfigFileInput{Path: p, Data: []byte(p)})
			}

			input, _, hfQuantConfig, err := splitModelConfigFileInputs(context.Background(), files)
			require.NoError(t, err)
			require.NotNil(t, input)
			assert.Equal(t, tc.wantInput, input.Path)
			assert.Equal(t, tc.wantQuant, string(hfQuantConfig))
		})
	}
}

func TestParseModelConfigFromFilesRejectsEscapingPath(t *testing.T) {
	logger := zap.NewNop().Sugar()
	parser := &ModelConfigParser{logger: logger}

	metadata, err := parser.ParseModelConfigFromFiles(context.Background(), []ModelConfigFileInput{
		{Path: "../config.json", Data: []byte(`{}`)},
	}, nil, nil)

	assert.Error(t, err)
	assert.Nil(t, metadata)
	assert.Contains(t, err.Error(), "must stay under model root")
}

func TestParseModelConfigFromFilesKeepsErrorCauses(t *testing.T) {
	parser := NewModelConfigParser(zap.NewNop().Sugar())
	t.Run("cancelled file selection", func(t *testing.T) {
		fileContext, cancel := context.WithCancel(t.Context())
		cancel()
		files := []ModelConfigFileInput{{Path: DefaultConfigFileName}}
		metadata, err := parser.ParseModelConfigFromFiles(fileContext, files, nil, nil)
		require.Nil(t, metadata)
		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("malformed configuration in a subdirectory", func(t *testing.T) {
		files := []ModelConfigFileInput{{Path: "model/config.json", Data: []byte(`{`)}}
		metadata, err := parser.ParseModelConfigFromFiles(t.Context(), files, nil, nil)
		require.Nil(t, metadata)
		require.EqualError(t, err, "parse model config model/config.json: failed to parse config JSON from 'model/config.json': unexpected end of JSON input")
		var syntaxError *json.SyntaxError
		require.ErrorAs(t, err, &syntaxError)
	})
	t.Run("short weight header", func(t *testing.T) {
		files := []ModelConfigFileInput{
			{Path: DefaultConfigFileName, Data: []byte(`{"model_type":"llama"}`)},
			{Path: "model.safetensors", Data: []byte{1, 2}},
		}
		base := &v1beta1.BaseModel{}
		before := base.DeepCopy()
		metadata, err := parser.ParseModelConfigFromFiles(t.Context(), files, base, nil)
		require.Nil(t, metadata)
		require.EqualError(t, err, "parse safetensors metadata from file inputs: failed to parse safetensors file 'model.safetensors': read header length from model.safetensors: unexpected EOF")
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Equal(t, before, base)
	})
}

func mustReadTestFile(t *testing.T, filePath string) []byte {
	t.Helper()

	data, err := os.ReadFile(filePath)
	assert.NoError(t, err)
	return data
}

func mustReadSafetensorsHeader(t *testing.T, filePath string) []byte {
	t.Helper()

	file, err := os.Open(filePath)
	assert.NoError(t, err)
	defer func() {
		assert.NoError(t, file.Close())
	}()

	headerLenBytes := make([]byte, 8)
	_, err = io.ReadFull(file, headerLenBytes)
	assert.NoError(t, err)

	headerLen := binary.LittleEndian.Uint64(headerLenBytes)
	header := make([]byte, headerLen)
	_, err = io.ReadFull(file, header)
	assert.NoError(t, err)

	data := make([]byte, 0, 8+len(header))
	data = append(data, headerLenBytes...)
	data = append(data, header...)
	return data
}

func TestParseModelConfigFromFilesWarnsAboutOptionalQuantization(t *testing.T) {
	for _, test := range []struct {
		name           string
		configuration  string
		quantization   string
		wantWarning    bool
		wantParseError bool
	}{
		{"valid model and malformed quantization", string(lockValidConfig), "{", true, false},
		{"malformed model and malformed quantization", "{", "{", true, true},
		{"empty quantization file", string(lockValidConfig), "", false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			core, entries := observer.New(zap.WarnLevel)
			parser := NewModelConfigParser(zap.New(core).Sugar())
			files := []ModelConfigFileInput{
				{Path: DefaultConfigFileName, Data: []byte(test.configuration)},
				{Path: modelconfig.HFQuantConfigFileName, Data: []byte(test.quantization)},
			}
			metadata, err := parser.ParseModelConfigFromFiles(t.Context(), files, nil, nil)
			if test.wantParseError {
				require.Error(t, err)
				require.Nil(t, metadata)
			} else {
				require.NoError(t, err)
				require.NotNil(t, metadata)
			}
			if !test.wantWarning {
				require.Zero(t, entries.Len())
				return
			}
			messages := entries.All()
			require.Len(t, messages, 1)
			assert.Equal(t, zap.WarnLevel, messages[0].Level)
			assert.Equal(t, "parse hf_quant_config.json failed", messages[0].Message)
			assert.Equal(t, "parse hf_quant_config.json: unexpected end of JSON input", messages[0].ContextMap()["error"])
		})
	}
}

// syntheticQuantConfig wraps a bare quant_method string in the unified
// HFQuantConfig shape so TestExtractModelMetadataFromHF (which mocks
// only the legacy GetQuantizationType()) can still drive the new
// applyQuantizationFromConfig path. Returns nil for the unquantized
// case so the helper is a no-op.
func syntheticQuantConfig(quantMethod string) *modelconfig.HFQuantConfig {
	if quantMethod == "" {
		return nil
	}
	return &modelconfig.HFQuantConfig{
		Quantization: modelconfig.HFQuantConfigDetails{QuantAlgo: quantMethod},
	}
}

// TestUpdateModelSpecPreservesModelConfiguration guards the preserve-if-unset
// contract for the ModelConfiguration RawExtension. It is stored as a
// preserve-unknown-fields field, so the apiserver serves it with sorted keys
// while the parser emits struct-declaration order — byte-comparing the two would
// never match and would rewrite the spec every reconcile. This locks in that an
// already-set ModelConfiguration is NOT overwritten on a byte difference.
func TestUpdateModelSpecPreservesModelConfiguration(t *testing.T) {
	parser := &ModelConfigParser{logger: zap.NewNop().Sugar()}

	// Same content, different byte order: sorted keys (apiserver) vs struct order (parser).
	storedConfig := []byte(`{"architecture":"llama","model_type":"llama"}`)
	parsedConfig := []byte(`{"model_type":"llama","architecture":"llama"}`)

	// Fully-parsed spec: every field metadata provides is already set, so
	// preserve-if-unset must leave everything untouched and report no change.
	existingType := "llama"
	existingArch := "LlamaForCausalLM"
	existingSize := "7B"
	existingMaxTokens := int32(4096)
	spec := &v1beta1.BaseModelSpec{
		ModelType:          &existingType,
		ModelArchitecture:  &existingArch,
		ModelParameterSize: &existingSize,
		MaxTokens:          &existingMaxTokens,
		ModelCapabilities:  []string{"CAP"},
		ModelFramework:     &v1beta1.ModelFrameworkSpec{Name: "transformers"},
		ModelFormat:        v1beta1.ModelFormat{Name: "safetensors"},
		DiffusionPipeline:  &v1beta1.DiffusionPipelineSpec{},
	}
	spec.ModelConfiguration.Raw = storedConfig

	// Metadata carries a byte-different ModelConfiguration (and other values that
	// must be ignored because the corresponding spec fields are already set).
	metadata := ModelMetadata{
		ModelType:          "changed",
		ModelArchitecture:  "changed",
		ModelParameterSize: "13B",
		MaxTokens:          8192,
		ModelCapabilities:  []string{"OTHER"},
		ModelConfiguration: parsedConfig,
	}

	updated := parser.updateModelSpec(spec, metadata)

	assert.False(t, updated, "updateModelSpec must report no change when all fields are already set")
	assert.Equal(t, storedConfig, spec.ModelConfiguration.Raw,
		"ModelConfiguration must be preserved, not overwritten on a byte difference")
}

// TestUpdateFieldLeavesANilPointerUnwritten: a nil framework or pipeline
// pointer in the parsed metadata is nothing to write, so the field stays
// unset and no change is reported.
func TestUpdateFieldLeavesANilPointerUnwritten(t *testing.T) {
	spec := &v1beta1.BaseModelSpec{}
	var framework *v1beta1.ModelFrameworkSpec
	var pipeline *v1beta1.DiffusionPipelineSpec

	assert.False(t, updateField(&spec.ModelFramework, framework), "a nil framework must not count as a change")
	assert.Nil(t, spec.ModelFramework)
	assert.False(t, updateField(&spec.DiffusionPipeline, pipeline), "a nil pipeline must not count as a change")
	assert.Nil(t, spec.DiffusionPipeline)
}

// TestApplyModelMetadataTwiceReportsNoSecondChange: metadata without a
// framework or a pipeline fills the spec once; applying it again changes
// nothing.
func TestApplyModelMetadataTwiceReportsNoSecondChange(t *testing.T) {
	parser := &ModelConfigParser{logger: zap.NewNop().Sugar()}
	spec := &v1beta1.BaseModelSpec{}
	metadata := ModelMetadata{
		ModelType:         "llama",
		ModelArchitecture: "LlamaForCausalLM",
		ModelFormat:       v1beta1.ModelFormat{Name: "safetensors"},
		MaxTokens:         4096,
	}

	assert.True(t, parser.ApplyModelMetadata(spec, metadata), "the first apply fills the unset fields")
	assert.False(t, parser.ApplyModelMetadata(spec, metadata), "the second apply of the same metadata must report no change")
	assert.Nil(t, spec.ModelFramework)
	assert.Nil(t, spec.DiffusionPipeline)
}

type fieldUpdateCase[T any] struct {
	name    string
	current T
	parsed  any
	want    T
	changed bool
}

// checkFieldUpdates checks both the stored value and the change reported to the caller.
func checkFieldUpdates[T any](t *testing.T, cases []fieldUpdateCase[T]) {
	t.Helper()
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.changed, updateField(&test.current, test.parsed))
			require.Equal(t, test.want, test.current)
		})
	}
}

// TestUpdateFieldScalarValues checks which parsed values can fill an unset scalar field.
func TestUpdateFieldScalarValues(t *testing.T) {
	checkFieldUpdates(t, []fieldUpdateCase[*string]{
		{"empty text fills an unset field", nil, "", new(""), true},
		{"missing text leaves the field unset", nil, nil, nil, false},
		{"stored empty text skips the parsed value", new(""), 1, new(""), false},
	})
	checkFieldUpdates(t, []fieldUpdateCase[*int32]{
		{"one token fills an unset limit", nil, int32(1), new(int32(1)), true},
		{"zero tokens leave the limit unset", nil, int32(0), nil, false},
		{"negative tokens leave the limit unset", nil, int32(-1), nil, false},
		{"a different number type leaves the limit unset", nil, int64(2), nil, false},
		{"a stored limit of zero stays set", new(int32(0)), int32(2), new(int32(0)), false},
	})
	quantization := v1beta1.ModelQuantization("example")
	checkFieldUpdates(t, []fieldUpdateCase[*v1beta1.ModelQuantization]{
		{"any named quantization fills an unset field", nil, quantization, &quantization, true},
		{"empty quantization leaves the field unset", nil, v1beta1.ModelQuantization(""), nil, false},
		{"stored empty quantization skips the parsed value", new(v1beta1.ModelQuantization("")), nil, new(v1beta1.ModelQuantization("")), false},
	})
	checkFieldUpdates(t, []fieldUpdateCase[bool]{
		{"an unsupported field keeps its value", true, false, true, false},
	})
}

// TestUpdateFieldModelSettings checks when a format, framework or pipeline can be filled.
func TestUpdateFieldModelSettings(t *testing.T) {
	format := v1beta1.ModelFormat{Name: "example", Version: new("2"), Weight: 3}
	checkFieldUpdates(t, []fieldUpdateCase[v1beta1.ModelFormat]{
		{"a format without a name takes all parsed fields", v1beta1.ModelFormat{Weight: 4, Operator: new(v1beta1.RuntimeSelectorOpEqual)}, format, format, true},
		{"an empty format still counts as a write", v1beta1.ModelFormat{}, v1beta1.ModelFormat{}, v1beta1.ModelFormat{}, true},
		{"a named format skips the parsed value", format, nil, format, false},
	})
	framework := &v1beta1.ModelFrameworkSpec{Name: "example"}
	checkFieldUpdates(t, []fieldUpdateCase[*v1beta1.ModelFrameworkSpec]{
		{"a stored framework keeps its settings", &v1beta1.ModelFrameworkSpec{}, framework, &v1beta1.ModelFrameworkSpec{}, false},
		{"a different type leaves the framework unset", nil, "example", nil, false},
	})
	pipeline := &v1beta1.DiffusionPipelineSpec{ClassName: new("example")}
	checkFieldUpdates(t, []fieldUpdateCase[*v1beta1.DiffusionPipelineSpec]{
		{"a stored pipeline keeps its settings", &v1beta1.DiffusionPipelineSpec{}, pipeline, &v1beta1.DiffusionPipelineSpec{}, false},
		{"a different type leaves the pipeline unset", nil, framework, nil, false},
	})
}

// TestUpdateFieldEmptyLists checks which empty lists keep their original storage.
func TestUpdateFieldEmptyLists(t *testing.T) {
	checkFieldUpdates(t, []fieldUpdateCase[[]string]{
		{"a nil list takes one entry", nil, []string{"one"}, []string{"one"}, true},
		{"an empty list takes the parsed entries", []string{}, []string{"one", "two"}, []string{"one", "two"}, true},
		{"an empty source keeps a nil list", nil, []string{}, nil, false},
		{"a nil source keeps an empty list", []string{}, []string(nil), []string{}, false},
		{"an existing entry skips the parsed value", []string{"one"}, nil, []string{"one"}, false},
	})
	raw := runtime.RawExtension{Raw: []byte("a")}
	empty := runtime.RawExtension{Raw: []byte{}}
	checkFieldUpdates(t, []fieldUpdateCase[runtime.RawExtension]{
		{"one byte fills an empty configuration", empty, []byte("a"), raw, true},
		{"missing data keeps an empty configuration", empty, nil, empty, false},
		{"a nil byte slice leaves the configuration unset", runtime.RawExtension{}, []byte(nil), runtime.RawExtension{}, false},
		{"an empty byte slice leaves the configuration unset", runtime.RawExtension{}, []byte{}, runtime.RawExtension{}, false},
		{"stored bytes skip the parsed value", raw, "other", raw, false},
	})
}

// TestUpdateFieldSharesParsedModelSettings checks which settings refer back to the parsed data.
func TestUpdateFieldSharesParsedModelSettings(t *testing.T) {
	var spec v1beta1.BaseModelSpec
	framework := &v1beta1.ModelFrameworkSpec{}
	require.True(t, updateField(&spec.ModelFramework, framework))
	require.Same(t, framework, spec.ModelFramework)

	pipeline := &v1beta1.DiffusionPipelineSpec{}
	require.True(t, updateField(&spec.DiffusionPipeline, pipeline))
	require.Same(t, pipeline, spec.DiffusionPipeline)

	values := []string{"one", "two"}
	require.True(t, updateField(&spec.ModelCapabilities, values[:1]))
	require.Same(t, &values[0], &spec.ModelCapabilities[0])
	require.Equal(t, cap(values), cap(spec.ModelCapabilities))

	format := v1beta1.ModelFormat{Name: "example", Version: new("2"), Operator: new(v1beta1.RuntimeSelectorOpGreaterThan)}
	require.True(t, updateField(&spec.ModelFormat, format))
	require.Same(t, format.Version, spec.ModelFormat.Version)
	require.Same(t, format.Operator, spec.ModelFormat.Operator)
}

// TestUpdateFieldCopiesConfigurationBytes checks that the model owns its configuration bytes.
func TestUpdateFieldCopiesConfigurationBytes(t *testing.T) {
	storage := []byte("stored")
	object := &runtime.Unknown{}
	field := runtime.RawExtension{Raw: storage[:0], Object: object}
	parsed := []byte("new")
	var unset runtime.RawExtension

	require.True(t, updateField(&unset, parsed))
	require.True(t, updateField(&field, parsed))
	require.Same(t, &storage[0], &field.Raw[0])
	parsed[0] = 'x'
	require.Equal(t, []byte("new"), unset.Raw)
	require.Equal(t, []byte("new"), field.Raw)
	require.Same(t, object, field.Object)
}

// TestUpdateFieldRejectsWrongValueTypes checks the fields that require a matching parsed type.
func TestUpdateFieldRejectsWrongValueTypes(t *testing.T) {
	cases := []struct {
		name   string
		field  any
		parsed any
	}{
		{"unset text requires a string", new(*string), (*string)(nil)},
		{"an empty list requires a string slice", new([]string), nil},
		{"an unnamed format requires a model format", new(v1beta1.ModelFormat), nil},
		{"unset quantization requires a quantization value", new(*v1beta1.ModelQuantization), "example"},
		{"an empty configuration requires bytes", new(runtime.RawExtension), "bytes"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			require.Panics(t, func() { updateField(test.field, test.parsed) })
		})
	}
}

// TestUpdateFieldMissingDestination checks when the parser first reads the destination.
func TestUpdateFieldMissingDestination(t *testing.T) {
	cases := []struct {
		name   string
		field  any
		parsed any
		panics bool
	}{
		{"missing field type skips the value", nil, 1, false},
		{"text reads the destination before the value", (**string)(nil), nil, true},
		{"a list reads the destination before the value", (*[]string)(nil), nil, true},
		{"a format reads the destination before the value", (*v1beta1.ModelFormat)(nil), nil, true},
		{"a token limit reads the destination before the value", (**int32)(nil), nil, true},
		{"quantization reads the destination before the value", (**v1beta1.ModelQuantization)(nil), nil, true},
		{"configuration reads the destination before the value", (*runtime.RawExtension)(nil), nil, true},
		{"a missing framework skips the destination", (**v1beta1.ModelFrameworkSpec)(nil), (*v1beta1.ModelFrameworkSpec)(nil), false},
		{"a supplied framework needs a destination", (**v1beta1.ModelFrameworkSpec)(nil), &v1beta1.ModelFrameworkSpec{}, true},
		{"a missing pipeline skips the destination", (**v1beta1.DiffusionPipelineSpec)(nil), (*v1beta1.DiffusionPipelineSpec)(nil), false},
		{"a supplied pipeline needs a destination", (**v1beta1.DiffusionPipelineSpec)(nil), &v1beta1.DiffusionPipelineSpec{}, true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if test.panics {
				require.Panics(t, func() { updateField(test.field, test.parsed) })
				return
			}
			require.False(t, updateField(test.field, test.parsed))
		})
	}
}

// TestSplitModelConfigFileInputsSelectsConfiguration checks which data survives competing file names.
func TestSplitModelConfigFileInputsSelectsConfiguration(t *testing.T) {
	manifest := ModelConfigFileInput{"nested/model_index.json", []byte("pipeline")}
	configuration := ModelConfigFileInput{"config.json", []byte("text")}
	quantization := ModelConfigFileInput{"other/hf_quant_config.json", []byte("quantization")}
	cases := []struct {
		name          string
		files         []ModelConfigFileInput
		configuration *modelconfig.ModelConfigInput
		quantization  []byte
	}{
		{"no files leave the configuration unset", nil, nil, nil},
		{"an unknown name leaves the configuration unset", []ModelConfigFileInput{{Path: "model.txt"}}, nil, nil},
		{"quantization can stand alone", []ModelConfigFileInput{quantization}, nil, quantization.Data},
		{"a nested manifest wins over a root configuration", []ModelConfigFileInput{configuration, manifest, {"nested/config_sentence_transformers.json", []byte("text settings")}, quantization},
			&modelconfig.ModelConfigInput{Path: manifest.Path, Data: manifest.Data}, quantization.Data},
		{"equal ranks keep the first sorted manifest and quantization", []ModelConfigFileInput{manifest, quantization, {"a/model_index.json", []byte("first")}, {"a/hf_quant_config.json", []byte("first quantization")}},
			&modelconfig.ModelConfigInput{Path: "a/model_index.json", Data: []byte("first")}, []byte("first quantization")},
		{"a selected empty file keeps its place", []ModelConfigFileInput{{Path: "hf_quant_config.json"}, quantization, {Path: "config.json"}, {"z/config.json", []byte("nested")}},
			&modelconfig.ModelConfigInput{Path: "config.json"}, nil},
	}
	var missingContext context.Context
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			got, weights, quantization, err := splitModelConfigFileInputs(missingContext, test.files)
			require.NoError(t, err)
			require.Equal(t, test.configuration, got)
			require.Equal(t, []modelconfig.SafetensorsFileInput{}, weights)
			require.Equal(t, test.quantization, quantization)
		})
	}
}

// TestSplitModelConfigFileInputsOrdersWeights checks cleaned paths, original data storage and the caller's file order.
func TestSplitModelConfigFileInputsOrdersWeights(t *testing.T) {
	files := []ModelConfigFileInput{
		{" /b//two.safetensors ", []byte("second")},
		{"a/model.safetensors.index.json", []byte("index")},
		{"a/../a/config.json", []byte("model")},
		{"a/config_sentence_transformers.json", []byte("settings")},
		{"b/hf_quant_config.json", []byte("quantization")},
		{"a/one.safetensors", nil},
		{"other.index.json", []byte("unknown")},
		{"other.safetensors/notes", []byte("unknown")},
	}
	original := slices.Clone(files)
	configuration, weights, quantization, err := splitModelConfigFileInputs(context.Background(), files)
	require.NoError(t, err)
	require.Equal(t, original, files)
	require.Equal(t, &modelconfig.ModelConfigInput{Path: "a/config.json", Data: files[2].Data, SentenceTransformersConfig: files[3].Data}, configuration)
	require.Equal(t, []modelconfig.SafetensorsFileInput{
		{Path: "a/model.safetensors.index.json", Data: files[1].Data},
		{Path: "a/one.safetensors"},
		{Path: "b/two.safetensors", Data: files[0].Data},
	}, weights)
	require.Equal(t, files[4].Data, quantization)
	require.Same(t, &files[0].Data[0], &weights[2].Data[0])
	require.Same(t, &files[1].Data[0], &weights[0].Data[0])
	require.Same(t, &files[2].Data[0], &configuration.Data[0])
	require.Same(t, &files[3].Data[0], &configuration.SentenceTransformersConfig[0])
	require.Same(t, &files[4].Data[0], &quantization[0])
}

// TestSplitModelConfigFileInputsKeepsWeightsWithoutConfiguration checks that each weight file is returned even when its path repeats.
func TestSplitModelConfigFileInputsKeepsWeightsWithoutConfiguration(t *testing.T) {
	files := []ModelConfigFileInput{
		{"./weights.safetensors", []byte("first")},
		{"weights.safetensors", []byte("second")},
	}
	configuration, weights, quantization, err := splitModelConfigFileInputs(context.Background(), files)
	require.NoError(t, err)
	require.Nil(t, configuration)
	require.Nil(t, quantization)
	require.Equal(t, []modelconfig.SafetensorsFileInput{
		{Path: "weights.safetensors", Data: files[0].Data},
		{Path: "weights.safetensors", Data: files[1].Data},
	}, weights)
}

// fileCheckContext cancels at a chosen call to Err so a test can interrupt either pass over the files.
type fileCheckContext struct {
	context.Context
	cancel   context.CancelFunc
	cancelAt int
	checks   int
}

// stopAtFileCheck returns the chosen context error starting at the given file check.
func stopAtFileCheck(t *testing.T, check int, reason error) *fileCheckContext {
	t.Helper()
	parent, cancel := context.WithCancelCause(context.Background())
	t.Cleanup(func() { cancel(nil) })
	return &fileCheckContext{Context: parent, cancel: func() { cancel(reason) }, cancelAt: check}
}

// Err counts each file check and reports cancellation from the chosen check onward.
func (fileContext *fileCheckContext) Err() error {
	fileContext.checks++
	if fileContext.checks == fileContext.cancelAt {
		fileContext.cancel()
	}
	return context.Cause(fileContext.Context)
}

// TestSplitModelConfigFileInputsChecksEachFile checks when cancellation wins and whether partial results escape.
func TestSplitModelConfigFileInputsChecksEachFile(t *testing.T) {
	files := []ModelConfigFileInput{{"a.safetensors", []byte("weights")}, {"config.json", []byte("model")}, {"hf_quant_config.json", []byte("quantization")}, {Path: "z.txt"}}
	cases := []struct {
		name     string
		files    []ModelConfigFileInput
		cancelAt int
		checks   int
	}{
		{"no files require no check", nil, 1, 0},
		{"cancellation wins before an invalid first path", []ModelConfigFileInput{{Path: ""}}, 1, 1},
		{"cancellation wins before an invalid second path", []ModelConfigFileInput{files[0], {Path: ".."}}, 2, 2},
		{"cancellation stops selection at its first file", files, 5, 5},
		{"cancellation discards all selected files", files, 8, 8},
		{"each file is checked twice", files, 9, 8},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			checkFileInterruption(t, test.files, test.cancelAt, test.checks, context.Canceled)
			checkFileInterruption(t, test.files, test.cancelAt, test.checks, context.DeadlineExceeded)
		})
	}
}

// checkFileInterruption checks the original error and all three results when a file check stops parsing.
func checkFileInterruption(t *testing.T, files []ModelConfigFileInput, stopAt, checks int, reason error) {
	t.Helper()
	fileContext := stopAtFileCheck(t, stopAt, reason)
	configuration, weights, quantization, err := splitModelConfigFileInputs(fileContext, files)
	require.Equal(t, checks, fileContext.checks)
	if stopAt > checks {
		require.NoError(t, err)
		return
	}
	require.Truef(t, err == reason, "file check %d returned %v, want %v", stopAt, err, reason)
	require.Nil(t, configuration)
	require.Nil(t, weights)
	require.Nil(t, quantization)
}

// TestSplitModelConfigFileInputsReportsFirstInvalidPath checks the exact error and all three returned values.
func TestSplitModelConfigFileInputsReportsFirstInvalidPath(t *testing.T) {
	cases := []struct {
		name    string
		path    string
		message string
	}{
		{"blank path", " ", "model parser input file path is required"},
		{"path cleans to a directory", "folder/..", `model parser input file path is invalid: "."`},
		{"path escapes the model", "/a/../../bad", `model parser input file path must stay under model root: "../bad"`},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			files := []ModelConfigFileInput{{Path: "a.safetensors"}, {Path: test.path}, {Path: ""}}
			fileContext := stopAtFileCheck(t, 3, context.Canceled)
			configuration, weights, quantization, err := splitModelConfigFileInputs(fileContext, files)
			require.Equal(t, 2, fileContext.checks)
			require.EqualError(t, err, test.message)
			require.Nil(t, configuration)
			require.Nil(t, weights)
			require.Nil(t, quantization)
		})
	}
}

func TestParseModelConfigFromFilesLockRules(t *testing.T) {
	cases := append(modelFileInputCases(t), modelFileParsingCases(t)...)
	cases = append(cases, manifestAndModelFieldCases(t)...)
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			runFromFilesLockCase(t, test)
		})
	}
}

type fromFilesLockCase struct {
	name          string
	files         []ModelConfigFileInput
	skipBase      bool
	skipCluster   bool
	fillBase      bool
	fillCluster   bool
	cancelContext bool
	wantErr       string
	wantErrPrefix string
	wantNil       bool
	verify        func(t *testing.T, metadata *ModelMetadata, base *v1beta1.BaseModel, cluster *v1beta1.ClusterBaseModel)
}

func runFromFilesLockCase(t *testing.T, test fromFilesLockCase) {
	t.Helper()
	parser := &ModelConfigParser{logger: zap.NewNop().Sugar()}
	fileContext := context.Background()
	if test.cancelContext {
		cancelled, cancel := context.WithCancel(fileContext)
		cancel()
		fileContext = cancelled
	}
	var base *v1beta1.BaseModel
	if test.skipBase || test.fillBase {
		base = &v1beta1.BaseModel{ObjectMeta: metav1.ObjectMeta{Name: "lock"}}
		if test.skipBase {
			base.Annotations = map[string]string{ConfigParsingAnnotation: "true"}
		}
	}
	var cluster *v1beta1.ClusterBaseModel
	if test.skipCluster || test.fillCluster {
		cluster = &v1beta1.ClusterBaseModel{ObjectMeta: metav1.ObjectMeta{Name: "lock"}}
		if test.skipCluster {
			cluster.Annotations = map[string]string{ConfigParsingAnnotation: "true"}
		}
	}
	metadata, err := parser.ParseModelConfigFromFiles(fileContext, test.files, base, cluster)
	if test.wantNil {
		require.NoError(t, err)
		require.Nil(t, metadata)
		return
	}
	if test.wantErr != "" {
		require.EqualError(t, err, test.wantErr)
		require.Nil(t, metadata)
		return
	}
	if test.wantErrPrefix != "" {
		require.Error(t, err)
		require.True(t, strings.HasPrefix(err.Error(), test.wantErrPrefix), "error %q must start with %q", err.Error(), test.wantErrPrefix)
		require.Nil(t, metadata)
		return
	}
	require.NoError(t, err)
	require.NotNil(t, metadata)
	if test.verify != nil {
		test.verify(t, metadata, base, cluster)
	}
}

var (
	lockValidConfig       = []byte(`{"model_type":"llama","architectures":["LlamaForCausalLM"],"max_position_embeddings":4096}`)
	lockBrokenConfig      = []byte(`{"model_type":"llama",`)
	lockValidManifest     = []byte(`{"_class_name":"StableDiffusionPipeline","_diffusers_version":"0.24.0","scheduler":["diffusers","EulerDiscreteScheduler"],"text_encoder":["transformers","CLIPTextModel"],"tokenizer":["transformers","CLIPTokenizer"],"unet":["diffusers","UNet2DConditionModel"],"vae":["diffusers","AutoencoderKL"]}`)
	malformedQuantization = []byte(`{"quant_method":`)
)

func lockWeightForCase(t *testing.T, rows, columns int64) []byte {
	t.Helper()
	return safetensorsHeaderBytesForTest(t, map[string]map[string]any{
		"w": {"shape": []int64{rows, columns}, "dtype": "F16", "data_offsets": []int64{0, rows * columns * 2}},
	})
}

func modelFileInputCases(t *testing.T) []fromFilesLockCase {
	t.Helper()
	return []fromFilesLockCase{
		{
			name:     "a skip annotation on the base model returns no metadata and no error",
			files:    []ModelConfigFileInput{{Path: DefaultConfigFileName, Data: lockValidConfig}},
			skipBase: true,
			wantNil:  true,
		},
		{
			name:        "a skip annotation on the cluster model returns no metadata and no error",
			files:       []ModelConfigFileInput{{Path: DefaultConfigFileName, Data: lockValidConfig}},
			skipCluster: true,
			wantNil:     true,
		},
		{
			name:     "a model marked to skip parsing accepts an empty file list",
			skipBase: true,
			wantNil:  true,
		},
		{
			name:    "no input files at all is an error",
			files:   nil,
			wantErr: "model config file input set is empty",
		},
		{
			name: "weights without a configuration file is an error",
			files: []ModelConfigFileInput{
				{Path: "model.safetensors", Data: lockWeightForCase(t, 10, 10)},
				{Path: "notes.txt", Data: []byte("notes")},
			},
			wantErr: "no model_index.json or config.json found in file input set",
		},
		{
			name:          "a cancelled context reports the cancellation",
			files:         []ModelConfigFileInput{{Path: DefaultConfigFileName, Data: lockValidConfig}},
			cancelContext: true,
			wantErr:       "context canceled",
		},
	}
}

func modelFileParsingCases(t *testing.T) []fromFilesLockCase {
	t.Helper()
	return []fromFilesLockCase{
		{
			name: "a configuration file that does not parse names the file",
			files: []ModelConfigFileInput{
				{Path: DefaultConfigFileName, Data: lockBrokenConfig},
			},
			wantErrPrefix: "parse model config config.json: ",
		},
		{
			name: "a quantization file that does not parse is skipped",
			files: []ModelConfigFileInput{
				{Path: DefaultConfigFileName, Data: lockValidConfig},
				{Path: modelconfig.HFQuantConfigFileName, Data: malformedQuantization},
			},
			verify: func(t *testing.T, metadata *ModelMetadata, _ *v1beta1.BaseModel, _ *v1beta1.ClusterBaseModel) {
				t.Helper()
				assert.Equal(t, "llama", metadata.ModelType)
				assert.Equal(t, v1beta1.ModelQuantization(""), metadata.Quantization)
			},
		},
		{
			name: "a weights file that does not parse names the weights",
			files: []ModelConfigFileInput{
				{Path: DefaultConfigFileName, Data: lockValidConfig},
				{Path: "model.safetensors", Data: []byte("not a safetensors header at all")},
			},
			wantErrPrefix: "parse safetensors metadata from file inputs: ",
		},
		{
			name:  "a configuration file alone sizes the model from the configuration",
			files: []ModelConfigFileInput{{Path: DefaultConfigFileName, Data: lockValidConfig}},
			verify: func(t *testing.T, metadata *ModelMetadata, _ *v1beta1.BaseModel, _ *v1beta1.ClusterBaseModel) {
				t.Helper()
				assert.Equal(t, "llama", metadata.ModelType)
				assert.Equal(t, "0", metadata.ModelParameterSize)
			},
		},
		{
			name: "model dimensions supply a parameter count when there are no weights",
			files: []ModelConfigFileInput{{
				Path: "example/config.json",
				Data: []byte(`{"model_type":"llama","hidden_size":2,"num_hidden_layers":1,"vocab_size":4}`),
			}},
			verify: func(t *testing.T, metadata *ModelMetadata, _ *v1beta1.BaseModel, _ *v1beta1.ClusterBaseModel) {
				t.Helper()
				assert.Equal(t, "56", metadata.ModelParameterSize)
			},
		},
		{
			name: "files the parser does not read are ignored",
			files: []ModelConfigFileInput{
				{Path: DefaultConfigFileName, Data: lockValidConfig},
				{Path: "notes.txt", Data: []byte("notes")},
				{Path: "data.bin", Data: []byte{0, 1, 2}},
			},
			verify: func(t *testing.T, metadata *ModelMetadata, _ *v1beta1.BaseModel, _ *v1beta1.ClusterBaseModel) {
				t.Helper()
				assert.Equal(t, "llama", metadata.ModelType)
			},
		},
	}
}

func manifestAndModelFieldCases(t *testing.T) []fromFilesLockCase {
	t.Helper()
	return []fromFilesLockCase{
		{
			name: "a pipeline manifest reads weights from every directory",
			files: []ModelConfigFileInput{
				{Path: DefaultModelIndexFileName, Data: lockValidManifest},
				{Path: "text_encoder/model.safetensors", Data: lockWeightForCase(t, 7, 10)},
				{Path: "unet/model.safetensors", Data: lockWeightForCase(t, 5, 10)},
				{Path: "vae/model.safetensors", Data: lockWeightForCase(t, 3, 10)},
			},
			verify: func(t *testing.T, metadata *ModelMetadata, _ *v1beta1.BaseModel, _ *v1beta1.ClusterBaseModel) {
				t.Helper()
				assert.Equal(t, "diffusers", metadata.ModelFormat.Name)
				assert.Equal(t, "150", metadata.ModelParameterSize)
			},
		},
		{
			name: "a pipeline manifest wins over a text configuration",
			files: []ModelConfigFileInput{
				{Path: DefaultConfigFileName, Data: lockValidConfig},
				{Path: DefaultModelIndexFileName, Data: lockValidManifest},
				{Path: "text_encoder/model.safetensors", Data: lockWeightForCase(t, 1, 3)},
				{Path: "unet/model.safetensors", Data: lockWeightForCase(t, 1, 3)},
				{Path: "vae/model.safetensors", Data: lockWeightForCase(t, 1, 3)},
			},
			verify: func(t *testing.T, metadata *ModelMetadata, _ *v1beta1.BaseModel, _ *v1beta1.ClusterBaseModel) {
				t.Helper()
				assert.Equal(t, "diffusers", metadata.ModelFormat.Name)
				require.NotNil(t, metadata.ModelFramework)
				assert.Equal(t, "diffusers", metadata.ModelFramework.Name)
				require.NotNil(t, metadata.DiffusionPipeline)
			},
		},
		{
			name:     "parsed fields fill an empty base model spec",
			files:    []ModelConfigFileInput{{Path: DefaultConfigFileName, Data: lockValidConfig}},
			fillBase: true,
			verify: func(t *testing.T, metadata *ModelMetadata, base *v1beta1.BaseModel, _ *v1beta1.ClusterBaseModel) {
				t.Helper()
				require.NotNil(t, base)
				require.NotNil(t, base.Spec.ModelType)
				assert.Equal(t, "llama", *base.Spec.ModelType)
				require.NotNil(t, base.Spec.MaxTokens)
				assert.Equal(t, int32(4096), *base.Spec.MaxTokens)
				assert.Equal(t, metadata.ModelType, *base.Spec.ModelType)
			},
		},
		{
			name:        "parsed fields fill an empty cluster model spec",
			files:       []ModelConfigFileInput{{Path: DefaultConfigFileName, Data: lockValidConfig}},
			fillCluster: true,
			verify: func(t *testing.T, metadata *ModelMetadata, _ *v1beta1.BaseModel, cluster *v1beta1.ClusterBaseModel) {
				t.Helper()
				require.NotNil(t, cluster)
				require.NotNil(t, cluster.Spec.ModelType)
				assert.Equal(t, "llama", *cluster.Spec.ModelType)
				require.NotNil(t, cluster.Spec.MaxTokens)
				assert.Equal(t, int32(4096), *cluster.Spec.MaxTokens)
			},
		},
	}
}

// Model configuration lookup uses the first matching subdirectory.

// writeModelFile creates the parent directory of path and writes data to it.
func writeModelFile(t *testing.T, path string, data string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(data), 0o644))
}

// A model directory with no config.json at the root or in the common
// subdirectories, but one copy in each of two other subdirectories: the
// parser reads the first copy in lexical order, and the metadata it
// returns (here the architecture) comes from that copy.
func TestParseModelConfigReadsTheFirstSubdirectoryCopy(t *testing.T) {
	tempDir := t.TempDir()
	writeModelFile(t, filepath.Join(tempDir, "decoder", DefaultConfigFileName),
		`{"model_type":"llama","architectures":["LlamaForCausalLM"]}`)
	writeModelFile(t, filepath.Join(tempDir, "encoder", DefaultConfigFileName),
		`{"model_type":"clip_vision_model","architectures":["CLIPVisionModel"]}`)

	logger, _ := zap.NewDevelopment()
	metadata, err := NewModelConfigParser(logger.Sugar()).ParseModelConfig(tempDir, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, metadata)
	assert.Equal(t, "LlamaForCausalLM", metadata.ModelArchitecture)
}

// The same rule for model_index.json: of two subdirectory copies the
// parser loads the first in lexical order.
func TestParseModelConfigLoadsTheFirstSubdirectoryModelIndex(t *testing.T) {
	tempDir := t.TempDir()
	first := filepath.Join(tempDir, "pipeline-a", DefaultModelIndexFileName)
	writeModelFile(t, first, `{"_class_name":"StableDiffusionPipeline"}`)
	writeModelFile(t, filepath.Join(tempDir, "pipeline-b", DefaultModelIndexFileName),
		`{"_class_name":"StableDiffusionPipeline"}`)

	var loadedPath string
	logger, _ := zap.NewDevelopment()
	parser := &ModelConfigParser{
		logger: logger.Sugar(),
		loadModelConfig: func(configPath string) (modelconfig.HuggingFaceModel, error) {
			loadedPath = configPath
			return &mockHuggingFaceModel{modelType: "diffusers", architecture: "StableDiffusionPipeline"}, nil
		},
	}
	_, err := parser.ParseModelConfig(tempDir, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, first, loadedPath)
}
