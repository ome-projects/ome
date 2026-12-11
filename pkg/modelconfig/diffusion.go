package modelconfig

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// DiffusionComponentSpec captures an individual component used by a diffusion pipeline.
type DiffusionComponentSpec struct {
	Library string
	Type    string
}

// DiffusionPipelineSpec captures pipeline-specific metadata for diffusion models.
type DiffusionPipelineSpec struct {
	ClassName            string
	DiffusersVersion     string
	Scheduler            *DiffusionComponentSpec
	TextEncoder          *DiffusionComponentSpec
	Tokenizer            *DiffusionComponentSpec
	Transformer          *DiffusionComponentSpec
	VAE                  *DiffusionComponentSpec
	AdditionalComponents map[string]DiffusionComponentSpec

	components []diffusionComponentDir
}

type diffusionComponentDir struct {
	name            string
	requiresWeights bool
}

// LoadDiffusionPipelineSpec loads and parses a diffusers model_index.json file.
func LoadDiffusionPipelineSpec(modelIndexPath string) (*DiffusionPipelineSpec, error) {
	if modelIndexPath == "" {
		return nil, fmt.Errorf("model index path cannot be empty")
	}
	data, err := os.ReadFile(modelIndexPath)
	if err != nil {
		return nil, fmt.Errorf("read model_index.json at %s: %w", modelIndexPath, err)
	}
	return ParseDiffusionPipelineSpec(SanitizeJSONBytes(data))
}

// ParseDiffusionPipelineSpec parses a diffusers model_index.json payload.
func ParseDiffusionPipelineSpec(data []byte) (*DiffusionPipelineSpec, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("parse model_index.json: %w", err)
	}

	pipeline := &DiffusionPipelineSpec{}
	pipeline.ClassName = parseJSONStringField(raw, "_class_name", "class_name", "className")
	pipeline.DiffusersVersion = parseJSONStringField(raw, "_diffusers_version", "diffusers_version")

	// Map well-known pipeline sub-component keys to the typed fields on
	// DiffusionPipelineSpec. "unet" and "transformer" collapse to the
	// same field — the diffusers library renamed the convention but
	// older SD1.x/SD2.x checkpoints still ship the legacy key.
	knownComponents := map[string]func(*DiffusionComponentSpec){
		"scheduler":    func(c *DiffusionComponentSpec) { pipeline.Scheduler = c },
		"text_encoder": func(c *DiffusionComponentSpec) { pipeline.TextEncoder = c },
		"tokenizer":    func(c *DiffusionComponentSpec) { pipeline.Tokenizer = c },
		"transformer":  func(c *DiffusionComponentSpec) { pipeline.Transformer = c },
		"unet":         func(c *DiffusionComponentSpec) { pipeline.Transformer = c },
		"vae":          func(c *DiffusionComponentSpec) { pipeline.VAE = c },
	}

	additional := map[string]DiffusionComponentSpec{}
	for _, key := range slices.Sorted(maps.Keys(raw)) {
		if strings.HasPrefix(key, "_") {
			continue
		}
		component, ok := parseDiffusersComponent(raw[key])
		if !ok {
			continue
		}
		if setter, known := knownComponents[strings.ToLower(key)]; known {
			setter(component)
		} else {
			additional[key] = *component
		}
		// Keep the manifest's directory name, including unet and numbered text encoders.
		required := key == "unet" || key == "transformer" || key == "vae" || key == "text_encoder" ||
			strings.HasPrefix(key, "text_encoder_") || strings.Contains(component.Type, "Model")
		if key != "scheduler" && key != "tokenizer" {
			pipeline.components = append(pipeline.components, diffusionComponentDir{name: key, requiresWeights: required})
		}
	}
	if len(additional) > 0 {
		pipeline.AdditionalComponents = additional
	}

	if !pipelineHasMetadata(pipeline) {
		return nil, fmt.Errorf("model_index.json did not contain diffusion pipeline metadata")
	}
	return pipeline, nil
}

// pipelineHasMetadata reports whether at least one diffusion pipeline
// field was populated; an entirely empty pipeline is treated as a
// parse failure.
func pipelineHasMetadata(p *DiffusionPipelineSpec) bool {
	return p.ClassName != "" ||
		p.Scheduler != nil ||
		p.TextEncoder != nil ||
		p.Tokenizer != nil ||
		p.Transformer != nil ||
		p.VAE != nil ||
		len(p.AdditionalComponents) > 0
}

func parseDiffusersComponent(raw json.RawMessage) (*DiffusionComponentSpec, bool) {
	var parts []string
	if err := json.Unmarshal(raw, &parts); err == nil {
		switch len(parts) {
		case 0:
			return nil, false
		case 1:
			return &DiffusionComponentSpec{Type: parts[0]}, true
		default:
			if parts[0] == "" && parts[1] == "" { // [null, null] disables the component.
				return nil, false
			}
			return &DiffusionComponentSpec{Library: parts[0], Type: parts[1]}, true
		}
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, false
	}

	className := parseJSONStringField(obj, "_class_name", "class_name", "className", "type")
	library := parseJSONStringField(obj, "_library", "library")
	if className == "" && library == "" {
		return nil, false
	}

	return &DiffusionComponentSpec{Library: library, Type: className}, true
}

func parseJSONStringField(values map[string]json.RawMessage, keys ...string) string {
	for _, key := range keys {
		raw, ok := values[key]
		if !ok {
			continue
		}
		var value string
		if err := json.Unmarshal(raw, &value); err == nil && value != "" {
			return value
		}
	}
	return ""
}

// GenericDiffusionModelConfig is the HuggingFaceDiffusionModel
// implementation for diffusers model_index.json files. It walks the
// pipeline's component sub-directories (text_encoder, transformer or
// unet, vae, plus any AdditionalComponents) and sums their parameter
// counts via safetensors. Context length comes from the text_encoder's
// own config.json.
type GenericDiffusionModelConfig struct {
	BaseModelConfig

	DiffusersVersion  string
	DiffusionPipeline *DiffusionPipelineSpec
}

func (c *GenericDiffusionModelConfig) GetDiffusionModel() *DiffusionPipelineSpec {
	return c.DiffusionPipeline
}

// GetParameterCount sums the declared model components and returns zero on error.
func (c *GenericDiffusionModelConfig) GetParameterCount() int64 {
	weights, _ := c.ComponentWeights(nil)
	return weights.ParameterCount
}

// ComponentWeights reads weights beside each component config on disk, or from
// supplied in-memory headers. Each component can have an independent shard index.
func (c *GenericDiffusionModelConfig) ComponentWeights(files []SafetensorsFileInput) (SafetensorsWeights, error) {
	if c.ConfigPath == "" || c.DiffusionPipeline == nil {
		return SafetensorsWeights{}, fmt.Errorf("missing diffusion pipeline configuration")
	}
	baseDir := filepath.Dir(c.ConfigPath)
	byDir := make(map[string][]SafetensorsFileInput)
	for _, f := range files {
		dir := filepath.Dir(f.Path)
		byDir[dir] = append(byDir[dir], f)
	}
	readComponent := func(component diffusionComponentDir) (SafetensorsWeights, error) {
		dir := filepath.Join(baseDir, component.name)
		if files == nil {
			if _, err := os.Stat(dir); err != nil {
				if !component.requiresWeights && os.IsNotExist(err) {
					return SafetensorsWeights{}, errNoSafetensors
				}
				return SafetensorsWeights{}, err
			}
			return ReadSafetensorsWeights(filepath.Join(dir, "config.json"), nil)
		}
		if len(byDir[dir]) == 0 {
			return SafetensorsWeights{}, errNoSafetensors
		}
		return ReadSafetensorsWeightsFromFiles(byDir[dir], nil)
	}

	total := SafetensorsWeights{completeOffsets: true}
	hasSafetensors := len(files) > 0
	var missingRequired string
	for _, component := range c.DiffusionPipeline.components {
		weights, err := readComponent(component)
		if errors.Is(err, errNoSafetensors) {
			if component.requiresWeights && missingRequired == "" {
				missingRequired = component.name
			}
			continue
		}
		if err != nil {
			return SafetensorsWeights{}, fmt.Errorf("read diffusion component %s: %w", component.name, err)
		}
		hasSafetensors = true
		if err := total.add(weights); err != nil {
			return SafetensorsWeights{}, err
		}
	}
	// A .bin-only pipeline can still supply metadata. A partial Safetensors total is misleading.
	if !hasSafetensors {
		return SafetensorsWeights{}, nil
	}
	if missingRequired != "" {
		return SafetensorsWeights{}, fmt.Errorf("read diffusion component %s: %w", missingRequired, errNoSafetensors)
	}
	return total, nil
}

func (c *GenericDiffusionModelConfig) GetQuantizationType() string {
	// Quantization metadata for diffusers isn't standardized in HF.
	return ""
}

func (c *GenericDiffusionModelConfig) GetHFQuantConfig() *HFQuantConfig {
	// Diffusion pipelines don't carry HF-style quantization_config.
	return nil
}

func (c *GenericDiffusionModelConfig) GetContextLength() int {
	if c.ConfigPath == "" {
		return 0
	}

	textEncoderConfig := filepath.Join(filepath.Dir(c.ConfigPath), "text_encoder", "config.json")
	data, err := os.ReadFile(textEncoderConfig)
	if err != nil {
		return 0
	}

	data = SanitizeJSONBytes(data)

	var meta struct {
		MaxPositionEmbeds int `json:"max_position_embeddings"`
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return 0
	}
	return meta.MaxPositionEmbeds
}

func (c *GenericDiffusionModelConfig) GetModelSizeBytes() int64 {
	weights, _ := c.ComponentWeights(nil)
	return weights.EstimateSizeBytes(c.TorchDtype, nil)
}

func (c *GenericDiffusionModelConfig) HasVision() bool {
	return true
}

// GetCapabilities returns the model's classified capabilities by
// running the modelconfig rule dispatcher against this config.
// Overrides BaseModelConfig's [CapabilityUnknown] default. The
// diffusionRule will fire (since this type satisfies
// HuggingFaceDiffusionModel) and use the pipeline class name to
// classify.
func (c *GenericDiffusionModelConfig) GetCapabilities() []Capability {
	return classifyCapabilities(c)
}

func (c *GenericDiffusionModelConfig) IsEmbedding() bool {
	return false
}
