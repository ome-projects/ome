package modelparser

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"go.uber.org/zap"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/retry"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/client/clientset/versioned"
	"sigs.k8s.io/ome/pkg/modelconfig"
)

const (
	// DefaultConfigFileName is the HuggingFace transformer model config filename.
	DefaultConfigFileName = "config.json"
	// DefaultModelIndexFileName is the diffusers pipeline manifest filename.
	DefaultModelIndexFileName = "model_index.json"

	// Model format / framework names emitted into BaseModel.Spec.
	formatNameSafetensors = "safetensors"
	formatNameDiffusers   = "diffusers"
	frameworkTransformers = "transformers"
	// safetensorsFormatVersion is the wire version we tag every
	// safetensors-backed BaseModel with. Bumped only when we change
	// how we encode metadata.ModelFormat.Version, not when upstream
	// safetensors changes — those bumps are transparent.
	safetensorsFormatVersion = "1.0.0"
)

// commonConfigSubdirs lists subdirectory names HuggingFace bundles
// commonly nest config.json (or hf_quant_config.json) under when the
// repository root holds metadata rather than the model itself.
var commonConfigSubdirs = []string{"safetensors", "pytorch_model", "model"}

// ModelConfigFileInput provides one file to a model config parse operation.
// Path must be relative to the logical model root and use slash separators.
type ModelConfigFileInput struct {
	Path string
	Data []byte
}

// modelConfigLoader loads model configurations from a path. Swappable
// for tests.
type modelConfigLoader func(configPath string) (modelconfig.HuggingFaceModel, error)

// ModelConfigParser parses model config files and applies the extracted
// metadata to BaseModel / ClusterBaseModel CRD specs.
type ModelConfigParser struct {
	logger          *zap.SugaredLogger
	omeClient       versioned.Interface
	loadModelConfig modelConfigLoader
}

// NewModelConfigParser creates a parser backed by modelconfig.LoadModelConfig.
func NewModelConfigParser(omeClient versioned.Interface, logger *zap.SugaredLogger) *ModelConfigParser {
	return &ModelConfigParser{
		logger:          logger,
		omeClient:       omeClient,
		loadModelConfig: modelconfig.LoadModelConfig,
	}
}

// ParseModelConfig reads model_index.json (if present) or config.json
// from modelDir and extracts metadata without writing to the API
// server — callers decide when (and whether) to persist via
// ApplyModelMetadata or by passing baseModel/clusterBaseModel.
func (p *ModelConfigParser) ParseModelConfig(modelDir string, baseModel *v1beta1.BaseModel, clusterBaseModel *v1beta1.ClusterBaseModel) (*ModelMetadata, error) {
	if _, err := os.Stat(modelDir); os.IsNotExist(err) {
		p.logger.Warnw("model directory does not exist", "dir", modelDir)
		return nil, nil
	}
	if p.shouldSkipConfigParsing(baseModel, clusterBaseModel) {
		return nil, nil
	}

	standaloneQuantConfig := p.loadHFQuantConfig(modelDir)
	hfModel, modelConfigPath, err := p.loadModelConfigFromDir(modelDir)
	if err != nil {
		return nil, err
	}
	if hfModel == nil {
		return nil, fmt.Errorf("no model_index.json or config.json found in %s", modelDir)
	}
	quantConfig := resolveQuantConfig(standaloneQuantConfig, hfModel)
	var weights modelconfig.SafetensorsWeights
	if diffusion, ok := hfModel.(*modelconfig.GenericDiffusionModelConfig); ok {
		weights, err = diffusion.ComponentWeights(nil)
		if err != nil {
			return nil, err
		}
	} else {
		weights, err = modelconfig.ReadSafetensorsWeights(modelConfigPath, quantConfig)
		if err != nil {
			return p.finishParse(hfModel, quantConfig, nil, baseModel, clusterBaseModel), nil
		}
	}
	return p.finishParse(hfModel, quantConfig, &weights, baseModel, clusterBaseModel), nil
}

// ParseModelConfigFromFiles parses model metadata from an explicit set
// of in-memory files (path/data tuples), bypassing the local
// filesystem. Used by the basemodel reconciler's sharded backend, which
// streams config + safetensors headers from object storage.
func (p *ModelConfigParser) ParseModelConfigFromFiles(ctx context.Context, files []ModelConfigFileInput, baseModel *v1beta1.BaseModel, clusterBaseModel *v1beta1.ClusterBaseModel) (*ModelMetadata, error) {
	if p.shouldSkipConfigParsing(baseModel, clusterBaseModel) {
		return nil, nil
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("model config file input set is empty")
	}

	configuration, weights, quantizationData, err := splitAndRequireModelConfiguration(ctx, files)
	if err != nil {
		return nil, err
	}
	weights = weightsForModelConfiguration(configuration.Path, weights)
	standaloneQuantization := p.parseOptionalQuantization(quantizationData)

	model, err := parseChosenModelConfiguration(configuration)
	if err != nil {
		return nil, err
	}
	quantization := resolveQuantConfig(standaloneQuantization, model)

	if diffusion, ok := model.(*modelconfig.GenericDiffusionModelConfig); ok {
		// An incomplete pipeline has no architecture-wide parameter estimate.
		metadata, err := diffusion.ComponentWeights(weights)
		if err != nil {
			return nil, err
		}
		return p.finishParse(model, quantization, &metadata, baseModel, clusterBaseModel), nil
	}
	if len(weights) > 0 {
		metadata, err := modelconfig.ReadSafetensorsWeightsFromFiles(weights, quantization)
		if err == nil {
			return p.finishParse(model, quantization, &metadata, baseModel, clusterBaseModel), nil
		}
		// Keep the read error if the model configuration cannot supply a fallback.
		config, ok := model.(*modelconfig.GenericModelConfig)
		if !ok || config.EstimatedParameterCount() == 0 {
			return nil, fmt.Errorf("parse safetensors metadata from file inputs: %w", err)
		}
		p.logger.Debugw("estimating model size from config", "error", err)
	}
	return p.finishParse(model, quantization, nil, baseModel, clusterBaseModel), nil
}

func splitAndRequireModelConfiguration(fileContext context.Context, files []ModelConfigFileInput) (*modelconfig.ModelConfigInput, []modelconfig.SafetensorsFileInput, []byte, error) {
	configuration, weights, quantizationData, err := splitModelConfigFileInputs(fileContext, files)
	if err != nil {
		return nil, nil, nil, err
	}
	if configuration == nil {
		return nil, nil, nil, fmt.Errorf("no model_index.json or config.json found in file input set")
	}
	return configuration, weights, quantizationData, nil
}

// A pipeline can store weights across directories. Transformer weights belong beside their configuration.
func weightsForModelConfiguration(configurationPath string, weights []modelconfig.SafetensorsFileInput) []modelconfig.SafetensorsFileInput {
	if path.Base(configurationPath) != DefaultConfigFileName {
		return weights
	}
	directory := path.Dir(configurationPath)
	localFiles := make([]modelconfig.SafetensorsFileInput, 0, len(weights))
	for _, file := range weights {
		if path.Dir(file.Path) == directory {
			localFiles = append(localFiles, file)
		}
	}
	return localFiles
}

func (p *ModelConfigParser) parseOptionalQuantization(quantizationData []byte) *modelconfig.HFQuantConfig {
	if len(quantizationData) == 0 {
		return nil
	}
	parsed, err := modelconfig.ParseHFQuantConfig(quantizationData)
	if err != nil {
		p.logger.Warnw("parse hf_quant_config.json failed", "error", err)
		return nil
	}
	return parsed
}

func parseChosenModelConfiguration(configuration *modelconfig.ModelConfigInput) (modelconfig.HuggingFaceModel, error) {
	model, err := modelconfig.ParseModelConfig(*configuration)
	if err != nil {
		return nil, fmt.Errorf("parse model config %s: %w", configuration.Path, err)
	}
	return model, nil
}

// resolveQuantConfig selects the quantization config used for the parameter
// count, weight size estimate, and spec.Quantization. It prefers the
// standalone hf_quant_config.json (ModelOpt) when present, else the
// config's embedded quantization_config block (mxfp4, fbgemm_fp8, fp8,
// gptq, awq), else nil.
func resolveQuantConfig(standalone *modelconfig.HFQuantConfig, hfModel modelconfig.HuggingFaceModel) *modelconfig.HFQuantConfig {
	if standalone != nil {
		return standalone
	}
	return hfModel.GetHFQuantConfig()
}

// finishParse turns a parsed config into the model's metadata, writes the
// quantization read from quantConfig and fills the unset spec fields of
// the model the caller passed.
func (p *ModelConfigParser) finishParse(hfModel modelconfig.HuggingFaceModel, quantConfig *modelconfig.HFQuantConfig, weights *modelconfig.SafetensorsWeights, baseModel *v1beta1.BaseModel, clusterBaseModel *v1beta1.ClusterBaseModel) *ModelMetadata {
	metadata := p.extractModelMetadata(hfModel, quantConfig, weights)
	applyQuantizationFromConfig(&metadata, quantConfig, p.logger)
	p.updateParsedModelMetadata(baseModel, clusterBaseModel, metadata)
	return &metadata
}

// applyQuantizationFromConfig is the SOLE writer of metadata.Quantization,
// guaranteeing it shares the same resolved hfQuantConfig source as the
// safetensors counting path (no NVFP4-count + FP8-spec divergence).
// No-op for unquantized models or unrecognized algorithms.
func applyQuantizationFromConfig(metadata *ModelMetadata, hfQuantConfig *modelconfig.HFQuantConfig, logger *zap.SugaredLogger) {
	if hfQuantConfig == nil {
		return
	}
	algo := hfQuantConfig.Quantization.QuantAlgo
	if mapped := QuantAlgoToOMEEnum(algo); mapped != "" {
		metadata.Quantization = mapped
		return
	}
	if algo != "" {
		logger.Warnw("unrecognized quant_algo; leaving spec.Quantization unset", "quant_algo", algo)
	}
}

// loadModelConfigFromDir prefers model_index.json (diffusion) and
// falls back to config.json (HF text). Returns (nil, "", nil) if
// neither exists. The returned path anchors the safetensors counting
// helpers' directory lookup.
func (p *ModelConfigParser) loadModelConfigFromDir(modelDir string) (modelconfig.HuggingFaceModel, string, error) {
	if modelIndexPath, err := p.findModelIndexFile(modelDir); err == nil {
		hfModel, loadErr := p.loadModelConfig(modelIndexPath)
		if loadErr != nil {
			return nil, "", fmt.Errorf("parse model_index.json at %s: %w", modelIndexPath, loadErr)
		}
		return hfModel, modelIndexPath, nil
	}
	configPath, findErr := p.findConfigFile(modelDir)
	if findErr != nil {
		return nil, "", nil
	}
	hfModel, loadErr := p.loadModelConfig(configPath)
	if loadErr != nil {
		return nil, "", fmt.Errorf("parse config.json at %s: %w", configPath, loadErr)
	}
	return hfModel, configPath, nil
}

func (p *ModelConfigParser) updateParsedModelMetadata(baseModel *v1beta1.BaseModel, clusterBaseModel *v1beta1.ClusterBaseModel, metadata ModelMetadata) {
	switch {
	case baseModel != nil:
		if err := p.updateBaseModel(baseModel, metadata); err != nil {
			p.logger.Errorw("update BaseModel failed",
				"namespace", baseModel.Namespace, "name", baseModel.Name, "error", err)
		}
	case clusterBaseModel != nil:
		if err := p.updateClusterBaseModel(clusterBaseModel, metadata); err != nil {
			p.logger.Errorw("update ClusterBaseModel failed",
				"name", clusterBaseModel.Name, "error", err)
		}
	}
}

// splitModelConfigFileInputs normalizes paths and sorts the file set
// (so iteration is deterministic across producers), then routes each
// file to the appropriate bucket: model_index.json → diffusion,
// config.json → transformer, hf_quant_config.json → standalone quant
// config, safetensors / .index.json → counting helper. When several
// folders hold a model_index.json, config.json or hf_quant_config.json,
// the one nearest the model root wins (see locationRank), so a
// sentence-transformers module's 1_Pooling/config.json does not shadow
// the model's own. A config_sentence_transformers.json beside the chosen
// config.json rides along with it. Files outside the recognized basename
// set are dropped silently.
func splitModelConfigFileInputs(ctx context.Context, files []ModelConfigFileInput) (*modelconfig.ModelConfigInput, []modelconfig.SafetensorsFileInput, []byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	normalized := make([]ModelConfigFileInput, 0, len(files))
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		relativePath, err := cleanInputFilePath(file.Path)
		if err != nil {
			return nil, nil, nil, err
		}
		normalized = append(normalized, ModelConfigFileInput{Path: relativePath, Data: file.Data})
	}
	sort.Slice(normalized, func(i, j int) bool {
		return normalized[i].Path < normalized[j].Path
	})

	var (
		modelIndexInput    *modelconfig.ModelConfigInput
		configInput        *modelconfig.ModelConfigInput
		hfQuantConfigPath  string
		hfQuantConfigBytes []byte
		safetensorsFiles   = make([]modelconfig.SafetensorsFileInput, 0)
	)
	for _, file := range normalized {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		if isSafetensorsFileInput(file.Path) {
			safetensorsFiles = append(safetensorsFiles, modelconfig.SafetensorsFileInput{Path: file.Path, Data: file.Data})
			continue
		}
		switch path.Base(file.Path) {
		case DefaultModelIndexFileName:
			if modelIndexInput == nil || locationRank(file.Path) < locationRank(modelIndexInput.Path) {
				input := modelconfig.ModelConfigInput{Path: file.Path, Data: file.Data}
				modelIndexInput = &input
			}
		case DefaultConfigFileName:
			if configInput == nil || locationRank(file.Path) < locationRank(configInput.Path) {
				input := modelconfig.ModelConfigInput{Path: file.Path, Data: file.Data}
				configInput = &input
			}
		case modelconfig.HFQuantConfigFileName:
			if hfQuantConfigPath == "" || locationRank(file.Path) < locationRank(hfQuantConfigPath) {
				hfQuantConfigPath, hfQuantConfigBytes = file.Path, file.Data
			}
		}
	}

	// model_index.json (diffusion) beats config.json — we prefer the
	// pipeline manifest when both exist.
	if modelIndexInput != nil {
		return modelIndexInput, safetensorsFiles, hfQuantConfigBytes, nil
	}
	if configInput != nil {
		stConfigPath := path.Join(path.Dir(configInput.Path), modelconfig.SentenceTransformersConfigFileName)
		for _, file := range normalized {
			if file.Path == stConfigPath {
				configInput.SentenceTransformersConfig = file.Data
				break
			}
		}
	}
	return configInput, safetensorsFiles, hfQuantConfigBytes, nil
}

// locationRank orders input paths that share a base name the way the
// directory path searches: the model root first, then commonConfigSubdirs
// in order (findInCommonLocations), then any other folder, shallowest
// first. Lower ranks win; on a tie the path that sorts first is kept.
func locationRank(filePath string) int {
	dir := path.Dir(filePath)
	if dir == "." {
		return 0
	}
	for i, sub := range commonConfigSubdirs {
		if dir == sub {
			return i + 1
		}
	}
	return len(commonConfigSubdirs) + strings.Count(filePath, "/")
}

func cleanInputFilePath(filePath string) (string, error) {
	filePath = strings.TrimSpace(filePath)
	if filePath == "" {
		return "", fmt.Errorf("model parser input file path is required")
	}
	filePath = strings.TrimLeft(filePath, "/")
	filePath = path.Clean(filePath)
	if filePath == "." || filePath == "" {
		return "", fmt.Errorf("model parser input file path is invalid: %q", filePath)
	}
	if filePath == ".." || strings.HasPrefix(filePath, "../") || filepath.IsAbs(filePath) {
		return "", fmt.Errorf("model parser input file path must stay under model root: %q", filePath)
	}
	return filePath, nil
}

func isSafetensorsFileInput(filePath string) bool {
	base := path.Base(filePath)
	return base == modelconfig.SafetensorsIndexFileName || strings.HasSuffix(base, modelconfig.SafetensorsExt)
}

// findConfigFile locates config.json in the model directory, checking
// the root and commonConfigSubdirs first, then falling back to a
// bounded recursive walk.
func (p *ModelConfigParser) findConfigFile(modelDir string) (string, error) {
	if path := findInCommonLocations(modelDir, DefaultConfigFileName); path != "" {
		return path, nil
	}

	var configPath string
	err := filepath.Walk(modelDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if !info.IsDir() && info.Name() == DefaultConfigFileName {
			configPath = path
			return filepath.SkipDir
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if configPath == "" {
		return "", fmt.Errorf("config.json not found in %s", modelDir)
	}
	return configPath, nil
}

// findHFQuantConfigFile checks the same locations as findConfigFile but
// returns "" rather than an error — the file is optional.
func (p *ModelConfigParser) findHFQuantConfigFile(modelDir string) string {
	return findInCommonLocations(modelDir, modelconfig.HFQuantConfigFileName)
}

// findInCommonLocations returns the first match of filename in modelDir
// or any of commonConfigSubdirs, or "" if none exists.
func findInCommonLocations(modelDir, filename string) string {
	if path := filepath.Join(modelDir, filename); fileExists(path) {
		return path
	}
	for _, sub := range commonConfigSubdirs {
		if path := filepath.Join(modelDir, sub, filename); fileExists(path) {
			return path
		}
	}
	return ""
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// loadHFQuantConfig returns nil for both "absent" and "parse failed"
// so callers can use the optional-file pattern without branching.
func (p *ModelConfigParser) loadHFQuantConfig(modelDir string) *modelconfig.HFQuantConfig {
	path := p.findHFQuantConfigFile(modelDir)
	if path == "" {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		p.logger.Warnw("read hf_quant_config.json failed", "path", path, "error", err)
		return nil
	}
	cfg, err := modelconfig.ParseHFQuantConfig(data)
	if err != nil {
		p.logger.Warnw("parse hf_quant_config.json failed", "path", path, "error", err)
		return nil
	}
	return cfg
}

// findModelIndexFile locates model_index.json in the model directory,
// checking the root first, then falling back to a bounded recursive walk.
func (p *ModelConfigParser) findModelIndexFile(modelDir string) (string, error) {
	if path := filepath.Join(modelDir, DefaultModelIndexFileName); fileExists(path) {
		return path, nil
	}

	var indexPath string
	err := filepath.Walk(modelDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if !info.IsDir() && info.Name() == DefaultModelIndexFileName {
			indexPath = path
			return filepath.SkipDir
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if indexPath == "" {
		return "", fmt.Errorf("model_index.json not found in %s", modelDir)
	}
	return indexPath, nil
}

// updateModel applies metadata to a BaseModel or ClusterBaseModel CRD,
// re-fetching the latest revision on conflict so the merge isn't lost
// to a parallel writer.
func (p *ModelConfigParser) updateModel(model interface{}, metadata ModelMetadata) error {
	var namespace, name, kind string

	switch m := model.(type) {
	case *v1beta1.BaseModel:
		p.updateModelSpec(&m.Spec, metadata)
		namespace, name, kind = m.Namespace, m.Name, "BaseModel"
	case *v1beta1.ClusterBaseModel:
		p.updateModelSpec(&m.Spec, metadata)
		name, kind = m.Name, "ClusterBaseModel"
	default:
		return fmt.Errorf("unsupported model type: %T", model)
	}

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var latest interface{}
		var err error
		switch model.(type) {
		case *v1beta1.BaseModel:
			latest, err = p.omeClient.OmeV1beta1().BaseModels(namespace).Get(context.TODO(), name, metav1.GetOptions{})
		case *v1beta1.ClusterBaseModel:
			latest, err = p.omeClient.OmeV1beta1().ClusterBaseModels().Get(context.TODO(), name, metav1.GetOptions{})
		}
		if err != nil {
			return fmt.Errorf("get latest %s %s/%s: %w", kind, namespace, name, err)
		}

		switch m := latest.(type) {
		case *v1beta1.BaseModel:
			p.updateModelSpec(&m.Spec, metadata)
			_, err = p.omeClient.OmeV1beta1().BaseModels(namespace).Update(context.TODO(), m, metav1.UpdateOptions{})
		case *v1beta1.ClusterBaseModel:
			p.updateModelSpec(&m.Spec, metadata)
			_, err = p.omeClient.OmeV1beta1().ClusterBaseModels().Update(context.TODO(), m, metav1.UpdateOptions{})
		}
		if err != nil {
			return fmt.Errorf("update %s %s/%s: %w", kind, namespace, name, err)
		}
		return nil
	})
}

func (p *ModelConfigParser) updateBaseModel(model *v1beta1.BaseModel, metadata ModelMetadata) error {
	return p.updateModel(model, metadata)
}

func (p *ModelConfigParser) updateClusterBaseModel(model *v1beta1.ClusterBaseModel, metadata ModelMetadata) error {
	return p.updateModel(model, metadata)
}

// extractModelMetadata prefers safetensors weight metadata when available.
func (p *ModelConfigParser) extractModelMetadata(hfModel modelconfig.HuggingFaceModel, quantConfig *modelconfig.HFQuantConfig, weights *modelconfig.SafetensorsWeights) ModelMetadata {
	var diffusionModel *modelconfig.DiffusionPipelineSpec
	if dm, ok := hfModel.(modelconfig.HuggingFaceDiffusionModel); ok {
		diffusionModel = dm.GetDiffusionModel()
	}

	if weights == nil {
		weights = &modelconfig.SafetensorsWeights{}
		if config, ok := hfModel.(*modelconfig.GenericModelConfig); ok {
			weights.ParameterCount = config.EstimatedParameterCount()
		} else {
			weights.ParameterCount = hfModel.GetParameterCount()
		}
	}
	parameterCount := weights.ParameterCount

	metadata := ModelMetadata{
		ModelType:          hfModel.GetModelType(),
		ModelArchitecture:  hfModel.GetArchitecture(),
		ModelParameterSize: modelconfig.FormatParamCount(parameterCount),
		MaxTokens:          int32(hfModel.GetContextLength()),
		ModelCapabilities:  capabilitiesAsStrings(hfModel, p.logger),
	}
	p.populateFormatAndFramework(&metadata, hfModel, diffusionModel)

	modelSizeBytes := weights.EstimateSizeBytes(hfModel.GetTorchDtype(), quantConfig)
	configJSON, err := marshalModelConfiguration(hfModel, parameterCount, modelSizeBytes)
	if err != nil {
		p.logger.Warnw("marshal model configuration failed", "error", err)
	} else {
		metadata.ModelConfiguration = configJSON
	}

	p.logger.Infow("extracted model metadata",
		"model_type", metadata.ModelType,
		"architecture", metadata.ModelArchitecture,
		"size", metadata.ModelParameterSize,
		"max_tokens", metadata.MaxTokens,
		"capabilities", metadata.ModelCapabilities)
	return metadata
}

// populateFormatAndFramework sets ModelFormat, ModelFramework, and (for
// diffusion models) DiffusionPipeline. Diffusion uses the diffusers
// library version end-to-end; transformer models default to
// safetensors + transformers, with the version overridden if the
// config reports one.
func (p *ModelConfigParser) populateFormatAndFramework(metadata *ModelMetadata, hfModel modelconfig.HuggingFaceModel, diffusionModel *modelconfig.DiffusionPipelineSpec) {
	if diffusionModel != nil {
		version := diffusionModel.DiffusersVersion
		metadata.ModelFormat = v1beta1.ModelFormat{Name: formatNameDiffusers, Version: &version}
		metadata.ModelFramework = &v1beta1.ModelFrameworkSpec{Name: formatNameDiffusers, Version: &version}
		metadata.DiffusionPipeline = convertDiffusionPipelineSpec(diffusionModel)
		return
	}

	version := safetensorsFormatVersion
	metadata.ModelFormat = v1beta1.ModelFormat{Name: formatNameSafetensors, Version: &version}
	metadata.ModelFramework = &v1beta1.ModelFrameworkSpec{Name: frameworkTransformers}
	if transformerVersion := hfModel.GetTransformerVersion(); transformerVersion != "" {
		metadata.ModelFramework.Version = &transformerVersion
	}
}

// modelConfigurationSnapshot is the JSON shape we serialize into
// BaseModel.Spec.ModelConfiguration. Keep field names stable — they're
// read by downstream tooling and consumed verbatim by the agent's
// status path.
type modelConfigurationSnapshot struct {
	ModelType          string `json:"model_type"`
	Architecture       string `json:"architecture"`
	ContextLength      int    `json:"context_length"`
	ParameterCount     string `json:"parameter_count"`
	HasVision          bool   `json:"has_vision"`
	IsEmbedding        bool   `json:"is_embedding"`
	TransformerVersion string `json:"transformers_version"`
	TorchDtype         string `json:"torch_dtype"`
	ModelSizeBytes     int64  `json:"model_size_bytes"`
}

func marshalModelConfiguration(hfModel modelconfig.HuggingFaceModel, parameterCount, modelSizeBytes int64) ([]byte, error) {
	return json.Marshal(modelConfigurationSnapshot{
		ModelType:          hfModel.GetModelType(),
		Architecture:       hfModel.GetArchitecture(),
		ContextLength:      hfModel.GetContextLength(),
		ParameterCount:     modelconfig.FormatParamCount(parameterCount),
		HasVision:          hfModel.HasVision(),
		IsEmbedding:        hfModel.IsEmbedding(),
		TransformerVersion: hfModel.GetTransformerVersion(),
		TorchDtype:         hfModel.GetTorchDtype(),
		ModelSizeBytes:     modelSizeBytes,
	})
}

// updateModelSpec merges parsed metadata into spec, only writing fields
// the operator left unset. Returns whether any field was changed. The
// "only fill what's nil" rule lets operators pin overrides in the CR
// and have the parser leave them alone on every reconcile.
func (p *ModelConfigParser) updateModelSpec(spec *v1beta1.BaseModelSpec, metadata ModelMetadata) bool {
	updated := false
	for _, set := range []func() bool{
		func() bool { return updateField(&spec.ModelType, metadata.ModelType) },
		func() bool { return updateField(&spec.ModelArchitecture, metadata.ModelArchitecture) },
		func() bool { return updateField(&spec.ModelFramework, metadata.ModelFramework) },
		func() bool { return updateField(&spec.ModelFormat, metadata.ModelFormat) },
		func() bool { return updateField(&spec.ModelParameterSize, metadata.ModelParameterSize) },
		func() bool { return updateField(&spec.MaxTokens, metadata.MaxTokens) },
		func() bool { return updateField(&spec.ModelCapabilities, metadata.ModelCapabilities) },
		func() bool { return updateField(&spec.ApiCapabilities, metadata.ApiCapabilities) },
		func() bool { return updateField(&spec.Quantization, metadata.Quantization) },
		func() bool { return updateField(&spec.ModelConfiguration, metadata.ModelConfiguration) },
		func() bool { return updateField(&spec.DiffusionPipeline, metadata.DiffusionPipeline) },
	} {
		if set() {
			updated = true
		}
	}
	return updated
}

// updateField writes new into current only when current is the zero
// value for its type (nil pointer, empty slice, empty struct). Returns
// whether the write happened. The type switch covers every pointer/slice
// kind that BaseModelSpec uses for parser-derived fields.
func updateField(current interface{}, new interface{}) bool {
	switch c := current.(type) {
	case **string:
		if *c == nil && new != nil {
			val := new.(string)
			*c = &val
			return true
		}
	case *[]string:
		if len(*c) == 0 && len(new.([]string)) > 0 {
			*c = new.([]string)
			return true
		}
	case *v1beta1.ModelFormat:
		if c.Name == "" {
			*c = new.(v1beta1.ModelFormat)
			return true
		}
	case **v1beta1.ModelFrameworkSpec:
		if *c == nil && new != nil {
			*c = new.(*v1beta1.ModelFrameworkSpec)
			return true
		}
	case **int32:
		if *c == nil {
			if val, ok := new.(int32); ok && val > 0 {
				*c = &val
				return true
			}
		}
	case **v1beta1.DiffusionPipelineSpec:
		if *c == nil && new != nil {
			*c = new.(*v1beta1.DiffusionPipelineSpec)
			return true
		}
	case **v1beta1.ModelQuantization:
		if *c == nil && new.(v1beta1.ModelQuantization) != "" {
			val := new.(v1beta1.ModelQuantization)
			*c = &val
			return true
		}
	case *runtime.RawExtension:
		// Fill-only, like every other field here. ModelConfiguration is a
		// preserve-unknown-fields RawExtension: the apiserver re-serializes it
		// with sorted keys, so byte-comparing that against the parser's
		// struct-order output never matches — which marks the field changed on
		// every pass and rewrites the spec with no real difference.
		if len(c.Raw) == 0 && new != nil && len(new.([]byte)) > 0 {
			c.Raw = append(c.Raw[:0], new.([]byte)...)
			return true
		}
	}
	return false
}

// ApplyModelMetadata updates unset BaseModel spec fields from parsed metadata.
func (p *ModelConfigParser) ApplyModelMetadata(spec *v1beta1.BaseModelSpec, metadata ModelMetadata) bool {
	if spec == nil {
		return false
	}
	return p.updateModelSpec(spec, metadata)
}

func convertDiffusionPipelineSpec(pipeline *modelconfig.DiffusionPipelineSpec) *v1beta1.DiffusionPipelineSpec {
	if pipeline == nil {
		return nil
	}

	spec := &v1beta1.DiffusionPipelineSpec{}
	if pipeline.ClassName != "" {
		className := pipeline.ClassName
		spec.ClassName = &className
	}

	spec.Scheduler = convertDiffusionComponent(pipeline.Scheduler)
	spec.TextEncoder = convertDiffusionComponent(pipeline.TextEncoder)
	spec.Tokenizer = convertDiffusionComponent(pipeline.Tokenizer)
	spec.Transformer = convertDiffusionComponent(pipeline.Transformer)
	spec.VAE = convertDiffusionComponent(pipeline.VAE)

	if len(pipeline.AdditionalComponents) > 0 {
		additional := make(map[string]v1beta1.DiffusionComponentSpec, len(pipeline.AdditionalComponents))
		for key, value := range pipeline.AdditionalComponents {
			additional[key] = v1beta1.DiffusionComponentSpec{Library: value.Library, Type: value.Type}
		}
		spec.AdditionalComponents = additional
	}

	return spec
}

func convertDiffusionComponent(component *modelconfig.DiffusionComponentSpec) *v1beta1.DiffusionComponentSpec {
	if component == nil {
		return nil
	}
	return &v1beta1.DiffusionComponentSpec{Library: component.Library, Type: component.Type}
}

// shouldSkipConfigParsing honors the per-object skip annotation
// (truthy string). Returns false when neither object carries it.
func (p *ModelConfigParser) shouldSkipConfigParsing(baseModel *v1beta1.BaseModel, clusterBaseModel *v1beta1.ClusterBaseModel) bool {
	if baseModel != nil && hasSkipParsingAnnotation(baseModel.Annotations) {
		return true
	}
	if clusterBaseModel != nil && hasSkipParsingAnnotation(clusterBaseModel.Annotations) {
		return true
	}
	return false
}

func hasSkipParsingAnnotation(annotations map[string]string) bool {
	return strings.EqualFold(annotations[ConfigParsingAnnotation], "true")
}

// PopulateArtifactAttribute writes the provided Artifact onto
// currentModelMetadata in place and returns it. A nil artifact is a
// no-op so callers can pass through unconditionally.
func (p *ModelConfigParser) PopulateArtifactAttribute(artifact *Artifact, currentModelMetadata *ModelMetadata) *ModelMetadata {
	if artifact != nil {
		currentModelMetadata.Artifact = *artifact
	}
	return currentModelMetadata
}

// BuildArtifactAttribute constructs an Artifact pointing at a single
// parent path keyed by matchedParentName. ChildrenPaths is passed
// through verbatim (callers append to it later).
func (p *ModelConfigParser) BuildArtifactAttribute(sha string, matchedParentName string, parentPath string, childrenPaths []string) *Artifact {
	return &Artifact{
		Sha:           sha,
		ParentPath:    map[string]string{matchedParentName: parentPath},
		ChildrenPaths: childrenPaths,
	}
}
