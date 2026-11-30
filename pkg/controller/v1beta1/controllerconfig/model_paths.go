package controllerconfig

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	v1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/constants"
)

// ModelPathsConfig holds the directories the controller and pod webhook use for model files.
//
// +kubebuilder:object:generate=false
type ModelPathsConfig struct {
	// ModelMountPath is where the primary model is mounted (PVC and
	// fine-tuned serving) and the MODEL_PATH the runner is given.
	ModelMountPath string `json:"modelMountPath,omitempty"`
	// FineTunedWeightMountPathPrefix is the directory under which the serving
	// sidecar mounts an unpacked fine-tuned weight, in a subdirectory named
	// after the fine-tuning strategy.
	FineTunedWeightMountPathPrefix string `json:"fineTunedWeightMountPathPrefix,omitempty"`
	// FineTunedWeightDownloadPath is where the agent containers download a
	// fine-tuned weight archive before unpacking it.
	FineTunedWeightDownloadPath string `json:"fineTunedWeightDownloadPath,omitempty"`
	// TFewWeightMountPath is where a T-Few fine-tuned weight is mounted for
	// stacked serving.
	TFewWeightMountPath string `json:"tfewWeightMountPath,omitempty"`
	// TFewWeightPath is the TFEW_PATH the runner is given for T-Few serving.
	TFewWeightPath string `json:"tfewWeightPath,omitempty"`
	// ServedModelNamePrefix is the directory the SERVED_MODEL_NAME of a
	// fine-tuned weight is placed under.
	ServedModelNamePrefix string `json:"servedModelNamePrefix,omitempty"`
	// OverlayMountPathPrefix is the directory under which each model overlay
	// is mounted, in a subdirectory named after the overlay.
	OverlayMountPathPrefix string `json:"overlayMountPathPrefix,omitempty"`
}

// Validate checks each configured path before it reaches a pod.
func (c ModelPathsConfig) Validate() error {
	fields := []struct{ name, value string }{
		{"modelMountPath", c.ModelMountPath},
		{"fineTunedWeightMountPathPrefix", c.FineTunedWeightMountPathPrefix},
		{"fineTunedWeightDownloadPath", c.FineTunedWeightDownloadPath},
		{"tfewWeightMountPath", c.TFewWeightMountPath},
		{"tfewWeightPath", c.TFewWeightPath},
		{"servedModelNamePrefix", c.ServedModelNamePrefix},
		{"overlayMountPathPrefix", c.OverlayMountPathPrefix},
	}
	for _, f := range fields {
		if f.value == "" {
			continue
		}
		if !filepath.IsAbs(f.value) || filepath.Clean(f.value) != f.value {
			return fmt.Errorf("invalid %s config, %s must be an absolute clean path, got %q", ModelPathsConfigName, f.name, f.value)
		}
	}
	return nil
}

// ParseModelPathsConfig reads modelPaths from the serving ConfigMap.
func ParseModelPathsConfig(configMap *v1.ConfigMap) (ModelPathsConfig, error) {
	var paths ModelPathsConfig
	if configMap == nil {
		return paths, nil
	}
	data, ok := configMap.Data[ModelPathsConfigName]
	if !ok || strings.TrimSpace(data) == "" {
		return paths, nil
	}
	if err := json.Unmarshal([]byte(data), &paths); err != nil {
		return paths, fmt.Errorf("unable to parse %q config json: %w", ModelPathsConfigName, err)
	}
	if err := paths.Validate(); err != nil {
		return paths, err
	}
	return paths, nil
}

// ModelPathNotSet names the missing setting when a pod needs a directory.
func ModelPathNotSet(field string) error {
	return fmt.Errorf("%s.%s is not set in %s", ModelPathsConfigName, field, constants.InferenceServiceConfigMapName)
}
