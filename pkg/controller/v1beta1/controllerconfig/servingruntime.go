package controllerconfig

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const ServingRuntimeConfigName = "servingRuntime"

// ServingRuntimeConfig sets the inheritance rules for the runtime catalog.
//
// +kubebuilder:object:generate=false
type ServingRuntimeConfig struct {
	// InheritMaxDepth is the longest inherit-from chain a runtime may have,
	// counting the runtime itself. Zero allows chains of any length.
	InheritMaxDepth int `json:"inheritMaxDepth,omitempty"`
}

// NewServingRuntimeConfig reads the block from the API server at start-up.
func NewServingRuntimeConfig(clientset kubernetes.Interface) (*ServingRuntimeConfig, error) {
	cfg, err := loadBlock(clientset, ParseServingRuntimeConfig)
	if err == nil && cfg.InheritMaxDepth == 0 {
		inheritDepthUnsetOnce.Do(func() {
			logf.Log.WithName("controllerconfig").Info("Runtime inheritance allows chains of any length when servingRuntime.inheritMaxDepth is zero or absent")
		})
	}
	return cfg, err
}

// ParseServingRuntimeConfig reads the inheritance settings from the operator's ConfigMap.
func ParseServingRuntimeConfig(configMap *v1.ConfigMap) (*ServingRuntimeConfig, error) {
	cfg := &ServingRuntimeConfig{}
	if data := strings.TrimSpace(configMap.Data[ServingRuntimeConfigName]); data != "" {
		if err := json.Unmarshal([]byte(data), cfg); err != nil {
			return nil, fmt.Errorf("unable to parse %q config json: %w", ServingRuntimeConfigName, err)
		}
		if cfg.InheritMaxDepth < 0 {
			return nil, fmt.Errorf("%s.inheritMaxDepth must be zero or greater, got %d", ServingRuntimeConfigName, cfg.InheritMaxDepth)
		}
	}
	return cfg, nil
}

var inheritDepthUnsetOnce sync.Once
