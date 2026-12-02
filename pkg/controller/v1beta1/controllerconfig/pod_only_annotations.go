package controllerconfig

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	v1 "k8s.io/api/core/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// PodOnlyAnnotationPrefixesConfigName identifies the list of external pod annotation prefixes in the ConfigMap.
const PodOnlyAnnotationPrefixesConfigName = "podOnlyAnnotationPrefixes"

// PodOnlyPrefixes returns the configured prefixes. A missing configuration selects none.
func (c *InferenceServicesConfig) PodOnlyPrefixes() []string {
	if c == nil {
		return nil
	}
	return c.PodOnlyAnnotationPrefixes
}

// An empty entry would copy every annotation onto pods and remove every annotation from new Services.
func podOnlyAnnotationPrefixesFromConfigMap(cm *v1.ConfigMap) ([]string, error) {
	data, ok := cm.Data[PodOnlyAnnotationPrefixesConfigName]
	if !ok || strings.TrimSpace(data) == "" {
		return nil, nil
	}
	var prefixes []string
	if err := json.Unmarshal([]byte(data), &prefixes); err != nil {
		return nil, fmt.Errorf("unable to parse %q config json: %w", PodOnlyAnnotationPrefixesConfigName, err)
	}
	for i, prefix := range prefixes {
		if strings.TrimSpace(prefix) == "" {
			return nil, fmt.Errorf("invalid %q config: entry %d is empty, and an empty prefix matches every annotation key", PodOnlyAnnotationPrefixesConfigName, i)
		}
	}
	return prefixes, nil
}

var podOnlyPrefixesLog = logf.Log.WithName("controllerconfig")

var podOnlyPrefixesEmptyOnce sync.Once

// An empty list can explain why a monitoring agent cannot find its pods.
// Log the setting once across reconciles.
func notePodOnlyAnnotationPrefixes(prefixes []string) {
	if len(prefixes) > 0 {
		return
	}
	podOnlyPrefixesEmptyOnce.Do(func() {
		podOnlyPrefixesLog.Info(
			"inferenceservice-config lists no podOnlyAnnotationPrefixes. An InferenceService annotation of another system, such as a metrics scrape key, reaches a pod only when a Component declares it. It stays on the Services OME creates.")
	})
}
