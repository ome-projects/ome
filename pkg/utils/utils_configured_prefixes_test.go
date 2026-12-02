package utils

import (
	"maps"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestFilterPodOnlyAnnotationsFollowsTheConfiguredPrefixes(t *testing.T) {
	own := map[string]string{
		"rdma.ome.io/auto-inject":          "true",
		"runtime.ome.io/shm-profile":       "default",
		"ome.io/inject-model-init":         "true",
		"ome.io/inject-fine-tuned-adapter": "adapter-a",
		"ome.io/inject-serving-sidecar":    "true",
	}
	others := map[string]string{
		"k8s.grafana.com/scrape":           "true",
		"loki.grafana.com/scrape":          "true",
		"prometheus.io/scrape":             "true",
		"networking.gke.io/interfaces":     `[{"interfaceName":"eth0"}]`,
		"editor.example.com/write-counter": "1",
		"scrape.example.com/port":          "8080",
		"ome.io/service-type":              "ClusterIP",
	}
	input := Union(own, others)

	if diff := cmp.Diff(others, FilterPodOnlyAnnotations(input, nil)); diff != "" {
		t.Errorf("annotations left for the Service with no configured prefix (-want +got):\n%s", diff)
	}

	withoutPort := maps.Clone(others)
	delete(withoutPort, "scrape.example.com/port")
	if diff := cmp.Diff(withoutPort, FilterPodOnlyAnnotations(input, []string{"scrape.example.com/"})); diff != "" {
		t.Errorf("annotations left for the Service with one configured prefix (-want +got):\n%s", diff)
	}
}
