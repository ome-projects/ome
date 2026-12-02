package utils

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
)

func TestFilterPodOnlyAnnotationsDropsEveryListedEntry(t *testing.T) {
	listed := map[string]string{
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
	kept := map[string]string{
		"editor.example.com/write-counter": "1",
		"scrape.example.com/port":          "8080",
		"ome.io/service-type":              "ClusterIP",
	}
	input := Union(listed, kept)
	before := Union(input)

	got := FilterPodOnlyAnnotations(input, testingutils.ShippedPodOnlyAnnotationPrefixes(t))

	if diff := cmp.Diff(kept, got); diff != "" {
		t.Errorf("annotations left for the Service (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(before, input); diff != "" {
		t.Errorf("the input annotations changed (-before +after):\n%s", diff)
	}
}
