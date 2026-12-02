package lws

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
)

// listedAnnotations includes one key for each shipped prefix and each of OME's pod settings.
func listedAnnotations() map[string]string {
	return map[string]string{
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
}

func TestCreateLWSTemplatesCarryEveryListedEntry(t *testing.T) {
	const anotherScrapeKey = "prometheus.io/scheme"
	listed := listedAnnotations()
	listed[anotherScrapeKey] = "https"
	annotations := maps.Clone(listed)
	maps.Copy(annotations, map[string]string{"editor.example.com/write-counter": "1", "scrape.example.com/port": "8080"})
	componentMeta := metav1.ObjectMeta{
		Name: "service-engine", Namespace: "team-a",
		Labels:      map[string]string{"app": "service-engine"},
		Annotations: maps.Clone(annotations),
	}
	podSpec := func() *corev1.PodSpec {
		return &corev1.PodSpec{Containers: []corev1.Container{{Name: "runner", Image: "example.com/serving:v1"}}}
	}

	set := createLWS(podSpec(), podSpec(), 7, &v1beta1.ComponentExtensionSpec{}, componentMeta, testingutils.ShippedPodOnlyAnnotationPrefixes(t))

	templates := set.Spec.LeaderWorkerTemplate
	assert.Equal(t, listed, templates.LeaderTemplate.Annotations, "the leader template carries the listed annotations and no other")
	delete(listed, "prometheus.io/scrape")
	assert.Equal(t, listed, templates.WorkerTemplate.Annotations, "the worker template carries the same without the scrape switch")
	assert.Equal(t, annotations, set.Annotations, "the LeaderWorkerSet's own metadata keeps every annotation")
}
