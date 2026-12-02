package deployment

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

func TestCreateRawDeploymentTemplateCarriesEveryListedEntry(t *testing.T) {
	annotations := listedAnnotations()
	maps.Copy(annotations, map[string]string{"editor.example.com/write-counter": "1", "scrape.example.com/port": "8080"})
	componentMeta := metav1.ObjectMeta{Name: "service-engine", Namespace: "team-a", Annotations: maps.Clone(annotations)}
	podSpec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "runner", Image: "example.com/serving:v1"}}}

	deployment := createRawDeployment(componentMeta, &v1beta1.ComponentExtensionSpec{}, podSpec, testingutils.ShippedPodOnlyAnnotationPrefixes(t))

	assert.Equal(t, listedAnnotations(), deployment.Spec.Template.Annotations, "the pod template carries the nine listed annotations and no other")
	assert.Equal(t, annotations, deployment.Annotations, "the Deployment's own metadata keeps all eleven")
}
