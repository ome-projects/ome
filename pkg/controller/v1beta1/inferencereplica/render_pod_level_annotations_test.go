package inferencereplica

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
)

func TestRenderFromRefs_TemplateCarriesEveryListedEntry(t *testing.T) {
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
	unlisted := []string{"editor.example.com/write-counter", "scrape.example.com/port"}
	model, rt := refsCatalog()
	ir := refsReplica()
	ir.Annotations = map[string]string{unlisted[0]: "1", unlisted[1]: "8080"}
	for key, value := range listed {
		ir.Annotations[key] = value
	}
	r, _, _ := renderingReconciler(t, model, rt, ir)
	r.Clientset = operatorConfigWithPrefixes(t, testingutils.ShippedPodOnlyAnnotationPrefixes(t))

	runners, err := r.renderFromRefs(context.Background(), ir)
	if err != nil {
		t.Fatalf("renderFromRefs: %v", err)
	}
	if len(runners) != 1 || runners[0].Name != v1beta1.RunnerNameDefault {
		t.Fatalf("runners = %+v, want one default runner", runners)
	}
	template := runners[0].Template.Annotations
	for key, want := range listed {
		if template[key] != want {
			t.Errorf("template annotation %s = %q, want %q", key, template[key], want)
		}
	}
	for _, key := range unlisted {
		if value, ok := template[key]; ok {
			t.Errorf("%s=%q reached the pod template, though the list does not name it", key, value)
		}
	}
}
