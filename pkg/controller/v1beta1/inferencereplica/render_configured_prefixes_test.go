package inferencereplica

import (
	"context"
	"encoding/json"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
)

func operatorConfigWithPrefixes(t *testing.T, prefixes []string) kubernetes.Interface {
	t.Helper()
	data, err := json.Marshal(prefixes)
	if err != nil {
		t.Fatal(err)
	}
	return kubefake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
		Data: map[string]string{
			controllerconfig.PodOnlyAnnotationPrefixesConfigName: string(data),
			controllerconfig.ModelPathsConfigName:                shippedModelPaths(t),
		},
	})
}

func TestRenderFromRefs_TemplateFollowsTheConfiguredPrefixes(t *testing.T) {
	own := map[string]string{
		"rdma.ome.io/auto-inject":          "true",
		"runtime.ome.io/shm-profile":       "default",
		"ome.io/inject-model-init":         "true",
		"ome.io/inject-fine-tuned-adapter": "adapter-a",
		"ome.io/inject-serving-sidecar":    "true",
	}
	others := map[string]string{
		"k8s.grafana.com/scrape":       "true",
		"loki.grafana.com/scrape":      "true",
		"prometheus.io/scrape":         "true",
		"networking.gke.io/interfaces": `[{"interfaceName":"eth0"}]`,
		"scrape.example.com/port":      "8080",
	}
	template := func(clientset kubernetes.Interface) map[string]string {
		model, rt := refsCatalog()
		ir := refsReplica()
		ir.Annotations = map[string]string{}
		for _, set := range []map[string]string{own, others} {
			for key, value := range set {
				ir.Annotations[key] = value
			}
		}
		r, _, _ := renderingReconciler(t, model, rt, ir)
		if clientset != nil {
			r.Clientset = clientset
		}
		runners, err := r.renderFromRefs(context.Background(), ir)
		if err != nil {
			t.Fatalf("renderFromRefs: %v", err)
		}
		if len(runners) != 1 {
			t.Fatalf("runners = %+v, want one", runners)
		}
		return runners[0].Template.Annotations
	}

	absent := template(nil)
	for key, want := range own {
		if absent[key] != want {
			t.Errorf("no configured prefix: template annotation %s = %q, want %q", key, absent[key], want)
		}
	}
	for key := range others {
		if value, ok := absent[key]; ok {
			t.Errorf("no configured prefix: %s=%q reached the pod template", key, value)
		}
	}

	added := template(operatorConfigWithPrefixes(t, []string{"scrape.example.com/"}))
	if added["scrape.example.com/port"] != "8080" {
		t.Errorf("one configured prefix: template annotations %v, want scrape.example.com/port=8080", added)
	}
	if value, ok := added["prometheus.io/scrape"]; ok {
		t.Errorf("one configured prefix: prometheus.io/scrape=%q reached the pod template", value)
	}
}
