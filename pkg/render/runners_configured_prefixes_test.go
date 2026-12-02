package render

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
)

func ownAnnotations() map[string]string {
	return map[string]string{
		"rdma.ome.io/auto-inject":          "true",
		"runtime.ome.io/shm-profile":       "default",
		"ome.io/inject-model-init":         "true",
		"ome.io/inject-fine-tuned-adapter": "adapter-a",
		"ome.io/inject-serving-sidecar":    "true",
	}
}

func TestAnnotationReachesPodsFollowsTheConfiguredPrefixes(t *testing.T) {
	const scrape, port = "prometheus.io/scrape", "scrape.example.com/port"
	for _, tc := range []struct {
		name     string
		key      string
		declared map[string]string
		prefixes []string
		want     bool
	}{
		{"no prefix, not declared", scrape, nil, nil, false},
		{"no prefix, declared", scrape, map[string]string{scrape: "true"}, nil, true},
		{"an added prefix admits its keys", port, nil, []string{"scrape.example.com/"}, true},
		{"an added prefix admits no other system", scrape, nil, []string{"scrape.example.com/"}, false},
		{"a full key matches itself", port, nil, []string{port}, true},
		{"OME's own prefix, no configured prefix", "rdma.ome.io/auto-inject", nil, nil, true},
		{"OME's own key, no configured prefix", "ome.io/inject-serving-sidecar", nil, nil, true},
	} {
		if got := AnnotationReachesPods(tc.key, tc.declared, tc.prefixes); got != tc.want {
			t.Errorf("%s: AnnotationReachesPods(%q) = %v, want %v", tc.name, tc.key, got, tc.want)
		}
	}
}

func TestRunnerTemplatesWithoutConfiguredPrefixesCarryOnlyOMEsOwn(t *testing.T) {
	meta := metav1.ObjectMeta{Name: "service-engine", Namespace: "team-a", Annotations: serviceAnnotations()}
	pod := &corev1.PodSpec{Containers: []corev1.Container{{Name: "runner", Image: "example.com/serving:v1"}}}
	for name, templates := range map[string]Templates{
		"one pod":                {ObjectMeta: meta, Primary: pod},
		"1 leader and 7 workers": {ObjectMeta: meta, Primary: pod, Worker: pod, WorkerSize: 7, MultiPod: true},
	} {
		for _, runner := range Runners(templates, nil) {
			if diff := cmp.Diff(ownAnnotations(), runner.Template.Annotations); diff != "" {
				t.Errorf("%s, %s runner template annotations (-want +got):\n%s", name, runner.Name, diff)
			}
		}
	}
}

func TestRenderedRolesWithoutConfiguredPrefixes(t *testing.T) {
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a", Annotations: serviceAnnotations()}}
	own := ownAnnotations()
	for name, cfg := range map[string]*controllerconfig.InferenceServicesConfig{
		"no list":       {},
		"an empty list": {PodOnlyAnnotationPrefixes: []string{}},
	} {
		piece := &Piece{Client: newRenderClient(t), InferenceServiceConfig: cfg}
		for _, role := range renderedRoles() {
			rendered, err := RenderComponent(t.Context(), piece, service, role.specs, role.component)
			if err != nil {
				t.Fatalf("%s: render %s: %v", name, role.name, err)
			}
			for _, runner := range rendered.Runners() {
				got := runner.Template.Annotations
				for key, want := range serviceAnnotations() {
					value, carried := got[key]
					if _, isOwn := own[key]; isOwn && value != want {
						t.Errorf("%s: %s %s runner template has %s = %q, want %q", name, role.name, runner.Name, key, value, want)
					} else if !isOwn && carried {
						t.Errorf("%s: %s %s runner template carries %s=%q, though no prefix is configured and no Component declares it", name, role.name, runner.Name, key, value)
					}
				}
			}
			for key, want := range serviceAnnotations() {
				if got := rendered.ObjectMeta.Annotations[key]; got != want {
					t.Errorf("%s: the object metadata of %s has %s = %q, want %q", name, role.name, key, got, want)
				}
			}
		}
	}
}
