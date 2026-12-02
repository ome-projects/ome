package render

import (
	"maps"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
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

func unlistedAnnotations() map[string]string {
	return map[string]string{
		"editor.example.com/write-counter": "1",
		"scrape.example.com/port":          "8080",
	}
}

func serviceAnnotations() map[string]string {
	all := listedAnnotations()
	maps.Copy(all, unlistedAnnotations())
	return all
}

func checkPodTemplate(t *testing.T, name string, got map[string]string) {
	t.Helper()
	for key, want := range listedAnnotations() {
		if got[key] != want {
			t.Errorf("%s: template annotation %s = %q, want %q", name, key, got[key], want)
		}
	}
	for key := range unlistedAnnotations() {
		if value, ok := got[key]; ok {
			t.Errorf("%s: %s=%q reached the pod template, though no Component declares it", name, key, value)
		}
	}
}

func TestAnnotationReachesPodsForEveryListedEntry(t *testing.T) {
	prefixes := testingutils.ShippedPodOnlyAnnotationPrefixes(t)
	for key := range listedAnnotations() {
		if !AnnotationReachesPods(key, nil, prefixes) {
			t.Errorf("AnnotationReachesPods(%q) = false, want the listed key on the pods", key)
		}
	}
	for key, value := range unlistedAnnotations() {
		if AnnotationReachesPods(key, nil, prefixes) {
			t.Errorf("AnnotationReachesPods(%q) = true, want an unlisted key kept off the pods", key)
		}
		if !AnnotationReachesPods(key, map[string]string{key: value}, prefixes) {
			t.Errorf("AnnotationReachesPods(%q) = false, want true once the Component declares the key", key)
		}
	}
}

func TestRunnerTemplatesCarryEveryListedEntry(t *testing.T) {
	prefixes := testingutils.ShippedPodOnlyAnnotationPrefixes(t)
	meta := metav1.ObjectMeta{Name: "service-engine", Namespace: "team-a", Annotations: serviceAnnotations()}
	pod := &corev1.PodSpec{Containers: []corev1.Container{{Name: "runner", Image: "example.com/serving:v1"}}}
	for _, shape := range []struct {
		name      string
		templates Templates
		runners   []v1beta1.RunnerName
	}{
		{"one pod", Templates{ObjectMeta: meta, Primary: pod, PodOnlyAnnotationPrefixes: prefixes}, []v1beta1.RunnerName{v1beta1.RunnerNameDefault}},
		{"1 leader and 7 workers", Templates{ObjectMeta: meta, Primary: pod, Worker: pod, WorkerSize: 7, MultiPod: true, PodOnlyAnnotationPrefixes: prefixes},
			[]v1beta1.RunnerName{v1beta1.RunnerNameLeader, v1beta1.RunnerNameWorker}},
	} {
		runners := Runners(shape.templates, nil)
		if len(runners) != len(shape.runners) {
			t.Fatalf("%s: %d runners, want %v", shape.name, len(runners), shape.runners)
		}
		for i, runner := range runners {
			if runner.Name != shape.runners[i] {
				t.Fatalf("%s: runner %d is %q, want %q", shape.name, i, runner.Name, shape.runners[i])
			}
			checkPodTemplate(t, shape.name+", "+string(runner.Name)+" runner", runner.Template.Annotations)
		}
	}
}

type renderedRole struct {
	name      string
	specs     Specs
	component v1beta1.ComponentType
	runners   int
}

func renderedRoles() []renderedRole {
	runner := func() *v1beta1.RunnerSpec {
		return &v1beta1.RunnerSpec{Container: corev1.Container{Name: "runner", Image: "example.com/serving:v1"}}
	}
	single := Specs{
		Engine:  &v1beta1.EngineSpec{Runner: runner()},
		Decoder: &v1beta1.DecoderSpec{Runner: runner()},
		Router:  &v1beta1.RouterSpec{Runner: runner()},
		Encoder: &v1beta1.EncoderSpec{Runner: runner()},
	}
	gang := Specs{
		Engine:  &v1beta1.EngineSpec{Leader: &v1beta1.LeaderSpec{Runner: runner()}, Worker: &v1beta1.WorkerSpec{Size: ptr.To(7), Runner: runner()}},
		Decoder: &v1beta1.DecoderSpec{Leader: &v1beta1.LeaderSpec{Runner: runner()}, Worker: &v1beta1.WorkerSpec{Size: ptr.To(7), Runner: runner()}},
	}
	return []renderedRole{
		{"engine", single, v1beta1.EngineComponent, 1},
		{"decoder", single, v1beta1.DecoderComponent, 1},
		{"router", single, v1beta1.RouterComponent, 1},
		{"encoder", single, v1beta1.EncoderComponent, 1},
		{"engine gang", gang, v1beta1.EngineComponent, 2},
		{"decoder gang", gang, v1beta1.DecoderComponent, 2},
	}
}

func TestRenderedRolesCarryEveryListedEntry(t *testing.T) {
	piece := &Piece{Client: newRenderClient(t), InferenceServiceConfig: &controllerconfig.InferenceServicesConfig{PodOnlyAnnotationPrefixes: testingutils.ShippedPodOnlyAnnotationPrefixes(t)}}
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a", Annotations: serviceAnnotations()}}
	for _, role := range renderedRoles() {
		rendered, err := RenderComponent(t.Context(), piece, service, role.specs, role.component)
		if err != nil {
			t.Fatalf("render %s: %v", role.name, err)
		}
		runners := rendered.Runners()
		if len(runners) != role.runners {
			t.Fatalf("%s: %d runners, want %d", role.name, len(runners), role.runners)
		}
		for _, runner := range runners {
			checkPodTemplate(t, role.name+", "+string(runner.Name)+" runner", runner.Template.Annotations)
		}
		for key, want := range serviceAnnotations() {
			if got := rendered.ObjectMeta.Annotations[key]; got != want {
				t.Errorf("%s: the component's object metadata has %s = %q, want %q", role.name, key, got, want)
			}
		}
	}
}
