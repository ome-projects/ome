package render

import (
	"maps"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
)

func TestRunnersSinglePod(t *testing.T) {
	primary := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "example.com/engine:v1"}}}
	// The template keeps OME's own annotation; the service's own key stays
	// on the component metadata and off the pods.
	meta := metav1.ObjectMeta{
		Name:        "isvc-engine",
		Namespace:   "team-a",
		Labels:      map[string]string{"rendered": "yes"},
		Annotations: map[string]string{"ome.io/base-model-name": "model-a", "example.com/owner": "team-a"},
	}

	got := Runners(Templates{ObjectMeta: meta, Primary: primary}, nil)

	want := []v1beta1.Runner{{
		Name: v1beta1.RunnerNameDefault,
		Size: 1,
		Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels:      map[string]string{"rendered": "yes"},
				Annotations: map[string]string{"ome.io/base-model-name": "model-a"},
			},
			Spec: *primary,
		},
	}}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("single-pod runners mismatch (-want +got):\n%s", diff)
	}
}

func TestRunnersLeaderWorker(t *testing.T) {
	leader := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "example.com/engine:v1"}}}
	worker := &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "example.com/engine:v1"}}}
	meta := metav1.ObjectMeta{Labels: map[string]string{"role": "engine"}}

	got := Runners(Templates{ObjectMeta: meta, Primary: leader, Worker: worker, WorkerSize: 3, MultiPod: true}, nil)

	tmplMeta := metav1.ObjectMeta{Labels: map[string]string{"role": "engine"}}
	want := []v1beta1.Runner{
		{
			Name:     v1beta1.RunnerNameLeader,
			Size:     1,
			Template: corev1.PodTemplateSpec{ObjectMeta: tmplMeta, Spec: *leader},
		},
		{
			Name:     v1beta1.RunnerNameWorker,
			Size:     3,
			Template: corev1.PodTemplateSpec{ObjectMeta: tmplMeta, Spec: *worker},
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("leader/worker runners mismatch (-want +got):\n%s", diff)
	}

	// A multi-pod component without a worker template yields only the leader.
	leaderOnly := Runners(Templates{ObjectMeta: meta, Primary: leader, MultiPod: true}, nil)
	if diff := cmp.Diff(want[:1], leaderOnly); diff != "" {
		t.Fatalf("leader-only runners mismatch (-want +got):\n%s", diff)
	}
}

func TestTemplateObjectMetaComponentOverridesAndIdentityDropped(t *testing.T) {
	meta := metav1.ObjectMeta{
		Name:            "isvc-engine",
		Namespace:       "team-a",
		GenerateName:    "isvc-engine-",
		ResourceVersion: "7",
		UID:             "owner-uid",
		Labels:          map[string]string{"shared": "rendered", "only-rendered": "a"},
		Annotations:     map[string]string{"shared": "rendered", "ome.io/only-rendered": "b", "example.com/only-service": "s"},
	}
	ext := &v1beta1.ComponentExtensionSpec{
		Labels:      map[string]string{"shared": "component", "only-component": "c"},
		Annotations: map[string]string{"shared": "component", "only-component": "d"},
	}

	got := TemplateObjectMeta(meta, ext, nil)

	// A declared key takes the component's value, OME's own key is kept, and
	// the service's own key is left off the template.
	want := metav1.ObjectMeta{
		Labels:      map[string]string{"shared": "component", "only-rendered": "a", "only-component": "c"},
		Annotations: map[string]string{"shared": "component", "ome.io/only-rendered": "b", "only-component": "d"},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("template metadata mismatch (-want +got):\n%s", diff)
	}
	if meta.Labels["shared"] != "rendered" || meta.Annotations["shared"] != "rendered" {
		t.Fatalf("input metadata mutated: %v %v", meta.Labels, meta.Annotations)
	}

	// Absent maps stay absent; a component with no declarations adds nothing.
	empty := TemplateObjectMeta(metav1.ObjectMeta{Name: "isvc-engine"}, &v1beta1.ComponentExtensionSpec{}, nil)
	if empty.Labels != nil || empty.Annotations != nil {
		t.Fatalf("expected nil labels and annotations, got %v %v", empty.Labels, empty.Annotations)
	}

	// Absent maps are allocated when the component declares keys.
	allocated := TemplateObjectMeta(metav1.ObjectMeta{Name: "isvc-engine"}, ext, nil)
	want = metav1.ObjectMeta{
		Labels:      map[string]string{"shared": "component", "only-component": "c"},
		Annotations: map[string]string{"shared": "component", "only-component": "d"},
	}
	if diff := cmp.Diff(want, allocated); diff != "" {
		t.Fatalf("template metadata from absent maps mismatch (-want +got):\n%s", diff)
	}
}

func TestRunnerTemplateCarriesDeclaredAndOMEAnnotationsOnly(t *testing.T) {
	piece := &Piece{Client: newRenderClient(t), InferenceServiceConfig: &controllerconfig.InferenceServicesConfig{PodOnlyAnnotationPrefixes: testingutils.ShippedPodOnlyAnnotationPrefixes(t)}}
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "service", Namespace: "team-a",
		Annotations: map[string]string{
			"editor.example.com/write-counter": "1",
			"ome.io/local-queue":               "queue-a",
			"prometheus.io/scrape":             "true",
			"example.com/declared":             "service",
		},
	}}
	specs := Specs{Engine: &v1beta1.EngineSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{Annotations: map[string]string{"example.com/declared": "component"}},
		Runner:                 &v1beta1.RunnerSpec{Container: corev1.Container{Name: "runner", Image: "example.com/serving:v1"}},
	}}
	rendered, err := RenderComponent(t.Context(), piece, service, specs, v1beta1.EngineComponent)
	if err != nil {
		t.Fatalf("render engine: %v", err)
	}
	runners := rendered.Runners()
	if len(runners) != 1 {
		t.Fatalf("runners = %d, want 1", len(runners))
	}
	got := runners[0].Template.Annotations
	for key, want := range map[string]string{
		"ome.io/local-queue":   "queue-a",
		"prometheus.io/scrape": "true",
		"example.com/declared": "component",
	} {
		if got[key] != want {
			t.Errorf("template annotation %s = %q, want %q", key, got[key], want)
		}
	}
	if value, ok := got["editor.example.com/write-counter"]; ok {
		t.Errorf("a service annotation the Component does not declare reached the pod template: editor.example.com/write-counter=%q", value)
	}
	if rendered.ObjectMeta.Annotations["editor.example.com/write-counter"] != "1" {
		t.Errorf("the component's object metadata must keep the service annotation, got %v", rendered.ObjectMeta.Annotations)
	}
}

// TestAnnotationReachesPods checks the three kinds of annotation a pod template
// carries and the kinds it does not.
func TestAnnotationReachesPods(t *testing.T) {
	declared := map[string]string{"note": "declared"}
	prefixes := testingutils.ShippedPodOnlyAnnotationPrefixes(t)
	for key, want := range map[string]bool{
		"note":                    true,
		"ome.io/local-queue":      true,
		"rdma.ome.io/auto-inject": true,
		"internal.ome.io/in-place-image-transition":        true,
		"prometheus.io/scrape":                             true,
		"k8s.grafana.com/scrape":                           true,
		"networking.gke.io/interfaces":                     true,
		"editor.example.com/write-counter":                 false,
		"delivery.example.com/tracking-id":                 false,
		"kubectl.kubernetes.io/last-applied-configuration": false,
		"notome.io/key":                                    false,
		"unlisted":                                         false,
	} {
		if got := AnnotationReachesPods(key, declared, prefixes); got != want {
			t.Errorf("AnnotationReachesPods(%q) = %v, want %v", key, got, want)
		}
	}
	if AnnotationReachesPods("note", nil, prefixes) {
		t.Errorf("a bare key reaches the pods only when the Component declares it")
	}
}

// Configured prefixes select which annotations reach pods.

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

// Runner templates carry the listed pod annotations.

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
