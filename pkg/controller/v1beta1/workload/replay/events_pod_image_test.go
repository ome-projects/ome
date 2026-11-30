package replay

import (
	"fmt"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestPodImageWritesOnlyTheNamedRunner(t *testing.T) {
	ctx := t.Context()
	d := mustDriver(t, resumedSurge)
	source := d.podName(PodRef{Index: 0})
	replacement := d.podName(PodRef{Index: 0, Ordinal: 1})
	read := func(name string) *corev1.Pod {
		t.Helper()
		pod, err := d.getPod(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		return pod
	}
	if err := d.patchPod(ctx, source, func(p *corev1.Pod) {
		p.Spec.NodeName = "node-a"
		sidecar := corev1.Container{Name: "metrics", Image: "example.com/metrics:v1"}
		p.Spec.Containers = append([]corev1.Container{sidecar}, p.Spec.Containers...)
		p.Status.ContainerStatuses[0].RestartCount = 2
	}); err != nil {
		t.Fatal(err)
	}
	original := read(source)
	peer := read(replacement)
	template := d.spec.Image
	ownerGeneration := d.owner.Generation
	revisions := func() *appsv1.ControllerRevisionList {
		t.Helper()
		var list appsv1.ControllerRevisionList
		if err := d.cli.List(ctx, &list); err != nil {
			t.Fatal(err)
		}
		return &list
	}
	recorded := revisions()
	const other = "example.com/runner:v3"
	images := []string{other, other, original.Spec.Containers[1].Image}
	before := original
	for _, image := range images {
		event := fmt.Sprintf("    events:\n      - pod.image: {pod: {index: 0}, image: %s, uid: %s}\n", image, original.UID)
		s, err := Parse([]byte(resumedSurge+event), Vocabulary{Events: map[string][]string{}})
		if err != nil {
			t.Fatal(err)
		}
		if err := d.apply(ctx, s.Timeline[0].Events[0]); err != nil {
			t.Fatal(err)
		}
		got := read(source)
		want := before.DeepCopy()
		if want.Spec.Containers[1].Image != image {
			if got.ResourceVersion == before.ResourceVersion {
				t.Fatal("the image changed without a new resource version")
			}
			want.Generation++
			want.ResourceVersion = got.ResourceVersion
			want.Spec.Containers[1].Image = image
		}
		if !equality.Semantic.DeepEqual(got, want) {
			t.Fatalf("pod after setting %s = %+v, want %+v", image, got, want)
		}
		before = got
	}
	if !equality.Semantic.DeepEqual(peer, read(replacement)) || !equality.Semantic.DeepEqual(recorded, revisions()) ||
		d.owner.Generation != ownerGeneration || d.spec.Image != template {
		t.Fatal("the image write changed the replacement pod, a revision, or the desired template")
	}
	// The replacement can receive the write before its first runner starts.
	pending := "    events:\n      - pod.image: {pod: {index: 0, ordinal: 1}, image: " + other + "}\n"
	s, err := Parse([]byte(resumedSurge+pending), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.apply(ctx, s.Timeline[0].Events[0]); err != nil {
		t.Fatal(err)
	}
	got := read(replacement)
	if got.Spec.Containers[0].Image != other || got.UID != peer.UID || !equality.Semantic.DeepEqual(peer.Status, got.Status) {
		t.Fatalf("pending replacement after the write = %+v", got)
	}
}

func TestPodImageRevisionCheckStillFindsOtherChanges(t *testing.T) {
	const events = "    events:\n      - pod.image: {pod: {index: 0}, image: broken}\n"
	s, err := Parse([]byte(resumedSurge+events), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = Run(t.Context(), s, Options{Observer: func(v TickView) {
		p := v.Pods[0][0]
		check := func(change func(*corev1.Pod), want int) {
			t.Helper()
			got := p.DeepCopy()
			change(got)
			v.PodWrites = []PodWrite{{Verb: "status-patch", Pod: got}}
			if findings := CheckLabelTruth(v); len(findings) != want {
				t.Errorf("got %v, want %d findings", findings, want)
			}
		}
		check(func(*corev1.Pod) {}, 0)
		check(func(p *corev1.Pod) { p.UID = "replacement" }, 1)
		check(func(p *corev1.Pod) { p.Spec.Containers[0].Image = "unexpected" }, 1)
		check(func(p *corev1.Pod) { p.Labels[query.LabelRevisionHash] = v.Pods[0][1].Labels[query.LabelRevisionHash] }, 1)
	}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPodImageRefusesAnInvalidWrite(t *testing.T) {
	for _, tc := range []struct{ event, want string }{
		{"pod.image: {image: app}", "needs a pod reference"},
		{"pod.image: {pod: {index: 0}}", "nonempty runner image"},
		{"pod.image: {pod: {index: 0}, image: ' app'}", "whitespace"},
		{"pod.image[x]: {pod: {index: 0}, image: app}", "takes no variant"},
		{"pod.image: {pod: {index: 0}, image: app, container: metrics}", "not one of pod, image, uid"},
		{"pod.image: {pod: {index: 5}, image: app}", "not found"},
	} {
		t.Run(tc.event, func(t *testing.T) {
			s, err := Parse([]byte(resumedSurge+"    events:\n      - "+tc.event+"\n"), Vocabulary{})
			if err == nil {
				d := mustDriver(t, resumedSurge)
				err = d.apply(t.Context(), s.Timeline[0].Events[0])
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestPodImageRequiresTheSameLivePodToRestore(t *testing.T) {
	for _, tc := range []struct{ name, change, want string }{
		{"replaced", "pod.uidRotated: {pod: {index: 0}}", "has UID"},
		{"deleting", "pod.terminating: {pod: {index: 0}}", "terminating or terminal"},
		{"failed", "pod.phaseTerminal[Failed]: {pod: {index: 0}}", "terminating or terminal"},
		{"no runner", "", "has no runner container"},
	} {
		t.Run(tc.name, func(t *testing.T) { refusedRestore(t, tc.change, tc.want) })
	}
}

// A refused restore leaves the pod untouched. An empty change tests a
// template whose runner is missing from the pod.
func refusedRestore(t *testing.T, change, want string) {
	ctx := t.Context()
	d := mustDriver(t, resumedSurge)
	name := d.podName(PodRef{})
	before, err := d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	events := "    events:\n      - pod.image: {pod: {index: 0}, image: broken}\n"
	if change != "" {
		events += "      - " + change + "\n"
	}
	events += fmt.Sprintf("      - pod.image: {pod: {index: 0}, image: %s, uid: %s}\n", before.Spec.Containers[0].Image, before.UID)
	s, err := Parse([]byte(resumedSurge+events), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	steps := s.Timeline[0].Events
	for _, ev := range steps[:len(steps)-1] {
		if err := d.apply(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	if change == "" {
		d.spec.ContainerName = "missing-runner"
	}
	prior, err := d.getPod(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.apply(ctx, steps[len(steps)-1]); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("restore = %v, want %q", err, want)
	}
	after, err := d.getPod(ctx, name)
	if err != nil || !equality.Semantic.DeepEqual(after, prior) {
		t.Fatalf("a refused restore changed pod %s: %v", name, err)
	}
}
