package podimage

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const (
	runnerName    = "ome-container"
	originalImage = "example.com/runner:v1"
	otherImage    = "example.com/runner:v2"
)

var podKey = client.ObjectKey{Namespace: "team-a", Name: "svc-a-engine-0"}

// livePod is a Running pod with a sidecar ahead of its runner and a kubelet
// status for both containers.
func livePod() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: podKey.Namespace, Name: podKey.Name, UID: "pod-uid-1", Generation: 1,
			Labels: map[string]string{"example.com/revision": "rev-a"},
		},
		Spec: corev1.PodSpec{
			NodeName: "node-a",
			Containers: []corev1.Container{
				{Name: "metrics", Image: "example.com/metrics:v1"},
				{Name: runnerName, Image: originalImage},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "metrics", Image: "example.com/metrics:v1", Ready: true},
				{Name: runnerName, Image: originalImage, Ready: true, RestartCount: 2},
			},
		},
	}
}

func storedPod(t *testing.T, c client.Client) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{}
	if err := c.Get(t.Context(), podKey, pod); err != nil {
		t.Fatal(err)
	}
	return pod
}

func TestValidateAcceptsWhatAPodUpdateAccepts(t *testing.T) {
	for _, tc := range []struct{ variant, image, want string }{
		{"", "app", ""},
		{"", "example.com/runner@sha256:0123abcd", ""},
		{"x", "app", "takes no variant"},
		{"", "", "nonempty runner image"},
		{"", " app", "whitespace"},
		{"", "app\t", "whitespace"},
	} {
		err := Validate(tc.variant, tc.image)
		if tc.want == "" && err != nil {
			t.Errorf("Validate(%q, %q) = %v, want no error", tc.variant, tc.image, err)
		}
		if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("Validate(%q, %q) = %v, want %q", tc.variant, tc.image, err, tc.want)
		}
	}
}

func TestPatchChangesOnlyTheNamedContainerImage(t *testing.T) {
	c := fake.NewClientBuilder().WithObjects(livePod()).Build()
	before := storedPod(t, c)
	if err := Patch(t.Context(), c, storedPod(t, c), runnerName, otherImage, string(before.UID)); err != nil {
		t.Fatal(err)
	}
	after := storedPod(t, c)
	want := before.DeepCopy()
	want.Spec.Containers[1].Image = otherImage
	want.Generation++
	if after.ResourceVersion == before.ResourceVersion {
		t.Error("a changed image kept the resource version")
	}
	want.ResourceVersion = after.ResourceVersion
	if !equality.Semantic.DeepEqual(after, want) {
		t.Fatalf("pod after the write = %+v, want %+v", after, want)
	}
	// The same image again is no write: the API server stores nothing new.
	if err := Patch(t.Context(), c, storedPod(t, c), runnerName, otherImage, ""); err != nil {
		t.Fatal(err)
	}
	if again := storedPod(t, c); !equality.Semantic.DeepEqual(again, after) {
		t.Fatalf("the same image again changed the pod: %+v, want %+v", again, after)
	}
}

func TestPatchRefusesAStaleRead(t *testing.T) {
	c := fake.NewClientBuilder().WithObjects(livePod()).Build()
	stale := storedPod(t, c)
	fresh := stale.DeepCopy()
	fresh.Labels["example.com/touched"] = "true"
	if err := c.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	if err := Patch(t.Context(), c, stale, runnerName, otherImage, ""); !apierrors.IsConflict(err) {
		t.Fatalf("a write from a stale read = %v, want a conflict", err)
	}
	if got := storedPod(t, c).Spec.Containers[1].Image; got != originalImage {
		t.Fatalf("a refused write left the runner at %s", got)
	}
}

func TestPatchRefusesAPodThatCannotTakeTheImage(t *testing.T) {
	now := metav1.Now()
	for _, tc := range []struct {
		name       string
		read       func(*corev1.Pod)
		image, uid string
		want       string
	}{
		{"terminating", func(p *corev1.Pod) { p.DeletionTimestamp = &now }, otherImage, "", "terminating or terminal"},
		{"failed", func(p *corev1.Pod) { p.Status.Phase = corev1.PodFailed }, otherImage, "", "terminating or terminal"},
		{"succeeded", func(p *corev1.Pod) { p.Status.Phase = corev1.PodSucceeded }, otherImage, "", "terminating or terminal"},
		{"another pod under the name", func(*corev1.Pod) {}, otherImage, "pod-uid-9", "has UID"},
		{"no runner", func(p *corev1.Pod) { p.Spec.Containers = p.Spec.Containers[:1] }, otherImage, "", "has no runner container"},
		{"empty image", func(*corev1.Pod) {}, "", "", "nonempty runner image"},
		{"padded image", func(*corev1.Pod) {}, otherImage + " ", "", "whitespace"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithObjects(livePod()).Build()
			before := storedPod(t, c)
			read := before.DeepCopy()
			tc.read(read)
			err := Patch(t.Context(), c, read, runnerName, tc.image, tc.uid)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
			if after := storedPod(t, c); !equality.Semantic.DeepEqual(after, before) {
				t.Fatalf("a refused write changed the pod: %+v, want %+v", after, before)
			}
		})
	}
}
