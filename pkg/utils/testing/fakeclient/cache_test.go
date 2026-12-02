package fakeclient_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestCachedListReturnsEachMatchingPodOnce(t *testing.T) {
	const field = "spec.containers.image"
	p := pod("a", "node-a")
	p.Spec.Containers = []corev1.Container{
		{Name: "first", Image: "image-a"},
		{Name: "second", Image: "image-b"},
		{Name: "third", Image: "image-a"},
	}
	cache := fakeclient.Cached(t, fakeclient.New(t, fakeclient.WithObjects(p)), nil,
		fakeclient.WithIndex(&corev1.Pod{}, field, func(obj client.Object) []string {
			var images []string
			for _, container := range obj.(*corev1.Pod).Spec.Containers {
				images = append(images, container.Image)
			}
			return images
		}))
	list := &corev1.PodList{}
	if err := cache.List(t.Context(), list, client.MatchingFields{field: "image-a"}); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 1 {
		t.Fatalf("the index returned %d pods for one matching pod", len(list.Items))
	}
}
