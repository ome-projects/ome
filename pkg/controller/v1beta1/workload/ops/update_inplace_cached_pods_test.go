package ops

import (
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestInPlacePatchesLeaveListedPodUnchanged(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "engine", Namespace: "ns", Labels: map[string]string{query.LabelRevisionHash: "v1"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "model", Image: "model:v1"}}},
	}
	c := fakeclient.New(t, fakeclient.WithObjects(pod))
	key := client.ObjectKeyFromObject(pod)
	annotation := constants.InferenceServiceInPlaceImageTransitionAnnotationKey
	read := func() *corev1.Pod {
		t.Helper()
		list := &corev1.PodList{}
		if err := c.List(t.Context(), list); err != nil || len(list.Items) != 1 {
			t.Fatalf("list pods: %v, got %d pods", err, len(list.Items))
		}
		return &list.Items[0]
	}
	check := func(before, listed *corev1.Pod) *corev1.Pod {
		t.Helper()
		if !reflect.DeepEqual(before, listed) {
			t.Errorf("patch changed the listed pod %s at version %s", key, before.ResourceVersion)
		}
		return read()
	}
	listed := read()
	before := listed.DeepCopy()
	if err := patchInPlaceImageTransition(t.Context(), c, listed, &inPlaceImageTransition{TargetImages: map[string]string{"model": "model:v2"}}); err != nil {
		t.Fatal(err)
	}
	listed = check(before, listed)
	if listed.Annotations[annotation] == "" {
		t.Fatal("the stored pod needs the image transition")
	}
	before = listed.DeepCopy()
	target := podTemplateChanges{revisionHash: "v2", spec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "model", Image: "model:v2"}}}}
	if issued, err := patchPodTemplate(t.Context(), c, listed, target); !issued || err != nil {
		t.Fatalf("patch onto v2: issued %t, error %v", issued, err)
	}
	listed = check(before, listed)
	if listed.Spec.Containers[0].Image != "model:v2" || listed.Labels[query.LabelRevisionHash] != "v2" {
		t.Fatal("the stored pod needs the requested image and revision")
	}
	before = listed.DeepCopy()
	if err := removeInPlaceImageTransition(t.Context(), c, listed); err != nil {
		t.Fatal(err)
	}
	if _, present := check(before, listed).Annotations[annotation]; present {
		t.Fatal("the stored pod still has the completed image transition")
	}
}
