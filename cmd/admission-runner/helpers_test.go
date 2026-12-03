package main

import (
	"fmt"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// The control plane validates the admission plan across clusters.

var splitMembers = []string{"member-a", "member-b", "member-c"}

func splitRegistrations(t *testing.T) []*unstructured.Unstructured {
	t.Helper()
	var out []*unstructured.Unstructured
	for _, name := range splitMembers {
		out = append(out, toUnstructured(t, &v1beta1.WorkloadCluster{
			TypeMeta:   metav1.TypeMeta{APIVersion: "ome.io/v1beta1", Kind: "WorkloadCluster"},
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: v1beta1.WorkloadClusterSpec{ClusterSource: v1beta1.ClusterConnectionSource{
				KubeConfig: &v1beta1.KubeConfigSource{SecretRef: corev1.SecretReference{Name: name, Namespace: "ome"}},
			}},
		}))
	}
	return out
}

func toUnstructured(t *testing.T, obj runtime.Object) *unstructured.Unstructured {
	t.Helper()
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		t.Fatal(fmt.Errorf("convert %T: %w", obj, err))
	}
	u := &unstructured.Unstructured{Object: content}
	unstructured.RemoveNestedField(u.Object, "metadata", "creationTimestamp")
	unstructured.RemoveNestedField(u.Object, "status")
	return u
}

// The runner checks its inputs, starts the manager and reports the result.

func checkRunnerReadError(t *testing.T, got, want error) {
	t.Helper()
	if got == nil || want == nil || reflect.TypeOf(got) != reflect.TypeOf(want) || got.Error() != want.Error() {
		t.Fatalf("runner returned %T %v, reader returned %T %v", got, got, want, want)
	}
}
