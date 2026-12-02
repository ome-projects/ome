package service

import (
	"context"
	"maps"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func servingPod(port int32) *corev1.PodSpec {
	return &corev1.PodSpec{Containers: []corev1.Container{{
		Name:  "runner",
		Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: port}},
	}}}
}

func TestBuildServiceDropsEveryListedEntry(t *testing.T) {
	kept := map[string]string{"editor.example.com/write-counter": "1", "scrape.example.com/port": "8080"}
	annotations := map[string]string{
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
	maps.Copy(annotations, kept)
	componentMeta := metav1.ObjectMeta{Name: "service-engine", Namespace: "team-a", Annotations: maps.Clone(annotations)}

	service := buildService(componentMeta, nil, servingPod(8080), nil, testingutils.ShippedPodOnlyAnnotationPrefixes(t))

	if diff := cmp.Diff(kept, service.Annotations); diff != "" {
		t.Errorf("the Service's annotations (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(annotations, componentMeta.Annotations); diff != "" {
		t.Errorf("the component metadata changed (-before +after):\n%s", diff)
	}
}

func TestReconcileLeavesTheAnnotationsOfAnExistingService(t *testing.T) {
	stored := map[string]string{"prometheus.io/scrape": "true", "example.com/owner": "team-a"}
	existing := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "service-engine", Namespace: "team-a", Annotations: maps.Clone(stored)},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "service-engine"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 8000}},
		},
	}
	c := fakeclient.New(t, fakeclient.WithObjects(existing))
	componentMeta := metav1.ObjectMeta{
		Name: "service-engine", Namespace: "team-a",
		Annotations: map[string]string{"editor.example.com/write-counter": "1"},
	}

	if _, err := NewServiceReconciler(c, c.Scheme(), componentMeta, nil, servingPod(8080), nil, testingutils.ShippedPodOnlyAnnotationPrefixes(t)).Reconcile(); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	got := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(existing), got); err != nil {
		t.Fatalf("read the Service after the reconcile: %v", err)
	}
	if len(got.Spec.Ports) != 1 || got.Spec.Ports[0].Port != 8080 {
		t.Fatalf("ports = %+v, want the reconcile to move the Service to port 8080", got.Spec.Ports)
	}
	if diff := cmp.Diff(stored, got.Annotations); diff != "" {
		t.Errorf("the existing Service's annotations changed (-before +after):\n%s", diff)
	}
}
