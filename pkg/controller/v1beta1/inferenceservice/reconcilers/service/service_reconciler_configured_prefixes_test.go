package service

import (
	"maps"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestPodOnlyPrefixesPreserveLoadBalancerSettings(t *testing.T) {
	const address = "192.0.2.8"
	meta := metav1.ObjectMeta{
		Name: "engine", Namespace: "team-a",
		Annotations: map[string]string{
			constants.ServiceType:    string(corev1.ServiceTypeLoadBalancer),
			constants.LoadBalancerIP: address,
		},
	}
	for _, prefix := range []string{constants.ServiceType, constants.LoadBalancerIP} {
		t.Run(prefix, func(t *testing.T) {
			cl := fakeclient.New(t)
			r := NewServiceReconciler(cl, cl.Scheme(), meta, nil, servingPod(8080), nil, []string{prefix})
			_, err := r.Reconcile()
			require.NoError(t, err)
			stored := &corev1.Service{}
			require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(r.Service), stored))
			require.NotContains(t, stored.Annotations, prefix)
			require.Equal(t, corev1.ServiceTypeLoadBalancer, stored.Spec.Type)
			require.Equal(t, address, stored.Spec.LoadBalancerIP)
		})
	}
}

func TestBuildServiceFollowsTheConfiguredPrefixes(t *testing.T) {
	others := map[string]string{
		"k8s.grafana.com/scrape":           "true",
		"loki.grafana.com/scrape":          "true",
		"prometheus.io/scrape":             "true",
		"networking.gke.io/interfaces":     `[{"interfaceName":"eth0"}]`,
		"editor.example.com/write-counter": "1",
		"scrape.example.com/port":          "8080",
	}
	annotations := map[string]string{
		"rdma.ome.io/auto-inject":          "true",
		"runtime.ome.io/shm-profile":       "default",
		"ome.io/inject-model-init":         "true",
		"ome.io/inject-fine-tuned-adapter": "adapter-a",
		"ome.io/inject-serving-sidecar":    "true",
	}
	maps.Copy(annotations, others)
	componentMeta := metav1.ObjectMeta{Name: "service-engine", Namespace: "team-a", Annotations: annotations}

	absent := buildService(componentMeta, nil, servingPod(8080), nil, nil)
	if diff := cmp.Diff(others, absent.Annotations); diff != "" {
		t.Errorf("the Service's annotations with no configured prefix (-want +got):\n%s", diff)
	}

	added := buildService(componentMeta, nil, servingPod(8080), nil, []string{"scrape.example.com/"})
	delete(others, "scrape.example.com/port")
	if diff := cmp.Diff(others, added.Annotations); diff != "" {
		t.Errorf("the Service's annotations with one configured prefix (-want +got):\n%s", diff)
	}
}
