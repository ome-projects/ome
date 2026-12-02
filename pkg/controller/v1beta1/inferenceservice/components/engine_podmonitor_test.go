package components

import (
	"testing"

	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	lws "sigs.k8s.io/lws/api/leaderworkerset/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestScrapeIntervalComesFromThePodMonitorBlock(t *testing.T) {
	for _, mode := range []constants.DeploymentModeType{constants.RawDeployment, constants.MultiNode} {
		t.Run(string(mode), func(t *testing.T) {
			cl := componentClient(t, fakeclient.WithTypes(lws.AddToScheme))
			deps := &ComponentDeps{Client: cl, Clientset: rawAutoscalerTestClientset(), Scheme: cl.Scheme(), Config: chartScrapeValues(t)}
			isvc := holdTestISVC(v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1), MaxReplicas: 1})
			meta := metav1.ObjectMeta{
				Name: isvc.Name + "-engine", Namespace: isvc.Namespace,
				Labels: map[string]string{"app": isvc.Name}, Annotations: extraEndpointsAnnotation(),
			}
			reconcile := func() []monitoringv1.PodMetricsEndpoint {
				t.Helper()
				engine := NewEngine(deps, ComponentInputs{DeploymentMode: mode}, isvc.Spec.Engine).(*Engine)
				pod := stableSubresourcesPod("http", "telemetry")
				request := mustComponentPDBRequest(t, &engine.BaseComponentFields, isvc, mode, v1beta1.EngineComponent, meta, &isvc.Spec.Engine.ComponentExtensionSpec)
				_, err := engine.reconcileDeployment(t.Context(), isvc, meta, pod, 1, pod.DeepCopy(), request)
				require.NoError(t, err)
				var monitor monitoringv1.PodMonitor
				require.NoError(t, cl.Get(t.Context(), client.ObjectKey{Namespace: meta.Namespace, Name: meta.Name}, &monitor))
				return monitor.Spec.PodMetricsEndpoints
			}

			require.Equal(t, []monitoringv1.PodMetricsEndpoint{
				{Port: ptr.To("http"), Path: "/metrics", Interval: "10s"},
				{Port: ptr.To("http"), Path: "/engine_metrics", Interval: "10s"},
			}, reconcile())
			deps.Config.PodMonitor = controllerconfig.PodMonitorConfig{Port: "telemetry", Path: "/stats", Interval: "30s"}
			require.Equal(t, []monitoringv1.PodMetricsEndpoint{
				{Port: ptr.To("telemetry"), Path: "/stats", Interval: "30s"},
				{Port: ptr.To("http"), Path: "/engine_metrics", Interval: "30s"},
			}, reconcile())
			deps.Config.PodMonitor.Interval = ""
			require.Equal(t, []monitoringv1.PodMetricsEndpoint{{Port: ptr.To("http"), Path: "/engine_metrics"}}, reconcile())
		})
	}
}
