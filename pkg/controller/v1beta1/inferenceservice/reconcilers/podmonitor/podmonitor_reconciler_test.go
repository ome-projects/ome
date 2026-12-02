package podmonitor

import (
	"context"
	"errors"
	"testing"

	"k8s.io/utils/ptr"

	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	settings "sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig/testdata"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestMonitorForAComponentWithAnExtraEndpointUsesTheInstalledScrapeSettings(t *testing.T) {
	cm := settings.EarlierConfigMap()
	cm.Namespace, cm.Name = constants.OMENamespace, constants.InferenceServiceConfigMapName
	meta := metav1.ObjectMeta{Annotations: map[string]string{constants.ExtraPodMetricsEndpointsAnnotationKey: "extra:/counts"}}
	ports := []corev1.ContainerPort{{Name: "first", ContainerPort: 8000}, {Name: "metrics", ContainerPort: 9000}}
	for _, tc := range []struct {
		name, omit         string
		ports              []corev1.ContainerPort
		wantPort, interval string
	}{
		{"earlier installation", "", ports, "metrics", "10s"},
		{"path omitted", "path", ports, "", "10s"},
		{"interval omitted", "interval", ports, "", ""},
		{"preferred name omitted", "port", ports, "first", "10s"},
		{"container declares no ports", "", nil, "http", "10s"},
		{"fallback omitted", "fallbackPort", nil, "", "10s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := cm
			if tc.omit != "" {
				input = settings.WithValue(t, cm, "podMonitor."+tc.omit, "")
			}
			cfg, err := controllerconfig.NewInferenceServicesConfigCached(nil, fake.NewSimpleClientset(input))
			require.NoError(t, err)
			pod := &corev1.PodSpec{Containers: []corev1.Container{{Ports: tc.ports}}}
			endpoints := createPodMonitor(meta, pod, cfg.PodMonitor).Spec.PodMetricsEndpoints
			var want []monitoringv1.PodMetricsEndpoint
			if tc.wantPort != "" {
				want = append(want, monitoringv1.PodMetricsEndpoint{Path: "/metrics", Port: &tc.wantPort, Interval: "10s"})
			}
			want = append(want, monitoringv1.PodMetricsEndpoint{Path: "/counts", Port: ptr.To("extra"), Interval: monitoringv1.Duration(tc.interval)})
			require.Equal(t, want, endpoints)
		})
	}
}

// countedClient builds a client on scheme from the options and counts the
// creates and updates the reconciler makes.
func countedClient(t *testing.T, scheme *runtime.Scheme, opts ...fakeclient.Option) (client.Client, *fakeclient.Calls, *fakeclient.Calls) {
	t.Helper()
	creates := fakeclient.CountingVerb(fakeclient.Create)
	updates := fakeclient.CountingVerb(fakeclient.Update)
	opts = append([]fakeclient.Option{fakeclient.WithScheme(scheme), creates, updates}, opts...)
	return fakeclient.New(t, opts...), creates, updates
}

func TestMetricsPortName(t *testing.T) {
	tests := []struct {
		name     string
		podSpec  *corev1.PodSpec
		expected string
	}{
		{
			name:     "nil podSpec falls back to http",
			podSpec:  nil,
			expected: "http",
		},
		{
			name:     "no containers falls back to http",
			podSpec:  &corev1.PodSpec{},
			expected: "http",
		},
		{
			name: "no ports falls back to http",
			podSpec: &corev1.PodSpec{
				Containers: []corev1.Container{{Name: "main"}},
			},
			expected: "http",
		},
		{
			name: "single http port returns http",
			podSpec: &corev1.PodSpec{
				Containers: []corev1.Container{{
					Name: "main",
					Ports: []corev1.ContainerPort{
						{ContainerPort: 30000, Name: "http"},
					},
				}},
			},
			expected: "http",
		},
		{
			name: "metrics port preferred over http",
			podSpec: &corev1.PodSpec{
				Containers: []corev1.Container{{
					Name: "main",
					Ports: []corev1.ContainerPort{
						{ContainerPort: 30080, Name: "http"},
						{ContainerPort: 9090, Name: "metrics"},
					},
				}},
			},
			expected: "metrics",
		},
		{
			name: "metrics port preferred even if listed first",
			podSpec: &corev1.PodSpec{
				Containers: []corev1.Container{{
					Name: "main",
					Ports: []corev1.ContainerPort{
						{ContainerPort: 9090, Name: "metrics"},
						{ContainerPort: 30080, Name: "http"},
					},
				}},
			},
			expected: "metrics",
		},
		{
			name: "unnamed port falls back to http",
			podSpec: &corev1.PodSpec{
				Containers: []corev1.Container{{
					Name: "main",
					Ports: []corev1.ContainerPort{
						{ContainerPort: 8080},
					},
				}},
			},
			expected: "http",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			monitor := createPodMonitor(metav1.ObjectMeta{}, tt.podSpec, scrapeValues())
			require.Len(t, monitor.Spec.PodMetricsEndpoints, 1)
			require.NotNil(t, monitor.Spec.PodMetricsEndpoints[0].Port)
			assert.Equal(t, tt.expected, *monitor.Spec.PodMetricsEndpoints[0].Port)
		})
	}
}

func TestPodMonitorReconciler_Create(t *testing.T) {
	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)
	c, creates, updates := countedClient(t, scheme)

	meta := metav1.ObjectMeta{Name: "my-isvc-engine", Namespace: "prod"}
	podSpec := &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name: "main",
			Ports: []corev1.ContainerPort{
				{ContainerPort: 30000, Name: "http"},
			},
		}},
	}

	r := NewPodMonitorReconciler(c, scheme, meta, podSpec, scrapeValues())
	obj, err := r.Reconcile()
	require.NoError(t, err)
	require.NotNil(t, obj)

	got := &monitoringv1.PodMonitor{}
	err = c.Get(context.Background(), types.NamespacedName{Name: meta.Name, Namespace: meta.Namespace}, got)
	require.NoError(t, err)

	assert.Equal(t, meta.Name, got.Name)
	assert.Equal(t, meta.Namespace, got.Namespace)
	assert.Equal(t, map[string]string{"app": meta.Name}, got.Labels)
	assert.Equal(t, []string{"prod"}, got.Spec.NamespaceSelector.MatchNames)
	assert.Equal(t, map[string]string{"app": meta.Name}, got.Spec.Selector.MatchLabels)
	require.Len(t, got.Spec.PodMetricsEndpoints, 1)
	assert.Equal(t, "http", *got.Spec.PodMetricsEndpoints[0].Port)
	assert.Equal(t, "/metrics", got.Spec.PodMetricsEndpoints[0].Path)
	assert.Equal(t, monitoringv1.Duration("10s"), got.Spec.PodMetricsEndpoints[0].Interval)
	assert.Equal(t, 1, creates.Count())
	assert.Equal(t, 0, updates.Count())
}

func TestPodMonitorReconciler_Create_RouterWithMetricsPort(t *testing.T) {
	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)
	c, creates, _ := countedClient(t, scheme)

	meta := metav1.ObjectMeta{Name: "my-isvc-router", Namespace: "prod"}
	podSpec := &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name: "main",
			Ports: []corev1.ContainerPort{
				{ContainerPort: 30080, Name: "http"},
				{ContainerPort: 9090, Name: "metrics"},
			},
		}},
	}

	r := NewPodMonitorReconciler(c, scheme, meta, podSpec, scrapeValues())
	obj, err := r.Reconcile()
	require.NoError(t, err)
	require.NotNil(t, obj)

	got := &monitoringv1.PodMonitor{}
	err = c.Get(context.Background(), types.NamespacedName{Name: meta.Name, Namespace: meta.Namespace}, got)
	require.NoError(t, err)

	require.Len(t, got.Spec.PodMetricsEndpoints, 1)
	assert.Equal(t, "metrics", *got.Spec.PodMetricsEndpoints[0].Port)
	assert.Equal(t, 1, creates.Count())
}

// TestPodMonitorReconciler_Create_ExtraEndpoints mirrors an HTTP-router
// pod: a "metrics" port scraped at /metrics plus a second "http" port whose
// /engine_metrics surface is declared via the extra-endpoints annotation. The
// built PodMonitor must carry the default endpoint first, then the extra.
func TestPodMonitorReconciler_Create_ExtraEndpoints(t *testing.T) {
	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)
	c, creates, _ := countedClient(t, scheme)

	meta := metav1.ObjectMeta{
		Name:      "my-isvc-router",
		Namespace: "prod",
		Annotations: map[string]string{
			constants.ExtraPodMetricsEndpointsAnnotationKey: "http:/engine_metrics",
		},
	}
	podSpec := &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name: "main",
			Ports: []corev1.ContainerPort{
				{ContainerPort: 29000, Name: "metrics"},
				{ContainerPort: 8000, Name: "http"},
			},
		}},
	}

	r := NewPodMonitorReconciler(c, scheme, meta, podSpec, scrapeValues())
	obj, err := r.Reconcile()
	require.NoError(t, err)
	require.NotNil(t, obj)

	got := &monitoringv1.PodMonitor{}
	err = c.Get(context.Background(), types.NamespacedName{Name: meta.Name, Namespace: meta.Namespace}, got)
	require.NoError(t, err)

	require.Len(t, got.Spec.PodMetricsEndpoints, 2)
	// Default /metrics endpoint stays first.
	assert.Equal(t, "metrics", *got.Spec.PodMetricsEndpoints[0].Port)
	assert.Equal(t, "/metrics", got.Spec.PodMetricsEndpoints[0].Path)
	assert.Equal(t, monitoringv1.Duration("10s"), got.Spec.PodMetricsEndpoints[0].Interval)
	// Annotation-declared endpoint is appended.
	assert.Equal(t, "http", *got.Spec.PodMetricsEndpoints[1].Port)
	assert.Equal(t, "/engine_metrics", got.Spec.PodMetricsEndpoints[1].Path)
	assert.Equal(t, monitoringv1.Duration("10s"), got.Spec.PodMetricsEndpoints[1].Interval)
	assert.Equal(t, 1, creates.Count())
}

func TestPodMonitorReconciler_Update_WhenSpecDiffers(t *testing.T) {
	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)
	meta := metav1.ObjectMeta{Name: "svc-update", Namespace: "ns-update"}

	oldPort := "old-port"
	existing := &monitoringv1.PodMonitor{
		ObjectMeta: metav1.ObjectMeta{
			Name:            meta.Name,
			Namespace:       meta.Namespace,
			ResourceVersion: "123",
		},
		Spec: monitoringv1.PodMonitorSpec{
			Selector: metav1.LabelSelector{
				MatchLabels: map[string]string{"app": meta.Name},
			},
			NamespaceSelector: monitoringv1.NamespaceSelector{
				MatchNames: []string{meta.Namespace},
			},
			PodMetricsEndpoints: []monitoringv1.PodMetricsEndpoint{
				{Port: &oldPort, Path: "/metrics", Interval: "30s"},
			},
		},
	}

	c, _, updates := countedClient(t, scheme, fakeclient.WithObjects(existing))

	podSpec := &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:  "main",
			Ports: []corev1.ContainerPort{{ContainerPort: 30000, Name: "http"}},
		}},
	}
	r := NewPodMonitorReconciler(c, scheme, meta, podSpec, scrapeValues())
	obj, err := r.Reconcile()
	require.NoError(t, err)
	require.NotNil(t, obj)

	got := &monitoringv1.PodMonitor{}
	err = c.Get(context.Background(), types.NamespacedName{Name: meta.Name, Namespace: meta.Namespace}, got)
	require.NoError(t, err)
	assert.Equal(t, "http", *got.Spec.PodMetricsEndpoints[0].Port)
	assert.Equal(t, monitoringv1.Duration("10s"), got.Spec.PodMetricsEndpoints[0].Interval)
	assert.Equal(t, 1, updates.Count())
}

func TestIntervalUpdateKeepsCollectorSettings(t *testing.T) {
	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)
	meta := metav1.ObjectMeta{Name: "engine", Namespace: "team-a"}
	values := scrapeValues()
	current := createPodMonitor(meta, podWithPorts("metrics"), values)
	current.Labels["collector"] = "external"
	current.Annotations = map[string]string{"example.com/owner": "team-a"}
	current.Finalizers = []string{"example.com/export"}
	current.Spec.JobLabel = "service"
	current.Spec.PodMetricsEndpoints[0].Scheme = "https"
	cl, _, updates := countedClient(t, scheme, fakeclient.WithObjects(current))

	values.Interval = "30s"
	r := NewPodMonitorReconciler(cl, scheme, meta, podWithPorts("metrics"), values)
	_, err := r.Reconcile()
	require.NoError(t, err)
	got := &monitoringv1.PodMonitor{}
	require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(current), got))
	assert.Equal(t, current.Labels, got.Labels)
	assert.Equal(t, current.Annotations, got.Annotations)
	assert.Equal(t, current.Finalizers, got.Finalizers)
	assert.Equal(t, current.Spec.JobLabel, got.Spec.JobLabel)
	require.Len(t, got.Spec.PodMetricsEndpoints, 1)
	assert.Equal(t, "https", got.Spec.PodMetricsEndpoints[0].Scheme)
	assert.Equal(t, monitoringv1.Duration("30s"), got.Spec.PodMetricsEndpoints[0].Interval)
	_, err = r.Reconcile()
	require.NoError(t, err)
	assert.Equal(t, 1, updates.Count())
}

func TestIntervalUpdateRespectsTheMonitorOwner(t *testing.T) {
	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)
	meta := metav1.ObjectMeta{Name: "engine", Namespace: "team-a"}
	values := scrapeValues()
	current := createPodMonitor(meta, podWithPorts("metrics"), values)
	owner := metav1.OwnerReference{APIVersion: "ome.io/v1beta1", Kind: "InferenceService",
		Name: "service-a", UID: "first", Controller: ptr.To(true)}
	current.OwnerReferences = []metav1.OwnerReference{owner}
	cl, _, updates := countedClient(t, scheme, fakeclient.WithObjects(current))

	values.Interval = "30s"
	r := NewPodMonitorReconciler(cl, scheme, meta, podWithPorts("metrics"), values)
	owner.Name, owner.UID = "service-b", "second"
	r.PodMonitor.OwnerReferences = []metav1.OwnerReference{owner}
	_, err := r.Reconcile()
	require.ErrorContains(t, err, "already owned")
	assert.Equal(t, 0, updates.Count())
	got := &monitoringv1.PodMonitor{}
	require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(current), got))
	assert.Equal(t, current.OwnerReferences, got.OwnerReferences)
	assert.Equal(t, current.Spec.PodMetricsEndpoints, got.Spec.PodMetricsEndpoints)
}

func TestPodMonitorReconciler_NoOp_WhenEqual(t *testing.T) {
	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)
	meta := metav1.ObjectMeta{Name: "svc-eq", Namespace: "ns-eq"}

	httpPort := "http"
	existing := &monitoringv1.PodMonitor{
		ObjectMeta: metav1.ObjectMeta{
			Name:      meta.Name,
			Namespace: meta.Namespace,
			Labels:    map[string]string{"app": meta.Name},
		},
		Spec: monitoringv1.PodMonitorSpec{
			Selector: metav1.LabelSelector{
				MatchLabels: map[string]string{"app": meta.Name},
			},
			NamespaceSelector: monitoringv1.NamespaceSelector{
				MatchNames: []string{meta.Namespace},
			},
			PodMetricsEndpoints: []monitoringv1.PodMetricsEndpoint{
				{Port: &httpPort, Path: "/metrics", Interval: "10s"},
			},
		},
	}

	c, creates, updates := countedClient(t, scheme, fakeclient.WithObjects(existing))

	podSpec := &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:  "main",
			Ports: []corev1.ContainerPort{{ContainerPort: 30000, Name: "http"}},
		}},
	}
	r := NewPodMonitorReconciler(c, scheme, meta, podSpec, scrapeValues())
	obj, err := r.Reconcile()
	require.NoError(t, err)
	require.NotNil(t, obj)

	assert.Equal(t, 0, updates.Count())
	assert.Equal(t, 0, creates.Count())
}

func TestPodMonitorReconciler_NoOp_WhenOperatorDefaulted(t *testing.T) {
	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)
	meta := metav1.ObjectMeta{Name: "svc-defaulted", Namespace: "ns-defaulted"}

	httpPort := "http"
	// Mimic what the Prometheus operator stores: the same managed fields OME
	// sets, plus operator defaults (scheme/scrapeTimeout/honorLabels).
	existing := &monitoringv1.PodMonitor{
		ObjectMeta: metav1.ObjectMeta{
			Name:      meta.Name,
			Namespace: meta.Namespace,
			Labels:    map[string]string{"app": meta.Name},
		},
		Spec: monitoringv1.PodMonitorSpec{
			Selector: metav1.LabelSelector{
				MatchLabels: map[string]string{"app": meta.Name},
			},
			NamespaceSelector: monitoringv1.NamespaceSelector{
				MatchNames: []string{meta.Namespace},
			},
			PodMetricsEndpoints: []monitoringv1.PodMetricsEndpoint{{
				Port:          &httpPort,
				Path:          "/metrics",
				Interval:      "10s",
				Scheme:        "http",
				ScrapeTimeout: "10s",
				HonorLabels:   true,
			}},
		},
	}

	c, creates, updates := countedClient(t, scheme, fakeclient.WithObjects(existing))

	podSpec := &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:  "main",
			Ports: []corev1.ContainerPort{{ContainerPort: 30000, Name: "http"}},
		}},
	}
	r := NewPodMonitorReconciler(c, scheme, meta, podSpec, scrapeValues())
	obj, err := r.Reconcile()
	require.NoError(t, err)
	require.NotNil(t, obj)

	// Steady state: no PUT despite the operator-defaulted endpoint fields.
	assert.Equal(t, 0, updates.Count())
	assert.Equal(t, 0, creates.Count())
}

func TestPodMonitorReconciler_ErrorPaths(t *testing.T) {
	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)
	meta := metav1.ObjectMeta{Name: "svc-err", Namespace: "ns-err"}
	podSpec := &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:  "main",
			Ports: []corev1.ContainerPort{{ContainerPort: 30000, Name: "http"}},
		}},
	}

	t.Run("get error", func(t *testing.T) {
		c, _, _ := countedClient(t, scheme, fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errors.New("get failure")))
		r := NewPodMonitorReconciler(c, scheme, meta, podSpec, scrapeValues())
		obj, err := r.Reconcile()
		assert.Error(t, err)
		assert.Nil(t, obj)
	})

	t.Run("create error", func(t *testing.T) {
		c, creates, _ := countedClient(t, scheme, fakeclient.FailingVerb(fakeclient.Create, fakeclient.EveryCall, errors.New("create failure")))
		r := NewPodMonitorReconciler(c, scheme, meta, podSpec, scrapeValues())
		obj, err := r.Reconcile()
		assert.Error(t, err)
		assert.Nil(t, obj)
		assert.Equal(t, 1, creates.Count())
	})

	t.Run("update error", func(t *testing.T) {
		oldPort := "old"
		existing := &monitoringv1.PodMonitor{
			ObjectMeta: metav1.ObjectMeta{Name: meta.Name, Namespace: meta.Namespace},
			Spec: monitoringv1.PodMonitorSpec{
				Selector:            metav1.LabelSelector{MatchLabels: map[string]string{"app": meta.Name}},
				NamespaceSelector:   monitoringv1.NamespaceSelector{MatchNames: []string{meta.Namespace}},
				PodMetricsEndpoints: []monitoringv1.PodMetricsEndpoint{{Port: &oldPort, Path: "/old", Interval: "30s"}},
			},
		}
		c, _, updates := countedClient(t, scheme, fakeclient.WithObjects(existing), fakeclient.FailingVerb(fakeclient.Update, fakeclient.EveryCall, errors.New("update failure")))
		r := NewPodMonitorReconciler(c, scheme, meta, podSpec, scrapeValues())
		obj, err := r.Reconcile()
		assert.Error(t, err)
		assert.Nil(t, obj)
		assert.Equal(t, 1, updates.Count())
	})
}

func Test_semanticPodMonitorEquals(t *testing.T) {
	httpPort := "http"
	metricsPort := "metrics"
	selector := metav1.LabelSelector{MatchLabels: map[string]string{"app": "svc"}}
	nsSelector := monitoringv1.NamespaceSelector{MatchNames: []string{"ns"}}

	base := &monitoringv1.PodMonitor{
		Spec: monitoringv1.PodMonitorSpec{
			Selector:            selector,
			NamespaceSelector:   nsSelector,
			PodMetricsEndpoints: []monitoringv1.PodMetricsEndpoint{{Port: &httpPort, Path: "/metrics", Interval: "10s"}},
		},
	}

	same := &monitoringv1.PodMonitor{
		Spec: monitoringv1.PodMonitorSpec{
			Selector:            selector,
			NamespaceSelector:   nsSelector,
			PodMetricsEndpoints: []monitoringv1.PodMetricsEndpoint{{Port: &httpPort, Path: "/metrics", Interval: "10s"}},
		},
	}
	assert.True(t, semanticPodMonitorEquals(base, same))

	// The Prometheus operator defaults scheme/scrapeTimeout/honorLabels/etc.
	// onto the stored object. The live endpoint is richer than the minimal one
	// OME builds, but it must still be treated as equal so we don't issue a
	// no-op Update every reconcile.
	defaulted := &monitoringv1.PodMonitor{
		Spec: monitoringv1.PodMonitorSpec{
			Selector:          selector,
			NamespaceSelector: nsSelector,
			PodMetricsEndpoints: []monitoringv1.PodMetricsEndpoint{{
				Port:          &httpPort,
				Path:          "/metrics",
				Interval:      "10s",
				Scheme:        "http",
				ScrapeTimeout: "10s",
				HonorLabels:   true,
			}},
		},
	}
	assert.True(t, semanticPodMonitorEquals(base, defaulted))

	diffPort := &monitoringv1.PodMonitor{
		Spec: monitoringv1.PodMonitorSpec{
			Selector:            selector,
			NamespaceSelector:   nsSelector,
			PodMetricsEndpoints: []monitoringv1.PodMetricsEndpoint{{Port: &metricsPort, Path: "/metrics", Interval: "10s"}},
		},
	}
	assert.False(t, semanticPodMonitorEquals(base, diffPort))

	diffInterval := &monitoringv1.PodMonitor{
		Spec: monitoringv1.PodMonitorSpec{
			Selector:            selector,
			NamespaceSelector:   nsSelector,
			PodMetricsEndpoints: []monitoringv1.PodMetricsEndpoint{{Port: &httpPort, Path: "/metrics", Interval: "30s"}},
		},
	}
	assert.False(t, semanticPodMonitorEquals(base, diffInterval))

	diffSelector := &monitoringv1.PodMonitor{
		Spec: monitoringv1.PodMonitorSpec{
			Selector:            metav1.LabelSelector{MatchLabels: map[string]string{"app": "other"}},
			NamespaceSelector:   nsSelector,
			PodMetricsEndpoints: []monitoringv1.PodMetricsEndpoint{{Port: &httpPort, Path: "/metrics", Interval: "10s"}},
		},
	}
	assert.False(t, semanticPodMonitorEquals(base, diffSelector))
}
