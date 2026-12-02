package strategies

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	duckv1 "knative.dev/pkg/apis/duck/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/ingress/interfaces"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/ingress/services"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestKubernetesIngressStrategy_GetName(t *testing.T) {
	strategy := createKubernetesIngressStrategy(t)
	assert.Equal(t, "KubernetesIngress", strategy.GetName())
}

func TestKubernetesIngressStrategy_Reconcile(t *testing.T) {
	tests := []struct {
		name                  string
		isvc                  *v1beta1.InferenceService
		ingressConfig         *controllerconfig.IngressConfig
		existingIngress       *netv1.Ingress
		expectedError         bool
		expectedIngressReady  corev1.ConditionStatus
		expectIngressCreation bool
		// componentNotReady leaves every component condition unset, so the
		// builder answers that the Component cannot back a rule yet.
		componentNotReady bool
	}{
		{
			name: "component not ready writes the condition and builds nothing",
			isvc: createTestInferenceServiceWithRouterRaw("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       false,
				IngressDomain:          "example.com",
				IngressClassName:       ptr.To("nginx"),
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			expectedIngressReady: corev1.ConditionFalse,
			componentNotReady:    true,
		},
		{
			name: "successful reconcile with predictor only",
			isvc: createTestInferenceServiceRaw("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       false,
				IngressDomain:          "example.com",
				IngressClassName:       ptr.To("nginx"),
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			expectedError:         false,
			expectedIngressReady:  corev1.ConditionTrue,
			expectIngressCreation: true,
		},
		{
			name: "successful reconcile with router",
			isvc: createTestInferenceServiceWithRouterRaw("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       false,
				IngressDomain:          "example.com",
				IngressClassName:       ptr.To("nginx"),
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			expectedError:         false,
			expectedIngressReady:  corev1.ConditionTrue,
			expectIngressCreation: true,
		},
		{
			name: "successful reconcile with decoder",
			isvc: createTestInferenceServiceWithDecoderRaw("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       false,
				IngressDomain:          "example.com",
				IngressClassName:       ptr.To("nginx"),
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			expectedError:         false,
			expectedIngressReady:  corev1.ConditionTrue,
			expectIngressCreation: true,
		},
		{
			name: "ingress creation disabled",
			isvc: createTestInferenceServiceRaw("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       false,
				IngressDomain:          "example.com",
				IngressClassName:       ptr.To("nginx"),
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: true,
			},
			expectedError:         false,
			expectedIngressReady:  corev1.ConditionTrue,
			expectIngressCreation: false,
		},
		{
			name: "cluster local visibility",
			isvc: createTestInferenceServiceWithClusterLocalRaw("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       false,
				IngressDomain:          "example.com",
				IngressClassName:       ptr.To("nginx"),
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			expectedError:         false,
			expectedIngressReady:  corev1.ConditionTrue,
			expectIngressCreation: true,
		},
		{
			name: "cluster local domain",
			isvc: createTestInferenceServiceRaw("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       false,
				IngressDomain:          "svc.cluster.local",
				IngressClassName:       ptr.To("nginx"),
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			expectedError:         false,
			expectedIngressReady:  corev1.ConditionTrue,
			expectIngressCreation: true,
		},
		{
			name: "update existing ingress",
			isvc: createTestInferenceServiceRaw("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       false,
				IngressDomain:          "example.com",
				IngressClassName:       ptr.To("nginx"),
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			existingIngress: &netv1.Ingress{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
				},
			},
			expectedError:         false,
			expectedIngressReady:  corev1.ConditionTrue,
			expectIngressCreation: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := fakeclient.Scheme(t)

			if !tt.componentNotReady {
				setComponentStatusReadyRaw(tt.isvc)
			}

			// The URL names the target Service's port, so every pass that
			// reaches it reads a Service that declares one.
			objs := append(backendServices(tt.isvc), tt.isvc)
			if tt.existingIngress != nil {
				objs = append(objs, tt.existingIngress)
			}

			fakeClient := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(objs...))

			// Use the proper constructor to create the strategy with builder
			opts := interfaces.ReconcilerOptions{
				Client:        fakeClient,
				Scheme:        scheme,
				IngressConfig: tt.ingressConfig,
				IsvcConfig:    &controllerconfig.InferenceServicesConfig{},
			}
			strategy := NewKubernetesIngressStrategy(opts, services.NewDomainService(), services.NewPathService())

			err := strategy.Reconcile(context.Background(), tt.isvc)

			if tt.expectedError {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			condition := tt.isvc.Status.GetCondition(v1beta1.IngressReady)
			assert.Equal(t, tt.expectedIngressReady, condition.Status)
			if tt.componentNotReady {
				assert.Equal(t, "ComponentNotReady", condition.Reason)
				assert.Nil(t, tt.isvc.Status.URL)
				assert.Error(t, fakeClient.Get(context.Background(), types.NamespacedName{Name: tt.isvc.Name, Namespace: tt.isvc.Namespace}, &netv1.Ingress{}), "no Ingress is built")
				return
			}
			assert.NotNil(t, tt.isvc.Status.URL)
			assert.NotNil(t, tt.isvc.Status.Address)
		})
	}
}

func TestKubernetesIngressStrategy_CreateRawURL(t *testing.T) {
	tests := []struct {
		name        string
		isvc        *v1beta1.InferenceService
		config      *controllerconfig.IngressConfig
		expectedURL string
	}{
		{
			name: "simple domain generation",
			isvc: createTestInferenceServiceRaw("test-isvc", "default"),
			config: &controllerconfig.IngressConfig{
				UrlScheme:      "https",
				IngressDomain:  "example.com",
				DomainTemplate: "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
			},
			expectedURL: "https://test-isvc.default.example.com",
		},
		{
			name: "custom domain template",
			isvc: createTestInferenceServiceRaw("test-isvc", "default"),
			config: &controllerconfig.IngressConfig{
				UrlScheme:      "http",
				IngressDomain:  "local.dev",
				DomainTemplate: "{{.Name}}-service.{{.IngressDomain}}",
			},
			expectedURL: "http://test-isvc-service.local.dev",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			strategy := &KubernetesIngressStrategy{
				ingressConfig: tt.config,
				domainService: services.NewDomainService(),
			}

			url, err := strategy.createRawURL(tt.isvc)
			assert.NoError(t, err)
			assert.Equal(t, tt.expectedURL, url.String())
		})
	}
}

func TestKubernetesIngressStrategy_GetRawServiceHost(t *testing.T) {
	tests := []struct {
		name          string
		isvc          *v1beta1.InferenceService
		clusterDomain string
		expectedHost  string
	}{
		{
			name:          "with router",
			isvc:          createTestInferenceServiceWithRouterRaw("test-isvc", "default"),
			clusterDomain: "cluster.local",
			expectedHost:  "test-isvc-router.default.svc.cluster.local",
		},
		{
			// Engine Service is named "<isvc>-engine" (constants.EngineServiceName);
			// "<isvc>" resolves to no Service.
			name:          "without router",
			isvc:          createTestInferenceServiceRaw("test-isvc", "default"),
			clusterDomain: "cluster.local",
			expectedHost:  "test-isvc-engine.default.svc.cluster.local",
		},
		{
			// The suffix is the cluster domain the ingress block names, not a
			// value of the binary's own.
			name:          "configured cluster domain",
			isvc:          createTestInferenceServiceRaw("test-isvc", "default"),
			clusterDomain: "example.org",
			expectedHost:  "test-isvc-engine.default.svc.example.org",
		},
		{
			name:          "no cluster domain renders the short name",
			isvc:          createTestInferenceServiceRaw("test-isvc", "default"),
			clusterDomain: "",
			expectedHost:  "test-isvc-engine.default",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			strategy := createKubernetesIngressStrategy(t).(*KubernetesIngressStrategy)
			strategy.ingressConfig.ClusterDomain = tt.clusterDomain
			assert.Equal(t, tt.expectedHost, strategy.getRawServiceHost(tt.isvc))
		})
	}
}

func TestKubernetesIngressStrategy_SemanticIngressEquals(t *testing.T) {
	tests := []struct {
		name     string
		desired  *netv1.Ingress
		existing *netv1.Ingress
		expected bool
	}{
		{
			name: "identical ingresses",
			desired: &netv1.Ingress{
				Spec: netv1.IngressSpec{
					Rules: []netv1.IngressRule{
						{
							Host: "test.example.com",
						},
					},
				},
			},
			existing: &netv1.Ingress{
				Spec: netv1.IngressSpec{
					Rules: []netv1.IngressRule{
						{
							Host: "test.example.com",
						},
					},
				},
			},
			expected: true,
		},
		{
			name: "different ingresses",
			desired: &netv1.Ingress{
				Spec: netv1.IngressSpec{
					Rules: []netv1.IngressRule{
						{
							Host: "test.example.com",
						},
					},
				},
			},
			existing: &netv1.Ingress{
				Spec: netv1.IngressSpec{
					Rules: []netv1.IngressRule{
						{
							Host: "different.example.com",
						},
					},
				},
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			strategy := createKubernetesIngressStrategy(t)
			result := strategy.(*KubernetesIngressStrategy).semanticIngressEquals(tt.desired, tt.existing)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// Helper functions
func createKubernetesIngressStrategy(t *testing.T) interfaces.IngressStrategy {
	scheme := fakeclient.Scheme(t)

	fakeClient := fakeclient.New(t, fakeclient.WithScheme(scheme))

	opts := interfaces.ReconcilerOptions{
		Client: fakeClient,
		Scheme: scheme,
		IngressConfig: &controllerconfig.IngressConfig{
			EnableGatewayAPI: false,
			IngressDomain:    "example.com",
			ClusterDomain:    "cluster.local",
			IngressClassName: ptr.To("nginx"),
			DomainTemplate:   "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
			UrlScheme:        "https",
		},
		IsvcConfig: &controllerconfig.InferenceServicesConfig{},
	}

	return NewKubernetesIngressStrategy(opts, services.NewDomainService(), services.NewPathService())
}

func createTestInferenceServiceRaw(name, namespace string) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{},
		},
		Status: v1beta1.InferenceServiceStatus{
			Status: duckv1.Status{
				Conditions: []apis.Condition{},
			},
		},
	}
}

func createTestInferenceServiceWithRouterRaw(name, namespace string) *v1beta1.InferenceService {
	isvc := createTestInferenceServiceRaw(name, namespace)
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	return isvc
}

func createTestInferenceServiceWithDecoderRaw(name, namespace string) *v1beta1.InferenceService {
	isvc := createTestInferenceServiceRaw(name, namespace)
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	return isvc
}

func createTestInferenceServiceWithClusterLocalRaw(name, namespace string) *v1beta1.InferenceService {
	isvc := createTestInferenceServiceRaw(name, namespace)
	isvc.Labels = map[string]string{
		constants.VisibilityLabel: constants.ClusterLocalVisibility,
	}
	return isvc
}

func setComponentStatusReadyRaw(isvc *v1beta1.InferenceService) {
	isvc.Status.SetCondition(v1beta1.EngineReady, &apis.Condition{
		Type:   v1beta1.EngineReady,
		Status: corev1.ConditionTrue,
	})

	if isvc.Spec.Router != nil {
		isvc.Status.SetCondition(v1beta1.RouterReady, &apis.Condition{
			Type:   v1beta1.RouterReady,
			Status: corev1.ConditionTrue,
		})
	}

	if isvc.Spec.Decoder != nil {
		isvc.Status.SetCondition(v1beta1.DecoderReady, &apis.Condition{
			Type:   v1beta1.DecoderReady,
			Status: corev1.ConditionTrue,
		})
	}
}

func TestKubernetesIngressStrategy_URLWithPort(t *testing.T) {
	tests := []struct {
		name                string
		isvc                *v1beta1.InferenceService
		ingressConfig       *controllerconfig.IngressConfig
		services            []corev1.Service
		expectedURLHost     string
		expectedAddressHost string
	}{
		{
			name: "engine only with custom port",
			isvc: createTestInferenceServiceRaw("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				ClusterDomain:          "cluster.local",
				EnableGatewayAPI:       false,
				IngressDomain:          "example.com",
				IngressClassName:       ptr.To("nginx"),
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: true, // Skip ingress creation to focus on URL
			},
			services: []corev1.Service{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-isvc-engine",
						Namespace: "default",
					},
					Spec: corev1.ServiceSpec{
						Ports: []corev1.ServicePort{
							{Port: 8081},
						},
					},
				},
			},
			expectedURLHost: "test-isvc.default.example.com:8081",
			// Cluster-local address targets the actual engine Service
			// ("<isvc>-engine") — the same one the port was read from.
			expectedAddressHost: "test-isvc-engine.default.svc.cluster.local:8081",
		},
		{
			name: "with router and custom port",
			isvc: createTestInferenceServiceWithRouterRaw("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				ClusterDomain:          "cluster.local",
				EnableGatewayAPI:       false,
				IngressDomain:          "example.com",
				IngressClassName:       ptr.To("nginx"),
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: true,
			},
			services: []corev1.Service{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-isvc-router",
						Namespace: "default",
					},
					Spec: corev1.ServiceSpec{
						Ports: []corev1.ServicePort{
							{Port: 8082},
						},
					},
				},
			},
			expectedURLHost:     "test-isvc.default.example.com:8082",
			expectedAddressHost: "test-isvc-router.default.svc.cluster.local:8082",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := fakeclient.Scheme(t)

			setComponentStatusReadyRaw(tt.isvc)

			objs := []client.Object{tt.isvc}
			for i := range tt.services {
				objs = append(objs, &tt.services[i])
			}

			fakeClient := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(objs...))

			opts := interfaces.ReconcilerOptions{
				Client:        fakeClient,
				Scheme:        scheme,
				IngressConfig: tt.ingressConfig,
				IsvcConfig:    &controllerconfig.InferenceServicesConfig{},
			}
			strategy := NewKubernetesIngressStrategy(opts, services.NewDomainService(), services.NewPathService())

			err := strategy.Reconcile(context.Background(), tt.isvc)

			assert.NoError(t, err)
			assert.NotNil(t, tt.isvc.Status.URL)
			assert.Equal(t, tt.expectedURLHost, tt.isvc.Status.URL.Host)
			assert.NotNil(t, tt.isvc.Status.Address)
			assert.Equal(t, tt.expectedAddressHost, tt.isvc.Status.Address.URL.Host)
		})
	}
}

// The controller creates a missing Ingress.

// The test: a pass over a service with no Ingress creates one in the same
// pass that writes status.url, so the URL never names an Ingress that does
// not exist.
func TestKubernetesIngressStrategy_Reconcile_CreatesTheIngressWhenAbsent(t *testing.T) {
	isvc := createTestInferenceServiceRaw("test-isvc", "default")
	setComponentStatusReadyRaw(isvc)
	cl := fakeclient.New(t, fakeclient.WithScheme(fakeclient.Scheme(t)), fakeclient.WithObjects(isvc, targetServiceRaw(isvc, 8080)))
	strategy := NewKubernetesIngressStrategy(interfaces.ReconcilerOptions{
		Client: cl,
		Scheme: cl.Scheme(),
		IngressConfig: &controllerconfig.IngressConfig{
			IngressDomain:    "example.com",
			IngressClassName: ptr.To("nginx"),
			DomainTemplate:   "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
			UrlScheme:        "https",
		},
		IsvcConfig: &controllerconfig.InferenceServicesConfig{},
	}, services.NewDomainService(), services.NewPathService())

	require.NoError(t, strategy.Reconcile(context.Background(), isvc))
	require.NotNil(t, isvc.Status.URL)
	ingress := &netv1.Ingress{}
	require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, ingress), "the pass that writes status.url also writes the Ingress")
	require.NotEmpty(t, ingress.Spec.Rules)
}

// The published URL waits for the backend service port.

// The Ingress and both status addresses wait for the serving port and publish it on retry.
func TestKubernetesIngressStrategy_URLWaitsForTheServicePort(t *testing.T) {
	t.Run("ingress and addresses", func(t *testing.T) { checkServicePortWait(t, false) })
	t.Run("addresses only", func(t *testing.T) { checkServicePortWait(t, true) })
}

// The Service can disappear between building the Ingress and reading its status address.
func deleteBackendAfterIngressCreate(isvc *v1beta1.InferenceService) interceptor.Funcs {
	return interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if err := c.Create(ctx, obj, opts...); err != nil {
			return err
		}
		if _, ok := obj.(*netv1.Ingress); ok {
			return c.Delete(ctx, targetServiceRaw(isvc, 8081))
		}
		return nil
	}}
}

func checkServicePortWait(t *testing.T, disableIngress bool) {
	t.Helper()
	isvc := createTestInferenceServiceRaw("test-isvc", "default")
	setComponentStatusReadyRaw(isvc)
	cl := fakeclient.New(t, fakeclient.WithObjects(isvc), fakeclient.WithInterceptors(deleteBackendAfterIngressCreate(isvc)))
	strategy := NewKubernetesIngressStrategy(interfaces.ReconcilerOptions{
		Client: cl,
		Scheme: cl.Scheme(),
		IngressConfig: &controllerconfig.IngressConfig{
			DisableIngressCreation: disableIngress,
			ClusterDomain:          "cluster.local",
			IngressDomain:          "example.com",
			IngressClassName:       ptr.To("nginx"),
			DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
			UrlScheme:              "https",
		},
		IsvcConfig: &controllerconfig.InferenceServicesConfig{},
	}, services.NewDomainService(), services.NewPathService())
	ctx := context.Background()

	requireNoURLYet := func(t *testing.T, err error, want string) {
		t.Helper()
		require.ErrorContains(t, err, want, "the pass ends with the error so it is retried")
		require.Nil(t, isvc.Status.URL, "no URL until the port is read")
		require.Nil(t, isvc.Status.Address, "no address until the port is read")
		condition := isvc.Status.GetCondition(v1beta1.IngressReady)
		require.NotNil(t, condition)
		require.Equal(t, corev1.ConditionFalse, condition.Status)
		require.Equal(t, "TargetServicePortNotAvailable", condition.Reason)
		require.Contains(t, condition.Message, want)
	}

	requireNoURLYet(t, strategy.Reconcile(ctx, isvc), "not found")
	key := types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}
	require.True(t, apierrors.IsNotFound(cl.Get(ctx, key, &netv1.Ingress{})))

	service := targetServiceRaw(isvc, 8081)
	service.Spec.Ports = nil
	require.NoError(t, cl.Create(ctx, service))
	requireNoURLYet(t, strategy.Reconcile(ctx, isvc), "declares no port")
	require.True(t, apierrors.IsNotFound(cl.Get(ctx, key, &netv1.Ingress{})))

	service.Spec.Ports = []corev1.ServicePort{{Port: 8081}}
	require.NoError(t, cl.Update(ctx, service))
	if !disableIngress {
		requireNoURLYet(t, strategy.Reconcile(ctx, isvc), "not found")
		require.NoError(t, cl.Create(ctx, targetServiceRaw(isvc, 8081)))
	}
	require.NoError(t, strategy.Reconcile(ctx, isvc))
	ingress := &netv1.Ingress{}
	if err := cl.Get(ctx, key, ingress); disableIngress {
		require.True(t, apierrors.IsNotFound(err))
	} else {
		require.NoError(t, err)
		require.Equal(t, int32(8081), ingress.Spec.Rules[0].HTTP.Paths[0].Backend.Service.Port.Number)
	}
	require.Equal(t, "test-isvc.default.example.com:8081", isvc.Status.URL.Host)
	require.Equal(t, "test-isvc-engine.default.svc.cluster.local:8081", isvc.Status.Address.URL.Host)
	require.Equal(t, corev1.ConditionTrue, isvc.Status.GetCondition(v1beta1.IngressReady).Status)
}
