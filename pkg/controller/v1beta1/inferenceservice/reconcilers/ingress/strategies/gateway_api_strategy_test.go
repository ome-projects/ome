package strategies

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	duckv1 "knative.dev/pkg/apis/duck/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/ingress/builders"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/ingress/interfaces"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/ingress/services"
	omefake "sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/validation"
)

func TestGatewayAPIStrategy_GetName(t *testing.T) {
	strategy := createGatewayAPIStrategy(t)
	assert.Equal(t, "GatewayAPI", strategy.GetName())
}

func TestGatewayAPIStrategy_Reconcile(t *testing.T) {
	tests := []struct {
		name                    string
		isvc                    *v1beta1.InferenceService
		ingressConfig           *controllerconfig.IngressConfig
		existingHTTPRoutes      []client.Object
		expectedError           bool
		expectedIngressReady    corev1.ConditionStatus
		expectedHTTPRoutesCount int
	}{
		{
			// Routes are created this pass but the gateway has not programmed
			// them yet (no parent status) — IngressReady must stay False, not
			// be overwritten to True.
			name: "fresh routes pending gateway programming",
			isvc: createTestInferenceServiceGateway("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       true,
				IngressDomain:          "example.com",
				OmeIngressGateway:      "istio-system/gateway",
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			expectedError:           false,
			expectedIngressReady:    corev1.ConditionFalse,
			expectedHTTPRoutesCount: 2, // engine + toplevel
		},
		{
			name: "fresh routes with router pending gateway programming",
			isvc: createTestInferenceServiceWithRouterGateway("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       true,
				IngressDomain:          "example.com",
				OmeIngressGateway:      "istio-system/gateway",
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			expectedError:           false,
			expectedIngressReady:    corev1.ConditionFalse,
			expectedHTTPRoutesCount: 3, // engine + router + toplevel
		},
		{
			name: "fresh routes with decoder pending gateway programming",
			isvc: createTestInferenceServiceWithDecoderGateway("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       true,
				IngressDomain:          "example.com",
				OmeIngressGateway:      "istio-system/gateway",
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			expectedError:           false,
			expectedIngressReady:    corev1.ConditionFalse,
			expectedHTTPRoutesCount: 3, // engine + decoder + toplevel
		},
		{
			name: "routes already programmed by the gateway",
			isvc: createTestInferenceServiceGateway("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       true,
				IngressDomain:          "example.com",
				OmeIngressGateway:      "istio-system/gateway",
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			existingHTTPRoutes: []client.Object{
				createReadyHTTPRoute("test-isvc-engine", "default"), // engine
				createReadyHTTPRoute("test-isvc", "default"),        // toplevel
			},
			expectedError:           false,
			expectedIngressReady:    corev1.ConditionTrue,
			expectedHTTPRoutesCount: 2,
		},
		{
			name: "ingress creation disabled",
			isvc: createTestInferenceServiceGateway("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       true,
				IngressDomain:          "example.com",
				OmeIngressGateway:      "istio-system/gateway",
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: true,
			},
			expectedError:           false,
			expectedIngressReady:    corev1.ConditionTrue,
			expectedHTTPRoutesCount: 0,
		},
		{
			name: "cluster local visibility pending gateway programming",
			isvc: createTestInferenceServiceWithClusterLocal("test-isvc", "default"),
			ingressConfig: &controllerconfig.IngressConfig{
				EnableGatewayAPI:       true,
				IngressDomain:          "example.com",
				OmeIngressGateway:      "istio-system/gateway",
				DomainTemplate:         "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
				UrlScheme:              "https",
				DisableIngressCreation: false,
			},
			expectedError:           false,
			expectedIngressReady:    corev1.ConditionFalse,
			expectedHTTPRoutesCount: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, v1beta1.AddToScheme(scheme))
			require.NoError(t, gatewayapiv1.Install(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))

			// Set component statuses to ready
			setComponentStatusReadyGateway(tt.isvc)
			makeHTTPRouteSpecsCurrent(t, tt.isvc, tt.ingressConfig, tt.existingHTTPRoutes)

			objs := []client.Object{tt.isvc}
			objs = append(objs, tt.existingHTTPRoutes...)

			// Status subresource so spec updates don't clobber seeded
			// route programming status (matches apiserver semantics).
			fakeClient := fakeclient.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(backendServices(tt.isvc)...).
				WithObjects(objs...).
				WithStatusSubresource(&gatewayapiv1.HTTPRoute{}).
				Build()

			// Use the proper constructor to create the strategy with builder
			opts := interfaces.ReconcilerOptions{
				Client:        fakeClient,
				Scheme:        scheme,
				IngressConfig: tt.ingressConfig,
				IsvcConfig:    &controllerconfig.InferenceServicesConfig{},
			}
			strategy := NewGatewayAPIStrategy(opts, services.NewDomainService(), services.NewPathService())

			err := strategy.Reconcile(context.Background(), tt.isvc)

			if tt.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.expectedIngressReady, tt.isvc.Status.GetCondition(v1beta1.IngressReady).Status)
			}
		})
	}
}

func TestGatewayAPIStrategy_Reconcile_AcceptedRoutesDuringScaleUp(t *testing.T) {
	for _, tt := range []struct {
		name          string
		readyReplicas int32
		serving       int32
		want          corev1.ConditionStatus
	}{
		{name: "serving capacity remains", readyReplicas: 4, serving: 4, want: corev1.ConditionTrue},
		{name: "ready replicas are out of rotation", readyReplicas: 4, serving: 0, want: corev1.ConditionFalse},
	} {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, v1beta1.AddToScheme(scheme))
			require.NoError(t, gatewayapiv1.Install(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))

			isvc := createTestInferenceServiceWithRouterGateway("test-isvc", "default")
			isvc.Generation = 2
			setComponentStatusReadyGateway(isvc)
			existingHTTPRoutes := []client.Object{
				createReadyHTTPRoute("test-isvc-engine", "default"),
				createReadyHTTPRoute("test-isvc-router", "default"),
				createReadyHTTPRoute("test-isvc", "default"),
			}
			makeHTTPRouteSpecsCurrent(t, isvc, gatewayTestIngressConfig(), existingHTTPRoutes)
			isvc.Status.SetCondition(v1beta1.EngineReady, &apis.Condition{
				Type:    v1beta1.EngineReady,
				Status:  corev1.ConditionFalse,
				Reason:  "InsufficientAvailable",
				Message: "component is converging to its desired replica count",
			})
			isvc.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{
				Type:   v1beta1.IngressReady,
				Status: corev1.ConditionTrue,
			})
			isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {
					ScaleTargetRef: &v1beta1.ScaleTargetRef{
						APIVersion: v1beta1.SchemeGroupVersion.String(),
						Kind:       "InferenceReplica",
						Name:       "test-isvc-engine",
					},
					Lifecycle: &v1beta1.LifecycleStatus{
						ObservedGeneration: 1,
						Replicas:           10,
						ReadyReplicas:      tt.readyReplicas,
						ServingReplicas:    tt.serving,
					},
				},
			}

			fakeClient := fakeclient.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(backendServices(isvc)...).
				WithObjects(append([]client.Object{isvc}, existingHTTPRoutes...)...).
				WithStatusSubresource(&gatewayapiv1.HTTPRoute{}).
				Build()
			strategy := createGatewayAPIStrategyWithClient(t, fakeClient)

			require.NoError(t, strategy.Reconcile(context.Background(), isvc))
			condition := isvc.Status.GetCondition(v1beta1.IngressReady)
			require.NotNil(t, condition)
			assert.Equal(t, tt.want, condition.Status)
		})
	}
}

func TestGatewayAPIStrategy_Reconcile_GateOnTrafficIntent(t *testing.T) {
	// The default BackendTrafficPolicy created by this strategy and the
	// per-ISVC BTP created by the traffic.Reconciler write the same
	// resource name. To prevent the two loops from fighting, this
	// strategy must skip BTP create/check when the operator has declared
	// traffic intent (spec.traffic or any ome.io/* annotation).
	//
	// Cases:
	//   - no intent  -> default BTP created (preserves prior behavior)
	//   - intent set -> default BTP NOT created (traffic.Reconciler owns it)
	alg := v1beta1.LoadBalancingTypeRoundRobin

	tests := []struct {
		name             string
		mutateIsvc       func(isvc *v1beta1.InferenceService)
		expectBTPCreated bool
	}{
		{
			name:             "no traffic intent: default BTP is created",
			mutateIsvc:       func(_ *v1beta1.InferenceService) {},
			expectBTPCreated: true,
		},
		{
			name: "traffic intent via spec.traffic: default BTP skipped",
			mutateIsvc: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Traffic = &v1beta1.TrafficSpec{Algorithm: &alg}
			},
			expectBTPCreated: false,
		},
		{
			name: "traffic intent via ome.io annotation: default BTP skipped",
			mutateIsvc: func(isvc *v1beta1.InferenceService) {
				if isvc.Annotations == nil {
					isvc.Annotations = map[string]string{}
				}
				isvc.Annotations["ome.io/circuit-breaker-max-connections"] = "1024"
			},
			expectBTPCreated: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, v1beta1.AddToScheme(scheme))
			require.NoError(t, gatewayapiv1.Install(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))

			isvc := createTestInferenceServiceGateway("test-isvc", "default")
			setComponentStatusReadyGateway(isvc)
			tt.mutateIsvc(isvc)

			fakeClient := fakeclient.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(backendServices(isvc)...).
				WithObjects(isvc).
				Build()

			opts := interfaces.ReconcilerOptions{
				Client: fakeClient,
				Scheme: scheme,
				IngressConfig: &controllerconfig.IngressConfig{
					EnableGatewayAPI:      true,
					IngressDomain:         "example.com",
					OmeIngressGateway:     "istio-system/gateway",
					DomainTemplate:        "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
					UrlScheme:             "https",
					ConsistentHashHeaders: []string{"x-routing-key"},
				},
				IsvcConfig: &controllerconfig.InferenceServicesConfig{},
			}
			strategy := NewGatewayAPIStrategy(opts, services.NewDomainService(), services.NewPathService())

			require.NoError(t, strategy.Reconcile(context.Background(), isvc))

			policy := &unstructured.Unstructured{}
			policy.SetGroupVersionKind(builders.BackendTrafficPolicyGVK)
			err := fakeClient.Get(context.Background(), types.NamespacedName{
				Name: isvc.Name, Namespace: isvc.Namespace,
			}, policy)

			if tt.expectBTPCreated {
				require.NoError(t, err, "expected default BTP to be created")
				// The created route BTP must merge into the Gateway-level parent
				// so it inherits its settings (e.g. circuitBreaker, timeout).
				spec, ok := policy.Object["spec"].(map[string]interface{})
				require.True(t, ok)
				assert.Equal(t, "StrategicMerge", spec["mergeType"])
			} else {
				assert.True(t, apierr.IsNotFound(err),
					"expected default BTP NOT to be created (traffic.Reconciler owns it); got err=%v", err)
			}
		})
	}
}

func TestGatewayAPIStrategy_ReconcileComponentHTTPRoute(t *testing.T) {
	tests := []struct {
		name           string
		isvc           *v1beta1.InferenceService
		componentType  string
		existingRoute  *gatewayapiv1.HTTPRoute
		expectedError  bool
		expectedCreate bool
		expectedUpdate bool
	}{
		{
			name:           "create new engine HTTPRoute",
			isvc:           createTestInferenceServiceGateway("test-isvc", "default"),
			componentType:  "engine",
			expectedError:  false,
			expectedCreate: true,
		},
		{
			name:           "create new router HTTPRoute",
			isvc:           createTestInferenceServiceWithRouterGateway("test-isvc", "default"),
			componentType:  "router",
			expectedError:  false,
			expectedCreate: true,
		},
		{
			name:           "create new decoder HTTPRoute",
			isvc:           createTestInferenceServiceWithDecoderGateway("test-isvc", "default"),
			componentType:  "decoder",
			expectedError:  false,
			expectedCreate: true,
		},
		{
			name:          "update existing HTTPRoute",
			isvc:          createTestInferenceServiceGateway("test-isvc", "default"),
			componentType: "engine",
			existingRoute: &gatewayapiv1.HTTPRoute{
				// Engine routes are named "<isvc>-engine"; the name must
				// match for the update path to be exercised.
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc-engine",
					Namespace: "default",
				},
			},
			expectedError:  false,
			expectedUpdate: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, v1beta1.AddToScheme(scheme))
			require.NoError(t, gatewayapiv1.Install(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))

			setComponentStatusReadyGateway(tt.isvc)

			objs := []client.Object{tt.isvc}
			if tt.existingRoute != nil {
				objs = append(objs, tt.existingRoute)
			}

			fakeClient := fakeclient.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(backendServices(tt.isvc)...).
				WithObjects(objs...).
				Build()

			strategy := createGatewayAPIStrategyWithClient(t, fakeClient)

			ready, err := strategy.(*GatewayAPIStrategy).reconcileComponentHTTPRoutes(context.Background(), tt.isvc, tt.componentType)

			if tt.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				if tt.expectedCreate {
					assert.False(t, ready, "a just-created route has no verified gateway status and must not count as ready")
					cond := tt.isvc.Status.GetCondition(v1beta1.IngressReady)
					require.NotNil(t, cond)
					assert.Equal(t, corev1.ConditionFalse, cond.Status)
				} else if tt.expectedUpdate {
					assert.False(t, ready, "an updated route must await status for its new generation")
					cond := tt.isvc.Status.GetCondition(v1beta1.IngressReady)
					require.NotNil(t, cond)
					assert.Equal(t, corev1.ConditionFalse, cond.Status)
				} else {
					assert.True(t, ready)
				}
			}
		})
	}
}

// typedNilHTTPRouteBuilder is a stub HTTPRouteBuilder that always returns
// a (*gatewayapiv1.HTTPRoute)(nil) wrapped in a non-nil client.Object, a
// shape a bare `== nil` check does not catch.
type typedNilHTTPRouteBuilder struct{}

func (typedNilHTTPRouteBuilder) BuildHTTPRoute(_ context.Context, _ *v1beta1.InferenceService, _ string) (client.Object, error) {
	return (*gatewayapiv1.HTTPRoute)(nil), nil
}

func (typedNilHTTPRouteBuilder) Endpoints(_ *v1beta1.InferenceService, _ string) ([]interfaces.Endpoint, error) {
	return nil, nil
}

// A builder that hands back a typed-nil *HTTPRoute inside a non-nil
// client.Object, with no error, broke its contract: the strategy refuses it
// with an error instead of dereferencing the nil route, and writes no
// condition it cannot explain. The stub is injected into the strategy struct,
// so the production builder's own answer is not in play.
func TestGatewayAPIStrategy_ReconcileComponentHTTPRoute_TypedNilBuilderDoesNotPanic(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(scheme))
	require.NoError(t, gatewayapiv1.Install(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))

	isvc := createTestInferenceServiceWithDecoderGateway("test-isvc", "default")

	fakeClient := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).Build()

	opts := interfaces.ReconcilerOptions{
		Client:        fakeClient,
		Scheme:        scheme,
		IngressConfig: &controllerconfig.IngressConfig{EnableGatewayAPI: true},
		IsvcConfig:    &controllerconfig.InferenceServicesConfig{},
	}
	strategy := NewGatewayAPIStrategy(opts, services.NewDomainService(), services.NewPathService()).(*GatewayAPIStrategy)

	strategy.httpRouteBuilder = typedNilHTTPRouteBuilder{}

	var err error
	var ready bool
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("reconcileComponentHTTPRoute panicked on a typed-nil HTTPRoute: %v", r)
			}
		}()
		ready, err = strategy.reconcileComponentHTTPRoutes(context.Background(), isvc, builders.DecoderComponent)
	}()

	require.Error(t, err, "a typed-nil route with no error is a broken builder contract")
	assert.False(t, ready)
	assert.Nil(t, isvc.Status.GetCondition(v1beta1.IngressReady), "the strategy writes no condition for a builder answer it cannot explain")
}

func TestGatewayAPIStrategy_CheckHTTPRouteStatuses(t *testing.T) {
	tests := []struct {
		name              string
		isvc              *v1beta1.InferenceService
		httpRoutes        []client.Object
		expectedError     bool
		expectedCondition corev1.ConditionStatus
	}{
		{
			// engine HTTPRoute is "<isvc>-engine"; top-level is "<isvc>".
			// Both lookups must succeed.
			name: "all HTTPRoutes ready",
			isvc: createTestInferenceServiceGateway("test-isvc", "default"),
			httpRoutes: []client.Object{
				createReadyHTTPRoute("test-isvc-engine", "default"), // engine
				createReadyHTTPRoute("test-isvc", "default"),        // toplevel
			},
			expectedError:     false,
			expectedCondition: corev1.ConditionTrue,
		},
		{
			name: "HTTPRoute not ready",
			isvc: createTestInferenceServiceGateway("test-isvc", "default"),
			httpRoutes: []client.Object{
				createNotReadyHTTPRoute("test-isvc-engine", "default"), // engine
				createReadyHTTPRoute("test-isvc", "default"),           // toplevel
			},
			expectedError:     false,
			expectedCondition: corev1.ConditionFalse,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, v1beta1.AddToScheme(scheme))
			require.NoError(t, gatewayapiv1.Install(scheme))

			objs := []client.Object{tt.isvc}
			objs = append(objs, tt.httpRoutes...)

			fakeClient := fakeclient.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(objs...).
				Build()

			strategy := createGatewayAPIStrategyWithClient(t, fakeClient)

			ready, err := strategy.(*GatewayAPIStrategy).checkHTTPRouteStatuses(context.Background(), tt.isvc, true)

			if tt.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.expectedCondition == corev1.ConditionTrue, ready)
				if tt.expectedCondition == corev1.ConditionFalse {
					condition := tt.isvc.Status.GetCondition(v1beta1.IngressReady)
					require.NotNil(t, condition)
					assert.Equal(t, corev1.ConditionFalse, condition.Status)
				}
			}
		})
	}
}

// TestGatewayAPIStrategy_CheckHTTPRouteStatuses_NotFoundIsTolerated pins
// that checkHTTPRouteStatuses treats IsNotFound as a tolerable absence,
// not a hard error. reconcileComponentHTTPRoute skips create when a
// component isn't Ready (the builder answers not ready), so during PD-disaggregated
// bring-up some routes do not exist yet; a hard error there would crash
// the reconcile every loop. The status-check must continue past the
// missing routes rather than failing.
func TestGatewayAPIStrategy_CheckHTTPRouteStatuses_NotFoundIsTolerated(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(scheme))
	require.NoError(t, gatewayapiv1.Install(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))

	// ISVC declares Engine + Router + Decoder so checkHTTPRouteStatuses
	// will iterate all four name slots ("<isvc>-engine", "<isvc>-router",
	// "<isvc>-decoder", "<isvc>"). None of them exist in the client.
	isvc := createTestInferenceServiceWithRouterGateway("test-isvc", "default")
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}

	// Pre-seed an IngressReady condition the way reconcileComponentHTTPRoute
	// would when it skipped a component (False / ComponentNotReady). The
	// status-check must not corrupt this.
	isvc.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{
		Type:    v1beta1.IngressReady,
		Status:  corev1.ConditionFalse,
		Reason:  "ComponentNotReady",
		Message: "engine component not ready for HTTPRoute creation",
	})

	// Fake client with NO HTTPRoutes pre-created.
	fakeClient := fakeclient.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(isvc).
		Build()

	strategy := createGatewayAPIStrategyWithClient(t, fakeClient)

	ready, err := strategy.(*GatewayAPIStrategy).checkHTTPRouteStatuses(context.Background(), isvc, false)
	assert.NoError(t, err, "checkHTTPRouteStatuses must tolerate NotFound and not return an error")
	assert.True(t, ready, "absent routes are the create-path's signal, not the status-check's")

	// The pre-seeded condition from the create-path is preserved
	// (status-check did not touch it).
	condition := isvc.Status.GetCondition(v1beta1.IngressReady)
	require.NotNil(t, condition)
	assert.Equal(t, corev1.ConditionFalse, condition.Status,
		"pre-existing IngressReady=False set by reconcileComponentHTTPRoute must be preserved")
	assert.Equal(t, "ComponentNotReady", condition.Reason)
}

// TestGatewayAPIStrategy_Reconcile_CreatePassInformerLagNotReady pins the
// create-pass informer-lag race: routes Created this pass are typically not
// visible to the cache-backed client yet, so checkHTTPRouteStatuses sees
// NotFound for them. That NotFound must not let IngressReady conclude True
// on the very pass that created un-programmed routes — readiness is decided
// on a later pass, once the watch observes the route and its real status.
func TestGatewayAPIStrategy_Reconcile_CreatePassInformerLagNotReady(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(scheme))
	require.NoError(t, gatewayapiv1.Install(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))

	isvc := createTestInferenceServiceGateway("test-isvc", "default")
	setComponentStatusReadyGateway(isvc)

	// Simulate informer lag: HTTPRoutes created during this pass stay
	// invisible to subsequent Gets, exactly like a cache that has not
	// caught up with the apiserver.
	createdRoutes := map[string]bool{}
	fakeClient := fakeclient.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(backendServices(isvc)...).
		WithObjects(isvc).
		WithStatusSubresource(&gatewayapiv1.HTTPRoute{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*gatewayapiv1.HTTPRoute); ok {
					createdRoutes[obj.GetName()] = true
				}
				return c.Create(ctx, obj, opts...)
			},
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*gatewayapiv1.HTTPRoute); ok && createdRoutes[key.Name] {
					return apierr.NewNotFound(gatewayapiv1.Resource("httproutes"), key.Name)
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	strategy := createGatewayAPIStrategyWithClient(t, fakeClient)
	require.NoError(t, strategy.Reconcile(context.Background(), isvc))

	// Routes were created on the server ...
	routes := &gatewayapiv1.HTTPRouteList{}
	require.NoError(t, fakeClient.List(context.Background(), routes, client.InNamespace("default")))
	assert.Len(t, routes.Items, 2, "engine + toplevel routes are created on the server")

	// ... but IngressReady must not be True until they are observed with
	// real gateway status.
	cond := isvc.Status.GetCondition(v1beta1.IngressReady)
	require.NotNil(t, cond)
	assert.Equal(t, corev1.ConditionFalse, cond.Status,
		"a route created this pass must not count toward IngressReady=True")
	assert.Equal(t, HTTPRouteParentStatusNotAvailable, cond.Reason)
}

// TestGatewayAPIStrategy_Reconcile_AlreadyExistsCacheLagNotReady pins the
// sibling lag shape: the route already exists on the server while the
// cache still reports NotFound, so the strategy's Create races into
// AlreadyExists. That is a routine cache-lag outcome, not a failure — the
// pass must report not-ready (no error) and let the watch-driven requeue
// re-check once the cache observes the route.
func TestGatewayAPIStrategy_Reconcile_AlreadyExistsCacheLagNotReady(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(scheme))
	require.NoError(t, gatewayapiv1.Install(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))

	isvc := createTestInferenceServiceGateway("test-isvc", "default")
	setComponentStatusReadyGateway(isvc)

	// Routes exist server-side (seeded), but every HTTPRoute Get returns
	// NotFound — a cache that lags a Create from a previous pass.
	fakeClient := fakeclient.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(backendServices(isvc)...).
		WithObjects(isvc,
			createReadyHTTPRoute("test-isvc-engine", "default"),
			createReadyHTTPRoute("test-isvc", "default")).
		WithStatusSubresource(&gatewayapiv1.HTTPRoute{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*gatewayapiv1.HTTPRoute); ok {
					return apierr.NewNotFound(gatewayapiv1.Resource("httproutes"), key.Name)
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	strategy := createGatewayAPIStrategyWithClient(t, fakeClient)
	require.NoError(t, strategy.Reconcile(context.Background(), isvc),
		"AlreadyExists from a cache-lagged Create is not an error")

	cond := isvc.Status.GetCondition(v1beta1.IngressReady)
	require.NotNil(t, cond)
	assert.Equal(t, corev1.ConditionFalse, cond.Status,
		"an unobserved route must not count toward IngressReady=True")
}

func TestSubdomainPublishesOnlyTheEntrypoint(t *testing.T) {
	isvc := createTestInferenceServiceWithRouterGateway("model", "team-a")
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{
		{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}},
		{Components: []v1beta1.ComponentType{v1beta1.RouterComponent}},
	}}
	cfg := gatewayTestIngressConfig()
	cfg.PerISVCSubdomain = true
	g := gatewayStrategyWithConfig(t, cfg)
	for _, svc := range backendServices(isvc) {
		require.NoError(t, g.client.Create(t.Context(), svc))
	}
	isvc.Status.SetCondition(v1beta1.EngineReady, &apis.Condition{Type: v1beta1.EngineReady, Status: corev1.ConditionTrue})
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	routes := &gatewayapiv1.HTTPRouteList{}
	require.NoError(t, g.client.List(t.Context(), routes))
	require.Empty(t, routes.Items, "an independently ready engine must not claim the model hostname")

	setComponentStatusReadyGateway(isvc)
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.NoError(t, g.client.List(t.Context(), routes))
	require.Len(t, routes.Items, 1)
	route := routes.Items[0]
	assert.Equal(t, isvc.Name, route.Name)
	assert.Equal(t, []gatewayapiv1.Hostname{"model.team-a.example.com"}, route.Spec.Hostnames)
	assert.Equal(t, "/", *route.Spec.Rules[0].Matches[0].Path.Value)
	assert.Equal(t, constants.RouterServiceName(isvc.Name), string(route.Spec.Rules[0].BackendRefs[0].Name))
}

func TestSubdomainWaitsForTheRouterAfterPublishingItsRoute(t *testing.T) {
	isvc := createTestInferenceServiceWithRouterGateway("model", "team-a")
	isvc.UID = "model-uid"
	cfg := gatewayTestIngressConfig()
	cfg.PerISVCSubdomain = true
	g := gatewayStrategyWithConfig(t, cfg)
	for _, svc := range backendServices(isvc) {
		require.NoError(t, g.client.Create(t.Context(), svc))
	}
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	route := &gatewayapiv1.HTTPRoute{}
	require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(isvc), route))
	markHTTPRouteAccepted(route)
	require.NoError(t, g.client.Status().Update(t.Context(), route))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.False(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))

	setComponentStatusReadyGateway(isvc)
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.True(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
}

func TestSubdomainKeepsAnotherServicesRoute(t *testing.T) {
	for _, tc := range []struct {
		name        string
		sameSpec    bool
		engineReady bool
	}{
		{name: "different hostname", engineReady: true},
		{name: "same route spec", sameSpec: true, engineReady: true},
		{name: "second service has no serving engine"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := createTestInferenceServiceGateway("model-engine", "team-a")
			isvc.UID = "second-service"
			setComponentStatusReadyGateway(isvc)
			cfg := gatewayTestIngressConfig()
			cfg.PerISVCSubdomain = true
			g := gatewayStrategyWithConfig(t, cfg)
			route := createReadyHTTPRoute(isvc.Name, isvc.Namespace)
			makeHTTPRouteSpecsCurrent(t, isvc, cfg, []client.Object{route})
			if !tc.sameSpec {
				route.Spec.Hostnames = []gatewayapiv1.Hostname{"model.team-a.example.com"}
			}
			if !tc.engineReady {
				isvc.Status.SetCondition(v1beta1.EngineReady, &apis.Condition{Type: v1beta1.EngineReady, Status: corev1.ConditionFalse})
			}
			owner := createTestInferenceServiceGateway("model", isvc.Namespace)
			owner.UID = "first-service"
			route.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(owner, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}
			for _, obj := range append(backendServices(isvc), route) {
				require.NoError(t, g.client.Create(t.Context(), obj))
			}
			require.Error(t, g.Reconcile(t.Context(), isvc), "the second service must retry until its route name is free")
			stored := &gatewayapiv1.HTTPRoute{}
			require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(route), stored))
			require.True(t, metav1.IsControlledBy(stored, owner))
			require.Equal(t, route.Spec, stored.Spec)
			require.False(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
			policy := &unstructured.Unstructured{}
			policy.SetGroupVersionKind(builders.BackendTrafficPolicyGVK)
			require.True(t, apierr.IsNotFound(g.client.Get(t.Context(), client.ObjectKeyFromObject(isvc), policy)))
		})
	}
}

// The gateway has accepted the model route and both backends have a serving pod.
func readySubdomain(t *testing.T, additional ...controllerconfig.IngressGatewaySpec) (*GatewayAPIStrategy, *v1beta1.InferenceService, *gatewayapiv1.HTTPRoute, *gatewayapiv1.HTTPRoute) {
	t.Helper()
	isvc := createTestInferenceServiceWithRouterGateway("model", "team-a")
	isvc.UID = "model-uid"
	isvc.Spec.Engine.MinReplicas, isvc.Spec.Router.MinReplicas = ptr.To(8), ptr.To(1)
	setComponentStatusReadyGateway(isvc)
	cfg := gatewayTestIngressConfig()
	cfg.PerISVCSubdomain = true
	cfg.OmeIngressGateway = "team-a/gateway"
	cfg.AdditionalIngressGateways = additional
	g := gatewayStrategyWithConfig(t, cfg)
	top := createReadyHTTPRoute(isvc.Name, isvc.Namespace)
	engine := createReadyHTTPRoute(constants.EngineServiceName(isvc.Name), isvc.Namespace)
	makeHTTPRouteSpecsCurrent(t, isvc, cfg, []client.Object{top, engine})
	top.CreationTimestamp = metav1.NewTime(time.Unix(11, 0))
	engine.CreationTimestamp = metav1.NewTime(time.Unix(2, 0))
	top.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}
	for _, route := range []*gatewayapiv1.HTTPRoute{top, engine} {
		acceptResolvedRoute(route)
		name := string(route.Spec.Rules[0].BackendRefs[0].Name)
		require.NoError(t, g.client.Create(t.Context(), &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: isvc.Namespace, Labels: map[string]string{discoveryv1.LabelServiceName: name}},
			Ports:      []discoveryv1.EndpointPort{{Port: ptr.To(int32(8080))}},
			Endpoints:  []discoveryv1.Endpoint{{TargetRef: &corev1.ObjectReference{Kind: "Pod", Name: name + "-0"}}},
		}))
	}
	for _, obj := range append(backendServices(isvc), top) {
		require.NoError(t, g.client.Create(t.Context(), obj))
	}
	return g, isvc, top, engine
}

func TestSubdomainUsesTheControllerThatAcceptedItsServiceRoute(t *testing.T) {
	g, isvc, top, engine := readySubdomain(t)
	current := top.Status.Parents[0].ControllerName
	engine.Status.Parents[0].ControllerName = "example.com/old-gateway"
	refused := engine.Status.Parents[0].DeepCopy()
	refused.ControllerName = current
	refused.Conditions[0].Status = metav1.ConditionFalse
	engine.Status.Parents = append(engine.Status.Parents, *refused)
	require.NoError(t, g.client.Create(t.Context(), engine))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.True(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))

	engine.Status.Parents[1].Conditions[0].Status = metav1.ConditionTrue
	require.NoError(t, g.client.Status().Update(t.Context(), engine))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.False(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
}

func TestSubdomainReportsWhenTwoControllersClaimTheModelRoute(t *testing.T) {
	g, isvc, top, engine := readySubdomain(t)
	old := top.Status.Parents[0].DeepCopy()
	old.ControllerName = "example.com/old-gateway"
	top.Status.Parents = append(top.Status.Parents, *old)
	require.NoError(t, g.client.Status().Update(t.Context(), top))
	engine.Status.Parents[0].Conditions[0].Status = metav1.ConditionFalse
	engine.Status.Parents = append(engine.Status.Parents, *old)
	require.NoError(t, g.client.Create(t.Context(), engine))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	condition := isvc.Status.GetCondition(v1beta1.IngressReady)
	require.NotNil(t, condition)
	require.Equal(t, HTTPRouteParentStatusNotAvailable, condition.Reason)
	require.Contains(t, condition.Message, "which controller")
	require.Contains(t, condition.Message, engine.Name)
}

func TestSubdomainChecksTheGatewayNamespaceGroupAndKind(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*gatewayapiv1.ParentReference)
	}{
		{"namespace", func(p *gatewayapiv1.ParentReference) { p.Namespace = ptr.To(gatewayapiv1.Namespace("team-b")) }},
		{"group", func(p *gatewayapiv1.ParentReference) { p.Group = ptr.To(gatewayapiv1.Group("example.com")) }},
		{"kind", func(p *gatewayapiv1.ParentReference) { p.Kind = ptr.To(gatewayapiv1.Kind("Other")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, isvc, _, engine := readySubdomain(t)
			tc.edit(&engine.Spec.ParentRefs[0])
			markHTTPRouteAccepted(engine)
			require.NoError(t, g.client.Create(t.Context(), engine))
			require.NoError(t, g.Reconcile(t.Context(), isvc))
			require.True(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
		})
	}
}

func TestSubdomainReportsWhichListenerNeedsChecking(t *testing.T) {
	g, isvc, top, engine := readySubdomain(t)
	g.ingressConfig.UrlScheme = "http"
	host := top.Spec.Hostnames[0]
	otherHost := gatewayapiv1.Hostname("metrics.example.com")
	gateway := &gatewayapiv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "gateway", Namespace: isvc.Namespace},
		Spec: gatewayapiv1.GatewaySpec{GatewayClassName: "example", Listeners: []gatewayapiv1.Listener{
			{Name: "model", Protocol: gatewayapiv1.HTTPProtocolType, Port: 80, Hostname: &host},
			{Name: "metrics", Protocol: gatewayapiv1.HTTPProtocolType, Port: 80, Hostname: &otherHost},
		}},
	}
	require.NoError(t, g.client.Create(t.Context(), gateway))
	engine.Spec.Hostnames = append(engine.Spec.Hostnames, otherHost)
	engine.Spec.ParentRefs[0].SectionName = ptr.To(gateway.Spec.Listeners[1].Name)
	markHTTPRouteAccepted(engine)
	require.NoError(t, g.client.Create(t.Context(), engine))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.Equal(t, "http", isvc.Status.URL.Scheme)
	condition := isvc.Status.GetCondition(v1beta1.IngressReady)
	require.NotNil(t, condition)
	require.Equal(t, corev1.ConditionFalse, condition.Status)
	require.Equal(t, HTTPRouteParentStatusNotAvailable, condition.Reason)
	require.Contains(t, condition.Message, engine.Name)
	require.Contains(t, condition.Message, "metrics")
	require.Contains(t, condition.Message, string(host))
}

func TestSubdomainReportsTheRouteThatWinsTheHostname(t *testing.T) {
	for _, owner := range []string{"", "other-service"} {
		t.Run("owner="+owner, func(t *testing.T) {
			g, isvc, top, engine := readySubdomain(t)
			if owner != "" {
				ref := top.OwnerReferences[0]
				ref.Name, ref.UID = owner, "other-uid"
				engine.OwnerReferences = []metav1.OwnerReference{ref}
			}
			require.NoError(t, g.client.Create(t.Context(), engine))
			for range 2 {
				require.NoError(t, g.Reconcile(t.Context(), isvc))
				current := &gatewayapiv1.HTTPRoute{}
				require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(engine), current))
				require.Equal(t, engine.ResourceVersion, current.ResourceVersion)
				condition := isvc.Status.GetCondition(v1beta1.IngressReady)
				require.NotNil(t, condition)
				assert.Equal(t, corev1.ConditionFalse, condition.Status)
				assert.NotEmpty(t, condition.Reason)
				assert.Contains(t, condition.Message, engine.Name)
				assert.Contains(t, condition.Message, string(top.Spec.Hostnames[0]))
			}
			require.NoError(t, g.client.Delete(t.Context(), engine))
			require.NoError(t, g.Reconcile(t.Context(), isvc))
			require.True(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
		})
	}
}

func TestRouteConflictExplainsHowToRestoreTheModelRoute(t *testing.T) {
	g, isvc, top, engine := readySubdomain(t)
	require.NoError(t, g.client.Create(t.Context(), engine))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	condition := isvc.Status.GetCondition(v1beta1.IngressReady)
	require.NotNil(t, condition)
	require.Contains(t, condition.Message, engine.Name)
	require.Contains(t, condition.Message, "change its hostname or match")

	top.OwnerReferences = nil
	require.NoError(t, g.client.Update(t.Context(), top))
	require.Error(t, g.Reconcile(t.Context(), isvc))
	condition = isvc.Status.GetCondition(v1beta1.IngressReady)
	require.NotNil(t, condition)
	require.Contains(t, condition.Message, client.ObjectKeyFromObject(top).String())
	require.Contains(t, condition.Message, "free this route name")
}

func TestSubdomainRemovesItsOwnRouteWhileAnotherRouteTakesTheHostname(t *testing.T) {
	g, isvc, top, engine := readySubdomain(t)
	require.NoError(t, g.client.Create(t.Context(), engine))

	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	setComponentStatusReadyGateway(isvc)
	decoderService := testServingService(isvc.Namespace, constants.DecoderServiceName(isvc.Name), 8080)
	require.NoError(t, g.client.Create(t.Context(), decoderService))
	addRouteEndpoint(t, g, decoderService, "192.0.2.3")
	decoder := seedSubdomainRoute(t, g, isvc, builders.DecoderComponent, 1, true)
	owned := top.DeepCopy()
	owned.Name, owned.ResourceVersion = constants.RouterServiceName(isvc.Name), ""
	require.NoError(t, g.client.Create(t.Context(), owned))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	current := &gatewayapiv1.HTTPRoute{}
	require.True(t, apierr.IsNotFound(g.client.Get(t.Context(), client.ObjectKeyFromObject(owned), current)))
	require.True(t, apierr.IsNotFound(g.client.Get(t.Context(), client.ObjectKeyFromObject(decoder), current)))
	require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(engine), current))
	require.Equal(t, engine.ResourceVersion, current.ResourceVersion)
	condition := isvc.Status.GetCondition(v1beta1.IngressReady)
	require.NotNil(t, condition)
	require.Equal(t, corev1.ConditionFalse, condition.Status)
	require.Contains(t, condition.Message, engine.Name)
}

func TestSubdomainChecksMoreSpecificMatchesAtTheModelPath(t *testing.T) {
	for _, tc := range []struct {
		name  string
		match gatewayapiv1.HTTPRouteMatch
		ready bool
	}{
		{"exact path", gatewayapiv1.HTTPRouteMatch{Path: &gatewayapiv1.HTTPPathMatch{Type: ptr.To(gatewayapiv1.PathMatchExact), Value: ptr.To("/")}}, false},
		{"another exact path", gatewayapiv1.HTTPRouteMatch{Path: &gatewayapiv1.HTTPPathMatch{Type: ptr.To(gatewayapiv1.PathMatchExact), Value: ptr.To("/other")}}, true},
		{"method", gatewayapiv1.HTTPRouteMatch{Method: ptr.To(gatewayapiv1.HTTPMethodPost)}, true},
		{"header", gatewayapiv1.HTTPRouteMatch{Headers: []gatewayapiv1.HTTPHeaderMatch{{Name: "accept", Value: "application/json"}}}, true},
		{"query parameter", gatewayapiv1.HTTPRouteMatch{QueryParams: []gatewayapiv1.HTTPQueryParamMatch{{Name: "model", Value: "example-model"}}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, isvc, top, engine := readySubdomain(t)
			engine.CreationTimestamp = metav1.NewTime(top.CreationTimestamp.Add(time.Second))
			engine.Spec.Rules[0].Matches = []gatewayapiv1.HTTPRouteMatch{tc.match}
			require.NoError(t, g.client.Create(t.Context(), engine))
			require.NoError(t, g.Reconcile(t.Context(), isvc))
			condition := isvc.Status.GetCondition(v1beta1.IngressReady)
			require.NotNil(t, condition)
			require.Equal(t, tc.ready, condition.IsTrue())
			if !tc.ready {
				require.Contains(t, condition.Message, engine.Name)
				require.Contains(t, condition.Message, string(top.Spec.Hostnames[0]))
			}
		})
	}
}

func TestSubdomainChecksWhichRouteWinsOnThePublishedGateway(t *testing.T) {
	for _, tc := range []struct {
		name  string
		edit  func(*gatewayapiv1.HTTPRoute)
		ready bool
	}{
		{"newer engine", func(r *gatewayapiv1.HTTPRoute) { r.CreationTimestamp = metav1.NewTime(time.Unix(12, 0)) }, true},
		{"same timestamp", func(r *gatewayapiv1.HTTPRoute) { r.CreationTimestamp = metav1.NewTime(time.Unix(11, 0)) }, true},
		{"different hostname", func(r *gatewayapiv1.HTTPRoute) { r.Spec.Hostnames[0] = "other.example.com" }, true},
		{"different path", func(r *gatewayapiv1.HTTPRoute) { r.Spec.Rules[0].Matches[0].Path.Value = ptr.To("/other") }, true},
		{"different gateway", func(r *gatewayapiv1.HTTPRoute) {
			r.Spec.ParentRefs[0].Name = "other"
			markHTTPRouteAccepted(r)
		}, true},
		{"refused by gateway", func(r *gatewayapiv1.HTTPRoute) { r.Status.Parents[0].Conditions[0].Status = metav1.ConditionFalse }, true},
		{"acceptance for an older generation", func(r *gatewayapiv1.HTTPRoute) { r.Generation++ }, true},
		{"default gateway namespace and path", func(r *gatewayapiv1.HTTPRoute) {
			r.Spec.ParentRefs[0] = gatewayapiv1.ParentReference{Name: r.Spec.ParentRefs[0].Name}
			r.Spec.Rules[0].Matches = nil
			markHTTPRouteAccepted(r)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, isvc, _, engine := readySubdomain(t)
			tc.edit(engine)
			require.NoError(t, g.client.Create(t.Context(), engine))
			require.NoError(t, g.Reconcile(t.Context(), isvc))
			require.Equal(t, tc.ready, isvc.Status.IsConditionReady(v1beta1.IngressReady))
			stored := &gatewayapiv1.HTTPRoute{}
			require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(engine), stored))
			require.Equal(t, engine.ResourceVersion, stored.ResourceVersion)
		})
	}
}

func TestDeletingServiceRouteKeepsItsFinalizerWhenItsBackendChanges(t *testing.T) {
	g, isvc, top, _ := readySubdomain(t)
	markIngressReady(isvc)
	top.Spec.Rules[0].BackendRefs[0].Name = gatewayapiv1.ObjectName(constants.EngineServiceName(isvc.Name))
	top.Finalizers = []string{"example.com/cleanup"}
	require.NoError(t, g.client.Update(t.Context(), top))
	require.NoError(t, g.client.Delete(t.Context(), top))

	for range 2 {
		require.NoError(t, g.Reconcile(t.Context(), isvc))
		condition := isvc.Status.GetCondition(v1beta1.IngressReady)
		require.NotNil(t, condition)
		require.Equal(t, corev1.ConditionFalse, condition.Status)
		require.Contains(t, condition.Message, client.ObjectKeyFromObject(top).String())
		stored := &gatewayapiv1.HTTPRoute{}
		require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(top), stored))
		require.Equal(t, top.Finalizers, stored.Finalizers)
		require.Equal(t, top.Spec.Rules, stored.Spec.Rules)
	}
}

func TestServiceRouteDisappearsBeforeTheGatewayStatusRead(t *testing.T) {
	for _, beforeUpdate := range []bool{true, false} {
		t.Run(fmt.Sprint(beforeUpdate), func(t *testing.T) {
			g, isvc, top, _ := readySubdomain(t)
			markIngressReady(isvc)
			g.client = interceptor.NewClient(g.client.(client.WithWatch), interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if _, ok := obj.(*gatewayapiv1.HTTPRoute); !ok {
						return c.Update(ctx, obj, opts...)
					}
					if beforeUpdate {
						require.NoError(t, c.Delete(ctx, top))
						return c.Get(ctx, client.ObjectKeyFromObject(top), &gatewayapiv1.HTTPRoute{})
					}
					require.NoError(t, c.Update(ctx, obj, opts...))
					return c.Delete(ctx, top)
				},
			})
			require.NoError(t, g.Reconcile(t.Context(), isvc))
			require.True(t, apierr.IsNotFound(g.client.Get(t.Context(), client.ObjectKeyFromObject(top), &gatewayapiv1.HTTPRoute{})))
			condition := isvc.Status.GetCondition(v1beta1.IngressReady)
			require.NotNil(t, condition)
			require.Equal(t, corev1.ConditionFalse, condition.Status)
			require.Contains(t, condition.Message, client.ObjectKeyFromObject(top).String())
		})
	}
}

func TestSubdomainWaitsForADeletingServiceRoute(t *testing.T) {
	g, isvc, top, _ := readySubdomain(t)
	top.Finalizers = []string{"example.com/cleanup"}
	require.NoError(t, g.client.Update(t.Context(), top))
	require.NoError(t, g.client.Delete(t.Context(), top))
	for range 2 {
		require.NoError(t, g.Reconcile(t.Context(), isvc))
		require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(top), top))
		require.False(t, top.DeletionTimestamp.IsZero())
		condition := isvc.Status.GetCondition(v1beta1.IngressReady)
		require.NotNil(t, condition)
		assert.Equal(t, corev1.ConditionFalse, condition.Status)
		assert.NotEmpty(t, condition.Reason)
		assert.Contains(t, condition.Message, client.ObjectKeyFromObject(top).String())
	}
	top.Finalizers = nil
	require.NoError(t, g.client.Update(t.Context(), top))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.False(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
	require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(isvc), top))
	markHTTPRouteAccepted(top)
	require.NoError(t, g.client.Status().Update(t.Context(), top))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.True(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
}

func TestSubdomainKeepsTheServingRouterUntilItsReplacementCanWin(t *testing.T) {
	g, isvc, top, engine := readySubdomain(t)
	router := servingRouterRoute(t, g, isvc, top, engine)
	require.NoError(t, g.client.Create(t.Context(), router))
	require.NoError(t, g.client.Create(t.Context(), engine))
	stored := &gatewayapiv1.HTTPRoute{}
	key := client.ObjectKeyFromObject(router)
	for range 2 {
		require.NoError(t, g.Reconcile(t.Context(), isvc))
		require.NoError(t, g.client.Get(t.Context(), key, stored))
		require.Equal(t, router.ResourceVersion, stored.ResourceVersion)
		require.False(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
		require.Contains(t, isvc.Status.GetCondition(v1beta1.IngressReady).Message, engine.Name)
	}
	require.NoError(t, g.client.Delete(t.Context(), engine))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.True(t, apierr.IsNotFound(g.client.Get(t.Context(), key, stored)))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.True(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
}

func TestRetainedRouterFollowsSplitWhenTheServiceRouteAlreadyHasIt(t *testing.T) {
	ctx := t.Context()
	g, isvc, top, engine := readySubdomain(t)
	router := servingRouterRoute(t, g, isvc, top, engine)
	require.NoError(t, g.client.Create(ctx, router))
	require.NoError(t, g.client.Create(ctx, engine))
	targets := []v1beta1.ComponentTrafficTarget{{RevisionName: "router-v1", Percent: 90}, {RevisionName: "router-v2", Percent: 10}}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.RouterComponent: {Traffic: targets}}
	for i, target := range targets {
		svc := testServingService(isvc.Namespace, target.RevisionName, 8080)
		require.NoError(t, g.client.Create(ctx, svc))
		addRouteEndpoint(t, g, svc, fmt.Sprintf("192.0.2.%d", i+1))
	}

	// A pass can end after writing the service route, before it writes the router route.
	desired, err := g.desiredHTTPRoute(ctx, isvc, builders.TopLevelComponent)
	require.NoError(t, err)
	top.Spec = desired.Spec
	top.Generation++
	require.NoError(t, g.client.Update(ctx, top))
	acceptResolvedRoute(top)
	require.NoError(t, g.client.Status().Update(ctx, top))
	for range 2 {
		require.NoError(t, g.Reconcile(ctx, isvc))
		require.NoError(t, g.client.Get(ctx, client.ObjectKeyFromObject(router), router))
		require.False(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
		require.Equal(t, HTTPRouteBlocked, isvc.Status.GetCondition(v1beta1.IngressReady).Reason)
		require.Contains(t, isvc.Status.GetCondition(v1beta1.IngressReady).Message, engine.Name)
		refs := router.Spec.Rules[0].BackendRefs
		require.Len(t, refs, len(targets))
		for i, target := range targets {
			require.Equal(t, gatewayapiv1.ObjectName(target.RevisionName), refs[i].Name)
			require.Equal(t, &target.Percent, refs[i].Weight)
		}
	}
	require.NoError(t, g.client.Delete(ctx, engine))
	require.NoError(t, g.Reconcile(ctx, isvc))
	require.True(t, apierr.IsNotFound(g.client.Get(ctx, client.ObjectKeyFromObject(router), router)))
	require.NoError(t, g.Reconcile(ctx, isvc))
	require.True(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
}

func servingRouterRoute(t *testing.T, g *GatewayAPIStrategy, isvc *v1beta1.InferenceService, top, engine *gatewayapiv1.HTTPRoute) *gatewayapiv1.HTTPRoute {
	t.Helper()
	router := top.DeepCopy()
	router.Name, router.ResourceVersion = constants.RouterServiceName(isvc.Name), ""
	makeHTTPRouteSpecsCurrent(t, isvc, g.ingressConfig, []client.Object{router})
	router.Status = *top.Status.DeepCopy()
	router.CreationTimestamp = metav1.NewTime(engine.CreationTimestamp.Add(-time.Second))
	require.Equal(t, top.Spec.Rules[0], router.Spec.Rules[0])
	require.NotEqual(t, router.Spec.Rules[0].BackendRefs, engine.Spec.Rules[0].BackendRefs)
	return router
}

func acceptResolvedRoute(route *gatewayapiv1.HTTPRoute) {
	markHTTPRouteAccepted(route)
	for i := range route.Status.Parents {
		parent := &route.Status.Parents[i]
		parent.Conditions = append(parent.Conditions, metav1.Condition{
			Type: string(gatewayapiv1.RouteConditionResolvedRefs), Status: metav1.ConditionTrue, ObservedGeneration: route.Generation,
		})
	}
}

func TestSubdomainCleanupRecognizesEquivalentGatewayAttachments(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*gatewayapiv1.HTTPRoute)
		keep bool
	}{
		{"reordered gateways", func(r *gatewayapiv1.HTTPRoute) {
			slices.Reverse(r.Spec.ParentRefs)
			slices.Reverse(r.Spec.Hostnames)
		}, true},
		{"default gateway group", func(r *gatewayapiv1.HTTPRoute) { r.Spec.ParentRefs[0].Group = nil }, true},
		{"default gateway kind", func(r *gatewayapiv1.HTTPRoute) { r.Spec.ParentRefs[0].Kind = nil }, true},
		{"different gateway group", func(r *gatewayapiv1.HTTPRoute) {
			r.Spec.ParentRefs[0].Group = ptr.To(gatewayapiv1.Group("example.com"))
		}, false},
		{"different gateway kind", func(r *gatewayapiv1.HTTPRoute) {
			r.Spec.ParentRefs[0].Kind = ptr.To(gatewayapiv1.Kind("Other"))
		}, false},
		{"different gateway name", func(r *gatewayapiv1.HTTPRoute) { r.Spec.ParentRefs[0].Name = "third" }, false},
		{"different listener", func(r *gatewayapiv1.HTTPRoute) {
			r.Spec.ParentRefs[0].SectionName = ptr.To(gatewayapiv1.SectionName("alternate"))
		}, false},
		{"different port", func(r *gatewayapiv1.HTTPRoute) {
			r.Spec.ParentRefs[0].Port = ptr.To(gatewayapiv1.PortNumber(8443))
		}, false},
		{"gateway in the route namespace", func(r *gatewayapiv1.HTTPRoute) { r.Spec.ParentRefs[0].Namespace = nil }, true},
		{"gateway in another namespace", func(r *gatewayapiv1.HTTPRoute) {
			r.Spec.ParentRefs[0].Namespace = ptr.To(gatewayapiv1.Namespace("team-b"))
		}, false},
		{"different hostname", func(r *gatewayapiv1.HTTPRoute) { r.Spec.Hostnames[0] = "metrics.example.com" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, isvc, top, engine := readySubdomain(t, controllerconfig.IngressGatewaySpec{
				OmeIngressGateway: "team-a/second", IngressDomain: "second.example.com",
			})
			router := servingRouterRoute(t, g, isvc, top, engine)
			engine.Spec.ParentRefs = engine.Spec.ParentRefs[:1]
			engine.Spec.Hostnames = engine.Spec.Hostnames[:1]
			acceptResolvedRoute(engine)
			tc.edit(router)
			acceptResolvedRoute(router)
			require.NoError(t, g.client.Create(t.Context(), router))
			require.NoError(t, g.client.Create(t.Context(), engine))
			require.NoError(t, g.Reconcile(t.Context(), isvc))
			stored := &gatewayapiv1.HTTPRoute{}
			err := g.client.Get(t.Context(), client.ObjectKeyFromObject(router), stored)
			if tc.keep {
				require.NoError(t, err)
				require.Equal(t, router.ResourceVersion, stored.ResourceVersion)
				return
			}
			require.True(t, apierr.IsNotFound(err), "%v", err)
		})
	}
}

func TestSubdomainRetiresOwnedRoutesAfterTheEntrypointCanServe(t *testing.T) {
	isvc := createTestInferenceServiceWithRouterGateway("model", "team-a")
	isvc.UID = "model-uid"
	setComponentStatusReadyGateway(isvc)
	cfg := gatewayTestIngressConfig()
	cfg.PerISVCSubdomain = true
	g := gatewayStrategyWithConfig(t, cfg)
	top := createReadyHTTPRoute(isvc.Name, isvc.Namespace)
	engine := createReadyHTTPRoute(constants.EngineServiceName(isvc.Name), isvc.Namespace)
	other := createReadyHTTPRoute(constants.RouterServiceName(isvc.Name), isvc.Namespace)
	makeHTTPRouteSpecsCurrent(t, isvc, cfg, []client.Object{top, engine, other})
	owner := *metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))
	top.OwnerReferences, engine.OwnerReferences = []metav1.OwnerReference{owner}, []metav1.OwnerReference{owner}
	owner.UID = "other-service"
	other.OwnerReferences = []metav1.OwnerReference{owner}
	for _, obj := range append(backendServices(isvc), top, engine, other) {
		require.NoError(t, g.client.Create(t.Context(), obj))
	}
	engineExists := func() bool {
		t.Helper()
		err := g.client.Get(t.Context(), client.ObjectKeyFromObject(engine), &gatewayapiv1.HTTPRoute{})
		require.NoError(t, client.IgnoreNotFound(err))
		return err == nil
	}
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.True(t, engineExists(), "keep the previous route until the gateway resolves the entrypoint")
	require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(top), top))
	top.Status.Parents[0].Conditions = append(top.Status.Parents[0].Conditions, metav1.Condition{
		Type: string(gatewayapiv1.RouteConditionResolvedRefs), Status: metav1.ConditionTrue, ObservedGeneration: top.Generation,
	})
	require.NoError(t, g.client.Status().Update(t.Context(), top))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.True(t, engineExists(), "the router Service has no ready endpoint yet")
	require.NoError(t, g.client.Create(t.Context(), &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "serving", Namespace: isvc.Namespace,
			Labels: map[string]string{discoveryv1.LabelServiceName: constants.RouterServiceName(isvc.Name)}},
		Ports:     []discoveryv1.EndpointPort{{Port: ptr.To(int32(8080))}},
		Endpoints: []discoveryv1.Endpoint{{TargetRef: &corev1.ObjectReference{Kind: "Pod", Name: "router-0"}}},
	}))
	for range 2 {
		require.NoError(t, g.Reconcile(t.Context(), isvc))
		assert.False(t, engineExists())
		require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(other), &gatewayapiv1.HTTPRoute{}))
	}
	assert.True(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
}

func TestSubdomainKeepsEngineRouteUntilRouterServesInference(t *testing.T) {
	testEngineRouteWhileRouterStarts(t, false, nil)
	t.Run("router keeps publishing starting pods", func(t *testing.T) {
		testEngineRouteWhileRouterStarts(t, true, ptr.To(true))
	})
}

func testEngineRouteWhileRouterStarts(t *testing.T, publishNotReady bool, serving *bool) {
	t.Helper()
	ctx := t.Context()
	isvc := createTestInferenceServiceWithRouterGateway("model", "team-a")
	isvc.UID = "model-uid"
	isvc.Spec.Router.CapacityEndpoint = &v1beta1.RouterCapacityEndpoint{Path: "/capacity", Port: 9090}
	setComponentStatusReadyGateway(isvc)
	cfg := gatewayTestIngressConfig()
	cfg.PerISVCSubdomain = true
	g := gatewayStrategyWithConfig(t, cfg)
	router := targetServiceRaw(isvc, 8080)
	router.Spec.PublishNotReadyAddresses = publishNotReady
	router.Spec.Selector = map[string]string{"app": router.Name}
	router.Spec.Ports = []corev1.ServicePort{
		{Name: "inference", Port: 8080, TargetPort: intstr.FromString("http"), Protocol: corev1.ProtocolTCP},
		{Name: "capacity", Port: 9090, TargetPort: intstr.FromString("capacity"), Protocol: corev1.ProtocolTCP},
	}
	engine := testServingService(isvc.Namespace, constants.EngineServiceName(isvc.Name), 8080)
	require.NoError(t, g.client.Create(ctx, engine))
	require.NoError(t, g.client.Create(ctx, router))
	engineRoute := createResolvedRoute(t, g, isvc, builders.EngineComponent, metav1.Unix(1, 0))
	top := createResolvedRoute(t, g, isvc, builders.TopLevelComponent, metav1.Unix(2, 0))
	require.Len(t, top.Spec.Rules, 2)
	require.Len(t, engineRoute.Spec.Rules, 1)
	require.Equal(t, top.Spec.ParentRefs, engineRoute.Spec.ParentRefs)
	require.Equal(t, top.Spec.Hostnames, engineRoute.Spec.Hostnames)
	require.Equal(t, top.Spec.Rules[0].Matches, engineRoute.Spec.Rules[0].Matches)
	require.True(t, engineRoute.CreationTimestamp.Before(&top.CreationTimestamp), "the older engine route receives inference requests")
	require.EqualValues(t, 8080, *top.Spec.Rules[0].BackendRefs[0].Port)
	require.EqualValues(t, 9090, *top.Spec.Rules[1].BackendRefs[0].Port)
	createRouteSlice(t, g, engine, engine.Name, "192.0.2.1", discoveryv1.EndpointPort{Port: ptr.To(int32(8080))})
	slice := createRouteSlice(t, g, router, router.Name, "192.0.2.2", discoveryv1.EndpointPort{Name: ptr.To("capacity"), Port: ptr.To(int32(9090))})
	engineKey := client.ObjectKeyFromObject(engine)
	t.Run("capacity only", func(t *testing.T) {
		for range 2 {
			require.NoError(t, g.Reconcile(ctx, isvc))
			assert.NoError(t, g.client.Get(ctx, engineKey, &gatewayapiv1.HTTPRoute{}), "keep the engine route while inference has zero endpoints")
			assert.Equal(t, corev1.ConditionFalse, isvc.Status.GetCondition(v1beta1.IngressReady).Status)
		}
	})

	t.Run("inference address published while its pod starts", func(t *testing.T) {
		router.Spec.PublishNotReadyAddresses = true
		require.NoError(t, g.client.Update(ctx, router))
		t.Cleanup(func() {
			router.Spec.PublishNotReadyAddresses = publishNotReady
			require.NoError(t, g.client.Update(ctx, router))
		})
		port := discoveryv1.EndpointPort{Name: ptr.To("inference"), Port: ptr.To(int32(8181))}
		warming := createRouteSlice(t, g, router, "warming", "192.0.2.3", port)
		warming.Endpoints[0].Conditions.Serving = ptr.To(false)
		require.NoError(t, g.client.Update(ctx, warming))
		for range 2 {
			require.NoError(t, g.Reconcile(ctx, isvc))
			assert.NoError(t, g.client.Get(ctx, engineKey, &gatewayapiv1.HTTPRoute{}), "keep the engine route until an inference pod can serve")
			assert.Equal(t, corev1.ConditionFalse, isvc.Status.GetCondition(v1beta1.IngressReady).Status)
		}
	})

	slice.Ports = append(slice.Ports, discoveryv1.EndpointPort{Name: ptr.To("inference"), Port: ptr.To(int32(8181))})
	slice.Endpoints[0].Conditions.Serving = serving
	require.NoError(t, g.client.Update(ctx, slice))
	t.Run("same endpoint serves inference", func(t *testing.T) {
		require.NoError(t, g.Reconcile(ctx, isvc))
		assert.True(t, apierr.IsNotFound(g.client.Get(ctx, engineKey, &gatewayapiv1.HTTPRoute{})))
		require.NoError(t, g.Reconcile(ctx, isvc))
		assert.True(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
	})
}

func TestEntrypointWaitsForEveryBackendToServeItsPort(t *testing.T) {
	isvc := createTestInferenceServiceGateway("model", "team-a")
	isvc.UID = "model-uid"
	setComponentStatusReadyGateway(isvc)
	g := gatewayStrategyWithConfig(t, gatewayTestIngressConfig())
	stable := testServingService(isvc.Namespace, "model-stable", 8080)
	canary := testServingService(isvc.Namespace, "model-canary", 8081)
	canary.Spec.Ports = []corev1.ServicePort{
		{Name: "inference", Port: 8081, TargetPort: intstr.FromInt32(8181), Protocol: corev1.ProtocolTCP},
		{Name: "capacity", Port: 9090, TargetPort: intstr.FromInt32(8181), Protocol: corev1.ProtocolTCP},
	}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {Traffic: []v1beta1.ComponentTrafficTarget{
			{RevisionName: stable.Name, Percent: 90}, {RevisionName: canary.Name, Percent: 10},
		}},
	}
	require.NoError(t, g.client.Create(t.Context(), stable))
	require.NoError(t, g.client.Create(t.Context(), canary))
	top := createResolvedRoute(t, g, isvc, builders.TopLevelComponent, metav1.Unix(1, 0))
	require.Len(t, top.Spec.Rules[0].BackendRefs, 2)
	stableSlice := createRouteSlice(t, g, stable, stable.Name, "192.0.2.1", discoveryv1.EndpointPort{Port: ptr.To(int32(8080))})
	createRouteSlice(t, g, canary, "capacity", "192.0.2.2", discoveryv1.EndpointPort{Name: ptr.To("capacity"), Port: ptr.To(int32(8181))})
	inference := discoveryv1.EndpointPort{Name: ptr.To("inference"), Port: ptr.To(int32(8181))}
	slice := createRouteSlice(t, g, canary, "inference", "192.0.2.3", inference)
	for _, tc := range []struct {
		name           string
		port           discoveryv1.EndpointPort
		conditions     discoveryv1.EndpointConditions
		stableUnready  bool
		stableProtocol corev1.Protocol
		stableKind     *string
		canServe       bool
	}{
		{name: "only the smaller share can serve", port: inference, stableUnready: true},
		{name: "larger share uses a UDP Service port", port: inference, stableProtocol: corev1.ProtocolUDP},
		{name: "larger share has no pod endpoint", port: inference, stableKind: ptr.To("Node")},
		{name: "only capacity is ready", port: inference, conditions: discoveryv1.EndpointConditions{Ready: ptr.To(false)}},
		{name: "inference pod is terminating", port: inference, conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true), Terminating: ptr.To(true)}},
		{name: "wrong target number", port: discoveryv1.EndpointPort{Name: inference.Name, Port: ptr.To(int32(8081))}},
		{name: "missing target number", port: discoveryv1.EndpointPort{Name: inference.Name}},
		{name: "wrong protocol", port: discoveryv1.EndpointPort{Name: inference.Name, Port: inference.Port, Protocol: ptr.To(corev1.ProtocolUDP)}},
		{name: "both backends serve inference", port: inference, canServe: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stable.Spec.Ports[0].Protocol = tc.stableProtocol
			require.NoError(t, g.client.Update(t.Context(), stable))
			stableSlice.Endpoints[0].Conditions.Ready = ptr.To(!tc.stableUnready)
			stableSlice.Endpoints[0].TargetRef.Kind = ptr.Deref(tc.stableKind, "Pod")
			require.NoError(t, g.client.Update(t.Context(), stableSlice))
			slice.Ports[0] = tc.port
			slice.Endpoints[0].Conditions = tc.conditions
			require.NoError(t, g.client.Update(t.Context(), slice))
			ready, err := g.entrypointCanTakeTraffic(t.Context(), isvc, top)
			require.NoError(t, err)
			assert.Equal(t, tc.canServe, ready)
		})
	}
}

func createResolvedRoute(t *testing.T, g *GatewayAPIStrategy, isvc *v1beta1.InferenceService, component string, created metav1.Time) *gatewayapiv1.HTTPRoute {
	t.Helper()
	obj, err := g.httpRouteBuilder.BuildHTTPRoute(t.Context(), isvc, component)
	require.NoError(t, err)
	route := obj.(*gatewayapiv1.HTTPRoute)
	route.CreationTimestamp = created
	route.Generation = 1
	route.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}
	markHTTPRouteAccepted(route)
	route.Status.Parents[0].Conditions = append(route.Status.Parents[0].Conditions, metav1.Condition{
		Type: string(gatewayapiv1.RouteConditionResolvedRefs), Status: metav1.ConditionTrue, ObservedGeneration: route.Generation,
	})
	require.NoError(t, g.client.Create(t.Context(), route))
	return route
}

func createRouteSlice(t *testing.T, g *GatewayAPIStrategy, svc *corev1.Service, name, address string, port discoveryv1.EndpointPort) *discoveryv1.EndpointSlice {
	t.Helper()
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{Name: name, Namespace: svc.Namespace, Labels: map[string]string{discoveryv1.LabelServiceName: svc.Name}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports:       []discoveryv1.EndpointPort{port},
		Endpoints: []discoveryv1.Endpoint{{
			Addresses:  []string{address},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Name: name + "-0"},
			Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)},
		}},
	}
	require.NoError(t, g.client.Create(t.Context(), slice))
	return slice
}

// gatewayStrategyWithConfig builds a GatewayAPIStrategy over an explicit
// IngressConfig so each status case pins the exact routing knobs.
func gatewayStrategyWithConfig(t *testing.T, cfg *controllerconfig.IngressConfig) *GatewayAPIStrategy {
	scheme := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(scheme))
	require.NoError(t, gatewayapiv1.Install(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, discoveryv1.AddToScheme(scheme))
	fakeClient := fakeclient.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&gatewayapiv1.HTTPRoute{}).Build()
	opts := interfaces.ReconcilerOptions{
		Client:        fakeClient,
		Scheme:        scheme,
		IngressConfig: cfg,
		IsvcConfig:    &controllerconfig.InferenceServicesConfig{},
	}
	return NewGatewayAPIStrategy(opts, services.NewDomainService(), services.NewPathService()).(*GatewayAPIStrategy)
}

func addressName(a duckv1.Addressable) string {
	if a.Name == nil {
		return ""
	}
	return *a.Name
}

// TestGatewayAPIStrategy_setStatusEndpoints is the status-endpoints contract:
// status.addresses carries one entry per gateway (tagged with the declared
// class) plus the cluster-local address, status.url projects the primary gateway
// endpoint, and status.address projects the cluster-local one — all derived from
// the same builder as the HTTPRoutes.
func TestGatewayAPIStrategy_setStatusEndpoints(t *testing.T) {
	base := func() *controllerconfig.IngressConfig {
		return &controllerconfig.IngressConfig{
			ClusterDomain:     "cluster.local",
			EnableGatewayAPI:  true,
			IngressDomain:     "int-gw-https.cluster.example",
			DomainTemplate:    "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
			OmeIngressGateway: "istio-system/int-gw",
			UrlScheme:         "https",
		}
	}

	t.Run("subdomain primary+external is discoverable and url is primary", func(t *testing.T) {
		cfg := base()
		cfg.PerISVCSubdomain = true
		cfg.OmeIngressGatewayClass = "internal"
		cfg.AdditionalIngressGateways = []controllerconfig.IngressGatewaySpec{{
			OmeIngressGateway: "istio-system/ext-gw",
			IngressDomain:     "ext-gw-https.cluster.example",
			Class:             "external",
		}}
		strategy := gatewayStrategyWithConfig(t, cfg)
		isvc := createTestInferenceServiceGateway("svc", "ns")

		require.NoError(t, strategy.setStatusEndpoints(isvc))

		require.Len(t, isvc.Status.Addresses, 3)
		assert.Equal(t, "internal", addressName(isvc.Status.Addresses[0]))
		assert.Equal(t, "https://svc.ns.int-gw-https.cluster.example/", isvc.Status.Addresses[0].URL.String())
		assert.Equal(t, "external", addressName(isvc.Status.Addresses[1]))
		assert.Equal(t, "https://svc.ns.ext-gw-https.cluster.example/", isvc.Status.Addresses[1].URL.String())
		assert.Equal(t, interfaces.ClusterLocalEndpointClass, addressName(isvc.Status.Addresses[2]))
		assert.Equal(t, "https://svc-engine.ns.svc.cluster.local", isvc.Status.Addresses[2].URL.String())

		// status.url projects the primary gateway; status.address the cluster-local.
		assert.Equal(t, "https://svc.ns.int-gw-https.cluster.example/", isvc.Status.URL.String())
		require.NotNil(t, isvc.Status.Address)
		assert.Equal(t, "https://svc-engine.ns.svc.cluster.local", isvc.Status.Address.URL.String())
	})

	t.Run("shared-host url carries the load-bearing path prefix", func(t *testing.T) {
		cfg := base()
		cfg.PerISVCSubdomain = false
		cfg.SharedHostPrefix = "llm"
		strategy := gatewayStrategyWithConfig(t, cfg)
		isvc := createTestInferenceServiceGateway("svc", "ns")

		require.NoError(t, strategy.setStatusEndpoints(isvc))

		require.Len(t, isvc.Status.Addresses, 2)
		assert.Equal(t, "", addressName(isvc.Status.Addresses[0]))
		assert.Equal(t, "https://llm.int-gw-https.cluster.example/ns/svc/", isvc.Status.Addresses[0].URL.String())
		assert.Equal(t, interfaces.ClusterLocalEndpointClass, addressName(isvc.Status.Addresses[1]))

		// The corrected status.url — the shared host WITH the /ns/svc/ prefix,
		// not the old non-routable per-ISVC subdomain.
		assert.Equal(t, "https://llm.int-gw-https.cluster.example/ns/svc/", isvc.Status.URL.String())
	})
}

func TestGatewayAPIStrategy_GetRawServiceHost(t *testing.T) {
	tests := []struct {
		name          string
		isvc          *v1beta1.InferenceService
		clusterDomain string
		expectedHost  string
	}{
		{
			name:          "with router",
			isvc:          createTestInferenceServiceWithRouterGateway("test-isvc", "default"),
			clusterDomain: "cluster.local",
			expectedHost:  "test-isvc-router.default.svc.cluster.local",
		},
		{
			// Engine Service is named "<isvc>-engine" (constants.EngineServiceName);
			// "<isvc>" resolves to no Service.
			name:          "without router",
			isvc:          createTestInferenceServiceGateway("test-isvc", "default"),
			clusterDomain: "cluster.local",
			expectedHost:  "test-isvc-engine.default.svc.cluster.local",
		},
		{
			// The suffix is the cluster domain the ingress block names, not a
			// value of the binary's own.
			name:          "configured cluster domain",
			isvc:          createTestInferenceServiceGateway("test-isvc", "default"),
			clusterDomain: "example.org",
			expectedHost:  "test-isvc-engine.default.svc.example.org",
		},
		{
			name:          "no cluster domain renders the short name",
			isvc:          createTestInferenceServiceGateway("test-isvc", "default"),
			clusterDomain: "",
			expectedHost:  "test-isvc-engine.default",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			strategy := createGatewayAPIStrategy(t).(*GatewayAPIStrategy)
			strategy.ingressConfig.ClusterDomain = tt.clusterDomain
			assert.Equal(t, tt.expectedHost, strategy.getRawServiceHost(tt.isvc))
		})
	}
}

func TestGatewayAPIStrategy_IsHTTPRouteReady(t *testing.T) {
	tests := []struct {
		name          string
		mutate        func(*gatewayapiv1.HTTPRoute)
		expectedReady bool
	}{
		{name: "current generation accepted", expectedReady: true},
		{
			name: "empty status",
			mutate: func(route *gatewayapiv1.HTTPRoute) {
				route.Status.Parents = nil
			},
			expectedReady: false,
		},
		{
			name: "accepted condition missing",
			mutate: func(route *gatewayapiv1.HTTPRoute) {
				route.Status.Parents[0].Conditions = nil
			},
			expectedReady: false,
		},
		{
			name: "accepted condition unknown",
			mutate: func(route *gatewayapiv1.HTTPRoute) {
				route.Status.Parents[0].Conditions[0].Status = metav1.ConditionUnknown
			},
			expectedReady: false,
		},
		{
			name: "accepted condition is stale",
			mutate: func(route *gatewayapiv1.HTTPRoute) {
				route.Status.Parents[0].Conditions[0].ObservedGeneration--
			},
			expectedReady: false,
		},
		{
			name: "configured parent has no matching status",
			mutate: func(route *gatewayapiv1.HTTPRoute) {
				route.Status.Parents[0].ParentRef.Name = "another-gateway"
			},
			expectedReady: false,
		},
		{
			name: "second configured parent has no status",
			mutate: func(route *gatewayapiv1.HTTPRoute) {
				route.Spec.ParentRefs = append(route.Spec.ParentRefs, gatewayapiv1.ParentReference{
					Name: "second-gateway",
				})
			},
			expectedReady: false,
		},
		{
			name: "current generation condition is false",
			mutate: func(route *gatewayapiv1.HTTPRoute) {
				route.Status.Parents[0].Conditions = append(route.Status.Parents[0].Conditions, metav1.Condition{
					Type:               string(gatewayapiv1.RouteConditionResolvedRefs),
					Status:             metav1.ConditionFalse,
					ObservedGeneration: route.Generation,
					Reason:             string(gatewayapiv1.RouteReasonInvalidKind),
				})
			},
			expectedReady: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			strategy := createGatewayAPIStrategy(t)
			route := createReadyHTTPRoute("test-isvc", "default")
			if tt.mutate != nil {
				tt.mutate(route)
			}
			ready, _, _ := strategy.(*GatewayAPIStrategy).isHTTPRouteReady(route)
			assert.Equal(t, tt.expectedReady, ready)
		})
	}
}

func TestGatewayAPIStrategy_GetComponentType(t *testing.T) {
	tests := []struct {
		name         string
		serviceName  string
		isvc         *v1beta1.InferenceService
		expectedType string
	}{
		{
			// engine HTTPRoute is "<isvc>-engine", distinct from the
			// top-level "<isvc>".
			name:         "engine component",
			serviceName:  "test-isvc-engine",
			isvc:         createTestInferenceServiceGateway("test-isvc", "default"),
			expectedType: "Engine",
		},
		{
			name:         "router component",
			serviceName:  "test-isvc-router",
			isvc:         createTestInferenceServiceGateway("test-isvc", "default"),
			expectedType: "Router",
		},
		{
			name:         "decoder component",
			serviceName:  "test-isvc-decoder",
			isvc:         createTestInferenceServiceGateway("test-isvc", "default"),
			expectedType: "Decoder",
		},
		{
			// Top-level HTTPRoute is named "<isvc>"; distinct from the
			// engine route.
			name:         "toplevel component",
			serviceName:  "test-isvc",
			isvc:         createTestInferenceServiceGateway("test-isvc", "default"),
			expectedType: "TopLevel",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			strategy := createGatewayAPIStrategy(t)
			componentType := strategy.(*GatewayAPIStrategy).getComponentType(tt.serviceName, tt.isvc)
			assert.Equal(t, tt.expectedType, componentType)
		})
	}
}

// Helper functions
func createGatewayAPIStrategy(t *testing.T) interfaces.IngressStrategy {
	scheme := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(scheme))
	require.NoError(t, gatewayapiv1.Install(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))

	fakeClient := fakeclient.NewClientBuilder().WithScheme(scheme).Build()

	opts := interfaces.ReconcilerOptions{
		Client: fakeClient,
		Scheme: scheme,
		IngressConfig: &controllerconfig.IngressConfig{
			EnableGatewayAPI:  true,
			IngressDomain:     "example.com",
			ClusterDomain:     "cluster.local",
			OmeIngressGateway: "istio-system/gateway",
			DomainTemplate:    "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
			UrlScheme:         "https",
		},
		IsvcConfig: &controllerconfig.InferenceServicesConfig{},
	}

	return NewGatewayAPIStrategy(opts, services.NewDomainService(), services.NewPathService())
}

func createGatewayAPIStrategyWithClient(t *testing.T, client client.Client) interfaces.IngressStrategy {
	scheme := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(scheme))
	require.NoError(t, gatewayapiv1.Install(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))

	opts := interfaces.ReconcilerOptions{
		Client:        client,
		Scheme:        scheme,
		IngressConfig: gatewayTestIngressConfig(),
		IsvcConfig:    &controllerconfig.InferenceServicesConfig{},
	}

	return NewGatewayAPIStrategy(opts, services.NewDomainService(), services.NewPathService())
}

func gatewayTestIngressConfig() *controllerconfig.IngressConfig {
	return &controllerconfig.IngressConfig{
		EnableGatewayAPI:  true,
		IngressDomain:     "example.com",
		ClusterDomain:     "cluster.local",
		OmeIngressGateway: "istio-system/gateway",
		DomainTemplate:    "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
		UrlScheme:         "https",
	}
}

func makeHTTPRouteSpecsCurrent(
	t *testing.T,
	isvc *v1beta1.InferenceService,
	ingressConfig *controllerconfig.IngressConfig,
	routes []client.Object,
) {
	t.Helper()
	builder := builders.NewHTTPRouteBuilder(
		fakeclient.NewClientBuilder().WithObjects(backendServices(isvc)...).Build(),
		ingressConfig,
		&controllerconfig.InferenceServicesConfig{},
		services.NewDomainService(),
		services.NewPathService(),
	)
	for _, obj := range routes {
		route, ok := obj.(*gatewayapiv1.HTTPRoute)
		require.True(t, ok)
		var component string
		switch route.Name {
		case constants.EngineServiceName(isvc.Name):
			component = builders.EngineComponent
		case constants.RouterServiceName(isvc.Name):
			component = builders.RouterComponent
		case constants.DecoderServiceName(isvc.Name):
			component = builders.DecoderComponent
		case isvc.Name:
			component = builders.TopLevelComponent
		default:
			t.Fatalf("unknown HTTPRoute %q", route.Name)
		}
		desired, err := builder.BuildHTTPRoute(context.Background(), isvc, component)
		require.NoError(t, err)
		require.NotNil(t, desired)
		route.Spec = desired.(*gatewayapiv1.HTTPRoute).Spec
		markHTTPRouteAccepted(route)
	}
}

func createTestInferenceServiceGateway(name, namespace string) *v1beta1.InferenceService {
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

func createTestInferenceServiceWithRouterGateway(name, namespace string) *v1beta1.InferenceService {
	isvc := createTestInferenceServiceGateway(name, namespace)
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	return isvc
}

func createTestInferenceServiceWithDecoderGateway(name, namespace string) *v1beta1.InferenceService {
	isvc := createTestInferenceServiceGateway(name, namespace)
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	return isvc
}

func createTestInferenceServiceWithClusterLocal(name, namespace string) *v1beta1.InferenceService {
	isvc := createTestInferenceServiceGateway(name, namespace)
	isvc.Labels = map[string]string{
		constants.VisibilityLabel: constants.ClusterLocalVisibility,
	}
	return isvc
}

func setComponentStatusReadyGateway(isvc *v1beta1.InferenceService) {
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

func createReadyHTTPRoute(name, namespace string) *gatewayapiv1.HTTPRoute {
	parentRef := gatewayapiv1.ParentReference{Name: "gateway"}
	route := &gatewayapiv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Namespace:  namespace,
			Generation: 1,
		},
		Spec: gatewayapiv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayapiv1.CommonRouteSpec{
				ParentRefs: []gatewayapiv1.ParentReference{parentRef},
			},
		},
	}
	markHTTPRouteAccepted(route)
	return route
}

func markHTTPRouteAccepted(route *gatewayapiv1.HTTPRoute) {
	parents := make([]gatewayapiv1.RouteParentStatus, 0, len(route.Spec.ParentRefs))
	for _, parentRef := range route.Spec.ParentRefs {
		parents = append(parents, gatewayapiv1.RouteParentStatus{
			ParentRef:      parentRef,
			ControllerName: "test.controller/gateway",
			Conditions: []metav1.Condition{{
				Type:               string(gatewayapiv1.RouteConditionAccepted),
				Status:             metav1.ConditionTrue,
				ObservedGeneration: route.Generation,
				Reason:             string(gatewayapiv1.RouteReasonAccepted),
				LastTransitionTime: metav1.Now(),
			}},
		})
	}
	route.Status.Parents = parents
}

func createNotReadyHTTPRoute(name, namespace string) *gatewayapiv1.HTTPRoute {
	route := createReadyHTTPRoute(name, namespace)
	route.Status.Parents[0].Conditions[0].Status = metav1.ConditionFalse
	route.Status.Parents[0].Conditions[0].Reason = string(gatewayapiv1.RouteReasonNotAllowedByListeners)
	route.Status.Parents[0].Conditions[0].Message = "route not accepted"
	return route
}

func TestGatewayAPIStrategy_ReconcileBackendTrafficPolicy(t *testing.T) {
	tests := []struct {
		name           string
		isvc           *v1beta1.InferenceService
		existingPolicy bool
		expectedError  bool
	}{
		{
			name:          "create new policy",
			isvc:          createTestInferenceServiceWithRouterGateway("test-isvc", "default"),
			expectedError: false,
		},
		{
			name:           "update existing policy",
			isvc:           createTestInferenceServiceWithRouterGateway("test-isvc", "default"),
			existingPolicy: true,
			expectedError:  false,
		},
		{
			name:          "create policy for non-PD",
			isvc:          createTestInferenceServiceGateway("test-isvc", "default"),
			expectedError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, v1beta1.AddToScheme(scheme))
			require.NoError(t, gatewayapiv1.Install(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))

			setComponentStatusReadyGateway(tt.isvc)

			objs := []client.Object{tt.isvc}
			if tt.existingPolicy {
				existing := &unstructured.Unstructured{}
				existing.SetGroupVersionKind(builders.BackendTrafficPolicyGVK)
				existing.SetName(tt.isvc.Name)
				existing.SetNamespace(tt.isvc.Namespace)
				existing.Object["spec"] = map[string]interface{}{}
				objs = append(objs, existing)
			}

			fakeClient := fakeclient.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(objs...).
				Build()

			strategy := createGatewayAPIStrategyWithClient(t, fakeClient)

			err := strategy.(*GatewayAPIStrategy).reconcileBackendTrafficPolicy(context.Background(), tt.isvc)

			if tt.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)

				// Verify the policy was created/updated
				policy := &unstructured.Unstructured{}
				policy.SetGroupVersionKind(builders.BackendTrafficPolicyGVK)
				err := fakeClient.Get(context.Background(), types.NamespacedName{
					Name:      tt.isvc.Name,
					Namespace: tt.isvc.Namespace,
				}, policy)
				assert.NoError(t, err)
				assert.Equal(t, tt.isvc.Name, policy.GetName())
			}
		})
	}
}

func TestGatewayAPIStrategy_CheckBackendTrafficPolicyStatus(t *testing.T) {
	tests := []struct {
		name              string
		isvc              *v1beta1.InferenceService
		policy            *unstructured.Unstructured
		expectedCondition corev1.ConditionStatus
	}{
		{
			name: "policy not found - no error",
			isvc: createTestInferenceServiceGateway("test-isvc", "default"),
		},
		{
			name: "policy accepted",
			isvc: createTestInferenceServiceGateway("test-isvc", "default"),
			policy: func() *unstructured.Unstructured {
				p := &unstructured.Unstructured{}
				p.SetGroupVersionKind(builders.BackendTrafficPolicyGVK)
				p.SetName("test-isvc")
				p.SetNamespace("default")
				p.Object["status"] = map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{
							"type":   "Accepted",
							"status": "True",
							"reason": "Accepted",
						},
					},
				}
				return p
			}(),
			expectedCondition: corev1.ConditionTrue,
		},
		{
			name: "policy rejected",
			isvc: createTestInferenceServiceGateway("test-isvc", "default"),
			policy: func() *unstructured.Unstructured {
				p := &unstructured.Unstructured{}
				p.SetGroupVersionKind(builders.BackendTrafficPolicyGVK)
				p.SetName("test-isvc")
				p.SetNamespace("default")
				p.Object["status"] = map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{
							"type":    "Accepted",
							"status":  "False",
							"reason":  "Invalid",
							"message": "target not found",
						},
					},
				}
				return p
			}(),
			expectedCondition: corev1.ConditionFalse,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, v1beta1.AddToScheme(scheme))
			require.NoError(t, gatewayapiv1.Install(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))

			setComponentStatusReadyGateway(tt.isvc)

			objs := []client.Object{tt.isvc}
			if tt.policy != nil {
				objs = append(objs, tt.policy)
			}

			fakeClient := fakeclient.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(objs...).
				Build()

			strategy := createGatewayAPIStrategyWithClient(t, fakeClient)

			ready, err := strategy.(*GatewayAPIStrategy).checkBackendTrafficPolicyStatus(context.Background(), tt.isvc)
			assert.NoError(t, err)
			assert.Equal(t, tt.expectedCondition != corev1.ConditionFalse, ready)

			if tt.expectedCondition == corev1.ConditionFalse {
				condition := tt.isvc.Status.GetCondition(v1beta1.IngressReady)
				require.NotNil(t, condition)
				assert.Equal(t, corev1.ConditionFalse, condition.Status)
				assert.Contains(t, condition.Message, "BackendTrafficPolicy")
			}
		})
	}
}

// TestGatewayAPIStrategy_Reconcile_RoutesFollowTrafficTargets holds the
// data-plane side of a rollout: when a Component's traffic targets change, the
// routes that already exist are re-rendered with that split as weighted
// backendRefs on the per-revision Services, and collapse back onto the
// aggregate Service once the targets are gone.
func TestGatewayAPIStrategy_Reconcile_RoutesFollowTrafficTargets(t *testing.T) {
	const (
		stableRev = "test-isvc-engine-rev-a1b2c3d4"
		canaryRev = "test-isvc-engine-rev-e5f6a7b8"
	)
	isvc := createTestInferenceServiceGateway("test-isvc", "default")
	setComponentStatusReadyGateway(isvc)
	setEngineTraffic := func(targets ...v1beta1.ComponentTrafficTarget) {
		if isvc.Status.Components == nil {
			isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}
		}
		cs := isvc.Status.Components[v1beta1.EngineComponent]
		cs.Traffic = targets
		isvc.Status.Components[v1beta1.EngineComponent] = cs
	}

	scheme := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(scheme))
	require.NoError(t, gatewayapiv1.Install(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	routes := []client.Object{
		createReadyHTTPRoute(constants.EngineServiceName(isvc.Name), isvc.Namespace),
		createReadyHTTPRoute(isvc.Name, isvc.Namespace),
	}
	makeHTTPRouteSpecsCurrent(t, isvc, gatewayTestIngressConfig(), routes)
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(routes...).WithObjects(backendServices(isvc)...).
		WithObjects(testServingService(isvc.Namespace, stableRev, 9000), testServingService("other", canaryRev, 9100)).Build()
	strategy := createGatewayAPIStrategyWithClient(t, c)

	type backend struct {
		name   string
		weight *int32
		port   gatewayapiv1.PortNumber
	}
	backendsOf := func(name string) []backend {
		route := &gatewayapiv1.HTTPRoute{}
		require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: isvc.Namespace}, route))
		require.Len(t, route.Spec.Rules, 1)
		out := make([]backend, 0, len(route.Spec.Rules[0].BackendRefs))
		for _, ref := range route.Spec.Rules[0].BackendRefs {
			require.NotNil(t, ref.Port)
			out = append(out, backend{name: string(ref.Name), weight: ref.Weight, port: *ref.Port})
		}
		return out
	}
	weight := func(w int32) *int32 { return &w }

	require.NoError(t, strategy.Reconcile(context.Background(), isvc))
	aggregate := []backend{{name: "test-isvc-engine", port: 8080}}
	assert.Equal(t, aggregate, backendsOf("test-isvc-engine"),
		"premise: with no targets the route backs onto the aggregate Service")
	assert.Equal(t, corev1.ConditionTrue, isvc.Status.GetCondition(v1beta1.IngressReady).Status,
		"premise: the accepted routes are current")

	setEngineTraffic(
		v1beta1.ComponentTrafficTarget{RevisionName: stableRev, Percent: 90},
		v1beta1.ComponentTrafficTarget{RevisionName: canaryRev, Percent: 10, LatestRevision: true},
	)
	require.ErrorContains(t, strategy.Reconcile(context.Background(), isvc), canaryRev)
	require.Equal(t, TargetServicePortNotAvailable, isvc.Status.GetCondition(v1beta1.IngressReady).Reason)
	for _, name := range []string{"test-isvc-engine", "test-isvc"} {
		require.Equal(t, aggregate, backendsOf(name))
	}
	require.NoError(t, c.Create(context.Background(), testServingService(isvc.Namespace, canaryRev, 9100)))
	require.NoError(t, strategy.Reconcile(context.Background(), isvc))
	for _, name := range []string{"test-isvc-engine", "test-isvc"} {
		assert.Equal(t, []backend{{name: stableRev, weight: weight(90), port: 9000}, {name: canaryRev, weight: weight(10), port: 9100}},
			backendsOf(name), "%s must carry the step's split", name)
	}
	assert.Equal(t, corev1.ConditionFalse, isvc.Status.GetCondition(v1beta1.IngressReady).Status,
		"a reprogrammed route is not ready until its gateway accepts the new generation")

	setEngineTraffic(v1beta1.ComponentTrafficTarget{RevisionName: canaryRev, Percent: 100, LatestRevision: true})
	require.NoError(t, strategy.Reconcile(context.Background(), isvc))
	for _, name := range []string{"test-isvc-engine", "test-isvc"} {
		assert.Equal(t, []backend{{name: canaryRev, weight: weight(100), port: 9100}}, backendsOf(name),
			"%s must follow the cutover", name)
	}

	setEngineTraffic()
	require.NoError(t, strategy.Reconcile(context.Background(), isvc))
	for _, name := range []string{"test-isvc-engine", "test-isvc"} {
		assert.Equal(t, aggregate, backendsOf(name),
			"%s must return to the aggregate Service once no targets are published", name)
	}
}

func TestPairedRoutesWaitForBothRevisionPorts(t *testing.T) {
	t.Run("grouped", func(t *testing.T) { checkRoutesDuringDecoderPortWait(t, true) })
	t.Run("independent", func(t *testing.T) { checkRoutesDuringDecoderPortWait(t, false) })
}

func TestRouteGroupFinishesWhileAnIndependentEngineWaitsForItsPort(t *testing.T) {
	isvc := createTestInferenceServiceWithRouterGateway("model", "team-a")
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	mode := constants.OMENative
	isvc.Spec.DeploymentMode = &mode
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.RouterComponent, v1beta1.DecoderComponent},
	}}}
	require.NoError(t, validation.ValidateCoordination(&isvc.Spec))
	setComponentStatusReadyGateway(isvc)
	c := omefake.New(t, omefake.WithTypes(gatewayapiv1.Install), omefake.WithObjects(backendServices(isvc)...))
	strategy := createGatewayAPIStrategyWithClient(t, c)
	isvc.Status.Components = make(map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec)
	for _, version := range []string{"v1", "v2"} {
		for _, role := range v1beta1.ServiceRoles(&isvc.Spec).Declared() {
			name := string(role.Type) + "-" + version
			isvc.Status.Components[role.Type] = v1beta1.ComponentStatusSpec{
				Traffic: []v1beta1.ComponentTrafficTarget{{RevisionName: name, Percent: 100}},
			}
			if name != "engine-v2" {
				require.NoError(t, c.Create(t.Context(), testServingService(isvc.Namespace, name, 9100)))
			}
		}
		err := strategy.Reconcile(t.Context(), isvc)
		if version == "v1" {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "engine-v2")
			condition := isvc.Status.GetCondition(v1beta1.IngressReady)
			require.NotNil(t, condition)
			require.Equal(t, TargetServicePortNotAvailable, condition.Reason)
			require.Contains(t, condition.Message, "engine-v2")
		}
	}
	for routeName, backend := range map[string]string{
		isvc.Name: "router-v2", constants.RouterServiceName(isvc.Name): "router-v2",
		constants.DecoderServiceName(isvc.Name): "decoder-v2", constants.EngineServiceName(isvc.Name): "engine-v1",
	} {
		route := &gatewayapiv1.HTTPRoute{}
		require.NoError(t, c.Get(t.Context(), client.ObjectKey{Namespace: isvc.Namespace, Name: routeName}, route))
		require.Len(t, route.Spec.Rules, 1)
		require.Len(t, route.Spec.Rules[0].BackendRefs, 1)
		assert.Equal(t, backend, string(route.Spec.Rules[0].BackendRefs[0].Name), routeName)
	}
}

func TestSubdomainKeepsTheEngineSplitUntilTheRouterCanServe(t *testing.T) {
	for _, tc := range []struct {
		name        string
		topSecond   int64
		moveGateway bool
		missingPort bool
	}{
		{name: "older engine while the new gateway waits", topSecond: 11, moveGateway: true},
		{name: "younger engine while the new gateway waits", topSecond: 1, moveGateway: true},
		{name: "router has no serving pods", topSecond: 11},
		{name: "router Service has no port", topSecond: 11, missingPort: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := createTestInferenceServiceWithRouterGateway("model", "team-a")
			isvc.UID = "model-uid"
			isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{Components: []v1beta1.ComponentType{v1beta1.RouterComponent}}}}
			mode := constants.OMENative
			isvc.Spec.DeploymentMode = &mode
			require.NoError(t, validation.ValidateCoordination(&isvc.Spec))
			setComponentStatusReadyGateway(isvc)
			cfg := gatewayTestIngressConfig()
			cfg.PerISVCSubdomain, cfg.OmeIngressGateway = true, "team-a/source"
			g := gatewayStrategyWithConfig(t, cfg)
			router := targetServiceRaw(isvc, 8080)
			router.Spec.ClusterIP = corev1.ClusterIPNone
			require.NoError(t, g.client.Create(t.Context(), router))
			for _, revision := range []struct {
				name, ip string
				port     int32
			}{{"engine-v1", "192.0.2.1", 9000}, {"engine-v2", "192.0.2.2", 9100}} {
				svc := testServingService(isvc.Namespace, revision.name, revision.port)
				require.NoError(t, g.client.Create(t.Context(), svc))
				addRouteEndpoint(t, g, svc, revision.ip)
			}
			isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {Traffic: []v1beta1.ComponentTrafficTarget{{RevisionName: "engine-v1", Percent: 100}}},
			}
			engine := seedSubdomainRoute(t, g, isvc, builders.EngineComponent, 2, true)
			engine.OwnerReferences = append(engine.OwnerReferences, metav1.OwnerReference{
				APIVersion: "v1", Kind: "ConfigMap", Name: "settings", UID: "settings-uid", BlockOwnerDeletion: ptr.To(true),
			})
			require.NoError(t, g.client.Update(t.Context(), engine))
			require.True(t, allParentsResolved(engine))
			require.Len(t, engine.Spec.Rules[0].BackendRefs, 1)
			require.EqualValues(t, 100, *engine.Spec.Rules[0].BackendRefs[0].Weight)
			if tc.moveGateway {
				cfg.OmeIngressGateway = "team-a/destination"
				timeout := int64(45)
				isvc.Spec.Engine.TimeoutSeconds = &timeout
			}
			top := seedSubdomainRoute(t, g, isvc, builders.TopLevelComponent, tc.topSecond, !tc.moveGateway)
			ports := router.Spec.Ports
			if tc.moveGateway {
				addRouteEndpoint(t, g, router, "192.0.2.3")
			} else {
				isvc.Status.RemoveCondition(v1beta1.RouterReady)
			}
			if tc.missingPort {
				router.Spec.Ports = nil
				require.NoError(t, g.client.Update(t.Context(), router))
			}
			isvc.Status.Components[v1beta1.EngineComponent] = v1beta1.ComponentStatusSpec{Traffic: []v1beta1.ComponentTrafficTarget{
				{RevisionName: "engine-v1", Percent: 90}, {RevisionName: "engine-v2", Percent: 10},
			}}
			checkServingEngineSplit(t, g, isvc, engine, tc.missingPort)
			if tc.missingPort {
				router.Spec.Ports = ports
				require.NoError(t, g.client.Update(t.Context(), router))
			}
			if !tc.moveGateway {
				addRouteEndpoint(t, g, router, "192.0.2.3")
			}
			setComponentStatusReadyGateway(isvc)
			checkRouterTakeover(t, g, isvc, top, engine)
		})
	}
}

func retainedPairWithSplit(t *testing.T) (*GatewayAPIStrategy, *v1beta1.InferenceService) {
	t.Helper()
	isvc := createTestInferenceServiceWithRouterGateway("model", "team-a")
	isvc.UID = "model-uid"
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	mode := constants.OMENative
	isvc.Spec.DeploymentMode = &mode
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{},
	}}}
	require.NoError(t, validation.ValidateCoordination(&isvc.Spec))
	setComponentStatusReadyGateway(isvc)
	cfg := gatewayTestIngressConfig()
	cfg.PerISVCSubdomain = true
	g := gatewayStrategyWithConfig(t, cfg)
	for _, svc := range backendServices(isvc) {
		require.NoError(t, g.client.Create(t.Context(), svc))
	}
	seedSubdomainRoute(t, g, isvc, builders.EngineComponent, 1, true)
	seedSubdomainRoute(t, g, isvc, builders.DecoderComponent, 2, true)
	seedSubdomainRoute(t, g, isvc, builders.TopLevelComponent, 3, false)
	isvc.Status.Components = make(map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec)
	for _, role := range isvc.Spec.Rollout.Groups[0].Components {
		stable, next := string(role)+"-v1", string(role)+"-v2"
		for _, name := range []string{stable, next} {
			require.NoError(t, g.client.Create(t.Context(), testServingService(isvc.Namespace, name, 9000)))
		}
		isvc.Status.Components[role] = v1beta1.ComponentStatusSpec{Traffic: []v1beta1.ComponentTrafficTarget{
			{RevisionName: stable, Percent: 90}, {RevisionName: next, Percent: 10},
		}}
	}
	return g, isvc
}

func TestRetainedPairWaitsForTheDecoder(t *testing.T) {
	g, isvc := retainedPairWithSplit(t)
	reads := 0
	reader := interceptor.NewClient(g.client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Service); ok && key.Name == "decoder-v2" {
				reads++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	g.httpRouteBuilder = builders.NewHTTPRouteBuilder(reader, g.ingressConfig, g.isvcConfig, g.domainService, g.pathService)
	routeFor := func(role v1beta1.ComponentType) *gatewayapiv1.HTTPRoute {
		t.Helper()
		route := &gatewayapiv1.HTTPRoute{}
		key := client.ObjectKey{Namespace: isvc.Namespace, Name: isvc.Name + "-" + string(role)}
		require.NoError(t, g.client.Get(t.Context(), key, route))
		return route
	}
	isvc.Status.RemoveCondition(v1beta1.DecoderReady)
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	for _, role := range isvc.Spec.Rollout.Groups[0].Components {
		route := routeFor(role)
		refs := route.Spec.Rules[0].BackendRefs
		require.Len(t, refs, 1)
		require.EqualValues(t, route.Name, refs[0].Name)
	}
	setComponentStatusReadyGateway(isvc)
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.LessOrEqual(t, reads, 1, "both routes use the same observation of their group's ports")
	for _, role := range isvc.Spec.Rollout.Groups[0].Components {
		refs := routeFor(role).Spec.Rules[0].BackendRefs
		require.Len(t, refs, 2)
		weights := make(map[string]int32)
		for _, ref := range refs {
			require.NotNil(t, ref.Weight)
			weights[string(ref.Name)] = *ref.Weight
		}
		require.Equal(t, map[string]int32{string(role) + "-v1": 90, string(role) + "-v2": 10}, weights)
	}
	decoder := routeFor(v1beta1.DecoderComponent)
	decoder.Finalizers = []string{"example.com/cleanup"}
	require.NoError(t, g.client.Update(t.Context(), decoder))
	require.NoError(t, g.client.Delete(t.Context(), decoder))
	delete(isvc.Status.Components, v1beta1.DecoderComponent)
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.Equal(t, decoder.Spec, routeFor(v1beta1.DecoderComponent).Spec)
}

func TestRetainedRouteReportsARefusedServiceRead(t *testing.T) {
	g, isvc := retainedPairWithSplit(t)
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: "decoder-v2"}
	denied := apierr.NewForbidden(corev1.Resource("services"), key.Name, errors.New("permission denied"))
	reader := interceptor.NewClient(g.client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, name client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Service); ok && name == key {
				return denied
			}
			return c.Get(ctx, name, obj, opts...)
		},
	})
	g.httpRouteBuilder = builders.NewHTTPRouteBuilder(reader, g.ingressConfig, g.isvcConfig, g.domainService, g.pathService)
	require.ErrorIs(t, g.Reconcile(t.Context(), isvc), denied)
}

func TestRetainedDecoderDisappearsDuringUpdate(t *testing.T) {
	g, isvc := retainedPairWithSplit(t)
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: constants.DecoderServiceName(isvc.Name)}
	removed := false
	g.client = interceptor.NewClient(g.client.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if route, ok := obj.(*gatewayapiv1.HTTPRoute); ok && client.ObjectKeyFromObject(route) == key && !removed {
				require.NoError(t, c.Delete(ctx, route))
				removed = true
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.True(t, removed)
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.True(t, apierr.IsNotFound(g.client.Get(t.Context(), key, &gatewayapiv1.HTTPRoute{})))
}

func seedSubdomainRoute(t *testing.T, g *GatewayAPIStrategy, isvc *v1beta1.InferenceService, component string, second int64, accepted bool) *gatewayapiv1.HTTPRoute {
	t.Helper()
	route, err := g.desiredHTTPRoute(t.Context(), isvc, component)
	require.NoError(t, err)
	require.NotNil(t, route)
	route.UID = types.UID(route.Name)
	route.CreationTimestamp = metav1.Unix(second, 0)
	route.Generation = 1
	if accepted {
		acceptResolvedRoute(route)
	}
	require.NoError(t, g.client.Create(t.Context(), route))
	return route
}

func addRouteEndpoint(t *testing.T, g *GatewayAPIStrategy, svc *corev1.Service, ip string) {
	t.Helper()
	ready := true
	require.NoError(t, g.client.Create(t.Context(), &discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{Name: svc.Name, Namespace: svc.Namespace, Labels: map[string]string{discoveryv1.LabelServiceName: svc.Name}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports:       []discoveryv1.EndpointPort{{Port: &svc.Spec.Ports[0].Port}},
		Endpoints: []discoveryv1.Endpoint{{Addresses: []string{ip}, Conditions: discoveryv1.EndpointConditions{Ready: &ready},
			TargetRef: &corev1.ObjectReference{Kind: "Pod", Name: svc.Name + "-0"}}},
	}))
}

func checkServingEngineSplit(t *testing.T, g *GatewayAPIStrategy, isvc *v1beta1.InferenceService, engine *gatewayapiv1.HTTPRoute, missingPort bool) {
	t.Helper()
	ports := map[string]int32{"engine-v1": 9000, "engine-v2": 9100}
	var version string
	for pass := 1; pass <= 2; pass++ {
		err := g.Reconcile(t.Context(), isvc)
		if missingPort {
			require.ErrorContains(t, err, "declares no port")
			require.Equal(t, TargetServicePortNotAvailable, isvc.Status.GetCondition(v1beta1.IngressReady).Reason)
		} else {
			require.NoError(t, err)
		}
		require.False(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
		stored := &gatewayapiv1.HTTPRoute{}
		require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(engine), stored))
		require.Equal(t, engine.UID, stored.UID)
		require.ElementsMatch(t, engine.OwnerReferences, stored.OwnerReferences)
		require.Len(t, stored.Spec.Rules, 1)
		weights := map[string]int32{}
		for _, ref := range stored.Spec.Rules[0].BackendRefs {
			require.NotNil(t, ref.Weight)
			require.NotNil(t, ref.Port)
			name := string(ref.Name)
			require.NotContains(t, weights, name)
			weights[name] = *ref.Weight
			assert.Equal(t, ports[name], int32(*ref.Port))
		}
		t.Logf("pass %d engine weights %v", pass, weights)
		assert.Equal(t, map[string]int32{"engine-v1": 90, "engine-v2": 10}, weights)
		stored.Spec.Rules[0].BackendRefs = engine.Spec.Rules[0].BackendRefs
		require.Equal(t, engine.Spec, stored.Spec, "the engine must keep its address and matches while the router waits")
		if pass == 2 {
			require.Equal(t, version, stored.ResourceVersion, "a repeated pass must leave the same split in place")
		}
		version = stored.ResourceVersion
	}
}

func checkRouterTakeover(t *testing.T, g *GatewayAPIStrategy, isvc *v1beta1.InferenceService, top, engine *gatewayapiv1.HTTPRoute) {
	t.Helper()
	require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(isvc), top))
	acceptResolvedRoute(top)
	require.NoError(t, g.client.Status().Update(t.Context(), top))
	for range 2 {
		require.NoError(t, g.Reconcile(t.Context(), isvc))
		require.True(t, apierr.IsNotFound(g.client.Get(t.Context(), client.ObjectKeyFromObject(engine), &gatewayapiv1.HTTPRoute{})))
		require.NoError(t, g.client.Get(t.Context(), client.ObjectKeyFromObject(isvc), top))
		require.Len(t, top.Spec.Rules[0].BackendRefs, 1)
		require.Equal(t, constants.RouterServiceName(isvc.Name), string(top.Spec.Rules[0].BackendRefs[0].Name))
	}
	require.True(t, isvc.Status.IsConditionReady(v1beta1.IngressReady))
}

func TestRetainedRoutesFollowTheirOwnGroupsTraffic(t *testing.T) {
	isvc := createTestInferenceServiceWithRouterGateway("model", "team-a")
	isvc.UID = "model-uid"
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
	}}}
	mode := constants.OMENative
	isvc.Spec.DeploymentMode = &mode
	require.NoError(t, validation.ValidateCoordination(&isvc.Spec))
	setComponentStatusReadyGateway(isvc)
	cfg := gatewayTestIngressConfig()
	cfg.PerISVCSubdomain = true
	g := gatewayStrategyWithConfig(t, cfg)
	for _, svc := range backendServices(isvc) {
		require.NoError(t, g.client.Create(t.Context(), svc))
	}
	engine := seedSubdomainRoute(t, g, isvc, builders.EngineComponent, 1, true)
	router := seedSubdomainRoute(t, g, isvc, builders.RouterComponent, 2, true)
	otherOwner := isvc.DeepCopy()
	otherOwner.UID = "other-uid"
	decoder := seedSubdomainRoute(t, g, otherOwner, builders.DecoderComponent, 3, true)
	isvc.Status.Components = make(map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec)
	for _, role := range v1beta1.ServiceRoles(&isvc.Spec).Declared() {
		name := string(role.Type) + "-v2"
		isvc.Status.Components[role.Type] = v1beta1.ComponentStatusSpec{Traffic: []v1beta1.ComponentTrafficTarget{{RevisionName: name, Percent: 100}}}
		if role.Type != v1beta1.DecoderComponent {
			require.NoError(t, g.client.Create(t.Context(), testServingService(isvc.Namespace, name, 9000)))
		}
	}
	checkBackend := func(routeName, backend string) {
		t.Helper()
		route := &gatewayapiv1.HTTPRoute{}
		require.NoError(t, g.client.Get(t.Context(), client.ObjectKey{Namespace: isvc.Namespace, Name: routeName}, route))
		require.Len(t, route.Spec.Rules[0].BackendRefs, 1)
		assert.Equal(t, backend, string(route.Spec.Rules[0].BackendRefs[0].Name), routeName)
	}

	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.Contains(t, isvc.Status.GetCondition(v1beta1.IngressReady).Message, "decoder-v2")
	require.NotEmpty(t, isvc.Status.Addresses)
	checkBackend(engine.Name, engine.Name)
	checkBackend(router.Name, "router-v2")
	checkBackend(isvc.Name, "router-v2")

	svc := testServingService(isvc.Namespace, "decoder-v2", 9100)
	ports := svc.Spec.Ports
	svc.Spec.ClusterIP, svc.Spec.Ports = corev1.ClusterIPNone, nil
	require.NoError(t, g.client.Create(t.Context(), svc))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	require.Contains(t, isvc.Status.GetCondition(v1beta1.IngressReady).Message, "decoder-v2")
	checkBackend(engine.Name, engine.Name)
	svc.Spec.Ports = ports
	require.NoError(t, g.client.Update(t.Context(), svc))
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	checkBackend(engine.Name, "engine-v2")
	checkBackend(decoder.Name, decoder.Name)

	delete(isvc.Status.Components, v1beta1.EngineComponent)
	require.NoError(t, g.Reconcile(t.Context(), isvc))
	checkBackend(engine.Name, engine.Name)
	checkBackend(router.Name, "router-v2")
	checkBackend(isvc.Name, "router-v2")
}

func checkRoutesDuringDecoderPortWait(t *testing.T, grouped bool) {
	t.Helper()
	isvc := createTestInferenceServiceWithDecoderGateway("model", "team-a")
	if grouped {
		isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		}}}
	}
	setComponentStatusReadyGateway(isvc)
	engine, decoder := constants.EngineServiceName(isvc.Name), constants.DecoderServiceName(isvc.Name)
	routes := []client.Object{createReadyHTTPRoute(isvc.Name, isvc.Namespace),
		createReadyHTTPRoute(engine, isvc.Namespace), createReadyHTTPRoute(decoder, isvc.Namespace)}
	makeHTTPRouteSpecsCurrent(t, isvc, gatewayTestIngressConfig(), routes)
	scheme := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(scheme))
	require.NoError(t, gatewayapiv1.Install(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(routes...).WithObjects(backendServices(isvc)...).
		WithObjects(testServingService(isvc.Namespace, "engine-v2", 9000)).Build()
	strategy := createGatewayAPIStrategyWithClient(t, c)
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent:  {Traffic: []v1beta1.ComponentTrafficTarget{{RevisionName: "engine-v2", Percent: 100}}},
		v1beta1.DecoderComponent: {Traffic: []v1beta1.ComponentTrafficTarget{{RevisionName: "decoder-v2", Percent: 100}}},
	}
	backend := func(name string) string {
		t.Helper()
		route := &gatewayapiv1.HTTPRoute{}
		require.NoError(t, c.Get(t.Context(), client.ObjectKey{Namespace: isvc.Namespace, Name: name}, route))
		require.Len(t, route.Spec.Rules, 1)
		require.Len(t, route.Spec.Rules[0].BackendRefs, 1)
		return string(route.Spec.Rules[0].BackendRefs[0].Name)
	}
	require.ErrorContains(t, strategy.Reconcile(t.Context(), isvc), "decoder-v2")
	engineDuringWait := "engine-v2"
	if grouped {
		engineDuringWait = engine
	}
	require.Equal(t, engineDuringWait, backend(isvc.Name))
	require.Equal(t, engineDuringWait, backend(engine))
	require.Equal(t, decoder, backend(decoder))
	require.NoError(t, c.Create(t.Context(), testServingService(isvc.Namespace, "decoder-v2", 9100)))
	require.NoError(t, strategy.Reconcile(t.Context(), isvc))
	require.Equal(t, "engine-v2", backend(isvc.Name))
	require.Equal(t, "engine-v2", backend(engine))
	require.Equal(t, "decoder-v2", backend(decoder))
}

func TestTrafficSplitKeepsRouteOwners(t *testing.T) {
	for _, tc := range []struct {
		name            string
		configMaps      []string
		controllerIndex int
	}{
		{"service and ConfigMap", []string{"model"}, 0},
		{"service alone", nil, 0},
		{"service between two ConfigMaps", []string{"model", "settings"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			blockOwnerDeletion := true
			isvc := createTestInferenceServiceWithRouterGateway("model", "team-a")
			isvc.UID = "model-uid"
			setComponentStatusReadyGateway(isvc)
			cfg := gatewayTestIngressConfig()
			cfg.PerISVCSubdomain = true
			g := gatewayStrategyWithConfig(t, cfg)
			for _, obj := range append(backendServices(isvc), isvc) {
				require.NoError(t, g.client.Create(ctx, obj))
			}
			reconcileRoute := func() *gatewayapiv1.HTTPRoute {
				t.Helper()
				require.NoError(t, g.Reconcile(ctx, isvc))
				route := &gatewayapiv1.HTTPRoute{}
				require.NoError(t, g.client.Get(ctx, client.ObjectKeyFromObject(isvc), route))
				return route
			}
			route := reconcileRoute()
			require.Len(t, route.OwnerReferences, 1)
			require.True(t, metav1.IsControlledBy(route, isvc))
			var wantOwners []metav1.OwnerReference
			for _, name := range tc.configMaps {
				other := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
					Name: name, Namespace: isvc.Namespace, UID: types.UID(name + "-config-uid"),
				}}
				require.NoError(t, g.client.Create(ctx, other))
				wantOwners = append(wantOwners, metav1.OwnerReference{
					APIVersion: "v1", Kind: "ConfigMap", Name: other.Name, UID: other.UID, BlockOwnerDeletion: &blockOwnerDeletion,
				})
			}
			wantOwners = slices.Insert(wantOwners, tc.controllerIndex, route.OwnerReferences...)
			if len(tc.configMaps) > 0 {
				route.OwnerReferences = wantOwners
				require.NoError(t, g.client.Update(ctx, route))
			}
			before := reconcileRoute()
			require.Equal(t, route.ResourceVersion, before.ResourceVersion, "an unchanged route should keep its resource version")
			require.Equal(t, wantOwners, before.OwnerReferences)

			targets := []v1beta1.ComponentTrafficTarget{{RevisionName: "router-v1", Percent: 90}, {RevisionName: "router-v2", Percent: 10}}
			port := before.Spec.Rules[0].BackendRefs[0].Port
			require.NotNil(t, port)
			for _, target := range targets {
				require.NoError(t, g.client.Create(ctx, testServingService(isvc.Namespace, target.RevisionName, int32(*port))))
			}
			isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.RouterComponent: {Traffic: targets}}
			after := reconcileRoute()
			refs := after.Spec.Rules[0].BackendRefs
			require.Len(t, refs, len(targets))
			for i, target := range targets {
				require.Equal(t, gatewayapiv1.ObjectName(target.RevisionName), refs[i].Name)
				require.Equal(t, &target.Percent, refs[i].Weight)
			}
			t.Logf("Owner counts for the 90/10 split were %d before the write and %d after.", len(before.OwnerReferences), len(after.OwnerReferences))
			require.True(t, metav1.IsControlledBy(after, isvc))
			require.ElementsMatch(t, wantOwners, after.OwnerReferences)
			require.Equal(t, after.ResourceVersion, reconcileRoute().ResourceVersion, "the same split should keep the route's resource version")
		})
	}
}

// The InferenceService owns the routes it creates.

// The test: the service controls every HTTPRoute a pass creates, so the
// routes go when the service goes and the HTTPRoute watch re-enqueues the
// service when the gateway programs them.
func TestGatewayAPIStrategy_Reconcile_RoutesAreControlledByTheService(t *testing.T) {
	isvc := createTestInferenceServiceGateway("test-isvc", "default")
	isvc.UID = types.UID("test-isvc-uid")
	setComponentStatusReadyGateway(isvc)
	cl := omefake.New(t, omefake.WithScheme(omefake.Scheme(t, gatewayapiv1.Install)),
		omefake.WithObjects(isvc, targetServiceRaw(isvc, 8000)))
	strategy := createGatewayAPIStrategyWithClient(t, cl)

	require.NoError(t, strategy.Reconcile(context.Background(), isvc))
	routes := &gatewayapiv1.HTTPRouteList{}
	require.NoError(t, cl.List(context.Background(), routes, client.InNamespace(isvc.Namespace)))
	require.Len(t, routes.Items, 2, "the engine route and the top-level route")
	for i := range routes.Items {
		require.True(t, metav1.IsControlledBy(&routes.Items[i], isvc), "HTTPRoute %s is controlled by the service", routes.Items[i].Name)
	}
}

func TestRetainedRouteWithGatewayDefaultsSkipsUpdate(t *testing.T) {
	for _, weighted := range []bool{true, false} {
		t.Run(fmt.Sprintf("weighted_%t", weighted), func(t *testing.T) {
			isvc := createTestInferenceServiceWithRouterGateway("model", "team-a")
			isvc.UID = "model-uid"
			setComponentStatusReadyGateway(isvc)
			cfg := gatewayTestIngressConfig()
			cfg.PerISVCSubdomain = true
			g := gatewayStrategyWithConfig(t, cfg)
			for _, svc := range backendServices(isvc) {
				require.NoError(t, g.client.Create(t.Context(), svc))
			}
			if weighted {
				name := "engine-v1"
				isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
					v1beta1.EngineComponent: {Traffic: []v1beta1.ComponentTrafficTarget{{RevisionName: name, Percent: 100}}},
				}
				require.NoError(t, g.client.Create(t.Context(), testServingService(isvc.Namespace, name, 9000)))
			}
			engine := seedSubdomainRoute(t, g, isvc, builders.EngineComponent, 1, true)
			ref := &engine.Spec.Rules[0].BackendRefs[0]
			coreGroup := gatewayapiv1.Group(corev1.GroupName)
			ref.Group = &coreGroup
			if ref.Weight == nil {
				weight := int32(1)
				ref.Weight = &weight
			}
			require.NoError(t, g.client.Update(t.Context(), engine))
			seedSubdomainRoute(t, g, isvc, builders.TopLevelComponent, 2, false)
			g.client = interceptor.NewClient(g.client.(client.WithWatch), interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if route, ok := obj.(*gatewayapiv1.HTTPRoute); ok && route.Name == engine.Name {
						t.Errorf("unchanged route received an update, dry-run options %v", (&client.UpdateOptions{}).ApplyOptions(opts).DryRun)
						return c.Get(ctx, client.ObjectKeyFromObject(route), route)
					}
					return c.Update(ctx, obj, opts...)
				},
			})
			for range 2 {
				require.NoError(t, g.Reconcile(t.Context(), isvc))
			}
		})
	}
}

func TestRetainedRouteBackendsRespectExplicitValues(t *testing.T) {
	backend := gatewayapiv1.HTTPBackendRef{}
	backend.Name = "engine"
	port, otherPort := gatewayapiv1.PortNumber(8080), gatewayapiv1.PortNumber(9090)
	otherGroup := gatewayapiv1.Group("example.com")
	zero := int32(0)
	backend.Port = &port
	want := []gatewayapiv1.HTTPBackendRef{backend}
	for _, change := range []func(*gatewayapiv1.HTTPBackendRef){
		func(ref *gatewayapiv1.HTTPBackendRef) { ref.Group = &otherGroup },
		func(ref *gatewayapiv1.HTTPBackendRef) { ref.Weight = &zero },
		func(ref *gatewayapiv1.HTTPBackendRef) { ref.Port = &otherPort },
	} {
		stored := backend
		change(&stored)
		require.False(t, sameRouteBackends([]gatewayapiv1.HTTPBackendRef{stored}, want))
	}
}
