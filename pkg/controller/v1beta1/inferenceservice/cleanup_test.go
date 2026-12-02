package inferenceservice

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	knapis "knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"
	lws "sigs.k8s.io/lws/api/leaderworkerset/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestCleanupRemovedComponents(t *testing.T) {
	testCases := []struct {
		name               string
		isvc               *v1beta1.InferenceService
		existingResources  []client.Object
		engineSpec         *v1beta1.EngineSpec
		decoderSpec        *v1beta1.DecoderSpec
		routerSpec         *v1beta1.RouterSpec
		expectedDeleted    []string
		expectedNotDeleted []string
	}{
		{
			name: "Delete orphaned decoder resources when decoder removed from spec",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					UID:       "test-uid",
				},
			},
			existingResources: []client.Object{
				createDeployment("test-isvc-engine", "default", "test-isvc", "test-uid", v1beta1.EngineComponent),
				createDeployment("test-isvc-decoder", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent),
				createService("test-isvc-engine", "default", "test-isvc", "test-uid", v1beta1.EngineComponent),
				createService("test-isvc-decoder", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent),
			},
			engineSpec:         &v1beta1.EngineSpec{},
			decoderSpec:        nil, // Decoder removed
			routerSpec:         nil,
			expectedDeleted:    []string{"test-isvc-decoder"},
			expectedNotDeleted: []string{"test-isvc-engine"},
		},
		{
			name: "Delete orphaned router resources when router removed from spec",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					UID:       "test-uid",
				},
			},
			existingResources: []client.Object{
				createDeployment("test-isvc-engine", "default", "test-isvc", "test-uid", v1beta1.EngineComponent),
				createDeployment("test-isvc-router", "default", "test-isvc", "test-uid", v1beta1.RouterComponent),
				createService("test-isvc-router", "default", "test-isvc", "test-uid", v1beta1.RouterComponent),
				createHPA("test-isvc-router-hpa", "default", "test-isvc", "test-uid", v1beta1.RouterComponent),
			},
			engineSpec:         &v1beta1.EngineSpec{},
			decoderSpec:        nil,
			routerSpec:         nil, // Router removed
			expectedDeleted:    []string{"test-isvc-router", "test-isvc-router-hpa"},
			expectedNotDeleted: []string{"test-isvc-engine"},
		},
		{
			name: "Keep all resources when all components are active",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					UID:       "test-uid",
				},
			},
			existingResources: []client.Object{
				createDeployment("test-isvc-engine", "default", "test-isvc", "test-uid", v1beta1.EngineComponent),
				createDeployment("test-isvc-decoder", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent),
				createDeployment("test-isvc-router", "default", "test-isvc", "test-uid", v1beta1.RouterComponent),
			},
			engineSpec:         &v1beta1.EngineSpec{},
			decoderSpec:        &v1beta1.DecoderSpec{},
			routerSpec:         &v1beta1.RouterSpec{},
			expectedDeleted:    []string{},
			expectedNotDeleted: []string{"test-isvc-engine", "test-isvc-decoder", "test-isvc-router"},
		},
		{
			name: "Only delete resources with correct owner reference",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					UID:       "test-uid",
				},
			},
			existingResources: []client.Object{
				createDeployment("test-isvc-engine", "default", "test-isvc", "test-uid", v1beta1.EngineComponent),
				createDeployment("test-isvc-decoder", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent),
				createDeploymentWithoutOwner("test-isvc-decoder-no-owner", "default", "test-isvc", v1beta1.DecoderComponent),
			},
			engineSpec:         &v1beta1.EngineSpec{},
			decoderSpec:        nil, // Decoder removed
			routerSpec:         nil,
			expectedDeleted:    []string{"test-isvc-decoder"},
			expectedNotDeleted: []string{"test-isvc-engine", "test-isvc-decoder-no-owner"},
		},
		{
			name: "Handle multiple resource types correctly",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					UID:       "test-uid",
				},
			},
			existingResources: []client.Object{
				createDeployment("test-isvc-engine", "default", "test-isvc", "test-uid", v1beta1.EngineComponent),
				createService("test-isvc-engine", "default", "test-isvc", "test-uid", v1beta1.EngineComponent),
				createConfigMap("test-isvc-engine-config", "default", "test-isvc", "test-uid", v1beta1.EngineComponent),
				createDeployment("test-isvc-decoder", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent),
				createService("test-isvc-decoder", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent),
				createConfigMap("test-isvc-decoder-config", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent),
				createIngress("test-isvc-decoder-ingress", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent),
			},
			engineSpec:         &v1beta1.EngineSpec{},
			decoderSpec:        nil, // Decoder removed
			routerSpec:         nil,
			expectedDeleted:    []string{"test-isvc-decoder", "test-isvc-decoder-config", "test-isvc-decoder-ingress"},
			expectedNotDeleted: []string{"test-isvc-engine", "test-isvc-engine-config"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ctx = log.IntoContext(ctx, log.Log)

			// Create fake client with existing resources
			allObjects := append([]client.Object{tc.isvc}, tc.existingResources...)
			fakeClient := fakeclient.New(t, fakeclient.WithObjects(allObjects...))

			// Create reconciler
			r := &InferenceServiceReconciler{
				Client:    fakeClient,
				Clientset: fake.NewSimpleClientset(),
			}

			// Execute cleanup
			err := r.cleanupRemovedComponents(ctx, tc.isvc, v1beta1.RoleSpecs{Engine: tc.engineSpec, Decoder: tc.decoderSpec, Router: tc.routerSpec})
			require.NoError(t, err)

			// Verify expected deletions
			for _, name := range tc.expectedDeleted {
				// Check various resource types
				checkResourceDeleted(t, ctx, fakeClient, name, tc.isvc.Namespace)
			}

			// Verify expected resources still exist
			for _, name := range tc.expectedNotDeleted {
				checkResourceExists(t, ctx, fakeClient, name, tc.isvc.Namespace)
			}
		})
	}
}

// TestCleanupRemovedComponentsSweepsInferenceReplicas verifies the sweep
// requests deletion of a removed component's InferenceReplica (finalizer-
// drained teardown: DeletionTimestamp set, finalizer intact) while leaving
// active components' IRs untouched.
func TestCleanupRemovedComponentsSweepsInferenceReplicas(t *testing.T) {
	ctx := context.Background()
	ctx = log.IntoContext(ctx, log.Log)

	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
			UID:       "test-uid",
		},
	}

	engineIR := createInferenceReplica("test-isvc-engine", "default", "test-isvc", "test-uid", v1beta1.EngineComponent)
	decoderIR := createInferenceReplica("test-isvc-decoder", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent)

	fakeClient := fakeclient.New(t, fakeclient.WithObjects(isvc, engineIR, decoderIR))

	r := &InferenceServiceReconciler{
		Client:    fakeClient,
		Clientset: fake.NewSimpleClientset(),
	}

	// Decoder removed from the spec.
	err := r.cleanupRemovedComponents(ctx, isvc, v1beta1.RoleSpecs{Engine: &v1beta1.EngineSpec{}})
	require.NoError(t, err)

	// Decoder IR: deletion requested, finalizer still present (drained path).
	decoder := &v1beta1.InferenceReplica{}
	require.NoError(t, fakeClient.Get(ctx, types.NamespacedName{Name: "test-isvc-decoder", Namespace: "default"}, decoder),
		"decoder IR should still be observable while the teardown finalizer drains it")
	assert.NotNil(t, decoder.DeletionTimestamp, "decoder IR should have deletion requested after component removal")
	assert.Contains(t, decoder.Finalizers, inferencereplica.TeardownFinalizer,
		"decoder IR should keep the teardown finalizer so pods drain before it vanishes")

	// Engine IR: untouched.
	engine := &v1beta1.InferenceReplica{}
	require.NoError(t, fakeClient.Get(ctx, types.NamespacedName{Name: "test-isvc-engine", Namespace: "default"}, engine))
	assert.Nil(t, engine.DeletionTimestamp, "active engine IR must not be deleted")
}

func TestIsOwnedBy(t *testing.T) {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
			UID:       "test-uid",
		},
	}

	testCases := []struct {
		name          string
		obj           *unstructured.Unstructured
		expectedOwned bool
	}{
		{
			name: "Object owned by InferenceService",
			obj: &unstructured.Unstructured{
				Object: map[string]interface{}{
					"metadata": map[string]interface{}{
						"ownerReferences": []interface{}{
							map[string]interface{}{
								"kind":       "InferenceService",
								"apiVersion": v1beta1.SchemeGroupVersion.String(),
								"name":       "test-isvc",
								"uid":        "test-uid",
							},
						},
					},
				},
			},
			expectedOwned: true,
		},
		{
			name: "Object with wrong UID",
			obj: &unstructured.Unstructured{
				Object: map[string]interface{}{
					"metadata": map[string]interface{}{
						"ownerReferences": []interface{}{
							map[string]interface{}{
								"kind":       "InferenceService",
								"apiVersion": v1beta1.SchemeGroupVersion.String(),
								"name":       "test-isvc",
								"uid":        "wrong-uid",
							},
						},
					},
				},
			},
			expectedOwned: false,
		},
		{
			name: "Object with wrong kind",
			obj: &unstructured.Unstructured{
				Object: map[string]interface{}{
					"metadata": map[string]interface{}{
						"ownerReferences": []interface{}{
							map[string]interface{}{
								"kind":       "Deployment",
								"apiVersion": "apps/v1",
								"name":       "test-isvc",
								"uid":        "test-uid",
							},
						},
					},
				},
			},
			expectedOwned: false,
		},
		{
			name: "Object with no owner references",
			obj: &unstructured.Unstructured{
				Object: map[string]interface{}{
					"metadata": map[string]interface{}{},
				},
			},
			expectedOwned: false,
		},
	}

	r := &InferenceServiceReconciler{}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			owned := r.isOwnedBy(tc.obj, isvc)
			assert.Equal(t, tc.expectedOwned, owned)
		})
	}
}

// sweptKindsScheme knows every kind the sweep can list, the optional
// groups included.
func sweptKindsScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	return fakeclient.Scheme(t, lws.AddToScheme, kedav1.AddToScheme, monitoringv1.AddToScheme)
}

// A reconciler without a client config sweeps the core kinds, in this
// order, and none of the optional ones.
func TestSweptKindsWithoutAClientConfigAreTheCoreKinds(t *testing.T) {
	r := &InferenceServiceReconciler{ClientConfig: nil}

	var gvks []schema.GroupVersionKind
	for _, kind := range r.sweptKinds() {
		gvks = append(gvks, kind.gvk)
	}

	assert.Equal(t, []schema.GroupVersionKind{
		{Group: "apps", Version: "v1", Kind: "Deployment"},
		{Group: "", Version: "v1", Kind: "Service"},
		{Group: "autoscaling", Version: "v2", Kind: "HorizontalPodAutoscaler"},
		{Group: "policy", Version: "v1", Kind: "PodDisruptionBudget"},
		{Group: "networking.k8s.io", Version: "v1", Kind: "Ingress"},
		{Group: "", Version: "v1", Kind: "ConfigMap"},
		{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "Role"},
		{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "RoleBinding"},
		{Group: "", Version: "v1", Kind: "ServiceAccount"},
		{Group: "", Version: "v1", Kind: "PersistentVolumeClaim"},
		{Group: "ome.io", Version: "v1beta1", Kind: "InferenceReplica"},
	}, gvks)
}

// Every kind the sweep can list, core or optional, carries a typed list of
// that kind, which the informer cache serves; an unstructured list would go
// to the apiserver on every pass.
func TestSweptKindsCarryATypedListOfTheirKind(t *testing.T) {
	scheme := sweptKindsScheme(t)
	core, optional := coreSweptKinds(), optionalSweptKinds()
	require.Len(t, core, 11)
	require.Len(t, optional, 3)

	for _, kind := range append(core, optional...) {
		_, unstructuredList := kind.list.(*unstructured.UnstructuredList)
		require.False(t, unstructuredList, "%s is listed as an unstructured list", kind.gvk)
		listGVK, err := apiutil.GVKForObject(kind.list, scheme)
		require.NoError(t, err, "%s", kind.gvk)
		assert.Equal(t, kind.gvk.GroupVersion(), listGVK.GroupVersion(), "%s", kind.gvk)
		assert.Equal(t, kind.gvk.Kind+"List", listGVK.Kind, "%s", kind.gvk)
	}
}

// The sweep over a removed Component reads one typed list per core kind,
// deletes the removed Component's objects and keeps the active one's.
func TestRemovedComponentSweepReadsTypedLists(t *testing.T) {
	ctx := log.IntoContext(context.Background(), log.Log)
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default", UID: "test-uid"},
	}
	var listed []string
	fakeClient := fakeclient.New(t,
		fakeclient.WithScheme(sweptKindsScheme(t)),
		fakeclient.WithObjects(isvc,
			createDeployment("test-isvc-engine", "default", "test-isvc", "test-uid", v1beta1.EngineComponent),
			createDeployment("test-isvc-decoder", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent),
			createService("test-isvc-decoder", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent),
			createConfigMap("test-isvc-decoder-config", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent),
		),
		fakeclient.WithInterceptors(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				listed = append(listed, fmt.Sprintf("%T", list))
				return c.List(ctx, list, opts...)
			},
		}),
	)
	r := &InferenceServiceReconciler{Client: fakeClient, Clientset: fake.NewSimpleClientset()}

	require.NoError(t, r.cleanupRemovedComponents(ctx, isvc, v1beta1.RoleSpecs{Engine: &v1beta1.EngineSpec{}}))

	var typedLists []string
	for _, kind := range coreSweptKinds() {
		typedLists = append(typedLists, fmt.Sprintf("%T", kind.list))
	}
	assert.Equal(t, typedLists, listed, "one typed list per core kind, in table order")
	checkResourceDeleted(t, ctx, fakeClient, "test-isvc-decoder", "default")
	checkResourceDeleted(t, ctx, fakeClient, "test-isvc-decoder-config", "default")
	checkResourceExists(t, ctx, fakeClient, "test-isvc-engine", "default")
}

func TestContains(t *testing.T) {
	testCases := []struct {
		name     string
		slice    []string
		item     string
		expected bool
	}{
		{
			name:     "Item exists in slice",
			slice:    []string{"list", "get", "delete"},
			item:     "delete",
			expected: true,
		},
		{
			name:     "Item does not exist in slice",
			slice:    []string{"list", "get"},
			item:     "delete",
			expected: false,
		},
		{
			name:     "Empty slice",
			slice:    []string{},
			item:     "delete",
			expected: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := contains(tc.slice, tc.item)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func contains(slice []string, item string) bool {
	for _, s := range slice {
		if s == item {
			return true
		}
	}
	return false
}

func createIngress(name, namespace, isvcName, uid string, component v1beta1.ComponentType) *networkingv1.Ingress {
	return &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvcName,
				constants.OMEComponentLabel:           string(component),
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "InferenceService",
					APIVersion: v1beta1.SchemeGroupVersion.String(),
					Name:       isvcName,
					UID:        types.UID(uid),
				},
			},
		},
	}
}

// Helper functions to check resource existence

func checkResourceDeleted(t *testing.T, ctx context.Context, client client.Client, name, namespace string) {
	// Try multiple resource types
	deployment := &appsv1.Deployment{}
	err := client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, deployment)
	if err == nil {
		t.Errorf("Expected deployment %s to be deleted, but it still exists", name)
		return
	}

	service := &corev1.Service{}
	err = client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, service)
	if err == nil {
		t.Errorf("Expected service %s to be deleted, but it still exists", name)
		return
	}

	configMap := &corev1.ConfigMap{}
	err = client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, configMap)
	if err == nil {
		t.Errorf("Expected configmap %s to be deleted, but it still exists", name)
		return
	}

	hpa := &autoscalingv2.HorizontalPodAutoscaler{}
	err = client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, hpa)
	if err == nil {
		t.Errorf("Expected HPA %s to be deleted, but it still exists", name)
		return
	}

	ingress := &networkingv1.Ingress{}
	err = client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, ingress)
	if err == nil {
		t.Errorf("Expected ingress %s to be deleted, but it still exists", name)
		return
	}
}

func checkResourceExists(t *testing.T, ctx context.Context, client client.Client, name, namespace string) {
	// Check if at least one resource type exists
	found := false

	deployment := &appsv1.Deployment{}
	if err := client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, deployment); err == nil {
		found = true
	}

	service := &corev1.Service{}
	if err := client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, service); err == nil {
		found = true
	}

	configMap := &corev1.ConfigMap{}
	if err := client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, configMap); err == nil {
		found = true
	}

	if !found {
		t.Errorf("Expected resource %s to exist, but it was not found", name)
	}
}

func TestShouldKeepExternalService(t *testing.T) {
	testCases := []struct {
		name             string
		isvc             *v1beta1.InferenceService
		activeComponents map[v1beta1.ComponentType]bool
		expected         bool
		description      string
	}{
		{
			name: "Keep external service when annotation is set and engine is active",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					UID:       "test-uid",
					Annotations: map[string]string{
						"ome.io/ingress-disable-creation": "true",
					},
				},
			},
			activeComponents: map[v1beta1.ComponentType]bool{
				v1beta1.EngineComponent: true,
			},
			expected:    true,
			description: "should keep external service when annotation is set and engine is active",
		},
		{
			name: "Keep external service when annotation is set and router is active",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					UID:       "test-uid",
					Annotations: map[string]string{
						"ome.io/ingress-disable-creation": "true",
					},
				},
			},
			activeComponents: map[v1beta1.ComponentType]bool{
				v1beta1.RouterComponent: true,
			},
			expected:    true,
			description: "should keep external service when annotation is set and router is active",
		},
		{
			name: "Do not keep external service when annotation is not set",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					UID:       "test-uid",
				},
			},
			activeComponents: map[v1beta1.ComponentType]bool{
				v1beta1.EngineComponent: true,
			},
			expected:    false,
			description: "should not keep external service when annotation is not set",
		},
		{
			name: "Do not keep external service when annotation is set to false",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					UID:       "test-uid",
					Annotations: map[string]string{
						"ome.io/ingress-disable-creation": "false",
					},
				},
			},
			activeComponents: map[v1beta1.ComponentType]bool{
				v1beta1.EngineComponent: true,
			},
			expected:    false,
			description: "should not keep external service when annotation is set to false",
		},
		{
			name: "Do not keep external service when no active components even with annotation",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-isvc",
					Namespace: "default",
					UID:       "test-uid",
					Annotations: map[string]string{
						"ome.io/ingress-disable-creation": "true",
					},
				},
			},
			activeComponents: map[v1beta1.ComponentType]bool{},
			expected:         false,
			description:      "should not keep external service when no active components exist",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := &InferenceServiceReconciler{}
			result := r.shouldKeepExternalService(tc.isvc, tc.activeComponents)
			assert.Equal(t, tc.expected, result, tc.description)
		})
	}
}

func TestCleanupExternalServiceWithAnnotation(t *testing.T) {
	ctx := context.Background()
	ctx = log.IntoContext(ctx, log.Log)

	// Test case: External service should NOT be deleted when annotation is set
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
			UID:       "test-uid",
			Annotations: map[string]string{
				"ome.io/ingress-disable-creation": "true",
			},
		},
	}

	// Create external service with "external-service" component label
	externalService := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: "test-isvc",
				constants.OMEComponentLabel:           "external-service",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "InferenceService",
					APIVersion: v1beta1.SchemeGroupVersion.String(),
					Name:       "test-isvc",
					UID:        types.UID("test-uid"),
				},
			},
		},
	}

	// Create fake client with existing resources
	allObjects := []client.Object{isvc, externalService}
	fakeClient := fakeclient.New(t, fakeclient.WithObjects(allObjects...))

	// Create reconciler
	r := &InferenceServiceReconciler{
		Client:    fakeClient,
		Clientset: fake.NewSimpleClientset(),
	}

	// Execute cleanup with engine active
	engineSpec := &v1beta1.EngineSpec{}
	err := r.cleanupRemovedComponents(ctx, isvc, v1beta1.RoleSpecs{Engine: engineSpec})
	require.NoError(t, err)

	// Verify external service still exists
	service := &corev1.Service{}
	err = fakeClient.Get(ctx, types.NamespacedName{Name: "test-isvc", Namespace: "default"}, service)
	assert.NoError(t, err, "External service should still exist after cleanup when annotation is set")
}

func TestCleanupExternalServiceWithoutAnnotation(t *testing.T) {
	ctx := context.Background()
	ctx = log.IntoContext(ctx, log.Log)

	// Test case: External service SHOULD be deleted when annotation is NOT set
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
			UID:       "test-uid",
			// No annotation set
		},
	}

	// Create external service with "external-service" component label
	externalService := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: "test-isvc",
				constants.OMEComponentLabel:           "external-service",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "InferenceService",
					APIVersion: v1beta1.SchemeGroupVersion.String(),
					Name:       "test-isvc",
					UID:        types.UID("test-uid"),
				},
			},
		},
	}

	// Create fake client with existing resources
	allObjects := []client.Object{isvc, externalService}
	fakeClient := fakeclient.New(t, fakeclient.WithObjects(allObjects...))

	// Create reconciler
	r := &InferenceServiceReconciler{
		Client:    fakeClient,
		Clientset: fake.NewSimpleClientset(),
	}

	// Execute cleanup with engine active
	engineSpec := &v1beta1.EngineSpec{}
	err := r.cleanupRemovedComponents(ctx, isvc, v1beta1.RoleSpecs{Engine: engineSpec})
	require.NoError(t, err)

	// Verify external service was deleted
	service := &corev1.Service{}
	err = fakeClient.Get(ctx, types.NamespacedName{Name: "test-isvc", Namespace: "default"}, service)
	assert.Error(t, err, "External service should be deleted when annotation is not set")
}

// TestOrphanSweepOfAPassTheShutdownCutShort pins how the sweep of a removed
// component's objects logs a read the manager's own shutdown stopped. The
// next manager re-queues the service and sweeps again, so the sweep logs
// such a read below error level. The same read error under a live context is
// still an error-level line. The sweep itself ends without error either way.
func TestOrphanSweepOfAPassTheShutdownCutShort(t *testing.T) {
	for _, tt := range []struct {
		name          string
		canceled      bool
		wantErrorLogs bool
	}{
		{name: "read error under a live context is logged as an error", wantErrorLogs: true},
		{name: "read error after the shutdown is logged below error level", canceled: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a", UID: "service-uid"}}
			readError := errors.New(shutdownCutMessage)
			fakeClient := fakeclient.New(t, fakeclient.WithObjects(isvc),
				fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, readError))
			r := &InferenceServiceReconciler{Client: fakeClient, Clientset: fake.NewSimpleClientset()}
			sink := &messageSink{}
			ctx := log.IntoContext(t.Context(), logr.New(sink))
			if tt.canceled {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			require.NoError(t, r.cleanupRemovedComponents(ctx, isvc, v1beta1.RoleSpecs{Engine: &v1beta1.EngineSpec{}}))
			errorLogs := sink.errorLines("Failed to cleanup resources of type")
			if tt.wantErrorLogs {
				assert.Positive(t, errorLogs, "a live pass logs the failed read as an error")
			} else {
				assert.Zero(t, errorLogs, "a pass the shutdown cut short logs no error (all error lines: %q)", sink.errors)
			}
		})
	}
}

// Changing deployment modes removes the resources of the old mode.

type modeMap = map[v1beta1.ComponentType]constants.DeploymentModeType

func createPerRevisionService(name string, component v1beta1.ComponentType) *corev1.Service {
	svc := createService(name, modeChangeNS, modeChangeISVC, modeChangeUID, component)
	svc.Labels[query.LabelManagedBy] = query.ManagedByOMENative
	svc.Labels[query.LabelRevisionHash] = "abc123"
	return svc
}

func createLeaderWorkerSet(name string, component v1beta1.ComponentType) *lws.LeaderWorkerSet {
	return &lws.LeaderWorkerSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: modeChangeNS,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: modeChangeISVC,
				constants.OMEComponentLabel:           string(component),
			},
			OwnerReferences: []metav1.OwnerReference{{
				Kind:       "InferenceService",
				APIVersion: v1beta1.SchemeGroupVersion.String(),
				Name:       modeChangeISVC,
				UID:        types.UID(modeChangeUID),
			}},
		},
	}
}

func objectKey(name string) types.NamespacedName {
	return types.NamespacedName{Namespace: modeChangeNS, Name: name}
}

func assertGone(t *testing.T, c client.Client, obj client.Object, name string) {
	t.Helper()
	err := c.Get(context.Background(), objectKey(name), obj)
	assert.True(t, apierrors.IsNotFound(err), "%T %s must be gone, got err=%v", obj, name, err)
}

func assertPresent(t *testing.T, c client.Client, obj client.Object, name string) {
	t.Helper()
	require.NoError(t, c.Get(context.Background(), objectKey(name), obj), "%T %s must still exist", obj, name)
	assert.Nil(t, obj.GetDeletionTimestamp(), "%T %s must not be terminating", obj, name)
}

// assertTerminating checks that deletion of a finalizer-bearing object was
// requested: the fake client keeps it with a deletion timestamp.
func assertTerminating(t *testing.T, c client.Client, obj client.Object, name string) {
	t.Helper()
	require.NoError(t, c.Get(context.Background(), objectKey(name), obj))
	assert.NotNil(t, obj.GetDeletionTimestamp(), "%T %s must be terminating", obj, name)
}

// A Component keeps only the workload object of the backend its deployment
// mode selects; the workload of any other backend, and the per-revision
// Services only OMENative projects, are deleted, recorded as an event, and
// reflected on the Component's ready condition.
func TestCleanupReplacedBackendsRemovesTheReplacedWorkload(t *testing.T) {
	const (
		engineName  = modeChangeISVC + "-engine"
		decoderName = modeChangeISVC + "-decoder"
		lwsName     = "lws-" + engineName
	)
	engineIR := func() *v1beta1.InferenceReplica {
		return createInferenceReplica(engineName, modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.EngineComponent)
	}
	engineDeployment := func() *appsv1.Deployment {
		return createDeployment(engineName, modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.EngineComponent)
	}

	cases := []struct {
		name      string
		modes     modeMap
		objects   []client.Object
		check     func(t *testing.T, c client.Client)
		wantEvent string
		wantCond  bool
	}{
		{
			name:  "RawDeployment to OMENative deletes the Deployment and keeps the InferenceReplica and the stable Service",
			modes: modeMap{v1beta1.EngineComponent: constants.OMENative},
			objects: []client.Object{
				engineDeployment(),
				engineIR(),
				createService(engineName, modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.EngineComponent),
			},
			check: func(t *testing.T, c client.Client) {
				assertGone(t, c, &appsv1.Deployment{}, engineName)
				assertPresent(t, c, &v1beta1.InferenceReplica{}, engineName)
				assertPresent(t, c, &corev1.Service{}, engineName)
			},
			wantEvent: "Deployment " + engineName,
			wantCond:  true,
		},
		{
			name:  "OMENative to RawDeployment requests the InferenceReplica teardown and deletes the per-revision Services",
			modes: modeMap{v1beta1.EngineComponent: constants.RawDeployment},
			objects: []client.Object{
				engineIR(),
				engineDeployment(),
				createService(engineName, modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.EngineComponent),
				createPerRevisionService(engineName+"-rev-abc123", v1beta1.EngineComponent),
				createPerRevisionService(engineName+"-rev-abc123-headless", v1beta1.EngineComponent),
			},
			check: func(t *testing.T, c client.Client) {
				assertTerminating(t, c, &v1beta1.InferenceReplica{}, engineName)
				assertPresent(t, c, &appsv1.Deployment{}, engineName)
				assertPresent(t, c, &corev1.Service{}, engineName)
				assertGone(t, c, &corev1.Service{}, engineName+"-rev-abc123")
				assertGone(t, c, &corev1.Service{}, engineName+"-rev-abc123-headless")
			},
			wantEvent: "InferenceReplica " + engineName,
			wantCond:  true,
		},
		{
			name:  "RawDeployment to MultiNode deletes the Deployment and keeps the LeaderWorkerSet",
			modes: modeMap{v1beta1.EngineComponent: constants.MultiNode},
			objects: []client.Object{
				engineDeployment(),
				createLeaderWorkerSet(lwsName, v1beta1.EngineComponent),
			},
			check: func(t *testing.T, c client.Client) {
				assertGone(t, c, &appsv1.Deployment{}, engineName)
				assertPresent(t, c, &lws.LeaderWorkerSet{}, lwsName)
			},
			wantEvent: "Deployment " + engineName,
			wantCond:  true,
		},
		{
			name:  "MultiNode to OMENative deletes the LeaderWorkerSet and keeps the InferenceReplica",
			modes: modeMap{v1beta1.EngineComponent: constants.OMENative},
			objects: []client.Object{
				createLeaderWorkerSet(lwsName, v1beta1.EngineComponent),
				engineIR(),
			},
			check: func(t *testing.T, c client.Client) {
				assertGone(t, c, &lws.LeaderWorkerSet{}, lwsName)
				assertPresent(t, c, &v1beta1.InferenceReplica{}, engineName)
			},
			wantEvent: "LeaderWorkerSet " + lwsName,
			wantCond:  true,
		},
		{
			name: "every declared Component is swept on its own mode",
			modes: modeMap{
				v1beta1.EngineComponent:  constants.OMENative,
				v1beta1.DecoderComponent: constants.OMENative,
			},
			objects: []client.Object{
				engineDeployment(),
				createDeployment(decoderName, modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.DecoderComponent),
				engineIR(),
				createInferenceReplica(decoderName, modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.DecoderComponent),
			},
			check: func(t *testing.T, c client.Client) {
				assertGone(t, c, &appsv1.Deployment{}, engineName)
				assertGone(t, c, &appsv1.Deployment{}, decoderName)
				assertPresent(t, c, &v1beta1.InferenceReplica{}, engineName)
				assertPresent(t, c, &v1beta1.InferenceReplica{}, decoderName)
			},
			wantEvent: "Deployment " + decoderName,
			wantCond:  true,
		},
		{
			name:  "a Component absent from the modes is not this sweep's to remove",
			modes: modeMap{v1beta1.EngineComponent: constants.RawDeployment},
			objects: []client.Object{
				engineDeployment(),
				createInferenceReplica(decoderName, modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.DecoderComponent),
			},
			check: func(t *testing.T, c client.Client) {
				assertPresent(t, c, &appsv1.Deployment{}, engineName)
				assertPresent(t, c, &v1beta1.InferenceReplica{}, decoderName)
			},
		},
		{
			name:  "a workload the InferenceService does not own is left alone",
			modes: modeMap{v1beta1.EngineComponent: constants.OMENative},
			objects: []client.Object{
				createDeploymentWithoutOwner(engineName, modeChangeNS, modeChangeISVC, v1beta1.EngineComponent),
				engineIR(),
			},
			check: func(t *testing.T, c client.Client) {
				assertPresent(t, c, &appsv1.Deployment{}, engineName)
			},
		},
		{
			name:  "a mode that projects no workload deletes nothing",
			modes: modeMap{v1beta1.EngineComponent: constants.PDDisaggregated},
			objects: []client.Object{
				engineDeployment(),
				engineIR(),
			},
			check: func(t *testing.T, c client.Client) {
				assertPresent(t, c, &appsv1.Deployment{}, engineName)
				assertPresent(t, c, &v1beta1.InferenceReplica{}, engineName)
			},
		},
		{
			name:  "a workload already being deleted is left to finish without a new record",
			modes: modeMap{v1beta1.EngineComponent: constants.RawDeployment},
			objects: []client.Object{
				func() *v1beta1.InferenceReplica {
					ir := engineIR()
					now := metav1.Now()
					ir.DeletionTimestamp = &now
					return ir
				}(),
				engineDeployment(),
			},
			check: func(t *testing.T, c client.Client) {
				assertTerminating(t, c, &v1beta1.InferenceReplica{}, engineName)
				assertPresent(t, c, &appsv1.Deployment{}, engineName)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := modeChangeISVCObject()
			r, c, rec := newModeChangeReconciler(t, isvc, tc.objects...)

			require.NoError(t, r.cleanupReplacedBackends(modeChangeContext(), isvc, tc.modes))
			tc.check(t, c)

			events := drainEvents(rec)
			if tc.wantEvent == "" {
				assert.Empty(t, events, "nothing was removed, so nothing is recorded")
			} else {
				assert.True(t, containsEvent(events, deploymentModeChangedReason, tc.wantEvent),
					"want a %s event mentioning %q, got %v", deploymentModeChangedReason, tc.wantEvent, events)
			}

			cond := isvc.Status.GetCondition(v1beta1.EngineReady)
			if tc.wantCond {
				require.NotNil(t, cond, "the engine ready condition records the mode change")
				assert.Equal(t, corev1.ConditionFalse, cond.Status)
				assert.Equal(t, deploymentModeChangedReason, cond.Reason)
			} else {
				assert.Nil(t, cond, "no removal, no condition")
			}
		})
	}
}

func containsEvent(events []string, reason, fragment string) bool {
	for _, ev := range events {
		if strings.Contains(ev, reason) && strings.Contains(ev, fragment) {
			return true
		}
	}
	return false
}

func omeNativeComponentStatus() v1beta1.ComponentStatusSpec {
	return v1beta1.ComponentStatusSpec{
		URL:                     &knapis.URL{Scheme: "http", Host: "engine.example.com"},
		Lifecycle:               &v1beta1.LifecycleStatus{Replicas: 2, ReadyReplicas: 2},
		RolloutPhase:            v1beta1.RolloutPhaseStable,
		LatestReadyRevision:     modeChangeISVC + "-engine-rev-abc123",
		LatestRolledoutRevision: modeChangeISVC + "-engine-rev-abc123",
		Traffic:                 []v1beta1.ComponentTrafficTarget{{RevisionName: modeChangeISVC + "-engine-rev-abc123", Percent: 100}},
		Canary:                  &v1beta1.CanaryStatus{CanaryRevisionHash: "abc123", StableRevisionHash: "def456", CurrentStep: 1},
	}
}

// A Component that runs under a backend other than OMENative carries none of
// the status only OMENative writes, on the live object as well as in the
// pass's copy; the rest of its status is untouched.
func TestCleanupReplacedBackendsClearsTheOMENativeStatus(t *testing.T) {
	isvc := modeChangeISVCObject()
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: omeNativeComponentStatus(),
	}
	// The alias copies the engine's canary record, as the executor derives it.
	isvc.Status.Canary = isvc.Status.Components[v1beta1.EngineComponent].Canary
	r, c, _ := newModeChangeReconciler(t, isvc)
	ctx := modeChangeContext()

	t.Run("a Component still on OMENative keeps it", func(t *testing.T) {
		require.NoError(t, r.cleanupReplacedBackends(ctx, isvc, modeMap{v1beta1.EngineComponent: constants.OMENative}))
		assert.NotNil(t, isvc.Status.Components[v1beta1.EngineComponent].Lifecycle)
		assert.NotNil(t, isvc.Status.Components[v1beta1.EngineComponent].Canary)
	})

	t.Run("a Component on RawDeployment loses it live and in memory", func(t *testing.T) {
		require.NoError(t, r.cleanupReplacedBackends(ctx, isvc, modeMap{v1beta1.EngineComponent: constants.RawDeployment}))

		for name, cs := range map[string]v1beta1.ComponentStatusSpec{
			"in-memory": isvc.Status.Components[v1beta1.EngineComponent],
			"live": func() v1beta1.ComponentStatusSpec {
				live := &v1beta1.InferenceService{}
				require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(isvc), live))
				return live.Status.Components[v1beta1.EngineComponent]
			}(),
		} {
			assert.Nil(t, cs.Lifecycle, "%s lifecycle", name)
			assert.Empty(t, cs.RolloutPhase, "%s rollout phase", name)
			assert.Empty(t, cs.LatestReadyRevision, "%s latest ready revision", name)
			assert.Empty(t, cs.LatestRolledoutRevision, "%s latest rolled-out revision", name)
			assert.Empty(t, cs.Traffic, "%s traffic", name)
			assert.Nil(t, cs.Canary, "%s canary record", name)
			require.NotNil(t, cs.URL, "%s url is not OMENative's to clear", name)
			assert.Equal(t, "engine.example.com", cs.URL.Host, "%s url", name)
		}
		live := &v1beta1.InferenceService{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(isvc), live))
		assert.Nil(t, live.Status.Canary, "live alias: no record is left for it to copy")
		assert.Nil(t, isvc.Status.Canary, "in-memory alias: no record is left for it to copy")
	})

	t.Run("a second pass has nothing to clear", func(t *testing.T) {
		before := &v1beta1.InferenceService{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(isvc), before))
		require.NoError(t, r.cleanupReplacedBackends(ctx, isvc, modeMap{v1beta1.EngineComponent: constants.RawDeployment}))
		after := &v1beta1.InferenceService{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(isvc), after))
		assert.Equal(t, before.ResourceVersion, after.ResourceVersion, "no write when nothing changes")
	})
}

// The canary record is one of the fields only OMENative writes: a Component
// that carries nothing but a record is still read as one to clear, and the
// clear takes the record with the other fields, so a canary group that
// names the Component again later starts a fresh run instead of adopting
// the record the Component left the mode with.
func TestWithoutOMENativeStatusClearsTheCanaryRecord(t *testing.T) {
	recordOnly := v1beta1.ComponentStatusSpec{Canary: &v1beta1.CanaryStatus{CanaryRevisionHash: "abc123", CurrentStep: 1}}
	assert.True(t, hasOMENativeStatus(recordOnly), "a record alone is OMENative status")
	assert.Nil(t, withoutOMENativeStatus(recordOnly).Canary)
	assert.False(t, hasOMENativeStatus(withoutOMENativeStatus(omeNativeComponentStatus())))
}

// The alias status.canary is a copy of a unit's record: it goes once no
// Component carries a record, and stays while another unit still has one.
func TestDropCanaryAliasWithoutRecord(t *testing.T) {
	record := &v1beta1.CanaryStatus{CanaryRevisionHash: "abc123"}
	status := &v1beta1.InferenceServiceStatus{
		Canary:     record,
		Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.RouterComponent: {Canary: record}},
	}
	dropCanaryAliasWithoutRecord(status)
	assert.NotNil(t, status.Canary, "the router's record keeps the alias")
	status.Components[v1beta1.RouterComponent] = v1beta1.ComponentStatusSpec{}
	dropCanaryAliasWithoutRecord(status)
	assert.Nil(t, status.Canary)
}

// A VirtualDeployment selects no backend: every object a backend projected
// is removed and recorded, and the OMENative status footprint is cleared.
func TestCleanupVirtualDeploymentRemovesEveryOwnedObject(t *testing.T) {
	const engineName = modeChangeISVC + "-engine"
	isvc := modeChangeISVCObject()
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: omeNativeComponentStatus(),
	}
	external := createService(modeChangeISVC, modeChangeNS, modeChangeISVC, modeChangeUID, "external-service")
	r, c, rec := newModeChangeReconciler(t, isvc,
		createDeployment(engineName, modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.EngineComponent),
		createService(engineName, modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.EngineComponent),
		createPerRevisionService(engineName+"-rev-abc123", v1beta1.EngineComponent),
		createHPA(engineName, modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.EngineComponent),
		createConfigMap(engineName+"-config", modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.EngineComponent),
		createInferenceReplica(engineName, modeChangeNS, modeChangeISVC, modeChangeUID, v1beta1.EngineComponent),
		external,
	)
	ctx := modeChangeContext()

	require.NoError(t, r.cleanupVirtualDeployment(ctx, isvc))

	assertGone(t, c, &appsv1.Deployment{}, engineName)
	assertGone(t, c, &corev1.Service{}, engineName)
	assertGone(t, c, &corev1.Service{}, engineName+"-rev-abc123")
	assertGone(t, c, &corev1.Service{}, modeChangeISVC)
	assertGone(t, c, &autoscalingv2.HorizontalPodAutoscaler{}, engineName)
	assertGone(t, c, &corev1.ConfigMap{}, engineName+"-config")
	assertTerminating(t, c, &v1beta1.InferenceReplica{}, engineName)

	events := drainEvents(rec)
	assert.Len(t, events, 7, "one record per removed object, got %v", events)
	for _, ev := range events {
		assert.Contains(t, ev, deploymentModeChangedReason)
		assert.Contains(t, ev, "VirtualDeployment")
	}

	live := &v1beta1.InferenceService{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(isvc), live))
	assert.Nil(t, live.Status.Components[v1beta1.EngineComponent].Lifecycle)
	assert.Nil(t, isvc.Status.Components[v1beta1.EngineComponent].Lifecycle)

	t.Run("a second pass finds nothing and records nothing", func(t *testing.T) {
		require.NoError(t, r.cleanupVirtualDeployment(ctx, isvc))
		assert.Empty(t, drainEvents(rec))
	})
}

// Cleanup keeps owned objects that belong to no component.

// The test: the sweep after a Component is removed leaves an owned object
// that names no Component alone; the model ConfigMap is one.
func TestCleanupRemovedComponentsKeepsAnOwnedObjectOfNoComponent(t *testing.T) {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "test-isvc", Namespace: "default", UID: "test-uid"}}
	modelConfig := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name:      constants.ModelConfigName(isvc.Name),
		Namespace: isvc.Namespace,
		Labels:    map[string]string{constants.InferenceServicePodLabelKey: isvc.Name},
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceService",
			Name: isvc.Name, UID: isvc.UID, Controller: ptr.To(true),
		}},
	}}
	decoder := createDeployment("test-isvc-decoder", "default", "test-isvc", "test-uid", v1beta1.DecoderComponent)
	cl := fakeclient.New(t, fakeclient.WithObjects(isvc, modelConfig, decoder))
	r := &InferenceServiceReconciler{Client: cl, Clientset: fake.NewSimpleClientset()}
	ctx := log.IntoContext(context.Background(), log.Log)

	require.NoError(t, r.cleanupRemovedComponents(ctx, isvc, v1beta1.RoleSpecs{Engine: &v1beta1.EngineSpec{}}))
	require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: modelConfig.Name, Namespace: modelConfig.Namespace}, &corev1.ConfigMap{}), "an owned object of no Component survives the sweep")
	require.Error(t, cl.Get(ctx, client.ObjectKeyFromObject(decoder), decoder.DeepCopy()), "the removed decoder's Deployment is deleted")
}
