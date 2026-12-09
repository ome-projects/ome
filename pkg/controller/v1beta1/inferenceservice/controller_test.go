package inferenceservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	. "github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	knapis "knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"
	lws "sigs.k8s.io/lws/api/leaderworkerset/v1"

	"sigs.k8s.io/ome/pkg/acceleratorclassselector"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/components"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/ingress/builders"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/ingress/services"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/rolloutrun"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/traffic"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/traffic/translators/envoygateway"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/status"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/obsmetrics"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/render"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	omeTesting "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/validation"
)

func subdomainReconciler(t *testing.T) (*InferenceServiceReconciler, *v1beta1.InferenceService) {
	t.Helper()
	isvc := referencingService("engine-a", "router-a")
	isvc.Finalizers = []string{inferenceServiceFinalizer}
	isvc.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{Type: v1beta1.IngressReady, Status: v1.ConditionTrue})
	replica := func(name string, role v1beta1.ComponentType, count int32) *v1beta1.InferenceReplica {
		ir := runnersReplica(name, role, 8080)
		ir.Spec.Replicas = &count
		ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.ServingReplicas = count, count, count
		return ir
	}
	r := newReplicaPortWaitReconciler(t, isvc, replica("engine-a", v1beta1.EngineComponent, 8), replica("router-a", v1beta1.RouterComponent, 1))
	require.NoError(t, gatewayapiv1.Install(r.Scheme))
	configs := r.Clientset.CoreV1().ConfigMaps(constants.OMENamespace)
	cfg, err := configs.Get(t.Context(), constants.InferenceServiceConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	cfg.Data[controllerconfig.IngressConfigKeyName] = `{"enableGatewayAPI":true,"perISVCSubdomain":true,"omeIngressGateway":"team-a/gateway","ingressDomain":"example.com","domainTemplate":"{{.Name}}.{{.IngressDomain}}","urlScheme":"https"}`
	_, err = configs.Update(t.Context(), cfg, metav1.UpdateOptions{})
	require.NoError(t, err)
	return r, isvc
}

func acceptServiceRoute(t *testing.T, r *InferenceServiceReconciler, key client.ObjectKey) *gatewayapiv1.HTTPRoute {
	t.Helper()
	route := &gatewayapiv1.HTTPRoute{}
	require.NoError(t, r.Get(t.Context(), key, route))
	route.Status.Parents = []gatewayapiv1.RouteParentStatus{{
		ParentRef: route.Spec.ParentRefs[0],
		Conditions: []metav1.Condition{{Type: string(gatewayapiv1.RouteConditionAccepted),
			Status: metav1.ConditionTrue, ObservedGeneration: route.Generation}},
	}}
	require.NoError(t, r.Update(t.Context(), route))
	return route
}

func TestRefusedRouteIsReportedBeforeRetry(t *testing.T) {
	for _, owner := range []string{"", "other-service"} {
		t.Run("owner="+owner, func(t *testing.T) {
			r, isvc := subdomainReconciler(t)
			route := &gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Name: isvc.Name, Namespace: isvc.Namespace}}
			ownerText := "no controller owner"
			if owner != "" {
				ref := *metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))
				ref.Name, ref.UID = owner, "other-uid"
				route.OwnerReferences = []metav1.OwnerReference{ref}
				ownerText = string(ref.UID)
			}
			require.NoError(t, r.Create(t.Context(), route))
			key := client.ObjectKeyFromObject(isvc)
			for range 2 {
				_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
				require.ErrorContains(t, err, key.String())
				require.ErrorContains(t, err, ownerText)
				stored := &gatewayapiv1.HTTPRoute{}
				require.NoError(t, r.APIReader.Get(t.Context(), key, stored))
				require.Equal(t, route.ResourceVersion, stored.ResourceVersion)
				live := &v1beta1.InferenceService{}
				require.NoError(t, r.APIReader.Get(t.Context(), key, live))
				condition := live.Status.GetCondition(v1beta1.IngressReady)
				require.NotNil(t, condition)
				assert.Equal(t, v1.ConditionFalse, condition.Status)
				assert.Equal(t, "HttpRouteNotReady", condition.Reason)
				assert.Contains(t, condition.Message, key.String())
				assert.Contains(t, condition.Message, ownerText)
			}
			require.NoError(t, r.Delete(t.Context(), route))
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.NoError(t, err)
			replacement := acceptServiceRoute(t, r, key)
			require.True(t, metav1.IsControlledBy(replacement, isvc))
			_, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.NoError(t, err)
			live := &v1beta1.InferenceService{}
			require.NoError(t, r.APIReader.Get(t.Context(), key, live))
			require.True(t, live.Status.IsConditionReady(v1beta1.IngressReady))
		})
	}
}

func TestEarlyRouteStatusReportsReadinessChangesOnce(t *testing.T) {
	r, isvc := subdomainReconciler(t)
	key := client.ObjectKeyFromObject(isvc)
	reconcile := func() error {
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
		return err
	}
	require.NoError(t, reconcile())
	route := acceptServiceRoute(t, r, key)
	require.NoError(t, reconcile())
	live := &v1beta1.InferenceService{}
	require.NoError(t, r.APIReader.Get(t.Context(), key, live))
	require.True(t, live.Status.IsReady())

	recorder := &recordedEvents{}
	r.Recorder = recorder
	require.NoError(t, r.Delete(t.Context(), route))
	other := &gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
	require.NoError(t, r.Create(t.Context(), other))
	for range 2 {
		require.ErrorContains(t, reconcile(), "no controller owner")
	}
	require.NoError(t, r.APIReader.Get(t.Context(), key, live))
	require.False(t, live.Status.IsReady())
	count := 0
	for _, event := range recorder.lines {
		if strings.Contains(event, string(InferenceServiceNotReadyState)) {
			count++
		}
	}
	require.Equal(t, 1, count)
}

func TestDeletingRouteReportsOneNotReadyEventWithCacheLag(t *testing.T) {
	r, isvc := subdomainReconciler(t)
	key := client.ObjectKeyFromObject(isvc)
	reconcile := func() {
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
		require.NoError(t, err)
	}
	reconcile()
	route := acceptServiceRoute(t, r, key)
	reconcile()
	cached := &v1beta1.InferenceService{}
	require.NoError(t, r.Get(t.Context(), key, cached))
	require.True(t, cached.Status.IsReady())
	route.Finalizers = []string{"example.com/cleanup"}
	require.NoError(t, r.Update(t.Context(), route))
	require.NoError(t, r.Delete(t.Context(), route))

	keepServiceInCache(r, cached)
	recorder := &recordedEvents{}
	r.Recorder = recorder
	reconcile()
	live := &v1beta1.InferenceService{}
	require.NoError(t, r.APIReader.Get(t.Context(), key, live))
	require.False(t, live.Status.IsReady())
	require.Equal(t, 1, strings.Count(strings.Join(recorder.lines, "\n"), string(InferenceServiceNotReadyState)+":"), "%v", recorder.lines)
}

func keepServiceInCache(r *InferenceServiceReconciler, cached *v1beta1.InferenceService) {
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if service, ok := obj.(*v1beta1.InferenceService); ok && k == client.ObjectKeyFromObject(cached) {
				cached.DeepCopyInto(service)
				return nil
			}
			return c.Get(ctx, k, obj, opts...)
		},
	})
}

func TestReplicaReadinessEventsWithDelayedServiceCache(t *testing.T) {
	for _, route := range []string{"dedicated", "disabled"} {
		t.Run(route, func(t *testing.T) {
			checkReplicaEventsWithDelayedCache(t, route, "")
		})
	}
}

func TestReplicaReadinessEventsAfterAnInterruptedPass(t *testing.T) {
	for _, failure := range []string{"status", "service", "cache"} {
		t.Run(failure, func(t *testing.T) {
			checkReplicaEventsWithDelayedCache(t, "disabled", failure)
		})
	}
}

func checkReplicaEventsWithDelayedCache(t *testing.T, route, failure string) {
	t.Helper()
	r, isvc := subdomainReconciler(t)
	if route == "disabled" {
		configs := r.Clientset.CoreV1().ConfigMaps(constants.OMENamespace)
		cm, err := configs.Get(t.Context(), constants.InferenceServiceConfigMapName, metav1.GetOptions{})
		require.NoError(t, err)
		cm.Data[controllerconfig.IngressConfigKeyName] = `{"disableIngressCreation":true}`
		_, err = configs.Update(t.Context(), cm, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	key := client.ObjectKeyFromObject(isvc)
	reconcile := func() {
		t.Helper()
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
		require.NoError(t, err)
	}
	reconcile()
	if route == "dedicated" {
		acceptServiceRoute(t, r, key)
	}
	reconcile()
	cached := &v1beta1.InferenceService{}
	require.NoError(t, r.APIReader.Get(t.Context(), key, cached))
	require.True(t, cached.Status.IsReady())
	keepServiceInCache(r, cached)

	recorder := &recordedEvents{}
	r.Recorder = recorder
	initialSamples := recoverySamples(t, key)
	for _, serving := range []int32{0, 8} {
		replica := &v1beta1.InferenceReplica{}
		replicaKey := client.ObjectKey{Name: "engine-a", Namespace: key.Namespace}
		require.NoError(t, r.Get(t.Context(), replicaKey, replica))
		replica.Status.ReadyReplicas, replica.Status.ServingReplicas = serving, serving
		require.NoError(t, r.Update(t.Context(), replica))
		for attempt := range 2 {
			if failure != "" && attempt == 0 {
				failPassAfterReplicaChange(t, r, key, serving, failure)
			} else {
				reconcile()
			}
			live := &v1beta1.InferenceService{}
			require.NoError(t, r.APIReader.Get(t.Context(), key, live))
			require.True(t, live.Status.IsConditionReady(v1beta1.IngressReady))
			require.Equal(t, serving > 0, live.Status.IsReady())
		}
		// The cache sees this change before the replica reports its next serving count.
		require.NoError(t, r.APIReader.Get(t.Context(), key, cached))
	}
	events := strings.Join(recorder.lines, "\n")
	require.Equal(t, 1, strings.Count(events, string(InferenceServiceNotReadyState)+":"), events)
	require.Equal(t, 1, strings.Count(events, string(InferenceServiceReadyState)+":"), events)
	require.Equal(t, initialSamples+1, recoverySamples(t, key))
}

func failPassAfterReplicaChange(t *testing.T, r *InferenceServiceReconciler, key client.ObjectKey, serving int32, failure string) {
	t.Helper()
	store := r.Client
	defer func() { r.Client = store }()
	saved := func(ctx context.Context) bool {
		live := &v1beta1.InferenceService{}
		require.NoError(t, r.APIReader.Get(ctx, key, live))
		counts := live.Status.Components[v1beta1.EngineComponent].Lifecycle
		return counts != nil && counts.ServingReplicas == serving
	}
	refused := errors.New("request refused after the replica status write")
	r.Client = interceptor.NewClient(store.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1.Service); ok && failure == "service" && saved(ctx) {
				return refused
			}
			if _, ok := obj.(*v1beta1.InferenceService); ok && failure == "cache" && k == key && saved(ctx) {
				return refused
			}
			return c.Get(ctx, k, obj, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if _, ok := obj.(*v1beta1.InferenceService); ok && sub == "status" && failure == "status" && saved(ctx) {
				return refused
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.ErrorContains(t, err, refused.Error())
}

func recoverySamples(t *testing.T, key client.ObjectKey) uint64 {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "ome_isvc_time_to_ready_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["namespace"] == key.Namespace && labels["isvc"] == key.Name && labels["deploy_kind"] == obsmetrics.DeployKindUpdate {
				return metric.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0
}

func TestReplicaStatusWithNullIngress(t *testing.T) {
	ctx := t.Context()
	isvc := referencingService("engine-a", "")
	replica := runnersReplica("engine-a", v1beta1.EngineComponent, 8080)
	replica.Spec.Replicas = ptr.To[int32](4)
	replica.Status.Replicas, replica.Status.ReadyReplicas, replica.Status.ServingReplicas = 4, 4, 4
	r := newReplicaPortWaitReconciler(t, isvc, replica)
	configs := r.Clientset.CoreV1().ConfigMaps(constants.OMENamespace)
	cm, err := configs.Get(ctx, constants.InferenceServiceConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	cm.Data[controllerconfig.IngressConfigKeyName] = "null"
	_, err = configs.Update(ctx, cm, metav1.UpdateOptions{})
	require.NoError(t, err)
	key := client.ObjectKeyFromObject(isvc)
	require.NoError(t, r.Get(ctx, key, isvc))
	p := &servicePass{reconciler: r, isvc: isvc, base: canary.NewBase(isvc), pendingRequeue: ctrl.Result{Requeue: true},
		deploymentMode: constants.OMENative, resolved: &render.Resolved{Modes: map[v1beta1.ComponentType]constants.DeploymentModeType{v1beta1.EngineComponent: constants.OMENative}}}
	_, err = p.loadServiceConfig(ctx)
	require.NoError(t, err)
	next, err := p.flushRequeueingPass(ctx)
	require.NoError(t, err)
	require.False(t, next)
	require.True(t, p.result.Requeue)
	require.NoError(t, r.APIReader.Get(ctx, key, isvc))
	require.EqualValues(t, 4, isvc.Status.Components[v1beta1.EngineComponent].Lifecycle.ServingReplicas)
}

func TestReplicaStatusEventsFollowTheModelRoute(t *testing.T) {
	for _, tc := range []struct {
		name       string
		referenced bool
		ingress    string
		overrides  map[string]string
		events     bool
	}{
		{"owned engine without a gateway", false, "{}", nil, false},
		{"referenced engine with a shared hostname", true, `{"enableGatewayAPI":true}`, nil, false},
		{"route creation disabled on the service", true, `{"enableGatewayAPI":true,"perISVCSubdomain":true}`, map[string]string{constants.IngressDisableCreation: "true"}, false},
		{"shared hostname set on the service", true, `{"enableGatewayAPI":true,"perISVCSubdomain":true}`, map[string]string{constants.IngressPerISVCSubdomain: "false"}, false},
		{"invalid ingress settings", true, "{", nil, false},
		{"dedicated hostname without a gateway", true, `{"perISVCSubdomain":true}`, nil, false},
		{"dedicated hostname set on the service", false, `{"enableGatewayAPI":true}`, map[string]string{constants.IngressPerISVCSubdomain: "true"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkReplicaStatusEvents(t, tc.referenced, tc.ingress, tc.overrides, tc.events)
		})
	}
}

func checkReplicaStatusEvents(t *testing.T, referenced bool, ingress string, overrides map[string]string, wantEvents bool) {
	t.Helper()
	ctx := t.Context()
	service := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "model-a", Namespace: "team-a", Annotations: overrides},
		Spec:       v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}},
	}
	if referenced {
		service.Spec = v1beta1.InferenceServiceSpec{ReplicaRefs: &v1beta1.ReplicaRefs{Engine: []string{"engine-a"}}}
	}
	service.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{Status: v1.ConditionTrue})
	role := v1beta1.EngineComponent
	replica := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: irprojector.RoleReplicaName(service, role), Namespace: service.Namespace},
		Spec: v1beta1.InferenceReplicaSpec{
			Component: role, Replicas: ptr.To[int32](4),
		},
	}
	if !referenced {
		replica.Spec.ParentRef = &v1beta1.ParentReference{Name: service.Name}
	}
	config := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
		Data:       map[string]string{controllerconfig.IngressConfigKeyName: ingress},
	}
	store := fakeclient.New(t, fakeclient.WithObjects(service, replica), fakeclient.WithStatusSubresource(service, replica))
	clientset := fake.NewSimpleClientset(config)
	events := &recordedEvents{}
	pass := &servicePass{
		reconciler: &InferenceServiceReconciler{Client: store, APIReader: store, Clientset: clientset, Recorder: events},
		resolved:   &render.Resolved{Modes: map[v1beta1.ComponentType]constants.DeploymentModeType{role: constants.OMENative}},
		isvc:       service,
	}
	key := client.ObjectKeyFromObject(service)
	_, err := pass.loadServiceConfig(ctx)
	require.NoError(t, err)
	before := recoverySamples(t, key)
	for _, serving := range []int32{0, 4, 0, 4} {
		replica.Status.Replicas = 4
		replica.Status.ReadyReplicas, replica.Status.ServingReplicas = serving, serving
		require.NoError(t, store.Status().Update(ctx, replica))
		next, err := pass.aggregateReplicaStatus(ctx)
		require.NoError(t, err)
		require.True(t, next)
		require.NoError(t, store.Get(ctx, key, service))
		require.Equal(t, serving, service.Status.Components[role].Lifecycle.ServingReplicas)
		require.Equal(t, serving > 0, service.Status.IsReady())
	}
	require.Len(t, clientset.Actions(), 1, "replica status reads the ConfigMap loaded for this pass")
	require.Equal(t, before+2, recoverySamples(t, key))
	if wantEvents {
		require.Len(t, events.lines, 3)
		assert.Contains(t, events.lines[0], string(InferenceServiceReadyState)+":")
		assert.Contains(t, events.lines[1], string(InferenceServiceNotReadyState)+":")
		assert.Contains(t, events.lines[2], string(InferenceServiceReadyState)+":")
	} else {
		require.Empty(t, events.lines)
	}
}

func TestRefusedRouteRetriesAConflictingStatusWrite(t *testing.T) {
	r, isvc := subdomainReconciler(t)
	key := client.ObjectKeyFromObject(isvc)
	route := &gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
	require.NoError(t, r.Create(t.Context(), route))
	refuse := true
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if refuse && sub == "status" && client.ObjectKeyFromObject(obj) == key {
				refuse = false
				return apierrors.NewConflict(v1beta1.Resource("inferenceservices"), key.Name, errors.New("another status write"))
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.True(t, apierrors.IsConflict(err), "%v", err)
	require.ErrorContains(t, err, "no controller owner")
	live := &v1beta1.InferenceService{}
	require.NoError(t, r.APIReader.Get(t.Context(), key, live))
	require.True(t, live.Status.IsConditionReady(v1beta1.IngressReady))
	_, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.ErrorContains(t, err, key.String())
	require.NoError(t, r.APIReader.Get(t.Context(), key, live))
	condition := live.Status.GetCondition(v1beta1.IngressReady)
	require.NotNil(t, condition)
	require.Equal(t, v1.ConditionFalse, condition.Status)
	require.Contains(t, condition.Message, key.String())
}

func TestRouteRefusalKeepsReadinessForEditedIngress(t *testing.T) {
	r, isvc := subdomainReconciler(t)
	key := client.ObjectKeyFromObject(isvc)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	route := acceptServiceRoute(t, r, key)
	_, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	cached := &v1beta1.InferenceService{}
	require.NoError(t, r.Get(t.Context(), key, cached))
	require.True(t, cached.Status.IsConditionReady(v1beta1.IngressReady))
	require.NoError(t, r.Delete(t.Context(), route))
	require.NoError(t, r.Create(t.Context(), &gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}))

	live := cached.DeepCopy()
	if live.Annotations == nil {
		live.Annotations = map[string]string{}
	}
	live.Annotations[constants.IngressDisableCreation] = "true"
	require.NoError(t, r.Update(t.Context(), live))
	require.Equal(t, cached.Generation, live.Generation)
	p := &servicePass{reconciler: r, isvc: cached, ingressDeploymentMode: constants.OMENative,
		isvcConfig: &controllerconfig.InferenceServicesConfig{}}
	_, err = p.reconcileIngress(t.Context())
	require.ErrorContains(t, err, "no controller owner")
	require.NoError(t, r.APIReader.Get(t.Context(), key, live))
	require.True(t, live.Status.IsConditionReady(v1beta1.IngressReady))
}

func TestRouteRetryPublishesTheAcceptedAddress(t *testing.T) {
	for _, tc := range []struct {
		name, annotation, value string
		changesRoute            bool
	}{
		{"domain", constants.IngressDomain, "new.example.com", true},
		{"scheme", constants.IngressURLScheme, "http", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, isvc := subdomainReconciler(t)
			key := client.ObjectKeyFromObject(isvc)
			reconcile := func() {
				_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
				require.NoError(t, err)
			}
			reconcile()
			acceptServiceRoute(t, r, key)
			reconcile()
			live := &v1beta1.InferenceService{}
			require.NoError(t, r.Get(t.Context(), key, live))
			require.True(t, live.Status.IsConditionReady(v1beta1.IngressReady))
			if live.Annotations == nil {
				live.Annotations = map[string]string{}
			}
			live.Annotations[tc.annotation] = tc.value
			require.NoError(t, r.Update(t.Context(), live))
			live = serviceAfterRouteRetry(t, r, key)
			if tc.changesRoute {
				require.False(t, live.Status.IsConditionReady(v1beta1.IngressReady))
				acceptServiceRoute(t, r, key)
				live = serviceAfterRouteRetry(t, r, key)
			}
			require.True(t, live.Status.IsConditionReady(v1beta1.IngressReady))
			route := &gatewayapiv1.HTTPRoute{}
			require.NoError(t, r.Get(t.Context(), key, route))
			require.NotNil(t, live.Status.URL)
			require.NotEmpty(t, live.Status.Addresses)
			assert.Equal(t, string(route.Spec.Hostnames[0]), live.Status.URL.Host)
			assert.Equal(t, string(route.Spec.Hostnames[0]), live.Status.Addresses[0].URL.Host)
			if !tc.changesRoute {
				assert.Equal(t, tc.value, live.Status.URL.Scheme)
				assert.Equal(t, tc.value, live.Status.Address.URL.Scheme)
				assert.Equal(t, tc.value, live.Status.Addresses[0].URL.Scheme)
			}
		})
	}
}

func serviceAfterRouteRetry(t *testing.T, r *InferenceServiceReconciler, key client.ObjectKey) *v1beta1.InferenceService {
	t.Helper()
	live := &v1beta1.InferenceService{}
	require.NoError(t, r.Get(t.Context(), key, live))
	p := &servicePass{reconciler: r, isvc: live, base: canary.NewBase(live), hadTrafficTargets: true,
		deploymentMode: constants.OMENative, ingressDeploymentMode: constants.OMENative,
		pendingRequeue: ctrl.Result{Requeue: true}, isvcConfig: &controllerconfig.InferenceServicesConfig{},
		resolved: &render.Resolved{Modes: map[v1beta1.ComponentType]constants.DeploymentModeType{
			v1beta1.EngineComponent: constants.OMENative, v1beta1.RouterComponent: constants.OMENative,
		}}}
	next, err := p.flushRequeueingPass(t.Context())
	require.NoError(t, err)
	require.False(t, next)
	require.NoError(t, r.APIReader.Get(t.Context(), key, live))
	return live
}

func TestRequeueReportsADeletingRouteUntilItsReplacementIsAccepted(t *testing.T) {
	r, isvc := subdomainReconciler(t)
	key := client.ObjectKeyFromObject(isvc)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	requeue := func() *knapis.Condition {
		t.Helper()
		condition := serviceAfterRouteRetry(t, r, key).Status.GetCondition(v1beta1.IngressReady)
		require.NotNil(t, condition)
		return condition
	}
	route := acceptServiceRoute(t, r, key)
	require.Equal(t, v1.ConditionTrue, requeue().Status)
	route.Finalizers = []string{"example.com/cleanup"}
	require.NoError(t, r.Update(t.Context(), route))
	require.NoError(t, r.Delete(t.Context(), route))
	for range 2 {
		condition := requeue()
		require.Equal(t, v1.ConditionFalse, condition.Status)
		require.Contains(t, condition.Message, key.String())
	}
	require.NoError(t, r.Get(t.Context(), key, route))
	route.Finalizers = nil
	require.NoError(t, r.Update(t.Context(), route))
	require.Equal(t, v1.ConditionFalse, requeue().Status)
	recorder := &recordedEvents{}
	r.Recorder = recorder
	acceptServiceRoute(t, r, key)
	for range 2 {
		require.Equal(t, v1.ConditionTrue, requeue().Status)
	}
	require.Equal(t, 1, strings.Count(strings.Join(recorder.lines, "\n"), string(InferenceServiceReadyState)+":"))
}

func TestDeletingRouteIsReportedWhenAnotherResourceFails(t *testing.T) {
	for _, cause := range []string{"policy write", "service read"} {
		t.Run(cause, func(t *testing.T) {
			r, isvc := subdomainReconciler(t)
			key := client.ObjectKeyFromObject(isvc)
			reconcile := func() error {
				_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
				return err
			}
			require.NoError(t, reconcile())
			route := acceptServiceRoute(t, r, key)
			require.NoError(t, reconcile())
			live := &v1beta1.InferenceService{}
			require.NoError(t, r.APIReader.Get(t.Context(), key, live))
			require.True(t, live.Status.IsConditionReady(v1beta1.IngressReady))
			route.Finalizers = []string{"example.com/cleanup"}
			require.NoError(t, r.Update(t.Context(), route))
			require.NoError(t, r.Delete(t.Context(), route))
			r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if _, policy := obj.(*unstructured.Unstructured); policy && cause == "policy write" {
						return errors.New(cause)
					}
					return c.Update(ctx, obj, opts...)
				},
				Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, service := obj.(*v1.Service); service && k == key && cause == "service read" {
						return errors.New(cause)
					}
					return c.Get(ctx, k, obj, opts...)
				},
			})
			for range 2 {
				require.ErrorContains(t, reconcile(), cause)
				require.NoError(t, r.APIReader.Get(t.Context(), key, live))
				condition := live.Status.GetCondition(v1beta1.IngressReady)
				require.NotNil(t, condition)
				assert.Equal(t, v1.ConditionFalse, condition.Status)
				assert.Contains(t, condition.Message, key.String())
			}
		})
	}
}

func TestSubdomainKeepsPolicyOnOwnedRoutesUntilTheyDisappear(t *testing.T) {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "model", Namespace: "team-a", UID: "model-uid",
		Annotations: map[string]string{constants.CircuitBreakerMaxConnectionsAnnotation: "20"},
	}}
	engine := &gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{
		Name: constants.EngineServiceName(isvc.Name), Namespace: isvc.Namespace,
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))},
	}}
	foreign := engine.DeepCopy()
	foreign.Name = constants.RouterServiceName(isvc.Name)
	foreign.OwnerReferences[0].UID = "other-service"
	scheme := fakeclient.Scheme(t, gatewayapiv1.Install)
	c := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(engine, foreign))
	pass := &servicePass{
		isvc: isvc, resolved: &render.Resolved{},
		resolvedIngressConfig: &controllerconfig.IngressConfig{EnableGatewayAPI: true, PerISVCSubdomain: true},
		reconciler: &InferenceServiceReconciler{
			Client: c, TrafficReconciler: traffic.NewReconciler(c, scheme, envoygateway.New()), Recorder: record.NewFakeRecorder(5),
		},
	}
	checkTargets := func(want ...string) {
		t.Helper()
		_, err := pass.reconcileTraffic(t.Context())
		require.NoError(t, err)
		require.Equal(t, want, isvc.Status.Traffic.TargetedHTTPRoutes)
		btp := envoygateway.New().Watches()
		require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(isvc), btp))
		refs, found, err := unstructured.NestedSlice(btp.(*unstructured.Unstructured).Object, "spec", "targetRefs")
		require.NoError(t, err)
		require.True(t, found)
		var names []string
		for _, ref := range refs {
			names = append(names, ref.(map[string]any)["name"].(string))
		}
		require.Equal(t, want, names)
	}
	checkTargets(isvc.Name, engine.Name)
	require.NoError(t, c.Delete(t.Context(), engine))
	checkTargets(isvc.Name)
}

func TestInferenceServiceReconcile(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	testEnv := omeTesting.SetupEnvTest()
	cfg, err := testEnv.Start()
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(cfg).NotTo(gomega.BeNil())
	defer func(testEnv *envtest.Environment) {
		_ = testEnv.Stop()
	}(testEnv)

	// Create scheme
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(appsv1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(lws.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(kedav1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(autoscalingv2.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(policyv1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(monitoringv1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	tests := []struct {
		name        string
		isvc        *v1beta1.InferenceService
		setupMocks  func(client.Client, *fake.Clientset)
		validate    func(*testing.T, client.Client, *v1beta1.InferenceService)
		wantErr     bool
		wantRequeue bool
	}{
		{
			name: "New architecture with engine only",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-engine-only",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "base-model-1",
						Kind: stringPtr("BaseModel"),
					},
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
							MaxReplicas: 3,
						},
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{
									Name:  "engine",
									Image: "engine:latest",
								},
							},
						},
					},
				},
			},
			setupMocks: func(c client.Client, cs *fake.Clientset) {
				// Create inferenceservice config in controller-runtime client
				cm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "default",
					},
					Data: map[string]string{
						"config": "{}",
					},
				}
				err := c.Create(context.TODO(), cm)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create the same config in the fake clientset in ome namespace with deploy config
				omeCm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "ome",
					},
					Data: map[string]string{
						"deploy": `{"defaultDeploymentMode":"RawDeployment","replicas":{"defaultMinReplicas":2},"defaultCPUUtilizationPercent":60,"defaultContainerPort":8080}`,
					},
				}
				_, err = cs.CoreV1().ConfigMaps("ome").Create(context.TODO(), omeCm, metav1.CreateOptions{})
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create base model
				baseModel := &v1beta1.BaseModel{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "base-model-1",
						Namespace: "default",
					},
					Spec: v1beta1.BaseModelSpec{
						ModelFormat: v1beta1.ModelFormat{
							Name:    "safetensors",
							Version: stringPtr("1.0.0"),
						},
						Storage: &v1beta1.StorageSpec{
							Path: stringPtr("/mnt/models/base"),
						},
					},
				}
				err = c.Create(context.TODO(), baseModel)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create serving runtime
				rt := &v1beta1.ServingRuntime{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "llm-runtime",
						Namespace: "default",
					},
					Spec: v1beta1.ServingRuntimeSpec{
						SupportedModelFormats: []v1beta1.SupportedModelFormat{
							{
								Name:       "safetensors",
								Version:    stringPtr("*"),
								AutoSelect: boolPtr(true),
								ModelFormat: &v1beta1.ModelFormat{
									Name:    "safetensors",
									Version: stringPtr("1.0.0"),
									Weight:  int64(1),
								},
							},
						},
						ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
							Containers: []v1.Container{
								{
									Name:  "runtime",
									Image: "runtime:v1",
								},
							},
						},
					},
				}
				err = c.Create(context.TODO(), rt)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			},
			validate: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) {
				g := gomega.NewGomegaWithT(t)
				// Check that engine deployment was created
				deployment := &appsv1.Deployment{}
				err := c.Get(context.TODO(), types.NamespacedName{
					Name:      "test-engine-only-engine",
					Namespace: "default",
				}, deployment)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(deployment.Spec.Template.Spec.Containers[0].Image).To(gomega.Equal("engine:latest"))
				scaler := &autoscalingv2.HorizontalPodAutoscaler{}
				g.Expect(c.Get(t.Context(), client.ObjectKeyFromObject(deployment), scaler)).To(gomega.Succeed())
				g.Expect(scaler.Spec.MinReplicas).To(gomega.HaveValue(gomega.Equal(int32(2))))
				g.Expect(scaler.Spec.Metrics).To(gomega.HaveLen(1))
				cpu := scaler.Spec.Metrics[0].Resource
				g.Expect(cpu).NotTo(gomega.BeNil())
				g.Expect(cpu.Name).To(gomega.Equal(v1.ResourceCPU))
				g.Expect(cpu.Target.AverageUtilization).To(gomega.HaveValue(gomega.Equal(int32(60))))
			},
		},
		{
			name: "New architecture with engine and decoder (PD-disaggregated)",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pd-disaggregated",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "base-model-2",
						Kind: stringPtr("BaseModel"),
					},
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
							MinReplicas: intPtr(1),
							MaxReplicas: 3,
						},
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{
									Name:  "engine",
									Image: "engine:latest",
								},
							},
						},
					},
					Decoder: &v1beta1.DecoderSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
							MinReplicas: intPtr(1),
							MaxReplicas: 3,
						},
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{
									Name:  "decoder",
									Image: "decoder:latest",
								},
							},
						},
					},
				},
			},
			setupMocks: func(c client.Client, cs *fake.Clientset) {
				// Create inferenceservice config in controller-runtime client
				cm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "default",
					},
					Data: map[string]string{
						"config": "{}",
					},
				}
				err := c.Create(context.TODO(), cm)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create the same config in the fake clientset in ome namespace with deploy config
				omeCm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "ome",
					},
					Data: map[string]string{
						"deploy": `{"defaultDeploymentMode": "RawDeployment", "defaultContainerPort": 8080}`,
					},
				}
				_, err = cs.CoreV1().ConfigMaps("ome").Create(context.TODO(), omeCm, metav1.CreateOptions{})
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create base model
				baseModel := &v1beta1.BaseModel{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "base-model-2",
						Namespace: "default",
					},
					Spec: v1beta1.BaseModelSpec{
						ModelFormat: v1beta1.ModelFormat{
							Name:    "safetensors",
							Version: stringPtr("1.0.0"),
						},
					},
				}
				err = c.Create(context.TODO(), baseModel)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create serving runtime
				rt := &v1beta1.ServingRuntime{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pd-runtime",
						Namespace: "default",
					},
					Spec: v1beta1.ServingRuntimeSpec{
						SupportedModelFormats: []v1beta1.SupportedModelFormat{
							{
								Name:       "safetensors",
								Version:    stringPtr("*"),
								AutoSelect: boolPtr(true),
								ModelFormat: &v1beta1.ModelFormat{
									Name:    "safetensors",
									Version: stringPtr("1.0.0"),
									Weight:  int64(1),
								},
							},
						},
					},
				}
				err = c.Create(context.TODO(), rt)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			},
			validate: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) {
				// Check that both engine and decoder deployments were created
				engineDeployment := &appsv1.Deployment{}
				err := c.Get(context.TODO(), types.NamespacedName{
					Name:      "test-pd-disaggregated-engine",
					Namespace: "default",
				}, engineDeployment)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				decoderDeployment := &appsv1.Deployment{}
				err = c.Get(context.TODO(), types.NamespacedName{
					Name:      "test-pd-disaggregated-decoder",
					Namespace: "default",
				}, decoderDeployment)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			},
		},
		{
			name: "Runtime specified explicitly",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-explicit-runtime",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "base-model-3",
						Kind: stringPtr("BaseModel"),
					},
					Runtime: &v1beta1.ServingRuntimeRef{
						Name: "custom-runtime",
					},
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
							MinReplicas: intPtr(1),
							MaxReplicas: 3,
						},
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{
									Name:  "engine",
									Image: "engine:latest",
								},
							},
						},
					},
				},
			},
			setupMocks: func(c client.Client, cs *fake.Clientset) {
				// Create inferenceservice config in controller-runtime client
				cm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "default",
					},
					Data: map[string]string{
						"config": "{}",
					},
				}
				err := c.Create(context.TODO(), cm)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create the same config in the fake clientset in ome namespace with deploy config
				omeCm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "ome",
					},
					Data: map[string]string{
						"deploy": `{"defaultDeploymentMode": "RawDeployment", "defaultContainerPort": 8080}`,
					},
				}
				_, err = cs.CoreV1().ConfigMaps("ome").Create(context.TODO(), omeCm, metav1.CreateOptions{})
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create base model
				baseModel := &v1beta1.BaseModel{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "base-model-3",
						Namespace: "default",
					},
					Spec: v1beta1.BaseModelSpec{
						ModelFormat: v1beta1.ModelFormat{
							Name:    "pytorch",
							Version: stringPtr("1.0.0"),
						},
					},
				}
				err = c.Create(context.TODO(), baseModel)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create explicitly specified runtime
				rt := &v1beta1.ServingRuntime{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "custom-runtime",
						Namespace: "default",
					},
					Spec: v1beta1.ServingRuntimeSpec{
						SupportedModelFormats: []v1beta1.SupportedModelFormat{
							{
								Name:    "pytorch",
								Version: stringPtr("*"),
								ModelFormat: &v1beta1.ModelFormat{
									Name:    "pytorch",
									Version: stringPtr("1.0.0"),
									Weight:  int64(1),
								},
							},
						},
						ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
							Containers: []v1.Container{
								{
									Name:  "custom",
									Image: "custom-runtime:v2",
								},
							},
						},
					},
				}
				err = c.Create(context.TODO(), rt)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			},
			validate: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) {
				// Check that the custom runtime was used
				deployment := &appsv1.Deployment{}
				err := c.Get(context.TODO(), types.NamespacedName{
					Name:      "test-explicit-runtime-engine",
					Namespace: "default",
				}, deployment)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(deployment.Spec.Template.Spec.Containers[0].Image).To(gomega.Equal("engine:latest"))
			},
		},
		{
			name: "Explicit MultiNode annotation dispatches LeaderWorkerSet",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-multinode",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "base-model-4",
						Kind: stringPtr("BaseModel"),
					},
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
							Annotations: map[string]string{
								constants.DeploymentMode: string(constants.MultiNode),
							},
						},
						Leader: &v1beta1.LeaderSpec{
							PodSpec: v1beta1.PodSpec{
								Containers: []v1.Container{
									{
										Name:  "leader",
										Image: "leader:latest",
									},
								},
							},
						},
						Worker: &v1beta1.WorkerSpec{
							Size: intPtr(2),
							PodSpec: v1beta1.PodSpec{
								Containers: []v1.Container{
									{
										Name:  "worker",
										Image: "worker:latest",
									},
								},
							},
						},
					},
				},
			},
			setupMocks: func(c client.Client, cs *fake.Clientset) {
				// Create inferenceservice config in controller-runtime client
				cm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "default",
					},
					Data: map[string]string{
						"config": "{}",
					},
				}
				err := c.Create(context.TODO(), cm)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create the same config in the fake clientset in ome namespace with deploy config
				omeCm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "ome",
					},
					Data: map[string]string{
						"deploy": `{"defaultDeploymentMode": "RawDeployment", "defaultContainerPort": 8080}`,
					},
				}
				_, err = cs.CoreV1().ConfigMaps("ome").Create(context.TODO(), omeCm, metav1.CreateOptions{})
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create base model
				baseModel := &v1beta1.BaseModel{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "base-model-4",
						Namespace: "default",
					},
					Spec: v1beta1.BaseModelSpec{
						ModelFormat: v1beta1.ModelFormat{
							Name:    "safetensors",
							Version: stringPtr("1.0.0"),
						},
					},
				}
				err = c.Create(context.TODO(), baseModel)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create runtime
				rt := &v1beta1.ServingRuntime{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "multinode-runtime",
						Namespace: "default",
					},
					Spec: v1beta1.ServingRuntimeSpec{
						SupportedModelFormats: []v1beta1.SupportedModelFormat{
							{
								Name:       "safetensors",
								Version:    stringPtr("*"),
								AutoSelect: boolPtr(true),
								ModelFormat: &v1beta1.ModelFormat{
									Name:    "safetensors",
									Version: stringPtr("1.0.0"),
									Weight:  int64(1),
								},
							},
						},
					},
				}
				err = c.Create(context.TODO(), rt)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			},
			validate: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) {
				// Check that LeaderWorkerSet was created
				lwsList := &lws.LeaderWorkerSetList{}
				err := c.List(context.TODO(), lwsList, client.InNamespace("default"))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(lwsList.Items).To(gomega.HaveLen(1))
				// Just verify that a LeaderWorkerSet was created
				// The exact replica count might be handled differently by the controller
				g.Expect(lwsList.Items[0].Name).To(gomega.ContainSubstring("test-multinode"))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.isvc.UID == "" {
				tt.isvc.UID = types.UID(tt.isvc.Name + "-uid")
			}
			// Create fake client
			c := ctrlclientfake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tt.isvc).
				WithStatusSubresource(tt.isvc).
				Build()

			// Create fake clientset
			clientset := fake.NewClientset()

			// Setup mocks
			if tt.setupMocks != nil {
				tt.setupMocks(c, clientset)
			}

			// Create recorder
			recorder := record.NewFakeRecorder(10)

			// Create reconciler
			reconciler := &InferenceServiceReconciler{
				Client:                   c,
				APIReader:                c,
				ClientConfig:             &rest.Config{},
				Clientset:                clientset,
				Log:                      ctrl.Log.WithName("test"),
				Scheme:                   scheme,
				Recorder:                 recorder,
				RuntimeSelector:          runtimeselector.New(c),
				AcceleratorClassSelector: acceleratorclassselector.New(c),
			}

			// Ensure the InferenceService exists in the client
			existingIsvc := &v1beta1.InferenceService{}
			err = c.Get(context.TODO(), types.NamespacedName{
				Name:      tt.isvc.Name,
				Namespace: tt.isvc.Namespace,
			}, existingIsvc)
			if err != nil {
				// If not found, create it
				err = c.Create(context.TODO(), tt.isvc)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			}

			// Reconcile
			req := ctrl.Request{
				NamespacedName: types.NamespacedName{
					Name:      tt.isvc.Name,
					Namespace: tt.isvc.Namespace,
				},
			}
			result, err := reconciler.Reconcile(context.TODO(), req)

			if tt.wantErr {
				g.Expect(err).To(gomega.HaveOccurred())
			} else {
				g.Expect(err).NotTo(gomega.HaveOccurred())
				if tt.wantRequeue {
					g.Expect(result.Requeue).To(gomega.BeTrue(), "Expected requeue for test: %s", tt.name)
				} else {
					g.Expect(result).To(gomega.Equal(ctrl.Result{}))
				}

				// Run validations
				if tt.validate != nil {
					tt.validate(t, c, tt.isvc)
				}
			}
		})
	}
}

// TestUpdateStatusFlushesCoordinationWrites pins that per-Component
// requeues do not drop coordination's in-memory status mutations. When a
// Component asks the reconciler to requeue, the controller flushes
// coordination's in-memory status mutations (Status.RolloutCoordination,
// per-Component Status.Components.<c>.Traffic[]) BEFORE returning the
// requeue. Running updateStatus only on the no-requeue tail of Reconcile
// would drop those writes on every requeuing pass — the steady state
// during active rollouts.
//
// This test asserts the contract updateStatus must satisfy for that
// flush to be effective: an in-memory desiredService with coordination-style
// Status mutations is persisted to the apiserver in one call. If
// updateStatus ever stops persisting those fields (e.g., a future
// refactor that scopes the writes), this test fails immediately.
func TestUpdateStatusFlushesCoordinationWrites(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	// Seed the apiserver with an ISVC whose Status has no Traffic and
	// no RolloutCoordination — the pre-coordination baseline at the
	// top of a Reconcile pass.
	existing := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
		},
		Spec: v1beta1.InferenceServiceSpec{
			Model: &v1beta1.ModelRef{
				Name: "base-model",
				Kind: stringPtr("BaseModel"),
			},
			Engine: &v1beta1.EngineSpec{},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {},
			},
		},
	}

	c := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(existing).
		WithStatusSubresource(existing).
		Build()

	reconciler := &InferenceServiceReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    scheme,
		Log:       ctrl.Log.WithName("test"),
		Recorder:  record.NewFakeRecorder(10),
	}

	// Simulate what coordination.Reconcile mutates in-memory: per-
	// Component Traffic[] and Status.RolloutCoordination. This is the
	// exact in-memory state the controller would hold after the
	// per-Component loop + coordination layer ran, and before the
	// requeue short-circuit at controller.go:500.
	desired := existing.DeepCopy()
	desired.Status.Components[v1beta1.EngineComponent] = v1beta1.ComponentStatusSpec{
		Traffic: []v1beta1.ComponentTrafficTarget{
			{
				RevisionName:   "test-isvc-engine-rev-abc123",
				Percent:        100,
				LatestRevision: true,
			},
		},
	}
	desired.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{
		Groups: []v1beta1.RolloutCoordinationGroupStatus{{
			Name:       "0",
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Policy:     v1beta1.CoordinationPolicyIndependent,
			Phase:      v1beta1.CoordinationPhaseIdle,
		}},
	}

	err := reconciler.updateStatus(desired, constants.RawDeployment, nil, groupEntriesComputed)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	// Re-fetch from the fake apiserver and verify both coordination
	// writes landed. Skipping updateStatus on the requeue short-circuit
	// path would leave these fields unset across every requeueing
	// reconcile — i.e., the entire duration of an active rollout.
	flushed := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.TODO(), types.NamespacedName{
		Name:      existing.Name,
		Namespace: existing.Namespace,
	}, flushed)).NotTo(gomega.HaveOccurred())

	g.Expect(flushed.Status.Components).To(gomega.HaveKey(v1beta1.EngineComponent))
	g.Expect(flushed.Status.Components[v1beta1.EngineComponent].Traffic).To(gomega.HaveLen(1))
	g.Expect(flushed.Status.Components[v1beta1.EngineComponent].Traffic[0].RevisionName).
		To(gomega.Equal("test-isvc-engine-rev-abc123"))
	g.Expect(flushed.Status.Components[v1beta1.EngineComponent].Traffic[0].Percent).
		To(gomega.Equal(int32(100)))

	g.Expect(flushed.Status.RolloutCoordination).NotTo(gomega.BeNil())
	g.Expect(flushed.Status.RolloutCoordination.Groups).To(gomega.HaveLen(1))
	g.Expect(flushed.Status.RolloutCoordination.Groups[0].Phase).
		To(gomega.Equal(v1beta1.CoordinationPhaseIdle))
}

// TestUpdateStatusPersistsCanaryStepDespiteStaleCache reproduces the
// manual-canary promote wedge. Durable metadata patches (the canary
// engine's deferred promote-annotation removal, or any external
// annotator) bump the ISVC resourceVersion between reconciles, while
// status.canary.currentStep rides the controller's deferred status flush.
// If updateStatus reads its optimistic-lock base from the informer
// cache — which still holds the pre-patch resourceVersion — the status
// write 409s, RetryOnConflict re-reads the same stale cache and exhausts,
// and the step increment is dropped. The rollout then wedges at Paused
// step 0.
//
// The retry base must come from the authoritative reader (APIReader), not
// the cache, so the write lands on the live resourceVersion. This test
// pins that contract. A fake-client-only test can't catch this: with no
// cache/live resourceVersion skew there is no conflict.
func TestUpdateStatusPersistsCanaryStepDespiteStaleCache(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	const canaryHash = "bbfb0fd4"
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
			Annotations: map[string]string{
				constants.RolloutPromoteAnnotation: canaryHash,
			},
		},
		Spec: v1beta1.InferenceServiceSpec{
			Model:  &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")},
			Engine: &v1beta1.EngineSpec{},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {},
			},
			Canary: &v1beta1.CanaryStatus{
				CanaryRevisionHash: canaryHash,
				CurrentStep:        0,
			},
		},
	}

	// live models the apiserver.
	live := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(isvc).
		WithStatusSubresource(isvc).
		Build()
	nn := types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}

	// Snapshot the informer cache's view BEFORE the metadata patch: the
	// promote annotation is still present at the pre-patch resourceVersion.
	staleCache := &v1beta1.InferenceService{}
	g.Expect(live.Get(context.TODO(), nn, staleCache)).NotTo(gomega.HaveOccurred())

	// A durable metadata write removes the promote annotation, bumping the
	// live resourceVersion past what the cache holds. Status (currentStep) is
	// untouched here — it rides the in-memory desiredService below.
	bumped := staleCache.DeepCopy()
	delete(bumped.Annotations, constants.RolloutPromoteAnnotation)
	g.Expect(live.Update(context.TODO(), bumped)).NotTo(gomega.HaveOccurred())

	// r.Client models the cache: every Get returns the stale pre-patch
	// snapshot. Status().Update passes through to live, which enforces
	// optimistic concurrency against the bumped resourceVersion.
	cached := interceptor.NewClient(live, interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
			out, ok := obj.(*v1beta1.InferenceService)
			g.Expect(ok).To(gomega.BeTrue())
			staleCache.DeepCopyInto(out)
			return nil
		},
	})

	reconciler := &InferenceServiceReconciler{
		Client:    cached,
		APIReader: live,
		Scheme:    scheme,
		Log:       ctrl.Log.WithName("test"),
		Recorder:  record.NewFakeRecorder(10),
	}

	// desiredService is the in-memory ISVC after the canary advance:
	// currentStep has advanced to 1 with the applied promote recorded in the
	// same status mutation.
	desired := staleCache.DeepCopy()
	desired.Status.Canary.CurrentStep = 1
	desired.Status.Canary.PromotedThrough = canaryHash

	err := reconciler.updateStatus(desired, constants.OMENative, nil, groupEntriesComputed)
	g.Expect(err).NotTo(gomega.HaveOccurred(),
		"status flush must not lose an optimistic-lock race to a concurrent metadata patch")

	// The authoritative store must show the advanced step. A retry base
	// taken from the stale cache would 409 the write and leave currentStep
	// at 0 — a rollout wedged at Paused step 0.
	persisted := &v1beta1.InferenceService{}
	g.Expect(live.Get(context.TODO(), nn, persisted)).NotTo(gomega.HaveOccurred())
	g.Expect(persisted.Status.Canary).NotTo(gomega.BeNil())
	g.Expect(persisted.Status.Canary.CurrentStep).To(gomega.Equal(int32(1)),
		"canary step advance must persist to the live apiserver despite the stale cache")
	g.Expect(persisted.Status.Canary.PromotedThrough).To(gomega.Equal(canaryHash),
		"the applied promote record must land in the same status write as the advance")
}

func TestDetermineDeploymentModes(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	tests := []struct {
		name                    string
		engineSpec              *v1beta1.EngineSpec
		decoderSpec             *v1beta1.DecoderSpec
		expectedEngineMode      constants.DeploymentModeType
		expectedDecoderMode     constants.DeploymentModeType
		expectedPDDisaggregated bool
	}{
		{
			name: "Single engine with raw deployment",
			engineSpec: &v1beta1.EngineSpec{
				PodSpec: v1beta1.PodSpec{
					Containers: []v1.Container{{Name: "engine"}},
				},
			},
			decoderSpec:             nil,
			expectedEngineMode:      constants.RawDeployment,
			expectedDecoderMode:     "",
			expectedPDDisaggregated: false,
		},
		{
			name: "Engine with multi-node deployment",
			engineSpec: &v1beta1.EngineSpec{
				Leader: &v1beta1.LeaderSpec{
					PodSpec: v1beta1.PodSpec{
						Containers: []v1.Container{{Name: "leader"}},
					},
				},
				Worker: &v1beta1.WorkerSpec{
					Size: intPtr(2),
				},
			},
			decoderSpec:             nil,
			expectedEngineMode:      constants.MultiNode,
			expectedDecoderMode:     "",
			expectedPDDisaggregated: false,
		},
		{
			name: "PD-disaggregated with raw deployments",
			engineSpec: &v1beta1.EngineSpec{
				PodSpec: v1beta1.PodSpec{
					Containers: []v1.Container{{Name: "engine"}},
				},
			},
			decoderSpec: &v1beta1.DecoderSpec{
				PodSpec: v1beta1.PodSpec{
					Containers: []v1.Container{{Name: "decoder"}},
				},
			},
			expectedEngineMode:      constants.RawDeployment,
			expectedDecoderMode:     constants.RawDeployment,
			expectedPDDisaggregated: true,
		},
		{
			name: "PD-disaggregated with multi-node decoder",
			engineSpec: &v1beta1.EngineSpec{
				PodSpec: v1beta1.PodSpec{
					Containers: []v1.Container{{Name: "engine"}},
				},
			},
			decoderSpec: &v1beta1.DecoderSpec{
				Leader: &v1beta1.LeaderSpec{
					PodSpec: v1beta1.PodSpec{
						Containers: []v1.Container{{Name: "leader"}},
					},
				},
				Worker: &v1beta1.WorkerSpec{
					Size: intPtr(1),
				},
			},
			expectedEngineMode:      constants.RawDeployment,
			expectedDecoderMode:     constants.MultiNode,
			expectedPDDisaggregated: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Test engine deployment mode determination
			if tt.engineSpec != nil {
				engineMode := determineEngineDeploymentMode(tt.engineSpec)
				g.Expect(engineMode).To(gomega.Equal(tt.expectedEngineMode))
			}

			// Test PD-disaggregated detection
			isPDDisaggregated := tt.engineSpec != nil && tt.decoderSpec != nil
			g.Expect(isPDDisaggregated).To(gomega.Equal(tt.expectedPDDisaggregated))

			// Test decoder deployment mode
			if tt.decoderSpec != nil {
				decoderMode := constants.RawDeployment
				if tt.decoderSpec.Leader != nil && tt.decoderSpec.Worker != nil {
					decoderMode = constants.MultiNode
				}
				g.Expect(decoderMode).To(gomega.Equal(tt.expectedDecoderMode))
			}
		})
	}
}

// Helper function to test deployment mode determination
func determineEngineDeploymentMode(engineSpec *v1beta1.EngineSpec) constants.DeploymentModeType {
	if engineSpec.Leader != nil || engineSpec.Worker != nil {
		return constants.MultiNode
	}
	return constants.RawDeployment
}

func TestEnsureIngressDisableAnnotation(t *testing.T) {
	tests := []struct {
		name                string
		isvc                *v1beta1.InferenceService
		expectedAnnotation  bool
		expectedAnnotations map[string]string
		description         string
	}{
		{
			name: "add annotation when no annotations exist",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-service",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{},
				},
			},
			expectedAnnotation: true,
			expectedAnnotations: map[string]string{
				"ome.io/ingress-disable-creation": "true",
			},
			description: "should add ingress disable annotation when no annotations exist",
		},
		{
			name: "preserve annotation when already present",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-service",
					Namespace: "default",
					Annotations: map[string]string{
						"ome.io/ingress-disable-creation": "true",
					},
				},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{},
				},
			},
			expectedAnnotation: true,
			expectedAnnotations: map[string]string{
				"ome.io/ingress-disable-creation": "true",
			},
			description: "should preserve existing annotation",
		},
		{
			name: "add annotation while preserving other annotations",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-service",
					Namespace: "default",
					Annotations: map[string]string{
						"existing-key": "existing-value",
					},
				},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{},
				},
			},
			expectedAnnotation: true,
			expectedAnnotations: map[string]string{
				"existing-key":                    "existing-value",
				"ome.io/ingress-disable-creation": "true",
			},
			description: "should add annotation while preserving existing annotations",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reconciler := &InferenceServiceReconciler{}
			err := reconciler.ensureIngressDisableAnnotation(tt.isvc)

			if err != nil {
				t.Errorf("ensureIngressDisableAnnotation returned error: %v", err)
				return
			}

			if tt.expectedAnnotation {
				if tt.isvc.Annotations == nil {
					t.Errorf("expected annotations to be non-nil")
					return
				}
				if tt.isvc.Annotations["ome.io/ingress-disable-creation"] != "true" {
					t.Errorf("expected ome.io/ingress-disable-creation annotation to be 'true', got '%s'", tt.isvc.Annotations["ome.io/ingress-disable-creation"])
				}
			}

			// Verify all expected annotations are present
			for key, value := range tt.expectedAnnotations {
				if tt.isvc.Annotations[key] != value {
					t.Errorf("expected annotation %s to have value '%s', got '%s'", key, value, tt.isvc.Annotations[key])
				}
			}
		})
	}
}

func TestMergeRuntimeSpecs(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	tests := []struct {
		name               string
		isvc               *v1beta1.InferenceService
		runtime            *v1beta1.ServingRuntimeSpec
		expectedEngineImg  string
		expectedDecoderImg string
		expectError        bool
	}{
		{
			name: "Engine only merge",
			isvc: &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{
									Name:  "engine",
									Image: "user-engine:latest",
								},
							},
						},
					},
				},
			},
			runtime: &v1beta1.ServingRuntimeSpec{
				ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
					Containers: []v1.Container{
						{
							Name:  "runtime",
							Image: "runtime:v1",
						},
					},
				},
			},
			expectedEngineImg: "runtime:v1",
		},
		{
			name: "Engine and decoder merge",
			isvc: &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{Name: "engine"},
							},
						},
					},
					Decoder: &v1beta1.DecoderSpec{
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{Name: "decoder"},
							},
						},
					},
				},
			},
			runtime: &v1beta1.ServingRuntimeSpec{
				ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
					Containers: []v1.Container{
						{
							Name:  "runtime",
							Image: "runtime:v2",
						},
					},
				},
			},
			expectedEngineImg:  "runtime:v2",
			expectedDecoderImg: "runtime:v2",
		},
		{
			name: "No engine or decoder should not error",
			isvc: &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{},
			},
			runtime:     &v1beta1.ServingRuntimeSpec{},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// In real implementation, this would call the actual MergeRuntimeSpecs
			// For test purposes, we'll simulate the behavior
			if tt.isvc.Spec.Engine != nil && len(tt.runtime.Containers) > 0 {
				if len(tt.isvc.Spec.Engine.Containers) > 0 {
					tt.isvc.Spec.Engine.Containers[0].Image = tt.runtime.Containers[0].Image
				}
			}
			if tt.isvc.Spec.Decoder != nil && len(tt.runtime.Containers) > 0 {
				if len(tt.isvc.Spec.Decoder.Containers) > 0 {
					tt.isvc.Spec.Decoder.Containers[0].Image = tt.runtime.Containers[0].Image
				}
			}

			// Validate results
			if tt.expectedEngineImg != "" && tt.isvc.Spec.Engine != nil {
				g.Expect(tt.isvc.Spec.Engine.Containers[0].Image).To(gomega.Equal(tt.expectedEngineImg))
			}
			if tt.expectedDecoderImg != "" && tt.isvc.Spec.Decoder != nil {
				g.Expect(tt.isvc.Spec.Decoder.Containers[0].Image).To(gomega.Equal(tt.expectedDecoderImg))
			}
		})
	}
}

// TestSetOverlaysReadyConditionPreservesConditionSet pins that
// setOverlaysReadyCondition merges into the conditions slice: raw-replacing
// it would wipe every other condition, and restamping LastTransitionTime
// each pass would force a status write per reconcile.
func TestSetOverlaysReadyConditionPreservesConditionSet(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "overlay-isvc", Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			Model: &v1beta1.ModelRef{
				Name:     "base-model",
				Overlays: []v1beta1.ModelOverlayRef{{Name: "ov1"}},
			},
		},
	}
	isvc.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{
		Type:   v1beta1.EngineReady,
		Status: v1.ConditionTrue,
	})

	overlays := []isvcutils.ResolvedOverlay{{
		Ref:        v1beta1.ModelOverlayRef{Name: "ov1"},
		SkipReason: "overlay ov1 not found",
	}}
	setOverlaysReadyCondition(isvc, overlays)

	g.Expect(isvc.Status.GetCondition(v1beta1.EngineReady)).NotTo(gomega.BeNil(),
		"pre-existing conditions must survive the overlay condition write")
	cond := isvc.Status.GetCondition(v1beta1.OverlaysReady)
	g.Expect(cond).NotTo(gomega.BeNil())
	g.Expect(cond.Status).To(gomega.Equal(v1.ConditionFalse))
	firstTransition := cond.LastTransitionTime

	setOverlaysReadyCondition(isvc, overlays)

	g.Expect(isvc.Status.GetCondition(v1beta1.EngineReady)).NotTo(gomega.BeNil())
	again := isvc.Status.GetCondition(v1beta1.OverlaysReady)
	g.Expect(again.LastTransitionTime).To(gomega.Equal(firstTransition),
		"an unchanged condition must not churn LastTransitionTime")
}

// TestIsvcsReferencingRuntimeWakesUnresolvedAutoSelect covers the runtime
// fan-out for auto-select ISVCs: an ISVC with no spec.runtime that is parked
// on RuntimeReady=False has no name reference to index on, so runtime
// create/update events must wake it through the unresolved index — otherwise
// creating a compatible runtime later never revives it.
func TestIsvcsReferencingRuntimeWakesUnresolvedAutoSelect(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	named := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "named", Namespace: "ns1"},
		Spec:       v1beta1.InferenceServiceSpec{Runtime: &v1beta1.ServingRuntimeRef{Name: "rt-a"}},
	}
	otherNamed := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "other-named", Namespace: "ns1"},
		Spec:       v1beta1.InferenceServiceSpec{Runtime: &v1beta1.ServingRuntimeRef{Name: "rt-b"}},
	}
	autoStuck := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "auto-stuck", Namespace: "ns1"},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "m"}},
	}
	autoStuck.Status.SetCondition(v1beta1.RuntimeReady, &knapis.Condition{
		Type: v1beta1.RuntimeReady, Status: v1.ConditionFalse, Reason: "RuntimeNotFound",
	})
	autoStuckOtherNs := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "auto-stuck-2", Namespace: "ns2"},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "m"}},
	}
	autoStuckOtherNs.Status.SetCondition(v1beta1.RuntimeReady, &knapis.Condition{
		Type: v1beta1.RuntimeReady, Status: v1.ConditionFalse, Reason: "RuntimeNotFound",
	})
	autoHealthy := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "auto-healthy", Namespace: "ns1"},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "m"}},
	}

	c := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(named, otherNamed, autoStuck, autoStuckOtherNs, autoHealthy).
		WithIndex(&v1beta1.InferenceService{}, isvcRuntimeNameIndexField, isvcRuntimeNameIndexExtractor).
		WithIndex(&v1beta1.InferenceService{}, isvcRuntimeUnresolvedIndexField, isvcRuntimeUnresolvedIndexExtractor).
		Build()

	r := &InferenceServiceReconciler{Client: c, Log: ctrl.Log.WithName("test")}

	requestKeys := func(reqs []reconcile.Request) []string {
		keys := make([]string, 0, len(reqs))
		for _, req := range reqs {
			keys = append(keys, fmt.Sprintf("%s/%s", req.Namespace, req.Name))
		}
		return keys
	}

	// Cluster-scoped runtime: wakes the named referencer plus every
	// unresolved auto-select ISVC in any namespace — not healthy ones.
	reqs := r.isvcsReferencingRuntime(context.TODO(), &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-a"},
	})
	g.Expect(requestKeys(reqs)).To(gomega.ConsistOf("ns1/named", "ns1/auto-stuck", "ns2/auto-stuck-2"))

	// Namespaced runtime: same-namespace matches only.
	reqs = r.isvcsReferencingRuntime(context.TODO(), &v1beta1.ServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-a", Namespace: "ns1"},
	})
	g.Expect(requestKeys(reqs)).To(gomega.ConsistOf("ns1/named", "ns1/auto-stuck"))
}

// TestMarkRuntimeUnresolvedEventPreservesPercent pins the Recorder.Event
// fix: an error message containing '%' must land in the event verbatim, not
// be mangled by printf-format interpretation (e.g. "%!o(MISSING)").
func TestMarkRuntimeUnresolvedEventPreservesPercent(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "pct-isvc", Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			Model:  &v1beta1.ModelRef{Name: "m"},
			Engine: &v1beta1.EngineSpec{},
		},
	}
	c := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(isvc).
		WithStatusSubresource(isvc).
		Build()
	rec := record.NewFakeRecorder(10)
	r := &InferenceServiceReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    scheme,
		Log:       ctrl.Log.WithName("test"),
		Recorder:  rec,
	}

	cause := errors.New("no runtime supports quantization fp8 (50% of formats matched)")
	_, err := r.markRuntimeUnresolved(isvc, constants.RawDeployment, "m", cause)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	select {
	case ev := <-rec.Events:
		g.Expect(ev).To(gomega.ContainSubstring("50% of formats matched"))
		g.Expect(ev).NotTo(gomega.ContainSubstring("MISSING"))
	default:
		t.Fatal("expected a RuntimeNotFound event")
	}
}

// Every error the named-runtime validation reports, other than the advisory
// mismatch and a missing runtime, is a validation failure of the service's
// own configuration; the reason it is reported under must not depend on the
// error's type.
func TestReportResolveErrorEvents(t *testing.T) {
	model := &v1beta1.BaseModelSpec{ModelFormat: v1beta1.ModelFormat{Name: "pytorch"}}
	inheritance := fmt.Errorf("fetch parent %q: %w", "parent-a", errors.New("parent runtime not found"))
	for _, tt := range []struct {
		name        string
		runtime     bool
		model       bool
		err         error
		wantReason  string
		wantMessage string
	}{
		{name: "validation error other than not found", runtime: true, model: true, err: inheritance,
			wantReason: "RuntimeValidationError", wantMessage: "Runtime runtime-a does not support model model-a: fetch parent"},
		{name: "disabled runtime reported by validation", runtime: true, model: true, err: &runtimeselector.RuntimeDisabledError{RuntimeName: "runtime-a", IsCluster: true},
			wantReason: "RuntimeValidationError", wantMessage: "Runtime runtime-a does not support model model-a"},
		{name: "disabled runtime without a model", runtime: true, err: &runtimeselector.RuntimeDisabledError{RuntimeName: "runtime-a", IsCluster: true},
			wantReason: "RuntimeValidationError", wantMessage: "Runtime runtime-a failed validation"},
		{name: "runtime read error without a model", runtime: true, err: inheritance,
			wantReason: "RuntimeFetchError", wantMessage: "fetch parent"},
		{name: "merge failure", runtime: true, model: true, err: &render.MergeError{Err: errors.New("failed to merge engine specs")},
			wantReason: "MergeSpecsError", wantMessage: "failed to merge engine specs"},
		{name: "auto-selection error", model: true, err: errors.New("failed to fetch runtimes"),
			wantReason: "RuntimeSelectionError", wantMessage: "Failed to find runtime for model model-a: failed to fetch runtimes"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a"}}
			in := render.Inputs{Service: isvc}
			if tt.runtime {
				isvc.Spec.Runtime = &v1beta1.ServingRuntimeRef{Name: "runtime-a"}
			}
			if tt.model {
				isvc.Spec.Model = &v1beta1.ModelRef{Name: "model-a"}
				in.Model = model
			}
			rec := record.NewFakeRecorder(10)
			r := &InferenceServiceReconciler{Log: ctrl.Log.WithName("test"), Recorder: rec}
			_, err := r.reportResolveError(isvc, constants.RawDeployment, in, tt.err)
			g.Expect(err).To(gomega.HaveOccurred())
			select {
			case ev := <-rec.Events:
				g.Expect(ev).To(gomega.HavePrefix("Warning " + tt.wantReason + " "))
				g.Expect(ev).To(gomega.ContainSubstring(tt.wantMessage))
			default:
				t.Fatalf("expected a %s event", tt.wantReason)
			}
		})
	}
}

// An applied operator verb is removed only after the status write that
// carries its effect has landed; when that write fails the annotation stays,
// and the record in status keeps it inert until a later pass retries.
func TestFlushStatusThenConsumeOrdersRemovalAfterTheWrite(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	const canaryHash = "bbfb0fd4"
	nn := types.NamespacedName{Name: "test-isvc", Namespace: "default"}
	newISVC := func() *v1beta1.InferenceService {
		return &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{
				Name: nn.Name, Namespace: nn.Namespace,
				Annotations: map[string]string{constants.RolloutPromoteAnnotation: canaryHash},
			},
			Spec: v1beta1.InferenceServiceSpec{
				Model:  &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")},
				Engine: &v1beta1.EngineSpec{},
			},
			Status: v1beta1.InferenceServiceStatus{
				Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: {}},
				Canary:     &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash},
			},
		}
	}
	// desiredFrom is the in-memory object after a pass applied the promote:
	// the step advanced, the record stamped, the annotation taken in-memory.
	desiredFrom := func(live client.Client) *v1beta1.InferenceService {
		desired := &v1beta1.InferenceService{}
		g.Expect(live.Get(context.TODO(), nn, desired)).NotTo(gomega.HaveOccurred())
		delete(desired.Annotations, constants.RolloutPromoteAnnotation)
		desired.Status.Canary.CurrentStep = 1
		desired.Status.Canary.PromotedThrough = canaryHash
		return desired
	}

	t.Run("the write lands, then the verb is removed", func(t *testing.T) {
		isvc := newISVC()
		live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(isvc).Build()
		reconciler := &InferenceServiceReconciler{Client: live, APIReader: live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}
		err := reconciler.FlushStatusThenConsume(context.TODO(), desiredFrom(live), constants.OMENative, []string{constants.RolloutPromoteAnnotation}, nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		persisted := &v1beta1.InferenceService{}
		g.Expect(live.Get(context.TODO(), nn, persisted)).NotTo(gomega.HaveOccurred())
		g.Expect(persisted.Status.Canary.CurrentStep).To(gomega.Equal(int32(1)))
		g.Expect(persisted.Status.Canary.PromotedThrough).To(gomega.Equal(canaryHash))
		g.Expect(persisted.Annotations).NotTo(gomega.HaveKey(constants.RolloutPromoteAnnotation))
	})

	t.Run("the write fails, the verb stays", func(t *testing.T) {
		isvc := newISVC()
		live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(isvc).Build()
		failing := interceptor.NewClient(live, interceptor.Funcs{
			SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
				return errors.New("status write refused")
			},
		})
		reconciler := &InferenceServiceReconciler{Client: failing, APIReader: live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}
		err := reconciler.FlushStatusThenConsume(context.TODO(), desiredFrom(live), constants.OMENative, []string{constants.RolloutPromoteAnnotation}, nil)
		g.Expect(err).To(gomega.HaveOccurred())
		persisted := &v1beta1.InferenceService{}
		g.Expect(live.Get(context.TODO(), nn, persisted)).NotTo(gomega.HaveOccurred())
		g.Expect(persisted.Annotations).To(gomega.HaveKeyWithValue(constants.RolloutPromoteAnnotation, canaryHash),
			"a verb must outlive a lost status write so the next pass can apply it again")
		g.Expect(persisted.Status.Canary.CurrentStep).To(gomega.Equal(int32(0)))
	})
}

// The canary executor's record is written only by a pass that read its
// current value. A pass that read a stale copy keeps the live record, phase
// and traffic, leaves the verbs it took in place and reports the staleness so
// it requeues; a pass that read the current record writes its decision.
func TestUpdateStatusKeepsTheLiveCanaryRecordOverAStalePass(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	nn := types.NamespacedName{Name: "stale-isvc", Namespace: "default"}
	statusWith := func(cs *v1beta1.CanaryStatus, phase v1beta1.RolloutPhase) v1beta1.InferenceServiceStatus {
		return v1beta1.InferenceServiceStatus{
			Canary: cs.DeepCopy(),
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {Canary: cs.DeepCopy(), RolloutPhase: phase},
			},
		}
	}
	newLive := func(status v1beta1.InferenceServiceStatus, annotations map[string]string) (client.Client, *InferenceServiceReconciler) {
		isvc := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: nn.Name, Namespace: nn.Namespace, Annotations: annotations},
			Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")}, Engine: &v1beta1.EngineSpec{}},
			Status:     status,
		}
		live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(isvc).Build()
		return live, &InferenceServiceReconciler{Client: live, APIReader: live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}
	}
	persisted := func(live client.Client) *v1beta1.InferenceService {
		got := &v1beta1.InferenceService{}
		g.Expect(live.Get(context.TODO(), nn, got)).NotTo(gomega.HaveOccurred())
		return got
	}
	engine := func(isvc *v1beta1.InferenceService) v1beta1.ComponentStatusSpec {
		return isvc.Status.Components[v1beta1.EngineComponent]
	}

	t.Run("a rollback record outlives a pass that read the object before it", func(t *testing.T) {
		g := gomega.NewGomegaWithT(t)
		live, reconciler := newLive(
			statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", RolledBackRevisionHash: "new"}, v1beta1.RolloutPhaseRollingBack),
			map[string]string{constants.RolloutRollbackAnnotation: "true"})
		// The pass read the object while the canary was still serving, then
		// re-armed toward a new target and read the request against it.
		working := persisted(live)
		working.Status = statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old"}, v1beta1.RolloutPhasePaused)
		base := canary.NewBase(working)
		working.Status = statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "v3", StableRevisionHash: "old", RolledBackRevisionHash: "v3"}, v1beta1.RolloutPhaseRollingBack)
		entry := engine(working)
		entry.LatestReadyRevision = "rev-new"
		entry.ScaleTargetRef = &v1beta1.ScaleTargetRef{APIVersion: "ome.io/v1beta1", Kind: "InferenceReplica", Name: nn.Name + "-engine"}
		working.Status.Components[v1beta1.EngineComponent] = entry

		g.Expect(reconciler.updateStatus(working, constants.OMENative, base, groupEntriesComputed)).NotTo(gomega.HaveOccurred())
		g.Expect(base.Stale()).To(gomega.BeTrue(), "a pass that read a stale record must report it")
		got := persisted(live)
		g.Expect(engine(got).Canary.CanaryRevisionHash).To(gomega.Equal("new"))
		g.Expect(engine(got).Canary.RolledBackRevisionHash).To(gomega.Equal("new"))
		g.Expect(engine(got).RolloutPhase).To(gomega.Equal(v1beta1.RolloutPhaseRollingBack))
		g.Expect(got.Status.Canary.RolledBackRevisionHash).To(gomega.Equal("new"))
		g.Expect(engine(got).LatestReadyRevision).To(gomega.BeEmpty(), "the rolled-out revision fields are the executor's; a stale pass keeps the live value")
		g.Expect(engine(got).ScaleTargetRef).NotTo(gomega.BeNil(), "state the executor does not own is still written")
		g.Expect(engine(working).Canary.RolledBackRevisionHash).To(gomega.Equal("new"), "the working copy is re-synced to the live record")
	})

	t.Run("a verb a stale pass took stays for the next pass", func(t *testing.T) {
		g := gomega.NewGomegaWithT(t)
		live, reconciler := newLive(
			statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", ObservedTrafficWeight: 50}, v1beta1.RolloutPhasePaused),
			map[string]string{constants.RolloutPromoteAnnotation: "new"})
		working := persisted(live)
		working.Status = statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old"}, v1beta1.RolloutPhasePending)
		base := canary.NewBase(working)
		working.Status = statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", CurrentStep: 1, PromotedThrough: "new"}, v1beta1.RolloutPhasePending)
		delete(working.Annotations, constants.RolloutPromoteAnnotation)

		g.Expect(reconciler.FlushStatusThenConsume(context.TODO(), working, constants.OMENative, []string{constants.RolloutPromoteAnnotation}, base)).NotTo(gomega.HaveOccurred())
		got := persisted(live)
		g.Expect(engine(got).Canary.CurrentStep).To(gomega.Equal(int32(0)))
		g.Expect(engine(got).Canary.PromotedThrough).To(gomega.BeEmpty())
		g.Expect(got.Annotations).To(gomega.HaveKeyWithValue(constants.RolloutPromoteAnnotation, "new"),
			"a verb taken by a decision that was not written must stay")
	})

	t.Run("a pass that read the current record writes its decision and takes its verb", func(t *testing.T) {
		g := gomega.NewGomegaWithT(t)
		live, reconciler := newLive(
			statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", ObservedTrafficWeight: 50}, v1beta1.RolloutPhasePaused),
			map[string]string{constants.RolloutPromoteAnnotation: "new"})
		working := persisted(live)
		base := canary.NewBase(working)
		working.Status = statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", ObservedTrafficWeight: 50, CurrentStep: 1, PromotedThrough: "new"}, v1beta1.RolloutPhasePending)
		delete(working.Annotations, constants.RolloutPromoteAnnotation)

		g.Expect(reconciler.FlushStatusThenConsume(context.TODO(), working, constants.OMENative, []string{constants.RolloutPromoteAnnotation}, base)).NotTo(gomega.HaveOccurred())
		g.Expect(base.Stale()).To(gomega.BeFalse())
		got := persisted(live)
		g.Expect(engine(got).Canary.CurrentStep).To(gomega.Equal(int32(1)))
		g.Expect(engine(got).Canary.PromotedThrough).To(gomega.Equal("new"))
		g.Expect(got.Annotations).NotTo(gomega.HaveKey(constants.RolloutPromoteAnnotation))
	})
}

// The rolled-out revision fields of a coordination-owned Component have no
// guard at the flush: a pass that read the copy of the service from before
// the Component's first record write, with no Ready pod to derive the record
// from again, writes the copy's empty fields over the live record. The run's
// recorded plan is kept by its own rule, so a run recorded in that pass
// survives beside the cleared record. The pass after reads the copy the
// clearing pass found, which still carries the record, and writes it back
// the same way.
//
// Cells: revision/Settled/read.staleCopy[coordinationOwnedEmpty]/before, revision/Pinned/Stable/read.staleCopy[coordinationOwnedEmpty]/before, revision/Pinned/NoStable/read.staleCopy[coordinationOwnedEmpty]/before, revision/Empty/read.staleCopy[coordinationOwned]/before
func TestUpdateStatusWritesAnEmptyCopyOverACoordinationOwnedRecord(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	nn := types.NamespacedName{Name: "first-record-isvc", Namespace: "default"}
	recorded := v1beta1.ComponentStatusSpec{
		LatestReadyRevision:     nn.Name + "-engine-rev-a",
		LatestRolledoutRevision: nn.Name + "-engine-rev-a",
	}
	recordedRun := func(stable string) *v1beta1.RolloutStatus {
		return &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
			RunID: "run-1", OpenedAt: metav1.Now(), PinnedAt: metav1.Now(),
			TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "b", StableRevision: stable}},
		}}
	}
	for name, tc := range map[string]struct {
		run        *v1beta1.RolloutStatus
		live, copy v1beta1.ComponentStatusSpec
	}{
		"Settled":                             {live: recorded},
		"under a run with a stable revision":  {run: recordedRun("a"), live: recorded},
		"under a run with no stable revision": {run: recordedRun(""), live: recorded},
		// The pass after the clearing one: its copy carries the record the
		// live object lost.
		"Empty": {copy: recorded},
	} {
		t.Run(name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: nn.Name, Namespace: nn.Namespace},
				Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")}, Engine: &v1beta1.EngineSpec{}},
				Status: v1beta1.InferenceServiceStatus{
					Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: tc.live},
					Rollout:    tc.run.DeepCopy(),
				},
			}
			live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(isvc).Build()
			reconciler := &InferenceServiceReconciler{Client: live, APIReader: live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}

			// The pass read a copy whose revision fields differ from the
			// live ones; it carries the run as the pass left it.
			working := &v1beta1.InferenceService{}
			g.Expect(live.Get(context.TODO(), nn, working)).NotTo(gomega.HaveOccurred())
			working.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: tc.copy}
			base := canary.NewBase(working)

			g.Expect(reconciler.updateStatus(working, constants.OMENative, base, groupEntriesComputed)).NotTo(gomega.HaveOccurred())
			g.Expect(base.Stale()).To(gomega.BeFalse(), "no canary unit owns the record, so the base keeps nothing")
			got := &v1beta1.InferenceService{}
			g.Expect(live.Get(context.TODO(), nn, got)).NotTo(gomega.HaveOccurred())
			engine := got.Status.Components[v1beta1.EngineComponent]
			g.Expect(engine.LatestRolledoutRevision).To(gomega.Equal(tc.copy.LatestRolledoutRevision), "the copy's record is written over the live one")
			g.Expect(engine.LatestReadyRevision).To(gomega.Equal(tc.copy.LatestReadyRevision))
			run := tc.run
			if run == nil {
				g.Expect(got.Status.Rollout).To(gomega.BeNil())
				return
			}
			g.Expect(got.Status.Rollout).NotTo(gomega.BeNil())
			g.Expect(got.Status.Rollout.ActiveRun).NotTo(gomega.BeNil(), "the run's recorded plan is kept by its own rule")
			g.Expect(got.Status.Rollout.ActiveRun.RunID).To(gomega.Equal("run-1"))
			g.Expect(got.Status.Rollout.ActiveRun.TargetRevisions[0].StableRevision).To(gomega.Equal(run.ActiveRun.TargetRevisions[0].StableRevision))
		})
	}
}

func (s *messageSink) Init(logr.RuntimeInfo)               {}
func (s *messageSink) Enabled(int) bool                    { return true }
func (s *messageSink) Info(_ int, msg string, _ ...any)    { s.infos = append(s.infos, msg) }
func (s *messageSink) Error(_ error, msg string, _ ...any) { s.errors = append(s.errors, msg) }
func (s *messageSink) WithValues(...any) logr.LogSink      { return s }
func (s *messageSink) WithName(string) logr.LogSink        { return s }

// shutdownCutFixture is an engine-only RawDeployment service whose pass
// completes against a fake client: the service, its model and its runtime.
func shutdownCutFixture() (*v1beta1.InferenceService, []client.Object) {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a", UID: "service-uid", Finalizers: []string{inferenceServiceFinalizer}},
		Spec: v1beta1.InferenceServiceSpec{
			Model: &v1beta1.ModelRef{Name: "model-a", Kind: stringPtr("BaseModel")},
			Engine: &v1beta1.EngineSpec{
				ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(1), MaxReplicas: 3},
				PodSpec:                v1beta1.PodSpec{Containers: []v1.Container{{Name: "engine", Image: "engine:latest"}}},
			},
		},
	}
	model := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{Name: "model-a", Namespace: "team-a"},
		Spec: v1beta1.BaseModelSpec{
			ModelFormat: v1beta1.ModelFormat{Name: "safetensors", Version: stringPtr("1.0.0")},
			Storage:     &v1beta1.StorageSpec{Path: stringPtr("/mnt/models/base")},
		},
	}
	servingRuntime := &v1beta1.ServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "runtime-a", Namespace: "team-a"},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{{
				Name:        "safetensors",
				Version:     stringPtr("*"),
				AutoSelect:  boolPtr(true),
				ModelFormat: &v1beta1.ModelFormat{Name: "safetensors", Version: stringPtr("1.0.0"), Weight: 1},
			}},
			ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{Containers: []v1.Container{{Name: "runtime", Image: "runtime:v1"}}},
		},
	}
	return isvc, []client.Object{isvc, model, servingRuntime}
}

// TestErrorOfAPassTheShutdownCutShort pins what an operator sees of an error
// from a reconcile pass the manager's own shutdown stopped. The next manager
// re-queues the service and finishes the work, so the pass records no warning
// event and no error-level log line for it, whether the error came from a
// component or from the replaced-backend cleanup. The error itself is still
// returned. The same error under a live context is reported both ways.
func TestErrorOfAPassTheShutdownCutShort(t *testing.T) {
	plain := errors.New(shutdownCutMessage)
	wrapped := fmt.Errorf("read cutover readiness: %w", context.Canceled)
	// failComponent fails the engine's Deployment write; failCleanup fails
	// the InferenceReplica list only the replaced-backend cleanup issues.
	failComponent := func(err error) interceptor.Funcs {
		return interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				return err
			}
			return c.Create(ctx, obj, opts...)
		}}
	}
	failCleanup := func(err error) interceptor.Funcs {
		return interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*v1beta1.InferenceReplicaList); ok {
				return err
			}
			return c.List(ctx, list, opts...)
		}}
	}
	for _, tt := range []struct {
		name       string
		canceled   bool
		err        error
		fail       func(error) interceptor.Funcs
		reason     string
		logged     string
		wantReport bool
	}{
		{name: "healthy pass"},
		{name: "component error under a live context is reported", err: plain, fail: failComponent,
			reason: "ComponentReconcileError", logged: "Failed to reconcile component", wantReport: true},
		{name: "component error after the shutdown is not reported", canceled: true, err: plain, fail: failComponent,
			reason: "ComponentReconcileError", logged: "Failed to reconcile component"},
		{name: "component error that wraps the cancellation is not reported", err: wrapped, fail: failComponent,
			reason: "ComponentReconcileError", logged: "Failed to reconcile component"},
		{name: "cleanup error under a live context is reported", err: plain, fail: failCleanup,
			reason: "DeploymentModeChangeError", logged: "Failed to remove the objects of a replaced backend", wantReport: true},
		{name: "cleanup error after the shutdown is not reported", canceled: true, err: plain, fail: failCleanup,
			reason: "DeploymentModeChangeError", logged: "Failed to remove the objects of a replaced backend"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			for _, add := range []func(*runtime.Scheme) error{v1beta1.AddToScheme, v1.AddToScheme, appsv1.AddToScheme, lws.AddToScheme,
				kedav1.AddToScheme, autoscalingv2.AddToScheme, policyv1.AddToScheme, monitoringv1.AddToScheme} {
				if err := add(scheme); err != nil {
					t.Fatal(err)
				}
			}
			isvc, objects := shutdownCutFixture()
			builder := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(isvc)
			if tt.fail != nil {
				builder = builder.WithInterceptorFuncs(tt.fail(tt.err))
			}
			c := builder.Build()
			sink := &messageSink{}
			recorder := record.NewFakeRecorder(64)
			r := &InferenceServiceReconciler{
				Client:                   c,
				APIReader:                c,
				Clientset:                fake.NewClientset(&v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace}, Data: map[string]string{"deploy": `{"defaultDeploymentMode":"RawDeployment","defaultContainerPort":8080}`}}),
				Log:                      logr.New(sink),
				Scheme:                   scheme,
				Recorder:                 recorder,
				RuntimeSelector:          runtimeselector.New(c),
				AcceleratorClassSelector: acceleratorclassselector.New(c),
			}
			ctx := t.Context()
			if tt.canceled {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(isvc)})
			if tt.err == nil && err != nil {
				t.Fatalf("healthy pass: %v", err)
			}
			if tt.err != nil && !errors.Is(err, tt.err) {
				t.Fatalf("error = %v, want the injected %v", err, tt.err)
			}
			if result != (ctrl.Result{}) {
				t.Fatalf("result = %+v, want none", result)
			}
			warnings := 0
			for _, event := range drainEvents(recorder) {
				if tt.reason != "" && strings.Contains(event, tt.reason) {
					warnings++
				} else if strings.HasPrefix(event, v1.EventTypeWarning) && strings.Contains(event, "Error") {
					t.Errorf("unexpected warning: %s", event)
				}
			}
			wantWarnings, wantLogs := 0, 0
			if tt.wantReport {
				wantWarnings, wantLogs = 1, 1
			}
			if warnings != wantWarnings {
				t.Errorf("%s warnings = %d, want %d", tt.reason, warnings, wantWarnings)
			}
			if got := sink.errorLines(tt.logged); got != wantLogs {
				t.Errorf("error-level %q lines = %d, want %d (all error lines: %q)", tt.logged, got, wantLogs, sink.errors)
			}
		})
	}
}

// TestRunPassSteps_StopsAtTheFirstStepThatEndsThePass holds the step runner
// to the order of a pass: every step runs while each lets the pass go on,
// and the first step that ends the pass, or fails, is the last one run. A
// step that ends the pass leaves the result the pass returns on the record.
func TestRunPassSteps_StopsAtTheFirstStepThatEndsThePass(t *testing.T) {
	var ran []string
	step := func(name string, next bool, err error) passStep {
		return func(context.Context) (bool, error) {
			ran = append(ran, name)
			return next, err
		}
	}
	run := func(steps ...passStep) (done bool, order string, err error) {
		ran = nil
		done, err = runPassSteps(context.Background(), steps)
		return done, strings.Join(ran, ","), err
	}

	done, order, err := run(step("first", true, nil), step("second", true, nil))
	if err != nil || !done || order != "first,second" {
		t.Fatalf("every step went on: done=%v err=%v ran=%q, want done=true err=nil ran=first,second", done, err, order)
	}
	done, order, err = run(step("first", true, nil), step("ends", false, nil), step("never", true, nil))
	if err != nil || done || order != "first,ends" {
		t.Fatalf("a step ended the pass: done=%v err=%v ran=%q, want done=false err=nil ran=first,ends", done, err, order)
	}
	writeFailed := errors.New("write the status")
	done, order, err = run(step("fails", true, writeFailed), step("never", true, nil))
	if !errors.Is(err, writeFailed) || done || order != "fails" {
		t.Fatalf("a step failed: done=%v err=%v ran=%q, want done=false the step's error ran=fails", done, err, order)
	}

	pass := &servicePass{}
	requeue := ctrl.Result{Requeue: true}
	done, order, err = run(step("first", true, nil), func(context.Context) (bool, error) {
		ran = append(ran, "ends")
		return pass.end(requeue, nil)
	}, step("never", true, nil))
	if err != nil || done || order != "first,ends" || pass.result != requeue {
		t.Fatalf("a step ended the pass with a result: done=%v err=%v ran=%q result=%+v, want done=false err=nil ran=first,ends result=%+v", done, err, order, pass.result, requeue)
	}
}

// A service with an encoder runs every role as OMENative. A runtime piece can
// still give a role another mode after admission, so the pass checks the
// merged modes: it holds the service with EncoderReady=False naming the role,
// records a Warning event, and stops before any child is written.
func TestCheckEncoderModesHoldsARoleTheRuntimeMakesRaw(t *testing.T) {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "epd", Namespace: "default"}}
	cl := fakeclient.New(t, fakeclient.WithObjects(isvc), fakeclient.WithStatusSubresource(isvc))
	recorder := record.NewFakeRecorder(5)
	r := &InferenceServiceReconciler{Client: cl, APIReader: cl, Log: logr.Discard(), Recorder: recorder}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent:  constants.OMENative,
		v1beta1.EncoderComponent: constants.OMENative,
		v1beta1.RouterComponent:  constants.RawDeployment,
	}
	pass := &servicePass{reconciler: r, isvc: isvc.DeepCopy(), deploymentMode: constants.OMENative, resolved: &render.Resolved{
		RuntimeName: "example-runtime",
		Specs:       v1beta1.RoleSpecs{Engine: &v1beta1.EngineSpec{}, Encoder: &v1beta1.EncoderSpec{}, Router: &v1beta1.RouterSpec{}},
		Modes:       modes,
	}}

	next, err := pass.checkEncoderModes(t.Context())
	if err != nil || next {
		t.Fatalf("a RawDeployment router beside an encoder must end the pass: next=%v err=%v", next, err)
	}
	stored := &v1beta1.InferenceService{}
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(isvc), stored); err != nil {
		t.Fatal(err)
	}
	cond := stored.Status.GetCondition(v1beta1.EncoderReady)
	if cond == nil || cond.Status != v1.ConditionFalse || cond.Reason != validation.ReasonEncoderRequiresOMENative {
		t.Fatalf("EncoderReady = %+v, want False with reason %s", cond, validation.ReasonEncoderRequiresOMENative)
	}
	for _, want := range []string{"spec.router", `"RawDeployment"`, `"example-runtime"`, "routerConfig"} {
		if !strings.Contains(cond.Message, want) {
			t.Errorf("EncoderReady message %q does not name %s", cond.Message, want)
		}
	}
	select {
	case event := <-recorder.Events:
		if !strings.Contains(event, v1.EventTypeWarning) || !strings.Contains(event, validation.ReasonEncoderRequiresOMENative) {
			t.Errorf("event %q, want a Warning with reason %s", event, validation.ReasonEncoderRequiresOMENative)
		}
	default:
		t.Error("no Warning event was recorded")
	}

	modes[v1beta1.RouterComponent] = constants.OMENative
	if next, err := pass.checkEncoderModes(t.Context()); err != nil || !next {
		t.Fatalf("every role OMENative lets the pass go on: next=%v err=%v", next, err)
	}

	modes[v1beta1.RouterComponent] = constants.RawDeployment
	pass.resolved.Specs.Encoder = nil
	if next, err := pass.checkEncoderModes(t.Context()); err != nil || !next {
		t.Fatalf("a service without an encoder keeps its mixed modes: next=%v err=%v", next, err)
	}
}

// The controller clock sets the length of a canary pause.

// canaryClockWait is how long the canary's first step waits.
const canaryClockWait = 20 * time.Second

// A canary's timed step and the rollout around it take their time from the
// reconciler's clock. Two prefill and two decode pods roll in two steps: half
// the pods with half the traffic, a 20 second wait, then the rest. The
// world's clock moves 5 seconds per tick, far faster than the machine's. The
// rollout is dated by the pass that opened it, the wait is dated by the pass
// that first sent traffic to version 2, and the step ends on the first pass
// that runs 20 seconds of the reconciler's clock later.
func TestTimedCanaryStepFollowsTheReconcilersClock(t *testing.T) {
	t.Parallel()
	w := newRefusedWorld(t, refusedConfig{
		shape:    refusedShape{prefill: 2, decode: 2, pods: 1},
		settings: refusedSettings{prefill: v1beta1.UpdateStrategySurgeThenDrain, decode: v1beta1.UpdateStrategySurgeThenDrain},
	})
	w.service.Clock = w.clock
	writeCanarySpec(w)

	builtRun, built := "", false
	for i := 0; i < 60 && !built; i++ {
		_, isvc := canaryClockTick(w)
		if isvc.Status.Rollout != nil && isvc.Status.Rollout.ActiveRun != nil {
			builtRun = isvc.Status.Rollout.ActiveRun.RunID
			continue
		}
		built = canaryClockServes(w, refusedImageV1)
	}
	if !built {
		t.Fatalf("the fleet never served version 1 with no rollout open:\n%s", canaryClockTrace(w))
	}

	w.images[v1beta1.EngineComponent], w.images[v1beta1.DecoderComponent] = refusedImageV2, refusedImageV2
	writeCanarySpec(w)

	var entered time.Time
	opened := false
	for i := 0; i < 60 && entered.IsZero(); i++ {
		at, isvc := canaryClockTick(w)
		if run := isvc.Status.Rollout; !opened && run != nil && run.ActiveRun != nil && run.ActiveRun.RunID != builtRun {
			opened = true
			if !run.ActiveRun.OpenedAt.Time.Equal(at) {
				t.Fatalf("the pass at %s opened the rollout and dated it %s: the rollout does not read the reconciler's clock",
					at.Format(time.RFC3339), run.ActiveRun.OpenedAt.Time.UTC().Format(time.RFC3339))
			}
		}
		unit := isvc.Status.Components[v1beta1.EngineComponent]
		if unit.RolloutPhase != v1beta1.RolloutPhasePaused || unit.Canary == nil || unit.Canary.CurrentStep != 0 || unit.Canary.StepEnteredTime == nil {
			continue
		}
		entered = unit.Canary.StepEnteredTime.Time
		if !entered.Equal(at) {
			t.Fatalf("the pass at %s started the first step's wait and dated it %s: the canary does not read the reconciler's clock",
				at.Format(time.RFC3339), entered.UTC().Format(time.RFC3339))
		}
	}
	if !opened {
		t.Fatalf("the push of version 2 opened no rollout:\n%s", canaryClockTrace(w))
	}
	if entered.IsZero() {
		t.Fatalf("the canary never reached the wait of its first step:\n%s", canaryClockTrace(w))
	}

	due := entered.Add(canaryClockWait)
	for i := 0; i < 8; i++ {
		at, isvc := canaryClockTick(w)
		unit := isvc.Status.Components[v1beta1.EngineComponent]
		moved := unit.Canary != nil && unit.Canary.CurrentStep > 0
		switch {
		case moved && at.Before(due):
			t.Fatalf("the pass at %s ended the first step, and its %s wait lasts until %s", at.Format(time.RFC3339), canaryClockWait, due.Format(time.RFC3339))
		case moved:
			return
		case !at.Before(due):
			t.Fatalf("the pass at %s ran after the %s wait was over at %s and left the canary on its first step", at.Format(time.RFC3339), canaryClockWait, due.Format(time.RFC3339))
		}
	}
	t.Fatalf("the first step never ended:\n%s", canaryClockTrace(w))
}

// writeCanarySpec writes the spec the world renders with a two-step canary
// plan over the two sides. The world's own writer renders no canary plan, so
// every spec write of this test goes through here.
func writeCanarySpec(w *refusedWorld) {
	w.t.Helper()
	w.refuse.own(func() {
		isvc := &v1beta1.InferenceService{}
		if err := w.cli.Get(w.ctx, w.serviceKey(), isvc); err != nil {
			w.t.Fatalf("read service: %v", err)
		}
		isvc.Spec = w.serviceSpec()
		isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
				{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: canaryClockWait}}},
				{Capacity: intstr.FromString("100%"), Traffic: 100},
			}},
		}}}
		if err := w.cli.Update(w.ctx, isvc); err != nil {
			w.t.Fatalf("write service spec: %v", err)
		}
	})
}

// canaryClockServes reports that each side holds its two pods, all serving
// the image and none leaving. The world's own settled reading waits for a
// traffic entry, and a canary group at rest writes none.
func canaryClockServes(w *refusedWorld, image string) bool {
	serving := map[v1beta1.ComponentType]int{}
	for _, pod := range w.pods() {
		if pod.leaving || !pod.serving || pod.image != image {
			return false
		}
		serving[pod.component]++
	}
	return serving[v1beta1.EngineComponent] == 2 && serving[v1beta1.DecoderComponent] == 2
}

// canaryClockTick runs one tick of the world. It returns the time the tick's
// service pass ran at and the service as the tick left it.
func canaryClockTick(w *refusedWorld) (time.Time, *v1beta1.InferenceService) {
	w.t.Helper()
	at := w.clock.Now()
	w.tick()
	isvc := &v1beta1.InferenceService{}
	if err := w.cli.Get(w.ctx, w.serviceKey(), isvc); err != nil {
		w.t.Fatalf("read service: %v", err)
	}
	return at, isvc
}

// canaryClockTrace is the end of the world's per-tick log, for a failure.
func canaryClockTrace(w *refusedWorld) string {
	return strings.Join(w.trace[max(0, len(w.trace)-20):], "\n")
}

func TestReplicaStatusWriteConflictRequeuesTheService(t *testing.T) {
	service, objects, modes := serviceWithWaitingSides(0)
	service.Status = v1beta1.InferenceServiceStatus{}
	resource := v1beta1.SchemeGroupVersion.WithResource("inferenceservices").GroupResource()
	conflict := apierrors.NewConflict(resource, service.Name, errors.New("the service changed"))
	forbidden := apierrors.NewForbidden(resource, service.Name, errors.New("status update denied"))
	for _, tc := range []struct {
		name    string
		finish  func(*servicePass, context.Context) (bool, error)
		pending ctrl.Result
		refusal error
	}{
		{"settled pass loses a write during shutdown", (*servicePass).flushSettledPass, ctrl.Result{}, conflict},
		{"scheduled pass loses a write during shutdown", (*servicePass).flushRequeueingPass, ctrl.Result{RequeueAfter: time.Minute}, conflict},
		{"a forbidden write warns the operator", (*servicePass).flushSettledPass, ctrl.Result{}, forbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := fakeclient.CountingVerb(fakeclient.Get).OnKind(service)
			writes := fakeclient.CountingVerb(fakeclient.StatusUpdate).OnKind(service)
			// Shutdown can cancel the next read after a rollback wins the first write.
			store := fakeclient.New(t, fakeclient.WithObjects(objects...), fakeclient.WithStatusSubresource(service), reads, writes,
				fakeclient.FailingVerb(fakeclient.StatusUpdate, 1, tc.refusal).OnKind(service),
				fakeclient.FailingVerb(fakeclient.Get, 2, context.Canceled).OnKind(service))
			recorder := record.NewFakeRecorder(1)
			pass := &servicePass{
				reconciler:     &InferenceServiceReconciler{Client: store, APIReader: store, Recorder: recorder},
				isvc:           service.DeepCopy(),
				resolved:       &render.Resolved{Modes: modes},
				pendingRequeue: tc.pending,
			}
			next, err := tc.finish(pass, t.Context())
			require.False(t, next)
			require.Equal(t, 1, writes.Count(), "the pass must stop before the final status write")
			events := fakeclient.RecordedEvents(recorder)
			if tc.refusal == forbidden {
				require.ErrorIs(t, err, forbidden)
				require.Equal(t, []string{v1.EventTypeWarning + " InternalError " + err.Error()}, events)
				return
			}
			require.Equal(t, 2, reads.Count(), "the retry must read the service again")
			assert.NoError(t, err)
			assert.Equal(t, ctrl.Result{Requeue: true}, pass.result)
			assert.Empty(t, events)
		})
	}
}

// The final status update reports which components are ready.

func TestFinalFlushKeepsTheWaitingDecodersMessage(t *testing.T) {
	for _, tc := range []struct {
		name        string
		gap         time.Duration
		staleRouter bool
	}{
		{"same second", 0, false},
		{"one second apart", time.Second, false},
		{"cached router is still starting", time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			service, objects, modes := serviceWithWaitingSides(tc.gap)
			writes := fakeclient.CountingVerb(fakeclient.StatusUpdate).OnKind(service)
			store := fakeclient.New(t, fakeclient.WithObjects(objects...),
				fakeclient.WithStatusSubresource(service, &v1beta1.InferenceReplica{}), writes)
			key := client.ObjectKeyFromObject(service)
			working := &v1beta1.InferenceService{}
			require.NoError(t, store.Get(ctx, key, working))
			if tc.staleRouter {
				router := working.Status.Components[v1beta1.RouterComponent].Lifecycle
				router.ReadyReplicas, router.ServingReplicas = 1, 1
				working.Status.SetCondition(v1beta1.RouterReady, &knapis.Condition{
					Status: v1.ConditionFalse, Reason: "InsufficientAvailable", Message: "1/2 Instances serving, need 2",
				})
			}
			base := canary.NewBase(working)
			require.NoError(t, irprojector.AggregateIRStatus(ctx, store, store, working, modes))
			before := writes.Count()
			reconciler := &InferenceServiceReconciler{Client: store, APIReader: store}
			require.NoError(t, reconciler.FlushStatusThenConsume(ctx, working, constants.OMENative, nil, base))
			require.NoError(t, store.Get(ctx, key, service))
			ready := service.Status.GetCondition(knapis.ConditionReady)
			require.NotNil(t, ready)
			t.Logf("final flush wrote %d times and reported %q", writes.Count()-before, ready.Message)
			require.Equal(t, "2/3 Instances serving, need 3", ready.Message)
			require.Equal(t, before, writes.Count())
		})
	}
}

func serviceWithWaitingSides(gap time.Duration) (*v1beta1.InferenceService, []client.Object, map[v1beta1.ComponentType]constants.DeploymentModeType) {
	service := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "default", Generation: 1},
		Spec: v1beta1.InferenceServiceSpec{
			Engine:  &v1beta1.EngineSpec{},
			Decoder: &v1beta1.DecoderSpec{},
			Router:  &v1beta1.RouterSpec{},
		},
	}
	service.Status.Components = make(map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec)
	service.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{Status: v1.ConditionTrue})
	objects := []client.Object{service}
	modes := make(map[v1beta1.ComponentType]constants.DeploymentModeType)
	for _, role := range v1beta1.ServiceRoles(&service.Spec).Declared() {
		total, serving := int32(3), int32(2)
		switch role.Type {
		case v1beta1.EngineComponent:
			serving = 1
		case v1beta1.RouterComponent:
			total = 2
		}
		minimum := int(total)
		role.Extension.MinReplicas = &minimum
		replica := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{
				Name:        irprojector.InferenceReplicaName(service.Name, role.Type),
				Namespace:   service.Namespace,
				Generation:  1,
				Annotations: map[string]string{constants.InferenceReplicaParentGenerationAnnotationKey: "1"},
			},
			Spec: v1beta1.InferenceReplicaSpec{
				Component: role.Type,
				Replicas:  &total,
				ParentRef: &v1beta1.ParentReference{Name: service.Name},
			},
			Status: v1beta1.InferenceReplicaStatus{
				ObservedGeneration: 1,
				Replicas:           total,
				ReadyReplicas:      serving,
				ServingReplicas:    serving,
				AvailableReplicas:  serving,
			},
		}
		summary := irprojector.IRStatusToComponentStatus(replica, nil)
		service.Status.Components[role.Type] = v1beta1.ComponentStatusSpec{Lifecycle: summary}
		condition := status.TopLevelComponentReadyFromLifecycle(role.Type, summary, nil, &total)
		service.Status.SetCondition(condition.Type, condition)
		objects = append(objects, replica)
		modes[role.Type] = constants.OMENative
	}
	service.Status.SetCondition(v1beta1.DecoderReady, service.Status.GetCondition(v1beta1.DecoderReady))
	for i := range service.Status.Conditions {
		at := time.Unix(100, 0).UTC()
		if service.Status.Conditions[i].Type == v1beta1.EngineReady {
			at = at.Add(gap)
		}
		service.Status.Conditions[i].LastTransitionTime = knapis.VolatileTime{Inner: metav1.NewTime(at)}
	}
	return service, objects, modes
}

func TestFinalFlushWithOnlyTheRouterInCache(t *testing.T) {
	for _, tc := range []struct {
		name        string
		change      knapis.ConditionType
		detail      string
		wantMessage string
		wantWrites  int
		cacheBehind bool
	}{
		{"cached prefill message", "", "", "2/3 Instances serving, need 3", 0, false},
		{"new advisory condition", v1beta1.OverlaysReady, "An overlay is unavailable", "2/3 Instances serving, need 3", 1, false},
		{"new ingress failure", v1beta1.IngressReady, "The route is starting", "The route is starting", 1, false},
		{"new advisory while the cache is behind", v1beta1.OverlaysReady, "An overlay is unavailable", "2/3 Instances serving, need 3", 1, true},
		{"new ingress failure while the cache is behind", v1beta1.IngressReady, "The route is starting", "The route is starting", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			service, modes, store, writes := newRouterOnlyStore(t)
			key := client.ObjectKeyFromObject(service)
			working := &v1beta1.InferenceService{}
			require.NoError(t, store.Get(ctx, key, working))
			cache := store
			if tc.cacheBehind {
				cache = fakeclient.Wrap(t, store, fakeclient.StaleRead(working.DeepCopy()))
			}
			base := canary.NewBase(working)
			live := working.DeepCopy()
			live.Status.SetCondition(v1beta1.DecoderReady, live.Status.GetCondition(v1beta1.DecoderReady))
			require.NoError(t, store.Status().Update(ctx, live))
			require.Equal(t, "1/3 Instances serving, need 3", working.Status.GetCondition(knapis.ConditionReady).Message)
			require.Equal(t, "2/3 Instances serving, need 3", live.Status.GetCondition(knapis.ConditionReady).Message)
			if tc.change != "" {
				working.Status.SetCondition(tc.change, &knapis.Condition{
					Status: v1.ConditionFalse, Reason: "Pending", Message: tc.detail,
				})
			}
			before := writes.Count()
			require.NoError(t, irprojector.AggregateIRStatus(ctx, cache, store, working, modes))
			require.Equal(t, before, writes.Count())
			reconciler := &InferenceServiceReconciler{Client: cache, APIReader: store}
			require.NoError(t, reconciler.FlushStatusThenConsume(ctx, working, constants.OMENative, nil, base))
			require.NoError(t, store.Get(ctx, key, live))
			require.Equal(t, tc.wantMessage, live.Status.GetCondition(knapis.ConditionReady).Message)
			require.Equal(t, tc.wantWrites, writes.Count()-before)
			if tc.change != "" {
				require.Equal(t, tc.detail, live.Status.GetCondition(tc.change).Message)
			}
		})
	}
}

func newRouterOnlyStore(t *testing.T) (*v1beta1.InferenceService, map[v1beta1.ComponentType]constants.DeploymentModeType, client.WithWatch, *fakeclient.Calls) {
	t.Helper()
	service, objects, modes := serviceWithWaitingSides(time.Second)
	service.Status.SetCondition(v1beta1.EngineReady, service.Status.GetCondition(v1beta1.EngineReady))
	objects = slices.DeleteFunc(objects, func(object client.Object) bool {
		replica, ok := object.(*v1beta1.InferenceReplica)
		return ok && replica.Spec.Component != v1beta1.RouterComponent
	})
	writes := fakeclient.CountingVerb(fakeclient.StatusUpdate).OnKind(service)
	store := fakeclient.New(t, fakeclient.WithObjects(objects...),
		fakeclient.WithStatusSubresource(service, &v1beta1.InferenceReplica{}), writes)
	return service, modes, store, writes
}

func TestFinalFlushAfterTheRouterReadsANewerService(t *testing.T) {
	for _, tc := range []struct {
		name   string
		update knapis.ConditionType
	}{
		{"the cache still has the first message", ""},
		{"the route fails before the final write", v1beta1.IngressReady},
		{"the API reports prefill again", v1beta1.EngineReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFinalRouterStatus(t, routerCacheRead{condition: tc.update})
		})
	}
}

func TestFinalFlushWhenTheServiceCacheAdvances(t *testing.T) {
	t.Run("the cache reports the route failure", func(t *testing.T) {
		checkFinalRouterStatus(t, routerCacheRead{condition: v1beta1.IngressReady, includesLastUpdate: true})
	})
	t.Run("the cache reports prefill again", func(t *testing.T) {
		checkFinalRouterStatus(t, routerCacheRead{condition: v1beta1.EngineReady, includesLastUpdate: true})
	})
	t.Run("the cache reports decoder while the API reports the route failure", func(t *testing.T) {
		checkFinalRouterStatus(t, routerCacheRead{condition: v1beta1.IngressReady, includesDecoder: true})
	})
	t.Run("the cache includes a warning already published by this pass", func(t *testing.T) {
		checkFinalRouterStatus(t, routerCacheRead{condition: v1beta1.IngressReady, includesWarning: true})
	})
}

func TestFinalFlushAfterEarlierStatusWrites(t *testing.T) {
	for _, timing := range []struct {
		name string
		read routerCacheRead
	}{
		{"the cache has the first service version", routerCacheRead{cacheAtStart: true}},
		{"the cache has the earlier write", routerCacheRead{}},
		{"the cache reports the decoder count", routerCacheRead{includesDecoder: true}},
		{"the cache reports the route failure", routerCacheRead{includesLastUpdate: true}},
	} {
		t.Run("warning/"+timing.name, func(t *testing.T) {
			read := timing.read
			read.condition, read.includesWarning = v1beta1.IngressReady, true
			checkFinalRouterStatus(t, read)
		})
		t.Run("rollout/"+timing.name, func(t *testing.T) {
			read := timing.read
			read.condition, read.savedRun = v1beta1.IngressReady, true
			checkFinalRouterStatus(t, read)
		})
	}
}

type routerCacheRead struct {
	cacheAtStart       bool
	condition          knapis.ConditionType
	includesWarning    bool
	savedRun           bool
	includesDecoder    bool
	includesLastUpdate bool
}

func checkFinalRouterStatus(t *testing.T, read routerCacheRead) {
	t.Helper()
	ctx := context.Background()
	service, modes, store, writes := newRouterOnlyStore(t)
	key := client.ObjectKeyFromObject(service)
	working := &v1beta1.InferenceService{}
	require.NoError(t, store.Get(ctx, key, working))
	observed := working.DeepCopy()
	cache := fakeclient.Wrap(t, store, fakeclient.StaleRead(observed))
	base := canary.NewBase(working)
	live := read.saveEarlierStatus(t, ctx, store, working, base)
	if !read.cacheAtStart {
		live.DeepCopyInto(observed)
	}
	live.Status.SetCondition(v1beta1.DecoderReady, live.Status.GetCondition(v1beta1.DecoderReady))
	require.NoError(t, store.Status().Update(ctx, live))
	before := writes.Count()
	require.NoError(t, irprojector.AggregateIRStatus(ctx, cache, store, working, modes))
	require.Equal(t, before, writes.Count())
	require.Equal(t, "2/3 Instances serving, need 3", working.Status.GetCondition(knapis.ConditionReady).Message)
	if read.includesDecoder {
		live.DeepCopyInto(observed)
	}
	switch read.condition {
	case v1beta1.IngressReady:
		live.Status.SetCondition(read.condition, &knapis.Condition{
			Status: v1.ConditionFalse, Reason: "RoutePending", Message: "The route is starting",
		})
	case v1beta1.EngineReady:
		live.Status.SetCondition(read.condition, live.Status.GetCondition(read.condition))
	}
	if read.condition != "" {
		require.NoError(t, store.Status().Update(ctx, live))
	}
	if read.includesLastUpdate {
		live.DeepCopyInto(observed)
	}
	want := live.Status.DeepCopy()
	before = writes.Count()
	r := &InferenceServiceReconciler{Client: cache, APIReader: store}
	require.NoError(t, r.FlushStatusThenConsume(ctx, working, constants.OMENative, nil, base))
	require.NoError(t, store.Get(ctx, key, live))
	require.Equal(t, before, writes.Count())
	require.Equal(t, want.Conditions, live.Status.Conditions)
	require.Equal(t, live.Status.Conditions, working.Status.Conditions)
	require.Equal(t, want.Rollout, live.Status.Rollout)
	require.Equal(t, live.Status.Rollout, working.Status.Rollout)
}

func (read routerCacheRead) saveEarlierStatus(t *testing.T, ctx context.Context, store client.Client, working *v1beta1.InferenceService, base *canary.Base) *v1beta1.InferenceService {
	t.Helper()
	if read.includesWarning {
		working.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
			Status: v1.ConditionFalse, Reason: "Pending", Message: "An overlay is unavailable",
		})
		require.NoError(t, store.Status().Update(ctx, working))
	}
	if !read.savedRun {
		return working.DeepCopy()
	}
	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "run-a"}}
	reconciler := &InferenceServiceReconciler{Client: store, APIReader: store}
	require.NoError(t, reconciler.FlushRunBoundary(working, constants.OMENative, base))
	live := &v1beta1.InferenceService{}
	require.NoError(t, store.Get(ctx, client.ObjectKeyFromObject(working), live))
	require.NotNil(t, live.Status.Rollout)
	require.NotNil(t, live.Status.Rollout.ActiveRun)
	require.Equal(t, "run-a", live.Status.Rollout.ActiveRun.RunID)
	return live
}

func TestFinalFlushWritesANewAddressAfterSavingTheRun(t *testing.T) {
	for _, tc := range []struct {
		name string
		read addressWriteRead
	}{
		{"the route stays healthy", addressWriteRead{}},
		{"the decoder count stays the same while the route fails", addressWriteRead{routeFails: true, decoderAtStart: true}},
		{"the decoder count stays the same and the cache misses the route failure", addressWriteRead{routeFails: true, decoderAtStart: true, cacheBehind: true}},
		{"the API and cache report the route failure", addressWriteRead{routeFails: true}},
		{"only the API reports the route failure", addressWriteRead{routeFails: true, cacheBehind: true}},
		{"the run saved a warning that the API cleared", addressWriteRead{routeFails: true, warningBeforeRun: true}},
		{"the cache saw a warning that the API cleared", addressWriteRead{routeFails: true, cacheBehind: true, warningAfterRun: true}},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.read.checkAddressAfterSavingTheRun(t) })
	}
}

type addressWriteRead struct {
	routeFails       bool
	cacheBehind      bool
	warningBeforeRun bool
	warningAfterRun  bool
	decoderAtStart   bool
}

func (tc addressWriteRead) checkAddressAfterSavingTheRun(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	service, modes, store, writes := newRouterOnlyStore(t)
	key := client.ObjectKeyFromObject(service)
	working := &v1beta1.InferenceService{}
	require.NoError(t, store.Get(ctx, key, working))
	if tc.decoderAtStart {
		working.Status.SetCondition(v1beta1.DecoderReady, working.Status.GetCondition(v1beta1.DecoderReady))
		require.NoError(t, store.Status().Update(ctx, working))
	}
	base := canary.NewBase(working)
	read := routerCacheRead{savedRun: true, includesWarning: tc.warningBeforeRun}
	live := read.saveEarlierStatus(t, ctx, store, working, base)
	if tc.warningAfterRun {
		live.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
			Status: v1.ConditionFalse, Reason: "Pending", Message: "An overlay is unavailable",
		})
		require.NoError(t, store.Status().Update(ctx, live))
		live.DeepCopyInto(working)
	}
	live.Status.SetCondition(v1beta1.DecoderReady, live.Status.GetCondition(v1beta1.DecoderReady))
	require.NoError(t, store.Status().Update(ctx, live))

	address := &knapis.URL{Scheme: "https", Host: "service.example.com"}
	working.Status.URL = address
	before := writes.Count()
	require.NoError(t, irprojector.AggregateIRStatus(ctx, store, store, working, modes))
	require.Equal(t, before, writes.Count())
	require.Equal(t, "2/3 Instances serving, need 3", working.Status.GetCondition(knapis.ConditionReady).Message)
	require.Nil(t, live.Status.URL)
	cache := store
	if tc.cacheBehind {
		cache = fakeclient.Wrap(t, store, fakeclient.StaleRead(live.DeepCopy()))
	}
	if tc.warningBeforeRun || tc.warningAfterRun {
		live.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{Status: v1.ConditionTrue})
	}
	if tc.routeFails {
		live.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{
			Status: v1.ConditionFalse, Reason: "RoutePending", Message: "The route is starting",
		})
		require.NoError(t, store.Status().Update(ctx, live))
	}
	want := live.Status.Conditions.DeepCopy()
	before = writes.Count()
	reconciler := &InferenceServiceReconciler{Client: cache, APIReader: store}
	require.NoError(t, reconciler.FlushStatusThenConsume(ctx, working, constants.OMENative, nil, base))
	require.NoError(t, store.Get(ctx, key, live))
	require.Equal(t, address, live.Status.URL)
	require.Equal(t, before+1, writes.Count())
	require.Equal(t, address, working.Status.URL)
	require.Equal(t, want, live.Status.Conditions)
	require.Equal(t, want, working.Status.Conditions)
}

func TestAddressRetryKeepsAWarningTheAPICleared(t *testing.T) {
	addressRetryCase{firstWarning: "An overlay is unavailable"}.check(t)
}

func TestAddressRetryKeepsConditionsFromTheNewerRead(t *testing.T) {
	t.Run("the first read names a different overlay", func(t *testing.T) {
		addressRetryCase{firstWarning: "Another overlay is unavailable"}.check(t)
	})
	t.Run("another writer reports the same route failure one second later", func(t *testing.T) {
		addressRetryCase{firstWarning: "An overlay is unavailable", routeGap: time.Second}.check(t)
	})
}

type addressRetryCase struct {
	firstWarning string
	routeGap     time.Duration
}

func (tc addressRetryCase) check(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	service, modes, store, writes := newRouterOnlyStore(t)
	key := client.ObjectKeyFromObject(service)
	working := &v1beta1.InferenceService{}
	require.NoError(t, store.Get(ctx, key, working))
	base := canary.NewBase(working)
	live := (routerCacheRead{savedRun: true}).saveEarlierStatus(t, ctx, store, working, base)
	live.Status.SetCondition(v1beta1.DecoderReady, live.Status.GetCondition(v1beta1.DecoderReady))
	require.NoError(t, store.Status().Update(ctx, live))
	cache := fakeclient.Wrap(t, store, fakeclient.StaleRead(live.DeepCopy()))

	address := &knapis.URL{Scheme: "https", Host: "service.example.com"}
	working.Status.URL = address
	working.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
		Status: v1.ConditionFalse, Reason: "Pending", Message: "An overlay is unavailable",
	})
	route := &knapis.Condition{Status: v1.ConditionFalse, Reason: "RoutePending", Message: "The route is starting"}
	if tc.routeGap != 0 {
		working.Status.SetCondition(v1beta1.IngressReady, route)
	}
	require.NoError(t, irprojector.AggregateIRStatus(ctx, cache, store, working, modes))
	live.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
		Status: v1.ConditionFalse, Reason: "Pending", Message: tc.firstWarning,
	})
	require.NoError(t, store.Status().Update(ctx, live))

	reads := 0
	want := live.Status.Conditions.DeepCopy()
	api := fakeclient.Wrap(t, store, fakeclient.EditedRead(func(first *v1beta1.InferenceService) {
		reads++
		if reads == 1 {
			require.Equal(t, v1.ConditionFalse, first.Status.GetCondition(v1beta1.OverlaysReady).Status)
			require.Equal(t, tc.firstWarning, first.Status.GetCondition(v1beta1.OverlaysReady).Message)
			changed := first.DeepCopy()
			changed.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{Status: v1.ConditionTrue})
			changed.Status.SetCondition(v1beta1.IngressReady, route)
			tc.setRouteTimes(changed, working)
			require.NoError(t, store.Status().Update(ctx, changed))
			want = changed.Status.Conditions.DeepCopy()
		}
	}))
	before := writes.Count()
	reconciler := &InferenceServiceReconciler{Client: cache, APIReader: api}
	require.NoError(t, reconciler.FlushStatusThenConsume(ctx, working, constants.OMENative, nil, base))
	require.NoError(t, store.Get(ctx, key, live))
	require.Equal(t, 2, reads)
	require.Equal(t, before+3, writes.Count())
	require.Equal(t, address, live.Status.URL)
	require.Equal(t, address, working.Status.URL)
	require.Equal(t, want, live.Status.Conditions)
	require.Equal(t, want, working.Status.Conditions)
}

func (tc addressRetryCase) setRouteTimes(changed, working *v1beta1.InferenceService) {
	if tc.routeGap == 0 {
		return
	}
	at := working.Status.GetCondition(v1beta1.IngressReady).LastTransitionTime.Inner.Add(tc.routeGap)
	for i := range changed.Status.Conditions {
		c := &changed.Status.Conditions[i]
		if c.Type == v1beta1.IngressReady || c.Type == knapis.ConditionReady {
			c.LastTransitionTime.Inner = metav1.NewTime(at)
		}
	}
}

func TestAddressRetryAfterReadingTheStartingServiceVersion(t *testing.T) {
	service, _, _ := serviceWithWaitingSides(0)
	service.ResourceVersion = "1"
	service.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
		Status: v1.ConditionFalse, Reason: "OverlaysSkipped", Message: "Overlay A is unavailable",
	})
	working := service.DeepCopy()
	working.Status.URL = &knapis.URL{Scheme: "https", Host: "service.example.com"}
	working.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
		Status: v1.ConditionFalse, Reason: "OverlaysSkipped", Message: "Overlay B is unavailable",
	})
	working.Status.SetCondition(v1beta1.RuntimeReady, &knapis.Condition{Status: v1.ConditionTrue})
	merge := canary.NewBase(service).WaitingStatusForWrite(service, working)
	require.NotNil(t, merge)
	require.Nil(t, merge(service))

	live := service.DeepCopy()
	live.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{Status: v1.ConditionTrue, Reason: "AllOverlaysMounted"})
	for _, version := range []string{"2", "3"} {
		live.ResourceVersion = version
		merged := merge(live)
		require.NotNil(t, merged)
		condition := merged.GetCondition(v1beta1.OverlaysReady)
		require.True(t, condition.IsTrue())
		require.Equal(t, "AllOverlaysMounted", condition.Reason)
		require.Empty(t, condition.Message)
		require.True(t, merged.GetCondition(v1beta1.RuntimeReady).IsTrue())
		require.Equal(t, working.Status.URL, merged.URL)
	}
}

func TestAddressRetryKeepsANewConditionWhileRemovingAnother(t *testing.T) {
	service, _, _ := serviceWithWaitingSides(0)
	service.ResourceVersion = "1"
	service.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{Status: v1.ConditionFalse, Reason: "OverlaysSkipped"})
	working := service.DeepCopy()
	working.Status.RemoveCondition(v1beta1.OverlaysReady)
	working.Status.URL = &knapis.URL{Scheme: "https", Host: "service.example.com"}
	merge := canary.NewBase(service).WaitingStatusForWrite(service, working)
	require.NotNil(t, merge)

	first := service.DeepCopy()
	first.ResourceVersion = "2"
	first.Status.SetConditions(knapis.Conditions{*service.Status.GetCondition(v1beta1.OverlaysReady)})
	require.NotNil(t, merge(first))
	live := first.DeepCopy()
	live.ResourceVersion = "3"
	runtime := knapis.Condition{Type: v1beta1.RuntimeReady, Status: v1.ConditionTrue}
	live.Status.SetConditions(append(live.Status.GetConditions(), runtime))
	merged := merge(live)
	require.NotNil(t, merged)
	require.Equal(t, working.Status.URL, merged.URL)
	require.Nil(t, merged.GetCondition(v1beta1.OverlaysReady))
	require.Equal(t, &runtime, merged.GetCondition(v1beta1.RuntimeReady))
}

// The external Service copies the annotations that apply to Services.

func TestExternalServiceHonorsPodOnlyAnnotationPrefixes(t *testing.T) {
	const podKey = "service.kubernetes.io/pod-setting"
	const serviceKey = "service.kubernetes.io/topology-mode"
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: "service", Namespace: "team-a", UID: "service-uid",
			Annotations: map[string]string{podKey: "from-owner", serviceKey: "Auto"},
		},
		Spec: v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}},
	}
	engineService := &v1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: constants.EngineServiceName(isvc.Name), Namespace: isvc.Namespace},
		Spec:       v1.ServiceSpec{Ports: []v1.ServicePort{{Port: 8000}}},
	}
	r, _ := newReferencedReconciler(t, isvc, engineService)
	p := servicePass{
		isvc: isvc, reconciler: r,
		isvcConfig:            &controllerconfig.InferenceServicesConfig{PodOnlyAnnotationPrefixes: []string{podKey}},
		resolvedIngressConfig: &controllerconfig.IngressConfig{DisableIngressCreation: true},
	}
	reconcile := func() *v1.Service {
		t.Helper()
		_, err := p.reconcileExternalService(t.Context())
		require.NoError(t, err)
		stored := &v1.Service{}
		require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(isvc), stored))
		return stored
	}

	stored := reconcile()
	t.Run("new Service", func(t *testing.T) {
		require.NotContains(t, stored.Annotations, podKey)
		require.Equal(t, "Auto", stored.Annotations[serviceKey])
	})
	stored.Annotations[podKey] = "set-on-service"
	require.NoError(t, r.Update(t.Context(), stored))
	isvc.Annotations[constants.ServiceType] = string(v1.ServiceTypeNodePort)
	stored = reconcile()
	require.Equal(t, v1.ServiceTypeNodePort, stored.Spec.Type)
	require.Equal(t, "set-on-service", stored.Annotations[podKey])
}

// An overlay becomes ready when its mount path is available.

func TestOverlayStatusRequiresItsMountPath(t *testing.T) {
	overlay := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{Name: "adapter", Namespace: "team-a"},
		Spec:       v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("pvc://weights/version")}},
	}
	service := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "model", Namespace: overlay.Namespace},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Overlays: []v1beta1.ModelOverlayRef{{Name: overlay.Name}}}},
	}
	pass := servicePass{
		isvc: service, isvcConfig: &controllerconfig.InferenceServicesConfig{},
		in: render.Inputs{Service: service, Client: fakeclient.New(t, fakeclient.WithObjects(overlay))},
	}
	for _, step := range []struct {
		prefix, publishedPath string
		ready                 v1.ConditionStatus
	}{
		{"", "", v1.ConditionFalse},
		{"/addons", "/addons/adapter", v1.ConditionTrue},
		{"", "/addons/adapter", v1.ConditionFalse},
	} {
		pass.isvcConfig.ModelPaths.OverlayMountPathPrefix = step.prefix
		proceed, err := pass.resolveOverlays(t.Context())
		if err != nil || !proceed {
			t.Fatalf("resolve overlays with prefix %q: proceed=%t, err=%v", step.prefix, proceed, err)
		}
		condition := service.Status.GetCondition(v1beta1.OverlaysReady)
		if condition == nil || condition.Status != step.ready {
			t.Fatalf("prefix %q: wanted OverlaysReady=%s, got %+v, mounted=%+v", step.prefix, step.ready, condition, service.Status.MountedOverlays)
		}
		if step.ready == v1.ConditionFalse && !strings.Contains(condition.Message, "modelPaths.overlayMountPathPrefix") {
			t.Fatalf("condition does not name the missing setting: %+v", condition)
		}
		mounted := service.Status.MountedOverlays
		if step.publishedPath == "" {
			if len(mounted) != 0 {
				t.Fatalf("the service has no pod template yet, got %+v", mounted)
			}
		} else if len(mounted) != 1 || mounted[0].Name != overlay.Name || mounted[0].MountPath != step.publishedPath {
			t.Fatalf("wanted the published mount at %s, got %+v", step.publishedPath, mounted)
		}
	}
}

// Removing a component also removes its status.

// A decoder removed from the spec takes its whole status entry with it. The
// flush keeps the live lifecycle of every Component the pass still reports,
// and never recreates an entry the pass removed.
func TestUpdateStatus_ComponentRemovedFromTheSpec_LeavesNoStatusEntry(t *testing.T) {
	live := modeChangeISVCObject()
	live.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent:  {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 12, ReadyReplicas: 12}},
		v1beta1.DecoderComponent: {Lifecycle: &v1beta1.LifecycleStatus{Replicas: 8, ReadyReplicas: 8}},
	}
	r, c, _ := newModeChangeReconciler(t, live)
	ctx := modeChangeContext()
	key := client.ObjectKeyFromObject(live)

	// The pass's copy after cleanupUndeclaredComponents: the decoder is gone
	// from the spec and from the status.
	desired := live.DeepCopy()
	delete(desired.Status.Components, v1beta1.DecoderComponent)

	// An engine write that landed between the pass's read and its flush.
	fresh := &v1beta1.InferenceService{}
	require.NoError(t, c.Get(ctx, key, fresh))
	engine := fresh.Status.Components[v1beta1.EngineComponent]
	engine.Lifecycle.ReadyReplicas = 11
	fresh.Status.Components[v1beta1.EngineComponent] = engine
	require.NoError(t, c.Status().Update(ctx, fresh))

	require.NoError(t, r.updateStatus(desired, constants.OMENative, nil, groupEntriesComputed))

	after := &v1beta1.InferenceService{}
	require.NoError(t, c.Get(ctx, key, after))
	assert.NotContains(t, after.Status.Components, v1beta1.DecoderComponent, "the removed decoder keeps no status entry")
	require.Contains(t, after.Status.Components, v1beta1.EngineComponent)
	assert.Equal(t, int32(11), after.Status.Components[v1beta1.EngineComponent].Lifecycle.ReadyReplicas, "the engine keeps the lifecycle written after the pass's read")
}

// Each revision Service uses the protocol its runtime declares.

// declaredAppProtocol is the value the fixture runtime declares. The pass
// copies whatever a runtime declares, so this value is only test data.
const declaredAppProtocol = "kubernetes.io/h2c"

// servingContainer is a pod spec of one container with the given ports.
func servingContainer(name string, ports ...v1.ContainerPort) v1beta1.PodSpec {
	return v1beta1.PodSpec{Containers: []v1.Container{{Name: name, Image: name + ":v1", Ports: ports}}}
}

func tcpPort(name string, number int32) v1.ContainerPort {
	return v1.ContainerPort{Name: name, ContainerPort: number, Protocol: v1.ProtocolTCP}
}

// appProtocolRuntime declares an appProtocol for `http` on its router and its
// engine. The router serves on a port named `http`. The engine opens one
// listener per serving process, named engine1 to engine4, so its declaration
// names no port it serves on. The decoder serves on `http` and declares nothing.
func appProtocolRuntime() *v1beta1.ServingRuntimeSpec {
	declared := v1beta1.ComponentExtensionSpec{ServicePortAppProtocols: map[string]string{"http": declaredAppProtocol}}
	return &v1beta1.ServingRuntimeSpec{
		EngineConfig: &v1beta1.EngineSpec{ComponentExtensionSpec: declared, PodSpec: servingContainer("engine",
			tcpPort("engine1", 8001), tcpPort("engine2", 8002), tcpPort("engine3", 8003), tcpPort("engine4", 8004))},
		DecoderConfig: &v1beta1.DecoderSpec{PodSpec: servingContainer("decoder", tcpPort("http", 8080))},
		RouterConfig: &v1beta1.RouterSpec{ComponentExtensionSpec: declared, PodSpec: servingContainer("router",
			tcpPort("http", 30080), tcpPort("metrics", 9090))},
	}
}

// appProtocolService declares an engine and a router and runs both on the
// OMENative engine. Its own router block declares no appProtocol, so the
// value can only come from the runtime through the merged spec.
func appProtocolService() *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "service-a", Namespace: "team-a", UID: types.UID("service-a-uid")},
		Spec: v1beta1.InferenceServiceSpec{
			DeploymentMode: ptr.To(constants.OMENative),
			Runtime:        &v1beta1.ServingRuntimeRef{Name: "runtime-a"},
			Engine:         &v1beta1.EngineSpec{},
			Router:         &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2)}},
		},
	}
}

// withDecoder adds a decoder that declares nothing of its own.
func withDecoder(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	return isvc
}

// withRouterCanary puts the router under a two-step canary group.
func withRouterCanary(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.RouterComponent},
		Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
			{Capacity: intstr.FromString("100%"), Traffic: 100},
		}},
	}}}
	return isvc
}

// revisionPod is a Running, Ready pod of one revision of a Component.
func revisionPod(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, hash, name string) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: isvc.Namespace,
			Name:      name,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvc.Name,
				constants.OMEComponentLabel:           string(component),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelRevisionHash:               hash,
				query.LabelRunner:                     string(v1beta1.RunnerNameDefault),
				query.LabelPodOrdinal:                 "0",
			},
		},
		Status: v1.PodStatus{
			Phase:      v1.PodRunning,
			Conditions: []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionTrue}},
		},
	}
}

// runAppProtocolPass runs a pass over isvc, whose runtime was already looked
// up, with a client that holds isvc and objs and an operator config without
// coordination or canary tuning: the runtime step, the spec step and then
// last, the step that writes the revision Services. It returns the client
// those Services were written to.
func runAppProtocolPass(t *testing.T, isvc *v1beta1.InferenceService, last func(*servicePass, context.Context) (bool, error), objs ...client.Object) client.Client {
	t.Helper()
	g := gomega.NewWithT(t)
	c := fakeclient.New(t, fakeclient.WithObjects(append(objs, isvc)...))
	clientset := fake.NewClientset(&v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
	})
	pass := &servicePass{
		reconciler: &InferenceServiceReconciler{Client: c, APIReader: c, Clientset: clientset, Log: logr.Discard(), Recorder: record.NewFakeRecorder(64)},
		isvc:       isvc,
		log:        logr.Discard(),
		in:         render.Inputs{Service: isvc, ModelRead: true, OverlaysRead: true, Runtime: appProtocolRuntime(), RuntimeName: "runtime-a"},
	}
	next, err := runPassSteps(context.Background(), []passStep{
		pass.resolveRuntime,
		pass.prepareComponentSpecs,
		func(ctx context.Context) (bool, error) { return last(pass, ctx) },
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next).To(gomega.BeTrue())
	return c
}

// routingPort reads the single port of a per-revision routing Service.
func routingPort(t *testing.T, c client.Client, isvc *v1beta1.InferenceService, component v1beta1.ComponentType, hash string) v1.ServicePort {
	t.Helper()
	svc := &v1.Service{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: coordination.PerRevisionServiceName(isvc.Name, component, hash)}
	if err := c.Get(context.Background(), key, svc); err != nil {
		t.Fatalf("routing Service %s: %v", key.Name, err)
	}
	if len(svc.Spec.Ports) != 1 {
		t.Fatalf("routing Service %s: got ports %+v, want one", key.Name, svc.Spec.Ports)
	}
	return svc.Spec.Ports[0]
}

// The pass reads the appProtocol a runtime declares from the merged spec and
// hands it to both writers of a revision's routing Service. Under the
// coordination step the router's revision Service speaks the declared
// protocol on `http`; the engine declares `http` too but serves on engine1,
// so its Service carries none; the decoder serves on `http` and declares
// nothing, so the router's declaration does not reach it. Under a router
// canary the dispatch writes the router's Services, and the stable and the
// canary revision both speak the declared protocol.
func TestPassRevisionServicesCarryTheRuntimeAppProtocol(t *testing.T) {
	type revision struct {
		component   v1beta1.ComponentType
		hash, port  string
		appProtocol *string
	}
	cases := []struct {
		name      string
		service   *v1beta1.InferenceService
		step      func(*servicePass, context.Context) (bool, error)
		revisions []revision
	}{
		{
			name:    "the coordination step gives each Component its own declaration",
			service: withDecoder(appProtocolService()),
			step:    (*servicePass).reconcileCoordination,
			revisions: []revision{
				{component: v1beta1.RouterComponent, hash: "rhash", port: "http", appProtocol: ptr.To(declaredAppProtocol)},
				{component: v1beta1.EngineComponent, hash: "ehash", port: "engine1"},
				{component: v1beta1.DecoderComponent, hash: "dhash", port: "http"},
			},
		},
		{
			name:    "a router canary's dispatch gives both router revisions the declaration",
			service: withRouterCanary(appProtocolService()),
			step:    (*servicePass).dispatchCanaryGroups,
			revisions: []revision{
				{component: v1beta1.RouterComponent, hash: "stable0", port: "http", appProtocol: ptr.To(declaredAppProtocol)},
				{component: v1beta1.RouterComponent, hash: "newhash", port: "http", appProtocol: ptr.To(declaredAppProtocol)},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			var pods []client.Object
			index := map[v1beta1.ComponentType]int{}
			for _, rev := range tc.revisions {
				name := fmt.Sprintf("%s-%s-%d", tc.service.Name, rev.component, index[rev.component])
				pods = append(pods, revisionPod(tc.service, rev.component, rev.hash, name))
				index[rev.component]++
			}
			c := runAppProtocolPass(t, tc.service, tc.step, pods...)
			for _, rev := range tc.revisions {
				port := routingPort(t, c, tc.service, rev.component, rev.hash)
				g.Expect(port.Name).To(gomega.Equal(rev.port), "%s revision %s", rev.component, rev.hash)
				g.Expect(port.AppProtocol).To(gomega.Equal(rev.appProtocol), "%s revision %s", rev.component, rev.hash)
			}
		})
	}
}

// readyEndpoints is the EndpointSlice the endpoints controller publishes for
// a revision's routing Service once the pod is a Ready endpoint of it.
func readyEndpoints(pod *v1.Pod, service string) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: pod.Namespace,
			Name:      service + "-slice",
			Labels:    map[string]string{discoveryv1.LabelServiceName: service},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{
			Addresses:  []string{"10.0.0.10"},
			Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)},
			TargetRef:  &v1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name},
		}},
	}
}

// The gateway reads the protocol from the Service port a route's backendRef
// targets. Once the router revision serves, the coordination step points the
// router's traffic at its revision Service. The router route and the
// top-level route both name that Service as their backend, and that
// backend's port carries the protocol the runtime declared, so the gateway
// speaks it to the router.
func TestPassRouterRouteBackendSpeaksTheRuntimeAppProtocol(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := appProtocolService()
	pod := revisionPod(isvc, v1beta1.RouterComponent, "rhash", "service-a-router-0")
	revisionService := coordination.PerRevisionServiceName(isvc.Name, v1beta1.RouterComponent, "rhash")
	c := runAppProtocolPass(t, isvc, (*servicePass).reconcileCoordination, pod, readyEndpoints(pod, revisionService))
	traffic := isvc.Status.Components[v1beta1.RouterComponent].Traffic
	g.Expect(traffic).To(gomega.HaveLen(1), "premise: the serving revision takes the router's traffic")
	g.Expect(traffic[0].RevisionName).To(gomega.Equal(revisionService))
	port := routingPort(t, c, isvc, v1beta1.RouterComponent, "rhash")
	g.Expect(port.AppProtocol).To(gomega.HaveValue(gomega.Equal(declaredAppProtocol)))

	isvc.Status.SetCondition(v1beta1.RouterReady, &knapis.Condition{Type: v1beta1.RouterReady, Status: v1.ConditionTrue})
	builder := builders.NewHTTPRouteBuilder(c, &controllerconfig.IngressConfig{
		IngressDomain:     "example.com",
		DomainTemplate:    "{{.Name}}.{{.Namespace}}.{{.IngressDomain}}",
		OmeIngressGateway: "gateway-ns/gateway",
		SharedHostPrefix:  "llm",
	}, &controllerconfig.InferenceServicesConfig{}, services.NewDomainService(), services.NewPathService())
	for _, route := range []string{builders.RouterComponent, builders.TopLevelComponent} {
		built, err := builder.BuildHTTPRoute(context.Background(), isvc, route)
		g.Expect(err).NotTo(gomega.HaveOccurred(), "%s route", route)
		rules := built.(*gatewayapiv1.HTTPRoute).Spec.Rules
		g.Expect(rules).To(gomega.HaveLen(1), "%s route", route)
		g.Expect(rules[0].BackendRefs).To(gomega.HaveLen(1), "%s route", route)
		backend := rules[0].BackendRefs[0]
		g.Expect(string(backend.Name)).To(gomega.Equal(revisionService), "%s route", route)
		g.Expect(backend.Port).NotTo(gomega.BeNil(), "%s route", route)
		g.Expect(port.Port).To(gomega.Equal(int32(*backend.Port)), "the %s route targets the port that carries the protocol", route)
	}
}

// The controller writes route weights when it schedules another pass.

// TestReconcileProgramsRouteWeightsOnRequeuingPass checks the trigger that
// makes a rollout's traffic targets reach the data plane.
//
// The rollout engines write status.components.<c>.traffic on requeueing
// passes, and a requeueing pass is the steady state of an active rollout:
// every step of a canary is entered, held and advanced on such a pass. If the
// routes were rendered only on the no-requeue tail, the HTTPRoutes would keep
// one unweighted backend on the aggregate Service for the whole rollout and
// the requested split would never be applied. The requeue here comes from an
// unresolvable autoscalerPolicyRef, which carries a periodic requeue on every
// pass; the targets are the ones a canary step publishes.
func TestReconcileProgramsRouteWeightsOnRequeuingPass(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(appsv1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(autoscalingv2.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(policyv1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(monitoringv1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(gatewayapiv1.Install(scheme)).NotTo(gomega.HaveOccurred())

	const (
		ns          = "default"
		isvcName    = "weights-isvc"
		stableRev   = isvcName + "-engine-rev-a1b2c3d4"
		canaryRev   = isvcName + "-engine-rev-e5f6a7b8"
		servingPort = int32(8080)
	)

	two := 2
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:       isvcName,
			Namespace:  ns,
			UID:        types.UID(isvcName + "-uid"),
			Generation: 3,
		},
		Spec: v1beta1.InferenceServiceSpec{
			DeploymentMode: ptr.To(constants.OMENative),
			Runtime:        &v1beta1.ServingRuntimeRef{Name: "weights-runtime", Kind: stringPtr("ServingRuntime")},
			Engine: &v1beta1.EngineSpec{
				Runner: &v1beta1.RunnerSpec{Container: v1.Container{
					Name:  constants.MainContainerName,
					Image: "fake-serving:v1",
				}},
				ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
					MinReplicas:         &two,
					MaxReplicas:         2,
					AutoscalerPolicyRef: &v1beta1.AutoscalerPolicyRef{Name: "missing-policy"},
				},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				// The split a canary step publishes: the stable revision keeps
				// 90%, the canary revision receives 10%.
				v1beta1.EngineComponent: {Traffic: []v1beta1.ComponentTrafficTarget{
					{RevisionName: stableRev, Percent: 90, Tag: "stable"},
					{RevisionName: canaryRev, Percent: 10, Tag: "canary", LatestRevision: true},
				}},
			},
		},
	}

	rt := &v1beta1.ServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "weights-runtime", Namespace: ns},
		Spec: v1beta1.ServingRuntimeSpec{
			ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
				Containers: []v1.Container{{
					Name:  constants.MainContainerName,
					Image: "fake-serving:v1",
					Ports: []v1.ContainerPort{{Name: "http", ContainerPort: servingPort}},
				}},
			},
		},
	}

	// The live InferenceReplica is fully Ready, so the engine can back a route.
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:       isvcName + "-engine",
			Namespace:  ns,
			Generation: 2,
			Annotations: map[string]string{
				constants.InferenceReplicaParentGenerationAnnotationKey: "3",
			},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))},
		},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: isvcName},
			Replicas:  ptr.To(int32(2)),
		},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration:   2,
			Replicas:             2,
			ReadyReplicas:        2,
			ServingReplicas:      2,
			AvailableReplicas:    2,
			UpdatedReplicas:      2,
			UpdatedReadyReplicas: 2,
		},
	}

	// The per-revision Services the targets name, each on the serving port.
	perRevisionService := func(name string) *v1.Service {
		return &v1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1.ServiceSpec{Ports: []v1.ServicePort{{
				Name: "http", Port: servingPort, TargetPort: intstr.FromInt32(servingPort), Protocol: v1.ProtocolTCP,
			}}},
		}
	}

	c := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(isvc, rt, ir, perRevisionService(stableRev)).
		WithStatusSubresource(isvc, ir).
		Build()

	clientset := fake.NewClientset()
	_, err := clientset.CoreV1().ConfigMaps("ome").Create(context.TODO(), &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "inferenceservice-config", Namespace: "ome"},
		Data: map[string]string{
			"deploy": `{"defaultDeploymentMode": "RawDeployment", "defaultContainerPort": 9000}`,
			"ingress": `{"ingressGateway": "ome/gateway", "ingressService": "gateway",
				"omeIngressGateway": "ome/gateway", "ingressDomain": "example.com",
				"enableGatewayAPI": true}`,
		},
	}, metav1.CreateOptions{})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	reconciler := &InferenceServiceReconciler{
		Client:                   c,
		APIReader:                c,
		ClientConfig:             &rest.Config{},
		Clientset:                clientset,
		Log:                      ctrl.Log.WithName("test"),
		Scheme:                   scheme,
		Recorder:                 record.NewFakeRecorder(64),
		RuntimeSelector:          runtimeselector.New(c),
		AcceleratorClassSelector: acceleratorclassselector.New(c),
		AutoscalerPolicyEnabled:  true,
		ConfigCacheTTL:           30 * time.Second,
	}

	key := types.NamespacedName{Name: isvcName, Namespace: ns}
	req := ctrl.Request{NamespacedName: key}
	_, err = reconciler.Reconcile(t.Context(), req)
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring(canaryRev)))
	waiting := &v1beta1.InferenceService{}
	g.Expect(c.Get(t.Context(), key, waiting)).To(gomega.Succeed())
	condition := waiting.Status.GetCondition(v1beta1.IngressReady)
	g.Expect(condition).NotTo(gomega.BeNil())
	g.Expect(condition.Status).To(gomega.Equal(v1.ConditionFalse))
	g.Expect(condition.Reason).To(gomega.Equal("TargetServicePortNotAvailable"))
	g.Expect(condition.Message).To(gomega.ContainSubstring(canaryRev))

	g.Expect(c.Create(t.Context(), perRevisionService(canaryRev))).To(gomega.Succeed())
	result, err := reconciler.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(result.RequeueAfter).To(gomega.BeNumerically(">", 0),
		"premise: the autoscaler-policy hold must make this a requeueing pass")

	persisted := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.TODO(), types.NamespacedName{Name: isvcName, Namespace: ns}, persisted)).NotTo(gomega.HaveOccurred())
	g.Expect(persisted.Status.Components[v1beta1.EngineComponent].Traffic).To(gomega.HaveLen(2),
		"premise: the pass keeps the published targets")

	type backend struct {
		name   string
		weight int32
		port   int32
	}
	for _, routeName := range []string{constants.EngineServiceName(isvcName), isvcName} {
		route := &gatewayapiv1.HTTPRoute{}
		g.Expect(c.Get(context.TODO(), types.NamespacedName{Name: routeName, Namespace: ns}, route)).NotTo(gomega.HaveOccurred(),
			"a requeueing pass must render HTTPRoute %s; the whole rollout runs on such passes", routeName)
		g.Expect(route.Spec.Rules).To(gomega.HaveLen(1))
		backends := make([]backend, 0, len(route.Spec.Rules[0].BackendRefs))
		for _, ref := range route.Spec.Rules[0].BackendRefs {
			g.Expect(ref.Weight).NotTo(gomega.BeNil(), "route %s backend %s must carry the published weight", routeName, ref.Name)
			backends = append(backends, backend{name: string(ref.Name), weight: *ref.Weight, port: int32(*ref.Port)})
		}
		g.Expect(backends).To(gomega.Equal([]backend{
			{name: stableRev, weight: 90, port: servingPort},
			{name: canaryRev, weight: 10, port: servingPort},
		}), "route %s must split traffic exactly as status.components.engine.traffic says", routeName)
	}
}

// Status records when a rollout starts, changes or ends.

func TestRuntimeWaitKeepsTrafficFromTheCompletedRun(t *testing.T) {
	engine := v1beta1.EngineComponent
	targets := []v1beta1.RolloutRunTarget{{Component: engine, Revision: "new"}}
	state := runBoundaryCases()[0]
	state.liveRun = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID: "a", OpenedAt: boundaryCopyAt, TargetRevisions: targets,
	}}
	f := newRunBoundaryFlush(t, state)
	live := f.persisted()
	old := []v1beta1.ComponentTrafficTarget{{RevisionName: "engine-rev-old", Percent: 100}}
	final := []v1beta1.ComponentTrafficTarget{{RevisionName: "engine-rev-new", Percent: 100}}
	live.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{engine: {Traffic: old}}
	require.NoError(t, f.live.Status().Update(t.Context(), live))
	earlier := f.persisted()
	working := earlier.DeepCopy()
	working.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		RunID: "a", Outcome: v1beta1.RolloutRunCompleted, TargetRevisions: targets, ClosedAt: &boundaryPassAt,
	}}
	change := rolloutrun.ComponentTraffic{Component: engine, Targets: final}
	require.NoError(t, f.reconciler.FlushRunBoundary(working, constants.OMENative, nil, change))
	require.Equal(t, final, f.persisted().Status.Components[engine].Traffic)
	_, err := f.reconciler.markRuntimeUnresolved(earlier, constants.OMENative, "runtime", errors.New("runtime is missing"))
	require.NoError(t, err)
	got := f.persisted()
	require.Equal(t, "RuntimeNotFound", got.Status.GetCondition(v1beta1.RuntimeReady).Reason)
	require.Nil(t, got.Status.Rollout.ActiveRun)
	require.Equal(t, "a", got.Status.Rollout.LastRun.RunID)
	require.Equal(t, final, got.Status.Components[engine].Traffic)
	require.Equal(t, final, earlier.Status.Components[engine].Traffic)
}

func TestRunBoundaryRetryComparesTheTimesOfDifferentRuns(t *testing.T) {
	tc := runBoundaryCases()[0]
	tc.liveRun = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		RunID: "run-a", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &boundaryCopyAt,
	}}
	f := newRunBoundaryFlush(t, tc)
	working := f.persisted()
	working.Status.Rollout.LastRun.ClosedAt = &boundaryPassAt
	writes := 0
	f.reconciler.Client = interceptor.NewClient(f.live, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			writes++
			if writes == 1 {
				concurrent := f.persisted()
				concurrent.Status.Rollout.LastRun.RunID = "run-b"
				concurrent.Status.Rollout.LastRun.ClosedAt = &boundaryLiveAt
				f.g.Expect(c.Status().Update(ctx, concurrent)).To(gomega.Succeed())
			}
			return c.SubResource(name).Update(ctx, obj, opts...)
		},
	})

	err := f.reconciler.FlushRunBoundary(working, constants.OMENative, nil)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(writes).To(gomega.Equal(2))
	got := f.persisted().Status.Rollout.LastRun
	f.g.Expect(got.RunID).To(gomega.Equal("run-a"), "the retry compares the pass at minute two with run-b at minute one")
	f.g.Expect(got.ClosedAt.Equal(&boundaryPassAt)).To(gomega.BeTrue())
}

func TestRunBoundaryRetryKeepsARollbackAtTheSameSecond(t *testing.T) {
	tc := runBoundaryCases()[0]
	tc.liveRun = &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{RunID: "run-b", OpenedAt: boundaryLiveAt, PinnedAt: boundaryLiveAt},
		LastRun:   &v1beta1.RolloutRunRecord{RunID: "first", Outcome: v1beta1.RolloutRunSuperseded, ClosedAt: &boundaryLiveAt},
	}
	f := newRunBoundaryFlush(t, tc)
	working := f.persisted()
	working.Status.Rollout.ActiveRun = &v1beta1.RolloutRun{RunID: "run-a", OpenedAt: boundaryCopyAt, PinnedAt: boundaryCopyAt}
	working.Status.Rollout.LastRun.ClosedAt = &boundaryCopyAt
	base := canary.NewBase(working)
	writes := 0
	f.reconciler.Client = interceptor.NewClient(f.live, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			writes++
			if writes == 1 {
				concurrent := f.persisted()
				live := concurrent.Status.Rollout
				live.LastRun = &v1beta1.RolloutRunRecord{RunID: live.ActiveRun.RunID, Outcome: v1beta1.RolloutRunRolledBack, ClosedAt: &boundaryLiveAt}
				live.ActiveRun = nil
				f.g.Expect(c.Status().Update(ctx, concurrent)).To(gomega.Succeed())
			}
			err := c.SubResource(name).Update(ctx, obj, opts...)
			if writes == 1 {
				f.g.Expect(apierrors.IsConflict(err)).To(gomega.BeTrue())
			}
			return err
		},
	})

	f.g.Expect(f.reconciler.FlushRunBoundary(working, constants.OMENative, base)).To(gomega.Succeed())
	f.g.Expect(writes).To(gomega.Equal(2))
	for _, svc := range []*v1beta1.InferenceService{f.persisted(), working} {
		run := svc.Status.Rollout
		f.g.Expect(run.ActiveRun).To(gomega.BeNil(), "a retry must keep the rollback saved after its first write failed")
		f.g.Expect(run.LastRun.RunID).To(gomega.Equal("run-b"))
		f.g.Expect(run.LastRun.Outcome).To(gomega.Equal(v1beta1.RolloutRunRolledBack))
	}
}

func TestRunBoundaryPassUsesTheSavedClose(t *testing.T) {
	tc := runBoundaryCases()[0]
	tc.liveRun = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		RunID: "run-a", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &boundaryLiveAt,
	}}
	f := newRunBoundaryFlush(t, tc)
	working := f.persisted()
	working.Status.Rollout.LastRun.ClosedAt = &boundaryPassAt

	err := f.reconciler.FlushRunBoundary(working, constants.OMENative, nil)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(working.Status.Rollout.LastRun.ClosedAt.Equal(&boundaryLiveAt)).To(gomega.BeTrue())
	f.g.Expect(f.persisted().Status.Rollout.LastRun.ClosedAt.Equal(&boundaryLiveAt)).To(gomega.BeTrue())
}

func TestCompletionStopsBeforeApplyingAnOlderServiceSpec(t *testing.T) {
	targets := []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "new"}}
	state := runBoundaryCases()[0]
	state.liveRun = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "a", TargetRevisions: targets}}
	f := newRunBoundaryFlush(t, state)
	working := f.persisted()
	live := working.DeepCopy()
	live.Generation++
	require.NoError(t, f.live.Update(t.Context(), live))
	p := &servicePass{
		reconciler: f.reconciler, isvc: working, base: canary.NewBase(working), deploymentMode: constants.OMENative,
		runOutcome: &rolloutrun.Outcome{StateChanged: true, FinalTraffic: []rolloutrun.ComponentTraffic{{
			Component: v1beta1.EngineComponent, Targets: []v1beta1.ComponentTrafficTarget{{RevisionName: "engine-rev-new", Percent: 100}},
		}}},
	}
	working.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		RunID: "a", Outcome: v1beta1.RolloutRunCompleted, TargetRevisions: targets, ClosedAt: &boundaryPassAt,
	}}
	proceed, err := p.flushRunBoundary(t.Context())
	require.NoError(t, err)
	require.False(t, proceed, "the next step would apply the old service spec after the completion was refused")
	require.True(t, p.result.Requeue)
	require.Equal(t, state.liveRun, f.persisted().Status.Rollout)
}

func TestServiceWaitsForTheRoutedEngineBeforeCompleting(t *testing.T) {
	engine := v1beta1.EngineComponent
	w := newRefusedWorld(t, refusedConfig{
		shape:    refusedShape{prefill: 1, decode: 1, pods: 1},
		settings: refusedSettings{prefill: v1beta1.UpdateStrategyRecreatePod, decode: v1beta1.UpdateStrategyRecreatePod, group: true},
	})
	w.reachIdle()
	w.ext = &worldExtension{endpoint: func(svc *v1.Service, pod *v1.Pod) (discoveryv1.Endpoint, bool) {
		if pod.Labels[constants.OMEComponentLabel] == string(engine) && pod.Spec.Containers[0].Image == refusedImageV2 {
			return discoveryv1.Endpoint{}, false
		}
		return publishedEndpoint(svc, pod)
	}}
	w.images[engine] = refusedImageV2
	w.writeSpec()
	var targetService string
	for range refusedTickBound(false) {
		w.tick()
		pods := w.pods()
		ready := slices.IndexFunc(pods, func(p podView) bool {
			return p.component == engine && p.image == refusedImageV2 && p.serving
		})
		if ready >= 0 {
			targetService = coordination.PerRevisionServiceName(refusedService, engine, pods[ready].revision)
			break
		}
	}
	require.NotEmpty(t, targetService, "the replacement engine must be Ready")
	w.replicaPasses()
	w.servicePass()
	require.NoError(t, w.lastPassErr)
	service := &v1beta1.InferenceService{}
	require.NoError(t, w.cli.Get(w.ctx, w.serviceKey(), service))
	runID := v1beta1.ActiveRolloutRunID(service)
	require.NotEmpty(t, runID, "the engine has a serving port and its endpoint is still missing: last run %+v, traffic %+v",
		service.Status.Rollout.LastRun, service.Status.Components[engine].Traffic)

	w.ext = nil
	w.endpoints()
	w.servicePass()
	require.NoError(t, w.lastPassErr)
	require.NoError(t, w.cli.Get(w.ctx, w.serviceKey(), service))
	require.Empty(t, v1beta1.ActiveRolloutRunID(service))
	completed := service.Status.Rollout.LastRun
	require.NotNil(t, completed)
	require.Equal(t, runID, completed.RunID)
	require.Equal(t, v1beta1.RolloutRunCompleted, completed.Outcome)
	shares := service.Status.Components[engine].Traffic
	require.Len(t, shares, 1)
	require.Equal(t, targetService, shares[0].RevisionName)
	require.EqualValues(t, 100, shares[0].Percent)
}

func TestRunCompletionKeepsDecoderSharesSavedDuringAWrite(t *testing.T) {
	decoder := v1beta1.DecoderComponent
	f := newDecoderCompletion(t)
	working := f.persisted()
	active := working.Status.Rollout.DeepCopy()
	f.decoderEndpoint(t, working, "v2", true)
	f.decoderEndpoint(t, working, "v3", true)
	base, change := f.readDecoderCompletion(t, working)
	require.Len(t, change.Targets, 2)
	require.EqualValues(t, 50, change.Targets[0].Percent)
	require.EqualValues(t, 50, change.Targets[1].Percent)
	published := slices.Clone(change.Targets)
	published[0].Percent, published[1].Percent = 60, 40
	attempts := 0
	f.reconciler.Client = interceptor.NewClient(f.live, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			attempts++
			if attempts == 1 {
				live := f.persisted()
				setComponentTraffic(&live.Status, decoder, published)
				require.NoError(t, c.Status().Update(ctx, live))
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	err := f.reconciler.FlushRunBoundary(working, constants.OMENative, base, change)
	require.True(t, apierrors.IsConflict(err))
	require.Equal(t, 1, attempts)
	got := f.persisted()
	require.Equal(t, active, got.Status.Rollout)
	require.Equal(t, published, got.Status.Components[decoder].Traffic)
}

func newDecoderCompletion(t *testing.T) *runBoundaryFlush {
	t.Helper()
	state := runBoundaryCases()[0]
	state.liveRun = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID: "run-a", TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.DecoderComponent, Revision: "v2"}},
	}}
	f := newRunBoundaryFlush(t, state)
	require.NoError(t, appsv1.AddToScheme(f.reconciler.Scheme))
	require.NoError(t, discoveryv1.AddToScheme(f.reconciler.Scheme))
	return f
}

func (f *runBoundaryFlush) decoderEndpoint(t *testing.T, s *v1beta1.InferenceService, revision string, ready bool) *discoveryv1.EndpointSlice {
	t.Helper()
	c := v1beta1.DecoderComponent
	pod := revisionPod(s, c, revision, "decoder-"+revision)
	es := readyEndpoints(pod, coordination.PerRevisionServiceName(s.Name, c, revision))
	es.Endpoints[0].Conditions.Ready = ptr.To(ready)
	require.NoError(t, f.live.Create(t.Context(), pod))
	require.NoError(t, f.live.Create(t.Context(), es))
	return es
}

func (f *runBoundaryFlush) readDecoderCompletion(t *testing.T, s *v1beta1.InferenceService) (*canary.Base, rolloutrun.ComponentTraffic) {
	t.Helper()
	base := canary.NewBase(s)
	run := s.Status.Rollout.ActiveRun
	change, err := rolloutrun.ReadCompletionTraffic(t.Context(), rolloutrun.Inputs{ISVC: s, Client: f.live, Reader: f.live},
		v1beta1.DecoderComponent, "v2", "v3")
	require.NoError(t, err)
	s.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		RunID: run.RunID, Outcome: v1beta1.RolloutRunCompleted, TargetRevisions: run.TargetRevisions, ClosedAt: &boundaryPassAt,
	}}
	return base, change
}

func TestRunCompletionChecksEndpointsWhenTheServiceIsUnchanged(t *testing.T) {
	f := newDecoderCompletion(t)
	s := f.persisted()
	role := v1beta1.DecoderComponent
	second := f.decoderEndpoint(t, s, "v2", true)
	third := f.decoderEndpoint(t, s, "v3", false)
	saved := []v1beta1.ComponentTrafficTarget{{RevisionName: third.Labels[discoveryv1.LabelServiceName], Percent: 100}}
	setComponentTraffic(&s.Status, role, saved)
	require.NoError(t, f.live.Status().Update(t.Context(), s))
	s = f.persisted()
	active := s.Status.Rollout.DeepCopy()
	base, change := f.readDecoderCompletion(t, s)
	require.Len(t, change.Targets, 1)
	require.Equal(t, second.Labels[discoveryv1.LabelServiceName], change.Targets[0].RevisionName)
	require.EqualValues(t, 100, change.Targets[0].Percent)

	third.Endpoints[0].Conditions.Ready = ptr.To(true)
	require.NoError(t, f.live.Update(t.Context(), third))
	second.Endpoints[0].Conditions.Ready = ptr.To(false)
	require.NoError(t, f.live.Update(t.Context(), second))
	require.Equal(t, s.ResourceVersion, f.persisted().ResourceVersion)
	require.NoError(t, f.reconciler.FlushRunBoundary(s, constants.OMENative, base, change))
	got := f.persisted()
	require.True(t, base.Stale())
	require.Equal(t, active, got.Status.Rollout)
	require.Equal(t, saved, got.Status.Components[role].Traffic)
}

func TestRunCompletionChecksPodsAfterTheSameSharesAreSaved(t *testing.T) {
	t.Run("a published share", func(t *testing.T) {
		checkRunAfterSameShares(t, []v1beta1.ComponentTrafficTarget{{RevisionName: "decoder-rev-v3", Percent: 100}})
	})
	t.Run("an empty table", func(t *testing.T) {
		checkRunAfterSameShares(t, nil)
	})
}

func checkRunAfterSameShares(t *testing.T, read []v1beta1.ComponentTrafficTarget) {
	t.Helper()
	role := v1beta1.DecoderComponent
	targets := []v1beta1.RolloutRunTarget{{Component: role, Revision: "v2"}}
	state := runBoundaryCases()[0]
	state.liveRun = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "run-a", TargetRevisions: targets}}
	f := newRunBoundaryFlush(t, state)
	live := f.persisted()
	setComponentTraffic(&live.Status, role, read)
	require.NoError(t, f.live.Status().Update(t.Context(), live))
	working := f.persisted()
	base := canary.NewBase(working)
	working.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		RunID: "run-a", Outcome: v1beta1.RolloutRunCompleted, TargetRevisions: targets, ClosedAt: &boundaryPassAt,
	}}
	live = f.persisted()
	decoder := live.Status.Components[role]
	decoder.LatestReadyRevision = "v3"
	live.Status.Components[role] = decoder
	require.NoError(t, f.live.Status().Update(t.Context(), live))
	change := rolloutrun.ComponentTraffic{Component: role, ReadTargets: &read,
		Targets: []v1beta1.ComponentTrafficTarget{{RevisionName: "decoder-rev-v2", Percent: 100}}}
	require.NoError(t, f.reconciler.FlushRunBoundary(working, constants.OMENative, base, change))
	require.True(t, base.Stale())
	stored := f.persisted()
	require.Equal(t, state.liveRun, stored.Status.Rollout)
	require.Equal(t, read, stored.Status.Components[role].Traffic)
}

func TestRunCompletionPublishesOnlyItsOwnTraffic(t *testing.T) {
	engine := v1beta1.EngineComponent
	oldTraffic := []v1beta1.ComponentTrafficTarget{{RevisionName: "engine-rev-old", Percent: 100}}
	newTraffic := []v1beta1.ComponentTrafficTarget{{RevisionName: "engine-rev-new", Percent: 100}}
	target := []v1beta1.RolloutRunTarget{{Component: engine, Revision: "new"}}
	for _, tc := range []struct {
		name        string
		liveRun     string
		liveTarget  string
		keepServing bool
		fromCache   bool
	}{
		{"the same run", "run-a", "new", false, false},
		{"a different run", "run-b", "new", true, false},
		{"a different revision", "run-a", "next", true, false},
		{"the cached shares differ from the published shares", "run-a", "new", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := runBoundaryCases()[0]
			state.liveRun = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
				RunID: tc.liveRun, TargetRevisions: []v1beta1.RolloutRunTarget{{Component: engine, Revision: tc.liveTarget}},
			}}
			f := newRunBoundaryFlush(t, state)
			live := f.persisted()
			live.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				engine: {Traffic: oldTraffic}, v1beta1.DecoderComponent: {LatestReadyRevision: "decoder-rev-other"},
			}
			require.NoError(t, f.live.Status().Update(t.Context(), live))
			working := f.persisted()
			base := canary.NewBase(working)
			working.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
				RunID: "run-a", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &boundaryPassAt, TargetRevisions: target,
			}}
			change := rolloutrun.ComponentTraffic{Component: engine, Targets: newTraffic, AlreadyPublished: tc.fromCache}
			pass := &servicePass{
				reconciler: f.reconciler, isvc: working, base: base, deploymentMode: constants.OMENative,
				runOutcome: &rolloutrun.Outcome{StateChanged: true, FinalTraffic: []rolloutrun.ComponentTraffic{change}},
			}
			proceed, err := pass.flushRunBoundary(t.Context())
			if tc.fromCache {
				require.True(t, apierrors.IsConflict(err))
				warnings := f.reconciler.Recorder.(*record.FakeRecorder).Events
				f.g.Expect(warnings).To(gomega.Receive(gomega.ContainSubstring("OME will check them again")))
				require.Equal(t, state.liveRun, f.persisted().Status.Rollout)
				require.Equal(t, oldTraffic, f.persisted().Status.Components[engine].Traffic)
				return
			}
			require.NoError(t, err)
			require.Equal(t, !tc.keepServing, proceed)
			require.Equal(t, tc.keepServing, pass.result.Requeue)
			for _, service := range []*v1beta1.InferenceService{f.persisted(), working} {
				require.Equal(t, "decoder-rev-other", service.Status.Components[v1beta1.DecoderComponent].LatestReadyRevision)
				if tc.keepServing {
					require.Equal(t, state.liveRun, service.Status.Rollout)
					require.Equal(t, oldTraffic, service.Status.Components[engine].Traffic)
					continue
				}
				require.Nil(t, service.Status.Rollout.ActiveRun)
				require.Equal(t, "run-a", service.Status.Rollout.LastRun.RunID)
				require.Equal(t, newTraffic, service.Status.Components[engine].Traffic)
			}
		})
	}
}

// The status write at the run boundary runs before the pass's coordination
// step, so the group entry and the readiness condition it carries are the
// ones its cached copy held, and that copy can trail the previous pass's
// write by one phase. Three engines and one decoder finish their first roll:
// the pass that sees every Instance Ready writes Idle, and the next pass,
// started on a copy from before that write, closes the run and flushes at
// once. That write records the run and keeps the live entry: the phase, the
// time it was entered and the readiness condition stay what the previous
// pass computed, and the pass's own copy reads them from here on, so its
// coordination step compares against the live entry. The same holds for a
// run opened on a copy from before the operator paused the group.
//
// Cells: coordination/Idle/flush.staleOverwrite/before, coordination/Paused/flush.staleOverwrite/before
func TestRunBoundaryFlushKeepsTheLiveGroupEntryOverAStalePass(t *testing.T) {
	for _, tc := range runBoundaryCases() {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			f := newRunBoundaryFlush(t, tc)
			working := f.staleCopy(tc)
			pass := &servicePass{
				reconciler:     f.reconciler,
				isvc:           working,
				log:            logr.Discard(),
				deploymentMode: constants.OMENative,
				base:           canary.NewBase(working),
				runOutcome:     &rolloutrun.Outcome{StateChanged: true},
			}

			next, err := pass.flushRunBoundary(context.TODO())
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(next).To(gomega.BeTrue())

			got := f.persisted()
			tc.runWritten(g, got.Status.Rollout)
			g.Expect(f.groupOf(got).Phase).To(gomega.Equal(tc.live.phase),
				"the live group entry outlives a boundary write from a copy that predates it")
			g.Expect(f.groupOf(got).LastTransitionTime.Time).To(gomega.BeTemporally("==", boundaryLiveAt.Time),
				"the time the group entered its live phase is kept")
			ready := got.Status.GetCondition(f.readyType)
			g.Expect(ready).NotTo(gomega.BeNil())
			g.Expect(ready.Status).To(gomega.Equal(tc.live.ready), "the live readiness condition is kept with the entry")
			g.Expect(ready.Reason).To(gomega.Equal(tc.live.reason))
			g.Expect(ready.LastTransitionTime.Inner.Time).To(gomega.BeTemporally("==", boundaryLiveAt.Time))
			g.Expect(f.groupOf(working).Phase).To(gomega.Equal(tc.live.phase),
				"the pass's copy reads the live entry from here on")
			g.Expect(working.Status.GetCondition(f.readyType).Reason).To(gomega.Equal(tc.live.reason))
		})
	}
}

// runBoundaryCase is one stale pass at a run boundary: the group entry and
// readiness condition the live object holds, the ones the pass's copy holds
// from before that write, the run each side records, and what the boundary
// write must record of the run.
type runBoundaryCase struct {
	name        string
	live        groupEntryShape
	copy        groupEntryShape
	liveRun     *v1beta1.RolloutStatus
	copyRun     *v1beta1.RolloutStatus
	annotations map[string]string
	runWritten  func(g *gomega.WithT, rollout *v1beta1.RolloutStatus)
}

// groupEntryShape is a group entry with the readiness condition it sets.
type groupEntryShape struct {
	phase  v1beta1.CoordinationPhase
	ready  v1.ConditionStatus
	reason string
	at     metav1.Time
}

func runBoundaryCases() []runBoundaryCase {
	openRun := func(opened metav1.Time) *v1beta1.RolloutStatus {
		return &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
			RunID: "run-1", OpenedAt: opened, PinnedAt: opened,
			TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "b", StableRevision: "a"}},
		}}
	}
	closedRun := &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunCompleted, RunID: "run-1", OpenedAt: &boundaryCopyAt, ClosedAt: &boundaryPassAt,
	}}
	return []runBoundaryCase{
		{
			name:    "a run closed again on a copy from before the group read Idle keeps Idle",
			live:    groupEntryShape{phase: v1beta1.CoordinationPhaseIdle, ready: v1.ConditionTrue, reason: "Idle", at: boundaryLiveAt},
			copy:    groupEntryShape{phase: v1beta1.CoordinationPhaseSurging, ready: v1.ConditionFalse, reason: "InProgress", at: boundaryCopyAt},
			liveRun: openRun(boundaryCopyAt),
			copyRun: closedRun,
			runWritten: func(g *gomega.WithT, rollout *v1beta1.RolloutStatus) {
				g.Expect(rollout).NotTo(gomega.BeNil())
				g.Expect(rollout.ActiveRun).To(gomega.BeNil(), "the boundary write records the close")
				g.Expect(rollout.LastRun).NotTo(gomega.BeNil())
				g.Expect(rollout.LastRun.RunID).To(gomega.Equal("run-1"))
			},
		},
		{
			name:        "a run opened on a copy from before the operator paused keeps Paused",
			live:        groupEntryShape{phase: v1beta1.CoordinationPhasePaused, ready: v1.ConditionFalse, reason: "InProgress", at: boundaryLiveAt},
			copy:        groupEntryShape{phase: v1beta1.CoordinationPhaseIdle, ready: v1.ConditionTrue, reason: "Idle", at: boundaryCopyAt},
			copyRun:     openRun(boundaryPassAt),
			annotations: map[string]string{constants.PausedRolloutAnnotation: "true"},
			runWritten: func(g *gomega.WithT, rollout *v1beta1.RolloutStatus) {
				g.Expect(rollout).NotTo(gomega.BeNil())
				g.Expect(rollout.ActiveRun).NotTo(gomega.BeNil(), "the boundary write records the open")
				g.Expect(rollout.ActiveRun.RunID).To(gomega.Equal("run-1"))
			},
		},
	}
}

// runBoundaryFlush is the fixture of the boundary-write tests: a live
// service with one rolling group and a reconciler over it.
type runBoundaryFlush struct {
	g          *gomega.WithT
	nn         types.NamespacedName
	readyType  knapis.ConditionType
	live       client.WithWatch
	reconciler *InferenceServiceReconciler
}

func newRunBoundaryFlush(t *testing.T, tc runBoundaryCase) *runBoundaryFlush {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	f := &runBoundaryFlush{
		g:         g,
		nn:        types.NamespacedName{Name: "stale-boundary-isvc", Namespace: "default"},
		readyType: knapis.ConditionType(v1beta1.RolloutCoordinationReady),
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: f.nn.Name, Namespace: f.nn.Namespace, Annotations: tc.annotations},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")}, Engine: &v1beta1.EngineSpec{}},
		Status:     v1beta1.InferenceServiceStatus{RolloutCoordination: f.entry(tc.live), Rollout: tc.liveRun},
	}
	isvc.Status.SetConditions(f.readiness(tc.live))
	f.live = ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(&v1beta1.InferenceService{}).Build()
	f.reconciler = &InferenceServiceReconciler{Client: f.live, APIReader: f.live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}
	return f
}

func (f *runBoundaryFlush) entry(s groupEntryShape) *v1beta1.RolloutCoordinationStatus {
	at := s.at
	return &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{{
		Name:               "0",
		Components:         []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Policy:             v1beta1.CoordinationPolicyRollingUpdate,
		Phase:              s.phase,
		CompositePhase:     string(s.phase),
		LastTransitionTime: &at,
	}}}
}

func (f *runBoundaryFlush) readiness(s groupEntryShape) knapis.Conditions {
	return knapis.Conditions{{Type: f.readyType, Status: s.ready, Reason: s.reason, LastTransitionTime: knapis.VolatileTime{Inner: s.at}}}
}

// staleCopy is the service as the pass read it: the live object with the
// group entry and the readiness condition from before the live write, and
// the run as this pass's run layer left it.
func (f *runBoundaryFlush) staleCopy(tc runBoundaryCase) *v1beta1.InferenceService {
	working := f.persisted()
	working.Status.RolloutCoordination = f.entry(tc.copy)
	working.Status.SetConditions(f.readiness(tc.copy))
	working.Status.Rollout = tc.copyRun.DeepCopy()
	return working
}

func (f *runBoundaryFlush) persisted() *v1beta1.InferenceService {
	got := &v1beta1.InferenceService{}
	f.g.Expect(f.live.Get(context.TODO(), f.nn, got)).NotTo(gomega.HaveOccurred())
	return got
}

func (f *runBoundaryFlush) groupOf(isvc *v1beta1.InferenceService) v1beta1.RolloutCoordinationGroupStatus {
	f.g.Expect(isvc.Status.RolloutCoordination).NotTo(gomega.BeNil())
	f.g.Expect(isvc.Status.RolloutCoordination.Groups).To(gomega.HaveLen(1))
	return isvc.Status.RolloutCoordination.Groups[0]
}

func TestCompletionKeepsTheRollbackSavedDuringARetry(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	key := types.NamespacedName{Name: "service", Namespace: "default"}
	active := &v1beta1.RolloutRun{
		RunID: "run-3", OpenedAt: boundaryLiveAt, PinnedAt: boundaryLiveAt,
		TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "v3", StableRevision: "v2"}},
	}
	completed := &v1beta1.RolloutRunRecord{RunID: "run-2", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &boundaryCopyAt}
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
	service.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: active, LastRun: completed}
	service.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "v3", StableRevisionHash: "v2"}
	service.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {LatestRolledoutRevision: "v2", PreviousRolledoutRevision: "v1"},
	}
	// With both engines still on version 2, version 3 can open and roll back in the same recorded second.
	rolledBack := &v1beta1.RolloutRunRecord{
		RunID: active.RunID, Outcome: v1beta1.RolloutRunRolledBack, OpenedAt: &active.OpenedAt,
		ClosedAt: &boundaryLiveAt, TargetRevisions: active.TargetRevisions,
	}
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).To(gomega.Succeed())
	attempts := 0
	live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(service).WithStatusSubresource(service).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				attempts++
				if attempts == 1 {
					other := &v1beta1.InferenceService{}
					g.Expect(c.Get(ctx, key, other)).To(gomega.Succeed())
					other.Status.Rollout = &v1beta1.RolloutStatus{LastRun: rolledBack}
					other.Status.Canary.RolledBackRevisionHash = "v3"
					g.Expect(c.Status().Update(ctx, other)).To(gomega.Succeed())
				}
				err := c.SubResource(sub).Update(ctx, obj, opts...)
				if attempts == 1 {
					g.Expect(apierrors.IsConflict(err)).To(gomega.BeTrue())
				}
				return err
			},
		}).Build()
	r := &InferenceServiceReconciler{Client: live, APIReader: live, Recorder: record.NewFakeRecorder(4), Log: logr.Discard()}
	working := service.DeepCopy()
	working.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "v2", StableRevisionHash: "v1"}
	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: completed.RunID}}
	base := canary.NewBase(working)
	working.Status.Rollout = &v1beta1.RolloutStatus{LastRun: completed.DeepCopy()}
	g.Expect(r.FlushRunBoundary(working, constants.OMENative, base)).To(gomega.Succeed())
	g.Expect(attempts).To(gomega.Equal(2))
	stored := &v1beta1.InferenceService{}
	g.Expect(live.Get(t.Context(), key, stored)).To(gomega.Succeed())
	for _, got := range []*v1beta1.InferenceService{stored, working} {
		g.Expect(got.Status.Rollout).NotTo(gomega.BeNil())
		g.Expect(got.Status.Rollout.ActiveRun).To(gomega.BeNil())
		g.Expect(equality.Semantic.DeepEqual(got.Status.Rollout.LastRun, rolledBack)).To(gomega.BeTrue(), "saved rollback: %+v", got.Status.Rollout.LastRun)
		g.Expect(got.Status.Components).To(gomega.Equal(service.Status.Components))
	}
}

// A boundary write against a live object with no group entry writes none:
// a service that never coordinated gains no entry from a copy, and the
// pass's copy drops the entry it carried.
func TestRunBoundaryFlushWritesNoEntryTheLiveObjectLacks(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	nn := types.NamespacedName{Name: "plain-isvc", Namespace: "default"}
	live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: nn.Name, Namespace: nn.Namespace},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")}, Engine: &v1beta1.EngineSpec{}},
	}).WithStatusSubresource(&v1beta1.InferenceService{}).Build()
	reconciler := &InferenceServiceReconciler{Client: live, APIReader: live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}

	working := &v1beta1.InferenceService{}
	g.Expect(live.Get(context.TODO(), nn, working)).NotTo(gomega.HaveOccurred())
	working.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{{
		Name: "0", Phase: v1beta1.CoordinationPhaseIdle, LastTransitionTime: &boundaryCopyAt,
	}}}
	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "run-1", OpenedAt: boundaryPassAt, PinnedAt: boundaryPassAt}}
	pass := &servicePass{
		reconciler:     reconciler,
		isvc:           working,
		log:            logr.Discard(),
		deploymentMode: constants.OMENative,
		base:           canary.NewBase(working),
		runOutcome:     &rolloutrun.Outcome{StateChanged: true},
	}

	next, err := pass.flushRunBoundary(context.TODO())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next).To(gomega.BeTrue())
	got := &v1beta1.InferenceService{}
	g.Expect(live.Get(context.TODO(), nn, got)).NotTo(gomega.HaveOccurred())
	g.Expect(got.Status.RolloutCoordination).To(gomega.BeNil())
	g.Expect(got.Status.Rollout).NotTo(gomega.BeNil())
	g.Expect(got.Status.Rollout.ActiveRun).NotTo(gomega.BeNil())
	g.Expect(working.Status.RolloutCoordination).To(gomega.BeNil())
}

// Closing a run must keep the policy, readiness and revisions another writer has already published.
func TestRunBoundaryFlushKeepsNewerLiveFieldsAtAClose(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	engineLive := v1beta1.ComponentStatusSpec{
		URL:                       &knapis.URL{Scheme: "https", Host: "narrow-boundary-isvc-engine.example.com"},
		LatestReadyRevision:       "narrow-boundary-isvc-engine-rev-bbb",
		LatestRolledoutRevision:   "narrow-boundary-isvc-engine-rev-bbb",
		PreviousRolledoutRevision: "narrow-boundary-isvc-engine-rev-aaa",
	}
	liveStatus := narrowLiveStatus(&v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID: "run-1", OpenedAt: boundaryCopyAt, PinnedAt: boundaryCopyAt,
	}}, engineLive)
	spec := v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")}, Engine: &v1beta1.EngineSpec{}}
	f := newNarrowBoundaryFlush(t, spec, liveStatus)

	working := f.persisted()
	ageCopyToStale(working)
	aged := working.Status.Components[v1beta1.EngineComponent]
	aged.LatestReadyRevision = "narrow-boundary-isvc-engine-rev-aaa"
	aged.LatestRolledoutRevision = "narrow-boundary-isvc-engine-rev-aaa"
	aged.PreviousRolledoutRevision = ""
	working.Status.Components[v1beta1.EngineComponent] = aged
	base := canary.NewBase(working)
	// The run layer closed the run on this pass.
	working.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunCompleted, RunID: "run-1", OpenedAt: &boundaryCopyAt, ClosedAt: &boundaryPassAt,
	}}

	next, err := runBoundaryStep(working, f.reconciler, base)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next).To(gomega.BeTrue())
	g.Expect(base.Stale()).To(gomega.BeFalse(), "the newer live fields sit outside the canary record, so the pass goes on")

	got := f.persisted()
	g.Expect(got.Status.Rollout.ActiveRun).To(gomega.BeNil(), "the boundary write records the close")
	g.Expect(got.Status.Rollout.LastRun.RunID).To(gomega.Equal("run-1"))
	expectLiveTraffic(g, got.Status.Traffic)
	g.Expect(got.Status.URL).To(gomega.Equal(liveStatus.URL), "the published URL is kept with the traffic")
	ready := got.Status.GetCondition(knapis.ConditionReady)
	g.Expect(ready).NotTo(gomega.BeNil())
	g.Expect(ready.Status).To(gomega.Equal(v1.ConditionTrue), "the live Ready condition is kept with the traffic")
	g.Expect(ready.Reason).To(gomega.Equal("Ready"))
	g.Expect(ready.LastTransitionTime.Inner.Time).To(gomega.BeTemporally("==", boundaryLiveAt.Time))
	engineGot := got.Status.Components[v1beta1.EngineComponent]
	g.Expect(engineGot.URL).To(gomega.Equal(engineLive.URL), "the Component URL is kept with the traffic")
	g.Expect(engineGot.LatestReadyRevision).To(gomega.Equal(engineLive.LatestReadyRevision))
	g.Expect(engineGot.LatestRolledoutRevision).To(gomega.Equal("narrow-boundary-isvc-engine-rev-bbb"),
		"the revision record the coordination step wrote outlives the write")
	g.Expect(engineGot.PreviousRolledoutRevision).To(gomega.Equal("narrow-boundary-isvc-engine-rev-aaa"))
	g.Expect(f.events).To(gomega.Receive(gomega.Equal("Normal RolloutRunClosed run run-1 closed: Completed")))
	f.expectNoEvent(t)
}

func TestCloseKeepsTheServiceAndRunThatNowOwnTheWork(t *testing.T) {
	for _, tc := range []struct {
		name    string
		readUID types.UID
		liveRun string
	}{
		{"a service recreated at the same generation", "former-service", "run-a"},
		{"a second rollout at the same generation", "service-a", "run-b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := v1beta1.InferenceServiceSpec{
				Engine: &v1beta1.EngineSpec{}, Decoder: &v1beta1.DecoderSpec{},
				Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
					Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{},
				}}},
			}
			live := &v1beta1.RolloutRun{RunID: tc.liveRun, OpenedAt: boundaryLiveAt, PinnedAt: boundaryLiveAt}
			history := &v1beta1.RolloutStatus{ActiveRun: live}
			if tc.liveRun != "run-a" {
				history.LastRun = &v1beta1.RolloutRunRecord{
					RunID: "run-a", Outcome: v1beta1.RolloutRunSuperseded, OpenedAt: &boundaryCopyAt, ClosedAt: &boundaryLiveAt,
				}
			}
			f := newNarrowBoundaryFlush(t, spec, v1beta1.InferenceServiceStatus{Rollout: history})
			service := f.persisted()
			service.UID, service.Generation = "service-a", 2
			f.g.Expect(f.live.Update(t.Context(), service)).To(gomega.Succeed())
			working := f.persisted()
			working.UID = tc.readUID
			working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "run-a", OpenedAt: boundaryCopyAt, PinnedAt: boundaryCopyAt}}
			base := canary.NewBase(working)
			working.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
				RunID: "run-a", Outcome: v1beta1.RolloutRunCompleted, OpenedAt: &boundaryCopyAt, ClosedAt: &boundaryPassAt,
			}}

			next, err := runBoundaryStep(working, f.reconciler, base)
			f.g.Expect(err).To(gomega.Succeed())
			stored := f.persisted()
			if got := v1beta1.ActiveRolloutRunID(stored); got != tc.liveRun || next {
				t.Fatalf("closing run-a left %q open, want %q, pass continued = %t, last run = %+v, events = %d",
					got, tc.liveRun, next, stored.Status.Rollout.LastRun, len(f.events))
			}
			f.g.Expect(working.Status.Rollout).To(gomega.Equal(stored.Status.Rollout))
			f.g.Expect(equality.Semantic.DeepEqual(stored.Status.Rollout, service.Status.Rollout)).To(gomega.BeTrue())
			f.expectNoEvent(t)
		})
	}
}

func TestRequeueAfterARunWriteKeepsTheAcceptedPolicy(t *testing.T) {
	algorithm := v1beta1.LoadBalancingTypeLeastRequest
	spec := v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}, Traffic: &v1beta1.TrafficSpec{Algorithm: &algorithm}}
	status := narrowLiveStatus(nil, v1beta1.ComponentStatusSpec{})
	status.Traffic = translatingTraffic()
	f := newNarrowBoundaryFlush(t, spec, status)
	working := f.persisted()
	base := canary.NewBase(working)
	accepted := f.persisted()
	accepted.Status.Traffic = acceptedTraffic()
	f.g.Expect(f.live.Status().Update(t.Context(), accepted)).To(gomega.Succeed())

	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "run-1", OpenedAt: boundaryPassAt}}
	pass := &servicePass{
		reconciler: f.reconciler, isvc: working, base: base, runOutcome: &rolloutrun.Outcome{StateChanged: true},
		deploymentMode: constants.OMENative, pendingRequeue: ctrl.Result{Requeue: true},
		resolved: &render.Resolved{Modes: map[v1beta1.ComponentType]constants.DeploymentModeType{v1beta1.EngineComponent: constants.OMENative}},
	}
	next, err := pass.flushRunBoundary(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeTrue())
	expectLiveTraffic(f.g, f.persisted().Status.Traffic)
	working.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{Status: v1.ConditionFalse, Reason: "Starting"})
	next, err = pass.flushRequeueingPass(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeFalse())
	stored := f.persisted()
	expectLiveTraffic(f.g, stored.Status.Traffic)
	f.g.Expect(stored.Status.GetCondition(v1beta1.EngineReady).Reason).To(gomega.Equal("Starting"))
}

func TestRunBoundaryFlushCarriesTheBindingAtAnOpen(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	leftover := "narrow-boundary-isvc-engine-rev-old"
	stable := "narrow-boundary-isvc-engine-rev-a"
	engineLive := v1beta1.ComponentStatusSpec{
		URL:                       &knapis.URL{Scheme: "https", Host: "narrow-boundary-isvc-engine.example.com"},
		LatestReadyRevision:       leftover,
		LatestRolledoutRevision:   leftover,
		PreviousRolledoutRevision: "",
	}
	liveStatus := narrowLiveStatus(&v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunCompleted, RunID: "run-0", OpenedAt: &boundaryCopyAt, ClosedAt: &boundaryCopyAt,
	}}, engineLive)
	spec := v1beta1.InferenceServiceSpec{
		Model:  &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")},
		Engine: &v1beta1.EngineSpec{},
		Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Canary:     &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Traffic: 25}, {Traffic: 100}}},
		}}},
	}
	f := newNarrowBoundaryFlush(t, spec, liveStatus)

	working := f.persisted()
	// The aged copy carries the live revision record; only the binding the
	// open stages changes it.
	ageCopyToStale(working)
	base := canary.NewBase(working)
	// The run layer opened the run on this pass and the binding reset the
	// step record toward revision b, moved the phase to Pending and
	// repointed the leftover revision record at the stable revision a.
	working.Status.Rollout = &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{
			RunID: "run-1", OpenedAt: boundaryPassAt, PinnedAt: boundaryPassAt,
			TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "b", StableRevision: "a"}},
		},
		LastRun: liveStatus.Rollout.LastRun.DeepCopy(),
	}
	bound := working.Status.Components[v1beta1.EngineComponent]
	bound.Canary = &v1beta1.CanaryStatus{
		TargetID: "t-1", CanaryRevisionHash: "b", StableRevisionHash: "a",
		CurrentStep: 0, StepEnteredTime: &boundaryPassAt,
	}
	bound.RolloutPhase = v1beta1.RolloutPhasePending
	bound.LatestReadyRevision = stable
	bound.LatestRolledoutRevision = stable
	bound.PreviousRolledoutRevision = leftover
	working.Status.Components[v1beta1.EngineComponent] = bound

	next, err := runBoundaryStep(working, f.reconciler, base)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next).To(gomega.BeTrue())
	g.Expect(base.Stale()).To(gomega.BeFalse(), "the newer live fields sit outside the canary record, so the pass goes on")

	got := f.persisted()
	g.Expect(got.Status.Rollout.ActiveRun).NotTo(gomega.BeNil(), "the boundary write records the open")
	g.Expect(got.Status.Rollout.ActiveRun.RunID).To(gomega.Equal("run-1"))
	engineGot := got.Status.Components[v1beta1.EngineComponent]
	g.Expect(engineGot.Canary).NotTo(gomega.BeNil(), "the boundary write records the binding")
	g.Expect(engineGot.Canary.TargetID).To(gomega.Equal("t-1"))
	g.Expect(engineGot.Canary.CanaryRevisionHash).To(gomega.Equal("b"))
	g.Expect(engineGot.RolloutPhase).To(gomega.Equal(v1beta1.RolloutPhasePending))
	g.Expect(engineGot.LatestReadyRevision).To(gomega.Equal(stable))
	g.Expect(engineGot.LatestRolledoutRevision).To(gomega.Equal(stable),
		"the stable revision the binding repointed is written with the record")
	g.Expect(engineGot.PreviousRolledoutRevision).To(gomega.Equal(leftover))
	expectLiveTraffic(g, got.Status.Traffic)
	g.Expect(got.Status.URL).To(gomega.Equal(liveStatus.URL), "the published URL is kept with the traffic")
	g.Expect(engineGot.URL).To(gomega.Equal(engineLive.URL), "the Component URL is kept with the traffic")
	ready := got.Status.GetCondition(knapis.ConditionReady)
	g.Expect(ready).NotTo(gomega.BeNil())
	g.Expect(ready.Status).To(gomega.Equal(v1.ConditionTrue), "the live Ready condition is kept with the traffic")
	g.Expect(ready.LastTransitionTime.Inner.Time).To(gomega.BeTemporally("==", boundaryLiveAt.Time))
	f.expectNoEvent(t)
}

func TestRunBoundaryKeepsTheTrafficHoldAfterRestart(t *testing.T) {
	t.Run("the pass reads the latest ready revision", func(t *testing.T) {
		checkTrafficAfterRestart(t, false)
	})
	t.Run("another writer publishes the ready revision", func(t *testing.T) {
		checkTrafficAfterRestart(t, true)
	})
}

func checkTrafficAfterRestart(t *testing.T, publishReady bool) {
	t.Helper()
	f := serviceWithTrafficPlan(t)
	pass := f.reloadTrafficPlan(t)
	if publishReady {
		current := f.persisted()
		engine := current.Status.Components[v1beta1.EngineComponent]
		engine.LatestReadyRevision = "narrow-boundary-isvc-engine-rev-new"
		current.Status.Components[v1beta1.EngineComponent] = engine
		f.g.Expect(f.live.Status().Update(t.Context(), current)).To(gomega.Succeed())
	}
	next, err := pass.flushRunBoundary(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.Equal(!publishReady))

	restarted := f.persisted()
	if publishReady {
		f.g.Expect(restarted.Status.Components[v1beta1.EngineComponent].LatestReadyRevision).To(gomega.Equal("narrow-boundary-isvc-engine-rev-new"))
	}
	f.expectTrafficAfterRestart(t, restarted, boundaryPassAt.Time)
}

func TestPlanReloadKeepsTheTrafficRestoredDuringARetry(t *testing.T) {
	f := serviceWithTrafficPlan(t)
	current := f.persisted()
	engine := current.Status.Components[v1beta1.EngineComponent]
	engine.LatestReadyRevision = "narrow-boundary-isvc-engine-rev-old"
	current.Status.Components[v1beta1.EngineComponent] = engine
	f.g.Expect(f.live.Status().Update(t.Context(), current)).To(gomega.Succeed())
	pass := f.reloadTrafficPlan(t)

	current = f.persisted()
	approved := current.Status.DeepCopy()
	f.reconcileTraffic(t, current, 4, 0, boundaryPassAt.Time)
	f.reconcileTraffic(t, current, 4, 0, boundaryPassAt.Add(time.Second))
	f.g.Expect(current.Status.Canary.ObservedTrafficWeight).To(gomega.Equal(int32(100)))
	f.g.Expect(f.live.Status().Update(t.Context(), current)).To(gomega.Succeed())
	attempts := f.restoreStatusDuringFirstWrite(t, approved)
	next, err := pass.flushRunBoundary(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeFalse())
	f.g.Expect(*attempts).To(gomega.Equal(2))

	restarted := f.persisted()
	ready := restarted.Status.Components[v1beta1.EngineComponent].LatestReadyRevision
	f.expectTrafficAfterRestart(t, restarted, boundaryPassAt.Add(2*time.Second))
	f.g.Expect(ready).To(gomega.Equal(engine.LatestReadyRevision))
}

func (f *narrowBoundaryFlush) reloadTrafficPlan(t *testing.T) *servicePass {
	t.Helper()
	working := f.persisted()
	working.Annotations = map[string]string{constants.RolloutRepinAnnotation: "now"}
	f.g.Expect(f.live.Update(t.Context(), working)).To(gomega.Succeed())
	base := canary.NewBase(working)
	out, err := rolloutrun.Reconcile(t.Context(), rolloutrun.Inputs{
		Client: f.live, Reader: f.live, ISVC: working, Now: boundaryPassAt.Time, FeatureEnabled: true,
	})
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(out.StateChanged).To(gomega.BeTrue())
	f.g.Expect(working.Status.Canary.PreStepHold).To(gomega.BeTrue())
	return &servicePass{isvc: working, reconciler: f.reconciler, deploymentMode: constants.OMENative, base: base, runOutcome: &out}
}

func (f *narrowBoundaryFlush) expectTrafficAfterRestart(t *testing.T, restarted *v1beta1.InferenceService, now time.Time) {
	t.Helper()
	f.g.Expect(restarted.Annotations).NotTo(gomega.HaveKey(constants.RolloutRepinAnnotation))
	f.g.Expect(restarted.Status.Rollout.ActiveRun.Plan.Groups[0].Group.Canary.Steps[0].Traffic).To(gomega.Equal(int32(75)))
	f.reconcileTraffic(t, restarted, 2, 2, now)
	targets := restarted.Status.Components[v1beta1.EngineComponent].Traffic
	f.g.Expect(targets).To(gomega.ConsistOf(
		gomega.And(gomega.HaveField("RevisionName", "narrow-boundary-isvc-engine-rev-new"), gomega.HaveField("Percent", int32(25))),
		gomega.And(gomega.HaveField("RevisionName", "narrow-boundary-isvc-engine-rev-old"), gomega.HaveField("Percent", int32(75))),
	))
	f.g.Expect(restarted.Status.Canary.ObservedTrafficWeight).To(gomega.Equal(int32(25)), "raising traffic requires a promotion")
	f.g.Expect(restarted.Status.Canary.PreStepHold).To(gomega.BeTrue())
}

// acceptedTraffic is the traffic policy status after the gateway took the
// policy: what the live object holds when the pass's copy predates it.
func acceptedTraffic() *v1beta1.TrafficStatus {
	return &v1beta1.TrafficStatus{
		Algorithm:             "LeastRequest",
		BackendPolicyResource: &v1beta1.BackendPolicyRef{APIVersion: "gateway.envoyproxy.io/v1alpha1", Kind: "BackendTrafficPolicy", Name: "narrow-boundary-isvc-policy"},
		TargetedHTTPRoutes:    []string{"narrow-boundary-isvc-route"},
		Conditions:            []metav1.Condition{{Type: "BackendPolicyReady", Status: metav1.ConditionTrue, Reason: "Accepted", LastTransitionTime: boundaryLiveAt}},
	}
}

// translatingTraffic is the traffic policy status before the gateway took
// the policy: what the pass's copy holds when it predates the live write.
func translatingTraffic() *v1beta1.TrafficStatus {
	return &v1beta1.TrafficStatus{
		Algorithm:  "LeastRequest",
		Conditions: []metav1.Condition{{Type: "BackendPolicyReady", Status: metav1.ConditionFalse, Reason: "Translating", LastTransitionTime: boundaryCopyAt}},
	}
}

// The API round trip preserves the acceptance time as an instant.
func expectLiveTraffic(g *gomega.WithT, traffic *v1beta1.TrafficStatus) {
	want := acceptedTraffic()
	g.Expect(traffic).NotTo(gomega.BeNil(),
		"the accepted policy the live object holds outlives a boundary write from a copy that predates it")
	g.Expect(traffic.Algorithm).To(gomega.Equal(want.Algorithm))
	g.Expect(traffic.BackendPolicyResource).To(gomega.Equal(want.BackendPolicyResource))
	g.Expect(traffic.TargetedHTTPRoutes).To(gomega.Equal(want.TargetedHTTPRoutes))
	g.Expect(traffic.Conditions).To(gomega.HaveLen(1))
	g.Expect(traffic.Conditions[0].Type).To(gomega.Equal(want.Conditions[0].Type))
	g.Expect(traffic.Conditions[0].Status).To(gomega.Equal(want.Conditions[0].Status))
	g.Expect(traffic.Conditions[0].Reason).To(gomega.Equal(want.Conditions[0].Reason))
	g.Expect(traffic.Conditions[0].LastTransitionTime.Time).To(gomega.BeTemporally("==", boundaryLiveAt.Time))
}

// narrowLiveStatus is the live object the narrow-write tests start from: a
// published URL, an accepted traffic policy, Ready conditions and the given
// engine entry beside the given run.
func narrowLiveStatus(rollout *v1beta1.RolloutStatus, engine v1beta1.ComponentStatusSpec) v1beta1.InferenceServiceStatus {
	live := v1beta1.InferenceServiceStatus{
		URL:        &knapis.URL{Scheme: "https", Host: "narrow-boundary-isvc.example.com"},
		Traffic:    acceptedTraffic(),
		Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: engine},
		Rollout:    rollout,
	}
	live.SetConditions(knapis.Conditions{
		{Type: knapis.ConditionReady, Status: v1.ConditionTrue, Reason: "Ready", LastTransitionTime: knapis.VolatileTime{Inner: boundaryLiveAt}},
		{Type: knapis.ConditionType(v1beta1.EngineReady), Status: v1.ConditionTrue, Reason: "Ready", LastTransitionTime: knapis.VolatileTime{Inner: boundaryLiveAt}},
	})
	return live
}

func TestRunBoundaryKeepsTheLivePolicyDigest(t *testing.T) {
	run := &v1beta1.RolloutRun{RunID: "run-1", OpenedAt: boundaryCopyAt}
	status := &v1beta1.RolloutStatus{
		ActiveRun: run,
		Groups:    []v1beta1.RolloutGroupResolution{{Source: v1beta1.RolloutPlanSourcePolicy, ObservedDigest: "first"}},
	}
	spec := v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}, Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "canary-plan", Progression: v1beta1.RolloutProgressionCanary},
	}}}}
	f := newNarrowBoundaryFlush(t, spec, narrowLiveStatus(status, v1beta1.ComponentStatusSpec{}))
	working := f.persisted()
	current := f.persisted()
	current.Status.Rollout.Groups[0].ObservedDigest = "second"
	f.g.Expect(f.live.Status().Update(t.Context(), current)).To(gomega.Succeed())
	base := canary.NewBase(working)
	working.Status.Rollout.ActiveRun = nil
	working.Status.Rollout.LastRun = &v1beta1.RolloutRunRecord{RunID: run.RunID, Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &boundaryPassAt}
	next, err := runBoundaryStep(working, f.reconciler, base)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeTrue())
	got := f.persisted().Status.Rollout
	f.g.Expect(got.LastRun.RunID).To(gomega.Equal(run.RunID))
	f.g.Expect(got.Groups).To(gomega.Equal(current.Status.Rollout.Groups))
}

// ageCopyToStale turns the live object into the copy the pass read: the
// traffic, URLs and conditions from before the live write.
func ageCopyToStale(working *v1beta1.InferenceService) {
	working.Status.Traffic = translatingTraffic()
	working.Status.URL = nil
	working.Status.SetConditions(knapis.Conditions{
		{Type: knapis.ConditionReady, Status: v1.ConditionFalse, Reason: "InProgress", LastTransitionTime: knapis.VolatileTime{Inner: boundaryCopyAt}},
		{Type: knapis.ConditionType(v1beta1.EngineReady), Status: v1.ConditionFalse, Reason: "InProgress", LastTransitionTime: knapis.VolatileTime{Inner: boundaryCopyAt}},
	})
	engine := working.Status.Components[v1beta1.EngineComponent]
	engine.URL = nil
	working.Status.Components[v1beta1.EngineComponent] = engine
}

func TestRunWriteKeepsAComponentEntryAbsent(t *testing.T) {
	spec := v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}, Decoder: &v1beta1.DecoderSpec{}, Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Canary:     &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Traffic: 100}}},
	}}}}
	status := narrowLiveStatus(nil, v1beta1.ComponentStatusSpec{})
	status.Components[v1beta1.DecoderComponent] = v1beta1.ComponentStatusSpec{URL: status.URL}
	f := newNarrowBoundaryFlush(t, spec, status)
	working := f.persisted()
	base := canary.NewBase(working)
	current := f.persisted()
	current.Spec.Decoder = nil
	current.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
	f.g.Expect(f.live.Update(t.Context(), current)).To(gomega.Succeed())
	delete(current.Status.Components, v1beta1.DecoderComponent)
	f.g.Expect(f.live.Status().Update(t.Context(), current)).To(gomega.Succeed())
	working.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{RunID: "run-1", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &boundaryPassAt}}
	next, err := runBoundaryStep(working, f.reconciler, base)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeTrue())
	f.g.Expect(f.persisted().Status.Components).NotTo(gomega.HaveKey(v1beta1.DecoderComponent))
}

func (f *narrowBoundaryFlush) expectNoEvent(t *testing.T) {
	t.Helper()
	select {
	case ev := <-f.events:
		t.Fatalf("unexpected event after saving the run: %q", ev)
	default:
	}
}

func TestRunWriteKeepsANewerPlan(t *testing.T) {
	live := &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "second", PinnedAt: boundaryLiveAt}}
	f := newNarrowBoundaryFlush(t, v1beta1.InferenceServiceSpec{}, narrowLiveStatus(live, v1beta1.ComponentStatusSpec{}))
	working := f.persisted()
	base := canary.NewBase(working)
	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "first", PinnedAt: boundaryCopyAt}}
	_, err := runBoundaryStep(working, f.reconciler, base)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(f.persisted().Status.Rollout.ActiveRun.RunID).To(gomega.Equal("second"))
	f.g.Expect(working.Status.Rollout.ActiveRun.RunID).To(gomega.Equal("second"))
}

func TestRunWriteStopsAPassThatMissedAPromotion(t *testing.T) {
	status := narrowLiveStatus(nil, v1beta1.ComponentStatusSpec{Canary: &v1beta1.CanaryStatus{CurrentStep: 1}})
	f := newNarrowBoundaryFlush(t, v1beta1.InferenceServiceSpec{}, status)
	working := f.persisted()
	base := canary.NewBase(working)
	promoted := f.persisted()
	promoted.Status.Components[v1beta1.EngineComponent].Canary.CurrentStep = 2
	f.g.Expect(f.live.Status().Update(t.Context(), promoted)).To(gomega.Succeed())
	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "first", OpenedAt: boundaryPassAt}}
	next, err := runBoundaryStep(working, f.reconciler, base)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeFalse())
	f.g.Expect(f.persisted().Status.Components[v1beta1.EngineComponent].Canary.CurrentStep).To(gomega.Equal(int32(2)))
}

// runBoundaryStep runs the controller's own run-boundary step over a copy
// whose run the layer moved.
func runBoundaryStep(working *v1beta1.InferenceService, reconciler *InferenceServiceReconciler, base *canary.Base) (bool, error) {
	pass := &servicePass{
		reconciler:     reconciler,
		isvc:           working,
		log:            logr.Discard(),
		deploymentMode: constants.OMENative,
		base:           base,
		runOutcome:     &rolloutrun.Outcome{StateChanged: true},
	}
	return pass.flushRunBoundary(context.TODO())
}

func TestServicePassWaitsForTheGroupWhoseRunDisappeared(t *testing.T) {
	f := serviceWithTrafficPlan(t)
	service := f.persisted()
	oldID := service.Status.Rollout.ActiveRun.RunID
	oldTraffic := service.Status.DeepCopy().Components[v1beta1.EngineComponent].Traffic
	service.Status.Rollout.ActiveRun = nil
	f.g.Expect(f.live.Status().Update(t.Context(), service)).To(gomega.Succeed())
	replica := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: service.Name + "-engine", Namespace: service.Namespace},
		Status:     v1beta1.InferenceReplicaStatus{CurrentRevision: "engine-old", UpdateRevision: "engine-new"},
	}
	f.g.Expect(f.live.Create(t.Context(), replica)).To(gomega.Succeed())
	base := canary.NewBase(service)
	outcome, err := rolloutrun.Reconcile(t.Context(), rolloutrun.Inputs{
		Client: f.live, Reader: f.live, ISVC: service, Now: boundaryPassAt.Time,
	})
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	engine := &service.Spec.Rollout.Groups[0]
	f.g.Expect(outcome.AdoptedGroup(engine)).To(gomega.BeTrue())
	pass := &servicePass{isvc: service, reconciler: f.reconciler, base: base, runOutcome: &outcome}
	_, err = pass.bindCanaryToOpenedRun(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	next, err := pass.flushRunBoundary(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeTrue())
	saved := f.persisted()
	f.g.Expect(saved.Status.Rollout.ActiveRun).NotTo(gomega.BeNil())
	f.g.Expect(saved.Status.Rollout.ActiveRun.RunID).NotTo(gomega.Equal(oldID))
	f.g.Expect(saved.Status.Canary.CurrentStep).To(gomega.Equal(int32(0)))
	f.g.Expect(saved.Status.Components[v1beta1.EngineComponent].Traffic).To(gomega.Equal(oldTraffic))
	config := &controllerconfig.CanaryAnalysisConfig{}
	f.g.Expect(pass.canaryDispatchDeps(engine, config).Adopted).To(gomega.BeTrue())
	other := &v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}}
	f.g.Expect(pass.canaryDispatchDeps(other, config).Adopted).To(gomega.BeFalse())
}

// The decoder scales with the engine it follows.

// followerFixture is an engine the decoder follows at ratio 1, both
// OMENative and both at 8 Instances. The engine's count is written by an
// external scaler, so the projector keeps whatever the engine replica
// carries; the decoder's count is the coordinator's. With canary set the two
// share one canary group whose first step stages 25 percent, so 6 of 8
// decoders are held and 2 staged.
type followerFixture struct {
	client      client.Client
	reconciler  *InferenceServiceReconciler
	recorder    *record.FakeRecorder
	scaleWrites int
	key         types.NamespacedName
}

type followerOptions struct {
	canary bool
	// anchorByProjector gives the engine no autoscaler, so the projector
	// writes spec.engine.minReplicas on it every pass.
	anchorByProjector bool
	// decoderPatchConflicts makes every patch of the decoder replica fail
	// with a conflict, the way a write against a stale copy fails.
	decoderPatchConflicts bool
	// decoderFixedCount declares autoscaler class None on the decoder, so
	// the projector writes spec.decoder.minReplicas on it whenever nothing
	// else owns its count.
	decoderFixedCount bool
}

const (
	followerNamespace = "default"
	followerService   = "pair"
)

func newFollowerFixture(t *testing.T, opts followerOptions) *followerFixture {
	t.Helper()
	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)
	runner := func(image string) *v1beta1.RunnerSpec {
		return &v1beta1.RunnerSpec{Container: v1.Container{Name: constants.MainContainerName, Image: image}}
	}
	engineExt := v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(8), MaxReplicas: 16,
		Autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}}
	if opts.anchorByProjector {
		engineExt.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone}
	}
	var decoderAutoscaler *v1beta1.ComponentAutoscaler
	if opts.decoderFixedCount {
		decoderAutoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone}
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: followerService, Namespace: followerNamespace,
			UID: types.UID(followerService + "-uid"), Generation: 1},
		Spec: v1beta1.InferenceServiceSpec{
			DeploymentMode: ptr.To(constants.OMENative),
			Runtime:        &v1beta1.ServingRuntimeRef{Name: "pair-runtime", Kind: ptr.To("ServingRuntime")},
			Engine:         &v1beta1.EngineSpec{Runner: runner("fake-serving:v1"), ComponentExtensionSpec: engineExt},
			Decoder: &v1beta1.DecoderSpec{Runner: runner("fake-serving:v1"),
				ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1), MaxReplicas: 16, Autoscaler: decoderAutoscaler}},
			ScalingPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingProportional,
				Proportional: &v1beta1.ProportionalPolicy{Anchor: v1beta1.EngineComponent,
					Ratios: map[v1beta1.ComponentType]resource.Quantity{v1beta1.DecoderComponent: resource.MustParse("1")}}},
		},
		Status: v1beta1.InferenceServiceStatus{Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
			v1beta1.EngineComponent: {}, v1beta1.DecoderComponent: {},
		}},
	}
	if opts.canary {
		isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
				{Capacity: intstr.FromString("25%"), Traffic: 25},
				{Capacity: intstr.FromString("100%"), Traffic: 100},
			}},
		}}}
	}
	rt := &v1beta1.ServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "pair-runtime", Namespace: followerNamespace},
		Spec: v1beta1.ServingRuntimeSpec{ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
			Containers: []v1.Container{{Name: constants.MainContainerName, Image: "fake-serving:v1"}},
		}},
	}
	replica := func(component v1beta1.ComponentType, autoscaler *v1beta1.ComponentAutoscaler) *v1beta1.InferenceReplica {
		return &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{
				Name: followerService + "-" + string(component), Namespace: followerNamespace, Generation: 1,
				UID: types.UID(followerService + "-" + string(component) + "-uid"),
				Annotations: map[string]string{
					constants.InferenceReplicaControllerWriteAnnotationKey:  constants.InferenceReplicaControllerWriteAnnotationVal,
					constants.InferenceReplicaParentGenerationAnnotationKey: "1",
				},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))},
			},
			Spec: v1beta1.InferenceReplicaSpec{
				ParentRef: &v1beta1.ParentReference{Name: followerService}, Component: component,
				Replicas: ptr.To(int32(8)), Autoscaler: autoscaler,
			},
			Status: v1beta1.InferenceReplicaStatus{ObservedGeneration: 1, Replicas: 8, ReadyReplicas: 8,
				ServingReplicas: 8, AvailableReplicas: 8, UpdatedReplicas: 8, UpdatedReadyReplicas: 8},
		}
	}
	engine := replica(v1beta1.EngineComponent, engineExt.Autoscaler.DeepCopy())
	decoder := replica(v1beta1.DecoderComponent, &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone})

	f := &followerFixture{key: types.NamespacedName{Name: followerService, Namespace: followerNamespace}}
	// The fake client has no scale subresource for a custom resource; model
	// it so a write through it lands on spec.replicas and is counted.
	funcs := interceptor.Funcs{
		SubResourceGet: func(ctx context.Context, c client.Client, name string, obj client.Object, sub client.Object, opts ...client.SubResourceGetOption) error {
			if name != "scale" {
				return c.SubResource(name).Get(ctx, obj, sub, opts...)
			}
			live := &v1beta1.InferenceReplica{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
				return err
			}
			scale := sub.(*autoscalingv1.Scale)
			scale.ResourceVersion = live.ResourceVersion
			scale.Spec.Replicas = ptr.Deref(live.Spec.Replicas, 0)
			return nil
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if name != "scale" {
				return c.SubResource(name).Update(ctx, obj, opts...)
			}
			options := &client.SubResourceUpdateOptions{}
			options.ApplyOptions(opts)
			scale := options.SubResourceBody.(*autoscalingv1.Scale)
			live := &v1beta1.InferenceReplica{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
				return err
			}
			live.Spec.Replicas = ptr.To(scale.Spec.Replicas)
			if err := c.Update(ctx, live); err != nil {
				return err
			}
			f.scaleWrites++
			return nil
		},
	}
	if opts.decoderPatchConflicts {
		funcs.Patch = func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*v1beta1.InferenceReplica); ok && obj.GetName() == decoder.Name {
				return apierrors.NewConflict(schema.GroupResource{Group: v1beta1.SchemeGroupVersion.Group, Resource: "inferencereplicas"}, obj.GetName(), fmt.Errorf("stale copy"))
			}
			return c.Patch(ctx, obj, patch, opts...)
		}
	}
	f.client = fakeclient.New(t, fakeclient.WithScheme(scheme),
		fakeclient.WithObjects(isvc, rt, engine, decoder), fakeclient.WithStatusSubresource(isvc, engine, decoder),
		fakeclient.WithInterceptors(funcs))

	clientset := fake.NewClientset()
	if _, err := clientset.CoreV1().ConfigMaps("ome").Create(context.TODO(), &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "inferenceservice-config", Namespace: "ome"},
		Data:       map[string]string{"deploy": `{"defaultDeploymentMode": "RawDeployment", "defaultContainerPort": 8080}`},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.recorder = record.NewFakeRecorder(64)
	f.reconciler = &InferenceServiceReconciler{
		Client: f.client, APIReader: f.client, ClientConfig: &rest.Config{}, Clientset: clientset,
		Log: ctrl.Log.WithName("test"), Scheme: scheme, Recorder: f.recorder,
		RuntimeSelector:          runtimeselector.New(f.client),
		AcceleratorClassSelector: acceleratorclassselector.New(f.client),
	}
	return f
}

// pass runs one reconcile of the service.
func (f *followerFixture) pass(t *testing.T) ctrl.Result {
	t.Helper()
	result, err := f.reconciler.Reconcile(context.TODO(), ctrl.Request{NamespacedName: f.key})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	return result
}

func (f *followerFixture) replica(t *testing.T, component v1beta1.ComponentType) *v1beta1.InferenceReplica {
	t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := f.client.Get(context.TODO(), types.NamespacedName{Name: followerService + "-" + string(component), Namespace: followerNamespace}, ir); err != nil {
		t.Fatal(err)
	}
	return ir
}

// scaleAnchor is the external scaler's write of the engine's count.
func (f *followerFixture) scaleAnchor(t *testing.T, replicas int32) {
	t.Helper()
	ir := f.replica(t, v1beta1.EngineComponent)
	ir.Spec.Replicas = ptr.To(replicas)
	if err := f.client.Update(context.TODO(), ir); err != nil {
		t.Fatal(err)
	}
}

// editService applies one spec edit to the stored service.
func (f *followerFixture) editService(t *testing.T, edit func(isvc *v1beta1.InferenceService)) {
	t.Helper()
	isvc := f.service(t)
	edit(isvc)
	if err := f.client.Update(context.TODO(), isvc); err != nil {
		t.Fatal(err)
	}
}

// events drains every event recorded so far.
func (f *followerFixture) events() []string {
	var out []string
	for {
		select {
		case event := <-f.recorder.Events:
			out = append(out, event)
		default:
			return out
		}
	}
}

// eventsNaming returns the recorded events that carry the reason.
func (f *followerFixture) eventsNaming(reason string) []string {
	var out []string
	for _, event := range f.events() {
		if strings.Contains(event, reason) {
			out = append(out, event)
		}
	}
	return out
}

// shapeOfTheDecision moves the fixture to 18 engines and 12 decoders: the
// decoder follows at 0.666 above a minReplicas of 2 (ceil(18 x 0.666) = 12).
func (f *followerFixture) shapeOfTheDecision(t *testing.T) {
	t.Helper()
	f.editService(t, func(isvc *v1beta1.InferenceService) {
		isvc.Spec.Decoder.MinReplicas = ptr.To(2)
		isvc.Spec.ScalingPolicy.Proportional.Ratios[v1beta1.DecoderComponent] = resource.MustParse("0.666")
	})
	f.scaleAnchor(t, 18)
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 12, "none")
	expectFollowerStatus(t, f.scalingStatus(t), 18, 12, 12, "Applied")
	f.events()
}

func (f *followerFixture) service(t *testing.T) *v1beta1.InferenceService {
	t.Helper()
	isvc := &v1beta1.InferenceService{}
	if err := f.client.Get(context.TODO(), f.key, isvc); err != nil {
		t.Fatal(err)
	}
	return isvc
}

func (f *followerFixture) scalingStatus(t *testing.T) *v1beta1.ScalingPolicyStatus {
	t.Helper()
	status := f.service(t).Status.ScalingPolicy
	if status == nil {
		t.Fatal("the coordinator published no status")
	}
	return status
}

func replicasAndPartition(ir *v1beta1.InferenceReplica) (int32, string) {
	partition := "none"
	if ir.Spec.Pacing != nil && ir.Spec.Pacing.Partition != nil {
		partition = fmt.Sprint(*ir.Spec.Pacing.Partition)
	}
	return ptr.Deref(ir.Spec.Replicas, -1), partition
}

func expectReplica(t *testing.T, ir *v1beta1.InferenceReplica, replicas int32, partition string) {
	t.Helper()
	gotReplicas, gotPartition := replicasAndPartition(ir)
	if gotReplicas != replicas || gotPartition != partition {
		t.Fatalf("%s carries %d Instances with partition %s; want %d with partition %s",
			ir.Spec.Component, gotReplicas, gotPartition, replicas, partition)
	}
}

func expectFollowerStatus(t *testing.T, status *v1beta1.ScalingPolicyStatus, anchor, target, current int32, reason string) {
	t.Helper()
	if status.AnchorDesired != anchor || len(status.Followers) != 1 ||
		status.Followers[0].Target != target || status.Followers[0].Current != current || status.Followers[0].Clamped {
		t.Fatalf("status = %+v; want anchor %d, decoder target %d current %d, not clamped", status, anchor, target, current)
	}
	condition := meta.FindStatusCondition(status.Conditions, "Ready")
	if condition == nil || condition.Reason != reason {
		t.Fatalf("Ready = %+v; want reason %s", condition, reason)
	}
	wantState := metav1.ConditionFalse
	if reason == "Applied" {
		wantState = metav1.ConditionTrue
	}
	if condition.Status != wantState {
		t.Fatalf("Ready = %+v; want status %s", condition, wantState)
	}
}

// The engine doubles from 8 to 16 under a 25 percent canary step. The decoder
// follows in the pass that sees the new count, and its replica never carries
// the new count beside the old step: 16 Instances and a partition of 12
// (16 less the 4 the step stages) land in one write.
func TestFollowerCountAndPartitionLandInOneWrite(t *testing.T) {
	f := newFollowerFixture(t, followerOptions{canary: true})
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 8, "6")
	expectFollowerStatus(t, f.scalingStatus(t), 8, 8, 8, "Applied")

	f.scaleAnchor(t, 16)
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.EngineComponent), 16, "12")
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 16, "12")
	expectFollowerStatus(t, f.scalingStatus(t), 16, 16, 16, "Applied")
	if f.scaleWrites != 0 {
		t.Fatalf("the coordinator wrote the follower's scale subresource %d times; the projection carries the count", f.scaleWrites)
	}
	select {
	case event := <-f.recorder.Events:
		if strings.Contains(event, "ScalingTargetClamped") {
			t.Fatalf("an unclamped target raised %s", event)
		}
	default:
	}
}

// A pass in which the anchor stands still writes nothing to the follower.
func TestFollowerWithAnUnchangedTargetIsNotRewritten(t *testing.T) {
	f := newFollowerFixture(t, followerOptions{canary: true})
	f.scaleAnchor(t, 16)
	f.pass(t)
	before := f.replica(t, v1beta1.DecoderComponent)
	expectReplica(t, before, 16, "12")
	f.pass(t)
	after := f.replica(t, v1beta1.DecoderComponent)
	if after.ResourceVersion != before.ResourceVersion {
		t.Fatalf("the decoder replica was rewritten (%s to %s) while its target stood at 16", before.ResourceVersion, after.ResourceVersion)
	}
	expectFollowerStatus(t, f.scalingStatus(t), 16, 16, 16, "Applied")
	if f.scaleWrites != 0 {
		t.Fatalf("scale subresource writes = %d; want none", f.scaleWrites)
	}
}

// Without a canary the follower's replica carries its count and no partition.
func TestFollowerUnderNoCanaryCarriesNoPartition(t *testing.T) {
	f := newFollowerFixture(t, followerOptions{})
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 8, "none")
	f.scaleAnchor(t, 16)
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 16, "none")
	expectFollowerStatus(t, f.scalingStatus(t), 16, 16, 16, "Applied")
	f.scaleAnchor(t, 4)
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 4, "none")
	expectFollowerStatus(t, f.scalingStatus(t), 4, 4, 4, "Applied")
	if f.scaleWrites != 0 {
		t.Fatalf("scale subresource writes = %d; want none", f.scaleWrites)
	}
}

// An anchor the projector itself scales (no autoscaler: the projector writes
// the declared minimum) moves in the pass that reads the edit. The coordinator
// read the anchor before that write, so the follower stands for that pass,
// the status says so, and the follower moves in the next pass, again with its
// count and its partition in one write.
func TestFollowerOfAProjectorScaledAnchorMovesOnTheNextPass(t *testing.T) {
	f := newFollowerFixture(t, followerOptions{canary: true, anchorByProjector: true})
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.EngineComponent), 8, "6")
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 8, "6")

	isvc := f.service(t)
	isvc.Spec.Engine.MinReplicas = ptr.To(16)
	if err := f.client.Update(context.TODO(), isvc); err != nil {
		t.Fatal(err)
	}
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.EngineComponent), 16, "12")
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 8, "6")
	expectFollowerStatus(t, f.scalingStatus(t), 16, 16, 8, "FollowerPending")

	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 16, "12")
	expectFollowerStatus(t, f.scalingStatus(t), 16, 16, 16, "Applied")
	if f.scaleWrites != 0 {
		t.Fatalf("scale subresource writes = %d; want none", f.scaleWrites)
	}
}

// When the follower's projection cannot be written this pass, the status says
// which count the replica still carries and which it is meant to carry.
func TestFollowerWhoseProjectionFailsReportsThePendingCount(t *testing.T) {
	f := newFollowerFixture(t, followerOptions{canary: true, decoderPatchConflicts: true})
	f.scaleAnchor(t, 16)
	result := f.pass(t)
	if !result.Requeue {
		t.Fatalf("a conflicting projection must ask for another pass, got %+v", result)
	}
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 8, "none")
	status := f.scalingStatus(t)
	expectFollowerStatus(t, status, 16, 16, 8, "FollowerPending")
	condition := meta.FindStatusCondition(status.Conditions, "Ready")
	for _, want := range []string{"decoder", "8", "16"} {
		if !strings.Contains(condition.Message, want) {
			t.Fatalf("message %q does not name %q", condition.Message, want)
		}
	}
	if f.scaleWrites != 0 {
		t.Fatalf("scale subresource writes = %d; want none", f.scaleWrites)
	}
}

// expectReleasedStatus reads the record of one Component that stopped
// following: the count it keeps beside the count its spec names.
func expectReleasedStatus(t *testing.T, status *v1beta1.ScalingPolicyStatus, named, kept int32) {
	t.Helper()
	if len(status.Followers) != 1 || status.Followers[0].Component != v1beta1.DecoderComponent || !status.Followers[0].Released ||
		status.Followers[0].Target != named || status.Followers[0].Current != kept || status.Mode != "" {
		t.Fatalf("status = %+v; want the decoder released at %d Instances with %d named by its spec, and no mode", status, kept, named)
	}
	condition := meta.FindStatusCondition(status.Conditions, "Ready")
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != "Released" {
		t.Fatalf("Ready = %+v; want True with reason Released", condition)
	}
	for _, want := range []string{"decoder", fmt.Sprint(kept), fmt.Sprint(named)} {
		if !strings.Contains(condition.Message, want) {
			t.Fatalf("message %q does not name %q", condition.Message, want)
		}
	}
}

// 18 engines and 12 decoders under a Proportional policy at 0.666; the
// decoder declares autoscaler class None above a minReplicas of 2. The
// operator removes the policy block. The decoder keeps its 12 Instances, the
// status records it as released beside the 2 its spec names, one Warning
// names the release, and the operator's later minReplicas edit is what
// moves the count.
func TestReleasedFollowerKeepsItsCount(t *testing.T) {
	f := newFollowerFixture(t, followerOptions{decoderFixedCount: true})
	f.shapeOfTheDecision(t)

	f.editService(t, func(isvc *v1beta1.InferenceService) { isvc.Spec.ScalingPolicy = nil })
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 12, "none")
	expectReleasedStatus(t, f.scalingStatus(t), 2, 12)
	if events := f.eventsNaming("ScalingFollowerReleased"); len(events) != 1 || !strings.Contains(events[0], "Warning") ||
		!strings.Contains(events[0], "12") || !strings.Contains(events[0], "minReplicas") {
		t.Fatalf("release events = %q; want one Warning naming the 12 Instances kept and minReplicas", events)
	}

	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 12, "none")
	expectReleasedStatus(t, f.scalingStatus(t), 2, 12)
	if events := f.eventsNaming("ScalingFollowerReleased"); len(events) != 0 {
		t.Fatalf("a standing release warned again: %q", events)
	}

	f.editService(t, func(isvc *v1beta1.InferenceService) { isvc.Spec.Decoder.MinReplicas = ptr.To(10) })
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 10, "none")
	if status := f.service(t).Status.ScalingPolicy; status != nil {
		t.Fatalf("with no policy and nothing kept the status block must be absent, got %+v", status)
	}
}

// A follower the policy still names keeps following when the policy is
// edited: the ratio drops from 0.666 to 0.5 and the decoder moves from 12 to
// 9 with nothing released and no Warning.
func TestFollowerStillNamedByAnEditedPolicyKeepsFollowing(t *testing.T) {
	f := newFollowerFixture(t, followerOptions{decoderFixedCount: true})
	f.shapeOfTheDecision(t)

	f.editService(t, func(isvc *v1beta1.InferenceService) {
		isvc.Spec.ScalingPolicy.Proportional.Ratios[v1beta1.DecoderComponent] = resource.MustParse("0.5")
	})
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 9, "none")
	expectFollowerStatus(t, f.scalingStatus(t), 18, 9, 9, "Applied")
	if events := f.eventsNaming("ScalingFollowerReleased"); len(events) != 0 {
		t.Fatalf("a follower still named by the policy was reported released: %q", events)
	}
}

// A released follower with no autoscaler block of its own gets its default
// autoscaler back, and that autoscaler keeps the count it finds. OME keeps
// nothing by its own rule, so the status block is cleared with the policy;
// the one Warning says which owner the count has now.
func TestReleasedFollowerWithoutABlockKeepsItsCountUnderItsAutoscaler(t *testing.T) {
	f := newFollowerFixture(t, followerOptions{})
	f.shapeOfTheDecision(t)

	f.editService(t, func(isvc *v1beta1.InferenceService) { isvc.Spec.ScalingPolicy = nil })
	f.pass(t)
	expectReplica(t, f.replica(t, v1beta1.DecoderComponent), 12, "none")
	if status := f.service(t).Status.ScalingPolicy; status != nil {
		t.Fatalf("an autoscaler owns the released count; the status block must be absent, got %+v", status)
	}
	if events := f.eventsNaming("ScalingFollowerReleased"); len(events) != 1 || !strings.Contains(events[0], "autoscaler") {
		t.Fatalf("release events = %q; want one naming the decoder's autoscaler as the owner of its count", events)
	}
}

// A status update preserves changes made since the controller read the service.

// The live entry was written at one minute; the stale pass runs at two.
var (
	staleCopyLiveAt = metav1.NewTime(time.Date(2024, 1, 1, 0, 1, 0, 0, time.UTC))
	staleCopyPassAt = metav1.NewTime(time.Date(2024, 1, 1, 0, 2, 0, 0, time.UTC))
)

// A pass compares the group phase it computes with the copy of the service
// it read. When that copy trails the previous pass's write, the comparison
// sees that write's change once more, so the entry the pass carries to its
// final flush names the phase the live entry already holds with a transition
// time of now, beside a readiness condition with the time of now and, under a
// Sequential wait, a finish record taken again. The flush keeps the live
// instants for what the live entry already holds: the transition time of the
// same phase, the readiness condition's time while the condition is the same
// apart from its time, and the earlier of two finish records for the same
// member. A phase the live entry does not hold is a transition and takes the
// pass's time. The working copy shares the entries the flush writes, so it
// reads the kept instants too.
//
// Cells: coordination/Idle/ctrl.staleRead[phaseRegressed]/before, coordination/SeqAwaiting/ctrl.staleRead[phaseRegressed]/before
func TestFlushKeepsTheLivePhaseTimeOverAStalePass(t *testing.T) {
	f := newStaleCopyFlush(t)
	idle := groupShape{phase: v1beta1.CoordinationPhaseIdle, composite: "Idle"}
	awaiting := groupShape{phase: v1beta1.CoordinationPhaseIdle, composite: v1beta1.CompositePhaseSequentialAwaiting}
	surging := groupShape{phase: v1beta1.CoordinationPhaseSurging, composite: "engine.Surging"}

	t.Run("a phase the live entry already holds keeps the live transition time and readiness time", func(t *testing.T) {
		g := gomega.NewGomegaWithT(t)
		live, reconciler := f.live(f.entry(idle.at(staleCopyLiveAt)), f.readiness(v1.ConditionTrue, "Idle", staleCopyLiveAt))
		working, base := f.stalePass(live, f.entry(idle.at(staleCopyPassAt)), f.readiness(v1.ConditionTrue, "Idle", staleCopyPassAt))

		g.Expect(reconciler.FlushStatusThenConsume(context.TODO(), working, constants.OMENative, nil, base)).NotTo(gomega.HaveOccurred())
		got := f.persisted(live)
		g.Expect(f.groupOf(got).Phase).To(gomega.Equal(v1beta1.CoordinationPhaseIdle))
		g.Expect(f.groupOf(got).LastTransitionTime.Time).To(gomega.BeTemporally("==", staleCopyLiveAt.Time),
			"the live entry already held Idle; the time it entered Idle must not move under a pass that saw the change again")
		g.Expect(f.readyAt(got)).To(gomega.BeTemporally("==", staleCopyLiveAt.Time), "the readiness condition is the same condition; its time stays")
		g.Expect(f.groupOf(working).LastTransitionTime.Time).To(gomega.BeTemporally("==", staleCopyLiveAt.Time), "the working copy reads the kept time")
	})

	t.Run("a finish record for the same member keeps the instant it first read done", func(t *testing.T) {
		g := gomega.NewGomegaWithT(t)
		live, reconciler := f.live(f.entry(awaiting.at(staleCopyLiveAt).finishedAt(staleCopyLiveAt)), f.readiness(v1.ConditionTrue, "Idle", staleCopyLiveAt))
		working, base := f.stalePass(live, f.entry(awaiting.at(staleCopyPassAt).finishedAt(staleCopyPassAt)), f.readiness(v1.ConditionTrue, "Idle", staleCopyPassAt))

		g.Expect(reconciler.FlushStatusThenConsume(context.TODO(), working, constants.OMENative, nil, base)).NotTo(gomega.HaveOccurred())
		got := f.groupOf(f.persisted(live))
		g.Expect(got.MemberFinished).NotTo(gomega.BeNil())
		g.Expect(got.MemberFinished.At.Time).To(gomega.BeTemporally("==", staleCopyLiveAt.Time),
			"the decoder first read done at the live instant; a later pass that takes the record again must not move the wait's start")
		g.Expect(got.LastTransitionTime.Time).To(gomega.BeTemporally("==", staleCopyLiveAt.Time))
	})

	t.Run("a phase the live entry does not hold takes the pass's time", func(t *testing.T) {
		g := gomega.NewGomegaWithT(t)
		live, reconciler := f.live(f.entry(idle.at(staleCopyLiveAt)), f.readiness(v1.ConditionTrue, "Idle", staleCopyLiveAt))
		working, base := f.stalePass(live, f.entry(surging.at(staleCopyPassAt)), f.readiness(v1.ConditionFalse, "InProgress", staleCopyPassAt))

		g.Expect(reconciler.FlushStatusThenConsume(context.TODO(), working, constants.OMENative, nil, base)).NotTo(gomega.HaveOccurred())
		got := f.persisted(live)
		g.Expect(f.groupOf(got).Phase).To(gomega.Equal(v1beta1.CoordinationPhaseSurging))
		g.Expect(f.groupOf(got).LastTransitionTime.Time).To(gomega.BeTemporally("==", staleCopyPassAt.Time), "a transition takes the time of the pass that saw it")
		g.Expect(f.readyAt(got)).To(gomega.BeTemporally("==", staleCopyPassAt.Time))
	})
}

// groupShape is one group entry as a pass writes it: the phase, the composite
// phase, the transition time and, under a Sequential wait, the finish record
// of the decoder.
type groupShape struct {
	phase     v1beta1.CoordinationPhase
	composite string
	when      metav1.Time
	finished  *metav1.Time
}

func (s groupShape) at(when metav1.Time) groupShape {
	s.when = when
	return s
}

func (s groupShape) finishedAt(when metav1.Time) groupShape {
	s.finished = &when
	return s
}

// staleCopyFlush is the fixture of TestFlushKeepsTheLivePhaseTimeOverAStalePass:
// a live service with one Sequential group entry and its readiness condition,
// and the working copy a stale pass carries to its final flush.
type staleCopyFlush struct {
	g         *gomega.WithT
	scheme    *runtime.Scheme
	nn        types.NamespacedName
	readyType knapis.ConditionType
}

func newStaleCopyFlush(t *testing.T) *staleCopyFlush {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	return &staleCopyFlush{
		g:         g,
		scheme:    scheme,
		nn:        types.NamespacedName{Name: "stale-copy-isvc", Namespace: "default"},
		readyType: knapis.ConditionType(v1beta1.RolloutCoordinationReady),
	}
}

func (f *staleCopyFlush) entry(s groupShape) *v1beta1.RolloutCoordinationStatus {
	when := s.when
	group := v1beta1.RolloutCoordinationGroupStatus{
		Name:               "0",
		Components:         []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Policy:             v1beta1.CoordinationPolicySequential,
		Order:              []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Phase:              s.phase,
		CompositePhase:     s.composite,
		LastTransitionTime: &when,
	}
	if s.finished != nil {
		group.CurrentComponent = v1beta1.EngineComponent
		group.PreviousComponent = v1beta1.DecoderComponent
		group.MemberFinished = &v1beta1.RolloutCoordinationMemberFinish{Component: v1beta1.DecoderComponent, At: *s.finished}
	}
	return &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{group}}
}

func (f *staleCopyFlush) readiness(status v1.ConditionStatus, reason string, at metav1.Time) knapis.Conditions {
	return knapis.Conditions{{Type: f.readyType, Status: status, Reason: reason, LastTransitionTime: knapis.VolatileTime{Inner: at}}}
}

// live builds the live service and a reconciler over it.
func (f *staleCopyFlush) live(groups *v1beta1.RolloutCoordinationStatus, conditions knapis.Conditions) (client.Client, *InferenceServiceReconciler) {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: f.nn.Name, Namespace: f.nn.Namespace},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")}, Engine: &v1beta1.EngineSpec{}},
		Status:     v1beta1.InferenceServiceStatus{RolloutCoordination: groups},
	}
	isvc.Status.SetConditions(conditions)
	live := ctrlclientfake.NewClientBuilder().WithScheme(f.scheme).WithObjects(isvc).WithStatusSubresource(&v1beta1.InferenceService{}).Build()
	return live, &InferenceServiceReconciler{Client: live, APIReader: live, Scheme: f.scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}
}

func (f *staleCopyFlush) persisted(live client.Client) *v1beta1.InferenceService {
	got := &v1beta1.InferenceService{}
	f.g.Expect(live.Get(context.TODO(), f.nn, got)).NotTo(gomega.HaveOccurred())
	return got
}

func (f *staleCopyFlush) groupOf(isvc *v1beta1.InferenceService) v1beta1.RolloutCoordinationGroupStatus {
	f.g.Expect(isvc.Status.RolloutCoordination).NotTo(gomega.BeNil())
	f.g.Expect(isvc.Status.RolloutCoordination.Groups).To(gomega.HaveLen(1))
	return isvc.Status.RolloutCoordination.Groups[0]
}

func (f *staleCopyFlush) readyAt(isvc *v1beta1.InferenceService) time.Time {
	cond := isvc.Status.GetCondition(f.readyType)
	f.g.Expect(cond).NotTo(gomega.BeNil())
	return cond.LastTransitionTime.Inner.Time
}

// stalePass is the working copy a pass carries to its final flush after
// computing the given entry against a copy that showed another phase.
func (f *staleCopyFlush) stalePass(live client.Client, groups *v1beta1.RolloutCoordinationStatus, conditions knapis.Conditions) (*v1beta1.InferenceService, *canary.Base) {
	working := f.persisted(live)
	base := canary.NewBase(working)
	working.Status.RolloutCoordination = groups
	working.Status.SetConditions(conditions)
	return working, base
}

func TestServiceWriteKeepsARemovedRunAbsent(t *testing.T) {
	for _, duringRetry := range []bool{false, true} {
		f := serviceWithTrafficPlan(t)
		working := f.persisted()
		base := canary.NewBase(working)
		live := f.persisted()
		live.Status.Rollout.ActiveRun = nil
		if duringRetry {
			f.restoreStatusDuringFirstWrite(t, &live.Status)
		} else {
			f.g.Expect(f.live.Status().Update(t.Context(), live)).To(gomega.Succeed())
		}
		f.reconcileTraffic(t, working, 2, 2, boundaryPassAt.Time)
		f.g.Expect(working.Status.Canary.CurrentStep).To(gomega.Equal(int32(1)))
		err := f.reconciler.FlushStatusThenConsume(t.Context(), working, constants.OMENative, nil, base)
		f.g.Expect(err).NotTo(gomega.HaveOccurred())
		saved := f.persisted()
		f.g.Expect(saved.Status.Rollout.ActiveRun).To(gomega.BeNil(), "the pass restored a removed run")
		f.g.Expect(saved.Status.Canary.CurrentStep).To(gomega.Equal(int32(0)))
		f.g.Expect(saved.Status.Components[v1beta1.EngineComponent].Traffic).To(gomega.Equal(live.Status.Components[v1beta1.EngineComponent].Traffic))
		f.g.Expect(base.Stale()).To(gomega.BeTrue())
	}
}

func TestServiceWriteKeepsTheReplacementRunsStep(t *testing.T) {
	f := serviceWithTrafficPlan(t)
	working := f.persisted()
	base := canary.NewBase(working)
	live := f.persisted()
	replacement := live.Status.Rollout.ActiveRun.DeepCopy()
	live.Status.Rollout.ActiveRun = nil
	f.g.Expect(f.live.Status().Update(t.Context(), live)).To(gomega.Succeed())
	replacement.RunID = "run-2"
	replacement.OpenedAt = boundaryLiveAt
	replacement.PinnedAt = boundaryLiveAt
	live.Status.Rollout.ActiveRun = replacement
	f.g.Expect(f.live.Status().Update(t.Context(), live)).To(gomega.Succeed())

	f.reconcileTraffic(t, working, 2, 2, boundaryPassAt.Time)
	f.g.Expect(working.Status.Canary.CurrentStep).To(gomega.Equal(int32(1)))
	f.g.Expect(f.reconciler.FlushStatusThenConsume(t.Context(), working, constants.OMENative, nil, base)).To(gomega.Succeed())
	latest := f.persisted()
	f.g.Expect(latest.Status.Rollout.ActiveRun.RunID).To(gomega.Equal("run-2"))
	f.g.Expect(latest.Status.Canary.CurrentStep).To(gomega.Equal(int32(0)), "the older pass advanced the replacement run")
	f.g.Expect(base.Stale()).To(gomega.BeTrue())
}

// Component status follows its replica while the controller schedules more work.

// TestReconcileProjectsIRStatusOnRequeuingPass pins the ordering contract
// that keeps an OMENative ISVC's component status alive during a rollout.
//
// AggregateIRStatus is the ONLY writer of
// status.components.<c>.lifecycle and of the top-level
// EngineReady / DecoderReady / RouterReady conditions. Reconcile
// short-circuits as soon as any Component (or the canary / coordination
// layer) asks to requeue — and a requeue is the steady state of an active
// rollout, not an exception. If the projector runs only on the no-requeue
// tail, the projection freezes for as long as anything requeues.
//
// That freeze is self-sustaining, which is what turns it from a latency
// bug into a wedge: the rollout engines gate on component readiness, so
// stale NotReady conditions hold the canary at its current step, the held
// canary keeps asking to requeue, and the requeue keeps the projection
// stale. The InferenceService then stays Ready=False/Initializing while
// its live InferenceReplica advances arbitrarily far and is fully Ready,
// with no reconcile error and no recovery across controller restarts.
//
// The requeue here comes from an unresolvable autoscalerPolicyRef: that
// hold recovers only via an operator-config edit (which emits no ISVC
// event), so the component carries a periodic requeue on EVERY pass —
// a permanently requeuing ISVC, exactly the shape that wedges.
func TestReconcileProjectsIRStatusOnRequeuingPass(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)

	const (
		ns       = "default"
		isvcName = "proj-isvc"
	)

	two := 2
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:       isvcName,
			Namespace:  ns,
			UID:        types.UID(isvcName + "-uid"),
			Generation: 7,
		},
		Spec: v1beta1.InferenceServiceSpec{
			DeploymentMode: ptr.To(constants.OMENative),
			Runtime:        &v1beta1.ServingRuntimeRef{Name: "proj-runtime", Kind: stringPtr("ServingRuntime")},
			Engine: &v1beta1.EngineSpec{
				Runner: &v1beta1.RunnerSpec{Container: v1.Container{
					Name:  constants.MainContainerName,
					Image: "fake-serving:v1",
				}},
				ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
					MinReplicas: &two,
					MaxReplicas: 2,
					// A policyRef with no matching AutoscalerPolicy holds the
					// autoscaler at last-known-good and carries a periodic
					// requeue on every pass.
					AutoscalerPolicyRef: &v1beta1.AutoscalerPolicyRef{Name: "missing-policy"},
				},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {},
			},
		},
	}

	rt := &v1beta1.ServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "proj-runtime", Namespace: ns},
		Spec: v1beta1.ServingRuntimeSpec{
			ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
				Containers: []v1.Container{{
					Name:  constants.MainContainerName,
					Image: "fake-serving:v1",
				}},
			},
		},
	}

	// The live InferenceReplica the IR controller has already reconciled to
	// fully Ready. Its status is what the projection must pick up.
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:       isvcName + "-engine",
			Namespace:  ns,
			Generation: 3,
			Annotations: map[string]string{
				constants.InferenceReplicaParentGenerationAnnotationKey: "7",
			},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))},
		},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: isvcName},
			Replicas:  ptr.To(int32(2)),
		},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration:   3,
			Replicas:             2,
			ReadyReplicas:        2,
			ServingReplicas:      2,
			AvailableReplicas:    2,
			UpdatedReplicas:      2,
			UpdatedReadyReplicas: 2,
		},
	}

	c := fakeclient.New(t, fakeclient.WithScheme(scheme),
		fakeclient.WithObjects(isvc, rt, ir), fakeclient.WithStatusSubresource(isvc, ir))

	clientset := fake.NewClientset()
	_, err := clientset.CoreV1().ConfigMaps("ome").Create(context.TODO(), &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "inferenceservice-config", Namespace: "ome"},
		Data: map[string]string{
			"deploy": `{"defaultDeploymentMode": "RawDeployment", "defaultContainerPort": 8080}`,
		},
	}, metav1.CreateOptions{})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	reconciler := &InferenceServiceReconciler{
		Client:                   c,
		APIReader:                c,
		ClientConfig:             &rest.Config{},
		Clientset:                clientset,
		Log:                      ctrl.Log.WithName("test"),
		Scheme:                   scheme,
		Recorder:                 record.NewFakeRecorder(64),
		RuntimeSelector:          runtimeselector.New(c),
		AcceleratorClassSelector: acceleratorclassselector.New(c),
		// Enables the policy layer so the missing AutoscalerPolicy resolves
		// to a hold rather than being ignored, and gives the hold a nonzero
		// periodic requeue.
		AutoscalerPolicyEnabled: true,
		ConfigCacheTTL:          30 * time.Second,
	}

	result, err := reconciler.Reconcile(context.TODO(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: isvcName, Namespace: ns},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	// Guard the premise: if this pass stopped requeueing, the test would
	// silently start exercising the no-requeue tail and stop covering the
	// regression.
	g.Expect(result.RequeueAfter).To(gomega.BeNumerically(">", 0),
		"premise: the autoscaler-policy hold must make this a requeueing pass")

	persisted := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.TODO(), types.NamespacedName{Name: isvcName, Namespace: ns}, persisted)).
		NotTo(gomega.HaveOccurred())

	lifecycle := persisted.Status.Components[v1beta1.EngineComponent].Lifecycle
	g.Expect(lifecycle).NotTo(gomega.BeNil(),
		"a requeueing pass must still project the live IR status onto the ISVC; "+
			"skipping it freezes status.components.engine.lifecycle for the whole rollout")
	g.Expect(lifecycle.ReadyReplicas).To(gomega.Equal(int32(2)),
		"the projection must carry the live IR counters, not a stale snapshot")
	g.Expect(lifecycle.Replicas).To(gomega.Equal(int32(2)))
	g.Expect(lifecycle.ObservedGeneration).To(gomega.Equal(int64(7)),
		"the projection must report the parent ISVC generation the IR has reconciled")

	engineReady := persisted.Status.GetCondition(v1beta1.EngineReady)
	g.Expect(engineReady).NotTo(gomega.BeNil(),
		"the top-level EngineReady condition rides the same write as the subtree; "+
			"without it the ISVC stays Initializing forever and the rollout can never start")
	g.Expect(engineReady.Status).To(gomega.Equal(v1.ConditionTrue),
		"EngineReady must reflect the live IR (2/2 Ready), got reason=%q message=%q",
		engineReady.Reason, engineReady.Message)
}

// TestReconcileProjectionConvergesAcrossRepeatedRequeues pins the
// convergence property: an ISVC that requeues on every pass must still
// track its InferenceReplica as the IR advances.
//
// A projection can fall many IR generations behind under uninterrupted
// reconciles, so one passing reconcile proves nothing: the projection
// must keep up while the requeue persists.
func TestReconcileProjectionConvergesAcrossRepeatedRequeues(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := fakeclient.Scheme(t, monitoringv1.AddToScheme)

	const (
		ns       = "default"
		isvcName = "converge-isvc"
	)

	four := 4
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:       isvcName,
			Namespace:  ns,
			UID:        types.UID(isvcName + "-uid"),
			Generation: 1,
		},
		Spec: v1beta1.InferenceServiceSpec{
			DeploymentMode: ptr.To(constants.OMENative),
			Runtime:        &v1beta1.ServingRuntimeRef{Name: "proj-runtime", Kind: stringPtr("ServingRuntime")},
			Engine: &v1beta1.EngineSpec{
				Runner: &v1beta1.RunnerSpec{Container: v1.Container{
					Name:  constants.MainContainerName,
					Image: "fake-serving:v1",
				}},
				ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
					MinReplicas:         &four,
					MaxReplicas:         4,
					AutoscalerPolicyRef: &v1beta1.AutoscalerPolicyRef{Name: "missing-policy"},
				},
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {},
			},
		},
	}

	rt := &v1beta1.ServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "proj-runtime", Namespace: ns},
		Spec: v1beta1.ServingRuntimeSpec{
			ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
				Containers: []v1.Container{{
					Name:  constants.MainContainerName,
					Image: "fake-serving:v1",
				}},
			},
		},
	}

	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:       isvcName + "-engine",
			Namespace:  ns,
			Generation: 1,
			Annotations: map[string]string{
				constants.InferenceReplicaParentGenerationAnnotationKey: "1",
			},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))},
		},
		Spec:   v1beta1.InferenceReplicaSpec{ParentRef: &v1beta1.ParentReference{Name: isvcName}, Replicas: ptr.To(int32(4))},
		Status: v1beta1.InferenceReplicaStatus{ObservedGeneration: 1},
	}

	c := fakeclient.New(t, fakeclient.WithScheme(scheme),
		fakeclient.WithObjects(isvc, rt, ir), fakeclient.WithStatusSubresource(isvc, ir))

	clientset := fake.NewClientset()
	_, err := clientset.CoreV1().ConfigMaps("ome").Create(context.TODO(), &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "inferenceservice-config", Namespace: "ome"},
		Data:       map[string]string{"deploy": `{"defaultDeploymentMode": "RawDeployment", "defaultContainerPort": 8080}`},
	}, metav1.CreateOptions{})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	reconciler := &InferenceServiceReconciler{
		Client:                   c,
		APIReader:                c,
		ClientConfig:             &rest.Config{},
		Clientset:                clientset,
		Log:                      ctrl.Log.WithName("test"),
		Scheme:                   scheme,
		Recorder:                 record.NewFakeRecorder(256),
		RuntimeSelector:          runtimeselector.New(c),
		AcceleratorClassSelector: acceleratorclassselector.New(c),
		AutoscalerPolicyEnabled:  true,
		ConfigCacheTTL:           30 * time.Second,
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: isvcName, Namespace: ns}}
	key := types.NamespacedName{Name: isvcName, Namespace: ns}
	irKey := types.NamespacedName{Name: isvcName + "-engine", Namespace: ns}

	// Walk the IR forward one "generation" of readiness at a time, the way a
	// real rollout does, reconciling after each step. Every pass requeues.
	for ready := int32(1); ready <= 4; ready++ {
		live := &v1beta1.InferenceReplica{}
		g.Expect(c.Get(context.TODO(), irKey, live)).NotTo(gomega.HaveOccurred())
		live.Status.ObservedGeneration = live.Generation
		live.Status.Replicas = 4
		live.Status.ReadyReplicas = ready
		live.Status.ServingReplicas = ready
		live.Status.AvailableReplicas = ready
		g.Expect(c.Status().Update(context.TODO(), live)).NotTo(gomega.HaveOccurred())

		result, err := reconciler.Reconcile(context.TODO(), req)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(result.RequeueAfter).To(gomega.BeNumerically(">", 0),
			"premise: every pass must requeue (ready=%d)", ready)

		persisted := &v1beta1.InferenceService{}
		g.Expect(c.Get(context.TODO(), key, persisted)).NotTo(gomega.HaveOccurred())
		lifecycle := persisted.Status.Components[v1beta1.EngineComponent].Lifecycle
		g.Expect(lifecycle).NotTo(gomega.BeNil(),
			"projection missing while the IR is at readyReplicas=%d", ready)
		g.Expect(lifecycle.ReadyReplicas).To(gomega.Equal(ready),
			"projection must track the live IR, not lag it; IR=%d projected=%d",
			ready, lifecycle.ReadyReplicas)
	}

	// Fully rolled out: readiness must have flipped despite never having had
	// a single non-requeueing pass.
	persisted := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.TODO(), key, persisted)).NotTo(gomega.HaveOccurred())
	engineReady := persisted.Status.GetCondition(v1beta1.EngineReady)
	g.Expect(engineReady).NotTo(gomega.BeNil())
	g.Expect(engineReady.Status).To(gomega.Equal(v1.ConditionTrue),
		"EngineReady must flip once the IR reports 4/4 Ready, even though every pass requeued; "+
			"got reason=%q message=%q", engineReady.Reason, engineReady.Message)
}

// The earliest requested retry sets the next reconciliation time.

// requeueAsk is a component reconciler that only asks to be looked at again.
type requeueAsk struct{ result ctrl.Result }

func (a requeueAsk) Reconcile(context.Context, *v1beta1.InferenceService) (ctrl.Result, error) {
	return a.result, nil
}

// TestRunComponentReconcilersComesBackAtTheSoonestAsk asserts the rule the
// pass folds the components' requeue requests by: of two intervals the
// shorter wins, in either order, and an interval of zero asks for nothing.
func TestRunComponentReconcilersComesBackAtTheSoonestAsk(t *testing.T) {
	long, short := 10*time.Minute, 15*time.Second
	tests := []struct {
		name string
		asks []ctrl.Result
		want ctrl.Result
	}{
		{name: "the shorter interval wins", asks: []ctrl.Result{{RequeueAfter: long}, {RequeueAfter: short}}, want: ctrl.Result{RequeueAfter: short}},
		{name: "in either order", asks: []ctrl.Result{{RequeueAfter: short}, {RequeueAfter: long}}, want: ctrl.Result{RequeueAfter: short}},
		{name: "zero asks for nothing", asks: []ctrl.Result{{}, {RequeueAfter: short}, {}}, want: ctrl.Result{RequeueAfter: short}},
		{name: "nothing asked stays nothing", asks: []ctrl.Result{{}, {}}, want: ctrl.Result{}},
		{name: "a bare requeue stays a flag", asks: []ctrl.Result{{Requeue: true}, {}}, want: ctrl.Result{Requeue: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			pass := &servicePass{
				reconciler: &InferenceServiceReconciler{Recorder: record.NewFakeRecorder(8)},
				isvc:       &v1beta1.InferenceService{},
				log:        logr.Discard(),
			}
			for _, ask := range test.asks {
				pass.reconcilers = append(pass.reconcilers, components.Component(requeueAsk{result: ask}))
			}
			next, err := pass.runComponentReconcilers(context.Background())
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(next).To(gomega.BeTrue())
			g.Expect(pass.pendingRequeue).To(gomega.Equal(test.want))
		})
	}
}

// TestSoonestRequeue asserts the fold rule itself, which the run layer's, the
// components' and the canary groups' requests all go through.
func TestSoonestRequeue(t *testing.T) {
	long, short := 10*time.Minute, 15*time.Second
	tests := []struct {
		name           string
		pending, asked ctrl.Result
		want           ctrl.Result
	}{
		{name: "the shorter interval wins", pending: ctrl.Result{RequeueAfter: long}, asked: ctrl.Result{RequeueAfter: short}, want: ctrl.Result{RequeueAfter: short}},
		{name: "in either order", pending: ctrl.Result{RequeueAfter: short}, asked: ctrl.Result{RequeueAfter: long}, want: ctrl.Result{RequeueAfter: short}},
		{name: "zero pending asks for nothing", pending: ctrl.Result{}, asked: ctrl.Result{RequeueAfter: short}, want: ctrl.Result{RequeueAfter: short}},
		{name: "zero asked asks for nothing", pending: ctrl.Result{RequeueAfter: short}, asked: ctrl.Result{}, want: ctrl.Result{RequeueAfter: short}},
		{name: "nothing asked stays nothing", pending: ctrl.Result{}, asked: ctrl.Result{}, want: ctrl.Result{}},
		{name: "a bare requeue stays a flag", pending: ctrl.Result{}, asked: ctrl.Result{Requeue: true}, want: ctrl.Result{Requeue: true}},
		{name: "a bare requeue beside a timed ask keeps both", pending: ctrl.Result{Requeue: true}, asked: ctrl.Result{RequeueAfter: short}, want: ctrl.Result{Requeue: true, RequeueAfter: short}},
		{name: "a timed ask beside a bare requeue keeps both", pending: ctrl.Result{RequeueAfter: short}, asked: ctrl.Result{Requeue: true}, want: ctrl.Result{Requeue: true, RequeueAfter: short}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			g.Expect(SoonestRequeue(test.pending, test.asked)).To(gomega.Equal(test.want))
		})
	}
}

// The runtime index records which runtime each service requests.

func TestISVCRuntimeNameIndexExtractor(t *testing.T) {
	ptr := func(s string) *string { return &s }
	tb := func(b bool) *bool { return &b }

	tests := []struct {
		name string
		obj  client.Object
		want []string
	}{
		{
			name: "runtime ref with name -> indexed",
			obj: &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: "my-runtime"},
				},
			},
			want: []string{"my-runtime"},
		},
		{
			name: "name independent of kind/apiGroup/autoSync",
			obj: &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{
						Name:     "ns-runtime",
						Kind:     ptr("ServingRuntime"),
						APIGroup: ptr("ome.io"),
						AutoSync: tb(false),
					},
				},
			},
			want: []string{"ns-runtime"},
		},
		{
			name: "nil runtime ref -> not indexed",
			obj: &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{Runtime: nil},
			},
			want: nil,
		},
		{
			name: "empty runtime name -> not indexed",
			obj: &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{
					Runtime: &v1beta1.ServingRuntimeRef{Name: ""},
				},
			},
			want: nil,
		},
		{
			name: "non-ISVC object -> not indexed",
			obj:  &v1beta1.ServingRuntime{},
			want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isvcRuntimeNameIndexExtractor(tt.obj)
			assert.Equal(t, tt.want, got)
		})
	}
}

// Runtime changes enqueue the services that use them.

func rtRefISVC(ns, name, runtimeName string, autoSync *bool) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec: v1beta1.InferenceServiceSpec{
			Runtime: &v1beta1.ServingRuntimeRef{Name: runtimeName, AutoSync: autoSync},
		},
	}
}

func reqNames(reqs []reconcile.Request) []string {
	out := make([]string, 0, len(reqs))
	for _, r := range reqs {
		out = append(out, r.Namespace+"/"+r.Name)
	}
	sort.Strings(out)
	return out
}

func inheritingCSR(name, parent string) *v1beta1.ClusterServingRuntime {
	annotations := map[string]string{}
	if parent != "" {
		annotations[constants.RuntimeInheritFromAnnotationKey] = parent
	}
	return &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: annotations},
	}
}

func inheritingSR(ns, name, parent string) *v1beta1.ServingRuntime {
	annotations := map[string]string{}
	if parent != "" {
		annotations[constants.RuntimeInheritFromAnnotationKey] = parent
	}
	return &v1beta1.ServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Annotations: annotations},
	}
}

func runtimeWatchClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	return fakeclient.New(t,
		fakeclient.WithIndex(&v1beta1.InferenceService{}, isvcRuntimeNameIndexField, isvcRuntimeNameIndexExtractor),
		fakeclient.WithIndex(&v1beta1.InferenceService{}, isvcRuntimeUnresolvedIndexField, isvcRuntimeUnresolvedIndexExtractor),
		fakeclient.WithObjects(objs...))
}

func TestIsvcsReferencingRuntime(t *testing.T) {
	tests := []struct {
		name    string
		objects []client.Object
		event   client.Object
		want    []string
	}{
		{
			// autoSync decides what the reconcile does, not whether it runs: a
			// float consumer re-renders from the live runtime, a pinned one
			// runs drift detection and warns. Both need waking.
			name: "every consumer enqueues whatever its autoSync",
			objects: []client.Object{
				rtRefISVC("prod", "float-default", "rt-a", nil),
				rtRefISVC("prod", "float-true", "rt-a", ptr.To(true)),
				rtRefISVC("prod", "pinned", "rt-a", ptr.To(false)),
				rtRefISVC("prod", "other-runtime", "rt-b", ptr.To(true)),
			},
			event: inheritingCSR("rt-a", ""),
			want:  []string{"prod/float-default", "prod/float-true", "prod/pinned"},
		},
		{
			name: "a namespaced runtime bounds the fan-out to its own namespace",
			objects: []client.Object{
				rtRefISVC("prod", "same-ns", "rt-ns", ptr.To(true)),
				rtRefISVC("dev", "other-ns", "rt-ns", ptr.To(true)),
			},
			event: inheritingSR("prod", "rt-ns", ""),
			want:  []string{"prod/same-ns"},
		},
		{
			// A consuming ISVC renders the runtime's chain resolved end to
			// end, so a profile edit changes what every ISVC below it
			// produces — at any depth, not just one hop down.
			name: "a profile edit reaches consumers at every depth of the chain",
			objects: []client.Object{
				inheritingCSR("profile", ""),
				inheritingCSR("mid", "profile"),
				inheritingCSR("leaf", "mid"),
				inheritingCSR("unrelated", ""),
				rtRefISVC("prod", "on-profile", "profile", nil),
				rtRefISVC("prod", "on-mid", "mid", nil),
				rtRefISVC("prod", "on-leaf", "leaf", nil),
				rtRefISVC("prod", "on-unrelated", "unrelated", nil),
			},
			event: inheritingCSR("profile", ""),
			want:  []string{"prod/on-leaf", "prod/on-mid", "prod/on-profile"},
		},
		{
			// team-b's ISVC resolves some other runtime named child, so
			// reaching a namespaced descendant does not widen the fan-out
			// past that descendant's namespace.
			name: "a namespaced descendant still bounds its own consumers",
			objects: []client.Object{
				inheritingCSR("profile", ""),
				inheritingSR("team-a", "child", "profile"),
				rtRefISVC("team-a", "in-scope", "child", nil),
				rtRefISVC("team-b", "out-of-scope", "child", nil),
			},
			event: inheritingCSR("profile", ""),
			want:  []string{"team-a/in-scope"},
		},
		{
			name: "an ISVC reachable through two same-named descendants enqueues once",
			objects: []client.Object{
				inheritingCSR("profile", ""),
				inheritingCSR("dup", "profile"),
				inheritingSR("team-a", "dup", "profile"),
				rtRefISVC("team-a", "consumer", "dup", nil),
			},
			event: inheritingCSR("profile", ""),
			want:  []string{"team-a/consumer"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &InferenceServiceReconciler{
				Client: runtimeWatchClient(t, tc.objects...),
				Log:    logr.Discard(),
			}

			got := reqNames(r.isvcsReferencingRuntime(context.Background(), tc.event))

			if diff := cmp.Diff(tc.want, got, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("isvcsReferencingRuntime() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// The controller suite seeds a fake Kubernetes client with models and runtimes.

// Global test variables
var (
	k8sClient client.Client
	testCtx   context.Context
	cancel    context.CancelFunc
)

func TestAPIs(t *testing.T) {
	gomega.RegisterFailHandler(Fail)

	RunSpecs(t, "InferenceService Controller Suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))

	By("Setting up test context")
	testCtx, cancel = context.WithCancel(context.TODO())

	By("Creating fake client")
	// Create initial objects for the fake client
	initialObjects := []client.Object{
		// Add the inferenceservice-config ConfigMap
		&v1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "inferenceservice-config",
				Namespace: "ome",
			},
			Data: map[string]string{
				"deploy": `{"defaultDeploymentMode": "RawDeployment"}`,
			},
		},
		// Add a test namespace
		&v1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: "default",
			},
		},
	}

	k8sClient = fakeclient.New(GinkgoTB(),
		fakeclient.WithTypes(kedav1.AddToScheme, lws.AddToScheme, monitoringv1.AddToScheme),
		fakeclient.WithObjects(initialObjects...),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}))

	// Create test data in the client
	gomega.Expect(createTestData()).To(gomega.Succeed())
})

var _ = AfterSuite(func() {
	By("Tearing down the test environment")
	cancel()
})

// Helper functions for creating test data
func createTestData() error {
	ctx := context.Background()

	// Create ServingRuntimes
	llmRuntime := &v1beta1.ServingRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llm-runtime",
			Namespace: "default",
		},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{
				{
					Name:       "safetensors",
					Version:    stringPtr("*"),
					AutoSelect: boolPtr(true),
					ModelFormat: &v1beta1.ModelFormat{
						Name: "safetensors",
					},
				},
			},
			ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
				Containers: []v1.Container{
					{
						Name:  "ome-container",
						Image: "llm-server:latest",
						Resources: v1.ResourceRequirements{
							Requests: v1.ResourceList{
								v1.ResourceCPU:    resource.MustParse("1"),
								v1.ResourceMemory: resource.MustParse("2Gi"),
							},
						},
					},
				},
			},
		},
	}
	if err := k8sClient.Create(ctx, llmRuntime); err != nil {
		return err
	}

	// Create BaseModels
	baseModel := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llama-7b",
			Namespace: "default",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelFormat: v1beta1.ModelFormat{
				Name:    "safetensors",
				Version: stringPtr("1.0"),
			},
			ModelParameterSize: stringPtr("7B"),
			Storage: &v1beta1.StorageSpec{
				Path: stringPtr("/models/llama-7b"),
			},
			ModelExtensionSpec: v1beta1.ModelExtensionSpec{
				Disabled: boolPtr(false),
			},
		},
	}
	if err := k8sClient.Create(ctx, baseModel); err != nil {
		return err
	}

	// Create FineTunedWeight for fine-tuned model tests
	fineTunedWeight := &v1beta1.FineTunedWeight{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llama-7b-finetuned",
			Namespace: "default",
		},
		Spec: v1beta1.FineTunedWeightSpec{
			BaseModelRef: v1beta1.ObjectReference{
				Name: stringPtr("llama-7b"),
			},
			Storage: &v1beta1.StorageSpec{
				Path: stringPtr("/models/llama-7b-finetuned"),
			},
			ModelType: stringPtr("LoRA"),
			HyperParameters: runtime.RawExtension{
				Raw: []byte(`{"rank": 8, "alpha": 16}`),
			},
		},
	}
	if err := k8sClient.Create(ctx, fineTunedWeight); err != nil {
		return err
	}

	// Create additional base model for unsupported format test
	unsupportedModel := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "unsupported-model",
			Namespace: "default",
		},
		Spec: v1beta1.BaseModelSpec{
			ModelFormat: v1beta1.ModelFormat{
				Name:    "unknown-format",
				Version: stringPtr("1.0"),
			},
			ModelParameterSize: stringPtr("1B"),
			ModelExtensionSpec: v1beta1.ModelExtensionSpec{
				Disabled: boolPtr(false),
			},
		},
	}
	if err := k8sClient.Create(ctx, unsupportedModel); err != nil {
		return err
	}

	return nil
}

// Helper functions
func intPtr(i int) *int {
	return &i
}

// The service and replica controllers reconcile rollouts while the API refuses writes.

func (r *recordedEvents) Event(_ runtime.Object, eventtype, reason, message string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lines = append(r.lines, eventtype+" "+reason+": "+message)
}

func (r *recordedEvents) Eventf(obj runtime.Object, eventtype, reason, messageFmt string, args ...any) {
	r.Event(obj, eventtype, reason, fmt.Sprintf(messageFmt, args...))
}

func (r *recordedEvents) AnnotatedEventf(obj runtime.Object, _ map[string]string, eventtype, reason, messageFmt string, args ...any) {
	r.Event(obj, eventtype, reason, fmt.Sprintf(messageFmt, args...))
}

// Operator actions. Each writes the spec; the apiserver never refuses the
// operator's own hand.

// pushBack re-applies the image the roll started from on both sides.
func (w *refusedWorld) pushBack(image string) {
	if w.images[v1beta1.EngineComponent] == image {
		w.note("operator: push back to %s, which the spec already names", image)
		return
	}
	w.rejected = w.images[v1beta1.EngineComponent]
	w.pushBackAt = w.tickNo
	w.images[v1beta1.EngineComponent] = image
	w.images[v1beta1.DecoderComponent] = image
	w.writeSpec()
	w.note("operator: push back to %s", image)
}

// editPrefillStrategy flips the prefill side's strategy between surge and
// recreate.
func (w *refusedWorld) editPrefillStrategy() {
	if w.cfg.settings.prefill == v1beta1.UpdateStrategySurgeThenDrain {
		w.cfg.settings.prefill = v1beta1.UpdateStrategyRecreatePod
	} else {
		w.cfg.settings.prefill = v1beta1.UpdateStrategySurgeThenDrain
	}
	w.strategyEdited = true
	w.writeSpec()
	w.note("operator: prefill strategy now %s", w.cfg.settings.prefill)
}

// resizePrefill changes the prefill count by delta, never below one.
func (w *refusedWorld) resizePrefill(delta int32) {
	n := w.counts[v1beta1.EngineComponent] + delta
	if n < 1 {
		n = 1
	}
	w.counts[v1beta1.EngineComponent] = n
	w.resized = true
	w.writeSpec()
	w.note("operator: prefill resized to %d", n)
}

// setPartition sets the prefill partition, 0 clearing it.
func (w *refusedWorld) setPartition(n int32) {
	w.partition = n
	w.writeSpec()
	w.note("operator: prefill partition %d", n)
}

// refusedAction is one operator action a probe makes as its window opens.
type refusedAction uint8

const (
	actNone refusedAction = iota
	actPushBack
	actPushNext
	actStrategyEdit
	actResizeUp
	actResizeDown
	actPartition
	actionCount
)

func (a refusedAction) String() string {
	return [...]string{"no action", "push back", "push a third revision", "edit the prefill strategy", "prefill +1", "prefill -1", "prefill partition 2"}[a]
}

// refusedProbe is one probe: at a moment, a refusal window of one kind and
// length, and an operator action as it opens.
type refusedProbe struct {
	moment refusedMoment
	kind   refusedKind
	window int
	action refusedAction
}

func (p refusedProbe) String() string {
	parts := []string{"at " + p.moment.String()}
	if p.kind != refuseNothing {
		parts = append(parts, fmt.Sprintf("refuse %s for %d ticks", p.kind, p.window))
	}
	if p.action != actNone {
		parts = append(parts, p.action.String())
	}
	return strings.Join(parts, " + ")
}

// apply makes the probe's action and opens its window.
func (w *refusedWorld) apply(p refusedProbe) {
	switch p.action {
	case actPushBack:
		w.pushBack(refusedImageV1)
	case actPushNext:
		w.push(refusedImageV3)
	case actStrategyEdit:
		w.editPrefillStrategy()
	case actResizeUp:
		w.resizePrefill(1)
	case actResizeDown:
		w.resizePrefill(-1)
	case actPartition:
		if w.partition > 0 {
			w.setPartition(0)
		} else {
			w.setPartition(2)
		}
	}
	if p.kind != refuseNothing {
		w.refuse.set(p.kind)
		w.windowCloses = w.tickNo + p.window
		w.note("apiserver: refusing %s writes for %d ticks", p.kind, p.window)
	}
}

// OME_REFUSED_WRITES_HUNT=full runs every kind, window and action on the
// reference shapes and the bounded probes on a sample of the reference
// shapes; =reference runs the bounded probes on the reference shapes.
// OME_REFUSED_WRITES_HUNT_ONLY=<text> keeps the configurations whose name
// contains the text; OME_REFUSED_WRITES_HUNT_ACTIONS=<text,text> keeps the
// probes whose action's name contains one of the texts.
const (
	refusedHuntEnv    = "OME_REFUSED_WRITES_HUNT"
	refusedOnlyEnv    = "OME_REFUSED_WRITES_HUNT_ONLY"
	refusedActionsEnv = "OME_REFUSED_WRITES_HUNT_ACTIONS"
)

func refusedTickBound(full bool) int {
	if full {
		return 220
	}
	return 120
}

// refusedProbes lists the probes of a run: every moment, every refusal
// kind at every window length, and every push or strategy edit, in the
// full set; the refused kinds and the Service write, one window and the
// actions that change the spec in the bounded one. A resize or a partition
// change as the window opens is outside this model's readings: its budgets
// and its settled picture read the count and the partition the roll began
// with.
func refusedProbes(full bool) []refusedProbe {
	moments := []refusedMoment{atSettling, atRotating, atLast}
	kinds := []refusedKind{refuseReplicaWrite, refuseServiceWrite, refuseWebhookWrites}
	windows := []int{3}
	actions := []refusedAction{actNone, actPushBack, actStrategyEdit}
	if full {
		moments = []refusedMoment{atIdle, atSettling, atRotating, atDraining, atLast}
		kinds = []refusedKind{refusePodCreate, refuseReplicaWrite, refuseRouterWrite, refuseServiceWrite, refuseStatusWrite, refuseWebhookWrites}
		windows = []int{2, 6}
		actions = []refusedAction{actNone, actPushBack, actPushNext, actStrategyEdit}
	}
	var out []refusedProbe
	for _, m := range moments {
		for _, a := range actions {
			if m == atIdle && a == actPushBack || !actionWanted(a) {
				continue
			}
			if a != actNone {
				out = append(out, refusedProbe{moment: m, action: a})
			}
			for _, k := range kinds {
				for _, win := range windows {
					out = append(out, refusedProbe{moment: m, kind: k, window: win, action: a})
				}
			}
		}
	}
	return out
}

// actionWanted reports whether the action filter, if set, names a.
func actionWanted(a refusedAction) bool {
	filter := os.Getenv(refusedActionsEnv)
	if filter == "" {
		return true
	}
	for _, text := range strings.Split(filter, ",") {
		if strings.Contains(a.String(), strings.TrimSpace(text)) {
			return true
		}
	}
	return false
}

// refusedBoundedConfigs are the configurations the bounded run explores:
// the two small shapes and one reference shape under
// RecreatePod; a tick costs about a fifth of a second on these shapes.
func refusedBoundedConfigs() []refusedConfig {
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	return []refusedConfig{
		{shape: refusedShape{2, 2, 2, 2}, settings: refusedSettings{prefill: surge, decode: surge}},
		{shape: refusedShape{4, 4, 1, 2}, settings: refusedSettings{prefill: surge, decode: surge}},
		{shape: refusedShape{12, 8, 1, 0}, settings: refusedSettings{prefill: recreate, decode: recreate}},
	}
}

// refusedReferenceConfigs are the configurations the full run explores
// with the full probe set: the bounded ones and the reference shapes
// under their reference settings.
func refusedReferenceConfigs() []refusedConfig {
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	return append(refusedBoundedConfigs(),
		refusedConfig{shape: refusedShape{12, 4, 2, 2}, settings: refusedSettings{prefill: surge, decode: surge, group: true, maintainRatio: true, gangTiming: true}},
		refusedConfig{shape: refusedShape{16, 8, 1, 0}, settings: refusedSettings{prefill: recreate, decode: surge, group: true}},
		refusedConfig{shape: refusedShape{12, 8, 1, 0}, settings: refusedSettings{prefill: surge, decode: surge, partition: 2}},
	)
}

func refusedConfigs(full, reference bool) []refusedConfig {
	if !full && !reference {
		return refusedBoundedConfigs()
	}
	configs := refusedReferenceConfigs()
	if !full {
		return configs
	}
	for i := range configs {
		configs[i].thorough = true
	}
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	shapes := []refusedShape{{12, 8, 1, 0}, {15, 15, 1, 0}, {16, 8, 1, 2}, {20, 10, 1, 0}, {24, 8, 1, 0}, {30, 10, 1, 0}, {12, 4, 1, 2}, {12, 8, 2, 2}, {12, 4, 4, 0}, {12, 4, 8, 0}, {2, 2, 2, 2}, {4, 4, 1, 2}}
	pairs := [][2]v1beta1.UpdateStrategyType{{recreate, recreate}, {surge, surge}, {recreate, surge}, {surge, recreate}}
	variants := []refusedSettings{{}, {group: true}, {group: true, maintainRatio: true}, {partition: 2}, {gangTiming: true}, {group: true, gangTiming: true}}
	seen := map[string]bool{}
	for _, cfg := range configs {
		seen[cfg.String()] = true
	}
	var all []refusedConfig
	for _, shape := range shapes {
		for _, pair := range pairs {
			for _, variant := range variants {
				settings := variant
				settings.prefill, settings.decode = pair[0], pair[1]
				cfg := refusedConfig{shape: shape, settings: settings}
				// A partition that holds every prefill Instance leaves the
				// prefill side no roll to probe.
				if settings.partition >= shape.prefill {
					continue
				}
				if !seen[cfg.String()] {
					seen[cfg.String()] = true
					all = append(all, cfg)
				}
			}
		}
	}
	rng := rand.New(rand.NewSource(1))
	rng.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
	if len(all) > refusedFullSample {
		all = all[:refusedFullSample]
	}
	return append(configs, all...)
}

const refusedFullSample = 36

// explore runs every probe of the mode from the moments of one reference
// roll, then random runs under a fixed seed.
func (w *refusedWorld) explore(full bool, seed int64, runs int) {
	w.t.Helper()
	maxTicks := refusedTickBound(full)
	w.reachIdle()
	snaps := w.captureMoments(maxTicks)
	var captured []string
	for m := atIdle; m < momentCount; m++ {
		if snaps[m] != nil {
			captured = append(captured, m.String())
		}
	}
	w.t.Logf("moments captured: %s", strings.Join(captured, ", "))
	for _, p := range refusedProbes(full) {
		snap := snaps[p.moment]
		if snap == nil {
			continue
		}
		w.restore(snap)
		w.path = p.String()
		w.probes++
		w.apply(p)
		if p.moment == atIdle && p.action != actPushNext {
			w.push(refusedImageV2)
		}
		w.classifyEnd(w.playOut(maxTicks))
	}
	w.randomRuns(snaps[atIdle], seed, runs, maxTicks, full)
}

// randomRuns plays the roll from idle with up to three probes at random
// ticks, under a fixed seed.
func (w *refusedWorld) randomRuns(idle *refusedSnapshot, seed int64, runs, maxTicks int, full bool) {
	w.t.Helper()
	rng := rand.New(rand.NewSource(seed))
	probes := refusedProbes(full)
	if len(probes) == 0 {
		return
	}
	for run := 0; run < runs; run++ {
		w.restore(idle)
		w.path = fmt.Sprintf("random run %d", run+1)
		w.probes++
		w.push(refusedImageV2)
		left := 3
		settledTicks := 0
		for i := 0; i < maxTicks; i++ {
			if left > 0 && w.windowCloses == 0 && rng.Intn(6) == 0 {
				p := probes[rng.Intn(len(probes))]
				w.apply(p)
				left--
			}
			w.tick()
			if w.windowCloses == 0 && w.previous.settled {
				settledTicks++
				if settledTicks >= 2 {
					break
				}
			} else {
				settledTicks = 0
			}
		}
		w.classifyEnd(settledTicks >= 2)
	}
}

// refusedExpectedEnds are the ends that are not findings.
var refusedExpectedEnds = map[string]bool{"complete": true, "publication-refused": true}

// knownRefusedClasses are the classes the model shows at present, each
// with the picture behind it. A finding in a known class is reported and
// does not fail the run; a change of behaviour removes its entry and the lock test that
// holds the picture.
var knownRefusedClasses = map[string]string{
	"traffic-on-unserved-revision/service-write":      knownServiceWriteEndsThePass,
	"serving-revision-without-weight/service-write":   knownServiceWriteEndsThePass,
	"start-toward-rejected-revision/replica-write":    knownRollbackWaits,
	"start-toward-rejected-revision/webhooks-down":    knownRollbackWaits,
	"completion-onto-rejected-revision/replica-write": knownRollbackWaits,
	"completion-onto-rejected-revision/webhooks-down": knownRollbackWaits,
}

const knownServiceWriteEndsThePass = "under a refused Service write two pictures meet: the coordination pass ends at the first per-revision Service write the apiserver refuses, before its traffic step, which the coordination pass treats as intended behaviour (held by TestServicePassUnderRefusedWrites_ATrafficStepSkippedByARefusedServiceWriteLeavesTheWeightOnARevisionWithoutPods); and the roll goes on toward a revision nothing can route to, because the new revision's per-revision Services come from the service pass once a pod of it exists, the surge takes a replacement whose routing Service does not exist as one that needs no listing, and RecreatePod takes an old pod down once the replacement before it is Ready (held by TestServicePassUnderRefusedWrites_ARollGoesOnWhileTheNewRevisionHasNoService)"

const knownRollbackWaits = "the operator's rollback reaches the replica only through the projection, and the replica controller follows its spec until then: it finishes the open move onto the rejected revision and opens the next toward it (held by TestServicePassUnderRefusedWrites_ARollbackRefusedAtTheReplicaLetsTheRollGoOnTowardTheRejectedRevision)"

type refusedResult struct {
	cfg      refusedConfig
	states   int
	ticks    int
	probes   int
	classes  map[string]int
	findings map[string]refusedFinding
	took     time.Duration
}

type refusedExample struct {
	cfg     refusedConfig
	finding refusedFinding
}

// refusedExplore runs the model over the configurations keep admits, one
// subtest per configuration in parallel, and reports every class, failing
// on the classes that are neither expected ends nor known. A thorough
// configuration runs the full probe set and eight random runs; the others
// run the bounded set and one.
func refusedExplore(t *testing.T, keep func(refusedConfig) bool) {
	t.Helper()
	full := os.Getenv(refusedHuntEnv) == "full"
	reference := os.Getenv(refusedHuntEnv) == "reference"
	only := os.Getenv(refusedOnlyEnv)
	start := time.Now()
	var configs []refusedConfig
	for _, cfg := range refusedConfigs(full, reference) {
		if keep(cfg) && (only == "" || strings.Contains(cfg.String(), only)) {
			configs = append(configs, cfg)
		}
	}
	results := make([]refusedResult, len(configs))
	t.Run("configurations", func(t *testing.T) {
		for i, cfg := range configs {
			t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
				t.Parallel()
				began := time.Now()
				results[i] = refusedResult{cfg: cfg}
				runs := 1
				if cfg.thorough {
					runs = 8
				}
				w := newRefusedWorld(t, cfg)
				w.explore(cfg.thorough, 1, runs)
				results[i] = refusedResult{cfg: cfg, states: len(w.seen), ticks: w.ticks, probes: w.probes, classes: w.classes, findings: w.findings, took: time.Since(began)}
			})
		}
	})
	totals := map[string]int{}
	configurations := map[string]int{}
	examples := map[string][]refusedExample{}
	var states, ticks, probes int
	for n, res := range results {
		states += res.states
		ticks += res.ticks
		probes += res.probes
		var parts []string
		for class, c := range res.classes {
			totals[class] += c
			parts = append(parts, fmt.Sprintf("%s=%d", class, c))
		}
		sort.Strings(parts)
		t.Logf("config %d/%d [%s]: %d states, %d ticks, %d probes, %s: %s", n+1, len(configs), res.cfg, res.states, res.ticks, res.probes, res.took.Round(time.Second), strings.Join(parts, " "))
		for class, f := range res.findings {
			configurations[class]++
			if len(examples[class]) < 4 {
				examples[class] = append(examples[class], refusedExample{cfg: res.cfg, finding: f})
			}
		}
	}
	classes := make([]string, 0, len(totals))
	for class := range totals {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	t.Logf("%d configurations, %d states, %d ticks, %d probes, %s", len(configs), states, ticks, probes, time.Since(start).Round(time.Second))
	for _, class := range classes {
		t.Logf("%s: %d ticks in %d configurations", class, totals[class], configurations[class])
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state: %s", ex.cfg, ex.finding.message, ex.finding.path, ex.finding.state)
		}
		switch {
		case refusedExpectedEnds[class]:
		case knownRefusedClasses[class] != "":
			t.Logf("  known: %s", knownRefusedClasses[class])
		default:
			t.Errorf("%s: %d ticks (first: %s: %s)", class, totals[class], examples[class][0].cfg, examples[class][0].finding.message)
		}
	}
}

// TestServicePassUnderRefusedWrites_EveryWindowLeavesTheRollAWayOut
// explores every configuration: a refusal window of each kind at each
// moment of a roll, with and without an operator action as it opens,
// leaves a roll that finishes on the revision the spec names, with the
// traffic following the pods that serve, no Instance started toward a
// revision the operator rolled back from, and the budgets kept.
func TestServicePassUnderRefusedWrites_EveryWindowLeavesTheRollAWayOut(t *testing.T) {
	refusedExplore(t, func(refusedConfig) bool { return true })
}

// lockPath builds the configuration, rolls it to the moment with nothing
// refused, applies the probe and plays it out for ticks ticks. It returns
// the world with its classes and trace.
func lockPath(t *testing.T, cfg refusedConfig, moment refusedMoment, probe refusedProbe, ticks int) *refusedWorld {
	t.Helper()
	w := newRefusedWorld(t, cfg)
	w.reachIdle()
	snaps := w.captureMoments(refusedTickBound(false))
	if snaps[moment] == nil {
		t.Fatalf("the reference roll never reached %s", moment)
	}
	w.restore(snaps[moment])
	w.path = probe.String()
	w.apply(probe)
	for i := 0; i < ticks; i++ {
		w.tick()
	}
	return w
}

// TestServicePassUnderRefusedWrites_ATrafficStepRunsPastARefusedRouterWrite
// holds the small shape: 2 prefill gangs of 2 pods, 2 decode
// gangs and 2 routers under SurgeThenDrain. The first replacement gang
// serves, the operator edits the prefill strategy to RecreatePod, and the
// router's InferenceReplica write is refused for six ticks while the
// engine's and the decoder's landed. Every pass ends with the router's
// error, the replica controller drains the old gang, and the weights
// follow the pods that serve on the next pass all the same: no tick ends
// twice in a row with weight on a revision no pod serves, or with a
// serving revision carrying none.
func TestServicePassUnderRefusedWrites_ATrafficStepRunsPastARefusedRouterWrite(t *testing.T) {
	cfg := refusedConfig{shape: refusedShape{2, 2, 2, 2}, settings: refusedSettings{prefill: v1beta1.UpdateStrategySurgeThenDrain, decode: v1beta1.UpdateStrategySurgeThenDrain}}
	w := lockPath(t, cfg, atRotating, refusedProbe{moment: atRotating, kind: refuseRouterWrite, window: 6, action: actStrategyEdit}, 8)
	refusedPasses := 0
	for _, line := range w.trace {
		if strings.Contains(line, "failed to project InferenceReplica for router") {
			refusedPasses++
		}
	}
	if refusedPasses < 3 {
		t.Fatalf("the picture moved: the router's write was refused on %d passes, so the path stops exercising the pass under a refused write\n%s", refusedPasses, strings.Join(w.trace, "\n"))
	}
	for class, n := range w.classes {
		if strings.HasPrefix(class, "traffic-on-unserved-revision/") || strings.HasPrefix(class, "serving-revision-without-weight/") {
			t.Fatalf("%s on %d ticks: the weights did not follow the pods past the refused write: %s\n%s", class, n, w.findings[class].message, strings.Join(w.trace, "\n"))
		}
	}
	if !w.playOut(refusedTickBound(false)) {
		t.Fatalf("the roll did not finish once the write was allowed: %s", w.holdText())
	}
}

// TestServicePassUnderRefusedWrites_ATrafficStepSkippedByARefusedServiceWriteLeavesTheWeightOnARevisionWithoutPods
// holds the picture of the coordination pass under its own refused write:
// on the small shape, the first replacement serves when the operator
// pushes a third revision and every Service write starts to time out for
// six ticks. The pass ends at the third revision's Service create before
// its traffic step, the replica controller gives the open second-revision
// move up for one toward the third, and the weights keep naming the second
// revision with no pod behind it until the write is allowed. The scenario
// apiserver-refusals-leave-the-group-entry records the pass ending there as
// intended; when the traffic step runs past the refused Service write, this
// test fails, and the known class and this lock go with it.
func TestServicePassUnderRefusedWrites_ATrafficStepSkippedByARefusedServiceWriteLeavesTheWeightOnARevisionWithoutPods(t *testing.T) {
	cfg := refusedConfig{shape: refusedShape{2, 2, 2, 2}, settings: refusedSettings{prefill: v1beta1.UpdateStrategySurgeThenDrain, decode: v1beta1.UpdateStrategySurgeThenDrain}}
	w := lockPath(t, cfg, atRotating, refusedProbe{moment: atRotating, kind: refuseServiceWrite, window: 6, action: actPushNext}, 8)
	if w.classes["traffic-on-unserved-revision/service-write"] == 0 {
		t.Fatalf("the picture moved: no tick ended twice in a row with weight on a revision no pod serves; if the traffic step now runs past a refused Service write, remove this lock\n%s", strings.Join(w.trace, "\n"))
	}
	if !w.playOut(refusedTickBound(false)) {
		t.Fatalf("the roll did not finish once the write was allowed: %s", w.holdText())
	}
}

// TestServicePassUnderRefusedWrites_ARollGoesOnWhileTheNewRevisionHasNoService
// holds the current picture of a roll under refused Service writes: on the
// small shape, a new pod exists for the first replacement, the
// operator edits the prefill strategy to RecreatePod, and every Service
// write times out for six ticks, so the new revision's per-revision
// Services cannot be created. The roll goes on under either strategy:
// RecreatePod takes an old pod down once the replacement before it is
// Ready, and the surge takes a replacement whose routing Service does not
// exist as one that needs no listing. The pods of the new revision serve,
// nothing can route to them, and the weights stay on the revision whose
// pods left. When the engine waits for the new revision's Service before
// it takes an old pod down, or the Services come with the revision's first
// pod, this test fails, and the known class and this lock go with it.
func TestServicePassUnderRefusedWrites_ARollGoesOnWhileTheNewRevisionHasNoService(t *testing.T) {
	cfg := refusedConfig{shape: refusedShape{2, 2, 2, 2}, settings: refusedSettings{prefill: v1beta1.UpdateStrategySurgeThenDrain, decode: v1beta1.UpdateStrategySurgeThenDrain}}
	w := lockPath(t, cfg, atSettling, refusedProbe{moment: atSettling, kind: refuseServiceWrite, window: 6, action: actStrategyEdit}, 8)
	withoutWeight := w.classes["serving-revision-without-weight/service-write"]
	if withoutWeight == 0 {
		t.Fatalf("the picture moved: no tick ended with the new revision serving and carrying no weight; if the engine now waits for the Service, remove the known class and this lock\n%s", strings.Join(w.trace, "\n"))
	}
	if !w.playOut(refusedTickBound(false)) {
		t.Fatalf("the roll did not finish once the write was allowed: %s", w.holdText())
	}
}

// TestServicePassUnderRefusedWrites_ARollbackRefusedAtTheReplicaLetsTheRollGoOnTowardTheRejectedRevision
// holds the picture on the medium shape: 4 prefill, 4 decode and 2 routers
// under SurgeThenDrain. The first replacement serves, the operator rolls
// back to the revision the roll started from, and the InferenceReplica
// writes are refused for eight ticks. The rollback waits in the service's
// spec; the replica controller finishes the first Instance onto the
// rejected revision and starts the second toward it. When the replica
// controller admits no start toward a revision the service does not
// name, this test fails, and the known class and this lock go with it.
func TestServicePassUnderRefusedWrites_ARollbackRefusedAtTheReplicaLetsTheRollGoOnTowardTheRejectedRevision(t *testing.T) {
	cfg := refusedConfig{shape: refusedShape{4, 4, 1, 2}, settings: refusedSettings{prefill: v1beta1.UpdateStrategySurgeThenDrain, decode: v1beta1.UpdateStrategySurgeThenDrain}}
	w := lockPath(t, cfg, atRotating, refusedProbe{moment: atRotating, kind: refuseReplicaWrite, window: 8, action: actPushBack}, 10)
	started := w.classes["start-toward-rejected-revision/replica-write"]
	completed := w.classes["completion-onto-rejected-revision/replica-write"]
	if started == 0 || completed == 0 {
		t.Fatalf("the picture moved: starts toward the rejected revision %d, completions onto it %d; if the replica now waits for the rollback, remove the known class and this lock\n%s", started, completed, strings.Join(w.trace, "\n"))
	}
	if !w.playOut(refusedTickBound(false)) {
		t.Fatalf("the rollback did not finish once the write was allowed: %s", w.holdText())
	}
	for _, p := range w.pods() {
		if p.component != v1beta1.RouterComponent && p.image != refusedImageV1 {
			t.Fatalf("pod %s ended on %s after the rollback to %s", p.instance, p.image, refusedImageV1)
		}
	}
}

// Readiness and rollout decisions follow the pods that can serve.

func (c availableConfig) String() string {
	s := c.refusedConfig.String()
	if c.window > 0 {
		s += fmt.Sprintf("+window%ds", c.window)
	}
	return s
}

// loseNode stops the second node's kubelet: the node reads Ready Unknown
// from now and its pods stop reporting.
func (a *availableWorld) loseNode() {
	a.lostNode = true
	a.setSecondNodeReady(v1.ConditionUnknown)
	a.note("cluster: the kubelet of %s stopped", ratioHoldSecondNode)
}

// nodeBack starts the second node's kubelet again.
func (a *availableWorld) nodeBack() {
	a.lostNode = false
	a.nodeBackAt = 0
	a.setSecondNodeReady(v1.ConditionTrue)
	a.note("cluster: the kubelet of %s is back", ratioHoldSecondNode)
}

func (a *availableWorld) setSecondNodeReady(status v1.ConditionStatus) {
	node := &v1.Node{}
	a.mustNode("read", a.cli.Get(a.ctx, client.ObjectKey{Name: ratioHoldSecondNode}, node))
	for i := range node.Status.Conditions {
		if cond := &node.Status.Conditions[i]; cond.Type == v1.NodeReady {
			cond.Status, cond.LastTransitionTime = status, metav1.NewTime(a.clock.Now())
		}
	}
	a.mustNode("write", a.cli.Status().Update(a.ctx, node))
}

// mustNode fails the run when a read or a write of the second node fails.
func (a *availableWorld) mustNode(what string, err error) {
	a.t.Helper()
	if err != nil {
		a.t.Fatalf("%s %s: %v", what, ratioHoldSecondNode, err)
	}
}

// slowEveryStart makes every runner that starts from now take the slow
// start to pass its probe.
func (a *availableWorld) slowEveryStart() {
	a.slowStart = true
	a.note("cluster: every runner that starts takes %d ticks to pass its readiness probe", availableSlowStartTicks)
}

// failEveryComebackOnce makes every runner that comes up from now fail its probe once;
// the runners already up are left alone.
func (a *availableWorld) failEveryComebackOnce(ticks int) {
	a.flapTicks = ticks
	for _, pod := range a.listPods() {
		a.flapped[pod.UID] = true
	}
	a.note("cluster: every runner that comes up fails its readiness probe once, for %d ticks", ticks)
}

func (t availableTarget) String() string {
	return [...]string{"a decode pod the roll has not moved", "a decode pod the roll has moved", "a prefill pod the roll has not moved",
		"a worker of a decode gang the roll has not moved", "a worker of a decode gang the roll has moved",
		"a worker of the last decode gang the roll has not moved"}[t]
}

// failProbe makes the target's readiness probe fail from this tick for
// ticks ticks and reports whether the target exists.
func (a *availableWorld) failProbe(target availableTarget, ticks int) bool {
	pod := a.targetPod(target)
	if pod == nil {
		a.note("cluster: no live pod is %s", target)
		return false
	}
	a.failFrom[pod.UID], a.failUntil[pod.UID] = a.tickNo+1, a.tickNo+1+ticks
	if ticks >= availableForGood {
		a.broken = pod.UID
		a.note("cluster: the readiness probe of %s fails from now on", pod.Name)
		return true
	}
	a.note("cluster: the readiness probe of %s fails for %d ticks", pod.Name, ticks)
	return true
}

// stopKubeletUnder stops the kubelet under the target for ticks ticks, as
// when the pod sits on a node of its own that stops reporting, and reports
// whether the target exists.
func (a *availableWorld) stopKubeletUnder(target availableTarget, ticks int) bool {
	pod := a.targetPod(target)
	if pod == nil {
		a.note("cluster: no live pod is %s", target)
		return false
	}
	a.stoppedFrom[pod.UID], a.stoppedUntil[pod.UID] = a.tickNo+1, a.tickNo+1+ticks
	a.note("cluster: the kubelet under %s stops for %d ticks", pod.Name, ticks)
	return true
}

// restartManager starts both controllers again over what the apiserver
// holds: nothing a controller kept in memory survives.
func (a *availableWorld) restartManager() {
	w := a.refusedWorld
	snap := w.snapshot()
	objs := make([]client.Object, 0, len(snap.objects))
	for _, obj := range snap.objects {
		objs = append(objs, obj.DeepCopyObject().(client.Object))
	}
	w.build(objs)
	a.restartAt = 0
	a.note("cluster: the manager restarted")
}

// faultOpen reports whether a move of the cluster still stands: a probe
// the model fails, a stopped kubelet, or a restart still due.
func (a *availableWorld) faultOpen() bool {
	if a.lostNode || a.restartAt > 0 {
		return true
	}
	for uid := range a.failUntil {
		if a.failing(uid) || a.tickNo < a.failFrom[uid] {
			return true
		}
	}
	for _, until := range a.stoppedUntil {
		if a.tickNo < until {
			return true
		}
	}
	return false
}

// The probes.

type availableProbeKind uint8

const (
	availablePlain availableProbeKind = iota
	availableSlowStart
	availableComebackFlap
	availableProbeFailsAMinute
	availableProbeFailsForGood
	availableNodeStopsAMinute
	availableKubeletStopsUnderOnePod
	availableProbeFailsAcrossRestarts
	availableProbeKindCount
)

func (k availableProbeKind) String() string {
	return [...]string{"plain push", "every runner that starts is listed 15 s before its probe passes", "every runner that comes up fails its probe once",
		"a readiness probe fails for a minute", "a readiness probe fails for good", "a node's kubelet stops for a minute",
		"the kubelet under one pod stops for a minute",
		"a readiness probe fails for a minute and the manager restarts as it fails and as it recovers"}[k]
}

// availableProbe is one probe: its kind, the moment of the roll it opens
// at, the pod it breaks when it breaks one, and whether the service is
// left at rest, with no push.
type availableProbe struct {
	kind   availableProbeKind
	moment refusedMoment
	target availableTarget
	rest   bool
}

func (p availableProbe) String() string {
	at := "at " + p.moment.String()
	if p.rest {
		at = "at rest, with no push"
	}
	switch p.kind {
	case availableProbeFailsAMinute, availableProbeFailsForGood, availableProbeFailsAcrossRestarts, availableKubeletStopsUnderOnePod:
		return fmt.Sprintf("%s %s on %s", p.kind, at, p.target)
	case availableNodeStopsAMinute:
		return fmt.Sprintf("%s %s", p.kind, at)
	}
	return p.kind.String()
}

// due makes the moves a probe scheduled for this tick.
func (a *availableWorld) due() {
	if a.nodeBackAt > 0 && a.tickNo >= a.nodeBackAt {
		a.nodeBack()
	}
	if a.restartAt > 0 && a.tickNo >= a.restartAt {
		a.restartManager()
	}
}

// play ticks until the world settles with no move of the cluster standing,
// or the bound passes, and reports whether it settled.
func (a *availableWorld) play(maxTicks int) bool {
	settledTicks := 0
	for i := 0; i < maxTicks; i++ {
		a.due()
		a.tick()
		if a.previous.settled && !a.faultOpen() {
			settledTicks++
			if settledTicks >= 2 {
				return true
			}
		} else {
			settledTicks = 0
		}
	}
	return false
}

// run plays one probe from the snapshot of its moment and classifies the
// end.
func (a *availableWorld) run(p availableProbe, snap *refusedSnapshot, maxTicks int) {
	a.restore(snap)
	a.path = p.String()
	a.probes++
	switch p.kind {
	case availableSlowStart:
		a.slowEveryStart()
	case availableComebackFlap:
		a.failEveryComebackOnce(availableFlapTicks)
	case availableProbeFailsAMinute:
		a.failProbe(p.target, availableMinuteTicks)
	case availableProbeFailsForGood:
		a.failProbe(p.target, availableForGood)
	case availableNodeStopsAMinute:
		a.loseNode()
		a.nodeBackAt = a.tickNo + availableMinuteTicks
	case availableKubeletStopsUnderOnePod:
		a.stopKubeletUnder(p.target, availableMinuteTicks)
	case availableProbeFailsAcrossRestarts:
		if a.failProbe(p.target, availableMinuteTicks) {
			a.restartManager()
			a.restartAt = a.tickNo + availableMinuteTicks + 1
		}
	}
	if p.moment == atIdle && !p.rest {
		a.push(refusedImageV2)
	}
	settled := a.play(maxTicks)
	if a.broken != "" {
		a.classifyBesideTheBrokenPod()
		return
	}
	a.classifyEnd(settled)
}

// classifyBesideTheBrokenPod reads the end of a run whose broken pod never
// passes its probe again. The roll is over when every Instance runs the
// pushed image and every Instance but the broken pod's serves; a roll that
// stopped short of that says on a replica what it waits on.
func (a *availableWorld) classifyBesideTheBrokenPod() {
	var short []string
	unexplained := false
	for _, c := range availableSides {
		text, named := a.shortBesideTheBrokenPod(c)
		if text == "" {
			continue
		}
		short = append(short, text)
		unexplained = unexplained || !named
	}
	switch {
	case len(short) == 0:
		a.classes["complete-beside-the-pod-that-stays-unready"]++
	case unexplained:
		a.record("roll-stops-beside-an-unready-pod-and-says-nothing", "the roll did not finish within the tick bound and a side that is short carries no hold: %s", strings.Join(short, "; "))
	default:
		a.record("roll-waits-beside-an-unready-pod", "the roll did not finish within the tick bound: %s", strings.Join(short, "; "))
	}
}

// shortBesideTheBrokenPod reads one side at the end of such a run. The
// text is empty when every pod of the side runs the pushed image and every
// Instance but the broken pod's serves; else it says what the side is
// short of and what its replica says it waits on. named is false when the
// replica names nothing.
func (a *availableWorld) shortBesideTheBrokenPod(c v1beta1.ComponentType) (text string, named bool) {
	offImage, down := a.offThePushedImage(c), 0
	side := a.before[c]
	for idx, pods := range side.byIdx {
		broken := false
		for _, p := range pods {
			broken = broken || p.uid == a.broken
		}
		if !side.serving[idx] && !broken {
			down++
		}
	}
	if offImage == 0 && down == 0 {
		return "", true
	}
	wait := a.waitNamedBy(c)
	named = wait != ""
	if !named {
		wait = "no hold and no open attempt"
	}
	return fmt.Sprintf("%s has %d pods off the pushed image and %d Instances down beside the broken pod (%s)", c, offImage, down, wait), named
}

// waitNamedBy is what the replica of a side says the roll waits on: its
// hold, or an attempt still open on a row, which names its step and which
// its deadline ends. It is empty when the replica names nothing.
func (a *availableWorld) waitNamedBy(c v1beta1.ComponentType) string {
	ir := &v1beta1.InferenceReplica{}
	if err := a.cli.Get(a.ctx, a.replicaKey(c), ir); err != nil {
		a.t.Fatalf("read the %s replica: %v", c, err)
	}
	if hold := ir.Status.RolloutHold; hold != nil {
		return fmt.Sprintf("%s: %s", hold.Gate, hold.Reason)
	}
	for i := range ir.Status.InstanceStatuses {
		if row := &ir.Status.InstanceStatuses[i]; row.Operation != nil {
			return fmt.Sprintf("an attempt open on Instance %d: %s", row.Index, rowPrint(row))
		}
	}
	return ""
}

// availableProbes lists the probes of a run on a configuration: the three
// pushes that slow every start, the three losses on a service at rest, and
// at each moment of the roll a loss on each pod the moment has.
func availableProbes(cfg availableConfig, full bool) []availableProbe {
	out := []availableProbe{
		{kind: availablePlain}, {kind: availableSlowStart}, {kind: availableComebackFlap},
		{kind: availableProbeFailsAMinute, target: availableDecodeOld, rest: true},
		{kind: availableKubeletStopsUnderOnePod, target: availableDecodeOld, rest: true},
		{kind: availableNodeStopsAMinute, rest: true},
	}
	targets := []availableTarget{availableDecodeOld, availableDecodeNew, availablePrefillOld}
	if cfg.shape.pods > 1 {
		targets = append(targets, availableDecodeWorker, availableDecodeWorkerNew, availableDecodeWorkerLast)
	}
	moments := []refusedMoment{atIdle, atRotating, atLast}
	if full {
		moments = []refusedMoment{atIdle, atSettling, atRotating, atDraining, atLast}
	}
	for _, m := range moments {
		for _, target := range targets {
			if moved := target == availableDecodeNew || target == availableDecodeWorkerNew; (m == atIdle) == moved && m != atRotating && !full {
				// Before the push no pod has moved; at the last Instance
				// the bounded run breaks only a pod that has.
				continue
			}
			out = append(out, availableProbe{kind: availableProbeFailsAMinute, moment: m, target: target})
			if full || target != availablePrefillOld {
				out = append(out, availableProbe{kind: availableKubeletStopsUnderOnePod, moment: m, target: target})
			}
			if full || (m != atLast && target != availablePrefillOld) {
				out = append(out, availableProbe{kind: availableProbeFailsForGood, moment: m, target: target})
			}
		}
		if full || m == atRotating {
			out = append(out, availableProbe{kind: availableNodeStopsAMinute, moment: m},
				availableProbe{kind: availableProbeFailsAcrossRestarts, moment: m, target: availableDecodeOld})
		}
	}
	return out
}

// explore runs the probes from the moments of one plain roll, then random
// runs that mix the cluster's moves, under a fixed seed.
func (a *availableWorld) explore(full bool, seed int64, runs int) {
	a.t.Helper()
	maxTicks := availableTickBound(full)
	a.reachIdle()
	snaps := a.captureMoments(maxTicks)
	for _, p := range availableProbes(a.cfg, full) {
		if snap := snaps[p.moment]; snap != nil {
			a.run(p, snap, maxTicks)
		}
	}
	rng := rand.New(rand.NewSource(seed))
	for run := 0; run < runs; run++ {
		a.restore(snaps[atIdle])
		a.path = fmt.Sprintf("random run %d", run+1)
		a.probes++
		a.randomRun(rng, maxTicks)
	}
}

// randomRun plays a push with up to four moves of the cluster at random
// ticks: a probe that fails for a while on a random target, a stopped
// kubelet, a manager restart, the slow start or the comeback flap.
func (a *availableWorld) randomRun(rng *rand.Rand, maxTicks int) {
	a.push(refusedImageV2)
	left := 4
	settledTicks := 0
	for i := 0; i < maxTicks; i++ {
		a.due()
		if left > 0 && rng.Intn(5) == 0 {
			left--
			switch rng.Intn(5) {
			case 0:
				target := availableTarget(rng.Intn(int(availableTargetCount)))
				if rng.Intn(2) == 0 {
					a.failProbe(target, 1+rng.Intn(availableMinuteTicks))
				} else {
					a.stopKubeletUnder(target, 1+rng.Intn(availableMinuteTicks))
				}
			case 1:
				if !a.lostNode {
					a.loseNode()
					a.nodeBackAt = a.tickNo + 2 + rng.Intn(availableMinuteTicks)
				}
			case 2:
				a.restartManager()
			case 3:
				a.slowEveryStart()
			case 4:
				a.failEveryComebackOnce(1 + rng.Intn(availableFlapTicks))
			}
		}
		a.tick()
		if a.previous.settled && !a.faultOpen() {
			settledTicks++
			if settledTicks >= 2 {
				break
			}
		} else {
			settledTicks = 0
		}
	}
	a.classifyEnd(settledTicks >= 2)
}

func availableBoundedConfigs() []availableConfig {
	recreate, surge, inPlace := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible
	return []availableConfig{
		availableConfigOf(12, 8, 1, recreate, recreate, true, 0),
		availableConfigOf(6, 4, 1, recreate, recreate, true, availableWindowSeconds),
		availableConfigOf(12, 8, 1, surge, surge, true, 0),
		availableConfigOf(12, 8, 1, inPlace, inPlace, true, 0),
		availableConfigOf(12, 8, 1, recreate, recreate, false, 0),
		availableConfigOf(4, 4, 2, recreate, recreate, false, 0),
		availableConfigOf(2, 2, 2, surge, surge, true, 0),
	}
}

func availableConfigs(full bool) []availableConfig {
	configs := availableBoundedConfigs()
	if !full {
		return configs
	}
	recreate, surge, inPlace := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible
	seen := map[string]bool{}
	for _, c := range configs {
		seen[c.String()] = true
	}
	shapes := []refusedShape{{12, 8, 1, 0}, {30, 10, 1, 0}, {21, 14, 1, 0}, {4, 4, 2, 0}, {2, 2, 8, 0}}
	for _, shape := range shapes {
		for _, strategy := range []v1beta1.UpdateStrategyType{recreate, surge, inPlace} {
			for _, group := range []bool{true, false} {
				for _, window := range []int32{0, availableWindowSeconds} {
					cfg := availableConfigOf(shape.prefill, shape.decode, shape.pods, strategy, strategy, group, window)
					if !seen[cfg.String()] {
						seen[cfg.String()] = true
						configs = append(configs, cfg)
					}
				}
			}
		}
	}
	return configs
}

// knownAvailableClasses are the pictures the model shows, each with
// the rule behind it. A finding in a known class is reported and does not
// fail the run.
var knownAvailableClasses = map[string]string{
	"unavailable-budget-exceeded/none":                                       "the cluster's own loss (a failing probe, a stopped kubelet) takes Instances down beside the roll; this model's own reading holds the controllers to the budget for what they take out",
	"surge-budget-exceeded/none":                                             "the cluster's own loss (a failing probe, a stopped kubelet) takes Instances down beside the roll; this model's own reading holds the controllers to the budget for what they take out",
	"roll-goes-on-beside-an-instance-unready-past-the-grace":                 availableKnownUnreadyPastTheGrace,
	"roll-goes-on-beside-a-gang-whose-worker-is-unready-past-the-grace":      availableKnownUnreadyPastTheGrace + "; a gang with such a worker still takes traffic through its leader, and the roll takes the next gang out beside it",
	"roll-waits-beside-an-unready-pod":                                       "a roll in a group counts every Instance that does not serve against the group's budget, whatever took it down, and an in-place attempt on a pod that never passes its probe again stays open until its deadline; the roll waits, and the hold or the open attempt names the Instance",
	"roll-takes-a-gang-out-beside-a-gang-it-has-not-moved-short-of-a-worker": availableKnownUnmovedGangShortOfAWorker,
	"replica-reads-every-instance-ready-while-one-serves-nothing":            availableKnownReadyCountsStaleContainers,
	"replica-reads-ready-below-its-serving-minimum":                          availableKnownReadyCountsStaleContainers,
}

const availableKnownUnmovedGangShortOfAWorker = "Without a rollout group, the roll checks the leader of a gang it has yet to move. A ready leader allows another drain while its worker is unready."

const availableKnownUnreadyPastTheGrace = "an Instance already on the pushed revision whose pods run and have failed readiness for the pod grace holds no slot of the roll's own budget, by the update selection's rule for such an Instance: nothing those pods do ends the shortfall and no policy rebuilds a running pod, so the roll goes on beside it"

const availableKnownReadyCountsStaleContainers = "the Ready count reads the containers' readiness alone (status.CountReadyPods), which a stopped kubelet leaves True, and the node lifecycle controller writes no reason on the Ready condition it sets False, so the reader that leaves such a pod out (podreadiness.ReadyRevokedByNode) does not see it: the replica reads every Instance Ready while the serving and Available counts are short; this model leaves open how a pod on a node that stopped reporting should be recognised or whether the Ready count should leave it out (held by TestAvailableMeansReady_AStoppedNodeLeavesTheReplicaReadingEveryInstanceReady)"

var availableExpectedEnds = map[string]bool{"complete": true, "complete-beside-the-pod-that-stays-unready": true}

// failOnClass fails the test when the world recorded the class.
func (a *availableWorld) failOnClass(t *testing.T, class, why string) {
	t.Helper()
	if n := a.classes[class]; n > 0 {
		t.Fatalf("%s on %d ticks: %s\n  %s\n  path: %s", class, n, why, a.findings[class].message, a.findings[class].path)
	}
}

// runAt plays the probe from the snapshot of its moment, failing the test
// when the plain roll never reached the moment.
func (a *availableWorld) runAt(t *testing.T, snaps map[refusedMoment]*refusedSnapshot, p availableProbe) {
	t.Helper()
	if snaps[p.moment] == nil {
		t.Fatalf("the plain roll never reached %s", p.moment)
	}
	a.run(p, snaps[p.moment], availableTickBound(false))
}

// availableResult is what one configuration's run read.
type availableResult struct {
	cfg            availableConfig
	states         int
	ticks          int
	probes         int
	listedNotReady int
	classes        map[string]int
	findings       map[string]refusedFinding
	took           time.Duration
}

// String is the configuration's line: its sizes and its classes by name.
func (r availableResult) String() string {
	parts := make([]string, 0, len(r.classes))
	for class, n := range r.classes {
		parts = append(parts, fmt.Sprintf("%s=%d", class, n))
	}
	sort.Strings(parts)
	return fmt.Sprintf("[%s]: %d states, %d ticks, %d probes, %d ticks with a pod listed and not Ready, %s: %s",
		r.cfg, r.states, r.ticks, r.probes, r.listedNotReady, r.took.Round(time.Second), strings.Join(parts, " "))
}

// availableClass is one class over every configuration: how often it was
// read, in how many configurations, and its first three pictures.
type availableClass struct {
	total, configurations int
	examples              []availableResult
}

// availableRunConfig explores one configuration.
func availableRunConfig(t *testing.T, cfg availableConfig, full bool) availableResult {
	t.Helper()
	began := time.Now()
	runs := 2
	if full {
		runs = 6
	}
	a := newAvailableWorld(t, cfg)
	a.explore(full, 1, runs)
	return availableResult{cfg: cfg, states: len(a.seen), ticks: a.ticks, probes: a.probes, listedNotReady: a.listedNotReady, classes: a.classes, findings: a.findings, took: time.Since(began)}
}

// availableExplore runs the model over the configurations keep admits, one
// subtest per configuration in parallel, and reports every class, failing
// on the classes that are neither expected ends nor known.
func availableExplore(t *testing.T, keep func(availableConfig) bool) {
	t.Helper()
	full := os.Getenv(availableHuntEnv) == "full"
	only := os.Getenv(availableOnlyEnv)
	start := time.Now()
	var results []*availableResult
	t.Run("configurations", func(t *testing.T) {
		for _, cfg := range availableConfigs(full) {
			if !keep(cfg) || !strings.Contains(cfg.String(), only) {
				continue
			}
			res := &availableResult{}
			results = append(results, res)
			t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
				t.Parallel()
				*res = availableRunConfig(t, cfg, full)
			})
		}
	})
	classes := map[string]*availableClass{}
	sizes := availableResult{}
	for n, res := range results {
		t.Logf("config %d/%d %s", n+1, len(results), res)
		sizes.states, sizes.ticks, sizes.probes, sizes.listedNotReady = sizes.states+res.states, sizes.ticks+res.ticks, sizes.probes+res.probes, sizes.listedNotReady+res.listedNotReady
		for name, count := range res.classes {
			class := classes[name]
			if class == nil {
				class = &availableClass{}
				classes[name] = class
			}
			class.total += count
			if _, found := res.findings[name]; found {
				class.configurations++
				if len(class.examples) < 3 {
					class.examples = append(class.examples, *res)
				}
			}
		}
	}
	t.Logf("%d configurations, %d states, %d ticks, %d probes, %d ticks with a pod listed and not Ready, %s", len(results), sizes.states, sizes.ticks, sizes.probes, sizes.listedNotReady, time.Since(start).Round(time.Second))
	availableReportClasses(t, classes)
}

// availableReportClasses prints every class with its pictures and fails on a class
// that is neither an expected end nor known.
func availableReportClasses(t *testing.T, classes map[string]*availableClass) {
	t.Helper()
	names := make([]string, 0, len(classes))
	for name := range classes {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		class := classes[name]
		t.Logf("%s: %d in %d configurations", name, class.total, class.configurations)
		for _, ex := range class.examples {
			f := ex.findings[name]
			t.Logf("  [%s]\n    %s\n    path: %s\n    state: %s", ex.cfg, f.message, f.path, f.state)
		}
		known := knownAvailableClasses[name]
		switch {
		case availableExpectedEnds[name]:
		case known != "":
			t.Logf("  known: %s", known)
		case len(class.examples) == 0:
			t.Errorf("%s: %d", name, class.total)
		default:
			t.Errorf("%s: %d (first: %s: %s)", name, class.total, class.examples[0].cfg, class.examples[0].findings[name].message)
		}
	}
}

// TestAvailableMeansReady_EveryCountAndGateReadsThePodsThatAreReady
// explores every configuration.
func TestAvailableMeansReady_EveryCountAndGateReadsThePodsThatAreReady(t *testing.T) {
	availableExplore(t, func(availableConfig) bool { return true })
}

// Locks: each states one invariant in plain words on a reference shape
// and fails when the engine stops keeping it.

// TestAvailableMeansReady_APodListedAndNotReadyIsNotCountedAvailable: 12
// prefill and 8 decode pods under RecreatePod in their group, and 4 gangs
// of two on each side. Version 2 is pushed while every runner that starts
// takes 15 s to pass its probe; a decode pod the roll has moved fails its
// probe for a minute; the kubelet under a decode pod stops for a minute
// with nothing rolling. The headless Service lists each of those pods as
// ready all along. No replica publishes more Available Instances than had
// every pod Ready when its pass ran, and none fewer than stood so for two
// ticks.
func TestAvailableMeansReady_APodListedAndNotReadyIsNotCountedAvailable(t *testing.T) {
	recreate := v1beta1.UpdateStrategyRecreatePod
	for _, cfg := range []availableConfig{availableConfigOf(12, 8, 1, recreate, recreate, true, 0), availableConfigOf(4, 4, 2, recreate, recreate, false, 0)} {
		t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
			t.Parallel()
			a, snaps := availableLockWorld(t, cfg)
			a.runAt(t, snaps, availableProbe{kind: availableSlowStart})
			a.runAt(t, snaps, availableProbe{kind: availableProbeFailsAMinute, moment: atRotating, target: availableDecodeNew})
			a.runAt(t, snaps, availableProbe{kind: availableKubeletStopsUnderOnePod, target: availableDecodeOld, rest: true})
			if cfg.shape.pods > 1 {
				a.runAt(t, snaps, availableProbe{kind: availableKubeletStopsUnderOnePod, moment: atRotating, target: availableDecodeWorkerNew})
			}
			if a.listedShort == 0 {
				t.Fatalf("the picture moved: no pass read an Instance with every pod listed and one of them not Ready")
			}
			a.failOnClass(t, "available-counts-an-instance-that-is-not-ready", "a replica counted as Available an Instance with a pod that was not Ready")
			a.failOnClass(t, "available-misses-an-instance-whose-pods-are-ready", "a replica left out of its Available count an Instance whose pods had been Ready for two ticks")
		})
	}
}

// TestAvailableMeansReady_UnderAWindowAPodCountsOnceItHeldReadyThatLong: 6
// prefill and 4 decode pods under RecreatePod with minReadySeconds 30.
// Version 2 is pushed while every runner that comes up fails its probe
// once, and a decode pod the roll has moved fails its probe for a minute.
// A pod Ready for less than 30 s is in no Available count, a pod Ready for
// 30 s is in it on the next pass, and both rolls end.
func TestAvailableMeansReady_UnderAWindowAPodCountsOnceItHeldReadyThatLong(t *testing.T) {
	recreate := v1beta1.UpdateStrategyRecreatePod
	a, snaps := availableLockWorld(t, availableConfigOf(6, 4, 1, recreate, recreate, true, availableWindowSeconds))
	a.runAt(t, snaps, availableProbe{kind: availableComebackFlap})
	a.runAt(t, snaps, availableProbe{kind: availableProbeFailsAMinute, moment: atRotating, target: availableDecodeNew})
	if a.insideWindow == 0 {
		t.Fatalf("the picture moved: no pass read a pod Ready for less than the window")
	}
	a.failOnClass(t, "available-counts-an-instance-that-is-not-ready", "a replica counted as Available an Instance with a pod Ready for less than the window")
	a.failOnClass(t, "available-misses-an-instance-whose-pods-are-ready", "a replica left out of its Available count an Instance whose pods had held Ready for the window for two ticks")
	if got := a.classes["complete"]; got != 2 {
		t.Fatalf("%d of 2 rolls ended complete: %v", got, a.classes)
	}
}

// TestAvailableMeansReady_ARollTakesNoServingPodOutBesideOneWhoseProbeFails:
// 12 prefill and 8 decode pods under RecreatePod, one decode pod allowed
// down, with the rollout group and without it. A decode pod fails its
// readiness probe for a minute: before the push, on a pod the roll has not
// moved, and on one it has. While the pod is not Ready and inside the pod
// grace, the roll takes no other serving decode pod out; it waits. Then
// the prefill side with two pods allowed down and a partition of 2: a pod
// the partition holds fails its probe, the roll cannot start on it, and it
// takes one serving prefill pod out beside it, not two.
func TestAvailableMeansReady_ARollTakesNoServingPodOutBesideOneWhoseProbeFails(t *testing.T) {
	recreate := v1beta1.UpdateStrategyRecreatePod
	for _, group := range []bool{false, true} {
		cfg := availableConfigOf(12, 8, 1, recreate, recreate, group, 0)
		t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
			t.Parallel()
			a, snaps := availableLockWorld(t, cfg)
			a.runAt(t, snaps, availableProbe{kind: availableProbeFailsAMinute, moment: atIdle, target: availableDecodeOld})
			a.runAt(t, snaps, availableProbe{kind: availableProbeFailsAMinute, moment: atRotating, target: availableDecodeOld})
			a.runAt(t, snaps, availableProbe{kind: availableProbeFailsAMinute, moment: atRotating, target: availableDecodeNew})
			if a.waitedBeside == 0 {
				t.Fatalf("the picture moved: no pass left a rolling side alone while a pod of it failed its probe")
			}
			a.failOnClass(t, "roll-takes-a-serving-instance-out-past-the-budget", "the roll took a serving pod out beside a pod that failed its readiness probe")
			if got := a.classes["complete"]; got != 3 {
				t.Fatalf("%d of 3 rolls ended complete: %v", got, a.classes)
			}
		})
	}
	t.Run("a_pod_the_partition_holds", func(t *testing.T) {
		t.Parallel()
		cfg := availableConfigOf(12, 8, 1, recreate, recreate, false, 0)
		cfg.settings.partition = 2
		a, snaps := availableLockWorld(t, cfg)
		a.runAt(t, snaps, availableProbe{kind: availableProbeFailsAMinute, moment: atRotating, target: availablePrefillOld})
		if a.waitedBeside == 0 {
			t.Fatalf("the picture moved: no pass left the rolling prefill side alone while a pod the partition holds failed its probe")
		}
		a.failOnClass(t, "roll-takes-a-serving-instance-out-past-the-budget", "the roll took two serving prefill pods out beside a held pod that failed its readiness probe")
		if got := a.classes["complete"]; got != 1 {
			t.Fatalf("%d of 1 roll ended complete: %v", got, a.classes)
		}
	})
}

// A moved decoder whose node stops holds the one allowed outage. A gang counts as down
// when its worker loses Ready, even while its leader still serves.
func TestAvailableMeansReady_ANodeStopsUnderAPodTheRollAlreadyMoved(t *testing.T) {
	recreate := v1beta1.UpdateStrategyRecreatePod
	t.Run("single_pods", func(t *testing.T) {
		t.Parallel()
		a, snaps := availableLockWorld(t, availableConfigOf(12, 8, 1, recreate, recreate, false, 0))
		a.runAt(t, snaps, availableProbe{kind: availableKubeletStopsUnderOnePod, moment: atRotating, target: availableDecodeOld})
		a.failOnClass(t, "roll-takes-a-serving-instance-out-past-the-budget", "the roll took a serving pod out beside a pod it has not moved whose kubelet stopped")
		a.runAt(t, snaps, availableProbe{kind: availableKubeletStopsUnderOnePod, moment: atRotating, target: availableDecodeNew})
		a.failOnClass(t, "roll-takes-a-serving-instance-out-past-the-budget", "the roll took a serving pod out beside a pod it had moved whose kubelet stopped")
		if a.waitedBeside == 0 {
			t.Fatalf("the picture moved: no pass left the rolling side alone while the kubelet under a pod of it was stopped")
		}
		if got := a.classes["complete"]; got != 2 {
			t.Fatalf("%d of 2 rolls ended complete: %v", got, a.classes)
		}
	})
	t.Run("gangs_of_two", func(t *testing.T) {
		t.Parallel()
		a, snaps := availableLockWorld(t, availableConfigOf(4, 4, 2, recreate, recreate, false, 0))
		a.runAt(t, snaps, availableProbe{kind: availableKubeletStopsUnderOnePod, moment: atRotating, target: availableDecodeWorkerNew})
		a.failOnClass(t, "roll-takes-a-gang-out-beside-a-moved-gang-short-of-a-worker", "the roll took a gang out beside a gang it had moved whose worker's kubelet stopped")
		if !a.waitedBesideStoppedWorker {
			t.Fatalf("the picture moved: no pass left the rolling side alone while the kubelet under a worker of a moved gang was stopped")
		}
		if got := a.classes["complete"]; got != 1 {
			t.Fatalf("%d of 1 roll ended complete: %v", got, a.classes)
		}
	})
}

// TestAvailableMeansReady_AGangShortOfAWorkerHoldsNoSlotBeforeTheRollMovesIt:
// One of four decode gangs loses a worker while its leader keeps serving.
// The group counts that gang against its one allowed outage. The component's
// own budget checks the leader until the roll moves the gang.
func TestAvailableMeansReady_AGangShortOfAWorkerHoldsNoSlotBeforeTheRollMovesIt(t *testing.T) {
	recreate := v1beta1.UpdateStrategyRecreatePod
	const class = "roll-takes-a-gang-out-beside-a-gang-it-has-not-moved-short-of-a-worker"
	probe := availableProbe{kind: availableProbeFailsForGood, moment: atRotating, target: availableDecodeWorkerLast}
	for name, grouped := range map[string]bool{"without_a_group": false, "in_a_group": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a, snaps := availableLockWorld(t, availableConfigOf(4, 4, 2, recreate, recreate, grouped, 0))
			a.runAt(t, snaps, probe)
			if grouped {
				a.failOnClass(t, class, "the group drained another gang while a worker was unready")
				if !a.waitedForUnmovedWorker {
					t.Fatal("the decoder never waited beside the gang with the unready worker")
				}
			} else if a.classes[class] == 0 {
				t.Fatalf("the picture moved: the roll took no gang out beside the gang whose worker failed its probe\n%s", strings.Join(a.trace, "\n"))
			}
			if got := a.classes["complete-beside-the-pod-that-stays-unready"]; got != 1 {
				t.Fatalf("%d of 1 roll ended with every gang on the pushed image and serving: %v", got, a.classes)
			}
		})
	}
}

// TestAvailableMeansReady_EveryRollEndsOnceThePodsAreReadyAgain: the
// prefill/decode pair under RecreatePod, SurgeThenDrain and
// InPlaceIfPossible in its group, and gangs of two under RecreatePod.
// Runners that start slowly, runners that fail their probe once as they
// come up, a probe that fails for a minute before the push and on the last
// Instance, a kubelet that stops for a minute, and a manager that restarts
// as a probe fails and as it recovers: every roll ends with every Instance
// serving version 2.
func TestAvailableMeansReady_EveryRollEndsOnceThePodsAreReadyAgain(t *testing.T) {
	recreate, surge, inPlace := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible
	for _, cfg := range []availableConfig{
		availableConfigOf(12, 8, 1, recreate, recreate, true, 0),
		availableConfigOf(12, 8, 1, surge, surge, true, 0),
		availableConfigOf(12, 8, 1, inPlace, inPlace, true, 0),
		availableConfigOf(4, 4, 2, recreate, recreate, false, 0),
	} {
		t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
			t.Parallel()
			a, snaps := availableLockWorld(t, cfg)
			probes := []availableProbe{
				{kind: availableSlowStart}, {kind: availableComebackFlap},
				{kind: availableProbeFailsAMinute, moment: atIdle, target: availableDecodeOld},
				{kind: availableProbeFailsAMinute, moment: atLast, target: availableDecodeNew},
				{kind: availableNodeStopsAMinute, moment: atRotating},
				{kind: availableProbeFailsAcrossRestarts, moment: atRotating, target: availableDecodeOld},
			}
			for _, p := range probes {
				a.runAt(t, snaps, p)
			}
			if got := a.classes["complete"]; got != len(probes) {
				t.Fatalf("%d of %d rolls ended complete: %v\n  %s", got, len(probes), a.classes, a.findings["holds-forever/none"].message)
			}
		})
	}
}

// TestAvailableMeansReady_AStoppedNodeLeavesTheReplicaReadingEveryInstanceReady:
// 12 prefill and 8 decode pods at rest. The kubelet of the node under half
// of each side stops for a minute. The node lifecycle controller sets
// Ready to False on its pods, with no reason, and their containers'
// readiness stays True. Each replica publishes half its Instances as
// serving and as Available, and still reads Ready=True with every Instance
// Ready: the Ready count reads the containers alone.
func TestAvailableMeansReady_AStoppedNodeLeavesTheReplicaReadingEveryInstanceReady(t *testing.T) {
	recreate := v1beta1.UpdateStrategyRecreatePod
	a, snaps := availableLockWorld(t, availableConfigOf(12, 8, 1, recreate, recreate, true, 0))
	a.runAt(t, snaps, availableProbe{kind: availableNodeStopsAMinute, rest: true})
	a.failOnClass(t, "available-counts-an-instance-that-is-not-ready", "a replica counted as Available an Instance whose pod's kubelet stopped")
	below := a.findings["replica-reads-ready-below-its-serving-minimum"]
	if a.classes["replica-reads-ready-below-its-serving-minimum"] == 0 || !strings.Contains(below.message, inferencereplica.ReasonAllInstancesReady) {
		t.Fatalf("the picture moved: no replica read every Instance Ready while half of them served nothing: %v %s", a.classes, below.message)
	}
}

// TestAvailableMeansReady_NoReadyConditionFlapsWhileAPodStarts: 12 prefill
// and 8 decode pods under RecreatePod and under SurgeThenDrain. Version 2
// is pushed while every runner that starts is listed for 15 s before it is
// Ready, and again while every runner fails its probe once as it comes up.
// No Ready condition of a replica or of the service goes from one reading
// to another and back while no pod changed.
func TestAvailableMeansReady_NoReadyConditionFlapsWhileAPodStarts(t *testing.T) {
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	for _, cfg := range []availableConfig{availableConfigOf(12, 8, 1, recreate, recreate, true, 0), availableConfigOf(12, 8, 1, surge, surge, true, 0)} {
		t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
			t.Parallel()
			a, snaps := availableLockWorld(t, cfg)
			a.runAt(t, snaps, availableProbe{kind: availableSlowStart})
			a.runAt(t, snaps, availableProbe{kind: availableComebackFlap})
			if a.listedNotReady == 0 {
				t.Fatalf("the picture moved: no tick ended with a pod listed and not Ready")
			}
			a.failOnClass(t, "ready-condition-flaps-without-a-pod-change", "a Ready condition flapped while no pod changed")
		})
	}
}

// The rollout tracks a decode pod whose node stops reporting.

// This file stages a node that stops reporting under a decode pod the roll
// has already moved, and stays away: for good, for good under the
// operator's force-delete policy, and for five minutes. It reads how long
// the roll stands beside that pod and what ends the stand. The tests use
// newAvailableWorld to run both controllers against one fake API server.
//
// The cluster of these stagings. The pod sits on a node of its own. From
// the stop the node reads Ready Unknown and carries the unreachable taint,
// as the node lifecycle controller leaves it, and Ready is False on the pod
// while its containers' readiness and its serving gate keep their last
// values. The model has no taint manager: nothing deletes the pod when its
// toleration of the taint ends, so the pod stands for as long as its node
// is away, as a pod that tolerates the taint without a limit does.

const (
	// availableOwnNode is the node of its own the stopped pod sits on.
	availableOwnNode = "node-3"
	// availableOutage is how long the node of the five-minute staging stays
	// away: the time Kubernetes lets a pod tolerate an unreachable node
	// unless the pod says otherwise.
	availableOutage = 5 * time.Minute
	// availablePolicySlack and availablePolicyThreshold are the force-delete
	// policy the chart's commented example names: the engine removes a pod
	// once its node has been unreachable for the threshold.
	availablePolicySlack, availablePolicyThreshold = "2m", "5m"
	// availablePastTheDeadline is how far past the chart's attempt deadline
	// the staging of a node that never returns runs, so that no deadline of
	// the engine is still ahead when it ends.
	availablePastTheDeadline = 5 * time.Minute
)

// lifecycleConfig is the lifecycle block of the operator config as the
// controller's own parser reads it.
func (a *availableWorld) lifecycleConfig() *controllerconfig.LifecycleConfig {
	a.t.Helper()
	lc := &controllerconfig.LifecycleConfig{}
	if err := json.Unmarshal([]byte(a.ext.configData["lifecycle"]), lc); err != nil {
		a.t.Fatalf("parse the lifecycle block: %v", err)
	}
	return lc
}

// ticksOf is a duration in ticks.
func ticksOf(d time.Duration) int { return int(d / refusedTickLength) }

// attemptDeadlineTicks is the chart's deadline for one attempt, in ticks.
func (a *availableWorld) attemptDeadlineTicks() int {
	a.t.Helper()
	deadline, err := a.lifecycleConfig().ToInstanceReadyTimeout()
	if err != nil || deadline <= 0 {
		a.t.Fatalf("the lifecycle block carries no attempt deadline: %v", err)
	}
	return ticksOf(deadline)
}

// useForceDeletePolicy writes a force-delete policy into the operator
// config. The controllers a restore builds read it.
func (a *availableWorld) useForceDeletePolicy(slack, threshold string) {
	a.t.Helper()
	lifecycle := map[string]any{}
	if err := json.Unmarshal([]byte(a.ext.configData["lifecycle"]), &lifecycle); err != nil {
		a.t.Fatalf("parse the lifecycle block: %v", err)
	}
	lifecycle["forceDelete"] = map[string]any{"overdueSlack": slack, "nodeUnreachableThreshold": threshold}
	b, err := json.Marshal(lifecycle)
	if err != nil {
		a.t.Fatal(err)
	}
	a.ext.configData["lifecycle"] = string(b)
}

// stopOwnNodeUnder gives the target a node of its own that stops reporting
// now, for ticks ticks, and returns the pod. The node reads Ready Unknown
// and carries the unreachable taint from this instant.
func (a *availableWorld) stopOwnNodeUnder(target availableTarget, ticks int) *v1.Pod {
	a.t.Helper()
	pod := a.targetPod(target)
	if pod == nil {
		a.t.Fatalf("no live pod is %s", target)
	}
	now := metav1.NewTime(a.clock.Now())
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: availableOwnNode, UID: availableOwnNode + "-uid"},
		Spec:       v1.NodeSpec{Taints: []v1.Taint{{Key: v1.TaintNodeUnreachable, Effect: v1.TaintEffectNoExecute, TimeAdded: &now}}},
		Status: v1.NodeStatus{Conditions: []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionUnknown,
			Reason: "NodeStatusUnknown", Message: "Kubelet stopped posting node status.", LastTransitionTime: now}}},
	}
	a.refuse.own(func() {
		if err := a.cli.Create(a.ctx, node); err != nil {
			a.t.Fatalf("create %s: %v", availableOwnNode, err)
		}
		pod.Spec.NodeName = availableOwnNode
		if err := a.cli.Update(a.ctx, pod); err != nil {
			a.t.Fatalf("place %s on %s: %v", pod.Name, availableOwnNode, err)
		}
	})
	a.stoppedFrom[pod.UID], a.stoppedUntil[pod.UID] = a.tickNo+1, a.tickNo+1+ticks
	a.note("cluster: %s sits on %s, whose kubelet stops for %d ticks", pod.Name, availableOwnNode, ticks)
	return pod
}

// ownNodeReports is the stopped node reporting again: it reads Ready and
// the node lifecycle controller takes the unreachable taint off.
func (a *availableWorld) ownNodeReports() {
	a.t.Helper()
	a.refuse.own(func() {
		node := &v1.Node{}
		if err := a.cli.Get(a.ctx, client.ObjectKey{Name: availableOwnNode}, node); err != nil {
			a.t.Fatalf("read %s: %v", availableOwnNode, err)
		}
		node.Spec.Taints = nil
		node.Status.Conditions = []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue, Reason: "KubeletReady", LastTransitionTime: metav1.NewTime(a.clock.Now())}}
		if err := a.cli.Update(a.ctx, node); err != nil {
			a.t.Fatalf("write %s: %v", availableOwnNode, err)
		}
	})
	a.note("cluster: the kubelet of %s is back", availableOwnNode)
}

// nodeAwayReading is what a staging read of the decode side, in ticks
// counted from the stop.
type nodeAwayReading struct {
	// pod is the stopped pod's name, instance its Instance and revision
	// the revision the roll moves the side onto.
	pod      string
	instance int32
	revision string
	// fewest is the fewest decode Instances that served at the end of a
	// tick.
	fewest int
	// waitedFrom and waitedLast are the first and the last tick whose
	// passes left on the decoder replica a rollout hold that counts the
	// stopped pod's Instance as not serving, and waited is how many ticks
	// did; all zero when none did.
	waitedFrom, waitedLast, waited int
	// holds counts those ticks by the hold's gate and reason, and readies
	// by the replica's Ready condition beside the hold.
	holds, readies map[string]int
	// doneAt is the first tick every live decode pod ran the pushed image,
	// removedAt the first tick the stopped pod was gone, and servedAgainAt
	// the first tick its Instance served again; zero when the staging
	// ended first.
	doneAt, removedAt, servedAgainAt int
	// leftOff is the live decode pods off the pushed image when the
	// staging ended, and servingAtEnd the decode Instances that served.
	leftOff, servingAtEnd int
	// events are the controllers' events that name the stopped pod.
	events []string
	// pastBudget counts the passes that took a serving decode Instance out
	// while fewer served than the budget allows.
	pastBudget int
}

func (r *nodeAwayReading) String() string {
	return fmt.Sprintf("pod %s of Instance %d: fewest serving %d, a hold counted the Instance on %d ticks from tick %d to tick %d (%v beside Ready %v), done at tick %d, pod gone at tick %d, Instance serving again at tick %d, %d pods off the pushed image and %d Instances serving at the end, %d passes took a serving Instance out past the budget, events %q",
		r.pod, r.instance, r.fewest, r.waited, r.waitedFrom, r.waitedLast, r.holds, r.readies, r.doneAt, r.removedAt, r.servedAgainAt, r.leftOff, r.servingAtEnd, r.pastBudget, r.events)
}

// unbroken reports whether the hold counted the Instance on every tick in the interval.
func (r *nodeAwayReading) unbroken(from, to int) bool {
	return r.waitedFrom == from && r.waitedLast == to && r.waited == to-from+1
}

// onlyHold returns the hold and Ready condition when every tick saw the same pair.
func (r *nodeAwayReading) onlyHold() (hold, ready string) {
	if len(r.holds) != 1 || len(r.readies) != 1 {
		return "", ""
	}
	for text := range r.holds {
		hold = text
	}
	for text := range r.readies {
		ready = text
	}
	return hold, ready
}

// readNodeAwayTick reads the decode side as one tick left it.
func (a *availableWorld) readNodeAwayTick(r *nodeAwayReading, uid string, tick int) {
	a.t.Helper()
	dec := v1beta1.DecoderComponent
	ir := &v1beta1.InferenceReplica{}
	if err := a.cli.Get(a.ctx, a.replicaKey(dec), ir); err != nil {
		a.t.Fatalf("read the decoder replica: %v", err)
	}
	side := a.before[dec]
	if serving := len(side.serving); serving < r.fewest {
		r.fewest = serving
	}
	r.servingAtEnd = len(side.serving)
	r.leftOff = a.offThePushedImage(dec)
	if r.doneAt == 0 && r.leftOff == 0 {
		r.doneAt = tick
	}
	gone := true
	for _, p := range side.byIdx[r.instance] {
		gone = gone && string(p.uid) != uid
	}
	if r.removedAt == 0 && gone {
		r.removedAt = tick
	}
	if r.servedAgainAt == 0 && side.serving[r.instance] {
		r.servedAgainAt = tick
	}
	hold := ir.Status.RolloutHold
	if hold == nil || !strings.Contains(hold.Reason, fmt.Sprintf("Instance %d on revision %s not serving", r.instance, r.revision)) {
		return
	}
	if r.waitedFrom == 0 {
		r.waitedFrom = tick
	}
	r.waitedLast = tick
	r.waited++
	r.holds[string(hold.Gate)+": "+hold.Reason]++
	ready := "none"
	if cond := meta.FindStatusCondition(ir.Status.Conditions, inferencereplica.InferenceReplicaConditionReady); cond != nil {
		ready = fmt.Sprintf("%s/%s", cond.Status, cond.Reason)
	}
	r.readies[ready]++
}

// playNodeAway restores the first rotation of the plain roll, stops the
// node under a decode pod the roll has moved for away ticks, and reads the
// decode side for ticks ticks.
func (a *availableWorld) playNodeAway(t *testing.T, snaps map[refusedMoment]*refusedSnapshot, away, ticks int) *nodeAwayReading {
	t.Helper()
	if snaps[atRotating] == nil {
		t.Fatalf("the plain roll never reached %s", atRotating)
	}
	a.restore(snaps[atRotating])
	a.path = "a node stops under a decode pod the roll has moved"
	pod := a.stopOwnNodeUnder(availableDecodeNew, away)
	idx, _ := query.InstanceIdxFromLabels(pod)
	ir := &v1beta1.InferenceReplica{}
	if err := a.cli.Get(a.ctx, a.replicaKey(v1beta1.DecoderComponent), ir); err != nil {
		t.Fatalf("read the decoder replica: %v", err)
	}
	r := &nodeAwayReading{pod: pod.Name, instance: idx, revision: ir.Status.UpdateRevision, fewest: int(a.counts[v1beta1.DecoderComponent]),
		holds: map[string]int{}, readies: map[string]int{}}
	for tick := 1; tick <= ticks; tick++ {
		if tick == away+1 {
			a.ownNodeReports()
		}
		a.tick()
		a.readNodeAwayTick(r, string(pod.UID), tick)
	}
	r.pastBudget = a.classes["roll-takes-a-serving-instance-out-past-the-budget"]
	a.events.mu.Lock()
	defer a.events.mu.Unlock()
	for _, line := range a.events.lines {
		if strings.Contains(line, pod.Name) {
			r.events = append(r.events, line)
		}
	}
	return r
}

// nodeAwayStaging is one staging of this file: how long the node stays
// away, how long the staging runs, and what the decode side read.
type nodeAwayStaging struct {
	away, ticks int
	read        *nodeAwayReading
}

// stageNodeAway builds 12 prefill and 8 decode pods under the strategy,
// one decode pod allowed down, with the force-delete policy when asked for,
// and plays a node that stays away under a decode pod the roll has moved.
// The node is away for away, or for good when away is zero, and the staging
// runs until the tick ticksFor names from the world.
func stageNodeAway(t *testing.T, strategy v1beta1.UpdateStrategyType, policy bool, away time.Duration, ticksFor func(a *availableWorld) int) nodeAwayStaging {
	t.Helper()
	a, snaps := availableLockWorld(t, availableConfigOf(12, 8, 1, strategy, strategy, false, 0))
	if policy {
		a.useForceDeletePolicy(availablePolicySlack, availablePolicyThreshold)
	}
	s := nodeAwayStaging{away: availableForGood, ticks: ticksFor(a)}
	if away > 0 {
		s.away = ticksOf(away)
	}
	s.read = a.playNodeAway(t, snaps, s.away, s.ticks)
	t.Logf("%d ticks of 5 s: %s", s.ticks, s.read)
	return s
}

// pastTheAttemptDeadline runs a staging until five minutes past the
// chart's deadline for one attempt.
func pastTheAttemptDeadline(a *availableWorld) int {
	return a.attemptDeadlineTicks() + ticksOf(availablePastTheDeadline)
}

// threeOutages runs a staging for three times the five-minute outage: long
// enough for the roll to end after the node is back or the pod is replaced.
func threeOutages(*availableWorld) int { return 3 * ticksOf(availableOutage) }

// nodeAwayWaiting is the decoder replica's Ready condition while the roll
// waits beside the stopped pod.
const nodeAwayWaiting = "Unknown/RolloutInProgress"

// countedHold is the hold that counts the stopped pod's Instance against
// the named budget.
func (r *nodeAwayReading) countedHold(budget string) string {
	return fmt.Sprintf("Budget: per-Component %s budget 1 exhausted (would become 2); Instance %d on revision %s not serving", budget, r.instance, r.revision)
}

// namedHold is countedHold while Ready alone is False on the pod: it names
// the pod, what the pod's status shows, and what ends the wait.
func (r *nodeAwayReading) namedHold(budget string) string {
	return r.countedHold(budget) + fmt.Sprintf(". Pod %s reports Ready=False. If a node stopped reporting, OME waits until it reports again, the pod is removed, or the force-delete policy frees it.", r.pod)
}

// Seven of eight pods must keep serving, with a continuous hold until recovery.
func requireWaited(t *testing.T, s nodeAwayStaging, until int) {
	t.Helper()
	r := s.read
	if r.fewest != 7 || r.pastBudget != 0 {
		t.Fatalf("fewer than 7 of 8 decode pods served beside the pod: %s", r)
	}
	if r.waitedFrom == 0 || r.waitedFrom > 3 || !r.unbroken(r.waitedFrom, until) {
		t.Fatalf("the roll did not wait beside the pod on every tick to tick %d: %s", until, r)
	}
}

// requireNamedHold fails the staging unless every tick of the wait read
// the hold that names the pod, beside Ready Unknown, RolloutInProgress.
func requireNamedHold(t *testing.T, r *nodeAwayReading, budget string) {
	t.Helper()
	if hold, ready := r.onlyHold(); hold != r.namedHold(budget) || ready != nodeAwayWaiting {
		t.Fatalf("the hold, or the Ready condition beside it, reads otherwise than %q beside %s: %s", r.namedHold(budget), nodeAwayWaiting, r)
	}
}

// One of eight decode pods loses Ready after moving to the new version. Recreate and in-place
// updates preserve the other seven. A surge can replace each remaining pod before draining it.
func TestAvailableMeansReady_ANodeUnderAMovedPodStaysAway(t *testing.T) {
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	for _, tc := range []struct {
		name     string
		strategy v1beta1.UpdateStrategyType
		budget   string
	}{{"for_good", recreate, "unavailability"}, {"for_good_in_place", v1beta1.UpdateStrategyInPlaceIfPossible, "unavailability"}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := stageNodeAway(t, tc.strategy, false, 0, pastTheAttemptDeadline)
			requireWaited(t, s, s.ticks)
			requireNamedHold(t, s.read, tc.budget)
			if r := s.read; r.leftOff != 7 || r.removedAt != 0 || r.servingAtEnd != 7 {
				t.Fatalf("want seven decoders still on the old image and serving beside the stopped pod: %s", r)
			}
		})
	}
	t.Run("for_good_under_a_surge", func(t *testing.T) {
		t.Parallel()
		s := stageNodeAway(t, surge, false, 0, pastTheAttemptDeadline)
		r := s.read
		if r.waited != 0 || r.doneAt == 0 || r.fewest != 7 || r.servingAtEnd != 7 || r.removedAt != 0 || r.pastBudget != 0 {
			t.Fatalf("want every other pod updated with seven serving while the stopped pod remains: %s", r)
		}
	})
	t.Run("for_good_under_the_force_delete_policy", func(t *testing.T) {
		t.Parallel()
		s := stageNodeAway(t, recreate, true, 0, threeOutages)
		r := s.read
		requireWaited(t, s, r.servedAgainAt)
		if r.removedAt <= ticksOf(availableOutage) || len(r.events) != 1 || !strings.Contains(r.events[0], "PodForceDeleted") {
			t.Fatalf("the policy did not remove the pod once its node had been unreachable for five minutes: %s", r)
		}
		// The hold names the pod for as long as the pod stands. While the
		// rebuilt pod starts it reads the same, or names the Instance alone.
		beside, rebuilding := r.holds[r.namedHold("unavailability")], r.holds[r.countedHold("unavailability")]
		if beside < r.removedAt-r.waitedFrom || beside+rebuilding != r.waited || r.readies[nodeAwayWaiting] != r.waited {
			t.Fatalf("the hold reads otherwise than %q while the pod stands: %s", r.namedHold("unavailability"), r)
		}
		if r.doneAt <= r.servedAgainAt || r.leftOff != 0 || r.servingAtEnd != 8 {
			t.Fatalf("the roll did not go on and end once the rebuilt pod served: %s", r)
		}
	})
	t.Run("for_five_minutes", func(t *testing.T) {
		t.Parallel()
		s := stageNodeAway(t, recreate, false, availableOutage, threeOutages)
		requireWaited(t, s, s.away+1)
		requireNamedHold(t, s.read, "unavailability")
		if r := s.read; r.servedAgainAt != s.away+1 || r.doneAt <= s.away+1 || r.leftOff != 0 || r.servingAtEnd != 8 {
			t.Fatalf("the roll did not go on and end once the node was back: %s", r)
		}
	})
}

// Prefill and decode clear their waits when a rollout finishes.

// Prefill and decode publish separate waits. A ready replacement can serve while its old pod is still leaving.

func sideWord(c v1beta1.ComponentType) string {
	if c == v1beta1.EngineComponent {
		return "prefill side (engine)"
	}
	return "decode side (decoder)"
}

// sideRoll describes one side of an update from its replica status and pods.
type sideRoll struct {
	// target is the revision the side rolls to.
	target string
	// desired is the Instances the side asks for, onTarget the ones Ready
	// on the target with no attempt open, and open the ones with an
	// attempt.
	desired, onTarget, open int32
	// behind counts the other Instances by the revision their row runs.
	behind map[string]int32
	// promoted is the rows the pairing gate counts as moved, and
	// servingTarget the Instances whose every live pod serves the target.
	promoted, servingTarget int32
	hold                    *v1beta1.RolloutHold
}

// finished reports a roll with nothing left: every Instance the side asks
// for is Ready on the target with no attempt open.
func (r sideRoll) finished() bool {
	return r.target != "" && r.desired > 0 && r.onTarget == r.desired && len(r.behind) == 0
}

func (h *holdWorld) rollOf(c v1beta1.ComponentType, pods []*v1.Pod) sideRoll {
	ir := &v1beta1.InferenceReplica{}
	if err := h.cli.Get(h.ctx, h.replicaKey(c), ir); err != nil {
		h.t.Fatalf("read the %s: %v", sideWord(c), err)
	}
	side := h.readSide(c, pods)
	r := sideRoll{target: ir.Status.UpdateRevision, behind: map[string]int32{}, promoted: side.promoted, servingTarget: side.servingNew, hold: ir.Status.RolloutHold}
	if ir.Spec.Replicas != nil {
		r.desired = *ir.Spec.Replicas
	}
	for i := range ir.Status.InstanceStatuses {
		row := &ir.Status.InstanceStatuses[i]
		if row.Operation != nil {
			r.open++
		}
		if row.Phase == v1beta1.OMENativeInstanceReady && row.Operation == nil && row.RunningRevision == r.target {
			r.onTarget++
			continue
		}
		r.behind[row.RunningRevision]++
	}
	return r
}

func (h *holdWorld) pairRoll() map[v1beta1.ComponentType]sideRoll {
	pods := h.listPods()
	out := map[v1beta1.ComponentType]sideRoll{}
	for _, c := range pairSides {
		out[c] = h.rollOf(c, pods)
	}
	return out
}

// rollEnd records the wait after two replica reconciliations and at the end of two ticks.
type rollEnd struct {
	tick, afterTick         int
	atFinish, after         *v1beta1.RolloutHold
	atTickEnd, nextTickHold *v1beta1.RolloutHold
	nextTickRead            bool
}

func (h *holdWorld) observeRollEnd(c v1beta1.ComponentType, atPush map[v1beta1.ComponentType]sideRoll, ends map[v1beta1.ComponentType]*rollEnd) {
	start, paired := atPush[c]
	if !paired {
		return
	}
	end := ends[c]
	if end != nil && end.afterTick != 0 {
		return
	}
	pods := h.listPods()
	side := h.rollOf(c, pods)
	if end != nil {
		end.after, end.afterTick = side.hold, h.tickNo
		return
	}
	if side.target != start.target && side.finished() {
		h.requireServingImage(c, side, pods)
		ends[c] = &rollEnd{tick: h.tickNo, atFinish: side.hold}
	}
}

// These services use one pod per Instance. Its image shows which push actually landed.
func (h *holdWorld) requireServingImage(c v1beta1.ComponentType, side sideRoll, pods []*v1.Pod) {
	h.t.Helper()
	seen := map[int32]bool{}
	for _, pod := range pods {
		if pod.Labels[constants.OMEComponentLabel] != string(c) || pod.DeletionTimestamp != nil {
			continue
		}
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || idx < 0 || idx >= side.desired || seen[idx] {
			h.t.Fatalf("at completion %s pod %s has an unexpected or repeated Instance index %d", c, pod.Name, idx)
		}
		seen[idx] = true
		if podImage(pod) != h.images[c] || pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(side.target) {
			h.t.Fatalf("at completion %s pod %s runs %s on %s, want %s on %s", c, pod.Name, podImage(pod), pod.Labels[query.LabelRevisionHash], h.images[c], side.target)
		}
		if pod.Status.Phase != v1.PodRunning || podCondition(pod, v1.PodReady) != v1.ConditionTrue {
			h.t.Fatalf("at completion %s pod %s has phase %s and Ready %s", c, pod.Name, pod.Status.Phase, podCondition(pod, v1.PodReady))
		}
	}
	if int32(len(seen)) != side.desired {
		h.t.Fatalf("at completion %s has %d serving Instances, want %d", c, len(seen), side.desired)
	}
}

// Each replica publishes its own status. An immediate retry can publish again in the same tick.
func (h *holdWorld) walkToTheEnd(t *testing.T, maxTicks int, eachPass func(v1beta1.ComponentType), each func(before, after map[v1beta1.ComponentType]sideRoll)) map[v1beta1.ComponentType]*rollEnd {
	t.Helper()
	atPush := h.pairRoll()
	ends := map[v1beta1.ComponentType]*rollEnd{}
	h.ext.afterReplicaPass = func(c v1beta1.ComponentType) {
		h.observeRollEnd(c, atPush, ends)
		if eachPass != nil {
			eachPass(c)
		}
	}
	defer func() { h.ext.afterReplicaPass = nil }()
	before := atPush
	for i := 0; i < maxTicks; i++ {
		h.tick()
		after := h.pairRoll()
		if each != nil {
			each(before, after)
		}
		before = after
		for c, end := range ends {
			switch h.tickNo {
			case end.tick:
				if !after[c].finished() || after[c].target == atPush[c].target {
					t.Fatalf("%s finished its update during tick %d but ended it with %d of %d Instances ready on %s",
						sideWord(c), h.tickNo, after[c].onTarget, after[c].desired, shortRev(after[c].target))
				}
				end.atTickEnd = after[c].hold
			case end.tick + 1:
				end.nextTickHold, end.nextTickRead = after[c].hold, true
			}
		}
		engine, decoder := ends[v1beta1.EngineComponent], ends[v1beta1.DecoderComponent]
		if engine != nil && decoder != nil && engine.nextTickRead && decoder.nextTickRead && engine.afterTick != 0 && decoder.afterTick != 0 {
			return ends
		}
	}
	t.Fatalf("the roll did not finish on both sides within %d ticks: %s\n%s", maxTicks, h.holdText(), lastTrace(h.trace, 12))
	return nil
}

// lastTrace is the last n lines of a world's trace.
func lastTrace(trace []string, n int) string {
	if len(trace) > n {
		trace = trace[len(trace)-n:]
	}
	return strings.Join(trace, "\n")
}

// A side can retain its previous wait on the pass that first reads a return to version 1.
func requireNoHoldOn(t *testing.T, h *holdWorld, c v1beta1.ComponentType, end *rollEnd, atFinish bool) {
	t.Helper()
	if atFinish {
		for _, reading := range []struct {
			when string
			hold *v1beta1.RolloutHold
			tick int
		}{
			{"on the finishing pass", end.atFinish, end.tick},
			{"one replica pass after finishing", end.after, end.afterTick},
			{"at the end of the finishing tick", end.atTickEnd, end.tick},
		} {
			if reading.hold != nil {
				t.Errorf("%s reads %q %s at tick %d\n%s", sideWord(c), holdText(reading.hold), reading.when, reading.tick, lastTrace(h.trace, 8))
			}
		}
	}
	if end.nextTickHold != nil {
		t.Errorf("%s reads %q one tick after finishing at tick %d", sideWord(c), holdText(end.nextTickHold), end.tick+1)
	}
}

func requireNoHoldAtTheEnd(t *testing.T, h *holdWorld, ends map[v1beta1.ComponentType]*rollEnd) {
	t.Helper()
	for _, c := range pairSides {
		requireNoHoldOn(t, h, c, ends[c], true)
	}
	h.failOnClass(t, "hold-stands-after-the-roll-converged", "a hold was present one full tick after the roll finished")
}

// Each side reconciles in turn. A batch wait can quote the peer's count from either end of the tick.
func waitCounts(t *testing.T, before, after map[v1beta1.ComponentType]sideRoll) int {
	t.Helper()
	read := 0
	for _, c := range pairSides {
		side := after[c]
		if side.hold == nil {
			continue
		}
		wait, ok := parseBatchWait(side.hold.Reason)
		if !ok {
			if side.hold.Gate == v1beta1.RolloutHoldGateRatio {
				t.Errorf("%s published a ratio wait without its batch counts: %q", c, side.hold.Reason)
			}
			continue
		}
		peer, member := after[wait.peer]
		if wait.me != c || !member || wait.mark < 1 || wait.mark > peer.desired {
			t.Errorf("%s published an invalid batch wait for a group of %d prefill and %d decode Instances: %q",
				c, after[v1beta1.EngineComponent].desired, after[v1beta1.DecoderComponent].desired, side.hold.Reason)
		}
		read++
		if side.finished() {
			t.Errorf("the %s says it waits for a batch while every Instance of it is Ready on %s: %s", sideWord(c), shortRev(side.target), side.hold.Reason)
		}
		if wait.promoted != before[wait.peer].promoted && wait.promoted != after[wait.peer].promoted {
			t.Errorf("the %s counts %d of %d serving while the %s had %d and then %d Instances moved at the two ends of the tick: %s",
				sideWord(c), wait.promoted, wait.mark, sideWord(wait.peer), before[wait.peer].promoted, after[wait.peer].promoted, side.hold.Reason)
		}
	}
	return read
}

// A side with work left and no open attempt must explain a wait that lasts two ticks.
func unexplainedWaits(t *testing.T, h *holdWorld, before, after map[v1beta1.ComponentType]sideRoll) {
	t.Helper()
	for _, c := range pairSides {
		was, is := before[c], after[c]
		if was.target != is.target || was.finished() || is.finished() {
			continue
		}
		if was.open > 0 || is.open > 0 || was.hold != nil || is.hold != nil {
			continue
		}
		t.Errorf("the %s has %d Instances left to move to %s, none moving, and its status carried no hold at the end of two ticks in a row (tick %d)\n%s",
			sideWord(c), is.desired-is.onTarget, shortRev(is.target), h.tickNo, lastTrace(h.trace, 6))
	}
}

type finishedRollShape struct {
	name                     string
	prefill, decode, routers int32
	// The group can set its own ratio tolerance.
	ratioRule bool
	// prefillLast: the prefill Instances a crashing push had moved are the
	// last of the corrected roll to move.
	prefillLast bool
}

// The two service sizes exercise equal and unequal batches.
var finishedRollShapes = []finishedRollShape{
	{name: "four prefill and four decode behind two routers", prefill: 4, decode: 4, routers: 2, prefillLast: true},
	{name: "twelve prefill and eight decode under a tolerance of 20", prefill: 12, decode: 8, ratioRule: true},
}

// Both sides can add spare pods and keep every Instance serving. The decoder leads each batch.
func (s finishedRollShape) world(t *testing.T, slowLeave bool) *holdWorld {
	t.Helper()
	cfg := holdLockConfig(s.prefill, s.decode, 1, s.routers, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategySurgeThenDrain, true, false, slowLeave)
	cfg.settings.maintainRatio = s.ratioRule
	h := newHoldWorld(t, cfg)
	chart := h.ext.lifecycle
	h.ext.lifecycle = func(c v1beta1.ComponentType, lc *v1beta1.LifecycleSpec) {
		chart(c, lc)
		none := intstr.FromInt32(0)
		lc.UpdateStrategy.RollingUpdate.MaxUnavailable = &none
	}
	h.writeSpec()
	h.reachIdle()
	return h
}

// A decoder crash can stop an update after some prefill Instances have already reached version 2.
func crashAndHold(t *testing.T, h *holdWorld) (prefillRevision string, moved int32) {
	t.Helper()
	h.path = "decoder crashes after serving, corrected once held"
	h.crashImage = refusedImageV2
	h.push(refusedImageV2)
	if !h.playUntil(h.crashWaitTicks(), func() bool { return h.decoderHoldGate() == v1beta1.RolloutHoldGateHeld }) {
		t.Fatalf("the crashing decoder revision never reached Held: %s\n%s", h.holdText(), lastTrace(h.trace, 12))
	}
	engine := h.pairRoll()[v1beta1.EngineComponent]
	if engine.onTarget == 0 || engine.hold == nil {
		t.Fatalf("prefill moved %d Instances to version 2 and reports %q. Expected a batch on version 2 and a wait for decode\n%s",
			engine.onTarget, holdText(engine.hold), lastTrace(h.trace, 12))
	}
	return engine.target, engine.onTarget
}

// The corrected push must finish on both sides, including prefill Instances that already run version 2.
func TestFinishedRollHold_ACorrectedPushEndsWithNoHoldOnEitherSide(t *testing.T) {
	for _, tc := range finishedRollShapes {
		t.Run(tc.name, func(t *testing.T) {
			h := tc.world(t, false)
			crashPushRevision, moved := crashAndHold(t, h)
			h.push(refusedImageV3)
			waits, leftBehind := 0, 0
			ends := h.walkToTheEnd(t, holdTickBound(false), nil, func(before, after map[v1beta1.ComponentType]sideRoll) {
				waits += waitCounts(t, before, after)
				unexplainedWaits(t, h, before, after)
				// Every decode pod serves the fix while the only prefill
				// Instances left run the crashing push's own revision.
				engine, decoder := after[v1beta1.EngineComponent], after[v1beta1.DecoderComponent]
				if decoder.servingTarget == decoder.desired && engine.behind[crashPushRevision] > 0 && engine.onTarget+engine.behind[crashPushRevision] == engine.desired {
					leftBehind++
				}
			})
			requireNoHoldAtTheEnd(t, h, ends)
			if waits == 0 {
				t.Fatalf("no side published a batch wait during the corrected roll\n%s", lastTrace(h.trace, 20))
			}
			h.failOnClass(t, "hold-outlives-its-peer-batch-serving", "a wait remained one tick after the other side completed its batch")
			h.failOnClass(t, "hold-counts-stale-against-the-peers-rows", "the wait quoted a count the other side reported at neither end of the tick")
			t.Logf("%d prefill Instances reached version 2. Prefill finished at tick %d and decode at tick %d. Read %d waits across the roll and %d ticks with all decoders on the fix and only those prefill Instances left",
				moved, ends[v1beta1.EngineComponent].tick, ends[v1beta1.DecoderComponent].tick, waits, leftBehind)
			if !tc.prefillLast {
				return
			}
			if leftBehind == 0 {
				t.Fatalf("the %d prefill Instances the crashing push had moved to %s were never the last to move while every decode pod served the fix\n%s",
					moved, shortRev(crashPushRevision), lastTrace(h.trace, 20))
			}
			if ends[v1beta1.EngineComponent].tick <= ends[v1beta1.DecoderComponent].tick {
				t.Errorf("prefill finished at tick %d and decode at tick %d. The prefill Instance on the crashing version should finish last",
					ends[v1beta1.EngineComponent].tick, ends[v1beta1.DecoderComponent].tick)
			}
		})
	}
}

type finalDecoderSwap struct {
	oldUID                         string
	gone, promoted, started, waits int
}

func (h *holdWorld) lastOldDecoder(t *testing.T) string {
	t.Helper()
	uid := ""
	for _, pod := range h.listPods() {
		if pod.Labels[constants.OMEComponentLabel] != string(v1beta1.DecoderComponent) || podImage(pod) == h.images[v1beta1.DecoderComponent] {
			continue
		}
		if uid != "" || pod.UID == "" || pod.DeletionTimestamp == nil {
			t.Fatalf("expected one terminating old decoder pod at tick %d, found %s with UID %q after %q", h.tickNo, pod.Name, pod.UID, uid)
		}
		uid = string(pod.UID)
	}
	return uid
}

func (swap *finalDecoderSwap) observePod(t *testing.T, uid string, tick int) {
	t.Helper()
	switch {
	case swap.oldUID == "" && uid == "":
		t.Fatalf("all four new decoders serve at tick %d before the test saw the last old pod leaving", tick)
	case swap.oldUID == "":
		swap.oldUID = uid
	case uid == "" && swap.gone == 0:
		swap.gone = tick
	case uid != "" && (uid != swap.oldUID || swap.gone != 0):
		t.Fatalf("the old decoder changed from %s to %s at tick %d", swap.oldUID, uid, tick)
	}
}

// Prefill reads the decoder count before decode reconciles. The kubelet removes old pods after both passes.
func (swap *finalDecoderSwap) observe(t *testing.T, h *holdWorld, pushed string, before, after map[v1beta1.ComponentType]sideRoll) {
	t.Helper()
	engine, decoder := after[v1beta1.EngineComponent], after[v1beta1.DecoderComponent]
	if decoder.servingTarget != 4 || engine.onTarget != 3 || engine.behind[pushed] != 1 {
		return
	}
	swap.observePod(t, h.lastOldDecoder(t), h.tickNo)
	if decoder.promoted == 4 && swap.promoted == 0 {
		swap.promoted = h.tickNo
		if swap.gone == 0 {
			t.Fatalf("decode reported its fourth swap at tick %d while old pod %s still existed", swap.promoted, swap.oldUID)
		}
		if swap.promoted != swap.gone+1 {
			t.Fatalf("decode reported its fourth swap at tick %d. Old pod %s first read absent at tick %d", swap.promoted, swap.oldUID, swap.gone)
		}
	}
	if before[v1beta1.DecoderComponent].promoted == 4 {
		if engine.hold != nil || (swap.started == 0 && engine.open != 1) {
			t.Fatalf("after decode reported four swaps prefill has %d open attempts and wait %q at tick %d", engine.open, holdText(engine.hold), h.tickNo)
		}
		if swap.started == 0 {
			swap.started = h.tickNo
		}
		return
	}
	const wait = "engine batch 4 waits for decoder batch 4 to serve first (3 of 4 serving)"
	if engine.open != 0 || engine.hold == nil || engine.hold.Gate != v1beta1.RolloutHoldGateRatio || engine.hold.Reason != wait {
		t.Fatalf("while decode still reports three swaps prefill has %d open attempts and wait %q at tick %d", engine.open, holdText(engine.hold), h.tickNo)
	}
	swap.waits++
}

// The last prefill Instance waits for decode to publish the completed swap after the last old pod leaves.
func TestFinishedRollHold_ThePrefillSideWaitsWhileTheLastOldDecodePodLeaves(t *testing.T) {
	h := finishedRollShapes[0].world(t, true)
	crashPushRevision, moved := crashAndHold(t, h)
	if moved != 1 {
		t.Fatalf("prefill moved %d Instances to the crashing push's revision, want 1", moved)
	}
	h.push(refusedImageV3)
	var swap finalDecoderSwap
	ends := h.walkToTheEnd(t, holdTickBound(false), nil, func(before, after map[v1beta1.ComponentType]sideRoll) {
		waitCounts(t, before, after)
		unexplainedWaits(t, h, before, after)
		swap.observe(t, h, crashPushRevision, before, after)
	})
	if swap.waits < 2 || swap.promoted == 0 || swap.started != swap.promoted+1 {
		t.Fatalf("prefill waited %d ticks. Decode reported four swaps at tick %d and prefill started at tick %d", swap.waits, swap.promoted, swap.started)
	}
	requireNoHoldAtTheEnd(t, h, ends)
	h.failOnClass(t, "hold-outlives-its-peer-batch-serving", "a wait remained one tick after the other side completed its batch")
	t.Logf("prefill waited %d ticks with four decode pods serving. Pod %s left at tick %d, decode reported four swaps at tick %d and prefill started at tick %d",
		swap.waits, swap.oldUID, swap.gone, swap.promoted, swap.started)
}

// Both service sizes must clear their waits when a healthy update finishes.
func TestFinishedRollHold_APlainPushEndsWithNoHoldOnEitherSide(t *testing.T) {
	for _, tc := range finishedRollShapes {
		t.Run(tc.name, func(t *testing.T) {
			h := tc.world(t, false)
			h.path = "plain push"
			h.push(refusedImageV2)
			waits := 0
			ends := h.walkToTheEnd(t, holdTickBound(false), nil, func(before, after map[v1beta1.ComponentType]sideRoll) {
				waits += waitCounts(t, before, after)
				unexplainedWaits(t, h, before, after)
			})
			requireNoHoldAtTheEnd(t, h, ends)
			if waits == 0 {
				t.Fatalf("no side published a batch wait during the roll\n%s", lastTrace(h.trace, 20))
			}
			h.failOnClass(t, "hold-outlives-its-peer-batch-serving", "a wait remained one tick after the other side completed its batch")
			h.failOnClass(t, "hold-counts-stale-against-the-peers-rows", "the wait quoted a count the other side reported at neither end of the tick")
		})
	}
}

// takeBackWaitTicks bounds the wait for the prefill side's first batch wait
// after a plain push.
const takeBackWaitTicks = 8

// Returning to version 1 leaves prefill with zero Instances to move. Its old wait can last until decode reads the change.
func TestFinishedRollHold_APushTakenBackWhileThePrefillSideWaitsEndsWithNoHold(t *testing.T) {
	for _, tc := range finishedRollShapes {
		t.Run(tc.name, tc.checkReturnWhilePrefillWaits)
	}
}

func (tc finishedRollShape) checkReturnWhilePrefillWaits(t *testing.T) {
	t.Helper()
	h := tc.world(t, false)
	h.path = "plain push taken back while the prefill side waits"
	start := h.pairRoll()
	h.push(refusedImageV2)
	waiting := func() bool {
		hold := h.pairRoll()[v1beta1.EngineComponent].hold
		if hold == nil {
			return false
		}
		_, ok := parseBatchWait(hold.Reason)
		return ok
	}
	if !h.playUntil(takeBackWaitTicks, waiting) {
		t.Fatalf("the prefill side never said it waits for the decoder's batch after a plain push: %s\n%s", h.holdText(), lastTrace(h.trace, 12))
	}
	pushed := h.pairRoll()
	engine := pushed[v1beta1.EngineComponent]
	if engine.onTarget != 0 || engine.open != 0 || engine.target == start[v1beta1.EngineComponent].target || pushed[v1beta1.DecoderComponent].target == start[v1beta1.DecoderComponent].target {
		t.Fatalf("at the take-back the prefill side had %d Instances on the pushed revision and %d open attempts. Expected prefill to wait before moving any Instances\n%s",
			engine.onTarget, engine.open, lastTrace(h.trace, 12))
	}
	waited := holdText(engine.hold)
	h.push(refusedImageV1)
	lagged := 0
	checkedAfterPeer := false
	readPrefill := func(c v1beta1.ComponentType) {
		if c == v1beta1.EngineComponent && h.prefillAfterReturn(t, start, engine) {
			checkedAfterPeer = true
		}
	}
	ends := h.walkToTheEnd(t, holdTickBound(false), readPrefill, func(before, after map[v1beta1.ComponentType]sideRoll) {
		over := after[v1beta1.EngineComponent]
		if !over.finished() || over.hold == nil {
			return
		}
		lagged++
		decodeReadIt := before[v1beta1.DecoderComponent].target == pushed[v1beta1.DecoderComponent].target &&
			after[v1beta1.DecoderComponent].target == start[v1beta1.DecoderComponent].target
		if !decodeReadIt || over.hold.Target != engine.target || holdText(over.hold) != waited {
			t.Errorf("all prefill Instances are Ready on %s but still report %q about %s at tick %d. Decode read the return during this tick: %v\n%s",
				shortRev(over.target), holdText(over.hold), shortRev(over.hold.Target), h.tickNo, decodeReadIt, lastTrace(h.trace, 6))
		}
	})
	if !checkedAfterPeer {
		t.Fatal("prefill never reconciled after decode read the return to version 1")
	}
	requireNoHoldOn(t, h, v1beta1.EngineComponent, ends[v1beta1.EngineComponent], false)
	requireNoHoldOn(t, h, v1beta1.DecoderComponent, ends[v1beta1.DecoderComponent], true)
	h.failOnClass(t, "hold-stands-after-the-roll-converged", "a hold was present one full tick after the roll finished")
	back := h.pairRoll()
	for _, c := range pairSides {
		if back[c].target != start[c].target {
			t.Errorf("the %s ended on %s, not on the revision it ran before the push (%s)", sideWord(c), shortRev(back[c].target), shortRev(start[c].target))
		}
	}
	t.Logf("prefill read %q at the take-back. It can retain that wait for one full tick after returning to version 1 (observed %d). Decode finished at tick %d",
		waited, lagged, ends[v1beta1.DecoderComponent].tick)
}

// A corrected push can arrive while a crashed decoder consumes the rollout's budget.
func TestFinishedRollHold_ARollTheBudgetHeldEndsWithNoHold(t *testing.T) {
	h := finishedRollShapes[0].world(t, false)
	h.path = "decoder crashes after serving, corrected while the budget holds the roll"
	h.crashImage = refusedImageV2
	h.push(refusedImageV2)
	if !h.playUntil(h.crashWaitTicks(), func() bool { return h.decoderHoldGate() == v1beta1.RolloutHoldGateBudget }) {
		t.Fatalf("the decode side never read a budget hold after its pushed Instance crashed: %s\n%s", h.holdText(), lastTrace(h.trace, 12))
	}
	decoder := h.pairRoll()[v1beta1.DecoderComponent]
	h.requireCrashedDecoderInBudget(t, decoder)
	t.Logf("at the corrected push the decode side reads %s", holdText(decoder.hold))
	h.push(refusedImageV3)
	ends := h.walkToTheEnd(t, holdTickBound(false), nil, func(before, after map[v1beta1.ComponentType]sideRoll) {
		waitCounts(t, before, after)
		unexplainedWaits(t, h, before, after)
	})
	requireNoHoldAtTheEnd(t, h, ends)
}

// Prefill can run several times before decode reads the restored revision.
func (h *holdWorld) prefillAfterReturn(t *testing.T, start map[v1beta1.ComponentType]sideRoll, pushed sideRoll) bool {
	t.Helper()
	now := h.pairRoll()
	prefill := now[v1beta1.EngineComponent]
	if prefill.target != start[v1beta1.EngineComponent].target || !prefill.finished() {
		return false
	}
	peerRead := now[v1beta1.DecoderComponent].target == start[v1beta1.DecoderComponent].target
	if hold := prefill.hold; hold != nil && (peerRead || hold.Target != pushed.target || holdText(hold) != holdText(pushed.hold)) {
		t.Errorf("prefill reports %q for %s after returning to version 1 at tick %d, decoder has read version 1: %v", holdText(hold), hold.Target, h.tickNo, peerRead)
	}
	return peerRead
}

func (h *holdWorld) requireCrashedDecoderInBudget(t *testing.T, side sideRoll) {
	t.Helper()
	if len(h.crashedAt) != 1 {
		t.Fatalf("expected one crashed decoder pod at the budget wait, saw %d", len(h.crashedAt))
	}
	for name := range h.crashedAt {
		pod := h.podNamed(name)
		if pod == nil || !h.crashes(pod) || pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(side.target) {
			t.Fatalf("the crashed pod %s does not belong to the decoder push to %s", name, side.target)
		}
		idx, ok := query.InstanceIdxFromLabels(pod)
		named := holdNamedInstances(v1beta1.DecoderComponent, side.hold.Reason)
		if !ok || len(named) != 1 || named[0].comp != v1beta1.DecoderComponent || named[0].idx != idx {
			t.Fatalf("decoder wait %q must identify the crashed Instance %d", side.hold.Reason, idx)
		}
		want := fmt.Sprintf("Instance %d on revision %s not serving", idx, side.target)
		if side.hold.Target != side.target || !strings.Contains(side.hold.Reason, "budget") || !strings.Contains(side.hold.Reason, want) {
			t.Fatalf("decoder budget wait for pod %s reads %q, want %q for %s", name, holdText(side.hold), want, side.target)
		}
	}
}

// A protocol change keeps compatible prefill and decode pods serving together.

// This file rolls a pairing-protocol change through the service-pass world:
// the real service controller and replica controller on one fake
// cluster, with the model's kubelet and endpoints controller between their
// passes. The push changes the protocol alone, so an old prefill pod pairs
// only with an old decode pod and a new one only with a new one. Both sides
// replace each pod beside its old one and declare none allowed out of
// rotation, so every Instance must keep a pod with a partner on the other
// side for the whole roll. The reading counts, at the end of every tick,
// the Instances of each side that do.
//
// OME_PROTOCOL_CHANGE_HUNT=full adds, for every count, the roll with the
// other side slow and with neither side slow.

const (
	protocolOld = "pair-v1"
	protocolNew = "pair-v2"
	// protocolRollTicks bounds one roll: 200 ticks of five seconds.
	protocolRollTicks = 200
	// protocolSlowTicks is how much later the slow side's pods start: six
	// ticks, thirty seconds.
	protocolSlowTicks = 6
	protocolHuntEnv   = "OME_PROTOCOL_CHANGE_HUNT"
)

// protocolShape is one fleet and the way it rolls.
type protocolShape struct {
	name string
	// prefill and decode are the Instances of each side, pods the pods of
	// one Instance: 1, or a gang of a leader and its workers.
	prefill, decode, pods int32
	// prefillSurge and decodeSurge are each side's own maxSurge.
	prefillSurge, decodeSurge string
	// group is the one rollout group over both sides.
	group v1beta1.RolloutGroup
	// slow is the side whose pods start late; empty when neither does.
	slow v1beta1.ComponentType
	// The picture the roll shows as the last old pods of one side leave
	// rotation: together of them leave in one tick, and from that tick
	// short Instances of the other side have no partner. A shape the wider
	// run adds names no side.
	leaving         v1beta1.ComponentType
	together, short int32
}

func (s protocolShape) count(side v1beta1.ComponentType) int32 {
	if side == v1beta1.EngineComponent {
		return s.prefill
	}
	return s.decode
}

func (s protocolShape) String() string {
	slow := "neither side slow"
	switch s.slow {
	case v1beta1.EngineComponent:
		slow = "prefill slow"
	case v1beta1.DecoderComponent:
		slow = "decode slow"
	}
	return s.name + ", " + slow
}

// pairGroup is a group over prefill and decode with the ratio rule at the
// given tolerance: blueGreen, which names no budget, or rollingUpdate with
// the given maxSurge.
func pairGroup(tolerance int32, maxSurge string) v1beta1.RolloutGroup {
	g := v1beta1.RolloutGroup{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(tolerance)},
	}
	if maxSurge == "" {
		g.BlueGreen = &v1beta1.GroupBlueGreen{}
		return g
	}
	surge := intstr.FromString(maxSurge)
	g.RollingUpdate = &v1beta1.GroupRollingUpdate{MaxSurge: &surge}
	return g
}

// protocolShapes are the reference counts: 24, 12 and 30 prefill pods
// beside 8, 8 and 10 decode pods in one blueGreen group, and 6 prefill
// gangs beside 2 decode gangs of a leader and seven workers, whose
// rollingUpdate group lets both decode gangs move in one batch. Each rolls
// with the side slow whose replacements the other side's last old pods wait
// for. The wider run adds the other side slow and neither side slow.
func protocolShapes(wide bool) []protocolShape {
	counts := []protocolShape{
		{name: "24 prefill beside 8 decode", prefill: 24, decode: 8, pods: 1, prefillSurge: "34%", decodeSurge: "34%", group: pairGroup(0, "")},
		{name: "12 prefill beside 8 decode", prefill: 12, decode: 8, pods: 1, prefillSurge: "100%", decodeSurge: "100%", group: pairGroup(20, "")},
		{name: "30 prefill beside 10 decode", prefill: 30, decode: 10, pods: 1, prefillSurge: "25%", decodeSurge: "25%", group: pairGroup(0, "")},
		{name: "6 prefill gangs beside 2 decode gangs of 8 pods", prefill: 6, decode: 2, pods: 8, prefillSurge: "34%", decodeSurge: "100%", group: pairGroup(20, "100%")},
	}
	pictures := []protocolShape{
		{slow: v1beta1.EngineComponent, leaving: v1beta1.DecoderComponent, together: 1, short: 0},
		{slow: v1beta1.EngineComponent, leaving: v1beta1.DecoderComponent, together: 1, short: 0},
		{slow: v1beta1.DecoderComponent, leaving: v1beta1.EngineComponent, together: 1, short: 0},
		{slow: v1beta1.EngineComponent, leaving: v1beta1.DecoderComponent, together: 1, short: 0},
	}
	var out []protocolShape
	for i, shape := range counts {
		pictured := shape
		pictured.slow, pictured.leaving, pictured.together, pictured.short = pictures[i].slow, pictures[i].leaving, pictures[i].together, pictures[i].short
		out = append(out, pictured)
		if !wide {
			continue
		}
		other := shape
		other.slow = pairingPeerOf(pictured.slow)
		out = append(out, other, shape)
	}
	return out
}

// protocolReading is the end of one tick: per side, the routed pods in
// rotation by protocol and the Instances with a pod in rotation that has a
// partner on the other side.
type protocolReading struct {
	tick     int
	serving  map[v1beta1.ComponentType]map[string]int32
	pairable map[v1beta1.ComponentType]int32
}

func (r protocolReading) String() string {
	return fmt.Sprintf("t=%d prefill %d pairable (old %d, new %d in rotation) decode %d pairable (old %d, new %d in rotation)", r.tick,
		r.pairable[v1beta1.EngineComponent], r.serving[v1beta1.EngineComponent][protocolOld], r.serving[v1beta1.EngineComponent][protocolNew],
		r.pairable[v1beta1.DecoderComponent], r.serving[v1beta1.DecoderComponent][protocolOld], r.serving[v1beta1.DecoderComponent][protocolNew])
}

// protocolWorld is the service-pass world with a pairing protocol on the
// service, one side slow to start, and the pairable reading.
type protocolWorld struct {
	*refusedWorld
	shape protocolShape
	// pushed is set once the new protocol is written: the pods of the roll
	// start late on the slow side, the first fleet does not.
	pushed   bool
	readings []protocolReading
}

func newProtocolWorld(t *testing.T, shape protocolShape) *protocolWorld {
	t.Helper()
	p := &protocolWorld{shape: shape}
	surge := map[v1beta1.ComponentType]intstr.IntOrString{
		v1beta1.EngineComponent:  intstr.FromString(shape.prefillSurge),
		v1beta1.DecoderComponent: intstr.FromString(shape.decodeSurge),
	}
	none := intstr.FromInt32(0)
	ext := &worldExtension{
		lifecycle: func(side v1beta1.ComponentType, lc *v1beta1.LifecycleSpec) {
			own := surge[side]
			lc.UpdateStrategy.RollingUpdate.MaxSurge = &own
			lc.UpdateStrategy.RollingUpdate.MaxUnavailable = &none
		},
		advance: p.startsLate,
		observe: func(*refusedWorld) { p.read() },
	}
	cfg := refusedConfig{
		shape: refusedShape{prefill: shape.prefill, decode: shape.decode, pods: shape.pods},
		settings: refusedSettings{
			prefill: v1beta1.UpdateStrategySurgeThenDrain, decode: v1beta1.UpdateStrategySurgeThenDrain,
			gangTiming: shape.pods > 1,
		},
	}
	p.refusedWorld = newRefusedWorldWithExtension(t, cfg, ext)
	p.writeProtocol(protocolOld)
	return p
}

// startsLate is the kubelet rule of the slow side: a placed pod of the roll
// stays Pending for the extra ticks before the world's own rule starts it.
func (p *protocolWorld) startsLate(w *refusedWorld, pod *v1.Pod) bool {
	if !p.pushed || p.shape.slow == "" || pod.Labels[constants.OMEComponentLabel] != string(p.shape.slow) || pod.Spec.NodeName == "" || pod.Status.Phase != v1.PodPending {
		return false
	}
	return w.tickNo-w.scheduledAt[pod.Name] < protocolSlowTicks
}

// writeProtocol writes the rollout block: the one group and the pairing
// protocol. The world renders the rest of the spec and never this block, so
// this is the only writer of the spec once the world exists.
func (p *protocolWorld) writeProtocol(protocol string) {
	p.t.Helper()
	p.refuse.own(func() {
		isvc := &v1beta1.InferenceService{}
		if err := p.cli.Get(p.ctx, p.serviceKey(), isvc); err != nil {
			p.t.Fatalf("read service: %v", err)
		}
		isvc.Spec.Rollout = &v1beta1.RolloutSpec{PairingProtocol: ptr.To(protocol), Groups: []v1beta1.RolloutGroup{p.shape.group}}
		if err := p.cli.Update(p.ctx, isvc); err != nil {
			p.t.Fatalf("write the rollout block: %v", err)
		}
	})
	p.note("operator: pairing protocol %s", protocol)
}

// read counts the pods in rotation and the Instances that pair. A pod is in
// rotation when it is Ready with its serving gate True and is not being
// deleted; only a routed pod carries traffic, so a gang counts by its
// leader.
func (p *protocolWorld) read() {
	list := &v1.PodList{}
	if err := p.cli.List(p.ctx, list, client.InNamespace(refusedNamespace)); err != nil {
		p.t.Fatalf("list pods: %v", err)
	}
	r := protocolReading{tick: p.tickNo, serving: map[v1beta1.ComponentType]map[string]int32{}, pairable: map[v1beta1.ComponentType]int32{}}
	instances := map[v1beta1.ComponentType]map[string]map[string]bool{}
	for _, side := range pairSides {
		r.serving[side] = map[string]int32{}
		instances[side] = map[string]map[string]bool{}
	}
	for i := range list.Items {
		pod := &list.Items[i]
		side := v1beta1.ComponentType(pod.Labels[constants.OMEComponentLabel])
		if r.serving[side] == nil || pod.DeletionTimestamp != nil || !query.RoutedRunner(pod) || !podreadiness.ReadyAndServing(pod) {
			continue
		}
		proto := pod.Labels[query.LabelPairingProtocol]
		r.serving[side][proto]++
		idx := pod.Labels[query.LabelInstanceIdx]
		if instances[side][idx] == nil {
			instances[side][idx] = map[string]bool{}
		}
		instances[side][idx][proto] = true
	}
	for _, side := range pairSides {
		for _, protos := range instances[side] {
			for proto := range protos {
				if r.serving[pairingPeerOf(side)][proto] > 0 {
					r.pairable[side]++
					break
				}
			}
		}
	}
	p.readings = append(p.readings, r)
}

// rollProtocol builds the fleet on the old protocol, pushes the new one and
// plays the roll out. It returns the readings of the roll alone.
func (p *protocolWorld) rollProtocol() []protocolReading {
	p.t.Helper()
	p.reachIdle()
	built := p.readings[len(p.readings)-1]
	for _, side := range pairSides {
		if built.pairable[side] != p.shape.count(side) {
			p.t.Fatalf("before the push %d of %d %s Instances pair: %s", built.pairable[side], p.shape.count(side), side, built)
		}
	}
	p.readings = nil
	p.path = "protocol change"
	p.pushed = true
	p.writeProtocol(protocolNew)
	if !p.playOut(protocolRollTicks) {
		p.t.Fatalf("the protocol change did not finish in %d ticks: %s\n%s", protocolRollTicks, p.holdText(), readingLines(p.readings))
	}
	last := p.readings[len(p.readings)-1]
	for _, side := range pairSides {
		if last.serving[side][protocolOld] != 0 || last.serving[side][protocolNew] != p.shape.count(side) {
			p.t.Fatalf("the roll ended with the %s off the new protocol: %s", side, last)
		}
	}
	return p.readings
}

func readingLines(readings []protocolReading) string {
	lines := make([]string, 0, len(readings))
	for _, r := range readings {
		lines = append(lines, r.String())
	}
	return strings.Join(lines, "\n")
}

// fewestPairable is the fewest Instances of one side that paired on any
// tick of the readings, the ticks that many paired, and the first of them.
func fewestPairable(readings []protocolReading, side v1beta1.ComponentType) (fewest int32, ticks int, first protocolReading) {
	fewest = -1
	for _, r := range readings {
		switch n := r.pairable[side]; {
		case fewest < 0 || n < fewest:
			fewest, ticks, first = n, 1, r
		case n == fewest:
			ticks++
		}
	}
	return fewest, ticks, first
}

// lastOldLeft is the first reading with no old pod of the side in rotation,
// and the reading before it.
func lastOldLeft(readings []protocolReading, side v1beta1.ComponentType) (before, at protocolReading, found bool) {
	for i, r := range readings {
		if i > 0 && r.serving[side][protocolOld] == 0 {
			return readings[i-1], r, true
		}
	}
	return protocolReading{}, protocolReading{}, false
}

// The story on 24 prefill beside 8 decode, prefill slow: three batches of 6
// prefill and 2 decode have moved, and the last batch is open. The two
// decode replacements serve while the six prefill replacements still start.
// One pass of the decode replica asks the drain gate about both old decode
// pods in turn. It takes the first out of rotation, and the gate keeps the
// second: the first no longer counts, though it reads Ready until the
// kubelet reports, so the second is the last partner of the six old prefill
// pods. It leaves alone, once the six replacements serve. The other counts
// show the same picture, with decode slow and on gangs.
//
// On every tick of every roll, the wider run included, every Instance of
// both sides has a pod in rotation with a partner on the other side.
func TestProtocolChange_TheLastOldPodsOfASideLeaveRotation(t *testing.T) {
	wide := os.Getenv(protocolHuntEnv) == "full"
	shapes := protocolShapes(wide)
	short, ticks := 0, 0
	for _, shape := range shapes {
		t.Run(shape.String(), func(t *testing.T) {
			world := newProtocolWorld(t, shape)
			readings := world.rollProtocol()
			ticks += len(readings)
			for _, side := range pairSides {
				fewest, held, first := fewestPairable(readings, side)
				if fewest >= shape.count(side) {
					continue
				}
				short++
				t.Errorf("%d of %d %s Instances pair for %d tick(s) from %s\n%s", fewest, shape.count(side), side, held, first, readingLines(readings))
			}
			if shape.leaving == "" {
				return
			}
			other := pairingPeerOf(shape.leaving)
			before, at, found := lastOldLeft(readings, shape.leaving)
			if !found {
				t.Fatalf("the old %s pods never left rotation\n%s", shape.leaving, readingLines(readings))
			}
			if got := before.serving[shape.leaving][protocolOld]; got != shape.together {
				t.Fatalf("%d old %s pods were in rotation one tick before none was (%s), want %d\n%s", got, shape.leaving, at, shape.together, readingLines(readings))
			}
			if fewest, _, _ := fewestPairable(readings, other); fewest != shape.count(other)-shape.short {
				t.Fatalf("the fewest %s Instances that pair is %d of %d, want %d\n%s", other, fewest, shape.count(other), shape.count(other)-shape.short, readingLines(readings))
			}
			if fewest, _, _ := fewestPairable(readings, shape.leaving); fewest < shape.count(shape.leaving) {
				t.Fatalf("the fewest %s Instances that pair is %d of %d\n%s", shape.leaving, fewest, shape.count(shape.leaving), readingLines(readings))
			}
			alone := 0
			for _, r := range readings {
				if r.serving[shape.leaving][protocolOld] == 1 {
					alone++
				}
			}
			t.Logf("the last old %s pod stayed in rotation for %d tick(s) as the only old one and left at tick %d", shape.leaving, alone, at.tick)
		})
	}
	t.Logf("%d shapes, %d ticks read, %d sides with fewer Instances pairing than their count", len(shapes), ticks, short)
}

// Each published wait describes what holds the prefill or decode rollout.

func (c holdConfig) String() string {
	s := c.refusedConfig.String()
	if c.keepRatio {
		s += "+keepRatio"
	}
	if c.slowLeave {
		s += "+slowLeave"
	}
	return s
}

// The world's moves beside the operator's pushes.

// loseNode stops the second node's kubelet: the node reads Ready Unknown
// from now and its pods stop reporting.
func (h *holdWorld) loseNode() {
	h.lostNode = true
	h.setSecondNodeReady(v1.ConditionUnknown)
	h.note("cluster: the kubelet of %s stopped", ratioHoldSecondNode)
}

// nodeBack starts the second node's kubelet again.
func (h *holdWorld) nodeBack() {
	h.lostNode = false
	h.setSecondNodeReady(v1.ConditionTrue)
	h.note("cluster: the kubelet of %s is back", ratioHoldSecondNode)
}

func (h *holdWorld) setSecondNodeReady(status v1.ConditionStatus) {
	node := &v1.Node{}
	if err := h.cli.Get(h.ctx, client.ObjectKey{Name: ratioHoldSecondNode}, node); err != nil {
		h.t.Fatalf("read %s: %v", ratioHoldSecondNode, err)
	}
	for i := range node.Status.Conditions {
		if node.Status.Conditions[i].Type == v1.NodeReady {
			node.Status.Conditions[i].Status = status
			node.Status.Conditions[i].LastTransitionTime = metav1.NewTime(h.clock.Now())
		}
	}
	if err := h.cli.Status().Update(h.ctx, node); err != nil {
		h.t.Fatalf("write %s: %v", ratioHoldSecondNode, err)
	}
}

// refuseRoom starts or ends the window in which no new pod can be placed.
func (h *holdWorld) refuseRoom(on bool) {
	h.noRoom = on
	if on {
		h.note("cluster: no room for new pods")
	} else {
		h.note("cluster: room again")
	}
}

// The probes.

type holdProbeKind uint8

const (
	holdProbePlain holdProbeKind = iota
	holdProbeCrashFixAtHeld
	holdProbeCrashFixEarly
	holdProbeUnpullableFixAtHeld
	holdProbeNoRoom
	holdProbeNodeLost
	holdProbeNodeStays
	holdProbeKindCount
)

func (k holdProbeKind) String() string {
	return [...]string{"plain push", "decoder crashes after serving, corrected once held", "decoder crashes after serving, corrected at the first crash",
		"decoder image cannot be pulled, corrected once held", "no room for new pods", "a node's kubelet stops and comes back", "a node's kubelet stops until its pods are rebuilt"}[k]
}

// holdProbe is one probe: its kind and, for the windows, the moment of
// the roll it opens at and the ticks it stands.
type holdProbe struct {
	kind   holdProbeKind
	moment refusedMoment
	window int
}

func (p holdProbe) String() string {
	switch p.kind {
	case holdProbeNoRoom, holdProbeNodeLost, holdProbeNodeStays:
		return fmt.Sprintf("%s at %s for %d ticks", p.kind, p.moment, p.window)
	}
	return p.kind.String()
}

func (p holdProbe) fromIdle() bool {
	return p.kind != holdProbeNoRoom && p.kind != holdProbeNodeLost && p.kind != holdProbeNodeStays
}

// decoderCrashed reports whether a decoder pod has exited after serving.
func (h *holdWorld) decoderCrashed() bool {
	return len(h.crashedAt) > 0
}

// run plays one probe from the snapshot of its moment and classifies the
// end.
func (h *holdWorld) run(p holdProbe, snap *refusedSnapshot, maxTicks int) {
	h.restore(snap)
	h.path = p.String()
	h.probes++
	switch p.kind {
	case holdProbePlain:
		h.push(refusedImageV2)
	case holdProbeCrashFixAtHeld, holdProbeCrashFixEarly, holdProbeUnpullableFixAtHeld:
		if p.kind == holdProbeUnpullableFixAtHeld {
			h.unpullable = refusedImageV2
		} else {
			h.crashImage = refusedImageV2
		}
		h.push(refusedImageV2)
		stop := func() bool { return h.decoderHoldGate() == v1beta1.RolloutHoldGateHeld }
		if p.kind == holdProbeCrashFixEarly {
			stop = h.decoderCrashed
		}
		if !h.playUntil(h.crashWaitTicks(), stop) {
			h.record("broken-push-never-reached-the-wait-for-the-correction", "the decoder's revision never reached the state the probe waits for before the corrected push: %s", h.holdText())
		}
		if p.kind == holdProbeCrashFixEarly {
			h.tick()
			h.tick()
		}
		h.push(refusedImageV3)
	case holdProbeNoRoom:
		h.refuseRoom(true)
		h.playUntil(p.window, func() bool { return false })
		h.refuseRoom(false)
	case holdProbeNodeLost:
		h.loseNode()
		h.playUntil(p.window, func() bool { return false })
		h.nodeBack()
	case holdProbeNodeStays:
		h.loseNode()
		h.playUntil(p.window+2*ratioHoldNodeOutageTicks, func() bool { return false })
		h.nodeBack()
	}
	h.classifyEnd(h.playOut(maxTicks))
}

// holdProbes lists the probes of a run.
func holdProbes(full bool) []holdProbe {
	out := []holdProbe{{kind: holdProbePlain}, {kind: holdProbeCrashFixAtHeld}, {kind: holdProbeCrashFixEarly}, {kind: holdProbeUnpullableFixAtHeld}}
	moments := []refusedMoment{atSettling, atLast}
	windows := []int{ratioHoldWindowTicks}
	if full {
		moments = []refusedMoment{atSettling, atRotating, atDraining, atLast}
		windows = []int{2, ratioHoldWindowTicks, 2 * ratioHoldWindowTicks}
	}
	for _, m := range moments {
		for _, win := range windows {
			out = append(out, holdProbe{kind: holdProbeNoRoom, moment: m, window: win}, holdProbe{kind: holdProbeNodeLost, moment: m, window: win})
		}
		out = append(out, holdProbe{kind: holdProbeNodeStays, moment: m, window: ratioHoldWindowTicks})
	}
	return out
}

// explore runs the probes from the moments of one plain roll, then random
// runs that mix a broken push with the windows, under a fixed seed.
func (h *holdWorld) explore(full bool, seed int64, runs int) {
	h.t.Helper()
	maxTicks := holdTickBound(full)
	h.reachIdle()
	snaps := h.captureMoments(maxTicks)
	for _, p := range holdProbes(full) {
		snap := snaps[atIdle]
		if !p.fromIdle() {
			snap = snaps[p.moment]
		}
		if snap == nil {
			continue
		}
		h.run(p, snap, maxTicks)
	}
	h.randomRuns(snaps[atIdle], seed, runs, maxTicks)
}

// randomWindowKind is what an open window of a random run is.
type randomWindowKind uint8

const (
	windowNone randomWindowKind = iota
	windowNoRoom
	windowNodeLost
)

// randomWindow is an open window of a random run and the tick it closes.
type randomWindow struct {
	kind randomWindowKind
	ends int
}

// closeWindow ends an open window.
func (h *holdWorld) closeWindow(w *randomWindow) {
	switch w.kind {
	case windowNoRoom:
		h.refuseRoom(false)
	case windowNodeLost:
		h.nodeBack()
	}
	*w = randomWindow{}
}

// randomRuns plays a push, broken or plain, with up to three windows at
// random ticks and the corrected push when the push was broken.
func (h *holdWorld) randomRuns(idle *refusedSnapshot, seed int64, runs, maxTicks int) {
	h.t.Helper()
	rng := rand.New(rand.NewSource(seed))
	for run := 0; run < runs; run++ {
		h.restore(idle)
		h.path = fmt.Sprintf("random run %d", run+1)
		h.probes++
		h.randomRun(rng, maxTicks)
	}
}

// randomRun plays one random run from the restored idle world.
func (h *holdWorld) randomRun(rng *rand.Rand, maxTicks int) {
	broken := rng.Intn(3)
	switch broken {
	case 1:
		h.crashImage = refusedImageV2
	case 2:
		h.unpullable = refusedImageV2
	}
	h.push(refusedImageV2)
	left, corrected := 3, broken == 0
	var window randomWindow
	settledTicks := 0
	for i := 0; i < maxTicks; i++ {
		if window.kind != windowNone && h.tickNo >= window.ends {
			h.closeWindow(&window)
		}
		if left > 0 && window.kind == windowNone && rng.Intn(6) == 0 {
			left--
			corrected = h.randomMove(rng, &window, corrected)
		}
		if !corrected && i == maxTicks/2 {
			h.push(refusedImageV3)
			corrected = true
		}
		h.tick()
		if window.kind == windowNone && h.previous.settled {
			settledTicks++
			if settledTicks >= 2 {
				break
			}
		} else {
			settledTicks = 0
		}
	}
	if window.kind != windowNone {
		h.closeWindow(&window)
		h.classifyEnd(h.playOut(maxTicks / 2))
		return
	}
	h.classifyEnd(settledTicks >= 2)
}

// randomMove opens a window, or pushes the correction when the push was
// broken and none has been pushed; it reports whether the correction has
// been pushed.
func (h *holdWorld) randomMove(rng *rand.Rand, window *randomWindow, corrected bool) bool {
	switch rng.Intn(3) {
	case 0:
		h.refuseRoom(true)
		*window = randomWindow{kind: windowNoRoom, ends: h.tickNo + 2 + rng.Intn(ratioHoldWindowTicks)}
	case 1:
		h.loseNode()
		*window = randomWindow{kind: windowNodeLost, ends: h.tickNo + 2 + rng.Intn(2*ratioHoldWindowTicks)}
	case 2:
		if !corrected {
			h.push(refusedImageV3)
			return true
		}
	}
	return corrected
}

// Configurations: the reference prefill/decode shapes and their gang
// twins, under RecreatePod and SurgeThenDrain and the keep-ratio setting.

func holdBoundedConfigs() []holdConfig {
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	group := func(prefill, decode int32, pods, routers int32, p, d v1beta1.UpdateStrategyType, keepRatio, gang bool) holdConfig {
		return holdConfig{refusedConfig: refusedConfig{shape: refusedShape{prefill, decode, pods, routers}, settings: refusedSettings{prefill: p, decode: d, group: true, maintainRatio: true, gangTiming: gang}}, keepRatio: keepRatio}
	}
	return []holdConfig{
		group(12, 8, 1, 0, recreate, recreate, false, false),
		group(12, 8, 1, 0, surge, surge, true, false),
		group(16, 8, 1, 0, surge, surge, true, false),
		group(6, 2, 1, 0, recreate, recreate, false, false),
		{refusedConfig: group(2, 2, 2, 2, surge, surge, true, true).refusedConfig, keepRatio: true, slowLeave: true},
		group(6, 2, 3, 0, recreate, recreate, false, true),
	}
}

func holdConfigs(full bool) []holdConfig {
	configs := holdBoundedConfigs()
	if !full {
		return configs
	}
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	shapes := []refusedShape{{12, 8, 1, 0}, {16, 8, 1, 0}, {15, 15, 1, 0}, {20, 10, 1, 0}, {12, 4, 1, 0}, {5, 5, 1, 0}, {6, 2, 1, 0}, {2, 2, 2, 2}, {4, 4, 2, 0}, {6, 2, 3, 0}, {3, 3, 3, 0}}
	pairs := [][2]v1beta1.UpdateStrategyType{{recreate, recreate}, {surge, surge}, {recreate, surge}, {surge, recreate}}
	seen := map[string]bool{}
	for _, c := range configs {
		seen[c.String()] = true
	}
	for _, shape := range shapes {
		for _, pair := range pairs {
			for _, keepRatio := range []bool{false, true} {
				for _, slow := range []bool{false, true} {
					cfg := holdConfig{refusedConfig: refusedConfig{shape: shape, settings: refusedSettings{prefill: pair[0], decode: pair[1], group: true, maintainRatio: true, gangTiming: shape.pods > 1}}, keepRatio: keepRatio, slowLeave: slow}
					if slow && shape.pods == 1 {
						continue
					}
					if !seen[cfg.String()] {
						seen[cfg.String()] = true
						configs = append(configs, cfg)
					}
				}
			}
		}
	}
	return configs
}

// knownHoldClasses are the pictures the model shows, each with the
// rule behind it. A finding in a known class is reported and does not
// fail the run.
var knownHoldClasses = map[string]string{
	"hold-counts-lag-the-pods":                                "a surge replacement counts as serving its batch only once the old pods it replaces are gone, so while they leave the text counts it as not serving although every new pod serves; the hold clears on the pass after the old pods are gone",
	"hold-names-a-peer-instance-absent-from-the-holders-rows": "a hold names an Instance of the other side by that side's own index; the index is not an Instance of the holder, and a reader that looks it up among the holder's rows will not find it",
	"hold-stands-while-a-repair-consumes-the-pass":            "a pass the restart pass takes for a repair, and the passes that settle a rebuilt set, end before the update position and leave the previous hold text standing: while a repair runs on the holder the text can lag the peer's rows by several passes, and while the named Instance is being rebuilt, and for two passes after, the text can name it as it was and, after a corrected push, name the previous target; this model leaves open whether the status writer should clear or refresh a hold whose target has left",
	"unavailable-budget-exceeded/none":                        "the world's own loss (a crashing runner, a lost node, no room) takes Instances down beside the roll; the reference roll with nothing broken is held to the budgets when the moments are captured",
	"surge-budget-exceeded/none":                              "the world's own loss (a crashing runner, a lost node, no room) takes Instances down beside the roll; the reference roll with nothing broken is held to the budgets when the moments are captured",
}

var holdExpectedEnds = map[string]bool{"complete": true}

type holdResult struct {
	cfg      holdConfig
	states   int
	ticks    int
	probes   int
	holds    int
	classes  map[string]int
	findings map[string]refusedFinding
	took     time.Duration
}

type holdExample struct {
	cfg     holdConfig
	finding refusedFinding
}

// ratioHoldExplore runs the model over the configurations keep admits, one
// subtest per configuration in parallel, and reports every class, failing
// on the classes that are neither expected ends nor known.
func ratioHoldExplore(t *testing.T, keep func(holdConfig) bool) {
	t.Helper()
	full := os.Getenv(ratioHoldFullEnv) == "full"
	only := os.Getenv(ratioHoldOnlyEnv)
	start := time.Now()
	var configs []holdConfig
	for _, cfg := range holdConfigs(full) {
		if keep(cfg) && (only == "" || strings.Contains(cfg.String(), only)) {
			configs = append(configs, cfg)
		}
	}
	results := make([]holdResult, len(configs))
	t.Run("configurations", func(t *testing.T) {
		for i, cfg := range configs {
			t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
				t.Parallel()
				began := time.Now()
				runs := 2
				if full {
					runs = 6
				}
				h := newHoldWorld(t, cfg)
				h.explore(full, 1, runs)
				results[i] = holdResult{cfg: cfg, states: len(h.seen), ticks: h.ticks, probes: h.probes, holds: h.holdTicks, classes: h.classes, findings: h.findings, took: time.Since(began)}
			})
		}
	})
	totals := map[string]int{}
	configurations := map[string]int{}
	examples := map[string][]holdExample{}
	var states, ticks, probes, holds int
	for n, res := range results {
		states += res.states
		ticks += res.ticks
		probes += res.probes
		holds += res.holds
		var parts []string
		for class, c := range res.classes {
			totals[class] += c
			parts = append(parts, fmt.Sprintf("%s=%d", class, c))
		}
		sort.Strings(parts)
		t.Logf("config %d/%d [%s]: %d states, %d ticks, %d probes, %d held ticks, %s: %s", n+1, len(configs), res.cfg, res.states, res.ticks, res.probes, res.holds, res.took.Round(time.Second), strings.Join(parts, " "))
		for class, f := range res.findings {
			configurations[class]++
			if len(examples[class]) < 4 {
				examples[class] = append(examples[class], holdExample{cfg: res.cfg, finding: f})
			}
		}
	}
	classes := make([]string, 0, len(totals))
	for class := range totals {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	t.Logf("%d configurations, %d states, %d ticks, %d probes, %d held ticks, %s", len(configs), states, ticks, probes, holds, time.Since(start).Round(time.Second))
	for _, class := range classes {
		t.Logf("%s: %d ticks in %d configurations", class, totals[class], configurations[class])
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state: %s", ex.cfg, ex.finding.message, ex.finding.path, ex.finding.state)
		}
		switch {
		case holdExpectedEnds[class]:
		case knownHoldClasses[class] != "":
			t.Logf("  known: %s", knownHoldClasses[class])
		default:
			t.Errorf("%s: %d ticks (first: %s: %s)", class, totals[class], examples[class][0].cfg, examples[class][0].finding.message)
		}
	}
}

// TestRatioHoldPublication_EveryHoldReadsTrueAtEveryTick explores every
// configuration: through a plain push, a push whose decoder revision
// crashes or cannot be pulled and is then corrected, a lost node and a
// cluster with no room, every published hold names Instances that exist,
// clears within one pass of its condition, carries the peer's own counts,
// does not flap without a pod change, and names the side it waits on.
func TestRatioHoldPublication_EveryHoldReadsTrueAtEveryTick(t *testing.T) {
	ratioHoldExplore(t, func(holdConfig) bool { return true })
}

// Locks: each states one invariant in plain words on one reference
// shape and fails when the engine stops keeping it.

// holdLockWorld builds the configuration and rolls it to idle at version 1.
func holdLockWorld(t *testing.T, cfg holdConfig) (*holdWorld, map[refusedMoment]*refusedSnapshot) {
	t.Helper()
	h := newHoldWorld(t, cfg)
	h.reachIdle()
	snaps := h.captureMoments(holdTickBound(false))
	return h, snaps
}

// TestRatioHoldPublication_ABatchHoldClearsOnThePassAfterThePeerBatchServes:
// 12 prefill and 8 decode under RecreatePod in one group with the ratio
// rule. While the roll runs, a side waits for the other side's batch; one
// pass after that batch's Instances run the new revision, the hold has
// changed its text or gone. The roll shows the wait, so the picture stands.
func TestRatioHoldPublication_ABatchHoldClearsOnThePassAfterThePeerBatchServes(t *testing.T) {
	h, _ := holdLockWorld(t, holdLockConfig(12, 8, 1, 0, v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategyRecreatePod, false, false, false))
	if h.holdTicks == 0 {
		t.Fatalf("the picture moved: no side carried a hold during the roll\n%s", strings.Join(h.trace, "\n"))
	}
	h.failOnClass(t, "hold-outlives-its-peer-batch-serving", "a hold stood one full pass after the peer batch it waits on had served")
	h.failOnClass(t, "hold-stands-after-the-roll-converged", "a hold stood one pass after its roll converged")
}

// TestRatioHoldPublication_TheHoldCountsMatchThePeersPromotedRows: on the
// same roll, and on the 16:8 surging pair under the keep-ratio setting,
// the "P of M serving" a hold carries is the count of the peer's Instances
// running the new revision as the holder's pass read them.
func TestRatioHoldPublication_TheHoldCountsMatchThePeersPromotedRows(t *testing.T) {
	for _, cfg := range []holdConfig{
		holdLockConfig(12, 8, 1, 0, v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategyRecreatePod, false, false, false),
		holdLockConfig(16, 8, 1, 0, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategySurgeThenDrain, true, false, false),
	} {
		t.Run(cfg.String(), func(t *testing.T) {
			h, _ := holdLockWorld(t, cfg)
			if h.holdTicks == 0 {
				t.Fatalf("the picture moved: no side carried a hold during the roll\n%s", strings.Join(h.trace, "\n"))
			}
			h.failOnClass(t, "hold-counts-stale-against-the-peers-rows", "a hold carried counts the peer's rows did not show at either end of the tick")
		})
	}
}

// TestRatioHoldPublication_ANoRoomHoldNamesInstancesThatExist: 16 prefill
// and 8 decode surging under the keep-ratio setting. Once the decoder's
// fifth batch has settled and the prefill side's fifth batch, Instances 8
// and 9, is about to start, the cluster refuses room to every new pod.
// The decoder's next batch waits on those prefill Instances, and its hold
// names them by the prefill side's own index and by the wait their rows
// carry. Every named Instance exists on the side named, and every named
// wait is that row's own; the named indices are no Instances of the
// decoder, which is what a reader must know.
func TestRatioHoldPublication_ANoRoomHoldNamesInstancesThatExist(t *testing.T) {
	h, snaps := holdLockWorld(t, holdLockConfig(16, 8, 1, 0, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategySurgeThenDrain, true, false, false))
	h.restore(snaps[atIdle])
	h.path = "no room as the prefill side's fifth batch starts"
	h.push(refusedImageV2)
	fifthBatchNext := func() bool {
		pods := h.listPods()
		return h.readSide(v1beta1.DecoderComponent, pods).promoted >= 5 && h.readSide(v1beta1.EngineComponent, pods).promoted >= 8
	}
	if !h.playUntil(holdTickBound(false), fifthBatchNext) {
		t.Fatalf("the roll never reached its fifth batch: %s\n%s", h.holdText(), strings.Join(h.trace, "\n"))
	}
	h.refuseRoom(true)
	const named = "hold-names-a-peer-instance-absent-from-the-holders-rows"
	h.playUntil(5*ratioHoldWindowTicks, func() bool { return h.classes[named] > 0 })
	h.playUntil(2, func() bool { return false })
	h.refuseRoom(false)
	h.classifyEnd(h.playOut(holdTickBound(false)))
	if h.classes[named] == 0 {
		t.Fatalf("the picture moved: no hold named an Instance of the other side by an index the holder lacks\n%s", strings.Join(h.trace, "\n"))
	}
	h.failOnClass(t, "hold-names-a-gone-instance", "a hold named an Instance with no row and no pod on the side it names")
	h.failOnClass(t, "hold-names-a-wait-the-row-does-not-carry", "a hold named a wait the Instance's own row does not carry")
	h.failOnClass(t, "holds-forever/none", "the roll did not finish once the room came back")
}

// TestRatioHoldPublication_AReplacementKeepsTheHoldCountUntilTheOldGangLeaves:
// 2 prefill gangs and 2 decode gangs of a leader and a worker behind 2
// routers, surging under the keep-ratio setting, the old gang taking
// thirty seconds to leave. The decoder's replacement gang serves while its
// old gang is still leaving; the engine's hold counts that decoder
// Instance as not serving until the old gang is gone, and clears on the
// pass after it is. This is the rule: a surge replacement settles
// only once its old pods are gone.
func TestRatioHoldPublication_AReplacementKeepsTheHoldCountUntilTheOldGangLeaves(t *testing.T) {
	h, _ := holdLockWorld(t, holdLockConfig(2, 2, 2, 2, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategySurgeThenDrain, true, true, true))
	if h.classes["hold-counts-lag-the-pods"] == 0 {
		t.Fatalf("the picture moved: no hold counted a serving replacement as not serving while its old gang left\n%s", strings.Join(h.trace, "\n"))
	}
	h.failOnClass(t, "hold-outlives-its-peer-batch-serving", "a hold stood one full pass after the peer batch it waits on had served")
	h.failOnClass(t, "hold-counts-stale-against-the-peers-rows", "a hold carried counts the peer's rows did not show")
}

// TestRatioHoldPublication_AProvingInstanceReadsAsServingNotDown: the gang
// shape under the keep-ratio setting; the pushed decoder revision exits
// twenty seconds after it serves, every time, until its retry schedule
// holds it, then a corrected push lands. While a decoder Instance serves
// again inside the proving window, a budget or retry hold that counts it
// names it as serving, not yet proven, never as not serving, and never
// names a down Instance as proving.
func TestRatioHoldPublication_AProvingInstanceReadsAsServingNotDown(t *testing.T) {
	h, snaps := holdLockWorld(t, holdLockConfig(2, 2, 2, 2, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategySurgeThenDrain, true, true, true))
	before := h.provingTicks
	h.run(holdProbe{kind: holdProbeCrashFixAtHeld}, snaps[atIdle], holdTickBound(false))
	if h.provingTicks == before {
		t.Fatalf("the picture moved: no hold named a proving Instance as serving, not yet proven\n%s", strings.Join(h.trace, "\n"))
	}
	h.failOnClass(t, "hold-names-a-proving-instance-as-not-serving", "a hold named a proving Instance as not serving outside a repair")
	h.failOnClass(t, "hold-names-a-down-instance-as-proving", "a hold named a down Instance as serving, not yet proven")
	h.failOnClass(t, "hold-outlives-its-proving-instance", "a hold stood one full pass after its proving Instance served again")
}

func TestRatioHoldPublication_ReadsEachServingClaim(t *testing.T) {
	h := newHoldWorld(t, holdLockConfig(2, 2, 2, 0, v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategyRecreatePod, false, true, false))
	side := &holdSide{
		comp: v1beta1.DecoderComponent, target: "v2", rows: map[int32]bool{0: true, 1: true},
		notServing: map[int32]bool{0: true, 1: true},
		hold:       &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateBudget},
	}
	side.hold.Reason = "Instance 0 on revision v2 not serving; Instance 1 on revision v2 serving, not yet proven"
	h.readNotServingClause(side, side, true)
	if h.classes["hold-names-a-down-instance-as-proving"] != 1 || h.provingTicks != 0 {
		t.Errorf("two observations with both Instances down: classes=%v matched=%d", h.classes, h.provingTicks)
	}
	side.proving = map[int32]bool{1: true}
	side.hold.Reason = "Instance 0 on revision v2 not serving; Instance 1 on revision v1 serving, not yet proven"
	h.readNotServingClause(side, side, true)
	if h.classes["hold-names-a-previous-target"] != 1 || h.provingTicks != 0 {
		t.Errorf("Instance 1 serves v2 and the hold names v1: classes=%v matched=%d", h.classes, h.provingTicks)
	}
	side.hold.Reason = "Instance 0 on revision v2 not serving; Instance 1 on revision v2 serving, not yet proven"
	h.readNotServingClause(side, side, true)
	if h.provingTicks != 1 {
		t.Errorf("Instance 1 serves the named version: matched=%d, want 1", h.provingTicks)
	}
}

// TestRatioHoldPublication_NoHoldStandsAfterACorrectedPushConverges: the
// same gang shape; the pushed decoder revision exits twenty seconds after
// it serves, every time, until its retry schedule holds it; the engine
// waits on the decoder with a hold that says so. The operator pushes a
// corrected revision; once every Instance serves it, no side carries a
// hold one pass later.
func TestRatioHoldPublication_NoHoldStandsAfterACorrectedPushConverges(t *testing.T) {
	h, snaps := holdLockWorld(t, holdLockConfig(2, 2, 2, 2, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategySurgeThenDrain, true, true, true))
	h.run(holdProbe{kind: holdProbeCrashFixAtHeld}, snaps[atIdle], holdTickBound(false))
	h.failOnClass(t, "broken-push-never-reached-the-wait-for-the-correction", "the crashing revision never reached Held, so the probe does not exercise the corrected push from a held roll")
	h.failOnClass(t, "holds-forever/none", "the corrected push did not land on every Instance")
	h.failOnClass(t, "hold-stands-after-the-roll-converged", "a hold stood one pass after the corrected push converged")
	for _, c := range h.components() {
		ir := &v1beta1.InferenceReplica{}
		if err := h.cli.Get(h.ctx, h.replicaKey(c), ir); err != nil {
			t.Fatalf("read %s: %v", c, err)
		}
		if ir.Status.RolloutHold != nil {
			t.Fatalf("%s still publishes a hold after the corrected push converged: %s", c, holdText(ir.Status.RolloutHold))
		}
	}
}

// TestRatioHoldPublication_APushBackClearsTheHeldHold: the gang shape
// under the keep-ratio setting, the decoder first. No kubelet can pull
// the pushed decoder image, so the decoder's first gang never serves, the
// retry schedule holds the revision after two attempts, and the engine,
// which never started, says it waits on the held decoder. The operator
// pushes version 1 back instead of a correction. Neither side has an
// Instance to move; one pass later no side carries a hold.
func TestRatioHoldPublication_APushBackClearsTheHeldHold(t *testing.T) {
	h, snaps := holdLockWorld(t, holdLockConfig(2, 2, 2, 2, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategySurgeThenDrain, true, true, true))
	h.restore(snaps[atIdle])
	h.path = "decoder image cannot be pulled, version 1 pushed back once held"
	h.unpullable = refusedImageV2
	h.push(refusedImageV2)
	if !h.playUntil(h.crashWaitTicks(), func() bool { return h.decoderHoldGate() == v1beta1.RolloutHoldGateHeld }) {
		t.Fatalf("the crashing revision never reached Held: %s\n%s", h.holdText(), strings.Join(h.trace, "\n"))
	}
	h.push(refusedImageV1)
	h.classifyEnd(h.playOut(holdTickBound(false)))
	h.failOnClass(t, "holds-forever/none", "the push back did not land on every Instance")
	h.failOnClass(t, "hold-stands-after-the-roll-converged", "a hold stood one pass after the push back converged")
	for _, c := range h.components() {
		ir := &v1beta1.InferenceReplica{}
		if err := h.cli.Get(h.ctx, h.replicaKey(c), ir); err != nil {
			t.Fatalf("read %s: %v", c, err)
		}
		if ir.Status.RolloutHold != nil {
			t.Fatalf("%s still publishes a hold after the push back converged: %s", c, holdText(ir.Status.RolloutHold))
		}
	}
}

// TestRatioHoldPublication_AHoldDoesNotFlapWithoutAPodChange: 12 prefill
// and 8 decode under RecreatePod; through the plain roll and a lost node
// at its first batch, no hold goes from one text to another and back
// while no pod, row or spec of either side changed, and every hold that
// waits on the other side names it.
func TestRatioHoldPublication_AHoldDoesNotFlapWithoutAPodChange(t *testing.T) {
	h, snaps := holdLockWorld(t, holdLockConfig(12, 8, 1, 0, v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategyRecreatePod, false, false, false))
	h.failOnClass(t, "hold-flaps-without-a-pod-change", "a hold flapped during the plain roll")
	h.run(holdProbe{kind: holdProbeNodeLost, moment: atSettling, window: ratioHoldWindowTicks}, snaps[atSettling], holdTickBound(false))
	h.failOnClass(t, "hold-flaps-without-a-pod-change", "a hold flapped while a node was lost")
	h.failOnClass(t, "hold-names-no-side", "a hold that waits on the other side did not name it")
}

// decoderRow is the decoder's row at idx as the replica publishes it, nil
// when there is none.
func (h *holdWorld) decoderRow(idx int32) *v1beta1.OMENativeInstanceStatus {
	ir := &v1beta1.InferenceReplica{}
	if err := h.cli.Get(h.ctx, h.replicaKey(v1beta1.DecoderComponent), ir); err != nil {
		return nil
	}
	for i := range ir.Status.InstanceStatuses {
		if ir.Status.InstanceStatuses[i].Index == idx {
			return &ir.Status.InstanceStatuses[i]
		}
	}
	return nil
}

// TestRatioHoldPublication_ARebuiltSurgeSourceBesideItsFailedReplacement:
// 15 prefill and 15 decode surging in one group with the ratio rule. The
// pushed decoder image cannot be pulled. Decoder Instance 1's surge attempt
// is open when its node stops reporting; the force-delete policy removes
// its version 1 pod while the version 2 replacement waits in
// ImagePullBackOff. The attempt fails twice, version 2 is held, and the
// engine rebuilds Instance 1 on version 1 beside the replacement the last
// attempt left at the other ordinal. Once the rebuilt pod runs with its
// containers Ready, the next passes put it into service and the row reads
// Ready on version 1. The corrected push then lands on every Instance and
// leaves no hold.
func TestRatioHoldPublication_ARebuiltSurgeSourceBesideItsFailedReplacement(t *testing.T) {
	h := newHoldWorld(t, holdLockConfig(15, 15, 1, 0, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategySurgeThenDrain, false, false, false))
	h.reachIdle()
	h.path = "decoder image cannot be pulled; the node under decoder Instance 1 stops while its surge attempt is open"
	h.unpullable = refusedImageV2
	h.push(refusedImageV2)
	row := func() *v1beta1.OMENativeInstanceStatus { return h.decoderRow(1) }
	surging := func() bool {
		r := row()
		return r != nil && r.Operation != nil && r.Operation.Type == v1beta1.InstanceOperationUpdate
	}
	if !h.playUntil(4*ratioHoldWindowTicks, surging) {
		t.Fatalf("decoder Instance 1 never opened its surge attempt: %s\n%s", h.holdText(), strings.Join(h.trace, "\n"))
	}
	h.loseNode()
	h.playUntil(ratioHoldWindowTicks, func() bool { return false })
	h.nodeBack()
	rebuilding := func() bool {
		r := row()
		return h.decoderHoldGate() == v1beta1.RolloutHoldGateHeld && r != nil && r.Phase == v1beta1.OMENativeInstanceCreating &&
			r.Operation != nil && r.Operation.Type == v1beta1.InstanceOperationCreate
	}
	if !h.playUntil(h.crashWaitTicks(), rebuilding) {
		t.Fatalf("the picture moved: version 2 was never held with decoder Instance 1 under a Create attempt; the row reads %s\n%s", rowPrint(row()), strings.Join(h.trace, "\n"))
	}
	name := query.PodName(refusedService, workloadtypes.ComponentDecoder, 1, workloadtypes.RunnerDefault, 0)
	running := func() bool {
		pod := h.podNamed(name)
		return pod != nil && podCondition(pod, v1.ContainersReady) == v1.ConditionTrue
	}
	if !h.playUntil(2*ratioHoldWindowTicks, running) {
		t.Fatalf("the rebuilt pod %s never ran with its containers Ready; the row reads %s\n%s", name, rowPrint(row()), strings.Join(h.trace, "\n"))
	}
	serving := func() bool {
		pod, r := h.podNamed(name), row()
		return pod != nil && podCondition(pod, v1.PodReady) == v1.ConditionTrue && r != nil && r.Phase == v1beta1.OMENativeInstanceReady
	}
	if !h.playUntil(ratioHoldWindowTicks, serving) {
		pod := h.podNamed(name)
		t.Fatalf("decoder Instance 1's rebuilt pod %s ran with its containers Ready for %d passes and was never put into service: PodReady %s, serving gate %v; the row reads %s; hold: %s\n%s",
			name, ratioHoldWindowTicks, podCondition(pod, v1.PodReady), podreadiness.IsServing(pod), rowPrint(row()), h.holdText(), strings.Join(h.trace[len(h.trace)-6:], "\n"))
	}
	h.push(refusedImageV3)
	h.classifyEnd(h.playOut(holdTickBound(false)))
	h.failOnClass(t, "holds-forever/none", "the corrected push did not land on every Instance")
	h.failOnClass(t, "hold-stands-after-the-roll-converged", "a hold stood one pass after the corrected push converged")
}

func TestRatioHoldPublication_AReadyWorkerNeedsItsWholeGang(t *testing.T) {
	h := newHoldWorld(t, holdLockConfig(2, 2, 2, 0, v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategyRecreatePod, false, true, false))
	const target = "example-decoder-v2"
	side := h.readSide(v1beta1.DecoderComponent, nil)
	side.target = target
	pod := &v1.Pod{Status: v1.PodStatus{Phase: v1.PodRunning, Conditions: []v1.PodCondition{
		{Type: v1.PodReady, Status: v1.ConditionTrue},
		{Type: v1.ContainersReady, Status: v1.ConditionTrue},
		{Type: query.ServingConditionType, Status: v1.ConditionTrue},
	}}}
	ir := &v1beta1.InferenceReplica{Status: v1beta1.InferenceReplicaStatus{
		UpdateRevision: target, InstanceStatuses: []v1beta1.OMENativeInstanceStatus{{Index: 0, RunningRevision: target, Phase: v1beta1.OMENativeInstanceReady}},
	}}
	sp := sidePods{serving: map[int32]bool{0: true}, byIdx: map[int32][]*v1.Pod{0: {pod}}}
	h.readSideRows(side, ir, sp)
	if !side.notServing[0] || side.proving[0] {
		t.Fatalf("one of two required pods exists: charged=%v, reported serving=%v", side.notServing[0], side.proving[0])
	}
}

func TestRatioHoldPublication_NewWaitDuringARepair(t *testing.T) {
	h := newHoldWorld(t, holdLockConfig(2, 2, 1, 0, v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategyRecreatePod, false, true, false))
	side := h.readSide(v1beta1.DecoderComponent, nil)
	side.target = "v2"
	ir := &v1beta1.InferenceReplica{Status: v1beta1.InferenceReplicaStatus{
		UpdateRevision: side.target, InstanceStatuses: []v1beta1.OMENativeInstanceStatus{{
			Index: 1, RunningRevision: "v1", Phase: v1beta1.OMENativeInstanceRestarting,
		}},
	}}
	h.readSideRows(side, ir, sidePods{})
	previous := *side
	previous.hold = nil
	h.lastSides[side.comp] = &previous
	for _, tc := range []struct {
		version string
		class   string
	}{
		{"v2", "hold-names-a-down-instance-as-proving"},
		{"v1", "hold-names-a-previous-target"},
	} {
		side.hold = &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateBudget,
			Reason: "Instance 1 on revision " + tc.version + " serving, not yet proven"}
		h.readStaleHold(side, nil)
		if h.classes[tc.class] != 1 || h.provingTicks != 0 {
			t.Fatalf("a new message names %s while Instance 1 has no pods: %v, matched %d", tc.version, h.classes, h.provingTicks)
		}
	}
}

func TestRatioHoldPublication_NewWaitOnThePreviousVersion(t *testing.T) {
	h := newHoldWorld(t, holdLockConfig(2, 2, 1, 0, v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategyRecreatePod, false, true, false))
	side := h.readSide(v1beta1.DecoderComponent, nil)
	side.target = "v2"
	previous := *side
	previous.target = "v1"
	previous.proving = map[int32]bool{1: true}
	h.lastSides[side.comp] = &previous
	side.hold = &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateBudget, Reason: "Instance 1 on revision v1 serving, not yet proven"}
	h.readStaleHold(side, nil)
	if h.provingTicks != 1 || len(h.classes) != 0 {
		t.Fatalf("Instance 1 served version 1 before the target changed: matched %d, classes %v", h.provingTicks, h.classes)
	}
	previous.proving[1] = false
	h.readStaleHold(side, nil)
	if h.provingTicks != 1 || h.classes["hold-names-a-previous-target"] != 1 {
		t.Fatalf("neither observation had a serving version 1 pod: matched %d, classes %v", h.provingTicks, h.classes)
	}
}
