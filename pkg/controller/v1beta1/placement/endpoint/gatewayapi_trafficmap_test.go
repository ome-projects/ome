package endpoint

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func gatewayCollisionRoute(
	namespace,
	name,
	hostname string,
	parent gatewayapiv1.ParentReference,
) *gatewayapiv1.HTTPRoute {
	return &gatewayapiv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: gatewayapiv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayapiv1.CommonRouteSpec{
				ParentRefs: []gatewayapiv1.ParentReference{parent},
			},
			Hostnames: []gatewayapiv1.Hostname{gatewayapiv1.Hostname(hostname)},
		},
	}
}

func gatewayTrafficMapWithJournal(
	owner *v1beta1.InferenceService,
	routeKey types.NamespacedName,
	entries ...v1beta1.TrafficMapEntry,
) *v1beta1.TrafficMap {
	trafficMap := gatewayTrafficMap(owner, entries...)
	trafficMap.UID = types.UID("map-" + owner.Name)
	trafficMap.Generation = 1
	trafficMap.Finalizers = []string{TrafficMapPublisherFinalizer}
	trafficMap.OwnerReferences = []metav1.OwnerReference{
		*metav1.NewControllerRef(owner, v1beta1.SchemeGroupVersion.WithKind("InferenceService")),
	}
	trafficMap.Spec.ObservedISVCGeneration = owner.Generation
	trafficMap.Status.Publisher = &v1beta1.TrafficMapPublisherStatus{
		PublisherName:  GatewayAPITrafficMapPublisherName,
		ClaimedTargets: []string{gatewayAPIHTTPRouteClaim(routeKey)},
	}
	return trafficMap
}

func TestGatewayAPITrafficMapPublisher_Constructed_NamesItselfAndRejectsAnyOption(t *testing.T) {
	p := NewGatewayAPITrafficMapPublisher(nil, nil, baseConfig())

	assert.Equal(t, GatewayAPITrafficMapPublisherName, p.Name())
	assert.Equal(t, "gatewayapi", p.Name())
	assert.True(t, p.Stateful())
	resolved, err := p.ResolveOptions(nil, nil)
	require.NoError(t, err)
	assert.Empty(t, resolved)

	_, err = p.ResolveOptions(nil, map[string]string{"z": "1", "a": "2"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "per-InferenceService options: a, z")
	_, err = p.ResolveOptions(map[string]string{"unused": "value"}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "global options: unused")
}

func TestGatewayAPITrafficMapPreflight_SameHostOnSameGateway_FailsTerminally(t *testing.T) {
	const hostname = "shared.global.example"
	explicitGatewayNamespace := gatewayapiv1.Namespace("ome-system")
	desiredNamespace := gatewayapiv1.Namespace("prod")
	tests := []struct {
		name   string
		config Config
		route  *gatewayapiv1.HTTPRoute
	}{
		{
			name:   "foreign route",
			config: baseConfig(),
			route: gatewayCollisionRoute("foreign", "occupied", hostname, gatewayapiv1.ParentReference{
				Name: "global-gw", Namespace: &explicitGatewayNamespace,
			}),
		},
		{
			name:   "terminating route",
			config: baseConfig(),
			route: gatewayCollisionRoute("foreign", "terminating", hostname, gatewayapiv1.ParentReference{
				Name: "global-gw", Namespace: &explicitGatewayNamespace,
			}),
		},
		{
			name:   "bare existing parent matches explicit configured parent",
			config: baseConfig(),
			route: gatewayCollisionRoute("ome-system", "bare-parent", hostname, gatewayapiv1.ParentReference{
				Name: "global-gw",
			}),
		},
		{
			name: "explicit existing parent matches bare configured parent",
			config: func() Config {
				cfg := baseConfig()
				cfg.GlobalGateway = "global-gw"
				return cfg
			}(),
			route: gatewayCollisionRoute("foreign", "explicit-parent", hostname, gatewayapiv1.ParentReference{
				Name: "global-gw", Namespace: &desiredNamespace,
			}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			owner := testISVC()
			owner.Annotations = map[string]string{GlobalHostAnnotation: hostname}
			if tt.name == "terminating route" {
				now := metav1.Now()
				tt.route.DeletionTimestamp = &now
				tt.route.Finalizers = []string{"test.example/finalizer"}
			}
			c := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithObjects(tt.route))
			publisher := NewGatewayAPITrafficMapPublisher(c, c, tt.config)
			plan, err := publisher.Plan(owner, gatewayTrafficMap(owner), nil)
			require.NoError(t, err)

			err = publisher.Preflight(context.Background(), plan)
			var terminal *terminalPublisherError
			require.ErrorAs(t, err, &terminal)
			assert.ErrorContains(t, terminal.err, "already published")
		})
	}
}

func TestGatewayAPITrafficMapPreflight_OtherHostOrOtherGateway_Passes(t *testing.T) {
	const hostname = "shared.global.example"
	gatewayNamespace := gatewayapiv1.Namespace("ome-system")
	routes := []client.Object{
		gatewayCollisionRoute("foreign", "different-host", "other.global.example", gatewayapiv1.ParentReference{
			Name: "global-gw", Namespace: &gatewayNamespace,
		}),
		gatewayCollisionRoute("foreign", "different-gateway", hostname, gatewayapiv1.ParentReference{
			Name: "other-gw", Namespace: &gatewayNamespace,
		}),
	}
	owner := testISVC()
	owner.Annotations = map[string]string{GlobalHostAnnotation: hostname}
	c := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithObjects(routes...))
	publisher := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	plan, err := publisher.Plan(owner, gatewayTrafficMap(owner), nil)
	require.NoError(t, err)
	require.NoError(t, publisher.Preflight(context.Background(), plan))
}

func TestGatewayAPITrafficMapPreflight_DesiredRouteOwnedByAnother_FailsTerminally(t *testing.T) {
	owner := testISVC()
	foreign := gatewayCollisionRoute("prod", "svc-global", "unrelated.example", gatewayapiv1.ParentReference{
		Name: "other-gateway",
	})
	c := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithObjects(foreign))
	publisher := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	plan, err := publisher.Plan(owner, gatewayTrafficMap(owner), nil)
	require.NoError(t, err)

	err = publisher.Preflight(context.Background(), plan)
	var terminal *terminalPublisherError
	require.ErrorAs(t, err, &terminal)
	assert.ErrorContains(t, terminal.err, "belongs to another source")
}

func TestGatewayAPITrafficMapPreflight_CollisionOnlyInLiveReads_FailsTerminally(t *testing.T) {
	const hostname = "shared.global.example"
	gatewayNamespace := gatewayapiv1.Namespace("ome-system")
	collision := gatewayCollisionRoute("foreign", "occupied", hostname, gatewayapiv1.ParentReference{
		Name: "global-gw", Namespace: &gatewayNamespace,
	})
	live := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithObjects(collision))
	owner := testISVC()
	owner.Annotations = map[string]string{GlobalHostAnnotation: hostname}
	publisher := NewGatewayAPITrafficMapPublisher(fakeclient.Wrap(t, live, blindCache()), live, baseConfig())
	plan, err := publisher.Plan(owner, gatewayTrafficMap(owner), nil)
	require.NoError(t, err)

	err = publisher.Preflight(context.Background(), plan)
	var terminal *terminalPublisherError
	require.ErrorAs(t, err, &terminal)
	assert.ErrorContains(t, terminal.err, "already published")
}

func TestGatewayAPITrafficMapPreflight_PlanRemovesPublication_ReadsNothing(t *testing.T) {
	gets := fakeclient.CountingVerb(fakeclient.Get)
	lists := fakeclient.CountingVerb(fakeclient.List)
	reader := fakeclient.New(t, gets, lists,
		fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errors.New("unexpected get")),
		fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, errors.New("unexpected list")))
	cfg := baseConfig()
	cfg.BackendPort = 0
	owner := testISVC()
	publisher := NewGatewayAPITrafficMapPublisher(nil, reader, cfg)
	plan, err := publisher.Plan(owner, gatewayTrafficMap(owner), nil)
	require.NoError(t, err)

	require.NoError(t, publisher.Preflight(context.Background(), plan))
	assert.Zero(t, gets.Count())
	assert.Zero(t, lists.Count())
}

func TestGatewayAPITrafficMapPreflight_GetOrListFails_FailsRetryably(t *testing.T) {
	tests := []struct {
		name    string
		getErr  error
		listErr error
		want    string
	}{
		{name: "get", getErr: errors.New("get failed"), want: "get failed"},
		{name: "list", listErr: errors.New("list failed"), want: "list failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			live := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install))
			var refusals []fakeclient.Option
			if tt.getErr != nil {
				refusals = append(refusals, fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, tt.getErr))
			}
			if tt.listErr != nil {
				refusals = append(refusals, fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, tt.listErr))
			}
			reader := fakeclient.Wrap(t, live, refusals...)
			owner := testISVC()
			publisher := NewGatewayAPITrafficMapPublisher(live, reader, baseConfig())
			plan, err := publisher.Plan(owner, gatewayTrafficMap(owner), nil)
			require.NoError(t, err)

			err = publisher.Preflight(context.Background(), plan)
			require.ErrorContains(t, err, tt.want)
			var terminal *terminalPublisherError
			assert.False(t, errors.As(err, &terminal))
		})
	}
}

func TestGatewayAPITrafficMap_NewHostTakenByAnotherRoute_KeepsOldRouteAndRejects(t *testing.T) {
	const (
		oldHostname = "h1.global.example"
		newHostname = "h2.global.example"
	)
	cfg := baseConfig()
	owner := testISVC()
	owner.Generation = 1
	owner.Annotations = map[string]string{GlobalHostAnnotation: newHostname}
	renderer := NewGatewayAPITrafficMapPublisher(nil, nil, cfg)
	routeKey := types.NamespacedName{
		Namespace: renderer.publisher.routeNamespace(owner),
		Name:      renderer.publisher.routeName(owner),
	}
	trafficMap := gatewayTrafficMapWithJournal(owner, routeKey,
		gatewayTrafficMapEntry("cluster-a", "new-backend.example", 99),
	)
	trafficMap.Status.Published = true
	trafficMap.Status.ObservedTrafficMapGeneration = trafficMap.Generation
	oldRoute := renderer.publisher.buildHTTPRoute(owner, Target{
		GlobalHost:           oldHostname,
		WeightsAuthoritative: true,
		Clusters: []ServingCluster{{
			Cluster: "cluster-a", BackendHost: "old-backend.example", Weight: 37,
		}},
	})
	gatewayNamespace := gatewayapiv1.Namespace("ome-system")
	occupied := gatewayCollisionRoute("foreign", "occupied-h2", newHostname, gatewayapiv1.ParentReference{
		Name: "global-gw", Namespace: &gatewayNamespace,
	})
	kubeClient := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithStatusSubresource(&v1beta1.TrafficMap{}), fakeclient.WithObjects(owner, trafficMap, oldRoute, occupied))
	publisher := NewGatewayAPITrafficMapPublisher(kubeClient, kubeClient, cfg)
	reconciler := &TrafficMapPublisherReconciler{
		Client: kubeClient, APIReader: kubeClient, Log: logr.Discard(), Publisher: publisher, Active: true,
	}

	_, err := reconcileTrafficMapPublisher(t, reconciler, trafficMap)
	require.NoError(t, err)

	current := getPublisherTrafficMap(t, kubeClient, trafficMap)
	condition := apimeta.FindStatusCondition(current.Status.Conditions, v1beta1.TrafficMapPublished)
	require.NotNil(t, condition)
	assert.Equal(t, metav1.ConditionFalse, condition.Status)
	assert.Equal(t, trafficMapPublisherReasonClaimRejected, condition.Reason)
	require.NotNil(t, current.Status.Publisher)
	assert.Equal(t, []string{gatewayAPIHTTPRouteClaim(routeKey)}, current.Status.Publisher.ClaimedTargets)

	gotRoute := &gatewayapiv1.HTTPRoute{}
	require.NoError(t, kubeClient.Get(context.Background(), routeKey, gotRoute))
	assert.Equal(t, []gatewayapiv1.Hostname{oldHostname}, gotRoute.Spec.Hostnames)
	require.Len(t, gotRoute.Spec.Rules, 1)
	require.Len(t, gotRoute.Spec.Rules[0].BackendRefs, 1)
	assert.Equal(t, int32(37), *gotRoute.Spec.Rules[0].BackendRefs[0].Weight,
		"the old route must not be drained or updated before collision rejection")
	routes := &gatewayapiv1.HTTPRouteList{}
	require.NoError(t, kubeClient.List(context.Background(), routes))
	assert.Len(t, routes.Items, 2, "collision rejection must not create another HTTPRoute")
	assert.True(t, apierrors.IsNotFound(kubeClient.Get(context.Background(), types.NamespacedName{
		Namespace: routeKey.Namespace,
		Name:      renderer.publisher.serviceName(owner, "cluster-a"),
	}, &corev1.Service{})), "collision rejection must not apply backend Services")
}

func TestGatewayAPITrafficMap_TwoSourcesPublishedOneHost_BothReportClaimRejected(t *testing.T) {
	const hostname = "duplicate.global.example"
	cfg := baseConfig()
	renderer := NewGatewayAPITrafficMapPublisher(nil, nil, cfg)
	owners := []*v1beta1.InferenceService{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: "svc-a", Namespace: "prod", UID: "owner-a", Generation: 1,
				Annotations: map[string]string{GlobalHostAnnotation: hostname},
			},
			Spec: v1beta1.InferenceServiceSpec{Placement: &v1beta1.PlacementSpec{
				Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: v1beta1.PlacementModeSingle,
			}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: "svc-b", Namespace: "prod", UID: "owner-b", Generation: 1,
				Annotations: map[string]string{GlobalHostAnnotation: hostname},
			},
			Spec: v1beta1.InferenceServiceSpec{Placement: &v1beta1.PlacementSpec{
				Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: v1beta1.PlacementModeSingle,
			}},
		},
	}
	objects := make([]client.Object, 0, 6)
	maps := make([]*v1beta1.TrafficMap, 0, len(owners))
	for _, owner := range owners {
		routeKey := types.NamespacedName{
			Namespace: renderer.publisher.routeNamespace(owner),
			Name:      renderer.publisher.routeName(owner),
		}
		trafficMap := gatewayTrafficMapWithJournal(owner, routeKey)
		route := renderer.publisher.buildHTTPRoute(owner, Target{
			GlobalHost: hostname, WeightsAuthoritative: true,
		})
		maps = append(maps, trafficMap)
		objects = append(objects, owner, trafficMap, route)
	}
	kubeClient := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithStatusSubresource(&v1beta1.TrafficMap{}), fakeclient.WithObjects(objects...))
	publisher := NewGatewayAPITrafficMapPublisher(kubeClient, kubeClient, cfg)
	reconciler := &TrafficMapPublisherReconciler{
		Client: kubeClient, APIReader: kubeClient, Log: logr.Discard(), Publisher: publisher, Active: true,
	}

	for _, trafficMap := range maps {
		_, err := reconcileTrafficMapPublisher(t, reconciler, trafficMap)
		require.NoError(t, err)
		current := getPublisherTrafficMap(t, kubeClient, trafficMap)
		condition := apimeta.FindStatusCondition(current.Status.Conditions, v1beta1.TrafficMapPublished)
		require.NotNil(t, condition)
		assert.Equal(t, metav1.ConditionFalse, condition.Status)
		assert.Equal(t, trafficMapPublisherReasonClaimRejected, condition.Reason)
		require.NotNil(t, current.Status.Publisher)
		assert.Equal(t, []string{gatewayAPIHTTPRouteClaim(types.NamespacedName{
			Namespace: "prod", Name: trafficMap.Name + resourceSuffix,
		})}, current.Status.Publisher.ClaimedTargets,
			"legacy route-only journals remain valid while both duplicates are diagnosed")
	}
}

func TestGatewayAPITrafficMapPlan_InputsMutatedAfterPlanning_AppliesPlannedWeights(t *testing.T) {
	c := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install))
	cfg := baseConfig()
	p := NewGatewayAPITrafficMapPublisher(c, c, cfg)
	owner := testISVC()
	owner.Annotations = map[string]string{GlobalHostAnnotation: "original.global.example"}
	trafficMap := gatewayTrafficMap(owner,
		gatewayTrafficMapEntry("cluster-b", "b.example:443", 0),
		gatewayTrafficMapEntry("cluster-a", "a.example:443", 7),
	)

	plan, err := p.Plan(owner, trafficMap, map[string]string{})
	require.NoError(t, err)
	assert.Equal(t, []string{"v1:httproute:prod/svc-global"}, plan.Claims())

	owner.Annotations[GlobalHostAnnotation] = "mutated.global.example"
	trafficMap.Spec.Entries[0].Weight = 99
	cfg.Labels["team"] = "mutated"
	claims := plan.Claims()
	claims[0] = "mutated"
	assert.Equal(t, []string{"v1:httproute:prod/svc-global"}, plan.Claims())

	result, err := p.Apply(context.Background(), plan)
	require.NoError(t, err)
	require.NotNil(t, result.GatewayRef)
	assert.Equal(t, gatewayapiv1.GroupVersion.Group, result.GatewayRef.Group)
	assert.Equal(t, gatewayAPIHTTPRouteKind, result.GatewayRef.Kind)
	assert.Equal(t, "prod", result.GatewayRef.Namespace)
	assert.Equal(t, "svc-global", result.GatewayRef.Name)

	route := &gatewayapiv1.HTTPRoute{}
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc-global"}, route))
	assert.Equal(t, []gatewayapiv1.Hostname{"original.global.example"}, route.Spec.Hostnames)
	assert.Equal(t, "platform", route.Labels["team"])
	require.Len(t, route.Spec.Rules, 1)
	require.Len(t, route.Spec.Rules[0].BackendRefs, 2)
	assert.Equal(t, gatewayapiv1.ObjectName(p.publisher.serviceName(owner, "cluster-a")), route.Spec.Rules[0].BackendRefs[0].Name)
	assert.Equal(t, int32(7), *route.Spec.Rules[0].BackendRefs[0].Weight)
	assert.Equal(t, gatewayapiv1.ObjectName(p.publisher.serviceName(owner, "cluster-b")), route.Spec.Rules[0].BackendRefs[1].Name)
	assert.Equal(t, int32(0), *route.Spec.Rules[0].BackendRefs[1].Weight)
}

func TestGatewayAPITrafficMapNames_DottedOrLongSources_StayDistinctDNSLabels(t *testing.T) {
	legacy := NewGatewayAPIPublisher(nil, baseConfig())
	trafficMap := NewGatewayAPITrafficMapPublisher(nil, nil, baseConfig())
	assert.Equal(t, "svc-global", legacy.routeName(testISVC()))
	assert.Equal(t, "svc-global-cluster-a", legacy.serviceName(testISVC(), "cluster-a"))

	dotted := testISVC()
	dotted.Name = "9model.team"
	cluster := "cluster.us"
	backendName := trafficMap.publisher.serviceName(dotted, cluster)
	assert.Empty(t, validation.IsDNS1035Label(backendName))
	assert.LessOrEqual(t, len(backendName+ipv4EndpointSliceSuffix), validation.DNS1035LabelMaxLength)
	assert.Equal(t, backendName, trafficMap.publisher.serviceName(dotted, cluster), "names are deterministic")
	assert.Equal(t, legacy.routeName(dotted), trafficMap.publisher.routeName(dotted),
		"TrafficMap route keys retain the durable legacy naming contract")
	_, err := trafficMap.Plan(dotted, gatewayTrafficMap(dotted,
		gatewayTrafficMapEntry(cluster, "backend.example", 1),
	), nil)
	require.NoError(t, err)
	maximal := testISVC()
	maximal.Name = strings.Repeat("s", 63)
	maximalCluster := strings.Repeat("c", 63)
	maximalBackendName := trafficMap.publisher.serviceName(maximal, maximalCluster)
	assert.Empty(t, validation.IsDNS1035Label(maximalBackendName))
	for _, suffix := range []string{ipv4EndpointSliceSuffix, ipv6EndpointSliceSuffix} {
		derivedName := maximalBackendName + suffix
		assert.Empty(t, validation.IsDNS1123Label(derivedName))
		assert.LessOrEqual(t, len(derivedName), validation.DNS1123LabelMaxLength)
	}
	_, err = trafficMap.Plan(maximal, gatewayTrafficMap(maximal,
		gatewayTrafficMapEntry(maximalCluster, "backend.example", 1),
	), nil)
	require.NoError(t, err)

	numeric := testISVC()
	numeric.Name = "9model"
	letterPrefixed := testISVC()
	letterPrefixed.Name = "a9model"
	assert.Equal(t, legacy.routeName(numeric), trafficMap.publisher.routeName(numeric))
	assert.Equal(t, legacy.routeName(letterPrefixed), trafficMap.publisher.routeName(letterPrefixed))
	assert.Equal(t, trafficMap.publisher.routeName(numeric), trafficMap.publisher.routeName(letterPrefixed),
		"the legacy-compatible route collision remains visible to durable claim ownership")
	assert.NotEqual(t,
		trafficMap.publisher.serviceName(numeric, "cluster-a"),
		trafficMap.publisher.serviceName(letterPrefixed, "cluster-a"),
	)

	first := testISVC()
	first.Name = "model"
	second := testISVC()
	second.Name = "model-global-blue"
	assert.Equal(t,
		legacy.serviceName(first, "blue-global-west"),
		legacy.serviceName(second, "west"),
		"the legacy flattened tuples demonstrate the collision fixture",
	)
	assert.NotEqual(t,
		trafficMap.publisher.serviceName(first, "blue-global-west"),
		trafficMap.publisher.serviceName(second, "west"),
	)
}

func TestGatewayAPITrafficMapApply_LegacyBackendsPresent_PrunesAfterRouteSwitch(t *testing.T) {
	cfg := gatewayBackendConfig()
	owner := testISVC()
	cluster := ServingCluster{Cluster: "cluster-a", BackendHost: "backend.example", Weight: 5}
	target := Target{
		GlobalHost:           "svc.prod.global.example",
		Clusters:             []ServingCluster{cluster},
		WeightsAuthoritative: true,
	}
	addresses := []BackendAddress{{Address: "192.0.2.10", Type: discoveryv1.AddressTypeIPv4}}
	resolver := staticBackendAddressResolver{cluster.Cluster: addresses}

	legacy := NewGatewayAPIPublisher(nil, cfg, WithBackendAddressResolver(resolver))
	legacyServiceName := legacy.serviceName(owner, cluster.Cluster)
	legacyService := legacy.buildExternalNameService(owner, legacyServiceName, cluster)
	legacySlices, err := legacy.buildEndpointSlices(owner, legacyServiceName, cluster, addresses)
	require.NoError(t, err)
	require.Len(t, legacySlices, 1)
	legacyPolicy := legacy.buildBackendTLSPolicy(owner, legacyServiceName, cluster)
	legacyRoute := legacy.buildHTTPRoute(owner, target)

	objects := []client.Object{legacyService, legacySlices[0], legacyPolicy, legacyRoute}
	setGatewayFakeObjectIdentity(objects...)
	kubeClient := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithObjects(objects...))
	publisher := NewGatewayAPITrafficMapPublisher(
		kubeClient,
		kubeClient,
		cfg,
		WithBackendAddressResolver(resolver),
	)
	plan, err := publisher.Plan(owner, gatewayTrafficMap(owner,
		gatewayTrafficMapEntry(cluster.Cluster, cluster.BackendHost, cluster.Weight),
	), nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"v1:httproute:prod/svc-global"}, plan.Claims())
	assert.Equal(t, "svc-global", legacyRoute.Name)

	v2ServiceName := publisher.publisher.serviceName(owner, cluster.Cluster)
	require.NotEqual(t, legacyServiceName, v2ServiceName)
	v2Slices, err := publisher.publisher.buildEndpointSlices(owner, v2ServiceName, cluster, addresses)
	require.NoError(t, err)
	require.Len(t, v2Slices, 1)

	publisher.publisher.client = fakeclient.Wrap(t, kubeClient, routeUpdatesRefused())
	_, err = publisher.Apply(context.Background(), plan)
	require.ErrorContains(t, err, "route update failed")

	routeKey := client.ObjectKeyFromObject(legacyRoute)
	currentRoute := &gatewayapiv1.HTTPRoute{}
	require.NoError(t, kubeClient.Get(context.Background(), routeKey, currentRoute))
	require.Len(t, currentRoute.Spec.Rules[0].BackendRefs, 1)
	assert.Equal(t, gatewayapiv1.ObjectName(legacyServiceName), currentRoute.Spec.Rules[0].BackendRefs[0].Name)
	for _, object := range []client.Object{
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: owner.Namespace, Name: legacyServiceName}},
		&discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Namespace: owner.Namespace, Name: legacySlices[0].Name}},
		&gatewayapiv1.BackendTLSPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: owner.Namespace, Name: legacyPolicy.Name}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: owner.Namespace, Name: v2ServiceName}},
		&discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Namespace: owner.Namespace, Name: v2Slices[0].Name}},
		&gatewayapiv1.BackendTLSPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: owner.Namespace, Name: v2ServiceName}},
	} {
		require.NoError(t, kubeClient.Get(context.Background(), client.ObjectKeyFromObject(object), object),
			"both generations remain until the route switches")
	}

	publisher.publisher.client = kubeClient
	_, err = publisher.Apply(context.Background(), plan)
	require.NoError(t, err)
	require.NoError(t, kubeClient.Get(context.Background(), routeKey, currentRoute))
	require.Len(t, currentRoute.Spec.Rules[0].BackendRefs, 1)
	assert.Equal(t, gatewayapiv1.ObjectName(v2ServiceName), currentRoute.Spec.Rules[0].BackendRefs[0].Name)
	v2Service := &corev1.Service{}
	require.NoError(t, kubeClient.Get(context.Background(), types.NamespacedName{
		Namespace: owner.Namespace,
		Name:      v2ServiceName,
	}, v2Service))
	v2Slice := &discoveryv1.EndpointSlice{}
	require.NoError(t, kubeClient.Get(context.Background(), types.NamespacedName{
		Namespace: owner.Namespace,
		Name:      v2Slices[0].Name,
	}, v2Slice))
	assert.Equal(t, v2ServiceName, v2Slice.Labels[discoveryv1.LabelServiceName])
	v2Policy := &gatewayapiv1.BackendTLSPolicy{}
	require.NoError(t, kubeClient.Get(context.Background(), types.NamespacedName{
		Namespace: owner.Namespace,
		Name:      v2ServiceName,
	}, v2Policy))
	require.Len(t, v2Policy.Spec.TargetRefs, 1)
	assert.Equal(t, gatewayapiv1.ObjectName(v2ServiceName), v2Policy.Spec.TargetRefs[0].Name)
	for _, object := range []client.Object{
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: owner.Namespace, Name: legacyServiceName}},
		&discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Namespace: owner.Namespace, Name: legacySlices[0].Name}},
		&gatewayapiv1.BackendTLSPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: owner.Namespace, Name: legacyPolicy.Name}},
	} {
		assert.True(t, apierrors.IsNotFound(kubeClient.Get(context.Background(), client.ObjectKeyFromObject(object), object)),
			"legacy children are pruned only after the route references v2")
	}
}

func TestGatewayAPITrafficMapApply_EmptyOrAllZeroMap_KeepsTheRouteAsPlanned(t *testing.T) {
	c := gatewayClient(t)
	p := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	owner := testISVC()

	nonEmpty, err := p.Plan(owner, gatewayTrafficMap(owner,
		gatewayTrafficMapEntry("cluster-a", "a.example", 1),
	), nil)
	require.NoError(t, err)
	_, err = p.Apply(context.Background(), nonEmpty)
	require.NoError(t, err)

	empty, err := p.Plan(owner, gatewayTrafficMap(owner), nil)
	require.NoError(t, err)
	result, err := p.Apply(context.Background(), empty)
	require.NoError(t, err)
	require.NotNil(t, result.GatewayRef)
	route := &gatewayapiv1.HTTPRoute{}
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc-global"}, route))
	require.Len(t, route.Spec.Rules, 1)
	assert.Empty(t, route.Spec.Rules[0].BackendRefs)
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: p.publisher.serviceName(owner, "cluster-a")}, &corev1.Service{})))

	allZero, err := p.Plan(owner, gatewayTrafficMap(owner,
		gatewayTrafficMapEntry("cluster-a", "a.example", 0),
		gatewayTrafficMapEntry("cluster-b", "b.example", 0),
	), nil)
	require.NoError(t, err)
	_, err = p.Apply(context.Background(), allZero)
	require.NoError(t, err)
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc-global"}, route))
	require.Len(t, route.Spec.Rules[0].BackendRefs, 2)
	assert.Equal(t, int32(0), *route.Spec.Rules[0].BackendRefs[0].Weight)
	assert.Equal(t, int32(0), *route.Spec.Rules[0].BackendRefs[1].Weight)
}

func TestGatewayAPITrafficMapApply_GlobalHostRemoved_RemovesRouteAndServices(t *testing.T) {
	c := gatewayClient(t)
	cfg := baseConfig()
	cfg.GlobalHostTemplate = ""
	p := NewGatewayAPITrafficMapPublisher(c, c, cfg)
	owner := testISVC()
	owner.Annotations = map[string]string{GlobalHostAnnotation: "svc.global.example"}
	trafficMap := gatewayTrafficMap(owner, gatewayTrafficMapEntry("cluster-a", "a.example", 5))

	publishPlan, err := p.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	_, err = p.Apply(context.Background(), publishPlan)
	require.NoError(t, err)

	delete(owner.Annotations, GlobalHostAnnotation)
	trafficMap.Spec.Entries = make([]v1beta1.TrafficMapEntry, maxGatewayAPIBackendRefs+1)
	withdrawPlan, err := p.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	assert.Equal(t, publishPlan.Claims(), withdrawPlan.Claims())
	result, err := p.Apply(context.Background(), withdrawPlan)
	require.NoError(t, err)
	assert.Nil(t, result.GatewayRef)
	assert.True(t, result.Withdrawn)
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: "svc-global"}, &gatewayapiv1.HTTPRoute{})))
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: p.publisher.serviceName(owner, "cluster-a")}, &corev1.Service{})))
}

func TestGatewayAPITrafficMapApply_RemovalForAnotherRoute_LeavesPublicationAlone(t *testing.T) {
	live := gatewayClient(t)
	owner := testISVC()
	owner.Annotations = map[string]string{GlobalHostAnnotation: "model.example.com"}
	trafficMap := gatewayTrafficMap(owner, gatewayTrafficMapEntry("member-a", "backend.example.com", 5))
	config := baseConfig()
	config.RouteNamespace = "shared-routes"
	config.GlobalHostTemplate = ""
	original := NewGatewayAPITrafficMapPublisher(live, live, config)
	publication, err := original.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	published, err := original.Apply(t.Context(), publication)
	require.NoError(t, err)
	require.NotNil(t, published.GatewayRef)
	routeKey := client.ObjectKey{Namespace: config.RouteNamespace, Name: published.GatewayRef.Name}
	serviceKey := client.ObjectKey{Namespace: config.RouteNamespace, Name: original.publisher.serviceName(owner, "member-a")}

	delete(owner.Annotations, GlobalHostAnnotation)
	removal, err := original.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	gets := fakeclient.CountingVerb(fakeclient.Get)
	lists := fakeclient.CountingVerb(fakeclient.List)
	writes := fakeclient.CountingWrites()
	observed := fakeclient.Wrap(t, live, gets, lists, writes)
	current := NewGatewayAPITrafficMapPublisher(observed, observed, baseConfig())
	result, err := current.Apply(t.Context(), removal)
	require.EqualError(t, err, fmt.Sprintf("Gateway API plan route %s does not match configured route prod/svc-global", routeKey))
	assert.Equal(t, TrafficMapPublishResult{}, result)
	assert.Zero(t, gets.Count())
	assert.Zero(t, lists.Count())
	assert.Zero(t, writes.Count())
	require.NoError(t, live.Get(t.Context(), routeKey, &gatewayapiv1.HTTPRoute{}))
	require.NoError(t, live.Get(t.Context(), serviceKey, &corev1.Service{}))
}

func TestGatewayAPITrafficMapApply_BackendPortUnset_RemovesPublishedRoute(t *testing.T) {
	c := gatewayClient(t)
	owner := testISVC()
	trafficMap := gatewayTrafficMap(owner, gatewayTrafficMapEntry("cluster-a", "a.example", 5))

	enabled := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	plan, err := enabled.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	_, err = enabled.Apply(context.Background(), plan)
	require.NoError(t, err)

	disabledConfig := baseConfig()
	disabledConfig.BackendPort = 0
	disabled := NewGatewayAPITrafficMapPublisher(c, c, disabledConfig)
	plan, err = disabled.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	result, err := disabled.Apply(context.Background(), plan)
	require.NoError(t, err)
	assert.Nil(t, result.GatewayRef)
	assert.True(t, result.Withdrawn)
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: "svc-global"}, &gatewayapiv1.HTTPRoute{})))
}

func TestGatewayAPITrafficMapApply_RouteOrServiceOwnedByAnother_WritesNothing(t *testing.T) {
	owner := testISVC()
	trafficMap := gatewayTrafficMap(owner, gatewayTrafficMapEntry("cluster-a", "a.example", 5))

	t.Run("route", func(t *testing.T) {
		foreign := &gatewayapiv1.HTTPRoute{
			ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-global"},
			Spec: gatewayapiv1.HTTPRouteSpec{
				Hostnames: []gatewayapiv1.Hostname{"foreign.example"},
			},
		}
		c := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithObjects(foreign))
		p := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
		plan, err := p.Plan(owner, trafficMap, nil)
		require.NoError(t, err)

		_, err = p.Apply(context.Background(), plan)
		require.ErrorContains(t, err, "belongs to another source")
		got := &gatewayapiv1.HTTPRoute{}
		require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc-global"}, got))
		assert.Equal(t, []gatewayapiv1.Hostname{"foreign.example"}, got.Spec.Hostnames)
		assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
			types.NamespacedName{Namespace: "prod", Name: p.publisher.serviceName(owner, "cluster-a")}, &corev1.Service{})),
			"strict preflight must reject the route before creating a backend Service")
	})

	t.Run("service", func(t *testing.T) {
		p := NewGatewayAPITrafficMapPublisher(nil, nil, baseConfig())
		serviceName := p.publisher.serviceName(owner, "cluster-a")
		foreign := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: serviceName},
			Spec: corev1.ServiceSpec{
				Type:         corev1.ServiceTypeExternalName,
				ExternalName: "foreign.example",
			},
		}
		c := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithObjects(foreign))
		p = NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
		plan, err := p.Plan(owner, trafficMap, nil)
		require.NoError(t, err)

		_, err = p.Apply(context.Background(), plan)
		require.ErrorContains(t, err, "belongs to another source")
		got := &corev1.Service{}
		require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: serviceName}, got))
		assert.Equal(t, "foreign.example", got.Spec.ExternalName)
		assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
			types.NamespacedName{Namespace: "prod", Name: "svc-global"}, &gatewayapiv1.HTTPRoute{})),
			"strict preflight must reject the Service before creating an HTTPRoute")
	})
}

func TestGatewayAPITrafficMapPlan_InvalidEntriesOptionsOrHost_ReturnsError(t *testing.T) {
	p := NewGatewayAPITrafficMapPublisher(nil, nil, baseConfig())
	owner := testISVC()

	entries := make([]v1beta1.TrafficMapEntry, maxGatewayAPIBackendRefs+1)
	for i := range entries {
		entries[i] = gatewayTrafficMapEntry(fmt.Sprintf("cluster-%02d", i), fmt.Sprintf("%d.example", i), 1)
	}
	_, err := p.Plan(owner, gatewayTrafficMap(owner, entries...), nil)
	require.ErrorContains(t, err, "support at most 16 backendRefs")

	tests := []struct {
		name    string
		entries []v1beta1.TrafficMapEntry
		want    string
	}{
		{name: "empty cluster", entries: []v1beta1.TrafficMapEntry{gatewayTrafficMapEntry("", "a.example", 1)}, want: "cluster must not be empty"},
		{name: "duplicate cluster", entries: []v1beta1.TrafficMapEntry{
			gatewayTrafficMapEntry("cluster-a", "a.example", 1),
			gatewayTrafficMapEntry("cluster-a", "b.example", 1),
		}, want: "more than one entry"},
		{name: "missing endpoint", entries: []v1beta1.TrafficMapEntry{{Cluster: "cluster-a", Weight: 1}}, want: "has no valid endpoint"},
		{name: "negative weight", entries: []v1beta1.TrafficMapEntry{gatewayTrafficMapEntry("cluster-a", "a.example", -1)}, want: "must be between"},
		{name: "weight above Gateway limit", entries: []v1beta1.TrafficMapEntry{gatewayTrafficMapEntry("cluster-a", "a.example", maxGatewayAPIBackendWeight+1)}, want: "must be between"},
		{name: "invalid backend hostname", entries: []v1beta1.TrafficMapEntry{gatewayTrafficMapEntry("cluster-a", "UPPER.example", 1)}, want: "backend hostname"},
		{name: "IP backend hostname", entries: []v1beta1.TrafficMapEntry{gatewayTrafficMapEntry("cluster-a", "192.0.2.1", 1)}, want: "must not be an IP address"},
		{name: "invalid cluster name", entries: []v1beta1.TrafficMapEntry{gatewayTrafficMapEntry("INVALID", "a.example", 1)}, want: "cluster \"INVALID\" is invalid"},
		{name: "cluster cannot fit label", entries: []v1beta1.TrafficMapEntry{gatewayTrafficMapEntry(strings.Repeat("a", 64), "a.example", 1)}, want: "label"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := p.Plan(owner, gatewayTrafficMap(owner, tt.entries...), nil)
			require.ErrorContains(t, err, tt.want)
		})
	}
	collisionSuffix := strings.Repeat("a", 54)
	plan, err := p.Plan(owner, gatewayTrafficMap(owner,
		gatewayTrafficMapEntry("c13303-"+collisionSuffix, "a.example", 1),
		gatewayTrafficMapEntry("c82303-"+collisionSuffix, "b.example", 1),
	), nil)
	require.NoError(t, err)
	assert.Len(t, plan.(*gatewayAPITrafficMapPlan).target.Clusters, 2)

	_, err = p.Plan(owner, gatewayTrafficMap(owner), map[string]string{"unexpected": "value"})
	require.ErrorContains(t, err, "effective options")

	owner.Finalizers = []string{EndpointFinalizer}
	_, err = p.Plan(owner, gatewayTrafficMap(owner), nil)
	require.ErrorContains(t, err, "legacy endpoint finalizer")
	owner.Finalizers = nil

	owner.Annotations = map[string]string{GlobalHostAnnotation: "INVALID.example"}
	_, err = p.Plan(owner, gatewayTrafficMap(owner), nil)
	require.ErrorContains(t, err, "global hostname")
	owner.Annotations[GlobalHostAnnotation] = "*.example.com"
	_, err = p.Plan(owner, gatewayTrafficMap(owner), nil)
	require.NoError(t, err, "Gateway API permits a wildcard in the first hostname label")
}

func TestGatewayAPITrafficMapPlan_InvalidPortGatewayLabelsOrTLS_ReturnsError(t *testing.T) {
	owner := testISVC()
	trafficMap := gatewayTrafficMap(owner)
	tests := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{
			name:   "port above protocol limit",
			mutate: func(cfg *Config) { cfg.BackendPort = 65_536 },
			want:   "backend port",
		},
		{
			name:   "gateway has extra separator",
			mutate: func(cfg *Config) { cfg.GlobalGateway = "system/edge/extra" },
			want:   "name or namespace/name",
		},
		{
			name:   "gateway has invalid namespace",
			mutate: func(cfg *Config) { cfg.GlobalGateway = "INVALID/edge" },
			want:   "gateway namespace",
		},
		{
			name:   "gateway has invalid name",
			mutate: func(cfg *Config) { cfg.GlobalGateway = "system/INVALID" },
			want:   "gateway name",
		},
		{
			name:   "label has invalid key",
			mutate: func(cfg *Config) { cfg.Labels = map[string]string{"bad key": "value"} },
			want:   "label key",
		},
		{
			name: "label has invalid value",
			mutate: func(cfg *Config) {
				cfg.Labels = map[string]string{"example.com/team": strings.Repeat("x", 64)}
			},
			want: "label",
		},
		{
			name: "TLS well-known CA is empty",
			mutate: func(cfg *Config) {
				cfg.GatewayBackend.TLS.Enabled = true
			},
			want: "well-known CA certificates",
		},
		{
			name: "TLS well-known CA is unsupported",
			mutate: func(cfg *Config) {
				cfg.GatewayBackend.TLS.Enabled = true
				cfg.GatewayBackend.TLS.WellKnownCACertificates = "Custom"
			},
			want: "well-known CA certificates",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := baseConfig()
			tt.mutate(&cfg)
			p := NewGatewayAPITrafficMapPublisher(nil, nil, cfg)
			_, err := p.Plan(owner, trafficMap, nil)
			require.ErrorContains(t, err, tt.want)
		})
	}

	longNameOwner := testISVC()
	longNameOwner.Name = strings.Repeat("a", 64)
	p := NewGatewayAPITrafficMapPublisher(nil, nil, baseConfig())
	_, err := p.Plan(longNameOwner, gatewayTrafficMap(longNameOwner), nil)
	require.ErrorContains(t, err, "cannot be used as a label value")
}

// Entries that arrive out of order still plan clusters in name order, so the
// published route stays deterministic.
func TestGatewayAPITrafficMapPlan_EntriesOutOfOrder_PlansClustersInNameOrder(t *testing.T) {
	p := NewGatewayAPITrafficMapPublisher(nil, nil, baseConfig())
	owner := testISVC()
	plan, err := p.Plan(owner, gatewayTrafficMap(owner,
		gatewayTrafficMapEntry("cluster-b", "a.example", 1),
		gatewayTrafficMapEntry("cluster-a", "b.example", 1),
	), nil)
	require.NoError(t, err)
	gatewayPlan, ok := plan.(*gatewayAPITrafficMapPlan)
	require.True(t, ok)
	require.Len(t, gatewayPlan.target.Clusters, 2)
	assert.Equal(t, "cluster-a", gatewayPlan.target.Clusters[0].Cluster)
	assert.Equal(t, "cluster-b", gatewayPlan.target.Clusters[1].Cluster)
}

func TestValidateGatewayAPIHTTPRouteClaims_ValidAndMalformed_SortsOrRejects(t *testing.T) {
	valid := "v1:httproute:gateway-system/service-global"
	routeKeys, err := validateGatewayAPIHTTPRouteClaims([]string{
		"v1:httproute:z-system/z-route",
		valid,
	})
	require.NoError(t, err)
	assert.Equal(t, []types.NamespacedName{
		{Namespace: "gateway-system", Name: "service-global"},
		{Namespace: "z-system", Name: "z-route"},
	}, routeKeys)

	tooMany := make([]string, v1beta1.MaxTrafficMapPublisherTargets+1)
	for i := range tooMany {
		tooMany[i] = valid
	}
	tests := []struct {
		name   string
		claims []string
		want   string
	}{
		{name: "unknown version", claims: []string{"v2:httproute:gateway-system/service-global"}, want: "unsupported claim version or kind"},
		{name: "unknown kind", claims: []string{"v1:service:gateway-system/service-global"}, want: "unsupported claim version or kind"},
		{name: "missing separator", claims: []string{"v1:httproute:gateway-system"}, want: "exactly one namespace/name separator"},
		{name: "extra separator", claims: []string{"v1:httproute:gateway-system/a/b"}, want: "exactly one namespace/name separator"},
		{name: "invalid namespace", claims: []string{"v1:httproute:Gateway/service-global"}, want: "namespace"},
		{name: "invalid name", claims: []string{"v1:httproute:gateway-system/Service"}, want: "name"},
		{name: "noncanonical", claims: []string{"v1:httproute:gateway-system/service-global "}, want: "invalid"},
		{name: "duplicate", claims: []string{valid, valid}, want: "appears more than once"},
		{name: "too many", claims: tooMany, want: "maximum"},
		{name: "too long", claims: []string{gatewayAPIHTTPRouteClaimPrefix + "ns/" + strings.Repeat("a", v1beta1.MaxTrafficMapPublisherTargetLength)}, want: "bytes"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := validateGatewayAPIHTTPRouteClaims(tt.claims)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestGatewayAPITrafficMapDrain_InvalidSourceOrClaim_ZerosNothing(t *testing.T) {
	route := &gatewayapiv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "prod",
			Name:      "svc-global",
			Labels: map[string]string{
				ManagedByLabel:                      ManagedByValue,
				PlacementEndpointISVCLabel:          "svc",
				PlacementEndpointISVCNamespaceLabel: "prod",
			},
		},
		Spec: gatewayapiv1.HTTPRouteSpec{Rules: []gatewayapiv1.HTTPRouteRule{{
			BackendRefs: []gatewayapiv1.HTTPBackendRef{{
				BackendRef: gatewayapiv1.BackendRef{Weight: ptr.To(int32(9))},
			}},
		}}},
	}
	c := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithObjects(route))
	p := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	validClaim := "v1:httproute:prod/svc-global"

	invalidSourceKey := types.NamespacedName{Namespace: "Prod", Name: "svc"}
	err := p.Drain(context.Background(), invalidSourceKey, []string{validClaim})
	require.ErrorContains(t, err, "drain source")
	got := &gatewayapiv1.HTTPRoute{}
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc-global"}, got))
	assert.Equal(t, int32(9), *got.Spec.Rules[0].BackendRefs[0].Weight)

	sourceKey := types.NamespacedName{Namespace: "prod", Name: "svc"}
	err = p.Drain(context.Background(), sourceKey, []string{validClaim, "v2:httproute:prod/other"})
	require.Error(t, err)
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc-global"}, got))
	assert.Equal(t, int32(9), *got.Spec.Rules[0].BackendRefs[0].Weight)

	require.NoError(t, p.Drain(context.Background(), sourceKey, []string{validClaim}))
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc-global"}, got))
	assert.Equal(t, int32(0), *got.Spec.Rules[0].BackendRefs[0].Weight)
}

func TestGatewayAPITrafficMapUnpublish_JournalAndSourceKeyOnly_RemovesEverything(t *testing.T) {
	c := gatewayClient(t)
	p := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	owner := testISVC()
	trafficMap := gatewayTrafficMap(owner, gatewayTrafficMapEntry("cluster-a", "a.example", 3))
	plan, err := p.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	_, err = p.Apply(context.Background(), plan)
	require.NoError(t, err)

	journal := v1beta1.TrafficMapPublisherStatus{
		PublisherName:  p.Name(),
		ClaimedTargets: plan.Claims(),
	}
	require.NoError(t, p.Unpublish(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, journal))
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: "svc-global"}, &gatewayapiv1.HTTPRoute{})))
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: p.publisher.serviceName(owner, "cluster-a")}, &corev1.Service{})))
}

func TestGatewayAPITrafficMapCleanup_StaleCache_DrainsAndRemovesFromLiveReads(t *testing.T) {
	live := gatewayClient(t)
	cfg := baseConfig()
	owner := testISVC()
	trafficMap := gatewayTrafficMap(owner, gatewayTrafficMapEntry("cluster-a", "a.example", 3))
	publisher := NewGatewayAPITrafficMapPublisher(live, live, cfg)
	plan, err := publisher.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	_, err = publisher.Apply(context.Background(), plan)
	require.NoError(t, err)

	publisher = NewGatewayAPITrafficMapPublisher(fakeclient.Wrap(t, live, blindCache()), live, cfg)
	sourceKey := types.NamespacedName{Namespace: owner.Namespace, Name: owner.Name}
	require.NoError(t, publisher.Drain(context.Background(), sourceKey, plan.Claims()))
	route := &gatewayapiv1.HTTPRoute{}
	require.NoError(t, live.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc-global"}, route))
	assert.Equal(t, int32(0), *route.Spec.Rules[0].BackendRefs[0].Weight)

	require.NoError(t, publisher.Unpublish(context.Background(), sourceKey, v1beta1.TrafficMapPublisherStatus{
		PublisherName:  publisher.Name(),
		ClaimedTargets: plan.Claims(),
	}))
	assert.True(t, apierrors.IsNotFound(live.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: "svc-global"}, &gatewayapiv1.HTTPRoute{})))
	assert.True(t, apierrors.IsNotFound(live.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: publisher.publisher.serviceName(owner, "cluster-a")}, &corev1.Service{})))
}

func TestGatewayAPITrafficMapApply_InvalidReceiverOrPlan_ReturnsError(t *testing.T) {
	owner := testISVC()
	live := gatewayClient(t)
	configured := NewGatewayAPITrafficMapPublisher(live, live, baseConfig())
	var typedNilPlan *gatewayAPITrafficMapPlan
	invalidClaim := &gatewayAPITrafficMapPlan{owner: owner, routeKey: types.NamespacedName{Namespace: "Prod", Name: "svc-global"}, publish: true}
	_, claimError := validateGatewayAPIHTTPRouteClaims(invalidClaim.Claims())
	require.Error(t, claimError)

	examples := []struct {
		name      string
		publisher *GatewayAPITrafficMapPublisher
		plan      TrafficMapPublishPlan
		want      string
	}{
		{name: "nil receiver", want: "Gateway API publisher is not configured"},
		{name: "nil inner publisher", publisher: &GatewayAPITrafficMapPublisher{}, want: "Gateway API publisher is not configured"},
		{name: "nil plan", publisher: configured, want: "Gateway API publisher received plan of type <nil>"},
		{name: "plan of another type", publisher: configured, plan: testTrafficMapPublishPlan{claims: []string{"v1:httproute:prod/svc-global"}}, want: "Gateway API publisher received plan of type endpoint.testTrafficMapPublishPlan"},
		{name: "typed nil plan", publisher: configured, plan: typedNilPlan, want: "Gateway API publisher received plan of type *endpoint.gatewayAPITrafficMapPlan"},
		{name: "plan without owner", publisher: configured, plan: &gatewayAPITrafficMapPlan{routeKey: types.NamespacedName{Namespace: "prod", Name: "svc-global"}}, want: "Gateway API publisher received plan of type *endpoint.gatewayAPITrafficMapPlan"},
		{name: "plan claim fails validation", publisher: configured, plan: invalidClaim, want: "validate Gateway API plan claim: " + claimError.Error()},
		{name: "plan route differs from configured route", publisher: configured, plan: &gatewayAPITrafficMapPlan{owner: owner, routeKey: types.NamespacedName{Namespace: "other", Name: "svc-global"}, publish: true}, want: "Gateway API plan route other/svc-global does not match configured route prod/svc-global"},
	}
	for _, example := range examples {
		t.Run(example.name, func(t *testing.T) {
			result, err := example.publisher.Apply(t.Context(), example.plan)
			require.EqualError(t, err, example.want)
			assert.Equal(t, TrafficMapPublishResult{}, result)
			if example.plan == invalidClaim {
				require.Equal(t, claimError, errors.Unwrap(err))
			}
		})
	}
}

func TestGatewayAPITrafficMapApply_RemovalServiceDeleteFails_RouteGoneServicesKept(t *testing.T) {
	deleteError := errors.New("service delete failed")
	live := gatewayClient(t)
	cfg := baseConfig()
	cfg.GlobalHostTemplate = ""
	p := NewGatewayAPITrafficMapPublisher(live, live, cfg)
	owner := testISVC()
	_, removalPlan := publishRouteAndPlanRemoval(t, p, owner)
	p.publisher.client = fakeclient.Wrap(t, live,
		fakeclient.FailingVerb(fakeclient.Delete, fakeclient.EveryCall, deleteError).OnKind(&corev1.Service{}))
	result, err := p.Apply(context.Background(), removalPlan)
	serviceName := p.publisher.serviceName(owner, "cluster-a")
	require.EqualError(t, err, fmt.Sprintf("delete global backend Service %s/%s: %s", owner.Namespace, serviceName, deleteError))
	require.ErrorIs(t, err, deleteError)
	assert.Equal(t, TrafficMapPublishResult{}, result)
	assert.True(t, apierrors.IsNotFound(live.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: "svc-global"}, &gatewayapiv1.HTTPRoute{})))
	require.NoError(t, live.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: serviceName}, &corev1.Service{}))
}

func TestGatewayAPITrafficMapApply_Removal_RemovesRouteBeforeServices(t *testing.T) {
	for _, example := range []struct {
		name           string
		routeNamespace string
	}{
		{name: "owner namespace"},
		{name: "separate route namespace", routeNamespace: "shared-routes"},
	} {
		t.Run(example.name, func(t *testing.T) {
			checkGatewayRemovalOrder(t, example.routeNamespace)
		})
	}
}

func checkGatewayRemovalOrder(t *testing.T, routeNamespace string) {
	t.Helper()
	deletes := fakeclient.CountingVerb(fakeclient.Delete)
	live := gatewayClient(t, deletes)
	config := baseConfig()
	config.GlobalHostTemplate = ""
	config.RouteNamespace = routeNamespace
	publisher := NewGatewayAPITrafficMapPublisher(live, live, config)
	owner := testISVC()
	publication, removalPlan := publishRouteAndPlanRemoval(t, publisher, owner)
	require.NotNil(t, publication.GatewayRef)
	if routeNamespace == "" {
		routeNamespace = owner.Namespace
	}
	require.Equal(t, routeNamespace, publication.GatewayRef.Namespace)
	routeKey := client.ObjectKey{Namespace: routeNamespace, Name: publication.GatewayRef.Name}
	serviceKey := client.ObjectKey{Namespace: routeNamespace, Name: publisher.publisher.serviceName(owner, "cluster-a")}
	require.NoError(t, live.Get(t.Context(), routeKey, &gatewayapiv1.HTTPRoute{}))
	require.NoError(t, live.Get(t.Context(), serviceKey, &corev1.Service{}))

	result, err := publisher.Apply(t.Context(), removalPlan)
	require.NoError(t, err)
	assert.True(t, result.Withdrawn)
	assert.Equal(t, []client.ObjectKey{routeKey, serviceKey}, deletes.Keys())
	assert.True(t, apierrors.IsNotFound(live.Get(t.Context(), routeKey, &gatewayapiv1.HTTPRoute{})))
	assert.True(t, apierrors.IsNotFound(live.Get(t.Context(), serviceKey, &corev1.Service{})))
}

func publishRouteAndPlanRemoval(t *testing.T, publisher *GatewayAPITrafficMapPublisher, owner *v1beta1.InferenceService) (TrafficMapPublishResult, TrafficMapPublishPlan) {
	t.Helper()
	owner.Annotations = map[string]string{GlobalHostAnnotation: "svc.global.example"}
	trafficMap := gatewayTrafficMap(owner, gatewayTrafficMapEntry("cluster-a", "a.example", 5))
	plan, err := publisher.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	publication, err := publisher.Apply(t.Context(), plan)
	require.NoError(t, err)
	delete(owner.Annotations, GlobalHostAnnotation)
	removalPlan, err := publisher.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	return publication, removalPlan
}

type ownerLabelingResolver struct {
	calls int
}

func (resolver *ownerLabelingResolver) Resolve(_ context.Context, owner *v1beta1.InferenceService, _ ServingCluster) ([]BackendAddress, error) {
	resolver.calls++
	owner.Labels["address-lookup"] = "complete"
	return []BackendAddress{{Address: "192.0.2.1", Type: discoveryv1.AddressTypeIPv4}}, nil
}

func TestGatewayAPITrafficMapApply_Publish_LeavesThePlanUnchanged(t *testing.T) {
	for _, example := range []struct {
		name              string
		config            Config
		configureResolver bool
		lookups           int
	}{
		{name: "external names without a resolver", config: baseConfig()},
		{name: "external names", config: baseConfig(), configureResolver: true},
		{name: "direct addresses", config: gatewayBackendConfig(), configureResolver: true, lookups: 2},
	} {
		t.Run(example.name, func(t *testing.T) {
			live := gatewayClient(t)
			resolver := &ownerLabelingResolver{}
			owner := testISVC()
			var options []GatewayAPIPublisherOption
			if example.configureResolver {
				owner.Labels = map[string]string{"address-lookup": "waiting"}
				options = append(options, WithBackendAddressResolver(resolver))
			}
			publisher := NewGatewayAPITrafficMapPublisher(live, live, example.config, options...)
			plan, err := publisher.Plan(owner, gatewayTrafficMap(owner,
				gatewayTrafficMapEntry("cluster-b", "b.example:443", 0),
				gatewayTrafficMapEntry("cluster-a", "a.example:443", 7),
			), nil)
			require.NoError(t, err)
			gatewayPlan := plan.(*gatewayAPITrafficMapPlan)
			wantTarget := cloneGatewayAPITarget(gatewayPlan.target)
			wantOwner := gatewayPlan.owner.DeepCopy()

			_, err = publisher.Apply(t.Context(), plan)
			require.NoError(t, err)
			assert.Equal(t, example.lookups, resolver.calls)
			assert.Equal(t, wantTarget, gatewayPlan.target)
			assert.Equal(t, wantOwner, gatewayPlan.owner)
		})
	}
}

func TestGatewayAPITrafficMapUnpublish_InvalidSourceClaimOrOwner_DeletesNothing(t *testing.T) {
	route := &gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{
		Namespace: "prod",
		Name:      "svc-global",
		Labels: map[string]string{
			ManagedByLabel:                      ManagedByValue,
			PlacementEndpointISVCLabel:          "svc",
			PlacementEndpointISVCNamespaceLabel: "prod",
		},
	}}
	c := fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithObjects(route))
	p := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	sourceKey := types.NamespacedName{Namespace: "prod", Name: "svc"}

	err := p.Unpublish(context.Background(), types.NamespacedName{Namespace: "Prod", Name: "svc"}, v1beta1.TrafficMapPublisherStatus{
		PublisherName:  p.Name(),
		ClaimedTargets: []string{"v1:httproute:prod/svc-global"},
	})
	require.ErrorContains(t, err, "cleanup source")
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc-global"}, &gatewayapiv1.HTTPRoute{}))

	err = p.Unpublish(context.Background(), sourceKey, v1beta1.TrafficMapPublisherStatus{
		PublisherName: p.Name(),
		ClaimedTargets: []string{
			"v1:httproute:prod/svc-global",
			"v2:httproute:prod/invalid",
		},
	})
	require.Error(t, err)
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc-global"}, &gatewayapiv1.HTTPRoute{}))

	err = p.Unpublish(context.Background(), sourceKey, v1beta1.TrafficMapPublisherStatus{
		PublisherName:  "other",
		ClaimedTargets: []string{"v1:httproute:prod/svc-global"},
	})
	require.ErrorContains(t, err, "owned by")
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc-global"}, &gatewayapiv1.HTTPRoute{}))
}

// Every row runs without an InferenceService object in the client: Unpublish
// only reads the source key and the journal, after the owner is gone.
type unpublishRemovalCase struct {
	name             string
	objects          []client.Object
	source           types.NamespacedName
	journal          v1beta1.TrafficMapPublisherStatus
	failServiceWrite bool
	wantErr          string
	wantGone         []client.Object
	wantKept         []client.Object
}

func runUnpublishRemovalCases(t *testing.T, cases []unpublishRemovalCase) {
	t.Helper()
	sourceKey := types.NamespacedName{Namespace: "prod", Name: "svc"}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			c := gatewayClient(t)
			for _, object := range tt.objects {
				setGatewayFakeObjectIdentity(object)
				require.NoError(t, c.Create(context.Background(), object))
			}
			p := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
			if tt.failServiceWrite {
				p.publisher.client = fakeclient.Wrap(t, c,
					fakeclient.FailingVerb(fakeclient.Delete, fakeclient.EveryCall, errors.New("service delete failed")).OnKind(&corev1.Service{}))
			}
			source := sourceKey
			if tt.source.Name != "" {
				source = tt.source
			}
			err := p.Unpublish(context.Background(), source, tt.journal)
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
			for _, object := range tt.wantGone {
				assert.True(t, apierrors.IsNotFound(c.Get(context.Background(), client.ObjectKeyFromObject(object), object)),
					"expected %s to be removed", client.ObjectKeyFromObject(object))
			}
			for _, object := range tt.wantKept {
				require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(object), object),
					"expected %s to be kept", client.ObjectKeyFromObject(object))
			}
		})
	}
}

func TestGatewayAPITrafficMapUnpublish_JournalRules_ReadSourceAndJournalOnly(t *testing.T) {
	t.Run("another publisher's journal reports its owner before checking the source", func(t *testing.T) {
		c := gatewayClient(t)
		publisher := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
		source := types.NamespacedName{Namespace: "Prod", Name: "svc"}
		journal := v1beta1.TrafficMapPublisherStatus{PublisherName: "other", ClaimedTargets: []string{"invalid"}}

		err := publisher.Unpublish(t.Context(), source, journal)
		require.EqualError(t, err, `Gateway API publisher cannot clean journal owned by "other"`)
	})

	runUnpublishRemovalCases(t, []unpublishRemovalCase{
		{
			name:    "owner gone and route absent removes the labeled service",
			objects: []client.Object{unpublishLabeledService("prod", "svc-global-cluster-a")},
			journal: v1beta1.TrafficMapPublisherStatus{
				ClaimedTargets: []string{"v1:httproute:prod/svc-global"},
			},
			wantGone: []client.Object{&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-global-cluster-a"}}},
		},
		{
			name:   "invalid source and invalid claim reports the source first",
			source: types.NamespacedName{Namespace: "Prod", Name: "svc"},
			journal: v1beta1.TrafficMapPublisherStatus{
				PublisherName:  GatewayAPITrafficMapPublisherName,
				ClaimedTargets: []string{"v2:httproute:prod/svc-global"},
			},
			wantErr: "validate Gateway API cleanup source",
		},
		{
			name:    "empty journal removes nothing and reports success",
			objects: []client.Object{unpublishLabeledService("prod", "svc-global-cluster-a")},
			journal: v1beta1.TrafficMapPublisherStatus{
				PublisherName: GatewayAPITrafficMapPublisherName,
			},
			wantKept: []client.Object{&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-global-cluster-a"}}},
		},
	})
}

func TestGatewayAPITrafficMapUnpublish_OwnershipRules_KeepUnownedObjects(t *testing.T) {
	runUnpublishRemovalCases(t, []unpublishRemovalCase{
		{
			name: "route owned by another source keeps the route and the service",
			objects: []client.Object{
				gatewayCollisionRoute("prod", "svc-global", "unrelated.example", gatewayapiv1.ParentReference{Name: "other-gw"}),
				unpublishLabeledService("prod", "svc-global-cluster-a"),
			},
			journal: v1beta1.TrafficMapPublisherStatus{
				PublisherName:  GatewayAPITrafficMapPublisherName,
				ClaimedTargets: []string{"v1:httproute:prod/svc-global"},
			},
			wantErr: "is not owned by source",
			wantKept: []client.Object{
				&gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-global"}},
				&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-global-cluster-a"}},
			},
		},
		{
			name: "one route owned by another source still removes the owned route and keeps services",
			objects: []client.Object{
				unpublishOwnedRoute("prod", "svc-a"),
				gatewayCollisionRoute("prod", "svc-b", "unrelated.example", gatewayapiv1.ParentReference{Name: "other-gw"}),
				unpublishLabeledService("prod", "svc-global-cluster-a"),
			},
			journal: v1beta1.TrafficMapPublisherStatus{
				PublisherName:  GatewayAPITrafficMapPublisherName,
				ClaimedTargets: []string{"v1:httproute:prod/svc-a", "v1:httproute:prod/svc-b"},
			},
			wantErr:  "is not owned by source",
			wantGone: []client.Object{&gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-a"}}},
			wantKept: []client.Object{
				&gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-b"}},
				&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-global-cluster-a"}},
			},
		},
	})
}

func TestGatewayAPITrafficMapUnpublish_DeletionRules_RemoveOwnedObjects(t *testing.T) {
	runUnpublishRemovalCases(t, []unpublishRemovalCase{
		{
			name: "service delete failure reports the service after the route is gone",
			objects: []client.Object{
				unpublishOwnedRoute("prod", "svc-global"),
				unpublishLabeledService("prod", "svc-global-cluster-a"),
			},
			journal: v1beta1.TrafficMapPublisherStatus{
				PublisherName:  GatewayAPITrafficMapPublisherName,
				ClaimedTargets: []string{"v1:httproute:prod/svc-global"},
			},
			failServiceWrite: true,
			wantErr:          "delete global backend Service prod/svc-global-cluster-a",
			wantGone:         []client.Object{&gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-global"}}},
			wantKept:         []client.Object{&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-global-cluster-a"}}},
		},
		{
			name: "routes in two namespaces remove services in both",
			objects: []client.Object{
				unpublishOwnedRoute("a-ns", "r-a"),
				unpublishOwnedRoute("z-ns", "r-z"),
				unpublishLabeledService("a-ns", "s-a"),
				unpublishLabeledService("z-ns", "s-z"),
			},
			journal: v1beta1.TrafficMapPublisherStatus{
				PublisherName:  GatewayAPITrafficMapPublisherName,
				ClaimedTargets: []string{"v1:httproute:z-ns/r-z", "v1:httproute:a-ns/r-a"},
			},
			wantGone: []client.Object{
				&gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "a-ns", Name: "r-a"}},
				&gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "z-ns", Name: "r-z"}},
				&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "a-ns", Name: "s-a"}},
				&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "z-ns", Name: "s-z"}},
			},
		},
	})
}

func TestGatewayAPITrafficMapUnpublish_ReportsAllRouteErrorsAndContinues(t *testing.T) {
	c := gatewayClient(t)
	for _, name := range []string{"route-a", "route-b"} {
		route := &gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: name}}
		require.NoError(t, c.Create(t.Context(), route))
	}
	owned := unpublishOwnedRoute("team-a", "route-c")
	require.NoError(t, c.Create(t.Context(), owned))

	publisher := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	source := types.NamespacedName{Namespace: "prod", Name: "svc"}
	err := publisher.Unpublish(t.Context(), source, v1beta1.TrafficMapPublisherStatus{
		ClaimedTargets: []string{"v1:httproute:team-a/route-c", "v1:httproute:team-a/route-b", "v1:httproute:team-a/route-a"},
	})
	require.EqualError(t, err, "claimed HTTPRoute team-a/route-a is not owned by source prod/svc\n"+
		"claimed HTTPRoute team-a/route-b is not owned by source prod/svc")
	require.True(t, apierrors.IsNotFound(c.Get(t.Context(), client.ObjectKeyFromObject(owned), &gatewayapiv1.HTTPRoute{})))
}

func TestGatewayAPITrafficMapUnpublish_ReportsErrorsFromEveryNamespace(t *testing.T) {
	failure := errors.New("service delete refused")
	c := gatewayClient(t, fakeclient.FailingVerb(fakeclient.Delete, fakeclient.EveryCall, failure).OnKind(&corev1.Service{}))
	for _, namespace := range []string{"team-a", "team-b"} {
		require.NoError(t, c.Create(t.Context(), unpublishLabeledService(namespace, "backend")))
	}

	publisher := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	source := types.NamespacedName{Namespace: "prod", Name: "svc"}
	err := publisher.Unpublish(t.Context(), source, v1beta1.TrafficMapPublisherStatus{
		ClaimedTargets: []string{"v1:httproute:team-b/route", "v1:httproute:team-a/route"},
	})
	require.ErrorIs(t, err, failure)
	require.EqualError(t, err, "delete global backend Service team-a/backend: service delete refused\n"+
		"delete global backend Service team-b/backend: service delete refused")
}

func TestGatewayAPITrafficMapUnpublish_UnconfiguredPublisher_RefusesCleanup(t *testing.T) {
	journal := v1beta1.TrafficMapPublisherStatus{
		PublisherName:  GatewayAPITrafficMapPublisherName,
		ClaimedTargets: []string{"v1:httproute:prod/svc-global"},
	}
	sourceKey := types.NamespacedName{Namespace: "prod", Name: "svc"}

	var nilPublisher *GatewayAPITrafficMapPublisher
	err := nilPublisher.Unpublish(context.Background(), sourceKey, journal)
	require.EqualError(t, err, "Gateway API publisher is not configured")

	empty := &GatewayAPITrafficMapPublisher{}
	err = empty.Unpublish(context.Background(), sourceKey, journal)
	require.EqualError(t, err, "Gateway API publisher is not configured")

	badJournal := v1beta1.TrafficMapPublisherStatus{
		PublisherName:  "other",
		ClaimedTargets: []string{"v2:httproute:prod/svc-global"},
	}
	badSource := types.NamespacedName{Namespace: "Prod", Name: "svc"}
	err = empty.Unpublish(context.Background(), badSource, badJournal)
	require.EqualError(t, err, "Gateway API publisher is not configured",
		"the receiver check runs before any input validation")
	err = nilPublisher.Unpublish(context.Background(), badSource, badJournal)
	require.EqualError(t, err, "Gateway API publisher is not configured")
}

func TestGatewayAPITrafficMapUnpublish_TwoNamespaces_RemovesRoutesThenServicesInNameOrder(t *testing.T) {
	deletes := fakeclient.CountingVerb(fakeclient.Delete)
	c := gatewayClient(t, deletes)
	for _, object := range []client.Object{
		unpublishOwnedRoute("z-ns", "r-z"),
		unpublishOwnedRoute("a-ns", "r-a"),
		unpublishLabeledService("z-ns", "s-z"),
		unpublishLabeledService("a-ns", "s-a"),
	} {
		setGatewayFakeObjectIdentity(object)
		require.NoError(t, c.Create(context.Background(), object))
	}
	p := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	require.NoError(t, p.Unpublish(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, v1beta1.TrafficMapPublisherStatus{
		PublisherName:  GatewayAPITrafficMapPublisherName,
		ClaimedTargets: []string{"v1:httproute:z-ns/r-z", "v1:httproute:a-ns/r-a"},
	}))
	assert.Equal(t, []client.ObjectKey{
		{Namespace: "a-ns", Name: "r-a"},
		{Namespace: "z-ns", Name: "r-z"},
		{Namespace: "a-ns", Name: "s-a"},
		{Namespace: "z-ns", Name: "s-z"},
	}, deletes.Keys())
}

func TestGatewayAPITrafficMapUnpublish_ListsServicesOncePerNamespaceInOrder(t *testing.T) {
	tests := []struct {
		name   string
		claims []string
		want   []string
	}{
		{name: "no claims make no Service list requests"},
		{
			name:   "one claim lists Services in its namespace",
			claims: []string{"v1:httproute:team-a/route-a"},
			want:   []string{"team-a"},
		},
		{
			name:   "two claims in one namespace list Services once",
			claims: []string{"v1:httproute:team-a/route-a", "v1:httproute:team-a/route-b"},
			want:   []string{"team-a"},
		},
		{
			name: "claims in two namespaces list each namespace in order",
			claims: []string{
				"v1:httproute:team-b/route-a",
				"v1:httproute:team-a/route-b",
				"v1:httproute:team-b/route-c",
			},
			want: []string{"team-a", "team-b"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lists := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.ServiceList{})
			c := gatewayClient(t, lists)
			publisher := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
			source := types.NamespacedName{Namespace: "prod", Name: "svc"}
			journal := v1beta1.TrafficMapPublisherStatus{ClaimedTargets: test.claims}
			require.NoError(t, publisher.Unpublish(t.Context(), source, journal))

			var namespaces []string
			for _, options := range fakeclient.OptionsOf[client.ListOptions](lists) {
				namespaces = append(namespaces, options.Namespace)
			}
			assert.Equal(t, test.want, namespaces)
		})
	}
}

func TestGatewayAPITrafficMapUnpublish_TwoRoutesOneNamespace_DeletesServicesOnce(t *testing.T) {
	deletes := fakeclient.CountingVerb(fakeclient.Delete)
	c := gatewayClient(t, deletes)
	for _, object := range []client.Object{
		unpublishOwnedRoute("prod", "r-one"),
		unpublishOwnedRoute("prod", "r-two"),
		unpublishLabeledService("prod", "svc-one"),
	} {
		setGatewayFakeObjectIdentity(object)
		require.NoError(t, c.Create(context.Background(), object))
	}
	p := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	require.NoError(t, p.Unpublish(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, v1beta1.TrafficMapPublisherStatus{
		PublisherName:  GatewayAPITrafficMapPublisherName,
		ClaimedTargets: []string{"v1:httproute:prod/r-one", "v1:httproute:prod/r-two"},
	}))
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: "r-one"}, &gatewayapiv1.HTTPRoute{})))
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: "r-two"}, &gatewayapiv1.HTTPRoute{})))
	serviceDeletes := 0
	for _, key := range deletes.Keys() {
		if key.Name == "svc-one" {
			serviceDeletes++
		}
	}
	assert.Equal(t, 1, serviceDeletes, "one namespace cleans its services once")
}

func TestGatewayAPITrafficMapUnpublish_PublishedBackends_RemovesSlicesAndPolicies(t *testing.T) {
	cluster := ServingCluster{Cluster: "cluster-a", BackendHost: "backend.example", Weight: 5}
	resolver := staticBackendAddressResolver{cluster.Cluster: []BackendAddress{{Address: "192.0.2.10", Type: discoveryv1.AddressTypeIPv4}}}
	c := gatewayClient(t)
	p := NewGatewayAPITrafficMapPublisher(c, c, gatewayBackendConfig(), WithBackendAddressResolver(resolver))
	owner := testISVC()
	plan, err := p.Plan(owner, gatewayTrafficMap(owner,
		gatewayTrafficMapEntry(cluster.Cluster, cluster.BackendHost, cluster.Weight),
	), nil)
	require.NoError(t, err)
	_, err = p.Apply(context.Background(), plan)
	require.NoError(t, err)

	slices := &discoveryv1.EndpointSliceList{}
	require.NoError(t, c.List(context.Background(), slices))
	require.NotEmpty(t, slices.Items, "the published backend carries an EndpointSlice")
	policies := &gatewayapiv1.BackendTLSPolicyList{}
	require.NoError(t, c.List(context.Background(), policies))
	require.NotEmpty(t, policies.Items, "the published backend carries a BackendTLSPolicy")

	require.NoError(t, p.Unpublish(context.Background(), client.ObjectKeyFromObject(owner), v1beta1.TrafficMapPublisherStatus{
		PublisherName:  p.Name(),
		ClaimedTargets: plan.Claims(),
	}))
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: "svc-global"}, &gatewayapiv1.HTTPRoute{})))
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Namespace: "prod", Name: p.publisher.serviceName(owner, "cluster-a")}, &corev1.Service{})))
	require.NoError(t, c.List(context.Background(), slices))
	assert.Empty(t, slices.Items)
	require.NoError(t, c.List(context.Background(), policies))
	assert.Empty(t, policies.Items)
}

func unpublishSourceLabels() map[string]string {
	return map[string]string{
		ManagedByLabel:                      ManagedByValue,
		PlacementEndpointISVCLabel:          "svc",
		PlacementEndpointISVCNamespaceLabel: "prod",
	}
}

func unpublishOwnedRoute(namespace, name string) *gatewayapiv1.HTTPRoute {
	return &gatewayapiv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: unpublishSourceLabels()},
		Spec: gatewayapiv1.HTTPRouteSpec{Rules: []gatewayapiv1.HTTPRouteRule{{
			BackendRefs: []gatewayapiv1.HTTPBackendRef{{
				BackendRef: gatewayapiv1.BackendRef{Weight: ptr.To(int32(7))},
			}},
		}}},
	}
}

func unpublishLabeledService(namespace, name string) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: unpublishSourceLabels()},
	}
}

func TestGatewayAPIHTTPRoutePublishes_HostnameAndParent_Decides(t *testing.T) {
	const hostname = "svc.global.example"
	gatewayKey := types.NamespacedName{Namespace: "ome-system", Name: "global-gw"}
	gatewayGroup := gatewayapiv1.Group(gatewayapiv1.GroupVersion.Group)
	otherGroup := gatewayapiv1.Group("other.example.io")
	gatewayKind := gatewayapiv1.Kind(constants.GatewayKind)
	otherKind := gatewayapiv1.Kind("Other")
	explicitGatewayNamespace := gatewayapiv1.Namespace("ome-system")
	otherNamespace := gatewayapiv1.Namespace("team-b")
	emptyNamespace := gatewayapiv1.Namespace("")
	build := func(namespace string, hostnames []string, parents []gatewayapiv1.ParentReference) *gatewayapiv1.HTTPRoute {
		route := &gatewayapiv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "candidate"}}
		for _, host := range hostnames {
			route.Spec.Hostnames = append(route.Spec.Hostnames, gatewayapiv1.Hostname(host))
		}
		route.Spec.ParentRefs = parents
		return route
	}
	matchingParent := gatewayapiv1.ParentReference{Name: "global-gw", Namespace: &explicitGatewayNamespace}
	coreParent := matchingParent
	coreParent.Group = ptr.To(gatewayapiv1.Group(""))
	parentWithEmptyKind := matchingParent
	parentWithEmptyKind.Kind = ptr.To(gatewayapiv1.Kind(""))
	tests := []struct {
		name  string
		route *gatewayapiv1.HTTPRoute
		want  bool
	}{
		{name: "nil route publishes nothing"},
		{name: "route without hostnames publishes nothing", route: build("prod", nil, []gatewayapiv1.ParentReference{matchingParent})},
		{name: "route without parents publishes nothing", route: build("prod", []string{hostname}, nil)},
		{name: "another hostname publishes nothing", route: build("prod", []string{"other.global.example"}, []gatewayapiv1.ParentReference{matchingParent})},
		{name: "matching hostname and gateway publishes", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{matchingParent}), want: true},
		{name: "second hostname matching publishes", route: build("prod", []string{"other.global.example", hostname}, []gatewayapiv1.ParentReference{matchingParent}), want: true},
		{name: "parent without namespace uses the route namespace", route: build("ome-system", []string{hostname}, []gatewayapiv1.ParentReference{{Name: "global-gw"}}), want: true},
		{name: "parent without namespace in another namespace publishes nothing", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{{Name: "global-gw"}})},
		{name: "parent with empty namespace uses the route namespace", route: build("ome-system", []string{hostname}, []gatewayapiv1.ParentReference{{Name: "global-gw", Namespace: &emptyNamespace}}), want: true},
		{name: "explicit empty group refers to the core API", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{coreParent})},
		{name: "explicit empty kind does not name a Gateway", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{parentWithEmptyKind})},
		{name: "parent of another group publishes nothing", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{{Name: "global-gw", Namespace: &explicitGatewayNamespace, Group: &otherGroup}})},
		{name: "parent of the gateway group publishes", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{{Name: "global-gw", Namespace: &explicitGatewayNamespace, Group: &gatewayGroup}}), want: true},
		{name: "parent of another kind publishes nothing", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{{Name: "global-gw", Namespace: &explicitGatewayNamespace, Kind: &otherKind}})},
		{name: "parent of the gateway kind publishes", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{{Name: "global-gw", Namespace: &explicitGatewayNamespace, Kind: &gatewayKind}}), want: true},
		{name: "parent naming another gateway publishes nothing", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{{Name: "other-gw", Namespace: &explicitGatewayNamespace}})},
		{name: "parent in another namespace publishes nothing", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{{Name: "global-gw", Namespace: &otherNamespace}})},
		{name: "second parent matching publishes", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{{Name: "other-gw", Namespace: &explicitGatewayNamespace}, matchingParent}), want: true},
		{name: "first parent skipped by kind and second publishes", route: build("prod", []string{hostname}, []gatewayapiv1.ParentReference{{Name: "global-gw", Namespace: &explicitGatewayNamespace, Kind: &otherKind}, matchingParent}), want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, gatewayAPIHTTPRoutePublishes(tt.route, gatewayKey, hostname))
		})
	}
}

// Services remain available while a route is being deleted.

func TestGatewayAPITrafficMapApply_HostRemovedWhileRouteHeld_WaitsKeepingServices(t *testing.T) {
	c := gatewayClient(t)
	cfg := baseConfig()
	cfg.GlobalHostTemplate = ""
	p := NewGatewayAPITrafficMapPublisher(c, c, cfg)
	owner := testISVC()
	owner.Annotations = map[string]string{GlobalHostAnnotation: "svc.global.example"}
	trafficMap := gatewayTrafficMap(owner, gatewayTrafficMapEntry("cluster-a", "a.example", 5))

	publishPlan, err := p.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	_, err = p.Apply(context.Background(), publishPlan)
	require.NoError(t, err)
	routeKey := types.NamespacedName{Namespace: "prod", Name: "svc-global"}
	serviceKey := types.NamespacedName{Namespace: "prod", Name: p.publisher.serviceName(owner, "cluster-a")}
	addGatewayRouteTestFinalizer(t, c, routeKey)

	delete(owner.Annotations, GlobalHostAnnotation)
	withdrawPlan, err := p.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	result, err := p.Apply(context.Background(), withdrawPlan)
	require.ErrorContains(t, err, "deletion is pending")
	assert.False(t, result.Withdrawn)
	assertGatewayRouteDeletingAtZero(t, c, routeKey)
	require.NoError(t, c.Get(context.Background(), serviceKey, &corev1.Service{}),
		"subordinate resources remain journaled until the route is gone")

	releaseGatewayRouteTestFinalizer(t, c, routeKey)
	result, err = p.Apply(context.Background(), withdrawPlan)
	require.NoError(t, err)
	assert.True(t, result.Withdrawn)
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(), routeKey, &gatewayapiv1.HTTPRoute{})))
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(), serviceKey, &corev1.Service{})))
}

func TestGatewayAPITrafficMapUnpublish_RouteHeldByFinalizer_WaitsKeepingServices(t *testing.T) {
	c := gatewayClient(t)
	p := NewGatewayAPITrafficMapPublisher(c, c, baseConfig())
	owner := testISVC()
	trafficMap := gatewayTrafficMap(owner, gatewayTrafficMapEntry("cluster-a", "a.example", 5))
	plan, err := p.Plan(owner, trafficMap, nil)
	require.NoError(t, err)
	_, err = p.Apply(context.Background(), plan)
	require.NoError(t, err)

	routeKey := types.NamespacedName{Namespace: "prod", Name: p.publisher.routeName(owner)}
	serviceKey := types.NamespacedName{Namespace: "prod", Name: p.publisher.serviceName(owner, "cluster-a")}
	addGatewayRouteTestFinalizer(t, c, routeKey)
	journal := v1beta1.TrafficMapPublisherStatus{
		PublisherName:  p.Name(),
		ClaimedTargets: plan.Claims(),
	}
	err = p.Unpublish(context.Background(), client.ObjectKeyFromObject(owner), journal)
	require.ErrorContains(t, err, "deletion is pending")
	assertGatewayRouteDeletingAtZero(t, c, routeKey)
	require.NoError(t, c.Get(context.Background(), serviceKey, &corev1.Service{}),
		"subordinate resources must remain until every claimed route is gone")

	releaseGatewayRouteTestFinalizer(t, c, routeKey)
	require.NoError(t, p.Unpublish(context.Background(), client.ObjectKeyFromObject(owner), journal))
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(), routeKey, &gatewayapiv1.HTTPRoute{})))
	assert.True(t, apierrors.IsNotFound(c.Get(context.Background(), serviceKey, &corev1.Service{})))
}

func addGatewayRouteTestFinalizer(
	t *testing.T,
	c client.Client,
	key types.NamespacedName,
) {
	t.Helper()
	route := &gatewayapiv1.HTTPRoute{}
	require.NoError(t, c.Get(context.Background(), key, route))
	route.Finalizers = append(route.Finalizers, "example.com/hold")
	require.NoError(t, c.Update(context.Background(), route))
}

func releaseGatewayRouteTestFinalizer(
	t *testing.T,
	c client.Client,
	key types.NamespacedName,
) {
	t.Helper()
	route := &gatewayapiv1.HTTPRoute{}
	require.NoError(t, c.Get(context.Background(), key, route))
	route.Finalizers = nil
	require.NoError(t, c.Update(context.Background(), route))
}

func assertGatewayRouteDeletingAtZero(
	t *testing.T,
	c client.Client,
	key types.NamespacedName,
) {
	t.Helper()
	route := &gatewayapiv1.HTTPRoute{}
	require.NoError(t, c.Get(context.Background(), key, route))
	require.NotNil(t, route.DeletionTimestamp)
	for _, rule := range route.Spec.Rules {
		for _, backend := range rule.BackendRefs {
			require.NotNil(t, backend.Weight)
			assert.Zero(t, *backend.Weight)
		}
	}
	assert.Equal(t, []string{"example.com/hold"}, route.Finalizers)
}

// The gateway publisher checks ownership and resolves backends before publication.

// A rejected map gives the caller the exact reason and no plan to apply.
func requireRejectedTrafficMapPlan(t *testing.T, plan TrafficMapPublishPlan, err error, wantError string) {
	t.Helper()
	require.EqualError(t, err, wantError)
	if plan != nil {
		t.Fatalf("Plan returned %T alongside the error", plan)
	}
}

// Planning reports the first invalid input before choosing a route.
func TestGatewayAPITrafficMapPlanRequiresPublisherAndInputs(t *testing.T) {
	owner := testISVC()
	trafficMap := gatewayTrafficMap(owner)
	invalidOwner := owner.DeepCopy()
	invalidOwner.Name = strings.Repeat("a", 64)
	invalidOwner.Finalizers = []string{EndpointFinalizer}
	publisher := NewGatewayAPITrafficMapPublisher(nil, nil, Config{})
	options := map[string]string{"second": "", "first": ""}
	tests := []struct {
		name       string
		publisher  *GatewayAPITrafficMapPublisher
		owner      *v1beta1.InferenceService
		trafficMap *v1beta1.TrafficMap
		options    map[string]string
		wantError  string
	}{
		{"missing publisher before owner", nil, nil, nil, options, "Gateway API publisher is not configured"},
		{"missing inner publisher before owner", &GatewayAPITrafficMapPublisher{}, nil, nil, options, "Gateway API publisher is not configured"},
		{"missing owner before map", publisher, nil, nil, options, "InferenceService owner must not be nil"},
		{"missing map before options", publisher, owner, nil, options, "TrafficMap must not be nil"},
		{"options before owner name", publisher, &v1beta1.InferenceService{}, trafficMap, options, "Gateway API publisher does not accept effective options: first, second"},
		{"invalid owner before cleanup", publisher, invalidOwner, trafficMap, nil,
			fmt.Sprintf("source name %q cannot be used as a label value: must be no more than 63 bytes", invalidOwner.Name)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			plan, err := test.publisher.Plan(test.owner, test.trafficMap, test.options)
			requireRejectedTrafficMapPlan(t, plan, err, test.wantError)
		})
	}
}

// Removal and publication both require the map to identify its service.
func TestGatewayAPITrafficMapPlanChecksOwnerBeforeRoute(t *testing.T) {
	owner := testISVC()
	owner.Name, owner.Namespace = "model", "models"
	publisher := NewGatewayAPITrafficMapPublisher(nil, nil, Config{RouteNamespace: "invalid namespace"})
	tests := []struct {
		name, namespace, mapName, service string
		finalizers                        []string
		wantError                         string
	}{
		{"legacy cleanup before map identity", "other", "model", "model", []string{EndpointFinalizer},
			fmt.Sprintf("InferenceService models/model still has legacy endpoint finalizer %q; complete its cleanup before publishing its TrafficMap", EndpointFinalizer)},
		{"different namespace", "other", "model", "model", nil, "TrafficMap other/model does not identify InferenceService models/model"},
		{"different map name", "models", "other", "model", nil, "TrafficMap models/other does not identify InferenceService models/model"},
		{"different service", "models", "model", "other", nil, "TrafficMap models/model does not identify InferenceService models/model"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			service := owner.DeepCopy()
			service.Finalizers = test.finalizers
			trafficMap := gatewayTrafficMap(service)
			trafficMap.Namespace, trafficMap.Name, trafficMap.Spec.Service = test.namespace, test.mapName, test.service
			plan, err := publisher.Plan(service, trafficMap, nil)
			requireRejectedTrafficMapPlan(t, plan, err, test.wantError)
		})
	}
}

// The route, host template, host, settings and entry count each take precedence over later errors.
func TestGatewayAPITrafficMapPlanReportsFirstPublishError(t *testing.T) {
	owner := testISVC()
	longNamespace := strings.Repeat("n", 64)
	routeError := fmt.Sprintf("HTTPRoute namespace %q is invalid: must be no more than 63 characters", longNamespace)
	entries := make([]v1beta1.TrafficMapEntry, 17)
	tests := []struct {
		name      string
		config    Config
		wantError string
	}{
		{"invalid route before removal", Config{RouteNamespace: longNamespace}, routeError},
		{"invalid route before template", Config{RouteNamespace: longNamespace, GlobalGateway: "gateway", BackendPort: 443, GlobalHostTemplate: "{{"}, routeError},
		{"malformed template", Config{GlobalGateway: " gateway ", BackendPort: 443, GlobalHostTemplate: "{{"},
			"parse globalHostTemplate \"{{\": template: globalHost:1: unclosed action"},
		{"unknown template field", Config{GlobalGateway: " gateway ", BackendPort: 443, GlobalHostTemplate: "{{.Unknown}}"},
			"render globalHostTemplate \"{{.Unknown}}\": template: globalHost:1:2: executing \"globalHost\" at <.Unknown>: can't evaluate field Unknown in type endpoint.HostTemplateData"},
		{"invalid hostname before gateway", Config{GlobalGateway: " gateway ", BackendPort: 443, GlobalHostTemplate: "192.0.2.1"},
			"global hostname: hostname \"192.0.2.1\" must not be an IP address"},
		{"invalid gateway before entry count", Config{GlobalGateway: " gateway ", BackendPort: 443, GlobalHostTemplate: "model.example.com"},
			"Gateway API global gateway reference \" gateway \" is not canonical"},
		{"invalid label before entry count", Config{GlobalGateway: "gateway", BackendPort: 443, GlobalHostTemplate: "model.example.com", Labels: map[string]string{"team": longNamespace}},
			fmt.Sprintf("Gateway API resource label \"team\" value %q is invalid: must be no more than 63 bytes", longNamespace)},
		{"entry count before entry contents", baseConfig(), "TrafficMap has 17 entries, Gateway API HTTPRoute rules support at most 16 backendRefs"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			publisher := NewGatewayAPITrafficMapPublisher(nil, nil, test.config)
			plan, err := publisher.Plan(owner, gatewayTrafficMap(owner, entries...), nil)
			requireRejectedTrafficMapPlan(t, plan, err, test.wantError)
		})
	}
}

// OME rejects the whole plan and reports the first invalid entry in the map's order.
func TestGatewayAPITrafficMapPlanRejectsIncompleteBackends(t *testing.T) {
	owner := testISVC()
	publisher := NewGatewayAPITrafficMapPublisher(nil, nil, baseConfig())
	valid := gatewayTrafficMapEntry("a", "first.example.com", 5)
	ipEndpoint := gatewayTrafficMapEntry("z", "192.0.2.1:443", 1)
	missingEndpoint := v1beta1.TrafficMapEntry{Cluster: "a"}
	tests := []struct {
		name          string
		first, second v1beta1.TrafficMapEntry
		wantError     string
	}{
		{"missing endpoint", valid, v1beta1.TrafficMapEntry{Cluster: "b"}, "TrafficMap entry \"b\" has no valid endpoint"},
		{"repeated cluster before missing endpoint", valid, missingEndpoint, "TrafficMap contains more than one entry for cluster \"a\""},
		{"IP address before missing endpoint", ipEndpoint, missingEndpoint, "TrafficMap entry \"z\" backend hostname: hostname \"192.0.2.1\" must not be an IP address"},
		{"missing endpoint before IP address", missingEndpoint, ipEndpoint, "TrafficMap entry \"a\" has no valid endpoint"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			plan, err := publisher.Plan(owner, gatewayTrafficMap(owner, test.first, test.second), nil)
			requireRejectedTrafficMapPlan(t, plan, err, test.wantError)
		})
	}
}

// A route with no host is removed. A host with no entries still publishes an empty list of backends.
func TestGatewayAPITrafficMapPlanDistinguishesRemovalFromEmptyPublication(t *testing.T) {
	invalidEntries := make([]v1beta1.TrafficMapEntry, 17)
	tests := []struct {
		name    string
		config  Config
		entries []v1beta1.TrafficMapEntry
		publish bool
		target  Target
	}{
		{"disabled gateway skips template and entries", Config{BackendPort: 443, GlobalHostTemplate: "{{"}, invalidEntries, false, Target{WeightsAuthoritative: true}},
		{"disabled port skips template and entries", Config{GlobalGateway: "gateway", GlobalHostTemplate: "{{"}, invalidEntries, false, Target{WeightsAuthoritative: true}},
		{"blank host skips gateway validation and entries", Config{GlobalGateway: " gateway ", BackendPort: 443, GlobalHostTemplate: "{{print \" \"}}"}, invalidEntries, false, Target{WeightsAuthoritative: true}},
		{"host with no entries publishes", Config{GlobalGateway: "gateway", BackendPort: 443, GlobalHostTemplate: "{{.Name}}.example.com"}, nil, true,
			Target{GlobalHost: "model.example.com", Clusters: []ServingCluster{}, WeightsAuthoritative: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			owner := testISVC()
			owner.Name, owner.Namespace = "model", "models"
			owner.Labels = map[string]string{"team": "serving"}
			wantOwner := owner.DeepCopy()
			publisher := NewGatewayAPITrafficMapPublisher(nil, nil, test.config)
			plan, err := publisher.Plan(owner, gatewayTrafficMap(owner, test.entries...), nil)
			require.NoError(t, err)
			owner.Labels["team"] = "changed"
			require.Equal(t, &gatewayAPITrafficMapPlan{
				owner:    wantOwner,
				routeKey: types.NamespacedName{Namespace: "models", Name: "model-global"},
				publish:  test.publish,
				target:   test.target,
			}, plan)
			require.Equal(t, []string{"v1:httproute:models/model-global"}, plan.Claims())
		})
	}
}

// A full rule keeps each weight and bare backend host in cluster name order.
func TestGatewayAPITrafficMapPlanPublishesEveryAllowedBackend(t *testing.T) {
	owner := testISVC()
	owner.Name, owner.Namespace = "model", "models"
	owner.Annotations = map[string]string{GlobalHostAnnotation: " *.example.com "}
	config := Config{RouteNamespace: " routes ", GlobalGateway: "gateway", BackendPort: 443, GlobalHostTemplate: "{{"}
	publisher := NewGatewayAPITrafficMapPublisher(nil, nil, config)
	entries := make([]v1beta1.TrafficMapEntry, 16)
	clusters := make([]ServingCluster, len(entries))
	for i := range entries {
		cluster := fmt.Sprintf("member-%02d", i)
		host := cluster + ".example.com"
		weight := int32(i) * 1_000_000 / int32(len(entries)-1)
		entries[len(entries)-1-i] = gatewayTrafficMapEntry(cluster, host+":443", weight)
		clusters[i] = ServingCluster{Cluster: cluster, BackendHost: host, Weight: weight}
	}
	trafficMap := gatewayTrafficMap(owner, entries...)
	wantMap, wantOwner := trafficMap.DeepCopy(), owner.DeepCopy()
	plan, err := publisher.Plan(owner, trafficMap, map[string]string{})
	require.NoError(t, err)
	require.Equal(t, wantMap, trafficMap)
	owner.Annotations[GlobalHostAnnotation] = "changed.example.com"
	trafficMap.Spec.Entries[0].Endpoint.Host = "changed.example.com"
	trafficMap.Spec.Entries[0].Weight = 1
	require.Equal(t, &gatewayAPITrafficMapPlan{
		owner:    wantOwner,
		routeKey: types.NamespacedName{Namespace: "routes", Name: "model-3961eacd-global"},
		publish:  true,
		target:   Target{GlobalHost: "*.example.com", WeightsAuthoritative: true, Clusters: clusters},
	}, plan)
	require.Equal(t, []string{"v1:httproute:routes/model-3961eacd-global"}, plan.Claims())
}
