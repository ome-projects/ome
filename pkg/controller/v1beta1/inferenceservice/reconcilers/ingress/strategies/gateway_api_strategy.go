package strategies

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierr "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	knapis "knative.dev/pkg/apis"
	duckv1 "knative.dev/pkg/apis/duck/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/ingress/builders"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/ingress/interfaces"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/traffic"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/drain"
	"sigs.k8s.io/ome/pkg/rollout"
)

const (
	HTTPRouteNotReady                 = "HttpRouteNotReady"
	HTTPRouteParentStatusNotAvailable = "ParentStatusNotAvailable"
	HTTPRouteBlocked                  = "HTTPRouteBlocked"
)

// RouteOwnershipError reports an existing HTTPRoute this service cannot claim.
type RouteOwnershipError struct {
	message string
}

func (e *RouteOwnershipError) Error() string { return e.message }

// GatewayAPIStrategy handles ingress for Gateway API (raw deployment mode)
type GatewayAPIStrategy struct {
	client               client.Client
	scheme               *runtime.Scheme
	ingressConfig        *controllerconfig.IngressConfig
	isvcConfig           *controllerconfig.InferenceServicesConfig
	domainService        interfaces.DomainService
	pathService          interfaces.PathService
	httpRouteBuilder     interfaces.HTTPRouteBuilder
	trafficPolicyBuilder *builders.BackendTrafficPolicyBuilder
}

// NewGatewayAPIStrategy creates a new Gateway API strategy
func NewGatewayAPIStrategy(opts interfaces.ReconcilerOptions, domainService interfaces.DomainService, pathService interfaces.PathService) interfaces.IngressStrategy {
	httpRouteBuilder := builders.NewHTTPRouteBuilder(opts.Client, opts.IngressConfig, opts.IsvcConfig, domainService, pathService)
	trafficPolicyBuilder := builders.NewBackendTrafficPolicyBuilder(opts.IngressConfig)

	return &GatewayAPIStrategy{
		client:               opts.Client,
		scheme:               opts.Scheme,
		ingressConfig:        opts.IngressConfig,
		isvcConfig:           opts.IsvcConfig,
		domainService:        domainService,
		pathService:          pathService,
		httpRouteBuilder:     httpRouteBuilder,
		trafficPolicyBuilder: trafficPolicyBuilder,
	}
}

func (g *GatewayAPIStrategy) GetName() string {
	return "GatewayAPI"
}

func (g *GatewayAPIStrategy) Reconcile(ctx context.Context, isvc *v1beta1.InferenceService) error {
	if g.ingressConfig.DisableIngressCreation {
		// Nothing is created, and the service's readiness depends on the
		// condition, so it reads True.
		markIngressReady(isvc)
		return g.setStatusEndpoints(isvc)
	}
	ready, err := g.reconcileRoutes(ctx, isvc)
	if g.ingressConfig.PerISVCSubdomain && !ready {
		if weightErr := g.updateRetainedRouteWeights(ctx, isvc); weightErr != nil {
			err = errors.Join(err, weightErr)
		}
	}
	if err != nil {
		return err
	}
	// Each step below writes IngressReady=False itself when it finds a
	// problem; True is written only when none did, so an earlier False of
	// this pass is never overwritten.
	if ready {
		markIngressReady(isvc)
	}
	// Set status URL, Address, and Addresses — all derived from the same builder
	// that produces the HTTPRoutes, so they cannot drift from routing.
	return g.setStatusEndpoints(isvc)
}

// reconcileRoutes writes the HTTPRoute of every routed Component and, when the
// operator declares no traffic intent, the default BackendTrafficPolicy, then
// reads the gateway's answer for each. It reports whether every route is
// programmed and the policy accepted.
func (g *GatewayAPIStrategy) reconcileRoutes(ctx context.Context, isvc *v1beta1.InferenceService) (bool, error) {
	ready, err := g.reconcileComponentHTTPRoutes(ctx, isvc, routedComponents(isvc)...)
	if err != nil {
		return false, err
	}

	routesProgrammed, err := g.checkHTTPRouteStatuses(ctx, isvc, ready)
	if err != nil {
		return false, err
	}
	ready = ready && routesProgrammed

	// The default policy (ConsistentHash on the configured headers) is
	// written only when the operator declares no traffic intent; with an
	// intent the per-service traffic reconciler owns the policy, and two
	// writers of one object would fight on every pass.
	ownsBackendTrafficPolicy := !traffic.Resolve(isvc).HasIntent()
	if ownsBackendTrafficPolicy {
		if err := g.reconcileBackendTrafficPolicy(ctx, isvc); err != nil {
			return false, err
		}
		policyAccepted, err := g.checkBackendTrafficPolicyStatus(ctx, isvc)
		if err != nil {
			return false, err
		}
		ready = ready && policyAccepted
	}
	if ready && g.ingressConfig.PerISVCSubdomain {
		// The router's Service can have an accepted route before it has serving pods.
		if irprojector.RoleDeclared(isvc, v1beta1.RouterComponent) && !builders.RouterCanBackRoute(isvc) {
			markIngressNotReady(isvc, HTTPRouteNotReady, "Waiting for the router to have serving pods")
			return false, nil
		}
		return g.retireComponentRoutes(ctx, isvc)
	}
	return ready, nil
}

// retireComponentRoutes removes only this service's redundant gateway routes,
// after its entrypoint can take over their traffic.
func (g *GatewayAPIStrategy) retireComponentRoutes(ctx context.Context, isvc *v1beta1.InferenceService) (bool, error) {
	owned, unowned, err := traffic.ComponentHTTPRoutes(ctx, g.client, isvc)
	if err != nil {
		return false, err
	}
	if len(owned)+len(unowned) == 0 {
		return true, nil
	}
	serviceRoute := &gatewayapiv1.HTTPRoute{}
	if err := g.client.Get(ctx, client.ObjectKeyFromObject(isvc), serviceRoute); err != nil {
		markIngressNotReady(isvc, HTTPRouteNotReady, fmt.Sprintf("Waiting for HTTPRoute %s", client.ObjectKeyFromObject(isvc)))
		return false, client.IgnoreNotFound(err)
	}
	if len(owned) != 0 {
		if err := g.removeOwnedComponentRoutes(ctx, isvc, serviceRoute, owned, unowned); err != nil {
			return false, err
		}
	}
	var checkListener string
	for _, route := range unowned {
		host, listener := hostnameRoutedToComponent(serviceRoute, route)
		if listener != "" {
			checkListener = listener
			continue
		}
		if host != "" {
			markIngressNotReady(isvc, HTTPRouteBlocked, fmt.Sprintf("HTTPRoute %s matches %s before HTTPRoute %s. Ask the competing route's owner to change its hostname or match",
				client.ObjectKeyFromObject(route), host, client.ObjectKeyFromObject(serviceRoute)))
			return false, nil
		}
	}
	if checkListener != "" {
		markIngressNotReady(isvc, HTTPRouteParentStatusNotAvailable, checkListener)
		return false, nil
	}
	return len(owned) == 0, nil
}

func (g *GatewayAPIStrategy) removeOwnedComponentRoutes(ctx context.Context, isvc *v1beta1.InferenceService, serviceRoute *gatewayapiv1.HTTPRoute, owned, unowned []*gatewayapiv1.HTTPRoute) error {
	ready, err := g.entrypointCanTakeTraffic(ctx, isvc, serviceRoute)
	if err != nil || !ready {
		markIngressNotReady(isvc, HTTPRouteNotReady, "Waiting for the service route to resolve its backends and have ready endpoints")
		return err
	}
	for _, route := range owned {
		if keepsModelTrafficOnService(serviceRoute, route, unowned, entrypointServiceName(isvc)) {
			continue
		}
		err := g.client.Delete(ctx, route, client.Preconditions{UID: &route.UID, ResourceVersion: &route.ResourceVersion})
		if err = client.IgnoreNotFound(err); err != nil {
			return err
		}
	}
	markIngressNotReady(isvc, HTTPRouteNotReady, "Waiting for component routes to disappear from the service hostname")
	return nil
}

// Keep a working route to the model when removing it could send its requests to another backend.
func keepsModelTrafficOnService(service, owned *gatewayapiv1.HTTPRoute, unowned []*gatewayapiv1.HTTPRoute, entrypoint string) bool {
	if len(unowned) == 0 || len(service.Spec.Rules) == 0 || len(owned.Spec.Rules) == 0 ||
		!sets.New(service.Spec.Hostnames...).Equal(sets.New(owned.Spec.Hostnames...)) ||
		!routeParents(service).Equal(routeParents(owned)) {
		return false
	}
	rule := owned.Spec.Rules[0]
	if owned.Name == entrypoint {
		// Both routes use this component's traffic targets. A retry can see the new split on only one route.
		rule.BackendRefs = service.Spec.Rules[0].BackendRefs
	}
	if !equality.Semantic.DeepEqual(service.Spec.Rules[0], rule) {
		return false
	}
	return slices.ContainsFunc(unowned, func(other *gatewayapiv1.HTTPRoute) bool {
		if other.CreationTimestamp.Before(&owned.CreationTimestamp) ||
			other.CreationTimestamp.Equal(&owned.CreationTimestamp) && other.Name < owned.Name {
			return false
		}
		host, pending := hostnameRoutedToComponent(service, other)
		return host != "" || pending != ""
	})
}

type routeParent struct {
	group     gatewayapiv1.Group
	kind      gatewayapiv1.Kind
	namespace gatewayapiv1.Namespace
	name      gatewayapiv1.ObjectName
	section   gatewayapiv1.SectionName
	port      gatewayapiv1.PortNumber
}

// The order of the parents does not change which listeners receive a route.
// An omitted namespace refers to the namespace of the route.
func routeParents(route *gatewayapiv1.HTTPRoute) sets.Set[routeParent] {
	parents := sets.New[routeParent]()
	for _, ref := range route.Spec.ParentRefs {
		parents.Insert(routeParent{
			group:     ptr.Deref(ref.Group, gatewayapiv1.Group(gatewayapiv1.GroupName)),
			kind:      ptr.Deref(ref.Kind, gatewayapiv1.Kind(constants.GatewayKind)),
			namespace: ptr.Deref(ref.Namespace, gatewayapiv1.Namespace(route.Namespace)),
			name:      ref.Name,
			section:   ptr.Deref(ref.SectionName, ""),
			port:      ptr.Deref(ref.Port, 0),
		})
	}
	return parents
}

func (g *GatewayAPIStrategy) entrypointCanTakeTraffic(ctx context.Context, isvc *v1beta1.InferenceService, route *gatewayapiv1.HTTPRoute) (bool, error) {
	if !metav1.IsControlledBy(route, isvc) || !route.DeletionTimestamp.IsZero() || !allParentsResolved(route) {
		return false, nil
	}
	// The first rule is the model entrypoint. A capacity endpoint, when
	// present, has its own rule and does not receive inference requests.
	if len(route.Spec.Rules) == 0 || len(route.Spec.Rules[0].BackendRefs) == 0 {
		return false, nil
	}
	for _, backend := range route.Spec.Rules[0].BackendRefs {
		ready, err := g.backendHasReadyEndpoint(ctx, route.Namespace, backend)
		if err != nil || !ready {
			return false, err
		}
	}
	return true, nil
}

func (g *GatewayAPIStrategy) backendHasReadyEndpoint(ctx context.Context, namespace string, backend gatewayapiv1.HTTPBackendRef) (bool, error) {
	if backend.Port == nil {
		return false, nil
	}
	key := client.ObjectKey{Name: string(backend.Name), Namespace: string(ptr.Deref(backend.Namespace, gatewayapiv1.Namespace(namespace)))}
	service := &corev1.Service{}
	if err := g.client.Get(ctx, key, service); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	index := slices.IndexFunc(service.Spec.Ports, func(port corev1.ServicePort) bool {
		return port.Port == int32(*backend.Port) && (port.Protocol == "" || port.Protocol == corev1.ProtocolTCP)
	})
	if index < 0 {
		return false, nil
	}
	list, err := drain.EndpointSlicesForService(ctx, g.client, key.Namespace, key.Name)
	if err != nil {
		return false, err
	}
	matchesPort := func(port discoveryv1.EndpointPort) bool {
		return matchesServicePort(port, service.Spec.Ports[index])
	}
	readyPod := func(endpoint discoveryv1.Endpoint) bool {
		ref := endpoint.TargetRef
		// A Service can publish a starting pod as ready before it can serve requests.
		return ref != nil && (ref.Kind == "" || ref.Kind == "Pod") &&
			drain.EndpointAvailable(endpoint) && ptr.Deref(endpoint.Conditions.Serving, true)
	}
	for i := range list {
		if slices.ContainsFunc(list[i].Ports, matchesPort) && slices.ContainsFunc(list[i].Endpoints, readyPod) {
			return true, nil
		}
	}
	return false, nil
}

// An EndpointSlice carries the Service port's name and the pod's port number.
// A named target can resolve to a different number on each pod.
func matchesServicePort(port discoveryv1.EndpointPort, servicePort corev1.ServicePort) bool {
	if ptr.Deref(port.Name, "") != servicePort.Name || ptr.Deref(port.Protocol, corev1.ProtocolTCP) != corev1.ProtocolTCP || port.Port == nil {
		return false
	}
	if servicePort.TargetPort.Type == intstr.String {
		return *port.Port > 0
	}
	target := servicePort.TargetPort.IntVal
	if target == 0 {
		target = servicePort.Port
	}
	return *port.Port == target
}

// For equal matches the older route wins. At the same timestamp the service name sorts first.
func hostnameRoutedToComponent(service, component *gatewayapiv1.HTTPRoute) (gatewayapiv1.Hostname, string) {
	if len(service.Spec.Rules) == 0 || len(service.Spec.Rules[0].Matches) == 0 {
		return "", ""
	}
	older := component.CreationTimestamp.Before(&service.CreationTimestamp)
	if !winsModelMatch(component, service.Spec.Rules[0].Matches[0], older) {
		return "", ""
	}
	// Each published address uses the gateway at the same position as its hostname.
	var checkListener string
	for i, host := range service.Spec.Hostnames {
		if i >= len(service.Spec.ParentRefs) || !slices.Contains(component.Spec.Hostnames, host) {
			continue
		}
		matches, listener := componentAcceptedOnGateway(service, component, service.Spec.ParentRefs[i], host)
		if matches {
			return host, ""
		}
		if listener != "" {
			checkListener = listener
		}
	}
	return "", checkListener
}

func winsModelMatch(route *gatewayapiv1.HTTPRoute, model gatewayapiv1.HTTPRouteMatch, older bool) bool {
	// Compare routes that handle every request to the published model path.
	wins := func(m gatewayapiv1.HTTPRouteMatch) bool {
		if m.Method != nil || len(m.Headers) != 0 || len(m.QueryParams) != 0 {
			return false
		}
		if m.Path != nil {
			if m.Path.Value != nil && (model.Path == nil || !ptr.Equal(m.Path.Value, model.Path.Value)) {
				return false
			}
			switch ptr.Deref(m.Path.Type, gatewayapiv1.PathMatchPathPrefix) {
			case gatewayapiv1.PathMatchExact:
				return true
			case gatewayapiv1.PathMatchPathPrefix:
			default:
				return false
			}
		}
		return older
	}
	for _, rule := range route.Spec.Rules {
		if (len(rule.Matches) == 0 && older) || slices.ContainsFunc(rule.Matches, wins) {
			return true
		}
	}
	return false
}

// A parent reports the controller that accepted it. A restricted listener can accept a route for a different hostname.
func componentAcceptedOnGateway(service, route *gatewayapiv1.HTTPRoute, gateway gatewayapiv1.ParentReference, host gatewayapiv1.Hostname) (bool, string) {
	ns := gatewayapiv1.Namespace(route.Namespace)
	controllers := acceptedGatewayControllers(service, gateway)
	var checkListener string
	for _, parent := range route.Status.Parents {
		ref := parent.ParentRef
		if ref.Name != gateway.Name || ptr.Deref(ref.Namespace, ns) != ptr.Deref(gateway.Namespace, ns) ||
			ptr.Deref(ref.Group, gatewayapiv1.Group(gatewayapiv1.GroupName)) != gatewayapiv1.GroupName ||
			ptr.Deref(ref.Kind, gatewayapiv1.Kind(constants.GatewayKind)) != constants.GatewayKind {
			continue
		}
		if !currentAcceptance(parent, route.Generation) || !slices.Contains(controllers, parent.ControllerName) {
			continue
		}
		if len(controllers) > 1 {
			checkListener = fmt.Sprintf("Check which controller manages gateway %s/%s before relying on HTTPRoute %s for %s",
				ptr.Deref(ref.Namespace, ns), ref.Name, client.ObjectKeyFromObject(route), host)
			continue
		}
		if ref.SectionName != nil || ref.Port != nil {
			listener := fmt.Sprintf("gateway %s/%s", ptr.Deref(ref.Namespace, ns), ref.Name)
			if ref.SectionName != nil {
				listener += fmt.Sprintf(" listener %s", *ref.SectionName)
			}
			if ref.Port != nil {
				listener += fmt.Sprintf(" on port %d", *ref.Port)
			}
			checkListener = fmt.Sprintf("Check whether %s serves %s for HTTPRoute %s", listener, host, client.ObjectKeyFromObject(route))
			continue
		}
		return true, ""
	}
	return false, checkListener
}

func acceptedGatewayControllers(route *gatewayapiv1.HTTPRoute, gateway gatewayapiv1.ParentReference) []gatewayapiv1.GatewayController {
	var controllers []gatewayapiv1.GatewayController
	for _, parent := range route.Status.Parents {
		if equality.Semantic.DeepEqual(gateway, parent.ParentRef) && currentAcceptance(parent, route.Generation) &&
			!slices.Contains(controllers, parent.ControllerName) {
			controllers = append(controllers, parent.ControllerName)
		}
	}
	return controllers
}

func currentAcceptance(parent gatewayapiv1.RouteParentStatus, generation int64) bool {
	accepted := meta.FindStatusCondition(parent.Conditions, string(gatewayapiv1.RouteConditionAccepted))
	return accepted != nil && accepted.Status == metav1.ConditionTrue && accepted.ObservedGeneration == generation
}

func allParentsResolved(route *gatewayapiv1.HTTPRoute) bool {
	for _, ref := range route.Spec.ParentRefs {
		accepted, failed := parentAcceptance(route, ref)
		if !accepted || failed != nil {
			return false
		}
		matches := func(parent gatewayapiv1.RouteParentStatus) bool {
			resolved := meta.FindStatusCondition(parent.Conditions, string(gatewayapiv1.RouteConditionResolvedRefs))
			return equality.Semantic.DeepEqual(ref, parent.ParentRef) && resolved != nil &&
				resolved.ObservedGeneration == route.Generation && resolved.Status == metav1.ConditionTrue
		}
		if !slices.ContainsFunc(route.Status.Parents, matches) {
			return false
		}
	}
	return len(route.Spec.ParentRefs) > 0
}

// The entrypoint comes first so its rollout group can be resolved on its own.
func routedComponents(isvc *v1beta1.InferenceService) []string {
	components := []string{builders.TopLevelComponent, builders.EngineComponent}
	if irprojector.RoleDeclared(isvc, v1beta1.RouterComponent) {
		components = append(components, builders.RouterComponent)
	}
	if irprojector.RoleDeclared(isvc, v1beta1.DecoderComponent) {
		components = append(components, builders.DecoderComponent)
	}
	return components
}

// markIngressReady writes IngressReady=True.
func markIngressReady(isvc *v1beta1.InferenceService) {
	isvc.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{
		Type:   v1beta1.IngressReady,
		Status: corev1.ConditionTrue,
	})
}

// markIngressNotReady writes IngressReady=False with the reason and message.
func markIngressNotReady(isvc *v1beta1.InferenceService, reason, message string) {
	isvc.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{
		Type:    v1beta1.IngressReady,
		Status:  corev1.ConditionFalse,
		Reason:  reason,
		Message: message,
	})
}

// setStatusEndpoints derives status.addresses (one entry per gateway the route
// attaches to, tagged with the operator-declared class, plus the cluster-local
// address) from the shared endpoint builder, and projects the two
// backward-compatible fields from it: status.url = the primary gateway endpoint,
// status.address = the cluster-local endpoint. Because all three come from one
// renderer, they cannot disagree with the HTTPRoutes.
func (g *GatewayAPIStrategy) setStatusEndpoints(isvc *v1beta1.InferenceService) error {
	endpoints, err := g.httpRouteBuilder.Endpoints(isvc, isvc.Name)
	if err != nil {
		return err
	}

	addresses := make([]duckv1.Addressable, 0, len(endpoints)+1)
	var primary *knapis.URL
	for _, ep := range endpoints {
		addr := duckv1.Addressable{
			URL: &knapis.URL{Scheme: ep.Scheme, Host: ep.Host, Path: ep.Path},
		}
		if ep.Class != "" {
			addr.Name = ptr.To(ep.Class)
		}
		addresses = append(addresses, addr)
		if ep.Primary {
			primary = addr.URL
		}
	}

	// Cluster-local endpoint (unchanged semantics) — projected to status.address
	// and also listed in status.addresses, tagged "cluster-local".
	clusterLocal := duckv1.Addressable{
		Name: ptr.To(interfaces.ClusterLocalEndpointClass),
		URL: &knapis.URL{
			Scheme: g.ingressConfig.UrlScheme,
			Host:   g.getRawServiceHost(isvc),
		},
	}
	addresses = append(addresses, clusterLocal)

	isvc.Status.Addresses = addresses
	isvc.Status.Address = &duckv1.Addressable{URL: clusterLocal.URL}
	if primary != nil {
		isvc.Status.URL = primary
	}
	return nil
}

// Resolve the routes of a rollout group together. A missing decoder Service
// must leave that group's engine and top-level routes on the same version.
func (g *GatewayAPIStrategy) reconcileComponentHTTPRoutes(ctx context.Context, isvc *v1beta1.InferenceService, components ...string) (bool, error) {
	groups := routeGroups(isvc, components)
	if g.ingressConfig.PerISVCSubdomain {
		// Check all ports and readiness in the entrypoint's rollout group.
		// Only its top-level route owns the host. Other groups can roll independently.
		components = []string{builders.TopLevelComponent}
	}
	routes := make(map[string]*gatewayapiv1.HTTPRoute, len(components))
	ready := true
	var buildErr error
	for _, component := range components {
		// Finish writing the groups whose ports are known even if another group must wait.
		if _, built := routes[component]; !built && buildErr == nil {
			buildErr = g.buildGroupRoutes(ctx, isvc, groups[component], routes)
		}
		route := routes[component]
		if route == nil {
			ready = false
			continue
		}
		current, err := g.applyHTTPRoute(ctx, isvc, component, route)
		if err != nil {
			return false, err
		}
		ready = ready && current
	}
	var portErr *isvcutils.ServicePortError
	if errors.As(buildErr, &portErr) {
		markIngressNotReady(isvc, TargetServicePortNotAvailable, buildErr.Error())
	}
	return ready, buildErr
}

func routeGroups(isvc *v1beta1.InferenceService, components []string) map[string][]string {
	groups := make(map[string][]string, len(components))
	for _, name := range components {
		groups[name] = []string{name}
	}
	spec := rollout.Effective(isvc, rollout.Policies{})
	if spec == nil {
		return groups
	}
	front := v1beta1.EngineComponent
	if irprojector.RoleDeclared(isvc, v1beta1.RouterComponent) {
		front = v1beta1.RouterComponent
	}
	for _, group := range spec.Groups {
		var names []string
		for _, name := range components {
			role := v1beta1.ComponentType(name)
			if name == builders.TopLevelComponent {
				role = front
			}
			if slices.Contains(group.Components, role) {
				names = append(names, name)
			}
		}
		for _, name := range names {
			groups[name] = names
		}
	}
	return groups
}

func (g *GatewayAPIStrategy) buildGroupRoutes(ctx context.Context, isvc *v1beta1.InferenceService, names []string, routes map[string]*gatewayapiv1.HTTPRoute) error {
	built := make([]*gatewayapiv1.HTTPRoute, len(names))
	wait := false
	for i, name := range names {
		route, err := g.desiredHTTPRoute(ctx, isvc, name)
		if err != nil {
			return err
		}
		built[i] = route
		wait = wait || route == nil
	}
	if wait {
		clear(built)
	}
	for i, name := range names {
		routes[name] = built[i]
	}
	return nil
}

// A component route can still serve on its original gateway while the service route waits.
// Keep its address and matches, and send its traffic to the revisions its own group can serve.
func (g *GatewayAPIStrategy) updateRetainedRouteWeights(ctx context.Context, isvc *v1beta1.InferenceService) error {
	retained, err := traffic.OwnedComponentHTTPRoutes(ctx, g.client, isvc)
	if err != nil || len(retained) == 0 {
		return err
	}
	// Building a component's group can set readiness. The service route owns that condition.
	view := isvc.DeepCopy()
	pendingGroups := routeGroups(isvc, routedComponents(isvc))
	desired := make(map[string]*gatewayapiv1.HTTPRoute)
	var errs []error
	for _, route := range retained {
		if !route.DeletionTimestamp.IsZero() || len(route.Spec.Rules) == 0 {
			continue
		}
		component := strings.TrimPrefix(route.Name, isvc.Name+"-")
		if group := pendingGroups[component]; group != nil {
			buildErr := g.buildGroupRoutes(ctx, view, group, desired)
			errs = append(errs, retainedGroupError(isvc, route.Name, buildErr))
			for _, member := range group {
				delete(pendingGroups, member)
			}
		}
		want := desired[component]
		if want == nil || sameRouteBackends(route.Spec.Rules[0].BackendRefs, want.Spec.Rules[0].BackendRefs) {
			continue
		}
		updated := route.DeepCopy()
		// The route writer copies the other owners from the stored route.
		updated.OwnerReferences = []metav1.OwnerReference{*metav1.GetControllerOf(route)}
		updated.Spec.Rules[0].BackendRefs = want.Spec.Rules[0].BackendRefs
		_, err := g.updateHTTPRoute(ctx, view, component, updated, route)
		errs = append(errs, client.IgnoreNotFound(err))
	}
	return errors.Join(errs...)
}

// The Service watch retries a group that needs a port. Other routes and their traffic policy can still update.
func retainedGroupError(isvc *v1beta1.InferenceService, route string, err error) error {
	var portErr *isvcutils.ServicePortError
	if !errors.As(err, &portErr) || !portErr.WaitingForPort() {
		return err
	}
	condition := isvc.Status.GetCondition(v1beta1.IngressReady)
	if condition == nil || condition.Status != corev1.ConditionFalse {
		return nil
	}
	note := fmt.Sprintf("Route %s will keep its current weights until Service %s has a serving port.", route, portErr.Service)
	if !strings.Contains(condition.Message, note) {
		markIngressNotReady(isvc, condition.Reason, strings.TrimSpace(condition.Message+" "+note))
	}
	return nil
}

func (g *GatewayAPIStrategy) applyHTTPRoute(ctx context.Context, isvc *v1beta1.InferenceService, componentType string, httpRoute *gatewayapiv1.HTTPRoute) (bool, error) {
	existing := &gatewayapiv1.HTTPRoute{}
	err := g.client.Get(ctx, types.NamespacedName{Name: httpRoute.Name, Namespace: isvc.Namespace}, existing)
	switch {
	case apierr.IsNotFound(err):
		return g.createHTTPRoute(ctx, isvc, componentType, httpRoute)
	case err != nil:
		return false, err
	}
	if err := g.checkRouteOwner(isvc, existing); err != nil {
		return false, err
	}
	if !existing.DeletionTimestamp.IsZero() {
		markIngressNotReady(isvc, HTTPRouteBlocked, routeDeletionMessage(existing))
		return false, nil
	}
	ready, err := g.updateHTTPRoute(ctx, isvc, componentType, httpRoute, existing)
	if apierr.IsNotFound(err) {
		markIngressNotReady(isvc, HTTPRouteParentStatusNotAvailable, fmt.Sprintf("Waiting for HTTPRoute %s to appear", client.ObjectKeyFromObject(existing)))
		return false, nil
	}
	return ready, err
}

// A component route can have the same name as another service's model route.
func (g *GatewayAPIStrategy) checkRouteOwner(isvc *v1beta1.InferenceService, route *gatewayapiv1.HTTPRoute) error {
	owner := metav1.GetControllerOf(route)
	if owner != nil && owner.UID == isvc.UID {
		return nil
	}
	if !g.ingressConfig.PerISVCSubdomain && owner == nil {
		return nil
	}
	ownerDescription := "it has no controller owner"
	if owner != nil {
		ownerDescription = fmt.Sprintf("its controller is %s %s (UID %s)", owner.Kind, owner.Name, owner.UID)
	}
	message := fmt.Sprintf("InferenceService %s cannot use HTTPRoute %s/%s because %s. Check who manages it and free this route name for the service", isvc.Name, route.Namespace, route.Name, ownerDescription)
	markIngressNotReady(isvc, HTTPRouteNotReady, message)
	return &RouteOwnershipError{message: message}
}

// desiredHTTPRoute asks the builder for the Component's route and sets the
// service as its controller. A Component that cannot back a route yet writes
// IngressReady=False and yields no route and no error.
func (g *GatewayAPIStrategy) desiredHTTPRoute(ctx context.Context, isvc *v1beta1.InferenceService, componentType string) (*gatewayapiv1.HTTPRoute, error) {
	desired, err := g.httpRouteBuilder.BuildHTTPRoute(ctx, isvc, componentType)
	var notReady *interfaces.ComponentNotReadyError
	if errors.As(err, &notReady) {
		markIngressNotReady(isvc, "ComponentNotReady", fmt.Sprintf("%s component not ready for HTTPRoute creation", componentType))
		klog.V(1).InfoS("Component not ready; HTTPRoute not built", "isvc", isvc.Name, "component", componentType)
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	// A builder that hands back no route without saying why broke its
	// contract; refuse it instead of dereferencing a nil route below.
	httpRoute, ok := desired.(*gatewayapiv1.HTTPRoute)
	if !ok || httpRoute == nil {
		return nil, fmt.Errorf("builder returned %T for the %s HTTPRoute, expected a non-nil *gatewayapiv1.HTTPRoute", desired, componentType)
	}

	if err := controllerutil.SetControllerReference(isvc, httpRoute, g.scheme); err != nil {
		return nil, fmt.Errorf("failed to set controller reference for %s HttpRoute %s: %w", componentType, httpRoute.Name, err)
	}
	return httpRoute, nil
}

// createHTTPRoute creates a route the cache does not hold. A route created
// this pass, or one the cache-backed client cannot see yet (AlreadyExists on
// a NotFound Get means the informer lags the server), has no verified gateway
// status, so it does not count toward IngressReady=True this pass; the
// HTTPRoute watch re-enqueues the service once the route is observed.
func (g *GatewayAPIStrategy) createHTTPRoute(ctx context.Context, isvc *v1beta1.InferenceService, componentType string, httpRoute *gatewayapiv1.HTTPRoute) (bool, error) {
	if err := g.client.Create(ctx, httpRoute); err != nil && !apierr.IsAlreadyExists(err) {
		return false, fmt.Errorf("failed to create %s HttpRoute %s: %w", componentType, httpRoute.Name, err)
	}
	markIngressNotReady(isvc, HTTPRouteParentStatusNotAvailable, fmt.Sprintf("%s HTTPRoute awaiting gateway programming", componentType))
	return false, nil
}

// updateHTTPRoute rewrites a stored route whose spec differs from the desired
// one. The stored parent status describes the previous route generation, so
// a rewritten route does not count as accepted; the HTTPRoute watch
// re-enqueues the service after the gateway reports on the new generation.
func (g *GatewayAPIStrategy) updateHTTPRoute(ctx context.Context, isvc *v1beta1.InferenceService, componentType string, httpRoute, existing *gatewayapiv1.HTTPRoute) (bool, error) {
	// The desired route already has the service's controller reference.
	// Keep the references to other owners when writing the new spec.
	for _, owner := range existing.OwnerReferences {
		if owner.UID != isvc.UID {
			httpRoute.OwnerReferences = append(httpRoute.OwnerReferences, owner)
		}
	}
	httpRoute.ResourceVersion = existing.ResourceVersion
	// Do a dry-run update to avoid diffs generated by default values.
	if err := g.client.Update(ctx, httpRoute, client.DryRunAll); err != nil {
		return false, fmt.Errorf("failed to perform dry-run update for %s HttpRoute %s: %w", componentType, httpRoute.Name, err)
	}
	if g.semanticHttpRouteEquals(httpRoute, existing) {
		return true, nil
	}
	if err := g.client.Update(ctx, httpRoute); err != nil {
		return false, fmt.Errorf("failed to update %s HttpRoute %s: %w", componentType, httpRoute.Name, err)
	}
	markIngressNotReady(isvc, HTTPRouteParentStatusNotAvailable, fmt.Sprintf("%s HTTPRoute awaiting gateway reprogramming", componentType))
	return false, nil
}

// reconcileBackendTrafficPolicy creates the default policy or rewrites the
// stored one to the desired spec.
func (g *GatewayAPIStrategy) reconcileBackendTrafficPolicy(ctx context.Context, isvc *v1beta1.InferenceService) error {
	policy := g.trafficPolicyBuilder.Build(isvc)

	if err := controllerutil.SetControllerReference(isvc, policy, g.scheme); err != nil {
		return fmt.Errorf("failed to set controller reference for BackendTrafficPolicy %s: %w", isvc.Name, err)
	}

	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(builders.BackendTrafficPolicyGVK)
	err := g.client.Get(ctx, types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, existing)
	switch {
	case apierr.IsNotFound(err):
		if err := g.client.Create(ctx, policy); err != nil {
			return fmt.Errorf("failed to create BackendTrafficPolicy %s: %w", isvc.Name, err)
		}
		return nil
	case err != nil:
		return err
	}
	policy.SetResourceVersion(existing.GetResourceVersion())
	if err := g.client.Update(ctx, policy); err != nil {
		return fmt.Errorf("failed to update BackendTrafficPolicy %s: %w", isvc.Name, err)
	}
	return nil
}

// checkHTTPRouteStatuses returns ready=false (with IngressReady=False set)
// when any existing HTTPRoute has not been programmed by its gateway yet.
func (g *GatewayAPIStrategy) checkHTTPRouteStatuses(ctx context.Context, isvc *v1beta1.InferenceService, allRoutesCurrent bool) (bool, error) {
	names := traffic.PublishedHTTPRoutes(isvc, g.ingressConfig,
		irprojector.RoleDeclared(isvc, v1beta1.DecoderComponent), irprojector.RoleDeclared(isvc, v1beta1.RouterComponent))
	for _, name := range names {
		httpRoute := &gatewayapiv1.HTTPRoute{}
		if err := g.client.Get(ctx, types.NamespacedName{
			Name:      name,
			Namespace: isvc.Namespace,
		}, httpRoute); err != nil {
			if apierr.IsNotFound(err) {
				// A route seen during the update can disappear before this read.
				// A route skipped or created this pass already has a waiting condition.
				if allRoutesCurrent {
					key := client.ObjectKey{Namespace: isvc.Namespace, Name: name}
					markIngressNotReady(isvc, HTTPRouteParentStatusNotAvailable, fmt.Sprintf("Waiting for HTTPRoute %s to appear", key))
					return false, nil
				}
				continue
			}
			return false, err
		}

		if err := g.checkRouteOwner(isvc, httpRoute); err != nil {
			return false, err
		}
		if ready, reason, message := g.isHTTPRouteReady(httpRoute); !ready {
			detail := *message
			if httpRoute.DeletionTimestamp.IsZero() {
				detail = fmt.Sprintf("%s %s", g.getComponentType(name, isvc), detail)
			}
			markIngressNotReady(isvc, *reason, detail)
			return false, nil
		}
	}
	return true, nil
}

// checkBackendTrafficPolicyStatus returns ready=false (with
// IngressReady=False set) when the default BTP reports a False condition.
func (g *GatewayAPIStrategy) checkBackendTrafficPolicyStatus(ctx context.Context, isvc *v1beta1.InferenceService) (bool, error) {
	policy := &unstructured.Unstructured{}
	policy.SetGroupVersionKind(builders.BackendTrafficPolicyGVK)
	if err := g.client.Get(ctx, types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, policy); err != nil {
		if apierr.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}

	status, ok := policy.Object["status"].(map[string]interface{})
	if !ok {
		return true, nil
	}
	conditions, ok := status["conditions"].([]interface{})
	if !ok {
		return true, nil
	}
	for _, c := range conditions {
		cond, ok := c.(map[string]interface{})
		if !ok {
			continue
		}
		if cond["status"] == "False" {
			reason, _ := cond["reason"].(string)
			message, _ := cond["message"].(string)
			markIngressNotReady(isvc, reason, fmt.Sprintf("BackendTrafficPolicy: %s", message))
			return false, nil
		}
	}
	return true, nil
}

// getRawServiceHost is the in-cluster hostname of the Service that fronts
// the InferenceService: the router's when one is declared, else the engine's
// ("<isvc>-engine", constants.EngineServiceName). The domain suffix comes
// from ingress.clusterDomain.
func (g *GatewayAPIStrategy) getRawServiceHost(isvc *v1beta1.InferenceService) string {
	return constants.ServiceHostname(entrypointServiceName(isvc), isvc.Namespace, g.ingressConfig.ClusterDomain)
}

func entrypointServiceName(isvc *v1beta1.InferenceService) string {
	if irprojector.RoleDeclared(isvc, v1beta1.RouterComponent) {
		return constants.RouterServiceName(isvc.Name)
	}
	return constants.EngineServiceName(isvc.Name)
}

// The Gateway API fills an omitted backend group with the core API group and an omitted weight with one.
func sameRouteBackends(stored, desired []gatewayapiv1.HTTPBackendRef) bool {
	return slices.EqualFunc(stored, desired, func(have, want gatewayapiv1.HTTPBackendRef) bool {
		if want.Group == nil && have.Group != nil && *have.Group == corev1.GroupName {
			have.Group = nil
		}
		if want.Weight == nil && have.Weight != nil && *have.Weight == 1 {
			have.Weight = nil
		}
		return equality.Semantic.DeepEqual(have, want)
	})
}

func (g *GatewayAPIStrategy) semanticHttpRouteEquals(desired, existing *gatewayapiv1.HTTPRoute) bool {
	return equality.Semantic.DeepEqual(desired.Spec, existing.Spec)
}

func routeDeletionMessage(route *gatewayapiv1.HTTPRoute) string {
	return fmt.Sprintf("Waiting for HTTPRoute %s to finish deleting so OME can create its replacement", client.ObjectKeyFromObject(route))
}

// isHTTPRouteReady checks that every configured parent has accepted the
// current HTTPRoute generation and has no current False condition.
func (g *GatewayAPIStrategy) isHTTPRouteReady(httpRoute *gatewayapiv1.HTTPRoute) (bool, *string, *string) {
	if httpRoute != nil && !httpRoute.DeletionTimestamp.IsZero() {
		return false, ptr.To(HTTPRouteBlocked), ptr.To(routeDeletionMessage(httpRoute))
	}
	if httpRoute == nil || len(httpRoute.Spec.ParentRefs) == 0 || len(httpRoute.Status.Parents) == 0 {
		return false, ptr.To(HTTPRouteParentStatusNotAvailable), ptr.To(HTTPRouteNotReady)
	}
	for _, parentRef := range httpRoute.Spec.ParentRefs {
		accepted, failed := parentAcceptance(httpRoute, parentRef)
		if failed != nil {
			return false, &failed.Reason, &failed.Message
		}
		if !accepted {
			return false, ptr.To(HTTPRouteParentStatusNotAvailable), ptr.To(HTTPRouteNotReady)
		}
	}
	return true, nil, nil
}

// parentAcceptance reads one parent's answer for the route's current
// generation: the first False condition it reports, else whether it reports
// the route Accepted. Conditions for an older generation say nothing.
func parentAcceptance(httpRoute *gatewayapiv1.HTTPRoute, parentRef gatewayapiv1.ParentReference) (accepted bool, failed *metav1.Condition) {
	for _, parentStatus := range httpRoute.Status.Parents {
		if !equality.Semantic.DeepEqual(parentRef, parentStatus.ParentRef) {
			continue
		}
		for i := range parentStatus.Conditions {
			condition := &parentStatus.Conditions[i]
			if condition.ObservedGeneration != httpRoute.Generation {
				continue
			}
			if condition.Status == metav1.ConditionFalse {
				return false, condition
			}
			if condition.Type == string(gatewayapiv1.RouteConditionAccepted) &&
				condition.Status == metav1.ConditionTrue {
				accepted = true
			}
		}
	}
	return accepted, nil
}

// getComponentType returns the component type name for display purposes.
// Engine HTTPRoute is "<isvc>-engine", top-level is "<isvc>".
func (g *GatewayAPIStrategy) getComponentType(name string, isvc *v1beta1.InferenceService) string {
	switch name {
	case constants.EngineServiceName(isvc.Name): // "<isvc>-engine"
		return "Engine"
	case isvc.Name + "-router":
		return "Router"
	case isvc.Name + "-decoder":
		return "Decoder"
	case isvc.Name:
		return "TopLevel"
	default:
		return "Component"
	}
}
