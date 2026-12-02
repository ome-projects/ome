package endpoint

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"sort"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

const (
	// GatewayAPITrafficMapPublisherName is the durable publisher identity stored
	// in each TrafficMap cleanup journal.
	GatewayAPITrafficMapPublisherName = "gatewayapi"

	gatewayAPIHTTPRouteClaimPrefix = "v1:httproute:"
	gatewayAPIHTTPRouteKind        = "HTTPRoute"

	// Gateway API limits one HTTPRoute rule to 16 backendRefs.
	maxGatewayAPIBackendRefs = 16
	// Gateway API constrains each backendRef weight to this upper bound.
	maxGatewayAPIBackendWeight int32 = 1_000_000
)

// GatewayAPITrafficMapPublisher realizes TrafficMaps through the portable
// Gateway API resources managed by GatewayAPIPublisher. It is a separate type
// because the TrafficMap and legacy endpoint lifecycles have different cleanup
// contracts.
type GatewayAPITrafficMapPublisher struct {
	publisher *GatewayAPIPublisher
}

var _ TrafficMapPublisher = (*GatewayAPITrafficMapPublisher)(nil)
var _ trafficMapPublisherPreflighter = (*GatewayAPITrafficMapPublisher)(nil)

// NewGatewayAPITrafficMapPublisher constructs the TrafficMap-owned Gateway API
// adapter. The client addresses the cluster that hosts the shared Gateway.
func NewGatewayAPITrafficMapPublisher(
	c client.Client,
	apiReader client.Reader,
	cfg Config,
	opts ...GatewayAPIPublisherOption,
) *GatewayAPITrafficMapPublisher {
	cfg.Labels = maps.Clone(cfg.Labels)
	gatewayOptions := append([]GatewayAPIPublisherOption(nil), opts...)
	gatewayOptions = append(gatewayOptions, WithGatewayAPIReader(apiReader))
	gatewayOptions = append(gatewayOptions, withStrictResourceOwnership())
	gatewayOptions = append(gatewayOptions, withTrafficMapBackendNaming())
	return &GatewayAPITrafficMapPublisher{
		publisher: NewGatewayAPIPublisher(c, cfg, gatewayOptions...),
	}
}

// Name implements TrafficMapPublisher.
func (p *GatewayAPITrafficMapPublisher) Name() string {
	return GatewayAPITrafficMapPublisherName
}

// Stateful implements TrafficMapPublisher.
func (*GatewayAPITrafficMapPublisher) Stateful() bool { return true }

// ResolveOptions implements TrafficMapPublisher. Gateway selection and backend
// behavior are installation-wide Config, so an InferenceService cannot alter
// the target scope through publisher options.
func (*GatewayAPITrafficMapPublisher) ResolveOptions(global, inline map[string]string) (map[string]string, error) {
	if len(inline) != 0 {
		return nil, unsupportedGatewayAPIOptions("per-InferenceService", inline)
	}
	if len(global) != 0 {
		return nil, unsupportedGatewayAPIOptions("global", global)
	}
	return map[string]string{}, nil
}

func unsupportedGatewayAPIOptions(scope string, options map[string]string) error {
	keys := make([]string, 0, len(options))
	for key := range options {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return fmt.Errorf("Gateway API publisher does not accept %s options: %s", scope, strings.Join(keys, ", "))
}

type gatewayAPITrafficMapPlan struct {
	owner    *v1beta1.InferenceService
	target   Target
	routeKey types.NamespacedName
	publish  bool
}

func (p *gatewayAPITrafficMapPlan) Claims() []string {
	if p == nil {
		return nil
	}
	return []string{gatewayAPIHTTPRouteClaim(p.routeKey)}
}

// Plan claims the service's route even when the publisher is off or the service
// has no global host. Apply uses the owner and weights as they were when Plan ran.
func (p *GatewayAPITrafficMapPublisher) Plan(
	owner *v1beta1.InferenceService,
	trafficMap *v1beta1.TrafficMap,
	effectiveOptions map[string]string,
) (TrafficMapPublishPlan, error) {
	if p == nil || p.publisher == nil {
		return nil, errors.New("Gateway API publisher is not configured")
	}
	if err := checkTrafficMapPlanInputs(owner, trafficMap, effectiveOptions); err != nil {
		return nil, err
	}
	ownerCopy := owner.DeepCopy()
	routeKey := p.configuredRouteKey(ownerCopy)
	if err := validateGatewayAPIRouteKey(routeKey); err != nil {
		return nil, err
	}
	target, err := p.publicationTarget(ownerCopy, trafficMap.Spec.Entries)
	if err != nil {
		return nil, err
	}
	return &gatewayAPITrafficMapPlan{
		owner:    ownerCopy,
		target:   target,
		routeKey: routeKey,
		publish:  target.GlobalHost != "",
	}, nil
}

// configuredRouteKey uses the configured namespace for the route, or the
// service's namespace when the configuration leaves it empty.
func (p *GatewayAPITrafficMapPublisher) configuredRouteKey(owner *v1beta1.InferenceService) types.NamespacedName {
	return types.NamespacedName{
		Namespace: p.publisher.routeNamespace(owner),
		Name:      p.publisher.routeName(owner),
	}
}

// publicationTarget keeps the map's weights, including zero. Only a service
// with a global host needs valid backends to publish.
func (p *GatewayAPITrafficMapPublisher) publicationTarget(owner *v1beta1.InferenceService, entries []v1beta1.TrafficMapEntry) (Target, error) {
	globalHost, err := p.publishHost(owner)
	if err != nil {
		return Target{}, err
	}
	target := Target{GlobalHost: globalHost, WeightsAuthoritative: true}
	if globalHost == "" {
		return target, nil
	}
	if err := p.checkPublishInputs(owner, globalHost, len(entries)); err != nil {
		return Target{}, err
	}
	target.Clusters, err = p.servingClusters(owner, entries)
	return target, err
}

// checkTrafficMapPlanInputs refuses a missing owner or TrafficMap, options the
// publisher does not read, an owner whose key cannot label its resources or
// that still carries the endpoint finalizer, and a TrafficMap that names
// another service.
func checkTrafficMapPlanInputs(owner *v1beta1.InferenceService, trafficMap *v1beta1.TrafficMap, effectiveOptions map[string]string) error {
	if owner == nil {
		return errors.New("InferenceService owner must not be nil")
	}
	if trafficMap == nil {
		return errors.New("TrafficMap must not be nil")
	}
	if len(effectiveOptions) != 0 {
		return unsupportedGatewayAPIOptions("effective", effectiveOptions)
	}
	ownerKey := client.ObjectKeyFromObject(owner)
	if err := validateGatewayAPISourceKey(ownerKey); err != nil {
		return err
	}
	if slices.Contains(owner.Finalizers, EndpointFinalizer) {
		return fmt.Errorf(
			"InferenceService %s still has legacy endpoint finalizer %q; complete its cleanup before publishing its TrafficMap",
			ownerKey, EndpointFinalizer,
		)
	}
	if trafficMap.Namespace != owner.Namespace || trafficMap.Name != owner.Name || trafficMap.Spec.Service != owner.Name {
		return fmt.Errorf("TrafficMap %s/%s does not identify InferenceService %s/%s",
			trafficMap.Namespace, trafficMap.Name, owner.Namespace, owner.Name)
	}
	return nil
}

// publishHost is the global host the owner publishes under, or "" when the
// publisher is off or the owner has no host, which removes the publication.
func (p *GatewayAPITrafficMapPublisher) publishHost(owner *v1beta1.InferenceService) (string, error) {
	if !p.publisher.config.IsEnabled() {
		return "", nil
	}
	return p.publisher.config.GlobalHostFor(owner)
}

// checkPublishInputs refuses a global host that is not a DNS name, a publisher
// config or label set the resources cannot carry, and more entries than one
// HTTPRoute rule holds.
func (p *GatewayAPITrafficMapPublisher) checkPublishInputs(owner *v1beta1.InferenceService, globalHost string, entryCount int) error {
	if err := validateGatewayAPIHostname(globalHost, true); err != nil {
		return fmt.Errorf("global hostname: %w", err)
	}
	if err := validateGatewayAPIPublishConfig(p.publisher.config); err != nil {
		return err
	}
	if err := validateGatewayAPIResourceLabels(p.publisher.baseLabels(owner)); err != nil {
		return err
	}
	if entryCount > maxGatewayAPIBackendRefs {
		return fmt.Errorf("TrafficMap has %d entries, Gateway API HTTPRoute rules support at most %d backendRefs",
			entryCount, maxGatewayAPIBackendRefs)
	}
	return nil
}

// servingClusters turns the TrafficMap's entries into serving clusters sorted
// by cluster name. It refuses an entry no backend can be built for, and a
// cluster or a backend Service name that two entries share.
func (p *GatewayAPITrafficMapPublisher) servingClusters(owner *v1beta1.InferenceService, entries []v1beta1.TrafficMapEntry) ([]ServingCluster, error) {
	clusters := make([]ServingCluster, 0, len(entries))
	seenClusters := make(map[string]struct{}, len(entries))
	seenServices := make(map[string]string, len(entries))
	for _, entry := range entries {
		if err := checkEntryCluster(entry.Cluster); err != nil {
			return nil, err
		}
		if _, duplicate := seenClusters[entry.Cluster]; duplicate {
			return nil, fmt.Errorf("TrafficMap contains more than one entry for cluster %q", entry.Cluster)
		}
		seenClusters[entry.Cluster] = struct{}{}
		backendHost, err := entryBackendHost(entry)
		if err != nil {
			return nil, err
		}
		serviceName, err := p.entryServiceName(owner, entry.Cluster)
		if err != nil {
			return nil, err
		}
		if otherCluster, duplicate := seenServices[serviceName]; duplicate {
			return nil, fmt.Errorf("TrafficMap entries %q and %q generate the same backend Service name %q",
				otherCluster, entry.Cluster, serviceName)
		}
		seenServices[serviceName] = entry.Cluster
		clusters = append(clusters, ServingCluster{
			Cluster:     entry.Cluster,
			BackendHost: backendHost,
			Weight:      entry.Weight,
		})
	}
	sortServingClusters(clusters)
	return clusters, nil
}

// checkEntryCluster refuses an entry with no cluster or with a cluster name
// that is not a DNS subdomain.
func checkEntryCluster(cluster string) error {
	if cluster == "" {
		return errors.New("TrafficMap entry cluster must not be empty")
	}
	if problems := validation.IsDNS1123Subdomain(cluster); len(problems) != 0 {
		return fmt.Errorf("TrafficMap entry cluster %q is invalid: %s",
			cluster, strings.Join(problems, "; "))
	}
	return nil
}

// entryBackendHost is the bare hostname of an entry's endpoint. An entry with
// no endpoint, a weight outside the backendRef range or a host that is not a
// DNS name is refused.
func entryBackendHost(entry v1beta1.TrafficMapEntry) (string, error) {
	if entry.Endpoint == nil || entry.Endpoint.Host == "" {
		return "", fmt.Errorf("TrafficMap entry %q has no valid endpoint", entry.Cluster)
	}
	if entry.Weight < 0 || entry.Weight > maxGatewayAPIBackendWeight {
		return "", fmt.Errorf("TrafficMap entry %q weight %d must be between 0 and %d",
			entry.Cluster, entry.Weight, maxGatewayAPIBackendWeight)
	}
	backendHost := hostOnly(entry.Endpoint.Host)
	if err := validateGatewayAPIHostname(backendHost, false); err != nil {
		return "", fmt.Errorf("TrafficMap entry %q backend hostname: %w", entry.Cluster, err)
	}
	return backendHost, nil
}

// entryServiceName is the backend Service name of one cluster, refused when it
// is not a DNS label or when its labels are not valid.
func (p *GatewayAPITrafficMapPublisher) entryServiceName(owner *v1beta1.InferenceService, cluster string) (string, error) {
	serviceName := p.publisher.serviceName(owner, cluster)
	if problems := validation.IsDNS1035Label(serviceName); len(problems) != 0 {
		return "", fmt.Errorf("TrafficMap entry %q generates invalid backend Service name %q: %s",
			cluster, serviceName, strings.Join(problems, "; "))
	}
	if err := validateGatewayAPIResourceLabels(p.publisher.serviceLabels(owner, cluster)); err != nil {
		return "", fmt.Errorf("TrafficMap entry %q: %w", cluster, err)
	}
	return serviceName, nil
}

// Preflight rejects an HTTPRoute hostname collision before Drain or Apply can
// change external state. The shared Gateway is a semantic target: two distinct
// catch-all routes for the same hostname are resolved by route precedence, not
// combined, so allowing both would silently leave one TrafficMap ineffective.
func (p *GatewayAPITrafficMapPublisher) Preflight(ctx context.Context, plan TrafficMapPublishPlan) error {
	if p == nil || p.publisher == nil {
		return errors.New("Gateway API publisher is not configured")
	}
	gatewayPlan, ok := plan.(*gatewayAPITrafficMapPlan)
	if !ok || gatewayPlan == nil || gatewayPlan.owner == nil {
		return fmt.Errorf("Gateway API publisher received plan of type %T", plan)
	}
	if !gatewayPlan.publish {
		return nil
	}
	if err := p.publisher.validateIO(); err != nil {
		return err
	}
	if err := p.checkDesiredRoute(ctx, gatewayPlan); err != nil {
		return err
	}
	if err := p.checkHostnameFree(ctx, gatewayPlan); err != nil {
		return err
	}
	if err := p.publisher.preflightResourceKeys(ctx, gatewayPlan.owner, gatewayPlan.target); err != nil {
		var ownership *gatewayResourceOwnershipError
		if errors.As(err, &ownership) {
			return &terminalPublisherError{err: ownership}
		}
		return err
	}
	return nil
}

// checkDesiredRoute reads the HTTPRoute at the plan's key: absent is free,
// another source's is a terminal refusal, and this source's must not be
// terminating.
func (p *GatewayAPITrafficMapPublisher) checkDesiredRoute(ctx context.Context, gatewayPlan *gatewayAPITrafficMapPlan) error {
	desiredRoute := &gatewayapiv1.HTTPRoute{}
	err := p.publisher.apiReader.Get(ctx, gatewayPlan.routeKey, desiredRoute)
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		return fmt.Errorf("read desired global HTTPRoute %s: %w", gatewayPlan.routeKey, err)
	case !p.publisher.ownsResource(desiredRoute, gatewayPlan.owner):
		return &terminalPublisherError{err: fmt.Errorf(
			"global HTTPRoute %s belongs to another source", gatewayPlan.routeKey)}
	}
	return requireActiveGatewayResource(desiredRoute, "HTTPRoute")
}

// checkHostnameFree lists every HTTPRoute and refuses, terminally, one at the
// plan's own key that another source owns, or one elsewhere that already
// publishes the plan's hostname on the shared Gateway. The route at the
// plan's key is never excused by its name alone: an unrelated object there
// is a collision even when its hostname differs.
func (p *GatewayAPITrafficMapPublisher) checkHostnameFree(ctx context.Context, gatewayPlan *gatewayAPITrafficMapPlan) error {
	routes := &gatewayapiv1.HTTPRouteList{}
	if err := p.publisher.apiReader.List(ctx, routes); err != nil {
		return fmt.Errorf("list HTTPRoutes for Gateway hostname ownership: %w", err)
	}
	gatewayKey := effectiveGatewayAPIKey(p.publisher.config.GlobalGateway, gatewayPlan.routeKey.Namespace)
	for i := range routes.Items {
		route := &routes.Items[i]
		routeKey := client.ObjectKeyFromObject(route)
		if routeKey == gatewayPlan.routeKey {
			if !p.publisher.ownsResource(route, gatewayPlan.owner) {
				return &terminalPublisherError{err: fmt.Errorf(
					"global HTTPRoute %s belongs to another source", routeKey)}
			}
			continue
		}
		if gatewayAPIHTTPRoutePublishes(route, gatewayKey, gatewayPlan.target.GlobalHost) {
			return &terminalPublisherError{err: fmt.Errorf(
				"Gateway hostname %q on %s is already published by HTTPRoute %s",
				gatewayPlan.target.GlobalHost, gatewayKey, routeKey)}
		}
	}
	return nil
}

func effectiveGatewayAPIKey(globalGateway, routeNamespace string) types.NamespacedName {
	namespace, name := splitGatewayRef(globalGateway)
	if namespace == "" {
		namespace = routeNamespace
	}
	return types.NamespacedName{Namespace: namespace, Name: name}
}

// gatewayAPIHTTPRoutePublishes reports whether the route publishes the
// hostname on the gateway: one of the route's hostnames is the hostname, and
// one of its parent references names the gateway.
func gatewayAPIHTTPRoutePublishes(
	route *gatewayapiv1.HTTPRoute,
	gatewayKey types.NamespacedName,
	hostname string,
) bool {
	if route == nil {
		return false
	}
	return routeListsHostname(route, hostname) && routeReferencesGateway(route, gatewayKey)
}

// routeListsHostname matches hostnames exactly, including any wildcard characters.
func routeListsHostname(route *gatewayapiv1.HTTPRoute, hostname string) bool {
	for _, candidate := range route.Spec.Hostnames {
		if string(candidate) == hostname {
			return true
		}
	}
	return false
}

// routeReferencesGateway reports whether one of the route's parent references
// names the gateway with the Gateway API group and the Gateway kind.
func routeReferencesGateway(route *gatewayapiv1.HTTPRoute, gatewayKey types.NamespacedName) bool {
	for _, parent := range route.Spec.ParentRefs {
		if parentReferenceTargetsGateway(parent, route.Namespace, gatewayKey) {
			return true
		}
	}
	return false
}

// parentReferenceTargetsGateway matches the gateway's name and namespace.
// An omitted group or kind uses its Gateway API default. A supplied value
// must match that default. An empty namespace uses the route's namespace.
func parentReferenceTargetsGateway(parent gatewayapiv1.ParentReference, routeNamespace string, gatewayKey types.NamespacedName) bool {
	if parent.Group != nil && *parent.Group != gatewayapiv1.Group(gatewayapiv1.GroupVersion.Group) {
		return false
	}
	if parent.Kind != nil && *parent.Kind != gatewayapiv1.Kind(constants.GatewayKind) {
		return false
	}
	namespace := routeNamespace
	if parent.Namespace != nil && *parent.Namespace != "" {
		namespace = string(*parent.Namespace)
	}
	return (types.NamespacedName{Namespace: namespace, Name: string(parent.Name)}) == gatewayKey
}

// Drain implements TrafficMapPublisher. Retired routes remain claimed and
// explicitly carry zero weights until final cleanup.
func (p *GatewayAPITrafficMapPublisher) Drain(
	ctx context.Context,
	sourceKey types.NamespacedName,
	claims []string,
) error {
	if p == nil || p.publisher == nil {
		return errors.New("Gateway API publisher is not configured")
	}
	if err := validateGatewayAPISourceKey(sourceKey); err != nil {
		return fmt.Errorf("validate Gateway API drain source: %w", err)
	}
	routeKeys, err := validateGatewayAPIHTTPRouteClaims(claims)
	if err != nil {
		return fmt.Errorf("validate stale Gateway API route claims: %w", err)
	}
	var errs []error
	for _, routeKey := range routeKeys {
		if err := p.publisher.zeroClaimedHTTPRoute(ctx, routeKey, sourceKey); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Apply implements TrafficMapPublisher.
func (p *GatewayAPITrafficMapPublisher) Apply(
	ctx context.Context,
	plan TrafficMapPublishPlan,
) (TrafficMapPublishResult, error) {
	gatewayPlan, err := p.gatewayPlanWithOwner(plan)
	if err != nil {
		return TrafficMapPublishResult{}, err
	}
	if err := p.validateConfiguredRouteClaim(gatewayPlan); err != nil {
		return TrafficMapPublishResult{}, err
	}
	if !gatewayPlan.publish {
		return p.removePlannedRoute(ctx, gatewayPlan)
	}
	return p.publishPlannedRoute(ctx, gatewayPlan)
}

// gatewayPlanWithOwner requires a configured publisher and a Gateway API plan with a service owner.
func (p *GatewayAPITrafficMapPublisher) gatewayPlanWithOwner(plan TrafficMapPublishPlan) (*gatewayAPITrafficMapPlan, error) {
	if p == nil || p.publisher == nil {
		return nil, errors.New("Gateway API publisher is not configured")
	}
	gatewayPlan, ok := plan.(*gatewayAPITrafficMapPlan)
	if !ok || gatewayPlan == nil || gatewayPlan.owner == nil {
		return nil, fmt.Errorf("Gateway API publisher received plan of type %T", plan)
	}
	return gatewayPlan, nil
}

// validateConfiguredRouteClaim requires the plan to claim exactly the route this publisher would create for its owner.
func (p *GatewayAPITrafficMapPublisher) validateConfiguredRouteClaim(gatewayPlan *gatewayAPITrafficMapPlan) error {
	claims, err := validateGatewayAPIHTTPRouteClaims(gatewayPlan.Claims())
	if err != nil {
		return fmt.Errorf("validate Gateway API plan claim: %w", err)
	}
	if len(claims) != 1 || claims[0] != gatewayPlan.routeKey {
		return errors.New("Gateway API plan does not contain its route claim")
	}
	expectedRouteKey := p.configuredRouteKey(gatewayPlan.owner)
	if expectedRouteKey != gatewayPlan.routeKey {
		return fmt.Errorf(
			"Gateway API plan route %s does not match configured route %s", gatewayPlan.routeKey, expectedRouteKey)
	}
	return nil
}

// removePlannedRoute keeps the backing resources until the API confirms the HTTPRoute is gone.
func (p *GatewayAPITrafficMapPublisher) removePlannedRoute(
	ctx context.Context,
	gatewayPlan *gatewayAPITrafficMapPlan,
) (TrafficMapPublishResult, error) {
	sourceKey := client.ObjectKeyFromObject(gatewayPlan.owner)
	if err := p.publisher.deleteClaimedHTTPRoute(ctx, gatewayPlan.routeKey, sourceKey); err != nil {
		return TrafficMapPublishResult{}, err
	}
	if err := p.publisher.deleteSourceResources(ctx, gatewayPlan.routeKey.Namespace, sourceKey); err != nil {
		return TrafficMapPublishResult{}, err
	}
	return TrafficMapPublishResult{Withdrawn: true}, nil
}

// publishPlannedRoute gives the backend its own copy of the owner and target so the plan can be applied again.
func (p *GatewayAPITrafficMapPublisher) publishPlannedRoute(
	ctx context.Context,
	gatewayPlan *gatewayAPITrafficMapPlan,
) (TrafficMapPublishResult, error) {
	target := cloneGatewayAPITarget(gatewayPlan.target)
	if err := p.publisher.Publish(ctx, gatewayPlan.owner.DeepCopy(), target); err != nil {
		return TrafficMapPublishResult{}, err
	}
	return TrafficMapPublishResult{GatewayRef: &v1beta1.TrafficMapGatewayRef{
		Group:     gatewayapiv1.GroupVersion.Group,
		Kind:      gatewayAPIHTTPRouteKind,
		Namespace: gatewayPlan.routeKey.Namespace,
		Name:      gatewayPlan.routeKey.Name,
	}}, nil
}

// Unpublish implements TrafficMapPublisher. The source key and durable journal
// are sufficient to remove every published object after its owners disappear.
func (p *GatewayAPITrafficMapPublisher) Unpublish(
	ctx context.Context,
	sourceKey types.NamespacedName,
	journal v1beta1.TrafficMapPublisherStatus,
) error {
	routeKeys, err := p.validateCleanupJournal(sourceKey, journal)
	if err != nil {
		return err
	}
	if err := p.deleteClaimedRoutes(ctx, routeKeys, sourceKey); err != nil {
		return err
	}
	return p.deleteSourceBackends(ctx, routeKeys, sourceKey)
}

// validateCleanupJournal checks that this publisher may clean the journal and
// turns its claimed targets into route keys in name order.
func (p *GatewayAPITrafficMapPublisher) validateCleanupJournal(
	sourceKey types.NamespacedName,
	journal v1beta1.TrafficMapPublisherStatus,
) ([]types.NamespacedName, error) {
	if p == nil || p.publisher == nil {
		return nil, errors.New("Gateway API publisher is not configured")
	}
	if journal.PublisherName != "" && journal.PublisherName != p.Name() {
		return nil, fmt.Errorf("Gateway API publisher cannot clean journal owned by %q", journal.PublisherName)
	}
	if err := validateGatewayAPISourceKey(sourceKey); err != nil {
		return nil, fmt.Errorf("validate Gateway API cleanup source: %w", err)
	}
	routeKeys, err := validateGatewayAPIHTTPRouteClaims(journal.ClaimedTargets)
	if err != nil {
		return nil, fmt.Errorf("validate Gateway API cleanup journal: %w", err)
	}
	return routeKeys, nil
}

// deleteClaimedRoutes tries every claimed route so the operator can see every failure.
func (p *GatewayAPITrafficMapPublisher) deleteClaimedRoutes(
	ctx context.Context,
	routeKeys []types.NamespacedName,
	sourceKey types.NamespacedName,
) error {
	var errs []error
	for _, routeKey := range routeKeys {
		if err := p.publisher.deleteClaimedHTTPRoute(ctx, routeKey, sourceKey); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// deleteSourceBackends removes only this source's backend objects, once per route namespace.
func (p *GatewayAPITrafficMapPublisher) deleteSourceBackends(
	ctx context.Context,
	routeKeys []types.NamespacedName,
	sourceKey types.NamespacedName,
) error {
	var errs []error
	for _, routeNamespace := range unpublishedRouteNamespaces(routeKeys) {
		if err := p.publisher.deleteSourceResources(ctx, routeNamespace, sourceKey); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// unpublishedRouteNamespaces is the distinct namespaces of the route keys, in
// name order.
func unpublishedRouteNamespaces(routeKeys []types.NamespacedName) []string {
	seen := make(map[string]struct{}, len(routeKeys))
	namespaces := make([]string, 0, len(routeKeys))
	for _, routeKey := range routeKeys {
		if _, duplicate := seen[routeKey.Namespace]; duplicate {
			continue
		}
		seen[routeKey.Namespace] = struct{}{}
		namespaces = append(namespaces, routeKey.Namespace)
	}
	sort.Strings(namespaces)
	return namespaces
}

func cloneGatewayAPITarget(target Target) Target {
	cloned := target
	cloned.Clusters = append([]ServingCluster(nil), target.Clusters...)
	return cloned
}

func gatewayAPIHTTPRouteClaim(key types.NamespacedName) string {
	return gatewayAPIHTTPRouteClaimPrefix + key.Namespace + "/" + key.Name
}

func validateGatewayAPIHTTPRouteClaims(claims []string) ([]types.NamespacedName, error) {
	if len(claims) > v1beta1.MaxTrafficMapPublisherTargets {
		return nil, fmt.Errorf("journal has %d targets, maximum is %d",
			len(claims), v1beta1.MaxTrafficMapPublisherTargets)
	}
	routeKeys := make([]types.NamespacedName, 0, len(claims))
	seen := make(map[string]struct{}, len(claims))
	for _, claim := range claims {
		if len(claim) > v1beta1.MaxTrafficMapPublisherTargetLength {
			return nil, fmt.Errorf("target %q has %d bytes, maximum is %d",
				claim, len(claim), v1beta1.MaxTrafficMapPublisherTargetLength)
		}
		if !strings.HasPrefix(claim, gatewayAPIHTTPRouteClaimPrefix) {
			return nil, fmt.Errorf("target %q has an unsupported claim version or kind", claim)
		}
		remainder := strings.TrimPrefix(claim, gatewayAPIHTTPRouteClaimPrefix)
		if strings.Count(remainder, "/") != 1 {
			return nil, fmt.Errorf("target %q must contain exactly one namespace/name separator", claim)
		}
		namespace, name, _ := strings.Cut(remainder, "/")
		routeKey := types.NamespacedName{Namespace: namespace, Name: name}
		if err := validateGatewayAPIRouteKey(routeKey); err != nil {
			return nil, fmt.Errorf("target %q: %w", claim, err)
		}
		if canonical := gatewayAPIHTTPRouteClaim(routeKey); canonical != claim {
			return nil, fmt.Errorf("target %q is not canonical", claim)
		}
		if _, duplicate := seen[claim]; duplicate {
			return nil, fmt.Errorf("target %q appears more than once", claim)
		}
		seen[claim] = struct{}{}
		routeKeys = append(routeKeys, routeKey)
	}
	sort.Slice(routeKeys, func(i, j int) bool {
		if routeKeys[i].Namespace == routeKeys[j].Namespace {
			return routeKeys[i].Name < routeKeys[j].Name
		}
		return routeKeys[i].Namespace < routeKeys[j].Namespace
	})
	return routeKeys, nil
}

func validateGatewayAPIRouteKey(key types.NamespacedName) error {
	if problems := validation.IsDNS1123Label(key.Namespace); len(problems) != 0 {
		return fmt.Errorf("HTTPRoute namespace %q is invalid: %s", key.Namespace, strings.Join(problems, "; "))
	}
	if problems := validation.IsDNS1123Subdomain(key.Name); len(problems) != 0 {
		return fmt.Errorf("HTTPRoute name %q is invalid: %s", key.Name, strings.Join(problems, "; "))
	}
	return nil
}

func validateGatewayAPISourceKey(key types.NamespacedName) error {
	if problems := validation.IsDNS1123Label(key.Namespace); len(problems) != 0 {
		return fmt.Errorf("source namespace %q is invalid: %s", key.Namespace, strings.Join(problems, "; "))
	}
	if problems := validation.IsDNS1123Subdomain(key.Name); len(problems) != 0 {
		return fmt.Errorf("source name %q is invalid: %s", key.Name, strings.Join(problems, "; "))
	}
	if problems := validation.IsValidLabelValue(key.Namespace); len(problems) != 0 {
		return fmt.Errorf("source namespace %q cannot be used as a label value: %s",
			key.Namespace, strings.Join(problems, "; "))
	}
	if problems := validation.IsValidLabelValue(key.Name); len(problems) != 0 {
		return fmt.Errorf("source name %q cannot be used as a label value: %s",
			key.Name, strings.Join(problems, "; "))
	}
	return nil
}

func validateGatewayAPIHostname(host string, wildcardAllowed bool) error {
	if wildcardAllowed && strings.HasPrefix(host, "*.") {
		host = strings.TrimPrefix(host, "*.")
	}
	if net.ParseIP(host) != nil {
		return fmt.Errorf("hostname %q must not be an IP address", host)
	}
	if problems := validation.IsDNS1123Subdomain(host); len(problems) != 0 {
		return fmt.Errorf("hostname %q is invalid: %s", host, strings.Join(problems, "; "))
	}
	return nil
}

func validateGatewayAPIPublishConfig(cfg Config) error {
	if problems := validation.IsValidPortNum(int(cfg.BackendPort)); len(problems) != 0 {
		return fmt.Errorf("Gateway API backend port %d is invalid: %s", cfg.BackendPort, strings.Join(problems, "; "))
	}
	gatewayRef := strings.TrimSpace(cfg.GlobalGateway)
	if gatewayRef != cfg.GlobalGateway {
		return fmt.Errorf("Gateway API global gateway reference %q is not canonical", cfg.GlobalGateway)
	}
	if strings.Count(gatewayRef, "/") > 1 {
		return fmt.Errorf("Gateway API global gateway reference %q must be a name or namespace/name", gatewayRef)
	}
	namespace, name := splitGatewayRef(gatewayRef)
	if strings.Contains(gatewayRef, "/") {
		if problems := validation.IsDNS1123Label(namespace); len(problems) != 0 {
			return fmt.Errorf("Gateway API global gateway namespace %q is invalid: %s",
				namespace, strings.Join(problems, "; "))
		}
	}
	if problems := validation.IsDNS1123Subdomain(name); len(problems) != 0 {
		return fmt.Errorf("Gateway API global gateway name %q is invalid: %s", name, strings.Join(problems, "; "))
	}
	if cfg.GatewayBackend.TLS.Enabled &&
		cfg.GatewayBackend.TLS.WellKnownCACertificates != string(gatewayapiv1.WellKnownCACertificatesSystem) {
		return fmt.Errorf("Gateway API backend TLS well-known CA certificates %q are unsupported",
			cfg.GatewayBackend.TLS.WellKnownCACertificates)
	}
	return nil
}

func validateGatewayAPIResourceLabels(labels map[string]string) error {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if problems := validation.IsQualifiedName(key); len(problems) != 0 {
			return fmt.Errorf("Gateway API resource label key %q is invalid: %s", key, strings.Join(problems, "; "))
		}
		if problems := validation.IsValidLabelValue(labels[key]); len(problems) != 0 {
			return fmt.Errorf("Gateway API resource label %q value %q is invalid: %s",
				key, labels[key], strings.Join(problems, "; "))
		}
	}
	return nil
}
