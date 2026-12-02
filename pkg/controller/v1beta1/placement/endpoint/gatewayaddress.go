package endpoint

import (
	"context"
	"fmt"
	"net/netip"
	"sort"
	"strings"

	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/types"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
)

// BackendAddress is one directly-routable address advertised by a workload
// cluster Gateway, paired with the EndpointSlice address family it belongs to.
type BackendAddress struct {
	Address string
	Type    discoveryv1.AddressType
}

// BackendAddressResolver discovers the network addresses for one serving cluster.
// Implementations must return addresses reachable from the global Gateway.
type BackendAddressResolver interface {
	Resolve(context.Context, *v1beta1.InferenceService, ServingCluster) ([]BackendAddress, error)
}

// RemoteClusterClients is the workload-cluster client seam used by the address
// resolver. workloadcluster.Manager implements it; tests provide a small fake.
type RemoteClusterClients interface {
	ClientFor(string) (workloadcluster.SelectivelyCachingClient, bool)
}

// GatewayAddressResolver reads the generated HTTPRoute on a serving workload
// cluster, selects the parent Gateway corresponding to the cluster's hostname,
// and returns that Gateway's IP status addresses.
type GatewayAddressResolver struct {
	clusters RemoteClusterClients
}

// NewGatewayAddressResolver constructs a resolver backed by OME's existing
// workload-cluster connections.
func NewGatewayAddressResolver(clusters RemoteClusterClients) *GatewayAddressResolver {
	return &GatewayAddressResolver{clusters: clusters}
}

// Resolve returns only literal IPv4/IPv6 addresses. Hostname addresses are not
// resolved here: doing so would make EndpointSlices stale independently of the
// authoritative Gateway status and can produce cluster-local synthetic DNS
// answers instead of the advertised data-plane address.
func (r *GatewayAddressResolver) Resolve(ctx context.Context, isvc *v1beta1.InferenceService, cluster ServingCluster) ([]BackendAddress, error) {
	remote, err := r.remoteClient(cluster)
	if err != nil {
		return nil, err
	}
	route := &gatewayapiv1.HTTPRoute{}
	key := types.NamespacedName{Namespace: isvc.Namespace, Name: isvc.Name}
	if err := remote.Get(ctx, key, route); err != nil {
		return nil, fmt.Errorf("read serving HTTPRoute %s/%s on cluster %q: %w", key.Namespace, key.Name, cluster.Cluster, err)
	}
	gwKey, err := servingGatewayKey(route, cluster)
	if err != nil {
		return nil, err
	}
	gateway := &gatewayapiv1.Gateway{}
	if err := remote.Get(ctx, gwKey, gateway); err != nil {
		return nil, fmt.Errorf("read serving Gateway %s/%s on cluster %q: %w", gwKey.Namespace, gwKey.Name, cluster.Cluster, err)
	}
	addresses, zoned := ipAddressesOf(gateway.Status.Addresses)
	if len(addresses) == 0 {
		if zoned.IsValid() {
			return nil, fmt.Errorf("serving Gateway %s/%s on cluster %q has no usable IP address. "+
				"Address %q is tied to one network interface. Configure the Gateway to advertise an address reachable from the global Gateway",
				gwKey.Namespace, gwKey.Name, cluster.Cluster, zoned)
		}
		return nil, fmt.Errorf("serving Gateway %s/%s on cluster %q has no IP status addresses", gwKey.Namespace, gwKey.Name, cluster.Cluster)
	}
	return addresses, nil
}

// remoteClient is the connected client of the serving cluster.
func (r *GatewayAddressResolver) remoteClient(cluster ServingCluster) (workloadcluster.SelectivelyCachingClient, error) {
	if r == nil || r.clusters == nil {
		return nil, fmt.Errorf("resolve backend addresses for cluster %q: workload-cluster clients are not configured", cluster.Cluster)
	}
	remote, ok := r.clusters.ClientFor(cluster.Cluster)
	if !ok {
		return nil, fmt.Errorf("resolve backend addresses for cluster %q: workload cluster is not connected", cluster.Cluster)
	}
	return remote, nil
}

// servingGatewayKey names the Gateway the route's parent for the cluster's
// backend host points at; a parent without a namespace means the route's own.
func servingGatewayKey(route *gatewayapiv1.HTTPRoute, cluster ServingCluster) (types.NamespacedName, error) {
	parent, err := gatewayParentForHost(route, cluster.BackendHost)
	if err != nil {
		return types.NamespacedName{}, fmt.Errorf("resolve serving Gateway for host %q on cluster %q: %w", cluster.BackendHost, cluster.Cluster, err)
	}
	gwNamespace := route.Namespace
	if parent.Namespace != nil && *parent.Namespace != "" {
		gwNamespace = string(*parent.Namespace)
	}
	return types.NamespacedName{Namespace: gwNamespace, Name: string(parent.Name)}, nil
}

// ipAddressesOf returns each unzoned IP address once, ordered by family and address.
// It also returns one address with a zone, if present, so the caller can explain
// why the Gateway has no usable address.
func ipAddressesOf(statusAddresses []gatewayapiv1.GatewayStatusAddress) ([]BackendAddress, netip.Addr) {
	var zoned netip.Addr
	addresses := make([]BackendAddress, 0, len(statusAddresses))
	seen := make(map[BackendAddress]struct{}, len(statusAddresses))
	for _, statusAddress := range statusAddresses {
		if statusAddress.Type != nil && *statusAddress.Type != gatewayapiv1.IPAddressType {
			continue
		}
		addr, err := netip.ParseAddr(strings.TrimSpace(statusAddress.Value))
		if err != nil {
			continue
		}
		if addr.Zone() != "" {
			zoned = addr
			continue
		}
		addressType := discoveryv1.AddressTypeIPv6
		if addr.Is4() {
			addressType = discoveryv1.AddressTypeIPv4
		}
		resolved := BackendAddress{Address: addr.String(), Type: addressType}
		if _, exists := seen[resolved]; exists {
			continue
		}
		seen[resolved] = struct{}{}
		addresses = append(addresses, resolved)
	}
	sort.Slice(addresses, func(i, j int) bool {
		if addresses[i].Type != addresses[j].Type {
			return addresses[i].Type < addresses[j].Type
		}
		return addresses[i].Address < addresses[j].Address
	})
	return addresses, zoned
}

// A generated route either shares one Gateway across published hostnames
// or pairs each hostname with the parent at the same position.
func gatewayParentForHost(route *gatewayapiv1.HTTPRoute, host string) (gatewayapiv1.ParentReference, error) {
	parents := route.Spec.ParentRefs
	if len(parents) == 0 {
		return gatewayapiv1.ParentReference{}, fmt.Errorf("HTTPRoute %s/%s has no parentRefs", route.Namespace, route.Name)
	}
	index, matches := matchingRouteHostnames(route.Spec.Hostnames, host)
	switch {
	case matches == 0:
		return gatewayapiv1.ParentReference{}, fmt.Errorf("HTTPRoute %s/%s does not publish hostname %q", route.Namespace, route.Name, host)
	case len(parents) == 1:
		return checkedGatewayParent(parents[0])
	case len(parents) != len(route.Spec.Hostnames):
		return gatewayapiv1.ParentReference{}, fmt.Errorf("HTTPRoute %s/%s has %d parentRefs and %d hostnames; backend parent is ambiguous",
			route.Namespace, route.Name, len(parents), len(route.Spec.Hostnames))
	case matches > 1:
		return gatewayapiv1.ParentReference{}, fmt.Errorf("HTTPRoute %s/%s publishes hostname %q for multiple parents", route.Namespace, route.Name, host)
	}
	return checkedGatewayParent(parents[index])
}

// matchingRouteHostnames returns the position of a match and the number of matches.
// Only a unique match identifies a parent by position.
func matchingRouteHostnames(hostnames []gatewayapiv1.Hostname, host string) (index, count int) {
	want := hostnameForComparison(strings.TrimSpace(host))
	for position, candidate := range hostnames {
		if hostnameForComparison(string(candidate)) == want {
			index = position
			count++
		}
	}
	return index, count
}

// Hostnames compare in lowercase without their final dot.
func hostnameForComparison(host string) string {
	return strings.TrimSuffix(strings.ToLower(host), ".")
}

// An omitted group or kind means the Gateway API group or the Gateway kind, respectively.
func checkedGatewayParent(parent gatewayapiv1.ParentReference) (gatewayapiv1.ParentReference, error) {
	if parent.Group != nil && *parent.Group != gatewayapiv1.Group(gatewayapiv1.GroupVersion.Group) {
		return gatewayapiv1.ParentReference{}, fmt.Errorf("parentRef %q has unsupported group %q", parent.Name, *parent.Group)
	}
	if parent.Kind != nil && *parent.Kind != "Gateway" {
		return gatewayapiv1.ParentReference{}, fmt.Errorf("parentRef %q has unsupported kind %q", parent.Name, *parent.Kind)
	}
	return parent, nil
}
