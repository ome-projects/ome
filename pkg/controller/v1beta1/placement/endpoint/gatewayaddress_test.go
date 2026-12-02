package endpoint

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

type fakeRemoteClusterClients map[string]workloadcluster.SelectivelyCachingClient

func (f fakeRemoteClusterClients) ClientFor(cluster string) (workloadcluster.SelectivelyCachingClient, bool) {
	c, ok := f[cluster]
	return c, ok
}

func remoteClient(t *testing.T, objects ...client.Object) workloadcluster.SelectivelyCachingClient {
	t.Helper()
	return workloadcluster.NewNeverCachingClient(fakeclient.New(t, fakeclient.WithTypes(gatewayapiv1.Install), fakeclient.WithObjects(objects...)))
}

func TestGatewayAddressResolver_SelectsGatewayForBackendHost(t *testing.T) {
	gwGroup := gatewayapiv1.Group(gatewayapiv1.GroupVersion.Group)
	gwKind := gatewayapiv1.Kind("Gateway")
	gwNamespace := gatewayapiv1.Namespace("gateway-system")
	route := &gatewayapiv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "prod"},
		Spec: gatewayapiv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayapiv1.CommonRouteSpec{ParentRefs: []gatewayapiv1.ParentReference{
				{Group: &gwGroup, Kind: &gwKind, Namespace: &gwNamespace, Name: "internal-gw"},
				{Group: &gwGroup, Kind: &gwKind, Namespace: &gwNamespace, Name: "external-gw"},
			}},
			Hostnames: []gatewayapiv1.Hostname{"svc.internal.example", "svc.external.example"},
		},
	}
	hostnameType := gatewayapiv1.HostnameAddressType
	ipType := gatewayapiv1.IPAddressType
	gateway := &gatewayapiv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "external-gw", Namespace: "gateway-system"},
		Status: gatewayapiv1.GatewayStatus{Addresses: []gatewayapiv1.GatewayStatusAddress{
			{Type: &ipType, Value: "2001:0db8:0:0::20"},
			{Value: "192.0.2.20"},
			{Type: &ipType, Value: "192.0.2.20"},
			{Type: &hostnameType, Value: "gateway.example"},
		}},
	}
	resolver := NewGatewayAddressResolver(fakeRemoteClusterClients{
		"cluster-a": remoteClient(t, route, gateway),
	})

	addresses, err := resolver.Resolve(context.Background(), testISVC(), ServingCluster{
		Cluster: "cluster-a", BackendHost: "svc.external.example",
	})
	require.NoError(t, err)
	assert.Equal(t, []BackendAddress{
		{Address: "192.0.2.20", Type: discoveryv1.AddressTypeIPv4},
		{Address: "2001:db8::20", Type: discoveryv1.AddressTypeIPv6},
	}, addresses, "addresses are canonicalized, deduplicated, and family-sorted")
}

func TestGatewayAddressResolver_DefaultsParentNamespaceAndAddressType(t *testing.T) {
	route := &gatewayapiv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "prod"},
		Spec: gatewayapiv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayapiv1.CommonRouteSpec{ParentRefs: []gatewayapiv1.ParentReference{{Name: "gw"}}},
			Hostnames:       []gatewayapiv1.Hostname{"svc.example"},
		},
	}
	gateway := &gatewayapiv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "gw", Namespace: "prod"},
		Status:     gatewayapiv1.GatewayStatus{Addresses: []gatewayapiv1.GatewayStatusAddress{{Value: "192.0.2.1"}}},
	}
	resolver := NewGatewayAddressResolver(fakeRemoteClusterClients{
		"cluster-a": remoteClient(t, route, gateway),
	})

	addresses, err := resolver.Resolve(context.Background(), testISVC(), ServingCluster{
		Cluster: "cluster-a", BackendHost: "SVC.EXAMPLE.",
	})
	require.NoError(t, err)
	assert.Equal(t, []BackendAddress{{Address: "192.0.2.1", Type: discoveryv1.AddressTypeIPv4}}, addresses)
}

func TestGatewayAddressResolver_RejectsAmbiguousRoute(t *testing.T) {
	route := &gatewayapiv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "prod"},
		Spec: gatewayapiv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayapiv1.CommonRouteSpec{ParentRefs: []gatewayapiv1.ParentReference{
				{Name: "gw-a"}, {Name: "gw-b"},
			}},
			Hostnames: []gatewayapiv1.Hostname{"svc.example"},
		},
	}
	resolver := NewGatewayAddressResolver(fakeRemoteClusterClients{
		"cluster-a": remoteClient(t, route),
	})

	_, err := resolver.Resolve(context.Background(), testISVC(), ServingCluster{
		Cluster: "cluster-a", BackendHost: "svc.example",
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ambiguous")
}

func TestGatewayAddressResolver_DisconnectedCluster(t *testing.T) {
	resolver := NewGatewayAddressResolver(fakeRemoteClusterClients{})
	_, err := resolver.Resolve(context.Background(), testISVC(), ServingCluster{Cluster: "missing", BackendHost: "svc.example"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not connected")
}

func TestGatewayParentForHost_ParentOfUnsupportedGroup_ReturnsError(t *testing.T) {
	group := gatewayapiv1.Group("example.io")
	route := &gatewayapiv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "prod"},
		Spec: gatewayapiv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayapiv1.CommonRouteSpec{ParentRefs: []gatewayapiv1.ParentReference{{
				Group: &group, Name: "not-a-gateway",
			}}},
			Hostnames: []gatewayapiv1.Hostname{"svc.example"},
		},
	}

	_, err := gatewayParentForHost(route, "svc.example")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported group")
}

type gatewayParentCase struct {
	name      string
	parents   []gatewayapiv1.ParentReference
	hostnames []gatewayapiv1.Hostname
	host      string
	want      gatewayapiv1.ParentReference
	wantError string
}

// Each route returns its selected reference or an empty reference and the exact reason for refusal.
func (row gatewayParentCase) check(t *testing.T) {
	t.Helper()
	t.Run(row.name, func(t *testing.T) {
		route := &gatewayapiv1.HTTPRoute{
			ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a"},
			Spec: gatewayapiv1.HTTPRouteSpec{
				CommonRouteSpec: gatewayapiv1.CommonRouteSpec{ParentRefs: row.parents},
				Hostnames:       row.hostnames,
			},
		}
		before := route.DeepCopy()
		parent, err := gatewayParentForHost(route, row.host)
		if row.wantError == "" {
			require.NoError(t, err)
		} else {
			require.EqualError(t, err, row.wantError)
		}
		require.Equal(t, row.want, parent)
		require.Equal(t, before, route)
	})
}

// A single parent serves every matching hostname. With several parents the host selects its own reference.
func TestGatewayParentForHostSelectsPublishedParent(t *testing.T) {
	group := gatewayapiv1.Group(gatewayapiv1.GroupVersion.Group)
	kind := gatewayapiv1.Kind("Gateway")
	namespace := gatewayapiv1.Namespace("gateways")
	section := gatewayapiv1.SectionName("public")
	port := gatewayapiv1.PortNumber(443)
	parent := gatewayapiv1.ParentReference{Name: "shared"}
	selected := gatewayapiv1.ParentReference{
		Name: "selected", Group: &group, Kind: &kind, Namespace: &namespace, SectionName: &section, Port: &port,
	}
	otherKind := gatewayapiv1.Kind("Service")
	parents := []gatewayapiv1.ParentReference{{Name: "unused", Kind: &otherKind}, selected, parent}
	for _, row := range []gatewayParentCase{
		{name: "one parent serves the second hostname", parents: []gatewayapiv1.ParentReference{parent},
			hostnames: []gatewayapiv1.Hostname{"a.example", "b.example"}, host: "b.example", want: parent},
		{name: "one parent serves repeated hostnames", parents: []gatewayapiv1.ParentReference{parent},
			hostnames: []gatewayapiv1.Hostname{"a.example", "A.EXAMPLE."}, host: "a.example", want: parent},
		{name: "the middle host selects the complete second reference", parents: parents,
			hostnames: []gatewayapiv1.Hostname{"a.example", "B.EXAMPLE.", "c.example"}, host: "  b.Example. ", want: selected},
	} {
		row.check(t)
	}
}

// Missing or repeated hostnames and unequal counts each explain why a route cannot identify its parent.
func TestGatewayParentForHostExplainsMissingOrAmbiguousHost(t *testing.T) {
	const route = "HTTPRoute team-a/service "
	parents := []gatewayapiv1.ParentReference{{Name: "first"}, {Name: "second"}}
	empty := gatewayapiv1.ParentReference{}
	for _, row := range []gatewayParentCase{
		{"no parents precedes the missing hostname", nil, nil, "a.example", empty, route + "has no parentRefs"},
		{"one parent still needs a published host", parents[:1], nil, " A.EXAMPLE. ", empty,
			route + `does not publish hostname " A.EXAMPLE. "`},
		{"missing host precedes unequal counts", parents, []gatewayapiv1.Hostname{"b.example"}, "a.example", empty,
			route + `does not publish hostname "a.example"`},
		{"a subdomain needs its own published name", parents[:1], []gatewayapiv1.Hostname{"example.com"}, "api.example.com", empty,
			route + `does not publish hostname "api.example.com"`},
		{"spaces in a published name are significant", parents[:1], []gatewayapiv1.Hostname{" a.example "}, "a.example", empty,
			route + `does not publish hostname "a.example"`},
		{"only one final dot is removed from the request", parents[:1], []gatewayapiv1.Hostname{"a.example"}, "a.example..", empty,
			route + `does not publish hostname "a.example.."`},
		{"only one final dot is removed from the route hostname", parents[:1], []gatewayapiv1.Hostname{"a.example.."}, "a.example", empty,
			route + `does not publish hostname "a.example"`},
		{"fewer parents precedes a duplicate match", parents, []gatewayapiv1.Hostname{"a.example", "a.example", "b.example"}, "a.example", empty,
			route + "has 2 parentRefs and 3 hostnames; backend parent is ambiguous"},
		{"more parents than hosts", parents, []gatewayapiv1.Hostname{"a.example"}, "a.example", empty,
			route + "has 2 parentRefs and 1 hostnames; backend parent is ambiguous"},
		{"matching hosts have different parents", parents, []gatewayapiv1.Hostname{"a.example", "A.EXAMPLE."}, " a.example ", empty,
			route + `publishes hostname " a.example " for multiple parents`},
	} {
		row.check(t)
	}
}

// Omitted group and kind mean Gateway. Each explicitly supplied value must name that type.
func TestGatewayParentForHostRequiresGatewayGroupAndKind(t *testing.T) {
	const host = "a.example"
	hosts := []gatewayapiv1.Hostname{host}
	emptyGroup := gatewayapiv1.Group("")
	group := gatewayapiv1.Group("example.com")
	gatewayGroup := gatewayapiv1.Group(gatewayapiv1.GroupVersion.Group)
	routeKind := gatewayapiv1.Kind("HTTPRoute")
	emptyKind := gatewayapiv1.Kind("")
	kind := gatewayapiv1.Kind("gateway")
	for _, row := range []gatewayParentCase{
		{name: "group takes precedence over kind", parents: []gatewayapiv1.ParentReference{{Name: "both", Group: &group, Kind: &kind}},
			hostnames: hosts, host: host, wantError: `parentRef "both" has unsupported group "example.com"`},
		{name: "explicit empty group", parents: []gatewayapiv1.ParentReference{{Name: "empty", Group: &emptyGroup}},
			hostnames: hosts, host: host, wantError: `parentRef "empty" has unsupported group ""`},
		{name: "the Gateway API group also contains routes", parents: []gatewayapiv1.ParentReference{{Name: "route", Group: &gatewayGroup, Kind: &routeKind}},
			hostnames: hosts, host: host, wantError: `parentRef "route" has unsupported kind "HTTPRoute"`},
		{name: "kind must match exactly", parents: []gatewayapiv1.ParentReference{{Name: "lowercase", Kind: &kind}},
			hostnames: hosts, host: host, wantError: `parentRef "lowercase" has unsupported kind "gateway"`},
		{name: "explicit empty kind", parents: []gatewayapiv1.ParentReference{{Name: "empty", Kind: &emptyKind}},
			hostnames: hosts, host: host, wantError: `parentRef "empty" has unsupported kind ""`},
	} {
		row.check(t)
	}
}

// resolveGatewayAddresses resolves the backend host of a route whose one
// parent names gateway, both held by cluster-a.
func resolveGatewayAddresses(t *testing.T, host string, parent gatewayapiv1.ParentReference, gateway *gatewayapiv1.Gateway) ([]BackendAddress, error) {
	t.Helper()
	route := &gatewayapiv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "prod"},
		Spec: gatewayapiv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayapiv1.CommonRouteSpec{ParentRefs: []gatewayapiv1.ParentReference{parent}},
			Hostnames:       []gatewayapiv1.Hostname{gatewayapiv1.Hostname(host)},
		},
	}
	resolver := NewGatewayAddressResolver(fakeRemoteClusterClients{"cluster-a": remoteClient(t, route, gateway)})
	return resolver.Resolve(context.Background(), testISVC(), ServingCluster{Cluster: "cluster-a", BackendHost: host})
}

// The resolver keeps the Gateway's IP status addresses and nothing else: a
// value under the Hostname or Named type, a value that is no address and a
// repeat are dropped, padding is trimmed, and a Gateway without one IP
// address is refused.
func TestGatewayAddressResolver_AddressShapes_KeepsOnlyDistinctIPAddresses(t *testing.T) {
	ipType, hostnameType, namedType := gatewayapiv1.IPAddressType, gatewayapiv1.HostnameAddressType, gatewayapiv1.NamedAddressType
	ipv4 := BackendAddress{Address: "192.0.2.21", Type: discoveryv1.AddressTypeIPv4}
	for name, tt := range map[string]struct {
		statuses []gatewayapiv1.GatewayStatusAddress
		want     []BackendAddress
		wantErr  string
	}{
		"padding and the long IPv6 form": {
			statuses: []gatewayapiv1.GatewayStatusAddress{{Value: " 192.0.2.21 "}, {Type: &ipType, Value: "2001:0db8:0:0::20"}},
			want:     []BackendAddress{ipv4, {Address: "2001:db8::20", Type: discoveryv1.AddressTypeIPv6}},
		},
		"an IP under the Hostname type": {
			statuses: []gatewayapiv1.GatewayStatusAddress{{Type: &hostnameType, Value: "192.0.2.20"}, {Value: "192.0.2.21"}},
			want:     []BackendAddress{ipv4},
		},
		"an IP under the Named type": {
			statuses: []gatewayapiv1.GatewayStatusAddress{{Type: &namedType, Value: "192.0.2.20"}, {Value: "192.0.2.21"}},
			want:     []BackendAddress{ipv4},
		},
		"values that are no address": {
			statuses: []gatewayapiv1.GatewayStatusAddress{{Value: "300.1.1.1"}, {Value: "gateway.example"}, {Value: ""}, {Value: "192.0.2.21"}},
			want:     []BackendAddress{ipv4},
		},
		"the same address twice": {
			statuses: []gatewayapiv1.GatewayStatusAddress{{Value: "192.0.2.21"}, {Type: &ipType, Value: "192.0.2.21"}},
			want:     []BackendAddress{ipv4},
		},
		"only an address tied to one interface": {
			statuses: []gatewayapiv1.GatewayStatusAddress{{Type: &ipType, Value: "fe80::1%eth0"}},
			wantErr:  `serving Gateway prod/gw on cluster "cluster-a" has no usable IP address. Address "fe80::1%eth0" is tied to one network interface. Configure the Gateway to advertise an address reachable from the global Gateway`,
		},
		"only a hostname": {
			statuses: []gatewayapiv1.GatewayStatusAddress{{Type: &hostnameType, Value: "gateway.example"}},
			wantErr:  `serving Gateway prod/gw on cluster "cluster-a" has no IP status addresses`,
		},
		"no status address": {
			wantErr: `serving Gateway prod/gw on cluster "cluster-a" has no IP status addresses`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			gateway := &gatewayapiv1.Gateway{
				ObjectMeta: metav1.ObjectMeta{Name: "gw", Namespace: "prod"},
				Status:     gatewayapiv1.GatewayStatus{Addresses: tt.statuses},
			}
			got, err := resolveGatewayAddresses(t, "svc.example", gatewayapiv1.ParentReference{Name: "gw"}, gateway)
			if tt.wantErr != "" {
				if err == nil || err.Error() != tt.wantErr {
					t.Fatalf("Resolve() error = %v, want %q", err, tt.wantErr)
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// A parent reference whose namespace is the empty string names a Gateway in
// the route's namespace, as a parent without a namespace does.
func TestGatewayAddressResolver_EmptyParentNamespace_ReadsTheRouteNamespace(t *testing.T) {
	empty := gatewayapiv1.Namespace("")
	gateway := &gatewayapiv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "gw", Namespace: "prod"},
		Status:     gatewayapiv1.GatewayStatus{Addresses: []gatewayapiv1.GatewayStatusAddress{{Value: "192.0.2.1"}}},
	}
	got, err := resolveGatewayAddresses(t, "svc.example", gatewayapiv1.ParentReference{Name: "gw", Namespace: &empty}, gateway)
	require.NoError(t, err)
	assert.Equal(t, []BackendAddress{{Address: "192.0.2.1", Type: discoveryv1.AddressTypeIPv4}}, got)
}

// A Gateway address tied to one network card cannot serve traffic from
// another cluster, so the reader drops it and keeps the other addresses.
func TestGatewayAddressResolver_ZonedIPv6_DropsItAndKeepsTheRest(t *testing.T) {
	gateway := &gatewayapiv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "gw", Namespace: "prod"},
		Status: gatewayapiv1.GatewayStatus{Addresses: []gatewayapiv1.GatewayStatusAddress{
			{Value: "fe80::1%eth0"},
			{Value: "192.0.2.21"},
			{Value: "2001:db8::20"},
		}},
	}
	got, err := resolveGatewayAddresses(t, "svc.example", gatewayapiv1.ParentReference{Name: "gw"}, gateway)
	require.NoError(t, err)
	assert.Equal(t, []BackendAddress{
		{Address: "192.0.2.21", Type: discoveryv1.AddressTypeIPv4},
		{Address: "2001:db8::20", Type: discoveryv1.AddressTypeIPv6},
	}, got, "a card-scoped address must not block the addresses beside it")
}

// A resolver without workload-cluster clients, and a nil resolver, refuse
// every cluster with a text that says the clients are not configured.
func TestGatewayAddressResolver_NoClusterClients_RefusesWithText(t *testing.T) {
	var nilResolver *GatewayAddressResolver
	want := `resolve backend addresses for cluster "cluster-a": workload-cluster clients are not configured`
	for name, resolver := range map[string]*GatewayAddressResolver{"no clients": NewGatewayAddressResolver(nil), "nil resolver": nilResolver} {
		t.Run(name, func(t *testing.T) {
			_, err := resolver.Resolve(context.Background(), testISVC(), ServingCluster{Cluster: "cluster-a", BackendHost: "svc.example"})
			if err == nil || err.Error() != want {
				t.Fatalf("Resolve() error = %v, want %q", err, want)
			}
		})
	}
}
