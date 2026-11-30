package endpoint

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/managercache"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Writes reach the store. A read of a slice returns the fields the manager caches.
func gatewayClientWithCachedSlices(t *testing.T, store client.WithWatch) client.Client {
	t.Helper()
	opts, err := managercache.Options()
	require.NoError(t, err)
	return fakeclient.Wrap(t, store, fakeclient.WithInterceptors(interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, args ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, args...); err != nil {
				return err
			}
			_, err := opts.DefaultTransform(obj)
			return err
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, args ...client.ListOption) error {
			if err := c.List(ctx, list, args...); err != nil {
				return err
			}
			slices, ok := list.(*discoveryv1.EndpointSliceList)
			if !ok {
				return nil
			}
			for i := range slices.Items {
				if _, err := opts.DefaultTransform(&slices.Items[i]); err != nil {
					return err
				}
			}
			return nil
		},
	}))
}

func TestGatewayPublisherKeepsAnUnchangedSliceAtItsVersion(t *testing.T) {
	for _, reading := range []string{"default client", "explicit API reader"} {
		t.Run(reading, func(t *testing.T) {
			updates := fakeclient.CountingVerb(fakeclient.Update).OnKind(&discoveryv1.EndpointSlice{})
			store := gatewayClient(t, updates)
			cached := gatewayClientWithCachedSlices(t, store)
			options := []GatewayAPIPublisherOption{WithBackendAddressResolver(staticBackendAddressResolver{
				"cluster-a": {{Address: "192.0.2.10", Type: discoveryv1.AddressTypeIPv4}},
			})}
			if reading == "explicit API reader" {
				options = append(options, WithGatewayAPIReader(store))
			}
			p := NewGatewayAPIPublisher(cached, gatewayBackendConfig(), options...)
			target := oneCluster("service.example.com", "cluster-a", "member.example.com")
			isvc := testISVC()
			for range 3 {
				require.NoError(t, p.Publish(context.Background(), isvc, target))
			}
			require.Equal(t, 0, updates.Count(), "extra EndpointSlice updates after publishing the same address three times")
		})
	}
}

func TestGatewayPublisherCanCompareEveryFieldOfAnAddressOnlyEndpoint(t *testing.T) {
	input := &discoveryv1.EndpointSlice{Endpoints: []discoveryv1.Endpoint{{
		Addresses:          []string{"192.0.2.10"},
		Hostname:           ptr.To("gateway"),
		NodeName:           ptr.To("node-a"),
		Zone:               ptr.To("zone-a"),
		DeprecatedTopology: map[string]string{"topology.kubernetes.io/zone": "zone-a"},
		Hints:              &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: "zone-a"}}},
	}}}
	opts, err := managercache.Options()
	require.NoError(t, err)
	cached, err := opts.DefaultTransform(input.DeepCopy())
	require.NoError(t, err)
	require.True(t, ownedEndpointSlice.equal(input, cached.(*discoveryv1.EndpointSlice)))
}
