package query

import (
	discoveryv1 "k8s.io/api/discovery/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
)

// EndpointSliceCacheTransform strips managed fields from each cached object.
// For pod endpoints it keeps the conditions, target reference and first address.
// Readers can request the full object through the API reader.
func EndpointSliceCacheTransform() toolscache.TransformFunc {
	stripManagedFields := cache.TransformStripManagedFields()
	return func(obj any) (any, error) {
		obj, err := stripManagedFields(obj)
		if err != nil {
			return nil, err
		}
		if slice, ok := obj.(*discoveryv1.EndpointSlice); ok {
			trimCachedEndpointSlice(slice)
		}
		return obj, nil
	}
}

func trimCachedEndpointSlice(slice *discoveryv1.EndpointSlice) {
	for i := range slice.Endpoints {
		endpoint := &slice.Endpoints[i]
		// The gateway publisher compares addresses when a backend has no target reference.
		if endpoint.TargetRef == nil {
			continue
		}
		// A pod can change IP while keeping its UID. The Service sends traffic to the first address.
		switch {
		case endpoint.TargetRef.Kind != "" && endpoint.TargetRef.Kind != "Pod":
			endpoint.Addresses = nil
		case len(endpoint.Addresses) > 1:
			endpoint.Addresses = []string{endpoint.Addresses[0]}
		}
		endpoint.Hostname = nil
		endpoint.NodeName = nil
		endpoint.Zone = nil
		endpoint.Hints = nil
		endpoint.DeprecatedTopology = nil
	}
}
