// Package managercache holds the shape of the controller manager's informer
// cache: which pods it holds and what it drops from every object before it
// stores it. cmd/manager and the integration suites build their managers from
// this one shape, so a controller that reads what the cache does not hold
// fails in the suites as it fails in production.
package managercache

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// Options restricts the pod cache to pods labelled for an InferenceService.
// The cache drops managed fields on every object and keeps a smaller copy of
// pods and EndpointSlices. Controllers register their indexes during setup.
func Options() (cache.Options, error) {
	omePods, err := podSelector()
	if err != nil {
		return cache.Options{}, err
	}
	return cache.Options{
		DefaultTransform: query.EndpointSliceCacheTransform(),
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}: {Label: omePods, Transform: query.PodCacheTransform()},
		},
	}, nil
}

// podSelector selects the pods the cache holds: those carrying the
// ome.io/inferenceservice label key.
func podSelector() (labels.Selector, error) {
	omePodReq, err := labels.NewRequirement(constants.InferenceServicePodLabelKey, selection.Exists, nil)
	if err != nil {
		return nil, err
	}
	return labels.NewSelector().Add(*omePodReq), nil
}
