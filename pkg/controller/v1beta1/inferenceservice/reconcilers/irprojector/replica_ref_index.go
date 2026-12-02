package irprojector

import (
	"context"
	"fmt"
	"sync"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// ReplicaRefIndexField is the cache index for the replicas named in spec.replicaRefs.
const ReplicaRefIndexField = "ome.io/inferenceservice-replica-ref"

// ReplicaRefIndexExtractor returns a cache key for each replica the service references.
func ReplicaRefIndexExtractor(obj client.Object) []string {
	isvc, ok := obj.(*v1beta1.InferenceService)
	if !ok {
		return nil
	}
	return ReferencedReplicaNames(isvc)
}

var (
	replicaRefIndexMu   sync.Mutex
	replicaRefIndexDone = map[client.FieldIndexer]struct{}{}
)

// EnsureReplicaRefIndex lets both controllers register the same field with a shared cache.
// Each manager's indexer is a separate pointer. A failed registration can be retried.
func EnsureReplicaRefIndex(ctx context.Context, indexer client.FieldIndexer) error {
	replicaRefIndexMu.Lock()
	defer replicaRefIndexMu.Unlock()
	if _, done := replicaRefIndexDone[indexer]; done {
		return nil
	}
	if err := indexer.IndexField(ctx, &v1beta1.InferenceService{}, ReplicaRefIndexField, ReplicaRefIndexExtractor); err != nil {
		return fmt.Errorf("register InferenceService index %s: %w", ReplicaRefIndexField, err)
	}
	replicaRefIndexDone[indexer] = struct{}{}
	return nil
}

// ComposersOf lists every service that names the replica in its namespace.
// Concurrent admissions can let two services reference the same replica.
func ComposersOf(ctx context.Context, reads client.Reader, namespace, replica string) ([]v1beta1.InferenceService, error) {
	list := &v1beta1.InferenceServiceList{}
	if err := reads.List(ctx, list, client.InNamespace(namespace), client.MatchingFields{ReplicaRefIndexField: replica}); err != nil {
		return nil, fmt.Errorf("list InferenceServices referencing %s/%s: %w", namespace, replica, err)
	}
	return list.Items, nil
}
