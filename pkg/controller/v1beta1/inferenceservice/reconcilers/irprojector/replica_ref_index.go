package irprojector

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/validation"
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

// ManagesRevisionServices lets the rollout holder publish a referenced role's backends.
// Before a service claims the replica, only the one service fronting it may publish them.
func ManagesRevisionServices(ctx context.Context, reads client.Reader, isvc *v1beta1.InferenceService, c v1beta1.ComponentType, ir *v1beta1.InferenceReplica) (bool, error) {
	return managesRevisionServices(isvc, c, ir, func() (bool, error) {
		services, err := ComposersOf(ctx, reads, ir.Namespace, ir.Name)
		return len(services) == 1 && services[0].Name == isvc.Name, err
	})
}

// CanOwnRevisionServices checks the service's claim before creating or taking over a backend.
// For an unclaimed replica, the API server must see just one service referencing it.
func CanOwnRevisionServices(ctx context.Context, live client.Reader, isvc *v1beta1.InferenceService, c v1beta1.ComponentType, ir *v1beta1.InferenceReplica) (bool, error) {
	if ir == nil || (isvc.Spec.Rollout != nil && ComposedFieldsHolder(ir) != isvc.Name) {
		return false, nil
	}
	return managesRevisionServices(isvc, c, ir, func() (bool, error) {
		list := &v1beta1.InferenceServiceList{}
		if err := live.List(ctx, list, client.InNamespace(ir.Namespace)); err != nil {
			return false, err
		}
		found := false
		for i := range list.Items {
			other := &list.Items[i]
			if !slices.Contains(ReferencedReplicaNames(other), ir.Name) {
				continue
			}
			if other.Name != isvc.Name || other.UID != isvc.UID {
				return false, nil
			}
			found = true
		}
		return found, nil
	})
}

func managesRevisionServices(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, ir *v1beta1.InferenceReplica, onlyService func() (bool, error)) (bool, error) {
	if RoleReplicaRef(isvc, c) == "" {
		return true, nil
	}
	if ir.Spec.Component != c || validation.ProjectedBy(ir) != "" {
		return false, nil
	}
	holder := ComposedFieldsHolder(ir)
	if holder != "" && (holder != isvc.Name || isvc.Spec.Rollout != nil) {
		return holder == isvc.Name, nil
	}
	return onlyService()
}
