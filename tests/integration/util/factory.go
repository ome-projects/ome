package util

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
)

// CleanupFunc is the namespace cleanup hook of the API test wrappers: it
// unblocks deletion of one type's instances in a namespace, typically by
// removing finalizers from objects already being deleted. Implementations
// are idempotent and treat a missing namespace as clean.
type CleanupFunc = v1beta1testing.CleanupFunc

// RegisterCleanup adds a hook that DeleteNamespace runs before it deletes the
// namespace. The wrapper package owns the registry, so every builder file
// registers its own type's hook from init() without a central edit.
func RegisterCleanup(fn CleanupFunc) {
	v1beta1testing.RegisterCleanup(fn)
}

// runRegisteredCleanups invokes every registered hook against the namespace
// and stops at the first error so the caller can surface a useful failure.
func runRegisteredCleanups(ctx context.Context, c client.Client, namespace string) error {
	return v1beta1testing.RunCleanups(ctx, c, namespace)
}
