package fakeclient

import (
	"context"

	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// UIDsOnCreate gives every object created without a UID one, as the
// apiserver does, so code that refuses to own an object with no UID runs
// as it does against a cluster.
func UIDsOnCreate() Option {
	return WithInterceptors(interceptor.Funcs{
		Create: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if obj.GetUID() == "" {
				obj.SetUID(uuid.NewUUID())
			}
			return next.Create(ctx, obj, opts...)
		},
	})
}
