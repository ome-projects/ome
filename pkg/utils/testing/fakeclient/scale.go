package fakeclient

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// ReplicaScale is the merge patch kubectl scale sends to /scale.
type ReplicaScale int32

func (ReplicaScale) Type() types.PatchType { return types.MergePatchType }

func (count ReplicaScale) Data(client.Object) ([]byte, error) {
	return fmt.Appendf(nil, `{"spec":{"replicas":%d}}`, count), nil
}

// WithReplicaScale applies the count to the field the InferenceReplica CRD exposes.
// The fake client only implements scale for built-in Kubernetes workloads.
func WithReplicaScale(funcs interceptor.Funcs) interceptor.Funcs {
	next := funcs.SubResourcePatch
	funcs.SubResourcePatch = func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		count, scaling := patch.(ReplicaScale)
		if ir, ok := obj.(*v1beta1.InferenceReplica); ok && sub == "scale" && scaling {
			return count.apply(ctx, c, ir)
		}
		if next != nil {
			return next(ctx, c, sub, obj, patch, opts...)
		}
		return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
	}
	return funcs
}

func (count ReplicaScale) apply(ctx context.Context, c client.Client, ir *v1beta1.InferenceReplica) error {
	if err := c.Get(ctx, client.ObjectKeyFromObject(ir), ir); err != nil {
		return err
	}
	to := int32(count)
	if to < 0 {
		return fmt.Errorf("the replica count must be nonnegative, got %d", to)
	}
	if ir.Spec.Replicas != nil && *ir.Spec.Replicas == to {
		return nil
	}
	base := client.MergeFromWithOptions(ir.DeepCopy(), client.MergeFromWithOptimisticLock{})
	ir.Spec.Replicas = &to
	ir.Generation++
	return c.Patch(ctx, ir, base)
}
