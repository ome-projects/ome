package inferenceservice

import (
	"context"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// Background collection removes a dependent once all its owners' UIDs are gone.
// https://kubernetes.io/docs/concepts/architecture/garbage-collection/#background-cascading-deletion
func collectDeletedOwners(ctx context.Context, c client.Client, namespace string) error {
	owners := map[corev1.ObjectReference]bool{}
	for _, list := range []client.ObjectList{&v1beta1.InferenceReplicaList{}, &corev1.ServiceList{},
		&corev1.PodList{}, &corev1.ConfigMapList{}, &appsv1.ControllerRevisionList{}, &discoveryv1.EndpointSliceList{}, &autoscalingv2.HorizontalPodAutoscalerList{}} {
		if err := c.List(ctx, list, client.InNamespace(namespace)); err != nil {
			return err
		}
		if err := meta.EachListItem(list, func(item runtime.Object) error {
			return collectOrphan(ctx, c, item.(client.Object), owners)
		}); err != nil {
			return err
		}
	}
	return nil
}

func collectOrphan(ctx context.Context, c client.Client, obj client.Object, owners map[corev1.ObjectReference]bool) error {
	if len(obj.GetOwnerReferences()) == 0 || !obj.GetDeletionTimestamp().IsZero() {
		return nil
	}
	for _, ref := range obj.GetOwnerReferences() {
		id := corev1.ObjectReference{APIVersion: ref.APIVersion, Kind: ref.Kind, Namespace: obj.GetNamespace(), Name: ref.Name, UID: ref.UID}
		if owners[id] {
			return nil
		}
		owner := &unstructured.Unstructured{}
		owner.SetGroupVersionKind(schema.FromAPIVersionAndKind(ref.APIVersion, ref.Kind))
		key := client.ObjectKey{Name: ref.Name}
		namespaced, err := c.IsObjectNamespaced(owner)
		if err != nil {
			return err
		}
		if namespaced {
			key.Namespace = obj.GetNamespace()
		}
		err = c.Get(ctx, key, owner)
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if err == nil && owner.GetUID() == ref.UID {
			owners[id] = true
			return nil
		}
	}
	uid, version := obj.GetUID(), obj.GetResourceVersion()
	err := c.Delete(ctx, obj, client.PropagationPolicy(metav1.DeletePropagationBackground), client.Preconditions{UID: &uid, ResourceVersion: &version})
	if apierrors.IsConflict(err) {
		return nil // The next inventory reads the current owners.
	}
	return client.IgnoreNotFound(err)
}

// The API sets deletionTimestamp to the end of the pod's grace. Only that
// terminating UID can be reaped. https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#pod-termination
func reapExpiredPod(ctx context.Context, c client.Client, pod *corev1.Pod, now time.Time) error {
	if pod.DeletionTimestamp.IsZero() || now.Before(pod.DeletionTimestamp.Time) {
		return nil
	}
	return client.IgnoreNotFound(c.Delete(ctx, pod, client.GracePeriodSeconds(0), client.Preconditions{UID: &pod.UID}))
}
