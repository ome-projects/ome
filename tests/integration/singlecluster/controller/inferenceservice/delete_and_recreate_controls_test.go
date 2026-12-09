package inferenceservice

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestCollectionWaitsForEveryOwner(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, v1beta1.AddToScheme(scheme))
	owner := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: "replica", UID: "new"}}
	ref := *metav1.NewControllerRef(owner, v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"))
	missing := ref
	missing.UID = "old"
	other := ref
	other.Controller = nil
	gone := missing
	gone.Controller = nil
	wrongName := ref
	wrongName.Name = "missing"
	readErr := errors.New("inventory unavailable")
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{v1beta1.SchemeGroupVersion})
	mapper.Add(v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"), meta.RESTScopeNamespace)
	for _, tc := range []struct {
		name               string
		refs               []metav1.OwnerReference
		badRead, collected bool
	}{
		{name: "live controller", refs: []metav1.OwnerReference{ref}},
		{name: "owner name reused", refs: []metav1.OwnerReference{missing}, collected: true},
		{name: "second owner lives", refs: []metav1.OwnerReference{missing, other}},
		{name: "only an ordinary owner remains", refs: []metav1.OwnerReference{other}},
		{name: "only an ordinary owner is gone", refs: []metav1.OwnerReference{gone}, collected: true},
		{name: "a known UID under a different name", refs: []metav1.OwnerReference{wrongName}, collected: true},
		{name: "owner read failed", refs: []metav1.OwnerReference{missing}, badRead: true},
		{name: "no owner"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: "pod", UID: "pod", OwnerReferences: tc.refs}}
			c := fake.NewClientBuilder().WithScheme(scheme).WithRESTMapper(mapper).WithObjects(owner, pod).Build()
			require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
			reader := interceptor.NewClient(c, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if tc.badRead {
					return readErr
				}
				return c.Get(ctx, key, obj, opts...)
			}, Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				options := (&client.DeleteOptions{}).ApplyOptions(opts)
				require.Equal(t, &metav1.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}, options.Preconditions)
				return c.Delete(ctx, obj, opts...)
			}})
			owners := map[corev1.ObjectReference]bool{}
			known := pod.DeepCopy()
			known.OwnerReferences = []metav1.OwnerReference{ref}
			require.NoError(t, collectOrphan(t.Context(), c, known, owners))
			err := collectOrphan(t.Context(), reader, pod, owners)
			if tc.badRead {
				require.ErrorIs(t, err, readErr)
			} else {
				require.NoError(t, err)
			}
			err = c.Get(t.Context(), client.ObjectKeyFromObject(pod), &corev1.Pod{})
			if tc.collected {
				require.True(t, apierrors.IsNotFound(err))
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCollectionRemovesTheDeletedServicesConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, v1beta1.AddToScheme(scheme))
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{v1beta1.SchemeGroupVersion})
	mapper.Add(v1beta1.SchemeGroupVersion.WithKind("InferenceService"), meta.RESTScopeNamespace)
	owner := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "test", UID: "first"}}
	ref := metav1.NewControllerRef(owner, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))
	model := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "model", Namespace: "test", UID: "model", OwnerReferences: []metav1.OwnerReference{*ref}}}
	shared := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "test"}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithRESTMapper(mapper).WithObjects(model, shared).Build()
	require.NoError(t, collectDeletedOwners(t.Context(), c, "test"))
	require.True(t, apierrors.IsNotFound(c.Get(t.Context(), client.ObjectKeyFromObject(model), model)))
	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(shared), shared))
}

func TestPodReapWaitsForItsUIDAndGrace(t *testing.T) {
	now := time.Now()
	var deletes []types.UID
	c := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{Delete: func(_ context.Context, _ client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		options := (&client.DeleteOptions{}).ApplyOptions(opts)
		require.Equal(t, ptr.To(int64(0)), options.GracePeriodSeconds)
		require.Equal(t, obj.GetUID(), *options.Preconditions.UID)
		deletes = append(deletes, obj.GetUID())
		return nil
	}}).Build()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "pod"}}
	require.NoError(t, reapExpiredPod(t.Context(), c, pod, now))
	pod.DeletionTimestamp = &metav1.Time{Time: now}
	require.NoError(t, reapExpiredPod(t.Context(), c, pod, now.Add(-time.Nanosecond)))
	require.Empty(t, deletes)
	require.NoError(t, reapExpiredPod(t.Context(), c, pod, now))
	require.Equal(t, []types.UID{pod.UID}, deletes)
}
