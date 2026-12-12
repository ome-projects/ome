package inferenceservice

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// A Service selects its pods by every selector label. Its slice publishes
// readiness and termination. https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/#conditions
func publishCaseEndpoints(ctx context.Context, c client.Client, ns string, pods []corev1.Pod) error {
	var services corev1.ServiceList
	if err := c.List(ctx, &services, client.InNamespace(ns), client.HasLabels{constants.InferenceServicePodLabelKey}); err != nil {
		return err
	}
	for i := range services.Items {
		svc := &services.Items[i]
		if len(svc.Spec.Selector) == 0 || !svc.DeletionTimestamp.IsZero() {
			continue
		}
		var endpoints []discoveryv1.Endpoint
		changed := svc.CreationTimestamp.Time
		for j := range pods {
			p := &pods[j]
			if !selectedCasePod(svc, p) {
				continue
			}
			endpoint, transition := caseEndpoint(svc, p)
			endpoints = append(endpoints, endpoint)
			if transition.After(changed) {
				changed = transition
			}
		}
		if err := writeCaseEndpoints(ctx, c, svc, endpoints, changed); err != nil {
			return err
		}
	}
	return nil
}

func selectedCasePod(s *corev1.Service, p *corev1.Pod) bool {
	if p.Status.PodIP == "" || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
		return false
	}
	for key, value := range s.Spec.Selector {
		if got, present := p.Labels[key]; !present || got != value {
			return false
		}
	}
	return true
}

func TestEndpointSelectorRequiresAnEmptyLabelToExist(t *testing.T) {
	svc := &corev1.Service{Spec: corev1.ServiceSpec{Selector: map[string]string{"route": ""}}}
	pod := &corev1.Pod{Status: corev1.PodStatus{PodIP: "192.0.2.1"}}
	require.False(t, selectedCasePod(svc, pod))
	pod.Labels = map[string]string{"route": ""}
	require.True(t, selectedCasePod(svc, pod))
}

func caseEndpoint(s *corev1.Service, p *corev1.Pod) (discoveryv1.Endpoint, time.Time) {
	serving := false
	var changed time.Time
	for _, condition := range p.Status.Conditions {
		if condition.Type == corev1.PodReady {
			serving = condition.Status == corev1.ConditionTrue
			changed = condition.LastTransitionTime.Time
			break
		}
	}
	terminating := !p.DeletionTimestamp.IsZero()
	return discoveryv1.Endpoint{
		Addresses: []string{p.Status.PodIP},
		Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(s.Spec.PublishNotReadyAddresses || (serving && !terminating)),
			Serving: &serving, Terminating: &terminating},
		TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: p.Namespace, Name: p.Name, UID: p.UID},
	}, changed
}

func writeCaseEndpoints(ctx context.Context, c client.Client, s *corev1.Service, endpoints []discoveryv1.Endpoint, changed time.Time) error {
	// A timed-out update can finish after the next read. A version conflict needs a fresh slice.
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		return syncCaseEndpoints(ctx, c, s, endpoints, changed)
	})
}

func syncCaseEndpoints(ctx context.Context, c client.Client, s *corev1.Service, endpoints []discoveryv1.Endpoint, changed time.Time) error {
	key := client.ObjectKey{Namespace: s.Namespace, Name: string(s.UID)}
	var existing discoveryv1.EndpointSlice
	err := c.Get(ctx, key, &existing)
	if apierrors.IsNotFound(err) {
		labels := map[string]string{discoveryv1.LabelServiceName: s.Name,
			constants.InferenceServicePodLabelKey: s.Labels[constants.InferenceServicePodLabelKey]}
		slice := discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Labels: labels,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(s, corev1.SchemeGroupVersion.WithKind("Service"))}},
			AddressType: discoveryv1.AddressTypeIPv4, Endpoints: endpoints}
		slice.Annotations = map[string]string{corev1.EndpointsLastChangeTriggerTime: changed.UTC().Format(time.RFC3339Nano)}
		createErr := c.Create(ctx, &slice)
		if !apierrors.IsAlreadyExists(createErr) {
			return createErr
		}
		// A timed-out create can finish between the next read and create.
		err = c.Get(ctx, key, &existing)
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(&existing, s) {
		return apierrors.NewAlreadyExists(discoveryv1.Resource("endpointslices"), existing.Name)
	}
	if apiequality.Semantic.DeepEqual(existing.Endpoints, endpoints) {
		return nil
	}
	existing.Endpoints = endpoints
	previous, err := time.Parse(time.RFC3339Nano, existing.Annotations[corev1.EndpointsLastChangeTriggerTime])
	if err != nil {
		return err
	}
	if changed.After(previous) {
		existing.Annotations[corev1.EndpointsLastChangeTriggerTime] = changed.UTC().Format(time.RFC3339Nano)
	}
	return c.Update(ctx, &existing)
}

func TestCaseEndpointsReadTheSliceCreatedAfterATimeout(t *testing.T) {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "test", UID: "service-uid"}}
	for _, tc := range []struct {
		name string
		own  bool
		gone bool
	}{{"same service", true, false}, {"different service", false, false}, {"deleted before the read", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			var pending *discoveryv1.EndpointSlice
			c := fakeclient.New(t, fakeclient.WithInterceptors(interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if pending == nil {
						pending = obj.(*discoveryv1.EndpointSlice).DeepCopy()
						return caseEtcdTimeout
					}
					if !tc.own {
						pending.OwnerReferences[0].UID = "other-uid"
					}
					require.NoError(t, c.Create(ctx, pending))
					err := c.Create(ctx, obj, opts...)
					if tc.gone {
						require.True(t, apierrors.IsAlreadyExists(err))
						require.NoError(t, c.Delete(ctx, pending))
					}
					return err
				},
			}))
			now := time.Now()
			require.ErrorIs(t, writeCaseEndpoints(t.Context(), c, svc, nil, now), caseEtcdTimeout)
			endpoints := []discoveryv1.Endpoint{{Addresses: []string{"192.0.2.2"}}}
			err := writeCaseEndpoints(t.Context(), c, svc, endpoints, now.Add(time.Second))
			if tc.gone {
				require.True(t, apierrors.IsNotFound(err), "reading the deleted slice returned %v", err)
				return
			}
			if !tc.own {
				require.True(t, apierrors.IsAlreadyExists(err))
				return
			}
			require.NoError(t, err)
			var slice discoveryv1.EndpointSlice
			require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(pending), &slice))
			require.Equal(t, endpoints, slice.Endpoints)
		})
	}
}

func TestCaseEndpointsKeepTheLatestAddressesAfterAnUpdateTimesOut(t *testing.T) {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "test", UID: "service-uid"}}
	var pending *discoveryv1.EndpointSlice
	updates := 0
	c := fakeclient.New(t, fakeclient.WithInterceptors(interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			updates++
			switch updates {
			case 1:
				pending = obj.(*discoveryv1.EndpointSlice).DeepCopy()
				return caseEtcdTimeout
			case 2:
				require.NoError(t, c.Update(ctx, pending))
				err := c.Update(ctx, obj, opts...)
				require.True(t, apierrors.IsConflict(err), "updating the older version returned %v", err)
				return err
			default:
				return c.Update(ctx, obj, opts...)
			}
		},
	}))
	now := time.Now()
	require.NoError(t, writeCaseEndpoints(t.Context(), c, svc, nil, now))
	first := []discoveryv1.Endpoint{{Addresses: []string{"192.0.2.1"}}}
	last := []discoveryv1.Endpoint{{Addresses: []string{"192.0.2.2"}}}
	require.ErrorIs(t, writeCaseEndpoints(t.Context(), c, svc, first, now), caseEtcdTimeout)
	require.NoError(t, writeCaseEndpoints(t.Context(), c, svc, last, now))
	var slice discoveryv1.EndpointSlice
	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(pending), &slice))
	require.Equal(t, last, slice.Endpoints)
}

func TestCaseEndpointsLeaveAnotherServicesSliceAloneAfterATimeout(t *testing.T) {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "test", UID: "service-uid"}}
	updates := fakeclient.CountingVerb(fakeclient.Update).OnKind(&discoveryv1.EndpointSlice{})
	c := fakeclient.New(t, updates, fakeclient.WithInterceptors(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			other := obj.(*discoveryv1.EndpointSlice).DeepCopy()
			other.OwnerReferences[0].UID = "other-uid"
			require.NoError(t, c.Create(ctx, other, opts...))
			return caseEtcdTimeout
		},
	}))
	now := time.Now()
	require.ErrorIs(t, writeCaseEndpoints(t.Context(), c, svc, nil, now), caseEtcdTimeout)
	endpoints := []discoveryv1.Endpoint{{Addresses: []string{"192.0.2.1"}}}
	err := writeCaseEndpoints(t.Context(), c, svc, endpoints, now)
	require.Zero(t, updates.Count(), "another service owns the slice")
	require.True(t, apierrors.IsAlreadyExists(err), "reading the other service's slice returned %v", err)
}
