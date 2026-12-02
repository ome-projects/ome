package drain

import (
	"context"
	"errors"
	"flag"
	"math/rand"
	"path/filepath"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// newDrainTestClient builds the fake client the drain tests read Pods and
// EndpointSlices from.
func newDrainTestClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	return fakeclient.New(t, fakeclient.WithObjects(objs...))
}

func testPod(namespace, name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			UID:       types.UID(name + "-uid"),
		},
	}
}

// sliceForService builds an EndpointSlice labeled for serviceName with one
// endpoint per (podName, ready) tuple supplied. Each endpoint's TargetRef
// is set to {Kind: Pod, Namespace: namespace, Name: podName}.
func sliceForService(namespace, sliceName, serviceName string, endpoints ...endpointSpec) *discoveryv1.EndpointSlice {
	es := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sliceName,
			Namespace: namespace,
			Labels: map[string]string{
				discoveryv1.LabelServiceName: serviceName,
			},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
	}
	for _, e := range endpoints {
		ep := discoveryv1.Endpoint{
			Addresses: []string{e.address},
			Conditions: discoveryv1.EndpointConditions{
				Ready: e.ready,
			},
		}
		if e.podName != "" {
			ep.TargetRef = &corev1.ObjectReference{
				Kind:      "Pod",
				Namespace: namespace,
				Name:      e.podName,
			}
		}
		es.Endpoints = append(es.Endpoints, ep)
	}
	return es
}

type endpointSpec struct {
	podName string
	address string
	ready   *bool
}

func TestIsPodDrained_NilPodRejected(t *testing.T) {
	c := newDrainTestClient(t)
	if _, err := IsPodDrained(context.Background(), c, "ns", "svc", nil); err == nil {
		t.Fatal("expected error for nil pod")
	}
}

func TestIsPodDrained_EmptyServiceNameRejected(t *testing.T) {
	c := newDrainTestClient(t)
	pod := testPod("ns", "p1")
	if _, err := IsPodDrained(context.Background(), c, "ns", "", pod); err == nil {
		t.Fatal("expected error for empty service name")
	}
}

func TestIsPodDrained_NoSlicesAtAll_ReturnsTrue(t *testing.T) {
	// No EndpointSlices AND no Service in the cluster — drained by
	// definition (kube-proxy has nothing to route to). PR B's
	// fail-loud branch only fires when the Service exists; absence
	// of both is the trivial-drain case.
	c := newDrainTestClient(t)
	pod := testPod("ns", "p1")
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !drained {
		t.Fatalf("expected drained=true with no slices and no service")
	}
}

func TestIsPodDrained_ServiceExistsNoSlices_ReturnsNotDrained(t *testing.T) {
	// Conservative: an empty slice list against an existing Service is
	// transient (informer cold-start, no matching pods yet, KCM lag) and
	// must NOT report drained.
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns"},
	}
	pod := testPod("ns", "p1")
	c := newDrainTestClient(t, svc)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if drained {
		t.Fatalf("expected drained=false when Service exists but no slices")
	}
}

func TestIsPodDrained_SlicesForDifferentService_ReturnsTrue(t *testing.T) {
	// A slice exists, but it's labeled for a different Service. Drain is
	// scoped to the named Service, so this is still drained.
	pod := testPod("ns", "p1")
	other := sliceForService("ns", "other-1", "other-svc", endpointSpec{
		podName: "p1", address: "10.0.0.1", ready: ptr.To(true),
	})
	c := newDrainTestClient(t, other)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !drained {
		t.Fatalf("expected drained=true when slice targets a different service")
	}
}

func TestIsPodDrained_PodAbsentFromSlices_ReturnsTrue(t *testing.T) {
	// Slice exists for svc but lists a different pod. p1 is not in
	// rotation through svc.
	pod := testPod("ns", "p1")
	slice := sliceForService("ns", "svc-1", "svc", endpointSpec{
		podName: "p-other", address: "10.0.0.2", ready: ptr.To(true),
	})
	c := newDrainTestClient(t, slice)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !drained {
		t.Fatalf("expected drained=true when pod is absent from slice")
	}
}

func TestIsPodDrained_PodPresentAndReady_ReturnsFalse(t *testing.T) {
	pod := testPod("ns", "p1")
	slice := sliceForService("ns", "svc-1", "svc", endpointSpec{
		podName: "p1", address: "10.0.0.1", ready: ptr.To(true),
	})
	c := newDrainTestClient(t, slice)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if drained {
		t.Fatalf("expected drained=false when pod is in slice with Ready=true")
	}
}

func TestIsPodDrained_PodPresentButNotReady_ReturnsTrue(t *testing.T) {
	pod := testPod("ns", "p1")
	slice := sliceForService("ns", "svc-1", "svc", endpointSpec{
		podName: "p1", address: "10.0.0.1", ready: ptr.To(false),
	})
	c := newDrainTestClient(t, slice)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !drained {
		t.Fatalf("expected drained=true when pod endpoint has Ready=false")
	}
}

func TestIsPodDrained_PodPresentReadyNil_TreatedAsReady(t *testing.T) {
	// discovery/v1 says Conditions.Ready SHOULD be set; if nil, presume
	// ready (matches kube-proxy). So drained=false.
	pod := testPod("ns", "p1")
	slice := sliceForService("ns", "svc-1", "svc", endpointSpec{
		podName: "p1", address: "10.0.0.1", ready: nil,
	})
	c := newDrainTestClient(t, slice)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if drained {
		t.Fatalf("expected drained=false when Ready is nil (presumed ready)")
	}
}

func TestIsPodDrained_AcrossMultipleSlices_FindsRoutableEndpoint(t *testing.T) {
	// Slice A has p1 with Ready=false; Slice B has p1 with Ready=true.
	// Any routable endpoint means not drained.
	pod := testPod("ns", "p1")
	a := sliceForService("ns", "svc-1", "svc", endpointSpec{
		podName: "p1", address: "10.0.0.1", ready: ptr.To(false),
	})
	b := sliceForService("ns", "svc-2", "svc", endpointSpec{
		podName: "p1", address: "10.0.0.1", ready: ptr.To(true),
	})
	c := newDrainTestClient(t, a, b)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if drained {
		t.Fatalf("expected drained=false when any slice still publishes pod as Ready")
	}
}

func TestIsPodDrained_AcrossMultipleSlices_AllNotReady(t *testing.T) {
	pod := testPod("ns", "p1")
	a := sliceForService("ns", "svc-1", "svc", endpointSpec{
		podName: "p1", address: "10.0.0.1", ready: ptr.To(false),
	})
	b := sliceForService("ns", "svc-2", "svc", endpointSpec{
		podName: "p-other", address: "10.0.0.2", ready: ptr.To(true),
	})
	c := newDrainTestClient(t, a, b)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !drained {
		t.Fatalf("expected drained=true: every endpoint targeting p1 is NotReady, other endpoints don't count")
	}
}

func TestIsPodDrained_TargetRefNamespaceMismatchIgnored(t *testing.T) {
	// EndpointSlice targets a pod named p1 in a different namespace —
	// must not match our pod.
	pod := testPod("ns", "p1")
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "svc-1",
			Namespace: "ns",
			Labels:    map[string]string{discoveryv1.LabelServiceName: "svc"},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{
			{
				Addresses: []string{"10.0.0.1"},
				Conditions: discoveryv1.EndpointConditions{
					Ready: ptr.To(true),
				},
				TargetRef: &corev1.ObjectReference{
					Kind: "Pod", Namespace: "other-ns", Name: "p1",
				},
			},
		},
	}
	c := newDrainTestClient(t, slice)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !drained {
		t.Fatalf("expected drained=true when TargetRef.Namespace differs from pod namespace")
	}
}

func TestIsPodDrained_TargetRefNilIgnored(t *testing.T) {
	// An endpoint with no TargetRef (e.g., custom publisher) can't be
	// matched to a pod and is ignored.
	pod := testPod("ns", "p1")
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "svc-1",
			Namespace: "ns",
			Labels:    map[string]string{discoveryv1.LabelServiceName: "svc"},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{
			{
				Addresses: []string{"10.0.0.1"},
				Conditions: discoveryv1.EndpointConditions{
					Ready: ptr.To(true),
				},
				TargetRef: nil,
			},
		},
	}
	c := newDrainTestClient(t, slice)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !drained {
		t.Fatalf("expected drained=true when no endpoint has TargetRef matching the pod")
	}
}

func TestIsPodDrained_TargetRefKindEmpty_TreatedAsPod(t *testing.T) {
	// A publisher that omits TargetRef.Kind but supplies Namespace+Name
	// should still match. Empty Kind is accepted; only an explicitly
	// non-"Pod" kind is rejected.
	pod := testPod("ns", "p1")
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "svc-1",
			Namespace: "ns",
			Labels:    map[string]string{discoveryv1.LabelServiceName: "svc"},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{
			{
				Addresses: []string{"10.0.0.1"},
				Conditions: discoveryv1.EndpointConditions{
					Ready: ptr.To(true),
				},
				TargetRef: &corev1.ObjectReference{
					Kind: "", Namespace: "ns", Name: "p1",
				},
			},
		},
	}
	c := newDrainTestClient(t, slice)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if drained {
		t.Fatalf("expected drained=false when TargetRef.Kind is empty but Name+Namespace match a ready endpoint")
	}
}

func TestIsPodDrained_TargetRefKindNotPod_Rejected(t *testing.T) {
	// A TargetRef pointing at a non-Pod resource (e.g., Node) must not
	// match the pod, even when the name happens to coincide.
	pod := testPod("ns", "p1")
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "svc-1",
			Namespace: "ns",
			Labels:    map[string]string{discoveryv1.LabelServiceName: "svc"},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{
			{
				Addresses: []string{"10.0.0.1"},
				Conditions: discoveryv1.EndpointConditions{
					Ready: ptr.To(true),
				},
				TargetRef: &corev1.ObjectReference{
					Kind: "Node", Namespace: "ns", Name: "p1",
				},
			},
		},
	}
	c := newDrainTestClient(t, slice)
	drained, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !drained {
		t.Fatalf("expected drained=true when TargetRef.Kind is not 'Pod' (must not match)")
	}
}

// --- Batcher: single LIST per serviceName, identical semantics ---

// countingReader records the reads that build a Service drain observation and
// can inject failures at either boundary.
type countingReader struct {
	client.Reader
	sliceLists  int
	serviceGets int
	listErr     error
	getErr      error
}

func (r *countingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*discoveryv1.EndpointSliceList); ok {
		r.sliceLists++
		if r.listErr != nil {
			return r.listErr
		}
	}
	return r.Reader.List(ctx, list, opts...)
}

func (r *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Service); ok {
		r.serviceGets++
		if r.getErr != nil {
			return r.getErr
		}
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestRebuiltPodListedChecksIdentityAndService(t *testing.T) {
	pod := testPod("models", "server")
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "version-one", Namespace: pod.Namespace}}
	endpoints := sliceForService(pod.Namespace, "members", svc.Name, endpointSpec{podName: pod.Name, ready: ptr.To(true)})
	endpoints.Endpoints[0].TargetRef.UID = "old-pod"
	old := endpoints.DeepCopy()
	endpoints.Endpoints[0].TargetRef.UID = pod.UID
	for _, tc := range []struct {
		name  string
		cache []client.Object
		live  []client.Object
		want  bool
	}{
		{name: "another pod had the same name", cache: []client.Object{old}},
		{name: "the rebuilt pod is listed", cache: []client.Object{endpoints}, want: true},
		{name: "the Service has no endpoints", cache: []client.Object{svc}},
		{name: "the cache has not seen the Service", live: []client.Object{svc}},
		{name: "a standalone replica has no version Service", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := RebuiltPodListed(t.Context(), newDrainTestClient(t, tc.cache...), newDrainTestClient(t, tc.live...), svc.Name, pod)
			if err != nil || got != tc.want {
				t.Fatalf("listed = %v, error = %v, want %v", got, err, tc.want)
			}
		})
	}
}

func TestRebuiltPodListedUsesCurrentAddresses(t *testing.T) {
	pod := testPod("models", "server")
	pod.Status.PodIP = "192.0.2.11"
	pod.Status.PodIPs = []corev1.PodIP{{IP: pod.Status.PodIP}, {IP: "2001:db8::11"}}
	for _, tc := range []struct {
		name      string
		family    discoveryv1.AddressType
		addresses []string
		uid       types.UID
		want      bool
	}{
		{"same pod with its former address", discoveryv1.AddressTypeIPv4, []string{"192.0.2.10"}, pod.UID, false},
		{"the IPv4 address receives traffic", discoveryv1.AddressTypeIPv4, []string{"192.0.2.11"}, pod.UID, true},
		{"the IPv6 address receives traffic", discoveryv1.AddressTypeIPv6, []string{"2001:db8::11"}, "", true},
		{"only the second address matches", discoveryv1.AddressTypeIPv4, []string{"192.0.2.10", "192.0.2.11"}, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			es := sliceForService(pod.Namespace, "members", "version-one", endpointSpec{podName: pod.Name, ready: ptr.To(true)})
			es.AddressType = tc.family
			es.Endpoints[0].Addresses = tc.addresses
			es.Endpoints[0].TargetRef.UID = tc.uid
			reader := newDrainTestClient(t, es)
			got, err := RebuiltPodListed(t.Context(), reader, reader, "version-one", pod)
			if err != nil || got != tc.want {
				t.Fatalf("Service addresses %v, pod addresses %v, listed = %t, want %t, error = %v", tc.addresses, pod.Status.PodIPs, got, tc.want, err)
			}
		})
	}
}

func TestRebuiltPodListedUsesTheServiceIPFamilies(t *testing.T) {
	pod := testPod("models", "server")
	pod.Status.PodIP = "192.0.2.11"
	pod.Status.PodIPs = []corev1.PodIP{{IP: pod.Status.PodIP}, {IP: "2001:db8::11"}}
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "version-one", Namespace: pod.Namespace}}
	v4 := sliceForService(pod.Namespace, "members-v4", svc.Name, endpointSpec{podName: pod.Name, address: "192.0.2.10", ready: ptr.To(true)})
	v6 := sliceForService(pod.Namespace, "members-v6", svc.Name, endpointSpec{podName: pod.Name, address: "2001:db8::11", ready: ptr.To(true)})
	v4.Endpoints[0].TargetRef.UID = pod.UID
	v6.Endpoints[0].TargetRef.UID = pod.UID
	v6.AddressType = discoveryv1.AddressTypeIPv6
	for _, tc := range []struct {
		name      string
		family    corev1.IPFamily
		clusterIP string
		liveOnly  bool
		want      bool
	}{
		{"the IPv4 Service still routes to the former address", corev1.IPv4Protocol, "192.0.2.100", false, false},
		{"the IPv6 Service routes to the current address", corev1.IPv6Protocol, "2001:db8::100", false, true},
		{"the slices reach the cache before the IPv4 Service", corev1.IPv4Protocol, "192.0.2.100", true, false},
		{"only the IPv4 cluster address identifies the family", "", "192.0.2.100", false, false},
		{"only the IPv6 cluster address identifies the family", "", "2001:db8::100", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := svc.DeepCopy()
			service.Spec.ClusterIP = tc.clusterIP
			if tc.family != "" {
				service.Spec.IPFamilies = []corev1.IPFamily{tc.family}
				service.Spec.ClusterIPs = []string{tc.clusterIP}
			}
			live := newDrainTestClient(t, service, v4, v6)
			cache := live
			if tc.liveOnly {
				cache = newDrainTestClient(t, v4, v6)
			}
			got, err := RebuiltPodListed(t.Context(), cache, live, svc.Name, pod)
			if err != nil || got != tc.want {
				t.Fatalf("Service address %s, families %v, listed = %t, want %t, error = %v", tc.clusterIP, service.Spec.IPFamilies, got, tc.want, err)
			}
		})
	}
}

func TestRebuiltPodListedAfterServiceDropsIPv6(t *testing.T) {
	pod := testPod("models", "server")
	pod.Status.PodIP = "192.0.2.11"
	pod.Status.PodIPs = []corev1.PodIP{{IP: pod.Status.PodIP}, {IP: "2001:db8::11"}}
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: "version-one"},
		Spec: corev1.ServiceSpec{
			ClusterIP:      "192.0.2.100",
			ClusterIPs:     []string{"192.0.2.100", "2001:db8::100"},
			IPFamilies:     []corev1.IPFamily{corev1.IPv4Protocol, corev1.IPv6Protocol},
			IPFamilyPolicy: ptr.To(corev1.IPFamilyPolicyPreferDualStack),
		},
	}
	members := sliceForService(pod.Namespace, "members", service.Name,
		endpointSpec{podName: pod.Name, address: pod.Status.PodIPs[1].IP, ready: ptr.To(true)})
	members.AddressType = discoveryv1.AddressTypeIPv6
	members.Endpoints[0].TargetRef.UID = pod.UID
	cache := newDrainTestClient(t, service.DeepCopy(), members.DeepCopy())
	single := service.DeepCopy()
	single.Spec.IPFamilyPolicy = ptr.To(corev1.IPFamilyPolicySingleStack)
	single.Spec.ClusterIPs = single.Spec.ClusterIPs[:1]
	single.Spec.IPFamilies = single.Spec.IPFamilies[:1]

	for _, tc := range []struct {
		name    string
		current *corev1.Service
		want    bool
	}{
		{"both families still serve", service, true},
		{"only IPv4 still serves", single, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live := newDrainTestClient(t, tc.current, members)
			got, err := RebuiltPodListed(t.Context(), cache, live, service.Name, pod)
			if err != nil || got != tc.want {
				t.Fatalf("Service families %v, listed = %t, want %t, error = %v", tc.current.Spec.IPFamilies, got, tc.want, err)
			}
		})
	}
}

func TestRebuiltPodListedUsesCachedPodAddresses(t *testing.T) {
	pod := testPod("models", "server")
	pod.Status.PodIP = "192.0.2.11"
	pod.Status.PodIPs = []corev1.PodIP{{IP: pod.Status.PodIP}}
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "version-one", Namespace: pod.Namespace}}
	former := "192.0.2.10"
	for _, tc := range []struct {
		name      string
		uid       types.UID
		addresses []string
		want      bool
	}{
		{"the rebuilt pod receives traffic", pod.UID, []string{pod.Status.PodIP}, true},
		{"another pod had the same name", "old-pod", []string{pod.Status.PodIP}, false},
		{"the pod kept its UID and changed address", pod.UID, []string{former}, false},
		{"only the second address matches", pod.UID, []string{former, pod.Status.PodIP}, false},
		{"the publisher omitted the UID", "", []string{pod.Status.PodIP}, true},
		{"the address changed without a published UID", "", []string{former}, false},
		{"the endpoint has no address", pod.UID, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			es := sliceForService(pod.Namespace, "members", svc.Name, endpointSpec{podName: pod.Name, ready: ptr.To(true)})
			es.Endpoints[0].TargetRef.UID = tc.uid
			es.Endpoints[0].Addresses = tc.addresses
			cached, err := query.EndpointSliceCacheTransform()(es.DeepCopy())
			if err != nil {
				t.Fatal(err)
			}
			cache := newDrainTestClient(t, svc.DeepCopy(), cached.(*discoveryv1.EndpointSlice))
			live := &countingReader{Reader: newDrainTestClient(t, svc.DeepCopy())}
			got, err := RebuiltPodListed(t.Context(), cache, live, svc.Name, pod)
			if live.sliceLists != 0 {
				t.Fatalf("expected zero API requests to list EndpointSlices, got %d", live.sliceLists)
			}
			if err != nil || got != tc.want {
				t.Fatalf("Service addresses %v, pod address %s, listed = %t, want %t, error = %v", tc.addresses, pod.Status.PodIP, got, tc.want, err)
			}
		})
	}
}

func TestBatcher_OneListPerServiceNameAcrossPods(t *testing.T) {
	// Two pods of the same gang routed through the same per-revision
	// Service — the Batcher must LIST that Service's slices exactly once.
	p1 := testPod("ns", "p1")
	p2 := testPod("ns", "p2")
	slice := sliceForService("ns", "svc-1", "svc",
		endpointSpec{podName: "p1", address: "10.0.0.1", ready: ptr.To(false)},
		endpointSpec{podName: "p2", address: "10.0.0.2", ready: ptr.To(false)},
	)
	cr := &countingReader{Reader: newDrainTestClient(t, slice)}
	b := NewBatcher(cr, "ns")

	for _, pod := range []*corev1.Pod{p1, p2} {
		drained, err := b.IsPodDrained(context.Background(), "svc", pod)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !drained {
			t.Fatalf("expected drained=true for %s (endpoint Ready=false)", pod.Name)
		}
	}
	if cr.sliceLists != 1 {
		t.Fatalf("expected exactly 1 EndpointSlice LIST across 2 pods, got %d", cr.sliceLists)
	}
	if cr.serviceGets != 0 {
		t.Fatalf("non-empty EndpointSlices must not GET the Service, got %d GETs", cr.serviceGets)
	}
}

func TestBatcher_ListsPerDistinctServiceName(t *testing.T) {
	// Pods on different per-revision Services each trigger their own LIST,
	// but only once per distinct serviceName.
	pA := testPod("ns", "pA")
	pB := testPod("ns", "pB")
	sA := sliceForService("ns", "svcA-1", "svcA", endpointSpec{podName: "pA", address: "10.0.0.1", ready: ptr.To(false)})
	sB := sliceForService("ns", "svcB-1", "svcB", endpointSpec{podName: "pB", address: "10.0.0.2", ready: ptr.To(false)})
	cr := &countingReader{Reader: newDrainTestClient(t, sA, sB)}
	b := NewBatcher(cr, "ns")

	if _, err := b.IsPodDrained(context.Background(), "svcA", pA); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, err := b.IsPodDrained(context.Background(), "svcB", pB); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Re-check pA — must reuse the memoized svcA list, no new LIST.
	if _, err := b.IsPodDrained(context.Background(), "svcA", pA); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cr.sliceLists != 2 {
		t.Fatalf("expected 2 LISTs (one per distinct service), got %d", cr.sliceLists)
	}
}

func TestBatcher_MatchesIsPodDrainedSemantics(t *testing.T) {
	// The Batcher path must produce the same answer as the package-level
	// IsPodDrained across the key cases: ready (not drained), not-ready
	// (drained), Service-exists-no-slices (not drained), and no-service
	// (drained).
	cases := []struct {
		name string
		objs []client.Object
		want bool
	}{
		{
			name: "ready endpoint -> not drained",
			objs: []client.Object{sliceForService("ns", "s", "svc", endpointSpec{podName: "p1", address: "10.0.0.1", ready: ptr.To(true)})},
			want: false,
		},
		{
			name: "not-ready endpoint -> drained",
			objs: []client.Object{sliceForService("ns", "s", "svc", endpointSpec{podName: "p1", address: "10.0.0.1", ready: ptr.To(false)})},
			want: true,
		},
		{
			name: "service exists, no slices -> not drained",
			objs: []client.Object{&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns"}}},
			want: false,
		},
		{
			name: "no service, no slices -> drained",
			objs: nil,
			want: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := testPod("ns", "p1")
			c := newDrainTestClient(t, tc.objs...)
			direct, err := IsPodDrained(context.Background(), c, "ns", "svc", pod)
			if err != nil {
				t.Fatalf("IsPodDrained error: %v", err)
			}
			batched, err := NewBatcher(c, "ns").IsPodDrained(context.Background(), "svc", pod)
			if err != nil {
				t.Fatalf("Batcher.IsPodDrained error: %v", err)
			}
			if direct != tc.want || batched != tc.want {
				t.Fatalf("want %v; IsPodDrained=%v Batcher=%v", tc.want, direct, batched)
			}
		})
	}
}

func TestBatcher_NilPodAndEmptyServiceRejected(t *testing.T) {
	cr := &countingReader{Reader: newDrainTestClient(t)}
	b := NewBatcher(cr, "ns")
	if _, err := b.IsPodDrained(context.Background(), "svc", nil); err == nil {
		t.Fatal("expected error for nil pod")
	}
	if _, err := b.IsPodDrained(context.Background(), "", testPod("ns", "p1")); err == nil {
		t.Fatal("expected error for empty service name")
	}
	if cr.sliceLists != 0 || cr.serviceGets != 0 {
		t.Fatalf("invalid inputs must perform no reads, got LIST=%d GET=%d", cr.sliceLists, cr.serviceGets)
	}
}

func TestBatcher_EmptySlicesCachesServiceLookup(t *testing.T) {
	tests := []struct {
		name string
		objs []client.Object
		want bool
	}{
		{
			name: "existing service is not drained",
			objs: []client.Object{&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns"}}},
			want: false,
		},
		{
			name: "absent service is drained",
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cr := &countingReader{Reader: newDrainTestClient(t, tt.objs...)}
			batcher := NewBatcher(cr, "ns")
			for _, pod := range []*corev1.Pod{testPod("ns", "p1"), testPod("ns", "p2"), testPod("ns", "p1")} {
				drained, err := batcher.IsPodDrained(context.Background(), "svc", pod)
				if err != nil {
					t.Fatalf("IsPodDrained(%s): %v", pod.Name, err)
				}
				if drained != tt.want {
					t.Fatalf("IsPodDrained(%s)=%v, want %v", pod.Name, drained, tt.want)
				}
			}
			if cr.sliceLists != 1 || cr.serviceGets != 1 {
				t.Fatalf("empty-slice observation reads: LIST=%d GET=%d, want 1/1", cr.sliceLists, cr.serviceGets)
			}
		})
	}
}

func TestBatcher_CachesObservationErrors(t *testing.T) {
	tests := []struct {
		name     string
		listErr  error
		getErr   error
		wantList int
		wantGet  int
	}{
		{
			name:     "EndpointSlice list failure",
			listErr:  errors.New("slice list failed"),
			wantList: 1,
		},
		{
			name:     "empty-slice Service lookup failure",
			getErr:   errors.New("service lookup failed"),
			wantList: 1,
			wantGet:  1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cr := &countingReader{
				Reader:  newDrainTestClient(t),
				listErr: tt.listErr,
				getErr:  tt.getErr,
			}
			batcher := NewBatcher(cr, "ns")
			for _, pod := range []*corev1.Pod{testPod("ns", "p1"), testPod("ns", "p2")} {
				if _, err := batcher.IsPodDrained(context.Background(), "svc", pod); err == nil {
					t.Fatalf("IsPodDrained(%s) returned no error", pod.Name)
				}
			}
			if cr.sliceLists != tt.wantList || cr.serviceGets != tt.wantGet {
				t.Fatalf("cached failure reads: LIST=%d GET=%d, want %d/%d", cr.sliceLists, cr.serviceGets, tt.wantList, tt.wantGet)
			}
		})
	}
}

func TestBatcher_IndexesRoutableTargetsWithDuplicateEndpointSemantics(t *testing.T) {
	tests := []struct {
		name      string
		endpoints []endpointSpec
		want      bool
	}{
		{
			name: "duplicate false and nil Ready remains routable",
			endpoints: []endpointSpec{
				{podName: "p1", address: "10.0.0.1", ready: ptr.To(false)},
				{podName: "p1", address: "10.0.0.2", ready: nil},
			},
			want: false,
		},
		{
			name: "duplicate false endpoints are drained",
			endpoints: []endpointSpec{
				{podName: "p1", address: "10.0.0.1", ready: ptr.To(false)},
				{podName: "p1", address: "10.0.0.2", ready: ptr.To(false)},
			},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			slice := sliceForService("ns", "svc-1", "svc", tt.endpoints...)
			cr := &countingReader{Reader: newDrainTestClient(t, slice)}
			drained, err := NewBatcher(cr, "ns").IsPodDrained(context.Background(), "svc", testPod("ns", "p1"))
			if err != nil {
				t.Fatalf("IsPodDrained: %v", err)
			}
			if drained != tt.want {
				t.Fatalf("IsPodDrained=%v, want %v", drained, tt.want)
			}
			if cr.sliceLists != 1 || cr.serviceGets != 0 {
				t.Fatalf("reads: LIST=%d GET=%d, want 1/0", cr.sliceLists, cr.serviceGets)
			}
		})
	}
}

func TestBatcher_TargetRefNamespaceIndexPreservesMatchingRules(t *testing.T) {
	pod := testPod("other-ns", "p1")
	tests := []struct {
		name         string
		refNamespace string
		refKind      string
		want         bool
	}{
		{name: "empty namespace matches", refKind: "Pod", want: false},
		{name: "exact namespace matches", refNamespace: "other-ns", refKind: "Pod", want: false},
		{name: "different namespace is ignored", refNamespace: "ns", refKind: "Pod", want: true},
		{name: "empty kind matches", refNamespace: "other-ns", want: false},
		{name: "non-Pod kind is ignored", refNamespace: "other-ns", refKind: "Node", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			slice := sliceForService("ns", "svc-1", "svc")
			slice.Endpoints = []discoveryv1.Endpoint{{
				Addresses:  []string{"10.0.0.1"},
				Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)},
				TargetRef: &corev1.ObjectReference{
					Kind:      tt.refKind,
					Namespace: tt.refNamespace,
					Name:      pod.Name,
				},
			}}
			drained, err := NewBatcher(newDrainTestClient(t, slice), "ns").IsPodDrained(context.Background(), "svc", pod)
			if err != nil {
				t.Fatalf("IsPodDrained: %v", err)
			}
			if drained != tt.want {
				t.Fatalf("IsPodDrained=%v, want %v", drained, tt.want)
			}
		})
	}
}

func TestBatcher_HoldsOneObservationForItsLifetime(t *testing.T) {
	pod := testPod("ns", "p1")
	slice := sliceForService("ns", "svc-1", "svc", endpointSpec{
		podName: pod.Name, address: "10.0.0.1", ready: ptr.To(true),
	})
	base := newDrainTestClient(t, slice)
	cr := &countingReader{Reader: base}
	batcher := NewBatcher(cr, "ns")

	drained, err := batcher.IsPodDrained(context.Background(), "svc", pod)
	if err != nil || drained {
		t.Fatalf("initial observation: drained=%v err=%v, want false/nil", drained, err)
	}
	fresh := slice.DeepCopy()
	fresh.Endpoints[0].Conditions.Ready = ptr.To(false)
	if err := base.Update(context.Background(), fresh); err != nil {
		t.Fatalf("update EndpointSlice: %v", err)
	}
	drained, err = batcher.IsPodDrained(context.Background(), "svc", pod)
	if err != nil || drained {
		t.Fatalf("memoized observation: drained=%v err=%v, want false/nil", drained, err)
	}
	if cr.sliceLists != 1 {
		t.Fatalf("EndpointSlice LISTs=%d, want 1", cr.sliceLists)
	}

	newBatch := NewBatcher(cr, "ns")
	drained, err = newBatch.IsPodDrained(context.Background(), "svc", pod)
	if err != nil || !drained {
		t.Fatalf("new observation: drained=%v err=%v, want true/nil", drained, err)
	}
	if cr.sliceLists != 2 {
		t.Fatalf("EndpointSlice LISTs=%d, want 2 after a new Batcher", cr.sliceLists)
	}
}

// --- EndpointAvailable tri-state ---

func TestEndpointAvailable_ReadyTrueTerminatingFalseIsAvailable(t *testing.T) {
	ep := discoveryv1.Endpoint{
		Conditions: discoveryv1.EndpointConditions{
			Ready:       ptr.To(true),
			Terminating: ptr.To(false),
		},
	}
	if !EndpointAvailable(ep) {
		t.Errorf("Ready=true, Terminating=false should be available")
	}
}

func TestEndpointAvailable_ReadyTrueTerminatingNilIsAvailable(t *testing.T) {
	// nil Terminating is the steady-state shape (no termination underway).
	ep := discoveryv1.Endpoint{
		Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)},
	}
	if !EndpointAvailable(ep) {
		t.Errorf("Ready=true, Terminating=nil should be available")
	}
}

func TestEndpointAvailable_ReadyTrueTerminatingTrueIsNotAvailable(t *testing.T) {
	// kube-proxy keeps a terminating-but-still-Ready endpoint in rotation
	// for in-flight requests; it shouldn't count as Available for status
	// or surge-rotation checks.
	ep := discoveryv1.Endpoint{
		Conditions: discoveryv1.EndpointConditions{
			Ready:       ptr.To(true),
			Terminating: ptr.To(true),
		},
	}
	if EndpointAvailable(ep) {
		t.Errorf("Ready=true, Terminating=true must NOT be available")
	}
}

func TestEndpointAvailable_ReadyFalseIsNotAvailable(t *testing.T) {
	ep := discoveryv1.Endpoint{
		Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(false)},
	}
	if EndpointAvailable(ep) {
		t.Errorf("Ready=false should never be available")
	}
}

// --- IsPodInRotation excludes terminating endpoints ---

func TestIsPodInRotation_TerminatingEndpointReportedNotInRotation(t *testing.T) {
	// Even with Ready=true, a terminating endpoint must not be
	// considered "in rotation" — Migrate would otherwise swap onto a
	// pod that's about to disappear.
	pod := testPod("ns", "p1")
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "s",
			Namespace: "ns",
			Labels:    map[string]string{discoveryv1.LabelServiceName: "svc"},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{
			Addresses: []string{"10.0.0.1"},
			Conditions: discoveryv1.EndpointConditions{
				Ready:       ptr.To(true),
				Terminating: ptr.To(true),
			},
			TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: "ns", Name: "p1"},
		}},
	}
	c := newDrainTestClient(t, slice)
	in, err := IsPodInRotation(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if in {
		t.Errorf("terminating endpoint must not be reported as in-rotation")
	}
}

func TestIsPodInRotation_ReadyTrueNotTerminatingReportedInRotation(t *testing.T) {
	pod := testPod("ns", "p1")
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "s",
			Namespace: "ns",
			Labels:    map[string]string{discoveryv1.LabelServiceName: "svc"},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{
			Addresses: []string{"10.0.0.1"},
			Conditions: discoveryv1.EndpointConditions{
				Ready:       ptr.To(true),
				Terminating: ptr.To(false),
			},
			TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: "ns", Name: "p1"},
		}},
	}
	c := newDrainTestClient(t, slice)
	in, err := IsPodInRotation(context.Background(), c, "ns", "svc", pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !in {
		t.Errorf("non-terminating Ready endpoint must be reported as in-rotation")
	}
}

// TestBatcher_IsPodRoutedAbstainsWithoutSlices: the drain gate needs an
// answer either way and resolves an empty slice list against the
// Service's existence. An observation of the pod must not: a missing or
// not-yet-propagated Service is a fact about the Service, not evidence
// that the pod stopped serving, so the reading abstains and the pod
// stays routed — and the Service lookup the gate needs is never made.
func TestBatcher_IsPodRoutedAbstainsWithoutSlices(t *testing.T) {
	tests := []struct {
		name string
		objs []client.Object
	}{
		{name: "absent service"},
		{
			name: "service without slices",
			objs: []client.Object{&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns"}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cr := &countingReader{Reader: newDrainTestClient(t, tt.objs...)}
			routed, err := NewBatcher(cr, "ns").IsPodRouted(context.Background(), "svc", testPod("ns", "p1"))
			if err != nil {
				t.Fatalf("IsPodRouted: %v", err)
			}
			if !routed {
				t.Errorf("IsPodRouted: got false want true; an empty slice list is not a reading")
			}
			if cr.serviceGets != 0 {
				t.Errorf("Service GETs: got %d want 0; the abstain needs no Service lookup", cr.serviceGets)
			}
		})
	}
}

// TestBatcher_IsPodRoutedReadsTheSameSlicesAsTheGate pins the two views
// against one read: with slices present they are exact opposites, and
// the LIST behind them runs once.
func TestBatcher_IsPodRoutedReadsTheSameSlicesAsTheGate(t *testing.T) {
	pod := testPod("ns", "p1")
	tests := []struct {
		name       string
		endpoints  []endpointSpec
		wantRouted bool
	}{
		{
			name:       "ready endpoint",
			endpoints:  []endpointSpec{{podName: "p1", address: "10.0.0.1", ready: ptr.To(true)}},
			wantRouted: true,
		},
		{
			name:      "endpoint for another pod",
			endpoints: []endpointSpec{{podName: "p-other", address: "10.0.0.2", ready: ptr.To(true)}},
		},
		{
			name:      "endpoint not ready",
			endpoints: []endpointSpec{{podName: "p1", address: "10.0.0.1", ready: ptr.To(false)}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cr := &countingReader{Reader: newDrainTestClient(t, sliceForService("ns", "svc-1", "svc", tt.endpoints...))}
			b := NewBatcher(cr, "ns")
			routed, err := b.IsPodRouted(context.Background(), "svc", pod)
			if err != nil {
				t.Fatalf("IsPodRouted: %v", err)
			}
			drained, err := b.IsPodDrained(context.Background(), "svc", pod)
			if err != nil {
				t.Fatalf("IsPodDrained: %v", err)
			}
			if routed != tt.wantRouted || drained == routed {
				t.Errorf("routed=%v drained=%v, want routed=%v and the two opposed", routed, drained, tt.wantRouted)
			}
			if cr.sliceLists != 1 {
				t.Errorf("EndpointSlice LISTs: got %d want 1 for both views", cr.sliceLists)
			}
		})
	}
}

func TestBatcher_IsPodRoutedRejectsInvalidInput(t *testing.T) {
	cr := &countingReader{Reader: newDrainTestClient(t)}
	b := NewBatcher(cr, "ns")
	if _, err := b.IsPodRouted(context.Background(), "svc", nil); err == nil {
		t.Error("expected error for nil pod")
	}
	if _, err := b.IsPodRouted(context.Background(), "", testPod("ns", "p1")); err == nil {
		t.Error("expected error for empty service name")
	}
	if cr.sliceLists != 0 || cr.serviceGets != 0 {
		t.Errorf("invalid inputs must perform no reads, got LIST=%d GET=%d", cr.sliceLists, cr.serviceGets)
	}
}

func TestBatcher_ReplacementWaitsForItsOwnEndpoint(t *testing.T) {
	withoutAddress := testPod("ns", "replacement")
	pod := withoutAddress.DeepCopy()
	pod.Status.PodIP = "192.0.2.1"
	pod.Status.PodIPs = []corev1.PodIP{{IP: pod.Status.PodIP}, {IP: "2001:db8::2"}}
	for _, tc := range []struct {
		name    string
		pod     *corev1.Pod
		uid     types.UID
		address string
		serves  bool
	}{
		{"endpoint still names the previous pod", pod, "previous-uid", pod.Status.PodIP, false},
		{"endpoint names the current pod", pod, pod.UID, pod.Status.PodIP, true},
		{"endpoint lists the current pod address", pod, "", pod.Status.PodIP, true},
		{"endpoint lists the second pod address", pod, "", "2001:db8::2", true},
		{"endpoint lists the previous pod address", pod, "", "192.0.2.9", false},
		{"previous UID before the pod has an address", withoutAddress, "previous-uid", pod.Status.PodIP, false},
		{"current UID before the pod has an address", withoutAddress, pod.UID, pod.Status.PodIP, true},
		{"name only before the pod has an address", withoutAddress, "", pod.Status.PodIP, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := tc.pod
			slice := sliceForService(pod.Namespace, "slice", "svc", endpointSpec{
				podName: pod.Name, address: tc.address, ready: ptr.To(true),
			})
			if tc.address == "2001:db8::2" {
				slice.AddressType = discoveryv1.AddressTypeIPv6
			}
			slice.Endpoints[0].TargetRef.UID = tc.uid
			reader := &countingReader{Reader: newDrainTestClient(t, slice)}
			routes := NewBatcher(reader, pod.Namespace)
			if routed, err := routes.IsPodRouted(t.Context(), "svc", pod); err != nil || !routed {
				t.Fatalf("the Service lists the pod name: routed = %t, error = %v", routed, err)
			}
			for _, required := range []bool{true, false} {
				got, err := routes.PodCanReceiveTraffic(t.Context(), "svc", pod, required)
				if err != nil || got != tc.serves {
					t.Fatalf("pod %s with endpoint UID %q, endpoint required %t: can receive traffic = %t, want %t, error = %v",
						pod.UID, tc.uid, required, got, tc.serves, err)
				}
			}
			if reader.sliceLists != 1 {
				t.Fatalf("read EndpointSlices %d times, want 1", reader.sliceLists)
			}
		})
	}
}

// --- Batcher: RoutesNothing, the absence rule asked on its own ---

func TestBatcher_RoutesNothing_NoSlicesAndNoService(t *testing.T) {
	// Nothing is labelled for the Service and the Service does not exist:
	// no request can reach any pod through it.
	cr := &countingReader{Reader: newDrainTestClient(t)}
	b := NewBatcher(cr, "ns")
	routesNothing, err := b.RoutesNothing(context.Background(), "svc")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !routesNothing {
		t.Fatalf("expected routesNothing=true with no slices and no Service")
	}
	if cr.sliceLists != 1 || cr.serviceGets != 1 {
		t.Fatalf("expected one slice LIST and one Service GET, got %d and %d", cr.sliceLists, cr.serviceGets)
	}
}

func TestBatcher_RoutesNothing_ServiceExistsWithoutSlices(t *testing.T) {
	// The Service exists and its slices are not written yet: the endpoints
	// controller is behind, and a pod may be published any moment.
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns"}}
	b := NewBatcher(newDrainTestClient(t, svc), "ns")
	routesNothing, err := b.RoutesNothing(context.Background(), "svc")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if routesNothing {
		t.Fatalf("a Service with no slice yet routes; got routesNothing=true")
	}
}

func TestBatcher_RoutesNothing_SliceWithoutThePodRoutes(t *testing.T) {
	// A slice labelled for the Service stands, naming no pod or another
	// pod: the Service routes, whatever it says about the pod asked about.
	cr := &countingReader{Reader: newDrainTestClient(t, sliceForService("ns", "svc-1", "svc"))}
	b := NewBatcher(cr, "ns")
	routesNothing, err := b.RoutesNothing(context.Background(), "svc")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if routesNothing {
		t.Fatalf("a Service with a slice routes; got routesNothing=true")
	}
	if cr.serviceGets != 0 {
		t.Fatalf("a non-empty slice list must not GET the Service, got %d GETs", cr.serviceGets)
	}
}

func TestBatcher_RoutesNothing_ReadsOnceBesideTheRotationReading(t *testing.T) {
	// The rotation reading and the absence rule read the same list and the
	// same Service lookup: one LIST and one GET for the pass, however many
	// times either is asked.
	pod := testPod("ns", "p1")
	cr := &countingReader{Reader: newDrainTestClient(t)}
	b := NewBatcher(cr, "ns")
	for i := 0; i < 2; i++ {
		inRotation, err := b.IsPodInRotation(context.Background(), "svc", pod)
		if err != nil || inRotation {
			t.Fatalf("IsPodInRotation with no slices: got (%v, %v) want (false, nil)", inRotation, err)
		}
		routesNothing, err := b.RoutesNothing(context.Background(), "svc")
		if err != nil || !routesNothing {
			t.Fatalf("RoutesNothing with no slices and no Service: got (%v, %v) want (true, nil)", routesNothing, err)
		}
	}
	if cr.sliceLists != 1 || cr.serviceGets != 1 {
		t.Fatalf("expected one slice LIST and one Service GET, got %d and %d", cr.sliceLists, cr.serviceGets)
	}
}

func TestBatcher_RoutesNothing_EmptyServiceNameRejected(t *testing.T) {
	b := NewBatcher(newDrainTestClient(t), "ns")
	if _, err := b.RoutesNothing(context.Background(), ""); err == nil {
		t.Fatal("expected error for empty service name")
	}
}

func TestBatcher_RoutesNothing_ReturnsTheReadErrors(t *testing.T) {
	listFailed := errors.New("list failed")
	cr := &countingReader{Reader: newDrainTestClient(t), listErr: listFailed}
	if _, err := NewBatcher(cr, "ns").RoutesNothing(context.Background(), "svc"); !errors.Is(err, listFailed) {
		t.Fatalf("expected the slice list error, got %v", err)
	}
	getFailed := errors.New("get failed")
	cr = &countingReader{Reader: newDrainTestClient(t), getErr: getFailed}
	if _, err := NewBatcher(cr, "ns").RoutesNothing(context.Background(), "svc"); !errors.Is(err, getFailed) {
		t.Fatalf("expected the Service lookup error, got %v", err)
	}
}

// Reading endpoints leaves the cached slices intact.

// heldSlices is a Service's EndpointSlices held as the informer cache holds
// them: one pod routed, one draining, one of another Service, one of
// another namespace; with a copy of each to prove them unchanged.
func heldSlices() (held []client.Object, before []client.Object) {
	held = []client.Object{
		sliceForService("ns", "svc-1", "svc", endpointSpec{podName: "routed", address: "10.0.0.1", ready: ptr.To(true)}),
		sliceForService("ns", "svc-2", "svc", endpointSpec{podName: "draining", address: "10.0.0.2", ready: ptr.To(false)}),
		sliceForService("ns", "other-1", "other", endpointSpec{podName: "elsewhere", address: "10.0.0.3", ready: ptr.To(true)}),
		sliceForService("far", "svc-1", "svc", endpointSpec{podName: "far", address: "10.0.0.4", ready: ptr.To(true)}),
	}
	for _, obj := range held {
		before = append(before, obj.DeepCopyObject().(client.Object))
	}
	return held, before
}

func checkHeldUnchanged(t *testing.T, held, before []client.Object) {
	t.Helper()
	for i := range held {
		if !equality.Semantic.DeepEqual(held[i], before[i]) {
			t.Errorf("the reading changed the held slice %s/%s", held[i].GetNamespace(), held[i].GetName())
		}
	}
}

// TestEndpointSlicesForService_ListsTheServicesSlicesOfTheNamespace holds the
// list to the Service's own slices in the namespace, in one list.
func TestEndpointSlicesForService_ListsTheServicesSlicesOfTheNamespace(t *testing.T) {
	held, before := heldSlices()
	reader := fakeclient.ReadFromMemory(held...)
	slices, err := EndpointSlicesForService(context.Background(), reader, "ns", "svc")
	if err != nil {
		t.Fatalf("EndpointSlicesForService: %v", err)
	}
	if len(slices) != 2 || slices[0].Name != "svc-1" || slices[1].Name != "svc-2" {
		t.Fatalf("listed %d slices, want svc-1 and svc-2 of namespace ns", len(slices))
	}
	if reader.Lists != 1 {
		t.Fatalf("listed %d times, want once", reader.Lists)
	}
	checkHeldUnchanged(t, held, before)
}

// TestBatcher_LeavesTheHeldSlicesAsTheyWere holds the drain and rotation
// readings to reading alone: the slices the cache holds are the same
// objects after every reading of the Batcher.
func TestBatcher_LeavesTheHeldSlicesAsTheyWere(t *testing.T) {
	held, before := heldSlices()
	reader := fakeclient.ReadFromMemory(held...)
	b := NewBatcher(reader, "ns")
	ctx := context.Background()
	readings := map[string]bool{}
	for _, name := range []string{"routed", "draining", "absent"} {
		pod := testPod("ns", name)
		drained, err := b.IsPodDrained(ctx, "svc", pod)
		if err != nil {
			t.Fatalf("IsPodDrained(%s): %v", name, err)
		}
		inRotation, err := b.IsPodInRotation(ctx, "svc", pod)
		if err != nil {
			t.Fatalf("IsPodInRotation(%s): %v", name, err)
		}
		readings[name+" drained"], readings[name+" in rotation"] = drained, inRotation
	}
	want := map[string]bool{
		"routed drained": false, "routed in rotation": true,
		"draining drained": true, "draining in rotation": false,
		"absent drained": true, "absent in rotation": false,
	}
	for name, reading := range want {
		if readings[name] != reading {
			t.Errorf("%s = %v, want %v", name, readings[name], reading)
		}
	}
	if reader.Lists != 1 {
		t.Errorf("the Batcher listed %d times, want once for the Service", reader.Lists)
	}
	checkHeldUnchanged(t, held, before)
	if list := (&discoveryv1.EndpointSliceList{}); reader.List(ctx, list, client.InNamespace("ns")) != nil || len(list.Items) != 3 {
		t.Errorf("the namespace holds %d slices after the readings, want 3", len(list.Items))
	}
}

// Endpoint lookups stay within their allocation budget as the service grows.

// updateEndpointIndexAllocations re-records the endpoint index's golden.
var updateEndpointIndexAllocations = flag.Bool("update-endpoint-index", false, "re-record testdata/endpoint_index_allocations.json from this run")

// indexFleetEndpointsPerSlice is the endpoints controller's slice size in
// the fixture: a Service of 4,000 pods spans 40 slices.
const indexFleetEndpointsPerSlice = 100

// indexFleetNamespace is the one namespace of the fixture.
const indexFleetNamespace = "fleet"

// indexedService is one routed Service's EndpointSlices as the endpoints
// controller keeps them, with the pods a pass reads against them. Every
// routed pod of the Component (a gang's leader, a single pod itself) is one
// endpoint. At rest every endpoint is Ready, Serving and not Terminating.
// Under a roll the first terminating endpoints are Ready and Terminating,
// the pods leaving; the notReady after them are not Ready, the pods coming
// up.
type indexedService struct {
	// name is <shape>/<component>, or <shape>/<component>/rolling.
	name    string
	service string
	slices  []discoveryv1.EndpointSlice
	pods    []*corev1.Pod
	// terminating and notReady count the endpoints in those states, from
	// the front of the list.
	terminating, notReady int
	// built is the index of the last build, kept so the build is not
	// optimized away.
	built endpointIndex
}

// indexedServices is every routed Service of the coordination pass
// fixture's reference shapes, the fleet of 1,725 gangs of two, and the
// quarter shape under a roll at a budget of ten percent: a tenth of its
// pods leaving, a tenth coming up.
func indexedServices() []*indexedService {
	shapes := []struct {
		name                  string
		endpoints             int
		terminating, notReady int
	}{
		{name: "engine/1000x1", endpoints: 1000},
		{name: "engine/4000x1", endpoints: 4000},
		{name: "engine/160x8", endpoints: 160},
		{name: "engine/1725x2", endpoints: 1725},
		{name: "prefill-decode/12:8/engine", endpoints: 12},
		{name: "prefill-decode/12:8/decoder", endpoints: 8},
		{name: "prefill-decode/12:8/router", endpoints: 4},
		{name: "prefill-decode/30:10/engine", endpoints: 30},
		{name: "prefill-decode/30:10/decoder", endpoints: 10},
		{name: "prefill-decode/30:10/router", endpoints: 4},
		{name: "engine/1000x1/rolling", endpoints: 1000, terminating: 100, notReady: 100},
	}
	out := make([]*indexedService, 0, len(shapes))
	for _, shape := range shapes {
		out = append(out, newIndexedService(shape.name, shape.endpoints, shape.terminating, shape.notReady))
	}
	return out
}

// newIndexedService builds the Service's slices and pods for the shape.
func newIndexedService(name string, endpoints, terminating, notReady int) *indexedService {
	s := &indexedService{name: name, service: "svc-" + strconv.Itoa(endpoints), terminating: terminating, notReady: notReady}
	for idx := 0; idx < endpoints; idx++ {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: indexFleetNamespace,
			Name:      s.service + "-engine-" + strconv.Itoa(idx) + "-0",
			UID:       types.UID("uid-" + strconv.Itoa(idx)),
		}}
		s.pods = append(s.pods, pod)
		if idx%indexFleetEndpointsPerSlice == 0 {
			s.slices = append(s.slices, discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: indexFleetNamespace,
					Name:      s.service + "-" + strconv.Itoa(idx/indexFleetEndpointsPerSlice),
					Labels:    map[string]string{discoveryv1.LabelServiceName: s.service},
				},
				AddressType: discoveryv1.AddressTypeIPv4,
				Ports:       []discoveryv1.EndpointPort{{Name: ptr.To("serving"), Port: ptr.To(int32(8000)), Protocol: ptr.To(corev1.ProtocolTCP)}},
			})
		}
		ready, leaving := idx >= terminating+notReady || idx < terminating, idx < terminating
		slice := &s.slices[len(s.slices)-1]
		slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{
			Addresses:  []string{"10." + strconv.Itoa(idx/65536%256) + "." + strconv.Itoa(idx/256%256) + "." + strconv.Itoa(idx%256)},
			Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(ready), Serving: ptr.To(ready), Terminating: ptr.To(leaving)},
			NodeName:   ptr.To("node-" + strconv.Itoa(idx)),
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
		})
	}
	return s
}

// index builds the Service's endpoint index, as a Batcher does the first
// time a pass reads the Service.
func (s *indexedService) index() {
	s.built = indexEndpoints(s.slices)
}

// batcherReadings reads every pod of the Service through a Batcher over a
// cache stand-in that hands out the held slices, and counts the answers.
type batcherReadings struct {
	drained, routed, inRotation int
}

// read answers the three readings for every pod off one read of the
// Service and counts them; the first reading lists and indexes, the rest
// look up.
func (s *indexedService) read(b *Batcher) (batcherReadings, error) {
	ctx := context.Background()
	var n batcherReadings
	for _, pod := range s.pods {
		drained, err := b.IsPodDrained(ctx, s.service, pod)
		if err != nil {
			return n, err
		}
		routed, err := b.IsPodRouted(ctx, s.service, pod)
		if err != nil {
			return n, err
		}
		inRotation, err := b.IsPodInRotation(ctx, s.service, pod)
		if err != nil {
			return n, err
		}
		if drained {
			n.drained++
		}
		if routed {
			n.routed++
		}
		if inRotation {
			n.inRotation++
		}
	}
	return n, nil
}

// checkReadings holds the Batcher's answers over the Service to the shape:
// a pod is routed unless its endpoint is not Ready, in rotation unless it
// is also Terminating, drained when not routed; the Service is listed once
// and no slice is copied; and once the Service is read, the readings of
// every pod allocate nothing.
func (s *indexedService) checkReadings(t *testing.T) {
	t.Helper()
	held := make([]*discoveryv1.EndpointSlice, len(s.slices))
	for i := range s.slices {
		held[i] = &s.slices[i]
	}
	reader := fakeclient.ReadFromMemory(slicesAsObjects(held)...)
	b := NewBatcher(reader, indexFleetNamespace)
	n, err := s.read(b)
	if err != nil {
		t.Fatalf("%s: %v", s.name, err)
	}
	want := batcherReadings{drained: s.notReady, routed: len(s.pods) - s.notReady, inRotation: len(s.pods) - s.notReady - s.terminating}
	if n != want {
		t.Errorf("%s: the readings count %+v over %d pods, want %+v", s.name, n, len(s.pods), want)
	}
	if reader.Lists != 1 || reader.Copies != 0 {
		t.Errorf("%s: the Batcher listed %d times and the cache copied %d slices, want one list and no copy", s.name, reader.Lists, reader.Copies)
	}
	if allocations := allocbudget.Measure(func() { _, _ = s.read(b) }); allocations != 0 {
		t.Errorf("%s: the readings of %d pods after the read allocate %d times, want none", s.name, len(s.pods), allocations)
	}
}

// TestEndpointIndexAtRestStaysWithinBudget holds what the index of one
// routed Service's EndpointSlices costs, per reference shape. A Batcher
// builds it the first time a pass reads the Service: the coordination pass
// once per routed Service on every pass, the drain and rotation gates for
// the pods of an attempt in flight.
func TestEndpointIndexAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "endpoint_index_allocations.json"), *updateEndpointIndexAllocations)
	defer golden.Close()
	for _, s := range indexedServices() {
		allocations, bytes := allocbudget.Smallest(s.index)
		golden.CheckCount(s.name+"/allocations", allocations)
		golden.CheckCount(s.name+"/bytes", bytes)
		s.checkReadings(t)
	}
}

// BenchmarkEndpointIndex prints the time of one index build per shape,
// with its endpoints beside it.
func BenchmarkEndpointIndex(b *testing.B) {
	for _, s := range indexedServices() {
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				s.index()
			}
			b.ReportMetric(float64(len(s.pods)), "endpoints/op")
		})
	}
}

// Indexed lookups agree with reading every endpoint for the pod.

// slicesAsObjects is the slices as a cache stand-in holds them.
func slicesAsObjects(slices []*discoveryv1.EndpointSlice) []client.Object {
	out := make([]client.Object, 0, len(slices))
	for _, slice := range slices {
		out = append(out, slice)
	}
	return out
}

// endpointNamesPod is the naming rule of the index, written out: a
// TargetRef of kind Pod or of no kind, with the pod's name, in the pod's
// namespace or in no namespace. An endpoint with no TargetRef names no pod.
func endpointNamesPod(ep *discoveryv1.Endpoint, pod *corev1.Pod) bool {
	ref := ep.TargetRef
	if ref == nil || (ref.Kind != "" && ref.Kind != "Pod") || ref.Name != pod.Name {
		return false
	}
	return ref.Namespace == "" || ref.Namespace == pod.Namespace
}

// readingsByTheRule is the rule the index answers, written out as a walk
// over every endpoint of the Service's slices: the pod is routed when some
// endpoint naming it is Ready (a missing Ready reads as Ready), and in
// rotation when some endpoint naming it is Ready and not Terminating (a
// missing Terminating reads as not terminating).
func readingsByTheRule(slices []discoveryv1.EndpointSlice, pod *corev1.Pod) (routed, inRotation bool) {
	for i := range slices {
		for j := range slices[i].Endpoints {
			ep := &slices[i].Endpoints[j]
			if !endpointNamesPod(ep, pod) {
				continue
			}
			ready := ep.Conditions.Ready == nil || *ep.Conditions.Ready
			terminating := ep.Conditions.Terminating != nil && *ep.Conditions.Terminating
			routed = routed || ready
			inRotation = inRotation || (ready && !terminating)
		}
	}
	return routed, inRotation
}

// podReadings is the Batcher's three answers for one pod.
type podReadings struct {
	drained, routed, inRotation bool
}

// batcherReadingsOf asks the Batcher's three readings for pod against service.
func batcherReadingsOf(t *testing.T, b *Batcher, service string, pod *corev1.Pod) podReadings {
	t.Helper()
	ctx := context.Background()
	drained, err := b.IsPodDrained(ctx, service, pod)
	if err != nil {
		t.Fatalf("IsPodDrained(%s/%s): %v", pod.Namespace, pod.Name, err)
	}
	routed, err := b.IsPodRouted(ctx, service, pod)
	if err != nil {
		t.Fatalf("IsPodRouted(%s/%s): %v", pod.Namespace, pod.Name, err)
	}
	inRotation, err := b.IsPodInRotation(ctx, service, pod)
	if err != nil {
		t.Fatalf("IsPodInRotation(%s/%s): %v", pod.Namespace, pod.Name, err)
	}
	return podReadings{drained: drained, routed: routed, inRotation: inRotation}
}

// ruleEndpoint builds one endpoint whose TargetRef names pod, with the Ready
// and Terminating conditions given; a nil pointer leaves the condition out.
func ruleEndpoint(pod *corev1.Pod, ready, terminating *bool) discoveryv1.Endpoint {
	return discoveryv1.Endpoint{
		Addresses:  []string{"10.0.0.1"},
		Conditions: discoveryv1.EndpointConditions{Ready: ready, Terminating: terminating},
		TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name},
	}
}

// ruleSlice builds one slice of service in namespace with the endpoints.
func ruleSlice(namespace, name, service string, endpoints ...discoveryv1.Endpoint) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: map[string]string{discoveryv1.LabelServiceName: service}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints:   endpoints,
	}
}

// withRef rewrites the endpoint's TargetRef kind and namespace.
func withRef(ep discoveryv1.Endpoint, kind, namespace string) discoveryv1.Endpoint {
	ep.TargetRef = &corev1.ObjectReference{Kind: kind, Namespace: namespace, Name: ep.TargetRef.Name}
	return ep
}

// withoutRef drops the endpoint's TargetRef.
func withoutRef(ep discoveryv1.Endpoint) discoveryv1.Endpoint {
	ep.TargetRef = nil
	return ep
}

// TestEndpointIndex_ReadsEveryEndpointOfThePod holds the Batcher's three
// readings, picture by picture, to the rule: routed when some endpoint
// naming the pod is Ready, in rotation when one of those is not
// Terminating, drained when not routed. Every list holds a slice of the
// Service, so no reading falls back to the Service's existence.
func TestEndpointIndex_ReadsEveryEndpointOfThePod(t *testing.T) {
	yes, no := ptr.To(true), ptr.To(false)
	p := testPod("ns", "p1")
	far := testPod("far", "p1")
	other := testPod("ns", "p2")
	one := func(endpoints ...discoveryv1.Endpoint) []*discoveryv1.EndpointSlice {
		return []*discoveryv1.EndpointSlice{ruleSlice("ns", "svc-1", "svc", endpoints...)}
	}
	two := func(first, second discoveryv1.Endpoint) []*discoveryv1.EndpointSlice {
		return []*discoveryv1.EndpointSlice{ruleSlice("ns", "svc-1", "svc", first), ruleSlice("ns", "svc-2", "svc", second)}
	}
	rows := []struct {
		name               string
		slices             []*discoveryv1.EndpointSlice
		pod                *corev1.Pod
		routed, inRotation bool
	}{
		{"a Ready endpoint routes the pod and puts it in rotation", one(ruleEndpoint(p, yes, nil)), p, true, true},
		{"a Ready endpoint that is not Terminating does the same", one(ruleEndpoint(p, yes, no)), p, true, true},
		{"an endpoint with no Ready condition reads as Ready", one(ruleEndpoint(p, nil, nil)), p, true, true},
		{"a not-Ready endpoint routes nothing", one(ruleEndpoint(p, no, nil)), p, false, false},
		{"a Ready, Terminating endpoint routes the pod but keeps it out of rotation", one(ruleEndpoint(p, yes, yes)), p, true, false},
		{"a Terminating endpoint with no Ready condition is routed, out of rotation", one(ruleEndpoint(p, nil, yes)), p, true, false},
		{"a not-Ready, Terminating endpoint routes nothing", one(ruleEndpoint(p, no, yes)), p, false, false},
		{"two endpoints of the pod, not Ready then Ready", one(ruleEndpoint(p, no, nil), ruleEndpoint(p, yes, nil)), p, true, true},
		{"two endpoints of the pod, Ready then not Ready", one(ruleEndpoint(p, yes, nil), ruleEndpoint(p, no, nil)), p, true, true},
		{"two endpoints of the pod, Terminating then not Terminating", one(ruleEndpoint(p, yes, yes), ruleEndpoint(p, yes, no)), p, true, true},
		{"two endpoints of the pod, not Terminating then Terminating", one(ruleEndpoint(p, yes, no), ruleEndpoint(p, yes, yes)), p, true, true},
		{"the Terminating endpoint in the first slice, the other in the second", two(ruleEndpoint(p, yes, yes), ruleEndpoint(p, yes, no)), p, true, true},
		{"the other endpoint in the first slice, the Terminating one in the second", two(ruleEndpoint(p, yes, no), ruleEndpoint(p, yes, yes)), p, true, true},
		{"the not-Ready endpoint in the first slice, the Ready one in the second", two(ruleEndpoint(p, no, nil), ruleEndpoint(p, yes, nil)), p, true, true},
		{"the Ready endpoint in the first slice, the not-Ready one in the second", two(ruleEndpoint(p, yes, nil), ruleEndpoint(p, no, nil)), p, true, true},
		{"two Terminating endpoints of the pod keep it out of rotation", one(ruleEndpoint(p, yes, yes), ruleEndpoint(p, yes, yes)), p, true, false},
		{"two not-Ready endpoints route nothing", one(ruleEndpoint(p, no, nil), ruleEndpoint(p, no, nil)), p, false, false},
		{"the same endpoint listed twice counts once", one(ruleEndpoint(p, yes, nil), ruleEndpoint(p, yes, nil)), p, true, true},
		{"an endpoint naming another pod says nothing about this one", one(ruleEndpoint(other, yes, nil)), p, false, false},
		{"a TargetRef with no namespace names the pod in any namespace", one(withRef(ruleEndpoint(p, yes, nil), "Pod", "")), far, true, true},
		{"a TargetRef of another namespace names no pod of this one", one(ruleEndpoint(p, yes, nil)), far, false, false},
		{"a TargetRef of kind Node names no pod", one(withRef(ruleEndpoint(p, yes, nil), "Node", "ns")), p, false, false},
		{"a TargetRef of no kind names the pod", one(withRef(ruleEndpoint(p, yes, nil), "", "ns")), p, true, true},
		{"an endpoint with no TargetRef names no pod", one(withoutRef(ruleEndpoint(p, yes, nil))), p, false, false},
		{"a Serving endpoint that is not Ready routes nothing", one(func() discoveryv1.Endpoint {
			ep := ruleEndpoint(p, no, no)
			ep.Conditions.Serving = yes
			return ep
		}()), p, false, false},
		{"an endpoint of another Service's slice is not read", []*discoveryv1.EndpointSlice{ruleSlice("ns", "svc-1", "svc", ruleEndpoint(other, yes, nil)), ruleSlice("ns", "other-1", "other", ruleEndpoint(p, yes, nil))}, p, false, false},
		{"a slice of the Service in another namespace is not read", []*discoveryv1.EndpointSlice{ruleSlice("ns", "svc-1", "svc", ruleEndpoint(other, yes, nil)), ruleSlice("far", "svc-1", "svc", ruleEndpoint(p, yes, nil))}, p, false, false},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			reader := fakeclient.ReadFromMemory(slicesAsObjects(row.slices)...)
			got := batcherReadingsOf(t, NewBatcher(reader, "ns"), "svc", row.pod)
			want := podReadings{drained: !row.routed, routed: row.routed, inRotation: row.inRotation}
			if got != want {
				t.Errorf("the Batcher reads %+v, want %+v", got, want)
			}
			ofService := slicesOfService(row.slices, "ns", "svc")
			if routed, inRotation := readingsByTheRule(ofService, row.pod); routed != row.routed || inRotation != row.inRotation {
				t.Errorf("the rule reads routed=%v inRotation=%v, want %v %v: the row disagrees with the rule", routed, inRotation, row.routed, row.inRotation)
			}
			if reader.Lists != 1 || reader.Copies != 0 {
				t.Errorf("the Batcher listed %d times and the cache copied %d slices, want one list and no copy", reader.Lists, reader.Copies)
			}
		})
	}
}

// slicesOfService is the slices the Batcher's list hands back: the ones of
// service in namespace, in the order held.
func slicesOfService(slices []*discoveryv1.EndpointSlice, namespace, service string) []discoveryv1.EndpointSlice {
	var out []discoveryv1.EndpointSlice
	for _, slice := range slices {
		if slice.Namespace == namespace && slice.Labels[discoveryv1.LabelServiceName] == service {
			out = append(out, *slice)
		}
	}
	return out
}

// TestEndpointIndex_AgreesWithTheRuleOnRandomSlices reads 3,000 random
// slice lists through the Batcher and holds its three readings to the
// rule written out, for eight pods each: one to four slices, of the
// Service or another, in the namespace or another, with up to six
// endpoints whose TargetRef is missing or names one of three pods by any
// kind and namespace, under every Ready and Terminating value; the
// Service itself present or not. With no slice of the Service the Batcher
// answers from the Service's existence: drained when it is absent, routed
// either way, never in rotation.
func TestEndpointIndex_AgreesWithTheRuleOnRandomSlices(t *testing.T) {
	rng := rand.New(rand.NewSource(45))
	pick := func(options ...string) string { return options[rng.Intn(len(options))] }
	condition := func() *bool {
		switch rng.Intn(3) {
		case 0:
			return nil
		case 1:
			return ptr.To(true)
		default:
			return ptr.To(false)
		}
	}
	var pods []*corev1.Pod
	for _, namespace := range []string{"ns", "far"} {
		for _, name := range []string{"p0", "p1", "p2", "p3"} {
			pods = append(pods, testPod(namespace, name))
		}
	}
	for list := 0; list < 3000; list++ {
		var held []client.Object
		var slices []*discoveryv1.EndpointSlice
		for i := 1 + rng.Intn(4); i > 0; i-- {
			slice := ruleSlice(pick("ns", "ns", "ns", "far"), "s"+strconv.Itoa(i), pick("svc", "svc", "svc", "other"))
			for j := rng.Intn(7); j > 0; j-- {
				ep := discoveryv1.Endpoint{
					Addresses:  []string{"10.0." + strconv.Itoa(i) + "." + strconv.Itoa(j)},
					Conditions: discoveryv1.EndpointConditions{Ready: condition(), Serving: condition(), Terminating: condition()},
				}
				if rng.Intn(12) != 0 {
					ep.TargetRef = &corev1.ObjectReference{Kind: pick("Pod", "Pod", "Pod", "", "Node"), Namespace: pick("ns", "ns", "far", ""), Name: pick("p0", "p1", "p2")}
				}
				slice.Endpoints = append(slice.Endpoints, ep)
			}
			slices = append(slices, slice)
			held = append(held, slice)
		}
		serviceExists := rng.Intn(2) == 0
		if serviceExists {
			held = append(held, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "svc"}})
		}
		b := NewBatcher(fakeclient.ReadFromMemory(held...), "ns")
		ofService := slicesOfService(slices, "ns", "svc")
		for _, pod := range pods {
			got := batcherReadingsOf(t, b, "svc", pod)
			want := podReadings{drained: !serviceExists, routed: true}
			if len(ofService) > 0 {
				routed, inRotation := readingsByTheRule(ofService, pod)
				want = podReadings{drained: !routed, routed: routed, inRotation: inRotation}
			}
			if got != want {
				t.Fatalf("list %d, pod %s/%s: the Batcher reads %+v, the rule %+v over %d slices of the Service (service exists: %v)", list, pod.Namespace, pod.Name, got, want, len(ofService), serviceExists)
			}
		}
	}
}

// The cache supplies the service's slices without copying them.

// TestEndpointSlicesForService_AsksTheCacheForItsOwnSlices holds the list
// to the request the cache answers without a copy: the namespace, the
// Service's label, and the deep copy switched off. A plain fake client
// answers the request as the apiserver would, the switch unread.
func TestEndpointSlicesForService_AsksTheCacheForItsOwnSlices(t *testing.T) {
	lists := fakeclient.CountingVerb(fakeclient.List).OnKind(&discoveryv1.EndpointSliceList{})
	reader := fakeclient.New(t, lists,
		fakeclient.WithObjects(sliceForService("ns", "svc-1", "svc", endpointSpec{podName: "routed", address: "10.0.0.1", ready: ptr.To(true)})))
	slices, err := EndpointSlicesForService(context.Background(), reader, "ns", "svc")
	if err != nil {
		t.Fatalf("EndpointSlicesForService: %v", err)
	}
	if len(slices) != 1 || slices[0].Name != "svc-1" {
		t.Fatalf("listed %d slices, want svc-1", len(slices))
	}
	options := fakeclient.OptionsOf[client.ListOptions](lists)
	if len(options) != 1 {
		t.Fatalf("recorded %d EndpointSlice lists, want 1", len(options))
	}
	asked := options[0]
	if asked.Namespace != "ns" {
		t.Errorf("the list asked namespace %q, want ns", asked.Namespace)
	}
	if asked.LabelSelector == nil || asked.LabelSelector.String() != discoveryv1.LabelServiceName+"=svc" {
		t.Errorf("the list asked labels %v, want %s=svc", asked.LabelSelector, discoveryv1.LabelServiceName)
	}
	if asked.UnsafeDisableDeepCopy == nil || !*asked.UnsafeDisableDeepCopy {
		t.Errorf("the list asked for copies; want the cache's own slices (UnsafeDisableDeepCopy)")
	}
}

// TestEndpointSlicesForService_ReadsTheHeldSlicesWithoutACopy holds the
// list over a cache stand-in to no copy at all: the slices handed back are
// the held ones.
func TestEndpointSlicesForService_ReadsTheHeldSlicesWithoutACopy(t *testing.T) {
	held, before := heldSlices()
	reader := fakeclient.ReadFromMemory(held...)
	slices, err := EndpointSlicesForService(context.Background(), reader, "ns", "svc")
	if err != nil {
		t.Fatalf("EndpointSlicesForService: %v", err)
	}
	if reader.Copies != 0 {
		t.Errorf("the cache copied %d slices for the list, want none", reader.Copies)
	}
	if want := held[0].(*discoveryv1.EndpointSlice); len(slices) != 2 || slices[0].Endpoints[0].TargetRef != want.Endpoints[0].TargetRef {
		t.Errorf("the list handed back a copy of %s; want the held slice's own endpoints", want.Name)
	}
	checkHeldUnchanged(t, held, before)
}
