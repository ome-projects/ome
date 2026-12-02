package drain

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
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
