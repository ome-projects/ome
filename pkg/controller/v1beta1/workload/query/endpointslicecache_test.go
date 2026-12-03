package query

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// cachedEndpointSliceFixture is a slice with every part the transform drops
// and every part it keeps set, so the test tells the two apart.
func cachedEndpointSliceFixture() *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "example-model-engine-headless-0",
			UID:             "slice-a",
			ResourceVersion: "3",
			Namespace:       "team-a",
			Labels:          map[string]string{discoveryv1.LabelServiceName: "example-model-engine-headless"},
			Annotations:     map[string]string{"endpointslice.kubernetes.io/managed-by": "endpointslice-controller"},
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "endpointslice-controller", Operation: metav1.ManagedFieldsOperationUpdate}},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{
			Addresses: []string{"10.0.0.1", "10.0.0.2"},
			Conditions: discoveryv1.EndpointConditions{
				Ready:       ptr.To(true),
				Serving:     ptr.To(true),
				Terminating: ptr.To(false),
			},
			Hostname:           ptr.To("example-model-engine-0-default-0"),
			TargetRef:          &corev1.ObjectReference{Kind: "Pod", Namespace: "team-a", Name: "example-model-engine-0-default-0", UID: "01234567-89ab-4cde-8000-000000000000", APIVersion: "v1"},
			DeprecatedTopology: map[string]string{"topology.kubernetes.io/zone": "zone-a"},
			NodeName:           ptr.To("node-001"),
			Zone:               ptr.To("zone-a"),
			Hints:              &discoveryv1.EndpointHints{ForZones: []discoveryv1.ForZone{{Name: "zone-a"}}},
		}},
		Ports: []discoveryv1.EndpointPort{{Name: ptr.To("http"), Protocol: ptr.To(corev1.ProtocolTCP), Port: ptr.To(int32(30000))}},
	}
}

func TestEndpointSliceCacheTransformKeepsWhatTheControllersReadAndDropsTheRest(t *testing.T) {
	input := cachedEndpointSliceFixture()
	t.Run("one pod", func(t *testing.T) {
		checkCachedSlice(t, input, 0)
	})
	second := input.Endpoints[0].DeepCopy()
	second.Addresses = []string{"192.0.2.2"}
	second.Conditions = discoveryv1.EndpointConditions{Ready: ptr.To(false), Serving: ptr.To(false), Terminating: ptr.To(true)}
	second.TargetRef.Name = "other-pod"
	second.TargetRef.UID = "other-uid"
	withoutConditions := discoveryv1.Endpoint{
		Addresses: []string{"192.0.2.3"},
		TargetRef: &corev1.ObjectReference{Kind: "Pod", Name: "third-pod"},
	}
	input.Endpoints = append(input.Endpoints, *second, withoutConditions)
	t.Run("three pods", func(t *testing.T) {
		checkCachedSlice(t, input, 0, 1, 2)
	})
	t.Run("gateway address before two pods", func(t *testing.T) {
		input.Endpoints[0].TargetRef = nil
		checkCachedSlice(t, input, 1, 2)
	})
	t.Run("the publisher omitted the target kind", func(t *testing.T) {
		slice := cachedEndpointSliceFixture()
		slice.Endpoints[0].TargetRef.Kind = ""
		checkCachedSlice(t, slice, 0)
	})
	t.Run("another kind of target", func(t *testing.T) {
		slice := cachedEndpointSliceFixture()
		slice.Endpoints[0].TargetRef.Kind = "Node"
		cached, err := EndpointSliceCacheTransform()(slice)
		if err != nil {
			t.Fatal(err)
		}
		if got := cached.(*discoveryv1.EndpointSlice).Endpoints[0].Addresses; len(got) != 0 {
			t.Errorf("cached node addresses = %v, want none", got)
		}
	})
}

func checkCachedSlice(t *testing.T, input *discoveryv1.EndpointSlice, podIndexes ...int) {
	t.Helper()
	want := input.DeepCopy()
	want.ManagedFields = nil
	for _, i := range podIndexes {
		ep := want.Endpoints[i]
		want.Endpoints[i] = discoveryv1.Endpoint{
			Addresses: []string{ep.Addresses[0]}, Conditions: ep.Conditions, TargetRef: ep.TargetRef,
		}
	}
	cached, err := EndpointSliceCacheTransform()(input.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(want, cached.(*discoveryv1.EndpointSlice)); diff != "" {
		t.Errorf("cached EndpointSlice differs (-want +got)\n%s", diff)
	}
}

func TestEndpointSliceCacheTransformIsIdempotentAndLeavesOtherKindsAlone(t *testing.T) {
	transform := EndpointSliceCacheTransform()
	once, err := transform(cachedEndpointSliceFixture())
	if err != nil {
		t.Fatal(err)
	}
	want := once.(*discoveryv1.EndpointSlice).DeepCopy()
	twice, err := transform(once)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(want, twice.(*discoveryv1.EndpointSlice)); diff != "" {
		t.Errorf("applying the transform twice changed the slice (-want +got)\n%s", diff)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "example"}}
	kept, err := transform(pod)
	if err != nil {
		t.Fatal(err)
	}
	if kept.(*corev1.Pod).Name != "example" {
		t.Errorf("the transform changed a pod; it trims slices alone")
	}
}

// TestEndpointSliceCacheTransformLockRules holds one row per rule the
// broader tests above do not hold on their own.
func TestEndpointSliceCacheTransformLockRules(t *testing.T) {
	t.Run("a pod endpoint without addresses keeps its empty address list", func(t *testing.T) {
		slice := cachedEndpointSliceFixture()
		slice.Endpoints[0].Addresses = nil
		cached, err := EndpointSliceCacheTransform()(slice)
		if err != nil {
			t.Fatal(err)
		}
		if got := cached.(*discoveryv1.EndpointSlice).Endpoints[0].Addresses; len(got) != 0 {
			t.Errorf("cached pod addresses = %v, want none", got)
		}
	})
	t.Run("a pod endpoint with an empty address list keeps it empty", func(t *testing.T) {
		slice := cachedEndpointSliceFixture()
		slice.Endpoints[0].Addresses = []string{}
		cached, err := EndpointSliceCacheTransform()(slice)
		if err != nil {
			t.Fatal(err)
		}
		if got := cached.(*discoveryv1.EndpointSlice).Endpoints[0].Addresses; len(got) != 0 {
			t.Errorf("cached pod addresses = %v, want none", got)
		}
	})
	t.Run("an endpoint of another kind drops its addresses to nil", func(t *testing.T) {
		slice := cachedEndpointSliceFixture()
		slice.Endpoints[0].TargetRef.Kind = "Node"
		cached, err := EndpointSliceCacheTransform()(slice)
		if err != nil {
			t.Fatal(err)
		}
		if got := cached.(*discoveryv1.EndpointSlice).Endpoints[0].Addresses; got != nil {
			t.Errorf("cached node addresses = %#v, want nil", got)
		}
	})
}
