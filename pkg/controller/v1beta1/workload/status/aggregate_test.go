package status

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"math/rand"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	k8sptr "k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// The service's EndpointSlices identify its available pods.

const (
	pictureNamespace = "ns"
	pictureService   = "svc-headless"
)

// pictureSlice is one EndpointSlice of serviceName in namespace holding
// the endpoints given.
func pictureSlice(namespace, name, serviceName string, endpoints ...discoveryv1.Endpoint) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: namespace,
			Labels: map[string]string{discoveryv1.LabelServiceName: serviceName},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints:   endpoints,
	}
}

// podEndpoint is an endpoint naming podName with the conditions given; a
// nil condition is one the slice leaves unset.
func podEndpoint(podName string, ready, serving, terminating *bool) discoveryv1.Endpoint {
	return discoveryv1.Endpoint{
		Addresses:  []string{"10.0.0.1"},
		Conditions: discoveryv1.EndpointConditions{Ready: ready, Serving: serving, Terminating: terminating},
		TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pictureNamespace, Name: podName},
	}
}

// readAvailable is the availability reading of the Service over reader.
func readAvailable(t *testing.T, reader client.Reader) map[string]struct{} {
	t.Helper()
	set, err := AvailablePodSet(context.Background(), reader, pictureNamespace, pictureService)
	if err != nil {
		t.Fatalf("AvailablePodSet: %v", err)
	}
	return set
}

// TestAvailablePodSet_OnEveryPicture reads one endpoint in every picture of
// its conditions and its target and says whether its pod is available for
// new traffic: Ready (or Ready unset, which routes) and not Terminating,
// named by a target of kind Pod or of no kind; Serving is not asked, and a
// target of another namespace is kept by its name.
func TestAvailablePodSet_OnEveryPicture(t *testing.T) {
	yes, no := k8sptr.To(true), k8sptr.To(false)
	pod := func(ready, serving, terminating *bool) discoveryv1.Endpoint {
		return podEndpoint("pod-a", ready, serving, terminating)
	}
	withTarget := func(target *corev1.ObjectReference) discoveryv1.Endpoint {
		ep := pod(yes, yes, no)
		ep.TargetRef = target
		return ep
	}
	pictures := []struct {
		name      string
		endpoint  discoveryv1.Endpoint
		available bool
	}{
		{"ready, serving, not terminating", pod(yes, yes, no), true},
		{"ready with no other condition set", pod(yes, nil, nil), true},
		{"no condition set", pod(nil, nil, nil), true},
		{"ready, not serving", pod(yes, no, no), true},
		{"ready, terminating false", pod(yes, nil, no), true},
		{"not ready", pod(no, no, no), false},
		{"not ready, serving", pod(no, yes, no), false},
		{"ready, terminating", pod(yes, yes, yes), false},
		{"ready unset, terminating", pod(nil, nil, yes), false},
		{"target of kind Pod", withTarget(&corev1.ObjectReference{Kind: "Pod", Namespace: pictureNamespace, Name: "pod-a"}), true},
		{"target of no kind", withTarget(&corev1.ObjectReference{Namespace: pictureNamespace, Name: "pod-a"}), true},
		{"target of another namespace", withTarget(&corev1.ObjectReference{Kind: "Pod", Namespace: "elsewhere", Name: "pod-a"}), true},
		{"target of no namespace", withTarget(&corev1.ObjectReference{Kind: "Pod", Name: "pod-a"}), true},
		{"target of kind Node", withTarget(&corev1.ObjectReference{Kind: "Node", Name: "pod-a"}), false},
		{"no target", withTarget(nil), false},
	}
	for _, picture := range pictures {
		t.Run(picture.name, func(t *testing.T) {
			reader := fakeclient.ReadFromMemory(pictureSlice(pictureNamespace, "svc-1", pictureService, picture.endpoint))
			set := readAvailable(t, reader)
			_, available := set["pod-a"]
			if available != picture.available {
				t.Fatalf("available = %v, want %v; the set is %v", available, picture.available, set)
			}
			if len(set) > 1 {
				t.Fatalf("the set names %d pods, want at most the one endpoint's", len(set))
			}
		})
	}
}

// TestAvailablePodSet_ReadsTheServicesSlicesOfTheNamespaceOnce holds the
// reading to one list of the Service's own slices: a slice of another
// Service or of another namespace is not read, and a pod two slices name
// is one name.
func TestAvailablePodSet_ReadsTheServicesSlicesOfTheNamespaceOnce(t *testing.T) {
	yes := k8sptr.To(true)
	reader := fakeclient.ReadFromMemory(
		pictureSlice(pictureNamespace, "svc-1", pictureService, podEndpoint("pod-a", yes, yes, nil), podEndpoint("pod-b", yes, yes, nil)),
		pictureSlice(pictureNamespace, "svc-2", pictureService, podEndpoint("pod-b", yes, yes, nil), podEndpoint("pod-c", yes, yes, nil)),
		pictureSlice(pictureNamespace, "other-1", "other-headless", podEndpoint("pod-d", yes, yes, nil)),
		pictureSlice("elsewhere", "svc-1", pictureService, podEndpoint("pod-e", yes, yes, nil)),
	)
	set := readAvailable(t, reader)
	want := map[string]struct{}{"pod-a": {}, "pod-b": {}, "pod-c": {}}
	if !maps.Equal(set, want) {
		t.Fatalf("the set is %v, want %v", set, want)
	}
	if reader.Lists != 1 {
		t.Fatalf("the reading listed %d times, want once", reader.Lists)
	}
}

func TestAvailablePodSet_NoSliceIsAnEmptySet(t *testing.T) {
	set := readAvailable(t, fakeclient.ReadFromMemory())
	if len(set) != 0 {
		t.Fatalf("the set is %v, want empty", set)
	}
}

func TestAvailablePodSet_AListErrorIsTheReadingsError(t *testing.T) {
	refused := errors.New("the cache is not synced")
	reader := fakeclient.New(t, fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, refused))
	set, err := AvailablePodSet(context.Background(), reader, pictureNamespace, pictureService)
	if !errors.Is(err, refused) {
		t.Fatalf("err = %v, want the list's error", err)
	}
	if set != nil {
		t.Fatalf("the set is %v on a failed list, want none", set)
	}
}

// TestAvailablePodSet_LeavesTheHeldSlicesAsTheyWere holds the reading to
// reading alone: the slices the cache holds are the same objects after it,
// endpoint by endpoint.
func TestAvailablePodSet_LeavesTheHeldSlicesAsTheyWere(t *testing.T) {
	f := newAvailablePodSetFixture(availablePodSetShape{name: "picture", instances: 250, podsPerInstance: 1})
	for i := 0; i < 3; i++ {
		f.read(t)
		f.checkReading(t, "picture")
	}
}

// The available pod set agrees for stored EndpointSlices and their copies.

// randomEndpoint draws one endpoint: each condition set true, set false or
// unset; the target a Pod, of no kind, of another kind, or absent; the
// name one of a few so slices overlap.
func randomEndpoint(r *rand.Rand) discoveryv1.Endpoint {
	draw := func() *bool {
		switch r.Intn(3) {
		case 0:
			return nil
		case 1:
			v := false
			return &v
		default:
			v := true
			return &v
		}
	}
	ep := discoveryv1.Endpoint{
		Addresses:  []string{fmt.Sprintf("10.0.0.%d", r.Intn(250))},
		Conditions: discoveryv1.EndpointConditions{Ready: draw(), Serving: draw(), Terminating: draw()},
	}
	name := fmt.Sprintf("pod-%d", r.Intn(6))
	switch r.Intn(5) {
	case 0:
		ep.TargetRef = nil
	case 1:
		ep.TargetRef = &corev1.ObjectReference{Name: name}
	case 2:
		ep.TargetRef = &corev1.ObjectReference{Kind: "Node", Name: name}
	default:
		ep.TargetRef = &corev1.ObjectReference{Kind: "Pod", Namespace: pictureNamespace, Name: name}
	}
	return ep
}

// randomSlices draws the slices a namespace holds: the Service's own and
// a few of another Service or another namespace.
func randomSlices(r *rand.Rand) []client.Object {
	var slices []client.Object
	for i, n := 0, 1+r.Intn(4); i < n; i++ {
		namespace, service := pictureNamespace, pictureService
		switch r.Intn(6) {
		case 0:
			service = "other-headless"
		case 1:
			namespace = "elsewhere"
		}
		endpoints := make([]discoveryv1.Endpoint, r.Intn(5))
		for j := range endpoints {
			endpoints[j] = randomEndpoint(r)
		}
		slices = append(slices, pictureSlice(namespace, fmt.Sprintf("slice-%d", i), service, endpoints...))
	}
	return slices
}

// TestAvailablePodSet_AgreesOnTheHeldSlicesAndTheirCopies holds the reading
// over the cache's own slices to the reading over copies of them, the
// answer the apiserver's client gives, on random pictures of a namespace.
func TestAvailablePodSet_AgreesOnTheHeldSlicesAndTheirCopies(t *testing.T) {
	r := rand.New(rand.NewSource(32))
	for i := 0; i < 500; i++ {
		slices := randomSlices(r)
		uncopied := readAvailable(t, fakeclient.ReadFromMemory(slices...))
		copied := readAvailable(t, fakeclient.New(t, fakeclient.WithObjects(slices...)))
		if !maps.Equal(uncopied, copied) {
			t.Fatalf("picture %d: over the held slices the set is %v, over their copies %v", i, uncopied, copied)
		}
	}
}

// Reading available pods across many instances bounds memory allocations.

var updateAvailablePodSetGolden = flag.Bool("update-available-pod-set", false, "re-record testdata/available_pod_set_allocations.json from this run")

const (
	availabilityNamespace = "default"
	availabilityOwner     = "example-service"
	// availabilityEndpointsPerSlice is the endpointslice controller's
	// default slice size.
	availabilityEndpointsPerSlice = 100
)

// availablePodSetShape is a Component at rest: every Instance Ready, its
// routed pod a Ready endpoint of the headless Service. A Service publishes
// the leader of a gang and never a worker, so a gang is one endpoint.
type availablePodSetShape struct {
	name            string
	instances       int
	podsPerInstance int
}

func availablePodSetShapes() []availablePodSetShape {
	return []availablePodSetShape{
		{name: "1000x1", instances: 1000, podsPerInstance: 1},
		{name: "4000x1", instances: 4000, podsPerInstance: 1},
		{name: "160x8", instances: 160, podsPerInstance: 8},
		{name: "1725x2", instances: 1725, podsPerInstance: 2},
	}
}

// routedPodName is the name of the pod the Service publishes for an
// Instance: its single pod, or the leader of its gang.
func routedPodName(shape availablePodSetShape, index int) string {
	runner := types.RunnerDefault
	if shape.podsPerInstance > 1 {
		runner = types.RunnerLeader
	}
	return query.PodName(availabilityOwner, types.ComponentEngine, int32(index), runner, 0)
}

// availabilityEndpoint is an endpoint as the endpointslice controller
// writes one for a Ready pod: the address, the three conditions, the pod
// reference with its UID, the node and the zone.
func availabilityEndpoint(podName string, index int) discoveryv1.Endpoint {
	return discoveryv1.Endpoint{
		Addresses: []string{fmt.Sprintf("10.%d.%d.%d", index/65536%256, index/256%256, index%256)},
		Conditions: discoveryv1.EndpointConditions{
			Ready: k8sptr.To(true), Serving: k8sptr.To(true), Terminating: k8sptr.To(false),
		},
		TargetRef: &corev1.ObjectReference{
			Kind: "Pod", Namespace: availabilityNamespace, Name: podName,
			UID: k8stypes.UID(podName + "-uid"),
		},
		NodeName: k8sptr.To(fmt.Sprintf("node-%d", index%64)),
		Zone:     k8sptr.To(fmt.Sprintf("zone-%d", index%3)),
	}
}

// availabilitySlices builds the headless Service's EndpointSlices for the
// shape, filled to the controller's slice size, with the names the
// availability reading must find.
func availabilitySlices(shape availablePodSetShape) ([]client.Object, map[string]struct{}) {
	serviceName := query.HeadlessServiceName(availabilityOwner, types.ComponentEngine)
	want := make(map[string]struct{}, shape.instances)
	var slices []client.Object
	var slice *discoveryv1.EndpointSlice
	for index := 0; index < shape.instances; index++ {
		if index%availabilityEndpointsPerSlice == 0 {
			slice = &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name: fmt.Sprintf("%s-%d", serviceName, len(slices)), Namespace: availabilityNamespace,
					Labels: map[string]string{
						discoveryv1.LabelServiceName: serviceName,
						discoveryv1.LabelManagedBy:   "endpointslice-controller.k8s.io",
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "v1", Kind: "Service", Name: serviceName,
						UID: k8stypes.UID(serviceName + "-uid"), Controller: k8sptr.To(true), BlockOwnerDeletion: k8sptr.To(true),
					}},
				},
				AddressType: discoveryv1.AddressTypeIPv4,
				Ports:       []discoveryv1.EndpointPort{{Name: k8sptr.To("http"), Port: k8sptr.To(int32(8080)), Protocol: k8sptr.To(corev1.ProtocolTCP)}},
			}
			slices = append(slices, slice)
		}
		name := routedPodName(shape, index)
		want[name] = struct{}{}
		slice.Endpoints = append(slice.Endpoints, availabilityEndpoint(name, index))
	}
	return slices, want
}

// availablePodSetFixture is the headless Service's slices held as the
// informer cache holds them, with a copy to prove them unchanged by a read.
type availablePodSetFixture struct {
	reader      *fakeclient.MemoryReader
	serviceName string
	held        []client.Object
	before      []client.Object
	want        map[string]struct{}
	last        map[string]struct{}
}

func newAvailablePodSetFixture(shape availablePodSetShape) *availablePodSetFixture {
	held, want := availabilitySlices(shape)
	before := make([]client.Object, len(held))
	for i, obj := range held {
		before[i] = obj.DeepCopyObject().(client.Object)
	}
	return &availablePodSetFixture{
		reader:      fakeclient.ReadFromMemory(held...),
		serviceName: query.HeadlessServiceName(availabilityOwner, types.ComponentEngine),
		held:        held,
		before:      before,
		want:        want,
	}
}

// read is one availability reading over the fixture.
func (f *availablePodSetFixture) read(tb testing.TB) {
	set, err := AvailablePodSet(context.Background(), f.reader, availabilityNamespace, f.serviceName)
	if err != nil {
		tb.Fatalf("AvailablePodSet: %v", err)
	}
	f.last = set
}

// checkReading holds what every reading must leave behind: the set of the
// Ready, non-terminating pod endpoints' names, and the held slices as they
// were.
func (f *availablePodSetFixture) checkReading(tb testing.TB, shape string) {
	tb.Helper()
	if !maps.Equal(f.last, f.want) {
		tb.Errorf("%s: the set holds %d names, want the %d Ready endpoints' pod names", shape, len(f.last), len(f.want))
	}
	for i := range f.held {
		if !equality.Semantic.DeepEqual(f.held[i], f.before[i]) {
			tb.Errorf("%s: the reading changed the held slice %s", shape, f.held[i].GetName())
		}
	}
}

// BenchmarkAvailablePodSetAtRest is the cost of the availability reading
// over a Component at rest at fleet size, with the slices the cache copied
// for it beside the time.
func BenchmarkAvailablePodSetAtRest(b *testing.B) {
	for _, shape := range availablePodSetShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newAvailablePodSetFixture(shape)
			b.ReportAllocs()
			copies := f.reader.Copies
			b.ResetTimer()
			for b.Loop() {
				f.read(b)
			}
			b.StopTimer()
			b.ReportMetric(float64(f.reader.Copies-copies)/float64(b.N), "slice-copies/op")
			f.checkReading(b, shape.name)
		})
	}
}

// TestAvailablePodSetAtRestStaysWithinBudget holds the availability reading
// of one pass over a Component at rest, at 1,000 and 4,000 single-pod
// Instances, 160 gangs of eight and 1,725 gangs of two, to the recorded
// golden: the slice lists it makes and the slices the cache copies for it
// exactly, and its allocations and bytes within the tolerance. Beside the
// golden, the set is the Ready, non-terminating pod endpoints' names and
// the held slices are as they were.
func TestAvailablePodSetAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "available_pod_set_allocations.json"), *updateAvailablePodSetGolden)
	defer golden.Close()
	for _, shape := range availablePodSetShapes() {
		f := newAvailablePodSetFixture(shape)
		lists, copies := f.reader.Lists, f.reader.Copies
		f.read(t)
		golden.CheckCount(shape.name+"/slice-lists", int64(f.reader.Lists-lists))
		golden.CheckCount(shape.name+"/slice-copies", int64(f.reader.Copies-copies))
		golden.Check(shape.name+"/allocations", func() { f.read(t) })
		golden.CheckBytes(shape.name+"/bytes", func() { f.read(t) })
		f.checkReading(t, shape.name)
	}
}
