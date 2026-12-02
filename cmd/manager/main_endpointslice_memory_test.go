package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/managercache"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/placement"
	workloadgang "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/gang"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeapiserver"
)

var updateSliceMemoryGoldens = flag.Bool("update-endpointslice-memory", false, "re-record testdata/endpointslice_memory_bytes.json and testdata/endpointslice_memory_allocations.json from this run")

const (
	sliceMemoryBytesGolden       = "testdata/endpointslice_memory_bytes.json"
	sliceMemoryAllocationsGolden = "testdata/endpointslice_memory_allocations.json"
	// The fixture fills each slice before starting the next one.
	sliceEndpointsPerSlice = 100
	lockEndpoints          = 1000
	lockEndpointsLarge     = 2000
	// Compare the largest test case with an empty cache.
	lockEndpointsFleet = 4000
)

// sliceCacheVariant says what the measured cache does to a slice before it
// stores it.
type sliceCacheVariant int

const (
	// cachedSliceAsTheManagerDoes is the manager's own option set.
	cachedSliceAsTheManagerDoes sliceCacheVariant = iota
	// cachedSliceWithManagedFieldsStrippedOnly removes managedFields and
	// nothing else: the transform every other kind gets.
	cachedSliceWithManagedFieldsStrippedOnly
	// cachedSliceAsServed stores the slice as the apiserver sends it.
	cachedSliceAsServed
)

func (v sliceCacheVariant) String() string {
	switch v {
	case cachedSliceWithManagedFieldsStrippedOnly:
		return "managed-fields-stripped-only"
	case cachedSliceAsServed:
		return "as-served"
	default:
		return "as-the-manager-caches-it"
	}
}

// Each comparison uses the manager's field indexes and changes only how the cache stores slices.
func sliceCacheForVariant(tb testing.TB, server *fakeapiserver.Server, variant sliceCacheVariant) cache.Cache {
	tb.Helper()
	if variant == cachedSliceAsTheManagerDoes {
		return managerCache(tb, server, cachedAsTheManagerDoes)
	}
	opts, err := managercache.Options()
	if err != nil {
		tb.Fatal(err)
	}
	opts.Scheme, opts.Mapper = scheme, server.Mapper()
	switch variant {
	case cachedSliceWithManagedFieldsStrippedOnly:
		setSliceTransform(&opts, cache.TransformStripManagedFields())
	case cachedSliceAsServed:
		setSliceTransform(&opts, func(obj any) (any, error) { return obj, nil })
	}
	c, err := cache.New(server.Config(), opts)
	if err != nil {
		tb.Fatal(err)
	}
	ctx := context.Background()
	for _, register := range []func(context.Context, client.FieldIndexer) error{
		query.RegisterOMENativePodIndex,
		workloadgang.RegisterPodGroupControllerUIDIndex,
		inferencereplica.RegisterReferenceIndexes,
		query.RegisterNodeUnschedulableIndex,
		inferenceservice.RegisterRuntimeIndexes,
		inferenceservice.RegisterAutoscalerPolicyIndex,
		inferenceservice.RegisterRolloutPolicyIndex,
		placement.RegisterPlacementEligibleIndex,
	} {
		if err := register(ctx, c); err != nil {
			tb.Fatal(err)
		}
	}
	return c
}

// setSliceTransform replaces the transform of the slice entry of opts,
// adding the entry when the manager's options carry none.
func setSliceTransform(opts *cache.Options, transform toolscache.TransformFunc) {
	for key, byObject := range opts.ByObject {
		if _, isSlice := key.(*discoveryv1.EndpointSlice); isSlice {
			byObject.Transform = transform
			opts.ByObject[key] = byObject
			return
		}
	}
	opts.ByObject[&discoveryv1.EndpointSlice{}] = cache.ByObject{Transform: transform}
}

// startSliceCache opens the slice informer before starting the cache so the
// manager's sync deadline covers its first list.
func startSliceCache(tb testing.TB, c cache.Cache) *runningCache {
	tb.Helper()
	if _, err := c.GetInformer(context.Background(), &discoveryv1.EndpointSlice{}, cache.BlockUntilSynced(false)); err != nil {
		tb.Fatal(err)
	}
	return startManagerCache(tb, c)
}

// measureSlices measures the cache over count endpoints listed at start, at
// the endpoint controller's slice size.
func measureSlices(tb testing.TB, count int, variant sliceCacheVariant) cacheReading {
	tb.Helper()
	return measureSliceCache(tb, variant, count, func() []client.Object { return sliceObjects(0, count) })
}

// measureSliceCache loads built slices into a fleet server, starts the
// manager's cache over them and reads what the cache holds once the server
// has dropped its own copy of the bytes, cacheSamples times.
func measureSliceCache(tb testing.TB, variant sliceCacheVariant, wantEndpoints int, build func() []client.Object) cacheReading {
	tb.Helper()
	samples := make([]cacheReading, cacheSamples)
	for i := range samples {
		samples[i] = measureSliceCacheOnce(tb, variant, wantEndpoints, build)
	}
	return combineSamples(samples)
}

func measureSliceCacheOnce(tb testing.TB, variant sliceCacheVariant, wantEndpoints int, build func() []client.Object) cacheReading {
	tb.Helper()
	server := fleetServer(tb, false)
	server.Serve(&discoveryv1.EndpointSlice{}, meta.RESTScopeNameNamespace)
	c := sliceCacheForVariant(tb, server, variant)
	waitForGoroutinesToSettle()
	before := readSettledLiveHeap()
	count := loadBuilt(server, build)
	start := time.Now()
	mallocsBefore := mallocs()
	running := startSliceCache(tb, c)
	mallocsAfter := mallocs()
	elapsed := time.Since(start)
	defer server.Close()
	defer running.stop()
	server.Forget(&discoveryv1.EndpointSlice{})
	// A completed list can leave an idle connection. Keep the watches running
	// so the heap includes everything the cache holds while serving reads.
	server.DisableKeepAlives()
	after := readSettledLiveHeap()
	checkCachedEndpointCount(tb, c, wantEndpoints)
	return cacheReading{
		objects:     count,
		heapAlloc:   int64(after.alloc) - int64(before.alloc),
		heapInuse:   int64(after.inuse) - int64(before.inuse),
		allocations: int64(mallocsAfter - mallocsBefore),
		sync:        elapsed,

		heapInuseTotal: int64(after.inuse),
	}
}

// Listing slices allocates a result slice, so check their endpoints after
// reading the heap.
func checkCachedEndpointCount(tb testing.TB, c cache.Cache, want int) {
	tb.Helper()
	var slices discoveryv1.EndpointSliceList
	if err := c.List(context.Background(), &slices); err != nil {
		tb.Fatalf("could not count the endpoints in the cache (%v)", err)
	}
	got := 0
	for i := range slices.Items {
		got += len(slices.Items[i].Endpoints)
	}
	if got != want {
		tb.Fatalf("the cache holds %d endpoints, want %d for the memory reading", got, want)
	}
}

// sliceObjects are the headless Service's slices over count endpoints from
// first, at the endpoint controller's slice size.
func sliceObjects(first, count int) []client.Object {
	service := query.HeadlessServiceName(fleetService, workloadtypes.ComponentEngine)
	slices := make([]client.Object, 0, (count+sliceEndpointsPerSlice-1)/sliceEndpointsPerSlice)
	for start := 0; start < count; start += sliceEndpointsPerSlice {
		end := min(start+sliceEndpointsPerSlice, count)
		slices = append(slices, fleetEndpointSlice(service, start/sliceEndpointsPerSlice, first+start, first+end))
	}
	return slices
}

// sliceUID is the UID of the slice at index; the middle segment tells the
// kinds apart.
func sliceUID(index int) types.UID {
	return types.UID(fmt.Sprintf("%08x-%s-4000-8000-%012x", index, "51ce", index))
}

// Each endpoint names a serving pod and carries its address, hostname, node and zone.
func fleetEndpointSlice(service string, index, first, end int) *discoveryv1.EndpointSlice {
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:              fmt.Sprintf("%s-%d", service, index),
			Namespace:         fleetNamespace,
			UID:               sliceUID(index),
			CreationTimestamp: fleetTime,
			Labels:            map[string]string{discoveryv1.LabelServiceName: service},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports: []discoveryv1.EndpointPort{{
			Name:     ptr.To("http"),
			Protocol: ptr.To(corev1.ProtocolTCP),
			Port:     ptr.To(int32(30000)),
		}},
	}
	zones := []string{"zone-a", "zone-b", "zone-c"}
	for i := first; i < end; i++ {
		name := query.PodName(fleetService, workloadtypes.ComponentEngine, int32(i), workloadtypes.RunnerDefault, 0)
		node := i % fleetNodes
		slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{
			Addresses:  []string{fmt.Sprintf("10.%d.%d.%d", 64+i/65536%64, i/256%256, i%256)},
			Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true), Serving: ptr.To(true), Terminating: ptr.To(false)},
			Hostname:   ptr.To(name),
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: fleetNamespace, Name: name, UID: fleetUID("pod", i), APIVersion: "v1"},
			NodeName:   ptr.To(fmt.Sprintf("node-%03d", node)),
			Zone:       ptr.To(zones[node%len(zones)]),
		})
	}
	slice.ManagedFields = sliceManagedFields(slice)
	return slice
}

// Kubernetes tracks ownership of the endpoints and ports lists as whole
// fields. It tracks ownership of each label separately.
func sliceManagedFields(slice *discoveryv1.EndpointSlice) []metav1.ManagedFieldsEntry {
	labels := map[string]any{".": struct{}{}}
	for name := range slice.Labels {
		labels["f:"+name] = struct{}{}
	}
	fields, err := json.Marshal(map[string]any{
		"f:metadata":    map[string]any{"f:labels": labels},
		"f:addressType": struct{}{},
		"f:endpoints":   struct{}{},
		"f:ports":       struct{}{},
	})
	if err != nil {
		panic(err)
	}
	return []metav1.ManagedFieldsEntry{{
		Manager:    "endpointslice-controller",
		Operation:  metav1.ManagedFieldsOperationUpdate,
		APIVersion: "discovery.k8s.io/v1",
		Time:       &slice.CreationTimestamp,
		FieldsType: "FieldsV1",
		FieldsV1:   &metav1.FieldsV1{Raw: fields},
	}}
}

// The heap budget compares medians across cache sizes. Admission allocations
// use the smallest count at each size because other goroutines also allocate.
func TestEndpointSliceMemoryStaysWithinBudget(t *testing.T) {
	bytesGolden := allocbudget.Open(t, sliceMemoryBytesGolden, *updateSliceMemoryGoldens)
	allocationsGolden := allocbudget.Open(t, sliceMemoryAllocationsGolden, *updateSliceMemoryGoldens)
	defer bytesGolden.Close()
	defer allocationsGolden.Close()

	// Warm the slice codecs before reading the empty cache.
	measureSliceCacheOnce(t, cachedSliceAsTheManagerDoes, sliceEndpointsPerSlice, func() []client.Object {
		return sliceObjects(0, sliceEndpointsPerSlice)
	})
	empty := measureSliceCache(t, cachedSliceAsTheManagerDoes, 0, func() []client.Object { return nil })
	for _, variant := range []sliceCacheVariant{cachedSliceAsTheManagerDoes, cachedSliceWithManagedFieldsStrippedOnly, cachedSliceAsServed} {
		small := measureSlices(t, lockEndpoints, variant)
		large := measureSlices(t, lockEndpointsLarge, variant)
		endpoints := int64(lockEndpointsLarge - lockEndpoints)
		t.Logf("%s: live heap samples %v B at %d endpoints, %v B at %d endpoints", variant, small.heapSamples, lockEndpoints, large.heapSamples, lockEndpointsLarge)
		bytesGolden.CheckCount("endpoint/live-heap-bytes-per-1000-endpoints/"+variant.String(), perThousand(large.heapAlloc, small.heapAlloc, endpoints))
		if variant == cachedSliceAsTheManagerDoes {
			allocationsGolden.CheckCount("endpoint/allocations-per-1000-endpoints/list", perThousand(large.allocations, small.allocations, endpoints))
			lockCachedSliceAtFleetSize(t, bytesGolden, empty)
		}
	}
}

// Subtract the empty cache's heap before dividing by the number of endpoints in the full cache.
func lockCachedSliceAtFleetSize(t *testing.T, golden *allocbudget.File, empty cacheReading) {
	t.Helper()
	fleet := measureSlices(t, lockEndpointsFleet, cachedSliceAsTheManagerDoes)
	mb := func(bytes int64) float64 { return float64(bytes) / 1e6 }
	t.Logf("%s: the empty cache holds %.2f MB (samples %v B); the cache holds %.2f MB more over %d endpoints (samples %v B)",
		cachedSliceAsTheManagerDoes, mb(empty.heapAlloc), empty.heapSamples, mb(fleet.heapAlloc-empty.heapAlloc), lockEndpointsFleet, fleet.heapSamples)
	golden.CheckCount(
		fmt.Sprintf("endpoint/live-heap-bytes-per-1000-endpoints/%s/over-%d-endpoints", cachedSliceAsTheManagerDoes, lockEndpointsFleet),
		perThousand(fleet.heapAlloc, empty.heapAlloc, int64(lockEndpointsFleet)),
	)
}
