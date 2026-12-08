// Package drain reads a Service's EndpointSlices to answer, for one pod,
// whether it is still in traffic: IsPodDrained (safe to delete or
// patch), IsPodRouted (still published) and IsPodInRotation (eligible
// for new traffic).
//
// Boundary: pure leaf. Only Kubernetes API machinery. Knows no
// OMENative-specific shape — every entry point takes a plain
// client.Reader + (namespace, serviceName, pod).
package drain

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	netutils "k8s.io/utils/net"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// IsPodDrained reports whether pod is no longer routable through
// serviceName: no endpoint of the Service's EndpointSlices names the pod
// with Conditions.Ready true. Once true, kube-proxy has removed the pod's
// address or marked it not ready, and new connections to serviceName
// stop landing on the pod. Connections already open and the runtime's
// own shutdown are the caller's, through the pod's termination grace.
//
// With no EndpointSlice at all the answer is read from the Service: a
// Service that does not exist routes nothing, so the pod is drained; a
// Service whose slices are not written yet may still route to the pod,
// so it is not.
//
// reader is a client.Reader so a caller may pass the live apiserver
// reader when cache lag would declare a drain done too early. The cached
// client works as well and is what tests use.
func IsPodDrained(ctx context.Context, reader client.Reader, namespace, serviceName string, pod *corev1.Pod) (bool, error) {
	return NewBatcher(reader, namespace).IsPodDrained(ctx, serviceName, pod)
}

// IsPodInRotation reports whether serviceName publishes pod as an
// endpoint eligible for new traffic: Conditions.Ready true and not
// Terminating. A terminating endpoint does not count: kube-proxy keeps it
// for the requests in flight and sends it no new ones, so a replacement
// confirmed through it would take over nothing.
func IsPodInRotation(ctx context.Context, reader client.Reader, namespace, serviceName string, pod *corev1.Pod) (bool, error) {
	return NewBatcher(reader, namespace).IsPodInRotation(ctx, serviceName, pod)
}

// RebuiltPodListed checks the Service before a rebuilt pod frees rollout capacity.
// A standalone replica can serve without a per-version Service. Confirm its
// absence with the API server when the cache has not seen the Service.
func RebuiltPodListed(ctx context.Context, cache, live client.Reader, serviceName string, pod *corev1.Pod) (bool, error) {
	if err := requireTarget("RebuiltPodListed", serviceName, pod); err != nil {
		return false, err
	}
	list, err := EndpointSlicesForService(ctx, cache, pod.Namespace, serviceName)
	if err != nil {
		return false, err
	}
	service := &corev1.Service{}
	key := client.ObjectKey{Namespace: pod.Namespace, Name: serviceName}
	cacheErr := cache.Get(ctx, key, service)
	cacheMissing := apierrors.IsNotFound(cacheErr)
	if cacheErr != nil && !cacheMissing {
		return false, fmt.Errorf("get Service %s for rebuilt pod %s: %w", key, pod.Name, cacheErr)
	}
	standalone := cacheMissing && len(list) == 0
	if !standalone && !serviceListsRebuiltPod(service, list, pod) {
		return false, nil
	}

	// The Service can release its secondary address before the cache sees the change.
	// Read its current families before another instance starts updating.
	current := &corev1.Service{}
	if err := live.Get(ctx, key, current); err != nil {
		if apierrors.IsNotFound(err) {
			return cacheMissing, nil
		}
		return false, fmt.Errorf("get Service %s for rebuilt pod %s: %w", key, pod.Name, err)
	}
	return serviceListsRebuiltPod(current, list, pod), nil
}

func serviceListsRebuiltPod(service *corev1.Service, list []discoveryv1.EndpointSlice, pod *corev1.Pod) bool {
	for _, slice := range list {
		// An EndpointSlice can outlive the Service address that sent traffic to it.
		if !serviceRoutesAddressType(service, slice.AddressType) {
			continue
		}
		for _, ep := range slice.Endpoints {
			if listsRebuiltPod(ep, pod) {
				return true
			}
		}
	}
	return false
}

// An older Service can identify its IP family through its cluster address alone.
func serviceRoutesAddressType(service *corev1.Service, family discoveryv1.AddressType) bool {
	if len(service.Spec.IPFamilies) > 0 {
		return slices.Contains(service.Spec.IPFamilies, corev1.IPFamily(family))
	}
	switch netutils.IPFamilyOfString(service.Spec.ClusterIP) {
	case netutils.IPv4:
		return family == discoveryv1.AddressTypeIPv4
	case netutils.IPv6:
		return family == discoveryv1.AddressTypeIPv6
	default:
		return true
	}
}

func listsRebuiltPod(ep discoveryv1.Endpoint, pod *corev1.Pod) bool {
	ref := ep.TargetRef
	if !EndpointAvailable(ep) || ref == nil || (ref.Kind != "" && ref.Kind != "Pod") ||
		(ref.Namespace != "" && ref.Namespace != pod.Namespace) || ref.Name != pod.Name ||
		(ref.UID != "" && ref.UID != pod.UID) || len(ep.Addresses) == 0 {
		return false
	}
	if pod.Status.PodIP == "" && len(pod.Status.PodIPs) == 0 {
		return true
	}
	// The pod can keep its UID when its address changes. The Service sends
	// traffic to the first address in the endpoint.
	address := ep.Addresses[0]
	return address == pod.Status.PodIP || slices.Contains(pod.Status.PodIPs, corev1.PodIP{IP: address})
}

// Batcher reads each Service's EndpointSlices once and answers every
// pod's drain, routed and rotation readings from that one read, so the
// pods of one pass are all read against the same endpoints. The list and
// its error are held for the Batcher's lifetime; so is the Service
// lookup an empty list needs. Not safe for concurrent use; scoped to one
// reconcile pass.
type Batcher struct {
	reader    client.Reader
	namespace string
	// endpoints is each Service's EndpointSlice list as read this pass,
	// indexed by the pods it names.
	endpoints map[string]*serviceEndpoints
	// absent is the drain gate's answer for each Service that had no
	// EndpointSlice when it was read.
	absent map[string]serviceAbsence
}

// serviceEndpoints is one Service's EndpointSlice list as read this pass,
// or the error the read returned.
type serviceEndpoints struct {
	slices    []discoveryv1.EndpointSlice
	index     endpointIndex
	available map[endpointPod][]string
	err       error
}

// serviceAbsence is the drain gate's answer for a Service with no
// EndpointSlice: drained when the Service is gone, not drained while it
// exists; or the error the lookup returned.
type serviceAbsence struct {
	drained bool
	err     error
}

// NewBatcher returns a Batcher bound to reader and namespace.
func NewBatcher(reader client.Reader, namespace string) *Batcher {
	return &Batcher{
		reader:    reader,
		namespace: namespace,
		endpoints: map[string]*serviceEndpoints{},
		absent:    map[string]serviceAbsence{},
	}
}

// IsPodDrained reports whether pod is no longer routable through
// serviceName, off the Batcher's one read of the Service. The answer is
// the package-level IsPodDrained's.
func (b *Batcher) IsPodDrained(ctx context.Context, serviceName string, pod *corev1.Pod) (bool, error) {
	if err := requireTarget("IsPodDrained", serviceName, pod); err != nil {
		return false, err
	}
	endpoints := b.read(ctx, serviceName)
	if endpoints.err != nil {
		return false, endpoints.err
	}
	if len(endpoints.slices) == 0 {
		absence := b.readAbsence(ctx, serviceName)
		if absence.err != nil {
			return false, absence.err
		}
		return absence.drained, nil
	}
	return !endpoints.byName().routed(pod), nil
}

// PodDrainState also reports whether a Ready endpoint names the pod. A Service with
// no EndpointSlices holds the drain until Kubernetes publishes its endpoints.
func (b *Batcher) PodDrainState(ctx context.Context, serviceName string, pod *corev1.Pod) (drained, published bool, err error) {
	drained, err = b.IsPodDrained(ctx, serviceName, pod)
	if err != nil || drained {
		return drained, false, err
	}
	return false, b.read(ctx, serviceName).index.routed(pod), nil
}

// IsPodRouted reports whether pod is still published through
// serviceName, off the same read as the drain gate.
//
// An empty slice list is not a reading here. The drain gate resolves it
// against the Service's existence, the right answer for a delete gate:
// no Service, no traffic path, safe to proceed. For an observation of
// the pod, a Service that is missing or not yet written is a fact about
// the Service and says nothing about whether the pod stopped serving, so
// this view reports the pod routed.
func (b *Batcher) IsPodRouted(ctx context.Context, serviceName string, pod *corev1.Pod) (bool, error) {
	if err := requireTarget("IsPodRouted", serviceName, pod); err != nil {
		return false, err
	}
	endpoints := b.read(ctx, serviceName)
	if endpoints.err != nil {
		return false, endpoints.err
	}
	if len(endpoints.slices) == 0 {
		return true, nil
	}
	return endpoints.byName().routed(pod), nil
}

// IsPodInRotation reports whether serviceName publishes pod as an
// endpoint eligible for new traffic, Ready and not Terminating, off the
// same read as the drain gate. With no slice naming the pod, the Service
// absent or the endpoints controller behind, no new request reaches the
// pod through serviceName and it is not in rotation.
func (b *Batcher) IsPodInRotation(ctx context.Context, serviceName string, pod *corev1.Pod) (bool, error) {
	if err := requireTarget("IsPodInRotation", serviceName, pod); err != nil {
		return false, err
	}
	endpoints := b.read(ctx, serviceName)
	if endpoints.err != nil {
		return false, endpoints.err
	}
	return endpoints.byName().inRotation(pod), nil
}

// PodCanReceiveTraffic checks the endpoint for a pod routed by a Service.
// A pod that needs a routing Service waits for its endpoint to appear.
func (b *Batcher) PodCanReceiveTraffic(ctx context.Context, serviceName string, pod *corev1.Pod, requireEndpoint bool) (bool, error) {
	if serviceName == "" {
		return !requireEndpoint, nil
	}
	if err := requireTarget("PodCanReceiveTraffic", serviceName, pod); err != nil {
		return false, err
	}
	endpoints := b.read(ctx, serviceName)
	if endpoints.err != nil {
		return false, endpoints.err
	}
	if len(endpoints.slices) == 0 && !requireEndpoint {
		return b.RoutesNothing(ctx, serviceName)
	}
	return endpoints.listsPod(pod), nil
}

// RoutesNothing reports whether serviceName carries no traffic path at
// all: no EndpointSlice is labelled for it and the Service does not exist,
// the shape of a replica whose per-revision routed Service no
// InferenceService controller creates. It is the drain gate's absence
// rule asked on its own, for a reader that must see a pod published
// before it acts: when IsPodInRotation says no, the reader goes on only
// when there is no Service for the pod to be published in. A Service that
// exists with no slice yet is one the endpoints controller is behind on,
// and routes.
func (b *Batcher) RoutesNothing(ctx context.Context, serviceName string) (bool, error) {
	if serviceName == "" {
		return false, fmt.Errorf("RoutesNothing: empty serviceName")
	}
	endpoints := b.read(ctx, serviceName)
	if endpoints.err != nil {
		return false, endpoints.err
	}
	if len(endpoints.slices) != 0 {
		return false, nil
	}
	absence := b.readAbsence(ctx, serviceName)
	if absence.err != nil {
		return false, absence.err
	}
	return absence.drained, nil
}

// requireTarget is the argument check every reading starts with: a pod
// and a Service to read it against. reading names the caller in the error.
func requireTarget(reading, serviceName string, pod *corev1.Pod) error {
	if pod == nil {
		return fmt.Errorf("%s: nil pod", reading)
	}
	if serviceName == "" {
		return fmt.Errorf("%s: empty serviceName", reading)
	}
	return nil
}

// read keeps the Service's EndpointSlices and any read error for the pass.
// All routing checks build their indexes from that one list.
func (b *Batcher) read(ctx context.Context, serviceName string) *serviceEndpoints {
	if endpoints, ok := b.endpoints[serviceName]; ok {
		return endpoints
	}
	slices, err := EndpointSlicesForService(ctx, b.reader, b.namespace, serviceName)
	endpoints := &serviceEndpoints{slices: slices, err: err}
	b.endpoints[serviceName] = endpoints
	return endpoints
}

func (s *serviceEndpoints) byName() endpointIndex {
	if s.index.exact == nil {
		s.index = indexEndpoints(s.slices)
	}
	return s.index
}

type endpointPod struct {
	namespace, name string
	uid             types.UID
}

// Two pods can take turns at the same name. A published UID identifies
// which one receives traffic. Without a UID, compare the published addresses
// with the addresses the kubelet assigned to this pod.
func (s *serviceEndpoints) listsPod(pod *corev1.Pod) bool {
	if s.available == nil {
		s.available = availableEndpoints(s.slices)
	}
	for _, ns := range [...]string{pod.Namespace, ""} {
		if _, ok := s.available[endpointPod{ns, pod.Name, pod.UID}]; pod.UID != "" && ok {
			return true
		}
		addresses, ok := s.available[endpointPod{ns, pod.Name, ""}]
		if ok && matchesPodAddress(pod, addresses) {
			return true
		}
	}
	return false
}

func matchesPodAddress(pod *corev1.Pod, addresses []string) bool {
	if pod.Status.PodIP != "" && slices.Contains(addresses, pod.Status.PodIP) {
		return true
	}
	for _, ip := range pod.Status.PodIPs {
		if slices.Contains(addresses, ip.IP) {
			return true
		}
	}
	// Without a pod address or endpoint UID, the only common identifier is the name.
	return pod.Status.PodIP == "" && len(pod.Status.PodIPs) == 0
}

func availableEndpoints(slices []discoveryv1.EndpointSlice) map[endpointPod][]string {
	size := 0
	for i := range slices {
		size += len(slices[i].Endpoints)
	}
	pods := make(map[endpointPod][]string, size)
	for i := range slices {
		for j := range slices[i].Endpoints {
			ep := &slices[i].Endpoints[j]
			ref := ep.TargetRef
			if isPodReference(ref) && EndpointAvailable(*ep) {
				key := endpointPod{ref.Namespace, ref.Name, ref.UID}
				if previous, ok := pods[key]; ok {
					pods[key] = append(previous, ep.Addresses...)
				} else {
					// A later slice can add an address without writing into the cached slice.
					pods[key] = ep.Addresses[:len(ep.Addresses):len(ep.Addresses)]
				}
			}
		}
	}
	return pods
}

// readAbsence resolves, at most once per Batcher, what an empty slice
// list means for the drain gate (drainedWhenSliceListEmpty).
func (b *Batcher) readAbsence(ctx context.Context, serviceName string) serviceAbsence {
	if absence, ok := b.absent[serviceName]; ok {
		return absence
	}
	drained, err := drainedWhenSliceListEmpty(ctx, b.reader, b.namespace, serviceName)
	absence := serviceAbsence{drained: drained, err: err}
	b.absent[serviceName] = absence
	return absence
}

// endpointIndex is the pods a Service's endpoints name, each with the
// strongest reading any endpoint naming it carries. A pod is routed when
// some endpoint naming it is Ready, a terminating one included: kube-proxy
// still sends it traffic. A pod is in rotation when some endpoint naming it
// is Ready and not Terminating: eligible for new traffic. In rotation
// implies routed. The TargetRef is the pod's identity, where an address can
// be reused by a later pod: a ref with a namespace names exactly that pod,
// one with no namespace names a pod of that name in any namespace.
type endpointIndex struct {
	// exact and anyNamespace hold true for a pod in rotation and false for
	// a pod routed only.
	exact        map[client.ObjectKey]bool
	anyNamespace map[string]bool
}

// indexEndpoints reads every endpoint of slices once into the index. The
// map is sized for the Ready endpoints before the first is added, so it
// never grows while it fills: growing a map of thousands of entries costs
// more than the entries themselves.
func indexEndpoints(slices []discoveryv1.EndpointSlice) endpointIndex {
	ready := 0
	for i := range slices {
		for j := range slices[i].Endpoints {
			if endpointIsReady(slices[i].Endpoints[j]) {
				ready++
			}
		}
	}
	index := endpointIndex{exact: make(map[client.ObjectKey]bool, ready)}
	for i := range slices {
		for j := range slices[i].Endpoints {
			ep := &slices[i].Endpoints[j]
			if endpointIsReady(*ep) {
				index.add(ep.TargetRef, EndpointAvailable(*ep))
			}
		}
	}
	return index
}

// add records that a Ready endpoint names the pod ref points at, in
// rotation or routed only; a pod already in rotation stays so. A ref of
// another kind names no pod.
func (x *endpointIndex) add(ref *corev1.ObjectReference, inRotation bool) {
	if !isPodReference(ref) {
		return
	}
	if ref.Namespace == "" {
		if x.anyNamespace == nil {
			x.anyNamespace = map[string]bool{}
		}
		x.anyNamespace[ref.Name] = x.anyNamespace[ref.Name] || inRotation
		return
	}
	key := client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}
	x.exact[key] = x.exact[key] || inRotation
}

func isPodReference(ref *corev1.ObjectReference) bool {
	return ref != nil && (ref.Kind == "" || ref.Kind == "Pod")
}

// routed reports whether some Ready endpoint named pod.
func (x endpointIndex) routed(pod *corev1.Pod) bool {
	if _, ok := x.anyNamespace[pod.Name]; ok {
		return true
	}
	_, ok := x.exact[client.ObjectKeyFromObject(pod)]
	return ok
}

// inRotation reports whether some Ready, not Terminating endpoint named pod.
func (x endpointIndex) inRotation(pod *corev1.Pod) bool {
	return x.anyNamespace[pod.Name] || x.exact[client.ObjectKeyFromObject(pod)]
}

// drainedWhenSliceListEmpty is the drain gate's answer for a Service
// with no EndpointSlice: a Service that does not exist routes nothing,
// so the pod is drained; a Service that exists may have slices the
// endpoints controller or the cache has not written yet, so the pod is
// not drained and the caller comes back.
func drainedWhenSliceListEmpty(ctx context.Context, reader client.Reader, namespace, serviceName string) (bool, error) {
	svc := &corev1.Service{}
	err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: serviceName}, svc)
	if apierrors.IsNotFound(err) {
		// A replica with no per-revision Service, such as a standalone
		// replica whose Services no InferenceService controller creates,
		// takes this branch on every drain.
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("drainedWhenSliceListEmpty: get service %s/%s: %w", namespace, serviceName, err)
	}
	return false, nil
}

// EndpointSlicesForService lists the EndpointSlices in namespace that
// belong to serviceName, by the kubernetes.io/service-name label the
// in-tree endpointslice controller writes on every slice it manages.
//
// The slices are the cache's own objects, not copies: every reader keeps
// the pod names it reads and writes nothing through them, so the cache is
// asked not to copy every endpoint on every read. A live reader answers the
// same request from the apiserver.
//
// Exported so status.AvailablePodSet, which folds rotation across every
// pod into a single map, reads the same label query.
func EndpointSlicesForService(ctx context.Context, reader client.Reader, namespace, serviceName string) ([]discoveryv1.EndpointSlice, error) {
	list := &discoveryv1.EndpointSliceList{}
	if err := reader.List(ctx, list,
		client.InNamespace(namespace),
		client.MatchingLabels{discoveryv1.LabelServiceName: serviceName},
		client.UnsafeDisableDeepCopy,
	); err != nil {
		return nil, fmt.Errorf("list EndpointSlices for service %s/%s: %w", namespace, serviceName, err)
	}
	return list.Items, nil
}

// endpointIsReady reports whether kube-proxy still routes Service
// traffic to the endpoint. A terminating endpoint with Ready true still
// counts, so a drain is not declared done while connections in flight
// are still routed. A nil Ready is read as ready, per the discovery/v1
// contract: producers should set Conditions.Ready, and a slice that
// omits it is routable, as kube-proxy reads it.
func endpointIsReady(ep discoveryv1.Endpoint) bool {
	if ep.Conditions.Ready == nil {
		return true
	}
	return *ep.Conditions.Ready
}

// EndpointAvailable reports whether the endpoint is eligible for new
// traffic: Ready true and Terminating not true. It drives the status
// AvailablePodCount counter and the rotation reading.
//
// Distinct from endpointIsReady because of the EndpointSlice tri-state:
// a terminating pod whose probes still pass reports Ready, Serving and
// Terminating all true. kube-proxy keeps it for the requests in flight
// and sends it no new ones, so counting it Available would inflate
// AvailableReplicas, and a replacement confirmed through it would take
// over from a pod about to disappear. A nil Terminating is read as not
// terminating.
func EndpointAvailable(ep discoveryv1.Endpoint) bool {
	if !endpointIsReady(ep) {
		return false
	}
	if ep.Conditions.Terminating != nil && *ep.Conditions.Terminating {
		return false
	}
	return true
}
