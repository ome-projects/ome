package isvcreplay_test

import (
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The reading takes its observations at least five seconds apart. An unreadable observation breaks a run of bad shares.
const trafficSamplePeriod = 5 * time.Second

type sampledDestination struct {
	component v1beta1.ComponentType
	revision  string
}

type sampledTraffic struct {
	read                   trafficRead
	last                   time.Time
	previous               sets.Set[sampledDestination]
	missing, withoutRoutes int
}

func (w *sampledTraffic) due(now time.Time) bool {
	return w.previous == nil || now.Sub(w.last) >= trafficSamplePeriod
}

func (w *sampledTraffic) observe(view replay.TickView, listed sets.Set[types.UID]) {
	if !w.due(view.Now) {
		return
	}
	prior := w.previous
	w.last, w.previous = view.Now, sets.New[sampledDestination]()
	if view.Service == nil || view.Pods == nil {
		w.missing++
		return
	}
	w.read.observations++
	w.read.sampleTicks = append(w.read.sampleTicks, view.Tick)
	if listed == nil {
		w.withoutRoutes++
	}
	hashes := sampledPodHashes(view.Pods)
	for _, c := range slices.Sorted(maps.Keys(view.Service.Status.Components)) {
		w.observeComponent(view, c, listed, hashes, prior)
	}
}

func sampledPodHashes(byComponent map[v1beta1.ComponentType][]*corev1.Pod) []string {
	known := sets.New[string]()
	for _, pods := range byComponent {
		for _, pod := range pods {
			if hash := pod.Labels[query.LabelRevisionHash]; hash != "" {
				known.Insert(hash)
			}
		}
	}
	return sets.List(known)
}

func (w *sampledTraffic) observeComponent(view replay.TickView, c v1beta1.ComponentType, listed sets.Set[types.UID], hashes []string, prior sets.Set[sampledDestination]) {
	shares := sharesAboveZero(view.Service.Status.Components[c].Traffic)
	if len(shares) == 0 {
		return
	}
	all, served, total := podsInTrafficSample(view.Pods[c], listed)
	if total == 0 {
		w.read.unread++
		return
	}
	w.read.held++
	for _, share := range shares {
		hash := sampledTargetHash(share.RevisionName, hashes)
		key := sampledDestination{c, hash}
		if served[hash] > 0 || w.previous.Has(key) {
			continue
		}
		w.previous.Insert(key)
		if prior.Has(key) {
			w.read.refused = append(w.read.refused, unbackedShare{view.Tick, c, share.Percent, share.RevisionName, all[hash], total})
		}
	}
}

func sampledTargetHash(name string, hashes []string) string {
	i := strings.LastIndex(name, "-rev-")
	if i < 0 {
		return name
	}
	hash := name[i+len("-rev-"):]
	if slices.Contains(hashes, hash) {
		return hash
	}
	for _, known := range hashes {
		if strings.HasPrefix(known, hash) || strings.HasPrefix(hash, known) {
			return known
		}
	}
	return hash
}

func podsInTrafficSample(pods []*corev1.Pod, listed sets.Set[types.UID]) (all, served map[string]int, total int) {
	all, served = map[string]int{}, map[string]int{}
	for _, pod := range pods {
		hash := pod.Labels[query.LabelRevisionHash]
		if hash == "" || pod.Labels[query.LabelRunner] == workloadtypes.RunnerWorker {
			continue
		}
		all[hash]++
		terminal := pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded
		ready := !terminal && podConditionTrue(pod, corev1.PodReady) && podConditionTrue(pod, podreadiness.ConditionType)
		if pod.DeletionTimestamp == nil && (ready || listed.Has(pod.UID)) {
			served[hash]++
			total++
		}
	}
	return all, served, total
}

// The reading counts only per-revision routing Services whose selectors it understands.
func sampledServiceSelects(service *corev1.Service, c v1beta1.ComponentType, pod *corev1.Pod) bool {
	for k, want := range service.Spec.Selector {
		var got string
		switch k {
		case constants.InferenceServicePodLabelKey, query.LabelManagedBy:
			continue
		case constants.OMEComponentLabel:
			got = string(c)
		case query.LabelRunner:
			got = pod.Labels[k]
			if got == "" {
				got = workloadtypes.RunnerDefault
			}
		case query.LabelPodOrdinal:
			got = pod.Labels[k]
			if got == "" {
				got = "0"
			}
		case query.LabelRevisionHash:
			got = pod.Labels[k]
		default:
			return false
		}
		if got != want {
			return false
		}
	}
	return true
}

func sampledEndpointUIDs(endpoints []discoveryv1.EndpointSlice) map[types.NamespacedName]sets.Set[types.UID] {
	byService := map[types.NamespacedName]sets.Set[types.UID]{}
	for _, slice := range endpoints {
		key := types.NamespacedName{Namespace: slice.Namespace, Name: slice.Labels[discoveryv1.LabelServiceName]}
		if byService[key] == nil {
			byService[key] = sets.New[types.UID]()
		}
		for _, ep := range slice.Endpoints {
			if ep.TargetRef != nil && ep.TargetRef.UID != "" && (ep.Conditions.Ready == nil || *ep.Conditions.Ready) {
				byService[key].Insert(ep.TargetRef.UID)
			}
		}
	}
	return byService
}

func sampledRoutingService(svc *corev1.Service) bool {
	if svc.Spec.ClusterIP == corev1.ClusterIPNone {
		return false
	}
	for key := range svc.Spec.Selector {
		switch key {
		case constants.InferenceServicePodLabelKey, query.LabelManagedBy, constants.OMEComponentLabel, query.LabelRevisionHash, query.LabelRunner, query.LabelPodOrdinal:
		default:
			return false
		}
	}
	_, perRevision := svc.Spec.Selector[query.LabelRevisionHash]
	return perRevision
}

func readyRoutingUIDs(view replay.TickView, services []corev1.Service, endpoints []discoveryv1.EndpointSlice) sets.Set[types.UID] {
	byService := sampledEndpointUIDs(endpoints)
	var listed sets.Set[types.UID]
	for i := range services {
		svc := &services[i]
		if !sampledRoutingService(svc) {
			continue
		}
		if listed == nil {
			listed = sets.New[types.UID]()
		}
		uids := byService[client.ObjectKeyFromObject(svc)]
		listed.Insert(selectedReadyUIDs(view, svc, uids)...)
	}
	return listed
}

func selectedReadyUIDs(view replay.TickView, svc *corev1.Service, uids sets.Set[types.UID]) []types.UID {
	var listed []types.UID
	for c, pods := range view.Pods {
		for _, pod := range pods {
			if pod.Namespace == svc.Namespace && uids.Has(pod.UID) && sampledServiceSelects(svc, c, pod) {
				listed = append(listed, pod.UID)
			}
		}
	}
	return listed
}
