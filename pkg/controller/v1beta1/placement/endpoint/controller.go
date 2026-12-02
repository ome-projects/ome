package endpoint

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sort"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	placementcontroller "sigs.k8s.io/ome/pkg/controller/v1beta1/placement"
)

// Reconciler watches InferenceServices and their TrafficMaps on the control
// plane and realizes the Gateway API publication lifecycle.
type Reconciler struct {
	client.Client
	// APIReader provides the authoritative TrafficMap view used to serialize
	// legacy endpoint effects behind TrafficMap publisher cleanup.
	APIReader client.Reader
	Log       logr.Logger
	// Publisher is the Gateway API traffic backend. Required.
	Publisher EndpointPublisher
	// Config supplies the config-driven host/gateway/port/namespace inputs.
	Config Config
}

// +kubebuilder:rbac:groups=ome.io,resources=inferenceservices,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=ome.io,resources=inferenceservices/finalizers,verbs=update
// +kubebuilder:rbac:groups=ome.io,resources=trafficmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=httproutes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=backendtlspolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=discovery.k8s.io,resources=endpointslices,verbs=get;list;watch;create;update;patch;delete

// Reconcile publishes a placed service's global route when the TrafficMap publisher permits it.
// A missing service ends the pass. Deletion, a disabled backend, or loss of a target can remove an existing route.
func (reconciler *Reconciler) Reconcile(requestContext context.Context, request ctrl.Request) (ctrl.Result, error) {
	isvc, readError := reconciler.loadService(requestContext, request.NamespacedName)
	if isvc == nil {
		return ctrl.Result{}, readError
	}
	if owned, readError := reconciler.legacyTrafficMapHandoffPending(requestContext, request.NamespacedName); owned || readError != nil {
		return ctrl.Result{}, readError
	}

	if !reconciler.Config.IsEnabled() || !isvc.DeletionTimestamp.IsZero() {
		return reconciler.releasePublication(requestContext, isvc)
	}
	return reconciler.publishOrReleaseService(requestContext, request, isvc)
}

// loadService returns a nil service when the read fails. A missing service ends the pass without an error.
func (reconciler *Reconciler) loadService(requestContext context.Context, key types.NamespacedName) (*v1beta1.InferenceService, error) {
	isvc := &v1beta1.InferenceService{}
	if readError := reconciler.Get(requestContext, key, isvc); readError != nil {
		return nil, client.IgnoreNotFound(readError)
	}
	return isvc, nil
}

// publishOrReleaseService removes an existing route when the service lacks a target.
// An invalid host template leaves the route in place. A usable target needs a finalizer and a second ownership check.
func (reconciler *Reconciler) publishOrReleaseService(requestContext context.Context, request ctrl.Request, isvc *v1beta1.InferenceService) (ctrl.Result, error) {
	target, available, targetError := reconciler.resolveTarget(isvc, nil)
	if targetError != nil {
		reconciler.Log.Error(targetError, "endpoint: resolve target failed", "isvc", request.String())
		return ctrl.Result{}, nil
	}
	if !available {
		return reconciler.releasePublication(requestContext, isvc)
	}

	if writeError := reconciler.ensureFinalizer(requestContext, isvc); writeError != nil {
		return requeueOnConflict(writeError)
	}
	if owned, readError := reconciler.legacyTrafficMapHandoffPending(requestContext, client.ObjectKeyFromObject(isvc)); owned || readError != nil {
		return ctrl.Result{}, readError
	}
	if publishError := reconciler.Publisher.Publish(requestContext, isvc, target); publishError != nil {
		return ctrl.Result{}, publishError
	}
	reconciler.Log.Info("endpoint published", "isvc", request.String(), "backend", reconciler.Publisher.Name(),
		"globalHost", target.GlobalHost, "homes", len(target.Clusters))
	return reconciler.nextAddressRefresh(), nil
}

// nextAddressRefresh schedules another pass when direct gateway addresses have a positive refresh interval.
func (reconciler *Reconciler) nextAddressRefresh() ctrl.Result {
	settings := reconciler.Config.GatewayBackend.EndpointSlices
	if settings.Enabled && settings.AddressRefreshInterval > 0 {
		return ctrl.Result{RequeueAfter: settings.AddressRefreshInterval}
	}
	return ctrl.Result{}
}

// resolveTarget builds the publication Target from status.placement. ok is false
// when the ISVC is not in a publishable state: not Placed, no winner cluster, no
// addressable endpoint host yet, or no global host resolvable from config. In
// every not-ok case the caller tears down any stale backend rather than leaving
// the global host pointed at a cluster that no longer wins.
func (r *Reconciler) resolveTarget(isvc *v1beta1.InferenceService, weights map[string]int32) (Target, bool, error) {
	host, err := r.Config.GlobalHostFor(isvc)
	if err != nil {
		return Target{}, false, err
	}
	if host == "" {
		return Target{}, false, nil
	}
	pl := isvc.Status.Placement
	if pl == nil || pl.Phase != v1beta1.PlacementPhasePlaced {
		return Target{}, false, nil
	}
	clusters := servingClustersFromPlacement(pl)
	if len(clusters) == 0 {
		// Placed but no cluster is addressable yet — nothing concrete to point at.
		return Target{}, false, nil
	}
	weightsAuthoritative := applyTrafficMapWeights(clusters, weights)
	return Target{
		GlobalHost:           host,
		Clusters:             clusters,
		WeightsAuthoritative: weightsAuthoritative,
	}, true, nil
}

// legacyTrafficMapHandoffPending reads the authoritative handoff state for the
// legacy publisher. A publisher finalizer or durable publisher-owned status
// blocks all legacy effects. TrafficMap weights belong exclusively to the
// TrafficMap publisher path; the legacy path always uses placement weights.
func (r *Reconciler) legacyTrafficMapHandoffPending(
	ctx context.Context,
	key types.NamespacedName,
) (bool, error) {
	if r.APIReader == nil {
		return false, errors.New("endpoint publisher API reader is not configured")
	}
	tm := &v1beta1.TrafficMap{}
	if err := r.APIReader.Get(ctx, key, tm); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("read TrafficMap handoff state for %s: %w", key, err)
	}
	return trafficMapBlocksLegacyPublisher(tm), nil
}

func trafficMapBlocksLegacyPublisher(trafficMap *v1beta1.TrafficMap) bool {
	return trafficMap != nil &&
		(controllerutil.ContainsFinalizer(trafficMap, TrafficMapPublisherFinalizer) ||
			publisherStatusNeedsFinalizer(trafficMap.Status, true))
}

// applyTrafficMapWeights overlays the TrafficMap's capacity-aware, health-gated
// weights onto the serving clusters, replacing the reactive ready-replica weight
// servingClustersFromPlacement seeds. A cluster absent from the map — or a nil map, when no
// TrafficMap exists — keeps its reactive weight, so publication degrades to the
// live ready-replica split when routing is off or the map lags placement. The
// return value is true only when every current cluster had an explicit map entry;
// only that complete table may authorize an all-zero route.
func applyTrafficMapWeights(clusters []ServingCluster, weights map[string]int32) bool {
	if weights == nil {
		return false
	}
	complete := true
	for i := range clusters {
		if w, ok := weights[clusters[i].Cluster]; ok {
			clusters[i].Weight = w
		} else {
			complete = false
		}
	}
	return complete
}

// servingClustersFromPlacement extracts the serving clusters — admitted candidates that
// report an addressable endpoint — from a placement status, sorted by cluster
// for a deterministic route. This is the uniform source for both Single (one
// winner candidate) and All/Split (one per serving cluster).
func servingClustersFromPlacement(pl *v1beta1.PlacementStatus) []ServingCluster {
	var clusters []ServingCluster
	for i := range pl.Candidates {
		c := &pl.Candidates[i]
		if c.Phase == v1beta1.CandidatePhaseAdmitted && c.Endpoint != nil && c.Endpoint.Host != "" {
			clusters = append(clusters, ServingCluster{
				Cluster:     c.Cluster,
				BackendHost: hostOnly(c.Endpoint.Host),
				Weight:      c.ReadyReplicas,
			})
		}
	}
	sortServingClusters(clusters)
	return clusters
}

// hostOnly strips a port from an endpoint host. A URL's Host is "host:port"
// when the endpoint carries an explicit port (e.g.
// "svc.ns.svc.cluster.local:8000"), but the backend ExternalName Service takes a
// BARE hostname — the port is supplied separately from Config.BackendPort — so a
// host:port here makes the Service spec.externalName fail RFC-1123 validation.
func hostOnly(h string) string {
	if host, _, err := net.SplitHostPort(h); err == nil {
		return host
	}
	return h
}

// releasePublication removes what the publisher wrote for a service that is
// not to be published and drops the finalizer that held the service for it.
// A service never published has nothing to remove and no finalizer to drop.
// Pending work of the TrafficMap publisher keeps the service held until that
// work is done, so the two publishers never undo each other.
func (r *Reconciler) releasePublication(ctx context.Context, isvc *v1beta1.InferenceService) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(isvc, EndpointFinalizer) {
		return ctrl.Result{}, nil
	}
	pending, err := r.legacyTrafficMapHandoffPending(ctx, client.ObjectKeyFromObject(isvc))
	if err != nil {
		return ctrl.Result{}, err
	}
	if pending {
		return ctrl.Result{}, nil
	}
	if err := r.Publisher.Unpublish(ctx, isvc); err != nil {
		return ctrl.Result{}, err
	}
	controllerutil.RemoveFinalizer(isvc, EndpointFinalizer)
	if err := r.Update(ctx, isvc); err != nil {
		return requeueOnConflict(err)
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) ensureFinalizer(ctx context.Context, isvc *v1beta1.InferenceService) error {
	if controllerutil.AddFinalizer(isvc, EndpointFinalizer) {
		return r.Update(ctx, isvc)
	}
	return nil
}

// requeueOnConflict turns an optimistic-lock conflict on the ISVC into a clean
// requeue instead of a returned error. The endpoint publisher and the placement
// controller both update the same source ISVC — the placer writes status, this
// writes the finalizer — so the finalizer Update can lose a resourceVersion race
// during the place transition. That is benign and self-corrects on the requeue
// (the next pass re-reads the fresh object), so it must NOT surface as an
// error-level "Reconciler error": that is misleading log noise and trips the
// suite's write-conflict gate. Any other error is returned unchanged.
func requeueOnConflict(err error) (ctrl.Result, error) {
	if apierrors.IsConflict(err) {
		return ctrl.Result{Requeue: true}, nil
	}
	return ctrl.Result{}, err
}

// SetupWithManager wires the controller: reconcile ISVCs, but only react to
// events that can change a publication decision — placement-status changes,
// deletions, and the global-host annotation — plus TrafficMap publication-input
// changes. Routine ISVC and TrafficMap provenance churn does not re-publish.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.APIReader == nil {
		return fmt.Errorf("endpoint publisher API reader is not configured")
	}
	// Named explicitly so it doesn't collide with the placement controller
	// (both do For(&InferenceService{})).
	return ctrl.NewControllerManagedBy(mgr).
		Named(PlacementEndpointControllerName).
		For(&v1beta1.InferenceService{}, builder.WithPredicates(placementPublishChange)).
		// A TrafficMap is named after its ISVC. Map by that stable key instead
		// of its owner reference, which orphan deletion propagation may remove.
		Watches(&v1beta1.TrafficMap{},
			handler.EnqueueRequestsFromMapFunc(enqueueTrafficMapISVC),
			builder.WithPredicates(trafficMapPublishChange)).
		Complete(r)
}

func enqueueTrafficMapISVC(_ context.Context, object client.Object) []ctrl.Request {
	if _, ok := object.(*v1beta1.TrafficMap); !ok {
		return nil
	}
	return []ctrl.Request{{NamespacedName: client.ObjectKeyFromObject(object)}}
}

// trafficMapPublishChange admits TrafficMap events that can change the
// publisher's desired target. Entry order and routing provenance do not affect
// publication; service, cluster, endpoint, and weight do.
var trafficMapPublishChange = predicate.Funcs{
	CreateFunc: func(event.CreateEvent) bool { return true },
	DeleteFunc: func(event.DeleteEvent) bool { return true },
	UpdateFunc: func(e event.UpdateEvent) bool {
		oldTrafficMap, ok1 := e.ObjectOld.(*v1beta1.TrafficMap)
		newTrafficMap, ok2 := e.ObjectNew.(*v1beta1.TrafficMap)
		if !ok1 || !ok2 || oldTrafficMap == nil || newTrafficMap == nil {
			return true // unexpected type: fail safe
		}
		if trafficMapBlocksLegacyPublisher(oldTrafficMap) != trafficMapBlocksLegacyPublisher(newTrafficMap) ||
			oldTrafficMap.DeletionTimestamp.IsZero() != newTrafficMap.DeletionTimestamp.IsZero() {
			return true
		}
		return !trafficMapPublicationEqual(oldTrafficMap, newTrafficMap)
	},
}

type trafficMapPublicationEntry struct {
	cluster  string
	endpoint string
	weight   int32
}

func trafficMapPublicationEqual(a, b *v1beta1.TrafficMap) bool {
	if a.Spec.Service != b.Spec.Service || len(a.Spec.Entries) != len(b.Spec.Entries) {
		return false
	}
	return slices.Equal(trafficMapPublicationEntries(a), trafficMapPublicationEntries(b))
}

func trafficMapPublicationEntries(tm *v1beta1.TrafficMap) []trafficMapPublicationEntry {
	entries := make([]trafficMapPublicationEntry, 0, len(tm.Spec.Entries))
	for i := range tm.Spec.Entries {
		entry := &tm.Spec.Entries[i]
		endpoint := ""
		if entry.Endpoint != nil {
			endpoint = entry.Endpoint.String()
		}
		entries = append(entries, trafficMapPublicationEntry{
			cluster:  entry.Cluster,
			endpoint: endpoint,
			weight:   entry.Weight,
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].cluster != entries[j].cluster {
			return entries[i].cluster < entries[j].cluster
		}
		if entries[i].endpoint != entries[j].endpoint {
			return entries[i].endpoint < entries[j].endpoint
		}
		return entries[i].weight < entries[j].weight
	})
	return entries
}

// placementPublishChange admits ISVC events that can change what the publisher
// programs: any create/delete, and updates that change placement eligibility,
// status.placement (winner, phase, or endpoint), or the global-host annotation.
// Other spec/status churn is dropped so the publisher is not re-driven
// needlessly.
var placementPublishChange = predicate.Funcs{
	UpdateFunc: func(e event.UpdateEvent) bool {
		oldISVC, ok1 := e.ObjectOld.(*v1beta1.InferenceService)
		newISVC, ok2 := e.ObjectNew.(*v1beta1.InferenceService)
		if !ok1 || !ok2 {
			return true // unexpected type: fail safe
		}
		if placementcontroller.IsPlacementEligible(oldISVC) != placementcontroller.IsPlacementEligible(newISVC) {
			return true
		}
		if placementcontroller.RoutingOptedOut(oldISVC) != placementcontroller.RoutingOptedOut(newISVC) {
			return true
		}
		if !placementEqual(oldISVC.Status.Placement, newISVC.Status.Placement) {
			return true
		}
		if oldISVC.Annotations[GlobalHostAnnotation] != newISVC.Annotations[GlobalHostAnnotation] {
			return true
		}
		// React to deletion entering (finalizer teardown) even if placement is
		// otherwise unchanged.
		return oldISVC.DeletionTimestamp.IsZero() != newISVC.DeletionTimestamp.IsZero()
	},
}

// placementEqual reports whether two PlacementStatus values agree on the fields
// the publisher consumes: phase, winner cluster, endpoint host, and the
// candidate-derived serving clusters (including their weights).
func placementEqual(a, b *v1beta1.PlacementStatus) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Phase != b.Phase || a.Cluster != b.Cluster {
		return false
	}
	return endpointHost(a) == endpointHost(b) && slices.Equal(servingClustersFromPlacement(a), servingClustersFromPlacement(b))
}

func endpointHost(pl *v1beta1.PlacementStatus) string {
	if pl == nil || pl.Endpoint == nil {
		return ""
	}
	return pl.Endpoint.Host
}
