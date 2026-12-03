package inferencereplica

import (
	"context"
	"slices"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
)

// peerReplicasOf maps an InferenceReplica event to the serving peers of the
// InferenceService whose rollout steers it: the parent of a projected
// replica, the composer of a standalone one. A Component's pass holds while
// a peer's projection or status lags its own (resolvePeerRevisions) and
// pairs the pods it renders on the peer's roll target, so the peer's
// catch-up and retargets must wake it: no other watch reaches it from the
// peer, and its own rate-limited requeue can be far off after a burst of
// spec churn. A replica with no such service, or whose service declares no
// rollout groups, has no peers to wake.
func (r *Reconciler) peerReplicasOf(ctx context.Context, obj client.Object) []reconcile.Request {
	ir, ok := obj.(*v1beta1.InferenceReplica)
	if !ok {
		return nil
	}
	return servingPeerRequests(r.rolloutServiceOf(ctx, ir), ir.Spec.Component)
}

func servingPeerRequests(service *v1beta1.InferenceService, component v1beta1.ComponentType) []reconcile.Request {
	if !coordination.PeerEnvDeclared(service) {
		return nil
	}
	peers := coordination.ServingPeers(service, component)
	reqs := make([]reconcile.Request, 0, len(peers))
	for _, peer := range peers {
		reqs = append(reqs, reconcile.Request{NamespacedName: irprojector.RoleReplicaKey(service, peer)})
	}
	return reqs
}

// Peers recheck their target when a replica appears, disappears or changes revision.
// The counter watch handles starts and readiness separately.
func peerRevisionPredicate() predicate.Predicate {
	return predicate.Funcs{UpdateFunc: replicaUpdate(peerRevisionInputsChanged)}
}

// replicaUpdate admits an update whose two objects are not both replicas,
// and otherwise answers what changed says of the old and the new replica.
func replicaUpdate(changed func(oldIR, newIR *v1beta1.InferenceReplica) bool) func(event.UpdateEvent) bool {
	return func(e event.UpdateEvent) bool {
		oldIR, ok1 := e.ObjectOld.(*v1beta1.InferenceReplica)
		newIR, ok2 := e.ObjectNew.(*v1beta1.InferenceReplica)
		if !ok1 || !ok2 {
			return true
		}
		return changed(oldIR, newIR)
	}
}

// peerRevisionInputsChanged reports whether an old→new InferenceReplica
// transition moved one of the fields a sibling's peer-revision resolution
// reads: the parent generation and the template hash its projection
// carries, its own generation (the spec target and the rollback pin travel
// with it), and the status that reports the roll it observed
// (ObservedGeneration, ObservedTemplateHash, UpdateRevision, CurrentRevision).
func peerRevisionInputsChanged(oldIR, newIR *v1beta1.InferenceReplica) bool {
	if oldIR == nil || newIR == nil {
		return true
	}
	if oldIR.Generation != newIR.Generation {
		return true
	}
	for _, key := range []string{constants.InferenceReplicaParentGenerationAnnotationKey, constants.InferenceReplicaTemplateHashAnnotationKey} {
		if oldIR.Annotations[key] != newIR.Annotations[key] {
			return true
		}
	}
	return oldIR.Status.ObservedGeneration != newIR.Status.ObservedGeneration ||
		oldIR.Status.ObservedTemplateHash != newIR.Status.ObservedTemplateHash ||
		oldIR.Status.UpdateRevision != newIR.Status.UpdateRevision ||
		oldIR.Status.CurrentRevision != newIR.Status.CurrentRevision
}

// A paused sibling can finish its batch after this peer starts or serves, even without a recorded hold.
// The watch also queues siblings whose hold depends on this peer's progress.
func (r *Reconciler) heldPeerReplicasOf(ctx context.Context, obj client.Object) []reconcile.Request {
	ir, ok := obj.(*v1beta1.InferenceReplica)
	if !ok {
		return nil
	}
	service := r.rolloutServiceOf(ctx, ir)
	var pausedMembers []v1beta1.ComponentType
	if v1beta1.RolloutRunActive(service) {
		if paused, _ := constants.RolloutPauseState(service.Annotations); paused {
			pausedMembers = coordination.ResolveGateContext(ctx, nil, service, ir.Spec.Component).BatchGroupMembers()
		}
	}
	var held []reconcile.Request
	for _, req := range servingPeerRequests(service, ir.Spec.Component) {
		sibling := &v1beta1.InferenceReplica{}
		if err := r.Client.Get(ctx, req.NamespacedName, sibling); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			held = append(held, req)
			continue
		}
		hold := sibling.Status.RolloutHold
		if (hold == nil && slices.Contains(pausedMembers, sibling.Spec.Component)) ||
			(hold != nil && coordination.GateWaitsOnPeerCounters(hold.Gate)) {
			held = append(held, req)
		}
	}
	return held
}

// peerCounterPredicate admits the InferenceReplica transitions a held
// sibling's pairing, ratio or batch-step simulation reads: the serving
// counters, the per-Instance rows and the retry records. Only an update
// carries such a transition; a peer appearing or vanishing is the
// peer-revision watch's event.
func peerCounterPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc:  replicaUpdate(peerCountersChanged),
	}
}

// peerCountersChanged reports whether an old→new InferenceReplica
// transition moved a value the pairing, ratio or batch-step simulation
// reads from a peer: a Component-level replica counter, a per-Instance row
// (serving pod counts, running revisions, operations in flight) in either
// stored encoding, or a retry record, whose Held state a sibling's hold
// may name.
func peerCountersChanged(oldIR, newIR *v1beta1.InferenceReplica) bool {
	if oldIR == nil || newIR == nil {
		return true
	}
	o, n := &oldIR.Status, &newIR.Status
	return o.Replicas != n.Replicas ||
		o.ReadyReplicas != n.ReadyReplicas ||
		o.ServingReplicas != n.ServingReplicas ||
		o.AvailableReplicas != n.AvailableReplicas ||
		o.UpdatedReplicas != n.UpdatedReplicas ||
		o.UpdatedReadyReplicas != n.UpdatedReadyReplicas ||
		!equality.Semantic.DeepEqual(o.InstanceStatuses, n.InstanceStatuses) ||
		!equality.Semantic.DeepEqual(o.InstanceStatusColumns, n.InstanceStatusColumns) ||
		!equality.Semantic.DeepEqual(o.RetryBlocks, n.RetryBlocks)
}
