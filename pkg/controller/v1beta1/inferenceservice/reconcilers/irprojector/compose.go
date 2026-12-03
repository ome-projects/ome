package irprojector

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// ComposedFieldsAnnotationValue is what a composing service writes into the
// composed-fields annotation of a replica it references: its own name, then
// the rollout-control fields it holds.
func ComposedFieldsAnnotationValue(service string) string {
	return constants.InferenceReplicaComposedFieldsValue(service)
}

// ComposedFieldsHolder names the InferenceService that holds a replica's
// rollout-control fields, read from the composed-fields annotation; "" when
// no service holds them.
func ComposedFieldsHolder(ir *v1beta1.InferenceReplica) string {
	return constants.InferenceReplicaComposedFieldsHolder(ir.Annotations)
}

// HolderReads reads the InferenceServices that hold referenced replicas and
// remembers each answer, so one pass over several roles held by one service
// reads that service once. A failed read is not remembered: the next ask
// reads again.
type HolderReads struct {
	reads client.Reader
	seen  map[types.NamespacedName]*v1beta1.InferenceService
}

// NewHolderReads returns an empty memo over reads.
func NewHolderReads(reads client.Reader) *HolderReads {
	return &HolderReads{reads: reads, seen: map[types.NamespacedName]*v1beta1.InferenceService{}}
}

// holder returns the named service, nil when it does not exist.
func (h *HolderReads) holder(ctx context.Context, key types.NamespacedName) (*v1beta1.InferenceService, error) {
	if isvc, ok := h.seen[key]; ok {
		return isvc, nil
	}
	isvc := &v1beta1.InferenceService{}
	if err := h.reads.Get(ctx, key, isvc); err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
		isvc = nil
	}
	h.seen[key] = isvc
	return isvc, nil
}

// HoldStands reads the service the composed-fields annotation names and
// reports whether its hold on the replica stands: the service exists, names
// the replica through spec.replicaRefs and declares a rollout. A service that
// is gone, or that declares no rollout, holds nothing, so another service may
// take the replica over and the replica's own controller releases the
// fields. holder is "" when no service is named. A read that fails for any
// reason but absence is returned, and the hold is treated as standing.
func HoldStands(ctx context.Context, reads client.Reader, ir *v1beta1.InferenceReplica) (holder string, stands bool, err error) {
	return holdStands(ctx, NewHolderReads(reads), ir)
}

func holdStands(ctx context.Context, holders *HolderReads, ir *v1beta1.InferenceReplica) (holder string, stands bool, err error) {
	holder = ComposedFieldsHolder(ir)
	if holder == "" {
		return "", false, nil
	}
	isvc, err := holders.holder(ctx, types.NamespacedName{Namespace: ir.Namespace, Name: holder})
	if err != nil {
		return holder, true, fmt.Errorf("read InferenceService %s/%s holding InferenceReplica %s: %w", ir.Namespace, holder, ir.Name, err)
	}
	if isvc == nil {
		return holder, false, nil
	}
	return holder, isvc.Spec.Rollout != nil && RoleReplicaRef(isvc, ir.Spec.Component) == ir.Name, nil
}

// ComposedByAnotherError reports a replica whose rollout-control fields
// another InferenceService already holds. Admission lets one service name
// a replica; two created in the same moment can both pass, and the one
// that wrote the annotation first keeps the replica.
type ComposedByAnotherError struct {
	Replica string
	Holder  string
}

func (e *ComposedByAnotherError) Error() string {
	return fmt.Sprintf("InferenceReplica %s is composed by InferenceService %s; this service writes nothing on it", e.Replica, e.Holder)
}

// RolloutControl is what a composing service asks of one referenced
// replica: the pause, the canary's partition and the pairing protocol of
// its own spec, written onto the replica's rollout-control fields.
type RolloutControl struct {
	ISVC      *v1beta1.InferenceService
	Component v1beta1.ComponentType
	// Replica is the copy the pass read. The write decides on it and reads
	// the live object only when something changes.
	Replica *v1beta1.InferenceReplica
	// PartitionFor reads the canary step from the supplied service.
	// It returns nil when no canary governs the role.
	PartitionFor func(*v1beta1.InferenceService) PartitionResolver
	// Holders is the pass's memo of the services read as holders, shared
	// across the roles of one pass; nil reads without a memo.
	Holders *HolderReads
}

// ComposeRolloutControl sets the pause, sizes the canary on the owner's count and records the holder.
// A role that pairs keeps its protocol unless the service names one.
// ComposedByAnotherError identifies a service that still holds the replica.
func ComposeRolloutControl(ctx context.Context, c client.Client, reads client.Reader, in RolloutControl) error {
	_, err := composerWrite(ctx, c, reads, in.Replica, func(ir *v1beta1.InferenceReplica, live bool) error {
		holders := in.Holders
		if live || holders == nil {
			holders = NewHolderReads(reads)
		}
		if err := in.checkHolder(ctx, ir, holders); err != nil {
			return err
		}
		request := in
		if live {
			current, err := in.serviceForWrite(ctx, reads)
			if err != nil {
				return err
			}
			request.ISVC = current
		}
		request.applyTo(ir)
		return nil
	})
	return err
}

// A delayed service pass may still name the replica after the operator pauses the rollout
// or points it elsewhere. Check the service again on each attempt to patch the replica.
func (in RolloutControl) serviceForWrite(ctx context.Context, reads client.Reader) (*v1beta1.InferenceService, error) {
	current := &v1beta1.InferenceService{}
	if err := reads.Get(ctx, client.ObjectKeyFromObject(in.ISVC), current); err != nil {
		return nil, err
	}
	if current.UID != in.ISVC.UID || !current.DeletionTimestamp.IsZero() ||
		current.Generation != in.ISVC.Generation || current.Spec.Rollout == nil ||
		RoleReplicaRef(current, in.Component) != in.Replica.Name ||
		current.Annotations[constants.PausedRolloutAnnotation] != in.ISVC.Annotations[constants.PausedRolloutAnnotation] {
		return nil, apierrors.NewConflict(v1beta1.Resource("inferenceservices"), current.Name,
			fmt.Errorf("the service changed before it could update InferenceReplica %s", in.Replica.Name))
	}
	return current, nil
}

// ReleaseHold removes a stale hold and keeps the protocol its running pods use.
// It reports whether the final attempt sent a patch so callers can distinguish
// a refused write from an unreadable service or a release that did not run.
func ReleaseHold(ctx context.Context, c client.Client, reads client.Reader, replica *v1beta1.InferenceReplica) (bool, error) {
	holder := ComposedFieldsHolder(replica)
	return composerWrite(ctx, c, reads, replica, func(ir *v1beta1.InferenceReplica, live bool) error {
		if ComposedFieldsHolder(ir) != holder {
			return apierrors.NewConflict(v1beta1.Resource("inferencereplicas"), ir.Name, fmt.Errorf("the rollout holder changed"))
		}
		if live {
			if _, stands, err := HoldStands(ctx, reads, ir); err != nil || stands {
				return err
			}
		}
		releaseFrom(ir, holder)
		return nil
	})
}

// ErrReleaseForbidden identifies a release patch that admission refused.
var ErrReleaseForbidden = errors.New("replica rollout fields could not be released")

// ReleaseRolloutControl returns control to the replica owner. The replica keeps
// the protocol its running pods use.
func ReleaseRolloutControl(ctx context.Context, c client.Client, reads client.Reader, isvc *v1beta1.InferenceService, replica *v1beta1.InferenceReplica) error {
	sent, err := composerWrite(ctx, c, reads, replica, func(ir *v1beta1.InferenceReplica, live bool) error {
		if live && ComposedFieldsHolder(ir) == isvc.Name {
			current := &v1beta1.InferenceService{}
			err := reads.Get(ctx, client.ObjectKeyFromObject(isvc), current)
			if err != nil && !apierrors.IsNotFound(err) {
				return err
			}
			if err == nil && current.UID != isvc.UID {
				return nil
			}
		}
		releaseFrom(ir, isvc.Name)
		return nil
	})
	if sent && apierrors.IsForbidden(err) {
		return fmt.Errorf("%w: %w", ErrReleaseForbidden, err)
	}
	return err
}

// A service may take over only the holder it saw and only while that holder has no rollout for the role.
func (in RolloutControl) checkHolder(ctx context.Context, ir *v1beta1.InferenceReplica, holders *HolderReads) error {
	if holder := ComposedFieldsHolder(ir); holder != "" && holder != in.ISVC.Name {
		held := &ComposedByAnotherError{Replica: ir.Name, Holder: holder}
		if holder != ComposedFieldsHolder(in.Replica) {
			return held
		}
		_, stands, err := holdStands(ctx, holders, ir)
		if err != nil {
			return err
		}
		if stands {
			return held
		}
	}
	return nil
}

func (in RolloutControl) applyTo(ir *v1beta1.InferenceReplica) {
	projectPause(ir, in.ISVC)
	count := RolloutReplicaCount(in.ISVC, in.Component, ir)
	var partition PartitionResolver
	if in.PartitionFor != nil {
		partition = in.PartitionFor(in.ISVC)
	}
	ir.Spec.Pacing = projectedPacing(ir.Spec.Pacing, partition, count)
	if protocol := pairingProtocolForRole(in.ISVC, in.Component); protocol != nil {
		ir.Spec.PairingProtocol = protocol
	}
	if ir.Annotations == nil {
		ir.Annotations = map[string]string{}
	}
	ir.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue(in.ISVC.Name)
}

// releaseFrom clears the rollout control a service holds on a replica in
// memory; a replica held by nobody, or by another service, is unchanged.
func releaseFrom(ir *v1beta1.InferenceReplica, service string) {
	if service == "" || ComposedFieldsHolder(ir) != service {
		return
	}
	ir.Spec.ClearRolloutPacing()
	delete(ir.Annotations, constants.InferenceReplicaComposedFieldsAnnotationKey)
}

// composerWrite applies mutate to the copy in hand and, when it changed a
// rollout-control field or the annotation, to the live replica inside a
// conflict retry, written as one merge patch under an optimistic lock so a
// concurrent write of the owner is retried from a fresh read, never
// overwritten. A claim for a missing replica must wait until a fresh pass
// reports it.
func composerWrite(ctx context.Context, c client.Client, reads client.Reader, copy *v1beta1.InferenceReplica, mutate func(*v1beta1.InferenceReplica, bool) error) (bool, error) {
	desired := copy.DeepCopy()
	if err := mutate(desired, false); err != nil {
		return false, err
	}
	if composedUnchanged(copy, desired) {
		return false, nil
	}
	key := client.ObjectKeyFromObject(copy)
	var sent bool
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		sent = false
		live := &v1beta1.InferenceReplica{}
		if err := reads.Get(ctx, key, live); err != nil {
			if apierrors.IsNotFound(err) && ComposedFieldsHolder(desired) == "" {
				return nil
			}
			return fmt.Errorf("get InferenceReplica %s: %w", key, err)
		}
		if live.UID != copy.UID {
			return apierrors.NewConflict(v1beta1.Resource("inferencereplicas"), live.Name, fmt.Errorf("the replica was replaced"))
		}
		original := live.DeepCopy()
		if err := mutate(live, true); err != nil {
			return err
		}
		if composedUnchanged(original, live) {
			return nil
		}
		sent = true
		if err := c.Patch(ctx, live, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
			return fmt.Errorf("compose InferenceReplica %s: %w", key, err)
		}
		return nil
	})
	return sent, err
}

// composedUnchanged reports whether two copies of a replica agree on the
// spec and on the composed-fields annotation, which is all a composer
// writes.
func composedUnchanged(before, after *v1beta1.InferenceReplica) bool {
	wasHeld, had := before.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey]
	isHeld, has := after.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey]
	return had == has && wasHeld == isHeld && equality.Semantic.DeepEqual(before.Spec, after.Spec)
}
