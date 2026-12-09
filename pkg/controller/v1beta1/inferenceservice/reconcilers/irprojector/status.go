package irprojector

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/client-go/util/retry"
	knapis "knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/status"
)

// AggregateIRStatus reads the live InferenceReplica for each
// IR-managed Component on the given ISVC and writes IR.Status into
// ISVC.Status.Components[<component>].Lifecycle via Status().Update.
//
// The IR controller computes the per-Component aggregate counters and
// the projector just relays them onto the parent ISVC, so the downstream
// status contract (kubectl, dashboards, status field shapes) is stable.
//
// Called from the ISVC controller's reconcile loop AFTER the
// per-Component dispatcher (irprojector.EnsureInferenceReplica for the
// IR-managed OMENative Components) finishes. The dispatch path writes
// IR.Spec; the IR controller reconciles + writes IR.Status; THIS function
// reads IR.Status back onto the parent ISVC.
//
// componentModes carries the resolved DeploymentModeType for each
// declared Component on the ISVC (engine/decoder/router). The
// caller already computes this via isvcutils.DetermineDeploymentModes
// for its dispatch decisions — passing the map through avoids
// recomputing per-Component modes here and keeps the IR-managed
// predicate (IsIRManagedComponent) reading the same resolved mode the
// dispatch site read. Components missing from the map are treated as
// non-OMENative and skipped.
//
// Writes directly via Status().Update rather than mutating the
// passed-in ISVC for the outer updateStatus to flush, because the
// outer flush's retry.RetryOnConflict path re-Gets latest + merges
// preserved.Lifecycle from latest — clobbering what we just wrote
// would defeat the purpose.
//
// Mutates the in-memory ISVC after the write so subsequent code in
// the same reconcile pass observes the post-write state.
//
// Sequence per Component:
//
//  1. Skip Components whose resolved deployment mode is not
//     OMENative — the RawDeployment / MultiNode path already wrote
//     ISVC.Status.Components[c].Lifecycle in its own pass.
//
//  2. Fetch the IR by name. NotFound is non-fatal — the IR may not
//     yet exist on the first reconcile, OR the IR was deleted between
//     the projector's CreateOrUpdate and our read. In either case,
//     leaving the ISVC status entry empty is the right behavior (the
//     next reconcile re-creates / re-reads).
//
//  3. Status().Update under retry.RetryOnConflict to merge the
//     IR-derived OMENative subtree onto the live ISVC. Re-read on
//     conflict so concurrent writers (a different Component's
//     reconcile) don't lose to us.
//
// Errors are wrapped with the offending IR namespace/name for grep-
// ability in operator logs. A real read/write error (apiserver
// outage, permission denied) is returned to the caller so the
// reconcile retries; transient NotFound on the IR Get is swallowed.
func AggregateIRStatus(ctx context.Context, c client.Client, reads client.Reader, isvc *v1beta1.InferenceService, componentModes map[v1beta1.ComponentType]constants.DeploymentModeType) error {
	return AggregateIRStatusAndReport(ctx, c, reads, isvc, componentModes, nil)
}

// AggregateIRStatusAndReport calls report when a replica status write changes the service's readiness.
// OME records how long the service took to become Ready. The reporter receives the saved service and its previous Ready condition.
func AggregateIRStatusAndReport(ctx context.Context, c client.Client, reads client.Reader, isvc *v1beta1.InferenceService, componentModes map[v1beta1.ComponentType]constants.DeploymentModeType, report func(*v1beta1.InferenceService, *knapis.Condition)) error {
	if reads == nil {
		reads = c
	}
	if c == nil {
		return fmt.Errorf("AggregateIRStatus: nil client")
	}
	if isvc == nil {
		return fmt.Errorf("AggregateIRStatus: nil ISVC")
	}

	for _, comp := range ServedRoles(isvc) {
		mode := componentModes[comp]
		// Non-OMENative Components are reconciled by their own dispatch
		// path (RawDeployment / MultiNode), which already wrote their
		// status subtree; skip them here.
		if !IsIRManagedComponent(mode) {
			continue
		}
		if err := aggregateOneComponent(ctx, c, reads, isvc, comp, report); err != nil {
			return err
		}
	}
	return nil
}

// aggregateOneComponent copies one role's replica status onto its service:
// it reads the replica as the cache holds it, writes the lifecycle block and
// the role's ready condition onto the live service when they changed, counts
// a time to ready when that write first made the service Ready, and leaves
// the same block and condition on the pass's own copy of the service.
//
// A replica the cache does not hold is not an error: the next pass reads it
// once the cache has it. A service gone before or during the write is not an
// error either: the deletion takes the status with it.
func aggregateOneComponent(ctx context.Context, c client.Client, reads client.Reader, isvc *v1beta1.InferenceService, component v1beta1.ComponentType, report func(*v1beta1.InferenceService, *knapis.Condition)) error {
	key := RoleReplicaKey(isvc, component)
	ir := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, key, ir); err != nil {
		if apierrors.IsNotFound(err) {
			// Logged at V(1): a replica that never appears is visible in the
			// operator's logs, where the service status cannot show it.
			log.FromContext(ctx).V(1).Info("InferenceReplica not found; leaving ISVC status entry empty until next reconcile",
				"isvc", client.ObjectKeyFromObject(isvc),
				"inferencereplica", key,
				"component", component)
			return nil
		}
		return fmt.Errorf("AggregateIRStatus: get IR %s/%s for component=%s: %w",
			isvc.Namespace, key.Name, component, err)
	}
	write := roleStatusWrite{
		component: component,
		replica:   ir,
		report:    report,
		// The pass's copy seeds the carried generation for the paths that
		// never read the live service; the write settles it on the live read.
		lifecycle: IRStatusToComponentStatus(ir, isvc.Status.Components[component].Lifecycle),
	}
	// The role's ready condition follows from the lifecycle block alone, so
	// it is derived once and written on every attempt. The replica's desired
	// count sizes the serving minimum, so a surge does not raise it.
	write.ready = status.TopLevelComponentReadyFromLifecycle(component, write.lifecycle, ir.Spec.Lifecycle, ir.Spec.Replicas)
	if err := write.persist(ctx, c, reads, isvc); err != nil {
		return fmt.Errorf("AggregateIRStatus: persist component=%s status: %w", component, err)
	}
	return nil
}

// roleStatusWrite is one role's status on its way onto the service: the
// replica it was read from, the lifecycle block and the ready condition to
// write.
type roleStatusWrite struct {
	report            func(*v1beta1.InferenceService, *knapis.Condition)
	component         v1beta1.ComponentType
	replica           *v1beta1.InferenceReplica
	lifecycle         *v1beta1.LifecycleStatus
	ready             *knapis.Condition
	keepWaitingReason bool
}

// persist uses the live generation on each attempt. It updates the working copy after the live check succeeds.
func (w *roleStatusWrite) persist(ctx context.Context, c client.Client, reads client.Reader, working *v1beta1.InferenceService) error {
	key := client.ObjectKeyFromObject(working)
	var published *v1beta1.InferenceServiceStatus
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		fresh := &v1beta1.InferenceService{}
		w.keepWaitingReason = false
		if err := reads.Get(ctx, key, fresh); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("re-read ISVC: %w", err)
		}
		prior := fresh.Status.Components[w.component].Lifecycle
		before := fresh.Status.Conditions.DeepCopy()
		previousReady := fresh.Status.GetCondition(knapis.ConditionReady)
		w.lifecycle.ObservedGeneration = lifecycleObservedGeneration(w.replica, prior, fresh.Generation)
		sameSummary := equality.Semantic.DeepEqual(prior, w.lifecycle)
		w.keepWaitingReason = frontWaitsForRoute(fresh) ||
			(sameSummary && w.ready.IsTrue() && sameReadiness(fresh.Status.GetCondition(w.ready.Type), w.ready))
		w.mirrorOnto(fresh, nil)
		// This write owns the component summary and the conditions.
		if sameSummary && slices.EqualFunc(before, fresh.Status.Conditions, sameConditionValue) {
			// The API still holds the conditions from before this check.
			fresh.Status.Conditions = before
			published = &fresh.Status
			return nil
		}
		if err := c.Status().Update(ctx, fresh); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("update ISVC status: %w", err)
		}
		published = &fresh.Status
		w.reportReadiness(fresh, previousReady)
		return nil
	})
	if err == nil {
		w.mirrorOnto(working, published)
	}
	return err
}

// While ingress waits for a referenced role, its reason remains valid across individual replica status writes.
func frontWaitsForRoute(isvc *v1beta1.InferenceService) bool {
	if isvc.Spec.Rollout != nil || !ReferencesReplicas(isvc) {
		return false
	}
	route := isvc.Status.GetCondition(v1beta1.IngressReady)
	return route != nil && route.IsFalse() && sameReadiness(isvc.Status.GetCondition(knapis.ConditionReady), route)
}

// Only the successful write knows whether this component changed the live service's readiness.
func (w *roleStatusWrite) reportReadiness(saved *v1beta1.InferenceService, before *knapis.Condition) {
	ready := status.IsReadyTrue(saved.Status)
	if ready == before.IsTrue() {
		return
	}
	if ready {
		status.ObserveTimeToReady(saved, before)
	}
	if w.report != nil {
		w.report(saved, before)
	}
}

// mirrorOnto copies the replica summary onto the service that this pass is updating.
func (w *roleStatusWrite) mirrorOnto(isvc *v1beta1.InferenceService, published *v1beta1.InferenceServiceStatus) {
	if isvc.Status.Components == nil {
		isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}
	}
	cs := isvc.Status.Components[w.component]
	cs.Lifecycle = w.lifecycle.DeepCopy()
	isvc.Status.Components[w.component] = cs
	if w.ready == nil || (w.ready.IsTrue() && published != nil && slices.Equal(published.Conditions, isvc.Status.Conditions)) {
		return
	}
	waiting := w.currentWait(&isvc.Status)
	isvc.Status.SetCondition(w.ready.Type, w.ready)
	if w.keepWaitingReason && published != nil && sameReadyInputs(published, &isvc.Status) {
		waiting = published.GetCondition(knapis.ConditionReady)
	}
	if waiting == nil {
		return
	}
	for i := range isvc.Status.Conditions {
		c := &isvc.Status.Conditions[i]
		if c.Type == knapis.ConditionReady && c.Status == waiting.Status {
			*c = *waiting
			return
		}
	}
}

// An unchanged healthy component keeps the explanation from a peer that still waits.
// The condition setter decides whether every component, including one written by an older release, counts as ready.
func (w *roleStatusWrite) currentWait(status *v1beta1.InferenceServiceStatus) *knapis.Condition {
	if !w.keepWaitingReason {
		return nil
	}
	return reportedPeerWait(status, w.ready.Type)
}

func reportedPeerWait(status *v1beta1.InferenceServiceStatus, except knapis.ConditionType) *knapis.Condition {
	ready := status.GetCondition(knapis.ConditionReady)
	if ready == nil || ready.IsTrue() || ready.Severity != knapis.ConditionSeverityError {
		return nil
	}
	for i := range status.Conditions {
		c := &status.Conditions[i]
		if c.Type != knapis.ConditionReady && c.Type != except && sameReadiness(ready, c) {
			return ready
		}
	}
	return nil
}

// WaitingStatusAtRead keeps the starting status when two peers can give different reasons for Ready.
func WaitingStatusAtRead(s *v1beta1.InferenceServiceStatus) *v1beta1.InferenceServiceStatus {
	reported := reportedPeerWait(s, "")
	if reported == nil {
		return nil
	}
	for i := range s.Conditions {
		peer := &s.Conditions[i]
		if peer.Status == reported.Status && peer.Severity == reported.Severity && !sameReadiness(reported, peer) {
			return s.DeepCopy()
		}
	}
	return nil
}

// OnlyReadyExplanationChanged reports whether the pass just selected another waiting peer as the reason for Ready.
func OnlyReadyExplanationChanged(cached, desired *v1beta1.InferenceServiceStatus) bool {
	if ready := desired.GetCondition(knapis.ConditionReady); ready == nil || sameReadiness(cached.GetCondition(knapis.ConditionReady), ready) {
		return false
	}
	compared := statusWithFirstReason(cached, desired)
	return compared != nil && equality.Semantic.DeepEqual(cached, compared)
}

// WaitingStatusChange holds the edits a pass made alongside its choice of a waiting peer.
type WaitingStatusChange struct {
	patch     []byte
	readiness *v1beta1.InferenceServiceStatus
}

// WaitingChangeFromRead compares the status this pass read with the one it wants to save.
func WaitingChangeFromRead(first, desired *v1beta1.InferenceServiceStatus) *WaitingStatusChange {
	compared := statusWithFirstReason(first, desired)
	if compared == nil {
		return nil
	}
	if equality.Semantic.DeepEqual(first, compared) {
		return &WaitingStatusChange{}
	}
	patch, err := waitingPatch(first, compared)
	if err != nil {
		return nil
	}
	readiness := &v1beta1.InferenceServiceStatus{}
	readiness.Conditions = desired.Conditions.DeepCopy()
	return &WaitingStatusChange{patch: patch, readiness: readiness}
}

func waitingPatch(before, after *v1beta1.InferenceServiceStatus) ([]byte, error) {
	// Reading an unchanged condition again can give the working copy a new timestamp.
	for i := range after.Conditions {
		condition := &after.Conditions[i]
		if prior := before.GetCondition(condition.Type); prior != nil && sameConditionValue(*prior, *condition) {
			condition.LastTransitionTime = prior.LastTransitionTime
		}
	}
	from := &v1beta1.InferenceService{Status: *before}
	to := &v1beta1.InferenceService{Status: *after}
	return client.StrategicMergeFrom(from).Data(to)
}

// RemainingAfter drops edits that the pass already saved or saw in the cache.
// Another writer can change those fields again while a different edit still needs a write.
func (c *WaitingStatusChange) RemainingAfter(stored *v1beta1.InferenceServiceStatus) *WaitingStatusChange {
	return c.RemainingAfterConflict(stored, nil)
}

// RemainingAfterConflict keeps pending edits and leaves any condition another writer changed between reads intact.
func (c *WaitingStatusChange) RemainingAfterConflict(stored, live *v1beta1.InferenceServiceStatus) *WaitingStatusChange {
	if c == nil || stored == nil || len(c.patch) == 0 {
		return c
	}
	merged := c.apply(stored)
	if merged == nil {
		return c
	}
	if merged == stored {
		return &WaitingStatusChange{}
	}
	if live != nil && !slices.Equal(stored.Conditions, live.Conditions) {
		compared := *stored
		compared.Conditions = live.Conditions
		merged.SetConditions(conditionsForRetry(stored, merged, live))
		stored = &compared
	}
	patch, err := waitingPatch(stored, merged)
	if err != nil {
		return c
	}
	return &WaitingStatusChange{patch: patch, readiness: c.readiness}
}

// A condition's status, message and transition time describe one observation.
// Apply local edits to conditions the other writer left alone.
func conditionsForRetry(first, proposed, live *v1beta1.InferenceServiceStatus) knapis.Conditions {
	conditions := make(knapis.Conditions, 0, len(live.Conditions))
	for _, current := range live.Conditions {
		if !sameObservation(first.GetCondition(current.Type), &current) {
			conditions = append(conditions, current)
		} else if want := proposed.GetCondition(current.Type); want != nil {
			conditions = append(conditions, *want)
		}
	}
	existing := len(conditions)
	for _, want := range proposed.Conditions {
		if first.GetCondition(want.Type) == nil && live.GetCondition(want.Type) == nil {
			conditions = append(conditions, want)
		}
	}
	if len(conditions) != existing {
		slices.SortFunc(conditions, func(a, b knapis.Condition) int { return cmp.Compare(a.Type, b.Type) })
	}
	return conditions
}

func sameObservation(a, b *knapis.Condition) bool {
	if a == nil || b == nil {
		return a == b
	}
	return sameConditionValue(*a, *b) && a.LastTransitionTime.Inner.Equal(&b.LastTransitionTime.Inner)
}

// WithEdits returns the service status after this pass's remaining edits.
// It returns the same status when the API already holds every edit.
func (c *WaitingStatusChange) WithEdits(status *v1beta1.InferenceServiceStatus) *v1beta1.InferenceServiceStatus {
	merged := c.apply(status)
	if merged != nil && merged != status && !sameReadyInputs(status, merged) {
		c.updateReady(merged)
	}
	return merged
}

func (c *WaitingStatusChange) apply(status *v1beta1.InferenceServiceStatus) *v1beta1.InferenceServiceStatus {
	if c == nil {
		return nil
	}
	if len(c.patch) == 0 {
		return status
	}
	service := &v1beta1.InferenceService{Status: *status}
	stored, err := json.Marshal(service)
	if err != nil {
		return nil
	}
	after, err := strategicpatch.StrategicMergePatch(stored, c.patch, service)
	var result v1beta1.InferenceService
	if err != nil || json.Unmarshal(after, &result) != nil {
		return nil
	}
	if equality.Semantic.DeepEqual(status, &result.Status) {
		return status
	}
	return &result.Status
}

// The pass's Ready condition applies when the same peers report the same state.
// A concurrent change to those peers requires a fresh calculation.
func (c *WaitingStatusChange) updateReady(result *v1beta1.InferenceServiceStatus) {
	if sameReadyInputs(c.readiness, result) {
		knapis.NewLivingConditionSet().Manage(result).SetCondition(*c.readiness.GetCondition(knapis.ConditionReady))
		return
	}
	result.SetCondition(knapis.ConditionReady, &knapis.Condition{Status: v1.ConditionTrue})
}

func statusWithFirstReason(cached, desired *v1beta1.InferenceServiceStatus) *v1beta1.InferenceServiceStatus {
	before := reportedPeerWait(cached, "")
	after := reportedPeerWait(desired, "")
	if before == nil || after == nil || before.Status != after.Status {
		return nil
	}
	compared := *desired
	compared.Conditions = slices.Clone(desired.Conditions)
	for i := range compared.Conditions {
		if compared.Conditions[i].Type == knapis.ConditionReady {
			compared.Conditions[i] = *before
			break
		}
	}
	return &compared
}

func sameReadiness(a, b *knapis.Condition) bool {
	return a != nil && a.Status == b.Status && a.Severity == b.Severity && a.Reason == b.Reason && a.Message == b.Message
}

// Ready depends on conditions with error severity. Informational conditions can change independently.
func sameReadyInputs(a, b *v1beta1.InferenceServiceStatus) bool {
	matches := func(from, to *v1beta1.InferenceServiceStatus) bool {
		for i := range from.Conditions {
			c := &from.Conditions[i]
			if c.Type == knapis.ConditionReady || c.Severity != knapis.ConditionSeverityError {
				continue
			}
			if !sameReadiness(to.GetCondition(c.Type), c) {
				return false
			}
		}
		return true
	}
	return matches(a, b) && matches(b, a)
}

// A condition's transition time alone does not trigger a status write.
func sameConditionValue(a, b knapis.Condition) bool {
	a.LastTransitionTime = b.LastTransitionTime
	return a == b
}

// IRStatusToComponentStatus projects the IR.Status fields onto a
// fresh LifecycleStatus. 1:1 field mapping — IR.Status and the
// per-Component LifecycleStatus were intentionally shaped identically —
// except ObservedGeneration, which reports the parent ISVC generation
// (see lifecycleObservedGeneration). live is the Lifecycle block already
// on the ISVC for this Component, nil when there is none.
//
// Returns a non-nil pointer even when every field is zero; the
// presence of the pointer is itself a signal that the IR-managed
// path is driving the Component, and downstream consumers (the
// controller's preserveLifecycleStatus helper) treat the nil/non-nil
// boundary as load-bearing.
func IRStatusToComponentStatus(ir *v1beta1.InferenceReplica, live *v1beta1.LifecycleStatus) *v1beta1.LifecycleStatus {
	out := &v1beta1.LifecycleStatus{
		ObservedGeneration:   lifecycleObservedGeneration(ir, live, 0),
		Replicas:             ir.Status.Replicas,
		ReadyReplicas:        ir.Status.ReadyReplicas,
		ServingReplicas:      ir.Status.ServingReplicas,
		AvailableReplicas:    ir.Status.AvailableReplicas,
		UpdatedReplicas:      ir.Status.UpdatedReplicas,
		UpdatedReadyReplicas: ir.Status.UpdatedReadyReplicas,
		CurrentRevision:      ir.Status.CurrentRevision,
		UpdateRevision:       ir.Status.UpdateRevision,
		LabelSelector:        ir.Status.LabelSelector,
	}
	if ir.Status.CollisionCount != nil {
		cc := *ir.Status.CollisionCount
		out.CollisionCount = &cc
	}
	out.RolloutHold = ir.Status.RolloutHold.DeepCopy()
	// Per-Instance detail is not projected onto the ISVC summary. The
	// replica's own status is the source, and in-cluster consumers read its
	// rows through DecodedComponentIRFor, which decodes a compacted status.
	// Conditions follow the same deep-copy contract.
	if len(ir.Status.Conditions) > 0 {
		out.Conditions = make([]metav1.Condition, len(ir.Status.Conditions))
		copy(out.Conditions, ir.Status.Conditions)
	}
	return out
}

// lifecycleObservedGeneration decides the ISVC generation the Lifecycle
// block reports. The projector stamps the parent ISVC generation on the
// IR with every projection, so once the IR has reconciled its current
// spec the stamp is the generation this block reflects. Until then the
// value already live on the ISVC is carried (zero when there is none).
// A replica no projector stamps (one the service fronts by reference)
// reports isvcGeneration, the live generation of the service, once it has
// reconciled its own spec; a caller without the live service passes 0 and
// gets the carried value. The IR's own generation is never reported: it
// also moves on IR-only spec changes (migration mailbox annotations,
// pause/unpause, canary steps, autoscaler replica edits) that leave the
// ISVC generation untouched, which would strand consumers comparing this
// field against ISVC.metadata.generation.
func lifecycleObservedGeneration(ir *v1beta1.InferenceReplica, live *v1beta1.LifecycleStatus, isvcGeneration int64) int64 {
	var carried int64
	if live != nil {
		carried = live.ObservedGeneration
	}
	if ir.Status.ObservedGeneration != ir.Generation {
		return carried
	}
	raw, ok := ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey]
	if !ok {
		if isvcGeneration > 0 {
			return isvcGeneration
		}
		return carried
	}
	stamp, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return carried
	}
	return stamp
}

// ServedRoles returns the roles the service serves: the Components with a
// non-nil spec on the service, or the roles it serves through referenced
// replicas. A role with neither is reconciled by nothing, so readers of the
// per-role replicas (the status aggregation, the serving peers) skip it.
func ServedRoles(isvc *v1beta1.InferenceService) []v1beta1.ComponentType {
	if ReferencesReplicas(isvc) {
		return ReferencedRoles(isvc)
	}
	var out []v1beta1.ComponentType
	for _, view := range v1beta1.ServiceRoles(&isvc.Spec).Declared() {
		out = append(out, view.Type)
	}
	return out
}
