package types

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// EventReason is the event-reason identifier the engine stamps on K8s
// Events. The values are an operator-facing contract — dashboards and
// `kubectl describe` match on them — and do not change.
type EventReason string

func (r EventReason) String() string { return string(r) }

// RecordNormal emits a Normal K8s Event against target. nil-safe: when
// the recorder isn't wired (tests that construct Deps{} directly) OR the
// target is nil, this is a no-op so callers don't have to plumb a
// recorder. Reason is typed as EventReason — call sites pass the
// workload-owned constant rather than a raw string so a typo or drift
// between reasons becomes a compile-time error.
func RecordNormal(rec record.EventRecorder, target client.Object, reason EventReason, messageFmt string, args ...any) {
	if rec == nil || target == nil {
		return
	}
	rec.Eventf(target, corev1.EventTypeNormal, string(reason), messageFmt, args...)
}

// RecordWarning emits a Warning K8s Event against target. Same nil-safe
// semantics as RecordNormal. Reason is workload-typed for the same
// drift-resistance rationale.
func RecordWarning(rec record.EventRecorder, target client.Object, reason EventReason, messageFmt string, args ...any) {
	if rec == nil || target == nil {
		return
	}
	rec.Eventf(target, corev1.EventTypeWarning, string(reason), messageFmt, args...)
}

// EventTarget returns the object emitted events are stamped against —
// ReconcileInput.EventTarget when set, falling back to OwnerObject. One
// rule for every emitter in the engine, matching the nil-OK semantics
// documented on the field, so no caller branches on EventTarget==nil
// itself.
func EventTarget(input ReconcileInput) client.Object {
	if input.EventTarget != nil {
		return input.EventTarget
	}
	return input.OwnerObject
}

// InstanceKey formats "component=engine instance=2" for event messages.
// Keeps the format consistent across every emitter so operators can grep
// on a single shape.
func InstanceKey(component ComponentType, idx int32) string {
	return fmt.Sprintf("component=%s instance=%d", component, idx)
}

const (
	// Create / scale-up (workload/ops/create.go).
	EventReasonInstanceCreated EventReason = "InstanceCreated"
	EventReasonInstanceReady   EventReason = "InstanceReady"

	// EventReasonInstanceRejected fires when the apiserver PERMANENTLY
	// rejects an Instance's pod create or in-place patch — an invalid pod
	// template (422) or a terminating namespace. The attempt is disposed
	// Failed; retrying the same revision would reproduce the rejection
	// byte for byte. Names the pod and the apiserver's own explanation.
	EventReasonInstanceRejected EventReason = "InstanceRejected"

	// EventReasonInstanceQuotaBlocked fires once per blocking episode
	// when admission refuses an Instance's pods for lack of quota. The
	// attempt is NOT failed: it waits with its InstanceReadyTimeout clock
	// parked until quota frees up.
	EventReasonInstanceQuotaBlocked EventReason = "InstanceQuotaBlocked"

	// EventReasonInstanceAdmissionUnavailable fires once per episode
	// when the apiserver refuses an Instance's pod create or patch
	// because it cannot reach an admission webhook. The attempt is NOT
	// failed: it waits with its InstanceReadyTimeout clock parked until
	// admission answers again. Carries the apiserver's own words so the
	// operator can see which webhook is unreachable.
	EventReasonInstanceAdmissionUnavailable EventReason = "InstanceAdmissionUnavailable"

	// EventReasonCreateAttemptSuperseded fires when the target revision
	// moves while a Create attempt is still building: the attempt is
	// replaced by a fresh one pinned to the new target. Normal, not a
	// failure — the retired revision never got the chance to fail. Names
	// the superseded revision and the one the replacement is pinned to.
	EventReasonCreateAttemptSuperseded EventReason = "CreateAttemptSuperseded"

	// In-place update (workload/ops/update.go).
	EventReasonInPlaceUpdateStarted     EventReason = "InPlaceUpdateStarted"
	EventReasonInPlaceUpdateCompleted   EventReason = "InPlaceUpdateCompleted"
	EventReasonInPlaceUpdateNotPossible EventReason = "InPlaceUpdateNotPossible"

	// Recreate / surge update (workload/ops/update.go).
	EventReasonRecreateUpdateStarted     EventReason = "RecreateUpdateStarted"
	EventReasonRecreateUpdateCompleted   EventReason = "RecreateUpdateCompleted"
	EventReasonFailedSurgeTargetRecycled EventReason = "FailedSurgeTargetRecycled"

	// EventReasonSurgeAbandoned fires when a single-pod surge is abandoned
	// because the desired state has withdrawn the revision it is pinned
	// to: the replacement is deleted and the source, still in rotation, is
	// reset to Ready on its running revision; past the hand-over a lost
	// replacement is not rebuilt and the source returns to rotation.
	// Normal, not a failure: the retired revision never got the chance to
	// fail.
	EventReasonSurgeAbandoned EventReason = "SurgeAbandoned"

	// EventReasonSurgeKeptForPairing fires when a surge pinned to a revision
	// the desired state has withdrawn finishes its hand-over anyway: its
	// replacement is in rotation and the pairing drain gate holds it there,
	// because the other pairing Component's serving pods pair with it and
	// with nothing else. The Instance promotes on the pinned revision and
	// rolls toward the newer target from there. Normal, not a failure.
	EventReasonSurgeKeptForPairing EventReason = "SurgeKeptForPairing"

	// EventReasonInPlaceKeptForPairing fires when an in-place attempt whose
	// revision the desired state no longer names promotes onto it anyway:
	// its pod serves that revision's pairing protocol, the one the
	// coordination gate admitted the patch onto, and the newer target names
	// another protocol. The Instance rolls toward the newer target from
	// there, through the gate again. Normal, not a failure.
	EventReasonInPlaceKeptForPairing EventReason = "InPlaceKeptForPairing"

	// Restart (workload/ops/restart.go).
	EventReasonRestartTriggered EventReason = "RestartTriggered"
	EventReasonRestartCompleted EventReason = "RestartCompleted"

	// EventReasonRestartRetargeted fires when the target revision moves
	// while a repair's rebuilt set is still starting: the repair replaces
	// that set at the new target instead of finishing on a revision the
	// roll has dropped. Normal, not a failure. Names the revision the set
	// carried and the one the rebuild renders next.
	EventReasonRestartRetargeted EventReason = "RestartRetargeted"

	// EventReasonTerminalPodRecycled fires when Create or Restart deletes
	// a terminal pod (phase Failed or Succeeded) that occupied one of an
	// Instance's stable pod names, so the target can be recreated.
	EventReasonTerminalPodRecycled EventReason = "TerminalPodRecycled"

	// EventReasonFoundOrphan fires when Restart or recreate-Update
	// finds a pod under the OMENative selector but missing the
	// ome.io/instance-incarnation label. The reconciler refuses to
	// delete it; the operator must re-classify or remove the pod
	// manually.
	EventReasonFoundOrphan EventReason = "FoundOrphan"

	// EventReasonExtraPodRemovalRequested reports a delete before the serving pod can update in place.
	EventReasonExtraPodRemovalRequested EventReason = "ExtraPodRemovalRequested"

	// EventReasonSupersededWreckageCleaned fires when the corrective-
	// edit cleanup deletes pods keyed to a superseded revision — debris
	// a failed rollout left behind that no revision-diff trigger could
	// reach.
	EventReasonSupersededWreckageCleaned EventReason = "SupersededWreckageCleaned"

	// EventReasonAutoMigrationTriggered fires when the deadline
	// disposition records a relocation directive (terminal AutoRecover
	// ledger entry) for a stuck Instance — its rebuild will be steered
	// off the recorded node.
	EventReasonAutoMigrationTriggered EventReason = "AutoMigrationTriggered"

	// EventReasonAutoMigrationCapReached fires exactly once per budget
	// fill — when the disposition records the relocation directive that
	// exhausts the (component, instance) AutoRecover budget
	// (lifecycle.autoMigrate.maxAttempts). Subsequent over-budget
	// dispositions dispose terminal silently. Operator intervention (or
	// an instance reaching Ready, which prunes its records) is required
	// before relocation resumes.
	EventReasonAutoMigrationCapReached EventReason = "AutoMigrationCapReached"

	// EventReasonNodeExclusionReleased fires when the deadline disposition
	// lets go of an Instance's recorded node exclusions because the rebuild
	// rendered with them found no node with room: the scheduler's own
	// Unschedulable verdict outlasted the operator's grace. The next
	// rebuild may land on the blamed node again; the relocation budget the
	// directives spent stays spent.
	EventReasonNodeExclusionReleased EventReason = "NodeExclusionReleased"

	// EventReasonSchedulingRequestedAgain fires when the escalation pass
	// writes a pod of a multi-pod Instance that has waited for a node past
	// lifecycle.schedulingRetry.after. The write puts a pod the scheduler's
	// queue has lost track of back in its active queue and leaves a pod the
	// queue still holds where it is.
	EventReasonSchedulingRequestedAgain EventReason = "SchedulingRequestedAgain"

	// EventReasonInstanceFailed fires when an escalation backstop (the
	// stuck-pod fast path or the deadline disposition) stamps an
	// Instance Phase=Failed. Emitted by adapters through
	// ReconcileInput.WarnInstanceFailed.
	EventReasonInstanceFailed EventReason = "InstanceFailed"

	// EventReasonRetryHeld fires once, at the RetryBlock transition into
	// State=Held — same-target update retries exhausted; a corrected
	// revision or the operator release annotation
	// (ome.io/release-held-revision) ends the hold. Emitted by adapters
	// through ReconcileInput.WarnRetryHeld.
	EventReasonRetryHeld EventReason = "RetryHeld"

	// EventReasonRetryBlockReleased fires when the operator release
	// annotation (ome.io/release-held-revision) removes a Held
	// RetryBlock — the manual exit from the terminal Held state. Names
	// the released revision and that the removal was operator-requested.
	EventReasonRetryBlockReleased EventReason = "RetryBlockReleased"

	// EventReasonRetryBlockReleaseSkipped fires when the release
	// annotation names no releasable block — no RetryBlock exists for
	// the requested revision, or the matched block is not State=Held.
	// The annotation is still consumed; the event explains why nothing
	// changed.
	EventReasonRetryBlockReleaseSkipped EventReason = "RetryBlockReleaseSkipped"

	// EventReasonInstancesReset fires when the operator reset annotation
	// (ome.io/reset-instances) tears down Failed Instances for rebuild:
	// their pods are deleted and the preserved Operation cleared so the
	// ordinary Create/Restart passes recreate them. Names the indices.
	EventReasonInstancesReset EventReason = "InstancesReset"

	// EventReasonInstancesResetSkipped fires when the reset annotation
	// names Instances that cannot be reset — not Phase=Failed, no such
	// index, or nothing left to tear down. The annotation is still
	// consumed; the event lists each index with the reason it was skipped.
	EventReasonInstancesResetSkipped EventReason = "InstancesResetSkipped"

	// EventReasonInstancesResetRejected fires when the reset annotation
	// value is malformed (neither "all" nor a comma-separated list of
	// non-negative indices). Nothing is reset; the annotation is consumed.
	EventReasonInstancesResetRejected EventReason = "InstancesResetRejected"

	// EventReasonInstanceDemoted fires when the truth pass demotes a
	// Ready Instance with no live pods and no in-flight operation to
	// Pending. Status-only; recovery stays with the ordinary passes.
	EventReasonInstanceDemoted EventReason = "InstanceDemoted"

	// EventReasonScaleDownWaitsForRebuild fires once per Instance a
	// scale-down retires while it still serves and another Instance the
	// plan keeps is being rebuilt (workload/ops/delete_batch.go). The
	// retirement waits for that rebuild to serve, so the Component keeps
	// serving what it served through the scale; the message names the
	// Instance waited on and its revision. Normal, not a failure: the
	// scale lands one rebuild later.
	EventReasonScaleDownWaitsForRebuild EventReason = "ScaleDownWaitsForRebuild"

	// EventReasonPodForceDeleted fires when the force-delete policy
	// removes a pod (grace 0, UID-preconditioned) whose node cannot finish
	// it. That is a Terminating pod past its deletion deadline plus the
	// overdue slack on a node gone or unreachable-tainted / NotReady beyond
	// the threshold, or a pod its kubelet stopped reporting that holds a
	// name a rebuild needs. When the policy skips the grace period on an
	// unreachable node, it is also a pod inside its grace period on a node
	// whose kubelet has stopped reporting for the threshold. Names the pod,
	// node, evidence branch and, for a Terminating pod, how far it was from
	// its deletion deadline. For a pod that went before that deadline plus
	// the slack, the text also says that OME did not wait.
	EventReasonPodForceDeleted EventReason = "PodForceDeleted"

	// EventReasonLeaderGoneGraceShortened fires when the engine shortens the
	// termination grace of the pods of a multi-pod Instance that are still
	// terminating once the Instance's leader pod has gone
	// (lifecycle.leaderGoneGracePeriod). Normal, not a failure: the pods
	// were deleted already, and without their leader they cannot finish the
	// work they hold. Names the pods, the grace they had and the grace asked
	// for, and says when their kubelets stop them. One event per Instance and
	// pass, and a second one for pods whose first delete is older than that
	// grace, which the API server leaves a grace of one second.
	EventReasonLeaderGoneGraceShortened EventReason = "LeaderGoneGraceShortened"

	// EventReasonRepairHeld fires when a crash-loop repair is denied by
	// the per-Component unavailability budget or the coordination gate
	// and no other repair opened in the same pass. The Component stays
	// wedged until the denial lifts and nothing else reports that, so
	// the pass names the Instance that is waiting and the layer it
	// waits on.
	EventReasonRepairHeld EventReason = "RepairHeld"

	// EventReasonRepairRevisionGone fires once per attempt when a rebuild
	// cannot render the revision it stamps because that revision's
	// ControllerRevision no longer exists. The pods are not recreated from
	// the current template under the missing revision's label; the
	// attempt runs to its deadline instead, and the event names the
	// Instance and the revision so the hold is not silent.
	EventReasonRepairRevisionGone EventReason = "RepairRevisionGone"

	// EventReasonDrainOverdue fires once per overdue episode when a
	// Deleting Instance's operation deadline elapses with pods still on
	// their way out. Visibility only: the delete wave keeps the index,
	// the phase does not move, and force-deleting a wedged pod stays
	// gated on the configured policy. Names the Instance, the pods and
	// how long overdue the drain is.
	EventReasonDrainOverdue EventReason = EventReason(DrainOverdueReason)

	// EventReasonPodDeleteBlockedByFinalizer fires (once per pod UID)
	// when a Terminating pod is overdue past its deletion deadline but
	// pinned by foreign finalizers. Report-only: OME never strips
	// another controller's finalizer, so the teardown stays blocked
	// until the finalizer owner resolves it.
	EventReasonPodDeleteBlockedByFinalizer EventReason = "PodDeleteBlockedByFinalizer"

	// Migration (workload/ops/migrate.go + the IR accept pass).
	EventReasonMigrationRequestAccepted EventReason = "MigrationRequestAccepted"
	EventReasonMigrationRequestRejected EventReason = "MigrationRequestRejected"
	// EventReasonUnsupportedSchemaVersion fires when a migration-request
	// annotation carries a schemaVersion the controller doesn't
	// understand. Kept distinct from MigrationRequestRejected so
	// dashboards can alert on requester/controller version skew.
	EventReasonUnsupportedSchemaVersion EventReason = "UnsupportedSchemaVersion"
	EventReasonMigrationCompleted       EventReason = "MigrationCompleted"
	// EventReasonMigrationExpired fires when a non-terminal Manual
	// migration record passes its Deadline: the record is closed
	// Failed, the pair's Migrate ops are cleared, the surge is torn
	// down by the ordinary scale-down batch pipeline, and the source
	// phase is restored from observation.
	EventReasonMigrationExpired EventReason = "MigrationExpired"
	// EventReasonMigrationSurgeWedged fires when a surge pod of an
	// in-flight migration is parked in a terminal kubelet waiting reason
	// past the stuck-pod grace: a replacement that cannot start can never
	// take over, so the record is closed Failed on that evidence instead
	// of idling to its Deadline. Closed the same way an expiry closes it —
	// surge unpinned for the scale-down pipeline, source restored from
	// observation — so the event names the pod and the reason.
	EventReasonMigrationSurgeWedged EventReason = "MigrationSurgeWedged"
	// EventReasonMigrationParked is a Warning fired once when a Draining
	// migration's source pods have all stood Terminating past their own
	// deletion deadlines for one operation requeue: the drive has issued
	// every delete it owns and only the kubelet, a finalizer owner or the
	// force-delete escalation can finish the teardown. A pod read right
	// after its kubelet's last delete is also past its deletion deadline
	// and is gone within the requeue, so it raises nothing. The record
	// keeps its phase and its serving surge, and later Manual requests
	// dispatch ahead of it.
	EventReasonMigrationParked EventReason = "MigrationParked"
	EventReasonRateLimited     EventReason = "RateLimited"
	// EventReasonMigrationPolicyUnconfigured is a Warning fired when a
	// migration request is held because the operator configured no
	// migration capacity policy. Distinct from RateLimited: no cap was
	// breached, there is no cap to judge against, and the request waits
	// rather than failing.
	EventReasonMigrationPolicyUnconfigured EventReason = "MigrationPolicyUnconfigured"
	// EventReasonMigrationDeferred fires once per cause when a fresh
	// migration record is deferred on a wait no operation in flight on
	// its source ends by itself: the source is Failed at the revision it
	// runs with its repair parked, or the Component pauses new surges.
	// The record stays Accepted carrying the cause, proceeds on its own
	// once the cause clears, and names it if its deadline passes first.
	EventReasonMigrationDeferred EventReason = "MigrationDeferred"
	// EventReasonInstanceReadyTimeoutUnconfigured is a Warning fired once,
	// on the pass that raises the matching condition, when a Component
	// opens operations with no readiness deadline because neither
	// spec.lifecycle.instanceReadyTimeout nor the operator's
	// lifecycle.instanceReadyTimeout is set. Nothing is failed: an Instance
	// that never becomes Ready waits for an operator instead.
	EventReasonInstanceReadyTimeoutUnconfigured EventReason = "InstanceReadyTimeoutUnconfigured"
	// EventReasonRepairRetriesExhausted is a Warning fired once per parked
	// attempt when a repair has spent every re-arm the operator's retry
	// ladder (lifecycle.updateRetry) allows and its pods are still wedged.
	// The row stays Failed until an operator resets it or a new revision
	// arrives.
	EventReasonRepairRetriesExhausted EventReason = "RepairRetriesExhausted"
	// EventReasonRepairWaitingOnWorkload is a Warning fired once per stopped
	// attempt when a repair stopped on a cause the kubelet retries in
	// place and a fresh pod set cannot clear: a container config or image
	// the pod template names (KubeletRetriesInPlace). The retry schedule
	// owes it no new attempt; the row stays Failed with its reason until
	// the configuration or image is fixed and resumes on its own once the
	// kubelet starts the pod.
	EventReasonRepairWaitingOnWorkload EventReason = "RepairWaitingOnWorkload"
	// EventReasonRepairClosed is a Normal fired when a repair parked at
	// Failed has no live pod left to resume or rebuild: every pod of its
	// set is gone or in a terminal phase. The spent operation is cleared
	// and the Create pass rebuilds the row as a fresh start.
	EventReasonRepairClosed                EventReason = "RepairClosed"
	EventReasonMigrationSurgeCreateBlocked EventReason = "MigrationSurgeCreateBlocked"
	// EventReasonMigrationFromNodeMismatch fires when a request's
	// FromNode is not where the source runs. Normal when the move binds
	// to the node the Instance occupies instead, naming both nodes;
	// Warning when the source names no node to leave and the request is
	// rejected.
	EventReasonMigrationFromNodeMismatch     EventReason = "MigrationFromNodeMismatch"
	EventReasonMigrationNodeAffinityConflict EventReason = "MigrationNodeAffinityConflict"
	// EventReasonMigrationSourceRebuilt is a Normal fired when a pending
	// move follows its Instance to the index a gang roll rebuilt it under.
	EventReasonMigrationSourceRebuilt EventReason = "MigrationSourceRebuilt"

	// EventReasonPodGroupReset is a Warning fired when an Instance's
	// PodGroup is deleted so a fresh one can be built, because the gang
	// scheduler has ruled the existing group Failed. That verdict is
	// absorbing — the group keeps it for as long as the object lives, and
	// the controller reconciles only its labels, ownership and size — so
	// the name has to be rebuilt for the gang to be admitted again. The
	// event carries the group's own explanation, which is the only place
	// it survives: the Instance is never failed for it.
	EventReasonPodGroupReset EventReason = "PodGroupReset"

	// EventReasonMaybeNoGangScheduler is a soft Warning fired the first
	// time a multi-pod Instance's PodGroup is created under a pod
	// template whose `spec.schedulerName` is unset or equals the
	// upstream default ("default-scheduler"). A stock kube-scheduler
	// does NOT read scheduling.x-k8s.io/v1alpha1 PodGroup objects, so
	// the gang contract degrades to per-pod scheduling silently.
	// Operators install scheduler-plugins as a secondary scheduler
	// (`scheduler-plugins-scheduler`) or as a default-scheduler plugin
	// (in which case the warning is a false positive the controller
	// can't detect from inside the cluster). A standing warning: announced
	// once per Instance incarnation on the Instance's own row
	// (status.Announce), whatever attempt the row is on.
	EventReasonMaybeNoGangScheduler EventReason = "MaybeNoGangScheduler"

	// EventReasonGangSplitRisk is a soft Warning fired the first time a
	// multi-node gang WORKER pod is created with no co-location
	// podAffinity at all — neither an OME-injected topologyKey term nor a
	// user-declared one. Such a gang may schedule across separate
	// network / NVLink / TPU topology domains, which breaks the
	// tightly-coupled collectives a multi-node runtime needs (NCCL/RCCL/
	// NIXL all-reduce, multi-host TPU sessions). The operator sets
	// engine.topologyKey / decoder.topologyKey (e.g. a NVLink/RDMA domain
	// label, or the GKE TPU topology label) or declares a worker
	// podAffinity. Advisory only — never blocks the create. A standing
	// warning: announced once per Instance incarnation on the Instance's
	// own row (status.Announce), whatever attempt the row is on.
	EventReasonGangSplitRisk EventReason = "GangSplitRisk"
)
