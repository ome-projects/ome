// Package types holds the value types of the workload engine: the
// Instance row (InstanceStatus, InstanceOperation, InstanceTermination)
// and its enumerations, the policy shapes read off the spec (Lifecycle,
// UpdateStrategy, MigrationPolicy), the pass input (ReconcileInput: the
// row writers, gates and reporters one pass is handed), the desired spec
// and the observed state (WorkloadDesiredSpec, WorkloadObservedState),
// the plan (ComponentPlan, InstancePlan), the event reasons, the
// conditions and the pass-scoped sinks (APIPacing, PassWake,
// PromoteWindow, DrainHolds). It imports nothing in the tree, so every
// layer of the engine can read these types.
//
// Nothing here depends on the OME CRD API package. The row and policy
// types mirror their v1beta1 status types field for field; the
// v1beta1convert package converts between the two, and the
// InferenceReplica adapter (inferencereplica) wires those converters
// into its reconcile loop.
package types

import (
	"math"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// ComponentType identifies router | engine | decoder | encoder. String-mirrors
// the CRD ComponentType so the adapter conversion is a verbatim cast;
// the distinct Go type catches accidental cross-package coupling.
type ComponentType string

const (
	ComponentRouter  ComponentType = "router"
	ComponentEngine  ComponentType = "engine"
	ComponentDecoder ComponentType = "decoder"
	ComponentEncoder ComponentType = "encoder"
)

// InstancePhase is the per-Instance lifecycle phase. String-mirrors
// the CRD OMENativeInstancePhase.
type InstancePhase string

const (
	// InstancePhaseEmpty is the zero value used before the first
	// observation lands on a freshly-allocated InstanceStatus.
	InstancePhaseEmpty      InstancePhase = ""
	InstancePhasePending    InstancePhase = "Pending"
	InstancePhaseCreating   InstancePhase = "Creating"
	InstancePhaseReady      InstancePhase = "Ready"
	InstancePhaseUpdating   InstancePhase = "Updating"
	InstancePhaseRestarting InstancePhase = "Restarting"
	InstancePhaseMigrating  InstancePhase = "Migrating"
	InstancePhaseFailed     InstancePhase = "Failed"
	InstancePhaseDeleting   InstancePhase = "Deleting"
)

// TransientPhase reports whether the phase is an in-flight operation
// phase the InstanceReadyTimeout backstop bounds (Creating / Updating /
// Restarting / Migrating). Terminal phases (Ready / Failed / Deleting)
// and the empty zero value are not.
func TransientPhase(p InstancePhase) bool {
	switch p {
	case InstancePhaseCreating,
		InstancePhaseUpdating,
		InstancePhaseRestarting,
		InstancePhaseMigrating:
		return true
	default:
		return false
	}
}

// UpdateStrategyType is the rollout-mechanism selector. String-mirrors
// the CRD UpdateStrategyType; the distinct Go type catches accidental
// drift between workload-side dispatch logic and the v1beta1 enum.
type UpdateStrategyType string

const (
	// UpdateStrategySurgeThenDrain creates a new pod for the target
	// revision, waits for it to serve, then drains + deletes the old.
	UpdateStrategySurgeThenDrain UpdateStrategyType = "SurgeThenDrain"
	// UpdateStrategyRecreatePod always deletes pods and recreates them
	// at a bumped Incarnation.
	UpdateStrategyRecreatePod UpdateStrategyType = "RecreatePod"
	// UpdateStrategyInPlaceIfPossible tries image-patch in place; falls
	// through to recreate on non-image-only diffs.
	UpdateStrategyInPlaceIfPossible UpdateStrategyType = "InPlaceIfPossible"
	// UpdateStrategyInPlaceOnly image-patches in place when eligible;
	// errors otherwise.
	UpdateStrategyInPlaceOnly UpdateStrategyType = "InPlaceOnly"
)

// RestartPolicy is the Instance-group restart policy. String-mirrors
// the CRD InstanceRestartPolicy.
type RestartPolicy string

const (
	// RestartPolicyNone restarts only the failed pod; OMENative leaves
	// the Instance Phase=Ready and lets the kubelet recover in place.
	RestartPolicyNone RestartPolicy = "None"
	// RestartPolicyRecreateInstance drains, deletes, and recreates
	// every pod in the Instance at a bumped Incarnation.
	RestartPolicyRecreateInstance RestartPolicy = "RecreateInstanceOnPodRestart"
)

// MigrationMode is the migration disposition. String-mirrors the CRD
// MigrationPolicyMode.
type MigrationMode string

const (
	// MigrationModeAuto / MigrationModeSurge — operator may trigger
	// migration via the per-UUID annotation; controller drives the
	// surge cycle. Surge is a spelling alias for Auto.
	MigrationModeAuto  MigrationMode = "Auto"
	MigrationModeSurge MigrationMode = "Surge"
	// MigrationModeNever — controller refuses any migration;
	// annotations are ignored.
	MigrationModeNever MigrationMode = "Never"
)

// InstanceOperationType identifies the kind of an in-flight
// destructive operation against one Instance. String-mirrors the CRD
// InstanceOperationType.
type InstanceOperationType string

const (
	InstanceOperationCreate  InstanceOperationType = "Create"
	InstanceOperationUpdate  InstanceOperationType = "Update"
	InstanceOperationRestart InstanceOperationType = "Restart"
	InstanceOperationMigrate InstanceOperationType = "Migrate"
	InstanceOperationDelete  InstanceOperationType = "Delete"
)

// UpdateStepInPlace marks an Instance whose container images are being
// patched on the live pod at the same Incarnation and UID.
const UpdateStepInPlace = "InPlace"

// UpdateStepDrain marks an Instance running the recreate roll: one step
// spans draining and deleting the old incarnation, recreating at the
// next Incarnation, and the serving flip before promotion.
const UpdateStepDrain = "Drain"

// UpdateStepParked is the step of an Update attempt the escalation
// stopped: ended by its deadline or by a pod held in a waiting state past
// its grace while its own pod set still ran, kept on the row with
// Operation.Waiting naming the wait the next attempt stands behind. The
// step is the attempt's state, not a resume point: no pass drives it, and
// the roll opens a fresh attempt over it.
const UpdateStepParked = "Parked"

// RestartStepDrain is the one step of the Restart machine: draining and
// deleting the old incarnation, then recreating at the next one.
const RestartStepDrain = "Drain"

// DeleteStepDrain is the one step of the Delete machine: the Instance's
// pods leave rotation and drain, then they are deleted and the row removed.
const DeleteStepDrain = "Drain"

// MigrateStepCreateSurge is the one step of the Migrate machine, written on
// both rows of a move: the source keeps serving while its replacement is
// created on the target node, and the replacement is promoted once ready.
const MigrateStepCreateSurge = "CreateSurge"

// UpdateStepSurge marks the source Instance while a single-pod or gang
// SurgeThenDrain replacement is being created.
const UpdateStepSurge = "Surge"

// UpdateStepGangSurgeTarget is the InstanceOperation.Step marking the
// surge-target (replacement) Instance of an in-flight multi-pod (gang)
// SurgeThenDrain update. Lives here in the leaf types package so both the
// plan (root workload) and the ops dispatcher reference one canonical
// value. The gang SOURCE uses Step="Surge" so the surge budget counts it.
const UpdateStepGangSurgeTarget = "GangSurgeTarget"

// UpdateStepGangSurgeTargetCleanup marks a replacement gang whose terminal
// cleanup owns its Pods and PodGroup until the target row is removed.
const UpdateStepGangSurgeTargetCleanup = "GangSurgeTargetCleanup"

// UpdateStepSurgeDrain marks a SurgeThenDrain source whose replacement is
// ready and whose source pods are being drained.
const UpdateStepSurgeDrain = "SurgeDrain"

// UpdateStepSurgeDrainSettle is read as SurgeDrain and never written: a
// row carrying it is drain-confirmed, so the pass that observes it
// deletes the source and promotes.
const UpdateStepSurgeDrainSettle = "SurgeDrainSettle"

// InstanceOperation is the durable recovery anchor written before any
// destructive action against an Instance and cleared on completion.
// Mirrors the CRD InstanceOperation field-for-field.
type InstanceOperation struct {
	// ID is the idempotency key. Retries with the same ID are a no-op.
	ID string

	Type InstanceOperationType

	// Step is the fine-grained resume point within the operation: one of
	// the step constants the operation's machine writes (the UpdateStep*
	// and RestartStepDrain constants in this package; the create, migrate
	// and delete steps in the status package).
	Step string

	StartedAt metav1.Time
	// LastProgressAt is when the operation last advanced. Used for
	// stall detection.
	LastProgressAt metav1.Time
	// Deadline is the hard timeout for the current Step.
	Deadline metav1.Time
	// RetryCount counts the retries the operation has spent: the
	// terminal-pod recycles inside an attempt and, for a Restart, the
	// re-arms after it parked at Failed. The retry ladder indexes by it.
	RetryCount int32

	// TargetRevision is the ControllerRevision the operation is
	// converging toward.
	TargetRevision string

	// Reason names WHY the operation exists (restart trigger,
	// revision-roll cause). Written once at the start by the owning state
	// machine and part of the terminal-finalize identity tuple, so it
	// must not be reused for transient annotations.
	Reason string

	// Waiting names an EXTERNAL condition currently holding the operation
	// back, as a short token (see RejectionReason*). It comes and goes
	// while the operation runs — deliberately NOT part of the
	// terminal-finalize identity tuple, or a blip would read as the
	// operation being replaced.
	Waiting string

	// CapacityRefusedAt is when admission last refused one of the
	// operation's pod creates for lack of quota. The refusal is the
	// apiserver's answer to a call the create pass made, so no later pass
	// can read it off the cluster: the create site records it here, and
	// the hold pass converts it into the QuotaExceeded token. It is also
	// what the deadline park is anchored to, so the clock stops from the
	// refusal rather than from the pass that reports it.
	CapacityRefusedAt *metav1.Time

	// PlacementWaitSince is when the attempt started waiting for its pods
	// to be placed (holds/placementwait.go). The hold pass records it when
	// a node that stopped reporting holds a pod name the attempt needs. It
	// also records it when the scheduler refuses a pod whose PodScheduled
	// time may be its creation behind a queue's gate. The hold pass keeps it
	// while the attempt waits, even as the waiting pod changes. OME clears
	// it once every pod the attempt asks for runs on a node, or once the
	// attempt ends. The hold pass also clears it when a pod of the attempt
	// sits behind a scheduling gate while no other pod is refused or held by
	// a node that stopped reporting. The unschedulable grace is measured
	// from it when it is earlier than the unplaceable pod's own wait.
	PlacementWaitSince *metav1.Time

	// Strategy is the update strategy the operation runs under, pinned
	// when the operation opens and read in place of the live plan for as
	// long as it lives. UpdateStrategy is not part of the revision
	// payload, so an edit retargets nothing: the attempt keeps its
	// mechanism, and the edit reaches the Instance at its next admitted
	// attempt. Update-only.
	Strategy UpdateStrategyType

	// Migrate-only fields. The Operation is a pin: SurgeIndex correlates
	// the source/surge pair and RequestUUID keys the authoritative
	// status.migrations record.
	SurgeIndex  *int32
	RequestUUID string

	// FromNode / HintTargetNodes are never stamped (migration facts live
	// on the owner's status.migrations record) and have no readers; they
	// exist only so the CRD InstanceOperation mirror round-trips
	// already-stamped values unchanged. Do not add writers.
	FromNode        string
	HintTargetNodes []string
}

// InPlacePodWriteRefused records which in-place pod request Kubernetes refused.
const InPlacePodWriteRefused = "InPlacePodWriteRefused"

// InstanceStatus is the per-Instance status. Mirrors the CRD
// OMENativeInstanceStatus field-for-field; adapters round-trip between
// this type and the CRD type.
type InstanceStatus struct {
	// Index is the stable Instance ordinal. Values may be sparse
	// after surge migration.
	Index int32

	// Incarnation increments each time the Instance is recreated
	// (full recreate update, restart-on-loss). In-place updates do
	// not increment.
	Incarnation int64

	Phase InstancePhase

	// RunningRevision / TargetRevision are the ControllerRevision the
	// live pods are running and converging toward, respectively.
	RunningRevision string
	TargetRevision  string

	PodCount int32
	// ReadyPodCount counts pods reporting Ready=True.
	ReadyPodCount int32
	// ServingPodCount counts the Instance's pods that are Ready with
	// serving=True on the controller-managed readiness gate, a gang's
	// workers included. An Instance with no routable serving pod serves
	// nothing and publishes 0, whatever its workers read: a gang whose
	// leader is gone counts 0.
	ServingPodCount int32
	// AvailablePodCount counts Ready pods in rotation on the Component's
	// headless Service that, when MinReadySeconds is set, have been Ready
	// for at least that long.
	AvailablePodCount int32
	// ScheduledPodCount counts pods with Spec.NodeName set.
	ScheduledPodCount int32
	// Admitted reports that the Instance has pods and none remain behind an
	// admission scheduling gate.
	Admitted bool

	// NodesOccupied is the set of node names hosting pods of this
	// Instance.
	NodesOccupied []string

	Conditions []metav1.Condition

	// ReadySince is when the Instance last entered Ready, at whole
	// seconds, the precision the apiserver stores it with. It anchors
	// post-Ready failure detection: container restarts that finished
	// before this time belong to boot and are never restart triggers.
	ReadySince *metav1.Time

	// Operation is the durable record of an in-flight destructive
	// action against this Instance. Set before the action starts,
	// cleared after it completes.
	Operation *InstanceOperation

	// ActiveOrdinal identifies which of two pod-naming slots (0 or 1)
	// currently holds the canonical pod for this single-pod Instance.
	ActiveOrdinal int32

	// LastFailure preserves the container-termination diagnostics of the
	// pod whose failure (or stuck-pod escalation) last triggered a
	// recreate of this Instance. Survives the drain+recreate that deletes
	// the failing pod. Mirrors the CRD OMENativeInstanceStatus.LastFailure.
	LastFailure *InstanceTermination

	// Announced records the once-only messages already emitted for this
	// Instance, one entry per message: the event reason and the episode
	// it was emitted in. It is the dedup key for every warning that must
	// reach an operator once rather than once per pass. Mirrors the CRD
	// OMENativeInstanceStatus.Announced.
	Announced []string
}

// InstanceTermination captures the container-termination diagnostics of a
// pod that failed or was escalated. Mirrors the CRD InstanceTermination
// field-for-field; the v1beta1convert helpers round-trip it at the adapter
// boundary.
type InstanceTermination struct {
	// PodName is the name of the pod that failed or was escalated.
	PodName string

	// ContainerName is the container the diagnostics were read from.
	// Empty when only a pod-level signal was available.
	ContainerName string

	// Reason is the kubelet terminated- or waiting-state reason
	// (OOMKilled, Error, CrashLoopBackOff, ImagePullBackOff, ...), or
	// "PodFailed" when only the pod phase was available.
	Reason string

	// ExitCode is the container exit code when the signal came from a
	// terminated state; nil for a stuck waiting-state signal.
	ExitCode *int32

	// Message is the kubelet-supplied detail message, if any.
	Message string

	// Time is when OMENative recorded this termination.
	Time metav1.Time
}

// Key uniquely identifies one logical workload (a per-Component slice
// of an owner). Adapters populate every field; workload code reads
// them opaquely.
type Key struct {
	Namespace string
	Component ComponentType

	// OwnerName is the bare name of the workload's owner object
	// (ISVC.Name or IR.Name). workload composes pod / Service names
	// from this — never reaches back into OwnerObject for the field.
	OwnerName string
}

// AdapterPublished reads the row's published pod counters: how many
// pods the Instance has, and how many of them are available.
//
// Both are written only by the adapter's status publication, never by a
// pass, from the previous reconcile's pod observation; the replay driver
// runs the same publication after every pass and hands both counts to the
// next one. Reading them through one accessor is what marks a guard that
// trails the pods by one pass at every site. A row the caller has not
// observed publishes nothing.
func AdapterPublished(s *InstanceStatus) (pods, available int32) {
	if s == nil {
		return 0, 0
	}
	return s.PodCount, s.AvailablePodCount
}

// Lifecycle is the workload-owned mirror of the v1beta1 LifecycleSpec.
// Adapters project the CRD-shape lifecycle into this struct so the
// workload package can read it without importing v1beta1. Fields
// match the CRD field-for-field; nil pointers signal "unset, default
// at planning time".
type Lifecycle struct {
	// RestartPolicy is the per-Instance restart disposition. nil falls
	// back to the per-shape default (multi-pod → RecreateInstance,
	// single-pod → None) in BuildPlan.
	RestartPolicy *RestartPolicy

	// UpdateStrategy controls how OMENative rolls template changes
	// across the Component's Instances. nil falls back to defaults.
	UpdateStrategy *UpdateStrategy

	// ReadyPolicy controls how Instance-level readiness is aggregated
	// from the underlying pods. nil falls back to the per-shape default.
	ReadyPolicy *InstanceReadyPolicy

	// InstanceReadyTimeout is the wait ceiling on a newly-created
	// Instance becoming Ready. nil defers to the operator-configured
	// window (lifecycle.instanceReadyTimeout); when neither is set,
	// operations open with no deadline.
	InstanceReadyTimeout *metav1.Duration

	// LeaderGoneGracePeriod is the termination grace left to the worker
	// pods of a multi-pod Instance that are terminating once the
	// Instance's leader pod is gone. nil leaves every pod its own grace:
	// no operator-configured value stands in for it.
	LeaderGoneGracePeriod *metav1.Duration

	// MigrationPolicy controls whether and how OMENative honors a
	// migration request annotation for this Component. nil falls back
	// to the Auto default.
	MigrationPolicy *MigrationPolicy
}

// LeaderGoneGrace is LeaderGoneGracePeriod as a duration, and false when the
// field is unset or not above zero. Admission refuses a value that is not
// above zero, and one that reaches the engine all the same reads as unset,
// so this field never has a pod deleted with a grace of zero.
func (l Lifecycle) LeaderGoneGrace() (time.Duration, bool) {
	if l.LeaderGoneGracePeriod == nil || l.LeaderGoneGracePeriod.Duration <= 0 {
		return 0, false
	}
	return l.LeaderGoneGracePeriod.Duration, true
}

// LeaderGoneGraceSeconds is LeaderGoneGrace in whole seconds, the unit a
// pod's termination grace is counted in. A fraction of a second counts as a
// whole second, so no value above zero reads as a grace of zero.
func (l Lifecycle) LeaderGoneGraceSeconds() (int64, bool) {
	grace, set := l.LeaderGoneGrace()
	if !set {
		return 0, false
	}
	return int64(math.Ceil(grace.Seconds())), true
}

// UpdateStrategy is the workload-owned mirror of the v1beta1
// UpdateStrategy struct. Adapters project the CRD-shape strategy onto
// this struct so the workload package can read it without importing
// v1beta1.
type UpdateStrategy struct {
	// Type selects the rollout mechanism. Empty defaults to
	// SurgeThenDrain in BuildPlan.
	Type UpdateStrategyType

	// RollingUpdate paces the rollout across Instances of the
	// Component.
	RollingUpdate *RollingUpdate

	// InPlaceUpdateStrategy tunes lifecycle drain timing.
	InPlaceUpdateStrategy *InPlaceUpdateStrategy
}

// RollingUpdate paces rollout across Instances of one Component.
// Workload-owned mirror of v1beta1.RollingUpdate.
type RollingUpdate struct {
	// Partition holds back updates for Instances whose index is <
	// Partition. 0 (the default) updates all Instances.
	Partition *int32

	// MaxUnavailable is the maximum number of Instances (or percent
	// expression) allowed to be in a non-Ready state during the rollout.
	// nil falls back to the reconciler default. Mirrors
	// v1beta1.RollingUpdate.MaxUnavailable.
	MaxUnavailable *intstr.IntOrString

	// MaxSurge is the maximum number of extra Instances (or percent
	// expression) the rollout may create above the Component's desired
	// replica count during a rolling update. nil falls back to the
	// reconciler default. Mirrors v1beta1.RollingUpdate.MaxSurge.
	MaxSurge *intstr.IntOrString
}

// InPlaceUpdateStrategy tunes the per-pod in-place update sequence.
// Workload-owned mirror of v1beta1.InPlaceUpdateStrategy.
type InPlaceUpdateStrategy struct {
	// MarkNotReadyDuringLifecycle, when true, flips ome.io/serving=False
	// on the pod before the in-place mutation so EndpointSlice drains
	// traffic first.
	MarkNotReadyDuringLifecycle *bool
}

// InstanceReadyPolicy controls how Instance-level readiness is
// aggregated from the underlying pods. Workload-owned mirror of the
// v1beta1.InstanceReadyPolicy enum.
type InstanceReadyPolicy string

const (
	// InstanceReadyPolicyAllPodReady reports the Instance Ready only
	// when every pod has Ready=True. Default for multi-pod Instances.
	InstanceReadyPolicyAllPodReady InstanceReadyPolicy = "AllPodReady"
	// InstanceReadyPolicyNone disables Instance-level aggregation; pods
	// are reported individually. Default for single-pod Instances.
	InstanceReadyPolicyNone InstanceReadyPolicy = "None"
)

// MigrationPolicy controls whether and how OMENative honors a
// migration request annotation for this Component. Workload-owned
// mirror of v1beta1.MigrationPolicy.
type MigrationPolicy struct {
	// Mode selects the migration disposition. Empty defaults to Auto.
	Mode MigrationMode
}
