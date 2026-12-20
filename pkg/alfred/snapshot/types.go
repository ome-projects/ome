// Package snapshot builds Alfred's ClusterSnapshot: an immutable, in-memory
// model of the physical GPU layer — nodes and their GPU accounting, OME
// workloads broken into components and instances, model availability, and
// pending-pod pressure — captured once per loop and shared read-only across
// every policy.
package snapshot

import (
	"slices"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// ClusterSnapshot is the read surface every Alfred policy consumes. It is
// built once per observation pass and never mutated afterwards; policies that
// need hypothetical state derive a copy (see WithVirtualPending).
type ClusterSnapshot struct {
	// Timestamp is when the snapshot was built.
	Timestamp time.Time

	// Nodes indexes every node in the cluster by name, GPU-bearing or not
	// (GPU-less nodes carry TotalGPUs == 0 and are ignored by scoring).
	Nodes map[string]*Node

	// Workloads indexes every InferenceService by namespace/name.
	Workloads map[types.NamespacedName]*Workload

	// Models indexes model availability by ModelKey for every model
	// referenced by at least one workload.
	Models map[ModelKey]*ModelAvailability

	// PendingPods are unscheduled GPU-requesting pods, real and virtual
	// (a virtual entry is a blocked evacuation fed back by the engine).
	PendingPods []PendingPod

	// WaitingGangs are the gangs that found no room: see WaitingGang.
	WaitingGangs []WaitingGang
	// BeneficiaryMoves counts, by Candidate.Beneficiary, the moves the
	// engine requested in the last day. The engine fills it in.
	BeneficiaryMoves map[string]int
	// GPUQueuesRead is set when the snapshot was asked to record the Kueue
	// queue of GPU pods and to read what those queues could admit. Without
	// it a GPU pod that names no queue may still be in one. A queue that
	// could not be read admits nothing.
	GPUQueuesRead bool
	// TargetHoldoffs maps a required target, as "<topology key>=<value>",
	// to the instant a move may be planned into it again after a
	// replacement found no room there. The engine fills it in.
	TargetHoldoffs map[string]time.Time
	// PinnedRequests maps request UUIDs to target capacity still claimed,
	// including recently completed replacements while the pod cache catches up.
	// The engine fills it in from its journal.
	PinnedRequests map[string]PinnedRequest

	// OMENativeExecutor carries operator-configured migration API compatibility.
	// Its zero value disables execution. It does not establish executor liveness.
	OMENativeExecutor OMENativeExecutorState

	// Kueue is the admission headroom of Kueue's queues, read when a TPU pod
	// names one.
	Kueue KueueQuota

	// MoveHoldoffs maps each workload, by name and then InferenceService UID,
	// to the instant defragmentation may move it again after a failed move.
	// Build leaves it empty: the holdoffs live in the dispatch journal, and
	// the engine adds them with WithMoveHoldoffs.
	MoveHoldoffs map[types.NamespacedName]map[types.UID]time.Time
	// MoveHoldoffsUnknown is set when the engine could not read the
	// holdoffs, so an Instance that is held off may look movable.
	MoveHoldoffsUnknown bool
}

// WithMoveHoldoffs returns a copy of s with the given holdoffs. known is false
// when they could not be read.
func (s *ClusterSnapshot) WithMoveHoldoffs(holdoffs map[types.NamespacedName]map[types.UID]time.Time, known bool) *ClusterSnapshot {
	derived := *s
	derived.MoveHoldoffs = holdoffs
	derived.MoveHoldoffsUnknown = !known
	return &derived
}

// MoveHeldOff reports whether defragmentation must leave the workload alone
// at now after a failed move. uid is the observed InferenceService's UID; a
// holdoff applies only to the object whose move failed. An empty uid, from an
// observation without one, matches any object of that name.
func (s *ClusterSnapshot) MoveHeldOff(workload types.NamespacedName, uid types.UID, now time.Time) bool {
	for failedUID, until := range s.MoveHoldoffs[workload] {
		if (uid == "" || uid == failedUID) && now.Before(until) {
			return true
		}
	}
	return false
}

// OMENativeExecutorState retains the compatibility observation shape. Available
// means that the operator opted into the supported migration API version;
// RenewTime is retained for compatibility and is not a liveness signal.
type OMENativeExecutorState struct {
	Available   bool
	WireVersion string
	RenewTime   time.Time
	Reason      string
}

// ConfiguredExecutor is the executor state of migration requests of version
// the operator configured.
func ConfiguredExecutor(version string) OMENativeExecutorState {
	return OMENativeExecutorState{Available: true, WireVersion: version, Reason: "OperatorConfigured"}
}

// NodeHealthState is the placement-safety view of configured failure conditions.
type NodeHealthState string

const (
	NodeHealthClear     NodeHealthState = "Clear"
	NodeHealthUnhealthy NodeHealthState = "Unhealthy"
	NodeHealthUnknown   NodeHealthState = "Unknown"
	NodeHealthSuspect   NodeHealthState = "Suspect"
)

// NodeHealthObservation is reconstructed from the current Node conditions.
type NodeHealthObservation struct {
	State      NodeHealthState
	Conditions []NodeConditionObservation
	// SuspectUntil is non-nil only while State is NodeHealthSuspect.
	SuspectUntil *time.Time
}

// NodeConditionObservation retains configured failure evidence.
type NodeConditionObservation struct {
	Type               corev1.NodeConditionType
	Status             corev1.ConditionStatus
	LastTransitionTime time.Time
}

// NodeMaintenanceObservation retains the names of matching planned-work rules.
// It is independent of failure health and clears as soon as all rules stop matching.
type NodeMaintenanceObservation struct {
	Requested bool
	Triggers  []string
}

// Node is one node's physical GPU state plus the placement-relevant flags
// policies filter on.
type Node struct {
	Name string
	// UID distinguishes a recreated Node from its previous same-name object.
	UID types.UID

	// Labels is the node's label set, retained because model readiness,
	// spot detection, and PVC topology all resolve against it.
	Labels map[string]string

	// GPUPool is the hardware-pool key scoring partitions on (free L4s
	// must never mask H100 fragmentation). Derived from the node itself
	// via GPUPoolForNode — GPU product label, instance shape, or the GPU
	// resource name — never from AcceleratorClass.Status.Nodes, which is
	// a selection surface that shape-scoped classes (H100x1..x8) can all
	// claim without partitioning hardware. Empty only on GPU-less nodes.
	GPUPool string

	// GPUResource is the extended resource name this node exposes
	// (e.g. nvidia.com/gpu); empty when the node has no GPU resource.
	GPUResource string

	// TotalGPUs is the node's allocatable GPU count.
	TotalGPUs int64
	// AllocatedGPUs is the sum of GPU requests of non-terminal pods
	// bound to this node (OME-managed or not).
	AllocatedGPUs int64
	// FreeGPUs = TotalGPUs - AllocatedGPUs, floored at zero.
	FreeGPUs int64
	// TerminatingGPUs is the share of AllocatedGPUs held by pods with a
	// deletion timestamp — capacity that is about to free but must not be
	// treated as free yet.
	TerminatingGPUs int64

	// Health derives configured failure conditions and recovery quarantine.
	Health NodeHealthObservation
	// Maintenance observes independently configured planned-work signals.
	Maintenance NodeMaintenanceObservation
	// Cordoned mirrors spec.unschedulable.
	Cordoned bool
	// ScaleDownDisabled mirrors the cluster-autoscaler
	// scale-down-disabled annotation.
	ScaleDownDisabled bool
	// ScaleDownMarked is set when the cluster-autoscaler has tainted the
	// node for deletion (ToBeDeletedByClusterAutoscaler).
	ScaleDownMarked bool
	// Preemptible is set when the node matches a configured
	// spot/preemptible label.
	Preemptible bool
	// DefragmentationFence is the raw DefragmentationFenceAnnotation value:
	// the TPU defragmentation drain that cordoned this node. Empty when none.
	DefragmentationFence string
	// HoldCordon is set when an operator asks that a fenced node stay
	// cordoned after its drain ends (HoldCordonAnnotation).
	HoldCordon bool

	// NotReady reports that the node has no Ready condition that is True.
	NotReady bool
	// HardTaints are the node's NoSchedule and NoExecute taints.
	HardTaints []corev1.Taint

	// OMEPods retain OME-managed accelerator (GPU or TPU) occupancy,
	// including unresolved owner evidence. An ambiguous owner projects
	// multiple logical blockers here; AllocatedGPUs still counts the
	// physical Pod exactly once.
	OMEPods []PodInfo
	// OtherOccupants are non-OME accelerator pods (notebooks, batch jobs,
	// ...): their GPUs count against capacity, but they are never migration
	// candidates.
	OtherOccupants []PodInfo
}

// UnavailableAsTarget centralizes placement exclusions and fails closed for a
// missing node observation.
func (n *Node) UnavailableAsTarget() bool {
	return n == nil || n.Health.Quarantined() || n.Maintenance.Requested || n.Cordoned || n.ScaleDownMarked
}

// PodInfo is the slice of pod state the snapshot keeps per pod.
type PodInfo struct {
	Namespace string
	Name      string
	// UID fences a scheduling prediction against a same-name replacement Pod.
	UID  types.UID
	Node string
	// GPUs is the pod's GPU request.
	GPUs int64
	// TPUs is the pod's TPU chip request. TPU chips make the pod a node
	// occupant but never count toward GPU capacity.
	TPUs int64
	// Priority is the pod's resolved priority, zero when it has none. The
	// scheduler can preempt a pod for one of a higher priority.
	Priority int32
	// TPUSliceProvisioned reports that OME provisions this pod's TPU slice
	// per Instance (the ome.io/tpu-slice-provisioning pod annotation).
	TPUSliceProvisioned bool
	// NodeSelector is the pod's nodeSelector, retained for accelerator
	// pods: it limits the nodes a replacement may run on, and OME pins
	// slice-provisioned pods to their slice and topology through it.
	NodeSelector map[string]string
	// RequiredNodeAffinity is the pod's required node affinity, retained for
	// TPU pods only. A replacement keeps it, so free hosts must satisfy it.
	RequiredNodeAffinity *corev1.NodeSelector
	// KueueQueue is the LocalQueue, in the pod's namespace, that its
	// kueue.x-k8s.io/queue-name label names. Retained for TPU pods, and for
	// GPU pods when the snapshot reads GPU quota: a replacement needs quota
	// from it.
	KueueQueue string
	// Tolerations are the pod's tolerations, kept for accelerator pods.
	Tolerations []corev1.Toleration
	// NeverPreempts is set for a pod whose preemption policy is Never.
	NeverPreempts bool
	// Ready reports the pod Ready condition.
	Ready bool
	// Terminating reports a non-nil deletion timestamp.
	Terminating bool
	// StartTime is pod.status.startTime when set (drives the
	// authorship-blind placement cooldown).
	StartTime *time.Time
	// ISVC retains the raw label during workload validation; node occupancy
	// carries controller-owner-resolved identity when proven.
	ISVC types.NamespacedName
	// Component follows the same raw-evidence/canonical-occupancy distinction.
	Component v1beta1.ComponentType
	// ManagedBy is the ome.io/managed-by label value.
	ManagedBy string

	// OMENative identity labels retain both parsed values and whether each
	// label was present and valid. This lets checked joins distinguish a
	// missing label from a valid zero without retaining arbitrary payloads.
	InstanceIndex        int32
	InstanceIndexPresent bool
	InstanceIndexValid   bool
	Incarnation          int64
	IncarnationPresent   bool
	IncarnationValid     bool
	Runner               v1beta1.RunnerName
	RunnerPresent        bool
	RunnerValid          bool
	PodOrdinal           int32
	PodOrdinalPresent    bool
	PodOrdinalValid      bool

	// ControllerOwner* retain the sole controller reference. Valid requires an
	// ome/v1beta1 InferenceReplica with a nonempty name and UID; owner resolution
	// additionally matches the complete identity to an observed IR.
	ControllerOwnerUID        types.UID
	ControllerOwnerAPIVersion string
	ControllerOwnerKind       string
	ControllerOwnerName       string
	ControllerOwnerPresent    bool
	ControllerOwnerValid      bool
}

// HoldsAccelerators reports whether the pod requests GPUs or TPU chips, which
// is what makes it a node occupant.
func (p *PodInfo) HoldsAccelerators() bool {
	return p.GPUs > 0 || p.TPUs > 0
}

// Workload is one InferenceService with everything policies need to reason
// about moving it.
type Workload struct {
	NamespacedName types.NamespacedName

	// ISVC is the source object (read-only; shared with the informer
	// cache — never mutate).
	ISVC *v1beta1.InferenceService

	// Components maps component type to its resolved state; only
	// components present in the spec appear.
	Components map[v1beta1.ComponentType]*Component

	// ModelKey identifies the referenced model in Models; zero-valued
	// when the workload references no model.
	ModelKey ModelKey

	// Movable is the effective per-workload gate: the
	// alfred.ome.io/movable annotation when present, else the
	// cluster-wide default.
	Movable bool
	// Priority is alfred.ome.io/priority (default 0.5; lower = more
	// protected).
	Priority float64
	// CooldownOverride is alfred.ome.io/cooldown-minutes when set.
	CooldownOverride *time.Duration
	// TenantGroup is alfred.ome.io/tenant-group ("" = namespace-scoped).
	TenantGroup string
	// SpotPolicy is alfred.ome.io/spot-policy (avoid|migrate|ignore; ""
	// = cluster default).
	SpotPolicy string

	// LastMigration is the completion time of the newest terminal
	// authoritative InferenceReplica migration status (CompletedAt when set,
	// else StartedAt); it drives the per-workload cooldown.
	LastMigration *time.Time
	// ActiveMigrations are in-flight requests reconstructed from live request
	// annotations and non-terminal authoritative InferenceReplica statuses,
	// one per UUID.
	ActiveMigrations []InFlight
	// MalformedRequests maps request-annotation UUIDs that failed parse
	// or validation to the reason. The workload still carries a write the
	// executor must ack-reject, and the reporter can surface it; hiding
	// a corrupt request would make the workload look clean.
	MalformedRequests map[string]string
	// MigrationStateValid reports whether all bounded migration evidence was
	// internally consistent. False keeps the workload advisory/busy rather
	// than allowing incomplete status evidence to make it executable.
	MigrationStateValid bool
	// MigrationStateReason is a bounded, payload-free reason when migration
	// state is invalid.
	MigrationStateReason string
}

// Component is one component (engine/decoder/router) of a workload.
type Component struct {
	Type v1beta1.ComponentType
	// DeploymentMode is the resolved per-component mode (RawDeployment,
	// MultiNode, OMENative, ...), which determines the execution surface.
	DeploymentMode constants.DeploymentModeType
	// IR is the accepted read-only InferenceReplica source for an OMENative
	// component. It must never be mutated by snapshot consumers.
	IR *v1beta1.InferenceReplica
	// StatusFresh reports whether exactly one tuple-matching IR has the exact
	// parent controller identity and current observed generation.
	StatusFresh bool
	// ObservationValid reports structural agreement between the accepted IR
	// status and live Pods.
	ObservationValid bool
	// ObservationReason is a bounded, payload-free invalidity reason.
	ObservationReason string
	// Instances are the atomic units Alfred reasons about: one per pod
	// for RawDeployment; one per atomic group for multi-pod modes.
	Instances []*Instance
}

// Instance is the atomic migration unit: a single pod for RawDeployment, an
// atomic multi-pod group for MultiNode/OMENative.
type Instance struct {
	// Index is a stable ordinal within the component (pod-name order).
	Index int32
	// Incarnation and lifecycle fields are copied from checked IR status.
	Incarnation     int64
	Phase           v1beta1.OMENativeInstancePhase
	RunningRevision string
	TargetRevision  string
	Admitted        bool
	ActiveOrdinal   int32
	ServingPods     int32
	AvailablePods   int32
	Operation       *v1beta1.InstanceOperation
	DesiredPods     int32
	// StatusPods is the IR status row's reported PodCount.
	StatusPods int32
	// ObservedPods is the number of live Pods joined to this Instance.
	ObservedPods      int32
	ObservationValid  bool
	ObservationReason string
	// Pods are the member pods.
	Pods []PodInfo
	// NodesSet counts member pods per node.
	NodesSet map[string]int
	// TotalGPUs is the summed GPU request of all member pods — the
	// instance's surge footprint.
	TotalGPUs int64
	// TotalTPUs is the summed TPU chip request of all member pods. Surge
	// planning does not model TPU placement.
	TotalTPUs int64
	// ReadyPods counts members whose Ready condition is true.
	ReadyPods int32
}

// HoldsAccelerators reports whether any member pod requests GPUs or TPU chips.
func (i *Instance) HoldsAccelerators() bool {
	return i.TotalGPUs > 0 || i.TotalTPUs > 0
}

// InFlight is one in-flight migration touching a workload, reconstructed
// from cluster state (request annotations and non-terminal InferenceReplica
// status entries) so it survives Alfred leader failover.
type InFlight struct {
	UUID      string
	Component v1beta1.ComponentType
	// Instance is the source Instance index.
	Instance int32
	// Mode is empty while the request is annotation-only (the executor
	// fixes the mode at admission).
	Mode v1beta1.MigrationMode
	// Phase is empty while the request is annotation-only.
	Phase       v1beta1.MigrationPhase
	FromNode    string
	RequestedAt time.Time
	RequestedBy string
	// RequiredTarget is where the request confines the replacement, read
	// from the request or, once the executor accepted it, from the
	// migration's status. Nil leaves it free.
	RequiredTarget *MigrationTarget
	// SurgeInstance is the index of the replacement Instance once the
	// executor allocated one.
	SurgeInstance *int32
}

// PinnedRequest is what a requested move still claims.
type PinnedRequest struct {
	// Workload, Component and Instance name the Instance it moves.
	Workload  types.NamespacedName
	Component v1beta1.ComponentType
	Instance  int32
	// Target is the request's required target.
	Target MigrationTarget
	// Nodes is the number of nodes its replacement takes.
	Nodes int
}

// MigrationTarget names the nodes a replacement must land on: those whose
// label TopologyKey has one of Values.
type MigrationTarget struct {
	TopologyKey string
	Values      []string
}

// Model reference kinds for ModelKey.Kind.
const (
	ModelKindBaseModel        = "BaseModel"
	ModelKindClusterBaseModel = "ClusterBaseModel"
)

// ModelKey identifies a referenced model. Namespace is empty for
// ClusterBaseModel.
type ModelKey struct {
	Kind      string // ModelKindBaseModel | ModelKindClusterBaseModel
	Namespace string
	Name      string
}

// Zero reports whether the key is unset.
func (k ModelKey) Zero() bool { return k.Name == "" }

// Model storage backends.
const (
	// BackendPerNode models are downloaded per node by the model-agent;
	// readiness is per-node (node labels / Status.NodesReady).
	BackendPerNode = "PerNode"
	// BackendPVC models live on a PersistentVolume; there is no per-node
	// copy and readiness filtering must not apply — reachability is the
	// volume's CSI topology.
	BackendPVC = "PVC"
)

// ModelAvailability is the storage-aware answer to "where can this model's
// workloads run".
type ModelAvailability struct {
	Key     ModelKey
	Backend string

	// NodesReady lists nodes whose model-readiness label is Ready
	// (BackendPerNode only; derived from node labels, the same predicate
	// the scheduler enforces through the readiness nodeSelector).
	NodesReady []string

	// PVCAccessModes are the claim's access modes (BackendPVC only).
	PVCAccessModes []string
	// PVCTopologyNodes are the nodes satisfying the bound PV's node
	// affinity; nil means unconstrained (BackendPVC only).
	PVCTopologyNodes []string
	// VolumePinned is set for RWO/RWOP-backed models: the volume attaches
	// to one node at a time, so no surge-shaped mechanism can move the
	// workload — candidates degrade to advisory (VolumePinned).
	VolumePinned bool
	// ResolveError records why availability could not be resolved (e.g.
	// the model object or PVC is missing); policies treat the model as
	// having no feasible target and surface the reason.
	ResolveError string
}

// Tolerates reports whether the pod tolerates the taint.
func (p *PodInfo) Tolerates(taint corev1.Taint) bool { return Tolerates(p.Tolerations, taint) }

// Tolerates reports whether one of the tolerations tolerates the taint.
func Tolerates(tolerations []corev1.Toleration, taint corev1.Taint) bool {
	return slices.ContainsFunc(tolerations, func(t corev1.Toleration) bool { return t.ToleratesTaint(klog.Background(), &taint, true) })
}

// PendingPod is one unscheduled GPU demand, real or virtual.
type PendingPod struct {
	Namespace string
	Name      string
	// ISVC is the owning InferenceService (zero for non-OME pods).
	ISVC types.NamespacedName
	// GPUsNeeded is the pod's GPU request.
	GPUsNeeded int64
	// NodeSelector is the pod's nodeSelector, retained for pool
	// attribution.
	NodeSelector map[string]string
	// GPUPool is the demand's pool attribution; empty when the pod's
	// constraints match no single pool (counts toward every pool).
	GPUPool string
	// PendingSince is when the pod became unschedulable (drives
	// pending-pressure urgency).
	PendingSince time.Time
	// Virtual marks a blocked evacuation fed back by the engine rather
	// than a real pod.
	Virtual bool
	// Component, InstanceIndex and InstanceIndexValid name the OMENative
	// Instance the pod belongs to.
	Component          v1beta1.ComponentType
	InstanceIndex      int32
	InstanceIndexValid bool
	// RequiredNodeAffinity is the pod's required node affinity.
	RequiredNodeAffinity *corev1.NodeSelector
	// NeverPreempts is set for a pod whose preemption policy is Never.
	NeverPreempts bool
	// Priority is the pod's priority.
	Priority int32
	// Tolerations are the pod's tolerations.
	Tolerations []corev1.Toleration
	// WaitsForRoom is set for a pod that waits for room, as the function
	// WaitsForRoom defines it.
	WaitsForRoom bool
}

// WaitingGang is an Instance of several pods that the scheduler could not
// place for a while: every pod of it waits for room.
type WaitingGang struct {
	// Key names the gang: namespace/name/component/index.
	Key       string
	Workload  types.NamespacedName
	Component v1beta1.ComponentType
	Instance  int32
	// GPUPool is the hardware pool the gang asks for. It is empty when the
	// gang's constraints match no single pool.
	GPUPool string
	// Nodes is the number of whole nodes the gang needs.
	Nodes int
	// TopologyKey is the node label its component places a gang's pods
	// together by, or empty when the component names none.
	TopologyKey string
	// Scheduling holds the distinct node selectors, required node
	// affinities and tolerations of the gang's pods.
	Scheduling []PodScheduling
	// NeverPreempts is set when a pod of the gang never preempts.
	NeverPreempts bool
	// Priority is the lowest priority of the gang's pods.
	Priority int32
	// Since is when the first of its pods became unschedulable.
	Since time.Time
}

// WithVirtualPending derives a snapshot with extra virtual pending pods
// appended. The receiver is not modified; maps and slices other than
// PendingPods are shared, which is safe because snapshots are read-only by
// contract.
func (s *ClusterSnapshot) WithVirtualPending(virtual []PendingPod) *ClusterSnapshot {
	if len(virtual) == 0 {
		return s
	}
	derived := *s
	derived.PendingPods = make([]PendingPod, 0, len(s.PendingPods)+len(virtual))
	derived.PendingPods = append(derived.PendingPods, s.PendingPods...)
	derived.PendingPods = append(derived.PendingPods, virtual...)
	return &derived
}

// PoolNodes returns the GPU-bearing nodes of one hardware pool, in map order
// (callers needing determinism sort the result).
func (s *ClusterSnapshot) PoolNodes(pool string) []*Node {
	var nodes []*Node
	for _, n := range s.Nodes {
		if n.GPUPool == pool && n.TotalGPUs > 0 {
			nodes = append(nodes, n)
		}
	}
	return nodes
}

// GPUPools returns the sorted set of hardware pools that have at least one
// GPU-bearing node.
func (s *ClusterSnapshot) GPUPools() []string {
	seen := map[string]struct{}{}
	var pools []string
	for _, n := range s.Nodes {
		if n.TotalGPUs == 0 {
			continue
		}
		if _, ok := seen[n.GPUPool]; !ok {
			seen[n.GPUPool] = struct{}{}
			pools = append(pools, n.GPUPool)
		}
	}
	sort.Strings(pools)
	return pools
}
