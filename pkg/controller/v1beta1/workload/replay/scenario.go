package replay

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/podimage"
	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// ClockAdvance moves the clock between observations in a walk.
const ClockAdvance = "clock.advance"

// NodeRecovered stages a cluster observation shared by every pod on a node.
const NodeRecovered = "node.recovered"

const nodeUncordoned = "node.uncordoned"

// ReplicaScale stages an outside writer's patch of the replica's /scale subresource.
const ReplicaScale = "replica.scale"

// PairingProtocolEdit stages the service's protocol as projected onto one replica.
const PairingProtocolEdit = "spec.pairingProtocol"

// DefaultRunner is the Runner name of a single-pod Instance, and the
// value a pod reference omitting the field resolves to.
const DefaultRunner = "default"

// RunnerLeader and RunnerWorker are the Runner names of a multi-pod
// Instance. The plan splits an Instance into one leader and the worker
// count the scenario asks for.
const (
	RunnerLeader = "leader"
	RunnerWorker = "worker"
)

// Vocabulary lists the event ids, variants, arrows and cells that a walk may name.
// The driver also accepts clock advances, observations that a node recovered or its cordon ended,
// writes of a replica's scale and writes of one pod's image.
type Vocabulary struct {
	// Events maps an event id to its declared variants. An id present
	// with no variants accepts only the unqualified form.
	Events map[string][]string
	// Arrows is the set of transition ids.
	Arrows map[string]struct{}
	// Cells is the set of canonical grid cell ids.
	Cells map[string]struct{}
}

// Scenario is one replayable timeline: the table coordinates it claims to
// drive, the state the engine starts from, and the ticks it is driven
// through.
type Scenario struct {
	// Scenario names the run. By convention it is the id of the arrow the
	// run is written for; a name that starts with "T-" is checked against
	// the table's transitions.
	Scenario string `json:"scenario"`
	// Arrows lists every transition the run drives, including the one the
	// scenario is named for. A run that drives no transition — a hold
	// parking a deadline, an ignored event — cites cells instead.
	Arrows []string `json:"arrows,omitempty"`
	// Cells lists the canonical grid cell ids the run drives.
	Cells []string `json:"cells,omitempty"`
	// Intentional records why a golden change is expected, for the review
	// rule that an unexplained golden diff is a defect.
	Intentional string  `json:"intentional,omitempty"`
	Initial     Initial `json:"initial"`
	Timeline    []Tick  `json:"timeline"`
}

// Initial is the state the first tick observes.
type Initial struct {
	Spec   SpecState   `json:"spec"`
	Config ConfigState `json:"config,omitempty"`
	// Runtime supplies the scheduler before the service projects the component.
	Runtime RuntimeState `json:"runtime,omitzero"`
	// CurrentRevision is the revision the owner reports as fully rolled
	// out when the run starts, as a revision name (see RowSpec). Empty
	// reads as the revision the initial spec renders.
	CurrentRevision string `json:"currentRevision,omitempty"`
	// RevisionsWithoutWidth mints the revisions the run starts on without a
	// worker count, so a run can begin on a revision that records no width.
	RevisionsWithoutWidth bool      `json:"revisionsWithoutWidth,omitempty"`
	Rows                  []RowSpec `json:"rows,omitempty"`
	Pods                  []PodSpec `json:"pods,omitempty"`
	// RetryBlocks seeds the owner's per-revision retry authority.
	RetryBlocks []RetryBlockSpec `json:"retryBlocks,omitempty"`
	// Migrations seeds the owner's status.migrations records, which a
	// seeded Migrate operation resumes from.
	Migrations []MigrationSpec `json:"migrations,omitempty"`
	// Quota is the namespace's ResourceQuota on the pod count, enforced
	// for the whole run the way admission enforces one: every pod standing
	// in the cluster counts against it, a create past it is refused in the
	// apiserver's words, and the engine reads it where it would read a
	// real one. The pods a scenario seeds are the driver's own hand and
	// are never refused.
	Quota *QuotaSpec `json:"quota,omitempty"`
	// Nodes supplies the cluster's starting nodes and taints. The scheduler
	// checks new placements and leaves pods already running on their nodes.
	Nodes []NodeSpec `json:"nodes,omitempty"`
}

// RuntimeState supplies the runtime settings the service projects onto its replica.
type RuntimeState struct {
	SchedulerName string `json:"schedulerName,omitempty"`
}

// QuotaSpec is the pod count a scenario's namespace quota admits.
type QuotaSpec struct {
	Pods int32 `json:"pods"`
}

// NodeSpec describes a node when the walk starts.
type NodeSpec struct {
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels,omitempty"`
	Taints []corev1.Taint    `json:"taints,omitempty"`
}

// SpecState is the part of the owner spec a scenario edits. It is the
// driver's mutable copy: every tick rebuilds the plan and the target
// revision from it, so a spec event is a field write and nothing more.
type SpecState struct {
	Component       string `json:"component,omitempty"`
	Replicas        int32  `json:"replicas"`
	Strategy        string `json:"strategy,omitempty"`
	RestartPolicy   string `json:"restartPolicy,omitempty"`
	MinReadySeconds int32  `json:"minReadySeconds,omitempty"`
	// Image is the single container image of the rendered pod template.
	// A spec.revision event rewrites it, which mints a new revision the
	// way an ordinary template edit does.
	Image string `json:"image,omitempty"`
	// PairingProtocol is the token the service projected onto this replica.
	PairingProtocol *string `json:"pairingProtocol,omitempty"`
	// ContainerName names the single container of the rendered pod
	// template, overriding the fixture default. The restart trigger reads
	// restart evidence off the runner container alone, and identifies it
	// by the name production renders it under, so a scenario driving a
	// container restart has to render that name.
	ContainerName string `json:"containerName,omitempty"`
	// Ports are the runner's declared ports. The service controller publishes
	// a routing Service for each observed revision with a serving port.
	Ports []corev1.ContainerPort `json:"ports,omitempty"`
	// TerminationGracePeriodSeconds is the termination grace of the rendered
	// pod template: how long a deleted pod may take to stop before its
	// kubelet sends SIGKILL. Unset renders none, and a deleted pod is then
	// past its deletion time from the instant of the request.
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
	// Env is the environment the rendered container carries. It is part
	// of the pod template and therefore of the revision, and unlike the
	// image it is not an in-place-eligible diff — which is what makes an
	// InPlaceOnly rejection reachable.
	Env map[string]string `json:"env,omitempty"`
	// Workers with their own image or environment keep those fields when the leader changes.
	WorkerImage string            `json:"workerImage,omitempty"`
	WorkerEnv   map[string]string `json:"workerEnv,omitempty"`
	// ReadinessProbe belongs to the single runner or the gang leader.
	ReadinessProbe *corev1.Probe `json:"readinessProbe,omitempty"`
	// WorkerReadinessProbe is the effective probe on every worker in the gang.
	WorkerReadinessProbe *corev1.Probe `json:"workerReadinessProbe,omitempty"`
	// Requests are the resource requests the rendered container carries, by
	// resource name, each an amount such as "4" or "8Gi". They are part of
	// the pod template and therefore of the revision. A scenario that sets
	// none renders a container that asks for nothing.
	Requests map[string]string `json:"requests,omitempty"`
	// PodLabels and PodAnnotations are the pod template's own metadata.
	// They are hashed into the revision except for the keys the hasher
	// derives rather than reads as intent, which is what makes an
	// annotation-only edit reachable.
	PodLabels      map[string]string `json:"podLabels,omitempty"`
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`
	// MaxUnavailable and MaxSurge are the rolling-update budgets, as an
	// int-or-percent string ("1", "25%"). Empty leaves the engine default.
	MaxUnavailable string `json:"maxUnavailable,omitempty"`
	MaxSurge       string `json:"maxSurge,omitempty"`
	// Partition is rollingUpdate.partition, the user's own hold: Instances
	// below it keep their revision. Unset leaves the engine default.
	Partition *int32 `json:"partition,omitempty"`
	// CanaryPartition is the partition a canary step projects on the
	// Component (spec.pacing.partition), read ahead of the user's own.
	// Unset leaves no step hold.
	CanaryPartition *int32 `json:"canaryPartition,omitempty"`
	// LeaderGoneGracePeriod is lifecycle.leaderGoneGracePeriod, the
	// termination grace left to the workers of a multi-pod Instance that
	// are still terminating once its leader pod has gone. Unset leaves each
	// worker the grace it was deleted with.
	LeaderGoneGracePeriod string `json:"leaderGoneGracePeriod,omitempty"`
	// InstanceReadyTimeout bounds a newly created Instance becoming Ready
	// and is what an operation deadline is derived from.
	InstanceReadyTimeout string `json:"instanceReadyTimeout,omitempty"`
	MarkNotReady         *bool  `json:"markNotReady,omitempty"`
	Paused               bool   `json:"paused,omitempty"`
	PauseFreeze          bool   `json:"pauseFreeze,omitempty"`
	// Workers is the per-Instance worker-pod count. A positive value
	// makes the Component multi-pod — one "leader" Runner and a "worker"
	// Runner of this size — which is the shape a gang is scheduled in.
	// A spec.gangWidth event rewrites it.
	Workers int32 `json:"workers,omitempty"`
	// TopologyKey is the node-label key a gang's workers are co-located
	// on. A multi-pod Component without one renders workers with no
	// co-location affinity, which the engine warns about once per
	// process — a one-shot a replay cannot reproduce, so a gang scenario
	// declares the key.
	TopologyKey string `json:"topologyKey,omitempty"`
	// SchedulerName is the scheduler the rendered pods ask for. A gang
	// announced to a Component whose pods name no gang-aware scheduler
	// draws a Warning the engine emits once per process, which a replay
	// cannot reproduce twice.
	SchedulerName string `json:"schedulerName,omitempty"`
	// GangScheduling advertises the scheduler-plugins PodGroup CRD as
	// installed, which is what makes a multi-pod Instance's PodGroup be
	// announced before its first member.
	GangScheduling bool `json:"gangScheduling,omitempty"`
	// MigrationMode is lifecycle.migrationPolicy.mode. Empty leaves the
	// engine default.
	MigrationMode string `json:"migrationMode,omitempty"`
}

// ConfigState carries the operator configuration the engine reads through
// ReconcileInput. Every field is explicit: the engine's unconfigured
// behavior differs from its configured behavior, and a scenario has to be
// able to pin either.
type ConfigState struct {
	RequeueOperation         string `json:"requeueOperation,omitempty"`
	RequeueGate              string `json:"requeueGate,omitempty"`
	ScaleDownRequeueInterval string `json:"scaleDownRequeueInterval,omitempty"`
	// ScaleDownPodBatchSize bounds one scale-down wave in pods, an integer
	// or a percent of the desired pods, as the manager's flag does; empty
	// leaves the wave unbounded.
	ScaleDownPodBatchSize string `json:"scaleDownPodBatchSize,omitempty"`
	StuckPodGrace         string `json:"stuckPodGrace,omitempty"`
	UnschedulableGrace    string `json:"unschedulableGrace,omitempty"`
	// GangDomainFullGrace is lifecycle.gangDomainFullGracePeriod, the shorter
	// grace for a gang held to a topology domain that cannot take it.
	// Unset leaves such a hold on UnschedulableGrace.
	GangDomainFullGrace string `json:"gangDomainFullGrace,omitempty"`
	// SchedulingRetry is lifecycle.schedulingRetry: the wait before a gang
	// pod left Pending with no node is written so the scheduler looks at
	// it again, and the cap on those writes. Unset never writes one.
	SchedulingRetry *SchedulingRetry `json:"schedulingRetry,omitempty"`
	// AbandonedReplacementGrace is lifecycle.abandonedReplacementGracePeriod,
	// the termination grace of a replacement abandoned before it served.
	// Unset leaves such a pod its own grace.
	AbandonedReplacementGrace string `json:"abandonedReplacementGrace,omitempty"`
	// GangRestartGrace is lifecycle.gangRestartGracePeriod, the termination
	// grace a Restart gives the old pods of a multi-pod Instance it
	// rebuilds. Unset leaves each pod its own grace.
	GangRestartGrace string       `json:"gangRestartGrace,omitempty"`
	UpdateRetry      *RetrySpec   `json:"updateRetry,omitempty"`
	ForceDelete      *ForceDelete `json:"forceDelete,omitempty"`
	// MigrationAudit bounds migration admission. Unset leaves the
	// engine unconfigured, which holds every request rather than
	// admitting it unbounded.
	MigrationAudit *MigrationAudit `json:"migrationAudit,omitempty"`
	// AutoMigrateBudget is lifecycle.autoMigrate.maxAttempts, the
	// per-Instance relocation budget the disposition spends. Unset
	// leaves the engine unconfigured, which never records a directive.
	AutoMigrateBudget int32 `json:"autoMigrateBudget,omitempty"`
	// TeardownDeadline is lifecycle.teardown.deadline, how long a deleted
	// owner may hold its finalizer with pods surviving before it is
	// released to background GC. Unset holds strictly.
	TeardownDeadline string `json:"teardownDeadline,omitempty"`
	// GroupMaxUnavailable limits drain-first starts against the serving
	// count and the number of starts the pass has already admitted.
	GroupMaxUnavailable string `json:"groupMaxUnavailable,omitempty"`
	// GroupMaxSurge limits extra Instances on this side of a rollout group.
	// A start counts the published surge rows and the starts in this pass.
	GroupMaxSurge string `json:"groupMaxSurge,omitempty"`
}

// MigrationAudit is the migration admission budget.
type MigrationAudit struct {
	MaxInFlight  int32  `json:"maxInFlight"`
	MaxPerWindow int32  `json:"maxPerWindow"`
	Window       string `json:"window"`
}

// RetrySpec is the retry ladder: the same-target update budget, which
// also paces a parked repair's re-arms.
type RetrySpec struct {
	MaxAttempts  int32   `json:"maxAttempts"`
	InitialDelay string  `json:"initialDelay"`
	MaxDelay     string  `json:"maxDelay"`
	Multiplier   float64 `json:"multiplier"`
}

// ForceDelete is the stuck-Terminating force-delete policy.
type ForceDelete struct {
	OverdueSlack             string `json:"overdueSlack"`
	NodeUnreachableThreshold string `json:"nodeUnreachableThreshold"`
}

// SchedulingRetry is lifecycle.schedulingRetry as a scenario writes it.
type SchedulingRetry struct {
	After       string `json:"after"`
	MaxAttempts int32  `json:"maxAttempts"`
}

// RowSpec seeds one persisted InstanceStatus, with or without an
// operation in flight. A revision field names a revision the way
// spec.rollbackTarget does: "current" is the revision the initial spec
// renders, and an image reference is the revision that image's template
// mints. A row carrying an operation must resolve to a state of the
// instance machine, which is checked when the run is built.
type RowSpec struct {
	Index           int32          `json:"index"`
	Incarnation     int64          `json:"incarnation,omitempty"`
	Phase           string         `json:"phase,omitempty"`
	RunningRevision string         `json:"runningRevision,omitempty"`
	TargetRevision  string         `json:"targetRevision,omitempty"`
	ActiveOrdinal   int32          `json:"activeOrdinal,omitempty"`
	ReadySince      string         `json:"readySince,omitempty"`
	Operation       *OperationSpec `json:"operation,omitempty"`
}

// OperationSpec seeds the operation a row carries when the run starts:
// the durable record of a destructive action the engine resumes from,
// as a controller restarted mid-operation would find it. Instants are
// offsets from the scenario start; a deadline left empty is derived from
// startedAt and the spec's instanceReadyTimeout, as the engine's own
// stamps derive it. A Failed row keeps its operation without a deadline
// or a placement wait, as the engine writes it, so a seed sets neither on
// one.
type OperationSpec struct {
	Type string `json:"type"`
	Step string `json:"step"`
	// TargetRevision is the revision the operation converges toward; an
	// Update operation defaults it to the row's targetRevision.
	TargetRevision string `json:"targetRevision,omitempty"`
	// Strategy is the update strategy pinned on the attempt. Left empty it
	// seeds the shape of a surge row persisted without a pin.
	Strategy string `json:"strategy,omitempty"`
	// SurgeIndex is the paired index: a gang surge's replacement, or the
	// other half of a migration pair.
	SurgeIndex *int32 `json:"surgeIndex,omitempty"`
	// RequestUUID keys a Migrate pin to its status.migrations record.
	RequestUUID    string `json:"requestUUID,omitempty"`
	Reason         string `json:"reason,omitempty"`
	Waiting        string `json:"waiting,omitempty"`
	RetryCount     int32  `json:"retryCount,omitempty"`
	StartedAt      string `json:"startedAt,omitempty"`
	LastProgressAt string `json:"lastProgressAt,omitempty"`
	Deadline       string `json:"deadline,omitempty"`
	// PlacementWaitSince seeds the attempt's recorded placement wait;
	// empty seeds none.
	PlacementWaitSince string `json:"placementWaitSince,omitempty"`
}

// MigrationSpec seeds one status.migrations record. A record with a surge
// index has been allocated and reads SurgePending unless the phase says
// otherwise; one without is a queued request and reads Accepted. The
// deadline is derived from startedAt and the spec's instanceReadyTimeout,
// as the request's acceptance derives it.
type MigrationSpec struct {
	// UUID identifies the record; empty numbers it in list order.
	UUID       string `json:"uuid,omitempty"`
	Instance   int32  `json:"instance"`
	SurgeIndex *int32 `json:"surgeIndex,omitempty"`
	FromNode   string `json:"fromNode,omitempty"`
	Reason     string `json:"reason,omitempty"`
	Phase      string `json:"phase,omitempty"`
	Message    string `json:"message,omitempty"`
	StartedAt  string `json:"startedAt,omitempty"`
	// AllocatedAt is when the surge index was taken; empty reads as
	// startedAt for an allocated record.
	AllocatedAt string `json:"allocatedAt,omitempty"`
}

// PodSpec seeds one pod the engine observes at the first tick.
type PodSpec struct {
	Index       int32  `json:"index"`
	Runner      string `json:"runner,omitempty"`
	Ordinal     int32  `json:"ordinal,omitempty"`
	Incarnation int64  `json:"incarnation,omitempty"`
	// PreviousImage renders the pod from an older template, so it carries
	// a revision hash the current spec no longer targets. Empty renders
	// the pod on the revision the initial spec mints.
	PreviousImage string `json:"previousImage,omitempty"`
	// LabelImage names, by its image, the revision the pod's revision label
	// carries when that is not the template it runs: a pod left running one
	// revision under another's label. Empty labels the rendered revision.
	LabelImage      string `json:"labelImage,omitempty"`
	Node            string `json:"node,omitempty"`
	Phase           string `json:"phase,omitempty"`
	ContainersReady bool   `json:"containersReady,omitempty"`
	Ready           bool   `json:"ready,omitempty"`
	Serving         bool   `json:"serving,omitempty"`
	// Routed puts the pod in the headless Service's EndpointSlice as a
	// ready endpoint.
	Routed bool `json:"routed,omitempty"`
	// ReadyAt offsets the Ready condition's transition time from the
	// scenario start, so a minReadySeconds window can be seeded open.
	ReadyAt string `json:"readyAt,omitempty"`
	// Terminating seeds the pod with a deletion already issued and held
	// open by the driver, the way pod.terminating leaves it.
	Terminating bool `json:"terminating,omitempty"`
	// WaitForKubelet keeps the deleted pod visible while its kubelet finishes.
	// OME sees only finalizers that a controller put on the pod.
	WaitForKubelet bool `json:"waitForKubelet,omitempty"`
}

// RetryBlockSpec seeds one per-revision retry block.
type RetryBlockSpec struct {
	// Revision names the blocked revision, as the symbolic "current".
	Revision        string `json:"revision"`
	State           string `json:"state"`
	AttemptsStarted int32  `json:"attemptsStarted,omitempty"`
	NextRetryAt     string `json:"nextRetryAt,omitempty"`
	Reason          string `json:"reason,omitempty"`
}

// Tick is one reconcile: the events applied first, then exactly one call
// into workload.Reconcile.
type Tick struct {
	Tick   int             `json:"tick"`
	Events []TimelineEvent `json:"events,omitempty"`
	// StartConsults lists the answers of the service's group gate in this pass, in order.
	// An explicit empty list expects the workload to make no request.
	StartConsults []StartConsult `json:"startConsults,omitzero"`
	// Note is carried into the trace so a golden reads as a walk through
	// the table rather than a list of writes.
	Note string `json:"note,omitempty"`
}

// A StartConsult describes one request and the answer the service's group gave it.
// SourceIndex names a row running the revision the request leaves.
type StartConsult struct {
	SourceIndex int32   `json:"sourceIndex"`
	Strategy    string  `json:"strategy"`
	Surge       int32   `json:"surge,omitempty"`
	Unavailable int32   `json:"unavailable,omitempty"`
	UpdateRows  []int32 `json:"updateRows,omitempty"`
	Allow       bool    `json:"allow,omitempty"`
	Gate        string  `json:"gate,omitempty"`
	Reason      string  `json:"reason,omitempty"`
}

// TimelineEvent is one observation handed to the engine before a tick's
// reconcile. ID and Variant are the table's own event coordinates.
type TimelineEvent struct {
	ID      string
	Variant string
	Args    EventArgs
}

// EventArgs is the union of every event's parameters. Each event declares
// the subset it reads in eventArgKeys, and the parser rejects an event
// carrying anything outside that subset.
type EventArgs struct {
	// Nodes lists one node per gang member, in pod name order.
	Nodes                 []string `json:"nodes,omitempty"`
	ExpectAffinityRefusal bool     `json:"expectAffinityRefusal,omitempty"`
	// Pairing holds the protocol event's patch, including an explicit null.
	Pairing  *PairingProtocolPatch `json:"-"`
	Pod      *PodRef               `json:"pod,omitempty"`
	Node     string                `json:"node,omitempty"`
	Duration string                `json:"duration,omitempty"`
	// RunningFor dates the first observed run when a startup probe passes.
	RunningFor string `json:"runningFor,omitempty"`
	// ObserveReadinessGates reports whether a pod with healthy containers also satisfies its readiness gates.
	ObserveReadinessGates bool `json:"observeReadinessGates,omitempty"`
	// PublishEmptySlice is the first endpoint list for a version that has never served.
	PublishEmptySlice bool `json:"publishEmptySlice,omitempty"`
	// AfterRequest completes a pod deletion that the controller has requested.
	AfterRequest bool   `json:"afterRequest,omitempty"`
	Image        string `json:"image,omitempty"`
	UID          string `json:"uid,omitempty"`
	To           *int32 `json:"to,omitempty"`
	// Canary marks a spec.partition edit as the canary step's projected
	// partition rather than the user's rollingUpdate.partition.
	Canary    bool   `json:"canary,omitempty"`
	Count     int    `json:"count,omitempty"`
	Container string `json:"container,omitempty"`
	Message   string `json:"message,omitempty"`
	// Termination is how a pod.containerRestart shows the run that ended:
	// empty, the kubelet has published its termination beside the new
	// run's start; "unpublished", the pass reads the new run's start
	// before the kubelet has written the termination, so the last
	// termination state is left as it was.
	Termination string `json:"termination,omitempty"`
	// ExitMessage is the runtime's diagnostic on the last termination.
	ExitMessage string `json:"exitMessage,omitempty"`
	// ExitCode is the code the ended process returned, as the kubelet
	// reported it. Empty records the default for the exit's reason.
	ExitCode *int32 `json:"exitCode,omitempty"`
	// Env rewrites the rendered container's environment. It is the
	// template edit a spec.revision makes when the edit is not an image
	// rewrite.
	Env map[string]string `json:"env,omitempty"`
	// Requests rewrites the rendered container's resource requests. It is
	// the template edit a spec.revision makes when the template asks for
	// another amount of a resource.
	Requests map[string]string `json:"requests,omitempty"`
	// RenderedFrom says what moved the template on a spec.revision: empty,
	// a write of the replica's own spec, which moves its generation;
	// "runtime", an edit of the runtime a replica names (spec.runtimeRef)
	// and renders from, which moves the template and nothing else.
	RenderedFrom string `json:"renderedFrom,omitempty"`
	// Labels and Annotations rewrite the pod template's metadata: the
	// edit spec.annotationOnly makes, or, for an annotation the hasher
	// reads as intent, the template edit a spec.revision makes.
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
	// An explicit null removes the primary runner's probe. Omission keeps it.
	ReadinessProbe      *corev1.Probe `json:"readinessProbe,omitempty"`
	clearReadinessProbe bool
	// Verb and Resource scope an injected apiserver rejection; RetryAfter
	// is the delay a shedding apiserver suggests with it.
	Verb       string `json:"verb,omitempty"`
	Resource   string `json:"resource,omitempty"`
	RetryAfter string `json:"retryAfter,omitempty"`
	// Write is the ordinal, within the pass, of the owner status write an
	// api.conflict answers.
	Write int `json:"write,omitempty"`
	// Slack pushes the clock past a deadline rather than exactly onto it.
	// Required by the timer events: how far past a deadline an
	// observation lands is a property of the scenario, not a default the
	// harness is entitled to invent.
	Slack string `json:"slack,omitempty"`
	// LeaseWait is how long the new manager waits for the leader
	// Lease before its first pass; ctrl.crash moves the clock by it.
	LeaseWait string `json:"leaseWait,omitempty"`
	// Strategy is the new lifecycle.updateStrategy type of a spec.strategy
	// edit. MaxSurge and MaxUnavailable are its new rollingUpdate budgets,
	// spelled as the owner spec spells them: a count or a percent. An edit
	// names the type, one budget, or any of the three together.
	Strategy       string `json:"strategy,omitempty"`
	MaxSurge       string `json:"maxSurge,omitempty"`
	MaxUnavailable string `json:"maxUnavailable,omitempty"`
	// Instance names the Instance index a migration request is made
	// against.
	Instance *int32 `json:"instance,omitempty"`
	// FromNode is the node a migration request moves its source off.
	FromNode string `json:"fromNode,omitempty"`
	// UUID identifies a migration request. Empty numbers the request in
	// the order the scenario makes them.
	UUID string `json:"uuid,omitempty"`
	// Reason names a migration cause or the container exit observed at the start of a wait.
	Reason string `json:"reason,omitempty"`
	// Value is the new setting of the lifecycle knob a spec.policyTuning
	// edit rewrites, spelled as the owner spec spells it.
	Value string `json:"value,omitempty"`
	// Config is the new value of the operator-configuration knob a
	// config.changed edit rewrites: the knob's whole field group, so a
	// group left empty clears the knob.
	Config *ConfigState `json:"config,omitempty"`
}

// PodRef addresses one pod by the coordinates its stable name is built
// from.
type PodRef struct {
	Index   int32  `json:"index"`
	Runner  string `json:"runner,omitempty"`
	Ordinal int32  `json:"ordinal,omitempty"`
}

// RunnerName resolves the Runner, defaulting to the single-pod Runner.
func (p PodRef) RunnerName() string {
	if p.Runner == "" {
		return DefaultRunner
	}
	return p.Runner
}

// UnmarshalJSON reads one event key with a null body, a duration string or named arguments.
func (e *TimelineEvent) UnmarshalJSON(data []byte) error {
	key, body, err := decodeEventEntry(data)
	if err != nil {
		return err
	}
	id, variant, err := splitEventKey(key)
	if err != nil {
		return err
	}
	e.ID, e.Variant = id, variant
	if len(body) == 0 || string(body) == "null" {
		return nil
	}
	var duration string
	if err := json.Unmarshal(body, &duration); err == nil {
		e.Args.Duration = duration
		return nil
	}
	return e.decodeArgumentObject(key, body)
}

// decodeEventEntry requires one key to name the event its body belongs to.
func decodeEventEntry(data []byte) (string, json.RawMessage, error) {
	var entry map[string]json.RawMessage
	if err := json.Unmarshal(data, &entry); err != nil {
		return "", nil, fmt.Errorf("event: expected a one-key mapping: %w", err)
	}
	if len(entry) == 1 {
		for key, body := range entry {
			return key, body, nil
		}
	}
	return "", nil, fmt.Errorf("event: expected exactly one key, got %d", len(entry))
}

// decodeArgumentObject checks every argument name before writing any of the values.
func (e *TimelineEvent) decodeArgumentObject(key string, body json.RawMessage) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return fmt.Errorf("event %s: %w", key, err)
	}
	allowed := eventArgKeys[e.ID]
	for name := range fields {
		if !contains(allowed, name) {
			return fmt.Errorf("event %s: argument %q is not one of %s", key, name, strings.Join(allowed, ", "))
		}
	}
	if err := e.decodeArgumentFields(body, fields); err != nil {
		return fmt.Errorf("event %s: %w", key, err)
	}
	return nil
}

// decodeArgumentFields distinguishes an explicit null from an omitted protocol or probe.
func (e *TimelineEvent) decodeArgumentFields(body json.RawMessage, fields map[string]json.RawMessage) error {
	if e.ID == PairingProtocolEdit {
		if fields["protocol"] == nil {
			return nil
		}
		return json.Unmarshal(body, &e.Args.Pairing)
	}
	if err := json.Unmarshal(body, &e.Args); err != nil {
		return err
	}
	e.Args.clearReadinessProbe = string(fields["readinessProbe"]) == "null"
	return nil
}

// eventArgKeys is the argument each event reads. An event absent from the
// map takes no arguments.
var eventArgKeys = map[string][]string{
	placeGang:                  {"instance", "nodes", "expectAffinityRefusal"},
	podimage.Event:             {"pod", "image", "uid"},
	imageRestarted:             {"pod", "image", "uid"},
	ClockAdvance:               {"duration"},
	PairingProtocolEdit:        {"protocol", "annotations"},
	NodeRecovered:              {"node"},
	nodeUncordoned:             {"node"},
	"pod.scheduled":            {"pod", "message"},
	"pod.containersReady":      {"pod", "runningFor", "observeReadinessGates"},
	"pod.containersNotReady":   {"pod"},
	"pod.ready":                {"pod"},
	"pod.servingOn":            {"pod"},
	"pod.servingOff":           {"pod"},
	"pod.terminating":          {"pod"},
	"pod.stuckTerminating":     {"pod"},
	"pod.deleted":              {"pod", "afterRequest"},
	"pod.uidRotated":           {"pod"},
	"pod.phaseTerminal":        {"pod"},
	"pod.admissionRejected":    {"pod", "resource", "message"},
	podRefusalStatus:           {"pod", "resource", "message", "uid"},
	"pod.evicted":              {"pod", "message"},
	"pod.nodeLost":             {"pod"},
	"pod.waiting":              {"pod", "container", "message", "reason", "exitMessage", "exitCode"},
	"pod.unschedulable":        {"pod"},
	"pod.schedulingGated":      {"pod"},
	"pod.admitted":             {"pod"},
	"pod.containerRestart":     {"pod", "container", "message", "termination", "exitMessage", "exitCode"},
	"pod.causeRemoved":         {"pod"},
	"pod.runningNotReady":      {"pod", "slack"},
	"endpoint.rotationIn":      {"pod"},
	"endpoint.rotationOut":     {"pod", "publishEmptySlice"},
	"api.quotaDenied":          {"verb", "resource", "count"},
	"api.invalid":              {"verb", "resource", "count"},
	"api.notFound":             {"verb", "resource", "count"},
	"api.alreadyExists":        {"verb", "resource", "count"},
	"api.throttled":            {"verb", "resource", "count", "retryAfter"},
	"api.namespaceTerminating": {"verb", "resource", "count"},
	"api.conflict":             {"verb", "resource", "count", "write"},
	"api.admissionUnavailable": {"verb", "resource", "count"},
	"spec.revision":            {"image", "env", "requests", "annotations", "readinessProbe", "renderedFrom"},
	"spec.annotationOnly":      {"labels", "annotations"},
	"spec.strategy":            {"strategy", "maxSurge", "maxUnavailable"},
	"spec.replicasUp":          {"to"},
	"spec.replicasDown":        {"to"},
	ReplicaScale:               {"to"},
	"spec.gangWidth":           {"to"},
	"spec.partition":           {"to", "canary"},
	"spec.rollbackTarget":      {"image"},
	"gate.deny":                {"pod", "message"},
	"gate.allow":               {"pod"},
	"spec.policyTuning":        {"value"},
	"spec.migrateRequest":      {"instance", "fromNode", "uuid", "reason"},
	"pod.nodeCordoned":         {"pod"},
	"config.changed":           {"config"},
	"gang.podGroup":            {"instance"},
	"timer.operationDeadline":  {"slack"},
	"timer.minReady":           {"slack"},
	"timer.expectationsTTL":    {"slack"},
	"ctrl.crash":               {"leaseWait"},
	"timer.stuckPodGrace":      {"slack"},
	"timer.retryAt":            {"slack"},
	"timer.repairRetry":        {"slack"},
	"timer.migrationDeadline":  {"slack"},
	"timer.forceDelete":        {"slack"},
	"timer.teardownDeadline":   {"slack"},
}

// Key renders the event the way a timeline and a trace both spell it.
func (e TimelineEvent) Key() string {
	if e.Variant == "" {
		return e.ID
	}
	return e.ID + "[" + e.Variant + "]"
}

func splitEventKey(key string) (id, variant string, err error) {
	open := strings.IndexByte(key, '[')
	if open < 0 {
		return key, "", nil
	}
	if !strings.HasSuffix(key, "]") {
		return "", "", fmt.Errorf("event %q: unterminated variant", key)
	}
	return key[:open], key[open+1 : len(key)-1], nil
}

// restartPolicies are the restart policy words the API admits. The
// loader refuses any other word, so a typo fails at load instead of
// reaching the engine as a policy it does not know.
var restartPolicies = []types.RestartPolicy{
	types.RestartPolicyNone,
	types.RestartPolicyRecreateInstance,
}

// validRestartPolicy tells whether a scenario's restart policy word is
// one the API admits. Empty is unset, which the engine reads as its
// default.
func validRestartPolicy(word string) bool {
	return word == "" || slices.Contains(restartPolicies, types.RestartPolicy(word))
}

// Parse decodes one scenario and checks it against the table. Unknown
// YAML fields are rejected so a mistyped key fails loudly rather than
// silently changing nothing.
func Parse(data []byte, vocab Vocabulary) (*Scenario, error) {
	s := &Scenario{}
	if err := yaml.UnmarshalStrict(data, s); err != nil {
		return nil, fmt.Errorf("replay: parse scenario: %w", err)
	}
	if err := s.validate(vocab); err != nil {
		return nil, err
	}
	return s, nil
}

// validate reports the first error in the scenario header, starting settings, citations or ticks.
func (s *Scenario) validate(vocabulary Vocabulary) error {
	if err := s.validateHeader(); err != nil {
		return err
	}
	if err := s.validateInitialSpec(); err != nil {
		return err
	}
	if err := s.validateCitations(vocabulary); err != nil {
		return err
	}
	for i, tick := range s.Timeline {
		if err := s.validateTick(tick, i+1, vocabulary); err != nil {
			return err
		}
	}
	return nil
}

// validateHeader requires a name, at least one citation and at least one tick.
func (s *Scenario) validateHeader() error {
	if s.Scenario == "" {
		return fmt.Errorf("replay: scenario has no name")
	}
	if len(s.Arrows) == 0 && len(s.Cells) == 0 {
		return fmt.Errorf("replay: %s: cites neither an arrow nor a cell", s.Scenario)
	}
	if len(s.Timeline) == 0 {
		return fmt.Errorf("replay: %s: empty timeline", s.Scenario)
	}
	return nil
}

// validateInitialSpec checks the starting resource amounts and restart policy.
func (s *Scenario) validateInitialSpec() error {
	if err := validRequests(s.Initial.Spec.Requests); err != nil {
		return fmt.Errorf("replay: %s: initial.spec.requests: %w", s.Scenario, err)
	}
	if !validRestartPolicy(s.Initial.Spec.RestartPolicy) {
		return fmt.Errorf("replay: %s: initial.spec.restartPolicy: policy %q is not one of %v", s.Scenario, s.Initial.Spec.RestartPolicy, restartPolicies)
	}
	return nil
}

// validateCitations checks listed arrows first, then an arrow used as the name, then the cells.
func (s *Scenario) validateCitations(vocabulary Vocabulary) error {
	if arrow, missing := firstUnlistedCitation(s.Arrows, vocabulary.Arrows); missing {
		return fmt.Errorf("replay: %s: arrow %q is not in the table", s.Scenario, arrow)
	}
	if vocabulary.Arrows != nil && strings.HasPrefix(s.Scenario, "T-") {
		if _, ok := vocabulary.Arrows[s.Scenario]; !ok {
			return fmt.Errorf("replay: %s: scenario name reads as an arrow but is not in the table", s.Scenario)
		}
	}
	if cell, missing := firstUnlistedCitation(s.Cells, vocabulary.Cells); missing {
		return fmt.Errorf("replay: %s: cell %q is not in the grid", s.Scenario, cell)
	}
	return nil
}

// firstUnlistedCitation reads names in scenario order when the vocabulary supplies a table.
func firstUnlistedCitation(names []string, table map[string]struct{}) (string, bool) {
	if table == nil {
		return "", false
	}
	for _, name := range names {
		if _, ok := table[name]; !ok {
			return name, true
		}
	}
	return "", false
}

// validateTick checks the tick number before checking its events in file order.
func (s *Scenario) validateTick(tick Tick, position int, vocabulary Vocabulary) error {
	if tick.Tick != position {
		return fmt.Errorf("replay: %s: timeline entry %d declares tick %d; ticks are consecutive from 1", s.Scenario, position, tick.Tick)
	}
	for _, event := range tick.Events {
		if err := validateEvent(s.Scenario, tick.Tick, event, vocabulary); err != nil {
			return err
		}
	}
	return nil
}

// validateEvent checks events built into the driver directly. Other events follow the supplied table.
func validateEvent(scenario string, tick int, event TimelineEvent, vocabulary Vocabulary) error {
	switch event.ID {
	case imageRestarted:
		return validateImageRestart(event)
	case placeGang:
		return validateGangPlacement(scenario, tick, event)
	case podRefusalStatus, podimage.Event:
		if err := validatePodRefusalOrImageEdit(event); err != nil {
			return fmt.Errorf("%s tick %d: %w", scenario, tick, err)
		}
		return nil
	case PairingProtocolEdit:
		return validateProtocolEvent(event)
	case NodeRecovered, nodeUncordoned, ReplicaScale, ClockAdvance:
		return validateUnqualifiedEvent(scenario, tick, event)
	case "spec.policyTuning":
		if err := validatePolicyTuning(scenario, tick, event); err != nil {
			return err
		}
	}
	return validateDeclaredEvent(scenario, tick, event, vocabulary)
}

// validateGangPlacement requires an instance index and enough nodes for a leader and a worker.
func validateGangPlacement(scenario string, tick int, event TimelineEvent) error {
	if event.Variant != "" || event.Args.Instance == nil || *event.Args.Instance < 0 || len(event.Args.Nodes) < 2 {
		return fmt.Errorf("%s tick %d: gang.place needs an instance and one node for each member", scenario, tick)
	}
	return nil
}

// Both events report a missing pod before they check the refusal reason or requested image.
func validatePodRefusalOrImageEdit(event TimelineEvent) error {
	if _, err := requirePod(event); err != nil {
		return err
	}
	if event.ID == podRefusalStatus {
		_, err := refusalReason(event)
		return err
	}
	return podimage.Validate(event.Variant, event.Args.Image)
}

// validateUnqualifiedEvent checks the required node, replica count or duration after ruling out a variant.
func validateUnqualifiedEvent(scenario string, tick int, event TimelineEvent) error {
	if event.Variant != "" {
		return fmt.Errorf("replay: %s tick %d: %s takes no variant", scenario, tick, event.ID)
	}
	switch event.ID {
	case NodeRecovered, nodeUncordoned:
		if event.Args.Node == "" {
			return fmt.Errorf("replay: %s tick %d: %s needs the name of the node", scenario, tick, event.ID)
		}
	case ReplicaScale:
		if event.Args.To == nil || *event.Args.To < 0 {
			return fmt.Errorf("replay: %s tick %d: %s takes only a nonnegative replica count in to", scenario, tick, ReplicaScale)
		}
	case ClockAdvance:
		if event.Args.Duration == "" {
			return fmt.Errorf("replay: %s tick %d: %s needs a duration", scenario, tick, ClockAdvance)
		}
	}
	return nil
}

// validateDeclaredEvent checks the table's name and variant before requiring a driver for the event.
func validateDeclaredEvent(scenario string, tick int, event TimelineEvent, vocabulary Vocabulary) error {
	if vocabulary.Events != nil {
		variants, declared := vocabulary.Events[event.ID]
		if !declared {
			return fmt.Errorf("replay: %s tick %d: event %q is not declared in the table", scenario, tick, event.ID)
		}
		if event.Variant != "" && !contains(variants, event.Variant) {
			return fmt.Errorf("replay: %s tick %d: event %s has no variant %q (declared: %s)",
				scenario, tick, event.ID, event.Variant, strings.Join(variants, ", "))
		}
	}
	if _, known := eventAppliers[event.ID]; !known {
		return fmt.Errorf("replay: %s tick %d: event %s is declared but the driver does not apply it", scenario, tick, event.ID)
	}
	return nil
}

// A restart policy edit must supply a value before the walk can run.
func validatePolicyTuning(scenario string, tick int, ev TimelineEvent) error {
	if ev.Variant != "restartPolicy" {
		return nil
	}
	if ev.Args.Value == "" {
		return fmt.Errorf("replay: %s tick %d: %s needs a value field set to one of %v", scenario, tick, ev.Key(), restartPolicies)
	}
	if !validRestartPolicy(ev.Args.Value) {
		return fmt.Errorf("replay: %s tick %d: spec.policyTuning[restartPolicy]: policy %q is not one of %v", scenario, tick, ev.Args.Value, restartPolicies)
	}
	return nil
}

func contains(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

// ParseDuration reads a scenario duration field. An empty string is the
// zero duration, which every caller treats as "unset".
func ParseDuration(field, value string) (time.Duration, error) {
	if value == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("replay: %s: %w", field, err)
	}
	return d, nil
}
