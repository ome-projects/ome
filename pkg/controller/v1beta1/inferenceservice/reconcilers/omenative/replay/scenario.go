package replay

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/podimage"
)

// ClockAdvance moves the injected clock between observations.
const ClockAdvance = "clock.advance"

// ReplicaScale stages an outside writer's patch of one replica's /scale subresource.
const ReplicaScale = "replica.scale"

// PeerServicesCreated stages the two Services a replica creates for each
// serving peer's target revision before it renders a pod. The component
// names the replica whose pass runs. Omitting it runs every member in order.
const PeerServicesCreated = "replica.peerServicesCreated"

// RecreateStarted records the replica's update before its old pod leaves.
const RecreateStarted = "member.recreateStarted"

// RecordSetBack is one more event id no machine declares: a write from
// outside the controller that puts a Component's rolled-out record back on
// the revision recorded before it, as a status restored from a backup or
// patched by hand reads. No pass produces it and no cell names the
// write; the cells a scenario cites are those of the record the next pass
// finds.
const RecordSetBack = "record.setBack"

// StrategyEdit and RestartPolicyEdit are two more event ids no machine
// declares: the operator's edit of one field of a Component's lifecycle
// block, the update strategy's type or the restart policy. The template
// does not move, so no revision is minted, and the engines read both fields
// from the replica the next time they ask. The cells a scenario cites are
// those of the state the tick's pass finds.
const (
	StrategyEdit      = "spec.strategy"
	RestartPolicyEdit = "spec.restartPolicy"
)

// StablePodBack is one more event id no machine declares: the replica
// controller's repair of one Instance on the Component's current revision
// has ended, and the Instance's pod is Ready and serves again. The driver does
// not run the replica controller, so the event stands in for that repair. No
// cell names it. The cells a scenario cites are those of the state the
// tick's pass finds.
const StablePodBack = "pod.stableBack"

// Vocabulary is the set of event ids, variants and cell ids a scenario may
// cite: the union of what the run, coordination, canary and revision
// machines declare. A zero Vocabulary disables the check.
type Vocabulary struct {
	// Events maps an event id to its declared variants, unioned over the
	// machines that declare the id.
	Events map[string][]string
	// Cells is the set of machine-prefixed cell ids.
	Cells map[string]struct{}
}

// Scenario is one replayable timeline: the cells it claims to drive, the
// state the first pass observes, and the ticks it is driven through.
type Scenario struct {
	// Scenario names the run; the file name is the scenario name.
	Scenario string `json:"scenario"`
	// Cells lists the machine-prefixed cell ids the run drives.
	Cells []string `json:"cells"`
	// Intentional records why a golden change is expected.
	Intentional string  `json:"intentional,omitempty"`
	Initial     Initial `json:"initial"`
	Timeline    []Tick  `json:"timeline"`
	// PairingHold runs the replica passes that publish the wait measured by this case.
	PairingHold *PairingHoldCheck `json:"pairingHold,omitempty"`
}

// PairingHoldCheck carries the case's limit and whether an operator must see a hold.
type PairingHoldCheck struct {
	Limit    metav1.Duration `json:"limit"`
	Required bool            `json:"required,omitempty"`
}

// Initial is the state the first pass observes.
type Initial struct {
	Service ServiceState `json:"service"`
	// Policies are the RolloutPolicy objects in the service's namespace.
	Policies []PolicySpec `json:"policies,omitempty"`
	Config   ConfigState  `json:"config,omitempty"`
	// Replicas is the status each Component's InferenceReplica publishes
	// before the first pass, keyed by Component. A Component the service
	// declares and the map omits publishes one Ready Instance per replica
	// on the Component's image.
	Replicas map[string]ReplicaState `json:"replicas,omitempty"`
}

// ServiceState is the part of the InferenceService spec a scenario edits:
// the driver's mutable copy, re-projected on every pass.
type ServiceState struct {
	// A merge patch can leave an empty rollout object after it clears the protocol.
	hasRollout bool
	// ContainerName names the runner in the template and in kubelet status.
	ContainerName string `json:"containerName,omitempty"`
	// DeploymentMode selects the controller for the service.
	DeploymentMode *constants.DeploymentModeType `json:"deploymentMode,omitempty"`
	// Components declares the engine, decoder and router the service runs.
	Components map[string]ComponentState `json:"components"`
	// Groups is spec.rollout.groups, in the API's own spelling.
	Groups []v1beta1.RolloutGroup `json:"groups,omitempty"`
	// GroupOrdering is the order the service declares for its rollout groups.
	GroupOrdering *v1beta1.RolloutGroupOrdering `json:"groupOrdering,omitempty"`
	// PairingProtocol is spec.rollout.pairingProtocol.
	PairingProtocol *string `json:"pairingProtocol,omitempty"`
	// RevisionProtocols supplies the tokens for historical images named by
	// the initial replicas. The current template takes the service's token.
	RevisionProtocols map[string]string `json:"revisionProtocols,omitempty"`
	// Annotations are the service's operator annotations at the start.
	Annotations map[string]string `json:"annotations,omitempty"`
	// Runtime is the ServingRuntime the service names (spec.runtime). A
	// Component that declares no image renders the runtime's piece and
	// follows its edits.
	Runtime *RuntimeState `json:"runtime,omitempty"`
}

// RuntimeState is the ClusterServingRuntime a service names: the image
// and environment every piece of it renders, and whether the service
// follows the live runtime or the revision recorded for it.
type RuntimeState struct {
	// Components names the runner configurations present on the runtime. Omit it to include every role.
	Components []v1beta1.ComponentType `json:"components,omitempty"`
	// Name is spec.runtime.name; the fixture name when empty.
	Name string `json:"name,omitempty"`
	// Image is the container image every piece of the runtime renders.
	Image string `json:"image"`
	// Args holds the command-line arguments for each runtime runner.
	Args []string `json:"args,omitempty"`
	// Env is the environment every piece of the runtime renders.
	Env []corev1.EnvVar `json:"env,omitempty"`
	// ReadinessProbe is the check inherited by each runner.
	ReadinessProbe *corev1.Probe `json:"readinessProbe,omitempty"`
	// SchedulerName names the scheduler every live pod must request.
	SchedulerName string `json:"schedulerName,omitempty"`
	// AutoSync is spec.runtime.autoSync: unset or true, the service renders
	// the live runtime on every pass; false, it renders the revision
	// recorded for it and reads a live edit as drift.
	AutoSync *bool `json:"autoSync,omitempty"`
}

// ComponentState is one Component's declaration.
type ComponentState struct {
	// A single-pod service can declare its runner while inheriting the runtime image.
	singleRunner bool
	// InstanceReadyTimeout is the readiness window on this component's lifecycle.
	InstanceReadyTimeout *metav1.Duration `json:"instanceReadyTimeout,omitempty"`
	MinReadySeconds      *int32           `json:"minReadySeconds,omitempty"`
	// Env is the environment declared on the runner.
	Env []corev1.EnvVar `json:"env,omitempty"`
	// Annotations are the pod template annotations the service declares for this component.
	Annotations map[string]string `json:"annotations,omitempty"`
	// The template event keeps the primary runner override across later service writes.
	readinessProbe *corev1.Probe
	probes         runnerProbes
	// Replicas is the Component's minReplicas, the steady Instance count.
	Replicas int32 `json:"replicas"`
	// Workers is the number of worker pods beside each Instance's leader.
	Workers int32 `json:"workers,omitempty"`
	// ExternalScaler declares autoscaler.class External on this Component.
	ExternalScaler bool `json:"externalScaler,omitempty"`
	// Image is the single container image the Component's template renders;
	// a revision is named by the image whose template mints it. Empty on a
	// service that names a runtime: the Component renders the runtime's
	// piece. Set, the service's own image wins and a runtime edit does not
	// reach the Component.
	Image string `json:"image,omitempty"`
	// Partition is the user's lifecycle.updateStrategy.rollingUpdate.partition.
	Partition *int32 `json:"partition,omitempty"`
	// UpdateStrategy is the user's lifecycle.updateStrategy, in the API's
	// own spelling: the type and both rollingUpdate budgets, maxSurge and
	// maxUnavailable, as the service declares them for the Component. The
	// projection writes it on the Component's replica, where the engine's
	// gates read the side's own budgets: the pairing gates hold a side to
	// its count less the stricter of its own maxUnavailable and the group's
	// budget. Absent, the service declares no strategy and the replica
	// carries none; a test that asks a gate then writes the strategy and the one
	// budget it needs on its own copy of the replica. The partition
	// stays in Partition, which spec.partition edits, and spec.strategy
	// edits the type.
	UpdateStrategy *v1beta1.UpdateStrategy `json:"updateStrategy,omitempty"`
	// RestartPolicy is the user's lifecycle.restartPolicy: whether OMENative
	// rebuilds a whole Instance when one of its pods restarts. Absent, the
	// service declares none and the replica carries none.
	// spec.restartPolicy edits it.
	RestartPolicy *v1beta1.InstanceRestartPolicy `json:"restartPolicy,omitempty"`
}

// PolicySpec is one RolloutPolicy object.
type PolicySpec struct {
	Name string                    `json:"name"`
	Spec v1beta1.RolloutPolicySpec `json:"spec"`
}

// ConfigState is the operator configuration the pass reads. Every field is
// explicit: an unconfigured cadence asks for the rate-limited requeue, an
// unconfigured timeout never escalates.
type ConfigState struct {
	// MigrationAudit sets the capacity for a requested move on the projected replica.
	MigrationAudit *controllerconfig.AuditConfig `json:"migrationAudit,omitempty"`
	// InstanceReadyTimeout is the operator's lifecycle.instanceReadyTimeout.
	InstanceReadyTimeout string `json:"instanceReadyTimeout,omitempty"`
	// UpdateRetry supplies the retry windows a walk observes after a replacement fails.
	UpdateRetry *controllerconfig.UpdateRetryConfig `json:"updateRetry,omitempty"`
	// PodFailureGrace is the configured time a replacement can wait before its failure is recorded.
	PodFailureGrace *metav1.Duration `json:"podFailureGrace,omitempty"`
	// Requeue and ParkedRequeue are rollout.canaryRequeue and
	// rollout.canaryParkedRequeue.
	Requeue       string `json:"requeue,omitempty"`
	ParkedRequeue string `json:"parkedRequeue,omitempty"`
	// DefaultReadyTimeout is rollout.defaultReadyTimeout.
	DefaultReadyTimeout string `json:"defaultReadyTimeout,omitempty"`
	// RolloutPolicyEnabled is the policy feature gate: references resolve
	// only when it is on.
	RolloutPolicyEnabled bool `json:"rolloutPolicyEnabled,omitempty"`
	// BoundProviders are the metric provider names bound on the cluster.
	BoundProviders []string `json:"boundProviders,omitempty"`
	// TrafficWeightDeadbandPercent is coordination.trafficWeightDeadbandPercent.
	TrafficWeightDeadbandPercent int32 `json:"trafficWeightDeadbandPercent,omitempty"`
	// RatioTolerancePercent is coordination.defaultRatioTolerancePercent.
	RatioTolerancePercent *int32 `json:"ratioTolerancePercent,omitempty"`
}

// ReplicaState is what one Component's InferenceReplica publishes before
// the first pass. A revision names the image whose template minted it;
// "current" is the Component's image.
type ReplicaState struct {
	// WorkloadResize lets the member publish each resize after it reads the projected count.
	WorkloadResize bool `json:"workloadResize,omitempty"`
	// NodeName is the node the scheduler chose for this member's scripted pods.
	NodeName string `json:"nodeName,omitempty"`
	// HeadlessEndpoints publishes the scheduled pods in the component headless Service.
	HeadlessEndpoints bool `json:"headlessEndpoints,omitempty"`
	// PodNodes names the node for each successive pod created under the same name.
	// An empty assignment leaves a pod unbound when its row reports Unschedulable.
	// Later creations use NodeName once the list runs out.
	PodNodes map[string][]string `json:"podNodes,omitempty"`
	// TerminationGracePeriodSeconds is the grace period on the member's pods.
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
	// Current and Target are the replica's current and update revisions.
	// Empty Target reads as Current; empty Current reads as the image.
	// Current "none" is a replica that has promoted no current revision yet,
	// as a replica reads before its first Instance is Ready: its rows are
	// Pending on the target with pods that are not Ready.
	Current string `json:"current,omitempty"`
	Target  string `json:"target,omitempty"`
	// Rows are the dense per-Instance rows; absent rows are one Ready row
	// per replica on Current.
	Rows []RowSpec `json:"rows,omitempty"`
	// Pods lists the pods present at the first tick. Omit it to start every
	// row with its declared set of runners.
	Pods []PodSpec `json:"pods,omitempty"`
	// Stale publishes an ObservedGeneration behind the replica's generation.
	Stale bool `json:"stale,omitempty"`
}

// RowSpec seeds one per-Instance row.
type RowSpec struct {
	Index           int32  `json:"index"`
	Phase           string `json:"phase,omitempty"`
	RunningRevision string `json:"runningRevision,omitempty"`
	TargetRevision  string `json:"targetRevision,omitempty"`
	// SurgeStartedAt is the opening time of a single-pod surge, relative to the walk's start.
	SurgeStartedAt string `json:"surgeStartedAt,omitempty"`
	// ReadySince is an offset from the scenario start.
	ReadySince string `json:"readySince,omitempty"`
}

// PodSpec seeds one pod of a member.
type PodSpec struct {
	Index   int32  `json:"index"`
	Runner  string `json:"runner,omitempty"`
	Ordinal int32  `json:"ordinal,omitempty"`
	// Revision is the image whose template the pod runs; empty is the row's
	// running revision.
	Revision string `json:"revision,omitempty"`
	Ready    bool   `json:"ready,omitempty"`
	// Serving is the controller-managed serving gate; a Ready pod serves
	// unless the scenario says otherwise.
	Serving *bool `json:"serving,omitempty"`
	// ListedAfter is how long after the pod turns Ready the endpoints
	// controller lists it in its revision's routed Service; empty lists
	// it with the pod.
	ListedAfter string `json:"listedAfter,omitempty"`
}

// Tick is one pass: the events applied first, then exactly one pass of the
// InferenceService controller's OMENative order.
type Tick struct {
	Tick   int             `json:"tick"`
	Events []TimelineEvent `json:"events,omitempty"`
	// ReadReset records whether the live service carries a reset request after the pass.
	ReadReset bool `json:"readReset,omitempty"`
	// Note is carried into the trace as a claim about the tick.
	Note string `json:"note,omitempty"`
}

// TimelineEvent is one observation staged before a tick's pass. ID and
// Variant are a machine's own event coordinates.
type TimelineEvent struct {
	ID      string
	Variant string
	Args    EventArgs
}

// EventArgs is the union of every event's parameters. Each event declares
// the subset it reads in eventArgKeys; the parser rejects anything else.
type EventArgs struct {
	// Components names the runtime runners changed by one write.
	Components []v1beta1.ComponentType `json:"components,omitempty"`
	// FromNode asks the replica to process the move before the service observes its copy.
	FromNode string `json:"fromNode,omitempty"`
	// TemplateAnnotations replaces one component's annotations on a revision edit.
	TemplateAnnotations map[string]string `json:"-"`
	// RunnerArgs replaces the runtime runner's command-line arguments.
	RunnerArgs []string `json:"args,omitempty"`
	// Env replaces the runner's environment. An empty list clears it.
	Env []corev1.EnvVar `json:"env,omitempty"`
	// Annotations patches each named component's pod template in the service write.
	Annotations map[string]map[string]*string `json:"annotations,omitempty"`
	// ReadinessProbes sets or clears each named component's primary runner probe.
	ReadinessProbes map[string]*corev1.Probe `json:"readinessProbes,omitempty"`
	// ClearProtocol represents an explicit null in a protocol edit.
	ClearProtocol bool `json:"-"`
	// ClearImage represents an explicit null in an image edit: the push
	// takes the service's image override away, so the Component renders
	// the runtime again.
	ClearImage bool `json:"-"`
	// Component names the member an event is about.
	Component string `json:"component,omitempty"`
	// UID selects the original pod when a walk restores its image.
	UID string `json:"uid,omitempty"`
	// Image is the requested runner image for pod.image. Member events can
	// also select a retained revision by its full name.
	Image string `json:"image,omitempty"`
	// Index names an Instance.
	Index *int32 `json:"index,omitempty"`
	// Runner selects the leader or a worker for a pod's start, readiness or loss.
	Runner *string `json:"runner,omitempty"`
	// Replacement is the index a gang surge builds its replacement at: the
	// replacement gang is a row of its own beside its source until the old
	// gang leaves, as the engine publishes a gang surge.
	Replacement *int32 `json:"replacement,omitempty"`
	// Ordinal selects a pod within its runner. A single-pod
	// surge can name a free ordinal or let the engine choose its free slot.
	Ordinal *int32 `json:"ordinal,omitempty"`
	// Protocol is the token written to spec.rollout.pairingProtocol.
	Protocol string `json:"protocol,omitempty"`
	// To is the new count of a replica or partition edit.
	To *int32 `json:"to,omitempty"`
	// Gone removes the pods a capacity loss names instead of taking them
	// out of readiness; their rows keep their revision with no pod.
	Gone bool `json:"gone,omitempty"`
	// AfterDeleteRequest checks that the replica requested removal of each named pod.
	AfterDeleteRequest bool `json:"afterDeleteRequest,omitempty"`
	// KubeletStopped leaves the last container report and serving gate on the pod.
	KubeletStopped bool `json:"kubeletStopped,omitempty"`
	// GracePeriodSeconds starts deletion of one pod. The kubelet can finish
	// before the deadline or still be stopping its containers at a later pass.
	GracePeriodSeconds *int64 `json:"gracePeriodSeconds,omitempty"`
	// Count is how many writes a refusal answers.
	Count int `json:"count,omitempty"`
	// Write is the ordinal, within the pass, of the status write a
	// conflict answers.
	Write int `json:"write,omitempty"`
	// Value is an annotation value.
	Value string `json:"value,omitempty"`
	// Duration is the clock move of clock.advance.
	Duration string `json:"duration,omitempty"`
	// KubeletDelay is how long the old pod keeps its Ready condition after the serving gate closes.
	KubeletDelay string `json:"kubeletDelay,omitempty"`
	// EndpointDelay is how long the routed Service keeps its entry after PodReady falls.
	EndpointDelay string `json:"endpointDelay,omitempty"`
	// ListedAfter is how long after the pods member.readyOnTarget readies
	// the endpoints controller lists them; empty lists them with the pods.
	ListedAfter string `json:"listedAfter,omitempty"`
	// ContainersOnly reports a probe separately from the pod's Ready condition.
	ContainersOnly bool `json:"containersOnly,omitempty"`
	// Slack pushes the clock past a deadline rather than exactly onto it.
	Slack string `json:"slack,omitempty"`
	// LeaseWait is how long the new manager waits for the leader
	// Lease before its first pass; ctrl.crash moves the clock by it.
	LeaseWait string `json:"leaseWait,omitempty"`
	// Outcome is a member's staged answer to the metric gate: pass, fail
	// or inconclusive.
	Outcome string `json:"outcome,omitempty"`
	// Name names a RolloutPolicy.
	Name string `json:"name,omitempty"`
	// Groups replaces spec.rollout.groups on a plan edit.
	Groups []v1beta1.RolloutGroup `json:"groups,omitempty"`
	// Trailing is how many Instances still trail the target.
	Trailing int32 `json:"trailing,omitempty"`
	// Lag is what part of a member's published status trails its spec on
	// ir.stale: the observed generation alone (the default), or the whole
	// status, which the last publish then stands for.
	Lag string `json:"lag,omitempty"`
	// Attempts is the failed attempts a member's Held retry record counts.
	Attempts int32 `json:"attempts,omitempty"`
	// RecordedAttempt identifies the attempt on this revision that already counted a sibling failure.
	RecordedAttempt *int32 `json:"recordedAttempt,omitempty"`
	// Waiting has one meaning per event. On a replacement it is the token the
	// open attempt waits on, as the hold pass writes it on the row's operation
	// (Unschedulable). On pod.canaryRestarted it is the kubelet's waiting reason
	// of the runner (CrashLoopBackOff).
	Waiting string `json:"waiting,omitempty"`
	// Unassigned observes the replacement before the scheduler binds it to a node.
	Unassigned bool `json:"unassigned,omitempty"`
	// ContainerWaiting gives the kubelet reason while a new pod waits for its first run.
	ContainerWaiting string `json:"containerWaiting,omitempty"`
	// Ready says whether a restarted runner has passed its probe.
	Ready *bool `json:"ready,omitempty"`
	// ExitMessage is the runtime's diagnostic on the last termination.
	ExitMessage string `json:"exitMessage,omitempty"`
	// ExitCode is the code the ended process returned, as the kubelet
	// reported it. Empty records the default for the exit's reason.
	ExitCode *int32 `json:"exitCode,omitempty"`
	// Reason is the admission webhook's answer to a refused runtime edit,
	// or the reason a failed attempt's last failure records on its row
	// (member.failed, member.surgeFailed): a failure the environment caused
	// (Unschedulable) counts nothing on the member's retry record, any
	// other is one the schedule counted.
	Reason string `json:"reason,omitempty"`
	// Strategy is the update strategy type spec.strategy sets.
	Strategy string `json:"strategy,omitempty"`
	// Policy is the restart policy spec.restartPolicy sets.
	Policy string `json:"policy,omitempty"`
	// Unrecorded marks a failed attempt that the member's retry record does
	// not count (member.failed, member.surgeFailed). The engine counts a gang
	// surge once, when it gives the surge up: before that both rows of the
	// pair read Failed with no record written. And it never counts a failed
	// surge whose source started a newer attempt before the replacement was
	// gone. The driver refuses the mark on a row outside a gang surge's pair:
	// the engine counts every other failed attempt in the pass that writes it.
	Unrecorded bool `json:"unrecorded,omitempty"`
}

// UnmarshalJSON accepts the one-key mapping form the timeline uses, a
// bare event key for an event that takes no arguments, or a bare duration
// scalar for the events that take one.
func (e *TimelineEvent) UnmarshalJSON(data []byte) error {
	var bare string
	if err := json.Unmarshal(data, &bare); err == nil {
		id, variant, err := splitEventKey(bare)
		if err != nil {
			return err
		}
		e.ID, e.Variant = id, variant
		return nil
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("event: expected a one-key mapping: %w", err)
	}
	if len(raw) != 1 {
		return fmt.Errorf("event: expected exactly one key, got %d", len(raw))
	}
	var key string
	var body json.RawMessage
	for k, v := range raw {
		key, body = k, v
	}
	id, variant, err := splitEventKey(key)
	if err != nil {
		return err
	}
	e.ID, e.Variant = id, variant
	if len(body) == 0 || string(body) == "null" {
		return nil
	}
	var scalar string
	if err := json.Unmarshal(body, &scalar); err == nil {
		e.Args.Duration = scalar
		return nil
	}
	if err := e.decodeArgs(body); err != nil {
		return fmt.Errorf("event %s: %w", key, err)
	}
	var seen map[string]json.RawMessage
	if err := json.Unmarshal(body, &seen); err != nil {
		return fmt.Errorf("event %s: %w", key, err)
	}
	e.Args.ClearProtocol = string(seen["protocol"]) == "null"
	e.Args.ClearImage = string(seen["image"]) == "null"
	if string(seen["components"]) == "null" {
		return fmt.Errorf("event %s: components needs a list of runtime components", key)
	}
	if id == TemplateAnnotations && string(seen["groups"]) == "null" {
		e.Args.Groups = []v1beta1.RolloutGroup{}
	}
	allowed := eventArgKeys[id]
	for name := range seen {
		if !contains(allowed, name) {
			return fmt.Errorf("event %s: argument %q is not one of %s", key, name, strings.Join(allowed, ", "))
		}
	}
	return nil
}

// A revision edit replaces one template's annotations. A protocol edit can
// patch several templates in a single service write.
func (e *TimelineEvent) decodeArgs(body json.RawMessage) error {
	if e.ID != "spec.revision" {
		return json.Unmarshal(body, &e.Args)
	}
	args := struct {
		*EventArgs
		Annotations map[string]string `json:"annotations"`
	}{EventArgs: &e.Args}
	if err := json.Unmarshal(body, &args); err != nil {
		return err
	}
	e.Args.TemplateAnnotations = args.Annotations
	return nil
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

// Parse decodes one scenario and checks it against the event vocabulary. Unknown
// YAML fields are rejected so a mistyped key fails loudly.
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

func (s *Scenario) validate(vocab Vocabulary) error {
	if s.Scenario == "" {
		return fmt.Errorf("replay: scenario has no name")
	}
	if len(s.Cells) == 0 {
		return fmt.Errorf("replay: %s: cites no cell", s.Scenario)
	}
	if len(s.Timeline) == 0 {
		return fmt.Errorf("replay: %s: empty timeline", s.Scenario)
	}
	if s.PairingHold != nil && s.PairingHold.Limit.Duration <= 0 {
		return fmt.Errorf("replay: %s: pairingHold needs a positive limit", s.Scenario)
	}
	if len(s.Initial.Service.Components) == 0 {
		return fmt.Errorf("replay: %s: the service declares no Component", s.Scenario)
	}
	for name, cs := range s.Initial.Service.Components {
		if !knownComponent(name) {
			return fmt.Errorf("replay: %s: component %q is not engine, decoder or router", s.Scenario, name)
		}
		if err := cs.checkWorkers(v1beta1.ComponentType(name)); err != nil {
			return fmt.Errorf("replay: %s: %w", s.Scenario, err)
		}
		if cs.MinReadySeconds != nil && *cs.MinReadySeconds < 0 {
			return fmt.Errorf("replay: %s: %s minReadySeconds must be nonnegative", s.Scenario, name)
		}
		if cs.Image == "" && s.Initial.Service.Runtime == nil {
			return fmt.Errorf("replay: %s: component %s declares no image and the service names no runtime to render", s.Scenario, name)
		}
		if us := cs.UpdateStrategy; us != nil && us.RollingUpdate != nil && us.RollingUpdate.Partition != nil {
			return fmt.Errorf("replay: %s: component %s names a partition under updateStrategy; the component's partition field carries it, and spec.partition edits it", s.Scenario, name)
		}
		if rp := cs.RestartPolicy; rp != nil && !slices.Contains(restartPolicies, *rp) {
			return fmt.Errorf("replay: %s: component %s declares the restart policy %q, which is not one of %v", s.Scenario, name, *rp, restartPolicies)
		}
	}
	if runtime := s.Initial.Service.Runtime; runtime != nil {
		if err := runtime.validate(s.Initial.Service.Components); err != nil {
			return fmt.Errorf("replay: %s: %w", s.Scenario, err)
		}
	}
	for name := range s.Initial.Replicas {
		if _, ok := s.Initial.Service.Components[name]; !ok {
			return fmt.Errorf("replay: %s: replicas.%s names a Component the service does not declare", s.Scenario, name)
		}
	}
	if vocab.Cells != nil {
		for _, cell := range s.Cells {
			if _, ok := vocab.Cells[cell]; !ok {
				return fmt.Errorf("replay: %s: cell %q is not in the vocabulary", s.Scenario, cell)
			}
		}
	}
	for i, tick := range s.Timeline {
		if tick.Tick != i+1 {
			return fmt.Errorf("replay: %s: timeline entry %d declares tick %d; ticks are consecutive from 1", s.Scenario, i+1, tick.Tick)
		}
		for _, ev := range tick.Events {
			if err := validateEvent(s.Scenario, tick.Tick, ev, vocab); err != nil {
				return err
			}
		}
	}
	return nil
}

func knownComponent(name string) bool {
	_, ok := v1beta1.RoleOf(v1beta1.ComponentType(name))
	return ok
}

func validatePodImageEvent(ev TimelineEvent) error {
	if ev.Args.Component == "" || ev.Args.Index == nil {
		return fmt.Errorf("%s needs a component and an Instance index", ev.ID)
	}
	return podimage.Validate(ev.Variant, ev.Args.Image)
}

func validateEvent(scenario string, tick int, ev TimelineEvent, vocab Vocabulary) error {
	if ev.ID == inPlaceImageRoll || ev.ID == imageRestarted {
		return validateImageRollEvent(ev)
	}
	if ev.ID == SurgeRetryStarted {
		if ev.Variant != "" || ev.Args.Component == "" || ev.Args.Index != nil {
			return fmt.Errorf("replay: %s needs only the component that is retrying", ev.Key())
		}
		return nil
	}
	if ev.ID == SurgeSourceDraining {
		if ev.Variant != "" || ev.Args.Component == "" || ev.Args.Index == nil {
			return fmt.Errorf("replay: %s needs a component and an Instance index", ev.Key())
		}
		return nil
	}
	if ev.ID == RolloutConsult {
		return validateRolloutConsult(ev)
	}
	if ev.ID == containersReadyEvent || ev.ID == podReadyEvent || ev.ID == podScheduledEvent {
		return validatePodReadiness(ev)
	}
	if ev.ID == ReplicaScale {
		if ev.Variant != "" {
			return fmt.Errorf("replay: %s tick %d: %s takes no variant", scenario, tick, ReplicaScale)
		}
		if ev.Args.Component == "" {
			return fmt.Errorf("replay: %s tick %d: %s needs the component whose replica to scale", scenario, tick, ReplicaScale)
		}
		if ev.Args.To == nil || *ev.Args.To < 0 {
			return fmt.Errorf("replay: %s tick %d: %s needs a nonnegative replica count in to", scenario, tick, ReplicaScale)
		}
		return nil
	}
	if ev.ID == podimage.Event {
		if err := validatePodImageEvent(ev); err != nil {
			return fmt.Errorf("%s tick %d: %w", scenario, tick, err)
		}
		return nil
	}
	if ev.ID == ClockAdvance {
		if ev.Variant != "" {
			return fmt.Errorf("replay: %s tick %d: %s takes no variant", scenario, tick, ClockAdvance)
		}
		if ev.Args.Duration == "" {
			return fmt.Errorf("replay: %s tick %d: %s needs a duration", scenario, tick, ClockAdvance)
		}
		return nil
	}
	if ev.ID == PeerServicesCreated || ev.ID == RecordSetBack || ev.ID == RecreateStarted || ev.ID == moveCopyCreated {
		if ev.Variant != "" {
			return fmt.Errorf("replay: %s tick %d: %s takes no variant", scenario, tick, ev.ID)
		}
		return nil
	}
	if ev.ID == TemplateAnnotations {
		return validateTemplateAnnotations(ev)
	}
	if ev.ID == RevisionWithAnnotations {
		return validateRevisionWithAnnotations(ev)
	}
	if ev.ID == PairingProtocolEdit {
		return validateProtocolEvent(ev)
	}
	if ev.ID == StrategyEdit || ev.ID == RestartPolicyEdit {
		return validateLifecycleEdit(scenario, tick, ev)
	}
	if ev.ID == StablePodBack {
		return validateStablePodBack(scenario, tick, ev)
	}
	if vocab.Events != nil {
		variants, declared := vocab.Events[ev.ID]
		if !declared {
			return fmt.Errorf("replay: %s tick %d: event %q is not declared by any machine", scenario, tick, ev.ID)
		}
		if ev.Variant != "" && !contains(variants, ev.Variant) {
			return fmt.Errorf("replay: %s tick %d: event %s has no variant %q (declared: %s)",
				scenario, tick, ev.ID, ev.Variant, strings.Join(variants, ", "))
		}
	}
	if reason, produced := producedEvents[ev.ID]; produced {
		return fmt.Errorf("replay: %s tick %d: event %s is not staged by a scenario: %s", scenario, tick, ev.ID, reason)
	}
	if _, known := eventAppliers[ev.ID]; !known {
		return fmt.Errorf("replay: %s tick %d: event %s is declared but the driver does not apply it", scenario, tick, ev.ID)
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
// zero duration, which every caller treats as unset.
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
