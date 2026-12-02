package types

import (
	"context"
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// UpdateGate checks whether one instance may start on this pass.
type UpdateGate func(index int32, fromRevision string, strategy UpdateStrategyType, inFlight InFlightStarts) (allowed bool, gate RolloutHoldGate, denyReason string)

// ReconcileInput carries everything a workload reconcile needs as
// plain data. Callers populate this struct from their source-of-truth
// types; workload code reads it and never reaches back. The boundary
// lets one workload package serve both the ISVC and IR control
// planes without sharing a type system.
type ReconcileInput struct {
	// OwnerObject is the K8s object whose UID/Kind/APIVersion becomes
	// the controllerOwner on every emitted pod / revision / service /
	// PodGroup / PDB.
	OwnerObject client.Object

	// OwnerGVK is the GroupVersionKind stamped on emitted pods'
	// OwnerReference. Passed alongside OwnerObject because
	// controller-runtime strips TypeMeta during deserialization, so
	// the workload package cannot reliably derive the GVK.
	OwnerGVK schema.GroupVersionKind

	// EventTarget is the object emitted events are stamped against.
	// Usually OwnerObject; the IR caller may set this to the parent
	// ISVC instead so user-facing event streams stay coherent. Nil
	// falls back to OwnerObject.
	EventTarget client.Object

	// LedgerOwner owns the migration audit-ledger ConfigMap (load +
	// persist + its controller OwnerReference). Usually OwnerObject; the
	// IR caller sets it to the parent ISVC so the migration ledger lives
	// on the same user-facing resource as the operator's migration-request
	// annotation (the IR owns the pods; the ISVC owns the migration audit
	// trail). Nil falls back to OwnerObject. LedgerOwnerGVK is its GVK.
	LedgerOwner    client.Object
	LedgerOwnerGVK schema.GroupVersionKind

	// Key is the workload-owned identity. Adapters compose it from the
	// owner-CRD shape; workload code reads it opaquely.
	Key Key

	// DesiredSpec is the per-reconcile projection of the source spec
	// the workload pipeline drives toward.
	DesiredSpec WorkloadDesiredSpec

	// ObservedState is the per-reconcile snapshot of the source status
	// subtree. Read-only from workload code; status writes go through
	// MutateInstance.
	ObservedState WorkloadObservedState

	// ConfirmCleanupInstance checks a cached replica and its instance before
	// cleanup removes pods. Adapters that cache the replica supply this check.
	ConfirmCleanupInstance func(context.Context, *InstanceStatus) (bool, error)

	// Owned is the pass's rows grouped by owner, built once by the
	// decision layer and handed down so every pass reads the same
	// answer. Read it through OwnedRows, never directly: a pass invoked
	// outside a reconcile leaves this nil and derives the grouping from
	// ObservedState instead.
	Owned *OwnedRows

	// MutateInstance applies the mutate callback to the idx-th
	// InstanceStatus entry. Callers wrap persistence (apiserver round-
	// trip under retry.RetryOnConflict, in-memory mirror) inside the
	// closure. The mutate callback returns true when a real change was
	// made; false short-circuits the status write.
	//
	// MUST be set when ObservedState carries any Instance entries —
	// workload code panics on a nil callback rather than silently
	// dropping status updates.
	MutateInstance func(ctx context.Context, idx int32, mutate func(*InstanceStatus) bool) error

	// MutateInstanceWithCurrentRevision reads the instance and the component version together.
	// An in-memory caller can supply the component version through ObservedState.
	MutateInstanceWithCurrentRevision func(context.Context, int32, func(*InstanceStatus, string) bool) error

	// UpdateStartPrecondition checks the other Instances when the update pass
	// writes the start of an update that takes a serving Instance offline.
	UpdateStartPrecondition func(InstanceMutationSnapshot) bool

	// ApplyInstanceMutations applies a batch of InstanceMutations in ONE
	// status write: one fresh read, every mutation applied to its slot,
	// one persist, retried on conflict as a whole. Only mutations whose
	// Mutate reports a change are persisted; a batch with no changes
	// writes nothing. Write-ahead mutations may be batched only when the
	// complete batch is persisted before any corresponding external effect.
	//
	// Optional: nil falls back to one MutateInstance call per mutation.
	ApplyInstanceMutations func(ctx context.Context, muts []InstanceMutation) error

	// ApplyInstanceMutationsWithRetryBlock atomically applies InstanceStatus
	// mutations and an optional RetryBlock mutation in one owner-status write.
	// The adapter re-reads once per conflict attempt, applies both mutation sets
	// to that fresh snapshot, and persists either all reported changes or none.
	// A nil mutateRetryBlock callback skips the RetryBlock mutation; an empty or
	// all-no-op mutation set writes nothing.
	//
	// Optional: nil preserves the separate InstanceStatus and RetryBlock writes
	// used by adapters that do not expose this stronger capability.
	ApplyInstanceMutationsWithRetryBlock func(ctx context.Context, muts []InstanceMutation, targetRevision string, mutateRetryBlock func(*RetryBlock) RetryBlockDisposition) error

	// ScaleUpPodBatchSize bounds the number of missing Pods selected by one
	// Create pass. Selection remains atomic at the Instance boundary, so a gang
	// is either selected in full or deferred. The first eligible Instance may
	// exceed a positive budget and proceeds alone. A nil pointer preserves the
	// unbounded compatibility behavior. A non-nil zero value fails closed.
	ScaleUpPodBatchSize *int32

	// ScaleDownPodBatchSize bounds active delete work in Pod-equivalent units.
	// Percentages resolve against the current Component footprint, rounding up.
	// Selection remains atomic at the Instance boundary, so a gang is either
	// selected in full or deferred. The first eligible Instance may exceed a
	// positive budget and proceeds alone. A nil pointer preserves unbounded
	// candidate selection. A non-nil zero value fails closed.
	ScaleDownPodBatchSize *intstr.IntOrString

	// ScaleDownRequeueInterval is the configured poll cadence while a delete
	// wave is waiting on drain or resource disappearance. Zero disables cadence
	// polling; watched resources and exact force-delete deadlines still wake it.
	ScaleDownRequeueInterval time.Duration

	// RepairBatchSize bounds how many crash-loop repairs the restart pass
	// OPENS in one pass, in Instance units: a gang counts as one. Every
	// fresh crash-loop repair counts, whether or not it goes through the
	// unavailability budget; a Restart already in flight is driven
	// regardless and does not count, and the pod-loss and lost-member
	// triggers that recover capacity already gone are not crash-loop
	// repairs and do not count. Selections past the bound wait for the
	// next pass, which the pass requeues for. A nil pointer preserves the
	// unbounded behavior.
	RepairBatchSize *int32

	// AuthoritativePods is a live Component-wide Pod observation shared by
	// every destructive consumer in one reconcile pass. Nil means the caller
	// did not preload an observation; a non-nil snapshot is authoritative even
	// when Pods and ByInstance are empty.
	AuthoritativePods *ComponentPodSnapshot

	// CachedPods is the Component's pods as the cache listed them for this
	// pass, shared by the plan's observation, the create pass and the
	// adapter's status publication; a reader after a pod write of the pass
	// takes the list again. Nil lists on every read.
	CachedPods *CachedPodList

	// FinalizeInstanceResources removes optional per-Instance resources after
	// the authoritative Pod snapshot is empty. It reports complete only after
	// those resources are authoritatively absent.
	FinalizeInstanceResources func(ctx context.Context, idx int32) (complete bool, err error)

	// RemoveInstance drops the InstanceStatus entry for idx and
	// returns (true, nil) when a real removal happened, (false, nil)
	// when already absent. Compatibility lifecycle paths use this seam
	// when they remove one status slot outside an atomic batch.
	//
	// It must be set whenever a caller can enter one of those paths; nil
	// fails closed rather than silently leaking a status entry.
	RemoveInstance func(ctx context.Context, idx int32) (bool, error)

	// WriteAggregateCondition merges cond into the owner's per-Component
	// condition list so workload code can stamp top-level Component-
	// scoped conditions (today only GangSchedulingUnavailable) without
	// reaching into the owner-CRD typed status.
	//
	// MUST be set on every constructed ReconcileInput — nil panics.
	// No-op adapters wire an explicit
	// `func(_ context.Context, _ metav1.Condition) error { return nil }`.
	WriteAggregateCondition func(ctx context.Context, cond metav1.Condition) error

	// WarnInstanceFailed emits a Warning event against EventTarget
	// reporting that the (idx) Instance escalated to Phase=Failed.
	//
	// MUST be set on every constructed ReconcileInput — nil panics.
	// No-op adapters wire `func(_ int32, _, _ string) {}`.
	WarnInstanceFailed func(idx int32, podName, reason string)

	// WarnRetryHeld emits the operator-facing Warning when a revision's
	// retry budget exhausts (spec: emitted at the Held transition, once).
	// Nil-safe: unset means no event.
	WarnRetryHeld func(targetRevision string, attempts int32, reason string)

	// NewRetryHolds records when this restart pass put each revision on hold.
	// A repair of that revision can share the hold's time when it opens afterward.
	NewRetryHolds map[string]metav1.Time

	// MutateMigration reads-modifies-writes the owner's persisted
	// MigrationRecord for requestUUID (status.migrations). mutate
	// receives the existing record and returns true when a real change
	// was made; false short-circuits the status write. A missing record
	// (trimmed, or the owner was recreated) is a clean no-op — the
	// callback is not invoked.
	//
	// MUST be set when ObservedState.Migrations carries any records —
	// the Migrate executor errors on a nil callback rather than
	// silently dropping phase advancement.
	MutateMigration func(ctx context.Context, requestUUID string, mutate func(*MigrationRecord) bool) error

	// AppendMigration appends a NEW MigrationRecord to the owner's
	// persisted status.migrations. Idempotent: a record with the same
	// RequestUUID already present writes nothing. Deliberately separate
	// from MutateMigration — mutate-on-missing stays a no-op (a stamper
	// must never resurrect a trimmed record as a phantom), so record
	// CREATION gets its own seam. Optional: nil disables workload-side
	// record creation; callers treat the write as a best-effort mirror.
	AppendMigration func(ctx context.Context, rec MigrationRecord) error

	// UpdateGate, when non-nil, is called per Instance in the Update
	// pass before starting a fresh Update operation. Lets the adapter
	// inject cross-Component coordination gates (ratio-balanced
	// pacing, surge / unavailability budgets, sequential rollout
	// ordering) that workload code MUST NOT know about.
	//
	// strategy is the mechanism the start runs on, not merely the
	// Component's declared strategy: a start that rebuilds its pods under
	// another declaration — a crash-loop repair, an in-place strategy that
	// resolves to a recreate on the Instance (a gang, or a single-pod diff
	// beyond container images) — is consulted as RecreatePod. A gate that
	// waives its capacity checks for an in-place start therefore waives
	// them only for a start that returns the same pod.
	//
	// index identifies the instance whose start the gate is deciding.
	// fromRevision is the ControllerRevision the Instance runs now (its
	// row's RunningRevision), so a gate that paces cohorts charges the
	// start to the cohort the Instance actually leaves; empty when the row
	// records none.
	//
	// A refusal makes this instance wait for another pass. The gate identifies the reason
	// for that wait. The budget checks use inFlight to count each accepted start once.
	//
	// Creating new Instances on a rollout's target asks once with an empty
	// running revision and zero starts. Only a group stop (Held) delays them.
	//
	// Nil is treated as always-allowed.
	UpdateGate UpdateGate

	// RecoverySurgeCapacity checks space for a replacement that can skip the group's rollout order.
	// The group can limit extra pods, and a placement move can reserve all of them.
	RecoverySurgeCapacity func() (allowed bool, reason string)

	// PlanGate, when non-nil, is asked before every fresh Update start, the
	// starts that skip UpdateGate included: it is the adapter's precondition
	// that the roll executes a pinned plan, which no outage of the Instance
	// being replaced can waive. allowed=false denies the start with the hold
	// it names, ahead of the budget and the capacity gates. Nil is treated
	// as always-allowed.
	PlanGate func() (allowed bool, gate RolloutHoldGate, denyReason string)

	// PauseGate checks each fresh update start while paused. A true answer lets the
	// start reach the ordinary admission checks. A missing gate holds every fresh start.
	PauseGate func() (finishesOpenBatch bool)

	// DrainGate, when non-nil, is asked by a surge update right before pods
	// of its Instance leave rotation: its source once the replacement
	// serves, and a serving replacement the roll target has moved past
	// before the abandon withdraws it. It is the drain-time half of a
	// cross-Component gate that UpdateGate can only evaluate at operation
	// start; sourcePods names the pods about to leave rotation.
	// allowed=false for the source keeps it serving at Step=Surge for this
	// pass, the op records the hold through DrainHolds, and the dispatcher
	// requeues at the update cadence. A Pairing hold for the replacement
	// keeps it in rotation and the surge finishes its hand-over onto the
	// pinned revision instead of abandoning it; any other answer lets the
	// abandon proceed.
	//
	// Nil is treated as always-allowed.
	DrainGate func(sourcePods []string) (allowed bool, gate RolloutHoldGate, denyReason string)

	// DrainHolds receives the holds DrainGate produced this pass, and the
	// hold of an in-place start not made on a copy of the row older than
	// the row; the dispatcher allocates it before the Update pass and
	// reports the first one through RecordRolloutHold.
	DrainHolds *DrainHolds

	// PauseNewSurge holds fresh migration reservations while an external
	// placement plan owns the shared allowance. Allocated migrations continue.
	// Fresh update surge is held by UpdateGate; ordinary floor creation is free.
	PauseNewSurge bool

	// RequireRoutedEndpoint is true when the parent publishes a routing Service
	// for this component. Its pods can serve once it lists their endpoints.
	// It sits beside the other flags so the input keeps its measured cost.
	RequireRoutedEndpoint bool

	// Teardown marks this reconcile as owner-deletion teardown. When
	// set, the dispatcher treats the planned index set as empty — every
	// observed Instance is a scale-down extra and runs the scale-down batch
	// pipeline (drain gate, graceful delete, stuck-Terminating
	// force-delete escalation, audit) — and runs NOTHING else: no
	// Paused gate, no Restart / Migrate / Update / Create. The caller
	// owns completion detection (live component pod list) and all
	// finalizer decisions.
	Teardown bool

	// SurgeReplacementRouted checks that the replacement can receive requests
	// before a rollout that drains other instances releases this outage slot.
	SurgeReplacementRouted func(context.Context, []*corev1.Pod) (bool, error)

	// RecordRolloutHold, when non-nil, is called at most once per Update
	// pass with the pass's verdict: non-nil when a fresh start was denied
	// — by the per-Component budget or UpdateGate at admission, or by the
	// target's RetryBlock at the trigger stage — or when the Instances
	// already on the target that do not serve it hold the roll, and
	// nothing else progressed this pass; nil when the pass observed no
	// denial or an Update was admitted (forward progress clears any prior
	// hold). A roll with nothing left to do plans no Update pass and
	// reports nil at the pass's position instead, and a pass the restart
	// pass consumed reports the hold its parked Instances stand behind at
	// that position. When the pass is not reached at all, the adapter's
	// status writer reads the same-target RetryBlock/Held state from
	// persisted status and otherwise keeps the hold it last persisted,
	// unless that pass removed an Instance: the write that removes a row
	// carries no hold the pass did not observe. A later Create pass reports
	// the group stop again with the indices of the new Instances it held.
	RecordRolloutHold func(hold *RolloutHold)

	// MutateRetryBlock reads-modifies-writes the owner's persisted
	// RetryBlock for targetRevision. mutate receives the existing block
	// (or a zero block with TargetRevision set) and returns whether to
	// persist, remove, or leave it. Nil closure disables retry-block
	// WRITES only; the update-trigger gate still honors blocks present
	// in ObservedState.RetryBlocks.
	MutateRetryBlock func(ctx context.Context, targetRevision string, mutate func(*RetryBlock) RetryBlockDisposition) error

	// RetryHolds records the attempt count for each revision put on hold
	// during this pass. Later pod creates check the revision they will run.
	RetryHolds map[string]int32

	// UpdateRetryPolicy is the operator's retry ladder
	// (lifecycle.updateRetry). It bounds automatic same-target update
	// retries and paces the re-arms of a repair parked at Failed, measured
	// from the recorded failure and counted on the operation.
	// nil = unconfigured → fail-safe: first failure Holds, and a parked
	// repair never re-arms.
	UpdateRetryPolicy *RetryPolicy

	// ForceDelete gates the stuck-Terminating force-delete escalation
	// that scale-down, migration, and update teardown all share.
	// nil = unconfigured → the escalation is disabled entirely (does not
	// exist); when non-nil both durations are > 0 — config validation
	// guarantees it, consumers never re-check.
	ForceDelete *ForceDeletePolicy

	// StuckPodGrace is the wait window before the terminal-failure
	// escalation pass fast-fails an Instance on a pod parked in a
	// terminal kubelet waiting state. Operator config
	// (lifecycle.stuckPodGracePeriod); zero or negative disables fast
	// escalation (the InstanceReadyTimeout backstop still fires).
	StuckPodGrace time.Duration
	// RevisionBorn is when the revision being rolled was created, zero
	// when the pass has no target. A failure dated before it belongs to
	// a set of a superseded revision and never reads as this revision's.
	RevisionBorn time.Time

	// UnschedulableGrace is how long a pod may carry
	// PodScheduled=False/Unschedulable — or an Instance's PodGroup report
	// that the gang has no placement — before the escalation pass fails
	// that Instance as environment-caused, measured from that report's
	// start or from the attempt's earlier Operation.PlacementWaitSince.
	// Operator config
	// (lifecycle.unschedulableGracePeriod); zero or negative disables that
	// escalation entirely, leaving the hold to park the
	// InstanceReadyTimeout clock for as long as it lasts.
	UnschedulableGrace time.Duration

	// GangDomainFullGrace is the shorter grace for a gang member the
	// scheduler cannot place because the gang is held to the topology
	// domain where its other members run and that domain cannot take it
	// (SchedulerReportsGangDomainFull). Waiting on cluster capacity does
	// not free such a gang; ending the attempt rebuilds it elsewhere.
	// Measured from the same start as UnschedulableGrace. Operator config
	// (lifecycle.gangDomainFullGracePeriod); zero or negative
	// leaves such a hold on UnschedulableGrace.
	GangDomainFullGrace time.Duration
	// SchedulingRetry bounds the writes that ask the scheduler again for a
	// pod of a multi-pod Instance left Pending with no node. Operator
	// config (lifecycle.schedulingRetry); nil leaves such a pod to the
	// scheduler's own queue and to the attempt's deadline.
	SchedulingRetry *SchedulingRetryPolicy

	// AbandonedReplacementGrace is the termination grace a rollout gives a
	// replacement pod it abandons before the pod ever carried the serving
	// gate: a surge replacement superseded by a newer revision, or retired
	// after its attempt failed, while still pulling, scheduling or failing
	// readiness. Such a pod has never been in rotation and owes no
	// in-flight work, and its own terminationGracePeriodSeconds would
	// otherwise hold its surge slot for that long. Operator config
	// (lifecycle.abandonedReplacementGracePeriod); zero or negative leaves
	// every abandoned replacement its own grace.
	AbandonedReplacementGrace time.Duration

	// GangRestartGrace is the termination grace a Restart gives the old
	// pods of a multi-pod Instance it rebuilds. The restart has already
	// taken them out of traffic, and without the member the gang lost they
	// cannot finish the requests they hold. Their own
	// terminationGracePeriodSeconds would only keep the rebuilt pods, which
	// reuse their names, waiting. Operator config
	// (lifecycle.gangRestartGracePeriod); zero or negative leaves every old
	// pod its own grace.
	GangRestartGrace time.Duration

	// MigrationAudit bounds migration admission against the owner's
	// migration records. nil = unconfigured → a request is held until
	// the caps exist (they are the only thing bounding destructive
	// churn), never admitted unbounded and never failed for it.
	MigrationAudit *MigrationAuditPolicy

	// Requeue is the per-pass wake-up cadence. Zero fields (unconfigured)
	// leave progress to watch events and the controller's rate-limited
	// backoff.
	Requeue RequeueIntervals

	// PassWake collects a wake-up an op pass owes for a wait that raises
	// no watch event of its own: work held on operator configuration, or
	// a pod read inside the stuck-pod grace. The dispatcher allocates it
	// per pass and folds it into the result.
	PassWake *PassWake

	// Swept records the pods the force-delete sweep removed this pass, so
	// an operation that reaches one of them on the same observation issues
	// no second delete. The dispatcher allocates it per pass.
	Swept *SweptPods

	// SurgeIndexes hands out the Instance indexes the surges of this pass
	// take, each the lowest free one, from one reading of the rows. The
	// dispatcher allocates it per pass; read it through
	// SurgeIndexAllocator, which serves a verb run outside a pass too.
	SurgeIndexes *SurgeIndexAllocator

	// Held is the set of Instances the roll's partition keeps on the
	// revision they run this pass, read once against the roll target and
	// shared by the restart selection, the update selection and the
	// create pass. The dispatcher allocates it per pass and the first
	// reader fills it (ops.RollHeldIndices); nil, outside a pass, reads
	// the rows on every ask.
	Held *HeldInstances

	// Gangs carries what each multi-pod Instance's PodGroup says about
	// its gang, recorded by the PodGroup pass that runs ahead of the
	// dispatcher. The pod-create choke point reads it to keep members off
	// a group name this owner cannot use, and the escalation pass reads
	// it as the gang's own failure evidence. Nil is safe (every method
	// no-ops): a caller that wires no observation simply sees a gang that
	// reports nothing.
	Gangs *GangObservations

	// Pacing collects the wake-up the apiserver itself asked for while
	// refusing writes during this pass. The op entry points report
	// progress as (done, error) and have no result channel of their own,
	// so a server-suggested Retry-After is deposited here and folded into
	// the pass's requeue by the dispatcher. Reconcile allocates one per
	// pass; nil is safe (every method no-ops) for adapters and tests that
	// call an op directly.
	Pacing *APIPacing

	// PromoteWindow collects the shortest minReadySeconds remainder a
	// promote is waiting out this pass, for the same reason Pacing exists:
	// the window elapsing produces no watch event, so the waiting path
	// deposits the remainder here and the dispatcher folds it into the
	// pass's requeue. Reconcile allocates one per pass; nil is safe (every
	// method no-ops) for adapters and tests that call an op directly.
	PromoteWindow *PromoteWindow

	// Disposition carries the operator-config inputs the terminal-failure
	// disposition (DecideExpiredAttempt) branches on. The zero value
	// fails safe (no relocation, terminal branch for non-workload-caused
	// failures). MigrationMode is plan-derived: the escalation pass
	// overlays ComponentPlan.MigrationMode, so adapters leave it zero.
	Disposition DispositionDeps

	// Clock mirrors Deps.Clock for helpers that receive only the input.
	// See Deps.Now for the rule.
	Clock clock.Clock
}

// InFlightStarts identifies the instances whose starts this pass has charged to each budget.
// A rebuild that skips the unavailability check remains visible through its row.
// A surge still uses a slot for its extra pods.
type InFlightStarts struct {
	// Surge is the surge starts this pass charged to the gate.
	Surge int32
	// Unavailable is the drain-first starts this pass charged to the gate.
	Unavailable int32
	// Instances are the Instances the two counters stand for, in the order
	// the pass charged them.
	Instances []int32
}

// ErrStatusOwnerGone reports that the object owning a requested atomic status
// transition disappeared before the transition could commit. Callers that
// guard an external effect must treat it as an aborted write, even though
// ordinary idempotent status writers may translate it to a successful no-op.
var ErrStatusOwnerGone = errors.New("status owner is gone")

// ErrStatusMutationPrecondition reports that an authoritative owner/status
// snapshot does not match the decision that produced a mutation batch.
// The complete batch is rejected and callers must replan before effects.
var ErrStatusMutationPrecondition = errors.New("status mutation precondition failed")

// ComponentPodSnapshot is one authoritative Component Pod LIST represented
// both as the complete set and as per-Instance buckets. OwnerUID identifies
// the controller owner that filtered the set. The two views share Pod pointers
// and are immutable for the lifetime of a reconcile pass.
type ComponentPodSnapshot struct {
	OwnerUID   k8stypes.UID
	Pods       []*corev1.Pod
	ByInstance map[int32][]*corev1.Pod
}

// InstanceMutationSnapshot is the authoritative owner/status view presented
// to a batch precondition on every conflict attempt.
type InstanceMutationSnapshot struct {
	OwnerUID        k8stypes.UID
	OwnerGeneration int64
	Instances       map[int32]InstanceStatus
}

// InstanceMutation is one buffered InstanceStatus mutation, keyed by Instance
// index. An upsert sets Mutate; a removal sets Remove and leaves Mutate nil.
// Precondition can reject a mutation against the fresh status snapshot.
// OnCommit receives isolated copies of the exact before/after values only after
// the containing status write commits; nil identifies an absent side. A
// mutation with OnCommit requires its index to appear only once in the batch.
type InstanceMutation struct {
	Index        int32
	Mutate       func(*InstanceStatus) bool
	Remove       bool
	Precondition func(*InstanceStatus) bool
	// BatchPrecondition guards the complete mutation set. When any batch
	// precondition rejects the fresh snapshot, no mutation in the set is
	// applied. Callers normally attach one shared guard to the first mutation.
	BatchPrecondition func(InstanceMutationSnapshot) bool
	// Postcondition identifies this mutation's committed representation after
	// an ambiguous status-update response. Every mutation in a confirmable
	// batch supplies one; removals are confirmed by authoritative absence.
	Postcondition func(*InstanceStatus) bool
	OnCommit      func(previous, current *InstanceStatus)
	// UnchangedOnCopy reports that the caller applied Mutate to the row as
	// the pass holds it and nothing changed. A batch whose every mutation
	// says so, with no retry record to move, has nothing to write: the
	// writer answers it without a live read and without running Mutate
	// again. The pass's copy carries every row written in the pass, so the
	// live rows can differ from it only by a write the cache has not shown
	// yet, which the next pass reads.
	UnchangedOnCopy bool
}

// DispositionDeps carries the operator-config inputs and adapter hooks
// the disposition branches on. Resolved once per reconcile by the
// adapter.
type DispositionDeps struct {
	// AutoMigrateMaxAttempts bounds the relocation branch per
	// (component, instance) against the audit ledger's AutoRecover
	// entry count. <= 0 (unconfigured) disables relocation entirely.
	AutoMigrateMaxAttempts int32
	// MigrationMode is the effective migration disposition from the
	// plan (MigrationModeOrDefault). Only Auto (and its Surge spelling
	// alias) enables relocation; the zero value fails safe to the
	// terminal branch.
	MigrationMode MigrationMode
	// PodSpec / WorkerPodSpec are the Component's desired pod templates
	// (leader/single-pod and worker role). The relocation branch
	// consults their REQUIRED node affinity before recording a
	// directive: when excluding the suspect node (plus the instance's
	// already-recorded exclusions) would leave a template unschedulable
	// — e.g. a required In[node] pin on the wedged node — the attempt
	// disposes terminal instead of recording an unsatisfiable exclusion
	// that would leave the rebuild permanently Pending. Nil skips the
	// guard.
	PodSpec       *corev1.PodSpec
	WorkerPodSpec *corev1.PodSpec
	// OnRelocationDirective, when non-nil, is invoked once per recorded
	// relocation directive with the component name — the adapter's
	// metrics hook (the IR adapter wires the auto-migration counter).
	OnRelocationDirective func(component string)
}

// ForceDeletePolicy configures the stuck-Terminating force-delete
// escalation: a Terminating pod overdue past its own deletion deadline
// by OverdueSlack, on a node whose unreachable evidence is at least
// NodeUnreachableThreshold old, may be force-deleted. Config-driven
// (chart values → inferenceservice-config); nil means unconfigured and
// the escalation is disabled entirely. Both durations are always > 0
// when the policy is non-nil (config validation rejects anything else).
type ForceDeletePolicy struct {
	// OverdueSlack is how long past the pod's own DeletionTimestamp
	// (which already includes the pod's own grace period) a Terminating
	// pod must be before it counts as wedged.
	OverdueSlack time.Duration
	// NodeUnreachableThreshold is the minimum age of the node's
	// unreachable evidence (taint TimeAdded / NotReady
	// LastTransitionTime, or the Node object gone) before the
	// escalation may act.
	NodeUnreachableThreshold time.Duration
	// SkipGracePeriodOnUnreachableNode lets a pod go before its deletion
	// deadline plus OverdueSlack once its node's kubelet has stopped
	// reporting (NodeReady Unknown or the unreachable taint) for at least
	// NodeUnreachableThreshold, counted from the later of the two when the
	// node shows both. A node that is gone, or whose kubelet still posts
	// NodeReady, keeps the pod waiting either way.
	SkipGracePeriodOnUnreachableNode bool
}

// RequeueIntervals paces the passes that must re-check progress no watch
// event will announce: an operation still converging, and a gate denying
// work while nothing in the cluster changes. Config-driven (chart values
// → inferenceservice-config); a zero field means unconfigured and the
// pass returns a plain requeue that rides the controller's rate-limited
// backoff instead of a cadence the binary invented.
type RequeueIntervals struct {
	// Operation is the wait between passes while a Create, Update,
	// Restart, or Migrate operation is in flight.
	Operation time.Duration
	// Gate is the wait while a rollout gate denies the pass — shorter
	// than Operation, because the peer that releases it may catch up on
	// the very next reconcile.
	Gate time.Duration
}

// MigrationAuditPolicy bounds how much migration EXECUTION one owner may
// have in flight and how fast new work may be admitted, and how far back
// the owner's terminal migration records are kept. Config-driven (chart
// values → inferenceservice-config); nil means unconfigured, and because
// the caps are what stop a requester from flooding the destructive-action
// pipeline, an unconfigured policy holds requests rather than admitting
// them without a bound. Every field is > 0 when the policy is non-nil (config
// validation rejects anything else).
type MigrationAuditPolicy struct {
	// MaxInFlight is the ceiling on EXECUTING migration records on the
	// owner — non-terminal with an allocated surge.
	MaxInFlight int32
	// MaxPerWindow is the ceiling on migration records of any phase whose
	// surge was allocated inside the trailing Window.
	MaxPerWindow int32
	// Window is the trailing window MaxPerWindow counts over. The
	// status-record trim shares it: terminal records completed longer ago
	// than this are pruned from the owner's status.
	Window time.Duration
}

// SchedulingRetryPolicy bounds how the controller asks the scheduler again
// for a pod of a multi-pod Instance that stays Pending with no node while
// its attempt is open. After is how long the pod may wait for a node,
// measured from its creation or from the scheduler's last PodScheduled
// ruling, before the first write; the k-th write waits k times as long.
// MaxAttempts caps the writes per pod. Config-driven
// (lifecycle.schedulingRetry); nil means unconfigured and no pod is ever
// written for it. Both fields are positive when the policy is non-nil
// (config validation rejects anything else).
type SchedulingRetryPolicy struct {
	After       time.Duration
	MaxAttempts int32
}

// GangScheduleTimeoutClamp is the range of ScheduleTimeoutSeconds the gang
// scheduler accepts. A multi-pod Instance's PodGroup carries the placement
// grace (ReconcileInput.UnschedulableGrace) as its timeout, so the scheduler
// and OME give up on an unplaceable gang together; a grace outside this
// range is raised to Min or lowered to Max, and the two clocks then part by
// the difference. Config-driven (chart values → inferenceservice-config);
// nil means unconfigured and the grace is passed through as it is. Both
// durations are > 0 and Min <= Max when the clamp is non-nil (config
// validation rejects anything else).
type GangScheduleTimeoutClamp struct {
	// Min is the floor a positive grace is raised to. A zero grace is not
	// raised: it leaves the field unset, since OME then has no clock either.
	Min time.Duration
	// Max is the ceiling the grace is lowered to.
	Max time.Duration
}

// Now returns the injected clock's time, or time.Now() when no clock
// is wired. Lifecycle code holding a Deps or ReconcileInput should read
// time through Now, not time.Now(); subpackages without a seam
// (audit, podreadiness, gang) still read real time.
func (r *ReconcileInput) Now() time.Time {
	if r.Clock != nil {
		return r.Clock.Now()
	}
	return time.Now()
}

// AuditOwner is the object the Component's audit record (the ConfigMap of
// moves, node exclusions and force deletes) hangs off, with its kind: the
// record owner the adapter set, else the owner object itself.
func (in *ReconcileInput) AuditOwner() (client.Object, schema.GroupVersionKind) {
	if in.LedgerOwner != nil {
		return in.LedgerOwner, in.LedgerOwnerGVK
	}
	return in.OwnerObject, in.OwnerGVK
}

// SurgeIndexAllocator is the pass's allocator of surge indexes, or, for a
// verb run outside a pass, a fresh one over the rows as they stand.
func (in *ReconcileInput) SurgeIndexAllocator() *SurgeIndexAllocator {
	if in.SurgeIndexes != nil {
		return in.SurgeIndexes
	}
	return NewSurgeIndexAllocator(in.ObservedState.InstanceStatuses)
}
