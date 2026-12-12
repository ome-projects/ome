package replay

import (
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// TickView is the read-only picture of one tick an observer receives once
// the pass and the deadline park/rearm step have run. Rows, retry blocks
// and migration records are copies; pods and endpoints are read live from
// the fake apiserver, as the next pass will list them.
type TickView struct {
	// Tick is the timeline tick the pass ran for.
	Tick int
	// Now is the injected clock after the tick's events.
	Now time.Time
	// Rows are the owner's rows after the pass, each carrying the PodCount,
	// ServingPodCount and AvailablePodCount the status publication wrote
	// for the next pass to read: counted over the pod set the pass started
	// from, before its own creates, deletes and gate writes, against the
	// rotation and the clock after the pass.
	Rows []types.InstanceStatus
	// PublishedPhases holds the phase a cluster client would read for each row.
	PublishedPhases map[int32]types.InstancePhase
	// RetryBlocks are the owner's per-revision retry blocks after the pass.
	RetryBlocks []types.RetryBlock
	// Migrations are the owner's migration records after the pass, in the
	// order they were recorded.
	Migrations []types.MigrationRecord
	// AuditConfigMap and AuditReadError describe the live read when ReadAudit is set.
	// A missing ConfigMap has empty history. Other errors leave the history unknown.
	AuditConfigMap *corev1.ConfigMap
	AuditReadError error
	// Pods buckets the Component's pods by Instance index as the apiserver
	// lists them after the pass, Terminating pods included.
	Pods map[int32][]*corev1.Pod
	// Routed maps a pod name to the per-revision routed Service whose
	// EndpointSlice publishes it as an available endpoint. A pod absent
	// from the map is in no routed rotation.
	Routed map[string]string
	// Services holds the namespace's stored Services when the observer requests them.
	Services []corev1.Service
	// Holds are the rollout holds the pass recorded, in order. A cleared
	// hold is not a hold and is not listed.
	Holds []types.RolloutHold
	// Commits are the row writes the store resolved during the tick, in
	// commit order, rejected and no-change mutations included.
	Commits []RowCommit
	// RetryCommits are the retry-block writes the store resolved during
	// the tick, in commit order.
	RetryCommits []RetryBlockCommit
	// MigrationWrites are the migration record writes the pass made during
	// the tick, in order: every append, and every mutation that changed a
	// record. A mutation that changed nothing is not listed.
	MigrationWrites []MigrationCommit
	// Spec is the desired spec the pass ran against.
	Spec TickSpec
	// StuckPodGrace is the configured grace a pod may fail its readiness
	// for before the engine reads it as out of service.
	StuckPodGrace time.Duration
	// PodWrites are the writes the engine made to pods during the tick, in
	// order, each with the pod as the apiserver stored it once the write
	// landed. The driver's own staging writes are not listed.
	PodWrites   []PodWrite
	imageWrites map[k8stypes.UID]podImageWrite
	// Revisions are the stored revisions of the Component after the pass,
	// keyed by the hash a pod's revision label carries.
	Revisions map[string]RevisionTemplate
	// RollTarget is the revision the pass rolled toward: the one the spec
	// renders, or the one a rollback names. A tick no pass ran in keeps the
	// last pass's.
	RollTarget string
}

type podImageWrite struct {
	label, container, previous, image string
}

// PodForRevisionCheck supplies OME's last image while the same runner carries
// the external writer's image under the same revision label.
func (v TickView) PodForRevisionCheck(pod *corev1.Pod) *corev1.Pod {
	edit, ok := v.imageWrites[pod.UID]
	if ok && edit.label == pod.Labels[query.LabelRevisionHash] {
		for i, c := range pod.Spec.Containers {
			if c.Name == edit.container && c.Image == edit.image {
				pod = pod.DeepCopy()
				pod.Spec.Containers[i].Image = edit.previous
				break
			}
		}
	}
	return pod
}

// PodWrite is one write the engine made to a pod, with the pod as the
// apiserver stored it once the write landed.
type PodWrite struct {
	// Verb is the trace's name for the write: create, patch, update, or
	// the subresource form such as status-patch.
	Verb string
	Pod  *corev1.Pod
	// PreviousRevision is the revision before a write to the same live UID.
	PreviousRevision string
}

// RevisionTemplate is what a stored revision asks a pod to run: the images,
// the literal env values and the resource requests of the leader and worker
// templates, and the pod template's own labels and annotations.
type RevisionTemplate struct {
	PairingProtocol string
	Images          map[string]string
	WorkerImages    map[string]string
	// Env and WorkerEnv are the env values a template sets by a literal, by
	// container and by name, init containers included. A value the template
	// reads from another source is not listed.
	Env       map[string]map[string]string
	WorkerEnv map[string]map[string]string
	// Requests and WorkerRequests are the resource requests a template sets,
	// by container, init containers included.
	Requests       map[string]corev1.ResourceList
	WorkerRequests map[string]corev1.ResourceList
	Labels         map[string]string
	Annotations    map[string]string
}

// MigrationCommit is one migration record write as the driver applied it.
// Before is nil for an append; both are copies.
type MigrationCommit struct {
	RequestUUID string
	Appended    bool
	Before      *types.MigrationRecord
	After       *types.MigrationRecord
}

// TickSpec is the part of the desired spec the invariants and the reading
// comparison read.
type TickSpec struct {
	Replicas int32
	// PodsPerInstance is the pod count one Instance is expected to run:
	// one, or the leader plus the workers of a gang.
	PodsPerInstance int32
	// MinReadySeconds is how long a pod holds PodReady before it counts
	// as available.
	MinReadySeconds int32
	// MaxUnavailable, MaxSurge and Partition are the rolling-update knobs
	// as the engine receives them; nil is unset.
	MaxUnavailable *intstr.IntOrString
	MaxSurge       *intstr.IntOrString
	Partition      *int32
	// StepPartition is the partition a canary step projects on the
	// Component, which the engine reads ahead of the strategy's own; nil
	// when no step projects one.
	StepPartition *int32
	// HeldTo are the budgets, in Instances, the capacity and surge-ceiling
	// invariants hold the tick to: the spec's, widened to the budget an
	// attempt still open was admitted under, since an attempt keeps the
	// budget it opened under until it lands. Nil reads the spec's budgets
	// alone, as a view built by hand does.
	HeldTo *BudgetsHeldTo
	Paused bool
	// Teardown marks the owner deleted: the plan carries no Instance and
	// every pod is on its way out.
	Teardown bool
}

// TickObserver receives the view of every tick a pass ran in.
type TickObserver func(view TickView)

// Finding is one invariant violation.
type Finding struct {
	// Invariant is the invariant's short id: I1, I3, I4, I5 or the surge
	// ceiling's.
	Invariant string
	// Index is the Instance the finding is about, or ComponentWide when
	// it is about the Component as a whole.
	Index int32
	// Class is the stable key a tally over recorded scenarios groups by:
	// the invariant, the rule and the row states involved, with no number
	// or name in it.
	Class string
	// Detail is the one-line account with the numbers and names.
	Detail string
}

// ComponentWide is the Finding.Index of a finding about the Component as
// a whole rather than one Instance.
const ComponentWide int32 = -1

// The invariant ids, as the findings and the tallies spell them.
const (
	InvariantCapacity     = "I1"
	InvariantBoundedWaits = "I3"
	InvariantStatusTruth  = "I4"
	InvariantSingleOwner  = "I5"
	InvariantLabelTruth   = "I6"
	InvariantSurgeCeiling = "ceiling"
)

// CheckInvariants runs every invariant over one tick's view.
func CheckInvariants(view TickView) []Finding {
	var findings []Finding
	findings = append(findings, CheckCapacity(view)...)
	findings = append(findings, CheckSurgeCeiling(view)...)
	findings = append(findings, CheckBoundedWaits(view)...)
	findings = append(findings, CheckStatusTruth(view)...)
	findings = append(findings, CheckSingleOwner(view)...)
	findings = append(findings, CheckOwnership(view)...)
	findings = append(findings, CheckLabelTruth(view)...)
	return findings
}

// CheckLabelTruth is invariant I6, label truth: no engine write leaves a pod
// running one revision's template under another revision's label, which the
// routed Services select by. A label naming no stored revision is not judged.
func CheckLabelTruth(view TickView) []Finding {
	var findings []Finding
	for _, write := range view.PodWrites {
		pod := write.Pod
		if pod == nil {
			continue
		}
		hash := pod.Labels[query.LabelRevisionHash]
		template, known := view.Revisions[hash]
		if !known {
			continue
		}
		why := PodTemplateDisagreement(view.PodForRevisionCheck(pod), template)
		if why == "" {
			continue
		}
		index, _ := query.InstanceIdxFromLabels(pod)
		findings = append(findings, Finding{
			Invariant: InvariantLabelTruth,
			Index:     index,
			Class:     fmt.Sprintf("%s/label-template-apart[%s]", InvariantLabelTruth, write.Verb),
			Detail:    fmt.Sprintf("pod %s after its %s carries revision label %s but %s", pod.Name, write.Verb, hash, why),
		})
	}
	return findings
}

// PodTemplateDisagreement says how a pod differs from the template its label
// names, empty when it does not. It reports the first group that differs:
// pairing label, container images, labels, then annotations.
func PodTemplateDisagreement(pod *corev1.Pod, template RevisionTemplate) string {
	if why := pairingLabelDisagreement(pod, template.PairingProtocol); why != "" {
		return why
	}
	if why := containerImageDisagreement(pod, templateImagesForPod(pod, template)); why != "" {
		return why
	}
	if why := templateMetadataDisagreement("label", pod.Labels, template.Labels, query.WorkloadOwnedLabel); why != "" {
		return why
	}
	return templateMetadataDisagreement("annotation", pod.Annotations, template.Annotations, query.WorkloadOwnedPodAnnotation)
}

// pairingLabelDisagreement checks the pairing label's value and presence.
// A revision with no protocol asks for no label, not an empty one.
func pairingLabelDisagreement(pod *corev1.Pod, specified string) string {
	token, present := pod.Labels[query.LabelPairingProtocol]
	if token == specified && present == (specified != "") {
		return ""
	}
	return fmt.Sprintf("carries pairing label %q (present=%t) where its revision specifies %q", token, present, specified)
}

// templateImagesForPod picks the worker images for a worker pod when the
// template carries a worker set. Every other pod reads the main set.
func templateImagesForPod(pod *corev1.Pod, template RevisionTemplate) map[string]string {
	if pod.Labels[query.LabelRunner] == RunnerWorker && template.WorkerImages != nil {
		return template.WorkerImages
	}
	return template.Images
}

// containerImageDisagreement reports the first template container, in name
// order, whose image differs from the pod's. Extra containers are ignored.
func containerImageDisagreement(pod *corev1.Pod, images map[string]string) string {
	running := make(map[string]string, len(pod.Spec.Containers))
	for _, container := range pod.Spec.Containers {
		running[container.Name] = container.Image
	}
	for _, name := range sortedKeys(images) {
		if got := running[name]; got != images[name] {
			return fmt.Sprintf("runs container %s at %s where that revision's template has %s", name, orNil(got), images[name])
		}
	}
	return ""
}

// templateMetadataDisagreement reports the first template label or
// annotation, in key order, whose value differs from the pod's. Keys the
// workload writes itself are not template and are skipped.
func templateMetadataDisagreement(kind string, actual, specified map[string]string, workloadOwned func(string) bool) string {
	for _, key := range sortedKeys(specified) {
		if workloadOwned(key) {
			continue
		}
		if got := actual[key]; got != specified[key] {
			return fmt.Sprintf("carries %s %s=%s where that revision's template has %s", kind, key, orNil(got), specified[key])
		}
	}
	return ""
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// CheckCapacity is invariant I1, capacity: the pods that are Ready,
// serving and in a routed Service's rotation, over every Instance, number
// at least replicas minus the resolved maxUnavailable. The budget comes
// from the engine's own PerComponentMaxUnavailableBudget, so the rounding
// is the engine's; an unset budget caps nothing and the check is skipped,
// as it is for a deleted owner. This driver counts serving pods on one side.
// The InferenceService replay driver can also count their partners.
func CheckCapacity(view TickView) []Finding {
	if view.Spec.Teardown {
		return nil
	}
	budget, specBudget := view.Spec.drainBudget()
	if budget == escalation.BudgetNoLimit {
		return nil
	}
	floor := view.Spec.Replicas - budget
	if floor <= 0 {
		return nil
	}
	var serving int32
	servingByIndex := map[int32]int32{}
	for index, pods := range view.Pods {
		for _, pod := range pods {
			if servesInRotation(view, pod) {
				serving++
				servingByIndex[index]++
			}
		}
	}
	if serving >= floor {
		return nil
	}
	return []Finding{{
		Invariant: InvariantCapacity,
		Index:     ComponentWide,
		Class:     fmt.Sprintf("%s/below-floor[%s]", InvariantCapacity, darkInstanceLabels(view, servingByIndex)),
		Detail: fmt.Sprintf("%d pod(s) serve in a routed rotation; the floor is %d (replicas %d minus maxUnavailable %d%s)",
			serving, floor, view.Spec.Replicas, budget, widenedClause(budget, specBudget)),
	}}
}

// drainBudget is the unavailability budget the tick is held to and the
// spec's own: the same number unless an attempt still open was admitted
// under a wider one.
func (s TickSpec) drainBudget() (budget, specBudget int32) {
	specBudget = escalation.PerComponentMaxUnavailableBudget(&types.RollingUpdate{MaxUnavailable: s.MaxUnavailable}, s.Replicas)
	if s.HeldTo == nil {
		return specBudget, specBudget
	}
	return s.HeldTo.MaxUnavailable, specBudget
}

// surgeBudget is the surge allowance the tick is held to and the spec's
// own, read as drainBudget reads the drain budget.
func (s TickSpec) surgeBudget() (allowance, specAllowance int32) {
	specAllowance = escalation.PerComponentMaxSurgeBudget(&types.RollingUpdate{MaxSurge: s.MaxSurge}, s.Replicas)
	if s.HeldTo == nil {
		return specAllowance, specAllowance
	}
	return s.HeldTo.MaxSurge, specAllowance
}

// widenedClause names the spec's own budget when an open attempt widened
// the one the tick is held to, and is empty otherwise.
func widenedClause(budget, specBudget int32) string {
	if budget == specBudget {
		return ""
	}
	return fmt.Sprintf(", widened from the spec's %d by an attempt still open", specBudget)
}

// A terminal pod cannot serve, even if its last readiness report and endpoint still say it can.
func servesInRotation(view TickView, pod *corev1.Pod) bool {
	return !query.IsTerminalPod(pod) && podreadiness.ReadyAndServing(pod) && view.Routed[pod.Name] != ""
}

// darkInstanceLabels names the states of the Instances that serve nothing,
// sorted and deduplicated, with a marker when fewer rows exist than
// replicas. It is the part of a capacity class that says why the floor was
// missed.
func darkInstanceLabels(view TickView, servingByIndex map[int32]int32) string {
	labels := map[string]struct{}{}
	for i := range view.Rows {
		row := &view.Rows[i]
		if servingByIndex[row.Index] == 0 {
			labels[stateLabel(row)] = struct{}{}
		}
	}
	if int32(len(view.Rows)) < view.Spec.Replicas {
		labels["no-row"] = struct{}{}
	}
	return joinSorted(labels)
}

// CheckSurgeCeiling is the surge ceiling: the Component never runs more
// live pods than its desired set plus its surge allowance, counted in
// pods of one Instance each. A pod is live when it exists, is not being
// deleted and has not reached a terminal phase. The allowance is the
// plan's maxSurge, resolved through the engine's own
// PerComponentMaxSurgeBudget. A plan that declares no maxSurge caps
// nothing at this layer, and the engine then admits at most one
// replacement per Instance at a time, so the allowance is one Instance
// per replica. A deleted owner is not checked. The class names the
// allowance in force and the states of the Instances holding pods beyond
// the desired set: an index past replicas, or more live pods than one
// Instance runs.
func CheckSurgeCeiling(view TickView) []Finding {
	if view.Spec.Teardown || view.Spec.PodsPerInstance <= 0 {
		return nil
	}
	allowance, specAllowance := view.Spec.surgeBudget()
	bound := "maxSurge"
	if allowance == escalation.BudgetNoLimit {
		allowance, bound = view.Spec.Replicas, "unbudgeted"
	}
	ceiling := (view.Spec.Replicas + allowance) * view.Spec.PodsPerInstance
	var live int32
	liveByIndex := map[int32]int32{}
	for index, pods := range view.Pods {
		for _, pod := range pods {
			if livePod(pod) {
				live++
				liveByIndex[index]++
			}
		}
	}
	if live <= ceiling {
		return nil
	}
	return []Finding{{
		Invariant: InvariantSurgeCeiling,
		Index:     ComponentWide,
		Class: fmt.Sprintf("%s/live-pods-over[%s][%s]", InvariantSurgeCeiling, bound,
			surplusInstanceLabels(view, liveByIndex)),
		Detail: fmt.Sprintf("%d live pod(s); the ceiling is %d (replicas %d plus a %s allowance of %d%s, %d pod(s) per Instance)",
			live, ceiling, view.Spec.Replicas, bound, allowance, widenedClause(allowance, specAllowance), view.Spec.PodsPerInstance),
	}}
}

// livePod reports whether a pod still holds a slot: it exists, no deletion
// has been requested and the kubelet runs it, or will.
func livePod(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp == nil && !query.IsTerminalPod(pod)
}

// surplusInstanceLabels names the states of the Instances that hold pods
// beyond the desired set, sorted and deduplicated, with a marker for an
// index that has pods and no row.
func surplusInstanceLabels(view TickView, liveByIndex map[int32]int32) string {
	rows := map[int32]*types.InstanceStatus{}
	for i := range view.Rows {
		rows[view.Rows[i].Index] = &view.Rows[i]
	}
	labels := map[string]struct{}{}
	for index, live := range liveByIndex {
		if index < view.Spec.Replicas && live <= view.Spec.PodsPerInstance {
			continue
		}
		if row, ok := rows[index]; ok {
			labels[stateLabel(row)] = struct{}{}
		} else {
			labels["no-row"] = struct{}{}
		}
	}
	return joinSorted(labels)
}

// CheckBoundedWaits is invariant I3, bounded waits: an operation still in
// flight past its deadline names what it waits on, or the pass recorded a
// rollout hold for the Component. A settled row runs no clock, and a
// parked (zero) deadline is a wait the adapter has already explained.
func CheckBoundedWaits(view TickView) []Finding {
	if len(view.Holds) > 0 {
		return nil
	}
	var findings []Finding
	for i := range view.Rows {
		row := &view.Rows[i]
		if !types.InFlight(row) {
			continue
		}
		op := row.Operation
		if op == nil || op.Deadline.IsZero() || !view.Now.After(op.Deadline.Time) || op.Waiting != "" {
			continue
		}
		findings = append(findings, Finding{
			Invariant: InvariantBoundedWaits,
			Index:     row.Index,
			Class:     fmt.Sprintf("%s/overdue-unexplained[%s]", InvariantBoundedWaits, stateLabel(row)),
			Detail: fmt.Sprintf("index %d: %s/%s passed its deadline %s ago with no waiting reason and no hold recorded",
				row.Index, op.Type, op.Step, view.Now.Sub(op.Deadline.Time)),
		})
	}
	return findings
}

// CheckStatusTruth is invariant I4, status truth: a Ready row has a pod
// that is Ready and serving; a Failed row has none, unless its LastFailure
// names a replacement attempt beside a serving source; and a row's
// PodCount is the number of pods the apiserver lists for its Instance.
// The published ServingPodCount is set beside the reading of the pods by
// CompareReadings, not here.
func CheckStatusTruth(view TickView) []Finding {
	var findings []Finding
	for i := range view.Rows {
		row := &view.Rows[i]
		pods := view.Pods[row.Index]
		if finding, ok := rowPhaseFinding(row, pods, servingPodNames(pods)); ok {
			findings = append(findings, finding)
		}
		if finding, ok := podCountFinding(row, pods); ok {
			findings = append(findings, finding)
		}
	}
	return findings
}

// servingPodNames lists the pods that are Ready and serving, in listed
// order. A terminal pod serves nothing, whatever its conditions read.
func servingPodNames(pods []*corev1.Pod) []string {
	var serving []string
	for _, pod := range pods {
		if !query.IsTerminalPod(pod) && podreadiness.ReadyAndServing(pod) {
			serving = append(serving, pod.Name)
		}
	}
	return serving
}

func rowPhaseFinding(row *types.InstanceStatus, pods []*corev1.Pod, serving []string) (Finding, bool) {
	switch row.Phase {
	case types.InstancePhaseReady:
		return readyRowFinding(row, pods, serving)
	case types.InstancePhaseFailed:
		return failedRowFinding(row, serving)
	}
	return Finding{}, false
}

func readyRowFinding(row *types.InstanceStatus, pods []*corev1.Pod, serving []string) (Finding, bool) {
	if len(serving) > 0 {
		return Finding{}, false
	}
	return Finding{
		Invariant: InvariantStatusTruth,
		Index:     row.Index,
		Class:     fmt.Sprintf("%s/ready-row-dark[%s]", InvariantStatusTruth, darkReason(pods)),
		Detail:    fmt.Sprintf("index %d is Ready with %d pod(s) and none Ready and serving", row.Index, len(pods)),
	}, true
}

// A Failed row can still have serving pods when its last failure names a different pod.
func failedRowFinding(row *types.InstanceStatus, serving []string) (Finding, bool) {
	if len(serving) == 0 || failureNamesReplacement(row, serving) {
		return Finding{}, false
	}
	return Finding{
		Invariant: InvariantStatusTruth,
		Index:     row.Index,
		Class:     fmt.Sprintf("%s/failed-row-serving[%s]", InvariantStatusTruth, operationLabel(row.Operation)),
		Detail: fmt.Sprintf("index %d is Failed while %s serve(s); lastFailure names %q",
			row.Index, strings.Join(serving, ","), failedPodName(row)),
	}, true
}

func podCountFinding(row *types.InstanceStatus, pods []*corev1.Pod) (Finding, bool) {
	if row.PodCount == int32(len(pods)) {
		return Finding{}, false
	}
	return Finding{
		Invariant: InvariantStatusTruth,
		Index:     row.Index,
		Class:     fmt.Sprintf("%s/podcount-differs[%s]", InvariantStatusTruth, stateLabel(row)),
		Detail:    fmt.Sprintf("index %d publishes podCount=%d but the apiserver lists %d pod(s)", row.Index, row.PodCount, len(pods)),
	}, true
}

// darkReason says why a Ready row has no pod that is Ready and serving:
// it has no pods, a pod is serving on its containers with the kubelet yet
// to fold the gate into PodReady, or its pods have lost readiness.
func darkReason(pods []*corev1.Pod) string {
	if len(pods) == 0 {
		return "no-pods"
	}
	for _, pod := range pods {
		if podreadiness.IsContainersReady(pod) && podreadiness.IsServing(pod) {
			return "pod-ready-pending"
		}
	}
	return "pods-not-serving"
}

// operationLabel names an operation for a class string.
func operationLabel(op *types.InstanceOperation) string {
	if op == nil {
		return "no-operation"
	}
	return string(op.Type) + "/" + op.Step
}

// failureNamesReplacement reports whether a Failed row's LastFailure names
// a pod other than the ones serving: the record of a replacement attempt
// that died beside a source still carrying traffic.
func failureNamesReplacement(row *types.InstanceStatus, serving []string) bool {
	name := failedPodName(row)
	if name == "" {
		return false
	}
	for _, pod := range serving {
		if pod == name {
			return false
		}
	}
	return true
}

func failedPodName(row *types.InstanceStatus) string {
	if row.LastFailure == nil {
		return ""
	}
	return row.LastFailure.PodName
}

// CheckSingleOwner is invariant I5, single owner: within one tick at most
// one committed write per index changes a row's phase or its operation's
// identity (presence, id, type or step), and no index is written under two
// operation types. A write belongs to the operation type it leaves on the
// row, or to the type it cleared. A write that only refreshes timestamps,
// counters or the waiting token is a stamp and does not count; a mutation
// that did not commit wrote nothing.
func CheckSingleOwner(view TickView) []Finding {
	return reportIdentityWrites(collectIdentityWrites(view.Commits))
}

// identityWrites records one index's committed writes that changed its
// phase or operation identity: how many, the states they moved through,
// and the operation types they belonged to.
type identityWrites struct {
	changes        int
	path           []string
	operationTypes map[string]struct{}
}

// identityWritesTable keeps the order in which committed writes first
// mentioned each index.
type identityWritesTable struct {
	byIndex map[int32]*identityWrites
	order   []int32
}

func collectIdentityWrites(commits []RowCommit) *identityWritesTable {
	table := &identityWritesTable{byIndex: map[int32]*identityWrites{}}
	for _, commit := range commits {
		if commit.Outcome != PreconditionOK {
			continue
		}
		writes := table.findOrStartIndexHistory(commit)
		if identityChanged(commit.Before, commit.After) {
			writes.recordChange(commit)
		}
	}
	return table
}

// The first committed write sets the starting state and the report order for its index.
func (table *identityWritesTable) findOrStartIndexHistory(commit RowCommit) *identityWrites {
	writes := table.byIndex[commit.Index]
	if writes == nil {
		writes = &identityWrites{
			operationTypes: map[string]struct{}{},
			path:           []string{stateLabel(commit.Before)},
		}
		table.byIndex[commit.Index] = writes
		table.order = append(table.order, commit.Index)
	}
	return writes
}

func (writes *identityWrites) recordChange(commit RowCommit) {
	writes.changes++
	writes.path = append(writes.path, afterLabel(commit))
	if operationType := writtenUnder(commit); operationType != "" {
		writes.operationTypes[operationType] = struct{}{}
	}
}

// reportIdentityWrites reports each index in first-committed order: its
// identity-writes finding first, then its operation-types finding.
func reportIdentityWrites(table *identityWritesTable) []Finding {
	var findings []Finding
	for _, index := range table.order {
		writes := table.byIndex[index]
		if finding, ok := identityWritesFinding(index, writes); ok {
			findings = append(findings, finding)
		}
		if finding, ok := operationTypesFinding(index, writes); ok {
			findings = append(findings, finding)
		}
	}
	return findings
}

func identityWritesFinding(index int32, writes *identityWrites) (Finding, bool) {
	if writes.changes <= 1 {
		return Finding{}, false
	}
	return Finding{
		Invariant: InvariantSingleOwner,
		Index:     index,
		Class:     fmt.Sprintf("%s/identity-writes[%s]", InvariantSingleOwner, strings.Join(writes.path, ">")),
		Detail: fmt.Sprintf("index %d took %d committed writes changing its phase or operation in one tick: %s",
			index, writes.changes, strings.Join(writes.path, " > ")),
	}, true
}

func operationTypesFinding(index int32, writes *identityWrites) (Finding, bool) {
	if len(writes.operationTypes) <= 1 {
		return Finding{}, false
	}
	return Finding{
		Invariant: InvariantSingleOwner,
		Index:     index,
		Class:     fmt.Sprintf("%s/two-operation-types[%s]", InvariantSingleOwner, joinSorted(writes.operationTypes)),
		Detail:    fmt.Sprintf("index %d was written under operation types %s in one tick", index, joinSorted(writes.operationTypes)),
	}, true
}

// CheckOwnership reports operations that write the same Instance in one tick.
// It also reports rows that leave a migration while the open record goes unwritten.
func CheckOwnership(view TickView) []Finding {
	owned := collectOwners(view)
	findings := reportTwoOwners(owned)
	return appendRowsLeavingOpenMigrations(findings, view)
}

// instanceOwners records the operations and row states seen for one Instance.
type instanceOwners struct {
	owners map[string]struct{}
	path   []string
}

// ownershipTable keeps the order in which the tick first mentioned each Instance.
type ownershipTable struct {
	byIndex map[int32]*instanceOwners
	order   []int32
}

// An ownerless write still sets the Instance's place in the report.
func (t *ownershipTable) claim(index int32, owner string) *instanceOwners {
	tracked := t.byIndex[index]
	if tracked == nil {
		tracked = &instanceOwners{owners: map[string]struct{}{}}
		t.byIndex[index] = tracked
		t.order = append(t.order, index)
	}
	if owner != "" {
		tracked.owners[owner] = struct{}{}
	}
	return tracked
}

// collectOwners reads row writes first because they set the order of reported Instances.
func collectOwners(view TickView) *ownershipTable {
	owned := &ownershipTable{byIndex: map[int32]*instanceOwners{}}
	claimRowOwners(owned, view.Commits)
	for _, block := range view.RetryCommits {
		claimRetryOwners(owned, view.Commits, block)
	}
	for _, write := range view.MigrationWrites {
		claimMigrationOwners(owned, write)
	}
	return owned
}

// A row write belongs to the operation it leaves on the row, or the one it clears.
func claimRowOwners(owned *ownershipTable, commits []RowCommit) {
	for _, commit := range commits {
		if commit.Outcome != PreconditionOK {
			continue
		}
		tracked := owned.claim(commit.Index, writtenUnder(commit))
		if len(tracked.path) == 0 {
			tracked.path = append(tracked.path, stateLabel(commit.Before))
		}
		if identityChanged(commit.Before, commit.After) {
			tracked.path = append(tracked.path, afterLabel(commit))
		}
	}
}

// A retry counts against the operation each row carried before the matching write.
func claimRetryOwners(owned *ownershipTable, commits []RowCommit, block RetryBlockCommit) {
	for _, commit := range commits {
		if commit.Outcome != PreconditionOK || commit.Batch != block.Batch {
			continue
		}
		owned.claim(commit.Index, chargedUnder(commit))
	}
}

// A migration owns every source and replacement named on either side of its record write.
func claimMigrationOwners(owned *ownershipTable, write MigrationCommit) {
	for _, record := range []*types.MigrationRecord{write.Before, write.After} {
		if record == nil {
			continue
		}
		owned.claim(record.SourceInstance, string(types.InstanceOperationMigrate))
		if record.SurgeInstance != nil {
			owned.claim(*record.SurgeInstance, string(types.InstanceOperationMigrate))
		}
	}
}

// reportTwoOwners reports every Instance two operations wrote in the
// tick, in first-claim order.
func reportTwoOwners(owned *ownershipTable) []Finding {
	var findings []Finding
	for _, index := range owned.order {
		tracked := owned.byIndex[index]
		if len(tracked.owners) < 2 {
			continue
		}
		path := strings.Join(tracked.path, ">")
		if path == "" {
			// An empty path means no row write, which leaves at most the
			// one migration owner, so no finding reaches this fallback.
			path = "no-row-write"
		}
		owners := joinSorted(tracked.owners)
		findings = append(findings, Finding{
			Invariant: InvariantSingleOwner,
			Index:     index,
			Class:     fmt.Sprintf("%s/two-owners[%s][%s]", InvariantSingleOwner, owners, path),
			Detail: fmt.Sprintf("index %d had its row or records written by operations %s in one tick (row: %s)",
				index, owners, path),
		})
	}
	return findings
}

// Deleting the owner releases all its rows, including rows of open migrations.
func appendRowsLeavingOpenMigrations(findings []Finding, view TickView) []Finding {
	if view.Spec.Teardown {
		return findings
	}
	for _, commit := range view.Commits {
		if commit.Outcome != PreconditionOK || !dropsMigratePin(commit) {
			continue
		}
		record := openMigrationRecord(view, commit.Before.Operation.RequestUUID, commit.Index)
		if record == nil || migrationWritten(view, record.RequestUUID) {
			continue
		}
		findings = append(findings, Finding{
			Invariant: InvariantSingleOwner,
			Index:     commit.Index,
			Class: fmt.Sprintf("%s/pin-dropped-record-open[%s>%s]", InvariantSingleOwner,
				stateLabel(commit.Before), afterLabel(commit)),
			Detail: fmt.Sprintf("index %d dropped its Migrate pin (%s > %s) while its migration record stays %s and no pass wrote it this tick",
				commit.Index, stateLabel(commit.Before), afterLabel(commit), record.Phase),
		})
	}
	return findings
}

// chargedUnder names the operation a retry-record charge in the same
// status write counts against: the attempt the row carried before the
// write, else the operation the write left on it.
func chargedUnder(commit RowCommit) string {
	if commit.Before != nil && commit.Before.Operation != nil {
		return string(commit.Before.Operation.Type)
	}
	if commit.After != nil && commit.After.Operation != nil {
		return string(commit.After.Operation.Type)
	}
	return ""
}

// dropsMigratePin reports whether a committed write takes a Migrate
// operation off the row: the row is removed, left with no operation, or
// handed to another operation type.
func dropsMigratePin(commit RowCommit) bool {
	before := commit.Before
	if before == nil || before.Operation == nil || before.Operation.Type != types.InstanceOperationMigrate {
		return false
	}
	after := commit.After
	return commit.Remove || after == nil || after.Operation == nil || after.Operation.Type != types.InstanceOperationMigrate
}

// openMigrationRecord finds the migration record a pin names, by its
// request id when the pin carries one and otherwise by the Instance,
// provided the record is still open after the pass. A closed record, or
// none, owns no row.
func openMigrationRecord(view TickView, requestUUID string, index int32) *types.MigrationRecord {
	for i := range view.Migrations {
		record := &view.Migrations[i]
		if record.Phase.Terminal() {
			continue
		}
		if requestUUID != "" {
			if record.RequestUUID == requestUUID {
				return record
			}
			continue
		}
		if record.SourceInstance == index || (record.SurgeInstance != nil && *record.SurgeInstance == index) {
			return record
		}
	}
	return nil
}

// migrationWritten reports whether the pass wrote the record with the
// given request id.
func migrationWritten(view TickView, requestUUID string) bool {
	for _, write := range view.MigrationWrites {
		if write.RequestUUID == requestUUID {
			return true
		}
	}
	return false
}

// identityChanged reports whether a committed write moved the row's phase
// or its operation's identity. A row appearing or leaving counts; a write
// that touched only timestamps, counters or the waiting token does not.
func identityChanged(before, after *types.InstanceStatus) bool {
	if before == nil || after == nil {
		return before != after
	}
	if before.Phase != after.Phase {
		return true
	}
	if (before.Operation == nil) != (after.Operation == nil) {
		return true
	}
	if before.Operation == nil {
		return false
	}
	return before.Operation.ID != after.Operation.ID ||
		before.Operation.Type != after.Operation.Type ||
		before.Operation.Step != after.Operation.Step
}

// writtenUnder names the operation type a committed write belongs to: the
// one it leaves on the row, else the one it cleared. A write that moves
// only the phase of a row with no operation belongs to no verb.
func writtenUnder(commit RowCommit) string {
	if commit.After != nil && commit.After.Operation != nil {
		return string(commit.After.Operation.Type)
	}
	if commit.Before != nil && commit.Before.Operation != nil {
		return string(commit.Before.Operation.Type)
	}
	return ""
}

// afterLabel names the state a committed write left behind.
func afterLabel(commit RowCommit) string {
	if commit.Remove || commit.After == nil {
		return "removed"
	}
	return stateLabel(commit.After)
}

// stateLabel names a row's state for a class string: the ownership table's
// state id, Empty for no row, and Unknown for a shape the table does not
// name.
func stateLabel(row *types.InstanceStatus) string {
	state := types.StateOf(row)
	if state == types.StateUnknown {
		return "Unknown"
	}
	return string(state)
}

func joinSorted(set map[string]struct{}) string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return strings.Join(keys, ",")
}
