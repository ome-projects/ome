package replay

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sort"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	isvcstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/runner"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// containerName and servingPort are the rendered template's single
// container and its serving port; both are fixture identities, like the
// service name.
const (
	containerName = "main"
	servingPort   = 8000
	defaultRunner = types.RunnerDefault
	// heldRecordReason is the last failure a member's Held retry record
	// names; the stand-in knows no cause of its own.
	heldRecordReason = "the replacement never served"
)

// member is the InferenceReplica controller's stand-in for one Component:
// the revision pair, the per-Instance rows and the pods the scenario sets,
// published onto the replica's status before every pass as the controller
// would publish them.
type member struct {
	// A walk with individual probe reports publishes the endpoints of the pods it observes.
	headlessEndpoints      bool
	outageAvailability     bool
	observesUnassignedPods bool
	reportsProbes          bool
	component              v1beta1.ComponentType
	workers                int32
	// The worker inherits its runtime image until the service supplies its own.
	workerFromRuntime bool
	workerImage       string
	workerEnv         []corev1.EnvVar
	nodeName          string
	podNodes          map[string]podNodePlan
	terminationGrace  *int64
	// Each version keeps the template its pods run, even after the service changes.
	desired       *memberVersion
	current       *memberVersion
	target        *memberVersion
	versions      []*memberVersion
	seedProtocols map[string]string
	initialProbes runnerProbes
	rows          []rowState
	pods          []podState
	// After a /scale write the member follows the count it reads from its replica.
	// Several writes before its next pass produce one resize to the last count.
	observedScale *int32
	// A delayed status leaves the replica at its last published count until
	// the service writes the requested count to the replica spec.
	pendingScaleDown *int32
	// workloadResize replays a resize between workload passes: the member
	// reads the departing pod, its removal from traffic and its
	// disappearance on different reads.
	workloadResize bool
	// separateGangStarts reports each pod arrival of a resize on its own
	// tick: the walk names a runner on its start events.
	separateGangStarts bool
	// A rebuild admitted during this pass drains its pods after the scale-down chooses which groups to keep.
	lastResizePods map[int32][]*corev1.Pod
	// A held start or an unfinished deletion needs another pass at the same count.
	resizePending bool
	// An annotation edit can roll a pod onto a different revision of the same image.
	templateEdited bool
	annotationPass bool
	imageRoll      bool
	// The replica can publish an image edit only after the service writes its template.
	waitForImageProjection bool
	// The replica publishes a pending version after its projected spec carries the template.
	pendingTarget *memberVersion
	// stale publishes the next status as one written before the spec in
	// hand: an ObservedGeneration behind the replica's generation and no
	// template hash acknowledged, then clears.
	stale bool
	// keepStatus skips the next publish except for a promotion the stored
	// rows earned, so the status the replica carries stands as the last one
	// written, then clears.
	keepStatus bool
	// missing marks a replica the scenario removed: the member publishes
	// nothing and syncs no pod until the projector has created the object
	// again.
	missing bool
	// A resize keeps the failure count on the revision that exhausted its retries.
	heldAttempts int32
	priorRetries []v1beta1.RetryBlock
	// failedAttempts is the failed attempts of the member's push that its
	// retry schedule counted: the record for the target reads Backoff after
	// them until it is Held, released, or the push moves on. A failure the
	// environment caused is not among them.
	failedAttempts     int32
	lastCountedFailure recordedFailure
	retryPolicy        *types.RetryPolicy
	retryBlock         types.RetryBlock
	consult            *TimelineEvent
	// promoteStaged is set by an event that stands for the replica
	// controller's promotion write (member.converged, ir.converged,
	// replica.currentPromoted, ir.straggling): a promotion the rows have
	// earned lands in this publication. Every publication clears it.
	promoteStaged bool
	// promotePending records a promotion the rows earned at the previous
	// publication with no event standing for its write: the pass read
	// between the row write and the promotion, as it can once. The
	// promotion lands in the next publication whatever the scenario stages.
	promotePending bool
	// published is set by the member's first publication; before it the
	// scenario's current revision stands in for the stored one.
	published bool
	// reprojected is set between the replica's deletion and the first
	// publication onto the replica the pass projected again: that
	// publication seeds the rows Pending on the roll target, as the replica
	// controller's first pass creates them, and clears it.
	reprojected bool
	// revisions maps each template to the ControllerRevision it produced.
	revisions map[*memberVersion]*appsv1.ControllerRevision
	// readyAt is when the replica's Ready condition last flipped.
	readyAt     time.Time
	readyStatus metav1.ConditionStatus
}

// rowState is one per-Instance row as the scenario holds it.
type rowState struct {
	// A recreate raises the row's count before deleting the old pod.
	rebuilds    int64
	move        *v1beta1.InstanceOperation
	recreate    *v1beta1.InstanceOperation
	surge       *surgeWindow
	index       int32
	phase       v1beta1.OMENativeInstancePhase
	running     *memberVersion
	target      *memberVersion
	readySince  time.Time
	failurePod  string
	failureTime metav1.Time
	// served records that a Ready pod backed the row on the revision it
	// runs. A settled row whose pods are all unready publishes Restarting
	// once it has served and Pending before: the stand-in's picture of a
	// row a scenario promoted before its pod was Ready, which the engine
	// would carry as an open attempt.
	served bool
	// A repair reuses the ordinal of the running pod even after the kubelet removes it.
	repairOrdinal int32
	// A refill keeps the running revision while Create owns the missing members.
	refill *v1beta1.InstanceOperation
	// replacement is the index a gang surge builds this row's replacement
	// at while the pair stands; replaces is the source's index on that
	// replacement row. Both are nil for a single-pod surge, which adds its
	// new pod to the row itself.
	replacement *int32
	replaces    *int32
	lastAtMove  bool
	// failureReason is the reason the row's last failure recorded, published
	// on the row; empty when no failure named one.
	failureReason string
	// A replica can keep the scheduler's report after placement succeeds.
	placementFailure *v1beta1.InstanceTermination
	// draining is the replacement whose listed endpoint let the replica unroute the old pod.
	draining *memberVersion
	// waiting is the token the row's open attempt waits on in the cluster,
	// published on its operation; cleared when a pod of the attempt is
	// Ready or the attempt ends.
	waiting string
}

// The opening time belongs to the update and survives the loss of its pod.
type surgeWindow struct {
	target   *memberVersion
	started  metav1.Time
	deadline metav1.Time
}

func (r *rowState) openSurge(target *memberVersion, now time.Time, timeout time.Duration) {
	start := metav1.NewTime(now)
	r.surge = &surgeWindow{target: target, started: start, deadline: types.DeadlineAt(start, timeout)}
}

// podState is one pod of a member.
type podState struct {
	// A replacement observed before scheduling waits for the scheduler's binding.
	awaitingNode bool
	// The replica supplies the rendered template when it admits a pod during a resize.
	admitted  *corev1.PodTemplateSpec
	created   time.Time
	failedUID k8stypes.UID
	rebuilds  int64
	index     int32
	role      string
	ordinal   int32
	version   *memberVersion
	// specImage is the image written directly to this pod. Its revision
	// still identifies the template used to create it.
	specImage      string
	imagePatchUID  k8stypes.UID
	published      bool
	ready          bool
	serving        bool
	waitForServing bool
	// A new pod can pass its probes before the kubelet observes its serving gate.
	probeReady bool
	// The API already holds this name while the kubelet has yet to start the runner.
	pendingStart bool
	probe        *podProbe
	// An attempt with no direct image write uses this pod's runner template.
	runner      corev1.ContainerStatus
	terminating bool
	// A stopped kubelet cannot report a new status or finish a pod update.
	kubeletStopped bool
	// The replica sees the headless Service's last Ready observation on the pass when PodReady falls.
	draining           bool
	availableAtDrain   bool
	drainPodReady      bool
	podReadyUntil      time.Time
	endpointReadyUntil time.Time
	// An in-place patch compares this revision's annotations with the new template.
	patchFrom *memberVersion
	// readyAt is when PodReady last changed. The node controller can clear
	// PodReady between two reports from the kubelet.
	readyAt time.Time
	// containersReadyAt is when the containers last gained or lost readiness.
	containersReadyAt time.Time
	// The serving gate keeps its transition time through unrelated writes.
	replicaGate      *corev1.PodCondition
	servingAt        time.Time
	publishedServing bool
	// listedAfter is how long after PodReady the endpoints controller lists
	// the pod in its revision's routed Service; zero lists it with the pod.
	listedAfter time.Duration
}

func (p podState) waitsForKubelet() bool {
	return p.pendingStart || (p.admitted != nil && !p.ready && p.runner.State == (corev1.ContainerState{}))
}

func newUnreadyPod(index, ordinal int32, version *memberVersion, rebuilds int64, waiting string) podState {
	p := podState{index: index, role: defaultRunner, ordinal: ordinal, version: version, rebuilds: rebuilds}
	if waiting != "" {
		p.runner.State.Waiting = &corev1.ContainerStateWaiting{Reason: waiting}
	}
	return p
}

func newMemberPod(index int32, version *memberVersion, ready bool, now time.Time) podState {
	p := podState{index: index, version: version}
	p.reportReadiness(ready, now)
	return p
}

func setReadinessCondition(value *bool, since *time.Time, next bool, now time.Time) {
	if *value != next || since.IsZero() {
		*value, *since = next, now
	}
}

// A fresh report can bring a pod back into rotation after a node outage.
// A report settles any staged probe: the pod is Ready or it must probe again.
func (p *podState) reportReadiness(ready bool, now time.Time) {
	if p.kubeletStopped && !ready {
		return
	}
	p.kubeletStopped = false
	p.probeReady = false
	setReadinessCondition(&p.ready, &p.readyAt, ready, now)
	setReadinessCondition(&p.runner.Ready, &p.containersReadyAt, ready, now)
	setReadinessCondition(&p.serving, &p.servingAt, ready, now)
}

func (p *podState) stopKubelet(now time.Time) {
	p.kubeletStopped = true
	setReadinessCondition(&p.ready, &p.readyAt, false, now)
}

func (p *podState) loseReadiness(kubeletStopped bool, now time.Time) {
	if kubeletStopped {
		p.stopKubelet(now)
	} else {
		p.reportReadiness(false, now)
	}
}

// A run counts as a restart when the kubelet has recorded a previous exit.
func (p *podState) startRunner(now time.Time) {
	if p.runner.State.Running != nil {
		return
	}
	if p.runner.State.Waiting != nil && p.runner.LastTerminationState.Terminated != nil {
		p.runner.RestartCount++
	}
	p.failedUID = ""
	p.runner.Ready = false
	image := p.version.String()
	if p.role == types.RunnerWorker && p.version != nil {
		image = p.version.workerImage
	}
	p.runner.Image = cmp.Or(p.specImage, image)
	p.runner.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now)}}
}

// The kubelet keeps the ended run's exit through backoff and the next start.
// A failed start reports the image it tried while other exits keep the old
// image, and the pod loses readiness while its runner waits.
func (p *podState) waitForRestart(now time.Time, waiting, reason, message string, exitCode int32) {
	if p.runner.State.Waiting == nil || reason != "" {
		runner.RecordExitWithCode(&p.runner, reason, message, exitCode, now)
	}
	if reason == runner.StartError {
		p.runner.Image = p.specImage
	}
	p.runner.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: waiting}}
	if p.ready {
		p.readyAt = now
	}
	if p.runner.Ready {
		p.containersReadyAt = now
	}
	p.ready = false
	p.probeReady = false
}

// listed reports whether the routed Service can send new requests to the pod.
// The pod must be Ready and serving after the listing delay. Deletion takes
// it out of rotation even while its runner is Ready.
func (p podState) listed(now time.Time) bool {
	if p.draining {
		return !p.terminating && now.Before(p.endpointReadyUntil)
	}
	return !p.terminating && p.podReady() && p.serving && !now.Before(p.podReadySince().Add(p.listedAfter))
}

// During an image roll, the kubelet can still report Ready after OME closes its gate.
func (m *member) routedEndpointReady(p podState, now time.Time) bool {
	if m.imageRoll && !p.draining && !p.terminating {
		return p.podReady() && !now.Before(p.podReadySince().Add(p.listedAfter))
	}
	return p.listed(now)
}

// A runner can be ready for a full pass before the serving gate opens.
func (p podState) podReadyAt() time.Time {
	if p.waitForServing && (!p.serving || p.servingAt.After(p.readyAt)) {
		return p.servingAt
	}
	return p.readyAt
}

// A replacement gets a new UID even when it takes the same name and revision.
func (p podState) replaces(pod *corev1.Pod, revision string) bool {
	setNumber, _ := query.InstanceIncarnationFromLabels(pod)
	return setNumber != 1+p.rebuilds || pod.Labels[query.LabelRevisionHash] != revision || (pod.DeletionTimestamp != nil && !p.terminating)
}

// creatingRow is the row the replica controller writes for an Instance it
// has no row and no pod for: a Create attempt toward image, which names the
// revision on the attempt and leaves the running revision to the promote.
func creatingRow(index int32, version *memberVersion) rowState {
	return rowState{index: index, phase: v1beta1.OMENativeInstanceCreating, target: version}
}

// createAttempt reports whether the row is an open Create attempt: Creating
// toward a revision with no running revision yet, and not the replacement
// row of a gang surge.
func (r rowState) createAttempt() bool {
	return r.phase == v1beta1.OMENativeInstanceCreating && r.running == nil && r.target != nil && r.replaces == nil
}

// attemptVersion is the revision the row's pods render: the running revision,
// else the revision a Create attempt brings the Instance up on.
func (r rowState) attemptVersion() *memberVersion {
	if r.running != nil {
		return r.running
	}
	return r.target
}

func (d *driver) member(name string) (*member, error) {
	m, ok := d.members[v1beta1.ComponentType(name)]
	if !ok {
		return nil, fmt.Errorf("replay: component %q is not declared by the service", name)
	}
	return m, nil
}

// selectorLabels are the labels every object of a Component carries and
// the engines select on.
func (d *driver) selectorLabels(c v1beta1.ComponentType) map[string]string {
	return map[string]string{
		constants.InferenceServicePodLabelKey: d.opts.ServiceName,
		constants.OMEComponentLabel:           string(c),
		query.LabelManagedBy:                  query.ManagedByOMENative,
	}
}

func (d *driver) runnerContainerName() string {
	return cmp.Or(d.service.ContainerName, containerName)
}

// podTemplate renders the single-container template for an image.
func (d *driver) podTemplate(image string, env []corev1.EnvVar) *corev1.PodSpec {
	return &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:  d.runnerContainerName(),
			Image: image,
			Env:   env,
			Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: servingPort, Protocol: corev1.ProtocolTCP}},
		}},
	}
}

// runnerPorts is the serving port set the per-revision routing Services
// publish, per Component.
func (d *driver) runnerPorts() map[v1beta1.ComponentType][]corev1.ContainerPort {
	out := map[v1beta1.ComponentType][]corev1.ContainerPort{}
	for c := range d.members {
		out[c] = d.podTemplate("", nil).Containers[0].Ports
	}
	return out
}

// replica reads a Component's live InferenceReplica, the owner every
// revision and pod of the Component is stamped with.
func (d *driver) replica(ctx context.Context, c v1beta1.ComponentType) (*v1beta1.InferenceReplica, error) {
	ir := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: irprojector.InferenceReplicaName(d.opts.ServiceName, c)}
	if err := d.cluster.cli.Get(ctx, key, ir); err != nil {
		return nil, fmt.Errorf("replay: read replica %s: %w", key.Name, err)
	}
	return ir, nil
}

// Each revision keeps its retry history across changes of template.
func (m *member) retarget(version *memberVersion) {
	if m.workloadResize && m.target == version {
		return
	}
	if cr := m.revisions[m.target]; m.workloadResize && cr != nil {
		if record := m.activeRetryRecord(cr.Name); record != nil {
			m.priorRetries = append(m.priorRetries, *record)
		}
	}
	m.target = version
	m.clearFailedAttempts()
	if cr := m.revisions[version]; m.workloadResize && cr != nil {
		m.restoreRetryRecord(cr.Name)
	}
}

func (m *member) restoreRetryRecord(revision string) {
	for i, record := range m.priorRetries {
		if record.TargetRevision != revision {
			continue
		}
		m.priorRetries = slices.Delete(m.priorRetries, i, i+1)
		m.useResizeRetry(record)
		return
	}
}

func (m *member) useResizeRetry(record v1beta1.RetryBlock) {
	m.heldAttempts = 0
	m.retryBlock = types.RetryBlock{TargetRevision: record.TargetRevision, State: types.RetryBlockState(record.State),
		AttemptsStarted: record.AttemptsStarted, Reason: record.Reason, FirstFailureAt: record.FirstFailureAt,
		LastFailureAt: record.LastFailureAt, NextRetryAt: record.NextRetryAt}
	m.failedAttempts = record.AttemptsStarted
	if record.State == v1beta1.RetryBlockHeld {
		m.heldAttempts = record.AttemptsStarted
	}
}

// promotedOn is the retry record's prune at an Instance's promotion onto
// image, as the replica controller prunes the record of the revision an
// Instance converged on: the failed attempts counted toward the target
// are dropped. A Held record stays until a release or another target.
func (m *member) promotedOn(version *memberVersion) {
	if version == m.target && m.retryBlock.State != types.RetryBlockHeld && !(m.workloadResize && m.heldAttempts > 0) {
		m.clearFailedAttempts()
	}
}

// An empty name or "current" selects the service's desired template.
// A walk can name an image unless two published revisions share it.
// The ControllerRevision name identifies either revision.
func (m *member) resolveVersion(name string) (*memberVersion, error) {
	if name == "" || name == "current" {
		return m.desired, nil
	}
	for version, cr := range m.revisions {
		if cr.Name == name {
			return version, nil
		}
	}
	var known, published *memberVersion
	for _, version := range m.versions {
		if version.image != name {
			continue
		}
		known = version
		// Two edits can arrive before projection. Only published revisions
		// can leave different pods running the same image.
		if m.revisions[version] == nil {
			continue
		}
		if published != nil {
			return nil, fmt.Errorf("replay: %s: multiple revisions run image %q, name the ControllerRevision", m.component, name)
		}
		published = version
	}
	if published != nil {
		return published, nil
	}
	if known != nil {
		return known, nil
	}
	if !containsAny(name, "/:") {
		return nil, fmt.Errorf("replay: %s: revision %q: name the image or the ControllerRevision", m.component, name)
	}
	// An image without a recorded template supplies both runners of a gang.
	worker := corev1.Container{Env: m.desired.workerEnv}
	if m.workers > 0 {
		worker.Image = name
	}
	return m.versionWithWorker(name, m.seedProtocols[name], ComponentState{probes: m.initialProbes}, worker), nil
}

func containsAny(s, chars string) bool {
	for _, c := range chars {
		for _, r := range s {
			if r == c {
				return true
			}
		}
	}
	return false
}

// ensureRevision mints, or reuses, the ControllerRevision an image's
// template hashes to, controlled by the Component's replica, owned by the
// service and scoped to the service's UID, as the replica controller mints
// it.
func (d *driver) ensureRevision(ctx context.Context, m *member, version *memberVersion) (*appsv1.ControllerRevision, error) {
	if cr, ok := m.revisions[version]; ok {
		if err := d.cluster.cli.Get(ctx, client.ObjectKeyFromObject(cr), &appsv1.ControllerRevision{}); err == nil {
			return cr, nil
		}
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return nil, err
	}
	scope := revision.ScopeOwner(ir, v1beta1.SchemeGroupVersion.WithKind("InferenceService").GroupKind())
	key := revision.Key{
		Namespace: d.opts.Namespace,
		Name:      irprojector.InferenceReplicaName(d.opts.ServiceName, m.component),
		Labels:    d.selectorLabels(m.component),
	}
	tmpl := d.versionTemplate(ir, m, version)
	tmpl.Meta, tmpl.PairingProtocol = version.metadata(), version.protocol
	hash, raw, err := revision.HashTemplate(tmpl, nil, d.isvcUID())
	if err != nil {
		return nil, fmt.Errorf("replay: hash revision for %s %s: %w", m.component, version, err)
	}
	var cr *appsv1.ControllerRevision
	err = d.cluster.staging(func() error {
		var collision bool
		var err error
		cr, collision, err = revision.EnsureControllerRevisionFromHash(ctx, d.cluster.cli, d.cluster.cli, ir,
			v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"), key, hash, raw, scope)
		if err != nil {
			return err
		}
		if collision {
			return fmt.Errorf("revision hash collision on version %q", version)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("replay: ensure revision for %s %s: %w", m.component, version, err)
	}
	m.revisions[version] = cr
	return cr, nil
}

// revisionName returns the name that the version's template hashes to, ""
// for no version.
func (d *driver) revisionName(ctx context.Context, m *member, version *memberVersion) (string, error) {
	if version == nil {
		return "", nil
	}
	cr, err := d.ensureRevision(ctx, m, version)
	if err != nil {
		return "", err
	}
	return cr.Name, nil
}

// The replica rolls its Instances onto the retained rollback revision when
// it has one. Otherwise it follows the template in its spec.
func (d *driver) rollTargetVersion(ctx context.Context, m *member) (*memberVersion, error) {
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return nil, err
	}
	return d.rollTargetVersionFrom(ctx, m, ir, m.target)
}

// rollTargetVersionFrom is rollTargetVersion over a replica already read and
// the spec target the caller resolved.
func (d *driver) rollTargetVersionFrom(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, specTarget *memberVersion) (*memberVersion, error) {
	if ir.Spec.Pacing == nil || ir.Spec.Pacing.RollbackToRevision == nil || *ir.Spec.Pacing.RollbackToRevision == "" {
		return specTarget, nil
	}
	name := *ir.Spec.Pacing.RollbackToRevision
	for version, cr := range m.revisions {
		if cr.Name != name {
			continue
		}
		live := &appsv1.ControllerRevision{}
		if err := d.cluster.cli.Get(ctx, client.ObjectKeyFromObject(cr), live); err != nil {
			if apierrors.IsNotFound(err) {
				return specTarget, nil
			}
			return nil, fmt.Errorf("replay: read rollback revision %s: %w", name, err)
		}
		if revision.RetainedBy(live, ir.UID, irprojector.HistoryScope(ir)) {
			return version, nil
		}
	}
	return specTarget, nil
}

// A canary partition keeps some Instances on the current revision while others roll.
// With no partition, no promoted revision or a roll back to that revision,
// the step has no separate stable version.
func (d *driver) stepStableVersion(m *member, ir *v1beta1.InferenceReplica, target *memberVersion) *memberVersion {
	current := ir.Status.CurrentRevision
	pacing := ir.Spec.Pacing
	if pacing == nil || pacing.Partition == nil || *pacing.Partition <= 0 || current == "" || target == nil {
		return nil
	}
	if cr, ok := m.revisions[target]; ok && cr.Name == current {
		return nil
	}
	for version, cr := range m.revisions {
		if cr.Name == current {
			return version
		}
	}
	return nil
}

// resizeForService answers a scale the service wrote. A shrink waits while
// the status is held or a shrink is already deferred; otherwise it lands
// at once.
func (d *driver) resizeForService(ctx context.Context, m *member, count int32) error {
	if count < int32(len(m.rows)) && (m.keepStatus || m.pendingScaleDown != nil) {
		m.pendingScaleDown = &count
		return nil
	}
	m.pendingScaleDown = nil
	return d.resize(ctx, m, count)
}

// revisionHash returns the template hash from the published revision's name.
func (d *driver) revisionHash(ctx context.Context, m *member, version *memberVersion) (string, error) {
	name, err := d.revisionName(ctx, m, version)
	if err != nil {
		return "", err
	}
	return query.RevisionHashFromControllerRevisionName(name), nil
}

// workloadKey is the Component's identity as the workload renderer reads it.
func (d *driver) workloadKey(c v1beta1.ComponentType) types.Key {
	return types.Key{
		Namespace: d.opts.Namespace,
		Component: v1beta1convert.ComponentTypeToWorkload(c),
		OwnerName: d.opts.ServiceName,
	}
}

func (d *driver) podName(c v1beta1.ComponentType, p podState) string {
	return query.PodName(d.opts.ServiceName, v1beta1convert.ComponentTypeToWorkload(c), p.index, cmp.Or(p.role, defaultRunner), p.ordinal)
}

func (d *driver) memberTemplate(workers int32, image string, env []corev1.EnvVar) revision.Template {
	tmpl := revision.Template{PodSpec: d.podTemplate(image, env)}
	if workers > 0 {
		tmpl.PodSpec.Containers[0].Name = cmp.Or(d.service.ContainerName, constants.MainContainerName)
		tmpl.WorkerPodSpec = tmpl.PodSpec.DeepCopy()
		tmpl.WorkerSize = workers
	}
	return tmpl
}

// renderPod renders one pod of a member through the production renderer,
// so its names, labels and gates are the ones the engine writes.
func (d *driver) renderPod(ctx context.Context, m *member, p podState) (*corev1.Pod, error) {
	if p.version == nil {
		return nil, fmt.Errorf("replay: %s Instance %d has no revision to render its pod from", m.component, p.index)
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return nil, err
	}
	hash, err := d.revisionHash(ctx, m, p.version)
	if err != nil {
		return nil, err
	}
	plan := types.ComponentPlan{Component: v1beta1convert.ComponentTypeToWorkload(m.component), Replicas: int32(len(m.rows)), PairingProtocol: p.version.protocol}
	inst := types.InstancePlan{Index: p.index, Incarnation: 1 + p.rebuilds, Runners: m.runners()}
	runner := types.RunnerPlan{Name: p.role, Size: 1}
	tmpl := d.versionTemplate(ir, m, p.version)
	podSpec := tmpl.PodSpec
	if p.role == types.RunnerWorker {
		runner.Size = m.workers
		podSpec = tmpl.WorkerPodSpec
	}
	pod, err := workloadops.RenderWithRevision(ir, v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"), d.workloadKey(m.component),
		podSpec, p.version.metadata(), plan, inst, query.PodSetHostnames{}, runner, p.ordinal, hash, nil)
	if err != nil {
		return nil, fmt.Errorf("replay: render pod: %w", err)
	}
	if admitted := p.admitted; admitted != nil && admitted.Labels[query.LabelRevisionHash] == hash {
		tmpl := admitted.DeepCopy()
		pod.Labels, pod.Annotations, pod.Spec = tmpl.Labels, tmpl.Annotations, tmpl.Spec
	}
	if m.terminationGrace != nil {
		pod.Spec.TerminationGracePeriodSeconds = m.terminationGrace
	}
	// A pod the resize created has no node until the walk's first kubelet
	// observation; its status stays Pending with no containers.
	if p.waitsForKubelet() {
		applyPodStatus(pod, p)
		return pod, nil
	}
	pod.Spec.NodeName = m.nodeName
	if m.workloadResize {
		pod.Spec.NodeName = cmp.Or(m.nodeName, pod.Name)
	}
	applyPodStatus(pod, p)
	return pod, nil
}

// The kubelet reports status under the name declared in the pod.
func applyPodStatus(pod *corev1.Pod, p podState) {
	if p.waitsForKubelet() {
		pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
		return
	}
	phase := corev1.PodRunning
	if p.runner.State.Waiting != nil && p.runner.LastTerminationState.Terminated == nil {
		phase = corev1.PodPending
	}
	pod.Status.Phase = phase
	serving := corev1.ConditionFalse
	if p.serving {
		serving = corev1.ConditionTrue
	}
	podReady := podCondition(corev1.PodReady, p.ready, p.podReadyAt())
	gate := podCondition(query.ServingConditionType, p.serving, p.servingAt)
	if p.replicaGate != nil && p.replicaGate.Status == serving {
		gate = *p.replicaGate
	}
	if p.probe != nil {
		podReady = p.probe.ready
		if p.probe.gate.Status == serving {
			gate.Reason, gate.Message = p.probe.gate.Reason, p.probe.gate.Message
		}
	}
	if !p.draining && (p.role != defaultRunner || p.waitForServing) && !p.serving {
		podReady.Status = corev1.ConditionFalse
	}
	if p.draining && !p.drainPodReady {
		podReady.Status = corev1.ConditionFalse
		if p.ready {
			podReady.LastTransitionTime = metav1.NewTime(p.podReadyUntil)
		}
	}
	pod.Status.Conditions = []corev1.PodCondition{
		podCondition(corev1.ContainersReady, p.runner.Ready, p.containersReadyAt),
		podReady,
		gate,
	}
	runner := p.runner
	runner.Name = pod.Spec.Containers[0].Name
	if runner.State.Running != nil || runner.LastTerminationState.Terminated != nil {
		runner.Image = cmp.Or(runner.Image, pod.Spec.Containers[0].Image)
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{runner}
	if p.role == defaultRunner && pod.Spec.NodeName != "" {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(p.created),
		})
	}
	if p.role != defaultRunner {
		for _, kind := range []corev1.PodConditionType{corev1.PodScheduled, corev1.PodInitialized} {
			pod.Status.Conditions = append(pod.Status.Conditions, podCondition(kind, true, p.readyAt))
		}
	}
}

// OME closes the serving gate on the old pod set before it can request deletion.
func (m *member) drainOldPods(row *rowState, now time.Time, delays podDrainDelays) bool {
	changed := false
	for i := range m.pods {
		p := &m.pods[i]
		if p.index == row.index && p.rebuilds < row.rebuilds && !p.draining {
			p.podReadyUntil = now.Add(delays.kubelet)
			if p.listed(now) {
				p.endpointReadyUntil = p.podReadyUntil.Add(delays.endpoints)
			}
			p.drainPodReady = p.podReady() && ((p.role == defaultRunner && !p.waitForServing) || p.serving)
			p.draining = true
			changed = true
		}
	}
	return changed
}

func podCondition(kind corev1.PodConditionType, ready bool, since time.Time) corev1.PodCondition {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return corev1.PodCondition{Type: kind, Status: status, LastTransitionTime: metav1.NewTime(since)}
}

// syncPods makes the store's pods of a member match the scenario's: a pod
// the scenario names exists with the status it declares, and no other pod
// of the member remains. The Ready clock of each pod is kept here, then
// the endpoints the controller would publish for them.
func (d *driver) syncPods(ctx context.Context, m *member) error {
	now := d.clock.Now()
	for i := range m.pods {
		p := &m.pods[i]
		containersReady := p.ready || p.probeReady
		if p.waitsForKubelet() {
			continue
		}
		if p.awaitingNode {
			return fmt.Errorf("replay: %s needs a node before its kubelet can report status", d.podName(m.component, *p))
		}
		if p.created.IsZero() {
			p.created = now
		}
		if p.draining {
			podReady := p.drainPodReady && p.ready && now.Before(p.podReadyUntil)
			if p.drainPodReady && !podReady && p.ready && !p.terminating {
				p.availableAtDrain = true
			}
			p.drainPodReady = podReady
			p.serving = false
		}
		if containersReady || p.runner.State.Waiting == nil {
			p.startRunner(now)
		}
		// A stopped kubelet keeps its last container report. Every other
		// pod's container report follows its readiness and staged probes.
		if !p.kubeletStopped {
			if containersReady != p.runner.Ready || p.readyAt.IsZero() {
				p.readyAt = now
				p.containersReadyAt = now
			}
			p.runner.Ready = containersReady
			if p.containersReadyAt.IsZero() {
				p.containersReadyAt = p.readyAt
			}
		}
		if p.probe != nil {
			if err := d.syncPodProbe(ctx, m, p); err != nil {
				return err
			}
		}
		if p.servingAt.IsZero() || p.publishedServing != p.serving {
			p.servingAt = now
			p.publishedServing = p.serving
		}
		p.published = true
	}
	want := map[string]podState{}
	for _, p := range m.pods {
		want[d.podName(m.component, p)] = p
	}
	live, err := d.memberPods(ctx, m)
	if err != nil {
		return err
	}
	err = d.cluster.staging(func() error {
		for i := range live.Items {
			pod := &live.Items[i]
			p, keep := want[pod.Name]
			if !keep {
				if err := d.cluster.cli.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
					return fmt.Errorf("replay: delete pod %s: %w", pod.Name, err)
				}
				continue
			}
			rebuild, err := d.syncLivePod(ctx, m, pod, p)
			if err != nil {
				return err
			}
			if !rebuild {
				delete(want, pod.Name)
			}
		}
		names := make([]string, 0, len(want))
		for name := range want {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			rendered, err := d.renderPod(ctx, m, want[name])
			if err != nil {
				return err
			}
			if err := d.createMemberPod(ctx, m, rendered, want[name]); err != nil {
				return fmt.Errorf("replay: create pod %s: %w", name, err)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return d.syncEndpoints(ctx, m)
}

// The first startup observation binds the pod to a node in the cluster.
func (d *driver) bindResizePod(ctx context.Context, pod, rendered *corev1.Pod) error {
	if err := d.ensurePodNode(ctx, rendered.Spec.NodeName); err != nil {
		return err
	}
	pod.Spec.NodeName = rendered.Spec.NodeName
	if err := d.cluster.cli.Update(ctx, pod); err != nil {
		return fmt.Errorf("replay: bind pod %s: %w", pod.Name, err)
	}
	return nil
}

// A single pod can take a template annotation edit in place. A gang deletes its
// old set before creating any replacements. A true result leaves that name to create.
func (d *driver) syncLivePod(ctx context.Context, m *member, pod *corev1.Pod, p podState) (bool, error) {
	rendered, err := d.renderPod(ctx, m, p)
	if err != nil {
		return false, err
	}
	hash := rendered.Labels[query.LabelRevisionHash]
	if p.patchFrom != nil && pod.DeletionTimestamp == nil && pod.Labels[query.LabelRevisionHash] != hash {
		if err := d.patchPodAnnotations(ctx, pod, p, hash); err != nil {
			return false, err
		}
	}
	if p.replaces(pod, hash) {
		if err := d.cluster.cli.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("replay: delete pod %s: %w", pod.Name, err)
		}
		if m.workers > 0 {
			return true, nil
		}
		if err := d.createMemberPod(ctx, m, rendered, p); err != nil {
			return false, fmt.Errorf("replay: recreate pod %s: %w", pod.Name, err)
		}
		return false, nil
	}
	node, err := m.observedPodNode(pod, rendered, p)
	if err != nil {
		return false, err
	}
	if rendered.Spec.NodeName != node {
		rendered.Spec.NodeName = node
		applyPodStatus(rendered, p)
	}
	if m.publishesHeadlessEndpoints() || m.workloadResize {
		rendered.Status.PodIP, rendered.Status.PodIPs = pod.Status.PodIP, pod.Status.PodIPs
		d.assignEndpointAddress(rendered)
	}
	if pod.Spec.NodeName == "" && rendered.Spec.NodeName != "" {
		if err := d.bindResizePod(ctx, pod, rendered); err != nil {
			return false, err
		}
	} else if m.workers > 0 {
		keepGangPodStatus(pod, rendered, metav1.NewTime(d.clock.Now()))
	} else if p.terminating || p.draining {
		keepConditionTimes(pod.Status.Conditions, rendered.Status.Conditions)
	}
	if ((!m.publishesHeadlessEndpoints() && !m.workloadResize) || pod.Status.PodIP == rendered.Status.PodIP) &&
		equality.Semantic.DeepEqual(pod.Status.Conditions, rendered.Status.Conditions) &&
		equality.Semantic.DeepEqual(pod.Status.ContainerStatuses, rendered.Status.ContainerStatuses) {
		return false, nil
	}
	pod.Status = rendered.Status
	if err := d.cluster.cli.Status().Update(ctx, pod); err != nil {
		return false, fmt.Errorf("replay: update pod status %s: %w", pod.Name, err)
	}
	return false, nil
}

// sliceNameFor is the one EndpointSlice the stand-in keeps per routed
// Service; the engine reads endpoints, not slice topology.
func sliceNameFor(serviceName string) string {
	return serviceName + "-replay"
}

// A deleting pod keeps its endpoint while PodReady shows whether it can still serve.
func (d *driver) memberEndpoints(ctx context.Context, m *member) (map[string][]discoveryv1.Endpoint, error) {
	if m.workers > 0 || m.publishesHeadlessEndpoints() {
		return d.endpointsFromPods(ctx, m)
	}
	component := v1beta1convert.ComponentTypeToWorkload(m.component)
	pods, err := query.ListOMENativePodsByName(ctx, d.cluster.cli, d.opts.Namespace, d.opts.ServiceName, component, false)
	if err != nil {
		return nil, fmt.Errorf("list pods for %s endpoints: %w", m.component, err)
	}
	byName := query.IndexPodsByName(pods)
	byService := map[string][]discoveryv1.Endpoint{}
	now := d.clock.Now()
	for _, p := range m.pods {
		hash, err := d.revisionHash(ctx, m, p.version)
		if err != nil {
			return nil, err
		}
		service := query.PerRevisionServiceName(d.opts.ServiceName, component, hash)
		endpoints := byService[service]
		ready := m.routedEndpointReady(p, now)
		pod := byName[d.podName(m.component, p)]
		if pod != nil && pod.Labels[query.LabelRevisionHash] == hash && (ready || p.terminating) {
			conditions := discoveryv1.EndpointConditions{Ready: &ready}
			if p.terminating {
				serving, terminating := p.podReady() && (!p.draining || p.drainPodReady), true
				conditions.Serving, conditions.Terminating = &serving, &terminating
			}
			address := pod.Status.PodIP
			if !m.workloadResize {
				address = fmt.Sprintf("10.%d.%d.%d", len(byService), p.index%256, p.ordinal+1)
			}
			if address == "" {
				continue
			}
			endpoints = append(endpoints, discoveryv1.Endpoint{
				Addresses:  []string{address},
				Conditions: conditions,
				TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
			})
		}
		byService[service] = endpoints
	}
	return byService, nil
}

// A delayed endpoint records the Ready change the endpoint controller processed for its Service.
func (d *driver) delayedEndpointChanges(ctx context.Context, m *member) (map[string]time.Time, error) {
	changed := map[string]time.Time{}
	component := v1beta1convert.ComponentTypeToWorkload(m.component)
	for _, pod := range m.pods {
		if pod.listedAfter <= 0 || !pod.podReady() || !pod.serving || pod.terminating || pod.role == types.RunnerWorker {
			continue
		}
		hash, err := d.revisionHash(ctx, m, pod.version)
		if err != nil {
			return nil, err
		}
		name := query.PerRevisionServiceName(d.opts.ServiceName, component, hash)
		if at := pod.podReadySince(); at.After(changed[name]) {
			changed[name] = at
		}
	}
	return changed, nil
}

func endpointSawChange(slice *discoveryv1.EndpointSlice, at time.Time) bool {
	previous, _ := time.Parse(time.RFC3339Nano, slice.Annotations[corev1.EndpointsLastChangeTriggerTime])
	if !at.After(previous) {
		return false
	}
	if slice.Annotations == nil {
		slice.Annotations = map[string]string{}
	}
	slice.Annotations[corev1.EndpointsLastChangeTriggerTime] = at.UTC().Format(time.RFC3339Nano)
	return true
}

// Each Service's EndpointSlice reflects the pods of its revision.
func (d *driver) syncEndpoints(ctx context.Context, m *member) error {
	if m.publishesHeadlessEndpoints() {
		if err := d.ensureProbeHeadlessService(ctx, m); err != nil {
			return err
		}
	}
	byService, err := d.memberEndpoints(ctx, m)
	if err != nil {
		return err
	}
	changed, err := d.delayedEndpointChanges(ctx, m)
	if err != nil {
		return err
	}
	live := &discoveryv1.EndpointSliceList{}
	if err := d.cluster.cli.List(ctx, live, client.InNamespace(d.opts.Namespace), client.MatchingLabels(d.selectorLabels(m.component))); err != nil {
		return fmt.Errorf("replay: list endpoint slices of %s: %w", m.component, err)
	}
	return d.cluster.staging(func() error {
		kept := map[string]bool{}
		for i := range live.Items {
			slice := &live.Items[i]
			endpoints, ok := byService[slice.Labels[discoveryv1.LabelServiceName]]
			if !ok {
				if err := d.cluster.cli.Delete(ctx, slice); err != nil && !apierrors.IsNotFound(err) {
					return fmt.Errorf("replay: delete endpoint slice %s: %w", slice.Name, err)
				}
				continue
			}
			kept[slice.Labels[discoveryv1.LabelServiceName]] = true
			seen := endpointSawChange(slice, changed[slice.Labels[discoveryv1.LabelServiceName]])
			if !seen && equality.Semantic.DeepEqual(slice.Endpoints, endpoints) {
				continue
			}
			slice.Endpoints = endpoints
			if err := d.cluster.cli.Update(ctx, slice); err != nil {
				return fmt.Errorf("replay: update endpoint slice %s: %w", slice.Name, err)
			}
		}
		services := make([]string, 0, len(byService))
		for service := range byService {
			if !kept[service] {
				services = append(services, service)
			}
		}
		sort.Strings(services)
		for _, service := range services {
			labels := d.selectorLabels(m.component)
			labels[discoveryv1.LabelServiceName] = service
			slice := &discoveryv1.EndpointSlice{
				ObjectMeta:  metav1.ObjectMeta{Namespace: d.opts.Namespace, Name: sliceNameFor(service), Labels: labels},
				AddressType: discoveryv1.AddressTypeIPv4,
				Endpoints:   byService[service],
			}
			endpointSawChange(slice, changed[service])
			if err := d.cluster.cli.Create(ctx, slice); err != nil {
				return fmt.Errorf("replay: create endpoint slice %s: %w", slice.Name, err)
			}
		}
		return nil
	})
}

// A recreate keeps its operation while the Instance has no pod. A gang
// surge links two rows, and a single-pod surge shares one row between its pods.
func (m *member) publishedOperation(r rowState, phase v1beta1.OMENativeInstancePhase, running, rowTarget string) *v1beta1.InstanceOperation {
	if r.move != nil {
		return r.move.DeepCopy()
	}
	if op := m.resizeOperation(r); op != nil {
		return op
	}
	// A missing replacement keeps its update open while the replica still wants that revision.
	currentSurge := r.surge != nil && r.surge.target == r.target && r.target == m.target
	switch {
	case r.refill != nil && phase == v1beta1.OMENativeInstanceCreating:
		return r.refill.DeepCopy()
	case r.recreate != nil && phase == v1beta1.OMENativeInstanceUpdating:
		return r.recreate.DeepCopy()
	case r.replacement != nil && r.target != nil && m.podOn(r.index, r.target) == nil:
		surgeIndex := *r.replacement
		return &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepSurge, TargetRevision: rowTarget, SurgeIndex: &surgeIndex}
	case r.replaces != nil:
		return &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget, TargetRevision: rowTarget}
	case r.createAttempt():
		return &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate, Step: workloadstatus.CreateStepCreatePods, TargetRevision: rowTarget}
	case phase == v1beta1.OMENativeInstanceUpdating && rowTarget != "" && rowTarget != running &&
		(currentSurge || m.podOn(r.index, r.target) != nil):
		if r.draining == r.target {
			return &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain, TargetRevision: rowTarget}
		}
		if m.workers > 0 {
			return &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: rowTarget}
		}
		return &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepSurge, TargetRevision: rowTarget}
	}
	return nil
}

type podCounts struct {
	total, ready, serving, available int32
	runnersReady, deleting           int32
	separateServingGate              bool
	// A settled row needs live Ready containers with open serving gates.
	readyWithGate int32
}

// A deleting pod stays in the total. Workers can stay available when their
// leader leaves, but the gang serves only while it has a serving leader.
func (m *member) instancePods(index int32) podCounts {
	var count podCounts
	routed := false
	for _, p := range m.pods {
		if p.index != index {
			continue
		}
		count.total++
		count.separateServingGate = count.separateServingGate || p.waitForServing
		if p.runner.Ready || p.probeReady {
			count.runnersReady++
		}
		if p.terminating {
			count.deleting++
			continue
		}
		if p.runner.Ready && p.serving && (p.kubeletStopped || p.podReady()) {
			count.readyWithGate++
		}
		if p.podReady() && (!p.waitForServing || p.serving || p.draining) {
			count.ready++
			available := p.serving || m.workers == 0
			if p.draining {
				available = p.drainPodReady || p.availableAtDrain
			}
			if available {
				count.available++
			}
		}
		if p.podReady() && p.serving {
			count.serving++
			routed = routed || p.role != types.RunnerWorker
		}
	}
	if !routed {
		count.serving = 0
	}
	return count
}

// One healthy pod serves a single-pod Instance while a second pod overlaps it.
// A gang needs its full number of pods throughout a deletion.
func (m *member) rowStillServes(count podCounts) bool {
	return m.rowMeetsServe(count, count.serving)
}

// Containers under a stopped kubelet keep their last Ready reports with open
// gates after leaving rotation, so those gates serve the row by the same rule.
func (m *member) rowMeetsServe(count podCounts, satisfying int32) bool {
	if m.workers == 0 && (m.reportsProbes || count.deleting > 0 || count.separateServingGate || m.retryPolicy != nil) {
		return satisfying > 0
	}
	return m.meetsCount(count.total, satisfying)
}

// publish writes the member's status onto its InferenceReplica, as the
// replica controller publishes it: the rows and the counters derived from
// them and their pods, the update revision, the current revision the
// engine's own rule decides over those rows and pods, the Ready and
// CurrentRevisionWithdrawn conditions and the observed generation.
func (d *driver) publish(ctx context.Context, m *member) error {
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		if m.reprojected && apierrors.IsNotFound(err) {
			// Deleted by the scenario; the pass projects it again.
			return nil
		}
		return err
	}
	if m.keepStatus {
		m.consult = nil
		m.keepStatus = false
		return d.landPendingPromotion(ctx, m, ir)
	}
	if m.reprojected {
		if err := d.seedReprojected(ctx, m, ir); err != nil {
			return err
		}
	}
	d.acceptProjectedTarget(m, ir)
	m.annotationPass = m.stoppedAnnotationRoll(m.target)
	if m.annotationPass || m.imageRoll {
		return d.publishReplicaRoll(ctx, m, ir)
	}
	rollTarget, err := d.rollTargetVersionFrom(ctx, m, ir, m.target)
	if err != nil {
		return err
	}
	if err := d.turnOpenRecreates(ctx, ir, m, rollTarget); err != nil {
		return err
	}
	m.retargetCreateAttempts(rollTarget, d.stepStableVersion(m, ir, rollTarget))
	if err := d.settleCreateAttempts(ctx, m, ir); err != nil {
		return err
	}
	m.markServed()
	target, err := d.revisionName(ctx, m, m.target)
	if err != nil {
		return err
	}
	available, err := d.probeAvailability(ctx, m)
	if err != nil {
		return err
	}
	rows, observations, err := d.memberRows(ctx, m, available)
	if err != nil {
		return err
	}
	counters, err := d.componentCounts(ctx, m, ir, rows, observations, target, rollTarget, available != nil)
	if err != nil {
		return err
	}
	d.publishSurgeWindows(m, rows, ir)
	if err := d.publishOperationClocks(ir, rows); err != nil {
		return err
	}
	pods, err := d.podsByInstance(ctx, m)
	if err != nil {
		return err
	}
	if m.workloadResize {
		m.lastResizePods = pods
		publishResizeAdmission(rows, pods)
	}
	pair, err := d.revisionPairToPublish(ctx, m, ir, rows, target, workloadstatus.PodRevisionsByInstance(pods))
	if err != nil {
		return err
	}
	if err := d.refreshUpdateDeadlines(ctx, m, rows, ir); err != nil {
		return err
	}
	hold, err := d.recreateBudgetHold(ctx, m, ir, rows, target)
	if err != nil {
		return err
	}
	// A fresh recreate hold replaces the stored one; otherwise the stored
	// hold stands until the consult at the end of the pass releases it.
	published := ir.Status.RolloutHold
	holdLabel := ""
	if hold != nil {
		published = hold
		holdLabel = fmt.Sprintf(" hold=%s", hold.Gate)
	}
	status := v1beta1.InferenceReplicaStatus{
		CurrentRevision:      pair.current,
		UpdateRevision:       target,
		LabelSelector:        metav1.FormatLabelSelector(&metav1.LabelSelector{MatchLabels: d.selectorLabels(m.component)}),
		Replicas:             int32(len(rows)),
		ReadyReplicas:        counters.ReadyReplicas,
		AvailableReplicas:    counters.AvailableReplicas,
		ServingReplicas:      counters.ServingReplicas,
		UpdatedReplicas:      counters.UpdatedReplicas,
		UpdatedReadyReplicas: counters.UpdatedReadyReplicas,
		InstanceStatuses:     rows,
		RetryBlocks:          m.heldRecords(target),
		RolloutHold:          published,
		ObservedGeneration:   ir.Generation,
		ObservedTemplateHash: ir.Annotations[constants.InferenceReplicaTemplateHashAnnotationKey],
	}
	status.Conditions = d.publishedConditions(m, ir, &status, rows, pair)
	return d.storeReplicaPublication(ctx, m, ir, status, rows, holdLabel)
}

// storeReplicaPublication writes the status the replica publishes and traces it with its hold label.
func (d *driver) storeReplicaPublication(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, status v1beta1.InferenceReplicaStatus, rows []v1beta1.OMENativeInstanceStatus, holdLabel string) error {
	if m.stale {
		status.ObservedGeneration = ir.Generation - 1
		status.ObservedTemplateHash = ""
		m.stale = false
	}
	if !equality.Semantic.DeepEqual(ir.Status, status) {
		ir.Status = status
		if err := d.writeStandInStatus(ctx, ir); err != nil {
			return fmt.Errorf("replay: publish replica %s: %w", ir.Name, err)
		}
		d.trace.line("publish component=%s current=%s update=%s observedGeneration=%d replicas=%d ready=%d serving=%d updated=%d updatedReady=%d rows=%s%s",
			m.component, orNil(status.CurrentRevision), orNil(status.UpdateRevision), status.ObservedGeneration, status.Replicas, status.ReadyReplicas,
			status.ServingReplicas, status.UpdatedReplicas, status.UpdatedReadyReplicas, renderRows(rows), holdLabel)
	}
	return d.publishRolloutConsult(ctx, m, ir, rows)
}

func (d *driver) instanceReadyTimeout(ir *v1beta1.InferenceReplica) time.Duration {
	var component *metav1.Duration
	if ir.Spec.Lifecycle != nil {
		component = ir.Spec.Lifecycle.InstanceReadyTimeout
	}
	return workload.ResolveInstanceReadyTimeout(component, d.configuredReadyTimeout)
}

// An initial surge with no opening time supplied starts at the first observation.
func (d *driver) publishSurgeWindows(m *member, rows []v1beta1.OMENativeInstanceStatus, ir *v1beta1.InferenceReplica) {
	for i := range rows {
		r, op := &m.rows[i], rows[i].Operation
		if op == nil || (op.Step != types.UpdateStepSurge && op.Step != types.UpdateStepSurgeDrain) || op.SurgeIndex != nil {
			r.surge = nil
			continue
		}
		if r.surge == nil || r.surge.target != r.target {
			r.openSurge(r.target, d.clock.Now(), d.instanceReadyTimeout(ir))
		}
		op.StartedAt, op.Deadline = r.surge.started, r.surge.deadline
	}
}

// The replica stops an update's clock during an external wait and gives it
// a full readiness window when the wait ends.
func (d *driver) refreshUpdateDeadlines(ctx context.Context, m *member, rows []v1beta1.OMENativeInstanceStatus, ir *v1beta1.InferenceReplica) error {
	timeout := d.instanceReadyTimeout(ir)
	if timeout <= 0 {
		return nil
	}
	for i := range rows {
		r := &m.rows[i]
		if rows[i].Operation == nil || (r.surge == nil && r.recreate == nil) {
			continue
		}
		row := v1beta1convert.InstanceStatusToWorkload(rows[i])
		input := types.ReconcileInput{Clock: d.clock, MutateInstance: func(_ context.Context, _ int32, update func(*types.InstanceStatus) bool) error {
			update(&row)
			return nil
		}}
		if err := escalation.ReconcileGatedDeadlines(ctx, input, []types.InstanceStatus{row}, map[int32]bool{row.Index: ir.Spec.Paused}, timeout); err != nil {
			return err
		}
		rows[i].Operation.Deadline = row.Operation.Deadline
		if r.recreate != nil {
			r.recreate.Deadline = row.Operation.Deadline
		} else {
			r.surge.deadline = row.Operation.Deadline
		}
	}
	return nil
}

// landPendingPromotion is the tail of the pass that published the rows,
// landing while the replica controller has not run since (ir.stale with
// lag status): a promotion the stored rows earned at that publication is
// written onto the stored status, pair and condition alone, and nothing
// else moves.
func (d *driver) landPendingPromotion(ctx context.Context, m *member, ir *v1beta1.InferenceReplica) error {
	if !m.promotePending {
		return nil
	}
	m.promotePending = false
	target := ir.Status.UpdateRevision
	pair := publishedPair{recorded: ir.Status.CurrentRevision, clearedFrom: clearedFromRevisionOf(&ir.Status), current: target}
	status := ir.Status
	status.CurrentRevision = target
	status.Conditions = d.publishedConditions(m, ir, &status, status.InstanceStatuses, pair)
	ir.Status = status
	if err := d.writeStandInStatus(ctx, ir); err != nil {
		return fmt.Errorf("replay: land the promotion of %s: %w", ir.Name, err)
	}
	d.trace.line("publish component=%s current=%s update=%s promotion=landed", m.component, orNil(pair.current), orNil(target))
	return nil
}

// writeStandInStatus is the stand-in's one raw status write: every status
// the driver publishes for a replica, the pass's publication and the
// promotion landed after it, goes through here, as the replica controller's
// own writes go through its single writer.
func (d *driver) writeStandInStatus(ctx context.Context, ir *v1beta1.InferenceReplica) error {
	return d.cluster.staging(func() error { return d.cluster.cli.Status().Update(ctx, ir) })
}

// retargetCreateAttempts is the create pass's retirement of an attempt
// committed to a revision other than the roll target: an open Create
// attempt whose pods are not all Ready is replaced by a fresh attempt
// toward target and its pods are deleted; one whose pods are all Ready is
// left to promote on its revision, since retiring it would drop a set that
// serves, and one toward stable, the revision a canary step keeps the
// member's stable side on, is kept while the step holds. It reports how
// many attempts moved.
func (m *member) retargetCreateAttempts(target, stable *memberVersion) int {
	moved := 0
	for i := range m.rows {
		row := &m.rows[i]
		if !row.createAttempt() || row.target == target || target == nil || (stable != nil && row.target == stable) {
			continue
		}
		if m.waitsForKubelet(row) || m.createSetPassedProbes(row.index) {
			continue
		}
		row.target = target

		row.waiting = ""
		// The old pod keeps its name and deletion deadline until the kubelet removes it.
		m.pods = slices.DeleteFunc(m.pods, func(p podState) bool { return p.index == row.index && !p.terminating })
		moved++
	}
	return moved
}

// A complete Create keeps its warmed pods while the kubelet observes their gates.
func (m *member) createSetPassedProbes(index int32) bool {
	count := m.instancePods(index)
	for _, p := range m.pods {
		if p.index == index && p.probe != nil && p.ready && !p.podReady() && !p.terminating {
			count.ready++
		}
	}
	return m.meetsCount(count.total, count.ready)
}

// retargetUnservedUpdateAttempts is the pass's retirement of an update
// attempt toward a revision a push has left: an open attempt whose pods on
// its revision are not all Ready is turned toward target, and one turned
// back to the revision the Instance runs ends there, the row settled on it
// while its pod of the left revision stands until the scenario removes it.
// A served attempt keeps its revision and promotes on it. It reports how
// many attempts moved.
func (m *member) retargetUnservedUpdateAttempts(target *memberVersion) int {
	moved := 0
	for i := range m.rows {
		row := &m.rows[i]
		if target == nil || row.target == nil || row.target == target || row.running == nil || row.replacement != nil || row.replaces != nil || row.recreate != nil {
			continue
		}
		if m.onlyProbedReplacement(row) {
			continue
		}
		if total, ready := m.podsOn(row.index, row.target); m.meetsCount(total, ready) {
			continue
		}
		row.target = target
		row.waiting = ""
		if row.target == row.running {
			row.target = nil
			row.phase = v1beta1.OMENativeInstanceReady
			row.served = true
		}
		moved++
	}
	return moved
}

// A replacement that passed its probe keeps its revision when the source is gone.
func (m *member) onlyProbedReplacement(row *rowState) bool {
	replacement := m.podOn(row.index, row.target)
	if replacement == nil || replacement.probe == nil || !replacement.ready || replacement.terminating {
		return false
	}
	source := m.podOn(row.index, row.running)
	return source == nil || source.terminating
}

// markServed records, on every settled row, a Ready pod on the revision it
// runs; the mark stays until the row is promoted onto another revision.
func (m *member) markServed() {
	for i := range m.rows {
		row := &m.rows[i]
		if row.target != nil || row.running == nil || row.served {
			continue
		}
		if total, ready := m.podsOn(row.index, row.running); ready > 0 && (m.workers == 0 || m.meetsCount(total, ready)) {
			row.served = true
		}
	}
}

// podsOn counts the Instance's pods on one revision. Its Ready count excludes
// deleting pods when an update or repair decides which pods to keep.
func (m *member) podsOn(index int32, version *memberVersion) (total, ready int32) {
	for _, p := range m.pods {
		if p.index != index || p.version != version {
			continue
		}
		total++
		if p.podReady() && !p.terminating {
			ready++
		}
	}
	return total, ready
}

// A stopped pod keeps its name while an edit, a recreate or a deletion waits for it.
func (m *member) waitsForKubelet(row *rowState) bool {
	for _, p := range m.pods {
		if p.index == row.index && p.kubeletStopped && (p.terminating || m.templateEdited || row.recreate != nil) {
			return true
		}
	}
	return false
}

// removePodsOf drops every pod of an Instance.
func (m *member) removePodsOf(index int32) {
	kept := m.pods[:0]
	for _, p := range m.pods {
		if p.index != index {
			kept = append(kept, p)
		}
	}
	m.pods = kept
}

// settleCreateAttempts is the create pass's promote: an open Create attempt
// whose pods are all Ready is promoted onto the attempt's revision, the
// first moment the engine records a running revision for the row.
func (d *driver) settleCreateAttempts(ctx context.Context, m *member, ir *v1beta1.InferenceReplica) error {
	now := d.clock.Now()
	var pass *replicaPass
	for i := range m.rows {
		if !m.rows[i].createAttempt() && m.rows[i].refill == nil {
			continue
		}
		count := m.instancePods(m.rows[i].index)
		if !m.meetsCount(count.total, count.ready) {
			continue
		}
		observe := m.separateGangStarts || m.rows[i].refill != nil
		if observe && pass == nil {
			var err error
			if pass, err = d.replicaConsult(ctx, ir); err != nil {
				return err
			}
		}
		if observe {
			revision, err := d.revisionName(ctx, m, m.rows[i].attemptVersion())
			if err != nil {
				return err
			}
			if !pass.gangFinishedCreate(m.rows[i].index, revision) {
				continue
			}
		}
		if m.rows[i].refill != nil {
			m.rows[i].refill = nil
		} else {
			m.rows[i].running, m.rows[i].target = m.rows[i].target, nil
			m.promotedOn(m.rows[i].running)
		}
		m.rows[i].phase = v1beta1.OMENativeInstanceReady
		m.rows[i].readySince = now
	}
	return nil
}

// Each row carries the operation and pod counts the service reads on this pass.
func (d *driver) memberRows(ctx context.Context, m *member, available map[int32]int32) ([]v1beta1.OMENativeInstanceStatus, []podCounts, error) {
	rows := make([]v1beta1.OMENativeInstanceStatus, 0, len(m.rows))
	observations := make([]podCounts, 0, len(m.rows))
	for _, r := range m.rows {
		count := m.instancePods(r.index)
		if available != nil {
			count.available = available[r.index]
		}
		row, err := d.publishedRow(ctx, m, r, count)
		if err != nil {
			return nil, nil, err
		}
		rows = append(rows, row)
		observations = append(observations, count)
	}
	return rows, observations, nil
}

// An Instance is admitted when it has pods and every pod has cleared its scheduling gates.
func publishResizeAdmission(rows []v1beta1.OMENativeInstanceStatus, byInstance map[int32][]*corev1.Pod) {
	for i := range rows {
		counts, _ := workloadstatus.CountersForInstance(byInstance[rows[i].Index], nil, workloadstatus.AvailabilityWindow{}, nil)
		rows[i].Admitted = counts.Admitted
	}
}

// publishedRow is one row as the replica controller stores it: the
// revisions by name, the pod counts, the attempt it publishes, and the
// phase the publication writes over a settled Ready row from its pods.
func (d *driver) publishedRow(ctx context.Context, m *member, r rowState, count podCounts) (v1beta1.OMENativeInstanceStatus, error) {
	running, err := d.revisionName(ctx, m, r.running)
	if err != nil {
		return v1beta1.OMENativeInstanceStatus{}, err
	}
	rowTarget, err := d.revisionName(ctx, m, r.target)
	if err != nil {
		return v1beta1.OMENativeInstanceStatus{}, err
	}
	operation := m.publishedOperation(r, r.phase, running, rowTarget)
	row := v1beta1.OMENativeInstanceStatus{
		Index:             r.index,
		Incarnation:       1 + r.rebuilds,
		Admitted:          m.workers > 0 && count.total > 0,
		Phase:             m.publishedPhase(r.phase, operation, count, r.served),
		RunningRevision:   running,
		TargetRevision:    rowTarget,
		PodCount:          count.total,
		ServingPodCount:   count.serving,
		AvailablePodCount: count.available,
		Operation:         operation,
	}
	if m.workers == 0 {
		row.ActiveOrdinal = r.repairOrdinal
		if source := m.podOn(r.index, r.running); source != nil {
			row.ActiveOrdinal = source.ordinal
		}
	}
	if row.Operation != nil && r.waiting != "" {
		row.Operation.Waiting = r.waiting
	}
	if r.placementFailure != nil {
		row.LastFailure = r.placementFailure.DeepCopy()
	} else if r.failureReason != "" {
		row.LastFailure = &v1beta1.InstanceTermination{Reason: r.failureReason, PodName: r.failurePod, Time: r.failureTime}
	}
	if !r.readySince.IsZero() {
		at := metav1.NewTime(r.readySince)
		row.ReadySince = &at
	}
	return row, nil
}

// A settled Instance keeps its phase while enough live containers report Ready
// with open gates. PodReady determines whether those pods can receive traffic.
func (m *member) publishedPhase(phase v1beta1.OMENativeInstancePhase, operation *v1beta1.InstanceOperation, count podCounts, served bool) v1beta1.OMENativeInstancePhase {
	if phase != v1beta1.OMENativeInstanceReady || operation != nil {
		return phase
	}
	switch {
	case count.total == 0 || (count.runnersReady == 0 && !served):
		return v1beta1.OMENativeInstancePending
	case !m.rowStillServes(count) && !m.rowMeetsServe(count, count.readyWithGate):
		return v1beta1.OMENativeInstanceRestarting
	}
	return phase
}

// The current attempt and earlier revisions each publish their own record.
func (m *member) heldRecords(target string) []v1beta1.RetryBlock {
	var records []v1beta1.RetryBlock
	if target != "" {
		if current := m.activeRetryRecord(target); current != nil {
			records = append(records, *current)
		}
	}
	return append(records, m.priorRetries...)
}

func (m *member) activeRetryRecord(target string) *v1beta1.RetryBlock {
	switch {
	case (m.retryPolicy != nil || m.workloadResize) && m.retryBlock.AttemptsStarted > 0:
		b := &m.retryBlock
		return &v1beta1.RetryBlock{TargetRevision: target, State: v1beta1.RetryBlockState(b.State), AttemptsStarted: b.AttemptsStarted,
			NextRetryAt: b.NextRetryAt, FirstFailureAt: b.FirstFailureAt, LastFailureAt: b.LastFailureAt, Reason: b.Reason}
	case m.heldAttempts > 0:
		return &v1beta1.RetryBlock{TargetRevision: target, State: v1beta1.RetryBlockHeld, AttemptsStarted: m.heldAttempts, Reason: heldRecordReason}
	case m.failedAttempts > 0:
		return &v1beta1.RetryBlock{TargetRevision: target, State: v1beta1.RetryBlockBackoff, AttemptsStarted: m.failedAttempts, Reason: heldRecordReason}
	}
	return nil
}

// retryBlocksToWorkload mirrors the published retry records into the
// engine's type, the fields the engine's revision rule reads.
func retryBlocksToWorkload(records []v1beta1.RetryBlock) []types.RetryBlock {
	out := make([]types.RetryBlock, 0, len(records))
	for _, r := range records {
		out = append(out, types.RetryBlock{TargetRevision: r.TargetRevision, State: types.RetryBlockState(r.State), AttemptsStarted: r.AttemptsStarted})
	}
	return out
}

// publishedPair is the current revision a publication writes, with the
// stored pair it was decided from.
type publishedPair struct {
	// recorded is the current revision the stored status named before this
	// publication; for a replica never published, the scenario's.
	recorded string
	// clearedFrom is the revision the stored status records the current
	// revision cleared from, "" when it records none.
	clearedFrom string
	current     string
}

// revisionPairToPublish decides the current revision as the replica
// controller does: status.CurrentRevisionFor over the rows, the revision
// their live pods carry, the retry record and the stored pair. The
// controller writes the pair at once when the update revision moves and
// otherwise after the pass that wrote the rows, so a service pass can read
// the rows once before the promotion they earn: a promotion lands in this
// publication when an event stands for its write (promoteStaged) and at the
// latest in the next one (promotePending); every other answer of the rule
// is published at once.
func (d *driver) revisionPairToPublish(ctx context.Context, m *member, ir *v1beta1.InferenceReplica, rows []v1beta1.OMENativeInstanceStatus, target string, pods workloadstatus.PodRevisions) (publishedPair, error) {
	pair := publishedPair{recorded: ir.Status.CurrentRevision, clearedFrom: clearedFromRevisionOf(&ir.Status)}
	if !m.published {
		// The member's first publication: the scenario's current revision
		// stands in for the stored one. An object the pass created anew
		// later, with an empty status, starts from no current revision as
		// the replica controller finds it.
		recorded, err := d.revisionName(ctx, m, m.current)
		if err != nil {
			return publishedPair{}, err
		}
		pair.recorded = recorded
	}
	m.published = true
	if m.promotePending {
		// The promotion the rows earned at the previous publication lands
		// first: it is the tail of the pass that wrote those rows, and the
		// pair this publication writes starts from it.
		pair.recorded = ir.Status.UpdateRevision
		pair.clearedFrom = ""
		m.promotePending = false
	}
	insts := v1beta1convert.InstanceStatusSliceToWorkload(rows)
	pair.current = workloadstatus.CurrentRevisionFor(insts, pair.recorded, target, retryBlocksToWorkload(m.heldRecords(target)), pair.clearedFrom, pods)
	pairWrite := ir.Status.UpdateRevision != target
	if pair.current == target && pair.recorded != target && !pairWrite && !m.promoteStaged {
		// The rows and the promotion are two writes of one pass, so a
		// service pass can read the rows once before the promotion.
		pair.current = pair.recorded
		m.promotePending = true
	}
	m.promoteStaged = false
	return pair, nil
}

// clearedFromRevisionOf names the revision a stored status records the
// current revision cleared from: the update revision while the current
// revision is empty and the CurrentRevisionWithdrawn condition is True,
// "" otherwise, as the replica controller reads it.
func clearedFromRevisionOf(st *v1beta1.InferenceReplicaStatus) string {
	if st.CurrentRevision != "" || !apimeta.IsStatusConditionTrue(st.Conditions, inferencereplica.InferenceReplicaConditionCurrentRevisionWithdrawn) {
		return ""
	}
	return st.UpdateRevision
}

// Admission and the current revision use the same observation of each Instance's pods.
func (d *driver) podsByInstance(ctx context.Context, m *member) (map[int32][]*corev1.Pod, error) {
	live, err := d.memberPods(ctx, m)
	if err != nil {
		return nil, err
	}
	pods := make([]*corev1.Pod, 0, len(live.Items))
	for i := range live.Items {
		pods = append(pods, &live.Items[i])
	}
	return query.BucketPodsByInstanceIdx(pods), nil
}

// memberPods lists a member's pods as the store holds them.
func (d *driver) memberPods(ctx context.Context, m *member) (*corev1.PodList, error) {
	live := &corev1.PodList{}
	if err := d.cluster.cli.List(ctx, live, client.InNamespace(d.opts.Namespace), client.MatchingLabels(d.selectorLabels(m.component))); err != nil {
		return nil, fmt.Errorf("replay: list pods of %s: %w", m.component, err)
	}
	return live, nil
}

// publishedConditions are the Ready condition the replica controller
// decides and, while the pair records an emptied current revision, the
// CurrentRevisionWithdrawn condition beside it, kept in step with the pair
// as the controller keeps it (status.WithdrawnRevisionAfter).
func (d *driver) publishedConditions(m *member, ir *v1beta1.InferenceReplica, status *v1beta1.InferenceReplicaStatus, rows []v1beta1.OMENativeInstanceStatus, pair publishedPair) []metav1.Condition {
	readyStatus, reason := standInReadyCondition(ir, status, rows)
	if m.readyStatus != readyStatus {
		m.readyStatus, m.readyAt = readyStatus, d.clock.Now()
	}
	conditions := []metav1.Condition{{
		Type:               "Ready",
		Status:             readyStatus,
		Reason:             reason,
		LastTransitionTime: metav1.NewTime(m.readyAt),
	}}
	if workloadstatus.WithdrawnRevisionAfter(pair.clearedFrom, pair.recorded, pair.current, status.UpdateRevision) == "" {
		return conditions
	}
	cleared := metav1.Condition{
		Type:               inferencereplica.InferenceReplicaConditionCurrentRevisionWithdrawn,
		Status:             metav1.ConditionTrue,
		Reason:             inferencereplica.ReasonInstanceOffRevision,
		LastTransitionTime: metav1.NewTime(d.clock.Now()),
	}
	if prior := apimeta.FindStatusCondition(ir.Status.Conditions, cleared.Type); prior != nil && prior.Status == cleared.Status {
		cleared.LastTransitionTime = prior.LastTransitionTime
	}
	return append(conditions, cleared)
}

// projectedImage is the image the replica's projected template renders,
// "" before the first projection.
func projectedImage(ir *v1beta1.InferenceReplica) string {
	if len(ir.Spec.Runners) == 0 || len(ir.Spec.Runners[0].Template.Spec.Containers) == 0 {
		return ""
	}
	return ir.Spec.Runners[0].Template.Spec.Containers[0].Image
}

// standInReadyCondition is the replica controller's Ready condition, decided
// in its order: a Failed row, the staged shape under a partition, a roll in
// flight, no Instances, every Instance Ready, then the serving minimum.
// The engine measures the Sequential wait from this condition's transition
// to True, so the stand-in publishes the transitions the replica would.
func standInReadyCondition(ir *v1beta1.InferenceReplica, status *v1beta1.InferenceReplicaStatus, rows []v1beta1.OMENativeInstanceStatus) (metav1.ConditionStatus, string) {
	for _, r := range rows {
		if r.Phase == v1beta1.OMENativeInstanceFailed {
			return metav1.ConditionFalse, "InstanceFailed"
		}
	}
	if partition := irprojector.IRPartition(ir); partition > 0 &&
		workloadstatus.ReachedDesiredShape(v1beta1convert.InstanceStatusSliceToWorkload(rows), status.UpdateRevision, partition, status.Replicas) {
		return metav1.ConditionTrue, "Staged"
	}
	switch {
	case status.UpdateRevision != "" && status.CurrentRevision != status.UpdateRevision:
		return metav1.ConditionUnknown, "RolloutInProgress"
	case status.Replicas == 0:
		return metav1.ConditionFalse, "NoReplicas"
	case status.ReadyReplicas == status.Replicas:
		return metav1.ConditionTrue, "AllInstancesReady"
	case status.ServingReplicas >= isvcstatus.InstanceAvailabilityFloor(status.Replicas, ir.Spec.Replicas, ir.Spec.Lifecycle):
		return metav1.ConditionTrue, "MinimumAvailable"
	}
	return metav1.ConditionFalse, "ReplicaCountMismatch"
}

// seedReprojected fills a member whose replica the pass projected again
// the way the replica controller's first pass leaves it: one Create attempt
// per replica toward the roll target, no pod yet, and no current revision.
func (d *driver) seedReprojected(ctx context.Context, m *member, ir *v1beta1.InferenceReplica) error {
	target, err := d.rollTargetVersion(ctx, m)
	if err != nil {
		return err
	}
	replicas := int32(1)
	if ir.Spec.Replicas != nil {
		replicas = *ir.Spec.Replicas
	}
	m.rows, m.pods = nil, nil
	for i := int32(0); i < replicas; i++ {
		m.rows = append(m.rows, creatingRow(i, target))
	}
	m.reprojected = false
	return nil
}

// renderRows prints the dense rows as index:phase@hash.
func renderRows(rows []v1beta1.OMENativeInstanceStatus) string {
	parts := make([]string, 0, len(rows))
	for _, r := range rows {
		parts = append(parts, fmt.Sprintf("%d:%s@%s", r.Index, r.Phase, orNil(query.RevisionHashFromControllerRevisionName(r.RunningRevision))))
	}
	return "[" + joinFields(parts) + "]"
}

// sync publishes a member after the scenario touched it: its pods first,
// then its status. A member whose replica the scenario removed waits
// until the object exists again.
func (d *driver) sync(ctx context.Context, m *member) error {
	if m.missing {
		if _, err := d.replica(ctx, m.component); apierrors.IsNotFound(err) {
			return nil
		} else if err != nil {
			return err
		}
		m.missing = false
	}
	if err := d.observeScale(ctx, m); err != nil {
		return err
	}
	if err := d.observeGangGates(ctx, m); err != nil {
		return err
	}
	if err := d.syncPods(ctx, m); err != nil {
		return err
	}
	for i := range m.pods {
		m.pods[i].patchFrom = nil
	}
	err := d.publish(ctx, m)
	for i := range m.pods {
		m.pods[i].availableAtDrain = false
	}
	return err
}

// acceptProjectedTarget moves a member onto a pushed target the replica
// projected. A replica that names a new target moves its open attempts to
// it, as it does when an image push names one.
func (d *driver) acceptProjectedTarget(m *member, ir *v1beta1.InferenceReplica) {
	if !m.pendingTarget.projectedOn(ir) {
		return
	}
	// A resize already moved onto the projected target at projection time,
	// so only a newer target moves the member again.
	if !m.workloadResize || m.target != m.pendingTarget {
		m.retarget(m.pendingTarget)
	}
	m.retargetCreateAttempts(m.pendingTarget, d.stepStableVersion(m, ir, m.pendingTarget))
	m.retargetUnservedUpdateAttempts(m.pendingTarget)
	m.pendingTarget = nil
}

// The replica sees its last published rows and the pods still present at its pass.
// The member removes only the groups the replica starts deleting.
func (d *driver) observeScaleDown(ctx context.Context, m *member, ir *v1beta1.InferenceReplica) error {
	if err := d.syncPods(ctx, m); err != nil {
		return err
	}
	pass, err := d.replicaConsult(ctx, ir)
	if err != nil {
		return err
	}
	for _, row := range pass.rows {
		if row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationDelete {
			m.removePodsOf(row.Index)
			m.rows = slices.DeleteFunc(m.rows, func(r rowState) bool { return r.index == row.Index })
		}
	}
	if int32(len(m.rows)) == *ir.Spec.Replicas {
		m.pendingScaleDown = nil
	}
	return nil
}

func (p *replicaPass) gangFinishedCreate(index int32, revision string) bool {
	return slices.ContainsFunc(p.rows, func(row v1beta1.OMENativeInstanceStatus) bool {
		return row.Index == index && row.RunningRevision == revision &&
			row.Phase == v1beta1.OMENativeInstanceReady && row.Operation == nil
	})
}
