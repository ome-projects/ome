package replay

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/podimage"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/runner"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// eventApplier turns one timeline event into the cluster, spec or replica
// change its vocabulary entry names, and returns the detail the trace records.
type eventApplier func(ctx context.Context, d *driver, ev TimelineEvent) (string, error)

// eventAppliers is the set of timeline events the driver can stage. An event
// the vocabulary declares but this map does not carry fails to load.
var eventAppliers map[string]eventApplier

// producedEvents are the events the engines produce inside the pass; a
// scenario stages the facts that make them happen instead of naming them.
var producedEvents = map[string]string{
	"canary.progress":        "the canary executor advances the step; stage the capacity and verb facts that advance it",
	"canary.completed":       "the canary executor completes the ladder; stage the facts that complete it",
	"canary.rolledBack":      "the canary executor records the revert; stage verb.rollback and the pod facts",
	"canary.failed":          "the canary executor parks the unit; stage the timer or crash facts",
	"canary.parked":          "the canary dispatch parks a rollback with no stable revision; stage stable.crMissing and verb.rollback",
	"canary.resumed":         "the canary executor re-arms on verb.resume",
	"coord.staged":           "the coordination pass rests a group Staged; stage member.staged",
	"coord.settled":          "the coordination pass reports a group Idle; stage member.converged",
	"ratio.met":              "the ratio evaluation is the coordination pass's own",
	"ratio.lost":             "the ratio evaluation is the coordination pass's own",
	"ratio.anchorMissing":    "the anchor is absent until the coordination pass snapshots it",
	"seq.nextTurn":           "the Sequential hand-off is the coordination pass's own; stage member.converged on the active member",
	"flush.staleOverwrite":   "the flush overwrites the live group entry on its own; stage ctrl.staleRead",
	"run.adopted":            "the run layer adopts an in-flight ladder on its own; stage ctrl.runLost and a resync",
	"target.new":             "the run layer presents a new target on its own; stage spec.revision",
	"canary.armed":           "the canary executor arms the unit on its own",
	"canary.cutoverCleared":  "the canary executor clears the stable identity on its own",
	"run.open":               "the run layer opens the run on its own",
	"run.retarget":           "the run layer retargets on its own; stage spec.revision",
	"run.close":              "the run layer closes the run on its own",
	"write.coordRolledOut":   "a coordination write the pass makes on its own",
	"write.coordReady":       "a coordination write the pass makes on its own",
	"write.canaryReady":      "a canary write the pass makes on its own",
	"write.canaryPromoted":   "a canary write the pass makes on its own",
	"write.canaryRolledBack": "a canary write the pass makes on its own",
	"write.canarySettled":    "a canary write the pass makes on its own",
	"write.modeSwitch":       "the cleanup's status write; the operator's switch is staged as spec.modeSwitch",
	"read.pinStable":         "a read the run layer makes on its own",
	"read.rollbackStable":    "a read the canary dispatch makes on its own",
	"read.stableCR":          "a read the canary dispatch makes on its own",
	"read.rollbackCR":        "a read the replica controller makes, which the replay does not run",
	"read.statusTrails":      "a read every stage makes on its own; stage ir.stale",
	"cr.collision":           "a hash collision is minted by the replica controller, which the replay does not run",
	"scope.rotated":          "a replica recreated under a new owner UID is not modelled; a projected replica deleted and projected again under the same service is staged as replica.reprojected",
	"ir.readError":           "the fake apiserver answers every replica read",
	"analysis.unavailable":   "the gate's miss is the pass's own: stage no analysis.sample anywhere for no sampler, none for a member for no fresh sample",
	"member.staged":          "a staged member needs the user partition flow, which is not modelled",
	"ir.staged":              "the replica rests at its staged shape on its own; stage the partition and ir.straggling, and the current revision stays behind the update revision by the engine's rule",
	"timer.pauseElapsed":     "a timed soak is not modelled",
	"timer.drainElapsed":     "a drain window is not modelled",
	"pod.canaryDeleted":      "stage member.capacityLost on the new revision with a grace period to observe the deleting pod",
	"pod.replacementReady":   "the released floor's replacement is not modelled",
	"verb.pause":             "the pause is staged as spec.pause",
	"verb.unpause":           "the unpause is staged as spec.unpause",
	"spec.groupEdited":       "a group edit is staged as spec.planEdit",
	"policy.changed":         "a policy body edit is not modelled",
}

// Produced reports whether the engines produce an event inside the pass,
// so no scenario stages it, with the note saying what a scenario stages
// instead.
func Produced(id string) (note string, ok bool) {
	note, ok = producedEvents[id]
	return note, ok
}

// Stageable reports whether a scenario may stage the event: an applier
// exists for it.
func Stageable(id string) bool {
	_, ok := eventAppliers[id]
	return ok
}

// staleReadEvents are the events that stage a pass over the previous
// tick's cache; a run that stages one snapshots the store every tick.
var staleReadEvents = map[string]struct{}{
	"ctrl.staleRead":   {},
	"pass.staleRecord": {},
	"read.staleCopy":   {},
}

func init() {
	eventAppliers = map[string]eventApplier{
		inPlaceImageRoll:           applyInPlaceImageRoll,
		imageRestarted:             applyImageRestarted,
		podimage.Event:             applyPodImage,
		podScheduledEvent:          applyPodScheduled,
		containersReadyEvent:       applyPodReadiness,
		podReadyEvent:              applyPodReadiness,
		"ctrl.resync":              applyResync,
		"ctrl.crash":               applyCtrlCrash,
		"pass.resync":              applyResync,
		"spec.revision":            applyTargetChange,
		PairingProtocolEdit:        applyPairingProtocol,
		TemplateAnnotations:        applyTemplateAnnotations,
		"member.targetChanged":     applyTargetChange,
		"replica.targetBumped":     applyTargetChangeOrRuntimeEdit,
		"runtime.drifted":          applyRuntimeDrift,
		"runtime.synced":           applyRuntimeSync,
		"runtime.editRefused":      applyRuntimeEditRefused,
		"member.rollback":          applyMemberRollback,
		"ir.converged":             applyConverged,
		"ir.straggling":            applyStraggling,
		"ir.stale":                 applyStale,
		RecreateStarted:            applyRecreateStarted,
		RolloutConsult:             applyRolloutConsult,
		"member.surgePodCreated":   applySurgePod,
		moveCopyCreated:            applyMoveCopyCreated,
		SurgeRetryStarted:          applySurgeRetryStarted,
		SurgeSourceDraining:        applySurgeSourceDraining,
		"member.readyOnTarget":     applyReadyOnTarget,
		"member.oldPodsGone":       applyOldPodsGone,
		"member.converged":         applyPromote,
		"replica.currentPromoted":  applyPromote,
		"replica.currentWithdrawn": applyWithdraw,
		"member.capacityLost":      applyCapacityLost,
		"member.failed":            applyFailed,
		"member.surgeFailed":       applySurgeFailed,
		"member.held":              applyHeld,
		"member.recovered":         applyRowPhase(v1beta1.OMENativeInstanceReady),
		"member.dark":              applyDark,
		"ir.missing":               applyReplicaMissing,
		"capacity.reached":         applyCapacityReached,
		"capacity.dropped":         applyCapacityDropped,
		"pod.stableGone":           applyStablePodGone,
		"pod.canaryCrashed":        applyRunnerRestart,
		"pod.canaryRestarted":      applyRunnerRestart,
		"analysis.sample":          applyAnalysisSample,
		"record.legacy":            applyRecordLegacy,
		"pod.rejectedGone":         applyRejectedGone,
		"pod.lastStableRolled":     applyLastStableRolled,
		"stable.crMissing":         applyCollected,
		"cr.collected":             applyCollected,
		"replica.reprojected":      applyReprojected,
		"verb.repin":               applyRepin,
		"plan.repin":               applyRepin,
		"verb.rollback":            applyAnnotation(constants.RolloutRollbackAnnotation, "true"),
		"verb.promote":             applyPromoteVerb(constants.RolloutPromoteAnnotation),
		"verb.promoteForce":        applyPromoteVerb(constants.RolloutPromoteForceAnnotation),
		"verb.resume":              applyPromoteVerb(constants.RolloutResumeAnnotation),
		"spec.pause":               applyAnnotation(constants.PausedRolloutAnnotation, "true"),
		"spec.unpause":             applyAnnotation(constants.PausedRolloutAnnotation, ""),
		"plan.drift":               applyPlanEdit,
		"spec.planEdit":            applyPlanEdit,
		"spec.modeSwitch":          applyModeSwitch,
		"plan.unresolved":          applyPolicyRemoved,
		"policy.unresolved":        applyPolicyRemoved,
		"policy.resolved":          applyPolicyResolved,
		"spec.replicas":            applyReplicas,
		ReplicaScale:               applyReplicaScale,
		"spec.partition":           applyPartition,
		"ctrl.staleRead":           applyStaleRead,
		"pass.staleRecord":         applyStaleRead,
		"read.staleCopy":           applyStaleRead,
		"ctrl.runLost":             applyRunLost,
		"run.lost":                 applyRunLost,
		"api.flushFailed":          applyFlushFailed,
		"api.conflict":             applyConflict,
		"api.serviceWriteFailed":   applyServiceWriteFailed,
		"timer.soak":               applySoakTimer,
		"timer.readyTimeout":       applyReadyTimeoutTimer,
		PeerServicesCreated:        applyPeerServicesCreated,
		RecordSetBack:              applyRecordSetBack,
		StrategyEdit:               applyStrategyEdit,
		RestartPolicyEdit:          applyRestartPolicyEdit,
		StablePodBack:              applyStablePodBack,
		RevisionWithAnnotations:    applyRevisionWithAnnotations,
	}
}

// eventArgKeys is the argument each event reads. An event absent from the
// map takes no arguments.
var eventArgKeys = map[string][]string{
	inPlaceImageRoll:           {"component"},
	imageRestarted:             {"component", "index", "ordinal", "uid", "image"},
	podimage.Event:             {"component", "index", "ordinal", "image", "uid"},
	podScheduledEvent:          {"component", "index", "runner", "ordinal", "containerWaiting"},
	containersReadyEvent:       {"component", "index", "ordinal"},
	podReadyEvent:              {"component", "index", "ordinal"},
	ClockAdvance:               {"duration"},
	PeerServicesCreated:        {"component"},
	RecordSetBack:              {"component"},
	StrategyEdit:               {"component", "strategy"},
	RestartPolicyEdit:          {"component", "policy"},
	StablePodBack:              {"component", "index"},
	"spec.revision":            {"component", "image", "protocol", "annotations", "env"},
	PairingProtocolEdit:        {"protocol", "annotations"},
	TemplateAnnotations:        {"annotations", "readinessProbes", "groups"},
	"member.targetChanged":     {"component", "image", "protocol"},
	"replica.targetBumped":     {"component", "components", "image", "protocol", "env", "args"},
	"runtime.drifted":          {"component", "components", "image"},
	"runtime.synced":           {"value"},
	"runtime.editRefused":      {"component", "image", "reason"},
	"member.rollback":          {"component"},
	"ir.converged":             {"component"},
	"ir.straggling":            {"component", "trailing"},
	"ir.stale":                 {"component", "lag"},
	moveCopyCreated:            {"component", "index", "replacement", "uid", "fromNode"},
	"member.surgePodCreated":   {"component", "index", "replacement", "runner", "ordinal", "waiting", "containerWaiting", "unassigned"},
	RecreateStarted:            {"component", "index", "kubeletDelay", "endpointDelay"},
	"member.readyOnTarget":     {"component", "index", "runner", "ordinal", "listedAfter", "containersOnly", "image"},
	SurgeSourceDraining:        {"component", "index"},
	SurgeRetryStarted:          {"component"},
	RolloutConsult:             {"component", "index"},
	"member.oldPodsGone":       {"component", "index", "image"},
	"member.converged":         {"component"},
	"replica.currentPromoted":  {"component"},
	"replica.currentWithdrawn": {"component"},
	"member.capacityLost":      {"component", "index", "gone", "afterDeleteRequest", "image", "gracePeriodSeconds", "runner", "ordinal", "kubeletStopped", "containersOnly"},
	"member.failed":            {"component", "index", "reason", "unrecorded", "recordedAttempt"},
	"member.surgeFailed":       {"component", "index", "reason", "unrecorded", "recordedAttempt"},
	"member.held":              {"component", "attempts", "image"},
	"member.recovered":         {"component", "index"},
	"member.dark":              {"component"},
	"ir.missing":               {"component"},
	"capacity.reached":         {"component"},
	"capacity.dropped":         {"component", "index"},
	"pod.stableGone":           {"component", "index", "gone"},
	"pod.canaryCrashed":        {"component", "index", "ordinal", "reason", "exitMessage", "exitCode"},
	"pod.canaryRestarted":      {"component", "index", "runner", "ordinal", "waiting", "reason", "ready", "exitMessage", "exitCode"},
	"analysis.sample":          {"component", "outcome"},
	"record.legacy":            {"component"},
	"pod.rejectedGone":         {"component"},
	"pod.lastStableRolled":     {"component"},
	"stable.crMissing":         {"component", "image"},
	"cr.collected":             {"component", "image"},
	"replica.reprojected":      {"component"},
	"verb.repin":               {"value"},
	"plan.repin":               {"value"},
	"verb.promote":             {"component", "image"},
	"verb.promoteForce":        {"component", "image"},
	"verb.resume":              {"component", "image"},
	"plan.drift":               {"groups"},
	"spec.planEdit":            {"groups"},
	"spec.modeSwitch":          {"component", "groups"},
	"plan.unresolved":          {"name"},
	"policy.unresolved":        {"name"},
	"policy.resolved":          {"name"},
	"spec.replicas":            {"component", "to"},
	ReplicaScale:               {"component", "to"},
	"spec.partition":           {"component", "to"},
	"api.flushFailed":          {"count"},
	"api.conflict":             {"write", "count"},
	"api.serviceWriteFailed":   {"count"},
	"timer.soak":               {"slack"},
	"timer.readyTimeout":       {"slack"},
	"ctrl.crash":               {"leaseWait"},
	RevisionWithAnnotations:    {"component", "image", "env", "annotations"},
}

// apply stages one event and records it.
func (d *driver) apply(ctx context.Context, ev TimelineEvent) error {
	if ev.ID == ClockAdvance {
		detail, err := d.advance("clock.advance", ev.Args.Duration)
		if err != nil {
			return err
		}
		d.trace.applied(ev, detail)
		return nil
	}
	applier, ok := eventAppliers[ev.ID]
	if !ok {
		return fmt.Errorf("replay: no applier for event %s", ev.ID)
	}
	priorProtocol := d.service.protocol()
	observeWrite := d.revisionWriteObserver(ev.ID)
	detail, err := applier(ctx, d, ev)
	if err != nil {
		return err
	}
	if observeWrite != nil {
		observeWrite()
	}
	if d.opts.ObservePairing != nil && (ev.ID == PairingProtocolEdit || priorProtocol != d.service.protocol()) {
		d.opts.ObservePairing(PairingPublication{ProtocolEdit: true})
	}
	d.trace.applied(ev, detail)
	return nil
}

// advance moves the injected clock forward.
func (d *driver) advance(field, value string) (string, error) {
	delta, err := ParseDuration(field, value)
	if err != nil {
		return "", err
	}
	if delta < 0 {
		return "", fmt.Errorf("replay: %s: the clock does not run backwards", field)
	}
	d.clock.Step(delta)
	return "by=" + delta.String(), nil
}

func requireMember(d *driver, ev TimelineEvent) (*member, error) {
	if ev.Args.Component == "" {
		return nil, fmt.Errorf("replay: event %s needs a component", ev.Key())
	}
	return d.member(ev.Args.Component)
}

func requireImage(ev TimelineEvent) (string, error) {
	if ev.Args.Image == "" {
		return "", fmt.Errorf("replay: event %s needs the image whose template mints the revision", ev.Key())
	}
	return ev.Args.Image, nil
}

func applyPodImage(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if err := validatePodImageEvent(ev); err != nil {
		return "", err
	}
	m, err := d.member(ev.Args.Component)
	if err != nil {
		return "", err
	}
	var ordinal int32
	if ev.Args.Ordinal != nil {
		ordinal = *ev.Args.Ordinal
	}
	p := m.podAt(*ev.Args.Index, ordinal)
	if m.workers > 0 && ordinal == 0 {
		p = m.leaderAt(*ev.Args.Index)
	}
	if p == nil {
		return "", fmt.Errorf("%s: %s Instance %d has no live pod at ordinal %d", ev.ID, m.component, *ev.Args.Index, ordinal)
	}
	if d.service.ContainerName == "" {
		return "", fmt.Errorf("%s: set initial.service.containerName to the runner whose image the event writes", ev.ID)
	}
	if !p.published || p.patchFrom != nil {
		// Earlier creates and template patches in this tick reach the pod before this write.
		if err := d.syncPods(ctx, m); err != nil {
			return "", err
		}
	}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podName(m.component, *p)}
	var pod corev1.Pod
	if err := d.cluster.cli.Get(ctx, key, &pod); err != nil {
		return "", fmt.Errorf("%s: get pod %s: %w", ev.ID, key, err)
	}
	generation := pod.Generation
	if err := d.cluster.staging(func() error {
		return podimage.Patch(ctx, d.cluster.cli, &pod, d.runnerContainerName(), ev.Args.Image, ev.Args.UID)
	}); err != nil {
		return "", err
	}
	if pod.Generation != generation {
		p.specImage = ev.Args.Image
	}
	return "pod=" + key.Name + " image=" + ev.Args.Image, nil
}

func applyResync(context.Context, *driver, TimelineEvent) (string, error) {
	return "", nil
}

// applyCtrlCrash is the manager process restarting between two passes.
// The service, its replicas, the policies, the revisions and the pods are
// durable, and no stage keeps anything between passes that outranks them:
// the run layer, the canary executor and the coordination pass each read
// their state back from status, so the pass that follows is the
// new manager's first and reads what the apiserver holds. What the restart
// costs is time: leaseWait is how long the new manager waits for the
// leader Lease before that pass, and the clock moves by it.
func applyCtrlCrash(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Variant != "" {
		return "", fmt.Errorf("replay: ctrl.crash takes no variant")
	}
	wait, err := ParseDuration("ctrl.crash.leaseWait", ev.Args.LeaseWait)
	if err != nil {
		return "", err
	}
	if wait < 0 {
		return "", fmt.Errorf("replay: ctrl.crash.leaseWait: the clock does not run backwards")
	}
	if wait == 0 {
		return "", nil
	}
	d.clock.Step(wait)
	return "leaseWait=" + wait.String(), nil
}

// applyTargetChange edits a Component's template image: the service spec
// moves, the projection targets the new revision, and the replica records
// it as its update revision. With a protocol the revision the image mints
// carries it and spec.rollout.pairingProtocol moves to it.
func applyTargetChange(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	cs := d.service.Components[string(m.component)]
	override := cs.Image
	if ev.Args.ClearImage || ev.Args.Image != "" || m.workers == 0 || ev.Args.Env == nil {
		_, next, err := pushImage(d, m, ev)
		if err != nil {
			return "", err
		}
		override = next
	}
	if ev.Args.ClearImage {
		cs.singleRunner = m.workers == 0
	}
	cs.Image = override
	if ev.Args.TemplateAnnotations != nil {
		cs.Annotations = copyMap(ev.Args.TemplateAnnotations)
	}
	if ev.Args.Env != nil {
		cs.Env = ev.Args.Env
	}
	return d.writeMemberTarget(ctx, m, cs, ev.Args.Protocol, ev.Args.ClearImage)
}

// writeMemberTarget records a pushed runner template as the member's new
// target. A gang waits for the projected replica before it retargets, as a
// cleared push does; the replica records the template on its next publish.
func (d *driver) writeMemberTarget(ctx context.Context, m *member, cs ComponentState, protocol string, waitForProjection bool) (string, error) {
	d.service.Components[string(m.component)] = cs
	image := d.imageOf(m.component)
	detail := fmt.Sprintf("component=%s image=%s", m.component, image)
	if waitForProjection {
		detail += " override=removed"
	}
	if protocol != "" {
		d.service.PairingProtocol = &protocol
	}
	waitForProbe := cs.readinessProbe != nil || m.desired.readinessProbe != nil || (m.target != nil && m.target.readinessProbe != nil)
	isvc, err := d.writeServiceSpec(ctx)
	if err != nil {
		return "", err
	}
	m.desired, err = d.requestedRunnerVersion(isvc, m, image, d.service.protocol())
	if err != nil {
		return "", err
	}
	// A gang needs both pod templates, and a resize needs the projected replica count.
	// A pending runtime change delays projection until the service accepts it.
	drifted := d.runtime != nil && d.runtime.drifted()
	wait := waitForProjection || m.workloadResize || m.waitForImageProjection
	probe := waitForProbe && !m.workloadResize
	if drifted || waitForProbe || m.workers > 0 || wait {
		m.pendingTarget = m.desired
		detail += projectionDetail(drifted, probe, wait)
	} else if err := d.retargetToDesired(ctx, m); err != nil {
		return "", err
	}
	if protocol != "" {
		detail += " protocol=" + protocol
		if err := d.followPairingProtocol(isvc); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("%s generation=%d", detail, isvc.Generation), nil
}

// A resize or a cleared image can wait for the replica's template.
// A pending runtime change takes precedence in the trace.
func projectionDetail(drifted, waitForProbe, waitForProjection bool) string {
	if drifted {
		return " projection=after-sync"
	}
	if waitForProjection && !waitForProbe {
		return " projection=after-projection"
	}
	return ""
}

// retargetToDesired moves a member and its open attempts onto its new target.
func (d *driver) retargetToDesired(ctx context.Context, m *member) error {
	m.pendingTarget = nil
	m.retarget(m.desired)
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return err
	}
	m.retargetCreateAttempts(m.desired, d.stepStableVersion(m, ir, m.desired))
	m.retargetUnservedUpdateAttempts(m.desired)
	return nil
}

// applyMemberRollback returns a member's template to its current revision
// while its pods of the abandoned revision still exist.
func applyMemberRollback(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if m.current == nil || m.current == m.desired {
		return "", fmt.Errorf("replay: member.rollback: %s targets its current revision already", m.component)
	}
	if !slices.Equal(m.current.args, m.desired.args) {
		return "", fmt.Errorf("replay: %s: restore the earlier arguments with a runtime edit", ev.Key())
	}
	cs := d.service.Components[ev.Args.Component]
	runner := m.current.serviceRunner()
	if !maps.Equal(m.current.annotations, m.desired.annotations) || !m.current.sameProbe(m.desired) {
		patch := make(map[string]*string)
		for k := range m.desired.annotations {
			patch[k] = nil
		}
		for k, v := range m.current.annotations {
			patch[k] = &v
		}
		sameWorker := m.current.workerImage == m.desired.workerImage && slices.Equal(m.current.workerArgs, m.desired.workerArgs) &&
			equality.Semantic.DeepEqual(m.current.workerEnv, m.desired.workerEnv)
		if sameWorker && m.current.sameRunner(m.desired.image, m.desired.env, m.desired.args) &&
			equality.Semantic.DeepEqual(runner, m.desired.serviceRunner()) {
			ev.Args.Annotations = map[string]map[string]*string{ev.Args.Component: patch}
			if !m.current.sameProbe(m.desired) {
				ev.Args.ReadinessProbes = map[string]*corev1.Probe{ev.Args.Component: m.current.readinessProbe}
			}
			ev.Variant = ""
			return applyTemplateAnnotations(ctx, d, ev)
		}
		cs.Annotations = patchAnnotations(maps.Clone(cs.Annotations), patch)
	}
	cs.Image, cs.Env = runner.Image, runner.Env
	cs.readinessProbe, cs.probes = m.current.readinessProbe, m.current.probes
	workerImage, fromRuntime := m.workerImage, m.workerFromRuntime
	if err := d.restoreRunnerImages(ctx, m, &cs, ev.Args.Protocol); err != nil {
		return "", err
	}
	if err := d.checkRollbackEnvironment(ctx, m, cs, ev.Args.Protocol); err != nil {
		m.workerImage, m.workerFromRuntime = workerImage, fromRuntime
		return "", err
	}
	return d.writeMemberTarget(ctx, m, cs, ev.Args.Protocol, false)
}

// A rollback keeps each runner's image inherited when the runtime still supplies that image.
func (d *driver) restoreRunnerImages(ctx context.Context, m *member, cs *ComponentState, protocol string) error {
	if !m.workerFromRuntime && m.current.workerImage != m.desired.workerImage {
		m.workerImage = m.current.workerImage
	}
	if d.runtime == nil || (cs.Image != "" && !m.workerFromRuntime) {
		return nil
	}
	image, err := d.rollbackRuntimeImage(ctx, m.component, *cs, protocol)
	if err != nil {
		return err
	}
	if cs.Image == "" && image != m.current.image {
		cs.Image = m.current.image
	}
	if m.workerFromRuntime && image != m.current.workerImage {
		m.workerImage, m.workerFromRuntime = m.current.workerImage, false
	}
	return nil
}

// applyConverged settles a member on its roll target: every row Ready on it
// with every declared pod Ready, and the current revision promoted in the same
// publication. The roll target is the revision the replica's rollback
// target names while that revision is retained for it, as the replica
// controller rolls; else the spec target. The publication promotes by the
// engine's rule, so a Held retry record on the target keeps the current
// revision where it was.
func applyConverged(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	target, err := d.rollTargetVersion(ctx, m)
	if err != nil {
		return "", err
	}
	if err := d.settlePods(ctx, m, target, 0); err != nil {
		return "", err
	}
	return fmt.Sprintf("component=%s revision=%s", m.component, target), nil
}

// applyReprojected deletes a member's replica, as an operator's delete does:
// its pods leave with it, and the garbage collector keeps every
// ControllerRevision the service still owns and drops the rest. The member
// has no rows until the pass projects the replica again, and then comes up
// Pending on the replica's roll target before any pod runs.
func applyReprojected(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	kept, dropped, err := d.collectAfterDelete(ctx, m, ir.UID)
	if err != nil {
		return "", err
	}
	if err := d.cluster.staging(func() error { return d.cluster.cli.Delete(ctx, ir) }); err != nil {
		return "", fmt.Errorf("replay: delete replica %s: %w", ir.Name, err)
	}
	pods := len(m.pods)
	m.rows, m.pods = nil, nil
	m.current, m.target = nil, m.desired
	m.reprojected = true
	return fmt.Sprintf("component=%s replica=%s pods=%d revisions-kept=%d revisions-collected=%d", m.component, ir.Name, pods, kept, dropped), nil
}

// collectAfterDelete is the garbage collector's pass over a member's
// ControllerRevisions once its replica is deleted: a revision another live
// owner holds stays with the deleted replica's reference removed, and one
// the replica alone owned is deleted. It reports how many stayed and how
// many went.
func (d *driver) collectAfterDelete(ctx context.Context, m *member, replicaUID k8stypes.UID) (kept, dropped int, err error) {
	for version, cr := range m.revisions {
		live := &appsv1.ControllerRevision{}
		if err := d.cluster.cli.Get(ctx, client.ObjectKeyFromObject(cr), live); err != nil {
			if apierrors.IsNotFound(err) {
				delete(m.revisions, version)
				continue
			}
			return 0, 0, fmt.Errorf("replay: read revision %s: %w", cr.Name, err)
		}
		owners := make([]metav1.OwnerReference, 0, len(live.OwnerReferences))
		for _, ref := range live.OwnerReferences {
			if ref.UID != replicaUID {
				owners = append(owners, ref)
			}
		}
		if len(owners) == 0 {
			if err := d.cluster.staging(func() error { return d.cluster.cli.Delete(ctx, live) }); err != nil {
				return 0, 0, fmt.Errorf("replay: collect revision %s: %w", live.Name, err)
			}
			delete(m.revisions, version)
			dropped++
			continue
		}
		live.OwnerReferences = owners
		if err := d.cluster.staging(func() error { return d.cluster.cli.Update(ctx, live) }); err != nil {
			return 0, 0, fmt.Errorf("replay: remove the deleted replica from revision %s: %w", live.Name, err)
		}
		m.revisions[version] = live
		kept++
	}
	return kept, dropped, nil
}

// applyStraggling stands every Instance of a member but the named number
// of its lowest ones Ready on the target, the rest on the previous
// revision, and names the target as the member's stable image. The
// publication decides the current revision by the engine's rule, which
// keeps the previous revision while an Instance trails the target.
func applyStraggling(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.Trailing <= 0 || int(ev.Args.Trailing) >= len(m.rows) {
		return "", fmt.Errorf("replay: ir.straggling: trailing must be between 1 and %d", len(m.rows)-1)
	}
	if err := d.settlePods(ctx, m, m.target, ev.Args.Trailing); err != nil {
		return "", err
	}
	return fmt.Sprintf("component=%s trailing=%d", m.component, ev.Args.Trailing), nil
}

// applyStale publishes the member's next status behind its generation, or
// with lag=status publishes nothing beyond a promotion the stored rows
// earned, so the last written status stands, rows included, as it does
// while the replica controller has not run since the spec moved.
func applyStale(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	switch ev.Args.Lag {
	case "", "generation":
		m.stale = true
	case "status":
		m.keepStatus = true
	default:
		return "", fmt.Errorf("replay: %s: lag must be generation or status, got %q", ev.Key(), ev.Args.Lag)
	}
	detail := "component=" + string(m.component)
	if ev.Args.Lag != "" {
		detail += " lag=" + ev.Args.Lag
	}
	return detail, nil
}

func (m *member) checkGangPass(ev TimelineEvent) error {
	if m.workers > 0 && m.keepStatus {
		return fmt.Errorf("replay: %s: %s must run before it can start a gang on the target revision", ev.Key(), m.component)
	}
	return nil
}

// applySurgePod stages the new pod before it is Ready. A surge can start beside
// the old pod. A recreate opens its drain and waits for the old name to be free.
// A create attempt starts the pod on its own revision.
func applySurgePod(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	// Walks with individual starts check each pod's request below.
	// A grouped walk needs the replica to run before it can start a gang.
	if !m.separateGangStarts {
		if err := m.checkGangPass(ev); err != nil {
			return "", err
		}
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	if err := m.validateUnassignedPod(ir, ev); err != nil {
		return "", err
	}
	if m.separateGangStarts && ev.Args.Runner == nil && ev.Args.Ordinal == nil {
		if err := d.checkGroupedGangStart(ctx, m, ir, ev); err != nil {
			return "", err
		}
	}
	if ev.Args.Runner != nil {
		if err := d.checkGangStartAdmission(ctx, m, ir, ev); err != nil {
			return "", err
		}
	} else if m.workers > 0 && ev.Args.Ordinal != nil {
		return "", fmt.Errorf("replay: %s: a gang creates its runners at their own ordinals", ev.Key())
	}
	if err := d.checkDrainBeforePodCreation(m, ev.Args.Index); err != nil {
		return "", err
	}
	if err := d.checkPairingSurges(ctx, ir, m, ev.Args.Index); err != nil {
		return "", err
	}
	if ev.Args.Replacement != nil {
		if recreatesPods(ir) {
			return "", fmt.Errorf("replay: %s: RecreatePod builds at the pod's own Instance and cannot start a second row", ev.Key())
		}
		if ev.Args.Index != nil {
			if row := m.row(*ev.Args.Index); row != nil {
				if err := d.beforeSurge(ctx, ev, row.index); err != nil {
					return "", err
				}
				if err := m.checkReplacementStart(row, d.clock.Now()); err != nil {
					return "", err
				}
			}
		}
		return d.applyGangSurge(m, ev)
	}
	var indexes []int32
	if ev.Args.Index != nil {
		if m.row(*ev.Args.Index) == nil {
			return "", fmt.Errorf("replay: %s: no row %d", ev.Key(), *ev.Args.Index)
		}
		indexes = []int32{*ev.Args.Index}
	} else {
		for _, row := range m.rows {
			indexes = append(indexes, row.index)
		}
	}
	detail := ev.gangStepDetail()
	if ev.Args.Ordinal != nil && ev.Args.Runner == nil {
		detail = fmt.Sprintf(" ordinal=%d", *ev.Args.Ordinal)
	}
	for _, index := range indexes {
		row := m.row(index)
		if err := m.checkReplacementStart(row, d.clock.Now()); err != nil {
			return "", err
		}
		if err := d.beforeSurge(ctx, ev, index); err != nil {
			return "", err
		}
		if err := d.stageInstancePods(ctx, ir, m, row, ev); err != nil {
			return "", err
		}
	}
	if ev.Args.Waiting != "" {
		detail += " waiting=" + ev.Args.Waiting
	}
	return fmt.Sprintf("component=%s instances=%d revision=%s%s", m.component, len(indexes), m.target, detail), nil
}

func (d *driver) stageInstancePods(ctx context.Context, ir *v1beta1.InferenceReplica, m *member, row *rowState, ev TimelineEvent) error {
	if row.recreate != nil || (recreatesPods(ir) && row.running != nil && row.running != m.target && row.replaces == nil) {
		return d.createRebuiltPod(ctx, ir, m, row, ev)
	}
	version := m.target
	row.draining = nil
	if row.refill != nil {
		version = row.running
	} else if row.createAttempt() || (m.separateGangStarts && row.replaces != nil) {
		// A create keeps its target revision until its pod is Ready.
		version = row.target
	} else if m.workers == 0 || (row.replaces == nil && row.running != version) {
		if m.workers == 0 && row.running != m.target && (row.surge == nil || row.surge.target != m.target || row.phase != v1beta1.OMENativeInstanceUpdating) {
			row.openSurge(m.target, d.clock.Now(), d.instanceReadyTimeout(ir))
		}
		row.phase = v1beta1.OMENativeInstanceUpdating
		row.target = m.target
	}
	row.waiting = ev.Args.Waiting
	if m.workers > 0 {
		if err := d.stageGangPods(m, row, version, ev); err != nil {
			return fmt.Errorf("replay: %s: %w", ev.Key(), err)
		}
		return nil
	}
	if existing := m.podOn(row.index, version); existing != nil {
		if existing.failedUID != "" {
			return fmt.Errorf("replay: %s Instance %d must remove the failed replacement before creating its retry", m.component, row.index)
		}
		return nil
	}
	ordinal, err := d.replacementOrdinal(m, row, ev)
	if err != nil {
		return err
	}
	p := newUnreadyPod(row.index, ordinal, version, row.rebuilds, ev.Args.ContainerWaiting)
	if err := d.checkRetryPodName(ctx, m, row, p); err != nil {
		return err
	}
	p.waitForServing = ev.Args.ContainerWaiting != "" || d.instanceReadyTimeout(ir) > 0
	p.created = d.clock.Now()
	m.pods = append(m.pods, p)
	return nil
}

// replacementSlot is the slot a single-pod Instance's replacement takes:
// of the engine's two slots, 0 and 1, the one the pod of the row's own
// revision does not hold. A fresh Instance's pod holds 0, so its first
// replacement builds at 1 and the next, once that one serves, at 0. An
// Instance with no pod of its own revision at slot 1 builds at 1.
func (m *member) replacementSlot(row *rowState) int32 {
	for _, p := range m.pods {
		if p.index == row.index && p.version == row.running && p.ordinal == 1 {
			return 0
		}
	}
	return 1
}

// replacementOrdinal is the pod ordinal a new replacement of an Instance
// takes. Unnamed, it is the replacement slot, and whatever pod sits there
// leaves first, as the engine deletes a pod of another revision at the
// slot before it builds there; the engine never builds a third pod. A
// named ordinal is taken as written, even a slot the engine would not
// pick: it lets a scenario name an ordinal of its own for a second
// replacement. It must be free, since two pods of one name would leave
// only the newer in the cluster.
func (d *driver) replacementOrdinal(m *member, row *rowState, ev TimelineEvent) (int32, error) {
	if ev.Args.Ordinal != nil {
		if taken := m.podAt(row.index, *ev.Args.Ordinal); taken != nil {
			return 0, fmt.Errorf("replay: %s: ordinal %d of Instance %d of %s is held by pod %s; name a free ordinal or leave it out", ev.Key(), *ev.Args.Ordinal, row.index, m.component, d.podName(m.component, *taken))
		}
		return *ev.Args.Ordinal, nil
	}
	slot := m.replacementSlot(row)
	if m.podAt(row.index, slot) != nil {
		m.removePod(row.index, slot)
	}
	return slot, nil
}

// podAt is an Instance's pod at the given ordinal, nil when it has none.
func (m *member) podAt(index, ordinal int32) *podState {
	for i := range m.pods {
		if m.pods[i].index == index && m.pods[i].ordinal == ordinal {
			return &m.pods[i]
		}
	}
	return nil
}

// removePod drops an Instance's pod at the given ordinal.
func (m *member) removePod(index, ordinal int32) {
	kept := m.pods[:0]
	for _, p := range m.pods {
		if p.index != index || p.ordinal != ordinal {
			kept = append(kept, p)
		}
	}
	m.pods = kept
}

// applyGangSurge opens a gang surge on one Instance: the replacement gang
// is a row of its own at the named index, Creating toward the target with
// its pod not yet Ready, and the source row names that index, as the engine
// writes the pair. member.readyOnTarget on the replacement's index readies
// it; member.oldPodsGone on the source's index ends the pair, the
// replacement promoted in the source's place and the source row gone.
// A waiting word on the event stands on the replacement's row, where the
// engine names the wait of a gang surge.
func (d *driver) applyGangSurge(m *member, ev TimelineEvent) (string, error) {
	if ev.Args.Index == nil {
		return "", fmt.Errorf("replay: %s: a replacement index needs the index of the Instance it replaces", ev.Key())
	}
	source := m.row(*ev.Args.Index)
	if source == nil {
		return "", fmt.Errorf("replay: %s: no row %d", ev.Key(), *ev.Args.Index)
	}
	if m.workers > 0 && source.running == m.target {
		return "", fmt.Errorf("replay: %s: Instance %d already runs its projected target", ev.Key(), source.index)
	}
	replacement := *ev.Args.Replacement
	if m.row(replacement) != nil {
		return "", fmt.Errorf("replay: %s: row %d exists; a replacement is built at a free index", ev.Key(), replacement)
	}
	if source.replacement != nil {
		return "", fmt.Errorf("replay: %s: Instance %d of %s already has its replacement at %d", ev.Key(), source.index, m.component, *source.replacement)
	}
	sourceIndex := source.index
	source.phase = v1beta1.OMENativeInstanceUpdating
	source.target = m.target
	source.replacement = &replacement
	m.rows = append(m.rows, rowState{index: replacement, phase: v1beta1.OMENativeInstanceCreating, target: m.target, replaces: &sourceIndex, waiting: ev.Args.Waiting})
	if err := m.startReplacementPods(m.row(replacement), ev, d.clock.Now()); err != nil {
		return "", err
	}
	detail := fmt.Sprintf("component=%s instances=1 revision=%s replacement=%d%s", m.component, m.target, replacement, ev.gangStepDetail())
	if ev.Args.Waiting != "" {
		detail += " waiting=" + ev.Args.Waiting
	}
	return detail, nil
}

// podOn is an Instance's pod on the given revision, nil when it has none.
func (m *member) podOn(index int32, version *memberVersion) *podState {
	for i := range m.pods {
		if m.pods[i].index == index && m.pods[i].version == version {
			return &m.pods[i]
		}
	}
	return nil
}

// applySurgeFailed ends an Instance's surge without its replacement
// serving. The row reads Ready, the phase the replica publishes over the
// engine's Failed row while the old pod serves, keeps the target revision
// and carries no operation; the extra pod stays, never Ready, until a
// start on the Instance replaces it. A gang surge, whose replacement is a
// row of its own, is given up whole instead (giveUpGangSurge).
func applySurgeFailed(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.Index == nil {
		return "", fmt.Errorf("replay: %s needs the row index", ev.Key())
	}
	row := m.row(*ev.Args.Index)
	if row == nil {
		return "", fmt.Errorf("replay: %s: no row %d", ev.Key(), *ev.Args.Index)
	}
	if err := m.checkRecordedAttempt(ev, row); err != nil {
		return "", err
	}
	if ev.Args.Unrecorded && row.replacement == nil {
		return "", uncountedOutsideAGangSurge(ev, m, row)
	}
	if row.replacement != nil {
		target := row.target
		if target == nil {
			// The source can finish rebuilding before the failed extra row leaves.
			target = row.running
		}
		if !ev.Args.Unrecorded && m.podOn(row.index, target) != nil {
			return "", fmt.Errorf("replay: %s: a recreate took Instance %d of %s before its failed replacement was gone, and the engine never counts that surge; stage the give-up with unrecorded: true", ev.Key(), row.index, m.component)
		}
		detail := fmt.Sprintf("component=%s index=%d revision=%s replacement=%d", m.component, row.index, target, *row.replacement)
		if err := m.giveUpGangSurge(row.index, d.clock.Now()); err != nil {
			return "", fmt.Errorf("replay: %s: %w", ev.Key(), err)
		}
		return detail + m.recordFailure(m.row(*ev.Args.Index), target, ev.Args, d.clock.Now()), nil
	}
	if row.target == nil || row.target == row.running {
		return "", fmt.Errorf("replay: %s: Instance %d of %s has no surge toward a target revision; stage member.surgePodCreated for it first", ev.Key(), row.index, m.component)
	}
	replacement := m.podOn(row.index, row.target)
	if replacement == nil {
		return "", fmt.Errorf("replay: %s: Instance %d of %s has no pod on the target revision; stage member.surgePodCreated for it first", ev.Key(), row.index, m.component)
	}
	if err := d.checkFailedReplacement(ctx, m, row, replacement, ev); err != nil {
		return "", err
	}
	row.phase = v1beta1.OMENativeInstanceReady
	row.served = true
	detail := fmt.Sprintf("component=%s index=%d revision=%s", m.component, row.index, row.target)
	return detail + m.recordFailure(row, row.target, ev.Args, d.clock.Now()), nil
}

// giveUpGangSurge ends the gang surge of the Instance at index without its
// replacement gang serving, as the engine gives a failed gang surge up. The
// replacement's row and pods leave. The source reads Ready on the revision
// it runs, with no target and no operation, and Ready since now. So a gang
// whose surge failed ranks with the healthy gangs on its revision when the
// count drops. A source that a recreate took toward its target before the
// replacement was gone stays on that recreate, as the engine deletes the
// failed replacement row beside it.
func (m *member) giveUpGangSurge(index int32, now time.Time) error {
	source := m.row(index)
	replacement := *source.replacement
	built := m.row(replacement)
	if built == nil {
		return fmt.Errorf("replacement row %d of Instance %d of %s does not exist", replacement, index, m.component)
	}
	if total, ready := m.podsOn(replacement, built.target); m.meetsCount(total, ready) {
		return fmt.Errorf("the replacement gang of Instance %d of %s is Ready; a surge that served is not a failed one", index, m.component)
	}
	// A source that a recreate has taken keeps the attempt it is on: its own
	// pod on the target revision stands at its own index.
	if source.recreate == nil && source.target != nil && m.podOn(source.index, source.target) == nil {
		source.phase = v1beta1.OMENativeInstanceReady
		source.target = nil
		source.readySince = now
	}
	source.replacement = nil
	m.removePodsOf(replacement)
	kept := m.rows[:0]
	for _, r := range m.rows {
		if r.index != replacement {
			kept = append(kept, r)
		}
	}
	m.rows = kept
	return nil
}

// A hold records the attempts spent on one revision. Releasing it permits another start.
func applyHeld(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.Image != "" && (!m.workloadResize || ev.Variant != "released") {
		return "", fmt.Errorf("replay: image selects the revision to release during a workload resize")
	}
	switch ev.Variant {
	case "set":
		if m.target == nil || m.target == m.current {
			return "", fmt.Errorf("replay: %s: %s has no push in flight whose record could be Held", ev.Key(), m.component)
		}
		if ev.Args.Attempts <= 0 {
			return "", fmt.Errorf("replay: %s needs the failed attempts the record counts", ev.Key())
		}
		if m.retryPolicy != nil && (m.retryBlock.State != types.RetryBlockHeld || ev.Args.Attempts != m.retryBlock.AttemptsStarted) {
			return "", fmt.Errorf("replay: %s has spent %d attempts toward this revision", m.component, m.failedAttempts)
		}
		m.heldAttempts = ev.Args.Attempts
		return fmt.Sprintf("component=%s revision=%s attempts=%d", m.component, m.target, m.heldAttempts), nil
	case "released":
		if m.workloadResize {
			return m.releaseResizeRevision(ev.Args.Image)
		}
		if m.heldAttempts == 0 {
			return "", fmt.Errorf("replay: %s: %s has no Held record to release", ev.Key(), m.component)
		}
		m.heldAttempts = 0
		m.clearFailedAttempts()
		return fmt.Sprintf("component=%s revision=%s", m.component, m.target), nil
	}
	return "", fmt.Errorf("replay: %s: the variant is set or released", ev.Key())
}

func (m *member) row(index int32) *rowState {
	for i := range m.rows {
		if m.rows[i].index == index {
			return &m.rows[i]
		}
	}
	return nil
}

// Every target-revision pod turns Ready, or the one Instance's when the
// event names an index or runner. A walk can name the revision its pod
// runs when the target has moved during an outage.
func applyReadyOnTarget(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.Index != nil && m.row(*ev.Args.Index) == nil {
		return "", fmt.Errorf("replay: %s: no row %d", ev.Key(), *ev.Args.Index)
	}
	listedAfter, err := ParseDuration("member.readyOnTarget.listedAfter", ev.Args.ListedAfter)
	if err != nil {
		return "", err
	}
	version := m.target
	if ev.Args.Image != "" {
		if version, err = m.resolveVersion(ev.Args.Image); err != nil {
			return "", err
		}
	}
	var named *podState
	if m.workers == 0 && ev.Args.Runner == nil && ev.Args.Ordinal != nil {
		if named, err = m.podAtOrdinal(ev); err != nil {
			return "", err
		}
		if ev.Args.Image != "" && named.version != version {
			return "", fmt.Errorf("replay: member.readyOnTarget: %s has no matching pod on revision %q at ordinal %d", m.component, ev.Args.Image, named.ordinal)
		}
	}
	pods, err := m.podsForReady(ev, version)
	if err != nil {
		return "", err
	}
	now := d.clock.Now()
	if ev.Args.ContainersOnly && ev.Args.Runner != nil {
		if ev.Args.ListedAfter != "" {
			return "", fmt.Errorf("replay: %s: a container probe needs one runner and has no endpoint delay", ev.Key())
		}
		pods[0].reportGangProbe(now)
		if err := d.observeGangGates(ctx, m); err != nil {
			return "", err
		}
		return fmt.Sprintf("component=%s pods=1%s containersOnly=true", m.component, ev.gangStepDetail()), nil
	}
	if err := d.reportGroupedGangProbes(ctx, m, pods, ev, version); err != nil {
		return "", err
	}
	if err := m.checkServingGates(pods, ev, version); err != nil {
		return "", err
	}
	n := 0
	for i := range pods {
		p := &pods[i]
		if named != nil && p != named {
			continue
		}
		if named == nil && (p.version != version || (ev.Args.Index != nil && p.index != *ev.Args.Index)) {
			continue
		}
		n++
		if err := d.readyTargetPodState(ctx, m, p, ev, listedAfter, now); err != nil {
			return "", err
		}
	}
	if n == 0 {
		if ev.Args.Image != "" {
			return "", fmt.Errorf("replay: member.readyOnTarget: %s has no matching pod on revision %q", m.component, ev.Args.Image)
		}
		return "", fmt.Errorf("replay: member.readyOnTarget: %s has no pod on its target revision", m.component)
	}
	for i := range m.rows {
		if version == m.target && (named == nil || named.version == m.rows[i].target) && (ev.Args.Index == nil || m.rows[i].index == *ev.Args.Index) {
			m.rows[i].waiting = ""
		}
	}
	detail := fmt.Sprintf("component=%s pods=%d%s", m.component, n, ev.gangStepDetail())
	if ev.Args.Image != "" {
		detail += " revision=" + ev.Args.Image
	}
	if listedAfter > 0 {
		detail += " listedAfter=" + listedAfter.String()
	}
	return detail, nil
}

// applyOldPodsGone finishes the selected instances on their replacement pods.
// When the drain gate keeps a replacement after the target changes, the event's
// image names the revision that still serves. A gang keeps its replacement row.
func applyOldPodsGone(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	covers := func(index int32) bool { return ev.Args.Index == nil || *ev.Args.Index == index }
	if ev.Args.Index != nil && m.row(*ev.Args.Index) == nil {
		return "", fmt.Errorf("replay: %s: no row %d", ev.Key(), *ev.Args.Index)
	}
	onto := m.target
	move := false
	if ev.Args.Index != nil {
		if source := m.row(*ev.Args.Index); source != nil && source.move != nil && source.replacement != nil {
			onto = source.running
			move = true
		}
	}
	if ev.Args.Image != "" {
		if onto, err = m.resolveVersion(ev.Args.Image); err != nil {
			return "", err
		}
	}
	for _, row := range m.rows {
		if row.move == nil || row.replacement == nil || !covers(row.index) {
			continue
		}
		if err := d.checkMoveCopy(ctx, m, row); err != nil {
			return "", err
		}
	}
	for _, p := range m.pods {
		if covers(p.index) && p.version == onto && p.probe != nil {
			if err := d.checkProbePromotion(ctx, m, p); err != nil {
				return "", err
			}
		}
	}
	kept := m.pods[:0]
	removed := 0
	for _, p := range m.pods {
		if !covers(p.index) || (!move && p.version == onto) {
			kept = append(kept, p)
			continue
		}
		removed++
	}
	m.pods = kept
	ended := map[int32]bool{}
	for i := range m.rows {
		if !covers(m.rows[i].index) {
			continue
		}
		if err := m.finishReplacement(ev, &m.rows[i], onto, ended, d.clock.Now()); err != nil {
			return "", err
		}
	}
	if len(ended) > 0 {
		m.rows = slices.DeleteFunc(m.rows, func(r rowState) bool { return ended[r.index] })
	}
	detail := fmt.Sprintf("component=%s removed=%d", m.component, removed)
	if ev.Args.Index != nil {
		detail = fmt.Sprintf("component=%s instance=%d removed=%d", m.component, *ev.Args.Index, removed)
	}
	if onto != m.target {
		detail += " revision=" + onto.image
	}
	return detail, nil
}

func (m *member) finishReplacement(ev TimelineEvent, row *rowState, onto *memberVersion, ended map[int32]bool, now time.Time) error {
	promoted := row
	if row.replacement != nil && row.recreate == nil {
		promoted = m.row(*row.replacement)
		if promoted == nil {
			return fmt.Errorf("replay: %s: Instance %d of %s names a replacement row %d that does not exist", ev.Key(), row.index, m.component, *row.replacement)
		}
		ended[row.index] = true
	}
	if onto != m.target && m.podOn(promoted.index, onto) == nil {
		return fmt.Errorf("replay: %s: Instance %d of %s has no pod on %s; an Instance ends on a revision one of its pods runs", ev.Key(), promoted.index, m.component, onto)
	}
	if m.podOn(promoted.index, onto) == nil {
		return fmt.Errorf("replay: %s: Instance %d of %s has no pod on the target revision; stage member.surgePodCreated for it first", ev.Key(), promoted.index, m.component)
	}
	onTarget, readyOnTarget := m.podsOn(promoted.index, onto)
	if m.workers > 0 && !m.meetsCount(onTarget, readyOnTarget) {
		return fmt.Errorf("replay: %s: Instance %d of %s needs its leader and every worker Ready before promotion", ev.Key(), promoted.index, m.component)
	}
	if promoted.recreate != nil && (readyOnTarget < onTarget || m.podOn(promoted.index, onto).rebuilds != promoted.rebuilds) {
		return fmt.Errorf("replay: %s: the rebuilt pod of Instance %d has not served on %s", ev.Key(), promoted.index, onto)
	}
	if onto != m.target && readyOnTarget < onTarget {
		return fmt.Errorf("replay: %s: the pod of Instance %d of %s on %s is not Ready; the engine keeps a replacement the target moved past only while it serves", ev.Key(), promoted.index, m.component, onto)
	}
	if row.move != nil && (m.instancePods(row.index).total > 0 || !m.meetsCount(onTarget, readyOnTarget)) {
		return fmt.Errorf("replay: %s must see the source pods gone and every copy pod ready", ev.Key())
	}
	promoted.move = nil
	promoted.served = onTarget > 0 && readyOnTarget == onTarget
	promoted.running = onto
	promoted.target = nil
	promoted.phase = v1beta1.OMENativeInstanceReady
	promoted.readySince = now
	promoted.replaces = nil
	promoted.recreate = nil
	promoted.refill = nil
	m.promotedOn(onto)
	return nil
}

// applyPromote stands for the replica controller's promotion write: the
// next publication lands the promotion the rows have earned by the engine's
// rule (every Instance Ready on the update revision and no retry record
// naming it) instead of leaving it for the publication after, and the
// member's stable image moves to the target.
func applyPromote(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	m.current = m.target
	m.clearFailedAttempts()
	m.promoteStaged = true
	return fmt.Sprintf("component=%s revision=%s", m.component, m.target), nil
}

// applyWithdraw names the moment the replica controller empties its
// current revision. The publication empties it by the engine's rule, when
// the current revision names the update revision while an Instance is off
// it, and keeps the current revision otherwise; the member's stable image
// reads empty for the events that name it.
func applyWithdraw(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	m.current = nil
	return "component=" + string(m.component), nil
}

// A stopped kubelet leaves its last container report on the pod during a loss or deletion.
// A recreate keeps its drain and running revision until the replacement starts.
func applyCapacityLost(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.KubeletStopped && ev.Args.ContainersOnly {
		return "", fmt.Errorf("replay: %s: a stopped kubelet cannot report a change to a container probe", ev.Key())
	}
	if ev.Args.KubeletStopped && ev.Args.Gone {
		return "", fmt.Errorf("replay: %s: a stopped kubelet leaves its pod in the API, so kubeletStopped cannot be combined with gone", ev.Key())
	}
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	version := m.target
	if ev.Variant == "oldRevision" {
		version = m.current
	}
	if ev.Args.Image != "" {
		if version, err = m.resolveVersion(ev.Args.Image); err != nil {
			return "", err
		}
	}
	if ev.Args.AfterDeleteRequest {
		if err := d.requireGangDeleteRequests(ctx, m, version, ev); err != nil {
			return "", err
		}
	}
	if ev.Args.KubeletStopped {
		if err := d.checkKubeletAssignments(ctx, m, version, ev); err != nil {
			return "", err
		}
	}
	if observe := d.opts.ObservePodRevision; observe != nil {
		present := slices.ContainsFunc(m.pods, func(p podState) bool { return p.version == version })
		observe(present && version == m.current, present && version == m.target)
	}
	if ev.Args.ContainersOnly && (ev.Args.Runner == nil || ev.Args.Gone || ev.Args.GracePeriodSeconds != nil) {
		return "", fmt.Errorf("replay: %s: a container probe loss needs one surviving runner", ev.Key())
	}
	if ev.Args.GracePeriodSeconds != nil {
		return d.beginPodDeletion(ctx, m, version, ev)
	}
	if ev.Args.Index != nil && m.row(*ev.Args.Index) == nil {
		return "", fmt.Errorf("replay: %s: no row %d", ev.Key(), *ev.Args.Index)
	}
	if ev.Args.Runner != nil || ev.Args.Ordinal != nil {
		return d.loseGangPod(ctx, m, ev, version)
	}
	n, err := d.losePods(ctx, m, version, ev, d.clock.Now())
	if err != nil {
		return "", err
	}
	detail := fmt.Sprintf("component=%s revision=%s pods=%d", m.component, version, n)
	if ev.Args.Index != nil {
		if n == 0 {
			return "", fmt.Errorf("replay: %s: Instance %d of %s has no pod on that revision", ev.Key(), *ev.Args.Index, m.component)
		}
		detail = fmt.Sprintf("component=%s instance=%d revision=%s pods=%d", m.component, *ev.Args.Index, version, n)
	}
	if ev.Args.Gone {
		detail += " gone"
	}
	if ev.Args.KubeletStopped && n == 0 {
		return "", fmt.Errorf("replay: %s: %s has no pod on that revision whose kubelet could stop reporting", ev.Key(), m.component)
	}
	return detail, nil
}

// Both capacity loss and stable pod loss leave the running revision on the row.
// When the pod disappears, the row keeps the ordinal that identifies its name.
func (d *driver) losePods(ctx context.Context, m *member, version *memberVersion, ev TimelineEvent, now time.Time) (int, error) {
	args := ev.Args
	n := 0
	kept := m.pods[:0]
	for _, p := range m.pods {
		if p.version != version || (args.Index != nil && p.index != *args.Index) {
			kept = append(kept, p)
			continue
		}
		n++
		d.noteStablePodLoss(m, ev, p)
		if args.Gone {
			if err := d.dropStoredPod(ctx, d.podName(m.component, p)); err != nil {
				return n, err
			}
			if row := m.row(p.index); row != nil && row.running == version {
				row.repairOrdinal = p.ordinal
			}
			continue
		}
		p.loseReadiness(args.KubeletStopped, now)
		kept = append(kept, p)
	}
	m.pods = kept
	return n, nil
}

// Record the selected pod before another event can change the replica's current revision.
func (d *driver) noteStablePodLoss(m *member, ev TimelineEvent, p podState) {
	direct := ev.ID == "pod.stableGone"
	if d.opts.Observer == nil || (!direct && (ev.ID != "member.capacityLost" || ev.Variant != "oldRevision")) || p.version != m.current {
		return
	}
	if revision := m.revisions[p.version]; revision != nil {
		d.stablePodLosses = append(d.stablePodLosses, StablePodLoss{Component: m.component, Pod: d.podName(m.component, p), Revision: revision.Name, Direct: direct})
	}
}

// applyRowPhase writes one row's phase.
func applyRowPhase(phase v1beta1.OMENativeInstancePhase) eventApplier {
	return func(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
		m, err := requireMember(d, ev)
		if err != nil {
			return "", err
		}
		if ev.Args.Index == nil {
			return "", fmt.Errorf("replay: %s needs the row index", ev.Key())
		}
		row := m.row(*ev.Args.Index)
		if row == nil {
			return "", fmt.Errorf("replay: %s: no row %d", ev.Key(), *ev.Args.Index)
		}
		row.phase = phase
		if phase == v1beta1.OMENativeInstanceReady && row.running != nil {
			m.promotedOn(row.running)
		}
		return fmt.Sprintf("component=%s index=%d phase=%s", m.component, *ev.Args.Index, phase), nil
	}
}

// applyReplicaMissing deletes a member's InferenceReplica, as an operator
// or a garbage collector removing the object would. The member publishes
// nothing and syncs no pod until the projector has created the object
// again, which the next pass does.
func applyReplicaMissing(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	if err := d.cluster.staging(func() error { return d.cluster.cli.Delete(ctx, ir) }); err != nil {
		return "", fmt.Errorf("replay: remove replica %s: %w", ir.Name, err)
	}
	m.missing = true
	return fmt.Sprintf("component=%s replica=%s", m.component, ir.Name), nil
}

// applyDark takes every pod of a member out of rotation; the publication
// writes its settled rows Restarting from the pods, and no row reads Failed.
func applyDark(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	for i := range m.pods {
		m.pods[i].reportReadiness(false, d.clock.Now())
	}
	return "component=" + string(m.component), nil
}

// applyCapacityReached stages the step's canary capacity on a member: the
// Instances above the projected partition stand Ready on the target.
func applyCapacityReached(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	partition := int32(0)
	if ir.Spec.Pacing != nil && ir.Spec.Pacing.Partition != nil {
		partition = *ir.Spec.Pacing.Partition
	}
	staged := 0
	for i := range m.rows {
		if m.rows[i].index < partition {
			continue
		}
		stagedRow, err := d.setInstance(m, m.rows[i].index, m.target, d.clock.Now())
		if err != nil {
			return "", err
		}
		if stagedRow {
			staged++
		}
	}
	return fmt.Sprintf("component=%s partition=%d staged=%d revision=%s", m.component, partition, staged, m.target), nil
}

// setInstance stands an Instance Ready with every runner on the given revision.
func (d *driver) setInstance(m *member, index int32, version *memberVersion, now time.Time) (bool, error) {
	row := m.row(index)
	if row == nil || m.waitsForKubelet(row) || m.stoppedAnnotationRoll(version) {
		return false, nil
	}
	if err := d.checkGangSettlement(m, row, version); err != nil {
		return false, err
	}
	row.phase = v1beta1.OMENativeInstanceReady
	row.running = version
	row.target = nil
	row.readySince = now
	row.served = true
	row.recreate = nil
	row.repairOrdinal = 0

	row.refill = nil
	pods := m.readyPods(*row)
	m.removePodsOf(index)
	m.pods = append(m.pods, pods...)
	return true, nil
}

// A live pod keeps its requested image and last run. A replacement starts from its template.
func (m *member) readyPod(row rowState) podState {
	ready := podState{index: row.index, role: defaultRunner, version: row.running, rebuilds: row.rebuilds, ready: true, serving: true}
	p := m.podAt(row.index, 0)
	if p == nil || p.terminating || p.kubeletStopped || p.version != row.running || p.rebuilds != row.rebuilds {
		return ready
	}
	if p.specImage == "" && p.patchFrom == nil {
		ready.runner = p.runner
		return ready
	}
	ready = *p
	ready.ready, ready.serving = true, true
	return ready
}

func (m *member) readyPods(row rowState) []podState {
	if m.workers == 0 {
		return []podState{m.readyPod(row)}
	}
	pods := m.podSet(podState{index: row.index, version: row.running, rebuilds: row.rebuilds, ready: true, serving: true})
	for i, pod := range pods {
		j := m.gangPodIndex(row.index, pod.role, pod.ordinal)
		if j < 0 {
			continue
		}
		p := m.pods[j]
		if !p.terminating && !p.kubeletStopped && p.version == row.running && p.rebuilds == row.rebuilds {
			p.markGangReady()
			pods[i] = p
		}
	}
	return pods
}

// applyCapacityDropped takes one Instance's target pod out of readiness.
func applyCapacityDropped(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.Index == nil {
		return "", fmt.Errorf("replay: %s needs the index of the Instance that dips", ev.Key())
	}
	n := 0
	for i := range m.pods {
		if m.pods[i].index == *ev.Args.Index && m.pods[i].version == m.target {
			m.pods[i].reportReadiness(false, d.clock.Now())
			n++
		}
	}
	if n == 0 {
		return "", fmt.Errorf("replay: %s: Instance %d has no pod on the target revision", ev.Key(), *ev.Args.Index)
	}
	return fmt.Sprintf("component=%s index=%d", m.component, *ev.Args.Index), nil
}

// applyStablePodGone takes one Instance's pod on the current revision, the
// stable side of a canary split, out of readiness (a crash loop, a lost
// probe) or, with gone, removes it (a deletion the replica has yet to
// rebuild); the row keeps its revision either way.
func applyStablePodGone(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.Index == nil {
		return "", fmt.Errorf("replay: %s needs the index of the stable Instance", ev.Key())
	}
	n, err := d.losePods(ctx, m, m.current, ev, d.clock.Now())
	if err != nil {
		return "", err
	}
	if n == 0 {
		return "", fmt.Errorf("replay: %s: Instance %d has no pod on the current revision", ev.Key(), *ev.Args.Index)
	}
	detail := fmt.Sprintf("component=%s index=%d", m.component, *ev.Args.Index)
	if ev.Args.Gone {
		detail += " gone"
	}
	return detail, nil
}

func (m *member) podAtOrdinal(ev TimelineEvent) (*podState, error) {
	if m.workers > 0 {
		return nil, fmt.Errorf("replay: %s: selecting a pod by ordinal requires a single-pod Instance because gang runners share ordinals", ev.Key())
	}
	if ev.Args.Index == nil {
		return nil, fmt.Errorf("replay: %s needs an Instance index to select a pod by ordinal", ev.Key())
	}
	p := m.podAt(*ev.Args.Index, *ev.Args.Ordinal)
	if p == nil {
		return nil, fmt.Errorf("replay: %s: Instance %d of %s has no pod at ordinal %d", ev.Key(), *ev.Args.Index, m.component, *ev.Args.Ordinal)
	}
	return p, nil
}

// A restart can span two observations. The first records the exit and the
// kubelet's wait. The next run keeps that exit on the same pod.
func applyRunnerRestart(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if d.service.ContainerName != constants.MainContainerName {
		// The canary reads the exits of this one container. A walk that names
		// another runner would stage a crash the canary never sees.
		return "", fmt.Errorf("replay: %s: set initial.service.containerName to %s, the runner whose exits the canary reads", ev.Key(), constants.MainContainerName)
	}
	if ev.Args.Index == nil {
		return "", fmt.Errorf("replay: %s needs the index of the Instance whose runner exited", ev.Key())
	}
	row := m.row(*ev.Args.Index)
	if row == nil {
		return "", fmt.Errorf("replay: %s: no row %d", ev.Key(), *ev.Args.Index)
	}
	pod, err := m.crashingPod(row.index, ev)
	if err != nil {
		return "", err
	}
	if pod == nil {
		return "", fmt.Errorf("replay: %s: Instance %d of %s has no pod on the target revision", ev.Key(), row.index, m.component)
	}
	if pod.kubeletStopped {
		return "", fmt.Errorf("replay: %s: the kubelet for Instance %d is stopped and cannot report a runner restart", ev.Key(), row.index)
	}
	now := d.clock.Now()
	detail := fmt.Sprintf("component=%s index=%d revision=%s", m.component, row.index, pod.version)
	code, err := runner.ResolveExitCode(ev.Args.Reason, ev.Args.ExitCode)
	if err != nil {
		return "", fmt.Errorf("replay: %s: %w", ev.Key(), err)
	}
	if ev.ID == "pod.canaryCrashed" {
		if ev.Args.Reason == runner.StartError {
			return "", fmt.Errorf("replay: %s: a failed start has no running process to exit", ev.Key())
		}
		if pod.runner.State.Waiting != nil {
			return "", fmt.Errorf("replay: %s: the runner is waiting and has no running process to exit", ev.Key())
		}
		if pod.runner.RestartCount == 0 || pod.runner.State.Running == nil {
			return "", fmt.Errorf("replay: %s: stage pod.canaryRestarted when the next run starts so its exit has a start time", ev.Key())
		}
		if row.running != pod.version || !row.served || row.readySince.IsZero() || !pod.runner.State.Running.StartedAt.After(row.readySince) {
			return "", fmt.Errorf("replay: %s: the Instance must serve this revision before the run that crashes starts", ev.Key())
		}
		if !now.After(pod.runner.State.Running.StartedAt.Time) {
			return "", fmt.Errorf("replay: %s: advance the clock between the runner's start and its exit", ev.Key())
		}
		if observe := d.opts.ObservePodRevision; observe != nil {
			observe(pod.version == m.current, pod.version == m.target)
		}
		pod.waitForRestart(now, constants.StateReasonCrashLoopBackOff, ev.Args.Reason, ev.Args.ExitMessage, code)
		return detail, nil
	}
	if ev.Args.Waiting != "" && ev.Args.Ready != nil && *ev.Args.Ready {
		return "", fmt.Errorf("replay: %s: a runner cannot be Ready while waiting", ev.Key())
	}
	ready := ev.Args.Waiting == "" && (ev.Args.Ready == nil || *ev.Args.Ready)
	if pod.runner.State.Running == nil && ev.Args.Reason != runner.StartError && (ev.Args.Reason != "" || pod.runner.LastTerminationState.Terminated == nil) {
		return "", fmt.Errorf("replay: %s: the runner has no running process to exit", ev.Key())
	}
	if ready && !pod.serving {
		return "", fmt.Errorf("replay: %s: the pod's serving gate is closed. Use ready: false until the gate opens", ev.Key())
	}
	pod.waitForRestart(now, ev.Args.Waiting, ev.Args.Reason, ev.Args.ExitMessage, code)
	if ev.Args.Waiting != "" {
		return detail + " waiting=" + ev.Args.Waiting, nil
	}
	pod.startRunner(now)
	pod.ready = ready
	return detail, nil
}

func (m *member) crashingPod(index int32, ev TimelineEvent) (*podState, error) {
	if ev.Args.Runner != nil {
		role, ordinal := *ev.Args.Runner, ptr.Deref(ev.Args.Ordinal, 0)
		if err := m.checkGangPod(role, ordinal); err != nil {
			return nil, err
		}
		i := m.gangPodIndex(index, role, ordinal)
		if i < 0 {
			return nil, fmt.Errorf("%s: Instance %d has no %s at ordinal %d", ev.ID, index, role, ordinal)
		}
		return &m.pods[i], nil
	}
	if ev.Args.Ordinal != nil {
		return m.podAtOrdinal(ev)
	}
	if m.workers == 0 {
		return m.podOn(index, m.target), nil
	}
	if leader := m.leaderAt(index); leader != nil && leader.version == m.target {
		return leader, nil
	}
	return nil, nil
}

// FailedPhaseWithoutReason selects a canary status with a Failed phase and an empty failure reason.
const FailedPhaseWithoutReason = "failedPhaseNoMarker"

// applyRecordLegacy writes a member's canary status the way an external
// status writer would, in the shape the variant names, so the next pass
// reads it back from the store. Only the Failed phase with an empty failure
// reason is staged: the primary's phase reads Failed while its record names
// no reason for it.
func applyRecordLegacy(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Variant != FailedPhaseWithoutReason {
		return "", fmt.Errorf("replay: %s: only the %s variant is staged", ev.Key(), FailedPhaseWithoutReason)
	}
	isvc, err := d.liveService(ctx)
	if err != nil {
		return "", err
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, m.component)
	if cs == nil {
		return "", fmt.Errorf("replay: %s: %s carries no canary record to write over", ev.Key(), m.component)
	}
	cs.Failed = nil
	entry := isvc.Status.Components[m.component]
	entry.RolloutPhase = v1beta1.RolloutPhaseFailed
	isvc.Status.Components[m.component] = entry
	if err := d.cluster.staging(func() error { return d.cluster.cli.Status().Update(ctx, isvc) }); err != nil {
		return "", fmt.Errorf("replay: write the %s status: %w", m.component, err)
	}
	return fmt.Sprintf("component=%s phase=%s failed=nil", m.component, v1beta1.RolloutPhaseFailed), nil
}

// applyRejectedGone returns a unit's members to their current revision:
// every pod of a rejected revision leaves and the rows stand on the
// current revision again. The unit variant names the whole unit; a
// component names one member.
func applyRejectedGone(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	members := d.components()
	if ev.Args.Component != "" {
		m, err := d.member(ev.Args.Component)
		if err != nil {
			return "", err
		}
		members = []v1beta1.ComponentType{m.component}
	}
	removed := 0
	for _, c := range members {
		m := d.members[c]
		if m.current == nil {
			continue
		}
		for i := range m.rows {
			if kept, lost := m.keepStoppedStablePods(m.rows[i].index); kept {
				if lost {
					removed++
				}
				continue
			}
			offRevision := m.rows[i].running != m.current || m.rows[i].target != nil
			stagedRow, err := d.setInstance(m, m.rows[i].index, m.current, d.clock.Now())
			if err != nil {
				return "", err
			}
			if stagedRow && offRevision {
				removed++
			}
		}
	}
	return fmt.Sprintf("instances=%d", removed), nil
}

// Removing the rejected pods leaves every stopped pod on the stable revision without a fresh report.
func (m *member) keepStoppedStablePods(index int32) (kept, removed bool) {
	kept = slices.ContainsFunc(m.pods, func(p podState) bool {
		return p.index == index && p.version == m.current && p.kubeletStopped
	})
	if !kept {
		return false, false
	}
	before := len(m.pods)
	m.pods = slices.DeleteFunc(m.pods, func(p podState) bool { return p.index == index && p.version != m.current })
	return true, len(m.pods) != before
}

// applyLastStableRolled rolls every remaining Instance of a member onto its
// target revision.
func applyLastStableRolled(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Variant == "short" {
		// A recreate deletes the released Instance's old pod before its
		// replacement exists: the row waits on the target with no pod while
		// every other Instance already stands on the target.
		recreating := 0
		for i := range m.rows {
			row := &m.rows[i]
			if row.running == m.target || m.waitsForKubelet(row) {
				continue
			}
			kept := m.pods[:0]
			for _, p := range m.pods {
				if p.index != row.index {
					kept = append(kept, p)
				}
			}
			m.pods = kept
			row.phase = v1beta1.OMENativeInstanceUpdating
			row.target = m.target
			recreating++
		}
		return fmt.Sprintf("component=%s revision=%s recreating=%d", m.component, m.target, recreating), nil
	}
	for i := range m.rows {
		if _, err := d.setInstance(m, m.rows[i].index, m.target, d.clock.Now()); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("component=%s revision=%s", m.component, m.target), nil
}

// applyCollected takes a member's revision away from the dispatch: the
// sweep garbage-collects a revision nothing names (cr.collected), or the
// replica loses control of a revision it still names (stable.crMissing),
// which is the other way the dispatch finds no retained revision it
// controls.
func applyCollected(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	name, err := requireImage(ev)
	if err != nil {
		return "", err
	}
	version, err := m.resolveVersion(name)
	if err != nil {
		return "", err
	}
	cr, ok := m.revisions[version]
	if !ok {
		return "", fmt.Errorf("replay: %s: %s never minted a revision for %s", ev.Key(), m.component, version)
	}
	if ev.ID == "stable.crMissing" {
		return d.disownRevision(ctx, m, version, cr)
	}
	if m.current == version || m.target == version {
		return "", fmt.Errorf("replay: %s: the replica's revision pair still names %s; the sweep keeps a named revision", ev.Key(), version)
	}
	for _, row := range m.rows {
		if row.running == version || row.target == version {
			return "", fmt.Errorf("replay: %s: a row of %s still names %s; the sweep keeps a named revision", ev.Key(), m.component, version)
		}
	}
	if err := d.cluster.staging(func() error { return d.cluster.cli.Delete(ctx, cr) }); err != nil && !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("replay: collect revision %s: %w", cr.Name, err)
	}
	delete(m.revisions, version)
	if d.collected[m.component] == nil {
		d.collected[m.component] = map[*memberVersion]bool{}
	}
	d.collected[m.component][version] = true
	return fmt.Sprintf("component=%s revision=%s collected", m.component, cr.Name), nil
}

// disownRevision rewrites a ControllerRevision's controller reference to
// another object and drops the service's ownership, so the revision is
// outside the Component's history: neither the replica controls it nor the
// service owns it.
func (d *driver) disownRevision(ctx context.Context, m *member, version *memberVersion, cr *appsv1.ControllerRevision) (string, error) {
	live := &appsv1.ControllerRevision{}
	if err := d.cluster.cli.Get(ctx, client.ObjectKeyFromObject(cr), live); err != nil {
		return "", fmt.Errorf("replay: read revision %s: %w", cr.Name, err)
	}
	owners := live.OwnerReferences[:0]
	for _, ref := range live.OwnerReferences {
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		ref.Name += "-previous"
		ref.UID += "-previous"
		owners = append(owners, ref)
	}
	live.OwnerReferences = owners
	if err := d.cluster.staging(func() error { return d.cluster.cli.Update(ctx, live) }); err != nil {
		return "", fmt.Errorf("replay: disown revision %s: %w", cr.Name, err)
	}
	m.revisions[version] = live
	return fmt.Sprintf("component=%s revision=%s controlled-by-another-object", m.component, cr.Name), nil
}

// applyRepin writes the repin annotation: the value the scenario names, or
// "now".
func applyRepin(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	value := ev.Args.Value
	if value == "" {
		value = "now"
	}
	return "value=" + value, d.setAnnotation(ctx, constants.RolloutRepinAnnotation, value)
}

// applyAnnotation writes one fixed annotation value, or removes the key.
func applyAnnotation(key, value string) eventApplier {
	return func(ctx context.Context, d *driver, _ TimelineEvent) (string, error) {
		detail := key + "=" + value
		if value == "" {
			detail = key + "=removed"
		}
		return detail, d.setAnnotation(ctx, key, value)
	}
}

// applyPromoteVerb writes a verb that names a revision hash: the hash of
// the image the scenario names, minted for the member it names.
func applyPromoteVerb(key string) eventApplier {
	return func(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
		m, err := requireMember(d, ev)
		if err != nil {
			return "", err
		}
		version := m.target
		if ev.Args.Image != "" {
			version, err = m.resolveVersion(ev.Args.Image)
			if err != nil {
				return "", err
			}
		}
		hash, err := d.revisionHash(ctx, m, version)
		if err != nil {
			return "", err
		}
		return key + "=" + hash, d.setAnnotation(ctx, key, hash)
	}
}

// applyPlanEdit replaces spec.rollout.groups.
func applyPlanEdit(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	d.service.Groups = append([]v1beta1.RolloutGroup(nil), ev.Args.Groups...)
	generation, err := d.writeSpec(ctx)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("groups=%d generation=%d", len(d.service.Groups), generation), nil
}

// applyModeSwitch moves a Component out of the OMENative mode and, as
// admission requires of a member that is not OMENative, replaces
// spec.rollout.groups with groups that do not name it, in one write. From
// this tick the pass resolves the Component to RawDeployment: no replica
// is projected or published for it, and the cleanup stage removes what
// OMENative had projected and clears its OMENative status.
func applyModeSwitch(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if d.departed[m.component] {
		return "", fmt.Errorf("replay: %s: %s has already left the OMENative mode", ev.Key(), m.component)
	}
	groups := d.service.Groups
	if ev.Args.Groups != nil {
		groups = append([]v1beta1.RolloutGroup(nil), ev.Args.Groups...)
	}
	for gi := range groups {
		for _, c := range groups[gi].Components {
			if c == m.component {
				return "", fmt.Errorf("replay: %s: groups[%d] still names %s; admission refuses a group member that is not OMENative, so the switch must take it out of every group", ev.Key(), gi, m.component)
			}
		}
	}
	d.departed[m.component] = true
	d.service.Groups = groups
	generation, err := d.writeSpec(ctx)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("component=%s mode=%s groups=%d generation=%d", m.component, constants.RawDeployment, len(groups), generation), nil
}

// applyPolicyRemoved deletes a referenced RolloutPolicy.
func applyPolicyRemoved(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.Name == "" {
		return "", fmt.Errorf("replay: %s needs the policy name", ev.Key())
	}
	policy := &v1beta1.RolloutPolicy{}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: ev.Args.Name}
	if err := d.cluster.cli.Get(ctx, key, policy); err != nil {
		return "", fmt.Errorf("replay: %s: %w", ev.Key(), err)
	}
	d.removedPolicies[ev.Args.Name] = policy.DeepCopy()
	if err := d.cluster.staging(func() error { return d.cluster.cli.Delete(ctx, policy) }); err != nil {
		return "", fmt.Errorf("replay: remove policy %s: %w", ev.Args.Name, err)
	}
	return "policy=" + ev.Args.Name, nil
}

// applyPolicyResolved creates a RolloutPolicy again with the body it had
// when plan.unresolved or policy.unresolved removed it, as an operator
// restoring a deleted policy would.
func applyPolicyResolved(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.Name == "" {
		return "", fmt.Errorf("replay: %s needs the policy name", ev.Key())
	}
	removed, ok := d.removedPolicies[ev.Args.Name]
	if !ok {
		return "", fmt.Errorf("replay: %s: no earlier event removed policy %s", ev.Key(), ev.Args.Name)
	}
	policy := &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: removed.Namespace, Name: removed.Name},
		Spec:       *removed.Spec.DeepCopy(),
	}
	if err := d.cluster.staging(func() error { return d.cluster.cli.Create(ctx, policy) }); err != nil {
		return "", fmt.Errorf("replay: restore policy %s: %w", ev.Args.Name, err)
	}
	delete(d.removedPolicies, ev.Args.Name)
	return "policy=" + ev.Args.Name, nil
}

// applyReplicas rewrites a Component's desired replica count, and the
// member answers the new count as the replica controller does (resize).
func applyReplicas(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.To == nil || *ev.Args.To <= 0 {
		return "", fmt.Errorf("replay: %s needs a positive to", ev.Key())
	}
	to := *ev.Args.To
	cs := d.service.Components[string(m.component)]
	cs.Replicas = to
	d.service.Components[string(m.component)] = cs
	if !cs.ExternalScaler && m.observedScale == nil {
		if err := d.resizeForService(ctx, m, to); err != nil {
			return "", err
		}
	}
	generation, err := d.writeSpec(ctx)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("component=%s to=%d generation=%d", m.component, to, generation), nil
}

func applyReplicaScale(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.To == nil {
		return "", fmt.Errorf("replay: %s needs the new replica count", ev.Key())
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	before := ir.Spec.Replicas
	if err := d.cluster.cli.SubResource("scale").Patch(ctx, ir, fakeclient.ReplicaScale(*ev.Args.To)); err != nil {
		return "", fmt.Errorf("replay: %s: write %s/scale: %w", ev.Key(), ir.Name, err)
	}
	if m.pendingScaleDown != nil && *m.pendingScaleDown != *ir.Spec.Replicas {
		m.pendingScaleDown = nil
	}
	if m.observedScale == nil {
		m.observedScale = before
	}
	return fmt.Sprintf("component=%s to=%d generation=%d", m.component, *ir.Spec.Replicas, ir.Generation), nil
}

// applyPartition sets or clears a Component's user partition.
func applyPartition(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	cs := d.service.Components[string(m.component)]
	detail := "cleared"
	if ev.Variant == "cleared" {
		cs.Partition = nil
	} else {
		if ev.Args.To == nil {
			return "", fmt.Errorf("replay: %s needs to", ev.Key())
		}
		to := *ev.Args.To
		cs.Partition = &to
		detail = fmt.Sprintf("to=%d", to)
	}
	d.service.Components[string(m.component)] = cs
	generation, err := d.writeSpec(ctx)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("component=%s %s generation=%d", m.component, detail, generation), nil
}

// applyStaleRead stages one pass whose cached reads serve the store as the
// previous pass found it, while its live reads stay current. The variant
// is a claim about what the stale copy misses, checked once the tick's
// publications have landed. A copy that misses a repin lags the status
// alone: the verb's removal is a metadata write of its own, which the cache
// delivers apart from the status flush.
func applyStaleRead(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if d.cluster.stale == nil {
		return "", fmt.Errorf("replay: %s: no cache snapshot to serve; a stale read needs a previous tick", ev.Key())
	}
	d.cluster.stalePass = true
	d.staleClaim = ev.Key()
	detail := fmt.Sprintf("cache=before-pass-%d", d.cluster.staleTick)
	if ev.Key() == "ctrl.staleRead[missesRepin]" {
		if err := d.overlayLiveMetadata(ctx); err != nil {
			return "", err
		}
		detail += " metadata=live"
	}
	return detail, nil
}

// overlayLiveMetadata gives the stale copy of the service the live
// object's annotations while its status stays as the previous pass found
// it.
func (d *driver) overlayLiveMetadata(ctx context.Context) error {
	live, err := d.liveService(ctx)
	if err != nil {
		return err
	}
	stale := &v1beta1.InferenceService{}
	if err := d.cluster.stale.Get(ctx, d.isvcKey(), stale); err != nil {
		return fmt.Errorf("replay: read the stale copy: %w", err)
	}
	stale.Annotations = copyMap(live.Annotations)
	writer, ok := d.cluster.stale.(client.Client)
	if !ok {
		return fmt.Errorf("replay: the stale view is not writable")
	}
	if err := writer.Update(ctx, stale); err != nil {
		return fmt.Errorf("replay: overlay the live metadata on the stale copy: %w", err)
	}
	return nil
}

// checkStaleClaim verifies the staged stale-read variant against the live
// object and the snapshot: a claim the cluster does not bear out fails
// the run rather than recording a lag that misses nothing.
func (d *driver) checkStaleClaim(ctx context.Context) error {
	claim := d.staleClaim
	d.staleClaim = ""
	if claim == "" {
		return nil
	}
	live, err := d.liveService(ctx)
	if err != nil {
		return err
	}
	stale := &v1beta1.InferenceService{}
	if err := d.cluster.stale.Get(ctx, d.isvcKey(), stale); err != nil {
		return fmt.Errorf("replay: read the stale copy: %w", err)
	}
	lr, sr := live.Status.Rollout, stale.Status.Rollout
	activeID := func(rs *v1beta1.RolloutStatus) string {
		if rs == nil || rs.ActiveRun == nil {
			return ""
		}
		return rs.ActiveRun.RunID
	}
	pinnedAt := func(rs *v1beta1.RolloutStatus) time.Time {
		if rs == nil || rs.ActiveRun == nil {
			return time.Time{}
		}
		return rs.ActiveRun.PinnedAt.Time
	}
	holds := true
	switch claim {
	case "ctrl.staleRead[missesOpen]":
		holds = activeID(lr) != "" && activeID(sr) != activeID(lr)
	case "ctrl.staleRead[missesClose]":
		holds = activeID(sr) != "" && activeID(sr) != activeID(lr) && lr != nil && lr.LastRun != nil
	case "ctrl.staleRead[missesRepin]":
		holds = activeID(lr) != "" && activeID(sr) == activeID(lr) && pinnedAt(lr).After(pinnedAt(sr))
	case "ctrl.staleRead[anchorMissing]":
		holds = anyGroup(live, func(g v1beta1.RolloutCoordinationGroupStatus) bool { return anchorOf(&g) != "nil" }) &&
			!anyGroup(stale, func(g v1beta1.RolloutCoordinationGroupStatus) bool { return anchorOf(&g) != "nil" })
	case "ctrl.staleRead[phaseRegressed]":
		holds = groupPhasesDiffer(live, stale)
	case "pass.staleRecord":
		holds = !canaryRecordsEqual(live, stale)
	case "read.staleCopy[canaryOwned]", "read.staleCopy[coordinationOwned]":
		holds = !revisionFieldsEqual(live, stale)
	case "read.staleCopy[coordinationOwnedEmpty]":
		holds = anyRevisionRecord(live) && !anyRevisionRecord(stale)
	}
	if !holds {
		return fmt.Errorf("replay: %s: the stale copy does not miss what the variant claims", claim)
	}
	return nil
}

func anyGroup(isvc *v1beta1.InferenceService, pred func(v1beta1.RolloutCoordinationGroupStatus) bool) bool {
	if isvc.Status.RolloutCoordination == nil {
		return false
	}
	for _, g := range isvc.Status.RolloutCoordination.Groups {
		if pred(g) {
			return true
		}
	}
	return false
}

func groupPhasesDiffer(live, stale *v1beta1.InferenceService) bool {
	before := groupsByName(stale.Status.RolloutCoordination)
	for name, g := range groupsByName(live.Status.RolloutCoordination) {
		if before[name].Phase != g.Phase || before[name].CompositePhase != g.CompositePhase {
			return true
		}
	}
	return false
}

func canaryRecordsEqual(live, stale *v1beta1.InferenceService) bool {
	for c, cs := range live.Status.Components {
		if cs.Canary == nil {
			continue
		}
		other := stale.Status.Components[c].Canary
		if other == nil || !sameRecord(other, cs.Canary) {
			return false
		}
	}
	return true
}

func sameRecord(a, b *v1beta1.CanaryStatus) bool {
	return a.TargetID == b.TargetID && a.CanaryRevisionHash == b.CanaryRevisionHash && a.StableRevisionHash == b.StableRevisionHash &&
		a.CurrentStep == b.CurrentStep && a.ObservedTrafficWeight == b.ObservedTrafficWeight && a.PromotedThrough == b.PromotedThrough &&
		a.PreStepHold == b.PreStepHold && a.RolledBackRevisionHash == b.RolledBackRevisionHash && (a.Failed == nil) == (b.Failed == nil)
}

// anyRevisionRecord reports whether any Component of the service carries one
// of the three rolled-out revision fields.
func anyRevisionRecord(isvc *v1beta1.InferenceService) bool {
	for _, cs := range isvc.Status.Components {
		if cs.LatestReadyRevision != "" || cs.LatestRolledoutRevision != "" || cs.PreviousRolledoutRevision != "" {
			return true
		}
	}
	return false
}

func revisionFieldsEqual(live, stale *v1beta1.InferenceService) bool {
	for c, cs := range live.Status.Components {
		other := stale.Status.Components[c]
		if cs.LatestReadyRevision != other.LatestReadyRevision || cs.LatestRolledoutRevision != other.LatestRolledoutRevision ||
			cs.PreviousRolledoutRevision != other.PreviousRolledoutRevision {
			return false
		}
	}
	return true
}

// applyRunLost drops the pinned run from the live status: the status
// loss a dropped flush, or a status written without the run fields, leaves.
func applyRunLost(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	live, err := d.liveService(ctx)
	if err != nil {
		return "", err
	}
	if live.Status.Rollout == nil || live.Status.Rollout.ActiveRun == nil {
		return "", fmt.Errorf("replay: %s: no run is pinned", ev.Key())
	}
	id := live.Status.Rollout.ActiveRun.RunID
	live.Status.Rollout.ActiveRun = nil
	if err := d.cluster.staging(func() error { return d.cluster.cli.Status().Update(ctx, live) }); err != nil {
		return "", fmt.Errorf("replay: drop the pinned run: %w", err)
	}
	return "run=" + id, nil
}

// applyFlushFailed arms a non-conflict failure on the next status writes.
func applyFlushFailed(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	count := ev.Args.Count
	if count == 0 {
		count = 1
	}
	d.cluster.flushFailures = count
	return fmt.Sprintf("count=%d", count), nil
}

// applyConflict arms a 409 on the write-th status write of the next pass.
func applyConflict(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.Write < 1 {
		return "", fmt.Errorf("replay: api.conflict needs write, the ordinal of the status write of the pass it answers")
	}
	count := ev.Args.Count
	if count == 0 {
		count = 1
	}
	d.cluster.armConflict(ev.Args.Write, count)
	return fmt.Sprintf("write=%d count=%d", ev.Args.Write, count), nil
}

// applyServiceWriteFailed arms a refusal on the next per-revision Service
// writes: an ordinary error, or a create the apiserver refuses because the
// namespace is terminating.
func applyServiceWriteFailed(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	count := ev.Args.Count
	if count == 0 {
		count = 1
	}
	var err error
	switch ev.Variant {
	case "namespaceTerminating":
		status := apierrors.NewForbidden(schema.GroupResource{Resource: "services"}, d.opts.ServiceName,
			errors.New("unable to create new content in namespace because it is being terminated"))
		status.ErrStatus.Details.Causes = append(status.ErrStatus.Details.Causes, metav1.StatusCause{
			Type:    corev1.NamespaceTerminatingCause,
			Message: "namespace is being terminated",
			Field:   "metadata.namespace",
		})
		err = status
	case "ensure":
		err = apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
	default:
		return "", fmt.Errorf("replay: api.serviceWriteFailed needs a variant: ensure or namespaceTerminating")
	}
	d.cluster.armRejection("create", "services", count, err, ev.Key())
	return fmt.Sprintf("verb=create resource=services count=%d", count), nil
}

// applySoakTimer moves the clock onto the earliest Sequential soak
// deadline: the previous member's recorded finish plus the group's soak,
// plus the slack.
func applySoakTimer(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	slack, err := requireSlack(ev)
	if err != nil {
		return "", err
	}
	live, err := d.liveService(ctx)
	if err != nil {
		return "", err
	}
	var deadline time.Time
	for _, g := range groupsByName(live.Status.RolloutCoordination) {
		soak := d.soakOf(g.Name)
		if soak <= 0 || g.PreviousComponent == "" {
			continue
		}
		// The engine measures the wait from the finish the group's entry
		// records for the previous member and, while it records none, from
		// that member's Ready transition, the instant its replica recorded
		// the roll done.
		var finished time.Time
		if g.MemberFinished != nil && g.MemberFinished.Component == g.PreviousComponent {
			finished = g.MemberFinished.At.Time
		} else {
			ir, err := d.replica(ctx, g.PreviousComponent)
			if err != nil {
				return "", err
			}
			finished = readyTransitionOf(ir)
		}
		if finished.IsZero() {
			continue
		}
		at := finished.Add(soak)
		if deadline.IsZero() || at.Before(deadline) {
			deadline = at
		}
	}
	return d.moveOnto("timer.soak", deadline, slack)
}

// readyTransitionOf is when a replica's Ready condition last turned True,
// zero while it is not True.
func readyTransitionOf(ir *v1beta1.InferenceReplica) time.Time {
	if ir == nil {
		return time.Time{}
	}
	for _, cond := range ir.Status.Conditions {
		if cond.Type == "Ready" && cond.Status == metav1.ConditionTrue {
			return cond.LastTransitionTime.Time
		}
	}
	return time.Time{}
}

// soakOf is the soak the resolved group named by a status group carries:
// the largest soak declared on any group but the last.
func (d *driver) soakOf(string) time.Duration {
	var soak time.Duration
	for i, g := range d.service.Groups {
		if i == len(d.service.Groups)-1 || g.Soak == nil {
			continue
		}
		if g.Soak.Duration > soak {
			soak = g.Soak.Duration
		}
	}
	return soak
}

// applyReadyTimeoutTimer moves the clock onto the earliest capacity-wait
// deadline of a canary unit, plus the slack.
func applyReadyTimeoutTimer(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	slack, err := requireSlack(ev)
	if err != nil {
		return "", err
	}
	_, _, timeout, err := d.cadences()
	if err != nil {
		return "", err
	}
	live, err := d.liveService(ctx)
	if err != nil {
		return "", err
	}
	var deadline time.Time
	for _, group := range rollout.CanaryGroups(live, d.tickPolicies) {
		cs := rollout.CanaryStatusFor(&live.Status, rollout.PrimaryOf(group))
		start := cs.CapacityTimeoutStart()
		if start == nil {
			continue
		}
		window := canary.ReadyTimeout(live, group.Canary, timeout)
		if window <= 0 {
			continue
		}
		at := start.Add(window)
		if deadline.IsZero() || at.Before(deadline) {
			deadline = at
		}
	}
	return d.moveOnto("timer.readyTimeout", deadline, slack)
}

func requireSlack(ev TimelineEvent) (time.Duration, error) {
	if ev.Args.Slack == "" {
		return 0, fmt.Errorf("replay: %s needs slack: how far past the deadline the observation lands", ev.Key())
	}
	return ParseDuration(ev.Key()+".slack", ev.Args.Slack)
}

// moveOnto moves the clock onto a deadline plus slack; a deadline already
// behind the clock moves nothing, and no deadline fails the run.
func (d *driver) moveOnto(field string, deadline time.Time, slack time.Duration) (string, error) {
	if deadline.IsZero() {
		return "", fmt.Errorf("replay: %s: nothing to resolve; no deadline is running", field)
	}
	target := deadline.Add(slack)
	if !target.After(d.clock.Now()) {
		return "deadline=" + d.norm.at(deadline) + " already-elapsed", nil
	}
	d.clock.SetTime(target)
	return "deadline=" + d.norm.at(deadline) + " now=" + d.norm.at(target), nil
}
