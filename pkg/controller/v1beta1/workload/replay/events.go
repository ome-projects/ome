package replay

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	nodeutil "k8s.io/component-helpers/node/util"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/podimage"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/runner"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// eventApplier turns one timeline event into the cluster or spec change
// the table says it is, and returns the detail the trace records.
type eventApplier func(ctx context.Context, d *driver, ev TimelineEvent) (string, error)

// eventAppliers is the set of table events the driver can stage. An event
// the table declares but this map does not carry fails to load, so a
// scenario can never silently skip an observation.
var eventAppliers map[string]eventApplier

func init() {
	eventAppliers = map[string]eventApplier{
		podimage.Event:             applyPodImage,
		imageRestarted:             applyImageRestarted,
		"pod.scheduled":            applyPodScheduled,
		"pod.containersReady":      applyContainersReady,
		"pod.containersNotReady":   applyContainersNotReady,
		"pod.ready":                applyPodReady,
		"pod.servingOn":            applyServing(corev1.ConditionTrue),
		"pod.servingOff":           applyServing(corev1.ConditionFalse),
		"pod.terminating":          applyPodTerminating,
		"pod.stuckTerminating":     applyStuckTerminating,
		"pod.deleted":              applyPodDeleted,
		"pod.uidRotated":           applyUIDRotated,
		"pod.phaseTerminal":        applyPhaseTerminal,
		"pod.admissionRejected":    applyAdmissionRejected,
		podRefusalStatus:           applyRefusalStatus,
		"pod.evicted":              applyEvicted,
		"pod.nodeLost":             applyNodeLost,
		NodeRecovered:              applyNodeRecovered,
		nodeUncordoned:             applyNodeUncordoned,
		"pod.nodeCordoned":         applyNodeCordoned,
		"pod.waiting":              applyPodWaiting,
		"pod.unschedulable":        applyUnschedulable,
		"pod.schedulingGated":      applySchedulingGated,
		"pod.admitted":             applyAdmitted,
		"pod.containerRestart":     applyContainerRestart,
		"pod.causeRemoved":         applyCauseRemoved,
		"pod.runningNotReady":      applyRunningNotReady,
		"endpoint.rotationIn":      applyRotation(true),
		"endpoint.rotationOut":     applyRotation(false),
		"api.quotaDenied":          applyRejection(quotaDenied, "create"),
		"api.invalid":              applyRejection(invalidPodSpec, "create"),
		"api.notFound":             applyRejection(notFound, "delete"),
		"api.alreadyExists":        applyRejection(alreadyExists, "create"),
		"api.throttled":            applyThrottled,
		"api.namespaceTerminating": applyRejection(namespaceTerminating, "create"),
		"api.conflict":             applyConflict,
		"api.admissionUnavailable": applyAdmissionUnavailable,
		"api.admissionRestored":    applyAdmissionRestored,
		"spec.revision":            applySpecRevision,
		PairingProtocolEdit:        applyPairingProtocol,
		"spec.annotationOnly":      applyAnnotationOnly,
		"spec.strategy":            applySpecStrategy,
		"spec.replicasUp":          applyReplicas,
		"spec.replicasDown":        applyReplicas,
		ReplicaScale:               applyReplicas,
		"spec.pauseTrue":           applyPause(true, false),
		"spec.pauseFreeze":         applyPause(true, true),
		"spec.unpause":             applyPause(false, false),
		"spec.teardown":            applyTeardown,
		"spec.gangWidth":           applyGangWidth,
		"spec.partition":           applyPartition,
		"spec.rollbackTarget":      applyRollbackTarget,
		"gate.deny":                applyGateDeny,
		"gate.allow":               applyGateAllow,
		"spec.policyTuning":        applyPolicyTuning,
		"spec.migrateRequest":      applyMigrateRequest,
		"config.changed":           applyConfigChanged,
		"gang.podGroup":            applyPodGroup,
		placeGang:                  applyGangPlacement,
		"timer.operationDeadline":  applyOperationDeadline,
		"timer.minReady":           applyMinReady,
		"timer.expectationsTTL":    applyExpectationsTTL,
		"timer.stuckPodGrace":      applyStuckPodGrace,
		"timer.retryAt":            applyRetryAt,
		"timer.repairRetry":        applyRepairRetry,
		"timer.migrationDeadline":  applyMigrationDeadline,
		"timer.forceDelete":        applyForceDelete,
		"timer.teardownDeadline":   applyTeardownDeadline,
		"ctrl.crash":               applyCtrlCrash,
		"ctrl.staleRead":           applyStaleRead,
	}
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
	if err := d.checkPlacementEvent(ctx, ev); err != nil {
		return err
	}
	detail, err := applier(ctx, d, ev)
	if err != nil {
		return err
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

func (d *driver) podName(ref PodRef) string {
	return query.PodName(d.opts.OwnerName, d.opts.Component, ref.Index, ref.RunnerName(), ref.Ordinal)
}

func requirePod(ev TimelineEvent) (PodRef, error) {
	if ev.Args.Pod == nil {
		return PodRef{}, fmt.Errorf("replay: event %s needs a pod reference", ev.Key())
	}
	return *ev.Args.Pod, nil
}

func applyPodImage(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	pod, err := d.getPod(ctx, d.podName(ref))
	if err != nil {
		return "", err
	}
	runner := d.containerName()
	previous := podImage(pod, runner)
	if err := d.staging(func() error {
		return podimage.Patch(ctx, d.cli, pod, runner, ev.Args.Image, ev.Args.UID)
	}); err != nil {
		return "", err
	}
	if previous != ev.Args.Image {
		d.recordImageWrite(pod, runner, previous, ev.Args.Image)
	}
	return "pod=" + pod.Name + " image=" + ev.Args.Image, nil
}

func (d *driver) recordImageWrite(pod *corev1.Pod, runner, previous, image string) {
	if d.imageWrites == nil {
		d.imageWrites = make(map[k8stypes.UID]podImageWrite)
	}
	label := pod.Labels[query.LabelRevisionHash]
	edit := d.imageWrites[pod.UID]
	if edit.label != label || edit.container != runner || edit.image != previous {
		edit = podImageWrite{label: label, container: runner, previous: previous}
	}
	if image == edit.previous {
		delete(d.imageWrites, pod.UID)
		return
	}
	edit.image = image
	d.imageWrites[pod.UID] = edit
}

// Pairing keeps one pod in service. A start-time answer stands for the
// group, including a peer that has exhausted its retries. The engine
// reads the local retry record and plan itself.
func applyGateDeny(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.Message == "" {
		return "", fmt.Errorf("replay: %s: needs the reason the gate would give (message)", ev.Key())
	}
	gate := types.RolloutHoldGate(ev.Variant)
	switch gate {
	case types.RolloutHoldGatePairing:
		ref, err := requirePod(ev)
		if err != nil {
			return "", err
		}
		if d.pairingHolds == nil {
			d.pairingHolds = map[string]string{}
		}
		name := d.podName(ref)
		d.pairingHolds[name] = ev.Args.Message
		return "pod=" + name, nil
	case types.RolloutHoldGateRatio, types.RolloutHoldGateSequential, types.RolloutHoldGateBudget, types.RolloutHoldGateHeld:
		if ev.Args.Pod != nil {
			return "", fmt.Errorf("replay: %s: a start-time answer holds every fresh start and names no pod", ev.Key())
		}
		d.startHold = startTimeHold{gate: gate, reason: ev.Args.Message}
		return "gate=" + ev.Variant, nil
	}
	return "", fmt.Errorf("replay: %s: only Pairing, Ratio, Sequential, Budget and a peer's Held answer can be staged", ev.Key())
}

// applyGateAllow ends a staged answer: with a pod, the pairing hold on
// that pod, since the other side can pair without it now; with none, the
// start-time gate's standing answer. A hold that is not staged has
// nothing to end and fails the run.
func applyGateAllow(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.Pod == nil {
		if d.startHold.reason == "" {
			return "", fmt.Errorf("replay: gate.allow: no start-time hold is staged to end")
		}
		gate := d.startHold.gate
		d.startHold = startTimeHold{}
		return "gate=" + string(gate), nil
	}
	name := d.podName(*ev.Args.Pod)
	if _, held := d.pairingHolds[name]; !held {
		return "", fmt.Errorf("replay: gate.allow: pod %s carries no Pairing hold to lift", name)
	}
	delete(d.pairingHolds, name)
	return "pod=" + name, nil
}

func eventNode(ev TimelineEvent) string {
	if ev.Args.Message != "" {
		return ev.Args.Message
	}
	return fmt.Sprintf("node-%d", ev.Args.Pod.Index)
}

func applyPodScheduled(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	node := eventNode(ev)
	name := d.podName(ref)
	return "pod=" + name + " node=" + node, d.bindPod(ctx, name, node)
}

func (d *driver) bindPod(ctx context.Context, name, node string) error {
	return d.patchPod(ctx, name, func(pod *corev1.Pod) {
		pod.Spec.NodeName = node
		setPodCondition(pod, corev1.PodScheduled, corev1.ConditionTrue, d.clock.Now())
		if d.nodesSeeded {
			cond := findCondition(pod, corev1.PodScheduled)
			cond.Reason, cond.Message = "", ""
		}
	})
}

func applyContainersReady(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	start, err := observedRunStart(ctx, d, ev, name)
	if err != nil {
		return "", err
	}
	return "pod=" + name, d.patchPod(ctx, name, func(pod *corev1.Pod) {
		pod.Status.Phase = corev1.PodRunning
		setPodCondition(pod, corev1.ContainersReady, corev1.ConditionTrue, d.clock.Now())
		if _, patched := d.imagePatches[pod.UID]; patched {
			condition := findCondition(pod, corev1.ContainersReady)
			condition.Reason, condition.Message = "", ""
		}
		d.setContainerStatusesReady(pod, start)
		if ev.Args.ObserveReadinessGates {
			reportPodReadinessGates(pod, d.clock.Now())
		}
	})
}

// Healthy containers can serve once the kubelet observes every readiness gate open.
func reportPodReadinessGates(pod *corev1.Pod, now time.Time) {
	ready := corev1.ConditionTrue
	var reason, message string
	for _, gate := range pod.Spec.ReadinessGates {
		if condition := findCondition(pod, gate.ConditionType); condition == nil || condition.Status != corev1.ConditionTrue {
			ready = corev1.ConditionFalse
			reason = "ReadinessGatesNotReady"
			message = fmt.Sprintf("readiness gate %q is not True", gate.ConditionType)
			break
		}
	}
	setPodCondition(pod, corev1.PodReady, ready, now)
	condition := findCondition(pod, corev1.PodReady)
	condition.Reason, condition.Message = reason, message
}

func observedRunStart(ctx context.Context, d *driver, ev TimelineEvent, name string) (time.Time, error) {
	now := d.clock.Now()
	if ev.Args.RunningFor == "" {
		return now, nil
	}
	elapsed, err := ParseDuration("pod.containersReady.runningFor", ev.Args.RunningFor)
	if err != nil {
		return time.Time{}, err
	}
	pod, err := d.getPod(ctx, name)
	if err != nil {
		return time.Time{}, err
	}
	start := now.Add(-elapsed)
	if elapsed < 0 || start.Before(pod.CreationTimestamp.Time) {
		return time.Time{}, fmt.Errorf("replay: %s: the run must start between pod creation and this observation", ev.Key())
	}
	image, patched := d.imagePatches[pod.UID]
	for _, cs := range pod.Status.ContainerStatuses {
		// Only the runner receives the image restart. Its sidecars keep their own start times.
		if patched && image == "" && cs.Name != d.containerName() {
			continue
		}
		if exit := cs.LastTerminationState.Terminated; exit != nil && start.Before(exit.FinishedAt.Time) {
			return time.Time{}, fmt.Errorf("replay: %s: container %s cannot start before its previous exit", ev.Key(), cs.Name)
		}
		if r := cs.State.Running; r != nil && !r.StartedAt.Time.Equal(start) {
			return time.Time{}, fmt.Errorf("replay: %s: container %s already has a different start time", ev.Key(), cs.Name)
		}
	}
	return start, nil
}

// applyContainersNotReady is a running pod's readiness regressing: the
// kubelet drops ContainersReady, folds that into Ready, and reports the
// containers not ready while they keep running. A pod that was never
// ContainersReady has nothing to regress from and fails the run.
func applyContainersNotReady(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	pod, err := d.getPod(ctx, name)
	if err != nil {
		return "", err
	}
	if cond := findCondition(pod, corev1.ContainersReady); cond == nil || cond.Status != corev1.ConditionTrue {
		return "", fmt.Errorf("replay: pod.containersNotReady: pod %s is not ContainersReady, so its readiness cannot regress", name)
	}
	return "pod=" + name, d.patchPod(ctx, name, func(pod *corev1.Pod) {
		now := d.clock.Now()
		setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, now)
		setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, now)
		for i := range pod.Status.ContainerStatuses {
			pod.Status.ContainerStatuses[i].Ready = false
		}
	})
}

// findCondition returns the pod condition of the named type, or nil.
func findCondition(pod *corev1.Pod, condType corev1.PodConditionType) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == condType {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}

// applyPodReady is the kubelet folding every readiness gate into the
// pod's own Ready condition, which is the bar every promote reads.
func applyPodReady(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	return "pod=" + name, d.patchPod(ctx, name, func(pod *corev1.Pod) {
		pod.Status.Phase = corev1.PodRunning
		for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
			if _, patched := d.imagePatches[pod.UID]; patched && kind == corev1.PodReady {
				reportPodReadinessGates(pod, d.clock.Now())
				continue
			}
			setPodCondition(pod, kind, corev1.ConditionTrue, d.clock.Now())
			condition := findCondition(pod, kind)
			condition.Reason, condition.Message = "", ""
		}
		d.setContainerStatusesReady(pod, d.clock.Now())
	})
}

func applyServing(status corev1.ConditionStatus) eventApplier {
	return func(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
		ref, err := requirePod(ev)
		if err != nil {
			return "", err
		}
		name := d.podName(ref)
		return "pod=" + name, d.patchPod(ctx, name, func(pod *corev1.Pod) {
			setPodCondition(pod, query.ServingConditionType, status, d.clock.Now())
		})
	}
}

func applyPodTerminating(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: d.opts.Namespace, Name: name}}
	if err := d.staging(func() error { return d.cli.Delete(ctx, pod) }); err != nil {
		return "", fmt.Errorf("replay: terminate pod %s: %w", name, err)
	}
	return "pod=" + name, nil
}

// applyStuckTerminating is the kubelet behind an already-deleted pod
// going away: the pod keeps its deletion timestamp, loses the finalizer
// that was standing in for a kubelet's acknowledgement, and never
// disappears on its own again. That is the object the force-delete
// escalation exists for — a Terminating pod still carrying a finalizer is
// classified foreign-finalizers and only ever reported.
//
// It is an observation about a deletion already in flight, so a pod nobody
// has deleted has nothing to be stuck at and fails the run.
func applyStuckTerminating(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	hold := d.terminating[name]
	if hold == nil {
		return "", fmt.Errorf("replay: pod.stuckTerminating: pod %s is not Terminating, so no deletion is wedged on it", name)
	}
	if hold.kubeletStuck {
		return "", fmt.Errorf("replay: pod.stuckTerminating: pod %s is already held by a dead kubelet", name)
	}
	hold.kubeletStuck = true
	return fmt.Sprintf("pod=%s deletionDeadline=%s", name, d.norm.at(hold.at)), nil
}

func applyPodDeleted(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	if ev.Args.AfterRequest {
		pod, err := d.getPod(ctx, name)
		if err != nil {
			return "", err
		}
		if pod.DeletionTimestamp == nil {
			return "", fmt.Errorf("pod %s has no deletion request", name)
		}
	}
	return "pod=" + name, d.removePod(ctx, name)
}

// applyUIDRotated is a pod of the same name reappearing under a new UID:
// the object the engine observed is gone, and an identical one — same
// labels and template, fresh, unscheduled, Pending — stands where it was.
// The watch sees a delete and an add, so the expectations balance; a
// delete the engine pinned to the old UID matches nothing.
func applyUIDRotated(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	pod, err := d.getPod(ctx, name)
	if err != nil {
		return "", err
	}
	previous := d.norm.uid(string(pod.UID))
	successor := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       pod.Namespace,
			Name:            pod.Name,
			Labels:          pod.Labels,
			Annotations:     pod.Annotations,
			OwnerReferences: pod.OwnerReferences,
		},
		Spec: *pod.Spec.DeepCopy(),
	}
	successor.Spec.NodeName = ""
	if err := d.removePod(ctx, name); err != nil {
		return "", err
	}
	if err := d.staging(func() error { return d.cli.Create(ctx, successor) }); err != nil {
		return "", fmt.Errorf("replay: recreate pod %s under a new uid: %w", name, err)
	}
	if err := d.patchPod(ctx, name, func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodPending }); err != nil {
		return "", err
	}
	return fmt.Sprintf("pod=%s uid=%s→%s", name, previous, d.norm.uid(string(successor.UID))), nil
}

func applyPhaseTerminal(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	phase := corev1.PodPhase(ev.Variant)
	if phase == "" {
		return "", fmt.Errorf("replay: pod.phaseTerminal needs a variant")
	}
	name := d.podName(ref)
	return "pod=" + name, d.patchPod(ctx, name, func(pod *corev1.Pod) {
		pod.Status.Phase = phase
		setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, d.clock.Now())
		setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, d.clock.Now())
		exitCode := int32(1)
		if phase == corev1.PodSucceeded {
			exitCode = 0
		}
		statuses := make([]corev1.ContainerStatus, 0, len(pod.Spec.Containers))
		for _, c := range pod.Spec.Containers {
			statuses = append(statuses, corev1.ContainerStatus{
				Name:  c.Name,
				Image: c.Image,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   exitCode,
					Reason:     string(phase),
					FinishedAt: metav1.NewTime(d.clock.Now()),
				}},
			})
		}
		pod.Status.ContainerStatuses = statuses
	})
}

// applyNodeCordoned is an operator cordoning the node under a pod: the
// Node is marked unschedulable and nothing else changes, the pod keeps
// running. The engine reads the cordon only while the Component holds more
// Instances than it wants, as the order of its scale-down.
func applyNodeCordoned(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	pod, err := d.getPod(ctx, name)
	if err != nil {
		return "", err
	}
	if pod.Spec.NodeName == "" {
		return "", fmt.Errorf("replay: pod.nodeCordoned: pod %s is not bound, so no node of its can be cordoned", name)
	}
	nodeName := pod.Spec.NodeName
	if err := d.writeNode(ctx, nodeName, func(node *corev1.Node) { node.Spec.Unschedulable = true }); err != nil {
		return "", err
	}
	return "pod=" + name + " node=" + nodeName + " unschedulable=true", nil
}

// An operator can reopen a cordoned node without changing its taints or kubelet status.
func applyNodeUncordoned(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	node := &corev1.Node{}
	if err := d.cli.Get(ctx, client.ObjectKey{Name: ev.Args.Node}, node); err != nil {
		return "", err
	}
	if !node.Spec.Unschedulable {
		return "", fmt.Errorf("replay: %s: node %s already accepts pods", ev.ID, node.Name)
	}
	next := node.DeepCopy()
	next.Spec.Unschedulable = false
	return "node=" + node.Name + " unschedulable=false", d.staging(func() error { return d.updateNode(ctx, node, next) })
}

// applyNodeLost is the node under a bound pod dying, in the three forms
// the force-delete evidence tells apart: the Node object gone, the
// unreachable taint with its TimeAdded, and NodeReady False with its
// transition time. The last two also take the pod out of Ready, as the
// node lifecycle controller does for every pod on such a node; a kubelet
// that stopped reporting leaves the container statuses as they were.
func applyNodeLost(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	pod, err := d.getPod(ctx, name)
	if err != nil {
		return "", err
	}
	if pod.Spec.NodeName == "" {
		return "", fmt.Errorf("replay: pod.nodeLost: pod %s is not bound, so no node of its can be lost", name)
	}
	nodeName := pod.Spec.NodeName
	now := metav1.NewTime(d.clock.Now())
	var since metav1.Time
	switch ev.Variant {
	case "NodeGone":
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
		if err := d.staging(func() error { return client.IgnoreNotFound(d.cli.Delete(ctx, node)) }); err != nil {
			return "", fmt.Errorf("replay: delete node %s: %w", nodeName, err)
		}
		if d.goneNodes == nil {
			d.goneNodes = map[string]bool{}
		}
		d.goneNodes[nodeName] = true
		return "pod=" + name + " node=" + nodeName + " evidence=gone", nil
	case "UnreachableTaint":
		err = d.writeNode(ctx, nodeName, func(node *corev1.Node) {
			taint := corev1.Taint{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoExecute, TimeAdded: &now}
			if !slices.ContainsFunc(node.Spec.Taints, func(t corev1.Taint) bool { return t.MatchTaint(&taint) }) {
				node.Spec.Taints = append(node.Spec.Taints, taint)
			}
			since = setNodeReady(node, corev1.ConditionUnknown, now)
		})
	case "NodeNotReady":
		err = d.writeNode(ctx, nodeName, func(node *corev1.Node) {
			since = setNodeReady(node, corev1.ConditionFalse, now)
		})
	default:
		return "", fmt.Errorf("replay: pod.nodeLost needs a variant: NodeGone, UnreachableTaint or NodeNotReady")
	}
	if err != nil {
		return "", err
	}
	if err := d.patchPod(ctx, name, func(pod *corev1.Pod) {
		if findCondition(pod, corev1.PodReady) != nil {
			setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, now.Time)
		}
	}); err != nil {
		return "", err
	}
	return "pod=" + name + " node=" + nodeName + " evidence=" + ev.Variant + " since=" + d.norm.at(since.Time), nil
}

// The kubelet posts Ready before the node controller clears the outage taints.
// Each pod and endpoint reports its own recovery on a separate watch.
func applyNodeRecovered(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	node := &corev1.Node{}
	if err := d.cli.Get(ctx, client.ObjectKey{Name: ev.Args.Node}, node); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Errorf("replay: %s: node %q has no Node object to report on", ev.ID, ev.Args.Node)
		}
		return "", err
	}
	next := node.DeepCopy()
	_, ready := nodeutil.GetNodeCondition(&next.Status, corev1.NodeReady)
	if ready == nil {
		return "", fmt.Errorf("replay: %s: node %s has no Ready condition showing a loss", ev.ID, node.Name)
	}
	next.Spec.Taints = slices.DeleteFunc(next.Spec.Taints, func(t corev1.Taint) bool {
		return (t.Key == corev1.TaintNodeUnreachable || t.Key == corev1.TaintNodeNotReady) &&
			(t.Effect == corev1.TaintEffectNoExecute || t.Effect == corev1.TaintEffectNoSchedule)
	})
	switch ready.Status {
	case corev1.ConditionFalse, corev1.ConditionUnknown:
		now := metav1.NewTime(d.clock.Now())
		*ready = corev1.NodeCondition{
			Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady",
			Message: "kubelet is posting ready status", LastHeartbeatTime: now, LastTransitionTime: now,
		}
	case corev1.ConditionTrue:
		if len(next.Spec.Taints) == len(node.Spec.Taints) {
			return "", fmt.Errorf("replay: %s: node %s is already Ready and has no outage taint to clear", ev.ID, node.Name)
		}
	default:
		return "", fmt.Errorf("replay: %s: node %s has an invalid Ready status %q", ev.ID, node.Name, ready.Status)
	}
	return "node=" + node.Name + " ready=True", d.staging(func() error { return d.updateNode(ctx, node, next) })
}

// writeNode creates the Node if the cluster holds none and applies the
// mutation. The fake cluster holds no Node until a scenario names one. A
// node written again after a scenario deleted it is present again for
// the engine's Node reading.
func (d *driver) writeNode(ctx context.Context, name string, mutate func(*corev1.Node)) error {
	delete(d.goneNodes, name)
	return d.staging(func() error {
		node := &corev1.Node{}
		err := d.cli.Get(ctx, client.ObjectKey{Name: name}, node)
		switch {
		case apierrors.IsNotFound(err):
			node = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
			mutate(node)
			return d.cli.Create(ctx, node)
		case err != nil:
			return fmt.Errorf("replay: get node %s: %w", name, err)
		}
		next := node.DeepCopy()
		mutate(next)
		return d.updateNode(ctx, node, next)
	})
}

// The API accepts conditions through the status subresource and taints through the Node itself.
func (d *driver) updateNode(ctx context.Context, node, next *corev1.Node) error {
	if !reflect.DeepEqual(node.Status, next.Status) {
		node.Status = next.Status
		if err := d.cli.Status().Update(ctx, node); err != nil {
			return fmt.Errorf("replay: update status of node %s: %w", node.Name, err)
		}
	}
	if reflect.DeepEqual(node.Spec, next.Spec) {
		return nil
	}
	node.Spec = next.Spec
	return d.cli.Update(ctx, node)
}

// setNodeReady writes the NodeReady condition with its transition time,
// which is what the node-death evidence ages.
func setNodeReady(node *corev1.Node, status corev1.ConditionStatus, at metav1.Time) metav1.Time {
	_, ready := nodeutil.GetNodeCondition(&node.Status, corev1.NodeReady)
	if ready == nil {
		node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{Type: corev1.NodeReady})
		ready = &node.Status.Conditions[len(node.Status.Conditions)-1]
	}
	if ready.Status != status {
		ready.LastTransitionTime, ready.Status = at, status
	}
	if status == corev1.ConditionUnknown {
		ready.Reason, ready.Message = "NodeStatusUnknown", "Kubelet stopped posting node status."
	} else {
		ready.LastHeartbeatTime, ready.Reason, ready.Message = at, "KubeletNotReady", ""
	}
	return ready.LastTransitionTime
}

// evictedReason is the pod-level reason the kubelet writes when it evicts
// a pod under node pressure.
const evictedReason = "Evicted"

// applyEvicted is the kubelet evicting a running pod under node pressure:
// the pod goes Failed with the Evicted reason and the kubelet's message,
// its containers killed. An eviction through the Eviction API is a
// graceful delete and is staged as pod.terminating instead.
func applyEvicted(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	return patchPodRefusal(ctx, d, ev, func(pod *corev1.Pod) {
		now := metav1.NewTime(d.clock.Now())
		for i := range pod.Status.ContainerStatuses {
			cs := &pod.Status.ContainerStatuses[i]
			cs.Ready = false
			cs.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode:   137,
				Reason:     "Error",
				FinishedAt: now,
			}}
		}
	})
}

// outOfResourceReasonPrefix is how the kubelet names a refusal for a
// resource the node ran out of, OutOfcpu or OutOfnvidia.com/gpu, which
// is the family the engine's admission-rejection predicate recognizes.
const outOfResourceReasonPrefix = "OutOf"

// A kubelet that refuses admission before any container starts reports no container statuses.
func applyAdmissionRejected(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	return patchPodRefusal(ctx, d, ev, func(pod *corev1.Pod) {
		pod.Status.ContainerStatuses = nil
	})
}

type waitingRunnerExit struct {
	uid       k8stypes.UID
	container string
	restarts  int32
}

func (d *driver) rememberWaitingExit(name string, exit waitingRunnerExit) {
	if exit.uid == "" {
		delete(d.waitingExits, name)
		return
	}
	if d.waitingExits == nil {
		d.waitingExits = make(map[string]waitingRunnerExit)
	}
	d.waitingExits[name] = exit
}

func applyPodWaiting(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	if ev.Variant == "" {
		return "", fmt.Errorf("replay: pod.waiting needs a variant naming the reason")
	}
	container := ev.Args.Container
	if container == "" {
		container = d.containerName()
	}
	name := d.podName(ref)
	if err := validateWaitingExit(ctx, d, ev, name, container); err != nil {
		return "", err
	}
	code, err := runner.ResolveExitCode(ev.Args.Reason, ev.Args.ExitCode)
	if err != nil {
		return "", fmt.Errorf("replay: %s: %w", ev.Key(), err)
	}
	var observed waitingRunnerExit
	err = d.patchPod(ctx, name, func(pod *corev1.Pod) {
		// A kubelet reports ContainersReady=False with a pod's first status,
		// so a pod that never served has held it since its creation; only a
		// pod that served transitions now. PodReady follows ContainersReady
		// down in the same status, whatever the gate says.
		notReadySince := d.clock.Now()
		if !hasPodCondition(pod, corev1.ContainersReady) && !pod.CreationTimestamp.IsZero() {
			notReadySince = pod.CreationTimestamp.Time
		}
		waiting := corev1.ContainerStatus{
			Name:  container,
			Image: podImage(pod, container),
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
				Reason:  ev.Variant,
				Message: ev.Args.Message,
			}},
		}
		// The kubelet keeps the previous run on record while the runner waits.
		cs, _ := podContainerStatus(pod, container)
		if ev.Args.Reason != "" {
			runner.RecordExitWithCode(&cs, ev.Args.Reason, ev.Args.ExitMessage, code, d.clock.Now())
			observed = waitingRunnerExit{pod.UID, container, cs.RestartCount}
		} else if cs.State.Waiting != nil {
			observed = d.waitingExits[name]
		}
		waiting.RestartCount = cs.RestartCount
		waiting.LastTerminationState = cs.LastTerminationState
		for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
			setPodCondition(pod, kind, corev1.ConditionFalse, notReadySince)
			if last := waiting.LastTerminationState.Terminated; last != nil && last.Reason == runner.StartError {
				condition := findCondition(pod, kind)
				condition.Reason = containersNotReadyReason
				condition.Message = fmt.Sprintf(containersNotReadyMessage, []string{container})
			}
		}
		pod.Status.Phase = corev1.PodPending
		if waiting.LastTerminationState.Terminated != nil || waiting.RestartCount > 0 {
			pod.Status.Phase = corev1.PodRunning
		}
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{waiting}
	})
	if err == nil {
		d.rememberWaitingExit(name, observed)
	}
	return "pod=" + name + " reason=" + ev.Variant, err
}

func validateWaitingExit(ctx context.Context, d *driver, ev TimelineEvent, name, container string) error {
	if ev.Args.Reason == "" {
		if ev.Args.ExitMessage != "" {
			return fmt.Errorf("replay: %s: an exit message needs the reason for the observed exit", ev.Key())
		}
		if ev.Args.ExitCode != nil {
			return fmt.Errorf("replay: %s: an exit code needs the reason for the observed exit", ev.Key())
		}
		return nil
	}
	pod, err := d.getPod(ctx, name)
	if err != nil {
		return err
	}
	if podImage(pod, container) == "" {
		return fmt.Errorf("replay: %s: pod %s declares no container %q", ev.Key(), name, container)
	}
	if ev.Args.Reason == runner.StartError {
		return nil
	}
	cs, ok := podContainerStatus(pod, container)
	if !ok || cs.State.Running == nil {
		return fmt.Errorf("replay: %s: container %s has no running process to exit", ev.Key(), container)
	}
	return nil
}

func podContainerStatus(pod *corev1.Pod, name string) (corev1.ContainerStatus, bool) {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == name {
			return cs, true
		}
	}
	return corev1.ContainerStatus{}, false
}

// hasPodCondition reports whether the pod carries a condition of the
// named type, whatever its status.
func hasPodCondition(pod *corev1.Pod, condType corev1.PodConditionType) bool {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == condType {
			return true
		}
	}
	return false
}

// applyContainerRestart is the kubelet restarting a container in place:
// the pod keeps its UID and stays Running, and the only evidence is on the
// container status — a bumped restart count, the previous run's
// termination, and a current run that began after it. The restart trigger
// reads that evidence off the runner container and dates it against the
// Instance's ReadySince.
// terminationUnpublished is the pod.containerRestart termination value
// for a restart read before the kubelet has published the run that
// ended: the container status shows the new run's start and the last
// termination state is left as it was.
const terminationUnpublished = "unpublished"

func applyContainerRestart(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	container := ev.Args.Container
	if container == "" {
		container = d.containerName()
	}
	reason := ev.Args.Message
	if reason == "" {
		reason = "Error"
	}
	unpublished := false
	switch ev.Args.Termination {
	case "":
	case terminationUnpublished:
		unpublished = true
	default:
		return "", fmt.Errorf("replay: pod.containerRestart: termination %q is not one the driver stages; omit it or name %q", ev.Args.Termination, terminationUnpublished)
	}
	if unpublished && ev.Args.ExitCode != nil {
		return "", fmt.Errorf("replay: pod.containerRestart: an exit code needs the termination published; drop the code or the %q termination", terminationUnpublished)
	}
	name := d.podName(ref)
	code, err := restartExitCode(ctx, d, ev, name, container)
	if err != nil {
		return "", fmt.Errorf("replay: pod.containerRestart: %w", err)
	}
	found := false
	if err := d.patchPod(ctx, name, func(pod *corev1.Pod) {
		now := metav1.NewTime(d.clock.Now())
		for i := range pod.Status.ContainerStatuses {
			cs := &pod.Status.ContainerStatuses[i]
			if cs.Name != container {
				continue
			}
			found = true
			pod.Status.Phase = corev1.PodRunning
			if !unpublished && (cs.State.Waiting == nil || cs.LastTerminationState.Terminated == nil || ev.Args.Message != "") {
				runner.RecordExitWithCode(cs, reason, ev.Args.ExitMessage, code, now.Time)
			} else if !unpublished {
				reason = cs.LastTerminationState.Terminated.Reason
			}
			cs.RestartCount++
			cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}}
			cs.Ready = true
		}
	}); err != nil {
		return "", err
	}
	if !found {
		return "", fmt.Errorf("replay: pod.containerRestart: pod %s reports no container %q to restart", name, container)
	}
	detail := "pod=" + name + " container=" + container + " reason=" + reason
	if unpublished {
		detail += " termination=" + terminationUnpublished
	}
	return detail, nil
}

// A runner that resumes after backoff keeps the earlier exit and its timestamps.
func restartExitCode(ctx context.Context, d *driver, ev TimelineEvent, name, container string) (int32, error) {
	code, err := runner.ResolveExitCode(ev.Args.Message, ev.Args.ExitCode)
	observed, reported := d.waitingExits[name]
	describesReportedExit := reported && ev.Args.Message != "" && ev.Args.Message != runner.StartError && ev.Args.Termination != terminationUnpublished
	if err != nil || (ev.Args.ExitCode == nil && !describesReportedExit) {
		return code, err
	}
	pod, err := d.getPod(ctx, name)
	if err != nil {
		return 0, err
	}
	cs, _ := podContainerStatus(pod, container)
	sameWait := cs.State.Waiting != nil && observed == (waitingRunnerExit{pod.UID, container, cs.RestartCount})
	if cs.State.Running == nil && (ev.Args.ExitCode != nil || sameWait) {
		return 0, fmt.Errorf("container %s has no running process to exit", container)
	}
	return code, nil
}

// The operator clears the fault for the original pod. A repair may already
// have replaced it, so this event records the action without changing a pod.
func applyCauseRemoved(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	return "pod=" + d.podName(ref), nil
}

// containersNotReadyReason and containersNotReadyMessage are the reason and
// message the kubelet writes on ContainersReady and Ready when a running
// pod's containers fail their readiness probes; the message lists the
// containers that are not ready.
const (
	containersNotReadyReason  = "ContainersNotReady"
	containersNotReadyMessage = "containers with unready status: %s"
)

// applyRunningNotReady is a pod that runs but has not become Ready within
// the stuck-pod grace: its containers are running and fail their readiness
// probes, so the kubelet reports phase Running with ContainersReady and
// Ready both False under reason ContainersNotReady, and every container
// status Running with Ready false. A container's restart record stays as
// the kubelet keeps it, and the serving gate stays the controller's.
//
// The grace is part of the event: a pod merely unready is
// pod.containersNotReady. The clock therefore lands on the end of the pod's
// readiness grace, read as the engine reads it (evidence.WaitingEpisodeStart,
// the instant every grace reader measures from: the pod's creation, or the
// moment its containers last stopped being ready, plus the configured
// stuck-pod grace), plus the slack the scenario names. A kubelet reports
// ContainersReady False with a pod's first status, so a pod that never
// served has held it since its creation; only a pod that served transitions
// now, and one already reported not ready keeps the instant it was.
func applyRunningNotReady(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	if ev.Args.Slack == "" {
		return "", fmt.Errorf("replay: pod.runningNotReady needs a slack: how far past the stuck-pod grace the pass observes the pod is the scenario's choice")
	}
	grace, err := ParseDuration("config.stuckPodGrace", d.cfg.StuckPodGrace)
	if err != nil {
		return "", err
	}
	if grace <= 0 {
		return "", fmt.Errorf("replay: pod.runningNotReady: config.stuckPodGrace is not set, so no readiness grace runs; a pod merely unready is pod.containersNotReady")
	}
	name := d.podName(ref)
	if err := d.patchPod(ctx, name, func(pod *corev1.Pod) {
		notReadySince := d.clock.Now()
		if !hasPodCondition(pod, corev1.ContainersReady) && !pod.CreationTimestamp.IsZero() {
			notReadySince = pod.CreationTimestamp.Time
		}
		pod.Status.Phase = corev1.PodRunning
		statuses := make([]corev1.ContainerStatus, 0, len(pod.Spec.Containers))
		names := make([]string, 0, len(pod.Spec.Containers))
		for _, c := range pod.Spec.Containers {
			status := corev1.ContainerStatus{Name: c.Name, Image: c.Image}
			for _, cs := range pod.Status.ContainerStatuses {
				if cs.Name == c.Name {
					status = cs
					break
				}
			}
			status.Ready = false
			if status.State.Running == nil {
				status.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(d.clock.Now())}}
			}
			statuses = append(statuses, status)
			names = append(names, c.Name)
		}
		pod.Status.ContainerStatuses = statuses
		message := fmt.Sprintf(containersNotReadyMessage, names)
		for _, condType := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
			setPodCondition(pod, condType, corev1.ConditionFalse, notReadySince)
			cond := findCondition(pod, condType)
			cond.Reason, cond.Message = containersNotReadyReason, message
		}
	}); err != nil {
		return "", err
	}
	pod, err := d.getPod(ctx, name)
	if err != nil {
		return "", err
	}
	since := evidence.WaitingEpisodeStart(pod)
	if since.IsZero() {
		return "", fmt.Errorf("replay: pod.runningNotReady: pod %s carries no creation stamp, so no grace can be measured on it", name)
	}
	detail, err := d.advanceOnto("pod.runningNotReady", since.Add(grace), ev)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("pod=%s unreadySince=%s %s", name, d.norm.at(since), detail), nil
}

func applyUnschedulable(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	return "pod=" + name, d.patchPod(ctx, name, func(pod *corev1.Pod) {
		pod.Status.Phase = corev1.PodPending
		for i := range pod.Status.Conditions {
			if pod.Status.Conditions[i].Type == corev1.PodScheduled {
				pod.Status.Conditions[i].Status = corev1.ConditionFalse
				pod.Status.Conditions[i].Reason = corev1.PodReasonUnschedulable
				pod.Status.Conditions[i].LastTransitionTime = metav1.NewTime(d.clock.Now())
				return
			}
		}
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type:               corev1.PodScheduled,
			Status:             corev1.ConditionFalse,
			Reason:             corev1.PodReasonUnschedulable,
			LastTransitionTime: metav1.NewTime(d.clock.Now()),
		})
	})
}

// podAdmissionGate is the scheduling gate the driver places on a pod a
// queue admission holds. The engine reads only that a gate is present,
// never which one.
const podAdmissionGate = "replay.workload.ome.io/queue-admission"

// applySchedulingGated is a queue admission holding a pod: it carries a
// scheduling gate, stays Pending and reports PodScheduled=False with the
// scheduler's SchedulingGated reason. A real cluster stamps the gate on
// admission; the driver writes it onto the created pod after the fact,
// which is the same object the next pass reads.
func applySchedulingGated(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	pod, err := d.getPod(ctx, name)
	if err != nil {
		return "", err
	}
	if pod.Spec.NodeName != "" {
		return "", fmt.Errorf("replay: pod.schedulingGated: pod %s is already bound to %s, and a bound pod is past admission", name, pod.Spec.NodeName)
	}
	return "pod=" + name, d.patchPod(ctx, name, func(pod *corev1.Pod) {
		if !types.PodAdmissionGated(pod) {
			pod.Spec.SchedulingGates = append(pod.Spec.SchedulingGates, corev1.PodSchedulingGate{Name: podAdmissionGate})
		}
		pod.Status.Phase = corev1.PodPending
		setPodCondition(pod, corev1.PodScheduled, corev1.ConditionFalse, d.clock.Now())
		for i := range pod.Status.Conditions {
			if pod.Status.Conditions[i].Type == corev1.PodScheduled {
				pod.Status.Conditions[i].Reason = corev1.PodReasonSchedulingGated
			}
		}
	})
}

// applyAdmitted is the queue admitting a gated pod: every gate comes off
// and the PodScheduled report with it, leaving the pod to the scheduler,
// whose verdict arrives as pod.scheduled or pod.unschedulable. A pod with
// no gate has nothing to be admitted from and fails the run.
func applyAdmitted(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(ref)
	pod, err := d.getPod(ctx, name)
	if err != nil {
		return "", err
	}
	if !types.PodAdmissionGated(pod) {
		return "", fmt.Errorf("replay: pod.admitted: pod %s carries no scheduling gate", name)
	}
	return "pod=" + name, d.patchPod(ctx, name, func(pod *corev1.Pod) {
		pod.Spec.SchedulingGates = nil
		kept := pod.Status.Conditions[:0]
		for _, cond := range pod.Status.Conditions {
			if cond.Type != corev1.PodScheduled {
				kept = append(kept, cond)
			}
		}
		pod.Status.Conditions = kept
	})
}

// getPod reads one stored pod by name.
func (d *driver) getPod(ctx context.Context, name string) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	if err := d.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, pod); err != nil {
		return nil, fmt.Errorf("replay: get pod %s: %w", name, err)
	}
	return pod, nil
}

func applyRotation(ready bool) eventApplier {
	return func(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
		ref, err := requirePod(ev)
		if err != nil {
			return "", err
		}
		name := d.podName(ref)
		if ev.Args.PublishEmptySlice {
			return "pod=" + name, d.publishFirstEmptySlice(ctx, name)
		}
		return "pod=" + name, d.setRotation(ctx, name, ready)
	}
}

// applyRejection arms an apiserver refusal for the writes a scenario
// names. count defaults to one write; the verb defaults per refusal, to
// the write the refusal is the natural answer to.
func applyRejection(build func(resource, name string) error, defaultVerb string) eventApplier {
	return func(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
		return d.armRejection(ev, defaultVerb, build)
	}
}

// armRejection records one refusal owed to the engine's next matching
// writes.
func (d *driver) armRejection(ev TimelineEvent, defaultVerb string, build func(resource, name string) error) (string, error) {
	verb := ev.Args.Verb
	if verb == "" {
		verb = defaultVerb
	}
	resource := ev.Args.Resource
	if resource == "" {
		resource = "pods"
	}
	count := ev.Args.Count
	if count == 0 {
		count = 1
	}
	d.rejections = append(d.rejections, &pendingRejection{
		verb:      verb,
		resource:  resource,
		remaining: count,
		err:       build(resource, d.opts.OwnerName),
		label:     ev.Key(),
	})
	return fmt.Sprintf("verb=%s resource=%s count=%d", verb, resource, count), nil
}

// applyThrottled arms the apiserver shedding a write: 429 TooManyRequests
// or 503 ServiceUnavailable, with the Retry-After the scenario names, if
// any. A shed write is the natural answer to a create, which is also the
// write the engine classifies and paces by.
func applyThrottled(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	retryAfter, err := ParseDuration("api.throttled.retryAfter", ev.Args.RetryAfter)
	if err != nil {
		return "", err
	}
	seconds := int(retryAfter / time.Second)
	var build func(resource, name string) error
	switch ev.Variant {
	case "TooManyRequests":
		build = func(string, string) error {
			return apierrors.NewTooManyRequests("the server is shedding load", seconds)
		}
	case "ServiceUnavailable":
		build = func(string, string) error {
			status := apierrors.NewServiceUnavailable("the server is currently unable to handle the request")
			if seconds > 0 {
				status.ErrStatus.Details = &metav1.StatusDetails{RetryAfterSeconds: int32(seconds)}
			}
			return status
		}
	default:
		return "", fmt.Errorf("replay: api.throttled needs a variant: TooManyRequests or ServiceUnavailable")
	}
	detail, err := d.armRejection(ev, "create", build)
	if err != nil {
		return "", err
	}
	if retryAfter > 0 {
		detail += " retryAfter=" + retryAfter.String()
	}
	return detail, nil
}

func quotaDenied(resource, name string) error {
	return apierrors.NewForbidden(
		schema.GroupResource{Resource: resource}, name,
		errors.New("exceeded quota: compute-resources, requested: pods=1, used: pods=4, limited: pods=4"),
	)
}

// notFound is the apiserver answering a write whose object is already
// gone. The driver removes the object as it answers, so the refusal is
// never a lie about the cluster: the next read finds nothing either.
func notFound(resource, name string) error {
	return apierrors.NewNotFound(schema.GroupResource{Resource: resource}, name)
}

// alreadyExists is the apiserver answering a create whose name is already
// taken: the race the engine loses to its own earlier pass, whose create
// landed before the watch delivered it. The driver lands the object as it
// answers, so the name really is taken.
func alreadyExists(resource, name string) error {
	return apierrors.NewAlreadyExists(schema.GroupResource{Resource: resource}, name)
}

// conflict is the apiserver refusing a write made against a stale
// resourceVersion.
func conflict(resource, name string) error {
	return apierrors.NewConflict(schema.GroupResource{Resource: resource}, name,
		errors.New("the object has been modified; please apply your changes to the latest version and try again"))
}

// applyConflict arms a 409 on one write of the next pass. On the owner
// status — the default, and the resource the row store stands in for — it
// answers the write-th status write of the pass, count attempts in a row,
// behind the adapter's own conflict retry. On any other resource it is an
// ordinary refusal of the engine's next matching writes.
func applyConflict(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	resource := ev.Args.Resource
	if resource == "" {
		resource = statusOwnerResource
	}
	if resource != statusOwnerResource {
		return d.armRejection(ev, "update", conflict)
	}
	if ev.Args.Verb != "" && ev.Args.Verb != "update" {
		return "", fmt.Errorf("replay: api.conflict: the owner status is written by update, not %s", ev.Args.Verb)
	}
	if ev.Args.Write < 1 {
		return "", fmt.Errorf("replay: api.conflict needs write, the ordinal of the status write of the pass it answers")
	}
	count := ev.Args.Count
	if count == 0 {
		count = 1
	}
	d.store.ArmConflict(ev.Args.Write, count)
	return fmt.Sprintf("resource=%s write=%d count=%d", resource, ev.Args.Write, count), nil
}

// admissionOutageLabel is the key the webhook outage's standing refusals
// are staged under; the restore clears the refusals carrying it.
const admissionOutageLabel = "api.admissionUnavailable"

// admissionRestoredEvent names the event that ends a standing outage.
const admissionRestoredEvent = "api.admissionRestored"

// standingRefusal is the remaining count of a refusal that answers every
// matching write until it is cleared.
const standingRefusal = -1

// webhookUnavailable is the apiserver failing closed on a write an
// admission webhook must see while the webhook cannot be called: an
// InternalError whose message names the webhook and the call that failed,
// in the dispatcher's own words. The engine's classifier reads the phrase,
// not the code, so the same text classifies alike on a 503 or a timeout.
func webhookUnavailable() error {
	return apierrors.NewInternalError(errors.New(
		`failed calling webhook "pod-mutator.example.com": failed to call webhook: Post "https://webhook-server.example.svc:443/mutate-pods?timeout=10s": service "webhook-server" not found`))
}

// applyAdmissionUnavailable stages the apiserver failing closed on the
// engine's matching writes because it cannot call an admission webhook, as
// a webhook configuration pointed at a Service that does not exist leaves
// it: every matching write is refused with the dispatcher's own words
// until api.admissionRestored, or for count writes when the scenario names
// a count. The verb and the resource default to the create of a pod, the
// write a pod webhook intercepts; a status write passes, as in a cluster.
func applyAdmissionUnavailable(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	verb, resource, count := ev.Args.Verb, ev.Args.Resource, ev.Args.Count
	if verb == "" {
		verb = "create"
	}
	if resource == "" {
		resource = "pods"
	}
	if count == 0 {
		count = standingRefusal
	}
	d.rejections = append(d.rejections, &pendingRejection{
		verb: verb, resource: resource, remaining: count, err: webhookUnavailable(), label: ev.Key(),
	})
	span := "until=" + admissionRestoredEvent
	if count > 0 {
		span = fmt.Sprintf("count=%d", count)
	}
	return fmt.Sprintf("verb=%s resource=%s %s", verb, resource, span), nil
}

// applyAdmissionRestored is the webhooks pointed back: every refusal the
// outage staged that still stands is cleared, so the engine's next
// matching write goes through admission. A restore with no outage
// standing fails the run, since the scenario would be clearing nothing.
func applyAdmissionRestored(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	cleared := 0
	kept := d.rejections[:0]
	for _, r := range d.rejections {
		if r.label == admissionOutageLabel && r.remaining != 0 {
			cleared++
			continue
		}
		kept = append(kept, r)
	}
	d.rejections = kept
	if cleared == 0 {
		return "", fmt.Errorf("replay: %s: no admission outage stands", ev.Key())
	}
	return fmt.Sprintf("cleared=%d", cleared), nil
}

// namespaceTerminating is the apiserver refusing a create because the
// namespace is being deleted: a Forbidden carrying the NamespaceTerminating
// cause, which is what the engine's classifier reads.
func namespaceTerminating(resource, name string) error {
	status := apierrors.NewForbidden(
		schema.GroupResource{Resource: resource}, name,
		errors.New("unable to create new content in namespace because it is being terminated"),
	)
	status.ErrStatus.Details.Causes = append(status.ErrStatus.Details.Causes, metav1.StatusCause{
		Type:    corev1.NamespaceTerminatingCause,
		Message: "namespace is being terminated",
		Field:   "metadata.namespace",
	})
	return status
}

func invalidPodSpec(resource, name string) error {
	return apierrors.NewInvalid(
		schema.GroupKind{Kind: "Pod"}, name,
		field.ErrorList{field.Invalid(
			field.NewPath("spec", "containers").Index(0).Child("resources", "limits"),
			"-1", "must be greater than or equal to 0",
		)},
	)
}

// applySpecRevision edits the pod template, which mints a new target
// revision. An image rewrite is the in-place-eligible edit; a rewrite of
// the environment or of the resource requests is one an in-place strategy
// is not allowed to converge on, and the kinds are spelled apart so a
// scenario says which kind of edit it is making.
func applySpecRevision(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	editProbe := ev.Args.ReadinessProbe != nil || ev.Args.clearReadinessProbe
	if ev.Args.Image == "" && ev.Args.Env == nil && ev.Args.Requests == nil && ev.Args.Annotations == nil && !editProbe {
		return "", fmt.Errorf("replay: spec.revision needs a template edit: image, env, requests, annotations or readinessProbe")
	}
	if err := validRequests(ev.Args.Requests); err != nil {
		return "", fmt.Errorf("replay: spec.revision: %w", err)
	}
	detail := ""
	if ev.Args.Image != "" {
		d.spec.Image = ev.Args.Image
		detail += "image=" + ev.Args.Image + " "
	}
	if ev.Args.Env != nil {
		d.spec.Env = ev.Args.Env
		detail += "env=" + renderEnv(ev.Args.Env) + " "
	}
	if ev.Args.Requests != nil {
		d.spec.Requests = ev.Args.Requests
		detail += "requests=" + renderMap(ev.Args.Requests) + " "
	}
	if ev.Args.Annotations != nil {
		d.spec.PodAnnotations = ev.Args.Annotations
		detail += "annotations=" + renderMap(ev.Args.Annotations) + " "
	}
	if editProbe {
		d.spec.ReadinessProbe = ev.Args.ReadinessProbe.DeepCopy()
		detail += fmt.Sprintf("readinessProbe=%t ", d.spec.ReadinessProbe != nil)
	}
	switch ev.Args.RenderedFrom {
	case "":
		if err := d.writeRunners(ctx); err != nil {
			return "", err
		}
	case "runtime":
		runners, err := d.renderRunners(ctx)
		if err != nil {
			return "", err
		}
		d.runtimeRunners = runners
		// A replica that renders from the runtime it names gets the new
		// template with no write of its own spec, so its generation stands.
		detail += "renderedFrom=runtime "
	default:
		return "", fmt.Errorf("replay: spec.revision: renderedFrom is runtime or absent, got %q", ev.Args.RenderedFrom)
	}
	return fmt.Sprintf("%sgeneration=%d", detail, d.owner.Generation), nil
}

// applyAnnotationOnly rewrites the pod template's labels and annotations
// with an edit the revision hasher does not read as intent, so the target
// revision does not move. The hasher itself is the judge: an edit that
// mints a new revision is a template change and fails the run, because
// the scenario vocabulary spells that edit spec.revision.
func applyAnnotationOnly(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.Labels == nil && ev.Args.Annotations == nil {
		return "", fmt.Errorf("replay: spec.annotationOnly needs the template's new labels, annotations, or both")
	}
	before, _, err := revision.HashTemplate(d.template(d.spec.Image), d.collisionCount, parentUID)
	if err != nil {
		return "", fmt.Errorf("replay: hash the template before the edit: %w", err)
	}
	labels, annotations := d.spec.PodLabels, d.spec.PodAnnotations
	if ev.Args.Labels != nil {
		d.spec.PodLabels = ev.Args.Labels
	}
	if ev.Args.Annotations != nil {
		d.spec.PodAnnotations = ev.Args.Annotations
	}
	proposed := d.template(d.spec.Image)
	proposed.Meta = d.podMeta()
	after, _, err := revision.HashTemplate(proposed, d.collisionCount, parentUID)
	if err != nil {
		return "", fmt.Errorf("replay: hash the template after the edit: %w", err)
	}
	if after != before {
		d.spec.PodLabels, d.spec.PodAnnotations = labels, annotations
		return "", fmt.Errorf("replay: spec.annotationOnly: the edit moves the revision hash %s→%s, so it is a template change; stage it as spec.revision", before, after)
	}
	if err := d.writeRunners(ctx); err != nil {
		return "", err
	}
	detail := ""
	if ev.Args.Labels != nil {
		detail += "labels=" + renderMap(ev.Args.Labels) + " "
	}
	if ev.Args.Annotations != nil {
		detail += "annotations=" + renderMap(ev.Args.Annotations) + " "
	}
	return fmt.Sprintf("%sgeneration=%d", detail, d.owner.Generation), nil
}

// renderMap spells a metadata edit in key order.
func renderMap(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+":"+m[k])
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// renderEnv spells an environment edit in key order, so a trace line does
// not depend on map iteration.
func renderEnv(env map[string]string) string {
	vars := sortedEnv(env)
	parts := make([]string, 0, len(vars))
	for _, v := range vars {
		parts = append(parts, v.Name+":"+v.Value)
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// applySpecStrategy rewrites lifecycle.updateStrategy: its type, or a
// rollingUpdate budget under the same type. Neither is part of the
// revision payload, so the edit retargets nothing. A type edit tests
// which machine owns a row that already has an attempt in flight; a
// budget edit tests how many starts the next pass admits beside the
// attempts already open, which the engine reads from the spec on every
// pass.
func applySpecStrategy(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	edits := []struct {
		name  string
		value string
		field *string
	}{
		{"strategy", ev.Args.Strategy, &d.spec.Strategy},
		{"maxSurge", ev.Args.MaxSurge, &d.spec.MaxSurge},
		{"maxUnavailable", ev.Args.MaxUnavailable, &d.spec.MaxUnavailable},
	}
	var fields []string
	for _, edit := range edits {
		if edit.value == "" {
			continue
		}
		if edit.name != "strategy" && !intOrPercent.MatchString(edit.value) {
			return "", fmt.Errorf("replay: spec.strategy %s %q is not an integer or a percent", edit.name, edit.value)
		}
		*edit.field = edit.value
		fields = append(fields, edit.name+"="+edit.value)
	}
	if len(fields) == 0 {
		return "", fmt.Errorf("replay: spec.strategy needs the new strategy, maxSurge or maxUnavailable")
	}
	if err := d.bumpGeneration(ctx); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s generation=%d", strings.Join(fields, " "), d.owner.Generation), nil
}

func applyReplicas(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.To == nil {
		return "", fmt.Errorf("replay: %s needs the new replica count", ev.Key())
	}
	if d.ownerGone {
		return "", fmt.Errorf("replay: %s: the replica was deleted and has no /scale subresource", ev.Key())
	}
	ir := d.owner.DeepCopy()
	patch := fakeclient.ReplicaScale(*ev.Args.To)
	if err := d.cli.SubResource("scale").Patch(ctx, ir, patch); err != nil {
		return "", fmt.Errorf("replay: %s: write %s/scale: %w", ev.Key(), ir.Name, err)
	}
	d.owner = ir
	d.spec.Replicas = *ir.Spec.Replicas
	return fmt.Sprintf("replicas=%d generation=%d", d.spec.Replicas, d.owner.Generation), nil
}

// applyTeardown begins owner deletion. From here the planned index set
// reads as empty, so every Instance is a scale-down extra and nothing but
// the scale-down pipeline runs. The clock's reading is the owner's
// deletion instant, which its teardown deadline is measured from.
func applyTeardown(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Variant != "" && ev.Variant != "deleted" {
		return "", fmt.Errorf("replay: spec.teardown[%s]: the driver models the owner's own deletion, not an owner replaced under a new UID", ev.Variant)
	}
	// The deletion observed again moves nothing; the instant is the first.
	if !d.teardown {
		d.teardown = true
		d.teardownAt = d.clock.Now()
	}
	return "teardown=true", nil
}

// applyTeardownDeadline advances the clock onto the deleted owner's
// teardown deadline: its deletion instant plus config.teardownDeadline.
// The adapter checks that deadline ahead of the teardown dispatch, so the
// pass that observes it elapsed releases the owner before anything else
// runs.
func applyTeardownDeadline(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	if !d.teardown {
		return "", fmt.Errorf("replay: timer.teardownDeadline: the owner is not Terminating, so no teardown deadline runs")
	}
	deadline, err := ParseDuration("config.teardownDeadline", d.cfg.TeardownDeadline)
	if err != nil {
		return "", err
	}
	if deadline <= 0 {
		return "", fmt.Errorf("replay: timer.teardownDeadline: config.teardownDeadline is not set, so teardown holds strictly and no deadline elapses")
	}
	return d.advanceOnto("timer.teardownDeadline", d.teardownAt.Add(deadline), ev)
}

// applyGangWidth changes the per-Instance worker count. The width is part
// of the revision payload, so the edit mints a new revision like any
// template change, and the hasher is the judge of that. A Component without
// workers has no width: its first worker is a template change, staged as
// spec.revision.
func applyGangWidth(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.To == nil {
		return "", fmt.Errorf("replay: %s needs the new worker count", ev.Key())
	}
	if *ev.Args.To < 1 {
		return "", fmt.Errorf("replay: %s: a gang keeps at least one worker beside its leader", ev.Key())
	}
	if d.spec.Workers == 0 {
		return "", fmt.Errorf("replay: %s: a Component without workers has no width; its first worker is a template change, stage it as spec.revision", ev.Key())
	}
	if *ev.Args.To == d.spec.Workers {
		return "", fmt.Errorf("replay: %s: the width did not change (workers=%d)", ev.Key(), d.spec.Workers)
	}
	before, _, err := revision.HashTemplate(d.template(d.spec.Image), d.collisionCount, parentUID)
	if err != nil {
		return "", fmt.Errorf("replay: hash the template before the edit: %w", err)
	}
	previous := d.spec.Workers
	d.spec.Workers = *ev.Args.To
	after, _, err := revision.HashTemplate(d.template(d.spec.Image), d.collisionCount, parentUID)
	if err != nil {
		return "", fmt.Errorf("replay: hash the template after the edit: %w", err)
	}
	if after == before {
		d.spec.Workers = previous
		return "", fmt.Errorf("replay: %s: the edit left the revision hash at %s, so it is not a template change", ev.Key(), before)
	}
	if err := d.writeRunners(ctx); err != nil {
		return "", err
	}
	return fmt.Sprintf("workers=%d generation=%d", d.spec.Workers, d.owner.Generation), nil
}

// applyPartition rewrites the partition that keeps the Instances below it
// on their revision: the user's rollingUpdate.partition, or with canary the
// partition a canary step projects on the Component. The partition is not
// part of the revision payload, so the edit retargets nothing; what it
// changes is which rows the next update pass may select and, under a step,
// which revision an Instance that has run none is built on.
func applyPartition(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.To == nil {
		return "", fmt.Errorf("replay: spec.partition needs the new partition as to")
	}
	if *ev.Args.To < 0 {
		return "", fmt.Errorf("replay: spec.partition: a partition is a count of held Instances and cannot be negative")
	}
	partition := *ev.Args.To
	field := "partition"
	if ev.Args.Canary {
		d.spec.CanaryPartition = &partition
		field = "canaryPartition"
	} else {
		d.spec.Partition = &partition
	}
	if err := d.bumpGeneration(ctx); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s=%d generation=%d", field, partition, d.owner.Generation), nil
}

// applyRollbackTarget pins the roll to a stored revision, named by the
// image whose template minted it, or releases the pin. The pinned
// revision overrides the rendered template and becomes the roll target;
// what the owner reports as its update revision stays the spec target.
func applyRollbackTarget(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	switch ev.Variant {
	case "set":
		if ev.Args.Image == "" {
			return "", fmt.Errorf("replay: spec.rollbackTarget[set] needs the image of the stored revision to roll back to")
		}
		target, image, err := d.rollbackTarget(ctx, ev.Args.Image)
		if err != nil {
			return "", err
		}
		d.rollbackRevision, d.rollbackImage = target, image
	case "clear":
		if ev.Args.Image != "" {
			return "", fmt.Errorf("replay: spec.rollbackTarget[clear] releases the pin and takes no image")
		}
		d.rollbackRevision, d.rollbackImage = nil, ""
	default:
		return "", fmt.Errorf("replay: spec.rollbackTarget needs a variant: set or clear")
	}
	if err := d.bumpGeneration(ctx); err != nil {
		return "", err
	}
	return fmt.Sprintf("rollbackTo=%s generation=%d", orNil(ev.Args.Image), d.owner.Generation), nil
}

// applyPolicyTuning rewrites one lifecycle knob outside the pod template,
// spelled as the owner spec spells it. No lifecycle knob feeds the
// revision payload, so the edit retargets nothing; what it changes is the
// next decision that reads the knob.
func applyPolicyTuning(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Variant == "" {
		return "", fmt.Errorf("replay: spec.policyTuning needs a variant naming the knob")
	}
	value := ev.Args.Value
	if value == "" {
		return "", fmt.Errorf("replay: spec.policyTuning[%s] needs the new setting as value", ev.Variant)
	}
	switch ev.Variant {
	case "restartPolicy":
		if !slices.Contains(restartPolicies, types.RestartPolicy(value)) {
			return "", fmt.Errorf("replay: spec.policyTuning[restartPolicy]: policy %q is not one of %v", value, restartPolicies)
		}
		d.spec.RestartPolicy = value
	case "migrationPolicy":
		d.spec.MigrationMode = value
	case "instanceReadyTimeout":
		if _, err := ParseDuration("spec.policyTuning[instanceReadyTimeout].value", value); err != nil {
			return "", err
		}
		d.spec.InstanceReadyTimeout = value
	case "minReadySeconds":
		seconds, err := strconv.ParseInt(value, 10, 32)
		if err != nil || seconds < 0 {
			return "", fmt.Errorf("replay: spec.policyTuning[minReadySeconds]: value %q is not a non-negative number of seconds", value)
		}
		d.spec.MinReadySeconds = int32(seconds)
	case "markNotReady":
		flag, err := strconv.ParseBool(value)
		if err != nil {
			return "", fmt.Errorf("replay: spec.policyTuning[markNotReady]: value %q is not a boolean", value)
		}
		d.spec.MarkNotReady = &flag
	default:
		return "", fmt.Errorf("replay: spec.policyTuning[%s] is not a knob the driver rewrites", ev.Variant)
	}
	if err := d.bumpGeneration(ctx); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s=%s generation=%d", ev.Variant, value, d.owner.Generation), nil
}

// configKnob is one variant of config.changed: the ConfigState fields the
// knob owns, copied from the event's config onto the driver's. The
// adapter re-reads its ConfigMap through a short-lived cache on every
// pass, so an edit between two ticks is read by the very next pass.
type configKnob struct {
	copy   func(dst, src *ConfigState)
	render func(c *ConfigState) string
}

var configKnobs = map[string]configKnob{
	"updateRetry": {
		copy:   func(dst, src *ConfigState) { dst.UpdateRetry = src.UpdateRetry },
		render: func(c *ConfigState) string { return renderRetry(c.UpdateRetry) },
	},
	"stuckPodGrace": {
		copy:   func(dst, src *ConfigState) { dst.StuckPodGrace = src.StuckPodGrace },
		render: func(c *ConfigState) string { return orNil(c.StuckPodGrace) },
	},
	"forceDelete": {
		copy: func(dst, src *ConfigState) { dst.ForceDelete = src.ForceDelete },
		render: func(c *ConfigState) string {
			if c.ForceDelete == nil {
				return "nil"
			}
			return "{overdueSlack=" + orNil(c.ForceDelete.OverdueSlack) + " nodeUnreachableThreshold=" + orNil(c.ForceDelete.NodeUnreachableThreshold) + "}"
		},
	},
	"teardownDeadline": {
		copy:   func(dst, src *ConfigState) { dst.TeardownDeadline = src.TeardownDeadline },
		render: func(c *ConfigState) string { return orNil(c.TeardownDeadline) },
	},
	"scaleDownInterval": {
		copy:   func(dst, src *ConfigState) { dst.ScaleDownRequeueInterval = src.ScaleDownRequeueInterval },
		render: func(c *ConfigState) string { return orNil(c.ScaleDownRequeueInterval) },
	},
	"autoMigrateBudget": {
		copy:   func(dst, src *ConfigState) { dst.AutoMigrateBudget = src.AutoMigrateBudget },
		render: func(c *ConfigState) string { return fmt.Sprint(c.AutoMigrateBudget) },
	},
	"audit": {
		copy: func(dst, src *ConfigState) { dst.MigrationAudit = src.MigrationAudit },
		render: func(c *ConfigState) string {
			if c.MigrationAudit == nil {
				return "nil"
			}
			return fmt.Sprintf("{maxInFlight=%d maxPerWindow=%d window=%s}", c.MigrationAudit.MaxInFlight, c.MigrationAudit.MaxPerWindow, orNil(c.MigrationAudit.Window))
		},
	},
	"requeue": {
		copy: func(dst, src *ConfigState) {
			dst.RequeueOperation, dst.RequeueGate = src.RequeueOperation, src.RequeueGate
		},
		render: func(c *ConfigState) string {
			return "{operation=" + orNil(c.RequeueOperation) + " gate=" + orNil(c.RequeueGate) + "}"
		},
	},
}

func renderRetry(spec *RetrySpec) string {
	if spec == nil {
		return "nil"
	}
	return fmt.Sprintf("{maxAttempts=%d initialDelay=%s maxDelay=%s multiplier=%g}",
		spec.MaxAttempts, orNil(spec.InitialDelay), orNil(spec.MaxDelay), spec.Multiplier)
}

// applyConfigChanged rewrites one operator-configuration knob between
// passes. The event's config is the knob's whole new value: a group left
// empty clears it, and a field outside the knob fails the run, because
// the variant says which knob changed. The two knobs the driver has no
// input for are refused by name rather than silently accepted.
func applyConfigChanged(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	switch ev.Variant {
	case "":
		return "", fmt.Errorf("replay: config.changed needs a variant naming the knob")
	case "gangScheduleTimeout", "retryBlockHistoryLimit":
		return "", fmt.Errorf("replay: config.changed[%s]: the driver carries no %s input, so the knob has nothing to change", ev.Variant, ev.Variant)
	}
	knob, ok := configKnobs[ev.Variant]
	if !ok {
		return "", fmt.Errorf("replay: config.changed[%s] is not a knob the driver rewrites", ev.Variant)
	}
	next := ConfigState{}
	if ev.Args.Config != nil {
		next = *ev.Args.Config
	}
	// Everything the event names must belong to the knob: a copy of only
	// the knob's fields has to reproduce the whole argument.
	var onlyKnob ConfigState
	knob.copy(&onlyKnob, &next)
	if !reflect.DeepEqual(onlyKnob, next) {
		return "", fmt.Errorf("replay: config.changed[%s]: config names a field outside the %s knob", ev.Variant, ev.Variant)
	}
	knob.copy(&d.cfg, &next)
	return ev.Variant + "=" + knob.render(&d.cfg), nil
}

// applyCtrlCrash is the manager process restarting. The cluster and the
// owner status are durable and stay as they are; what the restarted engine
// loses is the expectations cache, the one thing it keeps in memory between
// passes, so its first pass reads every pending create and delete as
// satisfied and re-derives the row's step from status and the pods alone.
// leaseWait is how long the new manager waits for the leader Lease before
// that first pass: the clock moves by it, so the pass of this tick runs at
// the instant the new manager holds the Lease.
func applyCtrlCrash(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Variant != "" {
		return "", fmt.Errorf("replay: ctrl.crash takes no variant")
	}
	wait, err := leaseWaitOf(ev)
	if err != nil {
		return "", err
	}
	d.expectations = types.NewExpectationsWithClock(d.clock)
	detail := "expectations=dropped"
	if wait > 0 {
		d.clock.Step(wait)
		detail += " leaseWait=" + wait.String()
	}
	return detail, nil
}

// leaseWaitOf reads ctrl.crash's leaseWait: zero when the scenario names
// none, which is a new manager that holds the Lease at once.
func leaseWaitOf(ev TimelineEvent) (time.Duration, error) {
	wait, err := ParseDuration("ctrl.crash.leaseWait", ev.Args.LeaseWait)
	if err != nil {
		return 0, err
	}
	if wait < 0 {
		return 0, fmt.Errorf("replay: ctrl.crash.leaseWait: the clock does not run backwards")
	}
	return wait, nil
}

// applyMigrateRequest is the operator's migration mailbox, consumed: the
// adapter answers a request annotation by appending an Accepted record to
// the owner's status, and that record is the only thing the engine's
// migrate pass reads.
func applyMigrateRequest(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Args.Instance == nil {
		return "", fmt.Errorf("replay: spec.migrateRequest needs the Instance index to migrate")
	}
	d.migrationRequests++
	uuid := ev.Args.UUID
	if uuid == "" {
		uuid = fmt.Sprintf("migration-%d", d.migrationRequests)
	}
	for i := range d.migrations {
		if d.migrations[i].RequestUUID == uuid {
			return "", fmt.Errorf("replay: spec.migrateRequest: uuid %s is already recorded", uuid)
		}
	}
	timeout, err := ParseDuration("spec.instanceReadyTimeout", d.spec.InstanceReadyTimeout)
	if err != nil {
		return "", err
	}
	now := metav1.NewTime(d.clock.Now())
	d.migrations = append(d.migrations, types.MigrationRecord{
		RequestUUID:    uuid,
		Trigger:        types.MigrationTriggerManual,
		SourceInstance: *ev.Args.Instance,
		FromNode:       ev.Args.FromNode,
		Reason:         ev.Args.Reason,
		Phase:          types.MigrationPhaseAccepted,
		StartedAt:      now,
		Deadline:       types.DeadlineAt(now, timeout),
	})
	return fmt.Sprintf("uuid=%s instance=%d fromNode=%s", d.norm.uid(uuid), *ev.Args.Instance, orNil(ev.Args.FromNode)), nil
}

func applyPause(paused, freeze bool) eventApplier {
	return func(ctx context.Context, d *driver, _ TimelineEvent) (string, error) {
		d.spec.Paused = paused
		d.spec.PauseFreeze = freeze
		if err := d.bumpGeneration(ctx); err != nil {
			return "", err
		}
		return fmt.Sprintf("paused=%t freeze=%t generation=%d", paused, freeze, d.owner.Generation), nil
	}
}

// applyOperationDeadline advances the clock onto the earliest in-flight
// operation deadline, plus an optional slack, so the escalation pass sees
// it elapsed. It is the table's timer.operationDeadline expressed the only
// way a deterministic harness can express a timer: by moving the clock.
func applyOperationDeadline(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	var earliest time.Time
	for _, row := range d.store.Rows() {
		op := row.Operation
		if op == nil || op.Deadline.IsZero() {
			continue
		}
		if earliest.IsZero() || op.Deadline.Time.Before(earliest) {
			earliest = op.Deadline.Time
		}
	}
	if earliest.IsZero() {
		return "", fmt.Errorf("replay: timer.operationDeadline: no in-flight operation carries a deadline")
	}
	return d.advanceOnto("timer.operationDeadline", earliest, ev)
}

// applyMinReady advances the clock onto the earliest instant a Ready pod's
// minReadySeconds window elapses, read as the promote bar reads it: the
// plan's window applied to the pod's Ready condition through
// podreadiness.IsPodAvailable, which is how long the pod must stay Ready
// before it is Available. A pod on its way out runs no window that matters.
func applyMinReady(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	desired, err := d.desiredSpec()
	if err != nil {
		return "", err
	}
	plan, err := workload.BuildPlan(d.opts.Component, desired, types.WorkloadObservedState{
		InstanceStatuses: d.store.Rows(),
		RetryBlocks:      d.store.RetryBlocks(),
	})
	if err != nil {
		return "", fmt.Errorf("replay: timer.minReady: build plan: %w", err)
	}
	if plan.MinReadySeconds <= 0 {
		return "", fmt.Errorf("replay: timer.minReady: spec.minReadySeconds is not set, so no Ready window runs")
	}
	pods, err := query.ListOMENativePodsByName(ctx, d.cli, d.opts.Namespace, d.opts.OwnerName, d.opts.Component, false)
	if err != nil {
		return "", fmt.Errorf("replay: timer.minReady: list pods: %w", err)
	}
	now := d.clock.Now()
	var earliest time.Time
	var name string
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			continue
		}
		available, remaining := podreadiness.IsPodAvailable(pod, plan.MinReadySeconds, now)
		if available || remaining <= 0 {
			continue
		}
		due := now.Add(remaining)
		if earliest.IsZero() || due.Before(earliest) {
			earliest, name = due, pod.Name
		}
	}
	if earliest.IsZero() {
		return "", fmt.Errorf("replay: timer.minReady: no Ready pod is inside its minReadySeconds window, so no window is running")
	}
	detail, err := d.advanceOnto("timer.minReady", earliest, ev)
	if err != nil {
		return "", err
	}
	return "pod=" + name + " " + detail, nil
}

// applyExpectationsTTL advances the clock onto the instant the engine stops
// waiting for a pod create or delete it issued but never saw land: the
// deadline its expectation cache stamped when it recorded the write, which
// is the pass's clock reading plus the cache's own time-to-live. The cache
// keeps both to itself and reads them through one method, Satisfied, so the
// driver asks that reader: which Instances it is still waiting on, with
// the clock rewound to the run's start so the read moves nothing, and then,
// at each pass instant plus the time-to-live in order, which of them it has
// stopped waiting on. The first instant it has is the deadline, and the
// cache drops the expectation there exactly as it would under the engine's
// own read. Satisfied reads strictly after the deadline, so the slack is
// positive.
func applyExpectationsTTL(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	slack, err := ParseDuration("timer.expectationsTTL.slack", ev.Args.Slack)
	if err != nil {
		return "", err
	}
	if ev.Args.Slack == "" || slack <= 0 {
		return "", fmt.Errorf("replay: timer.expectationsTTL needs a positive slack: the engine stops waiting strictly after the deadline, and how far past it the pass runs is the scenario's choice")
	}
	indices, err := d.instanceIndices(ctx)
	if err != nil {
		return "", err
	}
	now := d.clock.Now()
	d.clock.SetTime(d.opts.Start)
	var waiting []int32
	for _, idx := range indices {
		if !d.expectations.Satisfied(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, idx) {
			waiting = append(waiting, idx)
		}
	}
	d.clock.SetTime(now)
	if len(waiting) == 0 {
		return "", fmt.Errorf("replay: timer.expectationsTTL: no pod create or delete is unobserved, so the engine waits for nothing and no expectation clock runs")
	}
	ttl, err := d.expectationsTTL()
	if err != nil {
		return "", err
	}
	for _, stamp := range d.passClocks {
		deadline := stamp.Add(ttl)
		d.clock.SetTime(deadline.Add(time.Nanosecond))
		elapsed := false
		for _, idx := range waiting {
			if d.expectations.Satisfied(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, idx) {
				elapsed = true
			}
		}
		d.clock.SetTime(now)
		if !elapsed {
			continue
		}
		detail, err := d.advanceOnto("timer.expectationsTTL", deadline, ev)
		if err != nil {
			return "", err
		}
		return "waiting=" + joinIndices(waiting) + " " + detail, nil
	}
	return "", fmt.Errorf("replay: timer.expectationsTTL: the engine is waiting on Instance(s) %s but no pass recorded the expectation", joinIndices(waiting))
}

// expectationsTTL is how long the engine's expectation cache waits for an
// unobserved create or delete before it reads the expectation as satisfied.
// The cache keeps that duration to itself and exposes one reader, so the
// driver records one expectation on a scratch cache and finds the instant
// that reader stops waiting: doubling the wait until it has, then halving
// the gap down to the nanosecond. The result is the deadline itself, the
// last instant the cache still waits.
func (d *driver) expectationsTTL() (time.Duration, error) {
	if d.ttl > 0 {
		return d.ttl, nil
	}
	waits := func(after time.Duration) bool {
		clk := clocktesting.NewFakeClock(d.opts.Start)
		cache := types.NewExpectationsWithClock(clk)
		cache.ExpectDeletes(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, 0, 1)
		clk.SetTime(d.opts.Start.Add(after))
		return !cache.Satisfied(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, 0)
	}
	lo, hi := time.Duration(0), time.Nanosecond
	for waits(hi) {
		if hi > math.MaxInt64/2 {
			return 0, fmt.Errorf("replay: timer.expectationsTTL: the expectation cache never stops waiting")
		}
		lo, hi = hi, 2*hi
	}
	for hi-lo > time.Nanosecond {
		mid := lo + (hi-lo)/2
		if waits(mid) {
			lo = mid
		} else {
			hi = mid
		}
	}
	d.ttl = lo
	return d.ttl, nil
}

// instanceIndices is every Instance index the run knows: the rows the
// owner carries and the pods the cluster holds, in ascending order.
func (d *driver) instanceIndices(ctx context.Context) ([]int32, error) {
	seen := map[int32]bool{}
	for _, row := range d.store.Rows() {
		seen[row.Index] = true
	}
	byIndex, err := d.podsByInstanceFrom(ctx, d.cli)
	if err != nil {
		return nil, err
	}
	for idx := range byIndex {
		seen[idx] = true
	}
	out := make([]int32, 0, len(seen))
	for idx := range seen {
		out = append(out, idx)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func joinIndices(indices []int32) string {
	parts := make([]string, 0, len(indices))
	for _, idx := range indices {
		parts = append(parts, fmt.Sprint(idx))
	}
	return strings.Join(parts, ",")
}

// applyStuckPodGrace advances the clock onto the earliest instant at which
// a pod wedged in a terminal waiting reason has held it for the configured
// stuck-pod grace. The deadline is the start of the pod's own waiting
// episode (evidence.WaitingEpisodeStart) plus the configured grace, so the
// scenario names neither.
func applyStuckPodGrace(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	grace, err := ParseDuration("config.stuckPodGrace", d.cfg.StuckPodGrace)
	if err != nil {
		return "", err
	}
	if grace <= 0 {
		return "", fmt.Errorf("replay: timer.stuckPodGrace: config.stuckPodGrace is not set, so no grace elapses")
	}
	pods, err := query.ListOMENativePodsByName(ctx, d.cli, d.opts.Namespace, d.opts.OwnerName, d.opts.Component, false)
	if err != nil {
		return "", fmt.Errorf("replay: timer.stuckPodGrace: list pods: %w", err)
	}
	var earliest time.Time
	for _, pod := range pods {
		since := evidence.WaitingEpisodeStart(pod)
		if !waitingTerminally(pod) || since.IsZero() {
			continue
		}
		due := since.Add(grace)
		if earliest.IsZero() || due.Before(earliest) {
			earliest = due
		}
	}
	if earliest.IsZero() {
		return "", fmt.Errorf("replay: timer.stuckPodGrace: no pod holds a terminal waiting reason, so no grace is running")
	}
	return d.advanceOnto("timer.stuckPodGrace", earliest, ev)
}

// applyRetryAt advances the clock onto the earliest RetryBlock retry
// instant the owner carries.
func applyRetryAt(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	var earliest time.Time
	for _, block := range d.store.RetryBlocks() {
		if block.NextRetryAt == nil || block.NextRetryAt.IsZero() {
			continue
		}
		if earliest.IsZero() || block.NextRetryAt.Time.Before(earliest) {
			earliest = block.NextRetryAt.Time
		}
	}
	if earliest.IsZero() {
		return "", fmt.Errorf("replay: timer.retryAt: no RetryBlock carries a nextRetryAt")
	}
	return d.advanceOnto("timer.retryAt", earliest, ev)
}

// applyRepairRetry advances the clock onto the earliest instant a repair
// parked at Failed may re-arm: the recorded failure plus the configured
// ladder's delay for its next attempt.
func applyRepairRetry(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	policy, err := retryPolicyOf("config.updateRetry", d.cfg.UpdateRetry)
	if err != nil {
		return "", err
	}
	if policy == nil {
		return "", fmt.Errorf("replay: timer.repairRetry: config.updateRetry is not set, so no retry ladder runs")
	}
	input := types.ReconcileInput{UpdateRetryPolicy: policy, Clock: d.clock}
	var earliest time.Time
	for _, row := range d.store.Rows() {
		row := row
		at, owed := workloadops.RepairRetryAt(input, &row)
		if !owed {
			continue
		}
		if earliest.IsZero() || at.Before(earliest) {
			earliest = at
		}
	}
	if earliest.IsZero() {
		return "", fmt.Errorf("replay: timer.repairRetry: no repair parked at Failed owes a re-arm")
	}
	return d.advanceOnto("timer.repairRetry", earliest, ev)
}

// applyMigrationDeadline advances the clock onto the earliest deadline a
// non-terminal migration record carries. The record's Deadline is the
// migration timeout authority — distinct from the Instance operation
// deadline stamped on the same rows, which the migrate pin makes the
// escalation skip.
func applyMigrationDeadline(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	var earliest time.Time
	for _, record := range d.migrations {
		if record.Phase.Terminal() || record.Deadline.IsZero() {
			continue
		}
		if earliest.IsZero() || record.Deadline.Time.Before(earliest) {
			earliest = record.Deadline.Time
		}
	}
	if earliest.IsZero() {
		return "", fmt.Errorf("replay: timer.migrationDeadline: no in-flight migration record carries a deadline")
	}
	return d.advanceOnto("timer.migrationDeadline", earliest, ev)
}

// applyForceDelete advances the clock onto the earliest instant at which
// one half of the force-delete predicate holds, read off the same fields
// the engine classifies on so the scenario restates neither: the
// overdueSlack variant is a Terminating pod past its own deletion deadline
// plus config.forceDelete.overdueSlack; the nodeUnreachable variant is a
// bound pod's node unreachable, by taint or by NodeReady, for
// config.forceDelete.nodeUnreachableThreshold.
func applyForceDelete(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if d.cfg.ForceDelete == nil {
		return "", fmt.Errorf("replay: timer.forceDelete: config.forceDelete is not set, so no force-delete clock runs")
	}
	pods, err := query.ListOMENativePodsByName(ctx, d.cli, d.opts.Namespace, d.opts.OwnerName, d.opts.Component, false)
	if err != nil {
		return "", fmt.Errorf("replay: timer.forceDelete: list pods: %w", err)
	}
	switch ev.Variant {
	case "nodeUnreachable":
		threshold, err := ParseDuration("config.forceDelete.nodeUnreachableThreshold", d.cfg.ForceDelete.NodeUnreachableThreshold)
		if err != nil {
			return "", err
		}
		earliest, err := d.earliestNodeEvidence(ctx, pods, threshold)
		if err != nil {
			return "", err
		}
		if earliest.IsZero() {
			return "", fmt.Errorf("replay: timer.forceDelete[nodeUnreachable]: no bound pod sits on a node with unreachable evidence, so no threshold is running")
		}
		return d.advanceOnto("timer.forceDelete[nodeUnreachable]", earliest, ev)
	case "", "overdueSlack":
		slack, err := ParseDuration("config.forceDelete.overdueSlack", d.cfg.ForceDelete.OverdueSlack)
		if err != nil {
			return "", err
		}
		var earliest time.Time
		for _, pod := range pods {
			if pod.DeletionTimestamp == nil {
				continue
			}
			due := pod.DeletionTimestamp.Add(slack)
			if earliest.IsZero() || due.Before(earliest) {
				earliest = due
			}
		}
		if earliest.IsZero() {
			return "", fmt.Errorf("replay: timer.forceDelete: no pod is Terminating, so no overdue clock is running")
		}
		return d.advanceOnto("timer.forceDelete", earliest, ev)
	}
	return "", fmt.Errorf("replay: timer.forceDelete[%s] is not a variant the driver resolves", ev.Variant)
}

// earliestNodeEvidence resolves, over the nodes the pods are bound to, the
// earliest instant the node-death evidence becomes actionable: the
// unreachable taint's TimeAdded or the NodeReady transition plus the
// threshold, exactly the instants the evidence ages from. A node the
// cluster does not hold is gone already and runs no clock.
func (d *driver) earliestNodeEvidence(ctx context.Context, pods []*corev1.Pod, threshold time.Duration) (time.Time, error) {
	var earliest time.Time
	seen := map[string]bool{}
	for _, pod := range pods {
		nodeName := pod.Spec.NodeName
		if nodeName == "" || seen[nodeName] {
			continue
		}
		seen[nodeName] = true
		node := &corev1.Node{}
		if err := d.cli.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return time.Time{}, fmt.Errorf("replay: get node %s: %w", nodeName, err)
		}
		if _, ready := nodeutil.GetNodeCondition(&node.Status, corev1.NodeReady); ready != nil && ready.Status == corev1.ConditionTrue {
			continue
		}
		consider := func(at time.Time) {
			due := at.Add(threshold)
			if earliest.IsZero() || due.Before(earliest) {
				earliest = due
			}
		}
		for _, taint := range node.Spec.Taints {
			if taint.Key == corev1.TaintNodeUnreachable && taint.TimeAdded != nil {
				consider(taint.TimeAdded.Time)
			}
		}
		for _, cond := range node.Status.Conditions {
			if cond.Type == corev1.NodeReady && cond.Status != corev1.ConditionTrue {
				consider(cond.LastTransitionTime.Time)
			}
		}
	}
	return earliest, nil
}

// waitingTerminally reports whether any of a pod's containers is parked in
// a waiting state it cannot get itself out of (types.IsTerminalWaiting) —
// the set the stuck-pod grace runs against.
func waitingTerminally(pod *corev1.Pod) bool {
	for _, statuses := range [][]corev1.ContainerStatus{pod.Status.ContainerStatuses, pod.Status.InitContainerStatuses} {
		for _, cs := range statuses {
			if types.IsTerminalWaiting(cs.State.Waiting) {
				return true
			}
		}
	}
	return false
}

// advanceOnto moves the clock onto a deadline the engine's own state
// carries, plus the slack the scenario names. Every timer event works this
// way: a deterministic harness can only express a timer as a clock move,
// and how far past a deadline an observation lands is a property of the
// scenario rather than a default the harness is entitled to invent — so the
// duration never has to be spelled out in the timeline, and a config change
// moves the deadline without rewriting the scenario.
func (d *driver) advanceOnto(event string, deadline time.Time, ev TimelineEvent) (string, error) {
	if ev.Args.Slack == "" {
		return "", fmt.Errorf("replay: %s needs a slack: how far past the deadline the pass observes it is the scenario's choice", event)
	}
	slack, err := ParseDuration(event+".slack", ev.Args.Slack)
	if err != nil {
		return "", err
	}
	target := deadline.Add(slack)
	if target.Before(d.clock.Now()) {
		return "already-elapsed", nil
	}
	d.clock.SetTime(target)
	return "to=" + d.norm.at(target), nil
}

func podImage(pod *corev1.Pod, container string) string {
	for _, c := range pod.Spec.Containers {
		if c.Name == container {
			return c.Image
		}
	}
	return ""
}
