package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// updateDrainKey identifies an in-place or recreate Update writer
// against a specific Instance materialization. Same key on Add and
// Remove so an in-place flow ends with the gate flipping back True.
func updateDrainKey(idx int32, incarnation int64) string {
	return strconv.Itoa(int(idx)) + "-" + strconv.FormatInt(incarnation, 10)
}

// UpdateRequeueInterval is the wait between passes while an Update is
// in flight, from the operator's lifecycle.requeue.operation. Exported
// so the dispatcher's requeue cadence stays in lockstep with the
// per-Instance state machine. Zero means unconfigured: the caller
// requeues on the controller's rate-limited backoff instead.
func UpdateRequeueInterval(input workload.ReconcileInput) time.Duration {
	return input.Requeue.Operation
}

// surgeWindowApplies reports whether the minReadySeconds window still gates a
// surge: the Operation has not advanced past Step=Surge, so the source is in
// rotation and the replacement's Ready age decides when it may leave. Past
// that step the source is already draining, and a replacement that flaps
// Ready must not hold the drained source out of service for another window.
// drainAdmitted asks the adapter's DrainGate whether the source pods may
// leave rotation now that their replacement serves. A denial keeps the
// source at Step=Surge for this pass and records the hold; the next pass
// asks again. No gate means the drain proceeds.
func drainAdmitted(input workload.ReconcileInput, sourcePods []*corev1.Pod, target string) bool {
	if input.DrainGate == nil {
		return true
	}
	names := make([]string, 0, len(sourcePods))
	for _, pod := range sourcePods {
		if pod != nil && pod.DeletionTimestamp == nil {
			names = append(names, pod.Name)
		}
	}
	allowed, gate, reason := input.DrainGate(names)
	if allowed {
		return true
	}
	input.DrainHolds.Observe(workload.RolloutHold{Gate: gate, Reason: reason, Target: target})
	return false
}

// replacementKeptForPairing asks the adapter's DrainGate whether a surge
// replacement in rotation may leave it, when the roll target has moved past
// the revision the surge is pinned to. A Pairing hold keeps it: the other
// pairing Component's serving pods pair with it, and the hold says what
// they would lose. Any other answer, or no gate, lets the abandon withdraw
// it. A replacement never marked serving is not in rotation and is not
// asked about.
func replacementKeptForPairing(input workload.ReconcileInput, replacement []*corev1.Pod) (string, bool) {
	if input.DrainGate == nil {
		return "", false
	}
	names := make([]string, 0, len(replacement))
	for _, pod := range replacement {
		if pod != nil && pod.DeletionTimestamp == nil && podreadiness.IsServing(pod) {
			names = append(names, pod.Name)
		}
	}
	if len(names) == 0 {
		return "", false
	}
	allowed, gate, reason := input.DrainGate(names)
	if allowed || gate != workload.RolloutHoldGatePairing {
		return "", false
	}
	return reason, true
}

// recordSurgeKeptForPairing says once, as the old pod leaves rotation, why
// a surge finishes onto a revision the roll target has moved past.
func recordSurgeKeptForPairing(deps workload.Deps, input workload.ReconcileInput, idx int32, pinned, target, reason string) {
	workload.RecordNormal(deps.Recorder, workload.EventTarget(input), workload.EventReasonSurgeKeptForPairing,
		"OMENative %s keeps its serving replacement on withdrawn revision %s in rotation, promotes to that revision, and only then rolls toward %s: %s",
		workload.InstanceKey(input.Key.Component, idx), pinned, target, reason)
}

// admittedInPlaceRevision is the revision an open in-place attempt finishes
// on when the roll target has moved to a revision of another pairing
// protocol while a pod of the Instance serves: the revision the attempt
// opened with, which the coordination gate admitted the patch onto, with
// its stored pod template. The pod keeps the protocol its partners serve,
// and the newer protocol is the next start, which the gate admits once a
// partner serves it. nil when the attempt follows the target as any other
// retarget does: no in-place attempt is open, the attempt opened on the
// target, the pod set is out of rotation, either revision names no
// protocol or both name the same one, or the attempt's revision is gone.
func admittedInPlaceRevision(ctx context.Context, reads client.Reader, input workload.ReconcileInput, observed *workload.InstanceStatus, target *appsv1.ControllerRevision, pods []*corev1.Pod) (*appsv1.ControllerRevision, *corev1.PodSpec, error) {
	if workload.StateOf(observed) != workload.StateUpdateInPlace {
		return nil, nil, nil
	}
	opened := observed.Operation.TargetRevision
	if opened == "" || opened == target.Name || status.CountServingPods(pods) == 0 {
		return nil, nil, nil
	}
	cr := &appsv1.ControllerRevision{}
	if err := reads.Get(ctx, client.ObjectKey{Namespace: input.Key.Namespace, Name: opened}, cr); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil, nil
		}
		return nil, nil, fmt.Errorf("get ControllerRevision %s: %w", opened, err)
	}
	admitted, newer := revision.PairingProtocolFromRevision(cr), revision.PairingProtocolFromRevision(target)
	if admitted == "" || newer == "" || admitted == newer {
		return nil, nil, nil
	}
	payload, err := loadControllerRevisionPayload(cr)
	if err != nil {
		return nil, nil, err
	}
	if payload == nil || payload.PodSpec == nil {
		return nil, nil, nil
	}
	return cr, payload.PodSpec, nil
}

// recordInPlaceKeptForPairing says once, as the Instance promotes, why an
// in-place attempt finished onto a revision the roll target has moved past.
func recordInPlaceKeptForPairing(deps workload.Deps, input workload.ReconcileInput, idx int32, admitted, target *appsv1.ControllerRevision) {
	workload.RecordNormal(deps.Recorder, workload.EventTarget(input), workload.EventReasonInPlaceKeptForPairing,
		"OMENative %s keeps its pod on revision %s, whose pairing protocol %q the coordination gate admitted the patch onto, promotes to that revision, and only then rolls toward %s on pairing protocol %q",
		workload.InstanceKey(input.Key.Component, idx), admitted.Name, revision.PairingProtocolFromRevision(admitted), target.Name, revision.PairingProtocolFromRevision(target))
}

func surgeWindowApplies(s *workload.InstanceStatus) bool {
	return s == nil || s.Operation == nil || s.Operation.Step == workload.UpdateStepSurge
}

// abandonedReplacementDeleteOptions bounds the termination grace of a
// replacement the rollout abandons before it ever carried the serving
// gate: it has never been in rotation and owes no in-flight work, so
// waiting out its own grace would only hold its surge slot, and with it
// the budget, against the revision that supersedes it. A pod that has
// carried the gate in either direction, and an unconfigured bound, keep
// the pod's own grace.
func abandonedReplacementDeleteOptions(input workload.ReconcileInput, pod *corev1.Pod) []client.DeleteOption {
	if input.AbandonedReplacementGrace <= 0 || podHasServingCondition(pod) {
		return nil
	}
	seconds := int64(math.Ceil(input.AbandonedReplacementGrace.Seconds()))
	return []client.DeleteOption{client.GracePeriodSeconds(seconds)}
}

// podHasServingCondition reports whether any writer has set the serving
// gate on the pod. The renderer only declares the gate on the spec; the
// condition appears the first time the rollout marks the pod serving or
// holds it out of rotation, so its absence proves the pod never served.
func podHasServingCondition(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == podreadiness.ConditionType {
			return true
		}
	}
	return false
}

// Update drives one Instance toward the target ControllerRevision.
// Mode is chosen per Instance:
//
//   - RecreatePod: always drain + delete + recreate at bumped
//     Incarnation.
//   - InPlaceIfPossible: image-patch when the diff is container images
//     only; otherwise fall through to recreate.
//   - InPlaceOnly: image-patch when eligible; error otherwise.
//
// Under either in-place strategy, a recreate already in flight on the
// Instance completes as a recreate whatever the diff against the target
// now says (recreateInFlight).
//
// done=true once Phase=Ready with RunningRevision=target.Name.
//
// Self-lists the Component's pods (cached) then filters to this Instance.
// The dispatcher's per-reconcile update pass instead calls UpdateWithPods
// after a single cached List + bucket, so a Component with N Instances
// costs one List per reconcile instead of N.
func Update(ctx context.Context, deps workload.Deps, input workload.ReconcileInput, plan workload.ComponentPlan, inst workload.InstancePlan, target *appsv1.ControllerRevision, targetSpec *corev1.PodSpec) (bool, error) {
	if deps.Client == nil {
		return false, fmt.Errorf("Update: nil client")
	}
	pods, err := query.ListOMENativePodsByName(ctx, deps.Client, input.Key.Namespace, input.Key.OwnerName, plan.Component, true)
	if err != nil {
		return false, fmt.Errorf("Update: list pods (instance=%d): %w", inst.Index, err)
	}
	return UpdateWithPods(ctx, deps, input, plan, inst, target, targetSpec, filterPodsByInstance(pods, inst.Index))
}

// UpdateWithPods is Update with this Instance's pods supplied by the
// caller — the dispatcher does a single per-Component cached List + bucket
// once per reconcile and threads each Instance's slice here, instead of
// one cached List per Instance. instancePods must already be filtered to
// inst.Index. Semantics are identical to Update; only the read source
// differs.
func UpdateWithPods(ctx context.Context, deps workload.Deps, input workload.ReconcileInput, plan workload.ComponentPlan, inst workload.InstancePlan, target *appsv1.ControllerRevision, targetSpec *corev1.PodSpec, instancePods []*corev1.Pod) (bool, error) {
	if deps.Client == nil {
		return false, fmt.Errorf("Update: nil client")
	}
	if target == nil || targetSpec == nil {
		return false, fmt.Errorf("Update: nil target revision or spec (instance=%d)", inst.Index)
	}

	pods := instancePods

	// Every update mode below, the surge machine included, tears pods down
	// and then waits for them to go away. On a dead node that wait never
	// ends, so clear the ones the force-delete policy proves are
	// unrecoverable before any mode runs.
	if err := escalateStuckTerminatingPods(ctx, deps, input, pods, inst.Index); err != nil {
		return false, fmt.Errorf("Update: force-delete stuck-Terminating pods (instance=%d): %w", inst.Index, err)
	}

	// UpdateStrategy is not part of the revision payload, so a strategy edit
	// retargets nothing — and every mode leaves state the others cannot see:
	// a patch already applied to a live pod, a second pod at the alternate
	// ordinal slot, a drain hold released only by the source's deletion.
	// An attempt therefore runs to its end on the mechanism it opened with,
	// and the edit reaches this Instance at its next admitted attempt.
	observed := input.ObservedState.Instance(inst.Index)
	plan.UpdateStrategy.Type = effectiveUpdateStrategy(observed, plan.UpdateStrategy.Type)

	// A surge-owned status resumes on the surge machine whatever the plan
	// says: it holds the ordinal slot and the source's drain hold, which no
	// other mode knows how to release.
	if isSurgeOwnedStatus(observed) {
		return surgeUpdate(ctx, deps, input, plan, inst, target, pods)
	}

	// An in-place attempt the coordination gate admitted onto one pairing
	// protocol finishes on the revision it opened with while its pod
	// serves, even when the roll target has moved on to another protocol
	// (admittedInPlaceRevision): the pod keeps the protocol its partners
	// serve, and the newer protocol is the next start, which the gate
	// admits once a partner serves it.
	rollTarget := target
	admitted, admittedSpec, err := admittedInPlaceRevision(ctx, deps.Reader(), input, observed, target, pods)
	if err != nil {
		return false, fmt.Errorf("Update: resolve the revision the in-place attempt opened with (instance=%d): %w", inst.Index, err)
	}
	if admitted != nil {
		target, targetSpec = admitted, admittedSpec
	}

	// Eligibility compares against the recorded running revision, NOT the
	// live pod. Live pods carry apiserver-defaulted fields and Render
	// overlays (hostname/subdomain/serving gate); byte-comparing those
	// against the freshly-rendered target would always declare ineligible.
	// The recorded revision's PodSpec is the pre-defaulted canonical form
	// the target hashes against.
	runningSpec, err := loadRunningRevisionPodSpec(ctx, deps.Reader(), input, inst.Index)
	if err != nil {
		return false, fmt.Errorf("Update: load running revision (instance=%d): %w", inst.Index, err)
	}

	multiPod := inst.TotalPods() > 1
	// Strategy on the plan is the workload-mirror UpdateStrategyType;
	// the chooser compares against the workload constants directly. It is
	// the attempt's pinned strategy once one is in flight.
	strategy := plan.UpdateStrategy.Type
	var mode updateMode
	if inPlaceStrategy(strategy) && recreateInFlight(observed) {
		// The rebuilt pods came from the open attempt's revision. Comparing
		// the recorded running revision with the target cannot tell whether
		// those pods can take a patch.
		mode = updateModeRecreate
	} else {
		mode, err = chooseUpdateModeForInstance(strategy, runningSpec, targetSpec, multiPod)
		if err != nil {
			// InPlaceOnly + ineligible diff is the only error path here.
			workload.RecordWarning(deps.Recorder, workload.EventTarget(input), workload.EventReasonInPlaceUpdateNotPossible,
				"OMENative %s rejected update: %v",
				workload.InstanceKey(input.Key.Component, inst.Index), err)
			return false, fmt.Errorf("choose update mode (instance=%d): %w", inst.Index, err)
		}
	}

	// A surge keeps the serving source in rotation while its replacement
	// comes up. An Instance that was never promoted has no such source, and
	// a surge beside the pod set its disposed attempt left behind would only
	// add a second replacement; its re-drive rebuilds the set in place. The
	// recreate stamp pins that mechanism on the attempt.
	if mode == updateModeSurge && SurgeHasNoSource(observed) {
		mode = updateModeRecreate
		plan.UpdateStrategy.Type = workload.UpdateStrategyRecreatePod
	}

	// InPlaceIfPossible patches where the patch can do the work. A step
	// that replaces no container cannot bring a pod that fails readiness
	// back into rotation, so over a pod set dark on readiness the roll
	// replaces the set at the target; a patch already in flight moves to
	// the Drain step on the same operation, as it does when its pod is lost.
	if mode == updateModeInPlace && strategy == workload.UpdateStrategyInPlaceIfPossible &&
		InPlaceCannotRestore(runningSpec, targetSpec, pods, input.Now(), input.StuckPodGrace) {
		if _, err := status.StampRecreateFromInPlace(ctx, input, inst.Index, target.Name); err != nil {
			return false, fmt.Errorf("re-resolve in-place roll over a dark pod set to recreate (instance=%d): %w", inst.Index, err)
		}
		workload.RecordWarning(deps.Recorder, workload.EventTarget(input), workload.EventReasonInPlaceUpdateNotPossible,
			"OMENative %s has failed readiness for the stuck-pod grace and the in-place update to revision %s replaces no container; recreating instead",
			workload.InstanceKey(input.Key.Component, inst.Index), target.Name)
		mode = updateModeRecreate
		plan.UpdateStrategy.Type = workload.UpdateStrategyRecreatePod
	}

	// Status stamping is per-mode: recreate bumps Incarnation atomically
	// with the Updating transition; in-place must NOT bump (same
	// materialization); surge advances ActiveOrdinal (single-pod) or
	// promotes the surge index (gang) on completion.
	switch mode {
	case updateModeInPlace:
		done, err := inPlaceUpdate(ctx, deps, input, plan, inst, target, targetSpec, pods)
		if err != nil || admitted == nil {
			return done, err
		}
		// The promote onto the admitted revision is not the roll's end: the
		// next pass starts toward the roll target through the gate.
		if done {
			recordInPlaceKeptForPairing(deps, input, inst.Index, admitted, rollTarget)
		}
		return false, nil
	case updateModeRecreate:
		return recreateUpdate(ctx, deps, input, plan, inst, target, pods)
	case updateModeSurge:
		return surgeUpdate(ctx, deps, input, plan, inst, target, pods)
	}
	return false, fmt.Errorf("update mode unknown (instance=%d)", inst.Index)
}

// filterPodsByInstance drops pods whose ome.io/instance-index label
// doesn't match idx.
func filterPodsByInstance(pods []*corev1.Pod, idx int32) []*corev1.Pod {
	out := make([]*corev1.Pod, 0, len(pods))
	for _, pod := range pods {
		if i, ok := query.InstanceIdxFromLabels(pod); ok && i == idx {
			out = append(out, pod)
		}
	}
	return out
}

// updateMode is the resolved per-Instance dispatch decision.
type updateMode int

const (
	updateModeRecreate updateMode = iota
	updateModeInPlace
	// updateModeSurge runs the SurgeThenDrain rollout — create a new
	// pod at the other ordinal slot, wait Ready, drain + delete the
	// old. Zero-downtime per Instance.
	updateModeSurge
)

// RunningPodSpecFunc loads the PodSpec recorded by an Instance's running
// revision on demand. nil with no error is no recorded baseline.
type RunningPodSpecFunc func() (*corev1.PodSpec, error)

// recreateInFlight reports whether the row carries a recreate attempt: an
// Update on its Drain step, which tears the pod set down and rebuilds it
// at a bumped Incarnation.
func recreateInFlight(s *workload.InstanceStatus) bool {
	return workload.StateOf(s) == workload.StateUpdateDrain
}

// inPlaceStrategy reports whether strategy is one of the two that patch
// pods where they run and resolve a recreate from the diff instead.
func inPlaceStrategy(strategy workload.UpdateStrategyType) bool {
	return strategy == workload.UpdateStrategyInPlaceIfPossible || strategy == workload.UpdateStrategyInPlaceOnly
}

// SurgeHasNoSource reports whether a fresh start on the row has nothing a
// surge could keep in rotation: the Instance was never promoted, so no pod
// of its is a serving source, and the attempt that built its pod set has
// ended, disposed, kept as the Create the gang verdict ended, or stopped
// at UpdateStepParked. Such a start runs as a recreate under every
// strategy, so the update pass reads it here to consult the admission
// gate for a rebuild rather than a surge. A kept surge operation is the
// surge machine's own continuation; a stopped one claims nothing, and the
// start over it replaces the set it left in place.
func SurgeHasNoSource(s *workload.InstanceStatus) bool {
	if s == nil || s.RunningRevision != "" || s.Phase != workload.InstancePhaseFailed {
		return false
	}
	return s.Operation == nil || s.Operation.Type == workload.InstanceOperationCreate || workload.OperationParked(s.Operation)
}

// InPlaceFallsBackToRecreate reports whether an in-place strategy runs as
// a recreate on this Instance. A multi-pod Instance always rebuilds under
// either in-place variant: inPlaceEligible compares only the leader's
// PodSpec, so a worker-only image bump patched in place would leave the
// workers on the old image (split-brain). A single-pod InPlaceIfPossible
// start rebuilds when its diff against the running revision's PodSpec
// exceeds regular-container images, or when no baseline is recorded; the
// running PodSpec is loaded only for that case. InPlaceOnly's strict
// rejection of such a diff on a single-pod Instance is not a fallback:
// nothing starts. The update pass reads this ahead of the coordination
// gate consult, since a fallback recreate takes capacity out of rotation
// the way any drain-first start does.
func InPlaceFallsBackToRecreate(strategy workload.UpdateStrategyType, multiPod bool, target *corev1.PodSpec, running RunningPodSpecFunc) (bool, error) {
	switch strategy {
	case workload.UpdateStrategyInPlaceOnly:
		return multiPod, nil
	case workload.UpdateStrategyInPlaceIfPossible:
		if multiPod {
			return true, nil
		}
		runningSpec, err := running()
		if err != nil {
			return false, err
		}
		return !inPlaceEligible(runningSpec, target), nil
	}
	return false, nil
}

// InPlaceCannotRestore reports whether an in-place step has nothing that
// could return the Instance's pods to rotation: its diff against the
// running revision replaces no container, every live pod already runs the
// target images, and the pod set is dark on its kubelet readiness
// (evidence.PodSetDarkOnReadiness). Such a patch leaves readiness exactly
// as it found it, so the step could only wait out its deadline; the roll
// replaces the set at the target instead, as it does when the pod is gone.
func InPlaceCannotRestore(running, target *corev1.PodSpec, pods []*corev1.Pod, now time.Time, grace time.Duration) bool {
	if target == nil || len(evidence.ChangedContainerImages(running, target)) > 0 {
		return false
	}
	for _, pod := range pods {
		if len(imagePatchTargets(pod, target)) > 0 {
			return false
		}
	}
	return evidence.PodSetDarkOnReadiness(pods, now, grace)
}

// chooseUpdateModeForInstance is chooseUpdateMode with the fallback rule
// layered on top: an in-place strategy routes to recreate wherever
// InPlaceFallsBackToRecreate says it rebuilds. SurgeThenDrain keeps
// updateModeSurge for gangs — surgeUpdate performs a per-gang index surge
// (a whole replacement gang at a fresh instance index, gang-scheduled via
// its own PodGroup, then the source gang is drained). RecreatePod is
// already recreate; multiPod has no additional effect on it.
func chooseUpdateModeForInstance(strategy workload.UpdateStrategyType, running, target *corev1.PodSpec, multiPod bool) (updateMode, error) {
	fallback, err := InPlaceFallsBackToRecreate(strategy, multiPod, target, func() (*corev1.PodSpec, error) { return running, nil })
	if err != nil {
		return 0, err
	}
	if fallback {
		return updateModeRecreate, nil
	}
	return chooseUpdateMode(strategy, running, target)
}

// chooseUpdateMode resolves strategy + eligibility into a mode. nil
// running spec is treated as ineligible, forcing recreate from a
// known baseline. InPlaceOnly + ineligible returns an error.
// Pod-count-agnostic; production callers route through
// chooseUpdateModeForInstance.
func chooseUpdateMode(strategy workload.UpdateStrategyType, running, target *corev1.PodSpec) (updateMode, error) {
	eligible := inPlaceEligible(running, target)
	switch strategy {
	case workload.UpdateStrategySurgeThenDrain:
		return updateModeSurge, nil
	case workload.UpdateStrategyRecreatePod:
		return updateModeRecreate, nil
	case workload.UpdateStrategyInPlaceOnly:
		if !eligible {
			return 0, fmt.Errorf("InPlaceOnly strategy but diff exceeds container images")
		}
		return updateModeInPlace, nil
	case workload.UpdateStrategyInPlaceIfPossible:
		if eligible {
			return updateModeInPlace, nil
		}
		return updateModeRecreate, nil
	case "":
		// An unset type runs as SurgeThenDrain, the same reading
		// BuildPlan applies.
		return updateModeSurge, nil
	default:
		return 0, fmt.Errorf("unknown UpdateStrategy.Type %q", strategy)
	}
}

// inPlaceEligible reports whether the diff is regular-container images
// only. Both sides are stripped of regular-container images then
// byte-compared; init images are preserved so an init-image diff routes
// to recreate (kubelet can't re-run init containers after an image patch).
// nil on either side returns false — can't prove image-only.
func inPlaceEligible(running, target *corev1.PodSpec) bool {
	if running == nil || target == nil {
		return false
	}
	runningStripped, err := podSpecWithoutImages(running)
	if err != nil {
		return false
	}
	targetStripped, err := podSpecWithoutImages(target)
	if err != nil {
		return false
	}
	return string(runningStripped) == string(targetStripped)
}

// loadRunningRevisionPodSpec returns the PodSpec from the CR named by
// InstanceStatus.RunningRevision. Returns (nil, nil) when no status
// exists, no RunningRevision is recorded, or the CR is gone — callers
// treat that as no baseline and route to recreate.
func loadRunningRevisionPodSpec(ctx context.Context, reads client.Reader, input workload.ReconcileInput, idx int32) (*corev1.PodSpec, error) {
	payload, err := loadRunningRevisionPayload(ctx, reads, input, idx)
	if err != nil || payload == nil {
		return nil, err
	}
	return payload.PodSpec, nil
}

// loadRunningRevisionPayload returns the full revision.DataPayload
// (PodSpec + PodMeta + WorkerPodSpec). Used by inPlaceUpdate's
// metadata-reconciliation pass.
func loadRunningRevisionPayload(ctx context.Context, reads client.Reader, input workload.ReconcileInput, idx int32) (*revision.DataPayload, error) {
	s := input.ObservedState.Instance(idx)
	if s == nil || s.RunningRevision == "" {
		return nil, nil
	}
	return loadRevisionPayload(ctx, reads, input.Key.Namespace, s.RunningRevision)
}

// RevisionPodSpec returns the PodSpec the named ControllerRevision records,
// read through reads: the baseline a single-pod in-place start's diff is
// judged against. (nil, nil) when the revision is gone — no baseline,
// which the mode choice reads as a recreate.
func RevisionPodSpec(ctx context.Context, reads client.Reader, namespace, name string) (*corev1.PodSpec, error) {
	payload, err := loadRevisionPayload(ctx, reads, namespace, name)
	if err != nil || payload == nil {
		return nil, err
	}
	return payload.PodSpec, nil
}

// RevisionNumber returns the number of the named ControllerRevision, read
// through reads. The revisions of one workload are numbered in the order
// they were minted (revision.EnsureControllerRevision), so a smaller
// number is an older revision. found is false when the revision is gone.
func RevisionNumber(ctx context.Context, reads client.Reader, namespace, name string) (number int64, found bool, err error) {
	cr := &appsv1.ControllerRevision{}
	if err := reads.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, cr); err != nil {
		if apierrors.IsNotFound(err) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("get CR %s: %w", name, err)
	}
	return cr.Revision, true, nil
}

// loadRevisionPayload reads the named ControllerRevision through reads and
// decodes its payload. (nil, nil) when the revision is gone.
func loadRevisionPayload(ctx context.Context, reads client.Reader, namespace, name string) (*revision.DataPayload, error) {
	cr := &appsv1.ControllerRevision{}
	if err := reads.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, cr); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get running CR %s: %w", name, err)
	}
	var payload revision.DataPayload
	if err := json.Unmarshal(cr.Data.Raw, &payload); err != nil {
		return nil, fmt.Errorf("unmarshal running CR %s data: %w", name, err)
	}
	return &payload, nil
}

// loadControllerRevisionPayload unmarshals a CR's raw data into a
// revision.DataPayload. Returns (nil, nil) when the CR is nil or its
// data is empty (benign mid-write edge case).
func loadControllerRevisionPayload(cr *appsv1.ControllerRevision) (*revision.DataPayload, error) {
	if cr == nil || len(cr.Data.Raw) == 0 {
		return nil, nil
	}
	var payload revision.DataPayload
	if err := json.Unmarshal(cr.Data.Raw, &payload); err != nil {
		return nil, fmt.Errorf("unmarshal CR %s data: %w", cr.Name, err)
	}
	return &payload, nil
}

// podSpecWithoutImages returns the JSON form with regular-container
// images stripped; init-container images stay so an init-image-only diff
// fails inPlaceEligible and routes to recreate.
func podSpecWithoutImages(spec *corev1.PodSpec) ([]byte, error) {
	clone := spec.DeepCopy()
	for i := range clone.Containers {
		clone.Containers[i].Image = ""
	}
	return json.Marshal(clone)
}

// DetectUpdateTriggerWithPods fires when the Instance is mid-update, or when
// Phase=Ready and a pod's PodSpec hashes to a non-target revision.
// Creating / Deleting / Restarting / Migrating are not interruptible.
// The Migrate-owned suppression is explicit because a just-promoted
// surge briefly carries RunningRevision=sourceRev while the post-
// promote scale-down pass runs; without the guard the spec push that
// triggered the migration would race the surge promote.
//
// The update pass evaluates the trigger itself through EvaluateUpdateTrigger
// over the pods it already holds and applies the effects in its own order
// (plan_decision.go, pass_update.go). This function is the one-call form,
// the evaluation with its two effects, for a caller that holds a client and
// no selection pass. instancePods are this Instance's pods, read by the
// paths that need them (an empty RunningRevision, and a Failed row claiming
// no verb on its own revision), already filtered to inst.Index; a nil slice
// means "not pre-listed", and the function then lists on the fallback path.
//
// retryAfter > 0 means the trigger was denied by a not-yet-due Backoff
// RetryBlock for the current target; re-evaluate then. 0 otherwise
// (including Held, which has no time bound).
//
// Composition of the pure evaluation (EvaluateUpdateTrigger) with its
// two effects: the fallback self-list and the AdoptRevision backfill
// write (BackfillRunningRevision).
func DetectUpdateTriggerWithPods(ctx context.Context, deps workload.Deps, input workload.ReconcileInput, plan workload.ComponentPlan, inst workload.InstancePlan, target *appsv1.ControllerRevision, instancePods []*corev1.Pod) (trigger bool, retryAfter time.Duration, err error) {
	dec, needPods := evaluateUpdateTriggerFast(input, inst, target)
	if needPods {
		pods := instancePods
		if pods == nil {
			all, err := query.ListOMENativePodsByName(ctx, deps.Client, input.Key.Namespace, input.Key.OwnerName, plan.Component, true)
			if err != nil {
				return false, 0, err
			}
			pods = filterPodsByInstance(all, inst.Index)
		}
		dec = evaluateUpdateTriggerPods(input.ObservedState.Instance(inst.Index), pods, target)
	}
	if dec.AdoptRevision {
		if err := BackfillRunningRevision(ctx, input, inst.Index, target.Name); err != nil {
			return false, 0, err
		}
		return false, 0, nil
	}
	return dec.Trigger, dec.RetryAfter, nil
}

// UpdateTriggerDecision is the pure outcome of the update-trigger
// evaluation for one Instance.
type UpdateTriggerDecision struct {
	// Trigger: the Instance needs the Update op this pass.
	Trigger bool
	// RetryAfter > 0: fresh re-triggering was denied by a not-yet-due
	// Backoff RetryBlock for the current target; re-evaluate then. 0
	// otherwise (including Held, which has no time bound).
	RetryAfter time.Duration
	// RetryBlockDenied: fresh re-triggering was denied by the current
	// target's RetryBlock — Held, an attempt already in flight, or a
	// Backoff not yet due (RetryAfter carries its wake-up).
	RetryBlockDenied bool
	// AdoptRevision: RunningRevision is empty but the Instance's
	// runtime-ready pods already match the target — stamp
	// Ready-on-target (BackfillRunningRevision) so future evaluations
	// take the fast path. The stamp is an EFFECT; the evaluation only
	// selects it.
	AdoptRevision bool
}

// EffectivePartition returns the partition the update pass holds at.
// The projected Pacing.Partition wins when set — it is the rollout-
// control value the composer (a canary step, a plan-gate hold) owns,
// and an explicit 0 there releases every Instance even when the user's
// strategy carries a partition. Otherwise the user's
// RollingUpdate.Partition applies. nil when neither is set.
func EffectivePartition(pacing *workload.WorkloadPacing, ru *workload.RollingUpdate) *int32 {
	if pacing != nil && pacing.Partition != nil {
		return pacing.Partition
	}
	if ru == nil {
		return nil
	}
	return ru.Partition
}

// PartitionHeldIndices is query.PartitionHeldIndices over the plan's
// Instances as this pass observed them: the set of Instance indices the
// effective partition holds on their current revision.
func PartitionHeldIndices(partition *int32, input workload.ReconcileInput, planned []workload.InstancePlan, targetRevName string) map[int32]bool {
	observed := make([]*workload.InstanceStatus, 0, len(planned))
	for _, inst := range planned {
		observed = append(observed, input.ObservedState.Instance(inst.Index))
	}
	return query.PartitionHeldIndices(partition, observed, targetRevName)
}

// EvaluateUpdateTrigger is the pure update-trigger evaluation: no
// client reads, no status writes. instancePods must already be
// filtered to inst.Index (nil is an empty pod set); they are consulted
// only when the status alone does not decide (evaluateUpdateTriggerFast).
// The clock is read through input.Now.
func EvaluateUpdateTrigger(input workload.ReconcileInput, inst workload.InstancePlan, target *appsv1.ControllerRevision, instancePods []*corev1.Pod) UpdateTriggerDecision {
	dec, needPods := evaluateUpdateTriggerFast(input, inst, target)
	if !needPods {
		return dec
	}
	return evaluateUpdateTriggerPods(input.ObservedState.Instance(inst.Index), instancePods, target)
}

// evaluateUpdateTriggerFast runs the status-only portion of the
// update-trigger evaluation. needPods=true means the fast paths did not
// decide (an empty RunningRevision, or a Failed row claiming no verb on
// the revision it targets) and the caller must run
// evaluateUpdateTriggerPods over the Instance's pods.
func evaluateUpdateTriggerFast(input workload.ReconcileInput, inst workload.InstancePlan, target *appsv1.ControllerRevision) (dec UpdateTriggerDecision, needPods bool) {
	s := input.ObservedState.Instance(inst.Index)
	if s == nil {
		return UpdateTriggerDecision{}, false
	}
	if isMigrateOwnedStatus(s) {
		return UpdateTriggerDecision{}, false
	}
	// A gang surge-target MARKER is the replacement gang's index, created and
	// driven by its SOURCE instance's gangSurgeUpdate — not an independent
	// update target. Triggering it here mis-drives it as a fresh surge source
	// (allocating a phantom surge index), which corrupts the rollout when a
	// corrective edit moves the target while the marker still runs the old
	// surge revision. Skip; the source owns the marker's lifecycle.
	if isGangSurgeTargetMarker(s) {
		return UpdateTriggerDecision{}, false
	}
	// An attempt parked after its disposition is a settled row to the
	// ownership table and is read as the Failed row it stands for,
	// whichever phase its pods give it: gated by its ladder below and
	// re-opened as a fresh start.
	parked := workload.StateOf(s) == workload.StateUpdateParked
	// A gang source Failed past its Surge step is an attempt in flight
	// whatever the stamp says: the handoff finishes on its pin, a target
	// equal to the running revision included.
	if (s.Phase == workload.InstancePhaseUpdating && !parked) || failedGangSurgeDrainContinuation(s) {
		return UpdateTriggerDecision{Trigger: true}, false
	}
	// A Failed Instance must still re-trigger toward a NEW target. Once a
	// rollout escalates an Instance to Phase=Failed (e.g. a bad image →
	// ImagePullBackOff), a corrective revision (fixed runtime or ISVC edit)
	// would otherwise never roll — the Instance stays wedged on the old
	// revision forever. Treat Failed like Ready for the revision comparison so a
	// changed target re-drives it (the reconciler's budget path lets a
	// mid-operation Failed Instance continue rather than start fresh).
	if s.Phase != workload.InstancePhaseReady && s.Phase != workload.InstancePhaseFailed && !parked {
		return UpdateTriggerDecision{}, false
	}

	// Same-target retry gate: a persisted RetryBlock for the CURRENT
	// target denies FRESH re-triggering. A different target revision is
	// a different RetrySubject and passes. A continuation (the teardown
	// or abandon of a failed candidate) is exempt, by the predicate the
	// dispatcher lists continuations with. The one continuation the
	// dispatcher admits and charges, a Failed surge claim the edited
	// strategy replaces drain-first (FailedSurgeStartsDrainFirst), keeps
	// the exemption: the edit, not the retry schedule, reopens it.
	if b := workload.FindRetryBlock(input.ObservedState.RetryBlocks, target.Name); b != nil && !workload.UpdateContinuation(s) {
		denied, retryAfter := evaluateRetryBlockGate(b, input.Now(),
			anyInFlightUpdateAt(input.ObservedState.InstanceStatuses, target.Name))
		if denied {
			return UpdateTriggerDecision{RetryAfter: retryAfter, RetryBlockDenied: true}, false
		}
	}

	// A row keeping an attempt the gang verdict ended rolls toward a
	// corrective revision alone, whatever its pod set: the pin proves it
	// off target, and the pinned revision waits for the reset mailbox.
	if workload.EndedByOwnershipVerdict(s) {
		pinned := s.Operation.TargetRevision
		return UpdateTriggerDecision{Trigger: pinned != "" && pinned != target.Name}, false
	}

	// RunningRevision is the cheap fast-path comparison.
	if s.RunningRevision != "" && s.RunningRevision != target.Name {
		return UpdateTriggerDecision{Trigger: true}, false
	}
	if s.RunningRevision == target.Name {
		// A Failed row claiming no verb on the revision it targets may
		// still hold the set of an attempt the placement grace ended;
		// only the pods show it.
		return UpdateTriggerDecision{}, failedRowClaimsNoVerb(s)
	}
	// Empty RunningRevision — fall back to the per-pod diff.
	return UpdateTriggerDecision{}, true
}

// failedRowClaimsNoVerb reports a Failed row whose operation claims no
// verb: the shape an ended attempt and the operator reset both leave
// behind, which the Create pass opens a fresh start on and the roll reads
// for a set an ended attempt left live.
func failedRowClaimsNoVerb(s *workload.InstanceStatus) bool {
	return workload.StateOf(s) == workload.StateFailed && workload.ClaimOf(s) == workload.OwnerNone
}

// evaluateUpdateTriggerPods reads the Instance's pods where the status
// alone does not decide: the per-pod revision check against the target
// and the AdoptRevision selection for an empty RunningRevision, and the
// refused set of an ended attempt for a Failed row on its own revision.
//
// A pod's revision is its ome.io/revision-hash label — the identity
// every other pass reads, and the only one that can be right here. The
// renderer stamps hostname, subdomain and the serving readiness gate
// onto each pod it writes, so a live pod's PodSpec never equals the
// unrendered desired template and a spec comparison can only ever say
// "different". A pod carrying no label cannot be proven on target and
// is rolled.
//
// Exactly one shape is adopted: every pod on the target revision and
// runtime-ready. Every other shape takes the roll, so a Failed row keeps
// the recovery its strategy and disposition give it.
func evaluateUpdateTriggerPods(s *workload.InstanceStatus, pods []*corev1.Pod, target *appsv1.ControllerRevision) UpdateTriggerDecision {
	// A Failed row on the revision it targets is read for one shape: a
	// live pod of that revision the scheduler still refuses is the set of
	// a recreate attempt the placement grace ended, which no other pass
	// rebuilds (the Create pass waits for it to run), so the roll opens a
	// fresh attempt at the same revision over it, as it does on a push.
	// Every other set of such a row is the Create pass's to prove and
	// promote, and a refused pod of a replaced revision beside it is the
	// sweep's, not a reason to rebuild the set.
	if s.RunningRevision != "" && s.RunningRevision == target.Name {
		refused, _, _ := workload.FirstUnschedulablePod(rolledSetPods(target.Name, pods))
		return UpdateTriggerDecision{Trigger: refused != nil}
	}
	// An empty pod set proves nothing in either direction; the Create
	// and demotion passes own a row with no pods.
	if len(pods) == 0 {
		return UpdateTriggerDecision{}
	}
	if !existingPodsMatchTargetRevision(pods, target) {
		return UpdateTriggerDecision{Trigger: true}
	}
	// Carrying the target revision proves nothing about health: a wedged
	// pod (e.g. ImagePullBackOff) is labelled with the very revision that
	// broke it, and the adoption stamp prunes that revision's RetryBlock —
	// Ready is only stamped on proof. An unhealthy pod set on the target is
	// a row to recover, not a row to stamp: it takes the ordinary roll, which
	// is the retry, recreate or relocation its strategy and the disposition's
	// node-exclusion overlay resolve. Leaving it alone would end the row's
	// recovery — no further attempt is opened, so the RetryBlock ladder never
	// advances and a stuck pod is never recreated off its suspect node.
	// Adoption is the narrow case: every pod on the target AND runtime-ready.
	// It backfills the revision an already running pod set carries, so it is
	// not one of the promote paths and does not consult the availability
	// window.
	if !query.AllPodsRuntimeReady(pods) {
		return UpdateTriggerDecision{Trigger: true}
	}
	return UpdateTriggerDecision{AdoptRevision: true}
}

// BackfillRunningRevision stamps the Instance Ready on rev
// (Phase=Ready, RunningRevision=rev, Operation cleared) — the
// AdoptRevision effect, so future trigger evaluations take the
// RunningRevision fast path.
func BackfillRunningRevision(ctx context.Context, input workload.ReconcileInput, idx int32, rev string) error {
	if err := status.StampReadyOnRevision(ctx, input, idx, rev); err != nil {
		return fmt.Errorf("backfill RunningRevision (instance=%d): %w", idx, err)
	}
	return nil
}

// isMigrateOwnedStatus reports whether the migration record has a hold
// on the row: the Migrating pin on the phase, or a Migrate operation
// whatever the phase — a pair row that escalated keeps its claim while
// it reads Failed. No trigger starts an Update or a Restart on such a
// row; the record ends both pair rows through itself.
func isMigrateOwnedStatus(s *workload.InstanceStatus) bool {
	return s != nil && (s.Phase == workload.InstancePhaseMigrating ||
		workload.ClaimOf(s) == workload.OwnerMigrate)
}

// surgeClaim reports whether the row's operation is a surge cycle's.
//
// Read from the operation, not from the ownership table: a surge that
// escalated keeps its claim — the pinned revision, the replacement index
// — while the row reads Failed, and the table answers OwnerNone for
// every Failed row. Who drives the row and what the row still claims are
// different questions, and the recovery paths ask the second one.
func surgeClaim(s *workload.InstanceStatus) bool {
	return s != nil && s.Operation != nil &&
		s.Operation.Type == workload.InstanceOperationUpdate &&
		status.SurgeUpdateStep(s.Operation.Step)
}

// gangSurgeSourceClaim is surgeClaim plus the replacement index a gang
// source pins for the duration of its cycle.
func gangSurgeSourceClaim(s *workload.InstanceStatus) bool {
	return surgeClaim(s) && s.Operation.SurgeIndex != nil
}

// failedGangSurgeDrainContinuation reports a gang source stamped Failed past
// its Surge step: it is out of rotation behind a replacement that is in
// rotation, so only the surge machine can finish the handoff, on its pin.
func failedGangSurgeDrainContinuation(s *workload.InstanceStatus) bool {
	return gangSurgeSourceClaim(s) && s.Phase == workload.InstancePhaseFailed &&
		s.Operation.Step != workload.UpdateStepSurge
}

// isSurgeOwnedStatus reports whether the SurgeThenDrain sub-machine is
// running on this row, so a mode resolved from a since-edited strategy must
// not be dispatched over it.
//
// Two halves. Ownership: the update pass drives the row at all — which a
// Failed row is not, since a failed surge has already escalated to operator
// attention and editing the strategy is one of the levers used to rescue it.
// Mechanism: of the update pass's sub-machines, the one in flight is the
// surge cycle. The one Failed row the surge machine keeps is a gang source
// past its Surge step: its replacement is in rotation and no other mode can
// finish the handoff.
func isSurgeOwnedStatus(s *workload.InstanceStatus) bool {
	switch workload.StateOf(s) {
	case workload.StateUpdateSurge, workload.StateUpdateSurgeDrain:
		return true
	}
	return failedGangSurgeDrainContinuation(s)
}

// effectiveUpdateStrategy returns the strategy an attempt runs under: the
// one pinned on the operation in flight, or the desired one when no attempt
// owns the Instance. A Failed row and a parked attempt hold no attempt —
// editing the strategy is the operator's way out of a mode that cannot
// make progress — so their preserved operation does not pin anything,
// except for a gang source Failed past its Surge step, whose handoff the
// surge machine still finishes on the pinned strategy.
func effectiveUpdateStrategy(s *workload.InstanceStatus, desired workload.UpdateStrategyType) workload.UpdateStrategyType {
	pinned := workload.Owner(s) == workload.OwnerUpdate || failedGangSurgeDrainContinuation(s)
	if !pinned || s.Operation.Strategy == "" {
		return desired
	}
	return s.Operation.Strategy
}

// FailedSurgeStartsDrainFirst reports a Failed row that still claims a
// surge, so its own pod set kept serving while the replacement came up,
// whose next start runs on a drain-first mechanism rather than on the
// surge machine: the edited strategy is read over the row, and a recreate
// or an in-place patch takes the serving set offline. The selection
// admits and charges such a start as a fresh one, the way it would any
// drain-first start, instead of listing it as the continuation the row's
// claim makes it. A Failed gang source past its Surge step stays with the
// surge machine (failedGangSurgeDrainContinuation), and a desired surge
// strategy resumes the surge over the claim and takes nothing offline.
func FailedSurgeStartsDrainFirst(s *workload.InstanceStatus, desired workload.UpdateStrategyType) bool {
	return s != nil && s.Phase == workload.InstancePhaseFailed && surgeClaim(s) &&
		!isSurgeOwnedStatus(s) &&
		effectiveUpdateStrategy(s, desired) != workload.UpdateStrategySurgeThenDrain
}

// isGangSurgeTargetMarker reports whether s is a gang surge-target marker —
// the transient replacement-gang index stamped by status.StampGangSurgeTarget
// (Op{Update, Step=GangSurgeTarget}). Its lifecycle is owned by the source
// instance's gangSurgeUpdate, so the update trigger must not treat it as an
// independent target.
//
// Read from the operation and not from the ownership table: a marker whose
// gang escalated keeps the claim on its index while the row reads Failed,
// and the table answers OwnerNone for every Failed row. The claim is what
// this asks about, not who drives the row.
func isGangSurgeTargetMarker(s *workload.InstanceStatus) bool {
	return s != nil && s.Operation != nil &&
		s.Operation.Type == workload.InstanceOperationUpdate &&
		(s.Operation.Step == workload.UpdateStepGangSurgeTarget ||
			s.Operation.Step == workload.UpdateStepGangSurgeTargetCleanup)
}

// RetryBlockDenyingFreshStart returns the target's RetryBlock when it
// denies a fresh start this pass — a Held ladder, an attempt already in
// flight under RetryInProgress, or a Backoff not yet due — and nil when
// the target carries no block or one that admits a start. It is the
// trigger gate's own reading (evaluateRetryBlockGate), so a caller that
// asks about the Component as a whole, rather than one Instance that
// reached the trigger, agrees with the trigger's per-Instance verdict.
func RetryBlockDenyingFreshStart(input workload.ReconcileInput, target *appsv1.ControllerRevision) *workload.RetryBlock {
	if target == nil {
		return nil
	}
	b := workload.FindRetryBlock(input.ObservedState.RetryBlocks, target.Name)
	if b == nil {
		return nil
	}
	if denied, _ := evaluateRetryBlockGate(b, input.Now(), anyInFlightUpdateAt(input.ObservedState.InstanceStatuses, target.Name)); !denied {
		return nil
	}
	return b
}

// RetryBlockOfCrashedAttempt returns the target's RetryBlock while its
// attempt is the rebuild of rows that crashed after promotion: a Backoff
// that has come due, whose attempt the restart pass opens, or
// RetryInProgress, whose attempt is a Restart under way or a rebuilt set
// not yet proven. No Update is in flight at such a block, so
// RetryBlockDenyingFreshStart reads it as admitting a start; the hold
// that names the ladder for those rows reads the attempt that is. Nil
// otherwise.
func RetryBlockOfCrashedAttempt(input workload.ReconcileInput, target *appsv1.ControllerRevision) *workload.RetryBlock {
	if target == nil {
		return nil
	}
	b := workload.FindRetryBlock(input.ObservedState.RetryBlocks, target.Name)
	if b == nil {
		return nil
	}
	switch b.State {
	case workload.RetryBlockRetryInProgress:
		return b
	case workload.RetryBlockBackoff:
		if b.NextRetryAt == nil || !input.Now().Before(b.NextRetryAt.Time) {
			return b
		}
	}
	return nil
}

// anyInFlightUpdateAt reports whether any Instance carries an Update
// Operation targeting rev that still claims the update verb. Used by the
// retry gate to distinguish a live RetryInProgress authorization from one
// leaked by a superseded or interrupted attempt. The claim, not the
// owner: a Failed continuation still holds the authorization, while an
// attempt parked after its disposition claims nothing.
func anyInFlightUpdateAt(statuses []workload.InstanceStatus, rev string) bool {
	for i := range statuses {
		s := &statuses[i]
		if workload.ClaimOf(s) == workload.OwnerUpdate && s.Operation.TargetRevision == rev {
			return true
		}
	}
	return false
}

// LadderDeniesStart reports whether rev's retry ladder denies a fresh
// start this pass, as the trigger gate reads it: a Held block, a backoff
// not yet due, or an attempt at rev still in flight under the one
// authorization the ladder grants at a time.
func LadderDeniesStart(input workload.ReconcileInput, rev string) bool {
	b := workload.FindRetryBlock(input.ObservedState.RetryBlocks, rev)
	if b == nil {
		return false
	}
	denied, _ := evaluateRetryBlockGate(b, input.Now(), anyInFlightUpdateAt(input.ObservedState.InstanceStatuses, rev))
	return denied
}

// ProvenWindowSeconds is how long, in whole seconds, a promoted pod that
// restarted since its Instance entered Ready must hold Ready again
// before the roll reads it as serving: the Component's minReadySeconds
// floored by the stuck-pod grace, the span the workload already grants
// a pod to prove it is not crash-looping. With neither configured the
// window is zero: Ready is Available, as it is for a pod that never
// restarted, and since no span ever proves a set, the retry record
// counts every death of a rebuilt or restarted set as the revision's own
// failure, however long the set served.
func ProvenWindowSeconds(minReadySeconds int32, stuckPodGrace time.Duration) int32 {
	grace := math.Ceil(stuckPodGrace.Seconds())
	if grace > math.MaxInt32 {
		grace = math.MaxInt32
	}
	return max(minReadySeconds, int32(grace))
}

// RebuiltAfterFailure reports whether pod is the rebuild answering a death
// of the set the roll is landing: the Instance's recorded failure names a
// container of the set that died or wedged, it is younger than the
// revision being rolled, and pod was created no earlier than it and
// inside the proven window of it. The failure outlives the pod that
// failed, so such a pod is the set's comeback, and the roll reads it as
// serving only once it has held Ready for the window since its readiness
// moved, exactly as a pod the kubelet restarted in place. The window is
// measured from the recorded failure, so every rebuild created inside it
// is bounded by it, however many answer the same record.
//
// A failure older than the revision being rolled belongs to a set of a
// superseded revision, so a push that corrects a crashing revision rolls
// its fresh sets unheld; a revision whose creation is not known cannot
// be placed and does not exclude. A record with no container names a
// wait the pod never served through, not a death of the set. A pod
// created with no such failure recorded, or past the window of one, is a
// fresh start, read by its serving state alone.
func RebuiltAfterFailure(pod *corev1.Pod, failure *workload.InstanceTermination, revisionBorn time.Time, window int32) bool {
	if window <= 0 || !RebuildAnswersFailure(pod, failure, revisionBorn) {
		return false
	}
	return pod.CreationTimestamp.Time.Before(failure.Time.Add(time.Duration(window) * time.Second))
}

// RebuildAnswersFailure is RebuiltAfterFailure without the window: the
// Instance's recorded failure names a container of a set that died or
// never came up, it is younger than the revision being rolled, and pod
// was created no earlier than it, however long after. It is the retry
// record's reading when no window is configured, since nothing then
// proves a rebuilt set by time; the roll reads a comeback through the
// window alone.
func RebuildAnswersFailure(pod *corev1.Pod, failure *workload.InstanceTermination, revisionBorn time.Time) bool {
	if pod == nil || failure == nil || failure.Time.IsZero() || failure.ContainerName == "" || pod.CreationTimestamp.IsZero() {
		return false
	}
	failedAt := failure.Time.Time
	if !revisionBorn.IsZero() && !failedAt.After(revisionBorn) {
		return false
	}
	return !pod.CreationTimestamp.Time.Before(failedAt)
}

// RolledInstanceNotServing reports whether row is an Instance the roll
// already moved onto target that does not serve it: its pod set on that
// revision is short of fully serving, or its runner container restarted
// since the row entered Ready and has not served since. A row with
// an attempt in flight is anchored by the in-flight counts instead, and
// a row a migration owns is the record's.
//
// A restart after Ready holds the slot while the container is down, and
// while it is Ready again but has not held Ready for window seconds:
// the Component's minReadySeconds floored by the stuck-pod grace
// (ProvenWindowSeconds). A comeback shorter than the span the workload
// grants a pod to prove it is not crash-looping proves nothing, so the
// set stays unproven and the roll starts nothing further on its
// account. The kubelet moves the Ready condition's transition time when
// a pod leaves and re-enters Ready across a restart, so Available on
// the pod (podreadiness.IsPodAvailable) reads "Ready again and held it
// for the window" off that clock. The duration is how long until a pod
// Ready again clears the window, zero when only a watch event changes
// the verdict. A rebuild is the set's restart as much as a restart in
// place: the failure that opened it outlives the pod that failed, on
// the row's LastFailure, and a pod created inside the window after a
// death of the set on the revision being rolled is the rebuild answering
// it (RebuiltAfterFailure), unproven until it has held Ready for the
// window since its readiness moved. The hold belongs to sets of the
// revision being rolled alone: a failure of the set the Instance ran on
// a superseded revision never holds the new roll, so a corrected push
// lands as a fresh roll. A pod that never restarted since Ready and
// answers no such failure is read off its serving state alone:
// minReadySeconds already paced its promotion. This is the strict bar
// the retry record uses. Rollout admission also considers the update
// strategy and the pod's readiness grace. A container that restarted
// more than once since Ready (RunnerRestartedAgainSinceReady) is proven
// the same way: the anchor moves only on an entry into Ready, so a pod
// that serves on after its restarts is read off its current run, and a
// set that is up only between its crashes never holds Ready for the
// window; a loop is the crash-loop repair's to rebuild or park. The reason
// names what holds the slot, for the pass to log; it is empty when nothing
// does. A row that records no entry into Ready places no restart against
// one, so any restart on the pod's record holds the slot the same way
// until the pod has held Ready for the window (restartComeback).
//
// Counting the set as serving requires both Ready and the serving gate on every pod.
func RolledInstanceNotServing(row *workload.InstanceStatus, target string, revisionBorn time.Time, pods []*corev1.Pod, desired, window int32, now time.Time) (bool, time.Duration, string) {
	return RolledInstanceHoldsSlot(row, target, revisionBorn, pods, desired, window, now, false)
}

// RolledInstanceHoldsSlot lets a surge start beside a moved pod whose node stopped reporting.
// A missing member or a member still recovering from a restart can hold the slot independently.
func RolledInstanceHoldsSlot(row *workload.InstanceStatus, target string, revisionBorn time.Time, pods []*corev1.Pod, desired, window int32, now time.Time, surge bool) (bool, time.Duration, string) {
	if row == nil || target == "" || row.RunningRevision != target {
		return false, 0, ""
	}
	if workload.UpdateContinuation(row) || isMigrateOwnedStatus(row) {
		return false, 0, ""
	}
	own := rolledSetPods(target, pods)
	held := false
	var wait, described time.Duration
	reason := ""
	for _, pod := range own {
		unproven, remaining, why := podComeback(pod, row, revisionBorn, window, now)
		if !unproven {
			continue
		}
		if !held || preferPodWait(remaining, described, why, reason) {
			described, reason = remaining, why
		}
		held = true
		wait = max(wait, remaining)
	}
	if held {
		return true, wait, reason
	}
	if !query.PodSetReadyAndServing(own, desired) && !(surge && onlyStoppedPodsDown(row, revisionBorn, pods, desired, window, now)) {
		return true, 0, fmt.Sprintf("pod set not fully serving (%d of %d pods on the revision)", len(own), desired)
	}
	return false, 0, ""
}

// A missing Ready time has no deadline. Otherwise report the longest wait.
// When two pods have the same wait, their names keep the message stable.
func preferPodWait(left, previous time.Duration, message, previousMessage string) bool {
	if left == previous {
		return message > previousMessage
	}
	return left == 0 || (previous > 0 && left > previous)
}

// podComeback reports a pod the budgets read as come back rather than
// serving on: rebuilt inside the window of the failure the row records
// (RebuiltAfterFailure), or restarted since the row entered Ready, or
// restarted at all on a row that records no entry into Ready
// (restartComeback). Such a pod serves again only once it has held Ready
// for window seconds (podreadiness.IsPodAvailable): until then held is
// true, remaining is how long that is, and reason names the pod and what
// it came back from. A pod that never came back, or that has held Ready
// for the window since, reads false.
func podComeback(pod *corev1.Pod, row *workload.InstanceStatus, revisionBorn time.Time, window int32, now time.Time) (held bool, remaining time.Duration, reason string) {
	comeback := ""
	if RebuiltAfterFailure(pod, row.LastFailure, revisionBorn, window) {
		comeback = fmt.Sprintf("pod %s rebuilt after the failure recorded at %s", pod.Name, row.LastFailure.Time.UTC().Format(time.RFC3339))
	}
	if restarted := restartComeback(pod, row.ReadySince); restarted != "" {
		comeback = restarted
	}
	if comeback == "" {
		return false, 0, ""
	}
	available, remaining := podreadiness.IsPodAvailable(pod, window, now)
	if available {
		return false, 0, ""
	}
	if remaining == 0 {
		if podreadiness.ReadyAndServing(pod) {
			return true, 0, fmt.Sprintf("%s, the pod has not reported when it became Ready and may have served for less than the %ds window", comeback, window)
		}
		return true, 0, fmt.Sprintf("%s, waiting for the pod to become Ready", comeback)
	}
	return true, remaining, fmt.Sprintf("%s, Ready again for less than the %ds window (%s left)", comeback, window, max(time.Second, remaining.Round(time.Second)))
}

// restartComeback names a runner the budgets read as come back rather
// than serving on; empty when it is read off its serving state alone.
// With the row's Ready anchor it is a restart since the row entered Ready
// (RunnerRestartedSinceReady), restarted again when the run before the
// last had itself begun after that entry (RunnerRestartedAgainSinceReady).
// A row with no anchor places no restart against its entry into Ready, so
// any restart on the pod's record is one (RunnerRestartedOnRecord): the
// runner is proven by its current run alone, and a crash loop reads as
// down between its crashes whether or not the row records when it
// entered Ready.
func restartComeback(pod *corev1.Pod, readySince *metav1.Time) string {
	if readySince == nil || readySince.IsZero() {
		if RunnerRestartedOnRecord(pod) {
			return fmt.Sprintf("pod %s restarted, with no record of when the Instance entered Ready", pod.Name)
		}
		return ""
	}
	if _, restarted := RunnerRestartedSinceReady(pod, readySince); !restarted {
		return ""
	}
	if RunnerRestartedAgainSinceReady(pod, readySince) {
		return fmt.Sprintf("pod %s restarted again since Ready", pod.Name)
	}
	return fmt.Sprintf("pod %s restarted since Ready", pod.Name)
}

// onlyStoppedPodsDown counts each expected member, including a pod waiting for deletion on its stopped node.
// Other deleting pods and draining surge sources cannot account for a missing member.
func onlyStoppedPodsDown(row *workload.InstanceStatus, revisionBorn time.Time, pods []*corev1.Pod, desired, window int32, now time.Time) bool {
	targetRev := query.RevisionFromName(row.RunningRevision)
	members := make(map[string]struct{})
	for _, pod := range pods {
		if !onRolledRevision(pod, targetRev) || podreadiness.HeldNotServingBy(pod, podreadiness.WriterUpdateSurgeDrain) {
			continue
		}
		switch {
		case stoppedPodReport(pod) != nil:
			// Read the runner's last report as it stood before Kubernetes requested deletion.
			report := *pod
			report.DeletionTimestamp = nil
			if held, _, _ := podComeback(&report, row, revisionBorn, window, now); held {
				continue
			}
		case pod.DeletionTimestamp != nil:
			continue
		case !podreadiness.ReadyAndServing(pod):
			return false
		}
		members[pod.Name] = struct{}{}
	}
	return desired > 0 && int32(len(members)) >= desired
}

func stoppedPodReport(pod *corev1.Pod) *corev1.PodCondition {
	if !podreadiness.IsServing(pod) {
		return nil
	}
	return evidence.ReadyConditionOnStoppedPod(pod)
}

// RolledPodsNotReadyAlone describes the Ready condition of each affected pod on the target revision.
// A pod waiting for deletion can still report why the rollout is waiting.
func RolledPodsNotReadyAlone(target string, pods []*corev1.Pod) []string {
	targetRev := query.RevisionFromName(target)
	var reports []string
	for _, pod := range pods {
		if !onRolledRevision(pod, targetRev) {
			continue
		}
		cond := stoppedPodReport(pod)
		if cond == nil {
			continue
		}
		report := fmt.Sprintf("Pod %s reports %s=%s", pod.Name, cond.Type, cond.Status)
		if cond.Reason != "" {
			report += " (" + cond.Reason + ")"
		}
		if cond.Message != "" {
			report += " " + cond.Message
		}
		reports = append(reports, report)
	}
	slices.Sort(reports)
	return reports
}

// RolledSetInRotation reports whether the pod set an Instance runs on
// target is fully in rotation: every pod of that revision is live,
// ContainersReady and serving, whatever window a pod that came back has
// yet to hold Ready for. It is the serving half of what
// RolledInstanceNotServing holds a slot for: a set that is in rotation
// and unproven paces a further start, while one short of rotation is
// what a roll with nothing left to start still stands behind.
func RolledSetInRotation(target string, pods []*corev1.Pod, desired int32) bool {
	return query.PodSetFullyServing(rolledSetPods(target, pods), desired)
}

// RolledSetReadyAndServing reports whether every required pod on the revision
// is Ready for traffic. The kubelet can report Ready after the serving gate opens.
func RolledSetReadyAndServing(target string, pods []*corev1.Pod, desired int32) bool {
	return query.PodSetReadyAndServing(rolledSetPods(target, pods), desired)
}

// rolledSetPods is the pod set an Instance runs on target as the roll
// reads it: the live pods carrying that revision, or no revision at all,
// in list order. A list whose every pod is a member is the set itself,
// which is what an Instance at rest hands the roll on every pass; the
// readers of the set read it and never write to it.
func rolledSetPods(target string, pods []*corev1.Pod) []*corev1.Pod {
	targetRev := query.RevisionFromName(target)
	for i, pod := range pods {
		if !memberOfRolledSet(pod, targetRev) {
			return rolledSetPodsFrom(pods, i, targetRev)
		}
	}
	return pods
}

// memberOfRolledSet reports a live pod of the set an Instance runs on
// targetRev: one carrying that revision, or no revision at all.
func memberOfRolledSet(pod *corev1.Pod, targetRev query.RevisionID) bool {
	return onRolledRevision(pod, targetRev) && pod.DeletionTimestamp == nil
}

func onRolledRevision(pod *corev1.Pod, targetRev query.RevisionID) bool {
	if pod == nil {
		return false
	}
	podRev := query.RevisionFromPod(pod)
	return podRev.IsZero() || podRev.Same(targetRev)
}

// rolledSetPodsFrom is the members of pods in a list of their own, when
// every pod before the one at left is a member and that one is not.
func rolledSetPodsFrom(pods []*corev1.Pod, left int, targetRev query.RevisionID) []*corev1.Pod {
	own := make([]*corev1.Pod, 0, len(pods)-1)
	own = append(own, pods[:left]...)
	for _, pod := range pods[left+1:] {
		if memberOfRolledSet(pod, targetRev) {
			own = append(own, pod)
		}
	}
	return own
}

// SetHoldsSurgeSlot reserves a surge slot for a missing set or a set with a live or terminal pod.
// If every pod is still shutting down, the budget counts pods beyond the requested size separately.
func SetHoldsSurgeSlot(pods []*corev1.Pod) bool {
	if len(pods) == 0 {
		return true
	}
	for _, pod := range pods {
		if pod == nil {
			continue
		}
		if pod.DeletionTimestamp == nil || query.IsTerminalPod(pod) {
			return true
		}
	}
	return false
}

// RolledInstanceDark reports whether an Instance the roll already moved
// onto target is short of serving by dark pods alone: promoted pods that
// run, served and have failed readiness for the stuck-pod grace, none
// restarted since Ready (the ladder's shape, RolledInstanceCrashed), none
// missing, terminal or still coming up. Nothing such a pod does lifts the
// shortfall and no policy rebuilds it, so the Instance is not the roll's
// open work: it holds no slot in either arm's budget and opens no floor
// hold, as a dark Instance off the target holds none. A pod whose
// container the kubelet parked in a waiting state, or that has exited, is
// never dark, whatever the date of its last crash against the row's Ready
// anchor: the kubelet has named that failure, the escalation or the ladder
// owns it, and the Instance keeps its slot until one of them moves it. The
// duration is how long until a pod unready inside the grace reads dark,
// for the pass to wake on; zero otherwise. No grace configured means no
// pod is ever dark.
func RolledInstanceDark(row *workload.InstanceStatus, target string, revisionBorn time.Time, pods []*corev1.Pod, desired, window int32, grace time.Duration, now time.Time) (bool, time.Duration) {
	if row == nil || target == "" || row.RunningRevision != target || grace <= 0 {
		return false, 0
	}
	if workload.UpdateContinuation(row) || isMigrateOwnedStatus(row) {
		return false, 0
	}
	if RolledInstanceCrashed(row, target, revisionBorn, pods, window) {
		return false, 0
	}
	own := rolledSetPods(target, pods)
	if int32(len(own)) < desired {
		return false, 0
	}
	dark, wait := false, time.Duration(0)
	for _, pod := range own {
		switch {
		case podreadiness.ReadyAndServing(pod):
		case !evidence.PodRunningNotReady(pod):
			return false, 0
		case evidence.PodUnreadyPastGrace(pod, now, grace):
			dark = true
		case evidence.UnreadyGraceLeft(pod, now, grace) > 0:
			wait = max(wait, evidence.UnreadyGraceLeft(pod, now, grace))
		default:
			return false, 0
		}
	}
	if wait > 0 {
		return false, wait
	}
	return dark, 0
}

// RolledInstanceCrashed reports whether an Instance the roll moved onto
// target holds a pod of that revision that crashed after the row entered
// Ready: a runner restarted since Ready, in place or across the rebuild
// answering the row's recorded failure (RebuiltAfterFailure). It is the
// shape RolledInstanceNotServing holds the slot for, read on its own: a
// rolled Instance short of serving for any other reason is a row another
// pass repairs or parks and says so itself, so only this shape is what a
// roll with nothing left to start reports as the hold it stands behind.
//
// The row's own record reads the same way: a container failure of its
// promoted set dated after it entered Ready (types.RemembersCrash)
// outlives the pods the rebuild tears down, so the Instance reads
// crashed through the rebuild until the rebuilt set enters Ready anew.
func RolledInstanceCrashed(row *workload.InstanceStatus, target string, revisionBorn time.Time, pods []*corev1.Pod, window int32) bool {
	if row == nil || target == "" || row.RunningRevision != target {
		return false
	}
	if workload.UpdateContinuation(row) || isMigrateOwnedStatus(row) {
		return false
	}
	if workload.RemembersCrash(row) && row.LastFailure.ContainerName != "" {
		return true
	}
	targetRev := query.RevisionFromName(target)
	for _, pod := range pods {
		if !memberOfRolledSet(pod, targetRev) {
			continue
		}
		if _, restarted := RunnerRestartedSinceReady(pod, row.ReadySince); restarted || RebuiltAfterFailure(pod, row.LastFailure, revisionBorn, window) {
			return true
		}
	}
	return false
}

// HeldInstanceMayBeRecovering identifies held instances whose pods need a live check.
// A failed update can leave a rebuild in progress or a ready pod still in its recovery period.
func HeldInstanceMayBeRecovering(row *workload.InstanceStatus) bool {
	return row.Phase == workload.InstancePhaseFailed || workload.OperationParked(row.Operation) ||
		rebuildingRunningVersion(row) || row.LastFailure != nil
}

// InstanceNotServingOutsideRoll counts an engine that served before losing its pods.
// A failed first build with no pods also counts if it has no update to retry
// or the partition keeps its stopped update from retrying.
func InstanceNotServingOutsideRoll(row *workload.InstanceStatus, target string, pods []*corev1.Pod, window int32, now time.Time, heldByPartition bool) (bool, time.Duration, string) {
	if workload.NeverServed(row) && !failedWithoutRevisionOrPods(row, pods) {
		return false, 0, ""
	}
	if target != "" && row.RunningRevision == target {
		return false, 0, ""
	}
	if workload.UpdateContinuation(row) || isMigrateOwnedStatus(row) || row.Phase == workload.InstancePhaseDeleting {
		return false, 0, ""
	}
	switch workload.ClaimOf(row) {
	case workload.OwnerDelete, workload.OwnerUpdate:
		return false, 0, ""
	}
	stoppedAfterServing := !row.ReadySince.IsZero() && failedWithoutRevisionOrPods(row, pods)
	if workload.OperationParked(row.Operation) && !heldByPartition && !stoppedAfterServing {
		return false, 0, ""
	}
	inRotation, _, wait, reason := routedRotation(row, pods, time.Time{}, window, now)
	if inRotation {
		if heldByPartition && rebuildingRunningVersion(row) {
			return true, 0, "waiting for the rebuilt instance to become available in its Service"
		}
		return false, 0, ""
	}
	if reason != "" {
		return true, wait, reason
	}
	return true, 0, "no routed pod in rotation"
}

// routedRotation reads the routed pods of the revision row runs by the
// Component's own bar. inRotation is true when one of them is Ready and
// serving and, if it came back, has held Ready for the window since
// (podComeback); unproven counts the ones Ready and serving only as a
// comeback inside the window; wait is the longest such window left and
// reason names what holds it. revisionBorn is the birth of the revision row
// runs when the caller knows it: a failure recorded before it belongs to the
// set the Instance ran on an earlier revision and is not placed
// (RebuildAnswersFailure), so a corrected push's fresh set is read by its
// serving state; zero places every failure the row records.
func routedRotation(row *workload.InstanceStatus, pods []*corev1.Pod, revisionBorn time.Time, window int32, now time.Time) (inRotation bool, unproven int, wait time.Duration, reason string) {
	running := query.RevisionFromName(row.RunningRevision)
	for _, pod := range pods {
		if pod == nil || pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) || !query.RoutedRunner(pod) {
			continue
		}
		if podRev := query.RevisionFromPod(pod); !running.IsZero() && !podRev.IsZero() && !podRev.Same(running) {
			continue
		}
		if !podreadiness.ReadyAndServing(pod) {
			continue
		}
		if held, remaining, why := podComeback(pod, row, revisionBorn, window, now); held {
			unproven++
			wait = max(wait, remaining)
			reason = why
			continue
		}
		inRotation = true
	}
	return inRotation, unproven, wait, reason
}

// InstanceServingUnproven reports a Ready Instance whose routed pods in
// rotation are all comebacks that have not held Ready for the window: up
// between its crashes and nothing more. The published serving count
// carries such an Instance as serving while the Component's own bar reads
// it as down, so a drain-first start on it is not put to the group's
// unavailability gate, which counts it already (ServingInstancesDown), and
// the repair budget counts it beside the attempts in flight. The duration
// is how long until the longest window clears; the reason names the pod
// and what it came back from, for a hold to carry.
func InstanceServingUnproven(row *workload.InstanceStatus, pods []*corev1.Pod, window int32, now time.Time) (bool, time.Duration, string) {
	if row == nil || row.Phase != workload.InstancePhaseReady {
		return false, 0, ""
	}
	inRotation, unproven, wait, reason := routedRotation(row, pods, time.Time{}, window, now)
	if inRotation || unproven == 0 {
		return false, 0, ""
	}
	return true, wait, reason
}

// ServingInstancesDown counts published serving instances whose attempt or unhealthy gang takes them out of service.
// A recovering pod must also stay ready for the configured window. On the target revision, only its own failures count.
func ServingInstancesDown(rows []workload.InstanceStatus, pods map[int32][]*corev1.Pod, desiredPods func(row *workload.InstanceStatus) int32, target string, targetBorn time.Time, window int32, now time.Time) (indices []int32, reasons []string, wait time.Duration) {
	peers := gangBudgetPeers(rows)
	for i := range rows {
		row := &rows[i]
		desired := desiredPods(row)
		if !status.InstanceMeetsThreshold(row.PodCount, row.ServingPodCount, desired) {
			continue
		}
		if why := attemptLeavingRotation(row); why != "" {
			indices = append(indices, row.Index)
			reasons = append(reasons, fmt.Sprintf("Instance %d not serving (%s)", row.Index, why))
			continue
		}
		if why := servingGangLoss(row, peers[row.Index], pods, desired, desiredPods); why != "" {
			indices = append(indices, row.Index)
			reasons = append(reasons, fmt.Sprintf("Instance %d %s", row.Index, why))
			continue
		}
		if row.Phase != workload.InstancePhaseReady {
			continue
		}
		born := time.Time{}
		if target != "" && row.RunningRevision == target {
			born = targetBorn
		}
		inRotation, unproven, remaining, why := routedRotation(row, pods[row.Index], born, window, now)
		if inRotation || unproven == 0 {
			continue
		}
		indices = append(indices, row.Index)
		reasons = append(reasons, fmt.Sprintf("Instance %d not serving (%s)", row.Index, why))
		wait = max(wait, remaining)
	}
	return indices, reasons, wait
}

// A gang and the copy built for its update or move supply one instance.
func gangBudgetPeers(rows []workload.InstanceStatus) map[int32]*workload.InstanceStatus {
	var copies map[int32]*workload.InstanceStatus
	for i := range rows {
		row := &rows[i]
		if workload.ReplacementRow(row) {
			if copies == nil {
				copies = make(map[int32]*workload.InstanceStatus)
			}
			copies[row.Index] = row
		}
	}
	if len(copies) == 0 {
		return nil
	}
	peers := make(map[int32]*workload.InstanceStatus)
	for i := range rows {
		row := &rows[i]
		if row.Operation == nil || row.Operation.SurgeIndex == nil || workload.ReplacementRow(row) {
			continue
		}
		if copy := copies[*row.Operation.SurgeIndex]; copy != nil {
			peers[row.Index], peers[copy.Index] = copy, row
		}
	}
	return peers
}

// When both gangs last reported serving, a healthy member set on either side
// still serves the instance. Losing both sets spends one outage at the source.
func servingGangLoss(row, peer *workload.InstanceStatus, pods map[int32][]*corev1.Pod, width int32, desiredPods func(*workload.InstanceStatus) int32) string {
	if peer == nil {
		if row.Phase == workload.InstancePhaseReady {
			return gangUnavailableReason(pods[row.Index], width, row.RunningRevision)
		}
		return ""
	}

	peerWidth := desiredPods(peer)
	if status.InstanceMeetsThreshold(peer.PodCount, peer.ServingPodCount, peerWidth) {
		if workload.ReplacementRow(row) || pairedGangUnavailableReason(pods[peer.Index], peerWidth, peer.RunningRevision) == "" {
			return ""
		}
	}
	return pairedGangUnavailableReason(pods[row.Index], width, row.RunningRevision)
}

func pairedGangUnavailableReason(pods []*corev1.Pod, width int32, running string) string {
	if evidence.PodSetLost(pods) {
		return "has no live member. Check the pods of the old gang and its replacement."
	}
	if width == 1 && status.CountServingPods(pods) == 0 {
		return "has no ready pod serving traffic. Check the readiness and serving gate of its pod."
	}
	return gangUnavailableReason(pods, width, running)
}

func gangUnavailableReason(pods []*corev1.Pod, desired int32, running string) string {
	if evidence.PodSetShortOfMemberOnRevision(pods, desired, running) {
		return "is missing a gang member. Wait for its replacement to serve."
	}
	if evidence.GangShortOfServingMembers(pods, desired, running) {
		return "needs a full gang serving on one version. Check its pods' readiness and version labels."
	}
	return ""
}

// A stopped attempt with no pods spends a place only while the group still needs that engine.
func StoppedGroupInstances(rows []workload.InstanceStatus, pods map[int32][]*corev1.Pod, desired int32,
	serves func(*workload.InstanceStatus) bool, firstRebuilds map[int32]string) (indices []int32, reasons []string) {
	for i := range rows {
		row := &rows[i]
		if _, rebuilding := firstRebuilds[row.Index]; rebuilding {
			continue
		}
		if !workload.ReplacementRow(row) && workload.NeverServed(row) && failedWithoutRevisionOrPods(row, pods[row.Index]) {
			indices = append(indices, row.Index)
		}
	}
	if len(indices) == 0 {
		return nil, nil
	}
	_, covered := workload.UnavailableServingInstances(rows, desired, 0, serves)
	var protected int32
	for i := range rows {
		row := &rows[i]
		if !workload.ReplacementRow(row) && (!workload.NeverServed(row) || serves(row) || covered[row.Index]) {
			protected++
		}
	}
	kept := indices[:0]
	for _, index := range indices {
		if int32(len(kept)) >= desired-protected {
			break
		}
		if !covered[index] {
			kept = append(kept, index)
			reasons = append(reasons, fmt.Sprintf("Instance %d has no live pod after its attempt stopped", index))
		}
	}
	return kept, reasons
}

// attemptLeavingRotation names an attempt in flight on row that takes its
// pods out of rotation, empty when none is: a repair, which deletes the
// set and rebuilds it, or an update at a drain-first or in-place step,
// whose pod leaves the serving gate as the step opens. A surge keeps its
// old pod in rotation until its replacement serves, and a stopped attempt
// moves nothing, so neither is named.
func attemptLeavingRotation(row *workload.InstanceStatus) string {
	switch row.Phase {
	case workload.InstancePhaseRestarting:
		return "a repair in flight rebuilds its pods"
	case workload.InstancePhaseUpdating:
		op := row.Operation
		if op == nil || op.Type != workload.InstanceOperationUpdate {
			return ""
		}
		switch op.Step {
		case workload.UpdateStepSurge, workload.UpdateStepSurgeDrain, workload.UpdateStepSurgeDrainSettle, workload.UpdateStepGangSurgeTarget, workload.UpdateStepParked:
			return ""
		}
		return "an update attempt in flight takes its pods out of rotation"
	}
	return ""
}

// Wreckage is per-instance rollout debris keyed to a SUPERSEDED
// revision: state that no revision-diff update trigger can ever reach,
// because the trigger's predicate is "this instance must move to a
// different revision" while the wreckage sits at zero revision distance
// (a corrective roll-back) or on a third-party revision. Two shapes:
//
//   - GANG: a Failed source still carrying its gang-surge continuation
//     (Op{Update, SurgeIndex}) toward a revision that is no longer the
//     roll target. When the corrective target equals the source's
//     RunningRevision the trigger never fires, so the abandon
//     continuation must be dispatched explicitly.
//   - ALIEN PODS: live pods whose revision-hash label matches neither
//     the instance's RunningRevision nor the current roll target — the
//     dead pod an exhausted attempt toward a superseded revision left
//     behind (e.g. parked at the surge ordinal).
//
// Cleanup restores the invariant that nothing keyed to a superseded
// revision gates, steers, or occupies reconciliation.

// EvaluateWreckage is the pure wreckage predicate for one Instance.
// Plan consults it only for instances the update trigger declined
// (in-flight and re-triggered instances clean their own debris through
// the update machinery). instancePods must already be filtered to the
// instance's index; the clock is not read.
//
// Excluded by design: migrate-owned statuses (the migration record owns
// them), gang surge-target markers (a live marker is owned by its
// source; an orphaned one is collected by the plan's marker-liveness
// scale-down), and transient phases (Creating / Deleting / Restarting
// are not interruptible).
func EvaluateWreckage(s *workload.InstanceStatus, target *appsv1.ControllerRevision, instancePods []*corev1.Pod) bool {
	return leftoversOfAReplacedRevision(s, target, instancePods)
}

// leftoversOfAReplacedRevision reports a settled row that still carries
// pods of a revision it is not converging to, or a gang source whose kept
// surge targets one: what the cleanup removes.
func leftoversOfAReplacedRevision(s *workload.InstanceStatus, target *appsv1.ControllerRevision, instancePods []*corev1.Pod) bool {
	if s == nil || target == nil {
		return false
	}
	if isMigrateOwnedStatus(s) || isGangSurgeTargetMarker(s) {
		return false
	}
	// A parked attempt is settled in either phase its pods give it, so a
	// set it left on a withdrawn revision is wreckage while it serves too.
	if state := workload.StateOf(s); state != workload.StateReady && state != workload.StateFailed && state != workload.StateUpdateParked {
		return false
	}
	if failedGangSurgeContinuation(s, target.Name) {
		return true
	}
	return len(alienRevisionPods(s, target.Name, instancePods)) > 0
}

// HeldInstanceCleanup reports what the roll's partition does not keep on an
// Instance it holds. The partition keeps the Instance on the revision it
// serves and nothing else: a replacement built toward a revision the roll
// has since left is removed from beside the serving source, and once it is
// gone the Failed row it left behind returns to Ready on the revision it
// serves. A failed attempt toward the roll target is left as it is: its
// retry is a start on the Instance, which the partition refuses, and the
// hold the roll reports names it (HeldInstanceKeepsAFailedAttempt).
func HeldInstanceCleanup(s *workload.InstanceStatus, target *appsv1.ControllerRevision, instancePods []*corev1.Pod) bool {
	if leftoversOfAReplacedRevision(s, target, instancePods) {
		return true
	}
	return target != nil && failedAttemptOfALeftRevision(s, target.Name) && anyPodOfRevisionStanding(instancePods, s.RunningRevision)
}

// HeldInstanceKeepsAFailedAttempt reports a Failed row the partition holds
// whose attempt was toward the roll target and left a pod standing: the
// serving source beside a failed replacement, or the recreated set that
// never served once the source is gone. Either is a failed attempt the
// roll still wants, which only a start on the Instance replaces, and which
// the partition keeps from starting. A row with no pod left is the create
// pass's to rebuild and is not read here.
func HeldInstanceKeepsAFailedAttempt(s *workload.InstanceStatus, target *appsv1.ControllerRevision, instancePods []*corev1.Pod) bool {
	if s == nil || target == nil || s.Phase != workload.InstancePhaseFailed || workload.ClaimOf(s) != workload.OwnerNone {
		return false
	}
	if s.RunningRevision == "" || s.RunningRevision == target.Name || s.TargetRevision != target.Name {
		return false
	}
	return anyPodOfRevisionStanding(instancePods, s.RunningRevision) || anyPodOfRevisionStanding(instancePods, target.Name)
}

// failedAttemptOfALeftRevision reports a Failed row with no operation whose
// recorded target is neither the revision it runs nor the roll target: the
// attempt it ended was toward a revision the roll has since left.
func failedAttemptOfALeftRevision(s *workload.InstanceStatus, targetName string) bool {
	if s == nil || s.Phase != workload.InstancePhaseFailed || s.Operation != nil {
		return false
	}
	return s.RunningRevision != "" && s.RunningRevision != targetName &&
		s.TargetRevision != "" && s.TargetRevision != s.RunningRevision && s.TargetRevision != targetName
}

// anyPodOfRevisionStanding reports a pod of rev that is not on its way out.
func anyPodOfRevisionStanding(pods []*corev1.Pod, rev string) bool {
	want := query.RevisionFromName(rev)
	for _, pod := range pods {
		if pod != nil && pod.DeletionTimestamp == nil && query.RevisionFromPod(pod).Same(want) {
			return true
		}
	}
	return false
}

// failedGangSurgeContinuation reports the gang wreckage shape: a source
// Failed at its Surge step whose kept gang surge targets a revision other
// than the roll target; past that step the surge machine finishes the row.
func failedGangSurgeContinuation(s *workload.InstanceStatus, targetName string) bool {
	return s.Phase == workload.InstancePhaseFailed &&
		s.Operation != nil && s.Operation.Type == workload.InstanceOperationUpdate &&
		s.Operation.SurgeIndex != nil && s.Operation.Step == workload.UpdateStepSurge &&
		s.Operation.TargetRevision != targetName
}

// alienRevisionPods returns the instance's pods labeled with a revision
// that matches neither the instance's RunningRevision nor the current
// roll target. A pod the cleanup has already deleted stays an alien
// while it terminates: the row is the cleanup's until the object is
// gone, so no other pass reads the half-gone set as a loss of its own.
// Unlabeled pods are never selected (a pod without a revision label is the ordinal
// partition's business). An empty RunningRevision yields no aliens:
// with no recorded baseline, alienness is undecidable — that state is
// owned by the trigger's per-pod diff / adoption path, and deleting an
// unproven-but-innocent pod there would destroy the very pod adoption is
// waiting on.
func alienRevisionPods(s *workload.InstanceStatus, targetName string, pods []*corev1.Pod) []*corev1.Pod {
	if s.RunningRevision == "" {
		return nil
	}
	running := query.RevisionFromName(s.RunningRevision)
	target := query.RevisionFromName(targetName)
	var out []*corev1.Pod
	for _, pod := range pods {
		if pod == nil {
			continue
		}
		hash, ok := pod.Labels[query.LabelRevisionHash]
		if !ok || hash == "" {
			continue
		}
		rev := query.RevisionFromPod(pod)
		if rev.Same(running) || rev.Same(target) {
			continue
		}
		out = append(out, pod)
	}
	return out
}

// alienRevisionPodsReadLive is alienRevisionPods confirmed against the
// apiserver: every pod the pass's list shows on a revision the Instance
// neither runs nor rolls to is read live, and kept only while it still
// carries such a revision. An in-place roll moves a pod onto the target
// under the same name, so a list from before the patch shows a pod that
// serves the target as a leftover of the revision it left. The cleanup
// takes such pods out of rotation and deletes them, so it decides on the
// pod as the apiserver holds it. A pod gone since the list, or replaced
// under its name, is left to the next pass. A pod the list shows
// terminating is kept as listed, with no read: a terminating pod stays
// terminating until it is gone, and the cleanup only waits for it.
func alienRevisionPodsReadLive(ctx context.Context, deps workload.Deps, s *workload.InstanceStatus, targetName string, pods []*corev1.Pod) ([]*corev1.Pod, error) {
	listed := alienRevisionPods(s, targetName, pods)
	live := make([]*corev1.Pod, 0, len(listed))
	for _, pod := range listed {
		if pod.DeletionTimestamp != nil {
			live = append(live, pod)
			continue
		}
		fresh := &corev1.Pod{}
		if err := deps.Reader().Get(ctx, client.ObjectKeyFromObject(pod), fresh); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, err
		}
		if fresh.UID == pod.UID {
			live = append(live, fresh)
		}
	}
	return alienRevisionPods(s, targetName, live), nil
}

// CleanupWreckage abandons one instance's superseded-revision wreckage
// toward the CURRENT desired state — legal when target equals the
// instance's RunningRevision (the corrective roll-back), where the
// update machinery is unreachable. Effects route through the existing
// machinery:
//
//   - gang continuation → abandonFailedGangSurge (deletes the dead
//     replacement gang, drops its marker, records the failure on the
//     superseded revision's RetryBlock, resets the source Ready on its
//     running revision);
//   - alien-revision pods → taken out of rotation, then deleted on a later
//     pass, the same eviction the superseded-surge redirect applies to a
//     not-yet-promoted surge pod.
//
// The serving source is never touched: no serving-gate flip, no status
// stamp — the Create pass re-proves readiness on the pods at the row's
// active ordinals and promotes, the debris left to its deletion or to the
// force-delete sweep. done=true means no wreckage remains for this instance.
func CleanupWreckage(ctx context.Context, deps workload.Deps, input workload.ReconcileInput, plan workload.ComponentPlan, inst workload.InstancePlan, target *appsv1.ControllerRevision, instancePods []*corev1.Pod) (bool, error) {
	if deps.Client == nil {
		return false, fmt.Errorf("CleanupWreckage: nil client")
	}
	if target == nil {
		return true, nil
	}
	s := input.ObservedState.Instance(inst.Index)
	if s == nil {
		return true, nil
	}
	// A row the apiserver refused is left as the rejection left it until
	// the revision in force admits a fresh attempt.
	if parked, _ := rejectionParked(input, s); parked {
		return true, nil
	}

	if failedGangSurgeContinuation(s, target.Name) {
		return abandonFailedGangSurge(ctx, deps, input, plan, inst.Index, *s.Operation.SurgeIndex,
			s.RunningRevision, s.Operation.TargetRevision,
			instanceFailureReason(s, string(workload.EventReasonInstanceFailed)), instanceFailureCause(s), gangSurgeEnd{})
	}

	aliens, err := alienRevisionPodsReadLive(ctx, deps, s, target.Name, instancePods)
	if err != nil {
		return false, fmt.Errorf("re-read the pods listed on another revision (instance=%d): %w", inst.Index, err)
	}
	if current, err := cleanupInstanceCurrent(ctx, input, s, aliens); err != nil || !current {
		return false, err
	}
	if len(aliens) > 0 {
		return deleteSupersededRevisionPods(ctx, deps, input, inst.Index, aliens, target.Name)
	}
	// An Instance the partition holds rests on the revision it serves: once
	// the replacement of a revision the roll has left is gone, the Failed
	// row it left returns to Ready there. The roll may not take a held
	// Instance, so no attempt of the roll's would write that row.
	if failedAttemptOfALeftRevision(s, target.Name) && RollHeldIndices(input, plan, target)[inst.Index] &&
		anyPodOfRevisionStanding(instancePods, s.RunningRevision) {
		return false, returnHeldSourceToItsRevision(ctx, deps, input, inst.Index, s.RunningRevision, s.TargetRevision)
	}
	return true, nil
}

// returnHeldSourceToItsRevision writes a held Instance's Failed row Ready on
// the revision its source serves, after the replacement of a revision the
// roll has left is gone.
func returnHeldSourceToItsRevision(ctx context.Context, deps workload.Deps, input workload.ReconcileInput, idx int32, runningRev, leftRev string) error {
	// The promote's write and its other half, the running revision's retry
	// record prune.
	ready := status.ReadyOnRevisionMutation(idx, runningRev, input.Now())
	if err := input.MutateInstance(ctx, ready.Index, ready.Mutate); err != nil {
		return fmt.Errorf("return held source to its revision (instance=%d): %w", idx, err)
	}
	if err := status.RetryBlockPruneOnPromote(ctx, input, runningRev); err != nil {
		return fmt.Errorf("prune the retry record of revision %s (instance=%d): %w", runningRev, idx, err)
	}
	workload.RecordNormal(deps.Recorder, workload.EventTarget(input), workload.EventReasonSurgeAbandoned,
		"OMENative %s stays on revision %s, which the partition holds it on; its failed replacement toward %s, which no push asks for, is gone",
		workload.InstanceKey(input.Key.Component, idx), runningRev, leftRev)
	return nil
}

// unrouteServingPods takes the pods of idx that are still in rotation out of
// it under the delete-drain key, ahead of a deletion the caller issues on a
// later pass: deleting in the pass that unrouted gives the endpoint
// controllers no window to act on the withdrawal, and a bare delete drops
// the connections the pod carries. Reports whether the caller must stop here
// this pass: a pod left rotation, or refused consumed the apiserver's refusal
// of the patch (a nil refused leaves every refusal to the caller as an error).
func unrouteServingPods(ctx context.Context, deps workload.Deps, idx int32, pods []*corev1.Pod, refused func(*corev1.Pod, error) (bool, error)) (bool, error) {
	return unroutePodsUnder(ctx, deps, pods, podreadiness.WriterDeleteDrain, deleteDrainKey(idx), refused)
}

// unroutePodsUnder takes every pod of pods still in rotation out of it under
// the caller's writer key. A pod already terminating, one that has vanished,
// or one that came back under a new UID is out of rotation by other means
// already and is left alone. Reports whether the caller must stop here this
// pass: a pod left rotation, or refused consumed the apiserver's refusal.
func unroutePodsUnder(ctx context.Context, deps workload.Deps, pods []*corev1.Pod, writer, key string, refused func(*corev1.Pod, error) (bool, error)) (bool, error) {
	return unroutePodsWith(pods, podreadiness.IsServing, func(pod *corev1.Pod) error {
		return podreadiness.MarkPodNotServing(ctx, deps.Client, deps.Reader(), pod, writer, key)
	}, refused)
}

func unroutePodsWith(pods []*corev1.Pod, needsHold func(*corev1.Pod) bool, hold func(*corev1.Pod) error, refused func(*corev1.Pod, error) (bool, error)) (bool, error) {
	unrouted := false
	for _, pod := range pods {
		if pod == nil || pod.DeletionTimestamp != nil || !needsHold(pod) {
			continue
		}
		err := hold(pod)
		if err == nil {
			unrouted = true
			continue
		}
		if apierrors.IsNotFound(err) || errors.Is(err, podreadiness.ErrPodIdentityChanged) {
			continue
		}
		if refused != nil {
			if handled, derr := refused(pod, err); handled {
				return true, derr
			}
		}
		return false, fmt.Errorf("%s/%s: %w", pod.Namespace, pod.Name, err)
	}
	return unrouted, nil
}

// A cached attempt may remove its pods only while the replica and instance
// still match. Waiting for a terminating pod needs no replica read.
func cleanupInstanceCurrent(ctx context.Context, input workload.ReconcileInput, row *workload.InstanceStatus, pods []*corev1.Pod) (bool, error) {
	if input.ConfirmCleanupInstance == nil || !anyPodStanding(pods) {
		return true, nil
	}
	return input.ConfirmCleanupInstance(ctx, row)
}

// anyPodStanding reports whether any of pods is live and not terminating.
func anyPodStanding(pods []*corev1.Pod) bool {
	for _, pod := range pods {
		if pod != nil && pod.DeletionTimestamp == nil {
			return true
		}
	}
	return false
}

// A pod selected for cleanup can still be the only one its peer can use.
// The normal drain check applies while any selected pod can take requests.
func cleanupDrainAdmitted(input workload.ReconcileInput, pods []*corev1.Pod, target string) bool {
	if input.DrainGate == nil {
		return true
	}
	for _, pod := range pods {
		if readyForCleanupDrain(pod) {
			return drainAdmitted(input, pods, target)
		}
	}
	return true
}

// A Ready pod can still take requests while its OME serving condition is absent.
func readyForCleanupDrain(pod *corev1.Pod) bool {
	return pod != nil && pod.DeletionTimestamp == nil && !query.IsTerminalPod(pod) &&
		podreadiness.IsPodReady(pod) && !podreadiness.HeldNotServing(pod)
}

// deleteSupersededRevisionPods evicts an Instance's pods keyed to a revision
// it is not converging to — the wreckage sweep's aliens, and the pods a
// retired Create attempt still holds the names of. A pod that is still
// routed is taken out of rotation and left for the next pass: deleting it in
// the same pass gives the endpoint controllers no window to act on the
// withdrawal, and a bare delete drops the connections it is carrying.
// Deletes are counted on the expectations cache before they are issued, and
// compensated when the apiserver refuses, so the next pass reads a pod set
// it can trust. A pod already terminating is on its way out: it is neither
// unrouted nor deleted again, and the one expectation its delete recorded
// is the one its disappearance satisfies.
//
// done=false whenever there is still work here: outstanding expectations,
// a pod just unrouted, pods deleted that the next pass has to re-read, or
// pods still terminating.
func deleteSupersededRevisionPods(ctx context.Context, deps workload.Deps, input workload.ReconcileInput, idx int32, pods []*corev1.Pod, targetName string) (bool, error) {
	if !cleanupDrainAdmitted(input, pods, targetName) {
		return false, nil
	}
	refused := func(pod *corev1.Pod, err error) (bool, error) {
		return disposeRejectedRowWrite(ctx, deps, input, idx, pod.Name, err)
	}
	deleted, err := deletePodsOutsideRotation(ctx, deps, input, idx, pods, refused)
	if deleted > 0 {
		workload.RecordNormal(deps.Recorder, workload.EventTarget(input), workload.EventReasonSupersededWreckageCleaned,
			"OMENative %s deleted %d superseded-revision pod(s); current target %s",
			workload.InstanceKey(input.Key.Component, idx), deleted, targetName)
	}
	return false, err
}

// deletePodsOutsideRotation reports how many deletes the API server accepted.
// A pod taken out of service on this pass stays until a later pass.
func deletePodsOutsideRotation(ctx context.Context, deps workload.Deps, input workload.ReconcileInput, idx int32, pods []*corev1.Pod, refused func(*corev1.Pod, error) (bool, error), opts ...client.DeleteOption) (int, error) {
	cache := deps.ExpectationsCache()
	ns, owner, component := input.Key.Namespace, input.Key.OwnerName, input.Key.Component
	if !cache.Satisfied(ns, owner, component, idx) {
		return 0, nil
	}
	// A pod that was still carrying traffic goes on the next pass; one
	// already out of rotation has nothing to wait for and goes now. The
	// hold names the version selected for removal, so a pod that changed
	// since the selection waits for a new decision on a later pass.
	hold := podreadiness.Message{UserAgent: podreadiness.WriterDeleteDrain, Key: deleteDrainKey(idx)}
	needsHold := func(pod *corev1.Pod) bool {
		return podreadiness.IsServing(pod) || (readyForCleanupDrain(pod) && query.RoutedServiceForPod(owner, component, pod) != "")
	}
	unrouted, err := unroutePodsWith(pods, needsHold, func(pod *corev1.Pod) error {
		return podreadiness.MarkPodNotServingAtVersion(ctx, deps.Client, pod, hold)
	}, func(pod *corev1.Pod, err error) (bool, error) {
		if apierrors.IsConflict(err) {
			return true, nil
		}
		return refused(pod, err)
	})
	if err != nil {
		return 0, fmt.Errorf("unroute superseded-revision pod: %w", err)
	}
	if unrouted {
		return 0, nil
	}
	deleted := 0
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			continue
		}
		cache.ExpectDeletes(ns, owner, component, idx, 1)
		version := client.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}
		deleteOpts := make([]client.DeleteOption, 0, len(opts)+1)
		deleteOpts = append(deleteOpts, opts...)
		deleteOpts = append(deleteOpts, version)
		if err := deps.Client.Delete(ctx, pod, deleteOpts...); err != nil {
			cache.ObservedDelete(ns, owner, component, idx)
			if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
				continue
			}
			if handled, derr := refused(pod, err); handled {
				return 0, derr
			}
			return 0, fmt.Errorf("delete superseded-revision pod %s/%s: %w", pod.Namespace, pod.Name, err)
		}
		deleted++
	}
	return deleted, nil
}
