package inferencereplica

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// resetInstancesRequest is the parsed ome.io/reset-instances value:
// every Failed Instance, or an explicit index list in request order.
type resetInstancesRequest struct {
	all     bool
	indices []int32
}

// resetSkip records one requested Instance the reset left alone and why.
type resetSkip struct {
	index  int32
	reason string
}

// consumeResetInstancesRequest reads the rebuild request an operator leaves on the replica.
// The annotation names individual instances or requests all eligible instances.
// OME records the outcome before removing the annotation so an interrupted request can run again.
func (r *Reconciler) consumeResetInstancesRequest(ctx context.Context, log logr.Logger, ir *v1beta1.InferenceReplica, parent *v1beta1.InferenceService) (requeue bool, err error) {
	val, present := ir.Annotations[constants.ResetInstancesAnnotationKey]
	if !present {
		return false, nil
	}
	eventTarget := client.Object(ir)
	if parent != nil {
		eventTarget = parent
	}

	req, perr := parseResetInstancesValue(val)
	if perr != nil {
		log.Info("Instance reset requested with a malformed value; consuming as no-op",
			"value", val, "error", perr.Error())
		r.recordResetRejected(eventTarget, ir, val, perr)
	} else {
		reset, skipped, rerr := r.resetInstances(ctx, log, ir, req)
		if rerr != nil {
			// Keep the annotation so the next pass can finish the request.
			return false, fmt.Errorf("reset instances (%s=%q): %w", constants.ResetInstancesAnnotationKey, val, rerr)
		}
		r.recordResetOutcome(eventTarget, ir, reset, skipped)
	}

	key := client.ObjectKeyFromObject(ir)
	return r.acknowledgeRequest(ctx, ir, "reset-instances annotation", func(ctx context.Context) (client.Object, error) {
		fresh := &v1beta1.InferenceReplica{}
		return fresh, r.APIReader.Get(ctx, key, fresh)
	}, constants.ResetInstancesAnnotationKey)
}

// recordResetRejected publishes the one Warning a malformed request earns.
func (r *Reconciler) recordResetRejected(target client.Object, ir *v1beta1.InferenceReplica, val string, perr error) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(target, corev1.EventTypeWarning, string(workloadtypes.EventReasonInstancesResetRejected),
		"InferenceReplica %s/%s component=%s: %s=%q rejected: %v; nothing reset",
		ir.Namespace, ir.Name, ir.Spec.Component, constants.ResetInstancesAnnotationKey, val, perr)
}

// recordResetOutcome publishes what a well-formed request did: one event
// naming the Instances reset, and one naming the Instances skipped or, when
// nothing was reset and nothing skipped, that no Instance was Failed.
func (r *Reconciler) recordResetOutcome(target client.Object, ir *v1beta1.InferenceReplica, reset []int32, skipped []resetSkip) {
	if r.Recorder == nil {
		return
	}
	if len(reset) > 0 {
		r.Recorder.Eventf(target, corev1.EventTypeNormal, string(workloadtypes.EventReasonInstancesReset),
			"InferenceReplica %s/%s component=%s: reset instance(s) %s at operator request (%s annotation): pods deleted and preserved operation cleared; the lifecycle passes rebuild them",
			ir.Namespace, ir.Name, ir.Spec.Component, formatIndices(reset), constants.ResetInstancesAnnotationKey)
	}
	switch {
	case len(skipped) > 0:
		r.Recorder.Eventf(target, corev1.EventTypeNormal, string(workloadtypes.EventReasonInstancesResetSkipped),
			"InferenceReplica %s/%s component=%s: reset skipped for instance(s) %s",
			ir.Namespace, ir.Name, ir.Spec.Component, formatSkips(skipped))
	case len(reset) == 0:
		r.Recorder.Eventf(target, corev1.EventTypeNormal, string(workloadtypes.EventReasonInstancesResetSkipped),
			"InferenceReplica %s/%s component=%s: reset requested for all instances but none is Failed; nothing to reset",
			ir.Namespace, ir.Name, ir.Spec.Component)
	}
}

// resetInstances reports which instances the operator's request reset or skipped.
// If a later instance fails, the caller receives the results of the work already done.
func (reconciler *Reconciler) resetInstances(requestContext context.Context, logger logr.Logger, ir *v1beta1.InferenceReplica, request resetInstancesRequest) (reset []int32, skipped []resetSkip, resetError error) {
	candidates, skipped := resetCandidates(ir, request)
	if len(candidates) == 0 {
		return nil, skipped, nil
	}
	work := reconciler.prepareInstanceReset(ir)
	for _, index := range candidates {
		reason, resetError := reconciler.resetInstance(requestContext, logger, work, index)
		if resetError != nil {
			return reset, skipped, resetError
		}
		if reason != "" {
			skipped = append(skipped, resetSkip{index: index, reason: reason})
			continue
		}
		reset = append(reset, index)
	}
	return reset, skipped, nil
}

type instanceReset struct {
	key            workloadtypes.Key
	expectations   *workloadtypes.Expectations
	mutateInstance func(context.Context, int32, func(*workloadtypes.InstanceStatus) bool) error
}

// All instances in the request share the replica identity, status writer and delete expectations.
func (reconciler *Reconciler) prepareInstanceReset(ir *v1beta1.InferenceReplica) instanceReset {
	key := buildKey(ir)
	expectations := reconciler.Expectations
	if expectations == nil {
		expectations = workloadtypes.DefaultExpectations
	}
	return instanceReset{
		key:            key,
		expectations:   expectations,
		mutateInstance: buildMutateInstance(reconciler.statusWriter(), reconciler.liveReader(), ir),
	}
}

// resetInstance gives a skip reason if any pod still serves or there is nothing left to reset.
// After the deletes, clearing an ended update sets its phase to Failed and keeps the last failure.
func (reconciler *Reconciler) resetInstance(requestContext context.Context, logger logr.Logger, work instanceReset, index int32) (string, error) {
	key := work.key
	pods, resetError := query.LiveListPodsForInstance(requestContext, reconciler.APIReader, key.Namespace, key.OwnerName, key.Component, index)
	if resetError != nil {
		return "", fmt.Errorf("list pods (instance=%d): %w", index, resetError)
	}
	if anyPodServing(pods) {
		return "still serving", nil
	}
	deleted, resetError := reconciler.deleteInstancePods(requestContext, work.expectations, key, index, pods)
	if resetError != nil {
		return "", resetError
	}
	cleared, resetError := status.ClearFailedInstanceOperation(requestContext, work.mutateInstance, index)
	if resetError != nil {
		return "", fmt.Errorf("clear preserved operation (instance=%d): %w", index, resetError)
	}
	if deleted == 0 && !cleared {
		return "nothing to reset", nil
	}
	logger.Info("Failed Instance reset at operator request",
		"instance", index, "podsDeleted", deleted, "operationCleared", cleared)
	return "", nil
}

// resetCandidates considers Failed instances and instances whose Update has ended.
// An explicit list gets a reason for each skipped index. "all" processes the selected indices in order.
func resetCandidates(ir *v1beta1.InferenceReplica, request resetInstancesRequest) (candidates []int32, skipped []resetSkip) {
	statuses := make(map[int32]*v1beta1.OMENativeInstanceStatus, len(ir.Status.InstanceStatuses))
	for i := range ir.Status.InstanceStatuses {
		statuses[ir.Status.InstanceStatuses[i].Index] = &ir.Status.InstanceStatuses[i]
	}

	selection := &resetSelection{}
	if request.all {
		collectAllTargets(selection, statuses)
	} else {
		collectListedTargets(selection, statuses, request.indices)
	}
	return selection.candidates, selection.skipped
}

type resetSelection struct {
	candidates []int32
	skipped    []resetSkip
}

func (selection *resetSelection) admit(index int32) {
	selection.candidates = append(selection.candidates, index)
}

func (selection *resetSelection) skip(index int32, reason string) {
	selection.skipped = append(selection.skipped, resetSkip{index: index, reason: reason})
}

// An "all" request reports ownership only for instances that qualify by phase or ended Update.
func collectAllTargets(selection *resetSelection, byIndex map[int32]*v1beta1.OMENativeInstanceStatus) {
	for _, index := range sortedIndicesForResetAll(byIndex) {
		selectOrSkipByOwner(selection, index, byIndex[index])
	}
}

// An "all" request processes instances in index order regardless of the order of the status rows.
func sortedIndicesForResetAll(byIndex map[int32]*v1beta1.OMENativeInstanceStatus) []int32 {
	indices := make([]int32, 0, len(byIndex))
	for index, row := range byIndex {
		indices = appendIfAddressable(indices, index, row)
	}
	sort.Slice(indices, func(i, j int) bool { return indices[i] < indices[j] })
	return indices
}

func appendIfAddressable(indices []int32, index int32, row *v1beta1.OMENativeInstanceStatus) []int32 {
	if !resetAddressable(row) {
		return indices
	}
	return append(indices, index)
}

// An explicit request reports every named index in request order, including indices without a status.
func collectListedTargets(selection *resetSelection, byIndex map[int32]*v1beta1.OMENativeInstanceStatus, indices []int32) {
	for _, index := range indices {
		classifyRequestedIndex(selection, byIndex, index)
	}
}

// Check the phase before ownership so a running instance gets its phase as the reason.
func classifyRequestedIndex(selection *resetSelection, byIndex map[int32]*v1beta1.OMENativeInstanceStatus, index int32) {
	row, ok := byIndex[index]
	switch {
	case !ok:
		selection.skip(index, "no such instance")
	case !resetAddressable(row):
		selection.skip(index, "Phase="+string(row.Phase))
	default:
		selectOrSkipByOwner(selection, index, row)
	}
}

// An update or migration can still own a Failed instance. Its owner appears in the skip reason.
func selectOrSkipByOwner(selection *resetSelection, index int32, row *v1beta1.OMENativeInstanceStatus) {
	if !resetOwnsRow(row) {
		selection.skip(index, "owned by "+string(row.Operation.Type))
		return
	}
	selection.admit(index)
}

// An ended Update can still have pods that give the instance a Ready or Updating phase.
func resetAddressable(row *v1beta1.OMENativeInstanceStatus) bool {
	return row.Phase == v1beta1.OMENativeInstanceFailed ||
		workloadtypes.OperationParked(v1beta1convert.InstanceOperationToWorkload(row.Operation))
}

// The ownership check also needs the failure reason and any index reserved for a replacement.
func resetOwnsRow(row *v1beta1.OMENativeInstanceStatus) bool {
	converted := v1beta1convert.InstanceStatusToWorkload(*row)
	return status.ResetOwnsRow(&converted)
}

// deleteInstancePods deletes every pod of the Instance that is not already
// terminating and counts the deletes that landed. The expectation is
// recorded before each delete and taken back when the delete fails; a pod
// that was already gone is not counted and stops nothing.
func (r *Reconciler) deleteInstancePods(ctx context.Context, expectations *workloadtypes.Expectations, key workloadtypes.Key, idx int32, pods []*corev1.Pod) (int, error) {
	deleted := 0
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			continue
		}
		expectations.ExpectDeletes(key.Namespace, key.OwnerName, key.Component, idx, 1)
		if derr := r.Delete(ctx, pod); derr != nil {
			expectations.ObservedDelete(key.Namespace, key.OwnerName, key.Component, idx)
			if apierrors.IsNotFound(derr) {
				continue
			}
			return deleted, fmt.Errorf("delete pod %s/%s (instance=%d): %w", pod.Namespace, pod.Name, idx, derr)
		}
		deleted++
	}
	return deleted, nil
}

// anyPodServing reports whether any pod is in the serving rotation
// (ome.io/serving=True), the same predicate the Restart drain reads.
func anyPodServing(pods []*corev1.Pod) bool {
	for _, pod := range pods {
		if podreadiness.IsServing(pod) {
			return true
		}
	}
	return false
}

// parseResetInstancesValue parses the annotation value: "all", or a
// comma-separated list of non-negative Instance indices (surrounding
// whitespace tolerated, duplicates collapsed in first-seen order).
// Anything else — including an empty value or an empty list entry — is
// malformed.
func parseResetInstancesValue(val string) (resetInstancesRequest, error) {
	trimmed := strings.TrimSpace(val)
	if trimmed == constants.ResetInstancesAll {
		return resetInstancesRequest{all: true}, nil
	}
	if trimmed == "" {
		return resetInstancesRequest{}, fmt.Errorf("expected %q or a comma-separated list of instance indices", constants.ResetInstancesAll)
	}
	seen := make(map[int32]struct{})
	var indices []int32
	for _, part := range strings.Split(trimmed, ",") {
		part = strings.TrimSpace(part)
		n, err := strconv.ParseInt(part, 10, 32)
		if err != nil || n < 0 {
			return resetInstancesRequest{}, fmt.Errorf("%q is not a non-negative instance index", part)
		}
		idx := int32(n)
		if _, dup := seen[idx]; dup {
			continue
		}
		seen[idx] = struct{}{}
		indices = append(indices, idx)
	}
	return resetInstancesRequest{indices: indices}, nil
}

// formatIndices renders indices as a comma-separated list ("13,14").
func formatIndices(indices []int32) string {
	parts := make([]string, len(indices))
	for i, idx := range indices {
		parts[i] = strconv.FormatInt(int64(idx), 10)
	}
	return strings.Join(parts, ",")
}

// formatSkips renders skipped indices with their reasons
// ("7 (Phase=Ready), 99 (no such instance)").
func formatSkips(skips []resetSkip) string {
	parts := make([]string, len(skips))
	for i, s := range skips {
		parts[i] = fmt.Sprintf("%d (%s)", s.index, s.reason)
	}
	return strings.Join(parts, ", ")
}
