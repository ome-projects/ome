package coordination

import (
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The summary can still include an engine whose row already records a loss.
// When the replica has only a summary, it supplies the serving count.
func servingCountForBudget(rows []workloadtypes.InstanceStatus, published int32, serves func(*workloadtypes.InstanceStatus) bool) int32 {
	if len(rows) == 0 {
		return published
	}
	var serving int32
	for i := range rows {
		if serves(&rows[i]) {
			serving++
		}
	}
	return min(serving, published)
}

// unavailableInstancesClause names the outages that spend the budget, in order of each reason's lowest index.
func unavailableInstancesClause(published []v1beta1.OMENativeInstanceStatus, rows []workloadtypes.InstanceStatus,
	covered map[int32]bool, desired int32, serves func(*workloadtypes.InstanceStatus) bool) string {
	var downRows []*v1beta1.OMENativeInstanceStatus
	for i := range published {
		row := &published[i]
		if !covered[row.Index] && publishedInstanceUnavailable(row, &rows[i], desired, serves) {
			downRows = append(downRows, row)
		}
	}
	if len(downRows) == 0 {
		return ""
	}
	sort.Slice(downRows, func(i, j int) bool { return downRows[i].Index < downRows[j].Index })
	groups := groupUnavailableByReason(downRows)
	parts := make([]string, 0, len(groups))
	for _, group := range groups {
		parts = append(parts, group.description())
	}
	return "; counted as unavailable: " + strings.Join(parts, ", ")
}

// An instance can spend the budget after it has served. A replacement counts with its source.
func publishedInstanceUnavailable(published *v1beta1.OMENativeInstanceStatus, row *workloadtypes.InstanceStatus,
	desired int32, serves func(*workloadtypes.InstanceStatus) bool) bool {
	return !workloadtypes.NeverServed(row) && !workloadtypes.ReplacementRow(row) &&
		!deletingOutsideRequestedSize(published, desired) && !serves(row)
}

// An instance can keep a high index after a move. It leaves the count there when deletion starts.
func deletingOutsideRequestedSize(row *v1beta1.OMENativeInstanceStatus, desired int32) bool {
	return row.Index >= desired && row.Phase == v1beta1.OMENativeInstanceDeleting
}

// unavailableGroup lists the indices that share a reason, in ascending order.
type unavailableGroup struct {
	reason   string
	ordinals []int32
}

// groupUnavailableByReason keeps the order in which each reason first appears among the sorted instances.
func groupUnavailableByReason(rows []*v1beta1.OMENativeInstanceStatus) []unavailableGroup {
	var groups []unavailableGroup
	positionByReason := make(map[string]int)
	for _, row := range rows {
		reason := unavailableReason(row)
		position, found := positionByReason[reason]
		if !found {
			position = len(groups)
			positionByReason[reason] = position
			groups = append(groups, unavailableGroup{reason: reason})
		}
		group := &groups[position]
		group.ordinals = append(group.ordinals, row.Index)
	}
	return groups
}

// description lists the indices together so the hold gives their shared reason once.
func (group unavailableGroup) description() string {
	noun := "Instance"
	if len(group.ordinals) > 1 {
		noun = "Instances"
	}
	return fmt.Sprintf("%s %s %s", noun, ordinalSpans(group.ordinals), group.reason)
}

// unavailableReason describes what took an instance out of service.
func unavailableReason(row *v1beta1.OMENativeInstanceStatus) string {
	if row.Phase == v1beta1.OMENativeInstancePending || row.Phase == v1beta1.OMENativeInstanceCreating ||
		(row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationCreate) {
		return "being rebuilt"
	}
	switch row.Phase {
	case v1beta1.OMENativeInstanceUpdating:
		return "being updated"
	case v1beta1.OMENativeInstanceRestarting:
		return "restarting"
	case v1beta1.OMENativeInstanceMigrating:
		return "migrating"
	case v1beta1.OMENativeInstanceDeleting:
		return "being deleted"
	case v1beta1.OMENativeInstanceFailed:
		return "Failed"
	}
	return "not serving"
}

// ordinalSpans writes ordinals, given in ascending order, as a list in
// which three or more in a row read as a span: "3", "3, 7", "12 to 23",
// "3, 12 to 23".
func ordinalSpans(ordinals []int32) string {
	var parts []string
	for i := 0; i < len(ordinals); {
		j := i
		for j+1 < len(ordinals) && ordinals[j+1] == ordinals[j]+1 {
			j++
		}
		switch {
		case j-i >= 2:
			parts = append(parts, fmt.Sprintf("%d to %d", ordinals[i], ordinals[j]))
			i = j + 1
		default:
			parts = append(parts, strconv.Itoa(int(ordinals[i])))
			i++
		}
	}
	return strings.Join(parts, ", ")
}

// podsPerInstance is the pod count one Instance of the replica needs in
// rotation to count as serving: the sum of its runner sizes, one when the
// spec records no runner.
func podsPerInstance(ir *v1beta1.InferenceReplica) int32 {
	return podsAtWorkerSize(ir, 0, false)
}

func podsAtWorkerSize(ir *v1beta1.InferenceReplica, workers int32, recorded bool) int32 {
	if recorded {
		// A gang needs its leader and the workers recorded on its revision.
		return 1 + workers
	}
	var n int32
	for _, r := range ir.Spec.Runners {
		n += r.Size
	}
	return max(n, 1)
}

// FirstRebuilds maps each new engine to the revision its stopped update needs to retry.
// An empty revision means its replacement has already started.
type FirstRebuilds map[int32]string

// RetryHold lets the replacement claim its due retry first when the group cannot start both engines.
func (first FirstRebuilds) RetryHold(room int32, block *workloadtypes.RetryBlock, current string, partition *int32, now time.Time) string {
	if int32(len(first)) <= room || !replacementRetryDue(block, now) {
		return ""
	}
	if !replacementUsesRetryTarget(current, block.TargetRevision, partition) {
		return ""
	}
	count, lowest := first.waitingForRevision(block.TargetRevision)
	if count > room {
		return fmt.Sprintf("Waiting for instance %d to start its replacement. Check its pods and retry status.", lowest)
	}
	return ""
}

// A retry is due once its delay expires. A retry without a recorded time can start immediately.
func replacementRetryDue(block *workloadtypes.RetryBlock, now time.Time) bool {
	return block != nil && block.State == workloadtypes.RetryBlockBackoff &&
		(block.NextRetryAt == nil || !now.Before(block.NextRetryAt.Time))
}

// New engines use the retry's target unless a canary step keeps them on the current revision.
func replacementUsesRetryTarget(current, target string, partition *int32) bool {
	desired := workloadtypes.WorkloadDesiredSpec{Pacing: &workloadtypes.WorkloadPacing{Partition: partition}}
	observed := workloadtypes.WorkloadObservedState{CurrentRevision: current}
	return query.NewInstanceRevision(desired, &observed, target) == ""
}

// waitingForRevision counts replacements still waiting for this target and finds their lowest index.
func (first FirstRebuilds) waitingForRevision(target string) (count, lowest int32) {
	for index, revision := range first {
		if revision == "" || revision != target {
			continue
		}
		if count == 0 || index < lowest {
			lowest = index
		}
		count++
	}
	return count, lowest
}

// FirstRebuildsOutsideBudget lists engines that never served and whose stopped update needs new pods.
// When extra or outdated counts could hide another outage, the group keeps its full count.
func FirstRebuildsOutsideBudget(rows []workloadtypes.InstanceStatus, pods map[int32][]*corev1.Pod, desired, serving int32,
	podCount func(*workloadtypes.InstanceStatus) int32) FirstRebuilds {
	if serving >= desired {
		return nil
	}
	var first FirstRebuilds
	for i := range rows {
		row := &rows[i]
		if row.Index >= 0 && row.Index < desired && firstRebuild(row, pods[row.Index]) {
			if first == nil {
				first = make(FirstRebuilds)
			}
			revision := ""
			if workloadtypes.OperationParked(row.Operation) {
				revision = row.TargetRevision
			}
			first[row.Index] = revision
		}
	}
	if len(first) != 0 && !servingCountFitsDesiredRows(rows, desired, serving, podCount) {
		return nil
	}
	return first
}

func servingCountFitsDesiredRows(rows []workloadtypes.InstanceStatus, desired, serving int32, podCount func(*workloadtypes.InstanceStatus) int32) bool {
	seen := make(map[int32]bool, len(rows))
	var servingDesired int32
	for i := range rows {
		row := &rows[i]
		if row.Index < 0 || row.Index >= desired {
			continue
		}
		if seen[row.Index] {
			return false
		}
		seen[row.Index] = true
		if workloadstatus.InstanceMeetsThreshold(row.PodCount, row.ServingPodCount, podCount(row)) {
			servingDesired++
		}
	}
	return serving <= servingDesired
}

// An engine on its first rebuild keeps the stopped update's target while Create replaces its missing pods.
func firstRebuild(row *workloadtypes.InstanceStatus, pods []*corev1.Pod) bool {
	if hasServedBeforeRebuild(row) || !keepsOperationTarget(row) {
		return false
	}
	if failedWithStoppedUpdate(row) {
		return query.LivePodCount(pods) == 0
	}
	return creatingAfterFailure(row) && !slices.ContainsFunc(pods, servingRoutedPod)
}

// A zero ready time still permits a first rebuild when the engine has no running revision or serving pods.
func hasServedBeforeRebuild(row *workloadtypes.InstanceStatus) bool {
	return row.RunningRevision != "" || !row.ReadySince.IsZero() || row.ServingPodCount != 0
}

// The row and its operation must agree on the revision the replacement needs.
func keepsOperationTarget(row *workloadtypes.InstanceStatus) bool {
	return row.Operation != nil && row.TargetRevision != "" && row.TargetRevision == row.Operation.TargetRevision
}

// A failed engine keeps the stopped update while it waits for replacement pods.
func failedWithStoppedUpdate(row *workloadtypes.InstanceStatus) bool {
	return row.Phase == workloadtypes.InstancePhaseFailed && workloadtypes.OperationParked(row.Operation)
}

// A create with a failure record can already be replacing the first set of pods.
func creatingAfterFailure(row *workloadtypes.InstanceStatus) bool {
	return row.Phase == workloadtypes.InstancePhaseCreating &&
		row.Operation.Type == workloadtypes.InstanceOperationCreate && row.LastFailure != nil
}

// A ready worker alone cannot serve traffic for the instance.
func servingRoutedPod(pod *corev1.Pod) bool {
	return query.RoutedRunner(pod) && podreadiness.ReadyAndServing(pod)
}

// The revision whose width a row reads: the one it runs, else the one it moves to.
func budgetRowRevision(row *workloadtypes.InstanceStatus) string {
	if row.RunningRevision != "" {
		return row.RunningRevision
	}
	if row.TargetRevision != "" || row.Operation == nil {
		return row.TargetRevision
	}
	return row.Operation.TargetRevision
}

// A live pod carries the width of its revision.
func readRevisionWidths(pods []*corev1.Pod) map[string]int32 {
	var byRevision map[string]int32
	for _, pod := range pods {
		if pod == nil {
			continue
		}
		hash := query.RevisionFromPod(pod).Hash()
		if width, ok := query.RenderedGangWidth(pod); ok && hash != "" {
			if byRevision == nil {
				byRevision = make(map[string]int32)
			}
			byRevision[hash] = width
		}
	}
	return byRevision
}

// The saved revision describes the source's gang after its last pod leaves.
// The published counts can still include both the source and its replacement.
func (ctx GateContext) completePairWidths(ir *v1beta1.InferenceReplica, rows []workloadtypes.InstanceStatus, widths map[string]int32) (map[string]int32, error) {
	desired := podsPerInstance(ir)
	names, partial := missingPairWidths(rows, widths, ir.Status.UpdateRevision, desired)
	if len(names) == 0 {
		return widths, nil
	}
	sizes, err := revision.WorkerSizesByRevision(ctx.Ctx, ctx.Reads, ir.Namespace, names)
	if err != nil {
		return nil, err
	}
	base := desired
	for _, runner := range ir.Spec.Runners {
		if runner.Name == v1beta1.RunnerNameWorker {
			base -= runner.Size
		}
	}
	for _, name := range names {
		size, ok := sizes[name]
		if !ok && partial[name] {
			return nil, fmt.Errorf("cannot determine how many pods served together on revision %s", name)
		}
		if ok {
			if widths == nil {
				widths = make(map[string]int32, len(sizes))
			}
			widths[query.RevisionHashFromControllerRevisionName(name)] = base + size
		}
	}
	return widths, nil
}

// A published pair member below the requested width may still have served at its own width.
func missingPairWidths(rows []workloadtypes.InstanceStatus, widths map[string]int32, target string, desired int32) ([]string, map[string]bool) {
	var names []string
	var partial map[string]bool
	for i := range rows {
		row := &rows[i]
		if row.ServingPodCount == 0 || row.Operation == nil || (row.Operation.SurgeIndex == nil && !workloadtypes.ReplacementRow(row)) {
			continue
		}
		name := budgetRowRevision(row)
		if name == "" || name == target || widths[query.RevisionHashFromControllerRevisionName(name)] > 0 {
			continue
		}
		if partial == nil {
			partial = make(map[string]bool)
		}
		if _, seen := partial[name]; !seen {
			names = append(names, name)
		}
		partial[name] = partial[name] || row.ServingPodCount < desired
	}
	return names, partial
}
