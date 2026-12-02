package evidence

import (
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// CrashLoopWedge reports whether a Ready, operation-free row holds a pod
// out of service on the Component's current revision for longer than the
// configured stuck-pod grace — parked in a terminal kubelet waiting
// reason, or promoted and then unready (PodUnreadyPastGrace) — and names
// the wedge for the repair's Reason. When no pod is past the grace yet,
// the third result is how long the earliest such pod has left in it,
// zero when none is parked or unready: a gang is a wedge as soon as any
// member is, so the earliest grace end is when this reading can change.
//
// Three things keep it narrow:
//
//   - The grace comes from lifecycle.stuckPodGracePeriod. A parked pod
//     measures it from its creation (PodWedgedPastGrace): the time a pod
//     gets to come up, after which a parked pod is a wedge at once. An
//     unready pod measures it from the moment its containers last
//     stopped being ready. Unset disables the shape, exactly as it
//     disables the fast escalation.
//   - An off-revision wedge is a leftover, not this row's workload:
//     there is no revision for a rebuild to land on, and the escalation
//     pass owns that pod through its wedged-pod edge to Failed.
//   - A fully serving pod set is never a wedge on the strength of a
//     container waiting reason: the Instance is answering traffic.
//
// Evidence only. Whether the repair may actually open — the RetryBlock
// held against the revision, the unavailability budget, the coordination
// gate, whether the row's set is one the unready shape is read for —
// belongs to the restart pass that reads this.
func CrashLoopWedge(input types.ReconcileInput, s *types.InstanceStatus, expected int32, pods []*corev1.Pod) (string, bool, time.Duration) {
	pod, reason, graceLeft := CrashLoopWedgedPod(input, s, expected, pods, true)
	if pod == nil {
		return "", false, graceLeft
	}
	return WedgeReason(pod, reason), true, 0
}

// WedgeReason names a wedge for a repair's Reason: the terminal waiting reason
// the pod is parked in, or the kubelet's reason for a pod unready after serving.
func WedgeReason(pod *corev1.Pod, reason string) string {
	if types.IsTerminalWaitingReason(reason) {
		return fmt.Sprintf("pod %s wedged in %s past the stuck-pod grace", pod.Name, reason)
	}
	return fmt.Sprintf("pod %s unready (%s) past the stuck-pod grace after serving", pod.Name, reason)
}

// CrashLoopWedgedPod checks the component's current revision for a pod in a
// terminal wait or, when requested, a pod that lost readiness after serving.
func CrashLoopWedgedPod(input types.ReconcileInput, row *types.InstanceStatus, expected int32, pods []*corev1.Pod, includeUnready bool) (*corev1.Pod, string, time.Duration) {
	return CrashLoopWedgedPodOn(input, row, expected, pods, input.ObservedState.CurrentRevision, includeUnready)
}

// CrashLoopWedgedPodOn checks the requested revision. Among pods at or past grace,
// terminal waits take priority over lost readiness. When none qualifies, it returns
// the shortest remaining grace period, or zero if no timer is running.
func CrashLoopWedgedPodOn(input types.ReconcileInput, row *types.InstanceStatus, expected int32, pods []*corev1.Pod, revision string, includeUnready bool) (*corev1.Pod, string, time.Duration) {
	grace := input.StuckPodGrace
	if !readyRowWithoutOperation(row) || grace <= 0 || query.PodSetFullyServing(pods, expected) {
		return nil, "", 0
	}
	members := liveOnRevision(pods, query.RevisionFromName(revision))
	now := input.Now()
	pod, reason, graceLeft := firstPodInTerminalWaitPastGrace(members, now, grace)
	if pod != nil || !includeUnready {
		return pod, reason, graceLeft
	}
	return firstPodUnreadyPastGraceAfterServing(members, now, grace, graceLeft)
}

// A Ready row can be checked for repair when no operation owns its pods.
func readyRowWithoutOperation(row *types.InstanceStatus) bool {
	return row != nil && row.Phase == types.InstancePhaseReady && row.Operation == nil
}

// A pod in back-off or another terminal wait gets its grace period from creation.
func firstPodInTerminalWaitPastGrace(pods []*corev1.Pod, now time.Time, grace time.Duration) (*corev1.Pod, string, time.Duration) {
	var graceLeft time.Duration
	for _, pod := range pods {
		if reason, waiting := PodWedgedPastGrace(pod, now, grace); waiting {
			return pod, reason, 0
		}
		graceLeft = types.EarliestPositive(graceLeft, TerminalWaitingGraceLeft(pod, now, grace))
	}
	return nil, "", graceLeft
}

// A pod that lost readiness after serving gets its grace period from that loss.
// A pod that never became ready leaves the remaining wait alone.
func firstPodUnreadyPastGraceAfterServing(pods []*corev1.Pod, now time.Time, grace, graceLeft time.Duration) (*corev1.Pod, string, time.Duration) {
	for _, pod := range pods {
		if PodUnreadyPastGrace(pod, now, grace) {
			return pod, ReasonContainersNotReady, 0
		}
		graceLeft = types.EarliestPositive(graceLeft, UnreadyGraceLeft(pod, now, grace))
	}
	return nil, "", graceLeft
}

// podOutOfService reports whether a live pod is provably out of service: parked
// in a terminal kubelet waiting reason, or promoted and unready past grace. The
// one reading the budgets, the gate exemption and the repair share.
func podOutOfService(pod *corev1.Pod, now time.Time, grace time.Duration) bool {
	if _, parked := terminalWaitingReason(pod); parked {
		return true
	}
	return PodUnreadyPastGrace(pod, now, grace)
}

// PodSetServesNothing reports whether a non-empty pod set is provably
// out of service: no routed pod is in rotation, and every live routed pod
// is either in a terminal phase or out of service (podOutOfService). A
// start that replaces such a set opens no new unavailability, and the
// coordination gate already counts that unavailability in its serving-based
// unavailability. A pod that is merely not yet Ready, or unready for
// less than grace, is not counted: its wait may still resolve, so
// replacing it is charged like any start.
//
// A gang serves through its leader. Its workers are never members of the
// routing Service (query.RoutedRunner), so a worker that is Ready proves
// no service and a worker that is not has no wedge to show: the verdict
// rests on the routed members alone.
func PodSetServesNothing(pods []*corev1.Pod, now time.Time, grace time.Duration) bool {
	for _, pod := range pods {
		if podRoutedMember(pod) && (podreadiness.ReadyAndServing(pod) || !podOutOfService(pod, now, grace)) {
			return false
		}
	}
	return countLive(pods) > 0
}

// podLive reports a pod of a set that is present and not being deleted.
func podLive(pod *corev1.Pod) bool {
	return pod != nil && pod.DeletionTimestamp == nil
}

// podPresent reports a live pod not in a terminal phase: a pod the serving
// count reads.
func podPresent(pod *corev1.Pod) bool {
	return podLive(pod) && !query.IsTerminalPod(pod)
}

// podRoutedMember reports a present pod that can be in rotation: a member of
// the routing Service. A gang serves through its leader and its workers are
// never routed, so a worker's readiness proves nothing about service.
func podRoutedMember(pod *corev1.Pod) bool {
	return podPresent(pod) && query.RoutedRunner(pod)
}

// countLive counts the live pods of a set.
func countLive(pods []*corev1.Pod) int {
	live := 0
	for _, pod := range pods {
		if podLive(pod) {
			live++
		}
	}
	return live
}

// countPresent counts the present pods of a set.
func countPresent(pods []*corev1.Pod) int {
	present := 0
	for _, pod := range pods {
		if podPresent(pod) {
			present++
		}
	}
	return present
}

// Readers can use the original list when every pod belongs to the revision.
func liveOnRevision(pods []*corev1.Pod, rev query.RevisionID) []*corev1.Pod {
	outside := func(pod *corev1.Pod) bool {
		return !podLive(pod) || !podOnRevision(pod, rev)
	}
	if slices.ContainsFunc(pods, outside) {
		return slices.DeleteFunc(slices.Clone(pods), outside)
	}
	return pods
}

// PodSetLost reports whether nothing of a pod set is left that could
// serve: the set is empty, or every pod in it is being deleted or in a
// terminal phase. Such an Instance is already outside the Component's
// serving count, so a start that replaces the set opens no new
// unavailability, as a set that provably serves nothing
// (PodSetServesNothing) opens none; and it serves nothing now, so the
// start is ordered ahead of the starts on Instances that still serve, as
// a set out of rotation (PodSetOutOfRotation) is. A missing pod has no
// wait that resolves on its own, so no grace applies.
func PodSetLost(pods []*corev1.Pod) bool {
	return countPresent(pods) == 0
}

// PodSetOutOfRotation reports whether a non-empty pod set has no routed pod
// in rotation at this moment, whatever the reason and for however long: the
// Instance serves nothing now. It is the roll's ordering reading, wider than
// PodSetServesNothing, which waits out the stuck-pod grace before it reads a
// set as provably out of service: replacing an Instance that serves nothing
// first costs no capacity whether or not its wait resolves, while charging
// its start as a free one would, so the budgets and the gate keep the graced
// reading. A gang reads its routed members alone, as PodSetServesNothing does.
func PodSetOutOfRotation(pods []*corev1.Pod) bool {
	for _, pod := range pods {
		if podRoutedMember(pod) && podreadiness.ReadyAndServing(pod) {
			return false
		}
	}
	return countLive(pods) > 0
}

// PodSetDarkOnReadiness reports whether a non-empty pod set is dark on its
// kubelet readiness alone: every live routed pod runs with ContainersReady
// False for the stuck-pod grace (ContainersUnreadyPastGrace), whatever its
// serving gate reads. It is the reading for a pod set a pass has already
// drained, which PodSetServesNothing cannot tell from the drain. A gang
// reads its routed members alone, as PodSetServesNothing does.
func PodSetDarkOnReadiness(pods []*corev1.Pod, now time.Time, grace time.Duration) bool {
	routed := 0
	for _, pod := range pods {
		if !podRoutedMember(pod) {
			continue
		}
		routed++
		if !ContainersUnreadyPastGrace(pod, now, grace) {
			return false
		}
	}
	return routed > 0 && countLive(pods) > 0
}

// PodSetUnavailableOnParkedMember reports whether a pod set is out of
// the coordination gate's serving count because a member is out of
// service: fewer than desired live pods are in rotation, and a live pod
// is parked in a terminal kubelet waiting reason or unready past grace.
// The gate counts an Instance as serving only when every desired pod is,
// so such an Instance is already inside the gate's unavailability
// whichever member is out; a start that replaces the set takes nothing
// further out of that count, while the per-Component budget still
// charges it when a routed member serves. A member that is merely not
// yet Ready, or unready inside grace, parks nothing: its wait may still
// resolve, so the set keeps the consult.
func PodSetUnavailableOnParkedMember(pods []*corev1.Pod, desired int32, now time.Time, grace time.Duration) bool {
	var serving int32
	outOfService := false
	for _, pod := range pods {
		if !podPresent(pod) {
			continue
		}
		if podreadiness.ReadyAndServing(pod) {
			serving++
			continue
		}
		if podOutOfService(pod, now, grace) {
			outOfService = true
		}
	}
	return outOfService && serving < desired
}

// PodSetShortOfMember reports whether a pod set is out of the
// coordination gate's serving count because a member is missing: fewer
// live pods than desired, with at least one live pod left. A pod being
// deleted or in a terminal phase is not live, as the serving count reads
// it. The gate counts an Instance as serving only when every desired pod
// is, so such an Instance is already inside the gate's unavailability,
// and a start that replaces the set takes nothing further out of that
// count. A missing pod has no wait that resolves on its own, so no grace
// applies; a set with no live pod left is read by PodSetLost.
func PodSetShortOfMember(pods []*corev1.Pod, desired int32) bool {
	return PodSetShortOfMemberOnRevision(pods, desired, "")
}

// A replacement gang can serve before the replica reports its version.
// Each pod records the size OME gave that gang when it created it.
func PodSetShortOfMemberOnRevision(pods []*corev1.Pod, desired int32, revision string) bool {
	return PodSetShortOfMemberAtRevisionWidths(pods, desired, revision, replacementWidth)
}

// A gang spends a place in the group's unavailable budget as soon as its pods
// show that it cannot serve. The replica can still carry its last serving count.
func GangShortOfServingMembers(pods []*corev1.Pod, desired int32, revision string) bool {
	short := func(members []*corev1.Pod, width int32) bool {
		return (desired > 1 || width > 1) && status.CountServingPods(members) < width
	}
	running := query.RevisionFromName(revision)
	if !running.IsZero() {
		members := liveOnRevision(pods, running)
		present := countPresent(members) > 0
		if present && !short(members, desired) {
			return false
		}
		if len(members) == len(pods) {
			return present
		}
	}
	widthOf := func(rev query.RevisionID, members []*corev1.Pod) (int32, bool) {
		if !running.IsZero() && (rev.IsZero() || rev.Same(running)) {
			return desired, true
		}
		return replacementWidth(rev, members)
	}
	return replacementGangsShort(pods, desired, widthOf, short)
}

// When the last member of the recorded version disappears, each other version
// must supply its own members. A version with no recorded size uses the given size.
func PodSetShortOfMemberAtRevisionWidths(pods []*corev1.Pod, desired int32, revision string, widthOf func(query.RevisionID, []*corev1.Pod) (int32, bool)) bool {
	running := query.RevisionFromName(revision)
	var onRevision int32
	for _, pod := range pods {
		if podPresent(pod) && podOnRevision(pod, running) {
			onRevision++
		}
	}
	if onRevision > 0 {
		return onRevision < desired
	}
	return replacementGangsShort(pods, desired, widthOf, func(members []*corev1.Pod, width int32) bool {
		return int32(len(members)) < width
	})
}

// OME labels a single-pod instance with the default runner. Only a gang
// receives a member count in its containers.
func replacementWidth(rev query.RevisionID, members []*corev1.Pod) (int32, bool) {
	if !rev.IsZero() && len(members) > 0 && !slices.ContainsFunc(members, func(pod *corev1.Pod) bool {
		return pod.Labels[query.LabelRunner] != types.RunnerDefault
	}) {
		return 1, true
	}
	return query.RenderedWidthOfGang(members)
}

func replacementGangsShort(pods []*corev1.Pod, desired int32, widthOf func(query.RevisionID, []*corev1.Pod) (int32, bool), short func([]*corev1.Pod, int32) bool) bool {
	replacements := make(map[query.RevisionID][]*corev1.Pod)
	for _, pod := range pods {
		if podPresent(pod) {
			rev := query.RevisionFromPod(pod)
			replacements[rev] = append(replacements[rev], pod)
		}
	}
	for rev, members := range replacements {
		width, known := widthOf(rev, members)
		if !known {
			width = desired
		}
		if !short(members, width) {
			return false
		}
	}
	return len(replacements) > 0
}

// podOnRevision reports whether a pod belongs to rev. An unknown hash on
// either side leaves the pod in scope: the label is the only evidence of
// ownership, and without it every pod of the Instance stays a candidate.
func podOnRevision(pod *corev1.Pod, rev query.RevisionID) bool {
	podRev := query.RevisionFromPod(pod)
	if rev.IsZero() || podRev.IsZero() {
		return true
	}
	return podRev.Same(rev)
}
