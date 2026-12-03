package canary

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// CanaryCrash is a canary-revision pod in a crash loop after its Instance
// was serving, the first one a pass observed across the unit's members. It
// is the one capacity change the step machine does not wait out: a pod that
// is gone, or that died once and is coming back, is the workload's repair
// and the step keeps its split; a pod that keeps dying after it served is
// the canary's verdict and the ladder parks.
type CanaryCrash struct {
	Component v1beta1.ComponentType
	PodName   string
	// Detail is what the kubelet reported for the run that died: the
	// termination reason and exit code when it recorded them.
	Detail string
}

// crashAnchor is the open of the pinned run the canary is bound to: a canary
// pod's deaths after serving count across steps while that run is open. A
// resume keeps the run; a rollback or a new push opens a fresh one.
func crashAnchor(isvc *v1beta1.InferenceService, cs *v1beta1.CanaryStatus, now time.Time) time.Time {
	if cs == nil || isvc == nil || isvc.Status.Rollout == nil || isvc.Status.Rollout.ActiveRun == nil {
		return now
	}
	return isvc.Status.Rollout.ActiveRun.OpenedAt.Time
}

// crashedCanaryPod finds a pod of the member's target revision whose runner
// is in a crash loop after its Instance was serving: the pod died a second
// time since the canary began, the kubelet is backing off its restarts, or
// the Instance was already rebuilt for a death inside the canary's life and
// the rebuilt pod died again. A single death is a capacity dip the capacity
// gate waits out: the kubelet restarts the runner in place or the restart
// policy rebuilds the Instance, and the step keeps its state meanwhile.
// The Instance row anchors the reading, as the workload's own restart
// trigger does: a Ready row speaks for its pods, a repair's Restarting row
// only for the pod set it is draining, and a row that is forming, rolling
// or migrating has no serving run to lose.
//
// A death is evidenced by the pod itself, a recorded termination or its
// restart count, never by the Instance's readiness: a fresh pod with no
// restart is never a crash, so a pod replaced after a deletion reads as
// the dip it is while the replacement comes up. A pod under deletion is
// stopped by the kubelet on its way out, with the term signal, the kill
// after its grace or a clean exit, and a pod in a terminal phase is one the
// workload reads as absent and recycles; neither pod's statuses are read.
func crashedCanaryPod(component v1beta1.ComponentType, observed observedCanaryRevisions, pods []*corev1.Pod, since time.Time) *CanaryCrash {
	for _, member := range canaryPodRows(observed, pods) {
		var earlier *corev1.Pod
		if observed.earlierPods != nil {
			earlier = observed.earlierPods()[member.pod.UID]
		}
		live, cached := runnerReadings(member.pod, earlier)
		anchor, ok := observed.servingAnchor(member.row, live, cached, since)
		if !ok {
			continue
		}
		if detail, looping := runnerCrashLooping(live, cached, member.row, anchor, since); looping {
			return &CanaryCrash{Component: component, PodName: member.pod.Name, Detail: detail}
		}
	}
	return nil
}

// canaryPodRow is a live pod of a member's target revision with the Instance
// row it belongs to; the row is nil when the observation carries none.
type canaryPodRow struct {
	pod *corev1.Pod
	row *v1beta1.OMENativeInstanceStatus
}

// canaryPodRows pairs each live pod of the member's target revision with its
// Instance row. A pod under deletion is stopped by the kubelet on its way
// out, and a pod in a terminal phase is one the workload reads as absent and
// recycles; both are a loss the capacity gate waits out, so neither is read.
// Rows stored in index order are read by position; any other order falls
// back to a map, so every pod meets the same row either way.
func canaryPodRows(observed observedCanaryRevisions, pods []*corev1.Pod) []canaryPodRow {
	if observed.targetHash == "" {
		return nil
	}
	ordered := true
	for i := range observed.rows {
		if observed.rows[i].Index != int32(i) {
			ordered = false
			break
		}
	}
	var byIndex map[int32]*v1beta1.OMENativeInstanceStatus
	if !ordered {
		byIndex = make(map[int32]*v1beta1.OMENativeInstanceStatus, len(observed.rows))
		for i := range observed.rows {
			byIndex[observed.rows[i].Index] = &observed.rows[i]
		}
	}
	var members []canaryPodRow
	for _, pod := range pods {
		if pod == nil || pod.Labels[query.LabelRevisionHash] != observed.targetHash {
			continue
		}
		if pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) {
			continue
		}
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok {
			continue
		}
		if members == nil && observed.targetPods > 0 {
			members = make([]canaryPodRow, 0, observed.targetPods)
		}
		members = append(members, canaryPodRow{pod: pod, row: rowOf(observed.rows, byIndex, ordered, index)})
	}
	return members
}

// rowOf returns the last row with this index. When each row sits at its own
// index, the position alone identifies it.
func rowOf(rows []v1beta1.OMENativeInstanceStatus, byIndex map[int32]*v1beta1.OMENativeInstanceStatus, ordered bool, index int32) *v1beta1.OMENativeInstanceStatus {
	if ordered {
		if index < 0 || int(index) >= len(rows) {
			return nil
		}
		return &rows[index]
	}
	return byIndex[index]
}

// latestCanaryRestart is the newest moment a canary pod of the member died
// or came back: a termination its runner recorded, the start of the run the
// kubelet began after one, the pod serving again after it, or the failure
// that opened its Instance's last rebuild, which outlives the pod that
// failed, and the rebuilt pod serving in its place. Zero when no canary pod
// carries one. The timed soak measures from it, so a step moves only once
// its canary pods have served a full soak since the newest of their
// restarts; whether a restart is also a crash loop is the crash reading's
// call, made on the same pods.
func latestCanaryRestart(observed observedCanaryRevisions, pods []*corev1.Pod) time.Time {
	var latest time.Time
	for _, member := range canaryPodRows(observed, pods) {
		latest = laterOf(latest, runnerRestartedAt(member.pod))
		if member.row == nil || member.row.LastFailure == nil {
			continue
		}
		failure := member.row.LastFailure
		if exit := recordedRunnerExit(member.row); !exit.IsZero() {
			latest = laterOf(latest, exit)
		} else if failure.ExitCode == nil && failure.Reason != workloadtypes.PodFailedReason {
			continue
		}
		// A pod created after the failure is the rebuild that answers it: its
		// first readiness is the Instance serving again. A pod that predates
		// the failure keeps its first readiness out, as any first run does.
		if !failure.Time.IsZero() && member.pod.CreationTimestamp.After(failure.Time.Time) {
			latest = laterOf(latest, readinessMovedAt(member.pod))
		}
	}
	return latest
}

// runnerRestartedAt is the newest moment pod's runner died, was started
// again, or served again: the finish of a recorded termination, the current
// one or the one before the current run, the start of a run that follows a
// restart, and the pod's readiness last moving after that. The kubelet
// starts a restarted runner at once, but the runner serves only once its
// startup is done and its readiness probe passes, so the moment the pod
// turned Ready again is when it is serving again. Zero for a runner on its
// first run with no death recorded, whose readiness is its first serve, not
// a restart. Sidecars and init containers never count; the kubelet restarts
// them in place without touching the serving process.
func runnerRestartedAt(pod *corev1.Pod) time.Time {
	var latest time.Time
	for i := range pod.Status.ContainerStatuses {
		status := &pod.Status.ContainerStatuses[i]
		if status.Name != constants.MainContainerName {
			continue
		}
		if died := status.State.Terminated; died != nil {
			latest = laterOf(latest, died.FinishedAt.Time)
		}
		if died := status.LastTerminationState.Terminated; died != nil {
			latest = laterOf(latest, died.FinishedAt.Time)
		}
		if running := status.State.Running; running != nil && status.RestartCount > 0 {
			latest = laterOf(latest, running.StartedAt.Time)
		}
	}
	if latest.IsZero() {
		return latest
	}
	return laterOf(latest, readinessMovedAt(pod))
}

// readinessMovedAt is the moment pod's readiness last changed, zero when
// the kubelet has not reported it: for a Ready pod, the moment it began
// serving its current run.
func readinessMovedAt(pod *corev1.Pod) time.Time {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodReady {
			return pod.Status.Conditions[i].LastTransitionTime.Time
		}
	}
	return time.Time{}
}

// laterOf is the later of two instants; a zero instant is earlier than any.
func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// A pod's UID stays with it across container restarts. The last member to become Ready
// gives a time when the whole gang could serve together.
func (r observedCanaryRevisions) servingPodTimes(pods []*corev1.Pod, now time.Time) map[types.UID]time.Time {
	times := make(map[types.UID]time.Time)
	byIndex := query.BucketPodsByInstanceIdx(pods)
	target := query.RevisionFromHash(r.targetHash)
	// Pods can serve while the replica's minimum availability time is still running.
	r.minReadySeconds = 0
	for i := range r.rows {
		row := &r.rows[i]
		if row.Operation != nil || !query.RevisionFromName(row.RunningRevision).Same(target) {
			continue
		}
		history := gangServingTimes{make(map[runnerSlot]time.Time), make(map[types.UID]time.Time)}
		if r.membersStillServe(row, byIndex[row.Index], now, history.add) {
			history.record(times)
		}
	}
	return times
}

type gangServingTimes struct {
	slots map[runnerSlot]time.Time
	pods  map[types.UID]time.Time
}

func (h gangServingTimes) add(slot runnerSlot, pod *corev1.Pod) bool {
	ready := readinessMovedAt(pod)
	if pod.UID == "" || ready.IsZero() {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == query.ServingConditionType {
			ready = laterOf(ready, condition.LastTransitionTime.Time)
		}
	}
	h.pods[pod.UID] = ready
	if first, ok := h.slots[slot]; !ok || ready.Before(first) {
		h.slots[slot] = ready
	}
	return true
}

// The gang can serve once every required position has a serving pod.
// A second pod in one position can join the gang after that time.
func (h gangServingTimes) record(times map[types.UID]time.Time) {
	var together time.Time
	for _, first := range h.slots {
		together = laterOf(together, first)
	}
	for uid, ready := range h.pods {
		times[uid] = laterOf(together, ready)
	}
}

// A pod that started after the recorded Ready time needs its own observation in service.
func (r observedCanaryRevisions) readyTimeForPod(live, cached runnerReading, recorded time.Time) time.Time {
	start := laterOf(live.earliestService(), cached.earliestService())
	if !start.After(recorded) && !unreadyAt(live.pod, recorded) && !unreadyAt(cached.pod, recorded) {
		return recorded
	}
	if r.servingTimes != nil {
		if ready, ok := r.servingTimes()[live.pod.UID]; ok && !ready.Before(start) {
			return laterOf(recorded, ready)
		}
	}
	return time.Time{}
}

// servingAnchor dates deaths from the instance entering Ready or a later read of this pod
// serving. The canary counts only deaths within its run.
// It is absent for a row that never served, and for a pod that the
// operation still on its row created: a repair's rebuilt set, or the new
// pods of an update or repair stopped at its ready deadline. Such a pod has
// not served, and its boot restarts are the ordinary start of a fresh pod. A
// row the workload escalated to Failed for its pod's crash loop still
// speaks for that pod: the escalation is the workload's reading of the same
// deaths, and the pod it left in place carries them. A Restarting row with
// no operation is the status publication's reading of a settled row whose
// pod set serves nothing; no repair owns it, and it speaks for its pods as
// Ready does.
func (r observedCanaryRevisions) servingAnchor(row *v1beta1.OMENativeInstanceStatus, live, cached runnerReading, since time.Time) (time.Time, bool) {
	if row == nil || row.ReadySince == nil || row.ReadySince.IsZero() {
		return time.Time{}, false
	}
	pod := live.pod
	anchor := row.ReadySince.Time
	if row.Operation == nil && instanceShape(r.runners) > 1 {
		// A gang's Ready time applies only to pods in its requested positions.
		if _, ok := r.servingPodSlot(row, pod); !ok {
			return time.Time{}, false
		}
	}
	if row.Operation == nil {
		if attempt, ok := query.InstanceIncarnationFromLabels(pod); ok && row.Incarnation > 0 && attempt != row.Incarnation {
			return time.Time{}, false
		}
		anchor = r.readyTimeForPod(live, cached, anchor)
		if anchor.IsZero() {
			return time.Time{}, false
		}
	}
	switch row.Phase {
	case v1beta1.OMENativeInstanceReady:
	case v1beta1.OMENativeInstanceFailed, v1beta1.OMENativeInstanceRestarting:
		if row.Operation == nil {
			break
		}
		if incarnation, ok := query.InstanceIncarnationFromLabels(pod); !ok || incarnation >= row.Incarnation {
			return time.Time{}, false
		}
	default:
		return time.Time{}, false
	}
	return laterOf(anchor, since), true
}

// runnerCrashLooping reports whether pod's runner container is in a crash
// loop dated after anchor, and names the death. The latest recorded
// termination, the current one or the one before the current run, dates
// the death; a run with no termination recorded is a start, not a death.
// Two faces read as the loop: a death of a run that a restart inside the
// window began, so the pod has died twice since the Instance served,
// whether the kubelet has restarted it again or is backing off; and a
// death of the rebuilt pod of an Instance the workload already rebuilt for
// a death inside the canary's life, the Instance's second death under one
// restart policy's repair. The kubelet's back-off alone names no loop: it
// remembers a crash from before the anchor as well, a boot crash or an
// exit in the second the Instance entered Ready, which neither the
// workload nor this reading dates after the Instance served, so the death
// it backs off from is that run's one death inside the window. Sidecars
// and init containers never count; the kubelet restarts them in place
// without touching the serving process.
func runnerCrashLooping(live, cached runnerReading, row *v1beta1.OMENativeInstanceStatus, anchor, since time.Time) (string, bool) {
	status, died := live.status, live.exit
	if died == nil || !died.FinishedAt.Time.After(anchor) {
		return "", false
	}
	if previousExitAfter(live, cached, anchor) {
		reason := died.Reason
		if waiting := status.State.Waiting; waiting != nil && waiting.Reason == constants.StateReasonCrashLoopBackOff {
			reason = waiting.Reason
		}
		return crashDetail(status.Name, reason, died), true
	}
	if first := recordedRunnerExit(row); !since.IsZero() && first.After(since) && died.FinishedAt.Time.After(first) {
		return crashDetail(status.Name, died.Reason, died), true
	}
	return "", false
}

// The run number keeps the reported exit with its container in both pod readings.
type runnerReading struct {
	pod    *corev1.Pod
	status *corev1.ContainerStatus
	exit   *corev1.ContainerStateTerminated
	run    int32
}

func runnerReadings(pod, earlier *corev1.Pod) (runnerReading, runnerReading) {
	live, cached := mainContainerStatus(pod), mainContainerStatus(earlier)
	return readRunner(pod, live, cached, false), readRunner(earlier, cached, live, true)
}

func mainContainerStatus(pod *corev1.Pod) *corev1.ContainerStatus {
	if pod != nil {
		for i := range pod.Status.ContainerStatuses {
			if s := &pod.Status.ContainerStatuses[i]; s.Name == constants.MainContainerName {
				return s
			}
		}
	}
	return nil
}

// A node that cannot find its containers can retain an exit and restart count
// while omitting the current ID. The other reading can still identify that run.
func waitingForNextContainer(status, other *corev1.ContainerStatus, died *corev1.ContainerStateTerminated, earlier bool) bool {
	if status.State.Waiting == nil || died == nil {
		return false
	}
	if died.ContainerID != "" {
		if status.ContainerID != "" {
			return status.ContainerID != died.ContainerID
		}
		if current := containerIDForRun(other, status.RestartCount); current != "" {
			return current != died.ContainerID
		}
		if previous := containerIDForRun(other, status.RestartCount-1); previous != "" {
			return previous == died.ContainerID
		}
	}
	if !earlier && other != nil && other.RestartCount == status.RestartCount-1 {
		if same, known := compareRunnerExits(currentRunExit(other), died); known {
			return same
		}
	}
	if other != nil && other.RestartCount == status.RestartCount {
		if same, known := compareRunnerExits(other.LastTerminationState.Terminated, died); known && !same {
			// At one restart count the earlier read saw the preceding exit, even within the same second.
			return earlier
		}
	}
	// Without a current ID, this can still be the exit before the latest restart.
	return died.ContainerID != "" && status.RestartCount > 0
}

// A waiting container on its first run can only report that run's exit.
// After a restart the node can identify the current run by its container ID.
func currentRunExit(status *corev1.ContainerStatus) *corev1.ContainerStateTerminated {
	if status.State.Terminated != nil {
		return status.State.Terminated
	}
	exit := status.LastTerminationState.Terminated
	if status.State.Waiting != nil && exit != nil && (status.RestartCount == 0 || (status.ContainerID != "" && status.ContainerID == exit.ContainerID)) {
		return exit
	}
	return nil
}

func containerIDForRun(status *corev1.ContainerStatus, run int32) string {
	if status == nil || run < 0 {
		return ""
	}
	last := status.LastTerminationState.Terminated
	if run == status.RestartCount {
		if current := status.State.Terminated; current != nil && current.ContainerID != "" {
			return current.ContainerID
		}
		// Before the first restart, a waiting container's recorded exit identifies its only run.
		if run == 0 && status.ContainerID == "" && status.State.Waiting != nil && last != nil {
			return last.ContainerID
		}
		return status.ContainerID
	}
	if run == status.RestartCount-1 && last != nil && (status.State.Running != nil || status.State.Terminated != nil ||
		(status.ContainerID != "" && status.ContainerID != last.ContainerID)) {
		return last.ContainerID
	}
	return ""
}

// The restart count belongs to the newest container, including one waiting to start.
func readRunner(pod *corev1.Pod, status, other *corev1.ContainerStatus, earlier bool) runnerReading {
	r := runnerReading{pod: pod, status: status}
	if status == nil {
		return r
	}
	r.run = status.RestartCount
	r.exit = status.State.Terminated
	if r.exit == nil {
		r.exit = status.LastTerminationState.Terminated
		if status.State.Running != nil || waitingForNextContainer(status, other, r.exit, earlier) {
			r.run--
		}
	}
	return r
}

func (r runnerReading) exitForRun(run int32) *corev1.ContainerStateTerminated {
	if r.run == run {
		return r.exit
	}
	if r.status != nil && r.status.State.Terminated != nil && r.run-1 == run {
		return r.status.LastTerminationState.Terminated
	}
	return nil
}

// The previous run can die before the gang serves and restart after it.
// Either reading of this pod can carry the time that run ended.
func previousExitAfter(live, cached runnerReading, since time.Time) bool {
	// Two different exits of this pod can both fall inside the serving window
	// even when the node omits the later container's start time.
	if exit := cached.exit; exit != nil && exit.FinishedAt.After(since) && !exit.FinishedAt.After(live.exit.FinishedAt.Time) {
		if same, known := compareRunnerExits(exit, live.exit); known && !same {
			return true
		}
	}
	if live.run <= 0 {
		return false
	}
	run := live.run - 1
	previous := live.exitForRun(run)
	if previous == nil || previous.FinishedAt.IsZero() {
		if other := cached.exitForRun(run); other != nil {
			previous = other
		}
	}
	if previous != nil {
		// A waiting pod can retain the exit the cache saw before the restart.
		identified := previous.ContainerID != "" && live.exit.ContainerID != ""
		uncertainRun := live.status.State.Waiting != nil && currentRunExit(live.status) == nil
		if same, _ := compareRunnerExits(previous, live.exit); same && (identified || uncertainRun) {
			return false
		}
		if !previous.FinishedAt.IsZero() {
			return previous.FinishedAt.Time.After(since)
		}
	}
	return live.exit.StartedAt.Time.After(since)
}

// The cache can omit container IDs. The exit code and the times both readers
// know can still distinguish the two runs.
func compareRunnerExits(a, b *corev1.ContainerStateTerminated) (same, known bool) {
	if a == nil || b == nil {
		return false, false
	}
	if a.ContainerID != "" && b.ContainerID != "" {
		return a.ContainerID == b.ContainerID, true
	}
	if a.ExitCode != b.ExitCode {
		return false, true
	}
	if a.FinishedAt.IsZero() || b.FinishedAt.IsZero() {
		return false, false
	}
	sameStart := a.StartedAt.IsZero() || b.StartedAt.IsZero() || a.StartedAt.Equal(&b.StartedAt)
	return a.FinishedAt.Equal(&b.FinishedAt) && sameStart, true
}

// The replica also records waits for a node or image. A runner exit has an
// exit code or a restart the kubelet reported after the exit details were lost.
func recordedRunnerExit(row *v1beta1.OMENativeInstanceStatus) time.Time {
	if row == nil || row.LastFailure == nil {
		return time.Time{}
	}
	failure := row.LastFailure
	if failure.ContainerName == constants.MainContainerName && (failure.ExitCode != nil || failure.Reason == workloadtypes.RunnerExitUnobservedReason) {
		return failure.Time.Time
	}
	return time.Time{}
}

// A pod can serve only after the node accepts it and its first main container starts.
func (r runnerReading) earliestService() time.Time {
	if r.pod == nil {
		return time.Time{}
	}
	start := r.pod.CreationTimestamp.Time
	if r.pod.Status.StartTime != nil {
		start = laterOf(start, r.pod.Status.StartTime.Time)
	}
	if r.status != nil && r.status.RestartCount == 0 && r.status.State.Running != nil {
		return laterOf(start, r.status.State.Running.StartedAt.Time)
	}
	if first := r.exitForRun(0); first != nil {
		return laterOf(start, first.StartedAt.Time)
	}
	return start
}

// The pod stayed unready from the condition change through the exit or restart in this reading.
func unreadyAt(pod *corev1.Pod, at time.Time) bool {
	if pod == nil {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionFalse &&
			!condition.LastTransitionTime.IsZero() && !condition.LastTransitionTime.Time.After(at) {
			return !runnerRestartedAt(pod).Before(at)
		}
	}
	return false
}

func podsByUID(pods []*corev1.Pod) map[types.UID]*corev1.Pod {
	byUID := make(map[types.UID]*corev1.Pod, len(pods))
	for _, pod := range pods {
		if pod != nil && pod.UID != "" {
			byUID[pod.UID] = pod
		}
	}
	return byUID
}

// crashDetail names the death for the park's event and record.
func crashDetail(container, reason string, died *corev1.ContainerStateTerminated) string {
	if reason == "" {
		reason = constants.StateReasonError
	}
	if died == nil {
		return fmt.Sprintf("container %s %s", container, reason)
	}
	return fmt.Sprintf("container %s %s (exit %d)", container, reason, died.ExitCode)
}

// memberRetargeted reports whether the pinned run moves comp to a revision
// other than its stable one, so the pods on its target are canary pods. A
// member the run left alone serves its stable revision on its "target", and
// a crash there is the stable side's, not the canary's. A member the run
// recorded no target for is read as retargeted, as the arming guard does.
func memberRetargeted(isvc *v1beta1.InferenceService, comp v1beta1.ComponentType) bool {
	target, ok := activeRunTarget(isvc, comp)
	if !ok {
		return true
	}
	return target.Revision != target.StableRevision
}
