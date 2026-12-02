package evidence_test

// The crash-loop wedge on a row no operation owns. The shape is narrow on
// purpose: a Ready row with no operation, a pod on the revision the row
// runs (the Component's current revision when it records none), wedged
// past the configured grace, and a pod set that is not fully serving.

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const clRevision = "engine-abc123"

// crashLoopPod is a pod of the current revision parked in
// CrashLoopBackOff since age ago.
func crashLoopPod(name string, age time.Duration, hash string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			CreationTimestamp: metav1.NewTime(tNow.Add(-age)),
			Labels:            map[string]string{query.LabelRevisionHash: hash},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
			}},
		},
	}
}

func crashLoopInput(grace time.Duration) types.ReconcileInput {
	return types.ReconcileInput{
		Clock:         clocktesting.NewFakeClock(tNow),
		StuckPodGrace: grace,
		ObservedState: types.WorkloadObservedState{CurrentRevision: clRevision},
	}
}

type podGraceResult struct {
	pod       *corev1.Pod
	reason    string
	graceLeft time.Duration
}

// Both readers must return the same pod, reason and wait when asked about the same revision.
func (want podGraceResult) check(t *testing.T, input types.ReconcileInput, row *types.InstanceStatus, expected int32, pods []*corev1.Pod, revision string, includeUnready bool) {
	t.Helper()
	check := func(pod *corev1.Pod, reason string, graceLeft time.Duration) {
		t.Helper()
		got := podGraceResult{pod, reason, graceLeft}
		if got != want {
			t.Errorf("got %+v, want %+v", got, want)
		}
	}
	input.ObservedState.CurrentRevision = revision
	check(evidence.CrashLoopWedgedPod(input, row, expected, pods, includeUnready))
	input.ObservedState.CurrentRevision = "engine-other"
	check(evidence.CrashLoopWedgedPodOn(input, row, expected, pods, revision, includeUnready))
}

// Among pods that have reached grace, a terminal wait takes priority. Both kinds of wait can set the next check time.
func TestPodSelectionReportsPodReasonAndGrace(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	pods := testfixture.Pods
	backoff := crashLoopPod("backoff", time.Minute, hash)
	imagePull := crashLoopPod("image-pull", 2*time.Minute, hash)
	imagePull.Status.InitContainerStatuses = imagePull.Status.ContainerStatuses
	imagePull.Status.ContainerStatuses = nil
	imagePull.Status.InitContainerStatuses[0].State.Waiting.Reason = "ImagePullBackOff"
	backoffDueSoon := crashLoopPod("backoff-with-time-left", 50*time.Second, hash)
	backoffDueLater := crashLoopPod("recent-backoff", 20*time.Second, hash)
	unready := unreadyAfterServingPod("unready", tNow.Add(-time.Minute))
	unready.Labels[query.LabelRevisionHash] = hash
	unreadyLonger := unreadyAfterServingPod("unready-longer", tNow.Add(-2*time.Minute))
	recentlyUnready := unreadyAfterServingPod("recently-unready", tNow.Add(-40*time.Second))
	justUnready := unreadyAfterServingPod("just-unready", tNow)
	unreadyOnOtherRevision := unreadyAfterServingPod("unready-on-another-revision", tNow.Add(-time.Minute))
	unreadyOnOtherRevision.Labels[query.LabelRevisionHash] = "other"
	neverReady := runningNotReadyPod("never-ready", tNow.Add(-2*time.Minute))
	recovered := servingPod("ready-between-crashes")
	recovered.Status.ContainerStatuses[0].RestartCount = 2
	recovered.Status.ContainerStatuses[0].LastTerminationState.Terminated = &corev1.ContainerStateTerminated{ExitCode: 1}
	otherRevision := crashLoopPod("other-revision", time.Minute, "other")
	deleting := crashLoopPod("deleting", time.Minute, hash)
	when := metav1.NewTime(tNow)
	deleting.DeletionTimestamp = &when
	row := &types.InstanceStatus{Phase: types.InstancePhaseReady, RunningRevision: "engine-running"}
	for _, test := range []struct {
		name           string
		pods           []*corev1.Pod
		includeUnready bool
		want           podGraceResult
	}{
		{"no pods", nil, true, podGraceResult{}},
		{"no live pod of the revision", pods(nil, deleting, otherRevision), true, podGraceResult{}},
		{"only a different revision lost readiness", pods(unreadyOnOtherRevision), true, podGraceResult{}},
		{"a pod ready between crashes and one that never became ready", pods(recovered, neverReady), true, podGraceResult{}},
		{"back-off at the grace limit", pods(backoff), false, podGraceResult{backoff, "CrashLoopBackOff", 0}},
		{"back-off takes priority even when the unready pod comes first", pods(unready, backoffDueSoon, imagePull), true, podGraceResult{imagePull, "ImagePullBackOff", 0}},
		{"first of two pods in back-off", pods(imagePull, backoff), true, podGraceResult{imagePull, "ImagePullBackOff", 0}},
		{"first of two pods unready after serving", pods(backoffDueSoon, unready, unreadyLonger), true, podGraceResult{unready, "ContainersNotReady", 0}},
		{"an unready pod without a revision label", pods(unreadyLonger), true, podGraceResult{unreadyLonger, "ContainersNotReady", 0}},
		{"unready pod skipped on request", pods(unready), false, podGraceResult{}},
		{"unready pod inside grace", pods(recentlyUnready), true, podGraceResult{graceLeft: 20 * time.Second}},
		{"back-off expires first", pods(recentlyUnready, backoffDueSoon), true, podGraceResult{graceLeft: 10 * time.Second}},
		{"unready grace expires first", pods(backoffDueLater, recentlyUnready, neverReady), true, podGraceResult{graceLeft: 20 * time.Second}},
		{"only back-off sets the wait when unready pods are skipped", pods(backoffDueLater, recentlyUnready), false, podGraceResult{graceLeft: 40 * time.Second}},
		{"shortest of two back-off waits", pods(backoffDueLater, backoffDueSoon, neverReady), false, podGraceResult{graceLeft: 10 * time.Second}},
		{"an earlier unready wait survives later pods", pods(recentlyUnready, justUnready, neverReady), true, podGraceResult{graceLeft: 20 * time.Second}},
		{"a later unready pod needs the earlier check", pods(justUnready, recentlyUnready), true, podGraceResult{graceLeft: 20 * time.Second}},
		{"a later unready pod already reached grace", pods(recentlyUnready, unready), true, podGraceResult{unready, "ContainersNotReady", 0}},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.want.check(t, crashLoopInput(time.Minute), row, int32(len(test.pods)), test.pods, clRevision, test.includeUnready)
		})
	}
}

type podGraceClock struct {
	*clocktesting.FakeClock
	reads int
}

// Each read counts one observation of the grace period.
func (clock *podGraceClock) Now() time.Time {
	clock.reads++
	return clock.FakeClock.Now()
}

// An idle Ready row with positive grace needs one clock reading unless all its expected pods serve.
func TestPodSelectionChecksRowAndServingCount(t *testing.T) {
	ready := &types.InstanceStatus{Phase: types.InstancePhaseReady}
	pending := &types.InstanceStatus{Phase: types.InstancePhasePending}
	busy := &types.InstanceStatus{Phase: types.InstancePhaseReady, Operation: &types.InstanceOperation{}}
	serving := servingPod("serving-with-a-waiting-sidecar")
	serving.CreationTimestamp = metav1.NewTime(tNow.Add(-time.Minute))
	serving.Labels[query.LabelRevisionHash] = query.RevisionFromName(clRevision).Hash()
	sidecar := crashLoopPod("sidecar", time.Minute, "").Status.ContainerStatuses[0]
	sidecar.Name = "sidecar"
	serving.Status.ContainerStatuses = append(serving.Status.ContainerStatuses, sidecar)
	pods := testfixture.Pods(serving)
	other := servingPod("serving-on-another-revision")
	other.Labels[query.LabelRevisionHash] = "other"
	failed := serving.DeepCopy()
	failed.Name = "failed-with-stale-readiness"
	failed.Status.Phase = corev1.PodFailed
	match := podGraceResult{serving, "CrashLoopBackOff", 0}
	for _, test := range []struct {
		name     string
		row      *types.InstanceStatus
		pods     []*corev1.Pod
		grace    time.Duration
		expected int32
		revision string
		want     podGraceResult
		reads    int
	}{
		{"missing row", nil, pods, time.Minute, 2, clRevision, podGraceResult{}, 0},
		{"row still pending", pending, pods, time.Minute, 2, clRevision, podGraceResult{}, 0},
		{"row with an operation", busy, pods, time.Minute, 2, clRevision, podGraceResult{}, 0},
		{"zero grace", ready, pods, 0, 2, clRevision, podGraceResult{}, 0},
		{"negative grace", ready, pods, -time.Second, 2, clRevision, podGraceResult{}, 0},
		{"all expected pods serve", ready, pods, time.Minute, 1, clRevision, podGraceResult{}, 0},
		{"the full serving count includes other revisions", ready, testfixture.Pods(serving, other), time.Minute, 2, clRevision, podGraceResult{}, 0},
		{"a failed pod still reports ready", ready, testfixture.Pods(failed), time.Minute, 1, clRevision, podGraceResult{failed, "CrashLoopBackOff", 0}, 1},
		{"another member is missing", ready, pods, time.Minute, 2, clRevision, match, 1},
		{"unknown revision includes the labeled pod", ready, pods, time.Minute, 2, "", match, 1},
		{"no pod on the requested revision", ready, pods, time.Minute, 2, "engine-different", podGraceResult{}, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := crashLoopInput(test.grace)
			clock := &podGraceClock{FakeClock: clocktesting.NewFakeClock(tNow)}
			input.Clock = clock
			test.want.check(t, input, test.row, test.expected, test.pods, test.revision, true)
			if wantReads := 2 * test.reads; clock.reads != wantReads {
				t.Errorf("clock reads = %d, want %d", clock.reads, wantReads)
			}
		})
	}
}

func TestCrashLoopWedge_NamesAStuckPodOnTheCurrentRevision(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	ready := &types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady}
	wedged := crashLoopPod("engine-0-default-0", 10*time.Minute, hash)

	for _, tc := range []struct {
		name  string
		input types.ReconcileInput
		row   *types.InstanceStatus
		pods  []*corev1.Pod
		want  bool
	}{
		{
			name:  "Ready row, wedged pod on the current revision",
			input: crashLoopInput(time.Minute),
			row:   ready,
			pods:  []*corev1.Pod{wedged},
			want:  true,
		},
		{
			name:  "unset grace disables the shape",
			input: crashLoopInput(0),
			row:   ready,
			pods:  []*corev1.Pod{wedged},
		},
		{
			name:  "still inside the grace",
			input: crashLoopInput(time.Hour),
			row:   ready,
			pods:  []*corev1.Pod{wedged},
		},
		{
			name:  "an operation in flight owns the row",
			input: crashLoopInput(time.Minute),
			row: &types.InstanceStatus{
				Index: 0, Phase: types.InstancePhaseReady,
				Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate},
			},
			pods: []*corev1.Pod{wedged},
		},
		{
			name:  "a row that is not Ready is some other pass's",
			input: crashLoopInput(time.Minute),
			row:   &types.InstanceStatus{Index: 0, Phase: types.InstancePhasePending},
			pods:  []*corev1.Pod{wedged},
		},
		{
			name:  "an off-revision wedge is a leftover the escalation owns",
			input: crashLoopInput(time.Minute),
			row:   ready,
			pods:  []*corev1.Pod{crashLoopPod("engine-0-default-0", 10*time.Minute, "deadbeef")},
		},
		{
			name:  "a deleting pod is on its way out",
			input: crashLoopInput(time.Minute),
			row:   ready,
			pods: func() []*corev1.Pod {
				p := crashLoopPod("engine-0-default-0", 10*time.Minute, hash)
				ts := metav1.NewTime(tNow)
				p.DeletionTimestamp = &ts
				return []*corev1.Pod{p}
			}(),
		},
		{
			name:  "no row at all",
			input: crashLoopInput(time.Minute),
			row:   nil,
			pods:  []*corev1.Pod{wedged},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reason, got, graceLeft := evidence.CrashLoopWedge(tc.input, tc.row, 1, tc.pods)
			if got != tc.want {
				t.Fatalf("wedged: got %v (%q) want %v", got, reason, tc.want)
			}
			if got && reason == "" {
				t.Error("a wedge must name itself for the repair's reason")
			}
			if got && graceLeft != 0 {
				t.Errorf("a wedge past the grace reports %s of grace left, want none", graceLeft)
			}
		})
	}
}

// TestCrashLoopWedge_FullyServingSetIsNeverAWedge: the Instance is
// answering traffic, so a container waiting reason is not grounds to
// recycle it.
func TestCrashLoopWedge_FullyServingSetIsNeverAWedge(t *testing.T) {
	serving := servingPod("engine-0-default-0")
	serving.Labels = map[string]string{query.LabelRevisionHash: query.RevisionFromName(clRevision).Hash()}
	serving.Status.ContainerStatuses = append(serving.Status.ContainerStatuses, corev1.ContainerStatus{
		Name:  "sidecar",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
	})
	row := &types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady}
	if _, got, _ := evidence.CrashLoopWedge(crashLoopInput(time.Minute), row, 1, []*corev1.Pod{serving}); got {
		t.Error("fully serving pod set: got a wedge, want none")
	}
}

// TestCrashLoopWedge_ReportsTheGraceLeftOnAParkedPod: a pod parked in a
// terminal waiting reason inside the grace is not a wedge yet, and the
// reading says how long until it is. A gang reports the earliest grace
// end among its parked members, in either order; a pod that is merely
// not ready, an off-revision leftover, a deleting pod and a fully
// serving set report none, as does a wedge already past the grace.
func TestCrashLoopWedge_ReportsTheGraceLeftOnAParkedPod(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	ready := &types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady}
	notReady := crashLoopPod("engine-0-default-0", 10*time.Second, hash)
	notReady.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	deleting := crashLoopPod("engine-0-default-0", 10*time.Second, hash)
	ts := metav1.NewTime(tNow)
	deleting.DeletionTimestamp = &ts

	for _, tc := range []struct {
		name     string
		expected int32
		pods     []*corev1.Pod
		want     time.Duration
	}{
		{name: "ten seconds into a minute", expected: 1, pods: []*corev1.Pod{crashLoopPod("engine-0-default-0", 10*time.Second, hash)}, want: 50 * time.Second},
		{name: "gang, leader older", expected: 2, pods: []*corev1.Pod{crashLoopPod("engine-0-leader-0", 40*time.Second, hash), crashLoopPod("engine-0-worker-0", 10*time.Second, hash)}, want: 20 * time.Second},
		{name: "gang, worker older", expected: 2, pods: []*corev1.Pod{crashLoopPod("engine-0-leader-0", 10*time.Second, hash), crashLoopPod("engine-0-worker-0", 40*time.Second, hash)}, want: 20 * time.Second},
		{name: "gang, one member past the grace", expected: 2, pods: []*corev1.Pod{crashLoopPod("engine-0-leader-0", 10*time.Second, hash), crashLoopPod("engine-0-worker-0", 2*time.Minute, hash)}},
		{name: "running, not yet ready", expected: 1, pods: []*corev1.Pod{notReady}},
		{name: "off-revision leftover", expected: 1, pods: []*corev1.Pod{crashLoopPod("engine-0-default-0", 10*time.Second, "deadbeef")}},
		{name: "deleting pod", expected: 1, pods: []*corev1.Pod{deleting}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, got := evidence.CrashLoopWedge(crashLoopInput(time.Minute), ready, tc.expected, tc.pods)
			if got != tc.want {
				t.Fatalf("grace left = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestTerminalWaitingGraceLeft pins the per-pod reading: the grace left
// counts from the pod's creation, is zero once past, and needs both a
// terminal waiting reason and a creation stamp.
func TestTerminalWaitingGraceLeft(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	unstamped := crashLoopPod("engine-0-default-0", 10*time.Second, hash)
	unstamped.CreationTimestamp = metav1.Time{}
	for _, tc := range []struct {
		name string
		pod  *corev1.Pod
		want time.Duration
	}{
		{name: "inside the grace", pod: crashLoopPod("engine-0-default-0", 10*time.Second, hash), want: 50 * time.Second},
		{name: "at the grace end", pod: crashLoopPod("engine-0-default-0", time.Minute, hash)},
		{name: "past the grace", pod: crashLoopPod("engine-0-default-0", 2*time.Minute, hash)},
		{name: "no creation stamp", pod: unstamped},
		{name: "serving", pod: servingPod("engine-0-default-0")},
		{name: "no pod", pod: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := evidence.TerminalWaitingGraceLeft(tc.pod, tNow, time.Minute); got != tc.want {
				t.Fatalf("grace left = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestPodSetServesNothing: the pod set is provably out of service only
// when nothing serves and every live pod is wedged or terminal. A pod
// that is merely not yet Ready keeps the set out of the predicate, and
// so does an empty set.
func TestPodSetServesNothing(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	wedged := crashLoopPod("engine-0-default-0", 10*time.Minute, hash)
	serving := servingPod("engine-0-default-0")
	notReady := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "engine-0-default-0"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
	terminal := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "engine-0-default-0"}, Status: corev1.PodStatus{Phase: corev1.PodFailed}}
	deleting := crashLoopPod("engine-0-default-0", 10*time.Minute, hash)
	ts := metav1.NewTime(tNow)
	deleting.DeletionTimestamp = &ts
	nodeLost := servingPod("engine-0-default-0")
	for i := range nodeLost.Status.Conditions {
		if nodeLost.Status.Conditions[i].Type == corev1.PodReady {
			nodeLost.Status.Conditions[i].Status = corev1.ConditionFalse
		}
	}

	for _, tc := range []struct {
		name string
		pods []*corev1.Pod
		want bool
	}{
		{name: "crash-looping pod", pods: []*corev1.Pod{wedged}, want: true},
		{name: "terminal pod", pods: []*corev1.Pod{terminal}, want: true},
		{name: "wedged beside terminal", pods: []*corev1.Pod{wedged, terminal}, want: true},
		{name: "serving pod", pods: []*corev1.Pod{serving}, want: false},
		{name: "wedged beside serving", pods: []*corev1.Pod{wedged, serving}, want: false},
		{name: "running, not yet ready", pods: []*corev1.Pod{notReady}, want: false},
		{name: "node lost under a serving pod", pods: []*corev1.Pod{nodeLost}, want: false},
		{name: "only a deleting pod", pods: []*corev1.Pod{deleting}, want: false},
		{name: "no pods", pods: nil, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := evidence.PodSetServesNothing(tc.pods, tNow, time.Minute); got != tc.want {
				t.Fatalf("PodSetServesNothing = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestPodSetServesNothing_GangServesThroughItsLeader: a gang's workers are
// never in rotation, so the verdict reads the leader alone. A wedged
// leader puts the gang out of service whatever its worker reports, and a
// serving leader keeps it in service whatever happens to the worker.
func TestPodSetServesNothing_GangServesThroughItsLeader(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	runner := func(pod *corev1.Pod, name string) *corev1.Pod {
		pod.Labels = map[string]string{query.LabelRevisionHash: hash, query.LabelRunner: name}
		return pod
	}
	wedgedLeader := runner(crashLoopPod("engine-0-leader-0", 10*time.Minute, hash), "leader")
	servingLeader := runner(servingPod("engine-0-leader-0"), "leader")
	servingWorker := runner(servingPod("engine-0-worker-0"), "worker")
	wedgedWorker := runner(crashLoopPod("engine-0-worker-0", 10*time.Minute, hash), "worker")
	bootingWorker := runner(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "engine-0-worker-0"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}, "worker")

	for _, tc := range []struct {
		name string
		pods []*corev1.Pod
		want bool
	}{
		{name: "wedged leader beside a serving worker", pods: []*corev1.Pod{wedgedLeader, servingWorker}, want: true},
		{name: "wedged leader beside a booting worker", pods: []*corev1.Pod{wedgedLeader, bootingWorker}, want: true},
		{name: "wedged leader beside a wedged worker", pods: []*corev1.Pod{wedgedLeader, wedgedWorker}, want: true},
		{name: "serving leader beside a wedged worker", pods: []*corev1.Pod{servingLeader, wedgedWorker}, want: false},
		{name: "serving leader beside a serving worker", pods: []*corev1.Pod{servingLeader, servingWorker}, want: false},
		{name: "only the worker is left", pods: []*corev1.Pod{servingWorker}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := evidence.PodSetServesNothing(tc.pods, tNow, time.Minute); got != tc.want {
				t.Fatalf("PodSetServesNothing = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestPodSetUnavailableOnParkedMember: a set is out of the gate's serving
// count on a parked member only when a live pod is parked and fewer than
// desired pods serve, whichever member is parked. A member that is merely
// booting, a set fully in rotation, a parked pod that is deleting or
// terminal, and a parked pod beside enough serving pods all keep the set
// in the count.
func TestPodSetUnavailableOnParkedMember(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	runner := func(pod *corev1.Pod, name string) *corev1.Pod {
		pod.Labels = map[string]string{query.LabelRevisionHash: hash, query.LabelRunner: name}
		return pod
	}
	servingLeader := runner(servingPod("engine-0-leader-0"), "leader")
	wedgedLeader := runner(crashLoopPod("engine-0-leader-0", 10*time.Minute, hash), "leader")
	servingWorker := runner(servingPod("engine-0-worker-0"), "worker")
	wedgedWorker := runner(crashLoopPod("engine-0-worker-0", 10*time.Minute, hash), "worker")
	bootingWorker := runner(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "engine-0-worker-0"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}, "worker")
	deletingWorker := runner(crashLoopPod("engine-0-worker-0", 10*time.Minute, hash), "worker")
	ts := metav1.NewTime(tNow)
	deletingWorker.DeletionTimestamp = &ts
	terminalWorker := runner(crashLoopPod("engine-0-worker-0", 10*time.Minute, hash), "worker")
	terminalWorker.Status.Phase = corev1.PodFailed

	for _, tc := range []struct {
		name    string
		pods    []*corev1.Pod
		desired int32
		want    bool
	}{
		{name: "worker parked beside a serving leader", pods: []*corev1.Pod{servingLeader, wedgedWorker}, desired: 2, want: true},
		{name: "leader parked beside a serving worker", pods: []*corev1.Pod{wedgedLeader, servingWorker}, desired: 2, want: true},
		{name: "both members parked", pods: []*corev1.Pod{wedgedLeader, wedgedWorker}, desired: 2, want: true},
		{name: "single parked pod", pods: []*corev1.Pod{wedgedLeader}, desired: 1, want: true},
		{name: "worker booting beside a serving leader", pods: []*corev1.Pod{servingLeader, bootingWorker}, desired: 2, want: false},
		{name: "both members serving", pods: []*corev1.Pod{servingLeader, servingWorker}, desired: 2, want: false},
		{name: "parked worker is deleting", pods: []*corev1.Pod{servingLeader, deletingWorker}, desired: 2, want: false},
		{name: "parked worker is terminal", pods: []*corev1.Pod{servingLeader, terminalWorker}, desired: 2, want: false},
		{name: "parked pod beside enough serving pods", pods: []*corev1.Pod{servingLeader, servingWorker, wedgedWorker}, desired: 2, want: false},
		{name: "no pods", pods: nil, desired: 2, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := evidence.PodSetUnavailableOnParkedMember(tc.pods, tc.desired, tNow, time.Minute); got != tc.want {
				t.Fatalf("PodSetUnavailableOnParkedMember = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestPodSetShortOfMember: a set is out of the gate's serving count on a
// missing member only when fewer live pods than desired remain and at
// least one does, whichever member is missing; a member being deleted or
// in a terminal phase is missing. A set at its desired count, booting or
// parked members included, a set with no live pod left, and a set with
// more pods than desired all keep the count's own answer.
func TestPodSetShortOfMember(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	runner := func(pod *corev1.Pod, name string) *corev1.Pod {
		pod.Labels = map[string]string{query.LabelRevisionHash: hash, query.LabelRunner: name}
		return pod
	}
	servingLeader := runner(servingPod("engine-0-leader-0"), "leader")
	servingWorker := runner(servingPod("engine-0-worker-0"), "worker")
	wedgedWorker := runner(crashLoopPod("engine-0-worker-0", 10*time.Minute, hash), "worker")
	deletingWorker := runner(servingPod("engine-0-worker-0"), "worker")
	ts := metav1.NewTime(tNow)
	deletingWorker.DeletionTimestamp = &ts
	terminalWorker := runner(servingPod("engine-0-worker-0"), "worker")
	terminalWorker.Status.Phase = corev1.PodFailed
	for _, tc := range []struct {
		name    string
		pods    []*corev1.Pod
		desired int32
		want    bool
	}{
		{name: "worker missing beside a serving leader", pods: []*corev1.Pod{servingLeader}, desired: 2, want: true},
		{name: "leader missing beside a serving worker", pods: []*corev1.Pod{servingWorker}, desired: 2, want: true},
		{name: "worker being deleted beside a serving leader", pods: []*corev1.Pod{servingLeader, deletingWorker}, desired: 2, want: true},
		{name: "worker in a terminal phase beside a serving leader", pods: []*corev1.Pod{servingLeader, terminalWorker}, desired: 2, want: true},
		{name: "one of three members missing", pods: []*corev1.Pod{servingLeader, servingWorker}, desired: 3, want: true},
		{name: "both members present, one parked", pods: []*corev1.Pod{servingLeader, wedgedWorker}, desired: 2, want: false},
		{name: "both members serving", pods: []*corev1.Pod{servingLeader, servingWorker}, desired: 2, want: false},
		{name: "more pods than desired", pods: []*corev1.Pod{servingLeader, servingWorker}, desired: 1, want: false},
		{name: "single pod present", pods: []*corev1.Pod{servingLeader}, desired: 1, want: false},
		{name: "every member gone", pods: []*corev1.Pod{deletingWorker}, desired: 2, want: false},
		{name: "no pods", pods: nil, desired: 2, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := evidence.PodSetShortOfMember(tc.pods, tc.desired); got != tc.want {
				t.Fatalf("PodSetShortOfMember = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestServingGangNeedsItsMembersOnOneRevision(t *testing.T) {
	const running = "engine-v1"
	leader := testfixture.Pod("leader", testfixture.AsLeader, testfixture.OnRevision("v1"))
	worker := testfixture.Pod("worker", testfixture.AsWorker, testfixture.OnRevision("v1"))
	unready := worker.DeepCopy()
	testfixture.NodeLost(unready)
	failed := worker.DeepCopy()
	testfixture.Failed(failed)
	draining := worker.DeepCopy()
	testfixture.GateAbsent(draining)
	nextLeader := testfixture.Pod("next-leader", testfixture.AsLeader, testfixture.OnRevision("v2"))
	nextWorker := testfixture.Pod("next-worker", testfixture.AsWorker, testfixture.OnRevision("v2"))
	otherWorker := testfixture.Pod("other-worker", testfixture.AsWorker, testfixture.OnRevision("v2"))
	nextLeader.Spec.Containers = []corev1.Container{{Env: []corev1.EnvVar{{Name: query.InstancePodCountEnv, Value: "2"}}}}
	single := nextLeader.DeepCopy()
	single.Spec.Containers[0].Env[0].Value = "1"
	unreadySingle := single.DeepCopy()
	testfixture.NodeLost(unreadySingle)

	for _, tc := range []struct {
		name     string
		revision string
		width    int32
		pods     []*corev1.Pod
		short    bool
	}{
		{"whole gang", running, 2, testfixture.Pods(leader, worker), false},
		{"worker lost readiness with its gate open", running, 2, testfixture.Pods(leader, unready), true},
		{"worker reports ready without its serving gate", running, 2, testfixture.Pods(leader, draining), true},
		{"failed worker still reports ready", running, 2, testfixture.Pods(leader, failed), true},
		{"worker on another version", running, 2, testfixture.Pods(leader, nextWorker), true},
		{"old and new members before the version is recorded", "", 2, testfixture.Pods(leader, nextWorker), true},
		{"replacement serves at its own width", running, 4, testfixture.Pods(nextLeader, nextWorker), false},
		{"whole replacement beside an unready old worker", running, 2, testfixture.Pods(leader, unready, nextLeader, nextWorker), false},
		{"gang replaced by one serving pod", running, 4, testfixture.Pods(single), false},
		{"gang replaced by one unready pod", running, 4, testfixture.Pods(unreadySingle), true},
		{"one default runner serves in place of a gang", running, 4, testfixture.Pods(testfixture.Pod("single", testfixture.OnRevision("v2"))), false},
		{"one default runner has lost readiness", running, 4, testfixture.Pods(testfixture.Pod("single", testfixture.OnRevision("v2"), testfixture.NodeLost)), true},
		{"replacement lacks a worker", running, 4, testfixture.Pods(nextLeader), true},
		{"replacement workers lack their leader", running, 2, testfixture.Pods(nextWorker, otherWorker), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := evidence.GangShortOfServingMembers(tc.pods, tc.width, tc.revision); got != tc.short {
				t.Errorf("gang short of serving members = %t, want %t", got, tc.short)
			}
		})
	}
}

// TestPodSetLost: a set is lost when nothing in it could serve, whatever
// the set's desired size: no pod at all, or every pod being deleted or in
// a terminal phase. One live pod, serving or not, keeps the set.
func TestPodSetLost(t *testing.T) {
	live := servingPod("engine-0-default-0")
	booting := servingPod("engine-0-default-0")
	booting.Status.Conditions = nil
	terminal := servingPod("engine-0-default-0")
	terminal.Status.Phase = corev1.PodFailed
	leaving := servingPod("engine-0-default-0")
	ts := metav1.NewTime(tNow)
	leaving.DeletionTimestamp = &ts
	for _, tc := range []struct {
		name string
		pods []*corev1.Pod
		want bool
	}{
		{name: "no pod", pods: nil, want: true},
		{name: "a nil entry only", pods: []*corev1.Pod{nil}, want: true},
		{name: "only a pod in a terminal phase", pods: []*corev1.Pod{terminal}, want: true},
		{name: "only a pod being deleted", pods: []*corev1.Pod{leaving}, want: true},
		{name: "a pod being deleted beside one in a terminal phase", pods: []*corev1.Pod{leaving, terminal}, want: true},
		{name: "a live pod beside a terminal one", pods: []*corev1.Pod{terminal, live}, want: false},
		{name: "a pod still booting", pods: []*corev1.Pod{booting}, want: false},
		{name: "a serving pod", pods: []*corev1.Pod{live}, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := evidence.PodSetLost(tc.pods); got != tc.want {
				t.Fatalf("PodSetLost = %v, want %v", got, tc.want)
			}
		})
	}
}

// A row the roll promoted onto the update revision runs that revision
// ahead of the Component's current one. Read against the revision it
// runs, a wedged pod of that revision is the row's own and a pod of the
// revision the roll replaced, or of no known revision, is a leftover; the
// plain reading stays on the current revision, so the same pushed pod is
// no wedge to it.
func TestCrashLoopWedgedPodOn_ReadsTheRowAgainstTheRevisionItRuns(t *testing.T) {
	const pushed = "engine-def456"
	row := &types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady, RunningRevision: pushed}
	for _, tc := range []struct {
		name string
		hash string
		want bool
	}{
		{name: "pod on the revision the row runs", hash: query.RevisionFromName(pushed).Hash(), want: true},
		{name: "pod on the current revision the roll replaced", hash: query.RevisionFromName(clRevision).Hash()},
		{name: "pod on a revision the Component does not know", hash: "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := crashLoopPod("engine-0-default-0", 10*time.Minute, tc.hash)
			got, _, _ := evidence.CrashLoopWedgedPodOn(crashLoopInput(time.Minute), row, 1, []*corev1.Pod{pod}, pushed, true)
			if (got != nil) != tc.want {
				t.Fatalf("wedge on the running revision = %v, want %v", got != nil, tc.want)
			}
		})
	}
	pushedPod := crashLoopPod("engine-0-default-0", 10*time.Minute, query.RevisionFromName(pushed).Hash())
	if _, got, _ := evidence.CrashLoopWedge(crashLoopInput(time.Minute), row, 1, []*corev1.Pod{pushedPod}); got {
		t.Fatalf("the plain reading stays on the current revision; a pushed pod's wedge with no counted crash behind it is the escalation's")
	}
}

// A promoted pod that has failed readiness past the grace is out of
// service: a set of such pods serves nothing, and a gang whose routed
// leader is one does too. Inside the grace, or on a pod that never
// served, the set keeps its reading: its wait may still resolve.
func TestPodSetServesNothing_UnreadyPastTheGraceIsDark(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	runner := func(pod *corev1.Pod, name string) *corev1.Pod {
		pod.Labels = map[string]string{query.LabelRevisionHash: hash, query.LabelRunner: name}
		return pod
	}
	past := unreadyAfterServingPod("engine-0-default-0", tNow.Add(-2*time.Minute))
	inside := unreadyAfterServingPod("engine-0-default-0", tNow.Add(-30*time.Second))
	never := runningNotReadyPod("engine-0-default-0", tNow.Add(-2*time.Minute))

	for _, tc := range []struct {
		name string
		pods []*corev1.Pod
		want bool
	}{
		{name: "unready past the grace", pods: []*corev1.Pod{past}, want: true},
		{name: "unready inside the grace", pods: []*corev1.Pod{inside}},
		{name: "never promoted", pods: []*corev1.Pod{never}},
		{name: "unready past the grace beside a serving pod", pods: []*corev1.Pod{past, servingPod("engine-0-default-1")}},
		{name: "leader unready past the grace beside a serving worker", pods: []*corev1.Pod{runner(unreadyAfterServingPod("engine-0-leader-0", tNow.Add(-2*time.Minute)), "leader"), runner(servingPod("engine-0-worker-0"), "worker")}, want: true},
		{name: "worker unready past the grace beside a serving leader", pods: []*corev1.Pod{runner(servingPod("engine-0-leader-0"), "leader"), runner(unreadyAfterServingPod("engine-0-worker-0", tNow.Add(-2*time.Minute)), "worker")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := evidence.PodSetServesNothing(tc.pods, tNow, time.Minute); got != tc.want {
				t.Fatalf("PodSetServesNothing = %v, want %v", got, tc.want)
			}
			if got := evidence.PodSetServesNothing(tc.pods, tNow, 0); got {
				t.Fatalf("PodSetServesNothing = true with no grace configured: the window does not exist")
			}
		})
	}
}

// A member unready past the grace takes its set out of the gate's
// serving count exactly as a parked member does; inside the grace it is
// a member still booting.
func TestPodSetUnavailableOnParkedMember_UnreadyMemberPastTheGrace(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	runner := func(pod *corev1.Pod, name string) *corev1.Pod {
		pod.Labels = map[string]string{query.LabelRevisionHash: hash, query.LabelRunner: name}
		return pod
	}
	leader := runner(servingPod("engine-0-leader-0"), "leader")
	for _, tc := range []struct {
		name string
		pods []*corev1.Pod
		want bool
	}{
		{name: "worker unready past the grace", pods: []*corev1.Pod{leader, runner(unreadyAfterServingPod("engine-0-worker-0", tNow.Add(-2*time.Minute)), "worker")}, want: true},
		{name: "worker unready inside the grace", pods: []*corev1.Pod{leader, runner(unreadyAfterServingPod("engine-0-worker-0", tNow.Add(-30*time.Second)), "worker")}},
		{name: "worker never promoted", pods: []*corev1.Pod{leader, runner(runningNotReadyPod("engine-0-worker-0", tNow.Add(-2*time.Minute)), "worker")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := evidence.PodSetUnavailableOnParkedMember(tc.pods, 2, tNow, time.Minute); got != tc.want {
				t.Fatalf("PodSetUnavailableOnParkedMember = %v, want %v", got, tc.want)
			}
		})
	}
}

// A promoted pod of the row's revision that has failed readiness past
// the grace is a wedge of the row, named by the kubelet's own reason;
// inside the grace the reading says how long until it is one, and a pod
// that never served is no wedge at any age.
func TestCrashLoopWedge_UnreadyPastTheGraceIsAWedge(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	own := func(pod *corev1.Pod) *corev1.Pod {
		pod.Labels = map[string]string{query.LabelRevisionHash: hash}
		return pod
	}
	row := &types.InstanceStatus{Index: 0, Phase: types.InstancePhaseReady}
	input := crashLoopInput(time.Minute)

	reason, wedged, left := evidence.CrashLoopWedge(input, row, 1, []*corev1.Pod{own(unreadyAfterServingPod("engine-0-default-0", tNow.Add(-2*time.Minute)))})
	if !wedged || left != 0 {
		t.Fatalf("unready past the grace: wedged = %v, grace left = %s, want a wedge", wedged, left)
	}
	if !strings.Contains(reason, "engine-0-default-0") || !strings.Contains(reason, evidence.ReasonContainersNotReady) {
		t.Fatalf("reason %q must name the pod and the kubelet's reason", reason)
	}
	if _, wedged, left := evidence.CrashLoopWedge(input, row, 1, []*corev1.Pod{own(unreadyAfterServingPod("engine-0-default-0", tNow.Add(-10*time.Second)))}); wedged || left != 50*time.Second {
		t.Fatalf("unready inside the grace: wedged = %v, grace left = %s, want no wedge with 50s left", wedged, left)
	}
	if _, wedged, left := evidence.CrashLoopWedge(input, row, 1, []*corev1.Pod{own(runningNotReadyPod("engine-0-default-0", tNow.Add(-2*time.Minute)))}); wedged || left != 0 {
		t.Fatalf("never promoted: wedged = %v, grace left = %s, want neither", wedged, left)
	}
	if _, wedged, _ := evidence.CrashLoopWedge(input, row, 1, []*corev1.Pod{unreadyAfterServingPod("engine-0-default-0", tNow.Add(-2*time.Minute))}); !wedged {
		t.Fatalf("a pod with no revision label stays in scope and reads as the row's own wedge; got none")
	}
}

// TestPodSetOutOfRotation: the roll's ordering reading. A non-empty pod
// set with no routed pod in rotation is out of rotation now: a promoted
// pod unready inside its grace counts as one past it does, as do a parked
// pod, a terminal pod and a pod that never served; a serving pod anywhere
// in the set keeps it in rotation, a gang reads its leader alone, and a
// set of nothing but deleting pods, or no pods, is not out of rotation.
// Every set that serves nothing by the graced reading is out of rotation.
func TestPodSetOutOfRotation(t *testing.T) {
	hash := query.RevisionFromName(clRevision).Hash()
	runner := func(pod *corev1.Pod, name string) *corev1.Pod {
		pod.Labels = map[string]string{query.LabelRevisionHash: hash, query.LabelRunner: name}
		return pod
	}
	inside := unreadyAfterServingPod("engine-0-default-0", tNow.Add(-30*time.Second))
	past := unreadyAfterServingPod("engine-0-default-0", tNow.Add(-2*time.Minute))
	never := runningNotReadyPod("engine-0-default-0", tNow.Add(-2*time.Minute))
	wedged := crashLoopPod("engine-0-default-0", 10*time.Minute, hash)
	terminal := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "engine-0-default-0"}, Status: corev1.PodStatus{Phase: corev1.PodFailed}}
	deleting := unreadyAfterServingPod("engine-0-default-0", tNow.Add(-2*time.Minute))
	ts := metav1.NewTime(tNow)
	deleting.DeletionTimestamp = &ts

	for _, tc := range []struct {
		name string
		pods []*corev1.Pod
		want bool
	}{
		{name: "unready inside the grace", pods: []*corev1.Pod{inside}, want: true},
		{name: "unready past the grace", pods: []*corev1.Pod{past}, want: true},
		{name: "never promoted", pods: []*corev1.Pod{never}, want: true},
		{name: "crash-looping pod", pods: []*corev1.Pod{wedged}, want: true},
		{name: "terminal pod", pods: []*corev1.Pod{terminal}, want: true},
		{name: "serving pod", pods: []*corev1.Pod{servingPod("engine-0-default-0")}},
		{name: "unready beside a serving pod", pods: []*corev1.Pod{inside, servingPod("engine-0-default-1")}},
		{name: "leader unready inside the grace beside a serving worker", pods: []*corev1.Pod{runner(unreadyAfterServingPod("engine-0-leader-0", tNow.Add(-30*time.Second)), "leader"), runner(servingPod("engine-0-worker-0"), "worker")}, want: true},
		{name: "worker unready beside a serving leader", pods: []*corev1.Pod{runner(servingPod("engine-0-leader-0"), "leader"), runner(unreadyAfterServingPod("engine-0-worker-0", tNow.Add(-2*time.Minute)), "worker")}},
		{name: "only a deleting pod", pods: []*corev1.Pod{deleting}},
		{name: "no pods", pods: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := evidence.PodSetOutOfRotation(tc.pods)
			if got != tc.want {
				t.Fatalf("PodSetOutOfRotation = %v, want %v", got, tc.want)
			}
			if evidence.PodSetServesNothing(tc.pods, tNow, time.Minute) && !got {
				t.Fatalf("a set that serves nothing must be out of rotation")
			}
		})
	}
}

// TestPodSetDarkOnReadiness pins the set reading a pass takes over pods it
// may itself have drained: every live routed pod running with its kubelet
// readiness failing for the grace reads dark, gate on or off; a pod in
// rotation, one inside its grace, an empty set and a set of workers alone
// do not.
func TestPodSetDarkOnReadiness(t *testing.T) {
	grace := time.Minute
	worker := func(pod *corev1.Pod) *corev1.Pod {
		if pod.Labels == nil {
			pod.Labels = map[string]string{}
		}
		pod.Labels[query.LabelRunner] = "worker"
		return pod
	}
	for _, tc := range []struct {
		name string
		pods []*corev1.Pod
		want bool
	}{
		{name: "promoted pod dark", pods: []*corev1.Pod{unreadyAfterServingPod("engine-0-default-0", tNow.Add(-2*time.Minute))}, want: true},
		{name: "drained pod dark", pods: []*corev1.Pod{runningNotReadyPod("engine-0-default-0", tNow.Add(-2*time.Minute))}, want: true},
		{name: "gang leader dark beside a serving worker", pods: []*corev1.Pod{
			unreadyAfterServingPod("engine-0-leader-0", tNow.Add(-2*time.Minute)), worker(servingPod("engine-0-worker-0"))}, want: true},
		{name: "inside the grace", pods: []*corev1.Pod{unreadyAfterServingPod("engine-0-default-0", tNow.Add(-10*time.Second))}},
		{name: "serving", pods: []*corev1.Pod{servingPod("engine-0-default-0")}},
		{name: "workers alone", pods: []*corev1.Pod{worker(runningNotReadyPod("engine-0-worker-0", tNow.Add(-2*time.Minute)))}},
		{name: "empty", pods: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := evidence.PodSetDarkOnReadiness(tc.pods, tNow, grace); got != tc.want {
				t.Fatalf("PodSetDarkOnReadiness = %v, want %v", got, tc.want)
			}
		})
	}
}
