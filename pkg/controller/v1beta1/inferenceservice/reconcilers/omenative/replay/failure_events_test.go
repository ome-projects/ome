package replay

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestSiblingsReferenceTheSpentAttemptOfTheirRevision(t *testing.T) {
	const startSibling = "member.surgePodCreated: {component: engine, index: 1}"
	const first = "member.failed: {component: engine, index: 0, reason: ImagePullBackOff}"
	const second = "member.failed: {component: engine, index: 1, reason: ImagePullBackOff, recordedAttempt: 1}"
	opening := strings.TrimSuffix(singlePodSurgeWalk, "  - tick: 3\n    events:\n")
	opening += "      - member.capacityLost[oldRevision]: {component: engine}\n"
	walk := withRecreateTicks(opening, []string{startSibling, first}, []string{second})
	view := lastTick(t, walk)
	ir := view.Replicas[v1beta1.EngineComponent]
	if len(ir.Status.RetryBlocks) != 1 || ir.Status.RetryBlocks[0].AttemptsStarted != 1 {
		t.Fatalf("two failed Instances should have one spent attempt: %+v", ir.Status.RetryBlocks)
	}
	for _, row := range recreateRows(t, ir) {
		if row.Phase != v1beta1.OMENativeInstanceFailed || row.LastFailure == nil || row.LastFailure.Reason != "ImagePullBackOff" {
			t.Errorf("Instance %d did not publish its own failure: %+v", row.Index, row)
		}
	}

	for _, tc := range []struct {
		name  string
		first []string
		next  string
		want  string
	}{
		{"started after the failure", []string{first, startSibling}, second, "no open attempt"},
		{"missing failure", []string{startSibling}, second, "no recorded attempt"},
		{"wrong number", []string{startSibling, first}, strings.Replace(second, "recordedAttempt: 1", "recordedAttempt: 2", 1), "no recorded attempt"},
		{"same Instance", []string{first}, strings.Replace(second, "index: 1", "index: 0", 1), "already supplied"},
		{"next revision", []string{startSibling, first, "spec.revision[new]: {component: engine, image: registry.example.com/runtime:v3}"}, second, "no recorded attempt"},
		{"uncounted", []string{startSibling, first}, strings.Replace(second, "recordedAttempt:", "unrecorded: true, recordedAttempt:", 1), "uncounted failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runWalk(t, withRecreateTicks(opening, tc.first, []string{tc.next}), nil)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("invalid sibling observation returned %v, want %q", err, tc.want)
			}
		})
	}
}

func TestServingInstancesShareOneFailedAttempt(t *testing.T) {
	fixture := waitingReplacements(t)
	event := fixture.event
	event.Args.Reason = "ImagePullBackOff"
	checkEventResult(t, fixture.driver, event, "component=engine index=0 revision=example.com/runner:v2 reason=ImagePullBackOff", "")
	event.Args.Index, event.Args.RecordedAttempt = new(int32(1)), new(int32(1))
	checkEventResult(t, fixture.driver, event, "component=engine index=1 revision=example.com/runner:v2 reason=ImagePullBackOff recordedAttempt=1", "")
	for index := range int32(2) {
		row := fixture.member.row(index)
		require.Equal(t, v1beta1.OMENativeInstanceReady, row.phase, "Instance %d", index)
		require.Equal(t, event.Args.Reason, row.failureReason, "Instance %d", index)
	}
	require.Equal(t, int32(1), fixture.member.failedAttempts)
}

type failureEventFixture struct {
	driver      *driver
	member      *member
	row         *rowState
	source      *podState
	replacement *podState
	pod         *corev1.Pod
	event       TimelineEvent
}

// Two Instances have open attempts, and their replacement pods have waited exactly one grace period.
func waitingReplacements(t *testing.T) *failureEventFixture {
	t.Helper()
	opening, _, _ := strings.Cut(twoFailedReplacements, "  - tick: 4\n")
	driver := driverAfterWalk(t, opening)
	member := driver.members[v1beta1.EngineComponent]
	row := member.row(0)
	replacement := member.podOn(0, row.target)
	key := client.ObjectKey{Namespace: driver.opts.Namespace, Name: driver.podName(member.component, *replacement)}
	pod := &corev1.Pod{}
	require.NoError(t, driver.cluster.cli.Get(t.Context(), key, pod))
	driver.clock.SetTime(row.surge.started.Add(driver.cfg.PodFailureGrace.Duration))
	return &failureEventFixture{
		driver: driver, member: member, row: row, source: member.podOn(0, row.running), replacement: replacement, pod: pod,
		event: TimelineEvent{ID: "member.failed", Args: EventArgs{Component: "engine", Index: new(int32), Reason: "DeadlineExceeded"}},
	}
}

type failedEventCase struct {
	name                                         string
	change                                       func(*failureEventFixture)
	detail, refusal                              string
	attempts                                     int32
	keepsServing, observed, recordsPodIdentifier bool
}

// A serving source can keep an Instance Ready after its replacement fails.
func TestFailedEventSelectsTheInstanceAndCountsItsFailure(t *testing.T) {
	const plain = "component=engine index=0 phase=Failed reason=DeadlineExceeded"
	const surge = "component=engine index=0 revision=example.com/runner:v2 reason=DeadlineExceeded"
	const terminal = "component=engine index=0 phase=Failed reason=ImagePullBackOff"
	for _, test := range []failedEventCase{
		{name: "missing component and index", change: func(fixture *failureEventFixture) { fixture.event.Args = EventArgs{} }, refusal: "replay: event member.failed needs a component"},
		{name: "undeclared component", change: func(fixture *failureEventFixture) { fixture.event.Args.Component = "decoder" }, refusal: `replay: component "decoder" is not declared by the service`},
		{name: "missing index", change: func(fixture *failureEventFixture) { fixture.event.Args.Index = nil }, refusal: "replay: member.failed needs the row index"},
		{name: "absent row", change: func(fixture *failureEventFixture) { fixture.event.Args.Index = new(int32(9)) }, refusal: "replay: member.failed: no row 9"},
		{name: "number before the first failure", change: func(fixture *failureEventFixture) { fixture.event.Args.RecordedAttempt = new(int32(1)) },
			refusal: "replay: member.failed has no recorded attempt 1 for engine Instance 0 on this revision"},
		{name: "unrecorded with a number", change: func(fixture *failureEventFixture) {
			fixture.event.Args.Unrecorded, fixture.event.Args.RecordedAttempt = true, new(int32(1))
		}, refusal: "replay: member.failed cannot name a recorded attempt for an uncounted failure"},
		{name: "unrecorded outside a gang", change: func(fixture *failureEventFixture) { fixture.event.Args.Unrecorded = true },
			refusal: "replay: member.failed: unrecorded applies to a gang surge. Instance 0 of engine is outside the pair"},
		{name: "failed surge with a retry policy", detail: surge, attempts: 1, keepsServing: true, observed: true},
		{name: "failed surge without a replacement", change: func(fixture *failureEventFixture) { fixture.replacement.version = nil },
			refusal: "replay: member.failed: Instance 0 of engine has no pod on the target revision; stage member.surgePodCreated for it first"},
		{name: "failed surge with a counted sibling", change: func(fixture *failureEventFixture) {
			fixture.member.retryPolicy = nil
			fixture.member.countFailure(fixture.member.row(1), fixture.row.target, fixture.event.Args, fixture.driver.clock.Now())
			fixture.event.Args.RecordedAttempt = new(int32(1))
		}, detail: surge + " recordedAttempt=1", attempts: 1, keepsServing: true},
		{name: "terminal wait without a retry policy", change: func(fixture *failureEventFixture) {
			fixture.member.retryPolicy, fixture.event.Args.Reason = nil, "ImagePullBackOff"
		}, detail: terminal, attempts: 1},
		{name: "gang failure", change: func(fixture *failureEventFixture) { fixture.member.workers = 1 }, detail: plain, attempts: 1},
		{name: "running on the target", change: func(fixture *failureEventFixture) {
			fixture.row.running = fixture.row.target
			fixture.replacement.ready, fixture.replacement.serving = true, true
		}, detail: plain, attempts: 1},
		{name: "source missing", change: func(fixture *failureEventFixture) { fixture.source.version = nil }, detail: plain, attempts: 1},
		{name: "source unready", change: func(fixture *failureEventFixture) { fixture.source.ready = false }, detail: plain, attempts: 1},
		{name: "source outside traffic", change: func(fixture *failureEventFixture) { fixture.source.serving = false }, detail: plain, attempts: 1},
		{name: "source terminating", change: func(fixture *failureEventFixture) { fixture.source.terminating = true }, detail: plain, attempts: 1},
		{name: "terminal wait under a retry policy", change: func(fixture *failureEventFixture) {
			fixture.source.serving, fixture.event.Args.Reason = false, "ImagePullBackOff"
		}, detail: terminal, attempts: 1, observed: true, recordsPodIdentifier: true},
		{name: "terminal wait one second short", change: func(fixture *failureEventFixture) {
			fixture.source.serving, fixture.event.Args.Reason = false, "ImagePullBackOff"
			fixture.driver.clock.Step(-time.Second)
		}, refusal: "replay: engine Instance 0 has not waited in ImagePullBackOff for 1m0s on this attempt"},
	} {
		t.Run(test.name, test.check)
	}
}

// A refusal leaves the row open. An accepted report records the reason and spends the expected attempt.
func (test failedEventCase) check(t *testing.T) {
	t.Helper()
	fixture := waitingReplacements(t)
	fixture.row.recreate = &v1beta1.InstanceOperation{StartedAt: fixture.row.surge.started}
	if test.change != nil {
		test.change(fixture)
	}
	before := *fixture.row
	checkEventResult(t, fixture.driver, fixture.event, test.detail, test.refusal)
	require.Equal(t, test.attempts, fixture.member.failedAttempts)
	if test.refusal != "" {
		require.Equal(t, before, *fixture.row)
		require.Empty(t, fixture.replacement.failedUID)
		return
	}
	require.Equal(t, fixture.event.Args.Reason, fixture.row.failureReason)
	if test.keepsServing {
		require.Equal(t, v1beta1.OMENativeInstanceReady, fixture.row.phase)
		require.True(t, fixture.row.served)
	} else {
		require.Equal(t, v1beta1.OMENativeInstanceFailed, fixture.row.phase)
		require.Nil(t, fixture.row.recreate)
	}
	test.checkFailurePod(t, fixture)
}

// A retry can record the replacement's name and time. A terminal wait also records its exact UID.
func (test failedEventCase) checkFailurePod(t *testing.T, fixture *failureEventFixture) {
	t.Helper()
	if test.observed {
		require.Equal(t, fixture.pod.Name, fixture.row.failurePod)
		require.Equal(t, fixture.driver.clock.Now(), fixture.row.failureTime.Time)
	} else {
		require.Empty(t, fixture.row.failurePod)
		require.True(t, fixture.row.failureTime.IsZero())
	}
	if test.recordsPodIdentifier {
		require.Equal(t, fixture.pod.UID, fixture.replacement.failedUID)
	} else {
		require.Empty(t, fixture.replacement.failedUID)
	}
}

type containerStartCase struct {
	name    string
	change  func(*failureEventFixture)
	reads   int
	refusal string
}

// Grace covers the attempt, pod age and time without ready containers. Replay checks the current wait reason.
func TestContainerStartFailureRequiresThePublishedPodToWait(t *testing.T) {
	const noGrace = "replay: engine needs a positive pod failure grace"
	const waiting = "replay: engine Instance 0 has not waited in ImagePullBackOff for 1m0s on this attempt"
	for _, test := range []containerStartCase{
		{"no grace configured", func(fixture *failureEventFixture) { fixture.driver.cfg.PodFailureGrace = nil }, 0, noGrace},
		{"zero grace", func(fixture *failureEventFixture) { fixture.driver.cfg.PodFailureGrace.Duration = 0 }, 0, noGrace},
		{"negative grace", func(fixture *failureEventFixture) { fixture.driver.cfg.PodFailureGrace.Duration = -time.Second }, 0, noGrace},
		{"closed attempt", func(fixture *failureEventFixture) { fixture.row.phase = v1beta1.OMENativeInstanceFailed }, 0, waiting},
		{"unpublished pod", func(fixture *failureEventFixture) { fixture.replacement.published = false }, 0, waiting},
		{"terminating pod", func(fixture *failureEventFixture) { fixture.replacement.terminating = true }, 0, waiting},
		{"already failed pod", func(fixture *failureEventFixture) { fixture.replacement.failedUID = "earlier-pod" }, 0, waiting},
		{"runner has started", func(fixture *failureEventFixture) { fixture.replacement.runner.State.Waiting = nil }, 0, waiting},
		{"runtime still creating the container", func(fixture *failureEventFixture) {
			fixture.event.Args.Reason = "CreateContainerError"
			fixture.replacement.runner.State.Waiting = &corev1.ContainerStateWaiting{Reason: fixture.event.Args.Reason, Message: "context deadline exceeded"}
		}, 0, "replay: engine Instance 0 has not waited in CreateContainerError for 1m0s on this attempt"},
		{"different terminal reason", func(fixture *failureEventFixture) { fixture.replacement.runner.State.Waiting.Reason = "ErrImagePull" }, 0, waiting},
		{"read error", nil, 1, "read refused"},
		{"missing pod UID", func(fixture *failureEventFixture) { fixture.pod.UID = "" }, 1, waiting},
		{"unpublished revision", func(fixture *failureEventFixture) { delete(fixture.member.revisions, fixture.row.target) }, 1, waiting},
		{"neither member nor pod identifies the revision", func(fixture *failureEventFixture) {
			delete(fixture.member.revisions, fixture.row.target)
			delete(fixture.pod.Labels, query.LabelRevisionHash)
		}, 1, waiting},
		{"pod of another revision", func(fixture *failureEventFixture) { fixture.pod.Labels[query.LabelRevisionHash] = "another-version" }, 1, waiting},
		{"pod of another rebuild", func(fixture *failureEventFixture) { fixture.replacement.rebuilds++ }, 1, waiting},
		{"surge started inside grace", func(fixture *failureEventFixture) {
			fixture.row.surge.started.Time = fixture.row.surge.started.Add(time.Nanosecond)
		}, 1, waiting},
		{"recreate started inside grace", func(fixture *failureEventFixture) {
			fixture.row.recreate = &v1beta1.InstanceOperation{StartedAt: metav1.NewTime(fixture.row.surge.started.Add(time.Nanosecond))}
			fixture.row.surge = nil
		}, 1, waiting},
		{"pod created inside grace", func(fixture *failureEventFixture) {
			fixture.pod.CreationTimestamp = metav1.NewTime(fixture.driver.clock.Now())
		}, 1, waiting},
		{"pod lost readiness inside grace", func(fixture *failureEventFixture) {
			fixture.pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(fixture.driver.clock.Now())}}
		}, 1, waiting},
		{"published runner reports another reason", func(fixture *failureEventFixture) {
			fixture.pod.Status.ContainerStatuses[0].State.Waiting.Reason = "ErrImagePull"
		}, 1, waiting},
		{"both waited exactly one grace period", nil, 1, ""},
		{"past grace while a sibling just started", func(fixture *failureEventFixture) {
			fixture.driver.clock.Step(time.Nanosecond)
			fixture.member.row(1).surge.started = metav1.NewTime(fixture.driver.clock.Now())
		}, 1, ""},
		{"open create without a surge or recreate", func(fixture *failureEventFixture) {
			fixture.row.surge, fixture.row.phase = nil, v1beta1.OMENativeInstanceCreating
		}, 1, ""},
		{"surge supplies the start when both operations exist", func(fixture *failureEventFixture) {
			fixture.row.recreate = &v1beta1.InstanceOperation{StartedAt: metav1.NewTime(fixture.driver.clock.Now())}
		}, 1, ""},
	} {
		t.Run(test.name, test.check)
	}
}

// A refusal preserves the stored failure UID. Only a pod that passes the local checks needs an API read.
func (test containerStartCase) check(t *testing.T) {
	t.Helper()
	fixture := waitingReplacements(t)
	fixture.event.Args.Reason = "ImagePullBackOff"
	if test.change != nil {
		test.change(fixture)
	}
	fixture.driver.cluster.cli = fake.NewClientBuilder().WithObjects(fixture.pod).Build()
	failAt := 1 + test.reads
	if test.refusal == "read refused" {
		failAt = 1
	}
	refuseEventRead(fixture.driver, &corev1.Pod{}, failAt)
	reader := fixture.driver.cluster.cli.(*observerReadClient)
	expectedPodIdentifier := fixture.replacement.failedUID
	err := fixture.driver.observeContainerStartFailure(t.Context(), fixture.member, fixture.row, fixture.replacement, fixture.event.Args.Reason)
	require.Equal(t, test.reads, failAt-reader.remaining)
	if test.refusal == "read refused" {
		require.Same(t, reader.cause, err)
	}
	if test.refusal != "" {
		require.EqualError(t, err, test.refusal)
	} else {
		require.NoError(t, err)
		expectedPodIdentifier = fixture.pod.UID
	}
	require.Equal(t, expectedPodIdentifier, fixture.replacement.failedUID)
}

// Only a sibling whose original attempt is still open can share the failure counted for its revision.
func TestRecordedAttemptMatchesTheRevisionAndSibling(t *testing.T) {
	const uncounted = "replay: member.failed cannot name a recorded attempt for an uncounted failure"
	const mismatch = "replay: member.failed has no recorded attempt 2 for engine Instance 1 on this revision"
	const closed = "replay: engine Instance 1 has no open attempt on the failed revision"
	for _, test := range []struct {
		name    string
		change  func(*member, *rowState, *EventArgs)
		refusal string
	}{
		{"unnumbered uncounted failure", func(_ *member, _ *rowState, arguments *EventArgs) {
			arguments.RecordedAttempt, arguments.Unrecorded = nil, true
		}, ""},
		{"uncounted failure", func(_ *member, _ *rowState, arguments *EventArgs) { arguments.Unrecorded = true }, uncounted},
		{"environment caused the failure", func(_ *member, _ *rowState, arguments *EventArgs) { arguments.Reason = "Unschedulable" }, uncounted},
		{"zero everywhere", func(member *member, _ *rowState, arguments *EventArgs) {
			*arguments.RecordedAttempt, member.failedAttempts, member.heldAttempts, member.lastCountedFailure.number = 0, 0, 0, 0
		}, "replay: member.failed has no recorded attempt 0 for engine Instance 1 on this revision"},
		{"negative number everywhere", func(member *member, _ *rowState, arguments *EventArgs) {
			*arguments.RecordedAttempt, member.failedAttempts, member.heldAttempts, member.lastCountedFailure.number = -1, -1, -1, -1
		}, "replay: member.failed has no recorded attempt -1 for engine Instance 1 on this revision"},
		{"different failure count", func(member *member, _ *rowState, _ *EventArgs) { member.failedAttempts++ }, mismatch},
		{"different recorded number", func(member *member, _ *rowState, _ *EventArgs) { member.lastCountedFailure.number-- }, mismatch},
		{"different held number", func(member *member, _ *rowState, _ *EventArgs) { member.heldAttempts-- }, mismatch},
		{"no revision recorded", func(member *member, row *rowState, _ *EventArgs) {
			member.lastCountedFailure.revision, member.target, row.target = nil, nil, nil
		}, mismatch},
		{"new target for component", func(member *member, _ *rowState, _ *EventArgs) { member.target = &memberVersion{} }, mismatch},
		{"new target for row", func(_ *member, row *rowState, _ *EventArgs) { row.target = &memberVersion{} }, mismatch},
		{"same Instance twice", func(member *member, row *rowState, _ *EventArgs) { member.lastCountedFailure.index = row.index }, "replay: engine Instance 1 already supplied recorded attempt 2"},
		{"sibling absent at failure", func(member *member, row *rowState, _ *EventArgs) {
			delete(member.lastCountedFailure.siblings, row.index)
			row.rebuilds = 0
		}, closed},
		{"sibling rebuilt", func(_ *member, row *rowState, _ *EventArgs) { row.rebuilds++ }, closed},
		{"sibling finished", func(_ *member, row *rowState, _ *EventArgs) { row.phase = v1beta1.OMENativeInstanceReady }, closed},
		{"updating sibling at held number", nil, ""},
		{"creating sibling without a hold", func(member *member, row *rowState, _ *EventArgs) {
			member.heldAttempts, row.phase = 0, v1beta1.OMENativeInstanceCreating
		}, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			version := &memberVersion{}
			row := rowState{index: 1, rebuilds: 3, phase: v1beta1.OMENativeInstanceUpdating, target: version}
			member := member{component: v1beta1.EngineComponent, target: version, failedAttempts: 2, heldAttempts: 2,
				lastCountedFailure: recordedFailure{index: 0, number: 2, revision: version, siblings: map[int32]int64{1: 3}}}
			event := TimelineEvent{ID: "member.failed", Args: EventArgs{RecordedAttempt: new(int32(2))}}
			if test.change != nil {
				test.change(&member, &row, &event.Args)
			}
			err := member.checkRecordedAttempt(event, &row)
			if test.refusal == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, test.refusal)
			}
		})
	}
}

func TestFailedInstanceKeepsItsOwnServingPod(t *testing.T) {
	const replacement = "member.surgePodCreated: {component: engine, index: 1}"
	const loss = "member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}"
	const failure = "member.failed: {component: engine, index: 1, reason: DeadlineExceeded}"
	walk := withRecreateTicks(singlePodUpdateWalk, []string{replacement, loss}, []string{failure})
	engine := driverAfterWalk(t, walk).members[v1beta1.EngineComponent]
	row := engine.row(1)
	require.Nil(t, engine.podOn(0, engine.current))
	require.Equal(t, "DeadlineExceeded", row.failureReason)
	require.Equal(t, v1beta1.OMENativeInstanceReady, row.phase)
	require.Equal(t, int32(1), engine.failedAttempts)
}
