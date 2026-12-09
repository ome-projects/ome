package replay

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const twoFailedReplacements = singlePodUpdateWalk + `  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 0, containerWaiting: ImagePullBackOff}
      - member.surgePodCreated: {component: engine, index: 1, containerWaiting: ImagePullBackOff}
  - tick: 4
    events:
      - clock.advance: 60s
      - member.surgeFailed: {component: engine, index: 0, reason: ImagePullBackOff}
      - member.surgeFailed: {component: engine, index: 1, reason: ImagePullBackOff, recordedAttempt: 1}
`

// A retry becomes due when the replay clock reaches the time recorded for the two failures.
func dueSurgeRetry(t *testing.T) (*driver, *member) {
	t.Helper()
	d := driverAfterWalk(t, twoFailedReplacements)
	m := d.members[v1beta1.EngineComponent]
	d.clock.SetTime(m.retryBlock.NextRetryAt.Time)
	return d, m
}

func TestSurgeRetryStartsAfterItsScheduledTime(t *testing.T) {
	driver, member := dueSurgeRetry(t)
	driver.clock.Step(time.Second)
	event := TimelineEvent{ID: SurgeRetryStarted, Args: EventArgs{Component: "engine"}}
	checkEventResult(t, driver, event, "component=engine instances=2", "")
	checkRetriedRows(t, driver, member, []int32{0, 1})
	if member.retryBlock.State != types.RetryBlockRetryInProgress {
		t.Fatalf("retry state = %s, want %s", member.retryBlock.State, types.RetryBlockRetryInProgress)
	}
}

// The retry must belong to the scheduled attempt on the replica's current update revision.
func TestSurgeRetryRequiresAScheduledAttempt(t *testing.T) {
	const scheduled = "replay: member.surgeRetryStarted needs a scheduled single-pod retry"
	for _, test := range []struct {
		name, component string
		change          func(*driver, *member)
		want            string
	}{
		{"missing component", "", nil, "replay: event member.surgeRetryStarted needs a component"},
		{"unknown component", "decoder", nil, `replay: component "decoder" is not declared by the service`},
		{"gang", "engine", func(_ *driver, m *member) { m.workers = 1 }, scheduled},
		{"retry already started", "engine", func(_ *driver, m *member) { m.retryBlock.State = types.RetryBlockRetryInProgress }, scheduled},
		{"no retry time", "engine", func(_ *driver, m *member) { m.retryBlock.NextRetryAt = nil }, scheduled},
		{"before the retry time", "engine", func(d *driver, _ *member) { d.clock.Step(-time.Nanosecond) }, "replay: engine cannot start before %s"},
		{"replica read fails", "engine", func(d *driver, _ *member) { refuseEventRead(d, &v1beta1.InferenceReplica{}, 1) }, "replay: read replica svc-a-engine: read refused"},
		{"replica pass fails", "engine", func(d *driver, _ *member) { refuseEventRead(d, &corev1.PodList{}, 1) }, "read refused"},
		{"another attempt", "engine", func(_ *driver, m *member) { m.retryBlock.AttemptsStarted++ }, "replay: the replica did not admit the scheduled retry of %s"},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, m := dueSurgeRetry(t)
			want := test.want
			switch test.name {
			case "before the retry time":
				want = fmt.Sprintf(want, m.retryBlock.NextRetryAt)
			case "another attempt":
				want = fmt.Sprintf(want, m.revisions[m.target].Name)
			}
			if test.change != nil {
				test.change(d, m)
			}
			checkEventResult(t, d, TimelineEvent{ID: SurgeRetryStarted, Args: EventArgs{Component: test.component}}, "", want)
		})
	}
}

// Each eligible replacement starts separately, in the order the replica reports its rows.
func TestSurgeRetryStartsOnlyForFailedReplacements(t *testing.T) {
	for _, test := range []struct {
		name      string
		change    func(*member)
		started   []int32
		wantError string
		noGrace   bool
	}{
		{name: "both failed pods", started: []int32{0, 1}},
		{name: "delete without grace", started: []int32{0, 1}, noGrace: true},
		{name: "zero seconds of grace", change: func(member *member) { member.terminationGrace = new(int64) }, started: []int32{0, 1}},
		{name: "missing first row", change: func(m *member) { m.rows = m.rows[1:] }, started: []int32{1}},
		{name: "first row targets the old version", change: func(m *member) {
			m.row(0).target = m.current
			m.podOn(0, m.current).failedUID = "earlier-pod"
		}, started: []int32{1}},
		{name: "first replacement disappeared", change: func(m *member) {
			m.pods = slices.DeleteFunc(m.pods, func(p podState) bool { return p.index == 0 && p.version == m.target })
		}, started: []int32{1}},
		{name: "first replacement has no failure", change: func(m *member) { m.podOn(0, m.target).failedUID = "" }, started: []int32{1}},
		{name: "neither replacement has a failure", change: func(m *member) {
			m.podOn(0, m.target).failedUID, m.podOn(1, m.target).failedUID = "", ""
		}, wantError: "replay: the replica did not retry a failed replacement on engine"},
		{name: "second deletion fails after first starts", change: func(m *member) {
			m.podOn(1, m.target).ordinal = m.podOn(1, m.current).ordinal
		}, started: []int32{0}, wantError: "replay: the replica did not request deletion of failed pod svc-a-engine-1-default-0"},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, m := dueSurgeRetry(t)
			if test.noGrace {
				m.terminationGrace = nil
			}
			if test.change != nil {
				test.change(m)
			}
			detail := ""
			block := m.retryBlock
			if test.wantError == "" {
				detail = fmt.Sprintf("component=engine instances=%d", len(test.started))
				block.State = types.RetryBlockRetryInProgress
			}
			checkEventResult(t, d, TimelineEvent{ID: SurgeRetryStarted, Args: EventArgs{Component: "engine"}}, detail, test.wantError)
			if !reflect.DeepEqual(block, m.retryBlock) {
				t.Errorf("retry record = %+v, want %+v", m.retryBlock, block)
			}
			checkRetriedRows(t, d, m, test.started)
		})
	}
}

// Only the admitted rows get a fresh update window and lose their failed pods.
func checkRetriedRows(t *testing.T, d *driver, m *member, started []int32) {
	t.Helper()
	for i := range m.rows {
		row := &m.rows[i]
		if !slices.Contains(started, row.index) {
			if row.phase == v1beta1.OMENativeInstanceUpdating {
				t.Errorf("unrequested Instance %d entered Updating", row.index)
			}
			continue
		}
		window := row.surge
		if row.phase != v1beta1.OMENativeInstanceUpdating || window == nil || window.target != m.target ||
			!window.started.Time.Equal(d.clock.Now()) || !window.deadline.Time.Equal(d.clock.Now().Add(2*time.Minute)) {
			t.Errorf("Instance %d retry has phase %s and window %+v", row.index, row.phase, window)
		}
		pod := m.podOn(row.index, m.target)
		removed := m.terminationGrace == nil || *m.terminationGrace <= 0
		if (pod == nil) != removed || (pod != nil && !pod.terminating) {
			t.Errorf("Instance %d still has replacement %+v with grace %v", row.index, pod, m.terminationGrace)
		}
	}
}

// The retry record and operation must identify this attempt, even if the replay still sees a failed pod.
func TestSurgeRetryChecksThePublishedOperation(t *testing.T) {
	type instanceOperation = v1beta1.InstanceOperation
	type replicaStatus = v1beta1.InferenceReplicaStatus
	const admission = "replay: the replica did not admit the scheduled retry of "
	const skipped = "replay: the replica did not retry a failed replacement on engine"
	for _, test := range []struct {
		name   string
		change func(*replicaStatus, *instanceOperation)
		want   string
	}{
		{"record absent", func(s *replicaStatus, _ *instanceOperation) { s.RetryBlocks = nil }, admission},
		{"record still waiting", func(s *replicaStatus, _ *instanceOperation) { s.RetryBlocks[0].State = v1beta1.RetryBlockBackoff }, admission},
		{"replica changed revision", func(s *replicaStatus, _ *instanceOperation) { s.UpdateRevision = s.CurrentRevision }, admission},
		{"create operation", func(_ *replicaStatus, operation *instanceOperation) { operation.Type = v1beta1.InstanceOperationCreate }, skipped},
		{"drain step", func(_ *replicaStatus, operation *instanceOperation) { operation.Step = types.UpdateStepSurgeDrain }, skipped},
		{"another revision", func(s *replicaStatus, operation *instanceOperation) { operation.TargetRevision = s.CurrentRevision }, skipped},
		{"earlier start", func(_ *replicaStatus, operation *instanceOperation) {
			operation.StartedAt.Time = operation.StartedAt.Add(-time.Second)
		}, skipped},
		{"matching operation still needs deletion", nil, "replay: the replica did not request deletion of failed pod svc-a-engine-0-default-1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, m := dueSurgeRetry(t)
			replica := lastPublishedReplica(t, d, m)
			target := replica.Status.UpdateRevision
			replica.Status.RetryBlocks[0].State = v1beta1.RetryBlockRetryInProgress
			rows, _, err := irstatus.DecodeStatus(&replica.Status, uint64(replica.Status.Replicas))
			if err != nil {
				t.Fatal(err)
			}
			rows[0].Operation = &instanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepSurge, TargetRevision: target, StartedAt: metav1.NewTime(d.clock.Now())}
			if test.change != nil {
				test.change(&replica.Status, rows[0].Operation)
			}
			want := test.want
			if want == admission {
				want += target
			}
			checkEventResult(t, d, TimelineEvent{ID: SurgeRetryStarted, Args: EventArgs{Component: "engine"}}, "", want)
		})
	}
}

// Admission returns the replica's pass only when its published retry matches the one due.
func TestAdmittedSurgeRetry(t *testing.T) {
	type replicaStatus = v1beta1.InferenceReplicaStatus
	const scheduled = "replay: member.surgeRetryStarted needs a scheduled single-pod retry"
	const rejected = "replay: the replica did not admit the scheduled retry of {revision}"
	for _, test := range []struct {
		name   string
		change func(*driver, *member, *replicaStatus)
		want   string
	}{
		{"gang before retry time", func(d *driver, m *member, _ *replicaStatus) {
			m.workers = 1
			d.clock.Step(-time.Nanosecond)
			refuseEventRead(d, &v1beta1.InferenceReplica{}, 1)
		}, scheduled},
		{"retry already in progress", func(_ *driver, m *member, _ *replicaStatus) { m.retryBlock.State = types.RetryBlockRetryInProgress }, scheduled},
		{"retry has no date", func(_ *driver, m *member, _ *replicaStatus) { m.retryBlock.NextRetryAt = nil }, scheduled},
		{"older revision still held", func(_ *driver, _ *member, status *replicaStatus) {
			status.RetryBlocks = append(status.RetryBlocks, v1beta1.RetryBlock{
				TargetRevision: status.CurrentRevision, State: v1beta1.RetryBlockHeld, AttemptsStarted: 2,
			})
		}, ""},
		{"one nanosecond early", func(d *driver, _ *member, _ *replicaStatus) {
			d.clock.Step(-time.Nanosecond)
			refuseEventRead(d, &v1beta1.InferenceReplica{}, 1)
		}, "replay: engine cannot start before {time}"},
		{"replica read fails", func(d *driver, _ *member, _ *replicaStatus) { refuseEventRead(d, &v1beta1.InferenceReplica{}, 1) }, "replay: read replica svc-a-engine: read refused"},
		{"consultation fails", func(d *driver, _ *member, _ *replicaStatus) { refuseEventRead(d, &corev1.PodList{}, 1) }, "read refused"},
		{"no retry record", func(_ *driver, _ *member, status *replicaStatus) { status.RetryBlocks = nil }, rejected},
		{"another revision has a retry", func(_ *driver, _ *member, status *replicaStatus) {
			status.RetryBlocks[0].TargetRevision = status.CurrentRevision
		}, rejected},
		{"replica is waiting", func(_ *driver, _ *member, status *replicaStatus) {
			status.RetryBlocks[0].State = v1beta1.RetryBlockBackoff
		}, rejected},
		{"replica is one attempt behind", func(_ *driver, _ *member, status *replicaStatus) { status.RetryBlocks[0].AttemptsStarted-- }, rejected},
		{"replica is one attempt ahead", func(_ *driver, _ *member, status *replicaStatus) { status.RetryBlocks[0].AttemptsStarted++ }, rejected},
		{"update revision changed during the pass", func(_ *driver, _ *member, status *replicaStatus) { status.UpdateRevision = status.CurrentRevision }, rejected},
		{"at the scheduled time", nil, ""},
		{"after the scheduled time", func(d *driver, _ *member, _ *replicaStatus) { d.clock.Step(time.Nanosecond) }, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, m := dueSurgeRetry(t)
			replica := lastPublishedReplica(t, d, m)
			revision := replica.Status.UpdateRevision
			want := strings.NewReplacer("{time}", m.retryBlock.NextRetryAt.String(), "{revision}", revision).Replace(test.want)
			replica.Status.RetryBlocks[0].State = v1beta1.RetryBlockRetryInProgress
			if test.change != nil {
				test.change(d, m, &replica.Status)
			}
			pass, err := d.admittedSurgeRetry(t.Context(), m, TimelineEvent{ID: SurgeRetryStarted})
			if want != "" {
				require.EqualError(t, err, want)
				require.Nil(t, pass)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, pass)
			require.Equal(t, revision, pass.status.UpdateRevision)
			require.Equal(t, replica.Status.RetryBlocks, pass.status.RetryBlocks)
		})
	}
}

// A retry selects the failed pod on the row that the replica started updating at this instant.
func TestFailedSurgeReplacement(t *testing.T) {
	type instanceStatus = v1beta1.OMENativeInstanceStatus
	for _, test := range []struct {
		name   string
		change func(*member, *instanceStatus)
		match  bool
	}{
		{"no operation", func(_ *member, result *instanceStatus) { result.Operation = nil }, false},
		{"create operation", func(_ *member, result *instanceStatus) { result.Operation.Type = v1beta1.InstanceOperationCreate }, false},
		{"draining the source", func(_ *member, result *instanceStatus) { result.Operation.Step = types.UpdateStepSurgeDrain }, false},
		{"different revision", func(_ *member, result *instanceStatus) { result.Operation.TargetRevision = "other" }, false},
		{"earlier start", func(_ *member, result *instanceStatus) {
			result.Operation.StartedAt.Time = result.Operation.StartedAt.Add(-time.Nanosecond)
		}, false},
		{"later start", func(_ *member, result *instanceStatus) {
			result.Operation.StartedAt.Time = result.Operation.StartedAt.Add(time.Nanosecond)
		}, false},
		{"missing row", func(_ *member, result *instanceStatus) { result.Index++ }, false},
		{"row wants another version", func(m *member, result *instanceStatus) {
			m.row(result.Index).target = m.current
			m.podOn(result.Index, m.current).failedUID = "other-pod"
		}, false},
		{"missing replacement", func(m *member, result *instanceStatus) { m.podOn(result.Index, m.target).index++ }, false},
		{"no failed pod identity", func(m *member, result *instanceStatus) { m.podOn(result.Index, m.target).failedUID = "" }, false},
		{"same instant in another time zone", func(_ *member, result *instanceStatus) {
			result.Operation.StartedAt.Time = result.Operation.StartedAt.In(time.FixedZone("offset", 3600))
		}, true},
		{"matching row and pod", nil, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, m := dueSurgeRetry(t)
			revision := m.revisions[m.target].Name
			result := instanceStatus{Index: 1, Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepSurge,
				TargetRevision: revision, StartedAt: metav1.NewTime(d.clock.Now()),
			}}
			if test.change != nil {
				test.change(m, &result)
			}
			row, pod := d.failedSurgeReplacement(m, result, revision)
			if test.match {
				require.Same(t, m.row(result.Index), row)
				require.Same(t, m.podOn(result.Index, m.target), pod)
				return
			}
			require.Nil(t, row)
			require.Nil(t, pod)
		})
	}
}

type retryDeletionCase struct {
	name         string
	listed       bool
	deleting     bool
	podGrace     *int64
	differentPod bool
	readError    error
	writeError   error
	grace        *int64
	removed      bool
	wantError    string
}

// The replica's copy can show a different pod or deletion state from the replay's own pod store.
func (test retryDeletionCase) replicaPods(original *corev1.Pod, now time.Time) client.Reader {
	builder := fake.NewClientBuilder()
	if test.listed {
		builder.WithObjects(test.listedPod(original, now))
	}
	return &observerReadClient{Client: builder.Build(), resource: reflect.TypeOf(original), remaining: 1, cause: test.readError}
}

// The listed pod carries the identity and deletion state the case asks for.
func (test retryDeletionCase) listedPod(original *corev1.Pod, now time.Time) *corev1.Pod {
	pod := original.DeepCopy()
	if test.differentPod {
		pod.UID = "other-pod"
	}
	if test.deleting {
		test.markDeleting(pod, now)
	}
	return pod
}

// A deleting pod keeps a finalizer until its deadline, which its grace period can push out.
func (test retryDeletionCase) markDeleting(pod *corev1.Pod, now time.Time) {
	deadline := now
	if test.podGrace != nil {
		pod.DeletionGracePeriodSeconds = test.podGrace
		deadline = now.Add(time.Duration(*test.podGrace) * time.Second)
	}
	pod.DeletionTimestamp = &metav1.Time{Time: deadline}
	pod.Finalizers = []string{"example.com/cleanup"}
}

// A refusal leaves the pod alone. An accepted deletion keeps its identity and deadline until its grace expires.
func TestObserveRetryDeletion(t *testing.T) {
	const unrequested = "replay: the replica did not request deletion of failed pod svc-a-engine-1-default-1"
	grace := ptr.To(int64(7))
	for _, test := range []retryDeletionCase{
		{name: "same pod still running", listed: true, wantError: unrequested},
		{name: "another pod deleting under the same name", listed: true, deleting: true, differentPod: true, grace: grace, wantError: unrequested},
		{name: "read fails", readError: errors.New("pod read refused"), wantError: "pod read refused"},
		{name: "pod read canceled", readError: context.Canceled, wantError: context.Canceled.Error()},
		{name: "absent with no grace", removed: true},
		{name: "deleting with zero grace", listed: true, deleting: true, grace: ptr.To(int64(0)), removed: true},
		{name: "deleting with negative grace", listed: true, deleting: true, grace: ptr.To(int64(-1)), removed: true},
		{name: "absent with positive grace", grace: grace},
		{name: "deleting with positive grace", listed: true, deleting: true, grace: grace},
		{name: "pod has time left before deletion", listed: true, deleting: true, podGrace: grace, grace: grace},
		{name: "removal fails", writeError: errors.New("pod delete refused"), wantError: "pod delete refused"},
		{name: "deadline write fails", grace: grace, writeError: errors.New("pod update refused"), wantError: "replay: set deletion deadline for pod svc-a-engine-1-default-1: pod update refused"},
		{name: "grace exceeds the clock", grace: ptr.To(int64(math.MaxInt64)), wantError: "replay: member.surgeRetryStarted needs a positive grace period that fits the walk's clock"},
	} {
		t.Run(test.name, test.checkDeletion)
	}
}

// The replay changes only the requested replacement in both its pod list and its API objects.
func (test retryDeletionCase) checkDeletion(t *testing.T) {
	d, m := dueSurgeRetry(t)
	m.terminationGrace = test.grace
	failed := m.podOn(1, m.target)
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podName(m.component, *failed)}
	original := &corev1.Pod{}
	require.NoError(t, d.cluster.cli.Get(t.Context(), key, original))
	before := slices.Clone(m.pods)
	if test.writeError != nil {
		d.cluster.cli = interceptor.NewClient(d.cluster.cli.(client.WithWatch), interceptor.Funcs{
			Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
				return test.writeError
			},
			Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
				return test.writeError
			},
		})
	}
	err := d.observeRetryDeletion(t.Context(), m, failed, test.replicaPods(original, d.clock.Now()))
	observed := &corev1.Pod{}
	read := d.cluster.cli.Get(t.Context(), key, observed)
	if test.wantError != "" {
		require.EqualError(t, err, test.wantError)
		if test.readError != nil {
			require.ErrorIs(t, err, test.readError)
		}
		if test.writeError != nil {
			require.ErrorIs(t, err, test.writeError)
		}
		require.NoError(t, read)
		require.Equal(t, original, observed)
		require.Equal(t, before, m.pods)
		return
	}
	require.NoError(t, err)
	if test.removed {
		require.True(t, apierrors.IsNotFound(read), "pod read returned %v", read)
		want := slices.DeleteFunc(before, func(p podState) bool { return p.failedUID == original.UID })
		require.Equal(t, want, m.pods)
		return
	}
	require.NoError(t, read)
	require.Equal(t, original.UID, observed.UID)
	require.Equal(t, test.grace, observed.DeletionGracePeriodSeconds)
	require.NotNil(t, observed.DeletionTimestamp)
	require.True(t, observed.DeletionTimestamp.Time.Equal(d.clock.Now().Add(time.Duration(*test.grace)*time.Second)))
	for i := range before {
		if before[i].failedUID == original.UID {
			before[i].terminating = true
		}
	}
	require.Equal(t, before, m.pods)
}
