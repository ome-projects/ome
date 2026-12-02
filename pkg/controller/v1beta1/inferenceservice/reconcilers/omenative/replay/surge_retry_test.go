package replay

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const singlePodUpdateWalk = `scenario: three-engines-on-two-versions
cells: ["run/example-cell"]
initial:
  replicas:
    engine: {nodeName: node-a, terminationGracePeriodSeconds: 5}
  config:
    podFailureGrace: 60s
    instanceReadyTimeout: 2m
    updateRetry: {maxAttempts: 3, initialDelay: 1m, maxDelay: 30m, multiplier: 2}
  service:
    components:
      engine:
        replicas: 3
        image: example.com/runner:v1
        updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 2, maxUnavailable: 0}}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: example.com/runner:v2}
`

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

// The next event sees the objects and rows published by the walk's last tick.
func driverAfterWalk(t *testing.T, walk string) *driver {
	t.Helper()
	var last *driver
	runGangTicks(t, walk, func(d *driver, _ int) { last = d })
	return last
}

// The event must return the complete detail on success or the first refusal on failure.
func checkEventResult(t *testing.T, d *driver, event TimelineEvent, wantDetail, wantError string) {
	t.Helper()
	detail, err := eventAppliers[event.ID](t.Context(), d, event)
	message := ""
	if err != nil {
		message = err.Error()
	}
	if detail != wantDetail || message != wantError || (err != nil) != (wantError != "") {
		t.Fatalf("%s returned (%q, %v), want detail %q and error %q", event.Key(), detail, err, wantDetail, wantError)
	}
}

// Refusing a particular API read lets each event report the error at that step.
func refuseEventRead(d *driver, object runtime.Object, read int) {
	d.cluster.cli = &observerReadClient{Client: d.cluster.cli, resource: reflect.TypeOf(object), remaining: read, cause: errors.New("read refused")}
}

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

type publishedReplicaClient struct {
	client.Client
	replica *v1beta1.InferenceReplica
}

// A replica waiting for another finalizer keeps its last published operations during the consultation.
func (c publishedReplicaClient) List(ctx context.Context, list client.ObjectList, options ...client.ListOption) error {
	if replicas, ok := list.(*v1beta1.InferenceReplicaList); ok {
		replicas.Items = []v1beta1.InferenceReplica{*c.replica.DeepCopy()}
		return nil
	}
	return c.Client.List(ctx, list, options...)
}

// Give the consultation its own replica read so an earlier update revision can still be observed.
func lastPublishedReplica(t *testing.T, d *driver, m *member) *v1beta1.InferenceReplica {
	t.Helper()
	replica, err := d.replica(t.Context(), m.component)
	if err != nil {
		t.Fatal(err)
	}
	at := metav1.NewTime(d.clock.Now())
	replica.DeletionTimestamp = &at
	replica.Finalizers = []string{"example.com/cleanup"}
	d.cluster.cli = publishedReplicaClient{Client: d.cluster.cli, replica: replica}
	return replica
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
