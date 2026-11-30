package replay

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// servingPod builds a pod the kubelet reports Ready and the engine's gate
// reports serving.
func servingPod(name string) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}}
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionTrue, traceStart)
	setPodCondition(pod, corev1.PodReady, corev1.ConditionTrue, traceStart)
	setPodCondition(pod, query.ServingConditionType, corev1.ConditionTrue, traceStart)
	return pod
}

// readyRow builds a settled Ready row publishing one pod.
func readyRow(index int32) types.InstanceStatus {
	return types.InstanceStatus{Index: index, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "rev-a", PodCount: 1}
}

func intOrString(value string) *intstr.IntOrString {
	parsed := intstr.Parse(value)
	return &parsed
}

func classesOf(findings []Finding) []string {
	var out []string
	for _, finding := range findings {
		out = append(out, finding.Class)
	}
	return out
}

func expectClasses(t *testing.T, got []Finding, want []string) {
	t.Helper()
	if classes := classesOf(got); !reflect.DeepEqual(classes, want) {
		t.Fatalf("findings %v, want %v\n%+v", classes, want, got)
	}
}

// TestCheckCapacity holds I1 to its budget: the floor is replicas minus the
// engine's resolved maxUnavailable, counted over pods that are Ready,
// serving and in a routed rotation.
func TestCheckCapacity(t *testing.T) {
	twoReady := []types.InstanceStatus{readyRow(0), readyRow(1)}
	oneServing := map[int32][]*corev1.Pod{0: {servingPod("p-0")}, 1: {servingPod("p-1")}}
	routed := map[string]string{"p-0": "svc-rev-a"}
	cases := []struct {
		name string
		view TickView
		want []string
	}{
		{
			name: "one of two serves under maxUnavailable one",
			view: TickView{Spec: TickSpec{Replicas: 2, MaxUnavailable: intOrString("1")}, Rows: twoReady, Pods: oneServing, Routed: routed},
		},
		{
			name: "one of two serves under maxUnavailable zero",
			view: TickView{Spec: TickSpec{Replicas: 2, MaxUnavailable: intOrString("0")}, Rows: twoReady, Pods: oneServing, Routed: routed},
			want: []string{"I1/below-floor[Ready]"},
		},
		{
			name: "a serving pod outside every routed rotation does not count",
			view: TickView{Spec: TickSpec{Replicas: 1, MaxUnavailable: intOrString("0")}, Rows: twoReady[:1], Pods: oneServing, Routed: nil},
			want: []string{"I1/below-floor[Ready]"},
		},
		{
			name: "an unset budget checks nothing",
			view: TickView{Spec: TickSpec{Replicas: 2}, Rows: twoReady, Pods: oneServing, Routed: routed},
		},
		{
			name: "a deleted owner checks nothing",
			view: TickView{Spec: TickSpec{Replicas: 2, MaxUnavailable: intOrString("0"), Teardown: true}, Rows: twoReady, Pods: oneServing, Routed: routed},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expectClasses(t, CheckCapacity(tc.view), tc.want)
		})
	}
}

// TestCheckBoundedWaits holds I3: an in-flight operation past its deadline
// names a wait or the pass recorded a hold; a settled row runs no clock.
func TestCheckBoundedWaits(t *testing.T) {
	now := traceStart.Add(time.Hour)
	overdue := metav1.NewTime(now.Add(-time.Minute))
	inFlight := func(waiting string) types.InstanceStatus {
		return types.InstanceStatus{Index: 0, Phase: types.InstancePhaseUpdating, Operation: &types.InstanceOperation{
			ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain, Deadline: overdue, Waiting: waiting,
		}}
	}
	failed := inFlight("")
	failed.Phase = types.InstancePhaseFailed
	cases := []struct {
		name string
		view TickView
		want []string
	}{
		{
			name: "overdue with a waiting reason",
			view: TickView{Now: now, Rows: []types.InstanceStatus{inFlight(types.RejectionReasonQuotaExceeded)}},
		},
		{
			name: "overdue with a hold recorded",
			view: TickView{Now: now, Rows: []types.InstanceStatus{inFlight("")}, Holds: []types.RolloutHold{{Gate: types.RolloutHoldGateBudget}}},
		},
		{
			name: "overdue with nothing to explain it",
			view: TickView{Now: now, Rows: []types.InstanceStatus{inFlight("")}},
			want: []string{"I3/overdue-unexplained[Update/Drain]"},
		},
		{
			name: "a spent attempt on a Failed row runs no clock",
			view: TickView{Now: now, Rows: []types.InstanceStatus{failed}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expectClasses(t, CheckBoundedWaits(tc.view), tc.want)
		})
	}
}

// TestCheckStatusTruth holds I4: Ready means a serving pod, Failed means
// none unless the failure names a replacement, and PodCount is the pod
// count.
func TestCheckStatusTruth(t *testing.T) {
	failedRow := func(failedPod string) types.InstanceStatus {
		row := readyRow(0)
		row.Phase = types.InstancePhaseFailed
		if failedPod != "" {
			row.LastFailure = &types.InstanceTermination{PodName: failedPod, Reason: "Error"}
		}
		return row
	}
	servingAt0 := map[int32][]*corev1.Pod{0: {servingPod("p-0")}}
	cases := []struct {
		name string
		view TickView
		want []string
	}{
		{
			name: "a Ready row with a serving pod",
			view: TickView{Rows: []types.InstanceStatus{readyRow(0)}, Pods: servingAt0},
		},
		{
			name: "a Ready row with no pod",
			view: TickView{Rows: []types.InstanceStatus{readyRow(0)}},
			want: []string{"I4/ready-row-dark[no-pods]", "I4/podcount-differs[Ready]"},
		},
		{
			name: "a Failed row whose failed pod serves",
			view: TickView{Rows: []types.InstanceStatus{failedRow("p-0")}, Pods: servingAt0},
			want: []string{"I4/failed-row-serving[no-operation]"},
		},
		{
			name: "a Failed row whose failure names a replacement beside the serving source",
			view: TickView{Rows: []types.InstanceStatus{failedRow("p-0-replacement")}, Pods: servingAt0},
		},
		{
			name: "a Failed row with no serving pod",
			view: TickView{Rows: []types.InstanceStatus{failedRow("")}, Pods: map[int32][]*corev1.Pod{0: {{ObjectMeta: metav1.ObjectMeta{Name: "p-0"}}}}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expectClasses(t, CheckStatusTruth(tc.view), tc.want)
		})
	}
}

// TestCheckSingleOwner holds I5: one identity-changing write per index per
// tick, and one operation type per index per tick.
func TestCheckSingleOwner(t *testing.T) {
	ready := readyRow(0)
	opened := readyRow(0)
	opened.Phase = types.InstancePhaseUpdating
	opened.Operation = &types.InstanceOperation{ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepInPlace, StartedAt: metav1.NewTime(traceStart)}
	refreshed := CloneRow(opened)
	refreshed.Operation.LastProgressAt = metav1.NewTime(traceStart.Add(time.Second))
	advanced := CloneRow(opened)
	advanced.Operation.Step = types.UpdateStepDrain
	restarted := readyRow(0)
	restarted.Phase = types.InstancePhaseRestarting
	restarted.Operation = &types.InstanceOperation{ID: "restart-0-1", Type: types.InstanceOperationRestart, Step: "Drain"}
	commit := func(before, after *types.InstanceStatus) RowCommit {
		return RowCommit{Index: 0, Outcome: PreconditionOK, Before: before, After: after}
	}
	cases := []struct {
		name    string
		commits []RowCommit
		want    []string
	}{
		{
			name:    "one opening write and one stamp",
			commits: []RowCommit{commit(&ready, &opened), commit(&opened, &refreshed)},
		},
		{
			name:    "a rejected second write committed nothing",
			commits: []RowCommit{commit(&ready, &opened), {Index: 0, Outcome: PreconditionRejected, Before: &opened}},
		},
		{
			name:    "two writes advancing the same operation",
			commits: []RowCommit{commit(&ready, &opened), commit(&opened, &advanced)},
			want:    []string{"I5/identity-writes[Ready>Update/InPlace>Update/Drain]"},
		},
		{
			name:    "one verb closes and another opens",
			commits: []RowCommit{commit(&opened, &ready), commit(&ready, &restarted)},
			want:    []string{"I5/identity-writes[Update/InPlace>Ready>Restart/Drain]", "I5/two-operation-types[Restart,Update]"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expectClasses(t, CheckSingleOwner(TickView{Commits: tc.commits}), tc.want)
		})
	}
}

// TestCheckSurgeCeiling holds the surge ceiling: live pods never exceed
// replicas plus the resolved maxSurge, in pods of one Instance each, or
// one replacement per Instance when the plan declares no maxSurge; a pod
// being deleted or in a terminal phase holds no slot; a deleted owner
// checks nothing.
func TestCheckSurgeCeiling(t *testing.T) {
	pod := func(name string) *corev1.Pod { return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}} }
	terminating := pod("p-0-old")
	deletion := metav1.NewTime(traceStart)
	terminating.DeletionTimestamp = &deletion
	failed := pod("p-0-dead")
	failed.Status.Phase = corev1.PodFailed
	pinned := readyRow(1)
	pinned.Phase = types.InstancePhaseFailed
	pinned.Operation = &types.InstanceOperation{ID: "migrate-1-1", Type: types.InstanceOperationMigrate, Step: "CreateSurge"}
	gangTarget := readyRow(1)
	gangTarget.Phase = types.InstancePhaseCreating
	gangTarget.Operation = &types.InstanceOperation{ID: "update-1-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget}
	cases := []struct {
		name string
		view TickView
		want []string
	}{
		{
			name: "a replacement inside the allowance",
			view: TickView{
				Spec: TickSpec{Replicas: 1, PodsPerInstance: 1, MaxSurge: intOrString("1")},
				Rows: []types.InstanceStatus{readyRow(0), pinned},
				Pods: map[int32][]*corev1.Pod{0: {pod("p-0")}, 1: {pod("p-1")}},
			},
		},
		{
			name: "a third pod beside a migration pair",
			view: TickView{
				Spec: TickSpec{Replicas: 1, PodsPerInstance: 1, MaxSurge: intOrString("1")},
				Rows: []types.InstanceStatus{readyRow(0), pinned},
				Pods: map[int32][]*corev1.Pod{0: {pod("p-0")}, 1: {pod("p-1")}, 2: {pod("p-2")}},
			},
			want: []string{"ceiling/live-pods-over[maxSurge][Failed,no-row]"},
		},
		{
			name: "a deleting pod and a dead pod hold no slot",
			view: TickView{
				Spec: TickSpec{Replicas: 1, PodsPerInstance: 1, MaxSurge: intOrString("0")},
				Rows: []types.InstanceStatus{readyRow(0)},
				Pods: map[int32][]*corev1.Pod{0: {pod("p-0"), terminating, failed}},
			},
		},
		{
			name: "a gang counts its members",
			view: TickView{
				Spec: TickSpec{Replicas: 1, PodsPerInstance: 2, MaxSurge: intOrString("1")},
				Rows: []types.InstanceStatus{readyRow(0), gangTarget},
				Pods: map[int32][]*corev1.Pod{0: {pod("p-0-l"), pod("p-0-w")}, 1: {pod("p-1-l"), pod("p-1-w"), pod("p-1-w2")}},
			},
			want: []string{"ceiling/live-pods-over[maxSurge][Update/GangSurgeTarget]"},
		},
		{
			name: "no maxSurge allows one replacement per Instance",
			view: TickView{
				Spec: TickSpec{Replicas: 1, PodsPerInstance: 1},
				Rows: []types.InstanceStatus{readyRow(0), pinned},
				Pods: map[int32][]*corev1.Pod{0: {pod("p-0")}, 1: {pod("p-1")}},
			},
		},
		{
			name: "no maxSurge and a third pod beside a migration pair",
			view: TickView{
				Spec: TickSpec{Replicas: 1, PodsPerInstance: 1},
				Rows: []types.InstanceStatus{readyRow(0), pinned},
				Pods: map[int32][]*corev1.Pod{0: {pod("p-0")}, 1: {pod("p-1")}, 2: {pod("p-2")}},
			},
			want: []string{"ceiling/live-pods-over[unbudgeted][Failed,no-row]"},
		},
		{
			name: "a deleted owner checks nothing",
			view: TickView{
				Spec: TickSpec{Replicas: 1, PodsPerInstance: 1, MaxSurge: intOrString("0"), Teardown: true},
				Rows: []types.InstanceStatus{readyRow(0)},
				Pods: map[int32][]*corev1.Pod{0: {pod("p-0")}, 1: {pod("p-1")}},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expectClasses(t, CheckSurgeCeiling(tc.view), tc.want)
		})
	}
}

// TestCheckOwnership checks which row and record writes can share an Instance in one pass.
func TestCheckOwnership(t *testing.T) {
	const releasedMigrationClass = "I5/pin-dropped-record-open"
	const firstRequest = "request-1"
	surge := int32(1)
	source := readyRow(0)
	source.Phase = types.InstancePhaseMigrating
	source.Operation = &types.InstanceOperation{ID: "migrate-0-1", Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: firstRequest, SurgeIndex: &surge}
	sourceFailed := CloneRow(source)
	sourceFailed.Phase = types.InstancePhaseFailed
	released := readyRow(0)
	draining := readyRow(0)
	draining.Phase = types.InstancePhaseUpdating
	draining.Operation = &types.InstanceOperation{ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain, TargetRevision: "rev-b"}
	retired := CloneRow(draining)
	retired.Phase = types.InstancePhaseDeleting
	retired.Operation = &types.InstanceOperation{ID: "delete-0-1", Type: types.InstanceOperationDelete, Step: "Drain"}
	created := readyRow(1)
	created.Phase = types.InstancePhaseCreating
	created.Operation = &types.InstanceOperation{ID: "create-1-1", Type: types.InstanceOperationCreate, Step: "CreatePods"}
	open := types.MigrationRecord{RequestUUID: firstRequest, Phase: types.MigrationPhaseSurgePending, SourceInstance: 0, SurgeInstance: &surge}
	closed := open
	closed.Phase = types.MigrationPhaseFailed
	ready0 := readyRow(0)
	opened0 := readyRow(0)
	opened0.Phase = types.InstancePhaseUpdating
	opened0.Operation = &types.InstanceOperation{ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepInPlace}
	refreshed0 := CloneRow(opened0)
	refreshed0.Operation.LastProgressAt = metav1.NewTime(traceStart.Add(time.Second))
	restarted0 := readyRow(0)
	restarted0.Phase = types.InstancePhaseRestarting
	restarted0.Operation = &types.InstanceOperation{ID: "restart-0-1", Type: types.InstanceOperationRestart, Step: "Drain"}
	ready1 := readyRow(1)
	draining1 := readyRow(1)
	draining1.Phase = types.InstancePhaseUpdating
	draining1.Operation = &types.InstanceOperation{ID: "update-1-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain, TargetRevision: "rev-b"}
	retired1 := CloneRow(draining1)
	retired1.Phase = types.InstancePhaseDeleting
	retired1.Operation = &types.InstanceOperation{ID: "delete-1-1", Type: types.InstanceOperationDelete, Step: "Drain"}
	sourceWithoutRequest := CloneRow(source)
	sourceWithoutRequest.Operation.RequestUUID = ""
	sourceWithOtherRequest := CloneRow(source)
	sourceWithOtherRequest.Operation.RequestUUID = "request-other"
	const secondRequest = "request-2"
	source1 := readyRow(1)
	source1.Phase = types.InstancePhaseMigrating
	source1.Operation = &types.InstanceOperation{ID: "migrate-1-2", Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: secondRequest}
	surgeMigrate := readyRow(1)
	surgeMigrate.Phase = types.InstancePhaseCreating
	surgeMigrate.Operation = &types.InstanceOperation{ID: "migrate-1-1", Type: types.InstanceOperationMigrate, Step: "CreateSurge"}
	open1 := types.MigrationRecord{RequestUUID: secondRequest, Phase: types.MigrationPhaseSurgePending, SourceInstance: 1}
	openNoSurge := open
	openNoSurge.SurgeInstance = nil
	advanced := open
	advanced.Phase = types.MigrationPhaseSurgeReady
	otherOpen := types.MigrationRecord{RequestUUID: "request-9", Phase: types.MigrationPhaseAccepted, SourceInstance: 5}
	commit := func(index int32, batch int, before, after *types.InstanceStatus) RowCommit {
		return RowCommit{Index: index, Outcome: PreconditionOK, Batch: batch, Before: before, After: after}
	}
	block := func(batch int) RetryBlockCommit {
		return RetryBlockCommit{TargetRevision: "rev-b", Disposition: RetryBlockPersisted, Batch: batch, After: &types.RetryBlock{TargetRevision: "rev-b", AttemptsStarted: 1}}
	}
	cases := []struct {
		name string
		view TickView
		want []string
	}{
		{
			name: "a scale-down charges the ladder of the attempt it retires",
			view: TickView{Commits: []RowCommit{commit(0, 3, &draining, &retired)}, RetryCommits: []RetryBlockCommit{block(3)}},
			want: []string{"I5/two-owners[Delete,Update][Update/SurgeDrain>Delete/Drain]"},
		},
		{
			name: "a ladder write in another status write charges nothing here",
			view: TickView{Commits: []RowCommit{commit(0, 3, &draining, &retired)}, RetryCommits: []RetryBlockCommit{block(4)}},
		},
		{
			name: "the create pass fills a row the migration record names",
			view: TickView{
				Commits:         []RowCommit{commit(1, 1, nil, &created)},
				MigrationWrites: []MigrationCommit{{RequestUUID: firstRequest, After: &open}},
				Migrations:      []types.MigrationRecord{open},
			},
			want: []string{"I5/two-owners[Create,Migrate][Empty>Create/CreatePods]"},
		},
		{
			name: "a pin dropped while its record stays open and unwritten",
			view: TickView{Commits: []RowCommit{commit(0, 1, &source, &released)}, Migrations: []types.MigrationRecord{open}},
			want: []string{releasedMigrationClass + "[Migrate/CreateSurge>Ready]"},
		},
		{
			name: "a pin dropped by the pass that closes the record",
			view: TickView{
				Commits:         []RowCommit{commit(0, 1, &source, &released)},
				Migrations:      []types.MigrationRecord{closed},
				MigrationWrites: []MigrationCommit{{RequestUUID: firstRequest, Before: &open, After: &closed}},
			},
		},
		{
			name: "a pin dropped after its record closed",
			view: TickView{Commits: []RowCommit{commit(0, 1, &source, &released)}, Migrations: []types.MigrationRecord{closed}},
		},
		{
			name: "a failed row keeps its migration operation",
			view: TickView{Commits: []RowCommit{commit(0, 1, &source, &sourceFailed)}, Migrations: []types.MigrationRecord{open}},
		},
		{
			name: "a deleted owner's rows belong to the teardown",
			view: TickView{Spec: TickSpec{Teardown: true}, Commits: []RowCommit{commit(0, 1, &source, nil)}, Migrations: []types.MigrationRecord{open}},
		},
		{
			name: "one row write under one operation",
			view: TickView{Commits: []RowCommit{commit(1, 1, nil, &created)}},
		},
		{
			name: "a row write that clears its operation belongs to the cleared attempt",
			view: TickView{Commits: []RowCommit{commit(0, 1, &draining, &released)}},
		},
		{
			name: "a row write with no operation on either side claims no owner",
			view: TickView{Commits: []RowCommit{commit(0, 1, &released, &released)}},
		},
		{
			name: "a rejected write claims no owner",
			view: TickView{Commits: []RowCommit{commit(1, 1, nil, &created),
				{Index: 1, Outcome: PreconditionRejected, Batch: 1, Before: &created, After: &draining1}}},
		},
		{
			name: "two row writes under two operations",
			view: TickView{Commits: []RowCommit{commit(0, 1, &ready0, &opened0), commit(0, 1, &opened0, &restarted0)}},
			want: []string{"I5/two-owners[Restart,Update][Ready>Update/InPlace>Restart/Drain]"},
		},
		{
			name: "a retry charged under the same operation reports nothing",
			view: TickView{Commits: []RowCommit{commit(0, 3, &draining, &draining)}, RetryCommits: []RetryBlockCommit{block(3)}},
		},
		{
			name: "a create and its retry in one write share one owner",
			view: TickView{Commits: []RowCommit{commit(1, 1, nil, &created)}, RetryCommits: []RetryBlockCommit{block(1)}},
		},
		{
			name: "a retry beside a row without an operation charges nothing",
			view: TickView{Commits: []RowCommit{commit(0, 5, &released, &released)}, RetryCommits: []RetryBlockCommit{block(5)}},
		},
		{
			name: "a rejected row in the retry's write charges nothing",
			view: TickView{
				Commits:      []RowCommit{commit(0, 4, &draining, &draining), {Index: 0, Outcome: PreconditionRejected, Batch: 3, After: &retired}},
				RetryCommits: []RetryBlockCommit{block(3)},
			},
		},
		{
			name: "a migration write alone claims one owner and reports nothing",
			view: TickView{MigrationWrites: []MigrationCommit{{RequestUUID: firstRequest, After: &open}}, Migrations: []types.MigrationRecord{open}},
		},
		{
			name: "a migration write is read off its before side too",
			view: TickView{
				Commits:         []RowCommit{commit(0, 1, &ready0, &opened0)},
				MigrationWrites: []MigrationCommit{{RequestUUID: firstRequest, Before: &open}},
			},
			want: []string{"I5/two-owners[Migrate,Update][Ready>Update/InPlace]"},
		},
		{
			name: "a migration write without a surge names only its source",
			view: TickView{
				Commits:         []RowCommit{commit(0, 1, &ready0, &opened0)},
				MigrationWrites: []MigrationCommit{{RequestUUID: firstRequest, After: &openNoSurge}},
			},
			want: []string{"I5/two-owners[Migrate,Update][Ready>Update/InPlace]"},
		},
		{
			name: "a teardown still reports two owners",
			view: TickView{Spec: TickSpec{Teardown: true}, Commits: []RowCommit{commit(0, 3, &draining, &retired)}, RetryCommits: []RetryBlockCommit{block(3)}},
			want: []string{"I5/two-owners[Delete,Update][Update/SurgeDrain>Delete/Drain]"},
		},
		{
			name: "a removed row drops its record while the record stays open",
			view: TickView{
				Commits:    []RowCommit{{Index: 0, Remove: true, Outcome: PreconditionOK, Batch: 1, Before: &source}},
				Migrations: []types.MigrationRecord{open},
			},
			want: []string{releasedMigrationClass + "[Migrate/CreateSurge>removed]"},
		},
		{
			name: "a row handed from Migrate to Update drops its record",
			view: TickView{Commits: []RowCommit{commit(0, 1, &source, &draining)}, Migrations: []types.MigrationRecord{open}},
			want: []string{releasedMigrationClass + "[Migrate/CreateSurge>Update/SurgeDrain]"},
		},
		{
			name: "a row without a request identifier drops the open record that names it",
			view: TickView{Commits: []RowCommit{commit(0, 1, &sourceWithoutRequest, &released)}, Migrations: []types.MigrationRecord{open}},
			want: []string{releasedMigrationClass + "[Migrate/CreateSurge>Ready]"},
		},
		{
			name: "a surge row without a request identifier drops the record that names it",
			view: TickView{Commits: []RowCommit{commit(1, 1, &surgeMigrate, &ready1)}, Migrations: []types.MigrationRecord{open}},
			want: []string{releasedMigrationClass + "[Migrate/SurgeTarget>Ready]"},
		},
		{
			name: "a dropped record that the same pass rewrote reports nothing",
			view: TickView{
				Commits:         []RowCommit{commit(0, 1, &source, &released)},
				Migrations:      []types.MigrationRecord{advanced},
				MigrationWrites: []MigrationCommit{{RequestUUID: firstRequest, Before: &open, After: &advanced}},
			},
		},
		{
			name: "a dropped request identifier that names no open record reports nothing",
			view: TickView{Commits: []RowCommit{commit(0, 1, &sourceWithOtherRequest, &released)}, Migrations: []types.MigrationRecord{open}},
		},
		{
			name: "a dropped request finds its record past an unrelated open record",
			view: TickView{Commits: []RowCommit{commit(0, 1, &source, &released)}, Migrations: []types.MigrationRecord{otherOpen, open}},
			want: []string{releasedMigrationClass + "[Migrate/CreateSurge>Ready]"},
		},
		{
			name: "a row that never carried Migrate drops nothing",
			view: TickView{Commits: []RowCommit{commit(0, 1, &draining, &released)}, Migrations: []types.MigrationRecord{open}},
		},
		{
			name: "two-owner findings come before dropped-record findings",
			view: TickView{
				Commits:      []RowCommit{commit(1, 1, &source1, &ready1), commit(0, 3, &draining, &retired)},
				RetryCommits: []RetryBlockCommit{block(3)},
				Migrations:   []types.MigrationRecord{open1},
			},
			want: []string{
				"I5/two-owners[Delete,Update][Update/SurgeDrain>Delete/Drain]",
				releasedMigrationClass + "[Migrate/CreateSurge>Ready]",
			},
		},
		{
			name: "a write that changes nothing adds no step to the path",
			view: TickView{
				Commits:         []RowCommit{commit(0, 1, &ready0, &opened0), commit(0, 1, &opened0, &refreshed0)},
				MigrationWrites: []MigrationCommit{{RequestUUID: firstRequest, After: &openNoSurge}},
			},
			want: []string{"I5/two-owners[Migrate,Update][Ready>Update/InPlace]"},
		},
		{
			name: "a write with no owner still takes its place in the finding order",
			view: TickView{
				Commits:      []RowCommit{commit(1, 1, &ready1, &ready1), commit(0, 3, &draining, &retired), commit(1, 3, &draining1, &retired1)},
				RetryCommits: []RetryBlockCommit{block(3)},
			},
			want: []string{
				"I5/two-owners[Delete,Update][Ready>Delete/Drain]",
				"I5/two-owners[Delete,Update][Update/SurgeDrain>Delete/Drain]",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expectClasses(t, CheckOwnership(tc.view), tc.want)
		})
	}
}

// TestCheckOwnershipDetails checks each released row against its own open migration.
func TestCheckOwnershipDetails(t *testing.T) {
	first, firstRecord := migrationReleaseForOwnership(4, "first", types.MigrationPhaseSurgePending)
	second, secondRecord := migrationReleaseForOwnership(2, "second", types.MigrationPhaseSurgeReady)
	rejected, rejectedRecord := migrationReleaseForOwnership(7, "rejected", types.MigrationPhaseAccepted)
	rejected.Remove, rejected.After, rejected.Outcome = true, nil, PreconditionRejected
	other := types.MigrationRecord{RequestUUID: "other", SourceInstance: 8, Phase: types.MigrationPhaseAccepted}
	view := TickView{
		Commits:         []RowCommit{first, rejected, second},
		Migrations:      []types.MigrationRecord{secondRecord, rejectedRecord, firstRecord, other},
		MigrationWrites: []MigrationCommit{{RequestUUID: other.RequestUUID, After: &other}},
	}

	const class = "I5/pin-dropped-record-open[Migrate/CreateSurge>Ready]"
	const detail = "index %d dropped its Migrate pin (Migrate/CreateSurge > Ready) while its migration record stays %s and no pass wrote it this tick"
	want := []Finding{
		{Invariant: InvariantSingleOwner, Index: 4, Class: class, Detail: fmt.Sprintf(detail, 4, "SurgePending")},
		{Invariant: InvariantSingleOwner, Index: 2, Class: class, Detail: fmt.Sprintf(detail, 2, "SurgeReady")},
	}
	if got := CheckOwnership(view); !reflect.DeepEqual(got, want) {
		t.Fatalf("findings %+v, want %+v", got, want)
	}
	view.Spec.Teardown = true
	if got := CheckOwnership(view); got != nil {
		t.Fatalf("deleting the owner returned %#v, want nil", got)
	}

	t.Run("the source leaves a migration that names its replacement", func(t *testing.T) {
		source, record := migrationReleaseForOwnership(0, "request-1", types.MigrationPhaseSurgePending)
		source.Batch = 1
		source.Before.Operation.ID = "migrate-0-1"
		replacement := int32(1)
		record.SurgeInstance = &replacement
		view := TickView{Commits: []RowCommit{source}, Migrations: []types.MigrationRecord{record}}
		want := Finding{
			Invariant: InvariantSingleOwner, Index: 0,
			Class: class, Detail: fmt.Sprintf(detail, 0, "SurgePending"),
		}
		if got := CheckOwnership(view); len(got) != 1 || got[0] != want {
			t.Fatalf("findings %+v, want %+v", got, want)
		}
	})
}

func migrationReleaseForOwnership(index int32, request string, phase types.MigrationPhase) (RowCommit, types.MigrationRecord) {
	ready := readyRow(index)
	moving := ready
	moving.Phase = types.InstancePhaseMigrating
	moving.Operation = &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: types.MigrateStepCreateSurge, RequestUUID: request}
	commit := RowCommit{Index: index, Outcome: PreconditionOK, Before: &moving, After: &ready}
	record := types.MigrationRecord{RequestUUID: request, Phase: phase, SourceInstance: index}
	return commit, record
}

// TestCheckOwnershipDetail locks the one-line detail of the two-owner
// finding word for word.
func TestCheckOwnershipDetail(t *testing.T) {
	draining := readyRow(0)
	draining.Phase = types.InstancePhaseUpdating
	draining.Operation = &types.InstanceOperation{ID: "update-0-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurgeDrain, TargetRevision: "rev-b"}
	retired := CloneRow(draining)
	retired.Phase = types.InstancePhaseDeleting
	retired.Operation = &types.InstanceOperation{ID: "delete-0-1", Type: types.InstanceOperationDelete, Step: "Drain"}
	view := TickView{
		Commits:      []RowCommit{{Index: 0, Outcome: PreconditionOK, Batch: 3, Before: &draining, After: &retired}},
		RetryCommits: []RetryBlockCommit{{TargetRevision: "rev-b", Disposition: RetryBlockPersisted, Batch: 3}},
	}
	want := Finding{
		Invariant: InvariantSingleOwner, Index: 0,
		Class:  "I5/two-owners[Delete,Update][Update/SurgeDrain>Delete/Drain]",
		Detail: "index 0 had its row or records written by operations Delete,Update in one tick (row: Update/SurgeDrain>Delete/Drain)",
	}
	if got := CheckOwnership(view); len(got) != 1 || got[0] != want {
		t.Fatalf("findings %+v, want %+v", got, want)
	}
}

// TestOwnershipReportsAllThreeOperations checks a replacement named by three operations in one pass.
func TestOwnershipReportsAllThreeOperations(t *testing.T) {
	index := int32(4)
	updating := readyRow(index)
	updating.Phase = types.InstancePhaseUpdating
	updating.Operation = &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepInPlace}
	deleting := readyRow(index)
	deleting.Phase = types.InstancePhaseDeleting
	deleting.Operation = &types.InstanceOperation{Type: types.InstanceOperationDelete, Step: types.DeleteStepDrain}

	before := types.MigrationRecord{RequestUUID: "first", SourceInstance: 1, Phase: types.MigrationPhaseAccepted}
	after := before
	after.Phase, after.SurgeInstance = types.MigrationPhaseSurgePending, &index
	view := TickView{
		Commits:         []RowCommit{{Index: index, Outcome: PreconditionOK, Batch: 2, Before: &updating, After: &deleting}},
		RetryCommits:    []RetryBlockCommit{{Batch: 1}, {Batch: 2}},
		MigrationWrites: []MigrationCommit{{RequestUUID: before.RequestUUID, Before: &before, After: &after}},
	}
	want := Finding{
		Invariant: InvariantSingleOwner, Index: index,
		Class:  "I5/two-owners[Delete,Migrate,Update][Update/InPlace>Delete/Drain]",
		Detail: "index 4 had its row or records written by operations Delete,Migrate,Update in one tick (row: Update/InPlace>Delete/Drain)",
	}
	if got := CheckOwnership(view); len(got) != 1 || got[0] != want {
		t.Fatalf("findings %+v, want %+v", got, want)
	}
}

// TestCheckLabelTruth holds I6 to its rule: a pod write that leaves label and
// template apart is a finding, one that moves them together is not, and a
// label naming no stored revision is not judged.
func TestCheckLabelTruth(t *testing.T) {
	revisions := map[string]RevisionTemplate{
		"rev-a": {Images: map[string]string{"main": "registry.example.com/runtime:v1"}, Annotations: map[string]string{"release": "one"}},
		"rev-b": {Images: map[string]string{"main": "registry.example.com/runtime:v2"}, Annotations: map[string]string{"release": "two"}},
	}
	written := func(hash, image, release string) *corev1.Pod {
		pod := servingPod("p-0")
		pod.Labels = map[string]string{query.LabelRevisionHash: hash, query.LabelInstanceIdx: "0"}
		pod.Annotations = map[string]string{"release": release}
		pod.Spec.Containers = []corev1.Container{{Name: "main", Image: image}}
		return pod
	}
	cases := []struct {
		name   string
		writes []PodWrite
		want   []string
	}{
		{name: "label and template move together", writes: []PodWrite{{Verb: "patch", Pod: written("rev-b", "registry.example.com/runtime:v2", "two")}}},
		{name: "template moved under the old label", writes: []PodWrite{{Verb: "patch", Pod: written("rev-a", "registry.example.com/runtime:v2", "one")}}, want: []string{"I6/label-template-apart[patch]"}},
		{name: "annotation moved under the old label", writes: []PodWrite{{Verb: "patch", Pod: written("rev-a", "registry.example.com/runtime:v1", "two")}}, want: []string{"I6/label-template-apart[patch]"}},
		{name: "label moved ahead of the template", writes: []PodWrite{{Verb: "patch", Pod: written("rev-b", "registry.example.com/runtime:v1", "one")}}, want: []string{"I6/label-template-apart[patch]"}},
		{name: "a label naming no stored revision", writes: []PodWrite{{Verb: "create", Pod: written("rev-z", "registry.example.com/runtime:v1", "one")}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expectClasses(t, CheckLabelTruth(TickView{PodWrites: tc.writes, Revisions: revisions}), tc.want)
		})
	}
}

// Appending a caller's next finding can reuse the space left by the ownership check.
func TestCheckOwnershipAppendsFindingsOneAtATime(t *testing.T) {
	var view TickView
	var individual []Finding
	for index, request := range []string{"first", "second", "third"} {
		ready := readyRow(int32(index))
		moving := ready
		moving.Phase = types.InstancePhaseMigrating
		moving.Operation = &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: types.MigrateStepCreateSurge, RequestUUID: request}
		view.Commits = append(view.Commits, RowCommit{Index: ready.Index, Outcome: PreconditionOK, Before: &moving, After: &ready})
		view.Migrations = append(view.Migrations, types.MigrationRecord{RequestUUID: request, SourceInstance: ready.Index, Phase: types.MigrationPhaseAccepted})
		individual = append(individual, Finding{Index: ready.Index})
	}
	got := CheckOwnership(view)
	if len(got) != len(individual) || cap(got) != cap(individual) {
		t.Fatalf("returned %d findings with capacity %d, want 3 findings with capacity %d", len(got), cap(got), cap(individual))
	}
}
