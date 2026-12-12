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

func TestCheckStatusTruthAcceptsTwoServingPods(t *testing.T) {
	row := readyRow(0)
	row.PodCount = 2
	view := TickView{
		Rows: []types.InstanceStatus{row},
		Pods: map[int32][]*corev1.Pod{row.Index: {servingPod("first"), servingPod("second")}},
	}
	if got := CheckStatusTruth(view); got != nil {
		t.Fatalf("two serving pods on a Ready row produced findings %+v", got)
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

func TestCheckSingleOwnerIgnoresUncommittedWrites(t *testing.T) {
	ready := phaseRow(types.InstancePhaseReady)
	updating := operationRow(types.InstancePhaseUpdating, "update-1", types.InstanceOperationUpdate, types.UpdateStepInPlace)
	cases := []struct{ name, outcome string }{
		{"batch rejected", PreconditionBatchRejected},
		{"no change", PreconditionNoChange},
		{"empty outcome", ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			commits := []RowCommit{
				{Index: ready.Index, Before: ready, Outcome: testCase.outcome},
				{Index: ready.Index, Before: ready, After: updating, Outcome: PreconditionOK},
			}
			if got := CheckSingleOwner(TickView{Commits: commits}); got != nil {
				t.Fatalf("one committed change produced findings %+v", got)
			}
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

func TestPodTemplateDisagreementAfterMatchingKey(t *testing.T) {
	actual := map[string]string{"alpha": "one", "tier": "silver"}
	specified := map[string]string{"alpha": "one", "tier": "gold"}
	cases := []struct {
		name     string
		metadata metav1.ObjectMeta
		template RevisionTemplate
		want     string
	}{
		{
			name:     "label",
			metadata: metav1.ObjectMeta{Labels: actual},
			template: RevisionTemplate{Labels: specified},
			want:     "carries label tier=silver where that revision's template has gold",
		},
		{
			name:     "annotation",
			metadata: metav1.ObjectMeta{Annotations: actual},
			template: RevisionTemplate{Annotations: specified},
			want:     "carries annotation tier=silver where that revision's template has gold",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			pod := &corev1.Pod{ObjectMeta: testCase.metadata}
			if got := PodTemplateDisagreement(pod, testCase.template); got != testCase.want {
				t.Fatalf("disagreement %q, want %q", got, testCase.want)
			}
		})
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

func TestPodTemplateDisagreementRules(t *testing.T) {
	pod := func(labels, annotations map[string]string, containers ...corev1.Container) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "p-0", Labels: labels, Annotations: annotations},
			Spec:       corev1.PodSpec{Containers: containers},
		}
	}
	container := func(name, image string) corev1.Container { return corev1.Container{Name: name, Image: image} }
	worker := map[string]string{query.LabelRunner: RunnerWorker}
	leader := map[string]string{query.LabelRunner: RunnerLeader}
	cases := []struct {
		name     string
		pod      *corev1.Pod
		template RevisionTemplate
		want     string
	}{
		{name: "empty pod metadata and empty template agree", pod: pod(nil, nil)},
		{name: "matching pairing label and every other group agree", pod: pod(map[string]string{query.LabelPairingProtocol: "pair-v1", "tier": "gold"}, map[string]string{"release": "one"}, container("main", "image:v1")), template: RevisionTemplate{PairingProtocol: "pair-v1", Images: map[string]string{"main": "image:v1"}, Labels: map[string]string{"tier": "gold"}, Annotations: map[string]string{"release": "one"}}},
		{name: "pairing value differs", pod: pod(map[string]string{query.LabelPairingProtocol: "pair-v2"}, nil), template: RevisionTemplate{PairingProtocol: "pair-v1"}, want: `carries pairing label "pair-v2" (present=true) where its revision specifies "pair-v1"`},
		{name: "pairing label is absent where the revision specifies one", pod: pod(nil, nil), template: RevisionTemplate{PairingProtocol: "pair-v1"}, want: `carries pairing label "" (present=false) where its revision specifies "pair-v1"`},
		{name: "pairing label is present with an empty value where the revision specifies one", pod: pod(map[string]string{query.LabelPairingProtocol: ""}, nil), template: RevisionTemplate{PairingProtocol: "pair-v1"}, want: `carries pairing label "" (present=true) where its revision specifies "pair-v1"`},
		{name: "pairing label is present where the revision specifies none", pod: pod(map[string]string{query.LabelPairingProtocol: "pair-v1"}, nil), want: `carries pairing label "pair-v1" (present=true) where its revision specifies ""`},
		{name: "pairing label is present and empty where the revision specifies none", pod: pod(map[string]string{query.LabelPairingProtocol: ""}, nil), want: `carries pairing label "" (present=true) where its revision specifies ""`},
		{name: "pairing difference is reported before image label and annotation differences", pod: pod(map[string]string{query.LabelPairingProtocol: "pair-v2", "tier": "silver"}, map[string]string{"release": "two"}, container("main", "image:v2")), template: RevisionTemplate{PairingProtocol: "pair-v1", Images: map[string]string{"main": "image:v1"}, Labels: map[string]string{"tier": "gold"}, Annotations: map[string]string{"release": "one"}}, want: `carries pairing label "pair-v2" (present=true) where its revision specifies "pair-v1"`},
		{name: "container image differs", pod: pod(nil, nil, container("main", "image:v2")), template: RevisionTemplate{Images: map[string]string{"main": "image:v1"}}, want: "runs container main at image:v2 where that revision's template has image:v1"},
		{name: "template container is missing from the pod", pod: pod(nil, nil, container("sidecar", "image:v1")), template: RevisionTemplate{Images: map[string]string{"main": "image:v1"}}, want: "runs container main at nil where that revision's template has image:v1"},
		{name: "container image is empty", pod: pod(nil, nil, container("main", "")), template: RevisionTemplate{Images: map[string]string{"main": "image:v1"}}, want: "runs container main at nil where that revision's template has image:v1"},
		{name: "extra container is ignored", pod: pod(nil, nil, container("main", "image:v1"), container("extra", "image:v9")), template: RevisionTemplate{Images: map[string]string{"main": "image:v1"}}},
		{name: "first container name in sorted order is reported", pod: pod(nil, nil, container("zulu", "image:v9"), container("alpha", "image:v8")), template: RevisionTemplate{Images: map[string]string{"zulu": "image:v2", "alpha": "image:v1"}}, want: "runs container alpha at image:v8 where that revision's template has image:v1"},
		{name: "matching first container lets a later difference show", pod: pod(nil, nil, container("alpha", "image:v1"), container("zulu", "image:v9")), template: RevisionTemplate{Images: map[string]string{"alpha": "image:v1", "zulu": "image:v2"}}, want: "runs container zulu at image:v9 where that revision's template has image:v2"},
		{name: "last container with a repeated name decides", pod: pod(nil, nil, container("main", "image:v9"), container("main", "image:v1")), template: RevisionTemplate{Images: map[string]string{"main": "image:v1"}}},
		{name: "last repeated container can introduce the difference", pod: pod(nil, nil, container("main", "image:v1"), container("main", "image:v9")), template: RevisionTemplate{Images: map[string]string{"main": "image:v1"}}, want: "runs container main at image:v9 where that revision's template has image:v1"},
		{name: "empty template image agrees with a missing container", pod: pod(nil, nil), template: RevisionTemplate{Images: map[string]string{"main": ""}}},
		{name: "empty template image differs from a running image", pod: pod(nil, nil, container("main", "image:v1")), template: RevisionTemplate{Images: map[string]string{"main": ""}}, want: "runs container main at image:v1 where that revision's template has "},
		{name: "worker uses worker images and ignores leader images", pod: pod(worker, nil, container("main", "worker:v1")), template: RevisionTemplate{Images: map[string]string{"main": "leader:v1"}, WorkerImages: map[string]string{"main": "worker:v1"}}},
		{name: "worker difference is read from worker images", pod: pod(worker, nil, container("main", "leader:v1")), template: RevisionTemplate{Images: map[string]string{"main": "leader:v1"}, WorkerImages: map[string]string{"main": "worker:v1"}}, want: "runs container main at leader:v1 where that revision's template has worker:v1"},
		{name: "worker with no worker image set uses leader images", pod: pod(worker, nil, container("main", "image:v2")), template: RevisionTemplate{Images: map[string]string{"main": "image:v1"}}, want: "runs container main at image:v2 where that revision's template has image:v1"},
		{name: "worker with an empty worker image set checks no image", pod: pod(worker, nil, container("main", "image:v2")), template: RevisionTemplate{Images: map[string]string{"main": "image:v1"}, WorkerImages: map[string]string{}}},
		{name: "leader uses leader images when worker images exist", pod: pod(leader, nil, container("main", "worker:v1")), template: RevisionTemplate{Images: map[string]string{"main": "leader:v1"}, WorkerImages: map[string]string{"main": "worker:v1"}}, want: "runs container main at worker:v1 where that revision's template has leader:v1"},
		{name: "pod with no runner label uses leader images", pod: pod(nil, nil, container("main", "worker:v1")), template: RevisionTemplate{Images: map[string]string{"main": "leader:v1"}, WorkerImages: map[string]string{"main": "worker:v1"}}, want: "runs container main at worker:v1 where that revision's template has leader:v1"},
		{name: "image difference is reported before label and annotation differences", pod: pod(map[string]string{"tier": "silver"}, map[string]string{"release": "two"}, container("main", "image:v2")), template: RevisionTemplate{Images: map[string]string{"main": "image:v1"}, Labels: map[string]string{"tier": "gold"}, Annotations: map[string]string{"release": "one"}}, want: "runs container main at image:v2 where that revision's template has image:v1"},
		{name: "label differs", pod: pod(map[string]string{"tier": "silver"}, nil), template: RevisionTemplate{Labels: map[string]string{"tier": "gold"}}, want: "carries label tier=silver where that revision's template has gold"},
		{name: "template label is missing from the pod", pod: pod(nil, nil), template: RevisionTemplate{Labels: map[string]string{"tier": "gold"}}, want: "carries label tier=nil where that revision's template has gold"},
		{name: "label value is empty", pod: pod(map[string]string{"tier": ""}, nil), template: RevisionTemplate{Labels: map[string]string{"tier": "gold"}}, want: "carries label tier=nil where that revision's template has gold"},
		{name: "extra pod label is ignored", pod: pod(map[string]string{"tier": "gold", "extra": "x"}, nil), template: RevisionTemplate{Labels: map[string]string{"tier": "gold"}}},
		{name: "workload label in the template is ignored", pod: pod(map[string]string{query.LabelRevisionHash: "rev-b"}, nil), template: RevisionTemplate{Labels: map[string]string{query.LabelRevisionHash: "rev-a"}}},
		{name: "first label key in sorted order is reported", pod: pod(map[string]string{"alpha": "wrong-a", "zulu": "wrong-z"}, nil), template: RevisionTemplate{Labels: map[string]string{"zulu": "z", "alpha": "a"}}, want: "carries label alpha=wrong-a where that revision's template has a"},
		{name: "ignored first label lets a later difference show", pod: pod(map[string]string{query.LabelManagedBy: "other", "tier": "silver"}, nil), template: RevisionTemplate{Labels: map[string]string{query.LabelManagedBy: "expected", "tier": "gold"}}, want: "carries label tier=silver where that revision's template has gold"},
		{name: "empty template label agrees with a missing label", pod: pod(nil, nil), template: RevisionTemplate{Labels: map[string]string{"tier": ""}}},
		{name: "label difference is reported before an annotation difference", pod: pod(map[string]string{"tier": "silver"}, map[string]string{"release": "two"}), template: RevisionTemplate{Labels: map[string]string{"tier": "gold"}, Annotations: map[string]string{"release": "one"}}, want: "carries label tier=silver where that revision's template has gold"},
		{name: "annotation differs", pod: pod(nil, map[string]string{"release": "two"}), template: RevisionTemplate{Annotations: map[string]string{"release": "one"}}, want: "carries annotation release=two where that revision's template has one"},
		{name: "template annotation is missing from the pod", pod: pod(nil, nil), template: RevisionTemplate{Annotations: map[string]string{"release": "one"}}, want: "carries annotation release=nil where that revision's template has one"},
		{name: "annotation value is empty", pod: pod(nil, map[string]string{"release": ""}), template: RevisionTemplate{Annotations: map[string]string{"release": "one"}}, want: "carries annotation release=nil where that revision's template has one"},
		{name: "extra pod annotation is ignored", pod: pod(nil, map[string]string{"release": "one", "extra": "x"}), template: RevisionTemplate{Annotations: map[string]string{"release": "one"}}},
		{name: "workload annotation in the template is ignored", pod: pod(nil, map[string]string{query.AnnotationGangPlacementKey: "zone-b"}), template: RevisionTemplate{Annotations: map[string]string{query.AnnotationGangPlacementKey: "zone-a"}}},
		{name: "first annotation key in sorted order is reported", pod: pod(nil, map[string]string{"alpha": "wrong-a", "zulu": "wrong-z"}), template: RevisionTemplate{Annotations: map[string]string{"zulu": "z", "alpha": "a"}}, want: "carries annotation alpha=wrong-a where that revision's template has a"},
		{name: "ignored first annotation lets a later difference show", pod: pod(nil, map[string]string{query.AnnotationGangPlacementKey: "zone-b", "release": "two"}), template: RevisionTemplate{Annotations: map[string]string{query.AnnotationGangPlacementKey: "zone-a", "release": "one"}}, want: "carries annotation release=two where that revision's template has one"},
		{name: "empty template annotation agrees with a missing annotation", pod: pod(nil, nil), template: RevisionTemplate{Annotations: map[string]string{"release": ""}}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := PodTemplateDisagreement(testCase.pod, testCase.template); got != testCase.want {
				t.Fatalf("disagreement %q, want %q", got, testCase.want)
			}
		})
	}
	t.Run("init container image is ignored", func(t *testing.T) {
		podWithInit := pod(nil, nil, container("main", "image:v1"))
		podWithInit.Spec.InitContainers = []corev1.Container{container("main", "image:v9")}
		if got := PodTemplateDisagreement(podWithInit, RevisionTemplate{Images: map[string]string{"main": "image:v1"}}); got != "" {
			t.Fatalf("disagreement %q, want empty", got)
		}
	})
}

func TestCheckStatusTruthExactFindings(t *testing.T) {
	podAt := func(name string, containersReady, podReady, serving corev1.ConditionStatus, phase corev1.PodPhase) *corev1.Pod {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.PodStatus{Phase: phase}}
		if containersReady != "" {
			setPodCondition(pod, corev1.ContainersReady, containersReady, traceStart)
		}
		if podReady != "" {
			setPodCondition(pod, corev1.PodReady, podReady, traceStart)
		}
		if serving != "" {
			setPodCondition(pod, query.ServingConditionType, serving, traceStart)
		}
		return pod
	}
	yes, no := corev1.ConditionTrue, corev1.ConditionFalse
	serves := func(name string) *corev1.Pod { return podAt(name, yes, yes, yes, corev1.PodRunning) }
	plain := func(name string) *corev1.Pod { return podAt(name, "", "", "", corev1.PodRunning) }
	row := func(index int32, phase types.InstancePhase, podCount int32) types.InstanceStatus {
		return types.InstanceStatus{Index: index, Phase: phase, RunningRevision: "rev-a", PodCount: podCount}
	}
	failed := func(index int32, podCount int32, lastFailure *types.InstanceTermination, operation *types.InstanceOperation) types.InstanceStatus {
		failedRow := row(index, types.InstancePhaseFailed, podCount)
		failedRow.LastFailure, failedRow.Operation = lastFailure, operation
		return failedRow
	}
	finding := func(index int32, class, detail string) Finding {
		return Finding{Invariant: InvariantStatusTruth, Index: index, Class: class, Detail: detail}
	}
	ready := types.InstancePhaseReady
	cases := []struct {
		name string
		view TickView
		want []Finding
	}{
		{name: "no rows", view: TickView{Pods: map[int32][]*corev1.Pod{0: {serves("p-0")}}}},
		{name: "Ready row with a serving pod and the right count", view: TickView{Rows: []types.InstanceStatus{row(3, ready, 1)}, Pods: map[int32][]*corev1.Pod{3: {serves("p-3")}}}},
		{name: "Ready row with no pods reports phase then count", view: TickView{Rows: []types.InstanceStatus{row(3, ready, 1)}}, want: []Finding{finding(3, "I4/ready-row-dark[no-pods]", "index 3 is Ready with 0 pod(s) and none Ready and serving"), finding(3, "I4/podcount-differs[Ready]", "index 3 publishes podCount=1 but the apiserver lists 0 pod(s)")}},
		{name: "Ready row with an empty pod list and the right count", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 0)}, Pods: map[int32][]*corev1.Pod{0: {}}}, want: []Finding{finding(0, "I4/ready-row-dark[no-pods]", "index 0 is Ready with 0 pod(s) and none Ready and serving")}},
		{name: "Ready row whose pod has no readiness conditions", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 1)}, Pods: map[int32][]*corev1.Pod{0: {plain("p-0")}}}, want: []Finding{finding(0, "I4/ready-row-dark[pods-not-serving]", "index 0 is Ready with 1 pod(s) and none Ready and serving")}},
		{name: "Ready row whose serving gate is false", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 1)}, Pods: map[int32][]*corev1.Pod{0: {podAt("p-0", yes, yes, no, corev1.PodRunning)}}}, want: []Finding{finding(0, "I4/ready-row-dark[pods-not-serving]", "index 0 is Ready with 1 pod(s) and none Ready and serving")}},
		{name: "Ready row whose serving gate is missing", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 1)}, Pods: map[int32][]*corev1.Pod{0: {podAt("p-0", yes, yes, "", corev1.PodRunning)}}}, want: []Finding{finding(0, "I4/ready-row-dark[pods-not-serving]", "index 0 is Ready with 1 pod(s) and none Ready and serving")}},
		{name: "Ready row waiting for PodReady to follow containers and gate", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 1)}, Pods: map[int32][]*corev1.Pod{0: {podAt("p-0", yes, no, yes, corev1.PodRunning)}}}, want: []Finding{finding(0, "I4/ready-row-dark[pod-ready-pending]", "index 0 is Ready with 1 pod(s) and none Ready and serving")}},
		{name: "Ready row with serving gate but containers not ready", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 1)}, Pods: map[int32][]*corev1.Pod{0: {podAt("p-0", no, no, yes, corev1.PodRunning)}}}, want: []Finding{finding(0, "I4/ready-row-dark[pods-not-serving]", "index 0 is Ready with 1 pod(s) and none Ready and serving")}},
		{name: "one pending pod among plain pods names the reason", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 2)}, Pods: map[int32][]*corev1.Pod{0: {plain("p-0"), podAt("p-0-b", yes, no, yes, corev1.PodRunning)}}}, want: []Finding{finding(0, "I4/ready-row-dark[pod-ready-pending]", "index 0 is Ready with 2 pod(s) and none Ready and serving")}},
		{name: "failed terminal pod does not serve for a Ready row", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 1)}, Pods: map[int32][]*corev1.Pod{0: {podAt("p-0", yes, yes, yes, corev1.PodFailed)}}}, want: []Finding{finding(0, "I4/ready-row-dark[pod-ready-pending]", "index 0 is Ready with 1 pod(s) and none Ready and serving")}},
		{name: "succeeded terminal pod does not serve for a Ready row", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 1)}, Pods: map[int32][]*corev1.Pod{0: {podAt("p-0", yes, yes, yes, corev1.PodSucceeded)}}}, want: []Finding{finding(0, "I4/ready-row-dark[pod-ready-pending]", "index 0 is Ready with 1 pod(s) and none Ready and serving")}},
		{name: "one serving pod among plain pods satisfies a Ready row", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 2)}, Pods: map[int32][]*corev1.Pod{0: {plain("p-0"), serves("p-0-b")}}}},
		{name: "Failed row with no serving pod", view: TickView{Rows: []types.InstanceStatus{failed(0, 1, nil, nil)}, Pods: map[int32][]*corev1.Pod{0: {plain("p-0")}}}},
		{name: "Failed row with a serving pod and no failure record", view: TickView{Rows: []types.InstanceStatus{failed(2, 1, nil, nil)}, Pods: map[int32][]*corev1.Pod{2: {serves("p-2")}}}, want: []Finding{finding(2, "I4/failed-row-serving[no-operation]", `index 2 is Failed while p-2 serve(s); lastFailure names ""`)}},
		{name: "Failed row with a serving pod and an empty failure name", view: TickView{Rows: []types.InstanceStatus{failed(0, 1, &types.InstanceTermination{Reason: "Error"}, nil)}, Pods: map[int32][]*corev1.Pod{0: {serves("p-0")}}}, want: []Finding{finding(0, "I4/failed-row-serving[no-operation]", `index 0 is Failed while p-0 serve(s); lastFailure names ""`)}},
		{name: "Failed row whose failure names the serving pod", view: TickView{Rows: []types.InstanceStatus{failed(0, 1, &types.InstanceTermination{PodName: "p-0"}, nil)}, Pods: map[int32][]*corev1.Pod{0: {serves("p-0")}}}, want: []Finding{finding(0, "I4/failed-row-serving[no-operation]", `index 0 is Failed while p-0 serve(s); lastFailure names "p-0"`)}},
		{name: "Failed row whose failure names another pod", view: TickView{Rows: []types.InstanceStatus{failed(0, 1, &types.InstanceTermination{PodName: "p-0-other"}, nil)}, Pods: map[int32][]*corev1.Pod{0: {serves("p-0")}}}},
		{name: "Failed row lists serving pods in listed order", view: TickView{Rows: []types.InstanceStatus{failed(0, 3, nil, nil)}, Pods: map[int32][]*corev1.Pod{0: {serves("p-b"), plain("p-x"), serves("p-a")}}}, want: []Finding{finding(0, "I4/failed-row-serving[no-operation]", `index 0 is Failed while p-b,p-a serve(s); lastFailure names ""`)}},
		{name: "failure naming any one serving pod still reports", view: TickView{Rows: []types.InstanceStatus{failed(0, 2, &types.InstanceTermination{PodName: "p-a"}, nil)}, Pods: map[int32][]*corev1.Pod{0: {serves("p-b"), serves("p-a")}}}, want: []Finding{finding(0, "I4/failed-row-serving[no-operation]", `index 0 is Failed while p-b,p-a serve(s); lastFailure names "p-a"`)}},
		{name: "failure naming a pod outside two serving pods reports nothing", view: TickView{Rows: []types.InstanceStatus{failed(0, 2, &types.InstanceTermination{PodName: "p-other"}, nil)}, Pods: map[int32][]*corev1.Pod{0: {serves("p-b"), serves("p-a")}}}},
		{name: "Failed row class names its operation type and step", view: TickView{Rows: []types.InstanceStatus{failed(0, 1, nil, &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain})}, Pods: map[int32][]*corev1.Pod{0: {serves("p-0")}}}, want: []Finding{finding(0, "I4/failed-row-serving[Update/Drain]", `index 0 is Failed while p-0 serve(s); lastFailure names ""`)}},
		{name: "Failed row class keeps an empty operation type and step", view: TickView{Rows: []types.InstanceStatus{failed(0, 1, nil, &types.InstanceOperation{})}, Pods: map[int32][]*corev1.Pod{0: {serves("p-0")}}}, want: []Finding{finding(0, "I4/failed-row-serving[/]", `index 0 is Failed while p-0 serve(s); lastFailure names ""`)}},
		{name: "terminal serving conditions do not report for a Failed row", view: TickView{Rows: []types.InstanceStatus{failed(0, 1, nil, nil)}, Pods: map[int32][]*corev1.Pod{0: {podAt("p-0", yes, yes, yes, corev1.PodFailed)}}}},
		{name: "updating row with a serving pod has no phase finding", view: TickView{Rows: []types.InstanceStatus{row(0, types.InstancePhaseUpdating, 1)}, Pods: map[int32][]*corev1.Pod{0: {serves("p-0")}}}},
		{name: "updating row with no serving pod has no phase finding", view: TickView{Rows: []types.InstanceStatus{row(0, types.InstancePhaseUpdating, 1)}, Pods: map[int32][]*corev1.Pod{0: {plain("p-0")}}}},
		{name: "empty phase row has no phase finding", view: TickView{Rows: []types.InstanceStatus{row(0, types.InstancePhaseEmpty, 0)}}},
		{name: "published count above the listed pods", view: TickView{Rows: []types.InstanceStatus{row(4, types.InstancePhaseUpdating, 3)}, Pods: map[int32][]*corev1.Pod{4: {plain("p-4")}}}, want: []Finding{finding(4, "I4/podcount-differs[Unknown]", "index 4 publishes podCount=3 but the apiserver lists 1 pod(s)")}},
		{name: "published count below the listed pods", view: TickView{Rows: []types.InstanceStatus{row(4, ready, 1)}, Pods: map[int32][]*corev1.Pod{4: {serves("p-4"), plain("p-4-b")}}}, want: []Finding{finding(4, "I4/podcount-differs[Ready]", "index 4 publishes podCount=1 but the apiserver lists 2 pod(s)")}},
		{name: "negative published count differs from no pods", view: TickView{Rows: []types.InstanceStatus{row(4, types.InstancePhasePending, -1)}}, want: []Finding{finding(4, "I4/podcount-differs[Pending]", "index 4 publishes podCount=-1 but the apiserver lists 0 pod(s)")}},
		{name: "count class names an operation state", view: TickView{Rows: []types.InstanceStatus{{Index: 1, Phase: types.InstancePhaseUpdating, PodCount: 0, Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain}}}, Pods: map[int32][]*corev1.Pod{1: {plain("p-1")}}}, want: []Finding{finding(1, "I4/podcount-differs[Update/Drain]", "index 1 publishes podCount=0 but the apiserver lists 1 pod(s)")}},
		{name: "pods of another index are ignored", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 0)}, Pods: map[int32][]*corev1.Pod{1: {serves("p-1")}}}, want: []Finding{finding(0, "I4/ready-row-dark[no-pods]", "index 0 is Ready with 0 pod(s) and none Ready and serving")}},
		{name: "rows are reported in row order with phase before count for each", view: TickView{Rows: []types.InstanceStatus{failed(2, 0, nil, nil), row(1, ready, 2)}, Pods: map[int32][]*corev1.Pod{2: {serves("p-2")}, 1: {plain("p-1")}}}, want: []Finding{finding(2, "I4/failed-row-serving[no-operation]", `index 2 is Failed while p-2 serve(s); lastFailure names ""`), finding(2, "I4/podcount-differs[Failed]", "index 2 publishes podCount=0 but the apiserver lists 1 pod(s)"), finding(1, "I4/ready-row-dark[pods-not-serving]", "index 1 is Ready with 1 pod(s) and none Ready and serving"), finding(1, "I4/podcount-differs[Ready]", "index 1 publishes podCount=2 but the apiserver lists 1 pod(s)")}},
		{name: "two rows with one index are each checked", view: TickView{Rows: []types.InstanceStatus{row(0, ready, 1), failed(0, 1, nil, nil)}, Pods: map[int32][]*corev1.Pod{0: {serves("p-0")}}}, want: []Finding{finding(0, "I4/failed-row-serving[no-operation]", `index 0 is Failed while p-0 serve(s); lastFailure names ""`)}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := CheckStatusTruth(testCase.view); !reflect.DeepEqual(got, testCase.want) {
				t.Fatalf("findings %+v, want %+v", got, testCase.want)
			}
		})
	}
}

func TestCheckSingleOwnerExactFindings(t *testing.T) {
	ready, pending := phaseRow(types.InstancePhaseReady), phaseRow(types.InstancePhasePending)
	failed, unknown := phaseRow(types.InstancePhaseFailed), phaseRow(types.InstancePhaseUpdating)
	updateInPlace := operationRow(types.InstancePhaseUpdating, "update-1", types.InstanceOperationUpdate, types.UpdateStepInPlace)
	updateInPlaceOtherIdentifier := operationRow(types.InstancePhaseUpdating, "update-2", types.InstanceOperationUpdate, types.UpdateStepInPlace)
	updateDrain := operationRow(types.InstancePhaseUpdating, "update-1", types.InstanceOperationUpdate, types.UpdateStepDrain)
	updateDrainOtherIdentifier := operationRow(types.InstancePhaseUpdating, "update-2", types.InstanceOperationUpdate, types.UpdateStepDrain)
	restart, create := operationRow(types.InstancePhaseRestarting, "restart-1", types.InstanceOperationRestart, "Drain"), operationRow(types.InstancePhaseCreating, "create-1", types.InstanceOperationCreate, "CreatePods")
	readyWithUpdate := operationRow(types.InstancePhaseReady, "update-1", types.InstanceOperationUpdate, types.UpdateStepInPlace)
	failedWithUpdate := operationRow(types.InstancePhaseFailed, "update-1", types.InstanceOperationUpdate, types.UpdateStepInPlace)
	emptyType := operationRow(types.InstancePhaseUpdating, "other-1", "", "Step")
	refreshed := CloneRow(*updateInPlace)
	refreshed.Operation.LastProgressAt, refreshed.PodCount = metav1.NewTime(traceStart.Add(time.Second)), 7
	commit := func(index int32, before, after *types.InstanceStatus) RowCommit {
		return RowCommit{Index: index, Outcome: PreconditionOK, Before: before, After: after}
	}
	outcome := func(index int32, value string, before, after *types.InstanceStatus) RowCommit {
		write := commit(index, before, after)
		write.Outcome = value
		return write
	}
	removed := func(index int32, before, after *types.InstanceStatus) RowCommit {
		write := commit(index, before, after)
		write.Remove = true
		return write
	}
	finding := func(index int32, class, detail string) Finding {
		return Finding{Invariant: InvariantSingleOwner, Index: index, Class: class, Detail: detail}
	}
	twoUpdates := func(index int32) []RowCommit {
		return []RowCommit{commit(index, ready, updateInPlace), commit(index, updateInPlace, updateDrain)}
	}
	batched := twoUpdates(0)
	batched[0].Batch, batched[1].Batch = 4, 9
	cases := []struct {
		name    string
		commits []RowCommit
		want    []Finding
	}{
		{name: "no commits"},
		{name: "one identity change", commits: []RowCommit{commit(0, ready, updateInPlace)}},
		{name: "writes that did not commit are ignored", commits: []RowCommit{outcome(0, PreconditionRejected, ready, updateInPlace), outcome(0, PreconditionBatchRejected, updateInPlace, updateDrain), outcome(0, PreconditionNoChange, updateDrain, restart), outcome(0, "", restart, create)}},
		{name: "repeated writes with the same phase and operation identity", commits: []RowCommit{commit(0, updateInPlace, &refreshed), commit(0, &refreshed, updateInPlace), commit(0, ready, ready)}},
		{name: "two changes under one operation type", commits: twoUpdates(0), want: []Finding{finding(0, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain")}},
		{name: "three changes count and list every step", commits: []RowCommit{commit(0, pending, ready), commit(0, ready, updateInPlace), commit(0, updateInPlace, updateDrain)}, want: []Finding{finding(0, "I5/identity-writes[Pending>Ready>Update/InPlace>Update/Drain]", "index 0 took 3 committed writes changing its phase or operation in one tick: Pending > Ready > Update/InPlace > Update/Drain")}},
		{name: "two operation types follow the identity finding", commits: []RowCommit{commit(0, updateInPlace, ready), commit(0, ready, restart)}, want: []Finding{finding(0, "I5/identity-writes[Update/InPlace>Ready>Restart/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Update/InPlace > Ready > Restart/Drain"), finding(0, "I5/two-operation-types[Restart,Update]", "index 0 was written under operation types Restart,Update in one tick")}},
		{name: "three operation types are sorted", commits: []RowCommit{commit(0, ready, updateInPlace), commit(0, updateInPlace, restart), commit(0, restart, create)}, want: []Finding{finding(0, "I5/identity-writes[Ready>Update/InPlace>Restart/Drain>Create/CreatePods]", "index 0 took 3 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Restart/Drain > Create/CreatePods"), finding(0, "I5/two-operation-types[Create,Restart,Update]", "index 0 was written under operation types Create,Restart,Update in one tick")}},
		{name: "phase changes with no operation belong to no type", commits: []RowCommit{commit(0, pending, ready), commit(0, ready, failed)}, want: []Finding{finding(0, "I5/identity-writes[Pending>Ready>Failed]", "index 0 took 2 committed writes changing its phase or operation in one tick: Pending > Ready > Failed")}},
		{name: "the operation left on the row names the write before the cleared one", commits: []RowCommit{commit(0, updateInPlace, restart), commit(0, restart, ready)}, want: []Finding{finding(0, "I5/identity-writes[Update/InPlace>Restart/Drain>Ready]", "index 0 took 2 committed writes changing its phase or operation in one tick: Update/InPlace > Restart/Drain > Ready")}},
		{name: "an operation identifier change counts", commits: []RowCommit{commit(0, updateInPlace, updateInPlaceOtherIdentifier), commit(0, updateInPlaceOtherIdentifier, updateDrainOtherIdentifier)}, want: []Finding{finding(0, "I5/identity-writes[Update/InPlace>Update/InPlace>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Update/InPlace > Update/InPlace > Update/Drain")}},
		{name: "an operation type change counts with the same identifier and step", commits: []RowCommit{commit(0, updateDrain, operationRow(types.InstancePhaseUpdating, "update-1", types.InstanceOperationRestart, "Drain")), commit(0, restart, ready)}, want: []Finding{finding(0, "I5/identity-writes[Update/Drain>Restart/Drain>Ready]", "index 0 took 2 committed writes changing its phase or operation in one tick: Update/Drain > Restart/Drain > Ready")}},
		{name: "an operation appearing at the same phase counts", commits: []RowCommit{commit(0, ready, readyWithUpdate), commit(0, readyWithUpdate, updateDrain)}, want: []Finding{finding(0, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain")}},
		{name: "an operation clearing at the same phase counts", commits: []RowCommit{commit(0, readyWithUpdate, ready), commit(0, ready, pending)}, want: []Finding{finding(0, "I5/identity-writes[Update/InPlace>Ready>Pending]", "index 0 took 2 committed writes changing its phase or operation in one tick: Update/InPlace > Ready > Pending")}},
		{name: "a phase change with the same operation counts", commits: []RowCommit{commit(0, updateInPlace, failedWithUpdate), commit(0, failedWithUpdate, ready)}, want: []Finding{finding(0, "I5/identity-writes[Update/InPlace>Failed>Ready]", "index 0 took 2 committed writes changing its phase or operation in one tick: Update/InPlace > Failed > Ready")}},
		{name: "a row appearing counts and starts at Empty", commits: []RowCommit{commit(0, nil, create), commit(0, create, ready)}, want: []Finding{finding(0, "I5/identity-writes[Empty>Create/CreatePods>Ready]", "index 0 took 2 committed writes changing its phase or operation in one tick: Empty > Create/CreatePods > Ready")}},
		{name: "a row leaving counts and reads removed", commits: []RowCommit{commit(0, updateInPlace, nil), commit(0, nil, ready)}, want: []Finding{finding(0, "I5/identity-writes[Update/InPlace>removed>Ready]", "index 0 took 2 committed writes changing its phase or operation in one tick: Update/InPlace > removed > Ready")}},
		{name: "no row on either side is not a change but starts the path", commits: []RowCommit{commit(0, nil, nil), commit(0, ready, updateInPlace), commit(0, updateInPlace, updateDrain)}, want: []Finding{finding(0, "I5/identity-writes[Empty>Update/InPlace>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Empty > Update/InPlace > Update/Drain")}},
		{name: "a first write with no identity change starts the path", commits: []RowCommit{commit(0, pending, pending), commit(0, ready, updateInPlace), commit(0, updateInPlace, updateDrain)}, want: []Finding{finding(0, "I5/identity-writes[Pending>Update/InPlace>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Pending > Update/InPlace > Update/Drain")}},
		{name: "a rejected first write does not start the path", commits: []RowCommit{outcome(0, PreconditionRejected, pending, ready), commit(0, ready, updateInPlace), commit(0, updateInPlace, updateDrain)}, want: []Finding{finding(0, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain")}},
		{name: "a removal with a row after it reads removed", commits: []RowCommit{removed(0, ready, updateInPlace), commit(0, updateInPlace, updateDrain)}, want: []Finding{finding(0, "I5/identity-writes[Ready>removed>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Ready > removed > Update/Drain")}},
		{name: "a removal with no identity change adds no step", commits: []RowCommit{removed(0, ready, ready), commit(0, ready, updateInPlace), commit(0, updateInPlace, updateDrain)}, want: []Finding{finding(0, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain")}},
		{name: "an empty operation type is not a type", commits: []RowCommit{commit(0, ready, emptyType), commit(0, emptyType, updateInPlace)}, want: []Finding{finding(0, "I5/identity-writes[Ready>Unknown>Update/InPlace]", "index 0 took 2 committed writes changing its phase or operation in one tick: Ready > Unknown > Update/InPlace")}},
		{name: "an unknown row state is named Unknown", commits: []RowCommit{commit(0, unknown, pending), commit(0, pending, ready)}, want: []Finding{finding(0, "I5/identity-writes[Unknown>Pending>Ready]", "index 0 took 2 committed writes changing its phase or operation in one tick: Unknown > Pending > Ready")}},
		{name: "the commit index decides not the row index", commits: twoUpdates(4), want: []Finding{finding(4, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 4 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain")}},
		{name: "indexes keep first committed order and findings stay grouped", commits: []RowCommit{commit(2, updateInPlace, ready), commit(1, ready, updateInPlace), commit(2, ready, restart), commit(1, updateInPlace, updateDrain)}, want: []Finding{finding(2, "I5/identity-writes[Update/InPlace>Ready>Restart/Drain]", "index 2 took 2 committed writes changing its phase or operation in one tick: Update/InPlace > Ready > Restart/Drain"), finding(2, "I5/two-operation-types[Restart,Update]", "index 2 was written under operation types Restart,Update in one tick"), finding(1, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 1 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain")}},
		{name: "a write with no identity change sets its index order", commits: []RowCommit{commit(1, ready, ready), commit(0, ready, updateInPlace), commit(0, updateInPlace, updateDrain), commit(1, ready, updateInPlace), commit(1, updateInPlace, updateDrain)}, want: []Finding{finding(1, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 1 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain"), finding(0, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain")}},
		{name: "a rejected write does not set its index order", commits: []RowCommit{outcome(1, PreconditionRejected, ready, updateInPlace), commit(0, ready, updateInPlace), commit(0, updateInPlace, updateDrain), commit(1, ready, updateInPlace), commit(1, updateInPlace, updateDrain)}, want: []Finding{finding(0, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain"), finding(1, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 1 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain")}},
		{name: "one quiet index does not hide another", commits: []RowCommit{commit(3, ready, updateInPlace), commit(0, ready, updateInPlace), commit(0, updateInPlace, updateDrain)}, want: []Finding{finding(0, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain")}},
		{name: "batch numbers do not separate writes", commits: batched, want: []Finding{finding(0, "I5/identity-writes[Ready>Update/InPlace>Update/Drain]", "index 0 took 2 committed writes changing its phase or operation in one tick: Ready > Update/InPlace > Update/Drain")}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := CheckSingleOwner(TickView{Commits: testCase.commits}); !reflect.DeepEqual(got, testCase.want) {
				t.Fatalf("findings %+v, want %+v", got, testCase.want)
			}
		})
	}
}

// phaseRow builds a row with no operation. Its index differs from the
// commit indexes in the single-owner table on purpose.
func phaseRow(phase types.InstancePhase) *types.InstanceStatus {
	return &types.InstanceStatus{Index: 9, Phase: phase, RunningRevision: "rev-a", PodCount: 1}
}

func operationRow(phase types.InstancePhase, identifier string, operationType types.InstanceOperationType, step string) *types.InstanceStatus {
	row := phaseRow(phase)
	row.Operation = &types.InstanceOperation{ID: identifier, Type: operationType, Step: step}
	return row
}
