package replay

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestOperationClockKeepsProgressTheReplicaPublished(t *testing.T) {
	at := func(seconds int64) metav1.Time { return metav1.NewTime(time.Unix(seconds, 0).UTC()) }
	prior := &v1beta1.OMENativeInstanceStatus{
		Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceUpdating,
		Operation: &v1beta1.InstanceOperation{
			ID: "update-1-10", Type: v1beta1.InstanceOperationUpdate, TargetRevision: "v2",
			StartedAt: at(10), LastProgressAt: at(10), Deadline: at(40),
		},
	}
	row := prior.DeepCopy()
	row.Operation.LastProgressAt, row.Operation.Deadline = at(15), at(45)
	want := row.Operation.DeepCopy()
	publishOperationClock(row, prior, at(20), 30*time.Second, false)
	if !equality.Semantic.DeepEqual(row.Operation, want) {
		t.Fatalf("the replica's own progress changed: got %+v, want %+v", row.Operation, want)
	}

	held := row.DeepCopy()
	publishOperationClock(held, row, at(20), 30*time.Second, true)
	if !held.Operation.Deadline.IsZero() || held.Operation.Waiting != "" {
		t.Fatalf("the pause should clear the deadline: %+v", held.Operation)
	}
	released := held.DeepCopy()
	publishOperationClock(released, held, at(25), 30*time.Second, false)
	want.Deadline = at(55)
	if !equality.Semantic.DeepEqual(released.Operation, want) {
		t.Fatalf("release should give the same operation a fresh window: got %+v, want %+v", released.Operation, want)
	}
}

func TestReplacingCreateNamesTheNewRevision(t *testing.T) {
	now := metav1.NewTime(time.Unix(10, 0).UTC())
	old := &v1beta1.OMENativeInstanceStatus{
		Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate, TargetRevision: "svc-engine-aaaaaaaa"},
	}
	publishOperationClock(old, nil, now, time.Minute, false)
	next := old.DeepCopy()
	next.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate, TargetRevision: "svc-engine-bbbbbbbb"}
	publishOperationClock(next, old, now, time.Minute, false)
	if old.Operation.ID != "create-1-10" || next.Operation.ID != "create-1-10-bbbbbbbb" {
		t.Fatalf("two creates in one second need separate IDs: first %q, replacement %q", old.Operation.ID, next.Operation.ID)
	}
}

// The source instance records the update strategy that admitted the operation.

func TestOnlyTheSourceRecordsItsAdmittedStrategy(t *testing.T) {
	d := driver{configuredReadyTimeout: time.Minute}
	d.clock = clocktesting.NewFakeClock(time.Unix(60, 0))
	ir := &v1beta1.InferenceReplica{}
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type: v1beta1.UpdateStrategySurgeThenDrain,
	}}
	next := int32(1)
	source := &v1beta1.InstanceOperation{
		Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepSurge,
		TargetRevision: "v2", SurgeIndex: &next,
	}
	rows := []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceUpdating, Operation: source.DeepCopy()},
		{Index: next, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating, Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget, TargetRevision: "v2",
		}},
	}
	if err := d.publishOperationClocks(ir, rows); err != nil {
		t.Fatal(err)
	}
	if got := rows[1].Operation.Strategy; got != "" {
		t.Errorf("the replacement also records a strategy: %q", got)
	}
	if got := rows[0].Operation.Strategy; got != string(v1beta1.UpdateStrategySurgeThenDrain) {
		t.Fatalf("the admitted source records strategy %q", got)
	}
	ir.Status.Replicas = int32(len(rows))
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{*rows[0].DeepCopy(), *rows[1].DeepCopy()}
	ir.Spec.Lifecycle.UpdateStrategy.Type = v1beta1.UpdateStrategyRecreatePod
	rows[0].Operation = source.DeepCopy()
	if err := d.publishOperationClocks(ir, rows); err != nil {
		t.Fatal(err)
	}
	if got := rows[0].Operation.Strategy; got != string(v1beta1.UpdateStrategySurgeThenDrain) {
		t.Errorf("an open surge reports the strategy %q after the next edit", got)
	}
	rows[0].Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepDrain, TargetRevision: "v3"}
	if err := d.publishOperationClocks(ir, rows[:1]); err != nil {
		t.Fatal(err)
	}
	if got := rows[0].Operation.Strategy; got != string(v1beta1.UpdateStrategyRecreatePod) {
		t.Errorf("a new update records strategy %q after the edit", got)
	}
}
