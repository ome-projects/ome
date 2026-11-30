package replay

import (
	"testing"
	"time"

	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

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
