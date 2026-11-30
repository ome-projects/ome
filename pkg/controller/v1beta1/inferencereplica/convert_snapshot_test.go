package inferencereplica

import (
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
)

func TestInstanceRowSnapshotOwnsItsFields(t *testing.T) {
	source := rowWithEveryFieldSet()
	before := source.DeepCopy()
	rows := indexInstanceRows([]v1beta1.OMENativeInstanceStatus{source}, 0)
	owner := &v1beta1.InferenceReplica{}
	first := rows.snapshot(owner).Instances[source.Index]
	second := rows.snapshot(owner).Instances[source.Index]
	first.NodesOccupied[0] = ""
	first.Conditions[0].Reason = ""
	first.Announced[0] = ""
	*first.ReadySince = metav1.Time{}
	first.Operation.Step = ""
	first.Operation.HintTargetNodes[0] = ""
	*first.Operation.SurgeIndex = -1
	*first.Operation.CapacityRefusedAt = metav1.Time{}
	*first.Operation.PlacementWaitSince = metav1.Time{}
	first.LastFailure.Reason = ""
	*first.LastFailure.ExitCode = -1
	if !reflect.DeepEqual(source, *before) {
		t.Fatal("changing a snapshot changed the stored row")
	}
	if !reflect.DeepEqual(second, v1beta1convert.InstanceStatusToWorkload(*before)) {
		t.Fatal("changing one snapshot changed another snapshot")
	}
}
