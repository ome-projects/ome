package replay

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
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
