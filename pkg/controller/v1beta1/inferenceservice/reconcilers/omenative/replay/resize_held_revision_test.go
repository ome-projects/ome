package replay

import (
	"reflect"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	instance "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestResizeKeepsTheFailureClockWhenAnotherRevisionRetries(t *testing.T) {
	old, next := &memberVersion{}, &memberVersion{}
	m := member{
		workloadResize: true, target: old,
		retryPolicy: &types.RetryPolicy{MaxAttempts: 2, InitialDelay: time.Minute, MaxDelay: time.Minute, Multiplier: 1},
		retryBlock:  types.RetryBlock{AttemptsStarted: 1, State: types.RetryBlockRetryInProgress},
		revisions:   map[*memberVersion]*appsv1.ControllerRevision{old: {ObjectMeta: metav1.ObjectMeta{Name: "old"}}},
	}
	at := time.Unix(60, 0)
	row := &rowState{}
	m.countFailure(row, old, EventArgs{Reason: "ImagePullBackOff"}, at)
	first := m.heldRecords("old")
	if len(first) != 1 || first[0].State != v1beta1.RetryBlockHeld || first[0].AttemptsStarted != 2 || first[0].LastFailureAt == nil {
		t.Fatalf("expected two failures on the old revision, got %+v", first)
	}
	want := first[0].DeepCopy()
	m.retarget(next)
	m.countFailure(row, next, EventArgs{Reason: "ImagePullBackOff"}, at.Add(time.Minute))
	records := m.heldRecords("next")
	if len(records) != 2 || !reflect.DeepEqual(&records[1], want) {
		t.Fatalf("expected the old revision to keep its failure and clock, got %+v", records)
	}
	if got := records[0]; got.TargetRevision != "next" || got.State != v1beta1.RetryBlockBackoff || got.AttemptsStarted != 1 {
		t.Errorf("expected the new revision to have one attempt, got %+v", got)
	}
}

func TestResizeDropsTheHoldWhenTheRevisionHasNoUsers(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}
	const nextImage = "example.com/runner:v3"
	s := e.serviceWalk() + `  - tick: 3
    events:
      - spec.revision[new]: {component: engine, image: ` + nextImage + `}
  - tick: 4
  - tick: 5
    events:
      - replica.scale: {component: engine, to: 37}
`
	views := recreateViews(t, s)
	walk := e.workloadWalk()
	n := int32(37)
	walk.Timeline = append(walk.Timeline, instance.Tick{Tick: 3},
		instance.Tick{Tick: 4, Events: []instance.TimelineEvent{{ID: "spec.revision", Args: instance.EventArgs{Image: nextImage}}}},
		instance.Tick{Tick: 5, Events: []instance.TimelineEvent{{ID: instance.ReplicaScale, Args: instance.EventArgs{To: &n}}}})
	native := e.workloadViews(t, walk)
	before := views[1].Replicas[e.component].Status.RetryBlocks
	if len(before) != 1 || before[0].State != v1beta1.RetryBlockHeld || before[0].AttemptsStarted != 3 {
		t.Fatalf("version 2 should have three failed attempts before version 3 arrives, got %+v", before)
	}
	for _, i := range []int{3, 4} {
		ir := views[i].Replicas[e.component]
		if len(native[i].RetryBlocks) != 0 || len(ir.Status.RetryBlocks) != 0 {
			t.Errorf("tick %d: version 3 replaced the last use of version 2, workload records %+v, service records %+v", views[i].Tick, native[i].RetryBlocks, ir.Status.RetryBlocks)
		}
		checkResizeCreates(t, views[i], e.component, e.prefill, *ir.Spec.Replicas, nextImage)
		want := native[i].Pods[*ir.Spec.Replicas-1]
		got := query.BucketPodsByInstanceIdx(views[i].Pods[e.component])[*ir.Spec.Replicas-1]
		if len(want) != 1 || len(got) != 1 {
			t.Fatalf("tick %d: last slot has %d workload pods and %d service pods", views[i].Tick, len(want), len(got))
		}
		if want[0].Spec.Containers[0].Image != nextImage || got[0].Spec.Containers[0].Image != nextImage {
			t.Errorf("tick %d: the workload and service must both start %s in the last slot", views[i].Tick, nextImage)
		}
	}
}

func TestResizeRemembersEachRevisionOnHold(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}
	s := e.serviceWalk() + `  - tick: 3
    events:
      - spec.pause
      - spec.revision[new]: {component: engine, image: example.com/runner:v3}
  - tick: 4
    events:
      - member.held[set]: {component: engine, attempts: 2}
  - tick: 5
    events:
      - spec.revision[revert]: {component: engine, image: example.com/runner:v2}
  - tick: 6
    events:
      - replica.scale: {component: engine, to: 37}
`
	s += `  - tick: 7
    events:
      - member.held[released]: {component: engine, image: example.com/runner:v3}
  - tick: 8
    events:
      - member.held[released]: {component: engine}
      - spec.unpause
`
	views := recreateViews(t, s)
	want := views[1].Replicas[e.component].Status.UpdateRevision
	for _, v := range views[3:6] {
		ir := v.Replicas[e.component]
		if len(ir.Status.RetryBlocks) != 2 {
			t.Errorf("tick %d: revision %s had three failures, records now %+v", v.Tick, want, ir.Status.RetryBlocks)
		}
	}
	if pods := query.BucketPodsByInstanceIdx(views[5].Pods[e.component])[36]; len(pods) != 0 {
		t.Errorf("tick 6: index 36 started %s although this revision is on hold", pods[0].Spec.Containers[0].Image)
	}
	ir := views[6].Replicas[e.component]
	if records := ir.Status.RetryBlocks; len(records) != 1 || records[0].TargetRevision != want {
		t.Fatalf("releasing version 3 left %+v", records)
	}
	if len(query.BucketPodsByInstanceIdx(views[6].Pods[e.component])[36]) != 0 {
		t.Fatal("version 2 started before its release")
	}
	checkResizeCreates(t, views[7], e.component, e.prefill, 37, heldImage)
}
