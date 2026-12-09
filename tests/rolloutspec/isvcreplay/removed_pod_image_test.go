package isvcreplay_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func removalSamplePod(uid types.UID) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "engine-0", UID: uid, Labels: map[string]string{
			query.LabelInstanceIdx: "0", query.LabelRevisionHash: "revision-a",
		}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: constants.MainContainerName, Image: "runner-a"}}},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue}, {Type: query.ServingConditionType, Status: corev1.ConditionTrue},
		}},
	}
}

func removalSample(tick int, pods ...*corev1.Pod) replay.TickView {
	return replay.TickView{Tick: tick, Pods: map[v1beta1.ComponentType][]*corev1.Pod{v1beta1.EngineComponent: pods}}
}

func TestRemovedPodKeepsItsDeletionTime(t *testing.T) {
	original := removalSamplePod("first")
	removing := original.DeepCopy()
	now := metav1.Now()
	removing.DeletionTimestamp = &now
	views := []replay.TickView{removalSample(1, original), removalSample(2, removing), removalSample(3, original), removalSample(4)}
	if err := removalLeaves(views, original.UID, 2); err == nil {
		t.Fatal("the deleted UID served again on tick 3")
	}
}

func TestFirstReplacementRunsItsRevisionImage(t *testing.T) {
	original, answer := removalSamplePod("first"), removalSamplePod("second")
	last := answer.DeepCopy()
	answer.Spec.Containers[0].Image = "runner-b"
	views := []replay.TickView{removalSample(1, original), removalSample(2, answer), removalSample(3, last)}
	if err := removalRebuilt(views, v1beta1.EngineComponent, 0, original.UID, 2); err == nil {
		t.Fatal("the first replacement ran a different image under the same revision")
	}
	views[1] = removalSample(2, last)
	if err := removalRebuilt(views, v1beta1.EngineComponent, 0, original.UID, 2); err != nil {
		t.Fatal(err)
	}
	sibling := removalSamplePod("survivor")
	views[0] = removalSample(1, original, sibling)
	views[1] = removalSample(2, sibling)
	views[2] = removalSample(3, sibling)
	if err := removalRebuilt(views, v1beta1.EngineComponent, 0, original.UID, 2); err != nil {
		t.Fatal("the other live pod at this Instance answers the loss:", err)
	}
	views[1] = removalSample(2, sibling, answer)
	if err := removalRebuilt(views, v1beta1.EngineComponent, 0, original.UID, 2); err == nil {
		t.Fatal("the surviving pod masked a new UID running the wrong image")
	}
}
