package sliceadmission

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

var (
	podGVK = corev1.SchemeGroupVersion.WithKind("Pod")
	jobGVK = schema.GroupVersionKind{Group: "batch", Version: "v1", Kind: "Job"}
	t0     = time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
)

func checkState(name string, state kueue.CheckState, message string, since time.Time) kueue.AdmissionCheckState {
	return kueue.AdmissionCheckState{
		Name:               kueue.AdmissionCheckReference(name),
		State:              state,
		Message:            message,
		LastTransitionTime: metav1.NewTime(since),
	}
}

func quotaReserved(status metav1.ConditionStatus, since time.Time) metav1.Condition {
	return metav1.Condition{
		Type:               kueue.WorkloadQuotaReserved,
		Status:             status,
		Reason:             "Test",
		LastTransitionTime: metav1.NewTime(since),
	}
}

func TestDecideReadsReservationAndOurCheck(t *testing.T) {
	ours := sets.New("slice-check")
	reserved := utiltesting.MakeWorkload("wl", "team-a").
		Conditions(quotaReserved(metav1.ConditionTrue, t0)).
		AdmissionChecks(
			checkState("other-check", kueue.CheckStateReady, "", t0),
			checkState("slice-check", kueue.CheckStatePending, "slice s-0 is creating", t0),
		).Obj()
	d, ok := Decide(reserved, ours)
	if !ok {
		t.Fatal("Decide found none of our checks on a Workload that lists slice-check")
	}
	want := Decision{Reserved: true, ReservedSince: t0, Check: "slice-check", State: kueue.CheckStatePending, Message: "slice s-0 is creating"}
	if !d.ReservedSince.Equal(want.ReservedSince) {
		t.Fatalf("ReservedSince = %v, want %v", d.ReservedSince, want.ReservedSince)
	}
	d.ReservedSince, want.ReservedSince = time.Time{}, time.Time{}
	if d != want {
		t.Fatalf("Decide = %+v, want %+v", d, want)
	}

	waiting := utiltesting.MakeWorkload("wl", "team-a").
		Conditions(quotaReserved(metav1.ConditionFalse, t0)).
		AdmissionChecks(checkState("slice-check", kueue.CheckStatePending, "", t0)).Obj()
	if d, ok := Decide(waiting, ours); !ok || d.Reserved || !d.ReservedSince.IsZero() {
		t.Fatalf("Decide on a Workload waiting for quota = %+v, %v; want ok, not reserved, no reservation time", d, ok)
	}

	other := utiltesting.MakeWorkload("wl", "team-a").
		Conditions(quotaReserved(metav1.ConditionTrue, t0)).
		AdmissionChecks(checkState("other-check", kueue.CheckStatePending, "", t0)).Obj()
	if _, ok := Decide(other, ours); ok {
		t.Fatal("Decide returned ok for a Workload that lists none of our checks")
	}
}

// Kueue keeps QuotaReserved True while it evicts a Workload, so the quota is
// already on its way back: the Workload counts as holding none, and as one
// Kueue has declined.
func TestQuotaOfReadsKueuesDecision(t *testing.T) {
	evicted := metav1.Condition{Type: kueue.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Test", LastTransitionTime: metav1.NewTime(t0)}
	for _, tc := range []struct {
		name       string
		conditions []metav1.Condition
		want       Quota
	}{
		{name: "not tried yet"},
		{name: "quota reserved", conditions: []metav1.Condition{quotaReserved(metav1.ConditionTrue, t0)}, want: Quota{Reserved: true, Since: t0}},
		{name: "a scheduling attempt found no quota", conditions: []metav1.Condition{quotaReserved(metav1.ConditionFalse, t0)}, want: Quota{Declined: true}},
		{name: "evicted while the reservation is cleared", conditions: []metav1.Condition{quotaReserved(metav1.ConditionTrue, t0), evicted}, want: Quota{Declined: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wl := utiltesting.MakeWorkload("wl", "team-a").Conditions(tc.conditions...).Obj()
			got := QuotaOf(wl)
			if !got.Since.Equal(tc.want.Since) {
				t.Fatalf("Since = %v, want %v", got.Since, tc.want.Since)
			}
			got.Since, tc.want.Since = time.Time{}, time.Time{}
			if got != tc.want {
				t.Fatalf("QuotaOf = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestDecideCountsAnEvictedWorkloadAsUnreserved(t *testing.T) {
	wl := utiltesting.MakeWorkload("wl", "team-a").
		Conditions(quotaReserved(metav1.ConditionTrue, t0), metav1.Condition{Type: kueue.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Test", LastTransitionTime: metav1.NewTime(t0)}).
		AdmissionChecks(checkState("slice-check", kueue.CheckStatePending, "", t0)).Obj()
	if d, ok := Decide(wl, sets.New("slice-check")); !ok || d.Reserved || !d.ReservedSince.IsZero() {
		t.Fatalf("Decide on an evicted Workload = %+v, %v; want ok, not reserved", d, ok)
	}
}

func TestForPodFindsGroupAndSinglePodWorkloads(t *testing.T) {
	var field string
	var extract client.IndexerFunc
	if err := IndexWorkloadOwnerPods(context.Background(), recordingIndexer(func(f string, fn client.IndexerFunc) {
		field, extract = f, fn
	})); err != nil {
		t.Fatalf("IndexWorkloadOwnerPods: %v", err)
	}
	if field != WorkloadOwnerPodUIDIndex {
		t.Fatalf("index field = %q, want %q", field, WorkloadOwnerPodUIDIndex)
	}

	group := utiltesting.MakeWorkload("group", "team-a").
		OwnerReference(podGVK, "pod-a", "uid-a").
		OwnerReference(podGVK, "pod-b", "uid-b").Obj()
	single := utiltesting.MakeWorkload("single", "team-a").ControllerReference(podGVK, "pod-c", "uid-c").Obj()
	finished := utiltesting.MakeWorkload("finished", "team-a").
		ControllerReference(podGVK, "pod-a", "uid-a").
		Condition(metav1.Condition{Type: kueue.WorkloadFinished, Status: metav1.ConditionTrue, Reason: "Test", LastTransitionTime: metav1.NewTime(t0)}).Obj()
	job := utiltesting.MakeWorkload("job", "team-a").ControllerReference(jobGVK, "job-x", "uid-x").Obj()
	c := fake.NewClientBuilder().WithScheme(kueueScheme(t)).
		WithObjects(finished, group, single, job).
		WithIndex(&kueue.Workload{}, WorkloadOwnerPodUIDIndex, extract).Build()

	for _, tc := range []struct {
		pod, uid, want string
	}{
		{pod: "pod-a", uid: "uid-a", want: "group"},
		{pod: "pod-b", uid: "uid-b", want: "group"},
		{pod: "pod-c", uid: "uid-c", want: "single"},
		{pod: "pod-x", uid: "uid-x", want: ""},
		{pod: "pod-d", uid: "uid-d", want: ""},
	} {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: tc.pod, Namespace: "team-a", UID: types.UID(tc.uid)}}
		wl, ok, err := ForPod(context.Background(), c, pod)
		if err != nil {
			t.Fatalf("ForPod(%s): %v", tc.pod, err)
		}
		got := ""
		if ok {
			got = wl.Name
		}
		if got != tc.want {
			t.Errorf("ForPod(%s) = %q, want %q", tc.pod, got, tc.want)
		}
	}
}

type recordingIndexer func(field string, fn client.IndexerFunc)

func (r recordingIndexer) IndexField(_ context.Context, obj client.Object, field string, fn client.IndexerFunc) error {
	if _, ok := obj.(*kueue.Workload); !ok {
		return nil
	}
	r(field, fn)
	return nil
}
