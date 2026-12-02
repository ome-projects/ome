package sliceadmission

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

const sliceLabel = "example.com/tpu-slice"

// reconcileNoSlice runs one NoSliceReconciler pass over wl, with cached in
// the manager's cache and live only in the API server, and returns wl's
// state for slice-check afterwards.
func reconcileNoSlice(t *testing.T, wl *kueue.Workload, cached, live []client.Object) kueue.AdmissionCheckState {
	t.Helper()
	scheme := kueueScheme(t)
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core to scheme: %v", err)
	}
	objs := append([]client.Object{admissionCheck("slice-check", ourController), wl}, cached...)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).WithStatusSubresource(wl).Build()
	r := &NoSliceReconciler{
		Client:     c,
		APIReader:  fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(live, cached...)...).Build(),
		Checks:     Checks{ControllerName: ourController, Reader: c},
		SliceLabel: sliceLabel,
		Clock:      clocktesting.NewFakePassiveClock(t0.Add(time.Minute)),
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: wl.Namespace, Name: wl.Name}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got := &kueue.Workload{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(wl), got); err != nil {
		t.Fatalf("get Workload: %v", err)
	}
	for _, s := range got.Status.AdmissionChecks {
		if s.Name == "slice-check" {
			return s
		}
	}
	t.Fatal("Workload lost its slice-check state")
	return kueue.AdmissionCheckState{}
}

func pendingWorkload(owner func(*utiltesting.WorkloadWrapper) *utiltesting.WorkloadWrapper) *kueue.Workload {
	return owner(utiltesting.MakeWorkload("wl", "team-a")).
		Conditions(quotaReserved(metav1.ConditionFalse, t0)).
		AdmissionChecks(checkState("slice-check", kueue.CheckStatePending, "", t0)).Obj()
}

func ownerPod(name string, selector map[string]string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a", UID: types.UID("uid-" + name)},
		Spec:       corev1.PodSpec{NodeSelector: selector},
	}
}

// replicaOwnerPod is ownerPod controlled by an InferenceReplica.
func replicaOwnerPod(name string, selector map[string]string) *corev1.Pod {
	pod := ownerPod(name, selector)
	pod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "ome.io/v1beta1", Kind: "InferenceReplica", Name: "llama-engine", UID: "uid-llama-engine", Controller: ptr.To(true),
	}}
	return pod
}

func TestNoSliceAnswersReadyForJobWorkload(t *testing.T) {
	wl := pendingWorkload(func(w *utiltesting.WorkloadWrapper) *utiltesting.WorkloadWrapper {
		return w.ControllerReference(jobGVK, "job-x", "uid-x")
	})
	got := reconcileNoSlice(t, wl, nil, nil)
	if got.State != kueue.CheckStateReady || got.Message == "" {
		t.Fatalf("check after a pass = %+v, want Ready with a message, without waiting for quota", got)
	}
}

func TestNoSliceLeavesConfinedPodWorkloadsToThePass(t *testing.T) {
	wl := pendingWorkload(func(w *utiltesting.WorkloadWrapper) *utiltesting.WorkloadWrapper {
		return w.OwnerReference(podGVK, "leader", "uid-leader").OwnerReference(podGVK, "worker", "uid-worker")
	})
	cached := []client.Object{
		replicaOwnerPod("leader", map[string]string{sliceLabel: "s-0"}),
		replicaOwnerPod("worker", map[string]string{sliceLabel: "s-0"}),
	}
	if got := reconcileNoSlice(t, wl, cached, nil); got.State != kueue.CheckStatePending {
		t.Fatalf("check after a pass = %+v, want Pending left to the InferenceReplica pass", got)
	}
}

// A pod no InferenceReplica controls has no pass to answer for it, even on a
// slice: it runs on a slice someone else made.
func TestNoSliceAnswersConfinedPodsNoReplicaControls(t *testing.T) {
	wl := pendingWorkload(func(w *utiltesting.WorkloadWrapper) *utiltesting.WorkloadWrapper {
		return w.ControllerReference(podGVK, "team-job", "uid-team-job")
	})
	cached := []client.Object{ownerPod("team-job", map[string]string{sliceLabel: "team-slice-a"})}
	if got := reconcileNoSlice(t, wl, cached, nil); got.State != kueue.CheckStateReady {
		t.Fatalf("check for a confined pod no replica controls = %+v, want Ready", got)
	}
}

func TestNoSliceReadsOwnerPodsTheCacheLacksLive(t *testing.T) {
	plain := pendingWorkload(func(w *utiltesting.WorkloadWrapper) *utiltesting.WorkloadWrapper {
		return w.ControllerReference(podGVK, "plain", "uid-plain")
	})
	if got := reconcileNoSlice(t, plain, nil, []client.Object{ownerPod("plain", nil)}); got.State != kueue.CheckStateReady {
		t.Fatalf("check for an uncached pod with no slice = %+v, want Ready", got)
	}

	confined := pendingWorkload(func(w *utiltesting.WorkloadWrapper) *utiltesting.WorkloadWrapper {
		return w.ControllerReference(podGVK, "late", "uid-late")
	})
	if got := reconcileNoSlice(t, confined, nil, []client.Object{replicaOwnerPod("late", map[string]string{sliceLabel: "s-1"})}); got.State != kueue.CheckStatePending {
		t.Fatalf("check for an uncached pod confined to a slice = %+v, want Pending", got)
	}

	gone := pendingWorkload(func(w *utiltesting.WorkloadWrapper) *utiltesting.WorkloadWrapper {
		return w.ControllerReference(podGVK, "gone", "uid-gone")
	})
	if got := reconcileNoSlice(t, gone, nil, nil); got.State != kueue.CheckStatePending {
		t.Fatalf("check for a deleted owner pod = %+v, want it left alone", got)
	}
}

func TestNoSliceRequeuesWhenTheWorkloadMovedUnderIt(t *testing.T) {
	wl := pendingWorkload(func(w *utiltesting.WorkloadWrapper) *utiltesting.WorkloadWrapper {
		return w.ControllerReference(jobGVK, "job-x", "uid-x")
	})
	for name, tc := range map[string]struct {
		err     error
		requeue bool
	}{
		"a newer copy exists":  {err: apierrors.NewConflict(kueue.Resource("workloads"), "wl", nil), requeue: true},
		"the Workload is gone": {err: apierrors.NewNotFound(kueue.Resource("workloads"), "wl")},
	} {
		t.Run(name, func(t *testing.T) {
			scheme := kueueScheme(t)
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(admissionCheck("slice-check", ourController), wl.DeepCopy()).WithStatusSubresource(wl).
				WithInterceptorFuncs(interceptor.Funcs{
					SubResourceApply: func(context.Context, client.Client, string, runtime.ApplyConfiguration, ...client.SubResourceApplyOption) error {
						return tc.err
					},
				}).Build()
			r := &NoSliceReconciler{
				Client: c, APIReader: c, SliceLabel: sliceLabel,
				Checks: Checks{ControllerName: ourController, Reader: c},
				Clock:  clocktesting.NewFakePassiveClock(t0),
			}
			res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: wl.Namespace, Name: wl.Name}})
			if err != nil {
				t.Fatalf("Reconcile = %v, want no error", err)
			}
			if res.Requeue != tc.requeue {
				t.Fatalf("requeue = %v, want %v", res.Requeue, tc.requeue)
			}
		})
	}
}
