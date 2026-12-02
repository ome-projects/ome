package ops

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

type patchWaitCase struct {
	name          string
	cachedServing bool
	cachedDrain   bool
	extraStarts   bool
	extraFails    bool
	keepExit      bool
}

func TestInPlacePatchKeepsItsAdmissionWaitWhileEndpointSlicesChange(t *testing.T) {
	for _, tc := range []patchWaitCase{
		{name: "current pod list"},
		{name: "cached list still shows the pod serving", cachedServing: true},
		{name: "cached replica still reports the refused drain", cachedDrain: true},
		{name: "another drain is refused with a cached replica", cachedDrain: true, extraStarts: true},
		{name: "another pod starts draining", extraStarts: true},
		{name: "another pod drains beside a saved container exit", extraStarts: true, keepExit: true},
		{name: "another pod is deleted while the patch still waits", extraFails: true},
		{name: "another pod is deleted beside a saved container exit", extraFails: true, keepExit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkPatchWaitAcrossSliceGap(t, tc)
		})
	}
}

func checkPatchWaitAcrossSliceGap(t *testing.T, tc patchWaitCase) {
	t.Helper()
	ctx := t.Context()
	fixture.ResetExpectations(t)
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "team-a", 1)
	pod := fixture.ServingPodWithImage(isvc, 0, 1, "test:v1")
	pod.UID = "original"
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Name: query.RoutedServiceForPod(isvc.Name, workload.ComponentEngine, pod), Namespace: isvc.Namespace,
	}}
	slice := fixture.EndpointSliceForPod(isvc.Namespace, "endpoints", service.Name, pod, false)
	admission := patchAdmission{unavailable: true, refuseExtraDelete: tc.extraFails, refuseDrain: tc.cachedDrain}
	c := fixture.FakeClientWithInterceptors(t, admission.interceptors(), isvc, ir, pod, service, slice)
	setContainerExit(t, fixture.ReconcileInput(isvc, c, workload.ComponentEngine), pod.Name, tc.keepExit)
	spec := pod.Spec.DeepCopy()
	fixture.SeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, spec)
	target := fixture.EnsureTargetRevisionWithMeta(t, c, isvc, spec, &metav1.ObjectMeta{
		Annotations: map[string]string{"example.com/version": "2"},
	})
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	recorder := record.NewFakeRecorder(16)
	deps := fixture.Deps(c)
	deps.Recorder = recorder
	var cachedPod *corev1.Pod
	var cachedRows []workload.InstanceStatus
	check := func(wantAttempts int, wantWait bool) {
		t.Helper()
		input := fixture.ReconcileInput(isvc, c, workload.ComponentEngine)
		if cachedRows != nil {
			input.ObservedState.InstanceStatuses = cachedRows
		}
		var err error
		if cachedPod == nil {
			_, err = Update(ctx, deps, input, plan, plan.Instances[0], target, spec)
		} else {
			_, err = UpdateWithPods(ctx, deps, input, plan, plan.Instances[0], target, spec, []*corev1.Pod{cachedPod})
		}
		if err != nil {
			t.Fatal(err)
		}
		row := fixture.InstanceStatuses(c, isvc, workload.ComponentEngine)[0]
		admission.checkStatus(t, row, tc.keepExit, wantAttempts, wantWait)
	}
	var drainRows []workload.InstanceStatus
	if tc.cachedDrain {
		check(0, true)
		drainRows = fixture.InstanceStatuses(c, isvc, workload.ComponentEngine)
		admission.refuseDrain = false
	}
	check(1, true)
	cachedRows = drainRows
	readLegacyAdmissionWait(t, fixture.ReconcileInput(isvc, c, workload.ComponentEngine), tc.keepExit)
	if err := c.Delete(ctx, slice); err != nil {
		t.Fatal(err)
	}
	if tc.cachedServing {
		cachedPod = pod.DeepCopy()
	}
	admission.refuseDrain = tc.cachedDrain && tc.extraStarts
	wantAfterRecovery := tc.checkWhileSliceIsMissing(t, c, isvc.Name, pod, check)
	cachedPod = nil
	cachedRows = nil
	if tc.cachedDrain {
		admission.refuseDrain = false
		check(1, true)
	}
	if err := c.Create(ctx, fixture.EndpointSliceForPod(isvc.Namespace, "replacement", service.Name, pod, false)); err != nil {
		t.Fatal(err)
	}
	check(2, true)
	admission.unavailable = false
	check(wantAfterRecovery, false)
	checkOneAdmissionWarning(t, recorder)
}

type patchAdmission struct {
	unavailable       bool
	refuseExtraDelete bool
	refuseDrain       bool
	attempts          int
}

func (a *patchAdmission) checkStatus(t *testing.T, row workload.InstanceStatus, keepExit bool, wantAttempts int, wantWait bool) {
	t.Helper()
	if keepExit && (row.LastFailure == nil || row.LastFailure.Reason != "OOMKilled") {
		t.Fatal("the update must preserve the container exit beside the admission wait")
	}
	waiting := workload.OperationWaitingOn(row.Operation, workload.RejectionReasonAdmissionUnavailable)
	t.Logf("pod patch attempts=%d, webhook unavailable=%t, admission wait=%t", a.attempts, a.unavailable, waiting)
	if a.attempts != wantAttempts || waiting != wantWait {
		t.Errorf("got %d pod patch attempts and admission wait %t, want %d and %t", a.attempts, waiting, wantAttempts, wantWait)
	}
}

func (a *patchAdmission) interceptors() interceptor.Funcs {
	return interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, ok := obj.(*corev1.Pod); ok && sub == "status" && a.refuseDrain {
				return apierrors.NewInternalError(errors.New("failed calling webhook"))
			}
			return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if obj.GetUID() == "extra" && a.refuseExtraDelete {
				a.refuseExtraDelete = false
				return apierrors.NewInternalError(errors.New("failed calling webhook"))
			}
			return cl.Delete(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				a.attempts++
				if a.unavailable {
					return apierrors.NewInternalError(errors.New("failed calling webhook"))
				}
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	}
}

func (tc patchWaitCase) checkWhileSliceIsMissing(t *testing.T, c client.Client, owner string, original *corev1.Pod, check func(int, bool)) int {
	t.Helper()
	if !tc.extraStarts && !tc.extraFails {
		check(1, true)
		return 3
	}
	extra := original.DeepCopy()
	extra.Name = query.PodName(owner, workload.ComponentEngine, 0, workload.RunnerDefault, 1)
	extra.Labels[query.LabelPodOrdinal] = "1"
	extra.UID = "extra"
	extra.ResourceVersion = ""
	if tc.extraFails {
		extra.Status.Conditions = nil
	}
	if err := c.Create(t.Context(), extra); err != nil {
		t.Fatal(err)
	}
	check(1, true)
	if tc.extraStarts {
		return 4
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(extra), &corev1.Pod{}); err != nil {
		t.Fatalf("the first delete was refused and must leave the extra pod in place: %v", err)
	}
	check(1, true)
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(extra), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the failed extra must be gone while the original waits for its patch, got %v", err)
	}
	return 3
}

func setContainerExit(t *testing.T, input workload.ReconcileInput, podName string, keepExit bool) {
	t.Helper()
	if keepExit {
		err := input.MutateInstance(t.Context(), 0, func(row *workload.InstanceStatus) bool {
			row.LastFailure = &workload.InstanceTermination{
				PodName: podName, ContainerName: fixture.ContainerName, Reason: "OOMKilled",
			}
			return true
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func readLegacyAdmissionWait(t *testing.T, input workload.ReconcileInput, keepExit bool) {
	t.Helper()
	if keepExit {
		// A stored admission wait can carry a container exit as its only diagnostic.
		if err := input.MutateInstance(t.Context(), 0, func(row *workload.InstanceStatus) bool {
			row.Conditions = nil
			return true
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func checkOneAdmissionWarning(t *testing.T, recorder *record.FakeRecorder) {
	t.Helper()
	warnings := strings.Count(strings.Join(drainRecorder(recorder), "\n"), string(workload.EventReasonInstanceAdmissionUnavailable))
	t.Logf("one webhook outage produced %d admission warnings", warnings)
	if warnings != 1 {
		t.Errorf("want one warning for the entire outage")
	}
}
