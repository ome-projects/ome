package ops_test

import (
	"context"
	"errors"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// An in-place update resumes draining after a conflict writing status.

func TestInPlaceDrainResumesAfterItsStatusWriteConflicts(t *testing.T) {
	t.Run("the pod stays in its ready endpoint", func(t *testing.T) {
		checkDrainAfterStatusConflict(t, false)
	})
	t.Run("the extra pod and the only slice disappear", func(t *testing.T) {
		checkDrainAfterStatusConflict(t, true)
	})
}

func checkDrainAfterStatusConflict(t *testing.T, deleteExtra bool) {
	t.Helper()
	ctx := t.Context()
	fixture.ResetExpectations(t)
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "team-a", 1)
	pod := fixture.ServingPodWithImage(isvc, 0, 1, "test:v1")
	pod.UID = "original"
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Name: query.RoutedServiceForPod(isvc.Name, workload.ComponentEngine, pod), Namespace: isvc.Namespace,
	}}
	slice := fixture.EndpointSliceForPod(isvc.Namespace, "endpoints", service.Name, pod, true)
	objects := []client.Object{isvc, ir, pod, service, slice}
	if deleteExtra {
		extra := fixture.PodAtRecreation(isvc, 0, 1, false, false)
		extra.Name = query.PodName(isvc.Name, workload.ComponentEngine, 0, workload.RunnerDefault, 1)
		extra.Labels[query.LabelPodOrdinal] = "1"
		extra.UID = "extra"
		objects = append(objects, extra)
	}
	counts := &drainWriteCounts{blockDrain: true}
	c := fixture.FakeClientWithInterceptors(t, counts.interceptors(), objects...)
	spec := pod.Spec.DeepCopy()
	fixture.SeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, spec)
	target := fixture.EnsureTargetRevisionWithMeta(t, c, isvc, spec, &metav1.ObjectMeta{
		Annotations: map[string]string{"example.com/version": "2"},
	})
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	plan.InstanceReadyTimeout = 90 * time.Second
	clock, run := runDrainUpdate(t, isvc, c, plan, target, spec)
	paused := func(op *workload.InstanceOperation) bool {
		return workload.OperationWaitingOn(op, workload.RejectionReasonAdmissionUnavailable) && op.Deadline.IsZero()
	}
	if !paused(run(false)) || counts.accepted+counts.deletions != 0 {
		t.Fatal("the refused pod write must pause the update")
	}
	counts.blockDrain, counts.blockStatus = false, true
	if !paused(run(true)) {
		t.Fatal("the refused status write must leave the admission wait recorded")
	}
	if deleteExtra {
		if counts.deletions != 1 || counts.accepted != 0 || !paused(run(true)) {
			t.Fatal("the extra must disappear before the original starts draining")
		}
		if err := c.Delete(ctx, slice); err != nil {
			t.Fatal(err)
		}
	}
	if counts.accepted != 1 || counts.conflicts == 0 {
		t.Fatalf("accepted %d serving-condition writes and refused %d status writes", counts.accepted, counts.conflicts)
	}
	fresh := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), fresh); err != nil || podreadiness.IsServing(fresh) {
		t.Fatalf("the pod must already be out of service after the accepted write: %v", err)
	}
	counts.blockStatus = false
	clock.Step(time.Second)
	first := run(false)
	clock.Step(plan.InstanceReadyTimeout + time.Second)
	last := run(false)
	t.Logf("accepted deletes=%d, accepted drain writes=%d, refused status writes=%d, admission wait at 92 seconds=%t, deadline set=%t",
		counts.deletions, counts.accepted, counts.conflicts, workload.OperationWaitingOn(last, workload.RejectionReasonAdmissionUnavailable), last != nil && !last.Deadline.IsZero())
	if first == nil || first.Deadline.IsZero() || first.Waiting != "" || last == nil || !last.Deadline.Equal(&first.Deadline) || !last.Deadline.Before(&metav1.Time{Time: clock.Now()}) {
		t.Fatal("the retry must restore the deadline once and let it expire while the Service holds the drain")
	}
}

type drainWriteCounts struct {
	blockDrain, blockStatus        bool
	accepted, deletions, conflicts int
}

func (counts *drainWriteCounts) interceptors() interceptor.Funcs {
	return interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if p, ok := obj.(*corev1.Pod); ok && p.UID == "extra" {
				if counts.blockDrain {
					return apierrors.NewInternalError(errors.New("failed calling webhook"))
				}
				if err := cl.Delete(ctx, obj, opts...); err != nil {
					return err
				}
				counts.deletions++
				return nil
			}
			return cl.Delete(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, ok := obj.(*corev1.Pod); ok && sub == "status" {
				if counts.blockDrain {
					return apierrors.NewInternalError(errors.New("failed calling webhook"))
				}
				if err := cl.SubResource(sub).Patch(ctx, obj, patch, opts...); err != nil {
					return err
				}
				counts.accepted++
				return nil
			}
			return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if counts.blockStatus && sub == "status" && counts.accepted+counts.deletions > 0 {
				counts.conflicts++
				return apierrors.NewConflict(schema.GroupResource{Group: "ome.io", Resource: "inferencereplicas"}, obj.GetName(), errors.New("status changed"))
			}
			return cl.SubResource(sub).Update(ctx, obj, opts...)
		},
	}
}

func runDrainUpdate(t *testing.T, isvc *v1beta1.InferenceService, c client.Client, plan workload.ComponentPlan, target *appsv1.ControllerRevision, spec *corev1.PodSpec) (*clocktesting.FakeClock, func(bool) *workload.InstanceOperation) {
	t.Helper()
	ctx := t.Context()
	clock := clocktesting.NewFakeClock(time.Now().Truncate(time.Second))
	return clock, func(wantConflict bool) *workload.InstanceOperation {
		t.Helper()
		input := fixture.ReconcileInput(isvc, c, workload.ComponentEngine)
		input.Clock = clock
		_, err := ops.Update(ctx, fixture.Deps(c), input, plan, plan.Instances[0], target, spec)
		if (err != nil) != wantConflict || (err != nil && !apierrors.IsConflict(err)) {
			t.Fatalf("update returned %v, want status conflict %t", err, wantConflict)
		}
		rows := fixture.InstanceStatuses(c, isvc, workload.ComponentEngine)
		input.ObservedState.InstanceStatuses = rows
		if err := escalation.ReconcileGatedDeadlines(ctx, input, rows, nil, plan.InstanceReadyTimeout); err != nil {
			t.Fatal(err)
		}
		return fixture.InstanceStatuses(c, isvc, workload.ComponentEngine)[0].Operation
	}
}
