package escalation

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// TestEvidenceFor_Deadline: the pass's evidence reports DeadlinePassed
// for a transient-phase instance whose Operation.Deadline is in the past,
// and not otherwise. Evidence only — no writes. (No stuck pod: no pods
// are observed, so StuckPod stays nil.)
func TestEvidenceFor_Deadline(t *testing.T) {
	now := time.Date(2026, 7, 29, 12, 0, 0, 0, time.UTC)
	insts := []types.InstanceStatus{
		{ // deadline in the past → DeadlinePassed
			Index: 0, Phase: types.InstancePhaseUpdating,
			Operation: &types.InstanceOperation{Deadline: metav1.NewTime(now.Add(-time.Minute))},
		},
		{ // deadline in the future → not passed
			Index: 1, Phase: types.InstancePhaseUpdating,
			Operation: &types.InstanceOperation{Deadline: metav1.NewTime(now.Add(time.Minute))},
		},
	}

	observed := types.WorkloadObservedState{InstanceStatuses: insts}
	if ev := evidenceFor(&observed, nil, 0, now, 30*time.Second, ""); !ev.DeadlinePassed || ev.StuckPod != nil {
		t.Errorf("instance 0: got DeadlinePassed=%v StuckPod=%v, want true/nil", ev.DeadlinePassed, ev.StuckPod)
	}
	if ev := evidenceFor(&observed, nil, 1, now, 30*time.Second, ""); ev.DeadlinePassed {
		t.Errorf("instance 1: future deadline must not be passed")
	}
}

// TestRunRowSteps_StopsAtTheFirstStepThatEndsTheRow holds the runner every
// row of the pass walks: a step that goes on runs the next, the first that
// ends the walk or fails is the last one run, and a failing step's error
// comes back as it is.
func TestRunRowSteps_StopsAtTheFirstStepThatEndsTheRow(t *testing.T) {
	var ran []string
	step := func(name string, next bool, err error) rowStep {
		return func(context.Context) (bool, error) {
			ran = append(ran, name)
			return next, err
		}
	}
	run := func(steps ...rowStep) (done bool, order string, err error) {
		ran = nil
		done, err = runRowSteps(context.Background(), steps)
		return done, strings.Join(ran, ","), err
	}

	done, order, err := run(step("first", true, nil), step("second", true, nil))
	if err != nil || !done || order != "first,second" {
		t.Fatalf("every step went on: done=%v err=%v ran=%q, want done=true err=nil ran=first,second", done, err, order)
	}
	done, order, err = run(step("first", true, nil), step("ends", false, nil), step("never", true, nil))
	if err != nil || done || order != "first,ends" {
		t.Fatalf("a step ended the walk: done=%v err=%v ran=%q, want done=false err=nil ran=first,ends", done, err, order)
	}
	writeFailed := errors.New("write the status")
	done, order, err = run(step("fails", true, writeFailed), step("never", true, nil))
	if !errors.Is(err, writeFailed) || done || order != "fails" {
		t.Fatalf("a step failed: done=%v err=%v ran=%q, want done=false the step's error ran=fails", done, err, order)
	}
}

// A repair waits for workers whose termination grace period is still running.

// TestRepairSetGone_AShortenedWorkerIsReadOnItsKubeletsCount: the one pod
// left of a repair's drained set is a worker that shows 30 s of its 480 s
// and stands 5 s past the deletion time the API server shows. With
// lifecycle.leaderGoneGracePeriod unset the worker reads as a pod no delete
// in flight will free, so the set is not gone. With the field at 30 s its
// kubelet may still be counting, so the set reads as on its way out.
func TestRepairSetGone_AShortenedWorkerIsReadOnItsKubeletsCount(t *testing.T) {
	now := time.Date(2026, 7, 23, 12, 0, 0, 0, time.UTC)
	deletionTime := metav1.NewTime(now.Add(-5 * time.Second))
	worker := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "svc-engine-0-worker-0",
			Namespace: "prod",
			UID:       "svc-engine-0-worker-0-uid",
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: "svc",
				constants.OMEComponentLabel:           string(types.ComponentEngine),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelInstanceIdx:                "0",
				query.LabelInstanceIncarnation:        "1",
				query.LabelRunner:                     types.RunnerWorker,
			},
			DeletionTimestamp:          &deletionTime,
			DeletionGracePeriodSeconds: ptr.To(int64(30)),
			Finalizers:                 []string{"test.example.com/keeps-the-object"},
		},
		Spec: corev1.PodSpec{
			NodeName:                      "node-a",
			TerminationGracePeriodSeconds: ptr.To(int64(480)),
			Containers:                    []corev1.Container{{Name: "main", Image: "test:v1"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1: %v", err)
	}
	deps := types.Deps{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(worker).Build()}
	plan := types.ComponentPlan{Component: types.ComponentEngine}
	input := types.ReconcileInput{
		Key:   types.Key{Namespace: "prod", OwnerName: "svc", Component: types.ComponentEngine},
		Clock: clocktesting.NewFakeClock(now),
	}

	gone, err := repairSetGone(context.Background(), deps, input, plan, 0)
	if err != nil || gone {
		t.Fatalf("with the field unset: gone = %v, err = %v, want a set that is not gone", gone, err)
	}
	input.DesiredSpec.Lifecycle.LeaderGoneGracePeriod = &metav1.Duration{Duration: 30 * time.Second}
	gone, err = repairSetGone(context.Background(), deps, input, plan, 0)
	if err != nil || !gone {
		t.Fatalf("with the field at 30 s: gone = %v, err = %v, want a set on its way out", gone, err)
	}
}
