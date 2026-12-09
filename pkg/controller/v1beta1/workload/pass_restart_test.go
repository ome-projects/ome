package workload_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
)

// Repairing failed instances during a rollout.

// TestReconcile_RestartPass_HealthyRecreatePolicyNeedsNoLiveList pins the
// healthy-path read cost. The cached observation proves there is no candidate,
// so even RecreateInstance policy does not consult the live APIReader.
func TestReconcile_RestartPass_HealthyRecreatePolicyNeedsNoLiveList(t *testing.T) {
	scheme := makeScheme(t)
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
	}
	pods := []client.Object{
		isvc,
		enginePod(isvc.Name, isvc.Namespace, 0),
		enginePod(isvc.Name, isvc.Namespace, 1),
		enginePod(isvc.Name, isvc.Namespace, 2),
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}).
		WithObjects(pods...).Build()
	counter := &listCountingReader{Reader: c}
	deps := workloadtypes.Deps{Client: c, APIReader: counter}

	in := minimalInput(t)
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
		{Index: 1, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
		{Index: 2, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
	}
	plan := workloadtypes.ComponentPlan{
		Component:     workloadtypes.ComponentEngine,
		Replicas:      3,
		RestartPolicy: workloadtypes.RestartPolicyRecreateInstance,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 2, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}

	if _, err := workload.Reconcile(context.Background(), deps, in, plan, nil); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if counter.podListCalls != 0 {
		t.Errorf("healthy restart screen issued %d live pod Lists, want 0", counter.podListCalls)
	}
}

// TestReconcile_RestartPass_PerInstanceSemanticsPreserved proves the
// single List + per-Instance bucketing keeps exact per-Instance restart
// semantics: a Failed pod in index 1's bucket triggers a restart (status
// flips to Restarting on index 1) while healthy indices 0 and 2 are left
// untouched.
func TestReconcile_RestartPass_PerInstanceSemanticsPreserved(t *testing.T) {
	scheme := makeScheme(t)
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
	}
	objs := []client.Object{
		isvc,
		enginePod(isvc.Name, isvc.Namespace, 0),
		failedEnginePod(isvc.Name, isvc.Namespace, 1), // the restart trigger
		enginePod(isvc.Name, isvc.Namespace, 2),
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(objs...).Build()
	counter := &listCountingReader{Reader: c}
	deps := workloadtypes.Deps{Client: c, APIReader: counter}

	in := minimalInput(t)
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
		{Index: 1, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
		{Index: 2, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
	}
	in.MutateInstance = roundTripMutateInstance(c, isvc, workloadtypes.ComponentEngine)
	plan := workloadtypes.ComponentPlan{
		Component:     workloadtypes.ComponentEngine,
		Replicas:      3,
		RestartPolicy: workloadtypes.RestartPolicyRecreateInstance,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 2, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}

	result, err := workload.Reconcile(context.Background(), deps, in, plan, desiredRevisionForTest(t, c, in))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Errorf("a restart in flight must requeue; got %+v", result)
	}
	if counter.podListCalls != 1 {
		t.Errorf("restart must reuse one Component-wide authoritative snapshot; got %d Pod Lists", counter.podListCalls)
	}
	if counter.podListItems != 3 {
		t.Errorf("live Pod Lists returned %d objects, want the 3 Component pods once", counter.podListItems)
	}

	fresh := &v1beta1.InferenceService{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(isvc), fresh); err != nil {
		t.Fatalf("get isvc: %v", err)
	}
	s1 := instanceStatusByIndex(c, fresh, v1beta1.EngineComponent, 1)
	if s1 == nil || s1.Phase != v1beta1.OMENativeInstanceRestarting {
		t.Errorf("index 1 (Failed pod) must flip to Restarting; got %+v", s1)
	}
	for _, idx := range []int32{0, 2} {
		s := instanceStatusByIndex(c, fresh, v1beta1.EngineComponent, idx)
		// Healthy indices must not be dragged into a restart. The dispatcher
		// short-circuits on the first restarting Instance, so their status
		// stays at its observed Ready (or is simply never written).
		if s != nil && s.Phase == v1beta1.OMENativeInstanceRestarting {
			t.Errorf("healthy index %d must NOT be restarting; got %+v", idx, s)
		}
	}
}

// The authoritative decision snapshot is the restart pass's only live Pod
// read, regardless of how many Instances it selects.
func TestReconcile_RestartPass_ReusesOneAuthoritativeSnapshot(t *testing.T) {
	const replicas int32 = 3
	scheme := makeScheme(t)
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
	}
	objects := []client.Object{isvc}
	in := minimalInput(t)
	plan := workloadtypes.ComponentPlan{
		Component:     workloadtypes.ComponentEngine,
		Replicas:      replicas,
		RestartPolicy: workloadtypes.RestartPolicyRecreateInstance,
	}
	for idx := int32(0); idx < replicas; idx++ {
		objects = append(objects, failedEnginePod(isvc.Name, isvc.Namespace, idx))
		in.ObservedState.InstanceStatuses = append(in.ObservedState.InstanceStatuses, workloadtypes.InstanceStatus{
			Index: idx, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady,
		})
		plan.Instances = append(plan.Instances, workloadtypes.InstancePlan{
			Index: idx, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		})
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(objects...).Build()
	counter := &listCountingReader{Reader: c}
	in.MutateInstance = roundTripMutateInstance(c, isvc, workloadtypes.ComponentEngine)

	if _, err := workload.Reconcile(context.Background(), workloadtypes.Deps{
		Client: c, APIReader: counter, Expectations: workloadtypes.NewExpectations(),
	}, in, plan, desiredRevisionForTest(t, c, in)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if counter.podListCalls != 1 {
		t.Errorf("Pod List calls = %d, want one Component-wide decision snapshot", counter.podListCalls)
	}
	if want := int(replicas); counter.podListItems != want {
		t.Errorf("Pod List objects = %d, want %d Component pods returned once", counter.podListItems, replicas)
	}
}

// A repair opens on the pod read its decision was made on. The informer still
// shows the pod Failed with no container exit, while the API server already
// holds the exit. One Pod List serves both the decision and the record, and
// the row's failure record carries the exit the drain is about to delete.
//
// Cells: instance/Ready/pod.phaseTerminal[Failed]/before
func TestReconcile_RestartPass_RecordsTheDeathFromTheDecisionRead(t *testing.T) {
	scheme := makeScheme(t)
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
	}
	cached := failedEnginePod(isvc.Name, isvc.Namespace, 0)
	live := cached.DeepCopy()
	live.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "main",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Reason: "OOMKilled", ExitCode: 137,
		}},
	}}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc, cached).Build()
	apiServer := fake.NewClientBuilder().WithScheme(scheme).WithObjects(live).Build()
	counter := &listCountingReader{Reader: apiServer}
	deps := workloadtypes.Deps{Client: c, APIReader: counter}

	in := minimalInput(t)
	in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady},
	}
	in.MutateInstance = roundTripMutateInstance(c, isvc, workloadtypes.ComponentEngine)
	plan := minimalPlan()
	plan.RestartPolicy = workloadtypes.RestartPolicyRecreateInstance

	if _, err := workload.Reconcile(context.Background(), deps, in, plan, desiredRevisionForTest(t, c, in)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if counter.podListCalls != 1 {
		t.Errorf("Pod List calls = %d, want the one decision snapshot", counter.podListCalls)
	}
	s := instanceStatusByIndex(c, isvc, v1beta1.EngineComponent, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceRestarting {
		t.Fatalf("index 0 must flip to Restarting; got %+v", s)
	}
	if s.LastFailure == nil {
		t.Fatalf("LastFailure: nil, want the exit the API server held when the repair opened")
	}
	if s.LastFailure.PodName != cached.Name || s.LastFailure.ContainerName != "main" {
		t.Errorf("LastFailure names %s/%s, want %s/main", s.LastFailure.PodName, s.LastFailure.ContainerName, cached.Name)
	}
	if s.LastFailure.Reason != "OOMKilled" || s.LastFailure.ExitCode == nil || *s.LastFailure.ExitCode != 137 {
		t.Errorf("LastFailure = %+v, want OOMKilled exit 137", s.LastFailure)
	}
}

// An in-flight Restart owns its existing Instance, but it must not prevent
// unrelated absent indices from beginning their Create lifecycle.
func TestReconcile_ScaleUpDuringRestart_CreatesFreshIndices(t *testing.T) {
	name := "scale-during-restart"
	targetName := name + "-engine-target"
	f := newRestartScaleTestFixture(t, name, 3, false, workloadtypes.InstanceStatus{
		Index: 0, Incarnation: 2, Phase: workloadtypes.InstancePhaseRestarting,
		RunningRevision: targetName,
		Operation: &workloadtypes.InstanceOperation{
			ID: "restart-0", Type: workloadtypes.InstanceOperationRestart, Step: "Drain",
		},
	}, []workloadtypes.RunnerPlan{{Name: "default", Size: 1}})

	result, err := workload.Reconcile(context.Background(), workloadtypes.Deps{
		Client: f.client, APIReader: f.client, Expectations: workloadtypes.NewExpectations(),
	}, f.input, f.plan, f.target)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatalf("an in-flight restart must schedule another pass; got %+v", result)
	}

	names := podNameSet(t, f.client, f.isvc.Namespace)
	for idx := int32(0); idx < 3; idx++ {
		name := query.PodName(f.isvc.Name, workloadtypes.ComponentEngine, idx, "default", 0)
		if !names[name] {
			t.Errorf("expected pod %q to be materialized in the restart pass; got %v", name, names)
		}
	}
	s0 := instanceStatusByIndex(f.client, f.isvc, v1beta1.EngineComponent, 0)
	if s0 == nil || s0.Phase != v1beta1.OMENativeInstanceRestarting || s0.Operation == nil ||
		s0.Operation.Type != v1beta1.InstanceOperationRestart {
		t.Errorf("restart-owned index 0 must remain Restarting with its Restart operation; got %+v", s0)
	}
	for _, idx := range []int32{1, 2} {
		s := instanceStatusByIndex(f.client, f.isvc, v1beta1.EngineComponent, idx)
		if s == nil || s.Phase != v1beta1.OMENativeInstanceCreating || s.Operation == nil ||
			s.Operation.Type != v1beta1.InstanceOperationCreate {
			t.Errorf("fresh index %d must begin a Create operation; got %+v", idx, s)
		}
	}
}

// A committed partial gang is eligible for Restart even though the reconcile's
// observation still describes it as Create-owned. Once Restart takes ownership,
// the fresh-index Create pass must exclude that index while creating an
// unrelated absent index.
func TestReconcile_ScaleUpDuringRestart_ExcludesRestartSelectedCreateOwner(t *testing.T) {
	name := "scale-partial-gang"
	targetName := name + "-engine-target"
	leader := enginePod(name, "prod", 0)
	leader.Name = query.PodName(name, workloadtypes.ComponentEngine, 0, "leader", 0)
	leader.Labels[query.LabelRunner] = "leader"
	f := newRestartScaleTestFixture(t, name, 2, false, workloadtypes.InstanceStatus{
		Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseCreating, PodCount: 1,
		RunningRevision: targetName, TargetRevision: targetName,
		Operation: &workloadtypes.InstanceOperation{
			ID: "create-0", Type: workloadtypes.InstanceOperationCreate, Step: "CreatePods",
			TargetRevision: targetName,
		},
	}, []workloadtypes.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}, leader)

	result, err := workload.Reconcile(context.Background(), workloadtypes.Deps{
		Client: f.client, APIReader: f.client, Expectations: workloadtypes.NewExpectations(),
	}, f.input, f.plan, f.target)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatalf("the partial-gang restart must schedule another pass; got %+v", result)
	}

	s0 := instanceStatusByIndex(f.client, f.isvc, v1beta1.EngineComponent, 0)
	if s0 == nil || s0.Phase != v1beta1.OMENativeInstanceRestarting || s0.Incarnation != 2 ||
		s0.Operation == nil || s0.Operation.Type != v1beta1.InstanceOperationRestart {
		t.Fatalf("index 0 must remain owned by Restart at incarnation 2; got %+v", s0)
	}
	s1 := instanceStatusByIndex(f.client, f.isvc, v1beta1.EngineComponent, 1)
	if s1 == nil || s1.Phase != v1beta1.OMENativeInstanceCreating || s1.Operation == nil ||
		s1.Operation.Type != v1beta1.InstanceOperationCreate {
		t.Errorf("unrelated absent index 1 must begin a Create operation; got %+v", s1)
	}

	names := podNameSet(t, f.client, f.isvc.Namespace)
	for _, runner := range []string{"leader", "worker"} {
		freshName := query.PodName(f.isvc.Name, workloadtypes.ComponentEngine, 1, runner, 0)
		if !names[freshName] {
			t.Errorf("expected fresh-index pod %q; got %v", freshName, names)
		}
		restartName := query.PodName(f.isvc.Name, workloadtypes.ComponentEngine, 0, runner, 0)
		if names[restartName] {
			t.Errorf("restart-selected index 0 must not be recreated from the stale Create observation; found %q in %v", restartName, names)
		}
	}
}

// A standard pause permits an existing Restart to advance, but it continues to
// prohibit Create work for absent desired indices.
func TestReconcile_PausedRestart_DoesNotCreateFreshIndices(t *testing.T) {
	name := "paused-restart"
	targetName := name + "-engine-target"
	f := newRestartScaleTestFixture(t, name, 2, true, workloadtypes.InstanceStatus{
		Index: 0, Incarnation: 2, Phase: workloadtypes.InstancePhaseRestarting,
		RunningRevision: targetName,
		Operation: &workloadtypes.InstanceOperation{
			ID: "restart-0", Type: workloadtypes.InstanceOperationRestart, Step: "Drain",
		},
	}, []workloadtypes.RunnerPlan{{Name: "default", Size: 1}})

	result, err := workload.Reconcile(context.Background(), workloadtypes.Deps{
		Client: f.client, APIReader: f.client, Expectations: workloadtypes.NewExpectations(),
	}, f.input, f.plan, f.target)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatalf("the permitted restart must schedule another pass; got %+v", result)
	}

	names := podNameSet(t, f.client, f.isvc.Namespace)
	restartName := query.PodName(f.isvc.Name, workloadtypes.ComponentEngine, 0, "default", 0)
	if !names[restartName] {
		t.Errorf("paused reconcile must still advance the existing restart; got %v", names)
	}
	freshName := query.PodName(f.isvc.Name, workloadtypes.ComponentEngine, 1, "default", 0)
	if names[freshName] {
		t.Errorf("paused reconcile must not materialize absent index 1; got %v", names)
	}
	if s := instanceStatusByIndex(f.client, f.isvc, v1beta1.EngineComponent, 1); s != nil {
		t.Errorf("paused reconcile must not allocate status for absent index 1; got %+v", s)
	}
}

const (
	repairBesideRollPrior  = "llama-70b-engine-priorrev"
	repairBesideRollTarget = "llama-70b-engine-newtarget"
)

// repairBesideRollRows are Instance 0 at Step=Surge on its way to the
// target and Instance 1 rebuilding on the target under an open repair.
func repairBesideRollRows(now time.Time) []workloadtypes.InstanceStatus {
	return []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseUpdating, RunningRevision: repairBesideRollPrior,
			TargetRevision: repairBesideRollTarget, PodCount: 2, ServingPodCount: 1,
			Operation: &workloadtypes.InstanceOperation{
				ID: "update-0", Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge,
				TargetRevision: repairBesideRollTarget, Strategy: workloadtypes.UpdateStrategySurgeThenDrain,
				StartedAt: metav1.NewTime(now.Add(-40 * time.Minute)), LastProgressAt: metav1.NewTime(now.Add(-40 * time.Minute)),
				Deadline: metav1.NewTime(now.Add(time.Hour)),
			}},
		repairBesideRollRepairRow(now),
	}
}

func repairBesideRollRepairRow(now time.Time) workloadtypes.InstanceStatus {
	return workloadtypes.InstanceStatus{
		Index: 1, Incarnation: 2, Phase: workloadtypes.InstancePhaseRestarting, RunningRevision: repairBesideRollTarget,
		Operation: &workloadtypes.InstanceOperation{
			ID: "restart-1", Type: workloadtypes.InstanceOperationRestart, Step: workloadtypes.RestartStepDrain,
			StartedAt: metav1.NewTime(now.Add(-30 * time.Minute)), LastProgressAt: metav1.NewTime(now.Add(-30 * time.Minute)),
		},
	}
}

// repairBesideRollRebuiltPod is the repair's rebuilt pod, created at the
// bumped incarnation and still Pending: nothing has started in it.
func repairBesideRollRebuiltPod(now time.Time) *corev1.Pod {
	pod := liveEnginePod("llama-70b", "prod", 1, 0, "newtarget", now.Add(-30*time.Minute))
	pod.Labels[query.LabelInstanceIncarnation] = "2"
	return pod
}

// repairBesideRollFixture is the Component the two rows describe, with
// Instance 0's source serving and the replacement and rebuilt pods given.
func repairBesideRollFixture(t *testing.T, now time.Time, maxSurge, maxUnavailable int, rows []workloadtypes.InstanceStatus, pods ...*corev1.Pod) *terminatingSurgeFixture {
	t.Helper()
	planned := make([]int32, 0, len(rows))
	for _, row := range rows {
		planned = append(planned, row.Index)
	}
	f := newTerminatingSurgeFixture(t, rows, planned, []int32{0}, pods...)
	f.in.DesiredSpec.Replicas = int32(len(rows))
	f.plan.Replicas = int32(len(rows))
	f.plan.RestartPolicy = workloadtypes.RestartPolicyRecreateInstance
	f.plan.UpdateStrategy.RollingUpdate = &workloadtypes.RollingUpdate{MaxSurge: intOrStringInt(maxSurge), MaxUnavailable: intOrStringInt(maxUnavailable)}
	for i := range f.plan.Instances {
		if row := f.in.ObservedState.Instance(f.plan.Instances[i].Index); row != nil {
			f.plan.Instances[i].Incarnation = row.Incarnation
		}
	}
	f.in.DrainHolds = &workloadtypes.DrainHolds{}
	return f
}

// An open repair whose rebuilt pod has not started consumes the pass, and
// the update attempts already in flight on other Instances still advance
// in it, under the rules a full pass applies: a ContainersReady
// replacement gets its serving gate, one past the promote bar takes its
// source out of rotation, and an Instance rebuilding on the target holds
// the floor like any rolled Instance that does not serve it.
//
// Cells: instance/Update/Surge/pod.containersReady[target]/before
func TestReconcile_RepairInFlight_UpdateAttemptsInFlightAdvance(t *testing.T) {
	cases := []struct {
		name string
		// promotable has the replacement Ready and serving since before the
		// pass, past the promote bar; otherwise it is ContainersReady only.
		promotable     bool
		maxUnavailable int
		wantStep       string
		wantSourceOut  bool
		wantFloorHold  bool
	}{
		{name: "a ContainersReady replacement gets its serving gate", wantStep: workloadtypes.UpdateStepSurge},
		{name: "a replacement past the promote bar takes its source out of rotation", promotable: true, maxUnavailable: 1,
			wantStep: workloadtypes.UpdateStepSurgeDrain, wantSourceOut: true},
		{name: "the Instance under repair holds the floor and the source stays in rotation", promotable: true,
			wantStep: workloadtypes.UpdateStepSurge, wantFloorHold: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			replacement := liveEnginePod("llama-70b", "prod", 0, 1, "newtarget", now.Add(-40*time.Minute))
			replacement.Status.Phase = corev1.PodRunning
			replacement.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name: constants.MainContainerName, Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now.Add(-30 * time.Minute))}},
			}}
			replacement.Status.Conditions = []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(now.Add(-10 * time.Minute))},
				{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: "ReadinessGatesNotReady", LastTransitionTime: metav1.NewTime(now.Add(-10 * time.Minute))},
			}
			if tc.promotable {
				servingSince(replacement, now.Add(-4*time.Minute))
			}
			rebuilt := repairBesideRollRebuiltPod(now)
			f := repairBesideRollFixture(t, now, 1, tc.maxUnavailable, repairBesideRollRows(now), replacement, rebuilt)
			var asked [][]string
			f.in.DrainGate = func(sourcePods []string) (bool, workloadtypes.RolloutHoldGate, string) {
				asked = append(asked, sourcePods)
				return true, "", ""
			}

			if res := f.pass(); res.RequeueAfter == 0 && !res.Requeue { //nolint:staticcheck // the bare backoff has no non-deprecated spelling
				t.Fatalf("a pass with a repair and an update in flight must ask for another; got %+v", res)
			}

			read := func(pod *corev1.Pod) *corev1.Pod {
				t.Helper()
				stored := &corev1.Pod{}
				if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(pod), stored); err != nil {
					t.Fatalf("get %s: %v", pod.Name, err)
				}
				return stored
			}
			if !podreadiness.IsServing(read(replacement)) {
				t.Fatalf("the ContainersReady replacement %s must carry %s while Instance 1's repair is open", replacement.Name, query.ServingConditionType)
			}
			if row := f.in.ObservedState.Instance(0); row == nil || row.Operation == nil || row.Operation.Step != tc.wantStep {
				t.Fatalf("Instance 0 must be at Step=%s, got %+v", tc.wantStep, row)
			}
			// A drained source is deleted in the pass that drains it.
			source := &corev1.Pod{}
			err := f.c.Get(context.Background(), client.ObjectKeyFromObject(servingEnginePod(0)), source)
			if err != nil && !apierrors.IsNotFound(err) {
				t.Fatalf("get the source: %v", err)
			}
			if sourceOut := err != nil || !podreadiness.IsServing(source); sourceOut != tc.wantSourceOut {
				t.Fatalf("source out of rotation = %v, want %v", sourceOut, tc.wantSourceOut)
			}
			if tc.wantSourceOut && len(asked) != 1 {
				t.Fatalf("the drain gate must be consulted once with the source, got %v", asked)
			}
			if tc.wantFloorHold {
				if len(asked) != 0 {
					t.Fatalf("the drain gate was consulted below the floor: %v", asked)
				}
				hold := f.lastHold()
				if hold == nil || hold.Gate != workloadtypes.RolloutHoldGateBudget || !strings.Contains(hold.Reason, "no source leaves rotation") || !holdNamesInstance(hold, 1) {
					t.Fatalf("the Component must report the floor's Budget hold naming Instance 1, got %+v", hold)
				}
			}
			if row := f.in.ObservedState.Instance(1); row == nil || row.Phase != workloadtypes.InstancePhaseRestarting || row.Incarnation != 2 {
				t.Fatalf("Instance 1's repair must stay open at incarnation 2, got %+v", row)
			}
			if pod := read(rebuilt); podreadiness.IsServing(pod) {
				t.Fatalf("the repair's rebuilt pod %s must not serve before it starts", pod.Name)
			}
		})
	}
}

// A pass an open repair consumes begins no update: the fresh start the
// budget would admit on a full pass, as the control shows, waits until no
// repair consumes the pass.
func TestReconcile_RepairInFlight_StartsNoFreshUpdate(t *testing.T) {
	for _, tc := range []struct {
		name      string
		repairing bool
	}{
		{name: "control: no repair open, the start opens"},
		{name: "a repair open, no start opens", repairing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			rows := []workloadtypes.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady, RunningRevision: repairBesideRollPrior,
					ReadySince: &metav1.Time{Time: now.Add(-time.Hour)}, PodCount: 1, ServingPodCount: 1},
			}
			var pod1 *corev1.Pod
			if tc.repairing {
				rows = append(rows, repairBesideRollRepairRow(now))
				pod1 = repairBesideRollRebuiltPod(now)
			} else {
				rows = append(rows, workloadtypes.InstanceStatus{Index: 1, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady,
					RunningRevision: repairBesideRollTarget, ReadySince: &metav1.Time{Time: now.Add(-time.Hour)}, PodCount: 1, ServingPodCount: 1})
				pod1 = servingEnginePod(1)
				pod1.Labels[query.LabelRevisionHash] = "newtarget"
			}
			f := repairBesideRollFixture(t, now, 2, 1, rows, pod1)

			f.pass()

			row := f.in.ObservedState.Instance(0)
			started := row != nil && row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationUpdate
			replacement := query.PodName("llama-70b", workloadtypes.ComponentEngine, 0, "default", 1)
			created := slices.Contains(f.listedPods(), replacement)
			if tc.repairing && (started || created) {
				t.Fatalf("a pass the repair consumed began an update on Instance 0: row %+v, pods %v", row, f.listedPods())
			}
			if !tc.repairing && (!started || !created) {
				t.Fatalf("the control pass must start the update on Instance 0: row %+v, pods %v", row, f.listedPods())
			}
		})
	}
}

// A wedge is a property of the revision, so every Ready Instance
// qualifies for the crash-loop repair in the same pass. For a pod set
// that still serves — a gang serving through its leader while a worker
// is wedged — the unavailability budget paces the repair: one opens per
// pass, and the repair already in flight keeps the next pass from
// opening a second.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoopRepair_PacedByUnavailabilityBudget(t *testing.T) {
	ctx := context.Background()
	one := intstr.FromInt32(1)
	in, plan, pods := gangCrashLoopFixture(t, 3, &one, 0, 1, 2)
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pods...).Build()
	store := installRepairStore(&in)
	deps := workloadtypes.Deps{Client: c, APIReader: c, Expectations: workloadtypes.NewExpectations()}

	if _, err := workload.Reconcile(ctx, deps, in, plan, crashLoopRepairTarget()); err != nil {
		t.Fatalf("first pass: %v", err)
	}
	if got := countRestarting(store, 3); got != 1 {
		t.Fatalf("repairs opened = %d, want 1 under a MaxUnavailable of 1", got)
	}

	// The admitted repair anchors the projection while it is in flight,
	// so the next pass opens none of its peers — whether or not the
	// first one finishes in that pass.
	store.sync(&in)
	if _, err := workload.Reconcile(ctx, deps, in, plan, crashLoopRepairTarget()); err != nil {
		t.Fatalf("second pass: %v", err)
	}
	for _, idx := range []int32{1, 2} {
		s := store.status(idx)
		if s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil {
			t.Fatalf("instance %d = %+v, want an untouched Ready row behind the in-flight repair", idx, s)
		}
	}
}

// An uncapped Component keeps the unpaced behavior: with no budget
// configured nothing bounds the repair.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoopRepair_UncappedRepairsEveryWedge(t *testing.T) {
	ctx := context.Background()
	in, plan, pods := crashLoopRepairFixture(t, 3, nil)
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pods...).Build()
	store := installRepairStore(&in)
	deps := workloadtypes.Deps{Client: c, APIReader: c, Expectations: workloadtypes.NewExpectations()}

	if _, err := workload.Reconcile(ctx, deps, in, plan, crashLoopRepairTarget()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := countRestarting(store, 3); got != 3 {
		t.Fatalf("repairs opened = %d, want 3 with no budget configured", got)
	}
}

// A crash-loop repair is never put to the cross-Component coordination
// gate. The gate counts a gang as serving only when every member is, so
// the parked member that makes the wedge already takes the Instance out
// of the gate's serving count: a gang whose worker is wedged while its
// leader serves is inside the gate's unavailability before its repair
// opens, and a consult would charge the repair for the outage it ends.
// The per-Component budget still decides it; with none configured, a
// gate that would deny everything holds nothing.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoopRepair_ServingGangIsNotPutToTheGate(t *testing.T) {
	ctx := context.Background()
	in, plan, pods := gangCrashLoopFixture(t, 2, nil, 0, 1)
	consults := 0
	in.UpdateGate = func(int32, string, workloadtypes.UpdateStrategyType, workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
		consults++
		return false, workloadtypes.RolloutHoldGateRatio, "peer Component is behind"
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pods...).Build()
	store := installRepairStore(&in)
	rec := record.NewFakeRecorder(16)
	deps := workloadtypes.Deps{Client: c, APIReader: c, Recorder: rec, Expectations: workloadtypes.NewExpectations()}

	result, err := workload.Reconcile(ctx, deps, in, plan, crashLoopRepairTarget())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := countRestarting(store, 2); got != 2 {
		t.Fatalf("repairs opened = %d, want 2: the gate already counts a gang with a wedged worker as unavailable, so its repair is not held behind its own outage", got)
	}
	if consults != 0 {
		t.Fatalf("gate consults = %d, want 0: a crash-loop repair is not put to the coordination gate", consults)
	}
	if result.RequeueAfter <= 0 {
		t.Errorf("result = %+v, want a requeue for the repairs in flight", result)
	}
	assertNoRepairHeld(t, rec)
}

// A repair that takes a serving pod offline stays budgeted: a gang whose
// leader serves while its worker is wedged is held under a budget of
// zero, and the hold is announced naming the budget.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoopRepair_ServingGangStaysBudgeted(t *testing.T) {
	ctx := context.Background()
	zero := intstr.FromInt32(0)
	in, plan, pods := gangCrashLoopFixture(t, 1, &zero, 0)
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pods...).Build()
	store := installRepairStore(&in)
	rec := record.NewFakeRecorder(16)
	deps := workloadtypes.Deps{Client: c, APIReader: c, Recorder: rec, Expectations: workloadtypes.NewExpectations()}

	result, err := workload.Reconcile(ctx, deps, in, plan, crashLoopRepairTarget())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := countRestarting(store, 1); got != 0 {
		t.Fatalf("repairs opened = %d, want 0: the leader still serves, so the rebuild takes a serving pod offline", got)
	}
	if result.RequeueAfter <= 0 {
		t.Errorf("result = %+v, want a requeue: nothing else will wake the held repair", result)
	}
	assertRepairHeld(t, rec, "unavailability budget 0")
}

// A repair of a pod set that serves nothing removes no serving capacity,
// so neither layer that paces capacity loss has a say: it is admitted
// without the per-Component unavailability budget — zero here, the
// lifecycle under which no serving pod may ever be taken offline — and
// without the coordination gate, which here answers as a rollout group's
// does while no run is open, holding every consult on the plan gate.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoopRepair_DarkPodSetIsAdmittedByNeitherLayer(t *testing.T) {
	ctx := context.Background()
	zero := intstr.FromInt32(0)
	in, plan, pods := crashLoopRepairFixture(t, 3, &zero)
	consults := 0
	in.UpdateGate = planHoldGate(&consults)
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pods...).Build()
	store := installRepairStore(&in)
	rec := record.NewFakeRecorder(16)
	deps := workloadtypes.Deps{Client: c, APIReader: c, Recorder: rec, Expectations: workloadtypes.NewExpectations()}

	result, err := workload.Reconcile(ctx, deps, in, plan, crashLoopRepairTarget())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := countRestarting(store, 3); got != 3 {
		t.Fatalf("repairs opened = %d, want 3: a pod set that serves nothing is admitted by neither the budget nor the gate", got)
	}
	if consults != 0 {
		t.Fatalf("gate consults = %d, want 0 for repairs that remove no serving capacity", consults)
	}
	if result.RequeueAfter <= 0 {
		t.Errorf("result = %+v, want a requeue for the repairs in flight", result)
	}
	assertNoRepairHeld(t, rec)
}

// A dark repair the pass opened is charged to neither layer. The gang at
// index 0 is wedged whole and repairs outside the budget; the gang at
// index 1 serves through its leader while its worker is wedged, and is
// admitted against a budget of one with nothing in flight ahead of it.
// Neither repair is put to the coordination gate: both gangs are already
// out of its serving count.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoopRepair_DarkRepairIsChargedToNeitherLayer(t *testing.T) {
	ctx := context.Background()
	one := intstr.FromInt32(1)
	in, plan, pods := gangCrashLoopFixture(t, 2, &one, 1)
	consults := 0
	in.UpdateGate = func(int32, string, workloadtypes.UpdateStrategyType, workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
		consults++
		return true, "", ""
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pods...).Build()
	store := installRepairStore(&in)
	rec := record.NewFakeRecorder(16)
	deps := workloadtypes.Deps{Client: c, APIReader: c, Recorder: rec, Expectations: workloadtypes.NewExpectations()}

	if _, err := workload.Reconcile(ctx, deps, in, plan, crashLoopRepairTarget()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := countRestarting(store, 2); got != 2 {
		t.Fatalf("repairs opened = %d, want both: the dark gang's repair must not spend the budget the serving gang's needs", got)
	}
	if consults != 0 {
		t.Fatalf("gate consults = %d, want 0: a crash-loop repair is not put to the coordination gate", consults)
	}
	assertNoRepairHeld(t, rec)
}

// TestReconcile_CrashLoopRepair_DarkRowOpensUnderTheRealGateStack puts the
// repair admission in front of the coordination package's own gate stack,
// read over the published InferenceReplica the way the adapter wires it.
// Asked about the dark row's recreate, the stack answers a hold either way:
// with no run open the plan gate holds every consult, and with a run open
// the unavailability gate counts the dark Instance once as unavailability
// already open and again as the start it is asked about. The repair takes
// nothing further offline, so it is not asked, nor is the per-Component
// budget — zero here: it opens, the serving peer is untouched, and no
// hold is announced.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoopRepair_DarkRowOpensUnderTheRealGateStack(t *testing.T) {
	for _, tc := range []struct {
		name    string
		runOpen bool
		heldBy  v1beta1.RolloutHoldGate
	}{
		{name: "no run open", runOpen: false, heldBy: v1beta1.RolloutHoldGatePlan},
		{name: "run open", runOpen: true, heldBy: v1beta1.RolloutHoldGateBudget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			zero := intstr.FromInt32(0)
			in, plan, pods := crashLoopRepairFixture(t, 2, &zero)
			pods[1] = servingEnginePod(1)
			isvc := groupedISVC(tc.runOpen)
			in.OwnerObject, in.EventTarget = isvc, isvc
			objects := append([]client.Object{isvc, publishedEngineReplica(in, 2, 1)}, pods...)
			c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(objects...).Build()
			gate := func(index int32, from string, strategy workloadtypes.UpdateStrategyType, inFlight workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
				allowed, held, reason := coordination.EvaluateInstanceUpdateGate(ctx, c, isvc, v1beta1.EngineComponent, &index, from, crashLoopRepairTarget(), nil, coordination.GroupDefaults{}, strategy, inFlight.Surge, inFlight.Unavailable, nil)
				return allowed, workloadtypes.RolloutHoldGate(held), reason
			}
			// The stack's own answer to the dark row's recreate is a hold,
			// which is why the admission must not ask it.
			if allowed, held, reason := gate(0, "", workloadtypes.UpdateStrategyRecreatePod, workloadtypes.InFlightStarts{}); allowed || held != workloadtypes.RolloutHoldGate(tc.heldBy) {
				t.Fatalf("gate stack asked about the dark row = (%v, %s, %q), want a %s hold", allowed, held, reason, tc.heldBy)
			}
			in.UpdateGate = gate
			store := installRepairStore(&in)
			rec := record.NewFakeRecorder(16)
			deps := workloadtypes.Deps{Client: c, APIReader: c, Recorder: rec, Expectations: workloadtypes.NewExpectations()}

			if _, err := workload.Reconcile(ctx, deps, in, plan, crashLoopRepairTarget()); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if s := store.status(0); s == nil || s.Phase != workloadtypes.InstancePhaseRestarting {
				t.Fatalf("instance 0 = %+v, want its repair open: a dark row is not put to the gate stack", s)
			}
			if s := store.status(1); s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil {
				t.Fatalf("instance 1 = %+v, want the serving peer untouched", s)
			}
			assertNoRepairHeld(t, rec)
		})
	}
}

// With the budget already spent by an in-flight update, every wedged
// gang whose leader still serves is denied and the pass opens nothing at
// all. That is the state with no watch event coming: the Component would
// sit wedged until an unrelated wake-up, so the pass requeues itself and
// reports the hold.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoopRepair_AllDeniedRequeuesAndReports(t *testing.T) {
	ctx := context.Background()
	one := intstr.FromInt32(1)
	in, plan, pods := gangCrashLoopFixture(t, 3, &one, 0, 1, 2)
	// Index 0 is mid-update rather than wedged, so it spends the budget
	// without being a restart selection of its own.
	in.ObservedState.InstanceStatuses[0].Phase = workloadtypes.InstancePhaseUpdating
	in.ObservedState.InstanceStatuses[0].Operation = &workloadtypes.InstanceOperation{
		ID: "update-0", Type: workloadtypes.InstanceOperationUpdate, Step: "InPlace",
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pods...).Build()
	store := installRepairStore(&in)
	rec := record.NewFakeRecorder(16)
	deps := workloadtypes.Deps{Client: c, APIReader: c, Recorder: rec, Expectations: workloadtypes.NewExpectations()}

	result, err := workload.Reconcile(ctx, deps, in, plan, crashLoopRepairTarget())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	for _, idx := range []int32{1, 2} {
		if s := store.status(idx); s == nil || s.Phase != workloadtypes.InstancePhaseReady {
			t.Fatalf("instance %d = %+v, want an untouched Ready row: the budget is spent", idx, s)
		}
	}
	if result.RequeueAfter <= 0 {
		t.Errorf("result = %+v, want a requeue: nothing else will wake the wedged Component", result)
	}
	assertRepairHeld(t, rec, "unavailability budget")
}

// TestRestartPass_IsolatesInstanceStatusWriteFailure: instance 0's status
// writes are rejected on every pass. Instance 1, selected in the same pass,
// must start and finish its restart regardless; each failing pass returns an
// error naming instance 0; once instance 0's writes succeed both converge.
func TestRestartPass_IsolatesInstanceStatusWriteFailure(t *testing.T) {
	h := newRestartHarness(t, 2)
	rejected := errors.New("status update rejected")
	h.mutateErr = map[int32]error{0: rejected}
	h.losePods(0, 1)

	_, err := h.stepResult()
	if err == nil {
		t.Fatal("the pass must fail while instance 0's status write is rejected")
	}
	if !errors.Is(err, rejected) {
		t.Fatalf("the returned error must wrap the rejected write; got %v", err)
	}
	if !strings.Contains(err.Error(), "restart instance 0") {
		t.Fatalf("the returned error must name instance 0; got %v", err)
	}
	if strings.Contains(err.Error(), "restart instance 1") {
		t.Fatalf("instance 1 did not fail and must not be reported; got %v", err)
	}
	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Incarnation != 1 || s.Operation != nil {
		t.Fatalf("instance 0 must be untouched while its writes are rejected; got %+v", s)
	}
	if pods := h.podsOf(0); len(pods) != 0 {
		t.Fatalf("instance 0 must not be recreated before its Restarting write lands; got %d pods", len(pods))
	}
	if s := h.instance(1); s == nil || s.Phase != workloadtypes.InstancePhaseRestarting ||
		s.Operation == nil || s.Operation.Type != workloadtypes.InstanceOperationRestart {
		t.Fatalf("instance 1 must start its restart in the same pass; got %+v", s)
	}
	if !h.atIncarnation(1, 2) {
		h.dumpState("after first failing pass")
		t.Fatalf("instance 1 must have its replacement pod at incarnation 2")
	}

	// Two more passes for instance 1's promote: one writes the serving gate
	// on the replacement, the next observes kubelet folding it into PodReady.
	for pass := 0; pass < 2; pass++ {
		_, err = h.stepResult()
		if err == nil || !strings.Contains(err.Error(), "restart instance 0") {
			t.Fatalf("the pass must keep failing on instance 0; got %v", err)
		}
	}
	if s := h.instance(1); s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || !h.atIncarnation(1, 2) {
		h.dumpState("after the failing passes")
		t.Fatalf("instance 1 must complete its restart while instance 0 keeps failing; got %+v", s)
	}
	if pods := h.podsOf(0); len(pods) != 0 {
		t.Fatalf("instance 0 must still be untouched; got %d pods", len(pods))
	}

	h.mutateErr = nil
	converged := h.run(10, func() bool {
		return h.allReady(2) && h.atIncarnation(0, 2) && h.atIncarnation(1, 2)
	})
	if !converged {
		h.dumpState("after instance 0's writes were accepted")
		t.Fatalf("both instances must converge once instance 0's writes succeed")
	}
}

// TestRestartPass_NoErrors_RequeuesAndCreatesFreshIndices pins the
// error-free contract of a multi-Instance restart pass: every selected
// Instance advances, the pass requeues at the restart interval, and a
// surge-free index added by a concurrent scale-up is materialized in the
// same pass instead of waiting behind the in-flight restarts.
func TestRestartPass_NoErrors_RequeuesAndCreatesFreshIndices(t *testing.T) {
	h := newRestartHarness(t, 2)
	h.losePods(0, 1)
	h.replicas = 3
	h.setTarget(h.revV1, goodImage)

	res, err := h.stepResult()
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.Requeue || res.RequeueAfter != testRequeueIntervals.Operation { //nolint:staticcheck // a configured cadence must not also set the bare flag
		t.Fatalf("the restart pass must requeue at the restart interval; got %+v", res)
	}

	// The same pass with no configured cadence still carries a wake-up:
	// a restart the pass opened has nothing in the cluster to announce
	// its next step, and a fresh create that asks for no wake of its own
	// must not erase it.
	unconfigured := newRestartHarness(t, 2)
	unconfigured.requeue = workloadtypes.RequeueIntervals{}
	unconfigured.losePods(0, 1)
	unconfigured.replicas = 3
	unconfigured.setTarget(unconfigured.revV1, goodImage)
	res, err = unconfigured.stepResult()
	if err != nil {
		t.Fatalf("Reconcile with no configured cadence: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("unconfigured cadence: got RequeueAfter %v want 0", res.RequeueAfter)
	}
	if !res.Requeue { //nolint:staticcheck // the bare backoff is what this asserts
		t.Fatalf("a restart pass with no cadence must still wake; got %+v", res)
	}
	for _, idx := range []int32{0, 1} {
		if s := h.instance(idx); s == nil || s.Phase != workloadtypes.InstancePhaseRestarting ||
			s.Operation == nil || s.Operation.Type != workloadtypes.InstanceOperationRestart {
			t.Fatalf("instance %d must be restarting; got %+v", idx, s)
		}
		if !h.atIncarnation(idx, 2) {
			h.dumpState("restart pass")
			t.Fatalf("instance %d must have its replacement pod at incarnation 2", idx)
		}
	}
	if s := h.instance(2); s == nil || s.Phase != workloadtypes.InstancePhaseCreating ||
		s.Operation == nil || s.Operation.Type != workloadtypes.InstanceOperationCreate {
		t.Fatalf("fresh index 2 must begin its Create in the restart pass; got %+v", s)
	}
	if pods := h.podsOf(2); len(pods) != 1 {
		t.Fatalf("fresh index 2 must be materialized in the restart pass; got %d pods", len(pods))
	}

	if !h.run(10, func() bool { return h.allReady(3) }) {
		h.dumpState("after scale-up during restart")
		t.Fatalf("restarted and fresh instances must all converge")
	}
}

// newRestartHarness is the recovery harness with n single-pod Instances
// under RestartPolicy=RecreateInstance, converged Ready on v1.
func newRestartHarness(t *testing.T, replicas int32) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, false)
	policy := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle = workloadtypes.Lifecycle{RestartPolicy: &policy}
	h.replicas = replicas
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.allReady(replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged on v1 for %d instances", replicas)
	}
	return h
}

// recoverySecondGate is the second readiness gate the gated stories declare
// on the template beside the serving gate: one another controller owns.
const recoverySecondGate corev1.PodConditionType = "example.com/load-balancer"

// newGatedRestartHarness is newRestartHarness with the template declaring
// recoverySecondGate, an attempt deadline short enough for a repair that
// cannot finish to meet it inside the story, and the multi-pod shape on
// request. The kubelet model satisfies the gate on the initial pods, so
// the Component converges Ready before the story acts.
func newGatedRestartHarness(t *testing.T, multiPod bool) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, multiPod)
	policy := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle = workloadtypes.Lifecycle{
		RestartPolicy:        &policy,
		InstanceReadyTimeout: &metav1.Duration{Duration: 6 * recoveryStepFloor},
	}
	h.readinessGate = recoverySecondGate
	h.revV1 = h.ensureRevision(h.podSpec(goodImage))
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 1) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 behind a second readiness gate")
	}
	return h
}

// A repaired pod comes up, passes its probes and receives the serving gate,
// but a second readiness gate it declares is never satisfied, so Ready
// never follows and the promote bar never clears. The Instance serves
// nothing, so the operation deadline is what ends the repair: Failed with
// the Restart preserved and the unsatisfied gate named. The gang form holds
// the gate on one member only.
//
// Cells: instance/Restart/Drain/pod.runningNotReady[source]/before, instance/Restart/Drain/timer.operationDeadline/before
func TestRestart_RebuiltPodGateWrittenButNeverReady_FailsAtTheDeadline(t *testing.T) {
	for _, tc := range []struct {
		name       string
		multiPod   bool
		heldRunner string
	}{
		{"single pod", false, ""},
		{"gang with one member never Ready", true, "worker"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newGatedRestartHarness(t, tc.multiPod)
			h.gateHeldSince = h.clk.Now()
			h.gateHeldRunner = tc.heldRunner
			h.losePods(0)

			// The shape under test: every held member of the rebuilt set is
			// ContainersReady with the serving gate written and Ready withheld.
			gateWrittenNeverReady := func() bool {
				held := 0
				for _, pod := range h.podsOf(0) {
					if !h.gateHeld(pod) {
						continue
					}
					held++
					if !podreadiness.IsContainersReady(pod) || !podreadiness.IsServing(pod) || podreadiness.IsPodReady(pod) {
						return false
					}
				}
				return held > 0
			}
			if !h.run(20, gateWrittenNeverReady) {
				h.dumpState("rebuild")
				t.Fatalf("the rebuilt pod never reached ContainersReady with the serving gate written and Ready withheld")
			}
			if !h.run(40, func() bool { return parkedRepair(h, 0) }) {
				h.dumpState("deadline")
				phase := workloadtypes.InstancePhase("")
				if s := h.instance(0); s != nil {
					phase = s.Phase
				}
				t.Fatalf("the repair outlived its deadline: the row stayed %q with the Instance serving nothing", phase)
			}
			got := h.instance(0)
			if got.LastFailure == nil || got.LastFailure.Reason != evidence.ReasonReadinessGateNotSatisfied {
				t.Fatalf("LastFailure: got %+v want reason %q", got.LastFailure, evidence.ReasonReadinessGateNotSatisfied)
			}
			if !strings.Contains(got.LastFailure.Message, string(recoverySecondGate)) {
				t.Errorf("LastFailure.Message: got %q want the gate %q named", got.LastFailure.Message, recoverySecondGate)
			}
			if tc.heldRunner != "" && !strings.Contains(got.LastFailure.PodName, tc.heldRunner) {
				t.Errorf("LastFailure.PodName: got %q want the %s member", got.LastFailure.PodName, tc.heldRunner)
			}
		})
	}
}

// TestReconcile_OffTargetCrash_RollsForwardAcrossTheMatrix is the
// closed-loop lock for the ownership rule, over every shape the engine
// alone can express: single-pod and leader+worker Instances, every update
// strategy, both restart policies, and the two forms a persistent crash
// takes plus a lost gang member. One Instance on v1 breaks while the
// target moves to the fixed revision. Whatever evidence the restart
// trigger holds — a crash loop, a runner restart after Ready, a member
// short — the fix lands on the broken Instance through the update pass:
// no repair is recorded, the roll stays inside its budget, and every
// Instance ends Ready on the fixed revision with pods on the fixed image.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-surge, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-inplace, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate, instance/Ready/pod.containerRestart/boundary@T-ready-surge, instance/Ready/pod.containerRestart/boundary@T-ready-inplace, instance/Ready/pod.containerRestart/boundary@T-ready-recreate, instance/Ready/pod.deleted[source]/boundary@T-ready-surge, instance/Ready/pod.deleted[source]/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-crashloop-restart, instance/Ready/spec.revision/boundary@T-ready-restart-crash, instance/Ready/spec.revision/boundary@T-ready-restart
func TestReconcile_OffTargetCrash_RollsForwardAcrossTheMatrix(t *testing.T) {
	const replicas = 3
	for _, gang := range []bool{false, true} {
		shape := "single"
		forms := []crashForm{crashAtStart, crashAfterUp}
		if gang {
			shape = "gang"
			forms = append(forms, gangMemberLost)
		}
		for _, sc := range offTargetStrategies {
			for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
				for _, form := range forms {
					t.Run(fmt.Sprintf("%s/%s/%s/%s", shape, sc.strategy, policy, form), func(t *testing.T) {
						h := offTargetCrashHarness(t, gang, sc.strategy, sc.surge, sc.unavail, policy, replicas)
						// The last Instance breaks: the roll reaches it last, so
						// the crash is observed on a Ready row with no operation
						// for as long as the roll takes to get there.
						victim := int32(replicas - 1)
						breakInstance(t, h, victim, gang, form)
						h.events = nil
						h.setTarget(h.revFixed, fixedImage)

						withinBudget := func() {
							if h.repairInFlight() {
								h.dumpState("repair opened")
								t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
							}
							sts := h.irStatuses()
							if sc.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
								if n := escalation.CurrentSurgeInFlight(sts); n > sc.surge {
									t.Fatalf("%d surges in flight, budget %d", n, sc.surge)
								}
							} else if n := escalation.CurrentUnavailableInFlight(sts); n > sc.unavail {
								t.Fatalf("%d Instances offline for the roll, budget %d", n, sc.unavail)
							}
						}
						if !h.runWithInvariant(80, func() bool { return h.settledOn(h.revFixed, replicas) }, withinBudget) {
							h.dumpState("after the bump")
							t.Fatalf("the Component never settled on the fixed revision with the broken Instance healed")
						}
						if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
							t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
						}
					})
				}
			}
		}
	}
}

// TestReconcile_OffTargetCrash_StartIsAdmittedLikeAnyOther pins the
// admission of the broken Instance's roll: it is a fresh start like its
// peers', paced by the same per-Component budget, and the coordination
// gate is consulted for it exactly as for a dark Failed row, which is not
// at all, under a surge as under a recreate: the crash-looping pod set
// serves nothing and the gate already counts the outage. The same gate
// stands in for a coordination group: every other start that opens is
// admitted through it.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-surge
func TestReconcile_OffTargetCrash_StartIsAdmittedLikeAnyOther(t *testing.T) {
	const replicas = 3
	for _, sc := range offTargetStrategies[:2] {
		t.Run(string(sc.strategy), func(t *testing.T) {
			h := offTargetCrashHarness(t, false, sc.strategy, sc.surge, sc.unavail, workloadtypes.RestartPolicyNone, replicas)
			consults := 0
			h.gate = func(_ int32, _ string, strategy workloadtypes.UpdateStrategyType, _ workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
				if strategy != sc.strategy {
					t.Errorf("gate consulted with mechanism %q, want %q", strategy, sc.strategy)
				}
				consults++
				return true, "", ""
			}
			breakInstance(t, h, replicas-1, false, crashAtStart)
			h.setTarget(h.revFixed, fixedImage)
			if !h.run(80, func() bool { return h.settledOn(h.revFixed, replicas) }) {
				h.dumpState("after the bump")
				t.Fatalf("the Component never settled on the fixed revision")
			}
			// The broken Instance serves nothing: its start opens no new
			// unavailability and skips the consult, whatever adds or
			// removes its pods.
			want := replicas - 1
			if consults != want {
				t.Fatalf("gate consults = %d, want %d", consults, want)
			}
		})
	}
}

// assertNoRepairHeld drains the recorder and fails on any RepairHeld
// warning: the repairs of this pass were owed no hold.
func assertNoRepairHeld(t *testing.T, rec *record.FakeRecorder) {
	t.Helper()
	for {
		select {
		case e := <-rec.Events:
			if strings.Contains(e, string(workloadtypes.EventReasonRepairHeld)) {
				t.Fatalf("a repair was announced held: %q", e)
			}
			continue
		default:
		}
		break
	}
}

// groupedISVC is the owner the repair fixtures reconcile under, listed in
// a blueGreen rollout group; withRun pins that group as the active run.
func groupedISVC(withRun bool) *v1beta1.InferenceService {
	group := v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		BlueGreen:  &v1beta1.GroupBlueGreen{},
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
		Spec:       v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{group}}},
	}
	if withRun {
		isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
			RunID:    "run-1",
			OpenedAt: metav1.Now(),
			Plan:     v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Source: v1beta1.RolloutPlanSourceInline, Group: group}}},
		}}
	}
	return isvc
}

// TestReconcile_OffTargetCrash_GangStartIsExemptFromTheCoordinationGate
// pins the gate exemption on the gang shape. A gang serves through its
// leader: with the leader wedged the Instance is already out of the
// coordination gate's serving count, whatever the workers report, so the
// roll's drain-first start on it opens no new unavailability and must skip
// the gate consult. Consulting it would count the Instance's own outage a
// second time, and under maxUnavailable=1 the gate would deny the only
// start that can end the outage on every pass.
//
// The healthy Instance rolls first, so the wedged one is reached with the
// roll's own budget free and the gate as the only layer left to answer to.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-inplace
func TestReconcile_OffTargetCrash_GangStartIsExemptFromTheCoordinationGate(t *testing.T) {
	const replicas = 2
	for _, sc := range offTargetStrategies[1:] {
		for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
			t.Run(fmt.Sprintf("%s/%s", sc.strategy, policy), func(t *testing.T) {
				h := offTargetCrashHarness(t, true, sc.strategy, sc.surge, sc.unavail, policy, replicas)
				consults := 0
				h.gate = coordinationUnavailabilityGate(h, replicas, sc.unavail, &consults)
				h.events = nil
				h.setTarget(h.revFixed, fixedImage)
				h.step()
				if first := h.instance(0); first == nil || first.Phase != workloadtypes.InstancePhaseUpdating {
					h.dumpState("after the bump")
					t.Fatalf("instance 0 = %+v, want the healthy Instance rolling first", first)
				}
				victim := int32(replicas - 1)
				breakInstance(t, h, victim, true, crashAtStart)

				withinBudget := func() {
					if h.repairInFlight() {
						h.dumpState("repair opened")
						t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
					}
					if n := escalation.CurrentUnavailableInFlight(h.irStatuses()); n > sc.unavail {
						t.Fatalf("%d Instances offline for the roll, budget %d", n, sc.unavail)
					}
				}
				if !h.runWithInvariant(80, func() bool { return h.settledOn(h.revFixed, replicas) }, withinBudget) {
					h.dumpState("after the bump")
					t.Fatalf("the Component never settled on the fixed revision: the wedged gang was held behind its own outage")
				}
				if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
					t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
				}
				// Only the healthy Instance's start was anything the gate
				// had to pace.
				if consults != replicas-1 {
					t.Fatalf("gate consults = %d, want %d: the wedged gang serves nothing and skips the consult", consults, replicas-1)
				}
			})
		}
	}
}

// A repair that parked at Failed — its rebuilt pods wedged past the
// stuck-pod grace or the attempt deadline — has two exits of its own, and
// the stories below drive each of them end to end through Reconcile: the
// set coming up on its own resumes the promote, and a set that stays
// wedged is rebuilt again on the operator's retry ladder until it heals
// or the ladder is spent.

// eventCount is how many of the events recorded so far carry reason.
func eventCount(h *recoveryHarness, reason string) int {
	n := 0
	for _, e := range h.events {
		if strings.Contains(e, reason) {
			n++
		}
	}
	return n
}

// The rebuilt set comes up on its own — the kubelet's retry succeeds once
// the missing ConfigMap key is back — and the parked repair finishes with
// its promote: serving gate written, Ready on the running revision, the
// incarnation the pods already carry, no operator action. The ladder is
// not consulted, so an unconfigured one changes nothing here.
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Restart/Drain/pod.containersReady[source]/after@T-restart-stuck, instance/Restart/Drain/pod.containersReady[source]/after@T-restart-stuckgrace
func TestSpentRepair_RebuiltSetComesUp_ResumesThePromote(t *testing.T) {
	for _, tc := range []struct {
		name   string
		ladder *workloadtypes.RetryPolicy
	}{
		{"ladder configured", retryLadder(3, 2*time.Minute)},
		{"ladder unconfigured", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRestartHarness(t, 1)
			h.retryPolicy = tc.ladder
			parkRepair(t, h, "CreateContainerConfigError", false)
			parked := h.instance(0)

			h.clearWedge()
			if !h.run(20, func() bool { return servingReady(h, 0, 1) }) {
				h.dumpState("resume")
				t.Fatalf("the healed set was never promoted")
			}
			got := h.instance(0)
			if got.Incarnation != parked.Incarnation {
				t.Errorf("incarnation = %d, want %d: a set that came up is promoted, not rebuilt", got.Incarnation, parked.Incarnation)
			}
			if got.RunningRevision != h.revV1.Name {
				t.Errorf("running revision = %q, want %q", got.RunningRevision, h.revV1.Name)
			}
		})
	}
}

// A rebuilt set parked in a crash loop stays wedged even after the cause
// is gone — the pods cannot recover in place — so the parked repair
// re-arms on the ladder: not before the configured delay from the
// recorded failure, then as a whole rebuild at the next incarnation,
// which heals.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestSpentRepair_CrashLoopSet_ReArmsOnTheLadderAndHeals(t *testing.T) {
	h := newRestartHarness(t, 1)
	h.retryPolicy = retryLadder(3, 2*time.Minute)
	parkRepair(t, h, "CrashLoopBackOff", true)
	parked := h.instance(0)
	anchor := parked.LastFailure.Time.Time
	notBefore := anchor.Add(2 * time.Minute)

	// The cause clears at once; the parked pod stays wedged regardless.
	h.clearWedge()
	healed := h.runWithInvariant(40,
		func() bool { return servingReady(h, 0, 1) },
		func() {
			if h.clk.Now().Before(notBefore) && !parkedRepair(h, 0) {
				h.dumpState("early re-arm")
				t.Fatalf("the repair re-armed at %v, before the ladder's first delay elapsed at %v", h.clk.Now(), notBefore)
			}
		})
	if !healed {
		h.dumpState("re-arm")
		t.Fatalf("the re-armed repair never healed")
	}
	got := h.instance(0)
	if got.Incarnation != parked.Incarnation+1 {
		t.Errorf("incarnation = %d, want %d: one rebuild on the ladder", got.Incarnation, parked.Incarnation+1)
	}
}

// A gang whose members are all alive but crash-looping has no member to
// lose, so only the ladder rebuilds it; the rebuild is the whole gang.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestSpentRepair_Gang_AllMembersWedged_ReArmsOnTheLadder(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.retryPolicy = retryLadder(3, time.Minute)
	h.driveToReadyOnV1()
	parkRepair(t, h, "CrashLoopBackOff", true)
	parked := h.instance(0)
	if pods := h.podsOf(0); len(pods) != 2 {
		t.Fatalf("parked gang has %d pods, want both members present and wedged", len(pods))
	}

	h.clearWedge()
	if !h.run(40, func() bool { return servingReady(h, 0, 2) }) {
		h.dumpState("gang re-arm")
		t.Fatalf("the re-armed gang never healed")
	}
	if got := h.instance(0); got.Incarnation != parked.Incarnation+1 {
		t.Errorf("incarnation = %d, want %d", got.Incarnation, parked.Incarnation+1)
	}
}

// Under RestartPolicy=None the only repair is the crash-loop one, and its
// parked attempt re-arms the same way: the policy governs whether a repair
// starts, not whether one that started may try again.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestSpentRepair_CrashLoopRepairUnderPolicyNone_ReArmsOnTheLadder(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.retryPolicy = retryLadder(3, time.Minute)
	h.driveToReadyOnV1()

	// The running pod crash-loops, and so does every rebuild while the
	// cause stands.
	h.armWedge("CrashLoopBackOff", true)
	h.wedgeLivePods("CrashLoopBackOff")
	if !h.run(40, func() bool { return parkedRepair(h, 0) }) {
		h.dumpState("crash-loop park")
		t.Fatalf("the crash-loop repair never parked at Failed")
	}
	parked := h.instance(0)

	h.clearWedge()
	if !h.run(40, func() bool { return servingReady(h, 0, 1) }) {
		h.dumpState("crash-loop re-arm")
		t.Fatalf("the re-armed crash-loop repair never healed")
	}
	if got := h.instance(0); got.Incarnation != parked.Incarnation+1 {
		t.Errorf("incarnation = %d, want %d", got.Incarnation, parked.Incarnation+1)
	}
}

// A cause that never clears spends the ladder: each re-arm rebuilds once
// more, and after maxAttempts the row parks for good — no further
// incarnation, one RepairRetriesExhausted warning — until an operator
// resets it or publishes a corrected revision.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestSpentRepair_NeverHeals_ParksAfterTheLadderIsSpent(t *testing.T) {
	h := newRestartHarness(t, 1)
	h.retryPolicy = retryLadder(2, 30*time.Second)
	h.recorder = record.NewFakeRecorder(64)
	parkRepair(t, h, "CrashLoopBackOff", true)
	first := h.instance(0).Incarnation

	spent := func() bool {
		s := h.instance(0)
		return parkedRepair(h, 0) && s.Operation.RetryCount == 2
	}
	if !h.run(60, spent) {
		h.dumpState("ladder")
		t.Fatalf("the ladder was never spent")
	}
	final := h.instance(0)
	if final.Incarnation != first+2 {
		t.Errorf("incarnation = %d, want %d: one rebuild per re-arm", final.Incarnation, first+2)
	}
	h.settle(20)
	if got := h.instance(0); !parkedRepair(h, 0) || got.Incarnation != final.Incarnation {
		h.dumpState("parked for good")
		t.Fatalf("the spent ladder re-armed again: %+v", got)
	}
	if n := eventCount(h, string(workloadtypes.EventReasonRepairRetriesExhausted)); n != 1 {
		t.Errorf("RepairRetriesExhausted events = %d, want exactly 1", n)
	}
}

// No ladder configured is the fail-safe: a crash-looping set stays
// parked, with no rebuild and no attempt counted, until an operator acts.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestSpentRepair_NoLadder_StaysParked(t *testing.T) {
	h := newRestartHarness(t, 1)
	h.retryPolicy = nil
	h.recorder = record.NewFakeRecorder(64)
	parkRepair(t, h, "CrashLoopBackOff", true)
	parked := h.instance(0)

	h.settle(40)
	got := h.instance(0)
	if !parkedRepair(h, 0) || got.Incarnation != parked.Incarnation || got.Operation.RetryCount != 0 {
		h.dumpState("unconfigured")
		t.Fatalf("an unconfigured ladder must leave the repair parked as it was: %+v", got)
	}
	if n := eventCount(h, string(workloadtypes.EventReasonRepairRetriesExhausted)); n != 0 {
		t.Errorf("RepairRetriesExhausted events = %d, want none: there is no ladder to exhaust", n)
	}
}

// A repair parked on a cause the kubelet retries in place — a ConfigMap
// key the container cannot find, an image it cannot pull — owes no
// re-arm: a fresh pod set would wedge on the same cause. Past the
// ladder's first delay and past its whole span the row stays Failed with
// its reason, the wedged pods stay where the kubelet retries them, no
// Restarting stamp lands, and the status says once what the park waits
// for. The recovery is the kubelet's: with the key or image back the
// parked pods start, and the repair resumes its promote on the pods it
// already has, single pod and gang alike.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before, instance/Failed/pod.containersReady[source]/before
func TestSpentRepair_KubeletRetriedCause_WaitsForTheFixWithoutReArm(t *testing.T) {
	const note = "waiting for the configuration or image the pod needs; the kubelet retries in place"
	for _, tc := range []struct {
		name   string
		reason string
		gang   bool
	}{
		{"single pod/CreateContainerConfigError", "CreateContainerConfigError", false},
		{"single pod/ImagePullBackOff", "ImagePullBackOff", false},
		{"gang/CreateContainerConfigError", "CreateContainerConfigError", true},
		{"gang/ImagePullBackOff", "ImagePullBackOff", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var h *recoveryHarness
			pods := 1
			if tc.gang {
				h = newRecoveryHarness(t, true)
				h.retryPolicy = retryLadder(3, time.Minute)
				h.recorder = record.NewFakeRecorder(256)
				h.driveToReadyOnV1()
				pods = 2
			} else {
				h = newRestartHarness(t, 1)
				h.retryPolicy = retryLadder(3, time.Minute)
				h.recorder = record.NewFakeRecorder(256)
			}
			// The wedge is not sticky: the kubelet retries the parked pods
			// in place once the cause is gone.
			parkRepair(t, h, tc.reason, false)
			parked := h.instance(0)
			parkedPods := podKeys(h.podsOf(0))
			if len(h.podsOf(0)) != pods {
				t.Fatalf("parked set has %d pods, want %d present and wedged", len(h.podsOf(0)), pods)
			}
			restarts := eventCount(h, string(workloadtypes.EventReasonRestartTriggered))

			// Every rung of the configured ladder, and a little more.
			ladderSpan := time.Minute + 2*time.Minute + 4*time.Minute
			until := parked.LastFailure.Time.Add(ladderSpan + time.Minute)
			still := func() {
				got := h.instance(0)
				if !parkedRepair(h, 0) || got.Incarnation != parked.Incarnation || got.Operation.RetryCount != 0 {
					h.dumpState("re-arm")
					t.Fatalf("the park re-armed at %v: %+v", h.clk.Now(), got)
				}
				if got.LastFailure == nil || got.LastFailure.Reason != tc.reason {
					t.Fatalf("lastFailure = %+v, want the reason %s kept", got.LastFailure, tc.reason)
				}
				if keys := podKeys(h.podsOf(0)); keys != parkedPods {
					t.Fatalf("pods changed under the park: %s, want %s", keys, parkedPods)
				}
				if n := eventCount(h, string(workloadtypes.EventReasonRestartTriggered)); n != restarts {
					t.Fatalf("RestartTriggered events = %d, want %d: no re-arm", n, restarts)
				}
			}
			if !h.runWithInvariant(60, func() bool { return !h.clk.Now().Before(until) }, still) {
				t.Fatalf("the clock never reached the end of the ladder's span")
			}
			got := h.instance(0)
			if !strings.Contains(got.LastFailure.Message, note) {
				t.Errorf("lastFailure.message = %q, want it to say what the park waits for", got.LastFailure.Message)
			}
			if n := eventCount(h, string(workloadtypes.EventReasonRepairWaitingOnWorkload)); n != 1 {
				t.Errorf("RepairWaitingOnWorkload events = %d, want exactly 1", n)
			}
			if n := eventCount(h, string(workloadtypes.EventReasonRepairRetriesExhausted)); n != 0 {
				t.Errorf("RepairRetriesExhausted events = %d, want none: the ladder is not what holds the row", n)
			}

			// The key or image is back: the kubelet starts the parked pods.
			h.clearWedge()
			if !h.run(40, func() bool { return servingReady(h, 0, pods) }) {
				h.dumpState("resume")
				t.Fatalf("the Instance never returned to Ready once the cause was gone")
			}
			got = h.instance(0)
			if got.Incarnation != parked.Incarnation {
				t.Errorf("incarnation = %d, want %d: the pods that came up are promoted, not rebuilt", got.Incarnation, parked.Incarnation)
			}
			if got.RunningRevision != h.revV1.Name {
				t.Errorf("running revision = %q, want %q", got.RunningRevision, h.revV1.Name)
			}
			if keys := podKeys(h.podsOf(0)); keys != parkedPods {
				t.Errorf("pods after the heal = %s, want the parked set %s: no controller rebuild", keys, parkedPods)
			}
			if n := eventCount(h, string(workloadtypes.EventReasonRestartTriggered)); n != restarts {
				t.Errorf("RestartTriggered events = %d, want %d: the recovery is the kubelet's, not a re-arm", n, restarts)
			}
		})
	}
}

// A parked repair whose pod set is entirely gone or terminal has nothing
// left to resume or re-arm. The stories below drive its one exit end to
// end through Reconcile: the restart pass closes the spent operation and
// the Create pass rebuilds the row as the fresh start it now is, while a
// set that is still live keeps the park's own exits.

// spentRepairLossCases are the parks whose set may be lost: a crash loop
// with and without a ladder, and a cause the kubelet retries in place,
// which with no pod left has nothing to retry; each as a single pod and
// as a gang.
var spentRepairLossCases = []struct {
	name   string
	reason string
	ladder *workloadtypes.RetryPolicy
	gang   bool
}{
	{"single pod/crash loop/ladder configured", "CrashLoopBackOff", retryLadder(3, 2*time.Minute), false},
	{"single pod/crash loop/ladder unconfigured", "CrashLoopBackOff", nil, false},
	{"single pod/kubelet-retried cause/ladder configured", "ImagePullBackOff", retryLadder(3, 2*time.Minute), false},
	{"gang/crash loop/ladder configured", "CrashLoopBackOff", retryLadder(3, 2*time.Minute), true},
	{"gang/kubelet-retried cause/ladder configured", "ImagePullBackOff", retryLadder(3, 2*time.Minute), true},
}

// spentRepairExitPasses bounds the passes a closed park may take to serve
// again: the close, the recycle of a dead occupant, the create, the
// serving gate and the promote, with room for the pacing between them.
const spentRepairExitPasses = 12

// parkedRepairHarness is a converged Instance, single pod or gang, with
// its repair parked on reason: the shape every loss story starts from.
func parkedRepairHarness(t *testing.T, gang bool, reason string, ladder *workloadtypes.RetryPolicy, grace time.Duration) *recoveryHarness {
	t.Helper()
	var h *recoveryHarness
	if gang {
		h = newRecoveryHarness(t, true)
		h.retryPolicy = ladder
		h.recorder = record.NewFakeRecorder(256)
		h.podGrace = grace
		h.driveToReadyOnV1()
	} else {
		h = newRestartHarness(t, 1)
		h.retryPolicy = ladder
		h.recorder = record.NewFakeRecorder(256)
		h.podGrace = grace
	}
	parkRepair(t, h, reason, true)
	return h
}

// stillTerminating reports whether a pod of the Instance is still on its
// way out: deleted, with the object not yet gone.
func stillTerminating(h *recoveryHarness, idx int32) bool {
	for _, pod := range podObjectsOf(h, idx) {
		if pod.DeletionTimestamp != nil {
			return true
		}
	}
	return false
}

// assertFreshStartServes runs the passes a closed park takes to serve
// again and checks the exit's shape: no re-arm along the way, the row
// Ready on the running revision under its incarnation, a new set in
// place of the parked one, the close said once.
func assertFreshStartServes(t *testing.T, h *recoveryHarness, parked *workloadtypes.InstanceStatus, parkedKeys string, pods int, restarts int) {
	t.Helper()
	checks := 0
	served := h.runWithInvariant(spentRepairExitPasses, func() bool { return servingReady(h, 0, pods) }, func() {
		checks++
		if s := h.instance(0); s != nil && s.Phase == workloadtypes.InstancePhaseRestarting {
			h.dumpState("re-arm")
			t.Fatalf("the park re-armed instead of closing: %+v", s)
		}
	})
	if !served {
		h.dumpState("fresh start")
		t.Fatalf("the closed park never served again within %d passes", spentRepairExitPasses)
	}
	t.Logf("served again after %d passes", checks-1)
	got := h.instance(0)
	if got.Incarnation != parked.Incarnation {
		t.Errorf("incarnation = %d, want %d: the fresh start rebuilds under the row's incarnation, there was nothing to drain", got.Incarnation, parked.Incarnation)
	}
	if got.RunningRevision != h.revV1.Name {
		t.Errorf("running revision = %q, want %q", got.RunningRevision, h.revV1.Name)
	}
	if keys := podKeys(h.podsOf(0)); keys == parkedKeys {
		t.Errorf("the set serving is the parked one %s, want a rebuilt set", keys)
	}
	if n := eventCount(h, string(workloadtypes.EventReasonRepairClosed)); n != 1 {
		t.Errorf("RepairClosed events = %d, want exactly 1", n)
	}
	if n := eventCount(h, string(workloadtypes.EventReasonRestartTriggered)); n != restarts {
		t.Errorf("RestartTriggered events = %d, want %d: the exit is the fresh start, not a re-arm", n, restarts)
	}
}

// A parked repair whose pods the kubelet evicts after the park has no
// live pod left to resume or re-arm. The restart pass closes the spent
// operation on its next pass and the Create pass takes the row as the
// fresh start it now is: the dead occupants are recycled and a new set is
// built, which serves at the running revision under the row's
// incarnation. No re-arm opens, whatever parked the repair and whether
// or not a ladder is configured.
//
// Cells: instance/Failed/pod.phaseTerminal[Failed]/before
func TestSpentRepair_PodsEvicted_ClosesAndRebuildsAsAFreshStart(t *testing.T) {
	for _, tc := range spentRepairLossCases {
		t.Run(tc.name, func(t *testing.T) {
			h := parkedRepairHarness(t, tc.gang, tc.reason, tc.ladder, 0)
			parked := h.instance(0)
			parkedKeys := podKeys(h.podsOf(0))
			pods := len(h.podsOf(0))
			restarts := eventCount(h, string(workloadtypes.EventReasonRestartTriggered))

			// The cause is gone for any pod built from now on; the parked
			// set is evicted where it stands.
			h.clearWedge()
			h.evictPods(0)
			assertFreshStartServes(t, h, parked, parkedKeys, pods, restarts)
			if n := eventCount(h, string(workloadtypes.EventReasonTerminalPodRecycled)); n != 1 {
				t.Errorf("TerminalPodRecycled events = %d, want exactly 1: the Create pass recycles the evicted set", n)
			}
		})
	}
}

// A parked repair whose pods are all gone — deleted under it after the
// park — has nothing left to resume or re-arm, so the restart pass closes
// it on its next pass and the Create pass rebuilds the row as a fresh
// start, whatever parked it and whether or not a ladder is configured. A
// pod still terminating keeps the park: the name is held until the pod
// is gone, and the close follows the pod out.
//
// Cells: instance/Failed/pod.deleted[source]/before, instance/Failed/Repair/timer.repairRetry/before
func TestSpentRepair_NoPodsLeft_ClosesAndRebuildsAsAFreshStart(t *testing.T) {
	for _, tc := range spentRepairLossCases {
		for _, grace := range []time.Duration{0, 2 * time.Minute} {
			t.Run(fmt.Sprintf("%s/grace=%s", tc.name, grace), func(t *testing.T) {
				h := parkedRepairHarness(t, tc.gang, tc.reason, tc.ladder, grace)
				parked := h.instance(0)
				parkedKeys := podKeys(h.podsOf(0))
				pods := len(h.podsOf(0))
				restarts := eventCount(h, string(workloadtypes.EventReasonRestartTriggered))

				h.clearWedge()
				h.losePods(0)
				if grace > 0 {
					// The deleted pods terminate under their grace; the park
					// holds until the objects are gone.
					gone := h.runWithInvariant(10, func() bool { return !stillTerminating(h, 0) }, func() {
						if stillTerminating(h, 0) && !parkedRepair(h, 0) {
							h.dumpState("terminating")
							t.Fatalf("the park left at %v while its pods were still terminating: %+v", h.clk.Now(), h.instance(0))
						}
					})
					if !gone {
						t.Fatalf("the terminating pods never left")
					}
				}
				assertFreshStartServes(t, h, parked, parkedKeys, pods, restarts)
			})
		}
	}
}

// A parked repair whose set is still live is never closed: a wedged set
// waits for the ladder and is rebuilt by its re-arm, and a set that comes
// up on its own resumes the promote. Along either exit the row never
// reads as a fresh start and the close is never said.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before, instance/Failed/pod.containersReady[source]/before
func TestSpentRepair_LiveSetIsNeverClosed(t *testing.T) {
	neverClosed := func(t *testing.T, h *recoveryHarness) func() {
		return func() {
			if s := h.instance(0); s != nil && s.Phase == workloadtypes.InstancePhaseFailed && s.Operation == nil {
				h.dumpState("closed")
				t.Fatalf("the park was closed under a live set: %+v", s)
			}
		}
	}
	t.Run("wedged set re-arms on the ladder", func(t *testing.T) {
		h := parkedRepairHarness(t, false, "CrashLoopBackOff", retryLadder(3, 2*time.Minute), 0)
		parked := h.instance(0)

		h.clearWedge()
		if !h.runWithInvariant(40, func() bool { return servingReady(h, 0, 1) }, neverClosed(t, h)) {
			h.dumpState("re-arm")
			t.Fatalf("the re-armed repair never healed")
		}
		if got := h.instance(0); got.Incarnation != parked.Incarnation+1 {
			t.Errorf("incarnation = %d, want %d: the ladder's re-arm rebuilt the set", got.Incarnation, parked.Incarnation+1)
		}
		if n := eventCount(h, string(workloadtypes.EventReasonRepairClosed)); n != 0 {
			t.Errorf("RepairClosed events = %d, want none under a live set", n)
		}
	})
	t.Run("set that comes up resumes", func(t *testing.T) {
		h := newRestartHarness(t, 1)
		h.retryPolicy = retryLadder(3, 2*time.Minute)
		h.recorder = record.NewFakeRecorder(256)
		parkRepair(t, h, "CreateContainerConfigError", false)
		parked := h.instance(0)
		parkedKeys := podKeys(h.podsOf(0))

		h.clearWedge()
		if !h.runWithInvariant(20, func() bool { return servingReady(h, 0, 1) }, neverClosed(t, h)) {
			h.dumpState("resume")
			t.Fatalf("the healed set was never promoted")
		}
		got := h.instance(0)
		if got.Incarnation != parked.Incarnation {
			t.Errorf("incarnation = %d, want %d: a set that came up is promoted, not rebuilt", got.Incarnation, parked.Incarnation)
		}
		if keys := podKeys(h.podsOf(0)); keys != parkedKeys {
			t.Errorf("set after the heal = %s, want the parked set %s", keys, parkedKeys)
		}
		if n := eventCount(h, string(workloadtypes.EventReasonRepairClosed)); n != 0 {
			t.Errorf("RepairClosed events = %d, want none under a live set", n)
		}
	})
}

// podKeys names a pod set by identity — name and creation instant, sorted
// — so a rebuilt pod of the same name reads as a different pod.
func podKeys(pods []*corev1.Pod) string {
	keys := make([]string, 0, len(pods))
	for _, pod := range pods {
		keys = append(keys, wedgeKey(pod))
	}
	sort.Strings(keys)
	return strings.Join(keys, ",")
}

// The reset mailbox stays the immediate escape from a parked repair: with
// the pods deleted and the spent operation cleared, the Create pass
// rebuilds the Instance on the next pass, ladder or no ladder.
//
// Cells: instance/Failed/spec.resetInstances[all]/before
func TestSpentRepair_ResetMailboxStillRebuilds(t *testing.T) {
	h := newRestartHarness(t, 1)
	h.retryPolicy = retryLadder(1, 30*time.Second)
	parkRepair(t, h, "CrashLoopBackOff", true)
	if !h.run(40, func() bool { return parkedRepair(h, 0) && h.instance(0).Operation.RetryCount == 1 }) {
		h.dumpState("ladder")
		t.Fatalf("the ladder was never spent")
	}

	// What the mailbox does: the pods go, the operation is cleared.
	h.clearWedge()
	h.losePods(0)
	cleared, err := status.ClearFailedInstanceOperation(h.ctx, h.mutateInstance(), 0)
	if err != nil || !cleared {
		t.Fatalf("clear the parked operation: cleared=%v err=%v", cleared, err)
	}
	if !h.run(30, func() bool { return servingReady(h, 0, 1) }) {
		h.dumpState("reset")
		t.Fatalf("the reset Instance was never rebuilt")
	}
}

// A revision Held after its retry budget is spent stays Held when the
// cause of its failures clears: only a new revision or the release
// mailbox admits another attempt at it. The Instance keeps serving the
// revision it ran through the source alone, and the row stays Failed:
// the healed wreckage of the last attempt is no attempt's to promote.
//
// Cells: instance/Failed/gate.deny[Held]/before
func TestHeldRevision_StaysHeldWhenItsCauseHeals(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.driveToReadyOnV1()
	h.driveToHeld()
	h.settle(3)

	// The wreckage of the last attempt may still be parked on the bad
	// revision; what the hold forbids is a new attempt.
	badPodsBefore := len(h.badPods())
	h.badImageHeals = true
	h.settle(12)
	if b := h.findBlock(h.revBad.Name); b == nil || b.State != workloadtypes.RetryBlockHeld {
		t.Fatalf("block = %+v, want Held: a healed cause releases nothing on its own", b)
	}
	if s := h.instance(0); s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil || s.RunningRevision != h.revV1.Name {
		h.dumpState("held")
		t.Fatalf("the Instance stays Failed on v1 while the revision is Held: %+v", s)
	}
	if serving := h.servingPods(); len(serving) != 1 || serving[0].Spec.Containers[0].Image != goodImage {
		h.dumpState("held")
		t.Fatalf("the v1 source alone serves while the revision is Held, got %d serving pod(s)", len(serving))
	}
	if got := len(h.badPods()); got > badPodsBefore {
		h.dumpState("held")
		t.Fatalf("bad-revision pods grew from %d to %d: no attempt at a Held revision may open", badPodsBefore, got)
	}

	// The release mailbox's effect: the block is gone, and the next pass
	// attempts the revision again, which now converges.
	h.blocks = nil
	if !h.run(40, func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && s.RunningRevision == h.revBad.Name
	}) {
		h.dumpState("released")
		t.Fatalf("the released revision never converged")
	}
}

// steadyStateGroupGates are the two answers a rollout group's gate stack
// gives at steady state, each of which reads the dark Instance as
// unavailability already open: the plan hold while no run is open, and
// the group's unavailability gate once a run is.
var steadyStateGroupGates = []struct {
	name  string
	build func(h *recoveryHarness, replicas, maxUnavailable int32, consults *int) workloadtypes.UpdateGate
}{
	{"no run open", func(_ *recoveryHarness, _, _ int32, consults *int) workloadtypes.UpdateGate {
		return planHoldGate(consults)
	}},
	{"run open", coordinationUnavailabilityGate},
}

// breakWholeInstance parks every pod of the Instance at idx on the crash
// image for form: the shape a broken revision gives a gang, where no
// member serves.
func breakWholeInstance(t *testing.T, h *recoveryHarness, idx int32, form crashForm) {
	t.Helper()
	image := crashStartImage
	if form == crashAfterUp {
		image = crashLoadImage
	}
	for _, runner := range h.desired.Runners {
		name := ""
		if h.multiPod {
			name = runner.Name
		}
		h.crashPod(idx, name, image)
	}
}

// TestReconcile_GroupedCrashLoop_RepairsAtSteadyState is the closed-loop
// story for a Component listed in a rollout group: converged with no run
// open, one Instance falls into a crash loop on the running revision. The
// gate in front of the Component answers as the group's gate stack does
// — the plan hold while no run is open, the unavailability gate once one
// is — and either answer would hold the repair; the per-Component budget
// is one, or zero, the lifecycle under which no serving pod may ever be
// taken offline. The Instance's pod set serves nothing, so neither layer
// is asked: the repair opens, rebuilds the Instance Ready on its
// revision, and the healthy peer never leaves rotation. Single-pod and
// leader+worker shapes, both restart policies, both crash forms.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_GroupedCrashLoop_RepairsAtSteadyState(t *testing.T) {
	const replicas = 2
	for _, gang := range []bool{false, true} {
		shape := "single"
		if gang {
			shape = "gang"
		}
		for _, maxUnavailable := range []int32{1, 0} {
			for _, gate := range steadyStateGroupGates {
				for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
					for _, form := range []crashForm{crashAtStart, crashAfterUp} {
						t.Run(fmt.Sprintf("%s/maxUnavailable=%d/%s/%s/%s", shape, maxUnavailable, gate.name, policy, form), func(t *testing.T) {
							h := offTargetCrashHarness(t, gang, workloadtypes.UpdateStrategyRecreatePod, 0, maxUnavailable, policy, replicas)
							consults := 0
							h.gate = gate.build(h, replicas, maxUnavailable, &consults)
							const peer, victim = int32(0), int32(replicas - 1)
							breakWholeInstance(t, h, victim, form)
							h.events = nil

							peerStaysInRotation := func() {
								if ceiling := replicas * len(h.desired.Runners); len(h.livePods()) > ceiling {
									t.Fatalf("%d live pods, want at most %d: a repair never surges", len(h.livePods()), ceiling)
								}
								if !h.instanceInRotation(peer) || !h.atIncarnation(peer, 1) {
									h.dumpState("peer out of rotation")
									t.Fatalf("the healthy peer left rotation while the wedged Instance was repaired")
								}
							}
							repaired := func() bool { return h.settledOn(h.revV1, replicas) && h.repairedAbove(victim, 1) }
							if !h.runWithInvariant(40, repaired, peerStaysInRotation) {
								h.dumpState("after the crash")
								t.Fatalf("the wedged Instance was never repaired: held by a budget or a gate it owes nothing to")
							}
							if !h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
								t.Fatalf("the repair must be recorded on the Instance: %v", h.events)
							}
							if h.sawEvent(workloadtypes.EventReasonRepairHeld) {
								t.Fatalf("a repair was announced held: %v", h.events)
							}
							if consults != 0 {
								t.Fatalf("gate consults = %d, want 0: the dark Instance's repair is not put to the gate", consults)
							}
						})
					}
				}
			}
		}
	}
}

// TestReconcile_OpenRepair_TargetMovesBeforeTheCreate: an Instance
// crash-loops on the running revision and its repair opens; the pods are
// deleted and the rebuild has created none of its own when the fix is
// pushed. The rebuild renders the pushed revision: the Instance comes back
// once, on the fix, with the row's revision and the pods' labels naming it;
// no pod of the broken revision is created after the push, no roll opens on
// the Instance afterwards, and every peer is rolled within the budget.
// Single pod and gang, both restart policies, SurgeThenDrain and
// RecreatePod.
//
// Cells: instance/Restart/Drain/spec.revision/before, instance/Ready/spec.revision/after@T-ready-crashloop-restart, instance/Ready/spec.revision/after@T-ready-restart-crash
func TestReconcile_OpenRepair_TargetMovesBeforeTheCreate(t *testing.T) {
	const replicas = 3
	for _, gang := range []bool{false, true} {
		shape := "single"
		if gang {
			shape = "gang"
		}
		for _, sc := range offTargetStrategies[:2] {
			for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
				t.Run(fmt.Sprintf("%s/%s/%s", shape, sc.strategy, policy), func(t *testing.T) {
					h := offTargetCrashHarness(t, gang, sc.strategy, sc.surge, sc.unavail, policy, replicas)
					victim := int32(replicas - 1)
					before := h.instance(victim).Incarnation
					breakWholeInstance(t, h, victim, crashAtStart)
					h.events = nil
					podsDeleted := func() bool {
						return h.repairInFlight() && len(h.podsOf(victim)) == 0
					}
					if !h.run(5, podsDeleted) {
						h.dumpState("after the crash")
						t.Fatalf("the repair never opened and deleted the crash-looping pods")
					}

					h.setTarget(h.revFixed, fixedImage)
					brokenHash := query.RevisionOf(h.revV1).Hash()
					rebuiltOnceOnTheFix := func() {
						for _, pod := range h.podsOf(victim) {
							if pod.Labels[query.LabelRevisionHash] == brokenHash {
								h.dumpState("broken revision rebuilt")
								t.Fatalf("pod %s was created on the broken revision after the fix was pushed", pod.Name)
							}
						}
						if s := h.instance(victim); s != nil && s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationUpdate {
							h.dumpState("roll on the rebuilt Instance")
							t.Fatalf("a roll opened on the Instance the repair rebuilt: %+v", s.Operation)
						}
						rollStaysWithinBudget(t, h, sc.strategy, sc.surge, sc.unavail)
					}
					if !h.runWithInvariant(100, func() bool { return h.settledOn(h.revFixed, replicas) }, rebuiltOnceOnTheFix) {
						h.dumpState("after the push")
						t.Fatalf("the Component never settled on the fixed revision")
					}
					if s := h.instance(victim); s.Incarnation != before+1 {
						t.Fatalf("instance %d incarnation = %d, want %d: the Instance is rebuilt once", victim, s.Incarnation, before+1)
					}
					h.requirePodsRender(victim, h.revFixed, fixedImage)
					if n := h.restartsRecorded(); n != 1 {
						t.Fatalf("restarts recorded = %d, want exactly the repair that was already open: %v", n, h.events)
					}
					if h.sawEvent(workloadtypes.EventReasonRepairHeld) {
						t.Fatalf("a repair was announced held: %v", h.events)
					}
				})
			}
		}
	}
}

// TestReconcile_OpenRepair_TargetMovesAfterThePodsExist: the repair has
// created its pods on the running revision when the fix is pushed. A set
// whose every pod is runtime-ready is one promote from serving: the repair
// finishes on the revision those pods carry and the roll replaces the
// Instance at the fix from Ready, under its budget. A set still starting
// serves nothing, so the repair replaces it at the fix at once, as the
// roll replaces its own in-flight attempt when the target moves: no pod of
// the dropped revision is left, and the Instance comes back once, on the
// fix, with the one repair on record. Single pod and gang.
//
// Cells: instance/Restart/Drain/spec.revision/before
func TestReconcile_OpenRepair_TargetMovesAfterThePodsExist(t *testing.T) {
	for _, gang := range []bool{false, true} {
		shape := "single"
		if gang {
			shape = "gang"
		}
		for _, tc := range []struct {
			name string
			// starting holds the rebuilt set below readiness when the fix
			// is pushed.
			starting bool
		}{
			{name: "set one promote from serving"},
			{name: "set still starting", starting: true},
		} {
			t.Run(shape+"/"+tc.name, func(t *testing.T) {
				h := offTargetCrashHarness(t, gang, workloadtypes.UpdateStrategySurgeThenDrain, 1, 0, workloadtypes.RestartPolicyRecreateInstance, 1)
				before := h.instance(0).Incarnation
				breakWholeInstance(t, h, 0, crashAtStart)
				h.events = nil
				podsRebuilt := func() bool {
					return h.repairInFlight() && len(h.podsOf(0)) == len(h.desired.Runners)
				}
				if !h.run(6, podsRebuilt) {
					h.dumpState("after the crash")
					t.Fatalf("the repair never rebuilt the pod set")
				}
				builtOnV1 := map[k8stypes.UID]struct{}{}
				for _, pod := range h.podsOf(0) {
					builtOnV1[pod.UID] = struct{}{}
					if tc.starting {
						h.readinessFails[pod.UID] = true
					}
				}

				h.setTarget(h.revFixed, fixedImage)
				if !tc.starting {
					if !h.run(20, func() bool { return h.repairedAbove(0, before) }) {
						h.dumpState("open repair after the push")
						t.Fatalf("the repair did not finish on the pods it had created")
					}
					if s := h.instance(0); s.RunningRevision != h.revV1.Name {
						t.Fatalf("repaired row records %q, want %s: a set one promote from serving finishes on the revision it carries", s.RunningRevision, h.revV1.Name)
					}
					h.requirePodsRender(0, h.revV1, goodImage)
				} else {
					replaced := func() bool {
						pods := h.podsOf(0)
						if !h.repairInFlight() || len(pods) != len(h.desired.Runners) {
							return false
						}
						for _, pod := range pods {
							if _, old := builtOnV1[pod.UID]; old {
								return false
							}
						}
						return true
					}
					if !h.run(10, replaced) {
						h.dumpState("open repair after the push")
						t.Fatalf("the repair did not replace its starting set at the fix")
					}
					if s := h.instance(0); s.RunningRevision != h.revFixed.Name {
						t.Fatalf("rebuilding row records %q, want %s: a set still starting is replaced at the fix", s.RunningRevision, h.revFixed.Name)
					}
					h.requirePodsRender(0, h.revFixed, fixedImage)
					if !h.sawEvent(workloadtypes.EventReasonRestartRetargeted) {
						t.Fatalf("the replacement was not named: %v", h.events)
					}
					for _, pod := range h.podsOf(0) {
						delete(h.readinessFails, pod.UID)
					}
					if !h.run(20, func() bool { return h.repairedAbove(0, before) }) {
						h.dumpState("repair on the fix")
						t.Fatalf("the repair did not finish on the set it built at the fix")
					}
				}
				if !h.run(80, func() bool { return h.settledOn(h.revFixed, 1) }) {
					h.dumpState("roll after the repair")
					t.Fatalf("the Instance did not settle on the fix")
				}
				if n := h.restartsRecorded(); n != 1 {
					t.Fatalf("restarts recorded = %d, want exactly the repair that was already open: %v", n, h.events)
				}
			})
		}
	}
}

// TestReconcile_PushedGangCrashesAfterPromotion_RollbackLandsOnItsRepair:
// two leader+worker gangs are pushed under InPlaceIfPossible maxUnavailable
// 1 (a gang's in-place update is a recreate) under the gang's default
// restart policy, and both promote onto the pushed revision before the
// first gang's leader dies once after promotion. The policy's repair opens
// and deletes the set, and the push is rolled back to the starting
// revision while the repair is open: before the rebuild has created a
// pod, or once its pods exist. Either way no pod of the withdrawn revision
// is created after the rollback and both gangs settle on the starting
// revision with the one repair on record. Before the first create the
// rebuild itself renders the starting revision and records it on the
// row; once the pods exist and are one promote from serving the repair
// finishes on the revision they carry and the roll replaces the gang
// from Ready.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Restart/Drain/spec.revision/before
func TestReconcile_PushedGangCrashesAfterPromotion_RollbackLandsOnItsRepair(t *testing.T) {
	for _, tc := range []struct {
		name      string
		podsExist bool
	}{
		{name: "before the rebuild creates a pod"},
		{name: "once the rebuild's pods exist", podsExist: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const replicas = int32(2)
			h := newRecoveryHarnessFor(t, true, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(256)
			h.replicas = replicas
			// Only the leader dies, once, after serving long enough for the
			// roll to land the second gang first and well inside the crash
			// window.
			h.crashLeaderOnly = true
			h.crashAfterServed = 6
			h.stuckGrace = 10 * time.Minute
			h.stepFloor = 5 * time.Second
			h.stepCap = h.stepFloor
			h.kubeletLag = time.Second
			maxSurge, maxUnavailable := intstr.FromInt32(0), intstr.FromInt32(1)
			h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
				Type:          workloadtypes.UpdateStrategyInPlaceIfPossible,
				RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
			}
			h.setTarget(h.revV1, goodImage)
			if !h.run(60, func() bool { return h.settledOn(h.revV1, replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d gangs", replicas)
			}

			revPushed := h.crashRevision(crashOnceAfterServingImage)
			if !h.run(80, func() bool { return h.settledOn(revPushed, replicas) }) {
				h.dumpState("push")
				t.Fatalf("the push never landed on both gangs")
			}
			if len(h.crashedInstances) > 0 {
				h.dumpState("early crash")
				t.Fatalf("a promoted leader died before the roll completed; the story needs a completed roll")
			}
			incarnationAtPush := map[int32]int64{}
			for _, s := range h.irStatuses() {
				incarnationAtPush[s.Index] = s.Incarnation
			}
			h.events = nil

			victim := int32(-1)
			repairOpen := func() bool {
				for _, s := range h.irStatuses() {
					if s.Phase == workloadtypes.InstancePhaseRestarting && s.RunningRevision == revPushed.Name {
						victim = s.Index
						return true
					}
				}
				return false
			}
			moment := func() bool {
				if !repairOpen() {
					return false
				}
				if tc.podsExist {
					return len(h.podsOf(victim)) == len(h.desired.Runners)
				}
				return len(h.podsOf(victim)) == 0
			}
			if !h.run(60, moment) {
				h.dumpState("repair")
				t.Fatalf("no repair of a promoted gang whose leader died reached the moment the story rolls back at")
			}
			pushedHash := query.RevisionOf(revPushed).Hash()
			alive := map[k8stypes.UID]struct{}{}
			for _, pod := range h.livePods() {
				if pod.Labels[query.LabelRevisionHash] == pushedHash {
					alive[pod.UID] = struct{}{}
				}
			}

			h.setTarget(h.revV1, goodImage)
			noWithdrawnPodAfter := func() {
				for _, pod := range h.livePods() {
					if pod.Labels[query.LabelRevisionHash] != pushedHash {
						continue
					}
					if _, ok := alive[pod.UID]; !ok {
						h.dumpState("withdrawn revision rebuilt")
						t.Fatalf("pod %s was created on the withdrawn revision after the rollback", pod.Name)
					}
				}
			}
			if tc.podsExist {
				if !h.runWithInvariant(20, func() bool { return h.repairedAbove(victim, incarnationAtPush[victim]) }, noWithdrawnPodAfter) {
					h.dumpState("open repair after the rollback")
					t.Fatalf("the repair did not finish on the pods it had created")
				}
				if s := h.instance(victim); s.RunningRevision != revPushed.Name {
					t.Fatalf("repaired row records %q, want %s: the repair finishes on the revision its pods carry", s.RunningRevision, revPushed.Name)
				}
			} else {
				rebuilt := func() bool { return len(h.podsOf(victim)) == len(h.desired.Runners) }
				if !h.runWithInvariant(20, rebuilt, noWithdrawnPodAfter) {
					h.dumpState("rebuild after the rollback")
					t.Fatalf("the rebuild never created the gang's pods after the rollback")
				}
				if s := h.instance(victim); s.RunningRevision != h.revV1.Name {
					t.Fatalf("rebuilding row records %q, want %s: a rebuild that created no pod yet renders the roll target", s.RunningRevision, h.revV1.Name)
				}
				h.requirePodsRender(victim, h.revV1, goodImage)
			}
			if !h.runWithInvariant(120, func() bool { return h.settledOn(h.revV1, replicas) }, noWithdrawnPodAfter) {
				h.dumpState("after the rollback")
				t.Fatalf("the gangs never settled back on the starting revision")
			}
			for _, s := range h.irStatuses() {
				h.requirePodsRender(s.Index, h.revV1, goodImage)
			}
			if n := h.restartsRecorded(); n != 1 {
				t.Fatalf("restarts recorded = %d, want exactly the repair that was already open: %v", n, h.events)
			}
		})
	}
}

// TestReconcile_OpenRepair_PeersStayInRotationWhileTheTargetMoves: three
// Instances, the repair of one has rebuilt its pod set and that set is still
// starting when the target moves. The open repair owns the Component's
// wake-ups until it finishes, so no healthy peer leaves rotation while the
// repaired Instance serves nothing: the peers stay untouched on the running
// revision, no roll opens and no pod is added beside the repair, which
// replaces its starting set at the new target. Once that set is up the
// repair finishes on the target, and the roll then lands the target on the
// peers within its budget, with exactly the one repair on record. Every
// strategy the engine rolls a single-pod Instance under, both restart
// policies.
//
// Cells: instance/Restart/Drain/spec.revision/before
func TestReconcile_OpenRepair_PeersStayInRotationWhileTheTargetMoves(t *testing.T) {
	const replicas = 3
	const victim = int32(replicas - 1)
	peers := []int32{0, 1}
	for _, sc := range offTargetStrategies[:3] {
		for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
			t.Run(fmt.Sprintf("%s/%s", sc.strategy, policy), func(t *testing.T) {
				h := offTargetCrashHarness(t, false, sc.strategy, sc.surge, sc.unavail, policy, replicas)
				before := h.instance(victim).Incarnation
				breakWholeInstance(t, h, victim, crashAtStart)
				h.events = nil
				podsRebuilt := func() bool {
					pods := h.podsOf(victim)
					return h.repairInFlight() && len(pods) == 1 && pods[0].Spec.Containers[0].Image == goodImage
				}
				if !h.run(6, podsRebuilt) {
					h.dumpState("after the crash")
					t.Fatalf("the repair never rebuilt the pod set")
				}
				// The repaired Instance's pods stay in their startup window
				// for as long as the story needs, the set the repair builds
				// at the new target included: the readiness they are held
				// on is lifted below.
				holdRepairedBelowReadiness := func() {
					for _, pod := range h.podsOf(victim) {
						h.readinessFails[pod.UID] = true
					}
				}
				holdRepairedBelowReadiness()

				h.setTarget(h.revFixed, fixedImage)
				peersUntouched := func() {
					holdRepairedBelowReadiness()
					if s := h.instance(victim); s == nil || s.Phase != workloadtypes.InstancePhaseRestarting {
						h.dumpState("repair left")
						t.Fatalf("the open repair must keep driving the repaired Instance: %+v", s)
					}
					for _, s := range h.irStatuses() {
						if s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationUpdate {
							h.dumpState("roll opened")
							t.Fatalf("a roll opened on instance %d while the repair was open", s.Index)
						}
					}
					for _, peer := range peers {
						if !h.untouchedOn(peer, h.revV1) || !h.instanceInRotation(peer) {
							h.dumpState("peer left rotation")
							t.Fatalf("instance %d left rotation while the repaired instance %d served nothing", peer, victim)
						}
					}
					if n := len(h.livePods()); n > replicas {
						h.dumpState("pod added")
						t.Fatalf("%d live pods during the open repair, want at most %d: nothing surges beside a repair", n, replicas)
					}
				}
				h.runWithInvariant(6, func() bool { return false }, peersUntouched)
				// The repair has replaced the set it built on the running
				// revision with one at the target, still held below
				// readiness.
				h.requirePodsRender(victim, h.revFixed, fixedImage)

				for _, pod := range h.podsOf(victim) {
					delete(h.readinessFails, pod.UID)
				}
				if !h.run(20, func() bool { return h.repairedAbove(victim, before) }) {
					h.dumpState("open repair after the push")
					t.Fatalf("the repair did not finish on the set it built at the target")
				}
				if s := h.instance(victim); s.RunningRevision != h.revFixed.Name {
					t.Fatalf("repaired row records %q, want %s: a starting set is replaced at the target the push moved to", s.RunningRevision, h.revFixed.Name)
				}
				h.requirePodsRender(victim, h.revFixed, fixedImage)

				withinBudget := func() {
					if h.repairInFlight() {
						h.dumpState("second repair")
						t.Fatalf("a repair opened during the roll")
					}
					rollStaysWithinBudget(t, h, sc.strategy, sc.surge, sc.unavail)
				}
				if !h.runWithInvariant(100, func() bool { return h.settledOn(h.revFixed, replicas) }, withinBudget) {
					h.dumpState("roll after the repair")
					t.Fatalf("the roll did not land the target on every Instance")
				}
				if n := h.restartsRecorded(); n != 1 {
					t.Fatalf("restarts recorded = %d, want exactly the repair that was already open: %v", n, h.events)
				}
				if h.sawEvent(workloadtypes.EventReasonRepairHeld) {
					t.Fatalf("a repair was announced held: %v", h.events)
				}
			})
		}
	}
}

// TestReconcile_DarkInstance_RollsFirst is the closed-loop story for the
// order a roll takes its Instances in. Four Instances, the highest index
// crash-looping on the running revision, and a fix pushed as a new
// revision: the broken Instance serves nothing, so replacing it costs no
// capacity, and it is the first to land the fix and serve again; the
// healthy peers stay in rotation until then and roll after it within the
// budget; no pod is rebuilt on the broken revision; the Component ends
// with every Instance on the fix. Single-pod and leader+worker shapes,
// the surge and both drain-first strategies, both crash forms, standalone
// and listed in a rollout group with a run open.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-surge, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-inplace, instance/Ready/spec.revision/boundary@T-ready-crashloop-restart
func TestReconcile_DarkInstance_RollsFirst(t *testing.T) {
	const replicas = 4
	for _, gang := range []bool{false, true} {
		shape := "single"
		if gang {
			shape = "gang"
		}
		for _, sc := range offTargetStrategies[:3] {
			for _, roll := range rollShapes {
				for _, form := range []crashForm{crashAtStart, crashAfterUp} {
					t.Run(fmt.Sprintf("%s/%s/%s/%s", shape, sc.strategy, roll.name, form), func(t *testing.T) {
						h := offTargetCrashHarness(t, gang, sc.strategy, sc.surge, sc.unavail, workloadtypes.RestartPolicyNone, replicas)
						consults := 0
						if roll.gated {
							h.gate = rollingGroupGate(h, replicas, sc.surge, sc.unavail, &consults)
						}
						const victim = int32(replicas - 1)
						breakWholeInstance(t, h, victim, form)
						h.events = nil
						h.setTarget(h.revFixed, fixedImage)
						requireDarkInstanceRollsFirst(t, h, victim, []int32{0, 1, 2}, nil, sc.strategy, sc.surge, sc.unavail,
							func() bool { return h.settledOn(h.revFixed, replicas) })
					})
				}
			}
		}
	}
}

// TestReconcile_DarkInstance_HeldByPartitionStaysPut is the closed-loop
// story for a dark Instance a partition holds. Four Instances, the second
// crash-looping on the running revision, and a fix pushed under a partition
// of two: the released Instances land the fix. The held dark Instance stays
// on its revision: the roll may not take it, so the crash-loop repair is
// not left to the roll and rebuilds the Instance on the revision it runs
// once the wedge is past the stuck-pod grace, and the Instance serves again
// on that revision while the partition holds it. The healthy held Instance
// never moves, and no pod of a held Instance is created on the fix while
// the hold stands. Once the partition is lifted, every Instance rolls
// within the budget and the Component settles on the fix.
//
// Cells: instance/Ready/spec.partition/before, instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_DarkInstance_HeldByPartitionStaysPut(t *testing.T) {
	const replicas = 4
	for _, sc := range offTargetStrategies[:2] {
		t.Run(string(sc.strategy), func(t *testing.T) {
			h := offTargetCrashHarness(t, false, sc.strategy, sc.surge, sc.unavail, workloadtypes.RestartPolicyNone, replicas)
			partition := int32(2)
			h.lifecycle.UpdateStrategy.RollingUpdate.Partition = &partition
			const dark, heldPeer = int32(1), int32(0)
			breakWholeInstance(t, h, dark, crashAtStart)
			h.events = nil
			h.setTarget(h.revFixed, fixedImage)

			heldStayOnTheirRevision := heldInstancesStayOnTheirRevision(t, h, []int32{dark, heldPeer}, []int32{heldPeer})
			repairedAndReleasedLanded := func() bool {
				landed := h.landedOn(h.revFixed)
				return len(landed) == 2 && landed[0] == 2 && landed[1] == 3 && h.repairedOnItsRevision(dark)
			}
			if !h.runWithInvariant(120, repairedAndReleasedLanded, heldStayOnTheirRevision) {
				h.dumpState("under the partition")
				t.Fatalf("the released Instances never landed the fix with the held dark Instance repaired on its revision")
			}
			if !h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
				t.Fatalf("no RestartTriggered event names the held dark Instance: %v", h.events)
			}

			partition = 0
			if !h.runWithInvariant(120, func() bool { return h.settledOn(h.revFixed, replicas) }, h.rollWithinBudget(sc.strategy, sc.surge, sc.unavail)) {
				h.dumpState("after the partition was lifted")
				t.Fatalf("the Component never settled on the fixed revision after the partition was lifted")
			}
		})
	}
}

// heldInstancesStayOnTheirRevision is the per-step invariant of a hold: every
// Instance in held keeps the running revision it had, no pod of one is
// created on the fix, and every Instance in untouched stays Ready on it with
// no operation. A held Instance under repair is on its revision with a
// Restart open, which the hold allows.
func heldInstancesStayOnTheirRevision(t *testing.T, h *recoveryHarness, held, untouched []int32) func() {
	t.Helper()
	fixedHash := query.RevisionOf(h.revFixed).Hash()
	return func() {
		for _, idx := range held {
			if s := h.instance(idx); s == nil || s.RunningRevision != h.revV1.Name {
				h.dumpState("held instance off its revision")
				t.Fatalf("instance %d is held and must keep its revision", idx)
			}
			for _, pod := range h.podsOf(idx) {
				if pod.Labels[query.LabelRevisionHash] == fixedHash || pod.Spec.Containers[0].Image == fixedImage {
					h.dumpState("held instance on the fix")
					t.Fatalf("pod %s of held instance %d was created on the fix while the hold stands", pod.Name, idx)
				}
			}
		}
		for _, idx := range untouched {
			if !h.untouchedOn(idx, h.revV1) {
				h.dumpState("healthy held instance moved")
				t.Fatalf("instance %d is held and healthy and must not move", idx)
			}
		}
	}
}

// repairedOnItsRevision reports whether the Instance at idx came back
// through a repair on the revision it ran: Ready with no operation on v1 at
// the bumped incarnation, every pod serving on the good image.
func (h *recoveryHarness) repairedOnItsRevision(idx int32) bool {
	if !h.untouchedOn(idx, h.revV1) || !h.atIncarnation(idx, 2) || !h.instanceServes(idx) {
		return false
	}
	for _, pod := range h.podsOf(idx) {
		if pod.Spec.Containers[0].Image != goodImage {
			return false
		}
	}
	return true
}

// rollWithinBudget is the per-step invariant of a roll's budget: the surges
// in flight stay within maxSurge under the surge strategy, the Instances
// offline for the roll within maxUnavailable under every other.
func (h *recoveryHarness) rollWithinBudget(strategy workloadtypes.UpdateStrategyType, surge, unavail int32) func() {
	return func() {
		sts := h.irStatuses()
		if strategy == workloadtypes.UpdateStrategySurgeThenDrain {
			if n := escalation.CurrentSurgeInFlight(sts); n > surge {
				h.t.Fatalf("%d surges in flight, budget %d", n, surge)
			}
		} else if n := escalation.CurrentUnavailableInFlight(sts); n > unavail {
			h.t.Fatalf("%d Instances offline for the roll, budget %d", n, unavail)
		}
	}
}

// TestReconcile_HeldGangCrashAtStart_RepairedOnItsRevisionThenRolled is the
// closed-loop story for a gang a canary step holds on its stable side while
// its leader dies at start. Three gangs of a leader and a worker under
// SurgeThenDrain and RecreateInstanceOnPodRestart; a push to a fixed
// revision under a step whose partition holds the two lowest gangs; the
// lowest gang's leader pointed at an image that dies at every start. The
// roll may not take a gang the step holds, so leaving the repair to the
// roll would keep the gang dark for the length of the hold, a manual gate
// included: the repair opens instead, rebuilds the gang at a bumped
// incarnation on the revision it runs, and the gang serves again on the
// stable side while the released gang lands the fix. No pod of a held gang
// is created on the fix while the step holds it, and the healthy held gang
// never moves. Once the step releases every gang, the Component settles on
// the fix within the surge budget.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/spec.partition/before
func TestReconcile_HeldGangCrashAtStart_RepairedOnItsRevisionThenRolled(t *testing.T) {
	const replicas = 3
	h := offTargetCrashHarness(t, true, workloadtypes.UpdateStrategySurgeThenDrain, 1, 0, workloadtypes.RestartPolicyRecreateInstance, replicas)
	const crashed, heldPeer = int32(0), int32(1)
	breakInstance(t, h, crashed, true, crashAtStart)
	h.events = nil
	h.setTarget(h.revFixed, fixedImage)
	step := int32(2)
	h.desired.Pacing = &workloadtypes.WorkloadPacing{Partition: &step}

	heldStayOnTheirRevision := heldInstancesStayOnTheirRevision(t, h, []int32{crashed, heldPeer}, []int32{heldPeer})
	// The released gang lands at the index its surge promoted, never at a
	// held one.
	repairedAndReleasedLanded := func() bool {
		landed := h.landedOn(h.revFixed)
		return len(landed) == 1 && landed[0] != crashed && landed[0] != heldPeer && h.repairedOnItsRevision(crashed)
	}
	if !h.runWithInvariant(120, repairedAndReleasedLanded, heldStayOnTheirRevision) {
		h.dumpState("under the step")
		t.Fatalf("the held gang was not repaired on its revision while the released gang landed the fix")
	}
	if !h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
		t.Fatalf("no RestartTriggered event names the held gang whose leader died at start: %v", h.events)
	}

	step = 0
	if !h.runWithInvariant(120, func() bool { return h.settledOn(h.revFixed, replicas) }, h.rollWithinBudget(workloadtypes.UpdateStrategySurgeThenDrain, 1, 0)) {
		h.dumpState("after the step released every gang")
		t.Fatalf("the Component never settled on the fix after the step released the held gangs")
	}
}

// TestReconcile_DarkInstance_PreferredInsideTheCanaryStep: a canary step
// releases a quota of Instances through the projected partition, and the
// preference works inside that quota. Four Instances, a step releasing
// two, the highest index crash-looping on the running revision: the dark
// Instance lands the fix first and its released peer second, the two
// Instances the step holds never move while it stands, and lifting the
// step rolls them within the budget.
//
// Cells: instance/Ready/spec.partition/before, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-surge, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate
func TestReconcile_DarkInstance_PreferredInsideTheCanaryStep(t *testing.T) {
	const replicas = 4
	for _, sc := range offTargetStrategies[:2] {
		t.Run(string(sc.strategy), func(t *testing.T) {
			h := offTargetCrashHarness(t, false, sc.strategy, sc.surge, sc.unavail, workloadtypes.RestartPolicyNone, replicas)
			const dark, releasedPeer = int32(3), int32(2)
			held := []int32{0, 1}
			breakWholeInstance(t, h, dark, crashAtStart)
			h.events = nil
			h.setTarget(h.revFixed, fixedImage)
			step := int32(2)
			h.desired.Pacing = &workloadtypes.WorkloadPacing{Partition: &step}

			quotaLanded := func() bool {
				landed := h.landedOn(h.revFixed)
				return len(landed) == 2 && landed[0] == releasedPeer && landed[1] == dark
			}
			requireDarkInstanceRollsFirst(t, h, dark, []int32{releasedPeer}, held, sc.strategy, sc.surge, sc.unavail, quotaLanded)

			step = 0
			withinBudget := func() {
				sts := h.irStatuses()
				if sc.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
					if n := escalation.CurrentSurgeInFlight(sts); n > sc.surge {
						t.Fatalf("%d surges in flight, budget %d", n, sc.surge)
					}
				} else if n := escalation.CurrentUnavailableInFlight(sts); n > sc.unavail {
					t.Fatalf("%d Instances offline for the roll, budget %d", n, sc.unavail)
				}
			}
			if !h.runWithInvariant(100, func() bool { return h.settledOn(h.revFixed, replicas) }, withinBudget) {
				h.dumpState("after the step was lifted")
				t.Fatalf("the Component never settled on the fixed revision after the step was lifted")
			}
		})
	}
}

// wakeCadences are the dispatcher cadences the wake-up stories run
// under: none, which leaves a pass with work left to the rate-limited
// backoff, and the one the chart ships.
var wakeCadences = []struct {
	name    string
	requeue workloadtypes.RequeueIntervals
}{
	{"no cadence", workloadtypes.RequeueIntervals{}},
	{"chart cadence", workloadtypes.RequeueIntervals{Operation: 5 * time.Second, Gate: 3 * time.Second}},
}

// graceWakeHarness converges one Instance Ready on v1 at a one-second
// step under a ten-second stuck-pod grace, so its pods are still inside
// the grace once it is Ready: the shape of a pod that comes up and fails
// within its first seconds.
func graceWakeHarness(t *testing.T, gang bool, policy workloadtypes.RestartPolicy, requeue workloadtypes.RequeueIntervals) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarnessFor(t, gang, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(64)
	h.stuckGrace = wakeTestGrace
	h.stepFloor = time.Second
	h.requeue = requeue
	zero, one := intstr.FromInt32(0), intstr.FromInt32(1)
	h.lifecycle = workloadtypes.Lifecycle{
		RestartPolicy: &policy,
		UpdateStrategy: &workloadtypes.UpdateStrategy{
			Type:          workloadtypes.UpdateStrategyRecreatePod,
			RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &zero, MaxUnavailable: &one},
		},
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 1) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1")
	}
	return h
}

// TestReconcile_CrashLoop_RepairOpensWhenTheGraceEnds is the closed-loop
// story of a wedge first read inside the stuck-pod grace. A Ready
// single-pod Instance's pod is parked in ImagePullBackOff a second or
// two into a ten-second grace, and the kubelet never touches it again:
// its back-off between pulls is minutes. Only the controller's own
// wake-ups bring it back, and the pass that read the pod inside the
// grace owes itself the remainder, so the repair opens the moment the
// grace ends - not on the next cadence tick, and not on the rate-limited
// backoff a pass with no cadence falls to, which doubles per pass - and
// the Instance is rebuilt Ready on its revision. Either restart policy,
// with and without a cadence.
//
// Cells: instance/Ready/timer.stuckPodGrace/before, instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoop_RepairOpensWhenTheGraceEnds(t *testing.T) {
	for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
		for _, cadence := range wakeCadences {
			t.Run(string(policy)+"/"+cadence.name, func(t *testing.T) {
				h := graceWakeHarness(t, false, policy, cadence.requeue)
				graceEnd := h.podOf(0, "").CreationTimestamp.Add(wakeTestGrace)
				if !h.clk.Now().Before(graceEnd) {
					t.Fatalf("the pod is already past its grace at Ready: the story needs a pod that fails inside it")
				}
				h.crashPod(0, "", badImage)
				h.events = nil
				repairOpened := func() bool { return h.restartsRecorded() > 0 }
				if !h.runOnWakeUps(20, kubeletBackOff, repairOpened) {
					h.dumpState("after the crash")
					t.Fatalf("no repair opened on a pod parked past the grace")
				}
				if late := h.clk.Now().Sub(graceEnd); late != 0 {
					t.Fatalf("the repair opened %s after the grace ended: the pass that read the pod inside the grace scheduled no wake-up for the grace end", late)
				}
				if !h.run(40, func() bool { return h.settledOn(h.revV1, 1) && h.atIncarnation(0, 2) }) {
					h.dumpState("after the repair")
					t.Fatalf("the Instance was never rebuilt Ready on its revision")
				}
			})
		}
	}
}

// TestReconcile_CrashLoop_GangWakesForTheOldestMembersGrace: a
// leader+worker gang whose members the apiserver admitted a second
// apart is parked whole, inside the grace. The gang is rebuilt as soon
// as any member is past the grace, so the pass wakes for the older
// member's grace end, whichever runner that is.
//
// Cells: instance/Ready/timer.stuckPodGrace/before, instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoop_GangWakesForTheOldestMembersGrace(t *testing.T) {
	for _, members := range [][2]string{{"leader", "worker"}, {"worker", "leader"}} {
		older, younger := members[0], members[1]
		for _, cadence := range wakeCadences {
			t.Run(younger+" admitted later/"+cadence.name, func(t *testing.T) {
				h := graceWakeHarness(t, true, workloadtypes.RestartPolicyNone, cadence.requeue)
				h.admitLater(0, younger, time.Second)
				graceEnd := h.podOf(0, older).CreationTimestamp.Add(wakeTestGrace)
				if !h.clk.Now().Before(graceEnd) {
					t.Fatalf("the gang is already past its grace at Ready: the story needs members that fail inside it")
				}
				h.crashPod(0, "leader", badImage)
				h.crashPod(0, "worker", badImage)
				h.events = nil
				repairOpened := func() bool { return h.restartsRecorded() > 0 }
				if !h.runOnWakeUps(20, kubeletBackOff, repairOpened) {
					h.dumpState("after the crash")
					t.Fatalf("no repair opened on a gang parked past the grace")
				}
				if late := h.clk.Now().Sub(graceEnd); late != 0 {
					t.Fatalf("the repair opened %s after the older member's grace ended, want the earliest grace end among the gang's parked pods", late)
				}
			})
		}
	}
}

// TestReconcile_CrashLoopInsideGrace_WakesForTheGraceLeft pins the
// wake-up a pass owes when it reads a Ready row's pod parked in a
// terminal waiting reason inside the stuck-pod grace: it opens nothing
// and asks to come back when the grace ends, in place of the
// rate-limited backoff a pass with no cadence falls to and ahead of a
// cadence longer than the remainder. For a gang that is the earliest
// grace end among its parked members, whichever member is the older.
//
// Cells: instance/Ready/timer.stuckPodGrace/before
func TestReconcile_CrashLoopInsideGrace_WakesForTheGraceLeft(t *testing.T) {
	ctx := context.Background()
	// Creation stamps carry whole seconds, as the apiserver stores them.
	now := time.Now().Truncate(time.Second)
	for _, tc := range []struct {
		name string
		// ages is how long ago each member was created: one entry for a
		// single-pod Instance, leader then worker for a gang.
		ages    []time.Duration
		requeue workloadtypes.RequeueIntervals
		want    time.Duration
	}{
		{name: "single pod ten seconds into a minute", ages: []time.Duration{10 * time.Second}, want: 50 * time.Second},
		{name: "ahead of a longer cadence", ages: []time.Duration{10 * time.Second}, requeue: workloadtypes.RequeueIntervals{Operation: 2 * time.Minute, Gate: time.Minute}, want: 50 * time.Second},
		{name: "gang, leader older", ages: []time.Duration{40 * time.Second, 10 * time.Second}, want: 20 * time.Second},
		{name: "gang, worker older", ages: []time.Duration{10 * time.Second, 40 * time.Second}, want: 20 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var in workloadtypes.ReconcileInput
			var plan workloadtypes.ComponentPlan
			var pods []client.Object
			if len(tc.ages) == 1 {
				in, plan, pods = crashLoopRepairFixture(t, 1, nil)
			} else {
				in, plan, pods = gangCrashLoopFixture(t, 1, nil)
			}
			in.Clock = clocktesting.NewFakeClock(now)
			in.Requeue = tc.requeue
			for i, age := range tc.ages {
				pods[i].(*corev1.Pod).CreationTimestamp = metav1.NewTime(now.Add(-age))
			}
			c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pods...).Build()
			store := installRepairStore(&in)
			deps := workloadtypes.Deps{Client: c, APIReader: c, Expectations: workloadtypes.NewExpectations()}

			result, err := workload.Reconcile(ctx, deps, in, plan, crashLoopRepairTarget())
			if err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if got := countRestarting(store, 1); got != 0 {
				t.Fatalf("repairs opened = %d, want 0 while every parked pod is inside the grace", got)
			}
			if result.RequeueAfter != tc.want {
				t.Fatalf("result = %+v, want a wake-up in %s, when the oldest parked pod's grace ends", result, tc.want)
			}
		})
	}
}

// restartsInFlight counts the rows under an open Restart.
func (h *recoveryHarness) restartsInFlight() int {
	n := 0
	for _, s := range h.irStatuses() {
		if s.Phase == workloadtypes.InstancePhaseRestarting {
			n++
		}
	}
	return n
}

// TestReconcile_CrashLoopRepair_OpensAtMostTheBatchPerPass is the
// closed-loop story for lifecycle.repairBatchSize: a Component converged
// on v1 has every Instance fall into a crash loop at once, under a budget
// of zero and with no retry ladder configured, so nothing but the limit
// paces the repairs (a configured ladder counts a crash of a promoted pod
// set and admits one rebuild at a time). With a limit of
// three, exactly three repairs open on the first pass and the next three
// on the second, while the first three are still in flight and count for
// nothing; the rest follow on the passes after, and every Instance ends
// Ready on v1 at a bumped Incarnation with no pod beyond the ceiling. A
// gang counts as one: three leader+worker gangs open on the first pass.
// With no limit configured every Instance repairs on the first pass.
// Both restart policies, since the limit belongs to the crash-loop
// trigger and not to the policy.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoopRepair_OpensAtMostTheBatchPerPass(t *testing.T) {
	limit := int32(3)
	for _, tc := range []struct {
		name     string
		gang     bool
		replicas int32
		limit    *int32
		// opensPerPass is how many repairs each pass opens, from the pass
		// the first repair opens on until every Instance is under repair.
		opensPerPass []int
	}{
		{name: "single/limit=3", replicas: 7, limit: &limit, opensPerPass: []int{3, 3, 1}},
		{name: "gang/limit=3", gang: true, replicas: 4, limit: &limit, opensPerPass: []int{3, 1}},
		{name: "single/no limit", replicas: 7, opensPerPass: []int{7}},
	} {
		for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
			t.Run(fmt.Sprintf("%s/%s", tc.name, policy), func(t *testing.T) {
				h := offTargetCrashHarness(t, tc.gang, workloadtypes.UpdateStrategyRecreatePod, 0, 0, policy, tc.replicas)
				h.repairBatchSize = tc.limit
				h.retryPolicy = nil
				for idx := int32(0); idx < tc.replicas; idx++ {
					breakWholeInstance(t, h, idx, crashAtStart)
				}
				h.events = nil

				if !h.run(3, func() bool { return h.restartsRecorded() > 0 }) {
					h.dumpState("after the crash")
					t.Fatalf("no repair opened: a dark Instance's repair is held by nothing")
				}
				opened := 0
				for pass, want := range tc.opensPerPass {
					inFlight := 0
					if pass > 0 {
						inFlight = h.restartsInFlight()
						if inFlight < tc.opensPerPass[pass-1] {
							h.dumpState("before the next batch")
							t.Fatalf("pass %d starts with %d repairs in flight, want at least the %d the pass before opened", pass+1, inFlight, tc.opensPerPass[pass-1])
						}
						h.step()
					}
					if got := h.restartsRecorded() - opened; got != want {
						h.dumpState("after the batch")
						t.Fatalf("pass %d opened %d repairs with %d in flight, want %d: the limit counts the repairs a pass opens, in Instances", pass+1, got, inFlight, want)
					}
					opened += want
				}

				withinTheLimit := func() {
					if ceiling := int(tc.replicas) * len(h.desired.Runners); len(h.livePods()) > ceiling {
						t.Fatalf("%d live pods, want at most %d: a repair never surges", len(h.livePods()), ceiling)
					}
					if n := h.restartsRecorded(); n != int(tc.replicas) {
						t.Fatalf("restarts recorded = %d, want one repair per Instance and no second repair: %v", n, h.events)
					}
				}
				allRepaired := func() bool {
					if !h.settledOn(h.revV1, tc.replicas) {
						return false
					}
					for idx := int32(0); idx < tc.replicas; idx++ {
						if !h.repairedAbove(idx, 1) {
							return false
						}
					}
					return true
				}
				if !h.runWithInvariant(40, allRepaired, withinTheLimit) {
					h.dumpState("after the repairs")
					t.Fatalf("not every Instance returned to serving on v1")
				}
				if h.sawEvent(workloadtypes.EventReasonRepairHeld) {
					t.Fatalf("a repair waiting for the next pass is pacing, not a hold: %v", h.events)
				}
			})
		}
	}
}

// TestReconcile_DarkGang_WedgedLeaderRollsFirst: a gang serves through its
// leader, so a gang whose leader is wedged on the running revision serves
// nothing whatever its worker reports, and a fix pushed over it lands on
// that gang first. Two leader+worker gangs, the leader of the higher index
// crash-looping while its worker stays Ready, the fix pushed under each
// drain-first strategy with one Instance offline at a time, standalone
// and listed in a rollout group with a run open, both crash forms: the
// wedged gang is the first to land the fix, its healthy peer stays in
// rotation until then and rolls after it within the budget, no repair
// opens, and both gangs end on the fix.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-inplace, instance/Ready/spec.revision/boundary@T-ready-crashloop-restart
func TestReconcile_DarkGang_WedgedLeaderRollsFirst(t *testing.T) {
	const replicas = 2
	for _, sc := range offTargetStrategies[1:] {
		for _, roll := range rollShapes {
			for _, form := range []crashForm{crashAtStart, crashAfterUp} {
				t.Run(fmt.Sprintf("%s/%s/%s", sc.strategy, roll.name, form), func(t *testing.T) {
					h := offTargetCrashHarness(t, true, sc.strategy, sc.surge, sc.unavail, workloadtypes.RestartPolicyNone, replicas)
					consults := 0
					if roll.gated {
						h.gate = rollingGroupGate(h, replicas, sc.surge, sc.unavail, &consults)
					}
					const victim = int32(replicas - 1)
					breakInstance(t, h, victim, true, form)
					h.events = nil
					h.setTarget(h.revFixed, fixedImage)
					requireDarkInstanceRollsFirst(t, h, victim, []int32{0}, nil, sc.strategy, sc.surge, sc.unavail,
						func() bool { return h.settledOn(h.revFixed, replicas) })
				})
			}
		}
	}
}

// TestReconcile_GangWithCrashLoopingWorker_RollsInPlanOrder: the
// preference reads service, not health. A gang whose worker crash-loops
// while its leader stays in rotation serves by the Component's own
// reading of its pod set, so replacing it takes a serving pod offline like
// any other start: it keeps its place in plan order, after the lower
// index, and lands the fix within the budget. Two leader+worker gangs, the
// worker of the higher index crash-looping on the running revision, the
// fix pushed standalone under each drain-first strategy with one Instance
// offline at a time: no repair opens under RestartPolicy None, every pod
// created after the push runs the fix, the roll never takes more than its
// budget offline, the lower index lands first, and both gangs end serving
// on the fix.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-inplace, instance/Ready/spec.revision/boundary@T-ready-crashloop-restart
func TestReconcile_GangWithCrashLoopingWorker_RollsInPlanOrder(t *testing.T) {
	const replicas = 2
	for _, sc := range offTargetStrategies[1:] {
		t.Run(string(sc.strategy), func(t *testing.T) {
			h := offTargetCrashHarness(t, true, sc.strategy, sc.surge, sc.unavail, workloadtypes.RestartPolicyNone, replicas)
			const broken = int32(replicas - 1)
			h.crashPod(broken, "worker", crashStartImage)
			h.events = nil
			h.setTarget(h.revFixed, fixedImage)
			bumpedAt := h.clk.Now()
			fixedHash := query.RevisionOf(h.revFixed).Hash()
			var firstLanded []int32
			invariant := func() {
				if h.repairInFlight() {
					h.dumpState("repair opened")
					t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
				}
				if n := escalation.CurrentUnavailableInFlight(h.irStatuses()); n > sc.unavail {
					t.Fatalf("%d Instances offline for the roll, budget %d", n, sc.unavail)
				}
				for _, pod := range h.livePods() {
					if !pod.CreationTimestamp.Time.After(bumpedAt) {
						continue
					}
					if pod.Labels[query.LabelRevisionHash] != fixedHash || pod.Spec.Containers[0].Image != fixedImage {
						h.dumpState("pod created off the fix")
						t.Fatalf("pod %s was created on %s after the fix was pushed", pod.Name, pod.Spec.Containers[0].Image)
					}
				}
				if firstLanded == nil {
					if landed := h.landedOn(h.revFixed); len(landed) > 0 {
						firstLanded = landed
					}
				}
			}
			if !h.runWithInvariant(100, func() bool { return h.settledOn(h.revFixed, replicas) }, invariant) {
				h.dumpState("after the bump")
				t.Fatalf("the Component never settled on the fixed revision")
			}
			if len(firstLanded) != 1 || firstLanded[0] != 0 {
				t.Fatalf("first to land the fix = %v, want the lower index: a gang in rotation through its leader keeps its place in plan order", firstLanded)
			}
			if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
				t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
			}
		})
	}
}

// The faults that wedge a running pod so the crash-loop repair opens on
// it once the stuck-pod grace has elapsed, under every restart policy.
var openRepairFaults = []struct {
	name  string
	image string
}{
	{"crash at start", crashStartImage},
	{"image cannot be pulled", badImage},
}

// scaleBesideRepairHarness is four single-pod Instances settled on v1
// under restart policy None, with the kubelet termination model on: a
// deleted pod stays Terminating for longer than a pass, so an operation
// that lands right after a repair opens finds the old pod still there
// and the rebuilt one not yet created, the window a scale in the field
// lands in when the operator acts on a row that reads Restarting.
func scaleBesideRepairHarness(t *testing.T) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, false)
	h.atomicStatus = true
	h.recorder = record.NewFakeRecorder(64)
	h.replicas = 4
	none := workloadtypes.RestartPolicyNone
	h.lifecycle.RestartPolicy = &none
	h.podGrace = 3 * recoveryStepFloor
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 4) }) {
		h.dumpState("initial create")
		t.Fatalf("four instances never settled on v1")
	}
	return h
}

// openRepairOn wedges the Instance at idx with image and runs until its
// repair is open: the row reads Restarting and its old pod is deleted,
// held Terminating by the termination model. Returns the Instance's
// incarnation before the repair.
func openRepairOn(t *testing.T, h *recoveryHarness, idx int32, image string) int64 {
	t.Helper()
	before := h.instance(idx).Incarnation
	h.crashPod(idx, "", image)
	h.events = nil
	if !h.run(10, h.repairInFlight) {
		h.dumpState("waiting for the repair")
		t.Fatalf("no repair opened on instance %d within the stuck-pod grace", idx)
	}
	if n := len(h.podsOf(idx)); n != 0 {
		h.dumpState("repair opened")
		t.Fatalf("instance %d still has %d live pod(s) after its repair opened; want the old pod Terminating", idx, n)
	}
	if n := len(podObjectsOf(h, idx)); n != 1 {
		h.dumpState("repair opened")
		t.Fatalf("instance %d has %d pod object(s) after its repair opened; want the old pod held Terminating", idx, n)
	}
	return before
}

// requireIdentitiesKept fails when any of the Instances changed pods or
// incarnation since before was recorded.
func requireIdentitiesKept(t *testing.T, h *recoveryHarness, before map[int32]string, label string) {
	t.Helper()
	for idx, want := range before {
		if got := h.instanceIdentity(idx); got != want {
			h.dumpState(label)
			t.Fatalf("instance %d should have kept its pods across the %s:\n got %q\nwant %q", idx, label, got, want)
		}
	}
}

// A scale-up that lands while a repair is open adds exactly one Instance.
//
// Four single-pod Instances under restart policy None. The pod of
// Instance 2 is wedged on the running revision; once it has sat in its
// terminal waiting state past the stuck-pod grace the repair opens: the
// row reads Restarting and the old pod is deleted. In that window, the old
// pod still Terminating and the rebuilt one not yet created, the operator
// scales from four to five. The repair keeps index 2 and rebuilds it under
// its own index once the name clears; the create pass adds index 4 and no
// other; the healthy Instances keep their pods; the Component settles with
// five Instances Ready on v1 and a RestartTriggered event names Instance 2.
// No index above 4 exists at any point.
//
// Cells: instance/Restart/Drain/spec.replicasUp/before
func TestScaleUp_BesideAnOpenRepair_AddsExactlyOneInstance(t *testing.T) {
	const broken = int32(2)
	for _, fault := range openRepairFaults {
		t.Run(fault.name, func(t *testing.T) {
			h := scaleBesideRepairHarness(t)
			incarnationBefore := openRepairOn(t, h, broken, fault.image)
			healthy := map[int32]string{}
			for _, idx := range []int32{0, 1, 3} {
				healthy[idx] = h.instanceIdentity(idx)
			}

			h.replicas = 5
			h.setTarget(h.revV1, goodImage)
			withinFive := func() {
				indices := observedIndices(h)
				if len(indices) > 0 && indices[len(indices)-1] > 4 {
					h.dumpState("scale-up beside the repair")
					t.Fatalf("an index above 4 exists: the scale-up minted a second new Instance beside the repair; indices %s", indicesString(indices))
				}
				if n := len(h.irStatuses()); n > 5 {
					h.dumpState("scale-up beside the repair")
					t.Fatalf("%d rows for a Component of five", n)
				}
			}
			if !h.runWithInvariant(40, func() bool { return h.settledOn(h.revV1, 5) }, withinFive) {
				h.dumpState("scale-up beside the repair")
				t.Fatalf("the component never settled with five instances on v1")
			}

			if got := observedIndices(h); indicesString(got) != "[0 1 2 3 4]" {
				t.Fatalf("indices after the scale-up = %s, want [0 1 2 3 4]: one new Instance beside the rebuilt one", indicesString(got))
			}
			requireIdentitiesKept(t, h, healthy, "scale-up beside the repair")
			if row := h.instance(broken); row.Incarnation != incarnationBefore+1 {
				t.Fatalf("instance %d incarnation = %d, want %d: rebuilt exactly once under its own index", broken, row.Incarnation, incarnationBefore+1)
			}
			if !h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
				t.Fatalf("no RestartTriggered event names the rebuilt Instance: %v", h.events)
			}
		})
	}
}

// A scale-down that lands while a repair is open removes the broken
// Instance first.
//
// The same opening: Instance 2's repair is open, its old pod Terminating.
// The operator scales from four to two. The plan keeps the two lowest
// Instances in rotation, 0 and 1; the broken Instance 2 and the highest
// healthy one, 3, leave, the delete wave taking the broken row over from
// its repair. The survivors keep their pods, nothing is rebuilt, and each
// removed row is gone by the end of the pass that finds its pods gone.
// The Component settles with two Instances Ready on v1.
//
// Cells: instance/Restart/Drain/spec.replicasDown/before
func TestScaleDown_BesideAnOpenRepair_RemovesTheBrokenInstanceFirst(t *testing.T) {
	const broken = int32(2)
	for _, fault := range openRepairFaults {
		t.Run(fault.name, func(t *testing.T) {
			h := scaleBesideRepairHarness(t)
			openRepairOn(t, h, broken, fault.image)
			kept := map[int32]string{0: h.instanceIdentity(0), 1: h.instanceIdentity(1)}

			h.replicas = 2
			h.setTarget(h.revV1, goodImage)
			podsGoneBeforePass := map[int32]bool{}
			rowsFollowPods := func() {
				for _, idx := range []int32{broken, 3} {
					if podsGoneBeforePass[idx] && h.instance(idx) != nil {
						h.dumpState("scale-down beside the repair")
						t.Fatalf("instance %d has no pod left yet its row survived the pass that found them gone: %+v", idx, h.instance(idx))
					}
					podsGoneBeforePass[idx] = len(podObjectsOf(h, idx)) == 0
				}
				if len(h.irStatuses()) > 4 {
					h.dumpState("scale-down beside the repair")
					t.Fatalf("a scale-down created a row")
				}
			}
			if !h.runWithInvariant(40, func() bool { return h.settledOn(h.revV1, 2) }, rowsFollowPods) {
				h.dumpState("scale-down beside the repair")
				t.Fatalf("the component never settled with two instances on v1")
			}

			for _, idx := range []int32{broken, 3} {
				if h.instance(idx) != nil || len(podObjectsOf(h, idx)) != 0 {
					h.dumpState("scale-down beside the repair")
					t.Fatalf("instance %d should have left: row=%+v pods=%d", idx, h.instance(idx), len(podObjectsOf(h, idx)))
				}
			}
			requireIdentitiesKept(t, h, kept, "scale-down beside the repair")
			if got := observedIndices(h); indicesString(got) != "[0 1]" {
				t.Fatalf("indices after the scale-down = %s, want [0 1]", indicesString(got))
			}
		})
	}
}

// TestReconcile_GangWithParkedWorker_LandsTheFixInsideTheGroupBudget: the
// coordination gate counts a gang as serving only when every member is,
// so a gang whose worker is parked beside a serving leader is already
// inside the gate's unavailability; a drain-first start on that gang
// takes nothing further out of the gate's count and skips the consult,
// while the per-Component budget still charges it, because its leader
// does leave rotation. Two leader+worker gangs listed in a rollout group
// with a run open and a budget of one Instance offline, the worker of the
// higher index crash-looping on the running revision while its leader
// serves, the fix pushed under each drain-first strategy and both restart
// policies. With the worker parked for good, the roll cannot wait for the
// gang to serve again: the healthy gang's start is held by the gate while
// the broken gang is out of the count, the broken gang is the first to
// land the fix with its peer untouched and in rotation until then, the
// peer follows within the budget, no repair opens and both gangs end
// serving on the fix. With a worker that keeps coming back between
// crashes the gate's count changes pass by pass, so only the end state
// and the budget are asserted.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-recreate, instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-inplace, instance/Ready/spec.revision/boundary@T-ready-crashloop-restart
func TestReconcile_GangWithParkedWorker_LandsTheFixInsideTheGroupBudget(t *testing.T) {
	const replicas = 2
	for _, sc := range offTargetStrategies[1:] {
		for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
			for _, form := range []crashForm{crashAtStart, crashAfterUp} {
				t.Run(fmt.Sprintf("%s/%s/%s", sc.strategy, policy, form), func(t *testing.T) {
					h := offTargetCrashHarness(t, true, sc.strategy, sc.surge, sc.unavail, policy, replicas)
					consults, denials := 0, 0
					groupGate := rollingGroupGate(h, replicas, sc.surge, sc.unavail, &consults)
					h.gate = func(index int32, from string, strategy workloadtypes.UpdateStrategyType, inFlight workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
						allowed, gate, reason := groupGate(index, from, strategy, inFlight)
						if !allowed {
							denials++
						}
						return allowed, gate, reason
					}
					const broken = int32(replicas - 1)
					image := crashStartImage
					if form == crashAfterUp {
						image = crashLoadImage
					}
					h.crashPod(broken, "worker", image)
					h.events = nil
					h.setTarget(h.revFixed, fixedImage)
					done := func() bool { return h.settledOn(h.revFixed, replicas) }
					if form == crashAfterUp {
						requireRollLandsWithinBudget(t, h, sc.strategy, sc.surge, sc.unavail, done)
						return
					}
					requireDarkInstanceRollsFirst(t, h, broken, []int32{0}, nil, sc.strategy, sc.surge, sc.unavail, done)
					if consults == 0 || denials == 0 {
						t.Fatalf("gate consults = %d, denials = %d: the healthy gang's start is still put to the gate, and held while the broken gang is out of the serving count", consults, denials)
					}
				})
			}
		}
	}
}

// requireRollLandsWithinBudget drives the roll on the fixed revision
// until done holds and checks, after every pass, that no repair opens,
// the roll stays inside its budget and every pod created after the bump
// runs the fix.
func requireRollLandsWithinBudget(t *testing.T, h *recoveryHarness, strategy workloadtypes.UpdateStrategyType, surge, unavail int32, done func() bool) {
	t.Helper()
	bumpedAt := h.clk.Now()
	fixedHash := query.RevisionOf(h.revFixed).Hash()
	invariant := func() {
		if h.repairInFlight() {
			h.dumpState("repair opened")
			t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
		}
		rollStaysWithinBudget(t, h, strategy, surge, unavail)
		for _, pod := range h.livePods() {
			if !pod.CreationTimestamp.Time.After(bumpedAt) {
				continue
			}
			if pod.Labels[query.LabelRevisionHash] != fixedHash || pod.Spec.Containers[0].Image != fixedImage {
				h.dumpState("pod created off the fix")
				t.Fatalf("pod %s was created on %s after the fix was pushed", pod.Name, pod.Spec.Containers[0].Image)
			}
		}
	}
	if !h.runWithInvariant(100, done, invariant) {
		h.dumpState("after the bump")
		t.Fatalf("the roll never reached its end state")
	}
	if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
		t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
	}
}

// TestReconcile_GangWithParkedWorker_RepairOpensInsideTheGroupBudget: the
// steady-state form of the same self-count. A gang whose worker is
// parked beside a serving leader is already out of the coordination
// gate's serving count, so its crash-loop repair is not put to the gate:
// consulting it would charge the repair for the outage it ends, and under
// a group budget of one the gang would never be rebuilt. The per-Component
// budget still decides the repair, because the leader does leave
// rotation. Two leader+worker gangs converged with a rollout group in
// front of them, the worker of the higher index crash-looping on the
// running revision, both restart policies, both crash forms, the group's
// gate answering as it does with no run open and with one open: under a
// per-Component budget of one the repair opens, rebuilds the gang Ready
// on its revision while the healthy peer never leaves rotation, and no
// hold is announced; under a budget of zero the repair stays held by the
// budget, named as such, and the gang is never rebuilt. The held case is
// driven with the worker parked for good: a worker that comes back
// between crashes also arms RecreateInstanceOnPodRestart's own
// container-restart trigger, which no layer admits.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_GangWithParkedWorker_RepairOpensInsideTheGroupBudget(t *testing.T) {
	const replicas = 2
	for _, maxUnavailable := range []int32{1, 0} {
		forms := []crashForm{crashAtStart, crashAfterUp}
		if maxUnavailable == 0 {
			forms = forms[:1]
		}
		for _, gate := range steadyStateGroupGates {
			for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
				for _, form := range forms {
					t.Run(fmt.Sprintf("maxUnavailable=%d/%s/%s/%s", maxUnavailable, gate.name, policy, form), func(t *testing.T) {
						h := offTargetCrashHarness(t, true, workloadtypes.UpdateStrategyRecreatePod, 0, maxUnavailable, policy, replicas)
						consults := 0
						h.gate = gate.build(h, replicas, maxUnavailable, &consults)
						const peer, broken = int32(0), int32(replicas - 1)
						image := crashStartImage
						if form == crashAfterUp {
							image = crashLoadImage
						}
						h.crashPod(broken, "worker", image)
						h.events = nil

						peerStaysInRotation := func() {
							if ceiling := replicas * len(h.desired.Runners); len(h.livePods()) > ceiling {
								t.Fatalf("%d live pods, want at most %d: a repair never surges", len(h.livePods()), ceiling)
							}
							if !h.instanceInRotation(peer) || !h.atIncarnation(peer, 1) {
								h.dumpState("peer out of rotation")
								t.Fatalf("the healthy peer left rotation while the broken gang was repaired")
							}
						}
						repaired := func() bool { return h.settledOn(h.revV1, replicas) && h.repairedAbove(broken, 1) }
						if maxUnavailable == 0 {
							if h.runWithInvariant(40, repaired, peerStaysInRotation) {
								t.Fatalf("the repair opened under a budget of zero: it takes the serving leader offline and must stay budgeted")
							}
							if !h.sawEventWith(workloadtypes.EventReasonRepairHeld, "unavailability budget 0") {
								t.Fatalf("the hold must be announced naming the budget: %v", h.events)
							}
						} else {
							if !h.runWithInvariant(40, repaired, peerStaysInRotation) {
								h.dumpState("after the crash")
								t.Fatalf("the broken gang was never repaired: held by a gate that already counts its outage")
							}
							if !h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
								t.Fatalf("the repair must be recorded on the Instance: %v", h.events)
							}
							if h.sawEvent(workloadtypes.EventReasonRepairHeld) {
								t.Fatalf("a repair was announced held: %v", h.events)
							}
						}
						if consults != 0 {
							t.Fatalf("gate consults = %d, want 0: a repair of an Instance the gate's serving count already excludes is not put to the gate", consults)
						}
					})
				}
			}
		}
	}
}

// TestReconcile_GroupedRoll_BreakAfterPush_KeepsHealthyInstancesServing is
// the closed-loop story for a Component bumped in a rolling group whose
// highest Instance breaks on the running revision right after the push,
// once the first Instance's surge is already in flight. The break is the
// only capacity the Component loses: at every pass the healthy Instances
// stay in rotation, so the Instances serving never drop below N-1, and no
// healthy Instance leaves its revision before the broken one lands the
// fix. The surge already in flight finishes its cycle, the broken Instance
// takes the slot it frees and is the next to land, serving is back at N
// from that landing to the end, no repair opens under either restart
// policy, no pod is created on the broken revision, and the surge budget
// holds throughout. The next-to-land order is pinned for a pod that dies
// at every start; a pod that dies after Ready is up between its crashes,
// serves by the Component's own reading of its pod set in those windows,
// and keeps its place in plan order, so only the floor is pinned for it.
// Single-pod and leader+worker shapes, both crash forms, both restart
// policies, standalone and listed in a rolling group.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-surge, instance/Ready/pod.containerRestart/boundary@T-ready-surge, instance/Ready/spec.revision/boundary@T-ready-crashloop-restart
func TestReconcile_GroupedRoll_BreakAfterPush_KeepsHealthyInstancesServing(t *testing.T) {
	const surge, unavail = int32(1), int32(0)
	for _, gang := range []bool{false, true} {
		shape, replicas := "single", int32(4)
		if gang {
			shape, replicas = "gang", 2
		}
		for _, roll := range rollShapes {
			for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
				for _, form := range []crashForm{crashAtStart, crashAfterUp} {
					t.Run(fmt.Sprintf("%s/%s/%s/%s", shape, roll.name, policy, form), func(t *testing.T) {
						h := offTargetCrashHarness(t, gang, workloadtypes.UpdateStrategySurgeThenDrain, surge, unavail, policy, replicas)
						consults := 0
						if roll.gated {
							h.gate = rollingGroupGate(h, replicas, surge, unavail, &consults)
						}
						h.events = nil
						bumpedAt := h.clk.Now()
						h.setTarget(h.revFixed, fixedImage)
						if !h.run(3, func() bool { return escalation.CurrentSurgeInFlight(h.irStatuses()) == 1 }) {
							h.dumpState("after the push")
							t.Fatalf("the push opened no surge")
						}
						victim := replicas - 1
						breakInstance(t, h, victim, gang, form)
						requireBreakAfterPushKeepsHealthyServing(t, h, victim, replicas, surge, bumpedAt, form == crashAtStart)
					})
				}
			}
		}
	}
}

// requireBreakAfterPushKeepsHealthyServing drives a roll that has one
// surge in flight and the Instance at victim freshly broken on v1 until
// the Component settles on the fix, and checks after every pass that the
// break is the only capacity the roll costs: serving never drops below
// replicas-1 while the broken Instance stands, and never below replicas
// once no pod runs its crash image; no repair opens; the surge budget
// holds; every pod created after bumpedAt runs the fix. With dark set,
// the broken Instance serves nothing at every pass, so the Instances
// neither in flight nor broken must stay untouched on v1 and in rotation
// until it lands: it is the next to land after the surge that was already
// open.
func requireBreakAfterPushKeepsHealthyServing(t *testing.T, h *recoveryHarness, victim, replicas, surge int32, bumpedAt time.Time, dark bool) {
	t.Helper()
	fixedHash := query.RevisionOf(h.revFixed).Hash()
	var healthy []int32
	for idx := int32(1); idx < victim; idx++ {
		healthy = append(healthy, idx)
	}
	brokenPods := func() int {
		n := 0
		for _, pod := range h.livePods() {
			if image := pod.Spec.Containers[0].Image; image == crashStartImage || image == crashLoadImage {
				n++
			}
		}
		return n
	}
	victimLanded := false
	invariant := func() {
		if h.repairInFlight() {
			h.dumpState("repair opened")
			t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
		}
		if n := escalation.CurrentSurgeInFlight(h.irStatuses()); n > surge {
			t.Fatalf("%d surges in flight, budget %d", n, surge)
		}
		for _, pod := range h.livePods() {
			if !pod.CreationTimestamp.Time.After(bumpedAt) {
				continue
			}
			if pod.Labels[query.LabelRevisionHash] != fixedHash || pod.Spec.Containers[0].Image != fixedImage {
				h.dumpState("pod created off the fix")
				t.Fatalf("pod %s was created on %s after the fix was pushed", pod.Name, pod.Spec.Containers[0].Image)
			}
		}
		if !victimLanded && brokenPods() == 0 {
			victimLanded = true
		}
		floor := replicas - 1
		if victimLanded {
			floor = replicas
		}
		if n := h.servingInstances(); n < floor {
			h.dumpState("below the floor")
			t.Fatalf("%d Instances serving, floor %d (broken Instance landed the fix: %v)", n, floor, victimLanded)
		}
		if victimLanded || !dark {
			return
		}
		for _, peer := range healthy {
			if !h.untouchedOn(peer, h.revV1) || !h.instanceServes(peer) {
				h.dumpState("healthy peer taken first")
				t.Fatalf("instance %d left v1 before the broken instance %d landed the fix", peer, victim)
			}
		}
	}
	if !h.runWithInvariant(120, func() bool { return h.settledOn(h.revFixed, replicas) }, invariant) {
		h.dumpState("after the bump")
		t.Fatalf("the Component never settled on the fixed revision")
	}
	if !victimLanded {
		t.Fatalf("the broken Instance never landed the fix")
	}
	if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
		t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
	}
}

// failedRepairWithoutPods reports the index of a row parked Failed with
// its Restart operation preserved and no live pod behind it, or -1 when no
// row reads that way. Such a row has no owner: the repair reads it as a
// spent attempt whose set is incomplete, the Create pass as a parked
// operation, and the roll as a row already on its revision.
func failedRepairWithoutPods(h *recoveryHarness) int32 {
	for _, s := range h.irStatuses() {
		if parkedRepair(h, s.Index) && len(h.podsOf(s.Index)) == 0 {
			return s.Index
		}
	}
	return -1
}

// A promoted runner that crash-loops after it served, on a pod older than
// the stuck-pod grace: the policy's repair and the stuck-pod escalation
// read that pod in the same reconcile. The repair owns the pod's
// replacement, so no pass leaves the row Failed with its Restart
// operation and no pod behind it, and the Instance serves again, rebuilt
// at a new incarnation, within a bounded number of passes. Two readings
// meet the pod: a single-pod Instance whose crash lands while the roll
// still has Instances to move, so its pod disagrees with the Component's
// current revision, and a gang whose worker crash-loops under a routed
// Service, where the leader's drain takes a further pass.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Restart/Drain/pod.waiting[CrashLoopBackOff]/before
func TestCrashAfterPromotion_RepairNeverOutlivesItsPodSet(t *testing.T) {
	for _, tc := range []struct {
		name     string
		multiPod bool
		routed   bool
		replicas int32
		// midRoll crashes the first Instance the roll promotes while the
		// others still run the previous revision.
		midRoll bool
		runner  string
	}{
		{name: "four single-pod Instances under RecreatePod maxUnavailable 1, the crash lands mid-roll", replicas: 4, midRoll: true},
		{name: "a leader+worker gang under a routed Service, the worker crash-loops", multiPod: true, routed: true, replicas: 1, runner: workloadtypes.RunnerWorker},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarnessFor(t, tc.multiPod, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(256)
			h.replicas = tc.replicas
			h.routed = tc.routed
			policy := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle.RestartPolicy = &policy
			h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
			if !h.run(60, func() bool { return h.settledOn(h.revV1, tc.replicas) }) {
				h.dumpState("initial create")
				t.Fatalf("initial create never settled on v1 for %d instances", tc.replicas)
			}
			// The pod set holds Ready well past the grace before it breaks.
			for i := 0; i < 3; i++ {
				h.step()
			}

			broken := int32(0)
			if tc.midRoll {
				h.setTarget(h.revFixed, fixedImage)
				promoted := func() bool {
					for _, s := range h.irStatuses() {
						if s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && s.RunningRevision == h.revFixed.Name {
							broken = s.Index
							return true
						}
					}
					return false
				}
				if !h.run(20, promoted) || h.currentRevision == h.revFixed.Name {
					h.dumpState("mid-roll")
					t.Fatalf("no Instance was promoted on %s while the roll still had Instances to move", h.revFixed.Name)
				}
				h.step()
			}
			before := h.instance(broken).Incarnation
			h.crashPod(broken, tc.runner, crashStartImage)

			const bound = 12
			servesAgain := func() bool {
				s := h.instance(broken)
				return s != nil && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil &&
					s.Incarnation > before && servingReady(h, broken, len(h.desired.Runners))
			}
			pass := 0
			h.runWithInvariant(bound, servesAgain, func() {
				pass++
				if idx := failedRepairWithoutPods(h); idx >= 0 {
					h.dumpState("repair outlived its pod set")
					t.Fatalf("pass %d: Instance %d reads Failed with its Restart operation and no pod behind it: %+v (events=%v)",
						pass, idx, *h.instance(idx), h.events)
				}
			})
			if !servesAgain() {
				h.dumpState("not serving again")
				t.Fatalf("Instance %d did not serve again at a new incarnation within %d passes of its crash: %+v (events=%v)",
					broken, bound, *h.instance(broken), h.events)
			}
		})
	}
}

// A post-Ready crash whose rebuild wedges from birth parks the repair
// through the stuck-pod escalation, with the wedged set behind it. The
// park has two exits and needs nothing else:
// the repair re-arms on the ladder once its delay elapses and heals, or,
// with no ladder configured, a corrected revision takes the Instance.
// Neither path passes through a Failed row that holds its Restart
// operation with no pod.
//
// Cells: instance/Restart/Drain/pod.waiting[CrashLoopBackOff]/before, instance/Failed/Repair/timer.repairRetry/before, instance/Failed/spec.revision/before
func TestRepairParkedOnItsRebuild_ExitsThroughTheLadderOrTheCorrectedPush(t *testing.T) {
	for _, tc := range []struct {
		name   string
		ladder *workloadtypes.RetryPolicy
		push   bool
	}{
		{name: "the ladder re-arms the repair", ladder: retryLadder(3, time.Minute)},
		{name: "no ladder, a corrected revision takes the Instance", push: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRestartHarness(t, 1)
			h.recorder = record.NewFakeRecorder(256)
			h.retryPolicy = tc.ladder
			for i := 0; i < 3; i++ {
				h.step()
			}
			before := h.instance(0).Incarnation

			// The serving pod crash-loops; every pod built from now on parks
			// in the same loop and stays parked after the cause is gone.
			h.armWedge("CrashLoopBackOff", true)
			h.crashPod(0, "", crashStartImage)
			noOrphanedRepair := func() {
				if idx := failedRepairWithoutPods(h); idx >= 0 {
					h.dumpState("repair outlived its pod set")
					t.Fatalf("Instance %d reads Failed with its Restart operation and no pod behind it: %+v (events=%v)", idx, *h.instance(idx), h.events)
				}
			}
			if !h.runWithInvariant(20, func() bool { return parkedRepair(h, 0) }, noOrphanedRepair) {
				h.dumpState("park")
				t.Fatalf("the wedged rebuild never parked the repair at Failed (events=%v)", h.events)
			}
			parked := h.instance(0)
			if parked.Incarnation <= before {
				t.Fatalf("the park holds incarnation %d, want the rebuild's, above %d", parked.Incarnation, before)
			}
			if got := len(h.podsOf(0)); got != 1 {
				t.Fatalf("the parked repair has %d pods behind it, want its wedged rebuild", got)
			}

			h.clearWedge()
			if tc.push {
				h.setTarget(h.revFixed, fixedImage)
			}
			if !h.runWithInvariant(40, func() bool { return servingReady(h, 0, 1) }, noOrphanedRepair) {
				h.dumpState("exit")
				t.Fatalf("the parked repair never left Failed (events=%v)", h.events)
			}
			got := h.instance(0)
			if tc.push && got.RunningRevision != h.revFixed.Name {
				t.Errorf("running revision = %q, want the corrected %q", got.RunningRevision, h.revFixed.Name)
			}
			if !tc.push && got.Incarnation != parked.Incarnation+1 {
				t.Errorf("incarnation = %d, want %d: one rebuild on the ladder", got.Incarnation, parked.Incarnation+1)
			}
		})
	}
}

// podsBelowIncarnation reports whether a live pod of the Instance carries
// an incarnation below incarnation: the set a repair drains and deletes.
func podsBelowIncarnation(h *recoveryHarness, idx int32, incarnation int64) bool {
	for _, pod := range h.podsOf(idx) {
		if inc, ok := query.InstanceIncarnationFromLabels(pod); ok && inc < incarnation {
			return true
		}
	}
	return false
}

// A gang's repair drains its surviving leader over a further pass under a
// routed Service, and the attempt's deadline elapses in the pass the
// drain's delete lands. The repair owns the set it is deleting: no pass
// leaves the row Failed with its Restart operation and no pod behind it,
// and the Instance serves again, rebuilt at a new incarnation, within a
// bounded number of passes.
//
// Cells: instance/Restart/Drain/timer.operationDeadline/before, instance/Restart/Drain/pod.deleted[source]/before
func TestDeadlineElapsesAsTheDrainDeletes_RepairKeepsItsPodSet(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.recorder = record.NewFakeRecorder(256)
	h.routed = true
	policy := workloadtypes.RestartPolicyRecreateInstance
	// The deadline ends inside the pass that drains the leader, so it is
	// read as elapsed in the pass the drain's delete lands.
	h.lifecycle = workloadtypes.Lifecycle{
		RestartPolicy:        &policy,
		InstanceReadyTimeout: &metav1.Duration{Duration: recoveryStepFloor / 2},
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.settledOn(h.revV1, 1) }) {
		h.dumpState("initial create")
		t.Fatalf("the gang never settled on v1")
	}
	for i := 0; i < 3; i++ {
		h.step()
	}
	before := h.instance(0).Incarnation

	// The worker is lost; the leader still serves and is drained first.
	h.loseRunner(0, "worker")

	const bound = 12
	servesAgain := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil &&
			s.Incarnation > before && servingReady(h, 0, 2)
	}
	deadlineElapsedDuringDrain := false
	passes := -1
	h.runWithInvariant(bound, servesAgain, func() {
		passes++
		if s := h.instance(0); s != nil && s.Phase == workloadtypes.InstancePhaseRestarting && s.Operation != nil &&
			h.clk.Now().After(s.Operation.Deadline.Time) && podsBelowIncarnation(h, 0, s.Incarnation) {
			deadlineElapsedDuringDrain = true
		}
		if idx := failedRepairWithoutPods(h); idx >= 0 {
			h.dumpState("repair outlived its pod set")
			t.Fatalf("after pass %d: Instance %d reads Failed with its Restart operation and no pod behind it: %+v (events=%v)",
				passes, idx, *h.instance(idx), h.events)
		}
	})
	if !deadlineElapsedDuringDrain {
		h.dumpState("no race")
		t.Fatalf("the deadline never elapsed while the repair still held the set it drains, so the story missed the race (events=%v)", h.events)
	}
	if !servesAgain() {
		h.dumpState("not serving again")
		t.Fatalf("Instance 0 did not serve again at a new incarnation within %d passes of losing its worker: %+v (events=%v)",
			bound, *h.instance(0), h.events)
	}
}

// A repair whose rebuilt pod never comes up is ended by the operation
// deadline with that pod behind it: the park keeps the Restart operation
// and its pod set, and the ladder re-arms the repair once its delay has
// elapsed, which heals the Instance once the fault is gone.
//
// Cells: instance/Restart/Drain/timer.operationDeadline/before, instance/Failed/Repair/timer.repairRetry/before
func TestDeadlineElapsesOnAWedgedRebuild_RepairParksWithItsPodSet(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.recorder = record.NewFakeRecorder(256)
	// Only the deadline ends the attempt: the fast escalation is off.
	h.stuckGrace = 0
	h.retryPolicy = retryLadder(3, time.Minute)
	policy := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle = workloadtypes.Lifecycle{
		RestartPolicy:        &policy,
		InstanceReadyTimeout: &metav1.Duration{Duration: 2 * time.Minute},
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.settledOn(h.revV1, 1) }) {
		h.dumpState("initial create")
		t.Fatalf("the Instance never settled on v1")
	}
	before := h.instance(0).Incarnation

	// The pod is deleted out from under the Instance; every pod built from
	// now on parks in a crash loop and stays parked after the cause is gone.
	h.armWedge("CrashLoopBackOff", true)
	h.losePods(0)
	noOrphanedRepair := func() {
		if idx := failedRepairWithoutPods(h); idx >= 0 {
			h.dumpState("repair outlived its pod set")
			t.Fatalf("Instance %d reads Failed with its Restart operation and no pod behind it: %+v (events=%v)", idx, *h.instance(idx), h.events)
		}
	}
	if !h.runWithInvariant(20, func() bool { return parkedRepair(h, 0) }, noOrphanedRepair) {
		h.dumpState("park")
		t.Fatalf("the deadline never parked the repair at Failed (events=%v)", h.events)
	}
	parked := h.instance(0)
	if parked.LastFailure == nil || parked.LastFailure.Reason != escalation.DeadlineExceededReason {
		t.Fatalf("the park records %+v, want the elapsed deadline", parked.LastFailure)
	}
	if parked.Incarnation <= before {
		t.Fatalf("the park holds incarnation %d, want the rebuild's, above %d", parked.Incarnation, before)
	}
	if got := len(h.podsOf(0)); got != 1 || !h.atIncarnation(0, parked.Incarnation) {
		t.Fatalf("the parked repair has %d pods behind it, want its wedged rebuild at incarnation %d", got, parked.Incarnation)
	}

	h.clearWedge()
	if !h.runWithInvariant(40, func() bool { return servingReady(h, 0, 1) }, noOrphanedRepair) {
		h.dumpState("exit")
		t.Fatalf("the parked repair never left Failed (events=%v)", h.events)
	}
	if got := h.instance(0); got.Incarnation != parked.Incarnation+1 {
		t.Errorf("incarnation = %d, want %d: one rebuild on the ladder", got.Incarnation, parked.Incarnation+1)
	}
}

// A repair's drain deletes the old pod and the node under it then stops
// reporting, with no force-delete policy configured. The pod stays
// Terminating past its own deletion deadline: no kubelet is left to remove
// it, no policy lets the sweep free it, and the stable name it holds keeps
// the rebuild from running. The operation deadline is this state's single
// exit, so the repair parks visibly at Failed with its Restart kept, the
// elapsed deadline on LastFailure and one InstanceFailed warning. A single pod's park
// holds, the close waiting on the object; a gang short of its other member
// re-arms through the lost-member trigger under a fresh deadline, which
// blocks on the same held name. Either way the Instance serves again once
// its kubelet returns and the object goes.
//
// Cells: instance/Restart/Drain/timer.operationDeadline/before, instance/Restart/Drain/pod.stuckTerminating/before, instance/Restart/Drain/pod.nodeLost[NodeNotReady]/before, instance/Failed/Repair/pod.stuckTerminating/before
func TestRepairDrainStuckTerminatingOnADeadNode_ParksAtTheDeadline(t *testing.T) {
	for _, tc := range []struct {
		name string
		gang bool
		pods int
	}{
		{name: "single pod", pods: 1},
		{name: "gang, the leader's node stops", gang: true, pods: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecoveryHarnessFor(t, tc.gang, constants.MainContainerName)
			h.recorder = record.NewFakeRecorder(256)
			policy := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle = workloadtypes.Lifecycle{
				RestartPolicy:        &policy,
				InstanceReadyTimeout: &metav1.Duration{Duration: 4 * recoveryStepFloor},
			}
			// Only the deadline ends the attempt: the fast escalation is off
			// and no ladder re-arms a park. A deleted pod takes a step to
			// terminate, and no force-delete policy is configured.
			h.stuckGrace = 0
			h.retryPolicy = nil
			h.podGrace = recoveryStepFloor
			h.forceDelete = nil
			h.useNodes("node-a", "node-b", "node-c")
			h.setTarget(h.revV1, goodImage)
			if !h.run(30, func() bool { return h.settledOn(h.revV1, 1) }) {
				h.dumpState("initial create")
				t.Fatalf("the Instance never settled on v1")
			}
			before := h.instance(0).Incarnation

			// A serving runner killed once after Ready opens the repair,
			// whose drain deletes the set.
			var victim *corev1.Pod
			for _, pod := range h.podsOf(0) {
				if !tc.gang || pod.Labels[query.LabelRunner] == "leader" {
					victim = pod
				}
			}
			if victim == nil {
				t.Fatalf("no pod of Instance 0 to kill")
			}
			h.killRunnerOnce(victim)
			if !h.run(10, func() bool { return stillTerminating(h, 0) }) {
				h.dumpState("drain")
				t.Fatalf("the repair's drain never deleted the old pod (events=%v)", h.events)
			}
			opened := h.instance(0)
			if opened.Phase != workloadtypes.InstancePhaseRestarting || opened.Operation == nil || opened.Operation.Type != workloadtypes.InstanceOperationRestart {
				t.Fatalf("the kill opened no repair: %+v", *opened)
			}

			// The node under the deleted pod stops reporting before its
			// kubelet finishes the termination: the object stays.
			node := ""
			for _, pod := range podObjectsOf(h, 0) {
				if pod.Name == victim.Name && pod.DeletionTimestamp != nil {
					node = pod.Spec.NodeName
				}
			}
			if node == "" {
				t.Fatalf("the killed pod %s is not Terminating on a node", victim.Name)
			}
			h.failNode(node)

			heldDark := func() {
				if h.sawEvent(workloadtypes.EventReasonPodForceDeleted) {
					t.Fatalf("a pod was force-deleted with no policy configured (events=%v)", h.events)
				}
				if !stillTerminating(h, 0) {
					h.dumpState("object gone")
					t.Fatalf("the old pod left while its kubelet was stopped")
				}
				if n := len(h.podsOf(0)); n != 0 {
					h.dumpState("rebuilt")
					t.Fatalf("%d pod(s) rebuilt under a name the Terminating pod still holds", n)
				}
			}
			parked := func() bool { return parkedRepair(h, 0) }
			h.runWithInvariant(12, parked, heldDark)
			got := h.instance(0)
			if !parked() {
				h.dumpState("past the deadline")
				t.Fatalf("Instance 0 reads %s %v past the deadline of its repair with the old pod stuck Terminating: the row was left with no exit (events=%v)",
					got.Phase, h.clk.Now().Sub(opened.Operation.Deadline.Time).Round(time.Second), h.events)
			}
			if got.LastFailure == nil || got.LastFailure.Reason != escalation.DeadlineExceededReason {
				t.Fatalf("the park records %+v, want the elapsed deadline", got.LastFailure)
			}
			if got.Incarnation <= before {
				t.Fatalf("the park holds incarnation %d, want the repair's, above %d", got.Incarnation, before)
			}
			if len(h.failedWarnings) != 1 {
				t.Fatalf("InstanceFailed warnings = %v, want exactly one for the park", h.failedWarnings)
			}
			if tc.gang {
				// The worker is gone and the Terminating leader counts as a
				// survivor, so the lost-member trigger re-arms the gang under a
				// fresh deadline; the name stays held, so nothing is rebuilt.
				rearmed := func() bool {
					s := h.instance(0)
					return s != nil && s.Phase == workloadtypes.InstancePhaseRestarting && s.Incarnation > got.Incarnation
				}
				if !h.runWithInvariant(3, rearmed, heldDark) {
					h.dumpState("re-arm")
					t.Fatalf("the parked gang never re-armed through the lost-member trigger (events=%v)", h.events)
				}
				if n := h.restartsRecorded(); n != 2 {
					t.Fatalf("RestartTriggered events = %d, want 2: the repair and its re-arm", n)
				}
				// The kubelet returns and finishes the termination: the drain
				// completes on the absence and the gang is rebuilt as a whole.
				h.recoverNode(node)
				if !h.run(spentRepairExitPasses, func() bool { return servingReady(h, 0, tc.pods) }) {
					h.dumpState("exit")
					t.Fatalf("the Instance never served again after its node returned (events=%v)", h.events)
				}
				return
			}
			// Parked, the row stays put and the name stays held: nothing is
			// rebuilt and nothing is said twice.
			for i := 0; i < 3; i++ {
				h.step()
				heldDark()
			}
			if s := h.instance(0); !parkedRepair(h, 0) || len(h.failedWarnings) != 1 {
				t.Fatalf("the park did not hold: %+v (warnings=%v)", *s, h.failedWarnings)
			}

			// The kubelet returns and finishes the termination: no live pod
			// is left, so the spent repair closes and the Create pass rebuilds
			// the row as a fresh start under the row's incarnation.
			parkedKeys := podKeys(h.podsOf(0))
			h.recoverNode(node)
			assertFreshStartServes(t, h, got, parkedKeys, tc.pods, 1)
		})
	}
}

// missingKeyShapes are the Instance shapes a missing key is read under:
// one pod, or a gang whose leader alone reads it.
var missingKeyShapes = []struct {
	name   string
	gang   bool
	runner string
	pods   int
}{
	{"single pod", false, "", 1},
	{"gang, the leader reads the key", true, "leader", 2},
}

// missingKeyHarness is replicas Instances settled on v1 under restart
// policy None with no retry ladder, and the missing key armed: every pod
// of runner created from now on waits on it (every pod when runner is
// empty) and starts once it is back.
func missingKeyHarness(t *testing.T, gang bool, runner string, replicas int32) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, gang)
	h.recorder = record.NewFakeRecorder(256)
	h.retryPolicy = nil
	none := workloadtypes.RestartPolicyNone
	h.lifecycle = workloadtypes.Lifecycle{RestartPolicy: &none}
	h.replicas = replicas
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("%d instances never settled on v1", replicas)
	}
	h.armWedge(missingKeyReason, false)
	h.wedgeRunner = runner
	return h
}

// waitingOn is the waiting reason of the pod's first container, "" when
// it is not waiting.
func waitingOn(pod *corev1.Pod) string {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Waiting != nil {
			return cs.State.Waiting.Reason
		}
	}
	return ""
}

// requireWaitsOnMissingKey checks the shape of a Failed row waiting on
// the key: pods live pods, the key-reading runner's pod waiting on it and
// named by the failure record with the kubelet's reason, every other
// member running.
func requireWaitsOnMissingKey(t *testing.T, h *recoveryHarness, idx int32, runner string, pods int) {
	t.Helper()
	row := h.instance(idx)
	if row == nil || row.Phase != workloadtypes.InstancePhaseFailed {
		t.Fatalf("instance %d = %+v, want Failed", idx, row)
	}
	if got := len(h.podsOf(idx)); got != pods {
		h.dumpState("pod set")
		t.Fatalf("instance %d has %d live pods, want %d", idx, got, pods)
	}
	reader := h.podOf(idx, runner)
	if got := waitingOn(reader); got != missingKeyReason {
		t.Fatalf("pod %s waits on %q, want %s", reader.Name, got, missingKeyReason)
	}
	for _, pod := range h.podsOf(idx) {
		if pod.Name != reader.Name && waitingOn(pod) != "" {
			t.Fatalf("pod %s waits on %q, want it running: it reads no key", pod.Name, waitingOn(pod))
		}
	}
	if row.LastFailure == nil || row.LastFailure.Reason != missingKeyReason || row.LastFailure.PodName != reader.Name {
		t.Fatalf("instance %d lastFailure = %+v, want it naming pod %s and %s", idx, row.LastFailure, reader.Name, missingKeyReason)
	}
}

// A settled Instance whose key-reading pod loses its ConfigMap key under
// restart policy None, single pod and leader+worker gang alike. The
// stuck-pod repair opens whatever the policy says and rebuilds the set
// once; the rebuilt key-reading pod waits on the same key, so the row
// parks Failed with its Restart kept and its failure record naming that
// pod, the kubelet's reason and what the park waits for. Nothing re-arms:
// the set stays where the kubelet retries it, the incarnation holds, and
// the warning fires once.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestMissingKey_RepairUnderPolicyNone_ParksNamingTheWaitingPod(t *testing.T) {
	for _, tc := range missingKeyShapes {
		t.Run(tc.name, func(t *testing.T) {
			h := missingKeyHarness(t, tc.gang, tc.runner, 1)
			before := h.instance(0).Incarnation
			h.wedgePod(h.podOf(0, tc.runner), missingKeyReason)
			if !h.run(40, func() bool { return parkedRepair(h, 0) }) {
				h.dumpState("park")
				t.Fatalf("the repair never parked at Failed with its Restart kept")
			}
			parked := h.instance(0)
			if parked.Incarnation != before+1 {
				t.Fatalf("incarnation = %d, want %d: one rebuild under the repair", parked.Incarnation, before+1)
			}
			requireWaitsOnMissingKey(t, h, 0, tc.runner, tc.pods)
			if !h.atIncarnation(0, parked.Incarnation) {
				t.Fatalf("the parked set is not the rebuild at incarnation %d", parked.Incarnation)
			}
			parkedPods := podKeys(h.podsOf(0))

			noted := func() bool {
				row := h.instance(0)
				return row.LastFailure != nil && strings.Contains(row.LastFailure.Message, workloadops.RepairWaitingNote)
			}
			if !h.run(10, noted) {
				t.Fatalf("lastFailure.message = %q, want it to say what the park waits for", h.instance(0).LastFailure.Message)
			}
			h.settle(20)
			got := h.instance(0)
			if !parkedRepair(h, 0) || got.Incarnation != parked.Incarnation || got.Operation.ID != parked.Operation.ID {
				h.dumpState("re-arm")
				t.Fatalf("the park moved: %+v, want the repair kept as parked", got)
			}
			if keys := podKeys(h.podsOf(0)); keys != parkedPods {
				t.Errorf("pods changed under the park: %s, want %s", keys, parkedPods)
			}
			if n := eventCount(h, string(workloadtypes.EventReasonRestartTriggered)); n != 1 {
				t.Errorf("RestartTriggered events = %d, want exactly 1: the repair opened once and never re-armed", n)
			}
			if n := eventCount(h, string(workloadtypes.EventReasonRepairWaitingOnWorkload)); n != 1 {
				t.Errorf("RepairWaitingOnWorkload events = %d, want exactly 1", n)
			}
		})
	}
}

// A scale-up by one beside that park. The new Instance is rendered from
// the same runner, so its key-reading pod waits on the same key; once it
// has sat past the stuck-pod grace the Create attempt is disposed: the
// row reads Failed with no operation and its failure record naming the
// waiting pod and the kubelet's reason, the revision is held, and the pod
// set stays where the kubelet retries it. The parked Instance keeps its
// park and the healthy Instance keeps its pods.
//
// Cells: instance/Create/CreatePods/pod.waiting[CreateContainerConfigError]/before
func TestMissingKey_ScaleUpBesideTheParkedRepair_NewInstanceWaitsOnTheKey(t *testing.T) {
	for _, tc := range missingKeyShapes {
		t.Run(tc.name, func(t *testing.T) {
			h := missingKeyHarness(t, tc.gang, tc.runner, 2)
			h.wedgePod(h.podOf(0, tc.runner), missingKeyReason)
			if !h.run(40, func() bool { return parkedRepair(h, 0) }) {
				h.dumpState("park")
				t.Fatalf("the repair never parked at Failed with its Restart kept")
			}
			parked, healthy := h.instance(0), h.instanceIdentity(1)

			h.replicas = 3
			h.setTarget(h.revV1, goodImage)
			disposed := func() bool {
				row := h.instance(2)
				return row != nil && row.Phase == workloadtypes.InstancePhaseFailed && row.Operation == nil
			}
			if !h.run(40, disposed) {
				h.dumpState("scale-up")
				t.Fatalf("the new Instance never read Failed with its Create disposed")
			}
			requireWaitsOnMissingKey(t, h, 2, tc.runner, tc.pods)
			newPods := podKeys(h.podsOf(2))
			if block := h.findBlock(h.revV1.Name); block == nil || block.State != workloadtypes.RetryBlockHeld {
				t.Fatalf("retry block for v1 = %+v, want Held: the key is the revision's to fix", block)
			}

			h.settle(20)
			if !disposed() || podKeys(h.podsOf(2)) != newPods {
				h.dumpState("settle")
				t.Fatalf("the new Instance moved: %+v with pods %s, want Failed with its set %s kept", h.instance(2), podKeys(h.podsOf(2)), newPods)
			}
			if got := observedIndices(h); indicesString(got) != "[0 1 2]" {
				t.Fatalf("indices = %s, want [0 1 2]: one new Instance beside the park", indicesString(got))
			}
			if got := h.instance(0); !parkedRepair(h, 0) || got.Incarnation != parked.Incarnation {
				t.Fatalf("the parked repair moved under the scale-up: %+v", got)
			}
			requireIdentitiesKept(t, h, map[int32]string{1: healthy}, "scale-up beside the park")
		})
	}
}

// A repair of an Instance that served the pushed revision answers to its
// own retry schedule, not to the push's retry record. Three single-pod
// Instances roll in place to a pushed revision under maxUnavailable 1.
// Instance 0 is patched and serves the revision. Instance 1's patched
// runner never passes readiness, so its attempt ends at the ready timeout
// and the revision's retry record waits in backoff. Instance 0's runner
// restarts after it served, the policy rebuilds it, the cluster has no
// room for the rebuilt pod and the placement grace stops the repair. The
// repair's retry comes due while the record is still in backoff: the
// rebuild starts again at once, on the revision the Instance served, the
// record keeps its one failed attempt for the push, and the push's own
// stopped attempt still waits for the record to come due.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestRepairRetryDue_RecordInBackoffForTheRevisionTheInstanceServed_RebuildStartsAgain(t *testing.T) {
	const (
		replicas       = 3
		readyTimeout   = 10 * time.Minute
		placementGrace = 2 * time.Minute
		retryDelay     = 5 * time.Minute
	)
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(512)
	h.replicas = replicas
	policy := workloadtypes.RestartPolicyRecreateInstance
	maxSurge, maxUnavailable := intstr.FromInt(0), intstr.FromInt(1)
	h.lifecycle = workloadtypes.Lifecycle{
		RestartPolicy:        &policy,
		InstanceReadyTimeout: &metav1.Duration{Duration: readyTimeout},
		UpdateStrategy: &workloadtypes.UpdateStrategy{
			Type:          workloadtypes.UpdateStrategyInPlaceIfPossible,
			RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
		},
	}
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: retryDelay, MaxDelay: 30 * time.Minute, Multiplier: 2}
	h.unschedulableGrace = placementGrace
	h.placementMessage = schedulerMessage
	// Every step moves the clock 30 s, so each wait of the story is read
	// at a known instant.
	h.stepCap = 30 * time.Second
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}

	// The pushed revision's runner dies once, after the first Instance
	// promoted on it has served for a while; every other pod of it runs
	// sound, so that death is the one restart the policy answers.
	h.crashOnceInComponent = true
	h.crashAfterServed = 12
	pushed := h.pushRevision(crashOnceAfterServingImage)

	// Instance 1's patched runner never passes readiness. The fault is set
	// on the container the patch started, which the kubelet model reports
	// running and not yet ready for one pass.
	var unreadyUID k8stypes.UID
	holdReadiness := func() {
		if unreadyUID != "" {
			return
		}
		for _, pod := range h.podsOf(1) {
			if cs := priorContainerStatus(pod); cs != nil && cs.Image == crashOnceAfterServingImage && !podConditionTrue(pod, corev1.ContainersReady) {
				h.readinessFails[pod.UID] = true
				unreadyUID = pod.UID
			}
		}
	}
	secondAttemptOpen := func() bool {
		zero, one := h.instance(0), h.instance(1)
		return zero != nil && zero.Phase == workloadtypes.InstancePhaseReady && zero.RunningRevision == pushed.Name && zero.Operation == nil &&
			one != nil && one.Operation != nil && one.Operation.Type == workloadtypes.InstanceOperationUpdate && unreadyUID != ""
	}
	if !h.runWithInvariant(40, secondAttemptOpen, holdReadiness) {
		h.dumpState("second attempt")
		t.Fatalf("the roll never promoted Instance 0 on %s and opened Instance 1's attempt behind it", pushed.Name)
	}

	// The cluster has no room for any pod created from now on; the pods
	// already placed run on.
	h.placementHeld = true
	repairOpen := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseRestarting
	}
	if !h.runWithInvariant(40, repairOpen, holdReadiness) {
		h.dumpState("runner restart")
		t.Fatalf("the restart policy never rebuilt Instance 0 after its runner died")
	}
	repairStopped := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseFailed && s.Operation != nil &&
			s.Operation.Type == workloadtypes.InstanceOperationRestart && s.LastFailure != nil
	}
	if !h.runWithInvariant(20, repairStopped, holdReadiness) {
		h.dumpState("placement grace")
		t.Fatalf("the placement grace never stopped the repair of Instance 0")
	}
	stopped := *h.instance(0)
	if stopped.LastFailure.Reason != workloadtypes.WaitingReasonUnschedulable || stopped.RunningRevision != pushed.Name {
		t.Fatalf("the story did not run: the repair must stop on the placement grace with Instance 0 still on %s, got %+v", pushed.Name, stopped)
	}
	retryDue := stopped.LastFailure.Time.Add(retryDelay)

	// The push's attempt on Instance 1 ends at the ready timeout and the
	// revision's record waits in backoff past the repair's retry.
	recordInBackoff := func() bool {
		b := h.findBlock(pushed.Name)
		return b != nil && b.State == workloadtypes.RetryBlockBackoff
	}
	if !h.runWithInvariant(40, recordInBackoff, holdReadiness) {
		h.dumpState("ready timeout")
		t.Fatalf("the ready timeout never ended Instance 1's attempt at %s", pushed.Name)
	}
	record := *h.findBlock(pushed.Name)
	if record.AttemptsStarted != 1 || record.NextRetryAt == nil {
		t.Fatalf("the record must count the push's one failed attempt, got %+v", record)
	}
	if !h.clk.Now().Before(retryDue) || !retryDue.Before(record.NextRetryAt.Time) {
		t.Fatalf("the story did not run: the repair's retry (%s) must come due after the record enters backoff (%s) and before it comes due (%s)",
			retryDue.Format(time.TimeOnly), h.clk.Now().Format(time.TimeOnly), record.NextRetryAt.Format(time.TimeOnly))
	}
	attemptStopped := func(s *workloadtypes.InstanceStatus) bool {
		return s != nil && s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationUpdate && s.Operation.Step == workloadtypes.UpdateStepParked
	}
	if one := h.instance(1); !attemptStopped(one) {
		t.Fatalf("Instance 1's attempt must rest stopped behind the record, got %+v", one)
	}

	// The push's stopped attempt stays stopped until its record comes due,
	// whatever the repair does.
	pushWaitsForItsRecord := func() {
		holdReadiness()
		if one := h.instance(1); one != nil && !attemptStopped(one) && h.clk.Now().Before(record.NextRetryAt.Time) {
			h.dumpState("push attempt reopened")
			t.Fatalf("Instance 1's attempt reopened at %s, before its record comes due at %s: %+v",
				h.clk.Now().Format(time.TimeOnly), record.NextRetryAt.Format(time.TimeOnly), one)
		}
	}
	h.runWithInvariant(40, func() bool { return !h.clk.Now().Before(retryDue) }, pushWaitsForItsRecord)
	startedAgain := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseRestarting && s.Incarnation == stopped.Incarnation+1
	}
	if !h.runWithInvariant(2, startedAgain, pushWaitsForItsRecord) {
		hold := ""
		if last := h.lastHold(); last != nil {
			hold = last.Reason
		}
		h.dumpState("retry due")
		t.Fatalf("the repair's retry came due at %s while the record for %s waits in backoff until %s; the rebuild of Instance 0, which served that revision, must start again at once: row %+v, hold %q",
			retryDue.Format(time.TimeOnly), pushed.Name, record.NextRetryAt.Format(time.TimeOnly), *h.instance(0), hold)
	}
	if got := h.instance(0).Operation.RetryCount; got != 1 {
		t.Errorf("the repair's second attempt must count one retry, got %d", got)
	}
	if b := h.findBlock(pushed.Name); b == nil || b.State != workloadtypes.RetryBlockBackoff || b.AttemptsStarted != 1 {
		t.Fatalf("the rebuild is no attempt of the push: the record must keep its one failed attempt in backoff, got %+v", b)
	}

	// The cluster has room again: the rebuilt pod serves and the repair
	// completes on the revision the Instance served, with the push's
	// record untouched.
	h.placementHeld = false
	servesAgain := func() bool {
		s := h.instance(0)
		return s != nil && servingReady(h, 0, 1) && s.RunningRevision == pushed.Name && s.Incarnation == stopped.Incarnation+1
	}
	if !h.runWithInvariant(20, servesAgain, pushWaitsForItsRecord) {
		h.dumpState("rebuilt pod")
		t.Fatalf("Instance 0 never served again on %s from a second rebuild: %+v", pushed.Name, *h.instance(0))
	}
	if b := h.findBlock(pushed.Name); b == nil || b.State != workloadtypes.RetryBlockBackoff || b.AttemptsStarted != 1 {
		t.Fatalf("the repair's completion must leave the push's record as it was, got %+v", b)
	}

	// Once the record comes due the push finishes on its own: Instance 1's
	// runner passes readiness, its attempt reopens, and Instance 2 follows.
	delete(h.readinessFails, unreadyUID)
	if !h.run(60, func() bool { return h.settledOn(pushed, replicas) }) {
		h.dumpState("push end")
		t.Fatalf("the push never settled every Instance on %s", pushed.Name)
	}
	if b := h.findBlock(pushed.Name); b != nil {
		t.Errorf("the promote onto %s must remove its record, got %+v", pushed.Name, b)
	}
}

// TestRepair_RefusedRebuildOfTheServedRevision_RetriesOnTheRepairsSchedule:
// a gang that served version 1 for three hours loses its worker. The
// repair drains the leader, and a validating webhook refuses the first
// rebuild create as an invalid pod spec. Version 1 served, so no retry
// block is written for it: the repair keeps its attempt at Failed with the
// refusal as its failure, nothing is created before its schedule comes due
// one minute later, and the create then goes through. The gang is Ready
// again on version 1 with no operator action and no exhausted-retries
// warning.
//
// Cells: instance/Restart/Drain/api.invalid/before, instance/Failed/Repair/timer.repairRetry/before
func TestRepair_RefusedRebuildOfTheServedRevision_RetriesOnTheRepairsSchedule(t *testing.T) {
	h := newRecoveryHarness(t, true)
	h.recorder = record.NewFakeRecorder(256)
	policy := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &policy
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: time.Minute, MaxDelay: 10 * time.Minute, Multiplier: 2}
	h.driveToReadyOnV1()
	h.clk.Step(3 * time.Hour)
	served := *h.instance(0)

	noBlock := func() {
		if b := h.findBlock(h.revV1.Name); b != nil {
			t.Fatalf("version 1 charged on its retry block %+v: the revision served, so a refusal of its rebuild is not its failure", b)
		}
	}
	h.refuseCreates = 1
	h.loseRunner(0, "worker")
	refused := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseFailed && s.Operation != nil &&
			s.Operation.Type == workloadtypes.InstanceOperationRestart &&
			s.LastFailure != nil && s.LastFailure.Reason == workloadtypes.RejectionReasonInvalidPodSpec
	}
	if !h.runWithInvariant(40, refused, noBlock) {
		h.dumpState("refused rebuild")
		t.Fatalf("the refused rebuild never left the repair waiting at Failed with the refusal as its failure")
	}
	stopped := *h.instance(0)
	due := stopped.LastFailure.Time.Add(time.Minute)
	if n := len(h.podsOf(0)); n != 0 {
		t.Fatalf("%d pod(s) stand after the refusal, want none: the refused create made none", n)
	}

	// Nothing rebuilds the gang before the repair's schedule comes due.
	nothingEarly := func() {
		noBlock()
		if h.clk.Now().Before(due) && len(h.podsOf(0)) != 0 {
			t.Fatalf("pods created at %s, before the repair's retry at %s", h.clk.Now().Format(time.TimeOnly), due.Format(time.TimeOnly))
		}
	}
	retried := func() bool {
		s := h.instance(0)
		return s != nil && s.Incarnation > stopped.Incarnation
	}
	if !h.runWithInvariant(40, retried, nothingEarly) {
		h.dumpState("repair retry")
		t.Fatalf("the repair never issued its create again")
	}
	if !h.runWithInvariant(40, func() bool { return servingReady(h, 0, 2) }, noBlock) {
		h.dumpState("rebuilt gang")
		t.Fatalf("the gang never came back Ready on version 1")
	}
	got := h.instance(0)
	if got.RunningRevision != h.revV1.Name || got.Incarnation != served.Incarnation+2 {
		t.Fatalf("row = %+v, want Ready on %s at incarnation=%d: one rebuild opened the repair and one retried it", got, h.revV1.Name, served.Incarnation+2)
	}
	if n := eventCount(h, string(workloadtypes.EventReasonRepairRetriesExhausted)); n != 0 {
		t.Errorf("RepairRetriesExhausted events = %d, want none: one refusal spends one retry, not the whole schedule", n)
	}
	if n := eventCount(h, "the repair retries on its own schedule"); n != 1 {
		t.Errorf("InstanceRejected events saying the repair retries on its own schedule = %d, want 1", n)
	}
	if n := eventCount(h, "(attempt 1) after"); n != 1 {
		t.Errorf("RestartTriggered events for the second attempt = %d, want 1", n)
	}
}

// TestReconcile_CrashLoopRepair_HeldBesideAnInstanceUpOnlyBetweenItsCrashes:
// two leader+worker gangs under a per-Component unavailability budget of
// one and restart policy None. Gang 1's worker waits in CrashLoopBackOff
// past the grace while its leader serves, so its repair takes a serving
// pod offline and asks the budget. Gang 0's leader keeps dying and the
// kubelet restarts it in place; its latest run is Ready again for 5 s of
// the 60 s window the grace sets, so gang 0 is one Instance down already:
// the repair of gang 1 is held and the hold names gang 0 and its window.
// The budget counts the Instance about to crash again as a repair in
// flight, not by phase alone. Once gang 0's
// leader has held Ready for the window the repair opens.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestReconcile_CrashLoopRepair_HeldBesideAnInstanceUpOnlyBetweenItsCrashes(t *testing.T) {
	cases := []struct {
		name          string
		readyAgainFor time.Duration
		held          bool
	}{
		{name: "Ready again for 5 s of the 60 s window", readyAgainFor: 5 * time.Second, held: true},
		{name: "Ready again for the whole window", readyAgainFor: 90 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			now := time.Now()
			one := intstr.FromInt32(1)
			in, plan, waiting := crashLoopRepairFixture(t, 2, &one)
			clk := clocktesting.NewFakeClock(now)
			in.Clock = clk
			in.DesiredSpec.MultiPod = true
			for idx := range plan.Instances {
				plan.Instances[idx].Runners = []workloadtypes.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
				in.ObservedState.InstanceStatuses[idx].PodCount = 2
				in.ObservedState.InstanceStatuses[idx].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
			}
			restartedLeader := gangPod(restartedEnginePod(0, now, tc.readyAgainFor, ""), "leader")
			pods := []client.Object{
				restartedLeader, gangPod(servingEnginePod(0), "worker"),
				gangPod(servingEnginePod(1), "leader"), gangPod(waiting[1].(*corev1.Pod), "worker"),
			}
			c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pods...).Build()
			store := installRepairStore(&in)
			rec := record.NewFakeRecorder(16)
			deps := workloadtypes.Deps{Client: c, APIReader: c, Recorder: rec, Expectations: workloadtypes.NewExpectations(), Clock: clk}

			result, err := workload.Reconcile(ctx, deps, in, plan, crashLoopRepairTarget())
			if err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if tc.held {
				if got := countRestarting(store, 2); got != 0 {
					t.Fatalf("repairs opened = %d, want 0: gang 0 is up only between its crashes, so gang 1's serving leader stays in rotation", got)
				}
				if result.RequeueAfter <= 0 {
					t.Errorf("result = %+v, want a requeue: the window elapsing raises no watch event", result)
				}
				assertRepairHeld(t, rec, "per-Component unavailability budget 1 exhausted (would become 2); Instance 0 not serving (pod "+
					restartedLeader.Name+" restarted again since Ready, Ready again for less than the 60s window")
				return
			}
			if got := countRestarting(store, 2); got != 1 {
				t.Fatalf("repairs opened = %d, want 1 once gang 0 has held Ready for the window", got)
			}
			if s := store.status(1); s == nil || s.Phase != workloadtypes.InstancePhaseRestarting {
				t.Fatalf("gang 1 = %+v, want its repair open", s)
			}
			assertNoRepairHeld(t, rec)
		})
	}
}

// Repair attempts after a pod or its node fails.

// This file drives the real dispatcher (workload.Reconcile with its
// restart pass, its escalation pass and the retry record) over the
// recovery harness's kubelet, scheduler, node and endpoint models, and
// explores what the engine does when pods break: a runner that exits once
// or on every run, an image that cannot be pulled, a pod whose node is
// lost or whose kubelet stops reporting, a gang short of a member, a pod
// deleted by hand, a pod that never finishes terminating, a cluster with
// no room, a push of a revision that crashes, a move of an Instance; each
// at every moment of a pod's life, with the clock advanced past every
// deadline and grace the operator configured.
//
// Every configuration is explored breadth-first to a bound with a hash of
// visited states, then played through by seeded runs that reach the
// depths the walk does not. At every state the explorer checks that a
// repair is never opened on a promoted set without a failure record
// naming its runner, that no pod of a revision whose retry record holds
// is built afterwards, that a gang under RecreateInstanceOnPodRestart is
// never rebuilt one member at a time, that the engine never errors, and
// that the pod churn stays bounded. At every state the engine has settled
// in, with no deadline or grace left to run, every Instance must either
// serve or name the reason it does not: a Failed row with its cause, a
// wait token on its operation, a hold on the Component, or an event that
// names it. Two pictures the model found are held by lock tests:
// TestRepair_AWaitDuringARebuildKeepsTheRunnersExitRecord holds that a
// wait landing on a repair keeps the runner's exit record, and
// TestRepair_AHeldRepairDoesNotStopTheForceDeleteOfALostNode holds that a
// held repair does not stop the force delete of another Instance's lost
// node; the explorer counts both pictures as known classes.
// OME_REPAIR_HUNT=full widens the sample and the bounds;
// OME_REPAIR_HUNT_ONLY=<text> keeps the configurations whose name carries
// the text, to replay one finding.
//
// The operator's values go in the way the controller loads them: written
// as a controllerconfig.LifecycleConfig, the shape of the
// inferenceservice-config ConfigMap, and parsed by its own loaders; the
// test never sets a duration or a count on the engine's input directly.

func (k repairKnobs) String() string {
	s := fmt.Sprintf("%s/tries=%d", k.deadlines, k.tries)
	if k.shortDelays {
		s += "/short-delays"
	}
	if k.forceDelete {
		s += "/force-delete"
	}
	return s
}

func (s repairShape) String() string {
	if s.pods > 1 {
		return fmt.Sprintf("%d gangs of %d", s.instances, s.pods)
	}
	return fmt.Sprintf("%d single-pod", s.instances)
}

// recoveryHarnessFields is how many fields recoveryHarness carries. The
// snapshot copies each map and slice by hand, so a field added to the
// harness must be added there too; this count is what makes the test
// say so instead of sharing state between branches.
const recoveryHarnessFields = 99

// TestRepair_ReplayPath replays one path of a report under one
// configuration and logs the picture after every pass, for a reader who
// wants to watch a finding happen. It runs only when OME_REPAIR_HUNT_PATH
// names the path (moves joined by " -> ") and OME_REPAIR_HUNT_ONLY the
// configuration.
func TestRepair_ReplayPath(t *testing.T) {
	text := os.Getenv("OME_REPAIR_HUNT_PATH")
	only := os.Getenv("OME_REPAIR_HUNT_ONLY")
	if text == "" || only == "" {
		t.Skip("set OME_REPAIR_HUNT_PATH and OME_REPAIR_HUNT_ONLY to replay a path")
	}
	configs := repairConfigs(true, func(c repairConfig) bool { return strings.Contains(c.String(), only) })
	if len(configs) == 0 {
		t.Fatalf("no configuration carries %q", only)
	}
	w := newRepairWorld(t, configs[0])
	t.Logf("configuration: %s", configs[0])
	n := w.start()
	for _, part := range strings.Split(text, "->") {
		mv, err := parseRepairMove(strings.TrimSpace(part))
		if err != nil {
			t.Fatal(err)
		}
		h := w.restore(n.snap)
		child := &repairNode{mem: n.mem.clone(), path: append(append([]repairMove(nil), n.path...), mv)}
		child.mem.eventsAt = len(h.events)
		child.mem.roll.noteMove(mv)
		for i := 0; i < mv.after; i++ {
			w.pass(child, h)
			t.Logf("after %d pass(es) before %s, clock +%s:\n      %s", i+1, mv, h.clk.Now().Sub(n.snap.now).Round(time.Second), w.picture(h))
		}
		w.play(child, h, mv)
		t.Logf("move %s landed, clock +%s:\n      %s", mv, h.clk.Now().Sub(n.snap.now).Round(time.Second), w.picture(h))
		prev := w.key(h)
		for i := 0; i < w.settlePasses; i++ {
			w.pass(child, h)
			k := w.key(h)
			t.Logf("pass %d after %s, clock +%s, timers=%v:\n      %s", i+1, mv, h.clk.Now().Sub(n.snap.now).Round(time.Second), w.timerKinds(h), w.picture(h))
			if k == prev {
				child.quiet = true
				break
			}
			prev = k
		}
		w.finish(child, h)
		for _, f := range child.found {
			t.Logf("finding %s: %s", f.class, f.message)
		}
		n = child
	}
}

// repairLockWorld is the world the two locks below run in: eight single-pod
// Instances under RecreateInstanceOnPodRestart and the chart's values, with
// the force-delete policy on when a lock needs it.
func repairLockWorld(t *testing.T, forceDelete bool) *repairWorld {
	t.Helper()
	cfg := repairConfig{shape: repairShape{8, 1}, policy: v1beta1.InstanceRestartPolicyRecreateInstance,
		knobs: repairKnobs{deadlines: "chart", tries: 3, forceDelete: forceDelete}, story: storyRoom}
	return newRepairWorld(t, cfg)
}

// TestRepair_AWaitDuringARebuildKeepsTheRunnersExitRecord: Instance 0's
// runner exits once after it served, and the engine rebuilds the Instance
// at once, recording the exit on the row. The rebuilt pod then waits: for
// room on the cluster, or for the apiserver's admission webhook. The wait
// must not replace the exit record: when the wait ends and the rebuilt
// pod's runner exits again inside the crash window, the engine reads the
// rebuilt set's death, counts it on the running revision's retry record
// and makes the next rebuild wait for the schedule.
func TestRepair_AWaitDuringARebuildKeepsTheRunnersExitRecord(t *testing.T) {
	// The rebuilt pod must be created inside the crash window after the
	// exit (the stuck-pod grace, 60 s under the chart's values): the
	// scheduler's wait holds a pod that already exists, so the tick to
	// the next timer is free; the webhook's wait holds the create itself,
	// and the tick would land it one second past the window, where the
	// next death is a steady-state break by design.
	for _, wait := range []struct {
		name  string
		moves []string
	}{
		{"no room on the cluster", []string{"exit@0", "no-room", "tick", "room-back"}},
		{"the admission webhook unreachable", []string{"exit@0", "webhook-down", "webhook-back"}},
	} {
		t.Run(wait.name, func(t *testing.T) {
			w := repairLockWorld(t, false)
			n := w.walk(w.root(), wait.moves...)
			h := w.restore(n.snap)
			s := h.instance(0)
			if s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Incarnation != 2 || !w.servingSet(h, 0) {
				t.Fatalf("the rebuilt Instance 0 should serve at incarnation 2 once the wait ends; picture:\n%s", w.picture(h))
			}
			if s.LastFailure == nil || s.LastFailure.ContainerName == "" {
				t.Errorf("the rebuilt Instance 0 carries no failure record naming its runner after the wait (%s); the next death of its set cannot be read as the set's", terminationText(s.LastFailure))
			}
			restarts := eventsNaming(h, workloadtypes.EventReasonRestartTriggered, 0)
			n = w.walk(n, "exit@0+1p")
			h = w.restore(n.snap)
			if b := h.findBlock(h.revV1.Name); b == nil {
				t.Errorf("the rebuilt set died inside the crash window and the running revision's retry record did not count it")
			}
			if again := eventsNaming(h, workloadtypes.EventReasonRestartTriggered, 0); again != restarts {
				t.Errorf("the engine rebuilt Instance 0 at once a second time (%d restarts after the second death, %d before) instead of waiting for the retry schedule; picture:\n%s", again, restarts, w.picture(h))
			}
		})
	}
}

// TestRepair_AHeldRepairDoesNotStopTheForceDeleteOfALostNode: the
// force-delete policy is on, Instance 0's rebuild waits on the admission
// webhook, and the node under Instance 1 stops reporting. The lost node's
// pod must be freed at the node threshold while Instance 0's repair still
// waits, and Instance 1 must serve again off the lost node once the
// webhook returns.
func TestRepair_AHeldRepairDoesNotStopTheForceDeleteOfALostNode(t *testing.T) {
	w := repairLockWorld(t, true)
	n := w.walk(w.root(), "webhook-down", "waiting:ImagePullBackOff@0", "tick-all", "node-lost@1", "tick-all", "tick-all")
	h := w.restore(n.snap)
	if s := h.instance(0); s == nil || s.Operation == nil || s.Operation.Waiting != workloadtypes.RejectionReasonAdmissionUnavailable {
		t.Fatalf("Instance 0's repair should be waiting on the admission webhook; picture:\n%s", w.picture(h))
	}
	if len(h.deadNodes) != 1 {
		t.Fatalf("one node should have stopped reporting, got %v", h.deadNodes)
	}
	if freed := eventsNaming(h, workloadtypes.EventReasonPodForceDeleted, 1); freed == 0 {
		t.Errorf("Instance 1's pod on the lost node was not force-deleted while Instance 0's repair waited; picture:\n%s", w.picture(h))
	}
	for _, pod := range h.podsOf(1) {
		if h.deadNodes[pod.Spec.NodeName] && h.kubeletStopped(pod) {
			t.Errorf("Instance 1's pod %s still sits on the lost node %s while Instance 0's repair waits", pod.Name, pod.Spec.NodeName)
		}
	}
	n = w.walk(n, "webhook-back", "tick-all", "tick-all")
	h = w.restore(n.snap)
	if !w.servingSet(h, 1) {
		t.Errorf("once the webhook returned, Instance 1 should serve again off the lost node; picture:\n%s", w.picture(h))
	}
	for _, pod := range h.podsOf(1) {
		if h.deadNodes[pod.Spec.NodeName] {
			t.Errorf("Instance 1's rebuilt pod %s sits on the lost node %s", pod.Name, pod.Spec.NodeName)
		}
	}
}

// TestRepair_HarnessSnapshotCopiesEveryField fails when the recovery
// harness grows a field the snapshot does not copy by hand.
func TestRepair_HarnessSnapshotCopiesEveryField(t *testing.T) {
	if n := reflect.TypeOf(recoveryHarness{}).NumField(); n != recoveryHarnessFields {
		t.Fatalf("recoveryHarness has %d fields, the snapshot copies %d: add the new map or slice fields to copyHarnessCollections and raise recoveryHarnessFields", n, recoveryHarnessFields)
	}
}

// TestRepair_SnapshotCopiesLastPlan keeps each explored branch on its
// own plan: the snapshot shares no list, map or overlay with the copy.
func TestRepair_SnapshotCopiesLastPlan(t *testing.T) {
	src := &recoveryHarness{lastPlan: &workloadtypes.ComponentPlan{
		Component: workloadtypes.ComponentEngine,
		Replicas:  2,
		Instances: []workloadtypes.InstancePlan{{
			Index:         2,
			Runners:       []workloadtypes.RunnerPlan{{Name: workloadtypes.RunnerLeader, Size: 1}, {Name: workloadtypes.RunnerWorker, Size: 7}},
			ExcludedNodes: []workloadtypes.NodeExclusion{{Node: "node-c", Revision: "v1"}},
			PeerHostnames: []string{"pod-0", "pod-1"},
			MigrationOverlay: &workloadtypes.MigrationOverlay{
				FromNode: "node-a", HintTargetNodes: []string{"node-b"},
			},
		}},
		Runners:              []workloadtypes.RunnerPlan{{Name: workloadtypes.RunnerWorker, Size: 7}},
		InstanceTopologyKeys: map[int32]string{2: "rack-a"},
		WorkerSizeByRevision: map[string]int32{"v2": 7},
		GangScheduleTimeout:  &workloadtypes.GangScheduleTimeoutClamp{Min: time.Second, Max: time.Minute},
	}}
	dst := &recoveryHarness{}
	copyHarnessCollections(dst, src)
	if dst.lastPlan == nil || dst.lastPlan == src.lastPlan {
		t.Fatal("the snapshot must carry its own copy of the plan")
	}
	if !reflect.DeepEqual(dst.lastPlan, src.lastPlan) {
		t.Fatal("the copied plan differs from the stored one")
	}
	src.lastPlan.Instances[0].Runners[1].Size = 1
	src.lastPlan.Instances[0].ExcludedNodes[0].Node = "node-z"
	src.lastPlan.Instances[0].PeerHostnames[0] = "pod-z"
	src.lastPlan.Instances[0].MigrationOverlay.HintTargetNodes[0] = "node-z"
	src.lastPlan.Runners[0].Size = 1
	src.lastPlan.InstanceTopologyKeys[2] = "rack-z"
	src.lastPlan.WorkerSizeByRevision["v2"] = 1
	src.lastPlan.GangScheduleTimeout.Min = time.Hour
	kept := dst.lastPlan
	if kept.Instances[0].Runners[1].Size != 7 || kept.Instances[0].ExcludedNodes[0].Node != "node-c" ||
		kept.Instances[0].PeerHostnames[0] != "pod-0" || kept.Instances[0].MigrationOverlay.HintTargetNodes[0] != "node-b" ||
		kept.Runners[0].Size != 7 || kept.InstanceTopologyKeys[2] != "rack-a" ||
		kept.WorkerSizeByRevision["v2"] != 7 || kept.GangScheduleTimeout.Min != time.Second {
		t.Fatalf("the snapshot shares plan state with the harness: %+v", kept)
	}
	empty, emptyDst := &recoveryHarness{}, &recoveryHarness{}
	copyHarnessCollections(emptyDst, empty)
	if emptyDst.lastPlan != nil {
		t.Fatal("a missing plan must stay missing in the snapshot")
	}
}

func TestRepair_RestoredPlansKeepTheirRolloutSettings(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	partition := int32(1)
	h.lifecycle.UpdateStrategy.RollingUpdate.Partition = &partition
	h.step()
	snap := snapshotHarness(h)
	world := &repairWorld{t: t, scheme: makeScheme(t)}

	for _, branch := range []*recoveryHarness{h, world.restore(snap)} {
		settings := branch.lastPlan.UpdateStrategy
		*settings.RollingUpdate.Partition = 2
		*settings.RollingUpdate.MaxSurge = intstr.FromInt(3)
		*settings.RollingUpdate.MaxUnavailable = intstr.FromInt(2)
		*settings.InPlaceUpdateStrategy.MarkNotReadyDuringLifecycle = false
	}

	kept := world.restore(snap).lastPlan.UpdateStrategy
	if got := *kept.RollingUpdate.Partition; got != 1 {
		t.Errorf("the saved partition is %d, want 1", got)
	}
	if got := kept.RollingUpdate.MaxSurge.IntValue(); got != 1 {
		t.Errorf("the saved limit on extra copies is %d, want 1", got)
	}
	if got := kept.RollingUpdate.MaxUnavailable.IntValue(); got != 0 {
		t.Errorf("the saved limit on unavailable copies is %d, want 0", got)
	}
	if !*kept.InPlaceUpdateStrategy.MarkNotReadyDuringLifecycle {
		t.Error("the saved plan must still mark a pod unready during its update")
	}
}

func TestRepair_SnapshotPreservesEmptyPlanLists(t *testing.T) {
	plan := &workloadtypes.ComponentPlan{
		UpdateStrategy: workloadtypes.UpdateStrategy{
			RollingUpdate:         &workloadtypes.RollingUpdate{},
			InPlaceUpdateStrategy: &workloadtypes.InPlaceUpdateStrategy{},
		},
		Runners: []workloadtypes.RunnerPlan{},
		Instances: []workloadtypes.InstancePlan{{
			Runners:          []workloadtypes.RunnerPlan{},
			ExcludedNodes:    []workloadtypes.NodeExclusion{},
			PeerHostnames:    []string{},
			MigrationOverlay: &workloadtypes.MigrationOverlay{HintTargetNodes: []string{}},
		}, {Index: 1}},
	}
	dst := &recoveryHarness{}
	copyHarnessCollections(dst, &recoveryHarness{lastPlan: plan})
	if diff := cmp.Diff(plan, dst.lastPlan); diff != "" {
		t.Fatalf("the saved plan differs from the original (-original +saved):\n%s", diff)
	}
}

// TestRepair_PodFaultsEndServingOrNamed explores the faults that hit a pod
// where it runs: a runner that exits, a pod the kubelet cannot start, a
// pod deleted or evicted.
func TestRepair_PodFaultsEndServingOrNamed(t *testing.T) {
	repairExplore(t, func(c repairConfig) bool {
		if c.moment != "" {
			return false
		}
		switch c.story {
		case storyExit, storyWaiting, storyLost:
			return true
		}
		return false
	})
}

// TestRepair_NodeFaultsEndServingOrNamed explores the faults that come
// from under the pod: a node lost, a kubelet that stops reporting, a
// cluster with no room, and a move of an Instance.
func TestRepair_NodeFaultsEndServingOrNamed(t *testing.T) {
	repairExplore(t, func(c repairConfig) bool {
		if c.moment != "" {
			return false
		}
		switch c.story {
		case storyNode, storySilent, storyRoom, storyMove:
			return true
		}
		return false
	})
}

// TestRepair_PushesOfABrokenRevisionEndHeldOrNamed explores a push of a
// revision whose pods crash after serving, crash on every run, cannot pull
// their image or never become ready, with a corrective push after it.
func TestRepair_PushesOfABrokenRevisionEndHeldOrNamed(t *testing.T) {
	repairExplore(t, func(c repairConfig) bool {
		if c.moment != "" {
			return false
		}
		switch c.story {
		case storyPushCrashOnce, storyPushCrashLoop, storyPushBadImage, storyPushNoReady:
			return true
		}
		return false
	})
}

// podlessFleetRoll is one pass over a replica of gangs of one leader and
// seven workers, every gang Ready on version 1 with every pod of it gone,
// and version 2 pushed under RecreatePod one gang at a time. The fake
// client holds version 1's revision and no pod, so both pod reads of the
// pass find every Instance empty: every row is a repair candidate, and the
// restart selection asks each one whether its repair yields to the roll,
// which takes a row off the target that serves nothing. The group's gate
// is closed, as the other member of a group keeps it while its own batch
// is mid-step, but a row with no pod left is already outside the group's
// serving count, so its rebuild skips that gate and the per-Component
// budget alone sizes the batch: the pass rebuilds the first gang at
// version 2 and leaves the rest to the passes after it. One gang keeps
// what the pass creates, and the live pod read before each recreate, the
// same at every size. The rows are kept by an in-memory store, so what
// the pass wrote can be read after it.
type podlessFleetRoll struct {
	deps   workloadtypes.Deps
	input  workloadtypes.ReconcileInput
	plan   workloadtypes.ComponentPlan
	target *appsv1.ControllerRevision
	rows   *testAtomicMutationStore
	// pods is the size of a gang: what the pass creates for the one it
	// rebuilds.
	pods int
}

func newPodlessFleetRoll(t *testing.T, instances int) podlessFleetRoll {
	t.Helper()
	const running, pushed = "svc-engine-rev-a", "svc-engine-rev-b"
	const pods = 8
	input := fleetInput(instances, instances, pods, running)
	oneGang := intstr.FromInt32(1)
	input.DesiredSpec.Lifecycle.UpdateStrategy.RollingUpdate.MaxUnavailable = &oneGang
	input.UpdateGate = func(int32, string, workloadtypes.UpdateStrategyType, workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
		return false, workloadtypes.RolloutHoldGateRatio, "the other member of the group is mid-step"
	}
	rows := installTestAtomicMutationStore(&input)
	input.ObservedState.IndexRows()
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, input.DesiredSpec, input.ObservedState)
	if err != nil {
		t.Fatal(err)
	}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: pushed, Namespace: "ns"}}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).
		WithObjects(revisionWithPodSpec(t, running, "ns", input.DesiredSpec.PodSpec)).Build()
	deps := workloadtypes.Deps{Client: c, Expectations: workloadtypes.NewExpectations()}
	return podlessFleetRoll{deps: deps, input: input, plan: plan, target: target, rows: rows, pods: pods}
}

// reconcile runs the whole pass: observe, plan and execute.
func (r podlessFleetRoll) reconcile(ctx context.Context) error {
	_, err := workload.Reconcile(ctx, r.deps, r.input, r.plan, r.target)
	return err
}

// repairsOpened is the number of rows the pass put under a repair.
func (r podlessFleetRoll) repairsOpened() int {
	n := 0
	for i := range r.rows.statuses {
		row := &r.rows.statuses[i]
		if row.Phase == workloadtypes.InstancePhaseRestarting || (row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationRestart) {
			n++
		}
	}
	return n
}

// podsCreated is the number of pods the pass created.
func (r podlessFleetRoll) podsCreated(ctx context.Context) (int, error) {
	pods := &corev1.PodList{}
	if err := r.deps.Client.List(ctx, pods); err != nil {
		return 0, err
	}
	return len(pods.Items), nil
}

// TestPassOverAPodlessFleetCostGrowsWithTheInstanceCount: the pass over
// 4,000 gangs that have lost every pod while version 2 is pushed costs
// about four times the pass over 1,000, not sixteen. Every row is a
// repair candidate the roll takes, and the restart selection asks the
// question once per row against one held set read once for the pass,
// instead of rebuilding that set, one row lookup per planned Instance,
// for every row it asks about; the one gang the roll rebuilds costs the
// same at either size. The cost is read as the pass's allocation count,
// which is the same on every machine whatever else it runs, so one
// ceiling gates everywhere; a duration would move with the load beside
// the test.
func TestPassOverAPodlessFleetCostGrowsWithTheInstanceCount(t *testing.T) {
	if testing.Short() {
		t.Skip("fleet-size gate; skipped under -short")
	}
	const small, large = 1000, 4000
	// A cost that grows with the count gives a ratio of 4 between the two
	// sizes, less the pass's fixed share, and one that grows with its
	// square gives 16. The ceiling sits just above the linear reading: the
	// count does not move with the machine, so it needs no room for load.
	const ceiling = 5.0
	ctx := logr.NewContext(context.Background(), logr.Discard())
	allocations := map[int]int64{}
	for _, n := range []int{small, large} {
		allocations[n] = podlessFleetPassAllocations(t, ctx, n)
	}
	ratio := float64(allocations[large]) / float64(allocations[small])
	t.Logf("pass over gangs with no pods left: %d allocations at %d gangs, %d at %d, %.2fx (ceiling %.0fx)", allocations[small], small, allocations[large], large, ratio, ceiling)
	if ratio > ceiling {
		t.Errorf("the pass over %d gangs allocates %.2fx what the pass over %d allocates, above the ceiling of %.0fx: the cost grows faster than the count", large, ratio, small, ceiling)
	}
}

// podlessFleetPassAllocations is the allocation count of one pass over a
// fresh fleet of n gangs with no pods left: the smallest of
// allocbudget.Samples passes, each over its own fleet built outside the
// reading. Every pass must open no repair on the rows the roll takes and
// create the pods of the one gang the roll rebuilds.
func podlessFleetPassAllocations(t *testing.T, ctx context.Context, n int) int64 {
	t.Helper()
	best := int64(-1)
	for i := 0; i < allocbudget.Samples; i++ {
		roll := newPodlessFleetRoll(t, n)
		reading, err := measureCall(func() error { return roll.reconcile(ctx) })
		if err != nil {
			t.Fatal(err)
		}
		if opened := roll.repairsOpened(); opened != 0 {
			t.Fatalf("%d gangs: the pass opened %d repairs on rows the roll takes", n, opened)
		}
		created, err := roll.podsCreated(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if created != roll.pods {
			t.Fatalf("%d gangs: the pass created %d pods, not the %d of the one gang the roll rebuilds", n, created, roll.pods)
		}
		if count := int64(reading.allocs); best < 0 || count < best {
			best = count
		}
	}
	return best
}

// Repairing instances while a rollout waits.

// Three single-pod Instances serve version 1 and roll by recreate, one at
// a time, to a version 2 whose pod never passes readiness. The first
// Instance's attempt ends at the ready timeout and the roll waits on
// version 2's retry schedule. Then another Instance's only pod is lost.
// The roll cannot take that Instance while the schedule holds it, so
// leaving it to the roll would keep it down until the schedule or an
// operator moves the roll: it is rebuilt on version 1 instead and serves
// again while the roll stays held. Under RecreateInstanceOnPodRestart the
// restart pass rebuilds it; under None the Create pass refills it. No pod
// of the lost Instance is created on version 2 while the schedule holds,
// version 2's record keeps its one failed attempt, and the failed Instance
// keeps its attempt. The contrast: with a healthy version 2 the same loss
// is left to the roll, which rebuilds the Instance on version 2 at once and
// records no repair.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-restart, instance/Ready/pod.deleted[source]/before, instance/Ready/pod.deleted[source]/boundary@T-ready-recreate
func TestReconcile_InstanceLostWhileTheRollIsHeld_RebuiltOnItsOwnRevision(t *testing.T) {
	const (
		replicas     = 3
		readyTimeout = 3 * time.Minute
		retryDelay   = 30 * time.Minute
	)
	for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyRecreateInstance, workloadtypes.RestartPolicyNone} {
		t.Run(string(policy), func(t *testing.T) {
			h := offTargetCrashHarness(t, false, workloadtypes.UpdateStrategyRecreatePod, 0, 1, policy, replicas)
			h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: readyTimeout}
			h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: retryDelay, MaxDelay: 2 * retryDelay, Multiplier: 2}
			h.stepCap = 30 * time.Second

			// Version 2 is version 1's image behind a readiness probe its pod
			// never passes.
			unreadySpec := h.podSpec(goodImage)
			unreadySpec.Containers[0].ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{Path: neverReadyPath, Port: intstr.FromInt32(8080)},
			}}
			revUnready := h.ensureRevision(unreadySpec)
			unreadyHash := query.RevisionOf(revUnready).Hash()
			h.setTarget(revUnready, goodImage)
			h.desired.PodSpec = unreadySpec

			// The roll is held once one attempt failed at the ready timeout and
			// version 2's record waits in backoff; the other two Instances
			// still serve version 1.
			held := func() bool {
				b := retryBlockOf(h, revUnready.Name)
				return b != nil && b.State == workloadtypes.RetryBlockBackoff && len(h.landedOn(h.revV1)) == replicas-1
			}
			if !h.run(60, held) {
				h.dumpState("held roll")
				t.Fatalf("the roll never failed an attempt at %s and waited on its retry schedule", revUnready.Name)
			}
			var failed, lost int32 = -1, -1
			for _, s := range h.irStatuses() {
				switch {
				case s.Phase == workloadtypes.InstancePhaseFailed:
					failed = s.Index
				case lost < 0 && h.untouchedOn(s.Index, h.revV1):
					lost = s.Index
				}
			}
			if failed < 0 || lost < 0 {
				h.dumpState("held roll")
				t.Fatalf("the story needs one Failed Instance and one still serving version 1")
			}

			breakInstance(t, h, lost, false, podSetLost)
			h.events = nil
			lostAt := h.clk.Now()
			rebuilt := func() bool {
				if !h.untouchedOn(lost, h.revV1) || !h.instanceServes(lost) {
					return false
				}
				for _, pod := range h.podsOf(lost) {
					if !pod.CreationTimestamp.Time.After(lostAt) {
						return false
					}
				}
				return true
			}
			stillHeld := func() {
				for _, pod := range h.podsOf(lost) {
					if pod.CreationTimestamp.Time.After(lostAt) && pod.Labels[query.LabelRevisionHash] == unreadyHash {
						h.dumpState("rebuilt on the held version")
						t.Fatalf("pod %s of the lost Instance was created on %s, the version the roll is held on", pod.Name, revUnready.Name)
					}
				}
				if b := retryBlockOf(h, revUnready.Name); b == nil || b.State != workloadtypes.RetryBlockBackoff || b.AttemptsStarted != 1 {
					h.dumpState("record moved")
					t.Fatalf("version 2's record must keep its one failed attempt in backoff, got %+v", b)
				}
				if s := h.instance(failed); s == nil || s.Phase != workloadtypes.InstancePhaseFailed {
					h.dumpState("failed Instance moved")
					t.Fatalf("the failed Instance must keep its attempt while the schedule holds, got %+v", s)
				}
			}
			if !h.runWithInvariant(60, rebuilt, stillHeld) {
				h.dumpState("after the loss")
				t.Fatalf("Instance %d was not rebuilt on version 1 while the roll was held; last hold %+v", lost, h.lastHold())
			}
			if repaired := h.sawEvent(workloadtypes.EventReasonRestartTriggered); repaired != (policy == workloadtypes.RestartPolicyRecreateInstance) {
				t.Fatalf("RestartTriggered recorded = %v under %s: the restart pass rebuilds under RecreateInstanceOnPodRestart and the Create pass refills under None; events %v", repaired, policy, h.events)
			}
		})
	}

	t.Run("a roll that is not held takes the lost Instance", func(t *testing.T) {
		h := offTargetCrashHarness(t, false, workloadtypes.UpdateStrategyRecreatePod, 0, 1, workloadtypes.RestartPolicyRecreateInstance, replicas)
		h.setTarget(h.revFixed, fixedImage)
		const lost = int32(replicas - 1)
		breakInstance(t, h, lost, false, podSetLost)
		h.events = nil
		lostAt := h.clk.Now()
		fixedHash := query.RevisionOf(h.revFixed).Hash()
		leftToTheRoll := func() {
			if h.repairInFlight() {
				h.dumpState("repair opened")
				t.Fatalf("a repair opened on an Instance a roll that can start takes")
			}
			for _, pod := range h.podsOf(lost) {
				if pod.CreationTimestamp.Time.After(lostAt) && pod.Labels[query.LabelRevisionHash] != fixedHash {
					t.Fatalf("pod %s was created off the roll target after the loss; the roll owns the rebuild", pod.Name)
				}
			}
		}
		if !h.runWithInvariant(100, func() bool { return h.settledOn(h.revFixed, replicas) }, leftToTheRoll) {
			h.dumpState("after the loss")
			t.Fatalf("the roll never rebuilt the lost Instance on %s; last hold %+v", h.revFixed.Name, h.lastHold())
		}
		if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
			t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
		}
	})
}

// retryBlockOf is the harness's record for rev, nil when none is kept.
func retryBlockOf(h *recoveryHarness, rev string) *workloadtypes.RetryBlock {
	for i := range h.blocks {
		if h.blocks[i].TargetRevision == rev {
			return &h.blocks[i]
		}
	}
	return nil
}

// An open repair when its revision must wait.

// Two Instances serve one revision under RecreateInstanceOnPodRestart with
// a retry record that allows one attempt. The first Instance's runner dies
// after Ready and the policy rebuilds it for free. The second Instance's
// runner then dies the same way, so its repair opens and its old set is
// deleted. While that set is still terminating, the first Instance's
// rebuilt runner dies: that set was the record's attempt, so the death
// spends the one attempt and the revision is held. The second Instance's
// old set is gone a few passes later, with the hold standing. The open
// repair reads the record again before its first create and builds no
// set: the row is written Failed with no operation, keeping the failure
// that opened the repair, one InstanceFailed warning names the held
// revision, and no pod of the new set is ever created. The row
// then waits on the record, and a corrected push rebuilds it first, as it
// takes every Instance that serves nothing.
//
// Cells: instance/Restart/Drain/gate.deny[Held]/before, instance/Restart/Drain/gate.deny[Held]/boundary@T-restart-revision-held, instance/Restart/Drain/gate.deny[Held]/after@T-restart-revision-held, instance/Failed/gate.deny[Held]/before, instance/Failed/spec.revision/before
func TestRepairOpenWhenItsRevisionTurnsHeld_BuildsNoSetAndTheRowSaysWhy(t *testing.T) {
	cases := []struct {
		name     string
		strategy workloadtypes.UpdateStrategyType
		multiPod bool
	}{
		{name: "two single-pod Instances under RecreatePod maxUnavailable 1", strategy: workloadtypes.UpdateStrategyRecreatePod},
		{name: "two single-pod Instances under SurgeThenDrain maxSurge 1", strategy: workloadtypes.UpdateStrategySurgeThenDrain},
		{name: "two leader+worker gangs under RecreatePod maxUnavailable 1", strategy: workloadtypes.UpdateStrategyRecreatePod, multiPod: true},
		{name: "two leader+worker gangs under SurgeThenDrain maxSurge 1", strategy: workloadtypes.UpdateStrategySurgeThenDrain, multiPod: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := heldMidRepairHarness(t, tc.multiPod, tc.strategy, 1)
			rebuiltSetNumber := openRepairThenHoldItsRevision(t, h)
			assertRepairStopsOnTheHold(t, h, rebuiltSetNumber)
			assertRowWaitsOnTheRecord(t, h, rebuiltSetNumber)
			assertCorrectedPushRebuildsTheRow(t, h, tc.strategy)
		})
	}
}

// noSetOnTheHeldRevision fails the test the moment a pod of Instance 1 with
// the open repair's set number exists.
func noSetOnTheHeldRevision(t *testing.T, h *recoveryHarness, rebuiltSetNumber int64) func() {
	t.Helper()
	return func() {
		for _, pod := range h.podsOf(1) {
			if inc, ok := query.InstanceIncarnationFromLabels(pod); ok && inc >= rebuiltSetNumber {
				h.dumpState("built on a held revision")
				t.Fatalf("pod %s of Instance 1 was created with set number %d after revision %s was held", pod.Name, inc, h.revV1.Name)
			}
		}
	}
}

// assertRepairStopsOnTheHold drives Instance 1's old set away and holds
// the repair to the stop: the row Failed with no operation and the
// opening failure kept, no pod, one InstanceFailed warning naming the
// held revision.
func assertRepairStopsOnTheHold(t *testing.T, h *recoveryHarness, rebuiltSetNumber int64) {
	t.Helper()
	stopped := func() bool {
		s := h.instance(1)
		return s != nil && s.Phase == workloadtypes.InstancePhaseFailed && s.Operation == nil
	}
	if !h.runWithInvariant(20, stopped, noSetOnTheHeldRevision(t, h, rebuiltSetNumber)) {
		h.dumpState("repair did not stop")
		t.Fatalf("Instance 1's repair did not stop on the held revision: %+v", *h.instance(1))
	}
	row := h.instance(1)
	if row.LastFailure == nil || row.LastFailure.PodName == "" {
		t.Errorf("the stop must keep the failure that opened the repair, got %+v", row.LastFailure)
	}
	if got := len(h.podsOf(1)); got != 0 {
		t.Errorf("Instance 1 has %d live pod(s) after the stop, want none", got)
	}
	var named []string
	for _, w := range h.failedWarnings {
		if strings.HasPrefix(w, "instance=1 ") {
			named = append(named, w)
		}
	}
	if len(named) != 1 || !strings.Contains(named[0], "held after 1 failed attempts") || !strings.Contains(named[0], "builds no set") {
		t.Errorf("InstanceFailed warnings for Instance 1 = %v, want exactly one naming the held revision", named)
	}
}

// assertRowWaitsOnTheRecord holds the stopped row across further passes:
// Failed with no operation, no pod, the record still held.
func assertRowWaitsOnTheRecord(t *testing.T, h *recoveryHarness, rebuiltSetNumber int64) {
	t.Helper()
	noSet := noSetOnTheHeldRevision(t, h, rebuiltSetNumber)
	for i := 0; i < 5; i++ {
		h.step()
		noSet()
		if s := h.instance(1); s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil {
			t.Fatalf("pass %d after the stop: Instance 1 reads %+v, want Failed with no operation while the record holds", i+1, *s)
		}
	}
	if b := h.findBlock(h.revV1.Name); b == nil || b.State != workloadtypes.RetryBlockHeld {
		t.Fatalf("the record is %+v, want it still Held", b)
	}
}

// assertCorrectedPushRebuildsTheRow pushes the corrected revision and
// holds both Instances to settling on it; a recreate roll takes the
// podless Instance first, a surge roll orders its replacements by its own
// budget.
func assertCorrectedPushRebuildsTheRow(t *testing.T, h *recoveryHarness, strategy workloadtypes.UpdateStrategyType) {
	t.Helper()
	h.setTarget(h.revFixed, fixedImage)
	firstFixedPod := map[int32]int{}
	pass := 0
	if !h.runWithInvariant(120, func() bool { return h.settledOn(h.revFixed, 2) }, func() {
		pass++
		for _, pod := range h.livePods() {
			if pod.Spec.Containers[0].Image != fixedImage {
				continue
			}
			if idx, ok := query.InstanceIdxFromLabels(pod); ok {
				if _, seen := firstFixedPod[idx]; !seen {
					firstFixedPod[idx] = pass
				}
			}
		}
	}) {
		h.dumpState("corrected push")
		t.Fatalf("the corrected push did not settle both Instances on %s", h.revFixed.Name)
	}
	if strategy == workloadtypes.UpdateStrategyRecreatePod && firstFixedPod[1] > firstFixedPod[0] {
		t.Errorf("the corrected push built Instance 0 at pass %d before the podless Instance 1 at pass %d", firstFixedPod[0], firstFixedPod[1])
	}
	if !servingReady(h, 1, len(h.desired.Runners)) {
		t.Errorf("Instance 1 is not serving its full set on the corrected revision: %+v", *h.instance(1))
	}
}

// The same picture with a record that allows two attempts: the first
// Instance's rebuilt death spends one, so the record is in backoff, not
// Held, when the second Instance's repair reaches its create. A record in
// backoff paces the push's fresh starts; a rebuild of a revision the
// Instance already served is none, so the open repair builds its set and
// the Instance serves again with the attempt's set number.
//
// Cells: instance/Restart/Drain/timer.retryAt/before
func TestRepairOpenWhenItsRevisionCountsAnAttempt_StillBuildsItsSet(t *testing.T) {
	for _, multiPod := range []bool{false, true} {
		name := "two single-pod Instances"
		if multiPod {
			name = "two leader+worker gangs"
		}
		t.Run(name, func(t *testing.T) {
			h := heldMidRepairHarness(t, multiPod, workloadtypes.UpdateStrategyRecreatePod, 2)
			runners := len(h.desired.Runners)
			rebuiltSetNumber := openRepairThenCountOneAttempt(t, h)
			if !h.run(40, func() bool { return servingReady(h, 1, runners) }) {
				h.dumpState("rebuild under a record in backoff")
				t.Fatalf("Instance 1 did not serve again while the record was in backoff: %+v", *h.instance(1))
			}
			if got := h.instance(1).Incarnation; got != rebuiltSetNumber {
				t.Errorf("Instance 1 serves with set number %d, want the open repair's %d", got, rebuiltSetNumber)
			}
			for _, w := range h.failedWarnings {
				if strings.HasPrefix(w, "instance=1 ") {
					t.Errorf("Instance 1 was reported failed while its revision was only in backoff: %s", w)
				}
			}
		})
	}
}

// heldMidRepairHarness is two Instances serving v1 under
// RecreateInstanceOnPodRestart with a retry record of maxAttempts
// attempts. Passes are a fixed interval apart and a deleted pod lingers
// Terminating for three of them, so a sibling's crash can land while a
// repair still drains its old set.
func heldMidRepairHarness(t *testing.T, multiPod bool, strategy workloadtypes.UpdateStrategyType, maxAttempts int32) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarnessFor(t, multiPod, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(512)
	h.replicas = 2
	rebuild := workloadtypes.RestartPolicyRecreateInstance
	h.lifecycle.RestartPolicy = &rebuild
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: maxAttempts, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
	h.stepCap = h.stepFloor
	h.podGrace = 3*h.stepFloor + h.stepFloor/3
	// A death inside the crash window after Ready is the policy's; the
	// window outlives the passes the picture takes between two deaths.
	h.stuckGrace = 10 * time.Minute
	h.useRollingBudget(strategy)
	if !h.run(60, func() bool { return h.settledOn(h.revV1, 2) }) {
		h.dumpState("initial create")
		t.Fatalf("the initial create never settled two Instances on v1")
	}
	return h
}

// openRepairThenHoldItsRevision drives the picture to the hold: Instance
// 0 is rebuilt once for free, Instance 1's repair opens and drains, and
// Instance 0's rebuilt runner dies while that drain is still under way,
// holding the revision. It returns the set number of Instance 1's open
// repair.
func openRepairThenHoldItsRevision(t *testing.T, h *recoveryHarness) int64 {
	t.Helper()
	rebuilt := openRepairThenCountOneAttempt(t, h)
	if b := h.findBlock(h.revV1.Name); b == nil || b.State != workloadtypes.RetryBlockHeld {
		h.dumpState("not held")
		t.Fatalf("the rebuilt set's death left the record %+v, want Held", b)
	}
	return rebuilt
}

// openRepairThenCountOneAttempt is openRepairThenHoldItsRevision up to the
// record counting Instance 0's rebuilt death; what the count makes of the
// record is the policy's.
func openRepairThenCountOneAttempt(t *testing.T, h *recoveryHarness) int64 {
	t.Helper()
	runners := len(h.desired.Runners)

	// Instance 0's runner dies once after Ready: the policy's free rebuild.
	inc0 := h.instance(0).Incarnation
	h.killRunnerOnce(runnerPodOf(t, h, 0))
	if !h.run(40, func() bool {
		s := h.instance(0)
		return s != nil && s.Incarnation > inc0 && servingReady(h, 0, runners)
	}) {
		h.dumpState("free rebuild")
		t.Fatalf("Instance 0 was not rebuilt and serving again after its first death: %+v", *h.instance(0))
	}
	if b := h.findBlock(h.revV1.Name); b != nil {
		t.Fatalf("the first death after Ready counted on the record: %+v", *b)
	}

	// Instance 1's runner dies once: its repair opens and its old set is
	// deleted, lingering Terminating.
	inc1 := h.instance(1).Incarnation
	h.killRunnerOnce(runnerPodOf(t, h, 1))
	if !h.run(20, func() bool {
		s := h.instance(1)
		return s != nil && s.Phase == workloadtypes.InstancePhaseRestarting && s.Incarnation > inc1 &&
			len(h.podsOf(1)) == 0 && terminatingPodsOf(t, h, 1) > 0
	}) {
		h.dumpState("repair open")
		t.Fatalf("Instance 1's repair did not open and delete its old set: %+v", *h.instance(1))
	}
	rebuilt := h.instance(1).Incarnation

	// While Instance 1's old set still terminates, Instance 0's rebuilt
	// runner dies: that set was the record's attempt, so the death counts.
	h.killRunnerOnce(runnerPodOf(t, h, 0))
	if !h.run(6, func() bool { return h.findBlock(h.revV1.Name) != nil }) {
		h.dumpState("count")
		t.Fatalf("the rebuilt set's death did not count on the record")
	}
	if terminatingPodsOf(t, h, 1) == 0 {
		h.dumpState("count after the drain")
		t.Fatalf("the record counted after Instance 1's old set was gone; the picture needs a longer pod grace")
	}
	return rebuilt
}

// runnerPodOf is the pod whose runner the picture stops: the leader of a
// gang, the only pod of a single-pod Instance.
func runnerPodOf(t *testing.T, h *recoveryHarness, idx int32) *corev1.Pod {
	t.Helper()
	for _, pod := range h.podsOf(idx) {
		if runner := pod.Labels[query.LabelRunner]; runner == "leader" || runner == "default" {
			return pod
		}
	}
	t.Fatalf("Instance %d has no runner pod to stop", idx)
	return nil
}

// terminatingPodsOf counts the pods of Instance idx that are on their way
// out: deleted, and still held by the kubelet model's grace.
func terminatingPodsOf(t *testing.T, h *recoveryHarness, idx int32) int {
	t.Helper()
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	n := 0
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp == nil {
			continue
		}
		if i, ok := query.InstanceIdxFromLabels(pod); ok && i == idx {
			n++
		}
	}
	return n
}

// A leader repair while another gang is being replaced.

func TestReconcile_ServingLeaderRepairWaitsForAnotherGangsSurge(t *testing.T) {
	for _, test := range []struct {
		name         string
		sourceServes bool
	}{
		{"source leader lost", false},
		{"source leader still serves", true},
	} {
		t.Run(test.name, func(t *testing.T) { checkRepairBesideSurge(t, test.sourceServes) })
	}
}

func checkRepairBesideSurge(t *testing.T, sourceServes bool) {
	t.Helper()
	one := intstr.FromInt32(1)
	in, plan, peers := gangCrashLoopFixture(t, 2, &one, 1)
	replacement := int32(2)
	source := &in.ObservedState.InstanceStatuses[0]
	source.Phase = types.InstancePhaseUpdating
	source.RunningRevision = servingRow(0).RunningRevision
	source.TargetRevision = crashLoopRepairRevision
	now := time.Now()
	source.Operation = &types.InstanceOperation{
		Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge, Strategy: types.UpdateStrategySurgeThenDrain,
		TargetRevision: source.TargetRevision, SurgeIndex: &replacement,
		StartedAt: metav1.NewTime(now), LastProgressAt: metav1.NewTime(now), Deadline: metav1.NewTime(now.Add(time.Hour)),
	}
	// Gang 1 can still receive traffic while its worker keeps restarting.
	pods := append([]client.Object{gangPod(servingEnginePod(0), "worker")}, peers[2:]...)
	if sourceServes {
		pods = append(pods, gangPod(servingEnginePod(0), "leader"))
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pods...).Build()
	store := installRepairStore(&in)
	rec := record.NewFakeRecorder(16)
	deps := types.Deps{Client: c, APIReader: c, Recorder: rec, Expectations: types.NewExpectations()}

	if _, err := workload.Reconcile(t.Context(), deps, in, plan, crashLoopRepairTarget()); err != nil {
		t.Fatal(err)
	}
	if sourceServes {
		if countRestarting(store, 2) != 1 {
			t.Fatal("gang 1 did not start its repair while gang 0 served")
		}
		return
	}
	if row := store.status(1); row.Phase != types.InstancePhaseReady || row.Operation != nil {
		t.Fatalf("gang 1 started a repair while gang 0 had no serving leader: %+v", row.Operation)
	}
	assertRepairHeld(t, rec, "Instance 0 not serving")
}

// Retrying a revision whose pods repeatedly crash.

// These tests use repairWorld to model retries of a revision whose
// pods repeatedly crash. They cover a runner that exits after
// it has served, once per set (crash-after-serving,
// the kubelet keeps it down), on and off between the kubelet's restarts
// (flap-after-serving, the shape of a runner that dies under load and
// comes back), or at every start (crash-start), under RecreatePod and
// SurgeThenDrain, under both restart policies, on single pods and gangs,
// with the retry schedule the chart ships and a short one.
//
// The world's moves beside the engine's own passes: the clock moved to
// the next timer, the corrected push, a gang member the scheduler places
// one pass after the rest of its gang (the gang scheduler's wait for every
// member, which shifts when a set comes up against the other sets'
// crashes), and a pass whose copy of the rows is one write behind: the
// pass before it wrote a row and the next pass started before the cache
// showed the write. The stale pass lands after a fixed number of passes,
// at the next promote of a rebuilt set, or at the next open of a repair.
//
// What the model reads at every pass. An Instance's set number moves only
// with an event that opens the move and names the number (a repair
// opened, the roll's recreate, a repair that follows the roll target).
// Once the crashing revision's retry record exists, a new set of that
// revision at an Instance is the open attempt's one rebuild of it, the
// restart policy's one rebuild after the set's first death, or the roll's
// own first set; a second set inside one attempt, or a set built while
// the record waits in backoff, is a rebuild the status never published.
// No Instance gets more sets of the crashing revision than the roll's
// own, the policy's and one per attempt the schedule allows. The sets a
// gang surge builds at its surge slot are the roll's own and are not
// read against a schedule. The repair
// world's own readings run beside these: no set built after the record
// holds, the record charged once per loss, no churn, and every settled
// state served or named.
//
// OME_CRASHLOOP_HUNT=full widens the configurations and the bounds;
// OME_CRASHLOOP_HUNT_ONLY=<text> keeps the configurations whose name
// carries the text.

// crashLoopConfigs lists the configurations: the reference shapes
// first (two gangs of two under RecreatePod and policy None, the
// runner coming back between crashes; two gangs of two under
// SurgeThenDrain rebuilt by the policy), then the other images, policies
// and strategies, and in full mode a seeded sample over the whole space.
func crashLoopConfigs(full bool) []crashLoopConfig {
	chart := repairKnobs{deadlines: "chart", tries: 3}
	short := repairKnobs{deadlines: "short", tries: 2, shortDelays: true, forceDelete: true}
	recreate, none := v1beta1.InstanceRestartPolicyRecreateInstance, v1beta1.InstanceRestartPolicyNone
	recreatePod, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	cfg := func(shape repairShape, policy v1beta1.InstanceRestartPolicy, knobs repairKnobs, strategy workloadtypes.UpdateStrategyType, tag string, late bool) crashLoopConfig {
		return crashLoopConfig{repair: repairConfig{shape: shape, policy: policy, knobs: knobs, story: storyPushCrashLoop, strategy: strategy}, tag: tag, lateWorker: late}
	}
	out := []crashLoopConfig{
		cfg(repairShape{2, 2}, none, chart, recreatePod, crashTagFlaps, false),
		cfg(repairShape{2, 2}, none, chart, recreatePod, crashTagFlaps, true),
		cfg(repairShape{2, 2}, recreate, chart, surge, crashTagStaysDown, false),
		cfg(repairShape{2, 1}, recreate, chart, recreatePod, crashTagFlaps, false),
		cfg(repairShape{2, 1}, none, chart, recreatePod, crashTagFlaps, false),
		cfg(repairShape{2, 1}, none, chart, recreatePod, crashTagStaysDown, false),
		cfg(repairShape{3, 1}, recreate, short, recreatePod, crashTagStaysDown, false),
		cfg(repairShape{4, 2}, none, short, surge, crashTagFlaps, false),
		cfg(repairShape{2, 2}, none, chart, recreatePod, crashTagAtStart, false),
		cfg(repairShape{4, 1}, recreate, chart, surge, crashTagAtStart, false),
		cfg(repairShape{3, 2}, recreate, chart, recreatePod, crashTagFlaps, true),
	}
	if !full {
		return out
	}
	shapes := []repairShape{{4, 1}, {8, 1}, {12, 1}, {16, 1}, {4, 2}, {8, 2}, {4, 4}, {2, 8}, {4, 8}, {3, 3}}
	rng := rand.New(rand.NewSource(20261110))
	for k := 0; k < 36; k++ {
		shape := shapes[rng.Intn(len(shapes))]
		policy := recreate
		if rng.Intn(2) == 0 {
			policy = none
		}
		knobs := chart
		if rng.Intn(3) == 0 {
			knobs = short
		}
		strategy := recreatePod
		if rng.Intn(2) == 0 {
			strategy = surge
		}
		tag := crashTags[rng.Intn(len(crashTags))]
		if policy == none && tag == crashTagStaysDown {
			tag = crashTagFlaps
		}
		out = append(out, cfg(shape, policy, knobs, strategy, tag, shape.pods > 1 && rng.Intn(2) == 0))
	}
	return out
}

// TestCrashLoopRetries_EveryRebuildOfACrashingVersionHasAnOpeningEvent explores
// every configuration and fails on a set of the crashing revision no
// event opened, on more sets than the schedule allows, and on
// the repair world's own failing classes.
func TestCrashLoopRetries_EveryRebuildOfACrashingVersionHasAnOpeningEvent(t *testing.T) {
	t.Parallel()
	full := os.Getenv("OME_CRASHLOOP_HUNT") == "full"
	runCrashLoopHunt(t, keptConfigs(crashLoopConfigs(full), os.Getenv("OME_CRASHLOOP_HUNT_ONLY")), crashHuntBoundsFor(full), newCrashLoopWorld)
}

// runUntilRepairEvent runs fresh passes, moving the clock to the next
// timer whenever nothing changes, until a pass publishes the reason for
// an Instance; it returns that Instance and the rows and records the
// publishing pass opened on.
func (w *crashLoopWorld) runUntilRepairEvent(n *crashNode, h *recoveryHarness, reason string) (int32, []workloadtypes.InstanceStatus, []workloadtypes.RetryBlock) {
	w.t.Helper()
	prev := ""
	for i := 0; i < 8*w.settlePasses; i++ {
		rows, blocks := w.copyRows(h)
		before := len(h.events)
		w.fresh(n, h)
		for _, e := range h.events[before:] {
			if !strings.Contains(e, " "+reason+" ") {
				continue
			}
			for _, s := range rows {
				if strings.Contains(e, " "+workloadtypes.InstanceKey(h.component, s.Index)+" ") {
					return s.Index, rows, blocks
				}
			}
		}
		key := w.stableKey(h)
		if key == prev {
			if timers := w.timers(h); len(timers) > 0 {
				stepPast(h, timers[0].at)
			}
		}
		prev = key
	}
	w.t.Fatalf("[%s] no pass published %s; picture:\n%s", w.cfg, reason, w.picture(h))
	return 0, nil, nil
}

// crashLoopLockConfigs are the reference shapes for the lock tests, all
// under RecreatePod: two gangs of two under policy None with the runner
// coming back between crashes, two gangs of two rebuilt by the policy
// with the runner staying down, and the single-pod variants of both.
func crashLoopLockConfigs() []crashLoopConfig {
	chart := repairKnobs{deadlines: "chart", tries: 3}
	none, recreate := v1beta1.InstanceRestartPolicyNone, v1beta1.InstanceRestartPolicyRecreateInstance
	cfg := func(shape repairShape, policy v1beta1.InstanceRestartPolicy, strategy workloadtypes.UpdateStrategyType, tag string) crashLoopConfig {
		return crashLoopConfig{repair: repairConfig{shape: shape, policy: policy, knobs: chart, story: storyPushCrashLoop, strategy: strategy}, tag: tag}
	}
	return []crashLoopConfig{
		cfg(repairShape{2, 2}, none, workloadtypes.UpdateStrategyRecreatePod, crashTagFlaps),
		cfg(repairShape{2, 2}, recreate, workloadtypes.UpdateStrategyRecreatePod, crashTagStaysDown),
		cfg(repairShape{2, 1}, none, workloadtypes.UpdateStrategyRecreatePod, crashTagFlaps),
		cfg(repairShape{2, 1}, recreate, workloadtypes.UpdateStrategyRecreatePod, crashTagStaysDown),
	}
}

// TestCrashLoopRetries_APassOneWriteBehindThePromoteLeavesThePromotedSet:
// two Instances are pushed to a revision whose runner exits after it has
// served. The retry schedule counts the crash, waits its backoff and
// rebuilds the Instance; the rebuilt set comes up and the pass promotes
// it (RestartCompleted). The next pass starts before the cache shows that
// write, so its copy of the row still reads Restarting while the live row
// is Ready. That pass opens nothing: the row keeps its set number and
// stays Ready, no RestartTriggered is published, and the promoted set is
// neither deleted nor built again; the crash loop goes on under the
// schedule's own events.
func TestCrashLoopRetries_APassOneWriteBehindThePromoteLeavesThePromotedSet(t *testing.T) {
	for _, cfg := range crashLoopLockConfigs() {
		t.Run(cfg.String(), func(t *testing.T) {
			w := newCrashLoopWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			idx, rows, blocks := w.runUntilRepairEvent(n, h, string(workloadtypes.EventReasonRestartCompleted))
			promoted := h.instance(idx)
			if promoted == nil || promoted.Phase != workloadtypes.InstancePhaseReady || promoted.Operation != nil {
				t.Fatalf("Instance %d should be Ready with nothing open after its repair completed; picture:\n%s", idx, w.picture(h))
			}
			set, triggered, pods := promoted.Incarnation, eventsNaming(h, workloadtypes.EventReasonRestartTriggered, idx), len(h.podsOf(idx))
			w.stalePass(n, h, rows, blocks)
			if got := eventsNaming(h, workloadtypes.EventReasonRestartTriggered, idx); got != triggered {
				t.Errorf("a pass behind the promote published %d RestartTriggered for Instance %d, want none", got-triggered, idx)
			}
			leftAlone(t, w, h, idx, set, pods)
			w.settle(n, h)
			noFailingClass(t, n, "after the pass behind the promote")
		})
	}
}

// leftAlone checks the picture after a pass behind the promote of
// Instance idx: the row keeps its set number and reads Ready with nothing
// open, and the promoted set of pods pods has none above set and none
// being deleted.
func leftAlone(t *testing.T, w *crashLoopWorld, h *recoveryHarness, idx int32, set int64, pods int) {
	t.Helper()
	after := h.instance(idx)
	if after == nil {
		t.Fatalf("Instance %d lost its row; picture:\n%s", idx, w.picture(h))
	}
	if after.Incarnation != set || after.Phase != workloadtypes.InstancePhaseReady || after.Operation != nil {
		t.Errorf("a pass behind the promote must leave Instance %d Ready at set %d; got set %d, %s; picture:\n%s", idx, set, after.Incarnation, after.Phase, w.picture(h))
	}
	if rebuilt, deleting := podsAboveSet(h, idx, set), podsDeleting(h, idx); rebuilt != 0 || deleting != 0 {
		t.Errorf("a pass behind the promote must keep the promoted set of Instance %d (%d pods): %d pods above set %d, %d being deleted; picture:\n%s", idx, pods, rebuilt, set, deleting, w.picture(h))
	}
}

// TestCrashLoopRetries_APassOneWriteBehindARollsPromoteLeavesTheRolledSet:
// the Instances are pushed to the crashing revision and then to a
// corrected one under RecreatePod; the recreate of an Instance comes up
// and the pass promotes it (RecreateUpdateCompleted). The next pass
// starts on a copy of the row from before that write, so its copy still
// reads Updating at the drain step while the live row is Ready. That
// pass opens nothing: the row keeps its set number and stays Ready on
// the corrected revision, no RecreateUpdateStarted is published, and the
// promoted set is neither deleted nor built again.
func TestCrashLoopRetries_APassOneWriteBehindARollsPromoteLeavesTheRolledSet(t *testing.T) {
	for _, cfg := range crashLoopLockConfigs() {
		if cfg.repair.strategy != workloadtypes.UpdateStrategyRecreatePod {
			continue
		}
		t.Run(cfg.String(), func(t *testing.T) {
			w := newCrashLoopWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			w.settle(n, h)
			w.play(n, h, repairMove{kind: "push", arg: strings.TrimPrefix(fixedImage, rollImagePrefix)})
			idx, rows, blocks := w.runUntilRepairEvent(n, h, string(workloadtypes.EventReasonRecreateUpdateCompleted))
			promoted := h.instance(idx)
			if promoted == nil || promoted.Phase != workloadtypes.InstancePhaseReady || promoted.Operation != nil || promoted.RunningRevision != h.target.Name {
				t.Fatalf("Instance %d should be Ready on the corrected revision after its recreate completed; picture:\n%s", idx, w.picture(h))
			}
			set, started, pods := promoted.Incarnation, eventsNaming(h, workloadtypes.EventReasonRecreateUpdateStarted, idx), len(h.podsOf(idx))
			w.stalePass(n, h, rows, blocks)
			if got := eventsNaming(h, workloadtypes.EventReasonRecreateUpdateStarted, idx); got != started {
				t.Errorf("a pass behind the promote published %d RecreateUpdateStarted for Instance %d, want none", got-started, idx)
			}
			leftAlone(t, w, h, idx, set, pods)
			if after := h.instance(idx); after != nil && after.RunningRevision != h.target.Name {
				t.Errorf("a pass behind the promote must leave Instance %d on the corrected revision; it runs %s", idx, after.RunningRevision)
			}
			w.settle(n, h)
			if rebuilt := podsAboveSet(h, idx, set); rebuilt != 0 {
				t.Errorf("the corrected revision does not crash, yet Instance %d got %d pods above set %d after the pass behind the promote; picture:\n%s", idx, rebuilt, set, w.picture(h))
			}
			noFailingClass(t, n, "after the pass behind the promote")
		})
	}
}

// Counting one crash starts a new wait even when the same pass opens a second Instance's repair.
func TestCrashLoopRetries_ACrashCountedBesideARepairOpenedLeavesTheRecordWaiting(t *testing.T) {
	for _, cfg := range crashLoopLockConfigs() {
		if cfg.repair.policy != v1beta1.InstanceRestartPolicyRecreateInstance {
			continue
		}
		t.Run(cfg.String(), func(t *testing.T) {
			w := newCrashLoopWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			_, rows, blocks := w.runUntilRepairEvent(n, h, string(workloadtypes.EventReasonRestartCompleted))
			w.stalePass(n, h, rows, blocks)
			requireHeldAfterTheSchedule(t, w, n, h, cfg.repair.knobs.tries)
		})
	}
}

// podsAboveSet counts the Instance's live pods labelled with a set number
// above the given one.
func podsAboveSet(h *recoveryHarness, idx int32, set int64) int {
	rebuilt := 0
	for _, pod := range h.podsOf(idx) {
		if inc, ok := query.InstanceIncarnationFromLabels(pod); ok && inc > set {
			rebuilt++
		}
	}
	return rebuilt
}

// podsDeleting counts the Instance's pods with a deletion timestamp.
func podsDeleting(h *recoveryHarness, idx int32) int {
	deleting := 0
	for _, pod := range h.podsOf(idx) {
		if pod.DeletionTimestamp != nil {
			deleting++
		}
	}
	return deleting
}

// TestCrashLoopRetries_APassOneWriteBehindTheOpenKeepsTheAttempt: the pass
// after a repair opens reads a copy from before the open, so its copy
// says Ready with the crash remembered while the live row is Restarting.
// The attempt goes on at the set number the open gave it: no second set
// number, no second set.
func TestCrashLoopRetries_APassOneWriteBehindTheOpenKeepsTheAttempt(t *testing.T) {
	for _, cfg := range crashLoopLockConfigs() {
		t.Run(cfg.String(), func(t *testing.T) {
			w := newCrashLoopWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			idx, rows, blocks := w.runUntilRepairEvent(n, h, string(workloadtypes.EventReasonRestartTriggered))
			opened := h.instance(idx)
			if opened == nil || opened.Phase != workloadtypes.InstancePhaseRestarting {
				t.Fatalf("Instance %d should be Restarting after its repair opened; picture:\n%s", idx, w.picture(h))
			}
			set := opened.Incarnation
			w.stalePass(n, h, rows, blocks)
			w.settle(n, h)
			after := h.instance(idx)
			if after == nil || after.Incarnation != set {
				t.Fatalf("the attempt must go on at set %d; got %+v; picture:\n%s", set, after, w.picture(h))
			}
			noFailingClass(t, n, "the pass behind the open must leave the attempt as it is;")
		})
	}
}

func TestCrashLoopRetries_AChangedTargetStillChecksTheOtherInstances(t *testing.T) {
	cfg := crashLoopLockConfigs()[3]
	w := newCrashLoopWorld(t, cfg)
	n := w.start()
	h := w.prepare(w.restore(n.snap))
	w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
	w.settle(n, h)
	w.setPartition(h, 1)
	w.play(n, h, repairMove{kind: "push", arg: strings.TrimPrefix(fixedImage, rollImagePrefix)})
	var updated *workloadtypes.InstanceStatus
	for i := 0; i < 3*w.settlePasses && updated == nil; i++ {
		w.fresh(n, h)
		for _, row := range h.irStatuses() {
			if row.Phase == workloadtypes.InstancePhaseReady && row.RunningRevision == h.target.Name {
				updated = &row
			}
		}
	}
	if updated == nil || len(h.podsOf(updated.Index)) == 0 {
		t.Fatal("the corrected version did not reach one instance")
	}
	limit := 2 + int(cfg.repair.knobs.tries)
	for i := 1; i <= limit+1; i++ {
		extra := h.podsOf(updated.Index)[0].DeepCopy()
		extra.Name = fmt.Sprintf("extra-%d", i)
		extra.ResourceVersion, extra.UID = "", ""
		extra.Labels[query.LabelRevisionHash] = query.RevisionFromName(n.mem.crashRev).Hash()
		extra.Labels[query.LabelInstanceIncarnation] = fmt.Sprint(updated.Incarnation + int64(i))
		if err := h.c.Create(h.ctx, extra); err != nil {
			t.Fatal(err)
		}
	}
	before := len(n.found)
	w.watchSets(n, h, h.irStatuses())
	for _, f := range n.found[before:] {
		if f.class == classMoreSetsThanSpec {
			return
		}
	}
	t.Fatalf("the model accepted %d old-version sets at updated instance %d", limit+1, updated.Index)
}

func TestCrashLoopRetries_AStationaryOldInstanceCannotExcuseChangesElsewhere(t *testing.T) {
	w := newCrashLoopWorld(t, crashLoopLockConfigs()[3])
	n := w.start()
	h := w.prepare(w.restore(n.snap))
	n.mem.crashRev = h.target.Name
	w.setPartition(h, 1)
	w.play(n, h, repairMove{kind: "push", arg: strings.TrimPrefix(fixedImage, rollImagePrefix)})
	before := len(n.found)
	w.settlePasses = 3
	w.settle(n, h)
	if n.quiet {
		t.Fatal("the model needs three changing passes on the instance being updated")
	}
	for _, f := range n.found[before:] {
		if f.class == "churn" {
			return
		}
	}
	t.Fatal("the model excused three changing passes although the old instance did not rebuild")
}

// Repairing an instance while its rollout or configuration changes.

// These tests use repairWorld when a component is idle, during a rollout,
// and when an operator acts while a fault is present. Each configuration
// sets when the fault occurs. The cases include
// the roll idle; a push of a sound revision settling (the first attempt
// opened, nothing promoted yet), rotating (some Instances promoted, one
// attempt open, some still on the old version), draining (an attempt's
// old pods are leaving) or at its last Instance; a push whose retries are
// spent, the old Instances serving on; a canary step (a partition keeps
// every Instance but one on the old version); a roll paused mid-way. Each
// runs under RecreatePod or SurgeThenDrain at 10 percent, for gangs of
// one to eight pods. The faults are the idle model's, plus a pod the
// kubelet refused after placement. The operator's moves are a push back
// to the old version, a push forward, a resize by one Instance each way,
// a partition set or cleared, a pause and a resume.
//
// Two checks are added at every state. A revision's retry record is
// charged at most once per loss: a loss is an attempt that ended or a
// failure newly recorded on a row, counted along the path, and the
// record's attempts never run ahead of the losses. Once no fault stands
// in the world and nothing is left to wait for, every Instance serves
// whole unless its revision's retries are spent, which only the operator
// ends: a Failed row that never starts again, a repair that never opens
// while nothing holds it, an attempt or a wait that never ends each fail
// the test.

// TestRepair_FaultsDuringARollEndServingOrNamed lands the faults while a
// push of a sound revision is settling, rotating, draining or at its last
// Instance, under RecreatePod and SurgeThenDrain.
func TestRepair_FaultsDuringARollEndServingOrNamed(t *testing.T) {
	repairExplore(t, func(c repairConfig) bool {
		switch c.moment {
		case momentSettling, momentRotating, momentDraining, momentLast:
			return c.story != storyOperator
		}
		return false
	})
}

// TestRepair_FaultsUnderAHeldCanaryOrPausedRollEndServingOrNamed lands the
// faults on a roll whose retries are spent, on a canary step and on a
// paused roll, and on the idle Component under both strategies.
func TestRepair_FaultsUnderAHeldCanaryOrPausedRollEndServingOrNamed(t *testing.T) {
	repairExplore(t, func(c repairConfig) bool {
		switch c.moment {
		case momentIdle, momentHeld, momentCanary, momentPaused:
			return c.story != storyOperator
		}
		return false
	})
}

// TestRepair_OperatorActionsBesideAFaultEndServingOrNamed plays the
// operator's actions (a push back or forward, a resize, a partition, a
// pause and a resume) beside a lost pod or an exiting runner at every
// moment.
func TestRepair_OperatorActionsBesideAFaultEndServingOrNamed(t *testing.T) {
	repairExplore(t, func(c repairConfig) bool { return c.moment != "" && c.story == storyOperator })
}

// TestRepair_ACanaryInstanceWhosePodCannotStartAfterPromotionIsFailedWithoutARepair
// holds the current reading of the model's first finding. Eight single-pod
// Instances; a canary step keeps seven on version 1 and moves Instance 7
// to version 2, which serves. Its pod then stops in ImagePullBackOff (the
// node lost the image after a container restart) and the start grace
// passes. The row is written Failed with no operation, no retry
// record names version 2, no repair opens, and the roll's hold names the
// Instance for good. A change of behaviour flips the three middle checks:
// the repair opens, or the failure counts on version 2's retry record so
// the Instance is rebuilt on the retry schedule and the revision is held
// once the retries are spent.
func TestRepair_ACanaryInstanceWhosePodCannotStartAfterPromotionIsFailedWithoutARepair(t *testing.T) {
	cfg := repairConfig{shape: repairShape{8, 1}, policy: v1beta1.InstanceRestartPolicyRecreateInstance,
		knobs: repairKnobs{deadlines: "chart", tries: 3}, story: storyWaiting, moment: momentCanary, strategy: workloadtypes.UpdateStrategyRecreatePod}
	w := newRepairWorld(t, cfg)
	n := w.walk(w.start(), "waiting:ImagePullBackOff@7", "tick-all")
	h := w.restore(n.snap)
	s := h.instance(7)
	if s == nil || s.RunningRevision != h.target.Name {
		t.Fatalf("Instance 7 should run the canary revision; picture:\n%s", w.picture(h))
	}
	if h.currentRevision == h.target.Name {
		t.Fatalf("the canary step should keep the current revision at version 1; picture:\n%s", w.picture(h))
	}
	if s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil {
		t.Errorf("current reading: Instance 7 is written Failed with no operation; got %s with operation %v; picture:\n%s", s.Phase, s.Operation, w.picture(h))
	}
	if b := h.findBlock(h.target.Name); b != nil {
		t.Errorf("current reading: no retry record names the canary revision; got %s with %d attempts", b.State, b.AttemptsStarted)
	}
	if restarts := eventsNaming(h, workloadtypes.EventReasonRestartTriggered, 7); restarts != 0 {
		t.Errorf("current reading: no repair opens on Instance 7; got %d RestartTriggered events", restarts)
	}
	if named := w.named(n, h, *s); !strings.HasPrefix(named, "hold:") && !strings.HasPrefix(named, "Failed:") {
		t.Errorf("the state should name Instance 7 through the roll's hold or its failure record; got %q", named)
	}
	for _, f := range n.found {
		if f.class == knownFailedAheadOfCurrent {
			return
		}
	}
	t.Errorf("the model should read the picture as %s; it found %v", knownFailedAheadOfCurrent, n.found)
}

// TestRepair_ARefusedWorkerDuringARebuildKeepsTheCrashOnTheRetrySchedule:
// four gangs of two pods are rebuilt whole on a pod restart, with a retry
// schedule of two attempts for the revision. The leader of gang 0 exits
// after Ready, the policy rebuilds the gang, and the row's record names
// the leader's container. The kubelet refuses the forming gang's worker;
// the refused member is deleted for its replacement and the record keeps
// naming the leader's exit. So when the rebuilt gang's leader exits again
// inside the crash window, the exit counts as attempt 1 of 2 on version
// 1's retry record and the next rebuild waits the backoff, exactly as it
// does without the refusal (the control).
func TestRepair_ARefusedWorkerDuringARebuildKeepsTheCrashOnTheRetrySchedule(t *testing.T) {
	cfg := repairConfig{shape: repairShape{4, 2}, policy: v1beta1.InstanceRestartPolicyRecreateInstance,
		knobs: repairKnobs{deadlines: "short", tries: 2, shortDelays: true, forceDelete: true}, story: storyExit}
	retryText := func(b *workloadtypes.RetryBlock) string {
		if b == nil {
			return "no retry record"
		}
		return fmt.Sprintf("%s after %d attempt(s)", b.State, b.AttemptsStarted)
	}

	control := newRepairWorld(t, cfg)
	n := control.walk(control.root(), "exit@0/leader", "exit@0/leader+5p")
	h := control.restore(n.snap)
	controlRow, controlBlock := h.instance(0), h.findBlock(h.target.Name)
	if controlRow == nil || controlBlock == nil || controlBlock.AttemptsStarted != 1 {
		t.Fatalf("without a refusal, the rebuilt gang's exit after Ready counts as attempt 1 of 2 on version 1's retry record; got %s; picture:\n%s", retryText(controlBlock), control.picture(h))
	}
	controlRestarts := eventsNaming(h, workloadtypes.EventReasonRestartTriggered, 0)

	w := newRepairWorld(t, cfg)
	n = w.walk(w.root(), "exit@0/leader", "reject:UnexpectedAdmissionError@0/worker+2p")
	h = w.restore(n.snap)
	s := h.instance(0)
	if s == nil || eventsNaming(h, workloadtypes.EventReasonRestartTriggered, 0) != 1 {
		t.Fatalf("the leader's exit should have opened one repair of gang 0; picture:\n%s", w.picture(h))
	}
	if eventsNaming(h, workloadtypes.EventReasonTerminalPodRecycled, 0) == 0 {
		t.Fatalf("the refused worker should have been deleted for its replacement; picture:\n%s", w.picture(h))
	}
	if b := h.findBlock(h.target.Name); b != nil {
		t.Fatalf("no exit has counted yet, so version 1 should have no retry record; got %s", retryText(b))
	}
	if s.LastFailure == nil || !strings.HasSuffix(s.LastFailure.PodName, "-leader-0") || s.LastFailure.ContainerName == "" {
		t.Errorf("the row's record must keep naming the leader's exit while the refused worker is replaced; got %s", terminationText(s.LastFailure))
	}
	for _, f := range n.found {
		if f.class == "rebuild-without-record" {
			t.Errorf("the model read the rebuild as one without a record: %s", f.message)
		}
	}

	n = w.walk(n, "exit@0/leader+5p")
	h = w.restore(n.snap)
	s = h.instance(0)
	if b := h.findBlock(h.target.Name); b == nil || b.AttemptsStarted != 1 || b.State != controlBlock.State {
		t.Errorf("the exit after the refusal must count on version 1's retry record as the exit without it does (%s); got %s; picture:\n%s", retryText(controlBlock), retryText(b), w.picture(h))
	}
	if s == nil || s.Phase != controlRow.Phase || eventsNaming(h, workloadtypes.EventReasonRestartTriggered, 0) != controlRestarts {
		t.Errorf("the gang must wait the retry schedule as it does without the refusal (%s, %d restart(s)); picture:\n%s", controlRow.Phase, controlRestarts, w.picture(h))
	}
}

// TestRepair_APromotedGangThatLosesAMemberUnderNoneIsRefilledWhileTheRollIsOpen:
// four gangs of two pods under restart policy None roll; at the rotating
// moment one gang is already promoted, one attempt is open and two gangs
// still run version 1, and at the canary moment one gang is promoted while
// a partition holds the other three. The promoted gang's leader is
// deleted. The policy rebuilds nothing, so the lost pod is the Create
// pass's to refill, and the open roll must not keep that pass from it:
// once the kubelet has let the deleted pod go, the leader is re-created,
// the gang serves whole again, no hold names it, and the roll goes on to
// its end once the operator lets it. The canary case is the control: with
// nothing to start the pass reaches the full Create scope on its own.
func TestRepair_APromotedGangThatLosesAMemberUnderNoneIsRefilledWhileTheRollIsOpen(t *testing.T) {
	for _, tc := range []struct {
		name     string
		strategy workloadtypes.UpdateStrategyType
		moment   string
	}{
		{"surge roll with one attempt open", workloadtypes.UpdateStrategySurgeThenDrain, momentRotating},
		{"drain-first roll with one attempt open", workloadtypes.UpdateStrategyRecreatePod, momentRotating},
		{"canary step holding the rest", workloadtypes.UpdateStrategySurgeThenDrain, momentCanary},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := repairConfig{shape: repairShape{4, 2}, policy: v1beta1.InstanceRestartPolicyNone,
				knobs: repairKnobs{deadlines: "short", tries: 2, shortDelays: true, forceDelete: true}, story: storyExit, moment: tc.moment, strategy: tc.strategy}
			w := newRepairWorld(t, cfg)
			root := w.start()
			h := w.restore(root.snap)
			promoted := promotedGangOf(h)
			if promoted < 0 {
				t.Fatalf("the %s moment should hold a promoted gang; picture:\n%s", tc.moment, w.picture(h))
			}
			// The deleted pod leaves once its termination grace has run;
			// the tick steps the clock past it.
			n := w.walk(root, fmt.Sprintf("delete@%d/leader", promoted), "tick")
			h = w.restore(n.snap)
			if live := len(h.podsOf(promoted)); live != 2 {
				t.Errorf("the lost leader must be re-created while the roll is open; the gang has %d live pod(s); picture:\n%s", live, w.picture(h))
			}
			s := h.instance(promoted)
			if s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || s.RunningRevision != h.target.Name || !w.servingSet(h, promoted) {
				t.Errorf("the refilled gang must serve whole again on version 2 with no operation; picture:\n%s", w.picture(h))
			}
			if s != nil {
				if named := w.named(n, h, *s); strings.HasPrefix(named, "hold:") {
					t.Errorf("no hold may name the refilled gang; got %q; picture:\n%s", named, w.picture(h))
				}
			}
			if tc.moment == momentCanary {
				n = w.walk(n, "partition:clear")
			}
			n, h = w.tickUntilSettled(n, 12)
			if !w.settled(h) {
				t.Errorf("the roll must go on to its end once the gang serves whole; picture:\n%s", w.picture(h))
			}
			for _, f := range n.found {
				t.Errorf("the model must read nothing to report on this path; it found %s: %s", f.class, f.message)
			}
		})
	}
}

// promotedGangOf is the index of the first Instance Ready on the target
// with no operation, or -1 when none is.
func promotedGangOf(h *recoveryHarness) int32 {
	for _, s := range h.irStatuses() {
		if s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && s.RunningRevision == h.target.Name {
			return s.Index
		}
	}
	return -1
}

// tickUntilSettled steps the clock past the next timer, at most limit
// times, until every Instance serves whole on the target, and returns
// the node and the harness it reached.
func (w *repairWorld) tickUntilSettled(n *repairNode, limit int) (*repairNode, *recoveryHarness) {
	h := w.restore(n.snap)
	for i := 0; i < limit && !w.settled(h); i++ {
		n = w.walk(n, "tick")
		h = w.restore(n.snap)
	}
	return n, h
}

// TestRepair_AGangWhoseRefillRanPastTheDeadlineServesAgainOnceItsSetRuns:
// eight gangs of three under restart policy None, a canary step keeping
// seven on version 1. The kubelet refuses gang 0's leader; the engine
// deletes the refused pod and opens a Create for the gap; the clock runs
// past InstanceReadyTimeout before the refused pod has gone. The row is
// written Failed with no operation and version 1's retry record counts
// one attempt. The replacement leader then runs, and once the record's
// backoff has passed the gang, held on version 1 by the canary step, is
// put back into rotation: the row returns to Ready on version 1 with
// every pod serving, and the model reads nothing wrong in the picture.
func TestRepair_AGangWhoseRefillRanPastTheDeadlineServesAgainOnceItsSetRuns(t *testing.T) {
	cfg := repairConfig{shape: repairShape{8, 3}, policy: v1beta1.InstanceRestartPolicyNone,
		knobs: repairKnobs{deadlines: "short", tries: 2, shortDelays: true, forceDelete: true}, story: storyNode, moment: momentCanary, strategy: workloadtypes.UpdateStrategyRecreatePod}
	w := newRepairWorld(t, cfg)
	n := w.walk(w.start(), "reject:UnexpectedAdmissionError@0/leader", "tick-all")
	h := w.restore(n.snap)
	s := h.instance(0)
	if s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil || s.LastFailure == nil || s.LastFailure.Reason != "DeadlineExceeded" {
		t.Fatalf("the refill should have run past the deadline and left the row Failed with no operation; picture:\n%s", w.picture(h))
	}
	revision := s.RunningRevision
	if revision == "" || revision == h.target.Name {
		t.Fatalf("the canary step should keep gang 0 on version 1; picture:\n%s", w.picture(h))
	}
	if b := h.findBlock(revision); b == nil || b.AttemptsStarted != 1 {
		t.Fatalf("the deadline should count as attempt 1 on version 1's retry record; picture:\n%s", w.picture(h))
	}

	n = w.walk(n, "tick-all", "tick-1m")
	h = w.restore(n.snap)
	s = h.instance(0)
	if s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || s.RunningRevision != revision || !w.servingSet(h, 0) {
		t.Errorf("once its set runs the gang must return to Ready on version 1 with every pod serving; picture:\n%s", w.picture(h))
	}
	serving := 0
	for _, pod := range h.podsOf(0) {
		if pod.Status.Phase == corev1.PodRunning && pod.DeletionTimestamp == nil && podConditionTrue(pod, corev1.PodReady) {
			serving++
		}
	}
	if serving != 3 {
		t.Errorf("every pod of the gang must be in rotation; got %d of 3; picture:\n%s", serving, w.picture(h))
	}
	for _, f := range n.found {
		t.Errorf("the model should read nothing wrong once the gang serves again; it found %s: %s", f.class, f.message)
	}
}

// TestRepair_AHeldInstanceWhoseRebuildHadNoRoomServesAgainOnceItIsPlaced:
// eight single-pod Instances under restart policy None, a canary step
// keeping seven on version 1. The cluster has no room when Instance 0's
// pod is deleted, so the Create pass's rebuild on version 1 waits for
// placement until the placement grace ends it: the row is written Failed
// with no operation, and the failure, the environment's, counts on no
// retry record. When room comes back the pod is placed and runs, and the
// Instance, held on version 1 by the step, is put back into rotation at
// once: the row returns to Ready on version 1 with its pod serving.
func TestRepair_AHeldInstanceWhoseRebuildHadNoRoomServesAgainOnceItIsPlaced(t *testing.T) {
	cfg := repairConfig{shape: repairShape{8, 1}, policy: v1beta1.InstanceRestartPolicyNone,
		knobs: repairKnobs{deadlines: "short", tries: 2, shortDelays: true, forceDelete: true}, story: storyRoom, moment: momentCanary, strategy: workloadtypes.UpdateStrategyRecreatePod}
	w := newRepairWorld(t, cfg)
	n := w.walk(w.start(), "no-room", "delete@0", "tick-all", "tick-all")
	h := w.restore(n.snap)
	s := h.instance(0)
	if s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil || s.LastFailure == nil || s.LastFailure.Reason != "Unschedulable" {
		t.Fatalf("the placement grace should have ended the rebuild and left the row Failed with no operation; picture:\n%s", w.picture(h))
	}
	revision := s.RunningRevision
	if revision == "" || revision == h.target.Name {
		t.Fatalf("the canary step should keep Instance 0 on version 1; picture:\n%s", w.picture(h))
	}
	if b := h.findBlock(revision); b != nil {
		t.Fatalf("a failure the environment caused counts on no retry record; got %s after %d attempt(s)", b.State, b.AttemptsStarted)
	}

	n = w.walk(n, "room-back")
	h = w.restore(n.snap)
	s = h.instance(0)
	if s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || s.RunningRevision != revision || !w.servingSet(h, 0) {
		t.Errorf("once its pod is placed and runs the Instance must return to Ready on version 1 with the pod serving; picture:\n%s", w.picture(h))
	}
	for _, f := range n.found {
		t.Errorf("the model should read nothing wrong once the Instance serves again; it found %s: %s", f.class, f.message)
	}
}

// TestRepair_AFailedInstanceTheRollMayTakeIsRecreatedByTheRoll holds the
// boundary of the held re-prove: eight single-pod Instances under restart
// policy None with a roll under way and nothing holding Instance 0 on
// version 1. The same placement wait ends its rebuild Failed with no
// operation; the row is the roll's, so once room comes back the roll
// recreates the Instance onto version 2 instead of the Create pass proving
// it on version 1, and the roll finishes with every Instance on version 2.
func TestRepair_AFailedInstanceTheRollMayTakeIsRecreatedByTheRoll(t *testing.T) {
	cfg := repairConfig{shape: repairShape{8, 1}, policy: v1beta1.InstanceRestartPolicyNone,
		knobs: repairKnobs{deadlines: "short", tries: 5, shortDelays: true, forceDelete: true}, story: storyRoom, moment: momentRotating, strategy: workloadtypes.UpdateStrategyRecreatePod}
	w := newRepairWorld(t, cfg)
	root := w.start()
	h := w.restore(root.snap)
	old := int32(-1)
	for _, s := range h.irStatuses() {
		if s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && s.RunningRevision != h.target.Name {
			old = s.Index
			break
		}
	}
	if old < 0 {
		t.Fatalf("the rotating moment should hold an Instance still on version 1; picture:\n%s", w.picture(h))
	}
	n := w.walk(root, "no-room", fmt.Sprintf("delete@%d", old), "tick-all", "tick-all")
	h = w.restore(n.snap)
	s := h.instance(old)
	if s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil {
		t.Fatalf("the placement grace should have ended the rebuild and left the row Failed with no operation; picture:\n%s", w.picture(h))
	}
	n = w.walk(n, "room-back", "tick-1m", "tick-1m", "tick-1m", "tick-1m")
	h = w.restore(n.snap)
	s = h.instance(old)
	if s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || s.RunningRevision != h.target.Name || !w.servingSet(h, old) {
		t.Errorf("a Failed Instance the roll may take is the roll's: it must end Ready on version 2 with its pod serving; picture:\n%s", w.picture(h))
	}
}
