package ops_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Restarting an instance drains its old pods and rebuilds its pod set.

// sliceWithEndpoint constructs one routed-service endpoint for a restart Pod.
func sliceWithEndpoint(namespace, sliceName, serviceName string, pod *corev1.Pod, ready bool) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sliceName,
			Namespace: namespace,
			Labels:    map[string]string{discoveryv1.LabelServiceName: serviceName},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{
			Addresses:  []string{"10.0.0.1"},
			Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(ready)},
			TargetRef: &corev1.ObjectReference{
				Kind:      "Pod",
				Namespace: pod.Namespace,
				Name:      pod.Name,
			},
		}},
	}
}

type deleteOptionsRecordingClient struct {
	client.Client
	deletes   []*client.DeleteOptions
	deleteErr error
}

func (c *deleteOptionsRecordingClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	c.deletes = append(c.deletes, (&client.DeleteOptions{}).ApplyOptions(opts))
	if c.deleteErr != nil {
		return c.deleteErr
	}
	return c.Client.Delete(ctx, obj, opts...)
}

type podListCountingClient struct {
	client.Client
	podLists           int
	endpointSliceLists int
}

func (c *podListCountingClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	switch list.(type) {
	case *corev1.PodList:
		c.podLists++
	case *discoveryv1.EndpointSliceList:
		c.endpointSliceLists++
	}
	return c.Client.List(ctx, list, opts...)
}

func TestRestart_NilClient(t *testing.T) {
	resetExpectations(t)
	plan := workload.ComponentPlan{Component: workload.ComponentEngine}
	inst := workload.InstancePlan{Index: 0, Incarnation: 1}
	if _, err := ops.Restart(context.Background(), workload.Deps{}, workload.ReconcileInput{}, plan, inst, nil, ""); err == nil {
		t.Fatal("expected error for nil client")
	}
}

func TestRestart_FirstPassBumpsIncarnationAndPatchesStatus(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	pod := podAtIncarnation(isvc, 0, 1, true /* ready */, true /* serving */)
	c := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], fixtureRevision(t, isvc), "test trigger")
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if done {
		t.Fatalf("expected done=false on first pass (drain not converged)")
	}

	// Status should now be Phase=Restarting, Incarnation=2.
	s := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceRestarting {
		t.Errorf("Phase: got %q want Restarting", s.Phase)
	}
	if s.Incarnation != 2 {
		t.Errorf("Incarnation: got %d want 2 (bumped from 1)", s.Incarnation)
	}
	if s.Operation == nil || s.Operation.Type != v1beta1.InstanceOperationRestart {
		t.Fatalf("Operation: %+v", s.Operation)
	}
	if s.Operation.Reason != "test trigger" {
		t.Errorf("Operation.Reason: got %q want %q", s.Operation.Reason, "test trigger")
	}
	if s.Operation.Step != "Drain" {
		t.Errorf("Operation.Step: got %q want Drain", s.Operation.Step)
	}
}

func TestRestart_DrainOldPod_FlipsServingFalse(t *testing.T) {
	// Pre-bumped status (Restarting at Inc=2); old pod at Inc=1 still has
	// serving=True. Restart should flip serving=False and requeue while
	// EndpointSlice still publishes the pod as Ready.
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 2,
		Phase:       v1beta1.OMENativeInstanceRestarting,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "x",
		},
	}
	pod := podAtIncarnation(isvc, 0, 1, true, true)
	slice := sliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-rev-"+testRevisionHash, pod, true /* still Ready */)
	c := newFakeClient(t, isvc, ir, pod, slice)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], fixtureRevision(t, isvc), "trigger")
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if done {
		t.Fatalf("expected done=false while drain hasn't converged")
	}

	got := &corev1.Pod{}
	_ = c.Get(context.Background(), client.ObjectKeyFromObject(pod), got)
	if podreadiness.IsServing(got) {
		t.Errorf("pod %s ome.io/serving should be False, got %+v", got.Name, got.Status.Conditions)
	}
}

func TestRestart_DeletesOldPodOnceDrained(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 2,
		Phase:       v1beta1.OMENativeInstanceRestarting,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "x",
		},
	}
	pod := podAtIncarnation(isvc, 0, 1, true, false /* already drained */)
	slice := sliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-rev-"+testRevisionHash, pod, false /* Ready=false */)
	base := newFakeClient(t, isvc, ir, pod, slice)
	c := &deleteOptionsRecordingClient{Client: base}
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], fixtureRevision(t, isvc), "trigger")
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if done {
		t.Fatalf("expected done=false after issuing delete (next pass creates new pod)")
	}

	// Old pod should be gone.
	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err == nil {
		t.Errorf("old pod %s should be deleted", pod.Name)
	}
	if workload.DefaultExpectations.Satisfied("prod", "llama-70b", workload.ComponentEngine, 0) {
		t.Errorf("ExpectDeletes should record the in-flight delete")
	}
	if len(c.deletes) != 1 || c.deletes[0].Preconditions == nil || c.deletes[0].Preconditions.UID == nil || *c.deletes[0].Preconditions.UID != pod.UID {
		t.Errorf("delete preconditions = %+v, want observed UID %q", c.deletes, pod.UID)
	}
}

func TestRestart_DeleteRequiresObservedUID(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceRestarting,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "x"},
	}
	pod := podAtIncarnation(isvc, 0, 1, true, false)
	pod.UID = ""
	serviceName := query.PerRevisionServiceName(isvc.Name, workload.ComponentEngine, testRevisionHash)
	slice := sliceWithEndpoint(isvc.Namespace, "engine-svc-1", serviceName, pod, false)
	base := newFakeClient(t, isvc, ir, pod, slice)
	recording := &deleteOptionsRecordingClient{Client: base}
	input := buildTestInput(isvc, recording, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(recording, isvc)

	_, err := ops.Restart(context.Background(), workload.Deps{Client: recording}, input, plan, plan.Instances[0], fixtureRevision(t, isvc), "trigger")
	if err == nil || !strings.Contains(err.Error(), "without an observed UID") {
		t.Fatalf("Restart error = %v, want missing-UID failure", err)
	}
	if len(recording.deletes) != 0 {
		t.Fatalf("missing-UID observation issued %d deletes, want 0", len(recording.deletes))
	}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(pod), &corev1.Pod{}); err != nil {
		t.Fatalf("missing-UID Pod was deleted: %v", err)
	}
}

func TestRestartBatch_UIDConflictPreservesSameNameReplacement(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceRestarting,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "x"},
	}
	observed := podAtIncarnation(isvc, 0, 1, true, false)
	replacement := observed.DeepCopy()
	replacement.UID = "replacement-pod-uid"
	serviceName := query.PerRevisionServiceName(isvc.Name, workload.ComponentEngine, testRevisionHash)
	slice := sliceWithEndpoint(isvc.Namespace, "engine-svc-1", serviceName, replacement, false)
	base := newFakeClient(t, isvc, ir, replacement, slice)
	recording := &deleteOptionsRecordingClient{
		Client: base,
		deleteErr: apierrors.NewConflict(
			schema.GroupResource{Resource: "pods"}, observed.Name, apierrors.NewBadRequest("UID precondition does not match")),
	}
	expectations := workload.NewExpectations()
	deps := workload.Deps{Client: recording, Expectations: expectations}
	input := buildTestInput(isvc, recording, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(recording, isvc)
	batch := ops.NewRestartBatch(deps, input)

	done, err := batch.Advance(context.Background(), deps, input, plan, plan.Instances[0], fixtureRevision(t, isvc), "trigger", []*corev1.Pod{observed})
	if err != nil {
		t.Fatalf("UID conflict must request a fresh observation: %v", err)
	}
	if done {
		t.Fatal("UID conflict cannot complete the restart")
	}
	if len(recording.deletes) != 1 || recording.deletes[0].Preconditions == nil || recording.deletes[0].Preconditions.UID == nil || *recording.deletes[0].Preconditions.UID != observed.UID {
		t.Fatalf("delete options = %v, want observed UID %q", recording.deletes, observed.UID)
	}
	if !expectations.Satisfied(input.Key.Namespace, input.Key.OwnerName, input.Key.Component, 0) {
		t.Fatal("UID conflict must roll back the delete expectation")
	}
	fresh := &corev1.Pod{}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(replacement), fresh); err != nil {
		t.Fatalf("same-name replacement was deleted: %v", err)
	}
	if fresh.UID != replacement.UID {
		t.Fatalf("stored Pod UID = %q, want replacement UID %q", fresh.UID, replacement.UID)
	}
}

func TestRestartBatch_SharesDrainObservationAcrossInstances(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	restarting := func(index int32) v1beta1.OMENativeInstanceStatus {
		return v1beta1.OMENativeInstanceStatus{
			Index: index, Incarnation: 2, Phase: v1beta1.OMENativeInstanceRestarting,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "x"},
		}
	}
	ir := instanceIR(isvc, workload.ComponentEngine, restarting(0), restarting(1))
	pod0 := podAtIncarnation(isvc, 0, 1, true, false)
	pod1 := podAtIncarnation(isvc, 1, 1, true, false)
	serviceName := query.PerRevisionServiceName(isvc.Name, workload.ComponentEngine, testRevisionHash)
	slice := sliceWithEndpoint(isvc.Namespace, "engine-svc-1", serviceName, pod0, false)
	base := newFakeClient(t, isvc, ir, pod0, pod1, slice)
	c := &podListCountingClient{Client: base}
	deps := workload.Deps{Client: c}
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngine(2)
	plan.RestartPolicy = workload.RestartPolicyRecreateInstance
	for i := range plan.Instances {
		plan.Instances[i].Incarnation = 2
	}
	batch := ops.NewRestartBatch(deps, input)

	for i, pod := range []*corev1.Pod{pod0, pod1} {
		done, err := batch.Advance(context.Background(), deps, input, plan, plan.Instances[i], fixtureRevision(t, isvc), "trigger", []*corev1.Pod{pod})
		if err != nil {
			t.Fatalf("Advance instance %d: %v", i, err)
		}
		if done {
			t.Fatalf("Advance instance %d reported done after issuing delete", i)
		}
	}
	if c.endpointSliceLists != 1 {
		t.Errorf("EndpointSlice Lists = %d, want one shared observation for %q", c.endpointSliceLists, serviceName)
	}
}

func TestRestart_RefusesToDeleteOrphanPod(t *testing.T) {
	// A pod under the OMENative selector but missing
	// ome.io/instance-incarnation is an orphan. Restart must emit
	// FoundOrphan and short-circuit rather than deleting it — the operator
	// re-labels or removes it manually.
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	orphan := podAtIncarnation(isvc, 0, 1, true, false)
	orphan.Name = "orphan-pod"
	delete(orphan.Labels, query.LabelInstanceIncarnation)
	c := newFakeClient(t, isvc, ir, orphan)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "trigger")
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if done {
		t.Fatalf("expected done=false: orphan must block Restart from advancing")
	}

	// Orphan pod must STILL exist.
	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(orphan), got); err != nil {
		t.Fatalf("orphan pod must still exist after Restart bails: %v", err)
	}
	if got.DeletionTimestamp != nil {
		t.Errorf("orphan pod must NOT have been deleted; got DeletionTimestamp=%v", got.DeletionTimestamp)
	}
}

func TestRestart_CreatesNewPodAtBumpedIncarnation(t *testing.T) {
	// Status is Restarting at Inc=2, no pods (old already deleted, new
	// not yet created). Restart should create the new pod at Inc=2.
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:           0,
		Incarnation:     2,
		Phase:           v1beta1.OMENativeInstanceRestarting,
		RunningRevision: "llama-70b-engine-" + testRevisionHash,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "x",
		},
	}
	base := newFakeClient(t, isvc, ir, fixtureRevision(t, isvc))
	c := &podListCountingClient{Client: base}
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "trigger")
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if done {
		t.Fatalf("expected done=false after creating new pod (not yet Ready)")
	}
	if c.podLists != 1 {
		t.Errorf("the rebuild used %d Pod Lists, want its one authoritative Instance observation", c.podLists)
	}

	pods := &corev1.PodList{}
	_ = c.List(context.Background(), pods, client.InNamespace("prod"))
	if len(pods.Items) != 1 {
		t.Fatalf("pods: got %d want 1", len(pods.Items))
	}
	if got := pods.Items[0].Labels[query.LabelInstanceIncarnation]; got != "2" {
		t.Errorf("new pod %s incarnation label: got %q want 2", pods.Items[0].Name, got)
	}
}

func TestRestart_ConvergesAcrossPasses(t *testing.T) {
	// End-to-end: start with a Ready instance whose pod is Failed.
	// Trigger Restart and run it until done=true; assert the final state
	// has one new-incarnation pod, serving=True, and Phase=Ready.
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	// Pre-seed RunningRevision so Phase-B recreate has a hash to stamp.
	ir.Status.InstanceStatuses[0].RunningRevision = "llama-70b-engine-" + testRevisionHash
	failed := podAtIncarnation(isvc, 0, 1, true, true)
	failed.Status.Phase = corev1.PodFailed
	slice := sliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-rev-"+testRevisionHash, failed, false /* drained */)
	c := newFakeClient(t, isvc, ir, failed, slice, fixtureRevision(t, isvc))

	const maxPasses = 8
	for pass := 0; pass < maxPasses; pass++ {
		// Re-read each pass: buildPlanSinglePodEngineForRestart needs current
		// status to pick up the new incarnation after Restart bumps it.
		fresh := &v1beta1.InferenceService{}
		_ = c.Get(context.Background(), client.ObjectKeyFromObject(isvc), fresh)
		input := buildTestInput(fresh, c, workload.ComponentEngine)
		plan := buildPlanSinglePodEngineForRestart(c, fresh)

		// Fast-forward: simulate the fake watch observing every delete the
		// previous pass issued.
		workload.DefaultExpectations.Forget("prod", "llama-70b", workload.ComponentEngine, 0)

		// Synthesize ContainersReady on any new-incarnation pod the
		// previous pass created — the fake client doesn't run kubelet.
		makeNewPodReady(t, c, "prod", "llama-70b-engine-0-default-0", plan.Instances[0].Incarnation)

		done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "pod Failed")
		if err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if done {
			// Verify end state.
			s := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
			if s.Phase != v1beta1.OMENativeInstanceReady {
				t.Errorf("final Phase: got %q want Ready", s.Phase)
			}
			if s.Incarnation != 2 {
				t.Errorf("final Incarnation: got %d want 2", s.Incarnation)
			}
			if s.Operation != nil {
				t.Errorf("final Operation: want nil, got %+v", s.Operation)
			}
			return
		}
	}
	t.Fatalf("Restart did not converge after %d passes", maxPasses)
}

// failedPodOOM builds a single-pod-engine pod at the given incarnation
// that is Phase=Failed with an OOMKilled-terminated main container.
func failedPodOOM(isvc *v1beta1.InferenceService, incarnation int64) *corev1.Pod {
	pod := podAtIncarnation(isvc, 0, incarnation, true /* ready */, true /* serving */)
	pod.Status.Phase = corev1.PodFailed
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "main",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Reason:   "OOMKilled",
			ExitCode: 137,
			Message:  "container killed due to memory limit",
		}},
	}}
	return pod
}

// Restart on a failed pod must preserve the pod's container-termination
// diagnostics into InstanceStatus.LastFailure on the first pass, before
// the drain deletes the pod, so the trace survives the rebuild: a gang
// that keeps restarting leaves a failure record instead of vanishing.
func TestRestart_CapturesLastFailureBeforeDrain(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	// Pre-seed RunningRevision so the Restart path has a hash later.
	ir.Status.InstanceStatuses[0].RunningRevision =
		"llama-70b-engine-" + testRevisionHash
	failed := failedPodOOM(isvc, 1)
	c := newFakeClient(t, isvc, ir, failed)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "pod Failed"); err != nil {
		t.Fatalf("Restart: %v", err)
	}

	s := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.LastFailure == nil {
		t.Fatalf("LastFailure: nil, want OOMKilled diagnostics captured before drain")
	}
	if s.LastFailure.PodName != failed.Name {
		t.Errorf("LastFailure.PodName: got %q want %q", s.LastFailure.PodName, failed.Name)
	}
	if s.LastFailure.ContainerName != "main" {
		t.Errorf("LastFailure.ContainerName: got %q want main", s.LastFailure.ContainerName)
	}
	if s.LastFailure.Reason != "OOMKilled" {
		t.Errorf("LastFailure.Reason: got %q want OOMKilled", s.LastFailure.Reason)
	}
	if s.LastFailure.ExitCode == nil || *s.LastFailure.ExitCode != 137 {
		t.Errorf("LastFailure.ExitCode: got %v want 137", s.LastFailure.ExitCode)
	}
}

// A "pod count below desired" restart (the pod already vanished) has no
// pod to read diagnostics from and must NOT clobber a previously-recorded
// LastFailure — the most recent genuine failure trace is preserved.
func TestRestart_PodVanished_PreservesPriorLastFailure(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	s0 := &ir.Status.InstanceStatuses[0]
	s0.RunningRevision = "llama-70b-engine-" + testRevisionHash
	exit := int32(1)
	s0.LastFailure = &v1beta1.InstanceTermination{
		PodName:  "llama-70b-engine-0-default-0",
		Reason:   "Error",
		ExitCode: &exit,
	}
	// No pods exist → "pod count below desired" trigger.
	c := newFakeClient(t, isvc, ir)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "pod count 0 below desired 1"); err != nil {
		t.Fatalf("Restart: %v", err)
	}

	s := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.LastFailure == nil || s.LastFailure.Reason != "Error" {
		t.Fatalf("prior LastFailure must be preserved when no pod yields a fresh signal; got %+v", s.LastFailure)
	}
}

// A repair opened for a runner that restarted after Ready records the death
// from the pod set read live, the read the trigger selected it on. The
// informer can still show the runner's first run with its readiness gone
// and no termination when the apiserver already shows the restart; a stamp
// made from that stale read would open the repair with no failure record,
// and the drain then deletes the pod with the only copy. The row's record
// is what the roll's crash reading and a canary's timed soak anchor on.
//
// Cells: instance/Ready/pod.containerRestart/before
func TestRestart_CapturesLastFailureFromTheLiveRead(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].RunningRevision = "llama-70b-engine-" + testRevisionHash
	// Whole seconds: the record round-trips through the status at that grain.
	readySince := metav1.NewTime(time.Now().Add(-40 * time.Second).Truncate(time.Second))
	ir.Status.InstanceStatuses[0].ReadySince = &readySince
	died := readySince.Add(10 * time.Second)

	// The cache: the first run, readiness gone, nothing terminated yet.
	cached := podForInstance(isvc, 0, false, true)
	cached.Status.Phase = corev1.PodRunning
	cached.Status.ContainerStatuses = []corev1.ContainerStatus{
		runnerStatus(constants.MainContainerName, readySince.Add(-30*time.Second), nil),
	}
	// The apiserver: the kubelet restarted the runner and kept the death.
	live := cached.DeepCopy()
	live.Status.ContainerStatuses = []corev1.ContainerStatus{
		runnerStatus(constants.MainContainerName, died.Add(2*time.Second), &corev1.ContainerStateTerminated{
			Reason:     "Error",
			ExitCode:   1,
			FinishedAt: metav1.NewTime(died),
		}),
	}
	c := newFakeClient(t, isvc, ir, cached)
	reads := newFakeClient(t, live)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c, APIReader: reads}, input, plan, plan.Instances[0], nil, "runner restarted after Ready"); err != nil {
		t.Fatalf("Restart: %v", err)
	}

	s := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceRestarting {
		t.Fatalf("Phase: got %q want Restarting", s.Phase)
	}
	if s.LastFailure == nil {
		t.Fatalf("LastFailure: nil, want the death the trigger read recorded before the drain")
	}
	if s.LastFailure.PodName != cached.Name || s.LastFailure.ContainerName != constants.MainContainerName {
		t.Errorf("LastFailure names %s/%s, want %s/%s", s.LastFailure.PodName, s.LastFailure.ContainerName, cached.Name, constants.MainContainerName)
	}
	if s.LastFailure.ExitCode == nil || *s.LastFailure.ExitCode != 1 {
		t.Errorf("LastFailure.ExitCode: got %v want 1", s.LastFailure.ExitCode)
	}
	if !s.LastFailure.Time.Equal(&metav1.Time{Time: died}) {
		t.Errorf("LastFailure.Time: got %v want the death at %v", s.LastFailure.Time, died)
	}
}

// A repair opened for a runner that restarted after Ready while the
// kubelet shows no termination for it yet still records the death: the
// row names the pod and the runner with the exit unobserved, dated at
// the pass. Read from the new run's start alone, the restart would
// otherwise leave the row no record, and the rebuilt set's own death
// would read as a first death again.
//
// Cells: instance/Ready/pod.containerRestart/before
func TestRestart_RecordsAnUnobservedExitOfTheRunner(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].RunningRevision = "llama-70b-engine-" + testRevisionHash
	// Whole seconds: the record round-trips through the status at that grain.
	now := time.Now().Truncate(time.Second)
	readySince := metav1.NewTime(now.Add(-40 * time.Second))
	ir.Status.InstanceStatuses[0].ReadySince = &readySince

	// The kubelet's report: the runner's new run began after Ready, and
	// the run that ended is not on the status yet.
	pod := podForInstance(isvc, 0, false, true)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		runnerStatus(constants.MainContainerName, readySince.Add(10*time.Second), nil),
	}
	c := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.Clock = clocktesting.NewFakeClock(now)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	fires, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod})
	if !fires {
		t.Fatalf("a runner whose run began after Ready must trigger the policy's rebuild")
	}
	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c, APIReader: c}, input, plan, plan.Instances[0], nil, reason); err != nil {
		t.Fatalf("Restart: %v", err)
	}

	s := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceRestarting {
		t.Fatalf("Phase: got %q want Restarting", s.Phase)
	}
	if s.LastFailure == nil {
		t.Fatalf("LastFailure: nil; a rebuild opened on a restart the kubelet shows no termination for must still record the death")
	}
	if s.LastFailure.PodName != pod.Name || s.LastFailure.ContainerName != constants.MainContainerName {
		t.Errorf("LastFailure names %s/%s, want %s/%s", s.LastFailure.PodName, s.LastFailure.ContainerName, pod.Name, constants.MainContainerName)
	}
	if s.LastFailure.Reason != workload.RunnerExitUnobservedReason || s.LastFailure.ExitCode != nil {
		t.Errorf("LastFailure: got reason %q exit %v, want %q with no exit code", s.LastFailure.Reason, s.LastFailure.ExitCode, workload.RunnerExitUnobservedReason)
	}
	if !s.LastFailure.Time.Equal(&metav1.Time{Time: now}) {
		t.Errorf("LastFailure.Time: got %v want the pass at %v", s.LastFailure.Time, now)
	}
}

// DetectRestartTrigger must return a rich, operator-readable reason for a
// failed pod (container + terminated reason + exit code), not the bare
// "pod X Failed" — and the Restart event carries it.
//
// Cells: instance/Ready/pod.phaseTerminal[Failed]/before
func TestDetectRestartTrigger_RichReasonForFailedPod(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	failed := failedPodOOM(isvc, 1)
	c := newFakeClient(t, isvc, ir, failed)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	needs, reason, err := ops.DetectRestartTrigger(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0])
	if err != nil {
		t.Fatalf("DetectRestartTrigger: %v", err)
	}
	if !needs {
		t.Fatalf("expected needsRestart=true for a Failed pod")
	}
	if !strings.Contains(reason, "OOMKilled") || !strings.Contains(reason, "137") {
		t.Errorf("reason must name the termination cause; got %q", reason)
	}
}

// The RestartTriggered Warning event must carry the rich reason so the
// cause is visible in `kubectl describe` even after the pod is gone.
func TestRestart_EmitsRichRestartTriggeredEvent(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].RunningRevision =
		"llama-70b-engine-" + testRevisionHash
	failed := failedPodOOM(isvc, 1)
	c := newFakeClient(t, isvc, ir, failed)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	rec := record.NewFakeRecorder(16)

	// Pass the rich reason (as the dispatcher would, via DetectRestartTrigger).
	_, reason, _ := ops.DetectRestartTrigger(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0])
	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c, Recorder: rec}, input, plan, plan.Instances[0], nil, reason); err != nil {
		t.Fatalf("Restart: %v", err)
	}

	var events []string
	for drained := false; !drained; {
		select {
		case e := <-rec.Events:
			events = append(events, e)
		default:
			drained = true
		}
	}
	found := false
	for _, e := range events {
		if strings.Contains(e, string(workload.EventReasonRestartTriggered)) && strings.Contains(e, "OOMKilled") {
			found = true
		}
	}
	if !found {
		t.Errorf("expected a RestartTriggered event naming OOMKilled; got %v", events)
	}
}

// gangLossPods returns n placeholder pods. Only the count is read — the
// predicate deliberately ignores readiness, container state and node
// assignment.
func gangLossPods(n int) []*corev1.Pod {
	pods := make([]*corev1.Pod, 0, n)
	for i := 0; i < n; i++ {
		pods = append(pods, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("gang-pod-%d", i), Namespace: "prod",
		}})
	}
	return pods
}

func TestDetectRestartTrigger_GangMemberLossAfterPodCountRefresh(t *testing.T) {
	status := workload.InstanceStatus{
		Index:           0,
		Incarnation:     74,
		Phase:           workload.InstancePhaseCreating,
		PodCount:        2,
		RunningRevision: gangLossRevision,
		TargetRevision:  gangLossRevision,
		Operation: &workload.InstanceOperation{
			Type: workload.InstanceOperationCreate,
			Step: "CreatePods",
		},
	}
	plan := workload.ComponentPlan{
		Component:     workload.ComponentEngine,
		RestartPolicy: workload.RestartPolicyRecreateInstance,
	}
	inst := workload.InstancePlan{Index: 0, Incarnation: 74, Runners: []workload.RunnerPlan{
		{Name: "leader", Size: 1},
		{Name: "worker", Size: 1},
	}}

	input := gangLossInput(status)
	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, inst, gangLossPods(2)); needs {
		t.Fatalf("complete gang unexpectedly needs restart: %q", reason)
	}

	// Publication derives PodCount from the current Pod list. The CreatePods
	// operation remains the durable proof that materialization was committed.
	status.PodCount = 1
	input = gangLossInput(status)
	needs, reason := ops.DetectRestartTriggerWithPods(input, plan, inst, gangLossPods(1))
	if !needs {
		t.Fatal("member loss must survive the PodCount refresh from 2 to 1")
	}
	if !strings.Contains(reason, "gang member lost") {
		t.Fatalf("restart reason = %q, want gang member loss", reason)
	}
}

// Cells: instance/Failed/pod.deleted[source]/before
func TestDetectRestartTrigger_GangMemberLossBelowReady(t *testing.T) {
	// The reference shape: a Create-owned Instance at a frozen incarnation
	// whose RunningRevision already equals its target.
	createOwned := func(phase workload.InstancePhase, podCount int32) workload.InstanceStatus {
		return workload.InstanceStatus{
			Index:           0,
			Incarnation:     74,
			Phase:           phase,
			PodCount:        podCount,
			RunningRevision: gangLossRevision,
			TargetRevision:  gangLossRevision,
			Operation:       &workload.InstanceOperation{Type: workload.InstanceOperationCreate, Step: "CreatePods"},
		}
	}

	cases := []struct {
		name     string
		status   workload.InstanceStatus
		live     int
		expected int32
		policy   workload.RestartPolicy
		blocks   []workload.RetryBlock
		want     bool
	}{{
		// Both members present but never Ready — indistinguishable from a
		// gang that simply takes hours to load weights. Must not fire.
		name:   "materialized and complete is silent",
		status: createOwned(workload.InstancePhaseCreating, 2),
		live:   2, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: false,
	}, {
		name:   "materialized then partial fires",
		status: createOwned(workload.InstancePhaseCreating, 2),
		live:   1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: true,
	}, {
		// Failed proves the attempt ran even after publication refreshes the
		// current count and the completed operation has been cleared.
		name: "failed with no operation survives count refresh",
		status: workload.InstanceStatus{
			Index: 0, Incarnation: 74, Phase: workload.InstancePhaseFailed, PodCount: 1,
			RunningRevision: gangLossRevision, TargetRevision: gangLossRevision,
		},
		live: 1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: true,
	}, {
		name:   "committed birth with one survivor fires",
		status: createOwned(workload.InstancePhaseCreating, 0),
		live:   1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: true,
	}, {
		name:   "current published count does not erase commit",
		status: createOwned(workload.InstancePhaseCreating, 1),
		live:   1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: true,
	}, {
		name: "legacy incomplete status is not proven materialized",
		status: workload.InstanceStatus{
			Index: 0, Incarnation: 74, Phase: workload.InstancePhaseCreating, PodCount: 1,
			RunningRevision: gangLossRevision, TargetRevision: gangLossRevision,
		},
		live: 1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: false,
	}, {
		name: "legacy complete status uses count fallback",
		status: workload.InstanceStatus{
			Index: 0, Incarnation: 74, Phase: workload.InstancePhaseCreating, PodCount: 2,
			RunningRevision: gangLossRevision, TargetRevision: gangLossRevision,
		},
		live: 1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: true,
	}, {
		name: "unknown create step retains legacy complete-count proof",
		status: func() workload.InstanceStatus {
			status := createOwned(workload.InstancePhaseCreating, 2)
			status.Operation.Step = ""
			return status
		}(),
		live: 1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: true,
	}, {
		name: "unknown create step with incomplete count is not a commit marker",
		status: func() workload.InstanceStatus {
			status := createOwned(workload.InstancePhaseCreating, 1)
			status.Operation.Step = ""
			return status
		}(),
		live: 1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: false,
	}, {
		// Nothing survives to strand a replacement; Create's fresh-start
		// path owns this and honors the RetryBlock.
		name:   "total loss stays with create",
		status: createOwned(workload.InstancePhaseCreating, 2),
		live:   0, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: false,
	}, {
		name:   "single-pod instance is out of scope",
		status: createOwned(workload.InstancePhaseCreating, 1),
		live:   0, expected: 1, policy: workload.RestartPolicyRecreateInstance,
		want: false,
	}, {
		name: "update-owned churn is not loss",
		status: workload.InstanceStatus{
			Index: 0, Incarnation: 74, Phase: workload.InstancePhaseUpdating, PodCount: 2,
			RunningRevision: gangLossRevision,
			Operation:       &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: "Drain"},
		},
		live: 1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: false,
	}, {
		// A Restart attempt parked at Failed is spent, not in flight: only a
		// new Restart can rebuild the gang as a whole, so it re-arms.
		name: "spent restart attempt at failed re-arms",
		status: workload.InstanceStatus{
			Index: 0, Incarnation: 74, Phase: workload.InstancePhaseFailed, PodCount: 2,
			RunningRevision: gangLossRevision,
			Operation:       &workload.InstanceOperation{Type: workload.InstanceOperationRestart, Step: "Drain"},
		},
		live: 1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: true,
	}, {
		// A preserved Update operation keeps the update pass as owner even
		// at Failed (its abandon continuation consumes it).
		name: "failed with preserved update operation stays update-owned",
		status: workload.InstanceStatus{
			Index: 0, Incarnation: 74, Phase: workload.InstancePhaseFailed, PodCount: 2,
			RunningRevision: gangLossRevision,
			Operation:       &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: "Drain"},
		},
		live: 1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: false,
	}, {
		name: "migrate-owned is suppressed",
		status: workload.InstanceStatus{
			Index: 0, Incarnation: 74, Phase: workload.InstancePhaseMigrating, PodCount: 2,
			RunningRevision: gangLossRevision,
		},
		live: 1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: false,
	}, {
		name:   "deleting is teardown",
		status: createOwned(workload.InstancePhaseDeleting, 2),
		live:   1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		want: false,
	}, {
		name:   "other restart policies keep create's self-heal",
		status: createOwned(workload.InstancePhaseCreating, 2),
		live:   1, expected: 2, policy: workload.RestartPolicyNone,
		want: false,
	}, {
		// Rebuilding would re-materialize a revision the disposition held.
		name:   "held revision is not rebuilt",
		status: createOwned(workload.InstancePhaseCreating, 2),
		live:   1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		blocks: []workload.RetryBlock{{TargetRevision: gangLossRevision, State: workload.RetryBlockHeld}},
		want:   false,
	}, {
		name:   "backoff on an unrelated revision does not block",
		status: createOwned(workload.InstancePhaseCreating, 2),
		live:   1, expected: 2, policy: workload.RestartPolicyRecreateInstance,
		blocks: []workload.RetryBlock{{TargetRevision: "other-revision", State: workload.RetryBlockHeld}},
		want:   true,
	}}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := gangLossInput(tc.status, tc.blocks...)
			plan := workload.ComponentPlan{Component: workload.ComponentEngine, RestartPolicy: tc.policy}
			inst := workload.InstancePlan{Index: 0, Incarnation: tc.status.Incarnation}
			for i := int32(0); i < tc.expected; i++ {
				inst.Runners = append(inst.Runners, workload.RunnerPlan{Name: fmt.Sprintf("r%d", i), Size: 1})
			}

			needs, reason := ops.DetectRestartTriggerWithPods(input, plan, inst, gangLossPods(tc.live))
			if needs != tc.want {
				t.Fatalf("needsRestart = %v (reason %q), want %v", needs, reason, tc.want)
			}
			if needs && !strings.Contains(reason, "gang member lost") {
				t.Errorf("reason must name the loss; got %q", reason)
			}
		})
	}
}

// A slow gang must stay untouched no matter how long it has been forming:
// the predicate reads no clock, so time cannot make it fire.
func TestDetectRestartTrigger_SlowGangNeverRecycled(t *testing.T) {
	status := workload.InstanceStatus{
		Index: 0, Incarnation: 74, Phase: workload.InstancePhaseCreating, PodCount: 2,
		RunningRevision: gangLossRevision, TargetRevision: gangLossRevision,
		Operation: &workload.InstanceOperation{
			Type: workload.InstanceOperationCreate, Step: "CreatePods",
			StartedAt: metav1.NewTime(time.Now().Add(-72 * time.Hour)),
			Deadline:  metav1.NewTime(time.Now().Add(-48 * time.Hour)),
		},
	}
	input := gangLossInput(status)
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, RestartPolicy: workload.RestartPolicyRecreateInstance}
	inst := workload.InstancePlan{Index: 0, Incarnation: 74, Runners: []workload.RunnerPlan{
		{Name: "leader", Size: 1}, {Name: "worker", Size: 1},
	}}

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, inst, gangLossPods(2)); needs {
		t.Fatalf("a complete gang past its deadline must not restart; got reason %q", reason)
	}
}

// A Migrating Instance whose Operation has not been stamped yet must
// still be suppressed: Create consults the predicate directly, without
// the trigger's isMigrateOwnedStatus check in front of it.
func TestDetectRestartTrigger_MigratingPhaseWithoutOperation(t *testing.T) {
	status := workload.InstanceStatus{
		Index: 0, Incarnation: 74, Phase: workload.InstancePhaseMigrating, PodCount: 2,
		RunningRevision: gangLossRevision,
	}
	input := gangLossInput(status)
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, RestartPolicy: workload.RestartPolicyRecreateInstance}
	inst := workload.InstancePlan{Index: 0, Incarnation: 74, Runners: []workload.RunnerPlan{
		{Name: "leader", Size: 1}, {Name: "worker", Size: 1},
	}}

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, inst, gangLossPods(1)); needs {
		t.Fatalf("a migrating Instance must not be recreated; got reason %q", reason)
	}
}

// A pair row that escalated keeps its Migrate operation while it reads
// Failed. The record still owns its end, so neither the lost-member
// rebuild nor any other restart trigger opens a Restart on it.
func TestDetectRestartTrigger_FailedMigrateRowStaysClaimed(t *testing.T) {
	status := workload.InstanceStatus{
		Index: 0, Incarnation: 74, Phase: workload.InstancePhaseFailed, PodCount: 2,
		RunningRevision: gangLossRevision,
		Operation:       &workload.InstanceOperation{Type: workload.InstanceOperationMigrate, Step: "CreatePods"},
	}
	input := gangLossInput(status)
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, RestartPolicy: workload.RestartPolicyRecreateInstance}
	inst := workload.InstancePlan{Index: 0, Incarnation: 74, Runners: []workload.RunnerPlan{
		{Name: "leader", Size: 1}, {Name: "worker", Size: 1},
	}}

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, inst, gangLossPods(1)); needs {
		t.Fatalf("a Failed row claimed by a migration must not be recreated; got reason %q", reason)
	}
}

// runnerStatus builds the runner container status for post-Ready restart
// scenarios: startedAt is the current run's start; terminated, when
// non-nil, is the previous run's termination record.
func runnerStatus(name string, startedAt time.Time, terminated *corev1.ContainerStateTerminated) corev1.ContainerStatus {
	cs := corev1.ContainerStatus{
		Name:         name,
		RestartCount: 0,
		State: corev1.ContainerState{
			Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(startedAt)},
		},
	}
	if terminated != nil {
		cs.RestartCount = 1
		cs.LastTerminationState = corev1.ContainerState{Terminated: terminated}
	}
	return cs
}

// TestDetectRestartTrigger_RunnerRestartAfterReady is the regression lock
// for the in-place kubelet restart gap: a Ready multi-pod Instance whose
// runner container was restarted inside the same Pod UID (Pod present,
// phase Running) must trigger RecreateInstanceOnPodRestart even though no
// pod is missing or Failed.
func TestDetectRestartTrigger_RunnerRestartAfterReady(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	readySince := metav1.NewTime(time.Now().Add(-time.Hour))
	ir.Status.InstanceStatuses[0].ReadySince = &readySince

	pod := podForInstance(isvc, 0, true, true)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		runnerStatus(constants.MainContainerName, readySince.Add(10*time.Minute), &corev1.ContainerStateTerminated{
			Reason:     "OOMKilled",
			ExitCode:   137,
			FinishedAt: metav1.NewTime(readySince.Add(9 * time.Minute)),
		}),
	}

	c := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod})
	if !needs {
		t.Fatalf("expected restart trigger for a post-Ready in-place runner restart")
	}
	if !strings.Contains(reason, "OOMKilled") || !strings.Contains(reason, "137") {
		t.Errorf("reason must carry the termination cause; got %q", reason)
	}
}

// Boot-time restarts are forgiven: all restart evidence predates ReadySince
// (probe kills while loading weights), so the Ready Instance must not be
// recycled.
func TestDetectRestartTrigger_BootRestartsForgiven(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	readySince := metav1.NewTime(time.Now().Add(-time.Hour))
	ir.Status.InstanceStatuses[0].ReadySince = &readySince

	pod := podForInstance(isvc, 0, true, true)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		runnerStatus(constants.MainContainerName, readySince.Add(-5*time.Minute), &corev1.ContainerStateTerminated{
			Reason:     "Error",
			ExitCode:   1,
			FinishedAt: metav1.NewTime(readySince.Add(-6 * time.Minute)),
		}),
	}

	c := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("boot-time restarts must not trigger a recycle; got reason %q", reason)
	}
}

// Sidecar restarts never break the Instance's process group; only the
// runner container counts.
func TestDetectRestartTrigger_SidecarRestartIgnored(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	readySince := metav1.NewTime(time.Now().Add(-time.Hour))
	ir.Status.InstanceStatuses[0].ReadySince = &readySince

	pod := podForInstance(isvc, 0, true, true)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		runnerStatus(constants.MainContainerName, readySince.Add(-5*time.Minute), nil),
		runnerStatus(constants.ServingSidecarContainerName, readySince.Add(20*time.Minute), &corev1.ContainerStateTerminated{
			Reason:     "Error",
			ExitCode:   1,
			FinishedAt: metav1.NewTime(readySince.Add(19 * time.Minute)),
		}),
	}

	c := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("sidecar restart must not trigger a recycle; got reason %q", reason)
	}
}

// A pod created after the row entered Ready is a new pod, not the pod the
// row promoted, so the first run of its container is no restart. A gang
// freed from a dead node and rebuilt while the row still carries the
// ReadySince of the set it lost is read by that rule, in both shapes, and
// is not rebuilt a second time for its own first start; a runner restarted
// after Ready inside a pod that predates it still triggers.
//
// Cells: instance/Ready/pod.nodeLost[NodeNotReady]/before, instance/Restart/Drain/pod.nodeLost[NodeNotReady]/before
func TestDetectRestartTrigger_PodCreatedAfterReadyIsNotARestart(t *testing.T) {
	readySince := metav1.NewTime(time.Now().Add(-time.Hour))
	rebuiltAt := readySince.Add(10 * time.Minute)
	shapes := []struct {
		name string
		gang bool
	}{{"single pod", false}, {"gang", true}}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			resetExpectations(t)
			incarnation := int64(1)
			if shape.gang {
				incarnation = 2
			}
			isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", incarnation)
			ir.Status.InstanceStatuses[0].ReadySince = &readySince
			c := newFakeClient(t, isvc, ir)
			input := buildTestInput(isvc, c, workload.ComponentEngine)
			var plan workload.ComponentPlan
			var pods []*corev1.Pod
			if shape.gang {
				plan = buildPlanGangEngine(workload.RestartPolicyRecreateInstance)
				pods = []*corev1.Pod{
					gangPod(isvc, 0, "leader", 0, incarnation, true, true),
					gangPod(isvc, 0, "worker", 0, incarnation, true, true),
				}
			} else {
				plan = buildPlanSinglePodEngineForRestart(c, isvc)
				pods = []*corev1.Pod{podForInstance(isvc, 0, true, true)}
			}
			for _, pod := range pods {
				pod.CreationTimestamp = metav1.NewTime(rebuiltAt)
				pod.Status.Phase = corev1.PodRunning
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{
					runnerStatus(constants.MainContainerName, rebuiltAt.Add(30*time.Second), nil),
				}
			}
			if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], pods); needs {
				t.Fatalf("a pod created after the row entered Ready is a new pod, not a restart; got reason %q", reason)
			}

			// The same set created before Ready, its runner restarted after
			// Ready: the repair the policy promises.
			for _, pod := range pods {
				pod.CreationTimestamp = metav1.NewTime(readySince.Add(-10 * time.Minute))
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{
					runnerStatus(constants.MainContainerName, readySince.Add(10*time.Minute), &corev1.ContainerStateTerminated{
						Reason: "Error", ExitCode: 1, FinishedAt: metav1.NewTime(readySince.Add(9 * time.Minute)),
					}),
				}
			}
			if needs, _ := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], pods); !needs {
				t.Fatalf("a runner restarted after Ready inside a pod that predates it must still trigger")
			}
		})
	}
}

// Instances promoted before ReadySince existed have no anchor; the trigger
// must stay silent rather than guess.
func TestDetectRestartTrigger_NilReadySinceStaysSilent(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)

	pod := podForInstance(isvc, 0, true, true)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		runnerStatus(constants.MainContainerName, time.Now(), &corev1.ContainerStateTerminated{
			Reason:     "Error",
			ExitCode:   1,
			FinishedAt: metav1.NewTime(time.Now().Add(-time.Minute)),
		}),
	}

	c := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("nil ReadySince must not trigger; got reason %q", reason)
	}
}

// TestRestart_PromotionWaitsForPodReadyAndWindow: the repair writes the
// serving gate on the rebuilt pod, then holds the Ready write at the shared
// promote bar, first until kubelet folds that gate into PodReady, then until
// the pod has held Ready for the Component's minReadySeconds window. The
// wait is reported as the window's remainder so the pass requeues on it.
//
// Cells: instance/Restart/Drain/pod.containersReady[source]/before, instance/Restart/Drain/pod.ready[source]/before, instance/Restart/Drain/timer.minReady/before
func TestRestart_PromotionWaitsForPodReadyAndWindow(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 2)
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 2,
		Phase:       v1beta1.OMENativeInstanceRestarting,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationRestart, Step: "Drain", StartedAt: metav1.Now(),
		},
	}
	// The old set is gone and the rebuilt pod is up, but still held out of
	// rotation by the lifecycle gate.
	pod := podAtIncarnation(isvc, 0, 2, true /* ready */, false /* serving */)
	c := newFakeClient(t, isvc, ir, pod)

	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clk := clocktesting.NewFakeClock(start)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	plan.MinReadySeconds = 20

	restart := func() (bool, *workload.PromoteWindow) {
		t.Helper()
		input := buildTestInput(isvc, c, workload.ComponentEngine)
		input.Clock = clk
		window := &workload.PromoteWindow{}
		input.PromoteWindow = window
		done, err := ops.Restart(context.Background(), workload.Deps{Client: c, Clock: clk}, input, plan, plan.Instances[0], fixtureRevision(t, isvc), "pod Failed")
		if err != nil {
			t.Fatalf("Restart: %v", err)
		}
		return done, window
	}

	done, _ := restart()
	if done {
		t.Fatal("promoted on ContainersReady: the pod is not PodReady yet")
	}
	live := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), live); err != nil {
		t.Fatalf("get rebuilt pod: %v", err)
	}
	if !podreadiness.IsServing(live) {
		t.Fatal("the repair must write the serving gate before waiting on PodReady")
	}
	if s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0); s == nil || s.Phase != v1beta1.OMENativeInstanceRestarting {
		t.Fatalf("row left Restart before the promote bar: %+v", s)
	}

	// Kubelet folds the gate into PodReady 5s into the 20s window.
	makeNewPodReady(t, c, isvc.Namespace, pod.Name, 2)
	live = &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), live); err != nil {
		t.Fatalf("get PodReady pod: %v", err)
	}
	for i := range live.Status.Conditions {
		if live.Status.Conditions[i].Type == corev1.PodReady {
			live.Status.Conditions[i].LastTransitionTime = metav1.NewTime(start.Add(-5 * time.Second))
		}
	}
	if err := c.Status().Update(context.Background(), live); err != nil {
		t.Fatalf("age the Ready transition: %v", err)
	}

	done, window := restart()
	if done {
		t.Fatal("promoted inside the minReadySeconds window")
	}
	if got, want := window.Pending(), 15*time.Second; got != want {
		t.Fatalf("reported window remainder: got %s, want %s", got, want)
	}

	clk.SetTime(start.Add(15 * time.Second))
	done, window = restart()
	if !done {
		t.Fatal("expected the promote once the pod was PodReady past its window")
	}
	if got := window.Pending(); got != 0 {
		t.Fatalf("promoted pass still reported a wait: %s", got)
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceReady || s.Operation != nil {
		t.Fatalf("promote: got %+v, want Phase=Ready with no operation", s)
	}
}

// A repair whose attempt the deadline ended keeps its two exits: the
// rebuilt set coming up resumes the promote at the incarnation the pods
// carry, with no new attempt and no operator action.
//
// Cells: instance/Restart/Drain/pod.containersReady[source]/after@T-restart-deadline, instance/Failed/pod.containersReady[source]/before
func TestRestart_DeadlineFailedRowResumesItsPromote(t *testing.T) {
	resetExpectations(t)
	now := time.Now()
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 2)
	ir.Status.InstanceStatuses[0] = spentRepairRow(now, 0)
	// The rebuild came up after the deadline had already ended the attempt.
	pod := promotableRebuiltPod(isvc, 2, now)
	c := newFakeClient(t, isvc, ir, pod)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.Clock = clocktesting.NewFakeClock(now)

	needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod})
	if !needs || reason != "" {
		t.Fatalf("restart trigger: got (%v, %q) want a resume with no new reason", needs, reason)
	}
	done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], fixtureRevision(t, isvc), reason)
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if !done {
		t.Fatalf("Restart: done=false, want the promote to land on a set that is already PodReady")
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceReady || s.Operation != nil {
		t.Fatalf("row = %+v, want Ready with the spent operation cleared", s)
	}
	if s.Incarnation != 2 {
		t.Errorf("incarnation = %d, want 2: a set that came up is promoted, not rebuilt", s.Incarnation)
	}
}

// spentRepairRow is a Restart parked at Failed an hour ago, with retries
// re-arms already spent and the failure that parked it recorded: a crash
// loop, a cause outside the set the kubelet retries in place, so the
// ladder owes it a re-arm.
func spentRepairRow(now time.Time, retries int32) v1beta1.OMENativeInstanceStatus {
	return spentRepairRowOn(now, retries, "CrashLoopBackOff")
}

// spentRepairRowOn is spentRepairRow with the recorded failure's reason
// chosen by the test.
func spentRepairRowOn(now time.Time, retries int32, reason string) v1beta1.OMENativeInstanceStatus {
	return v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 2,
		Phase:       v1beta1.OMENativeInstanceFailed,
		Operation: &v1beta1.InstanceOperation{
			ID: "restart-0-1", Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "pod lost",
			StartedAt:  metav1.NewTime(now.Add(-2 * time.Hour)),
			Deadline:   metav1.NewTime(now.Add(-time.Hour)),
			RetryCount: retries,
		},
		LastFailure: &v1beta1.InstanceTermination{
			PodName: "llama-70b-engine-0-default-0", Reason: reason,
			Time: metav1.NewTime(now.Add(-time.Hour)),
		},
	}
}

// promotableRebuiltPod is a rebuilt pod at incarnation that cleared the
// promote bar: ContainersReady, serving, and PodReady folded by kubelet.
func promotableRebuiltPod(isvc *v1beta1.InferenceService, incarnation int64, now time.Time) *corev1.Pod {
	pod := podAtIncarnation(isvc, 0, incarnation, true /* ready */, true /* serving */)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(now.Add(-time.Minute)),
	})
	return pod
}

// wedgedRebuiltPod is a rebuilt pod at incarnation parked in a terminal
// waiting reason since created.
func wedgedRebuiltPod(isvc *v1beta1.InferenceService, incarnation int64, reason string, created time.Time) *corev1.Pod {
	pod := podAtIncarnation(isvc, 0, incarnation, false, false)
	pod.CreationTimestamp = metav1.NewTime(created)
	pod.Status.Phase = corev1.PodPending
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  "main",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}},
	}}
	return pod
}

// evictedRebuiltPod is a rebuilt pod at incarnation the kubelet evicted
// after it parked: phase Failed with the eviction on the pod-level
// reason, its container terminated, readiness withdrawn. It holds the
// row's stable name and will never run again.
func evictedRebuiltPod(isvc *v1beta1.InferenceService, incarnation int64, now time.Time) *corev1.Pod {
	pod := podAtIncarnation(isvc, 0, incarnation, false, false)
	pod.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
	pod.Status.Phase = corev1.PodFailed
	pod.Status.Reason = "Evicted"
	pod.Status.Message = "The node was low on resource: memory."
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "main",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 137, Reason: "Error", FinishedAt: metav1.NewTime(now.Add(-time.Minute)),
		}},
	}}
	return pod
}

// retryLadder is a lifecycle.updateRetry ladder for the trigger tests.
func retryLadder(maxAttempts int32, initial time.Duration) *workload.RetryPolicy {
	return &workload.RetryPolicy{MaxAttempts: maxAttempts, InitialDelay: initial, MaxDelay: 10 * time.Minute, Multiplier: 2}
}

// spentRepairFixture is a parked repair whose rebuilt pod is still
// wedged in a crash loop, with the ladder and the failure age the test
// names.
//
// now must be whole seconds: status timestamps round-trip at second
// precision, and the ladder is measured from the stored failure time.
func spentRepairFixture(t *testing.T, now time.Time, retries int32, failedAgo time.Duration, ladder *workload.RetryPolicy) (workload.ReconcileInput, workload.ComponentPlan, *corev1.Pod, client.Client, *v1beta1.InferenceService) {
	t.Helper()
	return spentRepairFixtureOn(t, now, retries, failedAgo, ladder, "CrashLoopBackOff")
}

// spentRepairFixtureOn is spentRepairFixture with the wedge's reason,
// recorded on the row and shown by the pod, chosen by the test.
func spentRepairFixtureOn(t *testing.T, now time.Time, retries int32, failedAgo time.Duration, ladder *workload.RetryPolicy, reason string) (workload.ReconcileInput, workload.ComponentPlan, *corev1.Pod, client.Client, *v1beta1.InferenceService) {
	t.Helper()
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 2)
	row := spentRepairRowOn(now, retries, reason)
	row.LastFailure.Time = metav1.NewTime(now.Add(-failedAgo))
	ir.Status.InstanceStatuses[0] = row
	pod := wedgedRebuiltPod(isvc, 2, reason, now.Add(-failedAgo-time.Minute))
	c := newFakeClient(t, isvc, ir, pod)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.Clock = clocktesting.NewFakeClock(now)
	input.UpdateRetryPolicy = ladder
	input.PassWake = &workload.PassWake{}
	return input, plan, pod, c, isvc
}

// A parked repair whose set stays wedged re-arms once the ladder's delay
// has elapsed since the recorded failure: a whole rebuild at the next
// incarnation whose operation counts the re-arm, and the wedged pod
// deleted for it. Once the re-arm has landed the row is an open repair,
// which the trigger drives without counting a second one.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before, instance/Failed/Repair/timer.repairRetry/after@T-failedrepair-rearm
func TestDetectRestartTrigger_SpentRepairReArmsWhenTheLadderIsDue(t *testing.T) {
	now := time.Now()
	input, plan, pod, c, isvc := spentRepairFixture(t, now, 0, 2*time.Minute, retryLadder(3, time.Minute))

	needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod})
	if !needs {
		t.Fatalf("restart trigger: got false, want the re-arm now that the ladder is due")
	}
	if !strings.Contains(reason, "repair re-armed (attempt 1)") || !strings.Contains(reason, "CrashLoopBackOff") {
		t.Errorf("reason = %q, want the attempt number and the failure that parked the last one", reason)
	}
	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], fixtureRevision(t, isvc), reason); err != nil {
		t.Fatalf("Restart: %v", err)
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceRestarting || s.Incarnation != 3 {
		t.Fatalf("row = %+v, want Restarting at incarnation 3", s)
	}
	if s.Operation == nil || s.Operation.Type != v1beta1.InstanceOperationRestart || s.Operation.RetryCount != 1 || s.Operation.Reason != reason {
		t.Errorf("operation = %+v, want a fresh Restart counting one re-arm under the trigger's reason", s.Operation)
	}
	stored := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), stored); err == nil {
		t.Errorf("the wedged pod must be deleted by the re-armed drain")
	}

	input = buildTestInput(isvc, c, workload.ComponentEngine)
	input.UpdateRetryPolicy = retryLadder(3, time.Minute)
	needs, reason = ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], nil)
	if !needs || reason != "" {
		t.Errorf("open repair: got (%v, %q) want it driven on with no second re-arm", needs, reason)
	}
}

// Before the ladder's delay has elapsed the repair stays parked, and the
// pass is told when to come back: nothing in the cluster will wake it.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestDetectRestartTrigger_SpentRepairWaitsForTheLadder(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	input, plan, pod, _, _ := spentRepairFixture(t, now, 0, 20*time.Second, retryLadder(3, time.Minute))

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("restart trigger: got true (%q) want false 20s into a 1m delay", reason)
	}
	if got := input.PassWake.Pending(); got != 40*time.Second {
		t.Errorf("wake-up = %v, want the 40s left on the ladder", got)
	}
}

// The second re-arm waits out the ladder's second rung, not its first.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestDetectRestartTrigger_SpentRepairLadderGrows(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	input, plan, pod, _, _ := spentRepairFixture(t, now, 1, 90*time.Second, retryLadder(3, time.Minute))

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("restart trigger: got true (%q) want false 90s into the 2m second rung", reason)
	}
	if got := input.PassWake.Pending(); got != 30*time.Second {
		t.Errorf("wake-up = %v, want the 30s left on the second rung", got)
	}
}

// No ladder configured is the fail-safe: the parked repair is left as it
// is, with no wake-up, and a Restart pass that reaches the row writes
// nothing.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestDetectRestartTrigger_SpentRepairWithoutALadderStaysParked(t *testing.T) {
	now := time.Now()
	input, plan, pod, c, isvc := spentRepairFixture(t, now, 0, time.Hour, nil)

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("restart trigger: got true (%q) want false with no ladder configured", reason)
	}
	if got := input.PassWake.Pending(); got != 0 {
		t.Errorf("wake-up = %v, want none: nothing is coming due", got)
	}
	done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "")
	if err != nil || done {
		t.Fatalf("Restart on a parked row: done=%v err=%v, want (false, nil)", done, err)
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Incarnation != 2 || s.Operation == nil || s.Operation.ID != "restart-0-1" {
		t.Fatalf("row = %+v, want the parked repair untouched", s)
	}
}

// A ladder spent to its last rung re-arms nothing more.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestDetectRestartTrigger_SpentRepairStopsAtMaxAttempts(t *testing.T) {
	now := time.Now()
	input, plan, pod, _, _ := spentRepairFixture(t, now, 3, time.Hour, retryLadder(3, time.Minute))

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("restart trigger: got true (%q) want false with every re-arm spent", reason)
	}
	if got := input.PassWake.Pending(); got != 0 {
		t.Errorf("wake-up = %v, want none: the ladder is spent", got)
	}
}

// A Held block against the revision the repair rebuilds denies the
// re-arm, exactly as it denies every other rebuild of that revision.
//
// Cells: instance/Failed/gate.deny[Held]/before
func TestDetectRestartTrigger_SpentRepairHeldRevisionDeniesTheReArm(t *testing.T) {
	now := time.Now()
	input, plan, pod, _, _ := spentRepairFixture(t, now, 0, time.Hour, retryLadder(3, time.Minute))
	input.ObservedState.InstanceStatuses[0].RunningRevision = "llama-70b-engine-abc12345"
	input.ObservedState.RetryBlocks = []workload.RetryBlock{{TargetRevision: "llama-70b-engine-abc12345", State: workload.RetryBlockHeld}}

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("restart trigger: got true (%q) want false under a Held block", reason)
	}
}

// A set still carrying the incarnation the attempt meant to drain is not
// a set that came up: it is rebuilt on the ladder like a wedged one.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestDetectRestartTrigger_SpentRepairOldIncarnationSetReArms(t *testing.T) {
	now := time.Now()
	input, plan, wedged, c, isvc := spentRepairFixture(t, now, 0, time.Hour, retryLadder(3, time.Minute))
	// The row's stable name is held by the incarnation the attempt never
	// drained, healthy and serving, instead of by a rebuilt pod.
	if err := c.Delete(context.Background(), wedged); err != nil {
		t.Fatalf("delete rebuilt pod: %v", err)
	}
	old := promotableRebuiltPod(isvc, 1, now)
	if err := c.Create(context.Background(), old); err != nil {
		t.Fatalf("create old pod: %v", err)
	}

	needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{old})
	if !needs || !strings.Contains(reason, "repair re-armed") {
		t.Fatalf("restart trigger: got (%v, %q) want a re-arm, not a resume", needs, reason)
	}
}

// spentRepairCloseCases are the parks a close is owed to once no live
// pod is left: whatever cause parked the repair, whether or not a ladder
// is configured, and however many re-arms the ladder has spent.
var spentRepairCloseCases = []struct {
	name    string
	reason  string
	retries int32
	ladder  *workload.RetryPolicy
}{
	{"crash loop/ladder configured", "CrashLoopBackOff", 0, retryLadder(3, time.Minute)},
	{"crash loop/no ladder", "CrashLoopBackOff", 0, nil},
	{"crash loop/ladder spent", "CrashLoopBackOff", 3, retryLadder(3, time.Minute)},
	{"kubelet-retried cause/ladder configured", "ImagePullBackOff", 0, retryLadder(3, time.Minute)},
	{"kubelet-retried cause/no ladder", "CreateContainerConfigError", 0, nil},
}

// assertSpentRepairClosed drives the close of a spent repair whose set
// is gone: the trigger fires with the close and wakes nothing, the
// Restart pass clears the spent operation and asks for the pass after,
// the row keeps its phase, incarnation and failure record, and the
// restart pass has nothing further to decide on the fresh start.
func assertSpentRepairClosed(t *testing.T, input workload.ReconcileInput, plan workload.ComponentPlan, c client.Client, isvc *v1beta1.InferenceService, pods []*corev1.Pod, failureReason string, ladder *workload.RetryPolicy) {
	t.Helper()
	needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], pods)
	if !needs || !strings.Contains(reason, "closed") {
		t.Fatalf("restart trigger: got (%v, %q) want the close of a repair with no live pod left", needs, reason)
	}
	if got := input.PassWake.Pending(); got != 0 {
		t.Errorf("wake-up = %v, want none: the close is owed now", got)
	}
	done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, reason)
	if err != nil || done {
		t.Fatalf("Restart on the parked row: done=%v err=%v, want (false, nil): the Create pass rebuilds the row on the pass after", done, err)
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil || s.Incarnation != 2 {
		t.Fatalf("row = %+v, want Failed with the spent operation cleared and the incarnation kept", s)
	}
	if s.LastFailure == nil || s.LastFailure.Reason != failureReason {
		t.Errorf("lastFailure = %+v, want the reason %s kept on the row", s.LastFailure, failureReason)
	}
	after := buildTestInput(isvc, c, workload.ComponentEngine)
	after.UpdateRetryPolicy = ladder
	after.PassWake = &workload.PassWake{}
	if needs, reason := ops.DetectRestartTriggerWithPods(after, plan, plan.Instances[0], pods); needs {
		t.Fatalf("restart trigger after the close: got true (%q) want false: the fresh start is the Create pass's", reason)
	}
}

// A parked repair with no pod left has nothing to resume or re-arm, so
// the trigger closes it: the spent operation is cleared and the row is
// the fresh start the Create pass rebuilds, whatever parked the repair
// and whether or not a ladder is configured.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before, instance/Failed/pod.deleted[source]/before
func TestDetectRestartTrigger_SpentRepairWithNoPodsCloses(t *testing.T) {
	for _, tc := range spentRepairCloseCases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			input, plan, wedged, c, isvc := spentRepairFixtureOn(t, now, tc.retries, time.Hour, tc.ladder, tc.reason)
			if err := c.Delete(context.Background(), wedged); err != nil {
				t.Fatalf("delete the parked pod: %v", err)
			}
			assertSpentRepairClosed(t, input, plan, c, isvc, nil, tc.reason, tc.ladder)
		})
	}
}

// A parked repair whose only pod is in a terminal phase — evicted after
// the park — has no live pod to resume or re-arm either: the trigger
// closes it, and the dead occupant is left where it is for the Create
// pass's recycle, which frees the name before the rebuild.
//
// Cells: instance/Failed/pod.phaseTerminal[Failed]/before
func TestDetectRestartTrigger_SpentRepairWithOnlyATerminalPodCloses(t *testing.T) {
	for _, tc := range spentRepairCloseCases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			input, plan, wedged, c, isvc := spentRepairFixtureOn(t, now, tc.retries, time.Hour, tc.ladder, tc.reason)
			if err := c.Delete(context.Background(), wedged); err != nil {
				t.Fatalf("delete the parked pod: %v", err)
			}
			evicted := evictedRebuiltPod(isvc, 2, now)
			if err := c.Create(context.Background(), evicted); err != nil {
				t.Fatalf("create the evicted pod: %v", err)
			}
			assertSpentRepairClosed(t, input, plan, c, isvc, []*corev1.Pod{evicted}, tc.reason, tc.ladder)
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(evicted), &corev1.Pod{}); err != nil {
				t.Errorf("the evicted pod must stay for the Create pass's recycle: %v", err)
			}
		})
	}
}

// A parked repair whose pod is still live keeps its exits exactly: a set
// that came up resumes, a wedged set re-arms on the ladder, and a pod
// still terminating holds its name until it is gone, so neither the
// close nor a re-arm is decided on it.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before, instance/Failed/pod.containersReady[source]/before
func TestDetectRestartTrigger_SpentRepairWithALivePodIsNotClosed(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	t.Run("a set that came up resumes", func(t *testing.T) {
		input, plan, wedged, c, isvc := spentRepairFixture(t, now, 0, time.Hour, retryLadder(3, time.Minute))
		if err := c.Delete(context.Background(), wedged); err != nil {
			t.Fatalf("delete the parked pod: %v", err)
		}
		up := promotableRebuiltPod(isvc, 2, now)
		if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{up}); !needs || reason != "" {
			t.Fatalf("restart trigger: got (%v, %q) want the resume, which carries no reason", needs, reason)
		}
	})
	t.Run("a wedged set re-arms on the ladder", func(t *testing.T) {
		input, plan, pod, _, _ := spentRepairFixture(t, now, 0, 2*time.Minute, retryLadder(3, time.Minute))
		if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); !needs || !strings.Contains(reason, "repair re-armed") {
			t.Fatalf("restart trigger: got (%v, %q) want the ladder's re-arm", needs, reason)
		}
	})
	t.Run("a terminating pod holds its name", func(t *testing.T) {
		input, plan, pod, _, _ := spentRepairFixture(t, now, 0, time.Hour, retryLadder(3, time.Minute))
		terminating := pod.DeepCopy()
		terminating.DeletionTimestamp = &metav1.Time{Time: now}
		terminating.Finalizers = []string{"example.com/termination"}
		if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{terminating}); needs {
			t.Fatalf("restart trigger: got true (%q) want false while the pod still terminates", reason)
		}
		if got := input.PassWake.Pending(); got != 0 {
			t.Errorf("wake-up = %v, want none: the pod leaving is the next event", got)
		}
	})
}

// kubeletRetriedReasons are the waiting reasons the kubelet retries in
// place and a fresh pod set cannot clear: the workload-caused set. A
// repair parked on one waits for the configuration or image instead of
// re-arming on the ladder.
var kubeletRetriedReasons = []string{"CreateContainerConfigError", "ErrImagePull", "ImagePullBackOff", "InvalidImageName"}

// A repair parked on a cause the kubelet retries in place owes no re-arm:
// past the ladder's first delay and past its whole span alike, the row
// stays Failed with its reason, no wake-up is deposited, no Restarting
// stamp lands and the wedged pod is left where the kubelet retries it.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestDetectRestartTrigger_SpentRepairOnAKubeletRetriedCauseOwesNoReArm(t *testing.T) {
	for _, reason := range kubeletRetriedReasons {
		for _, failedAgo := range []time.Duration{2 * time.Minute, time.Hour} {
			t.Run(fmt.Sprintf("%s/%s", reason, failedAgo), func(t *testing.T) {
				now := time.Now()
				input, plan, pod, c, isvc := spentRepairFixtureOn(t, now, 0, failedAgo, retryLadder(3, time.Minute), reason)

				if needs, got := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
					t.Fatalf("restart trigger: got true (%q) want false: the kubelet retries %s in place", got, reason)
				}
				if got := input.PassWake.Pending(); got != 0 {
					t.Errorf("wake-up = %v, want none: no re-arm is coming due", got)
				}
				done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "")
				if err != nil || done {
					t.Fatalf("Restart on the parked row: done=%v err=%v, want (false, nil)", done, err)
				}
				s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
				if s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Incarnation != 2 ||
					s.Operation == nil || s.Operation.ID != "restart-0-1" || s.Operation.RetryCount != 0 {
					t.Fatalf("row = %+v, want the parked repair untouched", s)
				}
				if s.LastFailure == nil || s.LastFailure.Reason != reason {
					t.Errorf("lastFailure = %+v, want the reason %s kept on the row", s.LastFailure, reason)
				}
				if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), &corev1.Pod{}); err != nil {
					t.Errorf("the wedged pod must stay for the kubelet to retry: %v", err)
				}
			})
		}
	}
}

// RepairRetryAt owes a re-arm to every parked cause but the ones the
// kubelet retries in place, and to a park that recorded no failure at
// all, which is measured from the operation's own timestamps.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestRepairRetryAt_OwesNoReArmToAKubeletRetriedCause(t *testing.T) {
	now := time.Now()
	input := workload.ReconcileInput{UpdateRetryPolicy: retryLadder(3, time.Minute), Clock: clocktesting.NewFakeClock(now)}
	parked := func(reason string) *workload.InstanceStatus {
		return &workload.InstanceStatus{
			Index: 0, Incarnation: 2, Phase: workload.InstancePhaseFailed,
			Operation: &workload.InstanceOperation{
				ID: "restart-0-1", Type: workload.InstanceOperationRestart, Step: "Drain",
				StartedAt: metav1.NewTime(now.Add(-2 * time.Hour)), LastProgressAt: metav1.NewTime(now.Add(-90 * time.Minute)),
			},
			LastFailure: &workload.InstanceTermination{PodName: "llama-70b-engine-0-default-0", Reason: reason, Time: metav1.NewTime(now.Add(-time.Hour))},
		}
	}
	for _, reason := range kubeletRetriedReasons {
		if at, owed := ops.RepairRetryAt(input, parked(reason)); owed {
			t.Errorf("%s: owed a re-arm at %v, want none: the kubelet retries it in place", reason, at)
		}
	}
	for _, reason := range []string{"CrashLoopBackOff", "RunContainerError", "CreateContainerError", "DeadlineExceeded", ""} {
		row := parked(reason)
		at, owed := ops.RepairRetryAt(input, row)
		if !owed {
			t.Errorf("%q: owed no re-arm, want one on the ladder", reason)
			continue
		}
		if want := row.LastFailure.Time.Add(time.Minute); !at.Equal(want) {
			t.Errorf("%q: re-arm at %v, want %v, the ladder's first delay from the recorded failure", reason, at, want)
		}
	}
	row := parked("CrashLoopBackOff")
	row.LastFailure = nil
	if at, owed := ops.RepairRetryAt(input, row); !owed || !at.Equal(row.Operation.LastProgressAt.Add(time.Minute)) {
		t.Errorf("no failure recorded: (%v, %v), want a re-arm measured from the operation's last progress", at, owed)
	}
}

// A ladder spent on a cause the kubelet retries in place is not what
// holds the row: the park waits for the configuration or image and
// resumes on its own, so it is not read as exhausted.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestRepairRetriesExhausted_SkipsAKubeletRetriedCause(t *testing.T) {
	now := time.Now()
	input := workload.ReconcileInput{UpdateRetryPolicy: retryLadder(3, time.Minute)}
	spent := func(reason string) *workload.InstanceStatus {
		return &workload.InstanceStatus{
			Phase:       workload.InstancePhaseFailed,
			Operation:   &workload.InstanceOperation{ID: "restart-0-4", Type: workload.InstanceOperationRestart, RetryCount: 3},
			LastFailure: &workload.InstanceTermination{Reason: reason, Time: metav1.NewTime(now.Add(-time.Hour))},
		}
	}
	for _, reason := range kubeletRetriedReasons {
		if ops.RepairRetriesExhausted(input, spent(reason)) {
			t.Errorf("%s: read as exhausted, want a park that waits for the fix", reason)
		}
	}
	if !ops.RepairRetriesExhausted(input, spent("CrashLoopBackOff")) {
		t.Errorf("CrashLoopBackOff: a spent ladder must still read as exhausted")
	}
}

// A re-arm already in flight is driven on whatever the recorded failure
// says: the exclusion reads a parked row only, and the open repair runs
// to its own park.
//
// Cells: instance/Failed/Repair/timer.repairRetry/after@T-failedrepair-rearm
func TestDetectRestartTrigger_OpenRepairOnAKubeletRetriedCauseIsDrivenOn(t *testing.T) {
	now := time.Now()
	input, plan, _, _, _ := spentRepairFixtureOn(t, now, 1, time.Minute, retryLadder(3, time.Minute), "CreateContainerConfigError")
	input.ObservedState.InstanceStatuses[0].Phase = workload.InstancePhaseRestarting

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], nil); !needs || reason != "" {
		t.Fatalf("open repair: got (%v, %q) want it driven on with no second re-arm", needs, reason)
	}
}

// The recovery from such a park is the kubelet's: once the pod it left
// in place comes up, the repair resumes its promote at the incarnation
// the pod carries, with no re-arm in between and whether or not a ladder
// is configured.
//
// Cells: instance/Failed/pod.containersReady[source]/before
func TestRestart_KubeletRetriedCauseClearedResumesThePromote(t *testing.T) {
	for _, ladder := range []*workload.RetryPolicy{retryLadder(3, time.Minute), nil} {
		resetExpectations(t)
		now := time.Now()
		isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 2)
		ir.Status.InstanceStatuses[0] = spentRepairRowOn(now, 0, "ImagePullBackOff")
		pod := promotableRebuiltPod(isvc, 2, now)
		c := newFakeClient(t, isvc, ir, pod)
		plan := buildPlanSinglePodEngineForRestart(c, isvc)
		input := buildTestInput(isvc, c, workload.ComponentEngine)
		input.Clock = clocktesting.NewFakeClock(now)
		input.UpdateRetryPolicy = ladder
		input.PassWake = &workload.PassWake{}

		needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod})
		if !needs || reason != "" {
			t.Fatalf("restart trigger: got (%v, %q) want a resume with no new reason", needs, reason)
		}
		done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], fixtureRevision(t, isvc), reason)
		if err != nil || !done {
			t.Fatalf("Restart: done=%v err=%v, want the promote to land", done, err)
		}
		s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
		if s == nil || s.Phase != v1beta1.OMENativeInstanceReady || s.Operation != nil || s.Incarnation != 2 {
			t.Fatalf("row = %+v, want Ready at incarnation 2 with the spent operation cleared", s)
		}
	}
}

// TestRestart_OperatorConfigChangesDoNotChangeWhatItDecides: a repair
// waiting out its promote window reads none of the knobs that belong to
// other work — the gang clamp is applied where a PodGroup is built, the
// migration caps bound requests a repair never raises, and the
// RetryBlock history cap shapes a prune of superseded blocks. The
// requeue cadence is read only to pace the next wake-up, and the window
// remainder the pass already holds outranks it.
//
// Cells: instance/Restart/Drain/config.changed[gangScheduleTimeout]/before, instance/Restart/Drain/config.changed[requeue]/before, instance/Restart/Drain/config.changed[audit]/before, instance/Restart/Drain/config.changed[retryBlockHistoryLimit]/before
func TestRestart_OperatorConfigChangesDoNotChangeWhatItDecides(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	// One pass over a repair whose rebuilt pod is PodReady but still
	// inside the Component's minReadySeconds window.
	run := func(t *testing.T, change func(*workload.ReconcileInput, *workload.ComponentPlan)) (bool, time.Duration, v1beta1.OMENativeInstanceStatus) {
		t.Helper()
		resetExpectations(t)
		isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 2)
		ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
			Index:       0,
			Incarnation: 2,
			Phase:       v1beta1.OMENativeInstanceRestarting,
			Operation: &v1beta1.InstanceOperation{
				ID: "restart-0-1", Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "pod lost",
				StartedAt: metav1.NewTime(start), LastProgressAt: metav1.NewTime(start),
				Deadline: metav1.NewTime(start.Add(time.Hour)),
			},
		}
		pod := podAtIncarnation(isvc, 0, 2, true /* ready */, true /* serving */)
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: corev1.PodReady, Status: corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(start.Add(-5 * time.Second)),
		})
		c := newFakeClient(t, isvc, ir, pod)
		clk := clocktesting.NewFakeClock(start)
		plan := buildPlanSinglePodEngineForRestart(c, isvc)
		plan.MinReadySeconds = 20
		input := buildTestInput(isvc, c, workload.ComponentEngine)
		input.Clock = clk
		window := &workload.PromoteWindow{}
		input.PromoteWindow = window
		if change != nil {
			change(&input, &plan)
		}

		done, err := ops.Restart(context.Background(), workload.Deps{Client: c, Clock: clk}, input, plan, plan.Instances[0], nil, "pod lost")
		if err != nil {
			t.Fatalf("Restart: %v", err)
		}
		s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
		if s == nil {
			t.Fatalf("instance 0 status: missing")
		}
		return done, window.Pending(), *s
	}

	baseDone, basePending, baseStatus := run(t, nil)
	if baseDone || basePending == 0 {
		t.Fatalf("baseline: done=%v pending=%v want a repair still waiting out its window", baseDone, basePending)
	}

	for _, tc := range []struct {
		name   string
		change func(*workload.ReconcileInput, *workload.ComponentPlan)
	}{
		{
			name: "gang schedule clamp",
			change: func(_ *workload.ReconcileInput, plan *workload.ComponentPlan) {
				plan.GangScheduleTimeout = &workload.GangScheduleTimeoutClamp{Min: time.Minute, Max: 10 * time.Minute}
			},
		},
		{
			name: "requeue cadence",
			change: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.Requeue = workload.RequeueIntervals{Operation: 9 * time.Minute, Gate: 8 * time.Minute}
			},
		},
		{
			name: "migration audit caps",
			change: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.MigrationAudit = &workload.MigrationAuditPolicy{MaxInFlight: 1, MaxPerWindow: 2, Window: time.Hour}
			},
		},
		{
			name: "retry block history",
			change: func(in *workload.ReconcileInput, _ *workload.ComponentPlan) {
				in.ObservedState.RetryBlocks = []workload.RetryBlock{
					{TargetRevision: "llama-70b-engine-stale001", State: workload.RetryBlockHeld},
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done, pending, status := run(t, tc.change)
			if done != baseDone {
				t.Errorf("done: got %v want %v", done, baseDone)
			}
			if pending != basePending {
				t.Errorf("promote window remainder: got %v want the baseline %v", pending, basePending)
			}
			if !reflect.DeepEqual(status, baseStatus) {
				t.Errorf("row: got %+v want the baseline %+v", status, baseStatus)
			}
		})
	}
}

// Op-less crash-loop repair: a Ready row whose pod is wedged in a
// terminal kubelet waiting reason on the revision it is supposed to be
// running has no other repair path, so the restart trigger opens one
// whatever the restart policy says.

const crashLoopRevision = "llama-70b-engine-" + testRevisionHash

// crashLoopingPod is a pod of instance 0 whose runner is parked in a
// terminal waiting reason, created `age` ago.
func crashLoopingPod(isvc *v1beta1.InferenceService, reason string, age time.Duration) *corev1.Pod {
	pod := podForInstance(isvc, 0, false /* ready */, false /* serving */)
	pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-age))
	pod.Status.Phase = corev1.PodPending
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  constants.MainContainerName,
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}},
	}}
	return pod
}

// crashLoopInput wires a Ready, operation-free row on crashLoopRevision
// with the stuck-pod grace configured.
func crashLoopInput(t *testing.T, grace time.Duration) (workload.ReconcileInput, workload.ComponentPlan, *corev1.Pod) {
	t.Helper()
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].RunningRevision = crashLoopRevision
	pod := crashLoopingPod(isvc, "CrashLoopBackOff", time.Hour)
	c := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.StuckPodGrace = grace
	input.ObservedState.CurrentRevision = crashLoopRevision
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	plan.RestartPolicy = workload.RestartPolicyNone
	return input, plan, pod
}

// A Ready row with no operation whose pod has been wedged in a terminal
// waiting reason longer than the grace opens a Restart even under
// RestartPolicy=None: the pod cannot recover on its own and nothing else
// repairs it.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestDetectRestartTrigger_OpLessCrashLoopRepairsUnderPolicyNone(t *testing.T) {
	input, plan, pod := crashLoopInput(t, time.Minute)

	needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod})
	if !needs {
		t.Fatalf("expected a restart trigger for an operation-less crash loop under RestartPolicy=None")
	}
	if !strings.Contains(reason, "CrashLoopBackOff") || !strings.Contains(reason, pod.Name) {
		t.Errorf("reason must name the pod and the kubelet reason; got %q", reason)
	}
}

// The repair is paced by the grace: evidence younger than
// lifecycle.stuckPodGracePeriod is an ordinary backoff the kubelet may
// still resolve.
//
// Cells: instance/Ready/timer.stuckPodGrace/before
func TestDetectRestartTrigger_CrashLoopWithinGraceStaysSilent(t *testing.T) {
	input, plan, pod := crashLoopInput(t, 2*time.Hour)

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("a wedge inside the grace must not trigger; got reason %q", reason)
	}
}

// An unconfigured grace disables the repair outright, exactly as it
// disables the stuck-pod fast escalation.
//
// Cells: instance/Ready/timer.stuckPodGrace/before
func TestDetectRestartTrigger_UnconfiguredGraceDisablesCrashLoopRepair(t *testing.T) {
	input, plan, pod := crashLoopInput(t, 0)

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("no configured grace means no repair; got reason %q", reason)
	}
}

// A wedged pod whose revision-hash label disagrees with the Component's
// current revision is a leftover, not this row's workload: there is no
// revision for a repair to rebuild on, so it belongs to the escalation
// pass's wedged-pod edge to Failed.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestDetectRestartTrigger_OffRevisionWedgeLeftToEscalation(t *testing.T) {
	input, plan, pod := crashLoopInput(t, time.Minute)
	pod.Labels[query.LabelRevisionHash] = "otherrev"

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("an off-revision leftover must not open a repair; got reason %q", reason)
	}
}

// A serving pod set is never repaired on the strength of a container
// waiting reason: the workload is answering traffic and a recycle would
// take it out.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestDetectRestartTrigger_CrashLoopOnServingPodSetStaysSilent(t *testing.T) {
	input, plan, pod := crashLoopInput(t, time.Minute)
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
	}

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("a fully serving pod set must not be recycled; got reason %q", reason)
	}
}

// The repair answers to the same RetryBlock authority every rebuild does:
// a revision held after repeated failures is not re-materialized on a
// loop. A Held block is the one gate verdict with no time bound: it
// denies every fresh attempt at that target until a different target
// arrives.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/gate.deny[Held]/before
func TestDetectRestartTrigger_CrashLoopDeniedByHeldRetryBlock(t *testing.T) {
	input, plan, pod := crashLoopInput(t, time.Minute)
	input.ObservedState.RetryBlocks = []workload.RetryBlock{{
		TargetRevision: crashLoopRevision,
		State:          workload.RetryBlockHeld,
	}}

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("a held RetryBlock must deny the repair; got reason %q", reason)
	}
}

// RestartPolicy=None keeps its meaning for mere container restarts: a
// runner that died and came back inside the same pod is not a wedge, and
// the operator asked for it to be left alone.
//
// Cells: instance/Ready/pod.containerRestart/before
func TestDetectRestartTrigger_ContainerRestartStillHonoursPolicyNone(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	readySince := metav1.NewTime(time.Now().Add(-time.Hour))
	ir.Status.InstanceStatuses[0].ReadySince = &readySince

	pod := podForInstance(isvc, 0, true, true)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		runnerStatus(constants.MainContainerName, readySince.Add(10*time.Minute), &corev1.ContainerStateTerminated{
			Reason:     "OOMKilled",
			ExitCode:   137,
			FinishedAt: metav1.NewTime(readySince.Add(9 * time.Minute)),
		}),
	}

	c := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.StuckPodGrace = time.Minute
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	plan.RestartPolicy = workload.RestartPolicyNone

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("RestartPolicy=None must still ignore a bare container restart; got reason %q", reason)
	}
}

// Once the repair is open, the row is re-selected on every pass so the
// Restart state machine advances — a repair that stalls at Phase=Drain
// under RestartPolicy=None would be worse than never opening one.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-crashloop-restart
func TestDetectRestartTrigger_OpenRepairKeepsDrivingUnderPolicyNone(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 2,
		Phase:       v1beta1.OMENativeInstanceRestarting,
		Operation:   &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationRestart, Step: "Drain"},
	})
	c := newFakeClient(t, isvc, ir)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	plan.RestartPolicy = workload.RestartPolicyNone

	if needs, _ := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], nil); !needs {
		t.Fatalf("an in-flight Restart must keep being driven under RestartPolicy=None")
	}
}

// A row below Ready is not this trigger's: an Instance still forming
// boots through waiting states the kubelet resolves on its own, and the
// phases before Ready are owned by the passes that materialize them.
//
// Cells: instance/Pending/pod.waiting[CrashLoopBackOff]/before
func TestDetectRestartTrigger_PendingRowIsNotACrashLoopRepair(t *testing.T) {
	input, plan, pod := crashLoopInput(t, time.Minute)
	for i := range input.ObservedState.InstanceStatuses {
		input.ObservedState.InstanceStatuses[i].Phase = workload.InstancePhasePending
	}

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
		t.Fatalf("a Pending row belongs to another pass; got reason %q", reason)
	}
}

// A gang is repaired as a unit: one wedged member opens ONE Restart for
// the Instance, which is what rebuilds the whole pod set. The repair is
// selected per Instance, so the healthy members are neither separately
// triggered nor separately counted.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before
func TestDetectRestartTrigger_GangWedgedOnOneMemberOpensOneRepair(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].RunningRevision = crashLoopRevision
	ir.Status.InstanceStatuses[0].PodCount = 2

	healthy := podForInstance(isvc, 0, true /* ready */, true /* serving */)
	wedged := crashLoopingPod(isvc, "CrashLoopBackOff", time.Hour)
	wedged.Name += "-1"
	wedged.Labels[query.LabelPodOrdinal] = "1"

	c := newFakeClient(t, isvc, ir, healthy, wedged)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.StuckPodGrace = time.Minute
	input.ObservedState.CurrentRevision = crashLoopRevision
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	plan.RestartPolicy = workload.RestartPolicyNone
	plan.Instances[0].Runners = []workload.RunnerPlan{{Name: "default", Size: 2}}

	pods := []*corev1.Pod{healthy, wedged}
	needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], pods)
	if !needs {
		t.Fatal("a gang wedged on one member must open a repair for the Instance")
	}
	if !strings.Contains(reason, wedged.Name) {
		t.Errorf("the repair must name the wedged member; got %q", reason)
	}
	if !ops.RestartOpensUnavailability(input, plan, plan.Instances[0], pods) {
		t.Error("the gang repair takes the Instance offline, so it must be admitted like any fresh attempt")
	}
}

// Once the repair is stamped it owns the pod set, and the stamp is
// idempotent: the same wedged pod re-observed on the next pass is the
// same evidence the repair already acted on, so nothing is armed a
// second time — no fresh incarnation, no second operation.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/boundary@T-ready-crashloop-restart, instance/Ready/pod.waiting[CrashLoopBackOff]/after@T-ready-crashloop-restart
func TestRestart_ReObservedCrashLoopArmsNothingASecondTime(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].RunningRevision = crashLoopRevision
	pod := crashLoopingPod(isvc, "CrashLoopBackOff", time.Hour)
	c := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.StuckPodGrace = time.Minute
	input.ObservedState.CurrentRevision = crashLoopRevision
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	plan.RestartPolicy = workload.RestartPolicyNone

	// The stamp lands: the row leaves Ready at a bumped incarnation.
	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "pod CrashLoopBackOff"); err != nil {
		t.Fatalf("Restart (stamp): %v", err)
	}
	armed := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if armed.Phase != v1beta1.OMENativeInstanceRestarting || armed.Incarnation != 2 {
		t.Fatalf("stamp: got Phase=%q Incarnation=%d want Restarting at 2", armed.Phase, armed.Incarnation)
	}

	// The same reason is read again on the next pass, off the same pod.
	resetExpectations(t)
	input = buildTestInput(isvc, c, workload.ComponentEngine)
	input.StuckPodGrace = time.Minute
	input.ObservedState.CurrentRevision = crashLoopRevision
	plan = buildPlanSinglePodEngineForRestart(c, isvc)
	plan.RestartPolicy = workload.RestartPolicyNone
	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "pod CrashLoopBackOff"); err != nil {
		t.Fatalf("Restart (re-observation): %v", err)
	}

	again := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if again.Incarnation != armed.Incarnation {
		t.Errorf("Incarnation: got %d want %d (the stamp is idempotent)", again.Incarnation, armed.Incarnation)
	}
	if again.Phase != v1beta1.OMENativeInstanceRestarting {
		t.Errorf("Phase: got %q want Restarting (the repair still owns the row)", again.Phase)
	}
	if again.Operation == nil || again.Operation.Type != v1beta1.InstanceOperationRestart {
		t.Fatalf("Operation: got %+v want the one open repair", again.Operation)
	}
}

// Losing the wedged pod in the same pass that stamps the repair only
// completes work the repair was going to do: the drain has nothing left
// to flip or delete, so the stamp lands unchanged. From there the
// repair owns the pod set and recreates the missing member at the
// bumped incarnation, which is the same answer whether the pod was lost
// at the stamp or after it.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-crashloop-restart, instance/Ready/pod.deleted[source]/after@T-ready-crashloop-restart
func TestRestart_PodLostAsTheRepairStampCommitsStillDrains(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].RunningRevision = crashLoopRevision
	// The pod the crash-loop trigger read is gone by the time the stamp
	// commits, so the pass sees the index with no pods at all.
	c := newFakeClient(t, isvc, ir, fixtureRevision(t, isvc))
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.StuckPodGrace = time.Minute
	input.ObservedState.CurrentRevision = crashLoopRevision
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	plan.RestartPolicy = workload.RestartPolicyNone

	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "pod CrashLoopBackOff"); err != nil {
		t.Fatalf("Restart: %v", err)
	}

	s := instanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceRestarting {
		t.Errorf("Phase: got %q want Restarting (the stamp lands whatever happened to the pod)", s.Phase)
	}
	if s.Incarnation != 2 {
		t.Errorf("Incarnation: got %d want 2", s.Incarnation)
	}
	if s.Operation == nil || s.Operation.Type != v1beta1.InstanceOperationRestart {
		t.Fatalf("Operation: got %+v want an open repair", s.Operation)
	}

	// The repair owns the pod set from here: the next pass rebuilds the
	// missing member at the bumped incarnation.
	resetExpectations(t)
	input = buildTestInput(isvc, c, workload.ComponentEngine)
	input.StuckPodGrace = time.Minute
	input.ObservedState.CurrentRevision = crashLoopRevision
	plan = buildPlanSinglePodEngineForRestart(c, isvc)
	plan.RestartPolicy = workload.RestartPolicyNone
	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "pod CrashLoopBackOff"); err != nil {
		t.Fatalf("Restart (rebuild): %v", err)
	}

	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("pods: got %d want 1 (the repair recreates the lost member)", len(pods.Items))
	}
	if got := pods.Items[0].Labels[query.LabelInstanceIncarnation]; got != "2" {
		t.Errorf("new pod %s incarnation label: got %q want 2", pods.Items[0].Name, got)
	}
}

// A new target revision meets a crash-loop repair in one of two windows.
// While the repair is open the target waits: the update trigger declines
// a row below Ready, and the roll re-enters from Ready or from Failed once
// the repair resolves. Before the repair has opened, the row is a Ready
// row off the target, so the trigger fires and the roll takes the row —
// the repair never opens on it.
//
// Cells: instance/Ready/spec.revision/boundary@T-ready-crashloop-restart, instance/Ready/spec.revision/after@T-ready-crashloop-restart
func TestDetectUpdateTrigger_NewTargetAgainstACrashLoopRepair(t *testing.T) {
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Namespace: "prod", Name: "llama-70b-engine-newtarget",
	}}

	t.Run("repair open: the target waits", func(t *testing.T) {
		resetExpectations(t)
		isvc := minimalISVC("llama-70b", "prod", 1)
		ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
			Index:           0,
			Incarnation:     2,
			Phase:           v1beta1.OMENativeInstanceRestarting,
			RunningRevision: crashLoopRevision,
			Operation:       &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "pod CrashLoopBackOff"},
		})
		c := newFakeClient(t, isvc, ir)
		input := buildTestInput(isvc, c, workload.ComponentEngine)
		input.ObservedState.CurrentRevision = crashLoopRevision
		plan := buildPlanSinglePodEngineForRestart(c, isvc)

		trigger, _, err := ops.DetectUpdateTriggerWithPods(context.Background(), workload.Deps{Client: c},
			input, plan, plan.Instances[0], target, nil)
		if err != nil {
			t.Fatalf("DetectUpdateTriggerWithPods: %v", err)
		}
		if trigger {
			t.Fatalf("a row below Ready must not be rolled; the new target waits for the open repair")
		}
	})

	t.Run("repair not yet open: the roll takes the row", func(t *testing.T) {
		input, plan, pod := crashLoopInput(t, time.Minute)
		if needs, _ := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); !needs {
			t.Fatalf("the fixture must hold a crash loop the repair would otherwise open on")
		}
		if !ops.RepairYieldsToTarget(input, plan, plan.Instances[0], target, []*corev1.Pod{pod}) {
			t.Fatalf("a Ready row off the target must be yielded to the roll")
		}
		dec := ops.EvaluateUpdateTrigger(input, plan.Instances[0], target, []*corev1.Pod{pod})
		if !dec.Trigger {
			t.Fatalf("the update trigger must take the off-target row; decision = %+v", dec)
		}
	})
}

// gangMarkerRevision is the replacement gang's target.
const gangMarkerRevision = "llama-70b-engine-gangtgt1"

// gangMarkerRow is the surge target marker at markerIndex: Creating with
// an Update operation whose step says whose lifecycle owns it.
func gangMarkerRow(markerIndex int32, step string) *workload.InstanceStatus {
	return &workload.InstanceStatus{
		Index:          markerIndex,
		Incarnation:    1,
		Phase:          workload.InstancePhaseCreating,
		PodCount:       2,
		TargetRevision: gangMarkerRevision,
		Operation: &workload.InstanceOperation{
			Type:           workload.InstanceOperationUpdate,
			Step:           step,
			TargetRevision: gangMarkerRevision,
		},
	}
}

// TestDetectRestartTrigger_GangSurgeMarkerIsNotRepairedOnItsOwn: the
// restart trigger declines a row whose non-Create operation is
// preserved, so a terminal replacement pod is not recreated behind the
// surge's back. The marker converges only through the stuck or deadline
// escalation, and the same holds once it has been retired.
//
// Cells: instance/Update/GangSurgeTarget/pod.phaseTerminal[Failed]/before, instance/Update/GangSurgeTarget/pod.phaseTerminal[Succeeded]/before
func TestDetectRestartTrigger_GangSurgeMarkerIsNotRepairedOnItsOwn(t *testing.T) {
	for _, step := range []string{
		workload.UpdateStepGangSurgeTarget,
		workload.UpdateStepGangSurgeTargetCleanup,
	} {
		for _, phase := range []corev1.PodPhase{corev1.PodFailed, corev1.PodSucceeded} {
			t.Run(step+"/"+string(phase), func(t *testing.T) {
				runGangMarkerTerminalPodCase(t, step, phase)
			})
		}
	}
}

// runGangMarkerTerminalPodCase drives one (marker step, terminal phase)
// pair through the restart trigger.
func runGangMarkerTerminalPodCase(t *testing.T, step string, phase corev1.PodPhase) {
	t.Helper()
	markerIndex := int32(2)
	marker := gangMarkerRow(markerIndex, step)
	input := workload.ReconcileInput{
		ObservedState: workload.WorkloadObservedState{
			InstanceStatuses: []workload.InstanceStatus{*marker},
			CurrentRevision:  gangMarkerRevision,
		},
		StuckPodGrace: time.Minute,
	}
	plan := workload.ComponentPlan{
		RestartPolicy: workload.RestartPolicyRecreateInstance,
		Instances: []workload.InstancePlan{{
			Index: markerIndex, Incarnation: 1,
			Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}},
		}},
	}
	terminal := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "llama-70b-engine-2-leader-0",
			CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
		},
		Status: corev1.PodStatus{Phase: phase},
	}

	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{terminal}); needs {
		t.Fatalf("the marker's pods belong to the surge, not the repair; got reason %q", reason)
	}
}

// TestDetectRestartTrigger_PromotedGangTargetOwnsAMissingMember: the
// promote clears the operation and stamps the index Ready, which is an
// ordinary Instance in every respect. Losing a member as that lands, or
// at any point after it, is therefore the restart pass's business — the
// surge has no claim on the index any more.
//
// Cells: instance/Update/GangSurgeTarget/pod.deleted[target]/boundary@T-gangtarget-ready, instance/Update/GangSurgeTarget/pod.deleted[target]/after@T-gangtarget-ready
func TestDetectRestartTrigger_PromotedGangTargetOwnsAMissingMember(t *testing.T) {
	markerIndex := int32(2)
	promoted := workload.InstanceStatus{
		Index:           markerIndex,
		Incarnation:     1,
		Phase:           workload.InstancePhaseReady,
		PodCount:        2,
		RunningRevision: gangMarkerRevision,
		ReadySince:      &metav1.Time{Time: time.Now().Add(-time.Hour)},
	}
	input := workload.ReconcileInput{
		ObservedState: workload.WorkloadObservedState{
			InstanceStatuses: []workload.InstanceStatus{promoted},
			CurrentRevision:  gangMarkerRevision,
		},
		StuckPodGrace: time.Minute,
	}
	plan := workload.ComponentPlan{
		RestartPolicy: workload.RestartPolicyRecreateInstance,
		Instances: []workload.InstancePlan{{
			Index: markerIndex, Incarnation: 1,
			Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}},
		}},
	}
	survivor := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "llama-70b-engine-2-leader-0",
			CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{survivor})
	if !needs {
		t.Fatalf("a promoted gang index missing a member must be repaired by the restart pass")
	}
	if reason == "" {
		t.Errorf("the repair must name why it was opened")
	}
}

// A settled Pending row that still records the revision it ran is a Ready
// row demoted for losing every pod. Under RecreateInstanceOnPodRestart the
// pod-count trigger reads it exactly as it reads Ready, so the loss is
// repaired at that revision with the incarnation bump instead of falling
// to a first materialization at the target. A row that never ran a
// revision, a row holding its pod set, an operation-owned row, and every
// other policy are left where they were, and pod-level evidence stays
// anchored on Ready.
//
// Cells: instance/Pending/spec.unpause/boundary@T-pending-restart, instance/Pending/spec.pauseTrue/before
func TestDetectRestartTrigger_DemotedRowRepairsAtRunningRevision(t *testing.T) {
	demoted := func(t *testing.T, mutate func(*v1beta1.OMENativeInstanceStatus)) (workload.ReconcileInput, workload.ComponentPlan, *v1beta1.InferenceService) {
		t.Helper()
		resetExpectations(t)
		isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
		row := &ir.Status.InstanceStatuses[0]
		row.Phase = v1beta1.OMENativeInstancePending
		row.RunningRevision = "llama-70b-engine-" + testRevisionHash
		if mutate != nil {
			mutate(row)
		}
		c := newFakeClient(t, isvc, ir)
		input := buildTestInput(isvc, c, workload.ComponentEngine)
		plan := buildPlanSinglePodEngineForRestart(c, isvc)
		return input, plan, isvc
	}

	t.Run("no pods opens the repair", func(t *testing.T) {
		input, plan, _ := demoted(t, nil)
		needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], nil)
		if !needs || reason != "pod count 0 below desired 1" {
			t.Fatalf("trigger = (%t, %q), want the pod-count repair", needs, reason)
		}
	})

	t.Run("a policy other than RecreateInstance leaves it to Create", func(t *testing.T) {
		input, plan, _ := demoted(t, nil)
		plan.RestartPolicy = workload.RestartPolicyNone
		if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], nil); needs {
			t.Fatalf("policy None repairs nothing; got reason %q", reason)
		}
	})

	t.Run("a row that never ran a revision is a first materialization", func(t *testing.T) {
		input, plan, _ := demoted(t, func(row *v1beta1.OMENativeInstanceStatus) { row.RunningRevision = "" })
		if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], nil); needs {
			t.Fatalf("a row with no running revision belongs to Create; got reason %q", reason)
		}
	})

	t.Run("a row holding its pod set is not a loss", func(t *testing.T) {
		input, plan, isvc := demoted(t, nil)
		pod := podAtIncarnation(isvc, 0, 1, true, true)
		if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
			t.Fatalf("a demoted row whose pods are all present has nothing to repair; got reason %q", reason)
		}
	})

	t.Run("pod evidence stays anchored on Ready", func(t *testing.T) {
		readySince := metav1.NewTime(time.Now().Add(-time.Hour))
		input, plan, isvc := demoted(t, func(row *v1beta1.OMENativeInstanceStatus) { row.ReadySince = &readySince })
		pod := podAtIncarnation(isvc, 0, 1, true, true)
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			runnerStatus(constants.MainContainerName, readySince.Add(20*time.Minute), nil),
		}
		if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
			t.Fatalf("a container restart below Ready is the boot path; got reason %q", reason)
		}
	})

	t.Run("an operation keeps the row with its owner", func(t *testing.T) {
		input, plan, _ := demoted(t, func(row *v1beta1.OMENativeInstanceStatus) {
			row.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workload.UpdateStepSurge}
		})
		if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], nil); needs {
			t.Fatalf("an Update-owned row is not the restart pass's to repair; got reason %q", reason)
		}
	})

	t.Run("a block held against the running revision denies the rebuild", func(t *testing.T) {
		input, plan, _ := demoted(t, nil)
		input.ObservedState.RetryBlocks = []workload.RetryBlock{{TargetRevision: "llama-70b-engine-" + testRevisionHash, State: workload.RetryBlockHeld}}
		if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], nil); needs {
			t.Fatalf("below Ready a rebuild answers to the revision's RetryBlock; got reason %q", reason)
		}
	})

	t.Run("a block on another revision does not deny it", func(t *testing.T) {
		input, plan, _ := demoted(t, nil)
		input.ObservedState.RetryBlocks = []workload.RetryBlock{{TargetRevision: "llama-70b-engine-0000other", State: workload.RetryBlockHeld}}
		if needs, _ := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], nil); !needs {
			t.Fatalf("a block against a revision the row never ran must not hold its repair")
		}
	})
}

// The repair of a demoted row is the ordinary Restart: the incarnation is
// bumped, the row moves to Restarting, and the pod set is recreated at the
// revision the row records rather than at the Component's target, which
// the pause withholds.
//
// Cells: instance/Pending/spec.unpause/boundary@T-pending-restart
func TestRestart_DemotedRowRebuildsAtRunningRevision(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	running := "llama-70b-engine-" + testRevisionHash
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstancePending
	ir.Status.InstanceStatuses[0].RunningRevision = running
	c := newFakeClient(t, isvc, ir, fixtureRevision(t, isvc))
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-0000target", Namespace: "prod"}}
	input.ObservedState.UpdateRevision = target.Name
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	// A demoted row off an open target is the Create pass's; the repair
	// reaches it under a pause, which withholds the roll.
	plan.Paused = true

	done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], target, "pod count 0 below desired 1")
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if done {
		t.Fatalf("expected done=false while the rebuilt pod is not yet Ready")
	}

	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceRestarting || s.Incarnation != 2 || s.RunningRevision != running {
		t.Fatalf("row after the first pass = %+v, want Restarting at incarnation 2 still recording %s", s, running)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("pods: got %d want 1", len(pods.Items))
	}
	labels := pods.Items[0].Labels
	if got := labels[query.LabelInstanceIncarnation]; got != "2" {
		t.Errorf("rebuilt pod incarnation label = %q, want 2", got)
	}
	if want := query.RevisionFromName(running).Hash(); labels[query.LabelRevisionHash] != want {
		t.Errorf("rebuilt pod revision label = %q, want the running revision %q, never the target", labels[query.LabelRevisionHash], want)
	}
}

// The restart pass repairs an Instance only at a revision the Component
// still wants. RepairYieldsToTarget is the selection's question: a row
// whose rebuild revision is not the roll target is left to the pass that
// rebuilds it AT the target — the update pass for a Ready or Failed row,
// the Create pass for a superseded first materialization and for a
// demoted row with no pod left. An open Restart, a Migrate-owned row and
// a demoted row that holds pods again are never yielded.
//
// Cells: instance/Ready/spec.revision/boundary@T-ready-crashloop-restart, instance/Ready/spec.revision/after@T-ready-crashloop-restart, instance/Failed/pod.deleted[source]/before, instance/Create/CreatePods/pod.deleted[source]/before, instance/Pending/spec.unpause/boundary@T-pending-restart, instance/Restart/Drain/spec.revision/before, instance/Ready/spec.pauseTrue/before
func TestRepairYieldsToTarget(t *testing.T) {
	const running = "llama-70b-engine-" + testRevisionHash
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-0000next", Namespace: "prod"}}
	sameTarget := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: running, Namespace: "prod"}}
	survivor := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "survivor"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	dead := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "dead"}, Status: corev1.PodStatus{Phase: corev1.PodFailed}}
	inst := workload.InstancePlan{Index: 0, Incarnation: 1, Runners: []workload.RunnerPlan{{Name: "default", Size: 1}}}

	cases := []struct {
		name   string
		row    *workload.InstanceStatus
		target *appsv1.ControllerRevision
		pods   []*corev1.Pod
		paused bool
		blocks []workload.RetryBlock
		// pacing is the canary step's projected partition, partition the
		// user's rollingUpdate partition; either makes the row a hold
		// candidate of a one-Instance plan.
		pacing    *int32
		partition *int32
		// planHeld makes the plan gate deny every start: no run records the
		// plan, or the plan does not resolve. The yield reads no plan gate:
		// the row is left to the roll, whose admission reports the plan's
		// hold.
		planHeld bool
		want     bool
	}{
		{name: "Ready on the target is repaired", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: running}, target: sameTarget, want: false},
		{name: "Ready off the target yields", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: running}, target: target, want: true},
		{name: "a target the plan gate holds is still the roll's", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: running}, target: target, planHeld: true, want: true},
		{name: "a paused Component keeps the repair", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: running}, target: target, paused: true, want: false},
		{name: "a target the RetryBlock holds keeps the repair", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: running}, target: target,
			blocks: []workload.RetryBlock{{TargetRevision: target.Name, State: workload.RetryBlockHeld}}, want: false},
		{name: "a target whose backoff is due yields", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: running}, target: target,
			blocks: []workload.RetryBlock{{TargetRevision: target.Name, State: workload.RetryBlockBackoff}}, want: true},
		{name: "a target whose backoff is not yet due keeps the repair", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: running}, target: target,
			blocks: []workload.RetryBlock{{TargetRevision: target.Name, State: workload.RetryBlockBackoff, NextRetryAt: ptr.To(metav1.NewTime(time.Now().Add(time.Hour)))}}, want: false},
		{name: "a row the canary step holds keeps the repair", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: running}, target: target, pacing: ptr.To(int32(1)), want: false},
		{name: "a row the user's partition holds keeps the repair", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: running}, target: target, partition: ptr.To(int32(1)), want: false},
		{name: "a Failed row the canary step holds keeps the repair", row: &workload.InstanceStatus{Phase: workload.InstancePhaseFailed, RunningRevision: running}, target: target, pacing: ptr.To(int32(1)), want: false},
		{name: "a row the step released yields", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: running}, target: target, pacing: ptr.To(int32(0)), partition: ptr.To(int32(1)), want: true},
		{name: "Failed off the target yields", row: &workload.InstanceStatus{Phase: workload.InstancePhaseFailed, RunningRevision: running}, target: target, want: true},
		{name: "a superseded first materialization yields to its retirement", row: &workload.InstanceStatus{
			Phase:     workload.InstancePhaseCreating,
			Operation: &workload.InstanceOperation{Type: workload.InstanceOperationCreate, Step: "CreatePods", TargetRevision: running},
		}, target: target, pods: []*corev1.Pod{survivor}, want: true},
		{name: "an open Restart is driven whatever the target", row: &workload.InstanceStatus{
			Phase: workload.InstancePhaseRestarting, RunningRevision: running,
			Operation: &workload.InstanceOperation{Type: workload.InstanceOperationRestart, Step: workload.RestartStepDrain},
		}, target: target, want: false},
		{name: "a Migrate-owned row is its record's", row: &workload.InstanceStatus{Phase: workload.InstancePhaseMigrating, RunningRevision: running}, target: target, want: false},
		{name: "a demoted row with no pod left yields to Create", row: &workload.InstanceStatus{Phase: workload.InstancePhasePending, RunningRevision: running}, target: target, want: true},
		{name: "a demoted row whose only pod is terminal yields to Create", row: &workload.InstanceStatus{Phase: workload.InstancePhasePending, RunningRevision: running}, target: target, pods: []*corev1.Pod{dead}, want: true},
		{name: "a demoted row holding a survivor keeps its repair", row: &workload.InstanceStatus{Phase: workload.InstancePhasePending, RunningRevision: running}, target: target, pods: []*corev1.Pod{survivor}, want: false},
		{name: "a row recording no revision has nothing to compare", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady}, target: target, want: false},
		{name: "no target, nothing to yield to", row: &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: running}, target: nil, want: false},
		{name: "no row", row: nil, target: target, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := workload.ReconcileInput{}
			input.ObservedState.RetryBlocks = tc.blocks
			if tc.row != nil {
				row := *tc.row
				row.Index = 0
				input.ObservedState.InstanceStatuses = []workload.InstanceStatus{row}
			}
			plan := workload.ComponentPlan{Component: workload.ComponentEngine, Paused: tc.paused}
			if tc.pacing != nil || tc.partition != nil {
				plan.Instances = []workload.InstancePlan{inst}
				plan.UpdateStrategy.RollingUpdate = &workload.RollingUpdate{Partition: tc.partition}
				input.DesiredSpec.Pacing = &workload.WorkloadPacing{Partition: tc.pacing}
			}
			if tc.planHeld {
				input.PlanGate = planGateHolding
			}
			if got := ops.RepairYieldsToTarget(input, plan, inst, tc.target, tc.pods); got != tc.want {
				t.Fatalf("RepairYieldsToTarget = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestRepairYieldsToTarget_ReadsOneHeldSetForThePass: eight Instances at
// the indexes 0, 1, 2, 4, 5, 6, 7 and 9, version 2 pushed and open, every
// pod gone. The candidates for a hold are the rows off version 2 that no
// update is moving, lowest index first: 0, 2, 5, 6 and 9 (1 is mid-update
// onto version 2, 4 already runs it, 7 is under an open repair). The
// user's partition of 3 holds 0, 2 and 5, so their repairs stand and the
// rows at 6 and 9 yield to the roll; a canary step's partition of 2 holds
// 0 and 2 alone, so 5 yields too; a step that projects 0 releases every
// row. The answers are the same whether each ask reads the rows, as a
// verb run outside a pass does, or the pass's record, which the first ask
// fills for the target and every later ask reads.
func TestRepairYieldsToTarget_ReadsOneHeldSetForThePass(t *testing.T) {
	const running = "llama-70b-engine-" + testRevisionHash
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-0000next", Namespace: "prod"}}
	rows := []workload.InstanceStatus{
		{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: running},
		{Index: 1, Phase: workload.InstancePhaseUpdating, RunningRevision: running,
			Operation: &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: target.Name}},
		{Index: 2, Phase: workload.InstancePhaseReady, RunningRevision: running},
		{Index: 4, Phase: workload.InstancePhaseReady, RunningRevision: target.Name},
		{Index: 5, Phase: workload.InstancePhaseFailed, RunningRevision: running},
		{Index: 6, Phase: workload.InstancePhaseReady, RunningRevision: running},
		{Index: 7, Phase: workload.InstancePhaseRestarting, RunningRevision: running,
			Operation: &workload.InstanceOperation{Type: workload.InstanceOperationRestart, Step: workload.RestartStepDrain}},
		{Index: 9, Phase: workload.InstancePhasePending, RunningRevision: running},
	}
	plan := workload.ComponentPlan{Component: workload.ComponentEngine}
	for _, row := range rows {
		plan.Instances = append(plan.Instances, workload.InstancePlan{Index: row.Index, Incarnation: 1, Runners: []workload.RunnerPlan{{Name: "default", Size: 1}}})
	}
	sameSet := func(a, b map[int32]bool) bool {
		if len(a) != len(b) {
			return false
		}
		for idx := range a {
			if a[idx] != b[idx] {
				return false
			}
		}
		return true
	}
	cases := []struct {
		name      string
		partition *int32
		pacing    *int32
		yields    map[int32]bool
		held      map[int32]bool
	}{
		{name: "the user's partition of 3", partition: ptr.To(int32(3)),
			yields: map[int32]bool{0: false, 1: true, 2: false, 4: false, 5: false, 6: true, 7: false, 9: true},
			held:   map[int32]bool{0: true, 2: true, 5: true}},
		{name: "a canary step's partition of 2 over the user's 3", partition: ptr.To(int32(3)), pacing: ptr.To(int32(2)),
			yields: map[int32]bool{0: false, 1: true, 2: false, 4: false, 5: true, 6: true, 7: false, 9: true},
			held:   map[int32]bool{0: true, 2: true}},
		{name: "a step that projects 0 releases every row", partition: ptr.To(int32(3)), pacing: ptr.To(int32(0)),
			yields: map[int32]bool{0: true, 1: true, 2: true, 4: false, 5: true, 6: true, 7: false, 9: true},
			held:   map[int32]bool{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, recorded := range []bool{false, true} {
				input := workload.ReconcileInput{}
				input.ObservedState.InstanceStatuses = append([]workload.InstanceStatus(nil), rows...)
				input.DesiredSpec.Pacing = &workload.WorkloadPacing{Partition: tc.pacing}
				plan.UpdateStrategy.RollingUpdate = &workload.RollingUpdate{Partition: tc.partition}
				if recorded {
					input.Held = &workload.HeldInstances{}
				}
				for _, inst := range plan.Instances {
					if got := ops.RepairYieldsToTarget(input, plan, inst, target, nil); got != tc.yields[inst.Index] {
						t.Errorf("Instance %d (pass record %v): RepairYieldsToTarget = %v, want %v", inst.Index, recorded, got, tc.yields[inst.Index])
					}
				}
				held := ops.RollHeldIndices(input, plan, target)
				if !sameSet(held, tc.held) {
					t.Errorf("held set (pass record %v) = %v, want %v", recorded, held, tc.held)
				}
				set, ok := input.Held.Recorded(target.Name)
				if ok != recorded || (recorded && !sameSet(set, held)) {
					t.Errorf("the pass record holds %v (recorded %v), want %v recorded %v", set, ok, held, recorded)
				}
				if _, ok := input.Held.Recorded("another-target"); ok {
					t.Errorf("the pass record answers for a target it was not read against")
				}
			}
		})
	}
}

// mintEngineRevision stores spec (and workerSpec, for a gang) as an engine
// ControllerRevision through the production revision machinery, so the
// name, the hash and the stored payload are what the adapter writes.
func mintEngineRevision(t *testing.T, c client.Client, isvc *v1beta1.InferenceService, spec, workerSpec *corev1.PodSpec) *appsv1.ControllerRevision {
	t.Helper()
	key := revision.Key{Namespace: isvc.Namespace, Name: isvc.Name + "-" + string(workload.ComponentEngine)}
	cr, _, err := revision.EnsureControllerRevisionWithWorker(context.Background(), c, c, isvc,
		v1beta1.SchemeGroupVersion.WithKind("InferenceService"), key, spec, workerSpec, nil, nil, isvc.UID)
	if err != nil {
		t.Fatalf("mint revision: %v", err)
	}
	return cr
}

// restartingRow rewrites the engine Instance 0 row as an open Restart at
// incarnation 2 running rev, with the old pods already gone: the shape the
// repair's rebuild starts from.
func restartingRow(t *testing.T, c client.Client, isvc *v1beta1.InferenceService, rev string) {
	t.Helper()
	ir := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: irName(isvc, workload.ComponentEngine)}
	if err := c.Get(context.Background(), key, ir); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index:           0,
		Incarnation:     2,
		Phase:           v1beta1.OMENativeInstanceRestarting,
		RunningRevision: rev,
		Operation:       &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "pod count 0 below desired 1"},
	}}
	if err := c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("stamp Restarting row: %v", err)
	}
}

// TestRestart_RendersTheStampedRevisionTemplate: the rebuild renders the
// template the stamped revision stores, not the Component's current one.
// The running revision was minted with one image and the desired
// template has moved to another under a pause, which withholds the roll
// the rebuild would otherwise follow, so a pod rendered from the wrong
// source is visible by its image: it must carry the running revision's
// image under the running revision's label, for a single pod and for
// both members of a gang.
//
// Cells: instance/Restart/Drain/spec.revision/before
func TestRestart_RendersTheStampedRevisionTemplate(t *testing.T) {
	const (
		runningImage       = "registry.example.com/runtime:v1"
		runningWorkerImage = "registry.example.com/runtime-worker:v1"
		movedImage         = "registry.example.com/runtime:v2"
		movedWorkerImage   = "registry.example.com/runtime-worker:v2"
	)
	cases := []struct {
		name string
		gang bool
	}{
		{name: "single pod"},
		{name: "gang", gang: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resetExpectations(t)
			isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
			c := newFakeClient(t, isvc, ir)
			var workerSpec *corev1.PodSpec
			if tc.gang {
				workerSpec = &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: runningWorkerImage}}}
			}
			running := mintEngineRevision(t, c, isvc, &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: runningImage}}}, workerSpec)
			restartingRow(t, c, isvc, running.Name)

			input := buildTestInput(isvc, c, workload.ComponentEngine)
			input.DesiredSpec.PodSpec = &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: movedImage}}}
			var plan workload.ComponentPlan
			if tc.gang {
				input.DesiredSpec.WorkerPodSpec = &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: movedWorkerImage}}}
				plan = buildPlanGangEngine(workload.RestartPolicyRecreateInstance)
			} else {
				plan = buildPlanSinglePodEngineForRestart(c, isvc)
			}
			target := mintEngineRevision(t, c, isvc, input.DesiredSpec.PodSpec, input.DesiredSpec.WorkerPodSpec)
			input.ObservedState.UpdateRevision = target.Name
			plan.Paused = true

			done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], target, "pod count 0 below desired 1")
			if err != nil {
				t.Fatalf("Restart: %v", err)
			}
			if done {
				t.Fatalf("expected done=false while the rebuilt pods are not yet Ready")
			}
			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			want := 1
			if tc.gang {
				want = 2
			}
			if len(pods.Items) != want {
				t.Fatalf("pods: got %d want %d", len(pods.Items), want)
			}
			for _, pod := range pods.Items {
				if got := pod.Labels[query.LabelRevisionHash]; got != query.RevisionOf(running).Hash() {
					t.Errorf("pod %s revision label = %q, want the running revision %q", pod.Name, got, query.RevisionOf(running).Hash())
				}
				wantImage := runningImage
				if pod.Labels[query.LabelRunner] == "worker" {
					wantImage = runningWorkerImage
				}
				if got := pod.Spec.Containers[0].Image; got != wantImage {
					t.Errorf("pod %s image = %q, want %q: the rebuild must render the stamped revision's template, not the current one", pod.Name, got, wantImage)
				}
			}
		})
	}
}

// TestRestart_RebuildWithNoPodYetFollowsTheTarget: an open repair whose
// rebuild has created no pod yet renders the roll target when the row is
// off it, and the row records the target first: the pods come back on the
// target's image under the target's label and the row's running revision
// names it, for a single pod and for both members of a gang. The rebuild
// keeps the revision it stamped once a pod of its own exists, when the
// RetryBlock holds the target, and while the plan gate admits no start on
// the target.
//
// Cells: instance/Restart/Drain/spec.revision/before
func TestRestart_RebuildWithNoPodYetFollowsTheTarget(t *testing.T) {
	const (
		runningImage = "registry.example.com/runtime:v1"
		movedImage   = "registry.example.com/runtime:v2"
	)
	cases := []struct {
		name string
		gang bool
		// held puts the target under a Held RetryBlock; planHeld makes the
		// plan gate deny every start.
		held     bool
		planHeld bool
		follows  bool
	}{
		{name: "single pod", follows: true},
		{name: "gang", gang: true, follows: true},
		{name: "target the RetryBlock holds", held: true},
		{name: "target the plan gate holds", planHeld: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resetExpectations(t)
			isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
			c := newFakeClient(t, isvc, ir)
			spec := func(image string) *corev1.PodSpec {
				return &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}}
			}
			var runningWorker, movedWorker *corev1.PodSpec
			if tc.gang {
				runningWorker, movedWorker = spec(runningImage), spec(movedImage)
			}
			running := mintEngineRevision(t, c, isvc, spec(runningImage), runningWorker)
			target := mintEngineRevision(t, c, isvc, spec(movedImage), movedWorker)
			restartingRow(t, c, isvc, running.Name)

			input := buildTestInput(isvc, c, workload.ComponentEngine)
			input.DesiredSpec.PodSpec = spec(movedImage)
			input.DesiredSpec.WorkerPodSpec = movedWorker
			input.ObservedState.UpdateRevision = target.Name
			if tc.held {
				input.ObservedState.RetryBlocks = []workload.RetryBlock{{TargetRevision: target.Name, State: workload.RetryBlockHeld}}
			}
			if tc.planHeld {
				input.PlanGate = planGateHolding
			}
			plan := buildPlanSinglePodEngineForRestart(c, isvc)
			if tc.gang {
				plan = buildPlanGangEngine(workload.RestartPolicyRecreateInstance)
			}

			done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], target, "pod count 0 below desired 1")
			if err != nil {
				t.Fatalf("Restart: %v", err)
			}
			if done {
				t.Fatalf("expected done=false while the rebuilt pods are not yet Ready")
			}

			wantRevision, wantImage := running, runningImage
			if tc.follows {
				wantRevision, wantImage = target, movedImage
			}
			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			if want := len(plan.Instances[0].Runners); len(pods.Items) != want {
				t.Fatalf("pods: got %d want %d", len(pods.Items), want)
			}
			for _, pod := range pods.Items {
				if got := pod.Labels[query.LabelRevisionHash]; got != query.RevisionOf(wantRevision).Hash() {
					t.Errorf("pod %s revision label = %q, want %s", pod.Name, got, wantRevision.Name)
				}
				if got := pod.Spec.Containers[0].Image; got != wantImage {
					t.Errorf("pod %s image = %q, want %q", pod.Name, got, wantImage)
				}
			}
			row := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
			if row == nil || row.Phase != v1beta1.OMENativeInstanceRestarting || row.RunningRevision != wantRevision.Name {
				t.Fatalf("row = %+v, want Restarting recording %s", row, wantRevision.Name)
			}
		})
	}
}

// A repair that has created no pod yet keeps the revision its row records
// while the canary step holds the Instance: the step's stable side is
// promoted by the step machine alone, so the rebuild follows the roll target
// only once the step releases the Instance.
//
// Cells: instance/Restart/Drain/spec.revision/before, instance/Restart/Drain/spec.partition/before
func TestRestart_RebuildWithNoPodYetKeepsTheRevisionTheCanaryStepHolds(t *testing.T) {
	const (
		runningImage = "registry.example.com/runtime:v1"
		movedImage   = "registry.example.com/runtime:v2"
	)
	for _, tc := range []struct {
		name      string
		partition int32
		follows   bool
	}{
		{name: "held by the step", partition: 1},
		{name: "released by the step", partition: 0, follows: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetExpectations(t)
			isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
			c := newFakeClient(t, isvc, ir)
			spec := func(image string) *corev1.PodSpec {
				return &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}}
			}
			running := mintEngineRevision(t, c, isvc, spec(runningImage), nil)
			target := mintEngineRevision(t, c, isvc, spec(movedImage), nil)
			restartingRow(t, c, isvc, running.Name)

			input := buildTestInput(isvc, c, workload.ComponentEngine)
			input.DesiredSpec.PodSpec = spec(movedImage)
			input.DesiredSpec.Pacing = &workload.WorkloadPacing{Partition: ptr.To(tc.partition)}
			input.ObservedState.UpdateRevision = target.Name
			plan := buildPlanSinglePodEngineForRestart(c, isvc)

			done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], target, "pod count 0 below desired 1")
			if err != nil {
				t.Fatalf("Restart: %v", err)
			}
			if done {
				t.Fatalf("expected done=false while the rebuilt pod is not yet Ready")
			}

			wantRevision, wantImage := running, runningImage
			if tc.follows {
				wantRevision, wantImage = target, movedImage
			}
			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			if len(pods.Items) != 1 {
				t.Fatalf("pods: got %d want 1", len(pods.Items))
			}
			pod := pods.Items[0]
			if got := pod.Labels[query.LabelRevisionHash]; got != query.RevisionOf(wantRevision).Hash() {
				t.Errorf("pod %s revision label = %q, want %s", pod.Name, got, wantRevision.Name)
			}
			if got := pod.Spec.Containers[0].Image; got != wantImage {
				t.Errorf("pod %s image = %q, want %q", pod.Name, got, wantImage)
			}
			row := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
			if row == nil || row.Phase != v1beta1.OMENativeInstanceRestarting || row.RunningRevision != wantRevision.Name {
				t.Fatalf("row = %+v, want Restarting recording %s", row, wantRevision.Name)
			}
		})
	}
}

// TestRestart_HoldsWhenTheStampedRevisionIsGone: a rebuild whose stamped
// revision has no ControllerRevision left creates nothing rather than
// rendering the current template under that revision's label. It says so
// once per attempt and leaves the attempt open for its deadline.
//
// Cells: instance/Restart/Drain/api.notFound/before
func TestRestart_HoldsWhenTheStampedRevisionIsGone(t *testing.T) {
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	c := newFakeClient(t, isvc, ir)
	const gone = "llama-70b-engine-0000gone"
	restartingRow(t, c, isvc, gone)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	rec := record.NewFakeRecorder(8)
	deps := workload.Deps{Client: c, Recorder: rec}

	for pass := 0; pass < 2; pass++ {
		fresh := &v1beta1.InferenceService{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(isvc), fresh); err != nil {
			t.Fatalf("get isvc: %v", err)
		}
		input := buildTestInput(fresh, c, workload.ComponentEngine)
		done, err := ops.Restart(context.Background(), deps, input, plan, plan.Instances[0], nil, "pod count 0 below desired 1")
		if err != nil {
			t.Fatalf("pass %d: Restart: %v", pass, err)
		}
		if done {
			t.Fatalf("pass %d: a rebuild with no template to render from cannot be done", pass)
		}
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Fatalf("the rebuild created %d pod(s) from the current template under the gone revision's label", len(pods.Items))
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceRestarting || s.Operation == nil || s.RunningRevision != gone {
		t.Fatalf("row = %+v, want the Restart left open on %s", s, gone)
	}
	var warnings []string
	for {
		select {
		case e := <-rec.Events:
			if strings.Contains(e, string(workload.EventReasonRepairRevisionGone)) {
				warnings = append(warnings, e)
			}
			continue
		default:
		}
		break
	}
	if len(warnings) != 1 {
		t.Fatalf("%s events = %v, want exactly one across two passes", workload.EventReasonRepairRevisionGone, warnings)
	}
	if !strings.Contains(warnings[0], gone) || !strings.HasPrefix(warnings[0], "Warning ") {
		t.Fatalf("event %q must be a Warning naming the revision %s", warnings[0], gone)
	}
}

// TestRestart_GangLossOnARowWithNoRevisionRebuildsUnderTheTarget: a gang
// whose first start failed keeps no revision on its row, because ending the
// failed attempt clears the Create operation, the only field that named the
// revision its pods were created at. An operator reset then deletes both
// pods; the wedged one is gone at once while its sibling is still
// terminating, so the gang-loss trigger opens a repair. The rebuilt pods
// run the Component's current template, which is the roll target's, so
// they carry the target's revision label and the row records the target.
//
// Cells: instance/Failed/pod.deleted[source]/before
func TestRestart_GangLossOnARowWithNoRevisionRebuildsUnderTheTarget(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceFailed, PodCount: 2,
		LastFailure: &v1beta1.InstanceTermination{
			Reason:  "CreateContainerError",
			PodName: query.PodName(isvc.Name, workload.ComponentEngine, 0, "worker", 0),
		},
	})
	c := newFakeClient(t, isvc, ir)
	spec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime:v1"}}}
	workerSpec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime-worker:v1"}}}
	target := mintEngineRevision(t, c, isvc, spec, workerSpec)
	leader := gangPod(isvc, 0, "leader", 0, 1, false, false)
	leader.UID = "leader-incarnation-1"
	leader.Labels[query.LabelRevisionHash] = query.RevisionOf(target).Hash()
	if err := c.Create(context.Background(), leader); err != nil {
		t.Fatalf("seed the surviving leader: %v", err)
	}

	plan := buildPlanGangEngine(workload.RestartPolicyRecreateInstance)
	deps := workload.Deps{Client: c}
	reason := ""
	for pass := 0; pass < 3; pass++ {
		input := buildTestInput(isvc, c, workload.ComponentEngine)
		input.DesiredSpec.PodSpec, input.DesiredSpec.WorkerPodSpec = spec, workerSpec
		input.ObservedState.UpdateRevision = target.Name
		plan.Instances[0].Incarnation = input.ObservedState.Instance(0).Incarnation
		if pass == 0 {
			needs, why, err := ops.DetectRestartTrigger(context.Background(), deps, input, plan, plan.Instances[0])
			if err != nil {
				t.Fatalf("DetectRestartTrigger: %v", err)
			}
			if !needs || !strings.Contains(why, "gang member lost") {
				t.Fatalf("trigger = (%t, %q), want the gang-loss repair", needs, why)
			}
			reason = why
		}
		workload.DefaultExpectations.Forget(isvc.Namespace, isvc.Name, workload.ComponentEngine, 0)
		if _, err := ops.Restart(context.Background(), deps, input, plan, plan.Instances[0], target, reason); err != nil {
			t.Fatalf("pass %d: Restart: %v", pass, err)
		}
	}

	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 2 {
		t.Fatalf("pods: got %d want the rebuilt leader and worker", len(pods.Items))
	}
	for _, pod := range pods.Items {
		if got := pod.Labels[query.LabelInstanceIncarnation]; got != "2" {
			t.Errorf("pod %s incarnation = %q, want the rebuild's 2", pod.Name, got)
		}
		if got := pod.Labels[query.LabelRevisionHash]; got != query.RevisionOf(target).Hash() {
			t.Errorf("pod %s revision label = %q, want the target's %q", pod.Name, got, query.RevisionOf(target).Hash())
		}
	}
	row := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if row == nil || row.Phase != v1beta1.OMENativeInstanceRestarting || row.RunningRevision != target.Name {
		t.Fatalf("row = %+v, want Restarting recording %s", row, target.Name)
	}
}

// TestRestart_RebuildOfARowWithNoRevisionStampsTheTarget: a repair whose row
// records no revision renders the Component's current template, which is the
// roll target's, so the rebuilt pods carry the target's label and the row
// records it before the first create. A pause or a held target changes
// nothing here: the pods run the target's template either way, and only the
// label says so. A repair with neither a recorded version nor a roll target
// creates nothing rather than starting a pod set with an unknown version.
//
// Cells: instance/Restart/Drain/spec.revision/before
func TestRestart_RebuildOfARowWithNoRevisionStampsTheTarget(t *testing.T) {
	const image = "registry.example.com/runtime:v1"
	cases := []struct {
		name     string
		gang     bool
		paused   bool
		held     bool
		noTarget bool
	}{
		{name: "single pod"},
		{name: "gang", gang: true},
		{name: "paused gang under a held target", gang: true, paused: true, held: true},
		{name: "no roll target", gang: true, noTarget: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resetExpectations(t)
			isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
			c := newFakeClient(t, isvc, ir)
			spec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}}
			var workerSpec *corev1.PodSpec
			plan := buildPlanSinglePodEngineForRestart(c, isvc)
			if tc.gang {
				workerSpec = &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}}
				plan = buildPlanGangEngine(workload.RestartPolicyRecreateInstance)
			}
			restartingRow(t, c, isvc, "")

			input := buildTestInput(isvc, c, workload.ComponentEngine)
			input.DesiredSpec.PodSpec, input.DesiredSpec.WorkerPodSpec = spec, workerSpec
			var target *appsv1.ControllerRevision
			if !tc.noTarget {
				target = mintEngineRevision(t, c, isvc, spec, workerSpec)
				input.ObservedState.UpdateRevision = target.Name
				if tc.held {
					input.ObservedState.RetryBlocks = []workload.RetryBlock{{TargetRevision: target.Name, State: workload.RetryBlockHeld}}
				}
			}
			plan.Paused = tc.paused

			_, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], target, "gang member lost: 1 of 2 pods present")
			if errors.Is(err, query.ErrRevisionUnknown) != tc.noTarget || (!tc.noTarget && err != nil) {
				t.Fatalf("Restart error = %v, want unknown revision=%t", err, tc.noTarget)
			}

			wantHash, wantRevision := "", ""
			if target != nil {
				wantHash, wantRevision = query.RevisionOf(target).Hash(), target.Name
			}
			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			want := len(plan.Instances[0].Runners)
			if tc.noTarget {
				want = 0
			}
			if len(pods.Items) != want {
				t.Fatalf("pods: got %d want %d", len(pods.Items), want)
			}
			for _, pod := range pods.Items {
				if got := pod.Labels[query.LabelRevisionHash]; got != wantHash {
					t.Errorf("pod %s revision label = %q, want %q", pod.Name, got, wantHash)
				}
				if got := pod.Spec.Containers[0].Image; got != image {
					t.Errorf("pod %s image = %q, want the current template's %q", pod.Name, got, image)
				}
			}
			row := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
			if row == nil || row.Phase != v1beta1.OMENativeInstanceRestarting || row.RunningRevision != wantRevision {
				t.Fatalf("row = %+v, want Restarting recording %q", row, wantRevision)
			}
		})
	}
}

// A crash loop the running revision's ladder holds, on a single-pod
// Instance whose runner keeps dying after serving and coming back: the
// hold parks the row while the pod is down and names the loop while it serves.

// crashLoopWindow is the proven window of these stories: the stuck-pod
// grace with no minReadySeconds configured.
const crashLoopWindow = 90 * time.Second

// heldCrashLoop is such an Instance: an operation-free row on
// crashLoopRevision remembering its set's crash, and that set's pod, back
// up (Ready for readyFor) when serving, else parked in CrashLoopBackOff.
type heldCrashLoop struct {
	t          *testing.T
	isvc       *v1beta1.InferenceService
	c          client.Client
	clk        *clocktesting.FakeClock
	pod        *corev1.Pod
	plan       workload.ComponentPlan
	readySince metav1.Time
	crashedAt  metav1.Time
	warnings   []string
}

func newHeldCrashLoop(t *testing.T, phase v1beta1.OMENativeInstancePhase, serving bool, readyFor time.Duration) *heldCrashLoop {
	t.Helper()
	resetExpectations(t)
	now := time.Now().Truncate(time.Second)
	readySince := metav1.NewTime(now.Add(-time.Hour))
	crashedAt := metav1.NewTime(readySince.Add(20 * time.Minute))
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	pod := podAtIncarnation(isvc, 0, 1, serving, true /* serving gate */)
	pod.Spec.Containers[0].Name = constants.MainContainerName
	pod.CreationTimestamp = metav1.NewTime(readySince.Add(-5 * time.Minute))
	pod.Status.Phase = corev1.PodRunning
	exit := int32(1)
	crashed := &corev1.ContainerStateTerminated{
		Reason: "Error", ExitCode: exit,
		StartedAt:  metav1.NewTime(readySince.Add(5 * time.Minute)),
		FinishedAt: crashedAt,
	}
	if serving {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{runnerStatus(constants.MainContainerName, crashedAt.Add(time.Minute), crashed)}
		pod.Status.ContainerStatuses[0].Ready = true
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(now.Add(-readyFor)),
		})
	} else {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:                 constants.MainContainerName,
			RestartCount:         2,
			State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff", Message: "back-off restarting failed container"}},
			LastTerminationState: corev1.ContainerState{Terminated: crashed},
		}}
		down := metav1.NewTime(now.Add(-time.Minute))
		pod.Status.Conditions = append(pod.Status.Conditions,
			corev1.PodCondition{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: down},
			corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: down})
	}
	row := &ir.Status.InstanceStatuses[0]
	row.Phase = phase
	row.ReadySince = &readySince
	row.RunningRevision = crashLoopRevision
	row.LastFailure = &v1beta1.InstanceTermination{
		PodName: pod.Name, ContainerName: constants.MainContainerName, Reason: "Error", ExitCode: &exit,
		Message: "back-off restarting failed container",
		Time:    crashedAt,
	}
	c := newFakeClient(t, isvc, ir, pod)
	h := &heldCrashLoop{t: t, isvc: isvc, c: c, clk: clocktesting.NewFakeClock(now), pod: pod, readySince: readySince, crashedAt: crashedAt}
	h.plan = buildPlanSinglePodEngineForRestart(c, isvc)
	return h
}

// input is a pass's view of the row as persisted. held puts the running
// revision's ladder in Held, with the row's crash counted on it.
func (h *heldCrashLoop) input(held bool) workload.ReconcileInput {
	h.t.Helper()
	in := buildTestInput(h.isvc, h.c, workload.ComponentEngine)
	in.Clock = h.clk
	in.StuckPodGrace = crashLoopWindow
	in.ObservedState.UpdateRevision = crashLoopRevision
	in.ObservedState.CurrentRevision = crashLoopRevision
	in.DesiredSpec.PodSpec = &corev1.PodSpec{Containers: []corev1.Container{{Name: constants.MainContainerName, Image: "test:v1"}}}
	if held {
		first := metav1.NewTime(h.readySince.Add(10 * time.Minute))
		last := h.crashedAt
		in.ObservedState.RetryBlocks = []workload.RetryBlock{{
			TargetRevision: crashLoopRevision, State: workload.RetryBlockHeld, AttemptsStarted: 3,
			FirstFailureAt: &first, LastFailureAt: &last, Reason: "Error",
		}}
	}
	in.WarnInstanceFailed = func(idx int32, podName, reason string) {
		h.warnings = append(h.warnings, fmt.Sprintf("instance=%d pod=%s %s", idx, podName, reason))
	}
	return in
}

// pass runs the restart pass's selection and, when it selects the row,
// its Restart, returning whether the row was selected and whether the
// Restart reported done.
func (h *heldCrashLoop) pass(in workload.ReconcileInput) (selected, done bool) {
	h.t.Helper()
	needs, reason := ops.DetectRestartTriggerWithPods(in, h.plan, h.plan.Instances[0], []*corev1.Pod{h.pod})
	if !needs {
		return false, false
	}
	done, err := ops.Restart(context.Background(), workload.Deps{Client: h.c}, in, h.plan, h.plan.Instances[0], nil, reason)
	if err != nil {
		h.t.Fatalf("Restart: %v", err)
	}
	return true, done
}

func (h *heldCrashLoop) row() v1beta1.OMENativeInstanceStatus {
	h.t.Helper()
	rows := instanceStatusesOnIR(h.c, h.isvc, workload.ComponentEngine)
	if len(rows) != 1 {
		h.t.Fatalf("rows = %d, want 1", len(rows))
	}
	return rows[0]
}

// namesCrashLoop reports whether the row's failure record names the
// crash loop beside the kubelet's own message.
func namesCrashLoop(row v1beta1.OMENativeInstanceStatus) bool {
	return row.LastFailure != nil && strings.Contains(row.LastFailure.Message, "crash loop")
}

// A Failed row whose remembered failure is another generation's - the
// wedged replacement of a surge the ladder holds, recorded on the source
// row and since deleted - is no crash-loop park: its serving source does
// not return it to Ready, and the restart pass leaves the row alone.
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Failed/pod.deleted[target]/before
func TestRestart_ReplacementFailureOnTheSourceRowIsNoCrashLoopPark(t *testing.T) {
	h := newHeldCrashLoop(t, v1beta1.OMENativeInstanceFailed, true /* serving */, 30*time.Second)
	ir := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: h.isvc.Namespace, Name: irName(h.isvc, workload.ComponentEngine)}
	if err := h.c.Get(context.Background(), key, ir); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	ir.Status.InstanceStatuses[0].LastFailure.PodName = h.pod.Name + "-surge"
	ir.Status.InstanceStatuses[0].LastFailure.Reason = "ImagePullBackOff"
	if err := h.c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("record the replacement's failure on the source row: %v", err)
	}

	selected, _ := h.pass(h.input(true))
	if selected {
		t.Fatalf("the restart pass took a Failed row whose record names a pod outside its promoted set")
	}
	row := h.row()
	if row.Phase != v1beta1.OMENativeInstanceFailed || row.Operation != nil {
		t.Fatalf("row = %s with operation %+v, want Failed with none: a source serving beside its replacement's record stays Failed", row.Phase, row.Operation)
	}
}

// A held ladder parks nothing a serving set sits on: the row stays Ready
// naming the crash loop, no warning fires, and it is not selected again.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Held]/before
func TestRestart_HeldLadderKeepsAServingSetReadyAndNamesTheLoop(t *testing.T) {
	h := newHeldCrashLoop(t, v1beta1.OMENativeInstanceReady, true /* serving */, 30*time.Second)

	selected, done := h.pass(h.input(true))
	if !selected {
		t.Fatalf("the hold must take the row once, to name the crash loop on it")
	}
	row := h.row()
	if row.Phase != v1beta1.OMENativeInstanceReady {
		t.Fatalf("row reads %s while its only pod is Ready and serving; an Instance whose only pod serves is not Failed (warnings=%v)", row.Phase, h.warnings)
	}
	if !done {
		t.Fatalf("naming the loop leaves nothing in flight; got done=false")
	}
	if !namesCrashLoop(row) {
		t.Fatalf("the row must name the crash loop on its failure record; got %+v", row.LastFailure)
	}
	if row.ReadySince == nil || !row.ReadySince.Time.Equal(h.readySince.Time) {
		t.Fatalf("ReadySince must stay at the promotion the crash is measured from; got %v want %v", row.ReadySince, h.readySince)
	}
	if len(h.warnings) != 0 {
		t.Fatalf("no InstanceFailed warning while the set serves; got %v", h.warnings)
	}
	if selected, _ := h.pass(h.input(true)); selected {
		t.Fatalf("a named serving set must not be selected on every pass")
	}
}

// Once the set is out of serving the hold parks the row:
// Failed, no operation, the crash recorded, one warning naming the hold.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/gate.deny[Held]/before
func TestRestart_HeldLadderParksTheSetOnceItLeavesServing(t *testing.T) {
	h := newHeldCrashLoop(t, v1beta1.OMENativeInstanceReady, false /* down */, 0)

	selected, done := h.pass(h.input(true))
	if !selected {
		t.Fatalf("a held ladder must park a set that is down")
	}
	if done {
		t.Fatalf("a park is not a repair that finished; got done=true")
	}
	row := h.row()
	if row.Phase != v1beta1.OMENativeInstanceFailed || row.Operation != nil {
		t.Fatalf("row = %s with operation %+v, want Failed with none", row.Phase, row.Operation)
	}
	if row.LastFailure == nil || row.LastFailure.PodName != h.pod.Name {
		t.Fatalf("the park must record the crashed pod; got %+v", row.LastFailure)
	}
	if len(h.warnings) != 1 || !strings.Contains(h.warnings[0], "held after 3 failed attempts") {
		t.Fatalf("one InstanceFailed warning naming the hold; got %v", h.warnings)
	}
}

// A park whose only pod is Ready and serving returns to Ready, named under
// the hold and plain after a release, anchors kept; a down pod stays parked.
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Ready/gate.deny[Held]/before
func TestRestart_CrashLoopParkReturnsToReadyWhileItsSetServes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		held  bool
		named bool
	}{
		{name: "under the held ladder, naming the loop", held: true, named: true},
		{name: "after the hold is released, as plain Ready", held: false, named: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHeldCrashLoop(t, v1beta1.OMENativeInstanceFailed, true /* serving */, 30*time.Second)

			selected, done := h.pass(h.input(tc.held))
			if !selected {
				t.Fatalf("a crash-loop park whose only pod is Ready and serving must return to Ready; the restart pass left it Failed")
			}
			row := h.row()
			if row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil {
				t.Fatalf("row = %s with operation %+v, want Ready with none", row.Phase, row.Operation)
			}
			if !done {
				t.Fatalf("the unpark leaves nothing in flight; got done=false")
			}
			if named := namesCrashLoop(row); named != tc.named {
				t.Fatalf("names the crash loop = %v, want %v; record %+v", named, tc.named, row.LastFailure)
			}
			if row.ReadySince == nil || !row.ReadySince.Time.Equal(h.readySince.Time) {
				t.Fatalf("ReadySince must stay at the promotion; got %v want %v", row.ReadySince, h.readySince)
			}
			if row.LastFailure == nil || !row.LastFailure.Time.Equal(&h.crashedAt) {
				t.Fatalf("the failure record keeps its time; got %+v", row.LastFailure)
			}
			if len(h.warnings) != 0 {
				t.Fatalf("no InstanceFailed warning on the unpark; got %v", h.warnings)
			}
		})
	}
	t.Run("while the pod is down it stays parked", func(t *testing.T) {
		h := newHeldCrashLoop(t, v1beta1.OMENativeInstanceFailed, false /* down */, 0)
		if selected, _ := h.pass(h.input(true)); selected {
			t.Fatalf("a park whose pod is down is not selected")
		}
		if row := h.row(); row.Phase != v1beta1.OMENativeInstanceFailed {
			t.Fatalf("row = %s, want Failed", row.Phase)
		}
	})
}

// The naming leaves on its own: a set that holds Ready for the proven
// window, or a released hold, clears the note and leaves plain Ready.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/timer.minReady/before, instance/Ready/gate.deny[Held]/before
func TestRestart_ProvenSetClearsTheCrashLoopNote(t *testing.T) {
	for _, tc := range []struct {
		name    string
		held    bool
		advance time.Duration
	}{
		{name: "the set holds Ready for the window", held: true, advance: crashLoopWindow},
		{name: "the hold is released", held: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHeldCrashLoop(t, v1beta1.OMENativeInstanceReady, true /* serving */, 30*time.Second)
			if selected, _ := h.pass(h.input(true)); !selected {
				t.Fatalf("the hold must take the row once, to name the crash loop on it")
			}
			if row := h.row(); row.Phase != v1beta1.OMENativeInstanceReady || !namesCrashLoop(row) {
				t.Fatalf("row = %s record %+v, want Ready naming the crash loop", row.Phase, row.LastFailure)
			}

			h.clk.Step(tc.advance)
			selected, done := h.pass(h.input(tc.held))
			if !selected || !done {
				t.Fatalf("the stale note must be cleared in one pass; selected=%v done=%v", selected, done)
			}
			row := h.row()
			if row.Phase != v1beta1.OMENativeInstanceReady || namesCrashLoop(row) {
				t.Fatalf("row = %s record %+v, want plain Ready with the note cleared", row.Phase, row.LastFailure)
			}
			if row.LastFailure == nil || row.LastFailure.Message != "back-off restarting failed container" {
				t.Fatalf("the kubelet's own message stays as history; got %+v", row.LastFailure)
			}
			if len(h.warnings) != 0 {
				t.Fatalf("no InstanceFailed warning; got %v", h.warnings)
			}
			if tc.held {
				// Proven under the hold, the row is left alone; after a
				// release the running revision's ladder reads the row
				// afresh, which is its own story.
				if selected, _ := h.pass(h.input(true)); selected {
					t.Fatalf("a plain Ready row under the hold is not selected")
				}
			}
		})
	}
}

// A crash-loop episode is status truth about the set the row holds and
// opens nothing, so no roll target takes it from the restart pass: a park
// whose set serves again returns to Ready under a corrected target as it
// does under its own, while a park whose set is down is the roll's.
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Failed/spec.revision/before
func TestRepairYieldsToTarget_CrashLoopEpisodeFollowsItsSet(t *testing.T) {
	corrected := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-0000next", Namespace: "prod"}}
	for _, tc := range []struct {
		name    string
		serving bool
		want    bool
	}{
		{name: "a park whose set serves again is unparked under the corrected target", serving: true, want: false},
		{name: "a park whose set is down is left to the roll", serving: false, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHeldCrashLoop(t, v1beta1.OMENativeInstanceFailed, tc.serving, 30*time.Second)
			in := h.input(true)
			in.ObservedState.UpdateRevision = corrected.Name
			if got := ops.RepairYieldsToTarget(in, h.plan, h.plan.Instances[0], corrected, []*corev1.Pod{h.pod}); got != tc.want {
				t.Fatalf("RepairYieldsToTarget = %v, want %v", got, tc.want)
			}
		})
	}
}

// A single-pod Instance the roll promoted onto the update revision while
// the Component's current revision is still the one before it: the
// pushed set is this row's workload, so its crash loop is read against
// the revision the row runs, not against the current revision the roll
// has yet to land, and the running revision's ladder rebuilds it as its
// next attempt exactly as it rebuilds a gang.

const pushedCrashLoopPreviousRevision = "llama-70b-engine-previous0"

// pushedCrashLoop is such an Instance: an operation-free Ready row on
// crashLoopRevision, the update revision, whose only pod carries that
// revision, crashed inside the crash window and sits parked in
// CrashLoopBackOff past the stuck-pod grace, while the current revision
// is still the previous one. The retry ladder is kept as the adapter
// persists it, so a pass reads what the pass before it wrote.
type pushedCrashLoop struct {
	t      *testing.T
	isvc   *v1beta1.InferenceService
	c      client.Client
	clk    *clocktesting.FakeClock
	pod    *corev1.Pod
	plan   workload.ComponentPlan
	blocks []workload.RetryBlock
	wake   *workload.PassWake
	// readySince is when the row entered Ready and crashedAt when its
	// promoted pod's runner last died.
	readySince metav1.Time
	crashedAt  metav1.Time
}

func newPushedCrashLoop(t *testing.T, policy workload.RestartPolicy) *pushedCrashLoop {
	t.Helper()
	resetExpectations(t)
	now := time.Now().Truncate(time.Second)
	readySince := metav1.NewTime(now.Add(-time.Minute))
	crashedAt := metav1.NewTime(readySince.Add(20 * time.Second))
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	pod := podAtIncarnation(isvc, 0, 1, false /* ready */, false /* serving */)
	pod.Spec.Containers[0].Name = constants.MainContainerName
	pod.CreationTimestamp = metav1.NewTime(readySince.Add(-5 * time.Minute))
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:         constants.MainContainerName,
		RestartCount: 1,
		State:        corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff", Message: "back-off restarting failed container"}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Reason: "Error", ExitCode: 1,
			StartedAt:  pod.CreationTimestamp,
			FinishedAt: crashedAt,
		}},
	}}
	pod.Status.Conditions = append(pod.Status.Conditions,
		corev1.PodCondition{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: crashedAt},
		corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: crashedAt})
	row := &ir.Status.InstanceStatuses[0]
	row.ReadySince = &readySince
	row.RunningRevision = crashLoopRevision
	c := newFakeClient(t, isvc, ir, pod)
	h := &pushedCrashLoop{t: t, isvc: isvc, c: c, clk: clocktesting.NewFakeClock(now), pod: pod, readySince: readySince, crashedAt: crashedAt}
	h.plan = buildPlanSinglePodEngineForRestart(c, isvc)
	h.plan.RestartPolicy = policy
	return h
}

// input is a pass's view of the row and the ladder as persisted.
func (h *pushedCrashLoop) input() workload.ReconcileInput {
	h.t.Helper()
	in := buildTestInput(h.isvc, h.c, workload.ComponentEngine)
	in.Clock = h.clk
	in.StuckPodGrace = crashLoopWindow
	in.ObservedState.UpdateRevision = crashLoopRevision
	in.ObservedState.CurrentRevision = pushedCrashLoopPreviousRevision
	in.ObservedState.RetryBlocks = append([]workload.RetryBlock(nil), h.blocks...)
	in.DesiredSpec.PodSpec = &corev1.PodSpec{Containers: []corev1.Container{{Name: constants.MainContainerName, Image: "test:v1"}}}
	in.UpdateRetryPolicy = &workload.RetryPolicy{MaxAttempts: 3, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
	retryBlockStore(&in, &h.blocks)
	h.wake = &workload.PassWake{}
	in.PassWake = h.wake
	return in
}

// retryBlockStore wires in's retry-block writer to blocks, a test's
// persisted records: a write that persists adds or updates the revision's
// record, one that removes drops it, and any other leaves blocks as it is.
func retryBlockStore(in *workload.ReconcileInput, blocks *[]workload.RetryBlock) {
	in.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		for i := range *blocks {
			if (*blocks)[i].TargetRevision != rev {
				continue
			}
			if mutate(&(*blocks)[i]) == workload.RetryBlockRemove {
				*blocks = append((*blocks)[:i], (*blocks)[i+1:]...)
			}
			return nil
		}
		block := workload.RetryBlock{TargetRevision: rev}
		if mutate(&block) == workload.RetryBlockPersist {
			*blocks = append(*blocks, block)
		}
		return nil
	}
}

// pass runs the restart pass's selection and, when it selects the row,
// its Restart, returning whether the row was selected and whether the
// Restart reported done.
func (h *pushedCrashLoop) pass() (selected, done bool) {
	h.t.Helper()
	in := h.input()
	needs, reason := ops.DetectRestartTriggerWithPods(in, h.plan, h.plan.Instances[0], []*corev1.Pod{h.pod})
	if !needs {
		return false, false
	}
	done, err := ops.Restart(context.Background(), workload.Deps{Client: h.c}, in, h.plan, h.plan.Instances[0], nil, reason)
	if err != nil {
		h.t.Fatalf("Restart: %v", err)
	}
	return true, done
}

func (h *pushedCrashLoop) row() v1beta1.OMENativeInstanceStatus {
	h.t.Helper()
	rows := instanceStatusesOnIR(h.c, h.isvc, workload.ComponentEngine)
	if len(rows) != 1 {
		h.t.Fatalf("rows = %d, want 1", len(rows))
	}
	return rows[0]
}

// ladder is the pushed revision's retry block as persisted, nil when
// nothing has been counted on it.
func (h *pushedCrashLoop) ladder() *workload.RetryBlock {
	return workload.FindRetryBlock(h.blocks, crashLoopRevision)
}

// The crash of a pushed single-pod set is counted once at its first
// sighting and remembered on the row, the rebuild waits for the ladder's
// backoff with the pass told when to come back, and once the backoff is
// due the wedged set is rebuilt as the ladder's next attempt: a Restart
// at a bumped incarnation with the attempt started on the ladder. The
// single-pod default policy and the gang default read alike, so the
// ladder holds after the same number of attempts whatever the Instance's
// shape.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/pod.containerRestart/before
func TestRestart_PushedSinglePodCrashLoopIsTheLaddersNextAttempt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy workload.RestartPolicy
	}{
		{name: "under restart policy None, the single-pod default", policy: workload.RestartPolicyNone},
		{name: "under RecreateInstanceOnPodRestart, the gang default", policy: workload.RestartPolicyRecreateInstance},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newPushedCrashLoop(t, tc.policy)

			selected, done := h.pass()
			if !selected {
				t.Fatalf("the first sighting of the crash must select the row to count it on the ladder")
			}
			if done {
				t.Fatalf("counting the crash leaves the rebuild to the ladder's backoff; got done=true")
			}
			row := h.row()
			if row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil || row.Incarnation != 1 {
				t.Fatalf("row = %s incarnation %d operation %+v; the ladder paces the rebuild, nothing opens at the first sighting", row.Phase, row.Incarnation, row.Operation)
			}
			if row.LastFailure == nil || row.LastFailure.PodName != h.pod.Name {
				t.Fatalf("the crash must be remembered on the row; got %+v", row.LastFailure)
			}
			if b := h.ladder(); b == nil || b.State != workload.RetryBlockBackoff || b.AttemptsStarted != 1 {
				t.Fatalf("the crash must count as the pushed revision's first failed attempt; got %+v", b)
			}

			h.clk.Step(10 * time.Second)
			if selected, _ := h.pass(); selected {
				t.Fatalf("the rebuild must wait for the ladder's backoff")
			}
			if wait := h.wake.Pending(); wait <= 0 || wait > 10*time.Second {
				t.Fatalf("the pass must come back when the backoff is due; got wake %v", wait)
			}

			h.clk.Step(10 * time.Second)
			if rev := ops.RestartOpensLadderAttempt(h.input(), h.plan, h.plan.Instances[0], []*corev1.Pod{h.pod}); rev != crashLoopRevision {
				t.Fatalf("the rebuild of the pushed set is the ladder's attempt at %s; got %q", crashLoopRevision, rev)
			}
			selected, done = h.pass()
			if !selected {
				t.Fatalf("the backoff is due and the pushed pod is wedged on the revision the row runs: the rebuild must open")
			}
			if done {
				t.Fatalf("a rebuild that just opened is in flight; got done=true")
			}
			row = h.row()
			if row.Phase != v1beta1.OMENativeInstanceRestarting || row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationRestart || row.Incarnation != 2 {
				t.Fatalf("row = %s incarnation %d operation %+v, want Restarting at the bumped incarnation", row.Phase, row.Incarnation, row.Operation)
			}
			if b := h.ladder(); b == nil || b.State != workload.RetryBlockRetryInProgress || b.AttemptsStarted != 1 {
				t.Fatalf("the rebuild must be started as the ladder's attempt; got %+v", b)
			}
		})
	}
}

// A Failed gang whose pods are a superseded revision's leftovers: the set
// a withdrawn push left behind once the roll was pinned back to the
// revision the row still records as running. Those pods are the update
// pass's wreckage cleanup's until they are gone and the row is then the
// Create pass's fresh start, so while the cleanup's deletes land one at
// a time and the set reads as one of two, the lost-member reading is not
// a repair the planner opens: the row yields to the passes that rebuild
// it at the target. A member lost from the row's own set is repaired as
// before, and a pause, which withholds the cleanup, leaves the repair
// standing.
//
// Cells: instance/Failed/pod.deleted[source]/before, instance/Failed/pod.terminating[source]/before
func TestRepairYieldsToTarget_LeavesASupersededGangSetToItsCleanup(t *testing.T) {
	const (
		running   = "llama-70b-engine-" + testRevisionHash
		withdrawn = "llama-70b-engine-withdrawn"
	)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: running, Namespace: "prod"}}
	inst := workload.InstancePlan{Index: 0, Incarnation: 2, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	gangPod := func(name, rev string, terminating bool) *corev1.Pod {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "prod", Labels: map[string]string{query.LabelRevisionHash: query.RevisionHashFromControllerRevisionName(rev)}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		if terminating {
			now := metav1.NewTime(time.Now())
			pod.DeletionTimestamp = &now
		}
		return pod
	}
	for _, tc := range []struct {
		name         string
		pods         []*corev1.Pod
		paused       bool
		wantTrigger  bool
		wantSelected bool
	}{
		{name: "both leftovers alive", pods: []*corev1.Pod{gangPod("leader", withdrawn, false), gangPod("worker", withdrawn, false)}},
		{name: "the leader gone and the worker terminating", pods: []*corev1.Pod{gangPod("worker", withdrawn, true)}, wantTrigger: true},
		{name: "the leader gone and the worker still alive", pods: []*corev1.Pod{gangPod("worker", withdrawn, false)}, wantTrigger: true},
		{name: "both leftovers gone", pods: nil},
		{name: "a member of the row's own set lost", pods: []*corev1.Pod{gangPod("worker", running, false)}, wantTrigger: true, wantSelected: true},
		{name: "paused, the cleanup withheld", pods: []*corev1.Pod{gangPod("worker", withdrawn, false)}, paused: true, wantTrigger: true, wantSelected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := workload.ReconcileInput{ObservedState: workload.WorkloadObservedState{
				InstanceStatuses: []workload.InstanceStatus{{
					Index: 0, Incarnation: 2, Phase: workload.InstancePhaseFailed, RunningRevision: running,
					LastFailure: &workload.InstanceTermination{PodName: "leader", ContainerName: constants.MainContainerName, Reason: "ErrImagePull"},
				}},
				UpdateRevision: withdrawn,
			}}
			plan := workload.ComponentPlan{Component: workload.ComponentEngine, RestartPolicy: workload.RestartPolicyRecreateInstance, Paused: tc.paused}
			needs, reason := ops.DetectRestartTriggerWithPods(input, plan, inst, tc.pods)
			if needs != tc.wantTrigger {
				t.Fatalf("lost-member trigger = %v (reason %q), want %v", needs, reason, tc.wantTrigger)
			}
			if needs && !strings.Contains(reason, "gang member lost") {
				t.Fatalf("reason must name the loss; got %q", reason)
			}
			selected := needs && !ops.RepairYieldsToTarget(input, plan, inst, target, tc.pods)
			if selected != tc.wantSelected {
				t.Fatalf("repair selected = %v, want %v (trigger %v, reason %q)", selected, tc.wantSelected, needs, reason)
			}
		})
	}
}

// TestLadderAttemptRebuilds_NamesTheRestartThatIsTheAttempt pins the
// Restarting half of the reading: a Restart rendering the revision whose
// block is RetryInProgress is the ladder's attempt under way and is named
// as such; one at another revision, or under a block in any other state,
// is not the attempt's.
func TestLadderAttemptRebuilds_NamesTheRestartThatIsTheAttempt(t *testing.T) {
	const rev = "llama-70b-engine-" + testRevisionHash
	inst := workload.InstancePlan{Index: 0, Incarnation: 2, Runners: []workload.RunnerPlan{{Name: "default", Size: 1}}}
	restarting := func(running string) workload.InstanceStatus {
		return workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseRestarting, RunningRevision: running,
			Operation: &workload.InstanceOperation{Type: workload.InstanceOperationRestart, Step: workload.RestartStepDrain}}
	}
	cases := []struct {
		name  string
		row   workload.InstanceStatus
		state workload.RetryBlockState
		want  bool
	}{
		{name: "a Restart at the revision under RetryInProgress is the attempt", row: restarting(rev), state: workload.RetryBlockRetryInProgress, want: true},
		{name: "a Restart at the revision under Backoff is not the attempt yet", row: restarting(rev), state: workload.RetryBlockBackoff, want: false},
		{name: "a Restart at the revision under Held rebuilds nothing of the ladder's", row: restarting(rev), state: workload.RetryBlockHeld, want: false},
		{name: "a Restart at another revision is another ladder's", row: restarting("llama-70b-engine-0000next"), state: workload.RetryBlockRetryInProgress, want: false},
		{name: "a Restart with no block is the policy's plain rebuild", row: restarting(rev), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := workload.ReconcileInput{}
			input.ObservedState.InstanceStatuses = []workload.InstanceStatus{tc.row}
			if tc.state != "" {
				input.ObservedState.RetryBlocks = []workload.RetryBlock{{TargetRevision: rev, State: tc.state}}
			}
			plan := workload.ComponentPlan{Component: workload.ComponentEngine, RestartPolicy: workload.RestartPolicyRecreateInstance}
			if got := ops.LadderAttemptRebuilds(input, plan, inst, rev, nil); got != tc.want {
				t.Fatalf("LadderAttemptRebuilds = %v, want %v", got, tc.want)
			}
		})
	}
}

// setPodConditionAt writes one pod condition, replacing any of its type.
func setPodConditionAt(pod *corev1.Pod, kind corev1.PodConditionType, status corev1.ConditionStatus, at metav1.Time) {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == kind {
			pod.Status.Conditions[i].Status = status
			pod.Status.Conditions[i].LastTransitionTime = at
			return
		}
	}
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: kind, Status: status, LastTransitionTime: at})
}

// markUnreadyAfterServing takes a promoted pod out of rotation the way the
// kubelet reports a failing readiness probe: Running, its runner's status
// not ready, ContainersReady and Ready False since the given instant.
func markUnreadyAfterServing(pod *corev1.Pod, since time.Time) {
	pod.Status.Phase = corev1.PodRunning
	if len(pod.Status.ContainerStatuses) == 0 {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  constants.MainContainerName,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
	}
	for i := range pod.Status.ContainerStatuses {
		pod.Status.ContainerStatuses[i].Ready = false
	}
	at := metav1.NewTime(since)
	setPodConditionAt(pod, corev1.ContainersReady, corev1.ConditionFalse, at)
	setPodConditionAt(pod, corev1.PodReady, corev1.ConditionFalse, at)
}

// unreadyAfterServingInput wires a Ready, operation-free row on
// crashLoopRevision whose promoted pod stopped passing readiness
// unreadyFor ago, under the named restart policy and a one-minute
// stuck-pod grace.
func unreadyAfterServingInput(t *testing.T, policy workload.RestartPolicy, unreadyFor time.Duration) (workload.ReconcileInput, workload.ComponentPlan, *corev1.Pod) {
	t.Helper()
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].RunningRevision = crashLoopRevision
	pod := podForInstance(isvc, 0, true /* ready */, true /* serving */)
	pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour))
	markUnreadyAfterServing(pod, time.Now().Add(-unreadyFor))
	c := newFakeClient(t, isvc, ir, pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.StuckPodGrace = time.Minute
	input.ObservedState.CurrentRevision = crashLoopRevision
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	plan.RestartPolicy = policy
	return input, plan, pod
}

// restartPolicies are the restart policies a row is read under.
var restartPolicies = []workload.RestartPolicy{workload.RestartPolicyNone, workload.RestartPolicyRecreateInstance}

// requireNoRepairOpens asserts the restart pass leaves the plan's one
// Instance alone: no trigger, nothing counted against the repair batch or
// put to the budget, and no attempt charged to a ladder.
func requireNoRepairOpens(t *testing.T, input workload.ReconcileInput, plan workload.ComponentPlan, pods []*corev1.Pod) {
	t.Helper()
	inst := plan.Instances[0]
	if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, inst, pods); needs {
		t.Fatalf("no policy rebuilds a pod that runs but fails readiness; got reason %q", reason)
	}
	if ops.RestartOpensRepair(input, plan, inst, pods) || ops.RestartOpensUnavailability(input, plan, inst, pods) {
		t.Fatal("nothing opens on the row, so nothing is counted against the repair batch or put to the budget")
	}
	if rev := ops.RestartOpensLadderAttempt(input, plan, inst, pods); rev != "" {
		t.Fatalf("no attempt is charged to a ladder; got %q", rev)
	}
}

// An idle row — Ready, no operation, no crash of its promoted set counted
// on a ladder — whose pod runs but has failed readiness past the
// stuck-pod grace is dark and left alone under every policy: readiness is
// the runtime's own out-of-rotation signal, and RecreateInstanceOnPodRestart
// answers a runner restart, which did not happen. The set reads as
// serving nothing for the budgets, nothing opens or is charged, and only
// a roll replaces the pod.
//
// Cells: instance/Ready/pod.runningNotReady[source]/before, instance/Ready/timer.stuckPodGrace/before
func TestDetectRestartTrigger_IdleRowUnreadyPastGraceIsDarkAndRebuiltByNoPolicy(t *testing.T) {
	for _, policy := range restartPolicies {
		t.Run(string(policy), func(t *testing.T) {
			input, plan, pod := unreadyAfterServingInput(t, policy, 2*time.Hour)
			pods := []*corev1.Pod{pod}
			if !evidence.PodSetServesNothing(pods, input.Now(), input.StuckPodGrace) {
				t.Fatal("a pod unready past the grace is dark: its set serves nothing")
			}
			requireNoRepairOpens(t, input, plan, pods)
		})
	}
}

// A gang reads the same way under RecreateInstanceOnPodRestart, its
// default: a leader or a worker that runs but has failed readiness past
// the grace beside a serving peer opens no repair.
//
// Cells: instance/Ready/pod.runningNotReady[source]/before
func TestDetectRestartTrigger_IdleGangMemberUnreadyPastGraceOpensNoRepair(t *testing.T) {
	for _, dark := range []string{"leader", "worker"} {
		t.Run(dark, func(t *testing.T) {
			resetExpectations(t)
			isvc := minimalISVC("llama-70b", "prod", 1)
			ir := seedReadyInstance(isvc, 0, 2)
			ir.Status.InstanceStatuses[0].RunningRevision = crashLoopRevision
			objs := []client.Object{isvc, ir}
			var pods []*corev1.Pod
			for _, runner := range []string{"leader", "worker"} {
				pod := gangPod(isvc, 0, runner, 0, 2, true /* ready */, true /* serving */)
				pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour))
				pod.Status.Phase = corev1.PodRunning
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name: constants.MainContainerName, Ready: true,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}
				if runner == dark {
					markUnreadyAfterServing(pod, time.Now().Add(-2*time.Hour))
				}
				pods = append(pods, pod)
				objs = append(objs, pod)
			}
			c := newFakeClient(t, objs...)
			input := buildTestInput(isvc, c, workload.ComponentEngine)
			input.StuckPodGrace = time.Minute
			input.ObservedState.CurrentRevision = crashLoopRevision
			requireNoRepairOpens(t, input, buildPlanGangEngine(workload.RestartPolicyRecreateInstance), pods)
		})
	}
}

// Inside the grace nothing changes: a readiness failure the probe may
// still recover from opens no repair under either policy.
//
// Cells: instance/Ready/pod.containersNotReady[source]/before
func TestDetectRestartTrigger_UnreadyInsideGraceStaysSilent(t *testing.T) {
	for _, policy := range []workload.RestartPolicy{workload.RestartPolicyNone, workload.RestartPolicyRecreateInstance} {
		t.Run(string(policy), func(t *testing.T) {
			input, plan, pod := unreadyAfterServingInput(t, policy, 10*time.Second)
			if needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod}); needs {
				t.Fatalf("a readiness failure inside the grace must not trigger; got reason %q", reason)
			}
		})
	}
}

// newPushedUnreadyAfterCrash is newPushedCrashLoop with the pushed pod
// running again after two crashes inside the crash window, the serving
// gate True from its promotion and its containers unready since the last
// restart for longer than the stuck-pod grace: the promoted set came up
// and went dark.
func newPushedUnreadyAfterCrash(t *testing.T, policy workload.RestartPolicy) *pushedCrashLoop {
	t.Helper()
	h := newPushedCrashLoop(t, policy)
	cs := &h.pod.Status.ContainerStatuses[0]
	cs.RestartCount = 2
	// The run that crashed last had itself started after Ready: the set's
	// second crash, which reads as a loop.
	cs.LastTerminationState.Terminated.StartedAt = metav1.NewTime(h.readySince.Add(10 * time.Second))
	runAgain := metav1.NewTime(h.crashedAt.Add(5 * time.Second))
	cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: runAgain}}
	setPodConditionAt(h.pod, query.ServingConditionType, corev1.ConditionTrue, h.readySince)
	markUnreadyAfterServing(h.pod, runAgain.Time)
	if err := h.c.Status().Update(context.Background(), h.pod); err != nil {
		t.Fatalf("update the pushed pod's status: %v", err)
	}
	// The grace is measured from the containers' last transition out of
	// ready, so the pass that reads the set dark comes this much later.
	h.clk.Step(crashLoopWindow)
	return h
}

// The pushed set is the ladder's attempt at the revision the row runs,
// and a set that came up after its crash and then went dark is that
// attempt's failure: under RecreateInstanceOnPodRestart the restart pass
// reads the unready pod as the wedge, counts the crash on the pushed
// revision's ladder, and once the backoff is due rebuilds the set as the
// ladder's next attempt. Under None no repair answers a pod that runs but
// fails readiness, so nothing is counted: the row remembers the crash and
// the dark set is left to the roll.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/pod.runningNotReady[source]/before
func TestRestart_PushedSetDarkAfterItsCrashIsTheLaddersWedge(t *testing.T) {
	t.Run("under RecreateInstanceOnPodRestart the rebuild is the ladder's next attempt", func(t *testing.T) {
		h := newPushedUnreadyAfterCrash(t, workload.RestartPolicyRecreateInstance)
		pods := []*corev1.Pod{h.pod}
		needs, reason := ops.DetectRestartTriggerWithPods(h.input(), h.plan, h.plan.Instances[0], pods)
		if !needs || !strings.Contains(reason, h.pod.Name) || !strings.Contains(reason, evidence.ReasonContainersNotReady) {
			t.Fatalf("the dark pushed set is the row's wedge, named by the kubelet's reason; got needs=%v reason %q", needs, reason)
		}
		if selected, done := h.pass(); !selected || done {
			t.Fatalf("the first sighting counts the crash and leaves the rebuild to the backoff; got selected=%v done=%v", selected, done)
		}
		if row := h.row(); row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil || row.LastFailure == nil {
			t.Fatalf("row = %+v, want Ready with the crash remembered and nothing open", row)
		}
		if b := h.ladder(); b == nil || b.State != workload.RetryBlockBackoff || b.AttemptsStarted != 1 {
			t.Fatalf("the crash must count as the pushed revision's failed attempt; got %+v", b)
		}

		h.clk.Step(20 * time.Second)
		if rev := ops.RestartOpensLadderAttempt(h.input(), h.plan, h.plan.Instances[0], pods); rev != crashLoopRevision {
			t.Fatalf("the rebuild is the ladder's attempt at %s; got %q", crashLoopRevision, rev)
		}
		if selected, done := h.pass(); !selected || done {
			t.Fatalf("the backoff is due, so the rebuild must open; got selected=%v done=%v", selected, done)
		}
		if row := h.row(); row.Phase != v1beta1.OMENativeInstanceRestarting || row.Incarnation != 2 {
			t.Fatalf("row = %s incarnation %d, want Restarting at the bumped incarnation", row.Phase, row.Incarnation)
		}
		if b := h.ladder(); b == nil || b.State != workload.RetryBlockRetryInProgress {
			t.Fatalf("the rebuild must be started as the ladder's attempt; got %+v", b)
		}
	})
	t.Run("under None nothing counts and the dark set is left to the roll", func(t *testing.T) {
		h := newPushedUnreadyAfterCrash(t, workload.RestartPolicyNone)
		pods := []*corev1.Pod{h.pod}
		if selected, done := h.pass(); !selected || done {
			t.Fatalf("the first sighting remembers the crash on the row; got selected=%v done=%v", selected, done)
		}
		if row := h.row(); row.LastFailure == nil || row.LastFailure.PodName != h.pod.Name {
			t.Fatalf("the row must remember the crash; got %+v", row.LastFailure)
		}
		if b := h.ladder(); b != nil {
			t.Fatalf("no repair answers a pod that runs under None, so the crash spends no attempt; got %+v", b)
		}

		h.clk.Step(20 * time.Second)
		if rev := ops.RestartOpensLadderAttempt(h.input(), h.plan, h.plan.Instances[0], pods); rev != "" {
			t.Fatalf("None rebuilds nothing for a pod that runs; got a ladder attempt at %q", rev)
		}
		if selected, _ := h.pass(); selected {
			t.Fatal("None rebuilds nothing for a pod that runs but fails readiness")
		}
		if row := h.row(); row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil || row.Incarnation != 1 {
			t.Fatalf("row = %+v, want the row left Ready on its pod", row)
		}
	})
}

// A gang whose roll attempt parked after its disposition loses a member:
// the lost-member trigger reads the parked attempt as it reads a Failed
// row with none, and the repair is the roll's to take once it may start.
//
// Cells: instance/Failed/pod.deleted[source]/before
func TestDetectRestartTrigger_ParkedAttemptDoesNotOwnALostMember(t *testing.T) {
	const running = "llama-70b-engine-" + testRevisionHash
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-pushed", Namespace: "prod"}}
	inst := workload.InstancePlan{Index: 0, Incarnation: 2, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	worker := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "prod", Labels: map[string]string{query.LabelRevisionHash: query.RevisionHashFromControllerRevisionName(target.Name)}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	for _, phase := range []workload.InstancePhase{workload.InstancePhaseFailed, workload.InstancePhaseUpdating} {
		t.Run(string(phase), func(t *testing.T) {
			input := workload.ReconcileInput{ObservedState: workload.WorkloadObservedState{
				InstanceStatuses: []workload.InstanceStatus{{
					Index: 0, Incarnation: 2, Phase: phase, RunningRevision: running, TargetRevision: target.Name, PodCount: 2,
					Operation: &workload.InstanceOperation{
						Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepParked, TargetRevision: target.Name,
						Waiting: string(workload.RolloutHoldGateRetryBlock),
					},
					LastFailure: &workload.InstanceTermination{PodName: "leader", ContainerName: constants.MainContainerName, Reason: "CrashLoopBackOff"},
				}},
				UpdateRevision: target.Name,
			}}
			plan := workload.ComponentPlan{Component: workload.ComponentEngine, RestartPolicy: workload.RestartPolicyRecreateInstance}
			needs, reason := ops.DetectRestartTriggerWithPods(input, plan, inst, []*corev1.Pod{worker})
			if !needs || !strings.Contains(reason, "gang member lost") {
				t.Fatalf("lost-member trigger = %v (reason %q), want it to fire over a parked attempt", needs, reason)
			}
			if !ops.RepairYieldsToTarget(input, plan, inst, target, []*corev1.Pod{worker}) {
				t.Fatalf("the repair of a row off a target the roll may start on is the roll's")
			}
		})
	}
}

// A parked repair issues no pod write; the one write its re-arm makes is
// the owner status, and a refusal of it that the adapter does not retry -
// a 422 or a shed 429 - leaves the pass through the error path with the
// row as it was: still Failed with the spent Restart at its incarnation,
// the wedged pod untouched. The next pass re-derives the same re-arm.
//
// Cells: instance/Failed/Repair/api.invalid/before, instance/Failed/Repair/api.throttled[TooManyRequests]/before, instance/Failed/Repair/api.throttled[ServiceUnavailable]/before
func TestSpentRepair_RefusedStatusWriteLeavesTheRowParked(t *testing.T) {
	for name, refusal := range map[string]error{
		"invalid":             apierrors.NewInvalid(v1beta1.SchemeGroupVersion.WithKind("InferenceReplica").GroupKind(), "llama-70b-engine", nil),
		"too many requests":   apierrors.NewTooManyRequests("the server is shedding load", 30),
		"service unavailable": apierrors.NewServiceUnavailable("the server is currently unable to handle the request"),
	} {
		t.Run(name, func(t *testing.T) {
			now := time.Now()
			input, plan, pod, c, isvc := spentRepairFixture(t, now, 0, 2*time.Minute, retryLadder(3, time.Minute))
			needs, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{pod})
			if !needs {
				t.Fatalf("restart trigger: got false, want the re-arm now that the ladder is due")
			}
			input.MutateInstance = func(context.Context, int32, func(*workload.InstanceStatus) bool) error { return refusal }

			done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, reason)
			if done || err == nil {
				t.Fatalf("Restart: (done=%v, err=%v), want the refused status write returned as the pass error", done, err)
			}
			s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
			if s == nil || s.Phase != v1beta1.OMENativeInstanceFailed || s.Incarnation != 2 ||
				s.Operation == nil || s.Operation.Type != v1beta1.InstanceOperationRestart || s.Operation.RetryCount != 0 {
				t.Fatalf("row = %+v, want the parked repair as it was: Failed at incarnation 2 with the spent Restart", s)
			}
			stored := &corev1.Pod{}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), stored); err != nil || stored.DeletionTimestamp != nil {
				t.Fatalf("pod: (err=%v, deleting=%v), want the wedged pod untouched by a re-arm whose stamp never landed", err, stored.DeletionTimestamp != nil)
			}
		})
	}
}

// TestRestart_RebuildsTheRevisionTheLostPodsRan: a repair rebuilds the
// revision the lost pods ran, read from their labels while one is still
// visible and recorded on the row before the drain deletes them, whatever
// revision the row names. The row can name another: a repair that followed
// a pushed revision stamped it, and the rollback's recreate onto the earlier
// revision writes the row only at promote, which its parked attempt never
// reached. A gang parked on the rollback target that loses a member while
// that target is held, or while the Component is paused, is therefore
// rebuilt on the rollback target, never on the pushed revision the row
// names. A row that records the revision the Component serves keeps it
// whatever set was lost: a parked attempt at a held target returns there. A
// lost set that ran the recorded revision changes nothing, a roll target
// the rebuild may follow is followed, and with no pod left to read the
// recorded revision is rebuilt.
//
// Cells: instance/Restart/Drain/spec.revision/before, instance/Failed/Parked/pod.deleted[source]/before
func TestRestart_RebuildsTheRevisionTheLostPodsRan(t *testing.T) {
	const (
		pushedImage   = "registry.example.com/runtime:v2"
		rollbackImage = "registry.example.com/runtime:v1"
		nextImage     = "registry.example.com/runtime:v3"
		recorded      = "recorded"
		rollback      = "rollback"
		next          = "next"
	)
	cases := []struct {
		name string
		// podsRan names the revision the surviving leader carries; "" seeds
		// no pod at all.
		podsRan string
		held    bool
		paused  bool
		// open rolls the Component on to a third revision the roll may start on.
		open bool
		// current makes the recorded revision the one the Component serves.
		current bool
		want    string
	}{
		{name: "lost set ran the rollback target the ladder holds", podsRan: rollback, held: true, want: rollback},
		{name: "lost set ran the rollback target under a pause", podsRan: rollback, paused: true, want: rollback},
		{name: "lost set ran the revision the row records", podsRan: recorded, held: true, want: recorded},
		{name: "row records the revision the Component serves", podsRan: rollback, held: true, current: true, want: recorded},
		{name: "roll target the rebuild follows", podsRan: rollback, open: true, want: next},
		{name: "no pod left to read", held: true, want: recorded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resetExpectations(t)
			isvc := minimalISVC("llama-70b", "prod", 1)
			spec := func(image string) *corev1.PodSpec {
				return &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}}
			}
			revisions := map[string]*appsv1.ControllerRevision{
				recorded: storedRevision(t, isvc, "llama-70b-engine-0000pushed", spec(pushedImage), spec(pushedImage)),
				rollback: storedRevision(t, isvc, "llama-70b-engine-000rollbck", spec(rollbackImage), spec(rollbackImage)),
				next:     storedRevision(t, isvc, "llama-70b-engine-00000next", spec(nextImage), spec(nextImage)),
			}
			images := map[string]string{recorded: pushedImage, rollback: rollbackImage, next: nextImage}
			target, targetImage := revisions[rollback], rollbackImage
			if tc.open {
				target, targetImage = revisions[next], nextImage
			}
			// The rollback's recreate attempt onto the rollback target is
			// parked; the row still names the pushed revision a repair stamped.
			ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
				Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceFailed,
				RunningRevision: revisions[recorded].Name, TargetRevision: revisions[rollback].Name,
				Operation: &v1beta1.InstanceOperation{
					Type: v1beta1.InstanceOperationUpdate, Step: workload.UpdateStepParked,
					TargetRevision: revisions[rollback].Name,
					Reason:         "revision " + revisions[recorded].Name + " -> " + revisions[rollback].Name,
				},
			})
			objs := []client.Object{isvc, ir, revisions[recorded], revisions[rollback], revisions[next]}
			if tc.podsRan != "" {
				leader := gangPod(isvc, 0, "leader", 0, 2, false, false)
				leader.UID = k8stypes.UID("leader-uid")
				leader.Status.Phase = corev1.PodRunning
				leader.Labels[query.LabelRevisionHash] = query.RevisionOf(revisions[tc.podsRan]).Hash()
				objs = append(objs, leader)
			}
			c := newFakeClient(t, objs...)
			mkInput := func() workload.ReconcileInput {
				input := buildTestInput(isvc, c, workload.ComponentEngine)
				input.DesiredSpec.PodSpec = spec(targetImage)
				input.DesiredSpec.WorkerPodSpec = spec(targetImage)
				input.ObservedState.UpdateRevision = target.Name
				if tc.current {
					input.ObservedState.CurrentRevision = revisions[recorded].Name
				}
				if tc.held {
					input.ObservedState.RetryBlocks = []workload.RetryBlock{{TargetRevision: revisions[rollback].Name, State: workload.RetryBlockHeld}}
				}
				return input
			}
			plan := buildPlanGangEngine(workload.RestartPolicyRecreateInstance)
			plan.Paused = tc.paused
			deps := workload.Deps{Client: c}

			// Pass one opens the repair and drains the survivor; pass two
			// rebuilds the gang with no pod left to read.
			for pass := 1; pass <= 2; pass++ {
				workload.DefaultExpectations.Forget("prod", "llama-70b", workload.ComponentEngine, 0)
				done, err := ops.Restart(context.Background(), deps, mkInput(), plan, plan.Instances[0], target, "gang member lost: 1 of 2 pods present")
				if err != nil {
					t.Fatalf("pass %d: Restart: %v", pass, err)
				}
				if done {
					t.Fatalf("pass %d: expected done=false while the rebuilt pods are not yet Ready", pass)
				}
				if pass == 1 {
					recordedAtDrain := revisions[recorded].Name
					if tc.podsRan != "" && !tc.current {
						recordedAtDrain = revisions[tc.podsRan].Name
					}
					row := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
					if row == nil {
						t.Fatalf("row after the drain is gone")
					}
					if row.Phase != v1beta1.OMENativeInstanceRestarting || row.Incarnation != 3 || row.RunningRevision != recordedAtDrain {
						t.Errorf("row after the drain = %s at incarnation %d recording %q, want Restarting at incarnation 3 recording %s, the revision the lost set ran",
							row.Phase, row.Incarnation, row.RunningRevision, recordedAtDrain)
					}
				}
			}

			want := revisions[tc.want]
			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			if len(pods.Items) != 2 {
				t.Fatalf("pods: got %d want 2, the rebuilt leader and worker", len(pods.Items))
			}
			for _, pod := range pods.Items {
				if got := pod.Labels[query.LabelInstanceIncarnation]; got != "3" {
					t.Errorf("pod %s incarnation label = %q, want 3", pod.Name, got)
				}
				if got := pod.Labels[query.LabelRevisionHash]; got != query.RevisionOf(want).Hash() {
					t.Errorf("pod %s revision label = %q, want %s", pod.Name, got, want.Name)
				}
				if got := pod.Spec.Containers[0].Image; got != images[tc.want] {
					t.Errorf("pod %s image = %q, want %q", pod.Name, got, images[tc.want])
				}
			}
			row := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
			if row == nil {
				t.Fatalf("row is gone after the rebuild")
			}
			if row.Phase != v1beta1.OMENativeInstanceRestarting || row.RunningRevision != want.Name {
				t.Fatalf("row = %s recording %q, want Restarting recording %s", row.Phase, row.RunningRevision, want.Name)
			}
		})
	}
}

func TestRestart_UnknownRevisionPreservesTheServingMembers(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("example-model", "namespace-a", 1)
	before := v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceRestarting,
		Operation: &v1beta1.InstanceOperation{ID: "restart-0", Type: v1beta1.InstanceOperationRestart, Step: "Drain"},
	}
	pod := podAtIncarnation(isvc, 0, 1, true, true)
	delete(pod.Labels, query.LabelRevisionHash)
	c := newFakeClient(t, isvc, instanceIR(isvc, workload.ComponentEngine, before), pod)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], nil, "member lost")
	if done || err == nil {
		t.Fatalf("done=%t error=%v, want the restart held on unknown identity", done, err)
	}
	fresh := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), fresh); err != nil {
		t.Fatalf("revisionless repair removed a serving member: %v", err)
	}
	if !podreadiness.IsServing(fresh) {
		t.Fatal("revisionless repair drained a serving member")
	}
	row := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if row == nil || !reflect.DeepEqual(*row, before) {
		t.Fatalf("held repair changed its attempt: %+v", row)
	}
}

// The repair retry clock belongs to a kept Restart: a Failed row with no
// operation, one keeping a held Update attempt and a surge source whose
// attempt ended owe no retry on it, whatever their recorded failure says.
//
// Cells: instance/Failed/timer.repairRetry/before
func TestRepairRetryAt_OwesNothingToARowWithNoKeptRestart(t *testing.T) {
	now := time.Now()
	input := workload.ReconcileInput{
		UpdateRetryPolicy: &workload.RetryPolicy{MaxAttempts: 3, InitialDelay: time.Minute, MaxDelay: 10 * time.Minute, Multiplier: 2},
		Clock:             clocktesting.NewFakeClock(now),
	}
	failure := &workload.InstanceTermination{PodName: "llama-70b-engine-0-default-0", Reason: "CrashLoopBackOff", Time: metav1.NewTime(now.Add(-time.Hour))}
	for _, tc := range []struct {
		name string
		op   *workload.InstanceOperation
	}{
		{name: "no operation"},
		{name: "a held Update attempt", op: &workload.InstanceOperation{ID: "update-0-1", Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepParked, TargetRevision: "llama-70b-engine-target", RetryCount: 1}},
		{name: "a surge source whose attempt ended", op: &workload.InstanceOperation{ID: "update-0-2", Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepSurge, TargetRevision: "llama-70b-engine-target"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := &workload.InstanceStatus{Index: 0, Incarnation: 2, Phase: workload.InstancePhaseFailed, Operation: tc.op, LastFailure: failure}
			if at, owed := ops.RepairRetryAt(input, row); owed {
				t.Errorf("owed a retry at %v, want none: the clock runs on a kept Restart alone", at)
			}
		})
	}
}

// A repair whose rebuilt set exists on a revision the roll has since
// dropped, and whose set is not yet runtime-ready, replaces that set at
// the new target as the roll replaces its own in-flight attempt: the
// set's pods are deleted in the pass that reads the new target, nothing
// is created beside them, and the pass after the pods are gone rebuilds
// the Instance on the target and records it on the row. A set that is
// one promote from serving finishes on the revision it carries, and so
// does one under a target the RetryBlock holds or a paused Component,
// since the roll it would follow cannot start.
//
// Cells: instance/Restart/Drain/spec.revision/before
func TestRestart_RebuildOnADroppedRevisionIsRebuiltAtTheTarget(t *testing.T) {
	const (
		builtImage = "registry.example.com/runtime:v2"
		fixImage   = "registry.example.com/runtime:v3"
	)
	cases := []struct {
		name string
		gang bool
		// runtimeReady seeds the rebuilt pod with ContainersReady true.
		runtimeReady bool
		// held puts the target under a Held RetryBlock; paused pauses
		// the Component.
		held, paused bool
		// replaced is the expected outcome: the rebuilt set is deleted and
		// rebuilt on the target.
		replaced bool
	}{
		{name: "single pod", replaced: true},
		{name: "gang whose leader is already rebuilt", gang: true, replaced: true},
		{name: "single pod one promote from serving", runtimeReady: true},
		{name: "target the RetryBlock holds", held: true},
		{name: "paused Component", paused: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resetExpectations(t)
			isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
			c := newFakeClient(t, isvc, ir)
			spec := func(image string) *corev1.PodSpec {
				return &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: image}}}
			}
			var builtWorker, fixWorker *corev1.PodSpec
			if tc.gang {
				builtWorker, fixWorker = spec(builtImage), spec(fixImage)
			}
			built := mintEngineRevision(t, c, isvc, spec(builtImage), builtWorker)
			target := mintEngineRevision(t, c, isvc, spec(fixImage), fixWorker)
			restartingRow(t, c, isvc, built.Name)
			var rebuilt *corev1.Pod
			if tc.gang {
				rebuilt = gangPod(isvc, 0, "leader", 0, 2, tc.runtimeReady, false)
			} else {
				rebuilt = podAtIncarnation(isvc, 0, 2, tc.runtimeReady, false)
			}
			rebuilt.Labels[query.LabelRevisionHash] = query.RevisionOf(built).Hash()
			rebuilt.Spec.Containers[0].Image = builtImage
			rebuilt.UID = k8stypes.UID(rebuilt.Name + "-built")
			if err := c.Create(context.Background(), rebuilt); err != nil {
				t.Fatalf("seed the rebuilt pod: %v", err)
			}

			input := buildTestInput(isvc, c, workload.ComponentEngine)
			input.DesiredSpec.PodSpec = spec(fixImage)
			input.DesiredSpec.WorkerPodSpec = fixWorker
			input.ObservedState.UpdateRevision = target.Name
			if tc.held {
				input.ObservedState.RetryBlocks = []workload.RetryBlock{{TargetRevision: target.Name, State: workload.RetryBlockHeld}}
			}
			plan := buildPlanSinglePodEngineForRestart(c, isvc)
			if tc.gang {
				plan = buildPlanGangEngine(workload.RestartPolicyRecreateInstance)
			}
			plan.Paused = tc.paused

			listPods := func() []corev1.Pod {
				pods := &corev1.PodList{}
				if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
					t.Fatalf("list pods: %v", err)
				}
				return pods.Items
			}
			done, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], target, "pod count 0 below desired 1")
			if err != nil {
				t.Fatalf("Restart: %v", err)
			}
			if done {
				t.Fatalf("expected done=false: the Instance is not Ready")
			}
			row := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
			if row == nil || row.Phase != v1beta1.OMENativeInstanceRestarting {
				t.Fatalf("row = %+v, want an open Restart", row)
			}
			if !tc.replaced {
				pods := listPods()
				if len(pods) == 0 || pods[0].Name != rebuilt.Name || pods[0].DeletionTimestamp != nil {
					t.Fatalf("the rebuilt pod on %s must stand: pods = %d", built.Name, len(pods))
				}
				for _, pod := range pods {
					if got := pod.Labels[query.LabelRevisionHash]; got != query.RevisionOf(built).Hash() {
						t.Errorf("pod %s revision label = %q, want %s: the rebuild finishes on the revision it carries", pod.Name, got, built.Name)
					}
				}
				if row.Incarnation != 2 || row.RunningRevision != built.Name {
					t.Fatalf("row = {incarnation:%d running:%s}, want the attempt kept at incarnation 2 on %s", row.Incarnation, row.RunningRevision, built.Name)
				}
				return
			}
			if pods := listPods(); len(pods) != 0 {
				names := make([]string, 0, len(pods))
				for _, pod := range pods {
					names = append(names, pod.Name+"@"+pod.Labels[query.LabelRevisionHash])
				}
				t.Fatalf("pods after the pass = %v, want the set on %s deleted and nothing created beside it", names, built.Name)
			}
			if row.Incarnation != 3 {
				t.Fatalf("row Incarnation = %d, want 3: the replaced set is the old set of the next one", row.Incarnation)
			}

			// The pass after the deleted pods are gone rebuilds the set on
			// the target and records it on the row; the watch has caught up
			// with the deletes by then.
			resetExpectations(t)
			input = buildTestInput(isvc, c, workload.ComponentEngine)
			input.DesiredSpec.PodSpec = spec(fixImage)
			input.DesiredSpec.WorkerPodSpec = fixWorker
			input.ObservedState.UpdateRevision = target.Name
			plan = buildPlanSinglePodEngineForRestart(c, isvc)
			if tc.gang {
				plan = buildPlanGangEngine(workload.RestartPolicyRecreateInstance)
			}
			if _, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], target, "pod count 0 below desired 1"); err != nil {
				t.Fatalf("Restart (rebuild): %v", err)
			}
			pods := listPods()
			if want := len(plan.Instances[0].Runners); len(pods) != want {
				t.Fatalf("pods after the rebuild: got %d want %d", len(pods), want)
			}
			for _, pod := range pods {
				if got := pod.Labels[query.LabelRevisionHash]; got != query.RevisionOf(target).Hash() {
					t.Errorf("pod %s revision label = %q, want %s", pod.Name, got, target.Name)
				}
				if got := pod.Spec.Containers[0].Image; got != fixImage {
					t.Errorf("pod %s image = %q, want %q", pod.Name, got, fixImage)
				}
				if got := pod.Labels[query.LabelInstanceIncarnation]; got != "3" {
					t.Errorf("pod %s incarnation label = %q, want 3", pod.Name, got)
				}
			}
			row = findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
			if row == nil || row.Phase != v1beta1.OMENativeInstanceRestarting || row.RunningRevision != target.Name {
				t.Fatalf("row = %+v, want Restarting recording %s", row, target.Name)
			}
		})
	}
}

// A roll held on its retry schedule cannot take a row this pass: its last
// attempt at the target failed and the schedule admits no fresh start yet
// (a backoff not due, an attempt already under way, or the record Held). A
// lost Instance off such a target keeps its repair and is rebuilt at the
// revision it runs, as under a pause or a partition hold, instead of
// staying down until the schedule or an operator moves the roll. A target
// with no retry record, or whose backoff is due with nothing in flight, is
// one the roll can start on, and the roll takes the row as before. A row
// that carries the roll's own attempt, kept for the retry the schedule
// admits, stays the roll's under every schedule state: that retry
// replaces its set.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-restart, instance/Ready/pod.deleted[source]/boundary@T-ready-recreate, instance/Restart/Drain/spec.revision/before
func TestRepairYieldsToTarget_RollHeldOnItsRetryScheduleKeepsTheRepair(t *testing.T) {
	const running = "llama-70b-engine-" + testRevisionHash
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-0000next", Namespace: "prod"}}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	inst := workload.InstancePlan{Index: 0, Incarnation: 1, Runners: []workload.RunnerPlan{{Name: "default", Size: 1}}}
	lost := workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: running}
	// retrying is a peer whose attempt at the target is under way, the one
	// attempt the schedule admits at a time.
	retrying := workload.InstanceStatus{
		Index: 1, Phase: workload.InstancePhaseUpdating, RunningRevision: running, TargetRevision: target.Name,
		Operation: &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: target.Name},
	}
	at := func(d time.Duration) *metav1.Time { return ptr.To(metav1.NewTime(now.Add(d))) }
	// keptAttempt carries the roll's own attempt at the target, kept for the
	// retry the schedule admits.
	keptAttempt := workload.InstanceStatus{
		Index: 0, Phase: workload.InstancePhaseFailed, RunningRevision: running, TargetRevision: target.Name,
		Operation: &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepParked, TargetRevision: target.Name},
	}
	cases := []struct {
		name   string
		row    workload.InstanceStatus
		block  *workload.RetryBlock
		peers  []workload.InstanceStatus
		yields bool
	}{
		{name: "no retry record: the roll takes the row", yields: true},
		{name: "the roll's own kept attempt stays the roll's under a backoff not yet due", row: keptAttempt, block: &workload.RetryBlock{State: workload.RetryBlockBackoff, NextRetryAt: at(5 * time.Minute)}, yields: true},
		{name: "a backoff not yet due keeps the repair", block: &workload.RetryBlock{State: workload.RetryBlockBackoff, NextRetryAt: at(5 * time.Minute)}},
		{name: "a backoff that is due with nothing in flight: the roll takes the row", block: &workload.RetryBlock{State: workload.RetryBlockBackoff, NextRetryAt: at(-time.Second)}, yields: true},
		{name: "an attempt under way at the target keeps the repair", block: &workload.RetryBlock{State: workload.RetryBlockRetryInProgress}, peers: []workload.InstanceStatus{retrying}},
		{name: "a retry authorization nothing uses: the roll takes the row", block: &workload.RetryBlock{State: workload.RetryBlockRetryInProgress}, yields: true},
		{name: "a Held record keeps the repair", block: &workload.RetryBlock{State: workload.RetryBlockHeld}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := workload.ReconcileInput{Clock: clocktesting.NewFakeClock(now)}
			row := lost
			if tc.row.Phase != "" {
				row = tc.row
			}
			input.ObservedState.InstanceStatuses = append([]workload.InstanceStatus{row}, tc.peers...)
			if tc.block != nil {
				b := *tc.block
				b.TargetRevision = target.Name
				input.ObservedState.RetryBlocks = []workload.RetryBlock{b}
			}
			plan := workload.ComponentPlan{Component: workload.ComponentEngine, Instances: []workload.InstancePlan{inst}}
			if got := ops.RepairYieldsToTarget(input, plan, inst, target, nil); got != tc.yields {
				t.Fatalf("RepairYieldsToTarget = %v, want %v", got, tc.yields)
			}
		})
	}
}

// Pod state and restart policy determine when a repair starts.

// triggerWorld is what one trigger reading sees: the pass input, the
// Component plan, the Instance and its pods.
type triggerWorld struct {
	input workload.ReconcileInput
	plan  workload.ComponentPlan
	inst  workload.InstancePlan
	pods  []*corev1.Pod
}

// triggerAround names a reason by the fragments of its text around the
// words the test does not spell; between two fragments stands exactly one
// word. The token {summary} stands for the row's recorded failure as
// ops.RepairFailureSummary reads it.
type triggerAround []string

func (a triggerAround) matches(reason, summary string) bool {
	quoted := make([]string, len(a))
	for i, part := range a {
		quoted[i] = regexp.QuoteMeta(strings.ReplaceAll(part, "{summary}", summary))
	}
	return regexp.MustCompile("^" + strings.Join(quoted, `\S+`) + "$").MatchString(reason)
}

// triggerRow is one rule of DetectRestartTriggerWithPods: the world and
// the answer it must give. reason is exact unless around is set.
type triggerRow struct {
	name   string
	world  func(t *testing.T) triggerWorld
	needs  bool
	reason string
	around triggerAround
}

// rowWorld is a world built from one status row with no cluster behind it,
// the plan of a single-pod engine under the policy given.
func rowWorld(row workload.InstanceStatus, policy workload.RestartPolicy, pods []*corev1.Pod, blocks ...workload.RetryBlock) triggerWorld {
	plan := buildPlanSinglePodEngine(1)
	plan.RestartPolicy = policy
	return triggerWorld{input: gangLossInput(row, blocks...), plan: plan, inst: plan.Instances[0], pods: pods}
}

// readyWorld is a Ready single-pod engine Instance read through the fake
// cluster, under RecreateInstance, with the pods given.
func readyWorld(t *testing.T, pods ...*corev1.Pod) triggerWorld {
	t.Helper()
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	c := newFakeClient(t, isvc, ir)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	return triggerWorld{input: buildTestInput(isvc, c, workload.ComponentEngine), plan: plan, inst: plan.Instances[0], pods: pods}
}

// refusedRepairWorld is a repair stopped at Failed whose rebuild the
// apiserver refused, its failure recorded failedAgo before now, with a
// schedule of three attempts a minute apart.
func refusedRepairWorld(t *testing.T, failedAgo time.Duration) triggerWorld {
	t.Helper()
	resetExpectations(t)
	now := time.Now().Truncate(time.Second)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 2)
	row := spentRepairRowOn(now, 0, workload.RejectionReasonInvalidPodSpec)
	row.LastFailure.Time = metav1.NewTime(now.Add(-failedAgo))
	ir.Status.InstanceStatuses[0] = row
	c := newFakeClient(t, isvc, ir)
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.Clock = clocktesting.NewFakeClock(now)
	input.UpdateRetryPolicy = retryLadder(3, time.Minute)
	input.PassWake = &workload.PassWake{}
	return triggerWorld{input: input, plan: plan, inst: plan.Instances[0]}
}

// brokenSetRepairWorld is a repair stopped at Failed whose rebuilt pod is
// still waiting in CrashLoopBackOff, its failure recorded failedAgo before
// now, with the same schedule.
func brokenSetRepairWorld(t *testing.T, failedAgo time.Duration) triggerWorld {
	t.Helper()
	input, plan, pod, _, _ := spentRepairFixture(t, time.Now().Truncate(time.Second), 0, failedAgo, retryLadder(3, time.Minute))
	return triggerWorld{input: input, plan: plan, inst: plan.Instances[0], pods: []*corev1.Pod{pod}}
}

var triggerRows = []triggerRow{
	{name: "no row for the Instance answers nothing", world: func(t *testing.T) triggerWorld {
		plan := buildPlanSinglePodEngine(1)
		plan.RestartPolicy = workload.RestartPolicyRecreateInstance
		return triggerWorld{plan: plan, inst: plan.Instances[0]}
	}},
	{name: "a migrating row answers nothing", world: func(t *testing.T) triggerWorld {
		return rowWorld(workload.InstanceStatus{Index: 0, Incarnation: 1, Phase: workload.InstancePhaseMigrating}, workload.RestartPolicyRecreateInstance, nil)
	}},
	{name: "a Ready row an open migration owns is not repaired for its missing pods", world: func(t *testing.T) triggerWorld {
		return rowWorld(workload.InstanceStatus{Index: 0, Incarnation: 1, Phase: workload.InstancePhaseReady,
			Operation: &workload.InstanceOperation{Type: workload.InstanceOperationMigrate, Step: "Drain"}}, workload.RestartPolicyRecreateInstance, nil)
	}},
	{name: "an open restart is driven on whatever the policy says", world: func(t *testing.T) triggerWorld {
		return rowWorld(workload.InstanceStatus{Index: 0, Incarnation: 2, Phase: workload.InstancePhaseRestarting,
			Operation: &workload.InstanceOperation{Type: workload.InstanceOperationRestart, Step: "Drain"}}, workload.RestartPolicyNone, nil)
	}, needs: true},
	{name: "a repair whose rebuild was refused retries once its schedule is due", world: func(t *testing.T) triggerWorld {
		return refusedRepairWorld(t, 2*time.Minute)
	}, needs: true, around: triggerAround{"repair ", " (attempt 1) after {summary}"}},
	{name: "a repair whose rebuild was refused waits for its schedule, pods or none", world: func(t *testing.T) triggerWorld {
		return refusedRepairWorld(t, 10*time.Second)
	}},
	{name: "a repair stopped at Failed with no live pod left closes", world: func(t *testing.T) triggerWorld {
		resetExpectations(t)
		now := time.Now().Truncate(time.Second)
		isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 2)
		ir.Status.InstanceStatuses[0] = spentRepairRow(now, 0)
		c := newFakeClient(t, isvc, ir)
		plan := buildPlanSinglePodEngineForRestart(c, isvc)
		return triggerWorld{input: buildTestInput(isvc, c, workload.ComponentEngine), plan: plan, inst: plan.Instances[0]}
	}, needs: true, around: triggerAround{"repair ", " after {summary} closed: no live pod left to resume or rebuild"}},
	{name: "a repair stopped at Failed whose set is still broken retries once its schedule is due", world: func(t *testing.T) triggerWorld {
		return brokenSetRepairWorld(t, 2*time.Minute)
	}, needs: true, around: triggerAround{"repair ", " (attempt 1) after {summary}"}},
	{name: "a repair stopped at Failed waits for its schedule while its set is broken", world: func(t *testing.T) triggerWorld {
		return brokenSetRepairWorld(t, 10*time.Second)
	}},
	{name: "a crash-loop stop whose set serves again is reopened", world: func(t *testing.T) triggerWorld {
		h := newHeldCrashLoop(t, v1beta1.OMENativeInstanceFailed, true, 30*time.Second)
		return triggerWorld{input: h.input(true), plan: h.plan, inst: h.plan.Instances[0], pods: []*corev1.Pod{h.pod}}
	}, needs: true, around: triggerAround{"crash-loop ", " on revision " + crashLoopRevision + " serves again"}},
	{name: "a pod waiting in a terminal reason past the grace is repaired under policy None", world: func(t *testing.T) triggerWorld {
		input, plan, pod := crashLoopInput(t, time.Minute)
		return triggerWorld{input: input, plan: plan, inst: plan.Instances[0], pods: []*corev1.Pod{pod}}
	}, needs: true, around: triggerAround{"pod llama-70b-engine-0-default-0 ", " in CrashLoopBackOff past the ", "-pod grace"}},
	{name: "a crash of the promoted set inside its window is remembered under policy None", world: func(t *testing.T) triggerWorld {
		h := newPushedUnreadyAfterCrash(t, workload.RestartPolicyNone)
		return triggerWorld{input: h.input(), plan: h.plan, inst: h.plan.Instances[0], pods: []*corev1.Pod{h.pod}}
	}, needs: true, reason: "pod llama-70b-engine-0-default-0 crashed after promotion: Error"},
	{name: "a policy other than RecreateInstance repairs no pod loss", world: func(t *testing.T) triggerWorld {
		w := readyWorld(t)
		w.plan.RestartPolicy = workload.RestartPolicyNone
		return w
	}},
	{name: "a forming gang that lost a member is rebuilt", world: func(t *testing.T) triggerWorld {
		status := workload.InstanceStatus{Index: 0, Incarnation: 74, Phase: workload.InstancePhaseCreating, PodCount: 2,
			RunningRevision: gangLossRevision, TargetRevision: gangLossRevision,
			Operation: &workload.InstanceOperation{Type: workload.InstanceOperationCreate, Step: "CreatePods"}}
		plan := workload.ComponentPlan{Component: workload.ComponentEngine, RestartPolicy: workload.RestartPolicyRecreateInstance}
		inst := workload.InstancePlan{Index: 0, Incarnation: 74, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
		return triggerWorld{input: gangLossInput(status), plan: plan, inst: inst, pods: gangLossPods(1)}
	}, needs: true, reason: "gang member lost: 1 of 2 pods present"},
	{name: "a row below Ready that never ran a revision is left to Create", world: func(t *testing.T) triggerWorld {
		return rowWorld(workload.InstanceStatus{Index: 0, Incarnation: 1, Phase: workload.InstancePhasePending}, workload.RestartPolicyRecreateInstance, nil)
	}},
	{name: "a Ready row set back to Pending for losing its pods is rebuilt by the count", world: func(t *testing.T) triggerWorld {
		return rowWorld(workload.InstanceStatus{Index: 0, Incarnation: 1, Phase: workload.InstancePhasePending, RunningRevision: gangLossRevision}, workload.RestartPolicyRecreateInstance, nil)
	}, needs: true, reason: "pod count 0 below desired 1"},
	{name: "a row set back to Pending whose revision is held is not rebuilt", world: func(t *testing.T) triggerWorld {
		return rowWorld(workload.InstanceStatus{Index: 0, Incarnation: 1, Phase: workload.InstancePhasePending, RunningRevision: gangLossRevision}, workload.RestartPolicyRecreateInstance, nil,
			workload.RetryBlock{TargetRevision: gangLossRevision, State: workload.RetryBlockHeld, AttemptsStarted: 3, Reason: "Error"})
	}},
	{name: "a runner restarted after Ready is rebuilt with the termination named", world: func(t *testing.T) triggerWorld {
		resetExpectations(t)
		isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
		readySince := metav1.NewTime(time.Now().Add(-time.Hour))
		ir.Status.InstanceStatuses[0].ReadySince = &readySince
		pod := podForInstance(isvc, 0, true, true)
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{runnerStatus(constants.MainContainerName, readySince.Add(10*time.Minute),
			&corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137, FinishedAt: metav1.NewTime(readySince.Add(9 * time.Minute))})}
		c := newFakeClient(t, isvc, ir, pod)
		plan := buildPlanSinglePodEngineForRestart(c, isvc)
		return triggerWorld{input: buildTestInput(isvc, c, workload.ComponentEngine), plan: plan, inst: plan.Instances[0], pods: []*corev1.Pod{pod}}
	}, needs: true, reason: "pod llama-70b-engine-0-default-0 container ome-container restarted after Ready: OOMKilled (exit 137)"},
	{name: "a failed pod with a termination record is rebuilt with the record named", world: func(t *testing.T) triggerWorld {
		w := readyWorld(t)
		isvc := w.input.OwnerObject.(*v1beta1.InferenceService)
		w.pods = []*corev1.Pod{failedPodOOM(isvc, 1)}
		return w
	}, needs: true, reason: "pod llama-70b-engine-0-default-0 container main failed (OOMKilled, exit 137)"},
	{name: "a failed pod without a container record is rebuilt with the pod's failure named", world: func(t *testing.T) triggerWorld {
		w := readyWorld(t)
		pod := podForInstance(w.input.OwnerObject.(*v1beta1.InferenceService), 0, false, false)
		pod.Status.Phase = corev1.PodFailed
		w.pods = []*corev1.Pod{pod}
		return w
	}, needs: true, reason: "pod llama-70b-engine-0-default-0 failed (PodFailed)"},
	{name: "a Ready Instance short of its set is rebuilt by the count, a finished pod not counted", world: func(t *testing.T) triggerWorld {
		w := readyWorld(t)
		pod := podForInstance(w.input.OwnerObject.(*v1beta1.InferenceService), 0, false, false)
		pod.Status.Phase = corev1.PodSucceeded
		w.pods = []*corev1.Pod{pod}
		return w
	}, needs: true, reason: "pod count 0 below desired 1"},
	{name: "a Ready Instance with its set present answers nothing", world: func(t *testing.T) triggerWorld {
		w := readyWorld(t)
		w.pods = []*corev1.Pod{podForInstance(w.input.OwnerObject.(*v1beta1.InferenceService), 0, true, true)}
		return w
	}},
}

// TestDetectRestartTriggerWithPodsRules holds every answer of the restart
// trigger: the rows it leaves alone, the open repair it drives, the
// stopped repairs it closes or retries, the crash loops it names, and the
// pod losses the RecreateInstance policy repairs.
func TestDetectRestartTriggerWithPodsRules(t *testing.T) {
	for _, row := range triggerRows {
		t.Run(row.name, func(t *testing.T) {
			w := row.world(t)
			needs, reason := ops.DetectRestartTriggerWithPods(w.input, w.plan, w.inst, w.pods)
			if needs != row.needs {
				t.Fatalf("needs = %t (reason %q), want %t", needs, reason, row.needs)
			}
			summary := ops.RepairFailureSummary(w.input.ObservedState.Instance(w.inst.Index))
			switch {
			case row.around != nil && !row.around.matches(reason, summary):
				t.Fatalf("reason = %q, want the fragments %q around single words, summary %q", reason, row.around, summary)
			case row.around == nil && reason != row.reason:
				t.Fatalf("reason = %q, want %q", reason, row.reason)
			}
		})
	}
}

// The restart policy determines when a container crash counts toward a retry.

// newRolledRunnerCrash is a pushedCrashLoop whose promoted pod's runner
// died twice inside the crash window after the row entered Ready: the
// kubelet's record shows the run that died last had itself begun after
// Ready. The pod was created podAge before the pass. With servesAgain
// the kubelet has started the runner again and the pod serves; without
// it the pod sits in CrashLoopBackOff since the second exit.
func newRolledRunnerCrash(t *testing.T, policy workload.RestartPolicy, podAge time.Duration, servesAgain bool) *pushedCrashLoop {
	t.Helper()
	resetExpectations(t)
	now := time.Now().Truncate(time.Second)
	readySince := metav1.NewTime(now.Add(-time.Minute))
	firstExit := metav1.NewTime(readySince.Add(20 * time.Second))
	crashedAt := metav1.NewTime(readySince.Add(40 * time.Second))
	isvc := minimalISVC("llama-70b", "prod", 1)
	ir := instanceIR(isvc, workload.ComponentEngine,
		v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady},
	)
	pod := podForInstance(isvc, 0, false /* ready */, false /* serving */)
	pod.Spec.Containers[0].Name = constants.MainContainerName
	pod.CreationTimestamp = metav1.NewTime(now.Add(-podAge))
	pod.Status.Phase = corev1.PodRunning
	runner := corev1.ContainerStatus{
		Name:         constants.MainContainerName,
		RestartCount: 2,
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Reason: "Error", ExitCode: 1, StartedAt: firstExit, FinishedAt: crashedAt,
		}},
	}
	condition, since := corev1.ConditionFalse, crashedAt
	if servesAgain {
		since = metav1.NewTime(crashedAt.Add(10 * time.Second))
		runner.Ready = true
		runner.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: since}}
		condition = corev1.ConditionTrue
	} else {
		runner.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff", Message: "back-off restarting failed container"}}
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{runner}
	setPodConditionAt(pod, corev1.ContainersReady, condition, since)
	setPodConditionAt(pod, corev1.PodReady, condition, since)
	setPodConditionAt(pod, query.ServingConditionType, condition, since)
	row := &ir.Status.InstanceStatuses[0]
	row.ReadySince = &readySince
	row.RunningRevision = crashLoopRevision
	c := newFakeClient(t, isvc, ir, pod)
	h := &pushedCrashLoop{t: t, isvc: isvc, c: c, clk: clocktesting.NewFakeClock(now), pod: pod, readySince: readySince, crashedAt: crashedAt}
	h.plan = buildPlanSinglePodEngineForRestart(c, isvc)
	h.plan.RestartPolicy = policy
	return h
}

// retryRecordOf is the revision's retry record as persisted, nil when
// nothing has been counted on it.
func retryRecordOf(h *pushedCrashLoop) *workload.RetryBlock {
	return workload.FindRetryBlock(h.blocks, crashLoopRevision)
}

// requireRemembered checks that the row is Ready on its promoted set with
// nothing open and remembers the crash of that set, dated at the pass
// that read it.
func requireRemembered(t *testing.T, h *pushedCrashLoop) {
	t.Helper()
	row := h.row()
	if row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil || row.Incarnation != 1 {
		t.Fatalf("row = %+v, want Ready on the promoted set with nothing open", row)
	}
	if row.LastFailure == nil || row.LastFailure.PodName != h.pod.Name || !row.LastFailure.Time.Time.Equal(h.clk.Now()) {
		t.Fatalf("the row must remember the crash of its promoted set, dated at this pass (%s); got %+v", h.clk.Now(), row.LastFailure)
	}
}

// The retry record counts a crash of a promoted set only at the pass the
// restart pass would rebuild the set for it: the pod waiting in a
// terminal kubelet reason past the grace a pod gets to come up, or the
// policy's rebuild of a runner that restarted. Under restart policy None
// a runner the kubelet restarts in place, and a pod waiting in
// CrashLoopBackOff that is younger than the grace, are rebuilt by
// nothing: the row remembers the crash and the record stands, so the
// roll's next start waits for no backoff the engine never earned. Once
// such a pod is older than the grace the repair opens, the crash counts
// once, and the record's backoff paces the rebuild as it paces every
// repair the record admits. A crash the engine answers with a rebuild of
// its own, the policy's rebuild under RecreateInstanceOnPodRestart,
// counts at its first sighting as before.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/timer.stuckPodGrace/before
func TestRestart_CrashUnderNoneCountsWhenTheRepairOpens(t *testing.T) {
	t.Run("a runner the kubelet restarted in place twice is remembered and counts nothing", func(t *testing.T) {
		h := newRolledRunnerCrash(t, workload.RestartPolicyNone, time.Hour, true /* serves again */)
		selected, done := h.pass()
		if !selected || done {
			t.Fatalf("the first sighting selects the row to remember the crash; got selected=%v done=%v", selected, done)
		}
		requireRemembered(t, h)
		if b := retryRecordOf(h); b != nil {
			t.Fatalf("a restart the kubelet answered in place spent an attempt of the revision; got %+v", b)
		}
		if selected, _ := h.pass(); selected {
			t.Fatal("a remembered crash of a serving set is not selected again")
		}
		if b := retryRecordOf(h); b != nil {
			t.Fatalf("a later sighting of the same restart counted it; got %+v", b)
		}
	})
	t.Run("a pod waiting in CrashLoopBackOff younger than the grace is remembered and the pass returns at the grace end", func(t *testing.T) {
		h := newRolledRunnerCrash(t, workload.RestartPolicyNone, crashLoopWindow-20*time.Second, false /* waiting in CrashLoopBackOff */)
		selected, done := h.pass()
		if !selected || done {
			t.Fatalf("the first sighting selects the row to remember the crash; got selected=%v done=%v", selected, done)
		}
		requireRemembered(t, h)
		if b := retryRecordOf(h); b != nil {
			t.Fatalf("no repair opens inside the grace, so nothing counts; got %+v", b)
		}
		if nextPass := h.wake.Pending(); nextPass <= 0 || nextPass > 20*time.Second {
			t.Fatalf("the pass must come back when the grace ends, not when a backoff is due; got %v", nextPass)
		}
	})
	t.Run("the same pod past the grace opens the repair, counts once, and the backoff paces the rebuild", func(t *testing.T) {
		h := newRolledRunnerCrash(t, workload.RestartPolicyNone, crashLoopWindow-20*time.Second, false /* waiting in CrashLoopBackOff */)
		if selected, _ := h.pass(); !selected {
			t.Fatal("the first sighting selects the row to remember the crash")
		}
		if b := retryRecordOf(h); b != nil {
			t.Fatalf("nothing counts inside the grace; got %+v", b)
		}

		h.clk.Step(30 * time.Second)
		selected, done := h.pass()
		if !selected || done {
			t.Fatalf("the pod past the grace opens the repair; got selected=%v done=%v", selected, done)
		}
		requireRemembered(t, h)
		if b := retryRecordOf(h); b == nil || b.State != workload.RetryBlockBackoff || b.AttemptsStarted != 1 {
			t.Fatalf("the repair's first sighting of the pod past the grace counts one failed attempt; got %+v", b)
		}
		if nextPass := h.wake.Pending(); nextPass <= 0 || nextPass > 20*time.Second {
			t.Fatalf("the pass must come back when the backoff is due; got %v", nextPass)
		}

		h.clk.Step(20 * time.Second)
		if selected, done := h.pass(); !selected || done {
			t.Fatalf("the backoff is due and the pod still waits in CrashLoopBackOff, so the rebuild opens; got selected=%v done=%v", selected, done)
		}
		if row := h.row(); row.Phase != v1beta1.OMENativeInstanceRestarting || row.Incarnation != 2 || row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationRestart {
			t.Fatalf("row = %+v, want Restarting with the rebuild of the set open", row)
		}
		if b := retryRecordOf(h); b == nil || b.State != workload.RetryBlockRetryInProgress || b.AttemptsStarted != 1 {
			t.Fatalf("the rebuild is started as the record's attempt, with no second count; got %+v", b)
		}
	})
	t.Run("under RecreateInstanceOnPodRestart the policy's rebuild counts at the second death", func(t *testing.T) {
		h := newRolledRunnerCrash(t, workload.RestartPolicyRecreateInstance, time.Hour, true /* serves again */)
		selected, done := h.pass()
		if !selected || done {
			t.Fatalf("the second death selects the row; got selected=%v done=%v", selected, done)
		}
		requireRemembered(t, h)
		if b := retryRecordOf(h); b == nil || b.State != workload.RetryBlockBackoff || b.AttemptsStarted != 1 {
			t.Fatalf("a crash the policy answers with a rebuild counts at its first sighting; got %+v", b)
		}
		if nextPass := h.wake.Pending(); nextPass <= 0 || nextPass > 20*time.Second {
			t.Fatalf("the rebuild waits for the backoff; got %v", nextPass)
		}
	})
}

// A retry counts crashes according to when the affected pods were built.

// siblingCrash is two single-pod Instances on one revision under
// RecreateInstanceOnPodRestart, read at one pass: the revision's retry
// record as the pass finds it, Instance 0 in the phase the case names,
// and Instance 1 Ready on a set whose runner died inside the crash window
// a second ago. Instance 1's row records the death of the set before this
// one, so the pass reads this death as the revision's crash loop and asks
// the record whether it counts.
type siblingCrash struct {
	t    *testing.T
	isvc *v1beta1.InferenceService
	c    client.Client
	plan workload.ComponentPlan
	pod  *corev1.Pod
	// store persists the revision's retry record across the pass, as the
	// adapter does; the replay driver's store applies the same contract.
	store *replay.RowStore
	input workload.ReconcileInput
	// readySince is when Instance 1's row entered Ready on the set that
	// just died.
	readySince metav1.Time
}

// newSiblingCrash builds the pass. due is when the record came due;
// builtAt is when Instance 1's set was created; inst0 is Instance 0's
// row, the attempt's rebuild coming up or finished.
func newSiblingCrash(t *testing.T, now time.Time, block workload.RetryBlock, inst0 v1beta1.OMENativeInstanceStatus, builtAt time.Time) *siblingCrash {
	t.Helper()
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 2)
	// The record of the set before this one: the first death of Instance
	// 1, which the policy rebuilt without the record counting it.
	firstDeath := metav1.NewTime(builtAt.Add(-5 * time.Second))
	readySince := metav1.NewTime(builtAt.Add(10 * time.Second))
	diedAt := metav1.NewTime(now.Add(-time.Second))
	pod := podForInstance(isvc, 1, false, true)
	pod.Spec.Containers[0].Name = constants.MainContainerName
	pod.CreationTimestamp = metav1.NewTime(builtAt)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:         constants.MainContainerName,
		RestartCount: 1,
		State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now)}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Reason: "Error", ExitCode: 1,
			StartedAt:  pod.CreationTimestamp,
			FinishedAt: diedAt,
		}},
	}}
	pod.Status.Conditions = append(pod.Status.Conditions,
		corev1.PodCondition{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: diedAt},
		corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: diedAt})
	inst1 := v1beta1.OMENativeInstanceStatus{
		Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: crashLoopRevision,
		ReadySince: &readySince,
		LastFailure: &v1beta1.InstanceTermination{
			PodName: pod.Name, ContainerName: constants.MainContainerName, Reason: "Error", Time: firstDeath,
		},
	}
	ir := instanceIR(isvc, workload.ComponentEngine, inst0, inst1)
	c := newFakeClient(t, isvc, ir, pod)
	h := &siblingCrash{t: t, isvc: isvc, c: c, pod: pod, readySince: readySince, store: replay.NewRowStore(nil, []workload.RetryBlock{block}, nil)}
	h.plan = buildPlanSinglePodEngine(2)
	h.plan.RestartPolicy = workload.RestartPolicyRecreateInstance
	h.plan.Instances[0].Incarnation = inst0.Incarnation
	in := buildTestInput(isvc, c, workload.ComponentEngine)
	in.Clock = clocktesting.NewFakeClock(now)
	in.PassWake = &workload.PassWake{}
	in.DesiredSpec.MinReadySeconds = int32(crashLoopWindow / time.Second)
	in.ObservedState.UpdateRevision = crashLoopRevision
	in.ObservedState.CurrentRevision = crashLoopRevision
	in.ObservedState.RetryBlocks = h.store.RetryBlocks()
	in.DesiredSpec.PodSpec = &corev1.PodSpec{Containers: []corev1.Container{{Name: constants.MainContainerName, Image: "test:v1"}}}
	in.UpdateRetryPolicy = &workload.RetryPolicy{MaxAttempts: 3, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2}
	in.MutateRetryBlock = h.store.MutateRetryBlock
	h.input = in
	return h
}

// pass runs the restart pass over Instance 1 as the dispatcher would: the
// trigger reads the row and the repair acts on what it read.
func (h *siblingCrash) pass() {
	h.t.Helper()
	inst := h.plan.Instances[1]
	needs, reason := ops.DetectRestartTriggerWithPods(h.input, h.plan, inst, []*corev1.Pod{h.pod})
	if !needs {
		h.t.Fatalf("the first sighting of the death must select Instance 1, to record the crash on the row")
	}
	if _, err := ops.Restart(context.Background(), workload.Deps{Client: h.c}, h.input, h.plan, inst, nil, reason); err != nil {
		h.t.Fatalf("Restart: %v", err)
	}
}

// row is Instance 1's row as persisted after the pass.
func (h *siblingCrash) row() v1beta1.OMENativeInstanceStatus {
	h.t.Helper()
	for _, row := range instanceStatusesOnIR(h.c, h.isvc, workload.ComponentEngine) {
		if row.Index == 1 {
			return row
		}
	}
	h.t.Fatalf("Instance 1 has no row")
	return v1beta1.OMENativeInstanceStatus{}
}

// Two single-pod Instances serve one revision under
// RecreateInstanceOnPodRestart, and the revision's retry record counts
// one failed attempt. Instance 1's set is the policy's own rebuild after
// that Instance's first death, built before the record came due, so the
// record never admitted it. Its runner dies inside the crash window.
//
// The record counts a death only when the set that died was built once
// the record came due, which is what a set the record's attempt rebuilds
// is. A set built before then dies inside the attempt under way: the row
// remembers the crash, the count does not move, and the rebuild takes its
// turn in that attempt, at once when no rebuild of the attempt is in
// flight. So "N failed attempt(s)" counts the attempts the record opened,
// not every death on the revision. The attempt's own set counts when it
// dies, whether or not the attempt still rebuilds another Instance, and a
// death while the record waits in backoff is the wave it already counts.
//
// Cells: instance/Ready/pod.containerRestart/before
func TestRestart_SetBuiltBeforeTheRecordCameDue_DiesInsideTheOpenAttempt(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	due := metav1.NewTime(now.Add(-time.Minute))
	notYetDue := metav1.NewTime(now.Add(40 * time.Second))
	firstCount := metav1.NewTime(due.Add(-20 * time.Second))
	open := workload.RetryBlock{TargetRevision: crashLoopRevision, State: workload.RetryBlockRetryInProgress, AttemptsStarted: 1,
		FirstFailureAt: &firstCount, LastFailureAt: &firstCount, NextRetryAt: &due, Reason: "Error"}
	waiting := workload.RetryBlock{TargetRevision: crashLoopRevision, State: workload.RetryBlockBackoff, AttemptsStarted: 1,
		FirstFailureAt: &firstCount, LastFailureAt: &firstCount, NextRetryAt: &notYetDue, Reason: "Error"}
	inst0ReadySince := metav1.NewTime(due.Add(5 * time.Second))
	inst0ComingUp := v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceRestarting, RunningRevision: crashLoopRevision,
		Operation: &v1beta1.InstanceOperation{ID: "attempt", Type: v1beta1.InstanceOperationRestart, Step: workload.RestartStepDrain,
			StartedAt: due, LastProgressAt: due, Deadline: metav1.NewTime(due.Add(30 * time.Minute))},
	}
	inst0Up := v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: crashLoopRevision, ReadySince: &inst0ReadySince,
	}
	beforeDue := due.Add(-30 * time.Second)
	afterDue := due.Add(2 * time.Second)
	cases := []struct {
		name    string
		block   workload.RetryBlock
		inst0   v1beta1.OMENativeInstanceStatus
		builtAt time.Time
		// wantAttempts and wantState are the record after the pass;
		// wantRebuild says whether the pass opened Instance 1's rebuild.
		wantAttempts int32
		wantState    workload.RetryBlockState
		wantRebuild  bool
	}{
		{
			name:  "the policy's rebuild dies while the attempt still rebuilds Instance 0: remembered, not counted, waits its turn",
			block: open, inst0: inst0ComingUp, builtAt: beforeDue,
			wantAttempts: 1, wantState: workload.RetryBlockRetryInProgress,
		},
		{
			name:  "the policy's rebuild dies after the attempt rebuilt Instance 0: remembered, not counted, rebuilt as the attempt's next rebuild",
			block: open, inst0: inst0Up, builtAt: beforeDue,
			wantAttempts: 1, wantState: workload.RetryBlockRetryInProgress, wantRebuild: true,
		},
		{
			name:  "the attempt's own set dies after it came up: counted, the rebuild waits for the backoff",
			block: open, inst0: inst0Up, builtAt: afterDue,
			wantAttempts: 2, wantState: workload.RetryBlockBackoff,
		},
		{
			name:  "the attempt's own set dies while the attempt still rebuilds Instance 0: counted",
			block: open, inst0: inst0ComingUp, builtAt: afterDue,
			wantAttempts: 2, wantState: workload.RetryBlockBackoff,
		},
		{
			name:  "a death while the record waits in backoff is the wave it counts",
			block: waiting, inst0: inst0Up, builtAt: beforeDue,
			wantAttempts: 1, wantState: workload.RetryBlockBackoff,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newSiblingCrash(t, now, tc.block, tc.inst0, tc.builtAt)
			h.pass()
			b := workload.FindRetryBlock(h.store.RetryBlocks(), crashLoopRevision)
			if b == nil || b.AttemptsStarted != tc.wantAttempts || b.State != tc.wantState {
				t.Fatalf("retry record after the death = %+v, want %d attempt(s) in %s", b, tc.wantAttempts, tc.wantState)
			}
			row := h.row()
			if row.LastFailure == nil || row.LastFailure.PodName != h.pod.Name || !row.LastFailure.Time.After(h.readySince.Time) {
				t.Fatalf("the row must remember the death of its current set; got %+v (ready since %s)", row.LastFailure, h.readySince.Time)
			}
			rebuilt := row.Phase == v1beta1.OMENativeInstanceRestarting && row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationRestart
			if rebuilt != tc.wantRebuild {
				t.Fatalf("Instance 1 rebuilt this pass = %v (phase %s, operation %+v), want %v", rebuilt, row.Phase, row.Operation, tc.wantRebuild)
			}
		})
	}
}

// openAttemptAt is a revision's retry record with one attempt counted
// and its rebuild admitted at due, nothing in flight: the state the
// record reads once the attempt's set has come up.
func openAttemptAt(due time.Time) workload.RetryBlock {
	dueAt := metav1.NewTime(due)
	firstCount := metav1.NewTime(due.Add(-20 * time.Second))
	return workload.RetryBlock{TargetRevision: crashLoopRevision, State: workload.RetryBlockRetryInProgress, AttemptsStarted: 1,
		FirstFailureAt: &firstCount, LastFailureAt: &firstCount, NextRetryAt: &dueAt, Reason: "Error"}
}

// passSelects runs a pass that must select the row and leave its Restart
// unfinished; what names the step.
func passSelects(t *testing.T, h *pushedCrashLoop, what string) {
	t.Helper()
	if selected, done := h.pass(); !selected || done {
		t.Fatalf("%s; got selected=%v done=%v", what, selected, done)
	}
}

// requireRecordReads checks the revision's retry record as persisted.
func requireRecordReads(t *testing.T, h *pushedCrashLoop, state workload.RetryBlockState, attempts int32, what string) {
	t.Helper()
	if b := retryRecordOf(h); b == nil || b.State != state || b.AttemptsStarted != attempts {
		t.Fatalf("%s; got %+v, want %d attempt(s) in %s", what, b, attempts, state)
	}
}

// requireRebuildOpen checks that the row's set is being rebuilt, its set
// number raised by one.
func requireRebuildOpen(t *testing.T, h *pushedCrashLoop) {
	t.Helper()
	if row := h.row(); row.Phase != v1beta1.OMENativeInstanceRestarting || row.Incarnation != 2 || row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationRestart {
		t.Fatalf("row = %+v, want Restarting with the rebuild of the set open", row)
	}
}

// requireWakeWithin checks that the pass asked to come back within d.
func requireWakeWithin(t *testing.T, h *pushedCrashLoop, d time.Duration, what string) {
	t.Helper()
	if nextPass := h.wake.Pending(); nextPass <= 0 || nextPass > d {
		t.Fatalf("%s; got %v", what, nextPass)
	}
}

// One Instance under restart policy None serves a revision whose retry
// record reads RetryInProgress: its attempt rebuilt the set at the retry
// time, the set came up, and its runner died twice inside the crash
// window, the pod waiting in CrashLoopBackOff younger than the grace.
// The death is the record's own to count, since the set is the one its
// attempt built, and no repair answers it yet, so the two rules compose
// in that order: the row remembers the crash, the record stands at one
// attempt and the pass returns at the grace end; past the grace the
// repair opens, the crash counts once and the backoff paces the rebuild
// as the record's second attempt. A set built before the retry time,
// which the attempt never admitted, is rebuilt past the grace inside the
// open attempt with no count, under None as under every policy.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/timer.stuckPodGrace/before
func TestRestart_TheAttemptsOwnSetCrashingUnderNoneCountsWhenTheRepairOpens(t *testing.T) {
	t.Run("the attempt's own set: remembered at the crash, counted when the repair opens, rebuilt at the backoff", func(t *testing.T) {
		h := newRolledRunnerCrash(t, workload.RestartPolicyNone, 70*time.Second, false /* waiting in CrashLoopBackOff */)
		h.blocks = []workload.RetryBlock{openAttemptAt(h.clk.Now().Add(-80 * time.Second))}

		passSelects(t, h, "the first sighting selects the row to remember the crash")
		requireRemembered(t, h)
		requireRecordReads(t, h, workload.RetryBlockRetryInProgress, 1, "no repair answers the crash inside the grace, so the record stands at its attempt")
		requireWakeWithin(t, h, 20*time.Second, "the pass must come back when the grace ends")

		h.clk.Step(30 * time.Second)
		passSelects(t, h, "the pod past the grace opens the repair")
		requireRemembered(t, h)
		requireRecordReads(t, h, workload.RetryBlockBackoff, 2, "the death of the attempt's own set counts once, at the pass the repair opens")
		requireWakeWithin(t, h, 40*time.Second, "the rebuild waits for the backoff")

		h.clk.Step(40 * time.Second)
		passSelects(t, h, "the backoff is due and the pod still waits, so the rebuild opens")
		requireRebuildOpen(t, h)
		requireRecordReads(t, h, workload.RetryBlockRetryInProgress, 2, "the rebuild is the record's second attempt, with no further count")
	})
	t.Run("a set built before the retry time: remembered at the crash, rebuilt past the grace inside the open attempt, uncounted", func(t *testing.T) {
		h := newRolledRunnerCrash(t, workload.RestartPolicyNone, 85*time.Second, false /* waiting in CrashLoopBackOff */)
		h.blocks = []workload.RetryBlock{openAttemptAt(h.clk.Now().Add(-80 * time.Second))}

		passSelects(t, h, "the first sighting selects the row to remember the crash")
		requireRemembered(t, h)
		requireRecordReads(t, h, workload.RetryBlockRetryInProgress, 1, "a set the attempt never admitted spends nothing")

		h.clk.Step(30 * time.Second)
		passSelects(t, h, "the pod past the grace is rebuilt as the attempt's next rebuild")
		requireRebuildOpen(t, h)
		requireRecordReads(t, h, workload.RetryBlockRetryInProgress, 1, "the rebuild stays inside the open attempt, with no count")
	})
}

// A revision on hold can prevent the first pod of a rebuild from being created.

// olderRevisionName is a revision the row ran before the fixture revision
// became the roll target: a stored revision of its own, so a rebuild on it
// renders.
const olderRevisionName = "llama-70b-engine-older"

// heldRepairOpenedAt is when the fixture's repair started; a record's
// holding failure is dated against it.
var heldRepairOpenedAt = time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC)

// heldRepairFixture is a repair at the pass that reaches its rebuild: the
// row Restarting at set number 2 with the failure that opened the repair
// on it, the old set gone, pods the case supplies, and the retry records
// the pass observes. The InstanceFailed warnings the pass emits are
// collected.
func heldRepairFixture(t *testing.T, gang bool, running string, blocks []workload.RetryBlock, pods ...client.Object) (client.Client, *workload.ReconcileInput, workload.ComponentPlan, *[]string) {
	t.Helper()
	resetExpectations(t)
	isvc, ir := isvcReadyAtIncarnation("llama-70b", "prod", 1)
	runner := "default"
	if gang {
		runner = "leader"
	}
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:           0,
		Incarnation:     2,
		Phase:           v1beta1.OMENativeInstanceRestarting,
		RunningRevision: running,
		Operation:       &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationRestart, Step: "Drain", Reason: "runner restarted after Ready", StartedAt: metav1.NewTime(heldRepairOpenedAt)},
		LastFailure:     &v1beta1.InstanceTermination{PodName: query.PodName(isvc.Name, workload.ComponentEngine, 0, runner, 0), ContainerName: "main", Reason: "Error", ExitCode: ptr.To(int32(1))},
	}
	objs := []client.Object{isvc, ir, fixtureRevision(t, isvc), storedRevision(t, isvc, olderRevisionName, fixtureTemplate(), nil)}
	objs = append(objs, pods...)
	c := newFakeClient(t, objs...)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	input.ObservedState.RetryBlocks = blocks
	var warnings []string
	input.WarnInstanceFailed = func(idx int32, pod, reason string) {
		warnings = append(warnings, fmt.Sprintf("instance=%d pod=%s %s", idx, pod, reason))
	}
	plan := buildPlanSinglePodEngineForRestart(c, isvc)
	if gang {
		plan = buildPlanGangEngine(workload.RestartPolicyRecreateInstance)
	}
	return c, &input, plan, &warnings
}

// heldRecord is a record held by a failure a minute after the repair
// opened.
func heldRecord(rev string) workload.RetryBlock {
	return workload.RetryBlock{TargetRevision: rev, State: workload.RetryBlockHeld, AttemptsStarted: 1, Reason: "Error", LastFailureAt: ptr.To(metav1.NewTime(heldRepairOpenedAt.Add(time.Minute)))}
}

// heldRecordBeforeTheRepair is a record held by a failure a minute before
// the repair opened.
func heldRecordBeforeTheRepair(rev string) workload.RetryBlock {
	return workload.RetryBlock{TargetRevision: rev, State: workload.RetryBlockHeld, AttemptsStarted: 1, Reason: "Error", LastFailureAt: ptr.To(metav1.NewTime(heldRepairOpenedAt.Add(-time.Minute)))}
}

func fixtureRevisionName() string { return "llama-70b-engine-" + testRevisionHash }

func podsIn(t *testing.T, c client.Client) []corev1.Pod {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	return pods.Items
}

func rowOf(c client.Client, isvcName string) v1beta1.OMENativeInstanceStatus {
	isvc := minimalISVC(isvcName, "prod", 1)
	return instanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
}

func runRepairPass(t *testing.T, c client.Client, input workload.ReconcileInput, plan workload.ComponentPlan, withTarget bool) {
	t.Helper()
	target := fixtureRevision(t, minimalISVC("llama-70b", "prod", 1))
	if !withTarget {
		target = nil
	}
	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c}, input, plan, plan.Instances[0], target, "trigger"); err != nil {
		t.Fatalf("Restart: %v", err)
	}
}

// A repair reaches its first create and finds the retry record of the
// revision it would rebuild held by a failure that landed after the
// repair opened: another Instance's crash spent the record's last attempt
// after the trigger read a record that admitted the rebuild. The repair
// builds nothing and writes the row Failed with no operation, keeping the
// failure it last recorded, and one InstanceFailed warning names the held
// revision. A member of the rebuilt set in a terminal phase is removed
// before the record is read, the restart trigger leaves the stopped row alone, and a roll
// target held as well is not followed, so the row's own revision is the
// one named.
//
// Cells: instance/Restart/Drain/gate.deny[Held]/before
func TestRestart_HeldRevisionBeforeTheFirstCreate_BuildsNoSet(t *testing.T) {
	t.Run("single-pod Instance, no pod left, its revision held", func(t *testing.T) {
		c, input, plan, warnings := heldRepairFixture(t, false, fixtureRevisionName(), []workload.RetryBlock{heldRecord(fixtureRevisionName())})
		runRepairPass(t, c, *input, plan, false)
		assertStoppedOnTheHold(t, c, *warnings, "llama-70b-engine-0-default-0", "Error")
	})
	t.Run("leader+worker gang, no pod left, its revision held", func(t *testing.T) {
		c, input, plan, warnings := heldRepairFixture(t, true, fixtureRevisionName(), []workload.RetryBlock{heldRecord(fixtureRevisionName())})
		runRepairPass(t, c, *input, plan, false)
		assertStoppedOnTheHold(t, c, *warnings, "llama-70b-engine-0-leader-0", "Error")
	})
	t.Run("after the stop the restart trigger leaves the row alone: the Create pass owns it", func(t *testing.T) {
		c, input, plan, warnings := heldRepairFixture(t, false, fixtureRevisionName(), []workload.RetryBlock{heldRecord(fixtureRevisionName())})
		runRepairPass(t, c, *input, plan, false)
		assertStoppedOnTheHold(t, c, *warnings, "llama-70b-engine-0-default-0", "Error")
		next := refreshInput(c, *input)
		if needs, reason := ops.DetectRestartTriggerWithPods(next, plan, plan.Instances[0], nil); needs {
			t.Fatalf("the restart trigger selected the stopped row again (%q); a Failed row with no operation is the Create pass's", reason)
		}
	})
	t.Run("a rebuilt member in a terminal phase is removed first, and the next pass stops on the hold", func(t *testing.T) {
		leader := gangPod(minimalISVC("llama-70b", "prod", 1), 0, "leader", 0, 2, false, false)
		leader.UID = "rebuilt-leader"
		leader.Status.Phase = corev1.PodFailed
		c, input, plan, warnings := heldRepairFixture(t, true, fixtureRevisionName(), []workload.RetryBlock{heldRecord(fixtureRevisionName())}, leader)
		runRepairPass(t, c, *input, plan, false)
		if got := len(podsIn(t, c)); got != 0 {
			t.Fatalf("the first pass left %d pod(s), want the member in a terminal phase removed and nothing created", got)
		}
		if row := rowOf(c, "llama-70b"); row.Phase != v1beta1.OMENativeInstanceRestarting {
			t.Fatalf("the first pass wrote the row %q, want the repair still open while the name is freed", row.Phase)
		}
		*input = refreshInput(c, *input)
		runRepairPass(t, c, *input, plan, false)
		// The removed member never ran, so its pod-level record does not
		// replace the exit the repair answers, and the stop names that exit.
		assertStoppedOnTheHold(t, c, *warnings, "llama-70b-engine-0-leader-0", "Error")
	})
	t.Run("the row's revision held and the roll target held too: the rebuild cannot follow the target and stops", func(t *testing.T) {
		c, input, plan, warnings := heldRepairFixture(t, false, olderRevisionName, []workload.RetryBlock{heldRecord(olderRevisionName), heldRecord(fixtureRevisionName())})
		runRepairPass(t, c, *input, plan, true)
		assertStoppedOnTheHold(t, c, *warnings, "llama-70b-engine-0-default-0", "Error")
		if !strings.Contains((*warnings)[0], olderRevisionName) {
			t.Errorf("the warning names %q, want the row's own revision %s", (*warnings)[0], olderRevisionName)
		}
	})
}

// The same pass builds its set when the record admits it: a record in
// backoff stops nothing; a record held before the repair opened was read
// by the trigger, which admitted the rebuild; a rebuilt set with a live
// member is finished; a rebuild that follows an open roll target asks
// about the target, not the row's revision; and a roll target held on its
// own is not followed, so the set is built on the row's revision.
//
// Cells: instance/Restart/Drain/gate.deny[Held]/before, instance/Restart/Drain/timer.retryAt/before
func TestRestart_HeldRevisionBeforeTheFirstCreate_StillBuilds(t *testing.T) {
	t.Run("the pass just held the roll target so the repair builds the version it ran", func(t *testing.T) {
		c, input, plan, warnings := heldRepairFixture(t, false, olderRevisionName, nil)
		input.RetryHolds = make(map[string]int32)
		input.RetryHoldCommitted(fixtureRevisionName(), 3, "runner exited")
		runRepairPass(t, c, *input, plan, true)
		assertBuilt(t, c, *warnings, 1, query.RevisionHashFromControllerRevisionName(olderRevisionName))
	})
	t.Run("a partially built gang waits out the pass that wrote the hold", func(t *testing.T) {
		rev := fixtureRevisionName()
		c, input, plan, warnings := heldRepairFixture(t, true, rev, nil)
		leader := gangPod(input.OwnerObject.(*v1beta1.InferenceService), 0, workload.RunnerLeader, 0, 2, false, false)
		leader.UID, leader.Status.Phase = "rebuilt-leader", corev1.PodRunning
		if err := c.Create(t.Context(), leader); err != nil {
			t.Fatal(err)
		}
		input.RetryHolds = make(map[string]int32)
		input.RetryHoldCommitted(rev, 3, "runner exited")
		runRepairPass(t, c, *input, plan, false)
		pods := podsIn(t, c)
		if len(pods) != 1 || pods[0].UID != leader.UID {
			t.Fatalf("want only the original leader at the end of the pass, got %v", pods)
		}
		next := refreshInput(c, *input)
		next.ObservedState.RetryBlocks = []workload.RetryBlock{heldRecord(rev)}
		runRepairPass(t, c, next, plan, false)
		assertBuilt(t, c, *warnings, 2, testRevisionHash)
	})
	t.Run("a record in backoff stops nothing: the set is built at the row's revision", func(t *testing.T) {
		backoff := workload.RetryBlock{TargetRevision: fixtureRevisionName(), State: workload.RetryBlockBackoff, AttemptsStarted: 1, Reason: "Error", LastFailureAt: ptr.To(metav1.NewTime(heldRepairOpenedAt.Add(time.Minute)))}
		c, input, plan, warnings := heldRepairFixture(t, false, fixtureRevisionName(), []workload.RetryBlock{backoff})
		runRepairPass(t, c, *input, plan, false)
		assertBuilt(t, c, *warnings, 1, testRevisionHash)
	})
	t.Run("a record held before the repair opened was read by the trigger: the set is built", func(t *testing.T) {
		c, input, plan, warnings := heldRepairFixture(t, true, fixtureRevisionName(), []workload.RetryBlock{heldRecordBeforeTheRepair(fixtureRevisionName())})
		runRepairPass(t, c, *input, plan, false)
		assertBuilt(t, c, *warnings, 2, testRevisionHash)
	})
	t.Run("a rebuilt set with a live member is finished: the missing member is created under the hold", func(t *testing.T) {
		leader := gangPod(minimalISVC("llama-70b", "prod", 1), 0, "leader", 0, 2, false, false)
		leader.UID = "rebuilt-leader"
		leader.Status.Phase = corev1.PodRunning
		c, input, plan, warnings := heldRepairFixture(t, true, fixtureRevisionName(), []workload.RetryBlock{heldRecord(fixtureRevisionName())}, leader)
		runRepairPass(t, c, *input, plan, false)
		assertBuilt(t, c, *warnings, 2, testRevisionHash)
	})
	t.Run("the row's revision held while the rebuild follows an open roll target: built at the target", func(t *testing.T) {
		c, input, plan, warnings := heldRepairFixture(t, false, olderRevisionName, []workload.RetryBlock{heldRecord(olderRevisionName)})
		runRepairPass(t, c, *input, plan, true)
		assertBuilt(t, c, *warnings, 1, testRevisionHash)
	})
	t.Run("only the roll target held: the rebuild keeps the row's revision and builds on it", func(t *testing.T) {
		c, input, plan, warnings := heldRepairFixture(t, false, olderRevisionName, []workload.RetryBlock{heldRecord(fixtureRevisionName())})
		runRepairPass(t, c, *input, plan, true)
		assertBuilt(t, c, *warnings, 1, query.RevisionHashFromControllerRevisionName(olderRevisionName))
	})
}

// refreshInput re-reads the rows the previous pass wrote, as the next
// reconcile would.
func refreshInput(c client.Client, input workload.ReconcileInput) workload.ReconcileInput {
	fresh := buildTestInput(minimalISVC("llama-70b", "prod", 1), c, workload.ComponentEngine)
	fresh.ObservedState.RetryBlocks = input.ObservedState.RetryBlocks
	fresh.WarnInstanceFailed = input.WarnInstanceFailed
	return fresh
}

// assertStoppedOnTheHold holds the pass to the stop: no pod, the row
// Failed with no operation and the failure the repair last recorded kept,
// one warning naming that failure and the held revision.
func assertStoppedOnTheHold(t *testing.T, c client.Client, warnings []string, failedPod, reason string) {
	t.Helper()
	if pods := podsIn(t, c); len(pods) != 0 {
		names := make([]string, 0, len(pods))
		for _, p := range pods {
			names = append(names, p.Name)
		}
		t.Fatalf("a held revision got %d pod(s) %v, want none", len(pods), names)
	}
	row := rowOf(c, "llama-70b")
	if row.Phase != v1beta1.OMENativeInstanceFailed || row.Operation != nil {
		t.Fatalf("row = phase %q operation %+v, want Failed with no operation", row.Phase, row.Operation)
	}
	if row.LastFailure == nil || row.LastFailure.PodName != failedPod || row.LastFailure.Reason != reason {
		t.Errorf("row.LastFailure = %+v, want the failure the repair recorded kept (pod %s, reason %s)", row.LastFailure, failedPod, reason)
	}
	if row.Incarnation != 2 {
		t.Errorf("the row's set number = %d, want the attempt's 2 kept", row.Incarnation)
	}
	if len(warnings) != 1 {
		t.Fatalf("InstanceFailed warnings = %v, want exactly one", warnings)
	}
	w := warnings[0]
	if !strings.HasPrefix(w, "instance=0 pod="+failedPod+" "+reason+": revision ") || !strings.Contains(w, " held after 1 failed attempts, so the repair builds no set on it") {
		t.Errorf("the warning reads %q, want the failed pod, its reason, the held revision and its spent attempts", w)
	}
}

// assertBuilt holds the pass to a rebuild: want pods at set number 2
// carrying the revision hash, the row still Restarting, no warning.
func assertBuilt(t *testing.T, c client.Client, warnings []string, want int, hash string) {
	t.Helper()
	pods := podsIn(t, c)
	if len(pods) != want {
		t.Fatalf("pods = %d, want %d", len(pods), want)
	}
	for _, p := range pods {
		if p.Labels[query.LabelInstanceIncarnation] != "2" {
			t.Errorf("pod %s carries set number %q, want the attempt's 2", p.Name, p.Labels[query.LabelInstanceIncarnation])
		}
		if p.Labels[query.LabelRevisionHash] != hash {
			t.Errorf("pod %s carries revision %q, want %q", p.Name, p.Labels[query.LabelRevisionHash], hash)
		}
	}
	if row := rowOf(c, "llama-70b"); row.Phase != v1beta1.OMENativeInstanceRestarting || row.Operation == nil {
		t.Errorf("row = phase %q operation %+v, want the repair still open", row.Phase, row.Operation)
	}
	if len(warnings) != 0 {
		t.Errorf("a rebuild the record admits warned %v, want nothing", warnings)
	}
}

// A repair records the runner's exit when the kubelet refuses another gang member.

// A repair opened for a runner that restarted after Ready records that
// exit even when a member of the gang sits in phase Failed beside it,
// refused by the kubelet before any container ran. The refused member's
// pod-level record names no container, and the rebuilt gang's next death
// is read against the record, so the exit the repair answers is what it
// keeps.
//
// Cells: instance/Ready/pod.containerRestart/before, instance/Ready/pod.admissionRejected[UnexpectedAdmissionError]/before
func TestRestart_RecordsTheRunnersExitOverAMemberTheKubeletRefused(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	readySince := metav1.NewTime(time.Now().Add(-40 * time.Second).Truncate(time.Second))
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2,
		RunningRevision: fixtureRevisionName(), ReadySince: &readySince,
	})
	died := readySince.Add(10 * time.Second)
	leader := gangPod(isvc, 0, "leader", 0, 2, true, true)
	leader.UID = "leader-pod-uid"
	leader.Status.Phase = corev1.PodRunning
	leader.Status.ContainerStatuses = []corev1.ContainerStatus{
		runnerStatus(constants.MainContainerName, died.Add(2*time.Second), &corev1.ContainerStateTerminated{
			Reason: "Error", ExitCode: 1, FinishedAt: metav1.NewTime(died),
		}),
	}
	worker := rejectedPod(gangPod(isvc, 0, "worker", 0, 2, false, false))
	worker.UID = "worker-pod-uid"
	c := newFakeClient(t, isvc, ir, leader, worker)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyRecreateInstance)

	fires, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{leader, worker})
	if !fires || !strings.Contains(reason, "restarted after Ready") {
		t.Fatalf("trigger = (%t, %q), want the runner's restart after Ready", fires, reason)
	}
	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c, APIReader: c}, input, plan, plan.Instances[0], nil, reason); err != nil {
		t.Fatalf("Restart: %v", err)
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceRestarting || s.LastFailure == nil {
		t.Fatalf("row = %+v, want Restarting with the exit recorded", s)
	}
	if s.LastFailure.PodName != leader.Name || s.LastFailure.ContainerName != constants.MainContainerName || s.LastFailure.ExitCode == nil || *s.LastFailure.ExitCode != 1 {
		t.Errorf("LastFailure = %+v, want the leader's exit %s/%s (exit 1), not the refused worker's pod-level record", s.LastFailure, leader.Name, constants.MainContainerName)
	}
}

// A repair opened for a runner restart the kubelet shows no termination
// for yet (the new run's start is on the container status, the run that
// ended is not) records the runner with its exit unobserved, ahead of a
// member of the gang that sits in phase Failed beside it, refused before
// any container ran.
//
// Cells: instance/Ready/pod.containerRestart/before
func TestRestart_RecordsTheRunnersUnobservedExitOverAMemberTheKubeletRefused(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	readySince := metav1.NewTime(time.Now().Add(-40 * time.Second).Truncate(time.Second))
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2,
		RunningRevision: fixtureRevisionName(), ReadySince: &readySince,
	})
	leader := gangPod(isvc, 0, "leader", 0, 2, true, true)
	leader.UID = "leader-pod-uid"
	leader.Status.Phase = corev1.PodRunning
	leader.Status.ContainerStatuses = []corev1.ContainerStatus{runnerStatus(constants.MainContainerName, readySince.Add(12*time.Second), nil)}
	worker := rejectedPod(gangPod(isvc, 0, "worker", 0, 2, false, false))
	worker.UID = "worker-pod-uid"
	c := newFakeClient(t, isvc, ir, leader, worker)
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyRecreateInstance)

	fires, reason := ops.DetectRestartTriggerWithPods(input, plan, plan.Instances[0], []*corev1.Pod{leader, worker})
	if !fires || !strings.Contains(reason, "restarted after Ready") {
		t.Fatalf("trigger = (%t, %q), want the runner's restart after Ready", fires, reason)
	}
	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c, APIReader: c}, input, plan, plan.Instances[0], nil, reason); err != nil {
		t.Fatalf("Restart: %v", err)
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceRestarting || s.LastFailure == nil {
		t.Fatalf("row = %+v, want Restarting with the exit recorded", s)
	}
	if s.LastFailure.PodName != leader.Name || s.LastFailure.ContainerName != constants.MainContainerName || s.LastFailure.Reason != workload.RunnerExitUnobservedReason {
		t.Errorf("LastFailure = %+v, want the leader named with its exit unobserved, not the refused worker's pod-level record", s.LastFailure)
	}
}

// A repair rebuilding a gang for its runner's exit keeps that exit on the
// row when the kubelet refuses one of the rebuilt members: the refused
// member is deleted for its replacement with the attempt's retry count
// raised, and the record the rebuilt gang's next death is read against
// still names the runner's container.
//
// Cells: instance/Restart/Drain/pod.admissionRejected[UnexpectedAdmissionError]/before
func TestRestart_ReplacingARefusedRebuiltMemberKeepsTheRunnersExit(t *testing.T) {
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	exitCode := int32(1)
	leader := gangPod(isvc, 0, "leader", 0, 2, false, false)
	leader.UID = "leader-pod-uid"
	leader.Status.Phase = corev1.PodPending
	exit := v1beta1.InstanceTermination{
		PodName: leader.Name, ContainerName: constants.MainContainerName, Reason: "Error", ExitCode: &exitCode,
		Time: metav1.NewTime(now.Add(-30 * time.Second)),
	}
	ir := instanceIR(isvc, workload.ComponentEngine, v1beta1.OMENativeInstanceStatus{
		Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceRestarting, PodCount: 2,
		RunningRevision: fixtureRevisionName(), LastFailure: &exit,
		Operation: &v1beta1.InstanceOperation{
			ID: "restart-0-1", Type: v1beta1.InstanceOperationRestart, Step: "Drain",
			Reason:    "pod " + leader.Name + " container " + constants.MainContainerName + " restarted after Ready: Error (exit 1)",
			StartedAt: exit.Time, LastProgressAt: exit.Time, Deadline: metav1.NewTime(now.Add(time.Hour)),
		},
	})
	worker := rejectedPod(gangPod(isvc, 0, "worker", 0, 2, false, false))
	worker.UID = "worker-pod-uid"
	worker.CreationTimestamp = metav1.NewTime(now.Add(-20 * time.Second))
	c := newFakeClient(t, isvc, ir, leader, worker, fixtureRevision(t, isvc))
	input := buildTestInput(isvc, c, workload.ComponentEngine)
	plan := buildPlanGangEngine(workload.RestartPolicyRecreateInstance)

	if _, err := ops.Restart(context.Background(), workload.Deps{Client: c, APIReader: c}, input, plan, plan.Instances[0], nil, "trigger"); err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if podExists(c, worker) {
		t.Fatalf("the refused worker %s must be deleted for its replacement", worker.Name)
	}
	s := findInstanceStatusOnIR(c, isvc, workload.ComponentEngine, 0)
	if s == nil || s.Phase != v1beta1.OMENativeInstanceRestarting || s.Operation == nil || s.Operation.RetryCount != 1 {
		t.Fatalf("row = %+v, want the repair still in flight with its retry count raised once", s)
	}
	if s.LastFailure == nil || s.LastFailure.PodName != leader.Name || s.LastFailure.ContainerName != constants.MainContainerName {
		t.Errorf("LastFailure = %+v, want the leader's exit kept over the refused worker's pod-level record", s.LastFailure)
	}
}

// The revision chosen for a rebuild determines how a refused pod is retried.

// refusedRebuild is a gang Instance (a leader and a worker) that served
// the revision it records for three hours and then lost its worker. The
// repair opens, drains and deletes the leader, and the next pass issues
// the rebuild creates. With rolled, a roll to a second revision is open,
// so the rebuild follows that target instead of the revision the Instance
// ran.
type refusedRebuild struct {
	t      *testing.T
	isvc   *v1beta1.InferenceService
	c      client.Client
	plan   workload.ComponentPlan
	served *appsv1.ControllerRevision
	target *appsv1.ControllerRevision
	clock  *clocktesting.FakeClock
	spec   *corev1.PodSpec
	worker *corev1.PodSpec
	// blocks are the retry records persisted across passes.
	blocks []workload.RetryBlock
	reason string
}

func newRefusedRebuild(t *testing.T, rolled bool) *refusedRebuild {
	t.Helper()
	resetExpectations(t)
	isvc := minimalISVC("llama-70b", "prod", 1)
	c := newFakeClient(t, isvc, instanceIR(isvc, workload.ComponentEngine))
	f := &refusedRebuild{
		t:      t,
		isvc:   isvc,
		c:      c,
		plan:   buildPlanGangEngine(workload.RestartPolicyRecreateInstance),
		clock:  clocktesting.NewFakeClock(time.Now().Truncate(time.Second)),
		spec:   &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime:v1"}}},
		worker: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime-worker:v1"}}},
	}
	f.served = mintEngineRevision(t, c, isvc, f.spec, f.worker)
	f.target = f.served
	if rolled {
		f.spec = &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime:v2"}}}
		f.worker = &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime-worker:v2"}}}
		f.target = mintEngineRevision(t, c, isvc, f.spec, f.worker)
	}

	// The gang promoted on the served revision three hours ago.
	readySince := metav1.NewTime(f.clock.Now().Add(-3 * time.Hour))
	ir := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: irName(isvc, workload.ComponentEngine)}
	if err := c.Get(context.Background(), key, ir); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
		RunningRevision: f.served.Name, ReadySince: &readySince, PodCount: 2,
	}}
	if err := c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("write the promoted row: %v", err)
	}
	// The worker is lost; the leader still serves.
	leader := gangPod(isvc, 0, "leader", 0, 1, true, true)
	leader.UID = k8stypes.UID("leader-served")
	leader.Labels[query.LabelRevisionHash] = query.RevisionOf(f.served).Hash()
	if err := c.Create(context.Background(), leader); err != nil {
		t.Fatalf("seed the surviving leader: %v", err)
	}
	return f
}

// input is a fresh pass input over the rows and the retry records as
// persisted, the fake clock, and a three-attempt retry schedule starting
// at one minute.
func (f *refusedRebuild) input() workload.ReconcileInput {
	input := buildTestInput(f.isvc, f.c, workload.ComponentEngine)
	input.DesiredSpec.PodSpec, input.DesiredSpec.WorkerPodSpec = f.spec, f.worker
	input.ObservedState.UpdateRevision = f.target.Name
	input.Clock = f.clock
	input.UpdateRetryPolicy = &workload.RetryPolicy{MaxAttempts: 3, InitialDelay: time.Minute, MaxDelay: 10 * time.Minute, Multiplier: 2}
	input.PassWake = &workload.PassWake{}
	input.ObservedState.RetryBlocks = append([]workload.RetryBlock(nil), f.blocks...)
	retryBlockStore(&input, &f.blocks)
	if row := input.ObservedState.Instance(0); row != nil {
		f.plan.Instances[0].Incarnation = row.Incarnation
	}
	return input
}

// charged names the revisions that hold a retry record.
func (f *refusedRebuild) charged() []string {
	names := make([]string, 0, len(f.blocks))
	for _, b := range f.blocks {
		names = append(names, b.TargetRevision)
	}
	return names
}

func (f *refusedRebuild) row() *v1beta1.OMENativeInstanceStatus {
	return findInstanceStatusOnIR(f.c, f.isvc, workload.ComponentEngine, 0)
}

func (f *refusedRebuild) pods() []corev1.Pod {
	f.t.Helper()
	pods := &corev1.PodList{}
	if err := f.c.List(context.Background(), pods, client.InNamespace(f.isvc.Namespace)); err != nil {
		f.t.Fatalf("list pods: %v", err)
	}
	return pods.Items
}

// restart runs one restart pass with the client given.
func (f *refusedRebuild) restart(c client.Client, recorder record.EventRecorder) (workload.ReconcileInput, error) {
	f.t.Helper()
	input := f.input()
	workload.DefaultExpectations.Forget(f.isvc.Namespace, f.isvc.Name, workload.ComponentEngine, 0)
	_, err := ops.Restart(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, f.plan, f.plan.Instances[0], f.target, f.reason)
	return input, err
}

// driveToRebuild opens the repair on the lost worker and runs it until the
// old leader is gone, which is the pass before the rebuild creates.
func (f *refusedRebuild) driveToRebuild() {
	f.t.Helper()
	input := f.input()
	needs, reason, err := ops.DetectRestartTrigger(context.Background(), workload.Deps{Client: f.c}, input, f.plan, f.plan.Instances[0])
	if err != nil {
		f.t.Fatalf("DetectRestartTrigger: %v", err)
	}
	if !needs || !strings.Contains(reason, "below desired") {
		f.t.Fatalf("trigger = (%t, %q), want the repair of the gang short of its worker", needs, reason)
	}
	f.reason = reason
	for pass := 0; pass < 4 && len(f.pods()) > 0; pass++ {
		if _, err := f.restart(f.c, nil); err != nil {
			f.t.Fatalf("pass %d: Restart: %v", pass, err)
		}
	}
	row := f.row()
	if len(f.pods()) != 0 || row == nil || row.Phase != v1beta1.OMENativeInstanceRestarting || row.Incarnation != 2 {
		f.t.Fatalf("row = %+v with %d pod(s), want the repair open at incarnation=2 with the old gang gone", row, len(f.pods()))
	}
}

// refusePodCreates wraps c so every pod create is refused with err.
func refusePodCreates(t *testing.T, c client.Client, err error) client.Client {
	t.Helper()
	base, ok := c.(client.WithWatch)
	if !ok {
		t.Fatalf("fixture client %T does not implement client.WithWatch", c)
	}
	return interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, isPod := obj.(*corev1.Pod); isPod {
				return err
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
}

// invalidPodSpec is a validating admission answer: the apiserver refuses
// the pod object itself.
func invalidPodSpec() error {
	return apierrors.NewInvalid(schema.GroupKind{Kind: "Pod"}, "engine-pod", nil)
}

// recordedEvents drains the fake recorder.
func recordedEvents(rec *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

// TestRestart_RefusedRebuildOfTheRevisionTheInstanceRan_RetriesOnTheRepairsSchedule:
// a gang (a leader and a worker) served version 1 for hours and lost its
// worker; the repair drained the leader, and a validating webhook refuses
// the first rebuild create as an invalid pod spec. Version 1 served, so
// the refusal is the cluster's answer and not the revision's: no retry
// block is written for version 1, the repair keeps its attempt at Failed
// with the refusal as its failure, the Create pass leaves the row alone,
// and the repair issues the create again when its own schedule comes due
// (one minute after the refusal under the test's schedule), naming the
// refusal in the reason the new attempt opens with.
//
// Cells: instance/Restart/Drain/api.invalid/before, instance/Failed/Repair/timer.repairRetry/before
func TestRestart_RefusedRebuildOfTheRevisionTheInstanceRan_RetriesOnTheRepairsSchedule(t *testing.T) {
	f := newRefusedRebuild(t, false)
	f.driveToRebuild()

	rec := record.NewFakeRecorder(32)
	if _, err := f.restart(refusePodCreates(t, f.c, invalidPodSpec()), rec); err != nil {
		t.Fatalf("Restart: %v (a classified refusal is read, not returned)", err)
	}
	refusedAt := f.clock.Now()
	if len(f.blocks) != 0 {
		t.Fatalf("retry blocks charged = %v, want none: the revision served, so the refusal is not its failure", f.charged())
	}
	row := f.row()
	if row == nil || row.Phase != v1beta1.OMENativeInstanceFailed ||
		row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationRestart || row.Operation.RetryCount != 0 {
		t.Fatalf("row = %+v, want Failed with the repair's attempt kept", row)
	}
	if !row.Operation.Deadline.IsZero() {
		t.Fatalf("deadline = %v on the Failed row, want none: the repair's next attempt writes its own", row.Operation.Deadline)
	}
	if row.LastFailure == nil || row.LastFailure.Reason != workload.RejectionReasonInvalidPodSpec || row.LastFailure.PodName != "" ||
		!strings.Contains(row.LastFailure.Message, "is invalid") {
		t.Fatalf("lastFailure = %+v, want the apiserver's refusal naming no pod", row.LastFailure)
	}
	events := recordedEvents(rec)
	if len(events) != 1 || !strings.Contains(events[0], "InstanceRejected") || !strings.Contains(events[0], "the repair retries on its own schedule") {
		t.Fatalf("events = %q, want one InstanceRejected saying the repair retries on its own schedule", events)
	}

	// Before the schedule comes due, no pass rebuilds the row: the Create
	// pass leaves it, and the restart trigger deposits the remaining wait.
	input := f.input()
	if _, err := ops.Create(context.Background(), workload.Deps{Client: f.c}, input, f.plan, f.target); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if pods := f.pods(); len(pods) != 0 {
		t.Fatalf("the Create pass built %d pod(s) under a repair that waits for its own retry", len(pods))
	}
	if again := f.row(); again.Operation == nil || again.Operation.Type != v1beta1.InstanceOperationRestart {
		t.Fatalf("row = %+v, want the repair's attempt still kept after the Create pass", again)
	}
	input = f.input()
	waiting := input.ObservedState.Instance(0)
	if workload.RepairWaitsOnWorkload(waiting) {
		t.Fatalf("the refusal must not read as a cause the kubelet retries in place: no pod exists")
	}
	if at, owed := ops.RepairRetryAt(input, waiting); !owed || !at.Equal(refusedAt.Add(time.Minute)) {
		t.Fatalf("RepairRetryAt = (%v, %t), want one minute after the refusal at %v", at, owed, refusedAt)
	}
	if needs, reason := ops.DetectRestartTriggerWithPods(input, f.plan, f.plan.Instances[0], nil); needs {
		t.Fatalf("restart trigger = (%t, %q) right after the refusal, want the repair to wait for its schedule", needs, reason)
	}
	if got := input.PassWake.Pending(); got != time.Minute {
		t.Fatalf("pass wait = %v, want the minute left on the repair's schedule", got)
	}

	// The schedule comes due: the repair starts again, says what refused
	// the last attempt, and the create goes through this time.
	f.clock.Step(time.Minute)
	input = f.input()
	needs, reason := ops.DetectRestartTriggerWithPods(input, f.plan, f.plan.Instances[0], nil)
	if !needs || !strings.Contains(reason, "(attempt 1) after") || !strings.Contains(reason, "is invalid") {
		t.Fatalf("restart trigger = (%t, %q), want the second attempt naming the refusal", needs, reason)
	}
	f.reason = reason
	if _, err := f.restart(f.c, nil); err != nil {
		t.Fatalf("Restart (second attempt): %v", err)
	}
	row = f.row()
	if row == nil || row.Phase != v1beta1.OMENativeInstanceRestarting || row.Incarnation != 3 ||
		row.Operation == nil || row.Operation.RetryCount != 1 || row.RunningRevision != f.served.Name {
		t.Fatalf("row = %+v, want the repair's second attempt open at incarnation=3 on the served revision", row)
	}
	pods := f.pods()
	if len(pods) != 2 {
		t.Fatalf("pods = %d, want the rebuilt leader and worker", len(pods))
	}
	for _, pod := range pods {
		if pod.Labels["ome.io/instance-incarnation"] != "3" || pod.Labels[query.LabelRevisionHash] != query.RevisionOf(f.served).Hash() {
			t.Errorf("pod %s labels = %v, want incarnation=3 on the served revision", pod.Name, pod.Labels)
		}
	}
	if len(f.blocks) != 0 {
		t.Fatalf("retry blocks charged = %v, want none through the second attempt", f.charged())
	}
}

// TestRestart_RefusedRebuildFollowingTheRollTarget_ChargesTheTarget: the
// same gang loses its worker while a roll to version 2 is open, so the
// repair's rebuild follows the roll target. That create is the push's
// first at version 2, and a refusal of it charges version 2's retry block
// and ends the attempt as any push's refused create does; the block then
// paces the next try.
//
// Cells: instance/Restart/Drain/api.invalid/before
func TestRestart_RefusedRebuildFollowingTheRollTarget_ChargesTheTarget(t *testing.T) {
	f := newRefusedRebuild(t, true)
	f.driveToRebuild()

	rec := record.NewFakeRecorder(32)
	if _, err := f.restart(refusePodCreates(t, f.c, invalidPodSpec()), rec); err != nil {
		t.Fatalf("Restart: %v (a classified refusal is read, not returned)", err)
	}
	if len(f.blocks) != 1 || f.blocks[0].TargetRevision != f.target.Name || f.blocks[0].AttemptsStarted != 1 {
		t.Fatalf("retry blocks charged = %+v, want the roll target %s once", f.blocks, f.target.Name)
	}
	row := f.row()
	if row == nil || row.Phase != v1beta1.OMENativeInstanceFailed || row.Operation != nil ||
		row.LastFailure == nil || row.LastFailure.Reason != workload.RejectionReasonInvalidPodSpec {
		t.Fatalf("row = %+v, want Failed with the attempt ended on the refusal", row)
	}
	events := recordedEvents(rec)
	if len(events) != 1 || !strings.Contains(events[0], "held for retry") {
		t.Fatalf("events = %q, want one InstanceRejected holding the roll target", events)
	}
}

func TestRestart_ReportsTheRunnerWaitAfterASetupRetry(t *testing.T) {
	h := newRolledRunnerCrash(t, workload.RestartPolicyNone, crashLoopWindow-20*time.Second, false)
	before := h.pod.DeepCopy()
	runner := &h.pod.Status.ContainerStatuses[0]
	runner.LastTerminationState.Terminated.ExitCode = 0
	runner.LastTerminationState.Terminated.Reason = "Completed"
	wait := runner.State.Waiting.DeepCopy()
	h.pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{
		Name: "prepare",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Reason: "Completed", FinishedAt: h.readySince,
		}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, FinishedAt: metav1.NewTime(h.readySince.Add(-time.Second)),
		}},
	}}
	if err := h.c.Status().Patch(t.Context(), h.pod, client.MergeFrom(before)); err != nil {
		t.Fatal(err)
	}
	selected, _ := h.pass()
	report := h.row().LastFailure
	if !selected || report == nil || report.ContainerName != constants.MainContainerName ||
		report.Reason != wait.Reason || report.Message != wait.Message || report.ExitCode != nil {
		t.Fatalf("the node is delaying the runner's restart, got %+v", report)
	}
}
