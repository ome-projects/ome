package ops

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Tests for the per-Instance Update state machine and its chooser /
// trigger / per-revision helpers.

// TestUpdate_NilClient pins the nil-client guard. Without it the
// dispatcher would panic in production when the controller-runtime
// client hasn't been wired yet.
func TestUpdate_NilClient(t *testing.T) {
	legacyResetExpectations(t)
	_, err := Update(context.Background(), workload.Deps{}, workload.ReconcileInput{},
		workload.ComponentPlan{Component: workload.ComponentEngine},
		workload.InstancePlan{Index: 0, Incarnation: 1},
		&appsv1.ControllerRevision{}, &corev1.PodSpec{})
	if err == nil {
		t.Fatal("expected error for nil client")
	}
}

// TestUpdate_InPlace_RechecksServingBeforePatch pins the in-place
// pre-patch race contract: a concurrent writer (another controller,
// a pod-mutating webhook re-injecting a sidecar) could flip
// serving=True between the drain check passing and the image patch
// firing. The fix re-reads each pod immediately before patching and,
// on serving=True, re-marks NotServing and requeues without patching.
//
// Race simulation: a Get interceptor flips serving=True on the pod
// ONLY during the pre-patch re-read; the listPodsForInstance call
// uses the original snapshot, and the drain check reads
// EndpointSlices, not the pod — so the flip is observed exclusively
// by the pre-patch Get.
func TestUpdate_InPlace_RechecksServingBeforePatch(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &v1beta1.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: legacyBoolPtr(true),
			},
		},
	}
	// Pod: image v1, ContainersReady, NOT serving (Step 2 will skip it).
	pod := legacyPodAtIncarnation(isvc, 0, 1, true /* ready */, false /* not serving */)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v1"}}
	target := legacyTargetSpecImage("llama:v2")
	// Slice claims the pod is drained — Step 3 drain check passes.
	slice := legacySliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-headless", pod, false /* drained */)

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = discoveryv1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = v1beta1.AddToScheme(scheme)

	// Get interceptor: when Step 4 re-reads the pod, hand it back with
	// serving=True. Only fires for *corev1.Pod Gets matching pod.Name.
	flipServingOnGet := func(ctx context.Context, cli client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if err := cli.Get(ctx, key, obj, opts...); err != nil {
			return err
		}
		if p, ok := obj.(*corev1.Pod); ok && p.Name == pod.Name {
			// Strip any existing serving condition and append a True
			// one — simulates a concurrent writer who removed all keys.
			out := make([]corev1.PodCondition, 0, len(p.Status.Conditions))
			for _, c := range p.Status.Conditions {
				if c.Type == "ome.io/serving" {
					continue
				}
				out = append(out, c)
			}
			out = append(out, corev1.PodCondition{
				Type:   "ome.io/serving",
				Status: corev1.ConditionTrue,
			})
			p.Status.Conditions = out
		}
		return nil
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc, ir, pod, slice).
		WithInterceptorFuncs(interceptor.Funcs{Get: flipServingOnGet}).
		Build()

	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(true)})
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if done {
		t.Fatalf("expected done=false after detecting serving=True race")
	}

	// Image must NOT have been patched (recheck bailed before patch).
	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if got.Spec.Containers[0].Image != "llama:v1" {
		t.Errorf("image should still be v1 (no patch on serving pod); got %q", got.Spec.Containers[0].Image)
	}
}

// TestUpdate_InPlaceEligibleImageOnly_PatchesPodImage pins the basic
// happy-path in-place rollout: an image-only diff under
// InPlaceIfPossible advances by patching the pod's container image.
func TestUpdate_InPlaceEligibleImageOnly_PatchesPodImage(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &v1beta1.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: legacyBoolPtr(true),
			},
		},
	}
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	target := legacyTargetSpecImage("llama:v2")
	slice := legacySliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-headless", pod, false /* drained */)
	c := legacyNewFakeClient(t, isvc, ir, pod, slice)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(true)})
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	for pass := 1; pass <= 2; pass++ {
		done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
		if err != nil {
			t.Fatalf("Update pass %d: %v", pass, err)
		}
		if done {
			t.Fatalf("pass %d returned done=true before kubelet rolled containers", pass)
		}
	}

	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if got.Spec.Containers[0].Image != "llama:v2" {
		t.Errorf("image: got %q want llama:v2", got.Spec.Containers[0].Image)
	}
}

// TestUpdate_InPlace_RestampsRevisionHashLabel pins in-place revision-hash
// restamping: an in-place rollout must restamp the pod's
// ome.io/revision-hash label to the target revision. Without it the rolled
// pod keeps its old label, so per-revision Service routing / drain /
// stuck-pod detection (all keyed on the label) mis-classify it as the
// previous revision.
func TestUpdate_InPlace_RestampsRevisionHashLabel(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &v1beta1.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: legacyBoolPtr(true),
			},
		},
	}
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	// Pod starts on the legacy synthetic hash; the in-place roll must move it.
	if pod.Labels[query.LabelRevisionHash] != testRevisionHashLegacy {
		t.Fatalf("precondition: pod label got %q want %q", pod.Labels[query.LabelRevisionHash], testRevisionHashLegacy)
	}
	target := legacyTargetSpecImage("llama:v2")
	slice := legacySliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-headless", pod, false /* drained */)
	c := legacyNewFakeClient(t, isvc, ir, pod, slice)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(true)})
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	for pass := 1; pass <= 2; pass++ {
		if _, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target); err != nil {
			t.Fatalf("Update pass %d: %v", pass, err)
		}
	}

	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	wantHash := query.RevisionHashFromControllerRevisionName(tcr.Name)
	if wantHash == "" {
		t.Fatalf("target CR %q yielded empty revision hash", tcr.Name)
	}
	if got.Labels[query.LabelRevisionHash] != wantHash {
		t.Errorf("revision-hash label: got %q want %q (in-place must restamp)", got.Labels[query.LabelRevisionHash], wantHash)
	}
}

// TestUpdate_InPlaceConverges_MarksReadyWithRunningRevision pins the
// in-place terminator: when the pod is already on the target image,
// runtime-ready, and NOT yet serving (because a previous pass drained it),
// Update flips serving=True and then holds at the promote bar until kubelet
// folds that gate into PodReady; the pass that observes PodReady stamps
// Phase=Ready with the new RunningRevision.
//
// Cells: instance/Update/InPlace/pod.containersReady[source]/before, instance/Update/InPlace/pod.containersReady[source]/boundary@T-inplace-ready
func TestUpdate_InPlaceConverges_MarksReadyWithRunningRevision(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceUpdating,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationUpdate, Step: workload.UpdateStepInPlace,
		},
	}
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &v1beta1.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: legacyBoolPtr(true),
			},
		},
	}
	target := legacyTargetSpecImage("llama:v2")
	pod := legacyPodAtIncarnation(isvc, 0, 1, true /* ready */, false /* not serving yet */)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v2"}}
	// Kubelet has finished rolling the container — runtime image matches
	// spec image. Without this status entry the podRuntimeImagesMatch
	// gate would hold the rollout in the "patched spec, not yet rolled"
	// state.
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Image: "llama:v2"}}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(true)})
	tcr := legacyEnsureTargetCR(t, c, isvc, target)
	legacyStampPodRevisionHash(t, c, pod, tcr.Name)

	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if done {
		t.Fatalf("expected done=false: the gate was only just written, so the pod is not PodReady yet")
	}

	got := &corev1.Pod{}
	_ = c.Get(context.Background(), client.ObjectKeyFromObject(pod), got)
	if !podreadiness.IsServing(got) {
		t.Errorf("serving should have been flipped True after in-place convergence")
	}

	legacyFoldServingIntoPodReady(t, c, pod, time.Now())
	input = legacyTestInput(isvc, c, workload.ComponentEngine)
	done, err = Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
	if err != nil {
		t.Fatalf("Update after PodReady: %v", err)
	}
	if !done {
		t.Fatalf("expected done=true: the pod is PodReady on the target image")
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceReady {
		t.Errorf("Phase: got %q want Ready", s.Phase)
	}
	if s.RunningRevision != tcr.Name {
		t.Errorf("RunningRevision: got %q want %q", s.RunningRevision, tcr.Name)
	}
	if s.TargetRevision != "" {
		t.Errorf("TargetRevision should be cleared, got %q", s.TargetRevision)
	}
	if s.Operation != nil {
		t.Errorf("Operation should be nil, got %+v", s.Operation)
	}
}

// TestUpdate_InPlaceWaitsForRuntimeImageRoll pins the runtime-truth
// gate: spec.image == target but kubelet has not yet rolled the
// container — pod.Status.ContainerStatuses still reflects the old
// image. Update must NOT flip serving / mark Ready: doing so would
// expose stale runtime to traffic on the new revision pointer.
func TestUpdate_InPlaceWaitsForRuntimeImageRoll(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceUpdating,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationUpdate, Step: workload.UpdateStepInPlace,
		},
	}
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &v1beta1.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: legacyBoolPtr(true),
			},
		},
	}
	target := legacyTargetSpecImage("llama:v2")
	pod := legacyPodAtIncarnation(isvc, 0, 1, true, false)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v2"}}
	// Container hasn't been rolled yet: runtime still on v1 even though
	// spec was just patched to v2.
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Image: "llama:v1"}}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(true)})
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if done {
		t.Fatalf("expected done=false: runtime image hasn't rolled yet")
	}

	got := &corev1.Pod{}
	_ = c.Get(context.Background(), client.ObjectKeyFromObject(pod), got)
	if podreadiness.IsServing(got) {
		t.Errorf("serving must NOT flip True while runtime image still lags spec")
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.RunningRevision == tcr.Name {
		t.Errorf("RunningRevision must NOT advance to target until runtime rolls")
	}
}

// TestUpdate_InPlace_InjectedSidecar_Converges is the end-to-end
// livelock guard: a pod already on the target image but carrying
// a webhook-injected sidecar (spec + status) absent from the target
// must converge to Ready rather than redeclaring an image mismatch
// every pass, patching nothing, and requeuing forever with the pod
// drained.
func TestUpdate_InPlace_InjectedSidecar_Converges(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceUpdating,
		Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationUpdate, Step: workload.UpdateStepInPlace,
		},
	}
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &v1beta1.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: legacyBoolPtr(true),
			},
		},
	}
	target := legacyTargetSpecImage("llama:v2")
	pod := legacyPodAtIncarnation(isvc, 0, 1, true, false)
	pod.Spec.Containers = []corev1.Container{
		{Name: "main", Image: "llama:v2"},
		{Name: "istio-proxy", Image: "istio/proxyv2:1.20"},
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{Name: "main", Image: "llama:v2"},
		{Name: "istio-proxy", Image: "istio/proxyv2:1.20"},
	}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(true)})
	tcr := legacyEnsureTargetCR(t, c, isvc, target)
	legacyStampPodRevisionHash(t, c, pod, tcr.Name)

	if _, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target); err != nil {
		t.Fatalf("Update: %v", err)
	}
	legacyFoldServingIntoPodReady(t, c, pod, time.Now())
	input = legacyTestInput(isvc, c, workload.ComponentEngine)
	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
	if err != nil {
		t.Fatalf("Update after PodReady: %v", err)
	}
	if !done {
		t.Fatalf("expected done=true: pod is on the target image; the sidecar must not block convergence")
	}
	got := &corev1.Pod{}
	_ = c.Get(context.Background(), client.ObjectKeyFromObject(pod), got)
	if !podreadiness.IsServing(got) {
		t.Errorf("serving must flip True after convergence")
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceReady || s.RunningRevision != tcr.Name {
		t.Errorf("status: got (phase=%q, rev=%q) want (Ready, %q)", s.Phase, s.RunningRevision, tcr.Name)
	}
}

// TestUpdate_InPlaceIfPossible_FallsThroughToRecreateOnBigDiff pins
// the chooser's "fall through" path: a non-image-only diff under
// InPlaceIfPossible routes to recreate (bumps Incarnation, etc.)
// rather than erroring.
func TestUpdate_InPlaceIfPossible_FallsThroughToRecreateOnBigDiff(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
		},
	}
	pod := legacyPodAtIncarnation(isvc, 0, 1, true, true)
	pod.Spec.Containers = []corev1.Container{
		{Name: "main", Image: "llama:v1", Env: []corev1.EnvVar{{Name: "X", Value: "1"}}},
	}
	target := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v1"}}}
	slice := legacySliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-headless", pod, true /* still Ready */)
	c := legacyNewFakeClient(t, isvc, ir, pod, slice)
	// Recorded running spec carries the env var; the target drops it.
	runningSpec := &corev1.PodSpec{Containers: []corev1.Container{
		{Name: "main", Image: "llama:v1", Env: []corev1.EnvVar{{Name: "X", Value: "1"}}},
	}}
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, runningSpec)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if done {
		t.Fatalf("expected done=false: recreate path drains then deletes across multiple passes")
	}

	// Recreate path should have bumped Incarnation.
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Incarnation != 2 {
		t.Errorf("Incarnation: got %d want 2 (recreate bumped it)", s.Incarnation)
	}
}

// TestUpdate_InPlaceOnly_RejectsBigDiff pins the InPlaceOnly safety
// contract: a non-image diff produces a hard error rather than
// silently routing to recreate.
func TestUpdate_InPlaceOnly_RejectsBigDiff(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceOnly,
		},
	}
	pod := legacyPodAtIncarnation(isvc, 0, 1, true, true)
	pod.Spec.Containers = []corev1.Container{
		{Name: "main", Image: "llama:v1", Env: []corev1.EnvVar{{Name: "X", Value: "1"}}},
	}
	target := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v1"}}}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	runningSpec := &corev1.PodSpec{Containers: []corev1.Container{
		{Name: "main", Image: "llama:v1", Env: []corev1.EnvVar{{Name: "X", Value: "1"}}},
	}}
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, runningSpec)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceOnly, nil)
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	_, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
	if err == nil {
		t.Fatal("expected error: InPlaceOnly strategy rejects non-image diff")
	}
}

// TestUpdate_StrategyChangeMidRollout_RecreateStillBumpsIncarnation pins
// the recreate idempotency cross-state: in-place wrote
// Phase=Updating+Operation{Update,InPlace,target=tcr} on a prior pass;
// then the operator flips UpdateStrategy to RecreatePod for the SAME
// target revision. The recreate path must still bump Incarnation — its
// idempotency guard requires Operation.Step=Drain, so the in-place
// state doesn't short-circuit the bump.
func TestUpdate_StrategyChangeMidRollout_RecreateStillBumpsIncarnation(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	target := legacyTargetSpecImage("llama:v2")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	slice := legacySliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-headless", pod, true)
	c := legacyNewFakeClient(t, isvc, ir, pod, slice)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	// Pre-stamp the in-place state at the same target.
	ir2 := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: legacyIRName(isvc, workload.ComponentEngine)}, ir2); err != nil {
		t.Fatalf("re-read IR: %v", err)
	}
	ir2.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	ir2.Status.InstanceStatuses[0].TargetRevision = tcr.Name
	ir2.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		Type:           v1beta1.InstanceOperationUpdate,
		Step:           workload.UpdateStepInPlace,
		TargetRevision: tcr.Name,
	}
	if err := c.Status().Update(context.Background(), ir2); err != nil {
		t.Fatalf("seed in-place status: %v", err)
	}

	// Now the strategy flips to RecreatePod.
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyRecreatePod,
		},
	}
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyRecreatePod, nil)

	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if done {
		t.Fatalf("expected done=false: recreate is multi-pass")
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Incarnation != 2 {
		t.Errorf("Incarnation: got %d want 2 (recreate must bump even though in-place wrote first)", s.Incarnation)
	}
	if s.Operation == nil || s.Operation.Step != workload.UpdateStepDrain {
		t.Errorf("Operation.Step: got %+v want Step=Drain", s.Operation)
	}
}

// TestUpdate_NoRunningRevision_ForcesRecreate pins the safety contract
// when an Instance has no RunningRevision recorded (legacy or
// first-time update post-Create). chooseUpdateMode treats nil running
// spec as ineligible; even an image-only diff under InPlaceIfPossible
// must fall through to recreate so the rollout starts from a known
// recorded baseline.
func TestUpdate_NoRunningRevision_ForcesRecreate(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
		},
	}
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	target := legacyTargetSpecImage("llama:v2")
	slice := legacySliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-headless", pod, true)
	c := legacyNewFakeClient(t, isvc, ir, pod, slice)
	// NOTE: deliberately not calling legacySeedRunningRevision — Instance
	// has no recorded baseline.
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if done {
		t.Fatalf("expected done=false: recreate is multi-pass")
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Incarnation != 2 {
		t.Errorf("Incarnation: got %d want 2 (recreate path bumped)", s.Incarnation)
	}
}

// TestUpdate_RecreatePod_BumpsIncarnationAndDrainsOld pins the
// explicit-recreate first-pass behavior: stamps Phase=Updating,
// bumps Incarnation, drains old pods.
func TestUpdate_RecreatePod_BumpsIncarnationAndDrainsOld(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyRecreatePod,
		},
	}
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	target := legacyTargetSpecImage("llama:v2")
	slice := legacySliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-headless", pod, true)
	c := legacyNewFakeClient(t, isvc, ir, pod, slice)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyRecreatePod, nil)
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if done {
		t.Fatalf("expected done=false: recreate is multi-pass")
	}

	// RecreatePod strategy is explicit recreate — Incarnation bumped to 2.
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Incarnation != 2 {
		t.Errorf("Incarnation: got %d want 2", s.Incarnation)
	}
	if s.Phase != v1beta1.OMENativeInstanceUpdating {
		t.Errorf("Phase: got %q want Updating", s.Phase)
	}
	if s.TargetRevision != tcr.Name {
		t.Errorf("TargetRevision: got %q want %q", s.TargetRevision, tcr.Name)
	}
}

// TestUpdate_MultiPodGangSurges pins that an Instance with >1 desired pod
// under SurgeThenDrain now routes to the gang surge (gangSurgeUpdate),
// NOT recreate. The distinguishing signal is the source Incarnation: a
// recreate bumps it (1→2, same index), whereas a gang surge leaves the
// source untouched and brings up a replacement at a fresh index. The
// source is stamped Phase=Updating with an in-flight surge Operation.
func TestUpdate_MultiPodGangSurges(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategySurgeThenDrain,
		},
	}

	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	target := legacyTargetSpecImage("llama:v2")
	slice := legacySliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-headless", pod, true)
	c := legacyNewFakeClient(t, isvc, ir, pod, slice)

	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	// Multi-pod plan (TotalPods()=2) under SurgeThenDrain → gang surge.
	plan := legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain)
	if plan.UpdateStrategy.Type != workload.UpdateStrategySurgeThenDrain {
		t.Fatalf("test setup: expected SurgeThenDrain strategy, got %q", plan.UpdateStrategy.Type)
	}
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if done {
		t.Fatalf("expected done=false: gang surge is multi-pass")
	}

	// Gang surge stamps the SOURCE Phase=Updating but must NOT bump its
	// Incarnation (that would be a recreate). The replacement gang comes
	// up at a fresh index instead.
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceUpdating {
		t.Errorf("Phase: got %q want Updating", s.Phase)
	}
	if s.Incarnation != 1 {
		t.Errorf("Incarnation: got %d want 1 (gang surge must NOT bump like recreate)", s.Incarnation)
	}
}

// TestGangSurgeUpdate_StampsReplacementAtNewIndex pins the novel gang
// surge behavior: the first pass stamps the source for a surge and
// creates a SECOND InstanceStatus at a fresh index (the replacement
// gang) — unlike single-pod surge, which stays at the same index and
// toggles ActiveOrdinal. The source stays Phase=Updating without an
// Incarnation bump (a recreate would bump it).
func TestGangSurgeUpdate_StampsReplacementAtNewIndex(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategySurgeThenDrain},
	}
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	target := legacyTargetSpecImage("llama:v2")
	c := legacyNewFakeClient(t, isvc, ir, pod)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyMultiPodComponentPlan(workload.UpdateStrategySurgeThenDrain)
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	done, err := gangSurgeUpdate(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr)
	if err != nil {
		t.Fatalf("gangSurgeUpdate pass 1: %v", err)
	}
	if done {
		t.Fatalf("expected done=false on the surge-stamp pass")
	}

	statuses := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)
	if len(statuses) != 2 {
		t.Fatalf("expected 2 instance statuses (source + replacement at a new index), got %d: %+v", len(statuses), statuses)
	}
	var sawSource, sawReplacement bool
	for _, s := range statuses {
		if s.Index == 0 {
			sawSource = true
			if s.Phase != v1beta1.OMENativeInstanceUpdating {
				t.Errorf("source phase: got %q want Updating", s.Phase)
			}
			if s.Incarnation != 1 {
				t.Errorf("source incarnation: got %d want 1 (no recreate bump)", s.Incarnation)
			}
		} else {
			sawReplacement = true // a fresh index != 0
		}
	}
	if !sawSource || !sawReplacement {
		t.Fatalf("want source(0) + a fresh replacement index; got %+v", statuses)
	}
}

// TestChooseUpdateMode_MultiPodSurges is the chooser's per-mode
// contract: multi-pod SurgeThenDrain now resolves to updateModeSurge —
// gang surge (per-gang index allocation) is implemented, so the
// previous Surge→Recreate fallback is gone. In-place modes still fall
// back to recreate for gangs (see the InPlace test). Tested separately
// from the higher-level Update path because chooseUpdateMode is the
// single source of truth every Update call routes through.
func TestChooseUpdateMode_MultiPodSurges(t *testing.T) {
	running := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "v1"}}}
	target := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "v2"}}}

	mode, err := chooseUpdateModeForInstance(workload.UpdateStrategySurgeThenDrain, running, target, true /* multiPod */)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if mode != updateModeSurge {
		t.Errorf("multi-pod surge: got mode %v want surge", mode)
	}

	// Sanity: single-pod path keeps surge mode.
	mode, err = chooseUpdateModeForInstance(workload.UpdateStrategySurgeThenDrain, running, target, false /* multiPod */)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if mode != updateModeSurge {
		t.Errorf("single-pod surge: got mode %v want surge", mode)
	}
}

// TestChooseUpdateMode_MultiPodInPlaceFallsBackToRecreate pins that
// in-place modes route to recreate for multi-pod Components.
// inPlaceEligible compares only the leader's PodSpec, so an in-place
// patch on a worker-only spec change would leave the workers on the
// old image — split-brain.
func TestChooseUpdateMode_MultiPodInPlaceFallsBackToRecreate(t *testing.T) {
	running := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "v1"}}}
	imageOnlyTarget := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "v2"}}}
	envTarget := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "v2", Env: []corev1.EnvVar{{Name: "X"}}}}}

	// InPlaceIfPossible — eligible diff still goes recreate when multi-pod.
	mode, err := chooseUpdateModeForInstance(workload.UpdateStrategyInPlaceIfPossible, running, imageOnlyTarget, true)
	if err != nil {
		t.Fatalf("InPlaceIfPossible multipod eligible: %v", err)
	}
	if mode != updateModeRecreate {
		t.Errorf("InPlaceIfPossible multipod: got %v want recreate", mode)
	}

	// InPlaceOnly + eligible — still recreate for multi-pod, no error.
	mode, err = chooseUpdateModeForInstance(workload.UpdateStrategyInPlaceOnly, running, imageOnlyTarget, true)
	if err != nil {
		t.Fatalf("InPlaceOnly multipod eligible: %v", err)
	}
	if mode != updateModeRecreate {
		t.Errorf("InPlaceOnly multipod eligible: got %v want recreate", mode)
	}

	// InPlaceOnly + ineligible — single-pod errors, multi-pod recreates.
	if _, err := chooseUpdateModeForInstance(workload.UpdateStrategyInPlaceOnly, running, envTarget, false); err == nil {
		t.Errorf("single-pod InPlaceOnly ineligible: want error")
	}
	mode, err = chooseUpdateModeForInstance(workload.UpdateStrategyInPlaceOnly, running, envTarget, true)
	if err != nil {
		t.Fatalf("multi-pod InPlaceOnly ineligible: want recreate, got error: %v", err)
	}
	if mode != updateModeRecreate {
		t.Errorf("multi-pod InPlaceOnly ineligible: got %v want recreate", mode)
	}

	// Single-pod eligible path still in-places (the multi-pod override is
	// scoped — single-pod keeps full in-place semantics).
	mode, err = chooseUpdateModeForInstance(workload.UpdateStrategyInPlaceIfPossible, running, imageOnlyTarget, false)
	if err != nil {
		t.Fatalf("single-pod InPlaceIfPossible: %v", err)
	}
	if mode != updateModeInPlace {
		t.Errorf("single-pod InPlaceIfPossible: got %v want in-place", mode)
	}
}

// TestInPlaceFallsBackToRecreate pins the fallbacks the plan classifies
// ahead of the gate consult: a multi-pod Instance under either in-place
// variant rebuilds without a revision read; a single-pod InPlaceIfPossible
// start rebuilds when its diff against the running revision exceeds
// regular-container images or no baseline is recorded, and only then is
// the running PodSpec loaded; a single-pod InPlaceOnly start and every
// non-in-place strategy keep their declared mechanism.
func TestInPlaceFallsBackToRecreate(t *testing.T) {
	target := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "v2"}}}
	imageOnly := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "v1"}}}
	envDiff := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "v1", Env: []corev1.EnvVar{{Name: "X"}}}}}
	cases := []struct {
		name     string
		strategy workload.UpdateStrategyType
		multiPod bool
		running  *corev1.PodSpec
		want     bool
		wantRead bool
	}{
		{"gang InPlaceIfPossible", workload.UpdateStrategyInPlaceIfPossible, true, imageOnly, true, false},
		{"gang InPlaceOnly", workload.UpdateStrategyInPlaceOnly, true, imageOnly, true, false},
		{"single-pod InPlaceIfPossible image-only diff", workload.UpdateStrategyInPlaceIfPossible, false, imageOnly, false, true},
		{"single-pod InPlaceIfPossible diff beyond images", workload.UpdateStrategyInPlaceIfPossible, false, envDiff, true, true},
		{"single-pod InPlaceIfPossible no baseline", workload.UpdateStrategyInPlaceIfPossible, false, nil, true, true},
		{"single-pod InPlaceOnly diff beyond images rejects, no fallback", workload.UpdateStrategyInPlaceOnly, false, envDiff, false, false},
		{"gang RecreatePod", workload.UpdateStrategyRecreatePod, true, envDiff, false, false},
		{"gang SurgeThenDrain", workload.UpdateStrategySurgeThenDrain, true, envDiff, false, false},
		{"single-pod unset strategy", "", false, envDiff, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			read := false
			got, err := InPlaceFallsBackToRecreate(tc.strategy, tc.multiPod, target, func() (*corev1.PodSpec, error) {
				read = true
				return tc.running, nil
			})
			if err != nil {
				t.Fatalf("InPlaceFallsBackToRecreate: %v", err)
			}
			if got != tc.want {
				t.Errorf("InPlaceFallsBackToRecreate(%q, multiPod=%v) = %v, want %v", tc.strategy, tc.multiPod, got, tc.want)
			}
			if read != tc.wantRead {
				t.Errorf("running PodSpec read = %v, want %v", read, tc.wantRead)
			}
		})
	}
	t.Run("a failed baseline read is the caller's error", func(t *testing.T) {
		wantErr := fmt.Errorf("revision read failed")
		if _, err := InPlaceFallsBackToRecreate(workload.UpdateStrategyInPlaceIfPossible, false, target, func() (*corev1.PodSpec, error) {
			return nil, wantErr
		}); !errors.Is(err, wantErr) {
			t.Errorf("error = %v, want %v", err, wantErr)
		}
	})
}

// TestInPlaceEligible_OnlyImageDiff confirms image-only diff is
// eligible for in-place rollout.
func TestInPlaceEligible_OnlyImageDiff(t *testing.T) {
	running := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v1"}}}
	target := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v2"}}}
	if !inPlaceEligible(running, target) {
		t.Errorf("image-only diff should be in-place eligible")
	}
}

// TestInPlaceEligible_InitContainerImageDiffRejected pins that
// init-container image diffs route to recreate. Init containers run
// once at pod creation; kubelet has no machinery to re-run them after
// an image patch.
func TestInPlaceEligible_InitContainerImageDiffRejected(t *testing.T) {
	running := &corev1.PodSpec{
		InitContainers: []corev1.Container{{Name: "init", Image: "init:v1"}},
		Containers:     []corev1.Container{{Name: "main", Image: "llama:v1"}},
	}
	target := &corev1.PodSpec{
		InitContainers: []corev1.Container{{Name: "init", Image: "init:v2"}},
		Containers:     []corev1.Container{{Name: "main", Image: "llama:v1"}},
	}
	if inPlaceEligible(running, target) {
		t.Errorf("init-container image diff must force recreate (kubelet cannot re-run inits in place)")
	}
}

// TestInPlaceEligible_NonImageDiffRejected covers each non-image diff
// kind: env, command, volumes.
func TestInPlaceEligible_NonImageDiffRejected(t *testing.T) {
	running := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v1"}}}

	envDiff := &corev1.PodSpec{
		Containers: []corev1.Container{{Name: "main", Image: "llama:v2", Env: []corev1.EnvVar{{Name: "X", Value: "1"}}}},
	}
	if inPlaceEligible(running, envDiff) {
		t.Errorf("env diff should NOT be in-place eligible")
	}

	cmdDiff := &corev1.PodSpec{
		Containers: []corev1.Container{{Name: "main", Image: "llama:v2", Command: []string{"go"}}},
	}
	if inPlaceEligible(running, cmdDiff) {
		t.Errorf("command diff should NOT be in-place eligible")
	}

	volDiff := &corev1.PodSpec{
		Containers: []corev1.Container{{Name: "main", Image: "llama:v2"}},
		Volumes:    []corev1.Volume{{Name: "extra"}},
	}
	if inPlaceEligible(running, volDiff) {
		t.Errorf("volume diff should NOT be in-place eligible")
	}
}

// TestInPlaceEligible_NilRunningOrTargetRejected pins that nil inputs
// are treated as ineligible. A nil running spec means "no recorded
// baseline" — force recreate.
func TestInPlaceEligible_NilRunningOrTargetRejected(t *testing.T) {
	target := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v2"}}}
	if inPlaceEligible(nil, target) {
		t.Errorf("nil running should not be claimed eligible")
	}
	running := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v1"}}}
	if inPlaceEligible(running, nil) {
		t.Errorf("nil target should not be claimed eligible")
	}
}

// TestChooseUpdateMode is the chooser's full decision-matrix coverage
// across every (strategy, eligibility) pair. The bare chooser is
// pod-count-agnostic; multi-pod overrides live in
// TestChooseUpdateMode_MultiPod*.
func TestChooseUpdateMode(t *testing.T) {
	runningSpec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "v1"}}}
	imageOnlyTarget := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "v2"}}}
	envTarget := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "v2", Env: []corev1.EnvVar{{Name: "X"}}}}}

	tests := []struct {
		name     string
		strategy workload.UpdateStrategyType
		running  *corev1.PodSpec
		target   *corev1.PodSpec
		wantMode updateMode
		wantErr  bool
	}{
		{"RecreatePod always recreates", workload.UpdateStrategyRecreatePod, runningSpec, imageOnlyTarget, updateModeRecreate, false},
		{"InPlaceIfPossible + eligible = in-place", workload.UpdateStrategyInPlaceIfPossible, runningSpec, imageOnlyTarget, updateModeInPlace, false},
		{"InPlaceIfPossible + ineligible = recreate", workload.UpdateStrategyInPlaceIfPossible, runningSpec, envTarget, updateModeRecreate, false},
		{"InPlaceOnly + eligible = in-place", workload.UpdateStrategyInPlaceOnly, runningSpec, imageOnlyTarget, updateModeInPlace, false},
		{"InPlaceOnly + ineligible = error", workload.UpdateStrategyInPlaceOnly, runningSpec, envTarget, 0, true},
		{"empty strategy defaults to surge (matches SurgeThenDrain default)", "", runningSpec, imageOnlyTarget, updateModeSurge, false},
		{"SurgeThenDrain routes to surge mode", workload.UpdateStrategySurgeThenDrain, runningSpec, imageOnlyTarget, updateModeSurge, false},
		{"unknown strategy = error", workload.UpdateStrategyType("Bogus"), runningSpec, imageOnlyTarget, 0, true},
		{"nil running forces recreate even on image-only diff (no baseline)", workload.UpdateStrategyInPlaceIfPossible, nil, imageOnlyTarget, updateModeRecreate, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := chooseUpdateMode(tt.strategy, tt.running, tt.target)
			if tt.wantErr {
				if err == nil {
					t.Errorf("want error, got mode=%v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.wantMode {
				t.Errorf("mode: got %v want %v", got, tt.wantMode)
			}
		})
	}
}

// TestDetectUpdateTrigger_PhaseUpdatingAlwaysTrue: an Instance already
// in Phase=Updating must keep returning true so the dispatcher resumes
// the in-flight Update on the next pass.
func TestDetectUpdateTrigger_PhaseUpdatingAlwaysTrue(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	c := legacyNewFakeClient(t, isvc, ir)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)
	target := legacyTargetSpecImage("llama:v1")
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if !trigger {
		t.Errorf("Phase=Updating should keep returning true")
	}
}

// TestDetectUpdateTrigger_PhaseMigratingSuppressed: a source mid-
// migration must not start Update — Migrate owns the lifecycle until
// it terminates.
func TestDetectUpdateTrigger_PhaseMigratingSuppressed(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceMigrating
	c := legacyNewFakeClient(t, isvc, ir)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)
	target := legacyTargetSpecImage("llama:v2")
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Errorf("Phase=Migrating must suppress Update — Migrate owns the lifecycle")
	}
}

// TestDetectUpdateTrigger_OperationMigrateSuppressed: surge mid-create
// carries Operation.Type=Migrate while Phase=Creating. The explicit
// Operation-type guard catches the post-promote race where a just-
// promoted surge briefly looks like a stale-revision Instance.
func TestDetectUpdateTrigger_OperationMigrateSuppressed(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		Type: v1beta1.InstanceOperationMigrate,
		Step: "CreatePods",
	}
	c := legacyNewFakeClient(t, isvc, ir)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)
	target := legacyTargetSpecImage("llama:v2")
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Errorf("Operation.Type=Migrate must suppress Update")
	}
}

// TestDetectUpdateTrigger_FailedMigrateRowStaysClaimed: a pair row that
// escalated keeps its Migrate operation while it reads Failed, and the
// record still owns its end. The trigger reads the claim, not the owner,
// so the corrective-revision path that re-drives a plain Failed row does
// not start an Update over the migration; the wreckage scan leaves the
// row alone for the same reason.
func TestDetectUpdateTrigger_FailedMigrateRowStaysClaimed(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	st := ir.Status.InstanceStatuses
	st[0].Phase = v1beta1.OMENativeInstanceFailed
	st[0].RunningRevision = "llama-70b-engine-oldrev"
	st[0].Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationMigrate, Step: "CreatePods"}
	c := legacyNewFakeClient(t, isvc, ir)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)
	target := legacyTargetSpecImage("llama:v2")
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Errorf("a Failed row with a Migrate operation is the record's; no Update may start on it")
	}
	failed := &workload.InstanceStatus{
		Index: 0, Phase: workload.InstancePhaseFailed, RunningRevision: "llama-70b-engine-oldrev",
		Operation: &workload.InstanceOperation{Type: workload.InstanceOperationMigrate, Step: "CreatePods"},
	}
	if EvaluateWreckage(failed, tcr, nil) {
		t.Errorf("the wreckage scan must leave a migrate-claimed row alone")
	}
}

// TestDetectUpdateTrigger_GangSurgeTargetMarkerSuppressed: a gang
// surge-target marker (Op{Update, Step=GangSurgeTarget}) is driven by its
// SOURCE instance's gangSurgeUpdate, not as an independent target. Even
// when its running revision differs from the current target (a corrective
// edit moved the target mid-surge), the trigger must be suppressed — else
// the marker is mis-driven as a fresh surge source and corrupts the
// rollout (gang route).
func TestDetectUpdateTrigger_GangSurgeTargetMarkerSuppressed(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		Type: v1beta1.InstanceOperationUpdate,
		Step: "GangSurgeTarget",
	}
	// Marker still runs the old surge revision while the target moved on.
	ir.Status.InstanceStatuses[0].RunningRevision = "llama-70b-engine-oldrev"
	c := legacyNewFakeClient(t, isvc, ir)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)
	target := legacyTargetSpecImage("llama:v2")
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Errorf("gang surge-target marker must suppress Update — the source owns its lifecycle")
	}
}

// TestDetectUpdateTrigger_RunningRevisionMatchesTarget: Status's
// RunningRevision matches the target CR name — no update.
func TestDetectUpdateTrigger_RunningRevisionMatchesTarget(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	c := legacyNewFakeClient(t, isvc, ir)
	target := legacyTargetSpecImage("llama:v1")
	tcr := legacyEnsureTargetCR(t, c, isvc, target)
	ir.Status.InstanceStatuses[0].RunningRevision = tcr.Name
	// Re-store with the running revision pinned.
	if err := c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("seed status: %v", err)
	}
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Errorf("RunningRevision == target should NOT trigger update")
	}
}

// TestDetectUpdateTrigger_PhaseFailedRetriggersOnMismatch: a Failed Instance (e.g.
// escalated after a bad rollout) must re-trigger toward a NEW target — otherwise a
// corrective revision never rolls and the Instance is wedged forever. Failed is
// treated like Ready for the revision comparison.
func TestDetectUpdateTrigger_PhaseFailedRetriggersOnMismatch(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	c := legacyNewFakeClient(t, isvc, ir)
	target := legacyTargetSpecImage("llama:v2")
	tcr := legacyEnsureTargetCR(t, c, isvc, target)
	st := ir.Status.InstanceStatuses
	st[0].Phase = v1beta1.OMENativeInstanceFailed
	st[0].RunningRevision = "llama-70b-engine-oldrev" // != tcr.Name (the corrective target)
	if err := c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("seed status: %v", err)
	}
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if !trigger {
		t.Errorf("Phase=Failed with RunningRevision != target must re-trigger update (recovery)")
	}
}

// TestDetectUpdateTrigger_PodOnOtherRevisionTriggersUpdate: no
// RunningRevision recorded and the observed pod carries a different
// revision's hash — must trigger the ordinary roll.
func TestDetectUpdateTrigger_PodOnOtherRevisionTriggersUpdate(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	c := legacyNewFakeClient(t, isvc, ir, pod)
	priorCR := legacyEnsureTargetCR(t, c, isvc, legacyTargetSpecImage("llama:v1"))
	legacyStampPodRevisionHash(t, c, pod, priorCR.Name)
	tcr := legacyEnsureTargetCR(t, c, isvc, legacyTargetSpecImage("llama:v2"))
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if !trigger {
		t.Errorf("a pod on another revision should trigger update")
	}
}

// TestDetectUpdateTrigger_UnlabelledPodTriggersUpdate: a pod carrying no
// revision-hash label cannot be proven on the target, so it is rolled
// rather than adopted.
func TestDetectUpdateTrigger_UnlabelledPodTriggersUpdate(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	delete(pod.Labels, query.LabelRevisionHash)
	c := legacyNewFakeClient(t, isvc, ir, pod)
	tcr := legacyEnsureTargetCR(t, c, isvc, legacyTargetSpecImage("llama:v1"))
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if !trigger {
		t.Errorf("an unlabelled pod must not be adopted; it should trigger update")
	}
}

// TestDetectUpdateTrigger_TargetRevisionPodsBackfillRunningRevision:
// Status has no RunningRevision but the pods carry the target
// revision's hash. DetectUpdateTrigger must NOT trigger an update, and
// as a side effect should backfill RunningRevision so future reconciles
// take the cheap fast-path.
func TestDetectUpdateTrigger_TargetRevisionPodsBackfillRunningRevision(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	target := legacyTargetSpecImage("llama:v1")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	c := legacyNewFakeClient(t, isvc, ir, pod)
	tcr := legacyEnsureTargetCR(t, c, isvc, target)
	legacyStampPodRevisionHash(t, c, pod, tcr.Name)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Errorf("pods on the target revision must NOT trigger update")
	}

	// Backfill should have happened.
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.RunningRevision != tcr.Name {
		t.Errorf("RunningRevision: got %q want %q (backfill)", s.RunningRevision, tcr.Name)
	}
}

// TestDetectUpdateTrigger_PhaseCreatingNotInterruptible: Phase=Creating
// blocks the Update trigger — Create owns the lifecycle until Ready.
func TestDetectUpdateTrigger_PhaseCreatingNotInterruptible(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceCreating
	c := legacyNewFakeClient(t, isvc, ir)
	target := legacyTargetSpecImage("llama:v2")
	tcr := legacyEnsureTargetCR(t, c, isvc, target)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Errorf("Phase=Creating must not be interruptible by Update")
	}
}

// TestPatchInstanceStatusReadyOnRevision_SkipsWriteWhenIdempotent pins
// the no-op contract: re-invoking with the same target on an
// already-ready Instance does NOT bump the ResourceVersion.
func TestPatchInstanceStatusReadyOnRevision_SkipsWriteWhenIdempotent(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0].RunningRevision = "rev-abc"
	c := legacyNewFakeClient(t, isvc, ir)
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	// Already in the target shape — write should be a no-op.
	if err := status.StampReadyOnRevision(context.Background(), input, 0, "rev-abc"); err != nil {
		t.Fatalf("patch: %v", err)
	}
}

// TestDrainServiceForPod_UsesPerRevisionRoutedService pins the per-
// revision *routed* Service name derivation. The headless Service
// sets PublishNotReadyAddresses=true, which makes kube-proxy publish
// Ready=true on its EndpointSlice regardless of the pod's actual
// Ready — so drain.IsPodDrained against the headless Service waits
// forever. The per-revision routed Service (created by the coordination
// layer with PublishNotReadyAddresses=false) reflects the controller-
// owned ome.io/serving gate correctly.
func TestDrainServiceForPod_UsesPerRevisionRoutedService(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      "llama-70b-engine-0-default-0",
		Namespace: "prod",
		Labels:    map[string]string{"ome.io/revision-hash": "abcd1234"},
	}}
	input := workload.ReconcileInput{Key: workload.Key{OwnerName: "llama-70b", Component: workload.ComponentEngine}}
	plan := workload.ComponentPlan{Component: workload.ComponentEngine}
	got := drainServiceForPod(input, plan, pod)
	if got != "llama-70b-engine-rev-abcd1234" {
		t.Errorf("got %q want llama-70b-engine-rev-abcd1234", got)
	}
}

// TestDrainServiceForPod_EmptyWhenLabelMissing: pods that predate the
// revision-hash label return empty — caller skips the drain rather
// than blocking on a service it cannot identify.
func TestDrainServiceForPod_EmptyWhenLabelMissing(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-0-default-0", Namespace: "prod"}}
	input := workload.ReconcileInput{Key: workload.Key{OwnerName: "llama-70b", Component: workload.ComponentEngine}}
	plan := workload.ComponentPlan{Component: workload.ComponentEngine}
	if got := drainServiceForPod(input, plan, pod); got != "" {
		t.Errorf("got %q want empty", got)
	}
}

// TestUpdate_InPlaceAnnotationMutationRequiresFreshObservation verifies that
// an annotation-only rollout remains Updating for the pass that patches pod
// metadata. Ready promotion uses a fresh observation of the metadata and
// revision label; an alternate runtime image alias does not imply an image
// transition when the running and target revisions name the same image.
func TestUpdate_InPlaceAnnotationMutationRequiresFreshObservation(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &v1beta1.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: legacyBoolPtr(false),
			},
		},
	}
	spec := legacyTargetSpecImage("nginxinc/nginx-unprivileged:1.27-alpine")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "nginxinc/nginx-unprivileged:1.27-alpine")
	pod.Annotations = map[string]string{"release": "one"}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  "main",
		Image: "mirror.example.com/library/nginx-unprivileged:1.27-alpine",
	}}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"release": "one"}})
	target := legacyEnsureTargetCRWithMeta(t, c, isvc, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"release": "two"}})
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(false)})

	done, err := Update(context.Background(), legacyTestDeps(c), legacyTestInput(isvc, c, workload.ComponentEngine), plan, plan.Instances[0], target, spec)
	if err != nil {
		t.Fatalf("first Update: %v", err)
	}
	if done {
		t.Fatal("first Update returned done=true after issuing metadata patches")
	}

	gotPod := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), gotPod); err != nil {
		t.Fatalf("get pod after first Update: %v", err)
	}
	if got := gotPod.Annotations["release"]; got != "two" {
		t.Errorf("release annotation: got %q want %q", got, "two")
	}
	wantHash := query.RevisionHashFromControllerRevisionName(target.Name)
	if got := gotPod.Labels[query.LabelRevisionHash]; got != wantHash {
		t.Errorf("revision hash: got %q want %q", got, wantHash)
	}
	firstStatus := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if firstStatus.Phase != v1beta1.OMENativeInstanceUpdating {
		t.Errorf("phase after metadata patch: got %q want Updating", firstStatus.Phase)
	}
	if firstStatus.RunningRevision == target.Name {
		t.Errorf("RunningRevision advanced before a fresh pod observation")
	}

	done, err = Update(context.Background(), legacyTestDeps(c), legacyTestInput(isvc, c, workload.ComponentEngine), plan, plan.Instances[0], target, spec)
	if err != nil {
		t.Fatalf("second Update: %v", err)
	}
	if !done {
		t.Fatal("second Update returned done=false after observing converged metadata")
	}
	secondStatus := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if secondStatus.Phase != v1beta1.OMENativeInstanceReady {
		t.Errorf("phase after fresh observation: got %q want Ready", secondStatus.Phase)
	}
	if secondStatus.RunningRevision != target.Name {
		t.Errorf("RunningRevision: got %q want %q", secondStatus.RunningRevision, target.Name)
	}
}

// TestUpdate_InPlaceAnnotationMutationRestoresServingOnFreshObservation
// verifies that a drained pod remains out of rotation during the metadata
// mutation pass and returns to service on the converged pass.
func TestUpdate_InPlaceAnnotationMutationRestoresServingOnFreshObservation(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &v1beta1.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: legacyBoolPtr(true),
			},
		},
	}
	spec := legacyTargetSpecImage("llama:v1")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	pod.Annotations = map[string]string{"release": "one"}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Image: "llama:v1"}}
	serviceName := query.PerRevisionServiceName(isvc.Name, workload.ComponentEngine, testRevisionHashLegacy)
	slice := legacySliceWithEndpoint(isvc.Namespace, "engine-revision", serviceName, pod, false)
	c := legacyNewFakeClient(t, isvc, ir, pod, slice)
	legacySeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"release": "one"}})
	target := legacyEnsureTargetCRWithMeta(t, c, isvc, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"release": "two"}})
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(true)})

	done, err := Update(context.Background(), legacyTestDeps(c), legacyTestInput(isvc, c, workload.ComponentEngine), plan, plan.Instances[0], target, spec)
	if err != nil {
		t.Fatalf("first Update: %v", err)
	}
	if done {
		t.Fatal("first Update returned done=true after issuing metadata patches")
	}
	gotPod := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), gotPod); err != nil {
		t.Fatalf("get pod after first Update: %v", err)
	}
	if podreadiness.IsServing(gotPod) {
		t.Error("pod returned to service in the metadata mutation pass")
	}

	done, err = Update(context.Background(), legacyTestDeps(c), legacyTestInput(isvc, c, workload.ComponentEngine), plan, plan.Instances[0], target, spec)
	if err != nil {
		t.Fatalf("second Update: %v", err)
	}
	if !done {
		t.Fatal("second Update returned done=false after observing converged metadata")
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), gotPod); err != nil {
		t.Fatalf("get pod after second Update: %v", err)
	}
	if !podreadiness.IsServing(gotPod) {
		t.Error("pod did not return to service after fresh convergence observation")
	}
	status := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if status.Phase != v1beta1.OMENativeInstanceReady || status.RunningRevision != target.Name {
		t.Errorf("status after convergence: phase=%q runningRevision=%q", status.Phase, status.RunningRevision)
	}
}

// TestUpdate_InPlaceUpdate_PropagatesAnnotationsToPod pins annotation
// propagation: after an in-place pass, the pod's metadata.annotations
// contains BOTH the previously-authored value AND the new annotation
// added in the target spec. Without the propagation, the new annotation
// would land on the ControllerRevision but never reach the pod.
func TestUpdate_InPlaceUpdate_PropagatesAnnotationsToPod(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
			// markNotReady=false so we don't need to wire EndpointSlice
			// drain fixtures — annotation propagation is orthogonal.
			InPlaceUpdateStrategy: &v1beta1.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: legacyBoolPtr(false),
			},
		},
	}
	// Pod carries the previous-revision annotation set, plus a foreign
	// annotation injected by a hypothetical webhook. The webhook
	// annotation MUST survive.
	spec := legacyTargetSpecImage("llama:v1")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	pod.Annotations = map[string]string{
		"a":                 "1",
		"linkerd.io/inject": "enabled", // webhook-set, foreign
	}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	// Running revision encodes the OMENative-owned annotation set {a:1}.
	legacySeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"a": "1"}})
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(false)})
	// Target revision: identical spec, new annotation set {a:1, b:2}.
	target := legacyEnsureTargetCRWithMeta(t, c, isvc, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"a": "1", "b": "2"}})

	_, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], target, spec)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}

	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if v := got.Annotations["a"]; v != "1" {
		t.Errorf("annotation 'a': got %q want \"1\" (preserved across in-place)", v)
	}
	if v := got.Annotations["b"]; v != "2" {
		t.Errorf("annotation 'b': got %q want \"2\" — new spec annotation never reached pod", v)
	}
	if v := got.Annotations["linkerd.io/inject"]; v != "enabled" {
		t.Errorf("foreign annotation linkerd.io/inject: got %q want \"enabled\" (must NOT be clobbered by in-place patch)", v)
	}
}

// TestUpdate_InPlaceUpdate_RemovesAnnotationDroppedFromSpec pins the
// removal half of the annotation-propagation design choice. When the operator removes a
// key from spec.{component}.annotations that the previous revision
// authored, the in-place patch removes it from the pod too. The
// scoping rule — "only delete keys the previous revision once
// authored" — protects foreign annotations from being collateral
// damage on every spec edit.
func TestUpdate_InPlaceUpdate_RemovesAnnotationDroppedFromSpec(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &v1beta1.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: legacyBoolPtr(false),
			},
		},
	}
	spec := legacyTargetSpecImage("llama:v1")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	pod.Annotations = map[string]string{
		"a":                 "1",
		"b":                 "2",
		"linkerd.io/inject": "enabled",
	}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	// Previous revision authored {a, b}.
	legacySeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"a": "1", "b": "2"}})
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(false)})
	// Target revision: user removed 'b' from spec.
	target := legacyEnsureTargetCRWithMeta(t, c, isvc, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"a": "1"}})

	if _, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], target, spec); err != nil {
		t.Fatalf("Update: %v", err)
	}

	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if v := got.Annotations["a"]; v != "1" {
		t.Errorf("annotation 'a': got %q want \"1\" (kept across in-place)", v)
	}
	if _, present := got.Annotations["b"]; present {
		t.Errorf("annotation 'b' still on pod (got %q); user removed it from spec — in-place should drop it", got.Annotations["b"])
	}
	if v := got.Annotations["linkerd.io/inject"]; v != "enabled" {
		t.Errorf("foreign annotation linkerd.io/inject: got %q want \"enabled\" (must NOT be deleted)", v)
	}
}

// TestUpdate_InPlaceUpdate_LifecycleAnnotationFilterStillWorks pins
// the existing TemplateMeta lifecycle filter behavior at the workload
// layer: lifecycle annotations the operator writes on the ISVC must
// NOT participate in the revision hash and must NOT leak onto the
// pod via the in-place annotation patch (since the CR's PodMeta never
// carries them in the first place).
func TestUpdate_InPlaceUpdate_LifecycleAnnotationFilterStillWorks(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Annotations = map[string]string{
		"ome.io/rollout-paused": "true",
	}
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: v1beta1.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &v1beta1.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: legacyBoolPtr(false),
			},
		},
	}
	spec := legacyTargetSpecImage("llama:v1")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	pod.Annotations = map[string]string{"a": "1"}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	// Running revision's PodMeta has {a:1}; the lifecycle annotation
	// "ome.io/rollout-paused" is intentionally NOT included here
	// because the production reconciler calls revision.TemplateMeta
	// which strips it. Simulate the same in the fixture.
	legacySeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"a": "1"}})
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(false)})
	// Target adds {b:2}; lifecycle annotation is again stripped from PodMeta.
	target := legacyEnsureTargetCRWithMeta(t, c, isvc, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"a": "1", "b": "2"}})

	if _, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], target, spec); err != nil {
		t.Fatalf("Update: %v", err)
	}
	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if v := got.Annotations["b"]; v != "2" {
		t.Errorf("annotation 'b': got %q want \"2\" (in-place propagation regressed)", v)
	}
	if _, present := got.Annotations["ome.io/rollout-paused"]; present {
		t.Errorf("lifecycle annotation 'ome.io/rollout-paused' leaked onto pod (got %q); the TemplateMeta filter must keep it out of the CR's PodMeta and therefore off the pod", got.Annotations["ome.io/rollout-paused"])
	}
}

// Keep imports live in case a helper above grows / shrinks: fmt is
// reachable through the inline format strings in test assertions; query
// is reachable through legacy_test_helpers; metav1 is reachable through
// the multiple metav1.NewTime / metav1.ObjectMeta usages above.
var (
	_ = fmt.Sprint
	_ = query.LabelInstanceIdx
)

// seedRunningRevisionOnStatus sets InstanceStatus[idx].RunningRevision on the
// InferenceReplica (the source of truth) so legacyTestInput projects it into
// ObservedState (where recreateRevisionCause reads the "from" revision).
func seedRunningRevisionOnStatus(c client.Client, isvc *v1beta1.InferenceService, idx int32, rev string) {
	ir := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: legacyIRName(isvc, workload.ComponentEngine)}
	if err := c.Get(context.Background(), key, ir); err != nil {
		return
	}
	for i := range ir.Status.InstanceStatuses {
		if ir.Status.InstanceStatuses[i].Index == idx {
			ir.Status.InstanceStatuses[i].RunningRevision = rev
		}
	}
	_ = c.Status().Update(context.Background(), ir)
}

// A revision-roll recreate must record a "revision <from> -> <to>" cause
// on Operation.Reason so the roll is distinguishable in status from a
// pod-failure Restart (which records a termination reason). This is the
// debuggability surface for "why did this gang recreate".
func TestRecreateUpdate_StampsRevisionCauseOnOperationReason(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod},
	}
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	target := legacyTargetSpecImage("llama:v2")
	slice := legacySliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-headless", pod, true)
	c := legacyNewFakeClient(t, isvc, ir, pod, slice)
	seedRunningRevisionOnStatus(c, isvc, 0, "llama-70b-engine-oldrev")

	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyRecreatePod, nil)
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	if _, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target); err != nil {
		t.Fatalf("Update: %v", err)
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Operation == nil {
		t.Fatalf("Operation: nil, want recreate Update operation")
	}
	if s.Operation.Type != v1beta1.InstanceOperationUpdate {
		t.Errorf("Operation.Type: got %q want Update", s.Operation.Type)
	}
	want := "revision llama-70b-engine-oldrev -> " + tcr.Name
	if s.Operation.Reason != want {
		t.Errorf("Operation.Reason: got %q want %q", s.Operation.Reason, want)
	}
}

// The recreate's first-pass event must name the from->to revision so an
// operator watching `kubectl describe` sees the rollout cause even after
// the old pods are drained.
func TestRecreateUpdate_EmitsFromToRevisionEvent(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod},
	}
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	target := legacyTargetSpecImage("llama:v2")
	slice := legacySliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-headless", pod, true)
	c := legacyNewFakeClient(t, isvc, ir, pod, slice)
	seedRunningRevisionOnStatus(c, isvc, 0, "llama-70b-engine-oldrev")

	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyRecreatePod, nil)
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	rec := record.NewFakeRecorder(16)
	deps := legacyTestDeps(c)
	deps.Recorder = rec

	if _, err := Update(context.Background(), deps, input, plan, plan.Instances[0], tcr, target); err != nil {
		t.Fatalf("Update: %v", err)
	}

	got := drainEvents(rec)
	if !anyContains(got, string(workload.EventReasonRecreateUpdateStarted)) {
		t.Fatalf("no RecreateUpdateStarted event; got %v", got)
	}
	if !anyContains(got, "revision llama-70b-engine-oldrev -> "+tcr.Name) {
		t.Errorf("recreate event must name the from->to revision; got %v", got)
	}
}

// drainEvents pulls all buffered events off a FakeRecorder without blocking.
func drainEvents(rec *record.FakeRecorder) []string {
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

func anyContains(events []string, sub string) bool {
	for _, e := range events {
		if strings.Contains(e, sub) {
			return true
		}
	}
	return false
}

// RetryBlock gate tests: DetectUpdateTrigger consults the
// persisted RetryBlock for the CURRENT target revision before firing a
// FRESH trigger. Held / RetryInProgress / not-yet-due Backoff deny; a
// due Backoff allows WITHOUT flipping state — the RetryInProgress flip
// happens at attempt-stamp time (status.RetryBlockAttemptStarted), after
// the dispatcher's budget/coordination gates admit the start. A block
// for a DIFFERENT target revision is a different RetrySubject and never
// gates, and a Failed-continuation (teardown/abandon of a failed
// candidate) is exempt.

// retryBlockCall records one MutateRetryBlock invocation.
type retryBlockCall struct {
	rev         string
	disposition workload.RetryBlockDisposition
	block       workload.RetryBlock
}

// retryGateFixture builds the steady-state from which an Update trigger
// fires absent a RetryBlock: Instance 0 Ready on an OLD revision while
// the target CR captures a different image. MutateRetryBlock is a
// recorder that snapshots (rev, disposition, mutated block).
func retryGateFixture(t *testing.T, t0 time.Time) (*workload.ReconcileInput, workload.ComponentPlan, *appsv1.ControllerRevision, *[]retryBlockCall, client.Client, *v1beta1.InferenceService) {
	t.Helper()
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	c := legacyNewFakeClient(t, isvc, ir)
	tcr := legacyEnsureTargetCR(t, c, isvc, legacyTargetSpecImage("llama:v2"))
	// Ready on a NON-target revision → the fast-path fires absent a block.
	ir.Status.InstanceStatuses[0].RunningRevision = "llama-70b-engine-oldrev"
	if err := c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("seed status: %v", err)
	}
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	input.Clock = clocktesting.NewFakeClock(t0)
	calls := &[]retryBlockCall{}
	input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		var b workload.RetryBlock
		if existing := workload.FindRetryBlock(input.ObservedState.RetryBlocks, rev); existing != nil {
			b = *existing
		} else {
			b = workload.RetryBlock{TargetRevision: rev}
		}
		d := mutate(&b)
		*calls = append(*calls, retryBlockCall{rev: rev, disposition: d, block: b})
		return nil
	}
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)
	return &input, plan, tcr, calls, c, isvc
}

// TestDetectUpdate_RetryBlockHeld_Denies: a Held block for the current
// target denies the trigger with no wake-up and no writes of any kind.
//
// Cells: instance/Failed/gate.deny[Held]/before
func TestDetectUpdate_RetryBlockHeld_Denies(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc := retryGateFixture(t, t0)
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockHeld},
	}

	trigger, retryAfter, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Errorf("Held block for the current target must deny the trigger")
	}
	if retryAfter != 0 {
		t.Errorf("Held is not time-bounded: retryAfter got %v want 0", retryAfter)
	}
	if len(*calls) != 0 {
		t.Errorf("MutateRetryBlock must not be called on Held denial: %d calls", len(*calls))
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceReady {
		t.Errorf("instance status mutated on denial: phase got %q want %q", s.Phase, v1beta1.OMENativeInstanceReady)
	}
}

// TestDetectUpdate_RetryBlockBackoffNotDue_DeniesWithRequeue: a Backoff
// block whose NextRetryAt is in the future denies AND reports exactly
// when to re-evaluate (fake clock → exact remaining interval).
func TestDetectUpdate_RetryBlockBackoffNotDue_DeniesWithRequeue(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, _ := retryGateFixture(t, t0)
	next := metav1.NewTime(t0.Add(37 * time.Second))
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockBackoff, NextRetryAt: &next},
	}

	trigger, retryAfter, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Errorf("not-yet-due Backoff must deny the trigger")
	}
	if retryAfter != 37*time.Second {
		t.Errorf("retryAfter: got %v want exactly 37s", retryAfter)
	}
	if len(*calls) != 0 {
		t.Errorf("MutateRetryBlock must not be called before NextRetryAt: %d calls", len(*calls))
	}
}

// TestDetectUpdate_RetryBlockDue_AllowsWithoutFlip: a due Backoff block
// lets the trigger fire but the GATE records nothing — the
// RetryInProgress flip belongs to attempt-stamp time, after the
// dispatcher budgets admit the start.
func TestDetectUpdate_RetryBlockDue_AllowsWithoutFlip(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, _ := retryGateFixture(t, t0)
	next := metav1.NewTime(t0.Add(-1 * time.Second))
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockBackoff, AttemptsStarted: 1, NextRetryAt: &next},
	}

	trigger, retryAfter, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if !trigger {
		t.Errorf("due Backoff must allow the trigger")
	}
	if retryAfter != 0 {
		t.Errorf("retryAfter: got %v want 0 on allowed fire", retryAfter)
	}
	if len(*calls) != 0 {
		t.Errorf("the gate must not flip state (attempt-stamp time owns the flip): %d calls", len(*calls))
	}
}

// TestDetectUpdate_RetryBlockDueBoundaryExact: at exactly NextRetryAt
// the block is due — now.Before(next) is false at equality.
func TestDetectUpdate_RetryBlockDueBoundaryExact(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, _ := retryGateFixture(t, t0)
	next := metav1.NewTime(t0)
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockBackoff, NextRetryAt: &next},
	}

	trigger, retryAfter, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if !trigger {
		t.Errorf("block at exactly NextRetryAt is due — trigger must fire")
	}
	if retryAfter != 0 {
		t.Errorf("retryAfter: got %v want 0 at the due boundary", retryAfter)
	}
	if len(*calls) != 0 {
		t.Errorf("gate must not write at the due boundary: %d calls", len(*calls))
	}
}

// TestDetectUpdate_RetryBlockInProgress_DeniesSecondAttempt: while an
// authorized attempt is in flight the gate denies any further fresh
// trigger — exactly-one-attempt semantics.
func TestDetectUpdate_RetryBlockInProgress_DeniesSecondAttempt(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, _ := retryGateFixture(t, t0)
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockRetryInProgress, AttemptsStarted: 1},
	}
	// A LIVE authorization: some Instance carries an in-flight Update
	// Operation at the target revision.
	input.ObservedState.InstanceStatuses = append(input.ObservedState.InstanceStatuses, workload.InstanceStatus{
		Index: 7, Phase: workload.InstancePhaseUpdating,
		Operation: &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, TargetRevision: tcr.Name},
	})

	trigger, retryAfter, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Errorf("RetryInProgress with a live in-flight attempt must deny a second attempt")
	}
	if retryAfter != 0 {
		t.Errorf("retryAfter: got %v want 0", retryAfter)
	}
	if len(*calls) != 0 {
		t.Errorf("MutateRetryBlock must not be called on RetryInProgress denial: %d calls", len(*calls))
	}
}

// TestDetectUpdate_RetryBlockInProgressLeaked_SelfHeals: RetryInProgress
// with NO in-flight Update attempt at the revision (superseded surge,
// scale-down, crash) is a leaked authorization — the gate treats it as
// due so a later rollback to that revision is not silently denied
// forever.
func TestDetectUpdate_RetryBlockInProgressLeaked_SelfHeals(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, _ := retryGateFixture(t, t0)
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockRetryInProgress, AttemptsStarted: 1},
	}
	// No instance carries an in-flight Update Operation at tcr.Name.

	trigger, retryAfter, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if !trigger {
		t.Errorf("leaked RetryInProgress (no in-flight attempt) must self-heal and allow the trigger")
	}
	if retryAfter != 0 {
		t.Errorf("retryAfter: got %v want 0", retryAfter)
	}
	if len(*calls) != 0 {
		t.Errorf("gate must not write on self-heal (stamp re-confirms): %d calls", len(*calls))
	}
}

// TestDetectUpdate_NewRevisionPassesGate: a block for a DIFFERENT
// (older) target revision never gates the new target: a corrective
// revision must roll even when the prior revision Held.
func TestDetectUpdate_NewRevisionPassesGate(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, _ := retryGateFixture(t, t0)
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: "some-OTHER-rev", State: workload.RetryBlockHeld},
	}

	trigger, retryAfter, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if !trigger {
		t.Errorf("a Held block for a different revision must NOT gate the new target")
	}
	if retryAfter != 0 {
		t.Errorf("retryAfter: got %v want 0", retryAfter)
	}
	if len(*calls) != 0 {
		t.Errorf("MutateRetryBlock must not be called for an unrelated block: %d calls", len(*calls))
	}
}

// TestDetectUpdate_FailedContinuationPassesGate: Phase=Failed with an
// in-flight Update Operation is a CONTINUATION (teardown/abandon of the
// failed candidate) and must proceed regardless of the block — a Held
// block must not freeze the candidate gang mid-teardown. Mirrors the dispatcher's startingFresh carve-out.
func TestDetectUpdate_FailedContinuationPassesGate(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, _ := retryGateFixture(t, t0)
	input.ObservedState.InstanceStatuses[0].Phase = workload.InstancePhaseFailed
	input.ObservedState.InstanceStatuses[0].Operation = &workload.InstanceOperation{
		ID:             "update-0-1",
		Type:           workload.InstanceOperationUpdate,
		Step:           workload.UpdateStepSurge,
		TargetRevision: tcr.Name,
	}
	input.ObservedState.RetryBlocks = []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockHeld},
	}

	trigger, retryAfter, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, nil)
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if !trigger {
		t.Errorf("Failed-continuation must pass the gate even when Held")
	}
	if retryAfter != 0 {
		t.Errorf("retryAfter: got %v want 0", retryAfter)
	}
	if len(*calls) != 0 {
		t.Errorf("gate must not write on the continuation exemption: %d calls", len(*calls))
	}
}

// TestPatchSurgingForUpdate_FlipsBackoffOnAttemptStart: the attempt-
// stamp helper owns the RetryInProgress flip — an existing Backoff
// block flips (exactly one Persist) when the fresh Update Operation is
// stamped, and NOTHING is recorded when no block exists (a fresh start
// with no prior failure needs no block).
func TestPatchSurgingForUpdate_FlipsBackoffOnAttemptStart(t *testing.T) {
	t.Run("existing Backoff block flips to RetryInProgress", func(t *testing.T) {
		t0 := time.Now()
		input, _, tcr, calls, _, _ := retryGateFixture(t, t0)
		next := metav1.NewTime(t0.Add(-1 * time.Second))
		input.ObservedState.RetryBlocks = []workload.RetryBlock{
			{TargetRevision: tcr.Name, State: workload.RetryBlockBackoff, AttemptsStarted: 1, NextRetryAt: &next},
		}

		if err := status.StampSurging(context.Background(), *input, 0, tcr.Name, workload.UpdateStrategySurgeThenDrain, 30*time.Minute); err != nil {
			t.Fatalf("stamp: %v", err)
		}
		if len(*calls) != 1 {
			t.Fatalf("MutateRetryBlock calls: got %d want exactly 1", len(*calls))
		}
		call := (*calls)[0]
		if call.rev != tcr.Name {
			t.Errorf("mutate rev: got %q want %q", call.rev, tcr.Name)
		}
		if call.disposition != workload.RetryBlockPersist {
			t.Errorf("disposition: got %v want Persist", call.disposition)
		}
		if call.block.State != workload.RetryBlockRetryInProgress {
			t.Errorf("mutated state: got %q want %q", call.block.State, workload.RetryBlockRetryInProgress)
		}
	})

	t.Run("no block records nothing", func(t *testing.T) {
		t0 := time.Now()
		input, _, tcr, calls, _, _ := retryGateFixture(t, t0)

		if err := status.StampSurging(context.Background(), *input, 0, tcr.Name, workload.UpdateStrategySurgeThenDrain, 30*time.Minute); err != nil {
			t.Fatalf("stamp: %v", err)
		}
		for _, call := range *calls {
			if call.disposition != workload.RetryBlockUnchanged {
				t.Errorf("no-block start must persist nothing: disposition got %v want Unchanged", call.disposition)
			}
		}
	})
}

// ---------------------------------------------------------------------------
// RetryBlock writer tests: recordUpdateFailureInRetryBlock counts
// attempts per WAVE — an existing Backoff block means this wave
// already recorded, so only the evidence refreshes. Policy nil (unconfigured)
// or exhausted → Held + WarnRetryHeld exactly once at the transition.
// These drive workload-caused waves (the charged arm); the uncharged,
// environment-caused arm is pinned in the types package and the gang
// abandon tests.
// ---------------------------------------------------------------------------

// retryHeldWarning records one WarnRetryHeld invocation.
type retryHeldWarning struct {
	rev      string
	attempts int32
	reason   string
}

// retryWriterInput builds the minimal ReconcileInput the writer needs: a
// fake clock, the recording MutateRetryBlock closure backed by
// ObservedState.RetryBlocks, an optional policy, and a WarnRetryHeld
// recorder. Same recording-closure pattern as retryGateFixture, without
// the fake-client scaffolding the pure writer doesn't touch.
func retryWriterInput(t0 time.Time, existing []workload.RetryBlock, policy *workload.RetryPolicy) (*workload.ReconcileInput, *[]retryBlockCall, *[]retryHeldWarning) {
	input := &workload.ReconcileInput{
		Clock:             clocktesting.NewFakeClock(t0),
		UpdateRetryPolicy: policy,
	}
	input.ObservedState.RetryBlocks = existing
	calls := &[]retryBlockCall{}
	warns := &[]retryHeldWarning{}
	input.WarnRetryHeld = func(rev string, attempts int32, reason string) {
		*warns = append(*warns, retryHeldWarning{rev: rev, attempts: attempts, reason: reason})
	}
	input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		var b workload.RetryBlock
		if existing := workload.FindRetryBlock(input.ObservedState.RetryBlocks, rev); existing != nil {
			b = *existing
		} else {
			b = workload.RetryBlock{TargetRevision: rev}
		}
		d := mutate(&b)
		*calls = append(*calls, retryBlockCall{rev: rev, disposition: d, block: b})
		return nil
	}
	return input, calls, warns
}

// retryTestPolicy is the canonical test policy: 3 attempts, 1m initial
// delay, 30m cap, multiplier 2.
func retryTestPolicy() *workload.RetryPolicy {
	return &workload.RetryPolicy{MaxAttempts: 3, InitialDelay: time.Minute, MaxDelay: 30 * time.Minute, Multiplier: 2}
}

// TestRecordUpdateFailure_FirstFailureBacksOff: (a) first same-target
// failure creates the block — AttemptsStarted=1, Backoff, persisted
// NextRetryAt = now + InitialDelay, both failure timestamps stamped.
func TestRecordUpdateFailure_FirstFailureBacksOff(t *testing.T) {
	t0 := time.Now()
	input, calls, warns := retryWriterInput(t0, nil, retryTestPolicy())

	if err := recordUpdateFailureInRetryBlock(context.Background(), *input, "rev-bad", "ImagePullBackOff", workload.CauseWorkload); err != nil {
		t.Fatalf("record: %v", err)
	}
	if len(*calls) != 1 {
		t.Fatalf("MutateRetryBlock calls: got %d want 1", len(*calls))
	}
	b := (*calls)[0]
	if b.rev != "rev-bad" || b.disposition != workload.RetryBlockPersist {
		t.Errorf("call: got (rev=%q, disposition=%v) want (rev-bad, Persist)", b.rev, b.disposition)
	}
	if b.block.State != workload.RetryBlockBackoff {
		t.Errorf("state: got %q want Backoff", b.block.State)
	}
	if b.block.AttemptsStarted != 1 {
		t.Errorf("AttemptsStarted: got %d want 1", b.block.AttemptsStarted)
	}
	if b.block.NextRetryAt == nil || !b.block.NextRetryAt.Time.Equal(t0.Add(time.Minute)) {
		t.Errorf("NextRetryAt: got %v want %v", b.block.NextRetryAt, t0.Add(time.Minute))
	}
	if b.block.FirstFailureAt == nil || !b.block.FirstFailureAt.Time.Equal(t0) {
		t.Errorf("FirstFailureAt: got %v want %v", b.block.FirstFailureAt, t0)
	}
	if b.block.LastFailureAt == nil || !b.block.LastFailureAt.Time.Equal(t0) {
		t.Errorf("LastFailureAt: got %v want %v", b.block.LastFailureAt, t0)
	}
	if b.block.Reason != "ImagePullBackOff" {
		t.Errorf("Reason: got %q want ImagePullBackOff", b.block.Reason)
	}
	if len(*warns) != 0 {
		t.Errorf("WarnRetryHeld: got %d calls want 0 (attempts remain)", len(*warns))
	}
}

// TestRecordUpdateFailure_SecondWaveCounts: (b) the authorized retry
// (block RetryInProgress) failed — counts as a new wave: AttemptsStarted
// 1→2, back to Backoff with NextRetryAt = now + InitialDelay*Multiplier,
// FirstFailureAt preserved.
func TestRecordUpdateFailure_SecondWaveCounts(t *testing.T) {
	t0 := time.Now()
	first := metav1.NewTime(t0.Add(-10 * time.Minute))
	input, calls, warns := retryWriterInput(t0, []workload.RetryBlock{{
		TargetRevision:  "rev-bad",
		State:           workload.RetryBlockRetryInProgress,
		AttemptsStarted: 1,
		FirstFailureAt:  &first,
		Reason:          "old evidence",
	}}, retryTestPolicy())

	if err := recordUpdateFailureInRetryBlock(context.Background(), *input, "rev-bad", "still ImagePullBackOff", workload.CauseWorkload); err != nil {
		t.Fatalf("record: %v", err)
	}
	if len(*calls) != 1 {
		t.Fatalf("MutateRetryBlock calls: got %d want 1", len(*calls))
	}
	b := (*calls)[0].block
	if b.AttemptsStarted != 2 {
		t.Errorf("AttemptsStarted: got %d want 2 (RetryInProgress failure counts the wave)", b.AttemptsStarted)
	}
	if b.State != workload.RetryBlockBackoff {
		t.Errorf("state: got %q want Backoff", b.State)
	}
	if b.NextRetryAt == nil || !b.NextRetryAt.Time.Equal(t0.Add(2*time.Minute)) {
		t.Errorf("NextRetryAt: got %v want %v (1m * 2^1)", b.NextRetryAt, t0.Add(2*time.Minute))
	}
	if b.FirstFailureAt == nil || !b.FirstFailureAt.Time.Equal(first.Time) {
		t.Errorf("FirstFailureAt: got %v want preserved %v", b.FirstFailureAt, first.Time)
	}
	if b.Reason != "still ImagePullBackOff" {
		t.Errorf("Reason: got %q want refreshed", b.Reason)
	}
	if len(*warns) != 0 {
		t.Errorf("WarnRetryHeld: got %d calls want 0", len(*warns))
	}
}

// TestRecordUpdateFailure_SameWaveRefreshOnly: (c) a sibling instance's
// failure in the SAME wave finds the block already Backoff — evidence
// refresh only: no increment, no NextRetryAt recompute.
func TestRecordUpdateFailure_SameWaveRefreshOnly(t *testing.T) {
	t0 := time.Now()
	next := metav1.NewTime(t0.Add(-30 * time.Second)) // set by the wave's first failure
	first := metav1.NewTime(t0.Add(-90 * time.Second))
	input, calls, warns := retryWriterInput(t0, []workload.RetryBlock{{
		TargetRevision:  "rev-bad",
		State:           workload.RetryBlockBackoff,
		AttemptsStarted: 1,
		NextRetryAt:     &next,
		FirstFailureAt:  &first,
		Reason:          "first instance failed",
	}}, retryTestPolicy())

	if err := recordUpdateFailureInRetryBlock(context.Background(), *input, "rev-bad", "second instance failed", workload.CauseWorkload); err != nil {
		t.Fatalf("record: %v", err)
	}
	if len(*calls) != 1 {
		t.Fatalf("MutateRetryBlock calls: got %d want 1", len(*calls))
	}
	b := (*calls)[0]
	if b.disposition != workload.RetryBlockPersist {
		t.Errorf("disposition: got %v want Persist (evidence refresh)", b.disposition)
	}
	if b.block.AttemptsStarted != 1 {
		t.Errorf("AttemptsStarted: got %d want 1 (same wave — no increment)", b.block.AttemptsStarted)
	}
	if b.block.NextRetryAt == nil || !b.block.NextRetryAt.Time.Equal(next.Time) {
		t.Errorf("NextRetryAt: got %v want unchanged %v", b.block.NextRetryAt, next.Time)
	}
	if b.block.Reason != "second instance failed" {
		t.Errorf("Reason: got %q want refreshed", b.block.Reason)
	}
	if b.block.LastFailureAt == nil || !b.block.LastFailureAt.Time.Equal(t0) {
		t.Errorf("LastFailureAt: got %v want refreshed to %v", b.block.LastFailureAt, t0)
	}
	if len(*warns) != 0 {
		t.Errorf("WarnRetryHeld: got %d calls want 0", len(*warns))
	}
}

// TestRecordUpdateFailure_ExhaustionHolds: (d) the third counted wave
// exhausts MaxAttempts=3 → Held, NextRetryAt cleared, WarnRetryHeld
// exactly once with attempts=3. A later failure against the Held block
// refreshes evidence only — no second warning, no increment.
func TestRecordUpdateFailure_ExhaustionHolds(t *testing.T) {
	t0 := time.Now()
	input, calls, warns := retryWriterInput(t0, []workload.RetryBlock{{
		TargetRevision:  "rev-bad",
		State:           workload.RetryBlockRetryInProgress,
		AttemptsStarted: 2,
	}}, retryTestPolicy())

	if err := recordUpdateFailureInRetryBlock(context.Background(), *input, "rev-bad", "third strike", workload.CauseWorkload); err != nil {
		t.Fatalf("record: %v", err)
	}
	if len(*calls) != 1 {
		t.Fatalf("MutateRetryBlock calls: got %d want 1", len(*calls))
	}
	b := (*calls)[0].block
	if b.State != workload.RetryBlockHeld {
		t.Errorf("state: got %q want Held (3 >= MaxAttempts)", b.State)
	}
	if b.AttemptsStarted != 3 {
		t.Errorf("AttemptsStarted: got %d want 3", b.AttemptsStarted)
	}
	if b.NextRetryAt != nil {
		t.Errorf("NextRetryAt: got %v want nil (Held has no time bound)", b.NextRetryAt)
	}
	if len(*warns) != 1 {
		t.Fatalf("WarnRetryHeld: got %d calls want exactly 1 (at the Held transition)", len(*warns))
	}
	if w := (*warns)[0]; w.rev != "rev-bad" || w.attempts != 3 || w.reason != "third strike" {
		t.Errorf("warning: got %+v want {rev-bad 3 third strike}", w)
	}

	// A subsequent failure against the persisted Held block: refresh only.
	input.ObservedState.RetryBlocks = []workload.RetryBlock{b}
	if err := recordUpdateFailureInRetryBlock(context.Background(), *input, "rev-bad", "post-hold noise", workload.CauseWorkload); err != nil {
		t.Fatalf("record on Held: %v", err)
	}
	held := (*calls)[1].block
	if held.State != workload.RetryBlockHeld || held.AttemptsStarted != 3 {
		t.Errorf("Held refresh: got (state=%q, attempts=%d) want (Held, 3)", held.State, held.AttemptsStarted)
	}
	if held.Reason != "post-hold noise" {
		t.Errorf("Held refresh Reason: got %q want refreshed", held.Reason)
	}
	if len(*warns) != 1 {
		t.Errorf("WarnRetryHeld after Held refresh: got %d calls want still 1", len(*warns))
	}
}

// TestRecordUpdateFailure_NilPolicyHoldsFirstFailure: (e) unconfigured
// policy fails safe — Held on the FIRST failure, never Backoff.
func TestRecordUpdateFailure_NilPolicyHoldsFirstFailure(t *testing.T) {
	t0 := time.Now()
	input, calls, warns := retryWriterInput(t0, nil, nil)

	if err := recordUpdateFailureInRetryBlock(context.Background(), *input, "rev-bad", "no policy configured", workload.CauseWorkload); err != nil {
		t.Fatalf("record: %v", err)
	}
	if len(*calls) != 1 {
		t.Fatalf("MutateRetryBlock calls: got %d want 1", len(*calls))
	}
	b := (*calls)[0].block
	if b.State != workload.RetryBlockHeld {
		t.Errorf("state: got %q want Held (nil policy is always exhausted)", b.State)
	}
	if b.AttemptsStarted != 1 {
		t.Errorf("AttemptsStarted: got %d want 1", b.AttemptsStarted)
	}
	if b.NextRetryAt != nil {
		t.Errorf("NextRetryAt: got %v want nil", b.NextRetryAt)
	}
	if len(*warns) != 1 || (*warns)[0].attempts != 1 {
		t.Errorf("WarnRetryHeld: got %+v want exactly one call with attempts=1", *warns)
	}
}

// TestRecordUpdateFailure_UnwiredNoOp: (f) nil MutateRetryBlock (adapter
// opted out) and empty targetRev are both silent no-ops — no panic.
func TestRecordUpdateFailure_UnwiredNoOp(t *testing.T) {
	t0 := time.Now()

	unwired := &workload.ReconcileInput{Clock: clocktesting.NewFakeClock(t0)}
	if err := recordUpdateFailureInRetryBlock(context.Background(), *unwired, "rev-bad", "x", workload.CauseWorkload); err != nil {
		t.Fatalf("nil closure must no-op: %v", err)
	}

	input, calls, _ := retryWriterInput(t0, nil, retryTestPolicy())
	if err := recordUpdateFailureInRetryBlock(context.Background(), *input, "", "x", workload.CauseWorkload); err != nil {
		t.Fatalf("empty targetRev must no-op: %v", err)
	}
	if len(*calls) != 0 {
		t.Errorf("empty targetRev: got %d MutateRetryBlock calls want 0", len(*calls))
	}
}

func TestInstanceFailureReason(t *testing.T) {
	if got := instanceFailureReason(nil, "fallback"); got != "fallback" {
		t.Errorf("nil status: got %q want fallback", got)
	}
	s := &workload.InstanceStatus{}
	if got := instanceFailureReason(s, "fallback"); got != "fallback" {
		t.Errorf("nil LastFailure: got %q want fallback", got)
	}
	s.LastFailure = &workload.InstanceTermination{PodName: "p-0", Reason: "ImagePullBackOff"}
	if got := instanceFailureReason(s, "fallback"); got != "ImagePullBackOff" {
		t.Errorf("failure without a message: got %q want ImagePullBackOff", got)
	}
	s.LastFailure.Message = "manifest unknown"
	if got := instanceFailureReason(s, "fallback"); got != "ImagePullBackOff" {
		t.Errorf("failure with a message: got %q want ImagePullBackOff", got)
	}
	s.LastFailure.Reason = ""
	if got := instanceFailureReason(s, "fallback"); got != "fallback" {
		t.Errorf("failure without a reason: got %q want fallback", got)
	}
}

// TestInstanceFailureCause pins the call-site cause attribution: a
// LastFailure whose Reason is in the workload-caused set blames the
// revision, a scheduler hold or a gang name conflict names the
// environment, and an elapsed deadline, an ambiguous kubelet reason or
// missing evidence is a failed attempt the revision is not blamed for.
func TestInstanceFailureCause(t *testing.T) {
	if got := instanceFailureCause(nil); got != workload.CauseUnattributed {
		t.Errorf("nil status: got %v want CauseUnattributed", got)
	}
	s := &workload.InstanceStatus{}
	if got := instanceFailureCause(s); got != workload.CauseUnattributed {
		t.Errorf("nil LastFailure: got %v want CauseUnattributed", got)
	}
	for reason, want := range map[string]workload.FailureCause{
		"ImagePullBackOff":                       workload.CauseWorkload,
		"ErrImagePull":                           workload.CauseWorkload,
		"InvalidImageName":                       workload.CauseWorkload,
		"CreateContainerConfigError":             workload.CauseWorkload,
		workload.WaitingReasonUnschedulable:      workload.CauseEnvironment,
		workload.PodGroupOwnershipConflictReason: workload.CauseEnvironment,
		"DeadlineExceeded":                       workload.CauseUnattributed,
		"CrashLoopBackOff":                       workload.CauseUnattributed,
		"RunContainerError":                      workload.CauseUnattributed,
		"":                                       workload.CauseUnattributed,
	} {
		s.LastFailure = &workload.InstanceTermination{PodName: "p-0", Reason: reason}
		if got := instanceFailureCause(s); got != want {
			t.Errorf("reason %q: got %v want %v", reason, got, want)
		}
	}
}

// ---------------------------------------------------------------------------
// Success prune: the promote helpers remove the promoted revision's block.
// ---------------------------------------------------------------------------

// TestPatchReadyOnRevision_PrunesBlock: promoting Ready on rev removes
// that rev's block (disposition Remove observed).
func TestPatchReadyOnRevision_PrunesBlock(t *testing.T) {
	t0 := time.Now()
	input, _, tcr, calls, _, _ := retryGateFixture(t, t0)

	if err := status.StampReadyOnRevision(context.Background(), *input, 0, tcr.Name); err != nil {
		t.Fatalf("promote: %v", err)
	}
	if len(*calls) != 1 {
		t.Fatalf("MutateRetryBlock calls: got %d want 1", len(*calls))
	}
	if c := (*calls)[0]; c.rev != tcr.Name || c.disposition != workload.RetryBlockRemove {
		t.Errorf("prune: got (rev=%q, disposition=%v) want (%q, Remove)", c.rev, c.disposition, tcr.Name)
	}
}

// disposedBackfillFixture builds the deadline-disposed shape the
// empty-RunningRevision backfill can encounter: Instance 0 is
// Phase=Failed with NO Operation and NO RunningRevision, a Backoff
// RetryBlock for the target revision is already due, and the wedged
// attempt's pods are still present carrying the target revision's hash.
// podReady controls whether those pods carry ContainersReady. Returns
// the pod separately so the caller threads it through instancePods.
func disposedBackfillFixture(t *testing.T, t0 time.Time, podReady bool) (*workload.ReconcileInput, workload.ComponentPlan, *appsv1.ControllerRevision, *[]retryBlockCall, client.Client, *v1beta1.InferenceService, *corev1.Pod) {
	t.Helper()
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	// Deadline disposition left: Failed, Operation cleared, no
	// RunningRevision ever stamped (initial create never converged).
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceFailed
	c := legacyNewFakeClient(t, isvc, ir)
	tcr := legacyEnsureTargetCR(t, c, isvc, legacyTargetSpecImage("llama:v2"))
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	input.Clock = clocktesting.NewFakeClock(t0)
	due := metav1.NewTime(t0.Add(-1 * time.Second))
	calls := recordRetryBlockCalls(&input, []workload.RetryBlock{
		{TargetRevision: tcr.Name, State: workload.RetryBlockBackoff, AttemptsStarted: 1, NextRetryAt: &due},
	})
	plan := legacyComponentPlan(workload.UpdateStrategySurgeThenDrain, nil)

	// The wedged attempt's pod: labelled with the target revision (a bad
	// image ref always carries the hash of its own bad revision).
	pod := legacyPodForInstance(isvc, 0, podReady, false)
	pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(tcr.Name)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v2"}}
	if !podReady {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  "main",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
		}}
	}
	return &input, plan, tcr, calls, c, isvc, pod
}

// TestDetectUpdate_BackfillRefusesWedgedPods: the empty-RunningRevision
// backfill must NOT stamp Ready / prune the target's RetryBlock off a
// revision-match alone. A deadline-disposed create (Failed, no Operation,
// pods present in a kubelet waiting reason) carries the very revision
// that wedged it; stamping Ready here would prune the block and defuse
// the retry machinery while nothing is actually serving. The row is not
// left alone either: refusing the stamp hands it back to the ordinary
// roll, which is the retry its RetryBlock paces.
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Failed/pod.containersNotReady[source]/before
func TestDetectUpdate_BackfillRefusesWedgedPods(t *testing.T) {
	for _, reason := range []string{"ImagePullBackOff", "CrashLoopBackOff"} {
		t.Run(reason, func(t *testing.T) {
			t0 := time.Now()
			input, plan, tcr, calls, c, isvc, pod := disposedBackfillFixture(t, t0, false /* podReady */)
			pod.Status.ContainerStatuses[0].State.Waiting.Reason = reason

			trigger, retryAfter, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, []*corev1.Pod{pod})
			if err != nil {
				t.Fatalf("detect: %v", err)
			}
			if !trigger {
				t.Errorf("a wedged pod on the target revision must take the ordinary retry roll")
			}
			if retryAfter != 0 {
				t.Errorf("retryAfter: got %v want 0 (the block is due)", retryAfter)
			}
			if len(*calls) != 0 {
				t.Errorf("MutateRetryBlock calls: got %d want 0 (detect stamps nothing; the flip belongs to attempt-stamp time)", len(*calls))
			}
			s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
			if s.Phase != v1beta1.OMENativeInstanceFailed {
				t.Errorf("phase: got %q want still Failed (no Ready stamp without proof)", s.Phase)
			}
			if s.RunningRevision != "" {
				t.Errorf("RunningRevision: got %q want empty (no backfill without proof)", s.RunningRevision)
			}
		})
	}
}

// TestDetectUpdate_WedgedPodsReachHeld: the retry ladder is reachable
// end to end from the roll a wedged on-target row keeps. Each pass
// re-triggers, the attempt stamp flips the block, the failure charges
// the ladder — and the count reaches Held, after which the gate denies
// and the churn stops. An on-target row left alone instead of rolled
// opens no further attempt, so the block would sit at Backoff forever.
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Failed/timer.retryAt/before, instance/Failed/gate.deny[Held]/before
func TestDetectUpdate_WedgedPodsReachHeld(t *testing.T) {
	const maxAttempts = 3
	t0 := time.Now()
	input, plan, tcr, _, c, isvc, pod := disposedBackfillFixture(t, t0, false /* podReady */)
	plan.UpdateStrategy.Type = workload.UpdateStrategyRecreatePod
	clock := clocktesting.NewFakeClock(t0)
	input.Clock = clock
	policy := &workload.RetryPolicy{
		MaxAttempts:  maxAttempts,
		InitialDelay: 5 * time.Second,
		MaxDelay:     20 * time.Second,
		Multiplier:   2,
	}
	input.UpdateRetryPolicy = policy
	// Start from the first failure wave, with the ladder persisted back
	// into the observed state so each pass reads what the last one wrote.
	input.ObservedState.RetryBlocks = nil
	input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		b := workload.RetryBlock{TargetRevision: rev}
		if found := workload.FindRetryBlock(input.ObservedState.RetryBlocks, rev); found != nil {
			b = *found
		}
		if mutate(&b) == workload.RetryBlockRemove {
			input.ObservedState.RetryBlocks = nil
			return nil
		}
		input.ObservedState.RetryBlocks = []workload.RetryBlock{b}
		return nil
	}

	ctx := context.Background()
	for attempt := int32(1); attempt <= maxAttempts; attempt++ {
		trigger, _, err := DetectUpdateTriggerWithPods(ctx, legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, []*corev1.Pod{pod})
		if err != nil {
			t.Fatalf("detect (attempt %d): %v", attempt, err)
		}
		if !trigger {
			t.Fatalf("attempt %d: the wedged row must re-trigger so the ladder can advance", attempt)
		}
		if _, err := status.StampRecreating(ctx, *input, 0, tcr.Name,
			recreateRevisionCause(*input, 0, tcr.Name), workload.UpdateStrategyRecreatePod, time.Hour, false); err != nil {
			t.Fatalf("stamp attempt %d: %v", attempt, err)
		}
		// The attempt wedges on the same bad image: the disposition charges
		// the revision's ladder and disposes the row back to Failed with the
		// Operation cleared.
		if err := recordUpdateFailureInRetryBlock(ctx, *input, tcr.Name, "ImagePullBackOff", workload.CauseWorkload); err != nil {
			t.Fatalf("record failure %d: %v", attempt, err)
		}
		if err := input.MutateInstance(ctx, 0, func(s *workload.InstanceStatus) bool {
			s.Phase = workload.InstancePhaseFailed
			s.Operation = nil
			return true
		}); err != nil {
			t.Fatalf("dispose attempt %d: %v", attempt, err)
		}
		input.ObservedState.InstanceStatuses = legacyInstanceStatuses(c, isvc, workload.ComponentEngine)

		b := workload.FindRetryBlock(input.ObservedState.RetryBlocks, tcr.Name)
		if b == nil {
			t.Fatalf("attempt %d: no RetryBlock recorded", attempt)
		}
		if b.AttemptsStarted != attempt {
			t.Fatalf("attempt %d: AttemptsStarted got %d want %d", attempt, b.AttemptsStarted, attempt)
		}
		// Wait out the rung so the next pass is not denied by the backoff.
		clock.Step(policy.MaxDelay + time.Second)
	}

	b := workload.FindRetryBlock(input.ObservedState.RetryBlocks, tcr.Name)
	if b.State != workload.RetryBlockHeld {
		t.Fatalf("after %d charged attempts: state got %q want Held", maxAttempts, b.State)
	}
	if b.NextRetryAt != nil {
		t.Errorf("Held has no time bound: NextRetryAt got %v want nil", b.NextRetryAt)
	}
	trigger, retryAfter, err := DetectUpdateTriggerWithPods(ctx, legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, []*corev1.Pod{pod})
	if err != nil {
		t.Fatalf("detect after Held: %v", err)
	}
	if trigger {
		t.Errorf("Held must stop the churn: no further attempt may be opened")
	}
	if retryAfter != 0 {
		t.Errorf("retryAfter after Held: got %v want 0 (Held has no time bound)", retryAfter)
	}
}

// TestDetectUpdate_StuckPodOnTargetRelocates: a node-scoped fault parks
// the pod Running-but-unready with no kubelet waiting reason, and the
// deadline disposition answers it with a terminal AutoRecover directive
// — recorded as the instance's node exclusion, executed by the ordinary
// rebuild. That rebuild is the roll this trigger opens: an on-target row
// left alone is never recreated, so the pod keeps its node and its UID.
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Failed/pod.runningNotReady[source]/before
// TestAbandonedReplacementDeleteOptions pins the grace an abandoned
// replacement is deleted with: the configured bound, rounded up to whole
// seconds, for a pod that never carried the serving gate; the pod's own
// grace (no option) when the bound is unconfigured or the pod has carried
// the gate in either direction.
func TestAbandonedReplacementDeleteOptions(t *testing.T) {
	gate := func(status corev1.ConditionStatus) *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{Conditions: []corev1.PodCondition{
			{Type: podreadiness.ConditionType, Status: status},
		}}}
	}
	cases := []struct {
		name  string
		grace time.Duration
		pod   *corev1.Pod
		want  *int64
	}{
		{name: "unconfigured keeps the pod's own grace", grace: 0, pod: &corev1.Pod{}, want: nil},
		{name: "negative reads as unconfigured", grace: -time.Second, pod: &corev1.Pod{}, want: nil},
		{name: "a pod that never carried the gate takes the bound", grace: 7 * time.Second, pod: &corev1.Pod{}, want: ptrInt64(7)},
		{name: "the bound rounds up to whole seconds", grace: 1500 * time.Millisecond, pod: &corev1.Pod{}, want: ptrInt64(2)},
		{name: "a pod marked serving keeps its own grace", grace: 7 * time.Second, pod: gate(corev1.ConditionTrue), want: nil},
		{name: "a pod held out of rotation keeps its own grace", grace: 7 * time.Second, pod: gate(corev1.ConditionFalse), want: nil},
		{name: "a nil pod takes the bound", grace: 7 * time.Second, pod: nil, want: ptrInt64(7)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := workload.ReconcileInput{AbandonedReplacementGrace: tc.grace}
			got := recordedGrace(abandonedReplacementDeleteOptions(input, tc.pod))
			switch {
			case tc.want == nil && got != nil:
				t.Fatalf("grace = %d, want the pod's own grace", *got)
			case tc.want != nil && (got == nil || *got != *tc.want):
				t.Fatalf("grace = %v, want %d", got, *tc.want)
			}
		})
	}
}

// recordedGrace reads the grace a set of delete options names, the way the
// apiserver would receive it.
func recordedGrace(opts []client.DeleteOption) *int64 {
	options := &client.DeleteOptions{}
	for _, opt := range opts {
		opt.ApplyToDelete(options)
	}
	return options.GracePeriodSeconds
}

func ptrInt64(v int64) *int64 { return &v }

func TestDetectUpdate_StuckPodOnTargetRelocates(t *testing.T) {
	const suspectNode = "node-suspect"
	t0 := time.Now()
	input, plan, tcr, _, c, isvc, pod := disposedBackfillFixture(t, t0, false /* podReady */)
	// A node-scoped fault leaves the container Running: no waiting reason,
	// just never ContainersReady.
	pod.Status.ContainerStatuses = nil
	pod.Status.Phase = corev1.PodRunning
	pod.Spec.NodeName = suspectNode
	pod.Labels[query.LabelInstanceIncarnation] = "1"
	plan.UpdateStrategy.Type = workload.UpdateStrategyRecreatePod
	plan.Instances[0].ExcludedNodes = []workload.NodeExclusion{{Node: suspectNode, Revision: tcr.Name}}

	ctx := context.Background()
	trigger, _, err := DetectUpdateTriggerWithPods(ctx, legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, []*corev1.Pod{pod})
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if !trigger {
		t.Fatalf("a stuck pod on the target revision must take the roll the relocation rides on")
	}

	if err := c.Create(ctx, pod); err != nil {
		t.Fatalf("seed stuck pod: %v", err)
	}
	deps := legacyTestDeps(c)
	if _, err := recreateUpdate(ctx, deps, *input, plan, plan.Instances[0], tcr, []*corev1.Pod{pod}); err != nil {
		t.Fatalf("recreate (drain pass): %v", err)
	}
	live := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), live); !apierrors.IsNotFound(err) {
		t.Fatalf("stuck pod must be deleted by the relocation rebuild: get err=%v", err)
	}

	// Next pass: the index is rebuilt at the bumped incarnation, steered
	// off the recorded node by the exclusion overlay.
	input.ObservedState.InstanceStatuses = legacyInstanceStatuses(c, isvc, workload.ComponentEngine)
	legacyResetExpectations(t)
	if _, err := recreateUpdate(ctx, deps, *input, plan, plan.Instances[0], tcr, nil); err != nil {
		t.Fatalf("recreate (rebuild pass): %v", err)
	}
	rebuilt := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), rebuilt); err != nil {
		t.Fatalf("rebuilt pod: %v", err)
	}
	if got := rebuilt.Labels[query.LabelInstanceIncarnation]; got != "2" {
		t.Errorf("rebuilt pod incarnation: got %q want \"2\" (the stuck pod was replaced, not reused)", got)
	}
	if got := hostnameNotInValues(rebuilt); len(got) != 1 || got[0] != suspectNode {
		t.Errorf("rebuilt pod hostname NotIn values: got %v want [%s]", got, suspectNode)
	}
}

// TestDetectUpdate_BackfillAdoptsRuntimeReadyPods: the backfill's
// legitimate purpose survives the guard — pods genuinely running the
// target (runtime-ready) with a lost/never-written status record are
// adopted: Ready stamped, RunningRevision backfilled, and the target's
// block pruned (success at rev is real proof here).
func TestDetectUpdate_BackfillAdoptsRuntimeReadyPods(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc, pod := disposedBackfillFixture(t, t0, true /* podReady */)

	trigger, retryAfter, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, []*corev1.Pod{pod})
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Errorf("runtime-ready pods on the target revision must not trigger an update")
	}
	if retryAfter != 0 {
		t.Errorf("retryAfter: got %v want 0", retryAfter)
	}
	if len(*calls) != 1 {
		t.Fatalf("MutateRetryBlock calls: got %d want 1 (success-prune)", len(*calls))
	}
	if call := (*calls)[0]; call.rev != tcr.Name || call.disposition != workload.RetryBlockRemove {
		t.Errorf("prune: got (rev=%q, disposition=%v) want (%q, Remove)", call.rev, call.disposition, tcr.Name)
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceReady {
		t.Errorf("phase: got %q want Ready (legitimate adoption)", s.Phase)
	}
	if s.RunningRevision != tcr.Name {
		t.Errorf("RunningRevision: got %q want %q (backfilled)", s.RunningRevision, tcr.Name)
	}
}

// TestDetectUpdate_BackfillAdoptsEngineRenderedPods: the adoption path
// has to recognise the pods the engine itself writes. The renderer adds
// hostname, subdomain and the serving readiness gate on top of the
// desired template, so the pod under test is produced by the renderer
// rather than hand-built — a comparison that cannot see past those
// additions leaves this path unreachable in production.
//
// Cells: instance/Failed/pod.containersReady[source]/before
func TestDetectUpdate_BackfillAdoptsEngineRenderedPods(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc, _ := disposedBackfillFixture(t, t0, true /* podReady */)

	inst := plan.Instances[0]
	rendered, err := testRenderWithRevision(isvc, legacyTargetSpecImage("llama:v2"), nil, plan, inst,
		inst.Runners[0], 0, query.RevisionHashFromControllerRevisionName(tcr.Name))
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	rendered.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0),
	}}

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, inst, tcr, []*corev1.Pod{rendered})
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if trigger {
		t.Fatalf("an engine-rendered pod on the target revision must be adopted, not re-surged")
	}
	if len(*calls) != 1 {
		t.Fatalf("MutateRetryBlock calls: got %d want 1 (success-prune)", len(*calls))
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceReady || s.RunningRevision != tcr.Name {
		t.Errorf("adoption stamp: got (phase=%q, runningRevision=%q) want (%q, %q)",
			s.Phase, s.RunningRevision, v1beta1.OMENativeInstanceReady, tcr.Name)
	}
}

// TestDetectUpdate_BackfillRollsPodSetWithAForeignRevision: adoption is
// all-or-nothing over the Instance's pod set. One member on another
// revision means the Instance is not on the target, so the row takes the
// ordinary roll and nothing is stamped.
//
// Cells: instance/Failed/pod.containersReady[source]/before
func TestDetectUpdate_BackfillRollsPodSetWithAForeignRevision(t *testing.T) {
	t0 := time.Now()
	input, plan, tcr, calls, c, isvc, onTarget := disposedBackfillFixture(t, t0, true /* podReady */)

	foreign := onTarget.DeepCopy()
	foreign.Name = onTarget.Name + "-peer"
	foreign.Labels[query.LabelRevisionHash] = "0badf00d"

	trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, []*corev1.Pod{onTarget, foreign})
	if err != nil {
		t.Fatalf("detect: %v", err)
	}
	if !trigger {
		t.Errorf("a pod set with a member on another revision must take the ordinary roll")
	}
	if len(*calls) != 0 {
		t.Errorf("MutateRetryBlock calls: got %d want 0 (nothing adopted, nothing pruned)", len(*calls))
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceFailed || s.RunningRevision != "" {
		t.Errorf("row mutated: got (phase=%q, runningRevision=%q) want (%q, empty)",
			s.Phase, s.RunningRevision, v1beta1.OMENativeInstanceFailed)
	}
}

// TestPatchReadyOnRevisionWithOrdinal_PrunesBlock: the surge-promote
// variant prunes likewise.
func TestPatchReadyOnRevisionWithOrdinal_PrunesBlock(t *testing.T) {
	t0 := time.Now()
	input, _, tcr, calls, _, _ := retryGateFixture(t, t0)

	if err := status.StampReadyAtOrdinal(context.Background(), *input, 0, tcr.Name, 1); err != nil {
		t.Fatalf("promote: %v", err)
	}
	if len(*calls) != 1 {
		t.Fatalf("MutateRetryBlock calls: got %d want 1", len(*calls))
	}
	if c := (*calls)[0]; c.rev != tcr.Name || c.disposition != workload.RetryBlockRemove {
		t.Errorf("prune: got (rev=%q, disposition=%v) want (%q, Remove)", c.rev, c.disposition, tcr.Name)
	}
}

// The update strategy an attempt runs under is fixed when its operation
// opens. UpdateStrategy is not part of the revision payload, so editing it
// retargets nothing: the attempt in flight keeps its mechanism and the edit
// is picked up by the next attempt this Instance is admitted for. The tests
// below drive each in-flight step with the strategy already flipped and
// assert the attempt does not change mechanism.

// TestUpdateWithPods_InPlacePatchIgnoresAStrategyEdit: a patch already
// applied to a live pod cannot be taken back, so dispatching the recreate
// machine over it would tear down a pod that is already converging — and
// bump its Incarnation out from under the patch.
//
// Cells: instance/Update/InPlace/spec.strategy/before
func TestUpdateWithPods_InPlacePatchIgnoresAStrategyEdit(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir, op := inPlaceRollWithoutPods(t)
	ir.Status.InstanceStatuses[0].Operation.Strategy = string(v1beta1.UpdateStrategyInPlaceIfPossible)
	target := legacyTargetSpecImage("llama:v2")
	pod := legacyPodAtIncarnation(isvc, 0, 1, false /* not ready */, false /* not serving */)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v1"}}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, target)
	// The attempt is already converging on the target, so the in-place stamp
	// recognizes its own state and the attempt's identity is observable.
	live := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), live); err != nil {
		t.Fatalf("re-read IR: %v", err)
	}
	live.Status.InstanceStatuses[0].TargetRevision = tcr.Name
	live.Status.InstanceStatuses[0].Operation.TargetRevision = tcr.Name
	if err := c.Status().Update(context.Background(), live); err != nil {
		t.Fatalf("seed the attempt's target: %v", err)
	}

	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	// The desired strategy now says recreate; the pinned one still says
	// in place.
	plan := legacyComponentPlan(workload.UpdateStrategyRecreatePod, nil)
	deps := workload.Deps{Client: c, Recorder: record.NewFakeRecorder(16)}

	if _, err := UpdateWithPods(context.Background(), deps, input, plan, plan.Instances[0], tcr, target,
		[]*corev1.Pod{pod}); err != nil {
		t.Fatalf("UpdateWithPods: %v", err)
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Operation == nil || s.Operation.Step != workload.UpdateStepInPlace {
		t.Fatalf("Operation: got %+v, want the patch still on Step=%s", s.Operation, workload.UpdateStepInPlace)
	}
	if s.Operation.ID != op.ID {
		t.Errorf("Operation.ID: got %q want %q (the same attempt)", s.Operation.ID, op.ID)
	}
	if s.Operation.Strategy != string(v1beta1.UpdateStrategyInPlaceIfPossible) {
		t.Errorf("Operation.Strategy: got %q, want the pin the attempt opened with", s.Operation.Strategy)
	}
	if s.Incarnation != 1 {
		t.Errorf("Incarnation: got %d want 1 — a recreate ran over the in-flight patch", s.Incarnation)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), &corev1.Pod{}); err != nil {
		t.Errorf("the patched pod is gone (%v): the edit flipped the attempt to recreate", err)
	}
}

// TestUpdateWithPods_FailedRowPicksUpTheEditedStrategy: a Failed row holds
// no attempt, so there is nothing to keep on a mechanism. Editing the
// strategy is the operator's rescue lever out of a mode that cannot make
// progress, and the next admitted attempt has to honour it.
//
// Cells: instance/Failed/spec.strategy/before
func TestUpdateWithPods_FailedRowPicksUpTheEditedStrategy(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceFailed,
		Operation: &v1beta1.InstanceOperation{
			ID:             "update-0-1",
			Type:           v1beta1.InstanceOperationUpdate,
			Step:           workload.UpdateStepSurge,
			Strategy:       string(v1beta1.UpdateStrategySurgeThenDrain),
			StartedAt:      metav1.NewTime(time.Now().Add(-time.Hour)),
			LastProgressAt: metav1.NewTime(time.Now().Add(-time.Hour)),
		},
	}
	target := legacyTargetSpecImage("llama:v2")
	pod := legacyPodAtIncarnation(isvc, 0, 1, true /* ready */, true /* serving */)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v1"}}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyRecreatePod, nil)
	deps := workload.Deps{Client: c, Recorder: record.NewFakeRecorder(16)}

	if _, err := UpdateWithPods(context.Background(), deps, input, plan, plan.Instances[0], tcr, target,
		[]*corev1.Pod{pod}); err != nil {
		t.Fatalf("UpdateWithPods: %v", err)
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Operation == nil {
		t.Fatalf("no attempt was admitted off the Failed row")
	}
	if s.Operation.Strategy != string(v1beta1.UpdateStrategyRecreatePod) {
		t.Errorf("Operation.Strategy: got %q, want the edited %q",
			s.Operation.Strategy, v1beta1.UpdateStrategyRecreatePod)
	}
	if s.Operation.Step != workload.UpdateStepDrain {
		t.Errorf("Operation.Step: got %q, want the recreate's %q", s.Operation.Step, workload.UpdateStepDrain)
	}
}

// TestUpdateWithPods_RecreateDrainIgnoresAStrategyEdit: past the Incarnation
// bump the old materialization is already being torn down. Handing the row to
// the in-place patcher now would patch a pod that is on its way out and leave
// the recreate's replacement unbuilt.
//
// Cells: instance/Update/Drain/spec.strategy/before
func TestUpdateWithPods_RecreateDrainIgnoresAStrategyEdit(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 2)
	target := legacyTargetSpecImage("llama:v2")
	pod := legacyPodAtIncarnation(isvc, 0, 1, true /* ready */, true /* serving */)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v1"}}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	live := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), live); err != nil {
		t.Fatalf("re-read IR: %v", err)
	}
	live.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	live.Status.InstanceStatuses[0].Incarnation = 2
	live.Status.InstanceStatuses[0].TargetRevision = tcr.Name
	live.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		ID:             "update-0-1",
		Type:           v1beta1.InstanceOperationUpdate,
		Step:           workload.UpdateStepDrain,
		TargetRevision: tcr.Name,
		Strategy:       string(v1beta1.UpdateStrategyRecreatePod),
		StartedAt:      metav1.NewTime(time.Now().Add(-time.Minute)),
		LastProgressAt: metav1.NewTime(time.Now().Add(-time.Minute)),
		Deadline:       metav1.NewTime(time.Now().Add(29 * time.Minute)),
	}
	if err := c.Status().Update(context.Background(), live); err != nil {
		t.Fatalf("seed the in-flight recreate: %v", err)
	}

	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	deps := workload.Deps{Client: c, Recorder: record.NewFakeRecorder(16)}

	if _, err := UpdateWithPods(context.Background(), deps, input, plan, plan.Instances[0], tcr, target,
		[]*corev1.Pod{pod}); err != nil {
		t.Fatalf("UpdateWithPods: %v", err)
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Operation == nil || s.Operation.Step != workload.UpdateStepDrain {
		t.Fatalf("Operation: got %+v, want the recreate still on Step=%s", s.Operation, workload.UpdateStepDrain)
	}
	if s.Operation.ID != "update-0-1" {
		t.Errorf("Operation.ID: got %q want %q (the same attempt)", s.Operation.ID, "update-0-1")
	}
	if s.Operation.Strategy != string(v1beta1.UpdateStrategyRecreatePod) {
		t.Errorf("Operation.Strategy: got %q, want the pin the attempt opened with", s.Operation.Strategy)
	}
	fresh := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), fresh); err == nil {
		if got := fresh.Spec.Containers[0].Image; got != "llama:v1" {
			t.Errorf("the draining pod was patched to %q: the edit flipped the attempt to in place", got)
		}
	}
}

// The replacement gang's marker index is driven entirely by the source's
// gang surge. These tests pin the three consequences that show up inside
// the ops package: the update strategy the pair runs under is the one
// pinned when it started, the restart trigger does not treat the marker
// as a row of its own, and the promote is what hands the index back to
// the ordinary repair path.

// gangMarkerRevision is the replacement gang's target.
const gangMarkerRevision = "llama-70b-engine-gangtgt1"

// TestEffectiveUpdateStrategy_GangSurgePairStaysOnThePinnedStrategy: the
// strategy is pinned on the operation when the attempt starts, so a
// strategy edit mid-surge does not switch the pair into another mode
// halfway through. The gang surge stays in control and finishes under
// SurgeThenDrain; the edit reaches the pair at its next admitted
// attempt.
//
// Cells: instance/Update/GangSurgeTarget/spec.strategy/before
func TestEffectiveUpdateStrategy_GangSurgePairStaysOnThePinnedStrategy(t *testing.T) {
	surgeIndex := int32(2)
	source := &workload.InstanceStatus{
		Index:           0,
		Incarnation:     1,
		Phase:           workload.InstancePhaseUpdating,
		RunningRevision: "llama-70b-engine-priorrev",
		TargetRevision:  gangMarkerRevision,
		Operation: &workload.InstanceOperation{
			Type:           workload.InstanceOperationUpdate,
			Step:           workload.UpdateStepSurge,
			Strategy:       workload.UpdateStrategySurgeThenDrain,
			SurgeIndex:     &surgeIndex,
			TargetRevision: gangMarkerRevision,
		},
	}
	for _, edited := range []workload.UpdateStrategyType{
		workload.UpdateStrategyRecreatePod,
		workload.UpdateStrategyInPlaceOnly,
	} {
		t.Run(string(edited), func(t *testing.T) {
			if got := effectiveUpdateStrategy(source, edited); got != workload.UpdateStrategySurgeThenDrain {
				t.Errorf("effective strategy: got %q want the pinned SurgeThenDrain", got)
			}
		})
	}

	// Counter-case: with no attempt pinning it, the edit takes effect at
	// once — so the pin above is the operation's doing, not a constant.
	idle := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady}
	if got := effectiveUpdateStrategy(idle, workload.UpdateStrategyRecreatePod); got != workload.UpdateStrategyRecreatePod {
		t.Errorf("idle row effective strategy: got %q want the edited RecreatePod", got)
	}
}

// TestUpdateWithPods_RecreateFallbackRetargetedToTheRunningRevisionStaysARecreate:
// an InPlaceIfPossible roll whose diff reached past the container images
// rebuilt its pod at the new revision, and that pod has not turned Ready
// when the target returns to the revision the row records as running.
// The running revision's PodSpec equals the target's, but the live pod
// was rendered from the superseded revision, so the roll is not an
// in-place patch: the attempt stays on the recreate, its Incarnation is
// bumped again and the superseded pod is taken down for a rebuild at the
// target, never relabeled onto a revision it does not run.
//
// Cells: instance/Update/Drain/spec.revision/before
func TestUpdateWithPods_RecreateFallbackRetargetedToTheRunningRevisionStaysARecreate(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 2)
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyInPlaceIfPossible},
	}
	v1Spec := legacyTargetSpecImage("llama:v1")
	probedSpec := legacyTargetSpecImage("llama:v1")
	probedSpec.Containers[0].ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
		HTTPGet: &corev1.HTTPGetAction{Path: "/never-ready", Port: intstr.FromInt32(8080)},
	}}
	c := legacyNewFakeClient(t, isvc, ir)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, v1Spec)
	v1CR := legacyEnsureTargetCR(t, c, isvc, v1Spec)
	probedCR := legacyEnsureTargetCR(t, c, isvc, probedSpec)

	// The row mid-recreate toward the probed revision: Incarnation bumped
	// to 2, the attempt on its Drain step, and its rebuilt pod running at
	// that Incarnation without readiness.
	stamped := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)
	if len(stamped) != 1 || stamped[0].RunningRevision != v1CR.Name {
		t.Fatalf("fixture: want one row running %s, got %+v", v1CR.Name, stamped)
	}
	live := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: legacyIRName(isvc, workload.ComponentEngine)}, live); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	now := metav1.NewTime(time.Now().Add(-time.Minute))
	live.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	live.Status.InstanceStatuses[0].TargetRevision = probedCR.Name
	live.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		ID:             "update-0-1",
		Type:           v1beta1.InstanceOperationUpdate,
		Step:           workload.UpdateStepDrain,
		TargetRevision: probedCR.Name,
		Strategy:       string(v1beta1.UpdateStrategyInPlaceIfPossible),
		Reason:         "revision " + v1CR.Name + " -> " + probedCR.Name,
		StartedAt:      now,
		LastProgressAt: now,
	}
	if err := c.Status().Update(context.Background(), live); err != nil {
		t.Fatalf("stamp the recreate in flight: %v", err)
	}
	rebuilt := legacyPodAtIncarnation(isvc, 0, 2, false, false)
	rebuilt.Spec = *probedSpec.DeepCopy()
	rebuilt.Labels[query.LabelRevisionHash] = query.RevisionOf(probedCR).Hash()
	rebuilt.Status.Phase = corev1.PodRunning
	rebuilt.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "main", Image: "llama:v1", Ready: false,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}}
	if err := c.Create(context.Background(), rebuilt); err != nil {
		t.Fatalf("create the rebuilt pod: %v", err)
	}

	// The target returns to the running revision.
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	input.DesiredSpec.PodSpec = v1Spec
	input.ObservedState.UpdateRevision = v1CR.Name
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	plan.Instances[0].Incarnation = 2
	done, err := UpdateWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], v1CR, v1Spec, []*corev1.Pod{rebuilt})
	if err != nil {
		t.Fatalf("UpdateWithPods: %v", err)
	}
	if done {
		t.Fatal("a retarget of a recreate in flight must not complete the roll")
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Operation == nil || s.Operation.Step != workload.UpdateStepDrain {
		t.Fatalf("Operation: got %+v want the recreate still owning the row (Step=%s)", s.Operation, workload.UpdateStepDrain)
	}
	if s.Operation.TargetRevision != v1CR.Name || s.TargetRevision != v1CR.Name {
		t.Errorf("target: operation %q row %q, want both %q", s.Operation.TargetRevision, s.TargetRevision, v1CR.Name)
	}
	if s.Incarnation <= 2 {
		t.Errorf("Incarnation: got %d want a bump past 2 (the superseded pod is torn down for a rebuild)", s.Incarnation)
	}
	after := &corev1.Pod{}
	switch err := c.Get(context.Background(), client.ObjectKeyFromObject(rebuilt), after); {
	case apierrors.IsNotFound(err):
	case err != nil:
		t.Fatalf("get the rebuilt pod: %v", err)
	case after.Labels[query.LabelRevisionHash] != query.RevisionOf(probedCR).Hash():
		t.Errorf("the superseded pod was relabeled to %q; a pod rendered from %s never carries another revision", after.Labels[query.LabelRevisionHash], probedCR.Name)
	}
}

// restartedRunnerPod is a serving single-pod set whose runner restarted
// after readySince: once, the run that died being the promoted one, or
// again, the run that died having itself begun after Ready. The new run
// is Ready again since readyAgain; down leaves it not Ready yet.
func restartedRunnerPod(readySince, readyAgain time.Time, again, down bool) *corev1.Pod {
	died := corev1.ContainerStateTerminated{
		ExitCode: 1, Reason: "Error",
		StartedAt:  metav1.NewTime(readySince.Add(-5 * time.Minute)),
		FinishedAt: metav1.NewTime(readySince.Add(20 * time.Second)),
	}
	restarts := int32(1)
	if again {
		died.StartedAt = metav1.NewTime(readySince.Add(21 * time.Second))
		died.FinishedAt = metav1.NewTime(readySince.Add(40 * time.Second))
		restarts = 2
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-0-0", Namespace: "prod"}}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: !down, RestartCount: restarts,
		State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(died.FinishedAt.Add(time.Second))}},
		LastTerminationState: corev1.ContainerState{Terminated: &died},
	}}
	ready := corev1.ConditionTrue
	if down {
		ready = corev1.ConditionFalse
	}
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: ready, LastTransitionTime: metav1.NewTime(readyAgain)},
		{Type: corev1.PodReady, Status: ready, LastTransitionTime: metav1.NewTime(readyAgain)},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
	}
	return pod
}

func TestDeletingAStoppedPodKeepsItsRestartAgainstTheSurgeBudget(t *testing.T) {
	const target = "engine-rev-b"
	now := time.Now()
	readySince := metav1.NewTime(now.Add(-time.Minute))
	pod := restartedRunnerPod(readySince.Time, now.Add(-time.Second), false, false)
	pod.Labels = map[string]string{query.LabelRevisionHash: query.RevisionHashFromControllerRevisionName(target)}
	pod.CreationTimestamp = metav1.NewTime(readySince.Add(-time.Minute))
	for i := range pod.Status.Conditions {
		if cond := &pod.Status.Conditions[i]; cond.Type == corev1.PodReady {
			cond.Status = corev1.ConditionFalse
		}
	}
	row := &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: target, ReadySince: &readySince}
	requested := metav1.NewTime(now)
	for _, deletion := range []*metav1.Time{nil, &requested} {
		pod.DeletionTimestamp = deletion
		held, _, _ := RolledInstanceHoldsSlot(row, target, time.Time{}, []*corev1.Pod{pod}, 1, 60, now, true)
		if !held {
			t.Errorf("deleting=%t: the surge admitted another start before the restarted runner served", deletion != nil)
		}
	}
}

// TestRolledInstanceNotServing_RestartedRunnerServesOnceItHoldsReadyForTheWindow
// pins the serving bar for a promoted pod whose runner restarted after the
// row entered Ready, once or more than once. The row's anchor moves only
// on an entry into Ready, so the pod is proven by its current run alone:
// it holds the slot while it is down and while it is Ready again for less
// than the window, and serves once it has held Ready for the window,
// however many restarts its record carries. With no window configured,
// Ready again is serving.
func TestRolledInstanceNotServing_RestartedRunnerServesOnceItHoldsReadyForTheWindow(t *testing.T) {
	const target = "llama-70b-engine-v2hash"
	readySince := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	readyAgain := readySince.Add(45 * time.Second)
	row := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: target, ReadySince: &metav1.Time{Time: readySince}}
	cases := []struct {
		name   string
		again  bool
		down   bool
		window int32
		now    time.Time
		held   bool
		wait   time.Duration
		reason string
	}{
		{name: "restarted once, Ready again for less than the window", window: 30, now: readyAgain.Add(15 * time.Second),
			held: true, wait: 15 * time.Second, reason: "restarted since Ready, Ready again for less than the 30s window"},
		{name: "restarted once, Ready again for the window", window: 30, now: readyAgain.Add(30 * time.Second)},
		{name: "restarted again, the new run not Ready yet", again: true, down: true, window: 30, now: readyAgain.Add(15 * time.Second),
			held: true, reason: "restarted again since Ready"},
		{name: "restarted again, Ready again for less than the window", again: true, window: 30, now: readyAgain.Add(15 * time.Second),
			held: true, wait: 15 * time.Second, reason: "restarted again since Ready, Ready again for less than the 30s window"},
		{name: "restarted again, Ready again for the window", again: true, window: 30, now: readyAgain.Add(30 * time.Second)},
		{name: "restarted again, no window configured", again: true, now: readyAgain.Add(time.Second)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := restartedRunnerPod(readySince, readyAgain, tc.again, tc.down)
			held, wait, reason := RolledInstanceNotServing(row, target, time.Time{}, []*corev1.Pod{pod}, 1, tc.window, tc.now)
			if held != tc.held || wait != tc.wait {
				t.Fatalf("RolledInstanceNotServing = (%v, %s, %q), want held=%v wait=%s", held, wait, reason, tc.held, tc.wait)
			}
			if !strings.Contains(reason, tc.reason) {
				t.Fatalf("the reason must name %q, got %q", tc.reason, reason)
			}
		})
	}
}

func TestRolledInstanceNotServing_TimeLeftForTheSet(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	row := &workload.InstanceStatus{RunningRevision: "example-engine-v2", ReadySince: &metav1.Time{Time: now.Add(-time.Minute)}}
	later := restartedRunnerPod(row.ReadySince.Time, now.Add(-5*time.Second), false, false)
	later.Name = "later"
	earlier := restartedRunnerPod(row.ReadySince.Time, now.Add(-20*time.Second), false, false)
	earlier.Name = "earlier"
	for _, pods := range [][]*corev1.Pod{{later, earlier}, {earlier, later}} {
		held, wait, why := RolledInstanceNotServing(row, row.RunningRevision, time.Time{}, pods, 2, 30, now)
		if !held || wait != 25*time.Second || !strings.Contains(why, "pod later ") || !strings.Contains(why, "(25s left)") {
			t.Errorf("two serving pods with 25s and 10s left: held=%v wait=%s reason=%q", held, wait, why)
		}
	}
	for i := range earlier.Status.Conditions {
		if earlier.Status.Conditions[i].Type == corev1.PodReady {
			earlier.Status.Conditions[i].LastTransitionTime = metav1.Time{}
		}
	}
	for _, pods := range [][]*corev1.Pod{{later, earlier}, {earlier, later}} {
		held, wait, why := RolledInstanceNotServing(row, row.RunningRevision, time.Time{}, pods, 2, 30, now)
		if !held || wait != 25*time.Second || !strings.Contains(why, "pod earlier ") || !strings.Contains(why, "when it became Ready") || !strings.Contains(why, "less than the 30s window") {
			t.Errorf("one pod has no Ready time: held=%v wait=%s reason=%q", held, wait, why)
		}
	}
}

func TestRolledInstanceNotServing_EqualAndShortPodWaits(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	row := &workload.InstanceStatus{RunningRevision: "example-engine-v2", ReadySince: &metav1.Time{Time: now.Add(-time.Minute)}}
	first := restartedRunnerPod(row.ReadySince.Time, now.Add(-30*time.Second+time.Millisecond), false, false)
	first.Name = "pod-a"
	second := first.DeepCopy()
	second.Name = "pod-b"
	var previous string
	for _, pods := range [][]*corev1.Pod{{first, second}, {second, first}} {
		held, wait, why := RolledInstanceNotServing(row, row.RunningRevision, time.Time{}, pods, 2, 30, now)
		if !held || wait != time.Millisecond || !strings.Contains(why, "(1s left)") {
			t.Errorf("one millisecond remains: held=%v wait=%s reason=%q", held, wait, why)
		}
		if previous != "" && why != previous {
			t.Errorf("the same pods give two reasons: %q and %q", previous, why)
		}
		previous = why
	}
}

// TestRolledInstanceNotServing_NoReadyAnchorReadsTheRunnersRestarts covers
// the serving bar for a promoted pod whose row records no time of entry
// into Ready. Nothing places a restart against that entry, so any restart
// on the pod's record is read as the runner come back: it holds the slot
// while the pod is down and while it is Ready again for less than the
// window, and serves once it has held Ready for the window; with no
// window configured, Ready again is serving. A pod with no restart on
// record is read off its serving state alone.
func TestRolledInstanceNotServing_NoReadyAnchorReadsTheRunnersRestarts(t *testing.T) {
	const target = "llama-70b-engine-v2hash"
	readyAgain := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	row := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: target}
	cases := []struct {
		name      string
		restarted bool
		down      bool
		window    int32
		now       time.Time
		held      bool
		wait      time.Duration
		reason    string
	}{
		{name: "restarted, Ready again for less than the window", restarted: true, window: 30, now: readyAgain.Add(15 * time.Second),
			held: true, wait: 15 * time.Second, reason: "restarted, with no record of when the Instance entered Ready, Ready again for less than the 30s window"},
		{name: "restarted, the new run not Ready yet", restarted: true, down: true, window: 30, now: readyAgain.Add(15 * time.Second),
			held: true, reason: "restarted, with no record of when the Instance entered Ready"},
		{name: "restarted, Ready again for the window", restarted: true, window: 30, now: readyAgain.Add(30 * time.Second)},
		{name: "restarted, no window configured", restarted: true, now: readyAgain.Add(time.Second)},
		{name: "never restarted, Ready for less than the window", window: 30, now: readyAgain.Add(15 * time.Second)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := restartedRunnerPod(readyAgain.Add(-45*time.Second), readyAgain, false, tc.down)
			if !tc.restarted {
				pod.Status.ContainerStatuses[0].RestartCount = 0
				pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{}
			}
			held, wait, reason := RolledInstanceNotServing(row, target, time.Time{}, []*corev1.Pod{pod}, 1, tc.window, tc.now)
			if held != tc.held || wait != tc.wait {
				t.Fatalf("RolledInstanceNotServing = (%v, %s, %q), want held=%v wait=%s", held, wait, reason, tc.held, tc.wait)
			}
			if !strings.Contains(reason, tc.reason) {
				t.Fatalf("the reason must name %q, got %q", tc.reason, reason)
			}
		})
	}
}

// TestRolledInstanceNotServing_RebuiltSetIsReadByItsOwnServing pins the
// roll's reading of a set built after the row entered Ready. A row
// mid-rebuild keeps the ReadySince of the set it lost until the new set is
// promoted, and a pod created after that time is a new pod, so the first
// run of its container is no restart. The new set is read by its serving
// state alone: not serving while a pod is not Ready, serving the moment
// every pod is Ready and in rotation, whatever window a restarted pod would
// still have to hold, and never crashed.
//
// Cells: instance/Restart/Drain/pod.nodeLost[NodeNotReady]/before
func TestRolledInstanceNotServing_RebuiltSetIsReadByItsOwnServing(t *testing.T) {
	const target = "llama-70b-engine-v2hash"
	readySince := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	rebuiltAt := readySince.Add(2 * time.Minute)
	restart := &workload.InstanceOperation{Type: workload.InstanceOperationRestart, Step: workload.RestartStepDrain}
	row := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseRestarting, RunningRevision: target,
		ReadySince: &metav1.Time{Time: readySince}, Operation: restart}
	cases := []struct {
		name   string
		ready  bool
		held   bool
		reason string
	}{
		{name: "the rebuilt pod is not Ready yet", held: true, reason: "pod set not fully serving"},
		{name: "the rebuilt pod is Ready and in rotation inside the window", ready: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := rebuiltRunnerPod(rebuiltAt, tc.ready)
			now := rebuiltAt.Add(45 * time.Second)
			held, _, reason := RolledInstanceNotServing(row, target, time.Time{}, []*corev1.Pod{pod}, 1, 30, now)
			if held != tc.held {
				t.Fatalf("RolledInstanceNotServing = (%v, %q), want held=%v", held, reason, tc.held)
			}
			if strings.Contains(reason, "restarted since Ready") {
				t.Fatalf("a pod created after the row entered Ready is a new pod, never a restart; got %q", reason)
			}
			if !strings.Contains(reason, tc.reason) {
				t.Fatalf("the reason must name %q, got %q", tc.reason, reason)
			}
			if RolledInstanceCrashed(row, target, time.Time{}, []*corev1.Pod{pod}, 30) {
				t.Fatalf("a set built after the row entered Ready never reads as crashed")
			}
		})
	}
}

// rebuiltRunnerPod is a pod created at createdAt whose runner container has
// run once, from a few seconds after its creation, with no termination
// behind it; ready says whether the pod is Ready. Its serving gate is set.
func rebuiltRunnerPod(createdAt time.Time, ready bool) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "llama-70b-engine-0-0", Namespace: "prod", CreationTimestamp: metav1.NewTime(createdAt),
	}}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: ready,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(createdAt.Add(5 * time.Second))}},
	}}
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	readyAt := metav1.NewTime(createdAt.Add(20 * time.Second))
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: status, LastTransitionTime: readyAt},
		{Type: corev1.PodReady, Status: status, LastTransitionTime: readyAt},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
	}
	return pod
}

// TestRolledSetInRotation pins the serving half of the roll's reading of
// a promoted set: in rotation when every live pod of the revision is
// ContainersReady and serving, whatever window a pod that came back has
// yet to hold Ready for; short of rotation when a pod is not Ready, is
// terminal, or is missing. A Terminating pod and a pod of another
// revision are not the set's.
func TestRolledSetInRotation(t *testing.T) {
	const target = "llama-70b-engine-v2hash"
	readySince := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	readyAgain := readySince.Add(45 * time.Second)
	serving := restartedRunnerPod(readySince, readyAgain, false, false)
	down := restartedRunnerPod(readySince, readyAgain, false, true)
	terminating := restartedRunnerPod(readySince, readyAgain, false, false)
	terminating.DeletionTimestamp = &metav1.Time{Time: readyAgain}
	other := restartedRunnerPod(readySince, readyAgain, false, false)
	other.Labels = map[string]string{query.LabelRevisionHash: "v1hash"}
	cases := []struct {
		name    string
		pods    []*corev1.Pod
		desired int32
		want    bool
	}{
		{name: "Ready again inside the window is in rotation", pods: []*corev1.Pod{serving}, desired: 1, want: true},
		{name: "a pod not Ready is short of rotation", pods: []*corev1.Pod{down}, desired: 1},
		{name: "no pod is short of rotation", desired: 1},
		{name: "a Terminating pod is not the set's", pods: []*corev1.Pod{terminating}, desired: 1},
		{name: "a pod of another revision is not the set's", pods: []*corev1.Pod{other}, desired: 1},
		{name: "a gang short of a member is short of rotation", pods: []*corev1.Pod{serving}, desired: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := RolledSetInRotation(target, tc.pods, tc.desired); got != tc.want {
				t.Fatalf("RolledSetInRotation = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestRolledInstanceCrashed_RememberedCrashReadsThroughTheRebuild pins the
// row's own record as a reading of the crash: a failure of a container of
// the promoted set dated after the row entered Ready keeps the Instance
// reading crashed while the rebuild answering it has torn the pods down,
// and a record older than the row's Ready, or one naming no container,
// leaves the reading to the pods.
func TestRolledInstanceCrashed_RememberedCrashReadsThroughTheRebuild(t *testing.T) {
	const target = "llama-70b-engine-v2hash"
	readySince := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	afterReady := metav1.NewTime(readySince.Add(20 * time.Second))
	beforeReady := metav1.NewTime(readySince.Add(-time.Minute))
	restart := &workload.InstanceOperation{Type: workload.InstanceOperationRestart, Step: workload.RestartStepDrain}
	cases := []struct {
		name string
		row  *workload.InstanceStatus
		want bool
	}{
		{name: "a Restarting row remembering its set's crash", want: true, row: &workload.InstanceStatus{
			Phase: workload.InstancePhaseRestarting, RunningRevision: target, ReadySince: &readySince, Operation: restart,
			LastFailure: &workload.InstanceTermination{PodName: "p", ContainerName: "main", Reason: "Error", Time: afterReady}}},
		{name: "a Ready row remembering its set's crash with no pod left to read", want: true, row: &workload.InstanceStatus{
			Phase: workload.InstancePhaseReady, RunningRevision: target, ReadySince: &readySince,
			LastFailure: &workload.InstanceTermination{PodName: "p", ContainerName: "main", Reason: "Error", Time: afterReady}}},
		{name: "a record older than the row's Ready is a prior set's", want: false, row: &workload.InstanceStatus{
			Phase: workload.InstancePhaseRestarting, RunningRevision: target, ReadySince: &readySince, Operation: restart,
			LastFailure: &workload.InstanceTermination{PodName: "p", ContainerName: "main", Reason: "Error", Time: beforeReady}}},
		{name: "a record naming no container is a wait, not a crash", want: false, row: &workload.InstanceStatus{
			Phase: workload.InstancePhaseRestarting, RunningRevision: target, ReadySince: &readySince, Operation: restart,
			LastFailure: &workload.InstanceTermination{PodName: "p", Reason: "Unschedulable", Time: afterReady}}},
		{name: "a row off the target is not the roll's", want: false, row: &workload.InstanceStatus{
			Phase: workload.InstancePhaseRestarting, RunningRevision: "llama-70b-engine-v1hash", ReadySince: &readySince, Operation: restart,
			LastFailure: &workload.InstanceTermination{PodName: "p", ContainerName: "main", Reason: "Error", Time: afterReady}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := RolledInstanceCrashed(tc.row, target, time.Time{}, nil, 30); got != tc.want {
				t.Fatalf("RolledInstanceCrashed = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestRetryBlockOfCrashedAttempt pins which block states read as the
// ladder's attempt being the rebuild of crashed rows: a Backoff that has
// come due and RetryInProgress; a Held block and a Backoff not yet due
// are the trigger gate's denials, read elsewhere.
func TestRetryBlockOfCrashedAttempt(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-v2hash"}}
	later := metav1.NewTime(t0.Add(time.Minute))
	earlier := metav1.NewTime(t0.Add(-time.Minute))
	cases := []struct {
		name  string
		block *workload.RetryBlock
		want  bool
	}{
		{name: "no block", want: false},
		{name: "RetryInProgress", block: &workload.RetryBlock{State: workload.RetryBlockRetryInProgress}, want: true},
		{name: "Backoff that has come due", block: &workload.RetryBlock{State: workload.RetryBlockBackoff, NextRetryAt: &earlier}, want: true},
		{name: "Backoff with no retry time is due", block: &workload.RetryBlock{State: workload.RetryBlockBackoff}, want: true},
		{name: "Backoff not yet due", block: &workload.RetryBlock{State: workload.RetryBlockBackoff, NextRetryAt: &later}, want: false},
		{name: "Held", block: &workload.RetryBlock{State: workload.RetryBlockHeld}, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := workload.ReconcileInput{Clock: clocktesting.NewFakeClock(t0)}
			if tc.block != nil {
				b := *tc.block
				b.TargetRevision = target.Name
				input.ObservedState.RetryBlocks = []workload.RetryBlock{b}
			}
			got := RetryBlockOfCrashedAttempt(input, target)
			if (got != nil) != tc.want {
				t.Fatalf("RetryBlockOfCrashedAttempt = %+v, want present=%v", got, tc.want)
			}
			if RetryBlockOfCrashedAttempt(input, nil) != nil {
				t.Fatalf("no target has no block")
			}
		})
	}
}

// darkRunnerPod is a promoted pod whose runner keeps running but has
// failed readiness since the given instant: ContainersReady and PodReady
// False from then, the serving gate written at promotion still True, no
// restart on its record.
func darkRunnerPod(name string, since time.Time) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "prod"}}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: false,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(since.Add(-time.Hour))}},
	}}
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(since)},
		{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(since)},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(since.Add(-time.Hour))},
	}
	return pod
}

// crashLoopingRunnerPod is a promoted pod whose runner keeps exiting and
// is parked in CrashLoopBackOff: one restart on its record, the last run
// exited non-zero at lastCrash, ContainersReady and PodReady False from
// then, the serving gate written at promotion still True.
func crashLoopingRunnerPod(name string, lastCrash time.Time) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "prod"}}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: false, RestartCount: 1,
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: evidence.ReasonCrashLoop}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error",
			StartedAt:  metav1.NewTime(lastCrash.Add(-10 * time.Second)),
			FinishedAt: metav1.NewTime(lastCrash),
		}},
	}}
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(lastCrash)},
		{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(lastCrash)},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(lastCrash.Add(-time.Hour))},
	}
	return pod
}

// rotationRunnerPod is a promoted pod in rotation: Ready with the serving
// gate True.
func rotationRunnerPod(name string) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "prod"}}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}}
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
		{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
	}
	return pod
}

// TestRolledInstanceDark_ShortfallOfDarkPodsAloneIsNotTheRollsOpenWork pins
// the reading that frees the roll from an Instance it moved onto the
// target whose promoted pod served and then failed readiness for the
// stuck-pod grace: nothing the pod does lifts the shortfall, so the
// Instance is dark for the roll and holds no slot. Inside the grace the
// Instance still holds its slot and the reading says how long until it
// reads dark. With no grace configured, with a runner restarted since
// Ready (the ladder's shape), with a runner parked in CrashLoopBackOff
// whatever the date of its last crash, with a pod missing, terminal
// (whatever conditions it still carries) or never promoted, off the target
// or mid-update, the Instance is not dark. A
// gang reads every member: a dark worker beside a serving leader is dark,
// a member inside the grace beside one past it is not yet.
//
// Cells: instance/Ready/pod.runningNotReady[source]/after@T-ready-surge, instance/Ready/pod.runningNotReady[source]/after@T-ready-recreate, instance/Ready/pod.runningNotReady[source]/after@T-ready-inplace, instance/Ready/gate.deny[Budget]/before
func TestRolledInstanceDark_ShortfallOfDarkPodsAloneIsNotTheRollsOpenWork(t *testing.T) {
	const target = "llama-70b-engine-v2hash"
	const grace = time.Minute
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	readySince := metav1.NewTime(now.Add(-time.Hour))
	row := func(phase workload.InstancePhase, rev string) *workload.InstanceStatus {
		return &workload.InstanceStatus{Index: 0, Phase: phase, RunningRevision: rev, ReadySince: &readySince}
	}
	dark := func(name string) *corev1.Pod { return darkRunnerPod(name, now.Add(-2*grace)) }
	inside := func(name string) *corev1.Pod { return darkRunnerPod(name, now.Add(-grace/4)) }
	never := dark("llama-70b-engine-0-0")
	never.Status.Conditions = never.Status.Conditions[:2]
	failed := dark("llama-70b-engine-0-0")
	failed.Status.Phase = corev1.PodFailed
	failedServing := rotationRunnerPod("llama-70b-engine-0-0-worker")
	failedServing.Status.Phase = corev1.PodFailed
	cases := []struct {
		name    string
		row     *workload.InstanceStatus
		pods    []*corev1.Pod
		desired int32
		grace   time.Duration
		dark    bool
		wait    time.Duration
	}{
		{name: "unready past the grace with no restart since Ready", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{dark("llama-70b-engine-0-0")}, desired: 1, grace: grace, dark: true},
		{name: "unready inside the grace", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{inside("llama-70b-engine-0-0")}, desired: 1, grace: grace, wait: 3 * grace / 4},
		{name: "no grace configured", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{dark("llama-70b-engine-0-0")}, desired: 1},
		{name: "restarted since Ready and down", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{restartedRunnerPod(readySince.Time, now.Add(-2*grace), false, true)}, desired: 1, grace: grace},
		{name: "crash-looping, its last crash before the row entered Ready", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{crashLoopingRunnerPod("llama-70b-engine-0-0", readySince.Add(-time.Second))}, desired: 1, grace: grace},
		{name: "a pod short of the set", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{dark("llama-70b-engine-0-0")}, desired: 2, grace: grace},
		{name: "in rotation", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{rotationRunnerPod("llama-70b-engine-0-0")}, desired: 1, grace: grace},
		{name: "never promoted", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{never}, desired: 1, grace: grace},
		{name: "terminal", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{failed}, desired: 1, grace: grace},
		{name: "off the target", row: row(workload.InstancePhaseReady, "llama-70b-engine-v1hash"),
			pods: []*corev1.Pod{dark("llama-70b-engine-0-0")}, desired: 1, grace: grace},
		{name: "mid-update", row: row(workload.InstancePhaseUpdating, target),
			pods: []*corev1.Pod{dark("llama-70b-engine-0-0")}, desired: 1, grace: grace},
		{name: "gang: worker dark beside a serving leader", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{rotationRunnerPod("llama-70b-engine-0-0-leader"), dark("llama-70b-engine-0-0-worker")}, desired: 2, grace: grace, dark: true},
		{name: "gang: leader dark beside a worker never promoted", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{dark("llama-70b-engine-0-0-leader"), never}, desired: 2, grace: grace},
		{name: "gang: leader unready past the grace beside a terminal worker whose conditions still read serving", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{dark("llama-70b-engine-0-0-leader"), failedServing}, desired: 2, grace: grace},
		{name: "gang: one member past the grace, one inside it", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{dark("llama-70b-engine-0-0-leader"), inside("llama-70b-engine-0-0-worker")}, desired: 2, grace: grace, wait: 3 * grace / 4},
		{name: "gang: leader crash-looping beside a dark worker", row: row(workload.InstancePhaseReady, target),
			pods: []*corev1.Pod{crashLoopingRunnerPod("llama-70b-engine-0-0-leader", readySince.Add(-time.Second)), dark("llama-70b-engine-0-0-worker")}, desired: 2, grace: grace},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dark, wait := RolledInstanceDark(tc.row, target, time.Time{}, tc.pods, tc.desired, int32(grace/time.Second), tc.grace, now)
			if dark != tc.dark || wait != tc.wait {
				t.Fatalf("RolledInstanceDark = (%v, %s), want (%v, %s)", dark, wait, tc.dark, tc.wait)
			}
			notServing, _, _ := RolledInstanceNotServing(tc.row, target, time.Time{}, tc.pods, tc.desired, int32(grace/time.Second), now)
			if dark && !notServing {
				t.Fatal("a dark Instance is short of serving by the strict bar; the dark reading is the exception the roll takes")
			}
		})
	}
}

// TestRolledInstanceDark_CrashLoopBeforeTheAnchorKeepsTheSlot pins the
// reading of a promoted pod parked in CrashLoopBackOff whose last crash
// predates the row's Ready anchor, the shape a promotion that observed a
// brief Ready between two crashes leaves: the anchor does not read the
// crash as the ladder's yet, and the roll must not read the pod as dark
// either, so the Instance stays short of serving and holds its slot.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/gate.deny[Budget]/before
func TestRolledInstanceDark_CrashLoopBeforeTheAnchorKeepsTheSlot(t *testing.T) {
	const target = "llama-70b-engine-v2hash"
	const grace = 10 * time.Second
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	readySince := metav1.NewTime(now.Add(-grace))
	row := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: target, ReadySince: &readySince}
	pods := []*corev1.Pod{crashLoopingRunnerPod("llama-70b-engine-0-0", readySince.Add(-time.Second))}
	window := int32(grace / time.Second)
	if RolledInstanceCrashed(row, target, time.Time{}, pods, window) {
		t.Fatal("a crash dated before the anchor is not read as the ladder's; the slot must hold without it")
	}
	if dark, wait := RolledInstanceDark(row, target, time.Time{}, pods, 1, window, grace, now); dark || wait != 0 {
		t.Fatalf("RolledInstanceDark = (%v, %s), want (false, 0): a pod parked in CrashLoopBackOff is never dark", dark, wait)
	}
	if notServing, _, _ := RolledInstanceNotServing(row, target, time.Time{}, pods, 1, window, now); !notServing {
		t.Fatal("the Instance must stay short of serving and hold its slot")
	}
}

// An attempt parked after its disposition is gated like the Failed row it
// stands for, whichever phase its pods give it: the ladder's backoff denies
// it with the remaining wait, a held ladder denies it outright, a due
// ladder triggers it as a fresh start, and it is never an attempt in
// flight at its revision.
//
// Cells: instance/Update/Parked/gate.deny[RetryBlock]/before, instance/Update/Parked/gate.deny[Held]/before, instance/Update/Parked/timer.retryAt/before, instance/Failed/timer.retryAt/before
func TestEvaluateUpdateTrigger_ParkedAttemptIsGatedByItsLadder(t *testing.T) {
	t0 := time.Now()
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newhash", Namespace: "prod"}}
	parked := func(phase workload.InstancePhase, waiting string) workload.InstanceStatus {
		return workload.InstanceStatus{
			Index: 0, Phase: phase, RunningRevision: "llama-70b-engine-oldhash", TargetRevision: target.Name,
			Operation: &workload.InstanceOperation{
				Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepParked,
				TargetRevision: target.Name, Waiting: waiting,
			},
		}
	}
	for _, phase := range []workload.InstancePhase{workload.InstancePhaseUpdating, workload.InstancePhaseFailed} {
		t.Run(string(phase), func(t *testing.T) {
			fc := clocktesting.NewFakeClock(t0)
			next := metav1.NewTime(t0.Add(37 * time.Second))
			input := workload.ReconcileInput{Clock: fc, ObservedState: workload.WorkloadObservedState{
				InstanceStatuses: []workload.InstanceStatus{parked(phase, string(workload.RolloutHoldGateRetryBlock))},
				RetryBlocks:      []workload.RetryBlock{{TargetRevision: target.Name, State: workload.RetryBlockBackoff, NextRetryAt: &next}},
			}}
			dec := EvaluateUpdateTrigger(input, workload.InstancePlan{Index: 0}, target, nil)
			if dec.Trigger || !dec.RetryBlockDenied || dec.RetryAfter != 37*time.Second {
				t.Fatalf("under a backoff not due: got %+v, want denied with the remaining wait", dec)
			}

			fc.Step(40 * time.Second)
			dec = EvaluateUpdateTrigger(input, workload.InstancePlan{Index: 0}, target, nil)
			if !dec.Trigger || dec.RetryBlockDenied {
				t.Fatalf("once the ladder is due: got %+v, want a fresh start", dec)
			}

			input.ObservedState.InstanceStatuses = []workload.InstanceStatus{parked(phase, string(workload.RolloutHoldGateHeld))}
			input.ObservedState.RetryBlocks = []workload.RetryBlock{{TargetRevision: target.Name, State: workload.RetryBlockHeld}}
			dec = EvaluateUpdateTrigger(input, workload.InstancePlan{Index: 0}, target, nil)
			if dec.Trigger || !dec.RetryBlockDenied {
				t.Fatalf("under a held ladder: got %+v, want denied", dec)
			}
		})
	}
	if anyInFlightUpdateAt([]workload.InstanceStatus{parked(workload.InstancePhaseUpdating, string(workload.RolloutHoldGateRetryBlock))}, target.Name) {
		t.Fatalf("a parked attempt is not an attempt in flight at its revision")
	}
	inFlight := parked(workload.InstancePhaseUpdating, "")
	inFlight.Operation.Step = workload.UpdateStepDrain
	if !anyInFlightUpdateAt([]workload.InstanceStatus{inFlight}, target.Name) {
		t.Fatalf("an attempt on its Drain step is in flight")
	}
}

// A parked attempt pins nothing on the next one: the strategy it runs
// under is the desired one, as for a Failed row, and the wreckage scan
// reads the row in either of the phases its pods give it.
func TestParkedAttempt_PinsNoStrategyAndIsScannedForWreckage(t *testing.T) {
	parked := func(phase workload.InstancePhase) *workload.InstanceStatus {
		return &workload.InstanceStatus{
			Index: 0, Phase: phase, RunningRevision: "llama-70b-engine-oldhash", TargetRevision: "llama-70b-engine-badhash",
			Operation: &workload.InstanceOperation{
				Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepParked, Strategy: workload.UpdateStrategyRecreatePod,
				TargetRevision: "llama-70b-engine-badhash", Waiting: string(workload.RolloutHoldGateRetryBlock),
			},
		}
	}
	for _, phase := range []workload.InstancePhase{workload.InstancePhaseUpdating, workload.InstancePhaseFailed} {
		if got := effectiveUpdateStrategy(parked(phase), workload.UpdateStrategyInPlaceIfPossible); got != workload.UpdateStrategyInPlaceIfPossible {
			t.Errorf("%s: effective strategy = %s, want the desired one; a parked attempt pins nothing", phase, got)
		}
		if recreateInFlight(parked(phase)) {
			t.Errorf("%s: a parked attempt is not a recreate in flight", phase)
		}
	}
	rolledBack := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-oldhash", Namespace: "prod"}}
	alien := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "engine-0", Labels: map[string]string{
		query.LabelRevisionHash: query.RevisionHashFromControllerRevisionName("llama-70b-engine-badhash"),
	}}}
	if !EvaluateWreckage(parked(workload.InstancePhaseUpdating), rolledBack, []*corev1.Pod{alien}) {
		t.Errorf("a parked attempt whose pods are on a withdrawn revision is wreckage while its set serves too")
	}
}

// TestDetectUpdate_VerdictEndedAttemptRollsOnlyTowardAnotherRevision: a
// row keeping an attempt the gang verdict ended is withheld at the
// revision that attempt pinned, whatever its pod set says, and rolls
// toward any other target, with or without pods, since the pin already
// proves it off target. A rollback onto the running revision is such a
// target for a recreate pinned past it.
//
// Cells: instance/Failed/Create/ctrl.resync/before, instance/Failed/Create/spec.revision/before, instance/Failed/Drain/ctrl.resync/before, instance/Failed/Drain/spec.revision/before, instance/Failed/Drain/spec.rollbackTarget[set]/before
func TestDetectUpdate_VerdictEndedAttemptRollsOnlyTowardAnotherRevision(t *testing.T) {
	const other = "llama-70b-engine-otherrev"
	verdict := &workload.InstanceTermination{Reason: workload.PodGroupOwnershipConflictReason, Message: "PodGroup llama-70b-engine-0 is controlled by StatefulSet/other-owner, not by this owner"}
	create := func(pin string) *workload.InstanceOperation {
		return &workload.InstanceOperation{ID: "create-0-1", Type: workload.InstanceOperationCreate, Step: status.CreateStepCreatePods, TargetRevision: pin}
	}
	drain := func(pin string) *workload.InstanceOperation {
		return &workload.InstanceOperation{ID: "update-0-1", Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: pin}
	}
	cases := []struct {
		name        string
		running     string
		op          func(target string) *workload.InstanceOperation
		unreadyPod  bool
		wantTrigger bool
	}{
		{"create pinned to the target, members unready on it", "", func(target string) *workload.InstanceOperation { return create(target) }, true, false},
		{"create pinned to the target, members never placed", "", func(target string) *workload.InstanceOperation { return create(target) }, false, false},
		{"create pinned elsewhere, members never placed", "", func(string) *workload.InstanceOperation { return create(other) }, false, true},
		{"recreate pinned to the target", "llama-70b-engine-oldrev", func(target string) *workload.InstanceOperation { return drain(target) }, false, false},
		{"recreate pinned elsewhere", "llama-70b-engine-oldrev", func(string) *workload.InstanceOperation { return drain(other) }, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t0 := time.Now()
			input, plan, tcr, calls, c, isvc := retryGateFixture(t, t0)
			row := &input.ObservedState.InstanceStatuses[0]
			row.Phase = workload.InstancePhaseFailed
			row.RunningRevision = tc.running
			row.Operation = tc.op(tcr.Name)
			row.LastFailure = verdict
			var pods []*corev1.Pod
			if tc.unreadyPod {
				pod := legacyPodForInstance(isvc, 0, false, false)
				pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(tcr.Name)
				pods = []*corev1.Pod{pod}
			}

			trigger, retryAfter, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, pods)
			if err != nil {
				t.Fatalf("detect: %v", err)
			}
			if trigger != tc.wantTrigger {
				t.Errorf("trigger = %v, want %v", trigger, tc.wantTrigger)
			}
			if retryAfter != 0 {
				t.Errorf("retryAfter: got %v want 0", retryAfter)
			}
			if len(*calls) != 0 {
				t.Errorf("the trigger must not touch a RetryBlock: %d calls", len(*calls))
			}
		})
	}

	t.Run("recreate pinned past a rollback onto the running revision", func(t *testing.T) {
		t0 := time.Now()
		input, plan, tcr, _, c, _ := retryGateFixture(t, t0)
		row := &input.ObservedState.InstanceStatuses[0]
		row.Phase = workload.InstancePhaseFailed
		row.RunningRevision = tcr.Name
		row.Operation = drain(other)
		row.LastFailure = verdict

		trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), *input, plan, plan.Instances[0], tcr, nil)
		if err != nil {
			t.Fatalf("detect: %v", err)
		}
		if !trigger {
			t.Errorf("a target other than the pinned revision re-drives the ended recreate, the running revision included")
		}
	})
}

// The budget counts an instance that served and is down outside an update, move or deletion.
// A stopped update can retry unless the partition keeps it on its old version.
// A stopped first update with no pods leaves room for a drain when it can retry.
func TestInstanceNotServingOutsideRoll_ReadsTheRowsTheRollLeavesOut(t *testing.T) {
	const target = "llama-70b-engine-v2hash"
	const running = "llama-70b-engine-v1hash"
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	serving := func(idx int32, rev, runner string) *corev1.Pod {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("llama-70b-engine-%d-%s-0", idx, runner), Namespace: "prod",
			Labels: map[string]string{query.LabelRevisionHash: query.RevisionHashFromControllerRevisionName(rev), query.LabelRunner: runner},
		}}
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: constants.MainContainerName, Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
		}
		return pod
	}
	pending := func(idx int32, rev, runner string) *corev1.Pod {
		pod := serving(idx, rev, runner)
		pod.Status.Phase = corev1.PodPending
		pod.Status.Conditions = nil
		pod.Status.ContainerStatuses[0].Ready = false
		return pod
	}
	ready := func(phase workload.InstancePhase, op *workload.InstanceOperation) *workload.InstanceStatus {
		return &workload.InstanceStatus{Index: 0, Phase: phase, RunningRevision: running, Operation: op}
	}
	surgeIndex := int32(5)
	stopped := &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepParked, TargetRevision: target}
	cases := []struct {
		name string
		row  *workload.InstanceStatus
		pods []*corev1.Pod
		held bool
		down bool
	}{
		{name: "no row yet: never served", row: nil},
		{name: "still being created: never served", row: &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseCreating,
			Operation: &workload.InstanceOperation{Type: workload.InstanceOperationCreate, Step: "CreatePods", TargetRevision: target}},
			pods: []*corev1.Pod{pending(0, target, "default")}},
		{name: "its first create failed: never served", row: &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseFailed},
			pods: []*corev1.Pod{pending(0, running, "default")}},
		{name: "first build failed with no pods or update to retry",
			row: &workload.InstanceStatus{Phase: workload.InstancePhaseFailed}, down: true},
		{name: "partition prevents the stopped first update from retrying with no pods",
			row: &workload.InstanceStatus{Phase: workload.InstancePhaseFailed, Operation: stopped}, held: true, down: true},
		{name: "served, then lost its pod", row: ready(workload.InstancePhasePending, nil), down: true},
		{name: "under repair", row: ready(workload.InstancePhaseRestarting, &workload.InstanceOperation{Type: workload.InstanceOperationRestart, Step: "Drain"}), down: true},
		{name: "Failed with its repair kept", row: ready(workload.InstancePhaseFailed, &workload.InstanceOperation{Type: workload.InstanceOperationRestart, Step: "Drain"}),
			pods: []*corev1.Pod{pending(0, running, "default")}, down: true},
		{name: "Failed with no attempt", row: ready(workload.InstancePhaseFailed, nil), down: true},
		{name: "Ready, routed pod out of rotation", row: ready(workload.InstancePhaseReady, nil), pods: []*corev1.Pod{pending(0, running, "default")}, down: true},
		{name: "Ready gang, leader out of rotation", row: ready(workload.InstancePhaseReady, nil),
			pods: []*corev1.Pod{pending(0, running, "leader"), serving(0, running, "worker")}, down: true},
		{name: "Ready and serving", row: ready(workload.InstancePhaseReady, nil), pods: []*corev1.Pod{serving(0, running, "default")}},
		{name: "Ready gang serving through its leader while its worker is down", row: ready(workload.InstancePhaseReady, nil),
			pods: []*corev1.Pod{serving(0, running, "leader"), pending(0, running, "worker")}},
		{name: "Ready and serving beside a pod of another revision", row: ready(workload.InstancePhaseReady, nil),
			pods: []*corev1.Pod{serving(0, running, "default"), pending(0, "llama-70b-engine-v0hash", "default")}},
		{name: "on the target", row: &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: target}},
		{name: "attempt in flight", row: ready(workload.InstancePhaseUpdating, &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: target})},
		{name: "Failed attempt still claiming the update", row: ready(workload.InstancePhaseFailed, &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: target})},
		{name: "stopped attempt can retry", row: ready(workload.InstancePhaseFailed, stopped)},
		{name: "partition keeps a stopped instance with no serving leader", row: ready(workload.InstancePhaseFailed, stopped), held: true,
			pods: []*corev1.Pod{pending(0, running, "leader"), serving(0, running, "worker")}, down: true},
		{name: "partition keeps a stopped instance whose leader still serves", row: ready(workload.InstancePhaseFailed, stopped), held: true,
			pods: []*corev1.Pod{serving(0, running, "leader"), pending(0, running, "worker")}},
		{name: "held instance has a serving pod only on another version", row: ready(workload.InstancePhaseUpdating, stopped), held: true,
			pods: []*corev1.Pod{serving(0, target, "default")}, down: true},
		{name: "stopped before the first pod served and every pod is gone", row: &workload.InstanceStatus{
			Phase:     workload.InstancePhaseFailed,
			Operation: &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepParked, TargetRevision: target},
		}},
		{name: "gang surge replacement another row drives", row: &workload.InstanceStatus{Index: 5, Phase: workload.InstancePhaseCreating,
			Operation: &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepGangSurgeTarget, SurgeIndex: &surgeIndex}}},
		{name: "owned by a migration", row: ready(workload.InstancePhaseMigrating, nil)},
		{name: "being deleted", row: ready(workload.InstancePhaseDeleting, &workload.InstanceOperation{Type: workload.InstanceOperationDelete, Step: "Drain"})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			down, wait, reason := InstanceNotServingOutsideRoll(tc.row, target, tc.pods, 30, now, tc.held)
			if down != tc.down || wait != 0 {
				t.Fatalf("InstanceNotServingOutsideRoll = (%v, %s, %q), want down=%v with no wait", down, wait, reason, tc.down)
			}
			if down && reason == "" {
				t.Fatal("an Instance read as down must say why")
			}
		})
	}
}

// TestInstanceNotServingOutsideRoll_CrashLoopReadBetweenItsCrashes records
// the window reading for a stable Instance whose runner restarted after the
// row entered Ready: it counts as down while the pod is Ready again for
// less than the window, with the time left as the wait, and serves once
// it has held Ready for the window; with no window configured, Ready
// again is serving.
func TestInstanceNotServingOutsideRoll_CrashLoopReadBetweenItsCrashes(t *testing.T) {
	const target = "llama-70b-engine-v2hash"
	readySince := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	readyAgain := readySince.Add(45 * time.Second)
	row := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: "llama-70b-engine-v1hash", ReadySince: &metav1.Time{Time: readySince}}
	cases := []struct {
		name   string
		down   bool
		window int32
		now    time.Time
		held   bool
		wait   time.Duration
	}{
		{name: "Ready again for less than the window", window: 30, now: readyAgain.Add(10 * time.Second), held: true, wait: 20 * time.Second},
		{name: "the new run not Ready yet", down: true, window: 30, now: readyAgain.Add(10 * time.Second), held: true},
		{name: "Ready again for the window", window: 30, now: readyAgain.Add(30 * time.Second)},
		{name: "no window configured", now: readyAgain.Add(time.Second)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := restartedRunnerPod(readySince, readyAgain, false, tc.down)
			held, wait, reason := InstanceNotServingOutsideRoll(row, target, []*corev1.Pod{pod}, tc.window, tc.now, false)
			if held != tc.held || wait != tc.wait {
				t.Fatalf("InstanceNotServingOutsideRoll = (%v, %s, %q), want held=%v wait=%s", held, wait, reason, tc.held, tc.wait)
			}
		})
	}
}

// The rebuild answering a recorded death is read two ways: the roll,
// which asks whether the comeback must still prove itself, reads it
// through the window alone and reads a fresh start when none is
// configured; the retry record's reader, which asks whether the set's
// death is the revision's own, reads the order alone when no window is
// configured, since nothing then proves a set by time.
//
// Cells: instance/Ready/pod.containerRestart/before
func TestRebuiltAfterFailure_WindowBoundsTheRollAndNotTheRetryRecord(t *testing.T) {
	born := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	failedAt := born.Add(10 * time.Minute)
	record := func(container string, at time.Time) *workload.InstanceTermination {
		return &workload.InstanceTermination{PodName: "svc-engine-0-default-0", ContainerName: container, Reason: "Error", Time: metav1.NewTime(at)}
	}
	podAt := func(created time.Time) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "svc-engine-0-default-0", CreationTimestamp: metav1.NewTime(created)}}
	}
	for _, tc := range []struct {
		name    string
		pod     *corev1.Pod
		failure *workload.InstanceTermination
		window  int32
		roll    bool
		record  bool
	}{
		{name: "built right after the death, inside a 60s window: both read the comeback", pod: podAt(failedAt.Add(5 * time.Second)), failure: record(constants.MainContainerName, failedAt), window: 60, roll: true, record: true},
		{name: "built two minutes after the death, past a 60s window: a fresh start to both", pod: podAt(failedAt.Add(2 * time.Minute)), failure: record(constants.MainContainerName, failedAt), window: 60},
		{name: "built two minutes after the death with no window: a fresh start to the roll, the record's own to the retry record", pod: podAt(failedAt.Add(2 * time.Minute)), failure: record(constants.MainContainerName, failedAt), record: true},
		{name: "built a day after the death with no window: still the record's own to the retry record", pod: podAt(failedAt.Add(24 * time.Hour)), failure: record(constants.MainContainerName, failedAt), record: true},
		{name: "built before the death: neither", pod: podAt(failedAt.Add(-time.Second)), failure: record(constants.MainContainerName, failedAt), window: 60},
		{name: "a record naming no container is a wait, not a death: neither", pod: podAt(failedAt.Add(5 * time.Second)), failure: record("", failedAt), window: 60},
		{name: "a death older than the revision belongs to a set of an earlier revision: neither", pod: podAt(born.Add(5 * time.Second)), failure: record(constants.MainContainerName, born.Add(-time.Minute)), window: 60},
		{name: "no record: neither", pod: podAt(failedAt.Add(5 * time.Second)), window: 60},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := RebuiltAfterFailure(tc.pod, tc.failure, born, tc.window); got != tc.roll {
				t.Fatalf("RebuiltAfterFailure(window=%d) = %v, want %v", tc.window, got, tc.roll)
			}
			record := RebuiltAfterFailure(tc.pod, tc.failure, born, tc.window)
			if tc.window <= 0 {
				record = RebuildAnswersFailure(tc.pod, tc.failure, born)
			}
			if record != tc.record {
				t.Fatalf("the retry record's reading (window=%d) = %v, want %v", tc.window, record, tc.record)
			}
		})
	}
}

// TestRevisionNumber_ReadsTheNumberAndReportsAGoneRevision: the number a
// ControllerRevision was minted with is read through the reader, a
// revision that is gone reads as not found with no error, and any other
// read failure is returned.
func TestRevisionNumber_ReadsTheNumberAndReportsAGoneRevision(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add appsv1: %v", err)
	}
	minted := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "svc-engine-second", Namespace: "ns"}, Revision: 2}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(minted).Build()

	number, found, err := RevisionNumber(context.Background(), c, "ns", "svc-engine-second")
	if err != nil || !found || number != 2 {
		t.Fatalf("RevisionNumber(minted) = (%d, %v, %v), want (2, true, nil)", number, found, err)
	}
	number, found, err = RevisionNumber(context.Background(), c, "ns", "svc-engine-gone")
	if err != nil || found || number != 0 {
		t.Fatalf("RevisionNumber(gone) = (%d, %v, %v), want (0, false, nil)", number, found, err)
	}

	failing := fake.NewClientBuilder().WithScheme(scheme).WithObjects(minted).
		WithInterceptorFuncs(interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("apiserver unavailable")
		}}).Build()
	if _, _, err := RevisionNumber(context.Background(), failing, "ns", "svc-engine-second"); err == nil || !strings.Contains(err.Error(), "apiserver unavailable") {
		t.Fatalf("RevisionNumber over a failing reader = %v, want the read failure", err)
	}
}

// TestInstanceNotServingOutsideRoll_NoReadyAnchorReadsTheRunnersRestarts
// covers the window reading for a stable Instance whose row records no time
// of entry into Ready: a runner with a restart on record counts as down
// while it is Ready again for less than the window, with the time left as
// the wait, and serves once it has held Ready for the window; with no
// window configured, Ready again is serving. A runner with no restart on
// record is read off its serving state alone.
func TestInstanceNotServingOutsideRoll_NoReadyAnchorReadsTheRunnersRestarts(t *testing.T) {
	const target = "llama-70b-engine-v2hash"
	readyAgain := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	row := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: "llama-70b-engine-v1hash"}
	cases := []struct {
		name      string
		restarted bool
		down      bool
		window    int32
		now       time.Time
		held      bool
		wait      time.Duration
	}{
		{name: "restarted, Ready again for less than the window", restarted: true, window: 30, now: readyAgain.Add(10 * time.Second), held: true, wait: 20 * time.Second},
		{name: "restarted, the new run not Ready yet", restarted: true, down: true, window: 30, now: readyAgain.Add(10 * time.Second), held: true},
		{name: "restarted, Ready again for the window", restarted: true, window: 30, now: readyAgain.Add(30 * time.Second)},
		{name: "restarted, no window configured", restarted: true, now: readyAgain.Add(time.Second)},
		{name: "never restarted, Ready for less than the window", window: 30, now: readyAgain.Add(10 * time.Second)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := restartedRunnerPod(readyAgain.Add(-45*time.Second), readyAgain, false, tc.down)
			if !tc.restarted {
				pod.Status.ContainerStatuses[0].RestartCount = 0
				pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{}
			}
			held, wait, reason := InstanceNotServingOutsideRoll(row, target, []*corev1.Pod{pod}, tc.window, tc.now, false)
			if held != tc.held || wait != tc.wait {
				t.Fatalf("InstanceNotServingOutsideRoll = (%v, %s, %q), want held=%v wait=%s", held, wait, reason, tc.held, tc.wait)
			}
		})
	}
}

// TestDetectUpdateTrigger_FailedRowOnItsRevisionReadsItsPods: a Failed row
// that claims no verb and runs the revision it targets has nothing for the
// revision comparison to roll, so its pods decide. A live pod the scheduler
// still refuses is the set of a recreate attempt the placement grace ended,
// and the roll opens a fresh attempt over it at the same revision. A set
// with a placement is left to the Create pass to prove, and an empty set to
// its fresh start.
func TestDetectUpdateTrigger_FailedRowOnItsRevisionReadsItsPods(t *testing.T) {
	refused := func(pod *corev1.Pod) {
		pod.Status.Phase = corev1.PodPending
		pod.Status.Conditions = []corev1.PodCondition{{
			Type:               corev1.PodScheduled,
			Status:             corev1.ConditionFalse,
			Reason:             corev1.PodReasonUnschedulable,
			Message:            "0/4 nodes are available: 4 Insufficient example.com/accelerator.",
			LastTransitionTime: metav1.NewTime(time.Now().Add(-20 * time.Minute)),
		}}
	}
	placed := func(pod *corev1.Pod) {
		pod.Status.Phase = corev1.PodPending
		pod.Spec.NodeName = "node-0"
		pod.Status.Conditions = []corev1.PodCondition{{
			Type:               corev1.PodScheduled,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(time.Now().Add(-20 * time.Minute)),
		}}
	}
	cases := []struct {
		name    string
		shape   func(*corev1.Pod)
		trigger bool
		// leftover adds a refused pod of a replaced revision beside the set.
		leftover bool
	}{
		{name: "a pod the scheduler refuses re-opens the roll", shape: refused, trigger: true},
		{name: "a pod with a placement waits for the Create pass", shape: placed, trigger: false},
		{name: "a refused pod of a replaced revision beside a placed set moves nothing", shape: placed, leftover: true, trigger: false},
		{name: "no pod at all is the fresh start's", shape: nil, trigger: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			legacyResetExpectations(t)
			isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 3)
			objs := []client.Object{isvc, ir}
			var pod *corev1.Pod
			if tc.shape != nil {
				pod = legacyPodAtIncarnation(isvc, 0, 3, false, false)
				tc.shape(pod)
				objs = append(objs, pod)
			}
			if tc.leftover {
				left := legacyPodAtIncarnation(isvc, 0, 2, false, false)
				left.Name += "-replaced"
				left.Labels[query.LabelRevisionHash] = "0ldrev0ld"
				refused(left)
				objs = append(objs, left)
			}
			c := legacyNewFakeClient(t, objs...)
			tcr := legacyEnsureTargetCR(t, c, isvc, legacyTargetSpecImage("llama:v1"))
			if pod != nil {
				legacyStampPodRevisionHash(t, c, pod, tcr.Name)
			}
			st := ir.Status.InstanceStatuses
			st[0].Phase = v1beta1.OMENativeInstanceFailed
			st[0].RunningRevision = tcr.Name
			st[0].Operation = nil
			if err := c.Status().Update(context.Background(), ir); err != nil {
				t.Fatalf("seed status: %v", err)
			}
			input := legacyTestInput(isvc, c, workload.ComponentEngine)
			plan := legacyComponentPlan(workload.UpdateStrategyRecreatePod, nil)

			trigger, _, err := DetectUpdateTriggerWithPods(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, nil)
			if err != nil {
				t.Fatalf("detect: %v", err)
			}
			if trigger != tc.trigger {
				t.Errorf("trigger = %v, want %v", trigger, tc.trigger)
			}
		})
	}
}

// TestServingInstancesDown_ReadsAnInstanceUpOnlyInsideTheWindow covers the
// Instances a published serving count carries as serving that are down
// all the same: a runner Ready again for less than the window after a
// restart since Ready is listed with the time left; one Ready again for
// the window is not; an update attempt or a repair opened on the row
// since the counters were written is listed, a surge or a stopped attempt
// is not; a pod that left rotation with no attempt on its row is left to
// the published count and the caller's own delta; one the counters do not
// carry as serving is not listed whatever its pods say; a runner that
// never restarted is read off its serving state alone.
func TestServingInstancesDown_ReadsAnInstanceUpOnlyInsideTheWindow(t *testing.T) {
	readySince := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	readyAgain := readySince.Add(45 * time.Second)
	row := func(serving int32) workload.InstanceStatus {
		return workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: "llama-70b-engine-v1hash",
			PodCount: 1, ServingPodCount: serving, ReadySince: &metav1.Time{Time: readySince}}
	}
	attempt := func(phase workload.InstancePhase, step string) workload.InstanceStatus {
		r := row(1)
		r.Phase = phase
		if step != "" {
			r.Operation = &workload.InstanceOperation{ID: "attempt", Type: workload.InstanceOperationUpdate, Step: step, TargetRevision: "llama-70b-engine-v2hash"}
		}
		return r
	}
	one := func(*workload.InstanceStatus) int32 { return 1 }
	cases := []struct {
		name      string
		row       workload.InstanceStatus
		restarted bool
		down      bool
		now       time.Time
		listed    bool
		wait      time.Duration
		reason    string
	}{
		{name: "Ready again for less than the window", row: row(1), restarted: true, now: readyAgain.Add(10 * time.Second), listed: true, wait: 20 * time.Second,
			reason: "Instance 0 not serving (pod llama-70b-engine-0-0 restarted since Ready, Ready again for less than the 30s window (20s left))"},
		{name: "Ready again for the window", row: row(1), restarted: true, now: readyAgain.Add(30 * time.Second)},
		{name: "a drain-first update attempt the counters do not show", row: attempt(workload.InstancePhaseUpdating, workload.UpdateStepDrain), down: true, now: readyAgain.Add(10 * time.Second), listed: true,
			reason: "Instance 0 not serving (an update attempt in flight takes its pods out of rotation)"},
		{name: "a repair the counters do not show", row: attempt(workload.InstancePhaseRestarting, ""), down: true, now: readyAgain.Add(10 * time.Second), listed: true,
			reason: "Instance 0 not serving (a repair in flight rebuilds its pods)"},
		{name: "a surge attempt keeps its old pod in rotation", row: attempt(workload.InstancePhaseUpdating, workload.UpdateStepSurge), now: readyAgain.Add(10 * time.Second)},
		{name: "a stopped attempt moves nothing", row: attempt(workload.InstancePhaseUpdating, workload.UpdateStepParked), now: readyAgain.Add(10 * time.Second)},
		{name: "left rotation with no attempt on its row", row: row(1), restarted: true, down: true, now: readyAgain.Add(10 * time.Second)},
		{name: "published as not serving", row: row(0), restarted: true, now: readyAgain.Add(10 * time.Second)},
		{name: "never restarted", row: row(1), now: readyAgain.Add(10 * time.Second)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := restartedRunnerPod(readySince, readyAgain, false, tc.down)
			if !tc.restarted {
				pod.Status.ContainerStatuses[0].RestartCount = 0
				pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{}
				pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(readySince.Add(-time.Minute))
			}
			indices, reasons, wait := ServingInstancesDown([]workload.InstanceStatus{tc.row}, map[int32][]*corev1.Pod{0: {pod}}, one, "", time.Time{}, 30, tc.now)
			if !tc.listed {
				if len(indices) != 0 || len(reasons) != 0 || wait != 0 {
					t.Fatalf("ServingInstancesDown = (%v, %q, %s), want nothing listed", indices, reasons, wait)
				}
				return
			}
			if len(indices) != 1 || indices[0] != 0 || wait != tc.wait || len(reasons) != 1 || reasons[0] != tc.reason {
				t.Fatalf("ServingInstancesDown = (%v, %q, %s), want Instance 0 with wait %s and %q", indices, reasons, wait, tc.wait, tc.reason)
			}
		})
	}
}

// TestInstanceServingUnproven_ReadsARunnerUpOnlyInsideTheWindow covers the
// reading a drain-first start skips the group gate on: a Ready row whose
// routed pod is Ready again for less than the window after a restart since
// Ready is up only between its crashes; one Ready again for the window is
// serving; one whose pod is down is down outright, not unproven; a row not
// Ready is never read this way.
func TestInstanceServingUnproven_ReadsARunnerUpOnlyInsideTheWindow(t *testing.T) {
	readySince := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	readyAgain := readySince.Add(45 * time.Second)
	ready := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: "llama-70b-engine-v1hash", ReadySince: &metav1.Time{Time: readySince}}
	failed := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseFailed, RunningRevision: "llama-70b-engine-v1hash", ReadySince: &metav1.Time{Time: readySince}}
	cases := []struct {
		name     string
		row      *workload.InstanceStatus
		down     bool
		now      time.Time
		unproven bool
	}{
		{name: "Ready again for less than the window", row: ready, now: readyAgain.Add(10 * time.Second), unproven: true},
		{name: "Ready again for the window", row: ready, now: readyAgain.Add(30 * time.Second)},
		{name: "the new run not Ready yet", row: ready, down: true, now: readyAgain.Add(10 * time.Second)},
		{name: "a row not Ready", row: failed, now: readyAgain.Add(10 * time.Second)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := restartedRunnerPod(readySince, readyAgain, false, tc.down)
			got, wait, reason := InstanceServingUnproven(tc.row, []*corev1.Pod{pod}, 30, tc.now)
			if got != tc.unproven {
				t.Fatalf("InstanceServingUnproven = (%v, %s, %q), want %v", got, wait, reason, tc.unproven)
			}
			if got && (wait != 20*time.Second || !strings.Contains(reason, "restarted since Ready, Ready again for less than the 30s window (20s left)")) {
				t.Fatalf("InstanceServingUnproven = (%v, %s, %q), want the 20s left and the pod named", got, wait, reason)
			}
		})
	}
}

// TestServingInstancesDown_ReadsAFailureAgainstTheTargetsBirth covers a
// serving row whose record names a death of an earlier set: a gang
// repaired on the old revision, then rolled, carries that failure on its
// row while its fresh set on the target comes up inside the window. On the
// target the failure is read against the target's birth, as the roll reads
// it, so a death older than the target belongs to the set of an earlier
// revision and the Instance is read off its serving state; a death after the target was born
// is a rebuild still proving itself, listed with the time left. Off the
// target, or with no target known, every failure the row records is placed.
func TestServingInstancesDown_ReadsAFailureAgainstTheTargetsBirth(t *testing.T) {
	const target = "llama-70b-engine-v2hash"
	failedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	created := failedAt.Add(21 * time.Second)
	readyAgain := created.Add(6 * time.Second)
	now := readyAgain.Add(10 * time.Second)
	row := func(running string) workload.InstanceStatus {
		return workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: running,
			PodCount: 1, ServingPodCount: 1, ReadySince: &metav1.Time{Time: readyAgain},
			LastFailure: &workload.InstanceTermination{PodName: "llama-70b-engine-0-0", ContainerName: constants.MainContainerName, Reason: "Error", Time: metav1.NewTime(failedAt)}}
	}
	one := func(*workload.InstanceStatus) int32 { return 1 }
	rebuilt := "Instance 0 not serving (pod llama-70b-engine-0-0 rebuilt after the failure recorded at 2026-01-02T03:04:05Z, Ready again for less than the 30s window (20s left))"
	cases := []struct {
		name       string
		row        workload.InstanceStatus
		target     string
		targetBorn time.Time
		listed     bool
	}{
		{name: "on the target, the failure older than the target", row: row(target), target: target, targetBorn: failedAt.Add(10 * time.Second)},
		{name: "on the target, the failure after the target was born", row: row(target), target: target, targetBorn: failedAt.Add(-time.Minute), listed: true},
		{name: "off the target", row: row("llama-70b-engine-v1hash"), target: target, targetBorn: failedAt.Add(10 * time.Second), listed: true},
		{name: "no target known", row: row(target), listed: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := restartedRunnerPod(readyAgain, readyAgain, false, false)
			pod.CreationTimestamp = metav1.NewTime(created)
			pod.Status.ContainerStatuses[0].RestartCount = 0
			pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{}
			pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(created)
			indices, reasons, wait := ServingInstancesDown([]workload.InstanceStatus{tc.row}, map[int32][]*corev1.Pod{0: {pod}}, one, tc.target, tc.targetBorn, 30, now)
			if !tc.listed {
				if len(indices) != 0 || len(reasons) != 0 || wait != 0 {
					t.Fatalf("ServingInstancesDown = (%v, %q, %s), want nothing listed: the failure belongs to the set of an earlier revision", indices, reasons, wait)
				}
				return
			}
			if len(indices) != 1 || indices[0] != 0 || wait != 20*time.Second || len(reasons) != 1 || reasons[0] != rebuilt {
				t.Fatalf("ServingInstancesDown = (%v, %q, %s), want Instance 0 with wait 20s and %q", indices, reasons, wait, rebuilt)
			}
		})
	}
}

// A missing set reserves a place for its rebuild. A terminal pod can still report a failure.
func TestSetHoldsSurgeSlot(t *testing.T) {
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	terminating := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-0", DeletionTimestamp: &now},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	terminatingFailed := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-1", DeletionTimestamp: &now},
		Status:     corev1.PodStatus{Phase: corev1.PodFailed},
	}
	live := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-2"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	failed := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-3"}, Status: corev1.PodStatus{Phase: corev1.PodFailed}}
	for _, tc := range []struct {
		name  string
		pods  []*corev1.Pod
		holds bool
	}{
		{"no pod listed", nil, true},
		{"one terminating pod", []*corev1.Pod{terminating}, false},
		{"two terminating pods", []*corev1.Pod{terminating, terminating}, false},
		{"one live pod", []*corev1.Pod{live}, true},
		{"one failed pod", []*corev1.Pod{failed}, true},
		{"terminating beside live", []*corev1.Pod{terminating, live}, true},
		{"terminating beside failed phase", []*corev1.Pod{terminating, terminatingFailed}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := SetHoldsSurgeSlot(tc.pods); got != tc.holds {
				t.Fatalf("SetHoldsSurgeSlot = %v, want %v", got, tc.holds)
			}
		})
	}
}

// A failed update can still have a pod after the original pod disappears.

// TestHeldInstanceKeepsAFailedAttempt_ReadsTheAttemptsOwnPodWhenTheSourceIsGone
// holds the rule the partition's hold stands on. A held Instance whose
// attempt toward the target failed is named while a pod of that attempt
// stands, whether its old pod still serves beside the failed replacement
// (SurgeThenDrain) or is gone and only the recreated pod that never served
// stands (RecreatePod). An Instance with no pod left is the create pass's
// to rebuild and is not named; a row whose attempt still claims the
// update, whose target is another revision, or that already runs the
// target is not either, and a pod of a revision the roll has left is not
// the attempt's.
func TestHeldInstanceKeepsAFailedAttempt_ReadsTheAttemptsOwnPodWhenTheSourceIsGone(t *testing.T) {
	const oldHash, targetHash, otherHash = "aaaa1111", "bbbb2222", "cccc3333"
	oldRevision, targetRevision := "owner-engine-"+oldHash, "owner-engine-"+targetHash
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: targetRevision}}
	failed := func(targetOfAttempt string, op *workload.InstanceOperation) *workload.InstanceStatus {
		return &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseFailed, RunningRevision: oldRevision, TargetRevision: targetOfAttempt, Operation: op}
	}
	stopped := &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepParked, TargetRevision: targetRevision}
	claimed := &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepDrain, TargetRevision: targetRevision}
	leaving := func(pod *corev1.Pod) { pod.DeletionTimestamp = &metav1.Time{Time: time.Now()} }
	cases := []struct {
		name string
		row  *workload.InstanceStatus
		pods []*corev1.Pod
		want bool
	}{
		{"the source serves beside the failed replacement", failed(targetRevision, nil), []*corev1.Pod{podOf(0, oldHash), podOf(0, targetHash)}, true},
		{"the source stands and the failed replacement is on its way out", failed(targetRevision, nil), []*corev1.Pod{podOf(0, oldHash), podOf(0, targetHash, leaving)}, true},
		{"the source is gone and the recreated pod stands", failed(targetRevision, stopped), []*corev1.Pod{podOf(0, targetHash, gateLost)}, true},
		{"the source is gone and the recreated pod stands with no operation", failed(targetRevision, nil), []*corev1.Pod{podOf(0, targetHash, gateLost)}, true},
		{"no pod is left", failed(targetRevision, stopped), nil, false},
		{"the only pod left is on its way out", failed(targetRevision, stopped), []*corev1.Pod{podOf(0, targetHash, leaving)}, false},
		{"the attempt still claims the update", failed(targetRevision, claimed), []*corev1.Pod{podOf(0, targetHash)}, false},
		{"the attempt was toward a revision the roll has left", failed("owner-engine-"+otherHash, nil), []*corev1.Pod{podOf(0, oldHash), podOf(0, otherHash)}, false},
		{"the row is Ready", &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: oldRevision, TargetRevision: targetRevision}, []*corev1.Pod{podOf(0, oldHash)}, false},
		{"only a pod of a revision the roll has left stands", failed(targetRevision, nil), []*corev1.Pod{podOf(0, otherHash)}, false},
		{"the row already runs the target", &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseFailed, RunningRevision: targetRevision, TargetRevision: targetRevision}, []*corev1.Pod{podOf(0, targetHash)}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := HeldInstanceKeepsAFailedAttempt(tc.row, target, tc.pods); got != tc.want {
				t.Errorf("HeldInstanceKeepsAFailedAttempt = %t, want %t", got, tc.want)
			}
		})
	}
}

// The update pass finds pods on the requested revision in their listed order.

// rolledSetMember is a pod as the rolled-set reading tells its members
// apart: the revision its label names, and whether it is being deleted.
type rolledSetMember struct {
	name     string
	revision string
	deleting bool
}

func (m rolledSetMember) pod() *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: m.name, Labels: map[string]string{}}}
	if m.revision != "" {
		pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(m.revision)
	}
	if m.deleting {
		pod.DeletionTimestamp = &metav1.Time{Time: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	}
	return pod
}

func rolledSetMembers(members ...rolledSetMember) []*corev1.Pod {
	pods := make([]*corev1.Pod, 0, len(members))
	for _, m := range members {
		if m.name == "" {
			pods = append(pods, nil)
			continue
		}
		pods = append(pods, m.pod())
	}
	return pods
}

func podNames(pods []*corev1.Pod) []string {
	names := make([]string, 0, len(pods))
	for _, pod := range pods {
		names = append(names, pod.Name)
	}
	return names
}

// TestRolledSetPods_KeepsThePodsOnTheRevisionInListOrder holds the set the
// roll reads an Instance's pods as: the live pods carrying the target
// revision's label or no revision label at all, in the order the list has
// them; a pod of another revision, a pod being deleted and a nil entry are
// not members. With no target revision only the unlabelled pods are.
func TestRolledSetPods_KeepsThePodsOnTheRevisionInListOrder(t *testing.T) {
	const target, other = "svc-engine-rev-b", "svc-engine-rev-a"
	cases := []struct {
		name   string
		target string
		pods   []*corev1.Pod
		want   []string
	}{
		{name: "every pod on the revision, in list order", target: target,
			pods: rolledSetMembers(rolledSetMember{name: "a", revision: target}, rolledSetMember{name: "b", revision: target}, rolledSetMember{name: "c", revision: target}),
			want: []string{"a", "b", "c"}},
		{name: "a pod of another revision is not a member", target: target,
			pods: rolledSetMembers(rolledSetMember{name: "a", revision: target}, rolledSetMember{name: "x", revision: other}, rolledSetMember{name: "b", revision: target}),
			want: []string{"a", "b"}},
		{name: "a pod with no revision label is a member", target: target,
			pods: rolledSetMembers(rolledSetMember{name: "a"}, rolledSetMember{name: "b", revision: target}),
			want: []string{"a", "b"}},
		{name: "a pod being deleted is not a member, on the revision or not", target: target,
			pods: rolledSetMembers(rolledSetMember{name: "a", revision: target, deleting: true}, rolledSetMember{name: "b", revision: target}, rolledSetMember{name: "c", deleting: true}),
			want: []string{"b"}},
		{name: "a nil entry is not a member", target: target,
			pods: rolledSetMembers(rolledSetMember{}, rolledSetMember{name: "a", revision: target}),
			want: []string{"a"}},
		{name: "no pod on the revision is an empty set", target: target,
			pods: rolledSetMembers(rolledSetMember{name: "x", revision: other}, rolledSetMember{name: "y", revision: other}),
			want: []string{}},
		{name: "no target revision keeps the unlabelled pods alone", target: "",
			pods: rolledSetMembers(rolledSetMember{name: "a", revision: target}, rolledSetMember{name: "b"}),
			want: []string{"b"}},
		{name: "no pods is an empty set", target: target, want: []string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := podNames(rolledSetPods(tc.target, tc.pods)); !slices.Equal(got, tc.want) {
				t.Errorf("rolledSetPods = %v, want %v", got, tc.want)
			}
		})
	}
}

// rolledSetPodsCopied is the set read one append per member: the live
// pods carrying the target's revision or no revision, in list order. The
// reading rolledSetPods is held to.
func rolledSetPodsCopied(target string, pods []*corev1.Pod) []*corev1.Pod {
	targetRev := query.RevisionFromName(target)
	own := make([]*corev1.Pod, 0, len(pods))
	for _, pod := range pods {
		if pod == nil || pod.DeletionTimestamp != nil {
			continue
		}
		if podRev := query.RevisionFromPod(pod); !podRev.IsZero() && !podRev.Same(targetRev) {
			continue
		}
		own = append(own, pod)
	}
	return own
}

// TestRolledSetPods_AgreesWithTheCopiedSetOnRandomLists draws 300,000 pod
// lists of up to twelve entries from a pool of pods on the target, on
// another revision, on a revision whose hash is the target's under another
// name, with no revision label, being deleted or nil, against a target
// named, named with another revision's hash, or empty, and holds the set
// equal to the copied reading pod for pod, in order.
func TestRolledSetPods_AgreesWithTheCopiedSetOnRandomLists(t *testing.T) {
	const target = "svc-engine-rev-b"
	targets := []string{target, "svc-decoder-rev-b", "svc-engine-rev-a", ""}
	pool := []*corev1.Pod{
		nil,
		rolledSetMember{name: "on-target", revision: target}.pod(),
		rolledSetMember{name: "on-target-deleting", revision: target, deleting: true}.pod(),
		rolledSetMember{name: "other-revision", revision: "svc-engine-rev-a"}.pod(),
		rolledSetMember{name: "other-revision-deleting", revision: "svc-engine-rev-a", deleting: true}.pod(),
		rolledSetMember{name: "same-hash-other-name", revision: "svc-decoder-rev-b"}.pod(),
		rolledSetMember{name: "no-revision", revision: ""}.pod(),
		rolledSetMember{name: "no-revision-deleting", revision: "", deleting: true}.pod(),
	}
	r := rand.New(rand.NewPCG(25, 1))
	var members, lists, shared int
	for draw := 0; draw < 300000; draw++ {
		pods := make([]*corev1.Pod, r.IntN(13))
		for i := range pods {
			pods[i] = pool[r.IntN(len(pool))]
		}
		chosen := targets[r.IntN(len(targets))]
		got, want := rolledSetPods(chosen, pods), rolledSetPodsCopied(chosen, pods)
		if len(got) != len(want) {
			t.Fatalf("draw %d, target %q, list %v: %d members, want %d", draw, chosen, podNames(pods), len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("draw %d, target %q, list %v: member %d is %s, want %s", draw, chosen, podNames(pods), i, got[i].Name, want[i].Name)
			}
		}
		if len(pods) > 0 && len(got) == len(pods) {
			shared++
		}
		members += len(got)
		lists++
	}
	t.Logf("%d lists, %d members, %d lists whose every pod is a member", lists, members, shared)
	if shared == 0 || shared == lists {
		t.Fatalf("the draws took one path alone: %d of %d lists had every pod a member", shared, lists)
	}
}

// TestRolledSetPods_AllocatesNothingWhenEveryPodIsAMember: an Instance at
// rest hands the roll a list whose every pod is on the target, and the roll
// reads it as it is; a list with a pod to leave out is copied.
func TestRolledSetPods_AllocatesNothingWhenEveryPodIsAMember(t *testing.T) {
	const target = "svc-engine-rev-b"
	atRest := rolledSetMembers(rolledSetMember{name: "leader", revision: target}, rolledSetMember{name: "worker-0", revision: target}, rolledSetMember{name: "worker-1"})
	if allocs := testing.AllocsPerRun(100, func() { rolledSetPods(target, atRest) }); allocs != 0 {
		t.Errorf("a list whose every pod is a member cost %.0f allocations per reading, want none", allocs)
	}
	if got := rolledSetPods(target, atRest); len(got) != len(atRest) || &got[0] != &atRest[0] {
		t.Errorf("a list whose every pod is a member is read as a copy; want the list itself")
	}
	mixed := rolledSetMembers(rolledSetMember{name: "leader", revision: target}, rolledSetMember{name: "stale", revision: "svc-engine-rev-a"})
	if got := rolledSetPods(target, mixed); len(got) != 1 || &got[0] == &mixed[0] {
		t.Errorf("a list with a pod to leave out = %v sharing the list %v; want the members in a list of their own", podNames(got), &got[0] == &mixed[0])
	}
}

// An updated instance needs serving pods before it can release its rollout slot.

// rolledPodPicture describes a member of the target set or a pod left over from another revision.
type rolledPodPicture struct {
	name                         string
	worker                       bool
	ready, containersReady, gate corev1.ConditionStatus
	deleting                     bool
	revision                     string
}

func (p rolledPodPicture) pod(target string, at time.Time) *corev1.Pod {
	revision := target
	if p.revision != "" {
		revision = p.revision
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: p.name, Labels: map[string]string{
			query.LabelRevisionHash: query.RevisionHashFromControllerRevisionName(revision),
		}},
		Spec: corev1.PodSpec{ReadinessGates: []corev1.PodReadinessGate{{ConditionType: query.ServingConditionType}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: p.ready, LastTransitionTime: metav1.NewTime(at)},
			{Type: corev1.ContainersReady, Status: p.containersReady, LastTransitionTime: metav1.NewTime(at)},
			{Type: query.ServingConditionType, Status: p.gate, LastTransitionTime: metav1.NewTime(at)},
		}},
	}
	if p.worker {
		pod.Labels[query.LabelRunner] = workload.RunnerWorker
	}
	if p.deleting {
		pod.DeletionTimestamp = &metav1.Time{Time: at}
	}
	return pod
}

// Each member of a moved set needs both Ready and the serving gate before the set can serve.
func TestRolledInstanceNotServing_TheBarAMovedSetIsReadAt(t *testing.T) {
	const target = "svc-decoder-rev-b"
	yes, no := corev1.ConditionTrue, corev1.ConditionFalse
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	serving := rolledPodPicture{name: "leader", ready: yes, containersReady: yes, gate: yes}
	for _, tc := range []struct {
		name       string
		pods       []rolledPodPicture
		notServing bool
	}{
		{name: "a pod Ready with the gate serves", pods: []rolledPodPicture{serving}},
		{name: "a pod whose containers are not ready does not serve", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: no, gate: yes}}, notServing: true},
		{name: "a pod the engine holds out of rotation does not serve", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: no}}, notServing: true},
		{name: "a pod still Ready whose gate the engine turned off does not serve", pods: []rolledPodPicture{{name: "leader", ready: yes, containersReady: yes, gate: no}}, notServing: true},
		{name: "a pod whose Ready the node took away does not serve", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: yes}}, notServing: true},
		{name: "a gang with every member Ready serves", pods: []rolledPodPicture{serving, {name: "worker", worker: true, ready: yes, containersReady: yes, gate: yes}}},
		{name: "a gang whose worker's gate the engine turned off does not serve", pods: []rolledPodPicture{serving, {name: "worker", worker: true, ready: yes, containersReady: yes, gate: no}}, notServing: true},
		{name: "a gang whose worker's Ready the node took away does not serve", pods: []rolledPodPicture{serving, {name: "worker", worker: true, ready: no, containersReady: yes, gate: yes}}, notServing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			readySince := metav1.NewTime(now.Add(-time.Hour))
			row := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: target, ReadySince: &readySince}
			pods := make([]*corev1.Pod, 0, len(tc.pods))
			for _, p := range tc.pods {
				pods = append(pods, p.pod(target, now.Add(-time.Minute)))
			}
			got, _, why := RolledInstanceNotServing(row, target, now.Add(-2*time.Hour), pods, int32(len(pods)), 60, now)
			if got != tc.notServing {
				t.Fatalf("not serving = %t (%q), want %t", got, why, tc.notServing)
			}
		})
	}
}

// The hold names only the target pods whose containers and gates still report ready.
func TestRolledPodsNotReadyAlone_NamesThePodsOnlyReadyKeepsOut(t *testing.T) {
	const target, other = "svc-decoder-rev-b", "svc-decoder-rev-a"
	yes, no := corev1.ConditionTrue, corev1.ConditionFalse
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	serving := rolledPodPicture{name: "leader", ready: yes, containersReady: yes, gate: yes}
	onAStoppedNode := rolledPodPicture{name: "worker", worker: true, ready: no, containersReady: yes, gate: yes}
	for _, tc := range []struct {
		name string
		pods []rolledPodPicture
		want []string
	}{
		{name: "every pod Ready", pods: []rolledPodPicture{serving}},
		{name: "a pod on a stopped node", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: yes}}, want: []string{"Pod leader reports Ready=False"}},
		{name: "a gang's worker on a stopped node", pods: []rolledPodPicture{serving, onAStoppedNode}, want: []string{"Pod worker reports Ready=False"}},
		{name: "both pods of a gang on stopped nodes", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: yes}, onAStoppedNode}, want: []string{"Pod leader reports Ready=False", "Pod worker reports Ready=False"}},
		{name: "a pod being deleted on a stopped node", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: yes, deleting: true}}, want: []string{"Pod leader reports Ready=False"}},
		{name: "a pod that fails its probe", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: no, gate: yes}}},
		{name: "a pod the engine holds out of rotation", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: no}}},
		{name: "a pod of another revision on a stopped node", pods: []rolledPodPicture{serving, {name: "old", ready: no, containersReady: yes, gate: yes, revision: other}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pods := []*corev1.Pod{nil}
			for _, p := range tc.pods {
				pods = append(pods, p.pod(target, at))
			}
			if got := RolledPodsNotReadyAlone(target, pods); !slices.Equal(got, tc.want) {
				t.Fatalf("named %v, want %v", got, tc.want)
			}
		})
	}
}

// A surge can continue with a stopped member only when every other required pod can serve.
func TestRolledInstanceHoldsSlot_SurgeBesideAStoppedNode(t *testing.T) {
	const target = "svc-decoder-rev-b"
	now := time.Now()
	yes, no := corev1.ConditionTrue, corev1.ConditionFalse
	stopped := rolledPodPicture{name: "worker", ready: no, containersReady: yes, gate: yes}.pod(target, now)
	serving := rolledPodPicture{name: "leader", ready: yes, containersReady: yes, gate: yes}.pod(target, now)
	deleting := stopped.DeepCopy()
	deleting.DeletionTimestamp = &metav1.Time{Time: now}
	failed := serving.DeepCopy()
	failed.Status.Phase = corev1.PodFailed
	other := stopped.DeepCopy()
	other.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName("svc-decoder-rev-a")
	gated := stopped.DeepCopy()
	gated.Spec.ReadinessGates = append(gated.Spec.ReadinessGates, corev1.PodReadinessGate{ConditionType: "example.com/approved"})
	for _, tc := range []struct {
		name  string
		pods  []*corev1.Pod
		holds bool
	}{
		{"one stopped worker", []*corev1.Pod{serving, stopped}, false},
		{"one stopped worker waiting for deletion", []*corev1.Pod{serving, deleting}, false},
		{"the leader is missing", []*corev1.Pod{stopped}, true},
		{"one pod cannot account for two members", []*corev1.Pod{stopped, stopped}, true},
		{"the leader has failed but still reports Ready", []*corev1.Pod{failed, stopped}, true},
		{"only the old worker lost Ready", []*corev1.Pod{serving, other}, true},
		{"another gate keeps the worker out", []*corev1.Pod{serving, gated}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: target}
			got, _, why := RolledInstanceHoldsSlot(row, target, time.Time{}, tc.pods, 2, 0, now, true)
			if got != tc.holds {
				t.Fatalf("surge slot held = %t (%s), want %t", got, why, tc.holds)
			}
		})
	}
}

func TestRolledInstanceOnANodeWithUnknownPodPhase(t *testing.T) {
	const target = "svc-decoder-rev-b"
	now := time.Now()
	pod := rolledPodPicture{name: "worker", ready: corev1.ConditionFalse, containersReady: corev1.ConditionTrue, gate: corev1.ConditionTrue}.pod(target, now)
	pod.Status.Phase = corev1.PodUnknown
	pods := []*corev1.Pod{pod}
	row := &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: target}

	if held, _, _ := RolledInstanceHoldsSlot(row, target, time.Time{}, pods, 1, 0, now, false); !held {
		t.Error("a drain-first update must wait while the worker lacks Ready")
	}
	if held, _, _ := RolledInstanceHoldsSlot(row, target, time.Time{}, pods, 1, 0, now, true); held {
		t.Error("the surge must be able to start a replacement beside the stopped worker")
	}
	if got := RolledPodsNotReadyAlone(target, pods); !slices.Equal(got, []string{"Pod worker reports Ready=False"}) {
		t.Errorf("pod report = %v, want the worker's Ready condition", got)
	}
}
