package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// inPlaceRollWithoutPods seeds an Instance whose in-place roll is in
// flight — Phase=Updating, Op{Update, InPlace} at targetRev with its own
// id and deadline — and whose only pod has been lost.
func inPlaceRollWithoutPods(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica, *v1beta1.InstanceOperation) {
	t.Helper()
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	op := &v1beta1.InstanceOperation{
		ID:             "update-0-1",
		Type:           v1beta1.InstanceOperationUpdate,
		Step:           workload.UpdateStepInPlace,
		StartedAt:      metav1.NewTime(time.Now().Add(-time.Minute)),
		LastProgressAt: metav1.NewTime(time.Now().Add(-time.Minute)),
		Deadline:       metav1.NewTime(time.Now().Add(29 * time.Minute)),
	}
	ir.Status.InstanceStatuses[0] = v1beta1.OMENativeInstanceStatus{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceUpdating,
		Operation:   op.DeepCopy(),
	}
	isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyInPlaceIfPossible},
	}
	return isvc, ir, op
}

// TestUpdateWithPods_InPlaceRollLosingItsOnlyPodReResolvesToRecreate:
// an in-place step has no repair for an empty pod set — the update pass
// owns the index so no create reaches it, and the restart trigger
// declines below Ready — so the roll would poll nothing until its
// deadline disposed it. Losing the pod re-resolves the roll to recreate
// in the same pass: the step becomes Drain, the replacement is rendered
// at the target revision, and the attempt keeps its identity and its
// deadline, so this is a continuation rather than a new attempt.
//
// Cells: instance/Update/InPlace/pod.deleted[source]/before
func TestUpdateWithPods_InPlaceRollLosingItsOnlyPodReResolvesToRecreate(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir, op := inPlaceRollWithoutPods(t)
	target := legacyTargetSpecImage("llama:v2")
	c := legacyNewFakeClient(t, isvc, ir)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	var blocked []workload.RetryBlockDisposition
	input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		blocked = append(blocked, mutate(&workload.RetryBlock{TargetRevision: rev}))
		return nil
	}
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	deps := workload.Deps{Client: c, Recorder: record.NewFakeRecorder(16)}

	done, err := UpdateWithPods(context.Background(), deps, input, plan, plan.Instances[0], tcr, target, nil)
	if err != nil {
		t.Fatalf("UpdateWithPods: %v", err)
	}
	if done {
		t.Fatalf("the roll must stay in flight while the replacement comes up")
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceUpdating {
		t.Fatalf("Phase: got %q want Updating (no Failed on a re-resolution)", s.Phase)
	}
	if s.Operation == nil || s.Operation.Step != workload.UpdateStepDrain {
		t.Fatalf("Operation: got %+v want Step=%s", s.Operation, workload.UpdateStepDrain)
	}
	if s.Operation.ID != op.ID {
		t.Errorf("Operation.ID: got %q want %q (same attempt)", s.Operation.ID, op.ID)
	}
	if s.Operation.Deadline.Unix() != op.Deadline.Unix() {
		t.Errorf("Operation.Deadline: got %v want %v (same attempt)", s.Operation.Deadline, op.Deadline)
	}
	if s.Incarnation <= 1 {
		t.Errorf("Incarnation: got %d want a bump (the recreate's new materialization)", s.Incarnation)
	}
	// The pin follows the mechanism the attempt moved to: later passes read
	// it instead of the live plan, so leaving it on in-place would send the
	// next one back to the patch this pod loss just ruled out.
	if s.Operation.Strategy != string(v1beta1.UpdateStrategyRecreatePod) {
		t.Errorf("Operation.Strategy: got %q want %q (the mechanism it re-resolved to)",
			s.Operation.Strategy, v1beta1.UpdateStrategyRecreatePod)
	}
	for _, d := range blocked {
		if d == workload.RetryBlockPersist {
			t.Errorf("a re-resolution must charge no RetryBlock")
		}
	}

	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("expected the replacement to be rendered, got %d pods", len(pods.Items))
	}
	replacement := pods.Items[0]
	if got := replacement.Labels[query.LabelRevisionHash]; got != query.RevisionHashFromControllerRevisionName(tcr.Name) {
		t.Errorf("replacement revision hash: got %q want the target's", got)
	}
	if got := replacement.Labels[query.LabelInstanceIncarnation]; got != "2" {
		t.Errorf("replacement incarnation label: got %q want 2", got)
	}
}

// TestUpdateWithPods_InPlaceRollKeepsPatchingWhileItsPodLives pins the
// negative: the re-resolution is keyed on the pod set being empty, so a
// roll whose pod is merely not ready yet stays in place.
//
// Cells: instance/Update/InPlace/pod.deleted[source]/before
func TestUpdateWithPods_InPlaceRollKeepsPatchingWhileItsPodLives(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir, _ := inPlaceRollWithoutPods(t)
	target := legacyTargetSpecImage("llama:v2")
	pod := legacyPodAtIncarnation(isvc, 0, 1, false /* not ready */, false /* not serving */)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v1"}}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	deps := workload.Deps{Client: c, Recorder: record.NewFakeRecorder(16)}

	if _, err := UpdateWithPods(context.Background(), deps, input, plan, plan.Instances[0], tcr, target,
		[]*corev1.Pod{pod}); err != nil {
		t.Fatalf("UpdateWithPods: %v", err)
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Operation == nil || s.Operation.Step != workload.UpdateStepInPlace {
		t.Fatalf("Operation: got %+v want Step=%s", s.Operation, workload.UpdateStepInPlace)
	}
	if s.Incarnation != 1 {
		t.Errorf("Incarnation: got %d want 1 (in-place keeps the materialization)", s.Incarnation)
	}
}

// TestUpdateWithPods_InPlaceRollWaitsForItsOwnExpectations: an empty pod
// set is evidence of loss only once this Instance's own creates and
// deletes have been observed. Before that it can be a read that predates
// them, and converting the roll on one would bump the Incarnation out
// from under a pod that does exist.
//
// Cells: instance/Update/InPlace/pod.deleted[source]/before
func TestUpdateWithPods_InPlaceRollWaitsForItsOwnExpectations(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir, op := inPlaceRollWithoutPods(t)
	target := legacyTargetSpecImage("llama:v2")
	c := legacyNewFakeClient(t, isvc, ir)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	deps := workload.Deps{Client: c, Recorder: record.NewFakeRecorder(16)}
	workload.DefaultExpectations.ExpectCreates(input.Key.Namespace, input.Key.OwnerName, workload.ComponentEngine, 0, 1)

	done, err := UpdateWithPods(context.Background(), deps, input, plan, plan.Instances[0], tcr, target, nil)
	if err != nil {
		t.Fatalf("UpdateWithPods: %v", err)
	}
	if done {
		t.Fatalf("the roll must stay in flight while its own writes are unobserved")
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Operation == nil || s.Operation.Step != workload.UpdateStepInPlace {
		t.Fatalf("Operation: got %+v want Step=%s (no conversion on an unsettled read)", s.Operation, workload.UpdateStepInPlace)
	}
	if s.Operation.ID != op.ID {
		t.Errorf("Operation.ID: got %q want %q (same attempt)", s.Operation.ID, op.ID)
	}
	if s.Incarnation != 1 {
		t.Errorf("Incarnation: got %d want 1 (nothing has been re-materialized)", s.Incarnation)
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Errorf("pods: got %d want none rendered", len(pods.Items))
	}
}

// TestUpdateWithPods_InPlaceRollReResolvedOnceStaysOneAttempt: the
// update mode is re-resolved every pass, so the pass after a
// re-resolution can pick in-place again over the replacement pod. That
// is a step move inside an attempt that never ended — it must not stamp
// a new operation id, hand the row a second full deadline window, or
// announce itself again.
//
// Cells: instance/Update/InPlace/pod.deleted[source]/before
func TestUpdateWithPods_InPlaceRollReResolvedOnceStaysOneAttempt(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir, op := inPlaceRollWithoutPods(t)
	target := legacyTargetSpecImage("llama:v2")
	c := legacyNewFakeClient(t, isvc, ir)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	recorder := record.NewFakeRecorder(16)
	deps := workload.Deps{Client: c, Recorder: recorder}

	if _, err := UpdateWithPods(context.Background(), deps, legacyTestInput(isvc, c, workload.ComponentEngine),
		plan, plan.Instances[0], tcr, target, nil); err != nil {
		t.Fatalf("UpdateWithPods (first pass): %v", err)
	}
	firstPassEvents := len(recorder.Events)

	// Second pass: the replacement the re-resolution rendered is now the
	// Instance's pod set, and the mode resolves back to in-place.
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("expected the replacement to be rendered, got %d pods", len(pods.Items))
	}
	legacyResetExpectations(t)
	next := legacyTestInput(isvc, c, workload.ComponentEngine)
	if _, err := UpdateWithPods(context.Background(), deps, next, plan, plan.Instances[0], tcr, target,
		[]*corev1.Pod{&pods.Items[0]}); err != nil {
		t.Fatalf("UpdateWithPods (second pass): %v", err)
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Operation == nil {
		t.Fatalf("Operation: got none want the attempt still in flight")
	}
	if s.Operation.ID != op.ID {
		t.Errorf("Operation.ID: got %q want %q (one attempt, two mechanisms)", s.Operation.ID, op.ID)
	}
	if s.Operation.Deadline.Unix() != op.Deadline.Unix() {
		t.Errorf("Operation.Deadline: got %v want %v (no second window)", s.Operation.Deadline, op.Deadline)
	}
	if s.Operation.StartedAt.Unix() != op.StartedAt.Unix() {
		t.Errorf("Operation.StartedAt: got %v want %v (the attempt did not restart)", s.Operation.StartedAt, op.StartedAt)
	}
	if len(recorder.Events) != firstPassEvents {
		t.Errorf("events: got %d want %d; a step move announces nothing", len(recorder.Events), firstPassEvents)
	}
}

func TestUpdateInPlaceMetadataRollRepairsImageDriftBeforePromotion(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	spec := legacyTargetSpecImage("example.com/app:v1")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "example.com/app:drift")
	pod.Annotations = map[string]string{"release": "one"}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "main", Image: "example.com/app:drift", ContainerID: "containerd://drift",
	}}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"release": "one"}})
	target := legacyEnsureTargetCRWithMeta(t, c, isvc, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"release": "two"}})
	markNotReady := false
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: &markNotReady})
	run := func(pass string) bool {
		t.Helper()
		done, err := Update(context.Background(), legacyTestDeps(c), legacyTestInput(isvc, c, workload.ComponentEngine), plan, plan.Instances[0], target, spec)
		if err != nil {
			t.Fatalf("%s Update: %v", pass, err)
		}
		return done
	}
	getPod := func() *corev1.Pod {
		t.Helper()
		got := &corev1.Pod{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
			t.Fatalf("get pod: %v", err)
		}
		return got
	}

	if run("record image transition") {
		t.Fatal("marker pass returned done=true")
	}
	marked := getPod()
	transition, present, valid := inPlaceImageTransitionFromPod(marked)
	if !present || !valid || transition.TargetImages["main"] != "example.com/app:v1" {
		t.Fatalf("transition marker: %+v present=%v valid=%v", transition, present, valid)
	}
	if marked.Spec.Containers[0].Image != "example.com/app:drift" {
		t.Fatal("image changed before the write-ahead marker was observed")
	}

	if run("patch image") {
		t.Fatal("image patch pass returned done=true")
	}
	patched := getPod()
	if patched.Spec.Containers[0].Image != "example.com/app:v1" {
		t.Fatalf("patched image = %q, want example.com/app:v1", patched.Spec.Containers[0].Image)
	}
	if patched.Status.ContainerStatuses[0].Image != "example.com/app:drift" {
		t.Fatal("fake kubelet unexpectedly advanced runtime status")
	}

	if run("stale runtime") {
		t.Fatal("stale ContainersReady and old runtime image promoted the Instance")
	}
	waiting := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if waiting.Phase != v1beta1.OMENativeInstanceUpdating || waiting.RunningRevision == target.Name {
		t.Fatalf("status advanced before runtime confirmation: %+v", waiting)
	}

	patched = getPod()
	patched.Status.ContainerStatuses[0].Image = "example.com/app:v1"
	patched.Status.ContainerStatuses[0].ContainerID = "containerd://target"
	if err := c.Status().Update(context.Background(), patched); err != nil {
		t.Fatalf("advance runtime status: %v", err)
	}
	if !run("promote") {
		t.Fatal("confirmed transition did not promote")
	}
	final := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if final.Phase != v1beta1.OMENativeInstanceReady || final.RunningRevision != target.Name || final.Operation != nil {
		t.Fatalf("final status: %+v", final)
	}
	cleared, present, valid := inPlaceImageTransitionFromPod(getPod())
	if present || valid || cleared != nil {
		t.Fatalf("transition remained after the promote: %+v present=%v valid=%v", cleared, present, valid)
	}
}

func TestInPlaceImageTransitionRetargetsUnconfirmedImages(t *testing.T) {
	isvc, _ := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	pod := legacyPodAtIncarnation(isvc, 0, 1, true, true)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "example.com/app:v1"}}
	pod.Annotations = map[string]string{constants.InferenceServiceInPlaceImageTransitionAnnotationKey: `{"targetImages":{"main":"example.com/app:v2"}}`}
	c := legacyNewFakeClient(t, pod)
	stored := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), stored); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	target := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "example.com/app:v3"}}}
	ready, err := ensureInPlaceImageTransition(context.Background(), c, stored, target, map[string]string{"main": "example.com/app:v3"})
	if err != nil || ready {
		t.Fatalf("retarget marker: ready=%v err=%v", ready, err)
	}
	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get retargeted pod: %v", err)
	}
	transition, present, valid := inPlaceImageTransitionFromPod(got)
	if !present || !valid || transition.TargetImages["main"] != "example.com/app:v3" {
		t.Fatalf("retargeted transition: %+v present=%v valid=%v", transition, present, valid)
	}
}

func TestInPlaceImageTransitionInvalidMarkersFailClosed(t *testing.T) {
	target := &corev1.PodSpec{Containers: []corev1.Container{
		{Name: "main", Image: "example.com/app:v2"},
		{Name: "helper", Image: "example.com/helper:v1"},
	}}
	tests := []struct {
		name string
		raw  string
	}{
		{name: "malformed JSON", raw: "{"},
		{name: "empty target set", raw: `{"targetImages":{}}`},
		{name: "removed container", raw: `{"targetImages":{"removed":"example.com/removed:v1"}}`},
		{name: "stale target value", raw: `{"targetImages":{"main":"example.com/app:v1"}}`},
		{name: "forged confirmed field", raw: `{"targetImages":{"main":"example.com/app:v2"},"confirmed":true}`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			isvc, _ := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
			pod := legacyPodAtIncarnation(isvc, 0, 1, true, true)
			pod.Spec = *target.DeepCopy()
			pod.Annotations = map[string]string{constants.InferenceServiceInPlaceImageTransitionAnnotationKey: test.raw}
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{
				{Name: "main", Image: "mirror.example.com/app:v2"},
				{Name: "helper", Image: "mirror.example.com/helper:v1"},
			}
			c := legacyNewFakeClient(t, pod)
			stored := &corev1.Pod{}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), stored); err != nil {
				t.Fatalf("get pod: %v", err)
			}

			ready, err := ensureInPlaceImageTransition(context.Background(), c, stored, target, nil)
			if err != nil {
				t.Fatalf("ensure transition: %v", err)
			}
			if test.name == "forged confirmed field" && !ready {
				t.Fatal("unknown confirmed field changed an otherwise current pending marker")
			}
			if test.name != "forged confirmed field" && ready {
				t.Fatal("invalid or stale marker was accepted without a corrective write")
			}

			got := &corev1.Pod{}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
				t.Fatalf("get ensured pod: %v", err)
			}
			transition, present, valid := inPlaceImageTransitionFromPod(got)
			if !present || !valid || !inPlaceImageTransitionMatchesTarget(transition, target) {
				t.Fatalf("ensured transition: %+v present=%v valid=%v", transition, present, valid)
			}
			if inPlaceImageTransitionRuntimeMatches(got, transition) {
				t.Fatal("runtime aliases satisfied a pending exact-image proof")
			}
		})
	}
}

// TestRemoveInPlaceImageTransitionClearsOnlyTheMarker: the clear removes
// the marker from a pod that changed since it was read, and leaves every
// other annotation in place.
func TestRemoveInPlaceImageTransitionClearsOnlyTheMarker(t *testing.T) {
	isvc, _ := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	pod := legacyPodAtIncarnation(isvc, 0, 1, true, true)
	pod.Annotations = map[string]string{constants.InferenceServiceInPlaceImageTransitionAnnotationKey: `{"targetImages":{"main":"example.com/app:v2"}}`}
	c := legacyNewFakeClient(t, pod)

	stale := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), stale); err != nil {
		t.Fatalf("get stale pod: %v", err)
	}
	concurrent := stale.DeepCopy()
	concurrent.Annotations["example.com/concurrent"] = "write"
	if err := c.Update(context.Background(), concurrent); err != nil {
		t.Fatalf("concurrent update: %v", err)
	}

	if err := removeInPlaceImageTransition(context.Background(), c, stale); err != nil {
		t.Fatalf("removeInPlaceImageTransition: %v", err)
	}
	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if _, present := got.Annotations[constants.InferenceServiceInPlaceImageTransitionAnnotationKey]; present {
		t.Fatal("the transition marker survived its removal")
	}
	if got.Annotations["example.com/concurrent"] != "write" {
		t.Fatal("the removal lost a concurrent annotation")
	}
}

type stalePodListClient struct {
	client.Client
	pod *corev1.Pod
}

func (c *stalePodListClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	pods, ok := list.(*corev1.PodList)
	if !ok {
		return c.Client.List(ctx, list, opts...)
	}
	pods.Items = []corev1.Pod{*c.pod.DeepCopy()}
	return nil
}

func TestUpdateInPlaceUsesLivePodForOptimisticImagePatch(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "llama:v1")
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Image: "llama:v1"}}
	live := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevision(t, live, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	targetSpec := legacyTargetSpecImage("llama:v2")
	target := legacyEnsureTargetCR(t, live, isvc, targetSpec)

	stale := &corev1.Pod{}
	if err := live.Get(context.Background(), client.ObjectKeyFromObject(pod), stale); err != nil {
		t.Fatalf("get stale pod: %v", err)
	}
	concurrent := stale.DeepCopy()
	concurrent.Annotations = map[string]string{"example.com/concurrent": "write"}
	if err := live.Update(context.Background(), concurrent); err != nil {
		t.Fatalf("concurrent pod update: %v", err)
	}

	cached := &stalePodListClient{Client: live, pod: stale}
	deps := legacyTestDeps(cached)
	deps.APIReader = live
	input := legacyTestInput(isvc, cached, workload.ComponentEngine)
	markNotReady := false
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: &markNotReady})

	for pass := 1; pass <= 2; pass++ {
		if _, err := Update(context.Background(), deps, input, plan, plan.Instances[0], target, targetSpec); err != nil {
			t.Fatalf("Update pass %d: %v", pass, err)
		}
	}
	got := &corev1.Pod{}
	if err := live.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get patched pod: %v", err)
	}
	if got.Spec.Containers[0].Image != "llama:v2" {
		t.Fatalf("image = %q, want llama:v2", got.Spec.Containers[0].Image)
	}
	if got.Annotations["example.com/concurrent"] != "write" {
		t.Fatal("concurrent annotation was lost")
	}
}

// TestUpdateInPlace_InvalidPatch_DisposesAndHoldsRevision: when the
// apiserver refuses the in-place patch as Invalid, the target revision
// cannot be applied to a live pod at all — the same permanent, workload-
// caused answer a rejected create gets. The attempt is disposed
// (Operation cleared, Phase=Failed) and the revision is held for retry,
// instead of the patch being retried on blind backoff until the
// operation deadline reports a misleading timeout.
//
// Cells: instance/Update/InPlace/api.invalid/before
func TestUpdateInPlace_InvalidPatch_DisposesAndHoldsRevision(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	spec := legacyTargetSpecImage("example.com/app:v2")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "example.com/app:v1")

	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		corev1.AddToScheme, v1beta1.AddToScheme, discoveryv1.AddToScheme, appsv1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatalf("build scheme: %v", err)
		}
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc, ir, pod).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if p, ok := obj.(*corev1.Pod); ok {
					return apierrors.NewInvalid(schema.GroupKind{Kind: "Pod"}, p.Name, field.ErrorList{
						field.Invalid(field.NewPath("spec", "containers").Index(0).Child("image"), "example.com/app:v2", "must be a valid image reference"),
					})
				}
				return cl.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()

	legacySeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("example.com/app:v1"), nil)
	target := legacyEnsureTargetCR(t, c, isvc, spec)

	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	input.ObservedState.UpdateRevision = target.Name
	var writes []struct {
		rev   string
		block workload.RetryBlock
	}
	input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		b := workload.RetryBlock{TargetRevision: rev}
		if d := mutate(&b); d != workload.RetryBlockUnchanged {
			writes = append(writes, struct {
				rev   string
				block workload.RetryBlock
			}{rev: rev, block: b})
		}
		return nil
	}
	markNotReady := false
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: &markNotReady})

	done, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], target, spec)
	if err != nil {
		t.Fatalf("Update: %v (a permanent rejection is disposed, not returned)", err)
	}
	if done {
		t.Fatal("Update reported done on a rejected patch")
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceFailed || s.Operation != nil {
		t.Fatalf("instance 0: got phase=%q op=%+v want Failed with the operation cleared", s.Phase, s.Operation)
	}
	if s.LastFailure == nil || s.LastFailure.Reason != workload.RejectionReasonInvalidPodSpec {
		t.Fatalf("LastFailure: got %+v want reason=%s", s.LastFailure, workload.RejectionReasonInvalidPodSpec)
	}
	if len(writes) != 1 || writes[0].rev != target.Name {
		t.Fatalf("RetryBlock writes: got %+v want one for %s", writes, target.Name)
	}
}

// The in-place writer: the one patch is issued only when the pod actually
// owes a change, and it carries the optimistic precondition that makes a
// concurrent mutation lose rather than silently win.

// TestPatchPodTemplate_ReportsIssued pins the issued-return contract: a pod
// already on the template reports issued=false, a real diff true, and the
// one patch lands the image and the revision label together.
func TestPatchPodTemplate_ReportsIssued(t *testing.T) {
	isvc, _ := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	pod := legacyPodAtIncarnation(isvc, 0, 1, true, true)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v1"}}
	pod.Labels[query.LabelRevisionHash] = "rev-v1"
	c := legacyNewFakeClient(t, pod)
	stored := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), stored); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	pod = stored

	same := podTemplateChanges{spec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v1"}}}, revisionHash: "rev-v1"}
	issued, err := patchPodTemplate(context.Background(), c, pod, same)
	if err != nil {
		t.Fatalf("patchPodTemplate (no diff): %v", err)
	}
	if issued {
		t.Errorf("issued: got true want false when nothing needs patching")
	}

	next := podTemplateChanges{spec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v2"}}}, revisionHash: "rev-v2"}
	issued, err = patchPodTemplate(context.Background(), c, pod, next)
	if err != nil {
		t.Fatalf("patchPodTemplate (diff): %v", err)
	}
	if !issued {
		t.Errorf("issued: got false want true for a real image diff")
	}
	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if got.Spec.Containers[0].Image != "llama:v2" {
		t.Errorf("pod image: got %q want llama:v2", got.Spec.Containers[0].Image)
	}
	if got.Labels[query.LabelRevisionHash] != "rev-v2" {
		t.Errorf("revision label: got %q want rev-v2 from the same patch as the image", got.Labels[query.LabelRevisionHash])
	}
}

func TestPatchPodTemplateRejectsStaleResourceVersion(t *testing.T) {
	isvc, _ := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	pod := legacyPodAtIncarnation(isvc, 0, 1, true, true)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v1"}}
	c := legacyNewFakeClient(t, pod)

	stale := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), stale); err != nil {
		t.Fatalf("get stale pod: %v", err)
	}
	concurrent := stale.DeepCopy()
	concurrent.Annotations = map[string]string{"example.com/concurrent": "write"}
	if err := c.Update(context.Background(), concurrent); err != nil {
		t.Fatalf("concurrent update: %v", err)
	}

	next := podTemplateChanges{spec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "llama:v2"}}}, revisionHash: "rev-v2"}
	issued, err := patchPodTemplate(context.Background(), c, stale, next)
	if !apierrors.IsConflict(err) {
		t.Fatalf("patchPodTemplate error = %v, want conflict", err)
	}
	if issued {
		t.Fatal("conflicted template patch reported issued=true")
	}
}

func TestInPlaceUpdateRetriesPodStatusRaces(t *testing.T) {
	for _, conflicts := range []int{1, 3, retry.DefaultRetry.Steps} {
		for _, recorded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d status writes, transition recorded %t", conflicts, recorded), func(t *testing.T) {
				testInPlacePodStatusRace(t, conflicts, recorded)
			})
		}
	}
}

func testInPlacePodStatusRace(t *testing.T, conflicts int, recorded bool) {
	t.Helper()
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "test", 1)
	pod := fixture.ServingPodWithImage(isvc, 0, 1, "model:v1")
	pod.UID = "selected"
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Ready: true}}
	key := constants.InferenceServiceInPlaceImageTransitionAnnotationKey
	if recorded {
		pod.Annotations = map[string]string{key: `{"targetImages":{"main":"model:v2"},"restartCounts":{"main":0}}`}
	}
	writes := 0
	race := beforePodPatches(conflicts, func(ctx context.Context, c client.Client, current *corev1.Pod) error {
		writes++
		current.Status.Message = fmt.Sprintf("status write %d", writes)
		if !recorded {
			current.Status.ContainerStatuses[0].RestartCount++
		}
		return c.Status().Update(ctx, current)
	})
	c := fixture.FakeClientWithInterceptors(t, race, isvc, ir, pod)
	fixture.SeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, fixture.PodSpecWithImage("model:v1"))
	spec := fixture.PodSpecWithImage("model:v2")
	target := fixture.EnsureTargetRevision(t, c, isvc, spec)
	input := fixture.ReconcileInput(isvc, c, workload.ComponentEngine)
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, &workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: ptr.To(false)})
	run := func() *corev1.Pod {
		t.Helper()
		done, err := Update(t.Context(), fixture.Deps(c), input, plan, plan.Instances[0], target, spec)
		if err != nil || done {
			t.Fatalf("update after %d concurrent status writes: done=%t err=%v", writes, done, err)
		}
		stored := &corev1.Pod{}
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(pod), stored); err != nil {
			t.Fatal(err)
		}
		return stored
	}
	stored := run()
	if writes != conflicts {
		t.Fatalf("expected %d write conflicts in this pass, got %d", conflicts, writes)
	}
	if conflicts == retry.DefaultRetry.Steps {
		if stored.Annotations[key] != pod.Annotations[key] || !reflect.DeepEqual(stored.Spec, pod.Spec) || !reflect.DeepEqual(stored.Labels, pod.Labels) {
			t.Fatal("the pod moved during a pass in which every write lost")
		}
		stored = run()
	}
	if stored.Status.Message != fmt.Sprintf("status write %d", conflicts) {
		t.Fatalf("got %d concurrent writes and stored status %q", writes, stored.Status.Message)
	}
	transition, present, valid := inPlaceImageTransitionFromPod(stored)
	if !present || !valid || transition.TargetImages["main"] != "model:v2" {
		t.Fatalf("expected the image transition for model:v2, got %+v", transition)
	}
	if got, ok := transition.RestartCounts["main"]; !ok || got != stored.Status.ContainerStatuses[0].RestartCount {
		t.Fatalf("recorded restart count %d, present=%t, kubelet reported %d", got, ok, stored.Status.ContainerStatuses[0].RestartCount)
	}
	if recorded {
		if stored.Spec.Containers[0].Image != "model:v2" || !query.RevisionFromPod(stored).Same(query.RevisionOf(target)) {
			t.Fatalf("expected the target image and label together, got %s and %s", stored.Spec.Containers[0].Image, query.RevisionFromPod(stored))
		}
	} else if stored.Spec.Containers[0].Image != "model:v1" || query.RevisionFromPod(stored).Same(query.RevisionOf(target)) {
		t.Fatal("the pass that recorded the transition also moved the pod")
	}
}

func beforePodPatches(count int, change func(context.Context, client.Client, *corev1.Pod) error) interceptor.Funcs {
	return interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*corev1.Pod); ok && count > 0 {
				count--
				current := &corev1.Pod{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
					return err
				}
				if err := change(ctx, c, current); err != nil {
					return err
				}
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}
}

func TestInPlacePatchWaitsForEndpointPublishedDuringConflict(t *testing.T) {
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "test", 1)
	pod := fixture.ServingPodWithImage(isvc, 0, 1, "model:v1")
	pod.UID = "selected"
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == query.ServingConditionType {
			pod.Status.Conditions[i].Status = corev1.ConditionFalse
		}
	}
	pod.Annotations = map[string]string{
		constants.InferenceServiceInPlaceImageTransitionAnnotationKey: `{"targetImages":{"main":"model:v2"},"restartCounts":{"main":0}}`,
	}
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: query.RoutedServiceForPod(isvc.Name, workload.ComponentEngine, pod), Namespace: isvc.Namespace},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{query.LabelRevisionHash: pod.Labels[query.LabelRevisionHash]},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80}},
		},
	}
	slice := fixture.EndpointSliceForPod(isvc.Namespace, "endpoints", svc.Name, pod, false)
	slice.Endpoints[0].TargetRef.UID = pod.UID
	pod.Status.PodIP = slice.Endpoints[0].Addresses[0]
	setEndpointReady := func(c client.Client, ready bool) {
		t.Helper()
		live := &discoveryv1.EndpointSlice{}
		require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(slice), live))
		live.Endpoints[0].Conditions.Ready = ptr.To(ready)
		require.NoError(t, c.Update(t.Context(), live))
	}
	writes := 0
	race := beforePodPatches(1, func(ctx context.Context, c client.Client, current *corev1.Pod) error {
		writes++
		setEndpointReady(c, true)
		current.Status.Message = "status refreshed"
		return c.Status().Update(ctx, current)
	})
	c := fixture.FakeClientWithInterceptors(t, race, isvc, ir, pod, svc, slice)
	fixture.SeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, fixture.PodSpecWithImage("model:v1"))
	spec := fixture.PodSpecWithImage("model:v2")
	target := fixture.EnsureTargetRevision(t, c, isvc, spec)
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	run := func() error {
		input := fixture.ReconcileInput(isvc, c, workload.ComponentEngine)
		done, err := Update(t.Context(), fixture.Deps(c), input, plan, plan.Instances[0], target, spec)
		require.False(t, done)
		return err
	}
	checkPod := func(image, revision string) {
		t.Helper()
		stored := &corev1.Pod{}
		require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(pod), stored))
		require.Equal(t, image, stored.Spec.Containers[0].Image)
		require.Equal(t, revision, stored.Labels[query.LabelRevisionHash])
	}
	require.NoError(t, run())
	require.Equal(t, 1, writes)
	checkPod("model:v1", pod.Labels[query.LabelRevisionHash])
	require.NoError(t, run())
	checkPod("model:v1", pod.Labels[query.LabelRevisionHash])
	setEndpointReady(c, false)
	require.NoError(t, run())
	checkPod("model:v2", query.RevisionOf(target).Hash())
}

func TestInPlaceRelabelRechecksTheSelectedPod(t *testing.T) {
	for _, name := range []string{"status update", "image changed", "component changed", "revision changed", "replaced", "gone", "deleting", "already deleting", "already failed", "without UID", "lost readiness", "lost container readiness", "serving resumed", "failed while Ready"} {
		check := func(t *testing.T, conditions ...corev1.PodCondition) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "engine", Namespace: "test", UID: "selected", Labels: map[string]string{query.LabelRevisionHash: "v1"}},
				Spec:       *fixture.PodSpecWithImage("model:v2"),
				Status:     corev1.PodStatus{Conditions: conditions},
			}
			switch name {
			case "already failed":
				pod.Status.Phase = corev1.PodFailed
			case "without UID":
				pod.UID = ""
			case "already deleting":
				now := metav1.Now()
				pod.DeletionTimestamp = &now
			}
			if name == "deleting" || name == "already deleting" {
				pod.Finalizers = []string{"example.com/keep"}
			}
			live := fake.NewClientBuilder().WithObjects(pod).Build()
			var concurrentPod corev1.Pod
			race := beforePodPatches(1, func(ctx context.Context, c client.Client, current *corev1.Pod) error {
				require.NoError(t, changePodBeforeRelabel(ctx, c, current, name))
				return c.Get(ctx, client.ObjectKeyFromObject(pod), &concurrentPod)
			})
			race.Get = func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return errors.New("pod read through cache")
			}
			if name == "gone" {
				patch := race.Patch
				race.Patch = func(ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
					err := patch(ctx, c, obj, p, opts...)
					require.True(t, apierrors.IsConflict(err))
					require.NoError(t, c.Delete(ctx, &concurrentPod))
					return err
				}
			}
			roll := inPlaceRoll{
				pods: []*corev1.Pod{pod}, targetRevision: query.RevisionFromHash("v2"),
				deps:     workload.Deps{Client: interceptor.NewClient(live, race), APIReader: live},
				template: podTemplateChanges{spec: pod.Spec.DeepCopy(), revisionHash: "v2"},
			}
			next, err := roll.relabelPodsOnTargetTemplate(t.Context())
			require.NoError(t, err)
			require.False(t, next, "the relabel must end the pass")
			got := &corev1.Pod{}
			err = live.Get(t.Context(), client.ObjectKeyFromObject(pod), got)
			if name == "gone" {
				require.True(t, apierrors.IsNotFound(err), "read of the deleted pod returned %v", err)
				return
			}
			require.NoError(t, err)
			if name == "status update" {
				require.True(t, roll.onTarget(got), "the pod needs its target label")
				require.Equal(t, concurrentPod.Status.Message, got.Status.Message)
			} else {
				require.Equal(t, concurrentPod.ResourceVersion, got.ResourceVersion, "the concurrent write must be the last write")
			}
		}
		t.Run(name, func(t *testing.T) {
			ready := corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue}
			containersReady := corev1.PodCondition{Type: corev1.ContainersReady, Status: corev1.ConditionTrue}
			check(t, ready, containersReady)
			if name == "lost container readiness" {
				ready.Status = corev1.ConditionFalse
				t.Run("pod already unready", func(t *testing.T) { check(t, ready, containersReady) })
			} else {
				t.Run("container condition absent", func(t *testing.T) { check(t, ready) })
			}
		})
	}
}

func changePodBeforeRelabel(ctx context.Context, c client.Client, pod *corev1.Pod, change string) error {
	switch change {
	case "status update", "gone", "already deleting", "already failed", "without UID":
		pod.Status.Message = "kubelet observed the pod"
	case "lost readiness":
		pod.Status.Conditions[0].Status = corev1.ConditionFalse
	case "failed while Ready":
		pod.Status.Phase = corev1.PodFailed
	case "image changed":
		pod.Spec.Containers[0].Image = "model:v3"
		return c.Update(ctx, pod)
	case "lost container readiness":
		pod.Status.Conditions[1].Status = corev1.ConditionFalse
	case "serving resumed":
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: query.ServingConditionType, Status: corev1.ConditionTrue})
	case "revision changed":
		pod.Labels[query.LabelRevisionHash] = "v3"
		return c.Update(ctx, pod)
	case "component changed":
		pod.Labels[constants.OMEComponentLabel] = "decoder"
		return c.Update(ctx, pod)
	case "replaced":
		if err := c.Delete(ctx, pod); err != nil {
			return err
		}
		pod.UID, pod.ResourceVersion = "replacement", ""
		return c.Create(ctx, pod)
	case "deleting":
		return c.Delete(ctx, pod)
	default:
		return fmt.Errorf("unknown pod change %q", change)
	}
	return c.Status().Update(ctx, pod)
}

func TestInPlaceImagePatchRechecksTheTransitionAndDrain(t *testing.T) {
	for _, name := range []string{"container restarted", "serving resumed", "template annotation changed"} {
		t.Run(name, func(t *testing.T) {
			const removed = "example.com/old-setting"
			const keep = "example.com/other-writer"
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "engine", Namespace: "test", UID: "selected",
					Labels: map[string]string{query.LabelRevisionHash: "v1"}, Annotations: map[string]string{
						constants.InferenceServiceInPlaceImageTransitionAnnotationKey: `{"targetImages":{"main":"model:v2"},"restartCounts":{"main":0}}`,
					}},
				Spec:   *fixture.PodSpecWithImage("model:v1"),
				Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "main", Ready: true}}},
			}
			race := beforePodPatches(1, func(ctx context.Context, c client.Client, current *corev1.Pod) error {
				switch name {
				case "container restarted":
					current.Status.ContainerStatuses[0].RestartCount++
				case "serving resumed":
					current.Status.Conditions = []corev1.PodCondition{{Type: query.ServingConditionType, Status: corev1.ConditionTrue}}
				case "template annotation changed":
					current.Annotations[removed] = "old"
					current.Annotations[keep] = "keep"
					return c.Update(ctx, current)
				}
				return c.Status().Update(ctx, current)
			})
			live := fake.NewClientBuilder().WithObjects(pod).Build()
			spec := fixture.PodSpecWithImage("model:v2")
			roll := inPlaceRoll{
				deps: workload.Deps{Client: interceptor.NewClient(live, race), APIReader: live}, markNotReady: true, targetSpec: spec,
				template: podTemplateChanges{spec: spec, revisionHash: "v2", previousAnnotations: map[string]string{removed: "old"}},
			}
			selected := &corev1.Pod{}
			require.NoError(t, live.Get(t.Context(), client.ObjectKeyFromObject(pod), selected))
			issued, next, err := roll.patchPod(t.Context(), selected)
			moved := name == "template annotation changed"
			require.NoError(t, err)
			require.Equal(t, moved, issued, "template patch issued")
			require.Equal(t, moved, next, "pass may proceed")
			got := &corev1.Pod{}
			require.NoError(t, live.Get(t.Context(), client.ObjectKeyFromObject(pod), got))
			if moved {
				require.NotContains(t, got.Annotations, removed)
				require.Equal(t, "keep", got.Annotations[keep])
				require.Equal(t, "model:v2", got.Spec.Containers[0].Image)
				require.Equal(t, "v2", got.Labels[query.LabelRevisionHash])
				return
			}
			require.Equal(t, "model:v1", got.Spec.Containers[0].Image)
			require.Equal(t, "v1", got.Labels[query.LabelRevisionHash])
			if name == "container restarted" {
				transition, _, valid := inPlaceImageTransitionFromPod(got)
				require.True(t, valid)
				require.Equal(t, int32(1), transition.RestartCounts["main"], "restart count before the image changes")
			}
		})
	}
}

func TestInPlaceRetryDrainsBeforeAddingAnImageChange(t *testing.T) {
	isvc, _ := fixture.ServiceWithReadyInstance("example-model", "test", 1)
	pod := fixture.ServingPodWithImage(isvc, 0, 1, "model:v2")
	pod.UID = "selected"
	pod.Annotations = map[string]string{
		constants.InferenceServiceInPlaceImageTransitionAnnotationKey: `{"targetImages":{"main":"model:v2"},"restartCounts":{"main":0}}`,
	}
	race := beforePodPatches(1, func(ctx context.Context, c client.Client, current *corev1.Pod) error {
		current.Spec.Containers[0].Image = "model:v3"
		return c.Update(ctx, current)
	})
	c := fixture.FakeClientWithInterceptors(t, race, pod)
	roll := inPlaceRoll{
		deps: fixture.Deps(c), markNotReady: true, targetSpec: &pod.Spec,
		template: podTemplateChanges{spec: &pod.Spec, revisionHash: pod.Labels[query.LabelRevisionHash],
			targetAnnotations: map[string]string{"example.com/setting": "enabled"}},
	}
	current := &corev1.Pod{}
	key := client.ObjectKeyFromObject(pod)
	require.NoError(t, c.Get(t.Context(), key, current))
	issued, next, err := roll.patchPod(t.Context(), current)
	require.NoError(t, err)
	require.False(t, issued)
	require.False(t, next)
	require.NoError(t, c.Get(t.Context(), key, current))
	require.True(t, podreadiness.IsServing(current))
	require.Equal(t, "model:v3", current.Spec.Containers[0].Image)
	require.NotContains(t, current.Annotations, "example.com/setting")
}

func TestInPlaceUpdateWaitsForTheListedPodLabels(t *testing.T) {
	for _, label := range []string{
		constants.InferenceServicePodLabelKey, constants.OMEComponentLabel, query.LabelManagedBy,
		query.LabelInstanceIdx, query.LabelInstanceIncarnation, query.LabelRunner, query.LabelPodOrdinal,
	} {
		t.Run(label, func(t *testing.T) {
			isvc, ir := fixture.ServiceWithReadyInstance("example-model", "test", 1)
			listed := fixture.ServingPodWithImage(isvc, 0, 1, "model:v1")
			listed.UID = "selected"
			current := listed.DeepCopy()
			delete(current.Labels, label)
			c := fixture.FakeClient(t, isvc, ir, current)
			fixture.SeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, &listed.Spec)
			spec := fixture.PodSpecWithImage("model:v2")
			target := fixture.EnsureTargetRevision(t, c, isvc, spec)
			input := fixture.ReconcileInput(isvc, c, workload.ComponentEngine)
			strategy := &workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: ptr.To(false)}
			plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, strategy)
			key := client.ObjectKeyFromObject(listed)
			require.NoError(t, c.Get(t.Context(), key, current))
			version := current.ResourceVersion
			done, err := UpdateWithPods(t.Context(), fixture.Deps(c), input, plan, plan.Instances[0], target, spec, []*corev1.Pod{listed})
			require.NoError(t, err)
			require.False(t, done)
			require.NoError(t, c.Get(t.Context(), key, current))
			require.Equal(t, version, current.ResourceVersion, "the pod changed since the controller selected it")
		})
	}
}

func TestInPlaceRetryChecksImagesBeforeFinishingThePatch(t *testing.T) {
	for _, image := range []string{"model:v2", "model:v3"} {
		t.Run(image, func(t *testing.T) {
			const setting = "example.com/setting"
			spec := fixture.PodSpecWithImage("model:v2")
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "engine", Namespace: "test", UID: "selected",
					Labels: map[string]string{query.LabelRevisionHash: "v2"}},
				Spec: *spec.DeepCopy(),
				Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
					{Name: "main", Ready: true, RestartCount: 2},
				}},
			}
			race := beforePodPatches(1, func(ctx context.Context, c client.Client, current *corev1.Pod) error {
				current.Annotations = map[string]string{setting: "enabled"}
				current.Spec.Containers[0].Image = image
				return c.Update(ctx, current)
			})
			live := fake.NewClientBuilder().WithObjects(pod).Build()
			roll := inPlaceRoll{
				deps: workload.Deps{Client: interceptor.NewClient(live, race), APIReader: live}, targetSpec: spec,
				template: podTemplateChanges{spec: spec, revisionHash: "v2", targetAnnotations: map[string]string{setting: "enabled"}},
			}
			selected := &corev1.Pod{}
			key := client.ObjectKeyFromObject(pod)
			require.NoError(t, live.Get(t.Context(), key, selected))
			issued, next, err := roll.patchPod(t.Context(), selected)
			require.NoError(t, err)
			require.False(t, issued)
			require.False(t, next, "confirm images on a pass that has seen the other writer's edit")
			stored := &corev1.Pod{}
			require.NoError(t, live.Get(t.Context(), key, stored))
			require.Equal(t, image, stored.Spec.Containers[0].Image)
			transition, present, valid := inPlaceImageTransitionFromPod(stored)
			if image == "model:v3" {
				require.True(t, valid)
				require.Equal(t, "model:v2", transition.TargetImages["main"])
				require.Equal(t, int32(2), transition.RestartCounts["main"])
			} else {
				require.False(t, present)
			}
		})
	}
}

// Tests for the minReadySeconds pacing gate: each strategy holds its
// budget-releasing step until the new pods have been Ready for the window.

// convergedInPlaceFixture seeds an in-place update whose only remaining step
// is promotion: the pod is serving, already relabeled to the target revision,
// runs the target image, and the target revision's routed Service still
// lists it as ready, so any re-drain would park the pass at the drain check.
type convergedInPlaceFixture struct {
	isvc   *v1beta1.InferenceService
	client client.Client
	pod    *corev1.Pod
	target *corev1.PodSpec
	tcr    *appsv1.ControllerRevision
	plan   workload.ComponentPlan
}

func newConvergedInPlaceFixture(t *testing.T) convergedInPlaceFixture {
	t.Helper()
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
	pod := legacyPodAtIncarnation(isvc, 0, 1, true /* ready */, false /* drained */)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "llama:v2"}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Image: "llama:v2"}}
	podReadyAt(pod, minReadyWindowStart.Add(-5*time.Second))
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, target)
	legacyStampPodRevisionHash(t, c, pod, tcr.Name)
	targetService := query.PerRevisionServiceName(isvc.Name, workload.ComponentEngine, query.RevisionHashFromControllerRevisionName(tcr.Name))
	if err := c.Create(context.Background(), legacySliceWithEndpoint(isvc.Namespace, "engine-target", targetService, pod, true)); err != nil {
		t.Fatalf("seed target EndpointSlice: %v", err)
	}
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(true)})
	return convergedInPlaceFixture{isvc: isvc, client: c, pod: pod, target: target, tcr: tcr, plan: plan}
}

func (f convergedInPlaceFixture) update(t *testing.T, clk *clocktesting.FakeClock) bool {
	t.Helper()
	input := legacyTestInput(f.isvc, f.client, workload.ComponentEngine)
	input.Clock = clk
	done, err := Update(context.Background(), legacyTestDeps(f.client), input, f.plan, f.plan.Instances[0], f.tcr, f.target)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	return done
}

func (f convergedInPlaceFixture) podServing(t *testing.T) bool {
	t.Helper()
	got := &corev1.Pod{}
	if err := f.client.Get(context.Background(), client.ObjectKeyFromObject(f.pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	return podreadiness.IsServing(got)
}

// TestInPlaceUpdate_PromotionWaitsForMinReadySeconds: a converged in-place
// pod is returned to rotation and then held at Phase=Updating until it has
// been Ready for the window. The waiting passes must not drain the pod
// again — an EndpointSlice that still lists it as ready would then park the
// rollout at the drain check forever — so the pod stays serving throughout.
//
// Cells: instance/Update/InPlace/timer.minReady/before, instance/Update/InPlace/pod.ready[source]/before
func TestInPlaceUpdate_PromotionWaitsForMinReadySeconds(t *testing.T) {
	f := newConvergedInPlaceFixture(t)
	f.plan.MinReadySeconds = 20
	clk := clocktesting.NewFakeClock(minReadyWindowStart)

	if f.update(t, clk) {
		t.Fatalf("expected done=false while the patched pod is inside the minReadySeconds window")
	}
	if !f.podServing(t) {
		t.Fatalf("converged pod must return to rotation before the window starts counting")
	}
	s := legacyInstanceStatusesOnIR(f.client, f.isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceUpdating {
		t.Fatalf("promoted inside the window: phase=%q", s.Phase)
	}

	clk.SetTime(minReadyWindowStart.Add(15 * time.Second))
	if !f.update(t, clk) {
		t.Fatalf("expected done=true once the patched pod became Available (a re-drain would park at the drain check)")
	}
	if !f.podServing(t) {
		t.Fatalf("pod must stay in rotation across the wait")
	}
	s = legacyInstanceStatusesOnIR(f.client, f.isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceReady || s.RunningRevision != f.tcr.Name || s.Operation != nil {
		t.Fatalf("promotion after window: phase=%q runningRevision=%q operation=%+v", s.Phase, s.RunningRevision, s.Operation)
	}
}

// TestInPlaceUpdate_ZeroWindowPromotionRetryDoesNotRedrain: with no window,
// a pass that finds the pod already relabeled to the target revision and
// serving (promotion did not persist on an earlier pass) promotes it as-is.
// Re-draining a converged pod would take capacity out of rotation for
// nothing and, with the routed Service still listing it, never observe it
// drained.
func TestInPlaceUpdate_ZeroWindowPromotionRetryDoesNotRedrain(t *testing.T) {
	f := newConvergedInPlaceFixture(t)
	clk := clocktesting.NewFakeClock(minReadyWindowStart)

	if !f.update(t, clk) {
		t.Fatalf("expected done=true: a converged, serving pod promotes without a window")
	}
	if !f.podServing(t) {
		t.Fatalf("converged pod must not be drained on the promotion pass")
	}
	s := legacyInstanceStatusesOnIR(f.client, f.isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceReady || s.RunningRevision != f.tcr.Name || s.Operation != nil {
		t.Fatalf("promotion: phase=%q runningRevision=%q operation=%+v", s.Phase, s.RunningRevision, s.Operation)
	}
}

// TestInPlaceUpdate_PromotionKeepsTheRuntimeImageCheck: the in-place roll
// carries one requirement on top of the shared promote bar — every container
// whose image the roll changed must report the target image at runtime. A pod
// that is PodReady with no window left still waits while its runtime reports
// the image it was rolled off.
//
// Cells: instance/Update/InPlace/pod.containersReady[source]/before, instance/Update/InPlace/pod.containersReady[source]/boundary@T-inplace-ready
func TestInPlaceUpdate_PromotionKeepsTheRuntimeImageCheck(t *testing.T) {
	f := newConvergedInPlaceFixture(t)
	clk := clocktesting.NewFakeClock(minReadyWindowStart)

	setRuntimeImage := func(image string) {
		t.Helper()
		live := &corev1.Pod{}
		if err := f.client.Get(context.Background(), client.ObjectKeyFromObject(f.pod), live); err != nil {
			t.Fatalf("get converged pod: %v", err)
		}
		live.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Image: image}}
		if err := f.client.Status().Update(context.Background(), live); err != nil {
			t.Fatalf("set runtime image %q: %v", image, err)
		}
	}

	setRuntimeImage("llama:v1")
	if f.update(t, clk) {
		t.Fatal("promoted while the runtime still reported the pre-roll image")
	}
	s := legacyInstanceStatusesOnIR(f.client, f.isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceUpdating {
		t.Fatalf("row left Update on a stale runtime image: phase=%q", s.Phase)
	}

	setRuntimeImage("llama:v2")
	if !f.update(t, clk) {
		t.Fatal("expected the promote once the runtime reported the target image")
	}
	s = legacyInstanceStatusesOnIR(f.client, f.isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceReady || s.RunningRevision != f.tcr.Name {
		t.Fatalf("promote: phase=%q runningRevision=%q", s.Phase, s.RunningRevision)
	}
}

// TestUpdate_InPlacePausedCompletesThePatch: an in-place patch is one
// step, so a pause taken while it runs does not interrupt it — the
// images reach the target rather than the Instance being left with a
// half-applied revision.
//
// Cells: instance/Update/InPlace/spec.pauseTrue/before
func TestUpdate_InPlacePausedCompletesThePatch(t *testing.T) {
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
	slice := legacySliceWithEndpoint("prod", "engine-svc-1", "llama-70b-engine-headless", pod, false)
	c := legacyNewFakeClient(t, isvc, ir, pod, slice)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: legacyBoolPtr(true)})
	plan.Paused = true
	tcr := legacyEnsureTargetCR(t, c, isvc, target)

	for pass := 1; pass <= 2; pass++ {
		if _, err := Update(context.Background(), legacyTestDeps(c), input, plan, plan.Instances[0], tcr, target); err != nil {
			t.Fatalf("Update pass %d under pause: %v", pass, err)
		}
	}

	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if got.Spec.Containers[0].Image != "llama:v2" {
		t.Errorf("image under pause: got %q want llama:v2 (the patch step must finish)", got.Spec.Containers[0].Image)
	}
}

// The two non-surge update mechanisms — the in-place image patch and the
// recreate roll — share one shape: a single step converging on the target
// revision, with everything else that can happen to the row while it runs
// being either inert or a plain wait. These tests pin that half of the
// contract: what an observation or an operator edit does NOT move.

// TestUpdateInPlace_PodObservationsThatDecideNothing: the in-place step
// promotes on one thing only — every changed image confirmed from
// container status on a pod that is PodReady past its availability
// window. Short of a terminal phase, which the attempt recycles,
// everything else the kubelet can report about that pod either is the
// patch taking effect or is a wait: none of them ends the attempt, bumps
// the Incarnation, or moves the step off the patch. The roll is bounded by
// its operation deadline, not by any of these readings.
//
// Cells: instance/Update/InPlace/pod.containerRestart/before, instance/Update/InPlace/pod.stuckTerminating/before, instance/Update/InPlace/pod.nodeLost[NodeGone]/before
func TestUpdateInPlace_PodObservationsThatDecideNothing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		observe func(t *testing.T, f *nonSurgeFixture) *corev1.Pod
	}{
		{
			name: "a container restarting under the patch",
			observe: func(t *testing.T, f *nonSurgeFixture) *corev1.Pod {
				pod := f.pod.DeepCopy()
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name: "main", Image: "llama:v1", RestartCount: 3,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}
				return pod
			},
		},
		{
			name: "the pod wedged Terminating from outside",
			observe: func(t *testing.T, f *nonSurgeFixture) *corev1.Pod {
				return terminatingPod(t, f.c, f.pod)
			},
		},
		{
			name: "the node hosting the pod gone",
			observe: func(t *testing.T, f *nonSurgeFixture) *corev1.Pod {
				pod := f.pod.DeepCopy()
				pod.Spec.NodeName = "node-that-no-longer-exists"
				return pod
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := inPlaceInFlightFixture(t)
			pod := tc.observe(t, f)
			got := f.run(t, []*corev1.Pod{pod}, nil)

			if got.done {
				t.Errorf("done: got true want false (none of these is the promote signal)")
			}
			if got.phase != v1beta1.OMENativeInstanceUpdating {
				t.Errorf("Phase: got %q want Updating", got.phase)
			}
			if got.step != workload.UpdateStepInPlace {
				t.Errorf("Operation.Step: got %q want %q", got.step, workload.UpdateStepInPlace)
			}
			if got.incarnation != 1 {
				t.Errorf("Incarnation: got %d want 1 (in-place keeps the materialization)", got.incarnation)
			}
			if got.failed {
				t.Errorf("LastFailure: got one want none; only the operation deadline ends this roll")
			}
			if got.blocks != 0 {
				t.Errorf("RetryBlock writes: got %d want none", got.blocks)
			}
		})
	}
}

// TestUpdateInPlace_OperatorConfigChangesDoNotChangeThePatch: every knob
// below is re-read per reconcile, and each one has its reader somewhere
// else — the admission gate, the scale-down pacing, the PodGroup build,
// the migration admission, the end-of-pass prune, the wake-up cadence. A
// patch already converging reads none of them, so editing any of them
// leaves the row and its pod exactly as the unedited pass does.
//
// Cells: instance/Update/InPlace/config.changed[updateRetry]/before, instance/Update/InPlace/config.changed[forceDelete]/before, instance/Update/InPlace/config.changed[scaleDownInterval]/before, instance/Update/InPlace/config.changed[requeue]/before, instance/Update/InPlace/config.changed[gangScheduleTimeout]/before, instance/Update/InPlace/config.changed[retryBlockHistoryLimit]/before, instance/Update/InPlace/config.changed[audit]/before
func TestUpdateInPlace_OperatorConfigChangesDoNotChangeThePatch(t *testing.T) {
	baseline := inPlaceInFlightFixture(t)
	want := baseline.run(t, []*corev1.Pod{baseline.pod}, nil)

	for _, tc := range configChangeCases() {
		t.Run(tc.name, func(t *testing.T) {
			f := inPlaceInFlightFixture(t)
			got := f.run(t, []*corev1.Pod{f.pod}, tc.tweak)
			if got != want {
				t.Errorf("the %s edit moved the roll: got %+v want the unedited %+v", tc.name, got, want)
			}
		})
	}
}

// TestUpdateWithPods_InPlaceRollLosingItsPodTwiceReDerivesTheSameRecreate:
// the re-resolution is a step restamp on one operation, not a new
// attempt, so re-observing the same empty pod set commits nothing
// further. The second pass lands on the recreate, which owns the empty
// set from there and rebuilds under the same name at the same
// Incarnation.
//
// Cells: instance/Update/InPlace/pod.deleted[source]/boundary@T-inplace-podlost-recreate, instance/Update/InPlace/pod.deleted[source]/after@T-inplace-podlost-recreate
func TestUpdateWithPods_InPlaceRollLosingItsPodTwiceReDerivesTheSameRecreate(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir, op := inPlaceRollWithoutPods(t)
	targetSpec := legacyTargetSpecImage("llama:v2")
	c := legacyNewFakeClient(t, isvc, ir)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, targetSpec)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	recorder := record.NewFakeRecorder(32)
	deps := workload.Deps{Client: c, Recorder: recorder}

	// The boundary pass: the loss is observed and the step is restamped
	// to the recreate, which renders the replacement.
	if _, err := UpdateWithPods(context.Background(), deps, legacyTestInput(isvc, c, workload.ComponentEngine),
		plan, plan.Instances[0], tcr, targetSpec, nil); err != nil {
		t.Fatalf("UpdateWithPods (boundary): %v", err)
	}
	first := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if first.Operation == nil || first.Operation.Step != workload.UpdateStepDrain {
		t.Fatalf("boundary pass: got %+v want the step restamped to %s", first.Operation, workload.UpdateStepDrain)
	}
	events := len(recorder.Events)

	// Delete what it rendered and hand the next pass the same empty set.
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	for i := range pods.Items {
		if err := c.Delete(context.Background(), &pods.Items[i]); err != nil {
			t.Fatalf("delete the replacement: %v", err)
		}
	}
	legacyResetExpectations(t)
	if _, err := UpdateWithPods(context.Background(), deps, legacyTestInput(isvc, c, workload.ComponentEngine),
		plan, plan.Instances[0], tcr, targetSpec, nil); err != nil {
		t.Fatalf("UpdateWithPods (after): %v", err)
	}

	second := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if second.Operation == nil || second.Operation.Step != workload.UpdateStepDrain {
		t.Fatalf("after pass: got %+v want the recreate still owning the row", second.Operation)
	}
	if second.Operation.ID != op.ID {
		t.Errorf("Operation.ID: got %q want %q (one attempt across both losses)", second.Operation.ID, op.ID)
	}
	if second.Incarnation != first.Incarnation {
		t.Errorf("Incarnation: got %d want %d (a re-observed loss re-materializes nothing new)",
			second.Incarnation, first.Incarnation)
	}
	if len(recorder.Events) != events {
		t.Errorf("events: got %d want %d; the re-derived write announces nothing", len(recorder.Events), events)
	}
}

// TestUpdateWithPods_InPlaceReadinessAndRetargetAfterThePodLoss: once the
// pod loss has moved the row to the recreate, the in-place promote is not
// what finishes the roll — the readiness of a pod the patch was aimed at
// cannot commit it, and a further revision move is decided by the
// recreate's own stamp rather than by the patch's.
//
// Cells: instance/Update/InPlace/pod.containersReady[source]/boundary@T-inplace-podlost-recreate, instance/Update/InPlace/pod.containersReady[source]/after@T-inplace-podlost-recreate, instance/Update/InPlace/spec.revision/boundary@T-inplace-podlost-recreate, instance/Update/InPlace/spec.revision/after@T-inplace-podlost-recreate
func TestUpdateWithPods_InPlaceReadinessAndRetargetAfterThePodLoss(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir, _ := inPlaceRollWithoutPods(t)
	targetSpec := legacyTargetSpecImage("llama:v2")
	c := legacyNewFakeClient(t, isvc, ir)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("llama:v1"))
	tcr := legacyEnsureTargetCR(t, c, isvc, targetSpec)
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	deps := workload.Deps{Client: c, Recorder: record.NewFakeRecorder(32)}

	// Boundary: the empty set re-resolves the roll and renders the
	// replacement. The pod that reported ready is gone, so nothing it
	// said can promote the patch being retired.
	done, err := UpdateWithPods(context.Background(), deps, legacyTestInput(isvc, c, workload.ComponentEngine),
		plan, plan.Instances[0], tcr, targetSpec, nil)
	if err != nil {
		t.Fatalf("UpdateWithPods (boundary): %v", err)
	}
	if done {
		t.Fatal("the re-resolution pass must not promote")
	}
	bumped := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0].Incarnation

	// After: the row is on the recreate. The replacement reporting
	// ContainersReady is judged by the recreate's own bar, and a second
	// revision move falls through the recreate stamp's idempotency guard
	// — another Incarnation bump, not an in-place retarget.
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("expected one replacement, got %d", len(pods.Items))
	}
	replacement := &pods.Items[0]
	replacement.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
	}
	if err := c.Status().Update(context.Background(), replacement); err != nil {
		t.Fatalf("mark the replacement ContainersReady: %v", err)
	}
	nextSpec := legacyTargetSpecImage("llama:v3")
	nextCR := legacyEnsureTargetCR(t, c, isvc, nextSpec)

	legacyResetExpectations(t)
	next := legacyTestInput(isvc, c, workload.ComponentEngine)
	next.ObservedState.UpdateRevision = nextCR.Name
	done, err = UpdateWithPods(context.Background(), deps, next, plan, plan.Instances[0], nextCR, nextSpec,
		[]*corev1.Pod{replacement})
	if err != nil {
		t.Fatalf("UpdateWithPods (after): %v", err)
	}
	if done {
		t.Fatal("a retarget must not complete the roll")
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Operation == nil || s.Operation.Step != workload.UpdateStepDrain {
		t.Fatalf("Operation: got %+v want the recreate still owning the row", s.Operation)
	}
	if s.Operation.TargetRevision != nextCR.Name {
		t.Errorf("Operation.TargetRevision: got %q want %q", s.Operation.TargetRevision, nextCR.Name)
	}
	if s.Incarnation <= bumped {
		t.Errorf("Incarnation: got %d want a further bump past %d (the recreate restarts Phase A)", s.Incarnation, bumped)
	}
}

// TestUpdateInPlace_AdmissionUnavailable_SaysWhyThePatchWaits: a pod
// patch the apiserver refuses because it cannot reach an admission
// webhook is the same wait a refused create is. The attempt keeps its
// operation and phase, the row carries the wait token with the
// apiserver's words on LastFailure, one event names the webhook, no
// revision is blamed, and the pass ends quietly for the ordinary retry.
func TestUpdateInPlace_AdmissionUnavailable_SaysWhyThePatchWaits(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	spec := legacyTargetSpecImage("example.com/app:v2")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "example.com/app:v1")

	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		corev1.AddToScheme, v1beta1.AddToScheme, discoveryv1.AddToScheme, appsv1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatalf("build scheme: %v", err)
		}
	}
	const refusal = `failed calling webhook "pod-mutator.example.com": failed to call webhook: Post "https://ome-webhook.example.svc:443/mutate-pods?timeout=10s": context deadline exceeded`
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc, ir, pod).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					return apierrors.NewInternalError(errors.New(refusal))
				}
				return cl.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()

	legacySeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("example.com/app:v1"), nil)
	target := legacyEnsureTargetCR(t, c, isvc, spec)

	input := legacyTestInput(isvc, c, workload.ComponentEngine)
	input.ObservedState.UpdateRevision = target.Name
	blamed := 0
	input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		b := workload.RetryBlock{TargetRevision: rev}
		if d := mutate(&b); d != workload.RetryBlockUnchanged {
			blamed++
		}
		return nil
	}
	markNotReady := false
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: &markNotReady})
	recorder := record.NewFakeRecorder(16)

	done, err := Update(context.Background(), workload.Deps{Client: c, Recorder: recorder}, input, plan, plan.Instances[0], target, spec)
	if err != nil {
		t.Fatalf("Update: %v (an admission outage is a wait, not an error)", err)
	}
	if done {
		t.Fatal("Update reported done on a patch admission never saw")
	}

	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceUpdating || s.Operation == nil {
		t.Fatalf("instance 0: got phase=%q op=%+v want Updating with its operation intact", s.Phase, s.Operation)
	}
	if s.Operation.Waiting != workload.RejectionReasonAdmissionUnavailable {
		t.Errorf("Operation.Waiting: got %q want %q", s.Operation.Waiting, workload.RejectionReasonAdmissionUnavailable)
	}
	if s.LastFailure == nil || s.LastFailure.Reason != workload.RejectionReasonAdmissionUnavailable || !strings.Contains(s.LastFailure.Message, "failed calling webhook") {
		t.Errorf("LastFailure: got %+v want the wait with the apiserver's own words", s.LastFailure)
	}
	if blamed != 0 {
		t.Errorf("RetryBlock writes: got %d want none (no revision is blamed)", blamed)
	}
	var events []string
	for drained := false; !drained; {
		select {
		case ev := <-recorder.Events:
			events = append(events, ev)
		default:
			drained = true
		}
	}
	named := 0
	for _, ev := range events {
		if strings.Contains(ev, string(workload.EventReasonInstanceAdmissionUnavailable)) && strings.Contains(ev, "failed calling webhook") {
			named++
		}
	}
	if named != 1 {
		t.Errorf("admission events carrying the apiserver's words: got %d want 1 (%v)", named, events)
	}
}

// darkInPlaceFixture seeds a single-pod Instance Ready at incarnation 1
// whose running revision records spec under the release annotation "one"
// and whose pod ran that revision, served, and has failed its kubelet
// readiness for unreadyFor while it keeps running. The target revision
// carries targetSpec under the release annotation "two": with the same
// image that is a diff an in-place step patches without replacing a
// container.
func darkInPlaceFixture(t *testing.T, targetSpec *corev1.PodSpec, unreadyFor time.Duration) (*v1beta1.InferenceService, *corev1.Pod, client.Client, *appsv1.ControllerRevision) {
	t.Helper()
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	spec := legacyTargetSpecImage("example.com/app:v1")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "example.com/app:v1")
	pod.Annotations = map[string]string{"release": "one"}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "main", Image: "example.com/app:v1", Ready: false,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}}
	since := metav1.NewTime(time.Now().Add(-unreadyFor))
	for i := range pod.Status.Conditions {
		switch pod.Status.Conditions[i].Type {
		case corev1.ContainersReady, corev1.PodReady:
			pod.Status.Conditions[i].Status = corev1.ConditionFalse
			pod.Status.Conditions[i].LastTransitionTime = since
		}
	}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	legacySeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, spec,
		&metav1.ObjectMeta{Annotations: map[string]string{"release": "one"}})
	target := legacyEnsureTargetCRWithMeta(t, c, isvc, targetSpec,
		&metav1.ObjectMeta{Annotations: map[string]string{"release": "two"}})
	return isvc, pod, c, target
}

// drainRecorder returns every event the fake recorder has queued.
func drainRecorder(rec *record.FakeRecorder) []string {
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

// TestUpdateWithPods_InPlaceStartOverADarkPodRecreatesWhenItReplacesNoContainer:
// a fresh InPlaceIfPossible start whose diff is metadata alone reaches a
// pod that has failed readiness for the stuck-pod grace. The patch would
// leave the kubelet's readiness as it found it and the step could only
// wait out its deadline with the unavailability slot spent, so the roll
// resolves the start to a recreate: the row opens on the Drain step at a
// bumped Incarnation, the dark pod is deleted for a replacement at the
// target, and the fallback is announced once.
//
// Cells: instance/Ready/pod.runningNotReady[source]/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-recreate
func TestUpdateWithPods_InPlaceStartOverADarkPodRecreatesWhenItReplacesNoContainer(t *testing.T) {
	spec := legacyTargetSpecImage("example.com/app:v1")
	isvc, pod, c, target := darkInPlaceFixture(t, spec, 2*time.Minute)
	in := legacyTestInput(isvc, c, workload.ComponentEngine)
	in.StuckPodGrace = time.Minute
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	rec := record.NewFakeRecorder(16)
	deps := workload.Deps{Client: c, Recorder: rec}

	done, err := UpdateWithPods(context.Background(), deps, in, plan, plan.Instances[0], target, spec, []*corev1.Pod{pod})
	if err != nil {
		t.Fatalf("UpdateWithPods: %v", err)
	}
	if done {
		t.Fatal("the roll must stay in flight while the replacement comes up")
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceUpdating || s.Operation == nil || s.Operation.Step != workload.UpdateStepDrain {
		t.Fatalf("row = phase %q op %+v, want Updating on the Drain step: a patch that replaces no container cannot restore a dark pod", s.Phase, s.Operation)
	}
	if s.Incarnation != 2 {
		t.Errorf("Incarnation: got %d want 2 (the recreate's new materialization)", s.Incarnation)
	}
	live := &corev1.Pod{}
	if gerr := c.Get(context.Background(), client.ObjectKeyFromObject(pod), live); !apierrors.IsNotFound(gerr) {
		t.Errorf("the dark pod must be deleted for its replacement; get = %v, annotations %v", gerr, live.Annotations)
	}
	announced := 0
	for _, e := range drainRecorder(rec) {
		if strings.Contains(e, string(workload.EventReasonInPlaceUpdateNotPossible)) {
			announced++
		}
	}
	if announced != 1 {
		t.Errorf("InPlaceUpdateNotPossible announced %d times, want once", announced)
	}
}

// TestUpdateWithPods_InPlacePatchOverAPodDarkPastTheGraceMovesToRecreate:
// an in-place patch opened on a pod inside its stuck-pod grace, drained
// and relabeled to the target, finds the pod still failing readiness once
// the grace has run. The step changed no container, so nothing it waits
// for can arrive: the attempt moves to the Drain step on the same
// operation, keeping its identity and deadline, with the Incarnation
// bumped and the mechanism pinned, exactly as a pod loss moves it.
//
// Cells: instance/Update/InPlace/timer.stuckPodGrace/before, instance/Update/InPlace/pod.containersNotReady[source]/before
func TestUpdateWithPods_InPlacePatchOverAPodDarkPastTheGraceMovesToRecreate(t *testing.T) {
	spec := legacyTargetSpecImage("example.com/app:v1")
	isvc, pod, c, target := darkInPlaceFixture(t, spec, 2*time.Minute)
	op := &v1beta1.InstanceOperation{
		ID:             "update-0-1",
		Type:           v1beta1.InstanceOperationUpdate,
		Step:           workload.UpdateStepInPlace,
		TargetRevision: target.Name,
		Strategy:       string(v1beta1.UpdateStrategyInPlaceIfPossible),
		StartedAt:      metav1.NewTime(time.Now().Add(-90 * time.Second)),
		LastProgressAt: metav1.NewTime(time.Now().Add(-90 * time.Second)),
		Deadline:       metav1.NewTime(time.Now().Add(29 * time.Minute)),
	}
	ir := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: isvc.Namespace, Name: legacyIRName(isvc, workload.ComponentEngine)}, ir); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	ir.Status.InstanceStatuses[0].TargetRevision = target.Name
	ir.Status.InstanceStatuses[0].Operation = op.DeepCopy()
	if err := c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("seed the in-flight patch: %v", err)
	}
	// The patch has landed: the pod carries the target's metadata and
	// revision label, and its serving gate is off from the drain.
	patched := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), patched); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	patched.Annotations["release"] = "two"
	patched.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(target.Name)
	for i := range patched.Status.Conditions {
		if patched.Status.Conditions[i].Type == query.ServingConditionType {
			patched.Status.Conditions[i].Status = corev1.ConditionFalse
		}
	}
	if err := c.Update(context.Background(), patched); err != nil {
		t.Fatalf("relabel pod: %v", err)
	}
	if err := c.Status().Update(context.Background(), patched); err != nil {
		t.Fatalf("drain pod: %v", err)
	}

	in := legacyTestInput(isvc, c, workload.ComponentEngine)
	in.StuckPodGrace = time.Minute
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	rec := record.NewFakeRecorder(16)
	deps := workload.Deps{Client: c, Recorder: rec}

	done, err := UpdateWithPods(context.Background(), deps, in, plan, plan.Instances[0], target, spec, []*corev1.Pod{patched})
	if err != nil {
		t.Fatalf("UpdateWithPods: %v", err)
	}
	if done {
		t.Fatal("the roll must stay in flight while the replacement comes up")
	}
	s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if s.Phase != v1beta1.OMENativeInstanceUpdating || s.Operation == nil || s.Operation.Step != workload.UpdateStepDrain {
		t.Fatalf("row = phase %q op %+v, want Updating on the Drain step", s.Phase, s.Operation)
	}
	if s.Operation.ID != op.ID {
		t.Errorf("Operation.ID: got %q want %q (same attempt)", s.Operation.ID, op.ID)
	}
	if s.Operation.Deadline.Unix() != op.Deadline.Unix() {
		t.Errorf("Operation.Deadline: got %v want %v (same attempt)", s.Operation.Deadline, op.Deadline)
	}
	if s.Operation.Strategy != string(v1beta1.UpdateStrategyRecreatePod) {
		t.Errorf("Operation.Strategy: got %q want %q (the mechanism it re-resolved to)", s.Operation.Strategy, v1beta1.UpdateStrategyRecreatePod)
	}
	if s.Incarnation != 2 {
		t.Errorf("Incarnation: got %d want 2 (the recreate's new materialization)", s.Incarnation)
	}
	live := &corev1.Pod{}
	if gerr := c.Get(context.Background(), client.ObjectKeyFromObject(pod), live); !apierrors.IsNotFound(gerr) {
		t.Errorf("the dark pod must be deleted for its replacement; get = %v", gerr)
	}
	if !strings.Contains(strings.Join(drainRecorder(rec), "\n"), string(workload.EventReasonInPlaceUpdateNotPossible)) {
		t.Errorf("the re-resolution must be announced")
	}
}

// TestUpdateWithPods_InPlaceStepOverAnUnreadyPodKeepsPatching pins the
// edges of the fallback: a step that replaces a container keeps the patch,
// because the kubelet's restart with the new image is what the row waits
// on; a pod unready for less than the grace keeps it, because its wait may
// still resolve; no grace configured never reads a pod dark; and
// InPlaceOnly keeps the patch under its promise never to rebuild.
//
// Cells: instance/Update/InPlace/pod.containersNotReady[source]/before, instance/Ready/spec.revision/boundary@T-ready-inplace
func TestUpdateWithPods_InPlaceStepOverAnUnreadyPodKeepsPatching(t *testing.T) {
	cases := []struct {
		name       string
		target     *corev1.PodSpec
		unreadyFor time.Duration
		grace      time.Duration
		strategy   workload.UpdateStrategyType
	}{
		{"the step replaces a container", legacyTargetSpecImage("example.com/app:v2"), 2 * time.Minute, time.Minute, workload.UpdateStrategyInPlaceIfPossible},
		{"the pod is inside its grace", legacyTargetSpecImage("example.com/app:v1"), 10 * time.Second, time.Minute, workload.UpdateStrategyInPlaceIfPossible},
		{"no grace is configured", legacyTargetSpecImage("example.com/app:v1"), 2 * time.Minute, 0, workload.UpdateStrategyInPlaceIfPossible},
		{"InPlaceOnly never rebuilds", legacyTargetSpecImage("example.com/app:v1"), 2 * time.Minute, time.Minute, workload.UpdateStrategyInPlaceOnly},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc, pod, c, target := darkInPlaceFixture(t, tc.target, tc.unreadyFor)
			in := legacyTestInput(isvc, c, workload.ComponentEngine)
			in.StuckPodGrace = tc.grace
			plan := legacyComponentPlan(tc.strategy, nil)
			deps := workload.Deps{Client: c, Recorder: record.NewFakeRecorder(16)}
			if _, err := UpdateWithPods(context.Background(), deps, in, plan, plan.Instances[0], target, tc.target, []*corev1.Pod{pod}); err != nil {
				t.Fatalf("UpdateWithPods: %v", err)
			}
			s := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
			if s.Phase != v1beta1.OMENativeInstanceUpdating || s.Operation == nil || s.Operation.Step != workload.UpdateStepInPlace {
				t.Fatalf("row = phase %q op %+v, want Updating on the InPlace step", s.Phase, s.Operation)
			}
			if s.Incarnation != 1 {
				t.Errorf("Incarnation: got %d want 1 (the patch keeps the materialization)", s.Incarnation)
			}
			if gerr := c.Get(context.Background(), client.ObjectKeyFromObject(pod), &corev1.Pod{}); gerr != nil {
				t.Errorf("the pod must stay for the patch: %v", gerr)
			}
		})
	}
}

// TestUpdateInPlace_ExpiredExpectationsReleaseThePass: the in-place step
// seeds a delete expectation when it recycles a terminal pod, and an empty
// pod set counts as evidence only once that delete has been observed; an
// unobserved one holds the pass. The expectation is not held forever: past
// its TTL the cache reads as satisfied, the next pass reads the pod set
// afresh, and a set that is empty re-resolves the roll to recreate on the
// same operation and renders the replacement.
//
// Cells: instance/Update/InPlace/timer.expectationsTTL/before
func TestUpdateInPlace_ExpiredExpectationsReleaseThePass(t *testing.T) {
	seed := func(t *testing.T) (*nonSurgeFixture, *workload.Expectations, *clocktesting.FakeClock) {
		t.Helper()
		f := inPlaceInFlightFixture(t)
		// The recycle's delete landed - the pod is gone from the apiserver -
		// but the watch event confirming it never arrived.
		if err := f.c.Delete(context.Background(), f.pod); err != nil {
			t.Fatalf("remove the recycled pod: %v", err)
		}
		fc := clocktesting.NewFakeClock(time.Now())
		exp := workload.NewExpectationsWithClock(fc)
		exp.ExpectDeletes(f.isvc.Namespace, f.isvc.Name, workload.ComponentEngine, 0, 1)
		return f, exp, fc
	}
	run := func(t *testing.T, f *nonSurgeFixture, exp *workload.Expectations) (bool, v1beta1.OMENativeInstanceStatus, int) {
		t.Helper()
		in := f.input()
		plan := legacyComponentPlan(f.strategy, nil)
		deps := workload.Deps{Client: f.c, Recorder: record.NewFakeRecorder(32), Expectations: exp}
		done, err := UpdateWithPods(context.Background(), deps, in, plan, plan.Instances[0], f.targetCR, f.targetSpec, nil)
		if err != nil {
			t.Fatalf("UpdateWithPods: %v", err)
		}
		pods := &corev1.PodList{}
		if err := f.c.List(context.Background(), pods, client.InNamespace(f.isvc.Namespace)); err != nil {
			t.Fatalf("list pods: %v", err)
		}
		return done, legacyInstanceStatusesOnIR(f.c, f.isvc, workload.ComponentEngine)[0], len(pods.Items)
	}

	t.Run("an outstanding delete holds the pass", func(t *testing.T) {
		f, exp, _ := seed(t)
		done, s, pods := run(t, f, exp)
		if done || s.Operation == nil || s.Operation.Step != workload.UpdateStepInPlace || s.Incarnation != 1 {
			t.Errorf("row moved on an empty set with a delete still unobserved: done=%v op=%+v incarnation=%d", done, s.Operation, s.Incarnation)
		}
		if pods != 0 {
			t.Errorf("pods: got %d want none created while the delete is unobserved", pods)
		}
	})

	t.Run("an expired delete lets the empty set re-resolve to recreate", func(t *testing.T) {
		f, exp, fc := seed(t)
		fc.Step(3 * time.Minute)
		done, s, pods := run(t, f, exp)
		if done || s.Operation == nil || s.Operation.Step != workload.UpdateStepDrain || s.Incarnation != 2 {
			t.Errorf("row: got done=%v op=%+v generation=%d want the recreate recorded at the next generation", done, s.Operation, s.Incarnation)
		}
		if pods != 1 {
			t.Errorf("pods: got %d want the replacement rendered at the target revision", pods)
		}
	})
}

// podWriteRecord is one write a pass made to a pod, with the pod as the
// apiserver stored it once the write landed.
type podWriteRecord struct {
	kind string
	pod  *corev1.Pod
}

// podWriteRecorder intercepts every pod write and reads the pod back after
// each one. Once stopAfter answers true the process counts as stopped at
// that write, and every later pod write fails as it does at a shutdown.
type podWriteRecorder struct {
	writes    []podWriteRecord
	stopAfter func(stored *corev1.Pod) bool
	stopped   bool
}

func (r *podWriteRecorder) record(ctx context.Context, reader client.Reader, obj client.Object, kind string) error {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}
	stored := &corev1.Pod{}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(pod), stored); err != nil {
		return err
	}
	r.writes = append(r.writes, podWriteRecord{kind: kind, pod: stored})
	if r.stopAfter != nil && r.stopAfter(stored) {
		r.stopped = true
	}
	return nil
}

func (r *podWriteRecorder) refused(obj client.Object) error {
	if _, ok := obj.(*corev1.Pod); ok && r.stopped {
		return context.Canceled
	}
	return nil
}

func (r *podWriteRecorder) funcs() interceptor.Funcs {
	return interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if err := r.refused(obj); err != nil {
				return err
			}
			if err := cl.Patch(ctx, obj, patch, opts...); err != nil {
				return err
			}
			return r.record(ctx, cl, obj, "patch")
		},
		SubResourcePatch: func(ctx context.Context, cl client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if err := r.refused(obj); err != nil {
				return err
			}
			if err := cl.SubResource(subResource).Patch(ctx, obj, patch, opts...); err != nil {
				return err
			}
			return r.record(ctx, cl, obj, subResource+"-patch")
		},
	}
}

// revisionTemplate is what a revision asks a pod to run, as far as the
// in-place patch moves it: the image of the single container and the
// template annotations.
type revisionTemplate struct {
	image       string
	annotations map[string]string
}

// podLabelMatchesTemplate reports whether the pod runs the template of the
// revision its revision-hash label names, with the reason when it does not.
// A label naming no known revision is not judged.
func podLabelMatchesTemplate(pod *corev1.Pod, templates map[string]revisionTemplate) (bool, string) {
	hash := pod.Labels[query.LabelRevisionHash]
	want, known := templates[hash]
	if !known {
		return true, ""
	}
	if got := pod.Spec.Containers[0].Image; got != want.image {
		return false, fmt.Sprintf("label %s names image %s, the pod runs %s", hash, want.image, got)
	}
	for key, value := range want.annotations {
		if got := pod.Annotations[key]; got != value {
			return false, fmt.Sprintf("label %s names annotation %s=%s, the pod carries %q", hash, key, value, got)
		}
	}
	return true, ""
}

// TestUpdateInPlace_TemplatePatchCarriesTheRevisionLabel: the write that
// moves a pod onto the target template moves its revision label with it, so
// a manager stopped right after that write leaves no mislabelled pod behind.
//
// Cells: instance/Update/InPlace/ctrl.crash/before, instance/Update/InPlace/pod.containersReady[source]/boundary@T-inplace-ready
func TestUpdateInPlace_TemplatePatchCarriesTheRevisionLabel(t *testing.T) {
	cases := []struct {
		name                      string
		runningImage, targetImage string
		runningMeta, targetMeta   *metav1.ObjectMeta
	}{
		{
			name:         "image change",
			runningImage: "example.com/app:v1",
			targetImage:  "example.com/app:v2",
		},
		{
			name:         "annotation-only change",
			runningImage: "example.com/app:v1",
			targetImage:  "example.com/app:v1",
			runningMeta:  &metav1.ObjectMeta{Annotations: map[string]string{"example.com/release": "one"}},
			targetMeta:   &metav1.ObjectMeta{Annotations: map[string]string{"example.com/release": "two"}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			legacyResetExpectations(t)
			isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
			pod := legacyRunningPodAtRevision(isvc, 0, 1, tc.runningImage)
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Image: tc.runningImage}}
			if tc.runningMeta != nil {
				pod.Annotations = map[string]string{}
				for k, v := range tc.runningMeta.Annotations {
					pod.Annotations[k] = v
				}
			}
			templateMoved := func(stored *corev1.Pod) bool {
				if stored.Spec.Containers[0].Image != tc.runningImage {
					return true
				}
				for key, value := range stored.Annotations {
					if key == constants.InferenceServiceInPlaceImageTransitionAnnotationKey {
						continue
					}
					if tc.runningMeta == nil || tc.runningMeta.Annotations[key] != value {
						return true
					}
				}
				return false
			}
			rec := &podWriteRecorder{stopAfter: templateMoved}
			c := legacyNewFakeClientWithInterceptors(t, rec.funcs(), isvc, ir, pod)
			legacySeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage(tc.runningImage), tc.runningMeta)
			running := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0].RunningRevision
			legacyStampPodRevisionHash(t, c, pod, running)
			targetSpec := legacyTargetSpecImage(tc.targetImage)
			target := legacyEnsureTargetCRWithMeta(t, c, isvc, targetSpec, tc.targetMeta)
			templates := map[string]revisionTemplate{
				query.RevisionHashFromControllerRevisionName(running): {image: tc.runningImage, annotations: annotationsOf(tc.runningMeta)},
				query.RevisionOf(target).Hash():                       {image: tc.targetImage, annotations: annotationsOf(tc.targetMeta)},
			}
			markNotReady := false
			plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
				&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: &markNotReady})

			var passErr error
			for pass := 1; pass <= 3 && !rec.stopped; pass++ {
				_, passErr = Update(context.Background(), legacyTestDeps(c), legacyTestInput(isvc, c, workload.ComponentEngine), plan, plan.Instances[0], target, targetSpec)
			}
			if !rec.stopped {
				t.Fatalf("no write moved the pod onto the target template within 3 passes (last error: %v); writes: %d", passErr, len(rec.writes))
			}
			stored := &corev1.Pod{}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), stored); err != nil {
				t.Fatalf("get pod: %v", err)
			}
			if got, want := stored.Labels[query.LabelRevisionHash], query.RevisionOf(target).Hash(); got != want {
				t.Fatalf("after the write that moved the pod onto the target template the manager stopped; the pod carries revision label %q and runs the target template, want label %q in the same write: the old revision's routing Service would select this pod until the next leader's first pass (pass error: %v)", got, want, passErr)
			}
			for i, write := range rec.writes {
				if ok, why := podLabelMatchesTemplate(write.pod, templates); !ok {
					t.Errorf("write %d (%s) left the pod's label and template apart: %s", i+1, write.kind, why)
				}
			}

			// The restarted manager's pass finds nothing to relabel and
			// finishes the patch as any in-place patch: no write of it
			// leaves the label and the template apart either.
			rec.stopped, rec.stopAfter = false, nil
			before := len(rec.writes)
			if _, err := Update(context.Background(), legacyTestDeps(c), legacyTestInput(isvc, c, workload.ComponentEngine), plan, plan.Instances[0], target, targetSpec); err != nil {
				t.Fatalf("the pass after the restart: %v", err)
			}
			for i, write := range rec.writes[before:] {
				if ok, why := podLabelMatchesTemplate(write.pod, templates); !ok {
					t.Errorf("write %d of the pass after the restart (%s) left the pod's label and template apart: %s", i+1, write.kind, why)
				}
			}
		})
	}
}

func annotationsOf(meta *metav1.ObjectMeta) map[string]string {
	if meta == nil {
		return nil
	}
	return meta.Annotations
}

// TestUpdateInPlace_HalfPatchedPodIsRelabelledBeforeAnythingElse: a pod
// running the target template under the previous revision's label is
// relabelled by the first write of the next pass, ahead of any drain.
//
// Cells: instance/Update/InPlace/ctrl.crash/before, instance/Update/InPlace/pod.servingOn[source]/before
func TestUpdateInPlace_HalfPatchedPodIsRelabelledBeforeAnythingElse(t *testing.T) {
	legacyResetExpectations(t)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	targetSpec := legacyTargetSpecImage("example.com/app:v2")
	pod := legacyRunningPodAtRevision(isvc, 0, 1, "example.com/app:v2")
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Image: "example.com/app:v2", ContainerID: "containerd://target"}}
	marker, err := json.Marshal(&inPlaceImageTransition{TargetImages: map[string]string{"main": "example.com/app:v2"}, RestartCounts: map[string]int32{"main": 0}})
	if err != nil {
		t.Fatalf("marshal marker: %v", err)
	}
	pod.Annotations = map[string]string{constants.InferenceServiceInPlaceImageTransitionAnnotationKey: string(marker)}
	rec := &podWriteRecorder{}
	c := legacyNewFakeClientWithInterceptors(t, rec.funcs(), isvc, ir, pod)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, legacyTargetSpecImage("example.com/app:v1"))
	running := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0].RunningRevision
	legacyStampPodRevisionHash(t, c, pod, running)
	target := legacyEnsureTargetCR(t, c, isvc, targetSpec)
	targetHash := query.RevisionOf(target).Hash()

	// The attempt as the stopped manager left it on the row.
	live := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), live); err != nil {
		t.Fatalf("re-read IR: %v", err)
	}
	live.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	live.Status.InstanceStatuses[0].TargetRevision = target.Name
	live.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		ID:             "update-0-1",
		Type:           v1beta1.InstanceOperationUpdate,
		Step:           workload.UpdateStepInPlace,
		TargetRevision: target.Name,
		Strategy:       string(v1beta1.UpdateStrategyInPlaceIfPossible),
		StartedAt:      metav1.NewTime(time.Now().Add(-time.Minute)),
		LastProgressAt: metav1.NewTime(time.Now().Add(-time.Minute)),
		Deadline:       metav1.NewTime(time.Now().Add(29 * time.Minute)),
	}
	if err := c.Status().Update(context.Background(), live); err != nil {
		t.Fatalf("seed the in-flight attempt: %v", err)
	}
	// The pod is in rotation under the previous revision's routing
	// Service, so a drain would have to wait for its endpoint to leave.
	previousService := query.PerRevisionServiceName(isvc.Name, workload.ComponentEngine, query.RevisionHashFromControllerRevisionName(running))
	if err := c.Create(context.Background(), legacySliceWithEndpoint(isvc.Namespace, "engine-previous", previousService, pod, true)); err != nil {
		t.Fatalf("seed the previous revision's EndpointSlice: %v", err)
	}
	markNotReady := true
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: &markNotReady})

	done, err := Update(context.Background(), legacyTestDeps(c), legacyTestInput(isvc, c, workload.ComponentEngine), plan, plan.Instances[0], target, targetSpec)
	if err != nil {
		t.Fatalf("the pass after the restart: %v", err)
	}
	if len(rec.writes) == 0 {
		t.Fatal("the pass after the restart wrote nothing to the half-patched pod")
	}
	first := rec.writes[0]
	if got := first.pod.Labels[query.LabelRevisionHash]; first.kind != "patch" || got != targetHash {
		t.Fatalf("the first pod write of the pass after the restart was a %s that left revision label %q; want the label restamped to %q before any other write (the pod already runs the target template)", first.kind, got, targetHash)
	}
	stored := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), stored); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if !podreadiness.IsServing(stored) {
		t.Fatal("the pass drained a pod that already runs the target template; a relabelled pod has nothing left to drain for")
	}

	for pass := 2; pass <= 4 && !done; pass++ {
		if done, err = Update(context.Background(), legacyTestDeps(c), legacyTestInput(isvc, c, workload.ComponentEngine), plan, plan.Instances[0], target, targetSpec); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
	}
	if !done {
		t.Fatal("the relabelled pod did not promote within 4 passes")
	}
	final := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
	if final.Phase != v1beta1.OMENativeInstanceReady || final.RunningRevision != target.Name || final.Operation != nil {
		t.Fatalf("final status: %+v", final)
	}
}

func TestRunInPlacePhases_StopsAtTheFirstPhaseThatEndsThePass(t *testing.T) {
	var ran []string
	phase := func(name string, next bool, err error) inPlacePhase {
		return func(context.Context) (bool, error) {
			ran = append(ran, name)
			return next, err
		}
	}
	run := func(phases ...inPlacePhase) (done bool, order string, err error) {
		ran = nil
		done, err = runInPlacePhases(context.Background(), phases)
		return done, strings.Join(ran, ","), err
	}

	done, order, err := run(phase("first", true, nil), phase("second", true, nil))
	if err != nil || !done || order != "first,second" {
		t.Fatalf("every phase went on: done=%v err=%v ran=%q, want done=true err=nil ran=first,second", done, err, order)
	}
	done, order, err = run(phase("first", true, nil), phase("stops", false, nil), phase("never", true, nil))
	if err != nil || done || order != "first,stops" {
		t.Fatalf("a phase ended the pass: done=%v err=%v ran=%q, want done=false err=nil ran=first,stops", done, err, order)
	}
	patchFailed := errors.New("patch pod onto the target revision")
	done, order, err = run(phase("fails", true, patchFailed), phase("never", true, nil))
	if !errors.Is(err, patchFailed) || done || order != "fails" {
		t.Fatalf("a phase failed: done=%v err=%v ran=%q, want done=false the phase's error ran=fails", done, err, order)
	}
}

// TestUpdateInPlace_RevertBeforeTheForwardPatchIsRecordedRemovesItsAnnotation:
// a pod patched in place onto version 2, whose template carries an
// annotation version 1 does not, is reverted to version 1 while the row
// still names version 1 as the running revision. Once the pod's image and
// revision label are back on version 1 it carries none of version 2's
// template annotations: a runtime that reads its configuration from pod
// annotations would otherwise run version 2's under version 1's name.
//
// Cells: instance/Update/InPlace/spec.rollbackTarget[set]/before, instance/Update/InPlace/spec.revision/before
func TestUpdateInPlace_RevertBeforeTheForwardPatchIsRecordedRemovesItsAnnotation(t *testing.T) {
	legacyResetExpectations(t)
	const (
		imageOne      = "example.com/app:v1"
		imageTwo      = "example.com/app:v2"
		annotationKey = "example.com/release"
	)
	isvc, ir := legacyISVCReadyAtIncarnation("llama-70b", "prod", 1)
	pod := legacyRunningPodAtRevision(isvc, 0, 1, imageOne)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Image: imageOne, ContainerID: "containerd://one"}}
	c := legacyNewFakeClient(t, isvc, ir, pod)
	specOne := legacyTargetSpecImage(imageOne)
	legacySeedRunningRevision(t, c, isvc, workload.ComponentEngine, 0, specOne)
	versionOne := legacyEnsureTargetCR(t, c, isvc, specOne)
	if running := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0].RunningRevision; running != versionOne.Name {
		t.Fatalf("version 1 revision %q is not the recorded running revision %q", versionOne.Name, running)
	}
	hashOne := query.RevisionOf(versionOne).Hash()
	labelled := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), labelled); err != nil {
		t.Fatalf("get pod to label it with version 1: %v", err)
	}
	labelled.Labels[query.LabelRevisionHash] = hashOne
	if err := c.Update(context.Background(), labelled); err != nil {
		t.Fatalf("label the pod with version 1: %v", err)
	}
	specTwo := legacyTargetSpecImage(imageTwo)
	versionTwo := legacyEnsureTargetCRWithMeta(t, c, isvc, specTwo,
		&metav1.ObjectMeta{Annotations: map[string]string{annotationKey: "two"}})
	hashTwo := query.RevisionOf(versionTwo).Hash()
	markNotReady := false
	plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible,
		&workload.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: &markNotReady})
	run := func(target *appsv1.ControllerRevision, spec *corev1.PodSpec) bool {
		t.Helper()
		done, err := Update(context.Background(), legacyTestDeps(c), legacyTestInput(isvc, c, workload.ComponentEngine), plan, plan.Instances[0], target, spec)
		if err != nil {
			t.Fatalf("Update toward %s: %v", target.Name, err)
		}
		return done
	}
	getPod := func() *corev1.Pod {
		t.Helper()
		got := &corev1.Pod{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
			t.Fatalf("get pod: %v", err)
		}
		return got
	}

	// Forward: the patch onto version 2 lands on the pod, but the kubelet
	// keeps reporting the version 1 image, so the row never records it.
	forward := getPod()
	for pass := 1; pass <= 3 && forward.Spec.Containers[0].Image != imageTwo; pass++ {
		if run(versionTwo, specTwo) {
			t.Fatalf("forward pass %d promoted version 2 although the kubelet still reports %s", pass, imageOne)
		}
		forward = getPod()
	}
	if forward.Spec.Containers[0].Image != imageTwo || forward.Labels[query.LabelRevisionHash] != hashTwo || forward.Annotations[annotationKey] != "two" {
		t.Fatalf("the forward patch did not land within 3 passes: image %s, label %s, annotations %v",
			forward.Spec.Containers[0].Image, forward.Labels[query.LabelRevisionHash], forward.Annotations)
	}
	if row := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]; row.Phase != v1beta1.OMENativeInstanceUpdating || row.RunningRevision != versionOne.Name {
		t.Fatalf("the row recorded the forward patch before the revert: %+v", row)
	}

	// Revert to version 1 while the row still names version 1 as running.
	done := false
	for pass := 1; pass <= 5 && !done; pass++ {
		done = run(versionOne, specOne)
		got := getPod()
		if got.Spec.Containers[0].Image != imageOne || got.Labels[query.LabelRevisionHash] != hashOne {
			continue
		}
		if value, present := got.Annotations[annotationKey]; present {
			t.Fatalf("revert pass %d: the pod is back on version 1 (image %s, label %s) but still carries version 2's template annotation %s=%s",
				pass, imageOne, hashOne, annotationKey, value)
		}
	}
	if !done {
		t.Fatal("the revert to version 1 did not promote within 5 passes")
	}
	if final := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]; final.Phase != v1beta1.OMENativeInstanceReady || final.RunningRevision != versionOne.Name || final.Operation != nil {
		t.Fatalf("final status: %+v", final)
	}
	if value, present := getPod().Annotations[annotationKey]; present {
		t.Fatalf("the pod is Ready on version 1 and still carries version 2's template annotation %s=%s", annotationKey, value)
	}
}

// pairingRevision stores a ControllerRevision of the given name whose
// payload records spec under the given pairing protocol, the shape the
// adapter mints for a prefill or decoder of a service whose rollout names
// one.
func pairingRevision(t *testing.T, c client.Client, isvc *v1beta1.InferenceService, name, protocol string, spec *corev1.PodSpec) *appsv1.ControllerRevision {
	t.Helper()
	raw, err := json.Marshal(revision.DataPayload{PodSpec: spec, PairingProtocol: &protocol})
	if err != nil {
		t.Fatalf("marshal revision payload: %v", err)
	}
	cr := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: isvc.Namespace},
		Data:       runtime.RawExtension{Raw: raw},
	}
	if err := c.Create(context.Background(), cr); err != nil {
		t.Fatalf("create ControllerRevision %s: %v", name, err)
	}
	return cr
}

// A pairing-protocol change patches a prefill in place. The coordination
// gate admits the patch once a decoder serves the new protocol, the pod is
// relabelled onto it and serves beside that decoder, and the promote lands
// on a later pass. When the spec names another protocol before that pass,
// the attempt finishes on the revision the gate admitted and the Instance
// rolls toward the newer protocol from there, through the gate again: a
// pod moved straight to the newer protocol would serve beside no decoder
// of it (on a one-by-one service, until the decoder's next replacement
// serves). The same holds for a change taken back to the
// first protocol. A retarget that keeps the protocol, and one over a pod
// out of rotation, follow the target as every retarget does.
//
// Cells: instance/Update/InPlace/spec.revision/before, instance/Update/InPlace/spec.revision/boundary@T-inplace-ready
func TestUpdateWithPods_InPlaceRetargetAcrossPairingProtocolsFinishesOnTheAdmittedRevision(t *testing.T) {
	const running, admitted = "llama-70b-engine-v1hash", "llama-70b-engine-v2hash"
	spec := legacyTargetSpecImage("test:v1")
	cases := []struct {
		name string
		// target is the roll target of the pass, minted by the case.
		target func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) (*appsv1.ControllerRevision, *corev1.PodSpec)
		// serving is whether the pod relabelled onto the admitted revision
		// is in rotation when the pass runs.
		serving bool
		// keepsAdmitted is whether the attempt finishes on the admitted
		// revision; else it follows the target.
		keepsAdmitted bool
	}{
		{
			name: "a third protocol",
			target: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) (*appsv1.ControllerRevision, *corev1.PodSpec) {
				return pairingRevision(t, c, isvc, "llama-70b-engine-v3hash", "pair-v3", spec), spec
			},
			serving:       true,
			keepsAdmitted: true,
		},
		{
			name: "back to the first protocol",
			target: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) (*appsv1.ControllerRevision, *corev1.PodSpec) {
				cr := &appsv1.ControllerRevision{}
				if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: running}, cr); err != nil {
					t.Fatalf("get the running revision: %v", err)
				}
				return cr, spec
			},
			serving:       true,
			keepsAdmitted: true,
		},
		{
			name: "a new image under the same protocol",
			target: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) (*appsv1.ControllerRevision, *corev1.PodSpec) {
				newer := legacyTargetSpecImage("test:v2")
				return pairingRevision(t, c, isvc, "llama-70b-engine-v3hash", "pair-v2", newer), newer
			},
			serving: true,
		},
		{
			name: "a third protocol over a pod out of rotation",
			target: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) (*appsv1.ControllerRevision, *corev1.PodSpec) {
				return pairingRevision(t, c, isvc, "llama-70b-engine-v3hash", "pair-v3", spec), spec
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			legacyResetExpectations(t)
			isvc, ir := fixture.ServiceWithReadyInstance("llama-70b", "prod", 1)
			isvc.Spec.Engine.ComponentExtensionSpec.Lifecycle = &v1beta1.LifecycleSpec{
				UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyInPlaceIfPossible},
			}
			// The attempt the gate admitted: opened on the pair-v2 revision,
			// its pod already relabelled onto it.
			row := &ir.Status.InstanceStatuses[0]
			row.Phase = v1beta1.OMENativeInstanceUpdating
			row.RunningRevision, row.TargetRevision = running, admitted
			row.PodCount, row.ServingPodCount = 1, 1
			row.Operation = &v1beta1.InstanceOperation{
				ID:             "update-0-1",
				Type:           v1beta1.InstanceOperationUpdate,
				Step:           workload.UpdateStepInPlace,
				TargetRevision: admitted,
				Strategy:       string(v1beta1.UpdateStrategyInPlaceIfPossible),
				StartedAt:      metav1.NewTime(time.Now().Add(-time.Minute)),
				LastProgressAt: metav1.NewTime(time.Now().Add(-time.Minute)),
				Deadline:       metav1.NewTime(time.Now().Add(29 * time.Minute)),
			}
			pod := legacyRunningPodAtRevision(isvc, 0, 1, "test:v1")
			pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(admitted)
			pod.Labels[query.LabelPairingProtocol] = "pair-v2"
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Image: "test:v1", Ready: true}}
			if !tc.serving {
				for i := range pod.Status.Conditions {
					if pod.Status.Conditions[i].Type == query.ServingConditionType || pod.Status.Conditions[i].Type == corev1.PodReady {
						pod.Status.Conditions[i].Status = corev1.ConditionFalse
					}
				}
			}
			c := legacyNewFakeClient(t, isvc, ir, pod)
			pairingRevision(t, c, isvc, running, "pair-v1", spec)
			pairingRevision(t, c, isvc, admitted, "pair-v2", spec)
			target, targetSpec := tc.target(t, c, isvc)

			in := legacyTestInput(isvc, c, workload.ComponentEngine)
			in.ObservedState.UpdateRevision = target.Name
			rec := record.NewFakeRecorder(16)
			deps := legacyTestDeps(c)
			deps.Recorder = rec
			plan := legacyComponentPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
			done, err := UpdateWithPods(context.Background(), deps, in, plan, plan.Instances[0], target, targetSpec, []*corev1.Pod{pod})
			if err != nil {
				t.Fatalf("UpdateWithPods: %v", err)
			}
			if done {
				t.Fatalf("the roll toward %s is not done", target.Name)
			}

			stored := legacyInstanceStatusesOnIR(c, isvc, workload.ComponentEngine)[0]
			fresh := &corev1.Pod{}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), fresh); err != nil {
				t.Fatalf("get pod: %v", err)
			}
			var events []string
			for len(rec.Events) > 0 {
				events = append(events, <-rec.Events)
			}
			kept := false
			for _, e := range events {
				if strings.Contains(e, string(workload.EventReasonInPlaceKeptForPairing)) {
					kept = true
				}
			}
			if !tc.keepsAdmitted {
				if stored.Operation == nil || stored.Operation.TargetRevision != target.Name {
					t.Fatalf("the attempt must follow the target %s: row %+v", target.Name, stored)
				}
				if kept {
					t.Fatalf("no revision was kept for pairing: %v", events)
				}
				return
			}
			if stored.Phase != v1beta1.OMENativeInstanceReady || stored.RunningRevision != admitted || stored.Operation != nil {
				t.Fatalf("the attempt must finish on the admitted revision %s and promote: phase=%s running=%s operation=%+v",
					admitted, stored.Phase, stored.RunningRevision, stored.Operation)
			}
			if got := fresh.Labels[query.LabelPairingProtocol]; got != "pair-v2" {
				t.Fatalf("the pod must keep the protocol the gate admitted it onto, pair-v2, until the gate admits the next one: %q", got)
			}
			if got, want := fresh.Labels[query.LabelRevisionHash], query.RevisionHashFromControllerRevisionName(admitted); got != want {
				t.Fatalf("the pod must stay on the admitted revision %s: label %q", want, got)
			}
			if !kept {
				t.Fatalf("the pass must say why the Instance promotes onto a revision the spec no longer names: %v", events)
			}
		})
	}
}

// Patching a pod in place preserves the copy in the pod list.

func TestInPlacePatchesLeaveListedPodUnchanged(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "engine", Namespace: "ns", Labels: map[string]string{query.LabelRevisionHash: "v1"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "model", Image: "model:v1"}}},
	}
	c := fakeclient.New(t, fakeclient.WithObjects(pod))
	key := client.ObjectKeyFromObject(pod)
	annotation := constants.InferenceServiceInPlaceImageTransitionAnnotationKey
	read := func() *corev1.Pod {
		t.Helper()
		list := &corev1.PodList{}
		if err := c.List(t.Context(), list); err != nil || len(list.Items) != 1 {
			t.Fatalf("list pods: %v, got %d pods", err, len(list.Items))
		}
		return &list.Items[0]
	}
	check := func(before, listed *corev1.Pod) *corev1.Pod {
		t.Helper()
		if !reflect.DeepEqual(before, listed) {
			t.Errorf("patch changed the listed pod %s at version %s", key, before.ResourceVersion)
		}
		return read()
	}
	listed := read()
	before := listed.DeepCopy()
	if err := patchInPlaceImageTransition(t.Context(), c, listed, &inPlaceImageTransition{TargetImages: map[string]string{"model": "model:v2"}}); err != nil {
		t.Fatal(err)
	}
	listed = check(before, listed)
	if listed.Annotations[annotation] == "" {
		t.Fatal("the stored pod needs the image transition")
	}
	before = listed.DeepCopy()
	target := podTemplateChanges{revisionHash: "v2", spec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "model", Image: "model:v2"}}}}
	if issued, err := patchPodTemplate(t.Context(), c, listed, target); !issued || err != nil {
		t.Fatalf("patch onto v2: issued %t, error %v", issued, err)
	}
	listed = check(before, listed)
	if listed.Spec.Containers[0].Image != "model:v2" || listed.Labels[query.LabelRevisionHash] != "v2" {
		t.Fatal("the stored pod needs the requested image and revision")
	}
	before = listed.DeepCopy()
	if err := removeInPlaceImageTransition(t.Context(), c, listed); err != nil {
		t.Fatal(err)
	}
	if _, present := check(before, listed).Annotations[annotation]; present {
		t.Fatal("the stored pod still has the completed image transition")
	}
}

// A refused patch can still be waiting for admission when its endpoints change.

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

// An in-place update waits for traffic to drain according to live endpoints.

type drainPodShape struct {
	onTarget  bool
	noService bool
	endpoint  string
	secondPod bool
}

const (
	drainEndpointReady    = "ready"
	drainEndpointNotReady = "notready"
	drainEndpointAbsent   = "absent"
)

type drainWaitCase struct {
	name          string
	instanceIndex int32
	// drainFirst false is the strategy that patches without draining.
	drainFirst *bool
	pods       []drainPodShape
	// serviceMissing leaves the routed Service uncreated.
	serviceMissing bool
	failSlices     bool
	failService    bool
	// refused names the pod write Kubernetes denied.
	waiting bool
	refused string
	// lastFailurePod names the pod on the saved failure, "" for a
	// failure that names no pod, "none" for no saved failure.
	lastFailurePod string
	// The preceding step records which pod still needs admission and whether its write succeeded.
	refusedPod    string
	writeAccepted bool
	wantNext      bool
	wantReadError error
	wantLists     int
	// An empty wantWaiting means the pass clears the saved admission wait.
	wantWaiting string
}

const admissionWaitReason = workload.RejectionReasonAdmissionUnavailable

var drainWaitSkipCases = []drainWaitCase{
	{
		name:       "strategy without drain-first goes on without reading endpoints",
		drainFirst: ptr.To(false),
		pods:       []drainPodShape{{endpoint: drainEndpointReady}},
		wantNext:   true,
		wantLists:  0,
	},
	{
		name:      "pod already on the target revision is skipped",
		pods:      []drainPodShape{{onTarget: true, endpoint: drainEndpointReady}},
		wantNext:  true,
		wantLists: 0,
	},
	{
		name:      "pod with no routed service is skipped",
		pods:      []drainPodShape{{noService: true, endpoint: drainEndpointReady}},
		wantNext:  true,
		wantLists: 0,
	},
}

var drainWaitEndpointCases = []drainWaitCase{
	{
		name:      "pod whose endpoint left is drained and the pass goes on",
		pods:      []drainPodShape{{endpoint: drainEndpointNotReady}},
		wantNext:  true,
		wantLists: 1,
	},
	{
		name:      "pod with a ready endpoint holds the pass",
		pods:      []drainPodShape{{endpoint: drainEndpointReady}},
		wantNext:  false,
		wantLists: 1,
	},
	{
		name:      "service with no endpoints object holds the pass",
		pods:      []drainPodShape{{endpoint: drainEndpointAbsent}},
		wantNext:  false,
		wantLists: 1,
	},
	{
		name:           "missing service with no endpoints lets the pass go on",
		pods:           []drainPodShape{{endpoint: drainEndpointAbsent}},
		serviceMissing: true,
		wantNext:       true,
		wantLists:      1,
	},
	{
		name:          "failed live read ends the pass with an error",
		pods:          []drainPodShape{{endpoint: drainEndpointReady}},
		failSlices:    true,
		instanceIndex: 3,
		wantNext:      false,
		wantReadError: drainEndpointReadError,
		wantLists:     1,
	},
	{
		name:          "failed service lookup ends the pass with an error",
		pods:          []drainPodShape{{endpoint: drainEndpointAbsent}},
		failService:   true,
		instanceIndex: 7,
		wantNext:      false,
		wantReadError: drainServiceReadError,
		wantLists:     1,
	},
}

var drainWaitRefusedCases = []drainWaitCase{
	{
		name:           "refused delete write is released while the endpoint stays",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        deletePodWrite,
		lastFailurePod: "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "refused drain write is released while the endpoint stays",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        drainPodWrite,
		lastFailurePod: "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "refused template write is kept while the endpoint stays",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        templatePodWrite,
		lastFailurePod: "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    admissionWaitReason,
	},
}

var drainWaitEndpointRuleCases = []drainWaitCase{
	{
		name:           "wait no pod explains is kept while the endpoint stays",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		lastFailurePod: "none",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    admissionWaitReason,
	},
	{
		name:           "unaccepted write with the refused pod still present is kept",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		lastFailurePod: "pod",
		refusedPod:     "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    admissionWaitReason,
	},
	{
		name:           "accepted drain write releases the wait while the endpoint stays",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		lastFailurePod: "pod",
		refusedPod:     "pod",
		writeAccepted:  true,
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "unpublished endpoint without an accepted write is kept",
		pods:           []drainPodShape{{endpoint: drainEndpointAbsent}},
		waiting:        true,
		lastFailurePod: "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    admissionWaitReason,
	},
	{
		name:           "accepted drain write releases the wait while endpoints are unpublished",
		pods:           []drainPodShape{{endpoint: drainEndpointAbsent}},
		waiting:        true,
		lastFailurePod: "pod",
		writeAccepted:  true,
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "unknown refused write falls back to the endpoint rule",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        "AnotherWrite",
		lastFailurePod: "none",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    admissionWaitReason,
	},
	{
		name:           "refused drain write with the refused pod still present is released",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        drainPodWrite,
		lastFailurePod: "pod",
		refusedPod:     "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "refused delete write with the refused pod still present is released",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        deletePodWrite,
		lastFailurePod: "pod",
		refusedPod:     "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "published endpoint after the refused pod left releases the wait",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		lastFailurePod: "gone-pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
}

var drainWaitReadCountCases = []drainWaitCase{
	{
		name: "two pods on one service are each read live",
		pods: []drainPodShape{
			{endpoint: drainEndpointNotReady},
			{endpoint: drainEndpointNotReady, secondPod: true},
		},
		wantNext:  true,
		wantLists: 2,
	},
	{
		name: "first undrained pod ends the reads",
		pods: []drainPodShape{
			{endpoint: drainEndpointReady},
			{endpoint: drainEndpointNotReady, secondPod: true},
		},
		wantNext:  false,
		wantLists: 1,
	},
	{
		name: "on-target pod beside an undrained pod still waits",
		pods: []drainPodShape{
			{onTarget: true, endpoint: drainEndpointReady},
			{endpoint: drainEndpointReady, secondPod: true},
		},
		wantNext:  false,
		wantLists: 1,
	},
}

func TestInPlaceDrainReturnsWaitWriteError(test *testing.T) {
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "team-a", 1)
	pod := fixture.ServingPodWithImage(isvc, 0, 1, "test:v1")
	serviceName := query.RoutedServiceForPod(isvc.Name, workload.ComponentEngine, pod)
	endpoints := fixture.EndpointSliceForPod(isvc.Namespace, "endpoints", serviceName, pod, true)
	store := fixture.FakeClient(test, isvc, ir, pod, endpoints)
	template := fixture.PodSpecWithImage("test:v2")
	target := fixture.EnsureTargetRevision(test, store, isvc, template)
	scenario := drainWaitCase{waiting: true, lastFailurePod: "removed-pod"}
	seedDrainWaitRow(test, test.Context(), store, isvc, target.Name, scenario, pod.Name)
	input := fixture.ReconcileInput(isvc, store, workload.ComponentEngine)
	writeError := errors.New("replica status write refused")
	input.MutateInstance = func(context.Context, int32, func(*workload.InstanceStatus) bool) error {
		return writeError
	}
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	roll := newInPlaceRoll(fixture.Deps(store), input, plan, plan.Instances[0], target, template, []*corev1.Pod{pod})
	proceed, got := roll.waitForPodsToDrain(test.Context())
	if proceed || got != writeError {
		test.Fatalf("drain returned (%t, %v), want (false, %v)", proceed, got, writeError)
	}
}

func drainWaitCases() []drainWaitCase {
	cases := append([]drainWaitCase{}, drainWaitSkipCases...)
	cases = append(cases, drainWaitEndpointCases...)
	cases = append(cases, drainWaitRefusedCases...)
	cases = append(cases, drainWaitEndpointRuleCases...)
	return append(cases, drainWaitReadCountCases...)
}

func TestInPlaceWaitForPodsToDrain(test *testing.T) {
	for _, scenario := range drainWaitCases() {
		test.Run(scenario.name, func(test *testing.T) {
			checkDrainWait(test, scenario)
		})
	}
}

func checkDrainWait(test *testing.T, scenario drainWaitCase) {
	test.Helper()
	request := test.Context()
	fixture.ResetExpectations(test)
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "team-a", 1)
	ir.Status.InstanceStatuses[0].Index = scenario.instanceIndex
	template := fixture.PodSpecWithImage("test:v2")
	target := fixture.EnsureTargetRevision(test, fixture.FakeClient(test, isvc, ir), isvc, template)
	pods, serviceName := drainWaitPods(isvc, query.RevisionHashFromControllerRevisionName(target.Name), scenario.instanceIndex, scenario.pods)
	lists := 0
	store := fixture.FakeClientWithInterceptors(test, countDrainReads(scenario, &lists),
		drainWaitObjects(scenario, isvc, ir, pods, serviceName)...)
	seedDrainWaitRow(test, request, store, isvc, target.Name, scenario, pods[0].Name)
	input := fixture.ReconcileInput(isvc, store, workload.ComponentEngine)
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, &workload.InPlaceUpdateStrategy{
		MarkNotReadyDuringLifecycle: scenario.drainFirst,
	})
	plan.Instances[0].Index = scenario.instanceIndex
	if scenario.drainFirst == nil {
		plan.UpdateStrategy.InPlaceUpdateStrategy = nil
	}
	roll := newInPlaceRoll(fixture.Deps(store), input, plan, plan.Instances[0], target, template, pods)
	roll.refusedPod = drainWaitPodName(scenario.refusedPod, pods[0].Name)
	roll.drainWriteAccepted = scenario.writeAccepted
	next, failure := roll.waitForPodsToDrain(request)
	checkDrainReadError(test, failure, scenario.wantReadError, roll.inst.Index, pods[0], serviceName)
	checkDrainWaitOutcome(test, store, isvc, scenario, next, lists)
}

// Off-target pods with a routed Service share the running revision in these cases.
func drainWaitPods(isvc *v1beta1.InferenceService, targetHash string, index int32, shapes []drainPodShape) ([]*corev1.Pod, string) {
	pods := make([]*corev1.Pod, 0, len(shapes))
	var serviceName string
	for _, shape := range shapes {
		pod := fixture.ServingPodWithImage(isvc, index, 1, "test:v1")
		if shape.secondPod {
			pod.Name += "-next"
		}
		pod.UID = types.UID("uid-" + pod.Name)
		switch {
		case shape.onTarget:
			pod.Labels[query.LabelRevisionHash] = targetHash
		case shape.noService:
			delete(pod.Labels, query.LabelRevisionHash)
		}
		if serviceName == "" && !shape.onTarget && !shape.noService {
			serviceName = query.RoutedServiceForPod(isvc.Name, workload.ComponentEngine, pod)
		}
		pods = append(pods, pod)
	}
	return pods, serviceName
}

func drainWaitObjects(scenario drainWaitCase, isvc *v1beta1.InferenceService, ir client.Object, pods []*corev1.Pod, serviceName string) []client.Object {
	objects := []client.Object{isvc, ir}
	if serviceName != "" && !scenario.serviceMissing {
		objects = append(objects, &corev1.Service{ObjectMeta: metav1.ObjectMeta{
			Name: serviceName, Namespace: isvc.Namespace,
		}})
	}
	for position, shape := range scenario.pods {
		if shape.onTarget || shape.noService {
			continue
		}
		if shape.endpoint != drainEndpointReady && shape.endpoint != drainEndpointNotReady {
			continue
		}
		slice := fixture.EndpointSliceForPod(isvc.Namespace, "endpoints", serviceName, pods[position], shape.endpoint == drainEndpointReady)
		slice.Name = "endpoints-" + string(rune('a'+position))
		objects = append(objects, slice)
	}
	for _, pod := range pods {
		objects = append(objects, pod)
	}
	return objects
}

var (
	drainEndpointReadError = errors.New("endpoints store is down")
	drainServiceReadError  = errors.New("service store is down")
)

func countDrainReads(scenario drainWaitCase, lists *int) interceptor.Funcs {
	return interceptor.Funcs{
		List: func(request context.Context, store client.WithWatch, list client.ObjectList, options ...client.ListOption) error {
			if _, ok := list.(*discoveryv1.EndpointSliceList); ok {
				*lists++
				if scenario.failSlices {
					return drainEndpointReadError
				}
			}
			return store.List(request, list, options...)
		},
		Get: func(request context.Context, store client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
			if _, ok := object.(*corev1.Service); ok && scenario.failService {
				return drainServiceReadError
			}
			return store.Get(request, key, object, options...)
		},
	}
}

// drainWaitPodName resolves "pod" to the case's first pod.
func drainWaitPodName(want, first string) string {
	if want == "pod" {
		return first
	}
	return want
}

func seedDrainWaitRow(test *testing.T, request context.Context, store client.Client, isvc *v1beta1.InferenceService, targetName string, scenario drainWaitCase, firstPod string) {
	test.Helper()
	if !scenario.waiting {
		return
	}
	mutate := fixture.MutateInstanceOnReplica(store, isvc, workload.ComponentEngine)
	failure := mutate(request, scenario.instanceIndex, func(row *workload.InstanceStatus) bool {
		row.Operation = &workload.InstanceOperation{
			Step:           workload.UpdateStepInPlace,
			TargetRevision: targetName,
			Waiting:        workload.RejectionReasonAdmissionUnavailable,
		}
		if scenario.refused != "" {
			row.Conditions = []metav1.Condition{{
				Type:               workload.InPlacePodWriteRefused,
				Status:             metav1.ConditionTrue,
				Reason:             scenario.refused,
				LastTransitionTime: metav1.Now(),
			}}
		}
		if scenario.lastFailurePod != "none" {
			row.LastFailure = &workload.InstanceTermination{
				Reason:  workload.RejectionReasonAdmissionUnavailable,
				PodName: drainWaitPodName(scenario.lastFailurePod, firstPod),
			}
		}
		return true
	})
	if failure != nil {
		test.Fatal(failure)
	}
}

func checkDrainReadError(test *testing.T, got, cause error, index int32, pod *corev1.Pod, serviceName string) {
	test.Helper()
	if cause == nil {
		if got != nil {
			test.Fatalf("unexpected drain error: %v", got)
		}
		return
	}
	action := "list EndpointSlices for service"
	if cause == drainServiceReadError {
		action = "drainedWhenSliceListEmpty: get service"
	}
	want := fmt.Sprintf("check drain (instance=%d, pod=%s): %s %s/%s: %s",
		index, pod.Name, action, pod.Namespace, serviceName, cause)
	if !errors.Is(got, cause) || got.Error() != want {
		test.Fatalf("drain error = %v, want %q wrapping %v", got, want, cause)
	}
}

func checkDrainWaitOutcome(test *testing.T, store client.Client, isvc *v1beta1.InferenceService, scenario drainWaitCase, next bool, lists int) {
	test.Helper()
	if next != scenario.wantNext {
		test.Fatalf("next=%v, want %v", next, scenario.wantNext)
	}
	if lists != scenario.wantLists {
		test.Fatalf("live endpoint reads=%d, want %d", lists, scenario.wantLists)
	}
	if !scenario.waiting {
		return
	}
	rows := fixture.InstanceStatuses(store, isvc, workload.ComponentEngine)
	waiting := ""
	if rows[0].Operation != nil {
		waiting = rows[0].Operation.Waiting
	}
	if waiting != scenario.wantWaiting {
		test.Fatalf("saved wait=%q, want %q", waiting, scenario.wantWaiting)
	}
}

func TestInPlaceDrainUsesLiveEndpoints(test *testing.T) {
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "team-a", 1)
	first := fixture.ServingPodWithImage(isvc, 0, 1, "test:v1")
	second := first.DeepCopy()
	second.Name = query.PodName(isvc.Name, workload.ComponentEngine, 0, workload.RunnerDefault, 1)
	serviceName := query.RoutedServiceForPod(isvc.Name, workload.ComponentEngine, second)
	template := fixture.PodSpecWithImage("test:v2")
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	for _, liveReady := range []bool{true, false} {
		cached := fixture.EndpointSliceForPod(isvc.Namespace, "endpoints", serviceName, second, !liveReady)
		current := fixture.EndpointSliceForPod(isvc.Namespace, "endpoints", serviceName, second, liveReady)
		cache := fixture.FakeClient(test, isvc, ir, cached)
		dependencies := workload.Deps{Client: cache, APIReader: fixture.FakeClient(test, current)}
		target := fixture.EnsureTargetRevision(test, cache, isvc, template)
		input := fixture.ReconcileInput(isvc, cache, workload.ComponentEngine)
		roll := newInPlaceRoll(dependencies, input, plan, plan.Instances[0], target, template, []*corev1.Pod{first, second})
		proceed, failure := roll.waitForPodsToDrain(test.Context())
		if failure != nil || proceed != !liveReady {
			test.Fatalf("second live endpoint Ready=%t, drain returned (%t, %v), want (%t, nil)", liveReady, proceed, failure, !liveReady)
		}
	}
}

// An in-place update reads the failed pod's identity before deleting it.

func TestInPlaceDeleteNamesTheFailedPodFromTheLiveStatus(t *testing.T) {
	ctx := context.Background()
	fixture.ResetExpectations(t)
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "team-a", 1)
	active := surgePodAtOrdinal(isvc, 0, 1, 1, true, true)
	active.UID = "serving"
	extra := surgePodAtOrdinal(isvc, 0, 1, 0, false, false)
	extra.UID = "failed"
	var deleted string
	var options client.DeleteOptions
	c := fixture.FakeClientWithInterceptors(t, interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			deleted = obj.GetName()
			options.ApplyOptions(opts)
			return cl.Delete(ctx, obj, opts...)
		},
	}, isvc, ir, active, extra)
	spec := fixture.PodSpecWithImage("test:v1")
	fixture.SeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, spec, nil)
	target := fixture.EnsureTargetRevisionWithMeta(t, c, isvc, spec, &metav1.ObjectMeta{
		Annotations: map[string]string{"example.com/version": "3"},
	})
	input := fixture.ReconcileInput(isvc, c, workload.ComponentEngine)
	input.AbandonedReplacementGrace = 4 * time.Second
	if err := input.MutateInstance(ctx, 0, func(row *workload.InstanceStatus) bool {
		row.Phase = workload.InstancePhaseUpdating
		row.ActiveOrdinal = 1
		row.TargetRevision = target.Name
		row.Operation = &workload.InstanceOperation{
			Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepInPlace,
			TargetRevision: target.Name, Strategy: workload.UpdateStrategyInPlaceIfPossible,
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	// The failed pod already has the corrected label. Its name still identifies it.
	if err := c.Get(ctx, client.ObjectKeyFromObject(extra), extra); err != nil {
		t.Fatal(err)
	}
	extra.Labels[query.LabelRevisionHash] = query.RevisionOf(target).Hash()
	if err := c.Update(ctx, extra); err != nil {
		t.Fatal(err)
	}
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	if _, err := Update(ctx, fixture.Deps(c), input, plan, plan.Instances[0], target, spec); err != nil {
		t.Fatal(err)
	}
	if deleted != extra.Name {
		t.Fatalf("requested deletion of %q, want the failed pod %q", deleted, extra.Name)
	}
	pre := options.Preconditions
	if pre == nil || pre.UID == nil || *pre.UID != extra.UID || pre.ResourceVersion == nil || *pre.ResourceVersion != extra.ResourceVersion {
		t.Errorf("delete must match the UID and resource version of %s", extra.Name)
	}
	if options.GracePeriodSeconds == nil || *options.GracePeriodSeconds != int64(input.AbandonedReplacementGrace.Seconds()) {
		t.Errorf("delete of %s must use the configured grace for a pod that never served", extra.Name)
	}
}

// An in-place update keeps the replacement when it is the only serving pod.

func TestInPlaceUpdateKeepsTheOnlyServingReplacement(t *testing.T) {
	ctx := context.Background()
	roll := newLabelRoll(t, nil, nil, nil, &metav1.ObjectMeta{Annotations: map[string]string{"example.com/version": "3"}})
	source := roll.livePod(t)
	extra := source.DeepCopy()
	extra.Name = query.PodName(roll.isvc.Name, roll.plan.Component, 0, workload.RunnerDefault, 1)
	extra.ResourceVersion = ""
	extra.UID = "replacement"
	extra.Labels[query.LabelPodOrdinal] = "1"
	if err := roll.c.Create(ctx, extra); err != nil {
		t.Fatal(err)
	}
	source.Status.Conditions = nil
	if err := roll.c.Status().Update(ctx, source); err != nil {
		t.Fatal(err)
	}
	input := fixture.ReconcileInput(roll.isvc, roll.c, roll.plan.Component)
	if err := input.MutateInstance(ctx, 0, func(row *workload.InstanceStatus) bool {
		row.Phase = workload.InstancePhaseFailed
		return true
	}); err != nil {
		t.Fatal(err)
	}
	input = fixture.ReconcileInput(roll.isvc, roll.c, roll.plan.Component)
	if _, err := Update(ctx, fixture.Deps(roll.c), input, roll.plan, roll.plan.Instances[0], roll.target, roll.spec); err != nil {
		t.Fatal(err)
	}
	got := &corev1.Pod{}
	if err := roll.c.Get(ctx, client.ObjectKeyFromObject(extra), got); err != nil {
		t.Fatal(err)
	}
	if got.DeletionTimestamp != nil || !podreadiness.ReadyAndServing(got) {
		t.Errorf("the only Ready replacement %s left service during an update configured to keep serving", extra.Name)
	}
}

func TestInPlaceRelabelEndsWhenThePodIsDeletedDuringTheRetry(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "engine", Namespace: "test", UID: "selected",
			Labels: map[string]string{query.LabelRevisionHash: "v1"}},
		Spec: *fixture.PodSpecWithImage("model:v2"),
	}
	live := fake.NewClientBuilder().WithObjects(pod).Build()
	writes := 0
	race := interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			writes++
			current := &corev1.Pod{}
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), current))
			switch writes {
			case 1:
				current.Status.Message = "kubelet refreshed status"
				require.NoError(t, c.Status().Update(ctx, current))
			case 2:
				require.NoError(t, c.Delete(ctx, current))
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}
	roll := inPlaceRoll{
		pods: []*corev1.Pod{pod}, targetRevision: query.RevisionFromHash("v2"),
		deps:     workload.Deps{Client: interceptor.NewClient(live, race), APIReader: live},
		template: podTemplateChanges{spec: pod.Spec.DeepCopy(), revisionHash: "v2"},
	}
	next, err := roll.relabelPodsOnTargetTemplate(t.Context())
	require.Equal(t, 2, writes)
	require.True(t, apierrors.IsNotFound(live.Get(t.Context(), client.ObjectKeyFromObject(pod), &corev1.Pod{})))
	require.NoError(t, err)
	require.False(t, next)
}
