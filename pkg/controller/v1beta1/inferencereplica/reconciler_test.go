package inferencereplica

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	goruntime "runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/obsmetrics"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	workloadgang "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/gang"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/utils/testing/fleetfixture"
)

// TestReconcile_NotFound_NoError pins the early-return contract: an IR
// deleted between enqueue and reconcile must be a clean no-op (owner-ref
// cascade GC handles children).
func TestReconcile_NotFound_NoError(t *testing.T) {
	g := gomega.NewWithT(t)
	r, _ := newReconciler(t)
	key := types.NamespacedName{Name: "missing", Namespace: "default"}
	r.scaleDownSeriesCache = map[types.NamespacedName]scaleDownSeriesIdentity{
		key: {uid: "deleted-uid", namespace: key.Namespace, isvc: "deleted-isvc", component: "engine"},
	}
	obsmetrics.SetScaleDownActivePods(key.Namespace, "deleted-isvc", "engine", 5)
	obsmetrics.SetScaleDownDeferredInstances(key.Namespace, "deleted-isvc", "engine", 3)
	assertScaleDownGaugeSeries(t, true, key.Namespace, "deleted-isvc", "engine")
	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: key,
	})
	g.Expect(err).NotTo(gomega.HaveOccurred(),
		"deleted IR between enqueue and reconcile should be a no-op")
	g.Expect(result.Requeue).To(gomega.BeFalse())
	g.Expect(result.RequeueAfter).To(gomega.BeZero())
	assertScaleDownGaugeSeries(t, false, key.Namespace, "deleted-isvc", "engine")
	g.Expect(r.scaleDownSeriesCache).NotTo(gomega.HaveKey(key))
}

func TestScaleDownSeriesCacheReplacesIdentityAndSupportsConcurrentKeys(t *testing.T) {
	r := &Reconciler{}
	old := baselineIR("shared-name", "metric-identity", 1)
	old.Spec.ParentRef.Name = "old-parent"
	r.rememberScaleDownSeries(old)
	obsmetrics.SetScaleDownActivePods(old.Namespace, old.Spec.ParentRef.Name, string(old.Spec.Component), 7)
	obsmetrics.SetScaleDownDeferredInstances(old.Namespace, old.Spec.ParentRef.Name, string(old.Spec.Component), 3)
	assertScaleDownGaugeSeries(t, true, old.Namespace, old.Spec.ParentRef.Name, string(old.Spec.Component))

	replacement := old.DeepCopy()
	replacement.UID = "replacement-uid"
	replacement.Spec.ParentRef.Name = "new-parent"
	replacement.Spec.Component = v1beta1.DecoderComponent
	r.rememberScaleDownSeries(replacement)
	assertScaleDownGaugeSeries(t, false, old.Namespace, old.Spec.ParentRef.Name, string(old.Spec.Component))
	if got := r.scaleDownSeriesCache[client.ObjectKeyFromObject(replacement)]; got.uid != replacement.UID || got.isvc != replacement.Spec.ParentRef.Name || got.component != string(replacement.Spec.Component) {
		t.Fatalf("replacement metric identity = %+v", got)
	}

	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		ir := baselineIR(fmt.Sprintf("parallel-%d", i), "metric-parallel", 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.rememberScaleDownSeries(ir)
			r.deleteRememberedScaleDownSeries(client.ObjectKeyFromObject(ir))
		}()
	}
	wg.Wait()
	if len(r.scaleDownSeriesCache) != 1 {
		t.Fatalf("metric identity cache entries = %d, want only replacement", len(r.scaleDownSeriesCache))
	}
	r.deleteScaleDownSeries(replacement)
}

func TestApplyRollbackPayload_RecordedTopologyIsAuthoritative(t *testing.T) {
	stableTopology := "topology.example.com/stable"
	desired := workloadtypes.WorkloadDesiredSpec{TopologyKey: "topology.example.com/canary"}
	payload := &revision.DataPayload{TopologyKey: &stableTopology}

	r := &Reconciler{APIReader: podListFailingReader{}}
	if err := r.applyRollbackPayload(context.Background(), nil, &desired, payload, nil); err != nil {
		t.Fatalf("applyRollbackPayload: %v", err)
	}

	if desired.TopologyKey != stableTopology {
		t.Fatalf("recorded rollback topology: got %q want %q", desired.TopologyKey, stableTopology)
	}
}

func TestApplyRollbackPayload_LegacyTopologyRecovery(t *testing.T) {
	const stableTopology = "topology.example.com/stable"
	ir := baselineIR("llama-engine", "prod", 1)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-engine-stablehash"}}
	payload := &revision.DataPayload{
		PodSpec:       &corev1.PodSpec{Containers: []corev1.Container{{Name: "leader"}}},
		WorkerPodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker"}}},
	}
	worker := rollbackTopologyWorker(ir, "worker-0", "0", "stablehash", stableTopology)
	otherRevision := rollbackTopologyWorker(ir, "worker-canary", "1", "canaryhash", "topology.example.com/canary")
	r, _ := newReconciler(t, worker, otherRevision)
	// Recovery must still inspect the stable revision when the canary removed
	// topology; live stable workers prove the rollback target used this key.
	desired := workloadtypes.WorkloadDesiredSpec{}

	if err := r.applyRollbackPayload(context.Background(), ir, &desired, payload, target); err != nil {
		t.Fatalf("applyRollbackPayload: %v", err)
	}
	if desired.TopologyKey != stableTopology {
		t.Fatalf("recovered rollback topology: got %q want %q", desired.TopologyKey, stableTopology)
	}
}

func TestApplyRollbackPayload_LegacyTopologyWithoutEvidenceFailsClosed(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-engine-stablehash"}}
	payload := &revision.DataPayload{
		PodSpec:       &corev1.PodSpec{Containers: []corev1.Container{{Name: "leader"}}},
		WorkerPodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker"}}},
	}
	r, _ := newReconciler(t)
	desired := workloadtypes.WorkloadDesiredSpec{TopologyKey: "topology.example.com/current"}

	err := r.applyRollbackPayload(context.Background(), ir, &desired, payload, target)
	if err == nil || !strings.Contains(err.Error(), "no unambiguous OME-generated topology") {
		t.Fatalf("legacy rollback without live topology evidence: got %v", err)
	}
}

func TestApplyRollbackPayload_LegacyTopologyAmbiguityFailsClosed(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-engine-stablehash"}}
	payload := &revision.DataPayload{
		PodSpec:       &corev1.PodSpec{Containers: []corev1.Container{{Name: "leader"}}},
		WorkerPodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker"}}},
	}
	podA := rollbackTopologyWorker(ir, "worker-a", "0", "stablehash", "topology.example.com/a")
	podB := rollbackTopologyWorker(ir, "worker-b", "1", "stablehash", "topology.example.com/b")
	r, _ := newReconciler(t, podA, podB)
	desired := workloadtypes.WorkloadDesiredSpec{TopologyKey: "topology.example.com/current"}

	err := r.applyRollbackPayload(context.Background(), ir, &desired, payload, target)
	if err == nil || !strings.Contains(err.Error(), "conflicting OME-generated topology") {
		t.Fatalf("ambiguous legacy rollback topology: got %v", err)
	}
}

func TestApplyRollbackPayload_LegacyTopologyFreeDoesNotBlock(t *testing.T) {
	desired := workloadtypes.WorkloadDesiredSpec{}
	payload := &revision.DataPayload{
		PodSpec:       &corev1.PodSpec{Containers: []corev1.Container{{Name: "leader"}}},
		WorkerPodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "worker"}}},
	}
	r := &Reconciler{APIReader: podListFailingReader{}}

	if err := r.applyRollbackPayload(context.Background(), nil, &desired, payload, nil); err != nil {
		t.Fatalf("topology-free legacy rollback must not read pods or fail: %v", err)
	}
	if desired.TopologyKey != "" {
		t.Fatalf("TopologyKey: got %q want empty", desired.TopologyKey)
	}
}

func rollbackTopologyWorker(ir *v1beta1.InferenceReplica, name, index, revisionHash, topologyKey string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ir.Namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: ir.Spec.ParentRef.Name,
				constants.OMEComponentLabel:           string(ir.Spec.Component),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelRunner:                     string(v1beta1.RunnerNameWorker),
				query.LabelInstanceIdx:                index,
				query.LabelRevisionHash:               revisionHash,
			},
		},
		Spec: corev1.PodSpec{Affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				TopologyKey: topologyKey,
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
					constants.InferenceServicePodLabelKey: ir.Spec.ParentRef.Name,
					constants.OMEComponentLabel:           string(ir.Spec.Component),
					query.LabelInstanceIdx:                index,
					query.LabelRunner:                     string(v1beta1.RunnerNameLeader),
				}},
			}},
		}}},
	}
}

type podGroupListCountingReader struct {
	client.Reader
	lists int
}

func (r *podGroupListCountingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*schedulingv1alpha1.PodGroupList); ok {
		r.lists++
	}
	return r.Reader.List(ctx, list, opts...)
}

type firstStaleInferenceReplicaReader struct {
	client.Reader
	stale  *v1beta1.InferenceReplica
	served bool
}

func (r *firstStaleInferenceReplicaReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if target, ok := obj.(*v1beta1.InferenceReplica); ok && !r.served && key == client.ObjectKeyFromObject(r.stale) {
		r.served = true
		r.stale.DeepCopyInto(target)
		return nil
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

// TestReconcile_TerminatingPodGroupHoldsWithoutPods: a deterministic
// PodGroup name still occupied by an object being collected withholds
// that Instance's members and records the wait on its operation, so an
// operator sees why the gang has not started instead of a silent poll.
//
// Cells: instance/Create/CreatePods/gang.podGroup[Terminating]/before
func TestReconcile_TerminatingPodGroupHoldsWithoutPods(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "leader", Image: "test:v1"}}}}},
		{Name: v1beta1.RunnerNameWorker, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "test:v1"}}}}},
	}
	now := metav1.Now()
	pg := &schedulingv1alpha1.PodGroup{ObjectMeta: metav1.ObjectMeta{
		Name:              query.PodGroupName(ir.Spec.ParentRef.Name, workloadtypes.ComponentEngine, 0),
		Namespace:         ir.Namespace,
		UID:               "terminating-pg",
		DeletionTimestamp: &now,
		Finalizers:        []string{"example.com/hold"},
		OwnerReferences:   []metav1.OwnerReference{*metav1.NewControllerRef(ir, irGVK)},
	}}
	r, c := newReconciler(t, ir, pg)
	r.APIReader = c
	r.GangSchedulingAvailable = true

	// Two passes: the first commits the Create marker the hold is recorded
	// on, the second observes that marker and parks it.
	for pass := 0; pass < 2; pass++ {
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
			t.Fatalf("reconcile terminating PodGroup (pass %d): %v", pass, err)
		}
	}
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(ir.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Fatalf("created %d pods while their PodGroup name was terminating", len(pods.Items))
	}
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), got); err != nil {
		t.Fatalf("get InferenceReplica: %v", err)
	}
	if len(got.Status.InstanceStatuses) != 1 {
		t.Fatalf("instance statuses: got %d want 1", len(got.Status.InstanceStatuses))
	}
	op := got.Status.InstanceStatuses[0].Operation
	if op == nil || op.Waiting != workloadtypes.WaitingReasonPodGroupTerminating {
		t.Fatalf("Operation.Waiting: got %+v want %q", op, workloadtypes.WaitingReasonPodGroupTerminating)
	}
}

// heldRollIR is the Component the hold stories roll: two single-pod
// Instances under SurgeThenDrain with maxSurge 1. Instance 0 already runs
// the target revision, in the phase the story names, on a pod that is not
// Ready, so it holds the one surge slot; Instance 1 runs the prior
// revision on a Ready pod, in rotation or not as the story names, and its
// start is denied at the budget. The returned target is the revision name
// the reconciler derives for the spec.
func heldRollIR(t *testing.T, rolledPhase v1beta1.OMENativeInstancePhase, priorInRotation bool) (*v1beta1.InferenceReplica, []client.Object, string) {
	t.Helper()
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type:          v1beta1.UpdateStrategySurgeThenDrain,
			RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: ptr.To(intstr.FromInt32(1))},
		},
	}
	target := targetRevisionNameFor(t, ir)
	ir.Status.CurrentRevision = "llama-engine-prior"
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: rolledPhase, RunningRevision: target},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "llama-engine-prior"},
	}
	dark := podForIR(ir, 0, "default", 0, false, false)
	prior := podForIR(ir, 1, "default", 0, true, priorInRotation)
	objs := []client.Object{dark, prior}
	if priorInRotation {
		objs = append(objs, sliceForIRPod(ir, prior, true))
	}
	return ir, objs, target
}

// reconcileIR runs one pass and reads the InferenceReplica back.
func reconcileIR(t *testing.T, r *Reconciler, c client.Client, key client.ObjectKey, pass string) *v1beta1.InferenceReplica {
	t.Helper()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("%s: %v", pass, err)
	}
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), key, got); err != nil {
		t.Fatalf("%s: get InferenceReplica: %v", pass, err)
	}
	return got
}

// editIRSpec applies edit to the live spec, the way the operator's write
// lands between two passes.
func editIRSpec(t *testing.T, c client.Client, key client.ObjectKey, edit func(*v1beta1.InferenceReplicaSpec)) {
	t.Helper()
	live := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), key, live); err != nil {
		t.Fatalf("get InferenceReplica to edit its spec: %v", err)
	}
	edit(&live.Spec)
	if err := c.Update(context.Background(), live); err != nil {
		t.Fatalf("update InferenceReplica spec: %v", err)
	}
}

// sameRolloutHold reports whether got is want as written: Gate, Reason,
// Target and Since.
func sameRolloutHold(got, want *v1beta1.RolloutHold) bool {
	return got != nil && want != nil && got.Gate == want.Gate && got.Reason == want.Reason && got.Target == want.Target && got.Since.Equal(&want.Since)
}

// requireBudgetHoldNaming asserts the recorded hold is the Budget hold on
// target that names the Instance on the target revision that is not
// serving, and returns it.
func requireBudgetHoldNaming(t *testing.T, ir *v1beta1.InferenceReplica, target string, instance string) *v1beta1.RolloutHold {
	t.Helper()
	held := ir.Status.RolloutHold
	if held == nil || held.Gate != v1beta1.RolloutHoldGateBudget || held.Target != target {
		t.Fatalf("the Update pass must record a Budget hold on %s, got %+v", target, held)
	}
	if !strings.Contains(held.Reason, instance) || !strings.Contains(held.Reason, "not serving") {
		t.Fatalf("the Budget hold must name the Instance on the target revision that is not serving, got %q", held.Reason)
	}
	if held.Since.IsZero() {
		t.Fatal("the recorded hold must carry Since")
	}
	return held
}

// TestReconcile_HeldRollKeepsItsHoldAcrossAPassWithoutTheUpdatePass: the
// held roll of heldRollIR records a Budget hold naming Instance 0 and the
// revision. The reconciles that follow never reach the Update pass: the
// Component is paused, and Plan selects no update while a pause stands
// with nothing in flight. The hold must stand through them as written,
// Since included, the way it stands through any pass that ends before the
// Update pass. Unpausing runs the Update pass again, and the same denial
// keeps the same Since.
//
// Cells: instance/Ready/gate.deny[Budget]/before
func TestReconcile_HeldRollKeepsItsHoldAcrossAPassWithoutTheUpdatePass(t *testing.T) {
	ir, objs, target := heldRollIR(t, v1beta1.OMENativeInstanceReady, true)
	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	key := client.ObjectKeyFromObject(ir)

	held := requireBudgetHoldNaming(t, reconcileIR(t, r, c, key, "the pass that denies the start"), target, "Instance 0")

	editIRSpec(t, c, key, func(spec *v1beta1.InferenceReplicaSpec) { spec.Paused = true })
	for _, pass := range []string{"the first paused pass", "the second paused pass"} {
		got := reconcileIR(t, r, c, key, pass).Status.RolloutHold
		if got == nil {
			t.Fatalf("%s ran no Update pass and cleared the Budget hold; the hold must stand until the Update pass replaces or clears it", pass)
		}
		if !sameRolloutHold(got, held) {
			t.Fatalf("%s changed the hold: got %+v want %+v", pass, got, held)
		}
	}

	editIRSpec(t, c, key, func(spec *v1beta1.InferenceReplicaSpec) { spec.Paused = false })
	if got := reconcileIR(t, r, c, key, "the pass after the unpause").Status.RolloutHold; !sameRolloutHold(got, held) {
		t.Fatalf("the Update pass reporting the same denial must keep the hold and its Since: got %+v want %+v", got, held)
	}
}

// TestReconcile_HoldClearsWhenTheRollHasNothingLeftToDo: the held roll of
// heldRollIR with Instance 0 parked Failed on the target revision, which
// holds the surge slot the same way, so the Budget hold names it, and
// Instance 1's pod out of rotation, so neither row is a replica the plan
// prefers to keep and a scale-down retires the higher index. The
// Component is then scaled to one replica. Instance 1 leaves through the
// scale-down wave, whose every pass ends before the Update pass, so the
// hold stands through the wave. Once the row is gone every remaining
// Instance runs the target with nothing in flight and nothing the ladder
// denies: the roll has nothing left to do, and the next pass clears the
// hold rather than leave a denial standing that names an Instance the
// scale-down removed.
//
// Cells: instance/Ready/gate.deny[Budget]/before
func TestReconcile_HoldClearsWhenTheRollHasNothingLeftToDo(t *testing.T) {
	ir, objs, target := heldRollIR(t, v1beta1.OMENativeInstanceFailed, false)
	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	key := client.ObjectKeyFromObject(ir)

	held := requireBudgetHoldNaming(t, reconcileIR(t, r, c, key, "the pass that denies the start"), target, "Instance 0")

	editIRSpec(t, c, key, func(spec *v1beta1.InferenceReplicaSpec) { spec.Replicas = ptr.To(int32(1)) })
	removed := false
	for pass := 0; pass < 12 && !removed; pass++ {
		got := reconcileIR(t, r, c, key, "a pass of the scale-down wave")
		if statusByIndex(got.Status.InstanceStatuses, 1) == nil {
			removed = true
			break
		}
		if !sameRolloutHold(got.Status.RolloutHold, held) {
			t.Fatalf("a pass of the scale-down wave ends before the Update pass and must leave the hold standing: got %+v want %+v", got.Status.RolloutHold, held)
		}
	}
	if !removed {
		t.Fatal("Instance 1 never left through the scale-down wave")
	}

	if got := reconcileIR(t, r, c, key, "the pass after the scale-down").Status.RolloutHold; got != nil {
		t.Fatalf("every remaining Instance runs the target with nothing in flight, so the roll has nothing left to do; the hold must clear, got %+v", got)
	}
}

// TestReconcile_PartitionHeldRollReportsTheLadder: two single-pod
// Instances Ready on the prior revision, held there by a partition equal
// to the replica count, under a same-target RetryBlock the ladder holds.
// No candidate reaches the trigger, so the update selection is empty and
// the pass plans no update; the roll is still not idle, because the
// ladder gave up on the revision and the rollout hold is where an
// operator reads that. The pass must report the Held hold on the target,
// never no hold beside a status.retryBlocks entry that says Held.
//
// Cells: instance/Ready/gate.deny[Held]/before
func TestReconcile_PartitionHeldRollReportsTheLadder(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type:          v1beta1.UpdateStrategySurgeThenDrain,
			RollingUpdate: &v1beta1.RollingUpdate{Partition: ptr.To(int32(2))},
		},
	}
	target := targetRevisionNameFor(t, ir)
	ir.Status.CurrentRevision = "llama-engine-prior"
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "llama-engine-prior"},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "llama-engine-prior"},
	}
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{
		{TargetRevision: target, State: v1beta1.RetryBlockHeld, AttemptsStarted: 2, Reason: "ImagePullBackOff"},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	pod1 := podForIR(ir, 1, "default", 0, true, true)
	r, c := newReconciler(t, ir, pod0, pod1, sliceForIRPod(ir, pod0, true), sliceForIRPod(ir, pod1, true))
	key := client.ObjectKeyFromObject(ir)

	got := reconcileIR(t, r, c, key, "the pass under the partition and the Held block")
	if hold := got.Status.RolloutHold; hold == nil || hold.Gate != v1beta1.RolloutHoldGateHeld || hold.Target != target {
		t.Fatalf("a roll the ladder holds must report the Held hold on %s even when a partition keeps every candidate from the trigger, got %+v", target, hold)
	}
}

func TestReconcile_GangCleanupRetainsStatusUntilPodGroupAbsent(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "leader", Image: "test:v2"}}}}},
		{Name: v1beta1.RunnerNameWorker, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "test:v2"}}}}},
	}
	surgeIndex := int32(2)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceFailed,
			RunningRevision: "llama-engine-old", TargetRevision: "llama-engine-retired",
			Operation: &v1beta1.InstanceOperation{
				ID: "source-0", Type: v1beta1.InstanceOperationUpdate, Step: "Surge",
				TargetRevision: "llama-engine-retired", SurgeIndex: &surgeIndex,
			},
		},
		{
			Index: surgeIndex, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
			TargetRevision: "llama-engine-retired",
			Operation: &v1beta1.InstanceOperation{
				ID: "target-2", Type: v1beta1.InstanceOperationUpdate,
				Step: workloadtypes.UpdateStepGangSurgeTarget, TargetRevision: "llama-engine-retired",
			},
		},
	}
	targetPG := &schedulingv1alpha1.PodGroup{ObjectMeta: metav1.ObjectMeta{
		Name:            query.PodGroupName(ir.Spec.ParentRef.Name, workloadtypes.ComponentEngine, surgeIndex),
		Namespace:       ir.Namespace,
		UID:             "target-pg",
		Finalizers:      []string{"example.com/hold"},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ir, irGVK)},
	}}
	r, c := newReconciler(t, ir, targetPG)
	r.APIReader = c
	r.GangSchedulingAvailable = true
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	if _, err := r.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("delete PodGroup pass: %v", err)
	}
	stored := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("get IR after delete request: %v", err)
	}
	if statusByIndex(stored.Status.InstanceStatuses, surgeIndex) == nil {
		t.Fatal("cleanup marker was removed before PodGroup absence was observed")
	}
	terminating := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(targetPG), terminating); err != nil {
		t.Fatalf("get terminating target PodGroup: %v", err)
	}
	if terminating.DeletionTimestamp == nil {
		t.Fatal("target PodGroup delete was not issued")
	}

	if _, err := r.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("terminating PodGroup pass: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("get IR while PodGroup is terminating: %v", err)
	}
	if statusByIndex(stored.Status.InstanceStatuses, surgeIndex) == nil {
		t.Fatal("cleanup marker was removed while the PodGroup was terminating")
	}

	terminating.Finalizers = nil
	if err := c.Update(context.Background(), terminating); err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("release target PodGroup finalizer: %v", err)
	}
	remaining := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(targetPG), remaining); err == nil {
		if err := c.Delete(context.Background(), remaining); err != nil && !apierrors.IsNotFound(err) {
			t.Fatalf("complete target PodGroup deletion: %v", err)
		}
	} else if !apierrors.IsNotFound(err) {
		t.Fatalf("get target PodGroup after finalizer release: %v", err)
	}

	if _, err := r.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("absence completion pass: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("get completed IR: %v", err)
	}
	if statusByIndex(stored.Status.InstanceStatuses, surgeIndex) != nil {
		t.Fatal("cleanup marker remained after authoritative PodGroup absence")
	}
	// The reset clears the source's operation and Failed phase in the
	// marker's own write. The fixture gives the source no pods, so the
	// status publication that follows reports the settled row as Pending
	// rather than Ready.
	source := statusByIndex(stored.Status.InstanceStatuses, 0)
	if source == nil || source.Operation != nil ||
		(source.Phase != v1beta1.OMENativeInstanceReady && source.Phase != v1beta1.OMENativeInstancePending) {
		t.Fatalf("source was not reset atomically with marker removal: %+v", source)
	}
}

func TestReconcile_GangScaleDownWaitsForPodGroupAbsence(t *testing.T) {
	ir := baselineIR("llama-engine", "gang-scale-down", 1)
	ir.Finalizers = []string{TeardownFinalizer}
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "leader", Image: "test:v1"}}}}},
		{Name: v1beta1.RunnerNameWorker, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "test:v1"}}}}},
	}
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ReadyPodCount: 2, ServingPodCount: 2},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ReadyPodCount: 2, ServingPodCount: 2},
	}
	component := v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component)
	objects := []client.Object{ir}
	for index := int32(0); index <= 1; index++ {
		groupName := query.PodGroupName(ir.Spec.ParentRef.Name, component, index)
		for _, runner := range []string{string(v1beta1.RunnerNameLeader), string(v1beta1.RunnerNameWorker)} {
			pod := podForIR(ir, index, runner, 0, true, true)
			pod.Labels[query.LabelPodGroup] = groupName
			objects = append(objects, pod)
		}
		pg := ownedPodGroupForIR(ir, groupName, index)
		pg.Spec.MinMember = 2
		objects = append(objects, pg)
	}

	r, base := newReconciler(t, objects...)
	podDeletes, podGroupDeletes := 0, 0
	r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			switch obj.(type) {
			case *corev1.Pod:
				podDeletes++
			case *schedulingv1alpha1.PodGroup:
				podGroupDeletes++
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	r.APIReader = base
	r.GangSchedulingAvailable = true
	budget := int32(2)
	r.ScaleDownPodBatchSize = ptr.To(intstr.FromInt32(budget))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	result, err := r.Reconcile(context.Background(), req)
	if err != nil || !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("admission pass result/error = %+v/%v", result, err)
	}
	result, err = r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Pod effect pass: %v", err)
	}
	if result.RequeueAfter != testScaleDownRequeueInterval || podDeletes != 2 || podGroupDeletes != 0 {
		t.Fatalf("Pod effect result/deletes = %+v/%d/%d, want poll/2/0", result, podDeletes, podGroupDeletes)
	}

	result, err = r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("PodGroup delete pass: %v", err)
	}
	if result.RequeueAfter != testScaleDownRequeueInterval || podGroupDeletes != 1 {
		t.Fatalf("PodGroup delete result/count = %+v/%d, want poll/1", result, podGroupDeletes)
	}
	extraGroup := types.NamespacedName{
		Namespace: ir.Namespace,
		Name:      query.PodGroupName(ir.Spec.ParentRef.Name, component, 1),
	}
	if err := base.Get(context.Background(), extraGroup, &schedulingv1alpha1.PodGroup{}); !apierrors.IsNotFound(err) {
		t.Fatalf("extra PodGroup still present after accepted delete: %v", err)
	}
	stored := &v1beta1.InferenceReplica{}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("get IR after PodGroup delete: %v", err)
	}
	if statusByIndex(stored.Status.InstanceStatuses, 1) == nil {
		t.Fatal("InstanceStatus was removed before a fresh PodGroup absence observation")
	}

	result, err = r.Reconcile(context.Background(), req)
	if err != nil || !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("status completion pass result/error = %+v/%v", result, err)
	}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("get completed IR: %v", err)
	}
	if statusByIndex(stored.Status.InstanceStatuses, 1) != nil {
		t.Fatalf("extra InstanceStatus remained after PodGroup absence: %+v", stored.Status.InstanceStatuses)
	}
	retainedGroup := types.NamespacedName{
		Namespace: ir.Namespace,
		Name:      query.PodGroupName(ir.Spec.ParentRef.Name, component, 0),
	}
	if err := base.Get(context.Background(), retainedGroup, &schedulingv1alpha1.PodGroup{}); err != nil {
		t.Fatalf("retained Instance PodGroup changed: %v", err)
	}
}

func statusByIndex(statuses []v1beta1.OMENativeInstanceStatus, index int32) *v1beta1.OMENativeInstanceStatus {
	for i := range statuses {
		if statuses[i].Index == index {
			return &statuses[i]
		}
	}
	return nil
}

func TestReconcile_PausedDeadlineParksWhenTopologyReadFails(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.Paused = true
	ir.Spec.Runners = []v1beta1.Runner{
		{
			Name: v1beta1.RunnerNameLeader,
			Size: 1,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "leader", Image: "test:v1"}},
			}},
		},
		{
			Name: v1beta1.RunnerNameWorker,
			Size: 1,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "worker", Image: "test:v1"}},
			}},
		},
	}
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0,
		Phase: v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{
			Type:     v1beta1.InstanceOperationCreate,
			Step:     "CreatePods",
			Deadline: metav1.NewTime(time.Now().Add(-time.Minute)),
		},
	}}
	r, c := newReconciler(t, ir)
	r.APIReader = podListFailingReader{Reader: c}
	r.GangSchedulingAvailable = true
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err == nil || !strings.Contains(err.Error(), "injected live pod list failure") {
		t.Fatalf("expected topology live-read error, got %v", err)
	}
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), key, got); err != nil {
		t.Fatalf("get paused IR: %v", err)
	}
	if got.Status.InstanceStatuses[0].Operation == nil ||
		!got.Status.InstanceStatuses[0].Operation.Deadline.IsZero() {
		t.Fatalf("paused deadline was not parked after earlier topology error: %+v",
			got.Status.InstanceStatuses[0].Operation)
	}
	if got.Status.InstanceStatuses[0].Phase == v1beta1.OMENativeInstanceFailed {
		t.Fatal("paused Instance expired despite topology error")
	}
}

func TestReconcile_ParentPauseParksDeadlineBeforeRevisionError(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	// Model a stale projection caused by an ISVC component render failure: the
	// parent is paused, but the IR spec was never patched.
	ir.Spec.Paused = false
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0,
		Phase: v1beta1.OMENativeInstanceCreating,
		Operation: &v1beta1.InstanceOperation{
			Type:     v1beta1.InstanceOperationCreate,
			Step:     "CreatePods",
			Deadline: metav1.NewTime(time.Now().Add(-time.Minute)),
		},
	}}
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name:      ir.Spec.ParentRef.Name,
		Namespace: ir.Namespace,
		Annotations: map[string]string{
			constants.PausedRolloutAnnotation: "true",
		},
	}}
	r, c := newReconciler(t, ir, parent)
	// Fail revision creation so the pass errors before the status defer.
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*appsv1.ControllerRevision); ok {
				return errors.New("injected revision create failure")
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err == nil || !strings.Contains(err.Error(), "injected revision create failure") {
		t.Fatalf("expected pre-defer revision error, got %v", err)
	}
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), key, got); err != nil {
		t.Fatalf("get paused IR: %v", err)
	}
	if got.Spec.Paused {
		t.Fatal("test requires stale IR spec pause=false; parent must be authoritative at reconcile time")
	}
	if got.Status.InstanceStatuses[0].Operation == nil ||
		!got.Status.InstanceStatuses[0].Operation.Deadline.IsZero() {
		t.Fatalf("parent pause did not park deadline before revision error: %+v",
			got.Status.InstanceStatuses[0].Operation)
	}
}

// TestReconcile_DeletionTimestamp_NoOp pins the pre-upgrade /
// hand-stripped shape: an IR Terminating WITHOUT the teardown finalizer
// is a clean no-op — background GC owns the children via their owner
// references and the controller must not interfere. This is the
// upgrade story for IRs already Terminating before the finalizer
// existed. Deeper assertions (pods untouched) live in teardown_test.go.
func TestReconcile_DeletionTimestamp_NoOp(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	now := metav1.Now()
	ir.DeletionTimestamp = &now
	// A DeletionTimestamp without a finalizer makes the fake client
	// drop the object immediately. Stamp a dummy (non-teardown)
	// finalizer so the IR remains observable for the test.
	ir.Finalizers = []string{"keep-for-test"}
	r, _ := newReconciler(t, ir)
	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(result.Requeue).To(gomega.BeFalse())
	g.Expect(result.RequeueAfter).To(gomega.BeZero())
}

// TestReconcile_Create_MaterializesPods pins the create-from-scratch
// path: new IR with replicas=2 dispatches into workload.Reconcile,
// which reaches the Create pass and creates pods. Status aggregator
// then stamps Replicas / LabelSelector / UpdateRevision.
func TestReconcile_Create_MaterializesPods(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	r, c := newReconciler(t, ir)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred(),
		"Reconcile should not error on the first Create pass")

	// Pods should now exist for both desired Instances.
	pods := &corev1.PodList{}
	g.Expect(c.List(context.Background(), pods, client.InNamespace(ir.Namespace))).To(gomega.Succeed())
	g.Expect(pods.Items).To(gomega.HaveLen(2),
		"expected one pod per desired Instance; got %d", len(pods.Items))

	// Pod names follow <prefix>-<component>-<idx>-default-0, where a
	// projected replica's prefix is its parent ISVC's name.
	names := podNames(pods.Items)
	g.Expect(names).To(gomega.ContainElement(query.PodName("llama", v1beta1convert.ComponentTypeToWorkload(v1beta1.EngineComponent), 0, "default", 0)))
	g.Expect(names).To(gomega.ContainElement(query.PodName("llama", v1beta1convert.ComponentTypeToWorkload(v1beta1.EngineComponent), 1, "default", 0)))

	// Every pod must be controller-owned by the IR (Kind=InferenceReplica),
	// not by the parent ISVC.
	for _, pod := range pods.Items {
		g.Expect(pod.OwnerReferences).To(gomega.HaveLen(1))
		ref := pod.OwnerReferences[0]
		g.Expect(ref.Kind).To(gomega.Equal("InferenceReplica"),
			"pod %s owner ref should point at the IR, not the ISVC", pod.Name)
		g.Expect(ref.Name).To(gomega.Equal(ir.Name))
		g.Expect(ref.Controller).NotTo(gomega.BeNil())
		g.Expect(*ref.Controller).To(gomega.BeTrue())
	}

	// IR.Status should reflect the desired Replicas + LabelSelector +
	// ObservedGeneration. The status writer runs in defer so it always
	// fires before Reconcile returns.
	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())
	g.Expect(got.Status.Replicas).To(gomega.Equal(int32(2)),
		"Replicas counter should match desired Instance count")
	g.Expect(got.Status.ObservedGeneration).To(gomega.Equal(int64(1)))
	g.Expect(got.Status.LabelSelector).NotTo(gomega.BeEmpty(),
		"LabelSelector must be set for HPA scale subresource")
	// LabelSelector must encode the OMENative pod-selector trio (name
	// prefix, component, managed-by) so the HPA's scale selector matches
	// the replica's pods, narrowed to the default and leader runners so
	// it counts one pod per Instance.
	g.Expect(got.Status.LabelSelector).To(gomega.ContainSubstring("component=engine"))
	g.Expect(got.Status.LabelSelector).To(gomega.ContainSubstring("ome.io/inferenceservice=llama"))
	g.Expect(got.Status.LabelSelector).To(gomega.ContainSubstring("ome.io/managed-by=OMENative"))
	g.Expect(got.Status.LabelSelector).To(gomega.ContainSubstring("ome.io/runner in (default,leader)"))
	// UpdateRevision should be stamped off the freshly-ensured CR.
	g.Expect(got.Status.UpdateRevision).NotTo(gomega.BeEmpty(),
		"UpdateRevision must point at the target ControllerRevision")
}

func TestReconcile_Create_ConfiguredBatchSizeCapsPods(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 5)
	r, c := newReconciler(t, ir)
	batchSize := int32(2)
	r.ScaleUpPodBatchSize = &batchSize

	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(result.Requeue || result.RequeueAfter > 0).To(gomega.BeTrue(),
		"deferred Instances must cause a follow-up reconcile; with no configured cadence that is the rate-limited requeue")

	pods := &corev1.PodList{}
	g.Expect(c.List(context.Background(), pods, client.InNamespace(ir.Namespace))).To(gomega.Succeed())
	g.Expect(pods.Items).To(gomega.HaveLen(2),
		"configured scale-up Pod batch size must cap a reconcile to two missing Pods")
	g.Expect(podNames(pods.Items)).To(gomega.ConsistOf(
		query.PodName("llama", workloadtypes.ComponentEngine, 0, "default", 0),
		query.PodName("llama", workloadtypes.ComponentEngine, 1, "default", 0),
	))

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(2))
	for _, status := range got.Status.InstanceStatuses {
		g.Expect(status.Phase).To(gomega.Equal(v1beta1.OMENativeInstanceCreating))
		g.Expect(status.Operation).NotTo(gomega.BeNil())
		g.Expect(status.Operation.Type).To(gomega.Equal(v1beta1.InstanceOperationCreate))
	}
}

// TestReconcile_Create_AlsoCreatesHeadlessService pins the headless
// Service wire-in: a fresh IR reconcile must call
// service.ReconcileHeadlessService alongside workload.Reconcile so a
// per-Component headless Service appears in the same pass that creates
// the pods. The Service rendering itself is unit-tested in
// workload/service/service_test.go — this test only verifies the wire-in.
//
// Asserts on the canonical shape:
//   - Name == query.HeadlessServiceName(prefix, component), which is
//     `<isvc>-<component>-headless` for a projected replica
//   - ClusterIP == None so DNS returns per-pod A records (no
//     kube-proxy load-balancing) — required for gang-init peer discovery
//   - PublishNotReadyAddresses == true so peer DNS resolves before
//     pods flip Ready (workers must discover each other during init)
//   - Selector carries the OMENative pod-selector trio
//     (ome.io/inferenceservice + component + managed-by=OMENative) so
//     the Service matches the same pods the workload renderer stamps
//   - Owner ref points at the IR (Kind=InferenceReplica), NOT the
//     parent ISVC — the IR is the per-Component lifecycle owner; on
//     IR deletion the Service must cascade with it
func TestReconcile_Create_AlsoCreatesHeadlessService(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	r, c := newReconciler(t, ir)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred(),
		"Reconcile should not error on the first Create pass with headless Service wire-in")

	// The Service name is derived from the parent ISVC name (ParentRef.Name)
	// — pods, services, and selectors all key off the ISVC name, not the
	// IR name.
	wantName := query.HeadlessServiceName(ir.Spec.ParentRef.Name, v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component))
	svc := &corev1.Service{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: wantName, Namespace: ir.Namespace},
		svc)).To(gomega.Succeed(),
		"headless Service %s/%s should be created by the IR reconciler", ir.Namespace, wantName)

	// Headless contract: ClusterIP=None + PublishNotReadyAddresses=true
	// so peer DNS works during gang init before pods flip Ready.
	g.Expect(svc.Spec.ClusterIP).To(gomega.Equal(corev1.ClusterIPNone),
		"headless Service must have ClusterIP=None (DNS returns per-pod A records)")
	g.Expect(svc.Spec.PublishNotReadyAddresses).To(gomega.BeTrue(),
		"headless Service must publish not-ready addresses for gang init")

	// Selector must match the OMENative pod-selector trio so the
	// Service selects the same pods the workload renderer stamps.
	g.Expect(svc.Spec.Selector).To(gomega.Equal(map[string]string{
		constants.InferenceServicePodLabelKey: ir.Spec.ParentRef.Name,
		constants.OMEComponentLabel:           string(ir.Spec.Component),
		query.LabelManagedBy:                  query.ManagedByOMENative,
	}))

	// Owner ref points at the IR — not the parent ISVC — so deletion of
	// the IR cascades to the Service. The ISVC controller manages IR
	// lifecycle at the per-Component layer; inside its lifetime,
	// the IR controller owns the per-Component supporting resources.
	g.Expect(svc.OwnerReferences).To(gomega.HaveLen(1))
	ref := svc.OwnerReferences[0]
	g.Expect(ref.Kind).To(gomega.Equal("InferenceReplica"),
		"headless Service owner ref should point at the IR, not the ISVC")
	g.Expect(ref.Name).To(gomega.Equal(ir.Name))
	g.Expect(ref.UID).To(gomega.Equal(ir.UID))
	g.Expect(ref.Controller).NotTo(gomega.BeNil())
	g.Expect(*ref.Controller).To(gomega.BeTrue())
}

// TestReconcile_ScaleUp_AddsPods pins the scale-up path: a steady
// IR at replicas=1 with a Ready Instance grows to replicas=2; the next
// reconcile must reach the Create pass and add the second pod.
func TestReconcile_ScaleUp_AddsPods(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	// Pretend the controller already ran once: instance 0 is Ready with
	// its pod alive and serving. Workload Create's idempotency keys on
	// the per-Instance pod-name lookup so the pre-existing pod won't be
	// re-created.
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index:           0,
			Incarnation:     1,
			Phase:           v1beta1.OMENativeInstanceReady,
			PodCount:        1,
			ReadyPodCount:   1,
			ServingPodCount: 1,
			ActiveOrdinal:   0,
		},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)

	r, c := newReconciler(t, ir, pod0)
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	pods := &corev1.PodList{}
	g.Expect(c.List(context.Background(), pods, client.InNamespace(ir.Namespace))).To(gomega.Succeed())
	g.Expect(len(pods.Items)).To(gomega.BeNumerically(">=", 2),
		"scale-up should add at least one more pod alongside the existing one")
	names := podNames(pods.Items)
	g.Expect(names).To(gomega.ContainElement(query.PodName("llama", v1beta1convert.ComponentTypeToWorkload(v1beta1.EngineComponent), 0, "default", 0)))
	g.Expect(names).To(gomega.ContainElement(query.PodName("llama", v1beta1convert.ComponentTypeToWorkload(v1beta1.EngineComponent), 1, "default", 0)))
}

// TestReconcile_ScaleDown_DeletesExcessInstances pins the scale-down
// path: an IR at replicas=1 with two Instance entries (one extra)
// triggers workload.Reconcile's Delete pass on the excess Instance.
// The dispatcher returns a non-zero requeue while Delete progresses.
func TestReconcile_ScaleDown_DeletesExcessInstances(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	// Pre-existing status with Instance 1 as the scale-down victim.
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0,
		},
		{
			Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0,
		},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	pod1 := podForIR(ir, 1, "default", 0, true, true)

	r, c := newReconciler(t, ir, pod0, pod1)
	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(result.Requeue).To(gomega.BeTrue(), "admission commit must requeue immediately before effects")
	g.Expect(result.RequeueAfter).To(gomega.BeZero())

	result, err = r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(result.RequeueAfter).NotTo(gomega.BeZero(), "the effect pass must poll while Pod deletion converges")

	// Instance 1's pod should be gone (or marked for deletion).
	pods := &corev1.PodList{}
	g.Expect(c.List(context.Background(), pods, client.InNamespace(ir.Namespace))).To(gomega.Succeed())
	for _, p := range pods.Items {
		if p.Name == pod1.Name && p.DeletionTimestamp == nil {
			t.Errorf("expected pod %s to be deleted, but it still exists with no DeletionTimestamp", p.Name)
		}
	}
}

// Losing a slice while a drain write is being retried must leave the serving pod for the next pass.
func TestContestedDrainDefersLostSliceRecovery(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx := t.Context()
	ir := optedInIR("model-engine", "example", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
	}
	r, c := newSliceReconciler(t, ir)
	var target *corev1.Pod
	for index := range int32(2) {
		name := seedSlice(t, r, c, ir, sliceprovision.Slot{Instance: index}, sliceStateReady)
		pod := podForIR(ir, index, string(v1beta1.RunnerNameDefault), 0, true, true)
		pod.Spec.NodeSelector = map[string]string{sliceKeySlice: name}
		pod.Finalizers = []string{"example.com/retain"}
		g.Expect(c.Create(ctx, pod)).To(gomega.Succeed())
		target = pod
	}

	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	_, err := r.Reconcile(ctx, req)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(c.Delete(ctx, getSlice(t, c, target.Spec.NodeSelector[sliceKeySlice]))).To(gomega.Succeed())
	attempts := 0
	r.Client = interceptor.NewClient(c, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, writer client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, ok := obj.(*corev1.Pod); ok && obj.GetUID() == target.UID && sub == "status" {
				attempts++
				return apierrors.NewConflict(corev1.Resource("pods"), target.Name, errors.New("pod changed"))
			}
			return writer.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})

	result, err := r.Reconcile(ctx, req)
	g.Expect(attempts).To(gomega.BeNumerically(">", 1))
	key := client.ObjectKeyFromObject(target)
	g.Expect(c.Get(ctx, key, target)).To(gomega.Succeed())
	t.Logf("after %d rejected writes: serving=%t, deletion requested=%t, result=%+v, error=%v",
		attempts, podreadiness.IsServing(target), target.DeletionTimestamp != nil, result, err)
	g.Expect(podreadiness.IsServing(target)).To(gomega.BeTrue())
	g.Expect(target.DeletionTimestamp).To(gomega.BeNil(), "slice recovery requested deletion while the pod's serving gate was open")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(result).To(gomega.Equal(workloadtypes.RequeueNow()))

	r.Client = c
	_, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(c.Get(ctx, key, target)).To(gomega.Succeed())
	g.Expect(podreadiness.HeldNotServingBy(target, podreadiness.WriterDeleteDrain)).To(gomega.BeTrue())
	g.Expect(target.DeletionTimestamp).NotTo(gomega.BeNil())
}

func TestContestedDrainKeepsItsRetryWhileAnotherPodWaitsForASlice(t *testing.T) {
	applyErr := errors.New("slice check write refused")
	for _, tc := range []struct {
		name string
		err  error
	}{{"pending slice", nil}, {"refused slice check", applyErr}} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			ctx := t.Context()
			now := time.Unix(1000, 0).UTC()
			waiting := gatedPod("waiting", "slice-a", true)
			group := checkWorkload("group", true, kueue.CheckStatePending, waiting)
			group.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-40 * time.Second))
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{
				sliceKeyAccelerator: "tpu-a", sliceKeyProvision: sliceValueProvision,
			}}}
			draining := replicaPod("draining", "model-engine")
			f := newAnswerFixture(t, tc.err, group, node, draining)
			f.useProvisionedPods(now, waiting)
			f.takenPods(waiting)
			f.pass.deps.Client = f.c
			f.pass.slices.placer = sliceprovision.NewPlacer(f.pass.slices.p, f.c, f.pass.reconciler.componentPods(f.pass.ir), nil)
			writer := interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
				SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
					return apierrors.NewConflict(corev1.Resource("pods"), draining.Name, errors.New("pod changed"))
				},
			})
			f.pass.err = podreadiness.MarkPodNotServing(ctx, writer, f.c, draining, podreadiness.WriterDeleteDrain, "scale-down")
			g.Expect(podreadiness.OnlyDrainConflicts(f.pass.err)).To(gomega.BeTrue())

			_, err := f.pass.tendSlices(ctx)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(*f.applies).To(gomega.Equal(1))
			if tc.err != nil {
				g.Expect(errors.Is(f.pass.err, tc.err)).To(gomega.BeTrue())
				return
			}
			g.Expect(f.pass.err).NotTo(gomega.HaveOccurred())
			g.Expect(f.pass.result).To(gomega.Equal(workloadtypes.RequeueNow()))
		})
	}
}

func TestReconcile_ScaleDownTwoThousandUsesOneAuthoritativePodList(t *testing.T) {
	const replicas = int32(2000)
	ir := baselineIR("llama-engine", "scale-down-two-thousand", 1)
	ir.Finalizers = []string{TeardownFinalizer}
	ir.Status.InstanceStatuses = make([]v1beta1.OMENativeInstanceStatus, 0, replicas)
	objects := make([]client.Object, 0, replicas+1)
	objects = append(objects, ir)
	for index := int32(0); index < replicas; index++ {
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index:           index,
			Incarnation:     1,
			Phase:           v1beta1.OMENativeInstanceReady,
			PodCount:        1,
			ReadyPodCount:   1,
			ServingPodCount: 1,
			ActiveOrdinal:   0,
		})
		objects = append(objects, podForIR(ir, index, "default", 0, true, true))
	}

	r, base := newReconciler(t, objects...)
	deletedPods := 0
	r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				deletedPods++
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	reader := &teardownListReader{Reader: base}
	r.APIReader = reader
	budget := int32(100)
	r.ScaleDownPodBatchSize = ptr.To(intstr.FromInt32(budget))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	result, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("fresh bounded admission must requeue immediately, got %+v", result)
	}
	if reader.podLists != 1 {
		t.Fatalf("authoritative Pod LISTs = %d, want 1", reader.podLists)
	}
	if deletedPods != 0 {
		t.Fatalf("admission pass deleted %d Pods, want 0", deletedPods)
	}

	stored := &v1beta1.InferenceReplica{}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("get admitted IR: %v", err)
	}
	deleteOwned := make(map[int32]bool, budget)
	for _, status := range stored.Status.InstanceStatuses {
		if status.Phase == v1beta1.OMENativeInstanceDeleting && status.Operation != nil &&
			status.Operation.Type == v1beta1.InstanceOperationDelete {
			deleteOwned[status.Index] = true
		}
	}
	if len(deleteOwned) != int(budget) {
		t.Fatalf("Delete-owned instances = %d, want %d", len(deleteOwned), budget)
	}
	for index := replicas - budget; index < replicas; index++ {
		if !deleteOwned[index] {
			t.Errorf("highest-index victim %d was not admitted", index)
		}
	}
	if deleteOwned[replicas-budget-1] {
		t.Fatalf("deferred instance %d was admitted", replicas-budget-1)
	}

	result, err = r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("effect pass: %v", err)
	}
	if result.Requeue || result.RequeueAfter != testScaleDownRequeueInterval {
		t.Fatalf("effect pass must poll for Pod absence, got %+v", result)
	}
	if reader.podLists != 2 {
		t.Fatalf("effect-pass authoritative Pod LISTs = %d total, want 2", reader.podLists)
	}
	if deletedPods != int(budget) {
		t.Fatalf("effect pass deleted %d Pods, want %d", deletedPods, budget)
	}

	result, err = r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("completion pass: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("completion commit must requeue immediately, got %+v", result)
	}
	if reader.podLists != 3 {
		t.Fatalf("completion-pass authoritative Pod LISTs = %d total, want 3", reader.podLists)
	}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("get completed wave IR: %v", err)
	}
	if len(stored.Status.InstanceStatuses) != int(replicas-budget) {
		t.Fatalf("statuses after one completed wave = %d, want %d",
			len(stored.Status.InstanceStatuses), replicas-budget)
	}
	for _, status := range stored.Status.InstanceStatuses {
		if status.Phase == v1beta1.OMENativeInstanceDeleting && status.Operation != nil &&
			status.Operation.Type == v1beta1.InstanceOperationDelete {
			t.Fatalf("completion pass admitted another victim %d", status.Index)
		}
	}
}

func TestReconcile_ScaleDownMalformedOwnedPodFailsBeforeLifecycleEffects(t *testing.T) {
	ir := baselineIR("llama-engine", "scale-down-malformed-index", 1)
	ir.Finalizers = []string{TeardownFinalizer}
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0,
		},
		{
			Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0,
		},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	pod1 := podForIR(ir, 1, "default", 0, true, true)
	orphan := podForIR(ir, 7, "default", 0, true, true)
	orphan.Labels[query.LabelInstanceIdx] = "not-an-index"
	pgName := query.PodGroupName(ir.Spec.ParentRef.Name,
		v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), 1)
	pg := ownedPodGroupForIR(ir, pgName, 1)
	before := ir.Status.DeepCopy()

	r, base := newReconciler(t, ir, pod0, pod1, orphan, pg)
	effects := 0
	counting := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			effects++
			return c.Delete(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			effects++
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			effects++
			return c.Patch(ctx, obj, patch, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			effects++
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	r.Client = counting
	r.APIReader = counting
	r.GangSchedulingAvailable = true

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
	if err == nil {
		t.Fatal("malformed UID-owned Pod must fail closed")
	}
	if !strings.Contains(err.Error(), "1 UID-owned component pod(s)") ||
		!strings.Contains(err.Error(), query.LabelInstanceIdx) {
		t.Fatalf("error lacks bounded malformed-pod summary: %v", err)
	}
	if strings.Contains(err.Error(), orphan.Name) {
		t.Fatalf("error must not grow with Pod names: %v", err)
	}
	if effects != 0 {
		t.Fatalf("malformed snapshot allowed %d lifecycle write(s), want 0", effects)
	}

	stored := &v1beta1.InferenceReplica{}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if !reflect.DeepEqual(&stored.Status, before) {
		t.Fatalf("status changed despite malformed snapshot:\n got: %+v\nwant: %+v", stored.Status, *before)
	}
	for _, pod := range []*corev1.Pod{pod0, pod1, orphan} {
		storedPod := &corev1.Pod{}
		if err := base.Get(context.Background(), client.ObjectKeyFromObject(pod), storedPod); err != nil {
			t.Fatalf("owned Pod %s was removed: %v", pod.Name, err)
		}
		if storedPod.DeletionTimestamp != nil {
			t.Fatalf("owned Pod %s started deletion", pod.Name)
		}
	}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(pg), &schedulingv1alpha1.PodGroup{}); err != nil {
		t.Fatalf("owned PodGroup was removed: %v", err)
	}
	service := &corev1.Service{}
	serviceKey := client.ObjectKey{Namespace: ir.Namespace, Name: query.HeadlessServiceName(
		ir.Spec.ParentRef.Name, v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component))}
	if err := base.Get(context.Background(), serviceKey, service); !apierrors.IsNotFound(err) {
		t.Fatalf("downstream headless Service effect occurred: %v", err)
	}
}

func TestInvalidInstanceIndexPodCount(t *testing.T) {
	validZero := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{query.LabelInstanceIdx: "0"}}}
	validMax := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{query.LabelInstanceIdx: "2147483647"}}}
	missing := &corev1.Pod{}
	malformed := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{query.LabelInstanceIdx: "not-an-index"}}}
	negative := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{query.LabelInstanceIdx: "-1"}}}
	overflow := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{query.LabelInstanceIdx: "2147483648"}}}

	if got := invalidInstanceIndexPodCount([]*corev1.Pod{validZero, validMax, missing, malformed, negative, overflow, nil}); got != 5 {
		t.Fatalf("invalidInstanceIndexPodCount = %d, want 5", got)
	}
}

func TestReconcile_SteadySinglePodSkipsAuthoritativePodGroupInventory(t *testing.T) {
	ir := baselineIR("llama-engine", "podgroup-steady-single", 1)
	r, c := newReconciler(t, ir)
	reader := &podGroupListCountingReader{Reader: c}
	r.APIReader = reader
	r.GangSchedulingAvailable = true
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	for pass := 1; pass <= 2; pass++ {
		if _, err := r.Reconcile(context.Background(), req); err != nil {
			t.Fatalf("steady single-pod pass %d: %v", pass, err)
		}
	}
	if reader.lists != 0 {
		t.Fatalf("steady single-pod reconciliation issued %d authoritative PodGroup LIST(s), want 0", reader.lists)
	}
}

// TestObservePodGroupInventory_ReadsTheApiserverOnlyWhenAGroupMayBeDeleted:
// a pass over a steady single-pod plan or a planned gang reads the owner's
// PodGroups from the cache; a pass with a scale-down pending or a row a
// teardown owns reads them from the apiserver, and so does a pass whose
// replica says gang scheduling is unavailable, since only the apiserver can
// say whether the PodGroup API is back.
func TestObservePodGroupInventory_ReadsTheApiserverOnlyWhenAGroupMayBeDeleted(t *testing.T) {
	ir := baselineIR("llama-engine", "podgroup-inventory-triggers", 1)
	_, c := newReconciler(t, ir)
	deps := workloadtypes.Deps{Client: c, APIReader: c}
	apiGoneIR := ir.DeepCopy()
	apiGoneIR.Status.Conditions = []metav1.Condition{{
		Type:   string(workloadtypes.ConditionGangSchedulingUnavailable),
		Status: metav1.ConditionTrue,
		Reason: string(workloadtypes.ReasonPodGroupCRDNotInstalled),
	}}
	singlePlan := workloadtypes.ComponentPlan{
		Component: workloadtypes.ComponentEngine,
		Instances: []workloadtypes.InstancePlan{{
			Index:   0,
			Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		}},
	}
	multiPlan := singlePlan
	multiPlan.Instances = []workloadtypes.InstancePlan{{
		Index: 0,
		Runners: []workloadtypes.RunnerPlan{
			{Name: "leader", Size: 1},
			{Name: "worker", Size: 1},
		},
	}}
	steadyInput := workloadtypes.ReconcileInput{
		OwnerObject: ir,
		ObservedState: workloadtypes.WorkloadObservedState{InstanceStatuses: []workloadtypes.InstanceStatus{{
			Index: 0,
			Phase: workloadtypes.InstancePhaseReady,
		}}},
	}
	scaleDownInput := steadyInput
	scaleDownInput.ObservedState.InstanceStatuses = append(
		append([]workloadtypes.InstanceStatus(nil), steadyInput.ObservedState.InstanceStatuses...),
		workloadtypes.InstanceStatus{Index: 1, Phase: workloadtypes.InstancePhaseReady})
	terminalInput := steadyInput
	terminalInput.ObservedState.Migrations = []workloadtypes.MigrationRecord{{
		SourceInstance: 0,
		Phase:          workloadtypes.MigrationPhaseDraining,
	}}

	for _, tc := range []struct {
		name       string
		ir         *v1beta1.InferenceReplica
		input      workloadtypes.ReconcileInput
		plan       workloadtypes.ComponentPlan
		wantCached bool
	}{
		{name: "steady single pod", ir: ir, input: steadyInput, plan: singlePlan, wantCached: true},
		{name: "planned gang", ir: ir, input: steadyInput, plan: multiPlan, wantCached: true},
		{name: "scale down", ir: ir, input: scaleDownInput, plan: singlePlan, wantCached: false},
		{name: "terminal finalization", ir: ir, input: terminalInput, plan: singlePlan, wantCached: false},
		{name: "the last pass found the PodGroup API gone", ir: apiGoneIR, input: steadyInput, plan: multiPlan, wantCached: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pass := &replicaPass{ir: tc.ir, deps: deps, input: tc.input, plan: tc.plan}
			inventory, err := pass.observePodGroupInventory(context.Background())
			if err != nil {
				t.Fatalf("observePodGroupInventory: %v", err)
			}
			if inventory.Cached() != tc.wantCached {
				t.Fatalf("observePodGroupInventory read the cache = %v, want %v", inventory.Cached(), tc.wantCached)
			}
		})
	}
}

func TestReconcile_SinglePodForeignGroupDoesNotTriggerInventory(t *testing.T) {
	ir := baselineIR("llama-engine", "podgroup-foreign-single", 1)
	pgName := query.PodGroupName(ir.Spec.ParentRef.Name,
		v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), 0)
	pg := ownedPodGroupForIR(ir, pgName, 0)
	pg.OwnerReferences[0].UID = "foreign-ir-uid"
	r, c := newReconciler(t, ir, pg)
	reader := &podGroupListCountingReader{Reader: c}
	r.APIReader = reader
	r.GangSchedulingAvailable = true

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if reader.lists != 0 {
		t.Fatalf("foreign PodGroup triggered %d authoritative inventory LIST(s), want 0", reader.lists)
	}
	retained := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pg), retained); err != nil {
		t.Fatalf("foreign PodGroup was removed: %v", err)
	}
}

// TestReconcile_MultiToSinglePodGroupCleanupGatesWorkload pins the ownership
// handoff when an Instance has a single-Pod plan. A stale PodGroup must enter
// deletion and disappear before Create admission can resume.
func TestReconcile_MultiToSinglePodGroupCleanupGatesWorkload(t *testing.T) {
	ir := baselineIR("llama-engine", "podgroup-transition", 1)
	ir.Finalizers = []string{TeardownFinalizer}
	pgName := query.PodGroupName(ir.Spec.ParentRef.Name,
		v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), 0)
	pg := ownedPodGroupForIR(ir, pgName, 0)
	pg.Labels = nil
	pg.Finalizers = []string{"test.ome.io/hold"}
	r, c := newReconciler(t, ir, pg)
	reader := &podGroupListCountingReader{Reader: c}
	r.APIReader = reader
	r.GangSchedulingAvailable = true
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	for pass := 1; pass <= 2; pass++ {
		result, err := r.Reconcile(context.Background(), req)
		if err != nil {
			t.Fatalf("gated pass %d: %v", pass, err)
		}
		if result.RequeueAfter != testScaleDownRequeueInterval {
			t.Fatalf("gated pass %d must poll for PodGroup deletion, got %+v", pass, result)
		}
		gotIR := &v1beta1.InferenceReplica{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), gotIR); err != nil {
			t.Fatalf("gated pass %d get IR: %v", pass, err)
		}
		if len(gotIR.Status.InstanceStatuses) != 0 {
			t.Fatalf("gated pass %d admitted workload before PodGroup removal: %+v", pass, gotIR.Status.InstanceStatuses)
		}
		pods := &corev1.PodList{}
		if err := c.List(context.Background(), pods, client.InNamespace(ir.Namespace)); err != nil {
			t.Fatalf("gated pass %d list Pods: %v", pass, err)
		}
		if len(pods.Items) != 0 {
			t.Fatalf("gated pass %d created Pods before PodGroup removal: %v", pass, podNames(pods.Items))
		}
	}
	if reader.lists != 2 {
		t.Fatalf("gated passes issued %d authoritative PodGroup LISTs, want 2", reader.lists)
	}

	terminatingPG := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: ir.Namespace, Name: pgName}, terminatingPG); err != nil {
		t.Fatalf("get terminating PodGroup: %v", err)
	}
	if terminatingPG.DeletionTimestamp == nil {
		t.Fatal("stale PodGroup was not placed into deletion")
	}
	terminatingPG.Finalizers = nil
	if err := c.Update(context.Background(), terminatingPG); err != nil {
		t.Fatalf("release PodGroup test finalizer: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(terminatingPG), &schedulingv1alpha1.PodGroup{}); !apierrors.IsNotFound(err) {
		t.Fatalf("released PodGroup must be gone before workload resumes: %v", err)
	}

	result, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("resumed pass: %v", err)
	}
	if result.IsZero() {
		t.Fatalf("resumed workload must remain in progress, got %+v", result)
	}
	gotIR := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), gotIR); err != nil {
		t.Fatalf("resumed pass get IR: %v", err)
	}
	if len(gotIR.Status.InstanceStatuses) != 1 ||
		gotIR.Status.InstanceStatuses[0].Phase != v1beta1.OMENativeInstanceCreating ||
		gotIR.Status.InstanceStatuses[0].Operation == nil ||
		gotIR.Status.InstanceStatuses[0].Operation.Type != v1beta1.InstanceOperationCreate {
		t.Fatalf("workload did not resume with Create admission after PodGroup removal: %+v", gotIR.Status.InstanceStatuses)
	}
	if reader.lists != 2 {
		t.Fatalf("post-removal single-pod pass issued another authoritative PodGroup LIST: got %d total, want 2", reader.lists)
	}
}

func TestReconcile_MultiToSinglePodGroupCleanupUsesScaleDownBudget(t *testing.T) {
	for _, policy := range []intstr.IntOrString{intstr.FromInt32(2), intstr.FromString("40%")} {
		t.Run(policy.String(), func(t *testing.T) {
			const replicas = int32(5)
			ir := baselineIR("llama-engine", "podgroup-transition-bounded", replicas)
			ir.Finalizers = []string{TeardownFinalizer}
			objects := make([]client.Object, 0, replicas+1)
			objects = append(objects, ir)
			for index := int32(0); index < replicas; index++ {
				name := query.PodGroupName(ir.Spec.ParentRef.Name,
					v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), index)
				objects = append(objects, ownedPodGroupForIR(ir, name, index))
			}

			r, base := newReconciler(t, objects...)
			deleted := make([]string, 0, replicas)
			r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if pg, ok := obj.(*schedulingv1alpha1.PodGroup); ok {
						deleted = append(deleted, pg.Name)
					}
					return c.Delete(ctx, obj, opts...)
				},
			})
			r.APIReader = base
			r.GangSchedulingAvailable = true
			budget := int32(2)
			r.ScaleDownPodBatchSize = &policy
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

			for pass, wantRemaining := range []int{3, 1, 0} {
				before := len(deleted)
				result, err := r.Reconcile(context.Background(), req)
				if err != nil {
					t.Fatalf("cleanup pass %d: %v", pass+1, err)
				}
				if result.RequeueAfter != testScaleDownRequeueInterval {
					t.Fatalf("cleanup pass %d must poll for authoritative absence, got %+v", pass+1, result)
				}
				if passDeletes := len(deleted) - before; passDeletes < 1 || passDeletes > int(budget) {
					t.Fatalf("cleanup pass %d deleted %d PodGroups, want 1..%d", pass+1, passDeletes, budget)
				}
				groups := &schedulingv1alpha1.PodGroupList{}
				if err := base.List(context.Background(), groups, client.InNamespace(ir.Namespace)); err != nil {
					t.Fatalf("cleanup pass %d list PodGroups: %v", pass+1, err)
				}
				if len(groups.Items) != wantRemaining {
					t.Fatalf("cleanup pass %d remaining PodGroups = %d, want %d", pass+1, len(groups.Items), wantRemaining)
				}
				stored := &v1beta1.InferenceReplica{}
				if err := base.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
					t.Fatalf("cleanup pass %d get IR: %v", pass+1, err)
				}
				if len(stored.Status.InstanceStatuses) != 0 {
					t.Fatalf("cleanup pass %d admitted workload before stale PodGroups were absent: %+v",
						pass+1, stored.Status.InstanceStatuses)
				}
			}
			if len(deleted) != int(replicas) {
				t.Fatalf("deleted PodGroups = %d, want %d", len(deleted), replicas)
			}
		})
	}
}

func TestReconcile_MultiToSinglePodGroupCleanupCountsTerminatingAgainstBudget(t *testing.T) {
	const replicas = int32(4)
	ir := baselineIR("llama-engine", "podgroup-transition-held-budget", replicas)
	ir.Finalizers = []string{TeardownFinalizer}
	objects := make([]client.Object, 0, replicas+1)
	objects = append(objects, ir)
	for index := int32(0); index < replicas; index++ {
		name := query.PodGroupName(ir.Spec.ParentRef.Name,
			v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), index)
		pg := ownedPodGroupForIR(ir, name, index)
		pg.Finalizers = []string{"test.ome.io/hold"}
		objects = append(objects, pg)
	}

	r, c := newReconciler(t, objects...)
	r.APIReader = c
	r.GangSchedulingAvailable = true
	budget := int32(2)
	r.ScaleDownPodBatchSize = ptr.To(intstr.FromInt32(budget))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	for pass := 1; pass <= 2; pass++ {
		result, err := r.Reconcile(context.Background(), req)
		if err != nil {
			t.Fatalf("cleanup pass %d: %v", pass, err)
		}
		if result.RequeueAfter != testScaleDownRequeueInterval {
			t.Fatalf("cleanup pass %d must poll, got %+v", pass, result)
		}
		terminating := 0
		for index := int32(0); index < replicas; index++ {
			name := query.PodGroupName(ir.Spec.ParentRef.Name,
				v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), index)
			pg := &schedulingv1alpha1.PodGroup{}
			if err := c.Get(context.Background(), types.NamespacedName{Namespace: ir.Namespace, Name: name}, pg); err != nil {
				t.Fatalf("cleanup pass %d get PodGroup %d: %v", pass, index, err)
			}
			if pg.DeletionTimestamp != nil {
				terminating++
			}
		}
		if terminating != int(budget) {
			t.Fatalf("cleanup pass %d has %d Terminating PodGroups, want %d", pass, terminating, budget)
		}
	}
}

func TestReconcile_MultiToSinglePodGroupRetainsLiveInstanceWithoutGroupLabel(t *testing.T) {
	ir := baselineIR("llama-engine", "podgroup-transition-live", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index:           0,
		Incarnation:     1,
		Phase:           v1beta1.OMENativeInstanceReady,
		PodCount:        1,
		ReadyPodCount:   1,
		ServingPodCount: 1,
		ActiveOrdinal:   0,
	}}
	pod := podForIR(ir, 0, "default", 0, true, true)
	delete(pod.Labels, query.LabelPodGroup)
	pgName := query.PodGroupName(ir.Spec.ParentRef.Name,
		v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), 0)
	pg := ownedPodGroupForIR(ir, pgName, 0)
	pg.Finalizers = []string{"test.ome.io/hold"}
	r, c := newReconciler(t, ir, pod, pg)
	r.GangSchedulingAvailable = true

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	retained := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pg), retained); err != nil {
		t.Fatalf("live Instance PodGroup was deleted: %v", err)
	}
	if retained.DeletionTimestamp != nil {
		t.Fatal("live Instance PodGroup entered deletion without its PodGroup-name label")
	}
}

func TestReconcile_MultiToSinglePodGroupRejectsMalformedOwnedPodIndex(t *testing.T) {
	ir := baselineIR("llama-engine", "podgroup-transition-invalid-index", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceReady,
	}}
	pod := podForIR(ir, 0, "default", 0, true, true)
	delete(pod.Labels, query.LabelPodGroup)
	pod.Labels[query.LabelInstanceIdx] = "malformed"
	pgName := query.PodGroupName(ir.Spec.ParentRef.Name,
		v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), 0)
	pg := ownedPodGroupForIR(ir, pgName, 0)
	pg.Finalizers = []string{"test.ome.io/hold"}
	r, c := newReconciler(t, ir, pod, pg)
	r.GangSchedulingAvailable = true

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
	if err == nil || !strings.Contains(err.Error(), "authoritative stale-PodGroup snapshot") {
		t.Fatalf("Reconcile error = %v, want malformed owned Pod rejection", err)
	}
	retained := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pg), retained); err != nil {
		t.Fatalf("malformed Pod evidence removed PodGroup: %v", err)
	}
	if retained.DeletionTimestamp != nil {
		t.Fatal("malformed Pod evidence started PodGroup deletion")
	}
}

func TestReconcile_MultiToSinglePodGroupSkipsStaleDeleteOwnedRebound(t *testing.T) {
	cached := baselineIR("llama-engine", "podgroup-transition-rebound", 1)
	cached.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index:       0,
		Incarnation: 2,
		Phase:       v1beta1.OMENativeInstanceDeleting,
		Operation: &v1beta1.InstanceOperation{
			ID:   "delete-stale",
			Type: v1beta1.InstanceOperationDelete,
			Step: "Drain",
		},
	}}
	live := cached.DeepCopy()
	live.Status.InstanceStatuses[0].Operation.ID = "delete-current"
	pgName := query.PodGroupName(live.Spec.ParentRef.Name,
		v1beta1convert.ComponentTypeToWorkload(live.Spec.Component), 0)
	pg := ownedPodGroupForIR(live, pgName, 0)
	pg.Finalizers = []string{"test.ome.io/hold"}
	scheme := testScheme(t)
	liveClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(live, pg).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithIndex(&schedulingv1alpha1.PodGroup{}, workloadgang.PodGroupControllerUIDIndexField, workloadgang.PodGroupControllerUIDIndexExtractor).
		Build()
	staleReader := &firstStaleInferenceReplicaReader{Reader: liveClient, stale: cached}
	r := &Reconciler{
		Client:                  &staleReadingClient{Client: liveClient, reader: staleReader},
		APIReader:               liveClient,
		Log:                     logf.Log.WithName("test"),
		InstanceStatusTarget:    irstatus.EncodingDenseV1,
		Expectations:            workloadtypes.NewExpectations(),
		GangSchedulingAvailable: true,
	}

	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cached)})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("stale Delete identity must replan immediately, got %+v", result)
	}
	retained := &schedulingv1alpha1.PodGroup{}
	if err := liveClient.Get(context.Background(), client.ObjectKeyFromObject(pg), retained); err != nil {
		t.Fatalf("stale prerequisite deleted rebound PodGroup: %v", err)
	}
	if retained.DeletionTimestamp != nil {
		t.Fatal("stale prerequisite started PodGroup deletion before Delete ownership preflight")
	}
	stored := &v1beta1.InferenceReplica{}
	if err := liveClient.Get(context.Background(), client.ObjectKeyFromObject(live), stored); err != nil {
		t.Fatalf("get live IR: %v", err)
	}
	if got := stored.Status.InstanceStatuses[0].Operation.ID; got != "delete-current" {
		t.Fatalf("stale Delete identity changed live owner: got %q", got)
	}
}

// TestReconcile_StatusAggregator_RollsUpCounters pins the aggregator:
// with three Instance entries (2 Ready, 1 Creating) the Component-level
// Replicas / ReadyReplicas should reflect the per-Instance state after
// one reconcile pass.
func TestReconcile_StatusAggregator_RollsUpCounters(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 3)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0},
		{Index: 2, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
			PodCount: 1, ReadyPodCount: 0, ServingPodCount: 0, ActiveOrdinal: 0},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	pod1 := podForIR(ir, 1, "default", 0, true, true)
	pod2 := podForIR(ir, 2, "default", 0, false, false)
	r, c := newReconciler(t, ir, pod0, pod1, pod2)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())
	g.Expect(got.Status.Replicas).To(gomega.Equal(int32(3)),
		"Replicas counter should match the InstanceStatuses entry count")
	g.Expect(got.Status.ReadyReplicas).To(gomega.Equal(int32(2)),
		"ReadyReplicas counter should reflect the 2 Ready Instances")
	g.Expect(got.Status.ServingReplicas).To(gomega.Equal(int32(2)),
		"ServingReplicas counter should reflect the 2 Serving Instances")
}

// TestReconcile_NilPodSpec_NoRevisionEnsured pins the defensive
// nil-PodSpec branch: a Runner with an empty PodSpec (no containers)
// produces a non-nil PodSpec so EnsureControllerRevision can run;
// this test verifies that the IR builder doesn't crash on the
// PodSpec=nil short-circuit (which is dead code in production but
// kept as a safety guard).
func TestReconcile_NilPodSpec_NoRevisionEnsured(t *testing.T) {
	g := gomega.NewWithT(t)
	// Build an IR with no Runners — webhook would reject this in
	// production (Runners has +kubebuilder:validation:MinItems=1) but
	// the reconciler's defensive nil-PodSpec branch must still produce
	// no panic.
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.Runners = nil
	r, _ := newReconciler(t, ir)
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	// An IR with no Runners produces a desired PodSpec=nil; workload
	// Create returns immediately and the status writer stamps
	// Replicas=0 (no Instances). Either no error or a build-plan
	// error is acceptable; what's critical is NO panic.
	if err == nil {
		// fine — soft path
		return
	}
	// Sanity: the error path should be a build-plan or workload error,
	// not an internal Go panic message.
	g.Expect(err.Error()).NotTo(gomega.ContainSubstring("runtime error"))
}

// podNames extracts the names from a slice of pods for assertion
// readability.
func podNames(pods []corev1.Pod) []string {
	out := make([]string, 0, len(pods))
	for _, p := range pods {
		out = append(out, p.Name)
	}
	return out
}

// A deferred status-write failure must not skip the retention sweep:
// the sweep is best-effort against the last committed status and the
// tail must stay symmetric with the non-nil-primary-error path. The
// EndpointSlice List interceptor fails only the aggregator's
// availability read, so the primary reconcile succeeds and the failure
// surfaces purely through the deferred tail.
func TestReconcile_StatusWriteFailureStillSweepsRevisions(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	// Retention rides the per-IR spec limit so the sweep is configured
	// without wiring a clientset.
	ir.Spec.RevisionHistoryLimit = ptr.To(int32(testRevisionRetention))

	liveCR := seedControllerRevision(ir, "live", 1)
	ir.Status.CurrentRevision = liveCR.Name

	const extra = 5
	nonLive := make([]*appsv1.ControllerRevision, 0, testRevisionRetention+extra)
	for i := 0; i < testRevisionRetention+extra; i++ {
		nonLive = append(nonLive, seedControllerRevision(ir, fmt.Sprintf("nonlive%02d", i), int64(i+2)))
	}
	objs := []client.Object{ir, liveCR}
	for _, cr := range nonLive {
		objs = append(objs, cr)
	}

	boom := errors.New("endpointslice list unavailable")
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(objs...).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*discoveryv1.EndpointSliceList); ok {
					return boom
				}
				return cl.List(ctx, list, opts...)
			},
		}).
		Build()
	r := &Reconciler{
		Client:               c,
		APIReader:            c,
		Log:                  logf.Log.WithName("test"),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
		Expectations:         workloadtypes.NewExpectations(),
	}

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).To(gomega.HaveOccurred(), "the status-write failure must still surface")
	g.Expect(err.Error()).To(gomega.ContainSubstring("write status"))

	survivors := listRevisionNames(t, c, ir.Namespace)
	g.Expect(survivors).To(gomega.HaveKey(liveCR.Name))
	for i := 0; i < extra; i++ {
		g.Expect(survivors).NotTo(gomega.HaveKey(nonLive[i].Name),
			"retention sweep must run even when the deferred status write fails")
	}
}

// reconcileRelocationDirectives loads the projection-path ledger via
// the CACHED client — the steady-state hot path must not pay a live
// GET per pass. The ledger here exists ONLY behind APIReader, so an
// empty exclusion map proves the cached client is the load source.
func TestReconcileRelocationDirectives_ProjectionUsesCachedClient(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate}},
	}
	r, _ := newReconciler(t, ir)

	readerClient := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
	ledger := &audit.Ledger{}
	ledger.UpsertEntry(directiveEntry("u0", "engine", 0, "n1"))
	if err := audit.PersistLedgerForOwner(context.Background(), readerClient, ir, irGVK, ledger); err != nil {
		t.Fatalf("seed live-reader ledger: %v", err)
	}
	r.APIReader = readerClient

	if got := r.reconcileRelocationDirectives(context.Background(), logf.Log.WithName("test"), ir, nil, 3); got != nil {
		t.Fatalf("exclusions: got %v want nil (projection must read the cache, where no ledger exists)", got)
	}
}

func TestTerminalFinalizationOwned_GangSourceMarkerSurvivesRemovalRetry(t *testing.T) {
	surgeIndex := int32(7)
	observed := workloadtypes.WorkloadObservedState{
		InstanceStatuses: []workloadtypes.InstanceStatus{
			{
				Index: 3,
				Operation: &workloadtypes.InstanceOperation{
					Type:       workloadtypes.InstanceOperationUpdate,
					Step:       workloadtypes.UpdateStepSurgeDrain,
					SurgeIndex: &surgeIndex,
				},
			},
			{
				Index: surgeIndex,
				Operation: &workloadtypes.InstanceOperation{
					Type: workloadtypes.InstanceOperationUpdate,
					Step: workloadtypes.UpdateStepGangSurgeTargetCleanup,
				},
			},
		},
	}

	owned := TerminalFinalizationOwned(observed)
	if _, found := owned[3]; !found {
		t.Fatal("persisted gang source cleanup marker did not suppress PodGroup ensure")
	}
	if _, found := owned[surgeIndex]; !found {
		t.Fatal("persisted gang target cleanup marker did not suppress PodGroup ensure")
	}

	observed.InstanceStatuses[0].Operation.Step = workloadtypes.UpdateStepSurge
	observed.InstanceStatuses[1].Operation.Step = workloadtypes.UpdateStepGangSurgeTarget
	if _, found := TerminalFinalizationOwned(observed)[3]; found {
		t.Fatal("pre-terminal gang source unexpectedly suppressed PodGroup ensure")
	}
	if _, found := TerminalFinalizationOwned(observed)[surgeIndex]; found {
		t.Fatal("pre-terminal gang target unexpectedly suppressed PodGroup ensure")
	}
}

func TestTerminalFinalizationOwned_MigrationAndOrdinaryDelete(t *testing.T) {
	const index int32 = 4
	tests := []struct {
		name     string
		observed workloadtypes.WorkloadObservedState
		want     bool
	}{
		{
			name: "draining migration owns finalization",
			observed: workloadtypes.WorkloadObservedState{Migrations: []workloadtypes.MigrationRecord{{
				SourceInstance: index,
				Phase:          workloadtypes.MigrationPhaseDraining,
			}}},
			want: true,
		},
		{
			name: "surge-ready migration does not own finalization",
			observed: workloadtypes.WorkloadObservedState{Migrations: []workloadtypes.MigrationRecord{{
				SourceInstance: index,
				Phase:          workloadtypes.MigrationPhaseSurgeReady,
			}}},
		},
		{
			name: "completed migration does not own finalization",
			observed: workloadtypes.WorkloadObservedState{Migrations: []workloadtypes.MigrationRecord{{
				SourceInstance: index,
				Phase:          workloadtypes.MigrationPhaseCompleted,
			}}},
		},
		{
			name: "ordinary delete owns finalization",
			observed: workloadtypes.WorkloadObservedState{InstanceStatuses: []workloadtypes.InstanceStatus{{
				Index: index,
				Phase: workloadtypes.InstancePhaseDeleting,
				Operation: &workloadtypes.InstanceOperation{
					Type: workloadtypes.InstanceOperationDelete,
				},
			}}},
			want: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, found := TerminalFinalizationOwned(test.observed)[index]
			if found != test.want {
				t.Fatalf("terminal ownership: got %v want %v", found, test.want)
			}
		})
	}
}

// The gang-member-loss rebuild below Ready, driven through the adapter.
//
// Outside Phase=Ready the rebuild trigger compares the live pods of an
// Instance against the pod count the row RECORDS, and that counter is
// written only by the adapter's status publication — never by
// workload.Reconcile. A harness that drives the engine alone can never
// put a complete count on a row whose pods are already gone, so these
// two arrows are covered here, where the published counter is part of
// the persisted status the reconcile reads.

// gangLossIR is a two-pod Instance (one leader, one worker) under the
// RecreateInstanceOnPodRestart policy, its single row parked at Pending
// with the published pod count reporting the complete gang.
func gangLossIR(name, namespace string) *v1beta1.InferenceReplica {
	ir := baselineIR(name, namespace, 1)
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}},
		}}},
		{Name: v1beta1.RunnerNameWorker, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}},
		}}},
	}
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{
		RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance),
	}
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstancePending,
		PodCount:    2,
	}}
	return ir
}

// instanceRow reads the single Instance row back off the stored IR.
func instanceRow(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) v1beta1.OMENativeInstanceStatus {
	t.Helper()
	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if len(fresh.Status.InstanceStatuses) != 1 {
		t.Fatalf("instance statuses: %+v", fresh.Status.InstanceStatuses)
	}
	return fresh.Status.InstanceStatuses[0]
}

// TestRestart_PendingGangMemberTerminal_RebuildsInstance drives the
// rebuild off a terminal member: the row still reports both pods, but
// one of them is Failed and therefore holds no capacity, so the survivor
// is drained and the gang rebuilt at a bumped incarnation.
//
// Arrows: T-pending-terminal-restart
func TestRestart_PendingGangMemberTerminal_RebuildsInstance(t *testing.T) {
	ir := gangLossIR("llama-engine", "prod")
	survivor := podForIR(ir, 0, string(v1beta1.RunnerNameLeader), 0, true, true)
	terminal := podForIR(ir, 0, string(v1beta1.RunnerNameWorker), 0, false, false)
	terminal.Status.Phase = corev1.PodFailed
	r, c := newReconciler(t, ir, survivor, terminal)
	rec := record.NewFakeRecorder(32)
	r.Recorder = rec

	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	row := instanceRow(t, c, ir)
	if row.Phase != v1beta1.OMENativeInstanceRestarting ||
		row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationRestart || row.Operation.Step != "Drain" {
		t.Fatalf("terminal gang member must open a Restart Drain, got %+v (op %+v)", row, row.Operation)
	}
	if len(eventsContaining(drainEvents(rec), "gang member lost")) == 0 {
		t.Errorf("the RestartTriggered event must name the loss")
	}
}

// TestRestart_PendingGangMemberLost_RebuildsOnceRetryBlockIsDue drives
// the rebuild off the retry clock: the partial gang is rebuilt on the
// pass where the RetryBlock recorded against its revision has come due,
// and is not while the block still denies the revision.
//
// While the block denies, no whole-gang rebuild opens: below Ready the
// repair answers to the revision's RetryBlock, and a Held block denies
// the Create pass's fill of the missing member at that revision as well,
// so the held case records a row that waits on the record.
//
// Arrows: T-pending-gang-restart
func TestRestart_PendingGangMemberLost_RebuildsOnceRetryBlockIsDue(t *testing.T) {
	for _, tc := range []struct {
		name          string
		block         v1beta1.RetryBlockState
		nextRetryAt   *metav1.Time
		wantRestarted bool
	}{
		{name: "due", block: v1beta1.RetryBlockBackoff, nextRetryAt: ptr.To(metav1.NewTime(time.Now().Add(-time.Minute))), wantRestarted: true},
		{name: "held", block: v1beta1.RetryBlockHeld, wantRestarted: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := time.Now()
			ir := gangLossIR("llama-engine", "prod")
			survivor := podForIR(ir, 0, string(v1beta1.RunnerNameLeader), 0, true, true)
			worker := podForIR(ir, 0, string(v1beta1.RunnerNameWorker), 0, true, true)
			hash := query.RevisionFromName(targetRevisionNameFor(t, ir)).Hash()
			survivor.Labels[query.LabelRevisionHash] = hash
			worker.Labels[query.LabelRevisionHash] = hash
			r, c := newReconciler(t, ir, survivor, worker)
			r.Clock = clocktesting.NewFakeClock(base)
			r.Recorder = record.NewFakeRecorder(32)
			request := ctrl.Request{NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}}

			// One settling pass names the revision the gang runs, which is
			// the revision a rebuild would re-materialize and therefore the
			// one a RetryBlock has to answer for.
			if _, err := r.Reconcile(context.Background(), request); err != nil {
				t.Fatalf("settle Reconcile: %v", err)
			}
			fresh := &v1beta1.InferenceReplica{}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh); err != nil {
				t.Fatalf("get IR: %v", err)
			}
			blocked := fresh.Status.UpdateRevision
			if blocked == "" {
				t.Fatalf("no update revision on the settled IR: %+v", fresh.Status)
			}
			fresh.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
				Index:           0,
				Incarnation:     1,
				Phase:           v1beta1.OMENativeInstancePending,
				PodCount:        2,
				RunningRevision: blocked,
			}}
			fresh.Status.RetryBlocks = []v1beta1.RetryBlock{{
				TargetRevision:  blocked,
				State:           tc.block,
				AttemptsStarted: 1,
				NextRetryAt:     tc.nextRetryAt,
			}}
			if err := c.Status().Update(context.Background(), fresh); err != nil {
				t.Fatalf("seed the row: %v", err)
			}
			// The worker is gone: one of the two recorded pods is lost.
			if err := c.Delete(context.Background(), worker); err != nil {
				t.Fatalf("lose the worker: %v", err)
			}
			r.Expectations = workloadtypes.NewExpectations()

			if _, err := r.Reconcile(context.Background(), request); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			row := instanceRow(t, c, ir)
			restarted := row.Phase == v1beta1.OMENativeInstanceRestarting &&
				row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationRestart && row.Operation.Step == "Drain"
			if restarted != tc.wantRestarted {
				t.Fatalf("restarted=%v want %v; row %+v (op %+v)", restarted, tc.wantRestarted, row, row.Operation)
			}
		})
	}
}

// reconcileForReadyTimeout runs one pass over a fresh IR and returns the
// stored object. lifecycleJSON of "" leaves the operator ConfigMap
// unwired, which is how an operator who supplies no lifecycle block at
// all is seen from inside the controller.
func reconcileForReadyTimeout(t *testing.T, ir *v1beta1.InferenceReplica, lifecycleJSON string) (*v1beta1.InferenceReplica, []string) {
	t.Helper()
	g := gomega.NewWithT(t)
	r, c := newReconciler(t, ir)
	rec := record.NewFakeRecorder(16)
	r.Recorder = rec
	if lifecycleJSON != "" {
		withLifecycleConfig(r, lifecycleJSON)
	}

	key := client.ObjectKeyFromObject(ir)
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	stored := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, stored)).To(gomega.Succeed())
	return stored, drainEvents(rec)
}

func conditionOfType(conds []metav1.Condition, condType string) *metav1.Condition {
	for i := range conds {
		if conds[i].Type == condType {
			return &conds[i]
		}
	}
	return nil
}

// TestInstanceReadyTimeout_UnconfiguredOpensWithNoDeadline pins the
// honest-unconfigured contract: with no readiness window at either level
// the Create operation opens with NO deadline — never one equal to its
// own start, which the next pass would read as elapsed — and the
// Component says so through a condition and a Warning event.
func TestInstanceReadyTimeout_UnconfiguredOpensWithNoDeadline(t *testing.T) {
	g := gomega.NewWithT(t)

	stored, events := reconcileForReadyTimeout(t, baselineIR("llama-engine", "default", 1), "")

	g.Expect(stored.Status.InstanceStatuses).To(gomega.HaveLen(1))
	op := stored.Status.InstanceStatuses[0].Operation
	g.Expect(op).NotTo(gomega.BeNil())
	g.Expect(op.Deadline.IsZero()).To(gomega.BeTrue(),
		"an unconfigured readiness window must open the operation with no deadline")

	cond := conditionOfType(stored.Status.Conditions, string(workloadtypes.ConditionInstanceReadyTimeoutUnconfigured))
	g.Expect(cond).NotTo(gomega.BeNil())
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue))
	g.Expect(cond.Reason).To(gomega.Equal(string(workloadtypes.ReasonInstanceReadyTimeoutUnconfigured)))
	g.Expect(eventsContaining(events, string(workloadtypes.EventReasonInstanceReadyTimeoutUnconfigured))).To(gomega.HaveLen(1))
}

// TestInstanceReadyTimeout_ConfigSuppliesTheWindow pins the fallback: a
// Component that sets none of its own takes the operator's
// lifecycle.instanceReadyTimeout, and the condition clears.
func TestInstanceReadyTimeout_ConfigSuppliesTheWindow(t *testing.T) {
	g := gomega.NewWithT(t)

	before := time.Now()
	stored, events := reconcileForReadyTimeout(t, baselineIR("llama-engine", "default", 1),
		`{"instanceReadyTimeout":"30m"}`)

	g.Expect(stored.Status.InstanceStatuses).To(gomega.HaveLen(1))
	op := stored.Status.InstanceStatuses[0].Operation
	g.Expect(op).NotTo(gomega.BeNil())
	g.Expect(op.Deadline.Time).To(gomega.BeTemporally("~", before.Add(30*time.Minute), time.Minute))

	cond := conditionOfType(stored.Status.Conditions, string(workloadtypes.ConditionInstanceReadyTimeoutUnconfigured))
	g.Expect(cond).NotTo(gomega.BeNil())
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse))
	g.Expect(cond.Reason).To(gomega.Equal(string(workloadtypes.ReasonInstanceReadyTimeoutConfigured)))
	g.Expect(eventsContaining(events, string(workloadtypes.EventReasonInstanceReadyTimeoutUnconfigured))).To(gomega.BeEmpty())
}

// TestInstanceReadyTimeout_SpecWinsOverConfig pins the precedence: an
// explicit per-resource window overrides the operator's.
func TestInstanceReadyTimeout_SpecWinsOverConfig(t *testing.T) {
	g := gomega.NewWithT(t)

	ir := baselineIR("llama-engine", "default", 1)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{
		InstanceReadyTimeout: &metav1.Duration{Duration: 5 * time.Minute},
	}

	before := time.Now()
	stored, _ := reconcileForReadyTimeout(t, ir, `{"instanceReadyTimeout":"30m"}`)

	g.Expect(stored.Status.InstanceStatuses).To(gomega.HaveLen(1))
	op := stored.Status.InstanceStatuses[0].Operation
	g.Expect(op).NotTo(gomega.BeNil())
	g.Expect(op.Deadline.Time).To(gomega.BeTemporally("~", before.Add(5*time.Minute), time.Minute))
}

func TestReportInstanceReadyTimeout_GenerationMoveWritesNothing(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx := context.Background()
	ir := baselineIR("example-engine", "default", 2)
	live, writes := newCountingStatusClient(t, 0, ir)
	r := &Reconciler{Client: live, APIReader: live, Log: logf.Log.WithName("test"), InstanceStatusTarget: irstatus.EncodingDenseV1}
	report := func(replica *v1beta1.InferenceReplica) {
		input := workloadtypes.ReconcileInput{WriteAggregateCondition: buildWriteAggregateCondition(r.statusWriter(), r.liveReader(), replica)}
		r.reportInstanceReadyTimeout(ctx, r.Log, replica, input, 3*time.Minute)
	}
	report(ir)
	g.Expect(*writes).To(gomega.Equal(1))
	stored := getFreshIR(t, r, ir)
	condType := string(workloadtypes.ConditionInstanceReadyTimeoutUnconfigured)
	first := conditionOfType(stored.Status.Conditions, condType)
	g.Expect(first).NotTo(gomega.BeNil())
	g.Expect(first.Status).To(gomega.Equal(metav1.ConditionFalse))

	scaled := stored.DeepCopy()
	scaled.Spec.Replicas = ptr.To[int32](4)
	scaled.Generation++
	g.Expect(live.Update(ctx, scaled)).To(gomega.Succeed())
	report(scaled)
	g.Expect(*writes).To(gomega.Equal(1), "scaling from 2 to 4 leaves the readiness deadline unchanged")
	second := conditionOfType(getFreshIR(t, r, scaled).Status.Conditions, condType)
	g.Expect(second).To(gomega.Equal(first))
	report(scaled)
	g.Expect(*writes).To(gomega.Equal(1))
}

func TestReconcileDenseV1IsUnchangedByTheDecoder(t *testing.T) {
	ctx := context.Background()
	ir := decodeFixtureIR()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	plain, cPlain := newReconciler(t, ir.DeepCopy())
	bounded, cBounded := newReconciler(t, ir.DeepCopy())
	bounded.InstanceStatusDecoder = irstatus.NewDecoder(8)
	// Both reconciles stamp the attempts they open at "now"; a second
	// boundary between the two runs would otherwise make the published
	// timestamps differ for a reason unrelated to the decoder.
	fixed := clocktesting.NewFakeClock(time.Now())
	plain.Clock, bounded.Clock = fixed, fixed

	resPlain, errPlain := plain.Reconcile(ctx, req)
	resBounded, errBounded := bounded.Reconcile(ctx, req)
	if resPlain != resBounded || (errPlain == nil) != (errBounded == nil) {
		t.Fatalf("a configured bound must not change DenseV1 reconciliation: %+v/%v vs %+v/%v", resPlain, errPlain, resBounded, errBounded)
	}
	storedPlain, storedBounded := &v1beta1.InferenceReplica{}, &v1beta1.InferenceReplica{}
	if err := cPlain.Get(ctx, req.NamespacedName, storedPlain); err != nil {
		t.Fatal(err)
	}
	if err := cBounded.Get(ctx, req.NamespacedName, storedBounded); err != nil {
		t.Fatal(err)
	}
	storedPlain.Status.Conditions, storedBounded.Status.Conditions = nil, nil
	if !equality.Semantic.DeepEqual(storedPlain.Status, storedBounded.Status) {
		t.Fatalf("published DenseV1 status differs with a configured bound:\n plain:   %+v\n bounded: %+v", storedPlain.Status, storedBounded.Status)
	}
}

// TestReconcileMetadataWriteKeepsDecodedRows pins the in-memory object after
// the entry pass's finalizer write: the API response carries the stored
// representation, so a ColumnarV2 object must be decoded again before the
// lifecycle observes it. A ColumnarV2-stored object under the ColumnarV2
// target must plan exactly what its DenseV1 twin plans; observing an empty
// row set would recreate every Instance.
func TestReconcileMetadataWriteKeepsDecodedRows(t *testing.T) {
	ctx := context.Background()
	dense := fixtureIRWithRows("llama-engine", uniformFixtureRows(64))
	if len(dense.Finalizers) != 0 {
		t.Fatal("fixture must start without the teardown finalizer")
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(dense)}

	rDense, cDense := newReconciler(t, dense.DeepCopy())
	denseResult, err := rDense.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("dense reconcile: %v", err)
	}
	rColumnar, cColumnar := newColumnarReconciler(t, columnarTwin(t, dense))
	columnarResult, err := rColumnar.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("columnar reconcile: %v", err)
	}
	if columnarResult != denseResult {
		t.Fatalf("results differ by stored encoding: dense %+v, columnar %+v", denseResult, columnarResult)
	}

	rowsOf := func(r *Reconciler) ([]v1beta1.OMENativeInstanceStatus, []string) {
		ir := &v1beta1.InferenceReplica{}
		if _, err := irstatus.GetDecoded(ctx, r.cachedReader(), req.NamespacedName, ir); err != nil {
			t.Fatalf("decoded read: %v", err)
		}
		return ir.Status.InstanceStatuses, ir.Finalizers
	}
	denseRows, denseFinalizers := rowsOf(rDense)
	columnarRows, columnarFinalizers := rowsOf(rColumnar)
	if len(denseFinalizers) != 1 || !reflect.DeepEqual(denseFinalizers, columnarFinalizers) {
		t.Fatalf("finalizer write differs: dense %v, columnar %v", denseFinalizers, columnarFinalizers)
	}
	if len(columnarRows) != len(denseRows) {
		t.Fatalf("row count differs: dense %d, columnar %d", len(denseRows), len(columnarRows))
	}
	for i := range denseRows {
		want, got := denseRows[i], columnarRows[i]
		if want.Index != got.Index || want.Phase != got.Phase || (want.Operation == nil) != (got.Operation == nil) ||
			(want.Operation != nil && want.Operation.Type != got.Operation.Type) {
			t.Fatalf("lifecycle decision differs at row %d: dense phase %s op %+v, columnar phase %s op %+v", i, want.Phase, want.Operation, got.Phase, got.Operation)
		}
	}
	if got, want := len(listPods(t, cColumnar, dense.Namespace)), len(listPods(t, cDense, dense.Namespace)); got != want {
		t.Fatalf("Pod effect differs: dense %d, columnar %d", want, got)
	}
}

// The force-delete sweep inside the migration source drain, driven
// through the adapter.
//
// The sweep runs after the surge has passed its rotation and
// availability gates, and the availability half reads the row's PodCount
// and AvailablePodCount — counters only the adapter's status publication
// writes. Driving the arrow therefore needs a walk that publishes them,
// which is what this full-loop reconcile does.

// TestReconcile_MigrationSourceWedged_ForceDeletesAndCompletes drives the
// migration whose source pods never leave: the kubelet behind them is
// gone, so the graceful delete the drain issues leaves a Terminating
// object nothing will ever clear. With lifecycle.forceDelete configured
// the drain force-deletes them at grace zero and the migration completes
// on the resulting absence.
func TestReconcile_MigrationSourceWedged_ForceDeletesAndCompletes(t *testing.T) {
	base := time.Now()
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ome-container", Image: "test:v1",
				Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}}},
		}}},
		{Name: v1beta1.RunnerNameWorker, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ome-container", Image: "test:v1",
				Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}}},
		}}},
	}

	// The kubelet behind the source Instance is gone: its pods keep the
	// deletion timestamp the graceful delete stamped and no finalizer,
	// and only a grace-zero delete takes them out. The fake client cannot
	// store a DeletionTimestamp without finalizers, so the wedge is held
	// here and presented on every List, the way the apiserver would.
	wedged := map[string]metav1.Time{}
	var forced []string
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(ir).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithIndex(&schedulingv1alpha1.PodGroup{}, workloadgang.PodGroupControllerUIDIndexField, workloadgang.PodGroupControllerUIDIndexExtractor).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if err := cl.List(ctx, list, opts...); err != nil {
					return err
				}
				pl, ok := list.(*corev1.PodList)
				if !ok {
					return nil
				}
				for i := range pl.Items {
					if dt, stuck := wedged[pl.Items[i].Name]; stuck {
						pl.Items[i].DeletionTimestamp = &dt
					}
				}
				return nil
			},
			Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				pod, ok := obj.(*corev1.Pod)
				if !ok {
					return cl.Delete(ctx, obj, opts...)
				}
				do := &client.DeleteOptions{}
				for _, o := range opts {
					o.ApplyToDelete(do)
				}
				if do.GracePeriodSeconds != nil && *do.GracePeriodSeconds == 0 {
					forced = append(forced, pod.Name)
					return cl.Delete(ctx, obj, opts...)
				}
				if pod.Labels[query.LabelInstanceIdx] == "0" {
					// Graceful delete on a pod whose node is dead: the
					// object stays, overdue from the instant of the request.
					wedged[pod.Name] = metav1.NewTime(base.Add(-10 * time.Minute))
					return nil
				}
				return cl.Delete(ctx, obj, opts...)
			},
		}).
		Build()

	rec := record.NewFakeRecorder(256)
	r := &Reconciler{
		Client:                   c,
		APIReader:                c,
		Log:                      logf.Log.WithName("test"),
		InstanceStatusTarget:     irstatus.EncodingDenseV1,
		Expectations:             workloadtypes.NewExpectations(),
		ScaleDownRequeueInterval: testScaleDownRequeueInterval,
		Recorder:                 rec,
		Clock:                    clocktesting.NewFakeClock(base),
		GangSchedulingAvailable:  true,
	}
	withLifecycleConfig(r, `{"audit":{"maxInFlightMigrations":3,"maxMigrationsPerWindow":10,"window":"1h"},`+
		`"forceDelete":{"overdueSlack":"2m","nodeUnreachableThreshold":"5m"}}`)

	ctx := context.Background()
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	var events []string
	step := func(tag string) {
		r.Expectations = workloadtypes.NewExpectations()
		if _, err := r.Reconcile(ctx, request); err != nil {
			t.Fatalf("%s reconcile: %v", tag, err)
		}
		events = append(events, drainEvents(rec)...)
		gangMigSimulate(t, c, ir.Namespace, ir.Spec.ParentRef.Name)
	}
	get := func() *v1beta1.InferenceReplica {
		fresh := &v1beta1.InferenceReplica{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(ir), fresh); err != nil {
			t.Fatalf("get IR: %v", err)
		}
		return fresh
	}

	for i := 0; i < 10; i++ {
		step("startup")
	}
	if fresh := get(); len(fresh.Status.InstanceStatuses) != 1 ||
		fresh.Status.InstanceStatuses[0].Phase != v1beta1.OMENativeInstanceReady {
		t.Fatalf("gang did not reach Ready: %+v", fresh.Status.InstanceStatuses)
	}

	fresh := get()
	fresh.Status.Migrations = []v1beta1.MigrationStatus{{
		RequestUUID:    "mig-source-wedged",
		Trigger:        v1beta1.MigrationTriggerManual,
		Phase:          v1beta1.MigrationPhaseAccepted,
		SourceInstance: 0,
		FromNode:       gangMigSourceNode,
		Reason:         "test",
		StartedAt:      metav1.NewTime(base),
		Deadline:       metav1.NewTime(base.Add(30 * time.Minute)),
	}}
	if err := c.Status().Update(ctx, fresh); err != nil {
		t.Fatalf("seed migration record: %v", err)
	}

	completed := false
	for i := 0; i < 30 && !completed; i++ {
		step("migration")
		got := get()
		if len(got.Status.Migrations) != 1 {
			t.Fatalf("migration record count: %+v", got.Status.Migrations)
		}
		switch got.Status.Migrations[0].Phase {
		case v1beta1.MigrationPhaseCompleted:
			completed = true
		case v1beta1.MigrationPhaseFailed:
			t.Fatalf("migration failed: %+v", got.Status.Migrations[0])
		}
	}
	if !completed {
		got := get()
		t.Fatalf("migration never completed: record=%+v instances=%+v wedged=%v forced=%v",
			got.Status.Migrations[0], got.Status.InstanceStatuses, wedged, forced)
	}

	if len(wedged) == 0 {
		t.Fatal("the source pods were never wedged, so the sweep was not the thing that cleared them")
	}
	for name := range wedged {
		if !containsString(forced, name) {
			t.Errorf("wedged source pod %s was not force-deleted at grace zero; forced=%v", name, forced)
		}
	}
	if len(eventsContaining(events, string(workloadtypes.EventReasonPodForceDeleted))) == 0 {
		t.Errorf("the sweep must warn PodForceDeleted; events=%v", events)
	}
	if got := get(); len(got.Status.InstanceStatuses) != 1 || got.Status.InstanceStatuses[0].Index == 0 {
		t.Errorf("only the promoted surge survives, got %+v", got.Status.InstanceStatuses)
	}
}

func containsString(values []string, want string) bool {
	for _, v := range values {
		if strings.EqualFold(v, want) {
			return true
		}
	}
	return false
}

// Full-loop gang migration walk through the real Reconcile dispatch
// (plan build, EnsurePodGroups, Migrate op, guarded status seams)
// against a lockstep-simulated environment: scheduler binding, kubelet
// readiness (gate-aware PodReady), the coordination layer's
// per-revision routing Service, and the endpointslice controller.
//
// The walk crosses the window the ops-level fixtures cannot reach: the
// plan releases the source index the moment the surge is promoted
// Ready, while the migration record is still Draining. The completion
// tail must keep computing the gang-shaped desired pod set from the
// surge's own plan entry — losing the shape collapses the surge to the
// single-pod fallback, renders a spurious "default" runner pod that
// can never enter the leader-only routing rotation, and parks the
// record at Draining forever.

const (
	gangMigSourceNode = "node-a"
	gangMigOtherNode  = "node-b"
)

// gangMigSimulate advances the simulated environment one step:
// binds unscheduled pods (the source leader to gangMigSourceNode,
// everything else — including the NotIn[source-node] surge — to
// gangMigOtherNode), flips ContainersReady, computes PodReady as
// ContainersReady AND the ome.io/serving gate (kubelet's readiness-gate
// contract), and mirrors pod state into EndpointSlices for the
// per-revision routing Service (leaders only, ready follows PodReady)
// and the component headless Service (all pods, publishNotReadyAddresses
// semantics).
func gangMigSimulate(t *testing.T, c client.Client, ns, isvcName string) {
	t.Helper()
	ctx := context.Background()
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(ns)); err != nil {
		t.Fatalf("sim list pods: %v", err)
	}

	leadersByHash := map[string][]*corev1.Pod{}
	all := []*corev1.Pod{}
	for i := range pods.Items {
		p := &pods.Items[i]
		all = append(all, p)
		if p.DeletionTimestamp != nil {
			continue
		}
		if p.Spec.NodeName == "" {
			node := gangMigOtherNode
			if p.Labels[query.LabelRunner] == "leader" && p.Labels[query.LabelInstanceIdx] == "0" {
				node = gangMigSourceNode
			}
			// A kubelet implies a Node: a pod bound to a Node the cluster
			// does not hold is read as gone and removed. The simulated
			// nodes stopped reporting long ago, so a force-delete policy
			// reads a pod left Terminating on either as unreachable; nothing else in
			// these stories reads node health.
			nodeObj := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node}, Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
				Type: corev1.NodeReady, Status: corev1.ConditionUnknown, LastTransitionTime: metav1.NewTime(time.Unix(0, 0)),
			}}}}
			if err := c.Create(ctx, nodeObj); err != nil && !apierrors.IsAlreadyExists(err) {
				t.Fatalf("sim create node: %v", err)
			}
			p.Spec.NodeName = node
			if err := c.Update(ctx, p); err != nil {
				t.Fatalf("sim bind pod: %v", err)
			}
		}
		changed := gangMigSetCond(p, corev1.ContainersReady, corev1.ConditionTrue)
		ready := corev1.ConditionFalse
		if podreadiness.IsServing(p) {
			ready = corev1.ConditionTrue
		}
		changed = gangMigSetCond(p, corev1.PodReady, ready) || changed
		p.Status.Phase = corev1.PodRunning
		if changed {
			if err := c.Status().Update(ctx, p); err != nil {
				t.Fatalf("sim kubelet status: %v", err)
			}
		}
		if p.Labels[query.LabelRunner] == "leader" {
			if hash := p.Labels[query.LabelRevisionHash]; hash != "" {
				leadersByHash[hash] = append(leadersByHash[hash], p)
			}
		}
	}

	for hash, leaders := range leadersByHash {
		svcName := query.PerRevisionServiceName(isvcName, workloadtypes.ComponentEngine, hash)
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: svcName}}
		if err := c.Get(ctx, client.ObjectKeyFromObject(svc), svc); apierrors.IsNotFound(err) {
			svc.Spec = corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "http", Port: 8080}}}
			if err := c.Create(ctx, svc); err != nil {
				t.Fatalf("sim create routing svc: %v", err)
			}
		}
		eps := make([]discoveryv1.Endpoint, 0, len(leaders))
		for i, p := range leaders {
			podReady := gangMigHasCond(p, corev1.PodReady, corev1.ConditionTrue)
			eps = append(eps, discoveryv1.Endpoint{
				Addresses: []string{fmt.Sprintf("10.0.0.%d", i+1)},
				Conditions: discoveryv1.EndpointConditions{
					Ready:       ptr.To(podReady && p.DeletionTimestamp == nil),
					Serving:     ptr.To(podReady),
					Terminating: ptr.To(p.DeletionTimestamp != nil),
				},
				TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: p.Namespace, Name: p.Name, UID: p.UID},
			})
		}
		gangMigUpsertSlice(t, c, ns, svcName, eps)
	}

	headless := query.HeadlessServiceName(isvcName, workloadtypes.ComponentEngine)
	eps := make([]discoveryv1.Endpoint, 0, len(all))
	for i, p := range all {
		eps = append(eps, discoveryv1.Endpoint{
			Addresses: []string{fmt.Sprintf("10.0.1.%d", i+1)},
			Conditions: discoveryv1.EndpointConditions{
				Ready:       ptr.To(p.DeletionTimestamp == nil),
				Serving:     ptr.To(true),
				Terminating: ptr.To(p.DeletionTimestamp != nil),
			},
			TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: p.Namespace, Name: p.Name, UID: p.UID},
		})
	}
	gangMigUpsertSlice(t, c, ns, headless, eps)
}

func gangMigUpsertSlice(t *testing.T, c client.Client, ns, svcName string, eps []discoveryv1.Endpoint) {
	t.Helper()
	ctx := context.Background()
	name := svcName + "-sim"
	existing := &discoveryv1.EndpointSlice{}
	err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, existing)
	if apierrors.IsNotFound(err) {
		slice := &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: ns, Name: name,
				Labels: map[string]string{discoveryv1.LabelServiceName: svcName},
			},
			AddressType: discoveryv1.AddressTypeIPv4,
			Endpoints:   eps,
		}
		if cerr := c.Create(ctx, slice); cerr != nil {
			t.Fatalf("sim create slice: %v", cerr)
		}
		return
	}
	if err != nil {
		t.Fatalf("sim get slice: %v", err)
	}
	existing.Endpoints = eps
	if uerr := c.Update(ctx, existing); uerr != nil {
		t.Fatalf("sim update slice: %v", uerr)
	}
}

func gangMigSetCond(p *corev1.Pod, ct corev1.PodConditionType, st corev1.ConditionStatus) bool {
	for i := range p.Status.Conditions {
		if p.Status.Conditions[i].Type == ct {
			if p.Status.Conditions[i].Status == st {
				return false
			}
			p.Status.Conditions[i].Status = st
			p.Status.Conditions[i].LastTransitionTime = metav1.Now()
			return true
		}
	}
	p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{
		Type: ct, Status: st, LastTransitionTime: metav1.Now(),
	})
	return true
}

func gangMigHasCond(p *corev1.Pod, ct corev1.PodConditionType, st corev1.ConditionStatus) bool {
	for _, cond := range p.Status.Conditions {
		if cond.Type == ct {
			return cond.Status == st
		}
	}
	return false
}

// The walk also carries the migration tail to its end: the surge promotes
// to Ready on the source's revision with its pin cleared, and the drained
// source's row is then removed with the record stamped Completed.
func TestReconcile_GangMigrationCompletesAfterSourcePlanRelease(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ome-container", Image: "test:v1",
				Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}}},
		}}},
		{Name: v1beta1.RunnerNameWorker, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ome-container", Image: "test:v1",
				Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}}},
		}}},
	}
	r, c := newReconciler(t, ir)
	withMigrationCapacityConfig(r)
	r.GangSchedulingAvailable = true
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	ctx := context.Background()

	get := func() *v1beta1.InferenceReplica {
		fresh := &v1beta1.InferenceReplica{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(ir), fresh); err != nil {
			t.Fatalf("get IR: %v", err)
		}
		return fresh
	}
	// One reconcile + one environment step; expectations are reset first
	// (a fresh cache reads as satisfied — the informer-caught-up state).
	step := func(tag string) {
		r.Expectations = workloadtypes.NewExpectations()
		if _, err := r.Reconcile(ctx, request); err != nil {
			t.Fatalf("%s reconcile: %v", tag, err)
		}
		gangMigSimulate(t, c, ir.Namespace, ir.Spec.ParentRef.Name)
	}

	for i := 0; i < 10; i++ {
		step("startup")
	}
	fresh := get()
	if len(fresh.Status.InstanceStatuses) != 1 || fresh.Status.InstanceStatuses[0].Phase != v1beta1.OMENativeInstanceReady {
		t.Fatalf("gang did not reach Ready: %+v", fresh.Status.InstanceStatuses)
	}

	// Accept-shaped record: migrate the gang off the leader's node.
	fresh.Status.Migrations = []v1beta1.MigrationStatus{{
		RequestUUID:    "mig-gang-release",
		Trigger:        v1beta1.MigrationTriggerManual,
		Phase:          v1beta1.MigrationPhaseAccepted,
		SourceInstance: 0,
		FromNode:       gangMigSourceNode,
		Reason:         "test",
		StartedAt:      metav1.Now(),
		Deadline:       metav1.NewTime(time.Now().Add(30 * time.Minute)),
	}}
	if err := c.Status().Update(ctx, fresh); err != nil {
		t.Fatalf("seed migration record: %v", err)
	}

	completed := false
	for i := 0; i < 30 && !completed; i++ {
		step("migration")
		got := get()
		if len(got.Status.Migrations) != 1 {
			t.Fatalf("migration record count: %+v", got.Status.Migrations)
		}
		switch got.Status.Migrations[0].Phase {
		case v1beta1.MigrationPhaseCompleted:
			completed = true
		case v1beta1.MigrationPhaseFailed:
			t.Fatalf("migration failed: %+v", got.Status.Migrations[0])
		}
	}
	if !completed {
		got := get()
		t.Fatalf("migration never completed: record=%+v instances=%+v",
			got.Status.Migrations[0], got.Status.InstanceStatuses)
	}

	// Exactly the promoted surge survives, unpinned.
	got := get()
	if len(got.Status.InstanceStatuses) != 1 {
		t.Fatalf("instance statuses after completion: %+v", got.Status.InstanceStatuses)
	}
	surge := got.Status.InstanceStatuses[0]
	if surge.Index == 0 || surge.Phase != v1beta1.OMENativeInstanceReady || surge.Operation != nil {
		t.Fatalf("promoted surge shape: %+v", surge)
	}

	// The surge kept the gang shape end to end: one leader + one worker,
	// no single-pod-fallback "default" runner pod, and no source pod left.
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(ir.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	runners := map[string]int{}
	for i := range pods.Items {
		p := pods.Items[i]
		if p.Labels[query.LabelInstanceIdx] == "0" {
			t.Fatalf("source gang pod survived completion: %s", p.Name)
		}
		runners[p.Labels[query.LabelRunner]]++
	}
	if runners["default"] != 0 || runners["leader"] != 1 || runners["worker"] != 1 {
		t.Fatalf("surge runner layout: %+v", runners)
	}
}

// directiveRevision is the revision the test directives were recorded
// for; an exclusion binds rebuilds at that revision only.
const directiveRevision = "llama-engine-rev1"

// directiveEntry builds one terminal relocation-directive ledger row.
func directiveEntry(uid, component string, idx int32, node string) audit.Entry {
	return audit.Entry{
		RequestUUID:    uid,
		Component:      component,
		SourceInstance: idx,
		Phase:          audit.PhaseCompleted,
		Reason:         audit.ReasonAutoRecover,
		Outcome:        audit.OutcomeRelocateRecreate,
		FromNode:       node,
		Revision:       directiveRevision,
		StartedAt:      time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC).Format(time.RFC3339),
	}
}

// excludedNodeNames flattens a projected exclusion list to its node names.
func excludedNodeNames(exclusions []workloadtypes.NodeExclusion) []string {
	var nodes []string
	for _, exclusion := range exclusions {
		nodes = append(nodes, exclusion.Node)
	}
	return nodes
}

// reconcileRelocationDirectives projects the exclusion map from the
// ledger's AutoRecover directives, bounded to the most recent
// autoMigrateBudget DISTINCT nodes per instance, scoped to the IR's
// component, and ignoring non-AutoRecover rows.
func TestReconcileRelocationDirectives_BuildsBoundedExclusionMap(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate}},
	}
	r, c := newReconciler(t, ir)

	ledger := &audit.Ledger{}
	// Five directives for instance 0 — dedup happens BEFORE the budget
	// window, so the repeated n4 doesn't shrink the memory: the last
	// three DISTINCT nodes {n2,n3,n4} survive.
	for i, node := range []string{"n1", "n2", "n3", "n4", "n4"} {
		ledger.UpsertEntry(directiveEntry(fmt.Sprintf("u%d", i), "engine", 0, node))
	}
	// Noise: other component + non-AutoRecover operator migration.
	ledger.UpsertEntry(directiveEntry("dec", "decoder", 0, "n9"))
	ledger.UpsertEntry(audit.Entry{RequestUUID: "op1", Component: "engine", SourceInstance: 0,
		Phase: audit.PhaseStarted, Reason: "fragmentation", FromNode: "n8",
		StartedAt: time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC).Format(time.RFC3339)})
	if err := audit.PersistLedgerForOwner(context.Background(), c, ir, irGVK, ledger); err != nil {
		t.Fatalf("seed ledger: %v", err)
	}

	got := r.reconcileRelocationDirectives(context.Background(), logf.Log.WithName("test"), ir, nil, 3)
	if len(got) != 1 {
		t.Fatalf("map: got %v want exactly instance 0", got)
	}
	nodes := excludedNodeNames(got[0])
	if len(nodes) != 3 || nodes[0] != "n2" || nodes[1] != "n3" || nodes[2] != "n4" {
		t.Errorf("instance 0 exclusions: got %v want [n2 n3 n4] (last 3 distinct nodes)", nodes)
	}
	for _, exclusion := range got[0] {
		if exclusion.Revision != directiveRevision {
			t.Errorf("exclusion %v: want the directive's revision %q", exclusion, directiveRevision)
		}
	}

	// Budget 0 (unconfigured) → no exclusions at all.
	if got := r.reconcileRelocationDirectives(context.Background(), logf.Log.WithName("test"), ir, nil, 0); got != nil {
		t.Errorf("budget 0: got %v want nil", got)
	}
}

// An instance observed Phase=Ready with no in-flight Operation has
// proven its placement: its AutoRecover directives are pruned from the
// persisted ledger (success-prune mirror of the RetryBlock prune) and
// drop out of the exclusion map. Foreign entries survive.
func TestReconcileRelocationDirectives_PrunesOnReady(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
		{Index: 1, Phase: v1beta1.OMENativeInstanceUpdating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate}},
	}
	r, c := newReconciler(t, ir)

	ledger := &audit.Ledger{}
	ledger.UpsertEntry(directiveEntry("u0", "engine", 0, "n1"))
	ledger.UpsertEntry(directiveEntry("u1", "engine", 1, "n2"))
	if err := audit.PersistLedgerForOwner(context.Background(), c, ir, irGVK, ledger); err != nil {
		t.Fatalf("seed ledger: %v", err)
	}

	got := r.reconcileRelocationDirectives(context.Background(), logf.Log.WithName("test"), ir, nil, 3)
	if len(got) != 1 || len(got[1]) != 1 || got[1][0].Node != "n2" {
		t.Fatalf("map: got %v want only instance 1 → [n2] (instance 0 pruned on Ready)", got)
	}

	// The prune persisted: instance 0's directive is gone from the CM,
	// instance 1's survives.
	after, err := audit.LoadLedgerForOwner(context.Background(), c, ir)
	if err != nil {
		t.Fatalf("reload ledger: %v", err)
	}
	if audit.CountAutoRecoverAttempts(after, "engine", 0) != 0 {
		t.Errorf("instance 0 directives not pruned: %+v", after.Entries)
	}
	if audit.CountAutoRecoverAttempts(after, "engine", 1) != 1 {
		t.Errorf("instance 1 directives must survive: %+v", after.Entries)
	}
}

// The prune-persist branch re-loads the ledger LIVE and re-prunes
// before writing: the persist writes the snapshot wholesale, so basing
// it on a lagged cache would drop rows written concurrently by sibling
// IRs. The sibling decoder row here exists ONLY behind APIReader and
// must survive the persisted prune.
func TestReconcileRelocationDirectives_PrunePersistsFromLiveSnapshot(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
		{Index: 1, Phase: v1beta1.OMENativeInstanceUpdating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate}},
	}
	r, c := newReconciler(t, ir)

	cached := &audit.Ledger{}
	cached.UpsertEntry(directiveEntry("u0", "engine", 0, "n1"))
	cached.UpsertEntry(directiveEntry("u1", "engine", 1, "n2"))
	if err := audit.PersistLedgerForOwner(context.Background(), c, ir, irGVK, cached); err != nil {
		t.Fatalf("seed cached ledger: %v", err)
	}
	readerClient := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
	live := &audit.Ledger{}
	live.UpsertEntry(directiveEntry("u0", "engine", 0, "n1"))
	live.UpsertEntry(directiveEntry("u1", "engine", 1, "n2"))
	live.UpsertEntry(directiveEntry("dec", "decoder", 0, "n9"))
	if err := audit.PersistLedgerForOwner(context.Background(), readerClient, ir, irGVK, live); err != nil {
		t.Fatalf("seed live ledger: %v", err)
	}
	r.APIReader = readerClient

	got := r.reconcileRelocationDirectives(context.Background(), logf.Log.WithName("test"), ir, nil, 3)
	if len(got) != 1 || len(got[1]) != 1 || got[1][0].Node != "n2" {
		t.Fatalf("map: got %v want only instance 1 → [n2]", got)
	}

	after, err := audit.LoadLedgerForOwner(context.Background(), c, ir)
	if err != nil {
		t.Fatalf("reload ledger: %v", err)
	}
	if audit.CountAutoRecoverAttempts(after, "engine", 0) != 0 {
		t.Errorf("instance 0 directives not pruned: %+v", after.Entries)
	}
	if audit.CountAutoRecoverAttempts(after, "engine", 1) != 1 {
		t.Errorf("instance 1 directives must survive: %+v", after.Entries)
	}
	if audit.CountAutoRecoverAttempts(after, "decoder", 0) != 1 {
		t.Errorf("sibling decoder row must survive the wholesale persist: %+v", after.Entries)
	}
}

// failingGetReader errors every Get — stands in for a live re-load
// failure inside the prune-persist branch.
type failingGetReader struct{ client.Reader }

func (failingGetReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return fmt.Errorf("live read down")
}

// A live re-load failure in the persist branch fails open: the
// projection still uses the cache-pruned in-memory view, and the
// persisted ledger stays untouched so the prune retries next pass.
func TestReconcileRelocationDirectives_LiveReloadFailureSkipsPersist(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
		{Index: 1, Phase: v1beta1.OMENativeInstanceUpdating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate}},
	}
	r, c := newReconciler(t, ir)

	ledger := &audit.Ledger{}
	ledger.UpsertEntry(directiveEntry("u0", "engine", 0, "n1"))
	ledger.UpsertEntry(directiveEntry("u1", "engine", 1, "n2"))
	if err := audit.PersistLedgerForOwner(context.Background(), c, ir, irGVK, ledger); err != nil {
		t.Fatalf("seed ledger: %v", err)
	}
	r.APIReader = failingGetReader{}

	got := r.reconcileRelocationDirectives(context.Background(), logf.Log.WithName("test"), ir, nil, 3)
	if len(got) != 1 || len(got[1]) != 1 || got[1][0].Node != "n2" {
		t.Fatalf("map: got %v want only instance 1 → [n2] (cache-pruned view)", got)
	}

	after, err := audit.LoadLedgerForOwner(context.Background(), c, ir)
	if err != nil {
		t.Fatalf("reload ledger: %v", err)
	}
	if audit.CountAutoRecoverAttempts(after, "engine", 0) != 1 {
		t.Errorf("persist must be skipped on live re-load failure (prune retries next pass): %+v", after.Entries)
	}
}

// autoRecord builds one born-terminal Auto migration status record.
func autoRecord(uuid string, idx int32, node string, startedAt time.Time) v1beta1.MigrationStatus {
	started := metav1.NewTime(startedAt)
	completed := started
	return v1beta1.MigrationStatus{
		RequestUUID:    uuid,
		Trigger:        v1beta1.MigrationTriggerAuto,
		SourceInstance: idx,
		FromNode:       node,
		Phase:          v1beta1.MigrationPhaseRelocated,
		Attempt:        1,
		Reason:         audit.ReasonAutoRecover,
		StartedAt:      started,
		Deadline:       started,
		CompletedAt:    &completed,
	}
}

// The success touch: an instance observed Ready with no in-flight
// Operation stamps Succeeded=true + CompletedAt on its NEWEST
// un-Succeeded Auto record only — older un-Succeeded records and other
// instances' records stay untouched — while the same pass prunes the
// instance's ledger rows. The asymmetry is deliberate: ledger =
// working memory for exclusions (pruned on Ready), record = visible
// history (persists until the trim window).
func TestReconcileRelocationDirectives_SuccessTouchStampsNewestAutoRecord(t *testing.T) {
	t0 := time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC)
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
		{Index: 1, Phase: v1beta1.OMENativeInstanceUpdating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate}},
	}
	ir.Status.Migrations = []v1beta1.MigrationStatus{
		autoRecord("u-old", 0, "n1", t0.Add(-10*time.Minute)),
		autoRecord("u-new", 0, "n2", t0.Add(-5*time.Minute)),
		autoRecord("u-other", 1, "n3", t0.Add(-5*time.Minute)),
	}
	r, c := newReconciler(t, ir)

	ledger := &audit.Ledger{}
	ledger.UpsertEntry(directiveEntry("u-old", "engine", 0, "n1"))
	ledger.UpsertEntry(directiveEntry("u-new", "engine", 0, "n2"))
	ledger.UpsertEntry(directiveEntry("u-other", "engine", 1, "n3"))
	if err := audit.PersistLedgerForOwner(context.Background(), c, ir, irGVK, ledger); err != nil {
		t.Fatalf("seed ledger: %v", err)
	}

	got := r.reconcileRelocationDirectives(context.Background(), logf.Log.WithName("test"), ir, nil, 3)
	if len(got) != 1 || len(got[1]) != 1 || got[1][0].Node != "n3" {
		t.Fatalf("exclusion map: got %v want only instance 1 → [n3]", got)
	}

	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh); err != nil {
		t.Fatalf("re-read IR: %v", err)
	}
	byUUID := map[string]v1beta1.MigrationStatus{}
	for _, e := range fresh.Status.Migrations {
		byUUID[e.RequestUUID] = e
	}
	newest := byUUID["u-new"]
	if newest.Succeeded == nil || !*newest.Succeeded {
		t.Errorf("u-new Succeeded: got %v want true (newest record for the Ready instance)", newest.Succeeded)
	}
	if newest.CompletedAt == nil || !newest.CompletedAt.Time.After(t0.Add(-5*time.Minute)) {
		t.Errorf("u-new CompletedAt: got %v want restamped at success time", newest.CompletedAt)
	}
	if older := byUUID["u-old"]; older.Succeeded != nil {
		t.Errorf("u-old Succeeded: got %v want nil (only the newest record is stamped)", *older.Succeeded)
	}
	if other := byUUID["u-other"]; other.Succeeded != nil {
		t.Errorf("u-other Succeeded: got %v want nil (instance 1 is not Ready)", *other.Succeeded)
	}
	if len(ir.Status.Migrations) != 3 || ir.Status.Migrations[1].Succeeded == nil {
		t.Errorf("in-memory mirror: got %+v want the committed stamp mirrored back", ir.Status.Migrations)
	}

	// The ledger rows for instance 0 pruned in the same pass; the
	// status records persist — the asymmetry under test.
	after, err := audit.LoadLedgerForOwner(context.Background(), c, ir)
	if err != nil {
		t.Fatalf("reload ledger: %v", err)
	}
	if audit.CountAutoRecoverAttempts(after, "engine", 0) != 0 {
		t.Errorf("instance 0 ledger rows must prune on Ready: %+v", after.Entries)
	}
	if audit.CountAutoRecoverAttempts(after, "engine", 1) != 1 {
		t.Errorf("instance 1 ledger rows must survive: %+v", after.Entries)
	}
}

// Crash-window heal: the ledger rows were already pruned (prior pass
// crashed between the prune persist and the stamp) — the success touch
// still fires because it is keyed on the status records, not the
// ledger.
func TestReconcileRelocationDirectives_SuccessTouchIndependentOfLedger(t *testing.T) {
	t0 := time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
	}
	ir.Status.Migrations = []v1beta1.MigrationStatus{autoRecord("u-orphan", 0, "n1", t0)}
	r, c := newReconciler(t, ir)

	// No ledger seeded at all.
	if got := r.reconcileRelocationDirectives(context.Background(), logf.Log.WithName("test"), ir, nil, 3); got != nil {
		t.Fatalf("exclusion map: got %v want nil (empty ledger)", got)
	}

	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh); err != nil {
		t.Fatalf("re-read IR: %v", err)
	}
	if len(fresh.Status.Migrations) != 1 || fresh.Status.Migrations[0].Succeeded == nil || !*fresh.Status.Migrations[0].Succeeded {
		t.Errorf("record: got %+v want u-orphan stamped Succeeded=true without any ledger rows", fresh.Status.Migrations)
	}
}

func TestStampAutoRelocationSuccess_SameNameReplacementUntouched(t *testing.T) {
	t0 := time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC)
	stale := baselineIR("llama-engine", "prod", 1)
	stale.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
	}
	stale.Status.Migrations = []v1beta1.MigrationStatus{autoRecord("u-stale", 0, "n1", t0)}

	replacement := stale.DeepCopy()
	replacement.UID = "replacement-uid"
	r, c := newReconciler(t, replacement)

	err := r.stampAutoRelocationSuccess(context.Background(), stale)
	if !errors.Is(err, workloadtypes.ErrStatusOwnerGone) {
		t.Fatalf("stamp error: got %v want ErrStatusOwnerGone", err)
	}

	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(replacement), fresh); err != nil {
		t.Fatalf("re-read replacement: %v", err)
	}
	if got := fresh.Status.Migrations[0].Succeeded; got != nil {
		t.Fatalf("replacement Succeeded: got %v want nil", *got)
	}
	if got := stale.Status.Migrations[0].Succeeded; got != nil {
		t.Fatalf("stale in-memory Succeeded: got %v want nil", *got)
	}
}

// A Ready instance with an in-flight Operation (e.g. a fresh update
// just stamped) is NOT pruned — only settled Ready-no-op instances
// reset their relocation memory.
func TestReconcileRelocationDirectives_ReadyWithOpNotPruned(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate,
				StartedAt: metav1.NewTime(time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC))}},
	}
	r, c := newReconciler(t, ir)
	ledger := &audit.Ledger{}
	ledger.UpsertEntry(directiveEntry("u0", "engine", 0, "n1"))
	if err := audit.PersistLedgerForOwner(context.Background(), c, ir, irGVK, ledger); err != nil {
		t.Fatalf("seed ledger: %v", err)
	}

	got := r.reconcileRelocationDirectives(context.Background(), logf.Log.WithName("test"), ir, nil, 3)
	if len(got) != 1 || len(got[0]) != 1 || got[0][0].Node != "n1" {
		t.Fatalf("map: got %v want instance 0 → [n1] (no prune while op in flight)", got)
	}
}

// A directive that carries no revision keeps its place in the Instance's
// relocation budget but projects no exclusion: a rebuild at any revision
// is free to land where there is room.
func TestReconcileRelocationDirectives_RevisionlessDirectiveExcludesNothing(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate}},
	}
	r, c := newReconciler(t, ir)
	ledger := &audit.Ledger{}
	legacy := directiveEntry("u0", "engine", 0, "n1")
	legacy.Revision = ""
	ledger.UpsertEntry(legacy)
	if err := audit.PersistLedgerForOwner(context.Background(), c, ir, irGVK, ledger); err != nil {
		t.Fatalf("seed ledger: %v", err)
	}

	if got := r.reconcileRelocationDirectives(context.Background(), logf.Log.WithName("test"), ir, nil, 3); got != nil {
		t.Fatalf("map: got %v want nil (a directive with no revision excludes nothing)", got)
	}
	after, err := audit.LoadLedgerForOwner(context.Background(), c, ir)
	if err != nil {
		t.Fatalf("reload ledger: %v", err)
	}
	if audit.CountAutoRecoverAttempts(after, "engine", 0) != 1 {
		t.Errorf("budget: got %d want 1 (the directive still counts)", audit.CountAutoRecoverAttempts(after, "engine", 0))
	}
}

// A released directive — its rebuild found no node with room — projects
// no exclusion, while the budget it spent stays spent.
func TestReconcileRelocationDirectives_ReleasedDirectiveExcludesNothing(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceCreating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate}},
	}
	r, c := newReconciler(t, ir)
	ledger := &audit.Ledger{}
	ledger.UpsertEntry(directiveEntry("u0", "engine", 0, "n1"))
	ledger.UpsertEntry(directiveEntry("u1", "engine", 0, "n2"))
	if released := audit.ReleaseAutoRecoverExclusions(ledger, "engine", 0, directiveRevision); len(released) != 2 {
		t.Fatalf("release: got %v want both nodes", released)
	}
	if err := audit.PersistLedgerForOwner(context.Background(), c, ir, irGVK, ledger); err != nil {
		t.Fatalf("seed ledger: %v", err)
	}

	if got := r.reconcileRelocationDirectives(context.Background(), logf.Log.WithName("test"), ir, nil, 3); got != nil {
		t.Fatalf("map: got %v want nil (released directives exclude nothing)", got)
	}
	after, err := audit.LoadLedgerForOwner(context.Background(), c, ir)
	if err != nil {
		t.Fatalf("reload ledger: %v", err)
	}
	if audit.CountAutoRecoverAttempts(after, "engine", 0) != 2 {
		t.Errorf("budget: got %d want 2 (released directives still count)", audit.CountAutoRecoverAttempts(after, "engine", 0))
	}
}

func TestBumpCollisionCount_SameNameReplacementUntouched(t *testing.T) {
	stale := baselineIR("llama-engine", "prod", 1)
	replacement := stale.DeepCopy()
	replacement.UID = "replacement-uid"
	count := int32(7)
	replacement.Status.CollisionCount = &count
	r, c := newReconciler(t, replacement)

	bumped, err := r.bumpCollisionCount(context.Background(), stale)
	if !errors.Is(err, workloadtypes.ErrStatusOwnerGone) {
		t.Fatalf("bump error: got %v want ErrStatusOwnerGone", err)
	}
	if bumped != nil {
		t.Fatalf("bumped count: got %d want nil", *bumped)
	}

	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(replacement), fresh); err != nil {
		t.Fatalf("re-read replacement: %v", err)
	}
	if fresh.Status.CollisionCount == nil || *fresh.Status.CollisionCount != count {
		t.Fatalf("replacement CollisionCount: got %v want %d", fresh.Status.CollisionCount, count)
	}
	if stale.Status.CollisionCount != nil {
		t.Fatalf("stale in-memory CollisionCount: got %d want nil", *stale.Status.CollisionCount)
	}
}

func TestParseExcludedAnnotationKeys(t *testing.T) {
	g := gomega.NewWithT(t)

	g.Expect(v1beta1convert.ExcludedAnnotationKeys(&v1beta1.InferenceReplica{})).To(gomega.BeNil(),
		"no annotation -> nil")

	ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
		constants.RevisionExcludedAnnotationKeysAnnotationKey: "a,b,,c",
	}}}
	got := v1beta1convert.ExcludedAnnotationKeys(ir)
	g.Expect(got).To(gomega.HaveLen(3), "empty split entries are dropped")
	g.Expect(got).To(gomega.HaveKey("a"))
	g.Expect(got).To(gomega.HaveKey("b"))
	g.Expect(got).To(gomega.HaveKey("c"))
}

func TestStripExcludedAnnotations(t *testing.T) {
	g := gomega.NewWithT(t)

	// nil excluded -> same pointer, untouched.
	meta := &metav1.ObjectMeta{Annotations: map[string]string{"a": "1"}}
	g.Expect(v1beta1convert.StripExcludedAnnotations(meta, nil)).To(gomega.BeIdenticalTo(meta))

	// nil meta -> nil.
	g.Expect(v1beta1convert.StripExcludedAnnotations(nil, map[string]struct{}{"x": {}})).To(gomega.BeNil())

	excluded := map[string]struct{}{"drop": {}}
	in := &metav1.ObjectMeta{
		Labels:      map[string]string{"l": "1"},
		Annotations: map[string]string{"keep": "1", "drop": "2"},
	}
	out := v1beta1convert.StripExcludedAnnotations(in, excluded)
	g.Expect(out).NotTo(gomega.BeIdenticalTo(in), "must return a copy, not mutate in place")
	g.Expect(out.Annotations).To(gomega.HaveKey("keep"))
	g.Expect(out.Annotations).NotTo(gomega.HaveKey("drop"))
	g.Expect(in.Annotations).To(gomega.HaveKey("drop"),
		"input must be untouched — pod rendering still uses the full annotation set")
	g.Expect(out.Labels).To(gomega.HaveKeyWithValue("l", "1"), "labels must be preserved")

	// nothing to drop -> same pointer (no needless copy).
	g.Expect(v1beta1convert.StripExcludedAnnotations(in, map[string]struct{}{"absent": {}})).
		To(gomega.BeIdenticalTo(in))
}

// TestRevisionHashStableUnderExcludedAnnotations verifies inherited ISVC annotations do not
// affect revision identity while component annotations remain hash inputs.
func TestRevisionHashStableUnderExcludedAnnotations(t *testing.T) {
	g := gomega.NewWithT(t)
	podSpec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img:1"}}}

	base := &metav1.ObjectMeta{
		Labels:      map[string]string{"app": "x"},
		Annotations: map[string]string{"ome.io/declared": "1"},
	}
	baseHash, _, err := revision.HashWithWorker(podSpec, nil, base, nil, "uid")
	g.Expect(err).NotTo(gomega.HaveOccurred())

	// Projected metadata retains the inherited annotation for pod rendering.
	withAmbient := &metav1.ObjectMeta{
		Labels: map[string]string{"app": "x"},
		Annotations: map[string]string{
			"ome.io/declared":                     "1",
			"editor.example.com/resource-version": "v1beta1",
		},
	}
	excluded := v1beta1convert.ExcludedAnnotationKeys(&v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
			constants.RevisionExcludedAnnotationKeysAnnotationKey: "editor.example.com/resource-version",
		}},
	})

	strippedHash, _, err := revision.HashWithWorker(
		podSpec, nil, v1beta1convert.StripExcludedAnnotations(withAmbient, excluded), nil, "uid")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(strippedHash).To(gomega.Equal(baseHash),
		"an excluded inherited annotation must not change the revision hash")

	// The unfiltered metadata remains a distinct revision input.
	unstrippedHash, _, err := revision.HashWithWorker(podSpec, nil, withAmbient, nil, "uid")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(unstrippedHash).NotTo(gomega.Equal(baseHash),
		"the inherited annotation must change the hash before filtering")

	// A component annotation remains part of the revision identity.
	declaredChanged := &metav1.ObjectMeta{
		Labels:      map[string]string{"app": "x"},
		Annotations: map[string]string{"ome.io/declared": "2"},
	}
	declHash, _, err := revision.HashWithWorker(
		podSpec, nil, v1beta1convert.StripExcludedAnnotations(declaredChanged, excluded), nil, "uid")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(declHash).NotTo(gomega.Equal(baseHash),
		"a deliberate declared-annotation change must still produce a new revision")
}

// TestRevisionHashUnchangedByIROperatorVerbAnnotations verifies the
// InferenceReplica operator verbs (release-held-revision, reset-instances)
// never mint a revision: stamped on the IR object they are not hash
// inputs at all, and even inherited onto the pod-template metadata they
// are filtered as lifecycle annotations. Each hash is computed on a fresh
// Reconciler so the memoization cache cannot mask a drift.
func TestRevisionHashUnchangedByIROperatorVerbAnnotations(t *testing.T) {
	podSpec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img:1"}}}
	templateMeta := &metav1.ObjectMeta{Annotations: map[string]string{"ome.io/declared": "1"}}
	input := workloadtypes.ReconcileInput{DesiredSpec: workloadtypes.WorkloadDesiredSpec{
		PodSpec:               podSpec,
		PodTemplateObjectMeta: templateMeta,
	}}
	ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{
		Name: "engine", Namespace: "default", UID: "ir-uid", Generation: 1,
	}}
	verbs := map[string]string{
		constants.ReleaseHeldRevisionAnnotationKey: "llama-engine-aaaaaaaa",
		constants.ResetInstancesAnnotationKey:      "13,14",
	}
	for key, val := range verbs {
		t.Run(key, func(t *testing.T) {
			g := gomega.NewWithT(t)

			baseHash, _, err := (&Reconciler{}).revisionHash(ir, input, nil, "scope-uid")
			g.Expect(err).NotTo(gomega.HaveOccurred())

			annotated := ir.DeepCopy()
			annotated.Annotations = map[string]string{key: val}
			objectHash, _, err := (&Reconciler{}).revisionHash(annotated, input, nil, "scope-uid")
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(objectHash).To(gomega.Equal(baseHash),
				"%s on the IR object must not change the revision", key)

			inherited := input
			inherited.DesiredSpec.PodTemplateObjectMeta = &metav1.ObjectMeta{Annotations: map[string]string{
				"ome.io/declared": "1",
				key:               val,
			}}
			templateHash, _, err := (&Reconciler{}).revisionHash(ir, inherited, nil, "scope-uid")
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(templateHash).To(gomega.Equal(baseHash),
				"%s inherited onto the pod template must be filtered from the revision", key)
		})
	}
}

func TestRevisionHashCacheInvalidatesWhenExcludedAnnotationsChange(t *testing.T) {
	g := gomega.NewWithT(t)
	const inheritedKey = "editor.example.com/resource-version"

	podSpec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img:1"}}}
	meta := &metav1.ObjectMeta{Annotations: map[string]string{inheritedKey: "v1beta1"}}
	input := workloadtypes.ReconcileInput{DesiredSpec: workloadtypes.WorkloadDesiredSpec{
		PodSpec:               podSpec,
		PodTemplateObjectMeta: meta,
	}}
	ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{
		Name:       "engine",
		Namespace:  "default",
		UID:        "ir-uid",
		Generation: 1,
	}}
	r := &Reconciler{}

	initialHash, _, err := r.revisionHash(ir, input, nil, "scope-uid")
	g.Expect(err).NotTo(gomega.HaveOccurred())

	ir.Annotations = map[string]string{
		constants.RevisionExcludedAnnotationKeysAnnotationKey: inheritedKey,
	}
	updatedHash, _, err := r.revisionHash(ir, input, nil, "scope-uid")
	g.Expect(err).NotTo(gomega.HaveOccurred())

	expectedMeta := v1beta1convert.StripExcludedAnnotations(meta, map[string]struct{}{inheritedKey: {}})
	expectedHash, _, err := revision.HashWithWorkerAndTopology(
		podSpec, nil, expectedMeta, "", nil, "scope-uid")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(initialHash).NotTo(gomega.Equal(expectedHash))
	g.Expect(updatedHash).To(gomega.Equal(expectedHash))
}

func TestReconcileUnresolvedPlacementLimitCannotAcknowledge(t *testing.T) {
	for _, tt := range []struct {
		name  string
		limit *int32
	}{
		{name: "pruned limit"},
		{name: "zero limit", limit: ptr.To[int32](0)},
		{name: "negative limit", limit: ptr.To[int32](-1)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ir := baselineIR("engine", "team-a", 3)
			ir.Generation = 2
			ir.Status.ObservedGeneration = 1
			ir.Status.PlacementObservedGeneration = 1
			ir.Spec.PlacementExecution = &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a", PauseSurge: true}
			ir.Spec.PlacementReplicaLimit = tt.limit
			r, c := newReconciler(t, ir)
			before := &v1beta1.InferenceReplica{}
			if err := c.Get(t.Context(), client.ObjectKeyFromObject(ir), before); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err == nil {
				t.Fatal("unresolved limit executed")
			}
			after := &v1beta1.InferenceReplica{}
			if err := c.Get(t.Context(), client.ObjectKeyFromObject(ir), after); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(before, after); diff != "" {
				t.Errorf("unresolved limit mutated authority (-want +got):\n%s", diff)
			}
			pods := &corev1.PodList{}
			if err := c.List(t.Context(), pods); err != nil {
				t.Fatal(err)
			}
			if len(pods.Items) != 0 {
				t.Fatal("unresolved limit created pods")
			}
		})
	}
}

// TestReconcile_TPUSlices_WithholdsPodsUntilTheirSliceIsReady pins the
// opted-in create path: a pass creates each Instance's slice and withholds
// its pod on the provisioning hold, and the pass after the slice turns
// ready creates the pod confined to it.
func TestReconcile_TPUSlices_WithholdsPodsUntilTheirSliceIsReady(t *testing.T) {
	ctx := context.Background()
	ir := optedInIR("llama-engine", "prod", 1)
	r, c := newSliceReconciler(t, ir)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	p, err := r.sliceProvisioner(ir)
	if err != nil {
		t.Fatalf("sliceProvisioner: %v", err)
	}
	name := p.Name(sliceprovision.Slot{Instance: 0})

	for pass := 0; pass < 2; pass++ {
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
	}
	if got := sliceNames(t, c); !reflect.DeepEqual(got, []string{name}) {
		t.Fatalf("slices = %v, want [%s]", got, name)
	}
	if pods := listPods(t, c, ir.Namespace); len(pods) != 0 {
		t.Fatalf("a pod must wait for its slice; created %v", podNames(pods))
	}
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, req.NamespacedName, got); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if row := instanceStatusAt(t, got, 0); row.Operation == nil || row.Operation.Waiting != workloadtypes.WaitingReasonCapacityProvisioning {
		t.Fatalf("Instance 0 operation = %+v, want it waiting on %s", row.Operation, workloadtypes.WaitingReasonCapacityProvisioning)
	}

	// The provider labels the slice's host as it activates the slice.
	host := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "slice-host", Labels: map[string]string{sliceKeySlice: name}},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	if err := c.Create(ctx, host); err != nil {
		t.Fatalf("create slice host: %v", err)
	}
	setSliceState(t, c, name, sliceStateReady)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("ready pass: %v", err)
	}
	pods := listPods(t, c, ir.Namespace)
	if len(pods) != 1 {
		t.Fatalf("pods = %v, want one once its slice is ready", podNames(pods))
	}
	if got := pods[0].Spec.NodeSelector[sliceKeySlice]; got != name {
		t.Fatalf("pod selects slice %q, want %q", got, name)
	}
}

// TestReconcile_TPUSlices_OptedOutPodsAreNotConfined pins the opt-in: a
// pod that selects a provision-only pool, of an owner that does not opt
// in, is created unconfined and no slice is provisioned for it.
func TestReconcile_TPUSlices_OptedOutPodsAreNotConfined(t *testing.T) {
	ir := optedInIR("llama-engine", "prod", 1)
	ir.Spec.Runners[0].Template.Annotations = nil
	r, c := newSliceReconciler(t, ir)

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	pods := listPods(t, c, ir.Namespace)
	if len(pods) != 1 {
		t.Fatalf("pods = %v, want one", podNames(pods))
	}
	if got, ok := pods[0].Spec.NodeSelector[sliceKeySlice]; ok {
		t.Fatalf("an opted-out pod must not be confined to a slice; selects %q", got)
	}
	if got := sliceNames(t, c); len(got) != 0 {
		t.Fatalf("no slice may be provisioned for an opted-out owner; got %v", got)
	}
}

// TestReconcile_TPUSlices_ScaleDownReleasesTheRemovedInstancesSlice pins
// the per-Instance release: a removed Instance's slice outlives its
// terminating pod and is released once the pod is gone, and the kept
// Instance's slice stays.
func TestReconcile_TPUSlices_ScaleDownReleasesTheRemovedInstancesSlice(t *testing.T) {
	const podHold = "example.com/hold"
	ctx := context.Background()
	ir := optedInIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
	}
	r, c := newSliceReconciler(t, ir)
	var slices [2]string
	var removedPod client.ObjectKey
	for i := range slices {
		slices[i] = seedSlice(t, r, c, ir, sliceprovision.Slot{Instance: int32(i)}, sliceStateReady)
		pod := podForIR(ir, int32(i), string(v1beta1.RunnerNameDefault), 0, true, true)
		pod.Spec.NodeSelector = map[string]string{sliceKeySlice: slices[i]}
		if i == 1 {
			pod.Finalizers = []string{podHold}
			removedPod = client.ObjectKeyFromObject(pod)
		}
		if err := c.Create(ctx, pod); err != nil {
			t.Fatalf("create pod: %v", err)
		}
	}
	kept, removed := slices[0], slices[1]
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	reconcile := func(stage string, pass int) {
		t.Helper()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("%s pass %d: %v", stage, pass, err)
		}
	}

	pod := &corev1.Pod{}
	for pass := 0; pass < 10; pass++ {
		reconcile("scale-down", pass)
		if err := c.Get(ctx, removedPod, pod); err != nil {
			t.Fatalf("get the removed Instance's pod: %v", err)
		}
		if pod.DeletionTimestamp != nil {
			break
		}
	}
	if pod.DeletionTimestamp == nil {
		t.Fatal("the removed Instance's pod must be deleted")
	}
	for pass := 0; pass < 3; pass++ {
		reconcile("terminating", pass)
	}
	if getSlice(t, c, removed) == nil {
		t.Fatal("a slice must outlive the pod confined to it")
	}

	pod.Finalizers = nil
	if err := c.Update(ctx, pod); err != nil {
		t.Fatalf("release the pod: %v", err)
	}
	for pass := 0; pass < 10 && getSlice(t, c, removed) != nil; pass++ {
		reconcile("release", pass)
	}
	if getSlice(t, c, removed) != nil {
		t.Fatalf("the removed Instance's slice must be released once its pod is gone; slices %v", sliceNames(t, c))
	}
	if getSlice(t, c, kept) == nil {
		t.Fatal("the kept Instance's slice must stay")
	}
	pods := listPods(t, c, ir.Namespace)
	if len(pods) != 1 || pods[0].Spec.NodeSelector[sliceKeySlice] != kept {
		t.Fatalf("pods = %v, want only the kept Instance's pod", podNames(pods))
	}
}

// TestReconcile_TPUSlices_ReleasesUnusedSlicesOfAnOptedOutOwner pins the
// release-only pass: an owner that opted out still releases the slices it
// holds once no pod is confined to them.
func TestReconcile_TPUSlices_ReleasesUnusedSlicesOfAnOptedOutOwner(t *testing.T) {
	ir := optedInIR("llama-engine", "prod", 1)
	ir.Spec.Runners[0].Template.Annotations = nil
	r, c := newSliceReconciler(t, ir)
	stale := seedSlice(t, r, c, ir, sliceprovision.Slot{Instance: 0}, sliceStateReady)

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if getSlice(t, c, stale) != nil {
		t.Fatal("a slice no pod is confined to must be released once its owner opts out")
	}
	if pods := listPods(t, c, ir.Namespace); len(pods) != 1 {
		t.Fatalf("pods = %v, want the opted-out pod created unconfined", podNames(pods))
	}
}

// TestReconcile_TPUSlices_RebuildsAnInstanceWhoseSliceIsLost pins the
// recovery from a slice deleted under a running pod: the pod is deleted and
// reported, its Instance is rebuilt on a new slice of the same name, and the
// other Instance keeps its pod.
func TestReconcile_TPUSlices_RebuildsAnInstanceWhoseSliceIsLost(t *testing.T) {
	ctx := context.Background()
	ir := optedInIR("llama-engine", "prod", 2)
	r, c := newSliceReconciler(t, ir)
	rec := &capturingRecorder{}
	r.Recorder = rec
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	reconcile := func(stage string, passes int) {
		t.Helper()
		for pass := 0; pass < passes; pass++ {
			// The pod watch observes every create and delete.
			r.Expectations = workloadtypes.NewExpectations()
			if _, err := r.Reconcile(ctx, req); err != nil {
				t.Fatalf("%s pass %d: %v", stage, pass, err)
			}
		}
	}
	// run reports every pod running and serving.
	run := func() {
		t.Helper()
		for _, pod := range listPods(t, c, ir.Namespace) {
			now := metav1.Now()
			pod.Status.Phase = corev1.PodRunning
			pod.Status.Conditions = []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: now},
				{Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: now},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: now},
			}
			if err := c.Status().Update(ctx, &pod); err != nil {
				t.Fatalf("report pod %s running: %v", pod.Name, err)
			}
		}
	}
	p, err := r.sliceProvisioner(ir)
	if err != nil {
		t.Fatalf("sliceProvisioner: %v", err)
	}
	lost, kept := p.Name(sliceprovision.Slot{Instance: 0}), p.Name(sliceprovision.Slot{Instance: 1})
	// podOn returns the pod confined to slice, or nil when there is none.
	podOn := func(slice string) *corev1.Pod {
		t.Helper()
		var found *corev1.Pod
		for _, pod := range listPods(t, c, ir.Namespace) {
			if pod.Spec.NodeSelector[sliceKeySlice] == slice {
				if found != nil {
					t.Fatalf("pods %s and %s are both confined to slice %s", found.Name, pod.Name, slice)
				}
				found = pod.DeepCopy()
			}
		}
		return found
	}

	reconcile("provision", 2)
	// The provider labels each slice's host as it activates the slice.
	for i, name := range []string{lost, kept} {
		host := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("slice-host-%d", i), Labels: map[string]string{sliceKeySlice: name}},
			Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
		}
		if err := c.Create(ctx, host); err != nil {
			t.Fatalf("create slice host: %v", err)
		}
		setSliceState(t, c, name, sliceStateReady)
	}
	reconcile("ready", 2)
	lostPod, keptPod := podOn(lost), podOn(kept)
	if lostPod == nil || keptPod == nil {
		t.Fatalf("pods = %v, want one on each slice", podNames(listPods(t, c, ir.Namespace)))
	}
	run()
	reconcile("running", 2)
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, req.NamespacedName, got); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	for _, idx := range []int32{0, 1} {
		if row := instanceStatusAt(t, got, idx); row.Phase != v1beta1.OMENativeInstanceReady {
			t.Fatalf("Instance %d phase = %s, want %s", idx, row.Phase, v1beta1.OMENativeInstanceReady)
		}
	}
	lostSlice := getSlice(t, c, lost)

	// The slice is deleted from outside while its pod runs on it.
	if err := c.Delete(ctx, lostSlice); err != nil {
		t.Fatalf("delete slice: %v", err)
	}
	reconcile("lost", 1)
	if err := c.Get(ctx, client.ObjectKeyFromObject(lostPod), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("get the pod on the lost slice: %v; want it deleted", err)
	}
	if got := podOn(kept); got == nil || got.UID != keptPod.UID {
		t.Fatalf("pod on the intact slice = %+v, want %s kept", got, keptPod.Name)
	}
	var reported []capturedEvent
	for _, e := range rec.events {
		if e.reason == string(sliceprovision.EventReasonSliceLost) {
			reported = append(reported, e)
		}
	}
	if len(reported) != 1 || reported[0].kind != corev1.EventTypeWarning ||
		!strings.Contains(reported[0].message, lost) || !strings.Contains(reported[0].message, lostPod.Name) {
		t.Fatalf("%s events = %+v, want one warning naming %s and %s", sliceprovision.EventReasonSliceLost, reported, lost, lostPod.Name)
	}

	reconcile("rebuild", 3)
	rebuilt := getSlice(t, c, lost)
	if rebuilt == nil || rebuilt.GetUID() == lostSlice.GetUID() {
		t.Fatalf("slices = %v, want a new slice named %s", sliceNames(t, c), lost)
	}
	if got := podOn(lost); got != nil {
		t.Fatalf("pod %s must wait for the new slice", got.Name)
	}
	if err := c.Get(ctx, req.NamespacedName, got); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if row := instanceStatusAt(t, got, 0); row.Operation == nil || row.Operation.Waiting != workloadtypes.WaitingReasonCapacityProvisioning {
		t.Fatalf("Instance 0 operation = %+v, want it waiting on %s", row.Operation, workloadtypes.WaitingReasonCapacityProvisioning)
	}

	setSliceState(t, c, lost, sliceStateReady)
	reconcile("rebuilt", 2)
	if got := podOn(lost); got == nil || got.UID == lostPod.UID {
		t.Fatalf("pods = %v, want a new pod on the new slice", podNames(listPods(t, c, ir.Namespace)))
	}
	if len(reported) != 1 {
		t.Fatalf("the lost slice must be reported once; events %+v", rec.events)
	}
}

// TestReconcile_TPUSlices_RebuildsAnInstanceWhoseSliceMoved pins the
// recovery from a slice moved off its running pod's node: the pod is deleted
// and reported, and its Instance is rebuilt on the same slice once the
// slice's new host is visible.
func TestReconcile_TPUSlices_RebuildsAnInstanceWhoseSliceMoved(t *testing.T) {
	ctx := context.Background()
	ir := optedInIR("llama-engine", "prod", 1)
	r, c := newSliceReconciler(t, ir)
	rec := &capturingRecorder{}
	r.Recorder = rec
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	reconcile := func(stage string, passes int) {
		t.Helper()
		for pass := 0; pass < passes; pass++ {
			// The pod watch observes every create and delete.
			r.Expectations = workloadtypes.NewExpectations()
			if _, err := r.Reconcile(ctx, req); err != nil {
				t.Fatalf("%s pass %d: %v", stage, pass, err)
			}
		}
	}
	p, err := r.sliceProvisioner(ir)
	if err != nil {
		t.Fatalf("sliceProvisioner: %v", err)
	}
	name := p.Name(sliceprovision.Slot{Instance: 0})
	// host labels a ready node as a host of slice, or of none when slice is
	// empty, as the provider does as it activates and deactivates slices.
	host := func(node, slice string) {
		t.Helper()
		labels := map[string]string{}
		if slice != "" {
			labels[sliceKeySlice] = slice
		}
		n := &corev1.Node{}
		err := c.Get(ctx, client.ObjectKey{Name: node}, n)
		switch {
		case apierrors.IsNotFound(err):
			n = &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: node, Labels: labels},
				Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
			}
			err = c.Create(ctx, n)
		case err == nil:
			n.Labels = labels
			err = c.Update(ctx, n)
		}
		if err != nil {
			t.Fatalf("label node %s: %v", node, err)
		}
	}
	// podOnSlice returns the pod confined to the slice, or nil when there is
	// none.
	podOnSlice := func() *corev1.Pod {
		t.Helper()
		for _, pod := range listPods(t, c, ir.Namespace) {
			if pod.Spec.NodeSelector[sliceKeySlice] == name {
				return pod.DeepCopy()
			}
		}
		return nil
	}

	reconcile("provision", 2)
	setSlicePartitions(t, c, name, "partition-a")
	host("slice-host-a", name)
	setSliceState(t, c, name, sliceStateReady)
	reconcile("ready", 2)
	pod := podOnSlice()
	if pod == nil {
		t.Fatalf("pods = %v, want one on slice %s", podNames(listPods(t, c, ir.Namespace)), name)
	}
	// The scheduler binds the pod to the slice's host, where it runs.
	pod.Spec.NodeName = "slice-host-a"
	if err := c.Update(ctx, pod); err != nil {
		t.Fatalf("bind pod: %v", err)
	}
	now := metav1.Now()
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: now},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: now},
		{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: now},
	}
	if err := c.Status().Update(ctx, pod); err != nil {
		t.Fatalf("report pod running: %v", err)
	}
	reconcile("running", 2)
	if got := podOnSlice(); got == nil || got.UID != pod.UID {
		t.Fatalf("pod on a slice that holds its node = %+v, want %s kept", got, pod.Name)
	}
	moved := getSlice(t, c, name)

	// The slice moves to a new partition: its old host leaves it, and its
	// new host is not visible yet.
	setSlicePartitions(t, c, name, "partition-b")
	host("slice-host-a", "")
	reconcile("moved", 1)
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("get the pod the slice moved off: %v; want it deleted", err)
	}
	var reported []capturedEvent
	for _, e := range rec.events {
		if e.reason == string(sliceprovision.EventReasonSliceLost) {
			reported = append(reported, e)
		}
	}
	if len(reported) != 1 || reported[0].kind != corev1.EventTypeWarning ||
		!strings.Contains(reported[0].message, name) || !strings.Contains(reported[0].message, "moved off node slice-host-a") ||
		!strings.Contains(reported[0].message, pod.Name) {
		t.Fatalf("%s events = %+v, want one warning saying %s moved off node slice-host-a under %s",
			sliceprovision.EventReasonSliceLost, reported, name, pod.Name)
	}
	reconcile("rebuild", 2)
	if got := podOnSlice(); got != nil {
		t.Fatalf("pod %s must wait until the slice's new host is visible", got.Name)
	}

	host("slice-host-b", name)
	reconcile("rebuilt", 2)
	if got := podOnSlice(); got == nil || got.UID == pod.UID {
		t.Fatalf("pods = %v, want a new pod on slice %s", podNames(listPods(t, c, ir.Namespace)), name)
	}
	if got := getSlice(t, c, name); got == nil || got.GetUID() != moved.GetUID() {
		t.Fatalf("slices = %v, want slice %s kept", sliceNames(t, c), name)
	}
	if len(reported) != 1 {
		t.Fatalf("the move must be reported once; events %+v", rec.events)
	}
}

// TestReconcile_TPUSlices_FailedRecoveryFailsThePass pins that a pod on a
// lost slice that cannot be deleted fails the pass.
func TestReconcile_TPUSlices_FailedRecoveryFailsThePass(t *testing.T) {
	ctx := context.Background()
	ir := optedInIR("llama-engine", "prod", 1)
	r, c := newSliceReconciler(t, ir)
	name := seedSlice(t, r, c, ir, sliceprovision.Slot{Instance: 0}, sliceStateReady)
	pod := podForIR(ir, 0, string(v1beta1.RunnerNameDefault), 0, true, true)
	pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(targetRevisionNameFor(t, ir)).Hash()
	pod.Spec.NodeSelector = map[string]string{sliceKeyAccelerator: "tpu-a", sliceKeyTopology: "2x2x1", sliceKeySlice: name}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatalf("create pod: %v", err)
	}
	if err := c.Delete(ctx, getSlice(t, c, name)); err != nil {
		t.Fatalf("delete slice: %v", err)
	}
	r.Client = interceptor.NewClient(c, interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				return errors.New("injected pod delete failure")
			}
			return c.Delete(ctx, obj, opts...)
		},
	})

	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
	if err == nil || !strings.Contains(err.Error(), "recover lost TPU slices") || !strings.Contains(err.Error(), "injected") {
		t.Fatalf("Reconcile error = %v, want the recovery failure", err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{}); err != nil {
		t.Fatalf("get pod: %v; want it kept", err)
	}
}

// TestReconcile_TPUSlices_FailuresFailThePass pins that a failed slice
// read or release is the pass's error, and that a provisioning failure is
// raised before any pod is created.
func TestReconcile_TPUSlices_FailuresFailThePass(t *testing.T) {
	failing := func(c client.WithWatch, funcs interceptor.Funcs) client.WithWatch {
		return interceptor.NewClient(c, funcs)
	}
	for _, tc := range []struct {
		name    string
		wire    func(r *Reconciler, c client.WithWatch)
		wantErr string
		// wantPods is whether the pass creates the pod before failing.
		wantPods bool
	}{
		{
			name: "cached slice read",
			wire: func(r *Reconciler, c client.WithWatch) {
				r.sliceReader = failing(c, interceptor.Funcs{
					List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						if _, ok := list.(*unstructured.UnstructuredList); ok {
							return errors.New("injected slice list failure")
						}
						return c.List(ctx, list, opts...)
					},
				})
			},
			wantErr: "provision TPU slices",
		},
		{
			name: "slice release",
			wire: func(r *Reconciler, c client.WithWatch) {
				r.Client = failing(c, interceptor.Funcs{
					Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						if _, ok := obj.(*unstructured.Unstructured); ok {
							return errors.New("injected slice delete failure")
						}
						return c.Delete(ctx, obj, opts...)
					},
				})
			},
			wantErr:  "sweep TPU slices",
			wantPods: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ir := optedInIR("llama-engine", "prod", 1)
			ir.Spec.Runners[0].Template.Annotations = nil
			r, c := newSliceReconciler(t, ir)
			seedSlice(t, r, c, ir, sliceprovision.Slot{Instance: 0}, sliceStateReady)
			tc.wire(r, c)

			_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) || !strings.Contains(err.Error(), "injected") {
				t.Fatalf("Reconcile error = %v, want the %s failure", err, tc.wantErr)
			}
			if pods := listPods(t, c, ir.Namespace); (len(pods) > 0) != tc.wantPods {
				t.Fatalf("pods = %v, want pods created before the failure: %v", podNames(pods), tc.wantPods)
			}
		})
	}
}

func TestRevisionScopeUIDFollowsTheForm(t *testing.T) {
	projected := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{
		Name: "svc-engine", Namespace: "team-a", UID: "replica-uid",
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceService",
			Name: "svc", UID: "isvc-uid", Controller: ptr.To(true),
		}},
	}}
	if got, err := revisionScopeUID(projected); err != nil || got != "isvc-uid" {
		t.Fatalf("projected scope = %q, %v, want isvc-uid", got, err)
	}
	// The owner is matched by group and kind, so an InferenceService served
	// at another ome.io version keeps the parent's scope.
	otherVersion := projected.DeepCopy()
	otherVersion.Spec.ParentRef = &v1beta1.ParentReference{Name: "svc"}
	otherVersion.OwnerReferences[0].APIVersion = v1beta1.SchemeGroupVersion.Group + "/v2"
	if got, err := revisionScopeUID(otherVersion); err != nil || got != "isvc-uid" {
		t.Fatalf("scope with an InferenceService owner at another version = %q, %v, want isvc-uid", got, err)
	}
	noOwnerUID := projected.DeepCopy()
	noOwnerUID.OwnerReferences[0].UID = ""
	if _, err := revisionScopeUID(noOwnerUID); err == nil || !strings.Contains(err.Error(), "controlling InferenceService reference has no UID") {
		t.Fatalf("an InferenceService controller reference without a UID must be refused, got err=%v", err)
	}
	standalone := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "team-a", UID: "replica-uid"}}
	if got, err := revisionScopeUID(standalone); err != nil || got != "replica-uid" {
		t.Fatalf("standalone scope = %q, %v, want replica-uid", got, err)
	}
	adopted := standalone.DeepCopy()
	adopted.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "Deployment", Name: "operator", UID: "other-uid", Controller: ptr.To(true),
	}}
	if got, err := revisionScopeUID(adopted); err != nil || got != "replica-uid" {
		t.Fatalf("scope with a non-InferenceService owner = %q, %v, want replica-uid", got, err)
	}
	otherGroup := standalone.DeepCopy()
	otherGroup.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "serving.kserve.io/v1beta1", Kind: "InferenceService", Name: "svc", UID: "other-uid", Controller: ptr.To(true),
	}}
	if got, err := revisionScopeUID(otherGroup); err != nil || got != "replica-uid" {
		t.Fatalf("scope with an InferenceService owner from another group = %q, %v, want replica-uid", got, err)
	}
	orphaned := standalone.DeepCopy()
	orphaned.Spec.ParentRef = &v1beta1.ParentReference{Name: "svc"}
	if _, err := revisionScopeUID(orphaned); err == nil || !strings.Contains(err.Error(), "no InferenceService controls it") {
		t.Fatalf("a parentRef without a controlling InferenceService must be refused, got err=%v", err)
	}
	noUID := standalone.DeepCopy()
	noUID.UID = ""
	if _, err := revisionScopeUID(noUID); err == nil {
		t.Fatal("a standalone replica without a UID must be refused")
	}
}

func TestRollbackRevisionMustBeControlledByTheReplica(t *testing.T) {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "team-a", UID: "replica-uid"},
		Spec: v1beta1.InferenceReplicaSpec{
			Component: v1beta1.EngineComponent,
			Pacing:    &v1beta1.InferenceReplicaPacing{RollbackToRevision: ptr.To("pool-a-engine-aaaa")},
		},
	}
	owned := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Name: "pool-a-engine-aaaa", Namespace: "team-a",
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ir, irGVK)},
	}}
	other := ir.DeepCopy()
	other.Name, other.UID = "pool-b", "other-uid"
	foreign := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Name: "pool-b-engine-bbbb", Namespace: "team-a",
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(other, irGVK)},
	}}
	ownerless := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "pool-a-engine-cccc", Namespace: "team-a"}}
	recorder := record.NewFakeRecorder(4)
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(owned, foreign, ownerless).Build()
	r := &Reconciler{APIReader: base, Recorder: recorder}
	expectWarning := func(what string) {
		t.Helper()
		select {
		case ev := <-recorder.Events:
			if !strings.HasPrefix(ev, corev1.EventTypeWarning) || !strings.Contains(ev, EventReasonRollbackRevisionForeign) {
				t.Fatalf("%s: event %q is not a %s Warning", what, ev, EventReasonRollbackRevisionForeign)
			}
		default:
			t.Fatalf("%s produced no warning event", what)
		}
	}

	cr, err := r.rollbackRevision(context.Background(), ir, ir)
	if err != nil || cr == nil || cr.Name != owned.Name {
		t.Fatalf("owned revision: cr=%v err=%v, want %s", cr, err, owned.Name)
	}

	ir.Spec.Pacing.RollbackToRevision = ptr.To("pool-b-engine-bbbb")
	cr, err = r.rollbackRevision(context.Background(), ir, ir)
	if err != nil || cr != nil {
		t.Fatalf("foreign revision: cr=%v err=%v, want nil", cr, err)
	}
	expectWarning("foreign revision")

	ir.Spec.Pacing.RollbackToRevision = ptr.To(ownerless.Name)
	cr, err = r.rollbackRevision(context.Background(), ir, ir)
	if err != nil || cr != nil {
		t.Fatalf("revision without owner references: cr=%v err=%v, want nil", cr, err)
	}
	expectWarning("revision without owner references")

	if n := len(recorder.Events); n != 0 {
		t.Fatalf("unexpected extra events: %d", n)
	}
	ir.Spec.Pacing.RollbackToRevision = ptr.To("pool-a-engine-gone")
	cr, err = r.rollbackRevision(context.Background(), ir, ir)
	if err != nil || cr != nil {
		t.Fatalf("missing revision: cr=%v err=%v, want nil", cr, err)
	}
	select {
	case ev := <-recorder.Events:
		t.Fatalf("missing revision must not raise an event, got %q", ev)
	default:
	}

	injected := errors.New("injected get failure")
	r.APIReader = interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*appsv1.ControllerRevision); ok {
				return injected
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	ir.Spec.Pacing.RollbackToRevision = ptr.To(owned.Name)
	cr, err = r.rollbackRevision(context.Background(), ir, ir)
	if !errors.Is(err, injected) || cr != nil {
		t.Fatalf("read failure: cr=%v err=%v, want the injected error", cr, err)
	}
}

// A gang whose owner name is long enough that its per-revision headless
// Service name must be bounded reaches Ready with the running revision the
// same way a short-named one does: every reader of a derived Service name
// goes through the shared helper, so the bounded name is found exactly as
// it was written.
func TestReconcile_LongOwnerNameGangReachesReadyLikeAShortOne(t *testing.T) {
	const long = "long-gang-owner-name-past-label-limit"
	engine := workloadtypes.ComponentEngine
	// Premise: the long owner's per-revision headless name does not fit the
	// label limit and is bounded; the short owner's fits as written.
	if raw := long + "-engine-rev-abcd1234-headless"; len(raw) <= validation.DNS1035LabelMaxLength ||
		query.PerRevisionHeadlessServiceName(long, engine, "abcd1234") == raw {
		t.Fatalf("premise: %q must be bounded by the per-revision headless Service name helper", raw)
	}
	for _, owner := range []string{"short-owner", long} {
		t.Run(owner, func(t *testing.T) {
			ctx := context.Background()
			ir := baselineIR(owner+"-engine", "default", 1)
			ir.Spec.ParentRef.Name = owner
			ir.OwnerReferences[0].Name = owner
			ir.Spec.Runners = []v1beta1.Runner{
				{Name: v1beta1.RunnerNameLeader, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}},
				}}},
				{Name: v1beta1.RunnerNameWorker, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}},
				}}},
			}
			r, c := newReconciler(t, ir)
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

			// Pass 1 materializes the gang under the owner's name.
			if _, err := r.Reconcile(ctx, req); err != nil {
				t.Fatalf("create pass: %v", err)
			}
			pods := listPods(t, c, ir.Namespace)
			if len(pods) != 2 {
				t.Fatalf("want the leader and the worker, got %v", podNames(pods))
			}
			for _, pod := range pods {
				if pod.Spec.Subdomain != query.HeadlessServiceName(owner, engine) {
					t.Fatalf("pod %s subdomain %q is not the owner's headless Service", pod.Name, pod.Spec.Subdomain)
				}
			}
			now := metav1.Now()
			for i := range pods {
				pods[i].Status.Phase = corev1.PodRunning
				pods[i].Status.Conditions = append(pods[i].Status.Conditions, corev1.PodCondition{
					Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: now,
				})
				if err := c.Status().Update(ctx, &pods[i]); err != nil {
					t.Fatalf("containers ready: %v", err)
				}
			}

			// Pass 2 writes the serving gate on every ContainersReady pod.
			if _, err := r.Reconcile(ctx, req); err != nil {
				t.Fatalf("serving pass: %v", err)
			}
			pods = listPods(t, c, ir.Namespace)
			for i := range pods {
				if !podreadiness.IsServing(&pods[i]) {
					t.Fatalf("pod %s was not marked serving", pods[i].Name)
				}
				pods[i].Status.Conditions = append(pods[i].Status.Conditions, corev1.PodCondition{
					Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: now,
				})
				if err := c.Status().Update(ctx, &pods[i]); err != nil {
					t.Fatalf("pod ready: %v", err)
				}
			}

			// Pass 3 promotes the row onto the revision its pods carry.
			if _, err := r.Reconcile(ctx, req); err != nil {
				t.Fatalf("promote pass: %v", err)
			}
			row := instanceRow(t, c, ir)
			if row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil {
				t.Fatalf("row must be Ready with no operation, got %+v (op %+v)", row, row.Operation)
			}
			fresh := &v1beta1.InferenceReplica{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(ir), fresh); err != nil {
				t.Fatal(err)
			}
			if row.RunningRevision == "" || row.RunningRevision != fresh.Status.UpdateRevision {
				t.Fatalf("row runs %q, want the target revision %q", row.RunningRevision, fresh.Status.UpdateRevision)
			}
			if query.RevisionFromName(row.RunningRevision).Hash() != pods[0].Labels[query.LabelRevisionHash] {
				t.Fatalf("row runs %q but its pods carry revision hash %q", row.RunningRevision, pods[0].Labels[query.LabelRevisionHash])
			}
		})
	}
}

// TestReconcile_GangServingCountFollowsALeavingMember drives a whole
// leader+worker gang through losing a member, under
// RecreateInstanceOnPodRestart, and reads the published serving count on
// every pass: two while both members serve, one on the pass that sees the
// worker deleted (it keeps its conditions while it terminates, but it is
// already out of rotation), and none once the row is Restarting and the
// survivor is drained for the rebuild.
func TestReconcile_GangServingCountFollowsALeavingMember(t *testing.T) {
	ir := gangLossIR("llama-engine", "prod")
	target := targetRevisionNameFor(t, ir)
	ir.Status.CurrentRevision = target
	ir.Status.UpdateRevision = target
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
		RunningRevision: target, PodCount: 2, ServingPodCount: 2,
	}}
	leader := podForIR(ir, 0, string(v1beta1.RunnerNameLeader), 0, true, true)
	worker := podForIR(ir, 0, string(v1beta1.RunnerNameWorker), 0, true, true)
	// The hold keeps the deleted worker visible as Terminating, the way a
	// pod stays listed until its containers stop.
	worker.Finalizers = []string{"example.com/hold"}
	r, c := newReconciler(t, ir, leader, worker)
	r.Recorder = record.NewFakeRecorder(32)
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}}

	published := func(pass string) (v1beta1.OMENativeInstanceStatus, int32) {
		t.Helper()
		if _, err := r.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("%s: %v", pass, err)
		}
		fresh := &v1beta1.InferenceReplica{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh); err != nil {
			t.Fatalf("%s: get IR: %v", pass, err)
		}
		if len(fresh.Status.InstanceStatuses) != 1 {
			t.Fatalf("%s: instance statuses: %+v", pass, fresh.Status.InstanceStatuses)
		}
		return fresh.Status.InstanceStatuses[0], fresh.Status.ServingReplicas
	}

	row, servingReplicas := published("whole gang")
	if row.Phase != v1beta1.OMENativeInstanceReady || row.PodCount != 2 || row.ServingPodCount != 2 || servingReplicas != 1 {
		t.Fatalf("whole gang: phase=%s pods=%d serving=%d servingReplicas=%d, want Ready 2 2 1",
			row.Phase, row.PodCount, row.ServingPodCount, servingReplicas)
	}

	if err := c.Delete(context.Background(), worker); err != nil {
		t.Fatalf("delete the worker: %v", err)
	}
	r.Expectations = workloadtypes.NewExpectations()
	row, servingReplicas = published("worker leaving")
	if row.PodCount != 2 {
		t.Fatalf("worker leaving: pods=%d, want 2 while the worker terminates", row.PodCount)
	}
	if row.ServingPodCount != 1 || servingReplicas != 0 {
		t.Fatalf("worker leaving: serving=%d servingReplicas=%d, want 1 and 0: a member out of rotation is not serving",
			row.ServingPodCount, servingReplicas)
	}

	// The worker's containers stop: the hold lifts and the pod is gone.
	gone := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(worker), gone); err != nil {
		t.Fatalf("get the terminating worker: %v", err)
	}
	gone.Finalizers = nil
	if err := c.Update(context.Background(), gone); err != nil {
		t.Fatalf("release the worker: %v", err)
	}
	r.Expectations = workloadtypes.NewExpectations()
	row, servingReplicas = published("worker gone")
	if row.Phase != v1beta1.OMENativeInstanceRestarting || row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationRestart {
		t.Fatalf("worker gone: the gang must be rebuilt as a whole, got phase=%s op=%+v", row.Phase, row.Operation)
	}
	if row.ServingPodCount != 0 || servingReplicas != 0 {
		t.Fatalf("worker gone: serving=%d servingReplicas=%d, want 0 and 0 while the survivor drains for the rebuild",
			row.ServingPodCount, servingReplicas)
	}
}

// rollingSingletonIR is one single-pod Instance Ready on the revision of
// its stored spec, with the spec then edited to a second image so the next
// pass opens a SurgeThenDrain roll onto a new revision. Returns the IR, the
// objects backing its Instance, and the prior and next revision names.
func rollingSingletonIR(t *testing.T) (*v1beta1.InferenceReplica, []client.Object, string, string) {
	t.Helper()
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type:          v1beta1.UpdateStrategySurgeThenDrain,
		RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: ptr.To(intstr.FromInt32(1))},
	}}
	prior := targetRevisionNameFor(t, ir)
	ir.Spec.Runners[0].Template.Spec.Containers[0].Image = "sgl:2.0"
	ir.Generation = 2
	next := targetRevisionNameFor(t, ir)
	if next == prior {
		t.Fatalf("the image edit must cut a new revision; both resolve to %s", prior)
	}
	ir.Status.CurrentRevision = prior
	ir.Status.UpdateRevision = prior
	ir.Status.ObservedGeneration = 1
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
		RunningRevision: prior, PodCount: 1, ServingPodCount: 1,
	}}
	pod := podForIR(ir, 0, "default", 0, true, true)
	pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(prior).Hash()
	return ir, []client.Object{pod, sliceForIRPod(ir, pod, true)}, prior, next
}

// podsOnRevision counts the stored pods carrying the revision's hash label.
func podsOnRevision(t *testing.T, c client.Client, namespace, revisionName string) int {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	want := query.RevisionFromName(revisionName).Hash()
	n := 0
	for i := range pods.Items {
		if pods.Items[i].Labels[query.LabelRevisionHash] == want {
			n++
		}
	}
	return n
}

// TestReconcile_TargetRevisionIsRecordedBeforeItsFirstPod pins the order of
// the two writes a roll begins with: the status names the new target before
// any pod renders it. A pass cut between creating a pod and publishing the
// status, as a manager stop mid-pass cuts it, then leaves pods of the new
// revision beside a status that already names it, never beside one that
// still reports the previous revision as current and done.
func TestReconcile_TargetRevisionIsRecordedBeforeItsFirstPod(t *testing.T) {
	ir, objs, prior, next := rollingSingletonIR(t)
	r, base := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.Recorder = record.NewFakeRecorder(64)
	var recordedAtCreate []string
	r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, isPod := obj.(*corev1.Pod); isPod {
				stored := &v1beta1.InferenceReplica{}
				if err := base.Get(ctx, client.ObjectKeyFromObject(ir), stored); err != nil {
					return err
				}
				recordedAtCreate = append(recordedAtCreate, stored.Status.UpdateRevision)
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	for pass := 0; pass < 6 && len(recordedAtCreate) == 0; pass++ {
		if _, err := r.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
	}
	if len(recordedAtCreate) == 0 {
		t.Fatalf("the spec edit never opened a roll: no pod was created")
	}
	if recordedAtCreate[0] != next {
		t.Fatalf("the first pod of revision %s was created while status.updateRevision named %q (prior %s); the target must be recorded before any pod renders it",
			next, recordedAtCreate[0], prior)
	}
}

// TestReconcile_TargetRecordCountsNoInstanceOnTheNewRevision states what the
// early record carries beside the new target: the Instances counted as
// updated are the ones that run the new revision, none when the first pod of
// it is created, never the count the previous publication made against the
// previous target. A reader between the record and the publication at the
// end of the pass then sees a roll that has not started, not one whose every
// Instance is already on the new revision and Ready.
//
// Cells: coordination/Idle/ir.stale/before
func TestReconcile_TargetRecordCountsNoInstanceOnTheNewRevision(t *testing.T) {
	ir, objs, prior, next := rollingSingletonIR(t)
	// The previous publication, made while prior was the target: the one
	// Instance counted as updated and Ready.
	ir.Status.Replicas = 1
	ir.Status.ReadyReplicas = 1
	ir.Status.ServingReplicas = 1
	ir.Status.AvailableReplicas = 1
	ir.Status.UpdatedReplicas = 1
	ir.Status.UpdatedReadyReplicas = 1
	r, base := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.Recorder = record.NewFakeRecorder(64)
	var atCreate []v1beta1.InferenceReplicaStatus
	r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, isPod := obj.(*corev1.Pod); isPod {
				stored := &v1beta1.InferenceReplica{}
				if err := base.Get(ctx, client.ObjectKeyFromObject(ir), stored); err != nil {
					return err
				}
				atCreate = append(atCreate, stored.Status)
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	for pass := 0; pass < 6 && len(atCreate) == 0; pass++ {
		if _, err := r.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
	}
	if len(atCreate) == 0 {
		t.Fatalf("the spec edit never opened a roll: no pod was created")
	}
	got := atCreate[0]
	if got.UpdateRevision != next {
		t.Fatalf("the first pod of %s was created while status.updateRevision named %q (prior %s)", next, got.UpdateRevision, prior)
	}
	if got.UpdatedReplicas != 0 || got.UpdatedReadyReplicas != 0 {
		t.Fatalf("status at the first pod of %s: updatedReplicas=%d updatedReadyReplicas=%d, want 0 and 0: no Instance runs the new revision yet, and the record must not keep the count made against %s",
			next, got.UpdatedReplicas, got.UpdatedReadyReplicas, prior)
	}
	if got.Replicas != 1 || got.ReadyReplicas != 1 {
		t.Fatalf("status at the first pod of %s: replicas=%d readyReplicas=%d, want 1 and 1: the counts that do not depend on the target keep the previous publication's values",
			next, got.Replicas, got.ReadyReplicas)
	}
}

// rollingIRWithWorkers builds Ready instances and changes their requested image.
// Each instance has one leader and the requested number of workers.
func rollingIRWithWorkers(t *testing.T, count, workers int32) (*v1beta1.InferenceReplica, []client.Object, string, string) {
	t.Helper()
	ir := baselineIR("llama-engine", "prod", count)
	if workers > 0 {
		ir.Spec.Runners = append(ir.Spec.Runners, v1beta1.Runner{
			Name: v1beta1.RunnerNameWorker, Size: workers,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "sgl:1.0"}}}},
		})
	}
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type:          v1beta1.UpdateStrategySurgeThenDrain,
		RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: ptr.To(intstr.FromInt32(1))},
	}}
	prior := targetRevisionNameFor(t, ir)
	ir.Spec.Runners[0].Template.Spec.Containers[0].Image = "sgl:2.0"
	ir.Generation = 2
	next := targetRevisionNameFor(t, ir)
	if next == prior {
		t.Fatalf("the image edit must cut a new revision; both resolve to %s", prior)
	}
	width := 1 + workers
	ir.Status.CurrentRevision = prior
	ir.Status.UpdateRevision = prior
	ir.Status.ObservedGeneration = 1
	ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.AvailableReplicas = count, count, count, count
	ir.Status.UpdatedReplicas, ir.Status.UpdatedReadyReplicas = count, count
	var objs []client.Object
	for idx := int32(0); idx < count; idx++ {
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: idx, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			RunningRevision: prior, PodCount: width, ServingPodCount: width, AvailablePodCount: width,
		})
		leader := podForIR(ir, idx, "default", 0, true, true)
		leader.Labels[query.LabelRevisionHash] = query.RevisionFromName(prior).Hash()
		objs = append(objs, leader, sliceForIRPod(ir, leader, true))
		for o := int32(0); o < workers; o++ {
			w := podForIR(ir, idx, string(v1beta1.RunnerNameWorker), o, true, true)
			w.Labels[query.LabelRevisionHash] = query.RevisionFromName(prior).Hash()
			objs = append(objs, w)
		}
	}
	return ir, objs, prior, next
}

// rollingPairIR is the single-pod pair: two Instances of one pod each.
func rollingPairIR(t *testing.T) (*v1beta1.InferenceReplica, []client.Object, string, string) {
	t.Helper()
	return rollingIRWithWorkers(t, 2, 0)
}

// rollingQuadIR builds four single-pod instances for the scale-down test.
func rollingQuadIR(t *testing.T) (*v1beta1.InferenceReplica, []client.Object, string, string) {
	t.Helper()
	return rollingIRWithWorkers(t, 4, 0)
}

// rollingGangPairIR is the gang pair: two Instances of a leader and three workers.
func rollingGangPairIR(t *testing.T) (*v1beta1.InferenceReplica, []client.Object, string, string) {
	t.Helper()
	return rollingIRWithWorkers(t, 2, 3)
}

// recordedStatusWrite is one status write of a pass as the apiserver saw it.
type recordedStatusWrite struct {
	update, current       string
	updated, updatedReady int32
	replicas, ready       int32
}

// recordStatusWrites is the interceptor that keeps every status write of the
// replica as the apiserver saw it.
func recordStatusWrites(writes *[]recordedStatusWrite) func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
	return func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
		if w, ok := obj.(*v1beta1.InferenceReplica); ok && sub == "status" {
			*writes = append(*writes, recordedStatusWrite{
				update: w.Status.UpdateRevision, current: w.Status.CurrentRevision,
				updated: w.Status.UpdatedReplicas, updatedReady: w.Status.UpdatedReadyReplicas,
				replicas: w.Status.Replicas, ready: w.Status.ReadyReplicas,
			})
		}
		return c.SubResource(sub).Update(ctx, obj, opts...)
	}
}

// firstWriteNaming returns the first recorded write whose target is the named
// revision, nil when none is.
func firstWriteNaming(writes []recordedStatusWrite, revision string) *recordedStatusWrite {
	for i := range writes {
		if writes[i].update == revision {
			return &writes[i]
		}
	}
	return nil
}

// openRollOnto reconciles until a pod of the next revision exists.
func openRollOnto(t *testing.T, r *Reconciler, c client.Client, ir *v1beta1.InferenceReplica, next string) {
	t.Helper()
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	for pass := 0; pass < 8 && podsOnRevision(t, c, ir.Namespace, next) == 0; pass++ {
		if _, err := r.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("roll pass %d: %v", pass, err)
		}
	}
	if podsOnRevision(t, c, ir.Namespace, next) == 0 {
		t.Fatalf("the spec edit never opened a roll: no pod of %s exists", next)
	}
}

// revertPass restores the previous image and captures one pass of status writes.
// A positive scaleTo changes the requested count in the same edit.
func revertPass(t *testing.T, r *Reconciler, c client.Client, ir *v1beta1.InferenceReplica, next string, writes *[]recordedStatusWrite, scaleTo int32) {
	t.Helper()
	rolling := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), rolling); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if rolling.Status.UpdateRevision != next {
		t.Fatalf("an open roll must record its target: updateRevision=%q want %s", rolling.Status.UpdateRevision, next)
	}
	rolling.Spec.Runners[0].Template.Spec.Containers[0].Image = "sgl:1.0"
	if scaleTo > 0 {
		rolling.Spec.Replicas = ptr.To(scaleTo)
	}
	rolling.Generation = 3
	if err := c.Update(context.Background(), rolling); err != nil {
		t.Fatalf("roll the spec back: %v", err)
	}
	r.Expectations = workloadtypes.NewExpectations()
	*writes = nil
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
		t.Fatalf("rollback pass: %v", err)
	}
}

// untouchedInstanceOn returns the lowest Instance that rests on the named
// revision with no update operation.
func untouchedInstanceOn(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, revision string) int32 {
	t.Helper()
	stored := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(context.Background(), c, client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("decode the stored replica: %v", err)
	}
	best := int32(-1)
	for _, row := range stored.Status.InstanceStatuses {
		if row.RunningRevision == revision && row.Operation == nil && (best < 0 || row.Index < best) {
			best = row.Index
		}
	}
	if best < 0 {
		t.Fatalf("no untouched Instance on %s", revision)
	}
	return best
}

// requireUntouchedOn checks that the instance still runs the chosen revision and has no operation in progress.
func requireUntouchedOn(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, idx int32, revision string) {
	t.Helper()
	row := storedRowOn(t, c, ir, idx)
	if row.RunningRevision != revision || row.Operation != nil {
		t.Fatalf("staging needs Instance %d resting on %s with no operation, has running=%s operation=%v", idx, revision, row.RunningRevision, row.Operation != nil)
	}
}

// storedRowOn decodes the stored replica and returns the row of the Instance.
func storedRowOn(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, idx int32) v1beta1.OMENativeInstanceStatus {
	t.Helper()
	stored := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(context.Background(), c, client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("decode the stored replica: %v", err)
	}
	for _, row := range stored.Status.InstanceStatuses {
		if row.Index == idx {
			return row
		}
	}
	t.Fatalf("the stored replica has no row for Instance %d", idx)
	return v1beta1.OMENativeInstanceStatus{}
}

// oneWorkerOf returns one worker pod of the Instance.
func oneWorkerOf(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, idx int32) *corev1.Pod {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(ir.Namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Labels[query.LabelInstanceIdx] == strconv.Itoa(int(idx)) && p.Labels[query.LabelRunner] == string(v1beta1.RunnerNameWorker) {
			return p
		}
	}
	t.Fatalf("Instance %d has no worker pod", idx)
	return nil
}

// deleteOneWorkerOf removes one worker pod of the Instance.
func deleteOneWorkerOf(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, idx int32) {
	t.Helper()
	p := oneWorkerOf(t, c, ir, idx)
	if err := c.Delete(context.Background(), p); err != nil {
		t.Fatalf("delete worker %s: %v", p.Name, err)
	}
}

// bindOneWorkerToAMissingNode binds one worker pod of the Instance to a Node
// the cluster does not hold; the pod keeps reporting ContainersReady.
func bindOneWorkerToAMissingNode(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, idx int32) {
	t.Helper()
	p := oneWorkerOf(t, c, ir, idx)
	p.Spec.NodeName = "node-the-cluster-lost"
	if err := c.Update(context.Background(), p); err != nil {
		t.Fatalf("bind worker %s: %v", p.Name, err)
	}
}

// leaveAnEvictedPodBeside adds a Failed pod on the same revision as the live pod.
func leaveAnEvictedPodBeside(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, idx int32, revision string) string {
	t.Helper()
	evicted := podForIR(ir, idx, "default", 1, false, false)
	evicted.Labels[query.LabelRevisionHash] = query.RevisionFromName(revision).Hash()
	evicted.Status.Phase = corev1.PodFailed
	evicted.Status.Reason = "Evicted"
	if err := c.Create(context.Background(), evicted); err != nil {
		t.Fatalf("create evicted pod %s: %v", evicted.Name, err)
	}
	return evicted.Name
}

// pauseEveryMove sets the stored replica paused in the mode that holds every
// lifecycle move, so a pass changes no pod.
func pauseEveryMove(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) {
	t.Helper()
	stored := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	stored.Spec.Paused = true
	stored.Spec.PauseMode = v1beta1.PauseModeFreeze
	if err := c.Update(context.Background(), stored); err != nil {
		t.Fatalf("pause the replica: %v", err)
	}
}

// TestReconcile_RevertRecordCountsTheInstancesOnTheRevertedToRevision reads
// the target record of a revert: two Instances Ready on the prior revision,
// one of them mid-surge onto the next, and the spec back on the prior
// template. The record names the prior revision as the target again and
// counts exactly the untouched Instance as on it and as Ready: it rests on
// the prior revision with its one live pod Ready. The Instance mid-surge is
// not counted, since its update still names the revision the spec left.
//
// Cells: coordination/Idle/ir.stale/before
func TestReconcile_RevertRecordCountsTheInstancesOnTheRevertedToRevision(t *testing.T) {
	ir, objs, prior, next := rollingPairIR(t)
	r, base := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.Recorder = record.NewFakeRecorder(64)
	var writes []recordedStatusWrite
	r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{SubResourceUpdate: recordStatusWrites(&writes)})
	openRollOnto(t, r, base, ir, next)
	revertPass(t, r, base, ir, next, &writes, 0)
	rec := firstWriteNaming(writes, prior)
	if rec == nil {
		t.Fatalf("no status write of the rollback pass named %s as the target", prior)
	}
	last := writes[len(writes)-1]
	if rec.updated != 1 || rec.updatedReady != 1 {
		t.Fatalf("the target record of the revert to %s wrote updatedReplicas=%d updatedReadyReplicas=%d, want 1 and 1: the untouched Instance rests on %s with its only pod Ready and the Instance mid-surge is not counted (the last write of the pass, the publication, says updated=%d updatedReady=%d)",
			prior, rec.updated, rec.updatedReady, prior, last.updated, last.updatedReady)
	}
	if rec.replicas != 2 || rec.ready != 2 {
		t.Fatalf("the target record of the revert wrote replicas=%d readyReplicas=%d, want 2 and 2: the counts that do not depend on the target keep the previous publication's values", rec.replicas, rec.ready)
	}
}

// TestReconcile_RevertRecordCountsAGangShortOfAWorkerAsNotReady reads the
// target record of a revert on gangs: two Instances of a leader and three
// workers Ready on the prior revision, one of them mid-surge onto the next,
// one worker of the untouched gang gone, and the replica paused in the mode
// that holds every move, so the pass changes no pod. At the write that names
// the prior revision again the untouched gang counts as updated and not as
// Ready: three of the four pods its plan asks for are Ready, the publication's
// own threshold, and the publication of the same pass writes the same counts.
//
// Cells: coordination/Idle/ir.stale/before
func TestReconcile_RevertRecordCountsAGangShortOfAWorkerAsNotReady(t *testing.T) {
	ir, objs, prior, next := rollingGangPairIR(t)
	r, base := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.Recorder = record.NewFakeRecorder(256)
	var writes []recordedStatusWrite
	r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{SubResourceUpdate: recordStatusWrites(&writes)})
	openRollOnto(t, r, base, ir, next)
	idx := untouchedInstanceOn(t, base, ir, prior)
	deleteOneWorkerOf(t, base, ir, idx)
	pauseEveryMove(t, base, ir)
	revertPass(t, r, base, ir, next, &writes, 0)
	rec := firstWriteNaming(writes, prior)
	if rec == nil {
		t.Fatalf("no status write of the rollback pass named %s as the target", prior)
	}
	last := writes[len(writes)-1]
	if rec.updated != 1 || rec.updatedReady != 0 {
		t.Fatalf("the target record of the revert to %s wrote updatedReplicas=%d updatedReadyReplicas=%d, want 1 and 0: gang %d rests on %s with three of the four pods its plan asks for Ready (the publication of the same pass says updated=%d updatedReady=%d)",
			prior, rec.updated, rec.updatedReady, idx, prior, last.updated, last.updatedReady)
	}
	if last.updated != rec.updated || last.updatedReady != rec.updatedReady {
		t.Fatalf("no pod moved in the pass, yet the record wrote updated=%d updatedReady=%d and the publication updated=%d updatedReady=%d",
			rec.updated, rec.updatedReady, last.updated, last.updatedReady)
	}
}

// TestReconcile_RevertRecordCountsAGangWithAPodOnAMissingNodeAsNotReady reads
// the target record of a revert on gangs when one worker of the untouched
// gang sits on a Node the cluster no longer holds and still reports
// ContainersReady: that pod is gone for the engine and for the publication,
// so the gang is short and counts as updated and not as Ready in the record
// too, and the publication of the same pass writes the same counts.
//
// Cells: coordination/Idle/ir.stale/before
func TestReconcile_RevertRecordCountsAGangWithAPodOnAMissingNodeAsNotReady(t *testing.T) {
	ir, objs, prior, next := rollingGangPairIR(t)
	r, base := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.Recorder = record.NewFakeRecorder(256)
	var writes []recordedStatusWrite
	r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{SubResourceUpdate: recordStatusWrites(&writes)})
	openRollOnto(t, r, base, ir, next)
	idx := untouchedInstanceOn(t, base, ir, prior)
	bindOneWorkerToAMissingNode(t, base, ir, idx)
	pauseEveryMove(t, base, ir)
	revertPass(t, r, base, ir, next, &writes, 0)
	rec := firstWriteNaming(writes, prior)
	if rec == nil {
		t.Fatalf("no status write of the rollback pass named %s as the target", prior)
	}
	last := writes[len(writes)-1]
	if rec.updated != 1 || rec.updatedReady != 0 {
		t.Fatalf("the target record of the revert to %s wrote updatedReplicas=%d updatedReadyReplicas=%d, want 1 and 0: a worker of gang %d sits on a Node the cluster lost, so the gang is short of the four pods its plan asks for (the publication of the same pass says updated=%d updatedReady=%d)",
			prior, rec.updated, rec.updatedReady, idx, last.updated, last.updatedReady)
	}
	if last.updated != rec.updated || last.updatedReady != rec.updatedReady {
		t.Fatalf("no pod moved in the pass, yet the record wrote updated=%d updatedReady=%d and the publication updated=%d updatedReady=%d",
			rec.updated, rec.updatedReady, last.updated, last.updatedReady)
	}
}

// A rollback from four instances to three leaves one Ready pod beside an evicted pod.
// Both status writes count the extra instance as Ready, and its row includes both pods.
func TestReconcile_RevertCountsAScaleDownExtraWithAnEvictedPodAsReady(t *testing.T) {
	ir, objs, prior, next := rollingQuadIR(t)
	r, base := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.Recorder = record.NewFakeRecorder(256)
	var writes []recordedStatusWrite
	r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{SubResourceUpdate: recordStatusWrites(&writes)})
	openRollOnto(t, r, base, ir, next)
	requireUntouchedOn(t, base, ir, 3, prior)
	evicted := leaveAnEvictedPodBeside(t, base, ir, 3, prior)
	pauseEveryMove(t, base, ir)
	revertPass(t, r, base, ir, next, &writes, 3)
	if len(writes) < 2 {
		t.Fatalf("got %d status writes during the rollback, want an early write and a final write", len(writes))
	}
	last := writes[len(writes)-1]
	rec := firstWriteNaming(writes[:len(writes)-1], prior)
	if rec == nil || last.update != prior {
		t.Fatalf("both writes must name the rollback target %s, got %+v", prior, writes)
	}
	if rec.updated != 3 || rec.updatedReady != 3 {
		t.Fatalf("the early write for %s reports %d instances on target and %d Ready, want 3 of each", prior, rec.updated, rec.updatedReady)
	}
	if last.updated != rec.updated || last.updatedReady != rec.updatedReady {
		t.Fatalf("the record and the publication of the same pass disagree: record updated=%d updatedReady=%d, publication updated=%d updatedReady=%d",
			rec.updated, rec.updatedReady, last.updated, last.updatedReady)
	}
	stored := &corev1.Pod{}
	if err := base.Get(context.Background(), client.ObjectKey{Namespace: ir.Namespace, Name: evicted}, stored); err != nil {
		t.Fatalf("the evicted pod %s must still sit beside the Ready pod after the pass: %v", evicted, err)
	}
	if extra := storedRowOn(t, base, ir, 3); extra.PodCount != 2 {
		t.Fatalf("the dropped Instance publishes podCount=%d, want 2: the evicted pod stays in the published count while the threshold counts the one live pod", extra.PodCount)
	}
}

// TestReconcile_TargetRevisionFollowsTheSpecBackToThePriorRevision is the
// exit of the early record: it is not a ratchet. Once a roll onto a new
// revision is open, a spec that returns to the prior template moves the
// recorded target back with it on the next pass; the current revision
// follows once the surge pinned to the withdrawn revision is reset.
func TestReconcile_TargetRevisionFollowsTheSpecBackToThePriorRevision(t *testing.T) {
	ir, objs, prior, next := rollingSingletonIR(t)
	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.Recorder = record.NewFakeRecorder(64)
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	for pass := 0; pass < 6 && podsOnRevision(t, c, ir.Namespace, next) == 0; pass++ {
		if _, err := r.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("roll pass %d: %v", pass, err)
		}
	}
	if podsOnRevision(t, c, ir.Namespace, next) == 0 {
		t.Fatalf("the spec edit never opened a roll: no pod of %s exists", next)
	}
	rolling := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), rolling); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if rolling.Status.UpdateRevision != next {
		t.Fatalf("an open roll must record its target: updateRevision=%q want %s", rolling.Status.UpdateRevision, next)
	}

	rolling.Spec.Runners[0].Template.Spec.Containers[0].Image = "sgl:1.0"
	rolling.Generation = 3
	if err := c.Update(context.Background(), rolling); err != nil {
		t.Fatalf("roll the spec back: %v", err)
	}
	r.Expectations = workloadtypes.NewExpectations()
	if _, err := r.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("rollback pass: %v", err)
	}
	after := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), after); err != nil {
		t.Fatalf("get IR after the rollback: %v", err)
	}
	if after.Status.UpdateRevision != prior {
		t.Fatalf("a spec back on the prior template must move the target back with it: updateRevision=%q want %s", after.Status.UpdateRevision, prior)
	}
	if after.Status.CurrentRevision != "" {
		t.Fatalf("currentRevision=%q: a surge still pinned to the withdrawn revision keeps the rollout open", after.Status.CurrentRevision)
	}
	for pass := 0; pass < 6 && after.Status.CurrentRevision != prior; pass++ {
		r.Expectations = workloadtypes.NewExpectations()
		if _, err := r.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("settle pass %d: %v", pass, err)
		}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), after); err != nil {
			t.Fatalf("get IR while the abandoned surge settles: %v", err)
		}
	}
	if after.Status.CurrentRevision != prior {
		t.Fatalf("currentRevision=%q want %s once the abandoned surge is reset: the prior revision is what the Instance runs", after.Status.CurrentRevision, prior)
	}
	if n := podsOnRevision(t, c, ir.Namespace, next); n != 0 {
		t.Fatalf("%d pod(s) of the withdrawn revision %s remain after the rollback settled", n, next)
	}
}

// cutAfterTheTargetRecord wraps base so a pass dies right after the status
// write that moves the recorded target to revisionName lands: that write
// goes through, and every later write of the pass fails with a canceled
// context, as the writes of a manager killed mid-pass do. Reads are
// untouched, so the pass keeps observing the stored state until it dies.
func cutAfterTheTargetRecord(base client.WithWatch, revisionName string) client.WithWatch {
	cut := false
	deny := func() error {
		if cut {
			return context.Canceled
		}
		return nil
	}
	return interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := deny(); err != nil {
				return err
			}
			return c.Create(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if err := deny(); err != nil {
				return err
			}
			return c.Delete(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := deny(); err != nil {
				return err
			}
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if err := deny(); err != nil {
				return err
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if err := deny(); err != nil {
				return err
			}
			return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if err := deny(); err != nil {
				return err
			}
			stored, isIR := obj.(*v1beta1.InferenceReplica)
			movesTheTarget := isIR && stored.Status.UpdateRevision == revisionName
			if err := c.SubResource(subResourceName).Update(ctx, obj, opts...); err != nil {
				return err
			}
			if movesTheTarget {
				cut = true
			}
			return nil
		},
	})
}

// rollingGangIR is one leader+worker gang Ready on the revision of its
// stored spec, with the spec then edited to a second image so the next
// pass opens a SurgeThenDrain gang surge at a fresh index. Returns the IR,
// the objects backing its Instance, and the prior and next revision names.
func rollingGangIR(t *testing.T) (*v1beta1.InferenceReplica, []client.Object, string, string) {
	t.Helper()
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}},
		}}},
		{Name: v1beta1.RunnerNameWorker, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}},
		}}},
	}
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type:          v1beta1.UpdateStrategySurgeThenDrain,
		RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: ptr.To(intstr.FromInt32(1))},
	}}
	prior := targetRevisionNameFor(t, ir)
	for i := range ir.Spec.Runners {
		ir.Spec.Runners[i].Template.Spec.Containers[0].Image = "sgl:2.0"
	}
	ir.Generation = 2
	next := targetRevisionNameFor(t, ir)
	if next == prior {
		t.Fatalf("the image edit must cut a new revision; both resolve to %s", prior)
	}
	ir.Status.CurrentRevision = prior
	ir.Status.UpdateRevision = prior
	ir.Status.ObservedGeneration = 1
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
		RunningRevision: prior, PodCount: 2, ServingPodCount: 2,
	}}
	leader := podForIR(ir, 0, string(v1beta1.RunnerNameLeader), 0, true, true)
	worker := podForIR(ir, 0, string(v1beta1.RunnerNameWorker), 0, true, true)
	for _, pod := range []*corev1.Pod{leader, worker} {
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(prior).Hash()
	}
	return ir, []client.Object{leader, sliceForIRPod(ir, leader, true), worker, sliceForIRPod(ir, worker, true)}, prior, next
}

// rollBackTheSpec puts the stored spec back on the first image at a new
// generation, the way an operator's rollback edit lands.
func rollBackTheSpec(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) {
	t.Helper()
	live := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), live); err != nil {
		t.Fatalf("get IR before the rollback: %v", err)
	}
	for i := range live.Spec.Runners {
		live.Spec.Runners[i].Template.Spec.Containers[0].Image = "sgl:1.0"
	}
	live.Generation = 3
	if err := c.Update(context.Background(), live); err != nil {
		t.Fatalf("roll the spec back: %v", err)
	}
}

// pinnedTo reports whether the row's update operation is pinned to
// revisionName.
func pinnedTo(row *v1beta1.OMENativeInstanceStatus, revisionName string) bool {
	return row != nil && row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationUpdate &&
		row.Operation.TargetRevision == revisionName
}

// rowAt returns the stored row at index, or nil.
func rowAt(ir *v1beta1.InferenceReplica, index int32) *v1beta1.OMENativeInstanceStatus {
	for i := range ir.Status.InstanceStatuses {
		if ir.Status.InstanceStatuses[i].Index == index {
			return &ir.Status.InstanceStatuses[i]
		}
	}
	return nil
}

// TestReconcile_RollbackPassCutAfterTheTargetRecordLeavesTheRolloutReadingInFlight
// is the revision pair at rest. The rollback pass is cut right after the
// write that moves the recorded target back to the prior revision, the way
// a manager killed as the rollback lands cuts it: the surge pinned to the
// withdrawn revision still stands, its replacement pod still exists, and
// nothing runs until a fresh manager takes over. That stored status must
// read the rollout as open, so the current revision is withdrawn in the
// same write that moves the target. The fresh manager then closes the
// abandoned surge in two passes.
//
// Cells: instance/Update/Surge/spec.revision/before, instance/Update/Surge/ctrl.crash/boundary@T-surge-abandon-superseded
func TestReconcile_RollbackPassCutAfterTheTargetRecordLeavesTheRolloutReadingInFlight(t *testing.T) {
	ir, objs, prior, next := rollingSingletonIR(t)
	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.Recorder = record.NewFakeRecorder(64)
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	for pass := 0; pass < 6 && podsOnRevision(t, c, ir.Namespace, next) == 0; pass++ {
		if _, err := r.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("roll pass %d: %v", pass, err)
		}
	}
	if podsOnRevision(t, c, ir.Namespace, next) == 0 {
		t.Fatalf("the spec edit never opened a roll: no pod of %s exists", next)
	}
	rolling := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), rolling); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if rolling.Status.CurrentRevision != prior || rolling.Status.UpdateRevision != next || !pinnedTo(rowAt(rolling, 0), next) {
		t.Fatalf("an open roll must read current=%s update=%s with Instance 0 pinned to %s, got current=%q update=%q row=%+v",
			prior, next, next, rolling.Status.CurrentRevision, rolling.Status.UpdateRevision, rowAt(rolling, 0))
	}

	// The rollback lands and the manager dies right after recording it.
	rollBackTheSpec(t, c, ir)
	r.Expectations = workloadtypes.NewExpectations()
	r.Client = cutAfterTheTargetRecord(c.(client.WithWatch), prior)
	if _, err := r.Reconcile(context.Background(), request); err == nil {
		t.Fatalf("the pass completed; it must die after the write that moves the recorded target")
	}
	stored := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("get IR after the cut: %v", err)
	}
	if stored.Status.UpdateRevision != prior {
		t.Fatalf("the cut landed before the record: updateRevision=%q want %s", stored.Status.UpdateRevision, prior)
	}
	if !pinnedTo(rowAt(stored, 0), next) || podsOnRevision(t, c, ir.Namespace, next) == 0 {
		t.Fatalf("the cut landed after the abandon began: row=%+v pods of %s=%d; the pin and the replacement must both outlive the cut",
			rowAt(stored, 0), next, podsOnRevision(t, c, ir.Namespace, next))
	}
	if stored.Status.CurrentRevision != "" {
		t.Fatalf("currentRevision=%q beside updateRevision=%s while Instance 0 is still pinned to %s and its replacement exists: the stored status reads a rollout as done that is not",
			stored.Status.CurrentRevision, prior, next)
	}

	// A fresh manager has nothing in memory: the stored status and the pods
	// alone. Its expectations are satisfied by watch events a fake client
	// never sends, so each pass starts with a fresh cache.
	r.Client = c
	after := stored
	for pass := 1; pass <= 2; pass++ {
		r.Expectations = workloadtypes.NewExpectations()
		if _, err := r.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("fresh manager pass %d: %v", pass, err)
		}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), after); err != nil {
			t.Fatalf("get IR after fresh manager pass %d: %v", pass, err)
		}
	}
	if after.Status.CurrentRevision != prior || after.Status.UpdateRevision != prior {
		t.Fatalf("two passes of a fresh manager must land the rollback: current=%q update=%q want both %s",
			after.Status.CurrentRevision, after.Status.UpdateRevision, prior)
	}
	if row := rowAt(after, 0); row == nil || row.Phase != v1beta1.OMENativeInstanceReady || row.RunningRevision != prior || row.Operation != nil {
		t.Fatalf("Instance 0 must be Ready on %s with no operation once the abandon settled, got %+v", prior, row)
	}
	if n := podsOnRevision(t, c, ir.Namespace, next); n != 0 {
		t.Fatalf("%d pod(s) of the withdrawn revision %s remain after the rollback settled", n, next)
	}
}

// TestReconcile_GangRollbackPassCutAfterTheTargetRecordLeavesTheRolloutReadingInFlight
// is the gang twin: the replacement is a whole gang at a fresh index with
// its marker row, and the pass is cut right after the write that moves the
// recorded target back. The stored status must read the rollout as open
// while the source is pinned and the marker claims the withdrawn revision;
// a fresh manager then abandons the replacement gang in two passes.
//
// Cells: instance/Update/Surge/spec.revision/before, instance/Update/GangSurgeTarget/spec.revision/before, instance/Update/Surge/ctrl.crash/boundary@T-surge-abandon-superseded, instance/Update/GangSurgeTarget/ctrl.crash/before
func TestReconcile_GangRollbackPassCutAfterTheTargetRecordLeavesTheRolloutReadingInFlight(t *testing.T) {
	ir, objs, prior, next := rollingGangIR(t)
	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.Recorder = record.NewFakeRecorder(64)
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	markerOf := func(stored *v1beta1.InferenceReplica) *v1beta1.OMENativeInstanceStatus {
		for i := range stored.Status.InstanceStatuses {
			row := &stored.Status.InstanceStatuses[i]
			if row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationUpdate &&
				(row.Operation.Step == workloadtypes.UpdateStepGangSurgeTarget || row.Operation.Step == workloadtypes.UpdateStepGangSurgeTargetCleanup) {
				return row
			}
		}
		return nil
	}
	rolling := &v1beta1.InferenceReplica{}
	for pass := 0; pass < 8 && (podsOnRevision(t, c, ir.Namespace, next) < 2 || markerOf(rolling) == nil); pass++ {
		if _, err := r.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("roll pass %d: %v", pass, err)
		}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), rolling); err != nil {
			t.Fatalf("get IR during the roll: %v", err)
		}
	}
	if podsOnRevision(t, c, ir.Namespace, next) < 2 || markerOf(rolling) == nil {
		t.Fatalf("the spec edit never opened a gang surge: pods of %s=%d rows=%+v", next, podsOnRevision(t, c, ir.Namespace, next), rolling.Status.InstanceStatuses)
	}
	if rolling.Status.CurrentRevision != prior || rolling.Status.UpdateRevision != next || !pinnedTo(rowAt(rolling, 0), next) {
		t.Fatalf("an open gang surge must read current=%s update=%s with the source pinned to %s, got current=%q update=%q row=%+v",
			prior, next, next, rolling.Status.CurrentRevision, rolling.Status.UpdateRevision, rowAt(rolling, 0))
	}

	// The rollback lands and the manager dies right after recording it.
	rollBackTheSpec(t, c, ir)
	r.Expectations = workloadtypes.NewExpectations()
	r.Client = cutAfterTheTargetRecord(c.(client.WithWatch), prior)
	if _, err := r.Reconcile(context.Background(), request); err == nil {
		t.Fatalf("the pass completed; it must die after the write that moves the recorded target")
	}
	stored := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("get IR after the cut: %v", err)
	}
	if stored.Status.UpdateRevision != prior {
		t.Fatalf("the cut landed before the record: updateRevision=%q want %s", stored.Status.UpdateRevision, prior)
	}
	marker := markerOf(stored)
	if !pinnedTo(rowAt(stored, 0), next) || marker == nil || marker.Operation.Step != workloadtypes.UpdateStepGangSurgeTarget ||
		podsOnRevision(t, c, ir.Namespace, next) < 2 {
		t.Fatalf("the cut landed after the abandon began: source=%+v marker=%+v pods of %s=%d; the pin, the marker and the replacement gang must all outlive the cut",
			rowAt(stored, 0), marker, next, podsOnRevision(t, c, ir.Namespace, next))
	}
	if stored.Status.CurrentRevision != "" {
		t.Fatalf("currentRevision=%q beside updateRevision=%s while the source is pinned to %s and its replacement gang exists: the stored status reads a rollout as done that is not",
			stored.Status.CurrentRevision, prior, next)
	}

	// A fresh manager has nothing in memory: the stored status and the pods
	// alone. Its expectations are satisfied by watch events a fake client
	// never sends, so each pass starts with a fresh cache.
	r.Client = c
	after := stored
	for pass := 1; pass <= 2; pass++ {
		r.Expectations = workloadtypes.NewExpectations()
		if _, err := r.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("fresh manager pass %d: %v", pass, err)
		}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), after); err != nil {
			t.Fatalf("get IR after fresh manager pass %d: %v", pass, err)
		}
	}
	if after.Status.CurrentRevision != prior || after.Status.UpdateRevision != prior {
		t.Fatalf("two passes of a fresh manager must land the rollback: current=%q update=%q want both %s",
			after.Status.CurrentRevision, after.Status.UpdateRevision, prior)
	}
	if row := rowAt(after, 0); row == nil || row.Phase != v1beta1.OMENativeInstanceReady || row.RunningRevision != prior || row.Operation != nil {
		t.Fatalf("the source must be Ready on %s with no operation once the abandon settled, got %+v", prior, row)
	}
	if marker := markerOf(after); marker != nil {
		t.Fatalf("the replacement gang's marker row outlived the abandon: %+v", marker)
	}
	if n := podsOnRevision(t, c, ir.Namespace, next); n != 0 {
		t.Fatalf("%d pod(s) of the withdrawn revision %s remain after the rollback settled", n, next)
	}
}

// cutAtTheRetargetStamp wraps base so the pass dies at the status write
// that pins Instance index's update operation to revisionName: that write
// and every pod write after it fail with a canceled context, as the writes
// of a manager stopped mid-pass fail. Status writes after it go through, so
// the pass's deferred publication lands over the stored rows, which still
// carry the pin the previous pass left.
func cutAtTheRetargetStamp(base client.WithWatch, index int32, revisionName string) client.WithWatch {
	cut := false
	deny := func() error {
		if cut {
			return context.Canceled
		}
		return nil
	}
	return interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := deny(); err != nil {
				return err
			}
			return c.Create(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if err := deny(); err != nil {
				return err
			}
			return c.Delete(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := deny(); err != nil {
				return err
			}
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if err := deny(); err != nil {
				return err
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if ir, isIR := obj.(*v1beta1.InferenceReplica); isIR && !cut && pinnedTo(rowAt(ir, index), revisionName) {
				cut = true
				return context.Canceled
			}
			return c.SubResource(subResourceName).Update(ctx, obj, opts...)
		},
	})
}

// conditionOf returns the IR's condition of the given type, or an empty one.
func conditionOf(ir *v1beta1.InferenceReplica, condType string) metav1.Condition {
	for _, cond := range ir.Status.Conditions {
		if cond.Type == condType {
			return cond
		}
	}
	return metav1.Condition{}
}

const lifecycleTimeoutFields = `"stuckPodGracePeriod":"1m","instanceReadyTimeout":"30m"`

// TestReconcile_RollbackOverABrokenInstanceRestoresTheCurrentRevisionOnceEveryInstanceIsBackOnIt:
// four single-pod Instances promoted on the starting revision under
// InPlaceIfPossible with maxUnavailable 1, Instance 0's pod dark on a
// configuration error that is never fixed. A push opens the in-place
// attempt on the dark Instance first. The spec rolls back to the starting
// revision a pass later and that pass is cut before it retargets the
// attempt, so the rollup withdraws the current revision while the attempt
// is still pinned to the pushed one. The next pass retargets the attempt
// onto the starting revision: every Instance is then on that revision and
// none is pinned elsewhere, but the attempt is still open on a pod that is
// not Ready, so the current revision stays cleared. The stuck-pod grace
// then elapses, the Instance escalates Failed with a Held block on the
// starting revision, and the current revision comes back, since nothing
// drives the Instance now: Ready reads False on the Failed Instance and
// RolloutStalled reports no rollout in flight.
//
// Cells: instance/Update/InPlace/spec.revision/before
func TestReconcile_RollbackOverABrokenInstanceRestoresTheCurrentRevisionOnceEveryInstanceIsBackOnIt(t *testing.T) {
	const replicas = 4
	ir := baselineIR("llama-engine", "prod", replicas)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type:          v1beta1.UpdateStrategyInPlaceIfPossible,
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: ptr.To(intstr.FromInt32(1))},
	}}
	prior := targetRevisionNameFor(t, ir)
	pushed := ir.DeepCopy()
	pushed.Spec.Runners[0].Template.Spec.Containers[0].Image = "sgl:2.0"
	pushed.Generation = 2
	next := targetRevisionNameFor(t, pushed)
	if next == prior {
		t.Fatalf("the image edit must cut a new revision; both resolve to %s", prior)
	}
	ir.Status.CurrentRevision, ir.Status.UpdateRevision, ir.Status.ObservedGeneration = prior, prior, 1
	objs := []client.Object{ir}
	for idx := int32(0); idx < replicas; idx++ {
		dark := idx == 0
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: idx, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			RunningRevision: prior, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1,
		})
		pod := podForIR(ir, idx, "default", 0, !dark, !dark)
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(prior).Hash()
		if dark {
			pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-10 * time.Minute))
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "ome-container",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CreateContainerConfigError"}}}}
		}
		objs = append(objs, pod, sliceForIRPod(ir, pod, !dark))
	}
	r, c := newReconcilerWithGrace(t, time.Hour, objs...)
	r.Recorder = record.NewFakeRecorder(256)
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	pass := func(label string) (*v1beta1.InferenceReplica, error) {
		t.Helper()
		r.Expectations = workloadtypes.NewExpectations()
		_, err := r.Reconcile(context.Background(), request)
		got := &v1beta1.InferenceReplica{}
		if gerr := c.Get(context.Background(), client.ObjectKeyFromObject(ir), got); gerr != nil {
			t.Fatalf("get IR after %s: %v", label, gerr)
		}
		return got, err
	}
	mustPass := func(label string) *v1beta1.InferenceReplica {
		t.Helper()
		got, err := pass(label)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		return got
	}
	setImage := func(image string, generation int64) {
		t.Helper()
		live := &v1beta1.InferenceReplica{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), live); err != nil {
			t.Fatalf("get IR: %v", err)
		}
		live.Spec.Runners[0].Template.Spec.Containers[0].Image = image
		live.Generation = generation
		if err := c.Update(context.Background(), live); err != nil {
			t.Fatalf("edit the spec to %s: %v", image, err)
		}
	}

	// The push opens the in-place attempt on the dark Instance, the only
	// one the unavailability budget lets it touch.
	setImage("sgl:2.0", 2)
	var rolling *v1beta1.InferenceReplica
	for i := 0; i < 4 && podsOnRevision(t, c, ir.Namespace, next) == 0; i++ {
		rolling = mustPass("push")
	}
	if rolling == nil || rolling.Status.CurrentRevision != prior || rolling.Status.UpdateRevision != next || !pinnedTo(rowAt(rolling, 0), next) ||
		podsOnRevision(t, c, ir.Namespace, next) != 1 {
		t.Fatalf("the push must pin Instance 0 to %s and patch its pod while current=%s: got %+v", next, prior, rolling)
	}

	// The rollback lands; the pass that observes it dies at the retarget
	// stamp, so its rollup reads the pin on the pushed revision and
	// withdraws the current revision.
	setImage("sgl:1.0", 3)
	r.Client = cutAtTheRetargetStamp(c.(client.WithWatch), 0, prior)
	withdrawn, _ := pass("rollback")
	r.Client = c
	if withdrawn.Status.UpdateRevision != prior || withdrawn.Status.CurrentRevision != "" || !pinnedTo(rowAt(withdrawn, 0), next) {
		t.Fatalf("the cut pass must leave current withdrawn beside update=%s with Instance 0 still pinned to %s, got current=%q update=%q row=%+v",
			prior, next, withdrawn.Status.CurrentRevision, withdrawn.Status.UpdateRevision, rowAt(withdrawn, 0))
	}

	// The attempt retargets onto the starting revision and its pod is
	// patched back: every Instance is on the starting revision and none is
	// pinned elsewhere, but the attempt is still open on a pod that is not
	// Ready, so the current revision stays cleared.
	var back *v1beta1.InferenceReplica
	for i := 0; i < 6; i++ {
		back = mustPass("retarget")
		if row := rowAt(back, 0); pinnedTo(row, prior) && row.PodCount == 1 && podsOnRevision(t, c, ir.Namespace, next) == 0 {
			break
		}
	}
	row := rowAt(back, 0)
	if !pinnedTo(row, prior) || row.Phase != v1beta1.OMENativeInstanceUpdating || row.PodCount != 1 || podsOnRevision(t, c, ir.Namespace, next) != 0 {
		t.Fatalf("the retarget must pin Instance 0 to %s and rebuild its pod off %s while the attempt stays open, got row=%+v pods on %s=%d",
			prior, next, row, next, podsOnRevision(t, c, ir.Namespace, next))
	}
	if back.Status.CurrentRevision != "" {
		t.Fatalf("currentRevision=%q want it cleared: the retargeted attempt is still open on a pod that is not Ready, so the roll back has not landed",
			back.Status.CurrentRevision)
	}

	// The break is kept: the pod the attempt rebuilt is dark too. No kubelet
	// stands behind the fake client, so the test stands the rebuilt pod up
	// as a broken one reports itself, older than the grace. The attempt is
	// disposed, the Instance escalates Failed with a Held block on the
	// starting revision, and the current revision comes back: the spent
	// attempt is no pass's and every pod carries the starting revision.
	stoodUp := 0
	for _, pod := range listPods(t, c, ir.Namespace) {
		if pod.Labels[query.LabelInstanceIdx] != intToLabel(0) {
			continue
		}
		stoodUp++
		dark := pod.DeepCopy()
		dark.ResourceVersion, dark.UID = "", ""
		dark.CreationTimestamp = metav1.NewTime(time.Now().Add(-10 * time.Minute))
		dark.Status = corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "ome-container",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CreateContainerConfigError"}}}}}
		if err := c.Delete(context.Background(), &pod); err != nil {
			t.Fatalf("replace %s: %v", pod.Name, err)
		}
		if err := c.Create(context.Background(), dark); err != nil {
			t.Fatalf("stand %s up broken: %v", pod.Name, err)
		}
	}
	if stoodUp != 1 {
		t.Fatalf("Instance 0 must run exactly one rebuilt pod, found %d", stoodUp)
	}
	withLifecycleConfig(r, "{"+lifecycleTimeoutFields+"}")
	var failed *v1beta1.InferenceReplica
	for i := 0; i < 4; i++ {
		failed = mustPass("escalation")
		if row := rowAt(failed, 0); row != nil && row.Phase == v1beta1.OMENativeInstanceFailed {
			break
		}
	}
	row = rowAt(failed, 0)
	blk := failed.Status.RetryBlocks
	if row == nil || row.Phase != v1beta1.OMENativeInstanceFailed || len(blk) != 1 || blk[0].TargetRevision != prior || blk[0].State != v1beta1.RetryBlockHeld {
		t.Fatalf("the grace must escalate Instance 0 to Failed with a Held block on %s, got row=%+v blocks=%+v", prior, row, blk)
	}
	settled := mustPass("settle")
	ready, stalled := conditionOf(settled, InferenceReplicaConditionReady), conditionOf(settled, InferenceReplicaConditionRolloutStalled)
	if settled.Status.CurrentRevision != prior || settled.Status.UpdateRevision != prior {
		t.Fatalf("current=%q update=%q want both %s once every Instance is on the withdrawn revision: the Held block gates the next attempt, not the rollup (Ready %s/%s, RolloutStalled %q)",
			settled.Status.CurrentRevision, settled.Status.UpdateRevision, prior, ready.Status, ready.Reason, stalled.Message)
	}
	if ready.Status != metav1.ConditionFalse || ready.Reason != ReasonInstanceFailed {
		t.Fatalf("Ready=%s/%s want False/%s: the Failed Instance is what the fleet is missing", ready.Status, ready.Reason, ReasonInstanceFailed)
	}
	if stalled.Status != metav1.ConditionFalse || stalled.Message != "no rollout in flight" {
		t.Fatalf("RolloutStalled=%s %q: with current back on %s there is no rollout to report", stalled.Status, stalled.Message, prior)
	}
}

// A gang's width — the worker pods per Instance — is part of its revision.
// A width edit therefore rolls every gang through the Component's strategy
// like any template edit, and an operation in flight sees it as a retarget.
// No pass adds a member to, or removes one from, a running gang in place.

// gangWidthIR is a one-Instance leader+worker replica with workers worker
// pods per Instance, rolling under strategy with a budget of one.
func gangWidthIR(name, namespace string, workers int32, strategy v1beta1.UpdateStrategyType) *v1beta1.InferenceReplica {
	ir := baselineIR(name, namespace, 1)
	template := corev1.PodTemplateSpec{Spec: corev1.PodSpec{
		Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}},
	}}
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1, Template: template},
		{Name: v1beta1.RunnerNameWorker, Size: workers, Template: template},
	}
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{
		RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance),
		UpdateStrategy: &v1beta1.UpdateStrategy{
			Type: strategy,
			RollingUpdate: &v1beta1.RollingUpdate{
				MaxSurge:       ptr.To(intstr.FromInt32(1)),
				MaxUnavailable: ptr.To(intstr.FromInt32(1)),
			},
		},
	}
	return ir
}

func editGangAndWaitForPods(t *testing.T, g *gangReaders, workers int32) {
	t.Helper()
	edited := &v1beta1.InferenceReplica{}
	if err := g.base.Get(context.Background(), g.req.NamespacedName, edited); err != nil {
		t.Fatal(err)
	}
	setGangWidth(edited, workers)
	if err := g.base.Update(context.Background(), edited); err != nil {
		t.Fatal(err)
	}
	want := int(workers) + 1
	rev := targetRevisionNameFor(t, edited)
	for pass := 0; pass < 8; pass++ {
		g.pass()
		pods := gangPodsByInstance(t, g.base, g.ir.Namespace)["0"]
		if len(pods) == want && countOnRevision(pods, rev) == want {
			return
		}
	}
	t.Fatalf("gang 0 did not reach %d pods on %s", want, rev)
}

func TestGangWidth_GroupMatchesPodsWhenTheCacheLagsTwoEdits(t *testing.T) {
	g := newGangReaders(t, 1)
	g.stale.groups = g.groups()
	g.stale.left = 24
	var want int32 = 4
	g.r.Client = interceptor.NewClient(g.r.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if pod, ok := obj.(*corev1.Pod); ok {
				group := g.groups()[0]
				if name := pod.Labels[query.LabelPodGroup]; name != group.Name || group.Spec.MinMember != want {
					t.Fatalf("pod %s names group %q, stored group %q requires %d members, want %d", pod.Name, name, group.Name, group.Spec.MinMember, want)
				}
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	editGangAndWaitForPods(t, g, 3)
	if n := g.groups()[0].Spec.MinMember; n != 4 {
		t.Fatalf("the first edit created four pods under a group asking for %d", n)
	}
	want = 2
	editGangAndWaitForPods(t, g, 1)
	if n := g.groups()[0].Spec.MinMember; n != 2 {
		t.Fatalf("the second edit created two pods under a group asking for %d", n)
	}
	if g.stale.left == 0 {
		t.Fatal("the cache must still show the initial group after both edits")
	}
}

// setGangWidth rewrites the worker count the way an apiserver write does:
// the spec moves and the generation advances with it.
func setGangWidth(ir *v1beta1.InferenceReplica, workers int32) {
	for i := range ir.Spec.Runners {
		if ir.Spec.Runners[i].Name == v1beta1.RunnerNameWorker {
			ir.Spec.Runners[i].Size = workers
		}
	}
	ir.Generation++
}

// seedReadyGang records Instance 0 Ready on rev with every member serving:
// the status, the pods carrying rev's hash and their routed endpoints.
func seedReadyGang(ir *v1beta1.InferenceReplica, rev string, workers int32) []client.Object {
	ir.Status.CurrentRevision = rev
	ir.Status.UpdateRevision = rev
	ir.Status.ObservedGeneration = ir.Generation
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
		RunningRevision: rev, PodCount: 1 + workers, ServingPodCount: 1 + workers,
	}}
	var objs []client.Object
	seed := func(runner string, ordinal int32) {
		pod := podForIR(ir, 0, runner, ordinal, true, true)
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(rev).Hash()
		objs = append(objs, pod, sliceForIRPod(ir, pod, true))
	}
	seed("leader", 0)
	for o := int32(0); o < workers; o++ {
		seed("worker", o)
	}
	return objs
}

// gangPodsByInstance groups the stored pods by Instance index, each as
// "<runner>-<ordinal>@<revision hash>".
func gangPodsByInstance(t *testing.T, c client.Client, namespace string) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	for _, pod := range listPods(t, c, namespace) {
		idx := pod.Labels[query.LabelInstanceIdx]
		out[idx] = append(out[idx], fmt.Sprintf("%s-%s@%s", pod.Labels[query.LabelRunner], pod.Labels[query.LabelPodOrdinal], pod.Labels[query.LabelRevisionHash]))
	}
	return out
}

// countOnRevision counts pods, each as rendered by gangPodsByInstance, that
// carry rev's hash.
func countOnRevision(pods []string, rev string) int {
	suffix := "@" + query.RevisionFromName(rev).Hash()
	n := 0
	for _, p := range pods {
		if len(p) >= len(suffix) && p[len(p)-len(suffix):] == suffix {
			n++
		}
	}
	return n
}

// TestGangWidth_EditCutsANewRevision: a change to the worker count is a
// template change, so the replica's target revision moves with it; the
// single-pod shape has no width and its revision stays.
//
// Cells: instance/Ready/spec.gangWidth[grow]/before, instance/Ready/spec.gangWidth[shrink]/before
func TestGangWidth_EditCutsANewRevision(t *testing.T) {
	ir := gangWidthIR("llama-engine", "prod", 1, v1beta1.UpdateStrategySurgeThenDrain)
	narrow := targetRevisionNameFor(t, ir)
	setGangWidth(ir, 2)
	wide := targetRevisionNameFor(t, ir)
	if wide == narrow {
		t.Fatalf("a width edit must cut a new revision; one and two workers both resolve to %s", narrow)
	}
	setGangWidth(ir, 1)
	if again := targetRevisionNameFor(t, ir); again != narrow {
		t.Fatalf("the same width must resolve to the same revision: %s then %s", narrow, again)
	}

	single := baselineIR("router", "prod", 1)
	before := targetRevisionNameFor(t, single)
	single.Spec.Runners[0].Size = 1
	single.Generation++
	if after := targetRevisionNameFor(t, single); after != before {
		t.Fatalf("a single-pod replica has no width; its revision moved %s -> %s", before, after)
	}
}

// TestGangWidth_SettledGangGrowsBySurge: under SurgeThenDrain a Ready gang
// whose width grows rolls like any revision change — the source keeps its
// members and a replacement gang of the new width is created at the new
// revision — and the restart detector, which reads the Instance against
// the width its own revision records, claims nothing.
//
// Cells: instance/Ready/spec.gangWidth[grow]/before
func TestGangWidth_SettledGangGrowsBySurge(t *testing.T) {
	ir := gangWidthIR("llama-engine", "prod", 1, v1beta1.UpdateStrategySurgeThenDrain)
	narrow := targetRevisionNameFor(t, ir)
	objs := seedReadyGang(ir, narrow, 1)
	setGangWidth(ir, 2)
	wide := targetRevisionNameFor(t, ir)

	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	ctx := context.Background()
	for pass := 0; pass < 4; pass++ {
		r.Expectations = workloadtypes.NewExpectations() // the watch has confirmed the last pass's writes
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if pods := gangPodsByInstance(t, c, ir.Namespace); len(pods["1"]) == 3 {
			break
		}
	}

	pods := gangPodsByInstance(t, c, ir.Namespace)
	if got := pods["0"]; len(got) != 2 || countOnRevision(got, narrow) != 2 {
		t.Fatalf("the source gang must keep its two members on %s, got %v", narrow, pods)
	}
	if got := pods["1"]; len(got) != 3 || countOnRevision(got, wide) != 3 {
		t.Fatalf("the replacement gang must be created whole at the new width on %s, got %v", wide, pods)
	}

	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(ir), fresh); err != nil {
		t.Fatal(err)
	}
	var source *v1beta1.OMENativeInstanceStatus
	for i := range fresh.Status.InstanceStatuses {
		if fresh.Status.InstanceStatuses[i].Index == 0 {
			source = &fresh.Status.InstanceStatuses[i]
		}
	}
	if source == nil || source.Phase != v1beta1.OMENativeInstanceUpdating || source.Operation == nil ||
		source.Operation.Type != v1beta1.InstanceOperationType(workloadtypes.InstanceOperationUpdate) ||
		source.Operation.TargetRevision != wide || source.Incarnation != 1 {
		t.Fatalf("the source must be surging to %s at its own incarnation, got %+v (op %+v)", wide, source, source.Operation)
	}
}

// TestGangWidth_SettledGangShrinksByRecreate: under RecreatePod a Ready gang
// whose width shrinks is drained, deleted and rebuilt at exactly the new
// width on the new revision; the member above the new width goes with the
// rest and nothing survives on the old revision.
//
// Cells: instance/Ready/spec.gangWidth[shrink]/before
func TestGangWidth_SettledGangShrinksByRecreate(t *testing.T) {
	ir := gangWidthIR("llama-engine", "prod", 2, v1beta1.UpdateStrategyRecreatePod)
	wide := targetRevisionNameFor(t, ir)
	objs := seedReadyGang(ir, wide, 2)
	setGangWidth(ir, 1)
	narrow := targetRevisionNameFor(t, ir)

	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	ctx := context.Background()
	for pass := 0; pass < 6; pass++ {
		r.Expectations = workloadtypes.NewExpectations() // the watch has confirmed the last pass's writes
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if pods := gangPodsByInstance(t, c, ir.Namespace)["0"]; len(pods) == 2 && countOnRevision(pods, narrow) == 2 {
			break
		}
	}

	pods := gangPodsByInstance(t, c, ir.Namespace)
	if len(pods) != 1 {
		t.Fatalf("a recreate rebuilds the Instance in place; pods landed on indices %v", pods)
	}
	got := pods["0"]
	if len(got) != 2 || countOnRevision(got, narrow) != 2 {
		t.Fatalf("the gang must be rebuilt as exactly leader + one worker on %s, got %v", narrow, got)
	}
	row := instanceRow(t, c, ir)
	if row.Incarnation != 2 || row.Operation == nil || row.Operation.TargetRevision != narrow {
		t.Fatalf("the rebuild must run as a recreate to %s at a bumped incarnation, got %+v (op %+v)", narrow, row, row.Operation)
	}
}

// TestReadRevisionWidths_ReadsTheCurrentRevisionNoRowReferences: the width
// table the plan renders from carries the revision the status reports as
// current even when no row runs it any more, since a new Instance joins
// that revision while a canary step holds the Component and must render its
// width, not the desired one. The roll target stays out: it renders the
// desired width.
//
// Cells: instance/Empty/spec.gangWidth[grow]/before
func TestReadRevisionWidths_ReadsTheCurrentRevisionNoRowReferences(t *testing.T) {
	ir := gangWidthIR("llama-engine", "prod", 3, v1beta1.UpdateStrategyRecreatePod)
	current := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Name: "llama-engine-engine-00000old", Namespace: ir.Namespace,
		Annotations: map[string]string{query.AnnotationWorkerSize: "1"},
	}}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Name: "llama-engine-engine-00000new", Namespace: ir.Namespace,
		Annotations: map[string]string{query.AnnotationWorkerSize: "3"},
	}}
	r, _ := newReconciler(t, ir, current, target)
	revisionReads := 0
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*appsv1.ControllerRevision); ok {
				revisionReads++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	pass := &replicaPass{reconciler: r, ir: ir, rollTarget: target}
	pass.input.ObservedState.CurrentRevision = current.Name
	pass.input.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{
		{Index: 0, Phase: workloadtypes.InstancePhaseReady, RunningRevision: target.Name},
	}
	if _, err := pass.readRevisionContracts(context.Background()); err != nil {
		t.Fatalf("readRevisionContracts: %v", err)
	}
	if revisionReads != 1 {
		t.Fatalf("one stored revision supplies both the worker count and the topology key, got %d reads", revisionReads)
	}
	widths := pass.input.ObservedState.WorkerSizeByRevision
	if got, ok := widths[current.Name]; !ok || got != 1 {
		t.Fatalf("the current revision's width must be read although no row runs it: got %v (present=%v), want 1 in %v", got, ok, widths)
	}
	if _, ok := widths[target.Name]; ok {
		t.Fatalf("the roll target renders the desired width and is not read, got %v", widths)
	}
}

// A gang that shrinks to three pods needs a group of three before it can schedule.
//
// Cells: instance/Ready/spec.gangWidth[shrink]/before
func TestGangWidth_RecreateSizesTheGroupForTheRebuiltSet(t *testing.T) {
	recreatedGangGroupFitsItsPods(t, 3, 2)
}

// Cells: instance/Ready/spec.gangWidth[shrink]/before, instance/Ready/spec.gangWidth[grow]/before, instance/Update/Drain/pod.deleted[source]/before
func TestGangWidth_RecreateSizesTheGroupForTheRebuiltSetBeforeItsPodsExist(t *testing.T) {
	t.Run("shrink", func(t *testing.T) { recreatedGangGroupFitsItsPods(t, 2, 1) })
	t.Run("grow", func(t *testing.T) { recreatedGangGroupFitsItsPods(t, 1, 2) })
}

func recreatedGangGroupFitsItsPods(t *testing.T, from, to int32) {
	t.Helper()
	ir := gangWidthIR("example-engine", "team-a", from, v1beta1.UpdateStrategyRecreatePod)
	old := targetRevisionNameFor(t, ir)
	objs := seedReadyGang(ir, old, from)
	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.GangSchedulingAvailable = true
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKey{Namespace: ir.Namespace, Name: query.PodGroupName(ir.Spec.ParentRef.Name, workloadtypes.ComponentEngine, 0)}
	checkGroup := func(want int32) {
		t.Helper()
		group := &schedulingv1alpha1.PodGroup{}
		if err := c.Get(ctx, key, group); err != nil {
			t.Fatal(err)
		}
		if group.Spec.MinMember != want {
			t.Fatalf("PodGroup %s asks for %d members before pod creation, want %d", key, group.Spec.MinMember, want)
		}
	}
	checkGroup(1 + from)
	edited := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, req.NamespacedName, edited); err != nil {
		t.Fatal(err)
	}
	setGangWidth(edited, to)
	if err := c.Update(ctx, edited); err != nil {
		t.Fatal(err)
	}
	rebuilt := targetRevisionNameFor(t, edited)
	want := 1 + to
	var checked int32
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, base client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if pod, ok := obj.(*corev1.Pod); ok {
				if pod.Namespace != key.Namespace || pod.Labels[query.LabelPodGroup] != key.Name {
					t.Fatalf("pod %s joins group %q in %s, want %s", pod.Name, pod.Labels[query.LabelPodGroup], pod.Namespace, key)
				}
				checkGroup(want)
				checked++
			}
			return base.Create(ctx, obj, opts...)
		},
	})
	for pass := 0; pass < 8; pass++ {
		r.Expectations = workloadtypes.NewExpectations() // The watch confirms the preceding writes.
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		if checked > 0 {
			pods := gangPodsByInstance(t, c, ir.Namespace)["0"]
			if checked != want || len(pods) != int(want) || countOnRevision(pods, rebuilt) != int(want) {
				t.Fatalf("checked %d creates and found %v, want %d pods on %s", checked, pods, want, rebuilt)
			}
			return
		}
	}
	t.Fatalf("no pods were created on revision %s", rebuilt)
}

func TestGangWidth_GroupStillFitsThePodsOfAStoppedRecreate(t *testing.T) {
	g := newGangReaders(t, 1)
	clock := clocktesting.NewFakeClock(time.Now())
	g.r.Clock = clock
	withLifecycleConfig(g.r, "{"+lifecycleTimeoutFields+`,"updateRetry":{"maxAttempts":3,"initialDelay":"1h","maxDelay":"2h","multiplier":2}}`)
	editGangAndWaitForPods(t, g, 3)
	if n := g.groups()[0].Spec.MinMember; n != 4 {
		t.Fatalf("the edit created four pods under a group asking for %d", n)
	}
	for _, pod := range listPods(t, g.base, g.ir.Namespace) {
		if pod.Labels[query.LabelRunner] != workloadtypes.RunnerLeader {
			continue
		}
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: corev1.ContainersReady, Status: corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(clock.Now()),
		})
		if err := g.base.Status().Update(context.Background(), &pod); err != nil {
			t.Fatal(err)
		}
	}
	g.pass()
	clock.Step(30*time.Minute + time.Second)
	g.pass()
	stored := &v1beta1.InferenceReplica{}
	if err := g.base.Get(context.Background(), g.req.NamespacedName, stored); err != nil {
		t.Fatal(err)
	}
	row := rowAt(stored, 0)
	if row == nil || row.Operation == nil || row.Operation.Step != workloadtypes.UpdateStepParked {
		t.Fatalf("expected a stopped attempt after its deadline, got %+v", row)
	}
	g.pass()
	if pods := gangPodsByInstance(t, g.base, g.ir.Namespace)["0"]; len(pods) != 4 || countOnRevision(pods, row.Operation.TargetRevision) != 4 {
		t.Fatalf("expected four pods from the stopped update, got %v", pods)
	}
	if n := g.groups()[0].Spec.MinMember; n != 4 {
		t.Fatalf("four replacement pods still exist and the stopped attempt's group asks for %d", n)
	}
}

// TestGangWidth_ChangeDuringASurgeRetargets: a width edit that lands while
// a gang surge is in flight moves the target away from the pinned
// revision, so the surge is abandoned while its source stands, exactly as
// a template edit abandons it, and a fresh surge builds the replacement at
// the new width on the new revision.
//
// Cells: instance/Update/Surge/spec.gangWidth[grow]/before, instance/Update/GangSurgeTarget/spec.gangWidth[grow]/before
func TestGangWidth_ChangeDuringASurgeRetargets(t *testing.T) {
	ir := gangWidthIR("llama-engine", "prod", 1, v1beta1.UpdateStrategySurgeThenDrain)
	first := targetRevisionNameFor(t, ir)
	objs := seedReadyGang(ir, first, 1)
	ir.Spec.Runners[0].Template.Spec.Containers[0].Image = "sgl:2.0"
	ir.Spec.Runners[1].Template.Spec.Containers[0].Image = "sgl:2.0"
	ir.Generation++
	pinned := targetRevisionNameFor(t, ir)

	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	ctx := context.Background()
	for pass := 0; pass < 4; pass++ {
		r.Expectations = workloadtypes.NewExpectations() // the watch has confirmed the last pass's writes
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("surge pass %d: %v", pass, err)
		}
		if pods := gangPodsByInstance(t, c, ir.Namespace); len(pods["1"]) == 2 {
			break
		}
	}
	if pods := gangPodsByInstance(t, c, ir.Namespace); len(pods["1"]) != 2 || countOnRevision(pods["1"], pinned) != 2 {
		t.Fatalf("premise: the surge must have built its replacement on %s, got %v", pinned, pods)
	}

	// The width grows while the replacement is up but not yet promoted.
	live := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(ir), live); err != nil {
		t.Fatal(err)
	}
	setGangWidth(live, 2)
	if err := c.Update(ctx, live); err != nil {
		t.Fatalf("widen the gang: %v", err)
	}
	wide := targetRevisionNameFor(t, live)
	if wide == pinned {
		t.Fatalf("premise: the width edit must cut a new revision; both resolve to %s", pinned)
	}

	for pass := 0; pass < 8; pass++ {
		r.Expectations = workloadtypes.NewExpectations() // the watch has confirmed the last pass's writes
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("retarget pass %d: %v", pass, err)
		}
		if pods := gangPodsByInstance(t, c, ir.Namespace); countOnRevision(pods["1"], wide) == 3 && countOnRevision(pods["1"], pinned) == 0 {
			break
		}
	}
	pods := gangPodsByInstance(t, c, ir.Namespace)
	if got := pods["0"]; len(got) != 2 || countOnRevision(got, first) != 2 {
		t.Fatalf("the source gang must stand throughout on %s, got %v", first, got)
	}
	if got := pods["1"]; countOnRevision(got, pinned) != 0 || countOnRevision(got, wide) != 3 || len(got) != 3 {
		t.Fatalf("the pinned replacement must be retired and a three-member replacement built on %s, got %v", wide, got)
	}
}

func TestGangWidth_DrainingASecondEditCountsThePodsStillServing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		workers int32
	}{
		{"a third width", 2},
		{"the original width", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newGangReaders(t, 1)
			editGangAndWaitForPods(t, g, 3)
			putRebuiltGangInTraffic(t, g)
			edited := &v1beta1.InferenceReplica{}
			ctx := context.Background()
			if err := g.base.Get(ctx, g.req.NamespacedName, edited); err != nil {
				t.Fatal(err)
			}
			setGangWidth(edited, tc.workers)
			if err := g.base.Update(ctx, edited); err != nil {
				t.Fatal(err)
			}
			denied := refuseGangDrain(g)
			checkGangCountsDuringDrain(t, g, denied, 1)
			checkGangCountsDuringDrain(t, g, denied, 1)
			worker := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Name:      query.PodName(g.ir.NamePrefix(), workloadtypes.ComponentEngine, 0, workloadtypes.RunnerWorker, 2),
				Namespace: g.ir.Namespace,
			}}
			if err := g.base.Delete(ctx, worker); err != nil {
				t.Fatal(err)
			}
			checkGangCountsDuringDrain(t, g, denied, 0)
		})
	}
}

func putRebuiltGangInTraffic(t *testing.T, g *gangReaders) {
	t.Helper()
	ctx := context.Background()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}
	if err := g.base.Create(ctx, node); err != nil {
		t.Fatal(err)
	}
	for _, pod := range listPods(t, g.base, g.ir.Namespace) {
		pod.Spec.NodeName = node.Name
		if err := g.base.Update(ctx, &pod); err != nil {
			t.Fatal(err)
		}
		setPodCondition(&pod, corev1.ContainersReady, corev1.ConditionTrue)
		if err := g.base.Status().Update(ctx, &pod); err != nil {
			t.Fatal(err)
		}
	}
	g.pass()
	for _, pod := range listPods(t, g.base, g.ir.Namespace) {
		if !podreadiness.IsServing(&pod) {
			t.Fatalf("pod %s has not entered rotation", pod.Name)
		}
		setPodCondition(&pod, corev1.PodReady, corev1.ConditionTrue)
		if err := g.base.Status().Update(ctx, &pod); err != nil {
			t.Fatal(err)
		}
		if err := g.base.Create(ctx, sliceForIRPod(g.ir, &pod, true)); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatal(err)
		}
	}
}

func refuseGangDrain(g *gangReaders) error {
	denied := errors.New("pod status write refused")
	g.r.Client = interceptor.NewClient(g.r.Client.(client.WithWatch), interceptor.Funcs{
		List: listPodsAsCached,
		SubResourcePatch: func(ctx context.Context, base client.Client, sub string, obj client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, ok := obj.(*corev1.Pod); ok && sub == "status" {
				return denied
			}
			return base.SubResource(sub).Patch(ctx, obj, p, opts...)
		},
	})
	return denied
}

func listPodsAsCached(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.List(ctx, list, opts...); err != nil {
		return err
	}
	pods, ok := list.(*corev1.PodList)
	if !ok {
		return nil
	}
	transform := query.PodCacheTransform()
	for i := range pods.Items {
		obj, err := transform(&pods.Items[i])
		if err != nil {
			return err
		}
		pods.Items[i] = *obj.(*corev1.Pod)
	}
	return nil
}

func checkGangCountsDuringDrain(t *testing.T, g *gangReaders, denied error, want int32) {
	t.Helper()
	if err := g.passMayFail(); !errors.Is(err, denied) {
		t.Fatalf("expected the drain to wait for its pod write, got %v", err)
	}
	stored := &v1beta1.InferenceReplica{}
	if err := g.base.Get(context.Background(), g.req.NamespacedName, stored); err != nil {
		t.Fatal(err)
	}
	counts := stored.Status
	if counts.ServingReplicas != want || counts.ReadyReplicas != want || counts.AvailableReplicas != want || counts.UpdatedReadyReplicas != 0 {
		t.Errorf("got %d serving, %d ready, %d available and %d ready on the requested version, want %d serving, ready and available and zero on the requested version",
			counts.ServingReplicas, counts.ReadyReplicas, counts.AvailableReplicas, counts.UpdatedReadyReplicas, want)
	}
}

func TestGangWidth_DrainUsesPodSizeWhenTheRunningRevisionHasNone(t *testing.T) {
	t.Run("grow", func(t *testing.T) { checkDrainWithoutRecordedWidth(t, 4) })
	t.Run("shrink", func(t *testing.T) { checkDrainWithoutRecordedWidth(t, 2) })
}

func checkDrainWithoutRecordedWidth(t *testing.T, workers int32) {
	t.Helper()
	ir := gangWidthIR("example-engine", "team-a", 3, v1beta1.UpdateStrategyRecreatePod)
	original := revisionWithoutWidthFor(t, ir)
	r, base := newReconciler(t, ir, original)
	r.GangSchedulingAvailable = true
	g := &gangReaders{t: t, r: r, base: base, ir: ir, req: ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}}
	for pass := 0; pass < 6; pass++ {
		g.pass()
		if countOnRevision(gangPodsByInstance(t, base, ir.Namespace)["0"], original.Name) == 4 {
			break
		}
	}
	if pods := gangPodsByInstance(t, base, ir.Namespace)["0"]; len(pods) != 4 || countOnRevision(pods, original.Name) != 4 {
		t.Fatalf("want four pods on %s, got %v", original.Name, pods)
	}
	putRebuiltGangInTraffic(t, g)
	g.pass()
	ctx := context.Background()
	edited := &v1beta1.InferenceReplica{}
	if err := base.Get(ctx, g.req.NamespacedName, edited); err != nil {
		t.Fatal(err)
	}
	row := rowAt(edited, 0)
	if row == nil || row.RunningRevision != original.Name || row.Operation != nil {
		t.Fatalf("want a settled gang running %s, got %+v", original.Name, row)
	}
	setGangWidth(edited, workers)
	if err := base.Update(ctx, edited); err != nil {
		t.Fatal(err)
	}
	denied := refuseGangDrain(g)
	checkGangCountsDuringDrain(t, g, denied, 1)
	worker := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      query.PodName(ir.NamePrefix(), workloadtypes.ComponentEngine, 0, workloadtypes.RunnerWorker, 2),
		Namespace: ir.Namespace,
	}}
	if err := base.Delete(ctx, worker); err != nil {
		t.Fatal(err)
	}
	checkGangCountsDuringDrain(t, g, denied, 0)
	if pods := gangPodsByInstance(t, base, ir.Namespace)["0"]; len(pods) != 3 || countOnRevision(pods, original.Name) != 3 {
		t.Fatalf("want three surviving pods on %s, got %v", original.Name, pods)
	}
}

func TestGangWidth_DrainingGangMustServeAtItsOwnWidth(t *testing.T) {
	ir := gangWidthIR("example-engine", "team-a", 3, v1beta1.UpdateStrategyRecreatePod)
	original := targetRevisionNameFor(t, ir)
	pods := seedReadyGang(ir, original, 3)
	r, c := newReconciler(t, append([]client.Object{ir}, pods...)...)
	r.GangSchedulingAvailable = true
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	edited := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, req.NamespacedName, edited); err != nil {
		t.Fatal(err)
	}
	setGangWidth(edited, 2)
	if err := c.Update(ctx, edited); err != nil {
		t.Fatal(err)
	}
	denied := errors.New("pod status write refused")
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, base client.Client, sub string, obj client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, ok := obj.(*corev1.Pod); ok && sub == "status" {
				return denied
			}
			return base.SubResource(sub).Patch(ctx, obj, p, opts...)
		},
	})
	if _, err := r.Reconcile(ctx, req); !errors.Is(err, denied) {
		t.Fatalf("expected the first drain to stop at the pod write, got %v", err)
	}
	full := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, req.NamespacedName, full); err != nil {
		t.Fatal(err)
	}
	if full.Status.ServingReplicas != 1 || full.Status.ReadyReplicas != 1 || full.Status.AvailableReplicas != 1 {
		t.Fatalf("all four original members still serve, got %d serving, %d ready and %d available gangs", full.Status.ServingReplicas, full.Status.ReadyReplicas, full.Status.AvailableReplicas)
	}
	worker := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      query.PodName(ir.NamePrefix(), workloadtypes.ComponentEngine, 0, workloadtypes.RunnerWorker, 2),
		Namespace: ir.Namespace,
	}}
	if err := c.Delete(ctx, worker); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); !errors.Is(err, denied) {
		t.Fatalf("expected the next drain to stop at the pod write, got %v", err)
	}
	stored := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, req.NamespacedName, stored); err != nil {
		t.Fatal(err)
	}
	left := gangPodsByInstance(t, c, ir.Namespace)["0"]
	if len(left) != 3 || countOnRevision(left, original) != 3 {
		t.Fatalf("expected three pods from the original gang of four, got %v", left)
	}
	if stored.Status.ServingReplicas != 0 || stored.Status.ReadyReplicas != 0 || stored.Status.AvailableReplicas != 0 {
		t.Fatalf("three of four original members remain, got %d serving, %d ready and %d available gangs", stored.Status.ServingReplicas, stored.Status.ReadyReplicas, stored.Status.AvailableReplicas)
	}
}

// revisionWithoutWidthFor mints a ControllerRevision for ir that records no
// width: the same templates, metadata and topology, hashed without a worker
// count, owned by ir.
func revisionWithoutWidthFor(t *testing.T, ir *v1beta1.InferenceReplica) *appsv1.ControllerRevision {
	t.Helper()
	desired := desiredFromIR(ir, ir.Spec.Runners)
	scopeUID, err := revisionScopeUID(ir)
	if err != nil {
		t.Fatal(err)
	}
	hash, raw, err := revision.HashWithWorkerTopologyAndPairing(
		desired.PodSpec, desired.WorkerPodSpec,
		v1beta1convert.StripExcludedAnnotations(desired.PodTemplateObjectMeta, hashExcludedAnnotationKeys(ir)),
		desired.TopologyKey, desired.PairingProtocol, nil, scopeUID)
	if err != nil {
		t.Fatal(err)
	}
	key := irRevisionKey(ir)
	return &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:            revision.Name(key, hash),
			Namespace:       ir.Namespace,
			Labels:          revision.Labels(key),
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ir, irGVK)},
		},
		Data:     runtime.RawExtension{Raw: raw},
		Revision: 1,
	}
}

// revisionNamesFor lists the ControllerRevisions carrying ir's revision labels.
func revisionNamesFor(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) []string {
	t.Helper()
	list := &appsv1.ControllerRevisionList{}
	if err := c.List(context.Background(), list, client.InNamespace(ir.Namespace), client.MatchingLabels(revision.Labels(irRevisionKey(ir)))); err != nil {
		t.Fatal(err)
	}
	var names []string
	for i := range list.Items {
		names = append(names, list.Items[i].Name)
	}
	sort.Strings(names)
	return names
}

// TestGangWidth_RevisionWithoutWidthIsAdoptedWhenTheGangsMatch: a
// Component whose gangs run a revision that records no width reconciles at
// the width those gangs run. No revision exists under the hashed name, the
// width-free one records the
// same templates and its gangs run the desired width, so it stays the
// target: nothing is minted, no pod is created or deleted, and the rows
// stay Ready on it.
func TestGangWidth_RevisionWithoutWidthIsAdoptedWhenTheGangsMatch(t *testing.T) {
	ir := gangWidthIR("llama-engine", "prod", 2, v1beta1.UpdateStrategySurgeThenDrain)
	free := revisionWithoutWidthFor(t, ir)
	objs := append([]client.Object{free}, seedReadyGang(ir, free.Name, 2)...)
	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	ctx := context.Background()
	before := gangPodsByInstance(t, c, ir.Namespace)
	for pass := 0; pass < 3; pass++ {
		r.Expectations = workloadtypes.NewExpectations() // the watch has confirmed the last pass's writes
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
	}
	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(ir), fresh); err != nil {
		t.Fatal(err)
	}
	if fresh.Status.UpdateRevision != free.Name {
		t.Fatalf("the revision minted without a width must stay the target while its gangs run the desired width: update revision moved %s -> %s", free.Name, fresh.Status.UpdateRevision)
	}
	if after := gangPodsByInstance(t, c, ir.Namespace); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatalf("no pod may be created or deleted: before %v after %v", before, after)
	}
	if names := revisionNamesFor(t, c, ir); len(names) != 1 || names[0] != free.Name {
		t.Fatalf("no revision may be minted beside the adopted one, got %v", names)
	}
	row := instanceRow(t, c, ir)
	if row.Phase != v1beta1.OMENativeInstanceReady || row.RunningRevision != free.Name || row.Operation != nil {
		t.Fatalf("the gang must stay Ready on %s, got %+v (op %+v)", free.Name, row, row.Operation)
	}
}

// TestGangWidth_RevisionWithoutWidthIsKeptFromTheCacheOnceRecorded: the
// same Component across reconciles, its status naming the revision the
// spec last targeted rather than the one its gangs run, as it does once a
// pinned rollback has completed. The first pass confirms live that nothing
// exists under the hashed name and that the width-free revision is the
// replica's own; once the status names it, every later pass keeps it from
// the cache and reads no revision live. The pods are read from the cache
// throughout.
func TestGangWidth_RevisionWithoutWidthIsKeptFromTheCacheOnceRecorded(t *testing.T) {
	ir := gangWidthIR("llama-engine", "prod", 2, v1beta1.UpdateStrategySurgeThenDrain)
	free := revisionWithoutWidthFor(t, ir)
	objs := append([]client.Object{free}, seedReadyGang(ir, free.Name, 2)...)
	ir.Status.UpdateRevision = revision.Name(irRevisionKey(ir), "0123abcd")
	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	liveRevisionGets := 0
	r.APIReader = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*appsv1.ControllerRevision); ok {
				liveRevisionGets++
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	ctx := context.Background()
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if liveRevisionGets != 2 {
		t.Fatalf("the first pass confirms the hashed name and the width-free revision live, once each: %d revision reads", liveRevisionGets)
	}
	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(ir), fresh); err != nil {
		t.Fatal(err)
	}
	if fresh.Status.UpdateRevision != free.Name {
		t.Fatalf("the status must name the width-free revision after the first pass, got %q", fresh.Status.UpdateRevision)
	}
	for pass := 1; pass < 4; pass++ {
		r.Expectations = workloadtypes.NewExpectations() // the watch has confirmed the last pass's writes
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
	}
	if liveRevisionGets != 2 {
		t.Fatalf("once the status names the width-free revision no pass reads a revision live: %d revision reads after four passes", liveRevisionGets)
	}
	if names := revisionNamesFor(t, c, ir); len(names) != 1 || names[0] != free.Name {
		t.Fatalf("no revision may be minted beside the kept one, got %v", names)
	}
}

// TestGangWidth_RevisionWithoutWidthRollsWhenTheWidthIsEdited: the same
// Component with its width edited to three. Its gangs run two workers, so
// the width-free revision is not kept: the width-bearing revision is minted
// and the roll takes the gangs to it at the new width.
func TestGangWidth_RevisionWithoutWidthRollsWhenTheWidthIsEdited(t *testing.T) {
	ir := gangWidthIR("llama-engine", "prod", 2, v1beta1.UpdateStrategySurgeThenDrain)
	free := revisionWithoutWidthFor(t, ir)
	objs := append([]client.Object{free}, seedReadyGang(ir, free.Name, 2)...)
	setGangWidth(ir, 3)
	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	ctx := context.Background()
	for pass := 0; pass < 4; pass++ {
		r.Expectations = workloadtypes.NewExpectations() // the watch has confirmed the last pass's writes
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if pods := gangPodsByInstance(t, c, ir.Namespace); len(pods["1"]) == 4 {
			break
		}
	}
	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(ir), fresh); err != nil {
		t.Fatal(err)
	}
	if fresh.Status.UpdateRevision == free.Name {
		t.Fatalf("a desired width the gangs do not run must mint the width-bearing revision; the target is still %s", free.Name)
	}
	pods := gangPodsByInstance(t, c, ir.Namespace)
	if got := pods["0"]; len(got) != 3 || countOnRevision(got, free.Name) != 3 {
		t.Fatalf("the source gang must keep its three members on %s, got %v", free.Name, pods)
	}
	if got := pods["1"]; len(got) != 4 || countOnRevision(got, fresh.Status.UpdateRevision) != 4 {
		t.Fatalf("the replacement gang must be created whole at the new width on %s, got %v", fresh.Status.UpdateRevision, pods)
	}
}

// TestRunPassSteps_StopsAtTheFirstStepThatEndsThePass holds the step runner
// to the order of a pass: every step runs while each lets the pass go on,
// and the first step that ends the pass, or fails, is the last one run. A
// step that ends the pass leaves the result the pass returns on the record.
func TestRunPassSteps_StopsAtTheFirstStepThatEndsThePass(t *testing.T) {
	var ran []string
	step := func(name string, next bool, err error) passStep {
		return func(context.Context) (bool, error) {
			ran = append(ran, name)
			return next, err
		}
	}
	run := func(steps ...passStep) (done bool, order string, err error) {
		ran = nil
		done, err = runPassSteps(context.Background(), steps)
		return done, strings.Join(ran, ","), err
	}

	done, order, err := run(step("first", true, nil), step("second", true, nil))
	if err != nil || !done || order != "first,second" {
		t.Fatalf("every step went on: done=%v err=%v ran=%q, want done=true err=nil ran=first,second", done, err, order)
	}
	done, order, err = run(step("first", true, nil), step("ends", false, nil), step("never", true, nil))
	if err != nil || done || order != "first,ends" {
		t.Fatalf("a step ended the pass: done=%v err=%v ran=%q, want done=false err=nil ran=first,ends", done, err, order)
	}
	writeFailed := errors.New("write the status")
	done, order, err = run(step("fails", true, writeFailed), step("never", true, nil))
	if !errors.Is(err, writeFailed) || done || order != "fails" {
		t.Fatalf("a step failed: done=%v err=%v ran=%q, want done=false the step's error ran=fails", done, err, order)
	}

	pass := &replicaPass{}
	requeue := ctrl.Result{Requeue: true}
	done, order, err = run(step("first", true, nil), func(context.Context) (bool, error) {
		ran = append(ran, "ends")
		return pass.end(requeue, nil)
	}, step("never", true, nil))
	if err != nil || done || order != "first,ends" || pass.result != requeue {
		t.Fatalf("a step ended the pass with a result: done=%v err=%v ran=%q result=%+v, want done=false err=nil ran=first,ends result=%+v", done, err, order, pass.result, requeue)
	}
}

// A replica projected again after a deletion rolls back onto a revision
// its predecessor minted: the service owns that revision, so the new
// replica reads it as its own history, renders its stored template and
// gives it the service as an owner when it lacked one. A revision only
// another service's replica controls is still refused.
func TestRollbackRevision_ARevisionTheServiceOwnsAfterItsReplicaWasReplacedIsAccepted(t *testing.T) {
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "team-a", UID: "service-uid"}}
	controlledBy := func(replicaUID string) metav1.OwnerReference {
		return *metav1.NewControllerRef(&v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: "svc-engine", UID: types.UID(replicaUID)}}, irGVK)
	}
	serviceOwner := metav1.OwnerReference{APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceService", Name: service.Name, UID: service.UID}
	replica := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name: "svc-engine", Namespace: "team-a", UID: "replica-2",
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(service, isvcGVK)},
		},
		Spec: v1beta1.InferenceReplicaSpec{
			Component: v1beta1.EngineComponent,
			ParentRef: &v1beta1.ParentReference{Name: service.Name},
			Pacing:    &v1beta1.InferenceReplicaPacing{RollbackToRevision: ptr.To("svc-engine-aaaa")},
		},
	}
	predecessors := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Name: "svc-engine-aaaa", Namespace: "team-a",
		OwnerReferences: []metav1.OwnerReference{controlledBy("replica-1"), serviceOwner},
	}}
	own := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Name: "svc-engine-bbbb", Namespace: "team-a",
		OwnerReferences: []metav1.OwnerReference{controlledBy("replica-2")},
	}}
	otherService := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Name: "svc-engine-cccc", Namespace: "team-a",
		OwnerReferences: []metav1.OwnerReference{controlledBy("replica-9"), {APIVersion: serviceOwner.APIVersion, Kind: serviceOwner.Kind, Name: "svc", UID: "other-service-uid"}},
	}}
	recorder := record.NewFakeRecorder(4)
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(predecessors, own, otherService).Build()
	r := &Reconciler{Client: c, APIReader: c, Recorder: recorder}

	cr, err := r.rollbackRevision(context.Background(), replica, replica)
	if err != nil || cr == nil || cr.Name != predecessors.Name {
		t.Fatalf("the predecessor's revision the service owns: cr=%v err=%v, want %s", cr, err, predecessors.Name)
	}

	replica.Spec.Pacing.RollbackToRevision = ptr.To(own.Name)
	cr, err = r.rollbackRevision(context.Background(), replica, replica)
	if err != nil || cr == nil || cr.Name != own.Name {
		t.Fatalf("the replica's own revision: cr=%v err=%v, want %s", cr, err, own.Name)
	}
	stored := &appsv1.ControllerRevision{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(own), stored); err != nil {
		t.Fatal(err)
	}
	owned := false
	for _, ref := range stored.OwnerReferences {
		owned = owned || (ref.UID == service.UID && ref.Controller == nil)
	}
	if !owned {
		t.Fatalf("a revision of the replica's own minted without the service must gain it as an owner, got %+v", stored.OwnerReferences)
	}

	replica.Spec.Pacing.RollbackToRevision = ptr.To(otherService.Name)
	cr, err = r.rollbackRevision(context.Background(), replica, replica)
	if err != nil || cr != nil {
		t.Fatalf("another service's revision: cr=%v err=%v, want nil", cr, err)
	}
	select {
	case ev := <-recorder.Events:
		if !strings.Contains(ev, EventReasonRollbackRevisionForeign) {
			t.Fatalf("another service's revision must be refused with %s, got %q", EventReasonRollbackRevisionForeign, ev)
		}
	default:
		t.Fatal("another service's revision must raise a warning")
	}
}

// The history of a projected replica belongs to its service; a standalone
// replica's belongs to itself.
func TestRevisionScopeFollowsTheForm(t *testing.T) {
	projected := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{
		Name: "svc-engine", Namespace: "team-a", UID: "replica-uid",
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceService",
			Name: "svc", UID: "isvc-uid", Controller: ptr.To(true),
		}},
	}}
	scope := revisionScope(projected)
	if scope == nil || scope.UID != "isvc-uid" || scope.Name != "svc" || scope.Controller != nil {
		t.Fatalf("projected scope = %+v, want the service as a plain owner", scope)
	}
	standalone := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "team-a", UID: "replica-uid"}}
	if got := revisionScope(standalone); got != nil {
		t.Fatalf("standalone scope = %+v, want none", got)
	}
}

// TestGangWidth_ScaleUpUnderACanaryStepSizesTheGroupForTheStablePods: a
// Component whose gang is widened from one worker to three under a canary
// step that holds its settled Instance on the narrow revision, and that is
// scaled up at the step. The new Instance is built on the step's stable
// side as a gang of two, and the PodGroup written for it is sized for those
// two pods, so the gang scheduler admits the gang it is given; the PodGroup
// pass and the Create pass read the new Instance's revision from one
// function.
//
// Cells: instance/Empty/spec.gangWidth[grow]/before, instance/Empty/spec.replicasUp/boundary@T-empty-create, instance/Empty/spec.partition/before
func TestGangWidth_ScaleUpUnderACanaryStepSizesTheGroupForTheStablePods(t *testing.T) {
	ir := gangWidthIR("llama-engine", "prod", 1, v1beta1.UpdateStrategyRecreatePod)
	narrow := targetRevisionNameFor(t, ir)
	objs := seedReadyGang(ir, narrow, 1)
	r, c := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.GangSchedulingAvailable = true
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	// The pass at the narrow width records the narrow revision beside the
	// settled gang, as a cluster that has run it for a while has.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("pass at the narrow width: %v", err)
	}

	// The gang is widened to three workers under a canary step that keeps
	// Instance 0 on the narrow revision, and a second Instance is added.
	edited := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(ir), edited); err != nil {
		t.Fatal(err)
	}
	setGangWidth(edited, 3)
	edited.Spec.Replicas = ptr.To[int32](2)
	edited.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: ptr.To[int32](1)}
	if err := c.Update(ctx, edited); err != nil {
		t.Fatalf("widen the gang and scale up under the step: %v", err)
	}
	for pass := 0; pass < 3; pass++ {
		r.Expectations = workloadtypes.NewExpectations() // the watch has confirmed the last pass's writes
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("pass %d after the edit: %v", pass, err)
		}
		if pods := gangPodsByInstance(t, c, ir.Namespace); len(pods["1"]) > 0 {
			break
		}
	}

	pods := gangPodsByInstance(t, c, ir.Namespace)
	if got := pods["1"]; len(got) != 2 || countOnRevision(got, narrow) != 2 {
		t.Fatalf("the new Instance must be built on the step's stable side as a gang of two on %s, got %v", narrow, pods)
	}
	group := &schedulingv1alpha1.PodGroup{}
	name := query.PodGroupName(ir.Spec.ParentRef.Name, workloadtypes.ComponentEngine, 1)
	if err := c.Get(ctx, client.ObjectKey{Namespace: ir.Namespace, Name: name}, group); err != nil {
		t.Fatalf("the new gang's PodGroup %s: %v", name, err)
	}
	if group.Spec.MinMember != int32(len(pods["1"])) {
		t.Fatalf("the new gang's PodGroup asks for %d members while the Create pass rendered %d pods; the gang scheduler never admits such a gang", group.Spec.MinMember, len(pods["1"]))
	}
	if group.Spec.MinMember != 2 {
		t.Fatalf("the new gang's PodGroup must be sized for a gang of two on the stable side, got MinMember %d", group.Spec.MinMember)
	}
}

// A pass leaves the pods it reads from the cache unchanged.

// Each list keeps its original objects even if a later write replaces a pod in the cache.
type observedPodList struct {
	list   *corev1.PodList
	before *corev1.PodList
}

type replicaPodListReader struct {
	client.Client
	lists  []observedPodList
	copied int
}

func (r *replicaPodListReader) List(ctx context.Context, obj client.ObjectList, opts ...client.ListOption) error {
	if err := r.Client.List(ctx, obj, opts...); err != nil {
		return err
	}
	if pods, ok := obj.(*corev1.PodList); ok {
		options := (&client.ListOptions{}).ApplyOptions(opts)
		if options.UnsafeDisableDeepCopy == nil || !*options.UnsafeDisableDeepCopy {
			r.copied += len(pods.Items)
		}
		r.lists = append(r.lists, observedPodList{pods, pods.DeepCopy()})
	}
	return nil
}

func (r *replicaPodListReader) checkUnchanged(t *testing.T) {
	t.Helper()
	for _, read := range r.lists {
		if len(read.list.Items) != len(read.before.Items) {
			t.Fatalf("the pass changed a list of %d pods to %d", len(read.before.Items), len(read.list.Items))
		}
		for i := range read.before.Items {
			pod := &read.before.Items[i]
			if !reflect.DeepEqual(pod, &read.list.Items[i]) {
				t.Fatalf("the pass changed listed pod %s at version %s", pod.Name, pod.ResourceVersion)
			}
		}
	}
}

func (r *replicaPodListReader) checkReads(t *testing.T, lists, pods int) {
	t.Helper()
	if len(r.lists) != lists || r.copied != 0 {
		t.Fatalf("the pass made %d lists and copied %d pods, want %d lists and zero copies", len(r.lists), r.copied, lists)
	}
	for _, read := range r.lists {
		if len(read.list.Items) != pods {
			t.Fatalf("the cache listed %d pods, want %d", len(read.list.Items), pods)
		}
	}
	r.checkUnchanged(t)
}

func TestReplicaPassLeavesListedPodsUnchanged(t *testing.T) {
	for _, shape := range fleetfixture.Shapes() {
		t.Run(shape.Name, func(t *testing.T) {
			reads := &replicaPodListReader{}
			pass, _ := newFleetPass(t, shape, func(r *Reconciler) {
				reads.Client = r.Client
				r.Client = reads
			})
			reads.checkUnchanged(t)
			reads.lists, reads.copied = nil, 0
			pass.Ops.Reset()
			pass.Run(t)
			if fleetfixture.Writes(pass.Ops.APIServer()) != 0 {
				t.Fatalf("pass at rest sent writes: %v", pass.Ops.APIServer())
			}
			count := shape.Instances * shape.Pods
			reads.checkReads(t, 2, count)

			// A running pod can lose its serving condition while its containers stay ready.
			pod := reads.lists[0].list.Items[0].DeepCopy()
			for i, condition := range pod.Status.Conditions {
				if condition.Type == query.ServingConditionType {
					pod.Status.Conditions = append(pod.Status.Conditions[:i], pod.Status.Conditions[i+1:]...)
					break
				}
			}
			if err := reads.Status().Update(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			reads.lists, reads.copied = nil, 0
			pass.Ops.Reset()
			pass.Run(t)
			if pass.Ops.APIServer()["status-patch/Pod"] != 1 {
				t.Fatalf("pass restoring the serving condition sent requests %v", pass.Ops.APIServer())
			}
			reads.checkReads(t, 3, count)
			for i, read := range reads.lists {
				items := read.list.Items
				pos := slices.IndexFunc(items, func(p corev1.Pod) bool { return p.UID == pod.UID })
				if pos < 0 || podreadiness.IsServing(&items[pos]) != (i > 0) {
					t.Errorf("list %d missing pod %s with serving=%t", i, pod.UID, i > 0)
				}
			}
		})
	}
}

// Cleanup checks that the replica still exists before acting.

func TestCleanupSkipsAMissingOrDeletingReplica(t *testing.T) {
	cached := fixtureIRWithRows("model-engine", uniformFixtureRows(2))
	deleting := cached.DeepCopy()
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	deleting.Finalizers = []string{TeardownFinalizer}
	rows := observedFromIR(cached).InstanceStatuses
	for _, tc := range []struct {
		name    string
		objects []client.Object
	}{
		{"the replica was removed", nil},
		{"the replica is being deleted", []client.Object{deleting}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c := newReconciler(t, tc.objects...)
			reads := &countingReader{Reader: c}
			r.APIReader = reads
			pass := replicaPass{reconciler: r, ir: cached}
			for i := range rows {
				current, err := pass.confirmCleanupInstance(t.Context(), &rows[i])
				if err != nil || current {
					t.Fatalf("instance %d: cleanup allowed = %v, error = %v", rows[i].Index, current, err)
				}
			}
			if reads.gets != 1 {
				t.Fatalf("read the replica %d times, want one", reads.gets)
			}
		})
	}
}

func TestCleanupReturnsTheReplicaReadError(t *testing.T) {
	cached := fixtureIRWithRows("model-engine", uniformFixtureRows(1))
	r, c := newReconciler(t, cached)
	cause := errors.New("replica read failed")
	r.APIReader = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return cause
		},
	})
	pass := replicaPass{reconciler: r, ir: cached}
	rows := observedFromIR(cached).InstanceStatuses
	current, err := pass.confirmCleanupInstance(t.Context(), &rows[0])
	if current || !errors.Is(err, cause) {
		t.Fatalf("cleanup allowed = %v, error = %v, want the read error", current, err)
	}
}

// The timeout condition uses the time of the pass.

// TestInstanceReadyTimeoutConditionTakesThePassClock: the condition that
// reports the Component's readiness deadline transitions at the pass's
// clock, never at the wall clock.
func TestInstanceReadyTimeoutConditionTakesThePassClock(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	r, _ := clockedReconciler(t, ir)
	input := workloadtypes.ReconcileInput{
		OwnerObject:             ir,
		WriteAggregateCondition: buildWriteAggregateCondition(r.statusWriter(), r.Client, ir),
	}
	r.reportInstanceReadyTimeout(context.Background(), r.Log, ir, input, 10*time.Minute)
	expectTransitionAtThePassClock(t, getFreshIR(t, r, ir).Status.Conditions, string(workloadtypes.ConditionInstanceReadyTimeoutUnconfigured))
}

// Repair and retry use their configured waiting times.

func TestReconcile_RetryAndRepairKeepTheirConfiguredWindows(t *testing.T) {
	ir := baselineIR("example-engine", "prod", 2)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance)}
	r, c := newReconciler(t, ir)
	withLifecycleConfig(r, `{"instanceReadyTimeout":"5s","updateRetry":{"maxAttempts":4,"initialDelay":"5s","maxDelay":"5s","multiplier":1}}`)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	rev := settleRevisionWithTwoPods(t, r, c, req, ir)
	ready := metav1.NewTime(passClockStart.Add(-time.Hour))
	seedPassClockRows(t, c, ir, rev, ready)
	clk := clocktesting.NewFakeClock(passClockStart.Truncate(time.Second))
	r.Clock = clk
	onFirstClockPodList(r, c, func() {
		clk.Step(10 * time.Second)
		stagePassClockPods(t, c, ir, rev, ready)
	})
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	fresh := storedIR(t, c, ir)
	block := retryBlockFor(t, fresh, rev)
	op := rowsByIndex(t, fresh)[1].Operation
	if block.State != v1beta1.RetryBlockBackoff || block.AttemptsStarted != 3 || block.NextRetryAt == nil || op == nil {
		t.Fatalf("expected a third failure in backoff and an open repair, got %+v and %+v", block, op)
	}
	want := clk.Now().Add(5 * time.Second)
	if got := block.NextRetryAt.Time; !got.Equal(want) {
		t.Errorf("retry due at %v, want %v for five seconds after the fault was observed at %v", got, want, clk.Now())
	}
	if got := op.Deadline.Time; !got.Equal(want) {
		t.Errorf("repair due at %v, want %v for five seconds after the repair opened at %v", got, want, clk.Now())
	}
}

func TestReconcile_RepairAdmittedAfterAnEarlierHold(t *testing.T) {
	ir := baselineIR("example-engine", "prod", 2)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance)}
	r, c := newReconciler(t, ir)
	withLifecycleConfig(r, `{"instanceReadyTimeout":"30m","updateRetry":{"maxAttempts":3,"initialDelay":"1h","maxDelay":"2h","multiplier":2}}`)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	rev := settleRevisionWithTwoPods(t, r, c, req, ir)
	ready := metav1.NewTime(passClockStart.Add(-time.Hour))
	seedPassClockRows(t, c, ir, rev, ready)
	fresh := storedIR(t, c, ir)
	held := metav1.NewTime(passClockStart.Truncate(time.Second))
	b := &fresh.Status.RetryBlocks[0]
	b.State, b.LastFailureAt, b.AttemptsStarted, b.NextRetryAt = v1beta1.RetryBlockHeld, &held, 3, nil
	if err := c.Status().Update(context.Background(), fresh); err != nil {
		t.Fatal(err)
	}
	clk := clocktesting.NewFakeClock(passClockStart)
	r.Clock = clk
	r.Expectations = workloadtypes.NewExpectations()
	onFirstClockPodList(r, c, func() {
		clk.Step(time.Second)
		stagePassClockPods(t, c, ir, rev, ready)
	})
	first := reconcileIR(t, r, c, req.NamespacedName, "open the repair")
	row := rowsByIndex(t, first)[1]
	if row.Operation == nil || row.Phase != v1beta1.OMENativeInstanceRestarting {
		t.Fatalf("want the repair open, got %+v", row)
	}
	if !row.Operation.StartedAt.After(held.Time) {
		t.Errorf("hold at %v, later repair opened at %v", held.Time, row.Operation.StartedAt.Time)
	}
	if got := len(podsOfInstance(t, c, 1)); got != 0 {
		t.Fatalf("first pass left %d pods for instance 1, want the failed pod removed", got)
	}
	r.Expectations = workloadtypes.NewExpectations()
	second := reconcileIR(t, r, c, req.NamespacedName, "rebuild the failed pod")
	if got := len(podsOfInstance(t, c, 1)); got != 1 {
		t.Errorf("second pass built %d pods, want 1 for the admitted repair, got %+v", got, rowsByIndex(t, second)[1])
	}
}

func onFirstClockPodList(r *Reconciler, c client.Client, observe func()) {
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, store client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, pods := list.(*corev1.PodList); pods && observe != nil {
				observe()
				observe = nil
			}
			return store.List(ctx, list, opts...)
		},
	})
}

// Peer addresses use the configured cluster domain.

// peerEndpointUnder renders an engine pod of a prefill/decode service through
// the engine deps a pass builds against the given operator ConfigMap data,
// and returns the decoder address the pod was given.
func peerEndpointUnder(t *testing.T, data map[string]string) string {
	t.Helper()
	r, _ := newReconciler(t)
	r.Clientset = kubefake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
		Data:       data,
	})
	r.ConfigCache = controllerconfig.NewConfigCache(0)
	pass := &replicaPass{reconciler: r, ir: &v1beta1.InferenceReplica{}, parent: coordinatedISVC(), log: logr.Discard()}
	ok, err := pass.buildEngineDeps(context.Background())
	if !ok || err != nil {
		t.Fatalf("buildEngineDeps: ok=%v err=%v", ok, err)
	}
	pod := renderedPod(v1beta1.EngineComponent)
	pass.deps.RenderHook(pod, "runner-0", 0, "eng123")
	got, _ := envValue(pod.Spec.Containers[0], "OME_DECODER_ENDPOINT")
	return got
}

// The decoder address a prefill pod is given ends with the cluster domain the
// ingress block of inferenceservice-config names, so a cluster whose DNS
// domain is not cluster.local still pairs its prefill and decode pods.
func TestBuildEngineDeps_PeerAddressesFollowTheConfiguredClusterDomain(t *testing.T) {
	got := peerEndpointUnder(t, map[string]string{
		controllerconfig.IngressConfigKeyName: `{"ingressGateway":"istio-system/gateway","ingressService":"gateway.istio-system","clusterDomain":"example.org"}`,
	})
	if got != "llama-decoder.prod.svc.example.org" {
		t.Fatalf("OME_DECODER_ENDPOINT = %q, want llama-decoder.prod.svc.example.org", got)
	}
}

// Without an ingress block, or with one that names no cluster domain, the
// address is the namespaced short name; no domain suffix is written into the
// binary.
func TestBuildEngineDeps_NoClusterDomainRendersTheShortPeerName(t *testing.T) {
	for name, data := range map[string]map[string]string{
		"no ingress block":  {},
		"no cluster domain": {controllerconfig.IngressConfigKeyName: `{"ingressGateway":"istio-system/gateway","ingressService":"gateway.istio-system"}`},
	} {
		if got := peerEndpointUnder(t, data); got != "llama-decoder.prod" {
			t.Errorf("%s: OME_DECODER_ENDPOINT = %q, want llama-decoder.prod", name, got)
		}
	}
}

// Creating pods incurs bounded work when every instance is already present.

var updateCreatePassGoldens = flag.Bool("update-create-pass", false, "re-record testdata/create_pass_allocations.json from this run")

// createPassShapes are the budget's shapes: the status write's three (the
// largest reference replica at 4,000 single-pod Instances, a quarter of
// it, 160 gangs of eight) and the largest reference gang service,
// 1,725 gangs of a leader and one worker.
func createPassShapes() []statusPublicationShape {
	return append(statusPublicationShapes(), statusPublicationShape{name: "gang/1725x2", instances: 1725, pods: 2})
}

// createPassFixture is one replica at rest behind the fake apiserver, with
// the engine's create pass wired through this controller's status closures
// as a pass wires it, and the counts of the replica's live reads, the pod
// lists and the writes the create pass makes.
type createPassFixture struct {
	deps         workloadtypes.Deps
	input        workloadtypes.ReconcileInput
	plan         workloadtypes.ComponentPlan
	target       *appsv1.ControllerRevision
	pods         *podsFromMemory
	replicaReads *fakeclient.Calls
	writes       *fakeclient.Calls
}

// podsFromMemory answers every Pod list from a list held in memory, the
// way the informer cache answers the engine, so the fake apiserver's JSON
// round trip over the pods is not in the count; every other call reaches
// the client. The pods are handed out uncopied: a create pass over a
// replica at rest reads them and writes none.
type podsFromMemory struct {
	client.Client
	pods  []corev1.Pod
	lists int
}

func (c *podsFromMemory) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	pods, ok := list.(*corev1.PodList)
	if !ok {
		return c.Client.List(ctx, list, opts...)
	}
	c.lists++
	pods.Items = c.pods
	return nil
}

// newCreatePassFixture stores the replica in the column form production
// writes, every Instance Ready on the spec revision with every pod serving,
// and builds the engine's input from the pass's decoded copy through the
// controller's own builder, so the create pass commits through the same
// status closures a pass gives it. The create pass is run until one writes
// nothing, so the measured one is the steady one.
func newCreatePassFixture(tb testing.TB, shape statusPublicationShape) *createPassFixture {
	tb.Helper()
	ir := baselineIR("llama-engine", "default", int32(shape.instances))
	setRunnersOfShape(ir, shape)
	ir.Status = *irstatustest.LogicalStatus(irstatustest.ReadySinceRows(shape.instances))
	count := int32(shape.instances)
	ir.Status.ObservedGeneration = ir.Generation
	ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.AvailableReplicas = count, count, count
	ir.Status.UpdatedReplicas, ir.Status.UpdatedReadyReplicas = count, count
	ir.Status.CurrentRevision, ir.Status.UpdateRevision = irstatustest.Revision, irstatustest.Revision
	selection, err := irstatus.SelectCandidate(&ir.Status, publicationColumnBound)
	if err != nil || selection.Selected != irstatus.EncodingColumnarV2 {
		tb.Fatalf("%s: SelectCandidate() = %+v, %v; the column form must be selected", shape.name, selection, err)
	}
	stored := ir.DeepCopy()
	stored.Status = *selection.SelectedCandidate().Status

	pods := make([]corev1.Pod, 0, shape.instances*shape.pods)
	for _, pod := range statusPublicationPods(ir, shape) {
		pods = append(pods, *pod)
	}

	replicaReads := fakeclient.CountingVerb(fakeclient.Get).OnKind(&v1beta1.InferenceReplica{})
	writes := fakeclient.CountingWrites()
	apiserver := fakeclient.New(tb,
		fakeclient.WithObjects(stored),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}),
		replicaReads, writes)

	decoder := irstatus.NewDecoder(publicationColumnBound)
	reconciler := &Reconciler{
		Client:                apiserver,
		APIReader:             apiserver,
		Log:                   logf.Log.WithName("create-pass"),
		Recorder:              record.NewFakeRecorder(16),
		Expectations:          workloadtypes.NewExpectations(),
		InstanceStatusDecoder: decoder,
		InstanceStatusTarget:  irstatus.EncodingColumnarV2,
	}
	passCopy := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(context.Background(), irstatus.NewReader(apiserver, decoder), client.ObjectKeyFromObject(stored), passCopy); err != nil {
		tb.Fatalf("%s: decode the pass's copy: %v", shape.name, err)
	}
	input := reconciler.buildReconcileInput(context.Background(), passCopy, passCopy.Spec.Runners, nil, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	component := v1beta1convert.ComponentTypeToWorkload(passCopy.Spec.Component)
	plan, err := workload.BuildPlan(component, input.DesiredSpec, input.ObservedState)
	if err != nil {
		tb.Fatalf("%s: BuildPlan: %v", shape.name, err)
	}
	cache := &podsFromMemory{Client: apiserver, pods: pods}
	f := &createPassFixture{
		deps: workloadtypes.Deps{
			Client:       cache,
			APIReader:    apiserver,
			Recorder:     reconciler.Recorder,
			Expectations: reconciler.Expectations,
		},
		input:        input,
		plan:         plan,
		target:       &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: irstatustest.Revision, Namespace: ir.Namespace}},
		pods:         cache,
		replicaReads: replicaReads,
		writes:       writes,
	}
	f.settle(tb)
	return f
}

// run is one create pass over the fixture, with the per-pass records the
// engine's entry gives a pass.
func (f *createPassFixture) run(tb testing.TB) {
	tb.Helper()
	input := f.input
	input.ObservedState.IndexRows()
	input.Pacing = &workloadtypes.APIPacing{}
	input.PromoteWindow = &workloadtypes.PromoteWindow{}
	input.PassWake = &workloadtypes.PassWake{}
	input.Swept = &workloadtypes.SweptPods{}
	input.Held = &workloadtypes.HeldInstances{}
	if _, err := workloadops.Create(context.Background(), f.deps, input, f.plan, f.target); err != nil {
		tb.Fatalf("Create: %v", err)
	}
}

// runCounting runs one create pass and returns the replica's live reads,
// the pod lists and the writes it made.
func (f *createPassFixture) runCounting(tb testing.TB) (replicaReads, podLists, writes int) {
	tb.Helper()
	readsBefore, listsBefore, writesBefore := f.replicaReads.Count(), f.pods.lists, f.writes.Count()
	f.run(tb)
	return f.replicaReads.Count() - readsBefore, f.pods.lists - listsBefore, f.writes.Count() - writesBefore
}

// settle runs create passes until one writes nothing: the first ones write
// what the fixture leaves to the controller.
func (f *createPassFixture) settle(tb testing.TB) {
	tb.Helper()
	for i := 0; i < 8; i++ {
		if _, _, writes := f.runCounting(tb); writes == 0 {
			return
		}
	}
	tb.Fatalf("the replica did not come to rest in 8 create passes")
}

// BenchmarkCreatePassAtRest is the cost of the create pass of one pass over
// a replica at rest at fleet size, with the replica's live reads it makes
// beside the time.
func BenchmarkCreatePassAtRest(b *testing.B) {
	for _, shape := range createPassShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newCreatePassFixture(b, shape)
			b.ReportAllocs()
			start := f.replicaReads.Count()
			b.ResetTimer()
			for b.Loop() {
				f.run(b)
			}
			b.StopTimer()
			b.ReportMetric(float64(f.replicaReads.Count()-start)/float64(b.N), "replica-reads/op")
		})
	}
}

// TestCreatePassAtRestStaysWithinBudget holds the allocations and the bytes
// of the create pass of one pass over a replica at rest, at 1,000 and 4,000
// single-pod Instances, at 160 gangs of eight and at 1,725 gangs of two, to
// the recorded golden, with the live reads of the replica and the pod lists
// it makes. A create pass over a replica at rest reads the replica live no
// times, since its finishes are found unchanged on the pass's copy, and
// writes nothing.
func TestCreatePassAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "create_pass_allocations.json"), *updateCreatePassGoldens)
	defer golden.Close()
	for _, shape := range createPassShapes() {
		f := newCreatePassFixture(t, shape)
		golden.Check(shape.name+"/allocations", func() { f.run(t) })
		golden.CheckBytes(shape.name+"/bytes", func() { f.run(t) })
		replicaReads, podLists, writes := f.runCounting(t)
		golden.CheckCount(shape.name+"/replica-live-reads", int64(replicaReads))
		golden.CheckCount(shape.name+"/pod-lists", int64(podLists))
		if replicaReads != 0 {
			t.Errorf("%s: the create pass read the replica live %d times; a batch of finishes found unchanged on the pass's copy is answered without a read", shape.name, replicaReads)
		}
		if writes != 0 {
			t.Errorf("%s: the create pass wrote %d times; a replica at rest is not written", shape.name, writes)
		}
	}
}

// A pass over a settled replica stays within its request and allocation limits.

var updateFleetPassGoldens = flag.Bool("update-fleet-pass", false, "re-record testdata/fleet_pass_allocations.json from this run")

// fleetReconciler wires the reconciler as cmd/manager does: cache for its
// reads and writes, live for its authoritative reads, and clientset for
// its operator configuration.
func fleetReconciler(cache client.Client, live client.Reader, clientset kubernetes.Interface) *Reconciler {
	return &Reconciler{
		Client:                   cache,
		APIReader:                live,
		Clientset:                clientset,
		ConfigCache:              controllerconfig.NewConfigCache(fleetfixture.ConfigCacheTTL),
		Log:                      fleetfixture.Logger("InferenceReplica"),
		Recorder:                 &record.FakeRecorder{},
		InstanceStatusDecoder:    irstatus.NewDecoder(fleetfixture.DecodeBound),
		InstanceStatusTarget:     irstatus.EncodingColumnarV2,
		Expectations:             workloadtypes.NewExpectations(),
		ScaleUpPodBatchSize:      ptr.To(int32(100)),
		ScaleDownPodBatchSize:    ptr.To(intstr.FromInt32(100)),
		ScaleDownRequeueInterval: 5 * time.Second,
		RepairBatchSize:          ptr.To(int32(10)),
	}
}

// newFleetPass seeds a replica at rest, its parent, its pods and their
// endpoint slices in a fake apiserver, fronts it with the manager's cache
// and its field indexes, and wires the reconciler as cmd/manager does. The
// replica is at rest: every Instance Ready on the spec revision with all its
// pods serving and available, nothing to create, move or repair.
func newFleetPass(tb testing.TB, shape fleetfixture.Shape, setup func(*Reconciler)) (*fleetfixture.Pass, *kubefake.Clientset) {
	tb.Helper()
	scheme := fakeclient.Scheme(tb, schedulingv1alpha1.AddToScheme)
	ir := fleetfixture.Replica(shape)
	ir.Finalizers = []string{TeardownFinalizer}
	revision := fleetRevisionName(tb, ir)
	fleetfixture.Counters(&ir.Status, shape, revision, ir.Generation)
	ir.Status.InstanceStatuses = fleetfixture.Rows(shape, revision)
	objects := []client.Object{ir, fleetfixture.Parent()}
	pods := fleetfixture.Pods(ir, shape, query.RevisionFromName(revision).Hash())
	objects = append(objects, pods...)
	objects = append(objects, fleetfixture.EndpointSlices(ir, pods)...)
	objects = append(objects, fleetfixture.Nodes()...)
	objects = append(objects, fleetGroups(ir, shape)...)

	base := fakeclient.New(tb, fakeclient.WithScheme(scheme), fakeclient.UIDsOnCreate(),
		fakeclient.WithObjects(objects...),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}))
	ops := fakeclient.NewOperations()
	cache := fakeclient.Cached(tb, base, ops,
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		fakeclient.WithIndex(&schedulingv1alpha1.PodGroup{}, workloadgang.PodGroupControllerUIDIndexField, workloadgang.PodGroupControllerUIDIndexExtractor),
		fakeclient.WithIndex(&v1beta1.InferenceReplica{}, irUIDIndexField, irUIDIndexExtractor),
		fakeclient.WithIndex(&corev1.Node{}, query.NodeUnschedulableField, query.NodeUnschedulableIndexExtractor))
	set := kubefake.NewSimpleClientset(fleetfixture.OperatorConfig())
	r := fleetReconciler(cache, fakeclient.CountingReader(base, ops), set)
	r.GangSchedulingAvailable = shape.Pods > 1
	if setup != nil {
		setup(r)
	}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	pass := &fleetfixture.Pass{Ops: ops, Reconcile: func(ctx context.Context) error {
		_, err := r.Reconcile(ctx, request)
		return err
	}}
	pass.Settle(tb)
	fleetAtRest(tb, cache, request.NamespacedName, shape, revision)
	return pass, set
}

// fleetAtRest requires the settled replica to be fully at rest: every
// Instance counted on every counter, both revisions the spec revision. A
// settle that stops at the first pass with no writes can stop early, and
// the budget would then lock the cost of a replica still converging.
func fleetAtRest(tb testing.TB, reads client.Reader, key client.ObjectKey, shape fleetfixture.Shape, revision string) {
	tb.Helper()
	got := &v1beta1.InferenceReplica{}
	if err := reads.Get(context.Background(), key, got); err != nil {
		tb.Fatalf("read the settled replica: %v", err)
	}
	n := int32(shape.Instances)
	counts := []struct {
		name  string
		count int32
	}{
		{"replicas", got.Status.Replicas},
		{"ready", got.Status.ReadyReplicas},
		{"serving", got.Status.ServingReplicas},
		{"available", got.Status.AvailableReplicas},
		{"updated", got.Status.UpdatedReplicas},
		{"updatedReady", got.Status.UpdatedReadyReplicas},
	}
	rested := true
	for _, c := range counts {
		if c.count != n {
			tb.Errorf("the settled replica holds %d %s of %d Instances; the budget measures a replica at rest", c.count, c.name, n)
			rested = false
		}
	}
	if got.Status.CurrentRevision != revision || got.Status.UpdateRevision != revision {
		tb.Errorf("the settled replica runs %s to %s, not the spec revision %s; the budget measures a replica at rest",
			got.Status.CurrentRevision, got.Status.UpdateRevision, revision)
		rested = false
	}
	if !rested {
		tb.FailNow()
	}
}

// fleetRevisionName is the ControllerRevision name the controller mints for
// the replica's spec, read from a scratch pass over an empty copy.
func fleetRevisionName(tb testing.TB, ir *v1beta1.InferenceReplica) string {
	tb.Helper()
	scratch := ir.DeepCopy()
	scratch.Spec.Replicas = ptr.To(int32(0))
	c := fakeclient.New(tb, fakeclient.WithObjects(scratch), fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}))
	r := fleetReconciler(c, c, kubefake.NewSimpleClientset(fleetfixture.OperatorConfig()))
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(scratch)}); err != nil {
		tb.Fatalf("scratch pass to mint the revision: %v", err)
	}
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(scratch), got); err != nil {
		tb.Fatal(err)
	}
	if got.Status.UpdateRevision == "" {
		tb.Fatal("the scratch pass recorded no update revision")
	}
	return got.Status.UpdateRevision
}

// BenchmarkFleetPass is the wall time, the allocations and the client calls
// of one pass over a replica at rest, per shape.
func BenchmarkFleetPass(b *testing.B) {
	for _, shape := range fleetfixture.Shapes() {
		b.Run(shape.Name, func(b *testing.B) {
			pass, _ := newFleetPass(b, shape, nil)
			pass.Ops.Reset()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				pass.Run(b)
			}
			b.StopTimer()
			fleetfixture.ReportOperations(b, pass.Ops)
		})
	}
}

// TestFleetPassAtRestStaysWithinBudget holds one pass of the replica
// controller over a replica at rest, at 1,000 and 4,000 single-pod Instances
// and at 160 gangs of eight: its allocations and its bytes at 10 percent,
// and every read the cache serves, every request the apiserver serves and
// every clientset call, each exactly. A pass over a replica at rest writes
// nothing. A change that makes the pass cheaper records the new cost with
// -update-fleet-pass and writes the reason in the golden's reason field.
func TestFleetPassAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "fleet_pass_allocations.json"), *updateFleetPassGoldens)
	for _, shape := range fleetfixture.Shapes() {
		pass, set := newFleetPass(t, shape, nil)
		set.ClearActions()
		samples := 0
		measurePass := func() {
			pass.Run(t)
			samples++
		}
		golden.Check(shape.Name+"/allocations", measurePass)
		golden.CheckBytes(shape.Name+"/bytes", measurePass)
		sampled := clientsetCallCounts(set)
		pass.Ops.Reset()
		set.ClearActions()
		pass.Run(t)
		fleetfixture.HoldOperations(golden, shape.Name, pass.Ops)
		calls := clientsetCallCounts(set)
		holdClientsetCalls(golden, shape.Name, calls)
		if !maps.EqualFunc(sampled, calls, func(total, one int) bool { return total == samples*one }) {
			t.Errorf("%s: %d memory passes made clientset calls %v, one counted pass made %v", shape.Name, samples, sampled, calls)
		}
		if writes := fleetfixture.Writes(pass.Ops.APIServer()); writes != 0 {
			t.Errorf("%s: the pass wrote %d times; a replica at rest is not written", shape.Name, writes)
		}
	}
	golden.Close()
}

// The fake clientset records ordinary requests, watches and proxy requests
// together. Read its history after the pass so counting adds no measured work.
func clientsetCallCounts(set *kubefake.Clientset) map[string]int {
	calls := map[string]int{}
	for _, action := range set.Actions() {
		calls[action.GetVerb()+"/"+action.GetResource().Resource]++
	}
	return calls
}

func holdClientsetCalls(golden *allocbudget.File, shape string, calls map[string]int) {
	for key, n := range calls {
		golden.CheckExactCount(shape+"/clientset/"+key, int64(n))
	}
	golden.CheckExactCount(shape+"/clientset/total", int64(fleetfixture.Total(calls)))
}

func TestFleetClientsetCountsGetsAndWatches(t *testing.T) {
	config := fleetfixture.OperatorConfig()
	set := kubefake.NewSimpleClientset(config)
	configMaps := set.CoreV1().ConfigMaps(config.Namespace)
	if _, err := configMaps.Get(t.Context(), config.Name, metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	stream, err := configMaps.Watch(t.Context(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stream.Stop()
	want := map[string]int{"get/configmaps": 1, "watch/configmaps": 1}
	if got := clientsetCallCounts(set); !maps.Equal(got, want) {
		t.Errorf("clientset calls = %v, want %v", got, want)
	}
}

func TestPodsControlledByReadsOwnersInPlace(t *testing.T) {
	ir := podGroupTestReplica()
	pods := statusPublicationPods(ir, statusPublicationShape{instances: 5, pods: 1})
	pods[1] = nil
	pods[2].OwnerReferences[0].UID = "other-replica"
	pods[3].OwnerReferences = nil
	want := []*corev1.Pod{pods[0], pods[4]}

	var got []*corev1.Pod
	resultAllocations := allocbudget.Measure(func() { got = slices.Clone(want) })
	ownerAllocations := allocbudget.Measure(func() { got = podsControlledBy(pods, ir.UID) })
	if !slices.Equal(got, want) {
		t.Fatal("the owner check must return both matching pods in their original order")
	}
	if ownerAllocations > resultAllocations {
		t.Errorf("checking %d pods made %d allocations, the result slice alone took %d", len(pods), ownerAllocations, resultAllocations)
	}
}

// fleetGroups are one PodGroup per gang of a gang shape, controlled by the
// replica and sized to the gang; the first passes bring them to what the
// plan asks for.
func fleetGroups(ir *v1beta1.InferenceReplica, shape fleetfixture.Shape) []client.Object {
	if shape.Pods <= 1 {
		return nil
	}
	component := v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component)
	var groups []client.Object
	for i := 0; i < shape.Instances; i++ {
		groups = append(groups, &schedulingv1alpha1.PodGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name:      query.PodGroupName(ir.NamePrefix(), component, int32(i)),
				Namespace: ir.Namespace,
				Labels:    map[string]string{query.LabelInstanceIdx: strconv.Itoa(i)},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ir,
					v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"))},
			},
			Spec: schedulingv1alpha1.PodGroupSpec{MinMember: int32(shape.Pods)},
		})
	}
	return groups
}

// The controller reconciles pod groups against the groups Kubernetes reports.

// The PodGroup pass reads the PodGroups this owner controls before it
// writes any gang's group. These tests drive the whole pass over a
// Component of gangs through two readers, the cache and the apiserver, and
// hold what a pass at rest reads and writes, and that a group someone
// deleted by hand comes back.

const gangInventoryKey = "topology.example.com/rack"

// readyGangsOnKey is gangs Ready one-worker gangs on revision rev, built as
// the engine builds them: a Ready row each, pods labelled with their
// group, each worker carrying the term that names its leader on key, each
// group recording key, and a serving endpoint per pod.
func readyGangsOnKey(ir *v1beta1.InferenceReplica, rev, key string, gangs int32) []client.Object {
	ir.Spec.Replicas = ptr.To(gangs)
	ir.Status.CurrentRevision, ir.Status.UpdateRevision = rev, rev
	ir.Status.ObservedGeneration = ir.Generation
	hash := query.RevisionFromName(rev).Hash()
	var objs []client.Object
	for idx := int32(0); idx < gangs; idx++ {
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: idx, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			RunningRevision: rev, PodCount: 2, ServingPodCount: 2,
		})
		groupName := query.PodGroupName(ir.Spec.ParentRef.Name, workloadtypes.ComponentEngine, idx)
		for _, runner := range []string{workloadtypes.RunnerLeader, workloadtypes.RunnerWorker} {
			pod := podForIR(ir, idx, runner, 0, true, true)
			pod.Labels[query.LabelRevisionHash] = hash
			pod.Labels[query.LabelPodGroup] = groupName
			if runner == workloadtypes.RunnerWorker {
				pod.Spec.Affinity = leaderAffinityOnKey(ir, idx, key)
			}
			objs = append(objs, pod, sliceForIRPod(ir, pod, true))
		}
		group := ownedPodGroupForIR(ir, groupName, idx)
		group.Annotations = map[string]string{query.AnnotationTopologyKey: key}
		group.Spec.MinMember = 2
		objs = append(objs, group)
	}
	return objs
}

// leaderAffinityOnKey is the affinity term the renderer gives a worker: it
// follows its gang's leader on key.
func leaderAffinityOnKey(ir *v1beta1.InferenceReplica, idx int32, key string) *corev1.Affinity {
	return &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
			TopologyKey: key,
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
				constants.InferenceServicePodLabelKey: ir.Spec.ParentRef.Name,
				constants.OMEComponentLabel:           string(workloadtypes.ComponentEngine),
				query.LabelInstanceIdx:                intToLabel(int64(idx)),
				query.LabelRunner:                     workloadtypes.RunnerLeader,
			}},
		}},
	}}
}

// gangReaders is a Component of gangs seen through two readers over one
// store: the cache, which may serve a PodGroup list it took before the
// store's last change, and the apiserver, which serves the store; each
// counts the PodGroup lists it served, and the cache counts the PodGroup
// and pod writes made through it.
type gangReaders struct {
	t     *testing.T
	r     *Reconciler
	base  client.Client
	ir    *v1beta1.InferenceReplica
	req   ctrl.Request
	stale struct {
		groups []schedulingv1alpha1.PodGroup
		left   int
	}
	cachedGroupLists, liveGroupLists int
	groupWrites, podWrites           *fakeclient.Calls
	// apiGone is set while the PodGroup API is removed from the cluster:
	// the apiserver answers every PodGroup list and write with NoKindMatch.
	apiGone bool
	// liveListFailure, when set, is what the apiserver answers a PodGroup
	// list with instead of the list.
	liveListFailure error
}

// newGangReaders seeds gangs Ready gangs on gangInventoryKey on a cluster
// with the PodGroup API, runs the passes that bring the groups to what the
// plan asks for, and installs the two counting readers.
func newGangReaders(t *testing.T, gangs int32) *gangReaders {
	t.Helper()
	return seedGangReaders(t, gangs, true)
}

// newGangReadersWithoutThePodGroupAPI seeds gangs Ready gangs on a cluster
// that never had the PodGroup API: no group exists, and the manager's
// discovery at its start found none.
func newGangReadersWithoutThePodGroupAPI(t *testing.T, gangs int32) *gangReaders {
	t.Helper()
	return seedGangReaders(t, gangs, false)
}

func seedGangReaders(t *testing.T, gangs int32, podGroupAPI bool) *gangReaders {
	t.Helper()
	ir := gangWidthIR("llama-engine", "prod", 1, v1beta1.UpdateStrategyRecreatePod)
	ir.Spec.TopologyKey = ptr.To(gangInventoryKey)
	var objs []client.Object
	for _, obj := range readyGangsOnKey(ir, targetRevisionNameFor(t, ir), gangInventoryKey, gangs) {
		if _, group := obj.(*schedulingv1alpha1.PodGroup); group && !podGroupAPI {
			continue
		}
		objs = append(objs, obj)
	}
	r, base := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.GangSchedulingAvailable = podGroupAPI
	g := &gangReaders{t: t, r: r, base: base, ir: ir, req: ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}}
	for pass := 0; pass < 3; pass++ {
		g.pass()
	}
	g.groupWrites = fakeclient.CountingWrites().OnKind(&schedulingv1alpha1.PodGroup{})
	g.podWrites = fakeclient.CountingWrites().OnKind(&corev1.Pod{})
	counted := fakeclient.Wrap(t, base.(client.WithWatch), g.groupWrites, g.podWrites)
	r.Client = interceptor.NewClient(counted, interceptor.Funcs{
		List: g.cacheList, Create: g.cacheCreate, Update: g.cacheUpdate, Delete: g.cacheDelete})
	r.APIReader = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{List: g.liveList})
	return g
}

// noPodGroupAPIAnswer is the apiserver's answer to a PodGroup list or
// write once the API is removed.
func noPodGroupAPIAnswer() error {
	return &apimeta.NoKindMatchError{GroupKind: schema.GroupKind{Group: "scheduling.x-k8s.io", Kind: "PodGroup"}}
}

// podGroupWriteRefused is the apiserver's answer to a write of obj: the
// no-API answer for a PodGroup while the API is removed, nil otherwise.
func (g *gangReaders) podGroupWriteRefused(obj client.Object) error {
	if _, group := obj.(*schedulingv1alpha1.PodGroup); group && g.apiGone {
		return noPodGroupAPIAnswer()
	}
	return nil
}

func (g *gangReaders) cacheCreate(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
	if err := g.podGroupWriteRefused(obj); err != nil {
		return err
	}
	return c.Create(ctx, obj, opts...)
}

func (g *gangReaders) cacheUpdate(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
	if err := g.podGroupWriteRefused(obj); err != nil {
		return err
	}
	return c.Update(ctx, obj, opts...)
}

func (g *gangReaders) cacheDelete(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
	if err := g.podGroupWriteRefused(obj); err != nil {
		return err
	}
	return c.Delete(ctx, obj, opts...)
}

// cacheList serves the cache's lists: a PodGroup list is counted and, while
// a list taken before the store's last change is left to serve, answered
// from it, in the namespace asked for and under the controller UID the
// list's field selector names, as the manager's cache index answers.
func (g *gangReaders) cacheList(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
	groups, ok := list.(*schedulingv1alpha1.PodGroupList)
	if !ok {
		return c.List(ctx, list, opts...)
	}
	g.cachedGroupLists++
	if g.stale.left == 0 {
		return c.List(ctx, list, opts...)
	}
	g.stale.left--
	options := client.ListOptions{}
	options.ApplyOptions(opts)
	groups.Items = nil
	for i := range g.stale.groups {
		if staleGroupSelected(&g.stale.groups[i], &options) {
			groups.Items = append(groups.Items, *g.stale.groups[i].DeepCopy())
		}
	}
	return nil
}

func staleGroupSelected(group *schedulingv1alpha1.PodGroup, options *client.ListOptions) bool {
	if options.Namespace != "" && group.Namespace != options.Namespace {
		return false
	}
	if options.FieldSelector == nil {
		return true
	}
	for _, req := range options.FieldSelector.Requirements() {
		if req.Field != workloadgang.PodGroupControllerUIDIndexField {
			return false
		}
		values := workloadgang.PodGroupControllerUIDIndexExtractor(group)
		if len(values) != 1 || values[0] != req.Value {
			return false
		}
	}
	return true
}

// liveList serves the apiserver's lists and counts the PodGroup lists; a
// PodGroup list is refused while the API is removed, or with the failure
// the test set.
func (g *gangReaders) liveList(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*schedulingv1alpha1.PodGroupList); ok {
		g.liveGroupLists++
		if g.apiGone {
			return noPodGroupAPIAnswer()
		}
		if g.liveListFailure != nil {
			return g.liveListFailure
		}
	}
	return c.List(ctx, list, opts...)
}

// passMayFail is one pass of the reconciler that hands its error back.
func (g *gangReaders) passMayFail() error {
	g.r.Expectations = workloadtypes.NewExpectations()
	_, err := g.r.Reconcile(context.Background(), g.req)
	return err
}

// removeThePodGroupAPI takes the PodGroup API out of the cluster: the
// apiserver deletes every group, as its own cleanup does when the kind
// goes, and from then on answers every PodGroup list and write with
// NoKindMatch. The manager keeps the discovery it made at its start.
func (g *gangReaders) removeThePodGroupAPI() {
	g.t.Helper()
	groups := g.groups()
	for i := range groups {
		if err := g.base.Delete(context.Background(), &groups[i]); err != nil {
			g.t.Fatalf("delete %s with the API: %v", groups[i].Name, err)
		}
	}
	g.apiGone = true
}

// reinstallThePodGroupAPI brings the PodGroup API back, with no group in it.
func (g *gangReaders) reinstallThePodGroupAPI() {
	g.apiGone = false
}

// requireCondition holds the GangSchedulingUnavailable condition the
// replica publishes, and returns it.
func (g *gangReaders) requireCondition(status metav1.ConditionStatus, reason workloadtypes.ConditionReason) metav1.Condition {
	g.t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := g.base.Get(context.Background(), g.req.NamespacedName, ir); err != nil {
		g.t.Fatalf("read the replica: %v", err)
	}
	cond := apimeta.FindStatusCondition(ir.Status.Conditions, string(workloadtypes.ConditionGangSchedulingUnavailable))
	if cond == nil {
		g.t.Fatalf("the replica publishes no %s condition", workloadtypes.ConditionGangSchedulingUnavailable)
	}
	if cond.Status != status || cond.Reason != string(reason) {
		g.t.Fatalf("%s is %s/%s, want %s/%s", cond.Type, cond.Status, cond.Reason, status, reason)
	}
	return *cond
}

// requireGroupWrites holds how many PodGroup writes the passes made.
func (g *gangReaders) requireGroupWrites(want int) {
	g.t.Helper()
	if n := g.groupWrites.Count(); n != want {
		g.t.Fatalf("the passes made %d PodGroup write(s), want %d", n, want)
	}
}

// pass is one pass of the reconciler, with the watch taken to have shown
// the last pass's writes.
func (g *gangReaders) pass() {
	g.t.Helper()
	g.r.Expectations = workloadtypes.NewExpectations()
	if _, err := g.r.Reconcile(context.Background(), g.req); err != nil {
		g.t.Fatalf("pass: %v", err)
	}
}

// groups lists the store's PodGroups.
func (g *gangReaders) groups() []schedulingv1alpha1.PodGroup {
	g.t.Helper()
	list := &schedulingv1alpha1.PodGroupList{}
	if err := g.base.List(context.Background(), list, client.InNamespace(g.ir.Namespace)); err != nil {
		g.t.Fatalf("list the groups: %v", err)
	}
	return list.Items
}

// cacheServesLastListOnce makes the cache answer its next PodGroup list
// with the groups as the store holds them now, whatever the store holds
// by then.
func (g *gangReaders) cacheServesLastListOnce() {
	g.stale.groups, g.stale.left = g.groups(), 1
}

// deleteGroupByHand removes gang idx's PodGroup from the store, as an
// operator's delete does.
func (g *gangReaders) deleteGroupByHand(idx int32) {
	g.t.Helper()
	group := &schedulingv1alpha1.PodGroup{ObjectMeta: metav1.ObjectMeta{
		Namespace: g.ir.Namespace, Name: query.PodGroupName(g.ir.Spec.ParentRef.Name, workloadtypes.ComponentEngine, idx),
	}}
	if err := g.base.Delete(context.Background(), group); err != nil {
		g.t.Fatalf("delete the group by hand: %v", err)
	}
}

// requireGroupOfGang holds that gang idx has its PodGroup: controlled by
// the replica, recording the key its workers carry, sized to the gang.
func (g *gangReaders) requireGroupOfGang(idx int32) {
	g.t.Helper()
	group := &schedulingv1alpha1.PodGroup{}
	name := query.PodGroupName(g.ir.Spec.ParentRef.Name, workloadtypes.ComponentEngine, idx)
	if err := g.base.Get(context.Background(), client.ObjectKey{Namespace: g.ir.Namespace, Name: name}, group); err != nil {
		g.t.Fatalf("gang %d has no PodGroup: %v", idx, err)
	}
	if controller := metav1.GetControllerOf(group); controller == nil || controller.UID != g.ir.UID {
		g.t.Fatalf("gang %d's PodGroup is controlled by %v, want the replica", idx, controller)
	}
	if key := group.Annotations[query.AnnotationTopologyKey]; key != gangInventoryKey {
		g.t.Fatalf("gang %d's PodGroup records %q, want its workers' %q", idx, key, gangInventoryKey)
	}
	if group.Spec.MinMember != 2 {
		g.t.Fatalf("gang %d's PodGroup asks for %d members, want 2", idx, group.Spec.MinMember)
	}
}

// requireNoPodWrite holds that no pass created, changed or deleted a pod.
func (g *gangReaders) requireNoPodWrite() {
	g.t.Helper()
	if n := g.podWrites.Count(); n != 0 {
		g.t.Fatalf("the passes wrote %d pod(s); a Component of Ready gangs must write none", n)
	}
}

// TestReconcile_GangsAtRestWriteNoPodGroup: two Ready gangs whose groups
// match the plan. A pass writes no PodGroup and no pod; the groups stand
// as they were.
func TestReconcile_GangsAtRestWriteNoPodGroup(t *testing.T) {
	g := newGangReaders(t, 2)
	before := g.groups()
	g.pass()
	if n := g.groupWrites.Count(); n != 0 {
		t.Fatalf("a pass over Ready gangs wrote %d PodGroup(s), want none", n)
	}
	g.requireNoPodWrite()
	after := g.groups()
	if len(after) != len(before) {
		t.Fatalf("the pass left %d group(s), want the %d it found", len(after), len(before))
	}
	for i := range before {
		if before[i].ResourceVersion != after[i].ResourceVersion {
			t.Fatalf("the pass changed %s (%s -> %s); a group that matches the plan is left alone", before[i].Name, before[i].ResourceVersion, after[i].ResourceVersion)
		}
	}
}

// TestReconcile_GangGroupDeletedByHandIsRecreated: someone deletes a Ready
// gang's PodGroup, and the cache has shown the deletion by the time the
// pass runs, as it has on the pass the delete event brings. The pass
// creates the group again, controlled by the replica and on the key the
// gang's workers carry, and touches no pod.
//
// Cells: instance/Ready/gang.podGroup[Deleted]/before
func TestReconcile_GangGroupDeletedByHandIsRecreated(t *testing.T) {
	g := newGangReaders(t, 2)
	g.deleteGroupByHand(1)
	g.pass()
	g.requireGroupOfGang(1)
	g.requireGroupOfGang(0)
	g.requireNoPodWrite()
	if n := g.groupWrites.Count(); n != 1 {
		t.Fatalf("the pass made %d PodGroup write(s), want the one create", n)
	}
}

// TestReconcile_GangGroupDeletedByHandIsRecreatedOnceTheCacheShowsTheDeletion:
// someone deletes a Ready gang's PodGroup, and a pass runs while the cache
// still lists the group. That pass touches no pod, and the group is back
// by the end of the pass after it, when the cache has caught up.
func TestReconcile_GangGroupDeletedByHandIsRecreatedOnceTheCacheShowsTheDeletion(t *testing.T) {
	g := newGangReaders(t, 2)
	g.cacheServesLastListOnce()
	g.deleteGroupByHand(0)
	g.pass()
	g.requireNoPodWrite()
	g.pass()
	g.requireGroupOfGang(0)
	g.requireGroupOfGang(1)
	g.requireNoPodWrite()
}

// requireGroupLists holds which reader served the owner's PodGroups over
// the passes so far.
func (g *gangReaders) requireGroupLists(cached, live int) {
	g.t.Helper()
	if g.cachedGroupLists != cached {
		g.t.Errorf("PodGroup lists served by the cache: got %d, want %d", g.cachedGroupLists, cached)
	}
	if g.liveGroupLists != live {
		g.t.Errorf("PodGroup lists served by the apiserver: got %d, want %d", g.liveGroupLists, live)
	}
}

// TestReconcile_GangsAtRestReadNoPodGroupLive: two Ready gangs whose groups
// match the plan. A pass reads the owner's PodGroups from the cache once
// and asks the apiserver for none.
func TestReconcile_GangsAtRestReadNoPodGroupLive(t *testing.T) {
	g := newGangReaders(t, 2)
	g.pass()
	g.requireGroupLists(1, 0)
	if n := g.groupWrites.Count(); n != 0 {
		t.Fatalf("a pass over Ready gangs wrote %d PodGroup(s), want none", n)
	}
}

// TestReconcile_GangGroupDeletedWhileTheCacheShowsItIsCreatedOnTheApiserversPicture:
// someone deletes a Ready gang's PodGroup. The pass whose cache still lists
// the group settles on the cache and asks the apiserver for nothing; the
// pass after, whose cache shows the name free, reads the owner's groups
// from the apiserver before it creates the group again.
func TestReconcile_GangGroupDeletedWhileTheCacheShowsItIsCreatedOnTheApiserversPicture(t *testing.T) {
	g := newGangReaders(t, 2)
	g.cacheServesLastListOnce()
	g.deleteGroupByHand(0)
	g.pass()
	g.requireGroupLists(1, 0)
	if n := g.groupWrites.Count(); n != 0 {
		t.Fatalf("the pass behind the deletion wrote %d PodGroup(s), want none", n)
	}
	g.pass()
	g.requireGroupLists(2, 1)
	g.requireGroupOfGang(0)
	if n := g.groupWrites.Count(); n != 1 {
		t.Fatalf("the passes made %d PodGroup write(s), want the one create", n)
	}
	g.requireNoPodWrite()
}

// TestReconcile_StaleSinglePodGroupIsDeletedOnTheApiserversInventory: a
// group left at an Instance the plan has made single-pod is found in the
// cache's inventory, and its deletion is decided on the apiserver's, read
// once before it.
func TestReconcile_StaleSinglePodGroupIsDeletedOnTheApiserversInventory(t *testing.T) {
	ir := baselineIR("llama-engine", "podgroup-stale-single", 1)
	pgName := query.PodGroupName(ir.Spec.ParentRef.Name, workloadtypes.ComponentEngine, 0)
	pg := ownedPodGroupForIR(ir, pgName, 0)
	pg.Finalizers = []string{"test.ome.io/hold"}
	r, c := newReconciler(t, ir, pg)
	reader := &podGroupListCountingReader{Reader: c}
	r.APIReader = reader
	r.GangSchedulingAvailable = true

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if reader.lists != 1 {
		t.Fatalf("the deletion read the apiserver's PodGroups %d time(s), want once", reader.lists)
	}
	got := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pg), got); err != nil {
		t.Fatalf("get the stale group: %v", err)
	}
	if got.DeletionTimestamp == nil {
		t.Fatalf("the stale group was not deleted")
	}
}

// TestReconcile_WithoutThePodGroupAPIAtStartGangsRunWithoutGroups: the
// manager started on a cluster without the PodGroup API. A pass over two
// Ready gangs asks neither reader for a PodGroup, writes none, and
// publishes GangSchedulingUnavailable=True; the pods keep running.
func TestReconcile_WithoutThePodGroupAPIAtStartGangsRunWithoutGroups(t *testing.T) {
	g := newGangReadersWithoutThePodGroupAPI(t, 2)
	g.pass()
	g.requireCondition(metav1.ConditionTrue, workloadtypes.ReasonPodGroupCRDNotInstalled)
	g.requireGroupLists(0, 0)
	g.requireGroupWrites(0)
	g.requireNoPodWrite()
}

// TestReconcile_PodGroupAPIRemovedUnderReadyGangsPublishesTheConditionAndGoesOn:
// the PodGroup API is removed while two Ready gangs run. The pass finds
// the names free in the cache, reads the apiserver before it would write,
// is told there is no PodGroup API, and goes on as on a cluster without
// it: no group written, no pod touched, GangSchedulingUnavailable=True.
// The pass after reads the apiserver first and writes no status at all,
// so the condition does not move on every pass.
//
// Cells: instance/Ready/api.notFound/before
func TestReconcile_PodGroupAPIRemovedUnderReadyGangsPublishesTheConditionAndGoesOn(t *testing.T) {
	g := newGangReaders(t, 2)
	g.removeThePodGroupAPI()
	g.pass()
	g.requireCondition(metav1.ConditionTrue, workloadtypes.ReasonPodGroupCRDNotInstalled)
	g.requireGroupLists(1, 1)
	g.requireGroupWrites(0)
	g.requireNoPodWrite()

	before := g.replicaResourceVersion()
	g.pass()
	g.requireCondition(metav1.ConditionTrue, workloadtypes.ReasonPodGroupCRDNotInstalled)
	if after := g.replicaResourceVersion(); after != before {
		t.Fatalf("the pass after the API's removal wrote the replica's status (%s -> %s); nothing changed", before, after)
	}
	g.requireGroupLists(1, 2)
	g.requireGroupWrites(0)
	g.requireNoPodWrite()
}

// TestReconcile_PodGroupAPIReinstalledIsNoticedOnTheNextPass: the PodGroup
// API was removed under two Ready gangs and is installed again, empty. The
// next pass reads the apiserver first, finds the API back, writes both
// groups again and publishes GangSchedulingUnavailable=False; the pass
// after that reads the cache again.
//
// Cells: instance/Ready/api.notFound/before
func TestReconcile_PodGroupAPIReinstalledIsNoticedOnTheNextPass(t *testing.T) {
	g := newGangReaders(t, 2)
	g.removeThePodGroupAPI()
	g.pass()
	g.pass()
	g.reinstallThePodGroupAPI()
	g.pass()
	g.requireCondition(metav1.ConditionFalse, workloadtypes.ReasonGangSchedulingAvailable)
	g.requireGroupOfGang(0)
	g.requireGroupOfGang(1)
	g.requireGroupWrites(2)
	g.requireGroupLists(1, 3)
	g.pass()
	g.requireGroupLists(2, 3)
	g.requireGroupWrites(2)
	g.requireNoPodWrite()
}

// TestReconcile_ATransientPodGroupListErrorEndsThePassAndKeepsTheCondition:
// a Ready gang's group was deleted by hand, so the pass reads the apiserver
// before it writes the group again, and the apiserver answers that list
// with a transient failure. The pass ends with that error and writes
// nothing, the condition keeps saying gang scheduling is available, and
// the pass after the failure writes the group.
func TestReconcile_ATransientPodGroupListErrorEndsThePassAndKeepsTheCondition(t *testing.T) {
	g := newGangReaders(t, 2)
	g.deleteGroupByHand(0)
	g.liveListFailure = apierrors.NewServiceUnavailable("the apiserver is busy")
	if err := g.passMayFail(); err == nil || !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("pass under a transient PodGroup list failure: error %v, want the failure", err)
	}
	g.requireCondition(metav1.ConditionFalse, workloadtypes.ReasonGangSchedulingAvailable)
	g.requireGroupWrites(0)
	g.liveListFailure = nil
	g.pass()
	g.requireGroupOfGang(0)
	g.requireGroupWrites(1)
	g.requireNoPodWrite()
}

// replicaResourceVersion is the stored replica's resource version, which
// moves on every status write.
func (g *gangReaders) replicaResourceVersion() string {
	g.t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := g.base.Get(context.Background(), g.req.NamespacedName, ir); err != nil {
		g.t.Fatalf("read the replica: %v", err)
	}
	return ir.ResourceVersion
}

// Changing a gang's scheduling key rebuilds it on the new key.

// The topology key of a gang Component is part of its revision, so moving
// it rolls every gang: the old pods are drained and deleted, and the gang is
// built again on the new key. The PodGroup pass publishes the key, and the
// engine renders the rebuilt gang on the key it published. Both decide on
// the one pod list the pass takes from the cache.

const (
	gangKeyBefore = "topology.example.com/rack"
	gangKeyAfter  = "topology.example.com/row"
)

// readyGangWithoutKey is a Ready one-worker gang on rev whose pods carry no
// generated topology term and whose PodGroup records no topology annotation.
func readyGangWithoutKey(ir *v1beta1.InferenceReplica, rev string) []client.Object {
	objs := seedReadyGang(ir, rev, 1)
	groupName := query.PodGroupName(ir.Spec.ParentRef.Name, workloadtypes.ComponentEngine, 0)
	for _, obj := range objs {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			continue
		}
		pod.Labels[query.LabelPodGroup] = groupName
	}
	group := ownedPodGroupForIR(ir, groupName, 0)
	group.Spec.MinMember = 2
	return append(objs, group)
}

// readyGangOnKey is a Ready one-worker gang on the revision rev, built as
// the engine builds one: the pods carry the group label, the worker carries
// the generated term that names its leader on key, and the group records
// key.
func readyGangOnKey(ir *v1beta1.InferenceReplica, rev, key string) []client.Object {
	objs := readyGangWithoutKey(ir, rev)
	for _, obj := range objs {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			continue
		}
		if pod.Labels[query.LabelRunner] != workloadtypes.RunnerWorker {
			continue
		}
		pod.Spec.Affinity = &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				TopologyKey: key,
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
					constants.InferenceServicePodLabelKey: ir.Spec.ParentRef.Name,
					constants.OMEComponentLabel:           string(workloadtypes.ComponentEngine),
					query.LabelInstanceIdx:                "0",
					query.LabelRunner:                     workloadtypes.RunnerLeader,
				}},
			}},
		}}
	}
	group := objs[len(objs)-1].(*schedulingv1alpha1.PodGroup)
	group.Annotations = map[string]string{query.AnnotationTopologyKey: key}
	return objs
}

// gangGroupKey is the topology key the gang's PodGroup records.
func gangGroupKey(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) string {
	t.Helper()
	group := &schedulingv1alpha1.PodGroup{}
	name := query.PodGroupName(ir.Spec.ParentRef.Name, workloadtypes.ComponentEngine, 0)
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: ir.Namespace, Name: name}, group); err != nil {
		t.Fatalf("get the gang's PodGroup: %v", err)
	}
	return group.Annotations[query.AnnotationTopologyKey]
}

// workerTermKeys lists the topology key of every required pod-affinity term
// the stored worker pods carry, in store order.
func workerTermKeys(pods []corev1.Pod) []string {
	var keys []string
	for i := range pods {
		pod := &pods[i]
		if pod.Labels[query.LabelRunner] != workloadtypes.RunnerWorker || pod.Spec.Affinity == nil || pod.Spec.Affinity.PodAffinity == nil {
			continue
		}
		for _, term := range pod.Spec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
			keys = append(keys, term.TopologyKey)
		}
	}
	return keys
}

// deleteOldGang runs the roll until the old gang is gone from the store
// and returns each pod as the engine deleted it: that is what a cache one
// step behind still lists.
func deleteOldGang(t *testing.T, r *Reconciler, base client.Client, ir *v1beta1.InferenceReplica) []corev1.Pod {
	t.Helper()
	var deleted []corev1.Pod
	r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if pod, ok := obj.(*corev1.Pod); ok {
				stored := &corev1.Pod{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(pod), stored); err == nil {
					deleted = append(deleted, *stored)
				}
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	for pass := 0; pass < 4 && len(listPods(t, base, ir.Namespace)) > 0; pass++ {
		r.Expectations = workloadtypes.NewExpectations() // the watch has confirmed the last pass's writes
		if _, err := r.Reconcile(context.Background(), req); err != nil {
			t.Fatalf("drain pass %d: %v", pass, err)
		}
	}
	if left := listPods(t, base, ir.Namespace); len(deleted) != 2 || len(left) != 0 {
		t.Fatalf("premise: the roll must delete the old gang's two pods; deleted %d, %d still stored", len(deleted), len(left))
	}
	return deleted
}

// cacheListingOnce is a cache that lists pods on the first pod list and
// the store's pods after that; served counts the lists of pods.
func cacheListingOnce(base client.Client, pods []corev1.Pod, served *int) client.Client {
	return interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			podList, ok := list.(*corev1.PodList)
			if !ok || *served > 0 {
				return c.List(ctx, list, opts...)
			}
			*served++
			podList.Items = append([]corev1.Pod(nil), pods...)
			return nil
		},
	})
}

// requireGangOnKey fails unless the store holds a leader and a worker on
// revision rev, the worker's affinity term names key, and the group
// records key.
func requireGangOnKey(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, rev, key string) {
	t.Helper()
	pods := listPods(t, c, ir.Namespace)
	if len(pods) != 2 {
		t.Fatalf("the rebuilt gang must have a leader and a worker, got %d pod(s)", len(pods))
	}
	for i := range pods {
		if got := pods[i].Labels[query.LabelRevisionHash]; got != query.RevisionFromName(rev).Hash() {
			t.Fatalf("pod %s carries revision hash %q, want the new revision's %q", pods[i].Name, got, query.RevisionFromName(rev).Hash())
		}
	}
	if keys := workerTermKeys(pods); len(keys) != 1 || keys[0] != key {
		t.Fatalf("the rebuilt worker's affinity term must name %q, got %v", key, keys)
	}
	if got := gangGroupKey(t, c, ir); got != key {
		t.Fatalf("the group records %q after the rebuild, want %q", got, key)
	}
}

// TestReconcile_GangKeyChangeRebuildsOnTheNewKeyFromOnePodList: the
// operator moves the topology key of a one-worker gang. The roll deletes
// the old pods. On the pass that follows, the cache still lists the deleted
// pods when the pass takes its list and has caught up by the time anything
// lists again; the apiserver lists none. The pass must create nothing and
// its group must record the new key, so that the gang built on the next
// pass carries the new key. A pass whose PodGroup pass and engine each
// listed the cache would settle the group on the old pods and build the
// gang on the old key, with the new revision's hash on it.
func TestReconcile_GangKeyChangeRebuildsOnTheNewKeyFromOnePodList(t *testing.T) {
	ir := gangWidthIR("llama-engine", "prod", 1, v1beta1.UpdateStrategyRecreatePod)
	ir.Spec.TopologyKey = ptr.To(gangKeyBefore)
	before := targetRevisionNameFor(t, ir)
	objs := readyGangOnKey(ir, before, gangKeyBefore)
	ir.Spec.TopologyKey = ptr.To(gangKeyAfter)
	ir.Generation++
	after := targetRevisionNameFor(t, ir)
	if after == before {
		t.Fatalf("premise: a key change must cut a new revision; both keys resolve to %s", before)
	}
	r, base := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.GangSchedulingAvailable = true
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	ctx := context.Background()
	deleted := deleteOldGang(t, r, base, ir)

	staleLists := 0
	r.Client = cacheListingOnce(base, deleted, &staleLists)
	r.APIReader = base
	r.Expectations = workloadtypes.NewExpectations()
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("the pass behind the deletes: %v", err)
	}
	if staleLists != 1 {
		t.Fatalf("premise: the pass must take its pod list from the cache once; it took %d", staleLists)
	}
	if pods := listPods(t, base, ir.Namespace); len(pods) != 0 {
		t.Fatalf("the pass whose cache still listed the deleted gang created %d pod(s), worker terms on %v; it must create none", len(pods), workerTermKeys(pods))
	}
	if key := gangGroupKey(t, base, ir); key != gangKeyAfter {
		t.Fatalf("the group records %q once the gang is empty on the apiserver, want %q", key, gangKeyAfter)
	}

	// The cache has caught up: the gang is built on the new key.
	r.Client = base
	for pass := 0; pass < 4 && len(listPods(t, base, ir.Namespace)) < 2; pass++ {
		r.Expectations = workloadtypes.NewExpectations()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("rebuild pass %d: %v", pass, err)
		}
	}
	requireGangOnKey(t, base, ir, after, gangKeyAfter)
}

// Enabling topology on a live topology-free revision must not require its
// pods to prove the new key. The old gang stays unannotated while it drains;
// its replacement is rendered and admitted on the new key.
func TestReconcile_GangKeyAddedToUnkeyedRevision(t *testing.T) {
	ir := gangWidthIR("llama-engine", "prod", 1, v1beta1.UpdateStrategyRecreatePod)
	oldRevision := revisionWithoutWidthFor(t, ir)
	before := oldRevision.Name
	route := routedLeaderSlice(ir, before)
	objs := append(readyGangWithoutKey(ir, before), oldRevision, route)
	ir.Spec.TopologyKey = ptr.To(gangKeyAfter)
	ir.Generation++
	after := targetRevisionNameFor(t, ir)
	if after == before {
		t.Fatalf("premise: adding a key must cut a new revision; both resolve to %s", before)
	}
	r, base := newReconciler(t, append([]client.Object{ir}, objs...)...)
	r.GangSchedulingAvailable = true
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	ctx := context.Background()

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("start draining the routed leader: %v", err)
	}
	if pods := listPods(t, base, ir.Namespace); len(pods) != 2 {
		t.Fatalf("while the Service lists the leader, want both old pods, got %d", len(pods))
	}
	row := instanceRow(t, base, ir)
	if row.Operation == nil || row.Operation.Step != "Drain" || row.Operation.TargetRevision != after || row.RunningRevision != before {
		t.Fatalf("the old gang must still be draining toward its replacement, got %+v", row)
	}
	if key := gangGroupKey(t, base, ir); key != "" {
		t.Fatalf("the old pods still stand on the unkeyed revision, got group key %q", key)
	}
	if err := base.Delete(ctx, route); err != nil {
		t.Fatal(err)
	}
	deleteOldGang(t, r, base, ir)

	r.Client = base
	for pass := 0; pass < 4 && len(listPods(t, base, ir.Namespace)) < 2; pass++ {
		r.Expectations = workloadtypes.NewExpectations()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("rebuild pass %d: %v", pass, err)
		}
	}
	requireGangOnKey(t, base, ir, after, gangKeyAfter)
}

func routedLeaderSlice(ir *v1beta1.InferenceReplica, revision string) *discoveryv1.EndpointSlice {
	leader := podForIR(ir, 0, workloadtypes.RunnerLeader, 0, true, true)
	leader.Labels[query.LabelRevisionHash] = query.RevisionFromName(revision).Hash()
	slice := sliceForIRPod(ir, leader, true)
	slice.Name += "-routed"
	slice.Labels[discoveryv1.LabelServiceName] = query.RoutedServiceForPod(ir.NamePrefix(), workloadtypes.ComponentEngine, leader)
	return slice
}

func TestGangWithoutRecordedTopologyWaitsForItsWorker(t *testing.T) {
	ir := gangWidthIR("model-engine", "team-a", 1, v1beta1.UpdateStrategyRecreatePod)
	old := revisionWithoutWidthFor(t, ir)
	objects := readyGangOnKey(ir, old.Name, gangKeyBefore)
	group := objects[len(objects)-1].(*schedulingv1alpha1.PodGroup)
	delete(group.Annotations, query.AnnotationTopologyKey)
	ir.Spec.TopologyKey = ptr.To(gangKeyAfter)
	ir.Generation++
	r, base := newReconciler(t, append([]client.Object{ir, old}, objects...)...)
	r.GangSchedulingAvailable = true
	pods := listPods(t, base, ir.Namespace)
	if keys := workerTermKeys(pods); len(keys) != 1 || keys[0] != gangKeyBefore {
		t.Fatalf("the live worker must start on the original key, got %v", keys)
	}
	for i := range pods {
		if pods[i].Labels[query.LabelRunner] == workloadtypes.RunnerWorker {
			if err := base.Delete(t.Context(), &pods[i]); err != nil {
				t.Fatal(err)
			}
		}
	}
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
	if err == nil || !strings.Contains(err.Error(), "cannot prove active topology") {
		t.Fatalf("a leader alone cannot show which key its missing worker used, got %v", err)
	}
	if pods := listPods(t, base, ir.Namespace); len(pods) != 1 || pods[0].Labels[query.LabelRunner] != workloadtypes.RunnerLeader {
		t.Fatalf("want the original leader to wait for proof of the key, got %d pods", len(pods))
	}
}

// Repair decisions use the time of the pass and the version on the failed pod.

var passClockStart = time.Date(2026, time.January, 2, 12, 0, 0, 0, time.UTC).Add(500 * time.Millisecond)

// One pod spends the last retry while another needs a repair. A second
// passes between those writes. The next pass must respect the hold.
func TestReconcile_SamePassHoldAndOpenAcrossASecondBoundary_StopsTheRepair(t *testing.T) {
	testSamePassRepair(t, nil, false)
}

func TestReconcile_StopsTheRepairOfTheVersionOnTheFailedPod(t *testing.T) {
	t.Run("status has no version", func(t *testing.T) {
		testSamePassRepair(t, ptr.To(""), false)
	})
	t.Run("a paused rollout still reports the older version", func(t *testing.T) {
		testSamePassRepair(t, ptr.To("example-older"), true)
	})
}

func testSamePassRepair(t *testing.T, recordedVersion *string, paused bool) {
	t.Helper()
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{
		RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance),
	}
	r, c := newReconciler(t, ir)
	r.Recorder = record.NewFakeRecorder(64)
	withLifecycleConfig(r, `{"instanceReadyTimeout":"30m","updateRetry":{"maxAttempts":3,"initialDelay":"1h","maxDelay":"2h","multiplier":2}}`)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}}

	rev := settleRevisionWithTwoPods(t, r, c, req, ir)
	if paused {
		stored := storedIR(t, c, ir)
		stored.Spec.Paused = true
		if err := c.Update(t.Context(), stored); err != nil {
			t.Fatal(err)
		}
	}
	readySince := metav1.NewTime(passClockStart.Add(-time.Hour))
	stagePassClockPods(t, c, ir, rev, readySince)
	seedPassClockRevisions(t, c, ir, rev, ptr.Deref(recordedVersion, rev), readySince)

	clk := clocktesting.NewFakeClock(passClockStart)
	r.Clock = clk
	r.Client = stepAfterRetryHold(t, c, rev, clk)
	r.Expectations = workloadtypes.NewExpectations()
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("pass 1 Reconcile: %v", err)
	}
	afterFirst := storedIR(t, c, ir)
	block := retryBlockFor(t, afterFirst, rev)
	firstRows := rowsByIndex(t, afterFirst)
	if block.State != v1beta1.RetryBlockHeld || block.AttemptsStarted != 3 {
		t.Fatalf("the first pass left the record %q at %d attempts, want Held at 3", block.State, block.AttemptsStarted)
	}
	if firstRows[0].Phase != v1beta1.OMENativeInstanceFailed {
		t.Fatalf("Instance 0 reads %q, want Failed under the held record", firstRows[0].Phase)
	}
	if firstRows[1].Phase != v1beta1.OMENativeInstanceRestarting || firstRows[1].Operation == nil {
		t.Fatalf("Instance 1 reads %+v, want an open repair", firstRows[1])
	}
	if got := firstRows[1].RunningRevision; got != rev {
		t.Fatalf("repair selected %q, want the version on the failed pod %q", got, rev)
	}
	if got := len(podsOfInstance(t, c, 1)); got != 0 {
		t.Fatalf("the first pass left %d Instance 1 pod(s), want the Failed pod deleted and nothing created", got)
	}
	opened := firstRows[1].Operation.StartedAt.Time
	if held := block.LastFailureAt.Time; !held.Equal(opened) {
		t.Errorf("one pass wrote two clock readings: the hold at %v, the repair opening at %v", held, opened)
	}
	if elapsed := clk.Since(passClockStart); elapsed != time.Second {
		t.Fatalf("the clock advanced by %v between the hold and the repair, want one second", elapsed)
	}

	// The API server keeps whole seconds only: what the next pass reads is
	// the truncated pair, as on a cluster.
	truncatePassClockTimes(t, c, afterFirst)

	r.Expectations = workloadtypes.NewExpectations()
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("pass 2 Reconcile: %v", err)
	}
	secondRows := rowsByIndex(t, storedIR(t, c, ir))
	if row := secondRows[1]; row.Phase != v1beta1.OMENativeInstanceFailed || row.Operation != nil {
		t.Errorf("Instance 1 reads phase %q operation %+v, want Failed with no operation: the repair stops before its first create", row.Phase, row.Operation)
	}
	if got := len(podsOfInstance(t, c, 1)); got != 0 {
		t.Errorf("the second pass built %d Instance 1 pod(s) on the held revision %s, want none", got, rev)
	}
}

func TestReconcile_RepairKeepsTheCurrentVersionFromLiveStatus(t *testing.T) {
	t.Run("cache has an older instance version", func(t *testing.T) {
		testRepairFromLiveStatus(t, false, false)
	})
	t.Run("cache has no current component version", func(t *testing.T) {
		testRepairFromLiveStatus(t, true, false)
	})
	t.Run("cache has no current component version after an earlier stop", func(t *testing.T) {
		testRepairFromLiveStatus(t, true, true)
	})
}

func testRepairFromLiveStatus(t *testing.T, componentVersionMissing, stoppedEarlier bool) {
	t.Helper()
	ir := baselineIR("example-engine", "prod", 2)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{RestartPolicy: ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance)}
	targetImage := ir.Spec.Runners[0].Template.Spec.Containers[0].Image
	const currentImage = "registry.example.com/runtime:v1"
	ir.Spec.Runners[0].Template.Spec.Containers[0].Image = currentImage
	r, c := newReconciler(t, ir)
	withLifecycleConfig(r, `{"instanceReadyTimeout":"30m","updateRetry":{"maxAttempts":3,"initialDelay":"1h","maxDelay":"2h","multiplier":2}}`)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	current := settleRevisionWithTwoPods(t, r, c, req, ir)

	edit := storedIR(t, c, ir)
	edit.Spec.Runners[0].Template.Spec.Containers[0].Image = targetImage
	edit.Spec.Paused = true
	edit.Generation++
	if err := c.Update(t.Context(), edit); err != nil {
		t.Fatal(err)
	}
	target := reconcileIR(t, r, c, req.NamespacedName, "record the target version").Status.UpdateRevision
	if target == "" || target == current {
		t.Fatalf("expected two versions, got %q and %q", current, target)
	}
	ready := metav1.NewTime(passClockStart.Add(-time.Hour))
	stagePassClockPods(t, c, ir, target, ready)
	seedPassClockRevisions(t, c, ir, target, current, ready)
	stored := storedIR(t, c, ir)
	stored.Status.CurrentRevision = current
	if stoppedEarlier {
		held := metav1.NewTime(passClockStart.Add(-time.Second))
		b := &stored.Status.RetryBlocks[0]
		b.State, b.LastFailureAt, b.AttemptsStarted, b.NextRetryAt = v1beta1.RetryBlockHeld, &held, 3, nil
	}
	if err := c.Status().Update(t.Context(), stored); err != nil {
		t.Fatal(err)
	}

	clk := clocktesting.NewFakeClock(passClockStart)
	r.Clock = clk
	cache := c
	if !stoppedEarlier {
		cache = stepAfterRetryHold(t, c, target, clk)
	}
	r.Client = withOlderVersionOnce(t, cache, componentVersionMissing)
	r.Expectations = workloadtypes.NewExpectations()
	first := reconcileIR(t, r, c, req.NamespacedName, "open the repair")
	if b := retryBlockFor(t, first, target); b.State != v1beta1.RetryBlockHeld || b.AttemptsStarted != 3 {
		t.Fatalf("expected the third failure to stop retries on the target, got %+v", b)
	}
	if row := rowsByIndex(t, first)[1]; row.Operation == nil || row.RunningRevision != current {
		t.Errorf("the open repair should keep current version %q, got %+v", current, row)
	}
	r.Client = c
	r.Expectations = workloadtypes.NewExpectations()
	reconcileIR(t, r, c, req.NamespacedName, "rebuild on the current version")
	pods := podsOfInstance(t, c, 1)
	if len(pods) != 1 {
		t.Fatalf("built %d replacement pods, want one", len(pods))
	}
	if got := pods[0].Labels[query.LabelRevisionHash]; got != query.RevisionFromName(current).Hash() || pods[0].Spec.Containers[0].Image != currentImage {
		t.Errorf("replacement has version %q and image %q, want %q and %q", got, pods[0].Spec.Containers[0].Image, current, currentImage)
	}
}

func withOlderVersionOnce(t *testing.T, c client.Client, componentVersionMissing bool) client.Client {
	t.Helper()
	sent := false
	t.Cleanup(func() {
		if !sent {
			t.Error("expected the pass to read the older version from the cache")
		}
	})
	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, store client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := store.Get(ctx, key, obj, opts...)
			replica, ok := obj.(*v1beta1.InferenceReplica)
			if err != nil || !ok || sent {
				return err
			}
			row := statusByIndex(replica.Status.InstanceStatuses, 1)
			if row == nil {
				t.Fatal("expected a stored version for instance 1")
			}
			if componentVersionMissing {
				replica.Status.CurrentRevision = ""
			} else {
				row.RunningRevision = "example-older"
			}
			sent = true
			return nil
		},
	})
}

// Advance the clock after the store accepts the hold and before the repair opens.
func stepAfterRetryHold(t *testing.T, c client.Client, rev string, clk *clocktesting.FakeClock) client.Client {
	t.Helper()
	advanced := false
	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, store client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			err := store.SubResource(sub).Update(ctx, obj, opts...)
			ir, ok := obj.(*v1beta1.InferenceReplica)
			if err != nil || advanced || sub != "status" || !ok {
				return err
			}
			if retryBlockFor(t, ir, rev).State == v1beta1.RetryBlockHeld {
				if row := statusByIndex(ir.Status.InstanceStatuses, 1); row == nil || row.Operation != nil {
					t.Fatalf("the repair must still be waiting to open when the hold is written, got %+v", row)
				}
				clk.Step(time.Second)
				advanced = true
			}
			return nil
		},
	})
}

// settleRevisionWithTwoPods runs passes until the replica owns its revision
// and one pod per Instance, and returns the revision both run.
func settleRevisionWithTwoPods(t *testing.T, r *Reconciler, c client.Client, req ctrl.Request, ir *v1beta1.InferenceReplica) string {
	t.Helper()
	for i := 0; i < 8; i++ {
		if _, err := r.Reconcile(context.Background(), req); err != nil {
			t.Fatalf("settle Reconcile: %v", err)
		}
		fresh := storedIR(t, c, ir)
		if fresh.Status.UpdateRevision != "" && len(allPods(t, c)) == 2 {
			return fresh.Status.UpdateRevision
		}
	}
	t.Fatalf("no revision with two pods after settling: %+v", storedIR(t, c, ir).Status)
	return ""
}

// stagePassClockPods replaces the settled pods: Instance 0's runner waits
// in a crash loop after Ready, Instance 1's pod sits Failed.
func stagePassClockPods(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, rev string, readySince metav1.Time) {
	t.Helper()
	ctx := context.Background()
	for _, idx := range []int32{0, 1} {
		for _, p := range podsOfInstance(t, c, idx) {
			if err := c.Delete(ctx, &p); err != nil {
				t.Fatalf("delete settled pod %s: %v", p.Name, err)
			}
		}
	}
	hash := query.RevisionFromName(rev).Hash()
	crashAt := readySince.Add(20 * time.Minute)
	down := podForIR(ir, 0, string(v1beta1.RunnerNameDefault), 0, false, false)
	down.Labels[query.LabelRevisionHash] = hash
	down.CreationTimestamp = metav1.NewTime(readySince.Add(-5 * time.Minute))
	down.Status.Phase = corev1.PodRunning
	down.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: false, RestartCount: 1,
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error",
			StartedAt:  metav1.NewTime(crashAt.Add(-10 * time.Second)),
			FinishedAt: metav1.NewTime(crashAt),
		}},
	}}
	down.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(crashAt)},
		{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(crashAt)},
	}
	deathAt := readySince.Add(25 * time.Minute)
	failed := podForIR(ir, 1, string(v1beta1.RunnerNameDefault), 0, false, false)
	failed.Labels[query.LabelRevisionHash] = hash
	failed.CreationTimestamp = metav1.NewTime(readySince.Add(-5 * time.Minute))
	failed.Status.Phase = corev1.PodFailed
	failed.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: false,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error",
			StartedAt:  metav1.NewTime(deathAt.Add(-10 * time.Second)),
			FinishedAt: metav1.NewTime(deathAt),
		}},
	}}
	failed.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(deathAt)},
		{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(deathAt)},
	}
	for _, p := range []*corev1.Pod{down, failed} {
		if err := c.Create(ctx, p); err != nil {
			t.Fatalf("create staged pod %s: %v", p.Name, err)
		}
	}
}

// seedPassClockRows writes both Instances Ready on the revision, before the
// staged faults, and the revision's retry record two attempts in with its
// next attempt running, so the staged crash counts the third and holds.
func seedPassClockRows(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, rev string, readySince metav1.Time) {
	t.Helper()
	seedPassClockRevisions(t, c, ir, rev, rev, readySince)
}

func seedPassClockRevisions(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, rev, secondRevision string, readySince metav1.Time) {
	t.Helper()
	fresh := storedIR(t, c, ir)
	since := readySince
	fresh.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rev, PodCount: 1, ReadySince: &since},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: secondRevision, PodCount: 1, ReadySince: &since},
	}
	first := metav1.NewTime(readySince.Add(-2 * time.Hour))
	last := metav1.NewTime(readySince.Add(-90 * time.Minute))
	due := metav1.NewTime(readySince.Add(-time.Hour))
	fresh.Status.RetryBlocks = []v1beta1.RetryBlock{{
		TargetRevision: rev, State: v1beta1.RetryBlockRetryInProgress, AttemptsStarted: 2,
		FirstFailureAt: &first, LastFailureAt: &last, NextRetryAt: &due, Reason: "Error",
	}}
	if err := c.Status().Update(context.Background(), fresh); err != nil {
		t.Fatalf("seed the rows: %v", err)
	}
}

// truncatePassClockTimes drops the sub-second part of the two times the
// stop compares, as the API server's round trip does.
func truncatePassClockTimes(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) {
	t.Helper()
	at := func(tm metav1.Time) metav1.Time { return metav1.NewTime(tm.Truncate(time.Second)) }
	for i := range ir.Status.InstanceStatuses {
		if op := ir.Status.InstanceStatuses[i].Operation; op != nil {
			op.StartedAt = at(op.StartedAt)
		}
	}
	for i := range ir.Status.RetryBlocks {
		if ts := ir.Status.RetryBlocks[i].FirstFailureAt; ts != nil {
			truncated := at(*ts)
			ir.Status.RetryBlocks[i].FirstFailureAt = &truncated
		}
		if ts := ir.Status.RetryBlocks[i].LastFailureAt; ts != nil {
			truncated := at(*ts)
			ir.Status.RetryBlocks[i].LastFailureAt = &truncated
		}
	}
	if err := c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("truncate the times: %v", err)
	}
}

// storedIR reads the replica back off the fake client.
func storedIR(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) *v1beta1.InferenceReplica {
	t.Helper()
	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	return fresh
}

// rowsByIndex indexes the stored Instance rows by their index.
func rowsByIndex(t *testing.T, ir *v1beta1.InferenceReplica) map[int32]v1beta1.OMENativeInstanceStatus {
	t.Helper()
	rows := map[int32]v1beta1.OMENativeInstanceStatus{}
	for _, s := range ir.Status.InstanceStatuses {
		rows[s.Index] = s
	}
	if len(rows) != 2 {
		t.Fatalf("instance statuses: %+v, want one row per Instance", ir.Status.InstanceStatuses)
	}
	return rows
}

// retryBlockFor returns the stored retry record of the revision.
func retryBlockFor(t *testing.T, ir *v1beta1.InferenceReplica, rev string) v1beta1.RetryBlock {
	t.Helper()
	for _, b := range ir.Status.RetryBlocks {
		if b.TargetRevision == rev {
			return b
		}
	}
	t.Fatalf("no retry record for %s in %+v", rev, ir.Status.RetryBlocks)
	return v1beta1.RetryBlock{}
}

// allPods lists every pod of the test namespace.
func allPods(t *testing.T, c client.Client) []corev1.Pod {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	return pods.Items
}

// podsOfInstance lists the pods the Instance index label names.
func podsOfInstance(t *testing.T, c client.Client, idx int32) []corev1.Pod {
	t.Helper()
	var out []corev1.Pod
	for _, p := range allPods(t, c) {
		if p.Labels[query.LabelInstanceIdx] == intToLabel(int64(idx)) {
			out = append(out, p)
		}
	}
	return out
}

// A paused rollout finishes the batch that its group already started.

// pausedTwelveEight pauses a group of 12 prefill and 8 decode Instances that updates decoders first.
// The caller sets how many new decoders serve and the prefill replica's last hold.
func pausedTwelveEight(t *testing.T, newDecoders int32, hold *v1beta1.RolloutHold) (*Reconciler, client.Client, client.ObjectKey) {
	t.Helper()
	tenPercent := &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type:          v1beta1.UpdateStrategyRecreatePod,
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: ptr.To(intstr.FromString("10%"))},
	}}
	engine := baselineIR("llama-engine", "default", 12)
	engine.Spec.Lifecycle = tenPercent
	target := targetRevisionNameFor(t, engine)
	engine.Status.CurrentRevision = "llama-engine-prior"
	engine.Status.ObservedGeneration = 1
	engine.Status.Replicas, engine.Status.ReadyReplicas, engine.Status.ServingReplicas = 12, 12, 12
	if hold != nil {
		engine.Status.UpdateRevision = target
		hold.Target = target
		engine.Status.RolloutHold = hold
	}
	objs := []client.Object{}
	for idx := int32(0); idx < 12; idx++ {
		engine.Status.InstanceStatuses = append(engine.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: idx, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "llama-engine-prior",
			PodCount: 1, ServingPodCount: 1,
		})
		pod := podForIR(engine, idx, "default", 0, true, true)
		objs = append(objs, pod, sliceForIRPod(engine, pod, true))
	}

	decoder := baselineIR("llama-decoder", "default", 8)
	decoder.Spec.Component = v1beta1.DecoderComponent
	decoder.Spec.Lifecycle = tenPercent
	decoder.Status.CurrentRevision = "llama-decoder-prior"
	decoder.Status.UpdateRevision = "llama-decoder-target"
	decoder.Status.ObservedGeneration = 1
	decoder.Status.Replicas, decoder.Status.ReadyReplicas, decoder.Status.ServingReplicas = 8, 8, 8
	decoder.Status.UpdatedReplicas, decoder.Status.UpdatedReadyReplicas = newDecoders, newDecoders
	for idx := int32(0); idx < 8; idx++ {
		running := "llama-decoder-prior"
		if idx < newDecoders {
			running = decoder.Status.UpdateRevision
		}
		decoder.Status.InstanceStatuses = append(decoder.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: idx, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: running, PodCount: 1, ServingPodCount: 1,
		})
	}

	parent := withRecordedRun(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: "llama", Namespace: "default", Generation: 1,
			Annotations: map[string]string{constants.PausedRolloutAnnotation: "true"},
		},
		Spec: v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			RollingUpdate: &v1beta1.GroupRollingUpdate{MaxUnavailable: ptr.To(intstr.FromString("10%"))},
			MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(20))},
		}}}},
	})
	// The run records both sides moving to a new revision, as the service controller records a push.
	parent.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: query.RevisionHashFromControllerRevisionName(target), StableRevision: "prior"},
		{Component: v1beta1.DecoderComponent, Revision: query.RevisionHashFromControllerRevisionName(decoder.Status.UpdateRevision), StableRevision: "prior"},
	}
	objs = append(objs, engine, decoder, parent)
	r, c := newReconciler(t, objs...)
	withLifecycleConfig(r, `{"prefillDecodeRoll":{"keepRatio":true,"firstSide":"decoder"}}`)
	return r, c, client.ObjectKeyFromObject(engine)
}

// startedPrefillIndexes lists the prefill Instances with an update attempt
// open.
func startedPrefillIndexes(ir *v1beta1.InferenceReplica) []int32 {
	var out []int32
	for idx := int32(0); idx < 12; idx++ {
		if row := statusByIndex(ir.Status.InstanceStatuses, idx); row != nil && row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationUpdate {
			out = append(out, idx)
		}
	}
	return out
}

// After the first new decoder serves, two prefill starts finish the batch.
// The next pass must keep batch 2 waiting.
func TestReconcile_PausedRollFinishesTheBatchItsGroupHadBegun(t *testing.T) {
	r, c, key := pausedTwelveEight(t, 1, nil)
	got := reconcileIR(t, r, c, key, "the prefill side's pass under the pause")
	if started := startedPrefillIndexes(got); len(started) != 2 || started[0] != 0 || started[1] != 1 {
		t.Fatalf("the pause landed after the first new decoder served, so the prefill's half of batch 1 (two Instances) opens under it and nothing more; got starts on %v", started)
	}
	got = reconcileIR(t, r, c, key, "the next pass under the pause")
	if started := startedPrefillIndexes(got); len(started) != 2 {
		t.Fatalf("with batch 1's prefill half open nothing of batch 2 starts under the pause; got starts on %v", started)
	}
}

// When the pause arrives before any start, the earlier budget hold is stale.
func TestReconcile_PausedRollClearsTheHoldWrittenBeforeThePause(t *testing.T) {
	hold := &v1beta1.RolloutHold{
		Gate:   v1beta1.RolloutHoldGateBudget,
		Reason: "unavailable budget 2 exhausted (current 2, in-flight 0, would become 3)",
		Since:  metav1.Now(),
	}
	r, c, key := pausedTwelveEight(t, 0, hold)
	got := reconcileIR(t, r, c, key, "the prefill side's pass under the pause")
	if started := startedPrefillIndexes(got); len(started) != 0 {
		t.Fatalf("with nothing started before the pause no batch is open, so nothing starts under it; got starts on %v", started)
	}
	if got.Status.RolloutHold != nil {
		t.Fatalf("the hold written before the pause must clear on the first paused pass, the pause being the roll's hold; got %+v", got.Status.RolloutHold)
	}
}

// Promotion and status publication reuse the pod list at the end of a pass.

var updatePodBucketsGoldens = flag.Bool("update-pod-buckets", false, "re-record testdata/pod_buckets_allocations.json from this run")

// podBucketsFixture is a replica at rest whose pass took its pods once, as
// the engine takes them, with the two readers of that list at the end of
// the pass: the current-revision promotion and the status write.
type podBucketsFixture struct {
	*publicationFixture
	// pods is the list the pass took, the slice every reader of the pass
	// is handed.
	pods []*corev1.Pod
}

// newPodBucketsFixture builds the replica, takes the pass's list and keeps
// the slice the list hands out.
func newPodBucketsFixture(tb testing.TB, shape publicationShape) *podBucketsFixture {
	tb.Helper()
	f := &podBucketsFixture{publicationFixture: newPublicationFixture(tb, shape)}
	f.takeThePassList(tb)
	pods, err := f.pass.cachedPods.Pods(context.Background(), componentPodLister(f.pass.reconciler.Client, f.pass.ir))
	if err != nil {
		tb.Fatalf("the pass's list: %v", err)
	}
	f.pods = pods
	return f
}

// promotion is the current-revision promotion over the pass's list, read
// through the list's buckets by Instance; at rest it finds the current
// revision already the spec target.
func (f *podBucketsFixture) promotion(tb testing.TB) {
	tb.Helper()
	buckets := f.pass.cachedPods.ByInstance(f.pods, query.BucketPodsByInstanceIdx)
	if ended, _, err := f.pass.promoteCurrentRevision(context.Background(), nil, buckets); ended || err != nil {
		tb.Fatalf("promotion: ended=%t err=%v", ended, err)
	}
}

// statusWrite is the status write over the pass's list; at rest it
// publishes what the replica already shows and writes nothing.
func (f *podBucketsFixture) statusWrite(tb testing.TB) {
	tb.Helper()
	p := f.pass
	if _, err := p.reconciler.aggregateAndWriteStatus(context.Background(), p.ir, f.pods, p.cachedPods, p.plan, p.specTarget, p.nodes, p.holdObserved, p.hold, p.instancesAtStart); err != nil {
		tb.Fatalf("status write: %v", err)
	}
}

// checkAtRest holds what the end of a pass at rest does over the pass's
// list: the promotion and the status write each list nothing and write
// nothing, and so does the publication that runs both.
func (f *podBucketsFixture) checkAtRest(t *testing.T, shape publicationShape) {
	t.Helper()
	listsBefore, writesBefore := f.podLists.Count(), f.writes.Count()
	f.promotion(t)
	f.statusWrite(t)
	lists, writes := f.publishCounting(t)
	if f.podLists.Count() != listsBefore || f.writes.Count() != writesBefore || lists != 0 || writes != 0 {
		t.Errorf("%s: the end of the pass listed %d times and wrote %d times; at rest it lists and writes nothing",
			shape.name, f.podLists.Count()-listsBefore, f.writes.Count()-writesBefore)
	}
}

// BenchmarkPodBucketsAtTheEndOfThePass is the cost of the promotion, the
// status write and the publication that runs both over the pass's list,
// per shape.
func BenchmarkPodBucketsAtTheEndOfThePass(b *testing.B) {
	for _, shape := range publicationShapes() {
		f := newPodBucketsFixture(b, shape)
		sites := []struct {
			name string
			run  func()
		}{
			{name: "promotion", run: func() { f.promotion(b) }},
			{name: "status-write", run: func() { f.statusWrite(b) }},
			{name: "pass-tail", run: func() { f.publish(b) }},
		}
		for _, site := range sites {
			b.Run(shape.name+"/"+site.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					site.run()
				}
			})
		}
	}
}

// TestPodBucketsAtTheEndOfThePassStayWithinBudget holds the allocations
// and the bytes of the two readers of the pass's pods at the end of a pass
// at rest, each measured alone, and of the publication that runs both, to
// the recorded golden: the current-revision promotion and the status
// write, each over the list the pass took, at 1,000 and 4,000 Instances.
// Beside the golden: each lists nothing and writes nothing.
func TestPodBucketsAtTheEndOfThePassStayWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "pod_buckets_allocations.json"), *updatePodBucketsGoldens)
	defer golden.Close()
	for _, shape := range publicationShapes() {
		f := newPodBucketsFixture(t, shape)
		f.checkAtRest(t, shape)
		golden.Check(shape.name+"/promotion/allocations", func() { f.promotion(t) })
		golden.CheckBytes(shape.name+"/promotion/bytes", func() { f.promotion(t) })
		golden.Check(shape.name+"/status-write/allocations", func() { f.statusWrite(t) })
		golden.CheckBytes(shape.name+"/status-write/bytes", func() { f.statusWrite(t) })
		golden.Check(shape.name+"/pass-tail/allocations", func() { f.publish(t) })
		golden.CheckBytes(shape.name+"/pass-tail/bytes", func() { f.publish(t) })
	}
}

// Status publication accounts for pod writes made during the pass.

var updatePublicationGoldens = flag.Bool("update-publication", false, "re-record testdata/publication_allocations.json from this run")

// publicationShapes are the budget's shapes: the largest reference
// replica at 4,000 Instances and a quarter of it.
func publicationShapes() []publicationShape {
	return []publicationShape{
		{name: "readySince/1000", instances: 1000},
		{name: "readySince/4000", instances: 4000},
	}
}

// newPublicationFixture stores the replica in the column form production
// writes, its pods bound over the nodes with every pod serving and a Ready
// endpoint, and the pass's copy decoded from the cache as Reconcile reads
// it. The publication is run until one writes nothing, so the measured one
// is the steady one.
func newPublicationFixture(tb testing.TB, shape publicationShape) *publicationFixture {
	tb.Helper()
	ir := publicationReplica(shape)
	f := buildPublicationFixture(tb, shape.name, ir, publicationPods(ir, shape.instances))
	f.settle(tb)
	return f
}

// BenchmarkPublication is the cost of the publication at the end of one
// pass over a replica at rest at fleet size, with the pod lists it makes
// beside the time.
func BenchmarkPublication(b *testing.B) {
	for _, shape := range publicationShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newPublicationFixture(b, shape)
			b.ReportAllocs()
			start := f.podLists.Count()
			b.ResetTimer()
			for b.Loop() {
				f.publish(b)
			}
			b.StopTimer()
			b.ReportMetric(float64(f.podLists.Count()-start)/float64(b.N), "pod-lists/op")
		})
	}
}

// TestPublicationStaysWithinBudget holds the allocations and the bytes of
// the publication at the end of one pass over a replica at rest, at 1,000
// and 4,000 Instances, to the recorded golden, and its pod lists: one when
// the pass listed no pods before it, since the promotion and the status
// write decide from the same list, and none when the pass took the pods
// and wrote none since, since the publication reads the pass's list. A
// publication over a replica at rest writes nothing.
func TestPublicationStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "publication_allocations.json"), *updatePublicationGoldens)
	defer golden.Close()
	for _, shape := range publicationShapes() {
		f := newPublicationFixture(t, shape)
		golden.Check(shape.name+"/allocations", func() { f.publish(t) })
		golden.CheckBytes(shape.name+"/bytes", func() { f.publish(t) })
		lists, writes := f.publishCounting(t)
		golden.CheckCount(shape.name+"/pod-lists", int64(lists))
		if lists != 1 {
			t.Errorf("%s: the publication listed the pods %d times, want 1: the promotion and the status write read one list", shape.name, lists)
		}
		if writes != 0 {
			t.Errorf("%s: the publication wrote %d times; a replica at rest is not written", shape.name, writes)
		}

		f.takeThePassList(t)
		golden.Check(shape.name+"/pods-listed/allocations", func() { f.publish(t) })
		golden.CheckBytes(shape.name+"/pods-listed/bytes", func() { f.publish(t) })
		lists, writes = f.publishCounting(t)
		golden.CheckCount(shape.name+"/pods-listed/pod-lists", int64(lists))
		if lists != 0 {
			t.Errorf("%s: the publication listed the pods %d times after the pass took them and wrote none; want 0", shape.name, lists)
		}
		if writes != 0 {
			t.Errorf("%s: the publication from the pass's list wrote %d times; a replica at rest is not written", shape.name, writes)
		}
	}
}

// TestPublicationFromThePassListWritesTheSameStatus: the first
// publication over a replica whose counters the fixture left to the
// controller writes the same status whether it lists the pods itself or
// reads the list the pass took: the same bytes, from the same pods.
func TestPublicationFromThePassListWritesTheSameStatus(t *testing.T) {
	shape := publicationShape{name: "readySince/8", instances: 8}
	ir := publicationReplica(shape)
	pods := publicationPods(ir, shape.instances)
	fresh := buildPublicationFixture(t, "fresh list", ir.DeepCopy(), copyPods(pods))
	taken := buildPublicationFixture(t, "the pass's list", ir.DeepCopy(), copyPods(pods))
	taken.takeThePassList(t)

	freshLists, freshWrites := fresh.publishCounting(t)
	takenLists, takenWrites := taken.publishCounting(t)
	if freshWrites != 1 || takenWrites != 1 {
		t.Fatalf("the first publication writes once: %d writes from a fresh list, %d from the pass's", freshWrites, takenWrites)
	}
	if freshLists != 1 || takenLists != 0 {
		t.Fatalf("pod lists: %d from a fresh list (want 1), %d from the pass's (want 0)", freshLists, takenLists)
	}
	if freshStatus, takenStatus := fresh.storedStatus(t), taken.storedStatus(t); !equality.Semantic.DeepEqual(freshStatus, takenStatus) {
		t.Fatalf("the two publications stored different statuses:\nfresh list: %+v\nthe pass's list: %+v", freshStatus, takenStatus)
	}
}

// TestPublicationConditionsTakeThePassClock: the conditions the first
// publication writes transition at the pass's clock, never at the wall
// clock, so two publications of one reading agree to the second whenever
// they run.
func TestPublicationConditionsTakeThePassClock(t *testing.T) {
	shape := publicationShape{name: "readySince/8", instances: 8}
	ir := publicationReplica(shape)
	f := buildPublicationFixture(t, "the first publication", ir, publicationPods(ir, shape.instances))
	f.publish(t)
	conditions := f.storedStatus(t).Conditions
	if apimeta.FindStatusCondition(conditions, InferenceReplicaConditionReady) == nil {
		t.Fatalf("the first publication wrote no Ready condition: %+v", conditions)
	}
	for _, cond := range conditions {
		if !cond.LastTransitionTime.Time.Equal(publicationClock) {
			t.Errorf("condition %s transitioned at %s, want the pass's clock %s", cond.Type, cond.LastTransitionTime.Time, publicationClock)
		}
	}
}

// TestPublicationListsAgainAfterAPodWrite: a pod written through the
// pass's client after the pass took the pods makes the publication list
// again, so it publishes the write: a pod deleted after the list leaves the
// counters one short. The list it takes is its own: the next publication
// lists again.
func TestPublicationListsAgainAfterAPodWrite(t *testing.T) {
	ctx := context.Background()
	f := newPublicationFixture(t, publicationShape{name: "readySince/8", instances: 8})
	f.takeThePassList(t)
	gone := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: f.pass.ir.Namespace, Name: query.PodName(f.pass.ir.NamePrefix(), workloadtypes.ComponentEngine, 0, string(v1beta1.RunnerNameDefault), 0)}}
	if err := f.pass.cachedPods.Client().Delete(ctx, gone); err != nil {
		t.Fatalf("delete the pod: %v", err)
	}
	lists, writes := f.publishCounting(t)
	if lists != 1 || writes != 1 {
		t.Fatalf("after a pod write: %d pod lists and %d writes, want 1 and 1", lists, writes)
	}
	if status := f.storedStatus(t); status.ServingReplicas != 7 || status.ReadyReplicas != 7 {
		t.Fatalf("the publication did not see the deleted pod: serving %d, ready %d, want 7 and 7", status.ServingReplicas, status.ReadyReplicas)
	}
	if lists, writes := f.publishCounting(t); lists != 1 || writes != 0 {
		t.Fatalf("the next publication: %d pod lists and %d writes, want 1 and 0: every reader after a pod write lists again", lists, writes)
	}
}

// copyPods deep-copies the pods, so two fixtures hold the same pods and
// neither sees the other's writes.
func copyPods(pods []*corev1.Pod) []*corev1.Pod {
	copies := make([]*corev1.Pod, 0, len(pods))
	for _, pod := range pods {
		copies = append(copies, pod.DeepCopy())
	}
	return copies
}

// laggingPodLists is an informer one read behind the store: a List of pods
// serves the pods as the List before it saw them, so a pod write lands in
// the cache between two reads and is never shown by the first read after
// it. The first List, and a List of any other kind, reads the store.
type laggingPodLists struct {
	previous *corev1.PodList
}

func (l *laggingPodLists) hooks() interceptor.Funcs {
	return interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			pods, ok := list.(*corev1.PodList)
			if !ok {
				return c.List(ctx, list, opts...)
			}
			live := &corev1.PodList{}
			if err := c.List(ctx, live, opts...); err != nil {
				return err
			}
			served := live
			if l.previous != nil {
				served = l.previous
			}
			l.previous = live
			served.DeepCopyInto(pods)
			return nil
		},
	}
}

// TestPublicationReadsThePodsAsTheyStandAfterThePassDeletedOne is the pass
// that cleans a failed replacement away from a serving Instance whose row
// is Ready: the update pass deletes the failed replacement, the create pass lists
// right after, before the cache shows the delete, and the publication at
// the end of the pass must read the pods as they stand by then, not that
// list. A Ready row read against a live pod of its set that serves nothing
// publishes Restarting, which the operator sees as a restart that never
// happened. The cache is one read behind the store, as an informer is for
// the first read after a write.
func TestPublicationReadsThePodsAsTheyStandAfterThePassDeletedOne(t *testing.T) {
	ctx := context.Background()
	const instances = 8
	ir := publicationReplica(publicationShape{name: "serving/8", instances: instances})
	f := buildPublicationFixture(t, "serving/8", ir, publicationPods(ir, instances))
	f.settle(t)
	for _, row := range f.decodedRows(t) {
		if row.Phase != v1beta1.OMENativeInstanceReady {
			t.Fatalf("precondition: every serving Instance is published Ready, got %+v", row)
		}
	}
	store, ok := f.pass.reconciler.Client.(client.WithWatch)
	if !ok {
		t.Fatalf("the fixture's client is not a WithWatch")
	}
	lag := &laggingPodLists{}
	f.pass.reconciler.Client = fakeclient.Wrap(t, store, fakeclient.WithInterceptors(lag.hooks()))

	// The failed replacement beside the serving pod: live, on another
	// revision, serving nothing.
	replacement := podForIR(ir, 0, string(v1beta1.RunnerNameDefault), 1, false, false)
	replacement.Labels[query.LabelRevisionHash] = query.RevisionFromName(irstatustest.OtherRevision).Hash()
	replacement.Spec.NodeName = "node-0"
	replacement.Status.Phase = corev1.PodPending
	if err := store.Create(ctx, replacement); err != nil {
		t.Fatalf("create the failed replacement: %v", err)
	}

	f.takeThePassList(t)
	if err := f.pass.cachedPods.Client().Delete(ctx, replacement); err != nil {
		t.Fatalf("the update pass deletes the failed replacement: %v", err)
	}
	// The create pass lists right after the delete; the cache does not show
	// the delete yet.
	if _, err := f.pass.cachedPods.Pods(ctx, componentPodLister(f.pass.reconciler.Client, f.pass.ir)); err != nil {
		t.Fatalf("the create pass's list: %v", err)
	}

	f.publish(t)
	rows := f.decodedRows(t)
	if len(rows) != instances {
		t.Fatalf("the publication wrote %d rows, want %d", len(rows), instances)
	}
	if rows[0].Phase != v1beta1.OMENativeInstanceReady {
		t.Fatalf("the publication after the pass deleted the failed replacement published Instance 0 %s with %d pod(s), %d serving; want Ready: the pass's own delete is read as a pod that serves nothing", rows[0].Phase, rows[0].PodCount, rows[0].ServingPodCount)
	}
}

// Pods created during rollback keep the replica's current queue.

// A rollback renders the stored revision's labels and annotations, and keeps
// every key a revision does not record from the current template: the Kueue
// queue labels, the local-queue annotation, the placement provenance label
// and the annotations the replica inherits from its InferenceService. A key a
// newer revision added is dropped, because the stored revision lacks it.
func TestApplyRollbackPayload_KeysNoRevisionRecordsFollowTheCurrentTemplate(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Annotations[constants.RevisionExcludedAnnotationKeysAnnotationKey] = "example.com/inherited"
	desired := workloadtypes.WorkloadDesiredSpec{
		PodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:2.0"}}},
		PodTemplateObjectMeta: &metav1.ObjectMeta{
			Labels: map[string]string{
				"app.example.com/name":                       "llama-v2",
				"example.com/added-by-v2":                    "yes",
				constants.KueueQueueLabelKey:                 "team-b",
				constants.KueueWorkloadPriorityClassLabelKey: "high",
				constants.PlacementOrigin:                    "source-uid",
			},
			Annotations: map[string]string{
				"example.com/note":      "v2",
				"example.com/inherited": "from-service",
				constants.LocalQueue:    "team-b",
			},
		},
	}
	payload := &revision.DataPayload{
		PodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}}},
		PodMeta: &metav1.ObjectMeta{
			Labels:      map[string]string{"app.example.com/name": "llama-v1"},
			Annotations: map[string]string{"example.com/note": "v1"},
		},
	}

	r := &Reconciler{APIReader: podListFailingReader{}}
	if err := r.applyRollbackPayload(context.Background(), ir, &desired, payload, nil); err != nil {
		t.Fatalf("applyRollbackPayload: %v", err)
	}

	want := &metav1.ObjectMeta{
		Labels: map[string]string{
			"app.example.com/name":                       "llama-v1",
			constants.KueueQueueLabelKey:                 "team-b",
			constants.KueueWorkloadPriorityClassLabelKey: "high",
			constants.PlacementOrigin:                    "source-uid",
		},
		Annotations: map[string]string{
			"example.com/note":      "v1",
			"example.com/inherited": "from-service",
			constants.LocalQueue:    "team-b",
		},
	}
	if diff := cmp.Diff(want, desired.PodTemplateObjectMeta); diff != "" {
		t.Fatalf("rollback template metadata (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(map[string]string{"app.example.com/name": "llama-v1"}, payload.PodMeta.Labels); diff != "" {
		t.Fatalf("the stored revision's payload must not be written to (-want +got):\n%s", diff)
	}
}

// A replica rolled back with spec.pacing.rollbackToRevision renders every new
// pod from the stored revision. Kueue admits a pod only if it carries the
// queue label when it is created, so each of those pods must carry the queue
// the replica names now, not the one the revision was recorded under.
func TestReconcile_APodCreatedDuringARollbackCarriesTheReplicaQueue(t *testing.T) {
	cases := []struct {
		name            string
		gang            bool
		queueAtRollback string
	}{
		{name: "single pod, queue unchanged", queueAtRollback: "team-a"},
		{name: "single pod, queue moved after the revision was recorded", queueAtRollback: "team-b"},
		{name: "gang, queue unchanged", gang: true, queueAtRollback: "team-a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRollbackQueueHarness(t, tc.gang)
			first := h.passUntil("bring-up", h.podsPerInstance)
			for i := range first {
				if got := first[i].Labels[constants.KueueQueueLabelKey]; got != "team-a" {
					t.Fatalf("bring-up pod %s carries queue %q, want team-a", first[i].Name, got)
				}
			}

			stable := h.rollBackAndScaleUp(tc.queueAtRollback)
			created := newPods(first, h.passUntil("scale-up", 2*h.podsPerInstance))
			if len(created) != h.podsPerInstance {
				t.Fatalf("scale-up created %d pods, want %d", len(created), h.podsPerInstance)
			}
			for i := range created {
				expectRolledBackPod(t, &created[i], stable, tc.queueAtRollback)
			}
		})
	}
}

// rollbackQueueHarness drives one replica whose template carries the queue
// labels through the reconciler, on a fake client.
type rollbackQueueHarness struct {
	t               *testing.T
	r               *Reconciler
	c               client.Client
	key             client.ObjectKey
	podsPerInstance int
}

// newRollbackQueueHarness is a one-Instance replica on queue team-a: a single
// pod, or a gang of one leader and one worker.
func newRollbackQueueHarness(t *testing.T, gang bool) *rollbackQueueHarness {
	t.Helper()
	ir := baselineIR("llama-engine", "prod", 1)
	if gang {
		ir.Spec.Runners = []v1beta1.Runner{
			{Name: v1beta1.RunnerNameLeader, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}},
			}}},
			{Name: v1beta1.RunnerNameWorker, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}},
			}}},
		}
	}
	setQueue(ir, "team-a")
	r, c := newReconciler(t, ir)
	r.Recorder = record.NewFakeRecorder(256)
	return &rollbackQueueHarness{t: t, r: r, c: c, key: client.ObjectKeyFromObject(ir), podsPerInstance: len(ir.Spec.Runners)}
}

// passUntil reconciles until the namespace holds pods pods, and fails when a
// few passes do not get there.
func (h *rollbackQueueHarness) passUntil(label string, pods int) []corev1.Pod {
	h.t.Helper()
	request := ctrl.Request{NamespacedName: h.key}
	for i := 0; i < 8 && len(podsIn(h.t, h.c, h.key.Namespace)) < pods; i++ {
		h.r.Expectations = workloadtypes.NewExpectations()
		if _, err := h.r.Reconcile(context.Background(), request); err != nil {
			h.t.Fatalf("%s pass %d: %v", label, i, err)
		}
	}
	got := podsIn(h.t, h.c, h.key.Namespace)
	if len(got) != pods {
		h.t.Fatalf("%s: want %d pods, got %d", label, pods, len(got))
	}
	return got
}

// rollBackAndScaleUp moves the spec to a second image while the canary
// holds the replica on the revision it runs, puts the template on queue, and
// adds one Instance. It returns the revision the replica is held on.
func (h *rollbackQueueHarness) rollBackAndScaleUp(queue string) string {
	h.t.Helper()
	live := &v1beta1.InferenceReplica{}
	if err := h.c.Get(context.Background(), h.key, live); err != nil {
		h.t.Fatalf("get IR: %v", err)
	}
	stable := live.Status.UpdateRevision
	for i := range live.Spec.Runners {
		live.Spec.Runners[i].Template.Spec.Containers[0].Image = "sgl:2.0"
	}
	setQueue(live, queue)
	live.Spec.Pacing = &v1beta1.InferenceReplicaPacing{RollbackToRevision: ptr.To(stable)}
	live.Spec.Replicas = ptr.To(int32(2))
	live.Generation++
	if err := h.c.Update(context.Background(), live); err != nil {
		h.t.Fatalf("set the rollback target: %v", err)
	}
	return stable
}

// expectRolledBackPod checks that pod was rendered from the stable revision
// and carries the replica's queue, priority and own label.
func expectRolledBackPod(t *testing.T, pod *corev1.Pod, stable, queue string) {
	t.Helper()
	if got, want := pod.Labels[query.LabelRevisionHash], query.RevisionFromName(stable).Hash(); got != want {
		t.Fatalf("pod %s is on revision %q, want the rollback revision %q", pod.Name, got, want)
	}
	if got := pod.Spec.Containers[0].Image; got != "sgl:1.0" {
		t.Fatalf("pod %s runs %s, want the rollback revision's sgl:1.0", pod.Name, got)
	}
	wantLabels := map[string]string{
		constants.KueueQueueLabelKey:                 queue,
		constants.KueueWorkloadPriorityClassLabelKey: "high",
		"app.example.com/name":                       "llama",
	}
	for k, v := range wantLabels {
		if got := pod.Labels[k]; got != v {
			t.Errorf("pod %s label %s = %q, want %q", pod.Name, k, got, v)
		}
	}
	if got := pod.Annotations[constants.LocalQueue]; got != queue {
		t.Errorf("pod %s annotation %s = %q, want %q", pod.Name, constants.LocalQueue, got, queue)
	}
}

// newPods is the pods of after whose names before does not hold.
func newPods(before, after []corev1.Pod) []corev1.Pod {
	existing := make(map[string]bool, len(before))
	for i := range before {
		existing[before[i].Name] = true
	}
	var out []corev1.Pod
	for i := range after {
		if !existing[after[i].Name] {
			out = append(out, after[i])
		}
	}
	return out
}

// setQueue writes the queue labels and the local-queue annotation on the
// template whose metadata every pod of the replica renders, the way the
// projector does, beside one label of the replica's own.
func setQueue(ir *v1beta1.InferenceReplica, queue string) {
	tmpl := &ir.Spec.Runners[0].Template
	tmpl.Labels = map[string]string{
		constants.KueueQueueLabelKey:                 queue,
		constants.KueueWorkloadPriorityClassLabelKey: "high",
		"app.example.com/name":                       "llama",
	}
	tmpl.Annotations = map[string]string{constants.LocalQueue: queue}
}

func podsIn(t *testing.T, c client.Client, namespace string) []corev1.Pod {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	return pods.Items
}

// A pass during a rollout stays within its request and allocation limits.

var updateRollingPass = flag.Bool("update-rolling-pass", false, "record the cost of one pass during a pod replacement")

type rollingSize struct {
	instances, replacing int
}

func (s rollingSize) name() string {
	return fmt.Sprintf("%dx1/%d", s.instances, s.replacing)
}

func (s rollingSize) updated() int { return 3 * s.instances / 5 }

func (s rollingSize) pending(index int) bool {
	return s.updated() <= index && index < s.updated()+s.replacing
}

func rollingSizes() []rollingSize {
	var sizes []rollingSize
	for _, instances := range []int{1000, 2000, 4000} {
		for _, replacing := range []int{50, 100, 200, 400} {
			sizes = append(sizes, rollingSize{instances, replacing})
		}
	}
	return sizes
}

// The API server sends only the objects matching each selector. The fake client
// serializes the entire namespace before filtering, which charges that work to the pass.
type rollingAPIReader struct {
	client.Reader
	store *fakeclient.Cache
}

func (r rollingAPIReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	options := (&client.ListOptions{}).ApplyOptions(opts)
	if options.LabelSelector == nil || options.FieldSelector != nil || options.Limit != 0 || options.Continue != "" || options.Raw != nil {
		return r.Reader.List(ctx, list, opts...)
	}
	var field string
	switch list.(type) {
	case *corev1.PodList:
		field = query.LabelInstanceIdx
	case *discoveryv1.EndpointSliceList:
		field = discoveryv1.LabelServiceName
	default:
		return r.Reader.List(ctx, list, opts...)
	}
	index, ok := options.LabelSelector.RequiresExactMatch(field)
	if !ok {
		return r.Reader.List(ctx, list, opts...)
	}
	selected := list.DeepCopyObject().(client.ObjectList)
	if err := r.store.List(ctx, selected, options, client.MatchingFields{field: index}, client.UnsafeDisableDeepCopy); err != nil {
		return err
	}
	data, err := json.Marshal(selected)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, list)
}

func rollingRevision(tb testing.TB, r *Reconciler, ir *v1beta1.InferenceReplica) *appsv1.ControllerRevision {
	tb.Helper()
	input := workloadtypes.ReconcileInput{DesiredSpec: desiredFromIR(ir, ir.Spec.Runners)}
	rev, err := r.ensureRevisionWithCollisionRetry(tb.Context(), ir, input)
	if err != nil {
		tb.Fatal(err)
	}
	return rev
}

func rollingObjects(tb testing.TB, size rollingSize) (*v1beta1.InferenceReplica, []client.Object) {
	tb.Helper()
	shape := fleetfixture.Shape{Instances: size.instances, Pods: 1}
	ir := fleetfixture.Replica(shape)
	ir.Finalizers = []string{TeardownFinalizer}
	ir.Spec.Runners[0].Template.Spec.Containers[0].Ports = []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}
	ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxUnavailable = ptr.To(intstr.FromInt(size.replacing))
	ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(0))
	base := fakeclient.New(tb)
	r := fleetReconciler(base, base, kubefake.NewSimpleClientset(fleetfixture.OperatorConfig()))
	old := rollingRevision(tb, r, ir)
	ir.Spec.Runners[0].Template.Spec.Containers[0].Image = "serving:v2"
	ir.Generation++
	target := rollingRevision(tb, r, ir)
	if old.Name == target.Name {
		tb.Fatal("changing the serving image must create a second revision")
	}
	fleetfixture.Counters(&ir.Status, shape, old.Name, ir.Generation)
	ir.Status.UpdateRevision = target.Name
	rows := fleetfixture.Rows(shape, old.Name)
	pods := fleetfixture.Pods(ir, shape, query.RevisionFromName(old.Name).Hash())
	settings, err := controllerconfig.NewLifecycleConfig(r.Clientset)
	if err != nil {
		tb.Fatal(err)
	}
	timeout, err := settings.ToInstanceReadyTimeout()
	if err != nil {
		tb.Fatal(err)
	}
	ready := setRollingPods(ir, size, rows, pods, target.Name, timeout)
	ir.Status.InstanceStatuses = rows
	ir.Status.ReadyReplicas = int32(len(ready))
	ir.Status.ServingReplicas = ir.Status.ReadyReplicas
	ir.Status.AvailableReplicas = ir.Status.ReadyReplicas
	ir.Status.UpdatedReplicas = int32(size.updated())
	ir.Status.UpdatedReadyReplicas = ir.Status.UpdatedReplicas
	objects := []client.Object{ir, fleetfixture.Parent(), old, target}
	objects = append(objects, pods...)
	objects = append(objects, fleetfixture.EndpointSlices(ir, ready)...)
	objects = append(objects, rollingRoutes(ir, ready[:size.updated()])...)
	objects = append(objects, rollingRoutes(ir, ready[size.updated():])...)
	return ir, append(objects, fleetfixture.Nodes()...)
}

// Each revision's routing Service publishes its own ready pods.
func rollingRoutes(ir *v1beta1.InferenceReplica, ready []client.Object) []client.Object {
	if len(ready) == 0 {
		return nil
	}
	name := query.RoutedServiceForPod(ir.NamePrefix(), workloadtypes.ComponentEngine, ready[0].(*corev1.Pod))
	objects := fleetfixture.EndpointSlices(ir, ready)
	for _, obj := range objects {
		slice := obj.(*discoveryv1.EndpointSlice)
		slice.Name = name + "-" + slice.Name
		slice.Labels[discoveryv1.LabelServiceName] = name
	}
	return append(objects, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ir.Namespace}})
}

func setRollingPods(ir *v1beta1.InferenceReplica, size rollingSize, rows []v1beta1.OMENativeInstanceStatus, pods []client.Object, target string, timeout time.Duration) []client.Object {
	now := metav1.Now()
	hash := query.RevisionFromName(target).Hash()
	var ready []client.Object
	for i, obj := range pods {
		pod, row := obj.(*corev1.Pod), &rows[i]
		setRollingPodSpec(pod, ir)
		if i < size.updated()+size.replacing {
			pod.Labels[query.LabelRevisionHash] = hash
			pod.Labels[query.LabelInstanceIncarnation] = "2"
			pod.UID += "-2"
			pod.Spec.Containers[0].Image = ir.Spec.Runners[0].Template.Spec.Containers[0].Image
			row.Incarnation = 2
		}
		if i < size.updated() {
			row.RunningRevision = target
		}
		if !size.pending(i) {
			ready = append(ready, obj)
			continue
		}
		pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
		pod.Spec.NodeName = ""
		row.ServingPodCount, row.AvailablePodCount = 0, 0
		row.Phase, row.TargetRevision = v1beta1.OMENativeInstanceUpdating, target
		row.Operation = &v1beta1.InstanceOperation{
			ID: fmt.Sprintf("update-%d-%d", i, now.Unix()), Type: v1beta1.InstanceOperationUpdate,
			Step: workloadtypes.UpdateStepDrain, Strategy: string(v1beta1.UpdateStrategyRecreatePod), TargetRevision: target,
			Reason:    fmt.Sprintf("revision %s -> %s", row.RunningRevision, target),
			StartedAt: now, LastProgressAt: now, Deadline: workloadtypes.DeadlineAt(now, timeout),
		}
	}
	return ready
}

func setRollingPodSpec(pod *corev1.Pod, ir *v1beta1.InferenceReplica) {
	pod.Spec.Containers[0].Ports = ir.Spec.Runners[0].Template.Spec.Containers[0].Ports
	pod.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: podreadiness.ConditionType}}
}

type rollingFixture struct {
	*fleetfixture.Pass
	replica    *v1beta1.InferenceReplica
	reconciler *Reconciler
	set        *kubefake.Clientset
}

func newRollingPass(tb testing.TB, size rollingSize) *rollingFixture {
	tb.Helper()
	ir, objects := rollingObjects(tb, size)
	base := fakeclient.New(tb, fakeclient.UIDsOnCreate(), fakeclient.WithObjects(objects...),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}))
	server := fakeclient.Cached(tb, base, nil, rollingLabelIndex(&corev1.Pod{}, query.LabelInstanceIdx),
		rollingLabelIndex(&discoveryv1.EndpointSlice{}, discoveryv1.LabelServiceName))
	ops := fakeclient.NewOperations()
	cache := fakeclient.Cached(tb, server, ops,
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		fakeclient.WithIndex(&v1beta1.InferenceReplica{}, irUIDIndexField, irUIDIndexExtractor),
		fakeclient.WithIndex(&corev1.Node{}, query.NodeUnschedulableField, query.NodeUnschedulableIndexExtractor))
	set := kubefake.NewSimpleClientset(fleetfixture.OperatorConfig())
	r := fleetReconciler(cache, fakeclient.CountingReader(rollingAPIReader{Reader: base, store: server}, ops), set)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	pass := &fleetfixture.Pass{Ops: ops, Reconcile: func(ctx context.Context) error {
		_, err := r.Reconcile(ctx, req)
		return err
	}}
	pass.Settle(tb)
	checkRollingReplica(tb, r.cachedReader(), ir, size)
	checkRollingPods(tb, cache, ir, size, rollingPodIndexes(objects))
	pass.Ops.Reset()
	set.ClearActions()
	return &rollingFixture{Pass: pass, replica: ir, reconciler: r, set: set}
}

func rollingLabelIndex(obj client.Object, field string) fakeclient.Option {
	return fakeclient.WithIndex(obj, field, func(o client.Object) []string { return []string{o.GetLabels()[field]} })
}

func rollingPodIndexes(objects []client.Object) map[types.UID]int32 {
	indexes := make(map[types.UID]int32)
	for _, obj := range objects {
		if pod, ok := obj.(*corev1.Pod); ok {
			indexes[pod.UID], _ = query.InstanceIdxFromLabels(pod)
		}
	}
	return indexes
}

func checkRollingPods(tb testing.TB, reads client.Reader, ir *v1beta1.InferenceReplica, size rollingSize, indexes map[types.UID]int32) {
	tb.Helper()
	pods := &corev1.PodList{}
	if err := reads.List(tb.Context(), pods, client.InNamespace(ir.Namespace)); err != nil {
		tb.Fatal(err)
	}
	if len(pods.Items) != size.instances {
		tb.Fatalf("found %d pods for %d single-pod Instances", len(pods.Items), size.instances)
	}
	seen := make(map[int32]bool, size.instances)
	for i := range pods.Items {
		pod := &pods.Items[i]
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || index < 0 || int(index) >= size.instances || seen[index] || !metav1.IsControlledBy(pod, ir) ||
			pod.Labels[constants.OMEComponentLabel] != string(ir.Spec.Component) {
			tb.Fatalf("unexpected pod %s for Instance %d", pod.Name, index)
		}
		seen[index] = true
		original, found := indexes[pod.UID]
		if !found || original != index || pod.UID == "" || !query.PodNameIs(pod.Name, ir.NamePrefix(), workloadtypes.ComponentEngine, index, workloadtypes.RunnerDefault, 0) {
			tb.Fatalf("pod %s has the wrong name or UID at Instance %d", pod.Name, index)
		}
		rev, setNumber, image := ir.Status.CurrentRevision, 1, fleetfixture.Image
		if int(index) < size.updated()+size.replacing {
			rev, setNumber, image = ir.Status.UpdateRevision, 2, ir.Spec.Runners[0].Template.Spec.Containers[0].Image
		}
		pending := size.pending(int(index))
		phase := corev1.PodRunning
		if pending {
			phase = corev1.PodPending
		}
		if !query.RevisionFromPod(pod).Same(query.RevisionFromName(rev)) || pod.Labels[query.LabelInstanceIncarnation] != strconv.Itoa(setNumber) ||
			pod.Spec.Containers[0].Image != image || pod.Status.Phase != phase || podreadiness.ReadyAndServing(pod) == pending {
			tb.Fatalf("pod %s should run %s in set %d, pending=%t", pod.Name, image, setNumber, pending)
		}
	}
}

func checkRollingReplica(tb testing.TB, reads client.Reader, ir *v1beta1.InferenceReplica, size rollingSize) {
	tb.Helper()
	got := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(tb.Context(), reads, client.ObjectKeyFromObject(ir), got); err != nil {
		tb.Fatal(err)
	}
	wantReady := int32(size.instances - size.replacing)
	if got.Status.CurrentRevision != ir.Status.CurrentRevision || got.Status.UpdateRevision != ir.Status.UpdateRevision {
		tb.Fatalf("the replica reports revisions %s and %s, want %s and %s",
			got.Status.CurrentRevision, got.Status.UpdateRevision, ir.Status.CurrentRevision, ir.Status.UpdateRevision)
	}
	if got.Status.Replicas != int32(size.instances) || got.Status.ReadyReplicas != wantReady ||
		got.Status.ServingReplicas != wantReady || got.Status.AvailableReplicas != wantReady ||
		got.Status.UpdatedReplicas != int32(size.updated()) || got.Status.UpdatedReadyReplicas != int32(size.updated()) ||
		len(got.Status.InstanceStatuses) != size.instances {
		tb.Fatalf("wanted %d rows, %d ready, serving and available, and %d updated and ready. Got %d rows, %d replicas, %d ready, %d serving, %d available, %d updated and %d updated ready",
			size.instances, wantReady, size.updated(), len(got.Status.InstanceStatuses), got.Status.Replicas,
			got.Status.ReadyReplicas, got.Status.ServingReplicas, got.Status.AvailableReplicas, got.Status.UpdatedReplicas, got.Status.UpdatedReadyReplicas)
	}
	for i, row := range got.Status.InstanceStatuses {
		if row.Index != int32(i) {
			tb.Fatalf("row %d has index %d", i, row.Index)
		}
		if size.pending(i) {
			if row.Phase != v1beta1.OMENativeInstanceUpdating || row.TargetRevision != ir.Status.UpdateRevision ||
				row.Incarnation != 2 || row.RunningRevision != ir.Status.CurrentRevision || row.ServingPodCount != 0 ||
				row.Operation == nil || row.Operation.TargetRevision != row.TargetRevision ||
				row.Operation.Type != v1beta1.InstanceOperationUpdate || row.Operation.Step != workloadtypes.UpdateStepDrain {
				tb.Fatalf("Instance %d should be replacing its pod on %s, got %+v", i, ir.Status.UpdateRevision, row)
			}
			continue
		}
		want := ir.Status.CurrentRevision
		if i < size.updated() {
			want = ir.Status.UpdateRevision
		}
		if row.Phase != v1beta1.OMENativeInstanceReady || row.RunningRevision != want || row.Operation != nil {
			tb.Fatalf("Instance %d should be ready on %s, got %+v", i, want, row)
		}
	}
}

func BenchmarkFleetPassDuringRoll(b *testing.B) {
	for _, size := range rollingSizes() {
		b.Run(size.name(), func(b *testing.B) {
			pass := newRollingPass(b, size)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				pass.Run(b)
			}
			b.StopTimer()
			fleetfixture.ReportOperations(b, pass.Ops)
		})
	}
}

// The four pods of each group need different work in the same pass. One name
// is free, one old pod has drained, one replacement can serve, and one waits.
func (f *rollingFixture) stagePodChanges(tb testing.TB, size rollingSize) map[types.UID]int32 {
	tb.Helper()
	c := f.reconciler.Client
	shape := fleetfixture.Shape{Instances: size.instances, Pods: 1}
	old := fleetfixture.Pods(f.replica, shape, query.RevisionFromName(f.replica.Status.CurrentRevision).Hash())
	prior := make(map[types.UID]int32, size.replacing)
	for i, obj := range old[size.updated() : size.updated()+size.replacing] {
		pod := obj.(*corev1.Pod)
		current := &corev1.Pod{}
		if err := c.Get(tb.Context(), client.ObjectKeyFromObject(pod), current); err != nil {
			tb.Fatal(err)
		}
		prior[current.UID] = int32(size.updated() + i)
		switch i % 4 {
		case 0:
			if err := c.Delete(tb.Context(), pod); err != nil {
				tb.Fatal(err)
			}
		case 1:
			if err := c.Delete(tb.Context(), pod); err != nil {
				tb.Fatal(err)
			}
			setRollingPodSpec(pod, f.replica)
			for j, condition := range pod.Status.Conditions {
				if condition.Type != corev1.ContainersReady {
					pod.Status.Conditions[j].Status = corev1.ConditionFalse
				}
			}
			if err := c.Create(tb.Context(), pod); err != nil {
				tb.Fatal(err)
			}
		case 2:
			showRunningReplacement(tb, c, current, pod)
		}
	}
	return prior
}

func showRunningReplacement(tb testing.TB, c client.Client, pod, old *corev1.Pod) {
	tb.Helper()
	pod.Spec.NodeName = old.Spec.NodeName
	if err := c.Update(tb.Context(), pod); err != nil {
		tb.Fatal(err)
	}
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning, PodIP: old.Status.PodIP,
		Conditions: []corev1.PodCondition{
			{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
			{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.Now()},
		},
	}
	if err := c.Status().Update(tb.Context(), pod); err != nil {
		tb.Fatal(err)
	}
}

func (f *rollingFixture) checkPodChanges(t *testing.T, size rollingSize, prior map[types.UID]int32) {
	t.Helper()
	ir := f.replica
	for offset := range size.replacing {
		index := int32(size.updated() + offset)
		name := query.PodName(ir.NamePrefix(), workloadtypes.ComponentEngine, index, workloadtypes.RunnerDefault, 0)
		pod := &corev1.Pod{}
		err := f.reconciler.Client.Get(t.Context(), client.ObjectKey{Namespace: ir.Namespace, Name: name}, pod)
		if offset%4 == 1 {
			if err == nil || client.IgnoreNotFound(err) != nil {
				t.Fatalf("expected the drained pod %s to be gone, got %v", name, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		checkReplacementPod(t, pod, ir, prior, index, offset%4)
		if !query.RevisionFromPod(pod).Same(query.RevisionFromName(ir.Status.UpdateRevision)) ||
			pod.Spec.Containers[0].Image != ir.Spec.Runners[0].Template.Spec.Containers[0].Image ||
			podreadiness.IsServing(pod) != (offset%4 == 2) {
			t.Fatalf("pod %s should run the requested image with serving=%t", name, offset%4 == 2)
		}
	}
}

func checkReplacementPod(t *testing.T, pod *corev1.Pod, ir *v1beta1.InferenceReplica, prior map[types.UID]int32, index int32, group int) {
	t.Helper()
	label, ok := query.InstanceIdxFromLabels(pod)
	if !ok || label != index || !metav1.IsControlledBy(pod, ir) || pod.UID == "" {
		t.Fatalf("pod %s must belong to Instance %d of replica %s", pod.Name, index, ir.Name)
	}
	previousIndex, existed := prior[pod.UID]
	if existed != (group != 0) || (existed && previousIndex != index) {
		t.Fatalf("Instance %d has an unexpected pod UID %s after replacement", index, pod.UID)
	}
	if query.IsTerminalPod(pod) || (group == 2 && (pod.Status.Phase != corev1.PodRunning || !podreadiness.IsContainersReady(pod))) {
		t.Fatalf("Instance %d has unexpected pod phase %s or container readiness", index, pod.Status.Phase)
	}
}

// The samples include only Reconcile. In particular, staging a change to a
// pod and reading the published result both happen outside the counters.
func (f *rollingFixture) holdPass(t *testing.T, golden *allocbudget.File, name string) map[string]int {
	t.Helper()
	// Each sample begins with a fresh copy of the operator configuration.
	f.reconciler.ConfigCache = controllerconfig.NewConfigCache(fleetfixture.ConfigCacheTTL)
	if _, err := controllerconfig.NewLifecycleConfigCached(f.reconciler.ConfigCache, f.set); err != nil {
		t.Fatal(err)
	}
	f.Ops.Reset()
	f.set.ClearActions()
	var before, after goruntime.MemStats
	goruntime.ReadMemStats(&before)
	start := time.Now()
	f.Run(t)
	wall := time.Since(start)
	goruntime.ReadMemStats(&after)
	allocations, bytes := after.Mallocs-before.Mallocs, after.TotalAlloc-before.TotalAlloc
	golden.CheckCount(name+"/allocations", int64(allocations))
	golden.CheckCount(name+"/bytes", int64(bytes))
	fleetfixture.HoldOperations(golden, name, f.Ops)
	calls := clientsetCallCounts(f.set)
	holdClientsetCalls(golden, name, calls)
	requests := f.Ops.APIServer()
	t.Logf("%s: %s, %d allocations, %d bytes, cache %v, API %v, clientset %v",
		name, wall, allocations, bytes, f.Ops.Cache(), requests, calls)
	return requests
}

func TestFleetPassDuringRollStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "rolling_pass_allocations.json"), *updateRollingPass)
	for _, size := range rollingSizes() {
		pass := newRollingPass(t, size)
		requests := pass.holdPass(t, golden, size.name()+"/pending")
		if n := fleetfixture.Writes(requests); n != 0 {
			t.Fatalf("%s made %d writes while all replacements were pending", size.name(), n)
		}
		if size == (rollingSize{instances: 2000, replacing: 200}) {
			prior := pass.stagePodChanges(t, size)
			requests = pass.holdPass(t, golden, size.name()+"/changing-pods")
			for _, verb := range []string{"create/Pod", "delete/Pod", "status-patch/Pod"} {
				if requests[verb] != size.replacing/4 {
					t.Errorf("%s made %d %s requests, want %d", size.name(), requests[verb], verb, size.replacing/4)
				}
			}
			pass.checkPodChanges(t, size, prior)
		}
	}
	golden.Close()
}

// Scale-down keeps groups whose own members serve traffic.

// The cache still lists all four healthy pods when the API reader sees the loss.
type scaleDownPodCache struct {
	client.Client
	pods client.Reader
}

func TestScaleDownKeepsTheGroupWithItsOwnServingMembers(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*corev1.Pod)
	}{
		{"a worker runs another revision", func(p *corev1.Pod) {
			p.Labels[query.LabelRevisionHash] = "bbbbbbbb"
		}},
		{"a worker belongs to an earlier group at this index", func(p *corev1.Pod) {
			p.Labels[query.LabelInstanceIncarnation] = "1"
		}},
		{"an extra worker cannot fill the missing worker's slot", func(p *corev1.Pod) {
			p.Name = strings.TrimSuffix(p.Name, "-0") + "-1"
			p.Labels[query.LabelPodOrdinal] = "1"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ir := baselineIR("model-engine", "default", 1)
			ir.Finalizers = []string{TeardownFinalizer}
			template := ir.Spec.Runners[0].Template
			ir.Spec.Runners = []v1beta1.Runner{
				{Name: v1beta1.RunnerNameLeader, Size: 1, Template: template},
				{Name: v1beta1.RunnerNameWorker, Size: 1, Template: template},
			}
			rev := targetRevisionNameFor(t, ir)
			ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Incarnation: 2, RunningRevision: rev, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ServingPodCount: 1},
				{Index: 1, Incarnation: 2, RunningRevision: rev, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ServingPodCount: 2},
			}
			objects := []client.Object{ir}
			for index := range int32(2) {
				for _, runner := range ir.Spec.Runners {
					pod := podForIR(ir, index, string(runner.Name), 0, true, true)
					pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(rev).Hash()
					pod.Labels[query.LabelInstanceIncarnation] = "2"
					if index == 0 && runner.Name == v1beta1.RunnerNameWorker {
						test.change(pod)
					}
					objects = append(objects, pod)
				}
			}
			r, base := newReconciler(t, objects...)
			r.APIReader = base
			r.GangSchedulingAvailable = true
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
				t.Fatal(err)
			}
			if got := admittedVictims(t, base, ir); !slices.Equal(got, []int32{0}) {
				t.Errorf("OME chose groups %v for deletion, want only group 0", got)
			}
		})
	}
}

func (c scaleDownPodCache) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok {
		return c.pods.List(ctx, list, opts...)
	}
	return c.Client.List(ctx, list, opts...)
}

func TestScaleDownKeepsTheGangWithTwoServingPods(t *testing.T) {
	for _, test := range []struct {
		name   string
		runner v1beta1.RunnerName
		change func(*corev1.Pod)
	}{
		{"a failed leader still reports Ready", v1beta1.RunnerNameLeader, func(p *corev1.Pod) {
			p.Status.Phase = corev1.PodFailed
		}},
		{"a worker belongs to another replica", v1beta1.RunnerNameWorker, func(p *corev1.Pod) {
			p.OwnerReferences[0].UID = "other-replica"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ir := baselineIR("model-engine", "default", 1)
			ir.Finalizers = []string{TeardownFinalizer}
			template := ir.Spec.Runners[0].Template
			ir.Spec.Runners = []v1beta1.Runner{
				{Name: v1beta1.RunnerNameLeader, Size: 1, Template: template},
				{Name: v1beta1.RunnerNameWorker, Size: 1, Template: template},
			}
			rows := []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ServingPodCount: 2},
				{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ServingPodCount: 1},
			}
			ir.Status.InstanceStatuses = rows
			objects := []client.Object{ir}
			var cachedPods []client.Object
			for _, row := range rows {
				for _, runner := range ir.Spec.Runners {
					pod := podForIR(ir, row.Index, string(runner.Name), 0, true, true)
					cachedPods = append(cachedPods, pod.DeepCopy())
					if row.Index == 0 && runner.Name == test.runner {
						test.change(pod)
					}
					objects = append(objects, pod)
				}
			}
			r, base := newReconciler(t, objects...)
			_, cached := newReconciler(t, cachedPods...)
			r.Client = scaleDownPodCache{Client: base, pods: cached}
			reader := &teardownListReader{Reader: base}
			r.APIReader = reader
			r.GangSchedulingAvailable = true
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
				t.Fatal(err)
			}
			if got := admittedVictims(t, base, ir); !slices.Equal(got, []int32{0}) {
				t.Errorf("OME chose gangs %v for deletion, want only gang 0", got)
			}
			if reader.podLists != 1 {
				t.Errorf("scale-down listed pods %d times, want once", reader.podLists)
			}
		})
	}
}

// Cleanup checks current replica state before deleting pods.

func TestReconcile_OldReplicaKeepsThePodsOfTheFinishedRoll(t *testing.T) {
	checkFinishedPodsWithCachedReplica(t, setFinishedRoll)
}

func TestReconcile_OldCreateKeepsThePodsOfTheFinishedRoll(t *testing.T) {
	checkFinishedPodsWithCachedReplica(t, func(t *testing.T, ir *v1beta1.InferenceReplica) {
		revision := targetRevisionNameFor(t, ir)
		ir.Status = v1beta1.InferenceReplicaStatus{UpdateRevision: revision, ObservedGeneration: ir.Generation}
		for index := range *ir.Spec.Replicas {
			row := workloadtypes.InstanceStatus{Index: index}
			workloadstatus.CreatingMutation(index, 1, 0, revision, metav1.Now()).Mutate(&row)
			ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1convert.InstanceStatusFromWorkload(row))
		}
	})
}

func checkFinishedPodsWithCachedReplica(t *testing.T, setCachedStatus func(*testing.T, *v1beta1.InferenceReplica)) {
	t.Helper()
	const count = 6
	cached := baselineIR("model-engine", "default", count)
	cached.Finalizers = []string{TeardownFinalizer}
	cached.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type:          v1beta1.UpdateStrategyInPlaceIfPossible,
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: ptr.To(intstr.FromInt32(2))},
	}}
	live := cached.DeepCopy()
	live.Generation++
	live.Spec.Runners[0].Template.Spec.Containers[0].Image = "model:2"
	setCachedStatus(t, cached)
	setFinishedRoll(t, live)

	objs := []client.Object{live}
	original := make(map[types.UID]bool)
	target := query.RevisionFromName(live.Status.CurrentRevision)
	for index := range int32(count) {
		pod := podForIR(live, index, string(v1beta1.RunnerNameDefault), 0, true, true)
		pod.Labels[query.LabelRevisionHash] = target.Hash()
		pod.Spec.Containers[0].Image = live.Spec.Runners[0].Template.Spec.Containers[0].Image
		pod.Status.Phase = corev1.PodRunning
		objs = append(objs, pod, sliceForIRPod(live, pod, true))
		original[pod.UID] = true
	}
	r, c := newReconciler(t, objs...)
	key := client.ObjectKeyFromObject(cached)
	r.Client = withCachedReplica(c, cached)
	for pass := 1; pass <= 2; pass++ {
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		pods := listPods(t, c, live.Namespace)
		serving := 0
		for i := range pods {
			pod := &pods[i]
			if original[pod.UID] && pod.DeletionTimestamp == nil && podreadiness.ReadyAndServing(pod) &&
				query.RevisionFromPod(pod).Same(target) && pod.Spec.Containers[0].Image == live.Spec.Runners[0].Template.Spec.Containers[0].Image {
				serving++
			}
		}
		t.Logf("pass %d: %d pods left, %d original version 2 pods serving", pass, len(pods), serving)
		if len(pods) != count || serving != count {
			t.Errorf("pass %d: %d pods left, %d original pods serving, want all %d", pass, len(pods), serving, count)
		}
	}
}

func withCachedReplica(c client.Client, cached *v1beta1.InferenceReplica) client.Client {
	key := client.ObjectKeyFromObject(cached)
	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, next client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if ir, ok := obj.(*v1beta1.InferenceReplica); ok && k == key {
				cached.DeepCopyInto(ir)
				return nil
			}
			return next.Get(ctx, k, obj, opts...)
		},
	})
}

func setFinishedRoll(t *testing.T, ir *v1beta1.InferenceReplica) {
	t.Helper()
	revision := targetRevisionNameFor(t, ir)
	count := *ir.Spec.Replicas
	rows := uniformFixtureRows(int(count))
	for i := range rows {
		rows[i].RunningRevision = revision
	}
	ir.Status = v1beta1.InferenceReplicaStatus{
		ObservedGeneration:   ir.Generation,
		CurrentRevision:      revision,
		UpdateRevision:       revision,
		InstanceStatuses:     rows,
		Replicas:             count,
		ReadyReplicas:        count,
		AvailableReplicas:    count,
		ServingReplicas:      count,
		UpdatedReplicas:      count,
		UpdatedReadyReplicas: count,
	}
}

func TestReconcile_CleanupChecksEachInstanceAgainBeforeDeletingItsPod(t *testing.T) {
	ir := baselineIR("model-engine", "default", 2)
	ir.Finalizers = []string{TeardownFinalizer}
	setFinishedRoll(t, ir)
	older := ir.DeepCopy()
	older.Spec.Runners[0].Template.Spec.Containers[0].Image = "model:older"
	revision := targetRevisionNameFor(t, older)
	var originals []*corev1.Pod
	objs := []client.Object{ir}
	for idx := range int32(2) {
		pod := podForIR(ir, idx, string(v1beta1.RunnerNameDefault), 0, true, true)
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(revision).Hash()
		pod.Spec.Containers = older.Spec.Runners[0].Template.Spec.Containers
		pod.Status.Phase = corev1.PodRunning
		objs = append(objs, pod, sliceForIRPod(ir, pod, true))
		originals = append(originals, pod)
	}
	r, c := newReconciler(t, objs...)
	r.Client = withCachedReplica(c, ir.DeepCopy())
	key := client.ObjectKeyFromObject(ir)
	stored := reconcileIR(t, r, c, key, "both instances have leftover pods")
	pods := listPods(t, c, ir.Namespace)
	if len(pods) != len(originals) {
		t.Fatalf("first pass left %d pods, want both", len(pods))
	}
	for i := range pods {
		if podreadiness.IsServing(&pods[i]) {
			t.Fatalf("leftover pod %s still serves after the first pass", pods[i].Name)
		}
	}

	// The second instance now runs the older version. Its pod must survive
	// even though the replica spec and the cached row still look the same.
	statusByIndex(stored.Status.InstanceStatuses, 1).RunningRevision = revision
	if err := c.Status().Update(t.Context(), stored); err != nil {
		t.Fatal(err)
	}
	reconcileIR(t, r, c, key, "only the first instance has a leftover pod")
	pods = listPods(t, c, ir.Namespace)
	if len(pods) != 1 || pods[0].UID != originals[1].UID || pods[0].DeletionTimestamp != nil {
		t.Fatalf("second pass left %v, want only the second instance's original pod", podNames(pods))
	}
}

func TestCleanupChecksTheLiveReplicaOnceForAllSelectedInstances(t *testing.T) {
	cached := fixtureIRWithRows("model-engine", uniformFixtureRows(6))
	observed := observedFromIR(cached)
	for _, tc := range []struct {
		name string
		edit func(*v1beta1.InferenceReplica)
		want bool
	}{
		{"same version and instances", func(ir *v1beta1.InferenceReplica) { ir.Status.ReadyReplicas++ }, true},
		{"new spec with the same rows", func(ir *v1beta1.InferenceReplica) { ir.Generation++ }, false},
		{"recreated replica", func(ir *v1beta1.InferenceReplica) { ir.UID = "new-owner" }, false},
		{"different rollout target", func(ir *v1beta1.InferenceReplica) { ir.Status.UpdateRevision = "model-engine-next" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live := cached.DeepCopy()
			tc.edit(live)
			r, c := newColumnarReconciler(t, columnarTwin(t, live))
			reads := &countingReader{Reader: c}
			r.APIReader = reads
			pass := replicaPass{reconciler: r, ir: cached}
			if _, err := pass.buildEngineInput(t.Context()); err != nil || reads.gets != 0 {
				t.Fatalf("building the input made %d live reads, want zero, error %v", reads.gets, err)
			}
			for i := range observed.InstanceStatuses {
				current, err := pass.input.ConfirmCleanupInstance(t.Context(), &observed.InstanceStatuses[i])
				if err != nil || current != tc.want {
					t.Fatalf("instance %d: allow cleanup = %v, want %v, error %v", i, current, tc.want, err)
				}
			}
			if reads.gets != 1 {
				t.Fatalf("checking six instances made %d live reads, want one", reads.gets)
			}
		})
	}
}

// referencingService is a service in the default namespace naming the given
// standalone replicas through spec.replicaRefs, with a rollout group over
// the engine.
func referencingService(name, engine, router string) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			ReplicaRefs: &v1beta1.ReplicaRefs{Engine: []string{engine}},
			Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, BlueGreen: &v1beta1.GroupBlueGreen{},
			}}},
		},
	}
	if router != "" {
		isvc.Spec.ReplicaRefs.Router = []string{router}
	}
	return isvc
}

// standaloneRole is a standalone replica of one role in the default
// namespace: no parent, no owner, the given name.
func standaloneRole(name string, c v1beta1.ComponentType) *v1beta1.InferenceReplica {
	ir := baselineIR(name, "default", 1)
	ir.Spec.Component = c
	ir.Spec.ParentRef = nil
	ir.OwnerReferences = nil
	return ir
}

func heldBy(ir *v1beta1.InferenceReplica, service string) *v1beta1.InferenceReplica {
	ir.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = irprojector.ComposedFieldsAnnotationValue(service)
	return ir
}

// The composer of a standalone replica is the service holding its
// rollout-control fields, else the one service naming it; a projected
// replica, a replica two services name with no holder, and a holder that is
// gone resolve to none.
func TestResolveComposer(t *testing.T) {
	ctx := context.Background()
	cases := map[string]struct {
		ir   *v1beta1.InferenceReplica
		objs []*v1beta1.InferenceService
		want string
	}{
		"the one service naming the replica": {
			ir:   standaloneRole("pool-a", v1beta1.EngineComponent),
			objs: []*v1beta1.InferenceService{referencingService("svc", "pool-a", ""), referencingService("other", "pool-b", "")},
			want: "svc",
		},
		"the holder among two services naming it": {
			ir:   heldBy(standaloneRole("pool-a", v1beta1.EngineComponent), "second"),
			objs: []*v1beta1.InferenceService{referencingService("first", "pool-a", ""), referencingService("second", "pool-a", "")},
			want: "second",
		},
		"two services naming it and no holder": {
			ir:   standaloneRole("pool-a", v1beta1.EngineComponent),
			objs: []*v1beta1.InferenceService{referencingService("first", "pool-a", ""), referencingService("second", "pool-a", "")},
		},
		"a holder that is gone": {
			ir:   heldBy(standaloneRole("pool-a", v1beta1.EngineComponent), "gone"),
			objs: []*v1beta1.InferenceService{referencingService("svc", "pool-a", "")},
		},
		"no service names it": {
			ir:   standaloneRole("pool-a", v1beta1.EngineComponent),
			objs: []*v1beta1.InferenceService{referencingService("svc", "pool-b", "")},
		},
		"the name now belongs to a router": {
			ir:   standaloneRole("pool-a", v1beta1.RouterComponent),
			objs: []*v1beta1.InferenceService{referencingService("svc", "pool-a", "")},
		},
		"a projected replica has a parent, not a composer": {
			ir:   projectedIR(v1beta1.EngineComponent, "7", "e1", "e1"),
			objs: []*v1beta1.InferenceService{referencingService("svc", "llama-engine", ""), pdParent()},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			objs := make([]client.Object, 0, len(tc.objs)+1)
			objs = append(objs, tc.ir)
			for _, isvc := range tc.objs {
				objs = append(objs, isvc)
			}
			r, _ := newReconciler(t, objs...)
			got := r.resolveComposer(ctx, tc.ir)
			switch {
			case tc.want == "" && got != nil:
				t.Fatalf("resolveComposer = %s, want none", got.Name)
			case tc.want != "" && (got == nil || got.Name != tc.want):
				t.Fatalf("resolveComposer = %v, want %s", got, tc.want)
			}
		})
	}
}

// The service whose rollout steers a replica is its parent when it has one,
// else its composer.
func TestRolloutServiceOf(t *testing.T) {
	ctx := context.Background()
	engine := projectedIR(v1beta1.EngineComponent, "7", "e1", "e1")
	standalone := standaloneRole("pool-a", v1beta1.EngineComponent)
	r, _ := newReconciler(t, engine, standalone, pdParent(), referencingService("svc", "pool-a", ""))
	if got := r.rolloutServiceOf(ctx, engine); got == nil || got.Name != "llama" {
		t.Fatalf("rolloutServiceOf(projected) = %v, want the parent llama", got)
	}
	if got := r.rolloutServiceOf(ctx, standalone); got == nil || got.Name != "svc" {
		t.Fatalf("rolloutServiceOf(standalone) = %v, want the composer svc", got)
	}
	parentGone := projectedIR(v1beta1.DecoderComponent, "7", "d1", "d1")
	parentGone.Spec.ParentRef = &v1beta1.ParentReference{Name: "gone"}
	if got := r.rolloutServiceOf(ctx, parentGone); got != nil {
		t.Fatalf("rolloutServiceOf(a projected replica whose parent is gone) = %s, want none", got.Name)
	}
}

func TestReplicaKeepsThePauseOfALiveHolder(t *testing.T) {
	ir := heldBy(standaloneRole("pool-a", v1beta1.EngineComponent), "svc")
	ir.Spec.Paused = true
	r, live := newReconciler(t, ir, referencingService("svc", ir.Name, ""))
	r.Client = interceptor.NewClient(live.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1beta1.InferenceService); ok {
				return apierrors.NewNotFound(v1beta1.Resource("inferenceservices"), key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	p := &replicaPass{ir: ir, reconciler: r, log: r.Log}
	if next, err := p.resolveComposer(t.Context()); !next || err != nil {
		t.Fatalf("read the service: next=%t err=%v", next, err)
	}
	if next, err := p.releaseStaleHold(t.Context()); !next || err != nil {
		t.Fatalf("a cache miss released the live service's hold: next=%t err=%v", next, err)
	}
	got := &v1beta1.InferenceReplica{}
	if err := live.Get(t.Context(), client.ObjectKeyFromObject(ir), got); err != nil {
		t.Fatal(err)
	}
	if !got.Spec.Paused || p.composer == nil || irprojector.ComposedFieldsHolder(got) != "svc" {
		t.Fatal("the replica lost its pause or the service that guards its next update")
	}
}

func TestReplicaWaitsWhenItCannotReadItsService(t *testing.T) {
	ir := standaloneRole("pool-a", v1beta1.EngineComponent)
	r, c := newReconciler(t, ir, referencingService("svc", ir.Name, ""))
	unavailable := errors.New("service index unavailable")
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return unavailable
		},
	})
	p := &replicaPass{ir: ir, reconciler: r}
	if next, err := p.resolveComposer(t.Context()); next || !errors.Is(err, unavailable) {
		t.Fatalf("expected a retry before starting a pod, got next=%t err=%v", next, err)
	}
}

// A standalone replica whose rollout-control fields a service held is given
// back to its owner by its own controller once that service is gone or
// declares no rollout: the fields return to their zero values, the
// annotation goes, and the replica records why. A hold that stands is kept.
func TestReconcile_ReleasesAHoldWhoseServiceDoesNotStand(t *testing.T) {
	ctx := context.Background()
	withoutRollout := referencingService("quiet", "pool-a", "")
	withoutRollout.Spec.Rollout = nil
	cases := map[string]struct {
		holder   string
		services []client.Object
		released bool
	}{
		"the holder is gone":             {holder: "gone", released: true},
		"the holder declares no rollout": {holder: "quiet", services: []client.Object{withoutRollout}, released: true},
		"the holder stands":              {holder: "svc", services: []client.Object{referencingService("svc", "pool-a", "")}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ir := heldBy(standaloneRole("pool-a", v1beta1.EngineComponent), tc.holder)
			ir.Spec.Paused = true
			r, c := newReconciler(t, append([]client.Object{ir}, tc.services...)...)
			recorder := record.NewFakeRecorder(20)
			r.Recorder = recorder
			_, _ = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
			got := &v1beta1.InferenceReplica{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(ir), got); err != nil {
				t.Fatal(err)
			}
			_, held := got.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey]
			if held == tc.released || got.Spec.Paused == tc.released {
				t.Fatalf("released=%v: annotation present=%v paused=%v", tc.released, held, got.Spec.Paused)
			}
			var recorded bool
			for len(recorder.Events) > 0 {
				if e := <-recorder.Events; strings.Contains(e, EventReasonRolloutControlReleased) {
					recorded = true
				}
			}
			if recorded != tc.released {
				t.Fatalf("RolloutControlReleased event recorded = %v, want %v", recorded, tc.released)
			}
		})
	}
}

// A release the webhook refuses is reported on the replica with a Warning
// event, the fields stay, and the pass goes on instead of failing.
func TestReconcile_ReportsARefusedStaleRelease(t *testing.T) {
	ctx := context.Background()
	ir := heldBy(standaloneRole("pool-a", v1beta1.EngineComponent), "gone")
	ir.Spec.Paused = true
	r, c := newReconciler(t, ir)
	recorder := record.NewFakeRecorder(20)
	r.Recorder = recorder
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, isReplica := obj.(*v1beta1.InferenceReplica); isReplica {
				return apierrors.NewForbidden(v1beta1.Resource("inferencereplicas"), obj.GetName(), errors.New("the webhook refuses"))
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
	if err != nil && strings.Contains(err.Error(), "release the rollout-control fields") {
		t.Fatalf("a refused release failed the pass: %v", err)
	}
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(ir), got); err != nil {
		t.Fatal(err)
	}
	if _, held := got.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey]; !held || !got.Spec.Paused {
		t.Fatalf("the refused release changed the replica: annotation present=%v paused=%v", held, got.Spec.Paused)
	}
	var denied bool
	for len(recorder.Events) > 0 {
		if e := <-recorder.Events; strings.Contains(e, EventReasonRolloutControlReleaseDenied) {
			denied = true
		}
	}
	if !denied {
		t.Fatal("no RolloutControlReleaseDenied event was recorded")
	}
}

func TestReplicaReportsOnlyAReleaseItWrote(t *testing.T) {
	ir := heldBy(standaloneRole("pool-a", v1beta1.EngineComponent), "svc")
	ir.Spec.Paused = true
	service := referencingService("svc", ir.Name, "")
	r, live := newReconciler(t, ir)
	recorder := record.NewFakeRecorder(1)
	r.Recorder = recorder
	p := &replicaPass{ir: ir, reconciler: r, log: r.Log}
	if _, err := p.resolveComposer(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := live.Create(t.Context(), service); err != nil {
		t.Fatal(err)
	}
	next, err := p.releaseStaleHold(t.Context())
	got := &v1beta1.InferenceReplica{}
	if readErr := live.Get(t.Context(), client.ObjectKeyFromObject(ir), got); readErr != nil {
		t.Fatal(readErr)
	}
	if next || err != nil || !p.result.Requeue || !got.Spec.Paused || irprojector.ComposedFieldsHolder(got) != service.Name {
		t.Fatalf("expected to retry with the pause intact: next=%t err=%v result=%+v", next, err, p.result)
	}
	select {
	case event := <-recorder.Events:
		t.Fatalf("the replica still has its pause but reported %s", event)
	default:
	}
}

func TestReplicaRetriesARefusedReadBeforeRelease(t *testing.T) {
	ir := heldBy(standaloneRole("pool-a", v1beta1.EngineComponent), "svc")
	r, live := newReconciler(t, ir)
	p := &replicaPass{ir: ir, reconciler: r, log: r.Log}
	if _, err := p.resolveComposer(t.Context()); err != nil {
		t.Fatal(err)
	}
	refused := apierrors.NewForbidden(v1beta1.Resource("inferenceservices"), "svc", errors.New("service read refused"))
	r.APIReader = interceptor.NewClient(live.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1beta1.InferenceService); ok {
				return refused
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	if next, err := p.releaseStaleHold(t.Context()); next || !errors.Is(err, refused) {
		t.Fatalf("the replica must retry the service read before running pods: next=%t err=%v", next, err)
	}
}
