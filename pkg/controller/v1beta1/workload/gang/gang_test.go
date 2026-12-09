package gang

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podgroup"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Test fixtures use a v1beta1.InferenceService stand-in so the
// PodGroup OwnerReference can resolve through metav1.NewControllerRef
// the way production code does (the workload reconciler is
// owner-agnostic but the tests pin the ISVC adapter shape so the
// PodGroup names + labels line up with the existing fixtures pre-
// created in the multi-instance / scale-down scenarios). The
// production-side gang.go itself contains no v1beta1 import.

// testOwnerGVK is what gang.EnsurePodGroups stamps onto every
// PodGroup's OwnerReference. Tests construct it via the ISVC scheme
// so a downstream consumer that round-trips the PodGroup through
// owner-aware kubectl tooling sees the same shape every other
// OMENative-emitted resource carries.
var testOwnerGVK = v1beta1.SchemeGroupVersion.WithKind("InferenceService")

func newOwner(ns, name string) client.Object {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       types.UID(name + "-uid"),
		},
	}
}

func newGangClient(t *testing.T, initObjs ...client.Object) client.WithWatch {
	t.Helper()
	return newGangClientWith(t, nil, initObjs...)
}

// newGangClientWith is newGangClient with the client's own options, such as
// a counter of the lists it serves, layered on the store.
func newGangClientWith(t *testing.T, opts []fakeclient.Option, initObjs ...client.Object) client.WithWatch {
	t.Helper()
	var owner client.Object
	for _, obj := range initObjs {
		if _, isPodGroup := obj.(*schedulingv1alpha1.PodGroup); !isPodGroup {
			if _, isPod := obj.(*corev1.Pod); !isPod {
				owner = obj
				break
			}
		}
	}
	if owner != nil {
		for _, obj := range initObjs {
			pg, ok := obj.(*schedulingv1alpha1.PodGroup)
			if !ok || metav1.GetControllerOfNoCopy(pg) != nil {
				continue
			}
			pg.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(owner, testOwnerGVK)}
		}
	}
	opts = append([]fakeclient.Option{
		fakeclient.WithTypes(schedulingv1alpha1.AddToScheme),
		fakeclient.WithObjects(initObjs...),
		fakeclient.WithIndex(&schedulingv1alpha1.PodGroup{}, PodGroupControllerUIDIndexField, PodGroupControllerUIDIndexExtractor),
	}, opts...)
	return fakeclient.New(t, opts...)
}

// inputWithConditionStore returns a ReconcileInput wired to record
// every WriteAggregateCondition call into condStore. The store
// doubles as the test's view onto what the reconciler attempted to
// stamp on the Component status — production paths persist into the
// owner's status subtree, but tests don't need that round-trip to
// assert behavior. Single-condition Replace semantics mirror what
// the retry-wrapped status update would persist.
func inputWithConditionStore(owner client.Object, multiPod bool, workerSize int32, gangAvailable bool, schedulerName string) (workloadtypes.ReconcileInput, *conditionStore) {
	store := newConditionStore()

	var podSpec, workerSpec *corev1.PodSpec
	podSpec = &corev1.PodSpec{
		Containers:    []corev1.Container{{Name: "main", Image: "test:v1"}},
		SchedulerName: schedulerName,
	}
	if multiPod {
		workerSpec = &corev1.PodSpec{
			Containers:    []corev1.Container{{Name: "main", Image: "test:v1"}},
			SchedulerName: schedulerName,
		}
	}
	_ = workerSize // surfaces via planFor below

	rows := map[int32]workloadtypes.InstanceStatus{}
	input := workloadtypes.ReconcileInput{
		OwnerObject: owner,
		OwnerGVK:    testOwnerGVK,
		EventTarget: owner,
		MutateInstance: func(_ context.Context, index int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
			row, found := rows[index]
			if !found {
				row = workloadtypes.InstanceStatus{Index: index, Phase: workloadtypes.InstancePhaseCreating}
			}
			if mutate(&row) {
				rows[index] = row
			}
			return nil
		},
		Key: workloadtypes.Key{
			Namespace: owner.GetNamespace(),
			Component: workloadtypes.ComponentEngine,
			OwnerName: owner.GetName(),
		},
		DesiredSpec: workloadtypes.WorkloadDesiredSpec{
			PodSpec:                 podSpec,
			WorkerPodSpec:           workerSpec,
			GangSchedulingAvailable: gangAvailable,
		},
		WriteAggregateCondition: store.write,
		// One observed row, because the advisory scheduler warning is
		// recorded on a row and a Component with none has nowhere to put it.
		ObservedState: workloadtypes.WorkloadObservedState{
			InstanceStatuses: []workloadtypes.InstanceStatus{{Index: 0, Phase: workloadtypes.InstancePhaseCreating}},
		},
	}
	return input, store
}

// planFor builds the workload.ComponentPlan a single-instance
// multi-pod (or single-pod) reconcile would produce.
func planFor(component workloadtypes.ComponentType, instanceIdxs []int32, multiPod bool, workerSize int32, instanceReadyTimeout time.Duration) workloadtypes.ComponentPlan {
	instances := make([]workloadtypes.InstancePlan, 0, len(instanceIdxs))
	for _, idx := range instanceIdxs {
		var runners []workloadtypes.RunnerPlan
		if multiPod {
			runners = []workloadtypes.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: workerSize}}
		} else {
			runners = []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}
		}
		instances = append(instances, workloadtypes.InstancePlan{Index: idx, Incarnation: 1, Runners: runners})
	}
	return workloadtypes.ComponentPlan{
		Component:            component,
		Replicas:             int32(len(instanceIdxs)),
		Instances:            instances,
		InstanceReadyTimeout: instanceReadyTimeout,
	}
}

// conditionStore captures WriteAggregateCondition invocations so
// tests can assert the (Status, Reason, Message) shape without a
// real apiserver round-trip.
type conditionStore struct {
	conditions []metav1.Condition
}

func newConditionStore() *conditionStore { return &conditionStore{} }

func (c *conditionStore) write(_ context.Context, cond metav1.Condition) error {
	// Mirror apimeta.SetStatusCondition Replace semantics so a
	// second-pass write replaces the first (idempotency tests rely
	// on this).
	for i, existing := range c.conditions {
		if existing.Type == cond.Type {
			c.conditions[i] = cond
			return nil
		}
	}
	c.conditions = append(c.conditions, cond)
	return nil
}

func (c *conditionStore) find(condType string) *metav1.Condition {
	for i := range c.conditions {
		if c.conditions[i].Type == condType {
			return &c.conditions[i]
		}
	}
	return nil
}

// ---------------------------------------------------------------------
// EnsurePodGroups — orchestration around the PodGroup primitives plus
// the GangSchedulingUnavailable condition.
// ---------------------------------------------------------------------

// TestEnsurePodGroups_SinglePodNoPodGroupConditionFalse — single-pod
// Component: no PodGroup, condition=False (not required).
func TestEnsurePodGroups_SinglePodNoPodGroupConditionFalse(t *testing.T) {
	owner := newOwner("prod", "llama")
	c := newGangClient(t, owner)
	input, store := inputWithConditionStore(owner, false, 0, true, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, false, 0, 5*time.Minute)

	if _, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{}); err != nil {
		t.Fatalf("EnsurePodGroups: %v", err)
	}

	// No PodGroup created.
	pg := &schedulingv1alpha1.PodGroup{}
	err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, pg)
	if err == nil || !apierrors.IsNotFound(err) {
		t.Errorf("expected NotFound (single-pod = no PodGroup), got err=%v pg=%+v", err, pg)
	}

	// Condition=False, reason=GangSchedulingAvailable.
	assertCondition(t, store, metav1.ConditionFalse, string(workloadtypes.ReasonGangSchedulingAvailable))
}

// The cache can still list a removed worker after the plan and the PodGroup shrink.
func TestGangDecidedOnCache_ExtraCachedWorker(t *testing.T) {
	for _, example := range []struct {
		name            string
		groupsAvailable bool
	}{{"without PodGroups", false}, {"with PodGroups", true}} {
		t.Run(example.name, func(t *testing.T) {
			leader := leaderPod()
			worker := workerPod("")
			worker.Spec.Affinity = nil
			worker.Labels[query.LabelPodOrdinal] = "0"
			removedWorker := worker.DeepCopy()
			removedWorker.Name = query.PodName(cachedPodsOwner, workloadtypes.ComponentEngine, 0, workloadtypes.RunnerWorker, 1)
			removedWorker.Labels[query.LabelPodOrdinal] = "1"
			cached := []client.Object{leader, worker, removedWorker}
			live := []client.Object{leader, worker}
			if example.groupsAvailable {
				group := gangGroup(t, newOwner(leader.Namespace, cachedPodsOwner), 1, "")
				cached = append(cached, group)
				live = append(live, group.DeepCopy())
			}
			readers := newTwoReaders(t, cached, live)
			if key := readers.pass(t, example.groupsAvailable, 1, ""); key != "" {
				t.Errorf("the gang has topology key %q, want an empty key", key)
			}
			readers.requireReads(t, 1, 0, 0)
			if example.groupsAvailable {
				readers.requireGroupReads(t, 1, 0)
			}
		})
	}
}

// TestEnsurePodGroups_MultiPodCRDAvailableCreatesGang — multi-pod
// Component WITH CRD available: PodGroup created, condition=False
// (gang available, not degraded).
func TestEnsurePodGroups_MultiPodCRDAvailableCreatesGang(t *testing.T) {
	owner := newOwner("prod", "llama")
	c := newGangClient(t, owner)
	input, store := inputWithConditionStore(owner, true, 2, true, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 2, 5*time.Minute)

	if _, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{}); err != nil {
		t.Fatalf("EnsurePodGroups: %v", err)
	}

	// PodGroup created for instance 0 with minMember=3 (1 leader + 2 workers).
	pg := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, pg); err != nil {
		t.Fatalf("expected PodGroup created, got %v", err)
	}
	if pg.Spec.MinMember != 3 {
		t.Errorf("MinMember: got %d want 3", pg.Spec.MinMember)
	}

	// Condition=False (gang available, not degraded).
	assertCondition(t, store, metav1.ConditionFalse, string(workloadtypes.ReasonGangSchedulingAvailable))
}

// TestEnsurePodGroups_TimeoutIsThePlacementGrace: a gang's PodGroup carries
// the operator's placement grace as its schedule timeout, not the Component's
// ready timeout, so the scheduler stops waiting for the gang in the pass OME
// ends the attempt. The Component pass and the surge callback write the same
// clock.
func TestEnsurePodGroups_TimeoutIsThePlacementGrace(t *testing.T) {
	const grace = 2 * time.Minute
	const readyTimeout = 3 * time.Minute
	bounds := &workloadtypes.GangScheduleTimeoutClamp{Min: time.Minute, Max: 10 * time.Minute}
	cases := []struct {
		name  string
		write func(t *testing.T, deps workloadtypes.Deps, input workloadtypes.ReconcileInput, plan workloadtypes.ComponentPlan)
	}{
		{"the Component pass", func(t *testing.T, deps workloadtypes.Deps, input workloadtypes.ReconcileInput, plan workloadtypes.ComponentPlan) {
			if _, err := EnsurePodGroupsWithState(context.Background(), deps, input, plan, PodGroupReconcileState{}); err != nil {
				t.Fatalf("EnsurePodGroupsWithState: %v", err)
			}
		}},
		{"the surge callback", func(t *testing.T, deps workloadtypes.Deps, input workloadtypes.ReconcileInput, plan workloadtypes.ComponentPlan) {
			if _, err := EnsureSurgePodGroupWithState(deps, PodGroupReconcileState{})(context.Background(), input, plan, plan.Instances[0]); err != nil {
				t.Fatalf("EnsureSurgePodGroupWithState: %v", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			owner := newOwner("prod", "svc")
			c := newGangClient(t, owner)
			input, _ := inputWithConditionStore(owner, true, 1, true, "")
			input.UnschedulableGrace = grace
			plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, readyTimeout)
			plan.GangScheduleTimeout = bounds

			tc.write(t, workloadtypes.Deps{Client: c}, input, plan)

			pg := &schedulingv1alpha1.PodGroup{}
			if err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "svc-engine-0"}, pg); err != nil {
				t.Fatalf("expected PodGroup created, got %v", err)
			}
			if pg.Spec.ScheduleTimeoutSeconds == nil {
				t.Fatalf("ScheduleTimeoutSeconds: unset, want the placement grace %s", grace)
			}
			if got := time.Duration(*pg.Spec.ScheduleTimeoutSeconds) * time.Second; got != grace {
				t.Fatalf("ScheduleTimeoutSeconds: got %s want the placement grace %s (the ready timeout is %s)", got, grace, readyTimeout)
			}
		})
	}
}

func TestEnsurePodGroups_HoldsLivePodTopologyUntilGroupIsEmpty(t *testing.T) {
	owner := newOwner("prod", "llama")
	const oldTopology = "topology.example.com/old"
	const newTopology = "topology.example.com/new"
	pgName := query.PodGroupName("llama", workloadtypes.ComponentEngine, 0)
	existing := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pgName,
			Namespace: "prod",
		},
		Spec: schedulingv1alpha1.PodGroupSpec{MinMember: 2},
	}
	worker := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llama-engine-0-worker-0",
			Namespace: "prod",
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: "llama",
				constants.OMEComponentLabel:           string(workloadtypes.ComponentEngine),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelInstanceIdx:                "0",
				query.LabelRunner:                     "worker",
				query.LabelPodGroup:                   pgName,
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "main", Image: "test:v1"}},
			Affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
					TopologyKey: oldTopology,
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
						constants.InferenceServicePodLabelKey: "llama",
						constants.OMEComponentLabel:           string(workloadtypes.ComponentEngine),
						query.LabelInstanceIdx:                "0",
						query.LabelRunner:                     "leader",
					}},
				}},
			}},
		},
	}
	c := newGangClient(t, owner, existing, worker)
	input, _ := inputWithConditionStore(owner, true, 1, true, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, 5*time.Minute)
	plan.TopologyKey = newTopology

	effective, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{})
	if err != nil {
		t.Fatalf("EnsurePodGroups with live old-topology pod: %v", err)
	}
	if effective[0] != oldTopology {
		t.Fatalf("effective topology for partial active gang: got %q want %q", effective[0], oldTopology)
	}
	got := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(existing), got); err != nil {
		t.Fatalf("get held PodGroup: %v", err)
	}
	if got.Annotations[query.AnnotationTopologyKey] != oldTopology {
		t.Fatalf("live PodGroup topology changed under immutable pod: got %q want %q",
			got.Annotations[query.AnnotationTopologyKey], oldTopology)
	}

	if err := c.Delete(context.Background(), worker); err != nil {
		t.Fatalf("delete old-topology pod: %v", err)
	}
	effective, err = EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{})
	if err != nil {
		t.Fatalf("EnsurePodGroups after group empty: %v", err)
	}
	if effective[0] != newTopology {
		t.Fatalf("effective topology for empty group: got %q want %q", effective[0], newTopology)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(existing), got); err != nil {
		t.Fatalf("get advanced PodGroup: %v", err)
	}
	if got.Annotations[query.AnnotationTopologyKey] != newTopology {
		t.Fatalf("empty PodGroup topology did not advance: got %q want %q",
			got.Annotations[query.AnnotationTopologyKey], newTopology)
	}
}

func TestEnsurePodGroups_UpgradeAnnotatesLegacyTPUDerivedTopology(t *testing.T) {
	owner := newOwner("prod", "llama")
	const legacyTopology = "cloud.google.com/gke-tpu-partition-2x2x1-id"
	pgName := query.PodGroupName("llama", workloadtypes.ComponentEngine, 0)
	timeout := int32(300)
	legacyPG := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: pgName, Namespace: "prod"},
		Spec: schedulingv1alpha1.PodGroupSpec{
			MinMember:              2,
			ScheduleTimeoutSeconds: &timeout,
		},
	}
	worker := topologyWorkerPod("prod", "llama", workloadtypes.ComponentEngine, 0, pgName, legacyTopology)
	c := newGangClient(t, owner, legacyPG, worker)
	input, _ := inputWithConditionStore(owner, true, 1, true, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, 5*time.Minute)

	effective, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{})
	if err != nil {
		t.Fatalf("EnsurePodGroupsWithState: %v", err)
	}
	if effective[0] != legacyTopology {
		t.Fatalf("legacy TPU topology: got %q want %q", effective[0], legacyTopology)
	}
	got := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(legacyPG), got); err != nil {
		t.Fatalf("get upgraded PodGroup: %v", err)
	}
	if got.Annotations[query.AnnotationTopologyKey] != legacyTopology {
		t.Fatalf("upgraded PodGroup annotation: got %#v", got.Annotations)
	}
}

func TestEnsurePodGroups_UsesAPIReaderForTopologySafety(t *testing.T) {
	owner := newOwner("prod", "llama")
	const oldTopology = "topology.example.com/live-old"
	const newTopology = "topology.example.com/desired-new"
	pgName := query.PodGroupName("llama", workloadtypes.ComponentEngine, 0)
	existing := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: pgName, Namespace: "prod"},
		Spec:       schedulingv1alpha1.PodGroupSpec{MinMember: 2},
	}
	worker := topologyWorkerPod("prod", "llama", workloadtypes.ComponentEngine, 0, pgName, oldTopology)

	// The cached writer has not observed the worker yet; the live reader has.
	// Reconciliation must retain the immutable live key rather than advance to
	// the desired key visible through the stale cache.
	cached := newGangClient(t, owner, existing)
	live := newGangClient(t, owner, existing.DeepCopy(), worker)
	input, _ := inputWithConditionStore(owner, true, 1, true, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, 5*time.Minute)
	plan.TopologyKey = newTopology

	effective, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: cached, APIReader: live}, input, plan, PodGroupReconcileState{})
	if err != nil {
		t.Fatalf("EnsurePodGroupsWithState: %v", err)
	}
	if effective[0] != oldTopology {
		t.Fatalf("effective topology from live reader: got %q want %q", effective[0], oldTopology)
	}
}

func TestEnsurePodGroups_LeaderOnlyTrustsExistingPodGroupTopology(t *testing.T) {
	owner := newOwner("prod", "llama")
	const heldTopology = "topology.example.com/held"
	const desiredTopology = "topology.example.com/new"
	pgName := query.PodGroupName("llama", workloadtypes.ComponentEngine, 0)
	existing := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:        pgName,
			Namespace:   "prod",
			Annotations: map[string]string{query.AnnotationTopologyKey: heldTopology},
		},
		Spec: schedulingv1alpha1.PodGroupSpec{MinMember: 2},
	}
	leader := topologyLeaderPod("prod", "llama", workloadtypes.ComponentEngine, 0, pgName)
	c := newGangClient(t, owner, existing, leader)
	input, _ := inputWithConditionStore(owner, true, 1, true, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, 5*time.Minute)
	plan.TopologyKey = desiredTopology

	effective, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{})
	if err != nil {
		t.Fatalf("EnsurePodGroupsWithState: %v", err)
	}
	if effective[0] != heldTopology {
		t.Fatalf("leader-only gang topology: got %q want held %q", effective[0], heldTopology)
	}
}

// A revision-recorded topology answers the contract even when only the
// leader remains. Once the gang is empty, the Component's desired key takes
// over so the replacement does not inherit the old revision's contract.
func TestEnsurePodGroups_RevisionTopologyWithoutWorkerProof(t *testing.T) {
	for _, tc := range []struct {
		name     string
		recorded string
	}{
		{name: "unkeyed revision", recorded: ""},
		{name: "keyed revision", recorded: "topology.example.com/old"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireRevisionTopologyWithoutWorkerProof(t, tc.recorded)
		})
	}
}

// requireRevisionTopologyWithoutWorkerProof runs one gang through a
// leader-only pass on its revision's recorded key and then through an
// empty pass on the desired key.
func requireRevisionTopologyWithoutWorkerProof(t *testing.T, recorded string) {
	t.Helper()
	const desired = "topology.example.com/new"
	owner := newOwner("prod", "llama")
	pgName := query.PodGroupName("llama", workloadtypes.ComponentEngine, 0)
	existing := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: pgName, Namespace: "prod"},
		Spec:       schedulingv1alpha1.PodGroupSpec{MinMember: 2},
	}
	leader := topologyLeaderPod("prod", "llama", workloadtypes.ComponentEngine, 0, pgName)
	c := newGangClient(t, owner, existing, leader)
	input, _ := inputWithConditionStore(owner, true, 1, true, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, 5*time.Minute)
	plan.TopologyKey = desired
	plan.InstanceTopologyKeys = map[int32]string{0: recorded}
	ctx := context.Background()

	effective, err := EnsurePodGroupsWithState(ctx, workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{})
	if err != nil {
		t.Fatalf("EnsurePodGroupsWithState with revision-recorded topology: %v", err)
	}
	if got := effective[0]; got != recorded {
		t.Fatalf("live effective topology: got %q want %q", got, recorded)
	}
	got := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(existing), got); err != nil {
		t.Fatalf("get live PodGroup: %v", err)
	}
	if recorded == "" {
		if _, found := got.Annotations[query.AnnotationTopologyKey]; found {
			t.Fatalf("unkeyed live gang gained a topology annotation: %#v", got.Annotations)
		}
	} else if got := got.Annotations[query.AnnotationTopologyKey]; got != recorded {
		t.Fatalf("live PodGroup topology: got %q want %q", got, recorded)
	}

	if err := c.Delete(ctx, leader); err != nil {
		t.Fatalf("delete old leader: %v", err)
	}
	effective, err = EnsurePodGroupsWithState(ctx, workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{})
	if err != nil {
		t.Fatalf("EnsurePodGroupsWithState with empty gang: %v", err)
	}
	if got := effective[0]; got != desired {
		t.Fatalf("empty effective topology: got %q want %q", got, desired)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(existing), got); err != nil {
		t.Fatalf("get empty PodGroup: %v", err)
	}
	if got := got.Annotations[query.AnnotationTopologyKey]; got != desired {
		t.Fatalf("empty PodGroup topology: got %q want %q", got, desired)
	}
}

func TestEnsurePodGroups_CRDMissingPreservesLiveTopology(t *testing.T) {
	owner := newOwner("prod", "llama")
	const oldTopology = "topology.example.com/live-old"
	const newTopology = "topology.example.com/desired-new"
	pgName := query.PodGroupName("llama", workloadtypes.ComponentEngine, 0)
	worker := topologyWorkerPod("prod", "llama", workloadtypes.ComponentEngine, 0, pgName, oldTopology)
	cached := newGangClient(t, owner)
	live := newGangClient(t, owner, worker)
	input, _ := inputWithConditionStore(owner, true, 1, false, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, 5*time.Minute)
	plan.TopologyKey = newTopology

	effective, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: cached, APIReader: live}, input, plan, PodGroupReconcileState{})
	if err != nil {
		t.Fatalf("EnsurePodGroupsWithState without CRD: %v", err)
	}
	if effective[0] != oldTopology {
		t.Fatalf("missing-CRD effective topology: got %q want live %q", effective[0], oldTopology)
	}
}

func TestEnsurePodGroups_CRDMissingLeaderOnlyWithDesiredTopologyFailsClosed(t *testing.T) {
	owner := newOwner("prod", "llama")
	pgName := query.PodGroupName("llama", workloadtypes.ComponentEngine, 0)
	leader := topologyLeaderPod("prod", "llama", workloadtypes.ComponentEngine, 0, pgName)
	cached := newGangClient(t, owner)
	live := newGangClient(t, owner, leader)
	input, _ := inputWithConditionStore(owner, true, 1, false, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, 5*time.Minute)
	plan.TopologyKey = "topology.example.com/desired"

	if _, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: cached, APIReader: live}, input, plan, PodGroupReconcileState{}); err == nil {
		t.Fatal("leader-only partial create without PodGroup state must hold when desired topology is nonempty")
	}
}

func TestEnsurePodGroups_CRDMissingLeaderOnlyWithoutDesiredTopologyContinues(t *testing.T) {
	owner := newOwner("prod", "llama")
	pgName := query.PodGroupName("llama", workloadtypes.ComponentEngine, 0)
	leader := topologyLeaderPod("prod", "llama", workloadtypes.ComponentEngine, 0, pgName)
	cached := newGangClient(t, owner)
	live := newGangClient(t, owner, leader)
	input, _ := inputWithConditionStore(owner, true, 1, false, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, 5*time.Minute)

	effective, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: cached, APIReader: live}, input, plan, PodGroupReconcileState{})
	if err != nil {
		t.Fatalf("intentional no-topology partial create must continue: %v", err)
	}
	if key, found := effective[0]; !found || key != "" {
		t.Fatalf("intentional no-topology override: got %q found=%v", key, found)
	}
}

func TestEnsureSurgePodGroup_UsesAPIReaderForTopologySafety(t *testing.T) {
	owner := newOwner("prod", "llama")
	const oldTopology = "topology.example.com/live-old"
	const newTopology = "topology.example.com/desired-new"
	pgName := query.PodGroupName("llama", workloadtypes.ComponentEngine, 1)
	existing := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: pgName, Namespace: "prod"},
		Spec:       schedulingv1alpha1.PodGroupSpec{MinMember: 2},
	}
	worker := topologyWorkerPod("prod", "llama", workloadtypes.ComponentEngine, 1, pgName, oldTopology)
	cached := newGangClient(t, owner, existing)
	live := newGangClient(t, owner, existing.DeepCopy(), worker)
	input, _ := inputWithConditionStore(owner, true, 1, true, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{1}, true, 1, 5*time.Minute)
	plan.TopologyKey = newTopology
	deps := workloadtypes.Deps{Client: cached, APIReader: live}

	key, err := EnsureSurgePodGroupWithState(deps, PodGroupReconcileState{})(context.Background(), input, plan, plan.Instances[0])
	if err != nil {
		t.Fatalf("EnsureSurgePodGroupWithState: %v", err)
	}
	if key != oldTopology {
		t.Fatalf("surge effective topology from live reader: got %q want %q", key, oldTopology)
	}
}

// An instance can keep its own topology key while the component asks for a different key.
func TestGangDecidedOnCache_InstanceTopologyKey(t *testing.T) {
	for _, example := range []struct {
		name            string
		groupsAvailable bool
	}{{"without PodGroups", false}, {"with PodGroups", true}} {
		t.Run(example.name, func(t *testing.T) {
			leader := leaderPod()
			objects := []client.Object{leader, workerPod(cachedPodsKey)}
			if example.groupsAvailable {
				owner := newOwner(leader.Namespace, cachedPodsOwner)
				objects = append(objects, gangGroup(t, owner, 1, cachedPodsKey))
			}
			readers := newTwoReaders(t, objects, objects)
			input, plan := readers.planOnKey(example.groupsAvailable, 1, cachedPodsNewKey)
			plan.InstanceTopologyKeys = map[int32]string{0: cachedPodsKey}
			state := readers.inventory(t, example.groupsAvailable)
			topology, readError := EnsurePodGroupsWithState(context.Background(), readers.deps, input, plan, state)
			if readError != nil {
				t.Fatal(readError)
			}
			if topology[0] != cachedPodsKey {
				t.Errorf("gang 0 has topology key %q, want the instance's key %q", topology[0], cachedPodsKey)
			}
			readers.requireReads(t, 1, 0, 0)
			if example.groupsAvailable {
				readers.requireGroupReads(t, 1, 0)
			}
		})
	}
}

// TestEnsureSurgePodGroup_WithoutInventoryRecordsAnUnusableName: the surge
// callback without an inventory reads the name itself and answers like the
// callback with one: the Instance's gang reading says why its members are
// withheld, the error the op reads is the workload's, and nothing is written.
//
// Cells: instance/Update/GangSurgeTarget/gang.podGroup[Terminating]/before, instance/Update/GangSurgeTarget/gang.podGroup[OwnershipConflict]/before
func TestEnsureSurgePodGroup_WithoutInventoryRecordsAnUnusableName(t *testing.T) {
	const idx = int32(6)
	for _, tc := range []struct {
		name      string
		occupy    func(t *testing.T, c client.Client, pg *schedulingv1alpha1.PodGroup)
		wantState workloadtypes.GangState
	}{
		{
			name: "another controller holds the name",
			occupy: func(t *testing.T, c client.Client, pg *schedulingv1alpha1.PodGroup) {
				otherOwner := newOwner("prod", "other")
				pg.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(otherOwner, testOwnerGVK)}
				if err := c.Create(context.Background(), pg); err != nil {
					t.Fatalf("create the other owner's group: %v", err)
				}
			},
			wantState: workloadtypes.GangStateOwnershipConflict,
		},
		{
			name: "the owned group is terminating",
			occupy: func(t *testing.T, c client.Client, pg *schedulingv1alpha1.PodGroup) {
				pg.Finalizers = []string{"example.com/keep"}
				if err := c.Create(context.Background(), pg); err != nil {
					t.Fatalf("create group: %v", err)
				}
				if err := c.Delete(context.Background(), pg); err != nil {
					t.Fatalf("delete group behind its finalizer: %v", err)
				}
			},
			wantState: workloadtypes.GangStateTerminating,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner := newOwner("prod", "llama")
			base := newGangClient(t, owner)
			tc.occupy(t, base, inventoryPodGroup(t, owner, "llama", idx))
			writes := fakeclient.CountingWrites().OnKind(&schedulingv1alpha1.PodGroup{})
			counting := fakeclient.Wrap(t, base, writes)
			input, _ := inputWithConditionStore(owner, true, 1, true, "custom-scheduler")
			input.AuthoritativePods = &workloadtypes.ComponentPodSnapshot{ByInstance: map[int32][]*corev1.Pod{}}
			input.Gangs = workloadtypes.NewGangObservations()
			plan := planFor(workloadtypes.ComponentEngine, []int32{idx}, true, 1, 5*time.Minute)

			_, err := EnsureSurgePodGroupWithState(workloadtypes.Deps{Client: counting}, PodGroupReconcileState{})(
				context.Background(), input, plan, plan.Instances[0])
			if !errors.Is(err, workloadtypes.ErrGangNameUnusable) {
				t.Fatalf("surge callback without an inventory: got %v want %v", err, workloadtypes.ErrGangNameUnusable)
			}
			if got := input.Gangs.For(idx); got.State != tc.wantState {
				t.Errorf("instance %d gang state: got %q want %q", idx, got.State, tc.wantState)
			}
			if !input.Gangs.BlocksPods(idx) {
				t.Errorf("instance %d must not accept pods while its PodGroup name is unusable", idx)
			}
			if writes.Count() != 0 {
				t.Errorf("PodGroup writes on an unusable name: got %d want 0", writes.Count())
			}
		})
	}
}

// TestEnsureSurgePodGroup_WithoutInventoryReadsTheNameOnce: the surge
// callback without an inventory reads the gang's name once per call and
// writes only what that read shows missing or drifted: one read and one
// create while the name is free, one read and no write once the group
// matches the plan.
func TestEnsureSurgePodGroup_WithoutInventoryReadsTheNameOnce(t *testing.T) {
	const idx = int32(3)
	owner := newOwner("prod", "llama")
	store := newGangClient(t, owner)
	input, _ := inputWithConditionStore(owner, true, 1, true, "custom-scheduler")
	input.AuthoritativePods = &workloadtypes.ComponentPodSnapshot{ByInstance: map[int32][]*corev1.Pod{}}
	input.Gangs = workloadtypes.NewGangObservations()
	plan := planFor(workloadtypes.ComponentEngine, []int32{idx}, true, 1, 5*time.Minute)
	ensure := func(t *testing.T) (reads, writes int) {
		t.Helper()
		readCalls := fakeclient.CountingVerb(fakeclient.Get).OnKind(&schedulingv1alpha1.PodGroup{})
		writeCalls := fakeclient.CountingWrites().OnKind(&schedulingv1alpha1.PodGroup{})
		counting := fakeclient.Wrap(t, store, readCalls, writeCalls)
		if _, err := EnsureSurgePodGroupWithState(workloadtypes.Deps{Client: counting}, PodGroupReconcileState{})(
			context.Background(), input, plan, plan.Instances[0]); err != nil {
			t.Fatalf("surge callback without an inventory: %v", err)
		}
		return readCalls.Count(), writeCalls.Count()
	}

	if reads, writes := ensure(t); reads != 1 || writes != 1 {
		t.Errorf("free name: got %d reads and %d writes, want 1 read and 1 create", reads, writes)
	}
	if reads, writes := ensure(t); reads != 1 || writes != 0 {
		t.Errorf("matching group: got %d reads and %d writes, want 1 read and no write", reads, writes)
	}
}

// TestEnsureSurgePodGroup_WithoutInventoryReadErrorSurfaces: a read of the
// name that fails for any reason but "not found" ends the callback with
// that error. The name is not taken as free, which would write a group
// over an object the read could not see, nothing is recorded on the row,
// and the error is not reported as a topology the live pods cannot prove.
func TestEnsureSurgePodGroup_WithoutInventoryReadErrorSurfaces(t *testing.T) {
	const idx = int32(3)
	owner := newOwner("prod", "llama")
	pgName := query.PodGroupName("llama", workloadtypes.ComponentEngine, idx)
	// A live member with no provable topology: taken as a free name, the
	// write would fail the topology proof instead of reporting the read.
	member := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "llama-engine-3-worker-0", Namespace: "prod",
		Labels: map[string]string{query.LabelPodGroup: pgName, query.LabelRunner: "worker"},
	}}
	boom := apierrors.NewServiceUnavailable("apiserver overloaded")
	writes := fakeclient.CountingWrites().OnKind(&schedulingv1alpha1.PodGroup{})
	failing := fakeclient.Wrap(t, newGangClient(t, owner, member),
		fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, boom).OnKind(&schedulingv1alpha1.PodGroup{}), writes)
	input, _ := inputWithConditionStore(owner, true, 1, true, "custom-scheduler")
	input.Gangs = workloadtypes.NewGangObservations()
	plan := planFor(workloadtypes.ComponentEngine, []int32{idx}, true, 1, 5*time.Minute)
	plan.TopologyKey = "topology.example.com/desired"

	_, err := EnsureSurgePodGroupWithState(workloadtypes.Deps{Client: failing}, PodGroupReconcileState{})(
		context.Background(), input, plan, plan.Instances[0])
	if !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("surge callback with a failing read: got %v, want the read's error", err)
	}
	if strings.Contains(err.Error(), "cannot prove active topology") {
		t.Errorf("read error reported as a topology proof: %v", err)
	}
	if got := input.Gangs.For(idx); got.State != workloadtypes.GangStateNone {
		t.Errorf("instance %d gang reading after a failed read: got %q, want none", idx, got.State)
	}
	if writes.Count() != 0 {
		t.Errorf("PodGroup writes after a failed read: got %d, want 0", writes.Count())
	}
}

func TestEnsureSurgePodGroup_CRDMissingPreservesLiveTopology(t *testing.T) {
	owner := newOwner("prod", "llama")
	const oldTopology = "topology.example.com/live-old"
	const newTopology = "topology.example.com/desired-new"
	pgName := query.PodGroupName("llama", workloadtypes.ComponentEngine, 1)
	worker := topologyWorkerPod("prod", "llama", workloadtypes.ComponentEngine, 1, pgName, oldTopology)
	cached := newGangClient(t, owner)
	live := newGangClient(t, owner, worker)
	input, _ := inputWithConditionStore(owner, true, 1, false, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{1}, true, 1, 5*time.Minute)
	plan.TopologyKey = newTopology
	deps := workloadtypes.Deps{Client: cached, APIReader: live}

	key, err := EnsureSurgePodGroupWithState(deps, PodGroupReconcileState{})(context.Background(), input, plan, plan.Instances[0])
	if err != nil {
		t.Fatalf("EnsureSurgePodGroupWithState without CRD: %v", err)
	}
	if key != oldTopology {
		t.Fatalf("missing-CRD surge effective topology: got %q want live %q", key, oldTopology)
	}
}

func topologyWorkerPod(namespace, ownerName string, component workloadtypes.ComponentType, index int32, podGroupName, topologyKey string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      query.PodName(ownerName, component, index, "worker", 0),
			Namespace: namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: ownerName,
				constants.OMEComponentLabel:           string(component),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelInstanceIdx:                fmt.Sprintf("%d", index),
				query.LabelRunner:                     "worker",
				query.LabelPodGroup:                   podGroupName,
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "main", Image: "test:v1"}},
			Affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
					TopologyKey: topologyKey,
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
						constants.InferenceServicePodLabelKey: ownerName,
						constants.OMEComponentLabel:           string(component),
						query.LabelInstanceIdx:                fmt.Sprintf("%d", index),
						query.LabelRunner:                     "leader",
					}},
				}},
			}},
		},
	}
}

func topologyLeaderPod(namespace, ownerName string, component workloadtypes.ComponentType, index int32, podGroupName string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      query.PodName(ownerName, component, index, "leader", 0),
			Namespace: namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: ownerName,
				constants.OMEComponentLabel:           string(component),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelInstanceIdx:                fmt.Sprintf("%d", index),
				query.LabelRunner:                     "leader",
				query.LabelPodGroup:                   podGroupName,
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}},
	}
}

// Without PodGroups, a worker can still supply the gang's topology key during removal.
func TestGangDecidedOnCache_WithoutPodGroupsDuringRemoval(t *testing.T) {
	readers := newTwoReaders(t,
		[]client.Object{leaderPod()},
		[]client.Object{leaderPod(), workerPod(cachedPodsKey)})
	input, plan := readers.planOnKey(false, 1, "")
	state := PodGroupReconcileState{TerminalOwned: map[int32]struct{}{0: {}}}
	topology, readError := EnsurePodGroupsWithState(context.Background(), readers.deps, input, plan, state)
	if readError != nil {
		t.Fatal(readError)
	}
	if topology[0] != cachedPodsKey {
		t.Errorf("gang 0 has topology key %q, want the live worker's key %q", topology[0], cachedPodsKey)
	}
	readers.requireReads(t, 1, 1, 0)
}

// TestEnsurePodGroups_MultiPodCRDMissingSetsConditionTrueNoPodGroup —
// the degradation path for multi-pod when the CRD is absent.
func TestEnsurePodGroups_MultiPodCRDMissingSetsConditionTrueNoPodGroup(t *testing.T) {
	owner := newOwner("prod", "llama")
	c := newGangClient(t, owner)
	input, store := inputWithConditionStore(owner, true, 2, false, "") // CRD absent — soft-fail
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 2, 5*time.Minute)

	if _, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{}); err != nil {
		t.Fatalf("EnsurePodGroups: %v", err)
	}

	// No PodGroup created.
	pg := &schedulingv1alpha1.PodGroup{}
	err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, pg)
	if err == nil || !apierrors.IsNotFound(err) {
		t.Errorf("expected NotFound (CRD missing = no PodGroup), got err=%v pg=%+v", err, pg)
	}

	// Condition=True, reason=PodGroupCRDNotInstalled.
	assertCondition(t, store, metav1.ConditionTrue, string(workloadtypes.ReasonPodGroupCRDNotInstalled))
}

// TestEnsurePodGroups_ScaleDownLeavesExtraPodGroupsForFinalizer verifies the
// prerequisite pass never gets ahead of Pod drain. The terminal lifecycle
// owner removes the extra group after the shared Pod observation is empty.
func TestEnsurePodGroups_ScaleDownLeavesExtraPodGroupsForFinalizer(t *testing.T) {
	owner := newOwner("prod", "llama") // plan replicas=1 → index 0 stays, index 1 drops
	// Pre-existing PodGroups for both Instances.
	pg0 := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-engine-0", Namespace: "prod"},
		Spec:       schedulingv1alpha1.PodGroupSpec{MinMember: 2},
	}
	pg1 := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-engine-1", Namespace: "prod"},
		Spec:       schedulingv1alpha1.PodGroupSpec{MinMember: 2},
	}
	c := newGangClient(t, owner, pg0, pg1)
	input, _ := inputWithConditionStore(owner, true, 1, true, "")
	// Observed: two Ready instances; plan covers only index 0.
	input.ObservedState = workloadtypes.WorkloadObservedState{
		InstanceStatuses: []workloadtypes.InstanceStatus{
			{Index: 0, Phase: workloadtypes.InstancePhaseReady, Incarnation: 1},
			{Index: 1, Phase: workloadtypes.InstancePhaseReady, Incarnation: 1},
		},
	}
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, 5*time.Minute)

	if _, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{}); err != nil {
		t.Fatalf("EnsurePodGroups: %v", err)
	}

	// Index 0 PodGroup stays (updated).
	gotPg0 := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, gotPg0); err != nil {
		t.Errorf("expected llama-engine-0 to remain, got %v", err)
	}
	// Index 1 remains until the finalization callback owns deletion.
	gotPg1 := &schedulingv1alpha1.PodGroup{}
	err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-1"}, gotPg1)
	if err != nil {
		t.Errorf("expected llama-engine-1 to remain for terminal finalization, got %v", err)
	}
}

// TestEnsurePodGroups_MultiInstanceMultiPodPodGroupsPerInstance —
// 3 multi-pod Instances ⇒ 3 PodGroups, one per Instance.
func TestEnsurePodGroups_MultiInstanceMultiPodPodGroupsPerInstance(t *testing.T) {
	owner := newOwner("prod", "llama")
	c := newGangClient(t, owner)
	input, _ := inputWithConditionStore(owner, true, 1, true, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0, 1, 2}, true, 1, 5*time.Minute)

	if _, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{}); err != nil {
		t.Fatalf("EnsurePodGroups: %v", err)
	}

	for i := int32(0); i < 3; i++ {
		pg := &schedulingv1alpha1.PodGroup{}
		key := client.ObjectKey{Namespace: "prod", Name: podGroupNameFor("llama", workloadtypes.ComponentEngine, i)}
		if err := c.Get(context.Background(), key, pg); err != nil {
			t.Errorf("expected PodGroup %s, got %v", key, err)
		}
	}
}

// TestEnsurePodGroups_Idempotent — two calls back-to-back, no errors,
// no condition transition.
func TestEnsurePodGroups_Idempotent(t *testing.T) {
	owner := newOwner("prod", "llama")
	c := newGangClient(t, owner)
	input, _ := inputWithConditionStore(owner, true, 1, true, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, 5*time.Minute)

	for i := 0; i < 2; i++ {
		if _, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c}, input, plan, PodGroupReconcileState{}); err != nil {
			t.Fatalf("EnsurePodGroups pass %d: %v", i, err)
		}
	}
	// PodGroup exists once.
	pg := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, pg); err != nil {
		t.Errorf("PodGroup missing after idempotent ensure: %v", err)
	}
}

// TestEnsurePodGroups_NilClientErrors guards against a wiring slip.
func TestEnsurePodGroups_NilClientErrors(t *testing.T) {
	owner := newOwner("prod", "llama")
	input, _ := inputWithConditionStore(owner, false, 0, false, "")
	if _, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, PodGroupReconcileState{}); err == nil {
		t.Fatal("expected nil-client error")
	}
}

// ---------------------------------------------------------------------
// patchGangSchedulingCondition — drift correction + idempotency on
// the WriteAggregateCondition callback path.
// ---------------------------------------------------------------------

// TestPatchGangSchedulingCondition_StatusUpdateFlipsCondition writes
// True→False (recovery) and asserts the callback observed it. The
// store stand-in captures the post-write shape the apiserver round-trip
// would have persisted.
func TestPatchGangSchedulingCondition_StatusUpdateFlipsCondition(t *testing.T) {
	owner := newOwner("prod", "llama")
	store := newConditionStore()
	// Pre-seed with True (degraded) so the test exercises the flip.
	_ = store.write(context.Background(), metav1.Condition{
		Type:    string(workloadtypes.ConditionGangSchedulingUnavailable),
		Status:  metav1.ConditionTrue,
		Reason:  string(workloadtypes.ReasonPodGroupCRDNotInstalled),
		Message: "scheduler-plugins scheduling.x-k8s.io/v1alpha1 PodGroup CRD is not installed; multi-pod Instances may schedule partially",
	})
	input := workloadtypes.ReconcileInput{
		OwnerObject:             owner,
		WriteAggregateCondition: store.write,
	}

	// CRD became available between reconciles → condition flips to False.
	if err := patchGangSchedulingCondition(context.Background(), input, true, true); err != nil {
		t.Fatalf("patchGangSchedulingCondition: %v", err)
	}

	got := store.find(string(workloadtypes.ConditionGangSchedulingUnavailable))
	if got == nil {
		t.Fatal("GangSchedulingUnavailable condition missing")
	}
	if got.Status != metav1.ConditionFalse {
		t.Errorf("Status: got %s want False (CRD now available)", got.Status)
	}
	if got.Reason != string(workloadtypes.ReasonGangSchedulingAvailable) {
		t.Errorf("Reason: got %q want %q", got.Reason, string(workloadtypes.ReasonGangSchedulingAvailable))
	}
}

// TestPatchGangSchedulingCondition_ISVCGoneIsSafe — the helper must
// not error when the owner was deleted mid-reconcile. The production
// callback (internalsource.buildWriteAggregateCondition) translates
// apierrors.IsNotFound at Get / Status().Update into a nil return so
// the gang reconciler doesn't escalate. This test verifies the
// workload-side wrapper passes through that nil cleanly.
func TestPatchGangSchedulingCondition_ISVCGoneIsSafe(t *testing.T) {
	owner := newOwner("prod", "llama")
	input := workloadtypes.ReconcileInput{
		OwnerObject: owner,
		WriteAggregateCondition: func(_ context.Context, _ metav1.Condition) error {
			// Simulate the NotFound branch the production closure
			// swallows.
			return nil
		},
	}

	// Should not error even though Get would return NotFound in the
	// production closure.
	if err := patchGangSchedulingCondition(context.Background(), input, true, true); err != nil {
		t.Errorf("expected nil error when owner missing, got %v", err)
	}
}

// ---------------------------------------------------------------------
// maybeWarnNoGangScheduler — heuristic warning when the rendered pod
// template's schedulerName is empty or "default-scheduler" while the
// reconciler is creating PodGroup objects (which a stock kube-scheduler
// will silently ignore).
// ---------------------------------------------------------------------

// TestEnsurePodGroups_MaybeNoGangSchedulerWarning_Matrix exercises
// the four scenarios in the spec: empty/default schedulerName +
// multi-pod fires; custom schedulerName + multi-pod is silent;
// single-pod is silent regardless of schedulerName.
func TestEnsurePodGroups_MaybeNoGangSchedulerWarning_Matrix(t *testing.T) {
	tests := []struct {
		name          string
		schedulerName string
		multiPod      bool
		workerSize    int32
		wantFired     bool
	}{
		{
			name:          "empty schedulerName multi-pod fires",
			schedulerName: "",
			multiPod:      true,
			workerSize:    2,
			wantFired:     true,
		},
		{
			name:          "default-scheduler multi-pod fires",
			schedulerName: corev1.DefaultSchedulerName,
			multiPod:      true,
			workerSize:    2,
			wantFired:     true,
		},
		{
			name:          "custom schedulerName multi-pod silent",
			schedulerName: "scheduler-plugins-scheduler",
			multiPod:      true,
			workerSize:    2,
			wantFired:     false,
		},
		{
			name:          "single-pod default-scheduler silent",
			schedulerName: corev1.DefaultSchedulerName,
			multiPod:      false,
			workerSize:    0,
			wantFired:     false,
		},
		{
			name:          "single-pod empty silent",
			schedulerName: "",
			multiPod:      false,
			workerSize:    0,
			wantFired:     false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			owner := newOwner("prod", "llama-"+strings.ReplaceAll(tc.name, " ", "-"))
			c := newGangClient(t, owner)
			rec := record.NewFakeRecorder(8)
			input, _ := inputWithConditionStore(owner, tc.multiPod, tc.workerSize, true, tc.schedulerName)
			plan := planFor(workloadtypes.ComponentEngine, []int32{0}, tc.multiPod, tc.workerSize, 5*time.Minute)

			if _, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c, Recorder: rec}, input, plan, PodGroupReconcileState{}); err != nil {
				t.Fatalf("EnsurePodGroups: %v", err)
			}

			events := drainGangSchedulerEvents(rec)
			fired := false
			for _, e := range events {
				if strings.Contains(e, string(workloadtypes.EventReasonMaybeNoGangScheduler)) {
					fired = true
					break
				}
			}
			if fired != tc.wantFired {
				t.Errorf("MaybeNoGangScheduler event fired=%v want=%v (events=%v)", fired, tc.wantFired, events)
			}
			if fired {
				// Sanity: the warning must mention the suggested
				// scheduler so the operator has a copy-paste fix.
				var warning string
				for _, e := range events {
					if strings.Contains(e, string(workloadtypes.EventReasonMaybeNoGangScheduler)) {
						warning = e
						break
					}
				}
				if !strings.Contains(warning, "scheduler-plugins-scheduler") {
					t.Errorf("warning should suggest scheduler-plugins-scheduler, got %q", warning)
				}
				if !strings.HasPrefix(warning, "Warning ") {
					t.Errorf("warning event should be Warning-type, got %q", warning)
				}
			}
		})
	}
}

// TestEnsurePodGroups_MaybeNoGangScheduler_DedupPerRow verifies that
// two reconciles of the same Component only fire ONE
// MaybeNoGangScheduler event — the row's announcement record's job.
func TestEnsurePodGroups_MaybeNoGangScheduler_DedupPerRow(t *testing.T) {
	owner := newOwner("prod", "dedup-llama")
	c := newGangClient(t, owner)
	rec := record.NewFakeRecorder(16)
	// Empty schedulerName — should warn.
	input, _ := inputWithConditionStore(owner, true, 2, true, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 2, 5*time.Minute)

	// Two reconciles back-to-back.
	for i := 0; i < 2; i++ {
		if _, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c, Recorder: rec}, input, plan, PodGroupReconcileState{}); err != nil {
			t.Fatalf("EnsurePodGroups pass %d: %v", i, err)
		}
	}

	events := drainGangSchedulerEvents(rec)
	count := 0
	for _, e := range events {
		if strings.Contains(e, string(workloadtypes.EventReasonMaybeNoGangScheduler)) {
			count++
		}
	}
	if count != 1 {
		t.Errorf("MaybeNoGangScheduler event count: got %d want 1 (events=%v)", count, events)
	}
}

// TestEnsurePodGroups_MaybeNoGangScheduler_DedupSeparateComponents
// verifies that a second Component of the same owner still gets its own
// warning: it reconciles its own rows, and the record lives on a row.
func TestEnsurePodGroups_MaybeNoGangScheduler_DedupSeparateComponents(t *testing.T) {
	owner := newOwner("prod", "multi-comp")
	c := newGangClient(t, owner)
	rec := record.NewFakeRecorder(16)
	emptySpec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}}

	// Engine reconcile.
	inputEng, _ := inputWithConditionStore(owner, true, 2, true, "")
	planEng := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 2, 5*time.Minute)
	if _, err := EnsurePodGroupsWithState(context.Background(), workloadtypes.Deps{Client: c, Recorder: rec}, inputEng, planEng, PodGroupReconcileState{}); err != nil {
		t.Fatalf("engine EnsurePodGroups: %v", err)
	}

	// Decoder reconcile — directly invoke the helper with the Decoder
	// component over its own rows (no Decoder spec on the owner, so we
	// test the helper directly rather than rebuilding a Decoder plan).
	inputDec, _ := inputWithConditionStore(owner, true, 2, true, "")
	if err := maybeWarnNoGangScheduler(context.Background(), workloadtypes.Deps{Recorder: rec}, inputDec,
		workloadtypes.ComponentDecoder, 0, emptySpec, emptySpec); err != nil {
		t.Fatalf("decoder warn: %v", err)
	}

	events := drainGangSchedulerEvents(rec)
	count := 0
	for _, e := range events {
		if strings.Contains(e, string(workloadtypes.EventReasonMaybeNoGangScheduler)) {
			count++
		}
	}
	if count != 2 {
		t.Errorf("MaybeNoGangScheduler event count (engine+decoder): got %d want 2 (events=%v)", count, events)
	}
}

// TestMaybeWarnNoGangScheduler_NilSafety guards the helper against
// the test-fixture pattern where Recorder / owner / PodSpec may be
// nil.
func TestMaybeWarnNoGangScheduler_NilSafety(t *testing.T) {
	// nil owner: no-op (early return).
	rec := record.NewFakeRecorder(2)
	input := workloadtypes.ReconcileInput{}
	warnNoGangScheduler(t, rec, input, workloadtypes.ComponentEngine, nil, nil)
	if len(rec.Events) != 0 {
		t.Errorf("nil owner should be no-op, got %d events", len(rec.Events))
	}

	// nil PodSpec + nil WorkerPodSpec + non-nil owner: schedulerName
	// is "" so the warning DOES fire (caller's responsibility to gate
	// at EnsurePodGroups, which already does — single-pod / no-podgroup
	// paths never reach this helper). Verifies the helper itself
	// handles nil specs gracefully.
	rec2 := record.NewFakeRecorder(2)
	owner := newOwner("ns", "x")
	input2 := workloadtypes.ReconcileInput{OwnerObject: owner, EventTarget: owner}
	warnNoGangScheduler(t, rec2, input2, workloadtypes.ComponentEngine, nil, nil)
	if len(rec2.Events) != 1 {
		t.Errorf("nil specs + valid owner should fire once, got %d events", len(rec2.Events))
	}

	// nil Recorder + valid rest: helper must not panic.
	input3 := workloadtypes.ReconcileInput{OwnerObject: owner, EventTarget: owner}
	warnNoGangScheduler(t, nil, input3, workloadtypes.ComponentEngine, nil, nil) // no panic
}

// warnNoGangScheduler calls the heuristic on Instance 0, which is the
// row EnsurePodGroups announces on.
func warnNoGangScheduler(t *testing.T, rec record.EventRecorder, input workloadtypes.ReconcileInput, component workloadtypes.ComponentType, leaderSpec, workerSpec *corev1.PodSpec) {
	t.Helper()
	if err := maybeWarnNoGangScheduler(context.Background(), workloadtypes.Deps{Recorder: rec}, input, component, 0, leaderSpec, workerSpec); err != nil {
		t.Fatalf("warn no gang scheduler: %v", err)
	}
}

// TestEffectiveSchedulerName_LeaderWinsThenWorker covers the
// precedence: leader's schedulerName takes over worker's; both empty
// → empty. Pure-helper test.
func TestEffectiveSchedulerName_LeaderWinsThenWorker(t *testing.T) {
	tests := []struct {
		name   string
		leader *corev1.PodSpec
		worker *corev1.PodSpec
		want   string
	}{
		{"both nil", nil, nil, ""},
		{"both empty", &corev1.PodSpec{}, &corev1.PodSpec{}, ""},
		{"leader set", &corev1.PodSpec{SchedulerName: "custom"}, &corev1.PodSpec{}, "custom"},
		{"only worker set", &corev1.PodSpec{}, &corev1.PodSpec{SchedulerName: "worker-sched"}, "worker-sched"},
		{"leader wins", &corev1.PodSpec{SchedulerName: "leader"}, &corev1.PodSpec{SchedulerName: "worker"}, "leader"},
		{"nil leader, worker set", nil, &corev1.PodSpec{SchedulerName: "worker"}, "worker"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := effectiveSchedulerName(tc.leader, tc.worker); got != tc.want {
				t.Errorf("effectiveSchedulerName(%+v, %+v) = %q want %q", tc.leader, tc.worker, got, tc.want)
			}
		})
	}
}

// drainGangSchedulerEvents returns all events currently buffered on
// rec. Equivalent to coordination/sequential_event_test.go's
// drainEvents — duplicated here to keep this test file's import
// surface narrow.
func drainGangSchedulerEvents(rec *record.FakeRecorder) []string {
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

// assertCondition asserts the condition store recorded the named
// (status, reason) pair for workload.ConditionGangSchedulingUnavailable.
func assertCondition(t *testing.T, store *conditionStore, wantStatus metav1.ConditionStatus, wantReason string) {
	t.Helper()
	cond := store.find(string(workloadtypes.ConditionGangSchedulingUnavailable))
	if cond == nil {
		t.Fatalf("GangSchedulingUnavailable condition missing")
	}
	if cond.Status != wantStatus {
		t.Errorf("Status: got %s want %s", cond.Status, wantStatus)
	}
	if cond.Reason != wantReason {
		t.Errorf("Reason: got %q want %q", cond.Reason, wantReason)
	}
}

// podGroupNameFor mirrors the production naming convention used by
// the gang reconciler (`<owner>-<component>-<idx>`) without importing
// workload/query which takes a v1beta1.ComponentType parameter. The
// v1beta1.ComponentType here is the test-side convenience for
// constructing fixtures; production code uses the workload-typed
// component throughout.
func podGroupNameFor(owner string, component workloadtypes.ComponentType, idx int32) string {
	return owner + "-" + string(component) + "-" + itoaSmall(int(idx))
}

func itoaSmall(n int) string {
	if n == 0 {
		return "0"
	}
	digits := "0123456789"
	var b []byte
	for n > 0 {
		b = append([]byte{digits[n%10]}, b...)
		n /= 10
	}
	return string(b)
}

// A cacheDecisionCase gives one gang's cached data and the expected decision and observation.
type cacheDecisionCase struct {
	name      string
	available bool
	change    func(t *testing.T, fixture *podGroupPassFixture)
	settled   bool
	observed  bool
	// A missing inventory makes the pass read the group by name.
	withoutInventory bool
}

// cacheDecisionsWithoutPodGroups covers which topology keys the cached workers can prove.
func cacheDecisionsWithoutPodGroups() []cacheDecisionCase {
	const otherKey = "topology.example.com/zone"
	atRest := func(*testing.T, *podGroupPassFixture) {}
	return []cacheDecisionCase{
		{name: "without the api, every pod cached on the plan's key", available: false, change: atRest,
			settled: true},
		{name: "without the api, a worker missing from the cache", available: false, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.removeCachedWorker(t, decisionGang, 1)
		}, settled: true},
		{name: "without the api, the workers on a key the plan has left", available: false, change: func(_ *testing.T, fixture *podGroupPassFixture) {
			fixture.plan.TopologyKey = otherKey
		}, settled: false},
		{name: "without the api, the gang empty under a key change", available: false, change: func(_ *testing.T, fixture *podGroupPassFixture) {
			fixture.plan.TopologyKey = otherKey
			fixture.removeGangPods(decisionGang, false)
		}, settled: false},
		{name: "without the api, every pod cached under no key", available: false, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.plan.TopologyKey = ""
			for ordinal := range 2 {
				fixture.cachedWorker(t, decisionGang, ordinal).Spec.Affinity = nil
			}
		}, settled: true},
		{name: "without the api, the workers on two keys", available: false, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.setWorkerTermKey(t, decisionGang, 0, otherKey)
		}, settled: false},
		{name: "without the api, a leader alone under no key", available: false, change: func(_ *testing.T, fixture *podGroupPassFixture) {
			fixture.plan.TopologyKey = ""
			fixture.removeGangPods(decisionGang, true)
		}, settled: false},
	}
}

// cacheDecisionsWithPodGroups covers the group's owner, condition and requested changes.
func cacheDecisionsWithPodGroups() []cacheDecisionCase {
	const otherKey = "topology.example.com/zone"
	atRest := func(*testing.T, *podGroupPassFixture) {}
	return []cacheDecisionCase{
		{name: "with the api, a group at rest", available: true, change: atRest,
			settled: true, observed: true},
		{name: "with the api, a member count off by one", available: true, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.gangGroup(t, decisionGang).Spec.MinMember++
		}, settled: false, observed: true},
		{name: "with the api, a free name", available: true, change: func(_ *testing.T, fixture *podGroupPassFixture) {
			fixture.removeGangGroup(decisionGang)
		}, settled: false, observed: true},
		{name: "with the api, a key change with the pods still up", available: true, change: func(_ *testing.T, fixture *podGroupPassFixture) {
			fixture.plan.TopologyKey = otherKey
		}, settled: false, observed: true},
		{name: "with the api, an empty gang under a key change", available: true, change: func(_ *testing.T, fixture *podGroupPassFixture) {
			fixture.plan.TopologyKey = otherKey
			fixture.removeGangPods(decisionGang, false)
		}, settled: false, observed: true},
		{name: "with the api, an empty gang whose group records the plan's key", available: true, change: func(_ *testing.T, fixture *podGroupPassFixture) {
			fixture.removeGangPods(decisionGang, false)
		}, settled: true, observed: true},
		{name: "with the api, a leader alone under no key whose group records none", available: true, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.plan.TopologyKey = ""
			fixture.removeGangPods(decisionGang, true)
			fixture.gangGroup(t, decisionGang).Annotations = nil
		}, settled: false, observed: true},
		{name: "with the api, every pod cached under no key whose group records none", available: true, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.plan.TopologyKey = ""
			for ordinal := range 2 {
				fixture.cachedWorker(t, decisionGang, ordinal).Spec.Affinity = nil
			}
			fixture.gangGroup(t, decisionGang).Annotations = nil
		}, settled: true, observed: true},
		{name: "with the api, a gang the teardown owns, its group drifted", available: true, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.state.TerminalOwned = map[int32]struct{}{decisionGang: {}}
			fixture.gangGroup(t, decisionGang).Spec.MinMember++
		}, settled: true},
		{name: "with the api, a failed group the pass may rebuild", available: true, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.gangGroup(t, decisionGang).Status.Phase = schedulingv1alpha1.PodGroupFailed
		}, settled: false, observed: true},
		{name: "with the api, a failed group on a row the move owns", available: true, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.gangGroup(t, decisionGang).Status.Phase = schedulingv1alpha1.PodGroupFailed
			for rowIndex := range fixture.input.ObservedState.InstanceStatuses {
				if fixture.input.ObservedState.InstanceStatuses[rowIndex].Index == decisionGang {
					fixture.input.ObservedState.InstanceStatuses[rowIndex].Operation = &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationMigrate}
				}
			}
		}, settled: true, observed: true},
		{name: "with the api, a terminating group", available: true, change: func(t *testing.T, fixture *podGroupPassFixture) {
			now := metav1.Now()
			group := fixture.gangGroup(t, decisionGang)
			group.DeletionTimestamp = &now
			group.Finalizers = []string{"example.com/hold"}
		}, settled: true, observed: true},
		{name: "with the api, another owner's group on the live read", available: true, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.changeLiveGroup(t, decisionGang, func(group *schedulingv1alpha1.PodGroup) {
				group.OwnerReferences[0].UID = "someone-else-uid"
			})
		}, settled: true, observed: true},
		{name: "with the api, the workers on two keys", available: true, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.setWorkerTermKey(t, decisionGang, 0, otherKey)
		}, settled: false, observed: true},
		{name: "with the api, the name unreadable, the apiserver refusing the read", available: true, withoutInventory: true, change: func(t *testing.T, fixture *podGroupPassFixture) {
			fixture.deps.APIReader = fakeclient.Wrap(t, fixture.live,
				fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errors.New("the apiserver is unreachable")).OnKind(&schedulingv1alpha1.PodGroup{}))
		}, settled: false},
	}
}

// TestGangDecidedOnCache_DirectDecision checks the cached pod decision and the observation for one gang.
func TestGangDecidedOnCache_DirectDecision(t *testing.T) {
	cases := append(cacheDecisionsWithoutPodGroups(), cacheDecisionsWithPodGroups()...)
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			runDecidedCase(t, testCase)
		})
	}
}

// runDecidedCase leaves the inventory empty for cases that exercise a live read by name.
func runDecidedCase(t *testing.T, testCase cacheDecisionCase) {
	t.Helper()
	fixture := newPodGroupPassFixture(t, decisionShape, testCase.available)
	testCase.change(t, fixture)
	requestContext := context.Background()
	pass := newPodGroupPass(fixture.deps, &fixture.input, fixture.plan, fixture.state.Inventory)
	if testCase.available && !testCase.withoutInventory {
		if _, readError := pass.readInventory(requestContext); readError != nil {
			t.Fatalf("readInventory: %v", readError)
		}
	}
	pass.terminalOwned = terminalOwnedIndices(fixture.input.ObservedState.InstanceStatuses, fixture.state.TerminalOwned)
	pods, readError := pass.listPodsCached(requestContext)
	if readError != nil {
		t.Fatalf("listPodsCached: %v", readError)
	}
	pass.groupPods(pods)
	var gang *workloadtypes.InstancePlan
	for _, instance := range pass.gangs {
		if instance.Index == decisionGang {
			gang = instance
		}
	}
	if gang == nil {
		t.Fatalf("gang %d is not planned", decisionGang)
	}
	if settled := pass.gangDecidedOnCache(requestContext, gang, testCase.available); settled != testCase.settled {
		t.Fatalf("can use the cached pods = %t, want %t", settled, testCase.settled)
	}
	observation := fixture.input.Gangs.For(decisionGang)
	if testCase.observed {
		if want := query.PodGroupName(fixture.input.Key.OwnerName, fixture.plan.Component, decisionGang); observation.Name != want {
			t.Fatalf("recorded reading of %q, want the gang's group %q", observation.Name, want)
		}
	} else if observation != (workloadtypes.GangObservation{}) {
		t.Fatalf("recorded reading %+v, want none", observation)
	}
	if writes := fixture.writes.Count(); writes != 0 {
		t.Fatalf("the decision made %d writes, want none", writes)
	}
}

func TestGangRevisionMatchesItsLiveMembers(t *testing.T) {
	owner := newOwner("team-a", "model")
	component := workloadtypes.ComponentEngine
	group := query.PodGroupName(owner.GetName(), component, 0)
	leader := topologyLeaderPod(owner.GetNamespace(), owner.GetName(), component, 0, group)
	leader.Labels[query.LabelRevisionHash] = "first"
	plan := planFor(component, []int32{0}, true, 1, 0)
	plan.TopologyKey = "topology.example.com/new"
	plan.InstanceTopologyKeys = map[int32]string{0: "topology.example.com/next"}
	input, _ := inputWithConditionStore(owner, true, 1, false, "")
	first := query.ControllerRevisionName(owner.GetName(), component, "first")
	input.ObservedState.TopologyKeyByRevision = map[string]string{first: "topology.example.com/old"}
	for _, hash := range []string{"first", "unknown"} {
		t.Run(hash, func(t *testing.T) {
			member := leader.DeepCopy()
			member.Labels[query.LabelRevisionHash] = hash
			deps := workloadtypes.Deps{Client: newGangClient(t, owner, member)}
			keys, err := EnsurePodGroupsWithState(t.Context(), deps, input, plan, PodGroupReconcileState{})
			if hash == "unknown" {
				if err == nil {
					t.Fatalf("a leader from an unknown revision received key %q", keys[0])
				}
				return
			}
			if err != nil || keys[0] != input.ObservedState.TopologyKeyByRevision[first] {
				t.Fatalf("a lone leader needs its own revision's key, got %q, error %v", keys[0], err)
			}
			if err := deps.Client.Delete(t.Context(), member); err != nil {
				t.Fatal(err)
			}
			keys, err = EnsurePodGroupsWithState(t.Context(), deps, input, plan, PodGroupReconcileState{})
			if err != nil || keys[0] != plan.TopologyKey {
				t.Fatalf("an empty gang needs the requested key, got %q, error %v", keys[0], err)
			}
		})
	}
}

func TestGangWithRecordedWorkerCountKeepsItsEmptyKey(t *testing.T) {
	owner := newOwner("team-a", "model")
	component := workloadtypes.ComponentEngine
	group := query.PodGroupName(owner.GetName(), component, 0)
	leader := topologyLeaderPod(owner.GetNamespace(), owner.GetName(), component, 0, group)
	leader.Labels[query.LabelRevisionHash] = "first"
	name := query.ControllerRevisionName(owner.GetName(), component, "first")
	input, _ := inputWithConditionStore(owner, true, 1, false, "")
	input.ObservedState.TopologyKeyByRevision = map[string]string{name: ""}
	input.ObservedState.WorkerSizeByRevision = map[string]int32{name: 1}
	plan := planFor(component, []int32{0}, true, 1, 0)
	plan.TopologyKey = "topology.example.com/new"
	deps := workloadtypes.Deps{Client: newGangClient(t, owner, leader)}
	keys, err := EnsurePodGroupsWithState(t.Context(), deps, input, plan, PodGroupReconcileState{})
	if key, ok := keys[0]; err != nil || !ok || key != "" {
		t.Fatalf("the remaining leader needs its revision's empty key, got %q, present %t, error %v", key, ok, err)
	}
}

type workerAffinityCase struct {
	name, workerKey, requested, want string
	wantError                        bool
}

func TestGangChecksTheSavedKeyAgainstWorkerAffinity(t *testing.T) {
	const rack = "topology.example.com/rack"
	const row = "topology.example.com/row"
	cases := []workerAffinityCase{
		{name: "cleared key beside a separate worker rule", workerKey: row},
		{name: "worker rule on the saved key", workerKey: rack, requested: row, want: rack},
		{name: "unproven replacement key", workerKey: row, requested: "topology.example.com/zone", wantError: true},
	}
	for _, groups := range []bool{true, false} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("PodGroups=%t/%s", groups, tc.name), func(t *testing.T) {
				checkWorkerAffinityKey(t, groups, rack, tc)
			})
		}
	}
}

func checkWorkerAffinityKey(t *testing.T, groups bool, saved string, tc workerAffinityCase) {
	t.Helper()
	owner := newOwner("team-a", "model")
	component := workloadtypes.ComponentEngine
	name := query.PodGroupName(owner.GetName(), component, 0)
	leader := topologyLeaderPod(owner.GetNamespace(), owner.GetName(), component, 0, name)
	worker := topologyWorkerPod(owner.GetNamespace(), owner.GetName(), component, 0, name, tc.workerKey)
	leader.Labels[query.LabelRevisionHash] = "first"
	worker.Labels[query.LabelRevisionHash] = "first"
	terms := worker.Spec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	terms[0].LabelSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "example"}}
	input, _ := inputWithConditionStore(owner, true, 1, groups, "")
	revision := query.ControllerRevisionName(owner.GetName(), component, "first")
	input.ObservedState.TopologyKeyByRevision = map[string]string{revision: saved}
	plan := planFor(component, []int32{0}, true, 1, 0)
	plan.TopologyKey = tc.requested
	plan.InstanceTopologyKeys = map[int32]string{0: saved}
	objects := []client.Object{owner, leader, worker}
	if groups {
		objects = append(objects, &schedulingv1alpha1.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: owner.GetNamespace()},
			Spec:       schedulingv1alpha1.PodGroupSpec{MinMember: 2},
		})
	}
	deps := workloadtypes.Deps{Client: newGangClient(t, objects...)}
	keys, err := EnsurePodGroupsWithState(t.Context(), deps, input, plan, PodGroupReconcileState{})
	if tc.wantError {
		if err == nil || !strings.Contains(err.Error(), "cannot prove active topology") {
			t.Fatalf("a worker rule on %q cannot confirm %q or %q, got keys %v and error %v", tc.workerKey, saved, tc.requested, keys, err)
		}
		return
	}
	if got, found := keys[0]; err != nil || !found || got != tc.want {
		t.Fatalf("gang key = %q, present %t, error %v, want %q", got, found, err, tc.want)
	}
	if groups {
		pg := &schedulingv1alpha1.PodGroup{}
		if err := deps.Client.Get(t.Context(), client.ObjectKey{Namespace: owner.GetNamespace(), Name: name}, pg); err != nil {
			t.Fatal(err)
		}
		if got, set := pg.Annotations[query.AnnotationTopologyKey]; got != tc.want || set != (tc.want != "") {
			t.Fatalf("PodGroup key = %q, present %t, want %q", got, set, tc.want)
		}
	}
}

func TestGangKeepsItsPlacementWithAWorkerRuleOnTheSameRack(t *testing.T) {
	const rack = "topology.example.com/rack"
	for _, groups := range []bool{false, true} {
		for _, firstKey := range []string{"", rack, "topology.example.com/row"} {
			t.Run(fmt.Sprintf("PodGroups=%t/firstKey=%q", groups, firstKey), func(t *testing.T) {
				checkGangAfterKeyClear(t, groups, rack, firstKey, false)
			})
		}
	}
	for _, groups := range []bool{false, true} {
		for _, firstKey := range []string{"", "topology.example.com/row"} {
			t.Run(fmt.Sprintf("older pods/PodGroups=%t/firstKey=%q", groups, firstKey), func(t *testing.T) {
				checkGangAfterKeyClear(t, groups, rack, firstKey, true)
			})
		}
	}
}

func checkGangAfterKeyClear(t *testing.T, groups bool, rack, firstKey string, olderPods bool) {
	t.Helper()
	owner := newOwner("team-a", "model")
	input, _ := inputWithConditionStore(owner, true, 1, groups, "")
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, 1, 0)
	revision := query.ControllerRevisionName(owner.GetName(), plan.Component, "first")
	input.ObservedState.TopologyKeyByRevision = map[string]string{revision: rack}
	plan.InstanceTopologyKeys = map[int32]string{0: rack}
	plan.TopologyKey = firstKey
	deps := workloadtypes.Deps{Client: newGangClient(t, owner)}
	for pass := 1; pass <= 2; pass++ {
		keys, err := EnsurePodGroupsWithState(t.Context(), deps, input, plan, PodGroupReconcileState{})
		if olderPods && !groups && pass == 2 && firstKey != "" {
			if err == nil || !strings.Contains(err.Error(), "cannot prove active topology") {
				t.Fatalf("two possible keys for a worker without a placement record: keys %v, error %v", keys, err)
			}
			return
		}
		if key, found := keys[0]; err != nil || !found || key != firstKey {
			t.Fatalf("pass %d: key %q, present %t, error %v, want %q", pass, key, found, err, firstKey)
		}
		if groups {
			pg := &schedulingv1alpha1.PodGroup{}
			name := query.PodGroupName(owner.GetName(), plan.Component, 0)
			if err := deps.Client.Get(t.Context(), client.ObjectKey{Namespace: owner.GetNamespace(), Name: name}, pg); err != nil {
				t.Fatal(err)
			}
			if key, set := pg.Annotations[query.AnnotationTopologyKey]; key != firstKey || set != (firstKey != "") {
				t.Fatalf("pass %d: PodGroup key %q, present %t, want %q", pass, key, set, firstKey)
			}
		}
		if pass == 1 {
			renderPlan := plan
			renderPlan.InstanceTopologyKeys = keys
			createGangWithWorkerRackRule(t, deps.Client, input, renderPlan, rack, olderPods)
			if firstKey == rack {
				plan.TopologyKey = ""
			}
		}
	}
}

func createGangWithWorkerRackRule(t *testing.T, c client.Client, input workloadtypes.ReconcileInput, plan workloadtypes.ComponentPlan, rack string, olderPods bool) {
	t.Helper()
	instance := plan.Instances[0]
	for _, runner := range instance.Runners {
		spec := input.DesiredSpec.PodSpec.DeepCopy()
		if runner.Name == workloadtypes.RunnerWorker {
			spec = input.DesiredSpec.WorkerPodSpec.DeepCopy()
			spec.Affinity = &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
					TopologyKey:   rack,
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "example"}},
				}},
			}}
			if key := plan.TopologyKey; key != "" && key != rack {
				affinity := spec.Affinity.PodAffinity
				term := affinity.RequiredDuringSchedulingIgnoredDuringExecution[0]
				term.TopologyKey = key
				affinity.RequiredDuringSchedulingIgnoredDuringExecution = append(affinity.RequiredDuringSchedulingIgnoredDuringExecution, term)
			}
		}
		pod, err := ops.RenderWithRevision(input.OwnerObject, input.OwnerGVK, input.Key, spec, nil,
			plan, instance, query.PodSetHostnames{}, runner, 0, "first", nil)
		if err != nil {
			t.Fatal(err)
		}
		if olderPods {
			delete(pod.Annotations, query.AnnotationGangPlacementKey)
		}
		if err := c.Create(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
	}
}

// A live read checks whether the API server still serves PodGroups.

// The PodGroup API can be removed from a cluster while the manager runs.
// The manager discovered the API at its start and the cache keeps
// answering, so only a read of the apiserver shows the API gone. These
// tests hold what the pass and the surge callback do when that read is the
// one before a write: nothing is written, the Component says gang
// scheduling is unavailable, and every gang keeps the key its pods carry.

// noPodGroupAPI is the apiserver's answer to a PodGroup list or write once
// the API is removed.
func noPodGroupAPI() error {
	return &apimeta.NoKindMatchError{GroupKind: schema.GroupKind{Group: "scheduling.x-k8s.io", Kind: "PodGroup"}}
}

// newTwoReadersWithoutThePodGroupAPI is a Component whose PodGroup API was
// removed after its pods were created: the cache has shown the groups
// deleted and holds none, and the apiserver refuses every PodGroup list
// and write.
func newTwoReadersWithoutThePodGroupAPI(t *testing.T, pods []client.Object) *twoReaders {
	t.Helper()
	return newTwoReadersWith(t, pods, pods,
		[]fakeclient.Option{fakeclient.FailingWrites(fakeclient.EveryCall, noPodGroupAPI()).OnKind(&schedulingv1alpha1.PodGroup{})},
		[]fakeclient.Option{fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, noPodGroupAPI()).OnKind(&schedulingv1alpha1.PodGroupList{})})
}

// TestEnsurePodGroups_TheAPIRemovedIsFoundOnTheLiveReadAndTheGangKeepsItsPodsKey:
// the PodGroup API is removed under a gang whose pods are running. The
// cache shows the gang's name free, so the pass asks the apiserver before
// it writes, and the apiserver answers that there is no PodGroup API. The
// pass creates no group, writes GangSchedulingUnavailable=True, and the
// gang keeps the key its pods carry.
//
// Cells: instance/Create/CreatePods/api.notFound/before
func TestEnsurePodGroups_TheAPIRemovedIsFoundOnTheLiveReadAndTheGangKeepsItsPodsKey(t *testing.T) {
	r := newTwoReadersWithoutThePodGroupAPI(t, []client.Object{leaderPod(), workerPod(cachedPodsKey)})
	input, plan, conditions := r.planOnKeyRecordingConditions(true, 1, cachedPodsKey)
	topology, err := EnsurePodGroupsWithState(context.Background(), r.deps, input, plan, r.inventory(t, true))
	if err != nil {
		t.Fatalf("EnsurePodGroupsWithState with the PodGroup API removed: %v", err)
	}
	if key := topology[0]; key != cachedPodsKey {
		t.Errorf("topology key %q, want the pods' %q", key, cachedPodsKey)
	}
	assertCondition(t, conditions, metav1.ConditionTrue, string(workloadtypes.ReasonPodGroupCRDNotInstalled))
	r.requireReads(t, 1, 1, 0)
	r.requireGroupReads(t, 1, 1)
}

// TestEnsurePodGroups_ATransientErrorOnTheLiveReadEndsThePassAndLeavesTheCondition:
// the apiserver answers the PodGroup list with a transient failure, not
// with a missing API. The pass ends with that error and writes nothing,
// and the condition keeps saying gang scheduling is available: only a
// missing API takes the pass onto the path without groups.
func TestEnsurePodGroups_ATransientErrorOnTheLiveReadEndsThePassAndLeavesTheCondition(t *testing.T) {
	pods := []client.Object{leaderPod(), workerPod(cachedPodsKey)}
	r := newTwoReadersWith(t, pods, pods, nil,
		[]fakeclient.Option{fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall,
			apierrors.NewServiceUnavailable("the apiserver is busy")).OnKind(&schedulingv1alpha1.PodGroupList{})})
	input, plan, conditions := r.planOnKeyRecordingConditions(true, 1, cachedPodsKey)
	_, err := EnsurePodGroupsWithState(context.Background(), r.deps, input, plan, r.inventory(t, true))
	if err == nil || !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("EnsurePodGroupsWithState under a transient list failure: error %v, want the failure", err)
	}
	assertCondition(t, conditions, metav1.ConditionFalse, string(workloadtypes.ReasonGangSchedulingAvailable))
	r.requireReads(t, 1, 0, 0)
	r.requireGroupReads(t, 1, 1)
}

// TestEnsureSurgePodGroup_TheAPIRemovedIsFoundOnTheLiveReadAndTheSurgeKeepsItsPodsKey:
// a surge Instance's group is written just before its pods, after the
// apiserver's read of the cache's inventory. With the PodGroup API removed
// that read answers no API: the callback writes no group, writes
// GangSchedulingUnavailable=True, and the surge keeps the key its pods
// carry.
//
// Cells: instance/Create/CreatePods/api.notFound/before
func TestEnsureSurgePodGroup_TheAPIRemovedIsFoundOnTheLiveReadAndTheSurgeKeepsItsPodsKey(t *testing.T) {
	r := newTwoReadersWithoutThePodGroupAPI(t, []client.Object{leaderPod(), workerPod(cachedPodsKey)})
	input, plan, conditions := r.planOnKeyRecordingConditions(true, 1, cachedPodsKey)
	key, err := EnsureSurgePodGroupWithState(r.deps, r.inventory(t, true))(context.Background(), input, plan, plan.Instances[0])
	if err != nil {
		t.Fatalf("EnsureSurgePodGroupWithState with the PodGroup API removed: %v", err)
	}
	if key != cachedPodsKey {
		t.Errorf("surge topology key %q, want the pods' %q", key, cachedPodsKey)
	}
	assertCondition(t, conditions, metav1.ConditionTrue, string(workloadtypes.ReasonPodGroupCRDNotInstalled))
	r.requireReads(t, 0, 1, 0)
	r.requireGroupReads(t, 1, 1)
}

// The controller checks live pods when the cache cannot settle a PodGroup update.

// The PodGroup pass reads the owner's PodGroups and the Component's pods
// from the cache and asks the apiserver only when the cached pods cannot
// settle a gang or a group would be written or reset. These tests hold
// where each reader is asked.

const (
	cachedPodsOwner = "fleet"
	cachedPodsKey   = "topology.example.com/rack"
)

// twoReaders is one Component seen through two readers, the cache, which
// may lag and carries the manager's pod and PodGroup indexes, and the
// apiserver, each counting the pod lists and the PodGroup lists it served,
// with the writes made through the cached client.
type twoReaders struct {
	owner            client.Object
	deps             workloadtypes.Deps
	cached, live     client.WithWatch
	cachedLists      *fakeclient.Calls
	liveLists        *fakeclient.Calls
	cachedGroupLists *fakeclient.Calls
	liveGroupLists   *fakeclient.Calls
	writes           *fakeclient.Calls
}

func newTwoReaders(t *testing.T, cachedObjects, liveObjects []client.Object) *twoReaders {
	t.Helper()
	return newTwoReadersWith(t, cachedObjects, liveObjects, nil, nil)
}

// newTwoReadersWith is newTwoReaders with each reader's own options, such
// as a verb it refuses, layered on its store.
func newTwoReadersWith(t *testing.T, cachedObjects, liveObjects []client.Object, cachedOpts, liveOpts []fakeclient.Option) *twoReaders {
	t.Helper()
	owner := newOwner("prod", cachedPodsOwner)
	cachedLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
	liveLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
	cachedGroupLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&schedulingv1alpha1.PodGroupList{})
	liveGroupLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&schedulingv1alpha1.PodGroupList{})
	writes := fakeclient.CountingWrites()
	cached := newGangClientWith(t, append([]fakeclient.Option{cachedLists, cachedGroupLists, writes,
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor)}, cachedOpts...),
		append([]client.Object{owner}, cachedObjects...)...)
	live := newGangClientWith(t, append([]fakeclient.Option{liveLists, liveGroupLists}, liveOpts...),
		append([]client.Object{owner}, liveObjects...)...)
	return &twoReaders{
		owner:            owner,
		deps:             workloadtypes.Deps{Client: cached, APIReader: live},
		cached:           cached,
		live:             live,
		cachedLists:      cachedLists,
		liveLists:        liveLists,
		cachedGroupLists: cachedGroupLists,
		liveGroupLists:   liveGroupLists,
		writes:           writes,
	}
}

// planOnKey is one gang of a leader and workers workers, planned on key,
// with the input the pass records on.
func (r *twoReaders) planOnKey(available bool, workers int32, key string) (workloadtypes.ReconcileInput, workloadtypes.ComponentPlan) {
	input, plan, _ := r.planOnKeyRecordingConditions(available, workers, key)
	return input, plan
}

// planOnKeyRecordingConditions is planOnKey with the store the pass's
// condition writes land in.
func (r *twoReaders) planOnKeyRecordingConditions(available bool, workers int32, key string) (workloadtypes.ReconcileInput, workloadtypes.ComponentPlan, *conditionStore) {
	input, conditions := inputWithConditionStore(r.owner, true, workers, available, "gang-scheduler")
	input.Gangs = workloadtypes.NewGangObservations()
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, workers, 5*time.Minute)
	plan.TopologyKey = key
	return input, plan, conditions
}

// inventory is the owner's PodGroups as the adapter brings them to a pass
// at rest: the cache's picture.
func (r *twoReaders) inventory(t *testing.T, available bool) PodGroupReconcileState {
	t.Helper()
	var state PodGroupReconcileState
	if !available {
		return state
	}
	inventory, err := ObserveCachedPodGroups(context.Background(), r.cached, r.owner)
	if err != nil {
		t.Fatalf("ObserveCachedPodGroups: %v", err)
	}
	state.Inventory = inventory
	return state
}

// pass runs the PodGroup pass over one gang of a leader and workers
// workers, planned on key, with the inventory read from the cache as the
// adapter reads it, and returns the gang's effective topology key.
func (r *twoReaders) pass(t *testing.T, available bool, workers int32, key string) string {
	t.Helper()
	input, plan := r.planOnKey(available, workers, key)
	topology, err := EnsurePodGroupsWithState(context.Background(), r.deps, input, plan, r.inventory(t, available))
	if err != nil {
		t.Fatalf("EnsurePodGroupsWithState: %v", err)
	}
	return topology[0]
}

// requireReads holds which reader served the pods and whether anything
// was written.
func (r *twoReaders) requireReads(t *testing.T, cachedLists, liveLists, writes int) {
	t.Helper()
	if got := r.cachedLists.Count(); got != cachedLists {
		t.Errorf("pod lists served by the cache: got %d, want %d", got, cachedLists)
	}
	if got := r.liveLists.Count(); got != liveLists {
		t.Errorf("pod lists served by the apiserver: got %d, want %d", got, liveLists)
	}
	if got := r.writes.Count(); got != writes {
		t.Errorf("writes: got %d, want %d", got, writes)
	}
}

// requireGroupReads holds which reader served the owner's PodGroups.
func (r *twoReaders) requireGroupReads(t *testing.T, cachedLists, liveLists int) {
	t.Helper()
	if got := r.cachedGroupLists.Count(); got != cachedLists {
		t.Errorf("PodGroup lists served by the cache: got %d, want %d", got, cachedLists)
	}
	if got := r.liveGroupLists.Count(); got != liveLists {
		t.Errorf("PodGroup lists served by the apiserver: got %d, want %d", got, liveLists)
	}
}

// gangGroup is the PodGroup the pass itself writes for one gang of a leader
// and workers workers planned on key.
func gangGroup(t *testing.T, owner client.Object, workers int32, key string) *schedulingv1alpha1.PodGroup {
	t.Helper()
	plan := planFor(workloadtypes.ComponentEngine, []int32{0}, true, workers, 5*time.Minute)
	plan.TopologyKey = key
	group, err := podgroup.BuildPodGroup(owner, testOwnerGVK, owner.GetName(), plan, 0, plan.Instances[0])
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}
	return group
}

func gangPodName() string {
	return query.PodGroupName(cachedPodsOwner, workloadtypes.ComponentEngine, 0)
}

func leaderPod() *corev1.Pod {
	return topologyLeaderPod("prod", cachedPodsOwner, workloadtypes.ComponentEngine, 0, gangPodName())
}

func workerPod(key string) *corev1.Pod {
	return topologyWorkerPod("prod", cachedPodsOwner, workloadtypes.ComponentEngine, 0, gangPodName(), key)
}

// TestEnsurePodGroups_AtRestDecidesOnTheCachedPods: a gang whose pods are
// all in the cache, and whose group matches the plan when the API is
// present, is settled from the cache: the apiserver serves no pod list and
// nothing is written.
func TestEnsurePodGroups_AtRestDecidesOnTheCachedPods(t *testing.T) {
	for _, available := range []bool{true, false} {
		owner := newOwner("prod", cachedPodsOwner)
		objects := []client.Object{leaderPod(), workerPod(cachedPodsKey)}
		if available {
			objects = append(objects, gangGroup(t, owner, 1, cachedPodsKey))
		}
		r := newTwoReaders(t, objects, objects)
		if key := r.pass(t, available, 1, cachedPodsKey); key != cachedPodsKey {
			t.Errorf("available=%v: topology key %q, want %q", available, key, cachedPodsKey)
		}
		r.requireReads(t, 1, 0, 0)
		if available {
			r.requireGroupReads(t, 1, 0)
		}
	}
}

// TestEnsurePodGroups_AGroupThatDriftsIsWrittenFromTheLivePods: a group
// whose member count differs from the plan's is written, and the write is
// decided on the apiserver's pods, as every write is.
func TestEnsurePodGroups_AGroupThatDriftsIsWrittenFromTheLivePods(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	objects := []client.Object{leaderPod(), workerPod(cachedPodsKey), gangGroup(t, owner, 1, cachedPodsKey)}
	r := newTwoReaders(t, objects, objects)
	if key := r.pass(t, true, 2, cachedPodsKey); key != cachedPodsKey {
		t.Errorf("topology key %q, want %q", key, cachedPodsKey)
	}
	r.requireReads(t, 1, 1, 1)
	r.requireGroupReads(t, 1, 1)
	got := &schedulingv1alpha1.PodGroup{}
	if err := r.deps.Client.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: gangPodName()}, got); err != nil {
		t.Fatalf("get the group: %v", err)
	}
	if got.Spec.MinMember != 3 {
		t.Errorf("minMember after the write: got %d, want 3", got.Spec.MinMember)
	}
}

// TestEnsurePodGroups_AGroupRecordingItsKeySettlesAGangTheCacheShowsInPart:
// the cache has not shown the worker yet, but the group records the key the
// gang was created under, so the gang keeps that key with no apiserver read.
func TestEnsurePodGroups_AGroupRecordingItsKeySettlesAGangTheCacheShowsInPart(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	group := gangGroup(t, owner, 1, cachedPodsKey)
	r := newTwoReaders(t,
		[]client.Object{leaderPod(), group},
		[]client.Object{leaderPod(), workerPod(cachedPodsKey), group.DeepCopy()})
	if key := r.pass(t, true, 1, cachedPodsKey); key != cachedPodsKey {
		t.Errorf("topology key %q, want %q", key, cachedPodsKey)
	}
	r.requireReads(t, 1, 0, 0)
	r.requireGroupReads(t, 1, 0)
}

// TestEnsurePodGroups_AGroupWithoutAKeySendsAGangTheCacheShowsInPartLive: a
// group that records no key leans on the pods alone, so a gang the cache
// shows in part is decided on the apiserver's pods, where the worker proves
// the key the group then records.
func TestEnsurePodGroups_AGroupWithoutAKeySendsAGangTheCacheShowsInPartLive(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	group := gangGroup(t, owner, 1, "")
	r := newTwoReaders(t,
		[]client.Object{leaderPod(), group},
		[]client.Object{leaderPod(), workerPod(cachedPodsKey), group.DeepCopy()})
	if key := r.pass(t, true, 1, ""); key != cachedPodsKey {
		t.Errorf("topology key %q, want the pods' %q", key, cachedPodsKey)
	}
	r.requireReads(t, 1, 1, 1)
	r.requireGroupReads(t, 1, 1)
}

// TestEnsurePodGroups_AFailedGroupIsResetOnTheLivePods: a group the gang
// scheduler failed is reset only when no member the kubelet finished with
// remains, and that reading is taken on the apiserver's pods: the cache
// shows the leader running, the apiserver shows it failed, and the reset
// holds.
func TestEnsurePodGroups_AFailedGroupIsResetOnTheLivePods(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	group := gangGroup(t, owner, 1, cachedPodsKey)
	group.Status.Phase = schedulingv1alpha1.PodGroupFailed
	failedLeader := leaderPod()
	failedLeader.Status.Phase = corev1.PodFailed
	r := newTwoReaders(t,
		[]client.Object{leaderPod(), workerPod(cachedPodsKey), group},
		[]client.Object{failedLeader, workerPod(cachedPodsKey), group.DeepCopy()})
	input, plan := r.planOnKey(true, 1, cachedPodsKey)
	state := r.inventory(t, true)
	if _, err := EnsurePodGroupsWithState(context.Background(), r.deps, input, plan, state); err != nil {
		t.Fatalf("EnsurePodGroupsWithState: %v", err)
	}
	r.requireReads(t, 1, 1, 0)
	r.requireGroupReads(t, 1, 1)
	if state.Inventory.DeleteAccepted(gangPodName()) {
		t.Errorf("the group was reset while its failed member still occupies its name")
	}
	if !input.Gangs.BlocksPods(0) {
		t.Errorf("members must stay withheld while the group is failed")
	}
}

// TestEnsurePodGroups_WithoutTheAPIEveryPodCachedSettlesAGangWithNoKey:
// without the PodGroup API a gang with no topology configured, every pod of
// it in the cache and none proving a key, keeps no key, with no apiserver
// read: the apiserver's list could prove no other.
func TestEnsurePodGroups_WithoutTheAPIEveryPodCachedSettlesAGangWithNoKey(t *testing.T) {
	objects := []client.Object{leaderPod(), workerPod("")}
	r := newTwoReaders(t, objects, objects)
	if key := r.pass(t, false, 1, ""); key != "" {
		t.Errorf("topology key %q, want none", key)
	}
	r.requireReads(t, 1, 0, 0)
}

// TestEnsurePodGroups_WithoutTheAPIAGangShortInTheCacheIsReadLive: without
// the PodGroup API nothing but the pods records a gang's key, so a gang the
// cache shows in part is read from the apiserver, whose worker proves it.
func TestEnsurePodGroups_WithoutTheAPIAGangShortInTheCacheIsReadLive(t *testing.T) {
	r := newTwoReaders(t,
		[]client.Object{leaderPod()},
		[]client.Object{leaderPod(), workerPod(cachedPodsKey)})
	if key := r.pass(t, false, 1, ""); key != cachedPodsKey {
		t.Errorf("topology key %q, want the pods' %q", key, cachedPodsKey)
	}
	r.requireReads(t, 1, 1, 0)
}

const cachedPodsNewKey = "topology.example.com/row"

// groupOnTheCachedClient reads the gang's group back through the cached
// client, the one the pass writes through.
func (r *twoReaders) groupOnTheCachedClient(t *testing.T) *schedulingv1alpha1.PodGroup {
	t.Helper()
	group := &schedulingv1alpha1.PodGroup{}
	if err := r.deps.Client.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: gangPodName()}, group); err != nil {
		t.Fatalf("get the group: %v", err)
	}
	return group
}

// TestEnsurePodGroups_EmptyGangUnderAKeyChangeAdvancesOnTheLivePods: the
// operator moved the topology key, which rolls every gang. The gang's old
// pods are gone from the apiserver; the cache still shows them. The gang is
// in a key change, so it is decided on the apiserver's pods: the group
// advances to the new key now, and the engine renders the rebuilt gang on
// it, never on the key the plan left.
func TestEnsurePodGroups_EmptyGangUnderAKeyChangeAdvancesOnTheLivePods(t *testing.T) {
	for _, available := range []bool{true, false} {
		owner := newOwner("prod", cachedPodsOwner)
		stale := []client.Object{leaderPod(), workerPod(cachedPodsKey)}
		var current []client.Object
		if available {
			group := gangGroup(t, owner, 1, cachedPodsKey)
			stale = append(stale, group)
			current = append(current, group.DeepCopy())
		}
		r := newTwoReaders(t, stale, current)
		if key := r.pass(t, available, 1, cachedPodsNewKey); key != cachedPodsNewKey {
			t.Errorf("available=%v: the gang is empty on the apiserver, the pass published %q, want the plan's %q", available, key, cachedPodsNewKey)
		}
		if !available {
			r.requireReads(t, 1, 1, 0)
			continue
		}
		r.requireReads(t, 1, 1, 1)
		r.requireGroupReads(t, 1, 1)
		if key := r.groupOnTheCachedClient(t).Annotations[query.AnnotationTopologyKey]; key != cachedPodsNewKey {
			t.Errorf("the group records %q, want %q once the gang is empty", key, cachedPodsNewKey)
		}
	}
}

// TestEnsurePodGroups_AGangUnderAKeyChangeWithItsPodsStillUpKeepsTheOldKey:
// the key moved but the gang's old pods are still up on both readers, so
// the group must keep recording the key those pods carry; the decision is
// taken on the apiserver's pods all the same, since the key is changing.
func TestEnsurePodGroups_AGangUnderAKeyChangeWithItsPodsStillUpKeepsTheOldKey(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	objects := []client.Object{leaderPod(), workerPod(cachedPodsKey), gangGroup(t, owner, 1, cachedPodsKey)}
	r := newTwoReaders(t, objects, objects)
	if key := r.pass(t, true, 1, cachedPodsNewKey); key != cachedPodsKey {
		t.Errorf("topology key %q, want the pods' %q while they are up", key, cachedPodsKey)
	}
	r.requireReads(t, 1, 1, 0)
	r.requireGroupReads(t, 1, 1)
}

// TestEnsurePodGroups_AGroupDeletedByHandIsRecreatedFromTheLivePods:
// someone deleted the gang's PodGroup and the cache has shown the
// deletion. The name reads free, so the pass reads the owner's groups and
// the pods from the apiserver and creates the group on the key those pods
// prove.
func TestEnsurePodGroups_AGroupDeletedByHandIsRecreatedFromTheLivePods(t *testing.T) {
	objects := []client.Object{leaderPod(), workerPod(cachedPodsKey)}
	r := newTwoReaders(t, objects, objects)
	if key := r.pass(t, true, 1, cachedPodsKey); key != cachedPodsKey {
		t.Errorf("topology key %q, want %q", key, cachedPodsKey)
	}
	r.requireReads(t, 1, 1, 1)
	r.requireGroupReads(t, 1, 1)
}

// TestEnsurePodGroups_AGroupDeletedByHandWhileTheCacheShowsItIsRecreatedOnceTheCacheShowsTheDeletion:
// someone deleted the gang's PodGroup, and the cache still shows it. The
// pass settles on the cache, writes nothing and reads nothing from the
// apiserver; the pass after the cache has caught up reads the apiserver
// and creates the group again.
func TestEnsurePodGroups_AGroupDeletedByHandWhileTheCacheShowsItIsRecreatedOnceTheCacheShowsTheDeletion(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	group := gangGroup(t, owner, 1, cachedPodsKey)
	pods := []client.Object{leaderPod(), workerPod(cachedPodsKey)}
	r := newTwoReaders(t, append([]client.Object{group}, pods...), pods)
	if key := r.pass(t, true, 1, cachedPodsKey); key != cachedPodsKey {
		t.Errorf("topology key %q, want %q", key, cachedPodsKey)
	}
	r.requireReads(t, 1, 0, 0)
	r.requireGroupReads(t, 1, 0)

	if err := r.cached.Delete(context.Background(), group); err != nil {
		t.Fatalf("the cache catches up with the deletion: %v", err)
	}
	if key := r.pass(t, true, 1, cachedPodsKey); key != cachedPodsKey {
		t.Errorf("topology key %q, want %q", key, cachedPodsKey)
	}
	r.requireReads(t, 2, 1, 2)
	r.requireGroupReads(t, 2, 1)
	if err := r.live.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: gangPodName()}, &schedulingv1alpha1.PodGroup{}); err == nil {
		t.Errorf("premise: the create goes through the cached client, so the apiserver stand-in must still lack the group")
	}
	r.groupOnTheCachedClient(t)
}

// TestEnsurePodGroups_AFailedPhaseTheCacheHasNotShownIsResetOnThePassThatShowsIt:
// the gang scheduler failed the group. The cache still shows the group
// scheduling, so the pass settles on it and reads nothing live; the pass
// after the cache shows the failure reads the apiserver and resets the
// group there.
func TestEnsurePodGroups_AFailedPhaseTheCacheHasNotShownIsResetOnThePassThatShowsIt(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	group := gangGroup(t, owner, 1, cachedPodsKey)
	failed := group.DeepCopy()
	failed.Status.Phase = schedulingv1alpha1.PodGroupFailed
	r := newTwoReaders(t,
		[]client.Object{leaderPod(), workerPod(cachedPodsKey), group},
		[]client.Object{leaderPod(), workerPod(cachedPodsKey), failed})
	r.pass(t, true, 1, cachedPodsKey)
	r.requireReads(t, 1, 0, 0)
	r.requireGroupReads(t, 1, 0)

	shown := r.groupOnTheCachedClient(t)
	shown.Status.Phase = schedulingv1alpha1.PodGroupFailed
	if err := r.cached.Update(context.Background(), shown); err != nil {
		t.Fatalf("the cache catches up with the failure: %v", err)
	}
	input, plan := r.planOnKey(true, 1, cachedPodsKey)
	state := r.inventory(t, true)
	if _, err := EnsurePodGroupsWithState(context.Background(), r.deps, input, plan, state); err != nil {
		t.Fatalf("EnsurePodGroupsWithState: %v", err)
	}
	// Two writes: the test's own update of the cached group, and the reset.
	r.requireReads(t, 2, 1, 2)
	r.requireGroupReads(t, 2, 1)
	if !state.Inventory.DeleteAccepted(gangPodName()) {
		t.Errorf("the failed group was not reset on the pass whose cache shows the failure")
	}
}

// TestEnsurePodGroups_ACacheBehindThePassesOwnWriteWritesNothingTwice: the
// cache still shows the group as it was before the last pass wrote it. The
// group reads drifted, so the pass reads the apiserver, finds the write
// there and writes nothing.
func TestEnsurePodGroups_ACacheBehindThePassesOwnWriteWritesNothingTwice(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	pods := []client.Object{leaderPod(), workerPod(cachedPodsKey)}
	r := newTwoReaders(t,
		append([]client.Object{gangGroup(t, owner, 1, cachedPodsKey)}, pods...),
		append([]client.Object{gangGroup(t, owner, 2, cachedPodsKey)}, pods...))
	if key := r.pass(t, true, 2, cachedPodsKey); key != cachedPodsKey {
		t.Errorf("topology key %q, want %q", key, cachedPodsKey)
	}
	r.requireReads(t, 1, 1, 0)
	r.requireGroupReads(t, 1, 1)
}

// TestEnsurePodGroups_AnotherOwnersGroupAtTheNameIsFoundOnTheLiveRead: the
// cache's inventory holds this owner's groups alone, so a name another
// controller's object occupies reads free; the pass reads the apiserver,
// records the collision on the row and writes nothing.
func TestEnsurePodGroups_AnotherOwnersGroupAtTheNameIsFoundOnTheLiveRead(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	otherOwner := newOwner("prod", "other")
	occupied := gangGroup(t, owner, 1, cachedPodsKey)
	occupied.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(otherOwner, testOwnerGVK)}
	pods := []client.Object{leaderPod(), workerPod(cachedPodsKey)}
	r := newTwoReaders(t, append([]client.Object{otherOwner, occupied}, pods...), append([]client.Object{otherOwner, occupied.DeepCopy()}, pods...))
	input, plan := r.planOnKey(true, 1, cachedPodsKey)
	if _, err := EnsurePodGroupsWithState(context.Background(), r.deps, input, plan, r.inventory(t, true)); err != nil {
		t.Fatalf("EnsurePodGroupsWithState: %v", err)
	}
	r.requireReads(t, 1, 1, 0)
	r.requireGroupReads(t, 1, 1)
	if got := input.Gangs.For(0).State; got != workloadtypes.GangStateOwnershipConflict {
		t.Errorf("gang state %q, want %q", got, workloadtypes.GangStateOwnershipConflict)
	}
}

// TestEnsureSurgePodGroup_ACachedInventoryIsReadLiveBeforeTheWrite: the
// surge callback writes, so an inventory the cache served is read from
// the apiserver first: a surge group the cache has not shown yet is found
// there and not created twice.
func TestEnsureSurgePodGroup_ACachedInventoryIsReadLiveBeforeTheWrite(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	group := gangGroup(t, owner, 1, "")
	r := newTwoReaders(t, nil, []client.Object{group})
	input, plan := r.planOnKey(true, 1, "")
	input.AuthoritativePods = &workloadtypes.ComponentPodSnapshot{ByInstance: map[int32][]*corev1.Pod{}}
	state := r.inventory(t, true)
	if _, err := EnsureSurgePodGroupWithState(r.deps, state)(context.Background(), input, plan, plan.Instances[0]); err != nil {
		t.Fatalf("EnsureSurgePodGroupWithState: %v", err)
	}
	r.requireReads(t, 0, 0, 0)
	r.requireGroupReads(t, 1, 1)
	if state.Inventory.Cached() {
		t.Errorf("the surge callback left the inventory on the cache's picture")
	}
}

// TestGangWrite_RefusesAWriteOnTheCachesPicture: a write asked to decide on
// the cache's inventory refuses and names the reason; nothing is created.
func TestGangWrite_RefusesAWriteOnTheCachesPicture(t *testing.T) {
	r := newTwoReaders(t, nil, nil)
	input, plan := r.planOnKey(true, 1, "")
	state := r.inventory(t, true)
	shared := &gangPassShared{deps: r.deps, input: &input, plan: plan, inventory: state.Inventory}
	write := &gangWrite{gangPassShared: shared, inst: &plan.Instances[0], name: gangPodName()}
	if err := write.readName(context.Background()); err != nil {
		t.Fatalf("readName: %v", err)
	}
	if _, err := write.write(context.Background()); !errors.Is(err, ErrInventoryCached) {
		t.Fatalf("write on the cache's picture: got %v, want %v", err, ErrInventoryCached)
	}
	r.requireReads(t, 0, 0, 0)
}

// TestEnsurePodGroups_ASplitGangInTheCacheIsReadLive: the cache shows two
// workers on different keys, which no group can describe; the apiserver
// shows one gang on one key. The pass does not settle on the cache.
func TestEnsurePodGroups_ASplitGangInTheCacheIsReadLive(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	group := gangGroup(t, owner, 2, cachedPodsKey)
	second := func(key string) *corev1.Pod {
		pod := workerPod(key)
		pod.Name = query.PodName(cachedPodsOwner, workloadtypes.ComponentEngine, 0, workloadtypes.RunnerWorker, 1)
		return pod
	}
	r := newTwoReaders(t,
		[]client.Object{leaderPod(), workerPod(cachedPodsKey), second(cachedPodsNewKey), group},
		[]client.Object{leaderPod(), workerPod(cachedPodsKey), second(cachedPodsKey), group.DeepCopy()})
	if key := r.pass(t, true, 2, cachedPodsKey); key != cachedPodsKey {
		t.Errorf("topology key %q, want %q", key, cachedPodsKey)
	}
	r.requireReads(t, 1, 1, 0)
	r.requireGroupReads(t, 1, 1)
}

// TestEnsurePodGroups_APodRebuiltUnderItsNameOnTheGangsKeyNeedsNoRead: a
// member was deleted and rebuilt under its name on the key the group
// records; the cache still shows the old pod. Both readers prove the same
// key, so the pass has nothing to write and reads nothing live.
func TestEnsurePodGroups_APodRebuiltUnderItsNameOnTheGangsKeyNeedsNoRead(t *testing.T) {
	owner := newOwner("prod", cachedPodsOwner)
	group := gangGroup(t, owner, 1, cachedPodsKey)
	rebuilt := workerPod(cachedPodsKey)
	rebuilt.UID = "rebuilt-uid"
	r := newTwoReaders(t,
		[]client.Object{leaderPod(), workerPod(cachedPodsKey), group},
		[]client.Object{leaderPod(), rebuilt, group.DeepCopy()})
	if key := r.pass(t, true, 1, cachedPodsKey); key != cachedPodsKey {
		t.Errorf("topology key %q, want %q", key, cachedPodsKey)
	}
	r.requireReads(t, 1, 0, 0)
	r.requireGroupReads(t, 1, 0)
}

// The inventory lists the owner's PodGroups and records their instance indexes.

var updateGangInventoryReadGoldens = flag.Bool("update-gang-inventory-read", false, "re-record testdata/gang_inventory_read_allocations.json from this run")

// readOwnerGroups is the read every pass of a gang Component makes of the
// owner's PodGroups through the informer cache.
func readOwnerGroups(tb testing.TB, reader client.Reader, owner client.Object) *PodGroupInventory {
	tb.Helper()
	inv, err := ObserveCachedPodGroups(context.Background(), reader, owner)
	if err != nil {
		tb.Fatalf("ObserveCachedPodGroups: %v", err)
	}
	return inv
}

// requireInventoryAtRest holds what the golden cannot express as a count:
// the inventory is the cache's picture, every planned gang's group is in
// it under the gang's name and owned, and its entries are every gang in
// name order, each with its index read.
func (f *podGroupPassFixture) requireInventoryAtRest(tb testing.TB, inv *PodGroupInventory) {
	tb.Helper()
	if !inv.Available() || !inv.Cached() {
		tb.Fatalf("the inventory reads available=%v cached=%v; want the cache's picture of a cluster with the API", inv.Available(), inv.Cached())
	}
	for _, inst := range f.plan.Instances {
		name := f.groupNameOf(inst.Index)
		if group, found := inv.OwnedByName(name); !found || group.Name != name {
			tb.Fatalf("gang %d: its group %s is not owned in the inventory", inst.Index, name)
		}
	}
	entries := inv.OwnedEntries()
	if len(entries) != len(f.plan.Instances) {
		tb.Fatalf("the inventory holds %d owned entries; want one per gang, %d", len(entries), len(f.plan.Instances))
	}
	for i, entry := range entries {
		index, ok := query.PodGroupIndex(entry.Name, f.input.Key.OwnerName, f.plan.Component)
		if !ok || !entry.IndexKnown || entry.Index != index {
			tb.Fatalf("entry %s reads index %d (known %v); want %d", entry.Name, entry.Index, entry.IndexKnown, index)
		}
		if i > 0 && entries[i-1].Name >= entry.Name {
			tb.Fatalf("entries %s and %s are not in name order", entries[i-1].Name, entry.Name)
		}
	}
}

// TestGangInventoryReadAtRestStaysWithinBudget holds the read of the
// owner's PodGroups to its golden: per shape, the allocations and the
// bytes of reading every gang's group from the cache into the inventory,
// the groups served uncopied so the count is the read's own; beside the
// golden, one list per read, every gang's group owned under its name, and
// the entries in name order with their indexes read.
func TestGangInventoryReadAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "gang_inventory_read_allocations.json"), *updateGangInventoryReadGoldens)
	defer golden.Close()
	for _, shape := range podGroupPassShapes() {
		f := newPodGroupPassFixture(t, shape, true)
		stored := &storedGroups{groups: f.cached.groups}
		read := func() { readOwnerGroups(t, stored, f.input.OwnerObject) }
		golden.Check(shape.name+"/inventory-read/allocations", read)
		golden.CheckBytes(shape.name+"/inventory-read/bytes", read)
		before := stored.lists
		f.requireInventoryAtRest(t, readOwnerGroups(t, stored, f.input.OwnerObject))
		if lists := stored.lists - before; lists != 1 {
			t.Fatalf("%s: one read listed the groups %d times; want once", shape.name, lists)
		}
	}
}

// BenchmarkGangInventoryRead is the wall time and the allocations of
// reading the owner's PodGroups from the cache, the groups served
// uncopied.
func BenchmarkGangInventoryRead(b *testing.B) {
	for _, shape := range podGroupPassShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newPodGroupPassFixture(b, shape, true)
			stored := &storedGroups{groups: f.cached.groups}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				readOwnerGroups(b, stored, f.input.OwnerObject)
			}
		})
	}
}

// inventoryReadCase is one picture of the groups a reader lists for an
// owner and what the inventory holds after reading it.
type inventoryReadCase struct {
	name string
	// groups are the objects the reader serves, in the order it serves
	// them; listErr is the error it answers instead.
	groups  func(t *testing.T, owner, other client.Object) []schedulingv1alpha1.PodGroup
	listErr error
	// wantOwned are the owned entries' names in the order the inventory
	// keeps them; wantIndexUnknown those of them whose index is not read.
	wantOwned        []string
	wantIndexUnknown []string
	// wantByName are the names found by name, owned or not.
	wantByName      []string
	wantUnavailable bool
}

// ownedGroups builds the owner's group of each index with the labels the
// pass writes.
func ownedGroups(t *testing.T, owner client.Object, indexes ...int32) []schedulingv1alpha1.PodGroup {
	t.Helper()
	groups := make([]schedulingv1alpha1.PodGroup, 0, len(indexes))
	for _, index := range indexes {
		groups = append(groups, *inventoryPodGroup(t, owner, owner.GetName(), index))
	}
	return groups
}

// groupNames are the owner's group names of the indexes, in that order.
func groupNames(owner client.Object, indexes ...int32) []string {
	names := make([]string, 0, len(indexes))
	for _, index := range indexes {
		names = append(names, query.PodGroupName(owner.GetName(), "engine", index))
	}
	return names
}

// inventoryOrderCases are the pictures of the list's order and length: the
// entries are kept in name order whatever order the list had, and a list
// with nothing, or no list at all, leaves an inventory holding nothing.
func inventoryOrderCases(owner client.Object) []inventoryReadCase {
	return []inventoryReadCase{
		{name: "no group listed",
			groups: func(*testing.T, client.Object, client.Object) []schedulingv1alpha1.PodGroup { return nil }},
		{name: "the API gone",
			groups:          func(*testing.T, client.Object, client.Object) []schedulingv1alpha1.PodGroup { return nil },
			listErr:         noPodGroupKind(),
			wantUnavailable: true},
		{name: "groups listed in index order are kept in name order",
			groups: func(t *testing.T, owner, _ client.Object) []schedulingv1alpha1.PodGroup {
				return ownedGroups(t, owner, 1, 2, 10)
			},
			wantOwned:  groupNames(owner, 1, 10, 2),
			wantByName: groupNames(owner, 1, 10, 2)},
		{name: "groups listed in reverse name order",
			groups: func(t *testing.T, owner, _ client.Object) []schedulingv1alpha1.PodGroup {
				return ownedGroups(t, owner, 2, 10, 1)
			},
			wantOwned:  groupNames(owner, 1, 10, 2),
			wantByName: groupNames(owner, 1, 10, 2)},
	}
}

// inventoryOwnerCases are the pictures of who owns a listed group: another
// owner's group at one of this owner's names and a group with no
// controller are found by name and owned by nobody.
func inventoryOwnerCases(owner client.Object) []inventoryReadCase {
	return []inventoryReadCase{
		{name: "another owner's group at one of our names",
			groups: func(t *testing.T, owner, other client.Object) []schedulingv1alpha1.PodGroup {
				return append(ownedGroups(t, owner, 7), *inventoryPodGroup(t, other, owner.GetName(), 8))
			},
			wantOwned:  groupNames(owner, 7),
			wantByName: groupNames(owner, 7, 8)},
		{name: "a group with no controller reference",
			groups: func(t *testing.T, owner, _ client.Object) []schedulingv1alpha1.PodGroup {
				groups := ownedGroups(t, owner, 7, 8)
				groups[1].OwnerReferences = nil
				return groups
			},
			wantOwned:  groupNames(owner, 7),
			wantByName: groupNames(owner, 7, 8)},
	}
}

// inventoryIndexCases are the pictures of the index label: a group with no
// label, a label that is not a number and a negative one are owned and
// kept in name order with their index unread.
func inventoryIndexCases(owner client.Object) []inventoryReadCase {
	relabelled := func(label string, set bool) func(t *testing.T, owner, _ client.Object) []schedulingv1alpha1.PodGroup {
		return func(t *testing.T, owner, _ client.Object) []schedulingv1alpha1.PodGroup {
			groups := ownedGroups(t, owner, 3, 4, 5)
			if set {
				groups[1].Labels[query.LabelInstanceIdx] = label
			} else {
				delete(groups[1].Labels, query.LabelInstanceIdx)
			}
			return groups
		}
	}
	return []inventoryReadCase{
		{name: "a group with no index label", groups: relabelled("", false),
			wantOwned: groupNames(owner, 3, 4, 5), wantIndexUnknown: groupNames(owner, 4), wantByName: groupNames(owner, 3, 4, 5)},
		{name: "a group whose index label is not a number", groups: relabelled("x", true),
			wantOwned: groupNames(owner, 3, 4, 5), wantIndexUnknown: groupNames(owner, 4), wantByName: groupNames(owner, 3, 4, 5)},
		{name: "a group whose index label is negative", groups: relabelled("-1", true),
			wantOwned: groupNames(owner, 3, 4, 5), wantIndexUnknown: groupNames(owner, 4), wantByName: groupNames(owner, 3, 4, 5)},
	}
}

// requireInventory holds the inventory to a picture's expectations.
func requireInventory(t *testing.T, inv *PodGroupInventory, tc inventoryReadCase) {
	t.Helper()
	if inv.Available() == tc.wantUnavailable {
		t.Fatalf("available=%v, want %v", inv.Available(), !tc.wantUnavailable)
	}
	var owned, unknown []string
	for _, entry := range inv.OwnedEntries() {
		owned = append(owned, entry.Name)
		if !entry.IndexKnown {
			unknown = append(unknown, entry.Name)
		}
		if index, ok := query.PodGroupIndex(entry.Name, "llama", "engine"); entry.IndexKnown && (!ok || index != entry.Index) {
			t.Fatalf("entry %s reads index %d; want the index its name spells", entry.Name, entry.Index)
		}
	}
	if !slices.Equal(owned, tc.wantOwned) || !slices.Equal(unknown, tc.wantIndexUnknown) {
		t.Fatalf("owned entries %v (index unread on %v), want %v (%v)", owned, unknown, tc.wantOwned, tc.wantIndexUnknown)
	}
	for _, name := range tc.wantByName {
		if group, found := inv.ByName(name); !found || group.Name != name {
			t.Fatalf("%s is not found by name", name)
		}
		if _, found := inv.OwnedByName(name); found != slices.Contains(tc.wantOwned, name) {
			t.Fatalf("%s owned=%v, want %v", name, found, !found)
		}
	}
	if _, found := inv.ByName(query.PodGroupName("llama", "engine", 999)); found {
		t.Fatalf("a name nobody listed is found")
	}
}

// TestPodGroupInventoryRead_OnEveryPicture holds, for each picture of the
// groups a reader lists, what the inventory holds: which names are found,
// which are owned, the owned entries in name order with the index each
// reads, and whether the API answered; and that a group written after a
// read is found by name whatever the read answered.
func TestPodGroupInventoryRead_OnEveryPicture(t *testing.T) {
	owner, other := newOwner("prod", "llama"), newOwner("prod", "other")
	cases := slices.Concat(inventoryOrderCases(owner), inventoryOwnerCases(owner), inventoryIndexCases(owner))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stored := &storedGroups{groups: tc.groups(t, owner, other), err: tc.listErr}
			inv := readOwnerGroups(t, stored, owner)
			requireInventory(t, inv, tc)
			written := inventoryPodGroup(t, owner, owner.GetName(), 20)
			inv.recordReconciled(written)
			if _, found := inv.OwnedByName(written.Name); !found {
				t.Fatalf("a group written after the read is not found under its name")
			}
			if len(inv.OwnedEntries()) != len(tc.wantOwned) {
				t.Fatalf("a group written after the read joined the owned entries")
			}
		})
	}
}

// TestPodGroupInventoryRead_ASecondReadReplacesTheFirst: an inventory read
// from the cache and then from the apiserver holds the apiserver's groups
// alone, in name order, and is the apiserver's picture.
// secondReadCase is the apiserver's answer to a live read after the cache
// answered, and what the inventory holds once it is read.
type secondReadCase struct {
	name          string
	first, second *storedGroups
	wantNames     []string
	wantAvailable bool
	wantErr       bool
}

func secondReadCases(t *testing.T, owner client.Object) []secondReadCase {
	cached := func() *storedGroups { return &storedGroups{groups: ownedGroups(t, owner, 1, 2)} }
	return []secondReadCase{
		{name: "the apiserver lists one group the cache had and one it had not", first: cached(),
			second: &storedGroups{groups: ownedGroups(t, owner, 3, 2)}, wantNames: groupNames(owner, 2, 3), wantAvailable: true},
		{name: "the apiserver lists no group", first: cached(), second: &storedGroups{}, wantAvailable: true},
		{name: "the apiserver no longer serves the kind", first: cached(), second: &storedGroups{err: noPodGroupKind()}},
		{name: "the list fails", first: cached(), second: &storedGroups{err: errors.New("the list failed")},
			wantAvailable: true, wantErr: true},
		{name: "the cache had no kind and the apiserver lists two groups", first: &storedGroups{err: noPodGroupKind()},
			second: &storedGroups{groups: ownedGroups(t, owner, 3, 2)}, wantNames: groupNames(owner, 2, 3), wantAvailable: true},
	}
}

func TestPodGroupInventoryRead_ASecondReadReplacesTheFirst(t *testing.T) {
	owner := newOwner("prod", "llama")
	for _, tc := range secondReadCases(t, owner) {
		t.Run(tc.name, func(t *testing.T) {
			inv := readOwnerGroups(t, tc.first, owner)
			err := inv.ReadLive(context.Background(), tc.second)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ReadLive: %v, want an error %v", err, tc.wantErr)
			}
			var names []string
			for _, entry := range inv.OwnedEntries() {
				names = append(names, entry.Name)
			}
			if !slices.Equal(names, tc.wantNames) || inv.Available() != tc.wantAvailable {
				t.Fatalf("after the second read the inventory holds %v (available %v); want %v (available %v)",
					names, inv.Available(), tc.wantNames, tc.wantAvailable)
			}
			if inv.Cached() != tc.wantErr {
				t.Fatalf("cached %v after the second read; want the apiserver's picture unless the read failed", inv.Cached())
			}
			if _, found := inv.ByName(groupNames(owner, 1)[0]); found {
				t.Fatalf("a group the apiserver no longer lists is still found")
			}
			if !slices.IsSorted(names) {
				t.Fatalf("the entries %v are not in name order", names)
			}
		})
	}
}

// Cached pods show which placement key a gang uses.

var updateGangKeyProofGoldens = flag.Bool("update-gang-key-proof", false, "re-record testdata/gang_key_proof_allocations.json from this run")

// keyProofPass is a pass without the PodGroup API over the cache's pods,
// at the point where it decides the gangs: the Component's pods grouped
// under the PodGroup name each carries, and every gang's write built over
// them, so what runs after it is the proof of each gang's key alone.
func (f *podGroupPassFixture) keyProofPass(tb testing.TB) *podGroupPass {
	tb.Helper()
	pass := newPodGroupPass(f.deps, &f.input, f.plan, f.state.Inventory)
	pods, err := pass.listPodsCached(context.Background())
	if err != nil {
		tb.Fatalf("listPodsCached: %v", err)
	}
	pass.groupPods(pods)
	for _, inst := range pass.gangs {
		pass.writeOf(inst)
	}
	return pass
}

// keyProofReading is one of the three readings a pass without the PodGroup
// API makes of a gang's cached pods, run over every gang of the Component.
type keyProofReading struct {
	name string
	run  func()
}

// keyProofReadings are, in the order the pass makes them: the proof of the
// key the gang's pods carry, the decision that the cached pods settle the
// gang (gangDecidedOnCache), and the key the pass publishes for it
// (topologyWithoutGroups). Each is held to the Component's key at rest.
func keyProofReadings(tb testing.TB, pass *podGroupPass) []keyProofReading {
	tb.Helper()
	ctx := context.Background()
	return []keyProofReading{
		{name: "proof", run: func() {
			for _, inst := range pass.gangs {
				key, proven, err := podgroup.TopologyKeyProvenByPods(pass.input.Key.OwnerName, pass.plan.Component, inst.Index, pass.writeOf(inst).pods)
				if err != nil || !proven || key != podGroupPassTopologyKey {
					tb.Fatalf("gang %d: proof key=%q proven=%t err=%v, want the pods' %q", inst.Index, key, proven, err, podGroupPassTopologyKey)
				}
			}
		}},
		{name: "decision", run: func() {
			for _, inst := range pass.gangs {
				if !pass.gangDecidedOnCache(ctx, inst, false) {
					tb.Fatalf("gang %d at rest is not settled by its cached pods", inst.Index)
				}
			}
		}},
		{name: "published-keys", run: func() {
			topology, err := pass.topologyWithoutGroups()
			if err != nil {
				tb.Fatalf("topologyWithoutGroups: %v", err)
			}
			for _, inst := range pass.gangs {
				if key := topology[inst.Index]; key != podGroupPassTopologyKey {
					tb.Fatalf("gang %d: published %q, want the pods' %q", inst.Index, key, podGroupPassTopologyKey)
				}
			}
		}},
	}
}

// TestGangKeyProofAtRestStaysWithinBudget holds the cost of proving every
// gang's key at rest without the PodGroup API to its golden: per shape, the
// allocations and the bytes of the proof over every gang's cached pods, of
// the decision that those pods settle the gang, and of the keys the pass
// publishes; beside the golden, every gang on its pods' key and no write.
func TestGangKeyProofAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "gang_key_proof_allocations.json"), *updateGangKeyProofGoldens)
	defer golden.Close()
	for _, shape := range podGroupPassShapes() {
		f := newPodGroupPassFixture(t, shape, false)
		pass := f.keyProofPass(t)
		for _, reading := range keyProofReadings(t, pass) {
			golden.Check(shape.name+"/"+reading.name+"/allocations", reading.run)
			golden.CheckBytes(shape.name+"/"+reading.name+"/bytes", reading.run)
		}
		if n := f.writes.Count(); n != 0 {
			t.Fatalf("%s: the proofs wrote %d times; want none", shape.name, n)
		}
	}
}

// cachedWorker is the gang's worker of one ordinal as the cache holds it,
// for a case to change.
func (f *podGroupPassFixture) cachedWorker(tb testing.TB, index int32, ordinal int) *corev1.Pod {
	tb.Helper()
	name := query.PodGroupName(f.input.Key.OwnerName, f.plan.Component, index)
	for i := range f.cached.pods {
		pod := &f.cached.pods[i]
		if pod.Labels[query.LabelPodGroup] == name && pod.Labels[query.LabelRunner] == workloadtypes.RunnerWorker &&
			pod.Labels[query.LabelPodOrdinal] == strconv.Itoa(ordinal) {
			return pod
		}
	}
	tb.Fatalf("gang %d has no worker %d in the cache", index, ordinal)
	return nil
}

// removeCachedWorker takes one worker of the gang out of the cache.
func (f *podGroupPassFixture) removeCachedWorker(tb testing.TB, index int32, ordinal int) {
	tb.Helper()
	gone := f.cachedWorker(tb, index, ordinal).Name
	for i := range f.cached.pods {
		if f.cached.pods[i].Name == gone {
			f.cached.pods = append(f.cached.pods[:i], f.cached.pods[i+1:]...)
			return
		}
	}
}

// keyProofCase is one picture of a gang's cached pods without the PodGroup
// API and what the pass decides on it: whether the cached pods settle the
// gang, so the apiserver is not read, and the key the pass publishes for
// the gang from those pods, or the error that holds its members.
type keyProofCase struct {
	name    string
	change  func(t *testing.T, f *podGroupPassFixture)
	settled bool
	key     string
	wantErr string
}

// keyProofCases are the pictures. Without the API nothing but the pods
// records a gang's key: the cached pods settle the gang when they prove the
// plan's key, or when the plan asks for none and every pod is among them
// proving none; a gang short of the workers that would prove its key, one
// whose pods prove a key the plan has left, and workers on two keys are
// read from the apiserver.
func keyProofCases() []keyProofCase {
	const otherKey = "topology.example.com/zone"
	return []keyProofCase{
		{name: "every pod cached, the workers following the leader on the plan's key", change: func(*testing.T, *podGroupPassFixture) {},
			settled: true, key: podGroupPassTopologyKey},
		{name: "a worker missing from the cache, the other following the leader on the plan's key", change: func(t *testing.T, f *podGroupPassFixture) {
			f.removeCachedWorker(t, decisionGang, 1)
		}, settled: true, key: podGroupPassTopologyKey},
		{name: "the same worker twice in the cache", change: func(t *testing.T, f *podGroupPassFixture) {
			f.cached.pods = append(f.cached.pods, *f.cachedWorker(t, decisionGang, 0))
		}, settled: true, key: podGroupPassTopologyKey},
		{name: "a worker with no node yet", change: func(t *testing.T, f *podGroupPassFixture) {
			f.cachedWorker(t, decisionGang, 0).Spec.NodeName = ""
		}, settled: true, key: podGroupPassTopologyKey},
		{name: "every pod cached under no key, no worker following the leader", change: func(t *testing.T, f *podGroupPassFixture) {
			f.plan.TopologyKey = ""
			for ordinal := range 2 {
				f.cachedWorker(t, decisionGang, ordinal).Spec.Affinity = nil
			}
		}, settled: true, key: ""},
		{name: "the workers following the leader on a key the plan has left", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.plan.TopologyKey = otherKey
		}, settled: false, key: podGroupPassTopologyKey},
		{name: "every pod cached under no key, the workers following the leader on a key", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.plan.TopologyKey = ""
		}, settled: false, key: podGroupPassTopologyKey},
		{name: "a leader alone under the plan's key", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.removeGangPods(decisionGang, true)
		}, settled: false, wantErr: "cannot prove active topology"},
		{name: "a leader alone under no key", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.plan.TopologyKey = ""
			f.removeGangPods(decisionGang, true)
		}, settled: false, key: ""},
		{name: "an empty gang under the plan's key", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.removeGangPods(decisionGang, false)
		}, settled: false, key: podGroupPassTopologyKey},
		{name: "an empty gang under no key", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.plan.TopologyKey = ""
			f.removeGangPods(decisionGang, false)
		}, settled: false, key: ""},
		{name: "the first worker on another key", change: func(t *testing.T, f *podGroupPassFixture) {
			f.setWorkerTermKey(t, decisionGang, 0, otherKey)
		}, settled: false, wantErr: "conflicting live topology keys"},
		{name: "the last worker on another key", change: func(t *testing.T, f *podGroupPassFixture) {
			f.setWorkerTermKey(t, decisionGang, 1, otherKey)
		}, settled: false, wantErr: "conflicting live topology keys"},
		{name: "a worker whose term follows another Instance's leader", change: func(t *testing.T, f *podGroupPassFixture) {
			term := &f.cachedWorker(t, decisionGang, 1).Spec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0]
			term.LabelSelector.MatchLabels[query.LabelInstanceIdx] = "7"
		}, settled: true, key: podGroupPassTopologyKey},
		{name: "both workers' terms following another Instance's leader", change: func(t *testing.T, f *podGroupPassFixture) {
			for ordinal := range 2 {
				term := &f.cachedWorker(t, decisionGang, ordinal).Spec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0]
				term.LabelSelector.MatchLabels[query.LabelInstanceIdx] = "7"
			}
		}, settled: false, wantErr: "cannot prove active topology"},
	}
}

// TestGangDecisionWithoutTheAPI_OnTheCachesPicture holds, for each picture
// of a gang's cached pods without the PodGroup API, whether the pass
// settles the gang on them and the key it publishes from them.
func TestGangDecisionWithoutTheAPI_OnTheCachesPicture(t *testing.T) {
	for _, tc := range keyProofCases() {
		t.Run(tc.name, func(t *testing.T) {
			f := newPodGroupPassFixture(t, decisionShape, false)
			tc.change(t, f)
			pass := f.keyProofPass(t)
			var gang *workloadtypes.InstancePlan
			for _, inst := range pass.gangs {
				if inst.Index == decisionGang {
					gang = inst
				}
			}
			if gang == nil {
				t.Fatalf("gang %d is not planned", decisionGang)
			}
			if settled := pass.gangDecidedOnCache(context.Background(), gang, false); settled != tc.settled {
				t.Fatalf("settled on the cached pods: %t, want %t", settled, tc.settled)
			}
			key, err := pass.writeOf(gang).topologyFromPods()
			switch {
			case tc.wantErr != "":
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("published key %q, %v; want an error saying %q", key, err, tc.wantErr)
				}
			case err != nil:
				t.Fatalf("published key: %v, want none", err)
			case key != tc.key:
				t.Fatalf("published key %q, want %q", key, tc.key)
			}
			if n := f.writes.Count(); n != 0 {
				t.Fatalf("the decision wrote %d times; want none", n)
			}
		})
	}
}

// A pass matches each planned gang with its pods.

var updateGangPassRecordsGoldens = flag.Bool("update-gang-pass-records", false, "re-record testdata/gang_pass_records_allocations.json from this run")

// cachedPodList is the Component's pods as the cache lists them for a
// pass, before the pass groups them.
func (f *podGroupPassFixture) cachedPodList(tb testing.TB) []*corev1.Pod {
	tb.Helper()
	pods, err := query.ListOMENativePodsByName(context.Background(), f.deps.Client, f.input.Key.Namespace,
		f.input.Key.OwnerName, f.plan.Component, true)
	if err != nil {
		tb.Fatalf("list the Component's pods: %v", err)
	}
	return pods
}

// buildRecords is the pass's own work per gang over one listed pod list:
// the pods grouped under the PodGroup name each carries, and the write
// record of every planned gang over them, carrying the gang's name and
// its pods.
func (p *podGroupPass) buildRecords(pods []*corev1.Pod) {
	p.groupPods(pods)
	for _, inst := range p.gangs {
		p.writeOf(inst)
	}
}

// gangRecord is what one planned gang's write record carries: the gang's
// PodGroup name and the names of its pods, in the order the list had them.
type gangRecord struct {
	name string
	pods []string
}

// recordOf reads one planned gang's write record.
func (p *podGroupPass) recordOf(inst *workloadtypes.InstancePlan) gangRecord {
	write := p.writeOf(inst)
	rec := gangRecord{name: write.name}
	for _, pod := range write.pods {
		rec.pods = append(rec.pods, pod.Name)
	}
	return rec
}

// podsNamed are the names of the pods of the list that carry the PodGroup
// name, in list order.
func podsNamed(pods []*corev1.Pod, name string) []string {
	var names []string
	for _, pod := range pods {
		if pod != nil && pod.Labels[query.LabelPodGroup] == name {
			names = append(names, pod.Name)
		}
	}
	return names
}

// requireRecord holds one gang's record to what it must carry, and that
// the pass hands out one record per gang however often it is asked.
func requireRecord(tb testing.TB, pass *podGroupPass, inst *workloadtypes.InstancePlan, want gangRecord) {
	tb.Helper()
	got := pass.recordOf(inst)
	if got.name != want.name || !slices.Equal(got.pods, want.pods) {
		tb.Fatalf("gang %d: record name %q pods %v, want name %q pods %v", inst.Index, got.name, got.pods, want.name, want.pods)
	}
	first := pass.writeOf(inst)
	if again := pass.writeOf(inst); again != first {
		tb.Fatalf("gang %d: asked twice, the pass hands out two records; want one per gang and pod list", inst.Index)
	}
}

// requireRecordsAtRest holds what the golden cannot express as a count:
// every planned gang's record carries the gang's deterministic name and
// every pod of the gang, in list order, and asked again the pass hands out
// the same record.
func (f *podGroupPassFixture) requireRecordsAtRest(tb testing.TB, pass *podGroupPass, pods []*corev1.Pod) {
	tb.Helper()
	for _, inst := range pass.gangs {
		want := gangRecord{name: query.PodGroupName(f.input.Key.OwnerName, f.plan.Component, inst.Index)}
		want.pods = podsNamed(pods, want.name)
		if len(want.pods) != int(inst.TotalPods()) {
			tb.Fatalf("gang %d: the list carries %d of its %d pods", inst.Index, len(want.pods), inst.TotalPods())
		}
		requireRecord(tb, pass, inst, want)
	}
}

// surgeWriteAtRest is the surge callback's write of one gang of a Component
// at rest: the owner's groups brought as the apiserver lists them and the
// Component's pods brought with the input, so the callback lists nothing,
// reads the name from the inventory and, the group being the plan's,
// writes nothing. The gang is the plan's last.
func (f *podGroupPassFixture) surgeWriteAtRest(tb testing.TB) (write func() string, inst workloadtypes.InstancePlan) {
	tb.Helper()
	inventory, err := ObservePodGroups(context.Background(), f.live, f.input.OwnerObject)
	if err != nil {
		tb.Fatalf("ObservePodGroups: %v", err)
	}
	f.input.AuthoritativePods = &workloadtypes.ComponentPodSnapshot{OwnerUID: f.input.OwnerObject.GetUID(), Pods: f.cachedPodList(tb)}
	callback := EnsureSurgePodGroupWithState(f.deps, PodGroupReconcileState{Inventory: inventory})
	inst = f.plan.Instances[len(f.plan.Instances)-1]
	return func() string {
		key, err := callback(context.Background(), f.input, f.plan, inst)
		if err != nil {
			tb.Fatalf("surge write of gang %d: %v", inst.Index, err)
		}
		return key
	}, inst
}

// setupOf is the pass's setup over the plan, before anything is read: the
// planned gangs, how each is found by its index, and the keys to publish.
func (f *podGroupPassFixture) setupOf() *podGroupPass {
	return newPodGroupPass(f.deps, &f.input, f.plan, f.state.Inventory)
}

// podUnder is a listed pod carrying one PodGroup name.
func podUnder(name string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{query.LabelPodGroup: name}}}
}

// requireSetup holds what the setup's golden cannot express as a count:
// the pass lists the plan's multi-pod entries in plan order, and a pod
// carrying a planned gang's name is placed at that gang's position, the
// first when the plan lists the index twice.
func requireSetup(tb testing.TB, pass *podGroupPass, plan workloadtypes.ComponentPlan, owner string) {
	tb.Helper()
	var want []int32
	for _, inst := range plan.Instances {
		if inst.TotalPods() > 1 {
			want = append(want, inst.Index)
		}
	}
	if len(pass.gangs) != len(want) {
		tb.Fatalf("the setup lists %d gangs, want the plan's %d", len(pass.gangs), len(want))
	}
	firstPos := map[int32]int{}
	for pos, inst := range pass.gangs {
		if inst.Index != want[pos] {
			tb.Fatalf("gang at position %d is Instance %d, want %d in plan order", pos, inst.Index, want[pos])
		}
		if _, listed := firstPos[inst.Index]; !listed {
			firstPos[inst.Index] = pos
		}
		name := query.PodGroupName(owner, plan.Component, inst.Index)
		gotName, gotPos, planned := pass.gangOf(podUnder(name))
		if !planned || gotPos != firstPos[inst.Index] || gotName != name {
			tb.Fatalf("a pod under %s is placed at position %d planned=%t, want position %d of a planned gang", name, gotPos, planned, firstPos[inst.Index])
		}
	}
}

// checkSetupAtRest holds the pass's setup over the plan to the golden: the
// allocations and the bytes of listing the planned gangs and of how each
// is found by its index, and beside it what the golden cannot express.
func checkSetupAtRest(t *testing.T, golden *allocbudget.File, shape podGroupPassShape) {
	t.Helper()
	f := newPodGroupPassFixture(t, shape, false)
	golden.Check(shape.name+"/setup/allocations", func() { f.setupOf() })
	golden.CheckBytes(shape.name+"/setup/bytes", func() { f.setupOf() })
	requireSetup(t, f.setupOf(), f.plan, f.input.Key.OwnerName)
}

// checkRecordsAtRest holds the pass's own work per gang over one listed pod
// list to the golden, and beside it what the golden cannot express.
func checkRecordsAtRest(t *testing.T, golden *allocbudget.File, shape podGroupPassShape) {
	t.Helper()
	f := newPodGroupPassFixture(t, shape, false)
	pods := f.cachedPodList(t)
	pass := newPodGroupPass(f.deps, &f.input, f.plan, f.state.Inventory)
	golden.Check(shape.name+"/records/allocations", func() { pass.buildRecords(pods) })
	golden.CheckBytes(shape.name+"/records/bytes", func() { pass.buildRecords(pods) })
	pass.buildRecords(pods)
	f.requireRecordsAtRest(t, pass, pods)
	if n := f.writes.Count(); n != 0 {
		t.Fatalf("%s: building the records wrote %d times; want none", shape.name, n)
	}
}

// checkSurgeWriteAtRest holds the surge callback's write of one gang at
// rest to the golden, and beside it that the write answers the plan's key,
// records the gang's reading, lists no pod and writes nothing.
func checkSurgeWriteAtRest(t *testing.T, golden *allocbudget.File, shape podGroupPassShape) {
	t.Helper()
	f := newPodGroupPassFixture(t, shape, true)
	write, inst := f.surgeWriteAtRest(t)
	golden.Check(shape.name+"/surge-write/allocations", func() { write() })
	golden.CheckBytes(shape.name+"/surge-write/bytes", func() { write() })
	if key := write(); key != podGroupPassTopologyKey {
		t.Fatalf("%s: the surge write of gang %d answers key %q; want the plan's %q", shape.name, inst.Index, key, podGroupPassTopologyKey)
	}
	if obs := f.input.Gangs.For(inst.Index); obs.Name != f.groupNameOf(inst.Index) {
		t.Fatalf("%s: the surge write recorded the gang's reading as %+v; want its group %s", shape.name, obs, f.groupNameOf(inst.Index))
	}
	if n := f.writes.Count(); n != 0 {
		t.Fatalf("%s: the surge write of a gang at rest wrote %d times; want none", shape.name, n)
	}
	if n := f.livePodLists.Count(); n != 0 {
		t.Fatalf("%s: the surge write listed the pods %d times; want none, the input brought them", shape.name, n)
	}
}

// TestGangPassRecordsAtRestStayWithinBudget holds the pass's own work per
// gang to its golden: per shape, the allocations and the bytes of the
// pass's setup over the plan, of grouping the Component's listed pods
// under their gangs and building every planned gang's write record over
// them, and of the surge callback's write of one gang at rest; beside the
// golden, the setup lists the plan's gangs in plan order and places a pod
// at its gang's position, every record carries the gang's deterministic
// name and every pod of the gang in list order, the surge write answers
// the plan's key, and nothing is written.
func TestGangPassRecordsAtRestStayWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "gang_pass_records_allocations.json"), *updateGangPassRecordsGoldens)
	defer golden.Close()
	for _, shape := range podGroupPassShapes() {
		checkSetupAtRest(t, golden, shape)
		checkRecordsAtRest(t, golden, shape)
		checkSurgeWriteAtRest(t, golden, shape)
	}
}

// planOrderCase is one picture of a plan's entries: their indexes in plan
// order, which of them are gangs, and the indexes no planned gang has.
type planOrderCase struct {
	name    string
	indexes []int32
	// singles are the entries of the plan that are single-pod Instances.
	singles []int32
	// unplanned are indexes a pod may carry that no planned gang has.
	unplanned []int32
}

// planOrderCases are the pictures: the dense ascending plan a pass at rest
// sees, a plan with gaps and out of index order, a plan with an index far
// above its count, a plan listing one index twice, and a plan with a
// single-pod entry among the gangs.
func planOrderCases() []planOrderCase {
	return []planOrderCase{
		{name: "dense and ascending", indexes: []int32{0, 1, 2, 3}, unplanned: []int32{4, 7}},
		{name: "gaps, out of index order", indexes: []int32{9, 0, 4}, unplanned: []int32{1, 2, 3, 5, 10}},
		{name: "an index far above the count", indexes: []int32{0, 1, 1<<31 - 1}, unplanned: []int32{2, 1<<31 - 2}},
		{name: "an index listed twice", indexes: []int32{2, 5, 2}, unplanned: []int32{0, 1}},
		{name: "a single-pod entry among the gangs", indexes: []int32{0, 1, 2}, singles: []int32{1}, unplanned: []int32{1, 3}},
	}
}

// TestGangPassFindsEachPlannedGangByItsIndexInAnyPlanOrder: whatever the
// order of the plan's entries and the gaps between their indexes, the pass
// lists the plan's gangs in plan order, places a pod under a planned
// gang's name at that gang's position, an index listed twice at the first,
// and treats a pod under any other index as no planned gang's.
func TestGangPassFindsEachPlannedGangByItsIndexInAnyPlanOrder(t *testing.T) {
	for _, tc := range planOrderCases() {
		t.Run(tc.name, func(t *testing.T) {
			f := newPodGroupPassFixture(t, decisionShape, false)
			f.plan = planFor(f.plan.Component, tc.indexes, true, 2, f.plan.InstanceReadyTimeout)
			for i := range f.plan.Instances {
				if slices.Contains(tc.singles, f.plan.Instances[i].Index) {
					f.plan.Instances[i].Runners = []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}
				}
			}
			pass := f.setupOf()
			requireSetup(t, pass, f.plan, f.input.Key.OwnerName)
			for _, index := range tc.unplanned {
				if _, _, planned := pass.gangOf(podUnder(f.groupNameOf(index))); planned {
					t.Fatalf("a pod under index %d, which no planned gang has, is placed on a planned gang", index)
				}
			}
		})
	}
}

// BenchmarkGangPassRecords is the wall time and the allocations of the
// pass's own work per gang over a listed pod list.
func BenchmarkGangPassRecords(b *testing.B) {
	for _, shape := range podGroupPassShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newPodGroupPassFixture(b, shape, false)
			pods := f.cachedPodList(b)
			pass := newPodGroupPass(f.deps, &f.input, f.plan, f.state.Inventory)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				pass.buildRecords(pods)
			}
		})
	}
}

// longOwner is a service name long enough that its gangs' PodGroup names
// pass the label limit and are hashed, so the name a pod carries is not
// the plain owner-component-index form.
var longOwner = strings.Repeat("a", 56)

// podOf names one pod of a gang: the leader, or the worker of one ordinal.
func (f *podGroupPassFixture) podOf(index int32, runner string, ordinal int32) string {
	return query.PodName(f.input.Key.OwnerName, f.plan.Component, index, runner, ordinal)
}

// groupNameOf is the deterministic PodGroup name of one gang of the
// fixture's service.
func (f *podGroupPassFixture) groupNameOf(index int32) string {
	return query.PodGroupName(f.input.Key.OwnerName, f.plan.Component, index)
}

// listed finds one pod of the list by name.
func listed(tb testing.TB, pods []*corev1.Pod, name string) *corev1.Pod {
	tb.Helper()
	for _, pod := range pods {
		if pod != nil && pod.Name == name {
			return pod
		}
	}
	tb.Fatalf("the list has no pod %s", name)
	return nil
}

// without is the list without the named pod.
func without(tb testing.TB, pods []*corev1.Pod, name string) []*corev1.Pod {
	tb.Helper()
	listed(tb, pods, name)
	return slices.DeleteFunc(slices.Clone(pods), func(pod *corev1.Pod) bool { return pod != nil && pod.Name == name })
}

// gangRecordCase is one picture of the Component's listed pods and the
// record the pass builds for one gang on it: the gang's name and its pods.
type gangRecordCase struct {
	name string
	// owner is the service's name; the fixture's when empty.
	owner string
	// change edits the listed pods and the plan, and returns the list the
	// pass groups.
	change func(t *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod
	// gang is the Instance whose record is read; decisionGang when zero.
	gang int32
	want func(t *testing.T, f *podGroupPassFixture) gangRecord
}

// recordOfLeaderAndWorkers is the record of the gang the pictures change
// with every pod of it, in the order the fixture lists them.
func recordOfLeaderAndWorkers(_ *testing.T, f *podGroupPassFixture) gangRecord {
	return gangRecord{name: f.groupNameOf(decisionGang), pods: []string{
		f.podOf(decisionGang, workloadtypes.RunnerLeader, 0), f.podOf(decisionGang, workloadtypes.RunnerWorker, 0), f.podOf(decisionGang, workloadtypes.RunnerWorker, 1)}}
}

// recordOfLeaderAndFirstWorker is that record without the last worker.
func recordOfLeaderAndFirstWorker(_ *testing.T, f *podGroupPassFixture) gangRecord {
	return gangRecord{name: f.groupNameOf(decisionGang), pods: []string{
		f.podOf(decisionGang, workloadtypes.RunnerLeader, 0), f.podOf(decisionGang, workloadtypes.RunnerWorker, 0)}}
}

// relabelLastWorker is the change that gives the gang's last worker
// another PodGroup name.
func relabelLastWorker(name func(f *podGroupPassFixture) string) func(t *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
	return func(t *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
		listed(t, pods, f.podOf(decisionGang, workloadtypes.RunnerWorker, 1)).Labels[query.LabelPodGroup] = name(f)
		return pods
	}
}

// listOrderCases are the pictures of the list itself: a gang's pods stand
// in its record in the order the list had them, a pod listed twice twice,
// a nil entry and a pod of another gang between them left out.
func listOrderCases() []gangRecordCase {
	const gang = decisionGang
	return []gangRecordCase{
		{name: "every pod of the gang, in the order listed",
			change: func(_ *testing.T, _ *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod { return pods },
			want:   recordOfLeaderAndWorkers},
		{name: "the gang's pods listed workers first",
			change: func(t *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
				leader := f.podOf(gang, workloadtypes.RunnerLeader, 0)
				return append(without(t, pods, leader), listed(t, pods, leader))
			},
			want: func(_ *testing.T, f *podGroupPassFixture) gangRecord {
				return gangRecord{name: f.groupNameOf(gang), pods: []string{
					f.podOf(gang, workloadtypes.RunnerWorker, 0), f.podOf(gang, workloadtypes.RunnerWorker, 1), f.podOf(gang, workloadtypes.RunnerLeader, 0)}}
			}},
		{name: "the gang's pods listed between the other gang's",
			change: func(_ *testing.T, _ *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
				half := len(pods) / 2
				var interleaved []*corev1.Pod
				for i := 0; i < half; i++ {
					interleaved = append(interleaved, pods[i], pods[half+i])
				}
				return interleaved
			},
			want: recordOfLeaderAndWorkers},
		{name: "a worker missing from the list",
			change: func(t *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
				return without(t, pods, f.podOf(gang, workloadtypes.RunnerWorker, 1))
			},
			want: recordOfLeaderAndFirstWorker},
		{name: "a pod listed twice",
			change: func(t *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
				return append(pods, listed(t, pods, f.podOf(gang, workloadtypes.RunnerWorker, 0)))
			},
			want: func(t *testing.T, f *podGroupPassFixture) gangRecord {
				rec := recordOfLeaderAndWorkers(t, f)
				rec.pods = append(rec.pods, f.podOf(gang, workloadtypes.RunnerWorker, 0))
				return rec
			}},
		{name: "a nil entry in the list",
			change: func(_ *testing.T, _ *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
				return slices.Insert(pods, len(pods)/2, nil)
			},
			want: recordOfLeaderAndWorkers},
	}
}

// otherNameCases are the pictures of a pod's labels: a pod is the gang's
// when it carries the gang's name, whatever its index label says, and a
// pod carrying no name or a name no planned gang has is nobody's.
func otherNameCases() []gangRecordCase {
	const gang = decisionGang
	return []gangRecordCase{
		{name: "a pod with no PodGroup label",
			change: func(t *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
				delete(listed(t, pods, f.podOf(gang, workloadtypes.RunnerWorker, 1)).Labels, query.LabelPodGroup)
				return pods
			},
			want: recordOfLeaderAndFirstWorker},
		{name: "a pod carrying the gang's name under another Instance's index label",
			change: func(t *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
				listed(t, pods, f.podOf(gang, workloadtypes.RunnerWorker, 1)).Labels[query.LabelInstanceIdx] = "5"
				return pods
			},
			want: recordOfLeaderAndWorkers},
		{name: "a pod carrying the gang's name with no index label",
			change: func(t *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
				delete(listed(t, pods, f.podOf(gang, workloadtypes.RunnerWorker, 1)).Labels, query.LabelInstanceIdx)
				return pods
			},
			want: recordOfLeaderAndWorkers},
		{name: "a pod whose name is an Instance the plan does not list",
			change: func(t *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
				pod := listed(t, pods, f.podOf(gang, workloadtypes.RunnerWorker, 1))
				pod.Labels[query.LabelPodGroup] = f.groupNameOf(7)
				pod.Labels[query.LabelInstanceIdx] = "7"
				return pods
			},
			want: recordOfLeaderAndFirstWorker},
		{name: "a pod whose name spells the index with a leading zero",
			change: relabelLastWorker(func(f *podGroupPassFixture) string { return strings.TrimSuffix(f.groupNameOf(gang), "1") + "01" }),
			want:   recordOfLeaderAndFirstWorker},
		{name: "a pod whose name spells the index with a sign",
			change: relabelLastWorker(func(f *podGroupPassFixture) string { return strings.TrimSuffix(f.groupNameOf(gang), "1") + "+1" }),
			want:   recordOfLeaderAndFirstWorker},
		{name: "a pod whose name is another service's",
			change: relabelLastWorker(func(f *podGroupPassFixture) string { return query.PodGroupName("other", f.plan.Component, gang) }),
			want:   recordOfLeaderAndFirstWorker},
		{name: "a pod whose name is another Component's",
			change: relabelLastWorker(func(f *podGroupPassFixture) string {
				return query.PodGroupName(f.input.Key.OwnerName, workloadtypes.ComponentDecoder, gang)
			}),
			want: recordOfLeaderAndFirstWorker},
		{name: "a pod whose name is another Component's of the same length (router)",
			change: relabelLastWorker(func(f *podGroupPassFixture) string {
				return query.PodGroupName(f.input.Key.OwnerName, workloadtypes.ComponentRouter, gang)
			}),
			want: recordOfLeaderAndFirstWorker},
		{name: "a pod whose name has the gang's name as a prefix",
			change: relabelLastWorker(func(f *podGroupPassFixture) string { return f.groupNameOf(gang) + "0" }),
			want:   recordOfLeaderAndFirstWorker},
	}
}

// gangNameCases are the pictures of the gang's own name: a gang with no
// pod listed has its name and no pods, a gang above index 255 and a
// service whose names the label limit hashes keep their names.
func gangNameCases() []gangRecordCase {
	const gang = decisionGang
	return []gangRecordCase{
		{name: "a gang with no pod listed",
			change: func(_ *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
				name := f.groupNameOf(gang)
				return slices.DeleteFunc(pods, func(pod *corev1.Pod) bool { return pod.Labels[query.LabelPodGroup] == name })
			},
			want: func(_ *testing.T, f *podGroupPassFixture) gangRecord { return gangRecord{name: f.groupNameOf(gang)} }},
		{name: "a gang whose index is above 255",
			change: func(_ *testing.T, f *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod {
				old := f.groupNameOf(gang)
				f.plan.Instances[1].Index = 300
				for _, pod := range pods {
					if pod.Labels[query.LabelPodGroup] == old {
						pod.Labels[query.LabelPodGroup] = f.groupNameOf(300)
						pod.Labels[query.LabelInstanceIdx] = "300"
					}
				}
				return pods
			},
			gang: 300,
			want: func(t *testing.T, f *podGroupPassFixture) gangRecord {
				rec := recordOfLeaderAndWorkers(t, f)
				rec.name = f.groupNameOf(300)
				return rec
			}},
		{name: "a service whose names the label limit hashes",
			owner:  longOwner,
			change: func(_ *testing.T, _ *podGroupPassFixture, pods []*corev1.Pod) []*corev1.Pod { return pods },
			want: func(t *testing.T, f *podGroupPassFixture) gangRecord {
				rec := recordOfLeaderAndWorkers(t, f)
				if plain := f.input.Key.OwnerName + "-" + string(f.plan.Component) + "-1"; rec.name == plain || len(rec.name) != validation.LabelValueMaxLength {
					t.Fatalf("the picture's name %q is not hashed", rec.name)
				}
				return rec
			}},
	}
}

// gangRecordCases are every picture.
func gangRecordCases() []gangRecordCase {
	return slices.Concat(listOrderCases(), otherNameCases(), gangNameCases())
}

// TestGangPassRecords_OnEveryPicture holds, for each picture of the
// Component's listed pods, the record the pass builds for the gang the
// picture changes, and that every other planned gang's record is whole
// and in list order.
func TestGangPassRecords_OnEveryPicture(t *testing.T) {
	for _, tc := range gangRecordCases() {
		t.Run(tc.name, func(t *testing.T) {
			owner := tc.owner
			if owner == "" {
				owner = podGroupPassOwner
			}
			f := newPodGroupPassFixtureOf(t, owner, decisionShape, false)
			gang := tc.gang
			if gang == 0 {
				gang = decisionGang
			}
			pods := tc.change(t, f, f.cachedPodList(t))
			pass := newPodGroupPass(f.deps, &f.input, f.plan, f.state.Inventory)
			pass.groupPods(pods)
			for _, inst := range pass.gangs {
				if inst.Index == gang {
					requireRecord(t, pass, inst, tc.want(t, f))
					continue
				}
				requireRecord(t, pass, inst, gangRecord{name: f.groupNameOf(inst.Index), pods: podsNamed(pods, f.groupNameOf(inst.Index))})
			}
			if n := f.writes.Count(); n != 0 {
				t.Fatalf("building the records wrote %d times; want none", n)
			}
		})
	}
}

// Reconciling many settled gangs bounds the reads, writes, and memory allocations.

var updatePodGroupPassGoldens = flag.Bool("update-podgroup-pass", false, "re-record testdata/podgroup_pass_allocations.json from this run")

// podGroupPassShape is one gang Component at rest: gangs Instances, each a
// leader and workers workers, every pod running and carrying its gang's
// PodGroup name.
type podGroupPassShape struct {
	name           string
	gangs, workers int
}

// podGroupPassShapes are the budget's shapes: a service of 160 gangs of
// eight; 500 such gangs, the 4,000 pods the other pass budgets measure;
// and the largest reference gang service, 1,725 gangs of a leader
// and one worker.
func podGroupPassShapes() []podGroupPassShape {
	return []podGroupPassShape{
		{name: "160x8", gangs: 160, workers: 7},
		{name: "500x8", gangs: 500, workers: 7},
		{name: "1725x2", gangs: 1725, workers: 1},
	}
}

// podGroupPassWorlds are the two clusters the pass runs in: one with the
// PodGroup API, where every gang's group exists and matches the plan, and
// one without it, where the pass writes nothing and keeps the key the
// pods carry.
func podGroupPassWorlds() []struct {
	name      string
	available bool
} {
	return []struct {
		name      string
		available bool
	}{
		{name: "podgroup-api", available: true},
		{name: "no-podgroup-api", available: false},
	}
}

const (
	// podGroupPassOwner names the service and its namespace.
	podGroupPassOwner = "fleet"
	// podGroupPassTopologyKey is the topology key the Component is
	// configured with and every worker's affinity term carries.
	podGroupPassTopologyKey = "topology.example.com/rack"
	// podGroupPassScheduler is a gang-aware scheduler name, so the pass has
	// no scheduler warning to consider.
	podGroupPassScheduler = "gang-scheduler"
)

// cacheStandIn answers every Pod list and every PodGroup list from the
// objects held in memory, one deep copy per object read, the way the
// informer cache answers the controller: a PodGroup list keeps the groups
// in the namespace asked for and, when the list names the controller-UID
// index, those the index holds under that value. Every other call reaches
// the client underneath. podCopies counts the pods handed out as copies,
// the cache's cost of every list the pass asks for.
type cacheStandIn struct {
	client.Client
	pods       []corev1.Pod
	groups     []schedulingv1alpha1.PodGroup
	podLists   int
	podCopies  int
	groupLists int
}

func (c *cacheStandIn) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	switch typed := list.(type) {
	case *corev1.PodList:
		c.podLists++
		c.podCopies += len(c.pods)
		typed.Items = make([]corev1.Pod, len(c.pods))
		for i := range c.pods {
			c.pods[i].DeepCopyInto(&typed.Items[i])
		}
		return nil
	case *schedulingv1alpha1.PodGroupList:
		c.groupLists++
		options := client.ListOptions{}
		options.ApplyOptions(opts)
		typed.Items = typed.Items[:0]
		for i := range c.groups {
			if groupSelected(&c.groups[i], &options) {
				typed.Items = append(typed.Items, *c.groups[i].DeepCopy())
			}
		}
		return nil
	default:
		return c.Client.List(ctx, list, opts...)
	}
}

// groupSelected says whether a cached group is in the namespace the list
// asks for and carries the controller UID its field selector names, as the
// manager's cache reads the controller-UID index.
func groupSelected(group *schedulingv1alpha1.PodGroup, options *client.ListOptions) bool {
	if options.Namespace != "" && group.Namespace != options.Namespace {
		return false
	}
	if options.FieldSelector == nil {
		return true
	}
	for _, req := range options.FieldSelector.Requirements() {
		if req.Field != PodGroupControllerUIDIndexField {
			return false
		}
		if !slices.Contains(PodGroupControllerUIDIndexExtractor(group), req.Value) {
			return false
		}
	}
	return true
}

// podGroupPassFixture is one gang Component at rest behind two readers, the
// cache and the apiserver, each holding every pod and every group, with
// the counts of the pod lists and the PodGroup lists each served and of
// the writes the pass made.
type podGroupPassFixture struct {
	deps  workloadtypes.Deps
	input workloadtypes.ReconcileInput
	plan  workloadtypes.ComponentPlan
	state PodGroupReconcileState
	// cached answers the lists; cacheStore under it takes the writes.
	cached     *cacheStandIn
	cacheStore client.WithWatch
	live       client.WithWatch
	// conditions takes the Component conditions the pass writes.
	conditions     *conditionStore
	livePodLists   *fakeclient.Calls
	liveGroupLists *fakeclient.Calls
	writes         *fakeclient.Calls
}

// newPodGroupPassFixture builds the Component's pods, its plan, and in the
// world with the PodGroup API one group per gang as the pass itself would
// write it, held by both readers. The pass is given no inventory, so it
// reads the owner's groups itself, as a pass over a Component at rest
// does, and the read is part of what the golden measures.
func newPodGroupPassFixture(tb testing.TB, shape podGroupPassShape, available bool) *podGroupPassFixture {
	tb.Helper()
	return newPodGroupPassFixtureOf(tb, podGroupPassOwner, shape, available)
}

// newPodGroupPassFixtureOf is newPodGroupPassFixture for a service of the
// given name in the fixture's namespace: a name long enough that the
// label limit hashes its gangs' PodGroup names is one the pass must still
// group the pods under.
func newPodGroupPassFixtureOf(tb testing.TB, ownerName string, shape podGroupPassShape, available bool) *podGroupPassFixture {
	tb.Helper()
	owner := newOwner(podGroupPassOwner, ownerName)
	indexes := make([]int32, 0, shape.gangs)
	rows := make([]workloadtypes.InstanceStatus, 0, shape.gangs)
	for i := 0; i < shape.gangs; i++ {
		indexes = append(indexes, int32(i))
		rows = append(rows, workloadtypes.InstanceStatus{Index: int32(i), Phase: workloadtypes.InstancePhaseReady})
	}
	plan := planFor(workloadtypes.ComponentEngine, indexes, true, int32(shape.workers), 5*time.Minute)
	plan.TopologyKey = podGroupPassTopologyKey
	input, conditions := inputWithConditionStore(owner, true, int32(shape.workers), available, podGroupPassScheduler)
	input.ObservedState.InstanceStatuses = rows
	input.Gangs = workloadtypes.NewGangObservations()

	pods := gangPodsAtRest(owner, plan, shape)
	liveObjects := make([]client.Object, 0, len(pods))
	for i := range pods {
		liveObjects = append(liveObjects, &pods[i])
	}
	var groups []schedulingv1alpha1.PodGroup
	var groupObjects []client.Object
	if available {
		for _, inst := range plan.Instances {
			group, err := podgroup.BuildPodGroup(owner, testOwnerGVK, owner.GetName(), plan, input.UnschedulableGrace, inst)
			if err != nil {
				tb.Fatalf("BuildPodGroup: %v", err)
			}
			groups = append(groups, *group)
			groupObjects = append(groupObjects, group)
		}
	}
	writes := fakeclient.CountingWrites()
	cacheStore := fakeclient.New(tb, fakeclient.WithTypes(schedulingv1alpha1.AddToScheme),
		fakeclient.WithObjects(groupObjects...), writes)
	cached := &cacheStandIn{Client: cacheStore, pods: pods, groups: groups}
	livePodLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
	liveGroupLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&schedulingv1alpha1.PodGroupList{})
	live := fakeclient.New(tb, fakeclient.WithTypes(schedulingv1alpha1.AddToScheme),
		fakeclient.WithObjects(append(liveObjects, groupObjects...)...), livePodLists, liveGroupLists)

	return &podGroupPassFixture{
		deps:           workloadtypes.Deps{Client: cached, APIReader: live},
		input:          input,
		plan:           plan,
		cached:         cached,
		cacheStore:     cacheStore,
		live:           live,
		conditions:     conditions,
		livePodLists:   livePodLists,
		liveGroupLists: liveGroupLists,
		writes:         writes,
	}
}

// removeThePodGroupAPI takes the PodGroup API out of the cluster under the
// Component: the cache has shown every group deleted, as the apiserver's
// own cleanup deletes them when the kind goes, and from now on the
// apiserver refuses every PodGroup list and write.
func (f *podGroupPassFixture) removeThePodGroupAPI(tb testing.TB) {
	tb.Helper()
	f.cached.groups = nil
	f.writes = fakeclient.CountingWrites()
	f.cached.Client = fakeclient.Wrap(tb, f.cacheStore, f.writes,
		fakeclient.FailingWrites(fakeclient.EveryCall, noPodGroupAPI()).OnKind(&schedulingv1alpha1.PodGroup{}))
	f.liveGroupLists = fakeclient.CountingVerb(fakeclient.List).OnKind(&schedulingv1alpha1.PodGroupList{})
	f.deps.APIReader = fakeclient.Wrap(tb, f.live, f.liveGroupLists,
		fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, noPodGroupAPI()).OnKind(&schedulingv1alpha1.PodGroupList{}))
}

// gangPodsAtRest renders every gang's leader and workers the way the
// create pass renders them: the OMENative labels, the gang's PodGroup
// name, and on each worker the affinity term that follows the leader on
// the Component's topology key.
func gangPodsAtRest(owner client.Object, plan workloadtypes.ComponentPlan, shape podGroupPassShape) []corev1.Pod {
	pods := make([]corev1.Pod, 0, shape.gangs*(shape.workers+1))
	for _, inst := range plan.Instances {
		name := query.PodGroupName(owner.GetName(), plan.Component, inst.Index)
		pods = append(pods, *topologyLeaderPod(owner.GetNamespace(), owner.GetName(), plan.Component, inst.Index, name))
		for ordinal := 0; ordinal < shape.workers; ordinal++ {
			worker := topologyWorkerPod(owner.GetNamespace(), owner.GetName(), plan.Component, inst.Index, name, podGroupPassTopologyKey)
			worker.Name = query.PodName(owner.GetName(), plan.Component, inst.Index, workloadtypes.RunnerWorker, int32(ordinal))
			worker.Labels[query.LabelPodOrdinal] = strconv.Itoa(ordinal)
			pods = append(pods, *worker)
		}
	}
	return pods
}

// run is one PodGroup pass over the Component at rest.
func (f *podGroupPassFixture) run(tb testing.TB) map[int32]string {
	tb.Helper()
	topology, err := EnsurePodGroupsWithState(context.Background(), f.deps, f.input, f.plan, f.state)
	if err != nil {
		tb.Fatalf("EnsurePodGroupsWithState: %v", err)
	}
	return topology
}

// requireAtRest holds what the golden cannot express as a count: the pass
// wrote nothing, and every gang keeps the key its pods carry.
func (f *podGroupPassFixture) requireAtRest(tb testing.TB, topology map[int32]string) {
	tb.Helper()
	if n := f.writes.Count(); n != 0 {
		tb.Errorf("a pass over a Component at rest wrote %d times; want none", n)
	}
	for _, inst := range f.plan.Instances {
		if key := topology[inst.Index]; key != podGroupPassTopologyKey {
			tb.Fatalf("gang %d: topology key %q, want the pods' %q", inst.Index, key, podGroupPassTopologyKey)
		}
	}
}

// passReads are the lists the two readers served over some passes: the
// pods and the PodGroups each of the apiserver and the cache listed, and
// the pods the cache handed out as copies.
type passReads struct {
	livePods, cachedPods, liveGroups, cachedGroups int
	cachedPodCopies                                int
}

// reads are the lists served so far.
func (f *podGroupPassFixture) reads() passReads {
	return passReads{
		livePods: f.livePodLists.Count(), cachedPods: f.cached.podLists,
		liveGroups: f.liveGroupLists.Count(), cachedGroups: f.cached.groupLists,
		cachedPodCopies: f.cached.podCopies,
	}
}

// since is the lists served after before.
func (r passReads) since(before passReads) passReads {
	return passReads{
		livePods: r.livePods - before.livePods, cachedPods: r.cachedPods - before.cachedPods,
		liveGroups: r.liveGroups - before.liveGroups, cachedGroups: r.cachedGroups - before.cachedGroups,
		cachedPodCopies: r.cachedPodCopies - before.cachedPodCopies,
	}
}

// TestPodGroupPassAtRestStaysWithinBudget holds the PodGroup pass over a
// gang Component at rest to its golden: its allocations and its bytes at
// 10 percent, and exactly the pod lists and the PodGroup lists the
// apiserver served and the cache served and the pods the cache copied for
// the pass; beside the golden, no write and every gang on its pods' key.
func TestPodGroupPassAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "podgroup_pass_allocations.json"), *updatePodGroupPassGoldens)
	defer golden.Close()
	for _, world := range podGroupPassWorlds() {
		for _, shape := range podGroupPassShapes() {
			f := newPodGroupPassFixture(t, shape, world.available)
			name := world.name + "/" + shape.name
			golden.Check(name+"/allocations", func() { f.run(t) })
			golden.CheckBytes(name+"/bytes", func() { f.run(t) })
			before := f.reads()
			f.requireAtRest(t, f.run(t))
			reads := f.reads().since(before)
			golden.CheckCount(name+"/pods-listed-live", int64(reads.livePods))
			golden.CheckCount(name+"/pods-listed-cached", int64(reads.cachedPods))
			golden.CheckCount(name+"/pods-copied-cached", int64(reads.cachedPodCopies))
			golden.CheckCount(name+"/podgroups-listed-live", int64(reads.liveGroups))
			golden.CheckCount(name+"/podgroups-listed-cached", int64(reads.cachedGroups))
		}
	}
}

// TestPodGroupPassAfterTheAPIIsRemovedKeepsEveryGangOnItsPodsKey: a gang
// Component at rest with the PodGroup API, 160 gangs of eight and 500, and
// the API is removed from the cluster. The pass finds every name free in
// the cache, asks the apiserver once, is told there is no PodGroup API,
// and goes on as on a cluster without it: no write,
// GangSchedulingUnavailable=True, and every gang on the key its pods carry.
// Each reader serves one list of the pods, the cache copying every pod,
// and one of the groups.
func TestPodGroupPassAfterTheAPIIsRemovedKeepsEveryGangOnItsPodsKey(t *testing.T) {
	for _, shape := range podGroupPassShapes() {
		t.Run(shape.name, func(t *testing.T) {
			f := newPodGroupPassFixture(t, shape, true)
			f.requireAtRest(t, f.run(t))
			f.removeThePodGroupAPI(t)
			before := f.reads()
			f.requireAtRest(t, f.run(t))
			assertCondition(t, f.conditions, metav1.ConditionTrue, string(workloadtypes.ReasonPodGroupCRDNotInstalled))
			want := passReads{livePods: 1, cachedPods: 1, liveGroups: 1, cachedGroups: 1, cachedPodCopies: shape.gangs * (shape.workers + 1)}
			if reads := f.reads().since(before); reads != want {
				t.Errorf("lists served after the API's removal: %+v, want %+v", reads, want)
			}
		})
	}
}

// BenchmarkPodGroupPassAtRest is the wall time and the allocations of one
// PodGroup pass over a gang Component at rest, with the pod lists and the
// PodGroup lists each reader served per pass and the pods the cache copied.
func BenchmarkPodGroupPassAtRest(b *testing.B) {
	for _, world := range podGroupPassWorlds() {
		for _, shape := range podGroupPassShapes() {
			b.Run(world.name+"/"+shape.name, func(b *testing.B) {
				f := newPodGroupPassFixture(b, shape, world.available)
				before := f.reads()
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					f.run(b)
				}
				b.StopTimer()
				reads := f.reads().since(before)
				perOp := func(n int) float64 { return float64(n) / float64(b.N) }
				b.ReportMetric(perOp(reads.livePods), "live-pod-lists/op")
				b.ReportMetric(perOp(reads.cachedPods), "cached-pod-lists/op")
				b.ReportMetric(perOp(reads.cachedPodCopies), "cached-pod-copies/op")
				b.ReportMetric(perOp(reads.liveGroups), "live-podgroup-lists/op")
				b.ReportMetric(perOp(reads.cachedGroups), "cached-podgroup-lists/op")
			})
		}
	}
}

// Grouping pods by name keeps the same members and their order.

// groupingByName is the grouping of a pod list under the PodGroup name
// each pod carries, one append per pod, a nil pod and a pod with no name
// left out: the pods a planned gang's record must carry are the ones under
// the gang's deterministic name here, in this order.
func groupingByName(pods []*corev1.Pod) map[string][]*corev1.Pod {
	byName := map[string][]*corev1.Pod{}
	for _, pod := range pods {
		if pod == nil {
			continue
		}
		name := pod.Labels[query.LabelPodGroup]
		if name == "" {
			continue
		}
		byName[name] = append(byName[name], pod)
	}
	return byName
}

// recordDraw is one random Component and pod list: the service and its
// Component, the plan with its gangs and single-pod Instances, and the
// listed pods, built from a pool of PodGroup names a pod may carry.
type recordDraw struct {
	owner     string
	component workloadtypes.ComponentType
	plan      workloadtypes.ComponentPlan
	pods      []*corev1.Pod
	// counts of the pictures drawn, for the log.
	gangPods, strays, nils, repeats int
}

// drawRecordCase draws one Component and pod list. The names a pod may
// carry: a planned gang's (plain, or hashed when the service's name is
// long), a planned single-pod Instance's, an Instance the plan does not
// list, the gang's index with a leading zero or a sign, another service's
// or Component's name, the gang's name with more after it, a 63-character
// name of another shape, no name; and the list may carry a nil entry or
// the same pod twice. A pod's index label may disagree with its name.
func drawRecordCase(r *rand.Rand) recordDraw {
	owners := []string{"fleet", "a", longOwner, strings.Repeat("b", 50)}
	components := []workloadtypes.ComponentType{workloadtypes.ComponentEngine, workloadtypes.ComponentDecoder}
	indexPool := []int32{0, 1, 2, 3, 4, 5, 7, 9, 10, 99, 255, 256, 300, 1725, 3999, 65535, 1<<31 - 1}
	d := recordDraw{owner: owners[r.IntN(len(owners))], component: components[r.IntN(len(components))]}
	r.Shuffle(len(indexPool), func(i, j int) { indexPool[i], indexPool[j] = indexPool[j], indexPool[i] })
	gangs := indexPool[:1+r.IntN(6)]
	singles := indexPool[len(gangs) : len(gangs)+r.IntN(3)]
	d.plan = planFor(d.component, gangs, true, int32(1+r.IntN(7)), 0)
	for _, index := range singles {
		d.plan.Instances = append(d.plan.Instances, workloadtypes.InstancePlan{Index: index, Incarnation: 1,
			Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}})
	}
	r.Shuffle(len(d.plan.Instances), func(i, j int) { d.plan.Instances[i], d.plan.Instances[j] = d.plan.Instances[j], d.plan.Instances[i] })
	nameOf := func(index int32) string { return query.PodGroupName(d.owner, d.component, index) }
	for i, n := 0, r.IntN(15); i < n; i++ {
		gang := gangs[r.IntN(len(gangs))]
		var name string
		switch r.IntN(14) {
		case 0, 1, 2, 3, 4:
			name = nameOf(gang)
			d.gangPods++
		case 5:
			if len(singles) > 0 {
				name = nameOf(singles[r.IntN(len(singles))])
			} else {
				name = nameOf(gang + 1000)
			}
		case 6:
			name = nameOf(gang + 1000)
		case 7:
			name = fmt.Sprintf("%s-%s-0%d", d.owner, d.component, gang)
		case 8:
			name = fmt.Sprintf("%s-%s-+%d", d.owner, d.component, gang)
		case 9:
			name = query.PodGroupName("other", d.component, gang)
		case 10:
			name = query.PodGroupName(d.owner, workloadtypes.ComponentRouter, gang)
		case 11:
			name = nameOf(gang) + []string{"0", "-0", "x"}[r.IntN(3)]
		case 12:
			name = strings.Repeat("h", 63)
		case 13:
			if len(d.pods) > 0 && r.IntN(2) == 0 {
				d.pods = append(d.pods, d.pods[r.IntN(len(d.pods))])
				d.repeats++
			} else {
				d.pods = append(d.pods, nil)
				d.nils++
			}
			continue
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%d", i), Labels: map[string]string{}}}
		if r.IntN(8) != 0 {
			pod.Labels[query.LabelPodGroup] = name
		}
		switch r.IntN(4) {
		case 0:
			pod.Labels[query.LabelInstanceIdx] = fmt.Sprint(gang)
		case 1:
			pod.Labels[query.LabelInstanceIdx] = fmt.Sprint(gangs[r.IntN(len(gangs))])
		case 2:
			pod.Labels[query.LabelInstanceIdx] = "x"
		}
		if pod.Labels[query.LabelPodGroup] != "" && pod.Labels[query.LabelPodGroup] != nameOf(gang) {
			d.strays++
		}
		d.pods = append(d.pods, pod)
	}
	return d
}

// TestGroupPods_AgreesWithTheGroupingByNameOnRandomLists draws 300,000
// Components and pod lists and holds every planned gang's record equal to
// the grouping by the PodGroup label looked up under the gang's
// deterministic name: the same name, and the same pods, pointer for
// pointer, in list order; asked twice, the same record; every record over
// the pass's one set of readings and the plan's own entry for the gang.
func TestGroupPods_AgreesWithTheGroupingByNameOnRandomLists(t *testing.T) {
	r := rand.New(rand.NewPCG(26, 1725))
	const draws = 300_000
	var gangsChecked, gangsWithPods, gangPods, strays, nils, repeats, hashed int
	for draw := 0; draw < draws; draw++ {
		d := drawRecordCase(r)
		input := workloadtypes.ReconcileInput{Key: workloadtypes.Key{Namespace: "prod", Component: d.component, OwnerName: d.owner}}
		pass := newPodGroupPass(workloadtypes.Deps{}, &input, d.plan, nil)
		pass.groupPods(d.pods)
		byName := groupingByName(d.pods)
		for i, inst := range pass.gangs {
			name := query.PodGroupName(d.owner, d.component, inst.Index)
			got := pass.writeOf(inst)
			if got.gangPassShared != &pass.gangPassShared || got.inst != pass.gangs[i] {
				t.Fatalf("draw %d: gang %d's record reads readings %p and entry %p, want the pass's %p and %p", draw, inst.Index, got.gangPassShared, got.inst, &pass.gangPassShared, pass.gangs[i])
			}
			if !isPlanEntry(d.plan, got.inst) {
				t.Fatalf("draw %d: gang %d's record reads a copy of its entry, want the plan's own", draw, inst.Index)
			}
			if got.name != name {
				t.Fatalf("draw %d: gang %d's record is named %q, want %q", draw, inst.Index, got.name, name)
			}
			if want := byName[name]; !slices.Equal(got.pods, want) {
				t.Fatalf("draw %d: gang %d (%s) carries %d pods, want the %d under its name in list order", draw, inst.Index, name, len(got.pods), len(want))
			}
			if pass.writeOf(inst) != got {
				t.Fatalf("draw %d: gang %d asked twice gets two records", draw, inst.Index)
			}
			if got.inst.Index != inst.Index {
				t.Fatalf("draw %d: gang %d's record is Instance %d's", draw, inst.Index, got.inst.Index)
			}
			gangsChecked++
			if len(got.pods) > 0 {
				gangsWithPods++
			}
			if len(name) == 63 && name != fmt.Sprintf("%s-%s-%d", d.owner, d.component, inst.Index) {
				hashed++
			}
		}
		gangPods += d.gangPods
		strays += d.strays
		nils += d.nils
		repeats += d.repeats
	}
	t.Logf("%d draws: %d gangs checked, %d with pods, %d pods on a planned gang's name, %d on another name, %d nil entries, %d pods listed twice, %d hashed names",
		draws, gangsChecked, gangsWithPods, gangPods, strays, nils, repeats, hashed)
	if gangsWithPods == 0 || strays == 0 || nils == 0 || repeats == 0 || hashed == 0 {
		t.Fatalf("the draws left a picture out")
	}
}

// isPlanEntry reports whether inst is one of the plan's own entries, not a
// copy of one.
func isPlanEntry(plan workloadtypes.ComponentPlan, inst *workloadtypes.InstancePlan) bool {
	for i := range plan.Instances {
		if &plan.Instances[i] == inst {
			return true
		}
	}
	return false
}

// TestGroupPods_EveryRecordReadsThePassesReadings: the records of a pass,
// a planned gang's and the one an Instance the plan does not list gets,
// read the clients, the input, the plan and the inventory from the pass's
// one copy, so what the pass reads into them later, the apiserver's
// inventory before a write, every record sees.
func TestGroupPods_EveryRecordReadsThePassesReadings(t *testing.T) {
	f := newPodGroupPassFixture(t, decisionShape, true)
	pass := newPodGroupPass(f.deps, &f.input, f.plan, nil)
	pass.groupPods(f.cachedPodList(t))
	unplanned := workloadtypes.InstancePlan{Index: 7, Runners: f.plan.Instances[0].Runners}
	records := []*gangWrite{pass.writeOf(pass.gangs[0]), pass.writeOf(pass.gangs[1]), pass.writeOf(&unplanned)}
	if _, err := pass.readInventory(context.Background()); err != nil {
		t.Fatalf("readInventory: %v", err)
	}
	for i, record := range records {
		if record.gangPassShared != &pass.gangPassShared {
			t.Fatalf("record %d reads its own copy of the pass's readings", i)
		}
		if record.inventory != pass.inventory || record.inventory == nil {
			t.Fatalf("record %d reads inventory %p; want the one the pass read, %p", i, record.inventory, pass.inventory)
		}
		if record.deps.Client != f.deps.Client || record.input != &f.input || record.plan.Component != f.plan.Component {
			t.Fatalf("record %d reads other clients, input or plan than the pass's", i)
		}
	}
	if records[2].inst.Index != 7 || records[2].inst == pass.gangs[0] || records[2].inst == pass.gangs[1] {
		t.Fatalf("the record of an Instance the plan does not list reads entry %+v", records[2].inst)
	}
}

// TestGroupPods_ABucketGrownByACallerLeavesTheOthersWhole: every gang's
// pods are cut from one array, so a caller that appends to one gang's
// record must reallocate it and reach no other gang's pods.
func TestGroupPods_ABucketGrownByACallerLeavesTheOthersWhole(t *testing.T) {
	f := newPodGroupPassFixture(t, decisionShape, false)
	pods := f.cachedPodList(t)
	pass := newPodGroupPass(f.deps, &f.input, f.plan, f.state.Inventory)
	pass.groupPods(pods)
	first, second := pass.writeOf(pass.gangs[0]), pass.writeOf(pass.gangs[1])
	before := slices.Clone(second.pods)
	grown := append(first.pods, first.pods[0], first.pods[0], first.pods[0])
	if !slices.Equal(second.pods, before) {
		t.Fatalf("growing gang %d's pods by three changed gang %d's: %v", first.inst.Index, second.inst.Index, pass.recordOf(pass.gangs[1]).pods)
	}
	if len(grown) != len(first.pods)+3 || cap(first.pods) != len(first.pods) {
		t.Fatalf("gang %d's record holds %d pods with room for %d; want room for exactly its own", first.inst.Index, len(first.pods), cap(first.pods))
	}
}

// The cached pods and group determine whether a PodGroup needs a write.

var updateGangWriteDecisionGoldens = flag.Bool("update-gang-write-decision", false, "re-record testdata/gang_write_decision_allocations.json from this run")

// decisionPass is a pass over the cache's picture up to the point where it
// decides the gangs: the owner's groups read from the cache, the
// Component's pods grouped under the PodGroup name each carries, and no
// name read yet.
func (f *podGroupPassFixture) decisionPass(tb testing.TB) *podGroupPass {
	tb.Helper()
	ctx := context.Background()
	pass := newPodGroupPass(f.deps, &f.input, f.plan, f.state.Inventory)
	if _, err := pass.readInventory(ctx); err != nil {
		tb.Fatalf("readInventory: %v", err)
	}
	pods, err := pass.listPodsCached(ctx)
	if err != nil {
		tb.Fatalf("listPodsCached: %v", err)
	}
	pass.groupPods(pods)
	return pass
}

// undecidedWrites are the gangs' writes with their names read and nothing
// decided: what gangDecidedOnCache holds the moment before it asks whether
// a write is needed.
func (p *podGroupPass) undecidedWrites(tb testing.TB) []*gangWrite {
	tb.Helper()
	writes := make([]*gangWrite, 0, len(p.gangs))
	for _, inst := range p.gangs {
		write := p.writeOf(inst)
		if err := write.readName(context.Background()); err != nil {
			tb.Fatalf("readName: %v", err)
		}
		write.observe()
		writes = append(writes, write)
	}
	return writes
}

// gangDecision is the pass's decision for one gang on the cache's picture:
// whether its group needs a write and the key the pass would publish, or
// the error the decision ends in.
type gangDecision struct {
	needed bool
	key    string
	err    error
}

// decideGang is the decision for one gang, as gangDecidedOnCache makes it
// over the cache's groups and pods.
func (f *podGroupPassFixture) decideGang(tb testing.TB, index int32) gangDecision {
	tb.Helper()
	pass := f.decisionPass(tb)
	for _, inst := range pass.gangs {
		if inst.Index != index {
			continue
		}
		write := pass.writeOf(inst)
		if err := write.readName(context.Background()); err != nil {
			tb.Fatalf("readName: %v", err)
		}
		write.observe()
		needed, key, err := write.needed()
		return gangDecision{needed: needed, key: key, err: err}
	}
	tb.Fatalf("gang %d is not planned", index)
	return gangDecision{}
}

// gangGroup is the cached group of one gang, for a case to change.
func (f *podGroupPassFixture) gangGroup(tb testing.TB, index int32) *schedulingv1alpha1.PodGroup {
	tb.Helper()
	name := query.PodGroupName(f.input.Key.OwnerName, f.plan.Component, index)
	for i := range f.cached.groups {
		if f.cached.groups[i].Name == name {
			return &f.cached.groups[i]
		}
	}
	tb.Fatalf("the cache holds no group %s", name)
	return nil
}

// changeLiveGroup changes the gang's group as the apiserver holds it, and
// makes the pass decide on the apiserver's inventory: the cache's index
// shows only this owner's groups, so a group that is not this owner's is
// met on the live read alone.
func (f *podGroupPassFixture) changeLiveGroup(tb testing.TB, index int32, mutate func(group *schedulingv1alpha1.PodGroup)) {
	tb.Helper()
	ctx := context.Background()
	name := query.PodGroupName(f.input.Key.OwnerName, f.plan.Component, index)
	group := &schedulingv1alpha1.PodGroup{}
	if err := f.live.Get(ctx, client.ObjectKey{Namespace: f.input.Key.Namespace, Name: name}, group); err != nil {
		tb.Fatalf("get %s: %v", name, err)
	}
	mutate(group)
	if err := f.live.Update(ctx, group); err != nil {
		tb.Fatalf("update %s: %v", name, err)
	}
	inventory, err := ObservePodGroups(ctx, f.live, f.input.OwnerObject)
	if err != nil {
		tb.Fatalf("ObservePodGroups: %v", err)
	}
	f.state.Inventory = inventory
}

// removeGangGroup frees the gang's name in the cache.
func (f *podGroupPassFixture) removeGangGroup(index int32) {
	name := query.PodGroupName(f.input.Key.OwnerName, f.plan.Component, index)
	f.cached.groups = slices.DeleteFunc(f.cached.groups, func(group schedulingv1alpha1.PodGroup) bool {
		return group.Name == name
	})
}

// removeGangPods takes the gang's pods out of the cache: the workers
// alone, or every pod of the gang.
func (f *podGroupPassFixture) removeGangPods(index int32, workersOnly bool) {
	name := query.PodGroupName(f.input.Key.OwnerName, f.plan.Component, index)
	f.cached.pods = slices.DeleteFunc(f.cached.pods, func(pod corev1.Pod) bool {
		return pod.Labels[query.LabelPodGroup] == name &&
			(!workersOnly || pod.Labels[query.LabelRunner] == workloadtypes.RunnerWorker)
	})
}

// setWorkerTermKey puts the gang's worker of one ordinal on another
// topology key, the generated term still naming the gang's leader.
func (f *podGroupPassFixture) setWorkerTermKey(tb testing.TB, index int32, ordinal int, key string) {
	tb.Helper()
	name := query.PodGroupName(f.input.Key.OwnerName, f.plan.Component, index)
	for i := range f.cached.pods {
		pod := &f.cached.pods[i]
		if pod.Labels[query.LabelPodGroup] != name || pod.Labels[query.LabelRunner] != workloadtypes.RunnerWorker ||
			pod.Labels[query.LabelPodOrdinal] != strconv.Itoa(ordinal) {
			continue
		}
		pod.Spec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].TopologyKey = key
		return
	}
	tb.Fatalf("gang %d has no worker %d in the cache", index, ordinal)
}

func int32Ptr(v int32) *int32 { return &v }

func boolPtr(v bool) *bool { return &v }

// decisionShape is the Component the decision table runs over: two gangs
// of a leader and two workers, the second the one every case changes.
var decisionShape = podGroupPassShape{name: "2x3", gangs: 2, workers: 2}

const decisionGang int32 = 1

// writeDecisionCase is one change to the cache's picture of a gang, and
// the decision the pass makes on it.
type writeDecisionCase struct {
	name   string
	change func(t *testing.T, f *podGroupPassFixture)
	want   gangDecision
	// wantErr is the error value or the message the decision's error must
	// carry; nil and "" for a decision without one.
	wantErr     error
	wantMessage string
}

// settledDecisions are the pictures a gang at rest may present, every one
// of which the pass leaves alone: nothing to write, and the key the group
// records is the key published.
func settledDecisions() []writeDecisionCase {
	settled := gangDecision{needed: false, key: podGroupPassTopologyKey}
	return []writeDecisionCase{
		{name: "a group at rest", change: func(*testing.T, *podGroupPassFixture) {}, want: settled},
		{name: "a group at rest with the placement grace bounded", change: func(t *testing.T, f *podGroupPassFixture) {
			f.input.UnschedulableGrace = 5 * time.Minute
			f.gangGroup(t, decisionGang).Spec.ScheduleTimeoutSeconds = int32Ptr(300)
		}, want: settled},
		{name: "a leader-only gang whose group records a key", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.removeGangPods(decisionGang, true)
		}, want: settled},
		{name: "an empty gang whose group records the plan's key", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.removeGangPods(decisionGang, false)
		}, want: settled},
		{name: "a leader-only gang under no key whose group records none", change: func(t *testing.T, f *podGroupPassFixture) {
			f.plan.TopologyKey = ""
			f.removeGangPods(decisionGang, true)
			f.gangGroup(t, decisionGang).Annotations = nil
		}, want: gangDecision{needed: false, key: ""}},
		{name: "a group carrying an annotation that is not the pass's", change: func(t *testing.T, f *podGroupPassFixture) {
			f.gangGroup(t, decisionGang).Annotations["example.com/note"] = "kept"
		}, want: settled},
		{name: "a group the scheduler has admitted", change: func(t *testing.T, f *podGroupPassFixture) {
			f.gangGroup(t, decisionGang).Status.Phase = schedulingv1alpha1.PodGroupRunning
		}, want: settled},
		{name: "a gang under a key change with its pods still up", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.plan.TopologyKey = "topology.example.com/zone"
		}, want: settled},
	}
}

// writtenDecisions are the pictures in which one owned field of the group
// is not the plan's, or the name is free: the pass writes, and publishes
// the key the written group carries, the pods' key while they stand.
func writtenDecisions() []writeDecisionCase {
	written := gangDecision{needed: true, key: podGroupPassTopologyKey}
	group := func(mutate func(group *schedulingv1alpha1.PodGroup)) func(t *testing.T, f *podGroupPassFixture) {
		return func(t *testing.T, f *podGroupPassFixture) { mutate(f.gangGroup(t, decisionGang)) }
	}
	return []writeDecisionCase{
		{name: "a label with another value", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.Labels[query.LabelManagedBy] = "someone-else"
		}), want: written},
		{name: "a label missing", change: group(func(g *schedulingv1alpha1.PodGroup) {
			delete(g.Labels, query.LabelManagedBy)
		}), want: written},
		{name: "a label the pass does not write", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.Labels["example.com/extra"] = "x"
		}), want: written},
		{name: "the index label spelled with a leading zero", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.Labels[query.LabelInstanceIdx] = "01"
		}), want: written},
		{name: "the owner reference naming another object of this owner's UID", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.OwnerReferences[0].Name = "renamed"
		}), want: written},
		{name: "the owner reference with another kind", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.OwnerReferences[0].Kind = "Other"
		}), want: written},
		{name: "the owner reference with another API version", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.OwnerReferences[0].APIVersion = "ome.io/v1"
		}), want: written},
		{name: "the owner reference without the block-owner-deletion flag", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.OwnerReferences[0].BlockOwnerDeletion = nil
		}), want: written},
		{name: "the owner reference with the block-owner-deletion flag false", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.OwnerReferences[0].BlockOwnerDeletion = boolPtr(false)
		}), want: written},
		{name: "a second owner reference", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.OwnerReferences = append(g.OwnerReferences, metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: "x", UID: "x-uid"})
		}), want: written},
		{name: "a member count off by one", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.Spec.MinMember++
		}), want: written},
		{name: "a timeout while the grace is zero", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.Spec.ScheduleTimeoutSeconds = int32Ptr(300)
		}), want: written},
		{name: "a timeout that is not the bounded grace", change: func(t *testing.T, f *podGroupPassFixture) {
			f.input.UnschedulableGrace = 5 * time.Minute
			f.gangGroup(t, decisionGang).Spec.ScheduleTimeoutSeconds = int32Ptr(299)
		}, want: written},
		{name: "no timeout while the grace is bounded", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.input.UnschedulableGrace = 5 * time.Minute
		}, want: written},
		{name: "no key recorded while the pods prove one", change: group(func(g *schedulingv1alpha1.PodGroup) {
			delete(g.Annotations, query.AnnotationTopologyKey)
		}), want: written},
		{name: "another key recorded than the pods prove", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.Annotations[query.AnnotationTopologyKey] = "topology.example.com/zone"
		}), want: written},
		{name: "an empty key recorded while the pods prove one", change: group(func(g *schedulingv1alpha1.PodGroup) {
			g.Annotations[query.AnnotationTopologyKey] = ""
		}), want: written},
		{name: "a leader-only gang under no key whose group records an empty key", change: func(t *testing.T, f *podGroupPassFixture) {
			f.plan.TopologyKey = ""
			f.removeGangPods(decisionGang, true)
			f.gangGroup(t, decisionGang).Annotations[query.AnnotationTopologyKey] = ""
		}, want: gangDecision{needed: true, key: ""}},
		{name: "an empty gang whose group records another key than the plan's", change: func(t *testing.T, f *podGroupPassFixture) {
			f.removeGangPods(decisionGang, false)
			f.gangGroup(t, decisionGang).Annotations[query.AnnotationTopologyKey] = "topology.example.com/zone"
		}, want: written},
		{name: "an empty gang under no key whose group records one", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.plan.TopologyKey = ""
			f.removeGangPods(decisionGang, false)
		}, want: gangDecision{needed: true, key: ""}},
		{name: "a free name", change: func(_ *testing.T, f *podGroupPassFixture) {
			f.removeGangGroup(decisionGang)
		}, want: written},
		{name: "another owner's group, which the cache's index does not show", change: func(t *testing.T, f *podGroupPassFixture) {
			f.gangGroup(t, decisionGang).OwnerReferences[0].UID = "someone-else-uid"
		}, want: written},
	}
}

// refusedDecisions are the pictures the pass cannot decide a write on: a
// name this owner cannot write, and pods whose topology no group can
// describe.
func refusedDecisions() []writeDecisionCase {
	live := func(mutate func(group *schedulingv1alpha1.PodGroup)) func(t *testing.T, f *podGroupPassFixture) {
		return func(t *testing.T, f *podGroupPassFixture) { f.changeLiveGroup(t, decisionGang, mutate) }
	}
	return []writeDecisionCase{
		{name: "a terminating group", change: func(t *testing.T, f *podGroupPassFixture) {
			now := metav1.Now()
			group := f.gangGroup(t, decisionGang)
			group.DeletionTimestamp = &now
			group.Finalizers = []string{"example.com/hold"}
		}, wantErr: podgroup.ErrPodGroupTerminating},
		{name: "another owner's group on the live read", change: live(func(g *schedulingv1alpha1.PodGroup) {
			g.OwnerReferences[0].UID = "someone-else-uid"
		}), wantErr: podgroup.ErrPodGroupOwnershipConflict},
		{name: "a group with no owner reference on the live read", change: live(func(g *schedulingv1alpha1.PodGroup) {
			g.OwnerReferences = nil
		}), wantErr: podgroup.ErrPodGroupOwnershipConflict},
		{name: "a group whose owner reference is not the controller on the live read", change: live(func(g *schedulingv1alpha1.PodGroup) {
			g.OwnerReferences[0].Controller = boolPtr(false)
		}), wantErr: podgroup.ErrPodGroupOwnershipConflict},
		{name: "the first worker on another key", change: func(t *testing.T, f *podGroupPassFixture) {
			f.setWorkerTermKey(t, decisionGang, 0, "topology.example.com/zone")
		}, wantMessage: "conflicting live topology keys"},
		{name: "the last worker on another key", change: func(t *testing.T, f *podGroupPassFixture) {
			f.setWorkerTermKey(t, decisionGang, 1, "topology.example.com/zone")
		}, wantMessage: "conflicting live topology keys"},
		{name: "a leader-only gang under a key whose group records none", change: func(t *testing.T, f *podGroupPassFixture) {
			f.removeGangPods(decisionGang, true)
			f.gangGroup(t, decisionGang).Annotations = nil
		}, wantMessage: "cannot prove active topology"},
	}
}

// TestGangWriteDecision_OnTheCachesPicture holds the decision the pass
// makes for one gang on the cache's groups and pods: a group at rest,
// whatever else it carries, needs no write and keeps its key; a group with
// one owned field off the plan's value, or a free name, is written, with
// the pods' key while they stand; a name this owner cannot write and pods
// on two keys refuse the decision with the error the build reports.
func TestGangWriteDecision_OnTheCachesPicture(t *testing.T) {
	var cases []writeDecisionCase
	cases = append(cases, settledDecisions()...)
	cases = append(cases, writtenDecisions()...)
	cases = append(cases, refusedDecisions()...)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newPodGroupPassFixture(t, decisionShape, true)
			tc.change(t, f)
			got := f.decideGang(t, decisionGang)
			switch {
			case tc.wantErr != nil:
				if !errors.Is(got.err, tc.wantErr) {
					t.Fatalf("decision error %v, want %v", got.err, tc.wantErr)
				}
			case tc.wantMessage != "":
				if got.err == nil || !strings.Contains(got.err.Error(), tc.wantMessage) {
					t.Fatalf("decision error %v, want one saying %q", got.err, tc.wantMessage)
				}
			default:
				if got.err != nil {
					t.Fatalf("decision error %v, want none", got.err)
				}
				if got.needed != tc.want.needed || got.key != tc.want.key {
					t.Fatalf("decision needed=%t key=%q, want needed=%t key=%q", got.needed, got.key, tc.want.needed, tc.want.key)
				}
			}
			if n := f.writes.Count(); n != 0 {
				t.Fatalf("the decision wrote %d times; want none", n)
			}
		})
	}
}

// TestGangWrite_AtRestWritesNothingAndKeepsTheGroup: the write of a gang at
// rest sends nothing, publishes the key the group records, and leaves the
// inventory's entry for the name as it was.
func TestGangWrite_AtRestWritesNothingAndKeepsTheGroup(t *testing.T) {
	f := newPodGroupPassFixture(t, decisionShape, true)
	pass := f.decisionPass(t)
	for _, write := range pass.undecidedWrites(t) {
		before, found := pass.inventory.ByName(write.name)
		if !found {
			t.Fatalf("gang %d: the inventory holds no %s", write.inst.Index, write.name)
		}
		key, err := write.write(context.Background())
		if err != nil {
			t.Fatalf("gang %d: write: %v", write.inst.Index, err)
		}
		if key != podGroupPassTopologyKey {
			t.Fatalf("gang %d: published %q, want the group's %q", write.inst.Index, key, podGroupPassTopologyKey)
		}
		after, found := pass.inventory.ByName(write.name)
		if !found || after.UID != before.UID || !equality(after, before) {
			t.Fatalf("gang %d: the inventory's entry changed under a write at rest", write.inst.Index)
		}
	}
	if n := f.writes.Count(); n != 0 {
		t.Fatalf("writes at rest sent %d times; want none", n)
	}
}

// equality reads two groups as the apiserver's semantic compare does.
func equality(a, b *schedulingv1alpha1.PodGroup) bool {
	return a.Name == b.Name && a.Namespace == b.Namespace &&
		podgroup.WriteNeeded(a, b, true) == false && podgroup.TopologyKeyOf(a) == podgroup.TopologyKeyOf(b)
}

// TestGangWriteDecisionAtRestStaysWithinBudget holds the cost of deciding
// a gang at rest to its golden: the allocations of asking every gang of a
// Component at rest whether its group needs a write, on the cache's
// groups and pods, and of the write that follows and sends nothing.
func TestGangWriteDecisionAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "gang_write_decision_allocations.json"), *updateGangWriteDecisionGoldens)
	defer golden.Close()
	for _, shape := range podGroupPassShapes() {
		f := newPodGroupPassFixture(t, shape, true)
		writes := f.decisionPass(t).undecidedWrites(t)
		golden.Check(shape.name+"/decision/allocations", func() {
			for _, write := range writes {
				undecided := *write
				if _, _, err := undecided.needed(); err != nil {
					t.Fatalf("needed: %v", err)
				}
			}
		})
		for _, write := range writes {
			needed, key, err := write.needed()
			if err != nil || needed || key != podGroupPassTopologyKey {
				t.Fatalf("gang %d at rest: needed=%t key=%q err=%v; want no write on %q", write.inst.Index, needed, key, err, podGroupPassTopologyKey)
			}
		}
		golden.Check(shape.name+"/write-at-rest/allocations", func() {
			for _, write := range writes {
				decided := *write
				if _, err := decided.write(context.Background()); err != nil {
					t.Fatalf("write: %v", err)
				}
			}
		})
		if n := f.writes.Count(); n != 0 {
			t.Fatalf("%s: writes at rest sent %d times; want none", shape.name, n)
		}
	}
}
