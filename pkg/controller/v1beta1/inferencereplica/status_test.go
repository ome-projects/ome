package inferencereplica

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/obsmetrics"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// writeStatus runs aggregateAndWriteStatus for tests that only care about the
// write outcome, discarding the availability wake. ir is the replica as the
// pass began, so its rows are the Instances the pass started with.
func writeStatus(r *Reconciler, ir *v1beta1.InferenceReplica, plan workloadtypes.ComponentPlan, target *appsv1.ControllerRevision, holdObserved bool, hold *workloadtypes.RolloutHold) error {
	pods, err := listComponentPods(context.Background(), r.Client, ir)
	if err != nil {
		return err
	}
	_, err = r.aggregateAndWriteStatus(context.Background(), ir, pods, nil, plan, target, nil, holdObserved, hold, instanceIndices(ir.Status.InstanceStatuses))
	return err
}

func materializeInlinePublicationStatuses(t *testing.T, insts []v1beta1.OMENativeInstanceStatus, byIndex map[int32][]*corev1.Pod, availableByPod map[string]struct{}) []v1beta1.OMENativeInstanceStatus {
	t.Helper()
	observation, err := workload.NewOwnedPublicationObservation(
		v1beta1convert.InstanceStatusSliceToWorkload(insts),
		workload.NewCachedSelectorPodObservation(nil, byIndex),
		availableByPod, workloadstatus.AvailabilityWindow{},
	)
	if err != nil {
		t.Fatalf("build publication observation: %v", err)
	}
	statuses, err := observation.TakeInlineV1Statuses()
	if err != nil {
		t.Fatalf("materialize publication status: %v", err)
	}
	return v1beta1convert.InstanceStatusSliceFromWorkload(statuses)
}

// TestPublicationObservation_StampsLivePodState pins the
// per-Instance projection: handed a (status slice, by-index pod
// map, available-pod set) tuple, it stamps each Instance's per-pod
// counters off the live pod state. This is the load-bearing step that
// lets the downstream publication classifier see the
// real pod state instead of a Phase-only proxy.
//
// Regression guard: an IR aggregator that never populates per-Instance
// ReadyPodCount makes downstream rollups read zero on every Instance
// even when the underlying pods are ContainersReady. This test pins
// the exact counter-write contract so a future refactor can't silently
// drop it.
func TestPublicationObservation_StampsLivePodState(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	pod0.Spec.NodeName = "node-a"
	pod1 := podForIR(ir, 1, "default", 0, false, false)
	insts := []v1beta1.OMENativeInstanceStatus{
		// Pretend the legacy Phase signal lags reality: Instance 0
		// still Phase=Updating from a prior reconcile, but its pod is
		// already ContainersReady + serving. The fix should report
		// ReadyPodCount=1 / ServingPodCount=1 / AvailablePodCount=1
		// off the live pod state regardless of Phase.
		{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, PodCount: 0, ReadyPodCount: 0},
		// Pending Instance with a pod that hasn't flipped Ready —
		// counters should all be zero except PodCount.
		{Index: 1, Phase: v1beta1.OMENativeInstancePending, PodCount: 0, ReadyPodCount: 0},
	}
	byIndex := map[int32][]*corev1.Pod{
		0: {pod0},
		1: {pod1},
	}
	availableByPod := map[string]struct{}{pod0.Name: {}}

	insts = materializeInlinePublicationStatuses(t, insts, byIndex, availableByPod)

	g.Expect(insts[0].PodCount).To(gomega.Equal(int32(1)),
		"Instance 0 has 1 live pod")
	g.Expect(insts[0].ReadyPodCount).To(gomega.Equal(int32(1)),
		"Instance 0's pod is ContainersReady; ReadyPodCount must be 1 even though Phase=Updating")
	g.Expect(insts[0].ServingPodCount).To(gomega.Equal(int32(1)),
		"Instance 0's pod has serving=True; ServingPodCount must be 1")
	g.Expect(insts[0].AvailablePodCount).To(gomega.Equal(int32(1)),
		"Instance 0's pod is in the available EndpointSlice set")
	g.Expect(insts[0].NodesOccupied).To(gomega.Equal([]string{"node-a"}),
		"NodesOccupied must reflect the scheduling node")

	g.Expect(insts[1].PodCount).To(gomega.Equal(int32(1)),
		"Instance 1 has 1 live pod (not yet Ready)")
	g.Expect(insts[1].ReadyPodCount).To(gomega.Equal(int32(0)),
		"Instance 1's pod is not ContainersReady")
	g.Expect(insts[1].AvailablePodCount).To(gomega.Equal(int32(0)),
		"Instance 1's pod is not in the available set")
}

// TestPublicationObservation_EmptyPodSet pins the no-pods edge
// case: an Instance with zero matching pods (e.g., post-drain pre-
// recreate, scale-down victim mid-delete) must end up with all-zero
// counters. Catches a future bug where the loop accidentally retains
// stale counter values from a prior reconcile.
func TestPublicationObservation_EmptyPodSet(t *testing.T) {
	g := gomega.NewWithT(t)
	insts := []v1beta1.OMENativeInstanceStatus{
		// Stale stamps from a prior reconcile when this Instance had pods.
		{Index: 0, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, AvailablePodCount: 1,
			NodesOccupied: []string{"node-x"}},
	}
	insts = materializeInlinePublicationStatuses(t, insts, map[int32][]*corev1.Pod{}, map[string]struct{}{})

	g.Expect(insts[0].PodCount).To(gomega.BeZero())
	g.Expect(insts[0].ReadyPodCount).To(gomega.BeZero())
	g.Expect(insts[0].ServingPodCount).To(gomega.BeZero())
	g.Expect(insts[0].AvailablePodCount).To(gomega.BeZero())
	g.Expect(insts[0].NodesOccupied).To(gomega.BeNil(),
		"NodesOccupied must round-trip nil ↔ nil rather than nil ↔ empty-slice")
}

// TestPublicationObservation_Admitted verifies the Admitted signal
// is computed correctly: true when the Instance has pods and none carry
// an admission scheduling gate (Kueue has granted quota), false while
// gated/queued or before pods exist. Used by the multi-cluster control
// plane to decide the fan-out race winner.
func TestPublicationObservation_Admitted(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 3)

	// Index 0 → one normal (ungated) running pod
	pod0 := podForIR(ir, 0, "default", 0, true, true)

	// Index 1 → one pod with Kueue admission gate still present (queued)
	pod1 := podForIR(ir, 1, "default", 0, false, false)
	pod1.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}}

	// Index 2 → no pods (empty instance)

	insts := []v1beta1.OMENativeInstanceStatus{
		{Index: 0},
		{Index: 1},
		{Index: 2},
	}
	byIndex := map[int32][]*corev1.Pod{
		0: {pod0},
		1: {pod1},
		// 2: no entry (zero pods)
	}

	insts = materializeInlinePublicationStatuses(t, insts, byIndex, nil)

	g.Expect(insts[0].Admitted).To(gomega.BeTrue(),
		"Instance 0 has a pod and it is not admission-gated → Admitted=true")
	g.Expect(insts[1].Admitted).To(gomega.BeFalse(),
		"Instance 1's pod still carries the Kueue admission gate → Admitted=false")
	g.Expect(insts[2].Admitted).To(gomega.BeFalse(),
		"Instance 2 has no pods yet → Admitted=false")
}

func TestAggregateAndWriteStatusPersistsCompactRowsAndMirrorsCurrentObservations(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("model-engine", "default", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
		ReadyPodCount: 9, ScheduledPodCount: 9, NodesOccupied: []string{"legacy-node"},
	}}
	pod := podForIR(ir, 0, "default", 0, true, true)
	pod.Spec.NodeName = "node-a"
	// The Node the pod is bound to exists: a pod on a Node the cluster does
	// not hold is gone for the counters.
	r, stored := newReconciler(t, ir, pod, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}})
	statusWrites := 0
	r.Client = interceptor.NewClient(stored.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			assertCompactInferenceReplicaWrite(t, obj)
			statusWrites++
			return c.SubResource(subresource).Update(ctx, obj, opts...)
		},
	})
	r.APIReader = r.Client
	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{{
			Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		}},
	}

	g.Expect(writeStatus(r, ir, plan, nil, false, nil)).To(gomega.Succeed())
	got := &v1beta1.InferenceReplica{}
	g.Expect(stored.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses[0].Admitted).To(gomega.BeTrue())
	g.Expect(got.Status.InstanceStatuses[0].PodCount).To(gomega.Equal(int32(1)))
	g.Expect(got.Status.InstanceStatuses[0].ServingPodCount).To(gomega.Equal(int32(1)))
	g.Expect(got.Status.InstanceStatuses[0].ReadyPodCount).To(gomega.BeZero())
	g.Expect(got.Status.InstanceStatuses[0].ScheduledPodCount).To(gomega.BeZero())
	g.Expect(got.Status.InstanceStatuses[0].NodesOccupied).To(gomega.BeNil())
	g.Expect(got.Status.ReadyReplicas).To(gomega.Equal(int32(1)),
		"component readiness is computed from the current Pod observation")
	g.Expect(ir.Status.InstanceStatuses[0].Admitted).To(gomega.BeFalse(),
		"the caller snapshot retains its reconcile-entry admission value")
	g.Expect(ir.Status.InstanceStatuses[0].ReadyPodCount).To(gomega.Equal(int32(1)))
	g.Expect(ir.Status.InstanceStatuses[0].ScheduledPodCount).To(gomega.Equal(int32(1)))
	g.Expect(ir.Status.InstanceStatuses[0].NodesOccupied).To(gomega.Equal([]string{"node-a"}),
		"same-pass observations remain available without being persisted")

	rvAfterCompaction := got.ResourceVersion
	g.Expect(writeStatus(r, got.DeepCopy(), plan, nil, false, nil)).To(gomega.Succeed())
	steady := &v1beta1.InferenceReplica{}
	g.Expect(stored.Get(context.Background(), client.ObjectKeyFromObject(ir), steady)).To(gomega.Succeed())
	g.Expect(steady.ResourceVersion).To(gomega.Equal(rvAfterCompaction),
		"a steady compact publication must perform zero status writes")
	g.Expect(statusWrites).To(gomega.Equal(1),
		"legacy compaction writes once and the steady compact pass writes nothing")
}

// TestAggregateAndWriteStatus_DemotesReadyRowWithoutPods pins the
// aggregator's half of the rule: a persisted Ready row whose pod is gone is
// written back as Pending in the same status write that publishes its zero
// pod count, under every restart policy; the caller's snapshot mirrors the
// demotion, and the next steady pass writes nothing. The running revision
// stays on the row: the return to Ready is the lifecycle promote's, and
// under RecreateInstanceOnPodRestart the restart pass rebuilds at it.
func TestAggregateAndWriteStatus_DemotesReadyRowWithoutPods(t *testing.T) {
	tests := []struct {
		name   string
		policy workloadtypes.RestartPolicy
		want   v1beta1.OMENativeInstancePhase
	}{
		{name: "create-owned pod loss publishes Pending", policy: workloadtypes.RestartPolicyNone, want: v1beta1.OMENativeInstancePending},
		{name: "restart-owned pod loss publishes Pending", policy: workloadtypes.RestartPolicyRecreateInstance, want: v1beta1.OMENativeInstancePending},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			ir := baselineIR("model-engine", "default", 1)
			readySince := metav1.NewTime(time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC))
			ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
				Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
				RunningRevision: "rev-a", ReadySince: &readySince,
			}}
			r, stored := newReconciler(t, ir)
			plan := workloadtypes.ComponentPlan{
				Component:     v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
				Replicas:      1,
				RestartPolicy: test.policy,
				Instances: []workloadtypes.InstancePlan{{
					Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
				}},
			}

			g.Expect(writeStatus(r, ir, plan, nil, false, nil)).To(gomega.Succeed())
			got := &v1beta1.InferenceReplica{}
			g.Expect(stored.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
			g.Expect(got.Status.InstanceStatuses[0].Phase).To(gomega.Equal(test.want))
			g.Expect(got.Status.InstanceStatuses[0].PodCount).To(gomega.BeZero())
			g.Expect(got.Status.InstanceStatuses[0].RunningRevision).To(gomega.Equal("rev-a"),
				"the running revision survives the demotion: it is what a repair rebuilds at")
			g.Expect(got.Status.InstanceStatuses[0].ReadySince).NotTo(gomega.BeNil())
			g.Expect(got.Status.InstanceStatuses[0].ReadySince.Time).To(gomega.BeTemporally("==", readySince.Time),
				"the ready anchor survives the demotion; the next promote re-stamps it")
			g.Expect(got.Status.ReadyReplicas).To(gomega.BeZero())
			g.Expect(ir.Status.InstanceStatuses[0].Phase).To(gomega.Equal(test.want),
				"the caller's snapshot mirrors the published phase")

			steadyRV := got.ResourceVersion
			g.Expect(writeStatus(r, got.DeepCopy(), plan, nil, false, nil)).To(gomega.Succeed())
			steady := &v1beta1.InferenceReplica{}
			g.Expect(stored.Get(context.Background(), client.ObjectKeyFromObject(ir), steady)).To(gomega.Succeed())
			g.Expect(steady.ResourceVersion).To(gomega.Equal(steadyRV),
				"a steady publication performs no status write")
		})
	}
}

func TestMirrorInstanceCountersUsesTransientPublicationIntersection(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
		{Index: 3, Phase: v1beta1.OMENativeInstanceDeleting, Admitted: true, PodCount: 9, NodesOccupied: []string{"old-node"}},
		{Index: 9, Phase: v1beta1.OMENativeInstanceReady, PodCount: 7, ReadyPodCount: 6},
		{Index: 1, Phase: v1beta1.OMENativeInstanceUpdating},
		{Index: 5, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ReadyPodCount: 1},
	}}
	publication := []workloadtypes.InstanceStatus{
		{Index: 1, Phase: workloadtypes.InstancePhaseUpdating, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ScheduledPodCount: 1, AvailablePodCount: 1, NodesOccupied: []string{"node-a"}},
		{Index: 3, Phase: workloadtypes.InstancePhaseDeleting, PodCount: 2, ReadyPodCount: 2, NodesOccupied: []string{"superseded"}},
		{Index: 3, Phase: workloadtypes.InstancePhaseDeleting, PodCount: 4, ReadyPodCount: 3, ServingPodCount: 2, ScheduledPodCount: 4, AvailablePodCount: 1},
		{Index: 5, Phase: workloadtypes.InstancePhasePending},
		{Index: 7, Phase: workloadtypes.InstancePhaseReady, PodCount: 1, ReadyPodCount: 1},
	}

	mirrorInstanceCounters(status, publication)

	g.Expect(status.InstanceStatuses[0]).To(gomega.Equal(v1beta1.OMENativeInstanceStatus{
		Index: 3, Phase: v1beta1.OMENativeInstanceDeleting, Admitted: true,
		PodCount: 4, ReadyPodCount: 3, ServingPodCount: 2, ScheduledPodCount: 4, AvailablePodCount: 1,
	}), "the last duplicate publication row wins without changing lifecycle or admission")
	g.Expect(status.InstanceStatuses[1]).To(gomega.Equal(v1beta1.OMENativeInstanceStatus{
		Index: 9, Phase: v1beta1.OMENativeInstanceReady, PodCount: 7, ReadyPodCount: 6,
	}), "caller-only rows remain untouched")
	g.Expect(status.InstanceStatuses[2].Phase).To(gomega.Equal(v1beta1.OMENativeInstanceUpdating))
	g.Expect(status.InstanceStatuses[2].NodesOccupied).To(gomega.Equal([]string{"node-a"}))
	g.Expect(status.InstanceStatuses[3]).To(gomega.Equal(v1beta1.OMENativeInstanceStatus{
		Index: 5, Phase: v1beta1.OMENativeInstancePending,
	}), "the published phase is mirrored with the counters, so a demotion shows on the caller's snapshot")

	publication[0].NodesOccupied[0] = "mutated"
	g.Expect(status.InstanceStatuses[2].NodesOccupied).To(gomega.Equal([]string{"node-a"}),
		"mirrored node slices must not alias the transient publication")
	mirrorInstanceCounters(nil, publication)
}

// TestAggregateStatus_AvailableReplicas_MatchesReadyWithEndpointSlices
// pins the AvailableReplicas counter via the end-to-end Reconcile path.
// With pods ContainersReady AND published as Ready in the per-Component
// headless Service's EndpointSlice, AvailableReplicas should collapse
// onto ReadyReplicas. The aggregator reads availability off the slice,
// not off pod readiness.
//
// AvailableReplicas does not always mirror ReadyReplicas — the two CAN
// diverge, see TestAggregateStatus_AvailableReplicas_ZeroWhenSliceNotReady —
// so the surface tested here is "with EndpointSlices published Ready, the
// two match".
func TestAggregateStatus_AvailableReplicas_MatchesReadyWithEndpointSlices(t *testing.T) {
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
	slice0 := sliceForIRPod(ir, pod0, true)
	slice1 := sliceForIRPod(ir, pod1, true)
	r, c := newReconciler(t, ir, pod0, pod1, pod2, slice0, slice1)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())
	g.Expect(got.Status.ReadyReplicas).To(gomega.Equal(int32(2)),
		"ReadyReplicas should be 2 (two pods ContainersReady)")
	g.Expect(got.Status.AvailableReplicas).To(gomega.Equal(int32(2)),
		"AvailableReplicas should match ReadyReplicas when EndpointSlices publish both pods Ready")
}

// TestReconcile_WakesWhenMinReadyWindowElapses pins the requeue that keeps
// the windowed Available counters current: a pod in rotation and Ready but
// still inside spec.minReadySeconds crosses the window with no watch event,
// so the reconcile result must wake exactly when the earliest such pod does.
// A pod past the window, or a zero window, schedules nothing.
func TestReconcile_WakesWhenMinReadyWindowElapses(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	reconcile := func(t *testing.T, minReadySeconds int32, readyAt time.Time) (ctrl.Result, *v1beta1.InferenceReplica) {
		t.Helper()
		g := gomega.NewWithT(t)
		ir := baselineIR("llama-engine", "prod", 1)
		ir.Spec.MinReadySeconds = minReadySeconds
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
				PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0},
		}
		pod0 := podForIR(ir, 0, "default", 0, true, true)
		// The row is steady-state on the target, which the engine reads
		// from the pod's revision-hash label; without it the update
		// trigger rolls the row and the wake under test never applies.
		pod0.Labels[query.LabelRevisionHash] =
			query.RevisionHashFromControllerRevisionName(targetRevisionNameFor(t, ir))
		for i := range pod0.Status.Conditions {
			if pod0.Status.Conditions[i].Type == corev1.PodReady {
				pod0.Status.Conditions[i].LastTransitionTime = metav1.NewTime(readyAt)
			}
		}
		slice0 := sliceForIRPod(ir, pod0, true)
		r, c := newReconciler(t, ir, pod0, slice0)
		r.Clock = clocktesting.NewFakeClock(now)

		result, err := r.Reconcile(context.Background(), ctrl.Request{
			NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		got := &v1beta1.InferenceReplica{}
		g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
		return result, got
	}

	t.Run("inside the window wakes at the remaining window", func(t *testing.T) {
		g := gomega.NewWithT(t)
		result, got := reconcile(t, 20, now.Add(-5*time.Second))
		g.Expect(got.Status.ReadyReplicas).To(gomega.Equal(int32(1)))
		g.Expect(got.Status.AvailableReplicas).To(gomega.BeZero(),
			"a pod inside the window is Ready but not yet Available")
		g.Expect(result.RequeueAfter).To(gomega.Equal(15*time.Second),
			"the reconcile must wake exactly when the pod crosses the window")
	})

	t.Run("past the window schedules nothing", func(t *testing.T) {
		g := gomega.NewWithT(t)
		result, got := reconcile(t, 20, now.Add(-30*time.Second))
		g.Expect(got.Status.AvailableReplicas).To(gomega.Equal(int32(1)))
		g.Expect(result.RequeueAfter).To(gomega.BeZero())
	})

	t.Run("zero window schedules nothing", func(t *testing.T) {
		g := gomega.NewWithT(t)
		result, got := reconcile(t, 0, now.Add(-5*time.Second))
		g.Expect(got.Status.AvailableReplicas).To(gomega.Equal(int32(1)),
			"a zero window makes Available the same as Ready and in rotation")
		g.Expect(result.RequeueAfter).To(gomega.BeZero())
	})
}

// TestAggregateStatus_AvailableReplicas_ZeroWhenSliceNotReady pins the
// EndpointSlice-gated availability semantic: a pod ContainersReady but
// NOT yet in any EndpointSlice's Ready endpoints reads
// AvailablePodCount=0 → AvailableReplicas=0, while ReadyReplicas still
// reports 1.
//
// This is the "newly-Ready pod hasn't been picked up by kube-proxy
// yet" window — operators get a useful signal that the pod is alive
// but not in rotation, so the kube-proxy lag stays visible.
func TestAggregateStatus_AvailableReplicas_ZeroWhenSliceNotReady(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	// EndpointSlice publishes the endpoint as Ready=false (kube-proxy
	// hasn't picked it up yet).
	slice0 := sliceForIRPod(ir, pod0, false)
	r, c := newReconciler(t, ir, pod0, slice0)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())
	g.Expect(got.Status.ReadyReplicas).To(gomega.Equal(int32(1)),
		"ReadyReplicas counts the ContainersReady pod regardless of EndpointSlice state")
	g.Expect(got.Status.AvailableReplicas).To(gomega.Equal(int32(0)),
		"AvailableReplicas waits for EndpointSlice Ready=true (kube-proxy gate)")
}

// TestAggregateStatus_AvailableReplicas_ZeroWhenPodNotReadyOnHeadlessSlice
// pins Available to the pod's own Ready condition. The Component's headless
// Service publishes not-ready addresses for peer discovery, so the
// EndpointSlice controller marks every live pod's endpoint Ready and reports
// the pod's real readiness only as Serving. A pod still starting, or one
// taken out of rotation, is not Available while its endpoint reads Ready.
func TestAggregateStatus_AvailableReplicas_ZeroWhenPodNotReadyOnHeadlessSlice(t *testing.T) {
	tests := []struct {
		name      string
		phase     v1beta1.OMENativeInstancePhase
		ready     bool
		wantReady int32
	}{
		{name: "pod still starting", phase: v1beta1.OMENativeInstanceCreating, ready: false, wantReady: 0},
		{name: "pod out of rotation", phase: v1beta1.OMENativeInstanceReady, ready: true, wantReady: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			ir := baselineIR("llama-engine", "prod", 1)
			ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Incarnation: 1, Phase: test.phase, PodCount: 1, ActiveOrdinal: 0},
			}
			pod0 := podForIR(ir, 0, "default", 0, test.ready, false)
			slice0 := sliceForIRPod(ir, pod0, true)
			slice0.Endpoints[0].Conditions.Serving = ptr.To(false)
			r, c := newReconciler(t, ir, pod0, slice0)

			_, err := r.Reconcile(context.Background(), ctrl.Request{
				NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
			})
			g.Expect(err).NotTo(gomega.HaveOccurred())

			got := &v1beta1.InferenceReplica{}
			g.Expect(c.Get(context.Background(),
				types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
				got)).To(gomega.Succeed())
			g.Expect(got.Status.ReadyReplicas).To(gomega.Equal(test.wantReady),
				"ReadyReplicas counts ContainersReady pods")
			g.Expect(got.Status.AvailableReplicas).To(gomega.BeZero(),
				"a pod whose Ready condition is not True is not Available, whatever its endpoint reads")
		})
	}
}

// TestAggregateStatus_ReadyCondition_TrueWhenAllReady_RolloutDone pins
// the happy-path Ready=True branch: ReadyReplicas == Replicas AND
// CurrentRevision == UpdateRevision → Ready=True/AllInstancesReady.
//
// Tests computeReadyCondition directly because the full-Reconcile path
// is sensitive to the exact ControllerRevision-name shape the workload
// pipeline computes. The helper is the load-bearing logic; the
// integration test TestAggregateStatus_AvailableReplicas_MatchesReadyForSimpleCase
// covers the Reconcile-side wiring.
func TestAggregateStatus_ReadyCondition_TrueWhenAllReady_RolloutDone(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:        1,
		ReadyReplicas:   1,
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-a",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
		},
	}
	cond := computeReadyCondition(status, nil, nil, nil)
	g.Expect(cond.Type).To(gomega.Equal(InferenceReplicaConditionReady))
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue),
		"Ready=True when ReadyReplicas == Replicas AND CurrentRevision == UpdateRevision")
	g.Expect(cond.Reason).To(gomega.Equal(ReasonAllInstancesReady))
}

// TestAggregateStatus_ReadyCondition_UnknownDuringRollout pins the
// in-flight-rollout branch: CurrentRevision != UpdateRevision →
// Ready=Unknown/RolloutInProgress.
//
// The explicit Unknown status (not False) is load-bearing: operators
// running `kubectl wait --for=condition=Ready` see "still churning,
// check back" instead of a False that would short-circuit their wait.
func TestAggregateStatus_ReadyCondition_UnknownDuringRollout(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:             2,
		ReadyReplicas:        1,
		UpdatedReadyReplicas: 1,
		CurrentRevision:      "rev-a",
		UpdateRevision:       "rev-b",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-b"},
			{Index: 1, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: "rev-a",
				TargetRevision: "rev-b"},
		},
	}
	cond := computeReadyCondition(status, nil, nil, nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionUnknown),
		"Ready=Unknown while CurrentRevision != UpdateRevision (rollout in flight)")
	g.Expect(cond.Reason).To(gomega.Equal(ReasonRolloutInProgress))
}

// TestAggregateStatus_ReadyCondition_StagedAtPartition pins the
// staged branch: a static rollingUpdate.partition holds Instances on the
// prior revision by design (CurrentRevision != UpdateRevision forever), so
// Ready must be True/Staged — NOT Unknown/RolloutInProgress.
func TestAggregateStatus_ReadyCondition_StagedAtPartition(t *testing.T) {
	g := gomega.NewWithT(t)
	part := int32(1)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:             3,
		ReadyReplicas:        3,
		UpdatedReadyReplicas: 2,
		CurrentRevision:      "rev-a",
		UpdateRevision:       "rev-b",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-b"},
			{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-b"},
			{Index: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a"}, // held by partition
		},
	}
	cond := computeReadyCondition(status, nil, nil, &v1beta1.InferenceReplicaPacing{Partition: &part})
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue),
		"Ready=True when converged to a static partition (2 on target + 1 held, all Ready)")
	g.Expect(cond.Reason).To(gomega.Equal(ReasonStaged))

	// Not yet converged (held instance still updating) → back to RolloutInProgress.
	status.InstanceStatuses[2].Phase = v1beta1.OMENativeInstanceUpdating
	status.ReadyReplicas = 2
	cond = computeReadyCondition(status, nil, nil, &v1beta1.InferenceReplicaPacing{Partition: &part})
	g.Expect(cond.Reason).To(gomega.Equal(ReasonRolloutInProgress),
		"not staged until the partitioned shape is fully reached")
}

// TestAggregateStatus_ReadyCondition_StagedReadsSamePartitionAsPlan pins
// that the Staged decision reads the partition from the same sources, in
// the same order, as the engine's hold: the projected spec.pacing.partition
// (a canary step) first, else the user's lifecycle rollingUpdate partition.
// A held canary step therefore reports Ready=True/Staged, and so does a
// user partition with no canary; a pacing partition that disagrees with the
// user's is the one the condition describes.
func TestAggregateStatus_ReadyCondition_StagedReadsSamePartitionAsPlan(t *testing.T) {
	g := gomega.NewWithT(t)
	one, two := int32(1), int32(2)
	staged := func() *v1beta1.InferenceReplicaStatus {
		return &v1beta1.InferenceReplicaStatus{
			Replicas:             3,
			ReadyReplicas:        3,
			UpdatedReadyReplicas: 2,
			CurrentRevision:      "rev-a",
			UpdateRevision:       "rev-b",
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-b"},
				{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-b"},
				{Index: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a"},
			},
		}
	}
	userPartition := func(p int32) *v1beta1.LifecycleSpec {
		return &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
			RollingUpdate: &v1beta1.RollingUpdate{Partition: &p}}}
	}

	// Canary step held at partition 1, no user partition: Staged.
	cond := computeReadyCondition(staged(), nil, nil, &v1beta1.InferenceReplicaPacing{Partition: &one})
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue))
	g.Expect(cond.Reason).To(gomega.Equal(ReasonStaged))

	// User partition 1 with no canary: the engine holds one Instance, so
	// the condition must call that Staged too.
	cond = computeReadyCondition(staged(), nil, userPartition(1), nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue),
		"a user rollingUpdate.partition is the partition the engine holds at when no canary projects one")
	g.Expect(cond.Reason).To(gomega.Equal(ReasonStaged))

	// Canary step partition 1 over a user partition 2: the pacing value is
	// the one the engine held at, so the 1-held shape is Staged.
	cond = computeReadyCondition(staged(), nil, userPartition(2), &v1beta1.InferenceReplicaPacing{Partition: &one})
	g.Expect(cond.Reason).To(gomega.Equal(ReasonStaged),
		"the projected pacing partition, not the user's, decides the staged shape")

	// Canary partition 0 (released) over a user partition 1: the engine
	// rolls every Instance, so a 1-held shape is still in progress.
	zero := int32(0)
	cond = computeReadyCondition(staged(), nil, userPartition(1), &v1beta1.InferenceReplicaPacing{Partition: &zero})
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionUnknown),
		"an explicit pacing partition 0 releases every Instance even over a user partition")
	g.Expect(cond.Reason).To(gomega.Equal(ReasonRolloutInProgress))

	// A pacing partition of two over one Instance still on the prior
	// revision holds that one Instance, the only one it can, and the member
	// rests staged; the message names the shortfall.
	cond = computeReadyCondition(staged(), nil, nil, &v1beta1.InferenceReplicaPacing{Partition: &two})
	g.Expect(cond.Reason).To(gomega.Equal(ReasonStaged),
		"a partition above the count still on the prior revision holds every one of them and the member rests")
	g.Expect(cond.Message).To(gomega.HaveSuffix("1 held on the prior revision (1 fewer than the partition asks for)"))
}

// TestAggregateStatus_ReadyCondition_FalseOnStuck pins the
// stuck-replica-count branch: ReadyReplicas < Replicas with
// CurrentRevision == UpdateRevision (no rollout in flight) →
// Ready=False/ReplicaCountMismatch.
//
// Operationally this catches: a steady-state Component lost an Instance
// (pod evicted, node drained, etc.) but the workload pipeline hasn't
// either recovered or escalated yet. The False signal pages operators
// instead of letting kubectl-wait hang on a missing condition.
func TestAggregateStatus_ReadyCondition_FalseOnStuck(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:        2,
		ReadyReplicas:   1,
		ServingReplicas: 1,
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-a",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a"},
			// Pending (not Failed) so the InstanceFailed override doesn't
			// fire; we want the ReplicaCountMismatch branch.
			{Index: 1, Phase: v1beta1.OMENativeInstancePending, RunningRevision: "rev-a"},
		},
	}
	// nil lifecycle keeps the strict floor, so serving 1/2 is below it.
	cond := computeReadyCondition(status, nil, nil, nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse),
		"Ready=False when serving is below the availability floor with no rollout in flight")
	g.Expect(cond.Reason).To(gomega.Equal(ReasonReplicaCountMismatch))
}

// TestAggregateStatus_ReadyCondition_TrueWhenServingWithinBudget verifies that
// lifecycle rollingUpdate.maxUnavailable supplies the Instance readiness floor.
func TestAggregateStatus_ReadyCondition_TrueWhenServingWithinBudget(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:        10,
		ReadyReplicas:   9,
		ServingReplicas: 9,
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-a",
	}
	mu := intstr.FromString("25%") // floor = 10 - ceil(2.5) = 7
	lifecycle := &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: &mu},
		},
	}
	cond := computeReadyCondition(status, nil, lifecycle, nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue),
		"Ready=True when serving (9) >= floor (7) even though ReadyReplicas < Replicas")
	g.Expect(cond.Reason).To(gomega.Equal(ReasonMinimumAvailable))
}

func TestAggregateStatus_ReadyCondition_SurgeUsesDesiredReplicaFloor(t *testing.T) {
	g := gomega.NewWithT(t)
	desired := int32(16)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:        32,
		ReadyReplicas:   16,
		ServingReplicas: 16,
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-a",
	}
	mu := intstr.FromString("25%")
	lifecycle := &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: &mu},
		},
	}

	cond := computeReadyCondition(status, &desired, lifecycle, nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue))
	g.Expect(cond.Reason).To(gomega.Equal(ReasonMinimumAvailable))
	g.Expect(cond.Message).To(gomega.Equal("16/32 Instances serving (min 12)"))
}

func TestAggregateStatus_ReadyCondition_PacingBudgetDoesNotRelaxReadiness(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:        10,
		ReadyReplicas:   9,
		ServingReplicas: 9,
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-a",
	}
	mu := intstr.FromString("100%")
	cond := computeReadyCondition(status, nil, nil, &v1beta1.InferenceReplicaPacing{MaxUnavailable: &mu})
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse))
	g.Expect(cond.Reason).To(gomega.Equal(ReasonReplicaCountMismatch))
}

// TestAggregateStatus_ReadyCondition_FalseOnFailed pins the
// InstanceFailed override: any Instance Phase=Failed → Ready=False/
// InstanceFailed, regardless of revision state.
//
// This is the highest-priority branch in computeReadyCondition's
// precedence chain — a failed Instance overrides RolloutInProgress
// (rollout is permanently wedged), AllInstancesReady (one bad apple),
// and ReplicaCountMismatch (Failed is the more specific reason).
func TestAggregateStatus_ReadyCondition_FalseOnFailed(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:      2,
		ReadyReplicas: 1,
		// CurrentRevision != UpdateRevision would normally flip to
		// Unknown; the Failed override must win regardless.
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-b",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
			{Index: 1, Phase: v1beta1.OMENativeInstanceFailed},
		},
	}
	cond := computeReadyCondition(status, nil, nil, nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse),
		"Ready=False when any Instance has Phase=Failed, overriding rollout-in-flight")
	g.Expect(cond.Reason).To(gomega.Equal(ReasonInstanceFailed))
}

// TestAggregateStatus_ReadyCondition_ObservedGenerationStamped pins
// that the Ready condition carries ObservedGeneration off the
// IR.Status.ObservedGeneration field so consumers can correlate
// condition transitions to a specific spec generation. Matches the
// pattern apimeta.SetStatusCondition + the standard K8s convention.
func TestAggregateStatus_ReadyCondition_ObservedGenerationStamped(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		ObservedGeneration: 7,
		Replicas:           1,
		ReadyReplicas:      1,
		CurrentRevision:    "rev-a",
		UpdateRevision:     "rev-a",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
		},
	}
	cond := computeReadyCondition(status, nil, nil, nil)
	g.Expect(cond.ObservedGeneration).To(gomega.Equal(int64(7)),
		"Ready condition must stamp ObservedGeneration off status.ObservedGeneration")
}

// TestAggregateStatus_RecreatePath_ReadyReplicasReflectsLivePods:
// during a recreate or SurgeThenDrain rollout the per-Instance
// lifecycle Phase can lag the live pod state (Phase=Updating while the
// new pod has flipped ContainersReady but the workload pipeline hasn't
// yet stamped Phase=Ready). The IR rollup MUST count the Instance as
// Ready off the live pod state rather than the lifecycle bookkeeping —
// otherwise ISVC's engine.omenative.readyReplicas reads 0 even though
// the pod is already serving.
//
// Setup mirrors the post-recreate moment: Instance 0 carries
// Phase=Updating with a deep operation snapshot (drain step
// committed), but its replacement pod is live and ContainersReady.
// After Reconcile, IR.Status.ReadyReplicas must be 1.
func TestAggregateStatus_RecreatePath_ReadyReplicasReflectsLivePods(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	// Pretend a recreate is mid-flight: the controller has stamped
	// Phase=Updating with an Update operation but the new pod just
	// flipped ContainersReady. The aggregator must observe the live
	// pod state and count the Instance Ready regardless of Phase.
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index:           0,
			Incarnation:     2,
			Phase:           v1beta1.OMENativeInstanceUpdating,
			RunningRevision: "rev-a",
			TargetRevision:  "rev-b",
		},
	}
	// Live pod is ContainersReady + serving (post-recreate, pre-Phase
	// bump). The aggregator computes readiness directly from this pod.
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	// EndpointSlice published — kube-proxy has picked the pod up so
	// AvailableReplicas can also reach 1.
	slice0 := sliceForIRPod(ir, pod0, true)
	r, c := newReconciler(t, ir, pod0, slice0)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())
	g.Expect(got.Status.ReadyReplicas).To(gomega.Equal(int32(1)),
		"ReadyReplicas must reflect live pod state during recreate (Phase=Updating but pod ContainersReady)")
	g.Expect(got.Status.AvailableReplicas).To(gomega.Equal(int32(1)),
		"AvailableReplicas must match ReadyReplicas when EndpointSlice publishes the pod Ready")
	g.Expect(got.Status.InstanceStatuses[0].ReadyPodCount).To(gomega.BeZero(),
		"per-Instance readiness is derived rather than persisted")
}

// TestAggregateStatus_RecreatePath_OldPodCountsReadyDuringDrain pins
// the operationally-critical surge-tolerant counter behavior: during
// the drain phase of a recreate, the OLD pod is still serving (the
// drain hasn't yet completed). The IR rollup MUST count it as Ready
// throughout drain so SurgeThenDrain / RecreatePod observers see a
// continuous ServingReplicas signal, not a drop-to-zero glitch that
// would page operators or trip the RatioBalanced gate.
//
// Setup: Instance Phase=Updating, drain step in progress. The
// canonical pod still carries ContainersReady=True. The aggregator
// must observe the pod state and count it Ready off
// surge-tolerant readiness classifier.
func TestAggregateStatus_RecreatePath_OldPodCountsReadyDuringDrain(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index:           0,
			Incarnation:     1,
			Phase:           v1beta1.OMENativeInstanceUpdating,
			RunningRevision: "rev-a",
			TargetRevision:  "rev-b",
			// The drain marker is in flight; the pod is still alive
			// and ContainersReady but the workload pipeline has set
			// Phase=Updating.
			Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationUpdate,
				Step: "Drain",
			},
		},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	slice0 := sliceForIRPod(ir, pod0, true)
	r, c := newReconciler(t, ir, pod0, slice0)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())
	// Critical: ReadyReplicas stays 1 throughout drain even though
	// Phase=Updating. A count of 0 here would break
	// SurgeThenDrain's "serving >= 1" continuity promise.
	g.Expect(got.Status.ReadyReplicas).To(gomega.Equal(int32(1)),
		"the still-serving canonical pod must count Ready during drain (Phase=Updating)")
}

// TestAggregateStatus_ReadyCondition_PersistedToInformerCache pins the
// end-to-end wiring: a reconciled IR with a real status update lands
// the Ready condition on the apiserver-side IR object, observable via
// apimeta.FindStatusCondition. Catches a future regression where the
// computeReadyCondition helper is correct but the aggregator forgets
// to call SetStatusCondition (or writes to the wrong slice).
//
// Uses the same setup as TestReconcile_StatusAggregator_RollsUpCounters:
// real pods backing the pre-seeded Instances so the workload pipeline
// doesn't reset state. ReadyReplicas=2 and empty CurrentRevision (first
// reconcile) means the True branch can't fire — we just assert the
// condition is present and well-formed.
func TestAggregateStatus_ReadyCondition_PersistedToInformerCache(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 2)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	pod1 := podForIR(ir, 1, "default", 0, true, true)
	r, c := newReconciler(t, ir, pod0, pod1)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())

	cond := apimeta.FindStatusCondition(got.Status.Conditions, InferenceReplicaConditionReady)
	g.Expect(cond).NotTo(gomega.BeNil(),
		"Ready condition must be persisted to IR.Status.Conditions after every reconcile pass")
	g.Expect(cond.Type).To(gomega.Equal(InferenceReplicaConditionReady))
	// LastTransitionTime is stamped by apimeta.SetStatusCondition when
	// the condition is first inserted.
	g.Expect(cond.LastTransitionTime.IsZero()).To(gomega.BeFalse(),
		"LastTransitionTime must be set by SetStatusCondition")
}

// TestAggregateAndWriteStatus_NoWriteWhenUnchanged pins the no-op
// short-circuit: once an IR's status has converged, a second
// aggregateAndWriteStatus pass that recomputes the identical status must
// perform ZERO Status().Update writes. Each IR status write re-triggers
// this controller AND the irprojector rollup onto the parent ISVC, so at
// scale the prior unconditional write amplified idle reconciles into
// a write storm.
//
// Verified via ResourceVersion: the fake client bumps RV on every
// Status().Update. The first pass changes status (RV bumps); the second
// pass over an already-converged IR must leave RV untouched. The knative
// SetCondition / apimeta.SetStatusCondition LastTransitionTime-preserving
// semantics are what make the second-pass status DeepEqual the first.
func TestAggregateAndWriteStatus_NoWriteWhenUnchanged(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	slice0 := sliceForIRPod(ir, pod0, true)
	r, c := newReconciler(t, ir, pod0, slice0)

	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}

	// First pass: status changes (per-Instance counters, conditions,
	// LabelSelector, ObservedGeneration all get stamped) → a write lands.
	g.Expect(writeStatus(r, ir, plan, nil, false, nil)).To(gomega.Succeed())
	afterFirst := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, afterFirst)).To(gomega.Succeed())
	rvAfterFirst := afterFirst.ResourceVersion

	// Second pass over the now-converged IR: recomputed status equals
	// live status → the DeepEqual guard must skip Status().Update, so the
	// ResourceVersion is unchanged.
	g.Expect(writeStatus(r, afterFirst.DeepCopy(), plan, nil, false, nil)).To(gomega.Succeed())
	afterSecond := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, afterSecond)).To(gomega.Succeed())
	g.Expect(afterSecond.ResourceVersion).To(gomega.Equal(rvAfterFirst),
		"a no-op aggregateAndWriteStatus pass must perform ZERO writes (ResourceVersion unchanged)")
}

func TestAggregateAndWriteStatusReusesPublicationReadsAcrossConflictRetry(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("model-engine", "default", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
		ReadyPodCount: 3, ScheduledPodCount: 3, NodesOccupied: []string{"legacy-node"},
	}}
	pod := podForIR(ir, 0, "default", 0, true, true)
	slice := sliceForIRPod(ir, pod, true)
	podLists := 0
	endpointSliceLists := 0
	statusWrites := 0
	funcs := interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch list.(type) {
			case *corev1.PodList:
				podLists++
			case *discoveryv1.EndpointSliceList:
				endpointSliceLists++
			}
			return c.List(ctx, list, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			assertCompactInferenceReplicaWrite(t, obj)
			statusWrites++
			if statusWrites == 1 {
				latest := &v1beta1.InferenceReplica{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), latest); err != nil {
					return err
				}
				latest.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceDeleting
				latest.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
					ID: "delete-0", Type: v1beta1.InstanceOperationDelete, Step: "Drain",
				}
				latest.Status.InstanceStatuses[0].RunningRevision = "rev-target"
				latest.Status.InstanceStatuses[0].ReadyPodCount = 5
				latest.Status.InstanceStatuses[0].ScheduledPodCount = 5
				latest.Status.InstanceStatuses[0].NodesOccupied = []string{"concurrent-node"}
				latest.Status.InstanceStatuses = append(latest.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
					Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-target",
					ReadyPodCount: 2, ScheduledPodCount: 2, NodesOccupied: []string{"concurrent-node"},
				})
				if err := c.SubResource(subresource).Update(ctx, latest); err != nil {
					return err
				}
				return apierrors.NewConflict(
					schema.GroupResource{Group: "ome.io", Resource: "inferencereplicas"},
					obj.GetName(), errors.New("conflict"))
			}
			return c.SubResource(subresource).Update(ctx, obj, opts...)
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(ir, pod, slice).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor).
		WithInterceptorFuncs(funcs).
		Build()
	r := &Reconciler{Client: c, APIReader: c, Log: logf.Log.WithName("test"), Expectations: workloadtypes.NewExpectations(), InstanceStatusTarget: irstatus.EncodingDenseV1}
	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{{
			Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		}},
	}

	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-target"}}
	g.Expect(writeStatus(r, ir, plan, target, false, nil)).To(gomega.Succeed())
	g.Expect(statusWrites).To(gomega.Equal(2))
	g.Expect(podLists).To(gomega.Equal(1), "the publication Pod observation is captured outside conflict retry")
	g.Expect(endpointSliceLists).To(gomega.Equal(1), "the publication availability observation is captured outside conflict retry")
	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses[0].Phase).To(gomega.Equal(v1beta1.OMENativeInstanceDeleting))
	g.Expect(got.Status.InstanceStatuses[0].Operation).NotTo(gomega.BeNil())
	g.Expect(got.Status.InstanceStatuses[0].Operation.ID).To(gomega.Equal("delete-0"))
	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(2))
	for _, status := range got.Status.InstanceStatuses {
		g.Expect(status.ReadyPodCount).To(gomega.BeZero())
		g.Expect(status.ScheduledPodCount).To(gomega.BeZero())
		g.Expect(status.NodesOccupied).To(gomega.BeNil())
	}
	g.Expect(got.Status.Replicas).To(gomega.Equal(int32(2)))
	g.Expect(got.Status.UpdatedReplicas).To(gomega.Equal(int32(2)))
	g.Expect(got.Status.UpdatedReadyReplicas).To(gomega.Equal(int32(1)))
}

func TestAggregateAndWriteStatus_RebasesAfterAdjacentLifecycleWrite(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
	}}
	stale := ir.DeepCopy()
	apiClient := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(ir).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		Build()
	key := client.ObjectKeyFromObject(ir)
	live := &v1beta1.InferenceReplica{}
	g.Expect(apiClient.Get(context.Background(), key, live)).To(gomega.Succeed())
	live.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceDeleting
	live.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		ID: "delete-0", Type: v1beta1.InstanceOperationDelete, Step: "Drain",
	}
	g.Expect(apiClient.Status().Update(context.Background(), live)).To(gomega.Succeed())

	staleCache := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(stale).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		Build()
	r := &Reconciler{
		Client:               &staleReadingClient{Client: apiClient, reader: staleCache},
		APIReader:            apiClient,
		Log:                  logf.Log.WithName("test"),
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
	}
	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{{
			Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		}},
	}

	g.Expect(writeStatus(r, stale, plan, nil, false, nil)).To(gomega.Succeed())
	got := &v1beta1.InferenceReplica{}
	g.Expect(apiClient.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(1))
	g.Expect(got.Status.InstanceStatuses[0].Phase).To(gomega.Equal(v1beta1.OMENativeInstanceDeleting))
	g.Expect(got.Status.InstanceStatuses[0].Operation).NotTo(gomega.BeNil())
	g.Expect(got.Status.InstanceStatuses[0].Operation.ID).To(gomega.Equal("delete-0"),
		"aggregate status must preserve the adjacent lifecycle commit")
}

func TestAggregateAndWriteStatus_SameNameReplacementIsUntouched(t *testing.T) {
	g := gomega.NewWithT(t)
	stale := baselineIR("llama-engine", "prod", 1)
	replacement := stale.DeepCopy()
	replacement.UID = types.UID("replacement-uid")
	replacement.Status.Replicas = 7
	replacement.Status.ReadyReplicas = 6
	replacement.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 9, Phase: v1beta1.OMENativeInstanceDeleting,
	}}
	wantStatus := replacement.Status.DeepCopy()
	live, writes := newCountingStatusClient(t, 0, replacement)
	r := &Reconciler{
		Client:               live,
		APIReader:            live,
		Log:                  logf.Log.WithName("test"),
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
	}
	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(stale.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{{
			Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		}},
	}

	g.Expect(writeStatus(r, stale, plan, nil, false, nil)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(0))
	got := &v1beta1.InferenceReplica{}
	g.Expect(live.Get(context.Background(), client.ObjectKeyFromObject(replacement), got)).To(gomega.Succeed())
	g.Expect(got.UID).To(gomega.Equal(replacement.UID))
	g.Expect(got.Status).To(gomega.Equal(*wantStatus))
}

// TestAggregateAndWriteStatus_GenerationChangeAborts locks in the publication's
// precondition: a spec that changed in something the pass read (here the
// replica count) since the pass planned refuses the write.
func TestAggregateAndWriteStatus_GenerationChangeAborts(t *testing.T) {
	g := gomega.NewWithT(t)
	stale := baselineIR("llama-engine", "prod", 1)
	liveObject := stale.DeepCopy()
	liveObject.Generation++
	liveObject.Spec.Replicas = ptr.To(int32(2))
	liveObject.Status.Replicas = 7
	liveObject.Status.ReadyReplicas = 6
	wantStatus := liveObject.Status.DeepCopy()
	live, writes := newCountingStatusClient(t, 0, liveObject)
	r := &Reconciler{
		Client:               live,
		APIReader:            live,
		Log:                  logf.Log.WithName("test"),
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
	}
	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(stale.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{{
			Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		}},
	}
	metricBefore := make(map[string]float64)
	for _, result := range []string{obsmetrics.ResultSuccess, obsmetrics.ResultConflict, obsmetrics.ResultNotFound, obsmetrics.ResultError} {
		metricBefore[result] = irStatusUpdateMetric(t, result)
	}

	err := writeStatus(r, stale, plan, nil, false, nil)
	g.Expect(errors.Is(err, workloadtypes.ErrStatusMutationPrecondition)).To(gomega.BeTrue())
	g.Expect(*writes).To(gomega.Equal(0))
	for result, before := range metricBefore {
		g.Expect(irStatusUpdateMetric(t, result)).To(gomega.Equal(before),
			"a generation precondition must not report a terminal status-write outcome")
	}
	got := &v1beta1.InferenceReplica{}
	g.Expect(live.Get(context.Background(), client.ObjectKeyFromObject(liveObject), got)).To(gomega.Succeed())
	g.Expect(got.Generation).To(gomega.Equal(liveObject.Generation))
	g.Expect(got.Status).To(gomega.Equal(*wantStatus))
}

// TestAggregateAndWriteStatus_ExcludedAnnotationValueChangeLands locks in the
// other side of the precondition: a generation that moved for the value of
// an annotation the revision leaves out changed nothing the pass read, so
// the publication lands and names the live generation.
func TestAggregateAndWriteStatus_ExcludedAnnotationValueChangeLands(t *testing.T) {
	g := gomega.NewWithT(t)
	const key = "editor.example.com/write-counter"
	stale := baselineIR("llama-engine", "prod", 1)
	stale.Annotations[constants.RevisionExcludedAnnotationKeysAnnotationKey] = key
	stale.Spec.Runners[0].Template.Annotations = map[string]string{key: "1"}
	liveObject := stale.DeepCopy()
	liveObject.Generation++
	liveObject.Spec.Runners[0].Template.Annotations[key] = "2"
	live, writes := newCountingStatusClient(t, 0, liveObject)
	r := &Reconciler{
		Client:               live,
		APIReader:            live,
		Log:                  logf.Log.WithName("test"),
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
	}
	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(stale.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{{
			Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		}},
	}

	g.Expect(writeStatus(r, stale, plan, nil, false, nil)).To(gomega.Succeed())
	g.Expect(*writes).To(gomega.Equal(1))
	got := &v1beta1.InferenceReplica{}
	g.Expect(live.Get(context.Background(), client.ObjectKeyFromObject(liveObject), got)).To(gomega.Succeed())
	g.Expect(got.Status.ObservedGeneration).To(gomega.Equal(liveObject.Generation))
	g.Expect(stale.Status.ObservedGeneration).To(gomega.Equal(liveObject.Generation),
		"the caller's in-memory IR mirrors the committed ObservedGeneration")
}

// liveReadsThroughPromotion is how many InferenceReplica reads reach the
// authoritative reader up to and including the CurrentRevision promotion:
// the migration-entry sync, the aggregate-condition write and the update
// revision record. A conflict-retry closure re-reads its base live only
// when the pass's copy calls for a write; the promotion over a copy that
// already names its current revision reads nothing.
const liveReadsThroughPromotion = 3

type firstIRGenerationReader struct {
	client.Reader
	generation int64
	// staleUntil is how many leading InferenceReplica reads report the
	// pre-change generation. The window has to cover everything up to and
	// including promotion so the generation change lands between promotion
	// and aggregation.
	staleUntil int
	reads      int
}

func (r *firstIRGenerationReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.Reader.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	ir, ok := obj.(*v1beta1.InferenceReplica)
	if !ok {
		return nil
	}
	r.reads++
	if r.reads <= r.staleUntil {
		ir.Generation = r.generation
	}
	return nil
}

func TestReconcile_GenerationChangeRequeuesBeforeDeferredEffects(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		changeBeforeAggregation bool
	}{
		{name: "promotion observes the new generation"},
		{name: "aggregation observes the new generation", changeBeforeAggregation: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			stale := baselineIR("llama-engine", "prod", 1)
			stale.Finalizers = []string{TeardownFinalizer}
			stale.Spec.Paused = true
			// Retention is configured (per-IR spec limit) so the sweep
			// WOULD trim the fence if the deferred pass wrongly ran it.
			stale.Spec.RevisionHistoryLimit = ptr.To(int32(testRevisionRetention))
			liveObject := stale.DeepCopy()
			liveObject.Generation++
			liveObject.Spec.Replicas = ptr.To(int32(2))

			objects := []client.Object{liveObject}
			oldestRevision := ""
			for i := 0; i < testRevisionRetention+2; i++ {
				revision := seedControllerRevision(liveObject, fmt.Sprintf("fence%02d", i), int64(i+1))
				if i == 0 {
					oldestRevision = revision.Name
				}
				objects = append(objects, revision)
			}
			r, live := newReconciler(t, objects...)
			staleCache := fake.NewClientBuilder().
				WithScheme(testScheme(t)).
				WithObjects(stale).
				Build()
			r.Client = &staleReadingClient{Client: live, reader: staleCache}
			var generationReader *firstIRGenerationReader
			if tc.changeBeforeAggregation {
				generationReader = &firstIRGenerationReader{Reader: live, generation: stale.Generation, staleUntil: liveReadsThroughPromotion}
				r.APIReader = generationReader
			} else {
				r.APIReader = live
			}

			result, err := r.Reconcile(context.Background(), ctrl.Request{
				NamespacedName: client.ObjectKeyFromObject(stale),
			})
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(result.Requeue).To(gomega.BeTrue())
			g.Expect(result.RequeueAfter).To(gomega.BeZero())
			if generationReader != nil {
				g.Expect(generationReader.reads).To(gomega.Equal(liveReadsThroughPromotion+1),
					"promotion must accept the starting generation before aggregation observes the change")
			}

			got := &v1beta1.InferenceReplica{}
			g.Expect(live.Get(context.Background(), client.ObjectKeyFromObject(liveObject), got)).To(gomega.Succeed())
			g.Expect(got.Status.ObservedGeneration).NotTo(gomega.Equal(got.Generation))
			survivors := listRevisionNames(t, live, liveObject.Namespace)
			g.Expect(survivors).To(gomega.HaveKey(oldestRevision),
				"the stale deferred pass must not run revision retention")
		})
	}
}

// TestAggregateAndWriteStatus_ConflictSurfacesAsConflict pins the
// terminal-conflict contract the deferred Reconcile handler keys on: when
// every status write loses the optimistic-lock race (RetryOnConflict
// exhausted), aggregateAndWriteStatus returns an error that
// apierrors.IsConflict recognizes — so the caller maps it to a benign
// requeue instead of an ERROR-level "Reconciler error".
func TestAggregateAndWriteStatus_ConflictSurfacesAsConflict(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1, ActiveOrdinal: 0},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)

	// Force every status write to lose the optimistic-lock race so the
	// aggregator returns the terminal conflict RetryOnConflict surfaces.
	conflict := interceptor.Funcs{
		SubResourceUpdate: func(_ context.Context, _ client.Client, _ string, obj client.Object, _ ...client.SubResourceUpdateOption) error {
			return apierrors.NewConflict(
				schema.GroupResource{Group: "ome.io", Resource: "inferencereplicas"},
				obj.GetName(), fmt.Errorf("the object has been modified"))
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(ir, pod0).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(conflict).
		Build()
	r := &Reconciler{Client: c, APIReader: c, Log: logf.Log.WithName("test"), Expectations: workloadtypes.NewExpectations(), InstanceStatusTarget: irstatus.EncodingDenseV1}

	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}

	err := writeStatus(r, ir, plan, nil, false, nil)
	g.Expect(err).To(gomega.HaveOccurred())
	g.Expect(apierrors.IsConflict(err)).To(gomega.BeTrue(),
		"a terminal status conflict must remain recognizable so the caller can requeue instead of logging ERROR")
}

// TestAggregateStatus_BadImageSurge_EscalatesInstanceToFailed pins the
// end-to-end fast-escalation path: a SurgeThenDrain surge pod stuck in
// ImagePullBackOff past the config-driven stuck-pod grace
// (lifecycle stuckPodGracePeriod) must escalate the Instance Phase to
// Failed within the grace window — not after the full 30-minute
// InstanceReadyTimeout — so the parent ISVC's coordination layer sees
// Component.Failed promptly rather than the group sitting at Surging.
//
// Setup mirrors a realistic mid-surge shape:
//   - Instance idx=0 carries Phase=Updating with an in-flight
//     Operation{Type=Update, Step=Surge} (the surge stamp the workload
//     pipeline writes when starting SurgeThenDrain).
//   - Two pods at ordinal 0 / 1 (old serving + surge).
//   - The surge pod (ordinal 1) is past the grace window with
//     ImagePullBackOff in its ContainerStatuses.
//
// Expected post-Reconcile: Instance Phase flips to Failed via the
// workload escalation pass at the end of workload.Reconcile. Without it
// the test fails: Phase stays at Updating because nothing consumes the
// stuck-pod evidence.
func TestAggregateStatus_BadImageSurge_EscalatesInstanceToFailed(t *testing.T) {
	g := gomega.NewWithT(t)

	ir := baselineIR("llama-engine", "prod", 1)
	// Mid-surge state: Instance Phase=Updating with the in-flight Surge
	// attempt as the engine writes it, pinned to the reconciler's own
	// target revision with its identity and start, so the update pass
	// recognizes the attempt as its own rather than opening a fresh surge
	// over it, and the escalation ends the attempt it observed.
	target := targetRevisionNameFor(t, ir)
	started := metav1.NewTime(time.Now().Add(-time.Minute))
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index:           0,
			Incarnation:     1,
			Phase:           v1beta1.OMENativeInstanceUpdating,
			RunningRevision: "rev-a",
			TargetRevision:  target,
			ActiveOrdinal:   0,
			Operation: &v1beta1.InstanceOperation{
				ID:             "update-0-1",
				Type:           v1beta1.InstanceOperationUpdate,
				Step:           "Surge",
				TargetRevision: target,
				StartedAt:      started,
				LastProgressAt: started,
				// Far-future deadline so the slow-path expiry
				// (production: 30 min) doesn't race the fast-path
				// escalator we're verifying.
				Deadline: metav1.NewTime(time.Now().Add(30 * time.Minute)),
			},
		},
	}
	// Old (canonical) pod at ordinal 0 — serving v1 traffic.
	oldPod := podForIR(ir, 0, "default", 0, true /*ready*/, true /*serving*/)
	// Surge pod at ordinal 1 — image pulled into ImagePullBackOff.
	// CreationTimestamp set well past the grace window so
	// PodStuckInTerminalWaiting's age check fires.
	surgePod := podForIR(ir, 0, "default", 1, false /*ready*/, false /*serving*/)
	surgePod.CreationTimestamp = metav1.NewTime(time.Now().Add(-5 * time.Second))
	surgePod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{
			Name: "ome-container",
			State: corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"},
			},
		},
	}

	r, c := newReconcilerWithGrace(t, 1*time.Millisecond, ir, oldPod, surgePod)
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())

	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(1))
	g.Expect(got.Status.InstanceStatuses[0].Phase).
		To(gomega.Equal(v1beta1.OMENativeInstanceFailed),
			"workload escalation pass must consume the stuck-pod evidence: surge pod stuck in ImagePullBackOff past grace must flip Instance Phase to Failed")
	// The deadline disposition owns single-pod update escalations:
	// ImagePullBackOff is a workload-caused failure, so the Operation is
	// CLEARED in the same transition (Failed-with-no-Operation is a fresh
	// start; the old Failed-with-Operation continuation re-armed the
	// stampers every pass — the churn loop) and the target revision is
	// recorded in a RetryBlock (Held here: no updateRetry policy is
	// configured, fail-safe).
	g.Expect(got.Status.InstanceStatuses[0].Operation).To(gomega.BeNil(),
		"disposition must clear the failed attempt's Operation in the same transition")
	g.Expect(got.Status.RetryBlocks).To(gomega.HaveLen(1),
		"workload-caused failure must record a RetryBlock for the attempt's target revision")
	g.Expect(got.Status.RetryBlocks[0].State).To(gomega.Equal(v1beta1.RetryBlockHeld),
		"nil retry policy fails safe: first failure Holds")
	g.Expect(got.Status.RetryBlocks[0].Reason).To(gomega.Equal("ImagePullBackOff"))
	g.Expect(got.Status.InstanceStatuses[0].LastFailure).NotTo(gomega.BeNil())
	g.Expect(got.Status.InstanceStatuses[0].LastFailure.Reason).To(gomega.Equal("ImagePullBackOff"))
}

// TestAggregateStatus_StuckPodWithinGrace_NoEscalation pins the
// IR-path debounce: a stuck pod still inside the config-driven
// stuck-pod grace (lifecycle stuckPodGracePeriod) must NOT escalate.
// Without this guard, a brief transient pull failure
// on a flaky registry would mis-classify a pod that's about to recover.
func TestAggregateStatus_StuckPodWithinGrace_NoEscalation(t *testing.T) {
	g := gomega.NewWithT(t)

	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index:           0,
			Incarnation:     1,
			Phase:           v1beta1.OMENativeInstanceUpdating,
			RunningRevision: "rev-a",
			TargetRevision:  "rev-b",
			ActiveOrdinal:   0,
			Operation: &v1beta1.InstanceOperation{
				Type:     v1beta1.InstanceOperationUpdate,
				Step:     "Surge",
				Deadline: metav1.NewTime(time.Now().Add(30 * time.Minute)),
			},
		},
	}
	oldPod := podForIR(ir, 0, "default", 0, true, true)
	surgePod := podForIR(ir, 0, "default", 1, false, false)
	surgePod.CreationTimestamp = metav1.NewTime(time.Now().Add(-5 * time.Second))
	surgePod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{Name: "ome-container", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}},
	}
	// Generous explicit grace so the 5-second-old pod stays inside the
	// window with fast escalation ACTIVE (a zero grace would disable the
	// fast path entirely and make this test vacuous).
	r, c := newReconcilerWithGrace(t, 60*time.Second, ir, oldPod, surgePod)
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses[0].Phase).
		To(gomega.Equal(v1beta1.OMENativeInstanceUpdating),
			"stuck pod still inside grace window must NOT escalate (debounce holds)")
}

// TestAggregateStatus_DeadlineExpired_EscalatesInstanceToFailed pins the
// broad backstop end-to-end: an Instance stuck in a transient phase whose
// in-flight Operation.Deadline (InstanceReadyTimeout) has elapsed must
// flip to Phase=Failed via the workload escalation pass — even when no
// pod is in a terminal kubelet waiting state, so the fast-path stuck-pod
// evidence CANNOT be what fails it.
//
// This is the regression guard for the InstanceReadyTimeout consumer:
// without the deadline branch of the escalation pass the timeout is
// inert and a never-Ready gang sits at Phase=Updating indefinitely.
func TestAggregateStatus_DeadlineExpired_EscalatesInstanceToFailed(t *testing.T) {
	g := gomega.NewWithT(t)

	ir := baselineIR("llama-engine", "prod", 1)
	// Create-stuck Instance: Phase=Creating with an in-flight Create
	// operation whose Deadline already elapsed. patchInstanceStatusCreating
	// is idempotent (Phase=Creating + Op.Type=Create + Incarnation>0 → no
	// re-stamp), so the dispatcher's Create pass leaves the expired
	// Deadline intact for the backstop to read. A pod exists at the
	// canonical ordinal but never went Ready — the never-converging gang
	// the InstanceReadyTimeout is meant to bound.
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index:         0,
			Incarnation:   1,
			Phase:         v1beta1.OMENativeInstanceCreating,
			ActiveOrdinal: 0,
			Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationCreate,
				Step: "CreatePods",
				// Deadline already in the past → the InstanceReadyTimeout
				// backstop must escalate this Instance.
				Deadline: metav1.NewTime(time.Now().Add(-1 * time.Minute)),
			},
		},
	}
	// Pod exists at the canonical ordinal but is not Ready (Pending) and
	// has NO terminal kubelet waiting reason, so the stuck-pod escalator
	// stays out of it.
	pendingPod := podForIR(ir, 0, "default", 0, false /*ready*/, false /*serving*/)

	// Generous stuck-pod grace so the fast path can't fire — the ONLY
	// thing that can fail this Instance is the deadline backstop under
	// test.
	r, c := newReconcilerWithGrace(t, 60*time.Second, ir, pendingPod)
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())

	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(1))
	g.Expect(got.Status.InstanceStatuses[0].Phase).
		To(gomega.Equal(v1beta1.OMENativeInstanceFailed),
			"workload escalation pass must run the deadline backstop: an Operation.Deadline in the past must flip the Instance Phase to Failed")
	// The deadline disposition owns Create-attempt expiries: no
	// workload-caused pod evidence and no relocation budget configured →
	// terminal branch clears the Operation (fresh start next pass) and
	// records no RetryBlock (failure not proven revision-scoped).
	g.Expect(got.Status.InstanceStatuses[0].Operation).To(gomega.BeNil(),
		"disposition must clear the expired attempt's Operation")
	g.Expect(got.Status.RetryBlocks).To(gomega.BeEmpty(),
		"terminal disposition must not record a RetryBlock")
	// LastFailure records the DeadlineExceeded cause.
	g.Expect(got.Status.InstanceStatuses[0].LastFailure).NotTo(gomega.BeNil(),
		"deadline escalation must record a LastFailure diagnostic")
	g.Expect(got.Status.InstanceStatuses[0].LastFailure.Reason).
		To(gomega.Equal(escalation.DeadlineExceededReason))
}

// TestAggregateStatus_GatedInstance_DeadlineParked_NotEscalated pins the
// admission-gating exemption: an Instance whose Operation.Deadline is in
// the past but whose pod is held by a scheduling gate (queued for
// admission, e.g. by Kueue) is NOT stuck — it is queued. The IR aggregator
// must park its deadline (zero it) so the backstop never fails it. Without
// this, every Kueue-gated OME workload would die at InstanceReadyTimeout.
func TestAggregateStatus_GatedInstance_DeadlineParked_NotEscalated(t *testing.T) {
	g := gomega.NewWithT(t)

	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index:         0,
			Incarnation:   1,
			Phase:         v1beta1.OMENativeInstanceCreating,
			ActiveOrdinal: 0,
			Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationCreate,
				Step: "CreatePods",
				// Past deadline: would be escalated WERE the pod not gated.
				Deadline: metav1.NewTime(time.Now().Add(-1 * time.Minute)),
			},
		},
	}
	// Pod exists at the canonical ordinal but is held by a scheduling gate
	// (queued for admission), not Ready and not stuck.
	gatedPod := podForIR(ir, 0, "default", 0, false /*ready*/, false /*serving*/)
	gatedPod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}}

	// Explicit generous grace: fast escalation is active but the gated
	// pod carries no stuck evidence, so only the deadline backstop could
	// fail it — and the gate exemption must stop that.
	r, c := newReconcilerWithGrace(t, 60*time.Second, ir, gatedPod)
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())

	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(1))
	g.Expect(got.Status.InstanceStatuses[0].Phase).
		NotTo(gomega.Equal(v1beta1.OMENativeInstanceFailed),
			"a Kueue-gated Instance is queued, not stuck: the deadline backstop must NOT fail it")
	g.Expect(got.Status.InstanceStatuses[0].Operation).NotTo(gomega.BeNil())
	g.Expect(got.Status.InstanceStatuses[0].Operation.Deadline.IsZero()).
		To(gomega.BeTrue(),
			"a gated Instance's deadline must be parked (zeroed) so it never expires while queued")
}

// TestReconcileHeldDeadlines_GangSurgeSourceParked pins the surge-pair
// parking rule: while a gang-surge attempt's pods (living in the
// source's Operation.SurgeIndex bucket) queue for admission, BOTH the
// target marker's deadline (own bucket gated) and the SOURCE's deadline
// must park. Without the source-side park, only the target waits — the
// source's clock keeps running and expires during a legitimate queue
// wait, tearing down the queued gang.
func TestReconcileHeldDeadlines_GangSurgeSourceParked(t *testing.T) {
	g := gomega.NewWithT(t)

	surgeIdx := int32(1)
	future := metav1.NewTime(time.Now().Add(30 * time.Minute))
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index:       0,
			Incarnation: 1,
			Phase:       v1beta1.OMENativeInstanceUpdating,
			Operation: &v1beta1.InstanceOperation{
				Type:       v1beta1.InstanceOperationUpdate,
				Step:       "Surge",
				SurgeIndex: &surgeIdx,
				Deadline:   future,
			},
		},
		{
			Index:       1,
			Incarnation: 1,
			Phase:       v1beta1.OMENativeInstanceCreating,
			Operation: &v1beta1.InstanceOperation{
				Type:     v1beta1.InstanceOperationUpdate,
				Step:     workloadtypes.UpdateStepGangSurgeTarget,
				Deadline: future,
			},
		},
	}
	sourcePod := podForIR(ir, 0, "default", 0, true, true)
	gatedPod := podForIR(ir, 1, "default", 0, false, false)
	gatedPod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}}

	r, c := newReconciler(t, ir, sourcePod, gatedPod)
	byIndex := map[int32][]*corev1.Pod{0: {sourcePod}, 1: {gatedPod}}
	g.Expect(r.reconcileHeldDeadlines(context.Background(), ir, byIndex, false, 30*time.Minute)).To(gomega.Succeed())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(2))
	g.Expect(got.Status.InstanceStatuses[0].Operation.Deadline.IsZero()).
		To(gomega.BeTrue(),
			"gang-surge SOURCE deadline must park while its SurgeIndex bucket is admission-gated")
	g.Expect(got.Status.InstanceStatuses[1].Operation.Deadline.IsZero()).
		To(gomega.BeTrue(),
			"gang-surge target deadline must park while its own pods are admission-gated")
}

// TestAggregateStatus_PausedInstance_DeadlineParkedAndRearmed verifies that
// pausing an in-flight operation is a real circuit breaker: neither terminal
// pod state nor an elapsed deadline may fail it while paused, and unpausing
// restarts the timeout window instead of expiring the old deadline.
func TestAggregateStatus_PausedInstance_DeadlineParkedAndRearmed(t *testing.T) {
	g := gomega.NewWithT(t)

	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.Paused = true
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index:         0,
		Incarnation:   1,
		Phase:         v1beta1.OMENativeInstanceCreating,
		ActiveOrdinal: 0,
		Operation: &v1beta1.InstanceOperation{
			Type:     v1beta1.InstanceOperationCreate,
			Step:     "CreatePods",
			Deadline: metav1.NewTime(time.Now().Add(-time.Minute)),
		},
	}}
	stuckPod := podForIR(ir, 0, "default", 0, false, false)
	stuckPod.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
	stuckPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "ome-container",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
			Reason: "CrashLoopBackOff",
		}},
	}}

	r, c := newReconcilerWithGrace(t, time.Millisecond, ir, stuckPod)
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	paused := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, paused)).To(gomega.Succeed())
	g.Expect(paused.Status.InstanceStatuses[0].Phase).To(gomega.Equal(v1beta1.OMENativeInstanceCreating))
	g.Expect(paused.Status.InstanceStatuses[0].LastFailure).To(gomega.BeNil())
	g.Expect(paused.Status.InstanceStatuses[0].Operation.Deadline.IsZero()).To(gomega.BeTrue())

	// Simulate the container recovering while the operator investigates. The
	// unpause assertion below isolates deadline rearming from the independent
	// stuck-pod fast-failure policy.
	recoveredPod := &corev1.Pod{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(stuckPod), recoveredPod)).To(gomega.Succeed())
	recoveredPod.Status.ContainerStatuses = nil
	g.Expect(c.Status().Update(context.Background(), recoveredPod)).To(gomega.Succeed())

	paused.Spec.Paused = false
	g.Expect(c.Update(context.Background(), paused)).To(gomega.Succeed())
	beforeUnpause := time.Now()
	_, err = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	unpaused := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, unpaused)).To(gomega.Succeed())
	g.Expect(unpaused.Status.InstanceStatuses[0].Phase).To(gomega.Equal(v1beta1.OMENativeInstanceCreating))
	g.Expect(unpaused.Status.InstanceStatuses[0].Operation.Deadline.Time).To(gomega.BeTemporally(">", beforeUnpause))
}

// TestAggregateStatus_DeadlineFuture_NoEscalation pins the negative
// case: a transient-phase Instance whose Operation.Deadline is still in
// the future must NOT be escalated by the deadline backstop.
func TestAggregateStatus_DeadlineFuture_NoEscalation(t *testing.T) {
	g := gomega.NewWithT(t)

	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index:         0,
			Incarnation:   1,
			Phase:         v1beta1.OMENativeInstanceCreating,
			ActiveOrdinal: 0,
			Operation: &v1beta1.InstanceOperation{
				Type:     v1beta1.InstanceOperationCreate,
				Step:     "CreatePods",
				Deadline: metav1.NewTime(time.Now().Add(30 * time.Minute)),
			},
		},
	}
	pendingPod := podForIR(ir, 0, "default", 0, false, false)

	// Explicit generous grace: fast escalation active, but the pending
	// pod has no stuck evidence — only the (future) deadline could fire.
	r, c := newReconcilerWithGrace(t, 60*time.Second, ir, pendingPod)
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
		got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses[0].Phase).
		To(gomega.Equal(v1beta1.OMENativeInstanceCreating),
			"Operation.Deadline in the future must NOT escalate (backstop respects the timeout window)")
}

// TestComputeRolloutStalledCondition_ReadyInstanceNotReached_NotStalled: an
// Instance that recovered from a failure days ago still carries that
// LastFailure. While the roll has not reached it (Ready on its own revision,
// no operation, no target), it is not failing the roll.
func TestComputeRolloutStalledCondition_ReadyInstanceNotReached_NotStalled(t *testing.T) {
	const target = "isvc-engine-5af56222"
	const cur = "isvc-engine-0f41b090"
	s := &v1beta1.InferenceReplicaStatus{Replicas: 2, CurrentRevision: cur, UpdateRevision: target}
	s.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: cur, TargetRevision: target,
			Operation: &v1beta1.InstanceOperation{TargetRevision: target, StartedAt: metav1.Now()}},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: cur,
			LastFailure: &v1beta1.InstanceTermination{Reason: "Error", Time: metav1.NewTime(time.Now().Add(-120 * time.Hour))}},
	}
	if c := computeRolloutStalledCondition(s); c.Status != metav1.ConditionFalse || c.Reason != ReasonRolloutProgressing {
		t.Errorf("Ready Instance the roll has not reached: got %s/%s want False/%s", c.Status, c.Reason, ReasonRolloutProgressing)
	}
}

// TestComputeRolloutStalledCondition_FailedInstanceWithoutTarget_Stalled: an
// Instance whose attempt failed, leaving it Failed with no target, still
// stalls the roll; only a serving Instance the roll has not reached is
// exempt.
func TestComputeRolloutStalledCondition_FailedInstanceWithoutTarget_Stalled(t *testing.T) {
	const target = "isvc-engine-5af56222"
	const cur = "isvc-engine-0f41b090"
	s := &v1beta1.InferenceReplicaStatus{Replicas: 1, CurrentRevision: cur, UpdateRevision: target}
	s.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: cur,
			LastFailure: &v1beta1.InstanceTermination{Reason: "Error", Time: metav1.Now()}},
	}
	if c := computeRolloutStalledCondition(s); c.Status != metav1.ConditionTrue || c.Reason != ReasonInstancesFailing {
		t.Errorf("Failed Instance without a target: got %s/%s want True/%s", c.Status, c.Reason, ReasonInstancesFailing)
	}
}

// heldRetryStatus is a roll whose Instance 0 retries in the pass that ended
// its last attempt with a scheduler refusal: the refusal's time equals the
// new attempt's start, and the new attempt waits on the given hold.
func heldRetryStatus(waiting string) *v1beta1.InferenceReplicaStatus {
	const target = "isvc-decoder-16351b27"
	const cur = "isvc-decoder-15ae4ac5"
	at := metav1.NewTime(time.Now().Truncate(time.Second))
	s := &v1beta1.InferenceReplicaStatus{Replicas: 2, CurrentRevision: cur, UpdateRevision: target}
	s.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: cur, TargetRevision: target,
			LastFailure: &v1beta1.InstanceTermination{Reason: workloadtypes.WaitingReasonUnschedulable, Time: at},
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, TargetRevision: target,
				StartedAt: at, Waiting: waiting}},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: cur},
	}
	return s
}

// TestComputeRolloutStalledCondition_RetryHeldBySameRefusal_Stalled: a retry
// the scheduler still refuses repeats the failure that ended the last
// attempt, even when that failure's time equals this attempt's start.
func TestComputeRolloutStalledCondition_RetryHeldBySameRefusal_Stalled(t *testing.T) {
	s := heldRetryStatus(workloadtypes.WaitingReasonUnschedulable)
	if c := computeRolloutStalledCondition(s); c.Status != metav1.ConditionTrue || c.Reason != ReasonInstancesFailing {
		t.Errorf("retry held by the same refusal: got %s/%s want True/%s", c.Status, c.Reason, ReasonInstancesFailing)
	}
}

// TestComputeRolloutStalledCondition_RetryPastTheHold_NotStalled: once the
// retry's pods are placed it waits on nothing, so the last attempt's
// refusal no longer counts against the roll.
func TestComputeRolloutStalledCondition_RetryPastTheHold_NotStalled(t *testing.T) {
	s := heldRetryStatus("")
	if c := computeRolloutStalledCondition(s); c.Status != metav1.ConditionFalse || c.Reason != ReasonRolloutProgressing {
		t.Errorf("retry past the hold: got %s/%s want False/%s", c.Status, c.Reason, ReasonRolloutProgressing)
	}
}

// TestComputeRolloutStalledCondition_RetryHeldByOtherCondition_NotStalled: a
// retry waiting on a different hold than the one that failed the last
// attempt is not repeating that failure.
func TestComputeRolloutStalledCondition_RetryHeldByOtherCondition_NotStalled(t *testing.T) {
	s := heldRetryStatus(workloadtypes.WaitingReasonCapacityProvisioning)
	if c := computeRolloutStalledCondition(s); c.Status != metav1.ConditionFalse || c.Reason != ReasonRolloutProgressing {
		t.Errorf("retry held by another condition: got %s/%s want False/%s", c.Status, c.Reason, ReasonRolloutProgressing)
	}
}

// TestComputeRolloutStalledCondition pins the advisory RolloutStalled
// condition: True only when a rollout is in flight AND an Instance carries a
// terminal failure while not yet on the target; and it is a DISTINCT condition
// type from Ready (advisory, not a Ready dependent).
func TestComputeRolloutStalledCondition(t *testing.T) {
	const target = "isvc-engine-5af56222"
	const cur = "isvc-engine-0f41b090"
	mk := func() *v1beta1.InferenceReplicaStatus {
		return &v1beta1.InferenceReplicaStatus{Replicas: 3, CurrentRevision: cur, UpdateRevision: target}
	}

	// in-flight rollout + an Instance failing while NOT on target → stalled.
	s := mk()
	s.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, RunningRevision: target},
		{Index: 1, RunningRevision: cur, LastFailure: &v1beta1.InstanceTermination{Reason: "CrashLoopBackOff"}},
	}
	if c := computeRolloutStalledCondition(s); c.Status != metav1.ConditionTrue || c.Reason != ReasonInstancesFailing {
		t.Errorf("failing Instance mid-rollout: got %s/%s want True/%s", c.Status, c.Reason, ReasonInstancesFailing)
	}

	// stale failure on an Instance ALREADY on target → not stalled.
	s2 := mk()
	s2.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, RunningRevision: target, LastFailure: &v1beta1.InstanceTermination{Reason: "CrashLoopBackOff"}},
	}
	if c := computeRolloutStalledCondition(s2); c.Status != metav1.ConditionFalse {
		t.Errorf("stale failure on updated Instance must not stall: got %s", c.Status)
	}

	// no rollout in flight (converged) → not stalled even with a failure.
	s3 := mk()
	s3.CurrentRevision = target
	s3.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, RunningRevision: cur, LastFailure: &v1beta1.InstanceTermination{Reason: "CrashLoopBackOff"}},
	}
	if c := computeRolloutStalledCondition(s3); c.Status != metav1.ConditionFalse {
		t.Errorf("converged rollout must not stall: got %s", c.Status)
	}

	// Advisory: distinct condition type from Ready (never folds into it).
	if computeRolloutStalledCondition(mk()).Type == InferenceReplicaConditionReady {
		t.Errorf("RolloutStalled must be a distinct condition type from Ready")
	}

	// Failure the current Operation post-dates → retry, not a wedge.
	old := metav1.NewTime(time.Now().Add(-33 * time.Hour))
	s4 := mk()
	s4.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, RunningRevision: target},
		{
			Index:           1,
			RunningRevision: cur,
			LastFailure:     &v1beta1.InstanceTermination{Reason: "DeadlineExceeded", Time: old},
			Operation: &v1beta1.InstanceOperation{
				Type:           v1beta1.InstanceOperationUpdate,
				Step:           "Drain",
				StartedAt:      metav1.NewTime(time.Now().Add(-10 * time.Minute)),
				LastProgressAt: metav1.NewTime(time.Now().Add(-10 * time.Minute)),
				Deadline:       metav1.NewTime(time.Now().Add(2 * time.Hour)),
				TargetRevision: target,
			},
		},
	}
	if c := computeRolloutStalledCondition(s4); c.Status != metav1.ConditionFalse {
		t.Errorf("failure older than the in-flight Operation must not stall: got %s (%s)", c.Status, c.Message)
	}

	// Failure during the in-flight Operation → still stalls.
	s5 := mk()
	s5.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index:           0,
			RunningRevision: cur,
			LastFailure:     &v1beta1.InstanceTermination{Reason: "CrashLoopBackOff", Time: metav1.NewTime(time.Now())},
			Operation: &v1beta1.InstanceOperation{
				Type:           v1beta1.InstanceOperationUpdate,
				StartedAt:      metav1.NewTime(time.Now().Add(-30 * time.Minute)),
				TargetRevision: target,
			},
		},
	}
	if c := computeRolloutStalledCondition(s5); c.Status != metav1.ConditionTrue {
		t.Errorf("failure during the in-flight Operation must still stall: got %s", c.Status)
	}

	// No Operation → unchanged, still stalls.
	s6 := mk()
	s6.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, RunningRevision: cur, LastFailure: &v1beta1.InstanceTermination{Reason: "CrashLoopBackOff", Time: old}},
	}
	if c := computeRolloutStalledCondition(s6); c.Status != metav1.ConditionTrue {
		t.Errorf("failure with no in-flight Operation must stall: got %s", c.Status)
	}
}

// TestNextRolloutHold_StableSinceAcrossIdenticalGateTarget pins the
// churn-safety contract behind status.rolloutHold: repeated observations
// reporting the SAME Gate+Target preserve the prior Since even when
// Reason text drifts pass to pass (e.g. a fluctuating in-flight count),
// and a change in either Gate or Target restarts the clock.
func TestNextRolloutHold_StableSinceAcrossIdenticalGateTarget(t *testing.T) {
	t0 := metav1.NewTime(time.Unix(1000, 0))
	t1 := metav1.NewTime(time.Unix(2000, 0))

	first := nextRolloutHold(nil, &v1beta1.RolloutHold{
		Gate: v1beta1.RolloutHoldGateBudget, Reason: "budget 2 exhausted (would become 3)", Target: "rev-a",
	}, t0)
	if first == nil || !first.Since.Equal(&t0) {
		t.Fatalf("first observation must stamp Since=now: got %+v", first)
	}

	// Same Gate+Target, DIFFERENT Reason text (a fluctuating count) ->
	// Since must be preserved from the first call, and no update storm
	// results from Reason text alone (verified end-to-end in
	// TestAggregateAndWriteStatus_RolloutHold_ChurnSafeAcrossReconciles).
	second := nextRolloutHold(first, &v1beta1.RolloutHold{
		Gate: v1beta1.RolloutHoldGateBudget, Reason: "budget 2 exhausted (would become 4)", Target: "rev-a",
	}, t1)
	if second == nil || !second.Since.Equal(&t0) {
		t.Errorf("same Gate+Target must preserve Since despite Reason drift: got %+v", second)
	}
	if second == nil || second.Reason != "budget 2 exhausted (would become 4)" {
		t.Errorf("Reason must still update to the latest observation: got %+v", second)
	}

	// A different Target (e.g. a corrected revision published) restarts
	// the clock even with the same Gate.
	third := nextRolloutHold(second, &v1beta1.RolloutHold{
		Gate: v1beta1.RolloutHoldGateBudget, Reason: "budget 2 exhausted (would become 3)", Target: "rev-b",
	}, t1)
	if third == nil || !third.Since.Equal(&t1) {
		t.Errorf("a new Target must restart Since: got %+v", third)
	}

	// A different Gate (the denial moved to a different layer) also
	// restarts the clock even with the same Target.
	fourth := nextRolloutHold(third, &v1beta1.RolloutHold{
		Gate: v1beta1.RolloutHoldGateSequential, Reason: "Sequential waiting on decoder", Target: "rev-b",
	}, t1)
	if fourth == nil || fourth.Gate != v1beta1.RolloutHoldGateSequential || !fourth.Since.Equal(&t1) {
		t.Errorf("a new Gate must restart Since and report the newly observed layer: got %+v", fourth)
	}

	// nil observation clears the hold outright (progressed or converged).
	if cleared := nextRolloutHold(fourth, nil, t1); cleared != nil {
		t.Errorf("nil observation must clear the hold: got %+v", cleared)
	}
}

// TestComputeRetryBlockRolloutHold pins the RetryBlock -> RolloutHold
// projection used when the Update pass never ran this reconcile (every
// candidate Instance was denied before reaching it).
func TestComputeRetryBlockRolloutHold(t *testing.T) {
	now := time.Unix(5000, 0)
	future := metav1.NewTime(now.Add(time.Minute))
	past := metav1.NewTime(now.Add(-time.Minute))

	// Held: unbounded, gate=Held regardless of NextRetryAt (unset here,
	// matching "Held has no time bound").
	held := &v1beta1.InferenceReplicaStatus{
		UpdateRevision: "bad-rev",
		RetryBlocks: []v1beta1.RetryBlock{
			{TargetRevision: "bad-rev", State: v1beta1.RetryBlockHeld, AttemptsStarted: 2, Reason: "ImagePullBackOff"},
		},
	}
	if h := computeRetryBlockRolloutHold(held, now); h == nil || h.Gate != v1beta1.RolloutHoldGateHeld || h.Target != "bad-rev" {
		t.Errorf("Held block must produce gate=Held target=bad-rev: got %+v", h)
	}

	// Backoff not yet due: gate=RetryBlock.
	backoff := &v1beta1.InferenceReplicaStatus{
		UpdateRevision: "bad-rev",
		RetryBlocks: []v1beta1.RetryBlock{
			{TargetRevision: "bad-rev", State: v1beta1.RetryBlockBackoff, AttemptsStarted: 1, NextRetryAt: &future, Reason: "CrashLoopBackOff"},
		},
	}
	if h := computeRetryBlockRolloutHold(backoff, now); h == nil || h.Gate != v1beta1.RolloutHoldGateRetryBlock {
		t.Errorf("not-yet-due Backoff must produce gate=RetryBlock: got %+v", h)
	}

	// Backoff already due: about to retry, not currently held.
	due := &v1beta1.InferenceReplicaStatus{
		UpdateRevision: "bad-rev",
		RetryBlocks: []v1beta1.RetryBlock{
			{TargetRevision: "bad-rev", State: v1beta1.RetryBlockBackoff, AttemptsStarted: 1, NextRetryAt: &past, Reason: "CrashLoopBackOff"},
		},
	}
	if h := computeRetryBlockRolloutHold(due, now); h != nil {
		t.Errorf("an elapsed Backoff window must not report a hold: got %+v", h)
	}

	// RetryInProgress: an attempt is authorized, not a hold.
	inProgress := &v1beta1.InferenceReplicaStatus{
		UpdateRevision: "bad-rev",
		RetryBlocks: []v1beta1.RetryBlock{
			{TargetRevision: "bad-rev", State: v1beta1.RetryBlockRetryInProgress, AttemptsStarted: 1},
		},
	}
	if h := computeRetryBlockRolloutHold(inProgress, now); h != nil {
		t.Errorf("RetryInProgress must not report a hold: got %+v", h)
	}

	// No block for the current target.
	none := &v1beta1.InferenceReplicaStatus{UpdateRevision: "other-rev"}
	if h := computeRetryBlockRolloutHold(none, now); h != nil {
		t.Errorf("no matching RetryBlock must not report a hold: got %+v", h)
	}

	// The hold names the Instances on the block's revision that do not
	// serve it, in the update pass's words: a Failed row, a Restarting row
	// and a Pending row on it; not a Ready row, and not a row on another
	// revision whatever its phase.
	rows := []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: "bad-rev"},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "bad-rev"},
		{Index: 2, Phase: v1beta1.OMENativeInstanceRestarting, RunningRevision: "bad-rev"},
		{Index: 3, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: "other-rev"},
		{Index: 4, Phase: v1beta1.OMENativeInstancePending, RunningRevision: "bad-rev"},
	}
	held.InstanceStatuses = rows
	want := "update to bad-rev held after 2 failed attempt(s): ImagePullBackOff; Instances 0, 2, 4 on revision bad-rev not serving"
	if h := computeRetryBlockRolloutHold(held, now); h == nil || h.Reason != want {
		t.Errorf("a Held block must name the Instances on its revision that do not serve it:\n got %+v\nwant reason %q", h, want)
	}
	backoff.InstanceStatuses = rows[:1]
	want = "update to bad-rev in backoff after 1 failed attempt(s): CrashLoopBackOff; Instance 0 on revision bad-rev not serving"
	if h := computeRetryBlockRolloutHold(backoff, now); h == nil || h.Reason != want {
		t.Errorf("a not-yet-due Backoff must name the Instances on its revision that do not serve it:\n got %+v\nwant reason %q", h, want)
	}
}

// TestEffectiveRolloutHold pins the top-level decision effectiveRolloutHold
// makes each reconcile: no update revision always clears regardless of a
// stale signal; an observed Update-pass verdict is authoritative when the
// Update pass ran, on a converged subject as on one mid-roll; the
// persisted RetryBlock/Held state is the fallback when it did not.
func TestEffectiveRolloutHold(t *testing.T) {
	now := time.Unix(9000, 0)

	// No rollout in flight: nothing to hold, even with an exec verdict.
	noRollout := &v1beta1.InferenceReplicaStatus{}
	if h := effectiveRolloutHold(true, &workloadtypes.RolloutHold{Gate: workloadtypes.RolloutHoldGateBudget, Reason: "x", Target: "y"}, noRollout, false, now); h != nil {
		t.Errorf("no UpdateRevision must clear regardless of exec verdict: got %+v", h)
	}

	// Converged (CurrentRevision == UpdateRevision): the verdict the Update
	// pass reports stands, a hold for promoted sets that crash after the
	// roll completed as much as the nil a roll with nothing left reports.
	converged := &v1beta1.InferenceReplicaStatus{CurrentRevision: "rev-a", UpdateRevision: "rev-a"}
	crashedAfterTheRoll := &workloadtypes.RolloutHold{Gate: workloadtypes.RolloutHoldGateRetryBlock, Reason: "update to rev-a retrying one attempt at a time after 1 failed attempt(s): Error; Instance 0 on revision rev-a not serving", Target: "rev-a"}
	if h := effectiveRolloutHold(true, crashedAfterTheRoll, converged, false, now); h == nil || h.Gate != v1beta1.RolloutHoldGateRetryBlock || h.Reason != crashedAfterTheRoll.Reason || h.Target != "rev-a" {
		t.Errorf("a converged subject must surface the observed hold its promoted sets stand behind: got %+v", h)
	}
	if h := effectiveRolloutHold(true, nil, converged, false, now); h != nil {
		t.Errorf("a converged subject whose Update pass reported nothing to hold must clear: got %+v", h)
	}
	// Converged with no verdict this pass: the persisted hold stands, and a
	// same-target block the ladder still holds stands ahead of it.
	converged.RolloutHold = &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateBudget, Reason: "per-Component unavailability budget 1 exhausted; Instance 0 on revision rev-a not serving", Target: "rev-a", Since: metav1.NewTime(now.Add(-time.Minute))}
	if h := effectiveRolloutHold(false, nil, converged, false, now); h == nil || h.Gate != v1beta1.RolloutHoldGateBudget || !h.Since.Equal(&converged.RolloutHold.Since) {
		t.Errorf("a converged subject with no verdict this pass must keep the persisted hold as written: got %+v", h)
	}
	// The pass that finds nothing to update reports a nil verdict, and the
	// nil verdict outranks the persisted budget hold.
	if h := effectiveRolloutHold(true, nil, converged, false, now); h != nil {
		t.Errorf("a converged subject whose Update pass found nothing to update must clear the persisted hold: got %+v", h)
	}
	converged.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: "rev-a", State: v1beta1.RetryBlockHeld, AttemptsStarted: 3, Reason: "Error"}}
	if h := effectiveRolloutHold(false, nil, converged, false, now); h == nil || h.Gate != v1beta1.RolloutHoldGateHeld {
		t.Errorf("a converged subject whose ladder holds the revision must report the Held block when the Update pass did not run: got %+v", h)
	}

	inFlight := &v1beta1.InferenceReplicaStatus{CurrentRevision: "rev-a", UpdateRevision: "rev-b"}

	// Update pass ran and found nothing to hold (forward progress) ->
	// clear even though the rollout is still in flight.
	if h := effectiveRolloutHold(true, nil, inFlight, false, now); h != nil {
		t.Errorf("Update pass ran with a nil verdict must clear: got %+v", h)
	}

	// Update pass ran and denied a fresh start -> the exec verdict wins,
	// converted to the v1beta1 shape.
	h := effectiveRolloutHold(true, &workloadtypes.RolloutHold{
		Gate: workloadtypes.RolloutHoldGateSequential, Reason: "Sequential waiting on decoder", Target: "rev-b",
	}, inFlight, false, now)
	if h == nil || h.Gate != v1beta1.RolloutHoldGateSequential || h.Reason != "Sequential waiting on decoder" || h.Target != "rev-b" {
		t.Errorf("an observed exec denial must be surfaced verbatim: got %+v", h)
	}

	// Update pass did NOT run this reconcile -> fall back to the
	// persisted RetryBlock/Held state.
	inFlight.RetryBlocks = []v1beta1.RetryBlock{
		{TargetRevision: "rev-b", State: v1beta1.RetryBlockHeld, AttemptsStarted: 2, Reason: "ImagePullBackOff"},
	}
	if h := effectiveRolloutHold(false, nil, inFlight, false, now); h == nil || h.Gate != v1beta1.RolloutHoldGateHeld {
		t.Errorf("Update pass not run must fall back to the persisted RetryBlock/Held state: got %+v", h)
	}

	// Update pass did NOT run and the target carries no block -> the
	// persisted hold stands as written, Since included: the pass that
	// could replace or clear it never ran.
	persisted := &v1beta1.InferenceReplicaStatus{
		CurrentRevision: "rev-a", UpdateRevision: "rev-b",
		RolloutHold: &v1beta1.RolloutHold{
			Gate: v1beta1.RolloutHoldGateBudget, Reason: "per-Component surge budget 1 exhausted (would become 2)", Target: "rev-b",
			Since: metav1.NewTime(now.Add(-time.Minute)),
		},
	}
	if h := effectiveRolloutHold(false, nil, persisted, false, now); h == nil || h.Gate != v1beta1.RolloutHoldGateBudget || h.Reason != persisted.RolloutHold.Reason || !h.Since.Equal(&persisted.RolloutHold.Since) {
		t.Errorf("Update pass not run must keep the persisted hold as written: got %+v", h)
	}

	// Update pass did NOT run and a same-target block holds every fresh
	// start at the trigger stage -> the block is the hold that stands,
	// ahead of the persisted one.
	persisted.RetryBlocks = []v1beta1.RetryBlock{
		{TargetRevision: "rev-b", State: v1beta1.RetryBlockHeld, AttemptsStarted: 2, Reason: "ImagePullBackOff"},
	}
	if h := effectiveRolloutHold(false, nil, persisted, false, now); h == nil || h.Gate != v1beta1.RolloutHoldGateHeld {
		t.Errorf("a same-target Held block must stand ahead of the persisted hold when the Update pass did not run: got %+v", h)
	}
}

// TestEffectiveRolloutHold_APassThatRemovedAnInstanceCarriesNoRecordedHold
// checks the one case in which a pass with no answer from the update
// position does not keep the persisted hold: it removed an Instance. The hold an earlier pass recorded
// describes the Instances that pass saw, so the write that removes one of
// them carries no hold it did not observe; a same-target retry record, read
// off live status, is the hold that stands either way; and a pass that
// removed nothing keeps the persisted hold as written.
//
// Cells: instance/Ready/gate.deny[Budget]/before
func TestEffectiveRolloutHold_APassThatRemovedAnInstanceCarriesNoRecordedHold(t *testing.T) {
	now := time.Unix(9000, 0)
	recorded := &v1beta1.RolloutHold{
		Gate: v1beta1.RolloutHoldGateBudget, Target: "rev-a",
		Reason: "per-Component surge budget 1 exhausted; Instance 0 on revision rev-a not serving",
		Since:  metav1.NewTime(now.Add(-time.Minute)),
	}
	status := &v1beta1.InferenceReplicaStatus{
		CurrentRevision: "rev-a", UpdateRevision: "rev-a",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a"},
		},
		RolloutHold: recorded.DeepCopy(),
	}

	if h := effectiveRolloutHold(false, nil, status, true, now); h != nil {
		t.Errorf("a pass that removed an Instance and reported no answer must carry no recorded hold: got %+v", h)
	}
	if h := effectiveRolloutHold(false, nil, status, false, now); h == nil || h.Reason != recorded.Reason || !h.Since.Equal(&recorded.Since) {
		t.Errorf("a pass that removed nothing and reported no answer must keep the persisted hold as written: got %+v", h)
	}

	// An answer this pass reported is written as reported, removal or not.
	observed := &workloadtypes.RolloutHold{Gate: workloadtypes.RolloutHoldGateBudget, Reason: "per-Component surge budget 1 exhausted (would become 2)", Target: "rev-a"}
	if h := effectiveRolloutHold(true, observed, status, true, now); h == nil || h.Reason != observed.Reason {
		t.Errorf("an observed answer must be written as reported: got %+v", h)
	}
	if h := effectiveRolloutHold(true, nil, status, true, now); h != nil {
		t.Errorf("an observed nil answer must clear: got %+v", h)
	}

	// The retry record is live state: it is the hold that stands after a
	// removal, worded over the rows that remain, so it names no Instance
	// that is gone.
	status.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: "rev-a", State: v1beta1.RetryBlockHeld, AttemptsStarted: 3, Reason: "Error"}}
	want := "update to rev-a held after 3 failed attempt(s): Error"
	if h := effectiveRolloutHold(false, nil, status, true, now); h == nil || h.Gate != v1beta1.RolloutHoldGateHeld || h.Reason != want {
		t.Errorf("a same-target Held record must be the hold that stands after a removal, read off the live rows:\n got %+v\nwant reason %q", h, want)
	}
}

// TestAggregateAndWriteStatus_RolloutHold_ChurnSafeAcrossReconciles proves
// the end-to-end write contract: a fresh denial writes and stamps Since; a
// byte-identical repeat denial performs ZERO writes (ResourceVersion
// unchanged); and forward progress (a nil exec verdict) clears the hold
// with a write.
func TestAggregateAndWriteStatus_RolloutHold_ChurnSafeAcrossReconciles(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.CurrentRevision = "rev-prior"
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-prior"},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	slice0 := sliceForIRPod(ir, pod0, true)
	r, c := newReconciler(t, ir, pod0, slice0)

	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-target"}}
	key := client.ObjectKeyFromObject(ir)

	budgetHold := func(inFlight int) *workloadtypes.RolloutHold {
		return &workloadtypes.RolloutHold{
			Gate:   workloadtypes.RolloutHoldGateBudget,
			Reason: fmt.Sprintf("per-Component surge budget 2 exhausted (would become %d)", inFlight),
			Target: target.Name,
		}
	}

	// Pass 1: a fresh denial -> the hold is recorded with Since stamped.
	g.Expect(writeStatus(r, ir, plan, target, true, budgetHold(3))).To(gomega.Succeed())
	afterFirst := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, afterFirst)).To(gomega.Succeed())
	g.Expect(afterFirst.Status.RolloutHold).NotTo(gomega.BeNil())
	g.Expect(afterFirst.Status.RolloutHold.Gate).To(gomega.Equal(v1beta1.RolloutHoldGateBudget))
	since := afterFirst.Status.RolloutHold.Since
	g.Expect(since.IsZero()).To(gomega.BeFalse())

	// Pass 2: byte-identical denial -> ZERO writes (ResourceVersion
	// unchanged) and Since untouched.
	rvAfterFirst := afterFirst.ResourceVersion
	g.Expect(writeStatus(r, afterFirst.DeepCopy(), plan, target, true, budgetHold(3))).To(gomega.Succeed())
	afterRepeat := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, afterRepeat)).To(gomega.Succeed())
	g.Expect(afterRepeat.ResourceVersion).To(gomega.Equal(rvAfterFirst),
		"an identical repeat denial must perform ZERO writes")
	g.Expect(afterRepeat.Status.RolloutHold.Since.Equal(&since)).To(gomega.BeTrue(),
		"Since must not move across a byte-identical repeat denial")

	// Pass 3: forward progress (nil exec verdict) -> the hold clears, and
	// this DOES write (a real state change).
	g.Expect(writeStatus(r, afterRepeat.DeepCopy(), plan, target, true, nil)).To(gomega.Succeed())
	afterClear := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, afterClear)).To(gomega.Succeed())
	g.Expect(afterClear.Status.RolloutHold).To(gomega.BeNil(), "forward progress must clear the hold")
	g.Expect(afterClear.ResourceVersion).NotTo(gomega.Equal(rvAfterFirst), "clearing the hold is a real state change")
}

// TestAggregateAndWriteStatus_RolloutHold_SoakChurnSafeAcrossMultipleReconciles
// is the regression pin for a live-countdown reason string turning a
// multi-minute Sequential.Soak window into a per-reconcile status-write
// storm: the coordination gate's soak-denial message
// (coordination.CheckSequential) carries only stable facts (component +
// configured duration), so driving several reconciles "mid-soak" with the
// identical exec verdict must perform ZERO writes after the first and
// must never move Since — exactly the same contract
// TestAggregateAndWriteStatus_RolloutHold_ChurnSafeAcrossReconciles proves
// for a Budget hold, pinned here against the specific reason shape a
// Sequential soak produces.
func TestAggregateAndWriteStatus_RolloutHold_SoakChurnSafeAcrossMultipleReconciles(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.CurrentRevision = "rev-prior"
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-prior"},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	slice0 := sliceForIRPod(ir, pod0, true)
	r, c := newReconciler(t, ir, pod0, slice0)

	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-target"}}
	key := client.ObjectKeyFromObject(ir)

	// coordination.CheckSequential's soak-denial message carries only stable
	// facts for the whole soak window: component, configured duration, and the
	// completed predecessor, with no elapsed/remaining countdown.
	soakHold := &workloadtypes.RolloutHold{
		Gate:   workloadtypes.RolloutHoldGateSequential,
		Reason: "Sequential.Soak: engine waiting out the 15s soak after decoder",
		Target: target.Name,
	}

	g.Expect(writeStatus(r, ir, plan, target, true, soakHold)).To(gomega.Succeed())
	first := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, first)).To(gomega.Succeed())
	g.Expect(first.Status.RolloutHold).NotTo(gomega.BeNil())
	g.Expect(first.Status.RolloutHold.Gate).To(gomega.Equal(v1beta1.RolloutHoldGateSequential))
	rv := first.ResourceVersion
	since := first.Status.RolloutHold.Since
	g.Expect(since.IsZero()).To(gomega.BeFalse())

	// Simulate several reconciles landing mid-soak (e.g. the dispatcher's
	// short requeue firing repeatedly while the soak elapses). Every one
	// observes the identical exec verdict, since the gate's message does not
	// depend on elapsed time.
	live := first
	for i := 0; i < 4; i++ {
		g.Expect(writeStatus(r, live.DeepCopy(), plan, target, true, soakHold)).To(gomega.Succeed())
		next := &v1beta1.InferenceReplica{}
		g.Expect(c.Get(context.Background(), key, next)).To(gomega.Succeed())
		g.Expect(next.ResourceVersion).To(gomega.Equal(rv),
			"reconcile %d mid-soak must perform ZERO writes (identical Sequential.Soak reason)", i+2)
		g.Expect(next.Status.RolloutHold.Since.Equal(&since)).To(gomega.BeTrue(),
			"reconcile %d mid-soak must not move Since", i+2)
		live = next
	}
}

// TestAggregateAndWriteStatus_RolloutHold_PausedRetryBlockFallbackChurnSafe
// checks the hold surface under an operator pause. Plan returns before
// ever reaching Update selection while paused (see workload/plan_decision.go),
// so executeUpdatePass never runs and RecordRolloutHold is never invoked —
// every paused reconcile calls aggregateAndWriteStatus with
// holdObserved=false, exercising the same RetryBlock/Held fallback used
// when nothing was gated. A standing Held block must keep reporting
// (and keep its Since) across repeated paused reconciles with ZERO
// writes — pausing must not fabricate a fresh Since nor storm the
// apiserver.
func TestAggregateAndWriteStatus_RolloutHold_PausedRetryBlockFallbackChurnSafe(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.CurrentRevision = "rev-prior"
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-prior"},
	}
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{
		{TargetRevision: "rev-target", State: v1beta1.RetryBlockHeld, AttemptsStarted: 2, Reason: "ImagePullBackOff"},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	slice0 := sliceForIRPod(ir, pod0, true)
	r, c := newReconciler(t, ir, pod0, slice0)

	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-target"}}
	key := client.ObjectKeyFromObject(ir)

	// holdObserved=false on every call: the Update pass is parked by
	// Paused, exactly as it would be on every reconcile while paused.
	g.Expect(writeStatus(r, ir, plan, target, false, nil)).To(gomega.Succeed())
	first := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, first)).To(gomega.Succeed())
	g.Expect(first.Status.RolloutHold).NotTo(gomega.BeNil())
	g.Expect(first.Status.RolloutHold.Gate).To(gomega.Equal(v1beta1.RolloutHoldGateHeld))
	rv := first.ResourceVersion
	since := first.Status.RolloutHold.Since
	g.Expect(since.IsZero()).To(gomega.BeFalse())

	live := first
	for i := 0; i < 3; i++ {
		g.Expect(writeStatus(r, live.DeepCopy(), plan, target, false, nil)).To(gomega.Succeed())
		next := &v1beta1.InferenceReplica{}
		g.Expect(c.Get(context.Background(), key, next)).To(gomega.Succeed())
		g.Expect(next.ResourceVersion).To(gomega.Equal(rv),
			"paused reconcile %d must perform ZERO writes", i+2)
		g.Expect(next.Status.RolloutHold.Since.Equal(&since)).To(gomega.BeTrue(),
			"paused reconcile %d must not fabricate a fresh Since", i+2)
		live = next
	}
}

// TestAggregateAndWriteStatus_RolloutHold_ConvergedSubjectPublishesTheHoldItsSetsStandBehind
// pins the hold on a subject whose current revision is its update
// revision: a roll that completed before its promoted sets crashed still
// stands behind the ladder that counts the crashes, and the Update pass's
// verdict is written as it is for a roll in flight. A pass that reports
// no verdict keeps it as written, and the pass that reports nothing to
// hold clears it.
//
// Cells: instance/Ready/gate.deny[RetryBlock]/before
func TestAggregateAndWriteStatus_RolloutHold_ConvergedSubjectPublishesTheHoldItsSetsStandBehind(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-target"}}
	ir.Status.CurrentRevision = target.Name
	ir.Status.UpdateRevision = target.Name
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: target.Name},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	slice0 := sliceForIRPod(ir, pod0, true)
	r, c := newReconciler(t, ir, pod0, slice0)

	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	key := client.ObjectKeyFromObject(ir)
	retryScheduleHold := &workloadtypes.RolloutHold{
		Gate:   workloadtypes.RolloutHoldGateRetryBlock,
		Reason: "update to rev-target retrying one attempt at a time after 1 failed attempt(s): Error; Instance 0 on revision rev-target not serving; the attempt rebuilds Instance 0",
		Target: target.Name,
	}

	// The Update pass reported the retry schedule as the hold the roll stands behind.
	g.Expect(writeStatus(r, ir, plan, target, true, retryScheduleHold)).To(gomega.Succeed())
	held := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, held)).To(gomega.Succeed())
	g.Expect(held.Status.CurrentRevision).To(gomega.Equal(held.Status.UpdateRevision), "the subject is converged")
	g.Expect(held.Status.RolloutHold).NotTo(gomega.BeNil(), "a converged subject must publish the hold its crashed sets stand behind")
	g.Expect(held.Status.RolloutHold.Gate).To(gomega.Equal(v1beta1.RolloutHoldGateRetryBlock))
	g.Expect(held.Status.RolloutHold.Reason).To(gomega.Equal(retryScheduleHold.Reason))
	g.Expect(held.Status.RolloutHold.Target).To(gomega.Equal(target.Name))
	since := held.Status.RolloutHold.Since
	g.Expect(since.IsZero()).To(gomega.BeFalse())

	// A pass the repair consumed reports no verdict: the hold stands as written.
	g.Expect(writeStatus(r, held.DeepCopy(), plan, target, false, nil)).To(gomega.Succeed())
	standing := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, standing)).To(gomega.Succeed())
	g.Expect(standing.Status.RolloutHold).NotTo(gomega.BeNil(), "a pass without the Update pass must not clear the hold")
	g.Expect(standing.Status.RolloutHold.Reason).To(gomega.Equal(retryScheduleHold.Reason))
	g.Expect(standing.Status.RolloutHold.Since.Equal(&since)).To(gomega.BeTrue(), "a standing hold must not move Since")

	// The pass that finds nothing to hold clears it.
	g.Expect(writeStatus(r, standing.DeepCopy(), plan, target, true, nil)).To(gomega.Succeed())
	cleared := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, cleared)).To(gomega.Succeed())
	g.Expect(cleared.Status.RolloutHold).To(gomega.BeNil(), "a nil verdict must clear the hold on a converged subject")
}

// TestAggregateAndWriteStatus_RolloutHold_StandsAcrossAPassWithoutTheUpdatePass
// pins the hold's lifetime across reconciles that never reach the Update
// pass: a pass that ends on a repair, a scale wave or a dispatch hold,
// or one Plan gates before update selection. The Update pass of one
// reconcile records a Budget hold; the next two reconciles report no
// verdict at all (holdObserved=false) and the target carries no
// RetryBlock to read. The persisted hold must stand as written — Gate,
// Reason, Target and Since — with ZERO writes, and only a pass that runs
// the Update pass and observes progress clears it.
//
// Cells: instance/Ready/gate.deny[Budget]/before
func TestAggregateAndWriteStatus_RolloutHold_StandsAcrossAPassWithoutTheUpdatePass(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.CurrentRevision = "rev-prior"
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-prior"},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	slice0 := sliceForIRPod(ir, pod0, true)
	r, c := newReconciler(t, ir, pod0, slice0)

	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-target"}}
	key := client.ObjectKeyFromObject(ir)

	budgetHold := &workloadtypes.RolloutHold{
		Gate:   workloadtypes.RolloutHoldGateBudget,
		Reason: "per-Component surge budget 1 exhausted (would become 2); Instance 1 on revision rev-target not serving",
		Target: target.Name,
	}

	// The Update pass ran and denied a fresh start: the hold is recorded.
	g.Expect(writeStatus(r, ir, plan, target, true, budgetHold)).To(gomega.Succeed())
	held := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, held)).To(gomega.Succeed())
	g.Expect(held.Status.RolloutHold).NotTo(gomega.BeNil())
	g.Expect(held.Status.RolloutHold.Gate).To(gomega.Equal(v1beta1.RolloutHoldGateBudget))
	rv := held.ResourceVersion
	since := held.Status.RolloutHold.Since
	g.Expect(since.IsZero()).To(gomega.BeFalse())

	// Two reconciles that never reach the Update pass: no verdict, and no
	// RetryBlock to read. The persisted hold stands as written.
	live := held
	for _, pass := range []string{"the first pass without the Update pass", "the second pass without the Update pass"} {
		g.Expect(writeStatus(r, live.DeepCopy(), plan, target, false, nil)).To(gomega.Succeed())
		next := &v1beta1.InferenceReplica{}
		g.Expect(c.Get(context.Background(), key, next)).To(gomega.Succeed())
		g.Expect(next.Status.RolloutHold).NotTo(gomega.BeNil(),
			"%s must not clear the Budget hold: the pass that could replace it never ran", pass)
		g.Expect(next.Status.RolloutHold.Gate).To(gomega.Equal(v1beta1.RolloutHoldGateBudget), pass)
		g.Expect(next.Status.RolloutHold.Reason).To(gomega.Equal(budgetHold.Reason), pass)
		g.Expect(next.Status.RolloutHold.Target).To(gomega.Equal(target.Name), pass)
		g.Expect(next.Status.RolloutHold.Since.Equal(&since)).To(gomega.BeTrue(), "%s must not move Since", pass)
		g.Expect(next.ResourceVersion).To(gomega.Equal(rv), "%s must perform ZERO writes", pass)
		live = next
	}

	// The Update pass runs again and observes progress: the hold clears.
	g.Expect(writeStatus(r, live.DeepCopy(), plan, target, true, nil)).To(gomega.Succeed())
	cleared := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, cleared)).To(gomega.Succeed())
	g.Expect(cleared.Status.RolloutHold).To(gomega.BeNil(), "progress observed by the Update pass must clear the hold")
}

// TestAggregateAndWriteStatus_RolloutHold_TheWriteThatRemovesAnInstanceCarriesNoRecordedHold
// checks the hold across a scale-down. Four Instances serve one revision and
// Instance 0's pod set crashes after it was promoted, so the roll's hold
// reads "per-Component surge budget 1 exhausted; Instance 0 on revision
// <rev> not serving". The operator asks for one Instance. The scale wave
// removes Instance 0's row in a pass that ends at the scale-down step, before
// the update position, so the pass reports no answer. The write that removes
// the row must not carry the hold: a hold an earlier pass recorded
// describes the Instances that pass saw, and Instance 0 has no row and no
// pod from this write on.
//
// Cells: instance/Ready/gate.deny[Budget]/before, instance/Delete/Drain/pod.deleted[source]/boundary@T-delete-done
func TestAggregateAndWriteStatus_RolloutHold_TheWriteThatRemovesAnInstanceCarriesNoRecordedHold(t *testing.T) {
	g := gomega.NewWithT(t)
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-target"}}
	recorded := &v1beta1.RolloutHold{
		Gate:   v1beta1.RolloutHoldGateBudget,
		Reason: "per-Component surge budget 1 exhausted; Instance 0 on revision rev-target not serving",
		Target: target.Name,
		Since:  metav1.NewTime(time.Now().Add(-time.Minute).Truncate(time.Second)),
	}

	// The replica as the pass began: the spec asks for one Instance,
	// Instance 0 is leaving under the wave and Instance 1 serves.
	atStart := baselineIR("llama-engine", "prod", 1)
	atStart.Status.CurrentRevision = target.Name
	atStart.Status.UpdateRevision = target.Name
	atStart.Status.RolloutHold = recorded.DeepCopy()
	atStart.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 3, Phase: v1beta1.OMENativeInstanceDeleting, RunningRevision: target.Name,
			Operation: &v1beta1.InstanceOperation{ID: "delete-0", Type: v1beta1.InstanceOperationDelete, Step: "Drain"}},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: target.Name},
	}
	// The live object after the wave's write: Instance 0's row is gone and
	// its pod with it; Instance 1's pod serves.
	live := atStart.DeepCopy()
	live.Status.InstanceStatuses = live.Status.InstanceStatuses[1:]
	pod1 := podForIR(live, 1, "default", 0, true, true)
	slice1 := sliceForIRPod(live, pod1, true)
	r, c := newReconciler(t, live, pod1, slice1)

	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(live.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{
			{Index: 1, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	key := client.ObjectKeyFromObject(live)

	g.Expect(writeStatus(r, atStart, plan, target, false, nil)).To(gomega.Succeed())
	written := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, written)).To(gomega.Succeed())
	g.Expect(written.Status.InstanceStatuses).To(gomega.HaveLen(1))
	g.Expect(written.Status.InstanceStatuses[0].Index).To(gomega.Equal(int32(1)))
	g.Expect(written.Status.RolloutHold).To(gomega.BeNil(),
		"the write that removes Instance 0 must not carry the hold that names it")
	g.Expect(atStart.Status.RolloutHold).To(gomega.BeNil(), "the in-memory replica must read the same write")

	// The next pass reaches the update position and finds nothing to hold:
	// the hold stays clear and nothing is written.
	rv := written.ResourceVersion
	g.Expect(writeStatus(r, written.DeepCopy(), plan, target, true, nil)).To(gomega.Succeed())
	settled := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, settled)).To(gomega.Succeed())
	g.Expect(settled.Status.RolloutHold).To(gomega.BeNil())
	g.Expect(settled.ResourceVersion).To(gomega.Equal(rv), "a pass that changes nothing must perform ZERO writes")
}

// TestAggregateStatus_PreservesMigrations pins the status aggregator
// against silently dropping the migration authority: an IR whose status
// carries Migrations must still carry them after a full
// aggregateAndWriteStatus pass (which re-reads, recomputes counters and
// conditions, and issues a Status().Update). Mirrors
// TestAggregateStatus_PreservesRetryBlocks.
func TestAggregateStatus_PreservesMigrations(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady},
	}
	entry := acceptedEntry("u-keep")
	// Whole-second local-zone times so the fake client's serialization
	// round-trip compares DeepEqual (same trick as retryblock's mt()).
	entry.StartedAt = metav1.NewTime(migrationTestNow.Local())
	entry.Deadline = metav1.NewTime(migrationTestNow.Add(migrationTestTimeout).Local())
	ir.Status.Migrations = []v1beta1.MigrationStatus{entry}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	r, c := newReconciler(t, ir, pod0)

	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}

	g.Expect(writeStatus(r, ir, plan, nil, false, nil)).To(gomega.Succeed())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.Migrations).To(gomega.Equal([]v1beta1.MigrationStatus{entry}),
		"aggregateAndWriteStatus must never drop or rewrite persisted Migrations")
}

func TestPublicationObservationMatchesInlineV1Projection(t *testing.T) {
	ir := baselineIR("model-engine", "default", 10)
	ready := podForIR(ir, 0, "default", 0, true, true)
	ready.Spec.NodeName = "node-b"
	notReady := podForIR(ir, 1, "default", 0, false, false)
	notReady.Spec.NodeName = "node-a"
	gated := podForIR(ir, 2, "default", 0, false, false)
	gated.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example-gate"}}
	terminating := podForIR(ir, 3, "default", 0, true, true)
	terminating.Spec.NodeName = "node-c"
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	foreignOwner := podForIR(ir, 4, "default", 0, true, true)
	foreignOwner.OwnerReferences = []metav1.OwnerReference{{UID: "different-owner", Controller: boolPointer(true)}}
	malformed := podForIR(ir, 5, "default", 0, true, true)
	malformed.Labels[query.LabelInstanceIdx] = "invalid"
	liveOnly := podForIR(ir, 99, "default", 0, true, true)

	gangPods := make([]*corev1.Pod, 0, 8)
	for i := 0; i < 8; i++ {
		pod := podForIR(ir, 7, "worker", int32(i), true, true)
		if i%2 == 0 {
			pod.Spec.NodeName = "node-b"
		} else {
			pod.Spec.NodeName = "node-a"
		}
		gangPods = append(gangPods, pod)
	}

	tests := []struct {
		name      string
		statuses  []v1beta1.OMENativeInstanceStatus
		pods      []*corev1.Pod
		available map[string]struct{}
		desired   map[int32]int32
	}{
		{
			name: "stale status trails a ready singleton",
			statuses: []v1beta1.OMENativeInstanceStatus{{
				Index: 0, Phase: v1beta1.OMENativeInstanceUpdating,
			}},
			pods:      []*corev1.Pod{ready},
			available: map[string]struct{}{ready.Name: {}},
			desired:   map[int32]int32{0: 1},
		},
		{
			name:     "scale-down row falls back to observed pod count",
			statuses: []v1beta1.OMENativeInstanceStatus{fullyPopulatedInstanceStatus(0)},
			pods:     []*corev1.Pod{ready},
			available: map[string]struct{}{
				ready.Name: {},
			},
			desired: map[int32]int32{9: 1},
		},
		{
			name: "stale status leads a non-ready singleton",
			statuses: []v1beta1.OMENativeInstanceStatus{{
				Index: 1, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1,
				AvailablePodCount: 1, ScheduledPodCount: 1, Admitted: true,
				NodesOccupied: []string{"old-node"},
			}},
			pods:    []*corev1.Pod{notReady},
			desired: map[int32]int32{1: 1},
		},
		{
			name:     "zero-pod create window",
			statuses: []v1beta1.OMENativeInstanceStatus{fullyPopulatedInstanceStatus(6)},
			desired:  map[int32]int32{6: 1},
		},
		{
			name: "admission-gated pod",
			statuses: []v1beta1.OMENativeInstanceStatus{{
				Index: 2, Admitted: true,
			}},
			pods:    []*corev1.Pod{gated},
			desired: map[int32]int32{2: 1},
		},
		{
			name: "eight-pod gang with duplicate nodes",
			statuses: []v1beta1.OMENativeInstanceStatus{
				fullyPopulatedInstanceStatus(7),
				fullyPopulatedInstanceStatus(7),
			},
			pods: gangPods,
			available: map[string]struct{}{
				gangPods[0].Name: {}, gangPods[1].Name: {}, gangPods[2].Name: {}, gangPods[3].Name: {},
			},
			desired: map[int32]int32{7: 8},
		},
		{
			name: "selector membership includes terminating and foreign-owner pods",
			statuses: []v1beta1.OMENativeInstanceStatus{
				{Index: 3},
				{Index: 4},
			},
			pods:      []*corev1.Pod{terminating, foreignOwner},
			available: map[string]struct{}{foreignOwner.Name: {}},
			desired:   map[int32]int32{3: 1, 4: 1},
		},
		{
			name: "malformed and rowless pod indexes do not create rows",
			statuses: []v1beta1.OMENativeInstanceStatus{
				fullyPopulatedInstanceStatus(5),
				fullyPopulatedInstanceStatus(8),
			},
			pods:    []*corev1.Pod{malformed, liveOnly},
			desired: map[int32]int32{5: 1, 8: 1},
		},
		{
			name:     "nil status remains nil",
			statuses: nil,
			pods:     []*corev1.Pod{liveOnly},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			original := cloneAPIInstanceStatuses(test.statuses)
			byIndex := query.BucketPodsByInstanceIdx(test.pods)
			want := legacyInlineV1Projection(test.statuses, byIndex, test.available)
			wantCounters := legacyInlineV1ComponentCounters(want, test.desired, "rev-running")

			observation, err := workload.NewOwnedPublicationObservation(
				v1beta1convert.InstanceStatusSliceToWorkload(test.statuses),
				workload.NewCachedSelectorPodObservation(test.pods, nil),
				test.available, workloadstatus.AvailabilityWindow{},
			)
			if err != nil {
				t.Fatalf("NewOwnedPublicationObservation: %v", err)
			}
			materialized, gotCounters, err := observation.TakeInlineV1Publication(fixture.PlanWithDesiredPods(test.desired), "rev-running")
			if err != nil {
				t.Fatalf("TakeInlineV1Publication: %v", err)
			}
			got := v1beta1convert.InstanceStatusSliceFromWorkload(materialized)

			if !reflect.DeepEqual(got, want) {
				t.Fatalf("publication projection mismatch\n got: %#v\nwant: %#v", got, want)
			}
			if !reflect.DeepEqual(test.statuses, original) {
				t.Fatalf("input status mutated\n got: %#v\nwant: %#v", test.statuses, original)
			}
			if gotCounters != wantCounters {
				t.Fatalf("publication counters mismatch\n got: %+v\nwant: %+v", gotCounters, wantCounters)
			}
		})
	}
}

func TestPublicationObservationMatchesInlineV1ProjectionAtScale(t *testing.T) {
	tests := []struct {
		name                   string
		instances              int
		podsPerInstance        int
		desiredPodsPerInstance int
		readyPodsPerInstance   int
		assertReadyReplicas    bool
		wantReadyReplicas      int32
	}{
		{name: "empty", instances: 0, podsPerInstance: 1},
		{name: "singleton", instances: 1, podsPerInstance: 1},
		{
			name: "eight-pod gang with one surge pod", instances: 1, podsPerInstance: 9,
			desiredPodsPerInstance: 8, readyPodsPerInstance: 8,
			assertReadyReplicas: true, wantReadyReplicas: 1,
		},
		{name: "one hundred single-pod instances", instances: 100, podsPerInstance: 1},
		{name: "two thousand single-pod instances", instances: 2000, podsPerInstance: 1},
		{name: "one hundred eight-pod gangs", instances: 100, podsPerInstance: 8},
		{name: "two thousand eight-pod gangs", instances: 2000, podsPerInstance: 8},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			desiredPods := test.desiredPodsPerInstance
			if desiredPods == 0 {
				desiredPods = test.podsPerInstance
			}
			ir := baselineIR("model-engine", "default", int32(test.instances))
			statuses := make([]v1beta1.OMENativeInstanceStatus, test.instances)
			pods := make([]*corev1.Pod, 0, test.instances*test.podsPerInstance+2)
			available := make(map[string]struct{})
			desired := make(map[int32]int32, test.instances)
			for index := 0; index < test.instances; index++ {
				statuses[index] = fullyPopulatedInstanceStatus(int32(index))
				desired[int32(index)] = int32(desiredPods)
				for ordinal := 0; ordinal < test.podsPerInstance; ordinal++ {
					ready := (index+ordinal)%3 != 0
					if test.readyPodsPerInstance > 0 {
						ready = ordinal < test.readyPodsPerInstance
					}
					serving := ready && (index+ordinal)%2 == 0
					runner := "default"
					if test.podsPerInstance > 1 {
						runner = "worker"
					}
					pod := podForIR(ir, int32(index), runner, int32(ordinal), ready, serving)
					if ordinal%5 != 0 {
						pod.Spec.NodeName = fmt.Sprintf("node-%02d", ordinal%4)
					}
					if (index+ordinal)%17 == 0 {
						pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example-gate"}}
					}
					if ready && (index+ordinal)%4 != 0 {
						available[pod.Name] = struct{}{}
					}
					pods = append(pods, pod)
				}
			}
			rowless := podForIR(ir, int32(test.instances+10), "default", 0, true, true)
			malformed := podForIR(ir, int32(test.instances+11), "default", 0, true, true)
			malformed.Labels[query.LabelInstanceIdx] = "invalid"
			pods = append(pods, rowless, malformed)

			byIndex := query.BucketPodsByInstanceIdx(pods)
			want := legacyInlineV1Projection(statuses, byIndex, available)
			wantCounters := legacyInlineV1ComponentCounters(want, desired, "rev-running")
			observation, err := workload.NewOwnedPublicationObservation(
				v1beta1convert.InstanceStatusSliceToWorkload(statuses),
				workload.NewCachedSelectorPodObservation(pods, nil),
				available, workloadstatus.AvailabilityWindow{},
			)
			if err != nil {
				t.Fatalf("NewOwnedPublicationObservation: %v", err)
			}
			materialized, gotCounters, err := observation.TakeInlineV1Publication(fixture.PlanWithDesiredPods(desired), "rev-running")
			if err != nil {
				t.Fatalf("TakeInlineV1Publication: %v", err)
			}
			got := v1beta1convert.InstanceStatusSliceFromWorkload(materialized)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("%d x %d projection differed", test.instances, test.podsPerInstance)
			}
			if gotCounters != wantCounters {
				t.Fatalf("%d x %d counters differed: got %+v want %+v", test.instances, test.podsPerInstance, gotCounters, wantCounters)
			}
			if test.assertReadyReplicas && gotCounters.ReadyReplicas != test.wantReadyReplicas {
				t.Fatalf("ReadyReplicas = %d, want %d", gotCounters.ReadyReplicas, test.wantReadyReplicas)
			}
		})
	}
}

func legacyInlineV1Projection(instances []v1beta1.OMENativeInstanceStatus, byIndex map[int32][]*corev1.Pod, available map[string]struct{}) []v1beta1.OMENativeInstanceStatus {
	out := cloneAPIInstanceStatuses(instances)
	for i := range out {
		pods := byIndex[out[i].Index]
		out[i].PodCount = int32(len(pods))
		out[i].ReadyPodCount = workloadstatus.CountReadyPods(pods)
		out[i].ServingPodCount = workloadstatus.CountServingPods(pods)
		out[i].AvailablePodCount, _ = workloadstatus.CountAvailablePods(pods, available, workloadstatus.AvailabilityWindow{})
		out[i].ScheduledPodCount = workloadstatus.CountScheduledPods(pods)
		out[i].Admitted = legacyPodsAdmitted(pods)
		out[i].NodesOccupied = workloadstatus.UniqueNodes(pods)
	}
	return out
}

func legacyInlineV1ComponentCounters(instances []v1beta1.OMENativeInstanceStatus, desiredByIdx map[int32]int32, targetRevision string) workload.ComponentCounters {
	counters := workload.ComponentCounters{Replicas: int32(len(instances))}
	target := query.RevisionFromName(targetRevision)
	for _, instance := range instances {
		desired := legacyDesiredPodCount(desiredByIdx, instance.Index, instance.PodCount)
		if legacyInstanceMeetsThreshold(instance.PodCount, instance.ReadyPodCount, desired) {
			counters.ReadyReplicas++
		}
		if legacyInstanceMeetsThreshold(instance.PodCount, instance.ServingPodCount, desired) {
			counters.ServingReplicas++
		}
		if legacyInstanceMeetsThreshold(instance.PodCount, instance.AvailablePodCount, desired) {
			counters.AvailableReplicas++
		}
		if targetRevision != "" && query.RevisionFromName(instance.RunningRevision).Same(target) {
			counters.UpdatedReplicas++
			if legacyInstanceMeetsThreshold(instance.PodCount, instance.ReadyPodCount, desired) {
				counters.UpdatedReadyReplicas++
			}
		}
	}
	return counters
}

func legacyDesiredPodCount(desiredByIdx map[int32]int32, index, observed int32) int32 {
	if desiredByIdx != nil {
		if desired, ok := desiredByIdx[index]; ok {
			return desired
		}
	}
	return observed
}

func legacyInstanceMeetsThreshold(observed, satisfying, desired int32) bool {
	if observed == 0 {
		return false
	}
	if desired <= 0 {
		return satisfying == observed
	}
	return satisfying >= desired
}

func cloneAPIInstanceStatuses(in []v1beta1.OMENativeInstanceStatus) []v1beta1.OMENativeInstanceStatus {
	return v1beta1convert.InstanceStatusSliceFromWorkload(v1beta1convert.InstanceStatusSliceToWorkload(in))
}

func legacyPodsAdmitted(pods []*corev1.Pod) bool {
	if len(pods) == 0 {
		return false
	}
	for _, pod := range pods {
		if workloadtypes.PodAdmissionGated(pod) {
			return false
		}
	}
	return true
}

func boolPointer(value bool) *bool { return &value }

// TestAggregateStatus_PreservesRetryBlocks pins the status aggregator
// against silently dropping the persisted retry authority: an IR whose
// status carries a RetryBlock must still carry it after a full
// aggregateAndWriteStatus pass (which re-reads, recomputes counters and
// conditions, and issues a Status().Update). A status rebuild that
// reconstructs Status from scratch instead of mutating the re-read
// object would fail here.
func TestAggregateStatus_PreservesRetryBlocks(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady},
	}
	block := v1beta1.RetryBlock{
		TargetRevision:  "rev-broken",
		State:           v1beta1.RetryBlockHeld,
		AttemptsStarted: 3,
		FirstFailureAt:  mt(9, 0),
		LastFailureAt:   mt(10, 0),
		Reason:          "ImagePullBackOff",
	}
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{block}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	r, c := newReconciler(t, ir, pod0)

	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}

	// The first pass over a fresh IR stamps counters/conditions, so a
	// real Status().Update lands — this is the write that would drop the
	// block if the aggregator rebuilt status instead of mutating it.
	g.Expect(writeStatus(r, ir, plan, nil, false, nil)).To(gomega.Succeed())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.RetryBlocks).To(gomega.Equal([]v1beta1.RetryBlock{block}),
		"aggregateAndWriteStatus must never drop or rewrite persisted RetryBlocks")
}

// TestReadyCondition_NoReplicas_ScaledToZero pins the scaled-to-zero
// branch: Replicas == 0 with no rollout in flight must read
// Ready=False/NoReplicas. The zero-replica check sits BEFORE the
// ReadyReplicas == Replicas comparison in the precedence chain — without
// that ordering, 0 == 0 would satisfy the AllInstancesReady branch and a
// Component with zero desired Instances would read Ready=True.
func TestReadyCondition_NoReplicas_ScaledToZero(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:        0,
		ReadyReplicas:   0,
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-a",
	}
	cond := computeReadyCondition(status, nil, nil, nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse),
		"zero desired Instances must NOT read Ready=True via the 0==0 AllInstancesReady comparison")
	g.Expect(cond.Reason).To(gomega.Equal(ReasonNoReplicas))
}

// TestReadyCondition_RolloutOutranksNoReplicas pins the documented
// precedence between the rollout-in-flight branch and the zero-replica
// branch: a Component mid-rollout with a momentary zero Replicas counter
// reads Unknown/RolloutInProgress ("churning, check back"), not the
// steady-state False/NoReplicas signal.
func TestReadyCondition_RolloutOutranksNoReplicas(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:        0,
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-b",
	}
	cond := computeReadyCondition(status, nil, nil, nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionUnknown))
	g.Expect(cond.Reason).To(gomega.Equal(ReasonRolloutInProgress),
		"an in-flight rollout outranks the zero-replica branch in the precedence chain")
}

// TestReadyCondition_FailedOutranksNoReplicas pins that the
// InstanceFailed override is the highest-priority branch even against a
// zero Replicas counter: a lingering Failed Instance row must surface as
// False/InstanceFailed, not the softer False/NoReplicas.
func TestReadyCondition_FailedOutranksNoReplicas(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:        0,
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-a",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceFailed},
		},
	}
	cond := computeReadyCondition(status, nil, nil, nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse))
	g.Expect(cond.Reason).To(gomega.Equal(ReasonInstanceFailed),
		"a Failed Instance is the most specific signal and must outrank NoReplicas")
}

// TestReadyCondition_StagedUnderAPartitionAboveTheOldCount records the Ready
// condition of a member whose partition asks for more held Instances than
// still run the prior revision. 12 Instances, 8 on the new revision and 4
// on the old, all Ready, under a partition of 8 (raised after 8 moved):
// Ready=True/Staged, the message naming the 4 held and the 4 fewer than
// the partition asks for. The same shape under a partition of 4 keeps the
// exact message. 4 Instances all on the old revision under a partition of
// 6 (the count scaled below the partition) read Staged too. A member whose
// every Instance moved under a partition of 8 is complete, not staged:
// AllInstancesReady once its current revision is promoted.
func TestReadyCondition_StagedUnderAPartitionAboveTheOldCount(t *testing.T) {
	g := gomega.NewWithT(t)
	rows := func(onNew, onOld int) []v1beta1.OMENativeInstanceStatus {
		var out []v1beta1.OMENativeInstanceStatus
		for i := 0; i < onNew+onOld; i++ {
			rev := "rev-b"
			if i >= onNew {
				rev = "rev-a"
			}
			out = append(out, v1beta1.OMENativeInstanceStatus{Index: int32(i), Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rev})
		}
		return out
	}
	userPartition := func(p int32) *v1beta1.LifecycleSpec {
		return &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
			RollingUpdate: &v1beta1.RollingUpdate{Partition: &p}}}
	}
	status := &v1beta1.InferenceReplicaStatus{
		Replicas: 12, ReadyReplicas: 12, UpdatedReplicas: 8, UpdatedReadyReplicas: 8,
		CurrentRevision: "rev-a", UpdateRevision: "rev-b",
		InstanceStatuses: rows(8, 4),
	}

	cond := computeReadyCondition(status, nil, userPartition(8), nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue),
		"a partition of 8 over 4 Instances still on the prior revision holds those 4 and the member rests")
	g.Expect(cond.Reason).To(gomega.Equal(ReasonStaged))
	g.Expect(cond.Message).To(gomega.Equal("Staged at partition 8: 8/12 Instances on rev-b, 4 held on the prior revision (4 fewer than the partition asks for)"))

	cond = computeReadyCondition(status, nil, userPartition(4), nil)
	g.Expect(cond.Reason).To(gomega.Equal(ReasonStaged))
	g.Expect(cond.Message).To(gomega.Equal("Staged at partition 4: 8/12 Instances on rev-b, 4 held on the prior revision"),
		"a partition met exactly keeps the message it always had")

	cond = computeReadyCondition(status, nil, userPartition(2), nil)
	g.Expect(cond.Reason).To(gomega.Equal(ReasonRolloutInProgress),
		"a partition of 2 over 4 Instances still on the prior revision has two more to move")

	scaled := &v1beta1.InferenceReplicaStatus{
		Replicas: 4, ReadyReplicas: 4,
		CurrentRevision: "rev-a", UpdateRevision: "rev-b",
		InstanceStatuses: rows(0, 4),
	}
	cond = computeReadyCondition(scaled, nil, userPartition(6), nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue),
		"a count scaled below the partition rests staged with every Instance held")
	g.Expect(cond.Reason).To(gomega.Equal(ReasonStaged))
	g.Expect(cond.Message).To(gomega.Equal("Staged at partition 6: 0/4 Instances on rev-b, 4 held on the prior revision (2 fewer than the partition asks for)"))

	moved := &v1beta1.InferenceReplicaStatus{
		Replicas: 12, ReadyReplicas: 12, UpdatedReplicas: 12, UpdatedReadyReplicas: 12,
		CurrentRevision: "rev-b", UpdateRevision: "rev-b",
		InstanceStatuses: rows(12, 0),
	}
	cond = computeReadyCondition(moved, nil, userPartition(8), nil)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue))
	g.Expect(cond.Reason).To(gomega.Equal(ReasonAllInstancesReady),
		"a partition with no Instance left on the prior revision holds nothing; the member is complete, not staged")
}

// TestReadyCondition_ZeroPartitionIsNotStaged pins that an explicit
// partition of zero means "full rollout", never Staged: a shape fully
// converged onto the target revision but not yet promoted
// (CurrentRevision != UpdateRevision) reads Unknown/RolloutInProgress.
// Staged is reserved for a non-zero partition intentionally holding
// Instances on the prior revision.
func TestReadyCondition_ZeroPartitionIsNotStaged(t *testing.T) {
	g := gomega.NewWithT(t)
	part := int32(0)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:             2,
		ReadyReplicas:        2,
		UpdatedReadyReplicas: 2,
		CurrentRevision:      "rev-a",
		UpdateRevision:       "rev-b",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-b"},
			{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-b"},
		},
	}
	cond := computeReadyCondition(status, nil, nil, &v1beta1.InferenceReplicaPacing{Partition: &part})
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionUnknown))
	g.Expect(cond.Reason).To(gomega.Equal(ReasonRolloutInProgress),
		"partition=0 is a full rollout: convergence completes via promotion, not the Staged branch")
}

// TestRolloutStalledCondition_NoRolloutEver pins the empty-UpdateRevision
// branch: before any rollout has ever targeted a revision the condition
// is False/Progressing with the no-rollout message, even when an
// Instance carries a recorded failure.
func TestRolloutStalledCondition_NoRolloutEver(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas: 1,
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, LastFailure: &v1beta1.InstanceTermination{Reason: "CrashLoopBackOff"}},
		},
	}
	cond := computeRolloutStalledCondition(status)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse))
	g.Expect(cond.Reason).To(gomega.Equal(ReasonRolloutProgressing))
	g.Expect(cond.Message).To(gomega.Equal("no rollout in flight"))
}

// TestRolloutStalledCondition_ObservedGenerationStamped pins that the
// advisory condition carries ObservedGeneration off
// status.ObservedGeneration, matching the Ready condition's contract so
// consumers can correlate both conditions to a spec generation.
func TestRolloutStalledCondition_ObservedGenerationStamped(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		ObservedGeneration: 9,
		Replicas:           1,
		CurrentRevision:    "rev-a",
		UpdateRevision:     "rev-b",
	}
	cond := computeRolloutStalledCondition(status)
	g.Expect(cond.ObservedGeneration).To(gomega.Equal(int64(9)))
}

// TestRolloutStalledCondition_MultiReasonSummarySorted pins the message
// contract for a stall with heterogeneous failures: reasons are counted,
// rendered as "Reason xN", and sorted by reason so the message is
// byte-stable across reconciles (an unstable message would defeat the
// no-op write short-circuit and churn status every pass).
func TestRolloutStalledCondition_MultiReasonSummarySorted(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:        4,
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-b",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, RunningRevision: "rev-a", LastFailure: &v1beta1.InstanceTermination{Reason: "ErrImagePull"}},
			{Index: 1, RunningRevision: "rev-a", LastFailure: &v1beta1.InstanceTermination{Reason: "CrashLoopBackOff"}},
			{Index: 2, RunningRevision: "rev-a", LastFailure: &v1beta1.InstanceTermination{Reason: "CrashLoopBackOff"}},
			// Already on target: its stale failure must not count.
			{Index: 3, RunningRevision: "rev-b", LastFailure: &v1beta1.InstanceTermination{Reason: "ErrImagePull"}},
		},
	}
	cond := computeRolloutStalledCondition(status)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue))
	g.Expect(cond.Reason).To(gomega.Equal(ReasonInstancesFailing))
	g.Expect(cond.Message).To(gomega.Equal(
		"3/4 Instance(s) failing rollout to rev-b (CrashLoopBackOff x2, ErrImagePull x1)"))
	g.Expect(computeRolloutStalledCondition(status).Message).To(gomega.Equal(cond.Message),
		"the failure summary must be byte-stable across recomputations")
}

// TestRolloutStalledCondition_EmptyReasonFallback pins the summary
// fallback: a terminal failure recorded without a reason string still
// renders a meaningful message instead of an empty parenthetical.
func TestRolloutStalledCondition_EmptyReasonFallback(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:        1,
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-b",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, RunningRevision: "rev-a", LastFailure: &v1beta1.InstanceTermination{}},
		},
	}
	cond := computeRolloutStalledCondition(status)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue))
	g.Expect(cond.Message).To(gomega.ContainSubstring("terminal failure"))
}

// TestAggregateAndWriteStatus_ObservedGenerationFollowsGeneration pins
// the end-to-end ObservedGeneration contract through the aggregator: the
// persisted status stamps ObservedGeneration off metadata.generation, and
// BOTH persisted conditions (Ready + RolloutStalled) carry the same
// value, so `kubectl wait` style consumers can tell whether a condition
// reflects the spec they just wrote.
func TestAggregateAndWriteStatus_ObservedGenerationFollowsGeneration(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("status-c-engine", "status-c", 1)
	ir.Generation = 4
	r, c := newReconciler(t, ir)
	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{{
			Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		}},
	}

	g.Expect(writeStatus(r, ir, plan, nil, false, nil)).To(gomega.Succeed())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.ObservedGeneration).To(gomega.Equal(int64(4)),
		"status.observedGeneration must track metadata.generation after aggregation")

	ready := apimeta.FindStatusCondition(got.Status.Conditions, InferenceReplicaConditionReady)
	g.Expect(ready).NotTo(gomega.BeNil())
	g.Expect(ready.ObservedGeneration).To(gomega.Equal(int64(4)))
	// No Instance rows and no live pods: the aggregator publishes zero
	// counters, so the scaled-to-zero contract applies end to end.
	g.Expect(ready.Status).To(gomega.Equal(metav1.ConditionFalse))
	g.Expect(ready.Reason).To(gomega.Equal(ReasonNoReplicas))

	stalled := apimeta.FindStatusCondition(got.Status.Conditions, InferenceReplicaConditionRolloutStalled)
	g.Expect(stalled).NotTo(gomega.BeNil())
	g.Expect(stalled.ObservedGeneration).To(gomega.Equal(int64(4)))

	g.Expect(ir.Status.ObservedGeneration).To(gomega.Equal(int64(4)),
		"the caller's in-memory IR must mirror the committed ObservedGeneration")
}

func TestPlacementGuardAcknowledgement(t *testing.T) {
	for _, tt := range []struct {
		name                string
		participant, paused bool
		// generationChanged moves the live spec in something the pass read
		// (the count); annotationValueChanged moves it in an annotation
		// value the revision leaves out.
		generationChanged, annotationValueChanged bool
		wantAcknowledgement                       int64
	}{
		{name: "local clears placement acknowledgement"},
		{name: "paused member acknowledges guarded generation", participant: true, paused: true, wantAcknowledgement: 4},
		{name: "released member acknowledges generation", participant: true, wantAcknowledgement: 4},
		{name: "concurrent generation cannot be acknowledged", participant: true, paused: true, generationChanged: true, wantAcknowledgement: 3},
		{name: "concurrent write outside the templates acknowledges the live generation", participant: true, paused: true, annotationValueChanged: true, wantAcknowledgement: 5},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const key = "editor.example.com/write-counter"
			ir := baselineIR("service-engine", "team-a", 1)
			ir.Generation, ir.Status.PlacementObservedGeneration = 4, 3
			ir.Annotations[constants.RevisionExcludedAnnotationKeysAnnotationKey] = key
			ir.Spec.Runners[0].Template.Annotations = map[string]string{key: "1"}
			if tt.participant {
				ir.Spec.PlacementExecution = &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a", PauseSurge: tt.paused}
				ir.Spec.PlacementReplicaLimit = ptr.To[int32](1)
			}
			live := ir.DeepCopy()
			if tt.generationChanged {
				live.Generation++
				live.Spec.Replicas = ptr.To(int32(2))
			}
			if tt.annotationValueChanged {
				live.Generation++
				live.Spec.Runners[0].Template.Annotations[key] = "2"
			}
			r, c := newReconciler(t, live)
			plan := workloadtypes.ComponentPlan{
				Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), Replicas: 1,
				Instances: []workloadtypes.InstancePlan{{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}}},
			}
			err := writeStatus(r, ir, plan, nil, false, nil)
			if tt.generationChanged {
				if !errors.Is(err, workloadtypes.ErrStatusMutationPrecondition) {
					t.Fatalf("generation conflict: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			got := &v1beta1.InferenceReplica{}
			if err := c.Get(t.Context(), client.ObjectKeyFromObject(ir), got); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.wantAcknowledgement, got.Status.PlacementObservedGeneration); diff != "" {
				t.Errorf("persisted acknowledgement (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(got.Status.PlacementObservedGeneration, ir.Status.PlacementObservedGeneration); diff != "" {
				t.Errorf("mirrored acknowledgement (-want +got):\n%s", diff)
			}
			if tt.generationChanged {
				if diff := cmp.Diff(live.Status, got.Status); diff != "" {
					t.Errorf("unobserved generation mutated status:\n%s", diff)
				}
			}
		})
	}
}

// TestPublicationCounters_DeriveFromPodsNotPhases pins the Component
// counter contract: Replicas/Ready/Serving/Available derive from the
// live pod observation, never from the persisted per-Instance lifecycle
// Phase, while Updated/UpdatedReady additionally key off the durable
// RunningRevision row matching the target revision. A Phase that lags or
// contradicts the pod state (Failed row with a healthy pod, Ready row
// with an unready pod) must not skew any counter.
func TestPublicationCounters_DeriveFromPodsNotPhases(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("status-c-engine", "status-c", 3)
	// Phase deliberately contradicts the live pod state on every row.
	insts := []v1beta1.OMENativeInstanceStatus{
		// Row says Failed; pod is ready+serving+available, on target.
		{Index: 0, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: "rev-b"},
		// Row says Ready; pod exists but is not ContainersReady. On target.
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-b"},
		// Row says Ready; pod ready+serving but held on the prior revision.
		{Index: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a"},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	pod1 := podForIR(ir, 1, "default", 0, false, false)
	pod2 := podForIR(ir, 2, "default", 0, true, true)

	observation, err := workload.NewOwnedPublicationObservation(
		v1beta1convert.InstanceStatusSliceToWorkload(insts),
		workload.NewCachedSelectorPodObservation(nil, map[int32][]*corev1.Pod{
			0: {pod0},
			1: {pod1},
			2: {pod2},
		}),
		map[string]struct{}{pod0.Name: {}}, workloadstatus.AvailabilityWindow{},
	)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	desired := map[int32]int32{0: 1, 1: 1, 2: 1}
	_, counters, err := observation.TakeInlineV1Publication(fixture.PlanWithDesiredPods(desired), "rev-b")
	g.Expect(err).NotTo(gomega.HaveOccurred())

	g.Expect(counters.Replicas).To(gomega.Equal(int32(3)),
		"Replicas counts every published row regardless of Phase")
	g.Expect(counters.ReadyReplicas).To(gomega.Equal(int32(2)),
		"ReadyReplicas follows ContainersReady pods, ignoring the Failed lifecycle row")
	g.Expect(counters.ServingReplicas).To(gomega.Equal(int32(2)),
		"ServingReplicas follows the serving gate on live pods")
	g.Expect(counters.AvailableReplicas).To(gomega.Equal(int32(1)),
		"AvailableReplicas follows EndpointSlice membership only")
	g.Expect(counters.UpdatedReplicas).To(gomega.Equal(int32(2)),
		"UpdatedReplicas counts rows whose RunningRevision matches the target")
	g.Expect(counters.UpdatedReadyReplicas).To(gomega.Equal(int32(1)),
		"UpdatedReadyReplicas requires BOTH the target revision and a Ready pod")
}

// TestDrainOverdueCondition_CountsDeletingRowsPastTheirDeadline pins the
// advisory DrainOverdue condition: it counts the Deleting rows the
// delete pass announced as overdue, names them, and ignores rows in any
// other phase as well as ordinary failures.
//
// Cells: instance/Delete/Drain/timer.operationDeadline/before
func TestDrainOverdueCondition_CountsDeletingRowsPastTheirDeadline(t *testing.T) {
	g := gomega.NewWithT(t)
	overdue := &v1beta1.InstanceTermination{Reason: workloadtypes.DrainOverdueReason, Time: metav1.Now()}
	status := &v1beta1.InferenceReplicaStatus{
		ObservedGeneration: 4,
		Replicas:           4,
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceDeleting, LastFailure: overdue},
			{Index: 2, Phase: v1beta1.OMENativeInstanceDeleting, LastFailure: overdue},
			// Draining inside its deadline: nothing announced it.
			{Index: 3, Phase: v1beta1.OMENativeInstanceDeleting},
			// A real failure on a row that is not leaving.
			{Index: 4, Phase: v1beta1.OMENativeInstanceFailed,
				LastFailure: &v1beta1.InstanceTermination{Reason: "CrashLoopBackOff"}},
		},
	}
	cond := computeDrainOverdueCondition(status)
	g.Expect(cond.Type).To(gomega.Equal(InferenceReplicaConditionDrainOverdue))
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionTrue))
	g.Expect(cond.Reason).To(gomega.Equal(ReasonDrainsOverdue))
	g.Expect(cond.ObservedGeneration).To(gomega.Equal(int64(4)))
	g.Expect(cond.Message).To(gomega.Equal("2 Instance(s) draining past their deadline (0, 2)"))
	g.Expect(computeDrainOverdueCondition(status).Message).To(gomega.Equal(cond.Message),
		"the overdue summary must be byte-stable across recomputations")
}

// TestDrainOverdueCondition_ClearsWhenNoRowIsOverdue pins the clearing
// half: with the announced rows gone the condition reads False, and an
// announcement never makes a rollout look stalled — it records a row on
// its way out, not a failure to reach the target revision.
//
// Cells: instance/Delete/Drain/timer.operationDeadline/before
func TestDrainOverdueCondition_ClearsWhenNoRowIsOverdue(t *testing.T) {
	g := gomega.NewWithT(t)
	status := &v1beta1.InferenceReplicaStatus{
		Replicas:        2,
		CurrentRevision: "rev-a",
		UpdateRevision:  "rev-b",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-b"},
			{Index: 1, Phase: v1beta1.OMENativeInstanceDeleting, RunningRevision: "rev-a",
				LastFailure: &v1beta1.InstanceTermination{Reason: workloadtypes.DrainOverdueReason}},
		},
	}
	g.Expect(computeRolloutStalledCondition(status).Status).To(gomega.Equal(metav1.ConditionFalse),
		"an overdue drain is not a rollout failure")

	status.InstanceStatuses = status.InstanceStatuses[:1]
	cond := computeDrainOverdueCondition(status)
	g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse))
	g.Expect(cond.Reason).To(gomega.Equal(ReasonDrainsWithinDeadline))
}

// A standalone replica's selector keys on its own name, the label value its
// pods carry, not on a `<name>-<component>` derivation of it.
func TestIRLabelSelectorStringForAStandaloneReplica(t *testing.T) {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "team-a"},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}
	got := irLabelSelectorString(ir.NamePrefix(), ir.Spec.Component)
	sel, err := labels.Parse(got)
	if err != nil {
		t.Fatalf("selector %q does not parse: %v", got, err)
	}
	podLabels := func(namePrefix string) labels.Set {
		return labels.Set{
			constants.InferenceServicePodLabelKey: namePrefix,
			constants.OMEComponentLabel:           string(v1beta1.EngineComponent),
			query.LabelManagedBy:                  query.ManagedByOMENative,
			query.LabelRunner:                     workloadtypes.RunnerDefault,
		}
	}
	if !sel.Matches(podLabels("pool-a")) {
		t.Fatalf("selector %q does not match the replica's own pods", got)
	}
	if sel.Matches(podLabels("pool-a-engine")) {
		t.Fatalf("selector %q matches pods labeled pool-a-engine", got)
	}
}

// TestCurrentRevisionWithdrawalRecord pins the condition that carries a
// withdrawal across passes: raised by the write that empties the current
// revision, kept while the pair stays put, removed by the write that
// records a current revision again or moves the update revision on, and
// read back as the recorded update revision only while it stands.
func TestCurrentRevisionWithdrawalRecord(t *testing.T) {
	const prior, next = "llama-engine-aaaaaaaa", "llama-engine-bbbbbbbb"
	at := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	withdrawn := func() *v1beta1.InferenceReplicaStatus {
		st := &v1beta1.InferenceReplicaStatus{CurrentRevision: prior, UpdateRevision: prior}
		st.CurrentRevision = ""
		recordCurrentRevisionWithdrawal(st, "", prior, at)
		return st
	}
	cases := []struct {
		name  string
		write func() *v1beta1.InferenceReplicaStatus
		want  string
	}{
		{"the withdrawing write raises the record and reads it back as the update revision", withdrawn, prior},
		{"a later write with the pair unchanged keeps it", func() *v1beta1.InferenceReplicaStatus {
			st := withdrawn()
			recordCurrentRevisionWithdrawal(st, withdrawnRevisionFor(st), "", at)
			return st
		}, prior},
		{"the write that moves the update revision on removes it", func() *v1beta1.InferenceReplicaStatus {
			st := withdrawn()
			before := withdrawnRevisionFor(st)
			st.UpdateRevision = next
			recordCurrentRevisionWithdrawal(st, before, "", at)
			return st
		}, ""},
		{"the write that records a current revision again removes it", func() *v1beta1.InferenceReplicaStatus {
			st := withdrawn()
			before := withdrawnRevisionFor(st)
			st.CurrentRevision = prior
			recordCurrentRevisionWithdrawal(st, before, "", at)
			return st
		}, ""},
		{"a current revision that was never recorded is no withdrawal", func() *v1beta1.InferenceReplicaStatus {
			st := &v1beta1.InferenceReplicaStatus{UpdateRevision: prior}
			recordCurrentRevisionWithdrawal(st, "", "", at)
			return st
		}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := tc.write()
			if got := withdrawnRevisionFor(st); got != tc.want {
				t.Fatalf("withdrawnRevisionFor = %q, want %q (conditions %+v)", got, tc.want, st.Conditions)
			}
			present := apimeta.FindStatusCondition(st.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn) != nil
			if present != (tc.want != "") {
				t.Fatalf("condition present=%v, want %v", present, tc.want != "")
			}
		})
	}
}

// The HPA multiplies its ratio by the Ready pods the selector matches and
// writes the product as an Instance count, so the selector matches exactly
// one pod per Instance whatever the runner shape.
func TestIRLabelSelectorStringMatchesOnePodPerInstance(t *testing.T) {
	got := irLabelSelectorString("llama", v1beta1.EngineComponent)
	sel, err := labels.Parse(got)
	if err != nil {
		t.Fatalf("selector %q does not parse: %v", got, err)
	}
	for _, tc := range []struct {
		runner string
		want   bool
	}{
		{runner: workloadtypes.RunnerDefault, want: true},
		{runner: workloadtypes.RunnerLeader, want: true},
		{runner: workloadtypes.RunnerWorker, want: false},
	} {
		pod := labels.Set{
			constants.InferenceServicePodLabelKey: "llama",
			constants.OMEComponentLabel:           string(v1beta1.EngineComponent),
			query.LabelManagedBy:                  query.ManagedByOMENative,
			query.LabelRunner:                     tc.runner,
		}
		if sel.Matches(pod) != tc.want {
			t.Errorf("selector %q matching a %s pod = %v, want %v", got, tc.runner, !tc.want, tc.want)
		}
	}
}

// A status row whose pods on the revision it runs serve never reads Failed
// because the pods of its replacement crash, at any moment of the attempt.
// Instance 0 runs revision A; the push to revision B builds a replacement
// that crash-loops. On the first crash report the engine stamps the row
// Failed and keeps the surge attempt (a gang keeps it until the replacement
// gang is retired; a single-pod attempt is disposed in the same write).
// Between attempts, and after the retries at revision B are used up and the
// roll stops, the row is Ready on revision A again, or Failed with the spent
// attempt recorded. In every
// shape the published phase is Ready, the failure record stays, and the
// replacement gang's own row, whose pods are the crashing ones, keeps
// Failed.
func TestAggregateAndWriteStatus_PublishesReadyOverASourceWhoseReplacementCrashLoops(t *testing.T) {
	readySince := metav1.NewTime(time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC))
	failedAt := metav1.NewTime(readySince.Add(10 * time.Minute))
	slot := int32(2)
	crash := func(pod string) *v1beta1.InstanceTermination {
		return &v1beta1.InstanceTermination{PodName: pod, Reason: "CrashLoopBackOff", Time: failedAt}
	}
	surgeAttempt := func(step string, surgeIdx *int32) *v1beta1.InstanceOperation {
		return &v1beta1.InstanceOperation{ID: "surge-0", Type: v1beta1.InstanceOperationUpdate, Step: step, TargetRevision: "rev-b", SurgeIndex: surgeIdx}
	}
	onRevision := func(pod *corev1.Pod, rev string) *corev1.Pod {
		pod.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName(rev)
		return pod
	}
	tests := []struct {
		name      string
		runners   []workloadtypes.RunnerPlan
		rows      []v1beta1.OMENativeInstanceStatus
		pods      func(ir *v1beta1.InferenceReplica) []client.Object
		wantRows  int
		wantPhase map[int32]v1beta1.OMENativeInstancePhase
	}{
		{
			name:    "gang: first crash report, the source keeps its surge attempt",
			runners: []workloadtypes.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}},
			rows: []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: "rev-a", TargetRevision: "rev-b",
					ReadySince: &readySince, Operation: surgeAttempt("Surge", &slot), LastFailure: crash("model-engine-2-leader-0")},
				{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a", ReadySince: &readySince},
				{Index: 2, Incarnation: 1, Phase: v1beta1.OMENativeInstanceFailed, TargetRevision: "rev-b",
					Operation: surgeAttempt("GangSurgeTarget", nil), LastFailure: crash("model-engine-2-leader-0")},
			},
			pods: func(ir *v1beta1.InferenceReplica) []client.Object {
				return []client.Object{
					onRevision(podForIR(ir, 0, "leader", 0, true, true), "rev-a"), onRevision(podForIR(ir, 0, "worker", 0, true, true), "rev-a"),
					onRevision(podForIR(ir, 1, "leader", 0, true, true), "rev-a"), onRevision(podForIR(ir, 1, "worker", 0, true, true), "rev-a"),
					onRevision(podForIR(ir, 2, "leader", 0, false, false), "rev-b"),
				}
			},
			wantRows:  3,
			wantPhase: map[int32]v1beta1.OMENativeInstancePhase{0: v1beta1.OMENativeInstanceReady, 1: v1beta1.OMENativeInstanceReady, 2: v1beta1.OMENativeInstanceFailed},
		},
		{
			name:    "gang: between attempts and after the hold, the source is back on its revision",
			runners: []workloadtypes.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}},
			rows: []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a",
					ReadySince: &readySince, LastFailure: crash("model-engine-2-leader-0")},
				{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a", ReadySince: &readySince},
			},
			pods: func(ir *v1beta1.InferenceReplica) []client.Object {
				return []client.Object{
					onRevision(podForIR(ir, 0, "leader", 0, true, true), "rev-a"), onRevision(podForIR(ir, 0, "worker", 0, true, true), "rev-a"),
					onRevision(podForIR(ir, 1, "leader", 0, true, true), "rev-a"), onRevision(podForIR(ir, 1, "worker", 0, true, true), "rev-a"),
				}
			},
			wantRows:  2,
			wantPhase: map[int32]v1beta1.OMENativeInstancePhase{0: v1beta1.OMENativeInstanceReady, 1: v1beta1.OMENativeInstanceReady},
		},
		{
			name:    "single pod: the disposed attempt beside the serving source, between attempts and after the hold",
			runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
			rows: []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: "rev-a", TargetRevision: "rev-b",
					ReadySince: &readySince, LastFailure: crash("model-engine-0-default-1")},
				{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a", ReadySince: &readySince},
			},
			pods: func(ir *v1beta1.InferenceReplica) []client.Object {
				return []client.Object{
					onRevision(podForIR(ir, 0, "default", 0, true, true), "rev-a"), onRevision(podForIR(ir, 0, "default", 1, false, false), "rev-b"),
					onRevision(podForIR(ir, 1, "default", 0, true, true), "rev-a"),
				}
			},
			wantRows:  2,
			wantPhase: map[int32]v1beta1.OMENativeInstancePhase{0: v1beta1.OMENativeInstanceReady, 1: v1beta1.OMENativeInstanceReady},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			ir := baselineIR("model-engine", "default", 2)
			ir.Status.InstanceStatuses = test.rows
			objs := append([]client.Object{ir}, test.pods(ir)...)
			r, stored := newReconciler(t, objs...)
			plan := workloadtypes.ComponentPlan{
				Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
				Replicas:  2,
				Instances: []workloadtypes.InstancePlan{
					{Index: 0, Incarnation: 1, Runners: test.runners},
					{Index: 1, Incarnation: 1, Runners: test.runners},
				},
			}

			g.Expect(writeStatus(r, ir, plan, nil, false, nil)).To(gomega.Succeed())
			got := &v1beta1.InferenceReplica{}
			g.Expect(stored.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
			g.Expect(got.Status.InstanceStatuses).To(gomega.HaveLen(test.wantRows))
			for _, row := range got.Status.InstanceStatuses {
				g.Expect(row.Phase).To(gomega.Equal(test.wantPhase[row.Index]), "instance %d", row.Index)
			}
			source := got.Status.InstanceStatuses[0]
			g.Expect(source.LastFailure).NotTo(gomega.BeNil(), "the attempt's failure stays on the row")
			g.Expect(source.LastFailure.Reason).To(gomega.Equal("CrashLoopBackOff"))
			g.Expect(source.RunningRevision).To(gomega.Equal("rev-a"))
			g.Expect(source.Operation).To(gomega.Equal(test.rows[0].Operation), "the attempt stays as the engine left it")
			g.Expect(ir.Status.InstanceStatuses[0].Phase).To(gomega.Equal(v1beta1.OMENativeInstanceReady),
				"the caller's snapshot mirrors the published phase")

			steadyRV := got.ResourceVersion
			g.Expect(writeStatus(r, got.DeepCopy(), plan, nil, false, nil)).To(gomega.Succeed())
			steady := &v1beta1.InferenceReplica{}
			g.Expect(stored.Get(context.Background(), client.ObjectKeyFromObject(ir), steady)).To(gomega.Succeed())
			g.Expect(steady.ResourceVersion).To(gomega.Equal(steadyRV), "a steady publication performs no status write")
		})
	}
}

// TestAggregateAndWriteStatus_HeldRecordOnTheStableRevisionNamesTheInstanceOnTheService
// proves the account the service carries for an Instance a Held retry
// record keeps down. 4 engines serve version 1. Instance 0 lost a
// ConfigMap key its runner reads, its three rebuilds failed on
// CreateContainerConfigError and version 1's retry record reads Held. A
// push to version 2 was rolled back, so the current and the update
// revision are version 1 again and RolloutStalled reads False. On a pass
// that does not reach the update position (a pause, a repair of another
// Instance, a scale wave) the status writer derives the hold from the
// record itself. That hold, copied onto the service's lifecycle block,
// must name the Instance the record holds and the reason, so an operator
// reading the service does not take the rollback for four healthy
// Instances.
//
// Cells: instance/Failed/gate.deny[Held]/before
func TestAggregateAndWriteStatus_HeldRecordOnTheStableRevisionNamesTheInstanceOnTheService(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 4)
	stable := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-stable"}}
	ir.Status.CurrentRevision = stable.Name
	ir.Status.UpdateRevision = stable.Name
	readySince := metav1.NewTime(time.Now().Add(-time.Hour))
	failedAt := metav1.NewTime(time.Now().Add(-10 * time.Minute))
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: stable.Name, ReadySince: &readySince,
			LastFailure: &v1beta1.InstanceTermination{PodName: "llama-engine-0-default-0", ContainerName: "ome-container",
				Reason: "CreateContainerConfigError", Message: "configmap key not found", Time: failedAt}},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: stable.Name, ReadySince: &readySince},
		{Index: 2, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: stable.Name, ReadySince: &readySince},
		{Index: 3, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: stable.Name, ReadySince: &readySince},
	}
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{
		{TargetRevision: stable.Name, State: v1beta1.RetryBlockHeld, AttemptsStarted: 3, Reason: "CreateContainerConfigError"},
	}
	down := podForIR(ir, 0, "default", 0, false, false)
	down.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  "ome-container",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CreateContainerConfigError"}},
	}}
	objs := []client.Object{ir, down}
	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  4,
	}
	for idx := int32(0); idx < 4; idx++ {
		plan.Instances = append(plan.Instances, workloadtypes.InstancePlan{
			Index: idx, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		})
		if idx == 0 {
			continue
		}
		pod := podForIR(ir, idx, "default", 0, true, true)
		objs = append(objs, pod, sliceForIRPod(ir, pod, true))
	}
	r, c := newReconciler(t, objs...)

	// The pass ended before the update position, so it recorded no hold.
	g.Expect(writeStatus(r, ir, plan, stable, false, nil)).To(gomega.Succeed())
	live := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), live)).To(gomega.Succeed())

	stalled := apimeta.FindStatusCondition(live.Status.Conditions, InferenceReplicaConditionRolloutStalled)
	g.Expect(stalled).NotTo(gomega.BeNil())
	g.Expect(stalled.Status).To(gomega.Equal(metav1.ConditionFalse),
		"no roll is in flight after the rollback, so RolloutStalled does not carry the Instance")

	lifecycle := irprojector.IRStatusToComponentStatus(live, nil)
	g.Expect(lifecycle.RolloutHold).NotTo(gomega.BeNil(), "the Held record is the hold the service reports")
	g.Expect(lifecycle.RolloutHold.Gate).To(gomega.Equal(v1beta1.RolloutHoldGateHeld))
	g.Expect(lifecycle.RolloutHold.Target).To(gomega.Equal(stable.Name))
	g.Expect(lifecycle.RolloutHold.Reason).To(gomega.Equal(
		"update to rev-stable held after 3 failed attempt(s): CreateContainerConfigError; Instance 0 on revision rev-stable not serving"),
		"the service's copy of the hold must name the Instance the record holds and the reason")
}

// TestReconcileHeldDeadlines_PauseClearsAMoveRecordsDeadlineAndTheUnpauseStartsIt
// holds the record half of the pause: a paused replica's open move record
// loses its deadline with the pair's rows, and the first unpaused pass
// gives it a full window again. The adapter runs the step at the start of
// a paused pass with no window and at the end of every pass with the
// plan's.
func TestReconcileHeldDeadlines_PauseClearsAMoveRecordsDeadlineAndTheUnpauseStartsIt(t *testing.T) {
	g := gomega.NewWithT(t)

	sourceIdx, surgeIdx := int32(0), int32(1)
	future := metav1.NewTime(time.Now().Add(20 * time.Minute).Truncate(time.Second))
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{
			Index:       sourceIdx,
			Incarnation: 1,
			Phase:       v1beta1.OMENativeInstanceMigrating,
			Operation: &v1beta1.InstanceOperation{
				Type:       v1beta1.InstanceOperationMigrate,
				Step:       "CreateSurge",
				SurgeIndex: &surgeIdx,
				Deadline:   future,
			},
		},
		{
			Index:       surgeIdx,
			Incarnation: 1,
			Phase:       v1beta1.OMENativeInstanceCreating,
			Operation: &v1beta1.InstanceOperation{
				Type:       v1beta1.InstanceOperationMigrate,
				Step:       "CreateSurge",
				SurgeIndex: &sourceIdx,
				Deadline:   future,
			},
		},
	}
	entry := acceptedEntry("u-paused-move")
	entry.Phase = v1beta1.MigrationPhaseSurgePending
	entry.SurgeInstance = &surgeIdx
	entry.Deadline = future
	ir.Status.Migrations = []v1beta1.MigrationStatus{entry}
	r, c := newReconciler(t, ir)
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}

	// The start of a paused pass: no window, every clock cleared.
	g.Expect(r.reconcileHeldDeadlines(context.Background(), ir, nil, true, 0)).To(gomega.Succeed())
	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.Status.Migrations).To(gomega.HaveLen(1))
	g.Expect(got.Status.Migrations[0].Deadline.IsZero()).To(gomega.BeTrue(),
		"a pause must clear the move record's deadline as it clears the pair's")
	g.Expect(got.Status.Migrations[0].Phase).To(gomega.Equal(v1beta1.MigrationPhaseSurgePending))
	g.Expect(got.Status.InstanceStatuses[0].Operation.Deadline.IsZero()).To(gomega.BeTrue())

	// The first pass without the pause: a full window from now.
	before := time.Now()
	g.Expect(r.reconcileHeldDeadlines(context.Background(), got, nil, false, 30*time.Minute)).To(gomega.Succeed())
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	deadline := got.Status.Migrations[0].Deadline.Time
	g.Expect(deadline.After(before.Add(29*time.Minute))).To(gomega.BeTrue(),
		"the unpause must start the record's clock again with a full window, got %s", deadline)
	g.Expect(deadline.Before(time.Now().Add(31 * time.Minute))).To(gomega.BeTrue())
	g.Expect(got.Status.InstanceStatuses[0].Operation.Deadline.IsZero()).To(gomega.BeFalse())
}

// Condition writes and revision promotion reflect changes to the replica.

// storedCondition reads one condition of the stored replica.
func (f *conditionPromotionFixture) storedCondition(t *testing.T, condType string) metav1.Condition {
	t.Helper()
	cond := apimeta.FindStatusCondition(f.stored(t).Status.Conditions, condType)
	if cond == nil {
		t.Fatalf("the stored replica carries no %s condition", condType)
	}
	return *cond
}

// expectWrites fails unless op made the writes given, and reports the live
// reads beside them.
func (f *conditionPromotionFixture) expectWrites(tb testing.TB, step string, op func(), want int) {
	tb.Helper()
	reads, writes := f.counting(op)
	if writes != want {
		tb.Errorf("%s: live reads=%d writes=%d, want %d writes", step, reads, writes, want)
	}
}

func TestWriteAggregateCondition_AConditionRecordedAsAskedIsNotWrittenAgain(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	gang := string(workloadtypes.ConditionGangSchedulingUnavailable)
	timeout := string(workloadtypes.ConditionInstanceReadyTimeoutUnconfigured)
	before := map[string]metav1.Condition{gang: f.storedCondition(t, gang), timeout: f.storedCondition(t, timeout)}
	for i := 0; i < 3; i++ {
		f.expectWrites(t, "the gang scheduling condition recorded as asked", func() { f.writeGangSchedulingCondition(t) }, 0)
		f.expectWrites(t, "the readiness deadline condition recorded as asked", func() { f.reportReadyTimeout(t) }, 0)
	}
	for condType, recorded := range before {
		if after := f.storedCondition(t, condType); after != recorded {
			t.Errorf("the stored %s condition moved with nothing to write: %+v, was %+v", condType, after, recorded)
		}
	}
}

func TestWriteAggregateCondition_ANewConditionIsWrittenAtThePassClock(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	ready := metav1.Condition{Type: InferenceReplicaConditionCurrentRevisionWithdrawn, Status: metav1.ConditionTrue, Reason: "ProbeReason", Message: "a condition no pass has written", ObservedGeneration: f.passCopy.Generation}
	f.expectWrites(t, "a condition the store does not carry", func() {
		if err := f.writeCondition(context.Background(), ready); err != nil {
			t.Fatalf("write the condition: %v", err)
		}
	}, 1)
	expectTransitionAtThePassClock(t, f.stored(t).Status.Conditions, ready.Type)
	f.expectWrites(t, "the same condition again", func() {
		if err := f.writeCondition(context.Background(), ready); err != nil {
			t.Fatalf("write the condition again: %v", err)
		}
	}, 0)
}

// TestWriteAggregateCondition_AChangedReasonMessageOrGenerationIsWrittenAndTheTimeKept:
// a condition whose status stands and whose reason, message or observed
// generation differs is written, and the recorded transition time is kept.
func TestWriteAggregateCondition_AChangedReasonMessageOrGenerationIsWrittenAndTheTimeKept(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*metav1.Condition)
		field  func(metav1.Condition) string
	}{
		{name: "reason", change: func(c *metav1.Condition) { c.Reason = "ProbeReason" }, field: func(c metav1.Condition) string { return c.Reason }},
		{name: "message", change: func(c *metav1.Condition) { c.Message = "another message" }, field: func(c metav1.Condition) string { return c.Message }},
		{name: "observed generation", change: func(c *metav1.Condition) { c.ObservedGeneration++ }, field: func(c metav1.Condition) string { return strconv.FormatInt(c.ObservedGeneration, 10) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newConditionPromotionFixture(t, probeShape)
			gang := string(workloadtypes.ConditionGangSchedulingUnavailable)
			recorded := f.storedCondition(t, gang)
			changed := gangSchedulingAvailableCondition(f.passCopy.Generation)
			tc.change(&changed)
			changed.LastTransitionTime = metav1.NewTime(publicationClock.Add(time.Hour))
			f.expectWrites(t, "the condition with another "+tc.name, func() {
				if err := f.writeCondition(context.Background(), changed); err != nil {
					t.Fatalf("write the changed condition: %v", err)
				}
			}, 1)
			after := f.storedCondition(t, gang)
			if got, want := tc.field(after), tc.field(changed); got != want {
				t.Errorf("the stored %s is %q, want %q", tc.name, got, want)
			}
			if !after.LastTransitionTime.Time.Equal(recorded.LastTransitionTime.Time) {
				t.Errorf("the transition time moved to %s while the status stood; want %s", after.LastTransitionTime.Time, recorded.LastTransitionTime.Time)
			}
		})
	}
}

func TestWriteAggregateCondition_AChangedStatusIsWrittenAtTheTimeItNames(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	gang := string(workloadtypes.ConditionGangSchedulingUnavailable)
	changed := gangSchedulingAvailableCondition(f.passCopy.Generation)
	changed.Status = metav1.ConditionTrue
	changed.LastTransitionTime = metav1.NewTime(publicationClock.Add(time.Hour))
	f.expectWrites(t, "the condition with another status", func() {
		if err := f.writeCondition(context.Background(), changed); err != nil {
			t.Fatalf("write the changed condition: %v", err)
		}
	}, 1)
	after := f.storedCondition(t, gang)
	if after.Status != changed.Status {
		t.Errorf("the stored status is %q, want %q", after.Status, changed.Status)
	}
	if !after.LastTransitionTime.Time.Equal(changed.LastTransitionTime.Time) {
		t.Errorf("the transition time is %s after the status changed, want the time the condition names, %s", after.LastTransitionTime.Time, changed.LastTransitionTime.Time)
	}
}

func TestWriteAggregateCondition_AChangedMessageIsWrittenAndTheTimeKept(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	gang := string(workloadtypes.ConditionGangSchedulingUnavailable)
	recorded := f.storedCondition(t, gang)
	changed := gangSchedulingAvailableCondition(f.passCopy.Generation)
	changed.Message = "another message"
	changed.LastTransitionTime = metav1.NewTime(publicationClock.Add(time.Hour))
	f.expectWrites(t, "the condition with another message", func() {
		if err := f.writeCondition(context.Background(), changed); err != nil {
			t.Fatalf("write the changed condition: %v", err)
		}
	}, 1)
	after := f.storedCondition(t, gang)
	if after.Message != changed.Message {
		t.Errorf("the stored message is %q, want %q", after.Message, changed.Message)
	}
	if !after.LastTransitionTime.Time.Equal(recorded.LastTransitionTime.Time) {
		t.Errorf("the transition time moved to %s while the status stood; want %s", after.LastTransitionTime.Time, recorded.LastTransitionTime.Time)
	}
}

func TestWriteAggregateCondition_ACopyBehindTheStoresOwnConditionWritesNothing(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	gang := string(workloadtypes.ConditionGangSchedulingUnavailable)
	recorded := f.storedCondition(t, gang)
	// The copy predates the pass that wrote the condition.
	apimeta.RemoveStatusCondition(&f.passCopy.Status.Conditions, gang)
	f.expectWrites(t, "a copy behind the store's own condition", func() { f.writeGangSchedulingCondition(t) }, 0)
	if after := f.storedCondition(t, gang); after != recorded {
		t.Errorf("the stored condition moved: %+v, was %+v", after, recorded)
	}
}

func TestPromoteCurrentRevision_AReplicaAtRestIsNotWritten(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	for i := 0; i < 3; i++ {
		f.expectWrites(t, "the promotion at rest", func() { f.promote(t) }, 0)
	}
	if got := f.stored(t).Status.CurrentRevision; got != f.target.Name {
		t.Errorf("the stored current revision is %q, want %q", got, f.target.Name)
	}
}

func TestPromoteCurrentRevision_ACopyBehindTheStoresPromotionWritesNothing(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	// The copy predates the pass that promoted the revision.
	f.passCopy.Status.CurrentRevision = irstatustest.OtherRevision
	f.expectWrites(t, "a copy behind the store's promotion", func() { f.promote(t) }, 0)
	if got := f.stored(t).Status.CurrentRevision; got != f.target.Name {
		t.Errorf("the stored current revision is %q, want %q", got, f.target.Name)
	}
	if f.passCopy.Status.CurrentRevision != irstatustest.OtherRevision {
		t.Errorf("the copy's current revision moved to %q with nothing written; the pass that shows the store's write brings the name", f.passCopy.Status.CurrentRevision)
	}
}

func TestPromoteCurrentRevision_RowsRestingOnTheTargetPromoteTheStore(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	f.storeStatus(t, func(status *v1beta1.InferenceReplicaStatus) { status.CurrentRevision = irstatustest.OtherRevision })
	f.decodePassCopy(t)
	f.expectWrites(t, "rows resting on the target under another current revision", func() { f.promote(t) }, 1)
	if got := f.stored(t).Status.CurrentRevision; got != f.target.Name {
		t.Errorf("the stored current revision is %q, want %q", got, f.target.Name)
	}
	if f.passCopy.Status.CurrentRevision != f.target.Name {
		t.Errorf("the copy's current revision is %q after the write, want %q", f.passCopy.Status.CurrentRevision, f.target.Name)
	}
}

// Condition updates and revision promotion check the replica already read by the pass.

// replaceOwner deletes the stored replica and creates it again under the
// same name with another UID, as a delete and a create between two passes
// leave it.
func (f *conditionPromotionFixture) replaceOwner(tb testing.TB) {
	tb.Helper()
	replaced := f.stored(tb)
	if err := f.apiserver.Delete(context.Background(), replaced); err != nil {
		tb.Fatalf("delete the replica: %v", err)
	}
	replaced.ResourceVersion = ""
	replaced.UID = types.UID("another-uid")
	if err := f.apiserver.Create(context.Background(), replaced); err != nil {
		tb.Fatalf("create the replica again: %v", err)
	}
}

// conditionOnCopy reads one condition of the pass's copy.
func (f *conditionPromotionFixture) conditionOnCopy(t *testing.T, condType string) metav1.Condition {
	t.Helper()
	cond := apimeta.FindStatusCondition(f.passCopy.Status.Conditions, condType)
	if cond == nil {
		t.Fatalf("the pass's copy carries no %s condition", condType)
	}
	return *cond
}

func TestWriteAggregateCondition_AConditionRecordedOnTheCopyIsAnsweredWithoutARead(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	for i := 0; i < 3; i++ {
		reads, writes := f.counting(func() { f.writeGangSchedulingCondition(t) })
		expectCounts(t, "the gang scheduling condition recorded on the copy", reads, 0, writes, 0)
		reads, writes = f.counting(func() { f.reportReadyTimeout(t) })
		expectCounts(t, "the readiness deadline condition recorded on the copy", reads, 0, writes, 0)
	}
}

func TestWriteAggregateCondition_AWrittenConditionIsMirroredOntoTheCopy(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	cond := metav1.Condition{Type: InferenceReplicaConditionCurrentRevisionWithdrawn, Status: metav1.ConditionTrue, Reason: "ProbeReason", Message: "a condition no pass has written", ObservedGeneration: f.passCopy.Generation}
	write := func() {
		if err := f.writeCondition(context.Background(), cond); err != nil {
			t.Fatalf("write the condition: %v", err)
		}
	}
	reads, writes := f.counting(write)
	expectCounts(t, "a condition the copy does not carry", reads, 1, writes, 1)
	if stored, onCopy := f.storedCondition(t, cond.Type), f.conditionOnCopy(t, cond.Type); onCopy != stored {
		t.Errorf("the copy carries %+v after the write, the store %+v", onCopy, stored)
	}
	reads, writes = f.counting(write)
	expectCounts(t, "the same condition again", reads, 0, writes, 0)
}

func TestWriteAggregateCondition_ACopyBehindTheStoresOwnConditionTakesTheStoredOne(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	gang := string(workloadtypes.ConditionGangSchedulingUnavailable)
	// The store's condition transitioned an hour before this pass's clock.
	f.storeStatus(t, func(status *v1beta1.InferenceReplicaStatus) {
		apimeta.FindStatusCondition(status.Conditions, gang).LastTransitionTime = metav1.NewTime(publicationClock.Add(-time.Hour))
	})
	recorded := f.storedCondition(t, gang)
	apimeta.RemoveStatusCondition(&f.passCopy.Status.Conditions, gang)
	reads, writes := f.counting(func() { f.writeGangSchedulingCondition(t) })
	expectCounts(t, "a copy behind the store's own condition", reads, 1, writes, 0)
	if onCopy := f.conditionOnCopy(t, gang); onCopy != recorded {
		t.Errorf("the copy carries %+v after the read, the store %+v", onCopy, recorded)
	}
}

func TestWriteAggregateCondition_AStoreChangedBehindARestingCopyIsWrittenByThePassThatShowsIt(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	gang := string(workloadtypes.ConditionGangSchedulingUnavailable)
	f.storeStatus(t, func(status *v1beta1.InferenceReplicaStatus) {
		apimeta.SetStatusCondition(&status.Conditions, metav1.Condition{Type: gang, Status: metav1.ConditionTrue, Reason: "ProbeReason", Message: "changed behind the copy", ObservedGeneration: f.passCopy.Generation})
	})
	reads, writes := f.counting(func() { f.writeGangSchedulingCondition(t) })
	expectCounts(t, "the pass whose copy records the condition as asked", reads, 0, writes, 0)
	f.decodePassCopy(t)
	f.bindConditionWriter()
	reads, writes = f.counting(func() { f.writeGangSchedulingCondition(t) })
	expectCounts(t, "the pass whose copy shows the change", reads, 1, writes, 1)
	if got := f.storedCondition(t, gang); got.Status != metav1.ConditionFalse || got.Reason != string(workloadtypes.ReasonGangSchedulingAvailable) {
		t.Errorf("the stored condition after the pass: %+v, want False and %s", got, workloadtypes.ReasonGangSchedulingAvailable)
	}
}

func TestWriteAggregateCondition_ARestingCopyOverAReplacedOwnerReadsNothing(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	f.replaceOwner(t)
	reads, writes := f.counting(func() { f.writeGangSchedulingCondition(t) })
	expectCounts(t, "a condition recorded on the copy over a replaced owner", reads, 0, writes, 0)
	cond := gangSchedulingAvailableCondition(f.passCopy.Generation)
	cond.Reason = "ProbeReason"
	reads, writes = f.counting(func() {
		if err := f.writeCondition(context.Background(), cond); err == nil {
			t.Error("a condition the copy does not record is written nowhere on a replaced owner, and the writer says so")
		}
	})
	expectCounts(t, "a changed condition over a replaced owner", reads, 1, writes, 0)
}

func TestPromoteCurrentRevision_AReplicaAtRestIsAnsweredWithoutARead(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	for i := 0; i < 3; i++ {
		reads, writes := f.counting(func() { f.promote(t) })
		expectCounts(t, "the promotion at rest", reads, 0, writes, 0)
	}
}

func TestPromoteCurrentRevision_AStoreChangedBehindARestingCopyIsWrittenByThePassThatShowsIt(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	f.storeStatus(t, func(status *v1beta1.InferenceReplicaStatus) { status.CurrentRevision = irstatustest.OtherRevision })
	reads, writes := f.counting(func() { f.promote(t) })
	expectCounts(t, "the pass whose copy names the promoted revision", reads, 0, writes, 0)
	if got := f.stored(t).Status.CurrentRevision; got != irstatustest.OtherRevision {
		t.Errorf("the store names %q after a pass that read nothing, want it left at %q", got, irstatustest.OtherRevision)
	}
	f.decodePassCopy(t)
	reads, writes = f.counting(func() { f.promote(t) })
	expectCounts(t, "the pass whose copy shows the change", reads, 1, writes, 1)
	if got := f.stored(t).Status.CurrentRevision; got != f.target.Name {
		t.Errorf("the stored current revision is %q after the pass, want %q", got, f.target.Name)
	}
	if f.passCopy.Status.CurrentRevision != f.target.Name {
		t.Errorf("the copy names %q after the write, want %q", f.passCopy.Status.CurrentRevision, f.target.Name)
	}
}

func TestPromoteCurrentRevision_ARestingCopyOverAReplacedOwnerReadsNothing(t *testing.T) {
	f := newConditionPromotionFixture(t, probeShape)
	f.replaceOwner(t)
	reads, writes := f.counting(func() { f.promote(t) })
	expectCounts(t, "a promotion with nothing to write over a replaced owner", reads, 0, writes, 0)
}

// Settled conditions and revisions stay within the measured write limits.

var updateConditionPromotionGoldens = flag.Bool("update-condition-promotion", false, "re-record testdata/condition_promotion_allocations.json from this run")

// conditionPromotionReadyTimeout is the readiness deadline the operator
// configures in the fixtures: the condition the pass writes says it is set.
const conditionPromotionReadyTimeout = 30 * time.Minute

// conditionPromotionFixture is a replica at rest with the three writes a
// pass makes beside its status write: the gang pass's scheduling
// condition, the readiness deadline condition and the current revision's
// promotion. The pass's copy carries both conditions and names the
// promoted revision, as a copy decoded at the start of a pass at rest does.
type conditionPromotionFixture struct {
	*statusPublicationFixture
	writeCondition func(context.Context, metav1.Condition) error
}

// newConditionPromotionFixture settles the two conditions on the stored
// replica, decodes the pass's copy from the store and builds the condition
// writer over that copy, as buildReconcileInput does once per pass.
func newConditionPromotionFixture(tb testing.TB, shape statusPublicationShape) *conditionPromotionFixture {
	tb.Helper()
	f := &conditionPromotionFixture{statusPublicationFixture: newStatusPublicationFixture(tb, shape)}
	f.reconciler.Clock = clocktesting.NewFakeClock(publicationClock)
	f.bindConditionWriter()
	f.writeGangSchedulingCondition(tb)
	f.reportReadyTimeout(tb)
	f.decodePassCopy(tb)
	f.bindConditionWriter()
	return f
}

// bindConditionWriter builds the condition writer over the pass's copy.
func (f *conditionPromotionFixture) bindConditionWriter() {
	f.writeCondition = buildWriteAggregateCondition(f.reconciler.statusWriter(), f.reconciler.liveReader(), f.passCopy)
}

// gangSchedulingAvailableCondition is the condition the gang pass writes on
// every pass of a Component whose gangs the cluster can schedule, or that
// has none.
func gangSchedulingAvailableCondition(generation int64) metav1.Condition {
	return metav1.Condition{
		Type:               string(workloadtypes.ConditionGangSchedulingUnavailable),
		Status:             metav1.ConditionFalse,
		Reason:             string(workloadtypes.ReasonGangSchedulingAvailable),
		Message:            "Gang scheduling is available or not required",
		LastTransitionTime: metav1.NewTime(publicationClock),
		ObservedGeneration: generation,
	}
}

// writeGangSchedulingCondition writes the gang pass's condition through the
// pass's condition writer.
func (f *conditionPromotionFixture) writeGangSchedulingCondition(tb testing.TB) {
	tb.Helper()
	if err := f.writeCondition(context.Background(), gangSchedulingAvailableCondition(f.passCopy.Generation)); err != nil {
		tb.Fatalf("write the gang scheduling condition: %v", err)
	}
}

// reportReadyTimeout writes the readiness deadline condition as the pass
// does, through the reconciler's own report.
func (f *conditionPromotionFixture) reportReadyTimeout(tb testing.TB) {
	tb.Helper()
	input := workloadtypes.ReconcileInput{WriteAggregateCondition: f.writeCondition}
	f.reconciler.reportInstanceReadyTimeout(context.Background(), f.reconciler.Log, f.passCopy, input, conditionPromotionReadyTimeout)
}

// promote runs the current revision's promotion over the pass's pods, as
// the end of the pass does before the status write.
func (f *conditionPromotionFixture) promote(tb testing.TB) {
	tb.Helper()
	if err := promoteCurrentRevisionOverPods(context.Background(), f.reconciler.statusWriter(), f.reconciler.liveReader(), f.passCopy, f.target.Name, query.BucketPodsByInstanceIdx(f.pods)); err != nil {
		tb.Fatalf("promote the current revision: %v", err)
	}
}

// counting runs op and returns the replica's live reads and the writes it
// made.
func (f *conditionPromotionFixture) counting(op func()) (replicaReads, writes int) {
	readsBefore, writesBefore := f.replicaReads.Count(), f.writes.Count()
	op()
	return f.replicaReads.Count() - readsBefore, f.writes.Count() - writesBefore
}

// writesAtRest are the three writes, each named as the golden names it.
func (f *conditionPromotionFixture) writesAtRest(tb testing.TB) map[string]func() {
	return map[string]func(){
		"gang-scheduling-condition": func() { f.writeGangSchedulingCondition(tb) },
		"ready-timeout-condition":   func() { f.reportReadyTimeout(tb) },
		"promotion":                 func() { f.promote(tb) },
	}
}

// conditionPromotionSites is the order the golden's rows and the
// benchmarks take.
var conditionPromotionSites = []string{"gang-scheduling-condition", "ready-timeout-condition", "promotion"}

// BenchmarkConditionWritesAndPromotionAtRest is the cost of each of the
// three writes at the end of one pass over a replica at rest at fleet
// size, with the replica's live reads it makes beside the time.
func BenchmarkConditionWritesAndPromotionAtRest(b *testing.B) {
	for _, shape := range statusPublicationShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newConditionPromotionFixture(b, shape)
			ops := f.writesAtRest(b)
			for _, site := range conditionPromotionSites {
				op := ops[site]
				b.Run(site, func(b *testing.B) {
					b.ReportAllocs()
					start := f.replicaReads.Count()
					b.ResetTimer()
					for b.Loop() {
						op()
					}
					b.StopTimer()
					b.ReportMetric(float64(f.replicaReads.Count()-start)/float64(b.N), "replica-reads/op")
				})
			}
		})
	}
}

// TestConditionWritesAndPromotionAtRestStayWithinBudget holds the three
// writes beside the status write of one pass over a replica at rest, at
// 1,000 and 4,000 single-pod Instances and at 160 gangs of eight, to the
// recorded golden: the replica's live reads each makes exactly, and its
// allocations and bytes within the tolerance. A condition the copy already
// carries as asked, and a current revision the rows and the pods already
// call for, write nothing.
func TestConditionWritesAndPromotionAtRestStayWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "condition_promotion_allocations.json"), *updateConditionPromotionGoldens)
	defer golden.Close()
	for _, shape := range statusPublicationShapes() {
		f := newConditionPromotionFixture(t, shape)
		ops := f.writesAtRest(t)
		for _, site := range conditionPromotionSites {
			op := ops[site]
			name := shape.name + "/" + site
			replicaReads, writes := f.counting(op)
			golden.CheckCount(name+"/replica-live-reads", int64(replicaReads))
			if writes != 0 {
				t.Errorf("%s: wrote %d times; a replica at rest is not written", name, writes)
			}
			golden.Check(name+"/allocations", op)
			golden.CheckBytes(name+"/bytes", op)
		}
		if f.passCopy.Status.CurrentRevision != f.target.Name {
			t.Errorf("%s: the copy names current revision %q after the promotion, want the target %q", shape.name, f.passCopy.Status.CurrentRevision, f.target.Name)
		}
	}
}

// Revision promotion uses the pods supplied to the pass.

// promotionPicture is one end of a pass as the promotion finds it: the
// stored status the pass's copy is decoded from, the Component's pods the
// pass hands the promotion, and what the promotion must leave behind.
type promotionPicture struct {
	name   string
	status func(*v1beta1.InferenceReplicaStatus)
	pods   func(ir *v1beta1.InferenceReplica, pods []*corev1.Pod) []*corev1.Pod
	// writes is how many status writes the promotion makes, current the
	// revision it leaves stored, reopened whether the CurrentRevisionWithdrawn
	// condition stands afterwards: the current revision cleared, the rollout
	// open again.
	writes   int
	current  string
	reopened bool
}

// promotionExtraPod is one more Running pod of the Component under index,
// at ordinal, labelled with revision, with an address of its own.
func promotionExtraPod(ir *v1beta1.InferenceReplica, index, ordinal int32, revision string) *corev1.Pod {
	pod := podForIR(ir, index, string(v1beta1.RunnerNameDefault), ordinal, true, true)
	labelRevision(pod, revision)
	pod.Spec.NodeName = "node-0"
	pod.Status.Phase = corev1.PodRunning
	pod.Status.PodIP = fmt.Sprintf("10.9.%d.%d", index, ordinal)
	return pod
}

// currentCleared is the status after the promotion cleared the current
// revision: no current revision, the update revision still named and the
// CurrentRevisionWithdrawn condition standing, recorded as a pass records it.
func currentCleared(st *v1beta1.InferenceReplicaStatus) {
	st.CurrentRevision = ""
	recordCurrentRevisionWithdrawal(st, "", promotionTarget, publicationClock)
}

// rowFailed puts the row at index in Failed with no attempt open on it: a
// spent attempt, which leaves the Instance's pods to decide its revision.
func rowFailed(index int) func(*v1beta1.InferenceReplicaStatus) {
	return func(st *v1beta1.InferenceReplicaStatus) {
		st.InstanceStatuses[index].Phase = v1beta1.OMENativeInstanceFailed
	}
}

// promotionTarget and promotionOther are the spec target of the pictures
// and the other revision a pod may carry.
const promotionTarget, promotionOther = irstatustest.Revision, irstatustest.OtherRevision

// promotionPictures are the pictures of TestPromotionDecidesTheCurrentRevisionOverThePodsItIsHanded.
func promotionPictures() []promotionPicture {
	same := func(*v1beta1.InferenceReplicaStatus) {}
	asTheyAre := func(_ *v1beta1.InferenceReplica, pods []*corev1.Pod) []*corev1.Pod { return pods }
	podOnOther := func(index int) func(*v1beta1.InferenceReplica, []*corev1.Pod) []*corev1.Pod {
		return func(_ *v1beta1.InferenceReplica, pods []*corev1.Pod) []*corev1.Pod {
			labelRevision(pods[index], promotionOther)
			return pods
		}
	}
	failedThenCleared := func(st *v1beta1.InferenceReplicaStatus) {
		rowFailed(3)(st)
		currentCleared(st)
	}
	return []promotionPicture{
		{"every Instance Ready on the target with every pod labelled with it: nothing is written",
			same, asTheyAre, 0, promotionTarget, false},
		{"a pod labelled with another revision under a Ready Instance changes nothing: complete rows decide alone",
			same, podOnOther(2), 0, promotionTarget, false},
		{"an Instance under repair whose live pod carries another revision clears the current revision",
			rowRepairing(3), podOnOther(3), 1, "", true},
		{"an Instance under repair whose live pod carries the target keeps the current revision",
			rowRepairing(3), asTheyAre, 0, promotionTarget, false},
		{"a pod of another revision that has finished decides nothing",
			rowRepairing(3),
			func(_ *v1beta1.InferenceReplica, pods []*corev1.Pod) []*corev1.Pod {
				labelRevision(pods[3], promotionOther)
				pods[3].Status.Phase = corev1.PodSucceeded
				return pods
			}, 0, promotionTarget, false},
		{"a pod without a revision label leaves the row's recorded revision to decide",
			rowRepairing(3),
			func(_ *v1beta1.InferenceReplica, pods []*corev1.Pod) []*corev1.Pod {
				delete(pods[3].Labels, query.LabelRevisionHash)
				return pods
			}, 0, promotionTarget, false},
		{"one pod of an Instance on another revision is enough: the first of two",
			rowRepairing(3),
			func(ir *v1beta1.InferenceReplica, pods []*corev1.Pod) []*corev1.Pod {
				labelRevision(pods[3], promotionOther)
				return append(pods, promotionExtraPod(ir, 3, 1, promotionTarget))
			}, 1, "", true},
		{"one pod of an Instance on another revision is enough: the second of two",
			rowRepairing(3),
			func(ir *v1beta1.InferenceReplica, pods []*corev1.Pod) []*corev1.Pod {
				return append(pods, promotionExtraPod(ir, 3, 1, promotionOther))
			}, 1, "", true},
		{"a live pod of another revision under an index with no row clears the current revision",
			rowRepairing(3),
			func(ir *v1beta1.InferenceReplica, pods []*corev1.Pod) []*corev1.Pod {
				return append(pods, promotionExtraPod(ir, 9, 0, promotionOther))
			}, 1, "", true},
		{"a cleared current revision comes back once every Instance is Ready on it, whatever its pods carry",
			currentCleared, podOnOther(2), 1, promotionTarget, false},
		{"the restore waits while a Failed Instance's live pod still carries another revision",
			failedThenCleared, podOnOther(3), 0, "", true},
		{"the restore lands once that Instance's pod carries the cleared revision",
			failedThenCleared, asTheyAre, 1, promotionTarget, false},
	}
}

// checkPromotionPicture stores the picture's replica and builds its pods,
// runs the pass's promotion over the pods bucketed by Instance and holds
// what it leaves behind: the write count, the stored revision pair, the
// CurrentRevisionWithdrawn condition and the mirror onto the pass's copy.
func checkPromotionPicture(t *testing.T, pic promotionPicture) {
	t.Helper()
	shape := publicationShape{name: "readySince/8", instances: 8}
	ir := publicationReplica(shape)
	pic.status(&ir.Status)
	pods := pic.pods(ir, publicationPods(ir, shape.instances))
	f := buildPublicationFixture(t, pic.name, ir, pods)
	before := f.writes.Count()
	ended, _, err := f.pass.promoteCurrentRevision(context.Background(), nil, query.BucketPodsByInstanceIdx(pods))
	if ended || err != nil {
		t.Fatalf("promoteCurrentRevision: ended=%t err=%v", ended, err)
	}
	if writes := f.writes.Count() - before; writes != pic.writes {
		t.Errorf("the promotion wrote %d times, want %d", writes, pic.writes)
	}
	stored := f.storedStatus(t)
	if stored.CurrentRevision != pic.current || stored.UpdateRevision != promotionTarget {
		t.Errorf("stored revision pair current=%q update=%q, want current=%q update=%q", stored.CurrentRevision, stored.UpdateRevision, pic.current, promotionTarget)
	}
	if reopened := apimeta.IsStatusConditionTrue(stored.Conditions, InferenceReplicaConditionCurrentRevisionWithdrawn); reopened != pic.reopened {
		t.Errorf("the CurrentRevisionWithdrawn condition stands: %t, want %t", reopened, pic.reopened)
	}
	if f.pass.ir.Status.CurrentRevision != pic.current {
		t.Errorf("the pass's copy names current=%q after the promotion, want %q: a committed write is mirrored onto the copy", f.pass.ir.Status.CurrentRevision, pic.current)
	}
}

// TestPromotionDecidesTheCurrentRevisionOverThePodsItIsHanded holds what the
// end of a pass writes as the current revision, from the rows and the pods
// the pass hands it. Eight single-pod Instances, the stored current and
// update revision both the spec target. Rows that read complete decide on
// their own: every Instance Ready on the target promotes or keeps the
// target whatever label a pod carries. Where the rows do not decide, the
// pods do: a live pod carrying another revision under an Instance whose
// repair is in flight, or under an index with no row, clears the current
// revision; a finished pod and a pod without a revision label decide
// nothing; one pod of an Instance on another revision is enough; a
// cleared current revision waits for a Failed Instance's pod to carry it
// again and comes back once it does.
func TestPromotionDecidesTheCurrentRevisionOverThePodsItIsHanded(t *testing.T) {
	for _, pic := range promotionPictures() {
		t.Run(pic.name, func(t *testing.T) { checkPromotionPicture(t, pic) })
	}
}

// A settled status can be published from the replica already read by the pass.

var updateCopyPathGoldens = flag.Bool("update-copy-path", false, "re-record testdata/copy_path_allocations.json from this run")

// copyPathFixture is the status write's decision on the pass's copy: the
// resting replica's copy and the publication the write builds over its
// pods.
type copyPathFixture struct {
	*statusPublicationFixture
	publication statusPublication
}

// newCopyPathFixture builds the resting replica the status write is
// measured over and the publication input of one write.
func newCopyPathFixture(tb testing.TB, shape statusPublicationShape) copyPathFixture {
	tb.Helper()
	f := newStatusPublicationFixture(tb, shape)
	return copyPathFixture{statusPublicationFixture: f, publication: f.publicationInput(tb)}
}

// decide is the copy-path decision of one status write over the fixture's
// copy; at rest it settles, so the copy is left at rest for the next call.
func (f copyPathFixture) decide(tb testing.TB) bool {
	tb.Helper()
	_, settled, err := f.reconciler.publicationSettledOnCopy(f.passCopy, f.publication)
	if err != nil {
		tb.Fatalf("publicationSettledOnCopy: %v", err)
	}
	return settled
}

// BenchmarkPublicationCopyPathAtRest is the cost of the status write's
// decision on the pass's copy over a replica at rest, per shape.
func BenchmarkPublicationCopyPathAtRest(b *testing.B) {
	for _, shape := range heldDeadlineShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newCopyPathFixture(b, shape)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				f.decide(b)
			}
		})
	}
}

// TestPublicationCopyPathAtRestStaysWithinBudget holds the allocations and
// the bytes of the status write's decision on the pass's copy over a
// replica at rest, at 1,000 and 4,000 single-pod Instances and at 160 and
// 500 gangs of eight and 1,725 gangs of two, to the recorded golden. The
// decision settles at every shape: the replica is at rest, so the copy
// already carries the status the write would publish, and the live object
// is neither read nor written.
func TestPublicationCopyPathAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "copy_path_allocations.json"), *updateCopyPathGoldens)
	defer golden.Close()
	for _, shape := range heldDeadlineShapes() {
		f := newCopyPathFixture(t, shape)
		readsBefore, writesBefore := f.replicaReads.Count(), f.writes.Count()
		if !f.decide(t) {
			t.Errorf("%s: the decision on the copy did not settle; the replica is at rest", shape.name)
		}
		if reads := f.replicaReads.Count() - readsBefore; reads != 0 {
			t.Errorf("%s: the decision on the copy read the replica live %d times", shape.name, reads)
		}
		if writes := f.writes.Count() - writesBefore; writes != 0 {
			t.Errorf("%s: the decision on the copy wrote %d times", shape.name, writes)
		}
		golden.Check(shape.name+"/allocations", func() { f.decide(t) })
		golden.CheckBytes(shape.name+"/bytes", func() { f.decide(t) })
	}
}

// publishedOnACopy is the status a full publication writes over a deep copy
// of the replica, with the pod-derived fields cleared as the store holds
// them: what the live path would write.
func (f copyPathFixture) publishedOnACopy(tb testing.TB) *v1beta1.InferenceReplicaStatus {
	tb.Helper()
	full := f.passCopy.DeepCopy()
	if _, _, err := f.reconciler.publish(full, f.publication); err != nil {
		tb.Fatalf("publish: %v", err)
	}
	irstatus.ClearPodDerivedObservations(full.Status.InstanceStatuses)
	return &full.Status
}

// A replica at rest settles on the copy, and the copy then carries what a
// full publication would write: the same rows, counters, revision pair,
// conditions and hold, with the publication's pod counters mirrored onto
// the rows for the rest of the pass.
func TestPublicationSettledOnCopy_ARestingReplicaSettlesAndMirrorsThePublication(t *testing.T) {
	f := newCopyPathFixture(t, probeShape)
	want := f.publishedOnACopy(t)
	if !f.decide(t) {
		t.Fatalf("the decision on the copy did not settle; the replica is at rest")
	}
	for _, row := range f.passCopy.Status.InstanceStatuses {
		if row.ReadyPodCount != 1 || row.ServingPodCount != 1 || len(row.NodesOccupied) != 1 {
			t.Errorf("Instance %d on the copy: readyPods=%d servingPods=%d nodes=%v; the publication's pod counters are mirrored onto the copy", row.Index, row.ReadyPodCount, row.ServingPodCount, row.NodesOccupied)
		}
	}
	got := f.passCopy.Status.DeepCopy()
	irstatus.ClearPodDerivedObservations(got.InstanceStatuses)
	if !publishedStatusEqual(got, want) {
		t.Errorf("the settled copy differs from a full publication:\n got %+v\nwant %+v", got, want)
	}
}

// A row the publication would change calls for the live object: a pod out
// of serving, which the publication reads as a Restarting row, and each
// field the write sets on a row, moved on the copy alone, leave the
// decision unsettled and the copy as it was. A pod-derived field is the
// pass's view of its pods, never stored: it is cleared before the compare
// and decides nothing.
func TestPublicationSettledOnCopy_AChangedRowFieldCallsForTheLiveObject(t *testing.T) {
	row := func(f copyPathFixture) *v1beta1.OMENativeInstanceStatus {
		return &f.passCopy.Status.InstanceStatuses[2]
	}
	for _, tc := range []struct {
		name    string
		change  func(copyPathFixture)
		settles bool
	}{
		{name: "phase, a pod out of serving", change: func(f copyPathFixture) { setServing(f.pods[2], false) }},
		{name: "pod count", change: func(f copyPathFixture) { row(f).PodCount = 2 }},
		{name: "serving pods", change: func(f copyPathFixture) { row(f).ServingPodCount = 0 }},
		{name: "available pods", change: func(f copyPathFixture) { row(f).AvailablePodCount = 0 }},
		{name: "admitted", change: func(f copyPathFixture) { row(f).Admitted = false }},
		{name: "ready pods, cleared before the compare", change: func(f copyPathFixture) { row(f).ReadyPodCount = 1 }, settles: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCopyPathFixture(t, probeShape)
			tc.change(f)
			before := f.passCopy.Status.DeepCopy()
			irstatus.ClearPodDerivedObservations(before.InstanceStatuses)
			settled := f.decide(t)
			if settled != tc.settles {
				t.Fatalf("settled = %v, want %v", settled, tc.settles)
			}
			if tc.settles {
				return
			}
			if !publishedStatusEqual(&f.passCopy.Status, before) {
				t.Errorf("the copy changed although the decision left it to the live object:\n got %+v\nwant %+v", f.passCopy.Status, *before)
			}
		})
	}
}

// A field beside the rows the publication would change calls for the live
// object as well, and the copy keeps what it had: a counter, the revision
// pair and a condition.
func TestPublicationSettledOnCopy_AChangedFieldBesideTheRowsCallsForTheLiveObject(t *testing.T) {
	for name, change := range map[string]func(*v1beta1.InferenceReplicaStatus){
		"a counter":           func(s *v1beta1.InferenceReplicaStatus) { s.ReadyReplicas = 0 },
		"the update revision": func(s *v1beta1.InferenceReplicaStatus) { s.UpdateRevision = "another-revision" },
		"a condition": func(s *v1beta1.InferenceReplicaStatus) {
			for i := range s.Conditions {
				if s.Conditions[i].Type == InferenceReplicaConditionReady {
					s.Conditions[i].Status = metav1.ConditionFalse
					s.Conditions[i].Reason = "Probe"
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newCopyPathFixture(t, probeShape)
			change(&f.passCopy.Status)
			before := f.passCopy.Status.DeepCopy()
			irstatus.ClearPodDerivedObservations(before.InstanceStatuses)
			if f.decide(t) {
				t.Errorf("the decision settled although the publication changes %s", name)
			}
			if !publishedStatusEqual(&f.passCopy.Status, before) {
				t.Errorf("the copy changed although the decision left it to the live object:\n got %+v\nwant %+v", f.passCopy.Status, *before)
			}
		})
	}
}

// A replica with no revision target recomputes its conditions on the copy
// of the copy alone: a condition the publication would change calls for
// the live object and the copy keeps what it had. With a target, the
// rewrite of the current-revision condition copies the conditions on the
// way; without one, only the trial's own copy keeps the write off the copy.
func TestPublicationSettledOnCopy_AConditionChangeWithNoTargetLeavesTheCopyAsItWas(t *testing.T) {
	f := newCopyPathFixture(t, probeShape)
	f.publication.target = nil
	for i := range f.passCopy.Status.Conditions {
		if f.passCopy.Status.Conditions[i].Type == InferenceReplicaConditionReady {
			f.passCopy.Status.Conditions[i].Status = metav1.ConditionFalse
			f.passCopy.Status.Conditions[i].Reason = "Probe"
		}
	}
	before := f.passCopy.Status.DeepCopy()
	irstatus.ClearPodDerivedObservations(before.InstanceStatuses)
	if f.decide(t) {
		t.Errorf("the decision settled although the publication changes the Ready condition")
	}
	if !publishedStatusEqual(&f.passCopy.Status, before) {
		t.Errorf("the copy changed although the decision left it to the live object:\n got %+v\nwant %+v", f.passCopy.Status.Conditions, before.Conditions)
	}
}

// Settled rows agree with the status a write would publish.

// writePublicationOverACopy is the status write's row write as a reading
// of every row: each row's publication entry written onto a deep copy of
// the row, the pod-derived fields among them, and the three pod-derived
// fields cleared as the store never holds them. The copy is what the write
// would store; compared with the row it came from, it says whether the row
// moves.
func writePublicationOverACopy(rows []v1beta1.OMENativeInstanceStatus, publication []workloadtypes.InstanceStatus) []v1beta1.OMENativeInstanceStatus {
	copied := make([]v1beta1.OMENativeInstanceStatus, len(rows))
	for i := range rows {
		copied[i] = *rows[i].DeepCopy()
		row := &copied[i]
		row.Phase = v1beta1convert.InstancePhaseFromWorkload(publication[i].Phase)
		row.PodCount = publication[i].PodCount
		row.ReadyPodCount = publication[i].ReadyPodCount
		row.ServingPodCount = publication[i].ServingPodCount
		row.AvailablePodCount = publication[i].AvailablePodCount
		row.ScheduledPodCount = publication[i].ScheduledPodCount
		row.Admitted = publication[i].Admitted
		row.NodesOccupied = publication[i].NodesOccupied
	}
	irstatus.ClearPodDerivedObservations(copied)
	return copied
}

// randomPublishedRows draws up to six rows with every field random, each
// with a publication entry: half the entries carry the row's five published
// values, so the settled answer is reached as often as the unsettled one;
// the three pod-derived fields are cleared on most rows and set on some,
// and the entries carry pod-derived values of their own.
func randomPublishedRows(r *rand.Rand, now time.Time) ([]v1beta1.OMENativeInstanceStatus, []workloadtypes.InstanceStatus) {
	phases := []v1beta1.OMENativeInstancePhase{"", v1beta1.OMENativeInstancePending, v1beta1.OMENativeInstanceCreating,
		v1beta1.OMENativeInstanceReady, v1beta1.OMENativeInstanceUpdating, v1beta1.OMENativeInstanceRestarting,
		v1beta1.OMENativeInstanceMigrating, v1beta1.OMENativeInstanceFailed, v1beta1.OMENativeInstanceDeleting}
	enginePhases := []workloadtypes.InstancePhase{workloadtypes.InstancePhaseEmpty, workloadtypes.InstancePhasePending,
		workloadtypes.InstancePhaseCreating, workloadtypes.InstancePhaseReady, workloadtypes.InstancePhaseUpdating,
		workloadtypes.InstancePhaseRestarting, workloadtypes.InstancePhaseMigrating, workloadtypes.InstancePhaseFailed,
		workloadtypes.InstancePhaseDeleting}
	revisions := []string{"", "rev-a", "rev-b"}
	nodes := func() []string { return [][]string{nil, {}, {"node-1"}}[r.IntN(3)] }
	at := metav1.NewTime(now)
	count := r.IntN(7)
	rows := make([]v1beta1.OMENativeInstanceStatus, count)
	publication := make([]workloadtypes.InstanceStatus, count)
	for i := range rows {
		row := v1beta1.OMENativeInstanceStatus{
			Index: int32(i), Incarnation: int64(r.IntN(3)), Phase: phases[r.IntN(len(phases))],
			RunningRevision: revisions[r.IntN(3)], TargetRevision: revisions[r.IntN(3)],
			PodCount: int32(r.IntN(4)), ServingPodCount: int32(r.IntN(4)), AvailablePodCount: int32(r.IntN(4)),
			Admitted: r.IntN(2) == 0, ActiveOrdinal: int32(r.IntN(2)),
		}
		if r.IntN(5) == 0 {
			row.ReadyPodCount, row.ScheduledPodCount, row.NodesOccupied = int32(r.IntN(3)), int32(r.IntN(3)), nodes()
		}
		if r.IntN(2) == 0 {
			row.ReadySince = &at
		}
		if r.IntN(3) == 0 {
			row.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: "Surge", StartedAt: at}
		}
		if r.IntN(4) == 0 {
			row.LastFailure = &v1beta1.InstanceTermination{Reason: "OOMKilled", Time: at}
		}
		if r.IntN(3) == 0 {
			row.Conditions = []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, LastTransitionTime: at}}
		}
		if r.IntN(3) == 0 {
			row.Announced = []string{"engine-0"}
		}
		rows[i] = row
		entry := workloadtypes.InstanceStatus{
			Index: row.Index, Phase: enginePhases[r.IntN(len(enginePhases))],
			PodCount: int32(r.IntN(4)), ServingPodCount: int32(r.IntN(4)), AvailablePodCount: int32(r.IntN(4)),
			ReadyPodCount: int32(r.IntN(3)), ScheduledPodCount: int32(r.IntN(3)), Admitted: r.IntN(2) == 0, NodesOccupied: nodes(),
		}
		if r.IntN(2) == 0 {
			entry.Phase = v1beta1convert.InstancePhaseToWorkload(row.Phase)
			entry.PodCount, entry.ServingPodCount, entry.AvailablePodCount, entry.Admitted = row.PodCount, row.ServingPodCount, row.AvailablePodCount, row.Admitted
		}
		publication[i] = entry
	}
	return rows, publication
}

// The in-place reading of the rows agrees with the write over a copy of
// every row: over generated rows and publications, publishedRowsSettled
// answers what comparing each row with its publication written onto a
// deep copy answers, under the compare the status write uses. The cases
// reach rows that settle, rows that move in a published field, and rows
// that move only because a pod-derived field is set on the copy's side.
func TestPublishedRowsSettled_AgreesWithTheWriteOverACopyOfEveryRow(t *testing.T) {
	const cases = 300000
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	r := rand.New(rand.NewPCG(22, 18))
	reached := map[string]int{}
	for n := 0; n < cases; n++ {
		rows, publication := randomPublishedRows(r, now)
		written := writePublicationOverACopy(rows, publication)
		want := instanceStatusesEqual(rows, written)
		got := publishedRowsSettled(rows, publication)
		if got != want {
			t.Fatalf("case %d: publishedRowsSettled() = %v, the write over a copy says %v\nrows %+v\npublication %+v", n, got, want, rows, publication)
		}
		switch {
		case want:
			reached["settled"]++
		case publishedFieldsMatch(rows, publication):
			reached["moved by a pod-derived field alone"]++
		default:
			reached["moved in a published field"]++
		}
		if len(rows) == 0 {
			reached["no rows"]++
		}
	}
	for _, outcome := range []string{"settled", "moved in a published field", "moved by a pod-derived field alone", "no rows"} {
		if reached[outcome] == 0 {
			t.Errorf("no generated case reached %q; the generator is too narrow", outcome)
		}
	}
	t.Logf("%d cases: %v", cases, reached)
}

// publishedFieldsMatch reports whether every row carries its entry's five
// published values, whatever its pod-derived fields hold.
func publishedFieldsMatch(rows []v1beta1.OMENativeInstanceStatus, publication []workloadtypes.InstanceStatus) bool {
	for i := range rows {
		row, published := &rows[i], &publication[i]
		if row.Phase != v1beta1convert.InstancePhaseFromWorkload(published.Phase) || row.PodCount != published.PodCount ||
			row.ServingPodCount != published.ServingPodCount || row.AvailablePodCount != published.AvailablePodCount || row.Admitted != published.Admitted {
			return false
		}
	}
	return true
}

// The row write and the in-place reading agree on the same rows after the
// write: once a publication is written over rows, the rows are settled
// against it, and a second write changes nothing.
func TestPublishRows_LeavesTheRowsSettledAgainstThePublication(t *testing.T) {
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	r := rand.New(rand.NewPCG(22, 19))
	for n := 0; n < 20000; n++ {
		rows, publication := randomPublishedRows(r, now)
		publishRows(rows, publication)
		if !publishedRowsSettled(rows, publication) {
			t.Fatalf("case %d: rows just written are not settled against their publication\nrows %+v\npublication %+v", n, rows, publication)
		}
		again := writePublicationOverACopy(rows, publication)
		if !instanceStatusesEqual(rows, again) {
			t.Fatalf("case %d: a second write changes the rows: %s", n, fmt.Sprintf("%+v vs %+v", rows, again))
		}
	}
}

// Instance counters and node lists match their source rows.

// mirrorRow is one stored row of a picture: an admitted row on a revision of
// its own, so the fields the mirror leaves alone are visible, with its five
// pod counters counting up from base and the node list it carries.
func mirrorRow(index int32, phase v1beta1.OMENativeInstancePhase, base int32, nodes ...string) v1beta1.OMENativeInstanceStatus {
	return v1beta1.OMENativeInstanceStatus{
		Index: index, Incarnation: 2, Phase: phase, RunningRevision: fmt.Sprintf("rev-%d", index), Admitted: true,
		PodCount: base, ReadyPodCount: base + 1, ServingPodCount: base + 2, ScheduledPodCount: base + 3, AvailablePodCount: base + 4,
		NodesOccupied: nodes,
	}
}

// mirrorEntry is one publication entry of a picture, its five pod counters
// counting up from base.
func mirrorEntry(index int32, phase workloadtypes.InstancePhase, base int32, nodes []string) workloadtypes.InstanceStatus {
	return workloadtypes.InstanceStatus{
		Index: index, Phase: phase,
		PodCount: base, ReadyPodCount: base + 1, ServingPodCount: base + 2, ScheduledPodCount: base + 3, AvailablePodCount: base + 4,
		NodesOccupied: nodes,
	}
}

// mirrorPicture is one picture of the mirror: the rows the pass's copy
// holds, the publication the status write computed, and the rows after the
// mirror.
type mirrorPicture struct {
	name        string
	rows        []v1beta1.OMENativeInstanceStatus
	publication []workloadtypes.InstanceStatus
	want        []v1beta1.OMENativeInstanceStatus
}

func mirrorPictures() []mirrorPicture {
	ready, restarting := v1beta1.OMENativeInstanceReady, v1beta1.OMENativeInstanceRestarting
	wReady, wRestarting, wPending := workloadtypes.InstancePhaseReady, workloadtypes.InstancePhaseRestarting, workloadtypes.InstancePhasePending
	return []mirrorPicture{
		{
			name: "a publication built from the rows lists the same Instances in the same order; each row takes the entry at its position",
			rows: []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 10), mirrorRow(1, ready, 20), mirrorRow(2, ready, 30)},
			publication: []workloadtypes.InstanceStatus{
				mirrorEntry(0, wReady, 1, []string{"node-a"}), mirrorEntry(1, wRestarting, 2, []string{"node-b", "node-c"}), mirrorEntry(2, wPending, 3, nil)},
			want: []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 1, "node-a"), mirrorRow(1, restarting, 2, "node-b", "node-c"), mirrorRow(2, v1beta1.OMENativeInstancePending, 3)},
		},
		{
			name:        "a row the publication leaves out keeps its phase, counters and nodes",
			rows:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 10, "old"), mirrorRow(1, ready, 20, "old"), mirrorRow(2, ready, 30, "old")},
			publication: []workloadtypes.InstanceStatus{mirrorEntry(0, wReady, 1, []string{"node-a"}), mirrorEntry(2, wReady, 3, []string{"node-c"})},
			want:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 1, "node-a"), mirrorRow(1, ready, 20, "old"), mirrorRow(2, ready, 3, "node-c")},
		},
		{
			name:        "an entry of an Instance with no row is ignored",
			rows:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 10), mirrorRow(1, ready, 20)},
			publication: []workloadtypes.InstanceStatus{mirrorEntry(0, wReady, 1, nil), mirrorEntry(1, wReady, 2, nil), mirrorEntry(7, wReady, 3, []string{"node-x"})},
			want:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 1), mirrorRow(1, ready, 2)},
		},
		{
			name:        "rows in another order than an ascending publication each take the entry of their own Instance",
			rows:        []v1beta1.OMENativeInstanceStatus{mirrorRow(2, ready, 30), mirrorRow(0, ready, 10), mirrorRow(1, ready, 20)},
			publication: []workloadtypes.InstanceStatus{mirrorEntry(0, wReady, 1, []string{"node-a"}), mirrorEntry(1, wReady, 2, []string{"node-b"}), mirrorEntry(2, wReady, 3, []string{"node-c"})},
			want:        []v1beta1.OMENativeInstanceStatus{mirrorRow(2, ready, 3, "node-c"), mirrorRow(0, ready, 1, "node-a"), mirrorRow(1, ready, 2, "node-b")},
		},
		{
			name:        "a publication out of index order is read by Instance",
			rows:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 10), mirrorRow(1, ready, 20), mirrorRow(2, ready, 30)},
			publication: []workloadtypes.InstanceStatus{mirrorEntry(2, wReady, 3, []string{"node-c"}), mirrorEntry(0, wReady, 1, []string{"node-a"}), mirrorEntry(1, wReady, 2, nil)},
			want:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 1, "node-a"), mirrorRow(1, ready, 2), mirrorRow(2, ready, 3, "node-c")},
		},
		{
			name:        "the last entry of a repeated Instance wins",
			rows:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 10), mirrorRow(1, ready, 20)},
			publication: []workloadtypes.InstanceStatus{mirrorEntry(0, wReady, 1, nil), mirrorEntry(1, wReady, 2, []string{"first"}), mirrorEntry(1, wRestarting, 5, []string{"last"})},
			want:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 1), mirrorRow(1, restarting, 5, "last")},
		},
		{
			name:        "a repeated Instance among rows aligned with repeated entries: every row of it takes the last entry",
			rows:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 10), mirrorRow(1, ready, 20), mirrorRow(1, ready, 30)},
			publication: []workloadtypes.InstanceStatus{mirrorEntry(0, wReady, 1, nil), mirrorEntry(1, wReady, 2, []string{"first"}), mirrorEntry(1, wPending, 5, []string{"last"})},
			want:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 1), mirrorRow(1, v1beta1.OMENativeInstancePending, 5, "last"), mirrorRow(1, v1beta1.OMENativeInstancePending, 5, "last")},
		},
		{
			name:        "an entry with no node list clears the row's, an empty list too",
			rows:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 10, "old-a"), mirrorRow(1, ready, 20, "old-b")},
			publication: []workloadtypes.InstanceStatus{mirrorEntry(0, wReady, 1, nil), mirrorEntry(1, wReady, 2, []string{})},
			want:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 1), mirrorRow(1, ready, 2)},
		},
		{
			name:        "an empty publication mirrors nothing",
			rows:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 10, "old")},
			publication: nil,
			want:        []v1beta1.OMENativeInstanceStatus{mirrorRow(0, ready, 10, "old")},
		},
	}
}

// Each picture of the mirror reads as spelled: a row takes the phase and the
// five pod counters of its Instance's entry, the last one when the Instance
// repeats, and the entry's node list as a list of its own; a row with no
// entry keeps what it had, and nothing else on a row moves.
func TestMirrorInstanceCounters_OnEveryPicture(t *testing.T) {
	for _, picture := range mirrorPictures() {
		t.Run(picture.name, func(t *testing.T) {
			status := &v1beta1.InferenceReplicaStatus{InstanceStatuses: slices.Clone(picture.rows)}
			mirrorInstanceCounters(status, picture.publication)
			if !reflect.DeepEqual(status.InstanceStatuses, picture.want) {
				t.Errorf("rows after the mirror:\n got %+v\nwant %+v", status.InstanceStatuses, picture.want)
			}
		})
	}
}

// A row's node list is the row's own: neither the publication's list nor a
// neighbour row's. Writing through the publication after the mirror and
// growing one row's list leave every other list as it was.
func TestMirrorInstanceCounters_MirroredNodeListsAreTheRowsOwn(t *testing.T) {
	status := &v1beta1.InferenceReplicaStatus{InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
		mirrorRow(0, v1beta1.OMENativeInstanceReady, 10), mirrorRow(1, v1beta1.OMENativeInstanceReady, 20), mirrorRow(2, v1beta1.OMENativeInstanceReady, 30)}}
	publication := []workloadtypes.InstanceStatus{
		mirrorEntry(0, workloadtypes.InstancePhaseReady, 1, []string{"node-a"}),
		mirrorEntry(1, workloadtypes.InstancePhaseReady, 2, []string{"node-b", "node-c"}),
		mirrorEntry(2, workloadtypes.InstancePhaseReady, 3, []string{"node-d"}),
	}
	mirrorInstanceCounters(status, publication)
	rows := status.InstanceStatuses
	for i := range publication {
		if &rows[i].NodesOccupied[0] == &publication[i].NodesOccupied[0] {
			t.Errorf("Instance %d: the row's node list is the publication's list", i)
		}
		publication[i].NodesOccupied[0] = "changed"
	}
	rows[0].NodesOccupied = append(rows[0].NodesOccupied, "grown")
	rows[1].NodesOccupied = append(rows[1].NodesOccupied, "grown")
	want := [][]string{{"node-a", "grown"}, {"node-b", "node-c", "grown"}, {"node-d"}}
	for i := range rows {
		if !slices.Equal(rows[i].NodesOccupied, want[i]) {
			t.Errorf("Instance %d: nodes = %v, want %v", i, rows[i].NodesOccupied, want[i])
		}
	}
}

// A nil status mirrors nothing and does not fail.
func TestMirrorInstanceCounters_NoStatusMirrorsNothing(t *testing.T) {
	mirrorInstanceCounters(nil, []workloadtypes.InstanceStatus{mirrorEntry(0, workloadtypes.InstancePhaseReady, 1, []string{"node-a"})})
}

// lastEntryOf is the entry of an Instance in a publication, the last one
// when the Instance repeats.
func lastEntryOf(publication []workloadtypes.InstanceStatus, index int32) (workloadtypes.InstanceStatus, bool) {
	for i := len(publication) - 1; i >= 0; i-- {
		if publication[i].Index == index {
			return publication[i], true
		}
	}
	return workloadtypes.InstanceStatus{}, false
}

// mirroredRow is a row after the mirror, spelled field by field: the
// entry's phase and five pod counters, and a copy of its node list, none
// when it has none.
func mirroredRow(row v1beta1.OMENativeInstanceStatus, entry workloadtypes.InstanceStatus) v1beta1.OMENativeInstanceStatus {
	row.Phase = v1beta1convert.InstancePhaseFromWorkload(entry.Phase)
	row.PodCount, row.ReadyPodCount, row.ServingPodCount = entry.PodCount, entry.ReadyPodCount, entry.ServingPodCount
	row.ScheduledPodCount, row.AvailablePodCount = entry.ScheduledPodCount, entry.AvailablePodCount
	row.NodesOccupied = nil
	if len(entry.NodesOccupied) > 0 {
		row.NodesOccupied = slices.Clone(entry.NodesOccupied)
	}
	return row
}

// mirrorDraw is one random picture of the mirror: rows in ascending,
// shuffled or repeating index order, and a publication built from them with
// entries dropped, added, repeated or shuffled.
type mirrorDraw struct {
	rows        []v1beta1.OMENativeInstanceStatus
	publication []workloadtypes.InstanceStatus
}

func drawMirrorPicture(r *rand.Rand) mirrorDraw {
	phases := []workloadtypes.InstancePhase{workloadtypes.InstancePhasePending, workloadtypes.InstancePhaseReady,
		workloadtypes.InstancePhaseRestarting, workloadtypes.InstancePhaseUpdating, workloadtypes.InstancePhaseDeleting, workloadtypes.InstancePhaseFailed}
	nodes := func() []string {
		switch r.IntN(10) {
		case 0, 1, 2:
			return nil
		case 3:
			return []string{}
		}
		out := make([]string, 1+r.IntN(3))
		for i := range out {
			out[i] = fmt.Sprintf("node-%d", r.IntN(6))
		}
		return out
	}
	indexes := r.Perm(16)[:r.IntN(13)]
	switch r.IntN(4) {
	case 0, 1:
		slices.Sort(indexes)
	case 2:
		if len(indexes) > 1 {
			indexes = append(indexes, indexes[r.IntN(len(indexes))])
		}
	}
	var draw mirrorDraw
	for _, index := range indexes {
		draw.rows = append(draw.rows, mirrorRow(int32(index), v1beta1.OMENativeInstancePhase(v1beta1convert.InstancePhaseFromWorkload(phases[r.IntN(len(phases))])), int32(r.IntN(9)), nodes()...))
		draw.publication = append(draw.publication, mirrorEntry(int32(index), phases[r.IntN(len(phases))], int32(r.IntN(9)), nodes()))
	}
	switch r.IntN(5) {
	case 0:
		draw.publication = slices.DeleteFunc(draw.publication, func(workloadtypes.InstanceStatus) bool { return r.IntN(3) == 0 })
	case 1:
		draw.publication = append(draw.publication, mirrorEntry(int32(16+r.IntN(4)), phases[r.IntN(len(phases))], int32(r.IntN(9)), nodes()))
	case 2:
		if len(draw.publication) > 0 {
			draw.publication = append(draw.publication, mirrorEntry(draw.publication[r.IntN(len(draw.publication))].Index, phases[r.IntN(len(phases))], int32(r.IntN(9)), nodes()))
		}
	case 3:
		r.Shuffle(len(draw.publication), func(i, j int) { draw.publication[i], draw.publication[j] = draw.publication[j], draw.publication[i] })
	}
	return draw
}

// Over random pictures the mirror agrees, row by row, with the mirror
// spelled field by field through the last entry of each Instance, and keeps
// agreeing after the publication's node lists are written through.
func TestMirrorInstanceCounters_AgreesWithTheSpelledMirrorOnRandomPictures(t *testing.T) {
	r := rand.New(rand.NewPCG(33, 1108))
	for draw := 0; draw < 20000; draw++ {
		picture := drawMirrorPicture(r)
		want := slices.Clone(picture.rows)
		for i := range want {
			if entry, found := lastEntryOf(picture.publication, want[i].Index); found {
				want[i] = mirroredRow(want[i], entry)
			}
		}
		status := &v1beta1.InferenceReplicaStatus{InstanceStatuses: slices.Clone(picture.rows)}
		mirrorInstanceCounters(status, picture.publication)
		if !reflect.DeepEqual(status.InstanceStatuses, want) {
			t.Fatalf("draw %d: rows after the mirror:\n got %+v\nwant %+v\npublication %+v", draw, status.InstanceStatuses, want, picture.publication)
		}
		for i := range picture.publication {
			for j := range picture.publication[i].NodesOccupied {
				picture.publication[i].NodesOccupied[j] = "written-through"
			}
		}
		if !reflect.DeepEqual(status.InstanceStatuses, want) {
			t.Fatalf("draw %d: a row's node list changed when the publication's was written through:\n got %+v\nwant %+v", draw, status.InstanceStatuses, want)
		}
	}
}

// Copying counters for a settled replica stays within the measured limits.

var updateCounterMirrorGoldens = flag.Bool("update-counter-mirror", false, "re-record testdata/counter_mirror_allocations.json from this run")

// counterMirrorFixture is the mirror's input at the end of one status write
// over a replica at rest: the pass's copy of the replica and the publication
// the write computed over its pods.
type counterMirrorFixture struct {
	passCopy    *v1beta1.InferenceReplica
	publication []workloadtypes.InstanceStatus
}

// newCounterMirrorFixture builds the resting replica the status write is
// measured over and computes the publication of one write over it.
func newCounterMirrorFixture(tb testing.TB, shape statusPublicationShape) counterMirrorFixture {
	tb.Helper()
	f := newCopyPathFixture(tb, shape)
	publication, _, err := f.reconciler.computePublication(f.passCopy, f.publication)
	if err != nil {
		tb.Fatalf("computePublication: %v", err)
	}
	return counterMirrorFixture{passCopy: f.passCopy, publication: publication}
}

// run is the mirror of one status write over the fixture: the publication's
// phase and pod counters onto the rows of the pass's copy.
func (f counterMirrorFixture) run() {
	mirrorInstanceCounters(&f.passCopy.Status, f.publication)
}

// BenchmarkCounterMirrorAtRest is the cost of mirroring the publication's
// counters onto the pass's copy over a replica at rest, per shape.
func BenchmarkCounterMirrorAtRest(b *testing.B) {
	for _, shape := range heldDeadlineShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newCounterMirrorFixture(b, shape)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				f.run()
			}
		})
	}
}

// TestCounterMirrorAtRestStaysWithinBudget holds the allocations and the
// bytes of the mirror over a replica at rest, at 1,000 and 4,000 single-pod
// Instances and at 160 and 500 gangs of eight and 1,725 gangs of two, to the
// recorded golden. At rest the publication lists the copy's Instances in the
// copy's order, and every row carries its entry's counters once mirrored.
func TestCounterMirrorAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "counter_mirror_allocations.json"), *updateCounterMirrorGoldens)
	defer golden.Close()
	for _, shape := range heldDeadlineShapes() {
		f := newCounterMirrorFixture(t, shape)
		rows := f.passCopy.Status.InstanceStatuses
		if len(rows) != len(f.publication) {
			t.Fatalf("%s: %d rows and %d publication entries; a publication built from the rows has one entry per row", shape.name, len(rows), len(f.publication))
		}
		for i := range rows {
			if rows[i].Index != f.publication[i].Index {
				t.Fatalf("%s: row %d is Instance %d and its publication entry Instance %d; a publication built from the rows keeps their order", shape.name, i, rows[i].Index, f.publication[i].Index)
			}
		}
		f.run()
		for i := range rows {
			if rows[i].PodCount != f.publication[i].PodCount || rows[i].ServingPodCount != f.publication[i].ServingPodCount || len(rows[i].NodesOccupied) != len(f.publication[i].NodesOccupied) {
				t.Fatalf("%s: Instance %d after the mirror: pods=%d serving=%d nodes=%v; the entry says pods=%d serving=%d nodes=%v", shape.name, rows[i].Index,
					rows[i].PodCount, rows[i].ServingPodCount, rows[i].NodesOccupied, f.publication[i].PodCount, f.publication[i].ServingPodCount, f.publication[i].NodesOccupied)
			}
		}
		golden.Check(shape.name+"/allocations", f.run)
		golden.CheckBytes(shape.name+"/bytes", f.run)
	}
}

// Pausing stops the clock on a move and leaves a settled replica alone.

var updateHeldDeadlinesGoldens = flag.Bool("update-held-deadlines", false, "re-record testdata/held_deadlines_allocations.json from this run")

// heldDeadlineWindow is the readiness window the pass hands the deadline
// step at the end of a pass: the one the chart configures.
const heldDeadlineWindow = 30 * time.Minute

// heldDeadlineShapes are the shapes the deadline step is measured at: the
// shapes the status write is measured at, and the two largest reference gang services,
// 500 gangs of eight and 1,725 gangs of a leader and one
// worker.
func heldDeadlineShapes() []statusPublicationShape {
	return append(statusPublicationShapes(),
		statusPublicationShape{name: "gang/500x8", instances: 500, pods: 8},
		statusPublicationShape{name: "gang/1725x2", instances: 1725, pods: 2},
	)
}

// heldDeadlineFixture is the deadline step's input at the end of one pass
// over a replica at rest: the pass's copy of the replica, the Component's
// pods by Instance as the status write buckets them, no pause and the
// readiness window.
type heldDeadlineFixture struct {
	*statusPublicationFixture
	byIndex map[int32][]*corev1.Pod
}

// newHeldDeadlineFixture builds the resting replica the status write is
// measured over and buckets its pods by Instance.
func newHeldDeadlineFixture(tb testing.TB, shape statusPublicationShape) heldDeadlineFixture {
	tb.Helper()
	f := newStatusPublicationFixture(tb, shape)
	pods, _, err := query.SplitPodsOnMissingNodes(context.Background(), everyNodePresent{}, f.pods)
	if err != nil {
		tb.Fatalf("read the nodes under the pods: %v", err)
	}
	return heldDeadlineFixture{statusPublicationFixture: f, byIndex: query.BucketPodsByInstanceIdx(pods)}
}

// run is the deadline step of one pass over the fixture.
func (f heldDeadlineFixture) run(tb testing.TB) {
	tb.Helper()
	if err := f.reconciler.reconcileHeldDeadlines(context.Background(), f.passCopy, f.byIndex, false, heldDeadlineWindow); err != nil {
		tb.Fatalf("reconcileHeldDeadlines: %v", err)
	}
}

// runCounting runs the deadline step once and returns the replica's live
// reads and the writes it made.
func (f heldDeadlineFixture) runCounting(tb testing.TB) (replicaReads, writes int) {
	tb.Helper()
	readsBefore, writesBefore := f.replicaReads.Count(), f.writes.Count()
	f.run(tb)
	return f.replicaReads.Count() - readsBefore, f.writes.Count() - writesBefore
}

// BenchmarkHeldDeadlinesAtRest is the cost of the deadline step of one pass
// over a replica at rest, per shape.
func BenchmarkHeldDeadlinesAtRest(b *testing.B) {
	for _, shape := range heldDeadlineShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newHeldDeadlineFixture(b, shape)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				f.run(b)
			}
		})
	}
}

// TestHeldDeadlinesAtRestStayWithinBudget holds the allocations and the
// bytes of the deadline step of one pass over a replica at rest, at 1,000
// and 4,000 single-pod Instances and at 160 and 500 gangs of eight and
// 1,725 gangs of two, to the recorded golden, with the replica's live reads
// it makes. At rest no Instance has an operation open and no move record is
// open, so the step has no clock to stop or start: it reads the replica
// live no times and writes nothing.
func TestHeldDeadlinesAtRestStayWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "held_deadlines_allocations.json"), *updateHeldDeadlinesGoldens)
	defer golden.Close()
	for _, shape := range heldDeadlineShapes() {
		f := newHeldDeadlineFixture(t, shape)
		replicaReads, writes := f.runCounting(t)
		golden.CheckCount(shape.name+"/replica-live-reads", int64(replicaReads))
		if replicaReads != 0 {
			t.Errorf("%s: the deadline step read the replica live %d times; a replica with no clock to move is not read", shape.name, replicaReads)
		}
		if writes != 0 {
			t.Errorf("%s: the deadline step wrote %d times; a replica at rest is not written", shape.name, writes)
		}
		golden.Check(shape.name+"/allocations", func() { f.run(t) })
		golden.CheckBytes(shape.name+"/bytes", func() { f.run(t) })
	}
}

// The pause stops an open move record's clock and the first pass after the
// pause starts it again, whether or not any Instance has an operation open:
// a replica whose rows are all Ready still carries the record while the
// move waits to start.
func TestReconcileHeldDeadlines_PauseStopsAMoveRecordsClockWithNoOperationOpen(t *testing.T) {
	g := gomega.NewWithT(t)

	surgeIdx := int32(1)
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	future := metav1.NewTime(now.Add(20 * time.Minute))
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a"},
	}
	entry := acceptedEntry("u-paused-move-at-rest")
	entry.Phase = v1beta1.MigrationPhaseSurgePending
	entry.SurgeInstance = &surgeIdx
	entry.Deadline = future
	ir.Status.Migrations = []v1beta1.MigrationStatus{entry}
	r, c := newReconciler(t, ir)
	r.Clock = clocktesting.NewFakeClock(now)
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}

	g.Expect(r.reconcileHeldDeadlines(context.Background(), ir, nil, true, 0)).To(gomega.Succeed())
	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.Status.Migrations).To(gomega.HaveLen(1))
	g.Expect(got.Status.Migrations[0].Deadline.IsZero()).To(gomega.BeTrue(),
		"a pause must stop the move record's clock when no Instance has an operation open")
	g.Expect(got.Status.InstanceStatuses[0].Operation).To(gomega.BeNil())

	g.Expect(r.reconcileHeldDeadlines(context.Background(), got, nil, false, heldDeadlineWindow)).To(gomega.Succeed())
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.Status.Migrations[0].Deadline.Time).To(gomega.BeTemporally("==", now.Add(heldDeadlineWindow)),
		"the first pass after the pause must start the record's clock again with a full window from the pass's clock")
}

// A replica at rest gives the deadline step nothing to do: no Instance has
// an operation open and no move record is open, so it reads the replica
// live no times and writes nothing, under a pause as at the end of a pass.
func TestReconcileHeldDeadlines_ARestingReplicaIsNeitherReadNorWritten(t *testing.T) {
	g := gomega.NewWithT(t)
	for _, paused := range []bool{false, true} {
		f := newHeldDeadlineFixture(t, statusPublicationShape{name: "readySince/8", instances: 8, pods: 1})
		readsBefore, writesBefore := f.replicaReads.Count(), f.writes.Count()
		g.Expect(f.reconciler.reconcileHeldDeadlines(context.Background(), f.passCopy, f.byIndex, paused, heldDeadlineWindow)).To(gomega.Succeed())
		g.Expect(f.replicaReads.Count()-readsBefore).To(gomega.BeZero(), "paused=%v: the replica was read live", paused)
		g.Expect(f.writes.Count()-writesBefore).To(gomega.BeZero(), "paused=%v: the replica was written", paused)
	}
}

// Only rows with an open operation contribute to its deadline.

// deadlineWrite is one deadline write the step made: the Instance and the
// deadline it was given.
type deadlineWrite struct {
	index    int32
	deadline metav1.Time
}

// deadlineWritesOf runs the deadline reading over rows with the held set
// and records every write in order, applied to a copy of the rows as the
// adapter's mirror applies them.
func deadlineWritesOf(t *testing.T, rows []workloadtypes.InstanceStatus, held map[int32]bool, timeout time.Duration, now time.Time) []deadlineWrite {
	t.Helper()
	store := make([]workloadtypes.InstanceStatus, len(rows))
	for i := range rows {
		store[i] = rows[i]
		if rows[i].Operation != nil {
			op := *rows[i].Operation
			store[i].Operation = &op
		}
	}
	var writes []deadlineWrite
	input := workloadtypes.ReconcileInput{
		Clock: clocktesting.NewFakeClock(now),
		MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
			for i := range store {
				if store[i].Index != idx {
					continue
				}
				if mutate(&store[i]) {
					writes = append(writes, deadlineWrite{index: idx, deadline: store[i].Operation.Deadline})
				}
				return nil
			}
			return fmt.Errorf("instance %d is not among the rows", idx)
		},
	}
	if err := escalation.ReconcileGatedDeadlines(context.Background(), input, rows, held, timeout); err != nil {
		t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	return writes
}

// everyRowHeldInstances is the held set read off every row of the status,
// the reading rowsWithAnOperation and heldInstances together must agree
// with: an Instance with a pod behind an admission gate is held, a
// gang-surge source is held when the bucket its surge index names is held
// at its turn in row order, and a pause holds every Instance.
func everyRowHeldInstances(statuses []v1beta1.OMENativeInstanceStatus, byIndex map[int32][]*corev1.Pod, paused bool) map[int32]bool {
	held := map[int32]bool{}
	for idx, pods := range byIndex {
		if slices.ContainsFunc(pods, workloadtypes.PodAdmissionGated) {
			held[idx] = true
		}
	}
	for _, row := range statuses {
		op := row.Operation
		surgeSource := op != nil && op.Type == v1beta1.InstanceOperationUpdate && op.SurgeIndex != nil
		if paused || (surgeSource && held[*op.SurgeIndex]) {
			held[row.Index] = true
		}
	}
	return held
}

// deadlineCase is one generated input of the deadline step: the rows of a
// status, the Component's pods by Instance, the pause and the window.
type deadlineCase struct {
	statuses []v1beta1.OMENativeInstanceStatus
	byIndex  map[int32][]*corev1.Pod
	paused   bool
	timeout  time.Duration
}

// deadlineCaseIndexes is the index space a generated case draws its rows,
// surge indexes and pods from, wider than its row count so a surge index
// points at a row that exists, at one that does not, or at itself.
const deadlineCaseIndexes = 10

// randomDeadlineCase draws one case: up to seven rows with distinct
// indexes, each with any phase, any revisions and, on most, an operation of
// any type, step, deadline, surge index, waiting token and refusal record;
// pods on some indexes, some behind an admission gate; a pause on some; a
// window, none, or a negative one.
func randomDeadlineCase(r *rand.Rand, now time.Time) deadlineCase {
	phases := []v1beta1.OMENativeInstancePhase{"", v1beta1.OMENativeInstancePending, v1beta1.OMENativeInstanceCreating,
		v1beta1.OMENativeInstanceReady, v1beta1.OMENativeInstanceUpdating, v1beta1.OMENativeInstanceRestarting,
		v1beta1.OMENativeInstanceMigrating, v1beta1.OMENativeInstanceFailed, v1beta1.OMENativeInstanceDeleting}
	operationTypes := []v1beta1.InstanceOperationType{v1beta1.InstanceOperationCreate, v1beta1.InstanceOperationUpdate,
		v1beta1.InstanceOperationRestart, v1beta1.InstanceOperationMigrate, v1beta1.InstanceOperationDelete}
	steps := []string{"", workloadtypes.UpdateStepSurge, workloadtypes.UpdateStepSurgeDrain, workloadtypes.UpdateStepSurgeDrainSettle,
		workloadtypes.UpdateStepGangSurgeTarget, workloadtypes.UpdateStepGangSurgeTargetCleanup, workloadtypes.UpdateStepInPlace,
		workloadtypes.UpdateStepDrain, workloadtypes.UpdateStepParked, "CreateSurge"}
	deadlines := []metav1.Time{{}, metav1.NewTime(now.Add(-time.Hour)), metav1.NewTime(now.Add(time.Hour))}
	waits := append([]string{"", "", "other"}, workloadtypes.ExternalHoldTokens()...)
	revisions := []string{"", "rev-a", "rev-b"}

	indexes := r.Perm(deadlineCaseIndexes)[:r.IntN(8)]
	c := deadlineCase{paused: r.IntN(10) < 3, timeout: []time.Duration{0, -time.Minute, 30 * time.Minute}[r.IntN(3)]}
	for _, idx := range indexes {
		row := v1beta1.OMENativeInstanceStatus{
			Index: int32(idx), Incarnation: 1, Phase: phases[r.IntN(len(phases))],
			RunningRevision: revisions[r.IntN(len(revisions))], TargetRevision: revisions[r.IntN(len(revisions))],
		}
		if r.IntN(10) < 7 {
			row.Operation = &v1beta1.InstanceOperation{
				Type: operationTypes[r.IntN(len(operationTypes))], Step: steps[r.IntN(len(steps))],
				Deadline: deadlines[r.IntN(len(deadlines))], Waiting: waits[r.IntN(len(waits))],
				TargetRevision: revisions[r.IntN(len(revisions))],
			}
			if r.IntN(2) == 0 {
				surge := int32(r.IntN(deadlineCaseIndexes))
				row.Operation.SurgeIndex = &surge
			}
			if r.IntN(5) == 0 {
				at := metav1.NewTime(now)
				row.Operation.CapacityRefusedAt = &at
			}
		}
		c.statuses = append(c.statuses, row)
	}
	c.byIndex = map[int32][]*corev1.Pod{}
	for idx := 0; idx < deadlineCaseIndexes; idx++ {
		if r.IntN(10) >= 6 {
			continue
		}
		for n := 1 + r.IntN(3); n > 0; n-- {
			pod := &corev1.Pod{}
			if r.IntN(10) < 3 {
				pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/admission"}}
			}
			c.byIndex[int32(idx)] = append(c.byIndex[int32(idx)], pod)
		}
	}
	return c
}

// The deadline step reads only the rows with an operation open, and
// decides the same writes as a reading of every row: over generated cases,
// the writes made over rowsWithAnOperation with heldInstances, in order,
// equal the writes made over every row converted with the held set read
// off every row. The cases reach every outcome: writes that stop a clock
// and writes that start one, sources held through their surge bucket,
// rows held by a waiting token or a refusal, cases with no write, cases
// with no operation at all.
func TestRowsWithAnOperation_DecideTheSameDeadlinesAsEveryRow(t *testing.T) {
	const cases = 300000
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	r := rand.New(rand.NewPCG(20, 15))
	reached := map[string]int{}
	for n := 0; n < cases; n++ {
		c := randomDeadlineCase(r, now)
		every := v1beta1convert.InstanceStatusSliceToWorkload(c.statuses)
		want := deadlineWritesOf(t, every, everyRowHeldInstances(c.statuses, c.byIndex, c.paused), c.timeout, now)

		rows := rowsWithAnOperation(c.statuses)
		var got []deadlineWrite
		if len(rows) > 0 {
			got = deadlineWritesOf(t, rows, heldInstances(rows, c.byIndex, c.paused), c.timeout, now)
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("case %d: the rows with an operation decide %v, every row decides %v\nrows %s\npods by index %v paused %v timeout %s",
				n, got, want, describeDeadlineRows(c.statuses), gatedByIndex(c.byIndex), c.paused, c.timeout)
		}
		noteDeadlineOutcomes(reached, c, rows, got)
	}
	for _, outcome := range []string{"a clock stopped", "a clock started", "a source held through its surge bucket", "a row held by its token", "no write", "no operation open", "a pause"} {
		if reached[outcome] == 0 {
			t.Errorf("no generated case reached %q; the generator is too narrow", outcome)
		}
	}
	t.Logf("%d cases: %v", cases, reached)
}

// noteDeadlineOutcomes counts the outcomes a case reached, so the test can
// hold the generator to reaching each of them.
func noteDeadlineOutcomes(reached map[string]int, c deadlineCase, rows []workloadtypes.InstanceStatus, writes []deadlineWrite) {
	for _, s := range writes {
		if s.deadline.IsZero() {
			reached["a clock stopped"]++
		} else {
			reached["a clock started"]++
		}
	}
	if len(writes) == 0 {
		reached["no write"]++
	}
	if len(rows) == 0 {
		reached["no operation open"]++
	}
	if c.paused {
		reached["a pause"]++
	}
	held := heldInstances(rows, c.byIndex, c.paused)
	for i := range rows {
		op := rows[i].Operation
		if workloadtypes.OperationExternallyHeld(op) {
			reached["a row held by its token"]++
		}
		if op.Type == workloadtypes.InstanceOperationUpdate && op.SurgeIndex != nil && held[*op.SurgeIndex] && !c.paused {
			reached["a source held through its surge bucket"]++
		}
	}
}

// describeDeadlineRows prints the rows of a failing case.
func describeDeadlineRows(statuses []v1beta1.OMENativeInstanceStatus) string {
	out := ""
	for _, s := range statuses {
		out += fmt.Sprintf("\n  %d %s running=%q target=%q", s.Index, s.Phase, s.RunningRevision, s.TargetRevision)
		if op := s.Operation; op != nil {
			out += fmt.Sprintf(" op{%s %q deadline=%v waiting=%q refused=%v", op.Type, op.Step, op.Deadline.Time, op.Waiting, op.CapacityRefusedAt != nil)
			if op.SurgeIndex != nil {
				out += fmt.Sprintf(" surge=%d", *op.SurgeIndex)
			}
			out += "}"
		}
	}
	return out
}

// gatedByIndex prints, per Instance with pods, how many of its pods wait
// behind an admission gate.
func gatedByIndex(byIndex map[int32][]*corev1.Pod) map[int32]string {
	out := map[int32]string{}
	for idx, pods := range byIndex {
		gated := 0
		for _, p := range pods {
			if workloadtypes.PodAdmissionGated(p) {
				gated++
			}
		}
		out[idx] = fmt.Sprintf("%d of %d gated", gated, len(pods))
	}
	return out
}

// The rows with an operation open are the rows the step reads, converted
// as every row is: the same rows in the same order, each equal to its
// conversion among every row, and none when no row has an operation.
func TestRowsWithAnOperation_AreTheConvertedRowsThatCarryOne(t *testing.T) {
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	r := rand.New(rand.NewPCG(20, 16))
	for n := 0; n < 20000; n++ {
		c := randomDeadlineCase(r, now)
		every := v1beta1convert.InstanceStatusSliceToWorkload(c.statuses)
		var want []workloadtypes.InstanceStatus
		for i := range every {
			if every[i].Operation != nil {
				want = append(want, every[i])
			}
		}
		got := rowsWithAnOperation(c.statuses)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("case %d: rowsWithAnOperation() = %+v, want %+v", n, got, want)
		}
	}
}

// Status publication groups the pods that the pass observed.

// nodesAbsent reads every Node as present but the ones it names.
type nodesAbsent map[string]struct{}

func (n nodesAbsent) NodeExists(_ context.Context, name string) (bool, error) {
	_, absent := n[name]
	return !absent, nil
}

// twoReadyInstances is a replica of two single-pod Instances, each Ready
// on rev-a, its plan, and the serving pod of each Instance on its own Node.
func twoReadyInstances(t *testing.T) (*v1beta1.InferenceReplica, workloadtypes.ComponentPlan, []*corev1.Pod) {
	t.Helper()
	ir := baselineIR("model-engine", "default", 2)
	readySince := metav1.NewTime(time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC))
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a", ReadySince: &readySince},
		{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "rev-a", ReadySince: &readySince},
	}
	plan := workloadtypes.ComponentPlan{
		Component: v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component),
		Replicas:  2,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		},
	}
	pods := []*corev1.Pod{podForIR(ir, 0, "default", 0, true, true), podForIR(ir, 1, "default", 0, true, true)}
	pods[0].Spec.NodeName, pods[1].Spec.NodeName = "node-a", "node-b"
	return ir, plan, pods
}

// TestAggregateAndWriteStatusReadsTheBucketsThePassListHolds: the status
// write reads each Instance's pods from the buckets the pass's list holds,
// built once per list by the first reader of the pass, and does not bucket
// the pods again. With the list's buckets leaving the second Instance's pod
// out, the write publishes that Instance with no pod.
func TestAggregateAndWriteStatusReadsTheBucketsThePassListHolds(t *testing.T) {
	g := gomega.NewWithT(t)
	ir, plan, pods := twoReadyInstances(t)
	r, stored := newReconciler(t, ir)
	list, taken := passListOf(t, r.Client, pods)
	list.ByInstance(taken, func([]*corev1.Pod) map[int32][]*corev1.Pod { return map[int32][]*corev1.Pod{0: taken[:1]} })

	_, err := r.aggregateAndWriteStatus(context.Background(), ir, taken, list, plan, nil, everyNodePresent{}, false, nil, instanceIndices(ir.Status.InstanceStatuses))
	g.Expect(err).To(gomega.Succeed())
	got := &v1beta1.InferenceReplica{}
	g.Expect(stored.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses[0].PodCount).To(gomega.Equal(int32(1)))
	g.Expect(got.Status.InstanceStatuses[1].PodCount).To(gomega.BeZero(), "the list's buckets hold no pod of Instance 1")
	g.Expect(got.Status.InstanceStatuses[1].Phase).To(gomega.Equal(v1beta1.OMENativeInstancePending))
}

// TestAggregateAndWriteStatusBucketsAListCutOnAMissingNodeOnItsOwn: a pod
// bound to a Node the cluster no longer holds is cut from the list before
// the write, and the cut list is bucketed on its own: the write publishes
// that Instance without the pod, while the pass's list and its buckets
// still hold it for the readers that take the list as the cache gave it.
func TestAggregateAndWriteStatusBucketsAListCutOnAMissingNodeOnItsOwn(t *testing.T) {
	g := gomega.NewWithT(t)
	ir, plan, pods := twoReadyInstances(t)
	r, stored := newReconciler(t, ir)
	list, taken := passListOf(t, r.Client, pods)
	list.ByInstance(taken, query.BucketPodsByInstanceIdx)

	_, err := r.aggregateAndWriteStatus(context.Background(), ir, taken, list, plan, nil, nodesAbsent{"node-b": {}}, false, nil, instanceIndices(ir.Status.InstanceStatuses))
	g.Expect(err).To(gomega.Succeed())
	got := &v1beta1.InferenceReplica{}
	g.Expect(stored.Get(context.Background(), client.ObjectKeyFromObject(ir), got)).To(gomega.Succeed())
	g.Expect(got.Status.InstanceStatuses[0].PodCount).To(gomega.Equal(int32(1)))
	g.Expect(got.Status.InstanceStatuses[1].PodCount).To(gomega.BeZero(), "the pod on the missing Node is cut from the list the write reads")
	g.Expect(got.Status.InstanceStatuses[1].Phase).To(gomega.Equal(v1beta1.OMENativeInstancePending))
	g.Expect(list.ByInstance(taken, query.BucketPodsByInstanceIdx)[1]).To(gomega.HaveLen(1), "the list's own buckets still hold the pod")
}

// Promoting a revision leaves the stored status settled.

// promotionInstances is how many Instances one pass promotes to Ready: a
// quarter of the largest reference replica, every Instance's pod serving
// before the pass.
const promotionInstances = 1000

// statusWrite is one status write of the replica as the manager sent it:
// the status as the apiserver stores it, and its bytes on the wire.
type statusWrite struct {
	status v1beta1.InferenceReplicaStatus
	bytes  int
}

// statusWriteLog keeps every status write of the replica in order, each
// through the JSON the apiserver receives, so a time is read at the second
// precision it is stored with.
type statusWriteLog struct {
	t      *testing.T
	writes []statusWrite
}

func (l *statusWriteLog) hooks() interceptor.Funcs {
	return interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, next client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if ir, ok := obj.(*v1beta1.InferenceReplica); ok && name == "status" {
				l.record(ir)
			}
			return next.SubResource(name).Update(ctx, obj, opts...)
		},
	}
}

func (l *statusWriteLog) record(ir *v1beta1.InferenceReplica) {
	l.t.Helper()
	raw, err := json.Marshal(ir.Status)
	if err != nil {
		l.t.Fatalf("marshal the written status: %v", err)
	}
	var stored v1beta1.InferenceReplicaStatus
	if err := json.Unmarshal(raw, &stored); err != nil {
		l.t.Fatalf("unmarshal the written status: %v", err)
	}
	l.writes = append(l.writes, statusWrite{status: stored, bytes: len(raw)})
}

// promotionFixture is one replica behind the fake apiserver whose Instances
// are all Creating with their pods serving, and the reconciler that
// promotes them, wired to the real clock as the manager wires it and to the
// form the served schema stores each readySince in.
type promotionFixture struct {
	reconciler *Reconciler
	apiserver  client.Client
	key        client.ObjectKey
	component  workloadtypes.ComponentType
	target     *appsv1.ControllerRevision
	writes     *statusWriteLog
}

func newPromotionFixture(t *testing.T, form irstatus.ReadySinceForm) *promotionFixture {
	t.Helper()
	shape := statusPublicationShape{name: "promotion", instances: promotionInstances, pods: 1}
	ir := baselineIR("llama-engine", "default", int32(promotionInstances))
	rows := irstatustest.UniformRows(promotionInstances)
	for i := range rows {
		rows[i].Phase = v1beta1.OMENativeInstanceCreating
	}
	ir.Status = *irstatustest.LogicalStatus(rows)
	ir.Status.ObservedGeneration = ir.Generation
	ir.Status.CurrentRevision, ir.Status.UpdateRevision = irstatustest.Revision, irstatustest.Revision
	selection, err := irstatus.SelectCandidate(ir.Status.DeepCopy(), publicationColumnBound)
	if err != nil {
		t.Fatalf("SelectCandidate: %v", err)
	}
	stored := ir.DeepCopy()
	stored.Status = *selection.SelectedCandidate().Status

	component := v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component)
	pods := statusPublicationPods(ir, shape)
	objects := []client.Object{stored}
	nodes := map[string]bool{}
	for _, pod := range pods {
		objects = append(objects, pod)
		if name := pod.Spec.NodeName; name != "" && !nodes[name] {
			nodes[name] = true
			objects = append(objects, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
		}
	}
	objects = append(objects, publicationEndpointSlices(ir, component, pods)...)
	writes := &statusWriteLog{t: t}
	apiserver := fakeclient.New(t,
		fakeclient.WithObjects(objects...),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}),
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		fakeclient.WithInterceptors(writes.hooks()))
	reconciler := &Reconciler{
		Client:                apiserver,
		APIReader:             apiserver,
		Log:                   logf.Log.WithName("promotion"),
		Recorder:              &record.FakeRecorder{},
		Expectations:          workloadtypes.NewExpectations(),
		InstanceStatusDecoder: irstatus.NewDecoder(publicationColumnBound),
		InstanceStatusTarget:  irstatus.EncodingColumnarV2,
		ReadySinceForm:        form,
		Clock:                 clock.RealClock{},
	}
	return &promotionFixture{
		reconciler: reconciler,
		apiserver:  apiserver,
		key:        client.ObjectKeyFromObject(stored),
		component:  component,
		target:     &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: irstatustest.Revision, Namespace: ir.Namespace}},
		writes:     writes,
	}
}

// pass runs one pass over the replica as the manager runs it, the create
// pass and then the status publication, and returns the status writes the
// pass made. The create pass promotes every Creating Instance whose pod
// serves and commits the promotions in one write.
func (f *promotionFixture) pass(t *testing.T) []statusWrite {
	t.Helper()
	ctx := context.Background()
	before := len(f.writes.writes)
	passCopy := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(ctx, irstatus.NewReader(f.apiserver, f.reconciler.InstanceStatusDecoder), f.key, passCopy); err != nil {
		t.Fatalf("decode the pass's copy: %v", err)
	}
	input := f.reconciler.buildReconcileInput(ctx, passCopy, passCopy.Spec.Runners, nil, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
	plan, err := workload.BuildPlan(f.component, input.DesiredSpec, input.ObservedState)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	input.ObservedState.IndexRows()
	input.Pacing = &workloadtypes.APIPacing{}
	input.PromoteWindow = &workloadtypes.PromoteWindow{}
	input.PassWake = &workloadtypes.PassWake{}
	input.Swept = &workloadtypes.SweptPods{}
	input.Held = &workloadtypes.HeldInstances{}
	deps := workloadtypes.Deps{Client: f.apiserver, APIReader: f.apiserver, Recorder: f.reconciler.Recorder, Expectations: f.reconciler.Expectations, Clock: f.reconciler.Clock}
	if _, err := workloadops.Create(ctx, deps, input, plan, f.target); err != nil {
		t.Fatalf("Create: %v", err)
	}
	pass := &replicaPass{
		reconciler:           f.reconciler,
		ir:                   passCopy,
		log:                  f.reconciler.Log,
		priorCurrentRevision: passCopy.Status.CurrentRevision,
		specTarget:           f.target,
		plan:                 publicationPlan(f.component, promotionInstances),
		instancesAtStart:     instanceIndices(passCopy.Status.InstanceStatuses),
	}
	if _, err := pass.publishStatus(ctx, ctrl.Result{}, nil); err != nil {
		t.Fatalf("publishStatus: %v", err)
	}
	return f.writes.writes[before:]
}

// atRest is the bytes of the status the writer selects for the rows of a
// written status once they are read back from the store: the form the
// status takes at rest.
func (f *promotionFixture) atRest(t *testing.T, written v1beta1.InferenceReplicaStatus) int {
	t.Helper()
	ir := &v1beta1.InferenceReplica{Status: written}
	if _, err := f.reconciler.InstanceStatusDecoder.Decode(ir); err != nil {
		t.Fatalf("decode the written status: %v", err)
	}
	selection, err := irstatus.SelectCandidateStoring(&ir.Status, publicationColumnBound, f.reconciler.ReadySinceForm)
	if err != nil {
		t.Fatalf("SelectCandidate: %v", err)
	}
	raw, err := json.Marshal(selection.SelectedCandidate().Status)
	if err != nil {
		t.Fatalf("marshal the selected status: %v", err)
	}
	return len(raw)
}

// describeStatusWrite names the form of a written status: the encoding, the
// rows of the plain list, and the entries of the column form with how many
// carry the time an Instance became Ready.
func describeStatusWrite(status *v1beta1.InferenceReplicaStatus) string {
	if status.InstanceStatusColumns == nil {
		return fmt.Sprintf("plain list of %d rows", len(status.InstanceStatuses))
	}
	timed := 0
	for _, entry := range status.InstanceStatusColumns.Entries {
		if entry.ReadySince != nil {
			timed++
		}
	}
	return fmt.Sprintf("column form with %d entries, %d of them carrying a readySince", len(status.InstanceStatusColumns.Entries), timed)
}

// TestPromotingWriteIsTheStatusAtRest: a pass that promotes 1,000 Instances
// to Ready under the real clock writes their rows in the form the writer
// selects for the same rows at rest, so the write that records the
// promotion costs what the status costs afterwards, and a second pass over
// the promoted replica writes nothing.
func TestPromotingWriteIsTheStatusAtRest(t *testing.T) {
	f := newPromotionFixture(t, irstatus.ReadySinceInColumns)
	writes := f.pass(t)
	if len(writes) == 0 {
		t.Fatal("the pass that promotes the Instances wrote no status")
	}
	for i, write := range writes {
		atRest := f.atRest(t, write.status)
		t.Logf("status write %d of the promoting pass: %d B on the wire, %s; the same rows at rest select %d B", i+1, write.bytes, describeStatusWrite(&write.status), atRest)
		if write.bytes != atRest {
			t.Errorf("status write %d of the promoting pass is %d B where the same rows at rest select %d B: the promotion is written in a form its next write replaces", i+1, write.bytes, atRest)
		}
	}
	if again := f.pass(t); len(again) != 0 {
		t.Errorf("a second pass over the promoted replica wrote the status %d times; it is at rest", len(again))
	}
}

// TestPromotingWriteWithoutTheReadySinceColumns: under a served schema that
// lacks the readySince columns the same promoting pass writes the time each
// Instance became Ready in its own entry and no readySince column, still in
// the form the writer selects at rest, every time reads back, and a second
// pass writes nothing. A manager that stores the columns then leaves the
// replica alone until it has something else to write: the form of the
// stored times never causes a write by itself.
func TestPromotingWriteWithoutTheReadySinceColumns(t *testing.T) {
	f := newPromotionFixture(t, irstatus.ReadySinceInEntries)
	writes := f.pass(t)
	if len(writes) == 0 {
		t.Fatal("the pass that promotes the Instances wrote no status")
	}
	for i, write := range writes {
		columns := write.status.InstanceStatusColumns
		if columns == nil || columns.ReadySinceBase != nil || columns.ReadySinceIndexes != nil || columns.ReadySinceOffsets != nil {
			t.Fatalf("status write %d stores a readySince column under a schema that lacks them: %s", i+1, describeStatusWrite(&write.status))
		}
		timed := 0
		for _, entry := range columns.Entries {
			if entry.ReadySince != nil {
				timed++
			}
		}
		atRest := f.atRest(t, write.status)
		t.Logf("status write %d of the promoting pass without the columns: %d B on the wire, %s; the same rows at rest select %d B", i+1, write.bytes, describeStatusWrite(&write.status), atRest)
		if timed != promotionInstances {
			t.Errorf("status write %d carries %d entries with a readySince, want one per promoted Instance (%d)", i+1, timed, promotionInstances)
		}
		if write.bytes != atRest {
			t.Errorf("status write %d is %d B where the same rows at rest select %d B", i+1, write.bytes, atRest)
		}
	}
	readBack := &v1beta1.InferenceReplica{Status: writes[len(writes)-1].status}
	if _, err := f.reconciler.InstanceStatusDecoder.Decode(readBack); err != nil {
		t.Fatalf("decode the written status: %v", err)
	}
	for _, row := range readBack.Status.InstanceStatuses {
		if row.ReadySince == nil {
			t.Fatalf("Instance %d reads back without the time it became Ready", row.Index)
		}
	}
	if again := f.pass(t); len(again) != 0 {
		t.Errorf("a second pass over the promoted replica wrote the status %d times; it is at rest", len(again))
	}
	f.reconciler.ReadySinceForm = irstatus.ReadySinceInColumns
	if again := f.pass(t); len(again) != 0 {
		t.Errorf("a manager that stores the columns rewrote a replica at rest %d times for the form of its times alone", len(again))
	}
}

// A status change requires a write against the current replica.

// setServing turns the serving condition of pod on or off.
func setServing(pod *corev1.Pod, serving bool) {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type != query.ServingConditionType {
			continue
		}
		pod.Status.Conditions[i].Status = corev1.ConditionFalse
		if serving {
			pod.Status.Conditions[i].Status = corev1.ConditionTrue
		}
	}
}

func TestAggregateAndWriteStatus_ReplicaAtRestIsDecidedOnTheCopy(t *testing.T) {
	f := newStatusPublicationFixture(t, probeShape)
	reads, writes := f.runCounting(t)
	expectCounts(t, "at rest", reads, 0, writes, 0)
	if f.passCopy.Status.ReadyReplicas != 4 || f.passCopy.Status.ServingReplicas != 4 {
		t.Errorf("the copy's counters after the publication: ready=%d serving=%d, want 4 and 4", f.passCopy.Status.ReadyReplicas, f.passCopy.Status.ServingReplicas)
	}
	for _, row := range f.passCopy.Status.InstanceStatuses {
		if row.ReadyPodCount != 1 || row.ServingPodCount != 1 {
			t.Errorf("Instance %d on the copy: readyPods=%d servingPods=%d, want 1 and 1: the publication is mirrored onto the copy for the rest of the pass", row.Index, row.ReadyPodCount, row.ServingPodCount)
		}
	}
}

func TestAggregateAndWriteStatus_TheCopysPodCountersAreComparedAsStored(t *testing.T) {
	f := newStatusPublicationFixture(t, probeShape)
	reads, writes := f.runCounting(t)
	expectCounts(t, "first publication", reads, 0, writes, 0)
	if f.passCopy.Status.InstanceStatuses[0].ReadyPodCount != 1 {
		t.Fatalf("the first publication left no pod counters on the copy")
	}
	reads, writes = f.runCounting(t)
	expectCounts(t, "second publication over the same copy", reads, 0, writes, 0)
}

func TestAggregateAndWriteStatus_ACopyThatCallsForAWriteIsWrittenFromTheLiveObject(t *testing.T) {
	f := newStatusPublicationFixture(t, probeShape)
	// The live object carries a record the copy has not seen: a retry
	// record for another revision, which the publication keeps as it is.
	f.storeStatus(t, func(status *v1beta1.InferenceReplicaStatus) {
		status.RetryBlocks = append(status.RetryBlocks, v1beta1.RetryBlock{TargetRevision: "another-revision", State: v1beta1.RetryBlockHeld, AttemptsStarted: 2, Reason: "kept"})
	})
	setServing(f.pods[2], false)

	reads, writes := f.runCounting(t)
	expectCounts(t, "a pod out of serving", reads, 1, writes, 1)
	stored := f.stored(t)
	if stored.Status.ServingReplicas != 3 {
		t.Errorf("stored servingReplicas=%d, want 3", stored.Status.ServingReplicas)
	}
	if len(stored.Status.RetryBlocks) != 1 || stored.Status.RetryBlocks[0].TargetRevision != "another-revision" {
		t.Errorf("stored retry records=%+v, want the live object's record kept: the write is decided on the live object, not on the copy", stored.Status.RetryBlocks)
	}
	if f.passCopy.Status.ServingReplicas != 3 {
		t.Errorf("the copy's servingReplicas=%d after the write, want 3 mirrored", f.passCopy.Status.ServingReplicas)
	}
}

func TestAggregateAndWriteStatus_ACopyBehindItsOwnWriteWaitsForThePassThatShowsIt(t *testing.T) {
	f := newStatusPublicationFixture(t, probeShape)
	// The pass before this one saw a pod out of serving and wrote
	// servingReplicas 3. The cache has not shown that write yet.
	before := f.passCopy.DeepCopy()
	setServing(f.pods[2], false)
	reads, writes := f.runCounting(t)
	expectCounts(t, "the previous pass", reads, 1, writes, 1)
	setServing(f.pods[2], true)
	f.passCopy = before

	// This pass's copy predates that write and its pods call for the
	// counters the copy already carries, so nothing is read or written: the
	// live object stays one write behind until the write's own event brings
	// the next pass.
	reads, writes = f.runCounting(t)
	expectCounts(t, "the pass over the copy behind the write", reads, 0, writes, 0)
	if stored := f.stored(t); stored.Status.ServingReplicas != 3 {
		t.Fatalf("stored servingReplicas=%d after the pass over the stale copy, want 3 still", stored.Status.ServingReplicas)
	}

	// The next pass decodes a copy that shows the write; its pods call for
	// servingReplicas 4, so it reads the live object and writes it.
	f.decodePassCopy(t)
	reads, writes = f.runCounting(t)
	expectCounts(t, "the pass that shows the write", reads, 1, writes, 1)
	if stored := f.stored(t); stored.Status.ServingReplicas != 4 {
		t.Errorf("stored servingReplicas=%d after the repairing pass, want 4", stored.Status.ServingReplicas)
	}
}

func TestDecidePublication_APublicationThatCannotBeBuiltCountsAsAFailedWrite(t *testing.T) {
	f := newStatusPublicationFixture(t, probeShape)
	errorsBefore := irStatusUpdateMetric(t, obsmetrics.ResultError)
	readsBefore, writesBefore := f.replicaReads.Count(), f.writes.Count()
	// A publication is built over the pods the cache listed; a reading of
	// another provenance cannot be published and fails the write.
	publication := statusPublication{
		plan:             f.plan,
		target:           f.target,
		pods:             workload.NewAPIReaderSelectorPodObservation(f.pods, query.BucketPodsByInstanceIdx(f.pods)),
		availableByPod:   map[string]struct{}{},
		templateHash:     templateHashOf(f.passCopy),
		instancesAtStart: f.instancesAtStart,
	}
	if _, _, err := f.reconciler.decidePublication(context.Background(), f.passCopy, publication); err == nil {
		t.Fatalf("decidePublication over a reading that cannot be published returned no error")
	}
	if got := irStatusUpdateMetric(t, obsmetrics.ResultError); got != errorsBefore+1 {
		t.Errorf("status-update errors counted: %v, want %v: a publication that cannot be built is a failed status write", got, errorsBefore+1)
	}
	expectCounts(t, "the failed publication", f.replicaReads.Count()-readsBefore, 0, f.writes.Count()-writesBefore, 0)
}

func TestAggregateAndWriteStatus_AReplacedOwnerIsNotWritten(t *testing.T) {
	f := newStatusPublicationFixture(t, probeShape)
	setServing(f.pods[2], false)
	// The replica was deleted and created again under the same name.
	f.storeStatus(t, func(*v1beta1.InferenceReplicaStatus) {})
	replaced := f.stored(t)
	if err := f.apiserver.Delete(context.Background(), replaced); err != nil {
		t.Fatalf("delete the replica: %v", err)
	}
	replaced.ResourceVersion = ""
	replaced.UID = types.UID("another-uid")
	if err := f.apiserver.Create(context.Background(), replaced); err != nil {
		t.Fatalf("create the replica again: %v", err)
	}

	reads, writes := f.runCounting(t)
	expectCounts(t, "the owner replaced", reads, 1, writes, 0)
}

// Publishing status for a settled replica stays within the measured limits.

var updateStatusPublicationGoldens = flag.Bool("update-status-publication", false, "re-record testdata/status_publication_allocations.json from this run")

// BenchmarkStatusPublicationAtRest is the cost of the status write of one
// pass over a replica at rest at fleet size, with the replica's live reads
// it makes beside the time.
func BenchmarkStatusPublicationAtRest(b *testing.B) {
	for _, shape := range statusPublicationShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newStatusPublicationFixture(b, shape)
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

// TestStatusPublicationAtRestStaysWithinBudget holds the allocations and
// the bytes of the status write of one pass over a replica at rest, at
// 1,000 and 4,000 single-pod Instances and at 160 gangs of eight, to the
// recorded golden, with the live reads of the replica it makes. A status
// write over a replica at rest reads the replica live no times, since the
// pass's copy already carries the status it would write, and writes
// nothing.
func TestStatusPublicationAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "status_publication_allocations.json"), *updateStatusPublicationGoldens)
	defer golden.Close()
	for _, shape := range statusPublicationShapes() {
		newStatusPublicationFixture(t, shape).holdAtRest(t, golden, shape.name)
	}
}

// The replica reports that it is unready below its serving minimum.

func TestScaleDownKeepsTheReadyConditionFalseBelowTheServingMinimum(t *testing.T) {
	t.Run("evicted pod lost its ready condition", func(t *testing.T) {
		checkScaleDownServingMinimum(t, false)
	})
	t.Run("evicted pod kept its ready condition", func(t *testing.T) {
		checkScaleDownServingMinimum(t, true)
	})
}

func checkScaleDownServingMinimum(t *testing.T, evictedReady bool) {
	t.Helper()
	ir := baselineIR("example-engine", "team-a", 1)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: ptr.To(intstr.FromInt32(0))},
	}}
	const revision = "rev-a"
	ir.Status.CurrentRevision = revision
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: revision},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: revision},
	}
	runner := string(v1beta1.RunnerNameDefault)
	extra := podForIR(ir, 1, runner, 0, true, false)
	evicted := podForIR(ir, 1, runner, 1, evictedReady, false)
	evicted.Status.Phase = corev1.PodFailed
	pods := []*corev1.Pod{podForIR(ir, 0, runner, 0, true, false), extra, evicted}
	r, _ := newReconciler(t)
	publication := statusPublication{
		plan:   fixture.PlanWithDesiredPods(map[int32]int32{0: 1}),
		pods:   workload.NewCachedSelectorPodObservation(pods, nil),
		target: &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: revision}},
	}
	_, counts, err := r.publish(ir, publication)
	if err != nil {
		t.Fatal(err)
	}
	if counts.ReadyReplicas != 2 || counts.UpdatedReadyReplicas != 2 || counts.ServingReplicas != 0 {
		t.Fatalf("got %d Ready, %d Ready on target and %d serving, want 2, 2 and 0", counts.ReadyReplicas, counts.UpdatedReadyReplicas, counts.ServingReplicas)
	}
	condition := apimeta.FindStatusCondition(ir.Status.Conditions, InferenceReplicaConditionReady)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != ReasonReplicaCountMismatch {
		t.Fatalf("the service requires one serving instance, got Ready condition %+v", condition)
	}
	pods[0] = podForIR(ir, 0, runner, 0, true, true)
	publication.pods = workload.NewCachedSelectorPodObservation(pods, nil)
	if _, _, err := r.publish(ir, publication); err != nil {
		t.Fatal(err)
	}
	condition = apimeta.FindStatusCondition(ir.Status.Conditions, InferenceReplicaConditionReady)
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != ReasonMinimumAvailable {
		t.Fatalf("one instance now serves the minimum, got Ready condition %+v", condition)
	}
}
