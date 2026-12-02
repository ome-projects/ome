package coordination

import (
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// passGateClient is the engine's replica as given, on a fake client the
// pass's gate entry reads live.
func passGateClient(t *testing.T, ir *v1beta1.InferenceReplica) client.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(ir).Build()
}

// Four engines can rebuild two at a time. The first engine's row and the pass's
// counter describe the same start, leaving room for the second engine.
func TestCheckUnavailability_ThePassesOwnStartsAreCountedOnce(t *testing.T) {
	t.Parallel()
	isvc := batchService(batchGroupFixture{maxUnavailable: "2", components: []v1beta1.ComponentType{v1beta1.EngineComponent}}, nil)
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	ir.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{ID: "attempt", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: ir.Status.UpdateRevision}
	inFlight := workloadtypes.InFlightStarts{Unavailable: 1, Instances: []int32{0}}
	t.Run("the-budget-gate-counts-the-pass-own-start-once", func(t *testing.T) {
		ctx := ResolveGateContext(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent)
		ctx.InFlightInstances = inFlight.Instances
		if allowed, reason := ctx.CheckUnavailability(inFlight.Unavailable); !allowed {
			t.Fatalf("held with %q, want the second start admitted: the pass's own start counts once", reason)
		}
	})
	t.Run("the-pass-entry-admits-the-second-start", func(t *testing.T) {
		allowed, gate, reason := EvaluateUpdateGateForPass(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent, "",
			forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, inFlight, nil)
		if !allowed {
			t.Fatalf("held under %q with %q, want the second start admitted", gate, reason)
		}
	})
	t.Run("one drain beside an engine that never served", func(t *testing.T) {
		replica := ir.DeepCopy()
		replica.Status.ServingReplicas--
		replica.Status.ReadyReplicas--
		replica.Status.InstanceStatuses[3] = v1beta1.OMENativeInstanceStatus{
			Index: 3, Phase: v1beta1.OMENativeInstanceCreating, TargetRevision: replica.Status.UpdateRevision,
			LastFailure: &v1beta1.InstanceTermination{Reason: "DeadlineExceeded"},
			Operation: &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationCreate, Step: workloadstatus.CreateStepCreatePods, TargetRevision: replica.Status.UpdateRevision,
			},
		}
		allowed, gate, reason := EvaluateUpdateGateForPass(t.Context(), passGateClient(t, replica), isvc, v1beta1.EngineComponent, "",
			forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, inFlight, nil)
		if !allowed {
			t.Fatalf("engine 0 took one of two drains and engine 3 never served, but a second drain was held under %q: %s", gate, reason)
		}
	})
	t.Run("a-counts-only-consult-counts-the-live-row-and-the-in-flight-start", func(t *testing.T) {
		allowed, reason := unavailableHold(t, isvc, ir, 1)
		const want = "unavailable budget 2 exhausted (current 1, in-flight 1, would become 3)"
		if allowed || !strings.HasPrefix(reason, want) {
			t.Fatalf("allowed=%v reason=%q, want the hold %q: without the pass's Instances the gate reads the live row and the count", allowed, reason, want)
		}
	})
	t.Run("an-instance-the-pass-did-not-name-stays-counted", func(t *testing.T) {
		ctx := ResolveGateContext(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent)
		ctx.InFlightInstances = []int32{1}
		allowed, reason := ctx.CheckUnavailability(1)
		const want = "unavailable budget 2 exhausted (current 1, in-flight 1, would become 3)"
		if allowed || !strings.HasPrefix(reason, want) {
			t.Fatalf("allowed=%v reason=%q, want the hold %q: engine 0's row is not the pass's Instance 1", allowed, reason, want)
		}
	})
	t.Run("an-unknown-instance-changes-nothing", func(t *testing.T) {
		ctx := ResolveGateContext(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent)
		ctx.InFlightInstances = []int32{7}
		allowed, reason := ctx.CheckUnavailability(1)
		const want = "unavailable budget 2 exhausted (current 1, in-flight 1, would become 3)"
		if allowed || !strings.HasPrefix(reason, want) {
			t.Fatalf("allowed=%v reason=%q, want the hold %q: no row carries index 7", allowed, reason, want)
		}
	})
}

// One live surge and its entry in the pass's counter use one of two available slots.
func TestCheckSurge_ThePassesOwnSurgesAreCountedOnce(t *testing.T) {
	t.Parallel()
	isvc := batchService(batchGroupFixture{maxSurge: "2", components: []v1beta1.ComponentType{v1beta1.EngineComponent}}, nil)
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategySurgeThenDrain})
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	ir.Status.InstanceStatuses[0].PodCount, ir.Status.InstanceStatuses[0].ServingPodCount = 2, 1
	ir.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{ID: "attempt", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: ir.Status.UpdateRevision}
	inFlight := workloadtypes.InFlightStarts{Surge: 1, Instances: []int32{0}}
	t.Run("the-budget-gate-counts-the-pass-own-surge-once", func(t *testing.T) {
		ctx := ResolveGateContext(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent)
		ctx.InFlightInstances = inFlight.Instances
		if allowed, reason := ctx.CheckSurge(inFlight.Surge); !allowed {
			t.Fatalf("held with %q, want the second surge admitted: the pass's own surge counts once", reason)
		}
	})
	t.Run("the-pass-entry-admits-the-second-surge", func(t *testing.T) {
		allowed, gate, reason := EvaluateUpdateGateForPass(t.Context(), passGateClient(t, ir), isvc, v1beta1.EngineComponent, "",
			forwardTarget(isvc, v1beta1.EngineComponent), nil, GroupDefaults{}, workloadtypes.UpdateStrategySurgeThenDrain, inFlight, nil)
		if !allowed {
			t.Fatalf("held under %q with %q, want the second surge admitted", gate, reason)
		}
	})
}

// TestRowsOutsideThePass_LeavesTheSameRowsWhenThePassOpenedNone holds the
// filter the budget gates read through: with no starts this pass every row
// stays, and with starts only the pass's own Instances leave.
func TestRowsOutsideThePass_LeavesTheSameRowsWhenThePassOpenedNone(t *testing.T) {
	t.Parallel()
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
	rows := ir.Status.InstanceStatuses
	if got := (GateContext{}).rowsOutsideThePass(rows); len(got) != len(rows) {
		t.Fatalf("rows outside an empty pass = %d, want %d", len(got), len(rows))
	}
	var got []int32
	for _, row := range (GateContext{InFlightInstances: []int32{0, 2}}).rowsOutsideThePass(rows) {
		got = append(got, row.Index)
	}
	if !slices.Equal(got, []int32{1, 3}) {
		t.Fatalf("rows outside the pass = %v, want [1 3]", got)
	}
}
