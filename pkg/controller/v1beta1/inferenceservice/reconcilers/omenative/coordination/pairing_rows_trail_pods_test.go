package coordination

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Six prefill instances and two decode instances are returning to pair-v1.
// On each side instance 0 serves pair-v2. The caller supplies the prefill
// status and pods that may disagree about which protocol is serving.
func takenBackFleet(strategy v1beta1.UpdateStrategyType, spare int, width int32, edit func(rows []v1beta1.OMENativeInstanceStatus), pods ...client.Object) []client.Object {
	side := func(comp v1beta1.ComponentType, strategy v1beta1.UpdateStrategyType, spare int, hashes ...string) *v1beta1.InferenceReplica {
		rows := make([]v1beta1.OMENativeInstanceStatus, 0, len(hashes))
		for i, hash := range hashes {
			row := settledRow("llama", comp, i, hash)
			row.PodCount, row.ReadyPodCount, row.ServingPodCount = width, width, width
			rows = append(rows, row)
		}
		ir := sizedPairingIR("prod", "llama", comp, rows, strategy, len(hashes), spare)
		if width > 1 {
			ir.Spec.Runners = []v1beta1.Runner{{Name: workloadtypes.RunnerLeader, Size: 1}, {Name: workloadtypes.RunnerWorker, Size: width - 1}}
		}
		return ir
	}
	prefill := side(v1beta1.EngineComponent, strategy, spare, "v2", "v1", "v1", "v1", "v1", "v1")
	edit(prefill.Status.InstanceStatuses)
	objs := append(threeCohortCRs("pair-v1"), prefill, side(v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 1, "v2", "v1"))
	return append(objs, pods...)
}

// Only the leader of a gang receives requests on behalf of its workers.
func prefillPods(index int, proto string, ready bool, width int32) []client.Object {
	if width > 1 {
		return gangPodSet(v1beta1.EngineComponent, index, proto, ready, width)
	}
	return []client.Object{drainPod("llama", v1beta1.EngineComponent, fmt.Sprintf("llama-engine-%d-default-0", index), "default", proto, ready)}
}

// During a rebuild or patch, the row records the starting revision until the operation ends.
func prefillRowUnder(index int, running, target string, op v1beta1.InstanceOperationType, step string, serving int32) v1beta1.OMENativeInstanceStatus {
	row := surgingRow("llama", v1beta1.EngineComponent, index, running, target, step, serving)
	row.Operation.Type = op
	return row
}

// Rebuilding the only pair-v2 decoder must leave enough prefill instances with a partner.
func TestCheckPairing_AStartIsAlsoAnsweredOverThePodsOfARowThatTrailsThem(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v1")
	dec := v1beta1.DecoderComponent
	// The hold names both the predicted count and the required minimum.
	oneShort := func(reason string, spare int) bool {
		return strings.Contains(reason, fmt.Sprintf("would leave the engine with %d pairable serving Instance(s)", 5-spare)) &&
			strings.Contains(reason, fmt.Sprintf(" of %d (desired 6 minus maxUnavailable %d)", 6-spare, spare))
	}
	rebuild := func(width int32) v1beta1.OMENativeInstanceStatus {
		return prefillRowUnder(1, "v1", "v2", v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepDrain, width)
	}
	for _, tc := range []struct {
		name       string
		strategy   v1beta1.UpdateStrategyType
		spare      int
		index      int
		row        func(width int32) v1beta1.OMENativeInstanceStatus
		proto      string
		ready      bool
		singlePods bool
		held       bool
	}{
		{name: "a rebuild whose new pod serves before its row is promoted", strategy: v1beta1.UpdateStrategyRecreatePod, spare: 1,
			index: 1, row: rebuild, proto: "pair-v2", ready: true, held: true},
		{name: "the same rebuild while its old pod still serves", strategy: v1beta1.UpdateStrategyRecreatePod, spare: 1,
			index: 1, row: rebuild, proto: "pair-v1", ready: true},
		{name: "the same rebuild with no pod in rotation", strategy: v1beta1.UpdateStrategyRecreatePod, spare: 1,
			index: 1, row: rebuild, proto: "pair-v2", held: true},
		{name: "an in-place patch whose pod serves the next protocol before its row is promoted", strategy: v1beta1.UpdateStrategyInPlaceIfPossible, spare: 1,
			index: 1, row: func(width int32) v1beta1.OMENativeInstanceStatus {
				return prefillRowUnder(1, "v1", "v2", v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepInPlace, width)
			}, proto: "pair-v2", ready: true, singlePods: true, held: true},
		{name: "a promoted row that does not count its pod yet", strategy: v1beta1.UpdateStrategySurgeThenDrain,
			index: 0, row: func(int32) v1beta1.OMENativeInstanceStatus {
				row := settledRow("llama", v1beta1.EngineComponent, 0, "v2")
				row.ServingPodCount = 0
				return row
			}, proto: "pair-v2", ready: true, held: true},
		{name: "a repair whose rebuilt pod its row does not count yet", strategy: v1beta1.UpdateStrategySurgeThenDrain,
			index: 0, row: func(int32) v1beta1.OMENativeInstanceStatus {
				return prefillRowUnder(0, "v2", "v2", v1beta1.InstanceOperationRestart, workloadtypes.RestartStepDrain, 0)
			}, proto: "pair-v2", ready: true, held: true},
	} {
		for _, width := range []int32{1, 4} {
			if tc.singlePods && width > 1 {
				continue
			}
			t.Run(fmt.Sprintf("%s, %d pod(s) an Instance", tc.name, width), func(t *testing.T) {
				objs := takenBackFleet(tc.strategy, tc.spare, width, func(rows []v1beta1.OMENativeInstanceStatus) {
					rows[tc.index] = tc.row(width)
				}, prefillPods(tc.index, tc.proto, tc.ready, width)...)
				allowed, reason := pairingGate(t, isvc, dec, objs...).CheckPairing("llama-decoder-v2", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
				if !tc.held {
					if !allowed {
						t.Fatalf("the prefill side keeps its minimum without the pair-v2 decode Instance, so its rebuild may start: %s", reason)
					}
					return
				}
				if allowed || !oneShort(reason, tc.spare) {
					t.Fatalf("the rebuild of the only pair-v2 decode Instance must wait: it leaves %d prefill Instance(s) a partner where %d must keep one: allowed=%v reason=%q", 5-tc.spare, 6-tc.spare, allowed, reason)
				}
				if ok, gate, why := askStack(t, isvc, objs, dec, "v2"); ok || gate != v1beta1.RolloutHoldGatePairing {
					t.Errorf("the whole gate stack must hold the same start under the Pairing gate: allowed=%v gate=%s reason=%q", ok, gate, why)
				}
			})
		}
	}
}

// The last pair-v1 decoder waits for status to confirm the serving pair-v2 prefill pod.
func TestCheckPairing_AStartTheRowsHoldWaitsThoughThePodsWouldAdmitIt(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v2")
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	fleet := func(counted int32) []client.Object {
		late := settledRow("llama", eng, 0, "target")
		late.ServingPodCount = counted
		return append(threeCohortCRs("pair-v2"),
			sizedPairingIR("prod", "llama", eng, []v1beta1.OMENativeInstanceStatus{late, settledRow("llama", eng, 1, "v1")}, v1beta1.UpdateStrategyRecreatePod, 2, 1),
			sizedPairingIR("prod", "llama", dec, []v1beta1.OMENativeInstanceStatus{settledRow("llama", dec, 0, "target"), settledRow("llama", dec, 1, "v1")}, v1beta1.UpdateStrategyRecreatePod, 2, 1),
			drainPod("llama", eng, "llama-engine-0-default-0", "default", "pair-v2", true),
			drainPod("llama", eng, "llama-engine-1-default-0", "default", "pair-v1", true),
		)
	}
	allowed, reason := pairingGate(t, isvc, dec, fleet(0)...).CheckPairing("llama-decoder-v1", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if allowed || !strings.Contains(reason, "would leave no pairable serving engine+decoder pair") {
		t.Fatalf("the rows show no prefill Instance on pair-v2 yet, so the last pair-v1 decode Instance must wait for the count: allowed=%v reason=%q", allowed, reason)
	}
	if allowed, reason := pairingGate(t, isvc, dec, fleet(1)...).CheckPairing("llama-decoder-v1", workloadtypes.UpdateStrategyRecreatePod, 0, 0); !allowed {
		t.Fatalf("once the row counts its pod both sides keep a pair on pair-v2, so the rebuild may start: %s", reason)
	}
}

// Status alone cannot confirm a partner while the prefill pod list is unavailable.
func TestCheckPairing_APodListThatFailsHoldsAStartOverARowThatTrailsItsPods(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v1")
	dec := v1beta1.DecoderComponent
	objs := takenBackFleet(v1beta1.UpdateStrategyRecreatePod, 1, 1, func(rows []v1beta1.OMENativeInstanceStatus) {
		rows[1] = prefillRowUnder(1, "v1", "v2", v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepDrain, 1)
	}, prefillPods(1, "pair-v2", true, 1)...)
	gate := ResolveGateContextWithDefaults(context.Background(), podListsFail{fakeclient.New(t, fakeclient.WithObjects(objs...))}, isvc, dec, GroupDefaults{})
	gate.TargetRevision = forwardTarget(isvc, dec)
	if allowed, reason := gate.CheckPairing("llama-decoder-v2", workloadtypes.UpdateStrategyRecreatePod, 0, 0); allowed || !strings.Contains(reason, "cannot list engine pods, failing closed") {
		t.Fatalf("a pod list that fails must hold the start: allowed=%v reason=%q", allowed, reason)
	}
}
