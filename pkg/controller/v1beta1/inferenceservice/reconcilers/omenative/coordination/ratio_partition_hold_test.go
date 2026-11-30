package coordination

import (
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestEvaluateUpdateGate_TheLockstepHoldNamesAPeerPartitionThatRestsIt(t *testing.T) {
	t.Parallel()
	engine := partitionedRatioEngine(10, 10)
	allowed, gate, reason := decoderStartAtPartition(t, engine, 7)
	if allowed || gate != v1beta1.RolloutHoldGateRatio {
		t.Fatalf("the decoder's eighth start must hold under the ratio gate = (%v, %q, %q)", allowed, gate, reason)
	}
	for _, want := range []string{
		"in-place update would outpace peer new-revision rollout past tolerance",
		"The engine partition of 10 keeps 10 of 20 instances on the old version.",
		"Lower that partition to let more engine instances update.",
	} {
		if !strings.Contains(reason, want) {
			t.Errorf("the hold must name the partition that rests the peer (want %q): %s", want, reason)
		}
	}
}

func partitionedRatioEngine(updated int, partition int32) *v1beta1.InferenceReplica {
	engine := rolledRatioIR(v1beta1.EngineComponent, v1beta1.UpdateStrategyInPlaceIfPossible, 20, 2, updated, -1)
	engine.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: ptr.To(partition)}
	for i := range engine.Status.InstanceStatuses {
		engine.Status.InstanceStatuses[i].Phase = v1beta1.OMENativeInstanceReady
	}
	return engine
}

func decoderStartAtPartition(t *testing.T, engine *v1beta1.InferenceReplica, updated int) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	decoder := rolledRatioIR(dec, v1beta1.UpdateStrategyInPlaceIfPossible, 10, 1, updated, -1)
	isvc := ratioPairingISVC(20, map[v1beta1.ComponentType]int32{eng: 20, dec: 10}, "pair-v2")
	return askStart(t, isvc, append(allPairV2CRs(), engine, decoder), dec, workloadtypes.UpdateStrategyInPlaceIfPossible)
}

func TestEvaluateUpdateGate_AnEngineCanFinishWithoutAPartitionEdit(t *testing.T) {
	t.Parallel()
	engine := partitionedRatioEngine(9, 10)
	row := &engine.Status.InstanceStatuses[9]
	row.Phase = v1beta1.OMENativeInstanceUpdating
	row.TargetRevision = engine.Status.UpdateRevision
	row.Operation = &v1beta1.InstanceOperation{
		Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepInPlace, TargetRevision: row.TargetRevision,
	}
	allowed, gate, reason := decoderStartAtPartition(t, engine, 6)
	if allowed || gate != v1beta1.RolloutHoldGateRatio || strings.Contains(reason, "partition") {
		t.Errorf("decoder 7 must wait for the tenth engine update to finish: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	if allowed, gate, reason := decoderStartAtPartition(t, partitionedRatioEngine(10, 10), 6); !allowed {
		t.Errorf("decoder 7 must start once the tenth engine has updated: gate=%q reason=%q", gate, reason)
	}
}

func TestEvaluateUpdateGate_WaitsForTheLastEngineAfterAScaleUp(t *testing.T) {
	t.Parallel()
	engine := partitionedRatioEngine(9, 11)
	engine.Status.InstanceStatuses = engine.Status.InstanceStatuses[:19]
	engine.Status.Replicas, engine.Status.ReadyReplicas, engine.Status.ServingReplicas = 19, 19, 19
	allowed, gate, reason := decoderStartAtPartition(t, engine, 6)
	if allowed || gate != v1beta1.RolloutHoldGateRatio || strings.Contains(reason, "partition") {
		t.Errorf("19 observed engines cannot show 11 kept on the old version beside 9 updated: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	if allowed, gate, reason := decoderStartAtPartition(t, partitionedRatioEngine(10, 11), 6); !allowed {
		t.Errorf("the twentieth engine on the new version must allow decoder 7: gate=%q reason=%q", gate, reason)
	}
}

func TestLockstepHold_NamesAPeerRestingAtItsPartition(t *testing.T) {
	t.Parallel()
	eng, dec, rtr := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	pacing := v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: ptr.To(int32(20))}
	rested := RatioState{
		Original:  map[v1beta1.ComponentType]int32{eng: 20, dec: 10},
		NewPods:   map[v1beta1.ComponentType]int32{eng: 10, dec: 7},
		Serving:   map[v1beta1.ComponentType]int32{eng: 20, dec: 10},
		Partition: map[v1beta1.ComponentType]int32{eng: 10},
	}
	want := "The engine partition of 10 keeps 10 of 20 instances on the old version. Lower that partition to let more engine instances update."
	if held, reason := LockstepHold(pacing, rested, dec); !held || !strings.HasSuffix(reason, want) {
		t.Fatalf("the decoder at 7 of 10 beside engines rested at 10 of 20 must hold on the named partition: held=%v reason=%q", held, reason)
	}
	for _, delta := range []int32{+1, -1} {
		d := EvaluateSurge(pacing, rested, dec, delta)
		if d.AllowedSurgeDelta != 0 || !strings.Contains(d.Reason, "outpace") || !strings.HasSuffix(d.Reason, want) {
			t.Fatalf("delta %+d: the surge and drain signs must name the rested peer too: %+v", delta, d)
		}
	}
	// No partition in the state: the generic reason stands word for word.
	bare := rested
	bare.Partition = nil
	if held, reason := LockstepHold(pacing, bare, dec); !held || reason != "in-place update would outpace peer new-revision rollout past tolerance" {
		t.Fatalf("with no partition read the generic reason must stand: held=%v reason=%q", held, reason)
	}
	// A partitioned peer still moving its share paces without being named:
	// the hold releases on its own when the peer lands.
	moving := RatioState{
		Original:  map[v1beta1.ComponentType]int32{eng: 20, dec: 10},
		NewPods:   map[v1beta1.ComponentType]int32{eng: 5, dec: 7},
		Serving:   map[v1beta1.ComponentType]int32{eng: 20, dec: 10},
		Partition: map[v1beta1.ComponentType]int32{eng: 10},
	}
	if held, reason := LockstepHold(pacing, moving, dec); !held || reason != "in-place update would outpace peer new-revision rollout past tolerance" {
		t.Fatalf("a partitioned peer at 5 of 20 still moves, so the generic reason must stand: held=%v reason=%q", held, reason)
	}
	// A router at 0 of 4 still rolling beside the rested engines paces the
	// decoder too, so the hold names both waits and promises no release.
	mixed := RatioState{
		Original:  map[v1beta1.ComponentType]int32{eng: 20, dec: 10, rtr: 4},
		NewPods:   map[v1beta1.ComponentType]int32{eng: 10, dec: 7, rtr: 0},
		Serving:   map[v1beta1.ComponentType]int32{eng: 20, dec: 10, rtr: 4},
		Partition: map[v1beta1.ComponentType]int32{eng: 10},
	}
	held, reason := LockstepHold(pacing, mixed, dec)
	wantMixed := "in-place update would outpace peer new-revision rollout past tolerance. " + want +
		" This start also needs more router instances on the new version."
	if !held || reason != wantMixed {
		t.Fatalf("decoder 8 must wait for both the engines and routers. Got held=%v and reason %q, want %q.", held, reason, wantMixed)
	}
}

func TestLockstepHold_NamesEachPartitionWithItsOwnCount(t *testing.T) {
	t.Parallel()
	eng, dec, rtr := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	pacing := v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: ptr.To(int32(20))}
	state := RatioState{
		Original:  map[v1beta1.ComponentType]int32{eng: 20, dec: 10, rtr: 4},
		NewPods:   map[v1beta1.ComponentType]int32{eng: 10, dec: 7, rtr: 1},
		Partition: map[v1beta1.ComponentType]int32{eng: 10, rtr: 4},
	}
	held, reason := LockstepHold(pacing, state, dec)
	engineAt := strings.Index(reason, "The engine partition of 10 keeps 10 of 20")
	routerAt := strings.Index(reason, "The router partition of 4 keeps 3 of 4")
	if !held || engineAt < 0 || routerAt <= engineAt {
		t.Fatalf("both partitions must name their counts in order: held=%v reason=%q", held, reason)
	}
}
