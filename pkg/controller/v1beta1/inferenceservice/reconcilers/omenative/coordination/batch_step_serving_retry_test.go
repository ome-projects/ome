package coordination

import (
	"context"
	"strings"
	"testing"

	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func startDuringProtocolChange(t *testing.T, side v1beta1.ComponentType, engine, decoder *v1beta1.InferenceReplica, extra ...client.Object) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	members := map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent:  {desired: *engine.Spec.Replicas},
		v1beta1.DecoderComponent: {desired: *decoder.Spec.Replicas},
	}
	service := batchService(batchGroupFixture{blueGreen: true, tolerance: ptr.To(int32(5))}, members)
	service.Spec.Rollout.PairingProtocol = ptr.To("pair-v2")
	objects := append([]client.Object{}, extra...)
	for _, ir := range []*v1beta1.InferenceReplica{engine, decoder} {
		comp := ir.Spec.Component
		ir.Spec.PairingProtocol = ptr.To("pair-v2")
		objects = append(objects, ir, pairingCR(service.Namespace, service.Name, comp, "old", "pair-v1"), forwardTarget(service, comp))
	}
	reads := fakeclient.New(t, fakeclient.WithObjects(objects...))
	return EvaluateInstanceUpdateGate(context.Background(), reads, service, side, ptr.To(int32(0)), batchRevision(side, "old"),
		forwardTarget(service, side), nil, keepRatio(5), workloadtypes.UpdateStrategySurgeThenDrain, 0, 0, nil)
}

func TestFailedDecoderKeepsItsServingPodDuringAProtocolChange(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	side := batchMemberFixture{desired: 2, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1"}
	engine := batchReplica(eng, side)
	if ok, gate, reason := startDuringProtocolChange(t, dec, engine, batchReplica(dec, side)); !ok {
		t.Fatalf("first decoder could not start: %s %s", gate, reason)
	}
	side.desired, side.failedSurge, side.backoff = 1, 1, 1
	decoder := batchReplica(dec, side)
	decoder.Status.InstanceStatuses[0].PodCount = 1
	if ok, gate, reason := startDuringProtocolChange(t, dec, engine, decoder); ok || gate != v1beta1.RolloutHoldGatePairing ||
		!strings.Contains(reason, "would leave no pairable serving") {
		t.Fatalf("decoder retry with its old pod needed: allowed=%t gate=%q reason=%q", ok, gate, reason)
	}
	if ok, gate, reason := startDuringProtocolChange(t, eng, engine, decoder); !ok {
		t.Errorf("the prefill must start to give the decoder a partner: %s %s", gate, reason)
	}
	engine = batchReplica(eng, batchMemberFixture{desired: 2, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1", surging: 1})
	engine.Status.InstanceStatuses[0].ServingPodCount = 2
	if ok, gate, reason := startDuringProtocolChange(t, dec, engine, decoder); !ok {
		t.Errorf("decoder retry after the prefill replacement serves: %s %s", gate, reason)
	}
}

func TestPrefillWaitsWhenTheFailedDecoderServesNothing(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	engine := batchReplica(eng, batchMemberFixture{desired: 2, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1"})
	side := batchMemberFixture{desired: 6, strategy: v1beta1.UpdateStrategyRecreatePod, step: "1", stopped: 1}
	if ok, gate, reason := startDuringProtocolChange(t, eng, engine, batchReplica(dec, side)); ok || gate != v1beta1.RolloutHoldGateRatio ||
		!strings.Contains(reason, "0 of 1 serving") {
		t.Fatalf("prefill before the decoder tries again: allowed=%t gate=%q reason=%q", ok, gate, reason)
	}
	side.held = 3
	if ok, gate, reason := startDuringProtocolChange(t, eng, engine, batchReplica(dec, side)); ok || gate != v1beta1.RolloutHoldGateHeld ||
		!strings.Contains(reason, "Deploy a corrected revision") {
		t.Fatalf("prefill while the decoder needs a release: allowed=%t gate=%q reason=%q", ok, gate, reason)
	}
}

func TestPrefillWaitsForReleaseOfAFailedServingDecoder(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	engine := batchReplica(eng, batchMemberFixture{desired: 2, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1"})
	side := batchMemberFixture{desired: 1, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1", failedSurge: 1, held: 3}
	if ok, gate, reason := startDuringProtocolChange(t, eng, engine, batchReplica(dec, side)); ok || gate != v1beta1.RolloutHoldGateHeld ||
		!strings.Contains(reason, "Deploy a corrected revision") {
		t.Fatalf("prefill before the decoder release: allowed=%t gate=%q reason=%q", ok, gate, reason)
	}
	side.held = 0
	if ok, gate, reason := startDuringProtocolChange(t, eng, engine, batchReplica(dec, side)); !ok {
		t.Errorf("prefill after the operator released the decoder: %s %s", gate, reason)
	}
}

// A serving decoder replacement can need a new prefill even when a different
// decoder has failed. The replacement can belong to an earlier update.
func TestPrefillCanPairWithAnOpenDecoderReplacementBesideAFailure(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	engine := batchReplica(eng, batchMemberFixture{desired: 2, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1"})
	side := batchMemberFixture{desired: 3, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1", surging: 1, failed: 1, backoff: 1}
	for _, version := range []string{"target", "intermediate"} {
		t.Run(version, func(t *testing.T) {
			decoder := batchReplica(dec, side)
			row := &decoder.Status.InstanceStatuses[0]
			row.ServingPodCount = 2
			row.TargetRevision = batchRevision(dec, version)
			row.Operation.TargetRevision = row.TargetRevision
			intermediate := pairingCR(batchNamespace, batchServiceName, dec, "intermediate", "pair-v2")
			if ok, gate, reason := startDuringProtocolChange(t, eng, engine, decoder, intermediate); !ok {
				t.Errorf("prefill must pair with the serving decoder replacement: %s %s", gate, reason)
			}
		})
	}
}
