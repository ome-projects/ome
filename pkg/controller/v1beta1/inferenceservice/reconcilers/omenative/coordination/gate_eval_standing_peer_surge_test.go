package coordination

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Fifteen engines serve beside five decoders. At 20 percent tolerance,
// three engine replacements can serve beside their sources at once.
func TestEvaluateUpdateGate_StandingPeerCapsEngineSurgeAtTheBand(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	surge := workloadtypes.UpdateStrategySurgeThenDrain

	t.Run("three open surges admit no fourth", func(t *testing.T) {
		t.Parallel()
		isvc, c := standingPeerFiveDecoderPicture(t, batchMemberFixture{desired: 15, strategy: v1beta1.UpdateStrategySurgeThenDrain, surging: 3})
		allowed, gate, reason := batchGate(t, isvc, c, eng, surge, 0)
		if allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "3 replacements open") {
			t.Fatalf("allowed=%v gate=%s reason=%q; want a Ratio hold: 15 serving plus 3 open plus this start is 19 past the band top of 18", allowed, gate, reason)
		}
	})

	t.Run("two open surges admit one more", func(t *testing.T) {
		t.Parallel()
		isvc, c := standingPeerFiveDecoderPicture(t, batchMemberFixture{desired: 15, strategy: v1beta1.UpdateStrategySurgeThenDrain, surging: 2})
		allowed, gate, reason := batchGate(t, isvc, c, eng, surge, 0)
		if !allowed {
			t.Fatalf("the third concurrent surge must be admitted; got gate=%s reason=%q", gate, reason)
		}
	})

	t.Run("one pass admits three starts, not four", func(t *testing.T) {
		t.Parallel()
		isvc, c := standingPeerFiveDecoderPicture(t, batchMemberFixture{desired: 15, strategy: v1beta1.UpdateStrategySurgeThenDrain})
		for _, inFlight := range []int32{0, 1, 2} {
			allowed, gate, reason := batchGate(t, isvc, c, eng, surge, inFlight)
			if !allowed {
				t.Fatalf("start %d of the pass must be admitted; got gate=%s reason=%q", inFlight+1, gate, reason)
			}
		}
		allowed, gate, reason := batchGate(t, isvc, c, eng, surge, 3)
		if allowed || gate != v1beta1.RolloutHoldGateRatio {
			t.Fatalf("allowed=%v gate=%s reason=%q; want a Ratio hold on the fourth start of the pass", allowed, gate, reason)
		}
	})

	t.Run("a peer the run moves is paced by its batches, not the band", func(t *testing.T) {
		t.Parallel()
		dec := v1beta1.DecoderComponent
		members := map[v1beta1.ComponentType]batchMemberFixture{
			eng: {desired: 15, strategy: v1beta1.UpdateStrategySurgeThenDrain, surging: 3},
			dec: {desired: 5, strategy: v1beta1.UpdateStrategySurgeThenDrain},
		}
		group := batchGroupFixture{maxUnavailable: "3", tolerance: ptr.To(int32(20))}
		isvc := batchService(group, members)
		// The run moves the decoder too: its record names the target.
		// Its rows stand untouched, so the batch step paces the pair.
		allowed, gate, reason := batchGate(t, isvc, batchClient(t, members), eng, surge, 0)
		if !allowed {
			t.Fatalf("with the peer stepping the batch step paces the pair; got gate=%s reason=%q", gate, reason)
		}
	})

	t.Run("the pass's own surge counts once in the band", func(t *testing.T) {
		t.Parallel()
		// Two open surges with the second opened by this pass: the row
		// and the pass's counter name the same start, so the band reads
		// two committed, projects 18, and admits the third start.
		isvc, c := standingPeerFiveDecoderPicture(t, batchMemberFixture{desired: 15, strategy: v1beta1.UpdateStrategySurgeThenDrain, surging: 2})
		inFlight := workloadtypes.InFlightStarts{Surge: 1, Instances: []int32{1}}
		allowed, gate, reason := EvaluateUpdateGateForPass(context.Background(), c, isvc, eng, "",
			forwardTarget(isvc, eng), nil, GroupDefaults{}, surge, inFlight, nil)
		if !allowed {
			t.Fatalf("the third start must be admitted; got gate=%s reason=%q", gate, reason)
		}
	})
}

// Only the engine image changes. All five decoders keep serving their current version.
func standingPeerFiveDecoderPicture(t *testing.T, engine batchMemberFixture) (*v1beta1.InferenceService, client.Client) {
	t.Helper()
	return standingPeerPicture(t, engine, 5)
}

// standingPeerPicture is the standing-peer group with the decoder count set
// by the caller.
func standingPeerPicture(t *testing.T, engine batchMemberFixture, decoderDesired int32) (*v1beta1.InferenceService, client.Client) {
	t.Helper()
	dec := v1beta1.DecoderComponent
	members := map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent: engine,
		dec:                     {desired: decoderDesired, strategy: v1beta1.UpdateStrategySurgeThenDrain},
	}
	group := batchGroupFixture{maxUnavailable: "3", tolerance: ptr.To(int32(20))}
	isvc := batchService(group, members)
	for i := range isvc.Status.Rollout.ActiveRun.TargetRevisions {
		if recorded := &isvc.Status.Rollout.ActiveRun.TargetRevisions[i]; recorded.Component == dec {
			recorded.Revision, recorded.StableRevision = "old", "old"
		}
	}
	var objs []client.Object
	for comp, m := range members {
		ir := batchReplica(comp, m)
		if comp == dec {
			ir.Status.UpdateRevision = ir.Status.CurrentRevision
			ir.Status.UpdatedReplicas = m.desired
			ir.Status.UpdatedReadyReplicas = m.desired
		}
		objs = append(objs, ir)
	}
	return isvc, fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(objs...).Build()
}

// With four engines and four decoders, one replacement can raise the ratio
// to 1.25, above the group's 1.20 limit. OME admits that first replacement
// so the rollout can proceed, then holds a second while the first is open.
func TestEvaluateUpdateGate_StandingPeerAdmitsTheFirstLoneSurgeAndHoldsTheSecond(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	surge := workloadtypes.UpdateStrategySurgeThenDrain

	t.Run("the first start beside a standing peer is admitted", func(t *testing.T) {
		t.Parallel()
		isvc, c := standingPeerPicture(t, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategySurgeThenDrain}, 4)
		allowed, gate, reason := batchGate(t, isvc, c, eng, surge, 0)
		if !allowed {
			t.Fatalf("the first lone start must be admitted; got gate=%s reason=%q", gate, reason)
		}
	})

	t.Run("a second start waits on the stacked transient", func(t *testing.T) {
		t.Parallel()
		isvc, c := standingPeerPicture(t, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategySurgeThenDrain}, 4)
		allowed, gate, reason := batchGate(t, isvc, c, eng, surge, 1)
		if allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "1 replacement open") {
			t.Fatalf("allowed=%v gate=%s reason=%q; want a Ratio hold: 4 serving plus 1 open plus this start is 6 engines beside 4 decoders at 20 percent tolerance", allowed, gate, reason)
		}
	})
}

func TestEvaluateUpdateGate_TwoUpdatedSidesFinishAtTheirPartitions(t *testing.T) {
	t.Parallel()
	for _, strategy := range []v1beta1.UpdateStrategyType{v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyRecreatePod} {
		t.Run(string(strategy), func(t *testing.T) {
			engine, decoder := partitionedEightEight(strategy)
			engine.partition = 4
			group := batchGroupFixture{maxUnavailable: "1", tolerance: ptr.To(int32(20))}
			rounds, stalled := driveBatchRoll(t, group, engine, decoder, workloadtypes.UpdateStrategyType(strategy), GroupDefaults{})
			if stalled || rounds[len(rounds)-1] != (rollPicture{engine: 4, decoder: 8}) {
				t.Fatalf("four engines and all eight decoders must update: %s", pictures(rounds))
			}
		})
	}
}

func TestEvaluateUpdateGate_AChangingRouterKeepsTheEngineDecoderLimit(t *testing.T) {
	t.Parallel()
	eng, dec, router := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng:    {desired: 15, strategy: surge, surging: 3},
		dec:    {desired: 5, strategy: surge},
		router: {desired: 5, strategy: surge},
	}
	group := batchGroupFixture{components: []v1beta1.ComponentType{eng, dec, router}, tolerance: ptr.To(int32(20))}
	isvc := batchService(group, members)
	for i := range isvc.Status.Rollout.ActiveRun.TargetRevisions {
		target := &isvc.Status.Rollout.ActiveRun.TargetRevisions[i]
		if target.Component == dec {
			target.Revision = target.StableRevision
		}
	}
	decoder := batchReplica(dec, members[dec])
	decoder.Status.UpdateRevision = decoder.Status.CurrentRevision
	decoder.Status.UpdatedReplicas, decoder.Status.UpdatedReadyReplicas = 5, 5
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(
		batchReplica(eng, members[eng]), decoder, batchReplica(router, members[router])).Build()
	allowed, gate, why := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
	if allowed || gate != v1beta1.RolloutHoldGateRatio {
		t.Fatalf("19 engines would serve beside 5 decoders: allowed=%v gate=%q reason=%q", allowed, gate, why)
	}
}

func TestEvaluateUpdateGate_AcceptedDecoderReturnKeepsBatchPacing(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 15, strategy: surge, surging: 3},
		dec: {desired: 5, strategy: surge, promoted: 4, surging: 1},
	}
	isvc := batchService(batchGroupFixture{tolerance: ptr.To(int32(20))}, members)
	for i := range isvc.Status.Rollout.ActiveRun.TargetRevisions {
		target := &isvc.Status.Rollout.ActiveRun.TargetRevisions[i]
		if target.Component == dec {
			target.StableRevision = target.Revision
		}
	}
	decoder := batchReplica(dec, members[dec])
	decoder.Status.CurrentRevision = decoder.Status.UpdateRevision
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(batchReplica(eng, members[eng]), decoder).Build()
	allowed, gate, why := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
	if !allowed {
		t.Fatalf("the fifth decoder still has an accepted return to its stable version: gate=%q reason=%q", gate, why)
	}
}

func TestEvaluateUpdateGate_EngineSurgeAfterDecodersReturn(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 10, strategy: surge, surge: "2", promoted: 4, surging: 1},
		dec: {desired: 2, strategy: v1beta1.UpdateStrategyRecreatePod, step: "1", promoted: 2},
	}
	engine, decoder := batchReplica(eng, members[eng]), batchReplica(dec, members[dec])
	engine.Status.CurrentRevision = engine.Status.UpdateRevision
	decoder.Status.CurrentRevision = decoder.Status.UpdateRevision
	replicas := testClient(engine, decoder)
	group := batchGroupFixture{maxSurge: "2", tolerance: ptr.To(int32(5))}
	for _, tc := range []struct {
		name           string
		previousTarget string
		alreadyThere   *int32
		olderRun       bool
		wantGate       v1beta1.RolloutHoldGate
	}{
		{"both decoders returned", "old", ptr.To(int32(0)), false, ""},
		{"the return has no saved start count", "old", nil, false, ""},
		{"only the engines changed version", "target", ptr.To(int32(2)), false, v1beta1.RolloutHoldGateRatio},
		{"both decoders were already back", "old", ptr.To(int32(2)), false, v1beta1.RolloutHoldGateRatio},
		{"a decoder was added on the same version", "target", ptr.To(int32(1)), false, v1beta1.RolloutHoldGateRatio},
		{"the decoder change belongs to an earlier rollout", "old", nil, true, v1beta1.RolloutHoldGateRatio},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := batchService(group, members)
			active := svc.Status.Rollout.ActiveRun
			active.TargetRevisions = []v1beta1.RolloutRunTarget{
				{Component: eng, Revision: "target", StableRevision: "target", StartsBeforeRun: ptr.To(int32(4))},
				{Component: dec, Revision: "target", StableRevision: "target", StartsBeforeRun: tc.alreadyThere},
			}
			closed := active.OpenedAt
			if tc.olderRun {
				closed = metav1.NewTime(closed.Add(-time.Hour))
			}
			svc.Status.Rollout.LastRun = &v1beta1.RolloutRunRecord{
				Outcome: v1beta1.RolloutRunSuperseded, ClosedAt: &closed,
				TargetRevisions: []v1beta1.RolloutRunTarget{
					{Component: eng, Revision: "old", StableRevision: "target"},
					{Component: dec, Revision: tc.previousTarget, StableRevision: "target"},
				},
			}
			allowed, gate, why := batchGate(t, svc, replicas, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
			if allowed != (tc.wantGate == "") || gate != tc.wantGate {
				t.Fatalf("one of two engine replacements is open: allowed=%v, gate=%q, reason=%q, want gate %q", allowed, gate, why, tc.wantGate)
			}
		})
	}
}

func TestEvaluateUpdateGate_EngineCountsDecodersDuringScaleUp(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	for _, tc := range []struct {
		name    string
		decoder batchMemberFixture
		allow   bool
	}{
		{"five rows before the sixth is created", batchMemberFixture{desired: 5, promoted: 5}, false},
		{"the sixth is starting on the same version", batchMemberFixture{desired: 6, promoted: 5, creating: 1}, false},
		{"all six serve on the same version", batchMemberFixture{desired: 6, promoted: 6}, true},
		{"the sixth still needs to return to this version", batchMemberFixture{desired: 6, promoted: 5}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.decoder.strategy = surge
			members := map[v1beta1.ComponentType]batchMemberFixture{
				eng: {desired: 15, strategy: surge, surging: 2}, dec: tc.decoder,
			}
			isvc := batchService(batchGroupFixture{tolerance: int32Ptr(20)}, members)
			decoder := batchReplica(dec, tc.decoder)
			decoder.Spec.Replicas = int32Ptr(6)
			decoder.Status.CurrentRevision = decoder.Status.UpdateRevision
			isvc.Status.RolloutCoordination.Groups[0].ObservedRatio.Original[dec] = 6
			for i := range isvc.Status.Rollout.ActiveRun.TargetRevisions {
				target := &isvc.Status.Rollout.ActiveRun.TargetRevisions[i]
				if target.Component == dec {
					target.StableRevision = target.Revision
				}
			}
			c := testClient(batchReplica(eng, members[eng]), decoder)
			allowed, gate, why := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
			if allowed != tc.allow || (!allowed && (gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(why, "2 replacements open"))) {
				t.Fatalf("third engine replacement allowed=%v, gate=%s, reason=%q", allowed, gate, why)
			}
		})
	}
}

func TestEvaluateUpdateGate_DecoderFinishesItsAcceptedVersion(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	engine := batchMemberFixture{desired: 15, strategy: surge, surging: 3}
	isvc, _ := standingPeerFiveDecoderPicture(t, engine)
	decoder := batchReplica(dec, batchMemberFixture{desired: 5, strategy: surge, surging: 1})
	// All five still run the service's version. One already started moving to another version.
	decoder.Status.UpdateRevision = decoder.Status.CurrentRevision
	decoder.Status.UpdatedReplicas = 4
	decoder.Status.UpdatedReadyReplicas = 4
	c := testClient(batchReplica(eng, engine), decoder)
	allowed, gate, why := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
	if !allowed {
		t.Fatalf("one decoder still has a version change to finish: gate=%s, reason=%q", gate, why)
	}
}

// Two routers roll beside four engines and four decoders that keep their
// version. OME admits the first router replacement so the rollout can
// proceed, then holds a second while the first is open.
func TestEvaluateUpdateGate_StandingPeerAdmitsTheFirstRouterSurgeAndHoldsTheSecond(t *testing.T) {
	t.Parallel()
	router := v1beta1.RouterComponent
	surge := workloadtypes.UpdateStrategySurgeThenDrain

	t.Run("the first start beside standing peers is admitted", func(t *testing.T) {
		t.Parallel()
		isvc, c := standingRouterPicture(t)
		allowed, gate, reason := batchGate(t, isvc, c, router, surge, 0)
		if !allowed {
			t.Fatalf("the first lone start must be admitted; got gate=%s reason=%q", gate, reason)
		}
	})

	t.Run("a second start waits on the stacked transient", func(t *testing.T) {
		t.Parallel()
		isvc, c := standingRouterPicture(t)
		allowed, gate, reason := batchGate(t, isvc, c, router, surge, 1)
		if allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "1 replacement open") {
			t.Fatalf("allowed=%v gate=%s reason=%q; want a Ratio hold: 2 serving plus 1 open plus this start is 4 routers beside 4 engines at 20 percent tolerance", allowed, gate, reason)
		}
	})
}

// standingRouterPicture is the standing-peer group with the router as the
// changing member: four engines and four decoders stay on their version.
func standingRouterPicture(t *testing.T) (*v1beta1.InferenceService, client.Client) {
	t.Helper()
	eng, dec, router := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng:    {desired: 4, strategy: v1beta1.UpdateStrategySurgeThenDrain},
		dec:    {desired: 4, strategy: v1beta1.UpdateStrategySurgeThenDrain},
		router: {desired: 2, strategy: v1beta1.UpdateStrategySurgeThenDrain},
	}
	group := batchGroupFixture{components: []v1beta1.ComponentType{eng, dec, router}, maxUnavailable: "3", tolerance: ptr.To(int32(20))}
	isvc := batchService(group, members)
	for i := range isvc.Status.Rollout.ActiveRun.TargetRevisions {
		if recorded := &isvc.Status.Rollout.ActiveRun.TargetRevisions[i]; recorded.Component != router {
			recorded.Revision, recorded.StableRevision = "old", "old"
		}
	}
	var objs []client.Object
	for comp, m := range members {
		ir := batchReplica(comp, m)
		if comp != router {
			ir.Status.UpdateRevision = ir.Status.CurrentRevision
			ir.Status.UpdatedReplicas = m.desired
			ir.Status.UpdatedReadyReplicas = m.desired
		}
		objs = append(objs, ir)
	}
	return isvc, fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(objs...).Build()
}
