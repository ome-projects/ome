package coordination

import (
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// A paused group finishes a batch the roll has begun. An Instance that already ran the target before the
// roll moved anything is no start of the roll and opens no batch.
func TestEvaluatePauseGate_InstancesTheRunDidNotMoveOpenNoBatch(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	recreate := v1beta1.UpdateStrategyRecreatePod
	prefill := func(promoted, inFlight int32) batchMemberFixture {
		return batchMemberFixture{desired: 12, step: "10%", strategy: recreate, promoted: promoted, inFlight: inFlight}
	}
	decode := func(promoted int32) batchMemberFixture {
		return batchMemberFixture{desired: 8, step: "10%", strategy: recreate, promoted: promoted}
	}
	cases := []struct {
		name            string
		engine, decoder batchMemberFixture
		// unmoved lists the sides the run records at the revision they already ran.
		unmoved []v1beta1.ComponentType
		want    bool
	}{
		{name: "only the prefill side is pushed and nothing has started: nothing is open", engine: prefill(0, 0), decoder: decode(8), unmoved: []v1beta1.ComponentType{dec}},
		{name: "only the prefill side is pushed and its first start is open: the second finishes its batch", engine: prefill(0, 1), decoder: decode(8), unmoved: []v1beta1.ComponentType{dec}, want: true},
		{name: "only the prefill side is pushed and its batch 1 has started: batch 2 waits", engine: prefill(0, 2), decoder: decode(8), unmoved: []v1beta1.ComponentType{dec}},
		{name: "version 1 is asked for again with 2 prefill and 1 decode on version 2: nothing is open", engine: prefill(10, 0), decoder: decode(7), unmoved: []v1beta1.ComponentType{eng, dec}},
		{name: "both sides are pushed and the first new decoder serves: the prefill half is open", engine: prefill(0, 0), decoder: decode(1), want: true},
	}
	for _, tc := range cases {
		for _, rules := range []struct {
			name     string
			defaults GroupDefaults
		}{{"own steps", GroupDefaults{}}, {"ratio rule on, decoder first", keepRatioDecoderFirst(20)}} {
			t.Run(tc.name+" ("+rules.name+")", func(t *testing.T) {
				members := map[v1beta1.ComponentType]batchMemberFixture{eng: tc.engine, dec: tc.decoder}
				isvc := batchService(batchGroupFixture{maxUnavailable: "10%"}, members)
				targets := isvc.Status.Rollout.ActiveRun.TargetRevisions
				for i := range targets {
					for _, c := range tc.unmoved {
						if targets[i].Component == c {
							targets[i].StableRevision = targets[i].Revision
						}
					}
				}
				if got := pauseGateOf(t, isvc, batchClient(t, members), eng, rules.defaults); got != tc.want {
					t.Fatalf("the pause gate answered %v for the prefill side's next start, want %v", got, tc.want)
				}
			})
		}
	}
}

func TestEvaluatePauseGate_StoredRetargetWithoutStartCountsWaitsForResume(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 12, step: "10%", strategy: v1beta1.UpdateStrategyRecreatePod},
		dec: {desired: 8, step: "10%", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 1},
	}
	svc := batchService(batchGroupFixture{maxUnavailable: "10%"}, members)
	active := svc.Status.Rollout.ActiveRun
	old := append([]v1beta1.RolloutRunTarget(nil), active.TargetRevisions...)
	for i := range old {
		if old[i].Component == eng {
			old[i].Revision = "previous"
		}
	}
	svc.Status.Rollout.LastRun = &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunSuperseded, ClosedAt: &active.OpenedAt, TargetRevisions: old,
	}
	if pauseGateOf(t, svc, batchClient(t, members), eng, GroupDefaults{}) {
		t.Fatal("a stored run without start counts credited its predecessor's decoder to the new prefill push")
	}
}

func TestEvaluatePauseGate_RollbackAfterTheLastDecoderFinishes(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 12, step: "10%", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 10},
		dec: {desired: 8, step: "10%", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 8},
	}
	svc := batchService(batchGroupFixture{maxUnavailable: "10%"}, members)
	active := svc.Status.Rollout.ActiveRun
	last := &v1beta1.RolloutRunRecord{Outcome: v1beta1.RolloutRunSuperseded, ClosedAt: &active.OpenedAt}
	svc.Status.Rollout.LastRun = last
	prefillBefore, decodeBefore := int32(10), int32(8)
	for i := range active.TargetRevisions {
		target := &active.TargetRevisions[i]
		target.StableRevision = target.Revision
		last.TargetRevisions = append(last.TargetRevisions, v1beta1.RolloutRunTarget{
			Component: target.Component, Revision: "previous", StableRevision: target.Revision,
		})
		target.StartsBeforeRun = &prefillBefore
		if target.Component == dec {
			target.StartsBeforeRun = &decodeBefore
		}
	}
	replicas := batchClient(t, members)
	if pauseGateOf(t, svc, replicas, eng, GroupDefaults{}) {
		t.Fatal("all eight decoders already served version 1 before rollback, so prefill must wait")
	}
	decodeBefore = 7
	if !pauseGateOf(t, svc, replicas, eng, GroupDefaults{}) {
		t.Fatal("the eighth decoder returned to version 1 during rollback, so prefill must finish its batch")
	}
}
