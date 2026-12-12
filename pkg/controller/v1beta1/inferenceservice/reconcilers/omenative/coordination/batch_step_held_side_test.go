package coordination

import (
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A decoder that runs first must serve its batch before prefill can start.
// When both sides start together, a failed decoder also holds fresh prefills.
//
// Cells: coordination/Surging/member.held[set]/before, coordination/Failed/ratio.batchWait[firstSide]/before
func TestEvaluateUpdateGate_HeldNamedSideSettlesItsBatchesByServedInstancesOnly(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	three := func(m batchMemberFixture) batchMemberFixture {
		m.desired, m.surge, m.strategy = 3, "1", surge
		return m
	}
	one := func(m batchMemberFixture) batchMemberFixture {
		m.desired, m.surge, m.strategy = 1, "1", surge
		return m
	}
	decoderFirst := GroupDefaults{PrefillDecode: PrefillDecodeRules{FirstSide: dec}}
	engineFirst := GroupDefaults{PrefillDecode: PrefillDecodeRules{FirstSide: eng}}
	decoderHeld := func(wait string) string {
		return wait + ", and the decoder is held: update to svc-decoder-target held after 3 failed attempt(s): the image cannot be pulled; " +
			"a corrected revision, or a release of the held revision on the decoder, resumes both sides"
	}
	engineHeld := func(wait string) string {
		return wait + ", and the engine is held: update to svc-engine-target held after 3 failed attempt(s): the image cannot be pulled; " +
			"a corrected revision, or a release of the held revision on the engine, resumes both sides"
	}
	cases := []struct {
		name       string
		engine     batchMemberFixture
		decoder    batchMemberFixture
		comp       v1beta1.ComponentType
		index      *int32
		defaults   GroupDefaults
		wantGate   v1beta1.RolloutHoldGate
		wantReason string
	}{
		{
			name:   "the engine has started nothing: its first start reads Held, the ended decode attempt settles nothing",
			engine: three(batchMemberFixture{}), decoder: three(batchMemberFixture{failedSurge: 1, held: 3}), comp: eng, defaults: decoderFirst,
			wantGate: v1beta1.RolloutHoldGateHeld, wantReason: decoderHeld("engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving, 1 failed)"),
		},
		{
			name:   "the engine's own attempt failed once: its retry reads Held",
			engine: three(batchMemberFixture{failedSurge: 1, backoff: 1}), decoder: three(batchMemberFixture{failedSurge: 1, held: 3}), comp: eng, defaults: decoderFirst,
			wantGate: v1beta1.RolloutHoldGateHeld, wantReason: decoderHeld("engine batch 2 waits for decoder batch 2 to serve first (0 of 2 serving, 1 failed)"),
		},
		{
			name:   "both sides asked for one Instance: the engine's retry of its own batch reads Held, not a retry countdown",
			engine: one(batchMemberFixture{failedSurge: 1, backoff: 1}), decoder: one(batchMemberFixture{failedSurge: 1, held: 3}), comp: eng, defaults: decoderFirst,
			wantGate: v1beta1.RolloutHoldGateHeld, wantReason: decoderHeld("engine batch 2 waits for decoder batch 2 to serve first (0 of 1 serving, 1 failed)"),
		},
		{
			name:   "the decoder served one Instance before its record was held: the engine's first batch opens on it",
			engine: three(batchMemberFixture{}), decoder: three(batchMemberFixture{promoted: 1, failedSurge: 1, held: 3}), comp: eng, defaults: decoderFirst,
		},
		{
			name:   "the decoder served one Instance before its record was held: the engine's second batch waits on the served count alone",
			engine: three(batchMemberFixture{promoted: 1}), decoder: three(batchMemberFixture{promoted: 1, failedSurge: 1, held: 3}), comp: eng, defaults: decoderFirst,
			wantGate: v1beta1.RolloutHoldGateHeld, wantReason: decoderHeld("engine batch 2 waits for decoder batch 2 to serve first (1 of 2 serving, 1 failed)"),
		},
		{
			name:   "the record released: the decoder starts the ended attempt again at once and the engine's first start waits on it",
			engine: three(batchMemberFixture{}), decoder: three(batchMemberFixture{failedSurge: 1}), comp: eng, defaults: decoderFirst,
			wantGate: v1beta1.RolloutHoldGateRatio, wantReason: "engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving; decoder Instance 0 starts again)",
		},
		{
			name:   "the engine named and held: the decoder's first start reads Held with the engine's record",
			engine: three(batchMemberFixture{failedSurge: 1, held: 3}), decoder: three(batchMemberFixture{}), comp: dec, defaults: engineFirst,
			wantGate: v1beta1.RolloutHoldGateHeld, wantReason: engineHeld("decoder batch 1 waits for engine batch 1 to serve first (0 of 1 serving, 1 failed)"),
		},
		{
			name:   "a fresh prefill waits for the failed decoder to be released",
			engine: three(batchMemberFixture{promoted: 1}), decoder: three(batchMemberFixture{failedSurge: 1, held: 3}), comp: eng,
			wantGate: v1beta1.RolloutHoldGateHeld, wantReason: "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving, 1 failed). The decoder is held (update to svc-decoder-target held after 3 failed attempt(s): the image cannot be pulled). Deploy a corrected revision. To retry this revision, fix the cause and set ome.io/release-held-revision=svc-decoder-target on the decoder InferenceReplica.",
		},
		{
			name:   "the held prefill side has an open attempt that can finish the batch for a decode retry",
			engine: three(batchMemberFixture{failed: 1, surging: 1, held: 3}), decoder: three(batchMemberFixture{promoted: 1, failedSurge: 1, backoff: 1}), comp: dec,
			index: ptr.To(int32(1)), wantGate: v1beta1.RolloutHoldGateRatio, wantReason: "decoder batch 3 waits for engine batch 2 to serve (0 of 2 serving, 1 failed)",
		},
		{
			name:   "one prefill pod from a scale-up can finish starting while new attempts are held",
			engine: three(batchMemberFixture{failed: 1, creating: 1, creatingPods: 1, held: 3}), decoder: three(batchMemberFixture{promoted: 1, failedSurge: 1, backoff: 1}), comp: dec,
			index: ptr.To(int32(1)), wantGate: v1beta1.RolloutHoldGateRatio, wantReason: "decoder batch 3 waits for engine batch 2 to serve (0 of 2 serving, 1 failed)",
		},
		{
			name:   "a decoder can retry when its preceding prefill batch serves",
			engine: three(batchMemberFixture{failed: 1, promoted: 1, held: 3}), decoder: three(batchMemberFixture{promoted: 1, failedSurge: 1, backoff: 1}), comp: dec,
			index: ptr.To(int32(1)),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			members := map[v1beta1.ComponentType]batchMemberFixture{eng: tc.engine, dec: tc.decoder}
			isvc := batchService(batchGroupFixture{maxUnavailable: "0", maxSurge: "1"}, members)
			allowed, gate, reason := batchGateAt(t, isvc, batchClient(t, members), tc.comp, workloadtypes.UpdateStrategySurgeThenDrain, 0, tc.defaults, tc.index)
			if wantHold := tc.wantGate != ""; wantHold == allowed {
				t.Fatalf("allowed=%v, want hold=%v (gate=%q reason=%q)", allowed, wantHold, gate, reason)
			}
			if gate != tc.wantGate {
				t.Errorf("gate=%q, want %q (reason=%q)", gate, tc.wantGate, reason)
			}
			if reason != tc.wantReason {
				t.Errorf("reason=%q, want %q", reason, tc.wantReason)
			}
		})
	}
}

func TestDecodeRetryNeedsTheMissingMembersOfAPrefillGang(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 3, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1", failed: 1, creating: 1, creatingPods: 1, gang: true, held: 3},
		dec: {desired: 3, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1", promoted: 1, failedSurge: 1, backoff: 1},
	}
	isvc := batchService(batchGroupFixture{maxUnavailable: "0", maxSurge: "1"}, members)
	allowed, gate, reason := batchGateAt(t, isvc, batchClient(t, members), dec, workloadtypes.UpdateStrategySurgeThenDrain, 0, GroupDefaults{}, ptr.To(int32(1)))
	if allowed || gate != v1beta1.RolloutHoldGateHeld {
		t.Errorf("prefill still needs two more pods for its gang. Decode start allowed=%t, gate=%s, reason=%s", allowed, gate, reason)
	}
}

func TestDecodeRetryWaitsForAnAcceptedPrefillMigration(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 3, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1", failed: 1, gang: true, held: 3},
		dec: {desired: 3, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1", promoted: 1, failedSurge: 1, backoff: 1},
	}
	isvc := batchService(batchGroupFixture{maxUnavailable: "0", maxSurge: "1"}, members)
	for _, tc := range []struct {
		name     string
		revision string
		want     v1beta1.RolloutHoldGate
	}{
		{"move to the new revision", batchRevision(eng, "target"), v1beta1.RolloutHoldGateRatio},
		{"move on the source revision", "", v1beta1.RolloutHoldGateHeld},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefill := batchReplica(eng, members[eng])
			source := &prefill.Status.InstanceStatuses[1]
			replacement := int32(len(prefill.Status.InstanceStatuses))
			source.Phase = v1beta1.OMENativeInstanceMigrating
			source.Operation = &v1beta1.InstanceOperation{
				Type: v1beta1.InstanceOperationMigrate, RequestUUID: "move-a", TargetRevision: tc.revision,
				Step: workloadtypes.MigrateStepCreateSurge, SurgeIndex: &replacement,
			}
			op := *source.Operation
			op.SurgeIndex = &source.Index
			prefill.Status.InstanceStatuses = append(prefill.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
				Index: replacement, Phase: v1beta1.OMENativeInstanceCreating, PodCount: 1, Operation: &op,
			})
			cl := canaryUnitClient(t, prefill, batchReplica(dec, members[dec]))
			allowed, gate, reason := batchGateAt(t, isvc, cl, dec, workloadtypes.UpdateStrategySurgeThenDrain, 0, GroupDefaults{}, ptr.To(int32(1)))
			if allowed || gate != tc.want {
				t.Errorf("decode waits with 1 of 3 prefill pods present: allowed=%t, gate=%s, want %s: %s", allowed, gate, tc.want, reason)
			}
		})
	}
}

// An accepted update can supply a missing partner only on its own revision.
func TestHeldDecoderNamesTheVersionItsOpenUpdateCanServe(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 3, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1"},
		dec: {desired: 3, strategy: v1beta1.UpdateStrategySurgeThenDrain, surge: "1", surging: 1, failedSurge: 1, held: 3},
	}
	service := batchService(batchGroupFixture{maxSurge: "1"}, members)
	for _, tc := range []struct {
		name, version  string
		index, backoff int32
		gate           v1beta1.RolloutHoldGate
	}{
		{"other", "other", 0, 0, v1beta1.RolloutHoldGateHeld},
		{"target", "target", 0, 0, v1beta1.RolloutHoldGateRatio},
		{"retry beside an older version", "other", 1, 1, v1beta1.RolloutHoldGateHeld},
		{"retry beside the requested version", "target", 1, 1, v1beta1.RolloutHoldGateRatio},
		{"released prefill beside an older version", "other", 2, 0, v1beta1.RolloutHoldGateHeld},
		{"released prefill beside the requested version", "target", 2, 0, v1beta1.RolloutHoldGateRatio},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decoder := batchReplica(dec, members[dec])
			decoder.Status.InstanceStatuses[0].Operation.TargetRevision = batchRevision(dec, tc.version)
			prefill := members[eng]
			if tc.index > 0 {
				prefill.promoted, prefill.failedSurge, prefill.backoff = tc.index, 1, tc.backoff
			}
			reads := canaryUnitClient(t, batchReplica(eng, prefill), decoder)
			allowed, gate, reason := batchGateAt(t, service, reads, eng, workloadtypes.UpdateStrategySurgeThenDrain,
				0, GroupDefaults{}, &tc.index)
			if allowed || gate != tc.gate {
				t.Errorf("prefill start allowed=%t, gate=%s, want %s: %s", allowed, gate, tc.gate, reason)
			}
			if tc.gate == v1beta1.RolloutHoldGateHeld && !strings.Contains(reason, "set ome.io/release-held-revision="+decoder.Status.UpdateRevision) {
				t.Errorf("prefill wait omits the release for %s: %s", decoder.Status.UpdateRevision, reason)
			}
		})
	}
}
