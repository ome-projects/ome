package coordination

import (
	"context"
	"strconv"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// lagPushRevision names a side's revision for a version the way the replica
// records it: the run reads the hash off the last dash.
func lagPushRevision(comp v1beta1.ComponentType, version string) string {
	return "lagpush-" + string(comp) + "-" + version
}

// lagPushRow is one Instance of a replica behind a push that leaves pod
// templates unchanged: the version it runs, and its move toward the push.
type lagPushRow struct {
	running string
	open    bool // a recreate toward the new version is open
	failed  bool // the attempt toward the new version ended without serving
}

// The replica records which service change it has seen and which version each
// instance runs. A protocol change can leave the pod template unchanged.
type lagPushReplica struct {
	comp      v1beta1.ComponentType
	count     int32
	strategy  v1beta1.UpdateStrategyType
	budget    string // the member's own maxSurge under surge, maxUnavailable under recreate
	spec      int64
	projected int64
	observed  int64
	target    string
	rows      []lagPushRow
	backoff   int32  // a retry record for the new version in backoff after that many attempts
	protocol  string // the protocol on the replica spec, empty when unset
}

func (p lagPushReplica) build() *v1beta1.InferenceReplica {
	annotations := map[string]string{
		constants.InferenceReplicaParentGenerationAnnotationKey: strconv.FormatInt(p.projected, 10),
		constants.InferenceReplicaTemplateHashAnnotationKey:     "pods",
	}
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "lagpush",
			Name:        "lagpush-" + string(p.comp),
			Generation:  p.spec,
			Annotations: annotations,
		},
		Spec: v1beta1.InferenceReplicaSpec{
			Component: p.comp,
			Replicas:  ptr.To(p.count),
			Lifecycle: &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
				Type:          p.strategy,
				RollingUpdate: &v1beta1.RollingUpdate{},
			}},
		},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration:   p.observed,
			ObservedTemplateHash: "pods",
			CurrentRevision:      lagPushRevision(p.comp, "old"),
			UpdateRevision:       lagPushRevision(p.comp, p.target),
			Replicas:             p.count,
		},
	}
	if p.strategy == v1beta1.UpdateStrategySurgeThenDrain {
		ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.Parse(p.budget))
	} else {
		ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxUnavailable = ptr.To(intstr.Parse(p.budget))
	}
	if p.protocol != "" {
		ir.Spec.PairingProtocol = ptr.To(p.protocol)
	}
	for i, r := range p.rows {
		row := v1beta1.OMENativeInstanceStatus{Index: int32(i), Phase: v1beta1.OMENativeInstanceReady, RunningRevision: lagPushRevision(p.comp, r.running), PodCount: 1, ServingPodCount: 1}
		switch {
		case r.open:
			row.Phase, row.PodCount, row.ServingPodCount = v1beta1.OMENativeInstanceUpdating, 0, 0
			row.TargetRevision = lagPushRevision(p.comp, "new")
			row.Operation = &v1beta1.InstanceOperation{ID: "attempt", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: row.TargetRevision}
		case r.failed:
			row.Phase, row.PodCount, row.ServingPodCount = v1beta1.OMENativeInstanceFailed, 0, 0
			row.TargetRevision = lagPushRevision(p.comp, "new")
			row.Operation = &v1beta1.InstanceOperation{ID: "attempt", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: row.TargetRevision}
			row.LastFailure = &v1beta1.InstanceTermination{Reason: "ImagePullBackOff"}
		default:
			ir.Status.ServingReplicas++
			ir.Status.ReadyReplicas++
		}
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, row)
	}
	if p.backoff > 0 {
		ir.Status.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: lagPushRevision(p.comp, "new"), State: v1beta1.RetryBlockBackoff, AttemptsStarted: p.backoff, Reason: "the image cannot be pulled"}}
	}
	return ir
}

// lagPushService is a blueGreen group over the engine and the decoder with
// the given ratio tolerance and pairing protocol, and an active run moving
// both sides from the old revision to the new one.
func lagPushService(tolerance *int32, protocol string) *v1beta1.InferenceService {
	components := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	group := v1beta1.RolloutGroup{Components: components, BlueGreen: &v1beta1.GroupBlueGreen{}}
	if tolerance != nil {
		group.MaintainRatio = &v1beta1.MaintainRatio{Tolerance: tolerance}
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "lagpush", Namespace: "lagpush"},
		Spec:       v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{group}}},
	}
	isvc.Generation = 7
	if protocol != "" {
		isvc.Spec.Rollout.PairingProtocol = ptr.To(protocol)
	}
	groups := make([]v1beta1.RolloutRunGroup, 0, len(isvc.Spec.Rollout.Groups))
	for i := range isvc.Spec.Rollout.Groups {
		groups = append(groups, v1beta1.RolloutRunGroup{
			Source: v1beta1.RolloutPlanSourceInline,
			Group:  *isvc.Spec.Rollout.Groups[i].DeepCopy(),
		})
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID:    "test",
		OpenedAt: metav1.Now(),
		Plan:     v1beta1.RolloutRunPlan{Groups: groups},
		TargetRevisions: []v1beta1.RolloutRunTarget{
			{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
			{Component: v1beta1.DecoderComponent, Revision: "new", StableRevision: "old"},
		},
	}}
	return isvc
}

// Ask whether prefill may start another instance. The stored revisions give
// the pairing protocol for each version.
func lagPushAsk(t *testing.T, isvc *v1beta1.InferenceService, engine, decoder *v1beta1.InferenceReplica, defaults GroupDefaults, strategy workloadtypes.UpdateStrategyType, targetProtocol string, extra ...client.Object) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	reads := fakeclient.New(t, fakeclient.WithObjects(append([]client.Object{engine, decoder}, extra...)...))
	target := pairingCR("lagpush", "lagpush", v1beta1.EngineComponent, "new", targetProtocol)
	return EvaluateUpdateGate(context.Background(), reads, isvc, v1beta1.EngineComponent, lagPushRevision(v1beta1.EngineComponent, "old"), target, nil, defaults, strategy, 0, 0)
}

// With 2 prefills and 6 decoders, the first decoder must serve before a prefill
// starts. Its first attempt can fail after it loses its old pod.
func TestEvaluateUpdateGate_BatchStepWaitsOnAFailedPeerThroughAProtocolTransition(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	keepRatio := GroupDefaults{PrefillDecode: PrefillDecodeRules{KeepRatio: true}}
	ready := func(n int, running string) []lagPushRow {
		rows := make([]lagPushRow, 0, n)
		for i := 0; i < n; i++ {
			rows = append(rows, lagPushRow{running: running})
		}
		return rows
	}
	engine := lagPushReplica{comp: eng, count: 2, strategy: v1beta1.UpdateStrategySurgeThenDrain, budget: "1", spec: 8, projected: 7, observed: 8, target: "new", rows: ready(2, "old"), protocol: "pair-v2"}.build()
	decoder := func(rows []lagPushRow, backoff int32) *v1beta1.InferenceReplica {
		return lagPushReplica{comp: dec, count: 6, strategy: v1beta1.UpdateStrategyRecreatePod, budget: "1", spec: 8, projected: 7, observed: 8, target: "new", rows: rows, backoff: backoff, protocol: "pair-v2"}.build()
	}
	revisions := func() []client.Object {
		return []client.Object{
			pairingCR("lagpush", "lagpush", eng, "old", "pair-v1"),
			pairingCR("lagpush", "lagpush", eng, "new", "pair-v2"),
			pairingCR("lagpush", "lagpush", dec, "old", "pair-v1"),
			pairingCR("lagpush", "lagpush", dec, "new", "pair-v2"),
		}
	}
	cases := []struct {
		name       string
		decoder    *v1beta1.InferenceReplica
		wantReason string
	}{
		{
			name:       "the decoder first attempt failed and its retry record stands",
			decoder:    decoder(append([]lagPushRow{{running: "old", failed: true}}, ready(5, "old")...), 1),
			wantReason: "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving, 1 failed)",
		},
		{
			name:       "the decoder first batch is open toward the push",
			decoder:    decoder(append([]lagPushRow{{running: "old", open: true}}, ready(5, "old")...), 0),
			wantReason: "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving)",
		},
		{
			name:       "neither side has started toward the push",
			decoder:    decoder(ready(6, "old"), 0),
			wantReason: "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := lagPushService(ptr.To(int32(5)), "pair-v2")
			allowed, gate, reason := lagPushAsk(t, isvc, engine, tc.decoder, keepRatio, workloadtypes.UpdateStrategySurgeThenDrain, "pair-v2", revisions()...)
			if allowed {
				t.Fatalf("allowed=true, want hold (gate=%q reason=%q)", gate, reason)
			}
			if gate != v1beta1.RolloutHoldGateRatio {
				t.Errorf("gate=%q, want %q (reason=%q)", gate, v1beta1.RolloutHoldGateRatio, reason)
			}
			if reason != tc.wantReason {
				t.Errorf("reason=%q, want %q", reason, tc.wantReason)
			}
		})
	}
}

// Prefill also waits for the failed decoder when both versions use the same protocol.
func TestEvaluateUpdateGate_BatchStepWaitsOnAFailedPeerWithoutATransition(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	keepRatio := GroupDefaults{PrefillDecode: PrefillDecodeRules{KeepRatio: true}}
	ready := func(n int, running string) []lagPushRow {
		rows := make([]lagPushRow, 0, n)
		for i := 0; i < n; i++ {
			rows = append(rows, lagPushRow{running: running})
		}
		return rows
	}
	engine := lagPushReplica{comp: eng, count: 2, strategy: v1beta1.UpdateStrategySurgeThenDrain, budget: "1", spec: 8, projected: 7, observed: 8, target: "new", rows: ready(2, "old")}.build()
	decoder := lagPushReplica{comp: dec, count: 6, strategy: v1beta1.UpdateStrategyRecreatePod, budget: "1", spec: 8, projected: 7, observed: 8, target: "new", rows: append([]lagPushRow{{running: "old", failed: true}}, ready(5, "old")...), backoff: 1}.build()
	isvc := lagPushService(ptr.To(int32(5)), "")
	const wantReason = "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving, 1 failed)"
	allowed, gate, reason := lagPushAsk(t, isvc, engine, decoder, keepRatio, workloadtypes.UpdateStrategySurgeThenDrain, "")
	if allowed {
		t.Fatalf("allowed=true, want hold (gate=%q reason=%q)", gate, reason)
	}
	if gate != v1beta1.RolloutHoldGateRatio {
		t.Errorf("gate=%q, want %q (reason=%q)", gate, v1beta1.RolloutHoldGateRatio, reason)
	}
	if reason != wantReason {
		t.Errorf("reason=%q, want %q", reason, wantReason)
	}
}
