package coordination

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// The shape under test: a 1×1 surge transition whose decoder replacement is
// Ready first. Draining the old decoder would leave the old engine unpaired,
// so the drain is held; once the engine's replacement serves it is allowed.
func TestEvaluatePairingDrain_HoldsTheLastPartnerUntilThePeerServesTarget(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	oldEngine := drainPod("llama", v1beta1.EngineComponent, "llama-engine-0-default-0", "default", "v1", true)
	oldDecoder := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-0-default-0", "default", "v1", true)
	newDecoder := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-0-default-1", "default", "v2", true)

	allowed, gate, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{oldDecoder.Name}, oldEngine, oldDecoder, newDecoder)
	if allowed {
		t.Fatalf("draining the last v1 decoder while the engine serves only v1 must be held")
	}
	if gate != v1beta1.RolloutHoldGatePairing {
		t.Errorf("gate = %q, want Pairing", gate)
	}
	if !strings.Contains(reason, "holding the drain") || !strings.Contains(reason, `"v1"`) {
		t.Errorf("reason must name the hold and the dying cohort: %s", reason)
	}

	newEngine := drainPod("llama", v1beta1.EngineComponent, "llama-engine-0-default-1", "default", "v2", true)
	if allowed, _, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{oldDecoder.Name}, oldEngine, oldDecoder, newDecoder, newEngine); !allowed {
		t.Fatalf("with a v2 engine serving the v2 decoder pairs; the drain must proceed: %s", reason)
	}
	// The mirror: the engine's drain with both decoder cohorts serving.
	if allowed, _, reason := drainGate(t, isvc, v1beta1.EngineComponent, []string{oldEngine.Name}, oldEngine, oldDecoder, newDecoder, newEngine); !allowed {
		t.Fatalf("the v2 engine pairs with the v2 decoder; the engine drain must proceed: %s", reason)
	}
}

// A referenced peer's pods carry the peer replica's own name prefix; the
// gate finds them there, so the same hold-then-allow sequence plays out
// with both roles served by referenced replicas.
func TestEvaluatePairingDrain_ReferencedPeerPodsAreFoundUnderTheirOwnPrefix(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{"pool-a"}, Decoder: []string{"pool-d"}}
	oldEngine := drainPod("pool-a", v1beta1.EngineComponent, "pool-a-engine-0-default-0", "default", "v1", true)
	oldDecoder := drainPod("pool-d", v1beta1.DecoderComponent, "pool-d-decoder-0-default-0", "default", "v1", true)
	newDecoder := drainPod("pool-d", v1beta1.DecoderComponent, "pool-d-decoder-0-default-1", "default", "v2", true)
	// Pods labelled with the service name are not the referenced roles' pods.
	strayEngine := drainPod("llama", v1beta1.EngineComponent, "llama-engine-0-default-1", "default", "v2", true)

	allowed, gate, _ := drainGate(t, isvc, v1beta1.DecoderComponent, []string{oldDecoder.Name}, oldEngine, oldDecoder, newDecoder, strayEngine)
	if allowed || gate != v1beta1.RolloutHoldGatePairing {
		t.Fatalf("draining the last v1 decoder of the referenced replica while the referenced engine serves only v1 must be held: allowed=%v gate=%q", allowed, gate)
	}
	newEngine := drainPod("pool-a", v1beta1.EngineComponent, "pool-a-engine-0-default-1", "default", "v2", true)
	if allowed, _, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{oldDecoder.Name}, oldEngine, oldDecoder, newDecoder, newEngine); !allowed {
		t.Fatalf("with a v2 engine serving the v2 decoder pairs; the drain must proceed: %s", reason)
	}
	if allowed, _, reason := drainGate(t, isvc, v1beta1.EngineComponent, []string{oldEngine.Name}, oldEngine, oldDecoder, newDecoder, newEngine); !allowed {
		t.Fatalf("the v2 engine pairs with the referenced v2 decoder; the engine drain must proceed: %s", reason)
	}
}

func TestEvaluatePairingDrain_ReplacementNotYetReadyIsNotCapacity(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	oldEngine := drainPod("llama", v1beta1.EngineComponent, "llama-engine-0-default-0", "default", "v1", true)
	pendingEngine := drainPod("llama", v1beta1.EngineComponent, "llama-engine-0-default-1", "default", "v2", false)
	oldDecoder := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-0-default-0", "default", "v1", true)
	newDecoder := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-0-default-1", "default", "v2", true)
	if allowed, _, _ := drainGate(t, isvc, v1beta1.DecoderComponent, []string{oldDecoder.Name}, oldEngine, pendingEngine, oldDecoder, newDecoder); allowed {
		t.Fatalf("an engine replacement that is not PodReady is not serving capacity; the drain must be held")
	}
}

func TestEvaluatePairingDrain_GangWorkersDoNotCount(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	oldEngine := drainPod("llama", v1beta1.EngineComponent, "llama-engine-0-leader-0", "leader", "v1", true)
	oldEngineWorker := drainPod("llama", v1beta1.EngineComponent, "llama-engine-0-worker-0", "worker", "v1", true)
	newEngineWorker := drainPod("llama", v1beta1.EngineComponent, "llama-engine-1-worker-0", "worker", "v2", true)
	oldDecoder := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-0-leader-0", "leader", "v1", true)
	newDecoder := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-1-leader-0", "leader", "v2", true)
	// Only a v2 engine WORKER is up: no routable v2 engine serves yet.
	if allowed, _, _ := drainGate(t, isvc, v1beta1.DecoderComponent, []string{oldDecoder.Name}, oldEngine, oldEngineWorker, newEngineWorker, oldDecoder, newDecoder); allowed {
		t.Fatalf("a worker is never routed; the drain must be held until the v2 engine leader serves")
	}
	newEngine := drainPod("llama", v1beta1.EngineComponent, "llama-engine-1-leader-0", "leader", "v2", true)
	if allowed, _, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{oldDecoder.Name}, oldEngine, oldEngineWorker, newEngineWorker, newEngine, oldDecoder, newDecoder); !allowed {
		t.Fatalf("with the v2 engine leader serving the drain must proceed: %s", reason)
	}
}

func TestEvaluatePairingDrain_InactivePaths(t *testing.T) {
	t.Parallel()
	oldEngine := drainPod("llama", v1beta1.EngineComponent, "llama-engine-0-default-0", "default", "v1", true)
	oldDecoder := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-0-default-0", "default", "v1", true)
	newDecoder := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-0-default-1", "default", "v2", true)

	// No rollout block: the shared prelude short-circuits.
	if allowed, _, _ := drainGate(t, &v1beta1.InferenceService{}, v1beta1.DecoderComponent, []string{oldDecoder.Name}, oldEngine, oldDecoder, newDecoder); !allowed {
		t.Errorf("no rollout block: held")
	}
	// Engine-only group never pairs.
	solo := pairingISVC("v2")
	solo.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
	pinActiveRun(solo)
	if allowed, _, _ := drainGate(t, solo, v1beta1.EngineComponent, []string{oldEngine.Name}, oldEngine, oldDecoder, newDecoder); !allowed {
		t.Errorf("engine-only group: held")
	}
	// No protocol declared.
	if allowed, _, _ := drainGate(t, pairingISVC(""), v1beta1.DecoderComponent, []string{oldDecoder.Name}, oldEngine, oldDecoder, newDecoder); !allowed {
		t.Errorf("no protocol: held")
	}
	// Everything already on the target: no transition.
	isvc := pairingISVC("v2")
	e2 := drainPod("llama", v1beta1.EngineComponent, "llama-engine-0-default-0", "default", "v2", true)
	d2 := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-0-default-0", "default", "v2", true)
	if allowed, _, _ := drainGate(t, isvc, v1beta1.DecoderComponent, []string{d2.Name}, e2, d2); !allowed {
		t.Errorf("converged fleet: held")
	}
	// No pair to protect: the engine has nothing serving at all.
	if allowed, _, _ := drainGate(t, isvc, v1beta1.DecoderComponent, []string{oldDecoder.Name}, oldDecoder, newDecoder); !allowed {
		t.Errorf("no serving engine: held instead of allowing progress")
	}
	// A source that is not serving leaves nothing behind.
	drainedDecoder := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-0-default-0", "default", "v1", false)
	if allowed, _, _ := drainGate(t, isvc, v1beta1.DecoderComponent, []string{drainedDecoder.Name}, oldEngine, drainedDecoder, newDecoder); !allowed {
		t.Errorf("a source already out of rotation: held")
	}
}

func TestEvaluatePairingDrain_FailsClosedWhenPodsCannotBeListed(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	c := fakeclient.New(t, fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, errors.New("apiserver unavailable")).OnKind(&corev1.PodList{}))
	allowed, gate, reason := EvaluatePairingDrain(context.Background(), c, isvc, v1beta1.DecoderComponent, forwardTarget(isvc, v1beta1.DecoderComponent), GroupDefaults{}, []string{"x"})
	if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "failing closed") {
		t.Fatalf("a list error must fail closed with a retryable Pairing hold: allowed=%v gate=%q reason=%s", allowed, gate, reason)
	}
}

func TestScaleDownKeepsTheDecoderItsPrefillCanUse(t *testing.T) {
	t.Parallel()
	service := pairingISVC("v2")
	for _, test := range []struct {
		name      string
		bothReady bool
		keep      int32
	}{
		{"only the old protocol has a ready prefill", false, 1},
		{"both protocols have a ready prefill", true, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := pairedDecoderScaleDown(t, service, test.bothReady)
			plan, err := workload.BuildPlan(workloadtypes.ComponentDecoder, input.DesiredSpec, input.ObservedState)
			if err != nil {
				t.Fatal(err)
			}
			if len(plan.Instances) != 1 || plan.Instances[0].Index != 1 {
				t.Fatalf("published counts must keep decoder 1, got %v", plan.Instances)
			}
			if err := workload.RankScaleDownInstances(t.Context(), workloadtypes.Deps{}, input, &plan); err != nil {
				t.Fatal(err)
			}
			if len(plan.Instances) != 1 || plan.Instances[0].Index != test.keep {
				t.Errorf("OME kept %v, want decoder %d with a compatible prefill", plan.Instances, test.keep)
			}
		})
	}
}

func TestScaleDownKeepsTheMoveOfTheRemainingDecoder(t *testing.T) {
	t.Parallel()
	input := pairedDecoderScaleDown(t, pairingISVC("v2"), true)
	for index, name := range []string{"node-a", "node-b"} {
		input.ObservedState.Migrations = append(input.ObservedState.Migrations, workloadtypes.MigrationRecord{
			Trigger: workloadtypes.MigrationTriggerManual, Phase: workloadtypes.MigrationPhaseAccepted,
			SourceInstance: int32(index), FromNode: name,
		})
	}
	plan, err := workload.BuildPlan(workloadtypes.ComponentDecoder, input.DesiredSpec, input.ObservedState)
	if err != nil {
		t.Fatal(err)
	}
	checkMove := func(index int32, name string) {
		t.Helper()
		if len(plan.Instances) != 1 || plan.Instances[0].Index != index {
			t.Fatalf("expected one decoder at index %d, got %+v", index, plan.Instances)
		}
		rules := plan.Instances[0].ExcludedNodes
		if len(rules) != 1 || rules[0] != (workloadtypes.NodeExclusion{Node: name, EveryRevision: true}) {
			t.Fatalf("decoder %d must keep its move off %s, got %+v", index, name, rules)
		}
	}
	checkMove(1, "node-b")
	if err := workload.RankScaleDownInstances(t.Context(), workloadtypes.Deps{}, input, &plan); err != nil {
		t.Fatal(err)
	}
	checkMove(0, "node-a")
}

func pairedDecoderScaleDown(t *testing.T, service *v1beta1.InferenceService, bothReady bool) workloadtypes.ReconcileInput {
	t.Helper()
	newDecoder := drainPod(service.Name, v1beta1.DecoderComponent, service.Name+"-decoder-0-default-0", "default", "v2", true)
	oldDecoder := drainPod(service.Name, v1beta1.DecoderComponent, service.Name+"-decoder-1-default-0", "default", "v1", true)
	decoders := []*corev1.Pod{newDecoder, oldDecoder}
	for _, pod := range decoders {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: query.ServingConditionType, Status: corev1.ConditionTrue})
	}
	oldPrefill := drainPod(service.Name, v1beta1.EngineComponent, service.Name+"-engine-0-default-0", "default", "v1", true)
	newPrefill := drainPod(service.Name, v1beta1.EngineComponent, service.Name+"-engine-1-default-0", "default", "v2", bothReady)
	owner := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{UID: "decoder-owner"}}
	input := workloadtypes.ReconcileInput{
		Key:               workloadtypes.Key{OwnerName: service.Name, Component: workloadtypes.ComponentDecoder},
		OwnerObject:       owner,
		DesiredSpec:       workloadtypes.WorkloadDesiredSpec{Replicas: 1, PairingProtocol: "v2"},
		AuthoritativePods: &workloadtypes.ComponentPodSnapshot{OwnerUID: owner.UID, Pods: decoders},
		ObservedState:     workloadtypes.WorkloadObservedState{RollTarget: forwardTarget(service, v1beta1.DecoderComponent).Name},
	}
	for i, pod := range decoders {
		rev := query.ControllerRevisionName(service.Name, workloadtypes.ComponentDecoder, query.RevisionFromPod(pod).Hash())
		input.ObservedState.InstanceStatuses = append(input.ObservedState.InstanceStatuses, workloadtypes.InstanceStatus{
			Index: int32(i), Phase: workloadtypes.InstancePhaseReady, RunningRevision: rev, PodCount: 1, ServingPodCount: int32(i),
		})
	}
	input.DrainGate = func(names []string) (bool, workloadtypes.RolloutHoldGate, string) {
		ok, why, message := drainGate(t, service, v1beta1.DecoderComponent, names, newDecoder, oldDecoder, oldPrefill, newPrefill)
		return ok, workloadtypes.RolloutHoldGate(why), message
	}
	return input
}

// Cleanup keeps the decoder that a serving engine needs.

func TestCleanupKeepsTheOnlyDecoderItsEngineCanUse(t *testing.T) {
	t.Parallel()
	checkLastDecoderCleanup(t, true)
}

func TestCleanupKeepsAReadyDecoderWithoutAServingCondition(t *testing.T) {
	t.Parallel()
	checkLastDecoderCleanup(t, false)
}

func checkLastDecoderCleanup(t *testing.T, oldHasServingCondition bool) {
	t.Helper()
	svc := pairingISVC("v2")
	target := forwardTarget(svc, v1beta1.DecoderComponent)
	served := func(side v1beta1.ComponentType, ordinal, protocol string, hasServingCondition bool) *corev1.Pod {
		name := svc.Name + "-" + string(side) + "-0-default-" + ordinal
		pod := drainPod(svc.Name, side, name, "default", protocol, true)
		pod.Status.Phase = corev1.PodRunning
		pod.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: podreadiness.ConditionType}}
		if hasServingCondition {
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue})
		}
		return pod
	}
	oldDecoder := served(v1beta1.DecoderComponent, "0", "v1", oldHasServingCondition)
	newDecoder := served(v1beta1.DecoderComponent, "1", "v2", true)
	newDecoder.Labels[query.LabelRevisionHash] = query.RevisionOf(target).Hash()
	c := fakeclient.New(t, fakeclient.WithObjects(oldDecoder, newDecoder, served(v1beta1.EngineComponent, "0", "v1", true)))
	ctx := t.Context()
	input := workloadtypes.ReconcileInput{
		Key: workloadtypes.Key{Namespace: svc.Namespace, OwnerName: svc.Name, Component: workloadtypes.ComponentDecoder},
		ObservedState: workloadtypes.WorkloadObservedState{InstanceStatuses: []workloadtypes.InstanceStatus{{
			Phase: workloadtypes.InstancePhaseReady, RunningRevision: target.Name, ActiveOrdinal: 1,
		}}},
		DrainHolds: &workloadtypes.DrainHolds{},
		DrainGate: func(names []string) (bool, workloadtypes.RolloutHoldGate, string) {
			allow, gate, reason := EvaluatePairingDrain(ctx, c, svc, v1beta1.DecoderComponent, target, GroupDefaults{}, names)
			return allow, workloadtypes.RolloutHoldGate(gate), reason
		},
	}
	deps := workloadtypes.Deps{Client: c, Expectations: workloadtypes.NewExpectations()}
	sweep := func() *corev1.Pod {
		t.Helper()
		key := client.ObjectKeyFromObject(oldDecoder)
		before := &corev1.Pod{}
		if err := c.Get(ctx, key, before); err != nil {
			t.Fatal(err)
		}
		_, err := ops.CleanupWreckage(ctx, deps, input, workloadtypes.ComponentPlan{Component: workloadtypes.ComponentDecoder}, workloadtypes.InstancePlan{}, target, []*corev1.Pod{before})
		if err != nil {
			t.Fatal(err)
		}
		return before
	}
	check := func(wantServing bool) {
		t.Helper()
		if allow, _, why := input.DrainGate([]string{oldDecoder.Name}); allow == wantServing {
			t.Fatalf("normal drain allowed = %v, expected serving = %v: %s", allow, wantServing, why)
		}
		checkRemainingDecoder(t, c, svc.Name, sweep(), wantServing)
	}
	check(true)
	if hold := input.DrainHolds.First(); hold == nil || hold.Gate != workloadtypes.RolloutHoldGatePairing || hold.Target != target.Name {
		t.Fatalf("cleanup must report the wait for a partner, got %v", hold)
	}
	input.DrainHolds = &workloadtypes.DrainHolds{}
	if err := c.Create(ctx, served(v1beta1.EngineComponent, "1", "v2", true)); err != nil {
		t.Fatal(err)
	}
	check(false)
	if hold := input.DrainHolds.First(); hold != nil {
		t.Fatalf("both versions can serve, got %v", hold)
	}
	sweep()
	if err := c.Get(ctx, client.ObjectKeyFromObject(oldDecoder), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("read decoder on the pass after it left service: got %v, want NotFound", err)
	}
}

func checkRemainingDecoder(t *testing.T, c client.Reader, service string, before *corev1.Pod, wantServing bool) {
	t.Helper()
	after := &corev1.Pod{}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(before), after); err != nil {
		t.Fatalf("read original decoder after cleanup: %v", err)
	}
	if after.DeletionTimestamp != nil {
		t.Fatal("cleanup started deleting the decoder before its drain pass finished")
	}
	if !wantServing && !podreadiness.HeldNotServingBy(after, podreadiness.WriterDeleteDrain) {
		t.Fatal("cleanup must mark the decoder out of service before deleting it")
	}
	serving := podreadiness.ReadyAndServing(after)
	if !podreadiness.IsServing(before) {
		_, serving = servedProtocol(service, v1beta1.DecoderComponent, after)
	}
	if serving != wantServing {
		t.Fatalf("original decoder serving = %v, want %v", serving, wantServing)
	}
}

// An old decoder stays until a compatible prefill pod serves.

// A pairing-protocol change, pair-v1 to pair-v2, on a service whose
// prefill side rebuilds its Instances (RecreatePod) while its decode side
// surges, under the operator's decoder-first setting. The decode side
// moves first, so its first replacement serves before any prefill pod of
// the new protocol exists. The old decode pod stays in rotation until a
// prefill pod of the new protocol serves, so every decoder keeps a partner
// at every moment; the prefill's first start opens beside the kept pod,
// because the start-time gate reads the decoder as held still and the
// batch step does not wait on it; once the first prefill serves pair-v2
// the replacement pairs and the old pod leaves. Three shapes: 2 prefill
// beside 2 decode with no decoder allowed out of pairing, 2 prefill beside
// 6 decode surging three at a time, and 12 prefill rebuilt three at a time
// beside 8 decode surging two at a time with none allowed out.
func TestEvaluatePairingDrain_TheOldDecodePodStaysUntilAPrefillOfTheNewProtocolServes(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge, recreate := v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyRecreatePod
	decoderFirst := GroupDefaults{PrefillDecode: PrefillDecodeRules{FirstSide: dec}}
	// surging sets a surging replica's own maxSurge and marks the first
	// Instances as surges whose replacements serve beside their old pods.
	surging := func(ir *v1beta1.InferenceReplica, maxSurge int, handOvers int) *v1beta1.InferenceReplica {
		ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(maxSurge))
		for i := 0; i < handOvers; i++ {
			ir.Status.InstanceStatuses[i] = surgeReplacementServingRow(dec, int32(i))
		}
		return ir
	}
	// decodePods are the decode side's pods: the first handOvers Instances
	// serve pair-v1 and pair-v2 at once, the rest pair-v1.
	decodePods := func(total, handOvers int) []client.Object {
		out := cohortPods(dec, nil, indexes(handOvers, total-1), -1)
		for i := 0; i < handOvers; i++ {
			out = append(out, cohortPods(dec, nil, nil, i)...)
		}
		return out
	}
	cases := []struct {
		name         string
		prefill      int
		step         int // the prefill's own maxUnavailable
		decode       int
		surgeStep    int // the decode's own maxSurge
		outOfPairing int // the decode's own maxUnavailable
		handOvers    int // decode Instances whose replacement serves
	}{
		{name: "2 prefill rebuilt one at a time beside 2 decode with none allowed out of pairing", prefill: 2, step: 1, decode: 2, surgeStep: 1, outOfPairing: 0, handOvers: 1},
		{name: "2 prefill rebuilt one at a time beside 6 decode surging three at a time with one allowed out", prefill: 2, step: 1, decode: 6, surgeStep: 3, outOfPairing: 1, handOvers: 3},
		{name: "12 prefill rebuilt three at a time beside 8 decode surging two at a time with none allowed out", prefill: 12, step: 3, decode: 8, surgeStep: 2, outOfPairing: 0, handOvers: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := pairingISVC("pair-v2")
			source := []string{"llama-decoder-0-default-0"}
			beforeAnyPrefillServes := append(threeCohortCRs("pair-v2"),
				rolledPairingIR(eng, recreate, tc.prefill, tc.step, revisionsOf(0, tc.prefill)...),
				surging(rolledPairingIR(dec, surge, tc.decode, tc.outOfPairing, revisionsOf(0, tc.decode)...), tc.surgeStep, tc.handOvers))
			pods := append(cohortPods(eng, nil, indexes(0, tc.prefill-1), -1), decodePods(tc.decode, tc.handOvers)...)

			allowed, gate, reason := drainGate(t, isvc, dec, source, append(append([]client.Object{}, beforeAnyPrefillServes...), pods...)...)
			if allowed || gate != v1beta1.RolloutHoldGatePairing {
				t.Fatalf("no prefill serves pair-v2 yet, so the old decode pod must stay in rotation: allowed=%v gate=%q reason=%q", allowed, gate, reason)
			}
			if !strings.Contains(reason, `the replacement decoder cannot pair because no serving engine runs cohort "pair-v2" yet`) {
				t.Fatalf("the hold must say the replacement waits for a prefill of the new protocol: %s", reason)
			}

			allowed, gate, reason = decoderFirstStart(t, isvc, decoderFirst, eng, workloadtypes.UpdateStrategyRecreatePod, beforeAnyPrefillServes...)
			if !allowed {
				t.Fatalf("the prefill's first rebuild must open beside the kept decode pod, which leaves only once a prefill serves pair-v2; held under %s: %s", gate, reason)
			}

			afterOnePrefillServes := append(threeCohortCRs("pair-v2"),
				rolledPairingIR(eng, recreate, tc.prefill, tc.step, revisionsOf(1, tc.prefill)...),
				surging(rolledPairingIR(dec, surge, tc.decode, tc.outOfPairing, revisionsOf(0, tc.decode)...), tc.surgeStep, tc.handOvers))
			pods = append(cohortPods(eng, []int{0}, indexes(1, tc.prefill-1), -1), decodePods(tc.decode, tc.handOvers)...)
			if allowed, _, reason := drainGate(t, isvc, dec, source, append(append([]client.Object{}, afterOnePrefillServes...), pods...)...); !allowed {
				t.Fatalf("once a prefill serves pair-v2 the replacement pairs and the old decode pod may leave: %s", reason)
			}
		})
	}
}

// The order in which replacements serve determines which old pods can drain.

// surgingPair is both pairing replicas on SurgeThenDrain.
func surgingPair(isvc *v1beta1.InferenceService) []client.Object {
	return []client.Object{
		replicaWith(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategySurgeThenDrain),
		replicaWith(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategySurgeThenDrain),
	}
}

// 6 prefill + 2 decode, protocol v1 -> v2, rolled 3P+1D at a time. The new
// decoder is Ready while all three new engines still load: it can pair with
// no serving engine, so retiring a v1 decoder would trade serving capacity
// for none. The drain is held until a v2 engine serves.
func TestEvaluatePairingDrain_6P2D_DecoderReadyFirst_HoldsTheOldDecoder(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	objs := surgingPair(isvc)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 6, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 3, 1, "v2", false)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 2, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 1, "v2", true)...)

	allowed, gate, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{"llama-decoder-0-default-0"}, objs...)
	requireHeld(t, allowed, gate, reason, "old decoder with no v2 engine serving")
}

// The mirror: three new engines Ready first, the new decoder still loading.
func TestEvaluatePairingDrain_6P2D_EnginesReadyFirst_HoldsTheOldEngines(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	objs := surgingPair(isvc)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 6, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 3, 1, "v2", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 2, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 1, "v2", false)...)

	allowed, gate, reason := drainGate(t, isvc, v1beta1.EngineComponent, []string{"llama-engine-0-default-0"}, objs...)
	requireHeld(t, allowed, gate, reason, "old engine with no v2 decoder serving")
}

// A larger decode side: two old decoders already replaced and a third
// replacement Ready, still with no v2 engine serving. The third old decoder
// stays too; the floor does not thin out to one old pair.
func TestEvaluatePairingDrain_6P4D_HoldsEveryOldDecoderUntilAnEngineServes(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	objs := surgingPair(isvc)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 6, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 3, 1, "v2", false)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 2, 1, "v2", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 2, 2, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 2, 1, 1, "v2", true)...)

	allowed, gate, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{"llama-decoder-2-default-0"}, objs...)
	requireHeld(t, allowed, gate, reason, "third old decoder with no v2 engine serving")
}

// Once one v2 engine serves, the v2 decoders are real capacity and the old
// decoder's drain proceeds; the old engines' drains proceed as well.
func TestEvaluatePairingDrain_6P2D_FirstPeerServing_ReleasesTheDrains(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	objs := surgingPair(isvc)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 6, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 1, 1, "v2", true)...)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 1, 2, 1, "v2", false)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 2, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 1, "v2", true)...)

	if allowed, _, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{"llama-decoder-0-default-0"}, objs...); !allowed {
		t.Fatalf("with a v2 engine serving the v2 decoder pairs; the drain must proceed: %s", reason)
	}
	if allowed, _, reason := drainGate(t, isvc, v1beta1.EngineComponent, []string{"llama-engine-0-default-0"}, objs...); !allowed {
		t.Fatalf("with a v2 decoder serving the v2 engine pairs; the drain must proceed: %s", reason)
	}
}

// A source that cannot pair either is not protected: a v2 decoder replaced
// by another v2 decoder while no v2 engine serves trades nothing away, and
// the old pair stays intact behind it.
func TestEvaluatePairingDrain_UnpairableSourceIsNotHeld(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	objs := surgingPair(isvc)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 6, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 2, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 2, 1, 0, "v2", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 2, 1, 1, "v2", true)...)

	if allowed, _, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{"llama-decoder-2-default-0"}, objs...); !allowed {
		t.Fatalf("a v2 source has no peer to pair with; its drain must proceed: %s", reason)
	}
}

// Engines without a protocol label carry the empty protocol and pair with
// anything, so a v2 decoder replacement is capacity from the moment it
// serves and the old decoder's drain proceeds.
func TestEvaluatePairingDrain_EmptyProtocolPeerPairsWithTheReplacement(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	objs := surgingPair(isvc)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 2, 0, "", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 2, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 1, "v2", true)...)

	if allowed, _, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{"llama-decoder-0-default-0"}, objs...); !allowed {
		t.Fatalf("an unlabelled engine pairs with the v2 decoder; the drain must proceed: %s", reason)
	}
}

// attemptRow is an Instance row carrying an Update attempt toward the named
// revision at the given step, in the given phase; a settled row (no step)
// carries no attempt and runs runningRev.
func attemptRow(index int, phase v1beta1.OMENativeInstancePhase, runningRev, step, targetRev string) v1beta1.OMENativeInstanceStatus {
	row := v1beta1.OMENativeInstanceStatus{Index: int32(index), Phase: phase, RunningRevision: runningRev, ServingPodCount: 1}
	if step != "" {
		row.ServingPodCount = 0
		row.TargetRevision = targetRev
		row.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: step, TargetRevision: targetRev}
	}
	return row
}

// Four surging engines, none allowed out of pairing, and four decoders
// recreated one at a time, the decoder's pods slow to start. The first
// engine's v2 replacement is Ready while no decoder serves v2: the
// replacement has no partner and the old engine pod partners three v1
// decoders, so the old pod stays whatever the decoder side is doing: its
// first step in flight with the new pod not created or still starting, that
// step ended by the escalation or failed, no step opened yet, and under an
// engine budget of one. The decoder's steps need nothing from this drain (the start-time
// gate admits them beside the kept pod), and the first decoder pod that
// serves v2 releases it.
func TestEvaluatePairingDrain_SurgingSideWaitsForADrainFirstPeerPodOfTheNewCohort(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	const v1Rev, v2Rev = "llama-decoder-v1", "llama-decoder-v2"
	settled := []v1beta1.OMENativeInstanceStatus{
		attemptRow(1, v1beta1.OMENativeInstanceReady, v1Rev, "", ""),
		attemptRow(2, v1beta1.OMENativeInstanceReady, v1Rev, "", ""),
		attemptRow(3, v1beta1.OMENativeInstanceReady, v1Rev, "", ""),
	}
	fleet := func(engineBudget int, first v1beta1.OMENativeInstanceStatus, firstPod []client.Object) []client.Object {
		objs := []client.Object{
			sizedReplica(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategySurgeThenDrain, 4, engineBudget),
			withRows(sizedReplica(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 4, 1), append([]v1beta1.OMENativeInstanceStatus{first}, settled...)...),
			pairingCR("prod", "llama", v1beta1.DecoderComponent, "v1", "v1"),
			pairingCR("prod", "llama", v1beta1.DecoderComponent, "v2", "v2"),
		}
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 4, 0, "v1", true)...)
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 1, 1, "v2", true)...)
		objs = append(objs, fleetPods(v1beta1.DecoderComponent, 1, 3, 0, "v1", true)...)
		return append(objs, firstPod...)
	}
	source := []string{"llama-engine-0-default-0"}
	recreating := attemptRow(0, v1beta1.OMENativeInstanceUpdating, v1Rev, workloadtypes.UpdateStepDrain, v2Rev)
	newPod := func(ready bool) []client.Object { return fleetPods(v1beta1.DecoderComponent, 0, 1, 0, "v2", ready) }
	parked := recreating
	parked.Phase = v1beta1.OMENativeInstanceFailed
	parked.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: v2Rev}
	cleared := attemptRow(0, v1beta1.OMENativeInstanceFailed, v1Rev, "", "")
	cleared.ServingPodCount = 0
	expired := recreating
	expired.Phase = v1beta1.OMENativeInstanceFailed
	idle := attemptRow(0, v1beta1.OMENativeInstanceReady, v1Rev, "", "")

	for _, tc := range []struct {
		name         string
		engineBudget int
		first        v1beta1.OMENativeInstanceStatus
		firstPod     []client.Object
	}{
		{name: "decoder step in flight with its new pod not created yet", first: recreating},
		{name: "decoder step in flight with its new pod still starting", first: recreating, firstPod: newPod(false)},
		{name: "decoder step ended by the escalation at step Parked", first: parked, firstPod: newPod(false)},
		{name: "decoder step failed with its attempt cleared", first: cleared},
		{name: "decoder step failed by its deadline", first: expired, firstPod: newPod(false)},
		{name: "no decoder step opened yet", first: idle, firstPod: fleetPods(v1beta1.DecoderComponent, 0, 1, 0, "v1", true)},
		{name: "one engine allowed out of pairing", engineBudget: 1, first: recreating},
	} {
		allowed, gate, reason := drainGate(t, isvc, v1beta1.EngineComponent, source, fleet(tc.engineBudget, tc.first, tc.firstPod)...)
		requireHeld(t, allowed, gate, reason, tc.name)
	}
	if allowed, _, reason := drainGate(t, isvc, v1beta1.EngineComponent, source, fleet(0, recreating, newPod(true))...); !allowed {
		t.Fatalf("once the decoder's new pod serves v2 the replacement pairs and the drain proceeds: %s", reason)
	}
}

// Two engines relabelled in place and two surging decoders, none allowed out
// of pairing. The first decoder's v2 replacement is Ready while no engine
// serves v2: the old decoder pod partners both v1 engines, so it stays
// whether the first engine's relabel is in flight, has not started, or
// moves toward another cohort, and leaves once an engine serves v2.
func TestEvaluatePairingDrain_SurgingSideWaitsForAnInPlacePeerPodOfTheNewCohort(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	const v1Rev, v2Rev = "llama-engine-v1", "llama-engine-v2"
	fleet := func(first v1beta1.OMENativeInstanceStatus, enginePods ...client.Object) []client.Object {
		objs := []client.Object{
			withRows(sizedReplica(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategyInPlaceIfPossible, 2, 1),
				first, attemptRow(1, v1beta1.OMENativeInstanceReady, v1Rev, "", "")),
			sizedReplica(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
			pairingCR("prod", "llama", v1beta1.EngineComponent, "v1", "v1"),
			pairingCR("prod", "llama", v1beta1.EngineComponent, "v2", "v2"),
		}
		objs = append(objs, enginePods...)
		objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 2, 0, "v1", true)...)
		return append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 1, "v2", true)...)
	}
	source := []string{"llama-decoder-0-default-0"}
	bothOnV1 := fleetPods(v1beta1.EngineComponent, 0, 2, 0, "v1", true)

	relabelling := attemptRow(0, v1beta1.OMENativeInstanceUpdating, v1Rev, workloadtypes.UpdateStepInPlace, v2Rev)
	allowed, gate, reason := drainGate(t, isvc, v1beta1.DecoderComponent, source, fleet(relabelling, bothOnV1...)...)
	requireHeld(t, allowed, gate, reason, "engine relabel in flight with no v2 engine serving yet")

	idle := attemptRow(0, v1beta1.OMENativeInstanceReady, v1Rev, "", "")
	allowed, gate, reason = drainGate(t, isvc, v1beta1.DecoderComponent, source, fleet(idle, bothOnV1...)...)
	requireHeld(t, allowed, gate, reason, "no engine relabel opened yet")

	elsewhere := attemptRow(0, v1beta1.OMENativeInstanceUpdating, v1Rev, workloadtypes.UpdateStepInPlace, v1Rev)
	allowed, gate, reason = drainGate(t, isvc, v1beta1.DecoderComponent, source, fleet(elsewhere, bothOnV1...)...)
	requireHeld(t, allowed, gate, reason, "engine relabel toward another cohort")

	relabelled := attemptRow(0, v1beta1.OMENativeInstanceReady, v2Rev, "", "")
	oneOnV2 := append(fleetPods(v1beta1.EngineComponent, 0, 1, 0, "v2", true), fleetPods(v1beta1.EngineComponent, 1, 1, 0, "v1", true)...)
	if allowed, _, reason := drainGate(t, isvc, v1beta1.DecoderComponent, source, fleet(relabelled, oneOnV2...)...); !allowed {
		t.Fatalf("once an engine serves v2 the replacement pairs and the drain proceeds: %s", reason)
	}
}

// The revision the leaving pods' Instance moves to cannot be read: the gate
// fails closed with a retryable Pairing hold rather than guess which cohort
// the old pods are traded for.
func TestEvaluatePairingDrain_FailsClosedWhenThePinnedRevisionCannotBeRead(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	objs := []client.Object{
		withRows(sizedReplica(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
			attemptRow(0, v1beta1.OMENativeInstanceUpdating, "llama-engine-v1", workloadtypes.UpdateStepSurge, "llama-engine-v2"),
			attemptRow(1, v1beta1.OMENativeInstanceReady, "llama-engine-v1", "", "")),
		sizedReplica(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 2, 1),
	}
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 2, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 1, 1, "v2", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 2, 0, "v1", true)...)
	c := fakeclient.New(t, fakeclient.WithObjects(objs...),
		fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errors.New("apiserver unavailable")).OnKind(&appsv1.ControllerRevision{}))
	allowed, gate, reason := EvaluatePairingDrain(context.Background(), c, isvc, v1beta1.EngineComponent, forwardTarget(isvc, v1beta1.EngineComponent), GroupDefaults{}, []string{"llama-engine-0-default-0"})
	if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "failing closed") {
		t.Fatalf("an unreadable revision must fail closed with a retryable Pairing hold: allowed=%v gate=%q reason=%s", allowed, gate, reason)
	}
}

// A peer with no lifecycle block updates by the SurgeThenDrain default and is
// waited on; a peer whose replica does not exist is read from its pods alone
// and waited on all the same.
func TestEvaluatePairingDrain_PeerStrategyDefaultsAndUnknownReplica(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	pods := []client.Object{}
	pods = append(pods, fleetPods(v1beta1.EngineComponent, 0, 2, 0, "v1", true)...)
	pods = append(pods, fleetPods(v1beta1.DecoderComponent, 0, 2, 0, "v1", true)...)
	pods = append(pods, fleetPods(v1beta1.DecoderComponent, 0, 1, 1, "v2", true)...)

	withDefault := append([]client.Object{replicaWith(isvc, v1beta1.EngineComponent, "")}, pods...)
	allowed, gate, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{"llama-decoder-0-default-0"}, withDefault...)
	requireHeld(t, allowed, gate, reason, "engine replica with the default strategy")

	allowed, gate, reason = drainGate(t, isvc, v1beta1.DecoderComponent, []string{"llama-decoder-0-default-0"}, pods...)
	requireHeld(t, allowed, gate, reason, "no engine replica to read")
}

func TestEvaluatePairingDrain_FailsClosedWhenThePeerReplicaCannotBeRead(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	var objs []client.Object
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 2, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 2, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 1, "v2", true)...)
	c := fakeclient.New(t, fakeclient.WithObjects(objs...),
		fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errors.New("apiserver unavailable")).OnKind(&v1beta1.InferenceReplica{}))
	allowed, gate, reason := EvaluatePairingDrain(context.Background(), c, isvc, v1beta1.DecoderComponent, forwardTarget(isvc, v1beta1.DecoderComponent), GroupDefaults{}, []string{"llama-decoder-0-default-0"})
	if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "failing closed") {
		t.Fatalf("an unreadable peer replica must fail closed with a retryable Pairing hold: allowed=%v gate=%q reason=%s", allowed, gate, reason)
	}
}

func requireFloorHeld(t *testing.T, allowed bool, gate v1beta1.RolloutHoldGate, reason, why string) {
	t.Helper()
	if allowed {
		t.Fatalf("%s: drain allowed (gate=%q reason=%q)", why, gate, reason)
	}
	if gate != v1beta1.RolloutHoldGatePairing {
		t.Errorf("gate = %q, want Pairing", gate)
	}
	if !strings.Contains(reason, "below its floor") {
		t.Errorf("reason must name the floor the drain would break: %s", reason)
	}
}

// Six engines and two decoders, both surging, none allowed out of pairing.
// The first three engines and the first decoder are already on v2; the
// other three engines still run v1 with no replacement serving yet, and the
// second decoder's v2 replacement is Ready. Retiring that decoder's v1 pod
// would leave the three v1 engines without a partner: 3 of 6 pairable, under
// a floor of 6. The drain waits until each of those engines has a v2
// replacement in rotation; a budget of one lets one of them wait.
func TestEvaluatePairingDrain_6P2D_LastOldDecoderWaitsUntilEveryOldEngineHasAPartner(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	fleet := func(engineBudget int) []client.Object {
		objs := []client.Object{
			sizedReplica(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategySurgeThenDrain, 6, engineBudget),
			sizedReplica(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
		}
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 3, 1, "v2", true)...)
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 3, 3, 0, "v1", true)...)
		objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 1, "v2", true)...)
		objs = append(objs, fleetPods(v1beta1.DecoderComponent, 1, 1, 0, "v1", true)...)
		objs = append(objs, fleetPods(v1beta1.DecoderComponent, 1, 1, 1, "v2", true)...)
		return objs
	}
	source := []string{"llama-decoder-1-default-0"}

	allowed, gate, reason := drainGate(t, isvc, v1beta1.DecoderComponent, source, fleet(0)...)
	requireFloorHeld(t, allowed, gate, reason, "last v1 decoder while three engines still speak only v1")
	if !strings.Contains(reason, "engine") || !strings.Contains(reason, "3 pairable") {
		t.Errorf("the hold must say which side falls short and by how much: %s", reason)
	}

	// Every v1 engine has a v2 replacement in rotation: no engine loses its
	// partner and the decoder's drain proceeds.
	withReplacements := append(fleet(0), fleetPods(v1beta1.EngineComponent, 3, 3, 1, "v2", true)...)
	if allowed, _, reason := drainGate(t, isvc, v1beta1.DecoderComponent, source, withReplacements...); !allowed {
		t.Fatalf("with a v2 replacement serving on every v1 engine the drain must proceed: %s", reason)
	}
	// Replacements that are not Ready are not partners yet.
	pending := append(fleet(0), fleetPods(v1beta1.EngineComponent, 3, 3, 1, "v2", false)...)
	allowed, gate, reason = drainGate(t, isvc, v1beta1.DecoderComponent, source, pending...)
	requireFloorHeld(t, allowed, gate, reason, "replacements still starting")

	// With one engine allowed out of pairing, two replacements out of three
	// are enough; none is not.
	twoOfThree := append(fleet(1), fleetPods(v1beta1.EngineComponent, 3, 2, 1, "v2", true)...)
	if allowed, _, reason := drainGate(t, isvc, v1beta1.DecoderComponent, source, twoOfThree...); !allowed {
		t.Fatalf("a budget of one lets one engine wait for its partner: %s", reason)
	}
	allowed, gate, reason = drainGate(t, isvc, v1beta1.DecoderComponent, source, fleet(1)...)
	requireFloorHeld(t, allowed, gate, reason, "three engines short under a budget of one")

	// The old engines' own drains never fall under the floor: each keeps
	// its Instance paired through the replacement, and both decoders still
	// have a partner.
	if allowed, _, reason := drainGate(t, isvc, v1beta1.EngineComponent, []string{"llama-engine-3-default-0"}, withReplacements...); !allowed {
		t.Fatalf("an old engine whose replacement pairs may leave: %s", reason)
	}
}

// Two surging engines, none allowed out of pairing, and two decoders
// recreated one at a time. The first engine's v2 replacement is Ready while
// the first decoder's v2 pod is still starting: no decoder serves v2 and
// the old engine pod partners the second decoder, so the drain waits for a
// decoder pod of v2, under an engine budget of one as well; once the
// recreated decoder serves, it goes.
func TestEvaluatePairingDrain_SurgingEngineWaitsForTheDecoderAlreadyRecreating(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	fleet := func(engineBudget int, decoderReady bool) []client.Object {
		objs := []client.Object{
			sizedReplica(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategySurgeThenDrain, 2, engineBudget),
			withRows(sizedReplica(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 2, 1),
				attemptRow(0, v1beta1.OMENativeInstanceUpdating, "llama-decoder-v1", workloadtypes.UpdateStepDrain, "llama-decoder-v2"),
				attemptRow(1, v1beta1.OMENativeInstanceReady, "llama-decoder-v1", "", "")),
			pairingCR("prod", "llama", v1beta1.DecoderComponent, "v2", "v2"),
		}
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 2, 0, "v1", true)...)
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 1, 1, "v2", true)...)
		objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 0, "v2", decoderReady)...)
		objs = append(objs, fleetPods(v1beta1.DecoderComponent, 1, 1, 0, "v1", true)...)
		return objs
	}
	source := []string{"llama-engine-0-default-0"}

	allowed, gate, reason := drainGate(t, isvc, v1beta1.EngineComponent, source, fleet(0, false)...)
	requireHeld(t, allowed, gate, reason, "engine replacement with no v2 decoder serving yet")
	if allowed, _, reason := drainGate(t, isvc, v1beta1.EngineComponent, source, fleet(0, true)...); !allowed {
		t.Fatalf("once the recreated decoder serves v2 the engine's replacement pairs and the drain proceeds: %s", reason)
	}
	// The rule reads partners, not the floor: an engine budget of one
	// keeps the old pod as well.
	allowed, gate, reason = drainGate(t, isvc, v1beta1.EngineComponent, source, fleet(1, false)...)
	requireHeld(t, allowed, gate, reason, "engine replacement with no v2 decoder serving yet, one engine allowed out of pairing")

	// A single drain-first decoder: while its only pod still serves and its
	// step is in flight the engine waits, like above; once that pod is down
	// no pair is left to protect and the engine's drain proceeds, the
	// window that decoder's recreate costs without pairing.
	single := func(decoderServing bool) []client.Object {
		objs := []client.Object{
			sizedReplica(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
			withRows(sizedReplica(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 1, 1),
				attemptRow(0, v1beta1.OMENativeInstanceUpdating, "llama-decoder-v1", workloadtypes.UpdateStepDrain, "llama-decoder-v2")),
			pairingCR("prod", "llama", v1beta1.DecoderComponent, "v2", "v2"),
		}
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 2, 0, "v1", true)...)
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 1, 1, "v2", true)...)
		return append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 0, "v1", decoderServing)...)
	}
	allowed, gate, reason = drainGate(t, isvc, v1beta1.EngineComponent, source, single(true)...)
	requireHeld(t, allowed, gate, reason, "lone decoder still serving with its step in flight")
	if allowed, _, reason := drainGate(t, isvc, v1beta1.EngineComponent, source, single(false)...); !allowed {
		t.Fatalf("with the lone decoder's pod down there is no pair to protect; the drain must proceed: %s", reason)
	}
}

// The transition reversed: the protocol went v1 to v2 and back to v1 while
// three of six engines and one of two decoders had moved to v2. The roll
// target is the v1 revision again, so the decoder on v2 surges a v1
// replacement. Retiring its v2 pod would leave the three v2 engines with no
// partner, 3 of 6 under a floor of 6, so the drain is held on the pairing
// gate until those engines have v1 replacements in rotation.
func TestEvaluatePairingDrain_ThenBack_HoldsTheOldProtocolUntilTheOtherSideHasMovedBack(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v1")
	stable := pairingCR(isvc.Namespace, isvc.Name, v1beta1.DecoderComponent, "stable", "v1")
	objs := []client.Object{
		sizedReplica(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategySurgeThenDrain, 6, 0),
		sizedReplica(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
	}
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 3, 1, "v2", true)...)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 3, 3, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 1, "v2", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 1, 1, 0, "v1", true)...)
	source := []string{"llama-decoder-0-default-1"}

	c := fakeclient.New(t, fakeclient.WithObjects(objs...))
	allowed, gate, reason := EvaluatePairingDrain(context.Background(), c, isvc, v1beta1.DecoderComponent, stable, GroupDefaults{}, source)
	requireFloorHeld(t, allowed, gate, reason, "the last v2 decoder while three engines still speak v2")
	if !strings.Contains(reason, `transition to "v1"`) {
		t.Errorf("the hold must name the way back as the transition: %s", reason)
	}

	back := append(objs, fleetPods(v1beta1.EngineComponent, 0, 3, 0, "v1", true)...)
	c = fakeclient.New(t, fakeclient.WithObjects(back...))
	if allowed, _, reason := EvaluatePairingDrain(context.Background(), c, isvc, v1beta1.DecoderComponent, stable, GroupDefaults{}, source); !allowed {
		t.Fatalf("with a v1 replacement serving on every v2 engine the way back proceeds: %s", reason)
	}
}

// A group edit during a protocol change preserves the required number of partners.

// A group edit while a run is open never switches the pairing gates off in
// the middle of a pairing-protocol change. The gates read the members the
// run recorded, so a member added to or removed from the group changes
// nothing for them until the next run, and a group that shares no member
// with any spec group any more is still read by the two pairing gates from
// the recorded plan until the run closes.

// groupEdits are the operator's edits of the rollout block after the run
// recorded a group over the engine and the decoder.
var groupEdits = []struct {
	name  string
	apply func(spec *v1beta1.RolloutSpec)
}{
	{name: "the router added to the group", apply: func(spec *v1beta1.RolloutSpec) {
		spec.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent}
	}},
	{name: "the decoder removed from the group", apply: func(spec *v1beta1.RolloutSpec) {
		spec.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
	}},
	{name: "the group removed", apply: func(spec *v1beta1.RolloutSpec) { spec.Groups = nil }},
}

// pairingGroupKinds are the two progressions a group over the engine and
// the decoder rolls under while the pairing gates pace a protocol change.
var pairingGroupKinds = []struct {
	name    string
	rolling bool
}{{name: "blueGreen"}, {name: "rollingUpdate", rolling: true}}

// pairingServiceUnder is pairingISVC with its group declared under the
// given progression and the run recorded over it.
func pairingServiceUnder(rolling bool, protocol string) *v1beta1.InferenceService {
	isvc := pairingISVC(protocol)
	if rolling {
		isvc.Spec.Rollout.Groups[0].BlueGreen = nil
		isvc.Spec.Rollout.Groups[0].RollingUpdate = &v1beta1.GroupRollingUpdate{}
		isvc.Status.Rollout.ActiveRun.Plan.Groups[0].Group = *isvc.Spec.Rollout.Groups[0].DeepCopy()
	}
	return isvc
}

// sixTwoLastOldDecoder is the picture of six engines and two decoders, both
// surging with none allowed out of pairing, half way through a protocol
// change from v1 to v2: the first three engines and the first decoder are
// on v2, the other three engines still run v1 with no replacement serving,
// and the second decoder's v2 replacement is Ready. Retiring that decoder's
// v1 pod would leave the three v1 engines without a partner, 3 of 6
// pairable under a pairable minimum of 6.
func sixTwoLastOldDecoder(isvc *v1beta1.InferenceService) []client.Object {
	objs := []client.Object{
		sizedReplica(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategySurgeThenDrain, 6, 0),
		sizedReplica(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
	}
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 3, 1, "v2", true)...)
	objs = append(objs, fleetPods(v1beta1.EngineComponent, 3, 3, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, 1, 1, "v2", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 1, 1, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, 1, 1, 1, "v2", true)...)
	return objs
}

// requireMinimumHeld reads a drain answer as the Pairing hold that keeps the
// engine side at its pairable minimum: 3 of 6 engines pairable under a
// minimum of 6.
func requireMinimumHeld(t *testing.T, allowed bool, gate v1beta1.RolloutHoldGate, reason, why string) {
	t.Helper()
	if allowed {
		t.Fatalf("%s: drain allowed (gate=%q reason=%q)", why, gate, reason)
	}
	if gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "engine with 3 pairable serving Instance(s), below its") || !strings.Contains(reason, "of 6 (desired 6 minus maxUnavailable 0)") {
		t.Errorf("%s: the hold must name the engine's shortfall against the recorded minimum under the Pairing gate; got gate=%q reason=%q", why, gate, reason)
	}
}

// Cells: run/Open/spec.planEdit[membersChanged]/before, run/Open/spec.planEdit[allGroupsRemoved]/before, coordination/Shifting/pairing.drainHeld[belowMinimum]/before, coordination/Shifting/spec.groupEdited[memberAdded]/before, coordination/Shifting/spec.groupEdited[memberRemoved]/before, coordination/Shifting/spec.groupEdited[groupRemoved]/before
func TestEvaluatePairingDrain_AGroupEditMidRunKeepsThePairableMinimumOfAProtocolChange(t *testing.T) {
	t.Parallel()
	dec := v1beta1.DecoderComponent
	source := []string{"llama-decoder-1-default-0"}
	for _, kind := range pairingGroupKinds {
		for _, edit := range groupEdits {
			t.Run(kind.name+"/"+edit.name, func(t *testing.T) {
				isvc := pairingServiceUnder(kind.rolling, "v2")
				fleet := sixTwoLastOldDecoder(isvc)
				allowed, gate, reason := drainGate(t, isvc, dec, source, fleet...)
				requireMinimumHeld(t, allowed, gate, reason, "the last v1 decoder under the recorded group")

				edit.apply(isvc.Spec.Rollout)
				allowed, gate, reason = drainGate(t, isvc, dec, source, fleet...)
				requireMinimumHeld(t, allowed, gate, reason, "the same drain after "+edit.name)

				gateCtx := ResolveGateContextWithDefaults(context.Background(), fakeclient.New(t, fakeclient.WithObjects(fleet...)), isvc, dec, GroupDefaults{})
				if gateCtx.ShortCircuit || gateCtx.Hold {
					t.Fatalf("after %s the decoder must still read a group for the pairing gates; got short=%v (%q) hold=%v", edit.name, gateCtx.ShortCircuit, gateCtx.ShortReason, gateCtx.Hold)
				}
				if got := gateCtx.Group.Components; len(got) != 2 || !groupPairsEngineAndDecoder(gateCtx.Group) {
					t.Fatalf("after %s the gates must read the members the run recorded; got %v", edit.name, got)
				}
				wantScope := CoordinationGroup
				if isvc.Spec.Rollout == nil || len(isvc.Spec.Rollout.Groups) == 0 {
					wantScope = RecordedGroupPairing
				}
				if gateCtx.Scope != wantScope {
					t.Fatalf("after %s the group's scope reads %d, want %d", edit.name, gateCtx.Scope, wantScope)
				}
			})
		}
	}

	t.Run("the recorded reading ends with the run", func(t *testing.T) {
		isvc := pairingServiceUnder(false, "v2")
		fleet := sixTwoLastOldDecoder(isvc)
		isvc.Spec.Rollout.Groups = nil
		isvc.Status.Rollout = nil
		allowed, _, reason := drainGate(t, isvc, dec, source, fleet...)
		if !allowed || reason != "no coordination groups" {
			t.Fatalf("with the run closed and no group declared nothing pairs the sides; got allowed=%v reason=%q", allowed, reason)
		}
	})
}

// Cells: run/Open/spec.planEdit[membersChanged]/before, run/Open/spec.planEdit[allGroupsRemoved]/before, coordination/Shifting/spec.groupEdited[memberAdded]/before, coordination/Shifting/spec.groupEdited[groupRemoved]/before
func TestCheckPairing_AGroupEditMidRunKeepsTheStartTimePairableMinimumOfAProtocolChange(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	for _, kind := range pairingGroupKinds {
		for _, edit := range groupEdits {
			t.Run(kind.name+"/"+edit.name, func(t *testing.T) {
				isvc := pairingServiceUnder(kind.rolling, "proto-b")
				halfway := []client.Object{
					pairingCR("prod", "llama", eng, "ea", "proto-a"),
					pairingCR("prod", "llama", eng, "eb", "proto-b"),
					pairingCR("prod", "llama", dec, "da", "proto-a"),
					pairingCR("prod", "llama", dec, "db", "proto-b"),
					sizedPairingIR("prod", "llama", eng, servingInstances("llama", eng, "eb", "ea"), v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
					sizedPairingIR("prod", "llama", dec, servingInstances("llama", dec, "db", "da"), v1beta1.UpdateStrategyRecreatePod, 2, 1),
				}
				gate := pairingGate(t, isvc, dec, halfway...)
				if ok, reason := gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0); ok || !strings.Contains(reason, "engine with 1 pairable") {
					t.Fatalf("recreating the last proto-a decoder must wait while an engine still speaks only proto-a; got ok=%v reason=%q", ok, reason)
				}
				edit.apply(isvc.Spec.Rollout)
				gate = pairingGate(t, isvc, dec, halfway...)
				ok, reason := gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
				if ok || !strings.Contains(reason, "engine with 1 pairable") {
					t.Fatalf("after %s the same start must still wait on the engine's pairable minimum; got ok=%v reason=%q", edit.name, ok, reason)
				}
			})
		}
	}
}

// Partner availability governs draining throughout the rollout.

// The drain-time pairing gate read beside the group phase. The gate keeps a
// surging pairing member's old pod in rotation after its replacement
// serves, or the replacement itself once the roll target has moved past the
// revision its surge attempt moves to, while the pod it would retire is the
// partner the other side cannot do without. The group phase is computed from
// the same pods and the same replica rows, so each case names the phase the
// coordination pass writes at the moment the gate answers.

// drainInstance is one Instance of a pairing side at the moment the gate is
// asked: the pairing protocol its old pod (ordinal 0) and its new pod
// (ordinal 1) speak, whether each is Ready, and what its row says about the
// roll. A protocol of "" is no pod on that ordinal.
type drainInstance struct {
	old, new           string
	oldReady, newReady bool
	// promoted rests the row on the revision of its new pod, the old pod
	// gone; surgeTo keeps a surge attempt open toward the named revision
	// hash, the old pod still in rotation beside the replacement.
	promoted bool
	surgeTo  string
	// failed reads the row Failed, its attempt spent and no pod left.
	failed bool
}

// drainSide is one pairing side: its update strategy, its own budgets and
// its Instances in index order.
type drainSide struct {
	strategy       v1beta1.UpdateStrategyType
	maxUnavailable int
	maxSurge       int
	instances      []drainInstance
}

// drainPicture is a service mid-change with both pairing sides, under the
// protocol the spec now names.
type drainPicture struct {
	protocol string
	engine   drainSide
	decoder  drainSide
	// paused sets the pause annotation the coordination pass reads ahead
	// of every member fact.
	paused bool
	// rollingUpdate reads the phase under a rollingUpdate group instead of
	// a blueGreen one; admission lets a pairing-protocol change roll under
	// either, as long as the one group lists both sides.
	rollingUpdate bool
}

// drainHash names the revision hash a pairing protocol was minted under:
// the spec's protocol is the roll target, the others keep their own name.
func drainHash(protocol, target string) string {
	if protocol == target {
		return "target"
	}
	return strings.TrimPrefix(protocol, "pair-")
}

// drainRevisions are the ControllerRevisions of both sides for every
// protocol the picture names, the roll target among them.
func drainRevisions(p drainPicture) []client.Object {
	var out []client.Object
	for _, comp := range pairingComponents {
		for _, proto := range []string{"pair-v1", "pair-v2", "pair-v3"} {
			if proto == p.protocol {
				continue
			}
			out = append(out, pairingCR("prod", "llama", comp, drainHash(proto, p.protocol), proto))
		}
		out = append(out, pairingCR("prod", "llama", comp, "target", p.protocol))
	}
	return out
}

// drainPods are the routable pods of one side, named the way Render names
// them, each carrying its protocol and its readiness.
func drainPods(comp v1beta1.ComponentType, side drainSide) []client.Object {
	var out []client.Object
	for i, inst := range side.instances {
		if inst.old != "" {
			out = append(out, drainPod("llama", comp, fmt.Sprintf("llama-%s-%d-default-0", comp, i), "default", inst.old, inst.oldReady))
		}
		if inst.new != "" {
			out = append(out, drainPod("llama", comp, fmt.Sprintf("llama-%s-%d-default-1", comp, i), "default", inst.new, inst.newReady))
		}
	}
	return out
}

// drainReplica is one side's InferenceReplica as the replica controller
// publishes it for the picture: the spec's count and budgets, the roll from
// the pair-v1 revision to the target, one row per Instance, and the
// counters the coordination pass reads. UpdatedReplicas counts the rows
// resting on the target revision and UpdatedReadyReplicas those whose pod
// is Ready, the reading of TakeInlineV1Publication; a row promoted onto a
// revision the target has since moved past counts for neither.
func drainReplica(comp v1beta1.ComponentType, p drainPicture, side drainSide) *v1beta1.InferenceReplica {
	rev := func(hash string) string { return "llama-" + string(comp) + "-" + hash }
	ir := pairingIR("prod", "llama", comp, nil)
	ir.Spec.Replicas = ptr.To(int32(len(side.instances)))
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type: side.strategy,
		RollingUpdate: &v1beta1.RollingUpdate{
			MaxUnavailable: ptr.To(intstr.FromInt(side.maxUnavailable)),
			MaxSurge:       ptr.To(intstr.FromInt(side.maxSurge)),
		},
	}}
	ir.Status.CurrentRevision = rev("v1")
	ir.Status.UpdateRevision = rev("target")
	ir.Status.Replicas = int32(len(side.instances))
	for i, inst := range side.instances {
		row := v1beta1.OMENativeInstanceStatus{Index: int32(i), Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rev("v1")}
		switch {
		case inst.failed:
			row.Phase = v1beta1.OMENativeInstanceFailed
			row.TargetRevision = rev("target")
		case inst.promoted:
			row.RunningRevision = rev(drainHash(inst.new, p.protocol))
			row.PodCount, row.ReadyPodCount, row.ServingPodCount = 1, ready(inst.newReady), ready(inst.newReady)
		case inst.surgeTo != "":
			row.Phase = v1beta1.OMENativeInstanceUpdating
			row.TargetRevision = rev("target")
			row.PodCount = 2
			row.ReadyPodCount = ready(inst.oldReady) + ready(inst.newReady)
			row.ServingPodCount = row.ReadyPodCount
			row.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: rev(inst.surgeTo)}
		default:
			row.PodCount, row.ReadyPodCount, row.ServingPodCount = 1, ready(inst.oldReady), ready(inst.oldReady)
		}
		if row.RunningRevision == rev("target") {
			ir.Status.UpdatedReplicas++
			if inst.newReady {
				ir.Status.UpdatedReadyReplicas++
			}
		}
		if row.ReadyPodCount > 0 {
			ir.Status.ReadyReplicas++
			ir.Status.ServingReplicas++
		}
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, row)
	}
	return ir
}

func ready(b bool) int32 {
	if b {
		return 1
	}
	return 0
}

// drainObjects is everything the gate and the phase read for the picture:
// both replicas, every revision and every pod.
func drainObjects(p drainPicture) []client.Object {
	objs := drainRevisions(p)
	objs = append(objs, drainReplica(v1beta1.EngineComponent, p, p.engine), drainReplica(v1beta1.DecoderComponent, p, p.decoder))
	objs = append(objs, drainPods(v1beta1.EngineComponent, p.engine)...)
	return append(objs, drainPods(v1beta1.DecoderComponent, p.decoder)...)
}

// drainGroupPhase is the phase the coordination pass computes for the
// picture under a blueGreen group, or a rollingUpdate group when the picture
// asks for one: each side's counters as its replica publishes them and its
// pods counted per revision, as the pass lists them.
func drainGroupPhase(p drainPicture) v1beta1.CoordinationPhase {
	policy := v1beta1.CoordinationPolicyBlueGreen
	if p.rollingUpdate {
		policy = v1beta1.CoordinationPolicyRollingUpdate
	}
	obs := GroupObservation{
		Group:        ResolvedGroup{Name: "0", Policy: policy, Components: pairingComponents},
		Components:   map[v1beta1.ComponentType]ComponentObservation{},
		PausedGlobal: p.paused,
	}
	for comp, side := range map[v1beta1.ComponentType]drainSide{v1beta1.EngineComponent: p.engine, v1beta1.DecoderComponent: p.decoder} {
		pods := map[string]int32{}
		for _, obj := range drainPods(comp, side) {
			pods[obj.GetLabels()[query.LabelRevisionHash]]++
		}
		obs.Components[comp] = buildComponentObservation(&drainReplica(comp, p, side).Status, comp, pods, 0)
	}
	return ComputeTransition(obs).Phase
}

// surgeSide is a side that surges, none of its Instances allowed out of
// pairing unless maxUnavailable says otherwise.
func surgeSide(maxUnavailable, maxSurge int, instances ...drainInstance) drainSide {
	return drainSide{strategy: v1beta1.UpdateStrategySurgeThenDrain, maxUnavailable: maxUnavailable, maxSurge: maxSurge, instances: instances}
}

// repeat is n copies of one Instance shape.
func repeat(n int, inst drainInstance) []drainInstance {
	out := make([]drainInstance, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, inst)
	}
	return out
}

// TestEvaluatePairingDrain_HoldsWhateverPhaseTheGroupReads asks the drain
// gate about a pod leaving rotation in the pictures a pairing-protocol
// change passes through, and reads the group phase off the same pictures.
// Three reasons keep a pod, in the gate's order:
//
//   - noPartner: the replacement cannot pair yet, because no serving pod of
//     the other side runs the new protocol, while the old pod still pairs.
//     12 prefill beside 8 decode, both surging: the first new decode serves
//     before any new prefill (the group reads Surging); the first new prefill
//     served and then lost its pod (Waiting).
//   - belowMinimum: the drain would leave a side with fewer pairable serving
//     Instances than its pairable minimum, its desired count less its
//     maxUnavailable. 6 prefill with none allowed out beside 2 decode: the
//     second decode's old pod is the last partner of the three old prefill,
//     while the first new prefill still waits to leave its own old pod behind
//     (Surging), while one promoted prefill is not Ready (Waiting), and while
//     every new pod is Ready (Shifting; the same picture under a rollingUpdate
//     group, the step between two batches, reads ScalingDown).
//   - lastPair: the pod is the last keeping any serving engine and decoder
//     pair serving. A second protocol change lands while the first is half
//     done: the decode's replacement on the middle protocol is the only
//     partner of the engines on it, so the roll's attempt to retire that
//     replacement is held (Surging; Waiting once an Instance of each side
//     rests on the newest protocol with the decode's pod not yet Ready).
//
// A Failed row of either side turns the group Failed and changes no answer.
//
// A pause turns the group Paused and reaches one question of the gate: a
// paused Component starts no step, so no old pod is asked about, but the
// retire of a replacement the roll target has moved past is not a step,
// and the pass asks the gate about that replacement before taking it out.
// The second change under a pause: the decode's replacement on the middle
// protocol is the only partner of the engines resting on it, so it stays
// for the pairable minimum of three engines with one allowed out
// (belowMinimum) or as the last pair of one engine (lastPair); its own
// cohort is the one it is traded for, so the no-partner reason cannot name
// it.
//
// Cells: coordination/Surging/pairing.drainHeld[noPartner]/before, coordination/Surging/pairing.drainHeld[belowMinimum]/before, coordination/Surging/pairing.drainHeld[lastPair]/before, coordination/Waiting/pairing.drainHeld[noPartner]/before, coordination/Waiting/pairing.drainHeld[belowMinimum]/before, coordination/Waiting/pairing.drainHeld[lastPair]/before, coordination/Shifting/pairing.drainHeld[belowMinimum]/before, coordination/ScalingDown/pairing.drainHeld[belowMinimum]/before, coordination/Failed/pairing.drainHeld[noPartner]/before, coordination/Failed/pairing.drainHeld[belowMinimum]/before, coordination/Failed/pairing.drainHeld[lastPair]/before, coordination/Paused/pairing.drainHeld[belowMinimum]/before, coordination/Paused/pairing.drainHeld[lastPair]/before
func TestEvaluatePairingDrain_HoldsWhateverPhaseTheGroupReads(t *testing.T) {
	t.Parallel()
	dec := v1beta1.DecoderComponent
	oldServing := drainInstance{old: "pair-v1", oldReady: true}
	newServing := drainInstance{new: "pair-v2", newReady: true, promoted: true}
	newUnready := drainInstance{new: "pair-v2", promoted: true}
	replacementServing := drainInstance{old: "pair-v1", oldReady: true, new: "pair-v2", newReady: true, surgeTo: "target"}
	replacementStarting := drainInstance{old: "pair-v1", oldReady: true, new: "pair-v2", surgeTo: "target"}
	spent := drainInstance{failed: true}

	// The first protocol change on the reference shape: 12 prefill surging
	// two at a time beside 8 decode surging one at a time.
	twelveEight := func(engine, decoder []drainInstance) drainPicture {
		return drainPicture{protocol: "pair-v2", engine: surgeSide(1, 2, engine...), decoder: surgeSide(1, 1, decoder...)}
	}
	// The first protocol change on 6 prefill, none allowed out of pairing,
	// beside 2 decode.
	sixTwo := func(engine, decoder []drainInstance) drainPicture {
		return drainPicture{protocol: "pair-v2", engine: surgeSide(0, 2, engine...), decoder: surgeSide(1, 1, decoder...)}
	}
	// A second protocol change, pair-v2 to pair-v3, while the first is half
	// done: the decode's first surge still moves to pair-v2 with its
	// replacement serving beside its old pair-v1 pod.
	middle := drainInstance{old: "pair-v1", oldReady: true, new: "pair-v2", newReady: true, surgeTo: "v2"}
	onMiddle := drainInstance{new: "pair-v2", newReady: true, promoted: true}
	secondChange := func(engine, decoder []drainInstance) drainPicture {
		return drainPicture{protocol: "pair-v3", engine: surgeSide(1, 1, engine...), decoder: surgeSide(1, 1, decoder...)}
	}
	paused := func(p drainPicture) drainPicture {
		p.paused = true
		return p
	}
	// The gate's words for a drain that would leave a side under its
	// pairable minimum.
	belowMinimum := "below its floor"
	rolling := func(p drainPicture) drainPicture {
		p.rollingUpdate = true
		return p
	}

	cases := []struct {
		name    string
		picture drainPicture
		leaving string // the pod the gate is asked about
		phase   v1beta1.CoordinationPhase
		reason  string // the words of the gate's reason
	}{
		{
			name:    "Surging/noPartner",
			picture: twelveEight(append(repeat(2, replacementStarting), repeat(10, oldServing)...), append([]drainInstance{replacementServing}, repeat(7, oldServing)...)),
			leaving: "llama-decoder-0-default-0", phase: v1beta1.CoordinationPhaseSurging, reason: "cannot pair",
		},
		{
			name:    "Surging/belowMinimum",
			picture: sixTwo(append([]drainInstance{replacementServing}, repeat(5, oldServing)...), []drainInstance{newServing, replacementServing}),
			leaving: "llama-decoder-1-default-0", phase: v1beta1.CoordinationPhaseSurging, reason: belowMinimum,
		},
		{
			name:    "Surging/lastPair",
			picture: secondChange([]drainInstance{onMiddle}, []drainInstance{middle, oldServing}),
			leaving: "llama-decoder-0-default-1", phase: v1beta1.CoordinationPhaseSurging, reason: "would leave no pairable serving engine+decoder pair",
		},
		{
			name:    "Waiting/noPartner",
			picture: twelveEight(append([]drainInstance{newUnready}, repeat(11, oldServing)...), append([]drainInstance{newServing, replacementServing}, repeat(6, oldServing)...)),
			leaving: "llama-decoder-1-default-0", phase: v1beta1.CoordinationPhaseWaiting, reason: "cannot pair",
		},
		{
			name:    "Waiting/belowMinimum",
			picture: sixTwo(append([]drainInstance{newServing, newServing, newUnready}, repeat(3, oldServing)...), []drainInstance{newServing, replacementServing}),
			leaving: "llama-decoder-1-default-0", phase: v1beta1.CoordinationPhaseWaiting, reason: belowMinimum,
		},
		{
			name: "Waiting/lastPair",
			picture: secondChange(
				[]drainInstance{{new: "pair-v3", newReady: true, promoted: true}, onMiddle},
				[]drainInstance{middle, oldServing, {new: "pair-v3", promoted: true}}),
			leaving: "llama-decoder-0-default-1", phase: v1beta1.CoordinationPhaseWaiting, reason: "would leave no pairable serving engine+decoder pair",
		},
		{
			name:    "Shifting/belowMinimum",
			picture: sixTwo(append(repeat(3, newServing), repeat(3, oldServing)...), []drainInstance{newServing, replacementServing}),
			leaving: "llama-decoder-1-default-0", phase: v1beta1.CoordinationPhaseShifting, reason: belowMinimum,
		},
		{
			name:    "ScalingDown/belowMinimum",
			picture: rolling(sixTwo(append(repeat(3, newServing), repeat(3, oldServing)...), []drainInstance{newServing, replacementServing})),
			leaving: "llama-decoder-1-default-0", phase: v1beta1.CoordinationPhaseScalingDown, reason: belowMinimum,
		},
		{
			name:    "Failed/noPartner",
			picture: twelveEight(append(repeat(2, replacementStarting), repeat(10, oldServing)...), append(append([]drainInstance{replacementServing}, repeat(6, oldServing)...), spent)),
			leaving: "llama-decoder-0-default-0", phase: v1beta1.CoordinationPhaseFailed, reason: "cannot pair",
		},
		{
			name:    "Failed/belowMinimum",
			picture: sixTwo(append(append([]drainInstance{replacementServing}, repeat(4, oldServing)...), spent), []drainInstance{newServing, replacementServing}),
			leaving: "llama-decoder-1-default-0", phase: v1beta1.CoordinationPhaseFailed, reason: belowMinimum,
		},
		{
			name:    "Failed/lastPair",
			picture: secondChange([]drainInstance{onMiddle}, []drainInstance{middle, spent}),
			leaving: "llama-decoder-0-default-1", phase: v1beta1.CoordinationPhaseFailed, reason: "would leave no pairable serving engine+decoder pair",
		},
		{
			name:    "Paused/belowMinimum",
			picture: paused(drainPicture{protocol: "pair-v3", engine: surgeSide(1, 1, onMiddle, onMiddle, onMiddle), decoder: surgeSide(1, 1, middle, oldServing)}),
			leaving: "llama-decoder-0-default-1", phase: v1beta1.CoordinationPhasePaused, reason: "with 0 pairable serving Instance(s)",
		},
		{
			name:    "Paused/lastPair",
			picture: paused(secondChange([]drainInstance{onMiddle}, []drainInstance{middle, oldServing})),
			leaving: "llama-decoder-0-default-1", phase: v1beta1.CoordinationPhasePaused, reason: "would leave no pairable serving engine+decoder pair",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := drainGroupPhase(tc.picture); got != tc.phase {
				t.Fatalf("group phase %q, want %q", got, tc.phase)
			}
			isvc := pairingISVC(tc.picture.protocol)
			allowed, gate, reason := drainGate(t, isvc, dec, []string{tc.leaving}, drainObjects(tc.picture)...)
			if allowed || gate != v1beta1.RolloutHoldGatePairing {
				t.Fatalf("allowed=%v gate=%q reason=%q, want a Pairing hold", allowed, gate, reason)
			}
			if !strings.Contains(reason, tc.reason) {
				t.Errorf("reason %q, want it to say %q", reason, tc.reason)
			}
		})
	}
}

// An in-place prefill change waits for a decoder on the final protocol.

// A service of one prefill patched in place beside one decoder that
// surges changes its pairing protocol twice: pair-v1 to pair-v2, and to
// pair-v3 the moment the first new decode pod serves. The prefill's patch
// flips its only pod to the newest protocol in one step, so it may run
// only when a decoder already serves that protocol; a prefill on pair-v3
// beside a decoder on pair-v2 would leave the service with no pair until
// the decoder's next replacement serves. The old decode pod is what keeps
// the pair through both changes: the drain gate holds it while no
// prefill serves the protocol its replacement speaks, and the start-time
// gate holds the prefill's patch while the patch would leave no pair.
//
// The walk, picture by picture: the first replacement serves pair-v2
// beside the kept pod and the prefill's patch to pair-v2 is admitted; the
// second change lands first, so the prefill's patch, now to pair-v3, is
// held, the old pod stays, and the replacement on pair-v2, which pairs with
// nothing, may leave; the decoder's surge toward pair-v3 is admitted on the
// settled pair; the pair-v3 replacement serves beside the kept pod and the
// prefill's patch is admitted while the old pod still stays; the prefill
// serves pair-v3 and the old pod may leave. On the settled pair, with
// nothing in flight, the decoder's surge is the one start that keeps the
// pair, so the prefill's patch waits for it: behind the decoder's batch
// when the decoder is named first, and under the pairing gate when no side
// is.
func TestPairingGates_SecondChangeOnOneByOne_PrefillWaitsForADecoderOfTheFinalProtocol(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	inPlace, surge := v1beta1.UpdateStrategyInPlaceIfPossible, v1beta1.UpdateStrategySurgeThenDrain
	oldPod, replacement := "llama-decoder-0-default-0", "llama-decoder-0-default-1"
	chart := GroupDefaults{RatioTolerancePercent: ptr.To(int32(5)), PrefillDecode: PrefillDecodeRules{KeepRatio: true, FirstSide: dec}}

	// decoder is the surging side's replica: one Instance, maxSurge 1, none
	// allowed out of pairing, its row as given.
	decoder := func(row v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
		ir := rolledPairingIR(dec, surge, 1, 0, "v1")
		ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(1))
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{row}
		return ir
	}
	// prefill is the in-place side's replica: one Instance serving the
	// given revision, maxUnavailable 1.
	prefill := func(hash string) *v1beta1.InferenceReplica {
		return rolledPairingIR(eng, inPlace, 1, 1, hash)
	}
	pods := func(prefillProto, replacementProto string) []client.Object {
		out := []client.Object{
			drainPod("llama", eng, "llama-engine-0-default-0", "default", prefillProto, true),
			drainPod("llama", dec, oldPod, "default", "pair-v1", true),
		}
		if replacementProto != "" {
			out = append(out, drainPod("llama", dec, replacement, "default", replacementProto, true))
		}
		return out
	}
	picture := func(isvc *v1beta1.InferenceService, prefillHash, prefillProto string, row v1beta1.OMENativeInstanceStatus, replacementProto string) []client.Object {
		objs := append(threeCohortCRs(isvc.Spec.RolloutPairingProtocol()), prefill(prefillHash), decoder(row))
		return append(objs, pods(prefillProto, replacementProto)...)
	}
	requireNoPairHold := func(allowed bool, gate v1beta1.RolloutHoldGate, reason, why string) {
		t.Helper()
		if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "would leave no pairable serving engine+decoder pair") {
			t.Fatalf("%s: allowed=%v gate=%q reason=%q", why, allowed, gate, reason)
		}
	}

	// The first change: the pair-v2 replacement serves beside the kept pod.
	first := pairingISVC("pair-v2")
	replacementOnV2 := surgingRow("llama", dec, 0, "v1", "v2", workloadtypes.UpdateStepSurge, 2)
	objs := picture(first, "v1", "pair-v1", replacementOnV2, "pair-v2")
	allowed, gate, reason := drainGate(t, first, dec, []string{oldPod}, objs...)
	requireHeld(t, allowed, gate, reason, "first change: no prefill serves pair-v2, so the old decode pod stays")
	if allowed, gate, reason := decoderFirstStart(t, first, chart, eng, workloadtypes.UpdateStrategyInPlaceIfPossible, objs...); !allowed {
		t.Fatalf("first change: a decoder serves pair-v2, so the prefill's patch to pair-v2 may run beside the kept pod; held under %s: %s", gate, reason)
	}

	// The second change lands before the prefill's patch: the prefill is
	// held, the old pod stays, and the replacement may leave. A replacement
	// the roll leaves behind does not count, so the patch is answered on the
	// pair that stays, as on the settled pair below: it waits behind the
	// decoder's batch when the decoder is named first, and under the pairing
	// gate when no side is.
	second := pairingISVC("pair-v3")
	objs = picture(second, "v1", "pair-v1", replacementOnV2, "pair-v2")
	if allowed, gate, reason := decoderFirstStart(t, second, chart, eng, workloadtypes.UpdateStrategyInPlaceIfPossible, objs...); allowed || gate != v1beta1.RolloutHoldGateRatio {
		t.Fatalf("second change: no decoder serves pair-v3, so the prefill's patch to pair-v3 must wait for the decoder's first batch: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	allowed, gate, reason = decoderFirstStart(t, second, GroupDefaults{}, eng, workloadtypes.UpdateStrategyInPlaceIfPossible, objs...)
	requireNoPairHold(allowed, gate, reason, "second change with no side named first: no decoder serves pair-v3, so the prefill's patch to pair-v3 must wait")
	allowed, gate, reason = drainGate(t, second, dec, []string{oldPod}, objs...)
	requireHeld(t, allowed, gate, reason, "second change: the replacement on pair-v2 has no partner, so the old decode pod stays")
	if !strings.Contains(reason, `"pair-v2"`) {
		t.Errorf("the hold must name the replacement's own protocol, pair-v2, as the one no prefill serves: %s", reason)
	}
	if allowed, _, reason := drainGate(t, second, dec, []string{replacement}, objs...); !allowed {
		t.Fatalf("second change: the pair-v2 replacement pairs with nothing and the pair-v1 pods keep the only pair, so the surge may remove it: %s", reason)
	}

	// The replacement is gone and the decoder surges again, toward pair-v3,
	// from the settled pair; the prefill still waits.
	settled := settledRow("llama", dec, 0, "v1")
	objs = picture(second, "v1", "pair-v1", settled, "")
	if allowed, gate, reason := decoderFirstStart(t, second, chart, dec, workloadtypes.UpdateStrategySurgeThenDrain, objs...); !allowed {
		t.Fatalf("second change: the decoder's surge toward pair-v3 keeps the pair-v1 pod serving until its replacement pairs, so it may open; held under %s: %s", gate, reason)
	}
	// On the settled pair the pairing gate's one-by-one escape admits either
	// side's step, and the first-side rule is what orders them: the decoder
	// named first, the prefill's patch waits for the decoder's batch.
	if allowed, gate, reason := decoderFirstStart(t, second, chart, eng, workloadtypes.UpdateStrategyInPlaceIfPossible, objs...); allowed || gate != v1beta1.RolloutHoldGateRatio {
		t.Fatalf("second change: still no decoder serves pair-v3, so the prefill's patch must wait for the decoder's first batch: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	if allowed, gate, reason := decoderFirstStart(t, second, GroupDefaults{}, eng, workloadtypes.UpdateStrategyInPlaceIfPossible, objs...); allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "the decoder surges") {
		t.Fatalf("second change with no side named first: the prefill's patch waits under the Pairing gate for the decoder's surge, which keeps the pair: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}

	// The pair-v3 replacement serves beside the kept pod: the prefill's
	// patch may run, and the old pod stays until it has.
	replacementOnV3 := surgingRow("llama", dec, 0, "v1", "target", workloadtypes.UpdateStepSurge, 2)
	objs = picture(second, "v1", "pair-v1", replacementOnV3, "pair-v3")
	if allowed, gate, reason := decoderFirstStart(t, second, chart, eng, workloadtypes.UpdateStrategyInPlaceIfPossible, objs...); !allowed {
		t.Fatalf("second change: a decoder serves pair-v3, so the prefill's patch to pair-v3 may run beside the kept pod; held under %s: %s", gate, reason)
	}
	allowed, gate, reason = drainGate(t, second, dec, []string{oldPod}, objs...)
	requireHeld(t, allowed, gate, reason, "second change: no prefill serves pair-v3 yet, so the old decode pod stays")
	if !strings.Contains(reason, `"pair-v3"`) {
		t.Errorf("the hold must name pair-v3 as the protocol no prefill serves: %s", reason)
	}

	// The prefill serves pair-v3: the old pod may leave.
	objs = picture(second, "target", "pair-v3", replacementOnV3, "pair-v3")
	if allowed, _, reason := drainGate(t, second, dec, []string{oldPod}, objs...); !allowed {
		t.Fatalf("second change: the prefill serves pair-v3, so the replacement pairs and the old decode pod may leave: %s", reason)
	}
}

// A second protocol change can require keeping the old pod.

// A pairing protocol changed again while the first change is half done,
// on two engines that surge one at a time with one allowed out of rotation
// and two decoders rebuilt one at a time whose pods start late.
//
// After the first change, v1 to v2, the first engine's v2 replacement
// serves while the first decoder's v2 pod is still starting. The engine's
// old v1 pod stays: the replacement has no partner and the old pod has
// one, and the engine's own budget of one has no say in that. The
// protocol then moves to v3. The v2 replacement pairs with nothing and
// the v1 pods keep the only pair, so the surge may remove it and start
// again toward v3, while the old pod stays either way.
//
// secondChangeKeptPodFleet is that picture: the engine replica with its
// first Instance mid-surge toward v2 and its second settled on v1, the
// decoder replica with its first Instance rebuilding toward v2 and its
// second settled on v1, the revisions of the three protocols, and the
// pods: engine 0 serving v1 and v2, engine 1 serving v1, decoder 0 with a
// v2 pod not Ready yet, decoder 1 serving v1.
func secondChangeKeptPodFleet(isvc *v1beta1.InferenceService) []client.Object {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	engines := sizedReplica(isvc, eng, v1beta1.UpdateStrategySurgeThenDrain, 2, 1)
	engines.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(1))
	objs := []client.Object{
		withRows(engines,
			surgingRow(isvc.Name, eng, 0, "v1", "v2", workloadtypes.UpdateStepSurge, 2),
			settledRow(isvc.Name, eng, 1, "v1")),
		withRows(sizedReplica(isvc, dec, v1beta1.UpdateStrategyRecreatePod, 2, 1),
			attemptRow(0, v1beta1.OMENativeInstanceUpdating, "llama-decoder-v1", workloadtypes.UpdateStepDrain, "llama-decoder-v2"),
			settledRow(isvc.Name, dec, 1, "v1")),
	}
	for _, comp := range pairingComponents {
		for _, proto := range []string{"v1", "v2", "v3"} {
			objs = append(objs, pairingCR(isvc.Namespace, isvc.Name, comp, proto, proto))
		}
	}
	objs = append(objs, fleetPods(eng, 0, 1, 0, "v1", true)...)
	objs = append(objs, fleetPods(eng, 0, 1, 1, "v2", true)...)
	objs = append(objs, fleetPods(eng, 1, 1, 0, "v1", true)...)
	objs = append(objs, fleetPods(dec, 0, 1, 0, "v2", false)...)
	return append(objs, fleetPods(dec, 1, 1, 0, "v1", true)...)
}

// The first change: the old engine pod stays while its v2 replacement has
// no decoder to pair with, under an engine budget that lets one engine out
// of rotation. The second change asks the other question of the same
// picture: the v2 replacement itself leaving, which the surge does before
// it starts again toward v3. It pairs with nothing and the v1 pods keep
// the only pair, so it may leave; the old pod still may not.
func TestEvaluatePairingDrain_SecondChange_AReplacementWithNoPartnerLeavesAndTheOldPodStays(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	oldPod, replacement := []string{"llama-engine-0-default-0"}, []string{"llama-engine-0-default-1"}

	firstChange := pairingISVC("v2")
	allowed, gate, reason := drainGate(t, firstChange, eng, oldPod, secondChangeKeptPodFleet(firstChange)...)
	requireHeld(t, allowed, gate, reason, "first change: no decoder serves v2, so the old engine pod stays whatever the engine's budget allows")
	if !strings.Contains(reason, `no serving decoder runs cohort "v2" yet`) {
		t.Errorf("the hold must say the replacement waits for a decoder of the new protocol: %s", reason)
	}

	secondChange := pairingISVC("v3")
	if allowed, _, reason := drainGate(t, secondChange, eng, replacement, secondChangeKeptPodFleet(secondChange)...); !allowed {
		t.Fatalf("second change: the v2 replacement pairs with nothing and the v1 pods keep the only pair, so the surge may remove it: %s", reason)
	}
	allowed, gate, reason = drainGate(t, secondChange, eng, oldPod, secondChangeKeptPodFleet(secondChange)...)
	requireHeld(t, allowed, gate, reason, "second change: the old engine pod stays while its replacement on v2 has no partner")
	if !strings.Contains(reason, `"v2"`) {
		t.Errorf("the hold must name the replacement's own cohort, v2, as the one no decoder serves: %s", reason)
	}
}

// After the second change the first engine surges again: its v3
// replacement serves beside the kept v1 pod while the first decoder's v3
// pod is still starting. The old pod stays until that decoder serves v3,
// and the second decoder's rebuild, which would take the v1 pods' last
// partner out, waits for the same moment: the start-time gate admits it as
// the last hop onto the serving v3 engine, and the group's unavailability
// budget of one holds it behind the first decoder's rebuild. Once a
// decoder serves v3 the old pod leaves, the second decoder's rebuild
// opens, and the second engine's old pod leaves the moment its own v3
// replacement serves.
func TestEvaluatePairingDrain_SecondChange_TheOldEnginePodStaysUntilADecoderServesTheFinalProtocol(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	isvc := pairingISVC("v3")
	revisions := func() []client.Object {
		var out []client.Object
		for _, comp := range pairingComponents {
			for _, proto := range []string{"v1", "v3"} {
				out = append(out, pairingCR(isvc.Namespace, isvc.Name, comp, proto, proto))
			}
		}
		return out
	}
	engines := func(rows ...v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
		ir := sizedReplica(isvc, eng, v1beta1.UpdateStrategySurgeThenDrain, 2, 1)
		ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(1))
		return withRows(ir, rows...)
	}
	// decoders carries the counters the group budget reads: every row
	// with a serving pod counts as serving.
	decoders := func(rows ...v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
		ir := withRows(sizedReplica(isvc, dec, v1beta1.UpdateStrategyRecreatePod, 2, 1), rows...)
		ir.Status.Replicas = 2
		for _, row := range rows {
			if row.ServingPodCount > 0 {
				ir.Status.ServingReplicas++
				ir.Status.ReadyReplicas++
			}
		}
		return ir
	}
	decoderRebuild := func(ready bool) []client.Object {
		return fleetPods(dec, 0, 1, 0, "v3", ready)
	}
	firstEngineSurging := []client.Object{
		engines(surgingRow(isvc.Name, eng, 0, "v1", "v3", workloadtypes.UpdateStepSurge, 2), settledRow(isvc.Name, eng, 1, "v1")),
	}
	firstEngineSurging = append(firstEngineSurging, revisions()...)
	firstEngineSurging = append(firstEngineSurging, fleetPods(eng, 0, 1, 0, "v1", true)...)
	firstEngineSurging = append(firstEngineSurging, fleetPods(eng, 0, 1, 1, "v3", true)...)
	firstEngineSurging = append(firstEngineSurging, fleetPods(eng, 1, 1, 0, "v1", true)...)
	firstEngineSurging = append(firstEngineSurging, fleetPods(dec, 1, 1, 0, "v1", true)...)
	oldPod := []string{"llama-engine-0-default-0"}

	// The first decoder's v3 pod is still starting.
	decoderStarting := append(append([]client.Object{}, firstEngineSurging...),
		decoders(attemptRow(0, v1beta1.OMENativeInstanceUpdating, "llama-decoder-v1", workloadtypes.UpdateStepDrain, "llama-decoder-v3"), settledRow(isvc.Name, dec, 1, "v1")))
	decoderStarting = append(decoderStarting, decoderRebuild(false)...)
	allowed, gate, reason := drainGate(t, isvc, eng, oldPod, decoderStarting...)
	requireHeld(t, allowed, gate, reason, "no decoder serves v3 yet, so the old engine pod stays")
	if !strings.Contains(reason, `no serving decoder runs cohort "v3" yet`) {
		t.Errorf("the hold must say the replacement waits for a decoder of the final protocol: %s", reason)
	}
	if allowed, gate, reason := secondDecoderRebuild(t, isvc, decoderStarting...); allowed {
		t.Fatalf("the second decoder's rebuild would take the v1 engine pods' last partner out while no decoder serves v3; it must wait: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}

	// The first decoder serves v3 and is promoted.
	decoderServes := append(append([]client.Object{}, firstEngineSurging...),
		decoders(settledRow(isvc.Name, dec, 0, "v3"), settledRow(isvc.Name, dec, 1, "v1")))
	decoderServes = append(decoderServes, decoderRebuild(true)...)
	if allowed, _, reason := drainGate(t, isvc, eng, oldPod, decoderServes...); !allowed {
		t.Fatalf("once a decoder serves v3 the replacement pairs and the old engine pod may leave: %s", reason)
	}
	if allowed, gate, reason := secondDecoderRebuild(t, isvc, decoderServes...); !allowed {
		t.Fatalf("once a decoder serves v3 the second decoder's rebuild opens: held under %s: %s", gate, reason)
	}

	// The first engine is promoted on v3; the second engine's v3 replacement
	// serves beside its v1 pod, which pairs with the second decoder still
	// on v1. That decoder is not the last partner of anything the gate
	// protects, so the drain proceeds at once.
	secondEngineSurging := []client.Object{
		engines(settledRow(isvc.Name, eng, 0, "v3"), surgingRow(isvc.Name, eng, 1, "v1", "v3", workloadtypes.UpdateStepSurge, 2)),
		decoders(settledRow(isvc.Name, dec, 0, "v3"), settledRow(isvc.Name, dec, 1, "v1")),
	}
	secondEngineSurging = append(secondEngineSurging, revisions()...)
	secondEngineSurging = append(secondEngineSurging, fleetPods(eng, 0, 1, 1, "v3", true)...)
	secondEngineSurging = append(secondEngineSurging, fleetPods(eng, 1, 1, 0, "v1", true)...)
	secondEngineSurging = append(secondEngineSurging, fleetPods(eng, 1, 1, 1, "v3", true)...)
	secondEngineSurging = append(secondEngineSurging, decoderRebuild(true)...)
	secondEngineSurging = append(secondEngineSurging, fleetPods(dec, 1, 1, 0, "v1", true)...)
	if allowed, _, reason := drainGate(t, isvc, eng, []string{"llama-engine-1-default-0"}, secondEngineSurging...); !allowed {
		t.Fatalf("the second engine's replacement pairs with the v3 decoder, so its old pod leaves at once: %s", reason)
	}
}

// secondDecoderRebuild asks the whole gate stack, under the operator's
// defaults, about the second decoder's rebuild from the v1 revision.
func secondDecoderRebuild(t *testing.T, isvc *v1beta1.InferenceService, objs ...client.Object) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	c := fakeclient.New(t, fakeclient.WithObjects(objs...))
	return EvaluateUpdateGate(context.Background(), c, isvc, v1beta1.DecoderComponent, "llama-decoder-v1", forwardTarget(isvc, v1beta1.DecoderComponent), nil, GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, 0)
}

// Draining during a second protocol change accounts for both serving versions.

// Two protocol changes in a row: the protocol went from v1 to v2, and
// before that roll finished it went on to v3. Three cohorts are then in
// the picture at once: pods still on v1, pods on v2 (the first change's
// replacements, some already promoted) and the first v3 pods starting.
// Both sides surge and neither may lose a pairable Instance.
//
// secondChangeFleet is that picture for one engine (prefill) count and two
// decoders, or one decoder at the 1x1 shape. The last engine Instance has
// finished its move to v2 and runs a v2 pod alone; the other engines still
// serve v1, the first of them with a v3 replacement that is not Ready yet.
// The last decoder Instance is mid-surge: its v1 source and its v2
// replacement both serve, set to the v2 revision. engineOnV2 false keeps
// that last engine on v1, so no engine serves v2 at all.
func secondChangeFleet(isvc *v1beta1.InferenceService, engines, decoders int, engineOnV2 bool) []client.Object {
	lastEngine, lastDecoder := engines-1, decoders-1
	engineRows := []v1beta1.OMENativeInstanceStatus{surgingRow(isvc.Name, v1beta1.EngineComponent, 0, "v1", "v3", workloadtypes.UpdateStepSurge, 1)}
	for i := 1; i < lastEngine; i++ {
		engineRows = append(engineRows, settledRow(isvc.Name, v1beta1.EngineComponent, i, "v1"))
	}
	lastEngineCohort := "v1"
	if engineOnV2 {
		lastEngineCohort = "v2"
	}
	if lastEngine > 0 {
		engineRows = append(engineRows, settledRow(isvc.Name, v1beta1.EngineComponent, lastEngine, lastEngineCohort))
	} else {
		engineRows = []v1beta1.OMENativeInstanceStatus{surgingRow(isvc.Name, v1beta1.EngineComponent, 0, lastEngineCohort, "v3", workloadtypes.UpdateStepSurge, 1)}
	}
	var decoderRows []v1beta1.OMENativeInstanceStatus
	for i := 0; i < lastDecoder; i++ {
		decoderRows = append(decoderRows, settledRow(isvc.Name, v1beta1.DecoderComponent, i, "v1"))
	}
	decoderRows = append(decoderRows, surgingRow(isvc.Name, v1beta1.DecoderComponent, lastDecoder, "v1", "v2", workloadtypes.UpdateStepSurge, 2))

	objs := []client.Object{
		withRows(sizedReplica(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategySurgeThenDrain, engines, 0), engineRows...),
		withRows(sizedReplica(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategySurgeThenDrain, decoders, 0), decoderRows...),
	}
	for _, comp := range pairingComponents {
		for _, proto := range []string{"v1", "v2", "v3"} {
			objs = append(objs, pairingCR(isvc.Namespace, isvc.Name, comp, proto, proto))
		}
	}
	// Engines: the first Instance's v1 source with a v3 replacement still
	// starting, the middle Instances on v1, the last one on v2 alone.
	if lastEngine > 0 {
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, lastEngine, 0, "v1", true)...)
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 1, 1, "v3", false)...)
		objs = append(objs, fleetPods(v1beta1.EngineComponent, lastEngine, 1, 1, lastEngineCohort, true)...)
	} else {
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 1, 1, lastEngineCohort, true)...)
		objs = append(objs, fleetPods(v1beta1.EngineComponent, 0, 1, 0, "v3", false)...)
	}
	// Decoders: the settled ones on v1, the last one serving v1 and v2.
	if lastDecoder > 0 {
		objs = append(objs, fleetPods(v1beta1.DecoderComponent, 0, lastDecoder, 0, "v1", true)...)
	}
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, lastDecoder, 1, 0, "v1", true)...)
	objs = append(objs, fleetPods(v1beta1.DecoderComponent, lastDecoder, 1, 1, "v2", true)...)
	return objs
}

// decoderPod names the last decoder Instance's pod at ordinal 0 (the v1
// source) or 1 (the v2 replacement).
func decoderPod(decoders int, ordinal int) string {
	return fmt.Sprintf("llama-decoder-%d-default-%d", decoders-1, ordinal)
}

// The drain that finishes the first change on the last decoder, after the
// second change moved the roll target to v3: its v1 source leaves and its
// v2 replacement, already serving, stays. The replacement is traded for
// the v2 cohort, which the engine on v2 pairs with, so the drain proceeds
// at both shapes. A gate that reads the replacement as a v3 pod would hold
// it for a v3 engine that nothing brings up before this decoder has moved.
// With no engine on v2 at all the drain waits, as on a first change, for
// an engine of the cohort the replacement runs.
func TestEvaluatePairingDrain_SecondChange_HandOverIsJudgedOnThePinnedCohort(t *testing.T) {
	t.Parallel()
	for _, shape := range []struct {
		name              string
		engines, decoders int
	}{
		{name: "1 prefill and 1 decode", engines: 1, decoders: 1},
		{name: "6 prefill and 2 decode", engines: 6, decoders: 2},
	} {
		t.Run(shape.name, func(t *testing.T) {
			isvc := pairingISVC("v3")
			source := []string{decoderPod(shape.decoders, 0)}
			if allowed, _, reason := drainGate(t, isvc, v1beta1.DecoderComponent, source, secondChangeFleet(isvc, shape.engines, shape.decoders, true)...); !allowed {
				t.Fatalf("the v2 replacement pairs with the engine on v2, so the v1 source may leave: %s", reason)
			}
			allowed, gate, reason := drainGate(t, isvc, v1beta1.DecoderComponent, source, secondChangeFleet(isvc, shape.engines, shape.decoders, false)...)
			requireHeld(t, allowed, gate, reason, "no engine serves the cohort the replacement runs")
			if !strings.Contains(reason, `"v2"`) {
				t.Errorf("the hold must name the replacement's own cohort, v2, as the one no engine serves: %s", reason)
			}
		})
	}
}

// The other question the second change raises: the v2 replacement itself
// leaving rotation, with its v1 source staying, which is what a roll
// retargeted to v3 does to a surge it abandons. At 1x1 the engine on v2
// pairs with that replacement and nothing else, so taking it out leaves no
// pair at all and the drain is held. At 6x2 the engine on v2 is the sixth
// pairable engine Instance and loses its only partner: five of six, under
// a pairable minimum of six, so the drain is held on it. When no engine serves
// v2 the replacement partners nothing yet and may leave.
func TestEvaluatePairingDrain_SecondChange_WithdrawingThePartnerReplacementIsHeld(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v3")

	oneByOne := secondChangeFleet(isvc, 1, 1, true)
	allowed, gate, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{decoderPod(1, 1)}, oneByOne...)
	if allowed || gate != v1beta1.RolloutHoldGatePairing {
		t.Fatalf("1x1: the v2 decoder is the engine's only partner; withdrawing it must be held: allowed=%v gate=%q reason=%s", allowed, gate, reason)
	}
	if !strings.Contains(reason, "no pairable serving engine+decoder pair") {
		t.Errorf("1x1: the hold must say no pair would be left: %s", reason)
	}

	sixByTwo := secondChangeFleet(isvc, 6, 2, true)
	allowed, gate, reason = drainGate(t, isvc, v1beta1.DecoderComponent, []string{decoderPod(2, 1)}, sixByTwo...)
	requireFloorHeld(t, allowed, gate, reason, "6x2: the engine on v2 would lose its only partner")
	if !strings.Contains(reason, "engine") || !strings.Contains(reason, "5 pairable") {
		t.Errorf("6x2: the hold must say the engine falls to five pairable Instances: %s", reason)
	}

	noEngineOnV2 := secondChangeFleet(isvc, 6, 2, false)
	if allowed, _, reason := drainGate(t, isvc, v1beta1.DecoderComponent, []string{decoderPod(2, 1)}, noEngineOnV2...); !allowed {
		t.Fatalf("6x2 with no engine on v2: the v2 decoder partners nothing yet, so withdrawing it costs no pair: %s", reason)
	}
}

// Drain decisions account for serving conditions as the kubelet reports them.

// These tests put the drain gate between two signals of one pod. A roll
// takes an old pod out of rotation by writing its serving gate False. The
// kubelet turns the pod's Ready condition False only on its next report.
// Between the two, the pod reads Ready while it no longer serves. The fleet
// here keeps both conditions on every pod, and its kubelet reports only when
// a test says so.

// lastDrains is one fleet at the moment the last old pods of one side leave
// rotation during a pairing-protocol change from v1 to v2. Every Instance
// of both sides declares none allowed out of rotation.
type lastDrains struct {
	name string
	// engines and decoders are the Instances of each side; workers is the
	// worker count beside each routed pod, 0 for single-pod Instances.
	engines, decoders, workers int
	// leaving is the side whose last old pods are asked about, drains how
	// many of them, each beside a replacement that serves.
	leaving v1beta1.ComponentType
	drains  int
	// partnerless is how many Instances of the other side still run v1
	// alone: their replacements have not started serving.
	partnerless int
}

func (f lastDrains) count(side v1beta1.ComponentType) int {
	if side == v1beta1.EngineComponent {
		return f.engines
	}
	return f.decoders
}

// lastDrainShapes are the counts the pictures are staged on:
// 24, 12 and 30 prefill pods beside 8, 8 and 10 decode pods, and 6 prefill
// gangs beside 2 decode gangs, each gang one leader and seven workers.
func lastDrainShapes() []lastDrains {
	return []lastDrains{
		{name: "24 prefill beside 8 decode, the last 2 decode pods", engines: 24, decoders: 8, leaving: v1beta1.DecoderComponent, drains: 2, partnerless: 6},
		{name: "12 prefill beside 8 decode, the last 2 decode pods", engines: 12, decoders: 8, leaving: v1beta1.DecoderComponent, drains: 2, partnerless: 3},
		{name: "12 prefill beside 8 decode, the last 3 prefill pods", engines: 12, decoders: 8, leaving: v1beta1.EngineComponent, drains: 3, partnerless: 2},
		{name: "30 prefill beside 10 decode, the last 6 prefill pods", engines: 30, decoders: 10, leaving: v1beta1.EngineComponent, drains: 6, partnerless: 1},
		{name: "6 prefill gangs beside 2 decode gangs of 8 pods, the last 2 decode gangs", engines: 6, decoders: 2, workers: 7, leaving: v1beta1.DecoderComponent, drains: 2, partnerless: 5},
	}
}

// instancePods are the pods of one Instance: a single pod at the given slot
// of its Instance, or a gang's leader and workers, numbered from zero.
func (f lastDrains) instancePods(comp v1beta1.ComponentType, idx, slot int, proto string, serves bool) []client.Object {
	if f.workers == 0 {
		return []client.Object{rotationPod(comp, idx, workloadtypes.RunnerDefault, slot, proto, serves)}
	}
	out := []client.Object{rotationPod(comp, idx, workloadtypes.RunnerLeader, 0, proto, serves)}
	for k := 0; k < f.workers; k++ {
		out = append(out, rotationPod(comp, idx, workloadtypes.RunnerWorker, k, proto, serves))
	}
	return out
}

// side lays out one side: the Instances already on v2, then `old` Instances
// whose v1 pods serve beside a v2 replacement that serves or still starts.
// A single pod's replacement shares its Instance, at the other slot; a
// gang's replacement is a gang of its own at the first free index. It
// returns the pods and, per old Instance, the names of its v1 pods.
func (f lastDrains) side(comp v1beta1.ComponentType, old int, replacementServes bool) (objs []client.Object, oldPods [][]string) {
	count := f.count(comp)
	for idx := 0; idx < count-old; idx++ {
		objs = append(objs, f.instancePods(comp, idx, 1, "v2", true)...)
	}
	for k := 0; k < old; k++ {
		idx := count - old + k
		source := f.instancePods(comp, idx, 0, "v1", true)
		names := make([]string, 0, len(source))
		for _, pod := range source {
			names = append(names, pod.GetName())
		}
		objs = append(objs, source...)
		oldPods = append(oldPods, names)
		replacementIdx := idx
		if f.workers > 0 {
			replacementIdx = count + k
		}
		objs = append(objs, f.instancePods(comp, replacementIdx, 1, "v2", replacementServes)...)
	}
	return objs, oldPods
}

// drainFleet is one lastDrains picture on a fake apiserver.
type drainFleet struct {
	t     *testing.T
	shape lastDrains
	isvc  *v1beta1.InferenceService
	api   client.WithWatch
	// sources are the v1 pods of each old Instance of the leaving side, in
	// the order a pass asks about them.
	sources [][]string
}

func newDrainFleet(t *testing.T, shape lastDrains) *drainFleet {
	t.Helper()
	isvc := pairingISVC("v2")
	objs := []client.Object{
		sizedReplica(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategySurgeThenDrain, shape.engines, 0),
		sizedReplica(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategySurgeThenDrain, shape.decoders, 0),
	}
	leaving, sources := shape.side(shape.leaving, shape.drains, true)
	others, _ := shape.side(pairingPeer(shape.leaving), shape.partnerless, false)
	objs = append(append(objs, leaving...), others...)
	return &drainFleet{
		t: t, shape: shape, isvc: isvc, sources: sources,
		api: fakeclient.New(t, fakeclient.WithObjects(objs...), fakeclient.WithStatusSubresource(&corev1.Pod{})),
	}
}

func (w *drainFleet) pod(name string) *corev1.Pod {
	w.t.Helper()
	pod := &corev1.Pod{}
	if err := w.api.Get(context.Background(), client.ObjectKey{Namespace: w.isvc.Namespace, Name: name}, pod); err != nil {
		w.t.Fatalf("read pod %s: %v", name, err)
	}
	return pod
}

func (w *drainFleet) pods() []corev1.Pod {
	w.t.Helper()
	list := &corev1.PodList{}
	if err := w.api.List(context.Background(), list, client.InNamespace(w.isvc.Namespace)); err != nil {
		w.t.Fatalf("list pods: %v", err)
	}
	return list.Items
}

// askDrain asks the drain gate whether the v1 pods of old Instance i may
// leave rotation.
func (w *drainFleet) askDrain(i int) (bool, string) {
	side := w.shape.leaving
	allowed, _, reason := EvaluatePairingDrain(context.Background(), w.api, w.isvc, side, forwardTarget(w.isvc, side), GroupDefaults{}, w.sources[i])
	return allowed, reason
}

// takeOut writes the serving gate of the named pods False under writer, the
// one write every drain of the roll starts with. Ready is the kubelet's to
// move.
func (w *drainFleet) takeOut(names []string, writer, key string) {
	w.t.Helper()
	for _, name := range names {
		if err := podreadiness.MarkPodNotServing(context.Background(), w.api, w.api, w.pod(name), writer, key); err != nil {
			w.t.Fatalf("take %s out of rotation: %v", name, err)
		}
	}
}

// kubeletReports folds every pod's serving gate into its Ready condition, as
// the kubelet does on its next report of the pod.
func (w *drainFleet) kubeletReports() {
	w.t.Helper()
	for _, item := range w.pods() {
		pod := item
		ready := corev1.ConditionFalse
		if podreadiness.IsContainersReady(&pod) && podreadiness.IsServing(&pod) {
			ready = corev1.ConditionTrue
		}
		for i := range pod.Status.Conditions {
			if cond := &pod.Status.Conditions[i]; cond.Type == corev1.PodReady && cond.Status != ready {
				cond.Status = ready
				if err := w.api.Status().Update(context.Background(), &pod); err != nil {
					w.t.Fatalf("kubelet report of %s: %v", pod.Name, err)
				}
			}
		}
	}
}

// pairable counts the Instances of one side with a routed pod in rotation
// (Ready, the serving gate True, not being deleted) whose protocol a routed
// pod in rotation on the other side speaks.
func (w *drainFleet) pairable(side v1beta1.ComponentType) int {
	speaks := map[v1beta1.ComponentType]map[string]bool{v1beta1.EngineComponent: {}, v1beta1.DecoderComponent: {}}
	instances := map[string]map[string]bool{}
	for _, item := range w.pods() {
		pod := item
		if pod.DeletionTimestamp != nil || !query.RoutedRunner(&pod) || !podreadiness.ReadyAndServing(&pod) {
			continue
		}
		comp := v1beta1.ComponentType(pod.Labels[constants.OMEComponentLabel])
		proto := pod.Labels[query.LabelPairingProtocol]
		speaks[comp][proto] = true
		if comp != side {
			continue
		}
		idx := pod.Labels[query.LabelInstanceIdx]
		if instances[idx] == nil {
			instances[idx] = map[string]bool{}
		}
		instances[idx][proto] = true
	}
	n := 0
	for _, protos := range instances {
		for proto := range protos {
			if speaks[pairingPeer(side)][proto] {
				n++
				break
			}
		}
	}
	return n
}

// requireReadyButOut fails unless every named pod that carries traffic
// reads Ready while its serving gate is False: the state between the roll's
// write and the kubelet's report.
func (w *drainFleet) requireReadyButOut(names []string) {
	w.t.Helper()
	for _, name := range names {
		pod := w.pod(name)
		if !query.RoutedRunner(pod) {
			continue
		}
		if !podreadiness.IsPodReady(pod) || !podreadiness.HeldNotServing(pod) {
			w.t.Fatalf("pod %s: Ready=%v, serving gate held=%v; want Ready with the serving gate False", name, podreadiness.IsPodReady(pod), podreadiness.HeldNotServing(pod))
		}
	}
}

// drainInTurn asks about each old Instance in the order one pass does and
// takes the pods of every drain the gate allows out of rotation. With
// report set the kubelet reports after each drain. Without it, every pod
// taken out earlier must still read Ready with its serving gate False when
// the next is asked about. It returns the first drain the gate kept, or the
// number of drains when it kept none, with the gate's reason.
func (w *drainFleet) drainInTurn(report bool) (kept int, reason string) {
	w.t.Helper()
	for i, source := range w.sources {
		if !report {
			for _, earlier := range w.sources[:i] {
				w.requireReadyButOut(earlier)
			}
		}
		allowed, why := w.askDrain(i)
		if !allowed {
			return i, why
		}
		w.takeOut(source, podreadiness.WriterUpdateSurgeDrain, fmt.Sprintf("drain-%d", i))
		if report {
			w.kubeletReports()
		}
	}
	return len(w.sources), ""
}

// requireLastKept fails unless the gate allowed every drain but the last
// and kept that one for the other side's Instances still on v1, naming how
// many Instances would pair without it.
func (w *drainFleet) requireLastKept(kept int, reason string) {
	w.t.Helper()
	peer := pairingPeer(w.shape.leaving)
	want := fmt.Sprintf("would leave the %s with %d pairable serving Instance(s)", peer, w.shape.count(peer)-w.shape.partnerless)
	if kept != len(w.sources)-1 || !strings.Contains(reason, want) {
		w.t.Fatalf("the gate kept drain %d of %d with reason %q; want the last one kept with %q", kept+1, len(w.sources), reason, want)
	}
}

// requirePairable fails unless that many Instances of the side pair.
func (w *drainFleet) requirePairable(side v1beta1.ComponentType, want int, when string) {
	w.t.Helper()
	if got := w.pairable(side); got != want {
		w.t.Fatalf("%s %d of %d %s Instances pair, want %d", when, got, w.shape.count(side), side, want)
	}
}

// The story on 24 prefill beside 8 decode: 18 prefill and 6 decode Instances
// run v2, the last 6 prefill replacements still start, and the last 2 decode
// replacements serve. One pass asks about both old decode pods in turn and
// takes the first out before it asks about the second. The kubelet has not
// reported yet, so the first pod still reads Ready with its serving gate
// False. The gate does not count a pod taken out of rotation, so it keeps
// the second old decode pod: it is the last partner of the 6 old prefill
// pods, and 18 of 24 prefill Instances would pair without it, under a
// pairable minimum of 24. All 24 keep a decode pod they can pair with. The
// other counts play the same way.
func TestEvaluatePairingDrain_DrainsAskedBeforeTheKubeletReportsTheFirst(t *testing.T) {
	t.Parallel()
	for _, shape := range lastDrainShapes() {
		t.Run(shape.name, func(t *testing.T) {
			fleet := newDrainFleet(t, shape)
			peer := pairingPeer(shape.leaving)
			fleet.requirePairable(peer, shape.count(peer), "before any drain")
			fleet.requireLastKept(fleet.drainInTurn(false))
			fleet.kubeletReports()
			fleet.requirePairable(peer, shape.count(peer), "after the kubelet reports")
		})
	}
}

// The same asks with the kubelet reporting after each drain: every earlier
// old pod reads not Ready by the time the next is asked about. The gate
// gives the same answers: it keeps the last old pod and names how many
// Instances would pair without it.
func TestEvaluatePairingDrain_DrainsAskedAfterTheKubeletReportsEach(t *testing.T) {
	t.Parallel()
	for _, shape := range lastDrainShapes() {
		t.Run(shape.name, func(t *testing.T) {
			fleet := newDrainFleet(t, shape)
			peer := pairingPeer(shape.leaving)
			fleet.requireLastKept(fleet.drainInTurn(true))
			fleet.requirePairable(peer, shape.count(peer), "with the last old pod kept")
		})
	}
}

// Every drain of the roll starts with the same write under its own writer:
// an in-place update, a recreate, a restart, a scale-down, a move and a
// surge. On 6 prefill beside 2 decode the first decode pod is taken out by
// each writer in turn, and the second old decode pod is asked about before
// the kubelet reports. Whatever took the first pod out, the gate does not
// count it and keeps the second, so all 6 prefill Instances keep a partner.
func TestEvaluatePairingDrain_TheFirstPodTakenOutByEachDrainWriter(t *testing.T) {
	t.Parallel()
	shape := lastDrains{engines: 6, decoders: 2, leaving: v1beta1.DecoderComponent, drains: 2, partnerless: 3}
	for _, writer := range []string{
		podreadiness.WriterUpdateInPlace, podreadiness.WriterUpdateRecreateDrain, podreadiness.WriterRestartDrain,
		podreadiness.WriterDeleteDrain, podreadiness.WriterMigrateSourceDrain, podreadiness.WriterUpdateSurgeDrain,
	} {
		t.Run(writer, func(t *testing.T) {
			fleet := newDrainFleet(t, shape)
			fleet.takeOut(fleet.sources[0], writer, "first")
			fleet.requireReadyButOut(fleet.sources[0])
			allowed, reason := fleet.askDrain(1)
			if allowed {
				t.Fatal("the gate let the second old decode pod go")
			}
			fleet.requireLastKept(1, reason)
			fleet.kubeletReports()
			fleet.requirePairable(v1beta1.EngineComponent, 6, "after the kubelet reports")
		})
	}
}

// A new decode pod with no prefill pod of its protocol in rotation has no
// partner. On 6 prefill beside 2 decode the one v2 prefill pod is taken out
// of rotation, and the first old decode pod is asked about before the
// kubelet reports. The gate does not count the v2 prefill pod, so it reads
// the decode replacement as unable to pair yet and keeps the old decode
// pod. Both decode Instances pair after the report.
func TestEvaluatePairingDrain_TheReplacementsOnlyPartnerTakenOutBeforeTheAsk(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	shape := lastDrains{engines: 6, decoders: 2, leaving: v1beta1.DecoderComponent}
	objs := []client.Object{
		sizedReplica(isvc, v1beta1.EngineComponent, v1beta1.UpdateStrategyRecreatePod, 6, 1),
		sizedReplica(isvc, v1beta1.DecoderComponent, v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
	}
	for idx := 0; idx < 6; idx++ {
		proto := "v1"
		if idx == 0 {
			proto = "v2"
		}
		objs = append(objs, shape.instancePods(v1beta1.EngineComponent, idx, 0, proto, true)...)
	}
	for idx := 0; idx < 2; idx++ {
		objs = append(objs, shape.instancePods(v1beta1.DecoderComponent, idx, 0, "v1", true)...)
	}
	objs = append(objs, shape.instancePods(v1beta1.DecoderComponent, 0, 1, "v2", true)...)
	fleet := &drainFleet{
		t: t, shape: shape, isvc: isvc,
		sources: [][]string{{"llama-decoder-0-default-0"}},
		api:     fakeclient.New(t, fakeclient.WithObjects(objs...), fakeclient.WithStatusSubresource(&corev1.Pod{})),
	}
	newPrefill := []string{"llama-engine-0-default-0"}

	fleet.takeOut(newPrefill, podreadiness.WriterRestartDrain, "restart")
	fleet.requireReadyButOut(newPrefill)
	allowed, reason := fleet.askDrain(0)
	if want := `the replacement decoder cannot pair because no serving engine runs cohort "v2" yet`; allowed || !strings.Contains(reason, want) {
		t.Fatalf("the old decode pod: allowed=%v reason=%q; want it kept with %q", allowed, reason, want)
	}
	fleet.kubeletReports()
	fleet.requirePairable(v1beta1.DecoderComponent, 2, "after the kubelet reports")
}

// A terminated pod cannot serve a pairing protocol.

// A pod in a terminal phase takes no request. A status write that moves the
// phase alone leaves its Ready condition and its serving gate True, so both
// pairing gates read the phase: such a pod serves no protocol, and no pod of
// the other side counts it as a partner.
func TestServedProtocol_ATerminalPodServesNoProtocol(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	for _, tc := range []struct {
		name   string
		phase  corev1.PodPhase
		serves bool
	}{
		{name: "a Running pod with Ready and the gate True serves its protocol", phase: corev1.PodRunning, serves: true},
		{name: "a Failed pod with Ready and the gate still True serves none", phase: corev1.PodFailed},
		{name: "a Succeeded pod with Ready and the gate still True serves none", phase: corev1.PodSucceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
				pod := rotationPod(comp, 3, workloadtypes.RunnerDefault, 0, "v1", true)
				pod.Status.Phase = tc.phase
				proto, serves := servedProtocol(prefixFor(isvc, comp), comp, pod)
				if serves != tc.serves {
					t.Fatalf("%s pod: servedProtocol reports serving=%t, want %t", comp, serves, tc.serves)
				}
				if want := map[bool]string{true: "v1"}[tc.serves]; proto != want {
					t.Fatalf("%s pod: servedProtocol reports protocol %q, want %q", comp, proto, want)
				}
			}
		})
	}
}
