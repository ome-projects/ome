package coordination

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// drainPod builds a routable OMENative pod of one cohort: the labels Render
// stamps, a revision hash (which is what makes it routable), and PodReady
// when `ready`. runner "worker" makes it a gang worker, which never routes.
// The Instance index and pod ordinal labels are read off a name of the form
// `<prefix>-<component>-<index>-<runner>-<ordinal>`, the way Render names
// pods; a name of another shape carries neither label.
func drainPod(isvcName string, comp v1beta1.ComponentType, name, runner, proto string, ready bool) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "prod", Name: name,
		Labels: map[string]string{
			constants.InferenceServicePodLabelKey: isvcName,
			constants.OMEComponentLabel:           string(comp),
			query.LabelManagedBy:                  query.ManagedByOMENative,
			query.LabelRunner:                     runner,
			query.LabelRevisionHash:               "rev" + strings.ReplaceAll(proto, "-", ""),
		},
	}}
	if parts := strings.Split(name, "-"); len(parts) >= 5 {
		pod.Labels[query.LabelInstanceIdx] = parts[len(parts)-3]
		pod.Labels[query.LabelPodOrdinal] = parts[len(parts)-1]
	}
	if proto != "" {
		pod.Labels[query.LabelPairingProtocol] = proto
	}
	if ready {
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	}
	return pod
}

func drainGate(t *testing.T, isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, sources []string, objs ...client.Object) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	c := fakeclient.New(t, fakeclient.WithObjects(objs...))
	return EvaluatePairingDrain(context.Background(), c, isvc, comp, forwardTarget(isvc, comp), GroupDefaults{}, sources)
}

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
			plan, err := workload.BuildPlan(types.ComponentDecoder, input.DesiredSpec, input.ObservedState)
			if err != nil {
				t.Fatal(err)
			}
			if len(plan.Instances) != 1 || plan.Instances[0].Index != 1 {
				t.Fatalf("published counts must keep decoder 1, got %v", plan.Instances)
			}
			if err := workload.RankScaleDownInstances(t.Context(), types.Deps{}, input, &plan); err != nil {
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
		input.ObservedState.Migrations = append(input.ObservedState.Migrations, types.MigrationRecord{
			Trigger: types.MigrationTriggerManual, Phase: types.MigrationPhaseAccepted,
			SourceInstance: int32(index), FromNode: name,
		})
	}
	plan, err := workload.BuildPlan(types.ComponentDecoder, input.DesiredSpec, input.ObservedState)
	if err != nil {
		t.Fatal(err)
	}
	checkMove := func(index int32, name string) {
		t.Helper()
		if len(plan.Instances) != 1 || plan.Instances[0].Index != index {
			t.Fatalf("expected one decoder at index %d, got %+v", index, plan.Instances)
		}
		rules := plan.Instances[0].ExcludedNodes
		if len(rules) != 1 || rules[0] != (types.NodeExclusion{Node: name, EveryRevision: true}) {
			t.Fatalf("decoder %d must keep its move off %s, got %+v", index, name, rules)
		}
	}
	checkMove(1, "node-b")
	if err := workload.RankScaleDownInstances(t.Context(), types.Deps{}, input, &plan); err != nil {
		t.Fatal(err)
	}
	checkMove(0, "node-a")
}

func pairedDecoderScaleDown(t *testing.T, service *v1beta1.InferenceService, bothReady bool) types.ReconcileInput {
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
	input := types.ReconcileInput{
		Key:               types.Key{OwnerName: service.Name, Component: types.ComponentDecoder},
		OwnerObject:       owner,
		DesiredSpec:       types.WorkloadDesiredSpec{Replicas: 1, PairingProtocol: "v2"},
		AuthoritativePods: &types.ComponentPodSnapshot{OwnerUID: owner.UID, Pods: decoders},
		ObservedState:     types.WorkloadObservedState{RollTarget: forwardTarget(service, v1beta1.DecoderComponent).Name},
	}
	for i, pod := range decoders {
		rev := query.ControllerRevisionName(service.Name, types.ComponentDecoder, query.RevisionFromPod(pod).Hash())
		input.ObservedState.InstanceStatuses = append(input.ObservedState.InstanceStatuses, types.InstanceStatus{
			Index: int32(i), Phase: types.InstancePhaseReady, RunningRevision: rev, PodCount: 1, ServingPodCount: int32(i),
		})
	}
	input.DrainGate = func(names []string) (bool, types.RolloutHoldGate, string) {
		ok, why, message := drainGate(t, service, v1beta1.DecoderComponent, names, newDecoder, oldDecoder, oldPrefill, newPrefill)
		return ok, types.RolloutHoldGate(why), message
	}
	return input
}
