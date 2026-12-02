package coordination

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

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
	input := workload.ReconcileInput{
		Key: workload.Key{Namespace: svc.Namespace, OwnerName: svc.Name, Component: workload.ComponentDecoder},
		ObservedState: workload.WorkloadObservedState{InstanceStatuses: []workload.InstanceStatus{{
			Phase: workload.InstancePhaseReady, RunningRevision: target.Name, ActiveOrdinal: 1,
		}}},
		DrainHolds: &workload.DrainHolds{},
		DrainGate: func(names []string) (bool, workload.RolloutHoldGate, string) {
			allow, gate, reason := EvaluatePairingDrain(ctx, c, svc, v1beta1.DecoderComponent, target, GroupDefaults{}, names)
			return allow, workload.RolloutHoldGate(gate), reason
		},
	}
	deps := workload.Deps{Client: c, Expectations: workload.NewExpectations()}
	sweep := func() *corev1.Pod {
		t.Helper()
		key := client.ObjectKeyFromObject(oldDecoder)
		before := &corev1.Pod{}
		if err := c.Get(ctx, key, before); err != nil {
			t.Fatal(err)
		}
		_, err := ops.CleanupWreckage(ctx, deps, input, workload.ComponentPlan{Component: workload.ComponentDecoder}, workload.InstancePlan{}, target, []*corev1.Pod{before})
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
	if hold := input.DrainHolds.First(); hold == nil || hold.Gate != workload.RolloutHoldGatePairing || hold.Target != target.Name {
		t.Fatalf("cleanup must report the wait for a partner, got %v", hold)
	}
	input.DrainHolds = &workload.DrainHolds{}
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
