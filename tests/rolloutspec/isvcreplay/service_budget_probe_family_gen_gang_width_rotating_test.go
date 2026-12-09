package isvcreplay_test

import (
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// The rotating-loss and canary service walks of the gen-gang-width family,
// read by the service-budget table: engine gangs of one leader and seven or
// fifteen workers, rolled one gang at a time with no rollout group or under
// a two-step canary. Every pod of every gang is staged, so the ceiling and
// the serving minimum count pods: gangs times the gang's width. The minimum
// is one gang: the count less the budget of one and, for the rotating
// losses, the fault's slack of one.
var serviceBudgetScenariosGenGangWidthRotating = []serviceBudget{
	{"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 8}}},
	{"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-service-policy-none", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 8}}},
	{"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 8}}},
	{"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-service-policy-none", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 8}}},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {48, 16}}},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-service-policy-none", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {48, 16}}},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {48, 16}}},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-service-policy-none", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {48, 16}}},
	{"gen-gang-width-two-gangs-of-eight-recreate-two-step-timed-canary-run-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 8}}},
}

func init() {
	for _, row := range serviceBudgetScenariosGenGangWidthRotating {
		completeGangBudgetWalks[row.name] = true
	}
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenGangWidthRotating...)
}

func TestRotatingLossKeepsEachRestartPolicy(t *testing.T) {
	for _, walk := range []string{
		"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod",
		"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod",
		"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod",
		"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod",
	} {
		checkRotatingLossPolicy(t, walk, v1beta1.InstanceRestartPolicyRecreateInstance)
		checkRotatingLossPolicy(t, walk+"-service-policy-none", v1beta1.InstanceRestartPolicyNone)
	}
}

func checkRotatingLossPolicy(t *testing.T, walk string, want v1beta1.InstanceRestartPolicy) {
	t.Helper()
	t.Run(walk, func(t *testing.T) {
		sawReplica := false
		observeWalk(t, walk, func(view replay.TickView) {
			replica := view.Replicas[v1beta1.EngineComponent]
			if replica == nil {
				return
			}
			sawReplica = true
			var got v1beta1.InstanceRestartPolicy
			if policy := replica.Spec.Lifecycle; policy != nil {
				got = ptr.Deref(policy.RestartPolicy, "")
			}
			if got != want {
				t.Fatalf("tick %d: engine replica has restart policy %q, want %q", view.Tick, got, want)
			}
		})
		if !sawReplica {
			t.Fatal("the service never published an engine replica")
		}
	})
}
