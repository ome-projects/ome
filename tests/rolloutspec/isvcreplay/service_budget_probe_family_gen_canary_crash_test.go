package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// A broken engine can take one of the eight engines out of service.
// Each surge can add as many pods as its case allows.
var stablePodServiceBudgets = []struct {
	name             string
	ceiling, minimum int32
}{
	{"gen-canary-crash-service-pod-back-after-step-starts-surge-one-policy-none", 9, 7},
	{"gen-canary-crash-service-pod-back-after-step-starts-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-service-pod-back-at-second-step-surge-one-policy-none", 9, 7},
	{"gen-canary-crash-service-pod-back-at-second-step-surge-one-recreate-on-restart", 9, 7},
	{"gen-canary-crash-service-pod-back-at-second-step-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-service-pod-back-at-second-step-surge-two-recreate-on-restart", 10, 7},
	{"gen-canary-crash-service-pod-back-in-first-pause-surge-one-policy-none", 9, 7},
	{"gen-canary-crash-service-pod-back-in-first-pause-surge-one-recreate-on-restart", 9, 7},
	{"gen-canary-crash-service-pod-back-in-first-pause-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-service-pod-back-in-first-pause-surge-two-recreate-on-restart", 10, 7},
	{"gen-canary-crash-service-pull-back-after-starts-surge-one-recreate-on-restart", 9, 7},
	{"gen-canary-crash-service-pull-back-after-starts-surge-two-recreate-on-restart", 10, 7},
	{"gen-canary-crash-service-pull-second-split-before-stable-return-surge-two-recreate-on-restart", 10, 7},
	{"gen-canary-crash-service-pull-back-at-second-step-surge-one-recreate-on-restart", 9, 7},
	{"gen-canary-crash-service-pull-back-at-second-step-surge-two-recreate-on-restart", 10, 7},
	{"gen-canary-crash-service-pull-back-in-first-pause-surge-one-recreate-on-restart", 9, 7},
	{"gen-canary-crash-service-pull-back-in-first-pause-surge-two-recreate-on-restart", 10, 7},
	{"gen-canary-crash-service-pull-pod-back-after-step-starts-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-service-pull-second-split-before-stable-return-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-service-pull-pod-back-at-second-step-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-service-pull-pod-back-in-first-pause-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-service-start-back-after-step-starts-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-service-start-second-split-before-stable-return-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-service-start-back-at-second-step-surge-one-recreate-on-restart", 9, 7},
	{"gen-canary-crash-service-start-back-at-second-step-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-service-start-back-at-second-step-surge-two-recreate-on-restart", 10, 7},
	{"gen-canary-crash-service-start-back-in-first-pause-surge-one-recreate-on-restart", 9, 7},
	{"gen-canary-crash-service-start-back-in-first-pause-surge-two-policy-none", 10, 7},
	{"gen-canary-crash-service-start-back-in-first-pause-surge-two-recreate-on-restart", 10, 7},
}

func init() {
	for _, walk := range stablePodServiceBudgets {
		members := map[v1beta1.ComponentType]memberBudget{
			v1beta1.EngineComponent: {ceiling: walk.ceiling, minimum: walk.minimum},
		}
		serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudget{name: walk.name, members: members})
	}
}
