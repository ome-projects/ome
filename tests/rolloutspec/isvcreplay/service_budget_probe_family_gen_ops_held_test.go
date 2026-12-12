package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-ops-held family's rows of the service-budget table: the
// whole-service view of a push that never comes up, scaled while it
// stands. Both sides of a rollingUpdate group pushed onto an image no pod
// can pull peak one Instance over their count under a surge and at their
// count under a recreate, whose old pod is gone before the new one. A
// scale-down removes the broken Instance before a healthy one, as the
// replica controller's planner orders it, so a side serves no fewer than
// the scaled count. A gang whose surge failed three times is no broken
// Instance: OME gives its replacement up, both gangs read Ready, and the
// highest index leaves. A scale-up leaves the broken Instance where it is,
// so a recreate side serves one fewer than its old count. A sibling pushed alone
// onto a crash at every start peaks one over its count while the engine,
// scaled as a plain scale, peaks at the larger of its two counts and
// serves no fewer than the smaller; the routers outside the push keep
// their two.
var serviceBudgetScenariosGenOpsHeld = []serviceBudget{
	{"prefill-decode-three-three-rolling-surge-both-pushed-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-both-scaled-down-to-two", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 2}, v1beta1.EngineComponent: {4, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-rolling-surge-both-pushed-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-both-scaled-up-to-four", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 3}, v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-rolling-surge-both-pushed-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-both-scaled-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 1}, v1beta1.EngineComponent: {4, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-rolling-surge-both-pushed-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-both-scaled-down-to-two", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 2}, v1beta1.EngineComponent: {4, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-rolling-surge-both-pushed-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-both-scaled-up-to-four", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 3}, v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-rolling-surge-both-pushed-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-both-scaled-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 1}, v1beta1.EngineComponent: {4, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-rolling-recreate-both-pushed-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-both-scaled-down-to-two", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-rolling-recreate-both-pushed-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-both-scaled-up-to-four", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-rolling-recreate-both-pushed-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-both-scaled-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 1}, v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-rolling-recreate-both-pushed-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-both-scaled-down-to-two", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-rolling-recreate-both-pushed-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-both-scaled-up-to-four", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-rolling-recreate-both-pushed-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-both-scaled-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 1}, v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-surge-both-pushed-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-both-scaled-down-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 1}, v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-surge-both-pushed-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-both-scaled-up-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-surge-both-pushed-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-both-scaled-down-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 1}, v1beta1.EngineComponent: {3, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-surge-both-pushed-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-both-scaled-up-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-recreate-both-pushed-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-both-scaled-down-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 1}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-recreate-both-pushed-to-an-image-that-cannot-be-pulled-after-the-first-failed-attempt-both-scaled-up-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 1}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-recreate-both-pushed-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-both-scaled-down-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 1}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-recreate-both-pushed-to-an-image-that-cannot-be-pulled-held-after-three-failed-attempts-both-scaled-up-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 1}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-no-group-decoder-pushed-to-a-crash-at-every-start-held-after-three-failed-attempts-engine-scaled-down-to-two", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 3}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-three-three-no-group-decoder-pushed-to-a-crash-at-every-start-held-after-three-failed-attempts-engine-scaled-up-to-four", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 3}, v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-decoder-pushed-to-a-crash-at-every-start-held-after-three-failed-attempts-engine-scaled-down-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-decoder-pushed-to-a-crash-at-every-start-held-after-three-failed-attempts-engine-scaled-up-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {3, 2}, v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"three-routed-engines-router-pushed-to-a-crash-at-every-start-held-after-three-failed-attempts-engine-scaled-down-to-two", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {3, 2}}},
	{"three-routed-engines-router-pushed-to-a-crash-at-every-start-held-after-three-failed-attempts-engine-scaled-up-to-four", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {3, 2}}},
	{"two-routed-engines-router-pushed-to-a-crash-at-every-start-held-after-three-failed-attempts-engine-scaled-down-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {3, 2}}},
	{"two-routed-engines-router-pushed-to-a-crash-at-every-start-held-after-three-failed-attempts-engine-scaled-up-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {3, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenOpsHeld...)
}
