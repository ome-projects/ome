// Rows of the service-budget table for walks whose pushed version crashes, written from the walks' facts.

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The pushed-crash walks of the service lane: the most pods each member
// ever runs live and the fewest serving once every Instance of its count
// had served. A pushed member under surge peaks one over its count and
// never serves fewer; under a drain-first or in-place step it stays at its
// count with one Instance out. A member the push never touched holds its
// count on both sides.
//
// What this lane can count of the tries. It runs no engine. A walk stages
// the end of each try by hand, as member.failed or member.surgeFailed, and
// then the Held record with its attempts. So the lane shows what the other
// members do while three staged tries fail: the decoder and the routers
// keep every pod. It cannot count the tries OME opens, because no pass of
// OME runs here. The Instance lane counts them
// (TestWalksOpenNoTryPastTheRetryBudget).
var serviceBudgetScenariosGenCrashloopNew = []serviceBudget{
	{"four-four-two-engine-recreate-pushed-crash-at-start-held-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-two-engine-surge-pushed-crash-at-start-held-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"two-two-two-engine-in-place-pushed-crash-at-start-held-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-two-two-engine-recreate-pushed-crash-at-start-held-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-two-two-engine-surge-pushed-crash-at-start-held-then-fixed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenCrashloopNew...)
}
