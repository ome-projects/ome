// The gen-budget family's rows of the table, written from the walks' facts.

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The percent-budget walks of the service lane: the engine pushed alone with
// no group beside a decoder and two routers, by surge or drain first at the
// step a percent resolves to, with and without the highest prefill Instance
// crashing as the push lands; and the four-step canary on four and eight
// engines, alone and with the decoder and the routers in the unit. A surging
// engine peaks the step over its count and never serves fewer than its
// count, less one while a crashing Instance waits for its replacement; a
// drain-first engine peaks at its count and serves the count less the step;
// a canary's members hold their count; the untouched members never move.
var serviceBudgetScenariosGenBudget = []serviceBudget{
	{"four-four-no-group-engine-surge-one-at-a-time", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-no-group-engine-surge-two-at-a-time", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-no-group-engine-surge-two-at-a-time-highest-prefill-crashing", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-no-group-engine-drain-first-one-at-a-time", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-no-group-engine-drain-first-two-at-a-time", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"four-four-no-group-engine-drain-first-two-at-a-time-highest-prefill-crashing", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-eight-no-group-engine-surge-one-at-a-time", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-eight-no-group-engine-surge-two-at-a-time", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {10, 8}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-eight-no-group-engine-surge-two-at-a-time-highest-prefill-crashing", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {10, 7}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-eight-no-group-engine-surge-four-at-a-time", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 8}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-eight-no-group-engine-surge-four-at-a-time-highest-prefill-crashing", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 7}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-eight-no-group-engine-drain-first-one-at-a-time", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-eight-no-group-engine-drain-first-one-at-a-time-highest-prefill-crashing", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-eight-no-group-engine-drain-first-two-at-a-time", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-eight-no-group-engine-drain-first-four-at-a-time", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-eight-no-group-engine-drain-first-four-at-a-time-highest-prefill-crashing", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"four-engines-four-step-timed-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}}},
	{"prefill-decode-router-four-four-two-four-step-timed-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-engines-four-step-timed-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"prefill-decode-router-eight-eight-two-four-step-timed-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.DecoderComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"gen-budget-four-engines-drain-one-at-a-time-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"gen-budget-four-engines-drain-twenty-five-percent-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"gen-budget-four-engines-drain-one-at-a-time-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"gen-budget-four-engines-drain-twenty-five-percent-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"gen-budget-eight-engines-drain-four-at-a-time-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 3}}},
	{"gen-budget-eight-engines-drain-four-at-a-time-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 3}}},
	{"gen-budget-eight-engines-drain-one-at-a-time-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}}},
	{"gen-budget-eight-engines-drain-one-at-a-time-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}}},
	{"gen-budget-eight-engines-drain-two-at-a-time-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}}},
	{"gen-budget-eight-engines-drain-two-at-a-time-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}}},
	{"gen-budget-four-engines-drain-two-at-a-time-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}}},
	{"gen-budget-four-engines-drain-two-at-a-time-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}}},
	{"gen-budget-eight-engine-gangs-drain-four-at-a-time-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 6}}},
	{"gen-budget-eight-engine-gangs-drain-four-at-a-time-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 6}}},
	{"gen-budget-eight-engine-gangs-drain-one-at-a-time-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 12}}},
	{"gen-budget-eight-engine-gangs-drain-one-at-a-time-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 12}}},
	{"gen-budget-eight-engine-gangs-drain-two-at-a-time-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 10}}},
	{"gen-budget-eight-engine-gangs-drain-two-at-a-time-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 10}}},
	{"gen-budget-four-engine-gangs-drain-one-at-a-time-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-budget-four-engine-gangs-drain-twenty-five-percent-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-budget-four-engine-gangs-drain-one-at-a-time-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-budget-four-engine-gangs-drain-twenty-five-percent-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}}},
	{"gen-budget-four-engine-gangs-drain-two-at-a-time-crash-as-the-push-lands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 2}}},
	{"gen-budget-four-engine-gangs-drain-two-at-a-time-crash-once-the-roll-runs", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 2}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenBudget...)
}
