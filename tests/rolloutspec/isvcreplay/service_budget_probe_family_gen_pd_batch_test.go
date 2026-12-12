// The gen-pd-batch family's rows of the table, written from the walks' facts.

package isvcreplay_test

import (
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// The batch-step walks of the family: the most pods each member ever runs
// live and the fewest serving once every Instance of its count had served.
// A drain-first side peaks at its count and serves its count less its step
// between batches; a surging side peaks its step over its count and never
// serves fewer than its count; a router in the group holds its two the
// same way under its own strategy.
var serviceBudgetScenariosGenPdBatch = []serviceBudget{
	{"eight-four-recreate-and-surge-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-recreate-and-surge-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-recreate-and-surge-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-recreate-and-surge-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-recreate-and-surge-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-recreate-and-surge-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-recreate-and-surge-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-recreate-and-surge-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 7}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-recreate-fifty-percent-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-fifty-percent-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-fifty-percent-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-fifty-percent-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-fifty-percent-ratio-twenty-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-fifty-percent-ratio-twenty-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-fifty-percent-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-fifty-percent-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-fifty-percent-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-fifty-percent-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-fifty-percent-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-fifty-percent-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 2}}},
	{"eight-four-recreate-three-and-one-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-three-and-one-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-three-and-one-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-three-and-one-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-three-and-one-ratio-twenty-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-three-and-one-ratio-twenty-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-three-and-one-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-three-and-one-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-three-and-one-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-three-and-one-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-three-and-one-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-three-and-one-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-ratio-twenty-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-ratio-twenty-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-recreate-two-and-one-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-surge-and-recreate-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-surge-and-recreate-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-surge-and-recreate-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-surge-and-recreate-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-surge-and-recreate-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-surge-and-recreate-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-surge-and-recreate-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-surge-and-recreate-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {4, 3}}},
	{"eight-four-surge-both-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-surge-both-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-surge-both-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-surge-both-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-surge-both-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-surge-both-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-surge-both-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {5, 4}}},
	{"eight-four-surge-both-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {9, 8}, v1beta1.DecoderComponent: {5, 4}}},
	{"six-two-recreate-and-surge-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-recreate-and-surge-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-recreate-and-surge-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-recreate-and-surge-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-recreate-and-surge-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-recreate-and-surge-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-recreate-and-surge-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-recreate-and-surge-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-recreate-fifty-percent-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-fifty-percent-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-fifty-percent-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-fifty-percent-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-fifty-percent-ratio-twenty-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-fifty-percent-ratio-twenty-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-fifty-percent-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-fifty-percent-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-fifty-percent-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-fifty-percent-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-fifty-percent-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-fifty-percent-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-prefill-to-eight-at-the-first-new-pod-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-prefill-to-eight-at-the-first-new-pod-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-rolled-back-at-the-first-serve-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-rolled-back-at-the-first-serve-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-rolled-back-at-the-first-serve-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-rolled-back-at-the-first-serve-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-ratio-twenty-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-ratio-twenty-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-three-and-one-two-surging-routers-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {3, 2}}},
	{"six-two-recreate-three-and-one-two-surging-routers-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {3, 2}}},
	{"six-two-recreate-three-and-one-two-surging-routers-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {3, 2}}},
	{"six-two-recreate-three-and-one-two-surging-routers-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}, v1beta1.RouterComponent: {3, 2}}},
	{"six-two-recreate-two-and-one-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-two-and-one-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-two-and-one-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-two-and-one-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-two-and-one-ratio-twenty-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-two-and-one-ratio-twenty-protocol-change-both-slow", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-two-and-one-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-two-and-one-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-two-and-one-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-two-and-one-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-two-and-one-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-two-and-one-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-version-three-at-the-first-serve-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-version-three-at-the-first-serve-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-version-three-at-the-first-serve-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-recreate-version-three-at-the-first-serve-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-surge-and-recreate-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-surge-and-recreate-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-surge-and-recreate-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-surge-and-recreate-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-surge-and-recreate-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-surge-and-recreate-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-surge-and-recreate-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-surge-and-recreate-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {2, 1}}},
	{"six-two-surge-both-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-surge-both-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-surge-both-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-surge-both-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-surge-both-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-surge-both-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-surge-both-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"six-two-surge-both-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"twelve-eight-recreate-and-surge-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 9}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-recreate-and-surge-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 9}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-recreate-and-surge-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 9}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-recreate-and-surge-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 9}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-recreate-and-surge-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 9}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-recreate-and-surge-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 9}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-recreate-and-surge-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 9}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-recreate-and-surge-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 9}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-surge-and-recreate-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {8, 6}}},
	{"twelve-eight-surge-and-recreate-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {8, 6}}},
	{"twelve-eight-surge-and-recreate-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {8, 6}}},
	{"twelve-eight-surge-and-recreate-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {8, 6}}},
	{"twelve-eight-surge-and-recreate-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {8, 6}}},
	{"twelve-eight-surge-and-recreate-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {8, 6}}},
	{"twelve-eight-surge-and-recreate-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {8, 6}}},
	{"twelve-eight-surge-and-recreate-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {8, 6}}},
	{"twelve-eight-surge-both-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-surge-both-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-surge-both-ratio-twenty-protocol-change-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-surge-both-ratio-twenty-protocol-change-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-surge-both-ratio-twenty-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-surge-both-ratio-twenty-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-surge-both-slow-decode", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {10, 8}}},
	{"twelve-eight-surge-both-slow-prefill", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {15, 12}, v1beta1.DecoderComponent: {10, 8}}},
	{"gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-decode-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-decode-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-decode-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-engine-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-engine-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-eight-four-recreate-three-one-ratio-twenty-slow-engine-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-eight-four-recreate-three-one-slow-decode-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-eight-four-recreate-three-one-slow-decode-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-eight-four-recreate-three-one-slow-decode-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-eight-four-recreate-three-one-slow-engine-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-eight-four-recreate-three-one-slow-engine-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-eight-four-recreate-three-one-slow-engine-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 5}, v1beta1.DecoderComponent: {4, 3}}},
	{"gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-decode-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-decode-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-decode-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-engine-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-engine-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-ratio-twenty-slow-engine-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-slow-decode-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-slow-decode-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-slow-decode-rollback-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-slow-decode-rollback-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-slow-decode-rollback-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-slow-decode-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-slow-engine-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-slow-engine-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-three-one-slow-engine-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 3}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-decode-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-decode-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-decode-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-engine-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-engine-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-ratio-twenty-slow-engine-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-slow-decode-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-slow-decode-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-slow-decode-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-slow-engine-decode-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-slow-engine-prefill-first", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
	{"gen-pd-batch-six-two-recreate-two-one-slow-engine-together", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 4}, v1beta1.DecoderComponent: {2, 1}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenPdBatch...)
}

// The two new engines can take time to start. Once both have served, four of the eight must stay up.
func TestPrefillScaleUpKeepsFourServingAfterBothNewEnginesJoin(t *testing.T) {
	const walk = "six-two-recreate-prefill-to-eight-at-the-first-new-pod-slow-prefill"
	const component = v1beta1.EngineComponent
	joined := map[int32]bool{}
	stood := map[v1beta1.ComponentType]bool{}
	var before, starting, after int
	observeWalk(t, walk, func(view replay.TickView) {
		ir := view.Replicas[component]
		if ir == nil || ir.Spec.Replicas == nil {
			return
		}
		for _, pod := range view.Pods[component] {
			index, ok := query.InstanceIdxFromLabels(pod)
			if ok && (index == 6 || index == 7) && podreadiness.ReadyAndServing(pod) {
				joined[index] = true
			}
		}
		want := memberBudget{ceiling: 8, minimum: 4}
		switch {
		case *ir.Spec.Replicas == 6:
			before++
		case len(joined) < 2:
			starting++
			want.minimum = 3
		default:
			after++
		}
		checkMemberBudget(t, view, component, want, stood)
	})
	if before == 0 || starting == 0 || after == 0 || !stood[component] {
		t.Fatalf("checked %d ticks before scaling, %d during startup and %d after both engines served", before, starting, after)
	}
}
