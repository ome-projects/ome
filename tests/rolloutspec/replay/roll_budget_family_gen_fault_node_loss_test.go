// The gen-fault-node-loss family's rows of the table, written from the walks' facts.

package replay_test

// The update and the fault can each take one Instance. That leaves two of four
// single-pod Instances serving. A two-gang rollout has a minimum of zero.
var rollBudgetScenariosGenFaultNodeLoss = []rollBudget{
	{"gen-fault-node-loss-four-singles-in-place-rebuilt-whole-newest-new-pod-refused-node-affinity-at-first-new-pod", 4, 2},
	{"gen-fault-node-loss-four-singles-in-place-rebuilt-whole-newest-new-pod-refused-node-affinity-at-last-instance", 4, 2},
	{"gen-fault-node-loss-four-singles-in-place-rebuilt-whole-node-drained-under-a-serving-pod-at-first-new-pod", 4, 2},
	{"gen-fault-node-loss-four-singles-in-place-rebuilt-whole-node-drained-under-a-serving-pod-at-last-instance", 4, 2},
	{"gen-fault-node-loss-four-singles-in-place-restart-none-node-deleted-under-a-serving-pod-at-first-new-pod", 4, 2},
	{"gen-fault-node-loss-four-singles-in-place-restart-none-node-deleted-under-a-serving-pod-at-last-instance", 4, 2},
	{"gen-fault-node-loss-four-singles-recreate-rebuilt-whole-node-deleted-under-a-serving-pod-at-first-new-pod", 4, 2},
	{"gen-fault-node-loss-four-singles-recreate-rebuilt-whole-node-deleted-under-a-serving-pod-at-last-instance", 4, 2},
	{"gen-fault-node-loss-four-singles-recreate-rebuilt-whole-node-drained-under-a-serving-pod-as-first-old-pod-leaves", 4, 2},
	{"gen-fault-node-loss-four-singles-recreate-rebuilt-whole-serving-pod-refused-out-of-cpu-as-first-old-pod-leaves", 4, 2},
	{"gen-fault-node-loss-four-singles-recreate-restart-none-newest-new-pod-refused-out-of-cpu-at-first-new-pod", 4, 2},
	{"gen-fault-node-loss-four-singles-recreate-restart-none-newest-new-pod-refused-out-of-cpu-at-last-instance", 4, 2},
	{"gen-fault-node-loss-four-singles-recreate-restart-none-node-deleted-under-a-serving-pod-as-first-old-pod-leaves", 4, 2},
	{"gen-fault-node-loss-four-singles-recreate-restart-none-node-drained-under-a-serving-pod-at-first-new-pod", 4, 2},
	{"gen-fault-node-loss-four-singles-recreate-restart-none-node-drained-under-a-serving-pod-at-last-instance", 4, 2},
	{"gen-fault-node-loss-two-gangs-in-place-rebuilt-whole-node-deleted-under-a-serving-pod-at-first-new-pod", 2, 0},
	{"gen-fault-node-loss-two-gangs-in-place-rebuilt-whole-node-deleted-under-a-serving-pod-at-last-instance", 2, 0},
	{"gen-fault-node-loss-two-gangs-in-place-rebuilt-whole-node-drained-under-a-serving-pod-as-first-old-pod-leaves", 2, 0},
	{"gen-fault-node-loss-two-gangs-in-place-rebuilt-whole-serving-pod-refused-unexpected-admission-error-as-first-old-pod-leaves", 2, 0},
	{"gen-fault-node-loss-two-gangs-in-place-restart-none-newest-new-pod-refused-unexpected-admission-error-at-first-new-pod", 2, 0},
	{"gen-fault-node-loss-two-gangs-in-place-restart-none-newest-new-pod-refused-unexpected-admission-error-at-last-instance", 2, 0},
	{"gen-fault-node-loss-two-gangs-in-place-restart-none-node-deleted-under-a-serving-pod-as-first-old-pod-leaves", 2, 0},
	{"gen-fault-node-loss-two-gangs-in-place-restart-none-node-drained-under-a-serving-pod-at-first-new-pod", 2, 0},
	{"gen-fault-node-loss-two-gangs-in-place-restart-none-node-drained-under-a-serving-pod-at-last-instance", 2, 0},
	{"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-newest-new-pod-refused-node-affinity-at-first-new-pod", 2, 0},
	{"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-newest-new-pod-refused-node-affinity-at-last-instance", 2, 0},
	{"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-node-deleted-under-a-serving-pod-as-first-old-pod-leaves", 2, 0},
	{"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-node-drained-under-a-serving-pod-at-first-new-pod", 2, 0},
	{"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-node-drained-under-a-serving-pod-at-last-instance", 2, 0},
	{"gen-fault-node-loss-two-gangs-recreate-restart-none-node-deleted-under-a-serving-pod-at-first-new-pod", 2, 0},
	{"gen-fault-node-loss-two-gangs-recreate-restart-none-node-deleted-under-a-serving-pod-at-last-instance", 2, 0},
	{"gen-fault-node-loss-two-gangs-recreate-restart-none-node-drained-under-a-serving-pod-as-first-old-pod-leaves", 2, 0},
	{"gen-fault-node-loss-two-gangs-recreate-restart-none-serving-pod-refused-node-affinity-as-first-old-pod-leaves", 2, 0},
}

// One of four pods is marked Failed. The other three instances can still serve.
var rollBudgetGenFaultNodeLossRefusedFour = []rollBudget{
	{"fault-node-loss-four-refused-admission-idle-rp-none-listed", 4, 3},
	{"fault-node-loss-four-refused-admission-idle-rp-none-stopped", 4, 3},
	{"fault-node-loss-four-refused-admission-idle-rp-none-unlisted", 4, 3},
	{"fault-node-loss-four-refused-admission-idle-rp-recreate-listed", 4, 3},
	{"fault-node-loss-four-refused-admission-idle-rp-recreate-stopped", 4, 3},
	{"fault-node-loss-four-refused-admission-idle-rp-recreate-unlisted", 4, 3},
	{"fault-node-loss-four-refused-out-of-cpu-idle-rp-none-listed", 4, 3},
	{"fault-node-loss-four-refused-out-of-cpu-idle-rp-none-stopped", 4, 3},
	{"fault-node-loss-four-refused-out-of-cpu-idle-rp-none-unlisted", 4, 3},
	{"fault-node-loss-four-refused-out-of-cpu-idle-rp-recreate-listed", 4, 3},
	{"fault-node-loss-four-refused-out-of-cpu-idle-rp-recreate-stopped", 4, 3},
	{"fault-node-loss-four-refused-out-of-cpu-idle-rp-recreate-unlisted", 4, 3},
}

// Each gang needs its leader and worker. When one leader fails, the other gang can still serve.
var rollBudgetGenFaultNodeLossRefusedGangs = []rollBudget{
	{"fault-node-loss-gangs-refused-admission-idle-rp-none-listed-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-none-listed-gang", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-none-stopped-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-none-stopped-gang", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-none-unlisted-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-none-unlisted-gang", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-recreate-listed-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-recreate-listed-gang", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-recreate-stopped-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-recreate-stopped-gang", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-recreate-unlisted-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-recreate-unlisted-dflt-lingers", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-recreate-unlisted-gang", 2, 1},
	{"fault-node-loss-gangs-refused-admission-idle-rp-recreate-unlisted-gang-lingers", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-none-listed-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-none-listed-gang", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-none-stopped-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-none-stopped-gang", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-none-unlisted-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-none-unlisted-gang", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-recreate-listed-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-recreate-listed-gang", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-recreate-stopped-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-recreate-stopped-gang", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-recreate-unlisted-dflt", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-recreate-unlisted-dflt-lingers", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-recreate-unlisted-gang", 2, 1},
	{"fault-node-loss-gangs-refused-out-of-cpu-idle-rp-recreate-unlisted-gang-lingers", 2, 1},
}

// When a node disappears, the instances on the surviving node can still serve.
var rollBudgetGenFaultNodeLossNodeGoneFour = []rollBudget{
	{"fault-node-loss-four-node-gone-holds-four-idle-rp-none", 4, 0},
	{"fault-node-loss-four-node-gone-holds-four-idle-rp-recreate", 4, 0},
	{"fault-node-loss-four-node-gone-holds-one-idle-rp-none", 4, 3},
	{"fault-node-loss-four-node-gone-holds-one-idle-rp-recreate", 4, 3},
	{"fault-node-loss-four-node-gone-holds-three-idle-rp-none", 4, 1},
	{"fault-node-loss-four-node-gone-holds-three-idle-rp-recreate", 4, 1},
	{"fault-node-loss-four-node-gone-holds-two-idle-rp-none", 4, 2},
	{"fault-node-loss-four-node-gone-holds-two-idle-rp-recreate", 4, 2},
}

// A drain evicts one pod at a time, so three of the four instances must keep serving.
var idleDrainWalks = []string{
	"fault-node-loss-four-drained-holds-four-idle-rp-none",
	"fault-node-loss-four-drained-holds-four-idle-rp-none-gone-first",
	"fault-node-loss-four-drained-holds-four-idle-rp-none-lingers",
	"fault-node-loss-four-drained-holds-four-idle-rp-recreate",
	"fault-node-loss-four-drained-holds-four-idle-rp-recreate-gone-first",
	"fault-node-loss-four-drained-holds-four-idle-rp-recreate-lingers",
	"fault-node-loss-four-drained-holds-one-idle-rp-none",
	"fault-node-loss-four-drained-holds-one-idle-rp-none-gone-first",
	"fault-node-loss-four-drained-holds-one-idle-rp-none-lingers",
	"fault-node-loss-four-drained-holds-one-idle-rp-recreate",
	"fault-node-loss-four-drained-holds-one-idle-rp-recreate-gone-first",
	"fault-node-loss-four-drained-holds-one-idle-rp-recreate-lingers",
	"fault-node-loss-four-drained-holds-three-idle-rp-none",
	"fault-node-loss-four-drained-holds-three-idle-rp-none-gone-first",
	"fault-node-loss-four-drained-holds-three-idle-rp-none-lingers",
	"fault-node-loss-four-drained-holds-three-idle-rp-recreate",
	"fault-node-loss-four-drained-holds-three-idle-rp-recreate-gone-first",
	"fault-node-loss-four-drained-holds-three-idle-rp-recreate-lingers",
	"fault-node-loss-four-drained-holds-two-idle-rp-none",
	"fault-node-loss-four-drained-holds-two-idle-rp-none-gone-first",
	"fault-node-loss-four-drained-holds-two-idle-rp-none-lingers",
	"fault-node-loss-four-drained-holds-two-idle-rp-recreate",
	"fault-node-loss-four-drained-holds-two-idle-rp-recreate-gone-first",
	"fault-node-loss-four-drained-holds-two-idle-rp-recreate-lingers",
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenFaultNodeLoss...)
	for _, row := range rollBudgetGenFaultNodeLossRefusedGangs {
		completeGangBudgetWalks[row.name] = true
	}
	for _, rows := range [][]rollBudget{
		rollBudgetGenFaultNodeLossRefusedFour,
		rollBudgetGenFaultNodeLossRefusedGangs,
		rollBudgetGenFaultNodeLossNodeGoneFour,
	} {
		rollBudgetScenarios = append(rollBudgetScenarios, rows...)
	}
	for _, name := range idleDrainWalks {
		rollBudgetScenarios = append(rollBudgetScenarios, rollBudget{name: name, ceiling: 4, minimum: 3})
	}
}
