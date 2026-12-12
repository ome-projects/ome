// The gen-two-faults family's rows of the table, written from the walks' facts.

package isvcreplay_test

import workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"

// The two-fault walks of the service lane read for the ratio and the gate:
// both sides under the same strategy at a budget of one, the routers kept
// out of the push, and the sides' ratio kept in lockstep where the group
// keeps it.
var nodeFaultServiceWalksGenTwoFaults = []nodeFaultServiceWalk{
	{name: "prefill-decode-four-four-ratio-in-place-crash-manager-restart-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-in-place-crash-manager-restart-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-in-place-crash-node-lost-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-in-place-writer-config-key-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-in-place-writer-config-key-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-crash-manager-restart-at-first-drain", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-crash-node-lost-at-first-drain", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-crash-node-lost-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-crash-node-lost-before-push", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-podkill-webhook-at-first-drain", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-podkill-webhook-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-podkill-webhook-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-preempt-readiness-at-first-drain", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-preempt-readiness-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-pull-failure-quota-before-push", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-writer-config-key-at-first-drain", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-recreate-writer-config-key-before-push", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-surge-crash-manager-restart-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-surge-crash-manager-restart-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-surge-crash-node-lost-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-surge-writer-config-key-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-ratio-surge-writer-config-key-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, lockstep: true},
	{name: "prefill-decode-four-four-rolling-in-place-crash-node-lost-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}},
	{name: "prefill-decode-four-four-rolling-in-place-crash-node-lost-before-push", engine: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}},
	{name: "prefill-decode-four-four-rolling-in-place-writer-config-key-before-push", engine: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyInPlaceIfPossible, "1"}},
	{name: "prefill-decode-four-four-rolling-recreate-crash-manager-restart-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}},
	{name: "prefill-decode-four-four-rolling-recreate-crash-manager-restart-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}},
	{name: "prefill-decode-four-four-rolling-recreate-crash-node-lost-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}},
	{name: "prefill-decode-four-four-rolling-recreate-writer-config-key-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}},
	{name: "prefill-decode-four-four-rolling-recreate-writer-config-key-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategyRecreatePod, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-crash-manager-restart-at-first-drain", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-crash-node-lost-at-first-drain", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-crash-node-lost-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-crash-node-lost-before-push", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-podkill-webhook-at-first-drain", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-podkill-webhook-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-podkill-webhook-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-preempt-readiness-at-first-drain", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-preempt-readiness-at-first-new-pod", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-preempt-readiness-at-last-instance", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-preempt-readiness-before-push", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-pull-failure-quota-before-push", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-writer-config-key-at-first-drain", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
	{name: "prefill-decode-four-four-rolling-surge-writer-config-key-before-push", engine: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}, decoder: nodeFaultSide{workloadtypes.UpdateStrategySurgeThenDrain, "1"}},
}

func init() {
	nodeFaultServiceWalks = append(nodeFaultServiceWalks, nodeFaultServiceWalksGenTwoFaults...)
}
