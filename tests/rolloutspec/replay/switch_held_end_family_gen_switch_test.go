// The gen-switch family's rows of the table, written from the walks' facts.

package replay_test

import "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"

// The switched pushes a kept-away ConfigMap key stops: the broken
// Instance's repair rebuilt it on the pushed revision, whose pod waits on
// the key until the Instance ready timeout writes the row Failed with the
// retry record holding the revision; every other Instance keeps serving
// the revision it ran, and the live spec carries the edit.
var switchHeldEndsGenSwitch = []switchHeldEnd{
	{"four-instances-broken-config-key-kept-away-surge-to-recreate-as-the-push-lands", map[int32]switchHeldRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"four-instances-broken-config-key-kept-away-recreate-to-surge-at-first-new-pod", map[int32]switchHeldRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-broken-config-key-kept-away-surge-to-recreate-as-the-push-lands", map[int32]switchHeldRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-broken-config-key-kept-away-recreate-to-surge-at-first-new-pod", map[int32]switchHeldRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	// The same key kept away under a push whose restart policy is edited as the
	// push lands. Each walk ends in a repair that waits on the key until the
	// Instance ready timeout: the repair open before the push, or the one a
	// gang opens once its failed surge is given up. The surge of a single pod
	// with no repair open ends with the failed replacement beside the broken
	// pod, two pods on one row, and the budget rows read those two walks.
	{"four-instances-broken-config-key-kept-away-in-repair-policy-none-to-recreate-instance-as-the-push-lands", map[int32]switchHeldRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"four-instances-broken-config-key-kept-away-in-repair-policy-none-to-recreate-instance-with-the-push", map[int32]switchHeldRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"four-instances-broken-config-key-kept-away-rebuilt-policy-none-to-recreate-instance-as-the-push-lands", map[int32]switchHeldRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"four-instances-broken-config-key-kept-away-rebuilt-policy-none-to-recreate-instance-with-the-push", map[int32]switchHeldRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-broken-config-key-kept-away-policy-none-to-recreate-instance-as-the-push-lands", map[int32]switchHeldRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-broken-config-key-kept-away-policy-none-to-recreate-instance-with-the-push", map[int32]switchHeldRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-broken-config-key-kept-away-in-repair-policy-none-to-recreate-instance-as-the-push-lands", map[int32]switchHeldRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-broken-config-key-kept-away-in-repair-policy-none-to-recreate-instance-with-the-push", map[int32]switchHeldRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-broken-config-key-kept-away-rebuilt-policy-none-to-recreate-instance-as-the-push-lands", map[int32]switchHeldRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-broken-config-key-kept-away-rebuilt-policy-none-to-recreate-instance-with-the-push", map[int32]switchHeldRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	// The same key kept away under a push whose strategy is switched to
	// SurgeThenDrain while the first pod of version 2 waits. With a repair open
	// at the push, the repair builds the broken Instance on version 2 and waits
	// on the key until the Instance ready timeout. The two walks with no repair
	// open end with a failed surge beside the stopped step, and the stopped-end
	// table reads them.
	{"four-instances-broken-config-key-kept-away-in-repair-in-place-to-surge-as-the-first-new-pod-starts", map[int32]switchHeldRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"four-instances-broken-config-key-kept-away-rebuilt-in-place-to-surge-as-the-first-new-pod-starts", map[int32]switchHeldRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-broken-config-key-kept-away-in-repair-in-place-to-surge-as-the-first-new-pod-starts", map[int32]switchHeldRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-broken-config-key-kept-away-rebuilt-in-place-to-surge-as-the-first-new-pod-starts", map[int32]switchHeldRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
}

func init() {
	switchHeldEnds = append(switchHeldEnds, switchHeldEndsGenSwitch...)
}
