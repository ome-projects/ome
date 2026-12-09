// The gen-switch family's rows of the table, written from the walks' facts.
package replay_test

import (
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A ConfigMap key kept away under a push whose strategy is switched from
// InPlaceIfPossible to SurgeThenDrain while the first pod of the pushed
// version waits, with no repair open at the push. The broken Instance is
// taken first and its step stops on the key. The surge the switch starts
// beside it waits on the same key and fails.
//
// Four single pods: Instance 0 reads Failed with its failed replacement
// beside the old pod, which still serves. Instance 3 reads Failed with its
// in-place step open and its patched pod serving nothing. The patched pod
// last ended on the restart of its runner, so the row records
// that exit and not the reason the pod waits with.
//
// Two gangs: the engine gives the surge of gang 0 up, so gang 0 reads
// Ready on its own pods and records the failure of its replacement. Gang 1
// reads Failed with its step open and its rebuilt pods serving nothing.
var switchStoppedEndsGenSwitch = []switchStoppedEnd{
	{"four-instances-broken-config-key-kept-away-in-place-to-surge-as-the-first-new-pod-starts", map[int32]switchStoppedRow{
		0: {phase: types.InstancePhaseFailed, failure: "CreateContainerConfigError", pods: 2, serving: 1},
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, failure: "Error", pods: 1, serving: 0},
	}},
	{"two-gangs-broken-config-key-kept-away-in-place-to-surge-as-the-first-new-pod-starts", map[int32]switchStoppedRow{
		0: {phase: types.InstancePhaseReady, failure: "CreateContainerConfigError", pods: 2, serving: 2},
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationUpdate, failure: "CreateContainerConfigError", pods: 2, serving: 0},
	}},
}

func init() {
	switchStoppedEnds = append(switchStoppedEnds, switchStoppedEndsGenSwitch...)
}
