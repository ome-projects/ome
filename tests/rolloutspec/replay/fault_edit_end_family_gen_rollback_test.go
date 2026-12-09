// The gen-rollback family's rows of the table, written from the walks' facts.

package replay_test

import "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"

// The walks of a push over a fleet whose highest Instance is broken for good,
// set back at the moment each walk names. A config key kept away leaves the
// repair of the broken Instance left at Failed on a rebuilt pod that waits
// in CreateContainerConfigError, with the repair kept open. A readiness probe
// that never passes again leaves the broken Instance Ready over a pod out of
// rotation, the surge the roll opened for it given up; a single pod records
// the unrouted source the surge it gave up had named, a gang records nothing. Every
// other Instance ends Ready and serving on version 1.
var faultEditEndsGenRollback = []faultEditEnd{
	{"four-instances-surge-highest-missing-key-for-good-set-back-at-settling", map[int32]faultEditRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"four-instances-recreate-highest-missing-key-for-good-set-back-at-first-new-pod", map[int32]faultEditRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"four-instances-surge-highest-missing-key-for-good-set-back-at-first-new-pod", map[int32]faultEditRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"four-instances-in-place-highest-missing-key-for-good-set-back-at-first-new-pod", map[int32]faultEditRow{
		3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"four-instances-surge-highest-not-passing-readiness-for-good-set-back-at-settling", map[int32]faultEditRow{
		3: {phase: types.InstancePhaseReady, failure: "SourceUnrouted"},
	}},
	{"two-gangs-surge-highest-missing-key-for-good-set-back-at-settling", map[int32]faultEditRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-surge-highest-missing-key-for-good-set-back-at-settling-annotation-push", map[int32]faultEditRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-recreate-highest-missing-key-for-good-set-back-at-first-new-pod", map[int32]faultEditRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-recreate-highest-missing-key-for-good-set-back-at-first-new-pod-annotation-push", map[int32]faultEditRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-surge-highest-missing-key-for-good-set-back-at-first-new-pod", map[int32]faultEditRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-in-place-highest-missing-key-for-good-set-back-at-first-new-pod", map[int32]faultEditRow{
		1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
	}},
	{"two-gangs-surge-highest-not-passing-readiness-for-good-set-back-at-settling", map[int32]faultEditRow{
		1: {phase: types.InstancePhaseReady, failure: ""},
	}},
	{"two-gangs-surge-highest-not-passing-readiness-for-good-set-back-at-settling-annotation-push", map[int32]faultEditRow{
		1: {phase: types.InstancePhaseReady, failure: ""},
	}},
}

func init() {
	faultEditEnds = append(faultEditEnds, faultEditEndsGenRollback...)
}
