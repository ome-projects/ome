package replay_test

import (
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// switchHeldEnd is one push a cause keeps from settling while the
// operator switches the strategy under it: the rows the cause leaves, by
// index, each with its phase, the operation it keeps open and the failure
// its row records. Every other row ends Ready and serving on the revision
// it ran, with no operation open.
type switchHeldEnd struct {
	name string
	rows map[int32]switchHeldRow
}

// switchHeldRow is the runtime-edit probe's row: a switched push the cause
// keeps from settling ends in the same three readings (the phase, the open
// operation, the recorded failure), so one reader holds both probes.
type switchHeldRow = faultEditRow

// switchHeldEnds are the switched pushes held to the end state the cause
// leaves them in; a family's rows file appends its walks from init.
var switchHeldEnds []switchHeldEnd

// TestSwitchHeldEndsAsTheCauseLeavesIt runs each walk with the observer
// on and reads its last tick: the row count is the replica count, the rows
// the cause leaves read as the table says with their pods present and
// none serving, and every other row is Ready and serving with no
// operation open.
func TestSwitchHeldEndsAsTheCauseLeavesIt(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range switchHeldEnds {
		scenario, ok := byName[tc.name]
		if !ok {
			t.Fatalf("scenario %s not found", tc.name)
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkFaultEditEnd(t, scenario, tc.rows)
		})
	}
}
