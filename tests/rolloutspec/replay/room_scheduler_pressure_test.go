package replay_test

import "testing"

// TestSchedulerPressureWalksDeclareTheirRoom holds every walk of
// gen-scheduler-pressure to a room declaration. Each of these walks stands
// for a cluster with no spare room, and
// TestDeclaredRoomIsRecountedFromThePods recounts only the walks that
// declare their room. The declared places must also be the walk's own
// ceiling: the most gangs' worth of live pods its budget row states, times
// the pods of one gang.
func TestSchedulerPressureWalksDeclareTheirRoom(t *testing.T) {
	files, err := roomDeclarations()
	if err != nil {
		t.Fatalf("%v", err)
	}
	declared := map[string]int32{}
	for _, file := range files {
		if file.Room.Places != nil {
			declared[file.Scenario] = *file.Room.Places
		}
	}
	widths := map[string]int32{}
	for _, tc := range loadScenarios(t) {
		widths[tc.name] = tc.scenario.Initial.Spec.Workers + 1
	}
	if len(rollBudgetScenariosGenSchedulerPressure) == 0 {
		t.Fatalf("the family lists no walk")
	}
	for _, row := range rollBudgetScenariosGenSchedulerPressure {
		places, ok := declared[row.name]
		if !ok {
			t.Errorf("%s declares no room: write %s/%s.yaml with its places", row.name, roomDir, row.name)
			continue
		}
		if want := row.ceiling * widths[row.name]; places != want {
			t.Errorf("%s declares %d places, and its ceiling of %d gangs of %d pods is %d", row.name, places, row.ceiling, widths[row.name], want)
		}
	}
}
