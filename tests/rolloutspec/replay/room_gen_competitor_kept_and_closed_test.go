package replay_test

import "testing"

// TestGenCompetitorKeptAndClosedWalksDeclareTheirRoom holds every walk of
// gen-competitor-kept-and-closed to a room declaration. Each of these walks
// tells of room that is short, and
// TestDeclaredRoomIsRecountedFromThePods recounts only the walks that
// declare their room.
func TestGenCompetitorKeptAndClosedWalksDeclareTheirRoom(t *testing.T) {
	files, err := roomDeclarations()
	if err != nil {
		t.Fatalf("%v", err)
	}
	declared := map[string]bool{}
	for _, file := range files {
		declared[file.Scenario] = true
	}
	for _, name := range wideGangUnityWalksGenCompetitorKeptAndClosed {
		if !declared[name] {
			t.Errorf("%s declares no room: write %s/%s.yaml", name, roomDir, name)
		}
	}
	if len(wideGangUnityWalksGenCompetitorKeptAndClosed) == 0 {
		t.Fatalf("the families list no walk")
	}
}
