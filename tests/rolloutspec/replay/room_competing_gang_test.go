package replay_test

import "testing"

// TestCompetitorWalksDeclareTheirRoom holds every walk of
// gen-competing-gang and gen-competitor-kept-and-closed to a room
// declaration. Each of these walks tells of room that is short, and
// TestDeclaredRoomIsRecountedFromThePods recounts only the walks that
// declare their room.
func TestCompetitorWalksDeclareTheirRoom(t *testing.T) {
	files, err := roomDeclarations()
	if err != nil {
		t.Fatalf("%v", err)
	}
	declared := map[string]bool{}
	for _, file := range files {
		declared[file.Scenario] = true
	}
	for _, name := range wideGangUnityWalksGenCompetingGang {
		if !declared[name] {
			t.Errorf("%s declares no room: write %s/%s.yaml", name, roomDir, name)
		}
	}
	if len(wideGangUnityWalksGenCompetingGang) == 0 {
		t.Fatalf("the families list no walk")
	}
}
