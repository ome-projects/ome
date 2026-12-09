package replay_test

import "testing"

// cordonWalksGenTight are the walks of gen-tight in which every node is
// cordoned. Each tells of room that is closed, so each declares its room.
var cordonWalksGenTight = []string{
	"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler",
	"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-default-scheduler",
	"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-gang-scheduler",
	"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-in-part-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-gang-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-worker-placed-first-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-gang-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-whole-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-whole-gang-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-worker-placed-first-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-past-the-placement-grace-gang-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-gang-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-worker-placed-first-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-then-placed-in-part-default-scheduler",
}

// TestGenTightCordonWalksDeclareTheirRoom holds every cordon walk of
// gen-tight to a room declaration. TestDeclaredRoomIsRecountedFromThePods
// recounts only the walks that declare their room.
func TestGenTightCordonWalksDeclareTheirRoom(t *testing.T) {
	files, err := roomDeclarations()
	if err != nil {
		t.Fatalf("%v", err)
	}
	declared := map[string]bool{}
	for _, file := range files {
		declared[file.Scenario] = true
	}
	for _, name := range cordonWalksGenTight {
		if !declared[name] {
			t.Errorf("%s declares no room: write %s/%s.yaml", name, roomDir, name)
		}
	}
	if len(cordonWalksGenTight) == 0 {
		t.Fatalf("the family lists no cordon walk")
	}
}
