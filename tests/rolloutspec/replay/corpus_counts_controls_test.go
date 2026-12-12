package replay_test

import "testing"

// TestTheListsOfFindingsAreRead holds every list file of the lane to the
// reader's form: each one reads. The tests of rolloutspec.FindingsList hold
// the reader itself to what it refuses.
func TestTheListsOfFindingsAreRead(t *testing.T) {
	for _, list := range []*findingsList{stillRolls, servingCounts, waitingSteps, podsApart, readyRows, oldVersions, lostInstances, reopenedRuns} {
		if _, err := list.Listed(); err != nil {
			t.Errorf("the lane's own list does not read: %v", err)
		}
	}
}
