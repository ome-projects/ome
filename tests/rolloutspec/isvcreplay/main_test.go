package isvcreplay_test

import (
	"os"
	"testing"

	"sigs.k8s.io/ome/tests/rolloutspec"
)

// TestMain runs the lane under the replay lanes' collector target.
func TestMain(m *testing.M) {
	rolloutspec.SetReplayGCTarget()
	os.Exit(m.Run())
}
