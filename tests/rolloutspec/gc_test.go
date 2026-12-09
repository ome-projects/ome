package rolloutspec

import (
	"runtime/debug"
	"testing"
)

// TestSetReplayGCTargetYieldsToTheEnvironment holds the lanes' collector
// target to its two cases: with GOGC set the process keeps its setting,
// and with none the process runs under ReplayGCPercent.
func TestSetReplayGCTargetYieldsToTheEnvironment(t *testing.T) {
	const known = 137
	original := debug.SetGCPercent(known)
	t.Cleanup(func() { debug.SetGCPercent(original) })

	t.Setenv("GOGC", "50")
	SetReplayGCTarget()
	if got := debug.SetGCPercent(known); got != known {
		t.Errorf("with GOGC set the collector target moved to %d; the environment's setting stands", got)
	}

	t.Setenv("GOGC", "")
	SetReplayGCTarget()
	if got := debug.SetGCPercent(known); got != ReplayGCPercent {
		t.Errorf("with no GOGC the collector target is %d, want %d", got, ReplayGCPercent)
	}
}
