package rolloutspec

import (
	"os"
	"runtime/debug"
)

// ReplayGCPercent is the garbage collector target a replay lane's test
// binary runs under: the heap may grow to five times what is live before
// the next collection, where Go's default lets it double. A lane replays
// its scenarios in parallel on fake apiservers that copy every object
// through JSON. At the default the replays collect many times a second and
// wait on one another for the heap lock. The cost is memory: the heap
// grows to two and a half times the default's.
const ReplayGCPercent = 400

// SetReplayGCTarget applies ReplayGCPercent to the process, unless the
// environment sets GOGC: an operator's own setting stands.
func SetReplayGCTarget() {
	if os.Getenv("GOGC") != "" {
		return
	}
	debug.SetGCPercent(ReplayGCPercent)
}
