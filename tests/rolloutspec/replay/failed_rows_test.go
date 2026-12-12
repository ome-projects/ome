package replay_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// A Failed row is outside every pass that reads the clock, so the engine
// writes its kept operation with the deadline cleared and the driver
// seeds one the same way. A golden line that shows a Failed row with a
// deadline is a shape the engine never writes: an engine path left the
// clock on the row, or the driver seeded it.
var (
	failedRowLine = regexp.MustCompile(`\bphase=Failed\b`)
	deadlineOnRow = regexp.MustCompile(`\bdeadline=t\+`)
)

// TestNoGoldenShowsAFailedRowWithADeadline reads every golden line and
// fails on one that shows phase=Failed beside a deadline.
func TestNoGoldenShowsAFailedRowWithADeadline(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("golden", "*.trace"))
	if err != nil {
		t.Fatalf("glob goldens: %v", err)
	}
	if len(paths) == 0 {
		t.Fatal("no goldens found; the check proves nothing without them")
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		for n, line := range strings.Split(string(data), "\n") {
			if failedRowLine.MatchString(line) && deadlineOnRow.MatchString(line) {
				t.Errorf("%s:%d: a Failed row shows a deadline, which the engine never writes:\n%s", path, n+1, line)
			}
		}
	}
}
