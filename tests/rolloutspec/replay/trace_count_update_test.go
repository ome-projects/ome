package replay_test

import (
	"flag"
	"testing"
	"time"

	"sigs.k8s.io/ome/tests/rolloutspec"
)

var updateTraceCounts = flag.Bool("update-trace-counts", false,
	"rewrite the counts in "+rolloutspec.TraceCountsPath(machineName)+" from this run; proven only rises and not_applicable_reached only falls")

// recordAfterUpdate returns the recorded counts the trace gate holds the run
// to: the file as loaded, or with -update-trace-counts the file as this run
// rewrote it. A refused rewrite fails the test and writes nothing.
func (g *traceGate) recordAfterUpdate(t *testing.T, loaded *rolloutspec.TraceFloor, count rolloutspec.TraceCount) *rolloutspec.TraceFloor {
	t.Helper()
	if !*updateTraceCounts {
		return loaded
	}
	file := rolloutspec.TraceCountsPath(machineName)
	rewritten, changes, err := g.rewriteTraceCounts(t, count)
	if err != nil {
		t.Errorf("-update-trace-counts wrote nothing to %s: %v", file, err)
		return loaded
	}
	for _, c := range changes {
		t.Log(c)
	}
	// A provisional count that moved rests on rows the author still has to
	// name, so the plain gate's sentence about it is logged in a passing run.
	for _, msg := range loaded.Breaches(count) {
		t.Log(msg)
	}
	t.Logf("-update-trace-counts changed %d of the recorded values in %s", len(changes), file)
	return rewritten
}

// rewriteTraceCounts writes the run's counts into the count file. It refuses
// while git lists a tracked scenario or golden as missing from the working
// tree: a partial corpus measures counts that must not be recorded.
func (g *traceGate) rewriteTraceCounts(t *testing.T, count rolloutspec.TraceCount) (*rolloutspec.TraceFloor, []rolloutspec.TraceCountChange, error) {
	t.Helper()
	if err := rolloutspec.CheckTrackedFilesOnDisk(".", "scenarios", "golden"); err != nil {
		return nil, nil, err
	}
	root, err := rolloutspec.FindRepoRoot()
	if err != nil {
		return nil, nil, err
	}
	day := time.Now().UTC().Format("2006-01-02")
	return rolloutspec.UpdateTraceCounts(root, machineName, count, len(naReaches(t, g)), day)
}
