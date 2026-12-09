package rolloutspec

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every trace floor file names a machine directory. The gate that holds a
// machine to its trace floor lives beside that machine's replay lane; this
// test keeps a renamed or deleted machine from leaving a floor file behind.
func TestTraceFloorFilesNameMachines(t *testing.T) {
	floors, err := TraceFloors()
	require.NoError(t, err)
	require.NotEmpty(t, floors, "no machine carries a trace floor file")
	machines, err := LoadAll()
	require.NoError(t, err)
	known := map[string]bool{}
	for _, m := range machines {
		known[m.Machine] = true
	}
	for _, name := range floors {
		assert.Truef(t, known[name], "%s%s names no machine directory", name, traceFloorSuffix)
		f, err := LoadTraceFloor(name)
		require.NoError(t, err)
		assert.NotEmpty(t, f.SetOn)
	}
}

func TestParseTraceFloor(t *testing.T) {
	f, err := parseTraceFloor([]byte(strings.Join([]string{
		"proven: 10",
		`set_on: "2026-01-01"`,
		"provisional:",
		"  self_transition_by_effect_only: 1",
		"  self_arrow_window_rows: 2",
		"  boundary_same_destination_only: 3",
		"  boundary_redirect_only: 4",
		"  after_late_only: 5",
		"  later_tick_move_only: 6",
		"  mixed_loose_only: 7",
		"not_applicable_reached: 8",
		"",
	}, "\n")))
	require.NoError(t, err)
	assert.Equal(t, &TraceFloor{Proven: 10, SetOn: "2026-01-01", Provisional: TraceProvisional{
		SelfTransitionByEffectOnly: 1, SelfArrowWindowRows: 2, BoundarySameDestinationOnly: 3,
		BoundaryRedirectOnly: 4, AfterLateOnly: 5, LaterTickMoveOnly: 6, MixedLooseOnly: 7,
	}, NotApplicableReached: 8}, f)

	for name, data := range map[string]string{
		"unknown key":          "proven: 3\nset_on: \"2026-01-01\"\nextra: 1\n",
		"unknown provisional":  "proven: 3\nset_on: \"2026-01-01\"\nprovisional: {other: 1}\n",
		"negative proven":      "proven: -1\nset_on: \"2026-01-01\"\n",
		"negative provisional": "proven: 3\nset_on: \"2026-01-01\"\nprovisional: {after_late_only: -1}\n",
		"negative n/a reached": "proven: 3\nset_on: \"2026-01-01\"\nnot_applicable_reached: -1\n",
		"missing date":         "proven: 3\n",
		"not a number":         "proven: many\nset_on: \"2026-01-01\"\n",
		"not a mapping":        "- 3\n",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseTraceFloor([]byte(data))
			assert.Error(t, err)
		})
	}
}

func TestTraceFloorBreaches(t *testing.T) {
	recorded := TraceProvisional{SelfTransitionByEffectOnly: 1, AfterLateOnly: 2}
	floor := &TraceFloor{Proven: 10, SetOn: "2026-01-01", Provisional: recorded}

	assert.Empty(t, floor.Breaches(TraceCount{Proven: 10, Provisional: recorded}), "equal is clean")
	assert.Empty(t, floor.Breaches(TraceCount{Proven: 12, Provisional: recorded}), "more proven rows is clean; the caller suggests raising the floor")

	got := floor.Breaches(TraceCount{Proven: 9, Provisional: recorded})
	require.Len(t, got, 1)
	assert.Contains(t, got[0], "the traces prove 9 rows, floor 10 (-1)")

	moved := recorded
	moved.AfterLateOnly = 3
	got = floor.Breaches(TraceCount{Proven: 10, Provisional: moved})
	require.Len(t, got, 1)
	assert.Contains(t, got[0], "after_late_only: 3 rows, floor file says 2")

	moved = recorded
	moved.SelfTransitionByEffectOnly = 0
	got = floor.Breaches(TraceCount{Proven: 10, Provisional: moved})
	require.Len(t, got, 1, "a provisional count that fell is a breach too")
	assert.Contains(t, got[0], "self_transition_by_effect_only: 0 rows, floor file says 1")
}

func TestTraceFloorNotApplicableBreach(t *testing.T) {
	floor := &TraceFloor{Proven: 10, SetOn: "2026-01-01", NotApplicableReached: 4}
	assert.Empty(t, floor.NotApplicableBreach(4), "equal is clean")
	assert.Empty(t, floor.NotApplicableBreach(2), "fewer reached cells is clean; the caller suggests lowering the number")
	assert.Contains(t, floor.NotApplicableBreach(5), "5 n/a cells are reached by a golden, floor 4 (+1)")
}

func TestTraceCountStrict(t *testing.T) {
	c := TraceCount{Proven: 100, Provisional: TraceProvisional{
		SelfTransitionByEffectOnly: 1, SelfArrowWindowRows: 50, BoundarySameDestinationOnly: 60,
		BoundaryRedirectOnly: 2, AfterLateOnly: 3, LaterTickMoveOnly: 4, MixedLooseOnly: 5,
	}}
	assert.Equal(t, 85, c.Strict(), "the never-proven counts do not reduce the strict reading")
}

func TestLoadTraceFloorMissing(t *testing.T) {
	_, err := LoadTraceFloor("no-such-machine")
	assert.Error(t, err)
}

// recordText is a small trace count file with the kinds of line the
// checked-in one has: comments that read like keys, a quoted date, a
// trailing comment and a blank line.
const recordText = `# proven: 99 in a comment is prose.
proven: 100
set_on: "2026-01-01"   # the day proven last rose
provisional:
  # self_arrow_window_rows: 99 is prose too.
  self_transition_by_effect_only: 1
  self_arrow_window_rows: 2
  boundary_same_destination_only: 3
  boundary_redirect_only: 4
  after_late_only: 5 # late
  later_tick_move_only: 6
  mixed_loose_only: 7

not_applicable_reached: 8
`

// recordedRun is the run recordText records, beside its eight reached n/a
// cells. Its strict reading is 77: 100 less the loose counts 1, 4, 5, 6 and 7.
var recordedRun = TraceCount{Proven: 100, Provisional: TraceProvisional{
	SelfTransitionByEffectOnly: 1, SelfArrowWindowRows: 2, BoundarySameDestinationOnly: 3,
	BoundaryRedirectOnly: 4, AfterLateOnly: 5, LaterTickMoveOnly: 6, MixedLooseOnly: 7,
}}

func changeLines(changes []TraceCountChange) []string {
	out := make([]string, 0, len(changes))
	for _, c := range changes {
		out = append(out, c.String())
	}
	return out
}

func TestRewriteTraceCountsMovesTheNumbersAndKeepsTheRest(t *testing.T) {
	run := recordedRun
	run.Proven, run.Provisional.AfterLateOnly, run.Provisional.MixedLooseOnly = 102, 3, 8
	out, changes, err := RewriteTraceCounts([]byte(recordText), run, 6, "2026-02-03")
	require.NoError(t, err)
	want := strings.NewReplacer(
		"\nproven: 100", "\nproven: 102",
		`"2026-01-01"`, `"2026-02-03"`,
		"after_late_only: 5 # late", "after_late_only: 3 # late",
		"mixed_loose_only: 7", "mixed_loose_only: 8",
		"not_applicable_reached: 8", "not_applicable_reached: 6",
	).Replace(recordText)
	assert.Equal(t, want, string(out))
	assert.Equal(t, []string{
		"proven: 100 -> 102", "set_on: 2026-01-01 -> 2026-02-03", "after_late_only: 5 -> 3",
		"mixed_loose_only: 7 -> 8", "not_applicable_reached: 8 -> 6",
	}, changeLines(changes))

	again, changes, err := RewriteTraceCounts(out, run, 6, "2026-03-04")
	require.NoError(t, err)
	assert.Equal(t, string(out), string(again), "a second pass on a later day changes nothing")
	assert.Empty(t, changes)
}

func TestRewriteTraceCountsKeepsTheDateWhileProvenStays(t *testing.T) {
	run := recordedRun
	run.Provisional.BoundarySameDestinationOnly = 9
	out, changes, err := RewriteTraceCounts([]byte(recordText), run, 0, "2026-02-03")
	require.NoError(t, err)
	assert.Equal(t, []string{"boundary_same_destination_only: 3 -> 9", "not_applicable_reached: 8 -> 0"}, changeLines(changes))
	assert.Contains(t, string(out), `set_on: "2026-01-01"`)
}

func TestRewriteTraceCountsRefusesTheWrongDirection(t *testing.T) {
	fewer := recordedRun
	fewer.Proven = 99
	for name, tc := range map[string]struct {
		run     TraceCount
		reached int
		want    string
	}{
		"fewer proven rows":      {fewer, 8, "proven: the run proves 99 rows, fewer than the 100 recorded, and this count never falls"},
		"more n/a cells reached": {recordedRun, 9, "not_applicable_reached: the run reaches 9 n/a cells, more than the 8 recorded, and this count never rises"},
		"both":                   {fewer, 9, "never falls; not_applicable_reached"},
	} {
		t.Run(name, func(t *testing.T) {
			out, changes, err := RewriteTraceCounts([]byte(recordText), tc.run, tc.reached, "2026-02-03")
			require.ErrorContains(t, err, tc.want)
			assert.NotContains(t, err.Error(), "strict reading", "fewer proven rows already say that a proof is gone")
			assert.Nil(t, out, "a refused run returns no text")
			assert.Nil(t, changes)
		})
	}

	// One reached cell reads in the singular.
	none := strings.Replace(recordText, "not_applicable_reached: 8", "not_applicable_reached: 0", 1)
	_, _, err := RewriteTraceCounts([]byte(none), recordedRun, 1, "2026-02-03")
	require.ErrorContains(t, err, "the run reaches 1 n/a cell, more than the 0 recorded")
}

// A proven row that loses its strict proof keeps Proven and raises a loose
// count. The rewrite refuses that run, and takes a new row proven loosely.
func TestRewriteTraceCountsRefusesAWeakerProof(t *testing.T) {
	weaker := recordedRun
	weaker.Provisional.AfterLateOnly = 6
	out, changes, err := RewriteTraceCounts([]byte(recordText), weaker, 8, "2026-02-03")
	require.ErrorContains(t, err, "strict reading: the run proves 76 rows without a loose reading, fewer than the 77 recorded")
	assert.Nil(t, out, "a refused run returns no text")
	assert.Nil(t, changes)

	added := weaker
	added.Proven = 101
	_, changes, err = RewriteTraceCounts([]byte(recordText), added, 8, "2026-02-03")
	require.NoError(t, err, "a new row proven by a late reading alone leaves the strict reading at 77")
	assert.Equal(t, []string{"proven: 100 -> 101", "set_on: 2026-01-01 -> 2026-02-03", "after_late_only: 5 -> 6"}, changeLines(changes))

	outside := recordedRun
	outside.Provisional.SelfArrowWindowRows = 9
	_, changes, err = RewriteTraceCounts([]byte(recordText), outside, 8, "2026-02-03")
	require.NoError(t, err, "a count of rows that are not proven is no part of the strict reading")
	assert.Equal(t, []string{"self_arrow_window_rows: 2 -> 9"}, changeLines(changes))
}

func TestRewriteTraceCountsLeavesUnknownKeysAlone(t *testing.T) {
	lines := []string{
		"proven: 10",
		`set_on: "2026-01-01"`,
		"extra: 10",
		"notes:",
		"  proven: 10",
		"  after_late_only: 0",
		"prose: |",
		"  proven: 10",
		"provisional:",
		"  other: 0",
		"  after_late_only: 0",
		"",
	}
	out, changes, err := RewriteTraceCounts([]byte(strings.Join(lines, "\n")),
		TraceCount{Proven: 13, Provisional: TraceProvisional{AfterLateOnly: 2}}, 0, "2026-02-03")
	require.NoError(t, err)
	lines[0], lines[1], lines[10] = "proven: 13", `set_on: "2026-02-03"`, "  after_late_only: 2"
	assert.Equal(t, strings.Join(lines, "\n"), string(out))
	assert.Len(t, changes, 3)
}

func TestRewriteTraceCountsFailsOnALayoutItCannotFollow(t *testing.T) {
	run := TraceCount{Proven: 3, Provisional: TraceProvisional{SelfArrowWindowRows: 2}}
	noLine := "self_arrow_window_rows: no line of the file holds this key on its own"
	for name, tc := range map[string]struct{ text, want string }{
		"a count written inside braces": {"proven: 3\nset_on: \"2026-01-01\"\nprovisional: {self_arrow_window_rows: 1}\n", noLine},
		"a count with no line":          {"proven: 3\nset_on: \"2026-01-01\"\n", noLine},
		"a key written twice":           {"proven: 3\nset_on: \"2026-01-01\"\nprovisional:\n  self_arrow_window_rows: 1\n  self_arrow_window_rows: 1\n", ""},
		"not a mapping":                 {"- 3\n", ""},
	} {
		t.Run(name, func(t *testing.T) {
			out, _, err := RewriteTraceCounts([]byte(tc.text), run, 0, "2026-02-03")
			require.ErrorContains(t, err, tc.want)
			assert.Nil(t, out)
		})
	}

	// A count with no line reads as zero, so a run that measures zero has
	// nothing to write there.
	text := "proven: 3\nset_on: \"2026-01-01\"\n"
	out, changes, err := RewriteTraceCounts([]byte(text), TraceCount{Proven: 3}, 0, "2026-02-03")
	require.NoError(t, err)
	assert.Equal(t, text, string(out))
	assert.Empty(t, changes)
}

// Every checked-in trace count file comes back byte for byte for the run it
// records, and a run that moves every count changes one line per value.
func TestRewriteTraceCountsOnTheCheckedInFiles(t *testing.T) {
	root, err := FindRepoRoot()
	require.NoError(t, err)
	names, err := TraceFloors()
	require.NoError(t, err)
	for _, name := range names {
		text, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(TraceCountsPath(name))))
		require.NoError(t, err)
		f, err := parseTraceFloor(text)
		require.NoError(t, err)
		run := TraceCount{Proven: f.Proven, Provisional: f.Provisional}

		same, changes, err := RewriteTraceCounts(text, run, f.NotApplicableReached, "2099-01-01")
		require.NoError(t, err)
		assert.Empty(t, changes)
		assert.Equal(t, string(text), string(same), "%s: the run the file records leaves it byte for byte", name)

		// Five more proven rows, one more under every count: the strict reading holds.
		p := f.Provisional
		run = TraceCount{Proven: f.Proven + 5, Provisional: TraceProvisional{
			SelfTransitionByEffectOnly: p.SelfTransitionByEffectOnly + 1, SelfArrowWindowRows: p.SelfArrowWindowRows + 1,
			BoundarySameDestinationOnly: p.BoundarySameDestinationOnly + 1, BoundaryRedirectOnly: p.BoundaryRedirectOnly + 1,
			AfterLateOnly: p.AfterLateOnly + 1, LaterTickMoveOnly: p.LaterTickMoveOnly + 1, MixedLooseOnly: p.MixedLooseOnly + 1,
		}}
		out, changes, err := RewriteTraceCounts(text, run, f.NotApplicableReached, "2099-01-01")
		require.NoError(t, err)
		assert.Len(t, changes, 9, "%s: proven, set_on and the seven provisional counts", name)
		before, after := strings.Split(string(text), "\n"), strings.Split(string(out), "\n")
		require.Len(t, after, len(before))
		differ := 0
		for i := range before {
			if before[i] != after[i] {
				differ++
			}
		}
		assert.Equal(t, len(changes), differ, "%s: one line differs per replaced value", name)
		got, err := parseTraceFloor(out)
		require.NoError(t, err)
		assert.Equal(t, &TraceFloor{Proven: run.Proven, SetOn: "2099-01-01", Provisional: run.Provisional,
			NotApplicableReached: f.NotApplicableReached}, got)
	}
}

func TestUpdateTraceCountsWritesOnlyAChange(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, filepath.FromSlash(TraceCountsPath("example")))
	require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o755))
	require.NoError(t, os.WriteFile(file, []byte(recordText), 0o600))
	require.NoError(t, os.Chmod(file, 0o640))
	onDisk := func() string {
		data, err := os.ReadFile(file)
		require.NoError(t, err)
		return string(data)
	}

	fewer := recordedRun
	fewer.Proven = 99
	_, _, err := UpdateTraceCounts(root, "example", fewer, 8, "2026-02-03")
	require.Error(t, err)
	assert.Equal(t, recordText, onDisk(), "a refused run writes nothing")

	run := recordedRun
	run.Proven = 102
	recorded, changes, err := UpdateTraceCounts(root, "example", run, 8, "2026-02-03")
	require.NoError(t, err)
	assert.Equal(t, []string{"proven: 100 -> 102", "set_on: 2026-01-01 -> 2026-02-03"}, changeLines(changes))
	assert.Equal(t, &TraceFloor{Proven: 102, SetOn: "2026-02-03", Provisional: recordedRun.Provisional, NotApplicableReached: 8}, recorded)
	written := onDisk()
	assert.Equal(t, strings.NewReplacer("\nproven: 100", "\nproven: 102", `"2026-01-01"`, `"2026-02-03"`).Replace(recordText), written)

	// The file is replaced whole: its mode stays and no second file is left.
	info, err := os.Stat(file)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o640), info.Mode().Perm())
	entries, err := os.ReadDir(filepath.Dir(file))
	require.NoError(t, err)
	assert.Len(t, entries, 1)

	recorded, changes, err = UpdateTraceCounts(root, "example", run, 8, "2026-03-04")
	require.NoError(t, err)
	assert.Empty(t, changes)
	assert.Equal(t, "2026-02-03", recorded.SetOn)
	assert.Equal(t, written, onDisk(), "a second run changes nothing")

	_, _, err = UpdateTraceCounts(root, "no-such-machine", run, 8, "2026-02-03")
	assert.Error(t, err)
}

func TestCheckTrackedFilesOnDisk(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	for _, key := range []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"} {
		if _, set := os.LookupEnv(key); set {
			t.Skipf("%s is set, so git would not use the scratch repository", key)
		}
	}
	dir := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		out, err := exec.Command("git", append([]string{"-C", dir}, args...)...).CombinedOutput()
		require.NoErrorf(t, err, "git %v: %s", args, out)
	}
	require.ErrorContains(t, CheckTrackedFilesOnDisk(filepath.Join(dir, "absent"), "scenarios"),
		"git cannot list the tracked files under scenarios", "git cannot answer for a folder that does not exist")

	git("init", "-q")
	for _, name := range []string{"scenarios/a.yaml", "scenarios/b.yaml", "golden/a.trace", "other/c.txt"} {
		file := filepath.Join(dir, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o755))
		require.NoError(t, os.WriteFile(file, []byte(name), 0o644))
	}
	git("add", ".")
	require.NoError(t, CheckTrackedFilesOnDisk(dir, "scenarios", "golden"))

	require.NoError(t, os.Remove(filepath.Join(dir, "other", "c.txt")))
	require.NoError(t, CheckTrackedFilesOnDisk(dir, "scenarios", "golden"), "a file outside the folders asked about")

	require.NoError(t, os.Remove(filepath.Join(dir, "scenarios", "b.yaml")))
	require.NoError(t, os.Remove(filepath.Join(dir, "golden", "a.trace")))
	require.ErrorContains(t, CheckTrackedFilesOnDisk(dir, "scenarios", "golden"),
		"2 files that git tracks are missing from the working tree, the first is golden/a.trace")

	git("rm", "-q", "golden/a.trace")
	require.ErrorContains(t, CheckTrackedFilesOnDisk(dir, "scenarios", "golden"),
		"1 file that git tracks is missing from the working tree, the first is scenarios/b.yaml")

	git("rm", "-q", "scenarios/b.yaml")
	require.NoError(t, CheckTrackedFilesOnDisk(dir, "scenarios", "golden"), "a removal staged with git rm is a decision")
}
