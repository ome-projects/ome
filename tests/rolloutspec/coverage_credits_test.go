package rolloutspec

import (
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var updateCredits = flag.Bool("update-credits", false, "rewrite the source classes of the coverage-credits record from this run")

// knownCreditsForUpdate loads the record; a rewrite run starts from an
// empty record when the file does not exist yet.
func knownCreditsForUpdate(t *testing.T, root string) *KnownCredits {
	t.Helper()
	known, err := LoadKnownCredits(root)
	if err != nil && *updateCredits && errors.Is(err, os.ErrNotExist) {
		return &KnownCredits{}
	}
	require.NoError(t, err)
	return known
}

// logCreditTally writes the numbers the record of a machine's credits is
// read from: rows and cells by coverage kind, names by kind, and the
// findings by class.
func logCreditTally(t *testing.T, m *Machine, found []CreditFinding) {
	t.Helper()
	tally, err := TallyCredits(m)
	require.NoError(t, err)
	t.Logf("%s: %d decided rows (%d grid cells) that are not n/a; %d rows carry coverage; replay credits %d naming %d scenarios over %d rows (%d cells); unit %d rows (%d cells, %d names); cluster %d rows (%d cells, %d ids); kind %d rows (%d cells, %d names)",
		m.Machine, tally.Rows, tally.Cells, tally.CreditedRows,
		tally.ReplayCredits, tally.NamesBy["replay"], tally.RowsBy["replay"], tally.ReplayCreditedCells,
		tally.RowsBy["unit"], tally.CellsBy["unit"], tally.NamesBy["unit"],
		tally.RowsBy["cluster"], tally.CellsBy["cluster"], tally.NamesBy["cluster"],
		tally.RowsBy["kind"], tally.CellsBy["kind"], tally.NamesBy["kind"])
	byClass := map[CreditClass]int{}
	for _, f := range found {
		byClass[f.Class]++
	}
	for _, class := range SourceCreditClasses {
		t.Logf("%s: %s %d", m.Machine, class, byClass[class])
	}
}

// TestCoverageCreditsResolve holds every machine's coverage names to what
// they name: a replay credit names a scenario of the lane that drives the
// machine and that scenario cites the row, a cluster credit names a test
// the cluster reader knows, a kind credit names a spec file of a KIND suite.
// The credits that do not resolve are held to the record file: one the
// record does not list fails, and so does a listed one that resolves
// again. What the goldens show is each lane's test.
func TestCoverageCreditsResolve(t *testing.T) {
	root, err := FindRepoRoot()
	require.NoError(t, err)
	src, err := LoadCreditSources(root)
	require.NoError(t, err)
	known := knownCreditsForUpdate(t, root)
	machines, err := LoadAll()
	require.NoError(t, err)
	for _, m := range machines {
		if strings.HasPrefix(m.Machine, "_") {
			continue
		}
		t.Run(m.Machine, func(t *testing.T) {
			found, err := src.Resolve(m)
			require.NoError(t, err)
			logCreditTally(t, m, found)
			for _, class := range SourceCreditClasses {
				if class == CreditClusterUnknown && src.ClusterCase == nil {
					// No reader of cluster test names is registered, so the record's cluster-unknown lines stay unread.
					continue
				}
				if *updateCredits {
					known.Replace(m.Machine, class, found)
					continue
				}
				for _, msg := range known.Breaches(m.Machine, class, found) {
					t.Error(msg)
				}
			}
		})
	}
	if *updateCredits {
		require.NoError(t, SaveKnownCredits(root, known))
	}
}

// TestCoverageCreditsRecordNamesMachines keeps the record from carrying a
// machine that was renamed or removed.
func TestCoverageCreditsRecordNamesMachines(t *testing.T) {
	root, err := FindRepoRoot()
	require.NoError(t, err)
	known, err := LoadKnownCredits(root)
	require.NoError(t, err)
	machines, err := LoadAll()
	require.NoError(t, err)
	real := map[string]bool{}
	for _, m := range machines {
		real[m.Machine] = true
	}
	for machine := range known.Known {
		assert.Truef(t, real[machine], "%s lists machine %q, which has no table", CoverageCreditsPath, machine)
	}
}

func TestRowID(t *testing.T) {
	assert.Equal(t, "Idle/pod.ready[source]/before", RowID(&Cell{State: "Idle", Event: "pod.ready", Variants: []string{"source"}, Windows: []string{"before"}}))
	assert.Equal(t, "Working/pod.ready/*", RowID(&Cell{State: "Working", Event: "pod.ready"}))
	assert.Equal(t, "Idle/pod.ready[source|target]/boundary|after@idle-to-working",
		RowID(&Cell{State: "Idle", Event: "pod.ready", Variants: []string{"source", "target"}, Windows: []string{"boundary", "after"}, Transition: "idle-to-working"}))
}

// The fixture's first row covers the Idle/pod.ready[source]/before key; its
// second covers the boundary and after keys of the idle-to-working arrow.
func fixtureRows(t *testing.T) (*Machine, []CreditRow, map[string]Transition) {
	t.Helper()
	m := fixture(t)
	rows, err := CreditRows(m)
	require.NoError(t, err)
	require.Len(t, rows, 6)
	arrows := map[string]Transition{}
	for _, tr := range m.Transitions {
		arrows[tr.ID] = tr
	}
	return m, rows, arrows
}

func TestCites(t *testing.T) {
	m, rows, arrows := fixtureRows(t)
	byCell := ScenarioHeader{Cells: []string{"_fixture/Idle/pod.ready[source]/before"}}
	assert.True(t, Cites(byCell, m.Machine, rows[0], arrows))
	assert.False(t, Cites(byCell, m.Machine, rows[1], arrows), "the before key is not a key of the boundary-and-after row")

	byArrow := ScenarioHeader{Arrows: []string{"idle-to-working"}}
	assert.False(t, Cites(byArrow, m.Machine, rows[0], arrows), "an arrow cites no before-window key")
	assert.True(t, Cites(byArrow, m.Machine, rows[1], arrows), "an arrow cites the boundary and after keys of its own event")
	assert.False(t, Cites(byArrow, m.Machine, rows[2], arrows), "the target variant is not the arrow's event")

	otherMachine := ScenarioHeader{Cells: []string{"other/Idle/pod.ready[source]/before"}}
	assert.False(t, Cites(otherMachine, m.Machine, rows[0], arrows))
}

// TestWindowsOf holds the moment a row names: a before row reads its own
// state against every arrow out of it, a keyed row drops the before window
// and reads its own arrow alone, and a row of every window reads all three.
func TestWindowsOf(t *testing.T) {
	m, rows, _ := fixtureRows(t)
	before := WindowsOf(m, rows[0])
	assert.Equal(t, []string{WindowBefore}, before.Windows)
	assert.Equal(t, map[string]struct{}{"Idle": {}}, before.States(), "a before row is read in its own state")

	keyed := WindowsOf(m, CreditRow{Cell: &Cell{State: "Idle", Event: "pod.ready", Transition: "idle-to-working"}})
	assert.Equal(t, []string{WindowBoundary, WindowAfter}, keyed.Windows, "a keyed row never covers the before window")
	assert.Len(t, keyed.Arrows, 1)

	every := WindowsOf(m, rows[3])
	assert.Equal(t, Windows, every.Windows)
	assert.Equal(t, map[string]struct{}{"Working": {}, "Idle": {}}, every.States(), "a row of every window reads its state and every arrow's destination")
}

// TestRowWindowsShown locks the window rule on the fixture machine (Idle
// goes to Working on pod.ready[source], Working goes back on
// timer.deadline). Each case is one unit's tick as a lane reads it.
func TestRowWindowsShown(t *testing.T) {
	m, rows, _ := fixtureRows(t)
	same := func(want, got string) bool { return want == got }
	beforeOnly := CreditRow{Cell: &Cell{State: "Working", Event: "pod.ready", Windows: []string{WindowBefore}}}
	cases := []struct {
		name string
		row  CreditRow
		tick UnitTick
		want bool
	}{
		{"a before row is shown by its state with no arrow walked", rows[0], UnitTick{State: "Idle"}, true},
		{"a before row is shown when the walk is the arrow its own event fires", rows[0], UnitTick{State: "Idle", Moved: []string{"idle-to-working"}}, true},
		{"a before row of the clock is shown when the walk is the arrow the clock fires", rows[4], UnitTick{State: "Working", Moved: []string{"working-to-idle"}}, true},
		{"a before-only row of another event is not shown by that walk when the arrow's event landed: the tick is the arrow's boundary", beforeOnly, UnitTick{State: "Working", Moved: []string{"working-to-idle"}, Fired: []string{"working-to-idle"}}, false},
		{"a before-only row of another event is shown by that walk when the arrow's event did not land: the row's own event moved the unit", beforeOnly, UnitTick{State: "Working", Moved: []string{"working-to-idle"}}, true},
		{"a before-only row is not shown by a tick in another state", rows[0], UnitTick{State: "Working"}, false},
		{"a boundary row is shown by the walk of its arrow", rows[1], UnitTick{State: "Idle", Moved: []string{"idle-to-working"}}, true},
		{"a boundary row is not shown by the state alone", rows[1], UnitTick{State: "Idle"}, false},
		{"a boundary row is not shown by its arrow's event landing with no move", rows[1], UnitTick{State: "Idle", Fired: []string{"idle-to-working"}}, false},
		{"an after row is shown in the destination after its arrow", rows[1], UnitTick{State: "Working", Latest: []string{"idle-to-working"}}, true},
		{"an after row is not shown in the destination reached another way", rows[1], UnitTick{State: "Working"}, false},
		{"a row of every window is shown in its state", rows[3], UnitTick{State: "Working"}, true},
		{"a row of every window is shown after its arrow", rows[3], UnitTick{State: "Idle", Latest: []string{"working-to-idle"}}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, WindowsOf(m, c.row).Shown(c.tick, same))
		})
	}
	assert.Empty(t, WindowsOf(m, rows[0]).SelfArrowsFired("Idle", func(string, string) bool { return true }),
		"the fixture has no self arrow, so none is ever read as walked")
}

// TestResolveFindsEachClass runs the fixture against fabricated sources so
// every source class is seen once, and a resolving credit is not reported.
func TestResolveFindsEachClass(t *testing.T) {
	m, rows, _ := fixtureRows(t)
	rows[0].Cell.Coverage = &Coverage{Replay: []string{"cites-it", "no-such-scenario", "wrong-lane", "cites-another-row"}, Cluster: []string{"case-a", "case-b", "case-c"}, Kind: []string{"pause_kind_test.go", "pause", "a sentence"}}
	src := &CreditSources{
		Scenarios: map[string]ScenarioHeader{
			"cites-it":          {Lane: "isvcreplay", Name: "cites-it", Cells: []string{"_fixture/Idle/pod.ready[source]/before"}},
			"wrong-lane":        {Lane: "replay", Name: "wrong-lane", Cells: []string{"_fixture/Idle/pod.ready[source]/before"}},
			"cites-another-row": {Lane: "isvcreplay", Name: "cites-another-row", Cells: []string{"_fixture/Working/pod.ready/before"}},
		},
		KindSpecs: map[string]struct{}{"pause": {}},
		ClusterCase: func(id string) (string, bool) {
			return "no such cluster test", id != "case-a"
		},
	}
	found, err := src.Resolve(m)
	require.NoError(t, err)
	got := map[string]CreditClass{}
	for _, f := range found {
		assert.Equal(t, "_fixture", f.Machine)
		assert.Equal(t, rows[0].ID, f.Row)
		got[f.Name] = f.Class
	}
	assert.Equal(t, map[string]CreditClass{
		"no-such-scenario":  CreditScenarioMissing,
		"wrong-lane":        CreditScenarioOtherLane,
		"cites-another-row": CreditScenarioUncited,
		"case-b":            CreditClusterUnknown,
		"case-c":            CreditClusterUnknown,
		"a sentence":        CreditKindUnknown,
	}, got)
}

// Rows that are not decided, or that are n/a, carry no credit the check
// reads.
func TestCreditRowsSkipUndecidedAndNA(t *testing.T) {
	m := fixture(t)
	m.Cells[0].Status = StatusCurrent
	m.Cells[1].Outcome = OutcomeNA
	m.Cells[1].Reason = "cannot occur"
	rows, err := CreditRows(m)
	require.NoError(t, err)
	assert.Len(t, rows, 4)
}

func TestKindSpecStems(t *testing.T) {
	root := t.TempDir()
	suite := filepath.Join(root, filepath.FromSlash(KindSuiteRoot), "controller", "x_kind")
	other := filepath.Join(root, filepath.FromSlash(KindSuiteRoot), "controller", "envtest")
	require.NoError(t, os.MkdirAll(suite, 0o755))
	require.NoError(t, os.MkdirAll(other, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(suite, "pause_kind_test.go"), []byte("package x\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(suite, "suite_test.go"), []byte("package x\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(other, "stray_kind_test.go"), []byte("package x\n"), 0o644))
	stems, err := KindSpecStems(root)
	require.NoError(t, err)
	assert.Equal(t, map[string]struct{}{"pause": {}}, stems)
}

func TestParseKnownCredits(t *testing.T) {
	k, err := parseKnownCredits([]byte(strings.Join([]string{
		`set_on: "2026-01-01"`,
		"known:",
		"  instance:",
		"    scenario-uncited:",
		`      - "A/e/* <- s1"`,
		`      - "B/e/* <- s2"`,
		"    cluster-unknown:",
		`      - "A/e/* <- p9"`,
		"  run:",
		"    scenario-uncited:",
		`      - "A/e/* <- s1"`,
		"",
	}, "\n")))
	require.NoError(t, err)
	assert.Equal(t, 3, k.Count(CreditScenarioUncited))
	assert.Equal(t, []string{"A/e/* <- s1", "B/e/* <- s2"}, k.Known["instance"][CreditScenarioUncited])

	for name, data := range map[string]string{
		"missing date":  "known: {}\n",
		"stored counts": "set_on: \"2026-01-01\"\ncounts: {cluster-unknown: 1}\nknown: {instance: {cluster-unknown: [\"A/e/* <- case-a\"]}}\n",
		"unknown class": "set_on: \"2026-01-01\"\nknown: {instance: {other: [\"A/e/* <- s\"]}}\n",
		"unsorted":      "set_on: \"2026-01-01\"\nknown: {instance: {cluster-unknown: [\"B/e/* <- case-a\", \"A/e/* <- case-a\"]}}\n",
		"duplicate":     "set_on: \"2026-01-01\"\nknown: {instance: {cluster-unknown: [\"A/e/* <- case-a\", \"A/e/* <- case-a\"]}}\n",
		"no separator":  "set_on: \"2026-01-01\"\nknown: {instance: {cluster-unknown: [\"A/e/* case-a\"]}}\n",
		"unknown key":   "set_on: \"2026-01-01\"\nknown: {}\nextra: 1\n",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseKnownCredits([]byte(data))
			assert.Error(t, err)
		})
	}
}

// TestKnownCreditsRenderCarriesNoCounts holds the record to its derived
// form: the file lists the credits per machine and class, and the totals
// per class are read off those lists, never stored beside them. A stored
// total moves on every slice that moves a list, so parallel slices edit
// one line.
func TestKnownCreditsRenderCarriesNoCounts(t *testing.T) {
	k := &KnownCredits{SetOn: "2026-01-01"}
	k.Replace("instance", CreditScenarioUncited, []CreditFinding{
		{Machine: "instance", Row: "A/e/*", Name: "s1", Class: CreditScenarioUncited},
	})
	rendered := string(k.Render())
	assert.NotContains(t, rendered, "counts:", "the totals are derived on read, not written")
	parsed, err := parseKnownCredits([]byte(rendered))
	require.NoError(t, err)
	assert.Equal(t, 1, parsed.Count(CreditScenarioUncited))
	assert.Equal(t, 0, parsed.Count(CreditClusterUnknown))
}

func TestKnownCreditsKeepTheDateOfTheLastChange(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, filepath.FromSlash(CoverageCreditsPath))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	record := &KnownCredits{SetOn: "2000-01-01"}
	before := record.Render()
	require.NoError(t, os.WriteFile(path, before, 0o644))
	require.NoError(t, SaveKnownCredits(root, record))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, before, data)

	record.Replace("instance", CreditClusterUnknown, []CreditFinding{
		{Machine: "instance", Class: CreditClusterUnknown, Row: "A/e/*", Name: "case-a"},
	})
	require.NoError(t, SaveKnownCredits(root, record))
	saved, err := LoadKnownCredits(root)
	require.NoError(t, err)
	assert.NotEqual(t, "2000-01-01", saved.SetOn)
	assert.Equal(t, 1, saved.Count(CreditClusterUnknown))
}

func TestKnownCreditsCompareReplaceRender(t *testing.T) {
	k := &KnownCredits{SetOn: "2026-01-01"}
	findings := []CreditFinding{
		{Machine: "instance", Row: "B/e/*", Name: "s2", Class: CreditScenarioUncited, Detail: "none"},
		{Machine: "instance", Row: "A/e/*", Name: "s1", Class: CreditScenarioUncited, Detail: "none"},
		{Machine: "run", Row: "A/e/*", Name: "p9", Class: CreditClusterUnknown, Detail: "no file"},
	}
	unlisted, stale := k.Compare("instance", CreditScenarioUncited, findings)
	assert.Len(t, unlisted, 2)
	assert.Empty(t, stale)
	assert.Equal(t, "A/e/* <- s1", unlisted[0].Entry(), "findings are reported in entry order")
	require.Len(t, k.Breaches("instance", CreditScenarioUncited, findings), 1)

	k.Replace("instance", CreditScenarioUncited, findings)
	k.Replace("run", CreditClusterUnknown, findings)
	assert.Equal(t, 2, k.Count(CreditScenarioUncited))
	assert.Equal(t, 1, k.Count(CreditClusterUnknown))
	assert.Equal(t, 0, k.Count(CreditKindUnknown), "a class the record does not list counts zero")
	assert.Empty(t, k.Breaches("instance", CreditScenarioUncited, findings), "equal is clean")
	assert.Empty(t, k.Breaches("run", CreditScenarioUncited, findings), "another machine's findings are not this machine's")

	msgs := k.Breaches("instance", CreditScenarioUncited, findings[:1])
	require.Len(t, msgs, 1)
	assert.Contains(t, msgs[0], "1 scenario-uncited credit(s) listed in")
	assert.Contains(t, msgs[0], "A/e/* <- s1")

	parsed, err := parseKnownCredits(k.Render())
	require.NoError(t, err)
	assert.Equal(t, k, parsed, "the rendered record reads back as itself")

	k.Replace("run", CreditClusterUnknown, nil)
	_, hasRun := k.Known["run"]
	assert.False(t, hasRun, "a machine with no list left leaves the record")
	assert.Equal(t, 0, k.Count(CreditClusterUnknown))
}
