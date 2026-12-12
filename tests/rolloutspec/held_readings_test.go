package rolloutspec

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// laneFixture is a small lane directory: two walks and one probe test.
func laneFixture(t *testing.T) string {
	t.Helper()
	root := writeTree(t, map[string]string{
		"lane/scenarios/four-plain-push.yaml":   "scenario: four-plain-push\n",
		"lane/scenarios/eight-two-rolling.yaml": "scenario: eight-two-rolling\n",
		"lane/budget_probe_test.go":             "package lane_test\n\nimport \"testing\"\n\nfunc TestBudgetProbe(t *testing.T) {}\n",
	})
	return filepath.Join(root, "lane")
}

// declaration is a well-formed declaration over the fixture's two walks
// whose control finds the broken picture.
func declaration() HeldReading[*testing.T] {
	return HeldReading[*testing.T]{
		Reading: "L pairable-capacity", Probe: "TestBudgetProbe", By: "checkBudget",
		Counts:  "counts the serving pods on every tick against the row's minimum.",
		Counted: CountedEveryTick, Limit: HeldWithoutProtocolChange,
		Walks:   func() []string { return []string{"four-plain-push", "eight-two-rolling"} },
		Refuses: func(*testing.T) []string { return []string{"tick 3: 0 pods serve, under the minimum of 4"} },
	}
}

// held writes the fixture lane's file from the declarations and returns the
// lane directory with the registry.
func held(t *testing.T, declared ...HeldReading[*testing.T]) (string, *HeldReadings[*testing.T]) {
	t.Helper()
	dir := laneFixture(t)
	r := &HeldReadings[*testing.T]{Lane: "isvcreplay"}
	for _, h := range declared {
		r.Declare(h)
	}
	return dir, r
}

// TestHeldReadingsFileIsTheProjectionOfTheDeclarations proves the round
// trip: the file a lane writes holds one line per walk and reading in walk
// order, parses back to those lines, and a second run finds nothing to
// say. A line of a probe that only names a drift does not hold.
func TestHeldReadingsFileIsTheProjectionOfTheDeclarations(t *testing.T) {
	between := declaration()
	between.Reading, between.Counted, between.Limit = "N ratio-lockstep", CountedBetweenBatches, HeldForAnyCase
	between.Walks = func() []string { return []string{"four-plain-push"} }
	between.Named = func() []string { return []string{"eight-two-rolling"} }
	dir, r := held(t, declaration(), between)
	if problems := r.Hold(t, dir, true); len(problems) > 0 {
		t.Fatalf("writing the file: %v", problems)
	}
	if problems := r.Hold(t, dir, false); len(problems) > 0 {
		t.Fatalf("the file just written differs from its declarations: %v", problems)
	}
	data, err := os.ReadFile(filepath.Join(dir, HeldReadingsFileName))
	if err != nil {
		t.Fatal(err)
	}
	lines, err := ParseHeldReadings(data)
	if err != nil {
		t.Fatal(err)
	}
	want := []HeldReadingLine{
		{"eight-two-rolling", "L pairable-capacity", CountedEveryTick, HeldWithoutProtocolChange, "TestBudgetProbe", "checkBudget"},
		{"eight-two-rolling", "N ratio-lockstep", CountedNamed, HeldForAnyCase, "TestBudgetProbe", "checkBudget"},
		{"four-plain-push", "L pairable-capacity", CountedEveryTick, HeldWithoutProtocolChange, "TestBudgetProbe", "checkBudget"},
		{"four-plain-push", "N ratio-lockstep", CountedBetweenBatches, HeldForAnyCase, "TestBudgetProbe", "checkBudget"},
	}
	if len(lines) != len(want) {
		t.Fatalf("the file holds %d lines, want %d:\n%s", len(lines), len(want), data)
	}
	for i, line := range lines {
		if line != want[i] {
			t.Errorf("line %d is %v, want %v", i+1, line, want[i])
		}
		if holds := line.Counted == CountedEveryTick; line.Holds() != holds {
			t.Errorf("line %d (%s) holds: %v, want %v", i+1, line.Counted, line.Holds(), holds)
		}
	}
	if !strings.Contains(string(data), "# L pairable-capacity, every-tick, no-protocol-change: TestBudgetProbe (checkBudget) counts the serving pods") {
		t.Errorf("the file's comment does not say what the declaration counts:\n%s", data)
	}
}

// TestAControlThatFindsNothingFailsTheLanesTest proves one thing of the
// registry: a declaration whose control returns nothing fails the lane's
// test, and the sentence names the probe, the assertion and the reading.
// It runs no declaration of a lane. So it says nothing of what a lane's
// declaration states: how often the test counts, on which walks, against
// which number and through which function.
func TestAControlThatFindsNothingFailsTheLanesTest(t *testing.T) {
	emptied := declaration()
	emptied.Refuses = func(*testing.T) []string { return nil }
	dir, r := held(t, emptied)
	problems := r.Hold(t, dir, true)
	if len(problems) != 1 || !strings.Contains(problems[0], "TestBudgetProbe declares that checkBudget holds \"L pairable-capacity\", and checkBudget accepts the broken picture") {
		t.Fatalf("an assertion that accepts the broken picture must fail with one sentence naming it, got %q", problems)
	}
	if _, err := os.Stat(filepath.Join(dir, HeldReadingsFileName)); err == nil {
		t.Errorf("the file was written although a declaration does not stand")
	}
}

// TestHeldReadingsRefuseAMalformedDeclaration lists what a declaration may
// not be, each row one fault and a word of the sentence that names it.
func TestHeldReadingsRefuseAMalformedDeclaration(t *testing.T) {
	for name, tc := range map[string]struct {
		fault func(h *HeldReading[*testing.T])
		says  string
	}{
		"a reading outside Readings":    {func(h *HeldReading[*testing.T]) { h.Reading = "Z no-such-reading" }, "no key of Readings"},
		"a probe that is no test":       {func(h *HeldReading[*testing.T]) { h.Probe = "TestGone" }, "no test of this package"},
		"no assertion named":            {func(h *HeldReading[*testing.T]) { h.By = "" }, "must name the function"},
		"no sentence of what it counts": {func(h *HeldReading[*testing.T]) { h.Counts = " " }, "must say what the assertion counts"},
		"an unknown cadence":            {func(h *HeldReading[*testing.T]) { h.Counted = CountedNamed }, "an assertion counts every-tick, every-tick-to-tolerance or between-batches"},
		"an unknown limit":              {func(h *HeldReading[*testing.T]) { h.Limit = "sometimes" }, "the limits are"},
		"no control":                    {func(h *HeldReading[*testing.T]) { h.Refuses = nil }, "carry a control"},
		"no walk at all":                {func(h *HeldReading[*testing.T]) { h.Walks = func() []string { return nil } }, "lists no walk"},
		"a walk the lane does not have": {func(h *HeldReading[*testing.T]) { h.Walks = func() []string { return []string{"no-such-walk"} } }, "is no walk of the service lane"},
		"a walk listed twice": {func(h *HeldReading[*testing.T]) {
			h.Walks = func() []string { return []string{"four-plain-push", "four-plain-push"} }
		}, "twice"},
		"a walk both held and only named": {func(h *HeldReading[*testing.T]) {
			h.Counted = CountedBetweenBatches
			h.Named = func() []string { return []string{"no-such-walk"} }
		}, "is no walk of the service lane"},
	} {
		t.Run(name, func(t *testing.T) {
			h := declaration()
			tc.fault(&h)
			dir, r := held(t, h)
			found := r.Hold(t, dir, true)
			if problems := strings.Join(found, "\n"); !strings.Contains(problems, tc.says) {
				t.Errorf("the problems must say %q, got:\n%s", tc.says, problems)
			}
		})
	}
}

// A changed declaration must identify the rows to add and remove.
func TestHeldReadingsFileMatchesTheDeclarations(t *testing.T) {
	const first, second = "four-plain-push", "eight-two-rolling"
	const command = "go test ./tests/rolloutspec/isvcreplay/ -run '^TestHeldReadingsFile$' -update-held-readings"
	on := func(walks ...string) HeldReading[*testing.T] {
		h := declaration()
		h.Walks = func() []string { return walks }
		return h
	}
	for name, tc := range map[string]struct {
		written, declared HeldReading[*testing.T] // the declaration the file was written from, and the one held now
		extra, missing    string
	}{
		"the file has every declared line": {on(first, second), on(first, second), "", ""},
		"a row left its probe":             {on(first, second), on(first), second, ""},
		"a probe gained a row":             {on(first), on(first, second), "", second},
		"one row left and one came":        {on(first), on(second), first, second},
	} {
		t.Run(name, func(t *testing.T) {
			dir, r := held(t, tc.written)
			if problems := r.Hold(t, dir, true); len(problems) > 0 {
				t.Fatal(problems)
			}
			now := &HeldReadings[*testing.T]{Lane: "isvcreplay"}
			now.Declare(tc.declared)
			found := now.Hold(t, dir, false)
			var want []string
			if tc.extra != "" {
				want = append(want, "1 line(s) that no declaration makes:\n    "+tc.extra)
			}
			if tc.missing != "" {
				want = append(want, "1 declared line(s) missing:\n    "+tc.missing)
			}
			if len(found) != len(want) {
				t.Fatalf("want problems naming %v, got %v", want, found)
			}
			for i, row := range want {
				if !strings.Contains(found[i], row+" | L pairable-capacity") || !strings.Contains(found[i], command) {
					t.Errorf("want the row %q and the update command, got %s", row, found[i])
				}
			}
		})
	}
	dir, r := held(t, on(first))
	if found := r.Hold(t, dir, false); !strings.Contains(strings.Join(found, "\n"), "run with -update-held-readings to write it") {
		t.Errorf("a lane with no file must say how to write it, got:\n%s", found)
	}
}

func TestHeldReadingsFileKeepsItsGeneratedText(t *testing.T) {
	dir, r := held(t, declaration())
	if problems := r.Hold(t, dir, true); len(problems) > 0 {
		t.Fatal(problems)
	}
	file := filepath.Join(dir, HeldReadingsFileName)
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	last := len(lines) - 1
	swapped := slices.Clone(lines)
	swapped[last], swapped[last-1] = swapped[last-1], swapped[last]
	for _, tc := range []struct{ name, text, want string }{
		{"two rows traded places", strings.Join(swapped, "\n") + "\n", HeldReadingsCommand(r.Lane)},
		{"one row appears twice", string(data) + lines[last] + "\n", "1 line(s) that no declaration makes"},
		{"one extra blank line", string(data) + "\n", HeldReadingsCommand(r.Lane)},
		{"the last newline is missing", strings.TrimSuffix(string(data), "\n"), HeldReadingsCommand(r.Lane)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(file, []byte(tc.text), 0o644); err != nil {
				t.Fatal(err)
			}
			if got := r.Hold(t, dir, false); len(got) != 1 || !strings.Contains(got[0], tc.want) {
				t.Errorf("expected one problem containing %q, got %v", tc.want, got)
			}
		})
	}
}

// TestParseHeldReadingsRefusesAnotherShape holds the reader to the file's
// six known fields.
func TestParseHeldReadingsRefusesAnotherShape(t *testing.T) {
	head := strings.Join(heldColumns, "\t") + "\n"
	for name, text := range map[string]string{
		"no column line":      "four-plain-push\tL pairable-capacity\tevery-tick\tany-case\tTestBudgetProbe\tcheckBudget\n",
		"five fields":         head + "four-plain-push\tL pairable-capacity\tevery-tick\tany-case\tTestBudgetProbe\n",
		"an unknown reading":  head + "four-plain-push\tZ nothing\tevery-tick\tany-case\tTestBudgetProbe\tcheckBudget\n",
		"an unknown cadence":  head + "four-plain-push\tL pairable-capacity\tsometimes\tany-case\tTestBudgetProbe\tcheckBudget\n",
		"an unknown limit":    head + "four-plain-push\tL pairable-capacity\tevery-tick\tnever\tTestBudgetProbe\tcheckBudget\n",
		"spaces, not tabs":    head + "four-plain-push L pairable-capacity every-tick any-case TestBudgetProbe checkBudget\n",
		"columns in disorder": "reading\twalk\tcounted\tlimit\tprobe\tby\n",
	} {
		t.Run(name, func(t *testing.T) {
			if lines, err := ParseHeldReadings([]byte("# a comment\n" + text)); err == nil {
				t.Errorf("the text parsed to %v, and it must be refused", lines)
			}
		})
	}
}

// TestLaneHeldReadingsFilesParse holds the two committed projections to
// the reader: each lane keeps its file, the file parses, and its lines
// stand in order with none twice. Whether every line of a file is one its
// lane's declarations make is TestHeldReadingsFile's in each lane.
func TestLaneHeldReadingsFilesParse(t *testing.T) {
	root, err := FindRepoRoot()
	if err != nil {
		t.Fatalf("repo root: %v", err)
	}
	for lane := range ScenarioLanes {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(HeldReadingsFile(lane))))
		if err != nil {
			t.Fatalf("%v", err)
		}
		lines, err := ParseHeldReadings(data)
		if err != nil {
			t.Fatalf("%s: %v", HeldReadingsFile(lane), err)
		}
		if len(lines) == 0 {
			t.Errorf("%s holds no line", HeldReadingsFile(lane))
		}
		for i := 1; i < len(lines); i++ {
			if slices.Compare(lines[i-1].fields(), lines[i].fields()) >= 0 {
				t.Errorf("%s: line %v does not stand after %v; the file is written in order by -update-held-readings", HeldReadingsFile(lane), lines[i], lines[i-1])
				break
			}
		}
	}
}

// TestAWalkWithNoTickReadGetsALineThatHoldsNothing proves the line of a
// walk that ends too early. A declaration lists under Unread the walks on
// which its assertion starts to read and reads no tick. Each gets a
// CountedNoTick line, which parses back and holds nothing. A walk listed
// there and under another word is refused.
func TestAWalkWithNoTickReadGetsALineThatHoldsNothing(t *testing.T) {
	early := declaration()
	early.Walks = func() []string { return []string{"four-plain-push"} }
	early.Unread = func() []string { return []string{"eight-two-rolling"} }
	dir, r := held(t, early)
	if problems := r.Hold(t, dir, true); len(problems) > 0 {
		t.Fatalf("writing the file: %v", problems)
	}
	data, err := os.ReadFile(filepath.Join(dir, HeldReadingsFileName))
	if err != nil {
		t.Fatal(err)
	}
	lines, err := ParseHeldReadings(data)
	if err != nil {
		t.Fatal(err)
	}
	want := HeldReadingLine{"eight-two-rolling", "L pairable-capacity", CountedNoTick, HeldWithoutProtocolChange, "TestBudgetProbe", "checkBudget"}
	if len(lines) != 2 || lines[0] != want || lines[0].Holds() || lines[0].HoldsToTolerance() {
		t.Fatalf("the walk with no tick read must get the line %v, which holds nothing, got %v", want, lines)
	}
	both := declaration()
	both.Unread = func() []string { return []string{"four-plain-push"} }
	dir, r = held(t, both)
	if problems := r.Hold(t, dir, true); !strings.Contains(strings.Join(problems, "\n"), "as not read and under another word") {
		t.Errorf("a walk listed as held and as not read must be refused, got %q", problems)
	}
}
