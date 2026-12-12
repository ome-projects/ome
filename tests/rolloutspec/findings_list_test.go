package rolloutspec

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// listWritten writes a list file with one comment line above the text and
// returns its path.
func listWritten(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "list.tsv")
	if err := os.WriteFile(path, []byte("# a comment\n"+text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// listLine is one line of a list file.
func listLine(fields ...string) string { return strings.Join(fields, "\t") + "\n" }

// TestAListOfFindingsIsReadOrRefused holds the reader of the list files to
// its form. A file with two findings for one walk reads. The reader
// refuses a file with no column line, a line of another shape, a kind the
// count does not know, a finding listed twice, a line that gives no
// reason and a line whose last field is neither of its two words. Each
// refusal names the fault.
func TestAListOfFindingsIsReadOrRefused(t *testing.T) {
	kinds := map[string]string{"a-kind": "a kind of step"}
	columns := listLine(FindingsListColumns...)
	good := listLine("walk-a", "a-kind", "tick 2: a finding", "a reason", NoDecision)
	listed, err := ReadFindingsList(listWritten(t, columns+good+listLine("walk-a", "a-kind", "tick 3: another finding", "a reason", Undecided)), kinds)
	if err != nil || len(listed["walk-a"]) != 2 {
		t.Errorf("a file with two findings for one walk reads as %d line(s): %v", len(listed["walk-a"]), err)
	}
	refused := map[string][2]string{
		"no column line":                 {good, "names the columns"},
		"four fields":                    {columns + listLine("walk-a", "a-kind", "tick 2: a finding", "a reason"), "wrong number of fields"},
		"a kind the count does not know": {columns + listLine("walk-a", "another-kind", "tick 2: a finding", "a reason", NoDecision), "which the count does not know"},
		"a finding listed twice":         {columns + good + good, "lists one finding twice"},
		"a line that gives no reason":    {columns + listLine("walk-a", "a-kind", "tick 2: a finding", " ", NoDecision), "leaves a field empty"},
		"a line that names no decision":  {columns + listLine("walk-a", "a-kind", "tick 2: a finding", "a reason", " "), "names its decision as"},
	}
	for name, row := range refused {
		t.Run(name, func(t *testing.T) {
			if _, err := ReadFindingsList(listWritten(t, row[0]), kinds); err == nil || !strings.Contains(err.Error(), row[1]) {
				t.Errorf("the reader must refuse the file in words that hold %q, and it says: %v", row[1], err)
			}
		})
	}
}

// TestAListedLineSaysWhatItWaitsOn holds the last field of a line to its
// two words: undecided, when no rule of the lock covers the behaviour
// behind the finding, or none. The reader refuses any other word, a
// pointer to a list of questions among them.
func TestAListedLineSaysWhatItWaitsOn(t *testing.T) {
	kinds := map[string]string{"a-kind": "a kind of step"}
	columns := listLine(FindingsListColumns...)
	rows := []struct {
		decision     string
		reads, waits bool
	}{
		{NoDecision, true, false},
		{Undecided, true, true},
		{"Undecided", false, false},
		{"decided", false, false},
		{"7", false, false},
		{"row 7 of a list", false, false},
		{"undecided, see the list", false, false},
		{"no decision", false, false},
	}
	for _, row := range rows {
		t.Run(row.decision, func(t *testing.T) {
			text := columns + listLine("walk-a", "a-kind", "tick 2: a finding", "a reason", row.decision)
			listed, err := ReadFindingsList(listWritten(t, text), kinds)
			if (err == nil) != row.reads {
				t.Fatalf("the reader reads the field %q: %t, and it must: %t (%v)", row.decision, err == nil, row.reads, err)
			}
			if err == nil && listed["walk-a"][0].Waits() != row.waits {
				t.Errorf("a line with the field %q reads as undecided: %t, and it must: %t", row.decision, listed["walk-a"][0].Waits(), row.waits)
			}
		})
	}
	text := columns + listLine("walk-a", "a-kind", "tick 2: a finding", "a reason", Undecided) +
		listLine("walk-a", "a-kind", "tick 3: a finding", "a reason", NoDecision) +
		listLine("walk-b", "a-kind", "tick 5: a finding", "a reason", NoDecision)
	list := &FindingsList{File: listWritten(t, text), Kinds: kinds}
	if waits, others := list.Waiting(); waits != 1 || others != 2 {
		t.Errorf("the list counts %d undecided line(s) and %d other(s), and it holds 1 and 2", waits, others)
	}
}

// TestAListedFindingStandsForItselfAlone holds a listed walk to its line.
// The walk passes while its recording shows the listed finding and no
// other. It fails when the recording shows nothing, the same finding at
// another tick, or another finding beside the listed one. So a recording
// that changes fails until someone reads it again.
func TestAListedFindingStandsForItselfAlone(t *testing.T) {
	list := &FindingsList{File: "list.tsv", Kinds: map[string]string{"a-kind": "a kind of step"}}
	lines := []ListedFinding{{Kind: "a-kind", Finding: "tick 2: a finding", Why: "a reason", Decision: NoDecision}}
	const gone = "a finding its recording does not show"
	pictures := []struct {
		name     string
		lines    []ListedFinding
		says     []string
		kept     int
		problems []string
	}{
		{"the recording shows the listed finding and no other", lines, []string{"tick 2: a finding"}, 1, nil},
		{"the recording shows nothing", lines, nil, 0, []string{gone}},
		{"the recording shows the finding at another tick", lines, []string{"tick 3: a finding"}, 0, []string{gone, "tick 3: a finding"}},
		{"the recording shows another finding beside the listed one", lines, []string{"tick 2: a finding", "tick 4: another"}, 1, []string{"tick 4: another"}},
		{"a walk with no line shows a finding", nil, []string{"tick 2: a finding"}, 0, []string{"tick 2: a finding"}},
	}
	for _, picture := range pictures {
		t.Run(picture.name, func(t *testing.T) {
			kept, problems := list.Compare(picture.lines, picture.says)
			alike := len(problems) == len(picture.problems)
			for i := 0; alike && i < len(problems); i++ {
				alike = strings.Contains(problems[i], picture.problems[i])
			}
			if len(kept) != picture.kept || !alike {
				t.Errorf("the list keeps %d line(s) and names %d problem(s), and the picture has %d and %d:\n%s",
					len(kept), len(problems), picture.kept, len(picture.problems), strings.Join(problems, "\n"))
			}
		})
	}
	waiting := ListedFinding{Kind: "a-kind", Finding: "tick 2: a finding", Why: "A reason.", Decision: Undecided}
	if kept, _ := list.Compare([]ListedFinding{waiting}, []string{"tick 2: a finding"}); len(kept) != 1 || !strings.HasSuffix(kept[0], "A reason. No rule of the lock covers the behaviour behind it.") {
		t.Errorf("a kept undecided line must say so, and it reads: %v", kept)
	}
	if kept, _ := list.Compare(lines, []string{"tick 2: a finding"}); len(kept) != 1 || !strings.HasSuffix(kept[0], "It leaves nothing undecided.") {
		t.Errorf("a kept line that reads none must say so, and it reads: %v", kept)
	}
}

// TestAListedWalkIsHeldOnNothing holds the walks a count may declare to the
// list. A walk listed with a finding is named and not held. A walk the
// count asked nothing of is neither. A list that does not read leaves the
// count with no walk at all.
func TestAListedWalkIsHeldOnNothing(t *testing.T) {
	kinds := map[string]string{"a-kind": "a kind of step"}
	text := listLine(FindingsListColumns...) +
		listLine("walk-a", "a-kind", "tick 2: a row waits", "a reason", NoDecision) +
		listLine("walk-b", "a-kind", "tick 5: a hold stands", "a reason", Undecided)
	list := &FindingsList{File: listWritten(t, text), Kinds: kinds}
	asked := []string{"walk-a", "walk-b", "walk-c"}
	rows := []struct {
		name, words string
		held, named []string
	}{
		{"every listed walk is named, whatever its finding", "", []string{"walk-c"}, []string{"walk-a", "walk-b"}},
		{"a walk is named for the reading whose words its finding holds", "a row waits", []string{"walk-b", "walk-c"}, []string{"walk-a"}},
		{"words no finding holds name no walk", "a pod is gone", asked, nil},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			if held, named := list.HeldWithout(row.words, asked), list.NamesWith(row.words); !slices.Equal(held, row.held) || !slices.Equal(named, row.named) {
				t.Errorf("the list holds %v and names %v, and the row has %v and %v", held, named, row.held, row.named)
			}
		})
	}
	unread := &FindingsList{File: filepath.Join(t.TempDir(), "no-such-list.tsv"), Kinds: kinds}
	if held := unread.HeldWithout("", asked); len(held) != 0 {
		t.Errorf("a list that does not read holds %v, and it must hold no walk", held)
	}
}

// TestACountTallyAddsUpItsWalks holds the summary's arithmetic: every walk
// counts, a walk whose first number is zero was asked nothing, and each
// number is summed in its own place.
func TestACountTallyAddsUpItsWalks(t *testing.T) {
	var sum CountTally
	sum.Add(3, 1)
	sum.Add(0, 4)
	sum.Add(2, 0, 7)
	if sum.Walks != 3 || sum.Asked != 2 || !slices.Equal(sum.Of, []int{5, 5, 7}) {
		t.Errorf("the tally reads %d walks, %d asked and %v, and it must read 3, 2 and [5 5 7]", sum.Walks, sum.Asked, sum.Of)
	}
}
