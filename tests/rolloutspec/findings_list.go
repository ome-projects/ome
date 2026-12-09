package rolloutspec

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
)

// A corpus count is a gate that reads one promise off every walk of a lane,
// on every tick, with no row per walk. A walk whose
// recording breaks the promise is a finding. The count keeps such a walk
// only while a line of its list file names the finding word for word, so a
// recording that changes its finding fails until someone reads it again.
//
// A line also says what stands behind its finding. Its last field reads
// "undecided" when the finding shows what the engine does and no rule of the
// lock says what it should do. The list then keeps the behaviour as
// recorded, and the reason says what the walk shows. The field reads "none"
// on every other line, such as a limit of the walk or of the count.

// FindingsListColumns are the fields of a line of a list file.
var FindingsListColumns = []string{"walk", "kind", "finding", "reason", "decision"}

// Undecided is the last field of a line whose finding shows a behaviour
// that no rule of the lock covers.
const Undecided = "undecided"

// NoDecision is the last field of every other line.
const NoDecision = "none"

// ListedFinding is one line of a list file: the kind of step behind the
// finding, the finding as the count words it, the reason the lane keeps
// the recording, and the line's last field.
type ListedFinding struct{ Kind, Finding, Why, Decision string }

// Waits reports a line whose last field reads undecided.
func (f ListedFinding) Waits() bool { return f.Decision == Undecided }

// waitsOn says in a sentence what the line's last field means.
func (f ListedFinding) waitsOn() string {
	if f.Waits() {
		return "No rule of the lock covers the behaviour behind it."
	}
	return "It leaves nothing undecided."
}

// FindingsList is the list file of one count.
type FindingsList struct {
	// File is the list's name beside the tests. Kinds are the kinds of step
	// a line may name, each with the sentence that says it.
	File  string
	Kinds map[string]string

	once  sync.Once
	walks map[string][]ListedFinding
	err   error
}

// ListReporter is the part of a test handle a list reports through.
type ListReporter interface {
	Helper()
	Log(args ...any)
	Errorf(format string, args ...any)
	Fatal(args ...any)
}

// CountTally is what the summary of a count adds up over a lane: the walks
// read, the walks on which the count put its question, and each number a
// walk's read carries, summed.
type CountTally struct {
	Walks, Asked int
	Of           []int
}

// Add adds one walk's numbers. The first number is how often the count put
// its question on the walk.
func (c *CountTally) Add(read ...int) {
	c.Walks++
	if len(read) > 0 && read[0] > 0 {
		c.Asked++
	}
	for len(c.Of) < len(read) {
		c.Of = append(c.Of, 0)
	}
	for i, n := range read {
		c.Of[i] += n
	}
}

// Listed are the list's lines by walk, read once per test binary.
func (l *FindingsList) Listed() (map[string][]ListedFinding, error) {
	l.once.Do(func() { l.walks, l.err = ReadFindingsList(l.File, l.Kinds) })
	return l.walks, l.err
}

// ReadFindingsList parses a list file: comment lines, the column names,
// then one line of five tab-separated fields per finding. It refuses a
// kind the count does not know, an empty field, a finding listed twice and
// a last field that reads neither "undecided" nor "none".
func ReadFindingsList(path string, kinds map[string]string) (map[string][]ListedFinding, error) {
	records, err := readFindingRecords(path)
	if err != nil {
		return nil, err
	}
	walks := map[string][]ListedFinding{}
	for _, fields := range records {
		walk, line := fields[0], ListedFinding{Kind: fields[1], Finding: fields[2], Why: fields[3], Decision: fields[4]}
		_, known := kinds[line.Kind]
		switch {
		case strings.TrimSpace(walk) == "" || strings.TrimSpace(line.Finding) == "" || strings.TrimSpace(line.Why) == "":
			return nil, fmt.Errorf("%s: a line of %q leaves a field empty", path, walk)
		case !known:
			return nil, fmt.Errorf("%s: %s names the kind %q, which the count does not know", path, walk, line.Kind)
		case line.Decision != Undecided && line.Decision != NoDecision:
			return nil, fmt.Errorf("%s: %s names its decision as %q: the last field says %q when no rule of the lock covers the behaviour, or %q",
				path, walk, line.Decision, Undecided, NoDecision)
		case slices.ContainsFunc(walks[walk], func(other ListedFinding) bool { return other.Finding == line.Finding }):
			return nil, fmt.Errorf("%s: %s lists one finding twice", path, walk)
		}
		walks[walk] = append(walks[walk], line)
	}
	return walks, nil
}

// Every reader of a list file parses the same tab-separated fields, including quoted findings.
func readFindingRecords(path string) ([][]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := csv.NewReader(bytes.NewReader(data))
	lines.Comma, lines.Comment, lines.LazyQuotes, lines.FieldsPerRecord = '\t', '#', true, len(FindingsListColumns)
	records, err := lines.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(records) == 0 || !slices.Equal(records[0], FindingsListColumns) {
		return nil, fmt.Errorf("%s: the first line after the comment names the columns %s", path, strings.Join(FindingsListColumns, ", "))
	}
	return records[1:], nil
}

// Compare holds one walk's findings to its lines. kept says, for each line
// whose finding the recording shows word for word, why the lane keeps it
// and what its last field says. problems are the lines whose finding
// the recording does not show, and the findings no line names.
func (l *FindingsList) Compare(lines []ListedFinding, says []string) (kept, problems []string) {
	for _, line := range lines {
		if slices.Contains(says, line.Finding) {
			kept = append(kept, fmt.Sprintf("kept with its listed finding: %s. %s %s", l.Kinds[line.Kind], line.Why, line.waitsOn()))
			continue
		}
		problems = append(problems, fmt.Sprintf("the walk is listed in %s with a finding its recording does not show: "+
			"take the line out or rewrite it. The line says: %s", l.File, line.Finding))
	}
	for _, finding := range says {
		if !slices.ContainsFunc(lines, func(line ListedFinding) bool { return line.Finding == finding }) {
			problems = append(problems, finding)
		}
	}
	return kept, problems
}

// HoldWalk holds one walk to the list. The walk passes when its recording
// shows exactly the findings its lines name, and no line names a finding
// the recording does not show.
func (l *FindingsList) HoldWalk(t ListReporter, walk string, says []string) {
	t.Helper()
	listed, err := l.Listed()
	if err != nil {
		t.Fatal(err)
		return
	}
	kept, problems := l.Compare(listed[walk], says)
	for _, line := range kept {
		t.Log(line)
	}
	for _, problem := range problems {
		t.Errorf("%s", problem)
	}
}

// HoldToWalks fails for every listed name that is no walk of the lane. It
// logs how many lines of the list read undecided.
func (l *FindingsList) HoldToWalks(t ListReporter, walks []string) {
	t.Helper()
	for _, name := range l.Names() {
		if !slices.Contains(walks, name) {
			t.Errorf("%s is listed in %s and is no walk of this lane", name, l.File)
		}
	}
	if waits, others := l.Waiting(); waits+others > 0 {
		t.Log(fmt.Sprintf("%s: %d line(s) read %s, and %d read %s", l.File, waits, Undecided, others, NoDecision))
	}
}

// Waiting counts the list's lines that read undecided, and those that
// read none. A list that does not read counts nothing.
func (l *FindingsList) Waiting() (waits, others int) {
	listed, err := l.Listed()
	if err != nil {
		return 0, 0
	}
	for _, lines := range listed {
		for _, line := range lines {
			if line.Waits() {
				waits++
			} else {
				others++
			}
		}
	}
	return waits, others
}

// NamesWith are the listed walks with a finding that holds the words, in
// order. A list that does not read names none, and the count's own test
// fails on the file.
func (l *FindingsList) NamesWith(words string) []string {
	listed, err := l.Listed()
	if err != nil {
		return nil
	}
	var out []string
	for name, lines := range listed {
		if slices.ContainsFunc(lines, func(line ListedFinding) bool { return strings.Contains(line.Finding, words) }) {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// Names are the listed walks in order.
func (l *FindingsList) Names() []string { return l.NamesWith("") }

// HeldWithout are the walks a count holds a reading on. asked are the
// walks on which the count put the reading's question. Those of them that
// are listed with a finding that holds the words are left out. A walk that
// gave the question nothing to read is held on nothing. A list that does
// not read leaves the reading with no walk.
func (l *FindingsList) HeldWithout(words string, asked []string) []string {
	if _, err := l.Listed(); err != nil {
		return nil
	}
	named := l.NamesWith(words)
	var out []string
	for _, walk := range asked {
		if !slices.Contains(named, walk) {
			out = append(out, walk)
		}
	}
	return out
}

// trafficExceptionsFile lists the service walks whose recording shows a
// share of traffic on a version with no serving pod, one line per
// finding, relative to the repository root.
const trafficExceptionsFile = "tests/rolloutspec/isvcreplay/traffic-on-a-version-with-no-serving-pod.tsv"
