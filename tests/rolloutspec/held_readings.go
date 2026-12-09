package rolloutspec

import (
	"bytes"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// A reading is one rule that every tick of a walk must keep, named by a
// letter. A test of a replay lane holds a reading when it counts the picture
// the reading forbids from the walk's own pods and rows, and fails on it.
// Each such test says so in Go, beside its assertion, with one HeldReading per
// reading. The lane's test TestHeldReadingsFile runs every declaration's
// control. With its update flag it writes the declarations into
// HeldReadingsFileName, one line per walk and reading. The file is what
// other tools read. Its rows must match the declarations.
//
// The contract of a declaration: the assertion named in By counts the
// forbidden picture from pods and rows on the ticks Counted names, and
// fails on it. A check that the walk follows what a gate answered is not
// a holder: a gate that answers wrong passes it.
//
// A line of the file proves less than it says. Refuses, the declaration's
// control, hands a helper one broken picture, and the lane's test fails
// when the helper finds nothing wrong with it. That proves one thing: the
// helper the control calls refuses that one picture. The Counted word, the
// walk list, the number in the probe's row and the call from the probe to
// the function named in By are the declaration's word. No test checks
// them, so a reviewer reads them with the declaration.

// HeldReadingsFileName is the projection each lane keeps beside its tests.
const HeldReadingsFileName = "held-readings.tsv"

// HeldReadingsTest is the test each lane holds its projection with, and
// HeldReadingsUpdateFlag the flag that makes it write the projection.
const (
	HeldReadingsTest       = "TestHeldReadingsFile"
	HeldReadingsUpdateFlag = "update-held-readings"
)

// HeldReadingsFile is a lane's projection, relative to the repository root.
func HeldReadingsFile(lane string) string {
	return path.Join(path.Dir(ScenarioLanes[lane]), HeldReadingsFileName)
}

// HeldReadingsCommand is the command that writes a lane's projection, run
// from the repository root.
func HeldReadingsCommand(lane string) string {
	return fmt.Sprintf("go test ./%s/ -run '^%s$' -%s", path.Dir(ScenarioLanes[lane]), HeldReadingsTest, HeldReadingsUpdateFlag)
}

// How often a declared assertion counts its reading. Only an assertion
// that counts on every tick is proof of a reading.
// CountedToTolerance counts on every tick too, and holds each version's
// ratio to the group's tolerance. That tolerance is the rule only where the
// operator's ratio rule plans both sides, and one Instance is the rule
// elsewhere, so such a line is proof for rolls of the first kind
// alone. CountedNamed marks a walk whose own row
// or record shows the reading broken and names it: the test accepts that
// picture, so the line holds nothing and says why. CountedNoTick marks a
// walk that ends as its final reading starts. The line holds nothing.
// One more tick on the walk gives the assertion its count.
const (
	CountedEveryTick      = "every-tick"
	CountedToTolerance    = "every-tick-to-tolerance"
	CountedBetweenBatches = "between-batches"
	CountedNamed          = "named-not-held"
	CountedNoTick         = "no-tick-read"
	CountedReported       = "report-only"
)

// ServingBandReading compares the total serving capacity of each pair of rollout group members.
const ServingBandReading = "ratio-band-violated"

// What a declared assertion needs of a roll before its line is proof of
// the reading there. HeldForAnyCase needs nothing. HeldWithoutProtocolChange is the
// limit of a serving count: it equals the count of Instances with a
// partner only while every serving pod has one, which a change of pairing
// protocol ends.
//
// The last two are the limits of a count that follows the roll's batches:
// the order of the batches, and the ratios of readings N, P and T. Such a
// count reads the roll its walk stages, and a roll that edits a budget or
// an update strategy in the middle plans its batches again. A
// walk under
// HeldWithoutBudgetEdit makes no edit to its rollout group's budget after
// the push, so the line is no proof for such a roll. A walk under
// HeldWithGroupBudgetEdit edits the group's budget after the push, so the
// line is also proof for a roll that edits the group's budget. No limit
// admits a roll that edits a side's own budget or strategy: a walk that
// stages such an edit needs a limit of its own.
//
// HeldBesideAServiceWalk is the limit of a count made on a service the
// lane stands in for one it does not run. Such a line is asked to hold its
// own walk, and it never answers alone: it is proof only beside a
// line that holds the reading on a cited walk of the service lane.
const (
	HeldForAnyCase            = "any-case"
	HeldWithoutProtocolChange = "no-protocol-change"
	HeldWithoutBudgetEdit     = "no-mid-roll-edit"
	HeldWithGroupBudgetEdit   = "group-budget-edit"
	HeldBesideAServiceWalk    = "beside-a-service-walk"
)

var (
	heldCountedWords = []string{CountedEveryTick, CountedToTolerance, CountedBetweenBatches, CountedNamed, CountedNoTick, CountedReported}
	heldLimitWords   = []string{HeldForAnyCase, HeldWithoutProtocolChange, HeldWithoutBudgetEdit, HeldWithGroupBudgetEdit, HeldBesideAServiceWalk}
	heldColumns      = []string{"walk", "reading", "counted", "limit", "probe", "by"}
	goIdentifier     = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)
)

// HeldReading is one test's statement that it holds a reading. T is the
// lane's test handle, which only Refuses uses.
type HeldReading[T any] struct {
	// Reading is a key of Readings: "L pairable-capacity".
	Reading string
	// Probe is the Go test that runs the assertion, and By the function
	// that fails on the forbidden picture.
	Probe, By string
	// Counts says in one sentence what the assertion counts, and from what.
	Counts string
	// Counted is CountedEveryTick, CountedToTolerance or
	// CountedBetweenBatches, and Limit one of the Held words.
	Counted, Limit string
	// Walks lists the walks the assertion holds the reading on, read from
	// the probe's own rows.
	Walks func() []string
	// Named lists the walks of the same rows that show the reading broken
	// and name it. Nil when the probe has no such rows.
	Named func() []string
	// Reported lists measured excursions that the walk reports while its batch rule controls progress.
	Reported func() []string
	// Unread lists walks that end before a tick can check their final reading.
	// Each gets a CountedNoTick line, which holds nothing.
	Unread func() []string
	// Refuses is the control. It runs a helper of the assertion on one
	// broken picture and returns what the helper found. An empty answer
	// means the helper accepts the picture, and the declaration does not
	// stand. A full answer proves that the helper refuses that picture, and
	// nothing of Counted, Walks or the number in the probe's row.
	Refuses func(t T) []string
}

// HeldReadingLine is one line of a lane's projection.
type HeldReadingLine struct {
	Walk, Reading, Counted, Limit, Probe, By string
}

func (l HeldReadingLine) fields() []string {
	return []string{l.Walk, l.Reading, l.Counted, l.Limit, l.Probe, l.By}
}

// Holds reports a line that is proof of its reading: the assertion counts
// on every tick.
func (l HeldReadingLine) Holds() bool { return l.Counted == CountedEveryTick }

// HoldsToTolerance reports a line that counts on every tick and holds each
// version's ratio to the group's tolerance. It is proof of the reading
// only where the operator's ratio rule plans both sides.
func (l HeldReadingLine) HoldsToTolerance() bool { return l.Counted == CountedToTolerance }

// HeldReadings collects one lane's declarations.
type HeldReadings[T any] struct {
	// Lane is the lane's name as ScenarioLanes spells it.
	Lane string
	// File is the projection Hold reads and writes, relative to the
	// lane's directory, and Test the test that holds it. Empty values
	// mean HeldReadingsFileName and HeldReadingsTest.
	File, Test string
	// IsWalk says whether a name is a walk the declarations may list.
	// Nil means a scenario file of the lane.
	IsWalk   func(name string) bool
	declared []HeldReading[T]
}

func (r *HeldReadings[T]) file() string {
	if r.File != "" {
		return r.File
	}
	return HeldReadingsFileName
}

func (r *HeldReadings[T]) test() string {
	if r.Test != "" {
		return r.Test
	}
	return HeldReadingsTest
}

// command is the command that writes the projection, run from the
// repository root.
func (r *HeldReadings[T]) command() string {
	return strings.Replace(HeldReadingsCommand(r.Lane), HeldReadingsTest, r.test(), 1)
}

// Declare adds one declaration. A probe file calls it from init, once per
// reading it holds.
func (r *HeldReadings[T]) Declare(h HeldReading[T]) {
	r.declared = append(r.declared, h)
}

// problems lists what a declaration lacks, each a sentence.
func (h HeldReading[T]) problems() []string {
	var out []string
	who := fmt.Sprintf("the declaration of %q by %s", h.Reading, h.Probe)
	if _, known := Readings[h.Reading]; !known {
		out = append(out, who+" names a reading that is no key of Readings")
	}
	if !goIdentifier.MatchString(h.Probe) || !strings.HasPrefix(h.Probe, "Test") {
		out = append(out, who+" must name the Go test that runs the assertion")
	}
	if !goIdentifier.MatchString(h.By) {
		out = append(out, who+" must name the function that fails on the forbidden picture")
	}
	if strings.TrimSpace(h.Counts) == "" {
		out = append(out, who+" must say what the assertion counts")
	}
	if h.Counted != CountedEveryTick && h.Counted != CountedToTolerance && h.Counted != CountedBetweenBatches {
		out = append(out, fmt.Sprintf("%s counts %q; an assertion counts %s, %s or %s", who, h.Counted, CountedEveryTick, CountedToTolerance, CountedBetweenBatches))
	}
	if !slices.Contains(heldLimitWords, h.Limit) {
		out = append(out, fmt.Sprintf("%s has the limit %q; the limits are %s", who, h.Limit, strings.Join(heldLimitWords, " and ")))
	}
	if h.Walks == nil || h.Refuses == nil {
		out = append(out, who+" must list its walks and carry a control that the assertion refuses")
	}
	if h.Reported != nil && h.Reading != ServingBandReading {
		out = append(out, who+" lists an advisory excursion for a reading other than the serving band")
	}
	return out
}

// alsoListed names each walk the declaration lists as not read and under
// another word too, one sentence a walk. A walk with no tick read holds
// nothing and names nothing.
func (h HeldReading[T]) alsoListed(listed map[string][]string) []string {
	var out []string
	for _, walk := range listed[CountedReported] {
		if slices.Contains(listed[h.Counted], walk) || slices.Contains(listed[CountedNamed], walk) {
			out = append(out, fmt.Sprintf("%s gives %s two grades for the same serving band", h.Probe, walk))
		}
	}
	for _, walk := range listed[CountedNoTick] {
		if slices.Contains(listed[h.Counted], walk) || slices.Contains(listed[CountedNamed], walk) || slices.Contains(listed[CountedReported], walk) {
			out = append(out, fmt.Sprintf("the declaration of %q by %s lists %s as not read and under another word: a walk with no tick read holds nothing and names nothing",
				h.Reading, h.Probe, walk))
		}
	}
	return out
}

// Lines projects the declarations: one line per walk and reading of each,
// in walk order, and what is wrong with the declarations. isWalk says
// whether a name is a walk of the lane.
func (r *HeldReadings[T]) Lines(isWalk func(string) bool) ([]HeldReadingLine, []string) {
	var lines []HeldReadingLine
	var problems []string
	seen := map[HeldReadingLine]bool{}
	for _, h := range r.declared {
		if found := h.problems(); len(found) > 0 {
			problems = append(problems, found...)
			continue
		}
		listed := map[string][]string{h.Counted: h.Walks()}
		if h.Named != nil {
			listed[CountedNamed] = h.Named()
		}
		if h.Reported != nil {
			listed[CountedReported] = h.Reported()
		}
		if h.Unread != nil {
			listed[CountedNoTick] = h.Unread()
		}
		problems = append(problems, h.alsoListed(listed)...)
		if len(listed[h.Counted])+len(listed[CountedNamed])+len(listed[CountedReported]) == 0 {
			problems = append(problems, fmt.Sprintf("the declaration of %q by %s lists no walk: a declaration that reads nothing must go", h.Reading, h.Probe))
		}
		for _, counted := range sortedKeys(listed) {
			for _, walk := range listed[counted] {
				line := HeldReadingLine{Walk: walk, Reading: h.Reading, Counted: counted, Limit: h.Limit, Probe: h.Probe, By: h.By}
				switch {
				case !isWalk(walk):
					problems = append(problems, fmt.Sprintf("the declaration of %q by %s lists %s, which is no walk of the %s lane", h.Reading, h.Probe, walk, laneWords[r.Lane]))
				case seen[line]:
					problems = append(problems, fmt.Sprintf("the declaration of %q by %s lists %s twice", h.Reading, h.Probe, walk))
				default:
					seen[line] = true
					lines = append(lines, line)
				}
			}
		}
	}
	slices.SortFunc(lines, func(a, b HeldReadingLine) int { return slices.Compare(a.fields(), b.fields()) })
	return lines, problems
}

// Refusals runs every declaration's control and returns one sentence per
// declaration whose control finds nothing wrong with the broken picture.
func (r *HeldReadings[T]) Refusals(t T) []string {
	var out []string
	for _, h := range r.declared {
		if h.Refuses == nil {
			continue
		}
		if len(h.Refuses(t)) == 0 {
			out = append(out, fmt.Sprintf("%s declares that %s holds %q, and %s accepts the broken picture its control hands it: "+
				"an assertion that finds nothing wrong with that picture does not hold the reading, so fix the assertion or take the declaration out",
				h.Probe, h.By, h.Reading, h.By))
		}
	}
	return out
}

// render writes the projection: a legend line per declaration, the column
// names, then the lines.
func (r *HeldReadings[T]) render(lines []HeldReadingLine) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "# The readings the %s replay tests hold, walk by walk.\n", laneWords[r.Lane])
	b.WriteString(strings.Replace(heldReadingsHeader, HeldReadingsTest, r.test(), 1))
	legend := make([]string, 0, len(r.declared))
	for _, h := range r.declared {
		legend = append(legend, fmt.Sprintf("# %s, %s, %s: %s (%s) %s\n", h.Reading, h.Counted, h.Limit, h.Probe, h.By, h.Counts))
	}
	slices.Sort(legend)
	for _, line := range legend {
		b.WriteString(line)
	}
	b.WriteString(strings.Join(heldColumns, "\t") + "\n")
	for _, line := range lines {
		b.WriteString(strings.Join(line.fields(), "\t") + "\n")
	}
	return b.Bytes()
}

const heldReadingsHeader = `# A line says that the test in the probe column counts the reading on the
# walk and fails on it, in the function the by column names. The counted
# column says how often: an every-tick line is proof of the reading, a
# between-batches line is not, and named-not-held marks a walk whose own
# row or record shows the reading broken and names it.
# every-tick-to-tolerance counts on every tick and holds each version's
# ratio to the group's tolerance. That tolerance applies where the
# operator's ratio rule plans both sides, so the line is proof for a roll
# that keeps the ratio or rolls both sides, and for no other. The lines of
# versionRatio.read give neither word to a walk that shows the new version
# past the tolerance on one tick: one tick of a walk is too short to say
# that the ratio is broken. The limit column says which rolls the line is
# proof for: no-protocol-change is
# a serving count, which counts the Instances with a partner only while no
# pairing protocol changes. no-mid-roll-edit is a count of batches, or of
# the two sides' ratio, on a walk that makes no edit to its group's budget
# after the push. It is no proof for a roll that edits a budget or an
# update strategy in its middle. group-budget-edit is such a count on a
# walk that edits the group's budget after the push. It is also proof for
# a roll that edits the group's budget. no-tick-read
# marks a walk that ends before a tick can check its final reading, even if
# it checked an earlier one. One more tick on that walk gives the test its
# count. beside-a-service-walk is the limit of a count on a service the
# lane stands in for one it does not run. Such a line is asked to hold its
# own walk and never answers alone: it is proof only beside a service
# walk that holds the reading.
#
# The file is written from the declarations beside the probes, never by
# hand: go test <this package> -run '^TestHeldReadingsFile$' -update-held-readings
# The test reports missing and extra rows. Each declared assertion must
# also reject the broken picture its control hands it.
#
# What each declaration counts:
`

// Hold runs each declaration's control and compares its rows with the file.
// An update writes the declared rows once all controls pass.
func (r *HeldReadings[T]) Hold(t T, dir string, update bool) []string {
	isWalk := r.IsWalk
	if isWalk == nil {
		isWalk = func(name string) bool {
			_, err := os.Stat(filepath.Join(dir, "scenarios", name+".yaml"))
			return err == nil
		}
	}
	lines, problems := r.Lines(isWalk)
	problems = append(problems, r.unknownProbes(dir)...)
	problems = append(problems, r.Refusals(t)...)
	rendered := r.render(lines)
	file := filepath.Join(dir, r.file())
	if update {
		if len(problems) == 0 {
			if err := os.WriteFile(file, rendered, 0o644); err != nil {
				problems = append(problems, err.Error())
			}
		}
		return problems
	}
	recorded, err := os.ReadFile(file)
	if err != nil {
		return append(problems, fmt.Sprintf("read %s (run with -%s to write it): %v", file, HeldReadingsUpdateFlag, err))
	}
	if bytes.Equal(recorded, rendered) {
		return problems
	}
	unmade := linesOnlyIn(recorded, rendered)
	unwritten := linesOnlyIn(rendered, recorded)
	if len(unmade) == 0 && len(unwritten) == 0 {
		return append(problems, fmt.Sprintf("%s differs in line order or line breaks. Run %s to update it.", file, r.command()))
	}
	if len(unmade) > 0 {
		problems = append(problems, r.describeLines(file, "line(s) that no declaration makes", unmade))
	}
	if len(unwritten) > 0 {
		problems = append(problems, r.describeLines(file, "declared line(s) missing", unwritten))
	}
	return problems
}

// unknownProbes lists the declarations whose probe is no test of the
// package under dir.
func (r *HeldReadings[T]) unknownProbes(dir string) []string {
	files, _ := filepath.Glob(filepath.Join(dir, "*_test.go"))
	tests := map[string]bool{}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			return []string{err.Error()}
		}
		for _, m := range testFuncDecl.FindAllSubmatch(data, -1) {
			tests[string(m[1])] = true
		}
	}
	var out []string
	for _, h := range r.declared {
		if !tests[h.Probe] {
			out = append(out, fmt.Sprintf("the declaration of %q names the probe %s, which is no test of this package", h.Reading, h.Probe))
		}
	}
	return out
}

// linesOnlyIn lists the lines of one text that the other lacks, in the
// first text's order. An empty line is no line.
func linesOnlyIn(text, other []byte) []string {
	have := map[string]int{}
	for _, line := range strings.Split(string(other), "\n") {
		have[line]++
	}
	var out []string
	for _, line := range strings.Split(string(text), "\n") {
		if have[line] > 0 {
			have[line]--
		} else if line != "" {
			out = append(out, line)
		}
	}
	return out
}

// describeLines gives a count and a sample so a large change stays readable.
func (r *HeldReadings[T]) describeLines(file, difference string, lines []string) string {
	const shown = 5
	sample := strings.Join(lines[:min(len(lines), shown)], "\n    ")
	return fmt.Sprintf("%s has %d %s:\n    %s\nRun %s to update it.",
		file, len(lines), difference, strings.ReplaceAll(sample, "\t", " | "), r.command())
}

// ParseHeldReadings reads a lane's projection and refuses a line that is
// not six known fields.
func ParseHeldReadings(data []byte) ([]HeldReadingLine, error) {
	var lines []HeldReadingLine
	headed := false
	for n, text := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
		if strings.HasPrefix(text, "#") || text == "" {
			continue
		}
		fields := strings.Split(text, "\t")
		if !headed {
			if !slices.Equal(fields, heldColumns) {
				return nil, fmt.Errorf("line %d: the first line after the comment names the columns %s", n+1, strings.Join(heldColumns, ", "))
			}
			headed = true
			continue
		}
		if len(fields) != len(heldColumns) {
			return nil, fmt.Errorf("line %d: %d fields, want %d (%s)", n+1, len(fields), len(heldColumns), strings.Join(heldColumns, ", "))
		}
		line := HeldReadingLine{Walk: fields[0], Reading: fields[1], Counted: fields[2], Limit: fields[3], Probe: fields[4], By: fields[5]}
		if _, known := Readings[line.Reading]; !known {
			return nil, fmt.Errorf("line %d: %q is no key of Readings", n+1, line.Reading)
		}
		if !slices.Contains(heldCountedWords, line.Counted) || !slices.Contains(heldLimitWords, line.Limit) {
			return nil, fmt.Errorf("line %d: counted %q and limit %q must be known words", n+1, line.Counted, line.Limit)
		}
		lines = append(lines, line)
	}
	return lines, nil
}

var testFuncDecl = regexp.MustCompile(`(?m)^func (Test\w+)\(`)
