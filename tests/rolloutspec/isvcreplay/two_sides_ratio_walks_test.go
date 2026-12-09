package isvcreplay_test

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// twoSidesWalksFileName is the record of what the two-sides readings see on
// each walk: where a reading counts every tick and finds nothing, where the
// walk's ticks cannot show the picture, and every finding with its kind,
// its tick and its numbers. The file is written from a replay and never by
// hand.
const twoSidesWalksFileName = "two_sides_ratio_walks.tsv"

const twoSidesUpdateFlag = "update-two-sides-walks"

// twoSidesRewrite is the command that writes the record again.
const twoSidesRewrite = "write the record again with: go test ./tests/rolloutspec/isvcreplay/ -run '^TestTwoSidesWalksFile$' -" + twoSidesUpdateFlag

var (
	updateTwoSidesWalks = flag.Bool(twoSidesUpdateFlag, false,
		"rewrite "+twoSidesWalksFileName+" from one replay of every walk")
	twoSidesNamedWalks = flag.String("two-sides-walks", "",
		"comma-separated walks to replay and hold to "+twoSidesWalksFileName)
)

// countedAsideAfterOwnFault marks a walk that stages a fault of its own
// while both sides roll. The reading reads the ticks before the fault and
// stands aside from it on, so it holds nothing for the rest of the walk.
const countedAsideAfterOwnFault = "aside-after-own-fault"

// countedPartOfTheRoll marks a walk on which a reading read some of the
// ticks on which both sides rolled, and not all of them. The line holds
// nothing.
const countedPartOfTheRoll = "part-of-the-roll"

// countedOneTickPast marks a walk on which reading P read every tick and
// the new version stood past the group's tolerance on single ticks, never
// on two in a row. The reading fails on the second tick in a row, so it
// fails nothing on such a walk. The line holds nothing all the same: a start
// that takes one tick on a walk takes many five-second polls on a live
// service.
const countedOneTickPast = "one-tick-past-tolerance"

// twoSidesNoLimit is what the limit column says on a line the lane's held
// readings do not take.
const twoSidesNoLimit = "-"

var (
	twoSidesCountedWords = []string{
		rolloutspec.CountedEveryTick, rolloutspec.CountedToTolerance, countedOneTickPast, rolloutspec.CountedBetweenBatches,
		countedAsideAfterOwnFault, countedPartOfTheRoll, rolloutspec.CountedNamed,
	}
	// twoSidesLimitWords are the limits a line of the record may carry, in
	// the words of the lane's held readings.
	twoSidesLimitWords = []string{rolloutspec.HeldWithoutBudgetEdit, rolloutspec.HeldWithGroupBudgetEdit}
	twoSidesColumns    = []string{"walk", "reading", "counted", "limit", "class", "kind", "first", "ticks", "picture"}
)

// twoSidesLimitCounts says, per limit, what the walks under it do to their
// group's budget. A declaration ends what it counts with that sentence.
var twoSidesLimitCounts = map[string]string{
	rolloutspec.HeldWithoutBudgetEdit:   "The walk makes no edit to its group's budget while both sides roll.",
	rolloutspec.HeldWithGroupBudgetEdit: "The walk edits its group's budget while both sides roll.",
}

const twoSidesWalksHeader = `# What the two-sides readings see on each walk of the service lane that runs
# a prefill side and a decode side. A walk has no line for a reading that has
# nothing to read on it, and no line at all when no Instance changes revision
# while both sides roll.
#
# The counted column says in one word how a reading counts the walk. The word
# is the same on every line of a walk and reading. When more than one applies,
# the file writes the first of named-not-held, between-batches,
# aside-after-own-fault, part-of-the-roll and one-tick-past-tolerance.
#   every-tick            The reading counted the pods on every tick on which
#                         both sides rolled, and found nothing. Every Instance
#                         that changed revision showed between the two
#                         revisions on some tick. For reading P the new version
#                         stood past the group's tolerance on no tick.
#   every-tick-to-tolerance
#                         Reading P only. As every-tick: the new version stood
#                         past the group's tolerance on no tick, and the old
#                         version never for a start window. On the ticks the
#                         line names, a version stood more than one Instance
#                         ahead. The allowance is the tolerance where the
#                         operator's ratio rule plans both sides, and one
#                         Instance where it does not.
#   one-tick-past-tolerance
#                         Reading P only. The reading counted every tick, and
#                         the new version stood past the group's tolerance on
#                         single ticks, never on two in a row. The reading
#                         fails on the second tick in a row, so it fails
#                         nothing here. The line holds nothing all the same:
#                         a start that takes one tick on a walk takes many
#                         five-second polls on a live service.
#   between-batches       Some Instance stood on one revision on one tick and
#                         on the other on the next. The walk lands a whole step
#                         in one event, so no tick shows a picture inside the
#                         step.
#   aside-after-own-fault The walk stages a fault of its own: a pod lost or
#                         failed, a pod with no node to run on, a ready
#                         timeout, a replica deleted. The reading reads the
#                         ticks before it and stands aside from it on.
#   part-of-the-roll      The reading read some of the ticks on which both
#                         sides rolled, and not all of them. A group that keeps
#                         the ratio came or went in the middle of the roll, a
#                         side's push went back, or the operator set a
#                         partition.
#   named-not-held        The reading finds the picture it forbids.
# Only an every-tick or every-tick-to-tolerance line is proof of its
# reading.
# A count on a walk shows that the walk's script keeps the reading. It
# guards the engine only beside a gate probe on the same walk. The probe
# asks the engine's update gate about every start the walk stages, so it
# ties the script to the gate, and the reading counts what the script shows.
#
# What the readings wait for, and what a walk cannot show for that reason.
# Reading N fails on the fourth tick in a row. The new version of reading P
# fails on the second, and the old version of P and reading T once a picture
# has stood for a start window. A walk's pod serves a tick or a few after it
# starts, and a pod of a live service takes many five-second polls. So no
# walk shows a lead that lasts only while a side starts.
#
# The limit column says under which limit a line holds its reading, in the
# words of the lane's held-readings.tsv. no-mid-roll-edit: the walk makes no
# edit to its group's budget while both sides roll. The line says nothing of
# a roll that edits a budget or an update strategy in the middle.
# group-budget-edit: the budget the walk's group declares changes while both
# sides roll. The line also covers a roll that edits the group's budget. A
# change of the group's tolerance is no such edit. No line covers a roll that
# edits a side's own budget or strategy. A line that says every-tick, every-tick-to-tolerance
# or named-not-held carries a limit, and every other line says -.
#
# A line that names a finding fills five more columns. The class column names
# the finding, and the kind column what the walk does at that moment. The
# first column is the first tick the finding stands on, the ticks column how
# many ticks it stands on, and the picture column the counts on the first of
# them. A named-not-held line and an every-tick-to-tolerance line always name
# a finding. A between-batches, aside-after-own-fault or part-of-the-roll line
# of reading P names one where a version stood more than one Instance ahead
# and within the tolerance. A one-tick-past-tolerance line names the ticks on
# which the new version stood past the tolerance alone. Where a version also
# stood more than one Instance ahead within the tolerance, a second line of
# the walk names that.
#
# The picture of reading P is the version's prefill:decode Instances, then the
# prefill:decode counts the service asks for. Its class says which allowance
# the version is past. version-past-its-allowance is past the group's
# tolerance. version-past-one-instance is within the tolerance and more than
# one Instance ahead. version-past-its-allowance-on-one-tick is the new
# version past the tolerance on a tick that stood alone: the tick before and
# the tick after show it within the tolerance. It is a note and no finding,
# and its ticks column counts such ticks.
# The picture of reading N is each side's Instances that serve the new version,
# of the side's count: prefill, then decode.
# The picture of reading T is the version's prefill:decode Instances in
# rotation, then the prefill:decode counts the service asks for.
#
# The kind is read off the tick. It is the first of these that is true:
#   paused                 A pause of the operator stood while the picture stood.
#   partner-not-listed     Reading T only. The side the version lacks has Ready
#                          pods of that version, and the walk has not listed
#                          them yet.
#   no-start-staged        Reading T only. The walk stages no start for the side
#                          the version lacks: no create event of that side is
#                          followed by its ready event. The new version gets one
#                          sample plus startup slack. The old version also gets
#                          the other side's window when it is longer.
#   leaving-version        The picture is of the version the roll moves away
#                          from: the old one, or the new one once a side rolls
#                          back. No canary group lists both sides.
#   scale-up, scale-down   The service asks for more, or for fewer, Instances of
#                          a side than when the roll opened.
#   leaving-version-canary The picture is of the version the roll moves away
#                          from, under a canary group.
#   canary-step-at-rest    Reading P only. A canary group lists both sides, no
#                          pod of either side is starting or leaving, and the
#                          version stands within the group's tolerance.
#   canary-step            Any other picture under a canary group that lists
#                          both sides.
#   protocol-change        Readings N and T only. Serving pods carry two pairing
#                          protocols. Reading N names it for a lead past the
#                          whole budget of the side ahead.
#   push-back              A side rolls back to a revision it ran before.
# When none is true, the reading names the kind. Reading P:
# ahead-past-the-tolerance or ahead-within-the-tolerance. Reading N:
# one-batch-ahead where the side ahead leads by no more than its whole budget
# of Instances, started together, and out-of-step where it leads by more.
# Reading T: first-side-alone.
#
# two_sides_ratio_kinds.tsv says, per reading and kind, what the engine does
# there.
#
# The file is written from one replay of every walk, never by hand:
#   go test ./tests/rolloutspec/isvcreplay/ -run '^TestTwoSidesWalksFile$' -update-two-sides-walks
# The same test prints one walk tick by tick and holds it to its lines here:
#   go test ./tests/rolloutspec/isvcreplay/ -run '^TestTwoSidesWalksFile$' -two-sides-walks=<walk> -v
# TestServiceInvariantsOverTheCorpus replays every walk with the readings on.
# It fails on a finding this file does not name for the walk, and on a line
# here that the replay does not show. A walk with no line fails nothing while
# the readings find nothing on it.
`

// twoSidesLine is one line of the record.
type twoSidesLine struct {
	walk, reading, counted, limit, class, kind, first, ticks, picture string
}

func (l twoSidesLine) fields() []string {
	return []string{l.walk, l.reading, l.counted, l.limit, l.class, l.kind, l.first, l.ticks, l.picture}
}

// key is what names a finding in the record: the walk, the reading, the
// class and the kind.
func (l twoSidesLine) key() twoSidesLine {
	return twoSidesLine{walk: l.walk, reading: l.reading, class: l.class, kind: l.kind}
}

// namesAFinding reports a line that names a finding: its class, kind, first
// tick, count of ticks and picture are filled.
func (l twoSidesLine) namesAFinding() bool { return l.class != "-" }

// words is the line without its walk, as a finding quotes it.
func (l twoSidesLine) words() string {
	counted := l.counted
	if l.limit != twoSidesNoLimit {
		counted += " under " + l.limit
	}
	if !l.namesAFinding() {
		return counted
	}
	return fmt.Sprintf("%s %s as %s from tick %s on %s tick(s), first %s", counted, l.class, l.kind, l.first, l.ticks, l.picture)
}

// limitProblem says what is wrong with a line's limit, empty for nothing.
// A line the lane's held readings take carries the limit of its walk, and
// no other line carries one.
func (l twoSidesLine) limitProblem() string {
	carries := l.limit != twoSidesNoLimit
	if carries != twoSidesWordIsWritten(l.counted) || (carries && !slices.Contains(twoSidesLimitWords, l.limit)) {
		return fmt.Sprintf("a line that says %s, %s or %s carries one of the limits %s, and every other line says %s",
			rolloutspec.CountedEveryTick, rolloutspec.CountedToTolerance, rolloutspec.CountedNamed, strings.Join(twoSidesLimitWords, " and "), twoSidesNoLimit)
	}
	return ""
}

// problem says what is wrong with the form of a line, empty for nothing.
func (l twoSidesLine) problem() string {
	if _, known := twoSidesReadings[l.reading]; !known {
		return fmt.Sprintf("%q is no reading of the two_sides_ratio files", l.reading)
	}
	if !slices.Contains(twoSidesCountedWords, l.counted) {
		return fmt.Sprintf("%q is no counted word", l.counted)
	}
	if problem := l.limitProblem(); problem != "" {
		return problem
	}
	finding := l.namesAFinding()
	for _, field := range []string{l.class, l.kind, l.first, l.ticks, l.picture} {
		if (field == "-") == finding || field == "" {
			return "a line names a class, a kind, a first tick, a count of ticks and a picture, or none of them"
		}
	}
	if problem := l.findingProblem(finding); problem != "" || !finding {
		return problem
	}
	for _, number := range []string{l.first, l.ticks} {
		if _, err := strconv.Atoi(number); err != nil {
			return fmt.Sprintf("%q is no number", number)
		}
	}
	return ""
}

// findingProblem says what is wrong between a line's counted word and the
// finding it names or lacks, empty for nothing.
func (l twoSidesLine) findingProblem(finding bool) string {
	always := l.counted == rolloutspec.CountedNamed || l.counted == rolloutspec.CountedToTolerance || l.counted == countedOneTickPast
	alone := finding && pastTheToleranceOnOneTick(l.class)
	switch {
	case always && !finding:
		return fmt.Sprintf("a %s line names a finding", l.counted)
	case l.counted == rolloutspec.CountedEveryTick && finding:
		return "an every-tick line names no finding"
	case alone && l.counted != countedOneTickPast:
		return fmt.Sprintf("only a %s line names a tick on which the new version stood past the tolerance alone", countedOneTickPast)
	case finding && !alone && l.counted != rolloutspec.CountedNamed && !onlyPastOneInstance(l.class):
		return fmt.Sprintf("a %s line names no finding but a version more than one Instance ahead and within the tolerance", l.counted)
	}
	return ""
}

// twoSidesRecord is the walks file as the tests read it.
type twoSidesRecord struct {
	lines  []twoSidesLine
	byWalk map[string][]twoSidesLine
	// named lists every finding the file names, by walk, reading, class and
	// kind.
	named map[twoSidesLine]bool
	// counted is the one counted word the file gives a walk and reading.
	counted map[[2]string]string
	err     error
}

// names reports a finding the file names for a walk and reading, by class
// and kind.
func (r *twoSidesRecord) names(walk, reading, class, kind string) bool {
	return r.named[twoSidesLine{walk: walk, reading: reading, class: class, kind: kind}]
}

// tsvLines reads a tab-separated file whose comment lines start with #.
// The first line after the comments names the columns, every other line
// has that many fields, and the lines are sorted with none twice. each
// takes one line's fields, keeps the line, and returns what is wrong with
// it, empty for nothing. tsvLines returns the first thing wrong.
func tsvLines(data []byte, columns []string, each func(fields []string) string) error {
	var first error
	var last []string
	headed := false
	for n, text := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		fields := strings.Split(text, "\t")
		problem := ""
		switch {
		case !headed:
			headed = true
			if !slices.Equal(fields, columns) {
				problem = "the first line after the comment names the columns " + strings.Join(columns, ", ")
			}
		case len(fields) != len(columns):
			problem = fmt.Sprintf("%d fields, want %d", len(fields), len(columns))
		default:
			if problem = each(fields); problem == "" {
				if last != nil && slices.Compare(last, fields) >= 0 {
					problem = "the lines are sorted and none stands twice"
				}
				last = fields
			}
		}
		if problem != "" && first == nil {
			first = fmt.Errorf("line %d: %s", n+1, problem)
		}
	}
	return first
}

// parseTwoSidesWalks reads the record and keeps the first thing wrong with
// its form.
func parseTwoSidesWalks(data []byte) *twoSidesRecord {
	record := &twoSidesRecord{byWalk: map[string][]twoSidesLine{}, named: map[twoSidesLine]bool{}, counted: map[[2]string]string{}}
	record.err = tsvLines(data, twoSidesColumns, func(fields []string) string {
		line := twoSidesLine{
			walk: fields[0], reading: fields[1], counted: fields[2], limit: fields[3], class: fields[4], kind: fields[5],
			first: fields[6], ticks: fields[7], picture: fields[8],
		}
		if problem := line.problem(); problem != "" {
			return problem
		}
		pair := [2]string{line.walk, line.reading}
		if word, seen := record.counted[pair]; seen && word != line.counted {
			return fmt.Sprintf("%s has the counted words %s and %s for %s, and a walk and reading have one", line.walk, word, line.counted, line.reading)
		}
		record.counted[pair] = line.counted
		record.lines = append(record.lines, line)
		record.byWalk[line.walk] = append(record.byWalk[line.walk], line)
		if line.namesAFinding() {
			record.named[line.key()] = true
		}
		return ""
	})
	return record
}

var twoSidesWalks struct {
	once   sync.Once
	record *twoSidesRecord
}

// twoSidesWalksFile is the record, read once per test binary. A file that
// cannot be read is an empty record that carries the error.
func twoSidesWalksFile() *twoSidesRecord {
	twoSidesWalks.once.Do(func() {
		data, err := readWalksRecord(twoSidesWalksFileName)
		twoSidesWalks.record = parseTwoSidesWalks(data)
		if err != nil {
			twoSidesWalks.record.err = err
		}
	})
	return twoSidesWalks.record
}

// twoSidesWalksWhere lists the walks of the lane that have a line of the
// record the caller keeps, each once and in the record's order.
func twoSidesWalksWhere(keep func(twoSidesLine) bool) []string {
	var out []string
	for _, line := range twoSidesWalksFile().lines {
		if !keep(line) || corpusScenario(line.walk) == nil {
			continue
		}
		if len(out) == 0 || out[len(out)-1] != line.walk {
			out = append(out, line.walk)
		}
	}
	return out
}

// twoSidesWalksCounted lists the walks of the lane on which the record
// counts a reading in one way.
func twoSidesWalksCounted(reading, counted string) []string {
	return twoSidesWalksWhere(func(l twoSidesLine) bool { return l.reading == reading && l.counted == counted })
}

// twoSidesWalksUnder lists the walks of the lane on which the record counts
// a reading in one way under one limit.
func twoSidesWalksUnder(reading, counted, limit string) []string {
	return twoSidesWalksWhere(func(l twoSidesLine) bool {
		return l.reading == reading && l.counted == counted && l.limit == limit
	})
}

// Coverage depends on how many eligible pictures the reading checked and whether those pictures showed each move.
func (w *twoSidesWatch) cadence(result *twoSidesResult) string {
	pictures := w.openPictures
	if result.reading == readingVersionRatio || result.reading == readingStrandedPartner {
		pictures += w.versionCloses
	}
	switch {
	case w.landedWhole > 0:
		return rolloutspec.CountedBetweenBatches
	case result.aside > 0:
		return countedAsideAfterOwnFault
	case result.pictures < pictures:
		return countedPartOfTheRoll
	default:
		return rolloutspec.CountedEveryTick
	}
}

// countedWord is the one word the record gives the watch's walk for a
// reading. A finding the group's tolerance does not allow names the walk.
// A walk whose findings the tolerance allows keeps its cadence. Where the
// reading read every tick, one tick past the tolerance alone gives the walk
// a word of its own, and every-tick becomes every-tick-to-tolerance where
// the tolerance allows what the reading found.
func (w *twoSidesWatch) countedWord(result *twoSidesResult) string {
	w.closeTheWalk()
	for _, f := range result.findings {
		if !onlyPastOneInstance(f.class) {
			return rolloutspec.CountedNamed
		}
	}
	cadence := w.cadence(result)
	switch {
	case cadence != rolloutspec.CountedEveryTick:
		return cadence
	case len(result.lone) > 0:
		return countedOneTickPast
	case len(result.findings) > 0:
		return rolloutspec.CountedToTolerance
	}
	return cadence
}

// limitWord says under which limit the walk's lines hold a reading. A walk
// that edits its group's budget while both sides roll also covers a roll that
// edits the group's budget. A walk that makes no such edit covers no roll
// that edits a budget or an update strategy in the middle.
func (w *twoSidesWatch) limitWord() string {
	if w.edited {
		return rolloutspec.HeldWithGroupBudgetEdit
	}
	return rolloutspec.HeldWithoutBudgetEdit
}

// twoSidesWordIsWritten reports a counted word whose lines the lane's held
// readings take: the two words that hold a reading, and the word of a walk
// that names a finding the tolerance does not allow.
func twoSidesWordIsWritten(counted string) bool {
	switch counted {
	case rolloutspec.CountedEveryTick, rolloutspec.CountedToTolerance, rolloutspec.CountedNamed:
		return true
	}
	return false
}

// twoSidesFindingLines writes one line per class and kind of what a reading
// shows on a walk: the first tick it stands on, how many ticks, and the
// picture on the first. blank is the walk's line with nothing named.
func twoSidesFindingLines(blank twoSidesLine, shown []twoSidesFinding) []twoSidesLine {
	ticks := map[twoSidesLine]int{}
	var named []twoSidesLine
	for _, f := range shown {
		line := blank
		line.class, line.kind = f.class, f.kind
		if ticks[line.key()] == 0 {
			line.first, line.picture = strconv.Itoa(f.tick), f.picture
			named = append(named, line)
		}
		ticks[line.key()]++
	}
	for i := range named {
		named[i].ticks = strconv.Itoa(ticks[named[i].key()])
	}
	return named
}

// lines is what the watch saw over its walk, as the record writes it: per
// reading, one line per class and kind of finding, else one line with the
// counted word alone. A reading with nothing to read gets no line, and nor
// does a walk on which no Instance changed revision while both sides
// rolled. A line the lane's held readings take carries the walk's limit. A
// walk with the word of one tick past the tolerance also names those ticks.
func (w *twoSidesWatch) lines(walk string) []twoSidesLine {
	w.closeTheWalk()
	var out []twoSidesLine
	for _, result := range w.results {
		blank := twoSidesLine{
			walk: walk, reading: result.reading, counted: w.countedWord(result), limit: twoSidesNoLimit,
			class: "-", kind: "-", first: "-", ticks: "-", picture: "-",
		}
		if twoSidesWordIsWritten(blank.counted) {
			blank.limit = w.limitWord()
		}
		shown := result.findings
		if blank.counted == countedOneTickPast {
			shown = append(slices.Clone(shown), result.lone...)
		}
		switch {
		case len(shown) > 0:
			out = append(out, twoSidesFindingLines(blank, shown)...)
		case len(result.applied)+result.aside > 0 && w.shownInFlight+w.landedWhole > 0:
			out = append(out, blank)
		}
	}
	slices.SortFunc(out, func(a, b twoSidesLine) int { return slices.Compare(a.fields(), b.fields()) })
	return out
}

// lineWords renders the lines of one reading, in the record's order.
func lineWords(lines []twoSidesLine, reading string) []string {
	var out []string
	for _, line := range lines {
		if line.reading == reading {
			out = append(out, line.words())
		}
	}
	return out
}

// leftTheRecord returns, per reading, what the file says of the walk that
// the replay did not show. A reading that already returned a finding the
// file does not name is left out, and so is one the file has no line for.
func (w *twoSidesWatch) leftTheRecord(walk string, record *twoSidesRecord) []replay.Finding {
	var out []replay.Finding
	shown := w.lines(walk)
	for _, result := range w.results {
		recorded := lineWords(record.byWalk[walk], result.reading)
		now := lineWords(shown, result.reading)
		if w.unrecorded[result.reading] || len(recorded) == 0 || slices.Equal(recorded, now) {
			continue
		}
		out = append(out, replay.Finding{
			Invariant: result.reading[:1],
			Class:     result.reading[:1] + "/the-walks-file-says-otherwise",
			Detail: fmt.Sprintf("%s says of %s on this walk [%s] and the replay shows [%s]; %s",
				twoSidesWalksFileName, result.reading, strings.Join(recorded, "; "), strings.Join(now, "; "), twoSidesRewrite),
		})
	}
	return out
}

// renderTwoSidesWalks writes the record: what it is, the columns, the lines.
func renderTwoSidesWalks(lines []twoSidesLine) []byte {
	slices.SortFunc(lines, func(a, b twoSidesLine) int { return slices.Compare(a.fields(), b.fields()) })
	var b bytes.Buffer
	b.WriteString(twoSidesWalksHeader)
	b.WriteString(strings.Join(twoSidesColumns, "\t") + "\n")
	for _, line := range lines {
		b.WriteString(strings.Join(line.fields(), "\t") + "\n")
	}
	return b.Bytes()
}

// replayTwoSides replays one walk with the two-sides readings alone and
// returns their watch. change, when set, may hand the readings another
// picture of a tick than the walk's own.
func replayTwoSides(t *testing.T, walk string, change func(w *twoSidesWatch, view replay.TickView) replay.TickView) *twoSidesWatch {
	t.Helper()
	watch := newTwoSidesWatch(scenarioNamed(t, walk).scenario)
	observeWalk(t, walk, func(view replay.TickView) {
		if change != nil {
			view = change(watch, view)
		}
		watch.observe(view)
	})
	return watch
}

// findingsShown is how many findings a failure quotes before it counts the
// rest.
const findingsShown = 5

// holdWalkToTheRecord replays one walk and fails unless the readings show
// exactly what the file says of it. It prints every tick, so a person can
// check a line of the file against the pods.
func holdWalkToTheRecord(t *testing.T, walk string, record *twoSidesRecord) {
	t.Helper()
	tc := scenarioNamed(t, walk)
	watch := newTwoSidesWatch(tc.scenario)
	watch.tracing = true
	observe := func(view replay.TickView) { watch.observe(view) }
	if _, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
		t.Errorf("%s: the replay stopped after tick %d, and the readings read it up to there: %v", walk, watch.lastTick, err)
	}
	t.Logf("%s, tick by tick as prefill:decode Instances:\n  %s", walk, strings.Join(watch.trace, "\n  "))
	for _, result := range watch.results {
		recorded := lineWords(record.byWalk[walk], result.reading)
		now := lineWords(watch.lines(walk), result.reading)
		if slices.Equal(recorded, now) {
			t.Logf("%s: %s reads %d tick(s) and shows what the file says: [%s]", walk, result.reading, len(result.applied), strings.Join(now, "; "))
			continue
		}
		var quoted []string
		for i, f := range result.findings {
			if i == findingsShown {
				quoted = append(quoted, fmt.Sprintf("and %d more", len(result.findings)-findingsShown))
				break
			}
			quoted = append(quoted, fmt.Sprintf("tick %d: %s as %s: %s", f.tick, f.class, f.kind, f.detail))
		}
		t.Errorf("%s: %s says of %s [%s] and the replay shows [%s]\n  %s", walk, twoSidesWalksFileName, result.reading,
			strings.Join(recorded, "; "), strings.Join(now, "; "), strings.Join(quoted, "\n  "))
	}
}

// findingsOn lists the findings made on the given ticks, one sentence each.
func findingsOn(findings []twoSidesFinding, ticks ...int) []string {
	var out []string
	for _, f := range findings {
		if slices.Contains(ticks, f.tick) {
			out = append(out, fmt.Sprintf("tick %d: %s: %s", f.tick, f.class, f.detail))
		}
	}
	return out
}

// middleStretch picks ticks in a row from the middle of the ticks a reading
// read, never the last of them; nil when the reading read no such stretch.
func middleStretch(applied []int, length int) []int {
	for offset := 0; offset < len(applied); offset++ {
		for _, start := range []int{len(applied)/2 - offset, len(applied)/2 + offset} {
			end := start + length - 1
			if start >= 0 && end < len(applied)-1 && applied[end]-applied[start] == length-1 {
				return applied[start : end+1]
			}
		}
	}
	return nil
}

// ticksInARow is a stretch of a fixed number of ticks, whatever the walk.
func ticksInARow(n int) func(*twoSidesWatch) int {
	return func(*twoSidesWatch) int { return n }
}

// replayBrokenInTheMiddle is the control every reading shares. It replays a
// walk once as it is, picks ticks in a row from the middle of the ticks the
// reading read, and replays the walk again with those ticks broken. length
// says how many ticks to break, given the watch of the first replay. It
// returns the ticks it broke and the watch of the second replay, nil for a
// walk with no such stretch. A reading that looks at a walk's last tick
// alone finds nothing here.
func replayBrokenInTheMiddle(t *testing.T, walk, reading string, length func(*twoSidesWatch) int, breakIt func(w *twoSidesWatch, view replay.TickView) replay.TickView) ([]int, *twoSidesWatch) {
	t.Helper()
	first := replayTwoSides(t, walk, nil)
	broken := middleStretch(first.result(reading).applied, length(first))
	if broken == nil {
		return nil, nil
	}
	return broken, replayTwoSides(t, walk, func(w *twoSidesWatch, view replay.TickView) replay.TickView {
		if slices.Contains(broken, view.Tick) {
			return breakIt(w, view)
		}
		return view
	})
}

// brokenInTheMiddle runs replayBrokenInTheMiddle and returns the ticks it
// broke and what the reading found.
func brokenInTheMiddle(t *testing.T, walk, reading string, length func(*twoSidesWatch) int, breakIt func(w *twoSidesWatch, view replay.TickView) replay.TickView) ([]int, []twoSidesFinding) {
	t.Helper()
	broken, watch := replayBrokenInTheMiddle(t, walk, reading, length, breakIt)
	if broken == nil {
		return nil, nil
	}
	return broken, watch.result(reading).findings
}

// controlWalksTried is how many walks a control tries before it gives up. A
// walk too short to break in the middle proves nothing, so the control
// moves on to the next.
const controlWalksTried = 40

// firstWalkBroken runs the shared control on the walks the file counts a
// reading every tick, in the file's order. It returns the first walk that
// has a stretch to break, the ticks broken and what the reading found.
func firstWalkBroken(t *testing.T, reading string, length func(*twoSidesWatch) int, breakIt func(w *twoSidesWatch, view replay.TickView) replay.TickView) (string, []int, []twoSidesFinding) {
	t.Helper()
	for i, walk := range twoSidesWalksCounted(reading, rolloutspec.CountedEveryTick) {
		if i == controlWalksTried {
			break
		}
		if broken, findings := brokenInTheMiddle(t, walk, reading, length, breakIt); broken != nil {
			return walk, broken, findings
		}
	}
	return "", nil, nil
}

// The control needs a walk with a staged slow start and a serving prefill throughout the interval.
func firstSlowWalkBroken(t *testing.T, reading string, slowStages func(*replay.Scenario) bool, length int, breakIt func(w *twoSidesWatch, view replay.TickView) replay.TickView) (string, []int, []twoSidesFinding) {
	t.Helper()
	tried := 0
	for _, walk := range twoSidesWalksCounted(reading, rolloutspec.CountedEveryTick) {
		s := scenarioNamed(t, walk).scenario
		if !slowStages(s) || len(s.Timeline) < length+4 {
			continue
		}
		if tried == controlWalksTried {
			break
		}
		tried++
		first := replayTwoSides(t, walk, nil)
		applied := first.result(reading).applied
		broken := middleStretch(applied, length)
		if broken == nil || broken[0] <= applied[0] || !prefillServesOn(t, walk, broken) {
			continue
		}
		_, watch := replayBrokenInTheMiddle(t, walk, reading, ticksInARow(length), breakIt)
		return walk, broken, watch.result(reading).findings
	}
	return "", nil, nil
}

// prefillServesOn replays a walk and reports whether prefill serves on
// every given tick: the ticks a breaker can hold one-sided.
func prefillServesOn(t *testing.T, walk string, ticks []int) bool {
	t.Helper()
	serves := map[int]bool{}
	probe := newTwoSidesWatch(scenarioNamed(t, walk).scenario)
	observeWalk(t, walk, func(view replay.TickView) {
		if !slices.Contains(ticks, view.Tick) {
			return
		}
		// The probe never follows the roll, so every serving pod counts
		// as the new version: the count is every Instance that serves.
		if p, ok := probe.picture(view); ok {
			serves[view.Tick] = p.inRotation(v1beta1.EngineComponent, versionNew) > 0
		}
	})
	for _, tick := range ticks {
		if !serves[tick] {
			return false
		}
	}
	return true
}

// twoSidesDeclaredBy lists the functions the two-sides readings declare
// their lines with.
var twoSidesDeclaredBy = map[string]bool{}

// declareTwoSides declares that a two-sides reading holds its
// reading on the walks the file counts every tick, and lists the walks on
// which the file names a finding. It makes one declaration per limit, for
// the walks the file puts under it. The corpus test runs the reading: it
// fails on every finding the file does not name.
func declareTwoSides(reading, by, counts string, refuses func(t *testing.T) []string) {
	twoSidesDeclaredBy[by] = true
	for _, limit := range twoSidesLimitWords {
		declareHeld(heldReading{
			Reading: reading, Probe: "TestServiceInvariantsOverTheCorpus", By: by,
			Counts:  counts + " " + twoSidesLimitCounts[limit],
			Counted: rolloutspec.CountedEveryTick, Limit: limit,
			Walks:   func() []string { return twoSidesWalksUnder(reading, rolloutspec.CountedEveryTick, limit) },
			Named:   func() []string { return twoSidesWalksUnder(reading, rolloutspec.CountedNamed, limit) },
			Refuses: refuses,
		})
	}
}

// twoSidesWritesTheLine reports a walk whose line of the lane's held
// readings a two-sides reading writes: the walks file counts the reading
// there on every tick, to one Instance or to the tolerance, or names a
// finding the tolerance does not allow.
func twoSidesWritesTheLine(reading, walk string) bool {
	return twoSidesWordIsWritten(twoSidesWalksFile().counted[[2]string{walk, reading}])
}

// leftToOtherProbes is the declaration the lane makes of h, and why it
// makes none, "" when it makes one. A two-sides declaration stands as it
// is, unless no walk of the lane stands under its limit with its word.
// Another probe's declaration of the same letter loses the walks whose line
// a two-sides reading writes. The lane's file has one line per walk and
// reading, and a reading that counts the walk's pods on every tick says more
// than one that counts between batches.
func leftToOtherProbes(h heldReading) (heldReading, string) {
	if _, read := twoSidesReadings[h.Reading]; !read {
		return h, ""
	}
	own := twoSidesDeclaredBy[h.By]
	listed, kept := 0, 0
	rest := func(list func() []string) func() []string {
		if list == nil {
			return nil
		}
		var out []string
		for _, walk := range list() {
			listed++
			if own || !twoSidesWritesTheLine(h.Reading, walk) {
				out = append(out, walk)
			}
		}
		kept += len(out)
		return func() []string { return out }
	}
	h.Walks, h.Named = rest(h.Walks), rest(h.Named)
	switch {
	case own && kept == 0:
		return h, "no walk of the lane stands under that limit with that word"
	case listed > 0 && kept == 0:
		return h, "a two-sides reading writes the line of every walk it lists"
	}
	return h, ""
}

// TestTwoSidesWalksFile holds the form of the walks file. It replays no
// walk of its own: TestServiceInvariantsOverTheCorpus holds the file to the
// replay of every walk. With -two-sides-walks it replays the walks named
// and fails unless each shows exactly what the file says of it. With
// -update-two-sides-walks it replays every walk and writes the file.
func TestTwoSidesWalksFile(t *testing.T) {
	scenarios := loadScenarios(t)
	if *updateTwoSidesWalks {
		writeTwoSidesWalks(t, scenarios)
		return
	}
	record := twoSidesWalksFile()
	if record.err != nil {
		t.Fatalf("%s: %v; %s", twoSidesWalksFileName, record.err, twoSidesRewrite)
	}
	if gone := record.walksTheLaneLost(); gone > 0 {
		t.Logf("%s has lines of %d walk(s) the lane no longer has; they hold nothing. To drop them, %s", twoSidesWalksFileName, gone, twoSidesRewrite)
	}
	for _, name := range strings.FieldsFunc(*twoSidesNamedWalks, func(r rune) bool { return r == ',' || r == ' ' }) {
		holdWalkToTheRecord(t, name, record)
	}
}

// walksTheLaneLost counts the walks the file has lines of and the corpus
// does not hold. It leaves out the walks isTwinWalk reports.
func (r *twoSidesRecord) walksTheLaneLost() int {
	gone := 0
	for walk := range r.byWalk {
		if corpusScenario(walk) == nil && !isTwinWalk(walk) {
			gone++
		}
	}
	return gone
}

// writeTwoSidesWalks replays every walk once with every reader on and
// writes what the two-sides readings saw.
func writeTwoSidesWalks(t *testing.T, scenarios []loaded) {
	t.Helper()
	if kinds := twoSidesKindsFile(); kinds.err != nil {
		t.Fatalf("%s: %v", twoSidesKindsFileName, kinds.err)
	}
	replays := observedCorpus(t)
	var lines []twoSidesLine
	counts := map[string]int{}
	for i, tc := range scenarios {
		timeline := tc.scenario.Timeline
		if len(timeline) == 0 || !runsBothSides(tc.scenario) {
			continue
		}
		if replays[i].err != nil {
			t.Errorf("%s: the replay failed, so the record of the walk cannot be written: %v", tc.name, replays[i].err)
			continue
		}
		stored, ok := twoSidesCorpus.Load(tc.name)
		if !ok || stored.(*twoSidesWatch).lastTick != timeline[len(timeline)-1].Tick {
			t.Errorf("%s: the readings did not read the walk to its last tick", tc.name)
			continue
		}
		for _, line := range stored.(*twoSidesWatch).lines(tc.name) {
			lines = append(lines, line)
			counts[line.reading+" "+line.counted]++
		}
	}
	if twinTwoSidesLines != nil {
		for _, line := range twinTwoSidesLines(t) {
			lines = append(lines, line)
			counts[line.reading+" "+line.counted]++
		}
	}
	if t.Failed() {
		return
	}
	if err := writeWalksRecord(twoSidesWalksFileName, renderTwoSidesWalks(lines)); err != nil {
		t.Fatal(err)
	}
	for _, key := range slices.Sorted(func(yield func(string) bool) {
		for key := range counts {
			if !yield(key) {
				return
			}
		}
	}) {
		t.Logf("%s: %d line(s)", key, counts[key])
	}
}
