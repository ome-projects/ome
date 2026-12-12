package rolloutspec

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// Each replay lane keeps a record of what the derived Service lists show
// on each of its walks, and a test that holds the record to a replay. This
// file has what both lanes share: the watch that reads one walk tick by
// tick, the record, and the test's three ways of running. A lane adds its
// own view of a tick.

// ServiceListWalksFileName is the record a lane keeps beside its tests. It
// is written from a replay and never by hand.
const ServiceListWalksFileName = "service_list_walks.tsv"

// ServiceListsTest is the test each lane holds its record with, and the
// two flags it reads.
const (
	ServiceListsTest           = "TestServiceListsDerivedFromThePods"
	ServiceListWalksUpdateFlag = "update-service-list-walks"
	ServiceListWalksReplayFlag = "service-list-walks"
)

// ServiceListsCommand is a lane's test with one flag, run from the
// repository root.
func ServiceListsCommand(lane, flag string) string {
	return fmt.Sprintf("go test ./%s/ -run '^%s$' -%s", path.Dir(ScenarioLanes[lane]), ServiceListsTest, flag)
}

// The words of the record's counted column beside CountedEveryTick and
// CountedNamed, and the class a lane's reader gives a tick it cannot read.
const (
	// ListNoPodServes marks a walk on which OME counts no pod as serving
	// on any tick. The reading has nothing to read there.
	ListNoPodServes = "no-pod-serves"
	// ListDelayedByHand marks a walk that delays the lane's own list by
	// hand in a way no tick's view shows.
	ListDelayedByHand = "list-delayed-by-hand"
	// ListNotDerived is the class of a tick whose Services the production
	// code refused to name.
	ListNotDerived = "lists-not-derived"
)

var (
	listCountedWords = []string{CountedEveryTick, ListNoPodServes, ListDelayedByHand, CountedNamed}
	listColumns      = []string{"walk", "counted", "class", "first", "ticks", "picture"}
)

// ListSeen is one finding of a walk: the tick, the class and the picture
// in words.
type ListSeen struct {
	Tick           int
	Class, Picture string
}

// listCost is what every watch of the test binary has spent so far.
var listCost struct{ ticks, nanos atomic.Int64 }

// ServiceListCost returns the ticks the watches of this test binary have
// read, and the time they spent between Begin and End. The time is summed
// over the workers that replay side by side.
func ServiceListCost() (ticks int64, spent time.Duration) {
	return listCost.ticks.Load(), time.Duration(listCost.nanos.Load())
}

// ListWatch follows the derived Service lists of one walk, tick by tick. A
// lane's reader opens each tick with Begin and closes it with End. In
// between it hands the watch each Component's lists with Read and its own
// findings with Find and Stands.
type ListWatch struct {
	// Ticks counts the ticks read, and ServingTicks those on which OME
	// counts some pod as serving.
	Ticks, ServingTicks int
	// Rolled lists the ticks on which two Services of one Component each
	// list a pod: a roll with both versions in service.
	Rolled []int
	// Events counts the hand-written endpoint events a lane compared with
	// the derived lists, and Later those it read a tick after their own.
	Events, Later int
	// Delayed is set by a lane whose walk delays the lane's own list by
	// hand in a way no tick's view shows.
	Delayed bool
	// Seen lists every finding, in tick order.
	Seen []ListSeen

	tick, opened   int
	began          time.Time
	served, rolled bool
	// stood counts, per picture, the ticks in a row it stood up to the
	// last tick, and stands the same for the open tick.
	stood, stands map[string]int
}

// Begin opens a tick.
func (w *ListWatch) Begin(tick int) {
	w.began = time.Now()
	w.tick, w.opened = tick, len(w.Seen)
	w.Ticks++
	w.served, w.rolled = false, false
	w.stands = map[string]int{}
}

// Read compares OME's own counts with the derived lists of one Component
// on the open tick.
func (w *ListWatch) Read(lists *DerivedLists, pods []*corev1.Pod) {
	w.served = w.served || slices.ContainsFunc(pods, CountedServing)
	w.rolled = w.rolled || lists.listing() > 1
	for _, finding := range lists.Findings(pods) {
		w.Find(finding.Class, finding.Detail)
	}
}

// Find records a finding on the open tick.
func (w *ListWatch) Find(class, picture string) {
	w.Seen = append(w.Seen, ListSeen{Tick: w.tick, Class: class, Picture: strings.Join(strings.Fields(picture), " ")})
}

// FindAt records a finding on an earlier tick, for a reader that learns of
// it once the walk has ended.
func (w *ListWatch) FindAt(tick int, class, picture string) {
	w.Seen = append(w.Seen, ListSeen{Tick: tick, Class: class, Picture: strings.Join(strings.Fields(picture), " ")})
	slices.SortStableFunc(w.Seen, func(a, b ListSeen) int { return cmp.Compare(a.Tick, b.Tick) })
}

// Stands says that a picture stands on the open tick. It becomes a finding
// on the tick on which it has stood for limit ticks in a row, and on every
// tick after that while it stands. A picture that one tick shows and the
// next does not is the list catching up.
func (w *ListWatch) Stands(class, subject, picture string, limit int) {
	key := class + "|" + subject
	w.stands[key] = w.stood[key] + 1
	if w.stands[key] >= limit {
		w.Find(class, fmt.Sprintf("%s, on %d ticks in a row", picture, w.stands[key]))
	}
}

// Line renders the open tick for a tick-by-tick trace: what the lane says
// of it, then every finding made on it.
func (w *ListWatch) Line(shown ...string) string {
	line := fmt.Sprintf("tick %d: %s", w.tick, strings.Join(shown, " | "))
	for _, seen := range w.Seen[w.opened:] {
		line += fmt.Sprintf("\n    %s: %s", seen.Class, seen.Picture)
	}
	return line
}

// End closes the open tick.
func (w *ListWatch) End() {
	if w.served {
		w.ServingTicks++
	}
	if w.rolled {
		w.Rolled = append(w.Rolled, w.tick)
	}
	w.stood, w.stands = w.stands, nil
	listCost.ticks.Add(1)
	listCost.nanos.Add(int64(time.Since(w.began)))
}

// MiddleOfTheRoll returns the middle one of the ticks on which two
// Services each listed a pod, and false for a walk with no such tick.
func (w *ListWatch) MiddleOfTheRoll() (int, bool) {
	if len(w.Rolled) == 0 {
		return 0, false
	}
	return w.Rolled[len(w.Rolled)/2], true
}

// counted is the word the record gives a walk on which nothing was found.
func (w *ListWatch) counted() string {
	switch {
	case w.ServingTicks == 0:
		return ListNoPodServes
	case w.Delayed:
		return ListDelayedByHand
	}
	return CountedEveryTick
}

// ListLine is one line of a lane's record.
type ListLine struct {
	Walk, Counted, Class, First, Ticks, Picture string
}

func (l ListLine) fields() []string {
	return []string{l.Walk, l.Counted, l.Class, l.First, l.Ticks, l.Picture}
}

// words is the line without its walk, as a failure quotes it.
func (l ListLine) words() string {
	if l.Counted != CountedNamed {
		return l.Counted
	}
	return fmt.Sprintf("%s %s from tick %s on %s tick(s), first: %s", l.Counted, l.Class, l.First, l.Ticks, l.Picture)
}

func compareListLines(a, b ListLine) int { return slices.Compare(a.fields(), b.fields()) }

// listLineOf reads one line's fields, and says what is wrong with their
// form, empty for nothing.
func listLineOf(fields []string) (ListLine, string) {
	if len(fields) != len(listColumns) {
		return ListLine{}, fmt.Sprintf("%d fields, want %d", len(fields), len(listColumns))
	}
	line := ListLine{Walk: fields[0], Counted: fields[1], Class: fields[2], First: fields[3], Ticks: fields[4], Picture: fields[5]}
	if !slices.Contains(listCountedWords, line.Counted) {
		return line, fmt.Sprintf("%q is no counted word", line.Counted)
	}
	named := line.Counted == CountedNamed
	for _, field := range fields[2:] {
		if field == "" || (field == "-") == named {
			return line, "a " + CountedNamed + " line names a class, a first tick, a count of ticks and a picture, and no other line does"
		}
	}
	if !named {
		return line, ""
	}
	for _, number := range []string{line.First, line.Ticks} {
		if _, err := strconv.Atoi(number); err != nil {
			return line, fmt.Sprintf("%q is no number", number)
		}
	}
	return line, ""
}

// Lines is what the watch saw over its walk, as the record writes it: one
// line per class of finding, else one line with the counted word.
func (w *ListWatch) Lines(walk string) []ListLine {
	if len(w.Seen) == 0 {
		return []ListLine{{Walk: walk, Counted: w.counted(), Class: "-", First: "-", Ticks: "-", Picture: "-"}}
	}
	var lines []ListLine
	ticks, last := map[string]int{}, map[string]int{}
	for _, seen := range w.Seen {
		if _, known := ticks[seen.Class]; !known {
			lines = append(lines, ListLine{Walk: walk, Counted: CountedNamed, Class: seen.Class, First: strconv.Itoa(seen.Tick), Picture: seen.Picture})
			ticks[seen.Class], last[seen.Class] = 1, seen.Tick
			continue
		}
		if last[seen.Class] != seen.Tick {
			ticks[seen.Class]++
			last[seen.Class] = seen.Tick
		}
	}
	for i := range lines {
		lines[i].Ticks = strconv.Itoa(ticks[lines[i].Class])
	}
	slices.SortFunc(lines, compareListLines)
	return lines
}

func listWords(lines []ListLine) string {
	words := make([]string, 0, len(lines))
	for _, line := range lines {
		words = append(words, line.words())
	}
	return strings.Join(words, "; ")
}

// Hold compares the walk's recorded rows with its replay. A new finding
// names the first tick that showed it.
func (w *ListWatch) Hold(walk string, recorded []ListLine) []string {
	named := map[string]bool{}
	for _, line := range recorded {
		named[line.Class] = true
	}
	var out []string
	for _, seen := range w.Seen {
		if named[seen.Class] {
			continue
		}
		named[seen.Class] = true
		out = append(out, fmt.Sprintf("tick %d: %s: %s. %s names no such finding for %s", seen.Tick, seen.Class, seen.Picture, ServiceListWalksFileName, walk))
	}
	if len(out) > 0 {
		return out
	}
	now := w.Lines(walk)
	if len(recorded) == 0 {
		return []string{fmt.Sprintf("%s is missing %s. The replay shows [%s]", ServiceListWalksFileName, walk, listWords(now))}
	}
	if !slices.Equal(recorded, now) {
		out = append(out, fmt.Sprintf("%s records [%s] for %s. The replay shows [%s]", ServiceListWalksFileName, listWords(recorded), walk, listWords(now)))
	}
	return out
}

// ListRecord is a lane's record as its tests read it.
type ListRecord struct {
	Lines  []ListLine
	byWalk map[string][]ListLine
	// Err is the first thing wrong with the record's form, or the error
	// of reading it.
	Err error
}

// Of returns the record's lines of one walk.
func (r *ListRecord) Of(walk string) []ListLine { return r.byWalk[walk] }

func (r *ListRecord) walksWithoutScenarios(walks []string) []string {
	extra := maps.Clone(r.byWalk)
	for _, walk := range walks {
		delete(extra, walk)
	}
	return slices.Sorted(maps.Keys(extra))
}

// Walks lists the walks the record counts in one way, in the record's
// order. isWalk says whether a name is still a walk of the lane.
func (r *ListRecord) Walks(counted string, isWalk func(string) bool) []string {
	var out []string
	for _, line := range r.Lines {
		if line.Counted != counted || !isWalk(line.Walk) {
			continue
		}
		if len(out) == 0 || out[len(out)-1] != line.Walk {
			out = append(out, line.Walk)
		}
	}
	return out
}

// recordRow is one line of a record that is neither blank nor a comment,
// with its number in the file.
type recordRow struct {
	n      int
	fields []string
}

func recordRows(text string) []recordRow {
	var rows []recordRow
	for n, line := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		rows = append(rows, recordRow{n: n + 1, fields: strings.Split(line, "\t")})
	}
	return rows
}

// ParseListRecord reads a record and stops at the first thing wrong with
// its form.
func ParseListRecord(data []byte) *ListRecord {
	record := &ListRecord{byWalk: map[string][]ListLine{}}
	rows := recordRows(string(data))
	if len(rows) == 0 || !slices.Equal(rows[0].fields, listColumns) {
		record.Err = fmt.Errorf("the first line after the comment names the columns %s", strings.Join(listColumns, ", "))
		return record
	}
	for k, row := range rows[1:] {
		line, problem := listLineOf(row.fields)
		if problem == "" && k > 0 && slices.Compare(rows[k].fields, row.fields) >= 0 {
			problem = "the lines are sorted and none stands twice"
		}
		if problem != "" {
			record.Err = fmt.Errorf("line %d: %s", row.n, problem)
			return record
		}
		record.Lines = append(record.Lines, line)
		record.byWalk[line.Walk] = append(record.byWalk[line.Walk], line)
	}
	return record
}

// ReadListRecord reads the record under dir. A record that cannot be read
// is an empty one that carries the error.
func ReadListRecord(dir string) *ListRecord {
	data, err := os.ReadFile(filepath.Join(dir, ServiceListWalksFileName))
	if err != nil {
		return &ListRecord{byWalk: map[string][]ListLine{}, Err: err}
	}
	return ParseListRecord(data)
}

const listRecordHeader = `# What the derived Service lists show on each walk of the %[1]s replay lane.
#
# The test checks that every pod that is live, Ready and
# serving is listed in the Service of its version, and no Service entry
# points at a pod that is gone. On a cluster the endpoints controller writes
# that list. No lane runs it, so the test derives the list on every tick.
# The production code names the Services and builds their selectors. A
# selected pod is listed while its Ready condition and every readiness gate
# it declares are True, nobody has asked for its deletion, and its
# containers have not stopped for good.
#
# The test reads a list it works out itself. So it has no reading for an
# entry that outlives its pod: a list worked out from the pods cannot hold a
# pod that is gone. That half of the rule needs a cluster, and this file
# is no proof of it.
#
# One line per walk, or one line per class of finding.
#
# The counted column:
#   every-tick            Some pod served on some tick, and the test found
#                         nothing on any tick.
#   no-pod-serves         OME counts no pod as serving on any tick, so the
#                         reading has nothing to read.
#   list-delayed-by-hand  The walk delays the lane's own list by hand. No
#                         tick's view shows that list, so the delay cannot
#                         be held to the pods. The test found nothing in
#                         what it could read.
#   named-not-held        The test finds a picture it forbids. The class
#                         column names it. The first column is the first
#                         tick it stands on, the ticks column how many
#                         ticks, and the picture column the first of them
#                         in words.
#
# The classes both lanes share:
#   serving-pod-not-listed[<why>]  OME counts a pod as serving, and the
#                         Service of the pod's version does not list it. A
#                         user would see a healthy pod that gets no traffic.
#   listed-pod-not-counted  A Service lists a pod that OME does not count
#                         as serving.
#   other-version-listed  The Service of one version keeps an entry for a
#                         pod of another version. A user would see one
#                         version answer traffic meant for another.
#   own-count-differs     The service controller's own count of a version's
#                         serving pods is not the length of that version's
#                         list. The count also takes a gang's workers, and
#                         no Service lists a worker. So for a version with
#                         workers the finding is a count without a list, or
#                         a list without a count.
#   lists-not-derived     The production code refused to name the Services
#                         of the tick's pods.
%[2]s#
# Only an every-tick line is proof of the reading. It proves the half
# about a serving pod that must be listed, and never the half about an
# entry that outlives its pod.
#
# The file is written from one replay of every walk, never by hand:
#   %[3]s
# The same test replays the walks named, or all of them, with no other
# reader on. It prints each tick of a named walk and holds every walk it
# replays to its lines here:
#   %[4]s=<walk>[,<walk>] -v
#   %[4]s=all
# Without a flag the test compares every walk with its recorded rows.
# It reports the walk for each missing, extra or changed row.
`

// RenderListRecord writes a lane's record: what it is, the columns, the
// lines in order.
func RenderListRecord(lane ListLane, lines []ListLine) []byte {
	slices.SortFunc(lines, compareListLines)
	var b bytes.Buffer
	fmt.Fprintf(&b, listRecordHeader, laneWords[lane.Lane], lane.Classes,
		ServiceListsCommand(lane.Lane, ServiceListWalksUpdateFlag), ServiceListsCommand(lane.Lane, ServiceListWalksReplayFlag))
	b.WriteString(strings.Join(listColumns, "\t") + "\n")
	for _, line := range lines {
		b.WriteString(strings.Join(line.fields(), "\t") + "\n")
	}
	return b.Bytes()
}

// PerReplay keeps one value for each observed replay of a lane. A lane
// replays its walks side by side, so the values are kept under a lock.
type PerReplay[K comparable, V any] struct {
	values sync.Map
}

// Of returns the value kept for a replay, and keeps a fresh one the first
// time the replay asks.
func (p *PerReplay[K, V]) Of(replay K, fresh func() V) V {
	if kept, ok := p.values.Load(replay); ok {
		return kept.(V)
	}
	kept, _ := p.values.LoadOrStore(replay, fresh())
	return kept.(V)
}

// Get returns the value kept for a replay, and false when it never asked.
func (p *PerReplay[K, V]) Get(replay K) (V, bool) {
	kept, ok := p.values.Load(replay)
	if !ok {
		var none V
		return none, false
	}
	return kept.(V), true
}

// ListLane is what a lane hands HoldServiceLists.
type ListLane struct {
	// Lane is the lane's name as ScenarioLanes spells it.
	Lane string
	// Classes describes the classes of finding the lane adds, as comment
	// lines of the record.
	Classes string
	// Walks names the lane's walks in corpus order.
	Walks []string
	// Observed returns what the watch saw on walk i in the lane's one
	// replay of every walk, and the error that replay ended with.
	Observed func(i int) (*ListWatch, error)
	// Replay replays walk i with no other reader on. With tracing set it
	// also returns one line per tick.
	Replay func(i int, tracing bool) (*ListWatch, []string, error)
}

func (l ListLane) rewrite() string {
	return "write the record again with: " + ServiceListsCommand(l.Lane, ServiceListWalksUpdateFlag)
}

// ListT is what the test of the Service lists asks of a test handle. The
// handle of a Go test has it.
type ListT[T any] interface {
	Helper()
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
	Logf(format string, args ...any)
	Failed() bool
	Run(name string, f func(T)) bool
}

// HoldServiceLists is a lane's test of its Service lists. With update set
// it replays every walk and writes the record. With walks named it replays
// those walks, or every walk for the word all, with no other reader on and
// holds each to the record. With neither it holds the record to the lane's
// one replay of every walk.
func HoldServiceLists[T ListT[T]](t T, lane ListLane, update bool, named string) {
	t.Helper()
	if update {
		writeListRecord(t, lane)
		return
	}
	data, err := os.ReadFile(ServiceListWalksFileName)
	if err != nil {
		t.Fatalf("%s: %v. %s", ServiceListWalksFileName, err, lane.rewrite())
	}
	record := ParseListRecord(data)
	if record.Err != nil {
		t.Fatalf("%s: %v. %s", ServiceListWalksFileName, record.Err, lane.rewrite())
	}
	if !bytes.Equal(data, RenderListRecord(lane, record.Lines)) {
		t.Errorf("%s has different comments or line breaks. %s", ServiceListWalksFileName, lane.rewrite())
	}
	for _, walk := range record.walksWithoutScenarios(lane.Walks) {
		t.Errorf("%s lists %s, which has no scenario (%s)", ServiceListWalksFileName, walk, lane.rewrite())
	}
	if named != "" {
		replayListWalks(t, lane, record, named)
		return
	}
	shown := map[string]int{}
	for i, walk := range lane.Walks {
		t.Run(walk, func(t T) {
			watch, err := lane.Observed(i)
			if err != nil {
				t.Fatalf("%v", err)
			}
			shown[watch.Lines(walk)[0].Counted]++
			shown[listEventsRead] += watch.Events
			shown[listEventsReadLater] += watch.Later
			for _, problem := range watch.Hold(walk, record.Of(walk)) {
				t.Errorf("%s; when the walk is meant to show this, %s", problem, lane.rewrite())
			}
		})
	}
	logListCounts(t, shown)
}

// The keys under which the test adds up the hand-written endpoint events
// it read, beside the counted words.
const (
	listEventsRead      = "hand-written endpoint events read"
	listEventsReadLater = "of them a tick after the engine's own write"
)

// logListCounts reports how many walks, events and ticks the test read.
func logListCounts[T ListT[T]](t T, shown map[string]int) {
	for _, word := range listCountedWords {
		t.Logf("%s: %d walk(s)", word, shown[word])
	}
	t.Logf("%s: %d, %s: %d", listEventsRead, shown[listEventsRead], listEventsReadLater, shown[listEventsReadLater])
	ticks, spent := ServiceListCost()
	t.Logf("the lists were derived on %d tick(s) in %s of processor time", ticks, spent.Round(time.Millisecond))
}

// writeListRecord replays every walk once with every reader of the lane on
// and writes what the watch saw.
func writeListRecord[T ListT[T]](t T, lane ListLane) {
	var lines []ListLine
	shown, classes := map[string]int{}, map[string]int{}
	rolls := map[string]*ListWatch{}
	for i, walk := range lane.Walks {
		watch, err := lane.Observed(i)
		if err != nil {
			t.Errorf("%s: the replay did not read the walk to its end, so its lines cannot be written: %v", walk, err)
			continue
		}
		own := watch.Lines(walk)
		lines = append(lines, own...)
		shown[own[0].Counted]++
		shown[listEventsRead] += watch.Events
		shown[listEventsReadLater] += watch.Later
		for _, line := range own {
			classes[line.Class]++
		}
		if own[0].Counted == CountedEveryTick {
			rolls[walk] = watch
		}
	}
	if t.Failed() {
		return
	}
	if err := os.WriteFile(ServiceListWalksFileName, RenderListRecord(lane, lines), 0o644); err != nil {
		t.Fatalf("%v", err)
	}
	logListCounts(t, shown)
	delete(classes, "-")
	for _, class := range slices.Sorted(maps.Keys(classes)) {
		t.Logf("%s %s: %d walk(s)", CountedNamed, class, classes[class])
	}
	longest := slices.SortedFunc(maps.Keys(rolls), func(a, b string) int {
		return cmp.Or(cmp.Compare(len(rolls[b].Rolled), len(rolls[a].Rolled)), cmp.Compare(a, b))
	})
	for _, walk := range longest[:min(len(longest), 40)] {
		t.Logf("a roll for a control: %s shows two Services listing a pod on %d tick(s) and writes %d endpoint event(s) by hand", walk, len(rolls[walk].Rolled), rolls[walk].Events)
	}
}

// replayed is one walk replayed with no other reader on.
type replayed struct {
	watch *ListWatch
	ticks []string
	err   error
}

// replayListWalks replays the walks named, or every walk for the word all,
// with the watch alone, and holds each to the record. It prints each tick
// of a walk that is named.
func replayListWalks[T ListT[T]](t T, lane ListLane, record *ListRecord, named string) {
	var picked []int
	for _, name := range strings.Split(named, ",") {
		name = strings.TrimSpace(name)
		switch i := slices.Index(lane.Walks, name); {
		case name == "all":
			picked = make([]int, len(lane.Walks))
			for i := range picked {
				picked[i] = i
			}
		case i >= 0:
			picked = append(picked, i)
		case name != "":
			t.Errorf("%s is no walk of the %s lane", name, laneWords[lane.Lane])
		}
	}
	results := make([]replayed, len(picked))
	EachInParallel(len(picked), func(k int) {
		watch, ticks, err := lane.Replay(picked[k], named != "all")
		results[k] = replayed{watch: watch, ticks: ticks, err: err}
	})
	differ := 0
	for k, i := range picked {
		walk, got := lane.Walks[i], results[k]
		same := t.Run(walk, func(t T) {
			if len(got.ticks) > 0 {
				t.Logf("%s, tick by tick:\n  %s", walk, strings.Join(got.ticks, "\n  "))
			}
			if got.err != nil {
				t.Errorf("the replay stopped, and the lists were read up to there: %v", got.err)
			}
			for _, problem := range got.watch.Hold(walk, record.Of(walk)) {
				t.Errorf("%s", problem)
			}
			t.Logf("%s shows [%s] on %d tick(s): a pod serves on %d of them, and two Services each list a pod on %d", walk, listWords(got.watch.Lines(walk)), got.watch.Ticks, got.watch.ServingTicks, len(got.watch.Rolled))
		})
		if !same {
			differ++
		}
	}
	t.Logf("%d of %d walk(s) replayed differ from %s", differ, len(picked), ServiceListWalksFileName)
}

// FirstServingPod names the first pod, in name order, that OME counts as
// serving. It is empty when none serves.
func FirstServingPod[K comparable](pods map[K][]*corev1.Pod) string {
	first := ""
	for _, list := range pods {
		for _, pod := range list {
			if CountedServing(pod) && (first == "" || pod.Name < first) {
				first = pod.Name
			}
		}
	}
	return first
}

// WithChangedPod returns a tick's pods with one pod replaced by a changed
// copy. The tick's own pods stay as they are.
func WithChangedPod[K comparable](pods map[K][]*corev1.Pod, name string, change func(*corev1.Pod)) map[K][]*corev1.Pod {
	out := maps.Clone(pods)
	for key, list := range out {
		i := slices.IndexFunc(list, func(pod *corev1.Pod) bool { return pod.Name == name })
		if i < 0 {
			continue
		}
		list = slices.Clone(list)
		list[i] = list[i].DeepCopy()
		change(list[i])
		out[key] = list
	}
	return out
}

// ListControlComplaints holds the problems of a control that broke one
// tick: one of them names that tick and the class, and none names another
// tick. It returns what is wrong, a sentence each.
func ListControlComplaints(problems []string, tick int, class string) []string {
	var out []string
	on := fmt.Sprintf("tick %d: ", tick)
	if !slices.ContainsFunc(problems, func(problem string) bool { return strings.HasPrefix(problem, on+class+": ") }) {
		out = append(out, fmt.Sprintf("the control broke tick %d, and no problem starts with %q; the problems are [%s]", tick, on+class+": ", strings.Join(problems, " | ")))
	}
	for _, problem := range problems {
		if !strings.HasPrefix(problem, on) {
			out = append(out, fmt.Sprintf("the control broke tick %d alone, and a problem names another tick: %s", tick, problem))
		}
	}
	return out
}
