package isvcreplay_test

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// batchOrderWalksFileName is the record of what the batch-order reading
// sees on each walk. It says where the reading counts every tick and finds
// nothing, and where the walk's ticks cannot show the picture. It says
// where the walk states no case. It lists every picture the reading sets
// aside or finds, with its tick and its counts. The file is written from a
// replay and never by hand.
const batchOrderWalksFileName = "batch_order_walks.tsv"

const batchOrderUpdateFlag = "update-batch-order-walks"

// batchOrderRewrite is the command that writes the record again.
const batchOrderRewrite = "write the record again with: go test ./tests/rolloutspec/isvcreplay/ -run '^TestBatchOrderWalksFile$' -" + batchOrderUpdateFlag

var (
	updateBatchOrderWalks = flag.Bool(batchOrderUpdateFlag, false,
		"rewrite "+batchOrderWalksFileName+" from one replay of every walk")
	batchOrderNamedWalks = flag.String("batch-order-walks", "",
		"comma-separated walks to replay tick by tick and hold to "+batchOrderWalksFileName)
)

// The words of the counted column that only this record uses.
const (
	// batchOrderAsideAfterFault marks a walk that stages a fault of its own.
	// The reading reads the ticks before the fault and stands aside after.
	batchOrderAsideAfterFault = "aside-after-own-fault"
	// batchOrderPeerHeld marks a walk that changes the pairing protocol on
	// which the reading excused a wait on a side that stood still.
	batchOrderPeerHeld = "peer-held-by-pairing"
	// batchOrderCaseNotStated marks a walk that states no case: neither its
	// scenario nor a gate probe's row says how a side rolls.
	batchOrderCaseNotStated = "case-not-stated"
	// batchOrderTwoStarts marks a walk on which one tick first shows two
	// starts of one side, the later in a later batch. The reading set the
	// later start aside, because the gate holds it once the earlier one
	// stands on its row.
	batchOrderTwoStarts = "two-starts-on-one-picture"
)

// The words of the gate column. They say what the reading asked the
// production update gate on a walk it counts on every tick.
const (
	// batchOrderGateOwn: at least one question was about a start that waits
	// on its own side's previous batch alone.
	batchOrderGateOwn = "own-batch"
	// batchOrderGateOther: every question was about a start that waits on
	// the other side's previous batch.
	batchOrderGateOther = "other-side"
	// batchOrderGateNoEarlyStart: no tick shows a start that would come too
	// early, so the gate is never asked.
	batchOrderGateNoEarlyStart = "no-early-start"
	// batchOrderGateProtocol: the walk changes the pairing protocol, and the
	// reading does not ask the gate on it.
	batchOrderGateProtocol = "protocol-change"
)

var (
	batchOrderCountedWords = []string{rolloutspec.CountedEveryTick, rolloutspec.CountedBetweenBatches, batchOrderAsideAfterFault, batchOrderPeerHeld, batchOrderCaseNotStated, batchOrderTwoStarts, rolloutspec.CountedNamed}
	batchOrderLimitWords   = []string{rolloutspec.HeldWithoutBudgetEdit, rolloutspec.HeldWithGroupBudgetEdit}
	batchOrderGateWords    = []string{batchOrderGateOwn, batchOrderGateOther, batchOrderGateNoEarlyStart, batchOrderGateProtocol}
	batchOrderColumns      = []string{"walk", "counted", "limit", "gate", "class", "first", "ticks", "picture"}
)

const batchOrderWalksHeader = `# What the batch-order reading sees on each walk of the service lane that runs
# a prefill side and a decode side. One line per walk, or one line per class
# of picture. A walk has no line when the reading has nothing to read on it:
# no rollout group rolls both sides together, a canary or a chain paces
# them, a side patches its pods in place, or no Instance moves while the
# reading is on.
#
# The counted column:
#   every-tick            The reading counted the pods on every tick it was on
#                         and found nothing. Every start showed on some tick
#                         before it served, so an early batch would show.
#   between-batches       The reading found nothing, but some Instance stood on
#                         the old version on one tick and served the new one on
#                         the next. No tick shows that start in flight.
#   aside-after-own-fault The walk stages a fault of its own: a pod lost or
#                         failed, a ready timeout, a replica deleted. The
#                         reading reads the ticks before it and stands aside
#                         after.
#   peer-held-by-pairing  The walk changes the pairing protocol, and the reading
#                         excused a wait on a side with no start in flight.
#                         Only a hold of the pairing gate excuses that wait,
#                         and a replica of this lane does not publish the
#                         hold. On a walk whose replica does publish it, a
#                         wait excused under that hold counts as every-tick.
#   case-not-stated       A group rolls both sides together, and the walk does
#                         not say how a side rolls: its scenario declares no
#                         update strategy and no gate probe has a row for it.
#                         The reading can size no batch.
#   two-starts-on-one-picture
#                         One tick first shows two starts of one side, the
#                         later in a later batch. The engine writes each start
#                         on its status row before it asks the gate about the
#                         next, so a cluster cannot show this. The reading
#                         asked the production gate on the tick before, with
#                         the earlier start on its row, and the gate held the
#                         later one. The reading sets the later start aside.
#                         The walk needs a new recording.
#   named-not-held        The production update gate admits a start that the
#                         count forbids, after the walk's own rollback. The
#                         gate then counts an Instance as done once its status
#                         row names the restored version, although its pod is
#                         still down. No other finding can be named here:
#                         the test fails on it whatever this file says. Rows
#                         of a walk on which the replica controller runs as
#                         well record what the replay showed, whatever class:
#                         both controllers run there, so the pictures are
#                         OME's own moves. Only every-tick rows are proof of
#                         the reading; the rest name what such a walk shows
#                         and prove nothing.
#
# On the last two kinds the class column names the picture and its two sides:
# the side whose start it is, then the side that does not serve yet. The first
# column is the first tick it stands on, the ticks column how many ticks it
# stands on, and the picture column the counts on the first of them, prefill
# before decode. next-batch-early: the pods show a start in a batch whose
# previous batches a side does not serve. gate-admits-an-early-batch: the
# production update gate, asked on the tick's picture, admits such a start.
#
# The limit column says under which limit a line holds the reading, in the
# words of held-readings.tsv. no-mid-roll-edit: the walk makes no edit to its
# group's budget after the push. group-budget-edit: the walk edits the group's
# budget after the push, and the starts after the edit follow the budget it
# sets.
#
# The gate column says what the reading asked the production update gate on a
# walk it counts on every tick. own-batch: at least once about a start that
# waits on its own side's previous batch alone. other-side: only about starts
# that wait on the other side. no-early-start: never, because no tick shows a
# start that would come too early. protocol-change: never, because the walk
# changes the pairing protocol. A wrong gate cannot fail a walk of the last
# two kinds.
#
# Only an every-tick line is proof of the reading.
#
# The file is written from one replay of every walk, never by hand:
#   go test ./tests/rolloutspec/isvcreplay/ -run '^TestBatchOrderWalksFile$' -update-batch-order-walks
# The same test prints one walk tick by tick and holds it to its lines here:
#   go test ./tests/rolloutspec/isvcreplay/ -run '^TestBatchOrderWalksFile$' -batch-order-walks=<walk> -v
# TestServiceInvariantsOverTheCorpus replays every walk with the reading on.
# It fails on a finding this file does not name for the walk, and on a line
# here that the replay does not show. A walk with no line fails nothing while
# the reading finds nothing on it.
`

// batchOrderLine is one line of the record.
type batchOrderLine struct {
	walk, counted, limit, gate, class, first, ticks, picture string
}

func (l batchOrderLine) fields() []string {
	return []string{l.walk, l.counted, l.limit, l.gate, l.class, l.first, l.ticks, l.picture}
}

// shows reports a line that names a picture: its class, its first tick, its
// count of ticks and its counts.
func (l batchOrderLine) shows() bool {
	return l.counted == rolloutspec.CountedNamed || l.counted == batchOrderTwoStarts
}

// words is the line without its walk, as a finding quotes it.
func (l batchOrderLine) words() string {
	words := l.counted
	if l.limit != "-" {
		words += " under " + l.limit
	}
	if l.gate != "-" {
		words += ", gate " + l.gate
	}
	if !l.shows() {
		return words
	}
	return fmt.Sprintf("%s %s from tick %s on %s tick(s), first %s", words, l.class, l.first, l.ticks, l.picture)
}

// problem says what is wrong with the form of a line, empty for nothing.
func (l batchOrderLine) problem() string {
	if !slices.Contains(batchOrderCountedWords, l.counted) {
		return fmt.Sprintf("%q is no counted word", l.counted)
	}
	shows, held := l.shows(), l.counted == rolloutspec.CountedEveryTick
	for _, field := range []string{l.class, l.first, l.ticks, l.picture} {
		if (field == "-") == shows || field == "" {
			return "only a line that names a picture has a class, a first tick, a count of ticks and counts"
		}
	}
	for _, number := range []string{l.first, l.ticks} {
		if _, err := strconv.Atoi(number); shows && err != nil {
			return fmt.Sprintf("%q is no number", number)
		}
	}
	if !batchOrderWordFits(l.limit, batchOrderLimitWords, shows || held) {
		return "an every-tick line and a line that names a picture carry a limit, and no other line does"
	}
	if !batchOrderWordFits(l.gate, batchOrderGateWords, held) {
		return "an every-tick line says what the gate was asked, and no other line does"
	}
	return ""
}

// batchOrderWordFits reports a column that carries one of its words where
// the line asks for one, and a dash elsewhere.
func batchOrderWordFits(word string, words []string, asked bool) bool {
	if asked {
		return slices.Contains(words, word)
	}
	return word == "-"
}

// batchOrderRecord is the walks file as the tests read it.
type batchOrderRecord struct {
	lines  []batchOrderLine
	byWalk map[string][]batchOrderLine
	err    error
}

// names reports a finding class the file names for a walk.
func (r *batchOrderRecord) names(walk, class string) bool {
	return slices.ContainsFunc(r.byWalk[walk], func(l batchOrderLine) bool {
		return l.counted == rolloutspec.CountedNamed && l.class == class
	})
}

// parseBatchOrderWalks reads the record and keeps the first thing wrong with
// its form.
func parseBatchOrderWalks(data []byte) *batchOrderRecord {
	record := &batchOrderRecord{byWalk: map[string][]batchOrderLine{}}
	fail := func(n int, problem string) {
		if record.err == nil {
			record.err = fmt.Errorf("line %d: %s", n+1, problem)
		}
	}
	var last []string
	headed := false
	for n, text := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		fields := strings.Split(text, "\t")
		switch {
		case !headed:
			headed = true
			if !slices.Equal(fields, batchOrderColumns) {
				fail(n, "the first line after the comment names the columns "+strings.Join(batchOrderColumns, ", "))
			}
			continue
		case len(fields) != len(batchOrderColumns):
			fail(n, fmt.Sprintf("%d fields, want %d", len(fields), len(batchOrderColumns)))
			continue
		case last != nil && slices.Compare(last, fields) >= 0:
			fail(n, "the lines are sorted and none stands twice")
		}
		last = fields
		line := batchOrderLine{walk: fields[0], counted: fields[1], limit: fields[2], gate: fields[3], class: fields[4], first: fields[5], ticks: fields[6], picture: fields[7]}
		if problem := line.problem(); problem != "" {
			fail(n, problem)
			continue
		}
		record.lines = append(record.lines, line)
		record.byWalk[line.walk] = append(record.byWalk[line.walk], line)
	}
	return record
}

var batchOrderWalks struct {
	once   sync.Once
	record *batchOrderRecord
}

// batchOrderWalksFile is the record, read once per test binary. A file that
// cannot be read is an empty record that carries the error.
func batchOrderWalksFile() *batchOrderRecord {
	batchOrderWalks.once.Do(func() {
		data, err := readWalksRecord(batchOrderWalksFileName)
		batchOrderWalks.record = parseBatchOrderWalks(data)
		if err != nil {
			batchOrderWalks.record.err = err
		}
	})
	return batchOrderWalks.record
}

// batchOrderWalksWhere lists the walks of the lane with a line the filter
// keeps, each once, in the record's order.
func batchOrderWalksWhere(keep func(batchOrderLine) bool) []string {
	var out []string
	for _, line := range batchOrderWalksFile().lines {
		if !keep(line) || corpusScenario(line.walk) == nil {
			continue
		}
		if len(out) == 0 || out[len(out)-1] != line.walk {
			out = append(out, line.walk)
		}
	}
	return out
}

// batchOrderHeldWalks lists the walks the record counts on every tick.
func batchOrderHeldWalks() []string {
	return batchOrderWalksWhere(func(l batchOrderLine) bool { return l.counted == rolloutspec.CountedEveryTick })
}

// countedWord is how the record counts a walk the reading found nothing
// on, empty for no line. A twin's excused waits stood under a published
// hold, so only a hand-written walk's excused wait takes peer-held.
func (w *batchOrderWatch) countedWord() string {
	switch {
	case w.unstated > 0:
		return batchOrderCaseNotStated
	case len(w.read)+w.aside == 0:
		return ""
	case w.landedWhole > 0:
		return rolloutspec.CountedBetweenBatches
	case w.aside > 0:
		return batchOrderAsideAfterFault
	case w.excused > 0:
		return batchOrderPeerHeld
	case w.shownInFlight == 0:
		return ""
	}
	return rolloutspec.CountedEveryTick
}

// limitWord says which cases the walk's lines stand for. It follows from
// whether the walk edited its group's budget while a push was rolling.
func (w *batchOrderWatch) limitWord() string {
	if w.edited {
		return rolloutspec.HeldWithGroupBudgetEdit
	}
	return rolloutspec.HeldWithoutBudgetEdit
}

// gateWord says what the reading asked the production update gate on the
// walk.
func (w *batchOrderWatch) gateWord() string {
	switch {
	case w.protocol:
		return batchOrderGateProtocol
	case w.askedOwn > 0:
		return batchOrderGateOwn
	case w.askedOther > 0:
		return batchOrderGateOther
	}
	return batchOrderGateNoEarlyStart
}

// lines is what the watch saw over its walk, as the record writes it: one
// line per class of picture, else one line with the counted word.
func (w *batchOrderWatch) lines(walk string) []batchOrderLine {
	shown := batchOrderPictures(walk, rolloutspec.CountedNamed, w.findings)
	shown = append(shown, batchOrderPictures(walk, batchOrderTwoStarts, w.setAside)...)
	for i := range shown {
		shown[i].limit, shown[i].gate = w.limitWord(), "-"
	}
	if len(shown) > 0 {
		slices.SortFunc(shown, func(a, b batchOrderLine) int { return slices.Compare(a.fields(), b.fields()) })
		return shown
	}
	line := batchOrderLine{walk: walk, counted: w.countedWord(), limit: "-", gate: "-", class: "-", first: "-", ticks: "-", picture: "-"}
	switch line.counted {
	case "":
		return nil
	case rolloutspec.CountedEveryTick:
		line.limit, line.gate = w.limitWord(), w.gateWord()
	}
	return []batchOrderLine{line}
}

// batchOrderPictures folds findings into lines, one per class. A line keeps
// the first tick, the count of ticks and the counts on the first tick.
func batchOrderPictures(walk, counted string, findings []batchOrderFinding) []batchOrderLine {
	ticks := map[string]int{}
	var lines []batchOrderLine
	for _, f := range findings {
		if ticks[f.class] == 0 {
			lines = append(lines, batchOrderLine{walk: walk, counted: counted, class: f.class, first: strconv.Itoa(f.tick), picture: f.picture})
		}
		ticks[f.class]++
	}
	for i := range lines {
		lines[i].ticks = strconv.Itoa(ticks[lines[i].class])
	}
	return lines
}

// unnamedFindings lists the findings of the walk that no rule sets aside
// and the walks file cannot name, one sentence per class.
func (w *batchOrderWatch) unnamedFindings() []string {
	first, ticks := map[string]batchOrderFinding{}, map[string]int{}
	for _, f := range w.findings {
		if f.afterRollback {
			continue
		}
		if ticks[f.class] == 0 {
			first[f.class] = f
		}
		ticks[f.class]++
	}
	out := make([]string, 0, len(first))
	for _, class := range slices.Sorted(maps.Keys(first)) {
		out = append(out, fmt.Sprintf("%s on %d tick(s) from tick %d: %s", class, ticks[class], first[class].tick, first[class].detail))
	}
	return out
}

// batchOrderLineWords renders lines in the record's order.
func batchOrderLineWords(lines []batchOrderLine) []string {
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		out = append(out, line.words())
	}
	return out
}

// leftTheRecord returns what the file says of the walk that the replay did
// not show. A walk with a finding the file does not name is left out, and
// so is one the file has no line for.
func (w *batchOrderWatch) leftTheRecord(walk string, record *batchOrderRecord) []replay.Finding {
	recorded, now := batchOrderLineWords(record.byWalk[walk]), batchOrderLineWords(w.lines(walk))
	if w.unrecorded || len(recorded) == 0 || slices.Equal(recorded, now) {
		return nil
	}
	return []replay.Finding{{
		Invariant: batchOrderReading[:1],
		Class:     batchOrderReading[:1] + "/the-walks-file-says-otherwise",
		Detail: fmt.Sprintf("%s says of this walk [%s] and the replay shows [%s]; %s",
			batchOrderWalksFileName, strings.Join(recorded, "; "), strings.Join(now, "; "), batchOrderRewrite),
	}}
}

// renderBatchOrderWalks writes the record: what it is, the columns, the
// lines.
func renderBatchOrderWalks(lines []batchOrderLine) []byte {
	slices.SortFunc(lines, func(a, b batchOrderLine) int { return slices.Compare(a.fields(), b.fields()) })
	var b bytes.Buffer
	b.WriteString(batchOrderWalksHeader)
	b.WriteString(strings.Join(batchOrderColumns, "\t") + "\n")
	for _, line := range lines {
		b.WriteString(strings.Join(line.fields(), "\t") + "\n")
	}
	return b.Bytes()
}

// batchOrderRunsBothSides reports a walk whose service declares a prefill
// side and a decode side with Instances.
func batchOrderRunsBothSides(s *replay.Scenario) bool {
	components := s.Initial.Service.Components
	return components[string(v1beta1.EngineComponent)].Replicas > 0 && components[string(v1beta1.DecoderComponent)].Replicas > 0
}

// batchOrderCorpus keeps the watch of every walk the corpus pass has read,
// by walk name.
var batchOrderCorpus sync.Map

// batchOrderFindings is the reading's place in the corpus pass. It reads one
// tick of one walk and returns every finding it may not pass over. The
// walks file may name what the gate admits after the walk's own rollback,
// and nothing else. On the walk's last tick it also returns what the file
// says of the walk that the replay did not show.
func batchOrderFindings(tc loaded, view replay.TickView) []replay.Finding {
	timeline := tc.scenario.Timeline
	if len(timeline) == 0 || !batchOrderRunsBothSides(tc.scenario) {
		return nil
	}
	if view.Tick == timeline[0].Tick {
		batchOrderCorpus.Store(tc.name, newBatchOrderWatch(tc.scenario))
	}
	stored, ok := batchOrderCorpus.Load(tc.name)
	if !ok {
		return nil
	}
	watch := stored.(*batchOrderWatch)
	record := batchOrderWalksFile()
	var out []replay.Finding
	for _, f := range watch.observe(view) {
		if f.afterRollback && record.names(tc.name, f.class) {
			continue
		}
		watch.unrecorded = true
		out = append(out, replay.Finding{
			Invariant: batchOrderReading[:1], Component: f.side, Class: batchOrderReading[:1] + "/" + f.class,
			Detail: f.detail + "; " + f.unnamed(),
		})
	}
	if view.Tick == timeline[len(timeline)-1].Tick {
		out = append(out, watch.leftTheRecord(tc.name, record)...)
	}
	return out
}

// batchOrderTally counts what the record's writer saw, for its log.
type batchOrderTally struct {
	lines, limits, gates, moves map[string]int
	oneBatch, retargets         int
}

// add counts one walk and its lines.
func (c *batchOrderTally) add(watch *batchOrderWatch, written []batchOrderLine) {
	for _, line := range written {
		c.lines[line.counted]++
		if line.counted != rolloutspec.CountedEveryTick {
			continue
		}
		c.limits[line.limit]++
		c.gates[line.gate]++
		if watch.mostBatches < 2 {
			c.oneBatch++
		}
		if len(watch.retargeted) > 0 {
			c.retargets++
		}
	}
	if watch.tracked == 0 {
		return
	}
	stated := "the walk states its case"
	if watch.unstated > 0 {
		stated = "the walk states no case"
	}
	c.moves[stated+": "+watch.movesWord()]++
}

// log prints the counts.
func (c *batchOrderTally) log(t *testing.T) {
	t.Helper()
	for _, counted := range batchOrderCountedWords {
		t.Logf("%s: %d line(s)", counted, c.lines[counted])
	}
	for _, limit := range batchOrderLimitWords {
		t.Logf("%s walks under the limit %s: %d", rolloutspec.CountedEveryTick, limit, c.limits[limit])
	}
	for _, gate := range batchOrderGateWords {
		t.Logf("%s walks whose gate column reads %s: %d", rolloutspec.CountedEveryTick, gate, c.gates[gate])
	}
	t.Logf("%s walks on which each side rolls in one batch, so that no batch follows another: %d", rolloutspec.CountedEveryTick, c.oneBatch)
	t.Logf("%s walks on which a side's target moves in the middle of the roll: %d", rolloutspec.CountedEveryTick, c.retargets)
	for _, how := range slices.Sorted(maps.Keys(c.moves)) {
		t.Logf("a group rolls both sides together, %s: %d walk(s)", how, c.moves[how])
	}
}

// holdBatchOrderWalk replays one walk and fails unless the reading shows
// exactly what the file says of it. It prints every tick, so a person can
// check a line of the file against the pods.
func holdBatchOrderWalk(t *testing.T, walk string, record *batchOrderRecord) {
	t.Helper()
	tc := scenarioNamed(t, walk)
	watch := newBatchOrderWatch(tc.scenario)
	watch.tracing = true
	observe := func(view replay.TickView) { watch.observe(view) }
	if _, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
		t.Errorf("%s: the replay stopped after tick %d, and the reading read it up to there: %v", walk, watch.lastTick, err)
	}
	t.Logf("%s, tick by tick:\n  %s", walk, strings.Join(watch.trace, "\n  "))
	t.Logf("%s: %d tick(s) read, %d aside, %d start(s) shown in flight, %d landed whole, %d wait(s) excused, %d picture(s) set aside, the gate asked %d time(s) about the other side and %d about a side's own batch",
		walk, len(watch.read), watch.aside, watch.shownInFlight, watch.landedWhole, watch.excused, len(watch.setAside), watch.askedOther, watch.askedOwn)
	recorded, now := batchOrderLineWords(record.byWalk[walk]), batchOrderLineWords(watch.lines(walk))
	if slices.Equal(recorded, now) {
		t.Logf("%s shows what the file says: [%s]", walk, strings.Join(now, "; "))
		return
	}
	quoted := make([]string, 0, len(watch.findings))
	for _, f := range watch.findings {
		quoted = append(quoted, fmt.Sprintf("tick %d: %s: %s", f.tick, f.class, f.detail))
	}
	t.Errorf("%s: %s says [%s] and the replay shows [%s]\n  %s", walk, batchOrderWalksFileName,
		strings.Join(recorded, "; "), strings.Join(now, "; "), strings.Join(quoted, "\n  "))
}

// batchOrderCounts says what the declared assertion counts, per limit.
var batchOrderCounts = map[string]string{
	rolloutspec.HeldWithoutBudgetEdit:   "counts, per side and tick, the Instances the roll has started and the Instances that serve the new version, from the pods, and fails when a start lies in a batch whose previous batches some side does not serve; on these walks every start shows on a tick before it serves, and the walk makes no edit to the group's budget after the push.",
	rolloutspec.HeldWithGroupBudgetEdit: "counts, per side and tick, the Instances the roll has started and the Instances that serve the new version, from the pods, and fails when a start lies in a batch whose previous batches some side does not serve; these walks edit the group's budget after the push, and the starts after the edit are placed under the budget it sets.",
}

func init() {
	for _, limit := range batchOrderLimitWords {
		under := func(counted ...string) func() []string {
			return func() []string {
				return batchOrderWalksWhere(func(l batchOrderLine) bool { return l.limit == limit && slices.Contains(counted, l.counted) })
			}
		}
		declareHeld(heldReading{
			Reading: batchOrderReading, Probe: "TestServiceInvariantsOverTheCorpus", By: "batchOrderWatch.observe",
			Counts:  batchOrderCounts[limit],
			Counted: rolloutspec.CountedEveryTick, Limit: limit,
			Walks:   under(rolloutspec.CountedEveryTick),
			Named:   under(rolloutspec.CountedNamed, batchOrderTwoStarts),
			Refuses: batchOrderRefusesAnEarlyBatch,
		})
	}
}

// TestBatchOrderWalksFile holds the form of the walks file. It replays no
// walk of its own: TestServiceInvariantsOverTheCorpus holds the file to the
// replay of every walk. With -batch-order-walks it replays the walks named,
// prints each tick and fails unless each walk shows exactly what the file
// says of it. With -update-batch-order-walks it replays every walk and
// writes the file.
func TestBatchOrderWalksFile(t *testing.T) {
	scenarios := loadScenarios(t)
	if *updateBatchOrderWalks {
		writeBatchOrderWalks(t, scenarios)
		return
	}
	record := batchOrderWalksFile()
	if record.err != nil {
		t.Fatalf("%s: %v; %s", batchOrderWalksFileName, record.err, batchOrderRewrite)
	}
	gone := 0
	for walk := range record.byWalk {
		if corpusScenario(walk) == nil && !isTwinWalk(walk) {
			gone++
		}
	}
	if gone > 0 {
		t.Logf("%s has lines of %d walk(s) that are not in the lane, and they hold nothing. To drop them, %s", batchOrderWalksFileName, gone, batchOrderRewrite)
	}
	for _, name := range strings.Split(*batchOrderNamedWalks, ",") {
		if name = strings.TrimSpace(name); name != "" {
			holdBatchOrderWalk(t, name, record)
		}
	}
}

// writeBatchOrderWalks replays every walk once with every reader on and
// writes what the batch-order reading saw. It writes nothing while a walk
// shows a finding that no rule sets aside and the file cannot name.
func writeBatchOrderWalks(t *testing.T, scenarios []loaded) {
	t.Helper()
	replays := observedCorpus(t)
	var lines []batchOrderLine
	tally := batchOrderTally{lines: map[string]int{}, limits: map[string]int{}, gates: map[string]int{}, moves: map[string]int{}}
	for i, tc := range scenarios {
		timeline := tc.scenario.Timeline
		if len(timeline) == 0 || !batchOrderRunsBothSides(tc.scenario) {
			continue
		}
		stored, ok := batchOrderCorpus.Load(tc.name)
		if replays[i].err != nil || !ok || stored.(*batchOrderWatch).lastTick != timeline[len(timeline)-1].Tick {
			t.Errorf("%s: the reading did not read the walk to its last tick, so its record cannot be written: %v", tc.name, replays[i].err)
			continue
		}
		watch := stored.(*batchOrderWatch)
		for _, sentence := range watch.unnamedFindings() {
			t.Errorf("%s: no rule sets this finding aside, so the record cannot be written: %s", tc.name, sentence)
		}
		written := watch.lines(tc.name)
		lines = append(lines, written...)
		tally.add(watch, written)
	}
	if twinBatchOrderLines != nil {
		lines = append(lines, twinBatchOrderLines(t, &tally)...)
	}
	if t.Failed() {
		return
	}
	if err := writeWalksRecord(batchOrderWalksFileName, renderBatchOrderWalks(lines)); err != nil {
		t.Fatal(err)
	}
	tally.log(t)
}
