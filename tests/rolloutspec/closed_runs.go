package rolloutspec

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// A rollout run that closed stays closed. This is reading R,
// and both replay lanes count it with the watch in this file.
//
// A service records its rollout as a run. The run opens when a push gives
// the service something to roll, and it closes when the roll is over. The
// status keeps the open run, and the record of the last closed one.
//
// Example: 12 prefill and 8 decode pods serve version 1. The operator
// pushes version 2, a run opens toward version 2, both sides roll and the
// run closes Completed. If a later pass opens a second run toward version
// 2 with no new push, the engine rolls a finished rollout again: a canary
// goes back to its first step and waits for a promote that nobody owes.
//
// The watch reads one tick after the other, each after its pass, in two
// parts.
//
// The first part reads every closed run, whatever its outcome. A record is
// written once: a later tick that shows the record of the same run shows
// the same outcome, the same two times, the same revisions and the same
// plan sources. The status keeps the record until a newer run closes. And
// the run does not show as open again.
//
// The second part reads a run that closed Completed
// while every Component it rolled reads Stable, or reads no phase. From
// that close on, no other run opens toward the same revisions, and no
// share of a rolled Component's traffic moves. The reading of a close ends
// when the operator asks something else of a rolled Component: another
// count, another revision, another partition, or the replica is gone. It
// also ends on a run toward other revisions, which is the operator's next
// rollout.
//
// A walk shows every pass, and one tick's view is one
// picture, so the watch says a finding on the first tick that shows it.

// RunCompleted is the outcome of a run whose roll arrived.
const RunCompleted = string(v1beta1.RolloutRunCompleted)

// RunRecord is one rollout run as a status shows it: the open run, or the
// record of the last closed one.
type RunRecord struct {
	// ID names the run. Two records with one ID are one run.
	ID string
	// Opened and Closed are the run's times as the status gives them. Closed
	// and Outcome are empty while the run is open.
	Opened, Closed, Outcome string
	// Revisions is the revision the run rolls each Component to, by
	// Component. Stable is the one it would go back to.
	Revisions, Stable map[string]string
	// Sources says where each group's plan came from, one entry a group.
	Sources []string
}

// RunAsk is what the operator asks of one Component: how many Instances,
// which revision they roll to, and how many a partition keeps back.
type RunAsk struct {
	Replicas, Partition int32
	Revision            string
}

// RunTick is what the watch reads off one tick, after the pass.
type RunTick struct {
	Tick int
	// Open is the run the status shows open, nil when none is. Last is the
	// record of the last closed run, nil when the status keeps none.
	Open, Last *RunRecord
	// Moving are the Components whose rollout phase is neither Stable nor
	// empty.
	Moving []string
	// Asks is what the operator asks of each Component that has a replica.
	Asks map[string]RunAsk
	// Traffic is each Component's traffic table: the percent each revision
	// takes, shares above zero only. Nil in a lane that writes no table.
	Traffic map[string]map[string]int32
}

// ClosedRunTally is what the watch adds up over one walk.
type ClosedRunTally struct {
	// Closes are the closes the second part reads: Completed, with every rolled
	// Component at rest. Ticks are the ticks read against such a close.
	Closes, Ticks int
	// Asked counts the closes whose reading ended because the operator asked
	// something else of a rolled Component. Next counts the ones that ended
	// on a run toward other revisions.
	Asked, Next int
	// Records are the closed runs seen, whatever their outcome. Compared are
	// the ticks on which a record seen before was compared.
	Records, Compared int
}

// Numbers are the tally's numbers in the order a CountTally sums them. The
// first says how often the watch put the second part's question.
func (t ClosedRunTally) Numbers() []int {
	return []int{t.Ticks, t.Closes, t.Asked, t.Next, t.Records, t.Compared}
}

// closedRun is one closed run as the watch keeps it: the record as first
// shown and its tick. For the close the second part reads it also keeps what
// the operator asked of each rolled Component then, and each one's traffic.
type closedRun struct {
	record  RunRecord
	tick    int
	asks    map[string]RunAsk
	traffic map[string]map[string]int32
	// checked is true once the watch reads a later tick against this close.
	checked bool
}

// ClosedRunWatch reads one walk, tick by tick, for a run that does not
// stay closed.
type ClosedRunWatch struct {
	// Tally is what the watch has added up so far.
	Tally ClosedRunTally
	// seen are the closed runs by ID, and shown the ID of the record the
	// last tick showed.
	seen  map[string]*closedRun
	shown string
	// read is the close the second part reads, nil when it reads none.
	// spent is the last close whose reading ended: it is not read again.
	read  *closedRun
	spent string
	said  []string
}

// Says are the findings as sentences, in tick order.
func (w *ClosedRunWatch) Says() []string { return slices.Clone(w.said) }

// EndsBeforeATick reports whether the watch is waiting for the first tick
// after the close it is reading. Each new close needs its own tick.
func (w *ClosedRunWatch) EndsBeforeATick() bool { return w.read != nil && !w.read.checked }

// Observe reads one tick.
func (w *ClosedRunWatch) Observe(t RunTick) {
	w.holdRecords(t)
	w.holdClose(t)
	w.readClose(t)
}

func (w *ClosedRunWatch) say(tick int, format string, args ...any) {
	w.said = append(w.said, fmt.Sprintf("tick %d: ", tick)+fmt.Sprintf(format, args...))
}

// holdRecords is the first part: a closed run does not show as open again,
// and its record stays as written for as long as the status keeps it.
func (w *ClosedRunWatch) holdRecords(t RunTick) {
	if w.seen == nil {
		w.seen = map[string]*closedRun{}
	}
	if t.Open != nil {
		if closed, was := w.seen[t.Open.ID]; was {
			w.say(t.Tick, "run %s is open again. It closed %s at tick %d", t.Open.ID, closed.record.Outcome, closed.tick)
			// Its next close is a record of its own.
			delete(w.seen, t.Open.ID)
		}
		if t.Last != nil && t.Last.ID == t.Open.ID {
			return
		}
	}
	if t.Last == nil {
		if closed, was := w.seen[w.shown]; was {
			w.say(t.Tick, "the status no longer keeps the record of run %s, which closed %s at tick %d", w.shown, closed.record.Outcome, closed.tick)
			delete(w.seen, w.shown)
		}
		w.shown = ""
		return
	}
	w.shown = t.Last.ID
	closed, was := w.seen[t.Last.ID]
	if !was {
		w.seen[t.Last.ID] = &closedRun{record: t.Last.clone(), tick: t.Tick}
		w.Tally.Records++
		return
	}
	w.Tally.Compared++
	if changed := closed.record.changedTo(*t.Last); len(changed) > 0 {
		w.say(t.Tick, "the record of run %s, which closed %s at tick %d, changed: %s", t.Last.ID, closed.record.Outcome, closed.tick, strings.Join(changed, ", "))
		closed.record = t.Last.clone()
	}
}

// holdClose is the second part, on one tick after the close it reads.
func (w *ClosedRunWatch) holdClose(t RunTick) {
	closed := w.read
	if closed == nil {
		return
	}
	if closed.askedSomethingElse(t.Asks) {
		w.Tally.Asked++
		w.endReading()
		return
	}
	w.Tally.Ticks++
	closed.checked = true
	run, how := t.Open, "is open"
	if run == nil && t.Last != nil && t.Last.ID != closed.record.ID {
		run, how = t.Last, "opened and closed "+t.Last.Outcome
	}
	switch {
	case run == nil && t.Last != nil:
		w.holdTraffic(closed, t)
		return
	case run == nil || run.ID == closed.record.ID:
		// The first part says that the record is gone, or the run open again.
	case rollsTo(run.Revisions, closed.record.Revisions):
		w.say(t.Tick, "a run %s toward %s again. The run toward them closed %s at tick %d, and the operator asked nothing else of them since",
			how, revisionWords(closed.record.Revisions), RunCompleted, closed.tick)
	default:
		w.Tally.Next++
	}
	w.endReading()
}

// holdTraffic says each move of a rolled Component's traffic once, at the
// tick it shows. A Component that sent no share at the close is not read.
func (w *ClosedRunWatch) holdTraffic(closed *closedRun, t RunTick) {
	for _, c := range slices.Sorted(maps.Keys(closed.record.Revisions)) {
		before, now := closed.traffic[c], t.Traffic[c]
		if len(before) == 0 || maps.Equal(before, now) {
			continue
		}
		w.say(t.Tick, "%s sends its traffic to %s, and it sent it to %s when the run toward %s closed %s at tick %d. No run is open, and the operator asked nothing else of them since",
			c, shareWords(now), shareWords(before), revisionWords(closed.record.Revisions), RunCompleted, closed.tick)
		closed.traffic[c] = maps.Clone(now)
	}
}

// readClose starts the second part on a close it reads: no run open,
// the last run Completed, and every Component it rolled at rest. A close
// whose reading ended is not read again.
func (w *ClosedRunWatch) readClose(t RunTick) {
	last := t.Last
	if t.Open != nil || last == nil || last.Outcome != RunCompleted || len(last.Revisions) == 0 {
		return
	}
	if last.ID == w.spent || (w.read != nil && w.read.record.ID == last.ID) {
		return
	}
	read := &closedRun{record: last.clone(), tick: t.Tick, asks: map[string]RunAsk{}, traffic: map[string]map[string]int32{}}
	if first, was := w.seen[last.ID]; was {
		read.tick = first.tick
	}
	for c := range last.Revisions {
		if slices.Contains(t.Moving, c) {
			return
		}
		if ask, has := t.Asks[c]; has {
			read.asks[c] = ask
		}
		read.traffic[c] = maps.Clone(t.Traffic[c])
	}
	w.read = read
	w.Tally.Closes++
}

func (w *ClosedRunWatch) endReading() {
	w.spent, w.read = w.read.record.ID, nil
}

// askedSomethingElse reports that the operator asks something else of a
// Component the run rolled than at the close, or that its replica came or
// went.
func (c *closedRun) askedSomethingElse(asks map[string]RunAsk) bool {
	for component := range c.record.Revisions {
		before, was := c.asks[component]
		now, is := asks[component]
		if was != is || before != now {
			return true
		}
	}
	return false
}

// rollsTo reports a run that rolls every Component of want to the revision
// want names for it.
func rollsTo(got, want map[string]string) bool {
	for component, revision := range want {
		if got[component] != revision {
			return false
		}
	}
	return true
}

func (r RunRecord) clone() RunRecord {
	r.Revisions, r.Stable, r.Sources = maps.Clone(r.Revisions), maps.Clone(r.Stable), slices.Clone(r.Sources)
	return r
}

// changedTo lists what a record shows otherwise than this one, each as a
// clause.
func (r RunRecord) changedTo(now RunRecord) []string {
	var out []string
	for _, field := range []struct{ what, was, is string }{
		{"outcome", r.Outcome, now.Outcome},
		{"open time", r.Opened, now.Opened},
		{"close time", r.Closed, now.Closed},
		{"revisions", revisionWords(r.Revisions), revisionWords(now.Revisions)},
		{"stable revisions", revisionWords(r.Stable), revisionWords(now.Stable)},
		{"plan sources", sourceWords(r.Sources), sourceWords(now.Sources)},
	} {
		if field.was != field.is {
			out = append(out, fmt.Sprintf("its %s read %s and now read %s", field.what, field.was, field.is))
		}
	}
	return out
}

// revisionWords words a revision by Component as [component=revision ...],
// in Component order.
func revisionWords(revisions map[string]string) string {
	parts := make([]string, 0, len(revisions))
	for _, component := range slices.Sorted(maps.Keys(revisions)) {
		parts = append(parts, component+"="+revisions[component])
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// shareWords words a traffic table as [revision:percent ...], in revision
// order.
func shareWords(shares map[string]int32) string {
	parts := make([]string, 0, len(shares))
	for _, revision := range slices.Sorted(maps.Keys(shares)) {
		parts = append(parts, fmt.Sprintf("%s:%d", revision, shares[revision]))
	}
	return "[" + strings.Join(parts, " ") + "]"
}

func sourceWords(sources []string) string { return "[" + strings.Join(sources, " ") + "]" }

// RunsOf reads the open run and the record of the last closed run off a
// service's rollout status. A run with no ID is named by the time it
// opened.
func RunsOf(rollout *v1beta1.RolloutStatus) (open, last *RunRecord) {
	if rollout == nil {
		return nil, nil
	}
	if run := rollout.ActiveRun; run != nil {
		open = &RunRecord{ID: run.RunID, Opened: runTime(&run.OpenedAt)}
		open.Revisions, open.Stable = runRevisions(run.TargetRevisions)
	}
	if record := rollout.LastRun; record != nil {
		last = &RunRecord{ID: record.RunID, Opened: runTime(record.OpenedAt), Closed: runTime(record.ClosedAt), Outcome: string(record.Outcome)}
		last.Revisions, last.Stable = runRevisions(record.TargetRevisions)
		for _, group := range record.Groups {
			policy := ""
			if group.PolicyRef != nil {
				policy = group.PolicyRef.Name
			}
			last.Sources = append(last.Sources, fmt.Sprintf("%s:%s:%s", group.Source, policy, group.PortableDigest))
		}
	}
	for _, run := range []*RunRecord{open, last} {
		if run != nil && run.ID == "" {
			run.ID = run.Opened
		}
	}
	return open, last
}

// runRevisions reads, by Component, the revision a run rolls to and the
// one it would go back to.
func runRevisions(targets []v1beta1.RolloutRunTarget) (revisions, stable map[string]string) {
	revisions, stable = map[string]string{}, map[string]string{}
	for _, target := range targets {
		revisions[string(target.Component)] = target.Revision
		stable[string(target.Component)] = target.StableRevision
	}
	return revisions, stable
}

// runTime words a time of a run, "" for none.
func runTime(at *metav1.Time) string {
	if at == nil {
		return ""
	}
	return at.UTC().Format(time.RFC3339)
}
