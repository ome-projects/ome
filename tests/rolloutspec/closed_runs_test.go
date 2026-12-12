package rolloutspec

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// The staged ticks below hand the watch pictures built by hand: one engine
// that rolls from version 1 to version 2, so each rule is read apart from
// any recording.

const (
	stagedRunOne   = "run-1"
	stagedRunTwo   = "run-2"
	stagedOpenedAt = "2026-01-01T00:00:00Z"
	stagedClosedAt = "2026-01-01T00:10:00Z"
)

// toVersion is the revisions of a run that rolls the engine to a version.
func toVersion(version string) map[string]string { return map[string]string{"engine": version} }

// stagedRun is a tick of a staged walk: the run it shows open, the record
// it shows closed, and what the operator asks of the engine.
type stagedRun struct {
	open, last *RunRecord
	moving     bool
	ask        *RunAsk
	traffic    map[string]int32
}

func (s stagedRun) tick(n int) RunTick {
	t := RunTick{Tick: n, Open: s.open, Last: s.last, Asks: map[string]RunAsk{}, Traffic: map[string]map[string]int32{"engine": s.traffic}}
	if s.moving {
		t.Moving = []string{"engine"}
	}
	if s.ask != nil {
		t.Asks["engine"] = *s.ask
	}
	return t
}

// openRun is a run open toward a version of the engine.
func openRun(id, version string) *RunRecord {
	return &RunRecord{ID: id, Opened: stagedOpenedAt, Revisions: toVersion(version), Stable: toVersion("v1")}
}

// closedRecord is the record of a run toward a version, closed with the
// outcome.
func closedRecord(id, version, outcome string) *RunRecord {
	record := openRun(id, version)
	record.Closed, record.Outcome, record.Sources = stagedClosedAt, outcome, []string{"Inline::rp1:aaaa"}
	return record
}

// The ticks most pictures are built from: the engine asked for 4 Instances
// of version 2, with its whole traffic on version 2.
func stagedAsk() *RunAsk { return &RunAsk{Replicas: 4, Revision: "svc-engine-v2"} }

func stagedRest() stagedRun {
	return stagedRun{last: closedRecord(stagedRunOne, "v2", RunCompleted), ask: stagedAsk(), traffic: map[string]int32{"svc-engine-v2": 100}}
}

func (s stagedRun) withOpen(run *RunRecord) stagedRun { s.open = run; return s }
func (s stagedRun) withLast(run *RunRecord) stagedRun { s.last = run; return s }
func (s stagedRun) withAsk(ask RunAsk) stagedRun      { s.ask = &ask; return s }
func (s stagedRun) withTraffic(shares map[string]int32) stagedRun {
	s.traffic = shares
	return s
}

// closedRunPicture is one rule of the watch as a picture: the ticks, what
// the watch must say, word for word, and what it must have added up.
type closedRunPicture struct {
	name  string
	ticks []stagedRun
	says  []string
	tally ClosedRunTally
}

const sinceTheClose = "The run toward them closed Completed at tick 1, and the operator asked nothing else of them since"

// reopenRules are the rules of a run that opens after a close.
func reopenRules() []closedRunPicture {
	rest := stagedRest()
	again := "tick 3: a run is open toward [engine=v2] again. " + sinceTheClose
	return []closedRunPicture{
		{
			name: "a run that closed Completed and stays closed says nothing", ticks: []stagedRun{rest, rest, rest},
			tally: ClosedRunTally{Closes: 1, Ticks: 2, Records: 1, Compared: 2},
		},
		{
			name: "a second run toward the same revision is said at its tick", ticks: []stagedRun{rest, rest, rest.withOpen(openRun(stagedRunTwo, "v2")), rest},
			says: []string{again}, tally: ClosedRunTally{Closes: 1, Ticks: 2, Records: 1, Compared: 3},
		},
		{
			name: "a run toward another revision is the next rollout", ticks: []stagedRun{rest, rest.withOpen(openRun(stagedRunTwo, "v3"))},
			tally: ClosedRunTally{Closes: 1, Ticks: 1, Next: 1, Records: 1, Compared: 1},
		},
		{
			name:  "a run that opened and closed between two ticks is said",
			ticks: []stagedRun{rest, rest.withLast(closedRecord(stagedRunTwo, "v2", RunCompleted))},
			says:  []string{"tick 2: a run opened and closed Completed toward [engine=v2] again. " + sinceTheClose},
			tally: ClosedRunTally{Closes: 2, Ticks: 1, Records: 2},
		},
		{
			name:  "a scale ends the reading, and the run that follows it is not said",
			ticks: []stagedRun{rest, rest.withAsk(RunAsk{Replicas: 6, Revision: "svc-engine-v2"}), rest.withAsk(RunAsk{Replicas: 6, Revision: "svc-engine-v2"}).withOpen(openRun(stagedRunTwo, "v2"))},
			tally: ClosedRunTally{Closes: 1, Asked: 1, Records: 1, Compared: 2},
		},
		{
			name:  "a push ends the reading",
			ticks: []stagedRun{rest, rest.withAsk(RunAsk{Replicas: 4, Revision: "svc-engine-v3"}), rest.withOpen(openRun(stagedRunTwo, "v3"))},
			tally: ClosedRunTally{Closes: 1, Asked: 1, Records: 1, Compared: 2},
		},
		{
			name:  "a partition the operator moves ends the reading",
			ticks: []stagedRun{rest, rest.withAsk(RunAsk{Replicas: 4, Revision: "svc-engine-v2", Partition: 1})},
			tally: ClosedRunTally{Closes: 1, Asked: 1, Records: 1, Compared: 1},
		},
		{
			name:  "a replica that is gone ends the reading",
			ticks: []stagedRun{rest, {last: rest.last, traffic: rest.traffic}},
			tally: ClosedRunTally{Closes: 1, Asked: 1, Records: 1, Compared: 1},
		},
		{
			name:  "a close whose reading ended is not read again",
			ticks: []stagedRun{rest, rest.withOpen(openRun(stagedRunTwo, "v2")), rest, rest},
			says:  []string{"tick 2: a run is open toward [engine=v2] again. " + sinceTheClose},
			tally: ClosedRunTally{Closes: 1, Ticks: 1, Records: 1, Compared: 3},
		},
	}
}

// closeRules are the rules of which close the second part reads, and of
// the traffic after it.
func closeRules() []closedRunPicture {
	rest := stagedRest()
	moving := rest
	moving.moving = true
	split := map[string]int32{"svc-engine-v1": 25, "svc-engine-v2": 75}
	return []closedRunPicture{
		{
			name:  "a close with the Component still moving is read once it rests",
			ticks: []stagedRun{moving, moving, rest, rest.withOpen(openRun(stagedRunTwo, "v2"))},
			says:  []string{"tick 4: a run is open toward [engine=v2] again. " + sinceTheClose},
			tally: ClosedRunTally{Closes: 1, Ticks: 1, Records: 1, Compared: 3},
		},
		{
			name:  "a run that closed with another outcome is not read",
			ticks: []stagedRun{rest.withLast(closedRecord(stagedRunOne, "v2", "RolledBack")), rest.withLast(closedRecord(stagedRunOne, "v2", "RolledBack")).withOpen(openRun(stagedRunTwo, "v2"))},
			tally: ClosedRunTally{Records: 1, Compared: 1},
		},
		{
			name: "a share that moves after the close is said, and once", ticks: []stagedRun{rest, rest.withTraffic(split), rest.withTraffic(split)},
			says: []string{"tick 2: engine sends its traffic to [svc-engine-v1:25 svc-engine-v2:75], and it sent it to [svc-engine-v2:100] " +
				"when the run toward [engine=v2] closed Completed at tick 1. No run is open, and the operator asked nothing else of them since"},
			tally: ClosedRunTally{Closes: 1, Ticks: 2, Records: 1, Compared: 2},
		},
		{
			name:  "a Component that sent no share at the close is not read",
			ticks: []stagedRun{rest.withTraffic(nil), rest.withTraffic(split)},
			tally: ClosedRunTally{Closes: 1, Ticks: 1, Records: 1, Compared: 1},
		},
		{
			name:  "only the tick in the middle is said, and by its number",
			ticks: []stagedRun{rest, rest, rest.withOpen(openRun(stagedRunTwo, "v2")), rest, rest},
			says:  []string{"tick 3: a run is open toward [engine=v2] again. " + sinceTheClose},
			tally: ClosedRunTally{Closes: 1, Ticks: 2, Records: 1, Compared: 4},
		},
	}
}

// recordRules are the rules of a closed run's record, whatever its outcome.
func recordRules() []closedRunPicture {
	rest := stagedRest()
	later := closedRecord(stagedRunOne, "v2", RunCompleted)
	later.Closed = "2026-01-01T00:20:00Z"
	rolledBack := rest.withLast(closedRecord(stagedRunOne, "v2", "RolledBack"))
	rewritten := closedRecord(stagedRunOne, "v2", "RolledBack")
	rewritten.Sources = []string{"Policy:plan-a:rp1:bbbb"}
	return []closedRunPicture{
		{
			name: "a record whose close time moves is said, and once", ticks: []stagedRun{rest, rest.withLast(later), rest.withLast(later)},
			says:  []string{"tick 2: the record of run run-1, which closed Completed at tick 1, changed: its close time read 2026-01-01T00:10:00Z and now read 2026-01-01T00:20:00Z"},
			tally: ClosedRunTally{Closes: 1, Ticks: 2, Records: 1, Compared: 2},
		},
		{
			name: "a record of any outcome is held", ticks: []stagedRun{rolledBack, rolledBack.withLast(rewritten)},
			says:  []string{"tick 2: the record of run run-1, which closed RolledBack at tick 1, changed: its plan sources read [Inline::rp1:aaaa] and now read [Policy:plan-a:rp1:bbbb]"},
			tally: ClosedRunTally{Records: 1, Compared: 1},
		},
		{
			name:  "a closed run that shows as open again is said, and its next close is a record of its own",
			ticks: []stagedRun{rest, rest.withOpen(openRun(stagedRunOne, "v2")), rest.withLast(later)},
			says:  []string{"tick 2: run run-1 is open again. It closed Completed at tick 1"},
			tally: ClosedRunTally{Closes: 1, Ticks: 1, Records: 2},
		},
		{
			name: "a record the status no longer keeps is said", ticks: []stagedRun{rest, {ask: stagedAsk()}, {ask: stagedAsk()}},
			says:  []string{"tick 2: the status no longer keeps the record of run run-1, which closed Completed at tick 1"},
			tally: ClosedRunTally{Closes: 1, Ticks: 1, Records: 1},
		},
		{
			name:  "a newer record takes the place of the last one",
			ticks: []stagedRun{rolledBack, rest.withLast(closedRecord(stagedRunTwo, "v3", RunCompleted)).withAsk(RunAsk{Replicas: 4, Revision: "svc-engine-v3"})},
			tally: ClosedRunTally{Closes: 1, Records: 2},
		},
	}
}

// TestClosedRunsOnStagedPictures holds the watch to its rules on ticks
// built by hand. A picture that names a sentence is a control: the watch
// must say it, in those words and at that tick.
func TestClosedRunsOnStagedPictures(t *testing.T) {
	for _, picture := range slices.Concat(reopenRules(), closeRules(), recordRules()) {
		t.Run(picture.name, func(t *testing.T) {
			watch := &ClosedRunWatch{}
			for i, tick := range picture.ticks {
				watch.Observe(tick.tick(i + 1))
			}
			if says := watch.Says(); !slices.Equal(says, picture.says) {
				t.Errorf("the watch must say exactly\n%s\nand it says:\n%s", strings.Join(picture.says, "\n"), strings.Join(says, "\n"))
			}
			if watch.Tally != picture.tally {
				t.Errorf("the watch added up %+v, and the picture has %+v", watch.Tally, picture.tally)
			}
		})
	}
}

// TestRunsOfReadsTheStatus holds the reading of a service's rollout status:
// the open run and the last record with their revisions, times and plan
// sources, and a run with no ID named by the time it opened.
func TestRunsOfReadsTheStatus(t *testing.T) {
	opened := metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	closed := metav1.NewTime(opened.Add(10 * time.Minute))
	targets := []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "v2", StableRevision: "v1"}}
	status := &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{RunID: stagedRunTwo, OpenedAt: closed, TargetRevisions: targets},
		LastRun: &v1beta1.RolloutRunRecord{
			Outcome: v1beta1.RolloutRunCompleted, OpenedAt: &opened, ClosedAt: &closed, TargetRevisions: targets,
			Groups: []v1beta1.RolloutRunProvenance{{Source: v1beta1.RolloutPlanSourceInline, PortableDigest: "rp1:aaaa"}},
		},
	}
	open, last := RunsOf(status)
	want := closedRecord(stagedOpenedAt, "v2", RunCompleted)
	if got, wanted := fmt.Sprintf("%+v", *last), fmt.Sprintf("%+v", *want); got != wanted {
		t.Errorf("the last record reads %s, want %s", got, wanted)
	}
	if open.ID != stagedRunTwo || open.Opened != stagedClosedAt || open.Revisions["engine"] != "v2" || open.Closed != "" {
		t.Errorf("the open run reads %+v", *open)
	}
	if open, last := RunsOf(nil); open != nil || last != nil {
		t.Errorf("a service with no rollout status shows the runs %v and %v", open, last)
	}
}

// TestTheWatchKnowsAWalkThatEndsBeforeATick checks that each close needs
// its own later tick. Asking for another count ends the reading.
func TestTheWatchKnowsAWalkThatEndsBeforeATick(t *testing.T) {
	rest := stagedRest()
	scaled := rest.withAsk(RunAsk{Replicas: 5, Revision: "svc-engine-v2"})
	next := stagedRun{last: closedRecord(stagedRunTwo, "v3", RunCompleted), ask: &RunAsk{Replicas: 4, Revision: "svc-engine-v3"}, traffic: map[string]int32{"svc-engine-v3": 100}}
	for _, tc := range []struct {
		name  string
		ticks []stagedRun
		ends  bool
	}{
		{"the walk ends on the tick of the close", []stagedRun{rest}, true},
		{"one more tick is read", []stagedRun{rest, rest}, false},
		{"the next tick asks another count", []stagedRun{rest, scaled}, false},
		{"no run closes", []stagedRun{rest.withLast(nil).withOpen(openRun(stagedRunOne, "v2"))}, false},
		{"a tick is read, and the walk ends on a later close", []stagedRun{rest, rest, next}, true},
		{"both closes have a later tick", []stagedRun{rest, rest, next, next}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &ClosedRunWatch{}
			for i, s := range tc.ticks {
				w.Observe(s.tick(i + 1))
			}
			if w.EndsBeforeATick() != tc.ends {
				t.Errorf("the watch says the walk ends before a tick: %v, want %v (tally %+v)", w.EndsBeforeATick(), tc.ends, w.Tally)
			}
		})
	}
}
