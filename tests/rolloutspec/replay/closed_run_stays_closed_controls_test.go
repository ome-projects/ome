package replay_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// closedRunsShown reads the named walk for a run that does not stay
// closed, with each tick's view handed to the stand-in service as shown
// returns it.
func closedRunsShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) closedRunRead {
	t.Helper()
	var standIn *runStandIn
	recordedWalkShown(t, name, shown, func(sc *replay.Scenario) replay.TickObserver {
		standIn = standInForWalk(sc)
		return standIn.observe
	})
	return standIn.read()
}

// closedRunWalk is the walk of the controls. One Instance comes up, and
// the stand-in's run closes Completed at tick 2. The walk then restarts
// the Instance's runner, so the count reads three ticks against the close.
const closedRunWalk = "T-restart-ready"

// oneRunOpenAgain is the control of "every tick". On tick 4 alone the
// stand-in is shown the row of Instance 0 as recording a revision no roll
// goes to. The replica then counts no Instance on the roll's revision, and
// the run layer opens a run toward it again.
var oneRunOpenAgain = oneTickControl{
	walk: closedRunWalk, tick: 4,
	refused: "tick 4: a run is open toward [engine=882059bb] again. The run toward them closed Completed at tick 2, " +
		"and the operator asked nothing else of them since",
}

// firstRowShownOffTheRevision is a tick's view whose row of Instance 0
// records a revision no roll goes to.
func firstRowShownOffTheRevision(view replay.TickView) replay.TickView {
	rows := slices.Clone(view.Rows)
	for i := range rows {
		if rows[i].Index == 0 {
			rows[i].RunningRevision = revisionOfNoRoll
		}
	}
	view.Rows = rows
	return view
}

// closedRunRefusesOneTick hands the count that walk with the one row shown
// off the revision on the one tick, and returns what the count finds.
func closedRunRefusesOneTick(t *testing.T) []string {
	t.Helper()
	control := oneRunOpenAgain
	return closedRunsShown(t, control.walk, onTick(control.tick, firstRowShownOffTheRevision)).says()
}

// TestARunOpenAgainOnOneTickIsRefusedAtThatTick holds the count to that one
// tick. It must refuse the tick by its number and nothing else.
func TestARunOpenAgainOnOneTickIsRefusedAtThatTick(t *testing.T) {
	control := oneRunOpenAgain
	control.hold(t, func(shown func(view replay.TickView) replay.TickView) []string {
		return closedRunsShown(t, control.walk, shown).says()
	}, firstRowShownOffTheRevision)
}

// closeTimeMovedOn moves the close time of the stand-in's last closed run
// one second on, as a pass that closed the run a second time would. It
// returns the sentence the count must then say at the tick.
func (s *runStandIn) closeTimeMovedOn(tick, closedAt int) string {
	last := s.service.Status.Rollout.LastRun
	later := metav1.NewTime(last.ClosedAt.Add(time.Second))
	before := last.ClosedAt.UTC().Format(time.RFC3339)
	last.ClosedAt = &later
	return fmt.Sprintf("tick %d: the record of run %s, which closed Completed at tick %d, changed: its close time read %s and now read %s",
		tick, last.RunID, closedAt, before, later.UTC().Format(time.RFC3339))
}

// TestARecordWithALaterCloseTimeIsRefusedAtTheTickItChanges moves the close time of
// the stand-in's closed run ahead of tick 4. The count must refuse
// tick 4, where the record changes, and say nothing of tick 5, where it
// reads as it did the tick before.
func TestARecordWithALaterCloseTimeIsRefusedAtTheTickItChanges(t *testing.T) {
	const at, closedAt = 4, 2
	standIn, want := newRunStandIn(), ""
	recordedWalkShown(t, closedRunWalk, asRecorded, func(*replay.Scenario) replay.TickObserver {
		return func(view replay.TickView) {
			if view.Tick == at {
				want = standIn.closeTimeMovedOn(at, closedAt)
			}
			standIn.observe(view)
		}
	})
	if got := standIn.read().says(); len(got) != 1 || got[0] != want {
		t.Fatalf("with the close time of the record moved ahead of tick %d, the count must say exactly\n%s\nand it says:\n%s", at, want, strings.Join(got, "\n"))
	}
}

// walkThatClosesOnItsLastTick is a walk whose run closes on its last tick,
// so no tick is left to read against the close. walkWithNoClosedRun is a
// walk of a replica with no Instance, on which no run closes.
const (
	walkThatClosesOnItsLastTick = "T-create-ready"
	walkWithNoClosedRun         = "T-empty-create-retry"
)

// TestOnlyAWalkWithATickReadAgainstACloseGetsTheLine holds the rule that
// decides which line the generator gives a walk under the reading. The walk
// of the controls has three ticks read against its close and gets the line
// that holds. A walk whose run closes on its last tick gets the line that
// holds nothing. A walk on which no run closes gets no line.
func TestOnlyAWalkWithATickReadAgainstACloseGetsTheLine(t *testing.T) {
	for _, walk := range []struct {
		name          string
		closes, ticks int
		endsEarly     bool
	}{
		{name: closedRunWalk, closes: 1, ticks: 3},
		{name: walkThatClosesOnItsLastTick, closes: 1, endsEarly: true},
		{name: "ready-container-restart-retarget", closes: 2, ticks: 1, endsEarly: true},
		{name: walkWithNoClosedRun},
	} {
		read := closedRunsShown(t, walk.name, asRecorded)
		if read.err != nil {
			t.Fatalf("%s: %v", walk.name, read.err)
		}
		if read.Closes != walk.closes || read.Ticks != walk.ticks || read.holdsCloseReading() != (walk.ticks > 0 && !walk.endsEarly) ||
			read.endsBeforeATick() != walk.endsEarly || len(read.says()) > 0 {
			t.Errorf("%s: the count reads %d ticks against %d closes, ends before a tick: %v, and says %q. The walk has %d ticks after %d closes, and ends before a tick: %v",
				walk.name, read.Ticks, read.Closes, read.endsBeforeATick(), read.says(), walk.ticks, walk.closes, walk.endsEarly)
		}
	}
}

// The staged pictures below hand the stand-in ticks built by hand, so each
// rule of its publication is read apart from any recording. Every picture
// rolls toward rollGoesTo.

// standInTick is one staged tick: the rows of the replica and the count
// its spec asks for.
type standInTick struct {
	rows  []types.InstanceStatus
	count int32
}

// view is the tick as the stand-in reads it, one second after the tick
// before.
func (s standInTick) view(tick int) replay.TickView {
	return replay.TickView{
		Tick: tick, Now: time.Date(2024, 1, 1, 0, 0, tick, 0, time.UTC),
		Rows: s.rows, RollTarget: rollGoesTo, Spec: replay.TickSpec{Replicas: s.count},
	}
}

// rowComingUp is the row of an Instance that runs no revision yet.
func rowComingUp(index int32) types.InstanceStatus {
	return types.InstanceStatus{Index: index, Phase: types.InstancePhaseCreating}
}

// standInPicture is one rule of the stand-in as a picture: the ticks, what
// the count must say, word for word, and how many closes it must read, on
// how many ticks, and how many readings must end because the spec asks
// something else.
type standInPicture struct {
	name                string
	ticks               []standInTick
	says                []string
	closes, read, asked int
}

// standInRules are the rules of the stand-in, one picture each.
func standInRules() []standInPicture {
	comingUp := standInTick{rows: []types.InstanceStatus{rowComingUp(0)}, count: 1}
	up := standInTick{rows: []types.InstanceStatus{rowOn(0, rollGoesTo)}, count: 1}
	withSecondRow := standInTick{rows: []types.InstanceStatus{rowOn(0, rollGoesTo), rowComingUp(1)}, count: 1}
	scaledToTwo := standInTick{rows: withSecondRow.rows, count: 2}
	onOld := standInTick{rows: []types.InstanceStatus{rowOn(0, rollLeaves)}, count: 1}
	return []standInPicture{
		{
			name:  "an Instance that comes up closes the run, and the ticks after it are read",
			ticks: []standInTick{comingUp, up, up, up}, closes: 1, read: 2,
		},
		{
			name:  "a row left on the old revision keeps the run open, and nothing is read",
			ticks: []standInTick{onOld, onOld, onOld},
		},
		{
			name:  "a second row that runs no revision yet, under a spec that still asks for one, opens a run again",
			ticks: []standInTick{comingUp, up, withSecondRow}, closes: 1, read: 1,
			says: []string{"tick 3: a run is open toward [engine=" + labelOf(rollGoesTo) + "] again. The run toward them closed Completed at tick 2, " +
				"and the operator asked nothing else of them since"},
		},
		{
			name:  "the same second row under a spec that asks for two is the operator's own scale, and the reading ends",
			ticks: []standInTick{comingUp, up, scaledToTwo}, closes: 1, asked: 1,
		},
	}
}

// Both readings have one requested Instance on version 1 and one extra
// row. A move building version 2 after a return to version 1 still needs a run.
func TestClosedRunReadsTheVersionOfTheMove(t *testing.T) {
	for _, tc := range []struct {
		name, copyVersion string
		wantReopen        bool
	}{
		{"the copy stays on version one", "", false},
		{"the copy still builds version two", rollLeaves, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newRunStandIn()
			source, copyIndex := int32(0), int32(1)
			up := rowOn(source, rollGoesTo)
			copyRow := rowComingUp(copyIndex)
			copyRow.Operation = &types.InstanceOperation{Type: types.InstanceOperationMigrate, RequestUUID: "move-a", SurgeIndex: &source, TargetRevision: tc.copyVersion}
			s.observe(standInTick{rows: []types.InstanceStatus{rowComingUp(source)}, count: 1}.view(1))
			s.observe(standInTick{rows: []types.InstanceStatus{up}, count: 1}.view(2))
			up.Operation = &types.InstanceOperation{Type: types.InstanceOperationMigrate, RequestUUID: "move-a", SurgeIndex: &copyIndex, TargetRevision: tc.copyVersion}
			s.observe(standInTick{rows: []types.InstanceStatus{up, copyRow}, count: 1}.view(3))
			r := s.read()
			if r.err != nil || r.Closes != 1 || r.Ticks != 1 || (len(r.says()) > 0) != tc.wantReopen {
				t.Fatalf("read %d closes on %d ticks, got %v, error %v", r.Closes, r.Ticks, r.says(), r.err)
			}
		})
	}
}

func TestSettledMoveKeepsItsCompletedRun(t *testing.T) {
	const name = "eight-gangs-move-one-off-its-node"
	r := closedRunsShown(t, name, asRecorded)
	if r.err != nil || r.Closes != 1 || r.Ticks == 0 || !r.holdsCloseReading() || len(r.says()) != 0 {
		t.Fatalf("%s read %d ticks after %d closes, got %v, error %v", name, r.Ticks, r.Closes, r.says(), r.err)
	}
}

// TestTheStandInServiceOnStagedPictures holds the stand-in to its rules,
// one picture each.
func TestTheStandInServiceOnStagedPictures(t *testing.T) {
	for _, picture := range standInRules() {
		t.Run(picture.name, func(t *testing.T) {
			standIn := newRunStandIn()
			for i, tick := range picture.ticks {
				standIn.observe(tick.view(i + 1))
			}
			read := standIn.read()
			if read.err != nil {
				t.Fatal(read.err)
			}
			if !slices.Equal(read.says(), picture.says) {
				t.Errorf("the count must say exactly\n%s\nand it says:\n%s", strings.Join(picture.says, "\n"), strings.Join(read.says(), "\n"))
			}
			if read.Closes != picture.closes || read.Ticks != picture.read || read.Asked != picture.asked {
				t.Errorf("the count reads %d closes on %d ticks and ends %d readings on the spec, and the picture has %d, %d and %d",
					read.Closes, read.Ticks, read.Asked, picture.closes, picture.read, picture.asked)
			}
		})
	}
}
