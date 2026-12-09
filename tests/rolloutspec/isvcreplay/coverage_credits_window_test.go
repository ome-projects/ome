package isvcreplay_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// TestCreditsReaderReadsTheRowsWindow locks the service lane's credits
// reader to the window a row names, on the coordination table, with the
// group of scale-up-mid-roll-reads-shifting as the golden shows it: the
// group keeps Surging in tick 3 on the scale-up (the new Instance counts on
// no revision until its pod is Ready) and in tick 4 as its surge pod is
// reported, leaves Surging for Shifting in tick 5 as the pod reports Ready,
// and leaves Shifting for ScalingDown in tick 10 as the old pods go. Each case is one
// tick as the reader threads it: the group's phase before and after the
// pass, the event, and the group's latest earlier walk from the ticks
// before it.
func TestCreditsReaderReadsTheRowsWindow(t *testing.T) {
	m, err := rolloutspec.Load(machineCoordination)
	if err != nil {
		t.Fatalf("load %s machine: %v", machineCoordination, err)
	}
	golden, err := os.ReadFile(filepath.Join("golden", "scale-up-mid-roll-reads-shifting.trace"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	for _, line := range []string{
		"tick=3 coordination group=0 before={phase=Surging composite=Surging current=nil previous=nil transition=t+0s anchor=nil} after={phase=Surging",
		"tick=4 apply member.surgePodCreated component=engine instances=1",
		"tick=4 coordination group=0 before={phase=Surging composite=Surging current=nil previous=nil transition=t+0s anchor=nil} after={phase=Surging",
		"tick=5 apply member.readyOnTarget component=engine pods=1",
		"tick=5 coordination group=0 before={phase=Surging composite=Surging current=nil previous=nil transition=t+0s anchor=nil} after={phase=Shifting",
		"tick=10 apply member.oldPodsGone component=engine removed=2",
		"tick=10 coordination group=0 before={phase=Shifting composite=Shifting current=nil previous=nil transition=t+0s anchor=nil} after={phase=ScalingDown",
	} {
		if !strings.Contains(string(golden), line) {
			t.Errorf("the golden no longer shows %q", line)
		}
	}
	rows, err := rolloutspec.CreditRows(m)
	if err != nil {
		t.Fatalf("rows: %v", err)
	}
	byID := map[string]rolloutspec.CreditRow{}
	for _, r := range rows {
		byID[r.ID] = r
	}
	group := func(phase string) serviceSnapshot {
		snap := serviceSnapshot{run: runNoRun, groups: map[string]string{}}
		if phase != "" {
			snap.groups["0"] = phase
		}
		return snap
	}
	tick := func(n int, before, after string, events ...tickEvent) *serviceTick {
		return &serviceTick{tick: n, hadView: true, before: group(before), after: group(after), events: events}
	}
	staged := func(id string) tickEvent { return tickEvent{id: id} }
	cases := []struct {
		name  string
		row   string
		ticks []*serviceTick
		want  bool
	}{
		{"after: the surge pod report lands on the group the tick after it left Surging", "Surging/member.surgePodCreated/boundary|after",
			[]*serviceTick{tick(3, "Surging", "Waiting", staged("spec.replicas")), tick(4, "Waiting", "Waiting", staged("member.surgePodCreated"))}, true},
		{"after: a group that was never Surging is not read after the arrow", "Surging/member.surgePodCreated/boundary|after",
			[]*serviceTick{tick(3, "Waiting", "Waiting", staged("spec.replicas")), tick(4, "Waiting", "Waiting", staged("member.surgePodCreated"))}, false},
		{"boundary: the old pods going in the pass that leaves Shifting", "Shifting/member.oldPodsGone/boundary|after",
			[]*serviceTick{tick(10, "Shifting", "ScalingDown", staged("member.oldPodsGone"))}, true},
		{"boundary: the state alone, with the group staying put, is the before window", "Shifting/member.oldPodsGone/boundary|after",
			[]*serviceTick{tick(10, "Shifting", "Shifting", staged("member.oldPodsGone"))}, false},
		{"before: a before row is shown when the group walks the arrow its own event fires", "Waiting/member.readyOnTarget/before",
			[]*serviceTick{tick(5, "Waiting", "Shifting", staged("member.readyOnTarget"))}, true},
		{"before: a tick in which the group walks an arrow another event fired, that event staged, is that arrow's boundary", "Waiting/member.readyOnTarget/before",
			[]*serviceTick{tick(5, "Waiting", "Paused", staged("member.readyOnTarget"), staged("spec.pause"))}, false},
		{"before: the same move with no pause staged is the row's own window", "Waiting/member.readyOnTarget/before",
			[]*serviceTick{tick(5, "Waiting", "Paused", staged("member.readyOnTarget"))}, true},
		{"boundary: a group entry the pass drops leaves for Unobserved along the removal arrow", "Idle/spec.groupEdited[groupRemoved]/boundary|after",
			[]*serviceTick{tick(3, "Idle", "", tickEvent{id: "spec.groupEdited", variant: "groupRemoved"})}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, ok := byID[c.row]
			if !ok {
				t.Fatalf("the coordination table has no decided row %s", c.row)
			}
			tr := &serviceTrace{name: "excerpt", ticks: c.ticks}
			_, _, reached := tr.reach(m, r, rolloutspec.WindowsOf(m, r))
			if reached != c.want {
				t.Errorf("shown=%v, want %v", reached, c.want)
			}
		})
	}
}

// TestCreditsReaderReadsAFailedFlushAsTheArrowsBoundary locks the run
// table's reading of a boundary flush that failed, as
// flush-fails-at-each-run-boundary tick 3 shows it: the pass reports the
// run opened, the status write fails, and the status after the pass is
// the one before it. The reader takes the run's move from the pass
// report, so the boundary row of the open arrows is shown; with no open
// reported, nothing is.
func TestCreditsReaderReadsAFailedFlushAsTheArrowsBoundary(t *testing.T) {
	m, err := rolloutspec.Load(machineRun)
	if err != nil {
		t.Fatalf("load %s machine: %v", machineRun, err)
	}
	golden, err := os.ReadFile(filepath.Join("golden", "flush-fails-at-each-run-boundary.trace"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	for _, line := range []string{
		"tick=3 apply api.flushFailed[afterOpen] count=1",
		"tick=3 run outcome=opened stateChanged=true",
		"tick=3 flush which=boundary result=failed statusWrites=1",
	} {
		if !strings.Contains(string(golden), line) {
			t.Errorf("the golden no longer shows %q", line)
		}
	}
	rows, err := rolloutspec.CreditRows(m)
	if err != nil {
		t.Fatalf("rows: %v", err)
	}
	var row rolloutspec.CreditRow
	for _, r := range rows {
		if r.ID == "NoRun/api.flushFailed[afterOpen]/boundary" {
			row = r
		}
	}
	if row.Cell == nil {
		t.Fatal("the run table has no decided row NoRun/api.flushFailed[afterOpen]/boundary")
	}
	noRun := serviceSnapshot{run: runNoRun}
	opened := tickEvent{id: "run.open", anyVariant: true, produced: true}
	flushFailed := tickEvent{id: "api.flushFailed", variant: "afterOpen"}
	for _, c := range []struct {
		name   string
		events []tickEvent
		want   bool
	}{
		{"the open reported and its flush failed: the open arrows' boundary", []tickEvent{flushFailed, opened, derived("spec.revision")}, true},
		{"a failed flush with no open reported moves nothing", []tickEvent{flushFailed, derived("spec.revision")}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			tr := &serviceTrace{name: "excerpt", ticks: []*serviceTick{{tick: 3, hadView: true, before: noRun, after: noRun, events: c.events}}}
			_, _, reached := tr.reach(m, row, rolloutspec.WindowsOf(m, row))
			if reached != c.want {
				t.Errorf("shown=%v, want %v", reached, c.want)
			}
		})
	}
}

// TestDerivedEventsReadANewTargetOffTheBind locks target.new to the bind:
// a unit whose primary keeps its revision while the bind presents a new
// target set (pd-router-unit-pushed-again-then-rolled-back tick 6) gets
// the event, and a unit whose bind and run revision both stand still does
// not.
func TestDerivedEventsReadANewTargetOffTheBind(t *testing.T) {
	unit := func(targetID string) serviceSnapshot {
		return serviceSnapshot{run: runOpen, runID: "run-1", targets: map[string]string{"router": "rev-1"},
			canaries: map[string]canaryUnit{"router": {states: []string{"Staging"}, targetID: targetID}}}
	}
	has := func(events []tickEvent) bool {
		for _, e := range events {
			if e.id == "target.new" {
				return true
			}
		}
		return false
	}
	var view replay.TickView
	if !has(derivedEvents(unit("ct1:0ec2"), unit("ct1:8abe"), view, false)) {
		t.Error("a new target set on the bind reads no target.new")
	}
	if has(derivedEvents(unit("ct1:0ec2"), unit("ct1:0ec2"), view, false)) {
		t.Error("an unchanged bind and run revision read target.new")
	}
}
