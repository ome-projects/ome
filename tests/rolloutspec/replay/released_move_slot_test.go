package replay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// expiredMoveBesideARollScenarios are the scenarios in which a move of a
// steady Instance is admitted beside another Instance's open attempt, the
// move's replacement never comes up, and the move's deadline closes it
// while that attempt stands ended with its old pod still running.
var expiredMoveBesideARollScenarios = []string{
	"recreate-waits-behind-a-move-past-its-own-deadline",
	"move-deadline-due-beside-a-stopped-attempt",
}

// TestExpiredMoveLeavesNoUndrivenSlot holds each scenario to two
// promises. From the pass after the move expires, the replacement index
// the expiry released is gone or carries an operation with a deadline,
// and no row of the Component stands Creating with no operation: a slot
// nothing drives is never kept in an Instance's place. And the roll
// finishes: on the last tick every Instance is Ready on the pushed
// revision with no operation, and no hold stands.
func TestExpiredMoveLeavesNoUndrivenSlot(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, name := range expiredMoveBesideARollScenarios {
		scenario, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s not found", name)
		}
		t.Run(name, func(t *testing.T) {
			checkExpiredMoveLeavesNoUndrivenSlot(t, scenario)
		})
	}
}

// checkExpiredMoveLeavesNoUndrivenSlot runs one scenario and reads every
// tick from the one after the move's expiry.
func checkExpiredMoveLeavesNoUndrivenSlot(t *testing.T, scenario *replay.Scenario) {
	t.Helper()
	var views []replay.TickView
	observe := func(view replay.TickView) { views = append(views, view) }
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}

	expiredAt, released := -1, int32(-1)
	pushed := ""
	for i, view := range views {
		for _, row := range view.Rows {
			if row.TargetRevision != "" {
				pushed = row.TargetRevision
			}
		}
		for _, write := range view.MigrationWrites {
			after := write.After
			if after == nil || after.Phase != types.MigrationPhaseFailed || after.SurgeInstance == nil {
				continue
			}
			expiredAt, released = i, *after.SurgeInstance
		}
		if expiredAt >= 0 {
			break
		}
	}
	if expiredAt < 0 {
		t.Fatalf("no move expired with a replacement allocated; the scenario proves nothing")
	}
	if pushed == "" {
		t.Fatalf("no row named a pushed revision before the move expired; the scenario proves nothing")
	}

	for _, view := range views[expiredAt+1:] {
		for _, row := range view.Rows {
			if row.Phase == types.InstancePhaseCreating && row.Operation == nil {
				t.Fatalf("tick %d: index %d stands Creating with no operation after the move expired at tick %d; nothing drives it",
					view.Tick, row.Index, views[expiredAt].Tick)
			}
			if row.Index != released || row.Operation == nil {
				continue
			}
			if row.Operation.Deadline.IsZero() {
				t.Fatalf("tick %d: the released index %d carries %s/%s with no deadline", view.Tick, released, row.Operation.Type, row.Operation.Step)
			}
		}
	}

	last := views[len(views)-1]
	if len(last.Holds) != 0 {
		t.Fatalf("tick %d: the roll still holds: %+v", last.Tick, last.Holds)
	}
	if len(last.Rows) != int(last.Spec.Replicas) {
		t.Fatalf("tick %d: %d rows stand for a count of %d:\n%+v", last.Tick, len(last.Rows), last.Spec.Replicas, last.Rows)
	}
	for _, row := range last.Rows {
		switch {
		case row.Index == released:
			t.Fatalf("tick %d: the released index %d is still an Instance", last.Tick, released)
		case row.Phase != types.InstancePhaseReady || row.Operation != nil:
			t.Fatalf("tick %d: index %d reads phase=%s op=%+v, want Ready with no operation", last.Tick, row.Index, row.Phase, row.Operation)
		case row.RunningRevision != pushed || row.TargetRevision != "":
			t.Fatalf("tick %d: index %d runs %q toward %q, want the pushed revision %q", last.Tick, row.Index, row.RunningRevision, row.TargetRevision, pushed)
		}
	}
}
