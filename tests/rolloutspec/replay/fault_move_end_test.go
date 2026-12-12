package replay_test

import (
	"context"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// faultMoveEnd is one move with a fault at a moment of it that the engine
// does not bring to a clean end: the rows the cause leaves, by index, the
// phases of the migration records in the order they were written, and
// the gate of the hold that stands at the end. Every other row ends Ready
// and serving with no operation open, and a walk whose rows all end so is
// held by the roll-end probe instead.
type faultMoveEnd struct {
	name    string
	rows    map[int32]faultScaleRow
	records []types.MigrationPhase
	hold    types.RolloutHoldGate
}

// faultMoveEnds are the moves held to the end state the cause leaves them
// in. A peer or a moved Instance that lost readiness runs out of rotation
// under a Ready row, since no restart policy rebuilds a running pod. A
// config key still missing stops the repair's attempt at Failed on the
// sibling, and closes a move whose source waits on it with the source row
// Failed and the Component's unavailability budget reported exhausted. A
// taint on every node holds the move's replacement with its wait named. A
// push held on a broken revision keeps a single-pod Instance Failed on its
// serving pod beside the broken replacement, and a move of it is refused;
// a gang returns to Ready when its failed surge is given up and is moved,
// the hold standing, unless the push promoted it onto the held revision.
var faultMoveEnds = []faultMoveEnd{
	{name: "four-instances-highest-instance-not-ready-as-the-move-is-accepted-the-probe-still-failing",
		rows: map[int32]faultScaleRow{
			3: {phase: types.InstancePhaseReady},
		},
		records: []types.MigrationPhase{types.MigrationPhaseCompleted},
	},
	{name: "four-instances-highest-instance-not-ready-the-probe-still-failing",
		rows: map[int32]faultScaleRow{
			3: {phase: types.InstancePhaseReady},
		},
	},
	{name: "four-instances-highest-instance-waiting-on-a-missing-config-key-the-key-still-away",
		rows: map[int32]faultScaleRow{
			3: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
		},
		hold: types.RolloutHoldGateBudget,
	},
	{name: "four-instances-move-replacement-unplaceable-to-the-end",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseMigrating, op: types.InstanceOperationMigrate, serving: 1},
			4: {phase: types.InstancePhaseCreating, op: types.InstanceOperationMigrate, waiting: "Unschedulable", failure: "Unschedulable"},
		},
		records: []types.MigrationPhase{types.MigrationPhaseSurgePending},
	},
	{name: "four-instances-moved-replacement-not-ready-as-the-source-drains",
		rows: map[int32]faultScaleRow{
			4: {phase: types.InstancePhaseReady},
		},
		records: []types.MigrationPhase{types.MigrationPhaseCompleted},
	},
	{name: "four-instances-moved-source-waiting-on-a-missing-config-key-as-the-move-is-accepted-the-key-still-away",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, failure: "MigrationClosedSourceUnhealthy"},
		},
		records: []types.MigrationPhase{types.MigrationPhaseFailed},
		hold:    types.RolloutHoldGateBudget,
	},
	{name: "four-instances-push-to-a-crash-at-every-start-held-then-a-move",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, serving: 1, pods: 2, failure: "Error", targeted: true},
		},
		records: []types.MigrationPhase{types.MigrationPhaseFailed},
		hold:    types.RolloutHoldGateHeld,
	},
	{name: "four-instances-push-to-a-missing-config-key-held-then-a-move",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, serving: 1, pods: 2, failure: "CreateContainerConfigError", targeted: true},
		},
		records: []types.MigrationPhase{types.MigrationPhaseFailed},
		hold:    types.RolloutHoldGateHeld,
	},
	{name: "four-instances-push-to-a-pod-that-never-reports-ready-held-then-a-move",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, serving: 1, pods: 2, failure: "ContainersNotReady", targeted: true},
		},
		records: []types.MigrationPhase{types.MigrationPhaseFailed},
		hold:    types.RolloutHoldGateHeld,
	},
	{name: "four-instances-push-to-a-runner-that-exits-after-ready-held-then-a-move",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, serving: 1, pods: 2, failure: "Error", targeted: true},
		},
		records: []types.MigrationPhase{types.MigrationPhaseFailed},
		hold:    types.RolloutHoldGateHeld,
	},
	{name: "four-instances-push-to-an-image-that-cannot-be-pulled-failed-once-then-a-move",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, serving: 1, pods: 2, failure: "ImagePullBackOff", targeted: true},
		},
		records: []types.MigrationPhase{types.MigrationPhaseFailed},
		hold:    types.RolloutHoldGateRetryBlock,
	},
	{name: "four-instances-push-to-an-image-that-cannot-be-pulled-held-then-a-move",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, serving: 1, pods: 2, failure: "ImagePullBackOff", targeted: true},
		},
		records: []types.MigrationPhase{types.MigrationPhaseFailed},
		hold:    types.RolloutHoldGateHeld,
	},
	{name: "four-instances-push-to-an-image-that-cannot-be-pulled-held",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, serving: 1, pods: 2, failure: "ImagePullBackOff", targeted: true},
		},
		hold: types.RolloutHoldGateHeld,
	},
	{name: "two-gangs-highest-instance-not-ready-as-the-move-is-accepted-the-probe-still-failing",
		rows: map[int32]faultScaleRow{
			1: {phase: types.InstancePhaseReady},
		},
		records: []types.MigrationPhase{types.MigrationPhaseCompleted},
	},
	{name: "two-gangs-highest-instance-not-ready-the-probe-still-failing",
		rows: map[int32]faultScaleRow{
			1: {phase: types.InstancePhaseReady},
		},
	},
	{name: "two-gangs-highest-instance-waiting-on-a-missing-config-key-the-key-still-away",
		rows: map[int32]faultScaleRow{
			1: {phase: types.InstancePhaseFailed, op: types.InstanceOperationRestart, failure: "CreateContainerConfigError"},
		},
		hold: types.RolloutHoldGateBudget,
	},
	{name: "two-gangs-move-replacement-unplaceable-to-the-end",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseMigrating, op: types.InstanceOperationMigrate, serving: 2},
			2: {phase: types.InstancePhaseCreating, op: types.InstanceOperationMigrate, waiting: "Unschedulable", failure: "Unschedulable"},
		},
		records: []types.MigrationPhase{types.MigrationPhaseSurgePending},
	},
	{name: "two-gangs-moved-replacement-not-ready-as-the-source-drains",
		rows: map[int32]faultScaleRow{
			2: {phase: types.InstancePhaseReady},
		},
		records: []types.MigrationPhase{types.MigrationPhaseCompleted},
	},
	{name: "two-gangs-moved-source-waiting-on-a-missing-config-key-as-the-move-is-accepted-the-key-still-away",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, failure: "MigrationClosedSourceUnhealthy"},
		},
		records: []types.MigrationPhase{types.MigrationPhaseFailed},
		hold:    types.RolloutHoldGateBudget,
	},
	{name: "two-gangs-push-to-a-crash-at-every-start-held-then-a-move",
		records: []types.MigrationPhase{types.MigrationPhaseCompleted},
		hold:    types.RolloutHoldGateHeld,
	},
	{name: "two-gangs-push-to-a-missing-config-key-held-then-a-move",
		records: []types.MigrationPhase{types.MigrationPhaseCompleted},
		hold:    types.RolloutHoldGateHeld,
	},
	{name: "two-gangs-push-to-a-pod-that-never-reports-ready-held-then-a-move",
		records: []types.MigrationPhase{types.MigrationPhaseCompleted},
		hold:    types.RolloutHoldGateHeld,
	},
	{name: "two-gangs-push-to-a-runner-that-exits-after-ready-held-then-a-move",
		rows: map[int32]faultScaleRow{
			2: {phase: types.InstancePhaseReady, serving: 2, failure: "Error"},
		},
		records: []types.MigrationPhase{types.MigrationPhaseFailed},
		hold:    types.RolloutHoldGateHeld,
	},
	{name: "two-gangs-push-to-an-image-that-cannot-be-pulled-failed-once-then-a-move",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseReady, serving: 2, failure: "ImagePullBackOff"},
		},
		records: []types.MigrationPhase{types.MigrationPhaseFailed},
	},
	{name: "two-gangs-push-to-an-image-that-cannot-be-pulled-held-then-a-move",
		records: []types.MigrationPhase{types.MigrationPhaseCompleted},
		hold:    types.RolloutHoldGateHeld,
	},
	{name: "two-gangs-push-to-an-image-that-cannot-be-pulled-held",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseReady, serving: 2, failure: "ImagePullBackOff"},
		},
		hold: types.RolloutHoldGateHeld,
	},
	{name: "two-instances-push-to-an-image-that-cannot-be-pulled-held",
		rows: map[int32]faultScaleRow{
			0: {phase: types.InstancePhaseFailed, serving: 1, pods: 2, failure: "ImagePullBackOff", targeted: true},
		},
		hold: types.RolloutHoldGateHeld,
	},
}

// TestFaultMoveEndsAsTheCauseLeavesIt runs each move with the observer on
// and reads its last tick: the rows the cause leaves read as the table
// says, every other row is Ready and serving with no operation open, the
// migration records carry the phases the table names, the hold at the end
// is the one the table names, and no pod is left under a removed row or
// still being deleted.
func TestFaultMoveEndsAsTheCauseLeavesIt(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range faultMoveEnds {
		scenario, ok := byName[tc.name]
		if !ok {
			t.Fatalf("scenario %s not found", tc.name)
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkFaultMoveEnd(t, scenario, tc)
		})
	}
}

func checkFaultMoveEnd(t *testing.T, scenario *replay.Scenario, want faultMoveEnd) {
	t.Helper()
	var last replay.TickView
	observe := func(view replay.TickView) { last = view }
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	checkFaultMoveRows(t, last, want.rows)
	checkFaultMoveRecords(t, last, want.records)
	checkFaultMoveHold(t, last, want.hold)
}

// checkFaultMoveRows holds the last tick's rows to the table: the count is
// the replica count plus every replacement whose move still has its
// source standing, the listed rows read as listed and the rest are Ready
// and serving.
func checkFaultMoveRows(t *testing.T, last replay.TickView, left map[int32]faultScaleRow) {
	t.Helper()
	podsPerInstance := last.Spec.PodsPerInstance
	wantRows := int(last.Spec.Replicas)
	for index, row := range left {
		if index >= last.Spec.Replicas && row.op == types.InstanceOperationMigrate {
			wantRows++
		}
	}
	if len(last.Rows) != wantRows {
		t.Fatalf("tick %d: %d rows, want %d:\n%+v", last.Tick, len(last.Rows), wantRows, last.Rows)
	}
	seen := map[int32]bool{}
	for _, row := range last.Rows {
		want, listed := left[row.Index]
		seen[row.Index] = true
		if !listed {
			want = faultScaleRow{phase: types.InstancePhaseReady, serving: podsPerInstance}
		}
		checkFaultScaleRow(t, last.Tick, row, want, podsPerInstance)
	}
	for index := range left {
		if !seen[index] {
			t.Errorf("tick %d: no row at index %d, which the cause leaves", last.Tick, index)
		}
	}
	checkPodsSettled(t, last, seen)
}

// checkFaultMoveRecords holds the migration records to the phases the
// table names, in the order the moves were requested.
func checkFaultMoveRecords(t *testing.T, last replay.TickView, want []types.MigrationPhase) {
	t.Helper()
	if len(last.Migrations) != len(want) {
		t.Fatalf("tick %d: %d migration record(s), want %d: %+v", last.Tick, len(last.Migrations), len(want), last.Migrations)
	}
	for i, record := range last.Migrations {
		if record.Phase != want[i] {
			t.Errorf("tick %d: migration record %d is %s, want %s (%s)", last.Tick, i, record.Phase, want[i], record.Message)
		}
	}
}

// checkFaultMoveHold holds the end to one standing hold of the named gate,
// or to none.
func checkFaultMoveHold(t *testing.T, last replay.TickView, want types.RolloutHoldGate) {
	t.Helper()
	switch {
	case want == "" && len(last.Holds) != 0:
		t.Errorf("tick %d: %d hold(s) recorded at the end, want none: %+v", last.Tick, len(last.Holds), last.Holds)
	case want != "" && len(last.Holds) != 1:
		t.Errorf("tick %d: %d hold(s) recorded at the end, want one under %s: %+v", last.Tick, len(last.Holds), want, last.Holds)
	case want != "" && last.Holds[0].Gate != want:
		t.Errorf("tick %d: the hold stands under %s, want %s: %s", last.Tick, last.Holds[0].Gate, want, last.Holds[0].Reason)
	}
}
