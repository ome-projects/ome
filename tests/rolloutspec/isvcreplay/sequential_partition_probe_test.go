package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// sequentialPartitionScenario is the chain whose first member's partition is
// raised above the count still on the old revision while the second member
// waits its turn.
const sequentialPartitionScenario = "sequential-partition-raised-above-the-old-count-releases-the-decoder"

// TestSequentialPartitionGateProbe replays the chain with the observer on
// and records, after every pass, each member's replica (the revision pair,
// the counts, the partition its spec carries and the generation its status
// was written for) and the answer the production update gate gives a
// RecreatePod start of each member. The record is held to
// golden/<scenario>.gates like a trace. On top of the record the probe
// holds the turn passing: while two engines still run the old revision
// under no partition the decoder waits on the engine, and once the
// engine's status records the partition of three, which holds those two,
// the decoder's start is admitted.
func TestSequentialPartitionGateProbe(t *testing.T) {
	var tc loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == sequentialPartitionScenario {
			tc = candidate
		}
	}
	if tc.scenario == nil {
		t.Fatalf("scenario %s is not in the corpus", sequentialPartitionScenario)
	}
	var out strings.Builder
	var ticks []sequentialProbeTick
	observe := func(view replay.TickView) {
		text, tick := describeSequentialPartitionTick(t, view)
		out.WriteString(text)
		ticks = append(ticks, tick)
	}
	trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
	}
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if trace != string(want) {
		t.Fatalf("the probe changed the trace of %s", tc.name)
	}
	gates := filepath.Join("golden", tc.name+".gates")
	if *update {
		if err := os.WriteFile(gates, []byte(out.String()), 0o644); err != nil {
			t.Fatalf("write %s: %v", gates, err)
		}
	} else {
		recorded, err := os.ReadFile(gates)
		if err != nil {
			t.Fatalf("read %s (run with -update to record it): %v", gates, err)
		}
		if string(recorded) != out.String() {
			t.Errorf("gate record of %s differs from %s\n--- recorded ---\n%s--- now ---\n%s", tc.name, gates, recorded, out.String())
		}
	}
	assertSequentialTurnPasses(t, ticks)
}

// sequentialProbeTick is what the turn assertion reads off one tick:
// whether a run is open, the engine's partition and whether its status
// has caught up with its spec, how many engines still run the old
// revision, and the gate's answer to the decoder's next start.
type sequentialProbeTick struct {
	tick             int
	runOpen          bool
	enginePartition  int32
	engineCaughtUp   bool
	enginesOnOld     int32
	decoderAllowed   bool
	decoderGate      v1beta1.RolloutHoldGate
	decoderReason    string
	decoderConverged bool
}

// assertSequentialTurnPasses holds the record to the turn passing: with
// a run open and two engines on the old revision, the decoder waits on the
// engine under no partition and is admitted once the engine's status
// records a partition of three.
func assertSequentialTurnPasses(t *testing.T, ticks []sequentialProbeTick) {
	t.Helper()
	held, released := 0, 0
	for _, pt := range ticks {
		if !pt.runOpen || pt.enginesOnOld != 2 || pt.decoderConverged {
			continue
		}
		switch {
		case pt.enginePartition == 0:
			held++
			if pt.decoderAllowed || pt.decoderGate != v1beta1.RolloutHoldGateSequential || pt.decoderReason != "Sequential waiting on engine" {
				t.Errorf("tick %d: with two engines still to move the decoder must wait on the engine; got allowed=%v gate=%s reason=%q", pt.tick, pt.decoderAllowed, pt.decoderGate, pt.decoderReason)
			}
		case pt.enginePartition == 3 && pt.engineCaughtUp:
			released++
			if !pt.decoderAllowed {
				t.Errorf("tick %d: a partition of three holds the two engines still on the old revision, so the engine rests and the decoder's start must be admitted; got gate=%s reason=%q", pt.tick, pt.decoderGate, pt.decoderReason)
			}
		}
	}
	if held == 0 {
		t.Fatal("no tick shows the decoder asked while two engines still had to move under no partition")
	}
	if released == 0 {
		t.Fatal("no tick shows the decoder asked after the engine's status recorded the partition of three")
	}
}

// describeSequentialPartitionTick renders one tick of the probe and returns
// what the turn assertion reads off it; the gate reads through the shared
// sequentialProbeReader.
func describeSequentialPartitionTick(t *testing.T, view replay.TickView) (string, sequentialProbeTick) {
	t.Helper()
	var b strings.Builder
	pt := sequentialProbeTick{tick: view.Tick, runOpen: view.Service.Status.Rollout != nil && view.Service.Status.Rollout.ActiveRun != nil}
	at := view.Now.Sub(replay.DefaultOptions().Start)
	fmt.Fprintf(&b, "tick=%d now=t+%s\n", view.Tick, at)
	reads, service := sequentialProbeReader(t, view)
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		var onOld int32
		for _, row := range ir.Status.InstanceStatuses {
			if row.RunningRevision != ir.Status.UpdateRevision {
				onOld++
			}
		}
		partition := irprojector.IRPartition(ir)
		caughtUp := ir.Status.ObservedGeneration == ir.Generation
		fmt.Fprintf(&b, "tick=%d %s replica current=%s update=%s replicas=%d updated=%d onOld=%d partition=%d statusCaughtUp=%v\n", view.Tick, c,
			query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision), query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision),
			ir.Status.Replicas, ir.Status.UpdatedReplicas, onOld, partition, caughtUp)
		target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
		allowed, gate, reason := coordination.EvaluateUpdateGate(context.Background(), reads, service, c,
			ir.Status.CurrentRevision, target, nil, coordination.GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, 0)
		answer := "allow"
		if !allowed {
			answer = "deny gate=" + string(gate)
		}
		fmt.Fprintf(&b, "tick=%d gate %s recreate-start %s reason=%q\n", view.Tick, c, answer, reason)
		switch c {
		case v1beta1.EngineComponent:
			pt.enginePartition, pt.engineCaughtUp, pt.enginesOnOld = partition, caughtUp, onOld
		case v1beta1.DecoderComponent:
			pt.decoderAllowed, pt.decoderGate, pt.decoderReason = allowed, gate, reason
			pt.decoderConverged = ir.Status.CurrentRevision == ir.Status.UpdateRevision
		}
	}
	fmt.Fprintf(&b, "tick=%d group %s\n", view.Tick, groupSummary(view.Service))
	return b.String(), pt
}
