package isvcreplay_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// pairingEditTick is one tick of the group-edit scenario as the assertions
// read it: the pairing probe's reading, the members the first spec group
// lists (nil with no group), the open run's identity and the closed run's
// outcome once it closes.
type pairingEditTick struct {
	pairingTick
	members []v1beta1.ComponentType
	runID   string
	lastRun v1beta1.RolloutRunOutcome
}

func pairingEditTickOf(view replay.TickView, answers []gateAnswer, drains []drainAnswer) pairingEditTick {
	pt := pairingEditTick{pairingTick: pairingTick{probeTick: probeTickOf(view, answers), drains: drains}}
	if rollout := view.Service.Status.Rollout; rollout != nil {
		if rollout.ActiveRun != nil {
			pt.runID = rollout.ActiveRun.RunID
		}
		if rollout.LastRun != nil {
			pt.lastRun = rollout.LastRun.Outcome
		}
	}
	if spec := view.Service.Spec.Rollout; spec != nil && len(spec.Groups) > 0 {
		pt.members = spec.Groups[0].Components
	}
	return pt
}

// TestPrefillDecodePairingGroupEditGateProbe replays the protocol change in
// which the operator edits the rollout group while the decode's last old
// pod is kept for the prefill Instances still on the old cohort: it records
// what the production update gate and the production drain gate answer on
// every tick, holds the record to golden/<scenario>.gates, and holds the
// answers to the rule that a group edit never ends the hold: the pod stays
// kept with the router added to the group and again with the group removed,
// the run keeps its identity through both edits, the pod is released once
// every prefill Instance serves the new cohort, and the run closes
// Completed once.
func TestPrefillDecodePairingGroupEditGateProbe(t *testing.T) {
	const name = "prefill-decode-surge-protocol-change-group-edited-keeps-the-kept-decode"
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	tc, ok := byName[name]
	if !ok {
		t.Fatalf("scenario %s is not in the corpus", name)
	}
	var out strings.Builder
	var ticks []pairingEditTick
	observe := func(view replay.TickView) {
		text, answers := describeTick(t, view, pairingSurgeShape)
		drainText, drains := describeHandOvers(t, view, pairingSurgeShape)
		out.WriteString(text + drainText)
		ticks = append(ticks, pairingEditTickOf(view, answers, drains))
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
		t.Fatalf("the probe changed the trace of %s", name)
	}
	assertGateRecord(t, name, filepath.Join("golden", name+".gates"), out.String())
	assertKeptDecodeOutlivesTheGroupEdits(t, name, ticks)
}

// assertKeptDecodeOutlivesTheGroupEdits holds the record to the pictures the
// scenario passes through: while prefill Instances still serve only the old
// cohort, the drain gate keeps old decode pod 1 under the Pairing gate,
// naming the prefill's shortfall against its pairable minimum of 5, on the
// ticks the group lists the engine and the decoder alone, on the tick the
// router has been added, and on the ticks no group is declared at all; the
// run keeps one identity through the edits; the pod is released once every
// prefill Instance serves the new cohort; the roll ends with both sides
// promoted and the run closed Completed, with no run open.
func assertKeptDecodeOutlivesTheGroupEdits(t *testing.T, name string, ticks []pairingEditTick) {
	t.Helper()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	keptAsRecorded, keptWithRouter, keptWithNoGroup, released := 0, 0, 0, 0
	runID := ""
	for _, pt := range ticks {
		if !pt.planRecorded {
			continue
		}
		if runID == "" {
			runID = pt.runID
		}
		if pt.runID != runID {
			t.Errorf("tick %d: the run must keep its identity through the edits; it read %s and now reads %s", pt.tick, runID, pt.runID)
		}
		d, ok := pt.drain(dec, 1)
		if !ok {
			continue
		}
		if d.allowed {
			if pt.started[eng] == 6 {
				released++
			} else {
				t.Errorf("tick %d: old decode pod 1 was released with %d of 6 prefill Instances started", pt.tick, pt.started[eng])
			}
			continue
		}
		if d.gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(d.reason, "engine with") || !strings.Contains(d.reason, "pairable serving Instance(s), below its") || !strings.Contains(d.reason, "of 5") {
			t.Errorf("tick %d: old decode pod 1 must be kept under the Pairing gate for the prefill Instances on the old cohort; got gate=%s reason=%q", pt.tick, d.gate, d.reason)
		}
		switch {
		case len(pt.members) == 0:
			keptWithNoGroup++
		case len(pt.members) == 3:
			keptWithRouter++
		default:
			keptAsRecorded++
		}
	}
	if keptAsRecorded == 0 || keptWithRouter == 0 || keptWithNoGroup == 0 || released == 0 {
		t.Fatalf("%s: the scenario no longer drives the pictures (kept under the recorded group %d, kept with the router added %d, kept with no group %d, released %d)", name, keptAsRecorded, keptWithRouter, keptWithNoGroup, released)
	}
	last := ticks[len(ticks)-1]
	if last.promoted[eng] != 6 || last.promoted[dec] != 2 {
		t.Fatalf("%s: the roll must end with every Instance promoted, got prefill %d of 6 and decode %d of 2", name, last.promoted[eng], last.promoted[dec])
	}
	if last.planRecorded || last.lastRun != v1beta1.RolloutRunCompleted {
		t.Fatalf("%s: the run must close Completed once and nothing must open again; got open=%v last=%q", name, last.planRecorded, last.lastRun)
	}
}
