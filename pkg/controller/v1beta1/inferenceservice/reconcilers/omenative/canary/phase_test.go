package canary

import (
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/tools/record"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// A stopped group holds its instances until the operator resumes or rolls it back.

// The fixtures, events and readers of the cases about a stop on the
// reference prefill/decode shape: 24 engines beside 8 decoders under a
// 10/30/60/100 canary. A unit that stops Failed holds the roll where it
// stands: the partition projected for each member is its whole count, so no
// further Instance moves to the stopped revision, and the split stays as the
// stop left it. A rollback, a resume or a new revision ends the hold.

func init() {
	for id, reader := range map[string]func(t *testing.T, isvc *v1beta1.InferenceService){
		"canary/Staging[final,pd24]/readyTimeout": stopHoldsTheRollUnderTheHeldSplit,
		"canary/Draining[A,pd24]/sample[stalled]": stopReturnsTheSplitToStableBothMembers,
		"canary/Failed[pd24]/resync":              stopHoldsTheRollUnderTheHeldSplit,
		"canary/Failed[pd24]/stableGone":          stopHoldsTheRollUnderTheHeldSplit,
		"canary/Failed[pd24]/stableGone[last]":    stopHoldsTheRollWithTheUnitOnTheCanaryRevision,
		"canary/Failed[pd24]/replicasUp":          stopHoldsTheScaledEngineWhole,
		"canary/Failed[pd24]/resume":              resumeContinuesAtTheFinalStep,
		"canary/Failed[pd24]/rollback":            rollbackReleasesThePartition,
	} {
		cellAlso[id] = reader
	}
}

// rollHeldWhole reads the stop's hold: each member's partition is its whole
// count, so no further Instance of either moves to the stopped revision.
func rollHeldWhole(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectProjectedPartition(t, isvc, v1beta1.EngineComponent, pd24Engines, pd24Engines)
	expectProjectedPartition(t, isvc, v1beta1.DecoderComponent, pd24Decoders, pd24Decoders)
}

// splitStandsAtSixtyBothMembers reads the step before's split standing on
// both members: 60 to the canary revision, 40 to the stable one.
func splitStandsAtSixtyBothMembers(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	splitOnBothMembers(60)(t, isvc)
}

func stopHoldsTheRollUnderTheHeldSplit(t *testing.T, isvc *v1beta1.InferenceService) {
	rollHeldWhole(t, isvc)
	splitStandsAtSixtyBothMembers(t, isvc)
}

// stopHoldsTheRollWithTheUnitOnTheCanaryRevision reads the stop holding
// the roll whole while both members' traffic rests on the canary revision:
// the unit has one stable side, so the engine's stable pods all lost move
// the decoder's share with the engine's.
func stopHoldsTheRollWithTheUnitOnTheCanaryRevision(t *testing.T, isvc *v1beta1.InferenceService) {
	rollHeldWhole(t, isvc)
	unitAllOnCanary(t, isvc)
}

// stopReturnsTheSplitToStableBothMembers reads a stop from the drain: the
// cutover's split is handed back to the one stable Instance each member
// kept, so the stable revision carries everything again.
func stopReturnsTheSplitToStableBothMembers(t *testing.T, isvc *v1beta1.InferenceService) {
	rollHeldWhole(t, isvc)
	splitRestsOnStable(t, isvc)
}

// stopHoldsTheScaledEngineWhole reads the hold re-sized to the new count: the
// engine scaled to 26 is held at 26, the decoder at 8.
func stopHoldsTheScaledEngineWhole(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectProjectedPartition(t, isvc, v1beta1.EngineComponent, 26, 26)
	expectProjectedPartition(t, isvc, v1beta1.DecoderComponent, pd24Decoders, pd24Decoders)
	splitStandsAtSixtyBothMembers(t, isvc)
}

// resumeContinuesAtTheFinalStep reads the hold ended by a resume: the record
// continues at the final step, the step the stop interrupted, whose
// partition releases every Instance but the one held per member, and the
// split stands as the stop left it until the step writes its own.
func resumeContinuesAtTheFinalStep(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectProjectedPartition(t, isvc, v1beta1.EngineComponent, pd24Engines, 1)
	expectProjectedPartition(t, isvc, v1beta1.DecoderComponent, pd24Decoders, 1)
	splitStandsAtSixtyBothMembers(t, isvc)
}

// rollbackReleasesThePartition reads the hold ended by a rollback: the revert
// is driven by the replica's rollback target, so the partition is 0.
func rollbackReleasesThePartition(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectProjectedPartition(t, isvc, v1beta1.EngineComponent, pd24Engines, 0)
	expectProjectedPartition(t, isvc, v1beta1.DecoderComponent, pd24Decoders, 0)
}

// A stop is reported once, on the pass that records it, and the message
// says how far each member's roll had come and what ends the hold.
func TestParkFailed_ReportsTheHeldRollOnce(t *testing.T) {
	isvc, in := fixtureStagingFinalPD24(t)
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec
	evReadyTimeout(isvc, &in)
	mustReconcile(t, isvc, in)
	var held []string
	for len(rec.Events) > 0 {
		if ev := <-rec.Events; strings.Contains(ev, EventReasonCanaryRollHeld) {
			held = append(held, ev)
		}
	}
	if len(held) != 1 {
		t.Fatalf("the stop must be reported once, got %v", held)
	}
	for _, want := range []string{
		"engine canary stopped at step 3 (CapacityTimeout)",
		"the roll is held where it stands",
		"engine 18 of 24 Instances on revision new, decoder 6 of 8 Instances on revision decnew",
		"the traffic split stays as written",
		constants.RolloutRollbackAnnotation, constants.RolloutResumeAnnotation,
	} {
		if !strings.Contains(held[0], want) {
			t.Errorf("the report must say %q, got %q", want, held[0])
		}
	}
	in.Now = in.Now.Add(time.Minute)
	mustReconcile(t, isvc, in)
	for len(rec.Events) > 0 {
		if ev := <-rec.Events; strings.Contains(ev, EventReasonCanaryRollHeld) {
			t.Fatalf("a stopped unit reports nothing again, got %q", ev)
		}
	}
}
