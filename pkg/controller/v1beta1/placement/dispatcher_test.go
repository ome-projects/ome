package placement

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
)

const testUID types.UID = "uid-disp"

func TestDispatcherFor_DefaultsToAllAtOnce(t *testing.T) {
	// Empty and unrecognized modes both degrade to all-at-once (graceful
	// fallback: absent/bad config preserves the historical fleet-wide fan-out).
	for _, mode := range []DispatcherMode{"", "bogus", DispatcherModeAllAtOnce} {
		d := dispatcherFor(mode, 0, 0)
		_, isAllAtOnce := d.(allAtOnceDispatcher)
		assert.True(t, isAllAtOnce, "mode %q should resolve to all-at-once", mode)
	}
}

func TestDispatcherFor_IncrementalSelected(t *testing.T) {
	d := dispatcherFor(DispatcherModeIncremental, 2, time.Minute)
	_, isIncremental := d.(*incrementalDispatcher)
	assert.True(t, isIncremental, "Incremental mode should resolve to the incremental dispatcher")
}

func TestAllAtOnce_NominatesEverythingNoHold(t *testing.T) {
	d := allAtOnceDispatcher{}
	cands := []string{"a", "b", "c"}
	got, hold := d.Nominate(testUID, cands, time.Now())
	assert.Equal(t, cands, got, "all-at-once nominates the whole candidate set")
	assert.Zero(t, hold, "all-at-once never asks the caller to wait")
}

func TestAllAtOnce_EmptyCandidates(t *testing.T) {
	d := allAtOnceDispatcher{}
	got, hold := d.Nominate(testUID, nil, time.Now())
	assert.Empty(t, got)
	assert.Zero(t, hold)
}

func TestIncremental_FirstBatchAndHold(t *testing.T) {
	d := newIncrementalDispatcher(2, time.Minute)
	now := time.Now()
	cands := []string{"a", "b", "c", "d", "e"}

	got, hold := d.Nominate(testUID, cands, now)
	assert.Equal(t, []string{"a", "b"}, got, "first round nominates the leading step-size batch")
	assert.Equal(t, time.Minute, hold, "first round holds for the full round timeout")
}

func TestIncremental_HoldsWithinRoundThenWidens(t *testing.T) {
	d := newIncrementalDispatcher(2, time.Minute)
	start := time.Now()
	cands := []string{"a", "b", "c", "d", "e"}

	// Round 1: first batch.
	got, _ := d.Nominate(testUID, cands, start)
	assert.Equal(t, []string{"a", "b"}, got)

	// Still within the round: same set, shrinking hold, no widening.
	got, hold := d.Nominate(testUID, cands, start.Add(30*time.Second))
	assert.Equal(t, []string{"a", "b"}, got, "within the round the nominated set does not grow")
	assert.Equal(t, 30*time.Second, hold, "hold reports the remaining round time")

	// Round elapsed: next batch is appended and the clock restarts.
	got, hold = d.Nominate(testUID, cands, start.Add(time.Minute+time.Second))
	assert.Equal(t, []string{"a", "b", "c", "d"}, got, "after the round elapses the next batch is added")
	assert.Equal(t, time.Minute, hold, "a fresh round holds for the full timeout again")
}

func TestIncremental_WalksToExhaustionThenNoHold(t *testing.T) {
	d := newIncrementalDispatcher(2, time.Minute)
	tm := time.Now()
	cands := []string{"a", "b", "c", "d", "e"}
	advance := func() ([]string, time.Duration) {
		tm = tm.Add(time.Minute + time.Second)
		return d.Nominate(testUID, cands, tm)
	}

	got, _ := d.Nominate(testUID, cands, tm) // a,b
	assert.Equal(t, []string{"a", "b"}, got)
	got, _ = advance() // a,b,c,d
	assert.Equal(t, []string{"a", "b", "c", "d"}, got)

	// Final partial batch (only "e" left): set becomes full, so no further hold.
	got, hold := advance()
	assert.Equal(t, []string{"a", "b", "c", "d", "e"}, got, "the trailing partial batch completes the set")
	assert.Zero(t, hold, "a full nominated set imposes no further wait")

	// Subsequent passes keep returning the full set with no hold (nothing to widen).
	got, hold = advance()
	assert.Equal(t, []string{"a", "b", "c", "d", "e"}, got)
	assert.Zero(t, hold)
}

func TestIncremental_StepSizeCoveringAllInOneRound(t *testing.T) {
	// A step size >= the candidate count nominates everything in the first round
	// and imposes no hold (already full).
	d := newIncrementalDispatcher(10, time.Minute)
	cands := []string{"a", "b", "c"}
	got, hold := d.Nominate(testUID, cands, time.Now())
	assert.Equal(t, cands, got)
	assert.Zero(t, hold, "a first batch that already covers every candidate imposes no hold")
}

func TestIncremental_NonPositiveStepAdvancesByOne(t *testing.T) {
	// A misconfigured non-positive step must still make forward progress: one
	// candidate per round, not a wedged empty walk.
	d := newIncrementalDispatcher(0, time.Minute)
	start := time.Now()
	cands := []string{"a", "b", "c"}

	got, _ := d.Nominate(testUID, cands, start)
	assert.Equal(t, []string{"a"}, got, "non-positive step nominates one candidate")

	got, _ = d.Nominate(testUID, cands, start.Add(time.Minute+time.Second))
	assert.Equal(t, []string{"a", "b"}, got, "and advances by one each round")
}

func TestIncremental_NonPositiveRoundTimeoutAdvancesEveryPass(t *testing.T) {
	// With no enforced dwell, each pass may add the next batch immediately.
	d := newIncrementalDispatcher(1, 0)
	now := time.Now()
	cands := []string{"a", "b", "c"}

	got, hold := d.Nominate(testUID, cands, now)
	assert.Equal(t, []string{"a"}, got)
	assert.Zero(t, hold, "a non-positive round timeout imposes no hold")

	got, _ = d.Nominate(testUID, cands, now)
	assert.Equal(t, []string{"a", "b"}, got, "the next pass advances without waiting")
}

func TestIncremental_DroppedCandidateLeavesNominatedSet(t *testing.T) {
	d := newIncrementalDispatcher(2, time.Minute)
	start := time.Now()

	// Round 1 nominates a,b.
	got, _ := d.Nominate(testUID, []string{"a", "b", "c", "d"}, start)
	assert.Equal(t, []string{"a", "b"}, got)

	// "a" leaves the fleet. It must not stay nominated; the retained set keeps
	// only surviving candidates (here "b"), in order.
	got, hold := d.Nominate(testUID, []string{"b", "c", "d"}, start.Add(30*time.Second))
	assert.Equal(t, []string{"b"}, got, "a departed cluster is dropped from the retained set")
	assert.Equal(t, 30*time.Second, hold, "the round clock is unaffected by the membership change")
}

func TestIncremental_AllNomineesLeaveRestartsWalk(t *testing.T) {
	d := newIncrementalDispatcher(2, time.Minute)
	start := time.Now()

	got, _ := d.Nominate(testUID, []string{"a", "b", "c", "d"}, start)
	assert.Equal(t, []string{"a", "b"}, got)

	// Both nominees leave; the retained set empties, so the walk restarts from the
	// leading batch of the new candidate set and the round clock resets.
	got, hold := d.Nominate(testUID, []string{"c", "d", "e"}, start.Add(30*time.Second))
	assert.Equal(t, []string{"c", "d"}, got, "an emptied retained set restarts the walk from the new leading batch")
	assert.Equal(t, time.Minute, hold, "the restarted walk starts a fresh round")
}

func TestIncremental_EmptyCandidatesClearsRound(t *testing.T) {
	d := newIncrementalDispatcher(2, time.Minute)
	start := time.Now()

	got, _ := d.Nominate(testUID, []string{"a", "b", "c"}, start)
	assert.Equal(t, []string{"a", "b"}, got)

	// Candidate set drains to empty (no Ready cluster matches now).
	got, hold := d.Nominate(testUID, nil, start.Add(time.Second))
	assert.Empty(t, got)
	assert.Zero(t, hold)

	// When candidates reappear the walk starts fresh (the stale round was cleared),
	// not mid-stream past an elapsed clock.
	got, hold = d.Nominate(testUID, []string{"a", "b", "c"}, start.Add(2*time.Second))
	assert.Equal(t, []string{"a", "b"}, got, "a re-matched ISVC restarts from the first batch")
	assert.Equal(t, time.Minute, hold)
}

func TestIncremental_ForgetResetsWalk(t *testing.T) {
	d := newIncrementalDispatcher(2, time.Minute)
	start := time.Now()
	cands := []string{"a", "b", "c", "d"}

	got, _ := d.Nominate(testUID, cands, start)
	assert.Equal(t, []string{"a", "b"}, got)

	d.forget(testUID)

	// After forgetting, the next pass starts a fresh walk from the first batch.
	got, hold := d.Nominate(testUID, cands, start.Add(30*time.Second))
	assert.Equal(t, []string{"a", "b"}, got, "forget drops round state so the walk restarts")
	assert.Equal(t, time.Minute, hold)
}

func TestIncremental_PerISVCIsolation(t *testing.T) {
	// Two ISVCs walk independently; advancing one must not move the other.
	d := newIncrementalDispatcher(1, time.Minute)
	start := time.Now()
	const uidA types.UID = "uid-a"
	const uidB types.UID = "uid-b"
	cands := []string{"x", "y", "z"}

	gotA, _ := d.Nominate(uidA, cands, start)
	assert.Equal(t, []string{"x"}, gotA)

	// Advance A only.
	gotA, _ = d.Nominate(uidA, cands, start.Add(time.Minute+time.Second))
	assert.Equal(t, []string{"x", "y"}, gotA)

	// B is still on its first batch — A's progress did not leak across.
	gotB, _ := d.Nominate(uidB, cands, start.Add(time.Minute+time.Second))
	assert.Equal(t, []string{"x"}, gotB, "each ISVC's walk is isolated by UID")
}

func TestIncremental_ReturnedSlicesAreCopies(t *testing.T) {
	// Mutating a returned slice must not corrupt the dispatcher's retained set.
	d := newIncrementalDispatcher(3, time.Minute)
	cands := []string{"a", "b", "c", "d"}
	got, _ := d.Nominate(testUID, cands, time.Now())
	wantFirst := []string{"a", "b", "c"}
	assert.Equal(t, wantFirst, got)

	got[0] = "MUTATED"
	got2, _ := d.Nominate(testUID, cands, time.Now())
	assert.Equal(t, wantFirst, got2, "a caller mutating the returned slice must not affect retained state")
}

type nominationPass struct {
	rule       string
	service    types.UID
	elapsed    time.Duration
	candidates []string
	want       []string
	hold       time.Duration
}

// Run every call so a selected subtest sees the earlier nominations and the caller's edits to both slices.
func checkNominationPasses(t *testing.T, step int, timeout time.Duration, passes []nominationPass) {
	t.Helper()
	dispatcher := newIncrementalDispatcher(step, timeout)
	for _, pass := range passes {
		candidates := slices.Clone(pass.candidates)
		nominated, hold := dispatcher.Nominate(pass.service, candidates, time.Time{}.Add(pass.elapsed))
		result := slices.Clone(nominated)
		inputAfterCall := slices.Clone(candidates)
		clear(nominated)
		t.Run(pass.rule, func(t *testing.T) {
			require.Equal(t, pass.want, result)
			require.Equal(t, pass.hold, hold)
			require.Equal(t, pass.candidates, inputAfterCall)
			require.Equal(t, pass.candidates, candidates)
		})
		clear(candidates)
	}
}

func TestNominationClearsOnlyTheServiceWithNoCandidates(t *testing.T) {
	members := []string{"a", "b", "c"}
	const timeout = 10 * time.Second
	checkNominationPasses(t, 1, timeout, []nominationPass{
		{"nil candidates return nil", "", 0, nil, nil, 0},
		{"an empty service key can start a round", "", 0, members, members[:1], timeout},
		{"another service starts independently", testUID, 0, members, members[:1], timeout},
		{"an empty list clears the round", "", 8 * time.Second, []string{}, nil, 0},
		{"the other service keeps its clock", testUID, 9 * time.Second, members, members[:1], time.Second},
		{"returning candidates start a fresh round", "", timeout, members, members[:1], timeout},
		{"the other service advances on time", testUID, timeout, members, members[:2], timeout},
	})
}

func TestNominationUsesSurvivorsUntilTheDeadline(t *testing.T) {
	original := []string{"d", "e", "f"}
	joined := []string{"a", "b", "c", "d", "e", "f"}
	remaining := []string{"b", "d", "e", "f", "g"}
	replacements := []string{"h", "i", "j"}
	const timeout = 10 * time.Second
	checkNominationPasses(t, 2, timeout, []nominationPass{
		{"start with the first two candidates", testUID, 0, original, original[:2], timeout},
		{"earlier names wait until expiry", testUID, timeout - time.Nanosecond, joined, original[:2], time.Nanosecond},
		{"at expiry take the current leading four", testUID, timeout, joined, joined[:4], timeout},
		{"keep only survivors on the same clock", testUID, timeout + time.Second, remaining, remaining[:2], timeout - time.Second},
		{"grow from the surviving count", testUID, 2 * timeout, remaining, remaining[:4], timeout},
		{"replace every nominee and restart immediately", testUID, 2*timeout + time.Second, replacements, replacements[:2], timeout},
		{"time the replacement batch from its start", testUID, 2*timeout + 2*time.Second, replacements, replacements[:2], timeout - time.Second},
	})
}

func TestNominationTimesEachNewBatch(t *testing.T) {
	members := []string{"a", "b", "c", "d", "e", "f"}
	const timeout = 10 * time.Second
	checkNominationPasses(t, 2, timeout, []nominationPass{
		{"a full first batch needs no wait", testUID, 0, members[:2], members[:2], 0},
		{"a full batch takes priority over the clock", testUID, 8 * time.Second, members[:2], members[:2], 0},
		{"an arrival uses the original clock", testUID, 9 * time.Second, members[:3], members[:2], time.Second},
		{"the last partial batch needs no wait", testUID, timeout + time.Second, members[:3], members[:3], 0},
		{"new arrivals wait ten seconds from the late batch", testUID, 2 * timeout, members, members[:3], time.Second},
		{"several elapsed rounds add only one batch", testUID, 6 * timeout, members, members[:5], timeout},
		{"an earlier time extends the wait", testUID, 6*timeout - time.Second, members, members[:5], timeout + time.Second},
		{"the last available name completes the round", testUID, 7 * timeout, members, members, 0},
		{"a complete round keeps its nominations", testUID, 8 * timeout, members, members, 0},
	})
}

func TestNominationPreservesCandidateOrderAndRepeatedNames(t *testing.T) {
	unordered := []string{"c", "c", "", "b"}
	reordered := []string{"", "b", "c", "d"}
	const timeout = 10 * time.Second
	checkNominationPasses(t, 2, timeout, []nominationPass{
		{"take the leading names as supplied", testUID, 0, unordered, unordered[:2], timeout},
		{"two retained copies cover one candidate", testUID, time.Second, []string{"c"}, unordered[:2], 0},
		{"keep repeated names while waiting", testUID, 2 * time.Second, reordered, unordered[:2], 8 * time.Second},
		{"an empty name occupies a batch position", testUID, timeout, reordered, reordered, 0},
		{"retained names keep their earlier order", testUID, timeout + time.Second, []string{"d", "c", "b", ""}, reordered, 0},
	})
}

func TestNominationWithNonPositiveSettings(t *testing.T) {
	members := []string{"a", "b", "c"}
	checkNominationPasses(t, 0, 0, []nominationPass{
		{"zero step nominates one", testUID, 0, members, members[:1], 0},
		{"zero timeout advances on the same call time", testUID, 0, members, members[:2], 0},
	})
	checkNominationPasses(t, -2, -time.Second, []nominationPass{
		{"a partial first batch returns the negative timeout", testUID, 0, members, members[:1], -time.Second},
		{"a partial next batch returns the negative timeout", testUID, 0, members, members[:2], -time.Second},
		{"a full batch returns zero", testUID, 0, members, members, 0},
	})
}
