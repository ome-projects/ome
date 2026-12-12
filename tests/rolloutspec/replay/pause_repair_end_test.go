// The gen-pause-repair family's probe: a pause placed around the repair of
// a crashing Instance at each of its moments, with and without a fix pushed
// while paused, held by the Instance lane.

package replay_test

import (
	"context"
	"regexp"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// pauseRepairWalk is one walk of a pause placed around the repair of a
// crashing Instance: whether the pause holds repairs too, when it lands
// against the repair (before it opens, while it runs, after it closed),
// whether a fix is pushed while paused, and the index whose pod crashes.
type pauseRepairWalk struct {
	name   string
	held   bool
	moment string
	pushed bool
	broken int32
}

// repairsWhilePaused says whether the walk's repair runs under its pause: a
// plain pause lets a repair open and finish, a pause that holds repairs
// too only lets one already open finish.
func (w pauseRepairWalk) repairsWhilePaused() bool {
	return (!w.held && w.moment != "after") || (w.held && w.moment == "during")
}

// repairsAfterUnpause says whether the crash waits for the unpause: a pause
// that holds repairs too, placed before the repair opens, leaves the crash
// to the unpause, unless a fix pushed while paused lets the roll replace
// the broken Instance instead.
func (w pauseRepairWalk) repairsAfterUnpause() bool {
	return w.held && w.moment == "before" && !w.pushed
}

// pauseRepairWalks are the walks: four single-pod Instances and two gangs
// of a leader and a worker, the highest index crashing at start or after
// it loaded, under restart policy None or RecreateInstanceOnPodRestart,
// paused plainly or with repairs held, before the repair opens, while it
// runs or after it closed, with and without a fix pushed while paused.
var pauseRepairWalks = []pauseRepairWalk{
	{"four-instances-highest-instance-crashing-at-start-paused-before-the-repair-opens-under-restart-policy-none", false, "before", false, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-none", false, "before", true, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-none", true, "before", false, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-none", true, "before", true, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-while-the-repair-runs-under-restart-policy-none", false, "during", false, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-none", false, "during", true, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-none", true, "during", false, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-none", true, "during", true, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-after-the-repair-under-restart-policy-none", false, "after", false, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-none", false, "after", true, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-before-the-repair-opens-under-restart-policy-recreate-instance", false, "before", false, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "before", true, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-recreate-instance", true, "before", false, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", true, "before", true, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-while-the-repair-runs-under-restart-policy-recreate-instance", false, "during", false, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "during", true, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-recreate-instance", true, "during", false, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", true, "during", true, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-after-the-repair-under-restart-policy-recreate-instance", false, "after", false, 3},
	{"four-instances-highest-instance-crashing-at-start-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "after", true, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-before-the-repair-opens-under-restart-policy-recreate-instance", false, "before", false, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "before", true, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-recreate-instance", true, "before", false, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", true, "before", true, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-while-the-repair-runs-under-restart-policy-recreate-instance", false, "during", false, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "during", true, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-recreate-instance", true, "during", false, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", true, "during", true, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-after-the-repair-under-restart-policy-recreate-instance", false, "after", false, 3},
	{"four-instances-highest-instance-crashing-after-load-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "after", true, 3},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-before-the-repair-opens-under-restart-policy-none", false, "before", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-none", false, "before", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-none", true, "before", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-none", true, "before", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-while-the-repair-runs-under-restart-policy-none", false, "during", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-none", false, "during", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-none", true, "during", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-none", true, "during", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-after-the-repair-under-restart-policy-none", false, "after", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-none", false, "after", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-before-the-repair-opens-under-restart-policy-recreate-instance", false, "before", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "before", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-recreate-instance", true, "before", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", true, "before", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-while-the-repair-runs-under-restart-policy-recreate-instance", false, "during", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "during", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-recreate-instance", true, "during", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", true, "during", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-after-the-repair-under-restart-policy-recreate-instance", false, "after", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-at-start-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "after", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-before-the-repair-opens-under-restart-policy-recreate-instance", false, "before", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "before", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-with-repairs-held-before-the-repair-opens-under-restart-policy-recreate-instance", true, "before", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-with-repairs-held-before-the-repair-opens-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", true, "before", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-while-the-repair-runs-under-restart-policy-recreate-instance", false, "during", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "during", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-with-repairs-held-while-the-repair-runs-under-restart-policy-recreate-instance", true, "during", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-with-repairs-held-while-the-repair-runs-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", true, "during", true, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-after-the-repair-under-restart-policy-recreate-instance", false, "after", false, 1},
	{"two-gangs-highest-gangs-leader-crashing-after-load-paused-after-the-repair-the-fix-pushed-while-paused-under-restart-policy-recreate-instance", false, "after", true, 1},
}

var (
	// repairOpenedLine is the trace line of a repair opening on an Instance.
	repairOpenedLine = regexp.MustCompile(`(?m)^tick=(\d+) event Warning RestartTriggered .*?instance=(\d+)`)
	// rollStepLine is the trace line of a roll step opening on an Instance.
	rollStepLine = regexp.MustCompile(`(?m)^tick=(\d+) event Normal (?:RecreateUpdateStarted|InPlaceUpdateStarted) .*?instance=(\d+)`)
)

// TestPauseAroundARepairEndsSettled runs each walk through the roll's end
// check, so every Instance ends Ready and serving on the last image the
// spec named, and then with the observer on, reading the paused window:
// the only pods the engine creates while paused rebuild the broken
// Instance on the image it ran; a repair opens while paused only under a
// plain pause placed before it, and after the unpause only under a pause
// with repairs held placed before it with no fix pushed; a fix pushed
// under that pause makes the roll take the broken Instance first; and the
// pods the broken Instance crashed with are gone at the end.
func TestPauseAroundARepairEndsSettled(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, walk := range pauseRepairWalks {
		scenario, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s not found", walk.name)
		}
		t.Run(walk.name, func(t *testing.T) {
			t.Parallel()
			checkRollEnd(t, scenario)
			checkPausedWindow(t, scenario, walk)
		})
	}
}

// createdPod is one pod the engine created while paused, with the index
// the apiserver lists it under after the pass.
type createdPod struct {
	tick  int
	index int32
	pod   *corev1.Pod
}

// pausedWindowRun is what one run with the observer on leaves to read: the
// first and last ticks, the pods created while paused and the trace.
type pausedWindowRun struct {
	first, last replay.TickView
	created     []createdPod
	trace       string
}

// checkPausedWindow runs one walk with the observer on and reads what
// moved between the pause and the unpause, and what the unpause released.
func checkPausedWindow(t *testing.T, scenario *replay.Scenario, walk pauseRepairWalk) {
	t.Helper()
	paused, unpaused, held := pauseTicks(t, scenario)
	if held != walk.held {
		t.Fatalf("the scenario stages a pause with repairs held: %v, the table says %v", held, walk.held)
	}
	run := runPausedWindow(t, scenario, paused, unpaused)
	checkCreatesWhilePaused(t, walk, run, scenario, paused, unpaused)
	checkRepairsByWindow(t, walk, run.trace, paused, unpaused)
	checkRollSteps(t, walk, run.trace, unpaused)
	checkCrashedPodsGone(t, walk, run)
}

// runPausedWindow replays the walk and collects the pods the engine
// created from the pause to the tick before the unpause.
func runPausedWindow(t *testing.T, scenario *replay.Scenario, paused, unpaused int) pausedWindowRun {
	t.Helper()
	var run pausedWindowRun
	seen := false
	observe := func(view replay.TickView) {
		if !seen {
			run.first, seen = view, true
		}
		run.last = view
		if view.Tick < paused || view.Tick >= unpaused {
			return
		}
		for _, write := range view.PodWrites {
			if write.Verb == "create" {
				run.created = append(run.created, createdPod{view.Tick, indexListing(view, write.Pod.UID), write.Pod})
			}
		}
	}
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	run.trace = trace
	return run
}

// checkCreatesWhilePaused holds the pods created while paused to the
// broken Instance's rebuild on the image it ran, present exactly when the
// pause lets the repair run.
func checkCreatesWhilePaused(t *testing.T, walk pauseRepairWalk, run pausedWindowRun, scenario *replay.Scenario, paused, unpaused int) {
	t.Helper()
	if walk.repairsWhilePaused() != (len(run.created) > 0) {
		t.Errorf("paused from tick %d to %d: %d pod(s) created; a repair runs under this pause: %v", paused, unpaused, len(run.created), walk.repairsWhilePaused())
	}
	startImage, _, _ := imagesOf(scenario)
	for _, c := range run.created {
		if c.index != walk.broken {
			t.Errorf("tick %d: pod %s created while paused under index %d, want only the broken Instance %d rebuilt", c.tick, c.pod.Name, c.index, walk.broken)
		}
		for _, container := range c.pod.Spec.Containers {
			if container.Image != startImage {
				t.Errorf("tick %d: pod %s created while paused runs %q, want %q, the image the Instances started on: no roll step opens under a pause", c.tick, c.pod.Name, container.Image, startImage)
			}
		}
	}
}

// checkRepairsByWindow holds the one repair to the window the pause
// leaves it: before the pause when the pause lands on or after it, while
// paused under a plain pause placed first, after the unpause under a
// pause with repairs held placed first with nothing pushed, and nowhere
// when the fix pushed under that pause hands the broken Instance to the
// roll.
func checkRepairsByWindow(t *testing.T, walk pauseRepairWalk, trace string, paused, unpaused int) {
	t.Helper()
	before, within, after := instanceLinesByWindow(t, repairOpenedLine, trace, paused, unpaused, walk.broken)
	wantBefore, wantWithin, wantAfter := count(walk.moment != "before"), count(!walk.held && walk.moment == "before"), count(walk.repairsAfterUnpause())
	if before != wantBefore || within != wantWithin || after != wantAfter {
		t.Errorf("repairs opened before the pause %d, while paused %d, after the unpause %d; want %d, %d and %d", before, within, after, wantBefore, wantWithin, wantAfter)
	}
}

// checkRollSteps holds the roll to the unpause: no step with nothing
// pushed, the first step after the unpause with a fix pushed, and that
// step on the broken Instance when a pause with repairs held placed first
// left its crash to the roll.
func checkRollSteps(t *testing.T, walk pauseRepairWalk, trace string, unpaused int) {
	t.Helper()
	steps := rollStepLine.FindAllStringSubmatch(trace, -1)
	switch {
	case !walk.pushed && len(steps) > 0:
		t.Errorf("%d roll step(s) opened with nothing pushed: %v", len(steps), steps)
	case !walk.pushed:
	case len(steps) == 0:
		t.Errorf("no roll step opened after the unpause at tick %d with a fix pushed while paused", unpaused)
	default:
		tick, index := atoi(t, steps[0][1]), atoi(t, steps[0][2])
		if tick < unpaused {
			t.Errorf("tick %d: a roll step opened on Instance %d before the unpause at tick %d", tick, index, unpaused)
		}
		if walk.held && walk.moment == "before" && int32(index) != walk.broken {
			t.Errorf("tick %d: the first roll step took Instance %d, want the broken Instance %d, whose repair the pause held", tick, index, walk.broken)
		}
	}
}

// checkCrashedPodsGone holds the pods the broken Instance crashed with to
// be gone at the end, whichever index they stood under.
func checkCrashedPodsGone(t *testing.T, walk pauseRepairWalk, run pausedWindowRun) {
	t.Helper()
	for _, pod := range run.first.Pods[walk.broken] {
		if index := indexListing(run.last, pod.UID); index >= 0 {
			t.Errorf("tick %d: pod %s, which Instance %d crashed with, still stands under index %d", run.last.Tick, pod.Name, walk.broken, index)
		}
	}
}

// pauseTicks reads the tick the walk pauses in, the tick it unpauses in
// and whether the pause holds repairs too.
func pauseTicks(t *testing.T, scenario *replay.Scenario) (paused, unpaused int, held bool) {
	t.Helper()
	for _, tick := range scenario.Timeline {
		for _, ev := range tick.Events {
			switch ev.ID {
			case "spec.pauseTrue", "spec.pauseFreeze":
				if paused != 0 {
					t.Fatalf("tick %d: a second pause", tick.Tick)
				}
				paused, held = tick.Tick, ev.ID == "spec.pauseFreeze"
			case "spec.unpause":
				if unpaused != 0 {
					t.Fatalf("tick %d: a second unpause", tick.Tick)
				}
				unpaused = tick.Tick
			}
		}
	}
	if paused == 0 || unpaused <= paused {
		t.Fatalf("the walk pauses at tick %d and unpauses at tick %d, want one pause and a later unpause", paused, unpaused)
	}
	return paused, unpaused, held
}

// instanceLinesByWindow counts the trace lines the pattern matches before
// the pause, while paused and after the unpause, and fails on one that
// names an Instance other than the broken one.
func instanceLinesByWindow(t *testing.T, line *regexp.Regexp, trace string, paused, unpaused int, broken int32) (before, within, after int) {
	t.Helper()
	for _, m := range line.FindAllStringSubmatch(trace, -1) {
		tick, index := atoi(t, m[1]), atoi(t, m[2])
		if int32(index) != broken {
			t.Errorf("tick %d: %q names Instance %d, want the broken Instance %d", tick, m[0], index, broken)
		}
		switch {
		case tick < paused:
			before++
		case tick < unpaused:
			within++
		default:
			after++
		}
	}
	return before, within, after
}

// indexListing is the index the view lists the pod with the UID under,
// or -1 when no index lists it.
func indexListing(view replay.TickView, uid k8stypes.UID) int32 {
	for index, pods := range view.Pods {
		for _, pod := range pods {
			if pod.UID == uid {
				return index
			}
		}
	}
	return -1
}

func count(b bool) int {
	if b {
		return 1
	}
	return 0
}

func atoi(t *testing.T, s string) int {
	t.Helper()
	n, err := strconv.Atoi(s)
	if err != nil {
		t.Fatalf("%q is no number: %v", s, err)
	}
	return n
}
