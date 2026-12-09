// The gen-crash-once family's probe: a runner that exits exactly once, at
// rest or under a push, on the running or the pushed revision, and what the
// restart policy makes of it.

package replay_test

import (
	"context"
	"regexp"
	"testing"

	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// oneExitWalk is one walk of a runner that exits once: whether a push
// lands in the walk and how many rebuilds the restart policy records for
// the one restart.
type oneExitWalk struct {
	name    string
	pushed  bool
	repairs int
}

// oneExitWalks are the walks: four single-pod Instances, two gangs of a
// leader and a worker, and two single-pod Instances;
// the highest Instance's runner exits once at its first start or after it
// was Ready, at rest or as a push lands, and the first pod a push brings
// up exits once before or after its first Ready, under both policies and
// under the surge and the drain-first strategies.
var oneExitWalks = []oneExitWalk{
	{"four-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-none", false, 0},
	{"four-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-recreate-instance", false, 0},
	{"four-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-none", false, 0},
	{"four-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-recreate-instance", false, 1},
	{"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-none", true, 0},
	{"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-recreate-instance", true, 0},
	{"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-none", true, 0},
	{"four-instances-highest-instance-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-recreate-instance", true, 0},
	{"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-none", true, 0},
	{"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-recreate-instance", true, 0},
	{"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-none", true, 0},
	{"four-instances-highest-instance-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-recreate-instance", true, 0},
	{"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-none", true, 0},
	{"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-recreate-instance", true, 0},
	{"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-none", true, 0},
	{"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-recreate-instance", true, 0},
	{"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-none", true, 0},
	{"four-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-recreate-instance", true, 0},
	{"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-none", true, 0},
	{"four-instances-pushed-by-recreate-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-recreate-instance", true, 1},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-under-restart-policy-none", false, 0},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-under-restart-policy-recreate-instance", false, 0},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-under-restart-policy-none", false, 0},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-under-restart-policy-recreate-instance", false, 1},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-none", true, 0},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-surge-one-at-a-time-under-restart-policy-recreate-instance", true, 0},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-none", true, 0},
	{"two-gangs-highest-gangs-leader-runner-exits-once-at-first-start-then-pushed-by-recreate-one-at-a-time-under-restart-policy-recreate-instance", true, 0},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-none", true, 0},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-surge-one-at-a-time-under-restart-policy-recreate-instance", true, 0},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-none", true, 0},
	{"two-gangs-highest-gangs-leader-runner-exits-once-after-ready-as-the-push-lands-by-recreate-one-at-a-time-under-restart-policy-recreate-instance", true, 0},
	{"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-none", true, 0},
	{"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-recreate-instance", true, 0},
	{"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-none", true, 0},
	{"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-at-start-under-restart-policy-recreate-instance", true, 0},
	{"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-none", true, 0},
	{"two-gangs-pushed-by-surge-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-recreate-instance", true, 0},
	{"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-none", true, 0},
	{"two-gangs-pushed-by-recreate-one-at-a-time-the-first-new-gangs-leader-runner-exits-once-after-ready-under-restart-policy-recreate-instance", true, 1},
	{"two-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-none", false, 0},
	{"two-instances-highest-instance-runner-exits-once-at-first-start-under-restart-policy-recreate-instance", false, 0},
	{"two-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-none", false, 0},
	{"two-instances-highest-instance-runner-exits-once-after-ready-under-restart-policy-recreate-instance", false, 1},
	{"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-none", true, 0},
	{"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-at-start-under-restart-policy-recreate-instance", true, 0},
	{"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-none", true, 0},
	{"two-instances-pushed-by-surge-one-at-a-time-the-first-new-pod-runner-exits-once-after-ready-under-restart-policy-recreate-instance", true, 0},
}

var (
	// oneExitStaged is the trace line of the walk's one staged restart.
	oneExitStaged = regexp.MustCompile(`(?m)^tick=\d+ apply pod\.containerRestart `)
	// repairOpened is the trace line of a repair opening on an Instance.
	repairOpened = regexp.MustCompile(`(?m)^tick=\d+ event Warning RestartTriggered `)
	// escalated is a trace line that says the one restart was escalated:
	// the row failed, or a repair or a retry was held.
	escalated = regexp.MustCompile(`(?m)^tick=\d+ event Warning (InstanceFailed|RepairHeld|RetryHeld) `)
)

// TestARunnerThatExitsOnceIsAbsorbedOrRebuiltOnce runs each walk through
// the roll's end check, so every Instance ends Ready and serving on the
// last image the spec named, then reads the trace: the one restart the
// walk stages, the rebuilds the policy records for it (none under None, none
// for a restart before the pod's first Ready, none on a pod the roll owns,
// one for a settled pod that restarted after Ready) and nothing escalated;
// and at rest with no rebuild, the pod keeps its identity.
func TestARunnerThatExitsOnceIsAbsorbedOrRebuiltOnce(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, walk := range oneExitWalks {
		scenario, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s not found", walk.name)
		}
		t.Run(walk.name, func(t *testing.T) {
			t.Parallel()
			checkRollEnd(t, scenario)
			checkOneExit(t, scenario, walk)
		})
	}
}

// checkOneExit replays the walk with the observer on and reads the trace
// and the pods of the first and last ticks.
func checkOneExit(t *testing.T, scenario *replay.Scenario, walk oneExitWalk) {
	t.Helper()
	var first, last replay.TickView
	seen := false
	observe := func(view replay.TickView) {
		if !seen {
			first, seen = view, true
		}
		last = view
	}
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	if n := len(oneExitStaged.FindAllString(trace, -1)); n != 1 {
		t.Errorf("%d runner restarts staged, want exactly one", n)
	}
	if n := len(repairOpened.FindAllString(trace, -1)); n != walk.repairs {
		t.Errorf("%d repair(s) opened for the one restart, want %d", n, walk.repairs)
	}
	if lines := escalated.FindAllString(trace, -1); len(lines) > 0 {
		t.Errorf("the one restart was escalated: %v", lines)
	}
	if walk.pushed || walk.repairs > 0 {
		return
	}
	checkPodsKeepTheirIdentity(t, first, last)
}

// checkPodsKeepTheirIdentity holds every pod of the first tick to stand,
// under the same UID, at the last: at rest with no rebuild the kubelet's
// restart is the only change.
func checkPodsKeepTheirIdentity(t *testing.T, first, last replay.TickView) {
	t.Helper()
	standing := map[k8stypes.UID]bool{}
	for _, pods := range last.Pods {
		for _, pod := range pods {
			standing[pod.UID] = true
		}
	}
	for index, pods := range first.Pods {
		for _, pod := range pods {
			if !standing[pod.UID] {
				t.Errorf("pod %s of Instance %d, which stood at the start, is gone at the end: nothing rebuilds a pod whose runner the kubelet restarted", pod.Name, index)
			}
		}
	}
}
