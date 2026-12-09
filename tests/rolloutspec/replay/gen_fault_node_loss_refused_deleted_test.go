package replay_test

import (
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// The refusal walks of the gen-fault-node-loss family: each stages the
// kubelet's Failed report on a pod the node refuses to run.
var genFaultNodeLossRefusedWalks = []string{
	"gen-fault-node-loss-four-singles-in-place-rebuilt-whole-newest-new-pod-refused-node-affinity-at-first-new-pod",
	"gen-fault-node-loss-four-singles-in-place-rebuilt-whole-newest-new-pod-refused-node-affinity-at-last-instance",
	"gen-fault-node-loss-four-singles-recreate-rebuilt-whole-serving-pod-refused-out-of-cpu-as-first-old-pod-leaves",
	"gen-fault-node-loss-four-singles-recreate-restart-none-newest-new-pod-refused-out-of-cpu-at-first-new-pod",
	"gen-fault-node-loss-four-singles-recreate-restart-none-newest-new-pod-refused-out-of-cpu-at-last-instance",
	"gen-fault-node-loss-two-gangs-in-place-rebuilt-whole-serving-pod-refused-unexpected-admission-error-as-first-old-pod-leaves",
	"gen-fault-node-loss-two-gangs-in-place-restart-none-newest-new-pod-refused-unexpected-admission-error-at-first-new-pod",
	"gen-fault-node-loss-two-gangs-in-place-restart-none-newest-new-pod-refused-unexpected-admission-error-at-last-instance",
	"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-newest-new-pod-refused-node-affinity-at-first-new-pod",
	"gen-fault-node-loss-two-gangs-recreate-rebuilt-whole-newest-new-pod-refused-node-affinity-at-last-instance",
	"gen-fault-node-loss-two-gangs-recreate-restart-none-serving-pod-refused-node-affinity-as-first-old-pod-leaves",
}

var (
	refusedPodReport = regexp.MustCompile(`^tick=(\d+) apply pod\.(?:refusalStatus|admissionRejected)\[[^\]]+\] pod=(\S+)`)
	enginePodDelete  = regexp.MustCompile(`^tick=(\d+) pod delete name=(\S+)`)
	stagedPodRemoved = regexp.MustCompile(`^tick=(\d+) apply pod\.deleted\[source\] pod=(\S+)`)
)

// A refused pod holds its name until OME deletes it. The walk may report
// its removal from the cluster only after OME issues that delete.
func TestGenFaultNodeLossRefusedPodsAreDeletedByTheEngine(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, name := range genFaultNodeLossRefusedWalks {
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			checkRefusedPodDeletedByEngine(t, runScenario(t, tc.scenario))
		})
	}
}

// checkRefusedPodDeletedByEngine reads one trace: every pod the walk
// refuses is deleted by the engine after the refusal and before any
// staged removal of it names the pod.
func checkRefusedPodDeletedByEngine(t *testing.T, trace string) {
	t.Helper()
	refused, deleted, removed := timedPods(trace)
	if len(refused) == 0 {
		t.Fatalf("the walk stages no refused pod")
	}
	for pod, struck := range refused {
		own := -1
		for _, at := range deleted[pod] {
			if at >= struck && (own == -1 || at < own) {
				own = at
			}
		}
		if own == -1 {
			t.Errorf("pod %s refused at tick %d is never deleted by the engine", pod, struck)
			continue
		}
		for _, at := range removed[pod] {
			if at >= struck && at <= own {
				t.Errorf("pod %s refused at tick %d is removed by the walk at tick %d before the engine deletes it at tick %d",
					pod, struck, at, own)
			}
		}
	}
}

// timedPods reads the trace's refusal reports, engine deletes and staged
// removals into pod name to ticks.
func timedPods(trace string) (refused map[string]int, deleted, removed map[string][]int) {
	refused, deleted, removed = map[string]int{}, map[string][]int{}, map[string][]int{}
	for _, line := range strings.Split(trace, "\n") {
		if m := refusedPodReport.FindStringSubmatch(line); m != nil {
			tick, _ := strconv.Atoi(m[1])
			refused[m[2]] = tick
		}
		if m := enginePodDelete.FindStringSubmatch(line); m != nil {
			tick, _ := strconv.Atoi(m[1])
			deleted[m[2]] = append(deleted[m[2]], tick)
		}
		if m := stagedPodRemoved.FindStringSubmatch(line); m != nil {
			tick, _ := strconv.Atoi(m[1])
			removed[m[2]] = append(removed[m[2]], tick)
		}
	}
	return refused, deleted, removed
}
