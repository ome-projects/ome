package replay_test

import (
	"context"
	"os"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A corpus count of this lane keeps its findings in a list file, which
// rolloutspec.FindingsList reads and states the contract of. This file
// ties a list to the lane's walks and replays a walk for a control.

// findingsList is the list file of one count.
type findingsList = rolloutspec.FindingsList

// walkNames are the lane's walks in order.
func walkNames(t *testing.T) []string {
	t.Helper()
	scenarios := loadScenarios(t)
	names := make([]string, 0, len(scenarios))
	for _, tc := range scenarios {
		names = append(names, tc.name)
	}
	return names
}

// walksAsked are the walks on which a count put its question, as put says
// of a walk's replay. A walk that gave the question nothing to read is not
// among them, and neither is a walk whose replay failed.
func walksAsked(put func(r *observedReplay) bool) []string {
	var out []string
	for i, r := range replayedCorpus(func(string, ...any) {}) {
		if r.err == nil && put(r) {
			out = append(out, corpus.scenarios[i].name)
		}
	}
	return out
}

// asRecorded shows a control's reader every tick as the replay made it.
func asRecorded(view replay.TickView) replay.TickView { return view }

// onTick shows a control's reader the one tick as change returns it, and
// every other tick as the replay made it.
func onTick(tick int, change func(view replay.TickView) replay.TickView) func(view replay.TickView) replay.TickView {
	return func(view replay.TickView) replay.TickView {
		if view.Tick != tick {
			return view
		}
		return change(view)
	}
}

// withPodChanged is a tick's view with a copy of the named pod as change
// leaves it. Every other pod is the replay's own.
func withPodChanged(view replay.TickView, name string, change func(pod *corev1.Pod)) replay.TickView {
	pods := make(map[int32][]*corev1.Pod, len(view.Pods))
	for index, list := range view.Pods {
		shown := make([]*corev1.Pod, len(list))
		for i, pod := range list {
			shown[i] = pod
			if pod.Name == name {
				shown[i] = pod.DeepCopy()
				change(shown[i])
			}
		}
		pods[index] = shown
	}
	view.Pods = pods
	return view
}

// oneTickControl is the control of "every tick" for one count: a recorded
// walk, the tick its reader is shown broken, and the one sentence the
// count must then say.
type oneTickControl struct {
	walk    string
	tick    int
	refused string
}

// hold holds a count to its control. says reads the walk with each tick
// shown as its argument returns it. The walk must pass as recorded, and
// with the one tick shown as broken returns it the count must say the one
// sentence and nothing else: a count read off the last tick finds no fault
// with the walk.
func (c oneTickControl) hold(t *testing.T, says func(shown func(view replay.TickView) replay.TickView) []string, broken func(view replay.TickView) replay.TickView) {
	t.Helper()
	if recorded := says(asRecorded); len(recorded) > 0 {
		t.Fatalf("the walk is refused as recorded, so it is no control:\n%s", strings.Join(recorded, "\n"))
	}
	got := says(onTick(c.tick, broken))
	if len(got) != 1 || got[0] != c.refused {
		t.Fatalf("with tick %d alone shown broken, the count must say exactly\n%s\nand it says:\n%s", c.tick, c.refused, strings.Join(got, "\n"))
	}
}

// recordedWalkShown replays the named walk for a control. watch builds the
// reader from the scenario and returns its observer, which is handed each
// tick's view as shown returns it. The replay itself is untouched and its
// trace is held to the golden, so the reader reads the recording.
func recordedWalkShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView, watch func(scenario *replay.Scenario) replay.TickObserver) {
	t.Helper()
	for _, tc := range loadScenarios(t) {
		if tc.name != name {
			continue
		}
		observe := watch(tc.scenario)
		trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: func(view replay.TickView) { observe(shown(view)) }})
		if err != nil {
			t.Fatalf("%s: run: %v", name, err)
		}
		golden, err := os.ReadFile(tc.golden)
		if err != nil {
			t.Fatalf("read golden: %v", err)
		}
		if trace != string(golden) {
			t.Fatalf("the trace of %s is not its golden; record it before a control reads it", name)
		}
		return
	}
	t.Fatalf("scenario %s is not in the corpus", name)
}
