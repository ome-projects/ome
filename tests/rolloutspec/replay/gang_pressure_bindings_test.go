package replay_test

import (
	"strings"
	"testing"
)

func TestGangPressureOpensTheNodesBeforeBinding(t *testing.T) {
	walks := map[string]bool{
		"gen-gang-scheduler-pressure-2-gangs-of-8-rebuilt-gang-waits-for-room-leave-at-once-told-together-seated-whole":            true,
		"gen-gang-scheduler-pressure-2-gangs-of-8-rebuilt-gang-waits-for-room-leave-at-once-told-worker-first-seated-worker-first": true,
		"gen-gang-scheduler-pressure-2-gangs-of-8-rebuilt-gang-waits-for-room-leave-in-turn-told-together-seated-by-pod":           true,
		"gen-gang-scheduler-pressure-3-gangs-of-2-rebuilt-gang-waits-for-room-leave-at-once-told-together-seated-whole":            true,
		"gen-gang-scheduler-pressure-3-gangs-of-2-rebuilt-gang-waits-for-room-leave-at-once-told-worker-first-seated-worker-first": true,
		"gen-gang-scheduler-pressure-3-gangs-of-2-rebuilt-gang-waits-for-room-leave-in-turn-told-together-seated-by-pod":           true,
	}
	for _, tc := range loadScenarios(t) {
		if !walks[tc.name] {
			continue
		}
		delete(walks, tc.name)
		t.Run(tc.name, func(t *testing.T) {
			trace := runScenario(t, tc.scenario)
			checkGangPressureBindings(t, trace, len(tc.scenario.Initial.Pods))
		})
	}
	if len(walks) != 0 {
		t.Fatalf("missing cordon scenarios: %v", walks)
	}
}

func checkGangPressureBindings(t *testing.T, trace string, nodes int) {
	t.Helper()
	closed := map[string]bool{}
	refused := false
	for line := range strings.SplitSeq(trace, "\n") {
		node := fieldOf(line, " node=")
		switch {
		case strings.Contains(line, " apply pod.nodeCordoned "):
			closed[node] = true
		case strings.Contains(line, " apply pod.unschedulable["):
			if len(closed) != nodes {
				t.Errorf("scheduler refused the pod with %d of %d nodes cordoned", len(closed), nodes)
			}
			refused = true
		case strings.Contains(line, " apply node.uncordoned "):
			delete(closed, node)
		case strings.Contains(line, " apply pod.scheduled[") && closed[node]:
			t.Errorf("pod bound to cordoned node %s", node)
		}
	}
	if !refused || len(closed) != 0 {
		t.Errorf("scheduler refusal %t, %d nodes still cordoned", refused, len(closed))
	}
}
