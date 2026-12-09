// This file holds the gen-competitor-kept-and-closed family's rows of the table, written from the walks' facts.

package replay_test

import (
	"maps"
	"strings"
	"testing"
	"time"

	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// These are the walks of gen-competitor-kept-and-closed in which the
// competing gang stays to the end. Ninety seconds after the wait first
// showed, the row of the waiting gang still keeps its operation open. It
// waits with reason Unschedulable and records that reason. Every pod of the
// gang stands, and none serves. No row reads Failed, and the other gang
// ends Ready and serving with no operation open.
var pendingEndsGenCompetitorKeptAndClosed = []pendingEnd{
	{"kept-competitor-gangs-of-two-recreate-first-waits-to-end-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-two-recreate-first-waits-to-end-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-two-recreate-second-waits-to-end-gang-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-two-recreate-second-waits-to-end-default-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-two-in-place-first-waits-to-end-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-two-in-place-first-waits-to-end-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-two-in-place-second-waits-to-end-gang-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-two-in-place-second-waits-to-end-default-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 2, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-four-recreate-first-waits-to-end-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 4, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-four-recreate-first-waits-to-end-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 4, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-four-recreate-second-waits-to-end-gang-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 4, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-four-recreate-second-waits-to-end-default-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 4, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-four-in-place-first-waits-to-end-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 4, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-four-in-place-first-waits-to-end-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 4, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-four-in-place-second-waits-to-end-gang-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 4, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-four-in-place-second-waits-to-end-default-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 4, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-eight-recreate-first-waits-to-end-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 8, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-eight-recreate-first-waits-to-end-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 8, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-eight-recreate-second-waits-to-end-gang-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 8, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-eight-recreate-second-waits-to-end-default-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 8, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-eight-in-place-first-waits-to-end-gang-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 8, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-eight-in-place-first-waits-to-end-default-scheduler", map[int32]pendingRow{
		0: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 8, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-eight-in-place-second-waits-to-end-gang-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 8, serving: 0, failure: "Unschedulable"},
	}},
	{"kept-competitor-gangs-of-eight-in-place-second-waits-to-end-default-scheduler", map[int32]pendingRow{
		1: {phase: types.InstancePhaseUpdating, op: types.InstanceOperationUpdate, step: "Drain", waiting: "Unschedulable", pods: 8, serving: 0, failure: "Unschedulable"},
	}},
}

func init() {
	pendingEnds = append(pendingEnds, pendingEndsGenCompetitorKeptAndClosed...)
}

// The test compares pod identities and deletion state after 90 seconds of waiting and again 20 seconds later.
func TestKeptCompetitorHoldsTheSamePods(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !strings.HasPrefix(tc.name, "kept-competitor-gangs-") {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			w := keptIdentityWatch{}
			if strings.Contains(tc.name, "-second-") {
				w.blocked = 1
			}
			observe := func(view replay.TickView) { w.observe(t, view) }
			if _, err := replay.Run(t.Context(), tc.scenario, replay.Options{Observer: observe}); err != nil {
				t.Fatal(err)
			}
			if len(w.before) == 0 || !maps.Equal(w.before, w.after) {
				t.Errorf("after 90 and 110 seconds, the pod samples differ or are missing: %v and %v", w.before, w.after)
			}
		})
	}
}

type keptIdentityWatch struct {
	blocked       int32
	began         time.Time
	before, after map[k8stypes.UID]bool
}

func (w *keptIdentityWatch) observe(t *testing.T, view replay.TickView) {
	t.Helper()
	waiting := false
	for _, row := range view.Rows {
		if row.Index == w.blocked && row.Operation != nil && row.Operation.Waiting == "Unschedulable" {
			waiting = true
		}
	}
	if w.began.IsZero() && waiting {
		w.began = view.Now
	}
	if w.began.IsZero() {
		return
	}
	if !waiting {
		t.Errorf("tick %d: gang %d lost its wait for a node", view.Tick, w.blocked)
	}
	switch view.Now.Sub(w.began) {
	case 90 * time.Second:
		w.before = keptPodIdentities(t, view)
	case 110 * time.Second:
		w.after = keptPodIdentities(t, view)
	}
}

func keptPodIdentities(t *testing.T, view replay.TickView) map[k8stypes.UID]bool {
	t.Helper()
	pods := map[k8stypes.UID]bool{}
	for _, group := range view.Pods {
		for _, pod := range group {
			if _, seen := pods[pod.UID]; seen || pod.UID == "" {
				t.Fatalf("tick %d: pod %s has missing or repeated UID %q", view.Tick, pod.Name, pod.UID)
			}
			pods[pod.UID] = pod.DeletionTimestamp != nil
		}
	}
	return pods
}
