package replay

import (
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestUpdateDeadlineWaitsForTheReplicaToResume(t *testing.T) {
	walk := pairedRebuildWalk + `  - tick: 7
    events: [spec.pause]
  - tick: 8
    events: [{clock.advance: 31m}]
  - tick: 9
    events: [spec.unpause]
  - tick: 10
    events: [{clock.advance: 5s}]
`
	views := recreateViews(t, walk)
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		opened := recreateRows(t, views[5].Replicas[c])[0].Operation
		for _, v := range views[7:9] {
			op := recreateRows(t, v.Replicas[c])[0].Operation
			if op == nil || !op.StartedAt.Equal(&opened.StartedAt) || !op.Deadline.IsZero() {
				t.Errorf("tick %d: %s should have an open update with its clock stopped, got %+v", v.Tick, c, op)
			}
		}
		op := recreateRows(t, views[9].Replicas[c])[0].Operation
		if op == nil || !op.StartedAt.Equal(&opened.StartedAt) || !op.Deadline.Time.Equal(views[9].Now.Add(30*time.Minute)) {
			t.Errorf("tick 10: %s should have a full window after resuming, got %+v", c, op)
		}
	}
}

func TestSurgeDeadlineWaitsForPlacement(t *testing.T) {
	first := "member.surgePodCreated: {component: decoder, index: 0}"
	walk := strings.Replace(pairedRebuildWalk, first, "member.surgePodCreated: {component: decoder, index: 0, waiting: Unschedulable}", 1)
	walk += `  - tick: 7
    events:
      - clock.advance: 5s
      - member.surgePodCreated: {component: decoder, index: 0}
`
	views := recreateViews(t, walk)
	for _, v := range views[3:] {
		op := recreateRows(t, v.Replicas[v1beta1.DecoderComponent])[0].Operation
		if op == nil {
			t.Fatalf("tick %d has no update", v.Tick)
		}
		if !op.StartedAt.Time.Equal(views[3].Now) || (v.Tick < 7 && !op.Deadline.IsZero()) ||
			(v.Tick == 7 && !op.Deadline.Time.Equal(v.Now.Add(30*time.Minute))) {
			t.Errorf("tick %d has start %s, wait %q, deadline %s", v.Tick, op.StartedAt, op.Waiting, op.Deadline)
		}
	}
}
