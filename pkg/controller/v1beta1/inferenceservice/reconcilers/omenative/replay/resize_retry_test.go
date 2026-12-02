package replay

import (
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestResizeWaitsForRetryTime(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 2, 2, 4, false}
	s := resizeWithRetryAt(e, "3s")
	v := lastTick(t, s)
	records := v.Replicas[e.component].Status.RetryBlocks
	if len(records) != 1 || records[0].State != v1beta1.RetryBlockBackoff || records[0].NextRetryAt == nil ||
		records[0].NextRetryAt.Sub(v.Now) != 57*time.Second {
		t.Fatalf("expected 57 seconds until the retry, got %+v", records)
	}
	if got := e.serviceReading(t, v); got.rows != 2 || got.creates != 0 {
		t.Errorf("before retry, the service reported %d rows and %d creates", got.rows, got.creates)
	}
	pods := query.BucketPodsByInstanceIdx(v.Pods[e.component])
	if len(pods[2])+len(pods[3]) != 0 {
		t.Errorf("before retry, the two new slots have %d pods", len(pods[2])+len(pods[3]))
	}
}

func resizeWithRetryAt(e resizeExample, elapsed string) string {
	s := strings.Replace(e.serviceWalk(), "  replicas:\n",
		"  config: {updateRetry: {maxAttempts: 3, initialDelay: 1m, maxDelay: 1m, multiplier: 1}}\n  replicas:\n", 1)
	s = strings.Replace(s, "  - tick: 2\n", `    events:
      - spec.revision[new]: {component: engine, image: example.com/runner:v2}
  - tick: 2
    events: [{member.surgePodCreated: {component: engine, index: 0}}]
  - tick: 3
    events: [{member.failed: {component: engine, index: 0, reason: DeadlineExceeded}}]
  - tick: 4
`, 1)
	return strings.Replace(s, "clock.advance: 3s", "clock.advance: "+elapsed, 1)
}

func TestResizeKeepsTheAdmittedRetryUntilItFinishes(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 2, 2, 4, false}
	s := resizeWithRetryAt(e, "1m") + "  - tick: 5\n"
	for _, view := range recreateViews(t, s)[3:] {
		ir := view.Replicas[e.component]
		got := ir.Status.RetryBlocks
		if len(got) != 1 || got[0].TargetRevision != ir.Status.UpdateRevision ||
			got[0].State != v1beta1.RetryBlockRetryInProgress || got[0].AttemptsStarted != 1 {
			t.Fatalf("tick %d: the replica admitted a retry, but published %+v", view.Tick, got)
		}
		if r := e.serviceReading(t, view); r.rows != 4 || r.creates != 2 {
			t.Fatalf("tick %d: expected four rows and two Creates, got %+v", view.Tick, r)
		}
	}
}

func TestResizeCanReleaseTheEarlierRevision(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}
	s := e.serviceWalk() + `  - tick: 3
    events:
      - spec.pause
      - spec.revision[new]: {component: engine, image: example.com/runner:v3}
  - tick: 4
  - tick: 5
    events:
      - member.held[released]: {component: engine}
`
	v := recreateViews(t, s)
	old := v[1].Replicas[e.component].Status.UpdateRevision
	before := v[3].Replicas[e.component].Status.RetryBlocks
	after := v[4].Replicas[e.component].Status.RetryBlocks
	if len(before) != 1 || before[0].TargetRevision != old || len(after) != 0 {
		t.Fatalf("the release of %s changed the records from %+v to %+v", old, before, after)
	}
}

func TestResizeDropsAnUnusedHoldWhenTheServiceResumes(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 24, true}
	s := e.serviceWalk() + `  - tick: 3
    events:
      - spec.pause
      - spec.revision[new]: {component: engine, image: example.com/runner:v3}
  - tick: 4
  - tick: 5
    events: [spec.unpause]
`
	views := recreateViews(t, s)
	before := views[3].Replicas[e.component].Status.RetryBlocks
	after := views[4].Replicas[e.component].Status.RetryBlocks
	if len(before) != 1 || before[0].AttemptsStarted != 3 || len(after) != 0 {
		t.Fatalf("resuming the service changed its retry records from %+v to %+v", before, after)
	}
}
