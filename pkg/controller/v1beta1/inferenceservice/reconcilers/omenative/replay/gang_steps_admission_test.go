package replay

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestGangReplacementWaitsAtThePartition(t *testing.T) {
	const revision = `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
`
	const start = `  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 0, replacement: 2, runner: worker}}]
`
	base := strings.Replace(gangWalkWithHeadlessEndpoints(), "headlessEndpoints: true", "headlessEndpoints: true, workloadResize: true", 1)
	walk := strings.Replace(base, "engine: {replicas: 2", "engine: {partition: 2, replicas: 2", 1) + revision
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick != 2 {
			return
		}
		ir, err := d.replica(t.Context(), v1beta1.EngineComponent)
		if err != nil {
			t.Fatal(err)
		}
		pass, err := d.replicaConsult(t.Context(), ir)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range pass.rows {
			if row.Index == 2 || (row.Operation != nil && row.Operation.SurgeIndex != nil) {
				t.Fatalf("the replica started work inside its partition: %+v", row)
			}
		}
	})
	if _, err := runWalk(t, walk+start, nil); err == nil {
		t.Fatal("the walk started gang 2 while the replica kept both existing gangs on version 1")
	}
}

func TestGangGroupedStartWaitsForAnotherRequest(t *testing.T) {
	const starts = `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - spec.replicas: {component: engine, to: 3}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 2, runner: leader}
      - member.surgePodCreated: {component: engine, index: 2, runner: worker}
  - tick: 4
    events:
      - member.held[set]: {component: engine, attempts: 3}
      - member.capacityLost: {component: engine, index: 2, runner: worker, gone: true}
      - member.surgePodCreated: {component: engine, index: 2}
`
	if _, err := runWalk(t, gangWalk+starts, nil); err == nil {
		t.Fatal("a grouped start replaced worker 0 after its revision stopped accepting new requests")
	}
}

func TestGangGroupedStartNeedsAReplicaPass(t *testing.T) {
	const push = `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: example.com/engine:v2}}]
  - tick: 3
  - tick: 4
    events:
`
	const deferPass = "      - ir.stale: {component: engine, lag: status}\n"
	const start = "      - member.surgePodCreated: {component: engine, index: 0, replacement: 2}\n"
	for _, events := range []string{deferPass + start, start + deferPass} {
		checkGangRefusal(t, gangWalk+push+events, "must run")
	}
	walk := gangWalk + push + deferPass + "  - tick: 5\n    events:\n" + start
	views := recreateViews(t, walk)
	if before, after := len(enginePods(views[3])), len(enginePods(views[4])); before != 8 || after != 12 {
		t.Errorf("expected 8 pods while the replica waited and 12 after it ran, got %d and %d", before, after)
	}
}

func TestGangLostWorkerNeedsAReplicaPass(t *testing.T) {
	const lost = `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 2, gone: true}
      - ir.stale: {component: engine, lag: status}
`
	const refill = "      - member.surgePodCreated: {component: engine, index: 1}\n"
	checkGangRefusal(t, gangWalk+lost+refill, "must run")
	views := recreateViews(t, gangWalk+lost+"  - tick: 3\n    events:\n"+refill)
	const pod = "svc-a-engine-1-worker-2"
	before, during, after := enginePods(views[0])[pod], enginePods(views[1])[pod], enginePods(views[2])[pod]
	if before == nil || during != nil || after == nil || after.UID == before.UID {
		t.Fatal("the missing worker must receive a new UID after the replica runs")
	}
}

func TestGangPendingWorkerCanStartDuringAnImageEdit(t *testing.T) {
	const edit = `  - tick: 7
    events:
      - spec.revision[new]: {component: engine, image: example.com/engine:v3}
      - ir.stale: {component: engine, lag: status}
      - member.surgePodCreated: {component: engine, index: 4, runner: worker}
`
	walk := strings.Split(growingGangs, "  - tick: 7")[0] + edit
	views := recreateViews(t, walk)
	const name = "svc-a-engine-4-worker-0"
	before, after := enginePods(views[5])[name], enginePods(views[6])[name]
	if before == nil || after == nil || before.UID == "" || before.UID != after.UID {
		t.Fatal("the worker must report against the pod the replica already created")
	}
	if before.Status.Phase != corev1.PodPending || after.Status.Phase != corev1.PodRunning {
		t.Errorf("expected the waiting worker to start, got %s and %s", before.Status.Phase, after.Status.Phase)
	}
}
