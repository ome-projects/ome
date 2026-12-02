package ops

import (
	"context"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The plan lists the gangs the component will keep. The refusal names why this gang is leaving.
func TestMigrate_SourceBeyondCount_RefusedAsScaleDownRemoval(t *testing.T) {
	f := newGangMigFixture(t)
	addReadyGangRow(t, f, 1)
	addReadyGangRow(t, f, 2)
	addGangPods(t, f, 2, []string{"node-d", "node-e", "node-f"})
	f.plan.Replicas = 2
	f.plan.Instances = []workload.InstancePlan{
		{Index: 0, Incarnation: 1, Runners: gangRunners()},
		{Index: 1, Incarnation: 1, Runners: gangRunners()},
	}

	const uuid = "mig-beyond-count"
	f.records = []workload.MigrationRecord{mkMigRecord(uuid, 2, "node-d")}
	done, accepted := f.pass(t, uuid)
	if !done || !accepted {
		t.Fatalf("rejection must be terminal: done=%v accepted=%v", done, accepted)
	}
	assertRecordFailed(t, f, uuid, "Instance 2 is an extra copy beyond the Component's count of 2. Let the scale-down remove it.")
	if rec := f.record(t, uuid); rec.SurgeAllocated() {
		t.Errorf("a refused move must not allocate a replacement; record=%+v", *rec)
	}
	if pods := f.listPods(t); len(pods) != 6 {
		t.Errorf("a refused move must not build pods; got %d pods, want 6", len(pods))
	}
}

// A request on a single pod still follows the source that the operator named.
func TestMigrate_SinglePodOutsidePlan(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fromNode string
		phase    workload.MigrationPhase
	}{
		{"on the requested node", "node-a", workload.MigrationPhaseSurgePending},
		{"already off the requested node", "node-b", workload.MigrationPhaseCompleted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMultiInstanceMigFixture(t, 2)
			f.plan.Replicas = 1
			f.plan.Instances = f.plan.Instances[:1]
			const uuid = "move-single"
			f.records = []workload.MigrationRecord{mkMigRecord(uuid, 1, tc.fromNode)}
			done, accepted := f.pass(t, uuid)
			rec := f.record(t, uuid)
			if !accepted || done != tc.phase.Terminal() || rec.Phase != tc.phase || rec.SurgeAllocated() == done {
				t.Fatalf("move returned done=%v accepted=%v with phase %s and replacement %v", done, accepted, rec.Phase, rec.SurgeInstance)
			}
		})
	}
}

// A fresh move waits while a source pod still needs a node.
func TestMigrate_UnscheduledSourceOutsidePlanWaits(t *testing.T) {
	f := newMultiInstanceMigFixture(t, 2)
	f.plan.Replicas = 1
	f.plan.Instances = f.plan.Instances[:1]
	for _, pod := range f.listPods(t) {
		if pod.Labels[query.LabelInstanceIdx] == "1" {
			if err := f.c.Delete(context.Background(), pod); err != nil {
				t.Fatal(err)
			}
		}
	}
	replacement := legacyPodForInstance(f.isvc, 1, false, false)
	replacement.Spec.NodeName = ""
	if err := f.c.Create(context.Background(), replacement); err != nil {
		t.Fatal(err)
	}
	const uuid = "move-waiting-for-node"
	f.records = []workload.MigrationRecord{mkMigRecord(uuid, 1, "node-a")}
	done, accepted := f.pass(t, uuid)
	rec := f.record(t, uuid)
	if done || accepted || rec.Phase != workload.MigrationPhaseAccepted || rec.SurgeAllocated() {
		t.Fatalf("move returned done=%v accepted=%v with phase %s and replacement %v", done, accepted, rec.Phase, rec.SurgeInstance)
	}
}

func TestMigrate_UpdatingSourceOutsidePlanWaits(t *testing.T) {
	f := newMultiInstanceMigFixture(t, 2)
	f.plan.Replicas = 1
	f.plan.Instances = f.plan.Instances[:1]
	ir := f.getIR(t)
	row := migrationStatusByIndex(t, ir, 1)
	row.Phase = v1beta1.OMENativeInstanceUpdating
	row.TargetRevision = row.RunningRevision + "-next"
	row.Operation = &v1beta1.InstanceOperation{
		ID: "update-1", Type: v1beta1.InstanceOperationUpdate,
		Step: workload.UpdateStepInPlace, TargetRevision: row.TargetRevision,
	}
	if err := f.c.Status().Update(context.Background(), ir); err != nil {
		t.Fatal(err)
	}
	const uuid = "move-during-update"
	f.records = []workload.MigrationRecord{mkMigRecord(uuid, 1, "node-a")}
	done, accepted := f.pass(t, uuid)
	rec := f.record(t, uuid)
	if done || accepted || rec.Phase != workload.MigrationPhaseAccepted || rec.SurgeAllocated() {
		t.Fatalf("move returned done=%v accepted=%v with phase %s and replacement %v", done, accepted, rec.Phase, rec.SurgeInstance)
	}
}

// A move rebuilds the whole gang when the plan keeps its index after a scale-down.
func TestMigrate_SourceAboveCountStillPlanned_MovesAsAGang(t *testing.T) {
	f := newGangMigFixture(t)
	addReadyGangRow(t, f, 1)
	addReadyGangRow(t, f, 2)
	addGangPods(t, f, 2, []string{"node-d", "node-e", "node-f"})
	f.plan.Replicas = 2
	f.plan.Instances = []workload.InstancePlan{
		{Index: 0, Incarnation: 1, Runners: gangRunners()},
		{Index: 1, Incarnation: 1, Runners: gangRunners()},
		{Index: 2, Incarnation: 1, Runners: gangRunners()},
	}

	const uuid = "mig-above-count-planned"
	f.records = []workload.MigrationRecord{mkMigRecord(uuid, 2, "node-d")}
	done, accepted := f.pass(t, uuid)
	rec := f.record(t, uuid)
	if done || !accepted || rec.Phase != workload.MigrationPhaseSurgePending || !rec.SurgeAllocated() {
		t.Fatalf("planned gang did not start its move: done=%v accepted=%v phase=%s", done, accepted, rec.Phase)
	}
	f.drive(t, uuid, 12)
	rec = f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseCompleted {
		t.Fatalf("planned gang's move ended in %s: %s", rec.Phase, rec.Message)
	}
	var leaders, workers int
	for _, pod := range f.listPods(t) {
		if pod.Labels[query.LabelInstanceIdx] != strconv.Itoa(int(*rec.SurgeInstance)) {
			continue
		}
		switch pod.Labels[query.LabelRunner] {
		case "leader":
			leaders++
		case "worker":
			workers++
		}
	}
	if leaders != 1 || workers != 2 {
		t.Errorf("replacement has %d leaders and %d workers, want 1 and 2", leaders, workers)
	}
}

// gangRunners is the runner layout of the fixture's gangs: one leader and
// two workers.
func gangRunners() []workload.RunnerPlan {
	return []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 2}}
}

// addReadyGangRow stores a Ready row for idx on the fixture's replica,
// running the same revision as the fixture's first gang.
func addReadyGangRow(t *testing.T, f *migFixture, idx int32) {
	t.Helper()
	ir := f.getIR(t)
	running := ""
	for _, s := range ir.Status.InstanceStatuses {
		if s.Index == 0 {
			running = s.RunningRevision
		}
	}
	if running == "" {
		t.Fatal("fixture gang has no RunningRevision")
	}
	ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
		Index: idx, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: running,
	})
	if err := f.c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("add gang row %d: %v", idx, err)
	}
}

// addGangPods runs a gang at idx: a leader on nodes[0] and a worker on each
// further node, all serving.
func addGangPods(t *testing.T, f *migFixture, idx int32, nodes []string) {
	t.Helper()
	mkPod := func(runner string, ordinal int32, node string) *corev1.Pod {
		labels := legacyTestPodLabels(f.isvc.Name, f.component, idx, runner, 1, ordinal)
		labels[query.LabelRevisionHash] = testRevisionHashLegacy
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      query.PodName(f.isvc.Name, f.component, idx, runner, ordinal),
				Namespace: f.isvc.Namespace,
				Labels:    labels,
			},
			Spec: corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{Name: "main", Image: "llama:v1"}}},
		}
		now := metav1.Now()
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: now},
			{Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: now},
		}
		return pod
	}
	pods := []*corev1.Pod{mkPod("leader", 0, nodes[0])}
	for i, node := range nodes[1:] {
		pods = append(pods, mkPod("worker", int32(i), node))
	}
	for _, pod := range pods {
		if err := f.c.Create(context.Background(), pod); err != nil {
			t.Fatalf("create gang pod %s: %v", pod.Name, err)
		}
	}
}
