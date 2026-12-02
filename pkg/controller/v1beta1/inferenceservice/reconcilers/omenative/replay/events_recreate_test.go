package replay

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const recreateWalk = `scenario: recreate-one-engine
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1, updateStrategy: {type: RecreatePod, rollingUpdate: {maxUnavailable: 1, maxSurge: 0}}}
    groups:
      - components: [engine]
        rollingUpdate: {}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
`

const recreateStart = "member.recreateStarted: {component: engine, index: 0}"
const oldEngineGone = "member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}"
const newEnginePod = "member.surgePodCreated: {component: engine, index: 0}"

func withRecreateTicks(walk string, ticks ...[]string) string {
	for i, events := range ticks {
		walk += fmt.Sprintf("  - tick: %d\n    events:\n      - clock.advance: 5s\n", i+3)
		for _, event := range events {
			walk += "      - " + event + "\n"
		}
	}
	return walk
}

func recreateRows(t *testing.T, ir *v1beta1.InferenceReplica) []v1beta1.OMENativeInstanceStatus {
	t.Helper()
	rows, _, err := irstatus.DecodeStatus(&ir.Status, uint64(ir.Status.Replicas))
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestRecreateDrainsBeforeBuildingAtTheSameName(t *testing.T) {
	walk := withRecreateTicks(recreateWalk, []string{recreateStart}, []string{oldEngineGone}, []string{newEnginePod},
		[]string{"member.readyOnTarget: {component: engine, index: 0}"}, []string{"member.oldPodsGone: {component: engine, index: 0}"})
	scenario, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var views []TickView
	if _, err := Run(context.Background(), scenario, Options{Observer: func(v TickView) { views = append(views, v) }}); err != nil {
		t.Fatal(err)
	}
	initial := views[1].Replicas[v1beta1.EngineComponent]
	started := metav1.NewTime(views[2].Now)
	wantOp := &v1beta1.InstanceOperation{
		ID: fmt.Sprintf("update-0-%d", started.Unix()), Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepDrain,
		Strategy: string(v1beta1.UpdateStrategyRecreatePod), TargetRevision: initial.Status.UpdateRevision,
		Reason:    fmt.Sprintf("revision %s -> %s", initial.Status.CurrentRevision, initial.Status.UpdateRevision),
		StartedAt: started, LastProgressAt: started,
	}
	const name = "svc-a-engine-0-default-0"
	before := enginePods(views[1])
	for i, v := range views[2:] {
		ir := v.Replicas[v1beta1.EngineComponent]
		rows := recreateRows(t, ir)
		row := rows[0]
		count := []int32{1, 0, 1, 1, 1}[i]
		available := []int32{1, 0, 0, 1, 1}[i]
		serving := []int32{0, 0, 0, 1, 1}[i]
		if row.Index != 0 || row.Incarnation != 2 || row.PodCount != count || row.ServingPodCount != serving || row.AvailablePodCount != available {
			t.Errorf("tick %d row = %+v, want pod set 2 and %d pods with %d available and %d serving", v.Tick, row, count, available, serving)
		}
		if i < 4 {
			if row.Phase != v1beta1.OMENativeInstanceUpdating || row.RunningRevision != initial.Status.CurrentRevision ||
				row.TargetRevision != initial.Status.UpdateRevision || !equality.Semantic.DeepEqual(row.Operation, wantOp) {
				t.Errorf("tick %d row = %+v, operation = %+v, want %+v", v.Tick, row, row.Operation, wantOp)
			}
		} else if row.Phase != v1beta1.OMENativeInstanceReady || row.RunningRevision != initial.Status.UpdateRevision ||
			row.TargetRevision != "" || row.Operation != nil || row.ReadySince == nil || !row.ReadySince.Time.Equal(v.Now) {
			t.Errorf("tick %d promotion = %+v", v.Tick, row)
		}
		pods := enginePods(v)
		if int32(len(pods)) != count+1 || pods["svc-a-engine-1-default-0"].UID != before["svc-a-engine-1-default-0"].UID ||
			!equality.Semantic.DeepEqual(rows[1], recreateRows(t, initial)[1]) {
			t.Fatalf("tick %d changed the other Instance or created an extra pod: %v", v.Tick, podNames(pods))
		}
		pod := pods[name]
		if count == 0 {
			if pod != nil {
				t.Errorf("tick %d still has %s", v.Tick, name)
			}
			continue
		}
		revision, setNumber := initial.Status.UpdateRevision, int64(2)
		if i == 0 {
			revision, setNumber = initial.Status.CurrentRevision, 1
		}
		if pod == nil {
			t.Fatalf("tick %d has no pod at %s", v.Tick, name)
		}
		got, ok := query.InstanceIncarnationFromLabels(pod)
		if !ok || got != setNumber || (pod.UID == before[name].UID) != (i == 0) ||
			pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(revision) {
			t.Errorf("tick %d pod %s identity = %s, labels = %v", v.Tick, name, pod.UID, pod.Labels)
		}
		checkRecreatePodReadiness(t, v.Tick, pod, available > 0, serving > 0)
	}
}

func checkRecreatePodReadiness(t *testing.T, tick int, pod *corev1.Pod, containersReady, serving bool) {
	t.Helper()
	for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady, query.ServingConditionType} {
		want := corev1.ConditionFalse
		if (kind == corev1.ContainersReady && containersReady) || (kind != corev1.ContainersReady && serving) {
			want = corev1.ConditionTrue
		}
		j := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == kind })
		if j < 0 || pod.Status.Conditions[j].Status != want {
			t.Errorf("tick %d conditions = %+v, want %s=%s", tick, pod.Status.Conditions, kind, want)
		}
	}
}

func TestDeletedPodAndReplacementPublishDrainTogether(t *testing.T) {
	view := lastTick(t, withRecreateTicks(recreateWalk, []string{oldEngineGone, newEnginePod}))
	row := recreateRows(t, view.Replicas[v1beta1.EngineComponent])[0]
	if row.Operation == nil || row.Operation.Step != types.UpdateStepDrain || row.Operation.SurgeIndex != nil ||
		row.Incarnation != 2 || row.PodCount != 1 || row.ServingPodCount != 0 || enginePods(view)["svc-a-engine-0-default-0"] == nil {
		t.Fatalf("replacement pods = %v, row = %+v, operation = %+v", podNames(enginePods(view)), row, row.Operation)
	}
}

func TestRecreateKeepsItsAttemptUntilTheReplicaSeesTheNextTarget(t *testing.T) {
	revert := "spec.revision[revert]: {component: engine, image: registry.example.com/runtime:v1}"
	walk := withRecreateTicks(recreateWalk, []string{recreateStart, oldEngineGone}, []string{revert})
	v := lastTick(t, walk)
	ir := v.Replicas[v1beta1.EngineComponent]
	row := recreateRows(t, ir)[0]
	if row.Incarnation != 2 || row.PodCount != 0 || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain ||
		row.TargetRevision == ir.Status.UpdateRevision || row.Operation.TargetRevision != row.TargetRevision {
		t.Fatalf("after the edit, row = %+v, operation = %+v", row, row.Operation)
	}
	v = lastTick(t, walk+"  - tick: 5\n    events:\n      - "+recreateStart+"\n      - "+newEnginePod+"\n")
	ir = v.Replicas[v1beta1.EngineComponent]
	row = recreateRows(t, ir)[0]
	if row.Incarnation != 3 || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain || row.Operation.TargetRevision != ir.Status.UpdateRevision ||
		row.RunningRevision != ir.Status.UpdateRevision || row.ServingPodCount != 0 || row.PodCount != 1 {
		t.Fatalf("after the rebuild, row = %+v, operation = %+v", row, row.Operation)
	}
}

func TestRecreateRefusesImpossibleStarts(t *testing.T) {
	for _, tc := range []struct {
		name, walk, want string
	}{
		{"serving old pod", withRecreateTicks(recreateWalk, []string{newEnginePod}), "old pod"},
		{"older set on restored revision", withRecreateTicks(recreateWalk, []string{recreateStart}, []string{revertEngine}, nil, []string{newEnginePod}), "old pod"},
		{"unused image", withRecreateTicks(recreateWalk, []string{"member.recreateStarted: {component: engine, index: 0, image: ignored}"}), `argument "image"`},
		{"wrong ordinal", withRecreateTicks(recreateWalk, []string{oldEngineGone, "member.surgePodCreated: {component: engine, index: 0, ordinal: 1}"}), "ordinal 0"},
		{"extra replacement row", withRecreateTicks(recreateWalk, []string{"member.surgePodCreated: {component: engine, index: 0, replacement: 2}"}), "own Instance"},
		{"no running revision", withRecreateTicks(recreateWalk, []string{"spec.replicas: {component: engine, to: 3}"}, []string{"member.recreateStarted: {component: engine, index: 2}"}), "no running revision"},
		{"variant", withRecreateTicks(recreateWalk, []string{"member.recreateStarted[other]: {component: engine, index: 0}"}), "takes no variant"},
		{"no index", withRecreateTicks(recreateWalk, []string{"member.recreateStarted: {component: engine}"}), "needs the index"},
		{"no component", withRecreateTicks(recreateWalk, []string{"member.recreateStarted: {index: 0}"}), "needs a component"},
		{"missing row", withRecreateTicks(recreateWalk, []string{"member.recreateStarted: {component: engine, index: 2}"}), "no row 2"},
		{"another strategy", withRecreateTicks(strings.Replace(recreateWalk, "RecreatePod", "SurgeThenDrain", 1), []string{recreateStart}), "requires RecreatePod"},
		{"before projection", recreateWalk + "      - " + recreateStart + "\n", "has not received the template"},
		{"no revision change", withRecreateTicks(strings.Replace(recreateWalk, "runtime:v2", "runtime:v1", 1), []string{recreateStart}), "already runs"},
		{"repeated start", withRecreateTicks(recreateWalk, []string{recreateStart}, []string{recreateStart}), "already draining"},
		{"early promotion", withRecreateTicks(recreateWalk, []string{oldEngineGone, newEnginePod}, []string{"member.oldPodsGone: {component: engine, index: 0}"}), "has not served"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc, err := Parse([]byte(tc.walk), Vocabulary{})
			if err == nil {
				_, err = Run(context.Background(), sc, Options{})
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestOpenRecreateTurnsOnTheReplicasFirstPassWithTheNextTarget(t *testing.T) {
	revert := "spec.revision[revert]: {component: engine, image: registry.example.com/runtime:v1}"
	started := []string{oldEngineGone, newEnginePod}
	v := lastTick(t, withRecreateTicks(recreateWalk, started, []string{revert}))
	ir := v.Replicas[v1beta1.EngineComponent]
	row := recreateRows(t, ir)[0]
	if row.Incarnation != 2 || row.Operation == nil || row.Operation.TargetRevision == ir.Status.UpdateRevision {
		t.Fatalf("on the pass that delivers the edit, row = %+v, operation = %+v", row, row.Operation)
	}
	v = lastTick(t, withRecreateTicks(recreateWalk, started, []string{revert}, nil))
	ir = v.Replicas[v1beta1.EngineComponent]
	row = recreateRows(t, ir)[0]
	if row.Incarnation != 3 || row.Phase != v1beta1.OMENativeInstanceUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain ||
		row.Operation.TargetRevision != ir.Status.UpdateRevision || row.TargetRevision != ir.Status.UpdateRevision || row.PodCount != 1 || ir.Status.UpdatedReplicas != 2 {
		t.Fatalf("on the replica's first pass with the next target, row = %+v, operation = %+v, updated = %d", row, row.Operation, ir.Status.UpdatedReplicas)
	}
}

func TestProbeRecreateRequiresTheReplicaToStartThatInstance(t *testing.T) {
	walk := withRecreateTicks(pushWithProbe, nil, []string{"member.recreateStarted: {component: engine, index: 2}"})
	_, err := runWalk(t, walk, nil)
	if err == nil || !strings.Contains(err.Error(), "did not admit") {
		t.Fatalf("expected the replica to refuse a third rebuild, got %v", err)
	}
}
