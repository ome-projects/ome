package replay_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The runtime write stops at admission. The workload engine must retain the
// serving pods, and a scale-up must create one pod on their revision.
var batch2RefusalWalks = []rollBudget{
	{"gen-runtime-edits-four-engines-recreate-still-at-idle", 4, 4},
	{"gen-runtime-edits-three-engines-in-place-still-at-idle", 3, 3},
	{"gen-runtime-edits-three-decoders-in-place-still-at-idle", 3, 3},
	{"gen-runtime-edits-three-decoders-recreate-still-at-idle", 3, 3},
	{"gen-runtime-edits-four-engines-in-place-scale-four-to-five", 5, 4},
}

func TestGenRuntimeEditsBatch2RefusalLeavesTheReplicaOnItsRevision(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, walk := range batch2RefusalWalks {
		t.Run(walk.name, func(t *testing.T) {
			checkBatch2RefusalWalk(t, byName[walk.name], walk)
		})
	}
}

type batch2RefusalState struct {
	t       *testing.T
	tc      loaded
	walk    rollBudget
	count   int32
	listed  *serviceListWatch
	seen    map[int32]k8stypes.UID
	hash    string
	gate    bool
	serving bool
	ticks   int
}

func checkBatch2RefusalWalk(t *testing.T, tc loaded, walk rollBudget) {
	t.Helper()
	scenario := tc.scenario
	if scenario == nil {
		t.Fatalf("missing walk %s", walk.name)
	}
	st := &batch2RefusalState{t: t, tc: tc, walk: walk, count: scenario.Initial.Spec.Replicas,
		listed: newServiceListWatch(tc), seen: map[int32]k8stypes.UID{}}
	trace, err := replay.Run(t.Context(), scenario, replay.Options{Observer: st.observe})
	if err != nil {
		t.Fatal(err)
	}
	if findings := st.listed.finish(func() string { return trace }).Seen; len(findings) > 0 {
		t.Fatalf("Service endpoints differ from the serving pods: %+v", findings[0])
	}
	if st.ticks != len(scenario.Timeline) || len(st.seen) != int(walk.ceiling) {
		t.Fatalf("observed %d ticks and %d pods", st.ticks, len(st.seen))
	}
	if st.count < walk.ceiling && !st.serving {
		t.Fatal("the new engine did not serve on the running revision")
	}
}

func (st *batch2RefusalState) observe(view replay.TickView) {
	st.ticks++
	st.listed.observe(view)
	st.checkRevision(view)
	st.checkRows(view)
	st.checkPods(view)
	if len(view.Pods) != int(view.Spec.Replicas) {
		st.t.Fatalf("tick %d: got %d pod indexes for %d desired Instances", view.Tick, len(view.Pods), view.Spec.Replicas)
	}
}

func (st *batch2RefusalState) checkRevision(view replay.TickView) {
	if len(view.Revisions) != 1 {
		st.t.Fatalf("tick %d: got %d revisions for the unchanged replica", view.Tick, len(view.Revisions))
	}
}

func (st *batch2RefusalState) checkRows(view replay.TickView) {
	var originalRows int32
	for _, row := range view.Rows {
		if row.Index >= st.count {
			continue
		}
		originalRows++
		if row.Phase != types.InstancePhaseReady || row.Operation != nil || row.TargetRevision != "" {
			st.t.Fatalf("tick %d: original Instance %d left Ready or started an operation", view.Tick, row.Index)
		}
	}
	if originalRows != st.count {
		st.t.Fatalf("tick %d: found %d original rows, want %d", view.Tick, originalRows, st.count)
	}
}

func (st *batch2RefusalState) checkPods(view replay.TickView) {
	for index, pods := range view.Pods {
		st.checkPod(view, index, pods)
	}
}

func (st *batch2RefusalState) checkPod(view replay.TickView, index int32, pods []*corev1.Pod) {
	if len(pods) != 1 || index < 0 || index >= st.walk.ceiling {
		st.t.Fatalf("tick %d: index %d has %d pods", view.Tick, index, len(pods))
	}
	pod := pods[0]
	st.checkUID(view, pod, index)
	st.checkOnRevision(view, pod)
	if index < st.count && !podreadiness.ReadyAndServing(pod) {
		st.t.Fatalf("tick %d: original pod %s stopped serving", view.Tick, pod.Name)
	}
	if index == st.count {
		st.checkNewPod(view, pod)
	}
}

func (st *batch2RefusalState) checkUID(view replay.TickView, pod *corev1.Pod, index int32) {
	uid, known := st.seen[index]
	if pod.UID == "" || (known && uid != pod.UID) {
		st.t.Fatalf("tick %d: index %d changed UID from %s to %s", view.Tick, index, uid, pod.UID)
	}
	st.seen[index] = pod.UID
}

func (st *batch2RefusalState) checkOnRevision(view replay.TickView, pod *corev1.Pod) {
	rev := pod.Labels[query.LabelRevisionHash]
	if st.hash == "" {
		st.hash = rev
	}
	_, stored := view.Revisions[rev]
	if !stored || rev == "" || rev != st.hash || pod.DeletionTimestamp != nil ||
		len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Image != st.tc.scenario.Initial.Spec.Image {
		st.t.Fatalf("tick %d: pod %s left the running revision %s", view.Tick, pod.Name, st.hash)
	}
}

func (st *batch2RefusalState) checkNewPod(view replay.TickView, pod *corev1.Pod) {
	if conditionTrue(pod, corev1.PodReady) && (!st.gate || pod.Spec.NodeName == "") {
		st.t.Fatalf("tick %d: %s reported Ready before it was scheduled and admitted to serve", view.Tick, pod.Name)
	}
	if st.serving && !podreadiness.ReadyAndServing(pod) {
		st.t.Fatalf("tick %d: the new pod %s stopped serving", view.Tick, pod.Name)
	}
	st.serving = podreadiness.ReadyAndServing(pod)
	st.gate = conditionTrue(pod, podreadiness.ConditionType)
}
