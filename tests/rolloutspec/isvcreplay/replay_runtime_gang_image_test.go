package isvcreplay_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestRuntimeImageReachesGangsOnlyAfterSync(t *testing.T) {
	const name = "gen-runtime-edits-two-gangs-drift-then-sync-image-edit-at-idle"
	tc := scenarioNamed(t, name)
	t.Run(name, func(t *testing.T) {
		w := gangRuntimeChange{scenario: tc.scenario, original: map[string]k8stypes.UID{}}
		_, err := replay.Run(t.Context(), tc.scenario, replay.Options{Observer: func(view replay.TickView) {
			w.observe(t, view)
		}})
		if err != nil {
			t.Fatal(err)
		}
		w.checkEnd(t)
	})
}

type gangRuntimeChange struct {
	scenario *replay.Scenario
	original map[string]k8stypes.UID
	image    string
	synced   bool
	last     replay.TickView
}

func (w *gangRuntimeChange) observe(t *testing.T, v replay.TickView) {
	t.Helper()
	for _, e := range w.scenario.Timeline[v.Tick-1].Events {
		switch e.ID {
		case "runtime.drifted":
			w.image = e.Args.Image
		case "runtime.synced":
			w.synced = true
		}
	}
	spec := w.scenario.Initial.Service.Components[string(v1beta1.EngineComponent)]
	pods := v.Pods[v1beta1.EngineComponent]
	if !w.synced {
		w.checkOriginal(t, v.Tick, pods, spec.Replicas*(1+spec.Workers))
	}
	ready := fullRuntimeGangs(t, pods, 1+spec.Workers)
	allowed := spec.UpdateStrategy.RollingUpdate.MaxUnavailable.IntVal
	if ready < spec.Replicas-allowed {
		t.Errorf("tick %d: %d whole gangs are Ready, below %d", v.Tick, ready, spec.Replicas-allowed)
	}
	w.last = v
}

func (w *gangRuntimeChange) checkOriginal(t *testing.T, tick int, pods []*corev1.Pod, count int32) {
	t.Helper()
	if int32(len(pods)) != count {
		t.Fatalf("tick %d: the recorded runtime has %d pods, want %d", tick, len(pods), count)
	}
	for _, p := range pods {
		if tick == 1 {
			w.original[p.Name] = p.UID
		}
		if w.original[p.Name] != p.UID || p.UID == "" || p.DeletionTimestamp != nil ||
			len(p.Spec.Containers) != 1 || p.Spec.Containers[0].Image != w.scenario.Initial.Service.Runtime.Image {
			t.Errorf("tick %d: %s changed before the service followed the live runtime", tick, p.Name)
		}
	}
}

func fullRuntimeGangs(t *testing.T, pods []*corev1.Pod, width int32) int32 {
	t.Helper()
	groups := map[int32][]*corev1.Pod{}
	for _, p := range pods {
		i, ok := query.InstanceIdxFromLabels(p)
		if !ok {
			t.Fatalf("pod %s has no Instance index", p.Name)
		}
		groups[i] = append(groups[i], p)
	}
	var ready int32
	for _, group := range groups {
		if runtimeMembersReady(group, width) {
			ready++
		}
	}
	return ready
}

func runtimeMembersReady(pods []*corev1.Pod, width int32) bool {
	if len(pods) == 0 || int32(len(pods)) != width {
		return false
	}
	leaders := 0
	hash := pods[0].Labels[query.LabelRevisionHash]
	for _, p := range pods {
		if hash == "" || p.Labels[query.LabelRevisionHash] != hash ||
			p.DeletionTimestamp != nil || !podreadiness.ReadyAndServing(p) {
			return false
		}
		switch p.Labels[query.LabelRunner] {
		case workloadtypes.RunnerLeader:
			leaders++
		case workloadtypes.RunnerWorker:
		default:
			return false
		}
	}
	return leaders == 1
}

func (w *gangRuntimeChange) checkEnd(t *testing.T) {
	t.Helper()
	ir := w.last.Replicas[v1beta1.EngineComponent]
	pods := w.last.Pods[v1beta1.EngineComponent]
	if !w.synced || w.image == "" || len(pods) != len(w.original) ||
		ir.Status.UpdateRevision == "" || ir.Status.CurrentRevision != ir.Status.UpdateRevision {
		t.Fatal("both gangs must finish the change to the live runtime")
	}
	for _, row := range publishedStartRows(t, ir) {
		if row.Operation != nil || row.Phase != v1beta1.OMENativeInstanceReady || row.RunningRevision != ir.Status.UpdateRevision {
			t.Errorf("Instance %d has not finished the update", row.Index)
		}
	}
	for _, p := range pods {
		if !podreadiness.ReadyAndServing(p) || !query.RevisionFromPod(p).Same(query.RevisionFromName(ir.Status.UpdateRevision)) ||
			p.UID == "" || w.original[p.Name] == p.UID || len(p.Spec.Containers) != 1 || p.Spec.Containers[0].Image != w.image {
			t.Errorf("pod %s has not been rebuilt on %s", p.Name, w.image)
		}
	}
}
