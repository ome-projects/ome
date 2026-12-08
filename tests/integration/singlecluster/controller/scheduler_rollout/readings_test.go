package schedulerrollout

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	api "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func readyMember(runner string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: runner, Namespace: namespace, UID: types.UID(runner), Labels: map[string]string{
			query.LabelRunner: runner, query.LabelPodOrdinal: "0", query.LabelPodGroup: "engine-0", query.LabelInstanceIncarnation: "1",
			query.LabelRevisionHash: "version-2", constants.OMEComponentLabel: string(api.EngineComponent),
		}},
		Spec:   corev1.PodSpec{NodeName: "node-" + runner, Containers: podTemplate(v2Image).Containers},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
}

func TestCountRequiresEveryReadyMemberOfOneRevision(t *testing.T) {
	r := &roll{prefillWidth: 2}
	leader, worker := readyMember("leader"), readyMember("worker")
	require.True(t, r.gangReady([]*corev1.Pod{leader, worker}, corev1.PodReady))
	require.False(t, r.gangReady([]*corev1.Pod{leader}, corev1.PodReady))
	secondWorker := worker.DeepCopy()
	secondWorker.UID = leader.UID
	secondWorker.Labels[query.LabelPodOrdinal] = "00"
	require.False(t, r.gangReady([]*corev1.Pod{worker, secondWorker}, corev1.PodReady), "two workers both claim position zero")
	for name, edit := range map[string]func(*corev1.Pod){
		"same UID":             func(p *corev1.Pod) { p.UID = leader.UID },
		"missing UID":          func(p *corev1.Pod) { p.UID = "" },
		"missing leader":       func(p *corev1.Pod) { p.Labels[query.LabelRunner] = "sidecar" },
		"wrong worker ordinal": func(p *corev1.Pod) { p.Labels[query.LabelPodOrdinal] = "1" },
		"same member":          func(p *corev1.Pod) { p.Labels[query.LabelRunner] = "leader" },
		"another gang":         func(p *corev1.Pod) { p.Labels[query.LabelPodGroup] = "engine-1" },
		"another component":    func(p *corev1.Pod) { p.Labels[constants.OMEComponentLabel] = string(api.DecoderComponent) },
		"another revision":     func(p *corev1.Pod) { p.Labels[query.LabelRevisionHash] = "version-1" },
		"another image":        func(p *corev1.Pod) { p.Spec.Containers[0].Image = v1Image },
		"unscheduled":          func(p *corev1.Pod) { p.Spec.NodeName = "" },
		"failed but Ready":     func(p *corev1.Pod) { p.Status.Phase = corev1.PodFailed },
		"unready":              func(p *corev1.Pod) { p.Status.Conditions[0].Status = corev1.ConditionFalse },
	} {
		t.Run(name, func(t *testing.T) {
			changed := worker.DeepCopy()
			edit(changed)
			require.False(t, r.gangReady([]*corev1.Pod{leader, changed}, corev1.PodReady))
		})
	}
}

func TestOnlyThisGangsCapacityRefusalProvesTheStall(t *testing.T) {
	p := readyMember("leader")
	reason := "0/18 nodes are available: no domain has room for gang " + namespace + "/engine-0."
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: reason}}
	require.Equal(t, reason, noRoom(p))
	for name, edit := range map[string]func(*corev1.Pod){
		"previous group": func(p *corev1.Pod) { p.Labels[query.LabelPodGroup] = "engine-1" },
		"reserved room": func(p *corev1.Pod) {
			p.Status.Conditions[0].Message = "no domain has room for gang " + namespace + "/engine-0: every fitting domain is reserved for a forming gang"
		},
		"sibling still scheduling": func(p *corev1.Pod) { p.Status.Conditions[0].Message = "waiting for gang sibling to be placed" },
		"admitted on retry":        func(p *corev1.Pod) { p.Status.Conditions[0].Status = corev1.ConditionTrue },
	} {
		t.Run(name, func(t *testing.T) {
			changed := p.DeepCopy()
			edit(changed)
			require.Empty(t, noRoom(changed))
		})
	}
}

func TestServingCountUsesThePodsAtTheServiceWrite(t *testing.T) {
	svc := &api.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, ResourceVersion: "20"}}
	svc.Status.Components = map[api.ComponentType]api.ComponentStatusSpec{
		api.EngineComponent: {Lifecycle: &api.LifecycleStatus{ServingReplicas: 1, ReadyReplicas: 1}},
	}
	leader, worker := readyMember("leader"), readyMember("worker")
	setCondition(leader, corev1.ContainersReady, corev1.ConditionTrue)
	setCondition(worker, corev1.ContainersReady, corev1.ConditionTrue)
	kube := fake.NewClientset()
	kube.PrependReactor("list", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		require.Equal(t, namespace, action.GetNamespace())
		opts := action.(clienttesting.ListActionImpl).GetListOptions()
		require.Equal(t, svc.ResourceVersion, opts.ResourceVersion)
		require.Equal(t, metav1.ResourceVersionMatchExact, opts.ResourceVersionMatch)
		pods := &corev1.PodList{Items: []corev1.Pod{*leader, *worker}}
		switch opts.ResourceVersion {
		case "21":
			pods.Items = pods.Items[:1]
		case "22":
			pods.Items[1].UID = "replacement-worker"
		}
		return true, pods, nil
	})
	r := &roll{ns: namespace, pool: &pool{kube: kube}, prefillWidth: 2, reportedLag: map[api.ComponentType]bool{}}
	require.Empty(t, r.publishedCountErrors(t, svc))
	svc.ResourceVersion = "21"
	require.Contains(t, r.publishedCountErrors(t, svc)[api.EngineComponent], "reports 1 serving and 1 ready. Only 0 gangs have every container ready")
	svc.ResourceVersion = "22"
	require.Empty(t, r.publishedCountErrors(t, svc))
}

func TestServingCountAfterWorkerLoss(t *testing.T) {
	t.Run("service copies zero", func(t *testing.T) {
		require.NoError(t, countAfterWorkerLoss(t, true))
	})
	t.Run("service keeps one", func(t *testing.T) {
		require.ErrorContains(t, countAfterWorkerLoss(t, false), "still reports a serving count of 1 after the replica and service passes")
	})
}

func countAfterWorkerLoss(t *testing.T, copyCount bool) error {
	t.Helper()
	side := api.DecoderComponent
	count := &api.LifecycleStatus{ReadyReplicas: 1, ServingReplicas: 1}
	svc := &api.InferenceService{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "20"}}
	svc.Status.Components = map[api.ComponentType]api.ComponentStatusSpec{side: {Lifecycle: count}}
	read := replicaPodRead{side: side, counts: &countObservations{}}
	pods := readyDecoderPods()
	full, finishFull := context.WithCancel(t.Context())
	read.observe(full, pods)
	finishFull()
	require.True(t, read.counts.sawEnoughPods(side, 1))

	pods.Items = pods.Items[:3]
	replica, finishReplica := context.WithCancel(t.Context())
	read.observe(replica, pods)
	early, finishEarly := context.WithCancel(t.Context())
	read.counts.serviceRead(early, svc)
	read.counts.readReplica(early, side, 1)
	finishReplica()
	svc.ResourceVersion = "21"
	read.counts.serviceWrote(svc)
	finishEarly()
	require.NoError(t, read.counts.result(), "the service pass began before the replica finished")

	next, finishService := context.WithCancel(t.Context())
	read.counts.serviceRead(next, svc)
	read.counts.readReplica(next, side, 0)
	require.NoError(t, read.counts.result(), "the service has yet to copy the replica")
	if copyCount {
		count.ServingReplicas, count.ReadyReplicas = 0, 0
		svc.ResourceVersion = "22"
		read.counts.serviceWrote(svc)
	}
	finishService()
	return read.counts.result()
}

func readyDecoderPods() *corev1.PodList {
	pods := &corev1.PodList{}
	for i := range 4 {
		p := readyMember("worker")
		if i == 0 {
			p.Labels[query.LabelRunner] = "leader"
		} else {
			p.Labels[query.LabelPodOrdinal] = strconv.Itoa(i - 1)
		}
		p.Name = "decoder-" + strconv.Itoa(i)
		p.UID, p.Spec.NodeName = types.UID(p.Name), "node-"+p.Name
		p.Labels[constants.OMEComponentLabel], p.Labels[query.LabelPodGroup] = string(api.DecoderComponent), "decoder-0"
		setCondition(p, corev1.ContainersReady, corev1.ConditionTrue)
		pods.Items = append(pods.Items, *p)
	}
	return pods
}

func TestServiceCopiesTheRemainingGangCount(t *testing.T) {
	const side = api.DecoderComponent
	o := &countObservations{}
	before, finishBefore := context.WithCancel(t.Context())
	o.sawPods(before, side, 2)
	finishBefore()
	after, finishAfter := context.WithCancel(t.Context())
	o.sawPods(after, side, 1)
	finishAfter()
	next, finish := context.WithCancel(t.Context())
	svc := &api.InferenceService{}
	svc.Status.Components = map[api.ComponentType]api.ComponentStatusSpec{side: {Lifecycle: &api.LifecycleStatus{}}}
	o.serviceRead(next, svc)
	o.readReplica(next, side, 1)
	finish()
	require.ErrorContains(t, o.result(), "missed the replica's serving count")
}

func TestWaitingDecoderNeedsFourDistinctMembersOnOneVersion(t *testing.T) {
	var members []*corev1.Pod
	for _, m := range []struct{ runner, ordinal string }{{"leader", "0"}, {"worker", "0"}, {"worker", "1"}, {"worker", "2"}} {
		p := readyMember(m.runner)
		p.Name = m.runner + "-" + m.ordinal
		p.UID = types.UID(p.Name)
		p.Labels[query.LabelPodGroup], p.Labels[constants.OMEComponentLabel] = "decoder-0", string(api.DecoderComponent)
		p.Labels[query.LabelPodOrdinal], p.Spec.NodeName = m.ordinal, ""
		p.Status = corev1.PodStatus{Phase: corev1.PodPending}
		members = append(members, p)
	}
	members[0].Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
		Message: "no domain has room for gang " + namespace + "/decoder-0.",
	}}
	require.NotEmpty(t, decoderRefusal(members))
	for _, tc := range []struct {
		name string
		edit func(*corev1.Pod)
	}{
		{"another version", func(p *corev1.Pod) { p.Labels[query.LabelRevisionHash] = "another-version" }},
		{"same worker", func(p *corev1.Pod) { p.Labels[query.LabelPodOrdinal] = "1" }},
		{"failed worker", func(p *corev1.Pod) { p.Status.Phase = corev1.PodFailed }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := slices.Clone(members)
			changed[3] = members[3].DeepCopy()
			tc.edit(changed[3])
			require.Empty(t, decoderRefusal(changed))
		})
	}
}

func TestCompletionBelongsToTheRequestedRun(t *testing.T) {
	const id = "version-2"
	run := &api.RolloutStatus{LastRun: &api.RolloutRunRecord{RunID: id, Outcome: api.RolloutRunCompleted}}
	require.True(t, completed(run, id))
	require.False(t, completed(run, ""))
	require.False(t, completed(run, "another-run"))
	run.ActiveRun = &api.RolloutRun{RunID: id}
	require.False(t, completed(run, id))
	run.ActiveRun = nil
	run.LastRun.Outcome = api.RolloutRunRolledBack
	require.False(t, completed(run, id))
}

func TestReadyGangMatchesTheServicesReportedVersion(t *testing.T) {
	pods := []*corev1.Pod{readyMember("leader"), readyMember("worker")}
	for _, p := range pods {
		p.Labels[query.LabelRevisionHash] = "22222222"
		setCondition(p, corev1.ContainersReady, corev1.ConditionTrue)
		setCondition(p, query.ServingConditionType, corev1.ConditionTrue)
	}
	version := &api.LifecycleStatus{CurrentRevision: "engine-22222222", UpdateRevision: "engine-22222222"}
	svc := &api.InferenceService{}
	svc.Status.Components = map[api.ComponentType]api.ComponentStatusSpec{api.EngineComponent: {Lifecycle: version}}
	r := &roll{service: svc, prefillWidth: 2}
	want := target{rolling: true}
	require.True(t, r.reachedVersion(pods, want))
	version.CurrentRevision, version.UpdateRevision = "engine-11111111", "engine-11111111"
	require.False(t, r.reachedVersion(pods, want), "both status fields name an older version than the pods")
}

func TestSplitNeedsTwoNodesTakenFromTheWaitingGang(t *testing.T) {
	const group = "decoder-0"
	first, second := readyMember("leader"), readyMember("worker")
	r := &roll{
		pool:     &pool{domains: map[string]string{"a0": "a", "a1": "a", "a2": "a", "a3": "a", "b0": "b", "b1": "b"}},
		nodes:    map[string]types.UID{"a0": first.UID, "a1": second.UID},
		pods:     map[types.UID]*corev1.Pod{first.UID: first, second.UID: second},
		original: map[string]*corev1.Pod{"a0": first.DeepCopy(), "a1": second.DeepCopy()},
	}
	for _, old := range r.original {
		old.Labels[query.LabelPodGroup] = group
	}
	require.NotEmpty(t, r.splitRoom(group, "cannot place"))
	require.Empty(t, r.splitRoom("decoder-1", "cannot place"))
	first.Spec.Containers[0].Image = v1Image
	require.Empty(t, r.splitRoom(group, "cannot place"))
	first.Spec.Containers[0].Image = v2Image
	r.domains["b0"] = "a"
	require.Empty(t, r.splitRoom(group, "cannot place"))
}

func TestStrandedDecoderNeedsTheOtherGangsInTraffic(t *testing.T) {
	const group = "decoder-0"
	r := &roll{prefillWidth: 2, runID: "run", service: &api.InferenceService{},
		pool: &pool{domains: map[string]string{"a0": "a", "a1": "a", "a2": "a", "a3": "a", "b0": "b", "b1": "b"}},
		pods: map[types.UID]*corev1.Pod{}, nodes: map[string]types.UID{}, original: map[string]*corev1.Pod{}}
	r.service.Status.Rollout = &api.RolloutStatus{ActiveRun: &api.RolloutRun{RunID: r.runID}}
	r.service.Status.Components = map[api.ComponentType]api.ComponentStatusSpec{
		api.EngineComponent:  {Lifecycle: &api.LifecycleStatus{ServingReplicas: 1}},
		api.DecoderComponent: {Lifecycle: &api.LifecycleStatus{}},
	}
	for node, runner := range map[string]string{"a0": "leader", "a1": "worker"} {
		p := readyMember(runner)
		p.Spec.NodeName = node
		setCondition(p, corev1.ContainersReady, corev1.ConditionTrue)
		setCondition(p, query.ServingConditionType, corev1.ConditionTrue)
		r.pods[p.UID], r.nodes[node] = p, p.UID
		r.original[node] = &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{query.LabelPodGroup: group}}}
	}
	for _, ordinal := range []string{"leader", "0", "1", "2"} {
		p := readyMember("worker")
		p.Labels[query.LabelPodOrdinal] = ordinal
		if ordinal == "leader" {
			p.Labels[query.LabelRunner], p.Labels[query.LabelPodOrdinal] = "leader", "0"
		}
		p.UID = types.UID(group + "-" + ordinal)
		p.Labels[constants.OMEComponentLabel], p.Labels[query.LabelPodGroup] = string(api.DecoderComponent), group
		p.Spec.NodeName = ""
		p.Status = corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{
			Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
			Message: "no domain has room for gang " + namespace + "/" + group + ".",
		}}}
		r.pods[p.UID] = p
	}
	want := target{prefill: 1, decode: 1, rolling: true}
	require.NotEmpty(t, r.stranded(want))
	decoder := r.service.Status.Components[api.DecoderComponent].Lifecycle
	decoder.ServingReplicas = 1
	require.Empty(t, r.stranded(want), "the only decoder is waiting for nodes")
	decoder.ServingReplicas = 0
	setCondition(r.pods["leader"], query.ServingConditionType, corev1.ConditionFalse)
	require.Empty(t, r.stranded(want), "the prefill leader has left traffic while its PodReady condition is still true")
}

func TestDirectedOrderEventuallyReleasesAnOldDecoder(t *testing.T) {
	p := readyMember("leader")
	p.Labels[constants.OMEComponentLabel] = string(api.DecoderComponent)
	p.Labels[query.LabelInstanceIdx] = "0"
	p.Spec.Containers[0].Image = v1Image
	leaving := []*corev1.Pod{p}
	r := &roll{split: true, firstBatch: 1, pods: map[types.UID]*corev1.Pod{p.UID: p}}
	now := time.Now()
	require.Empty(t, r.splitOrder(now, []*corev1.Pod{p}))
	release := r.splitUntil
	require.Empty(t, r.splitOrder(release.Add(-time.Nanosecond), []*corev1.Pod{p}))
	require.Equal(t, release, r.splitUntil)
	require.Equal(t, leaving, r.splitOrder(release, leaving))
	require.False(t, r.split)
}
