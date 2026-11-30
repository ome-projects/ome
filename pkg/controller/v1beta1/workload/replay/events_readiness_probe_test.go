package replay

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
)

func TestHealthyContainersWaitForEveryReadinessGate(t *testing.T) {
	now := DefaultOptions().Start
	pod := &corev1.Pod{}
	pod.Spec.ReadinessGates = []corev1.PodReadinessGate{
		{ConditionType: query.ServingConditionType},
		{ConditionType: "example.com/available"},
	}
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionTrue, now)
	setPodCondition(pod, query.ServingConditionType, corev1.ConditionTrue, now)
	reportPodReadinessGates(pod, now)
	require.Equal(t, corev1.ConditionFalse, findCondition(pod, corev1.PodReady).Status)

	for _, status := range []corev1.ConditionStatus{corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionUnknown} {
		setPodCondition(pod, pod.Spec.ReadinessGates[1].ConditionType, status, now)
		reportPodReadinessGates(pod, now)
		require.Equal(t, status == corev1.ConditionTrue, findCondition(pod, corev1.PodReady).Status == corev1.ConditionTrue)
		require.Equal(t, corev1.ConditionTrue, findCondition(pod, corev1.ContainersReady).Status)
	}
}

const twoPrefillGangs = `scenario: push-a-probe-to-the-prefill-leaders
arrows: [T-ready-recreate]
initial:
  currentRevision: current
  spec:
    replicas: 2
    workers: 3
    topologyKey: kubernetes.io/hostname
    image: registry.example.com/runtime:v1
    strategy: RecreatePod
    restartPolicy: RecreateInstanceOnPodRestart
    instanceReadyTimeout: 90s
    maxUnavailable: 10%
    maxSurge: "0"
  rows:
    - {index: 0, phase: Ready, runningRevision: current}
    - {index: 1, phase: Ready, runningRevision: current}
  pods:
    - {index: 0, runner: leader, node: node-a, ready: true, serving: true, routed: true}
    - {index: 0, runner: worker, ordinal: 0, node: node-a, ready: true, serving: true}
    - {index: 0, runner: worker, ordinal: 1, node: node-a, ready: true, serving: true}
    - {index: 0, runner: worker, ordinal: 2, node: node-a, ready: true, serving: true}
    - {index: 1, runner: leader, node: node-a, ready: true, serving: true, routed: true}
    - {index: 1, runner: worker, ordinal: 0, node: node-a, ready: true, serving: true}
    - {index: 1, runner: worker, ordinal: 1, node: node-a, ready: true, serving: true}
    - {index: 1, runner: worker, ordinal: 2, node: node-a, ready: true, serving: true}
timeline:
  - tick: 1
`

func TestRevisionPushWritesTheProbeOnlyOnTheLeader(t *testing.T) {
	d := mustDriver(t, twoPrefillGangs)
	before := readProtocolObjects(t, d)
	require.Len(t, before.pods.Items, 8)
	for _, pod := range before.pods.Items {
		require.NotEmpty(t, pod.Spec.NodeName, pod.Name)
	}
	probe := &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"false"}}},
		PeriodSeconds: 2, FailureThreshold: 2}
	steps := []struct {
		edit  string
		want  *corev1.Probe
		stage string
	}{
		{"annotations: {example.com/rev: v2}, readinessProbe: {exec: {command: ['false']}, periodSeconds: 2, failureThreshold: 2}", probe, "v2"},
		{"annotations: {example.com/rev: v3}", probe, "v3"},
		{"annotations: {example.com/rev: v3}, readinessProbe: null", nil, "v3"},
	}
	last := before.revisions.Items[0].Name
	for i, step := range steps {
		require.NoError(t, applyProtocolEvent(t, d, "spec.revision: {"+step.edit+"}"))
		edit := readProtocolObjects(t, d)
		require.Equal(t, before.replica.Generation+int64(i+1), edit.replica.Generation)
		require.Len(t, edit.replica.Spec.Runners, 2)
		for _, r := range edit.replica.Spec.Runners {
			require.Equal(t, step.stage, r.Template.Annotations["example.com/rev"])
			if r.Name == RunnerLeader {
				require.Equal(t, step.want, r.Template.Spec.Containers[0].ReadinessProbe)
			} else {
				require.Equal(t, RunnerWorker, string(r.Name))
				require.Nil(t, r.Template.Spec.Containers[0].ReadinessProbe)
			}
		}
		require.NoError(t, d.runTick(t.Context(), Tick{Tick: i + 1}))
		require.NotEqual(t, last, d.recordedTarget)
		cr := &appsv1.ControllerRevision{}
		require.NoError(t, d.cli.Get(t.Context(), client.ObjectKey{Namespace: d.opts.Namespace, Name: d.recordedTarget}, cr))
		payload, err := revision.PayloadFromControllerRevision(cr)
		require.NoError(t, err)
		require.Equal(t, step.want, payload.PodSpec.Containers[0].ReadinessProbe)
		require.Nil(t, payload.WorkerPodSpec.Containers[0].ReadinessProbe)
		last = d.recordedTarget
	}
}

func TestProbePushRebuildsOnePrefillGangAtATime(t *testing.T) {
	const events = `    events: [{clock.advance: 2m}]
  - tick: 2
    events:
      - spec.revision: {annotations: {example.com/rev: v2}, readinessProbe: {exec: {command: ['false']}}}
  - tick: 3
    events:
      - clock.advance: 5s
      - endpoint.rotationOut[source]: {pod: {index: 0, runner: leader}}
  - tick: 4
    events:
      - clock.advance: 5s
      - pod.deleted[source]: {pod: {index: 0, runner: leader}}
      - pod.deleted[source]: {pod: {index: 0, runner: worker, ordinal: 0}}
      - pod.deleted[source]: {pod: {index: 0, runner: worker, ordinal: 1}}
      - pod.deleted[source]: {pod: {index: 0, runner: worker, ordinal: 2}}
`
	walk := strings.Replace(twoPrefillGangs, "    strategy:", `    readinessProbe: {exec: {command: ['true']}}
    workerReadinessProbe: {exec: {command: ['true']}}
    strategy:`, 1)
	s, err := Parse([]byte(walk+events), Vocabulary{})
	require.NoError(t, err)
	d, err := newDriver(t.Context(), s, Options{})
	require.NoError(t, err)
	before := readProtocolObjects(t, d)
	for _, pod := range before.pods.Items {
		check := pod.Spec.Containers[0].ReadinessProbe
		require.NotNil(t, check, pod.Name)
		require.Equal(t, []string{"true"}, check.Exec.Command, pod.Name)
	}
	for _, tick := range s.Timeline {
		require.NoError(t, d.runTick(t.Context(), tick))
	}
	after := readProtocolObjects(t, d)
	require.Len(t, after.pods.Items, 8)
	newPods, newLeaders := 0, 0
	for i, pod := range after.pods.Items {
		old := before.pods.Items[i]
		require.Equal(t, old.Name, pod.Name)
		require.Equal(t, old.Labels[query.LabelInstanceIdx], pod.Labels[query.LabelInstanceIdx], pod.Name)
		require.Equal(t, old.Labels[query.LabelInstanceIdx] == "0", pod.UID != old.UID, pod.Name)
		probe := pod.Spec.Containers[0].ReadinessProbe
		if pod.UID == old.UID {
			require.Equal(t, old.Labels[query.LabelRevisionHash], pod.Labels[query.LabelRevisionHash])
			require.Equal(t, old.Spec.Containers[0].ReadinessProbe, probe, pod.Name)
			continue
		}
		newPods++
		require.Equal(t, query.RevisionHashFromControllerRevisionName(d.recordedTarget), pod.Labels[query.LabelRevisionHash])
		require.Equal(t, "v2", pod.Annotations["example.com/rev"])
		if pod.Labels[query.LabelRunner] == RunnerLeader {
			newLeaders++
			require.NotNil(t, probe)
			require.Equal(t, []string{"false"}, probe.Exec.Command)
			require.EqualValues(t, 1, probe.TimeoutSeconds)
		} else {
			require.Equal(t, old.Spec.Containers[0].ReadinessProbe, probe, pod.Name)
		}
	}
	require.Equal(t, 4, newPods)
	require.Equal(t, 1, newLeaders)
}

func TestRevisionPushKeepsTheWorkersReadinessProbe(t *testing.T) {
	walk := strings.Replace(twoPrefillGangs, "    workers: 3", `    workers: 3
    readinessProbe: {exec: {command: ['true']}}
    workerReadinessProbe: {httpGet: {path: /worker, port: 8080}}`, 1)
	d := mustDriver(t, walk)
	before := readProtocolObjects(t, d)
	worker := before.replica.Spec.Runners[1].Template.Spec.Containers[0].ReadinessProbe
	require.NotNil(t, worker)
	require.Equal(t, "/worker", worker.HTTPGet.Path)
	require.NoError(t, applyProtocolEvent(t, d, "spec.revision: {readinessProbe: {exec: {command: ['false']}}}"))
	after := readProtocolObjects(t, d)
	require.Equal(t, worker, after.replica.Spec.Runners[1].Template.Spec.Containers[0].ReadinessProbe)
	require.NoError(t, d.runTick(t.Context(), Tick{Tick: 1}))
	cr := &appsv1.ControllerRevision{}
	require.NoError(t, d.cli.Get(t.Context(), client.ObjectKey{Namespace: d.opts.Namespace, Name: d.recordedTarget}, cr))
	payload, err := revision.PayloadFromControllerRevision(cr)
	require.NoError(t, err)
	require.Equal(t, worker, payload.WorkerPodSpec.Containers[0].ReadinessProbe)
	require.Equal(t, []string{"false"}, payload.PodSpec.Containers[0].ReadinessProbe.Exec.Command)
}
