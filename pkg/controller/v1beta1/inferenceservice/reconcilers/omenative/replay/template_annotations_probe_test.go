package replay

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
)

const failingCheck = `[ -z "$TEST_UNREADY" ] && [ ! -e /tmp/unready ] && wget -q -O /dev/null -T 2 http://127.0.0.1:8080/never-ready`

const pushWithProbe = `scenario: push-with-a-failing-prefill-probe
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1, autoSync: true}
    components:
      engine:
        replicas: 12
        annotations: {ome.io/deploymentMode: OMENative}
        instanceReadyTimeout: 90s
        updateStrategy: {type: RecreatePod, rollingUpdate: {maxUnavailable: 10%, maxSurge: 0}}
      decoder:
        replicas: 8
        annotations: {ome.io/deploymentMode: OMENative}
        instanceReadyTimeout: 90s
        updateStrategy: {type: RecreatePod, rollingUpdate: {maxUnavailable: 10%, maxSurge: 0}}
    groups:
      - {components: [engine, decoder], rollingUpdate: {}, maintainRatio: {tolerance: 5}}
  replicas:
    engine: {nodeName: node-a}
    decoder: {nodeName: node-b}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.templateAnnotations:
          annotations: {engine: {example.com/rev: v2}, decoder: {example.com/rev: v2}}
          readinessProbes:
            engine: {exec: {command: [sh, -c, '` + failingCheck + `']}, periodSeconds: 2, failureThreshold: 2}
`

func TestTemplatePushWritesThePrefillProbeAndRepairsIt(t *testing.T) {
	walk := withRecreateTicks(pushWithProbe, nil, []string{recreateStart}, []string{oldEngineGone}, []string{newEnginePod})
	walk += `  - tick: 7
    events:
      - spec.templateAnnotations:
          annotations: {engine: {example.com/rev: v3}, decoder: {example.com/rev: v3}}
          readinessProbes: {engine: null}
          groups: [{components: [engine, decoder], rollingUpdate: {}, maintainRatio: {tolerance: 20}}]
  - tick: 8
`
	var views []TickView
	_, err := runWalk(t, walk, func(view TickView) {
		checkProbePodNodes(t, view)
		views = append(views, view)
	})
	require.NoError(t, err)
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	before, push, published, created, repair := views[0], views[1], views[2], views[5], views[6]
	probe := &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{
		Command: []string{"sh", "-c", failingCheck},
	}}, PeriodSeconds: 2, FailureThreshold: 2}
	require.Len(t, before.Pods[engine], 12)
	require.Len(t, before.Pods[decoder], 8)
	require.Equal(t, before.Service.Generation+1, push.Service.Generation)
	require.Equal(t, before.Service.Spec.Rollout.Groups, push.Service.Spec.Rollout.Groups)
	require.NotNil(t, push.Service.Spec.Engine.Runner)
	require.Equal(t, probe, push.Service.Spec.Engine.Runner.ReadinessProbe)
	require.Nil(t, push.Service.Spec.Decoder.Runner)
	name := checkProbeProjection(t, engine, before, push, published, "v2", probe)
	checkProbeProjection(t, decoder, before, push, published, "v2", nil)
	old, pod := before.Pods[engine][0], created.Pods[engine][0]
	require.Equal(t, old.Name, pod.Name)
	require.NotEqual(t, old.UID, pod.UID)
	require.Equal(t, query.RevisionHashFromControllerRevisionName(name), pod.Labels[query.LabelRevisionHash])
	admitted := probe.DeepCopy()
	admitted.TimeoutSeconds = 1
	require.Equal(t, admitted, pod.Spec.Containers[0].ReadinessProbe)
	checkRecreatePodReadiness(t, created.Tick, pod, false, false)
	checkOtherProbePods(t, before.Pods[engine][1:], created.Pods[engine][1:])
	checkOtherProbePods(t, before.Pods[decoder], created.Pods[decoder])
	require.Equal(t, push.Service.Generation+1, repair.Service.Generation)
	require.EqualValues(t, 20, *repair.Service.Spec.Rollout.Groups[0].MaintainRatio.Tolerance)
	checkProbeProjection(t, engine, created, repair, views[7], "v3", nil)
	checkProbeProjection(t, decoder, created, repair, views[7], "v3", nil)
	require.Equal(t, pod.UID, repair.Pods[engine][0].UID)
	require.Equal(t, admitted, repair.Pods[engine][0].Spec.Containers[0].ReadinessProbe)
}

func checkProbePodNodes(t *testing.T, view TickView) {
	t.Helper()
	for _, pods := range view.Pods {
		for _, pod := range pods {
			if pod.Status.Phase == corev1.PodRunning || isReady(pod) {
				require.NotEmpty(t, pod.Spec.NodeName, "tick %d pod %s", view.Tick, pod.Name)
			}
		}
	}
}

func checkProbeProjection(t *testing.T, c v1beta1.ComponentType, before, edit, published TickView, version string, probe *corev1.Probe) string {
	t.Helper()
	template := edit.Replicas[c].Spec.Runners[0].Template
	require.Equal(t, version, v1beta1.SpecOf(&edit.Service.Spec, c).Extension.Annotations["example.com/rev"])
	require.Equal(t, version, template.Annotations["example.com/rev"])
	require.Equal(t, probe, template.Spec.Containers[0].ReadinessProbe)
	old := before.Replicas[c].Status.UpdateRevision
	require.Equal(t, old, edit.Replicas[c].Status.UpdateRevision)
	name := published.Replicas[c].Status.UpdateRevision
	require.NotEmpty(t, name)
	require.NotEqual(t, old, name)
	for _, cr := range published.Revisions {
		if cr.Name == name {
			payload, err := revision.PayloadFromControllerRevision(cr)
			require.NoError(t, err)
			require.Equal(t, template.Annotations, payload.PodMeta.Annotations)
			require.Equal(t, probe, payload.PodSpec.Containers[0].ReadinessProbe)
			return name
		}
	}
	t.Fatalf("%s did not store revision %s", c, name)
	return ""
}

func checkOtherProbePods(t *testing.T, before, after []*corev1.Pod) {
	t.Helper()
	require.Len(t, after, len(before))
	for i, pod := range after {
		old := before[i]
		require.Equal(t, old.Name, pod.Name)
		require.Equal(t, old.UID, pod.UID, pod.Name)
		require.Equal(t, old.Labels[query.LabelRevisionHash], pod.Labels[query.LabelRevisionHash], pod.Name)
		require.Equal(t, old.Spec.Containers[0].ReadinessProbe, pod.Spec.Containers[0].ReadinessProbe, pod.Name)
	}
}

func TestTemplatePushKeepsTheGangLeadersProbeOnItsRevision(t *testing.T) {
	t.Run("a cached service with the same probe", checkCachedGangWithProbe)
	walk := strings.NewReplacer("replicas: 12", "replicas: 2\n        workers: 3",
		"replicas: 8", "replicas: 2\n        workers: 3", "tolerance: 5", "tolerance: 20").Replace(pushWithProbe)
	walk += `  - tick: 3
  - tick: 4
    events:
      - spec.planEdit[allGroupsRemoved]: {groups: []}
  - tick: 5
    events:
      - spec.templateAnnotations:
          readinessProbes: {engine: {httpGet: {path: /ready, port: 8080}}}
  - tick: 6
  - tick: 7
    events:
      - member.rollback: {component: engine}
  - tick: 8
`
	var views []TickView
	_, err := runWalk(t, walk, func(view TickView) {
		checkProbePodNodes(t, view)
		views = append(views, view)
	})
	require.NoError(t, err)
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	before, push, published, plan := views[0], views[1], views[2], views[3]
	require.Len(t, before.Pods[engine], 8)
	require.Len(t, before.Pods[decoder], 8)
	require.Nil(t, push.Service.Spec.Engine.Runner)
	leader := push.Service.Spec.Engine.Leader.Runner
	require.NotNil(t, leader)
	require.Equal(t, push.Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].Name, leader.Name)
	require.Equal(t, []string{"sh", "-c", failingCheck}, leader.ReadinessProbe.Exec.Command)
	require.Nil(t, push.Service.Spec.Engine.Worker.Runner)
	first := checkProbeProjection(t, engine, before, push, published, "v2", leader.ReadinessProbe)
	require.Equal(t, push.Service.Generation+1, plan.Service.Generation)
	require.Empty(t, plan.Service.Spec.GetRolloutGroups())
	require.Equal(t, leader, plan.Service.Spec.Engine.Leader.Runner)
	secondProbe := views[4].Service.Spec.Engine.Leader.Runner.ReadinessProbe
	require.Nil(t, secondProbe.Exec)
	require.Equal(t, "/ready", secondProbe.HTTPGet.Path)
	second := checkProbeProjection(t, engine, plan, views[4], views[5], "v2", secondProbe)
	require.NotEqual(t, first, second)
	for _, view := range views {
		for _, c := range []v1beta1.ComponentType{engine, decoder} {
			runners := view.Replicas[c].Spec.Runners
			require.Len(t, runners, 2)
			require.Equal(t, v1beta1.RunnerNameWorker, runners[1].Name)
			require.Nil(t, runners[1].Template.Spec.Containers[0].ReadinessProbe)
		}
		require.Nil(t, view.Replicas[decoder].Spec.Runners[0].Template.Spec.Containers[0].ReadinessProbe)
	}
	require.Nil(t, views[6].Service.Spec.Engine.Leader.Runner)
	require.Equal(t, before.Replicas[engine].Status.CurrentRevision, views[7].Replicas[engine].Status.UpdateRevision)
}

func TestTemplatePushChecksTheProbeWhenCreatingThePod(t *testing.T) {
	tests := []struct {
		name      string
		probe     string
		wantError string
	}{
		// The API server fills an unset probe timeout with 1 and refuses a
		// probe that names zero or two actions, so the driver checks the same.
		{name: "timeout default", probe: "{exec: {command: ['false']}}"},
		{name: "missing handler", probe: "{periodSeconds: 2}", wantError: "readinessProbe"},
		{name: "two handlers", probe: "{exec: {command: ['false']}, httpGet: {path: /ready, port: 8080}}", wantError: "readinessProbe"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			start := strings.Index(pushWithProbe, "engine: {exec:")
			require.NotEqual(t, -1, start)
			walk := pushWithProbe[:start] + "engine: " + tc.probe + "\n"
			walk = withRecreateTicks(walk, nil, []string{recreateStart}, []string{oldEngineGone}, []string{newEnginePod})
			var views []TickView
			_, err := runWalk(t, walk, func(view TickView) { views = append(views, view) })
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Len(t, views, 5)
				return
			}
			require.NoError(t, err)
			engine := v1beta1.EngineComponent
			template := views[1].Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].ReadinessProbe
			require.Zero(t, template.TimeoutSeconds)
			probe := views[5].Pods[engine][0].Spec.Containers[0].ReadinessProbe
			require.EqualValues(t, 1, probe.TimeoutSeconds)
		})
	}
}

func TestTemplatePushRejectsAllPartsOfAnInvalidEdit(t *testing.T) {
	for _, field := range []string{
		"readinessProbes: {worker: {exec: {command: ['false']}}}",
		"groups: [{components: [engine, engine], rollingUpdate: {}}]",
	} {
		walk := templateEditWalk + "      - spec.templateAnnotations:\n          annotations: {engine: {release: two}}\n          " + field + "\n"
		scenario, err := Parse([]byte(walk), Vocabulary{})
		require.NoError(t, err)
		d, err := newDriver(t.Context(), scenario, Options{})
		require.NoError(t, err)
		before, err := d.liveService(t.Context())
		require.NoError(t, err)
		require.Error(t, d.apply(t.Context(), scenario.Timeline[1].Events[0]))
		after, err := d.liveService(t.Context())
		require.NoError(t, err)
		require.Equal(t, before, after)
		require.Equal(t, before.Spec, d.isvcSpec())
	}
}

func TestTemplatePushWaitsForTheReplicaToPublishBeforeRecreate(t *testing.T) {
	_, err := runWalk(t, withRecreateTicks(pushWithProbe, []string{recreateStart}), nil)
	require.ErrorContains(t, err, "already runs")
}

func TestTemplatePushCannotSettleANewProbeInPlace(t *testing.T) {
	walk := strings.Replace(templateEditWalk, "timeline:", `  replicas:
    engine: {nodeName: node-a}
    decoder: {nodeName: node-b}
    router: {nodeName: node-c}
timeline:`, 1) + `      - spec.templateAnnotations: {readinessProbes: {engine: {exec: {command: ['true']}}}}
  - tick: 3
  - tick: 4
    events:
      - ir.converged: {component: engine}
`
	_, err := runWalk(t, strings.Replace(walk, "InPlaceIfPossible", "InPlaceOnly", 1), nil)
	require.ErrorContains(t, err, "cannot change its readiness probe in place")
	var views []TickView
	_, err = runWalk(t, walk, func(view TickView) {
		checkProbePodNodes(t, view)
		views = append(views, view)
	})
	require.NoError(t, err)
	engine := v1beta1.EngineComponent
	for i, pod := range views[3].Pods[engine] {
		require.NotEqual(t, views[0].Pods[engine][i].UID, pod.UID)
		require.Equal(t, []string{"true"}, pod.Spec.Containers[0].ReadinessProbe.Exec.Command)
	}
}

func TestTemplatePushRestoresTheRuntimeProbe(t *testing.T) {
	walk := strings.Replace(pushWithProbe, "autoSync: true}", "autoSync: true, readinessProbe: {exec: {command: ['true']}}}", 1)
	walk = strings.ReplaceAll(walk, "replicas: 12", "replicas: 2\n        workers: 3")
	walk += `  - tick: 3
  - tick: 4
    events:
      - spec.templateAnnotations: {readinessProbes: {engine: null}, groups: null}
  - tick: 5
`
	var views []TickView
	_, err := runWalk(t, walk, func(view TickView) { views = append(views, view) })
	require.NoError(t, err)
	engine := v1beta1.EngineComponent
	base := &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"true"}}}}
	for _, view := range views {
		require.Equal(t, base, view.Replicas[engine].Spec.Runners[1].Template.Spec.Containers[0].ReadinessProbe)
		require.Equal(t, base, view.Replicas[v1beta1.DecoderComponent].Spec.Runners[0].Template.Spec.Containers[0].ReadinessProbe)
		for _, pod := range view.Pods[engine] {
			inherited := pod.Spec.Containers[0].ReadinessProbe
			require.NotNil(t, inherited)
			require.Equal(t, base.ProbeHandler, inherited.ProbeHandler)
		}
	}
	require.Equal(t, base, views[0].Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].ReadinessProbe)
	push := views[1].Service.Spec.Engine.Leader.Runner.ReadinessProbe
	checkProbeProjection(t, engine, views[0], views[1], views[2], "v2", push)
	require.Len(t, views[2].Service.Spec.GetRolloutGroups(), 1)
	require.Empty(t, views[3].Service.Spec.GetRolloutGroups())
	require.Nil(t, views[3].Service.Spec.Engine.Leader.Runner)
	checkProbeProjection(t, engine, views[2], views[3], views[4], "v2", base)
}

func TestTemplatePushResolvesTheServiceNameInTheProbe(t *testing.T) {
	walk := strings.ReplaceAll(pushWithProbe, failingCheck, "test -r /{{.Name}}")
	walk = withRecreateTicks(walk, nil, []string{recreateStart}, []string{oldEngineGone}, []string{newEnginePod})
	var views []TickView
	_, err := runWalk(t, walk, func(view TickView) { views = append(views, view) })
	require.NoError(t, err)
	engine := v1beta1.EngineComponent
	probe := views[1].Service.Spec.Engine.Runner.ReadinessProbe.DeepCopy()
	require.Equal(t, "test -r /{{.Name}}", probe.Exec.Command[2])
	probe.Exec.Command[2] = "test -r /" + views[1].Service.Name
	checkProbeProjection(t, engine, views[0], views[1], views[2], "v2", probe)
	created := views[5].Pods[engine][0].Spec.Containers[0].ReadinessProbe
	require.NotNil(t, created)
	require.Equal(t, probe.ProbeHandler, created.ProbeHandler)
	require.Equal(t, probe.PeriodSeconds, created.PeriodSeconds)
	require.Equal(t, probe.FailureThreshold, created.FailureThreshold)
}

func TestTemplatePushRestoresTheServingProbeOnSinglePods(t *testing.T) {
	command := strings.TrimSuffix(failingCheck, "never-ready")
	probe := "{exec: {command: [sh, -c, '" + command + "']}, periodSeconds: 2, failureThreshold: 2}"
	walk := strings.Replace(pushWithProbe, "autoSync: true}", "autoSync: true, readinessProbe: "+probe+"}", 1)
	walk = withRecreateTicks(walk, nil, []string{recreateStart}, []string{oldEngineGone}, []string{newEnginePod})
	walk += `  - tick: 7
    events:
      - spec.templateAnnotations: {annotations: {engine: {example.com/rev: v3}}, readinessProbes: {engine: null}}
  - tick: 8
`
	var views []TickView
	_, err := runWalk(t, walk, func(view TickView) { views = append(views, view) })
	require.NoError(t, err)
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	require.Len(t, views[0].Pods[engine], 12)
	require.Len(t, views[0].Pods[decoder], 8)
	before := views[0].Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0].ReadinessProbe
	require.NotNil(t, before)
	require.Equal(t, []string{"sh", "-c", command}, before.Exec.Command)
	for _, pods := range views[0].Pods {
		for _, pod := range pods {
			check := pod.Spec.Containers[0].ReadinessProbe
			require.NotNil(t, check)
			require.Equal(t, before.Exec, check.Exec, pod.Name)
		}
	}
	created := views[5].Pods[engine][0]
	require.Equal(t, failingCheck, created.Spec.Containers[0].ReadinessProbe.Exec.Command[2])
	require.Nil(t, views[6].Service.Spec.Engine.Runner)
	checkProbeProjection(t, engine, views[5], views[6], views[7], "v3", before)
	require.Equal(t, created.UID, views[7].Pods[engine][0].UID)
	require.Equal(t, created.Spec.Containers[0].ReadinessProbe, views[7].Pods[engine][0].Spec.Containers[0].ReadinessProbe)
}

func checkCachedGangWithProbe(t *testing.T) {
	t.Helper()
	const steps = `  - tick: 2
    events: [{spec.templateAnnotations: {readinessProbes: {engine: {exec: {command: ['true']}}}}}]
  - tick: 3
  - tick: 4
    events: [{ir.converged: {component: engine}}]
  - tick: 5
    events:
      - replica.targetBumped[runtime]: {component: engine, image: example.com/runtime:v2}
`
	const start = `  - tick: 6
    events: [{member.surgePodCreated: {component: engine, index: 0, replacement: 2}}]
`
	seed := strings.Replace(runtimeGang, "workers: 1,", "workers: 1, env: [{name: SERVICE, value: '{{.Name}}'}],", 1)
	for _, cache := range []string{"", "      - ctrl.staleRead: {}\n"} {
		views := recreateViews(t, seed+steps+cache+start)
		for _, name := range []string{"svc-a-engine-2-leader-0", "svc-a-engine-2-worker-0"} {
			pod := enginePods(views[5])[name]
			if pod == nil || pod.Spec.Containers[0].Image != "example.com/runtime:v2" {
				t.Fatalf("tick 6 must start %s on the new runtime image", name)
			}
		}
		leader := enginePods(views[5])["svc-a-engine-2-leader-0"].Spec.Containers[0]
		if leader.ReadinessProbe == nil || !hasEnv(leader.Env, "SERVICE", views[5].Service.Name) {
			t.Error("the replacement leader must keep its readiness probe and rendered environment")
		}
	}
}
