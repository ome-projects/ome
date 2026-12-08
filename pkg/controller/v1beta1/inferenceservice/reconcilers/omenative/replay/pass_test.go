package replay

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestServiceRequeuesWhenReplicaStatusWritesKeepConflicting(t *testing.T) {
	for _, tc := range []struct {
		name         string
		refuseUpdate bool
	}{
		{"only the status write fails", false},
		{"a replica update also fails", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trace := replayReplicaStatusConflict(t, tc.refuseUpdate)
			require.Equal(t, retry.DefaultRetry.Steps, strings.Count(trace, "tick=2 isvc status-conflict name=svc-a stage=aggregate write=1"))
			require.NotContains(t, trace, "tick=2 flush ")
			require.Contains(t, trace, "tick=3 pass result=none\n")
			if tc.refuseUpdate {
				require.Regexp(t, `(?m)^tick=2 pass result=none err:[^\n]*replica update denied$`, trace)
				return
			}
			require.Contains(t, trace, "tick=2 pass result=requeue\n")
		})
	}
}

func replayReplicaStatusConflict(t *testing.T, refuseUpdate bool) string {
	t.Helper()
	const scenario = `scenario: service-status-conflict
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: "runner:v1"}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: "runner:v2"}
      - api.conflict: {write: 1, count: %d}
  - tick: 3
    events:
      - ctrl.resync
`
	s, err := Parse([]byte(fmt.Sprintf(scenario, retry.DefaultRetry.Steps)), Vocabulary{})
	require.NoError(t, err)
	ctx := t.Context()
	d, err := newDriver(ctx, s, Options{})
	require.NoError(t, err)
	require.NoError(t, d.runTick(ctx, s.Timeline[0]))
	if refuseUpdate {
		d.cluster.armRejection("patch", "inferencereplicas", 1, errors.New("replica update denied"), "replica update")
	}
	for _, tick := range s.Timeline[1:] {
		require.NoError(t, d.runTick(ctx, tick))
	}
	return d.trace.String()
}

const decoderWorkerLossWalk = `scenario: one-worker-out
cells: ["run/example-cell"]
initial:
  replicas:
    engine: {nodeName: node-a}
    decoder: {nodeName: node-b}
  service:
    components:
      engine: {replicas: 17, workers: 1, image: "runner:v1", restartPolicy: None, updateStrategy: {type: RecreatePod, rollingUpdate: {maxUnavailable: 4, maxSurge: 0}}}
      decoder: {replicas: 5, workers: 3, image: "runner:v1", restartPolicy: None, updateStrategy: {type: RecreatePod, rollingUpdate: {maxUnavailable: 1, maxSurge: 0}}}
    groups:
      - components: [engine, decoder]
        rollingUpdate: {maxUnavailable: 1, maxSurge: 0}
        maintainRatio: {tolerance: 5}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: "runner:v2"}
      - spec.revision[new]: {component: decoder, image: "runner:v2"}
  - tick: 3
  - tick: 4
    events:
      - member.capacityLost[oldRevision]: {component: decoder, index: 4, runner: worker, ordinal: 2, gone: %t, containersOnly: %t}
      - ir.stale: {component: decoder, lag: status}
`

func TestAWorkerLossSpendsTheDecoderDrainBudget(t *testing.T) {
	for _, tc := range []struct {
		name string
		gone bool
	}{{"deleted", true}, {"unready", false}} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Parse([]byte(fmt.Sprintf(decoderWorkerLossWalk, tc.gone, !tc.gone)), Vocabulary{})
			require.NoError(t, err)
			var view TickView
			d, err := newDriver(t.Context(), s, Options{
				Observer:      func(v TickView) { view = v },
				UpdatePreview: &UpdatePreviewOptions{Component: v1beta1.DecoderComponent},
			})
			require.NoError(t, err)
			for _, tick := range s.Timeline {
				require.NoError(t, d.runTick(t.Context(), tick))
				require.Equal(t, tick.Tick, view.Tick)
				checkDecoderBeforePublication(t, view, tc.gone)
			}
			checkDecoderAfterPublication(t, d, view)
		})
	}
}

func checkDecoderBeforePublication(t *testing.T, view TickView, gone bool) {
	t.Helper()
	ir := view.Replicas[v1beta1.DecoderComponent]
	require.Equal(t, int32(5), ir.Status.ReadyReplicas)
	require.Equal(t, int32(5), ir.Status.ServingReplicas)
	checkDecoderServiceCount(t, view.Service, 5, "All Instances are Ready")

	const worker = "svc-a-decoder-4-worker-2"
	var present, serving []string
	for _, p := range view.Pods[v1beta1.DecoderComponent] {
		if view.Tick == 4 && !gone && p.Name == worker {
			require.False(t, podreadiness.IsContainersReady(p))
			require.False(t, podreadiness.IsPodReady(p))
			require.True(t, podreadiness.IsServing(p), "the worker's probe cannot close OME's serving gate")
		}
		present = append(present, p.Name)
		if podreadiness.ReadyAndServing(p) {
			serving = append(serving, p.Name)
		}
	}
	starts := view.UpdatePreview.Starts
	t.Logf("service pass %d, %d/%d decoder pods serving, replica 5/5, service 5/5, starts %v, hold %v",
		view.Tick, len(serving), len(present), starts, view.UpdatePreview.Hold)
	if view.Tick < 4 {
		require.Len(t, serving, 20)
		if view.Tick == 3 {
			checkDecoderDrain(t, starts, ir, 0)
		} else {
			require.Empty(t, starts)
		}
		return
	}
	require.Len(t, serving, 19)
	require.NotContains(t, serving, worker)
	require.Contains(t, serving, "svc-a-decoder-4-leader-0")
	if gone {
		require.Len(t, present, 19)
		require.NotContains(t, present, worker)
		checkDecoderDrain(t, starts, ir, 4)
		return
	}
	require.Len(t, present, 20)
	require.Contains(t, present, worker)
	require.Empty(t, starts, "decoder 4 lacks a ready worker, so another decoder cannot drain")
	require.NotNil(t, view.UpdatePreview.Hold)
	require.Contains(t, view.UpdatePreview.Hold.Reason, "Instance 4 needs a full gang serving on one version. Check its pods' readiness and version labels.")
	require.Equal(t, v1beta1.RolloutHoldGateBudget, view.UpdatePreview.Hold.Gate)
	require.Contains(t, view.UpdatePreview.Hold.Reason, "current 1, in-flight 0, would become 2")
}

func checkDecoderDrain(t *testing.T, starts []UpdateStart, ir *v1beta1.InferenceReplica, index int32) {
	t.Helper()
	require.Len(t, starts, 1)
	require.Equal(t, index, starts[0].Index)
	require.Equal(t, types.UpdateStepDrain, starts[0].Step)
	require.NotEmpty(t, ir.Status.UpdateRevision)
	require.NotEqual(t, ir.Status.CurrentRevision, ir.Status.UpdateRevision)
	require.Equal(t, ir.Status.UpdateRevision, starts[0].Target)
}

func checkDecoderAfterPublication(t *testing.T, d *driver, view TickView) {
	t.Helper()
	ctx := t.Context()
	cl, err := d.consultClient(ctx)
	require.NoError(t, err)
	pass, err := d.runReplicaPass(ctx, view.Replicas[v1beta1.DecoderComponent], cl, nil)
	require.NoError(t, err)
	require.Equal(t, int32(4), pass.status.ReadyReplicas)
	require.Equal(t, int32(4), pass.status.ServingReplicas)
	ready := meta.FindStatusCondition(pass.status.Conditions, "Ready")
	require.NotNil(t, ready)

	svc := &v1beta1.InferenceService{}
	key := client.ObjectKeyFromObject(view.Service)
	require.NoError(t, cl.Get(ctx, key, svc))
	checkDecoderServiceCount(t, svc, 5, "All Instances are Ready")
	t.Logf("replica pass, replica 4/4, Ready=%s %s %q, service 5/5", ready.Status, ready.Reason, ready.Message)
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{v1beta1.DecoderComponent: constants.OMENative}
	require.NoError(t, irprojector.AggregateIRStatus(ctx, cl, cl, svc, modes))
	require.NoError(t, cl.Get(ctx, key, svc))
	checkDecoderServiceCount(t, svc, 4, "4/5 Instances serving (min 4)")
	t.Log("next service pass, replica 4/4, service 4/4")
}

func checkDecoderServiceCount(t *testing.T, svc *v1beta1.InferenceService, want int32, message string) {
	t.Helper()
	side := svc.Status.Components[v1beta1.DecoderComponent].Lifecycle
	require.NotNil(t, side)
	require.Equal(t, want, side.ReadyReplicas)
	require.Equal(t, want, side.ServingReplicas)
	ready := svc.Status.GetCondition(v1beta1.DecoderReady)
	require.NotNil(t, ready)
	require.Equal(t, corev1.ConditionTrue, ready.Status)
	require.Equal(t, message, ready.Message)
}
