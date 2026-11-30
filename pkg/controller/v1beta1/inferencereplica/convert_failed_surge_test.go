package inferencereplica

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestFailedSurgesRespectReservedCapacity(t *testing.T) {
	for _, tc := range []struct {
		name      string
		component int32
		group     int32
		paused    bool
		want      int
	}{
		{name: "group allows one extra instance", component: 2, group: 1, want: 1},
		{name: "component allows one extra instance", component: 1, group: 2, want: 1},
		{name: "both slots are free", component: 2, group: 2, want: 2},
		{name: "placement reserves all extra capacity", component: 2, group: 2, paused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const replicas = int32(2)
			engine := peerIR(v1beta1.EngineComponent, replicas, 0)
			componentLimit := intstr.FromInt32(tc.component)
			engine.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
				Type: v1beta1.UpdateStrategySurgeThenDrain, RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: &componentLimit},
			}}
			parent := mkRatioParent(25, 0, 0)
			parent.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
			parent.Spec.Rollout.Groups[0].MaintainRatio = nil
			groupLimit := intstr.FromInt32(tc.group)
			parent.Spec.Rollout.Groups[0].RollingUpdate.MaxSurge = &groupLimit
			withRecordedRun(parent)
			setParentGenStamp(engine, parent.Generation)
			if tc.paused {
				engine.Spec.PlacementExecution = &v1beta1.PlacementExecutionPolicy{
					PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a", PauseSurge: true,
				}
				engine.Spec.PlacementReplicaLimit = ptr.To(replicas)
			}
			objects := []client.Object{engine}
			prior := engine.Name + "-aaaaaaaa"
			engine.Status.CurrentRevision = prior
			for index := range replicas {
				engine.Status.InstanceStatuses = append(engine.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
					Index: index, Incarnation: 1, Phase: v1beta1.OMENativeInstanceFailed,
					RunningRevision: prior, PodCount: 1,
				})
				pod := podForIR(engine, index, string(v1beta1.RunnerNameDefault), 0, false, false)
				pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(prior).Hash()
				pod.Status.Phase = corev1.PodRunning
				objects = append(objects, pod)
			}
			r, c := newReconciler(t, objects...)
			target := specTargetRevision(engine)
			input := r.buildReconcileInput(t.Context(), engine, engine.Spec.Runners, parent, nil, nil, lifecycleSettings{}, 0, coordination.GroupDefaults{})
			r.wireCoordinationGates(t.Context(), &input, engine, parent, coordination.GroupDefaults{}, target)
			plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, input.DesiredSpec, input.ObservedState)
			if err != nil {
				t.Fatal(err)
			}
			deps := workloadtypes.Deps{Client: c, APIReader: c, Expectations: workloadtypes.NewExpectations()}
			if _, err := workload.Reconcile(t.Context(), deps, input, plan, target); err != nil {
				t.Fatal(err)
			}
			var opened int
			fresh := &v1beta1.InferenceReplica{}
			if _, err := irstatus.GetDecoded(t.Context(), r.liveReader(), client.ObjectKeyFromObject(engine), fresh); err != nil {
				t.Fatal(err)
			}
			for _, row := range fresh.Status.InstanceStatuses {
				if row.Operation != nil && row.Operation.Step == workloadtypes.UpdateStepSurge {
					opened++
				}
			}
			if opened != tc.want {
				t.Errorf("OME opened %d replacements for %d Failed instances, want %d", opened, replicas, tc.want)
			}
		})
	}
}
