package workload_test

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestReconcile_ServingLeaderRepairWaitsForAnotherGangsSurge(t *testing.T) {
	for _, test := range []struct {
		name         string
		sourceServes bool
	}{
		{"source leader lost", false},
		{"source leader still serves", true},
	} {
		t.Run(test.name, func(t *testing.T) { checkRepairBesideSurge(t, test.sourceServes) })
	}
}

func checkRepairBesideSurge(t *testing.T, sourceServes bool) {
	t.Helper()
	one := intstr.FromInt32(1)
	in, plan, peers := gangCrashLoopFixture(t, 2, &one, 1)
	replacement := int32(2)
	source := &in.ObservedState.InstanceStatuses[0]
	source.Phase = types.InstancePhaseUpdating
	source.RunningRevision = servingRow(0).RunningRevision
	source.TargetRevision = crashLoopRepairRevision
	now := time.Now()
	source.Operation = &types.InstanceOperation{
		Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge, Strategy: types.UpdateStrategySurgeThenDrain,
		TargetRevision: source.TargetRevision, SurgeIndex: &replacement,
		StartedAt: metav1.NewTime(now), LastProgressAt: metav1.NewTime(now), Deadline: metav1.NewTime(now.Add(time.Hour)),
	}
	// Gang 1 can still receive traffic while its worker keeps restarting.
	pods := append([]client.Object{gangPod(servingEnginePod(0), "worker")}, peers[2:]...)
	if sourceServes {
		pods = append(pods, gangPod(servingEnginePod(0), "leader"))
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pods...).Build()
	store := installRepairStore(&in)
	rec := record.NewFakeRecorder(16)
	deps := types.Deps{Client: c, APIReader: c, Recorder: rec, Expectations: types.NewExpectations()}

	if _, err := workload.Reconcile(t.Context(), deps, in, plan, crashLoopRepairTarget()); err != nil {
		t.Fatal(err)
	}
	if sourceServes {
		if countRestarting(store, 2) != 1 {
			t.Fatal("gang 1 did not start its repair while gang 0 served")
		}
		return
	}
	if row := store.status(1); row.Phase != types.InstancePhaseReady || row.Operation != nil {
		t.Fatalf("gang 1 started a repair while gang 0 had no serving leader: %+v", row.Operation)
	}
	assertRepairHeld(t, rec, "Instance 0 not serving")
}
