package workload_test

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/drain"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestReconcile_EvictedSourceKeepsItsReplacementUntilItReceivesTraffic(t *testing.T) {
	for _, tc := range []struct {
		name     string
		gang     bool
		replicas int32
	}{
		{"four single pods", false, 4},
		{"two gangs", true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkEvictedSourceRecovery(t, tc.gang, tc.replicas)
		})
	}
}

func checkEvictedSourceRecovery(t *testing.T, gang bool, replicas int32) {
	t.Helper()
	h := offTargetCrashHarness(t, gang, types.UpdateStrategySurgeThenDrain, 1, 1, types.RestartPolicyNone, replicas)
	h.atomicStatus, h.routed = true, true
	h.stepFloor, h.stepCap = 5*time.Second, 5*time.Second
	h.setTarget(h.revFixed, fixedImage)
	replacement := waitForSurgePod(t, h)
	h.readinessFails[replacement.UID] = true
	h.losePod(routedPodOnImage(h, 0, goodImage))
	h.lifecycle.UpdateStrategy.Type = types.UpdateStrategyRecreatePod
	h.setTarget(h.revFixed, fixedImage)
	h.step()

	// The kubelet sees a healthy replacement before its Service can send it requests.
	h.routed = false
	delete(h.readinessFails, replacement.UID)
	index := instanceIndexOf(replacement)
	if !h.run(8, func() bool {
		pod := routedPodOnImage(h, index, fixedImage)
		return pod != nil && pod.UID == replacement.UID && podreadiness.ReadyAndServing(pod)
	}) {
		t.Fatal("the original replacement did not become Ready")
	}
	service := query.RoutedServiceForPod(recoveryOwner, h.component, replacement)
	listed, err := drain.IsPodInRotation(t.Context(), h.c, recoveryNS, service, replacement)
	if err != nil || listed {
		t.Fatalf("the replacement must still be waiting for its endpoint, listed=%t err=%v", listed, err)
	}
	for range 2 {
		h.step()
		for i := int32(1); i < h.replicas; i++ {
			if !h.untouchedOn(i, h.revV1) {
				t.Fatalf("instance %d started while the replacement had no endpoint", i)
			}
		}
		if h.hold == nil || h.hold.Gate != types.RolloutHoldGateBudget || !strings.Contains(h.hold.Reason, "Instance 0") {
			t.Fatalf("the outage limit should name instance 0, got %+v", h.hold)
		}
	}
	h.routed = true
	if !h.run(10, func() bool { return !h.untouchedOn(1, h.revV1) }) {
		t.Fatal("the next instance still waits after the Service lists the replacement")
	}
	if pod := routedPodOnImage(h, index, fixedImage); pod == nil || pod.UID != replacement.UID {
		t.Fatal("the rollout discarded the replacement it had already started")
	}
}

func waitForSurgePod(t *testing.T, h *recoveryHarness) *corev1.Pod {
	t.Helper()
	var pod *corev1.Pod
	if !h.run(20, func() bool {
		row := h.instance(0)
		if types.StateOf(row) != types.StateUpdateSurge {
			return false
		}
		index := row.Index
		if row.Operation.SurgeIndex != nil {
			index = *row.Operation.SurgeIndex
		}
		pod = routedPodOnImage(h, index, fixedImage)
		return pod != nil
	}) {
		t.Fatal("instance 0 never started its version 2 replacement")
	}
	return pod
}

func TestReconcile_OneEvictedGangUsesOneOfTwoAllowedOutages(t *testing.T) {
	h := offTargetCrashHarness(t, true, types.UpdateStrategySurgeThenDrain, 1, 2, types.RestartPolicyNone, 4)
	h.atomicStatus, h.routed = true, true
	h.stepFloor, h.stepCap = 5*time.Second, 5*time.Second
	h.setTarget(h.revFixed, fixedImage)
	replacement := waitForSurgePod(t, h)
	h.readinessFails[replacement.UID] = true
	h.losePod(routedPodOnImage(h, 0, goodImage))
	h.lifecycle.UpdateStrategy.Type = types.UpdateStrategyRecreatePod
	h.setTarget(h.revFixed, fixedImage)
	h.step()
	row := h.instance(1)
	if row == nil || types.StateOf(row) != types.StateUpdateDrain {
		t.Fatalf("the second outage slot should let gang 1 start, got %+v", row)
	}
	if !h.untouchedOn(2, h.revV1) || !h.untouchedOn(3, h.revV1) {
		t.Fatal("the two remaining gangs must keep serving version 1")
	}
}

func TestReconcile_OnlyTheIntendedLiveReplacementCanFreeTheOutageSlot(t *testing.T) {
	for _, tc := range []struct {
		name           string
		onWrongVersion bool
		requireRoute   bool
		omitRevision   bool
		phase          corev1.PodPhase
	}{
		{name: "another version at the replacement name", onWrongVersion: true, phase: corev1.PodRunning},
		{name: "failed replacement with an old Ready condition", phase: corev1.PodFailed},
		{name: "routing Service still being created", requireRoute: true, phase: corev1.PodRunning},
		{name: "replacement missing its routing label", requireRoute: true, omitRevision: true, phase: corev1.PodRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := []types.InstanceStatus{servingRow(0), servingRow(1)}
			f := budgetFixture(t, rows, 2, []int32{1})
			f.in.RequireRoutedEndpoint = tc.requireRoute
			now := f.clk.Now()
			rows[0].Phase, rows[0].TargetRevision = types.InstancePhaseUpdating, f.target.Name
			rows[0].Operation = &types.InstanceOperation{
				Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge, ID: "update-0",
				Strategy: types.UpdateStrategySurgeThenDrain, TargetRevision: f.target.Name,
				StartedAt: metav1.NewTime(now), Deadline: metav1.NewTime(now.Add(time.Hour)),
			}
			version := query.RevisionFromName(f.target.Name).Hash()
			if tc.onWrongVersion {
				version = query.RevisionFromName(rows[0].RunningRevision).Hash()
			}
			pod := liveEnginePod(f.in.Key.OwnerName, f.in.Key.Namespace, 0, 1, version, now)
			if tc.omitRevision {
				delete(pod.Labels, query.LabelRevisionHash)
			}
			pod.Status = servingEnginePod(0).Status
			pod.Status.Phase = tc.phase
			if err := f.c.Create(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			f.pass()
			requireBudgetHoldOnServingInstance(t, f, 1)
		})
	}
}

func routedPodOnImage(h *recoveryHarness, index int32, image string) *corev1.Pod {
	for _, pod := range h.podsOfOnImage(index, image) {
		if query.RoutedRunner(pod) {
			return pod
		}
	}
	return nil
}

// While an evicted pod shuts down, its peer can start within the surge budget.
// The lost instance can rebuild once the old pod's name is free.
func TestReconcile_EvictedPromotedPodFreesTheSurgeSlot(t *testing.T) {
	h := offTargetCrashHarness(t, false, types.UpdateStrategySurgeThenDrain, 1, 0, types.RestartPolicyRecreateInstance, 4)
	h.atomicStatus, h.routed = true, true
	h.stepFloor, h.stepCap = 5*time.Second, 5*time.Second
	h.podGrace = 30 * time.Second
	h.setTarget(h.revFixed, fixedImage)
	if !h.run(60, func() bool {
		row := h.instance(0)
		return row.RunningRevision == h.revFixed.Name && row.Phase == types.InstancePhaseReady && row.Operation == nil
	}) {
		h.dumpState("never promoted")
		t.Fatal("instance 0 never reached Ready on version 2")
	}
	pods := h.podsOf(0)
	if len(pods) != 1 {
		t.Fatalf("instance 0 should run one live pod, got %d", len(pods))
	}
	evicted := pods[0]
	h.losePod(evicted)
	h.stillStopping = map[string]int{evicted.Name: 100}
	for range 4 {
		h.step()
		if h.hold != nil && h.hold.Gate == types.RolloutHoldGateBudget && strings.Contains(h.hold.Reason, "surge budget") &&
			strings.Contains(h.hold.Reason, "Instance 0") {
			t.Fatalf("the surge budget must not charge the evicted instance: %s", h.hold.Reason)
		}
	}
	if !h.run(8, func() bool {
		row := h.instance(1)
		return row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate
	}) {
		h.dumpState("peer never surged")
		t.Fatal("instance 1 never opened its surge beside the terminating pod")
	}
	delete(h.stillStopping, evicted.Name)
	if !h.run(80, func() bool { return h.settledOn(h.revFixed, h.replicas) }) {
		h.dumpState("never settled")
		t.Fatal("the roll never finished after the evicted pod was gone")
	}
}

func TestReconcile_ExtraTerminatingPodCountsAgainstSurge(t *testing.T) {
	key := minimalInput(t).Key
	now := time.Now().UTC()
	deadline := now.Add(terminatingSurgeGrace)
	old := terminatingEnginePod(key.OwnerName, key.Namespace, 0, 0, "priorrev", deadline, terminatingSurgeGrace)
	current := terminatingEnginePod(key.OwnerName, key.Namespace, 0, 1, "newtarget", deadline, terminatingSurgeGrace)
	old.Status.Phase = corev1.PodRunning
	current.Status = servingEnginePod(0).Status
	rows := []types.InstanceStatus{servingRow(0), servingRow(1)}
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{1}, old, current)
	f.clk.SetTime(now)
	rows[0].RunningRevision = f.target.Name
	rows[0].ActiveOrdinal = 1
	rows[0].PodCount = 2
	rows[0].ServingPodCount = 0

	f.pass()
	if pods := f.listedPods(); len(pods) != 3 {
		t.Fatalf("two single-pod instances with room for one extra must list three pods, got %v", pods)
	}
	if row := f.in.ObservedState.Instance(1); row.Operation != nil {
		t.Fatalf("instance 1 started while instance 0 still had an extra pod: %+v", row.Operation)
	}

	f.removePod(old)
	f.pass()
	if row := f.in.ObservedState.Instance(1); row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
		t.Fatalf("instance 1 must start after the extra pod leaves, got %+v", row.Operation)
	}
}
