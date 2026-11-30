package workload_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Read the stored retry record at each pod write. A hold and a create can
// both land between two observations of the same rollout.
type retryPodCreates struct {
	client.Client
	h         *recoveryHarness
	revision  string
	created   map[types.UID]string
	afterHold []string
}

func (c *retryPodCreates) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod.Labels[query.LabelRevisionHash] != query.RevisionFromName(c.revision).Hash() {
		return c.Client.Create(ctx, obj, opts...)
	}
	held := c.h.heldOn(c.revision)
	if err := c.Client.Create(ctx, obj, opts...); err != nil {
		return err
	}
	if _, seen := c.created[pod.UID]; seen || pod.UID == "" {
		c.h.t.Fatalf("pod %s has a missing or repeated UID %q", pod.Name, pod.UID)
	}
	c.created[pod.UID] = pod.Labels[query.LabelRunner]
	if held {
		c.afterHold = append(c.afterHold, pod.Name)
	}
	return nil
}

func (c *retryPodCreates) checkCounts(t *testing.T, gangs int32, wantLeaders int) {
	t.Helper()
	leaders := 0
	for _, runner := range c.created {
		if runner == workloadtypes.RunnerLeader {
			leaders++
		}
	}
	t.Logf("%d gangs created %d version 2 leaders and %d pods after the hold", gangs, leaders, len(c.afterHold))
	if len(c.afterHold) != 0 || leaders != wantLeaders || len(c.created) != 2*wantLeaders {
		t.Fatalf("want %d leaders, one worker each, and zero pods after the hold, got %d leaders, %d pods in all, late pods %v",
			wantLeaders, leaders, len(c.created), c.afterHold)
	}
}

func rollingGangsWithCrashingLeaders(t *testing.T, gangs int32, stepsToExit int) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarnessFor(t, true, constants.MainContainerName)
	h.clk.SetTime(h.clk.Now().Truncate(time.Second))
	h.replicas = gangs
	h.routed, h.atomicStatus = true, true
	h.lifecycle.RestartPolicy = ptr.To(workloadtypes.RestartPolicyRecreateInstance)
	h.useRollingBudget(workloadtypes.UpdateStrategyRecreatePod)
	h.crashEverySet = true
	h.crashExitCode = ptr.To(int32(0))
	h.crashAfterServed = stepsToExit
	h.kubeletLag = 100 * time.Millisecond
	h.stepFloor = 20*time.Second/time.Duration(stepsToExit) - h.kubeletLag
	h.stepCap = h.stepFloor
	h.stuckGrace = time.Minute
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: 5 * time.Second, MaxDelay: 20 * time.Second, Multiplier: 2}
	if !h.run(90, func() bool { return h.settledOn(h.revV1, gangs) }) {
		t.Fatal("the gangs did not settle on version 1")
	}
	h.step()
	h.desired.PodSpec = h.podSpec(crashOnceAfterServingImage)
	h.target = desiredRevisionForTest(t, h.c, h.buildInput())
	return h
}

func TestReconcile_NoPodStartsAfterThePassHoldsItsRevision(t *testing.T) {
	for _, tc := range []struct {
		gangs       int32
		stepsToExit int
		wantLeaders int
	}{{2, 4, 8}, {4, 8, 11}} {
		t.Run(fmt.Sprintf("%d gangs", tc.gangs), func(t *testing.T) {
			h := rollingGangsWithCrashingLeaders(t, tc.gangs, tc.stepsToExit)
			writes := &retryPodCreates{Client: h.c, h: h, revision: h.target.Name, created: make(map[types.UID]string)}
			h.c = writes
			if !h.run(200, func() bool { return h.heldOn(writes.revision) }) {
				t.Fatal("version 2 never reached Held")
			}
			podsAtEndOfPass := len(writes.created)
			if tc.gangs == 4 {
				row := h.instance(2)
				if row == nil || row.Phase != workloadtypes.InstancePhaseFailed || row.Operation != nil {
					t.Errorf("gang 2 still has an open repair when the pass that stored the hold ends: %+v", row)
				}
			}
			for range 24 {
				h.step()
			}
			if added := len(writes.created) - podsAtEndOfPass; added != 0 {
				t.Errorf("created %d more version 2 pods in the 24 passes following the hold", added)
			}
			b := h.findBlock(writes.revision)
			if b == nil || b.State != workloadtypes.RetryBlockHeld || b.AttemptsStarted != 3 || len(h.heldWarnings) != 1 {
				t.Fatalf("want one warning and version 2 held after three failures, got record %+v and warnings %v", b, h.heldWarnings)
			}
			writes.checkCounts(t, tc.gangs, tc.wantLeaders)
			h.setTarget(h.revV1, goodImage)
			if !h.run(200, func() bool { return h.settledOn(h.revV1, tc.gangs) }) {
				t.Fatal("the gangs did not recover after restoring version 1")
			}
		})
	}
}
