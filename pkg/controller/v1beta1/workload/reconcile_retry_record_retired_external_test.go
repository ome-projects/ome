package workload_test

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// One of four Instances cannot pull version 2. Scaling down retires it,
// and the next scale-up can build its replacement on version 2.
func TestRetryRecord_HeldRecordOfARetiredInstanceIsRemovedAndAScaleUpBuilds(t *testing.T) {
	shapes := []struct {
		name string
		gang bool
		pods int
	}{
		{name: "single pod", gang: false, pods: 1},
		{name: "gang of a leader and a worker", gang: true, pods: 2},
	}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			heldRecordOfARetiredInstanceIsRemoved(t, shape.gang, shape.pods)
		})
	}
}

func heldRecordOfARetiredInstanceIsRemoved(t *testing.T, gang bool, podsPerInstance int) {
	t.Helper()
	s := newRetiredRecordStory(t, gang, podsPerInstance)
	s.pushUntilHeld()
	s.scaleDownRetiresTheFailedInstance()
	s.recordGoesAndTheCurrentRevisionMoves()
	s.scaleUpBuildsAtThePushedRevision()
}

// Three healthy Instances keep their pods while the fourth fails and retires.
type retiredRecordStory struct {
	t               *testing.T
	h               *recoveryHarness
	pushed          string
	podsPerInstance int
	broken          int32
	faultOn         bool
	rollup          string
	emptiedFrom     string
	survivors       map[int32]types.UID
}

func newRetiredRecordStory(t *testing.T, gang bool, podsPerInstance int) *retiredRecordStory {
	t.Helper()
	h := offTargetCrashHarness(t, gang, workloadtypes.UpdateStrategyRecreatePod, 0, 2, workloadtypes.RestartPolicyRecreateInstance, 4)
	h.atomicStatus = true
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 2, InitialDelay: time.Minute, MaxDelay: 10 * time.Minute, Multiplier: 2}
	s := &retiredRecordStory{t: t, h: h, podsPerInstance: podsPerInstance, broken: 1, faultOn: true, rollup: h.currentRevision, survivors: map[int32]types.UID{}}
	s.pushed = h.pushRevision(correctedImage).Name
	return s
}

// Each pass reads the current revision that the previous pass would have published.
func (s *retiredRecordStory) readRollup() string {
	next := status.CurrentRevisionFor(s.h.irStatuses(), s.rollup, s.h.target.Name, s.h.blocks, s.emptiedFrom, s.h.podRevisions())
	s.emptiedFrom = status.WithdrawnRevisionAfter(s.emptiedFrom, s.rollup, next, s.h.target.Name)
	s.rollup = next
	return s.rollup
}

// A gang serves the pushed revision only when every member serves it.
func (s *retiredRecordStory) servingOnPushed(idx int32) bool {
	pods := s.h.podsOfOnImage(idx, correctedImage)
	if len(pods) != s.podsPerInstance {
		return false
	}
	for _, pod := range pods {
		if !podreadiness.IsServing(pod) {
			return false
		}
	}
	return true
}

// Keep the image pull failing until scale-down, and check the healthy Instances on every pass.
func (s *retiredRecordStory) eachPass() {
	s.t.Helper()
	if s.faultOn {
		for _, pod := range s.h.podsOfOnImage(s.broken, correctedImage) {
			s.h.wedgePod(pod, "ImagePullBackOff")
		}
	}
	if got := s.readRollup(); got == s.pushed && s.h.findBlock(s.pushed) != nil {
		s.h.dumpState("current revision")
		s.t.Fatalf("the current revision reads the pushed revision %s while its retry record still stands", s.pushed)
	}
	for idx, uid := range s.survivors {
		if !s.servingOnPushed(idx) {
			s.h.dumpState("serving lost")
			s.t.Fatalf("Instance %d stopped serving on the pushed revision", idx)
		}
		if got := s.h.podsOfOnImage(idx, correctedImage)[0].UID; got != uid {
			s.h.dumpState("pod replaced")
			s.t.Fatalf("Instance %d serves through a different pod than before the scale-down", idx)
		}
	}
}

// Three Instances serve version 2 when the fourth spends its last attempt.
func (s *retiredRecordStory) pushUntilHeld() {
	s.t.Helper()
	if !s.h.runWithInvariant(80, func() bool { return s.h.heldOn(s.pushed) }, s.eachPass) {
		s.h.dumpState("push")
		s.t.Fatalf("the pushed revision %s was never Held", s.pushed)
	}
	for _, idx := range []int32{0, 2, 3} {
		if !s.servingOnPushed(idx) {
			s.h.dumpState("push")
			s.t.Fatalf("Instance %d must serve on the pushed revision before the scale-down", idx)
		}
		s.survivors[idx] = s.h.podsOfOnImage(idx, correctedImage)[0].UID
	}
	if row := s.h.instance(s.broken); row == nil || row.Phase != workloadtypes.InstancePhaseFailed {
		s.h.dumpState("push")
		s.t.Fatalf("Instance %d must read Failed with the revision Held, got %+v", s.broken, row)
	}
}

// Scale-down must retire the failed Instance and preserve the three serving Instances.
func (s *retiredRecordStory) scaleDownRetiresTheFailedInstance() {
	s.t.Helper()
	s.h.replicas = 3
	s.h.setTarget(s.h.target, correctedImage)
	retired := func() bool {
		rows := s.h.irStatuses()
		if len(rows) != 3 || s.h.instance(s.broken) != nil || len(s.h.podsOf(s.broken)) != 0 {
			return false
		}
		for _, row := range rows {
			if row.Phase != workloadtypes.InstancePhaseReady {
				return false
			}
		}
		return true
	}
	if !s.h.runWithInvariant(40, retired, s.eachPass) {
		s.h.dumpState("scale-down")
		s.t.Fatalf("the scale-down never retired the failed Instance %d and left the three healthy ones Ready", s.broken)
	}
	s.faultOn = false
}

// The current revision can advance once the failed Instance and its record are gone.
func (s *retiredRecordStory) recordGoesAndTheCurrentRevisionMoves() {
	s.t.Helper()
	if !s.h.runWithInvariant(8, func() bool { return s.h.findBlock(s.pushed) == nil }, s.eachPass) {
		s.h.dumpState("record")
		s.t.Fatalf("the Held record of %s still stands 8 passes after the Instance that failed was retired, with every Instance left serving on it: %+v", s.pushed, *s.h.findBlock(s.pushed))
	}
	if got := s.readRollup(); got != s.pushed {
		s.h.dumpState("current revision")
		s.t.Fatalf("the current revision must move to the pushed revision %s once the record is gone, got %q", s.pushed, got)
	}
}

// The new Instance must serve version 2 after the operator restores the replica count.
func (s *retiredRecordStory) scaleUpBuildsAtThePushedRevision() {
	s.t.Helper()
	s.h.replicas = 4
	s.h.setTarget(s.h.target, correctedImage)
	built := func() bool {
		row := s.h.instance(s.broken)
		return row != nil && row.Phase == workloadtypes.InstancePhaseReady && s.servingOnPushed(s.broken)
	}
	if !s.h.runWithInvariant(20, built, s.eachPass) {
		s.h.dumpState("scale-up")
		s.t.Fatalf("the scale-up never built Instance %d at the pushed revision %s: %+v", s.broken, s.pushed, s.h.instance(s.broken))
	}
	if row := s.h.instance(s.broken); row.RunningRevision != s.pushed {
		s.t.Fatalf("Instance %d must run the pushed revision %s, got %+v", s.broken, s.pushed, row)
	}
	if s.h.findBlock(s.pushed) != nil {
		s.t.Fatalf("no retry record may stand on %s after the scale-up: %+v", s.pushed, *s.h.findBlock(s.pushed))
	}
	if got := s.readRollup(); got != s.pushed {
		s.t.Fatalf("the current revision must stay at the pushed revision %s after the scale-up, got %q", s.pushed, got)
	}
}

// With one unavailable Instance allowed, two still serve version 1 after
// scale-down. Their next attempt at version 2 still needs the held record.
func TestRetryRecord_HeldRecordStandsWhileAnInstanceIsStillOffTheTarget(t *testing.T) {
	const broken = int32(1)
	h := offTargetCrashHarness(t, false, workloadtypes.UpdateStrategyRecreatePod, 0, 1, workloadtypes.RestartPolicyRecreateInstance, 4)
	h.atomicStatus = true
	h.retryPolicy = &workloadtypes.RetryPolicy{MaxAttempts: 2, InitialDelay: time.Minute, MaxDelay: 10 * time.Minute, Multiplier: 2}
	pushed := h.pushRevision(correctedImage)
	fault := func() {
		for _, pod := range h.podsOfOnImage(broken, correctedImage) {
			h.wedgePod(pod, "ImagePullBackOff")
		}
	}
	if !h.runWithInvariant(80, func() bool { return h.heldOn(pushed.Name) }, fault) {
		h.dumpState("push")
		t.Fatalf("the pushed revision %s was never Held", pushed.Name)
	}
	onV1 := map[int32]types.UID{}
	for _, idx := range []int32{2, 3} {
		pods := h.podsOfOnImage(idx, goodImage)
		if len(pods) != 1 || !podreadiness.IsServing(pods[0]) {
			h.dumpState("push")
			t.Fatalf("Instance %d must still serve on version 1 when the revision is Held under a budget of one", idx)
		}
		onV1[idx] = pods[0].UID
	}

	h.replicas = 3
	h.setTarget(pushed, correctedImage)
	retired := func() bool {
		return h.instance(broken) == nil && len(h.podsOf(broken)) == 0 && len(h.irStatuses()) == 3
	}
	if !h.runWithInvariant(40, retired, fault) {
		h.dumpState("scale-down")
		t.Fatalf("the scale-down never retired the failed Instance %d", broken)
	}
	for i := 0; i < 8; i++ {
		h.step()
		if h.findBlock(pushed.Name) == nil {
			h.dumpState("record")
			t.Fatalf("the Held record of %s was removed while Instances 2 and 3 still run version 1", pushed.Name)
		}
		for idx, uid := range onV1 {
			pods := h.podsOfOnImage(idx, goodImage)
			if len(pods) != 1 || pods[0].UID != uid || !podreadiness.IsServing(pods[0]) {
				h.dumpState("attempt opened")
				t.Fatalf("Instance %d left version 1 behind the Held record", idx)
			}
		}
	}
	if got := status.CurrentRevisionFor(h.irStatuses(), h.revV1.Name, h.target.Name, h.blocks, "", h.podRevisions()); got != h.revV1.Name {
		t.Fatalf("the current revision must stay at version 1 while the record stands, got %q", got)
	}
}
