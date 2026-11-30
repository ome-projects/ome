package rolloutrun

import (
	"time"

	"k8s.io/apimachinery/pkg/api/equality"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// PreserveNewerRun keeps the newer plan and its traffic hold. Equal times keep
// the current pass's progress. A second close of the same run with the same
// outcome keeps the first recorded close.
func PreserveNewerRun(dst *v1beta1.InferenceServiceStatus, liveRollout *v1beta1.RolloutStatus, livePreStepHold bool) {
	if liveRollout == nil {
		return
	}
	var dstRollout *v1beta1.RolloutStatus
	if dst != nil {
		dstRollout = dst.Rollout
	}
	// When both passes close the same run, compare when their active plans opened or changed.
	repeated := sameClose(dstRollout, liveRollout)
	if !runClock(liveRollout, repeated).After(runClock(dstRollout, repeated)) {
		if repeated {
			// A rejected write must leave the pass's time available for a retry.
			merged := *dstRollout
			merged.LastRun = liveRollout.LastRun
			dst.Rollout = &merged
		}
		return
	}
	// Each attempt compares the live run with the run the pass originally read.
	merged := v1beta1.RolloutStatus{}
	if dstRollout != nil {
		merged = *dstRollout
	}
	merged.ActiveRun = liveRollout.ActiveRun
	merged.LastRun = liveRollout.LastRun
	dst.Rollout = &merged
	if livePreStepHold && dst.Canary != nil {
		dst.Canary.PreStepHold = true
	}
}

// ClampChangedPlan applies a run's replacement step list to the progress another writer saved.
// A step that would send more traffic waits for the operator's promotion.
func ClampChangedPlan(service *v1beta1.InferenceService, previous *v1beta1.RolloutStatus) {
	current := activeRun(service)
	if current == nil || previous == nil || previous.ActiveRun == nil {
		return
	}
	before := previous.ActiveRun
	if current.RunID == before.RunID && !equality.Semantic.DeepEqual(current.Plan, before.Plan) {
		clampCanary(service, current, canaryStepsByUnit(before))
	}
}

// sameClose matches two records by run ID and outcome. An empty ID cannot
// identify a run.
func sameClose(dst, live *v1beta1.RolloutStatus) bool {
	if dst == nil || live == nil || dst.LastRun == nil || live.LastRun == nil {
		return false
	}
	if dst.LastRun.RunID == "" || dst.LastRun.RunID != live.LastRun.RunID {
		return false
	}
	return dst.LastRun.Outcome == live.LastRun.Outcome && !live.LastRun.ClosedAt.IsZero()
}

// runClock compares when a run opened or its plan changed. A distinct close also counts.
func runClock(rs *v1beta1.RolloutStatus, repeatedClose bool) time.Time {
	var t time.Time
	if rs == nil {
		return t
	}
	if !repeatedClose && rs.LastRun != nil && rs.LastRun.ClosedAt != nil && rs.LastRun.ClosedAt.Time.After(t) {
		t = rs.LastRun.ClosedAt.Time
	}
	if rs.ActiveRun != nil {
		if rs.ActiveRun.OpenedAt.Time.After(t) {
			t = rs.ActiveRun.OpenedAt.Time
		}
		if rs.ActiveRun.PinnedAt.Time.After(t) {
			t = rs.ActiveRun.PinnedAt.Time
		}
	}
	return t
}
