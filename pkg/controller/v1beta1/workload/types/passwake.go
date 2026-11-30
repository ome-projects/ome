package types

import (
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
)

// PassWake is the pass-scoped sink for a wake-up an op pass owes but has
// no result of its own to carry: a wait that no watch event will
// announce, such as a row held on operator configuration — nothing in
// the cluster changes when a ConfigMap key finally appears — or a pod
// read inside the stuck-pod grace, whose grace ends with no status
// change. The op deposits the wake-up here and the dispatcher merges it
// into the pass result, so the wait is re-consulted instead of waiting
// for an unrelated event or the resync. All methods are nil-safe.
type PassWake struct {
	earliestWait
	retryRecord earliestWait
	bare        bool
}

// Observe records that the pass must come back, after the given interval
// when the operator configured one — keeping the earliest seen this pass
// — or on the controller's rate-limited backoff when it did not.
func (w *PassWake) Observe(after time.Duration) {
	if w == nil {
		return
	}
	if after <= 0 {
		w.bare = true
		return
	}
	w.observe(after)
}

// ObserveRetryRecord requests a check after recovery. A rollout that already
// needs a rate-limited retry keeps that retry.
func (w *PassWake) ObserveRetryRecord(after time.Duration) {
	if w != nil {
		w.retryRecord.observe(after)
	}
}

// Pending returns the earliest requested interval, or zero when none is set.
func (w *PassWake) Pending() time.Duration {
	if w == nil {
		return 0
	}
	return EarliestPositive(w.pending, w.retryRecord.pending)
}

// Bare reports that a pass deposited an unconfigured wake-up, which asks
// for the rate-limited backoff when the rollout has no explicit wait.
func (w *PassWake) Bare() bool {
	return w != nil && w.bare
}

// Result combines the work due this pass. A recovery check can shorten a
// timed wait while a rate-limited retry keeps its place.
func (w *PassWake) Result(res ctrl.Result) ctrl.Result {
	if w == nil {
		return res
	}
	res = EarliestWake(res, w.pending)
	if w.bare && res.RequeueAfter == 0 {
		return RequeueNow()
	}
	if res.Requeue { //nolint:staticcheck // controller-runtime represents a rate-limited retry with Requeue.
		return res
	}
	return EarliestWake(res, w.retryRecord.pending)
}
