package types

import (
	"testing"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
)

func TestPassWake_KeepsTheEarliestInterval(t *testing.T) {
	var w PassWake
	w.Observe(30 * time.Second)
	w.Observe(5 * time.Second)
	w.Observe(10 * time.Second)
	if got := w.Pending(); got != 5*time.Second {
		t.Fatalf("earliest wait wins: got %v want 5s", got)
	}
	if w.Bare() {
		t.Fatalf("a configured interval is not a bare wake-up")
	}
}

// A bare wake-up asks for the controller's rate-limited backoff, which an
// explicit wait already beats: the dispatcher applies it only when the
// result carries no explicit wait.
func TestPassWake_BareIsReportedBesideTheInterval(t *testing.T) {
	var bare PassWake
	bare.Observe(0)
	if !bare.Bare() || bare.Pending() != 0 {
		t.Fatalf("a bare wake-up asks for backoff and no interval: got bare=%v pending=%v", bare.Bare(), bare.Pending())
	}
	bare.Observe(5 * time.Second)
	if !bare.Bare() || bare.Pending() != 5*time.Second {
		t.Fatalf("both deposits are kept: got bare=%v pending=%v", bare.Bare(), bare.Pending())
	}
}

func TestPassWake_IsNilSafe(t *testing.T) {
	var w *PassWake
	w.Observe(time.Second)
	if w.Pending() != 0 || w.Bare() {
		t.Fatalf("a nil sink reports nothing: got pending=%v bare=%v", w.Pending(), w.Bare())
	}
}

// A check for a retry record waits behind work that requested controller
// backoff. With an explicit rollout interval, the earlier check wins.
func TestPassWake_RecoveryCheckWithOtherRequests(t *testing.T) {
	var w PassWake
	w.Observe(0)
	w.ObserveRetryRecord(20 * time.Second)
	if got := w.Result(ctrl.Result{}); got != RequeueNow() {
		t.Fatalf("next check %+v, want a rate-limited retry", got)
	}
	w.Observe(30 * time.Second)
	if got := w.Result(ctrl.Result{}); got != PassRequeue(20*time.Second) {
		t.Fatalf("next check %+v, want 20s", got)
	}
}
