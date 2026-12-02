package integration

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// A gang the cluster cannot place yet is watched for holdWindow from the
// moment its pods exist. The scheduler tries each pod, finds the gang cannot
// form, and holds both until a registered event or a backoff says otherwise:
// a few attempts in all. A gang that cycles instead shows hundreds of attempts
// and status patches per second here, and loses a pod when the scheduler's
// queue pops a copy it still tracks as in flight.
const (
	holdWindow      = 4 * time.Second
	holdPollPeriod  = 50 * time.Millisecond
	maxHeldAttempts = 10
	maxHeldPatches  = 10
)

// watchHeldGang runs create, then samples the scheduler's work every
// holdPollPeriod for window. It returns the total since before create ran,
// with how long the scheduler kept working: the span from the first sample
// that moved to the last one that did.
func watchHeldGang(t *testing.T, patches *statusPatchCounter, window time.Duration, create func()) (total loopSample, busy time.Duration) {
	t.Helper()
	start := sampleLoop(t, patches)
	last := start
	began := time.Now()
	create()
	var firstMove, lastMove time.Time
	for time.Since(began) < window {
		time.Sleep(holdPollPeriod)
		now := sampleLoop(t, patches)
		if now != last {
			if firstMove.IsZero() {
				firstMove = time.Now()
			}
			lastMove = time.Now()
			last = now
		}
	}
	if !firstMove.IsZero() {
		busy = lastMove.Sub(firstMove) + holdPollPeriod
	}
	return last.minus(start), busy
}

// TestHeldGangWaitsForAChange: three gangs balance two racks 2/1 and fill rack
// b; a fourth gang's leader is vetoed in rack a by its spread constraint while
// rack b has no room. The worker takes rack a and waits at the gate, the leader
// is vetoed there, and the gang unwinds. Nothing in the cluster changes after
// that, so the scheduler must hold both pods after a few attempts, send a few
// status patches at most, and discard no pod.
func TestHeldGangWaitsForAChange(t *testing.T) {
	patches := &statusPatchCounter{}
	tc := startScheduler(t, patches.wrap(globalKubeConfig), gangPackOptions(t)...)
	defer tc.teardown(t)

	const ns = "tsc-held"
	createNamespace(t, tc, ns)
	firstRack, _ := balanceThreeGangs(t, tc, ns, "th-")
	pods := tc.ClientSet.CoreV1().Pods(ns)
	originals := map[string]types.UID{}
	held, busy := watchHeldGang(t, patches, holdWindow, func() {
		createHeldGang(t, tc, ns)
		for _, name := range []string{"b3-0", "b3-1"} {
			p, err := pods.Get(tc.Ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			originals[name] = p.UID
		}
	})
	t.Logf("held gang over %s, scheduler busy for %s: %s", holdWindow, busy.Round(time.Millisecond), held)
	if busy > 0 {
		t.Logf("while busy: %.0f attempts/s, %.0f status patches/s, %.0f gate waits/s, %.0f unwinds/s",
			held.attempts/busy.Seconds(), float64(held.patches)/busy.Seconds(), held.gateWaits/busy.Seconds(), held.unwinds/busy.Seconds())
	}
	for name, uid := range originals {
		p, err := pods.Get(tc.Ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if p.UID != uid || p.Spec.NodeName != "" {
			t.Fatalf("held Pod %s was replaced or bound: UID %s, node %q", name, p.UID, p.Spec.NodeName)
		}
	}

	if held.attempts > maxHeldAttempts {
		t.Errorf("held gang was tried %.0f times in %s with nothing changed, want at most %d", held.attempts, holdWindow, maxHeldAttempts)
	}
	if held.patches > maxHeldPatches {
		t.Errorf("held gang caused %d pod status patches in %s with nothing changed, want at most %d", held.patches, holdWindow, maxHeldPatches)
	}
	if held.discards != 0 {
		t.Errorf("the scheduler discarded a held pod %d times in %s; such a pod is in no queue until it is deleted, recreated or the scheduler restarts",
			held.discards, holdWindow)
	}

	// Release the two occupied nodes in rack b without touching the waiting gang.
	occupant := "b1"
	if firstRack == "b" {
		occupant = "b0"
	}
	zero := int64(0)
	for _, suffix := range []string{"-0", "-1"} {
		if err := pods.Delete(tc.Ctx, occupant+suffix, metav1.DeleteOptions{GracePeriodSeconds: &zero}); err != nil {
			t.Fatal(err)
		}
	}
	for name, uid := range originals {
		node := waitForPodBound(t, tc, ns, name, 60*time.Second)
		p, err := pods.Get(tc.Ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if p.UID != uid || domainOfNode(t, tc, node) != "b" {
			t.Errorf("original Pod %s did not recover in rack b: UID %s, node %s", name, p.UID, node)
		}
	}
}
