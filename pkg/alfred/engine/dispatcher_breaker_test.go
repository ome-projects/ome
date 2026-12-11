package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func appendJournal(t *testing.T, cl client.Client, entries ...dispatchEntry) {
	t.Helper()
	cm, j, err := loadDispatchJournal(context.Background(), cl, "ome")
	if err != nil {
		t.Fatal(err)
	}
	j.Entries = append(j.Entries, entries...)
	if err := saveDispatchJournal(context.Background(), cl, cm, j); err != nil {
		t.Fatal(err)
	}
}

// finishLiveMove journals a submitted request for the fixture's source and
// publishes its terminal status at `at`, so the next pass reconciles exactly
// one new outcome.
func finishLiveMove(t *testing.T, d *Dispatcher, cl client.Client, success bool, at time.Time) {
	t.Helper()
	e, err := newDispatchEntry(cand("prod/a", "source", "target"), "isvc-uid", "a-engine", "ir-uid", "fingerprint", at.Add(-10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	e.Phase = dispatchSubmitted
	appendJournal(t, cl, e)
	var ir v1beta1.InferenceReplica
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	phase := v1beta1.MigrationPhaseFailed
	if success {
		phase = v1beta1.MigrationPhaseCompleted
	}
	done := metav1.NewTime(at)
	ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
		Phase: phase, StartedAt: metav1.NewTime(at.Add(-9 * time.Minute)), Deadline: metav1.NewTime(at.Add(time.Hour)), CompletedAt: &done, Succeeded: &success}}
	if err := cl.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	d.Now = func() time.Time { return at }
}

// liveOutcomes has a leader reconcile one live move per outcome, 20 minutes
// apart from start, and returns when the last one finished.
func liveOutcomes(t *testing.T, d *Dispatcher, cl client.Client, snap *snapshot.ClusterSnapshot, cfg *config.Config, leader *Arbiter, start time.Time, outcomes ...bool) time.Time {
	t.Helper()
	at := start
	for _, success := range outcomes {
		at = at.Add(20 * time.Minute)
		finishLiveMove(t, d, cl, success, at)
		d.Execute(context.Background(), snap, nil, cfg, leader)
	}
	return at
}

func journalConfigMap(t *testing.T, cl client.Client) *corev1.ConfigMap {
	t.Helper()
	var cm corev1.ConfigMap
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ome", Name: dispatchStateName}, &cm); err != nil {
		t.Fatal(err)
	}
	return &cm
}

func TestDispatcherNewLeaderKeepsBreakerWindow(t *testing.T) {
	// Failed, failed, failed, completed trips an empty window. A new leader
	// used to start with one; the successes the previous leader saw keep the
	// breaker closed.
	for _, earlier := range []int{0, 7} {
		t.Run(fmt.Sprintf("%d-earlier-successes", earlier), func(t *testing.T) {
			d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
			start := testNow.Add(-4 * time.Hour)
			previous := make([]bool, earlier)
			for i := range previous {
				previous[i] = true
			}
			start = liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, start, previous...)
			leader := &Arbiter{Ledger: NewLedger()}
			liveOutcomes(t, d, cl.Client, snap, cfg, leader, start, false, false, false, true)
			if got, want := leader.Ledger.BreakerOpen(d.now()), earlier == 0; got != want {
				t.Fatalf("breaker open = %t, want %t after %d earlier successes", got, want, earlier)
			}
		})
	}
}

func TestDispatcherNewLeaderMatchesLiveBreakerAfterPrune(t *testing.T) {
	// Five successes, five failures, two successes: the live window never
	// holds more than five failures in ten, so it never trips. A dispatch
	// prunes the first success before the last outcome. Replaying what the
	// journal still holds would trip at the fifth failure (5 of 9) and hold
	// the new leader until 20 minutes after the restart.
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	live := &Arbiter{Ledger: NewLedger()}
	start := testNow.Add(-5 * time.Hour)
	last := liveOutcomes(t, d, cl.Client, snap, cfg, live, start, true, true, true, true, true, false, false, false, false, false, true)
	cm, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	pruneDispatchHistory(j, time.Hour, start.Add(20*time.Minute+2*time.Hour))
	if err := saveDispatchJournal(context.Background(), cl.Client, cm, j); err != nil {
		t.Fatal(err)
	}
	last = liveOutcomes(t, d, cl.Client, snap, cfg, live, last, true)
	if live.Ledger.BreakerOpen(last) {
		t.Fatal("fixture: the live breaker must stay closed")
	}
	restart := last.Add(time.Minute)
	d.Now = func() time.Time { return restart }
	leader := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if leader.Ledger.BreakerOpen(restart) {
		t.Fatalf("new leader's breaker open until %s; the live breaker never tripped", leader.Ledger.BreakerOpenUntil())
	}
	if got, want := fmt.Sprint(leader.Ledger.outcomes), fmt.Sprint(live.Ledger.outcomes); got != want {
		t.Fatalf("new leader's window = %s, want the live window %s", got, want)
	}
}

func TestDispatcherNewLeaderRestoresTrip(t *testing.T) {
	for _, mode := range []string{config.ModeExecute, config.ModeRecommendOnly} {
		t.Run(mode, func(t *testing.T) {
			d, cl, snap, c, cfg, _ := dispatchFixture(t, false)
			tripped := liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, testNow.Add(-2*time.Hour), true, false, false, false)
			cfg.Mode = mode
			restart := tripped.Add(15 * time.Minute)
			d.Now = func() time.Time { return restart }
			leader := &Arbiter{Ledger: NewLedger()}
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, leader)
			got := decisionFor(t, decisions, "prod/a")
			if got.DispatchStatus == "submitted" || cl.patches != 0 {
				t.Fatalf("new leader dispatched through a trip: %+v patches=%d", got, cl.patches)
			}
			// The first pass already reports the restored trip at admission.
			if got.Admitted || got.Reason != RejectCircuitBreakerOpen {
				t.Fatalf("first pass decision = admitted %v reason %q, want rejected %s", got.Admitted, got.Reason, RejectCircuitBreakerOpen)
			}
			// The trip ends a pause after the outcome that caused it, not a
			// full pause after the restart.
			resume := tripped.Add(breakerPause)
			if until := leader.Ledger.BreakerOpenUntil(); !until.Equal(resume) {
				t.Fatalf("breaker open until %s, want %s", until, resume)
			}
			if len(leader.Ledger.outcomes) != 0 {
				t.Fatalf("window after a trip = %v, want empty", leader.Ledger.outcomes)
			}
		})
	}
}

func TestDispatcherNewLeaderLetsStaleTripExpire(t *testing.T) {
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	tripped := liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, testNow.Add(-5*time.Hour), true, false, false, false)
	restart := tripped.Add(2 * breakerPause)
	d.Now = func() time.Time { return restart }
	leader := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if leader.Ledger.BreakerOpen(restart) {
		t.Fatalf("a trip older than the pause must not hold the new leader: open until %s", leader.Ledger.BreakerOpenUntil())
	}
}

func TestDispatcherCountsEachOutcomeOnce(t *testing.T) {
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	leader := &Arbiter{Ledger: NewLedger()}
	last := liveOutcomes(t, d, cl.Client, snap, cfg, leader, testNow.Add(-2*time.Hour), true, true, true)
	finishLiveMove(t, d, cl.Client, true, last.Add(20*time.Minute))
	window := func(l *Ledger, pass string, want int) {
		t.Helper()
		if got := len(l.outcomes); got != want {
			t.Fatalf("%s: window holds %d outcomes, want %d", pass, got, want)
		}
	}
	// The write that would make the live outcome terminal fails: neither the
	// leader nor the checkpoint counts it.
	cl.failJournalAt = cl.journalWrites + 1
	d.Execute(context.Background(), snap, nil, cfg, leader)
	window(leader.Ledger, "failed reconciliation write", 3)
	next := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, next)
	window(next.Ledger, "retried write on a new leader", 4)
	d.Execute(context.Background(), snap, nil, cfg, next)
	window(next.Ledger, "unchanged journal", 4)
	// The checkpoint is restored once per leader.
	window(leader.Ledger, "old leader", 3)
	d.Execute(context.Background(), snap, nil, cfg, next)
	window(next.Ledger, "second pass", 4)
}

func TestDispatcherRestoresBreakerOnFirstLoadablePass(t *testing.T) {
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, testNow.Add(-2*time.Hour), true, true)
	cm := journalConfigMap(t, cl.Client)
	valid := cm.Data[dispatchStateKey]
	cm.Data[dispatchStateKey] = "{}"
	if err := cl.Client.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	leader := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if len(leader.Ledger.outcomes) != 0 {
		t.Fatalf("outcomes restored without a loadable journal: %v", leader.Ledger.outcomes)
	}
	cm = journalConfigMap(t, cl.Client)
	cm.Data[dispatchStateKey] = valid
	if err := cl.Client.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if len(leader.Ledger.outcomes) != 2 {
		t.Fatalf("breaker not restored once the journal loaded: %v", leader.Ledger.outcomes)
	}
}

func TestDispatcherCarriesBreakerThroughOtherJournalWrites(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, testNow.Add(-4*time.Hour), true, true, true)
	// A new dispatch writes the journal several times without recording an
	// outcome; the checkpoint must stay valid through each write.
	d.Now = func() time.Time { return testNow }
	if _, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a); decisionFor(t, decisions, "prod/a").DispatchStatus != "submitted" {
		t.Fatalf("fixture dispatch failed: %+v", decisions)
	}
	next := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, next)
	if len(next.Ledger.outcomes) != 3 {
		t.Fatalf("next leader restored %v, want 3 outcomes", next.Ledger.outcomes)
	}
}

func TestDispatcherIgnoresUnusableBreakerCheckpoint(t *testing.T) {
	for name, corrupt := range map[string]func(*corev1.ConfigMap){
		// An older Alfred rewrote the journal and left the annotation as it was.
		"journal changed": func(cm *corev1.ConfigMap) {
			cm.Data[dispatchStateKey] = `{"version":"v1","entries":[]}`
		},
		"malformed": func(cm *corev1.ConfigMap) {
			cm.Annotations[dispatchBreakerAnnotation] = "{"
		},
		"unknown outcome": func(cm *corev1.ConfigMap) {
			cp := mustCheckpoint(t, cm)
			cp.Outcomes = "FFFX"
			setCheckpoint(t, cm, cp)
		},
		"window too long": func(cm *corev1.ConfigMap) {
			cp := mustCheckpoint(t, cm)
			cp.Outcomes = "SSSSSSSSSSS"
			setCheckpoint(t, cm, cp)
		},
		"pause too long": func(cm *corev1.ConfigMap) {
			cp := mustCheckpoint(t, cm)
			until := testNow.Add(breakerPause + time.Minute)
			cp.Until = &until
			setCheckpoint(t, cm, cp)
		},
	} {
		t.Run(name, func(t *testing.T) {
			d, cl, snap, c, cfg, _ := dispatchFixture(t, false)
			liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, testNow.Add(-3*time.Hour), false, false, false)
			cm := journalConfigMap(t, cl.Client)
			corrupt(cm)
			if err := cl.Client.Update(context.Background(), cm); err != nil {
				t.Fatal(err)
			}
			d.Now = func() time.Time { return testNow }
			leader := &Arbiter{Ledger: NewLedger()}
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, leader)
			if len(leader.Ledger.outcomes) != 0 || leader.Ledger.BreakerOpen(testNow) {
				t.Fatalf("restored an unusable checkpoint: window %v, open until %s", leader.Ledger.outcomes, leader.Ledger.BreakerOpenUntil())
			}
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" {
				t.Fatalf("an unusable checkpoint must not withhold dispatch: %+v", got)
			}
		})
	}
}

func mustCheckpoint(t *testing.T, cm *corev1.ConfigMap) breakerCheckpoint {
	t.Helper()
	cp, ok := decodeBreakerCheckpoint(cm.Annotations[dispatchBreakerAnnotation])
	if !ok {
		t.Fatalf("no checkpoint on the journal: %v", cm.Annotations)
	}
	return cp
}

func setCheckpoint(t *testing.T, cm *corev1.ConfigMap, cp breakerCheckpoint) {
	t.Helper()
	raw, err := encodeBreakerCheckpoint(cp)
	if err != nil {
		t.Fatal(err)
	}
	cm.Annotations[dispatchBreakerAnnotation] = raw
}
