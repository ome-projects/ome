package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// addPendingGroup adds a pod group of two pods the scheduler cannot place
// yet, as a domain move's replacement is until it binds.
func addPendingGroup(t *testing.T, cl client.Client, name string) {
	t.Helper()
	addPendingPodGroup(t, cl, "replacements", name, 2)
}

func removePendingGroup(t *testing.T, cl client.Client, name string) {
	t.Helper()
	for i := range 2 {
		if err := cl.Delete(context.Background(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "replacements", Name: fmt.Sprintf("%s-%d", name, i)}}); err != nil {
			t.Fatal(err)
		}
	}
}

// setReplacementPhase records the consumer's migration of request id on
// prod/<name>'s replica, at phase, and removes the request's annotation.
func setReplacementPhase(t *testing.T, cl client.Client, name string, e dispatchEntry, phase v1beta1.MigrationPhase, at time.Time) {
	t.Helper()
	var ir v1beta1.InferenceReplica
	getObject(t, cl, "prod", name+"-engine", &ir)
	m := v1beta1.MigrationStatus{RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: e.Instance, FromNode: e.FromNode,
		Phase: phase, StartedAt: metav1.NewTime(e.CreatedAt), Deadline: metav1.NewTime(e.CreatedAt.Add(time.Hour))}
	if phase.Terminal() {
		m.CompletedAt = ptr.To(metav1.NewTime(at))
	}
	ir.Status.Migrations = []v1beta1.MigrationStatus{m}
	updateObject(t, cl, &ir)
	removeRequest(t, cl, name, e.UUID)
}

// TestDomainMovesYieldOnlyToAReplacementTheyStarted checks that a domain move
// is withheld EvacuationWaiting only when an evacuation is refused for a
// pending pod group and Alfred has an earlier domain move whose replacement may
// still be unbound.
func TestDomainMovesYieldOnlyToAReplacementTheyStarted(t *testing.T) {
	for _, tc := range []struct {
		name       string
		hasEarlier bool
		phase      v1beta1.MigrationPhase
		dropStatus bool
		candidate  string
		waits      bool
		// at is when the pass under test runs: a minute in, unless set.
		at time.Duration
	}{
		{name: "the gang's group alone", candidate: "evacuation"},
		{name: "a move written, not acknowledged", hasEarlier: true, candidate: "evacuation", waits: true},
		{name: "a move never acknowledged, past its timeout", hasEarlier: true, candidate: "evacuation", at: 3 * time.Minute},
		{name: "a move accepted, replacement unbound", hasEarlier: true, phase: v1beta1.MigrationPhaseSurgePending, candidate: "evacuation", waits: true},
		{name: "a move whose replacement bound", hasEarlier: true, phase: v1beta1.MigrationPhaseSurgeReady, candidate: "evacuation"},
		{name: "a move that drains its source", hasEarlier: true, phase: v1beta1.MigrationPhaseDraining, candidate: "evacuation"},
		{name: "a move that ended", hasEarlier: true, phase: v1beta1.MigrationPhaseCompleted, candidate: "evacuation"},
		{name: "a move whose status is gone", hasEarlier: true, phase: v1beta1.MigrationPhaseSurgePending, dropStatus: true, candidate: "evacuation"},
		{name: "no evacuation", hasEarlier: true, phase: v1beta1.MigrationPhaseSurgePending},
		{name: "an evacuation refused otherwise", hasEarlier: true, phase: v1beta1.MigrationPhaseSurgePending, candidate: "unsupported evacuation"},
		{name: "an optional fragmentation candidate", hasEarlier: true, phase: v1beta1.MigrationPhaseSurgePending, candidate: "fragmentation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDomainCase(t, "b", "c")
			f.d.Simulator = feasibleSimulator(nil)
			evacuation := evacuationOf(f.moves[0], policy.ReasonNodeMaintenance)
			if tc.hasEarlier {
				f.runPlanAt(t, 0, f.moves[2])
				e := onlyJournalEntry(t, f.cl.Client)
				if tc.phase != "" {
					setReplacementPhase(t, f.cl.Client, "c", e, tc.phase, f.now)
				}
				f.runPlanAt(t, 10*time.Second)
				if tc.dropStatus {
					var ir v1beta1.InferenceReplica
					getObject(t, f.cl.Client, "prod", "c-engine", &ir)
					ir.Status.Migrations = nil
					updateObject(t, f.cl.Client, &ir)
				}
			}
			switch tc.candidate {
			case "unsupported evacuation":
				var ir v1beta1.InferenceReplica
				getObject(t, f.cl.Client, "prod", "a-engine", &ir)
				ir.Spec.Runners[0].Template.Spec.NodeName = "source"
				updateObject(t, f.cl.Client, &ir)
			case "fragmentation":
				evacuation.Policy, evacuation.Reason = "defragmentation", policy.ReasonFragmentation
			}
			addPendingGroup(t, f.cl.Client, "pending")
			candidates := []policy.Candidate{evacuation, f.moves[1]}
			if tc.candidate == "" {
				candidates = f.moves[1:2]
			}
			patches := f.cl.patches
			decisions := f.runPlanAt(t, cmp.Or(tc.at, time.Minute), candidates...)
			got := decisionFor(t, decisions, "prod/b")
			if tc.candidate != "" {
				want := reasonPendingPodGroup
				if tc.candidate == "unsupported evacuation" {
					want = "SourceUnsupported"
				}
				if held := decisionFor(t, decisions, "prod/a"); held.DispatchReason != want {
					t.Fatalf("candidate of prod/a: %+v, want withheld %s", held, want)
				}
			}
			if tc.waits {
				if got.DispatchReason != reasonEvacuationWaiting || f.cl.patches != patches {
					t.Fatalf("domain move %+v, %d writes; want it withheld %s and nothing written", got, f.cl.patches-patches, reasonEvacuationWaiting)
				}
				return
			}
			if got.DispatchStatus != dispatchSubmitted {
				t.Fatalf("domain move %+v, want submitted", got)
			}
			if stalls := tc.dropStatus || tc.at != 0; stalls && loadedJournal(t, f.cl.Client).Entries[0].Phase != dispatchStalled {
				t.Fatalf("prod/c's entry %+v, want it stalled", loadedJournal(t, f.cl.Client).Entries[0])
			}
		})
	}
}

func TestRetriedDomainMovesYieldToUnboundReplacements(t *testing.T) {
	for _, tc := range []struct {
		name      string
		phase     v1beta1.MigrationPhase
		attempted bool
		waits     bool
	}{
		{name: "an unwritten retry", phase: v1beta1.MigrationPhaseSurgePending, waits: true},
		{name: "a retry whose write did not apply", phase: v1beta1.MigrationPhaseSurgePending, attempted: true, waits: true},
		{name: "such a retry beside a bound replacement", phase: v1beta1.MigrationPhaseSurgeReady, attempted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDomainCase(t, "b", "c")
			f.d.Simulator = feasibleSimulator(nil)
			evacuation := evacuationOf(f.moves[0], policy.ReasonNodeMaintenance)
			f.runPlanAt(t, 0, f.moves[2])
			setReplacementPhase(t, f.cl.Client, "c", onlyJournalEntry(t, f.cl.Client), tc.phase, f.now)
			f.runPlanAt(t, 10*time.Second)

			if tc.attempted {
				f.cl.failBeforeApply = true
			} else {
				f.cl.failAttemptWrite()
			}
			attempt := f.runPlanAt(t, 20*time.Second, f.moves[1])
			f.cl.clearFaults()
			id := decisionFor(t, attempt, "prod/b").RequestUUID
			prepared := journalEntry(t, f.cl.Client, id)
			if prepared.Phase != dispatchPrepared {
				t.Fatalf("prepared entry %q = %+v, want prepared", id, prepared)
			}
			if attempted := prepared.LastAttempt != nil; attempted != tc.attempted {
				t.Fatalf("attempted = %t, want %t", attempted, tc.attempted)
			}
			if reqs := requestsOn(t, f.cl.Client, "b"); len(reqs) != 0 {
				t.Fatalf("requests on prod/b before retry = %v, want none", reqs)
			}

			addPendingGroup(t, f.cl.Client, "pending")
			patches := f.cl.patches
			decisions := f.runPlanAt(t, time.Minute, evacuation, f.moves[1])
			if held := decisionFor(t, decisions, "prod/a"); held.DispatchReason != reasonPendingPodGroup {
				t.Fatalf("evacuation of prod/a = %+v, want %s", held, reasonPendingPodGroup)
			}
			got := decisionFor(t, decisions, "prod/b")
			if got.RequestUUID != id {
				t.Fatalf("retry UUID = %q, want %q", got.RequestUUID, id)
			}
			if tc.waits {
				if got.DispatchStatus != "withheld" || got.DispatchReason != reasonEvacuationWaiting || f.cl.patches != patches {
					t.Fatalf("retried move = %+v, writes = %d, want withheld %s and no write", got, f.cl.patches-patches, reasonEvacuationWaiting)
				}
				return
			}
			if got.DispatchStatus != dispatchSubmitted {
				t.Fatalf("retried move = %+v, want submitted", got)
			}
			want := map[string]string{prepared.UUID: prepared.Payload}
			if reqs := requestsOn(t, f.cl.Client, "b"); !maps.Equal(reqs, want) {
				t.Fatalf("requests on prod/b = %v, want %v", reqs, want)
			}
		})
	}
}

// TestAnEvacuationHeldByPendingGroupsGetsThrough: a domain move of prod/b is
// written and accepted; its replacement's pod group binds 285 s later. From a
// minute on, an evacuation of prod/a, which that group holds up, and a new
// domain move are planned every pass, a minute apart. No domain move is
// written while the evacuation waits, and the evacuation is submitted within
// one placement timeout of the first pass that withheld it.
func TestAnEvacuationHeldByPendingGroupsGetsThrough(t *testing.T) {
	names := []string{"b", "c", "d", "e", "f", "g", "h"}
	f := newDomainCase(t, names...)
	f.cfg.Policies.DomainDefragmentation.MaxInFlight, f.cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 50, 60
	f.d.Simulator = feasibleSimulator(nil)
	evacuation := evacuationOf(f.moves[0], policy.ReasonNodeMaintenance)
	f.runPlanAt(t, 0, f.moves[1])
	first := onlyJournalEntry(t, f.cl.Client)
	setReplacementPhase(t, f.cl.Client, "b", first, v1beta1.MigrationPhaseSurgePending, f.now)
	addPendingGroup(t, f.cl.Client, "replacement-b")
	var heldAt time.Duration = -1
	for at, next := time.Minute, 2; at <= 12*time.Minute; at, next = at+time.Minute, next+1 {
		if at >= 285*time.Second && first.UUID != "" {
			removePendingGroup(t, f.cl.Client, "replacement-b")
			setReplacementPhase(t, f.cl.Client, "b", first, v1beta1.MigrationPhaseCompleted, testNow.Add(285*time.Second))
			first.UUID = ""
		}
		decisions := f.runPlanAt(t, at, evacuation, f.moves[next%len(f.moves)])
		got := decisionFor(t, decisions, "prod/a")
		if got.DispatchStatus == "submitted" {
			j := loadedJournal(t, f.cl.Client)
			while := slices.ContainsFunc(j.Entries, func(e dispatchEntry) bool {
				return j.domain(e) && e.Workload.Name != "b" && e.CreatedAt.Before(f.now)
			})
			if heldAt < 0 || at-heldAt > 300*time.Second || while {
				t.Fatalf("evacuation submitted at %v, first withheld at %v, domain moves written while it waited %t; want it within 300 s and none", at, heldAt, while)
			}
			return
		}
		if got.DispatchReason == "PendingPodGroup" && heldAt < 0 {
			heldAt = at
		}
	}
	t.Fatalf("evacuation never submitted, first withheld at %v", heldAt)
}

// TestDomainMovesYieldToAReplacementWhoseReadFails: prod/c's domain move is
// accepted and its replacement is not bound, while a pending pod group holds
// the evacuation of prod/a. The read of prod/c's replica then fails, so its
// entry stalls. A failed read does not show the replacement bound, and the
// observation still shows the migration before SurgeReady: prod/b's domain
// move waits as it does while the read works.
func TestDomainMovesYieldToAReplacementWhoseReadFails(t *testing.T) {
	for _, failRead := range []bool{false, true} {
		t.Run(fmt.Sprintf("read fails=%t", failRead), func(t *testing.T) {
			f := newDomainCase(t, "b", "c")
			f.d.Simulator = feasibleSimulator(nil)
			evacuation := evacuationOf(f.moves[0], policy.ReasonNodeMaintenance)
			f.runPlanAt(t, 0, f.moves[2])
			setReplacementPhase(t, f.cl.Client, "c", onlyJournalEntry(t, f.cl.Client), v1beta1.MigrationPhaseSurgePending, f.now)
			f.runPlanAt(t, time.Minute)
			addPendingGroup(t, f.cl.Client, "replacement-c")
			if failRead {
				f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if key.Name == "c-engine" {
							return errors.New("read failed")
						}
						return c.Get(ctx, key, obj, opts...)
					},
				})
			}
			decisions := f.runPlanAt(t, 3*time.Minute, evacuation, f.moves[1])
			entry := loadedJournal(t, f.cl.Client).Entries[0]
			if want := map[bool]string{false: dispatchAcknowledged, true: dispatchStalled}[failRead]; entry.Phase != want {
				t.Fatalf("prod/c's entry %+v, want it %s", entry, want)
			}
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != reasonPendingPodGroup {
				t.Fatalf("evacuation: %+v, want it held %s", got, reasonPendingPodGroup)
			}
			if got := decisionFor(t, decisions, "prod/b"); got.DispatchReason != reasonEvacuationWaiting || len(requestsOn(t, f.cl.Client, "b")) != 0 {
				t.Fatalf("prod/b's domain move: %+v, want it withheld %s", got, reasonEvacuationWaiting)
			}
		})
	}
}

func TestReplacementMayBeUnbound(t *testing.T) {
	workload := types.NamespacedName{Namespace: "prod", Name: "c"}
	shows := func(phase v1beta1.MigrationPhase) *snapshot.ClusterSnapshot {
		return &snapshot.ClusterSnapshot{Workloads: map[types.NamespacedName]*snapshot.Workload{workload: {
			ActiveMigrations: []snapshot.InFlight{{UUID: "other", Phase: v1beta1.MigrationPhaseSurgePending}, {UUID: "id", Phase: phase}},
		}}}
	}
	// The annotation alone is listed with no phase.
	annotation := shows("")
	notShown := &snapshot.ClusterSnapshot{Workloads: map[types.NamespacedName]*snapshot.Workload{workload: {}}}
	for _, tc := range []struct {
		name     string
		phase    string
		observed *snapshot.ClusterSnapshot
		want     bool
	}{
		{"prepared", dispatchPrepared, shows(v1beta1.MigrationPhaseSurgePending), false},
		{"submitted", dispatchSubmitted, notShown, true},
		{"acknowledged, replacement pending", dispatchAcknowledged, shows(v1beta1.MigrationPhaseSurgePending), true},
		{"acknowledged, replacement ready", dispatchAcknowledged, shows(v1beta1.MigrationPhaseSurgeReady), false},
		{"acknowledged, source draining", dispatchAcknowledged, shows(v1beta1.MigrationPhaseDraining), false},
		{"acknowledged, only its annotation shown", dispatchAcknowledged, annotation, true},
		{"acknowledged, not shown", dispatchAcknowledged, notShown, true},
		{"acknowledged, no observation", dispatchAcknowledged, nil, true},
		{"stalled, accepted", dispatchStalled, shows(v1beta1.MigrationPhaseAccepted), true},
		{"stalled, replacement ready", dispatchStalled, shows(v1beta1.MigrationPhaseSurgeReady), false},
		{"stalled, only its annotation shown", dispatchStalled, annotation, false},
		{"stalled, not shown", dispatchStalled, notShown, false},
		{"completed", dispatchCompleted, shows(v1beta1.MigrationPhaseSurgePending), false},
		{"failed", dispatchFailed, notShown, false},
	} {
		e := dispatchEntry{UUID: "id", Workload: workload, Phase: tc.phase}
		if got := replacementMayBeUnbound(e, tc.observed); got != tc.want {
			t.Errorf("%s: may be unbound = %t, want %t", tc.name, got, tc.want)
		}
	}
}
