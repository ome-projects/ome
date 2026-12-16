package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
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
	for i := range 2 {
		createObject(t, cl, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "replacements", Name: fmt.Sprintf("%s-%d", name, i), Labels: map[string]string{"scheduling.x-k8s.io/pod-group": name}},
			Spec: corev1.PodSpec{SchedulerName: "ome-scheduler", Containers: []corev1.Container{{Name: "model", Image: "example.invalid/model:v1",
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")}}}}},
			Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}},
		})
	}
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

// TestDomainMovesYieldOnlyToAReplacementTheyStarted: a pod group is pending,
// so the simulation of an evacuation of prod/a refuses. A domain move of
// prod/b then waits EvacuationWaiting only while a domain move of Alfred's
// (prod/c's, written earlier) may still have an unbound replacement: written
// and not yet acknowledged, or acknowledged before SurgeReady; so does a
// domain request journaled and not stored yet, whether or not its write was
// attempted. With no such replacement the
// pending group is the waiting gang or another's, and the domain move is
// written, as it is with no evacuation, with an evacuation refused for
// another reason, or with an optional fragmentation candidate refused for a
// pending group. A stalled request holds nothing when no status of its
// migration is shown: its status is gone, or only its annotation is there,
// which no replacement stands behind.
func TestDomainMovesYieldOnlyToAReplacementTheyStarted(t *testing.T) {
	for _, tc := range []struct {
		name string
		// earlier is the state of prod/c's domain move: "", "written",
		// "accepted", "bound", "draining", "ended" or "lost", accepted with
		// its status gone since.
		earlier, candidate string
		waits, retry       bool
		// attempted is set for a retry whose write was attempted and did
		// not apply.
		attempted bool
		// at is when the pass under test runs: a minute in, unless set.
		at time.Duration
	}{
		{name: "the gang's group alone", candidate: "evacuation"},
		{name: "a move written, not acknowledged", earlier: "written", candidate: "evacuation", waits: true},
		{name: "a move never acknowledged, past its timeout", earlier: "written", candidate: "evacuation", at: 3 * time.Minute},
		{name: "a move accepted, replacement unbound", earlier: "accepted", candidate: "evacuation", waits: true},
		{name: "a move whose replacement bound", earlier: "bound", candidate: "evacuation"},
		{name: "a move that drains its source", earlier: "draining", candidate: "evacuation"},
		{name: "a move that ended", earlier: "ended", candidate: "evacuation"},
		{name: "a move whose status is gone", earlier: "lost", candidate: "evacuation"},
		{name: "an unwritten retry", earlier: "accepted", candidate: "evacuation", waits: true, retry: true},
		{name: "a retry whose write did not apply", earlier: "accepted", candidate: "evacuation", waits: true, retry: true, attempted: true},
		{name: "such a retry beside a bound replacement", earlier: "bound", candidate: "evacuation", retry: true, attempted: true},
		{name: "no evacuation", earlier: "accepted"},
		{name: "an evacuation refused otherwise", earlier: "accepted", candidate: "unsupported evacuation"},
		{name: "an optional fragmentation candidate", earlier: "accepted", candidate: "fragmentation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b", "c")
			evacuation := evacuations(d, moves)[0]
			now := testNow
			d.Now = func() time.Time { return now }
			if tc.earlier != "" {
				clockedPass(t, d, cfg, a, &now, 0, moves[2])
				e := onlyJournalEntry(t, cl.Client)
				switch tc.earlier {
				case "accepted", "lost":
					setReplacementPhase(t, cl.Client, "c", e, v1beta1.MigrationPhaseSurgePending, now)
				case "bound":
					setReplacementPhase(t, cl.Client, "c", e, v1beta1.MigrationPhaseSurgeReady, now)
				case "draining":
					setReplacementPhase(t, cl.Client, "c", e, v1beta1.MigrationPhaseDraining, now)
				case "ended":
					setReplacementPhase(t, cl.Client, "c", e, v1beta1.MigrationPhaseCompleted, now)
				}
				clockedPass(t, d, cfg, a, &now, 10*time.Second)
				if tc.earlier == "lost" {
					var ir v1beta1.InferenceReplica
					getObject(t, cl.Client, "prod", "c-engine", &ir)
					ir.Status.Migrations = nil
					updateObject(t, cl.Client, &ir)
				}
			}
			if tc.retry {
				if tc.attempted {
					cl.failBeforeApply = true
				} else {
					cl.failJournalAt = cl.journalWrites + 2
				}
				clockedPass(t, d, cfg, a, &now, 20*time.Second, moves[1])
				cl.failJournalAt, cl.failBeforeApply = 0, false
			}
			switch tc.candidate {
			case "unsupported evacuation":
				var ir v1beta1.InferenceReplica
				getObject(t, cl.Client, "prod", "a-engine", &ir)
				ir.Spec.Runners[0].Template.Spec.NodeName = "source"
				updateObject(t, cl.Client, &ir)
			case "fragmentation":
				evacuation.Policy, evacuation.Reason = "defragmentation", policy.ReasonFragmentation
			}
			addPendingGroup(t, cl.Client, "pending")
			candidates := []policy.Candidate{evacuation, moves[1]}
			if tc.candidate == "" {
				candidates = moves[1:2]
			}
			patches := cl.patches
			decisions := clockedPass(t, d, cfg, a, &now, cmp.Or(tc.at, time.Minute), candidates...)
			got := decisionFor(t, decisions, "prod/b")
			if tc.candidate != "" {
				want := map[string]string{"unsupported evacuation": "SourceUnsupported"}[tc.candidate]
				if want == "" {
					want = "PendingPodGroup"
				}
				if held := decisionFor(t, decisions, "prod/a"); held.DispatchReason != want {
					t.Fatalf("candidate of prod/a: %+v, want withheld %s", held, want)
				}
			}
			if tc.waits {
				if got.DispatchReason != "EvacuationWaiting" || cl.patches != patches {
					t.Fatalf("domain move %+v, %d writes; want it withheld EvacuationWaiting and nothing written", got, cl.patches-patches)
				}
				return
			}
			if got.DispatchStatus != "submitted" {
				t.Fatalf("domain move %+v, want submitted", got)
			}
			if stalls := tc.earlier == "lost" || tc.at != 0; stalls && loadedJournal(t, cl.Client).Entries[0].Phase != dispatchStalled {
				t.Fatalf("prod/c's entry %+v, want it stalled", loadedJournal(t, cl.Client).Entries[0])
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
	d, cl, _, moves, cfg, a := domainMovesFixture(t, names...)
	cfg.Policies.DomainDefragmentation.MaxInFlight, cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 50, 60
	evacuation := evacuations(d, moves)[0]
	now := testNow
	d.Now = func() time.Time { return now }
	clockedPass(t, d, cfg, a, &now, 0, moves[1])
	first := onlyJournalEntry(t, cl.Client)
	setReplacementPhase(t, cl.Client, "b", first, v1beta1.MigrationPhaseSurgePending, now)
	addPendingGroup(t, cl.Client, "replacement-b")
	var heldAt time.Duration = -1
	for at, next := time.Minute, 2; at <= 12*time.Minute; at, next = at+time.Minute, next+1 {
		if at >= 285*time.Second && first.UUID != "" {
			removePendingGroup(t, cl.Client, "replacement-b")
			setReplacementPhase(t, cl.Client, "b", first, v1beta1.MigrationPhaseCompleted, testNow.Add(285*time.Second))
			first.UUID = ""
		}
		decisions := clockedPass(t, d, cfg, a, &now, at, evacuation, moves[next%len(moves)])
		got := decisionFor(t, decisions, "prod/a")
		if got.DispatchStatus == "submitted" {
			j := loadedJournal(t, cl.Client)
			while := slices.ContainsFunc(j.Entries, func(e dispatchEntry) bool {
				return j.domain(e) && e.Workload.Name != "b" && e.CreatedAt.Before(now)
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
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b", "c")
			now := testNow
			d.Now = func() time.Time { return now }
			evacuation := evacuations(d, moves)[0]
			clockedPass(t, d, cfg, a, &now, 0, moves[2])
			setReplacementPhase(t, cl.Client, "c", onlyJournalEntry(t, cl.Client), v1beta1.MigrationPhaseSurgePending, now)
			clockedPass(t, d, cfg, a, &now, time.Minute)
			addPendingGroup(t, cl.Client, "replacement-c")
			if failRead {
				d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if key.Name == "c-engine" {
							return errors.New("read failed")
						}
						return c.Get(ctx, key, obj, opts...)
					},
				})
			}
			decisions := clockedPass(t, d, cfg, a, &now, 3*time.Minute, evacuation, moves[1])
			entry := loadedJournal(t, cl.Client).Entries[0]
			if want := map[bool]string{false: dispatchAcknowledged, true: dispatchStalled}[failRead]; entry.Phase != want {
				t.Fatalf("prod/c's entry %+v, want it %s", entry, want)
			}
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != reasonPendingPodGroup {
				t.Fatalf("evacuation: %+v, want it held %s", got, reasonPendingPodGroup)
			}
			if got := decisionFor(t, decisions, "prod/b"); got.DispatchReason != reasonEvacuationWaiting || len(requestsOn(t, cl.Client, "b")) != 0 {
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
