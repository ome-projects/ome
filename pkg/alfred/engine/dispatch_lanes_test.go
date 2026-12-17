package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/scheduling"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// unresolvedMove is a submitted request, created a minute ago, of workload's
// engine instance 0 off node from, for reason.
func unresolvedMove(t *testing.T, workload, from, reason string) dispatchEntry {
	t.Helper()
	c := cand(workload, from, "elsewhere")
	c.Reason = reason
	e, err := newDispatchEntry(c, types.UID(workload+"-uid"), "engine", "ir-uid", "fingerprint", testNow.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	e.Phase = dispatchSubmitted
	return e
}

// healthFixture is dispatchFixture with its candidate a health evacuation.
func healthFixture(t *testing.T) (*Dispatcher, *dispatchClient, *snapshot.ClusterSnapshot, policy.Candidate, *config.Config, *Arbiter) {
	t.Helper()
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	c.Reason = policy.ReasonNodeUnhealthy
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
	return d, cl, snap, c, cfg, a
}

// tripBreaker records failed outcomes until the breaker trips.
func tripBreaker(s *breakerState) {
	for range breakerMinTrips {
		s.record(false, testNow.Add(-time.Minute))
	}
}

func setBackoff(t *testing.T, cl client.Client, until time.Time) {
	t.Helper()
	cm, j, err := loadDispatchJournal(context.Background(), cl, "ome")
	if err != nil {
		t.Fatal(err)
	}
	j.BackoffUntil = &until
	if err := saveDispatchJournal(context.Background(), cl, cm, j); err != nil {
		t.Fatal(err)
	}
}

type laneDispatchOutcome struct {
	rejected bool
	reason   string
}

type laneIsolationCase struct {
	name       string
	spend      func(*testing.T, client.Client, *Arbiter)
	wantEvac   laneDispatchOutcome
	wantDomain laneDispatchOutcome
}

func assertLaneOutcome(t *testing.T, got Decision, patches int, want laneDispatchOutcome) {
	t.Helper()
	if want.reason == "" {
		if got.DispatchStatus != dispatchSubmitted || patches != 1 {
			t.Fatalf("decision = %s patches=%d, want submitted", brief(got), patches)
		}
		return
	}
	if want.rejected {
		requireRejected(t, got, want.reason)
	} else {
		requireWithheld(t, got, want.reason)
	}
	if patches != 0 {
		t.Fatalf("patches = %d, want 0", patches)
	}
}

func runLaneIsolationCases(t *testing.T, cases []laneIsolationCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, cl, snap, c, cfg, a := healthFixture(t)
			d.Options.APIVersion = "v2"
			tc.spend(t, cl.Client, a)
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			assertLaneOutcome(t, decisionFor(t, decisions, "prod/a"), cl.patches, tc.wantEvac)

			d, cl, snap, c, cfg, a = pinnedFixture(t, false)
			tc.spend(t, cl.Client, a)
			_, decisions = d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			assertLaneOutcome(t, decisionFor(t, decisions, "prod/a"), cl.patches, tc.wantDomain)
		})
	}
}

// TestDispatcherSubmitsAnEvacuationWhileTheDomainBudgetIsSpent: domain moves
// fill their in-flight cap, open their breaker, or one of them just failed. A
// health evacuation is submitted all the same, while a domain move is held
// back.
func TestDispatcherSubmitsAnEvacuationWhileTheDomainBudgetIsSpent(t *testing.T) {
	runLaneIsolationCases(t, []laneIsolationCase{
		{
			name: "in-flight cap",
			spend: func(t *testing.T, cl client.Client, _ *Arbiter) {
				for i := 1; i <= 3; i++ {
					saveJournalEntries(t, cl, unresolvedMove(t, fmt.Sprintf("prod/x%d", i), fmt.Sprintf("n%d", i), policy.ReasonDomainFragmentation))
				}
			},
			wantDomain: laneDispatchOutcome{reason: RejectInFlightCap},
		},
		{
			name: "a prepared domain move whose write may land",
			spend: func(t *testing.T, cl client.Client, _ *Arbiter) {
				prepared := unresolvedMove(t, "prod/x1", "n1", policy.ReasonDomainFragmentation)
				prepared.Phase, prepared.LastAttempt = dispatchPrepared, &prepared.CreatedAt
				saveJournalEntries(t, cl, prepared)
			},
			wantDomain: laneDispatchOutcome{reason: "PolicyNoLongerEligible"},
		},
		{
			name:       "breaker open",
			spend:      func(_ *testing.T, _ client.Client, a *Arbiter) { tripBreaker(&a.Ledger.domainBreaker) },
			wantDomain: laneDispatchOutcome{rejected: true, reason: RejectCircuitBreakerOpen},
		},
		{
			name: "failure backoff",
			spend: func(t *testing.T, cl client.Client, _ *Arbiter) {
				saveJournalEntries(t, cl, journalMove(t, "prod/x1", "n1", policy.ReasonDomainFragmentation, false, testNow.Add(-time.Minute)))
			},
			wantDomain: laneDispatchOutcome{reason: "FailureBackoff"},
		},
	})
}

// TestDispatcherSubmitsADomainMoveWhileTheOtherBudgetIsSpent is the reverse:
// an evacuation is unresolved, Alfred's other moves fill their hourly cap,
// their breaker is open, or they back off after a failure. A domain move is
// submitted all the same, while a health evacuation is held back.
func TestDispatcherSubmitsADomainMoveWhileTheOtherBudgetIsSpent(t *testing.T) {
	runLaneIsolationCases(t, []laneIsolationCase{
		{
			name: "an unresolved evacuation",
			spend: func(t *testing.T, cl client.Client, _ *Arbiter) {
				saveJournalEntries(t, cl, unresolvedMove(t, "prod/x1", "n1", policy.ReasonNodeMaintenance))
			},
			wantEvac: laneDispatchOutcome{reason: "UnresolvedRequest"},
		},
		{
			name: "hourly cap",
			spend: func(t *testing.T, cl client.Client, _ *Arbiter) {
				for i := 1; i <= 10; i++ {
					saveJournalEntries(t, cl, journalMove(t, fmt.Sprintf("prod/y%d", i), fmt.Sprintf("n%d", i), policy.ReasonNodeMaintenance, true, testNow.Add(-10*time.Minute)))
				}
			},
			wantEvac: laneDispatchOutcome{reason: RejectHourlyCap},
		},
		{
			name: "breaker open",
			spend: func(_ *testing.T, _ client.Client, a *Arbiter) {
				for range breakerMinTrips {
					a.Ledger.RecordOutcome(false, testNow.Add(-time.Minute))
				}
			},
			wantEvac: laneDispatchOutcome{rejected: true, reason: RejectCircuitBreakerOpen},
		},
		{
			name:     "failure backoff",
			spend:    func(t *testing.T, cl client.Client, _ *Arbiter) { setBackoff(t, cl, testNow.Add(3*time.Minute)) },
			wantEvac: laneDispatchOutcome{reason: "FailureBackoff"},
		},
	})
}

// addForeignRequest adds a migration request Alfred did not write to the
// InferenceService prod/<name>, creating it when it does not exist.
func addForeignRequest(t *testing.T, cl client.Client, name string) {
	t.Helper()
	request := `{"schemaVersion":"v1","component":"engine","instance":0,"from_node":"elsewhere","requested_by":"operator"}`
	key := migrationRequestPrefix + "2f1c7c1e-8f5e-4d55-9a53-3c3f8b7c2d10"
	var isvc v1beta1.InferenceService
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: name}, &isvc); err != nil {
		isvc = v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: name, UID: types.UID(name + "-uid"),
			Annotations: map[string]string{key: request}}}
		if err := cl.Create(context.Background(), &isvc); err != nil {
			t.Fatal(err)
		}
		return
	}
	if isvc.Annotations == nil {
		isvc.Annotations = map[string]string{}
	}
	isvc.Annotations[key] = request
	if err := cl.Update(context.Background(), &isvc); err != nil {
		t.Fatal(err)
	}
}

// TestDispatcherCountsAnotherRequestersMigrationForADomainMove: a migration
// someone else requested on another workload does not stop a domain move, but
// counts toward its in-flight cap. On the moved workload it holds the move
// back, and it still holds back every other move.
func TestDispatcherCountsAnotherRequestersMigrationForADomainMove(t *testing.T) {
	for _, tc := range []struct {
		name        string
		workload    string
		maxInFlight int
		want        string
	}{
		{"another workload", "other", 3, ""},
		{"another workload at a cap of one", "other", 1, "InFlightCap"},
		{"the moved workload", "a", 3, RejectWorkloadBusy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cl, snap, c, cfg, a := pinnedFixture(t, false)
			addForeignRequest(t, cl.Client, tc.workload)
			cfg.Policies.DomainDefragmentation.MaxInFlight = tc.maxInFlight
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			got := decisionFor(t, decisions, "prod/a")
			if tc.want == "" && (got.DispatchStatus != "submitted" || cl.patches != 1) {
				t.Fatalf("domain move: %+v patches=%d, want submitted", got, cl.patches)
			}
			if tc.want != "" && (got.DispatchReason != tc.want || cl.patches != 0) {
				t.Fatalf("domain move: %+v patches=%d, want withheld %s", got, cl.patches, tc.want)
			}
		})
	}
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	addForeignRequest(t, cl.Client, "other")
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "InFlightCap" || cl.patches != 0 {
		t.Fatalf("maintenance evacuation beside another requester's migration: %+v patches=%d, want withheld InFlightCap", got, cl.patches)
	}
}

// failMove journals a submitted request of prod/a for reason and publishes a
// failed status row at `at`.
func failMove(t *testing.T, cl client.Client, reason string, at time.Time) {
	t.Helper()
	e := journalSubmittedMove(t, cl, reason, nil, at.Add(-10*time.Minute))
	done := metav1.NewTime(at)
	failed := false
	publishMigrationStatus(t, cl, v1beta1.MigrationStatus{
		RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
		Phase: v1beta1.MigrationPhaseFailed, StartedAt: metav1.NewTime(at.Add(-9 * time.Minute)),
		Deadline: metav1.NewTime(at.Add(time.Hour)), CompletedAt: &done, Succeeded: &failed,
	})
}

// openDomainBreaker reconciles breakerMinTrips failed domain moves spaced 20m
// apart and returns the time of the final failure.
func openDomainBreaker(t *testing.T, d *Dispatcher, cl client.Client, snap *snapshot.ClusterSnapshot, cfg *config.Config, leader *Arbiter) time.Time {
	t.Helper()
	at := testNow.Add(-2 * time.Hour)
	for range breakerMinTrips {
		at = at.Add(20 * time.Minute)
		failMove(t, cl, policy.ReasonDomainFragmentation, at)
		d.Now = func() time.Time { return at }
		d.Execute(context.Background(), snap, nil, cfg, leader)
	}
	return at
}

// TestDispatcherDomainFailuresOpenOnlyTheirBreaker: failed domain moves open
// the domain moves' breaker, which a new leader restores from the journal.
// The other moves' breaker stays closed, and an evacuation is submitted.
func TestDispatcherDomainFailuresOpenOnlyTheirBreaker(t *testing.T) {
	d, cl, snap, c, cfg, _ := dispatchFixture(t, false)
	leader := &Arbiter{Ledger: NewLedger()}
	at := openDomainBreaker(t, d, cl.Client, snap, cfg, leader)
	if !leader.Ledger.DomainBreakerOpen(at) || leader.Ledger.BreakerOpen(at) {
		t.Fatalf("after %d failed domain moves: domain breaker open %t, other breaker open %t; want only the domain breaker open",
			breakerMinTrips, leader.Ledger.DomainBreakerOpen(at), leader.Ledger.BreakerOpen(at))
	}

	// Past the evacuation's cooldowns, inside the domain breaker's pause.
	restart := at.Add(31 * time.Minute)
	d.Now = func() time.Time { return restart }
	snap.Timestamp = restart
	next := &Arbiter{Ledger: NewLedger()}
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, next)
	if !next.Ledger.DomainBreakerOpen(restart) || next.Ledger.BreakerOpen(restart) {
		t.Fatalf("new leader: domain breaker open %t, other breaker open %t; want the domain breaker restored and the other closed",
			next.Ledger.DomainBreakerOpen(restart), next.Ledger.BreakerOpen(restart))
	}
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("maintenance evacuation with the domain breaker open: %+v patches=%d, want submitted", got, cl.patches)
	}
}

// TestReconcileBacksOffOnlyTheFailedMovesKind: a failed domain move sets no
// failure backoff for the other moves; a failed evacuation does.
func TestReconcileBacksOffOnlyTheFailedMovesKind(t *testing.T) {
	for reason, wantBackoff := range map[string]bool{policy.ReasonDomainFragmentation: false, policy.ReasonNodeMaintenance: true} {
		t.Run(reason, func(t *testing.T) {
			d, cl, _, _, _, _ := dispatchFixture(t, false)
			d.Now = func() time.Time { return testNow }
			failMove(t, cl.Client, reason, testNow)
			_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
			if err != nil {
				t.Fatal(err)
			}
			d.reconcileDispatches(context.Background(), j, func(dispatchEntry) bool { return true })
			if j.Entries[0].Phase != dispatchFailed || (j.BackoffUntil != nil) != wantBackoff {
				t.Fatalf("after a failed %s move: phase %s, backoff %v; want failed, backoff %t", reason, j.Entries[0].Phase, j.BackoffUntil, wantBackoff)
			}
		})
	}
}

// TestDispatchBudgetKeepsDomainMovesApart checks the budget of each kind of
// move against requests of the other kind and another requester's migration.
func TestDispatchBudgetKeepsDomainMovesApart(t *testing.T) {
	domain := pinnedCandidate("prod/a", "source", "target")
	other := cand("prod/a", "source", "target")
	other.Reason = policy.ReasonNodeMaintenance
	foreign := map[string]string{migrationRequestPrefix + "2f1c7c1e-8f5e-4d55-9a53-3c3f8b7c2d10": `{"schemaVersion":"v1"}`}
	hourlyDomain := func(n int) func() []dispatchEntry {
		return func() []dispatchEntry {
			out := make([]dispatchEntry, 0, n)
			for i := range n {
				out = append(out, journalMove(t, fmt.Sprintf("prod/x%d", i), fmt.Sprintf("n%d", i), policy.ReasonDomainFragmentation, true, testNow.Add(-5*time.Minute)))
			}
			return out
		}
	}
	for _, tc := range []struct {
		name                  string
		entries               func() []dispatchEntry
		annotate              string // workload that carries another requester's migration
		backoff               bool
		editCfg               func(*config.Config)
		wantDomain, wantOther string // budget reasons for the domain move and the other move
	}{
		{name: "three unresolved domain moves", entries: func() []dispatchEntry {
			return []dispatchEntry{unresolvedMove(t, "prod/x1", "n1", policy.ReasonDomainFragmentation),
				unresolvedMove(t, "prod/x2", "n2", policy.ReasonDomainFragmentation), unresolvedMove(t, "prod/x3", "n3", policy.ReasonDomainFragmentation)}
		}, wantDomain: "InFlightCap"},
		{name: "nineteen domain moves this hour and another requester's migration", entries: hourlyDomain(19), annotate: "other", wantOther: "InFlightCap"},
		{name: "twenty domain moves this hour", entries: hourlyDomain(20), wantDomain: "HourlyCap"},
		{name: "an unresolved evacuation", entries: func() []dispatchEntry {
			return []dispatchEntry{unresolvedMove(t, "prod/x1", "n1", policy.ReasonNodeMaintenance)}
		}, wantOther: "InFlightCap"},
		{name: "an unresolved evacuation with domain cap of one", entries: func() []dispatchEntry {
			return []dispatchEntry{unresolvedMove(t, "prod/x1", "n1", policy.ReasonNodeMaintenance)}
		}, editCfg: func(c *config.Config) { c.Policies.DomainDefragmentation.MaxInFlight = 1 }, wantOther: "InFlightCap"},
		{name: "another requester's migration on another workload", annotate: "other", wantOther: "InFlightCap"},
		{name: "another requester's migration on the moved workload", annotate: "a", wantDomain: "WorkloadBusy", wantOther: "WorkloadBusy"},
		{name: "a domain move of the moved workload", entries: func() []dispatchEntry {
			return []dispatchEntry{unresolvedMove(t, "prod/a", "n1", policy.ReasonDomainFragmentation)}
		}, wantDomain: "WorkloadBusy", wantOther: "WorkloadBusy"},
		{name: "Alfred's own unresolved evacuation of the moved workload", entries: func() []dispatchEntry {
			return []dispatchEntry{unresolvedMove(t, "prod/a", "another-node", policy.ReasonNodeMaintenance)}
		}, wantDomain: "WorkloadBusy", wantOther: "WorkloadBusy"},
		{name: "a domain move waits for its source node to cool", entries: func() []dispatchEntry {
			return []dispatchEntry{journalMove(t, "prod/x1", "source", policy.ReasonDomainFragmentation, true, testNow.Add(-5*time.Minute))}
		}, wantDomain: "NodeCooldown"},
		{name: "failure backoff of the other moves", backoff: true, wantOther: "FailureBackoff"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			captured := capturedOwnersOf("prod/a", "prod/other")
			for i := range captured.InferenceServices {
				if captured.InferenceServices[i].Name == tc.annotate {
					captured.InferenceServices[i].Annotations = foreign
				}
			}
			j := &dispatchJournal{Version: "v1", Entries: []dispatchEntry{}}
			if tc.entries != nil {
				j.Entries = tc.entries()
			}
			if tc.backoff {
				until := testNow.Add(time.Minute)
				j.BackoffUntil = &until
			}
			cfg := config.Default()
			if tc.editCfg != nil {
				tc.editCfg(cfg)
			}
			if got := dispatchBudget(captured, j, domain, cfg, testNow, nil); got != tc.wantDomain {
				t.Errorf("domain move: %q, want %q", got, tc.wantDomain)
			}
			if got := dispatchBudget(captured, j, other, cfg, testNow, nil); got != tc.wantOther {
				t.Errorf("evacuation: %q, want %q", got, tc.wantOther)
			}
		})
	}
}

// addPinnedWorkload adds the workload prod/<name>: a copy of prod/a whose one
// Instance runs on its own node, <name>-node, in the source zone.
func addPinnedWorkload(t *testing.T, cl client.Client, name string) {
	t.Helper()
	ctx := context.Background()
	var isvc v1beta1.InferenceService
	var ir v1beta1.InferenceReplica
	var pod corev1.Pod
	var node corev1.Node
	for key, obj := range map[types.NamespacedName]client.Object{
		{Namespace: "prod", Name: "a"}: &isvc, {Namespace: "prod", Name: "a-engine"}: &ir,
		{Namespace: "prod", Name: "source-pod"}: &pod, {Name: "source"}: &node,
	} {
		if err := cl.Get(ctx, key, obj); err != nil {
			t.Fatal(err)
		}
	}
	owner := func(kind, name string, uid types.UID) []metav1.OwnerReference {
		return []metav1.OwnerReference{{APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: kind, Name: name, UID: uid, Controller: ptr.To(true)}}
	}
	nodeName := name + "-node"
	isvc.ObjectMeta = metav1.ObjectMeta{Namespace: "prod", Name: name, UID: types.UID(name + "-uid"), Generation: isvc.Generation}
	ir.ObjectMeta = metav1.ObjectMeta{Namespace: "prod", Name: name + "-engine", UID: types.UID(name + "-ir-uid"), Generation: ir.Generation,
		OwnerReferences: owner("InferenceService", name, isvc.UID)}
	ir.Spec.ParentRef = &v1beta1.ParentReference{Name: name}
	labels := pod.Labels
	labels["ome.io/inferenceservice"] = name
	pod.ObjectMeta = metav1.ObjectMeta{Namespace: "prod", Name: name + "-pod", UID: types.UID(name + "-pod-uid"), Generation: pod.Generation, Labels: labels,
		OwnerReferences: owner("InferenceReplica", ir.Name, ir.UID)}
	pod.Spec.NodeName = nodeName
	node.ObjectMeta = metav1.ObjectMeta{Name: nodeName, UID: types.UID(nodeName),
		Labels: map[string]string{"kubernetes.io/hostname": nodeName, "topology.kubernetes.io/zone": "source-zone"}}
	for _, obj := range []client.Object{&node, &isvc, &ir, &pod} {
		if err := cl.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
}

type dispatchCase struct {
	d      *Dispatcher
	cl     *dispatchClient
	cfg    *config.Config
	leader *Arbiter
	now    time.Time
	moves  []policy.Candidate
}

func newDispatchCase(t *testing.T) *dispatchCase {
	t.Helper()
	d, cl, _, c, cfg, a := dispatchFixture(t, false)
	f := &dispatchCase{d: d, cl: cl, cfg: cfg, leader: a, now: testNow, moves: []policy.Candidate{c}}
	d.Now = func() time.Time { return f.now }
	return f
}

func newDomainCase(t *testing.T, names ...string) *dispatchCase {
	t.Helper()
	f := newDispatchCase(t)
	c := f.moves[0]
	c.Policy, c.Reason = "domaindefragmentation", policy.ReasonDomainFragmentation
	c.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: "topology.kubernetes.io/zone", Values: []string{"target-zone"}}
	c.PlacementTimeout = 5 * time.Minute
	c.Beneficiary = "waiting/gang/engine/0@source-zone"
	addBeneficiaryGang(t, f.cl.Client, "waiting", "gang")
	f.d.Options.APIVersion = "v2"
	f.d.Simulator = simulationFunc(func(context.Context, scheduling.Request) (scheduling.Result, error) {
		t.Fatal("a pinned move must not be simulated")
		return scheduling.Result{}, nil
	})
	moves := []policy.Candidate{c}
	for _, name := range names {
		addPinnedWorkload(t, f.cl.Client, name)
		m := c
		m.Workload, m.FromNode = types.NamespacedName{Namespace: "prod", Name: name}, name+"-node"
		moves = append(moves, m)
	}
	f.moves = moves
	f.d.Policies = []policy.Policy{&stubPolicy{out: moves}}
	return f
}

func (f *dispatchCase) observe(t *testing.T) *snapshot.ClusterSnapshot {
	t.Helper()
	snap, err := f.d.freshObservation(t.Context(), f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func (f *dispatchCase) runPlanAt(t *testing.T, offset time.Duration, plan ...policy.Candidate) []Decision {
	t.Helper()
	f.now = testNow.Add(offset)
	f.d.Policies = []policy.Policy{&stubPolicy{out: plan}}
	_, ds := f.d.Execute(t.Context(), f.observe(t), plan, f.cfg, f.leader)
	return ds
}

func evacuationsOf(moves []policy.Candidate, reason string) []policy.Candidate {
	out := make([]policy.Candidate, len(moves))
	for i, m := range moves {
		out[i] = evacuationOf(m, reason)
	}
	return out
}

// journaledDomainMoves returns the workloads of the domain moves the journal
// holds, checking each is a version 2 request.
func journaledDomainMoves(t *testing.T, cl client.Client) []string {
	t.Helper()
	_, j, err := loadDispatchJournal(context.Background(), cl, "ome")
	if err != nil {
		t.Fatal(err)
	}
	var workloads []string
	for _, e := range j.Entries {
		if req, err := requestForEntry(e); err != nil || req.SchemaVersion != "v2" || req.Reason != policy.ReasonDomainFragmentation {
			t.Fatalf("journal entry %+v: request %+v, %v; want a version 2 domain move", e, req, err)
		}
		workloads = append(workloads, e.Workload.String())
	}
	return workloads
}

// frozenCache is a cache that saw the cluster as it is now and sees no later
// write.
func frozenCache(t *testing.T, cl client.Client) client.Reader {
	t.Helper()
	var nodes corev1.NodeList
	var pods corev1.PodList
	var isvcs v1beta1.InferenceServiceList
	var irs v1beta1.InferenceReplicaList
	var objects []client.Object
	for _, list := range []client.ObjectList{&nodes, &pods, &isvcs, &irs} {
		if err := cl.List(context.Background(), list); err != nil {
			t.Fatal(err)
		}
	}
	for i := range nodes.Items {
		objects = append(objects, &nodes.Items[i])
	}
	for i := range pods.Items {
		objects = append(objects, &pods.Items[i])
	}
	for i := range isvcs.Items {
		objects = append(objects, &isvcs.Items[i])
	}
	for i := range irs.Items {
		objects = append(objects, &irs.Items[i])
	}
	return fake.NewClientBuilder().WithScheme(cl.Scheme()).WithObjects(objects...).Build()
}

// sourceCaptures counts, by workload name, the lossless reads of a move's
// source Pods, which only a preflight past its first policy replay makes.
func sourceCaptures(cl client.WithWatch, moves []policy.Candidate, counts map[string]int) client.Reader {
	return interceptor.NewClient(cl, interceptor.Funcs{
		List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if o := (&client.ListOptions{}).ApplyOptions(opts); o.LabelSelector != nil {
				for _, m := range moves {
					if o.LabelSelector.Matches(labels.Set{"ome.io/inferenceservice": m.Workload.Name, "component": "engine", "ome.io/instance-index": "0"}) {
						counts[m.Workload.Name]++
					}
				}
			}
			return w.List(ctx, list, opts...)
		},
	})
}

// TestDomainLaneSubmitsMovesUpToMaxInFlightInOnePass: three admitted domain
// moves are all requested in one pass with maxInFlight 3; with maxInFlight 2
// the first two are, and the third waits. Each request counts toward the next
// move's budget at once, also while the cache the replays read lags behind.
func TestDomainLaneSubmitsMovesUpToMaxInFlightInOnePass(t *testing.T) {
	for _, tc := range []struct {
		maxInFlight int
		lagging     bool
	}{{3, false}, {2, false}, {2, true}} {
		t.Run(fmt.Sprintf("maxInFlight=%d/laggingCache=%t", tc.maxInFlight, tc.lagging), func(t *testing.T) {
			f := newDomainCase(t, "b", "c")
			maxInFlight := tc.maxInFlight
			f.cfg.Policies.DomainDefragmentation.MaxInFlight = maxInFlight
			if tc.lagging {
				f.d.CacheReader = frozenCache(t, f.cl.Client)
			}
			_, decisions := f.d.Execute(context.Background(), f.observe(t), f.moves, f.cfg, f.leader)
			if f.cl.patches != maxInFlight {
				t.Fatalf("%d requests in one pass, want %d", f.cl.patches, maxInFlight)
			}
			for i, m := range f.moves {
				got := decisionFor(t, decisions, m.Workload.String())
				if i < maxInFlight && (got.DispatchStatus != "submitted" || got.RequestUUID == "") {
					t.Fatalf("move %d: %+v, want submitted", i, got)
				}
				if i >= maxInFlight && (got.DispatchStatus != "withheld" || got.DispatchReason != "InFlightCap") {
					t.Fatalf("move %d: %+v, want withheld InFlightCap", i, got)
				}
			}
			if got := journaledDomainMoves(t, f.cl.Client); len(got) != maxInFlight {
				t.Fatalf("journaled moves %v, want %d", got, maxInFlight)
			}
		})
	}
}

// TestDomainLaneSubmitsTheMoveBehindAWithheldOne: the first move's fresh
// replay is gone, so it is withheld; the move behind it is still requested.
func TestDomainLaneSubmitsTheMoveBehindAWithheldOne(t *testing.T) {
	f := newDomainCase(t, "b")
	f.d.Policies = []policy.Policy{&stubPolicy{out: f.moves[1:]}}
	_, decisions := f.d.Execute(context.Background(), f.observe(t), f.moves, f.cfg, f.leader)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "withheld" || got.DispatchReason != "PolicyNoLongerEligible" {
		t.Fatalf("first move: %+v, want withheld PolicyNoLongerEligible", got)
	}
	if got := decisionFor(t, decisions, "prod/b"); got.DispatchStatus != "submitted" || f.cl.patches != 1 {
		t.Fatalf("second move: %+v patches=%d, want submitted", got, f.cl.patches)
	}
}

// addSecondInstance gives prod/a a second Instance, index 1, on node source-1.
func addSecondInstance(t *testing.T, cl client.Client) {
	t.Helper()
	ctx := context.Background()
	var ir v1beta1.InferenceReplica
	var pod corev1.Pod
	var node corev1.Node
	for key, obj := range map[types.NamespacedName]client.Object{
		{Namespace: "prod", Name: "a-engine"}: &ir, {Namespace: "prod", Name: "source-pod"}: &pod, {Name: "source"}: &node,
	} {
		if err := cl.Get(ctx, key, obj); err != nil {
			t.Fatal(err)
		}
	}
	row := ir.Status.InstanceStatuses[0]
	row.Index = 1
	ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, row)
	if err := cl.Update(ctx, &ir); err != nil {
		t.Fatal(err)
	}
	labels := pod.Labels
	labels["ome.io/instance-index"] = "1"
	pod.ObjectMeta = metav1.ObjectMeta{Namespace: "prod", Name: "source-pod-1", UID: "pod-1-uid", Generation: pod.Generation, Labels: labels, OwnerReferences: pod.OwnerReferences}
	pod.Spec.NodeName = "source-1"
	node.ObjectMeta = metav1.ObjectMeta{Name: "source-1", UID: "source-1",
		Labels: map[string]string{"kubernetes.io/hostname": "source-1", "topology.kubernetes.io/zone": "source-zone"}}
	for _, obj := range []client.Object{&node, &pod} {
		if err := cl.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
}

// TestDomainLaneRequestsOneMoveOfAWorkloadPerPass: the plan moves both
// Instances of one workload; one is requested.
func TestDomainLaneRequestsOneMoveOfAWorkloadPerPass(t *testing.T) {
	d, cl, _, c, cfg, a := pinnedFixture(t, false)
	addSecondInstance(t, cl.Client)
	second := c
	second.Instance, second.FromNode = 1, "source-1"
	moves := []policy.Candidate{c, second}
	d.Policies = []policy.Policy{&stubPolicy{out: moves}}
	snap, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if instances := snap.Workloads[c.Workload].Components[c.Component].Instances; len(instances) != 2 || !instances[1].ObservationValid {
		t.Fatalf("fixture must observe two valid Instances: %+v", instances)
	}
	_, decisions := d.Execute(context.Background(), snap, moves, cfg, a)
	if cl.patches != 1 || len(journaledDomainMoves(t, cl.Client)) != 1 {
		t.Fatalf("%d requests for two Instances of one workload, want 1", cl.patches)
	}
	if len(decisions) != len(moves) {
		t.Fatalf("decisions = %d, want %d: %+v", len(decisions), len(moves), decisions)
	}
	byInstance := map[int32]Decision{}
	for _, got := range decisions {
		byInstance[got.Candidate.Instance] = got
	}
	var submitted, rejected int
	for _, inst := range []int32{0, 1} {
		got, ok := byInstance[inst]
		if !ok {
			t.Fatalf("missing decision for instance %d in %+v", inst, decisions)
		}
		switch {
		case got.DispatchStatus == dispatchSubmitted:
			submitted++
		case !got.Admitted && got.Reason == RejectWorkloadBusy:
			rejected++
		default:
			t.Fatalf("instance %d = %+v, want submitted or rejected %s", inst, got, RejectWorkloadBusy)
		}
	}
	if submitted != 1 || rejected != 1 {
		t.Fatalf("submitted=%d rejected=%d, want 1 each: %+v", submitted, rejected, decisions)
	}
}

// TestDomainLaneStopsAtTheHourlyCap: with maxMovesPerHour 2, two moves are
// requested; the third reaches the cap in its preflight's admission, which
// counts the two requests of this pass, before any read of its source; the
// fourth is withheld without a preflight.
func TestDomainLaneStopsAtTheHourlyCap(t *testing.T) {
	f := newDomainCase(t, "b", "c", "e")
	f.cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 2
	snap := f.observe(t)
	sourceReads := map[string]int{}
	f.d.Reader = sourceCaptures(f.cl.Client.(client.WithWatch), f.moves, sourceReads)
	_, decisions := f.d.Execute(context.Background(), snap, f.moves, f.cfg, f.leader)
	if f.cl.patches != 2 {
		t.Fatalf("%d requests, want 2 under an hourly cap of 2", f.cl.patches)
	}
	for _, name := range []string{"prod/c", "prod/e"} {
		if got := decisionFor(t, decisions, name); got.DispatchStatus != "withheld" || got.DispatchReason != "HourlyCap" {
			t.Fatalf("%s: %+v, want withheld HourlyCap", name, got)
		}
	}
	if sourceReads["a"] == 0 || sourceReads["b"] == 0 {
		t.Fatalf("source captures %v: want a and b read", sourceReads)
	}
	if sourceReads["c"] != 0 || sourceReads["e"] != 0 {
		t.Fatalf("source captures %v: want neither c nor e read", sourceReads)
	}
}

// TestDomainLaneLeavesTheRestToTheNextPassAtTheDeadline: the dispatch
// deadline passes during the second move's preflight. The first move stays
// requested and journaled; the others are requested in the next pass.
func TestDomainLaneLeavesTheRestToTheNextPassAtTheDeadline(t *testing.T) {
	f := newDomainCase(t, "b", "c")
	snap := f.observe(t)
	ctx, cancel := context.WithCancel(context.Background())
	replay := &stubPolicy{out: f.moves}
	replay.onEvaluate = func() {
		// The first move's preflight replays twice; the second's first replay
		// runs past the deadline.
		if atomic.LoadInt64(&replay.calls) == 3 {
			cancel()
		}
	}
	f.d.Policies = []policy.Policy{replay}
	sourceReads := map[string]int{}
	f.d.Reader = sourceCaptures(f.cl.Client.(client.WithWatch), f.moves, sourceReads)
	_, decisions := f.d.Execute(ctx, snap, f.moves, f.cfg, f.leader)
	if sourceReads["a"] == 0 {
		t.Fatalf("source captures %v: want a read", sourceReads)
	}
	if sourceReads["c"] != 0 {
		t.Fatalf("the third move was preflighted after the deadline: source captures %v", sourceReads)
	}
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || f.cl.patches != 1 {
		t.Fatalf("first move: %+v patches=%d, want submitted", got, f.cl.patches)
	}
	if got := decisionFor(t, decisions, "prod/b"); got.DispatchStatus != "withheld" || got.DispatchReason != "DispatchDeadline" {
		t.Fatalf("second move: %+v, want withheld DispatchDeadline", got)
	}
	if got := decisionFor(t, decisions, "prod/c"); got.DispatchStatus != "withheld" || got.DispatchReason != "DispatchDeadline" {
		t.Fatalf("third move: %+v, want withheld DispatchDeadline", got)
	}
	if got := journaledDomainMoves(t, f.cl.Client); len(got) != 1 || got[0] != "prod/a" {
		t.Fatalf("journaled moves %v, want only prod/a", got)
	}

	replay.onEvaluate = nil
	f.d.Execute(context.Background(), f.observe(t), f.moves, f.cfg, f.leader)
	if got := journaledDomainMoves(t, f.cl.Client); f.cl.patches != 3 || len(got) != 3 {
		t.Fatalf("after the next pass: %d requests, journaled %v; want all three", f.cl.patches, got)
	}
}

// TestDomainLaneWaitsAfterAnUncertainWrite: when the first request's write
// fails before applying, it stays prepared and the remaining moves are withheld
// UnresolvedRequest.
func TestDomainLaneWaitsAfterAnUncertainWrite(t *testing.T) {
	f := newDomainCase(t, "b", "c")
	f.cl.failBeforeApply = true
	_, decisions := f.d.Execute(context.Background(), f.observe(t), f.moves, f.cfg, f.leader)
	for _, name := range []string{"prod/b", "prod/c"} {
		if got := decisionFor(t, decisions, name); got.DispatchStatus != "withheld" || got.DispatchReason != "UnresolvedRequest" {
			t.Fatalf("%s: %+v, want withheld UnresolvedRequest", name, got)
		}
	}
	if e := onlyJournalEntry(t, f.cl.Client); f.cl.patches != 1 || e.Phase != dispatchPrepared || e.Workload.Name != "a" {
		t.Fatalf("%d write attempts, journal entry %+v; want one prepared request of prod/a", f.cl.patches, e)
	}
}

// TestAnAbandonedDomainMoveHoldsNothing: a domain move abandoned this hour
// left the journal; its record counts toward neither domain cap and holds no
// lane.
func TestAnAbandonedDomainMoveHoldsNothing(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	cfg.Policies.DomainDefragmentation.MaxInFlight, cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 1, 1
	cm, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	left := testNow.Add(-30 * time.Second)
	j.records.Requests["5f0c6a52-3a5e-4d77-9d8e-6f1c2b7e0a11"] = requestRecord{Domain: true, Beneficiary: "prod/g/engine/0@r", Left: &left}
	if err := saveDispatchJournal(context.Background(), cl.Client, cm, j); err != nil {
		t.Fatal(err)
	}
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("domain move beside an abandoned one: %+v patches=%d, want submitted", got, cl.patches)
	}
}

// TestARetriedDomainRequestIsThePassesOnlyWrite: the write of a domain move
// failed, so its request stays prepared with an attempt. The next pass retries
// it alone: another admitted domain move waits for a later pass.
func TestARetriedDomainRequestIsThePassesOnlyWrite(t *testing.T) {
	f := newDomainCase(t, "b")
	f.cl.failBeforeApply = true
	f.runPlanAt(t, 0, f.moves[0])
	f.cl.failBeforeApply = false
	prepared := onlyJournalEntry(t, f.cl.Client)
	if prepared.Phase != dispatchPrepared || prepared.LastAttempt == nil {
		t.Fatalf("fixture: %+v, want a prepared request with an attempt", prepared)
	}
	patches := f.cl.patches
	ds := f.runPlanAt(t, time.Minute, f.moves...)
	if f.cl.patches-patches != 1 {
		t.Fatalf("%d writes, want 1", f.cl.patches-patches)
	}
	got := onlyJournalEntry(t, f.cl.Client)
	if got.UUID != prepared.UUID || got.Phase != dispatchSubmitted {
		t.Fatalf("journal entry = %+v, want submitted %s", got, prepared.UUID)
	}
	want := map[string]string{prepared.UUID: prepared.Payload}
	if reqs := requestsOn(t, f.cl.Client, "a"); !maps.Equal(reqs, want) {
		t.Fatalf("requests on prod/a = %v, want %v", reqs, want)
	}
	if reqs := requestsOn(t, f.cl.Client, "b"); len(reqs) != 0 {
		t.Fatalf("requests on prod/b = %v, want none", reqs)
	}
	if dec := decisionFor(t, ds, "prod/a"); dec.RequestUUID != prepared.UUID || dec.DispatchStatus != dispatchSubmitted {
		t.Fatalf("prod/a = %s (uuid=%s), want submitted %s", brief(dec), dec.RequestUUID, prepared.UUID)
	}
}

// brief is a decision in a few words.
func brief(d Decision) string {
	return fmt.Sprintf("admitted=%t reason=%q status=%q dispatch=%q", d.Admitted, d.Reason, d.DispatchStatus, d.DispatchReason)
}

func requireRejected(t *testing.T, got Decision, want string) {
	t.Helper()
	if got.Admitted || got.Reason != want || got.DispatchStatus != "" || got.DispatchReason != "" {
		t.Fatalf("decision = %s, want rejected %q", brief(got), want)
	}
}

func requireWithheld(t *testing.T, got Decision, want string) {
	t.Helper()
	if !got.Admitted || got.Reason != "" || got.DispatchStatus != "withheld" || got.DispatchReason != want {
		t.Fatalf("decision = %s, want withheld %q", brief(got), want)
	}
}

func requireRejectedOrWithheld(t *testing.T, got Decision, want string) {
	t.Helper()
	rejected := !got.Admitted && got.Reason == want && got.DispatchStatus == "" && got.DispatchReason == ""
	withheld := got.Admitted && got.Reason == "" && got.DispatchStatus == "withheld" && got.DispatchReason == want
	if !rejected && !withheld {
		t.Fatalf("decision = %s, want rejected or withheld %q", brief(got), want)
	}
}

func feasibleSimulator(calls *int) scheduling.Simulator {
	return simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
		if calls != nil {
			*calls++
		}
		return feasiblePrediction(r), nil
	})
}

// evacuationOf turns a fixture's pinned move into an evacuation of the same
// Instance.
func evacuationOf(c policy.Candidate, reason string) policy.Candidate {
	c.Policy, c.Reason = "nodehealth", reason
	c.RequiredTarget, c.PlacementTimeout, c.Beneficiary = nil, 0, ""
	return c
}

// domainMovesInFlight submits the fixture's domain moves of b, c and e and
// returns the fixture with them in flight: journaled, and on their
// InferenceServices.
func domainMovesInFlight(t *testing.T) *dispatchCase {
	t.Helper()
	f := newDomainCase(t, "b", "c", "e")
	f.runPlanAt(t, 0, f.moves[1:]...)
	if f.cl.patches != 3 {
		t.Fatalf("fixture: %d domain moves submitted, want 3", f.cl.patches)
	}
	return f
}

// A domain move never holds an evacuation, end to end: three domain moves
// really in flight, visible to the arbiter as migrations, and a new leader
// whose Ledger does not know them yet.
func TestAnEvacuationIsSubmittedBesideDomainMovesInFlight(t *testing.T) {
	for _, reason := range []string{policy.ReasonNodeUnhealthy, policy.ReasonNodeMaintenance} {
		t.Run(reason, func(t *testing.T) {
			f := domainMovesInFlight(t)
			evacuation := evacuationOf(f.moves[0], reason)
			f.d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{evacuation}}}
			f.d.Simulator = feasibleSimulator(nil)
			snap := f.observe(t)
			inFlight := 0
			for _, w := range snap.Workloads {
				inFlight += len(w.ActiveMigrations)
			}
			if inFlight != 3 {
				t.Fatalf("fixture: the observation shows %d migrations in flight, want 3", inFlight)
			}
			_, decisions := f.d.Execute(context.Background(), snap, []policy.Candidate{evacuation}, f.cfg, &Arbiter{Ledger: NewLedger()})
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || f.cl.patches != 4 {
				t.Fatalf("%s evacuation beside three domain moves in flight: %+v patches=%d, want submitted", reason, got, f.cl.patches)
			}
		})
	}
}

// A new leader keeps the domain caps: with three domain moves in flight a
// fourth is withheld, and with an hourly cap of three as well.
func TestANewLeaderKeepsTheDomainCaps(t *testing.T) {
	for name, tc := range map[string]struct {
		inFlight, hourly int
		want             string
	}{"in flight": {3, 20, "InFlightCap"}, "hourly": {10, 3, "HourlyCap"}} {
		t.Run(name, func(t *testing.T) {
			f := domainMovesInFlight(t)
			f.cfg.Policies.DomainDefragmentation.MaxInFlight, f.cfg.Policies.DomainDefragmentation.MaxMovesPerHour = tc.inFlight, tc.hourly
			f.leader = &Arbiter{Ledger: NewLedger()}
			got := decisionFor(t, f.runPlanAt(t, 0, f.moves[0]), "prod/a")
			requireRejectedOrWithheld(t, got, tc.want)
			if f.cl.patches != 3 {
				t.Fatalf("patches = %d, want 3", f.cl.patches)
			}
		})
	}
}

// A prepared domain request is retried under the caps too: with three domain
// moves unresolved, its retry waits.
func TestAPreparedDomainRetryObeysTheInFlightCap(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	prepared, err := newDispatchEntry(c, "isvc-uid", "a-engine", "ir-uid", "fingerprint", testNow.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	saveEntryFor(t, cl.Client, prepared, c.Beneficiary)
	for i := 1; i <= 3; i++ {
		saveJournalEntries(t, cl.Client, unresolvedMove(t, fmt.Sprintf("prod/x%d", i), fmt.Sprintf("n%d", i), policy.ReasonDomainFragmentation))
	}
	_, decisions := d.Execute(context.Background(), snap, nil, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "InFlightCap" || got.RequestUUID != prepared.UUID || cl.patches != 0 {
		t.Fatalf("retry of a prepared domain request beside three unresolved ones: %s uuid=%s patches=%d, want withheld InFlightCap", brief(got), got.RequestUUID, cl.patches)
	}
}

func evacuationAndDomainCase(t *testing.T) (*dispatchCase, []policy.Candidate) {
	t.Helper()
	f := newDomainCase(t, "b")
	evacuation := evacuationOf(f.moves[0], policy.ReasonNodeUnhealthy)
	plan := []policy.Candidate{f.moves[1], evacuation}
	f.d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{evacuation, f.moves[1]}}}
	f.d.Simulator = feasibleSimulator(nil)
	return f, plan
}

// An evacuation and a domain move are both requested in one pass.
func TestBothLanesSubmitInOnePass(t *testing.T) {
	f, plan := evacuationAndDomainCase(t)
	_, decisions := f.d.Execute(context.Background(), f.observe(t), plan, f.cfg, f.leader)
	for _, name := range []string{"prod/a", "prod/b"} {
		if got := decisionFor(t, decisions, name); got.DispatchStatus != "submitted" {
			t.Fatalf("%s: %+v, want submitted", name, got)
		}
	}
	if _, j, err := loadDispatchJournal(context.Background(), f.cl.Client, "ome"); err != nil || len(j.Entries) != 2 || f.cl.patches != 2 {
		t.Fatalf("journal %+v, %v, patches=%d; want two requests", j, err, f.cl.patches)
	}
}

// The dispatch deadline passes while the domain move is preflighted; the
// evacuation is already requested.
func TestTheEvacuationIsDispatchedBeforeTheDomainMoves(t *testing.T) {
	f, plan := evacuationAndDomainCase(t)
	snap := f.observe(t)
	ctx, cancel := context.WithCancel(context.Background())
	f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if o := (&client.ListOptions{}).ApplyOptions(opts); o.LabelSelector != nil &&
				o.LabelSelector.Matches(labels.Set{"ome.io/inferenceservice": "b", "component": "engine", "ome.io/instance-index": "0"}) {
				cancel() // the domain move's source capture
			}
			return w.List(ctx, list, opts...)
		},
	})
	_, decisions := f.d.Execute(ctx, snap, plan, f.cfg, f.leader)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || f.cl.patches != 1 {
		t.Fatalf("evacuation: %+v patches=%d, want submitted before the domain move used up the deadline", got, f.cl.patches)
	}
	if got := decisionFor(t, decisions, "prod/b"); got.DispatchStatus != "withheld" || got.DispatchReason != "DispatchDeadline" {
		t.Fatalf("domain move: %+v, want withheld DispatchDeadline", got)
	}
}

// The domain breaker is open; an evacuation is requested, which writes the
// journal; the next leader still finds the domain breaker open.
func TestTheDomainBreakerSurvivesOtherJournalWrites(t *testing.T) {
	d, cl, snap, c, cfg, _ := dispatchFixture(t, false)
	leader := &Arbiter{Ledger: NewLedger()}
	at := openDomainBreaker(t, d, cl.Client, snap, cfg, leader)
	evacuated := at.Add(31 * time.Minute)
	d.Now = func() time.Time { return evacuated }
	snap.Timestamp = evacuated
	if _, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, leader); decisionFor(t, decisions, "prod/a").DispatchStatus != "submitted" {
		t.Fatalf("fixture: the evacuation was not submitted: %+v", decisions)
	}
	later := evacuated.Add(time.Minute)
	d.Now = func() time.Time { return later }
	next := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, next)
	if !next.Ledger.DomainBreakerOpen(later) {
		t.Fatal("a new leader lost the open domain breaker after an evacuation was journaled")
	}
}

// With maxInFlight 2 the third move reaches the cap in its preflight and the
// fourth is not replayed.
func TestTheInFlightCapStopsTheWalk(t *testing.T) {
	f := newDomainCase(t, "b", "c", "e")
	f.cfg.Policies.DomainDefragmentation.MaxInFlight = 2
	replay := &stubPolicy{out: f.moves}
	f.d.Policies = []policy.Policy{replay}
	_, decisions := f.d.Execute(context.Background(), f.observe(t), f.moves, f.cfg, f.leader)
	// Two replays for each requested move, one for the move that meets the cap.
	if got := decisionFor(t, decisions, "prod/e"); f.cl.patches != 2 || got.DispatchReason != "InFlightCap" || atomic.LoadInt64(&replay.calls) != 5 {
		t.Fatalf("patches=%d, fourth move %+v, %d policy replays; want two requests, and the fourth move withheld InFlightCap without a replay", f.cl.patches, got, replay.calls)
	}
}

// A journal read that fails after a submission stops the domain lane.
func TestAFailedJournalReadStopsTheDomainLane(t *testing.T) {
	f := newDomainCase(t, "b", "c")
	snap := f.observe(t)
	patched, reads := false, 0
	f.cl.beforePatch = func() { patched = true }
	f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.ConfigMap); ok && key.Name == dispatchStateName && patched {
				// The first read after the request records it; the second is the
				// lane's, for the next move.
				if reads++; reads == 2 {
					return errors.New("journal unavailable")
				}
			}
			return w.Get(ctx, key, obj, opts...)
		},
	})
	_, decisions := f.d.Execute(context.Background(), snap, f.moves, f.cfg, f.leader)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || f.cl.patches != 1 {
		t.Fatalf("first move: %+v patches=%d, want submitted", got, f.cl.patches)
	}
	for _, name := range []string{"prod/b", "prod/c"} {
		if got := decisionFor(t, decisions, name); got.DispatchStatus != "withheld" || got.DispatchReason != "JournalUnavailable" {
			t.Fatalf("%s: %+v, want withheld JournalUnavailable", name, got)
		}
	}
}

// Only the domain moves of the last hour count toward the hourly cap.
func TestArbiterForgetsDomainMovesOlderThanAnHour(t *testing.T) {
	ledger := NewLedger()
	ledger.requests = map[string]journaledRequest{}
	for i := range 20 {
		ledger.requests[fmt.Sprintf("domain-%d", i)] = journaledRequest{domain: true, at: testNow.Add(-61 * time.Minute)}
	}
	snap := laneScenario(2).Build()
	if d := admit(t, &Arbiter{Ledger: ledger}, snap, config.Default(), pinnedCandidate("prod/w2", "src2", "dst2"))[0]; !d.Admitted {
		t.Fatalf("domain move after 20 domain moves older than an hour: %+v, want admitted", d)
	}
}

// One workload gets one request: an evacuation whose write did not apply is
// retried and lands, and the domain move of the same workload, admitted on
// the pass's older observation and replayed on a lagging cache, is held by the
// budget (WorkloadBusy).
func TestOneRequestForAWorkloadAcrossTheLanes(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	evacuation := evacuationOf(c, policy.ReasonNodeUnhealthy)
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{evacuation, c}}}
	d.Simulator = feasibleSimulator(nil)
	cl.failBeforeApply = true
	d.Execute(context.Background(), snap, []policy.Candidate{evacuation}, cfg, a)
	prepared := onlyJournalEntry(t, cl.Client)
	if prepared.Phase != dispatchPrepared {
		t.Fatalf("phase = %s, want prepared", prepared.Phase)
	}
	cl.failBeforeApply = false
	d.CacheReader = frozenCache(t, cl.Client)
	_, ds := d.Execute(t.Context(), snap, []policy.Candidate{c}, cfg, a)
	want := map[string]string{prepared.UUID: prepared.Payload}
	if got := requestsOn(t, cl.Client, "a"); !maps.Equal(got, want) {
		t.Fatalf("requests = %v, want %v", got, want)
	}
	if got := decisionOf(t, ds, evacuation.Policy); got.DispatchStatus != dispatchSubmitted || got.RequestUUID != prepared.UUID {
		t.Fatalf("evacuation = %s (uuid=%s), want submitted %s", brief(got), got.RequestUUID, prepared.UUID)
	}
	if got := decisionOf(t, ds, c.Policy); got.DispatchReason != RejectWorkloadBusy {
		t.Fatalf("domain move = %s, want %s", brief(got), RejectWorkloadBusy)
	}
}
