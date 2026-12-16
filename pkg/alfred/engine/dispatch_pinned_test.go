package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag"
	"sigs.k8s.io/ome/pkg/alfred/scheduling"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

	"strings"
	"sync/atomic"
)

// pinnedFixture is dispatchFixture with its candidate made the domain move
// the policy emits: pinned to the target zone, with a placement timeout, for
// migration API v2. Its simulator fails the test when called.
func pinnedFixture(t *testing.T, gang bool) (*Dispatcher, *dispatchClient, *snapshot.ClusterSnapshot, policy.Candidate, *config.Config, *Arbiter) {
	t.Helper()
	d, cl, snap, c, cfg, a := dispatchFixture(t, gang)
	c.Policy, c.Reason = "domaindefragmentation", policy.ReasonDomainFragmentation
	c.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: "topology.kubernetes.io/zone", Values: []string{"target-zone"}}
	c.PlacementTimeout = 5 * time.Minute
	c.Beneficiary = "waiting/gang/engine/0@source-zone"
	addBeneficiaryGang(t, cl.Client, "waiting", "gang")
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
	d.Options.APIVersion = "v2"
	snap.OMENativeExecutor = snapshot.OMENativeExecutorState{Available: true, WireVersion: "v2", Reason: "OperatorConfigured"}
	d.Simulator = simulationFunc(func(context.Context, scheduling.Request) (scheduling.Result, error) {
		t.Fatal("a pinned move must not be simulated")
		return scheduling.Result{}, nil
	})
	return d, cl, snap, c, cfg, a
}

// addWaitingGang creates the unbound, unschedulable pods of a gang that
// waits for room, as the scheduler leaves them.
func addWaitingGang(t *testing.T, cl client.Client, members int) {
	t.Helper()
	for i := range members {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "waiting", Name: fmt.Sprintf("gang-%d", i), UID: types.UID(fmt.Sprintf("gang-%d", i)),
				Labels: map[string]string{"scheduling.x-k8s.io/pod-group": "gang"}},
			Spec: corev1.PodSpec{SchedulerName: "ome-scheduler", Containers: []corev1.Container{{Name: "model", Image: "example.invalid/model:v1",
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")}}}}},
			Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}},
		}
		if err := cl.Create(context.Background(), pod); err != nil {
			t.Fatal(err)
		}
	}
}

// addBeneficiaryGang adds the InferenceService <namespace>/<name> with one
// pending pod of its engine Instance 0: a gang a domain move may serve.
func addBeneficiaryGang(t *testing.T, cl client.Client, namespace, name string) {
	t.Helper()
	for _, obj := range []client.Object{
		&v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: types.UID(namespace + "-" + name + "-uid")}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name + "-engine-0-leader",
			Labels: map[string]string{"ome.io/inferenceservice": name, "component": "engine", "ome.io/instance-index": "0"}},
			Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}}},
	} {
		if err := cl.Create(context.Background(), obj); err != nil {
			t.Fatal(err)
		}
	}
}

func onlyJournalEntry(t *testing.T, cl client.Client) dispatchEntry {
	t.Helper()
	_, j, err := loadDispatchJournal(context.Background(), cl, "ome")
	if err != nil || len(j.Entries) != 1 {
		t.Fatalf("journal = %+v, %v; want one entry", j, err)
	}
	return j.Entries[0]
}

// TestPinnedMoveIsSubmittedWhileAGangWaits: the gang a pinned move makes room
// for has 32 pending pods. They make a simulated move unsupported, but the
// pinned move is not simulated and is submitted as a version 2 request.
func TestPinnedMoveIsSubmittedWhileAGangWaits(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	addWaitingGang(t, cl.Client, 32)
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("pinned move while a gang waits: %+v patches=%d, want submitted once", got, cl.patches)
	}
	e := onlyJournalEntry(t, cl.Client)
	req, err := requestForEntry(e)
	if err != nil || req.SchemaVersion != "v2" || req.RequiredTarget == nil || req.RequiredTarget.TopologyKey != "topology.kubernetes.io/zone" ||
		req.RequiredTarget.Values[0] != "target-zone" || req.PlacementTimeoutSeconds != 300 || len(req.HintTargetNodes) != 1 || req.HintTargetNodes[0] != "target" {
		t.Fatalf("written request = %+v, %v; want version 2 pinned to target-zone with the hint", req, err)
	}

	// The control: the same move without a required target is simulated, and
	// the waiting gang's pending pod group withholds it.
	d, cl, snap, c, cfg, a = pinnedFixture(t, false)
	addWaitingGang(t, cl.Client, 32)
	c.RequiredTarget, c.PlacementTimeout = nil, 0
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
	d.Simulator = simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
		return feasiblePrediction(r), nil
	})
	_, decisions = d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "SourceUnsupported" || cl.patches != 0 {
		t.Fatalf("simulated move while a gang waits: %+v patches=%d, want withheld SourceUnsupported", got, cl.patches)
	}
}

// TestPinnedMovePreflightListsNoPodClusterWide: a pinned move is submitted
// without listing every Pod or Node from the lossless reader, so neither the
// size of a large cluster nor the simulation request's size limit bounds it.
func TestPinnedMovePreflightListsNoPodClusterWide(t *testing.T) {
	for _, gang := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "gang"}[gang], func(t *testing.T) {
			d, cl, snap, c, cfg, a := pinnedFixture(t, gang)
			wide := 0
			d.CacheReader = cl.Client
			d.Reader = clusterWideLists(cl.Client.(client.WithWatch), &wide)
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
				t.Fatalf("pinned move was not submitted: %+v patches=%d", got, cl.patches)
			}
			if wide != 0 {
				t.Fatalf("pinned preflight listed every Pod or Node %d times from the lossless reader", wide)
			}
		})
	}
}

func TestPinnedMoveNeedsNoSimulator(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, true)
	d.Simulator = nil
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("pinned move without a simulation worker: %+v patches=%d, want submitted", got, cl.patches)
	}
}

// touchSourceNodeAfterFirstRead changes the source Node after the first
// capture read it, as a busy cluster changes its objects during a preflight.
func touchSourceNodeAfterFirstRead(t *testing.T, cl client.WithWatch) client.Reader {
	reads := 0
	return interceptor.NewClient(cl, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if _, ok := obj.(*corev1.Node); !ok || key.Name != "source" {
				return nil
			}
			if reads++; reads == 1 {
				var node corev1.Node
				if err := c.Get(ctx, key, &node); err != nil {
					t.Fatal(err)
				}
				node.Annotations = map[string]string{"example.com/touched": "during preflight"}
				if err := c.Update(ctx, &node); err != nil {
					t.Fatal(err)
				}
			}
			return nil
		},
	})
}

// TestPinnedMoveIgnoresSchedulingStateChanges: the source Node changes
// between the two captures of a preflight. A TPU slice move compares the two
// captures and is withheld; a pinned move does not compare them.
func TestPinnedMoveIgnoresSchedulingStateChanges(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	d.CacheReader = cl.Client
	d.Reader = touchSourceNodeAfterFirstRead(t, cl.Client.(client.WithWatch))
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("pinned move after the source Node changed: %+v patches=%d, want submitted", got, cl.patches)
	}

	d, cl, snap, c, cfg, a = dispatchFixture(t, false)
	c = tpuSliceCandidate(c)
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
	d.CacheReader = cl.Client
	d.Reader = touchSourceNodeAfterFirstRead(t, cl.Client.(client.WithWatch))
	_, decisions = d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "SchedulingStateChanged" || cl.patches != 0 {
		t.Fatalf("TPU slice move after the source Node changed: %+v patches=%d, want withheld SchedulingStateChanged", got, cl.patches)
	}
}

// TestPinnedMoveNeedsTheSameRequiredTargetOnTheFreshPlan: the fresh policy
// evaluation must plan the move again with the same required target.
func TestPinnedMoveNeedsTheSameRequiredTargetOnTheFreshPlan(t *testing.T) {
	for name, change := range map[string]func(*policy.Candidate){
		"another domain": func(c *policy.Candidate) {
			c.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: "topology.kubernetes.io/zone", Values: []string{"other-zone"}}
		},
		"another key": func(c *policy.Candidate) {
			c.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: "example.com/rack", Values: []string{"target-zone"}}
		},
		"no required target": func(c *policy.Candidate) { c.RequiredTarget = nil },
	} {
		t.Run(name, func(t *testing.T) {
			d, cl, snap, c, cfg, a := pinnedFixture(t, false)
			replanned := c
			change(&replanned)
			d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{replanned}}}
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "PolicyNoLongerEligible" || cl.patches != 0 {
				t.Fatalf("fresh plan with %s: %+v patches=%d, want withheld PolicyNoLongerEligible", name, got, cl.patches)
			}
		})
	}
}

// TestPinnedMoveKeepsTheSourceIdentityChecks: the source Pod changes between
// the two captures of a preflight; the pinned move is withheld.
func TestPinnedMoveKeepsTheSourceIdentityChecks(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	d.CacheReader = cl.Client
	lists := 0
	d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := w.List(ctx, list, opts...); err != nil {
				return err
			}
			if _, ok := list.(*corev1.PodList); !ok {
				return nil
			}
			if lists++; lists == 1 {
				var pod corev1.Pod
				if err := w.Get(ctx, types.NamespacedName{Namespace: "prod", Name: "source-pod"}, &pod); err != nil {
					t.Fatal(err)
				}
				pod.Spec.Containers[0].Image = "example.invalid/model:v2"
				if err := w.Update(ctx, &pod); err != nil {
					t.Fatal(err)
				}
			}
			return nil
		},
	})
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "SourceChanged" || cl.patches != 0 {
		t.Fatalf("pinned move whose source changed: %+v patches=%d, want withheld SourceChanged", got, cl.patches)
	}
}

// TestPinnedRetryKeepsItsUUIDAndStaysPinned: a pinned request whose write
// failed is retried by a new leader with the same UUID and payload. Its
// journal entry records no target nodes, as a TPU slice move's does, but the
// retry still replays the pinned move.
func TestPinnedRetryKeepsItsUUIDAndStaysPinned(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	cl.failBeforeApply = true
	d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	prepared := onlyJournalEntry(t, cl.Client)
	if prepared.Phase != dispatchPrepared || len(prepared.Targets) != 0 {
		t.Fatalf("expected a prepared pinned request with no targets: %+v", prepared)
	}
	cl.failBeforeApply = false
	_, decisions := d.Execute(context.Background(), snap, nil, cfg, &Arbiter{Ledger: NewLedger()})
	got := decisionFor(t, decisions, "prod/a")
	if got.DispatchStatus != "submitted" || got.RequestUUID != prepared.UUID || cl.patches != 2 {
		t.Fatalf("retry: %+v patches=%d, want the prepared UUID submitted", got, cl.patches)
	}
	var owner v1beta1.InferenceService
	if err := cl.Client.Get(context.Background(), c.Workload, &owner); err != nil {
		t.Fatal(err)
	}
	if owner.Annotations[migrationRequestPrefix+prepared.UUID] != prepared.Payload {
		t.Fatalf("retry changed the request: %v", owner.Annotations)
	}
}

// TestPinnedMoveCoolsOnlyItsSourceNode: a pinned move predicts no target
// node, so it records none; its source node cools as any move's does, and a
// completed move stays without a target.
func TestPinnedMoveCoolsOnlyItsSourceNode(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	if _, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a); decisionFor(t, decisions, "prod/a").DispatchStatus != "submitted" {
		t.Fatalf("fixture dispatch failed: %+v", decisions)
	}
	e := onlyJournalEntry(t, cl.Client)
	_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	if len(e.Targets) != 0 || !journalNodeCooling(j, "source", cfg.PerNodeCooldown(), testNow, nil) || journalNodeCooling(j, "target", cfg.PerNodeCooldown(), testNow, nil) {
		t.Fatalf("targets %v: want none, the source cooling and the hinted node not", e.Targets)
	}

	var ir v1beta1.InferenceReplica
	if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	done, success := metav1.NewTime(testNow.Add(4*time.Minute)), true
	ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
		Phase: v1beta1.MigrationPhaseCompleted, StartedAt: metav1.NewTime(testNow), Deadline: metav1.NewTime(testNow.Add(time.Hour)), CompletedAt: &done, Succeeded: &success}}
	if err := cl.Client.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	d.Now = func() time.Time { return testNow.Add(5 * time.Minute) }
	_, decisions := d.Execute(context.Background(), snap, nil, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "completed" || got.RequestUUID != e.UUID {
		t.Fatalf("completed pinned move reported as %+v", got)
	}
	if completed := onlyJournalEntry(t, cl.Client); completed.Phase != dispatchCompleted || len(completed.Targets) != 0 {
		t.Fatalf("completed entry = %+v, want completed with no targets", completed)
	}
}

// pinnedDomainMoves is the domain defragmentation policy with its moves made
// executable and pinned to their planned domain, as the policy does with
// migration API v2.
type pinnedDomainMoves struct{ domaindefrag.Policy }

func (p *pinnedDomainMoves) Evaluate(snap *snapshot.ClusterSnapshot, cfg *config.Config) []policy.Candidate {
	out := p.Policy.Evaluate(snap, cfg)
	if snap.OMENativeExecutor.WireVersion != "v2" {
		return out
	}
	key := cfg.Policies.DomainDefragmentation.TopologyKey
	for i := range out {
		domain := snap.Nodes[out[i].HintTargetNodes[0]].Labels[key]
		out[i].Executable, out[i].AdvisoryReason = true, ""
		out[i].RequiredTarget = &snapshot.MigrationTarget{TopologyKey: key, Values: []string{domain}}
		out[i].PlacementTimeout = 5 * time.Minute
	}
	return out
}

// TestRunOnceRequestsAPinnedDomainMove follows a planned domain move through
// a decision pass while the gang it makes room for waits: the policy's move,
// pinned to its domain, is requested once as a version 2 request, unsimulated.
func TestRunOnceRequestsAPinnedDomainMove(t *testing.T) {
	loop, _, cl := domainMoveLoop(t, config.ModeExecute, &pinnedDomainMoves{})
	d := loop.Dispatcher.(*Dispatcher)
	d.Options.APIVersion = "v2"
	d.Simulator = simulationFunc(func(context.Context, scheduling.Request) (scheduling.Result, error) {
		t.Fatal("a pinned move must not be simulated")
		return scheduling.Result{}, nil
	})
	addWaitingGang(t, cl.Client, 32)
	observed, err := d.freshObservation(context.Background(), loop.Store.Get())
	if err != nil {
		t.Fatal(err)
	}
	loop.Snapshots = &stubSource{snap: observed}
	loop.RunOnce(context.Background())
	if cl.patches != 1 {
		t.Fatalf("%d InferenceService patches, want the pinned move requested once", cl.patches)
	}
	req, err := requestForEntry(onlyJournalEntry(t, cl.Client))
	if err != nil || req.SchemaVersion != "v2" || req.Reason != policy.ReasonDomainFragmentation || req.RequiredTarget == nil ||
		req.RequiredTarget.TopologyKey != "topology.kubernetes.io/zone" || req.RequiredTarget.Values[0] != "target-zone" {
		t.Fatalf("written request = %+v, %v; want a version 2 domain move pinned to target-zone", req, err)
	}
}

// A prepared version 2 request must not be written by an Alfred restarted
// with --migration-api-version=v1, even while a policy still plans the move.
func TestAPinnedRetryIsNotWrittenWithMigrationAPIV1(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	cl.failBeforeApply = true
	d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if prepared := onlyJournalEntry(t, cl.Client); prepared.Phase != dispatchPrepared || cl.patches != 1 {
		t.Fatalf("fixture: %+v patches=%d, want one prepared request", prepared, cl.patches)
	}
	cl.failBeforeApply = false
	d.Options.APIVersion = "v1"
	snap.OMENativeExecutor.WireVersion = "v1"
	_, decisions := d.Execute(context.Background(), snap, nil, cfg, &Arbiter{Ledger: NewLedger()})
	if got := decisionFor(t, decisions, "prod/a"); cl.patches != 1 || len(ownerRequests(t, cl.Client, "a")) != 0 || got.DispatchReason != RejectMigrationAPIVersion {
		t.Fatalf("retry with migration API v1: %+v patches=%d requests=%v, want withheld %s and nothing written",
			got, cl.patches, ownerRequests(t, cl.Client, "a"), RejectMigrationAPIVersion)
	}
}

// The Instance's Pod was replaced after the policy's observation was taken:
// the lossless source no longer is what the policy judged, whichever
// observation is the older.
func TestAPinnedMoveIsTiedToTheLosslessSource(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		staleSnapshot, staleCache bool
	}{{"the pass's observation is older", true, false}, {"the cache is older", false, true}, {"both are older", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			d, cl, snap, c, cfg, a := pinnedFixture(t, false)
			if tc.staleCache {
				d.CacheReader = frozenCache(t, cl.Client)
			}
			ctx := context.Background()
			var pod corev1.Pod
			if err := cl.Client.Get(ctx, types.NamespacedName{Namespace: "prod", Name: "source-pod"}, &pod); err != nil {
				t.Fatal(err)
			}
			if err := cl.Client.Delete(ctx, &pod); err != nil {
				t.Fatal(err)
			}
			pod.UID, pod.ResourceVersion = "pod-uid-2", ""
			if err := cl.Client.Create(ctx, &pod); err != nil {
				t.Fatal(err)
			}
			if !tc.staleSnapshot {
				fresh, err := d.freshObservation(ctx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				snap = fresh
			}
			_, decisions := d.Execute(ctx, snap, []policy.Candidate{c}, cfg, a)
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "SourceChanged" || cl.patches != 0 {
				t.Fatalf("pinned move of a replaced Instance: %+v patches=%d, want withheld SourceChanged", got, cl.patches)
			}
		})
	}
}

// The plan moves to another domain between the two replays of one preflight.
func TestAPinnedMoveNeedsTheSamePlanOnTheFinalReplay(t *testing.T) {
	for name, replan := range map[string]func(policy.Candidate) []policy.Candidate{
		"another domain": func(c policy.Candidate) []policy.Candidate {
			c.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: "topology.kubernetes.io/zone", Values: []string{"other-zone"}}
			return []policy.Candidate{c}
		},
		"no longer planned": func(policy.Candidate) []policy.Candidate { return nil },
	} {
		t.Run(name, func(t *testing.T) {
			d, cl, snap, c, cfg, a := pinnedFixture(t, false)
			replay := &stubPolicy{out: []policy.Candidate{c}}
			replay.onEvaluate = func() {
				if atomic.LoadInt64(&replay.calls) == 2 {
					replay.out = replan(c)
				}
			}
			d.Policies = []policy.Policy{replay}
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "PolicyNoLongerEligible" || cl.patches != 0 {
				t.Fatalf("final replay %s: %+v patches=%d, want withheld PolicyNoLongerEligible", name, got, cl.patches)
			}
		})
	}
}

// The replay plans another Instance of the workload, or the same Instance off
// another node: neither authorizes the admitted move.
func TestAFreshPlanForAnotherInstanceOrNodeAuthorizesNothing(t *testing.T) {
	for name, replan := range map[string]func(*policy.Candidate){
		"another Instance": func(c *policy.Candidate) { c.Instance = 1 },
		"another node":     func(c *policy.Candidate) { c.FromNode = "source-1" },
	} {
		t.Run(name, func(t *testing.T) {
			d, cl, _, c, cfg, a := pinnedFixture(t, false)
			addSecondInstance(t, cl.Client)
			replanned := c
			replan(&replanned)
			d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{replanned}}}
			snap, err := d.freshObservation(context.Background(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "PolicyNoLongerEligible" || cl.patches != 0 {
				t.Fatalf("fresh plan for %s: %+v patches=%d, want withheld PolicyNoLongerEligible", name, got, cl.patches)
			}
		})
	}
}

// An unrelated change to the InferenceService that the cache has not seen
// must not withhold the move.
func TestAPinnedMoveIsSubmittedWhenTheCacheLagsBehindItsOwner(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	d.CacheReader = frozenCache(t, cl.Client)
	var owner v1beta1.InferenceService
	if err := cl.Client.Get(context.Background(), c.Workload, &owner); err != nil {
		t.Fatal(err)
	}
	owner.Annotations = map[string]string{"example.com/touched": "after the cache"}
	if err := cl.Client.Update(context.Background(), &owner); err != nil {
		t.Fatal(err)
	}
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("a lagging cache must not withhold the pinned move: %+v patches=%d", got, cl.patches)
	}
}

// A move with a placement timeout and no required target is still simulated
// and records its target.
func TestATimeoutOnlyMoveIsStillSimulated(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	c.RequiredTarget = nil
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
	simulated := 0
	d.Simulator = feasibleSimulator(&simulated)
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	e := onlyJournalEntry(t, cl.Client)
	req, err := requestForEntry(e)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || simulated == 0 || len(e.Targets) == 0 ||
		err != nil || req.SchemaVersion != "v2" || req.RequiredTarget != nil || req.PlacementTimeoutSeconds != 300 {
		t.Fatalf("timeout-only move: %+v simulated=%d targets=%v request=%+v, %v; want simulated and submitted as version 2", got, simulated, e.Targets, req, err)
	}
}

// A pinned retry is held to its journaled source fingerprint.
func TestAPinnedRetryKeepsItsSourceFence(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	cl.failBeforeApply = true
	d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	cl.failBeforeApply = false
	var pod corev1.Pod
	if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "source-pod"}, &pod); err != nil {
		t.Fatal(err)
	}
	pod.Spec.Containers[0].Image = "example.invalid/model:v2"
	if err := cl.Client.Update(context.Background(), &pod); err != nil {
		t.Fatal(err)
	}
	_, decisions := d.Execute(context.Background(), snap, nil, cfg, &Arbiter{Ledger: NewLedger()})
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "SourceChanged" || cl.patches != 1 {
		t.Fatalf("pinned retry after its source changed: %+v patches=%d, want withheld SourceChanged", got, cl.patches)
	}
}

// A journal entry maps back to a candidate with every value of its required
// target.
func TestAJournalEntryKeepsEveryTargetValue(t *testing.T) {
	c := pinnedCandidate("prod/a", "n17", "n42")
	c.RequiredTarget.Values = []string{"r7", "r8"}
	e, err := newDispatchEntry(c, "uid", "ir", "ir-uid", "fp", testNow)
	if err != nil {
		t.Fatal(err)
	}
	if got := entryCandidate(e).RequiredTarget; got == nil || len(got.Values) != 2 || got.Values[1] != "r8" || !strings.Contains(e.Payload, `"values":["r7","r8"]`) {
		t.Fatalf("entry %s maps to target %+v, want both values", e.Payload, got)
	}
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

func ownerRequests(t *testing.T, cl client.Client, workload string) map[string]string {
	t.Helper()
	var owner v1beta1.InferenceService
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: workload}, &owner); err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for key, value := range owner.Annotations {
		if strings.HasPrefix(key, migrationRequestPrefix) {
			out[key] = value
		}
	}
	return out
}

func feasibleSimulator(calls *int) scheduling.Simulator {
	return simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
		if calls != nil {
			*calls++
		}
		return feasiblePrediction(r), nil
	})
}
