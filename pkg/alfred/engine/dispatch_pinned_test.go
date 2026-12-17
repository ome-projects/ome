package engine

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag"
	"sigs.k8s.io/ome/pkg/alfred/scheduling"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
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

// addPendingPodGroup creates scheduler-only unschedulable pods carrying the
// pod-group label (distinct from the InferenceService-labeled beneficiary pod
// created by addBeneficiaryGang).
func addPendingPodGroup(t *testing.T, cl client.Client, namespace, group string, members int) {
	t.Helper()
	for i := range members {
		name := fmt.Sprintf("%s-%d", group, i)
		createObject(t, cl, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: namespace,
				Name:      name,
				UID:       types.UID(namespace + "-" + name),
				Labels:    map[string]string{"scheduling.x-k8s.io/pod-group": group},
			},
			Spec: corev1.PodSpec{SchedulerName: "ome-scheduler", Containers: []corev1.Container{{Name: "model", Image: "example.invalid/model:v1",
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")}}}}},
			Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}},
		})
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
	j := loadedJournal(t, cl)
	if len(j.Entries) != 1 {
		t.Fatalf("journal = %+v, want one entry", j.Entries)
	}
	return j.Entries[0]
}

func journalEntry(t *testing.T, cl client.Client, id string) dispatchEntry {
	t.Helper()
	entries := loadedJournal(t, cl).Entries
	for _, e := range entries {
		if e.UUID == id {
			return e
		}
	}
	t.Fatalf("missing journal entry %q in %+v", id, entries)
	return dispatchEntry{}
}

func decodeEntryRequest(t *testing.T, e dispatchEntry) migrationRequest {
	t.Helper()
	req, err := requestForEntry(e)
	if err != nil {
		t.Fatalf("decode request %s: %v", e.UUID, err)
	}
	return req
}

func assertRequiredTarget(t *testing.T, req migrationRequest, key string, values ...string) {
	t.Helper()
	if req.RequiredTarget == nil {
		t.Fatalf("required target = nil, want %s=%v", key, values)
	}
	if req.RequiredTarget.TopologyKey != key {
		t.Errorf("topology key = %q, want %q", req.RequiredTarget.TopologyKey, key)
	}
	if !slices.Equal(req.RequiredTarget.Values, values) {
		t.Errorf("target values = %v, want %v", req.RequiredTarget.Values, values)
	}
}

// TestPinnedMoveIsSubmittedWhileAGangWaits: the gang a pinned move makes room
// for has 32 pending pods. They make a simulated move unsupported, but the
// pinned move is not simulated and is submitted as a version 2 request.
func TestPinnedMoveIsSubmittedWhileAGangWaits(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	addPendingPodGroup(t, cl.Client, "waiting", "gang", 32)
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("pinned move while a gang waits: %+v patches=%d, want submitted once", got, cl.patches)
	}
	req := decodeEntryRequest(t, onlyJournalEntry(t, cl.Client))
	if req.SchemaVersion != "v2" {
		t.Errorf("version = %q, want v2", req.SchemaVersion)
	}
	assertRequiredTarget(t, req, "topology.kubernetes.io/zone", "target-zone")
	if req.PlacementTimeoutSeconds != 300 {
		t.Errorf("timeout = %d, want 300", req.PlacementTimeoutSeconds)
	}
	if !slices.Equal(req.HintTargetNodes, []string{"target"}) {
		t.Errorf("hints = %v, want [target]", req.HintTargetNodes)
	}

	// The control: the same move without a required target is simulated, and
	// the pending pod group withholds it.
	d, cl, snap, c, cfg, a = pinnedFixture(t, false)
	addPendingPodGroup(t, cl.Client, "waiting", "gang", 32)
	c.RequiredTarget, c.PlacementTimeout = nil, 0
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
	d.Simulator = simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
		return feasiblePrediction(r), nil
	})
	_, decisions = d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "PendingPodGroup" || cl.patches != 0 {
		t.Fatalf("simulated move while a gang waits: %+v patches=%d, want withheld PendingPodGroup", got, cl.patches)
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
func touchSourceNodeAfterFirstRead(t *testing.T, cl client.WithWatch, touched *bool) client.Reader {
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
				*touched = true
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
	var touched bool
	d.Reader = touchSourceNodeAfterFirstRead(t, cl.Client.(client.WithWatch), &touched)
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if !touched {
		t.Fatal("pinned preflight never read and changed source Node")
	}
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("pinned move after the source Node changed: %+v patches=%d, want submitted", got, cl.patches)
	}

	d, cl, snap, c, cfg, a = dispatchFixture(t, false)
	c = tpuSliceCandidate(c)
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
	d.CacheReader = cl.Client
	touched = false
	d.Reader = touchSourceNodeAfterFirstRead(t, cl.Client.(client.WithWatch), &touched)
	_, decisions = d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if !touched {
		t.Fatal("TPU slice preflight never read and changed source Node")
	}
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
	if len(e.Targets) != 0 {
		t.Errorf("recorded targets = %v, want none", e.Targets)
	}
	if !journalNodeCooling(j, "source", cfg.PerNodeCooldown(), testNow, nil, policy.ReasonDomainFragmentation) {
		t.Errorf("source node not cooling")
	}
	if journalNodeCooling(j, "target", cfg.PerNodeCooldown(), testNow, nil, policy.ReasonDomainFragmentation) {
		t.Errorf("hinted target node cooling")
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
		out[i].Beneficiary = domainMoveLoopGang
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
	addPendingPodGroup(t, cl.Client, "waiting", "gang", 32)
	observed, err := d.freshObservation(context.Background(), loop.Store.Get())
	if err != nil {
		t.Fatal(err)
	}
	loop.Snapshots = &stubSource{snap: observed}
	loop.RunOnce(context.Background())
	if cl.patches != 1 {
		t.Fatalf("%d InferenceService patches, want the pinned move requested once", cl.patches)
	}
	req := decodeEntryRequest(t, onlyJournalEntry(t, cl.Client))
	if req.SchemaVersion != "v2" {
		t.Errorf("version = %q, want v2", req.SchemaVersion)
	}
	if req.Reason != policy.ReasonDomainFragmentation {
		t.Errorf("reason = %q, want %q", req.Reason, policy.ReasonDomainFragmentation)
	}
	assertRequiredTarget(t, req, "topology.kubernetes.io/zone", "target-zone")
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
	if got := decisionFor(t, decisions, "prod/a"); cl.patches != 1 || len(requestsOn(t, cl.Client, "a")) != 0 || got.DispatchReason != RejectMigrationAPIVersion {
		t.Fatalf("retry with migration API v1: %+v patches=%d requests=%v, want withheld %s and nothing written",
			got, cl.patches, requestsOn(t, cl.Client, "a"), RejectMigrationAPIVersion)
	}
}

// The domain breaker opens between the two replays of one preflight.
func TestAPinnedMoveIsArbitratedOnTheFinalReplay(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	replay := &stubPolicy{out: []policy.Candidate{c}}
	replay.onEvaluate = func() {
		if atomic.LoadInt64(&replay.calls) == 2 {
			tripBreaker(&a.Ledger.domainBreaker)
		}
	}
	d.Policies = []policy.Policy{replay}
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "SafetyStateChanged" || cl.patches != 0 {
		t.Fatalf("pinned move whose breaker opened during its preflight: %+v patches=%d, want withheld SafetyStateChanged", got, cl.patches)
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
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != dispatchSubmitted {
		t.Fatalf("decision = %+v, want submitted", got)
	}
	if simulated == 0 {
		t.Errorf("simulated = 0, want > 0")
	}
	e := onlyJournalEntry(t, cl.Client)
	if len(e.Targets) == 0 {
		t.Errorf("recorded targets = nil, want simulated target")
	}
	req := decodeEntryRequest(t, e)
	if req.SchemaVersion != "v2" {
		t.Errorf("version = %q, want v2", req.SchemaVersion)
	}
	if req.RequiredTarget != nil {
		t.Errorf("required target = %+v, want nil", req.RequiredTarget)
	}
	if req.PlacementTimeoutSeconds != 300 {
		t.Errorf("timeout = %d, want 300", req.PlacementTimeoutSeconds)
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
	req := decodeEntryRequest(t, e)
	assertRequiredTarget(t, req, c.RequiredTarget.TopologyKey, "r7", "r8")
	if diff := cmp.Diff(c.RequiredTarget, entryCandidate(e).RequiredTarget); diff != "" {
		t.Errorf("candidate required target (-want +got):\n%s", diff)
	}
}
