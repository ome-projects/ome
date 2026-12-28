package engine

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/observer"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/nodehealth"
	"sigs.k8s.io/ome/pkg/alfred/policy/tpudefrag"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// countWrites counts every create, update, patch and delete through a client.
func countWrites(writes *atomic.Int64) interceptor.Funcs {
	return interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			writes.Add(1)
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			writes.Add(1)
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			writes.Add(1)
			return c.Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			writes.Add(1)
			return c.Delete(ctx, obj, opts...)
		},
	}
}

// TestStartRunsNoPolicyBeforeAConfigIsAccepted: a leader whose store holds no
// accepted configuration, none yet or only a rejected one, evaluates nothing,
// emits no Event and writes nothing, here neither a node signal nor the end
// of an open TPU drain. The built-in defaults would have done both.
func TestStartRunsNoPolicyBeforeAConfigIsAccepted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var writes atomic.Int64
		cluster := newFenceCluster().partition("A", fenceOn("A", fenceNow.Add(time.Hour))).
			partition("E").full("C").instance("prod/a", "A-0")
		cluster.b.WithNode("sick", "h100", 8, testutil.NodeUnhealthy("GpuUnhealthy"))
		loop, x := holdoffLoop(t, cluster.build(), countWrites(&writes))
		loop.Policies = append(loop.Policies, &nodehealth.Policy{})
		loop.Store = config.NewStore()
		source := loop.Snapshots.(*stubSource)
		var reads atomic.Int64
		source.onLatest = func() { reads.Add(1) }
		loop.Reporter.Client = interceptor.NewClient(loop.Reporter.Client.(client.WithWatch), countWrites(&writes))
		writes.Store(0)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- loop.Start(ctx) }()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatalf("Start returned before shutdown: %v", <-done)
		}
		if _, err := loop.Store.Update([]byte("schemaVersion: 2")); err == nil {
			t.Fatal("schemaVersion 2 was accepted")
		}
		synctest.Wait()
		if len(done) != 0 {
			t.Fatalf("Start returned after a rejected document: %v", <-done)
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Start returned error on shutdown: %v", err)
		}

		if reads.Load() != 0 || source.refreshed.Load() != 0 {
			t.Fatalf("decision pass without a configuration: %d snapshot reads, %d refreshes", reads.Load(), source.refreshed.Load())
		}
		recorder := loop.Reporter.Recorder.(*record.FakeRecorder)
		if events := append(drainEvents(recorder), x.events()...); len(events) != 0 {
			t.Fatalf("events without a configuration: %q", events)
		}
		if got := writes.Load(); got != 0 {
			t.Fatalf("writes without a configuration = %d, want 0", got)
		}
		if !x.fencedAny(t, "A") {
			t.Fatal("the drain ended without a configuration")
		}

		// The built-in defaults turn TPU defragmentation off and node health on:
		// accepted as a document, they end the drain and signal the node.
		if _, err := loop.Store.Update([]byte("schemaVersion: 1")); err != nil {
			t.Fatal(err)
		}
		loop.RunOnce(context.Background())
		if !x.released(t, "A") {
			t.Fatal("the defaults did not end the drain")
		}
		if events := strings.Join(drainEvents(recorder), "\n"); !strings.Contains(events, "NodeRepairNeeded node sick") {
			t.Fatalf("the defaults did not signal the unhealthy node: %q", events)
		}
		if writes.Load() == 0 {
			t.Fatal("a pass under the defaults wrote nothing")
		}
	})
}

// evaluation is what one policy evaluation saw.
type evaluation struct {
	cfg       *config.Config
	observed  *config.Config
	refreshes int64
}

type recordingPolicy struct {
	source *stubSource
	seen   chan evaluation
}

func (*recordingPolicy) Name() string { return "recording" }
func (p *recordingPolicy) Evaluate(snap *snapshot.ClusterSnapshot, cfg *config.Config) []policy.Candidate {
	p.seen <- evaluation{cfg: cfg, observed: snap.Config, refreshes: p.source.refreshed.Load()}
	return nil
}

func (p *recordingPolicy) onlyEvaluation(t *testing.T) evaluation {
	t.Helper()
	if got := len(p.seen); got != 1 {
		t.Fatalf("evaluations = %d, want 1", got)
	}
	return <-p.seen
}

// TestStartFirstAcceptedConfigStartsPolicies: the first accepted document
// starts the decision loop at once, on a snapshot observed under it rather
// than under the built-in defaults, and arms the regular deadline from its
// interval.
func TestStartFirstAcceptedConfigStartsPolicies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &recordingPolicy{seen: make(chan evaluation, 4)}
		store := config.NewStore()
		loop, _, _ := newTestLoopWithStore(t, store, scenario().Build(), p)
		p.source = loop.Snapshots.(*stubSource)
		_, created, _ := startWithNotifyingClock(t, loop)

		synctest.Wait()
		if len(p.seen) != 0 || len(created) != 0 {
			t.Fatalf("loop acted before a configuration was accepted: %d evaluations, %d timers", len(p.seen), len(created))
		}
		if _, err := store.Update([]byte("schemaVersion: 1\ndecisionLoopInterval: 1m")); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-p.seen:
			if got.cfg != store.Get() || got.observed != store.Get() {
				t.Fatal("the first pass did not run under the accepted configuration")
			}
			if got.refreshes != 1 {
				t.Fatalf("the first pass followed %d snapshot refreshes, want 1", got.refreshes)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the accepted configuration did not start the decision loop")
		}
		if got := receiveDuration(t, created, "regular timer creation"); got != time.Minute {
			t.Fatalf("regular interval = %v, want the accepted 1m", got)
		}
	})
}

// TestRunOnceDecidesOnlyOnASnapshotOfTheConfigInForce: after a reload from
// one accepted document to another, no pass decides on the snapshot observed
// under the first one. While the refresh fails every pass is skipped; the
// first pass after a successful refresh decides under the second document.
func TestRunOnceDecidesOnlyOnASnapshotOfTheConfigInForce(t *testing.T) {
	p := &recordingPolicy{seen: make(chan evaluation, 4)}
	loop, reporter, _ := newTestLoop(t, scenario().Build(), p)
	source := loop.Snapshots.(*stubSource)
	p.source = source
	recorder := reporter.Recorder.(*record.FakeRecorder)
	loop.RunOnce(context.Background())
	if got := p.onlyEvaluation(t); got.observed != loop.Store.Get() {
		t.Fatal("the pass under the first document did not use its snapshot")
	}
	drainEvents(recorder)

	if _, err := loop.Store.Update([]byte("schemaVersion: 1\nmode: execute")); err != nil {
		t.Fatal(err)
	}
	source.refresh = func(context.Context) error { return errors.New("list nodes failed") }
	for range 2 {
		loop.RunOnce(context.Background())
	}
	if len(p.seen) != 0 || source.refreshed.Load() != 2 {
		t.Fatalf("passes with a failing refresh: %d evaluations, %d refreshes; want 0 and 2", len(p.seen), source.refreshed.Load())
	}
	if events := drainEvents(recorder); len(events) != 0 {
		t.Fatalf("events from a skipped pass: %q", events)
	}

	source.refresh = nil
	loop.RunOnce(context.Background())
	got := p.onlyEvaluation(t)
	if got.cfg != loop.Store.Get() || got.observed != loop.Store.Get() || got.cfg.Mode != config.ModeExecute {
		t.Fatalf("the pass after the refresh used mode %q and a snapshot of another configuration", got.cfg.Mode)
	}
}

type fencedHostFixture struct {
	loop      *DecisionLoop
	reporter  *Reporter
	obs       *observer.Loop
	cl        client.Client
	hostName  string
	failLists atomic.Bool
}

func newFencedHostFixture(t *testing.T) *fencedHostFixture {
	t.Helper()
	loop, reporter, _ := newTestLoopWithStore(t, config.NewStore(), nil, &nodehealth.Policy{})
	fence, err := tpudefrag.Fence{
		Drain: "prior", Unit: "2x2x4", Partition: "a",
		Deadline: testNow.Add(time.Hour), FencedAt: testNow.Add(-time.Hour),
	}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	host := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "host",
			UID:         "host-uid",
			Annotations: map[string]string{snapshot.DefragmentationFenceAnnotation: fence},
		},
		Spec: corev1.NodeSpec{Unschedulable: true},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: "GpuUnhealthy", Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(testNow.Add(-time.Hour))},
			{Type: "HardwareFault", Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(testNow.Add(-24 * time.Hour))},
		}},
	}
	scheme := dispatchTestScheme(t)
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	f := &fencedHostFixture{loop: loop, reporter: reporter, hostName: host.Name}
	f.cl = fake.NewClientBuilder().WithScheme(scheme).WithObjects(host).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if f.failLists.Load() {
				return errors.New("list failed")
			}
			return c.List(ctx, list, opts...)
		},
	}).Build()
	f.obs = &observer.Loop{Reader: f.cl, Store: loop.Store, Metrics: loop.Metrics, Now: loop.Now}
	loop.Snapshots = f.obs
	loop.Fencer = &DefragmentationFencer{Client: f.cl, Reader: f.cl, Now: loop.Now, Recorder: reporter.Recorder}
	return f
}

func (f *fencedHostFixture) hostState(t *testing.T) (cordoned, fenced bool) {
	t.Helper()
	var got corev1.Node
	if err := f.cl.Get(context.Background(), client.ObjectKey{Name: f.hostName}, &got); err != nil {
		t.Fatal(err)
	}
	return got.Spec.Unschedulable, got.Annotations[snapshot.DefragmentationFenceAnnotation] != ""
}

// TestFirstDecisionUsesASnapshotOfTheAcceptedConfig: a node holds an old TPU
// drain fence and is unhealthy only by the built-in default trigger
// condition, which the accepted document does not watch. In every order of
// observation, acceptance and election, and when the refresh after
// acceptance fails, no decision judges the node by the defaults: it is never
// left cordoned without its fence and never sent for repair. Once a snapshot
// of the accepted document exists, the drain ends and the node is
// uncordoned.
func TestFirstDecisionUsesASnapshotOfTheAcceptedConfig(t *testing.T) {
	const (
		acceptFirst  = "accept, observe, elect"
		observeFirst = "observe, accept, elect"
		failingFirst = "observe, elect, accept with a failing refresh"
		doc          = "schemaVersion: 1\ndecisionLoopInterval: 1s\npolicies:\n  nodeHealth:\n    triggerConditions: [HardwareFault]\n"
	)
	for _, order := range []string{acceptFirst, observeFirst, failingFirst} {
		t.Run(order, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				f := newFencedHostFixture(t)
				accept := func() {
					t.Helper()
					if _, err := f.loop.Store.Update([]byte(doc)); err != nil {
						t.Fatal(err)
					}
				}

				if order == acceptFirst {
					accept()
				}
				if err := f.obs.Refresh(ctx); err != nil {
					t.Fatal(err)
				}
				if order == observeFirst {
					accept()
				}
				clk, created, resets := startWithNotifyingClock(t, f.loop)
				if order == failingFirst {
					synctest.Wait()
					f.failLists.Store(true)
					accept()
				}
				interval := receiveDuration(t, created, "regular timer creation")
				if order == failingFirst {
					// A regular pass, with no early signal, must not fall back to
					// the snapshot observed under the defaults either.
					clk.Step(interval)
					receiveDuration(t, resets, "first regular pass")
				}

				cordoned, fenced := f.hostState(t)
				events := drainEvents(f.reporter.Recorder.(*record.FakeRecorder))
				_, recorded := nodeRecord(t, f.reporter.Client, f.hostName)
				if order == failingFirst && (!cordoned || !fenced) {
					t.Errorf("failed refresh: cordoned=%t fenced=%t", cordoned, fenced)
				}
				if cordoned && !fenced {
					t.Error("cordon without fence")
				}
				if hasEvent(events, "NodeRepairNeeded") {
					t.Errorf("repair event: %q", events)
				}
				if recorded {
					t.Error("unexpected node record")
				}

				f.failLists.Store(false)
				if err := f.obs.Refresh(ctx); err != nil {
					t.Fatal(err)
				}
				clk.Step(interval)
				receiveDuration(t, resets, "pass on the accepted snapshot")
				if cordoned, fenced := f.hostState(t); cordoned || fenced {
					t.Fatalf("after a pass on the accepted snapshot: cordoned=%t fenced=%t, want the node released", cordoned, fenced)
				}
			})
		})
	}
}

// TestStartIgnoresEarlyTicksBeforeAConfigIsAccepted: an early tick cannot
// start a pass while no configuration is in force.
func TestStartIgnoresEarlyTicksBeforeAConfigIsAccepted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &stubPolicy{}
		loop, _, early := newTestLoopWithStore(t, config.NewStore(), scenario().Build(), p)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() { _ = loop.Start(ctx) }()
		synctest.Wait()
		early <- struct{}{} // The fixture's channel has one slot.
		synctest.Wait()
		if len(early) != 1 {
			t.Fatal("early tick consumed")
		}
		if got := atomic.LoadInt64(&p.calls); got != 0 {
			t.Fatalf("policy calls = %d, want 0", got)
		}
	})
}

// TestRunOnceAfterAReloadDuringItsRefresh: a refresh forced by a reload can
// itself be overtaken by another reload. A snapshot observed under the
// replaced document is not used; one observed under the newest is, with that
// document.
func TestRunOnceAfterAReloadDuringItsRefresh(t *testing.T) {
	const newest = "schemaVersion: 1\nmode: execute\ndecisionLoopInterval: 1m"
	for _, tc := range []struct {
		name         string
		observeFirst bool
		wantDecision bool
	}{
		{name: "observed under the replaced document", observeFirst: true},
		{name: "observed under the newest document", wantDecision: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &recordingPolicy{seen: make(chan evaluation, 4)}
			loop, _, _ := newTestLoop(t, scenario().Build(), p)
			source := loop.Snapshots.(*stubSource)
			p.source = source
			if _, err := loop.Store.Update([]byte("schemaVersion: 1\nmode: execute")); err != nil {
				t.Fatal(err)
			}
			replaced := loop.Store.Get()
			if tc.observeFirst {
				source.current = func() *config.Config { return replaced }
			}
			source.refresh = func(context.Context) error {
				_, err := loop.Store.Update([]byte(newest))
				return err
			}
			loop.RunOnce(context.Background())
			if !tc.wantDecision {
				if len(p.seen) != 0 {
					t.Fatal("a pass decided on a snapshot observed under a replaced document")
				}
				return
			}
			if got := p.onlyEvaluation(t); got.cfg != loop.Store.Get() || got.observed != loop.Store.Get() {
				t.Fatal("the pass did not decide under the newest document on its snapshot")
			}
		})
	}
}

// publishingBeforeRead is an observation loop whose Latest first lets the
// observer publish, as when an observation pass ends between a decision's two
// reads.
type publishingBeforeRead struct {
	*observer.Loop
	publish func()
}

func (s publishingBeforeRead) Latest() *snapshot.ClusterSnapshot {
	s.publish()
	return s.Loop.Latest()
}

// TestRunOnceDoesNotActOnASnapshotPublishedAfterAReload: an observation pass
// starts under a document in execute mode whose maintenance rule cordons. A
// reload to recommend-only lands, then a node the rule matches appears, and
// the pass publishes its snapshot, which lists the node and records the old
// document. The decision reads the snapshot before the configuration, so it
// sees the two differ and does not cordon the node.
func TestRunOnceDoesNotActOnASnapshotPublishedAfterAReload(t *testing.T) {
	ctx := context.Background()
	loop, _, _ := newTestLoop(t, nil, &stubPolicy{})
	if _, err := loop.Store.Update([]byte(`schemaVersion: 1
mode: execute
policies:
  nodeHealth:
    maintenance:
      triggers: [{name: patch, label: {key: maintenance}, cordon: true}]`)); err != nil {
		t.Fatal(err)
	}
	scheme := dispatchTestScheme(t)
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()
	loop.Cordoner = &MaintenanceCordoner{Client: cl}
	obs := &observer.Loop{Reader: cl, Store: loop.Store, Metrics: loop.Metrics}
	loop.Snapshots = publishingBeforeRead{obs, func() {
		if obs.Latest() == nil {
			if err := obs.Refresh(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}}
	// The observation pass has read its configuration and not yet the nodes.
	obs.OMENativeExecutor = func(context.Context) snapshot.OMENativeExecutorState {
		if obs.Latest() == nil {
			if _, err := loop.Store.Update([]byte("schemaVersion: 1\nmode: recommend-only")); err != nil {
				t.Fatal(err)
			}
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "leaving", UID: "leaving-uid", Labels: map[string]string{"maintenance": "yes"}}}
			if err := cl.Create(ctx, node); err != nil {
				t.Fatal(err)
			}
		}
		return snapshot.OMENativeExecutorState{}
	}
	loop.RunOnce(ctx)
	if node := liveNode(t, cl); node.Spec.Unschedulable {
		t.Fatalf("a node that appeared in %s mode was cordoned for the rule %q of the document before it",
			loop.Store.Get().Mode, node.Annotations[CordonedForMaintenanceAnnotation])
	}
}

// TestStartDecidesAtOnceWhenNothingWasObservedYet: a replica is elected with
// an accepted document before any observation was published. Its first pass
// refreshes and decides, without waiting for the regular deadline.
func TestStartDecidesAtOnceWhenNothingWasObservedYet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &stubPolicy{}
		loop, _, _ := newTestLoop(t, nil, p)
		source := loop.Snapshots.(*stubSource)
		source.refresh = func(context.Context) error {
			source.snap = scenario().Build()
			return nil
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() { _ = loop.Start(ctx) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		if calls, refreshes := atomic.LoadInt64(&p.calls), source.refreshed.Load(); calls != 1 || refreshes != 1 {
			t.Fatalf("before the first regular deadline: %d refreshes, %d policy calls; want one of each", refreshes, calls)
		}
	})
}
