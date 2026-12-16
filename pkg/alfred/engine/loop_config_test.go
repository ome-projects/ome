package engine

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/nodehealth"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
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

// signalWaiting returns a logger that signals once the decision loop starts
// waiting for a configuration.
func signalWaiting() (logr.Logger, <-chan struct{}) {
	waiting := make(chan struct{}, 1)
	return funcr.New(func(_, args string) {
		if strings.Contains(args, "no configuration accepted yet") {
			waiting <- struct{}{}
		}
	}, funcr.Options{}), waiting
}

// TestStartRunsNoPolicyBeforeAConfigIsAccepted: a leader whose store holds no
// accepted configuration, none yet or only a rejected one, evaluates nothing,
// emits no Event and writes nothing, here neither a node signal nor the end
// of an open TPU drain. The built-in defaults would have done both.
func TestStartRunsNoPolicyBeforeAConfigIsAccepted(t *testing.T) {
	var writes atomic.Int64
	cluster := newFenceCluster().partition("A", fenceOn("A", fenceNow.Add(time.Hour))).
		partition("E").full("C").instance("prod/a", "A-0")
	cluster.b.WithNode("sick", "h100", 8, testutil.NodeUnhealthy("GpuUnhealthy"))
	loop, x := holdoffLoop(t, cluster.build(), countWrites(&writes))
	loop.Policies = append(loop.Policies, &nodehealth.Policy{})
	loop.Store = config.NewStore()
	loop.Reporter.Client = interceptor.NewClient(loop.Reporter.Client.(client.WithWatch), countWrites(&writes))
	writes.Store(0)
	source := loop.Snapshots.(*stubSource)
	var reads atomic.Int64
	source.onLatest = func() { reads.Add(1) }
	var waiting <-chan struct{}
	loop.Log, waiting = signalWaiting()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- loop.Start(ctx) }()
	receiveSignal(t, waiting, "the wait for a configuration")
	if _, err := loop.Store.Update([]byte("schemaVersion: 2")); err == nil {
		t.Fatal("schemaVersion 2 was accepted")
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
}

// evaluation is what one policy evaluation saw.
type evaluation struct {
	cfg       *config.Config
	refreshes int64
}

type recordingPolicy struct {
	source *stubSource
	seen   chan evaluation
}

func (*recordingPolicy) Name() string { return "recording" }
func (p *recordingPolicy) Evaluate(_ *snapshot.ClusterSnapshot, cfg *config.Config) []policy.Candidate {
	p.seen <- evaluation{cfg: cfg, refreshes: p.source.refreshed.Load()}
	return nil
}

// TestStartFirstAcceptedConfigStartsPolicies: the first accepted document
// starts the decision loop at once, on a fresh snapshot rather than one
// observed under the built-in defaults, and arms the regular deadline from its
// interval.
func TestStartFirstAcceptedConfigStartsPolicies(t *testing.T) {
	source := &stubSource{snap: scenario().Build()}
	p := &recordingPolicy{source: source, seen: make(chan evaluation, 4)}
	loop, _, _ := newTestLoop(t, source.snap, p)
	loop.Snapshots = source
	loop.Store = config.NewStore()
	var waiting <-chan struct{}
	loop.Log, waiting = signalWaiting()
	_, created, _ := startWithNotifyingClock(t, loop)

	receiveSignal(t, waiting, "the wait for a configuration")
	if _, err := loop.Store.Update([]byte("schemaVersion: 1\ndecisionLoopInterval: 1m")); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-p.seen:
		if got.cfg != loop.Store.Get() {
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
}
