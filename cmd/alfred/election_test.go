package main

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/client-go/tools/record"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/engine"
	"sigs.k8s.io/ome/pkg/alfred/metrics"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// noNetwork fails every request: the managers in these tests reach no API
// server.
type noNetwork struct{}

func (noNetwork) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("no network in tests")
}

// runningCache is a synced informer cache that runs until it is stopped.
type runningCache struct{ informertest.FakeInformers }

func (*runningCache) Start(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

// currentSnapshots observes under whatever configuration is in force.
type currentSnapshots struct{ store *config.Store }

func (s currentSnapshots) Latest() *snapshot.ClusterSnapshot {
	return &snapshot.ClusterSnapshot{Timestamp: time.Now(), Config: s.store.Get()}
}

type countingPolicy struct{ passes atomic.Int32 }

func (*countingPolicy) Name() string { return "counting" }
func (p *countingPolicy) Evaluate(*snapshot.ClusterSnapshot, *config.Config) []policy.Candidate {
	p.passes.Add(1)
	return nil
}

// contender is one replica: a manager with the leader lock, the config
// watcher and the decision loop of production, over a shared Lease.
type contender struct {
	cache  *runningCache
	store  *config.Store
	policy *countingPolicy
	stop   func()
}

func startContender(t *testing.T, leases coordinationv1client.CoordinationV1Interface, id string) *contender {
	t.Helper()
	c := &contender{cache: &runningCache{}, store: config.NewStore(), policy: &countingPolicy{}}
	recorder := record.NewFakeRecorder(100)
	m := metrics.New(prometheus.NewRegistry())
	lock := &configLock{store: c.store, Interface: &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Namespace: "ome", Name: leaderElectionID},
		Client:     leases,
		LockConfig: resourcelock.ResourceLockConfig{Identity: id, EventRecorder: recorder},
	}}
	mgr, err := manager.New(&rest.Config{Host: "http://offline.invalid", Transport: noNetwork{}}, manager.Options{
		Scheme:                              scheme,
		Metrics:                             metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress:              "0",
		NewCache:                            func(*rest.Config, ctrlcache.Options) (ctrlcache.Cache, error) { return c.cache, nil },
		LeaderElection:                      true,
		LeaderElectionID:                    leaderElectionID,
		LeaderElectionNamespace:             "ome",
		LeaderElectionResourceLockInterface: lock,
		LeaseDuration:                       ptr(leaseDuration),
		RenewDeadline:                       ptr(renewDeadline),
		RetryPeriod:                         ptr(retryPeriod),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.Add(&config.Watcher{Cache: c.cache, Namespace: "ome", Name: "alfred-config", Key: "config.yaml",
		Store: c.store, Log: logr.Discard(), Recorder: recorder, Observer: m}); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Add(&engine.DecisionLoop{Snapshots: currentSnapshots{c.store}, Store: c.store, Policies: []policy.Policy{c.policy},
		Arbiter: &engine.Arbiter{Ledger: engine.NewLedger()}, Reporter: &engine.Reporter{Recorder: recorder, Metrics: m},
		Metrics: m, Log: logr.Discard()}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	synctest.Wait()
	var once sync.Once
	c.stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("stopping %s: %v", id, err)
			}
		})
	}
	t.Cleanup(c.stop)
	return c
}

// apply hands the contender's watcher a ConfigMap holding doc.
func (c *contender) apply(t *testing.T, doc string) {
	t.Helper()
	informer, err := c.cache.FakeInformerFor(context.Background(), &corev1.ConfigMap{})
	if err != nil {
		t.Fatal(err)
	}
	informer.Add(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "ome", Name: "alfred-config"},
		Data: map[string]string{"config.yaml": doc}})
}

// TestOnlyAReplicaWithAnAcceptedConfigTakesTheLease: a replica that never
// accepted a configuration does not take the leader Lease, even a vacant or
// expired one, so it cannot keep a replica that holds a configuration from
// deciding. It becomes eligible once it accepts a document.
func TestOnlyAReplicaWithAnAcceptedConfigTakesTheLease(t *testing.T) {
	const (
		good     = "schemaVersion: 1\nrecommendationsConfigMapEnabled: false\ndecisionLoopInterval: 1s\n"
		rejected = "schemaVersion: 42"
	)
	synctest.Test(t, func(t *testing.T) {
		leases := kubefake.NewClientset().CoordinationV1()
		holder := func() string {
			t.Helper()
			lease, err := leases.Leases("ome").Get(context.Background(), leaderElectionID, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			return *lease.Spec.HolderIdentity
		}

		// The replica without a configuration reaches the vacant Lease first.
		unconfigured := startContender(t, leases, "unconfigured")
		unconfigured.apply(t, rejected)
		configured := startContender(t, leases, "configured")
		configured.apply(t, good)
		time.Sleep(3 * leaseDuration)
		synctest.Wait()
		if got := holder(); got != "configured" {
			t.Errorf("Lease holder = %q, want configured", got)
		}
		if configured.policy.passes.Load() == 0 {
			t.Error("leader never decided")
		}
		if got := unconfigured.policy.passes.Load(); got != 0 {
			t.Errorf("other replica decisions = %d, want 0", got)
		}

		// The leader stops and its Lease expires; the replica without a
		// configuration still leaves it alone.
		configured.stop()
		time.Sleep(3 * leaseDuration)
		synctest.Wait()
		if got := holder(); got != "configured" {
			t.Errorf("Lease holder after expiry = %q, want configured", got)
		}
		if got := unconfigured.policy.passes.Load(); got != 0 {
			t.Errorf("other replica decisions after expiry = %d, want 0", got)
		}

		// A document it accepts makes it eligible: it takes the Lease once it
		// has seen the old holder's record expire.
		unconfigured.apply(t, good)
		time.Sleep(2 * leaseDuration)
		synctest.Wait()
		if got := holder(); got != "unconfigured" {
			t.Errorf("Lease holder after acceptance = %q, want unconfigured", got)
		}
		if unconfigured.policy.passes.Load() == 0 {
			t.Error("newly configured replica never decided")
		}
		unconfigured.stop()
	})
}

// TestConfigLockStopsWaitingWhenItsContextEnds: a replica that waits for a
// configuration before it reads the Lease can still shut down.
func TestConfigLockStopsWaitingWhenItsContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lock := &configLock{store: config.NewStore()}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, _, err := lock.Get(ctx)
			done <- err
		}()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatalf("Get returned before its context ended: %v", <-done)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Get() = %v, want context.Canceled", err)
		}
	})
}
