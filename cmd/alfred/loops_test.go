package main

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/engine"
	"sigs.k8s.io/ome/pkg/alfred/metrics"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// TestBuildLoopsWiresTheGauges: in the loops the command builds with
// migration dispatch, the decision pass's domain policy publishes its gauge
// and the dispatcher's replays publish none; and the observation loop's
// scorer publishes the domain headroom.
func TestBuildLoopsWiresTheGauges(t *testing.T) {
	opts := DefaultOptions()
	opts.migrationAPIVersion, opts.migrationServiceAccount, opts.enableLeaderElection = snapshot.MigrationRequestV1, "ome-alfred", true
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()
	store := config.NewStore()
	m := metrics.New(prometheus.NewRegistry())
	loops, err := buildLoops(opts, loopClients{client: cl, reader: cl, recorder: record.NewFakeRecorder(10)}, store, m, nil)
	if err != nil {
		t.Fatal(err)
	}
	domainPolicy := func(policies []policy.Policy) *domaindefrag.Policy {
		for _, p := range policies {
			if d, ok := p.(*domaindefrag.Policy); ok {
				return d
			}
		}
		return nil
	}
	dispatcher := loops.decisions.Dispatcher.(*engine.Dispatcher)
	if pass, replay := domainPolicy(loops.decisions.Policies), domainPolicy(dispatcher.Policies); pass == nil || pass.Metrics != m || replay == nil || replay.Metrics != nil {
		t.Fatalf("domain policy of the pass %+v, of the replays %+v; want only the pass's to publish", pass, replay)
	}
	m.DomainGangHeadroom.WithLabelValues("stale-pool", "4").Set(1)
	loops.observations.Scorer(&snapshot.ClusterSnapshot{}, config.Default(), m)
	if n := testutil.CollectAndCount(m.DomainGangHeadroom); n != 0 {
		t.Fatalf("%d headroom series after the scorer ran, want the stale one reset", n)
	}
}
