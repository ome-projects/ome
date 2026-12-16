package domaindefrag

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"

	"sigs.k8s.io/ome/pkg/alfred/metrics"
)

func TestPublishHeadroom(t *testing.T) {
	// Two Instances of one workload each keep a domain from taking a gang of
	// 4. The plan moves one Instance of a workload, so it frees one domain.
	snap := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).
		instance("prod/svc", "a-0").
		instance("prod/svc", "b-0").
		occupant("c-0", 0).occupant("c-1", 0).
		build()
	cfg := testConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	m := metrics.New(prometheus.NewRegistry())
	gauges := map[string]*prometheus.GaugeVec{
		"gangs of 4 that fit now":               m.DomainGangHeadroom,
		"gangs of 4 once the plan is done":      m.DomainGangHeadroomPlanned,
		"gangs of 4 with the free nodes packed": m.DomainGangPackingBound,
	}

	PublishHeadroom(snap, cfg, m)
	for name, want := range map[string]float64{
		"gangs of 4 that fit now":               0,
		"gangs of 4 once the plan is done":      1,
		"gangs of 4 with the free nodes packed": 2,
	} {
		if got := promtestutil.ToFloat64(gauges[name].WithLabelValues(testPool, "4")); got != want {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}

	off := false
	cfg.Policies.DomainDefragmentation.Enabled = &off
	PublishHeadroom(snap, cfg, m)
	for name, gauge := range gauges {
		if got := promtestutil.CollectAndCount(gauge); got != 0 {
			t.Errorf("%s: a disabled policy left %d series, want none", name, got)
		}
	}
}

func TestPublishHeadroomLeavesNoSeriesOfWhatIsNoLongerPlanned(t *testing.T) {
	snap := blockedPool()
	cfg := testConfig() // gangs of 2 and of 4
	m := metrics.New(prometheus.NewRegistry())
	series := func(want int, when string) {
		t.Helper()
		for _, gauge := range []*prometheus.GaugeVec{m.DomainGangHeadroom, m.DomainGangHeadroomPlanned, m.DomainGangPackingBound} {
			if got := promtestutil.CollectAndCount(gauge); got != want {
				t.Errorf("%s: %d series, want %d", when, got, want)
			}
		}
	}

	PublishHeadroom(snap, cfg, m)
	series(2, "two gang sizes")

	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	PublishHeadroom(snap, cfg, m)
	series(1, "the policy stays on and one gang size is dropped")

	PublishHeadroom(nil, cfg, m)
	series(0, "no snapshot")
}

func TestEvaluateCountsWaitingGangsByWhatIsDoneForThem(t *testing.T) {
	cfg := requestConfig()
	cfg.Policies.DomainDefragmentation.GangSizes = []int{4}
	// a has room for a gang of 4 and c for the gang of 2. b is one move,
	// into d, away from room for another gang of 4.
	c := newCluster().domain("a", 4).domain("b", 4).domain("c", 4).domain("d", 4).
		instance("prod/s2", "b-0").
		occupant("c-0", 0).occupant("c-1", 0).
		occupant("d-0", 0).occupant("d-1", 0).occupant("d-2", 0).
		v2().waiting("g0", 4).waiting("g1", 4).waiting("g2", 4).waiting("g3", 4).waiting("pair", 2)
	m := metrics.New(prometheus.NewRegistry())
	p := &Policy{Metrics: m}
	p.Evaluate(c.build(), cfg)
	for labels, want := range map[[2]string]float64{
		{"4", gangHasRoom}: 1, {"4", gangRequested}: 1, {"4", gangNoPlan}: 2, {"2", gangHasRoom}: 1,
	} {
		if got := promtestutil.ToFloat64(m.DomainWaitingGangs.WithLabelValues(testPool, labels[0], labels[1])); got != want {
			t.Errorf("waiting gangs of %s nodes in state %s = %v, want %v", labels[0], labels[1], got, want)
		}
	}
	if got := promtestutil.CollectAndCount(m.DomainWaitingGangs); got != 4 {
		t.Errorf("%d series, want 4", got)
	}

	// A policy that only reports says nothing about waiting gangs, and
	// leaves no series from before. Nor does a disabled one.
	p.Evaluate(c.build(), testConfig())
	if got := promtestutil.CollectAndCount(m.DomainWaitingGangs); got != 0 {
		t.Errorf("a policy that only reports left %d series, want none", got)
	}
	p.Evaluate(c.build(), cfg)
	off := false
	cfg.Policies.DomainDefragmentation.Enabled = &off
	p.Evaluate(c.build(), cfg)
	if got := promtestutil.CollectAndCount(m.DomainWaitingGangs); got != 0 {
		t.Errorf("a disabled policy left %d series, want none", got)
	}
}
