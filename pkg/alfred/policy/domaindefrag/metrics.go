package domaindefrag

import (
	"strconv"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/metrics"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// PublishHeadroom sets, for each hardware pool and gang size, how many more
// gangs fit now, once the planned moves are done, and with the free nodes
// packed perfectly. It resets the gauges first, so a pool or size that
// disappeared leaves no stale series. A disabled policy publishes nothing: it
// names no topology label to read domains from.
//
// The snapshot it reads does not say which workloads wait after a failed
// move. So the planned gauge can count a move that the recommendations leave
// out.
func PublishHeadroom(snap *snapshot.ClusterSnapshot, cfg *config.Config, m *metrics.Metrics) {
	if m == nil {
		return
	}
	var plans map[string]*poolPlan
	if snap != nil && cfg != nil && Enabled(cfg) {
		plans, _ = report(snap, cfg)
	}
	m.DomainGangHeadroom.Reset()
	m.DomainGangHeadroomPlanned.Reset()
	m.DomainGangPackingBound.Reset()
	for pool, p := range plans {
		for i, size := range p.sizes {
			nodes := strconv.Itoa(size)
			m.DomainGangHeadroom.WithLabelValues(pool, nodes).Set(float64(p.current[i]))
			m.DomainGangHeadroomPlanned.WithLabelValues(pool, nodes).Set(float64(p.planned[i]))
			m.DomainGangPackingBound.WithLabelValues(pool, nodes).Set(float64(p.bound[i]))
		}
	}
}
