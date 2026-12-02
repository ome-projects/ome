package replay

import (
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestGangRefillKeepsItsReadyWindow(t *testing.T) {
	const extra = `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 1, runner: worker, gone: true}}]
  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 1, runner: worker}}]
  - tick: 4
    events:
      - member.readyOnTarget: {component: engine, index: 1, runner: worker, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 1, runner: worker}
  - tick: 5
    events: [{clock.advance: 11s}]
`
	walk := gangWalkWithHeadlessEndpoints() + extra
	runGangTicks(t, walk, func(d *driver, tick int) {
		ir, err := d.replica(t.Context(), v1beta1.EngineComponent)
		if err != nil {
			t.Fatal(err)
		}
		if tick == 3 || tick == 4 {
			ir.Spec.MinReadySeconds = 10
			if err := d.cluster.cli.Update(t.Context(), ir); err != nil {
				t.Fatal(err)
			}
		}
		if tick >= 4 {
			row, _ := engineGangRow(t, d, 1)
			if (row.Operation != nil) != (tick == 4) {
				t.Errorf("tick %d: a worker must keep Ready for ten seconds before its Create ends, got phase=%s operation=%+v", tick, row.Phase, row.Operation)
			}
		}
	})
}
