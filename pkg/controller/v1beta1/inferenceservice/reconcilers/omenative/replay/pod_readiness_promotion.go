package replay

import (
	"context"
	"fmt"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// A source still serving can leave only after the replica admits its drain.
func (d *driver) checkProbePromotion(ctx context.Context, m *member, p podState) error {
	if !p.podReady() || p.terminating {
		return fmt.Errorf("replay: the replacement of Instance %d still needs PodReady", p.index)
	}
	row := m.row(p.index)
	if row != nil && row.recreate != nil {
		return d.checkRebuildPromotion(ctx, m, row)
	}
	if row == nil || row.running == p.version {
		return nil
	}
	source := m.podOn(row.index, row.running)
	if source == nil || !source.serving {
		return nil
	}
	if !p.listed(d.clock.Now()) {
		return fmt.Errorf("replay: Instance %d waits for a listed replacement before its source leaves", p.index)
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return err
	}
	target, err := d.revisionName(ctx, m, p.version)
	if err != nil {
		return err
	}
	return d.requireReplicaDrain(ctx, ir, row.index, target, d.podName(m.component, *source))
}

// A rebuild finishes when the replica sees PodReady on the new pod for its full window.
func (d *driver) checkRebuildPromotion(ctx context.Context, m *member, row *rowState) error {
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return err
	}
	target, err := d.revisionName(ctx, m, row.target)
	if err != nil {
		return err
	}
	if !m.keepStatus {
		pass, err := d.replicaConsult(ctx, ir)
		if err != nil {
			return err
		}
		for _, observed := range pass.rows {
			if observed.Index == row.index && observed.Phase == v1beta1.OMENativeInstanceReady &&
				observed.Operation == nil && observed.RunningRevision == target {
				return nil
			}
		}
	}
	return fmt.Errorf("replay: Instance %d waits for the replica to promote its rebuilt pod", row.index)
}
