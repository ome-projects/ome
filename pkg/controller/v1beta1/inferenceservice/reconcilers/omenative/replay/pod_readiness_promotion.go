package replay

import (
	"context"
	"fmt"
)

// A replacement whose probe was staged separately needs its own PodReady report before the old pods can leave.
func (d *driver) checkProbePromotion(ctx context.Context, m *member, p podState) error {
	if !p.podReady() || p.terminating {
		return fmt.Errorf("replay: the replacement of Instance %d still needs PodReady", p.index)
	}
	row := m.row(p.index)
	if row == nil {
		return nil
	}
	if row.recreate != nil {
		return d.checkRebuildPromotion(ctx, m, row)
	}
	return d.checkServingSourceDrain(ctx, m, row, p)
}

// A serving source can leave when the replacement is listed and the replica approves draining that source.
func (d *driver) checkServingSourceDrain(ctx context.Context, m *member, row *rowState, replacement podState) error {
	if row.running == replacement.version {
		return nil
	}
	source := m.podOn(row.index, row.running)
	if source == nil || !source.serving {
		return nil
	}
	if !replacement.listed(d.clock.Now()) {
		return fmt.Errorf("replay: Instance %d waits for a listed replacement before its source leaves", replacement.index)
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return err
	}
	target, err := d.revisionName(ctx, m, replacement.version)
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
		// A rebuilt pod and a new gang both need a Ready instance on the target with no open operation.
		if pass.gangFinishedCreate(row.index, target) {
			return nil
		}
	}
	return fmt.Errorf("replay: Instance %d waits for the replica to promote its rebuilt pod", row.index)
}
