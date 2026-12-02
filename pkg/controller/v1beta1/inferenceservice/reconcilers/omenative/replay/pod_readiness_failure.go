package replay

import (
	"context"
	"fmt"
)

func (d *driver) checkFailedReplacement(ctx context.Context, m *member, row *rowState, replacement *podState, ev TimelineEvent) error {
	if replacement.podReady() {
		return fmt.Errorf("replay: %s: the replacement of Instance %d of %s is Ready; a surge that served is not a failed one", ev.Key(), row.index, m.component)
	}
	if old := m.podOn(row.index, row.running); old == nil || !old.podReady() || !old.serving {
		return fmt.Errorf("replay: %s: Instance %d of %s has no serving pod on its running revision; the publication writes Ready over a failed replacement only while the old pod serves", ev.Key(), row.index, m.component)
	}
	if replacement.probe != nil && replacement.ready {
		if err := d.checkProbedSurgeFailure(ctx, m, row, replacement, ev.Args.Reason); err != nil {
			return err
		}
	}
	if m.retryPolicy != nil {
		return d.observeReplacementFailure(ctx, m, row, ev.Args.Reason)
	}
	return nil
}

// A successful container probe can precede PodReady while the surge still has time to finish.
func (d *driver) checkProbedSurgeFailure(ctx context.Context, m *member, row *rowState, p *podState, reason string) error {
	wait := fmt.Errorf("replay: Instance %d waits for the replica to report a failure on its replacement", row.index)
	if m.keepStatus {
		return wait
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return err
	}
	target, err := d.revisionName(ctx, m, p.version)
	if err != nil {
		return err
	}
	pass, err := d.replicaConsult(ctx, ir)
	if err != nil {
		return err
	}
	for _, observed := range pass.rows {
		if observed.Index != row.index || observed.Operation != nil || observed.TargetRevision != target {
			continue
		}
		failure := observed.LastFailure
		if failure != nil && !failure.Time.Time.Before(p.readyAt) && (reason == "" || failure.Reason == reason) &&
			(failure.PodName == "" || failure.PodName == d.podName(m.component, *p)) {
			return nil
		}
	}
	return wait
}
