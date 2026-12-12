package replay

import (
	"context"
	"fmt"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func (d *driver) checkFailedReplacement(ctx context.Context, m *member, row *rowState, replacement *podState, ev TimelineEvent) error {
	if err := requireUnreadyReplacementAndServingOldPod(m, row, replacement, ev); err != nil {
		return err
	}
	if err := d.requireReplicaFailureAfterProbe(ctx, m, row, replacement, ev.Args.Reason); err != nil {
		return err
	}
	if m.retryPolicy != nil {
		return d.observeReplacementFailure(ctx, m, row, ev.Args.Reason)
	}
	return nil
}

func requireUnreadyReplacementAndServingOldPod(member *member, row *rowState, replacement *podState, event TimelineEvent) error {
	if replacement.podReady() {
		return fmt.Errorf("replay: %s: the replacement of Instance %d of %s is Ready; a surge that served is not a failed one", event.Key(), row.index, member.component)
	}
	if !oldPodServes(member, row) {
		return fmt.Errorf("replay: %s: Instance %d of %s has no serving pod on its running revision; the publication writes Ready over a failed replacement only while the old pod serves", event.Key(), row.index, member.component)
	}
	return nil
}

func oldPodServes(member *member, row *rowState) bool {
	old := member.podOn(row.index, row.running)
	return old != nil && old.podReady() && old.serving
}

func (d *driver) requireReplicaFailureAfterProbe(ctx context.Context, member *member, row *rowState, replacement *podState, reason string) error {
	if replacement.probe == nil || !replacement.ready {
		return nil
	}
	return d.checkProbedSurgeFailure(ctx, member, row, replacement, reason)
}

// A successful container probe can precede PodReady while the surge still
// has time to finish, so the replica itself must report the failure.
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
	if d.replicaReportedReplacementFailure(pass.rows, m, row, p, target, reason) {
		return nil
	}
	return wait
}

func (d *driver) replicaReportedReplacementFailure(rows []v1beta1.OMENativeInstanceStatus, member *member, row *rowState, replacement *podState, targetRevision, reason string) bool {
	for _, observed := range rows {
		if !observedRowMatchesReplacement(observed, row.index, targetRevision) {
			continue
		}
		if d.failureMatchesReplacement(observed.LastFailure, member, replacement, reason) {
			return true
		}
	}
	return false
}

func observedRowMatchesReplacement(observed v1beta1.OMENativeInstanceStatus, index int32, targetRevision string) bool {
	return observed.Index == index && observed.Operation == nil && observed.TargetRevision == targetRevision
}

func (d *driver) failureMatchesReplacement(failure *v1beta1.InstanceTermination, member *member, replacement *podState, reason string) bool {
	if failure == nil {
		return false
	}
	if failure.Time.Time.Before(replacement.readyAt) {
		return false
	}
	if reason != "" && failure.Reason != reason {
		return false
	}
	return failure.PodName == "" || failure.PodName == d.podName(member.component, *replacement)
}
