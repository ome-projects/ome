package replay

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// pod.stableBack repairs an unready, deleting or missing pod on the current revision.
// The event removes a pod that is still listed, as its kubelet would have by then,
// even if it is still Ready. The new pod serves under the same name, and the row's
// Ready time is the moment of the repair.
//
// The row keeps its count of rebuilds and records no last failure. On a
// cluster the repair raises the first and writes the second. The canary's
// crash reading reads the second once the Instance runs the new revision. A
// walk that needs either cannot stage it with this event.
//
// The event stages a repair and nothing of a roll. It is refused on an
// Instance that runs another revision, on one an attempt holds, and on one
// whose pod already serves.
//
// A gang can recover on its settled revision under its restart policy.

// validateStablePodBack refuses, when the scenario loads, a pod.stableBack
// that names a variant, no Component or no Instance.
func validateStablePodBack(scenario string, tick int, ev TimelineEvent) error {
	switch {
	case ev.Variant != "":
		return fmt.Errorf("replay: %s tick %d: %s takes no variant", scenario, tick, ev.ID)
	case ev.Args.Component == "":
		return fmt.Errorf("replay: %s tick %d: %s needs a component", scenario, tick, ev.ID)
	case ev.Args.Index == nil:
		return fmt.Errorf("replay: %s tick %d: %s needs the index of the Instance whose pod is back", scenario, tick, ev.ID)
	}
	return nil
}

// applyStablePodBack stands one Instance Ready again on the member's current
// revision, with one new Ready pod that serves under the name the pod had.
func applyStablePodBack(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.Index == nil {
		return "", fmt.Errorf("replay: %s needs the index of the Instance whose pod is back", ev.Key())
	}
	row := m.row(*ev.Args.Index)
	if row == nil {
		return "", fmt.Errorf("replay: %s: no row %d", ev.Key(), *ev.Args.Index)
	}
	switch {
	case m.current == nil:
		return "", fmt.Errorf("replay: %s: %s names no current revision for Instance %d to stand on", ev.Key(), m.component, row.index)
	case row.running != m.current:
		return "", fmt.Errorf("replay: %s: Instance %d of %s runs %q and the current revision is %q; the event repairs a pod of the current revision and rolls nothing", ev.Key(), row.index, m.component, row.running, m.current)
	case row.phase != v1beta1.OMENativeInstanceReady || row.target != nil || row.replacement != nil || row.replaces != nil:
		return "", fmt.Errorf("replay: %s: an attempt holds Instance %d of %s (phase %s); the event repairs an Instance that no attempt holds", ev.Key(), row.index, m.component, row.phase)
	}
	for _, p := range m.pods {
		if p.index == row.index && p.version == m.current && p.kubeletStopped {
			return "", fmt.Errorf("replay: %s: the kubelet for Instance %d is stopped. Report its return or stage the pod's removal before repair", ev.Key(), row.index)
		}
	}
	if m.workers > 0 {
		return d.stableGangBack(ctx, m, row, ev)
	}
	if _, ready := m.podsOn(row.index, m.current); ready > 0 {
		return "", fmt.Errorf("replay: %s: the pod of Instance %d of %s is Ready on the current revision, so no pod is back; stage pod.stableGone first", ev.Key(), row.index, m.component)
	}
	ordinal := row.repairOrdinal
	if standing := m.podOn(row.index, m.current); standing != nil {
		ordinal = standing.ordinal
		if err := d.deleteStandingPod(ctx, m, *standing); err != nil {
			return "", err
		}
		m.removePod(row.index, ordinal)
	}
	// The pod that is back is a new pod. It keeps no written image and no run
	// of the pod it replaces.
	m.removePodsOf(row.index)
	if _, err := d.setInstance(m, row.index, m.current, d.clock.Now()); err != nil {
		return "", err
	}
	m.podOn(row.index, m.current).ordinal = ordinal
	return fmt.Sprintf("component=%s index=%d revision=%s", m.component, row.index, m.current), nil
}

// deleteStandingPod removes one pod of a member from the driver's cluster, as
// the repair deletes the pod it found broken. The pod the event then builds
// is a new object under that name.
func (d *driver) deleteStandingPod(ctx context.Context, m *member, p podState) error {
	live, err := d.memberPods(ctx, m)
	if err != nil {
		return err
	}
	name := d.podName(m.component, p)
	return d.cluster.staging(func() error {
		for i := range live.Items {
			if live.Items[i].Name != name {
				continue
			}
			if err := d.cluster.cli.Delete(ctx, &live.Items[i]); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("replay: delete pod %s: %w", name, err)
			}
		}
		return nil
	})
}
