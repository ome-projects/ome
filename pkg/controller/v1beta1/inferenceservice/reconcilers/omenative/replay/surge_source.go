package replay

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/drain"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// SurgeSourceDraining observes the replica taking an old single-pod source out of rotation.
const SurgeSourceDraining = "member.surgeSourceDraining"

// The old pod stops serving when its replica approves the drain to the listed replacement.
func applySurgeSourceDraining(ctx context.Context, d *driver, event TimelineEvent) (string, error) {
	member, err := sourceDrainMember(d, event)
	if err != nil {
		return "", err
	}
	source, err := d.approvedSourceDrain(ctx, member, event)
	if err != nil {
		return "", err
	}
	return source.takeSourceOutOfRotation(member.component), nil
}

// A source drain names an Instance index and the component that owns it.
func sourceDrainMember(d *driver, event TimelineEvent) (*member, error) {
	if event.Args.Index == nil {
		return nil, fmt.Errorf("replay: %s needs the source Instance index", event.Key())
	}
	return requireMember(d, event)
}

type surgeSourceDrain struct {
	row         *rowState
	source      *podState
	replacement *podState
}

// Both pods must belong to the same open update before the driver checks the replica's decision.
func (d *driver) approvedSourceDrain(ctx context.Context, member *member, event TimelineEvent) (surgeSourceDrain, error) {
	row := member.row(*event.Args.Index)
	if !member.hasSinglePodInstances() || row == nil || row.phase != v1beta1.OMENativeInstanceUpdating || row.target == row.running {
		return surgeSourceDrain{}, fmt.Errorf("replay: %s needs an open single-pod surge", event.Key())
	}
	pods := surgeSourceDrain{
		row:         row,
		replacement: member.podOn(row.index, row.target),
		source:      member.podOn(row.index, row.running),
	}
	if pods.source == nil || !pods.source.serving || pods.replacement == nil || !pods.replacement.listed(d.clock.Now()) {
		return surgeSourceDrain{}, fmt.Errorf("replay: %s needs the source and a listed replacement", event.Key())
	}
	if err := d.requireEndpointAndReplicaDrain(ctx, member, event, pods); err != nil {
		return surgeSourceDrain{}, err
	}
	return pods, nil
}

// The replica can drain its source after the ready interval has elapsed and the endpoint is published.
func (d *driver) requireEndpointAndReplicaDrain(ctx context.Context, member *member, event TimelineEvent, pods surgeSourceDrain) error {
	replica, err := d.replica(ctx, member.component)
	if err != nil {
		return err
	}
	if replica.Spec.Paused || d.clock.Now().Sub(pods.replacement.podReadyAt()) < time.Duration(replica.Spec.MinReadySeconds)*time.Second {
		return fmt.Errorf("replay: %s waits for the replica to resume and the replacement to stay ready", event.Key())
	}
	target, err := d.ensureRevision(ctx, member, pods.row.target)
	if err != nil {
		return err
	}
	key := d.workloadKey(member.component)
	service := query.PerRevisionServiceName(key.OwnerName, key.Component, query.RevisionOf(target).Hash())
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: d.podName(member.component, *pods.replacement)}}
	listed, err := drain.IsPodInRotation(ctx, d.cluster.cli, key.Namespace, service, pod)
	if err != nil {
		return err
	}
	if !listed {
		return fmt.Errorf("replay: %s waits for the published endpoint of %s", event.Key(), pod.Name)
	}
	return d.requireReplicaDrain(ctx, replica, pods.row.index, target.Name, d.podName(member.component, *pods.source))
}

// The row remembers its replacement while the old pod waits for its next serving observation.
func (s surgeSourceDrain) takeSourceOutOfRotation(component v1beta1.ComponentType) string {
	s.row.draining = s.row.target
	s.source.serving = false
	s.source.waitForServing = true
	return fmt.Sprintf("component=%s index=%d", component, s.row.index)
}

// The replica checks both the budget and the partners before it drains this source.
func (d *driver) requireReplicaDrain(ctx context.Context, ir *v1beta1.InferenceReplica, index int32, target, sourceName string) error {
	published, err := d.replicaConsult(ctx, ir)
	if err != nil {
		return err
	}
	for _, row := range published.rows {
		op := row.Operation
		if row.Index == index && op != nil && op.Type == v1beta1.InstanceOperationUpdate &&
			op.TargetRevision == target && op.Step == types.UpdateStepSurgeDrain {
			key := client.ObjectKey{Namespace: ir.Namespace, Name: sourceName}
			return checkSourcePodDrain(ctx, key, d.cluster.cli, published.objects)
		}
	}
	if hold := published.status.RolloutHold; hold != nil {
		return fmt.Errorf("replay: the replica did not drain %s Instance %d (component hold %s: %s)", ir.Spec.Component, index, hold.Gate, hold.Reason)
	}
	return fmt.Errorf("replay: the replica did not start draining %s Instance %d", ir.Spec.Component, index)
}

// The replica records the drain step before it writes the old pod's serving condition.
func checkSourcePodDrain(ctx context.Context, key client.ObjectKey, before, after client.Reader) error {
	source, changed := &corev1.Pod{}, &corev1.Pod{}
	if err := before.Get(ctx, key, source); err != nil {
		return err
	}
	if err := after.Get(ctx, key, changed); err != nil {
		return err
	}
	if source.UID == "" || source.UID != changed.UID || !podreadiness.IsServing(source) ||
		!podreadiness.HeldNotServingBy(changed, podreadiness.WriterUpdateSurgeDrain) {
		return fmt.Errorf("replay: the replica did not take source pod %s out of service", key)
	}
	return nil
}
