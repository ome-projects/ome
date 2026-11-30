package replay

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// SurgeRetryStarted observes the replica opening a retry over failed single-pod replacements.
const SurgeRetryStarted = "member.surgeRetryStarted"

// A due retry starts only on failed replacements the replica admitted in this pass.
func applySurgeRetryStarted(ctx context.Context, d *driver, event TimelineEvent) (string, error) {
	member, err := requireMember(d, event)
	if err != nil {
		return "", err
	}
	pass, err := d.admittedSurgeRetry(ctx, member, event)
	if err != nil {
		return "", err
	}
	return d.startRetriedReplacements(ctx, member, pass)
}

func (m *member) hasSinglePodInstances() bool {
	return m.workers == 0
}

// The replica must have started the scheduled attempt for the same revision once its wait expired.
func (d *driver) admittedSurgeRetry(ctx context.Context, member *member, event TimelineEvent) (*replicaPass, error) {
	block := &member.retryBlock
	if !member.hasSinglePodInstances() || block.State != types.RetryBlockBackoff || block.NextRetryAt == nil {
		return nil, fmt.Errorf("replay: %s needs a scheduled single-pod retry", event.Key())
	}
	if d.clock.Now().Before(block.NextRetryAt.Time) {
		return nil, fmt.Errorf("replay: %s cannot start before %s", member.component, block.NextRetryAt)
	}
	replica, err := d.replica(ctx, member.component)
	if err != nil {
		return nil, err
	}
	pass, err := d.replicaConsult(ctx, replica)
	if err != nil {
		return nil, err
	}
	revision := replica.Status.UpdateRevision
	retry, ok := irprojector.RetryBlockFor(&pass.status, revision)
	if !ok || retry.State != v1beta1.RetryBlockRetryInProgress || retry.AttemptsStarted != block.AttemptsStarted ||
		pass.status.UpdateRevision != revision {
		return nil, fmt.Errorf("replay: the replica did not admit the scheduled retry of %s", revision)
	}
	return pass, nil
}

// A fresh surge counts only if its Instance still wants that revision and has an identified failed pod.
func (d *driver) failedSurgeReplacement(member *member, result v1beta1.OMENativeInstanceStatus, revision string) (*rowState, *podState) {
	operation := result.Operation
	if operation == nil || operation.Type != v1beta1.InstanceOperationUpdate || operation.Step != types.UpdateStepSurge ||
		operation.TargetRevision != revision || !operation.StartedAt.Time.Equal(d.clock.Now()) {
		return nil, nil
	}
	row := member.row(result.Index)
	if row == nil || row.target != member.target {
		return nil, nil
	}
	failed := member.podOn(row.index, row.target)
	if failed == nil || failed.failedUID == "" {
		return nil, nil
	}
	return row, failed
}

// Each failed pod enters deletion before its row takes the new attempt's start time and deadline.
func (d *driver) startRetriedReplacements(ctx context.Context, member *member, pass *replicaPass) (string, error) {
	started := 0
	for _, result := range pass.rows {
		row, failed := d.failedSurgeReplacement(member, result, pass.status.UpdateRevision)
		if failed == nil {
			continue
		}
		if err := d.observeRetryDeletion(ctx, member, failed, pass.objects); err != nil {
			return "", err
		}
		operation := result.Operation
		row.phase = v1beta1.OMENativeInstanceUpdating
		row.surge = &surgeWindow{target: row.target, started: operation.StartedAt, deadline: operation.Deadline}
		started++
	}
	if started == 0 {
		return "", fmt.Errorf("replay: the replica did not retry a failed replacement on %s", member.component)
	}
	status.RetryBlockStartAttempt(&member.retryBlock)
	return fmt.Sprintf("component=%s instances=%d", member.component, started), nil
}

// The failed pod keeps its name until Kubernetes finishes the delete the replica requested.
func (d *driver) observeRetryDeletion(ctx context.Context, m *member, failed *podState, objects client.Reader) error {
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podName(m.component, *failed)}
	pod := &corev1.Pod{}
	err := objects.Get(ctx, key, pod)
	if err == nil && (pod.UID != failed.failedUID || pod.DeletionTimestamp == nil) {
		return fmt.Errorf("replay: the replica did not request deletion of failed pod %s", key.Name)
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	index := failed.index
	if m.terminationGrace == nil || *m.terminationGrace <= 0 {
		_, err = d.losePods(ctx, m, failed.version, TimelineEvent{Args: EventArgs{Index: &index, Gone: true}}, d.clock.Now())
		return err
	}
	ev := TimelineEvent{ID: SurgeRetryStarted, Args: EventArgs{Index: &index, GracePeriodSeconds: m.terminationGrace}}
	_, err = d.beginPodDeletion(ctx, m, failed.version, ev)
	return err
}

// A retry can reuse a name after the API has observed the failed pod disappear.
func (d *driver) checkRetryPodName(ctx context.Context, m *member, row *rowState, replacement podState) error {
	if m.retryBlock.State != types.RetryBlockRetryInProgress || row.failurePod == "" || !types.IsTerminalWaitingReason(row.failureReason) {
		return nil
	}
	name := d.podName(m.component, replacement)
	if name != row.failurePod {
		return nil
	}
	err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, &corev1.Pod{})
	if err == nil {
		return fmt.Errorf("replay: %s Instance %d must remove the failed replacement before reusing its name", m.component, row.index)
	}
	return client.IgnoreNotFound(err)
}
