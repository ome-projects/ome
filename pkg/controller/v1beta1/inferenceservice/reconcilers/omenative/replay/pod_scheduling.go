package replay

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const podScheduledEvent = "pod.scheduled"

// The replica can report a scheduling refusal before the gang gets its nodes.
// Its diagnostic stays on the Instance after the pods begin serving.
func (d *driver) observeSchedulingWait(ctx context.Context, m *member, ev TimelineEvent) (string, error) {
	index := *ev.Args.Index
	staged := m.row(index)
	if staged == nil || staged.waiting != types.WaitingReasonUnschedulable {
		return "", fmt.Errorf("replay: %s Instance %d has no scheduling wait", m.component, index)
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	pass, err := d.replicaConsult(ctx, ir)
	if err != nil {
		return "", err
	}
	target, err := d.revisionName(ctx, m, staged.target)
	if err != nil {
		return "", err
	}
	for _, row := range pass.rows {
		if row.Index == index && row.TargetRevision == target && row.Incarnation == 1+staged.rebuilds &&
			row.Operation != nil && row.Operation.Waiting == types.WaitingReasonUnschedulable &&
			row.LastFailure != nil && row.LastFailure.Reason == types.WaitingReasonUnschedulable {
			staged.placementFailure = row.LastFailure.DeepCopy()
			return fmt.Sprintf("component=%s index=%d pod=%s reason=%s", m.component, index, row.LastFailure.PodName, row.LastFailure.Reason), nil
		}
	}
	return "", fmt.Errorf("replay: the replica has no scheduling refusal for %s Instance %d", m.component, index)
}

func (m *member) validateUnassignedPod(ir *v1beta1.InferenceReplica, ev TimelineEvent) error {
	if !ev.Args.Unassigned {
		return nil
	}
	if !recreatesPods(ir) || m.workers != 0 || ev.Args.ContainerWaiting != "" || ev.Args.Index == nil {
		return fmt.Errorf("replay: %s needs one single-pod rebuild before the kubelet reports a container", ev.Key())
	}
	row := m.row(*ev.Args.Index)
	if row == nil || row.recreate == nil || row.target != m.target {
		return fmt.Errorf("replay: %s needs an admitted rebuild for Instance %d", ev.Key(), *ev.Args.Index)
	}
	return nil
}

// Observe the pod that the replica creates after the old pod releases its name.
func (d *driver) observeRebuiltPod(ctx context.Context, ir *v1beta1.InferenceReplica, m *member, row *rowState) error {
	state := podState{index: row.index, role: defaultRunner, version: row.target, rebuilds: row.rebuilds}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podName(m.component, state)}
	if m.gangPodIndex(state.index, state.role, state.ordinal) >= 0 {
		return fmt.Errorf("replay: replacement %s already exists", key.Name)
	}
	pass, err := d.replicaConsult(ctx, ir)
	if err != nil {
		return err
	}
	pod := &corev1.Pod{}
	if err := pass.objects.Get(ctx, key, pod); err != nil {
		return fmt.Errorf("replay: the replica has not created %s: %w", key.Name, err)
	}
	revision, err := d.revisionName(ctx, m, row.target)
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(pod, ir) || state.replaces(pod, query.RevisionHashFromControllerRevisionName(revision)) {
		return fmt.Errorf("replay: the replica created a different replacement for %s", key.Name)
	}
	state.admitted = resizePodTemplate(pod)
	state.awaitingNode = true
	m.pods = append(m.pods, state)
	return nil
}

// The scheduler binds the pending pod before its kubelet can report container status.
func applyPodScheduled(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.Runner != nil {
		return d.bindGangMember(ctx, m, ev)
	}
	p, err := m.podAtOrdinal(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(m.component, *p)
	pod := &corev1.Pod{}
	if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, pod); err != nil {
		return "", err
	}
	if !p.waitsForKubelet() || pod.Spec.NodeName != "" || pod.DeletionTimestamp != nil || m.nodeName == "" || ev.Args.ContainerWaiting == "" {
		return "", fmt.Errorf("replay: %s needs a pending pod, a node and the kubelet's waiting reason", name)
	}
	bound := pod.DeepCopy()
	bound.Spec.NodeName = m.nodeName
	if err := d.bindResizePod(ctx, pod, bound); err != nil {
		return "", err
	}
	p.awaitingNode = false
	p.runner.State.Waiting = &corev1.ContainerStateWaiting{Reason: ev.Args.ContainerWaiting}
	return fmt.Sprintf("pod=%s node=%s", name, m.nodeName), nil
}

// A waiting gang member takes its declared node before its container can pass a probe.
func (d *driver) bindGangMember(ctx context.Context, m *member, ev TimelineEvent) (string, error) {
	i, err := m.gangPodOnRevision(ev, m.target)
	if err != nil {
		return "", err
	}
	p := &m.pods[i]
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podName(m.component, *p)}
	pod := &corev1.Pod{}
	if err := d.cluster.cli.Get(ctx, key, pod); err != nil {
		return "", err
	}
	plan := m.podNodes[pod.Name]
	_, _, waiting := types.PodUnschedulable(pod)
	if !waiting || pod.Spec.NodeName != "" || pod.DeletionTimestamp != nil || plan.current != "" || len(plan.next) == 0 || plan.next[0] == "" {
		return "", fmt.Errorf("replay: %s needs a scheduling refusal and a destination", pod.Name)
	}
	bound := pod.DeepCopy()
	bound.Spec.NodeName = plan.next[0]
	if err := d.bindResizePod(ctx, pod, bound); err != nil {
		return "", err
	}
	d.assignEndpointAddress(pod)
	if err := d.cluster.cli.Status().Update(ctx, pod); err != nil {
		return "", err
	}
	m.podNodes[pod.Name] = podNodePlan{current: bound.Spec.NodeName, next: plan.next[1:]}
	p.runner.State = corev1.ContainerState{}
	if ev.Args.ContainerWaiting == "" {
		p.startRunner(d.clock.Now())
	} else {
		p.runner.State.Waiting = &corev1.ContainerStateWaiting{Reason: ev.Args.ContainerWaiting}
	}
	return fmt.Sprintf("pod=%s node=%s", pod.Name, bound.Spec.NodeName), d.clearPlacedGangWait(ctx, m, p.index)
}

// A partly bound gang still has a scheduling wait until its last pending pod gets a node.
func (d *driver) clearPlacedGangWait(ctx context.Context, m *member, index int32) error {
	pods, err := d.memberPods(ctx, m)
	if err != nil {
		return err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		peer, ok := query.InstanceIdxFromLabels(pod)
		if ok && peer == index && pod.DeletionTimestamp == nil && pod.Spec.NodeName == "" {
			return nil
		}
	}
	if row := m.row(index); row != nil {
		row.waiting = ""
	}
	return nil
}
