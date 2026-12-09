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
	failure := schedulingRefusal(pass.rows, index, target, 1+staged.rebuilds)
	if failure == nil {
		return "", fmt.Errorf("replay: the replica has no scheduling refusal for %s Instance %d", m.component, index)
	}
	staged.placementFailure = failure.DeepCopy()
	return fmt.Sprintf("component=%s index=%d pod=%s reason=%s", m.component, index, failure.PodName, failure.Reason), nil
}

// The failure must belong to this Instance's current attempt and explain why its operation is waiting.
func schedulingRefusal(rows []v1beta1.OMENativeInstanceStatus, index int32, target string, incarnation int64) *v1beta1.InstanceTermination {
	for i := range rows {
		row := &rows[i]
		if row.Index != index || row.TargetRevision != target || row.Incarnation != incarnation {
			continue
		}
		if row.Operation == nil || row.Operation.Waiting != types.WaitingReasonUnschedulable {
			continue
		}
		if failure := row.LastFailure; failure != nil && failure.Reason == types.WaitingReasonUnschedulable {
			return failure
		}
	}
	return nil
}

// Only an admitted single-pod rebuild can report an unassigned pod before its first container report.
func (m *member) validateUnassignedPod(ir *v1beta1.InferenceReplica, ev TimelineEvent) error {
	if !ev.Args.Unassigned {
		return nil
	}
	singlePodRebuild := recreatesPods(ir) && m.workers == 0
	if !singlePodRebuild || ev.Args.ContainerWaiting != "" || ev.Args.Index == nil {
		return fmt.Errorf("replay: %s needs one single-pod rebuild before the kubelet reports a container", ev.Key())
	}
	index := *ev.Args.Index
	if !m.hasAdmittedRebuild(index) {
		return fmt.Errorf("replay: %s needs an admitted rebuild for Instance %d", ev.Key(), index)
	}
	return nil
}

func (m *member) hasAdmittedRebuild(index int32) bool {
	row := m.row(index)
	return row != nil && row.recreate != nil && row.target == m.target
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
	state, err := m.podAtOrdinal(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(m.component, *state)
	pod, err := d.readSchedulingPod(ctx, name)
	if err != nil {
		return "", err
	}
	pending := state.waitsForKubelet() && podAwaitsNode(pod)
	if !pending || m.nodeName == "" || ev.Args.ContainerWaiting == "" {
		return "", fmt.Errorf("replay: %s needs a pending pod, a node and the kubelet's waiting reason", name)
	}
	if err := d.bindPodToNode(ctx, pod, m.nodeName); err != nil {
		return "", err
	}
	state.awaitingNode = false
	state.runner.State.Waiting = &corev1.ContainerStateWaiting{Reason: ev.Args.ContainerWaiting}
	return fmt.Sprintf("pod=%s node=%s", name, m.nodeName), nil
}

// A waiting gang member takes its declared node before its container can pass a probe.
func (d *driver) bindGangMember(ctx context.Context, m *member, ev TimelineEvent) (string, error) {
	position, err := m.gangPodOnRevision(ev, m.target)
	if err != nil {
		return "", err
	}
	state := &m.pods[position]
	pod, err := d.readSchedulingPod(ctx, d.podName(m.component, *state))
	if err != nil {
		return "", err
	}
	plan := m.podNodes[pod.Name]
	node := plan.schedulingDestination(pod)
	if node == "" {
		return "", fmt.Errorf("replay: %s needs a scheduling refusal and a destination", pod.Name)
	}
	if err := d.publishGangBinding(ctx, pod, node); err != nil {
		return "", err
	}
	m.podNodes[pod.Name] = podNodePlan{current: node, next: plan.next[1:]}
	state.runner.State = corev1.ContainerState{}
	if ev.Args.ContainerWaiting == "" {
		state.startRunner(d.clock.Now())
	} else {
		state.runner.State.Waiting = &corev1.ContainerStateWaiting{Reason: ev.Args.ContainerWaiting}
	}
	return fmt.Sprintf("pod=%s node=%s", pod.Name, node), d.clearPlacedGangWait(ctx, m, state.index)
}

func (d *driver) readSchedulingPod(ctx context.Context, name string) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: name}
	return pod, d.cluster.cli.Get(ctx, key, pod)
}

func podAwaitsNode(pod *corev1.Pod) bool {
	return pod.Spec.NodeName == "" && pod.DeletionTimestamp == nil
}

// A gang member with a scheduling refusal can take only the first remaining destination.
func (plan podNodePlan) schedulingDestination(pod *corev1.Pod) string {
	_, _, refused := types.PodUnschedulable(pod)
	if !refused || !podAwaitsNode(pod) {
		return ""
	}
	if plan.current != "" || len(plan.next) == 0 {
		return ""
	}
	return plan.next[0]
}

// The node must exist before the scheduler writes the binding to the stored pod.
func (d *driver) bindPodToNode(ctx context.Context, pod *corev1.Pod, node string) error {
	bound := pod.DeepCopy()
	bound.Spec.NodeName = node
	return d.bindResizePod(ctx, pod, bound)
}

// The gang member receives its endpoint address after its node binding succeeds.
func (d *driver) publishGangBinding(ctx context.Context, pod *corev1.Pod, node string) error {
	if err := d.bindPodToNode(ctx, pod, node); err != nil {
		return err
	}
	d.assignEndpointAddress(pod)
	return d.cluster.cli.Status().Update(ctx, pod)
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
