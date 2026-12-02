package replay

import (
	"context"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// The replica decides which pods can change while a kubelet cannot answer its update.
func (m *member) stoppedAnnotationRoll(target *memberVersion) bool {
	if !m.templateEdited || target == nil {
		return false
	}
	return slices.ContainsFunc(m.pods, func(p podState) bool {
		return p.kubeletStopped && (m.annotationPass || p.version.annotationsOrProbesDiffer(target))
	})
}

func (d *driver) publishReplicaRoll(ctx context.Context, m *member, ir *v1beta1.InferenceReplica) error {
	if _, err := d.ensureRevision(ctx, m, m.target); err != nil {
		return err
	}
	writes := ReplicaWrites{Deleted: map[k8stypes.UID]*corev1.Pod{}}
	pass, err := d.consultReplica(ctx, ir, &writes, nil)
	if err != nil {
		return err
	}
	if err := d.copyRollPods(ctx, m, pass.objects, writes.Deleted); err != nil {
		return err
	}
	if err := m.readRollRows(pass); err != nil {
		return err
	}
	if err := d.syncEndpoints(ctx, m); err != nil {
		return err
	}
	holdLabel := ""
	if hold := pass.status.RolloutHold; hold != nil {
		holdLabel = fmt.Sprintf(" hold=%s", hold.Gate)
	}
	if err := d.storeReplicaPublication(ctx, m, ir, pass.status, pass.rows, holdLabel); err != nil {
		return err
	}
	if m.current == m.target {
		m.imageRoll = false
	}
	return nil
}

func (m *member) readRollRows(pass *replicaPass) error {
	for _, observed := range pass.rows {
		r := m.row(observed.Index)
		if r == nil {
			m.rows = append(m.rows, rowState{index: observed.Index})
			r = &m.rows[len(m.rows)-1]
		}
		r.phase = observed.Phase
		r.rebuilds = observed.Incarnation - 1
		r.running = m.publishedVersion(observed.RunningRevision)
		r.target = m.publishedVersion(observed.TargetRevision)
		r.recreate = nil
		if op := observed.Operation; op != nil && op.Strategy == string(v1beta1.UpdateStrategyRecreatePod) {
			r.recreate = op.DeepCopy()
		}
		if observed.RunningRevision != "" && r.running == nil || observed.TargetRevision != "" && r.target == nil {
			return fmt.Errorf("replay: replica reports an unknown revision on %s Instance %d", m.component, r.index)
		}
		if observed.ReadySince != nil {
			r.readySince = observed.ReadySince.Time
		}
	}
	m.current = m.publishedVersion(pass.status.CurrentRevision)
	return nil
}

func (m *member) publishedVersion(name string) *memberVersion {
	for version, cr := range m.revisions {
		if cr.Name == name {
			return version
		}
	}
	return nil
}

func (d *driver) copyRollPods(ctx context.Context, m *member, reader client.Reader, deletes map[k8stypes.UID]*corev1.Pod) error {
	var list corev1.PodList
	if err := reader.List(ctx, &list, client.InNamespace(d.opts.Namespace), client.MatchingLabels(d.selectorLabels(m.component))); err != nil {
		return err
	}
	observed := map[string]*corev1.Pod{}
	for i := range list.Items {
		p := &list.Items[i]
		observed[p.Name] = p
	}
	kept := make([]podState, 0, len(m.pods))
	for _, p := range m.pods {
		name := d.podName(m.component, p)
		after := observed[name]
		keep, err := d.copyRollPod(ctx, m, &p, after, deletes)
		if err != nil {
			return err
		}
		if keep {
			kept = append(kept, p)
		}
		delete(observed, name)
	}
	m.pods = kept
	for _, name := range slices.Sorted(maps.Keys(observed)) {
		pod := observed[name]
		state, err := m.createdRollPod(pod)
		if err != nil {
			return err
		}
		m.pods = append(m.pods, state)
	}
	if len(observed) > 0 {
		return d.syncPods(ctx, m)
	}
	return nil
}

func (m *member) createdRollPod(pod *corev1.Pod) (podState, error) {
	index, hasIndex := query.InstanceIdxFromLabels(pod)
	ordinal, hasOrdinal := query.PodOrdinalFromLabels(pod)
	setNumber, hasSet := query.InstanceIncarnationFromLabels(pod)
	version := m.podVersion(pod.Labels[query.LabelRevisionHash])
	if !hasIndex || !hasOrdinal || !hasSet || version == nil {
		return podState{}, fmt.Errorf("replay: cannot identify pod %s from the replica", pod.Name)
	}
	p := newUnreadyPod(index, ordinal, version, setNumber-1, "")
	p.role = pod.Labels[query.LabelRunner]
	return p, nil
}

func (m *member) podVersion(hash string) *memberVersion {
	for v, cr := range m.revisions {
		if query.RevisionHashFromControllerRevisionName(cr.Name) == hash {
			return v
		}
	}
	return nil
}

func (d *driver) copyRollPod(ctx context.Context, m *member, p *podState, after *corev1.Pod, deletes map[k8stypes.UID]*corev1.Pod) (bool, error) {
	before := &corev1.Pod{}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podName(m.component, *p)}
	if err := d.cluster.cli.Get(ctx, key, before); err != nil {
		return false, err
	}
	if after == nil || before.UID != after.UID {
		if last := deletes[before.UID]; last != nil {
			if err := d.copyRollPodWrites(ctx, m, p, before, last); err != nil {
				return false, err
			}
		}
		return d.holdDeletedRollPod(ctx, p, before)
	}
	return true, d.copyRollPodWrites(ctx, m, p, before, after)
}

func (d *driver) copyRollPodWrites(ctx context.Context, m *member, p *podState, before, after *corev1.Pod) error {
	version := m.podVersion(after.Labels[query.LabelRevisionHash])
	if version == nil {
		return fmt.Errorf("replay: unknown revision on pod %s", after.Name)
	}
	p.version = version
	if m.imageRoll && p.probe == nil {
		for _, condition := range before.Status.Conditions {
			if condition.Type == corev1.PodReady {
				p.probe = &podProbe{uid: before.UID, ready: condition}
				break
			}
		}
	}
	for i := range after.Status.Conditions {
		gate := &after.Status.Conditions[i]
		if gate.Type != query.ServingConditionType {
			continue
		}
		if m.imageRoll {
			setReadinessCondition(&p.serving, &p.servingAt, gate.Status == corev1.ConditionTrue, d.clock.Now())
			gate.LastTransitionTime.Time = p.servingAt
		}
		p.replicaGate = gate.DeepCopy()
		p.serving = gate.Status == corev1.ConditionTrue
		p.publishedServing = p.serving
		p.servingAt = gate.LastTransitionTime.Time
		if p.probe != nil {
			p.probe.gate = *gate
		}
	}
	return d.cluster.staging(func() error {
		prev := before.DeepCopy()
		before.Labels, before.Annotations, before.Spec = after.Labels, after.Annotations, after.Spec
		if m.imageRoll && before.Spec.Containers[0].Image != prev.Spec.Containers[0].Image {
			before.Generation++
			p.specImage = before.Spec.Containers[0].Image
			p.imagePatchUID = before.UID
		}
		if !equality.Semantic.DeepEqual(before, prev) {
			if err := d.cluster.cli.Patch(ctx, before, client.MergeFrom(prev)); err != nil {
				return err
			}
		}
		if equality.Semantic.DeepEqual(before.Status, after.Status) {
			return nil
		}
		before.Status = after.Status
		return d.cluster.cli.Status().Update(ctx, before)
	})
}

// The replica's successful creates and deletes identify the pods a walk can observe next.
type replicaWriteRecorder struct {
	client.Client
	writes *ReplicaWrites
}

func (c replicaWriteRecorder) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if err := c.Client.Create(ctx, obj, opts...); err != nil {
		return err
	}
	if pod, ok := obj.(*corev1.Pod); ok {
		c.writes.Created = append(c.writes.Created, pod.DeepCopy())
	}
	return nil
}

func (c replicaWriteRecorder) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	var before corev1.Pod
	if _, ok := obj.(*corev1.Pod); ok {
		if err := c.Get(ctx, client.ObjectKeyFromObject(obj), &before); err != nil {
			return err
		}
	}
	if err := c.Client.Delete(ctx, obj, opts...); err != nil {
		return err
	}
	if before.UID != "" {
		c.writes.Deleted[before.UID] = &before
	}
	return nil
}

// A delete request on a bound pod leaves its name occupied until the kubelet or the API removes it.
func (d *driver) holdDeletedRollPod(ctx context.Context, p *podState, pod *corev1.Pod) (bool, error) {
	if p.terminating {
		return true, nil
	}
	grace := ptr.Deref(pod.Spec.TerminationGracePeriodSeconds, int64(corev1.DefaultTerminationGracePeriodSeconds))
	if grace > 0 && pod.Spec.NodeName != "" && !query.IsTerminalPod(pod) {
		if err := d.setPodDeletionDeadline(ctx, pod, grace); err != nil {
			return false, err
		}
		p.terminating = true
		return true, nil
	}
	return false, d.cluster.staging(func() error { return client.IgnoreNotFound(d.cluster.cli.Delete(ctx, pod)) })
}
