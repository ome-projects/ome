package replay

import (
	"context"
	"fmt"
	"math"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// A graceful delete changes the pod's metadata. The kubelet reports the
// same runner and conditions until it observes a change in its containers.
func (d *driver) beginPodDeletion(ctx context.Context, m *member, version *memberVersion, ev TimelineEvent) (string, error) {
	grace := *ev.Args.GracePeriodSeconds
	if grace <= 0 || grace > math.MaxInt64/int64(time.Second) {
		return "", fmt.Errorf("replay: %s needs a positive grace period that fits the walk's clock", ev.Key())
	}
	if ev.Args.Gone {
		return "", fmt.Errorf("replay: %s: a pod cannot be gone and listed during its grace period", ev.Key())
	}
	if ev.Args.Index == nil {
		return "", fmt.Errorf("replay: %s needs the index of the pod being deleted", ev.Key())
	}
	p, err := m.podForDeletion(ev, version)
	if err != nil {
		return "", err
	}
	pod, err := d.podAtDeletion(ctx, m, *p)
	if err != nil {
		return "", err
	}
	if pod.DeletionTimestamp == nil && (pod.Spec.NodeName == "" || query.IsTerminalPod(pod)) {
		return "", fmt.Errorf("replay: Kubernetes deletes an unscheduled or terminal pod without a grace period: %s", pod.Name)
	}
	if err := d.setPodDeletionDeadline(ctx, pod, grace); err != nil {
		return "", fmt.Errorf("replay: set deletion deadline for pod %s: %w", pod.Name, err)
	}
	d.noteStablePodLoss(m, ev, *p)
	p.terminating = true
	now := d.clock.Now()
	if ev.Args.KubeletStopped {
		p.stopKubelet(now)
	}
	m.drainBeforeRecreateDeletion(*p, now)
	return fmt.Sprintf("component=%s pod=%s gracePeriodSeconds=%d", m.component, pod.Name, *pod.DeletionGracePeriodSeconds), nil
}

// The API server measures a shorter grace period from the first request.
// If that deadline has passed, it records the current time and one second of grace.
func (d *driver) setPodDeletionDeadline(ctx context.Context, pod *corev1.Pod, grace int64) error {
	now := d.clock.Now()
	var deadline time.Time
	if pod.DeletionTimestamp != nil {
		previous := *pod.DeletionGracePeriodSeconds
		if grace >= previous {
			return nil
		}
		deadline = pod.DeletionTimestamp.Add(time.Duration(grace-previous) * time.Second)
		if deadline.Before(now) {
			deadline, grace = now, 1
		}
		// The fake client stores the grace period. Reads add the deadline from podDeadlines.
		pod.DeletionTimestamp = nil
	} else {
		deadline = now.Add(time.Duration(grace) * time.Second)
		pod.Generation++
	}
	pod.DeletionGracePeriodSeconds = &grace
	if err := d.cluster.staging(func() error { return d.cluster.cli.Update(ctx, pod) }); err != nil {
		return err
	}
	if d.cluster.podDeadlines == nil {
		d.cluster.podDeadlines = make(map[k8stypes.UID]metav1.Time)
	}
	d.cluster.podDeadlines[pod.UID] = metav1.NewTime(deadline)
	return nil
}

// A pod can start and receive its delete between two passes. Publish the
// earlier create first so the deadline belongs to the UID that received it.
func (d *driver) podAtDeletion(ctx context.Context, m *member, p podState) (*corev1.Pod, error) {
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podName(m.component, p)}
	hash, err := d.revisionHash(ctx, m, p.version)
	if err != nil {
		return nil, err
	}
	pod := &corev1.Pod{}
	err = d.cluster.cli.Get(ctx, key, pod)
	if apierrors.IsNotFound(err) || (err == nil && p.replaces(pod, hash)) {
		if err := d.syncPods(ctx, m); err != nil {
			return nil, err
		}
		err = d.cluster.cli.Get(ctx, key, pod)
	}
	return pod, err
}

// A node can stop reporting only for pods already assigned to it.
func (d *driver) checkKubeletAssignments(ctx context.Context, m *member, version *memberVersion, ev TimelineEvent) error {
	pods := m.pods
	if ev.Args.Runner != nil || ev.Args.Ordinal != nil {
		i, err := m.gangPodOnRevision(ev, version)
		if err != nil {
			return err
		}
		pods = pods[i : i+1]
	}
	for _, p := range pods {
		if p.version != version || ev.Args.Index != nil && p.index != *ev.Args.Index {
			continue
		}
		pod, err := d.podAtDeletion(ctx, m, p)
		if err != nil {
			return err
		}
		if pod.Spec.NodeName == "" {
			return fmt.Errorf("replay: pod %s must be assigned to a node before its kubelet can stop", pod.Name)
		}
		if err := d.cluster.cli.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, &corev1.Node{}); err != nil {
			return fmt.Errorf("replay: read node %s for pod %s before its kubelet stops: %w", pod.Spec.NodeName, pod.Name, err)
		}
	}
	return nil
}

func (m *member) podForDeletion(ev TimelineEvent, version *memberVersion) (*podState, error) {
	if ev.Args.Runner != nil || ev.Args.Ordinal != nil {
		i, err := m.gangPodOnRevision(ev, version)
		if err != nil {
			return nil, err
		}
		return &m.pods[i], nil
	}
	index := *ev.Args.Index
	var selected *podState
	for i := range m.pods {
		p := &m.pods[i]
		if p.index != index || p.version != version {
			continue
		}
		if selected != nil {
			return nil, fmt.Errorf("replay: a single pod delete matches multiple pods of %s Instance %d on %s", m.component, index, version)
		}
		selected = p
	}
	if selected == nil {
		return nil, fmt.Errorf("replay: %s Instance %d has no pod on %s to delete", m.component, index, version)
	}
	return selected, nil
}

// The fake client uses wall time for deletes and removes pods without
// finalizers immediately. Both API readers expose the scheduled deadline.
func (c *cluster) showPodDeadline(pod *corev1.Pod) {
	if at, ok := c.podDeadlines[pod.UID]; ok {
		pod.DeletionTimestamp = &at
	}
}

func keepConditionTimes(before, after []corev1.PodCondition) {
	for i := range after {
		for _, prior := range before {
			if prior.Type == after[i].Type && prior.Status == after[i].Status {
				after[i].LastTransitionTime = prior.LastTransitionTime
				break
			}
		}
	}
}
