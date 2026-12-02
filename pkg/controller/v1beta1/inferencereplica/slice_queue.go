package inferencereplica

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceadmission"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// sliceQueue is one pass's view of the Kueue queue an InferenceReplica's
// pods wait on: which Instances have their pods created before their
// slices, and what the queue says about each slot. It reads the slots once,
// from the pods the pass found at its start.
type sliceQueue struct {
	reader client.Reader
	checks sliceadmission.Checks
	ir     *v1beta1.InferenceReplica
	// governs memoizes, by LocalQueue name, whether the queue's
	// ClusterQueue lists one of OME's checks.
	governs map[string]bool
	// slots is the queue's state of each slot, by its slice's name.
	slots map[string]sliceprovision.SlotQueue
	p     *sliceprovision.Provisioner
}

var _ sliceprovision.Queue = (*sliceQueue)(nil)

// newSliceQueue reads the queue state of every slot pods are confined to.
func (r *Reconciler) newSliceQueue(ctx context.Context, ir *v1beta1.InferenceReplica, p *sliceprovision.Provisioner, pods []*corev1.Pod) (*sliceQueue, error) {
	q := &sliceQueue{reader: r.Client, checks: *r.sliceChecks, ir: ir, governs: map[string]bool{}, slots: map[string]sliceprovision.SlotQueue{}, p: p}
	gated := map[string]bool{}
	for _, pod := range pods {
		slice := pod.Spec.NodeSelector[r.TPUSliceProvisioning.NodeLabels.Slice]
		if slice == "" || pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) {
			continue
		}
		s := q.slots[slice]
		s.AfterQuota = s.AfterQuota || pod.Annotations[sliceprovision.AnnotationAfterQuota] == "true"
		gated[slice] = gated[slice] || workloadtypes.PodAdmissionGated(pod)
		if !s.Reserved {
			quota, err := r.podQuota(ctx, pod)
			if err != nil {
				return nil, err
			}
			s.Reserved, s.ReservedSince = quota.Reserved, quota.Since
			s.Declined = s.Declined || quota.Declined
		}
		q.slots[slice] = s
	}
	for slice, s := range q.slots {
		if !gated[slice] {
			s.Reserved = true
			q.slots[slice] = s
		}
	}
	return q, nil
}

// podQuota reads Kueue's decision about the quota of pod's Workload. A pod
// with no Workload yet has none.
func (r *Reconciler) podQuota(ctx context.Context, pod *corev1.Pod) (sliceadmission.Quota, error) {
	wl, found, err := sliceadmission.ForPod(ctx, r.Client, pod)
	if err != nil || !found {
		return sliceadmission.Quota{}, err
	}
	return sliceadmission.QuotaOf(wl), nil
}

// Governs reports whether inst's pods are created before their slice: the
// pods carry a Kueue queue label, the queue's ClusterQueue lists one of
// OME's checks, and Kueue admits the Instance whole. A gang is admitted
// whole only in a Kueue pod group, and a group Kueue has already admitted
// takes a replacement pod at once, so its slice is created before the pod.
func (q *sliceQueue) Governs(ctx context.Context, input workloadtypes.ReconcileInput, plan workloadtypes.ComponentPlan, inst workloadtypes.InstancePlan) (bool, error) {
	queue := podTemplateLabels(q.ir)[constants.KueueQueueLabelKey]
	if queue == "" || (inst.TotalPods() > 1 && !plan.KueuePodGroups) {
		return false, nil
	}
	governs, ok := q.governs[queue]
	if !ok {
		var err error
		if governs, err = q.checks.Governs(ctx, q.ir.Namespace, queue); err != nil {
			return false, err
		}
		q.governs[queue] = governs
	}
	if !governs || inst.TotalPods() == 1 {
		return governs, nil
	}
	group := &kueue.Workload{}
	key := client.ObjectKey{Namespace: q.ir.Namespace, Name: query.KueuePodGroupName(input.Key.OwnerName, plan.Component, inst.Index, inst.Incarnation)}
	switch err := q.reader.Get(ctx, key, group); {
	case apierrors.IsNotFound(err):
		return true, nil
	case err != nil:
		return false, fmt.Errorf("read the pod group Workload %s: %w", key, err)
	}
	return !admittedGroup(group), nil
}

// admittedGroup reports whether Kueue admitted group and still runs it.
// Kueue keeps Admitted true while it evicts a group and stops its pods, and
// while a finished or deleted group lingers; a pod recreated then waits for
// quota again.
func admittedGroup(group *kueue.Workload) bool {
	c := group.Status.Conditions
	return group.DeletionTimestamp == nil &&
		apimeta.IsStatusConditionTrue(c, kueue.WorkloadAdmitted) &&
		!apimeta.IsStatusConditionTrue(c, kueue.WorkloadEvicted) &&
		!apimeta.IsStatusConditionTrue(c, kueue.WorkloadFinished)
}

// Slot is the queue's state of slot.
func (q *sliceQueue) Slot(slot sliceprovision.Slot) sliceprovision.SlotQueue {
	return q.slots[q.p.Name(slot)]
}

// podTemplateLabels returns the labels of ir's own default or leader pod
// template.
func podTemplateLabels(ir *v1beta1.InferenceReplica) map[string]string {
	for i := range ir.Spec.Runners {
		runner := &ir.Spec.Runners[i]
		if runner.Name == v1beta1.RunnerNameDefault || runner.Name == v1beta1.RunnerNameLeader {
			return runner.Template.Labels
		}
	}
	return nil
}
