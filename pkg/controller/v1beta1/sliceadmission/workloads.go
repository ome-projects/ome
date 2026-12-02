package sliceadmission

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// WorkloadOwnerPodUIDIndex is the cache field index of Kueue Workloads by
// the UIDs of the pods that own them: one pod for a single-pod Workload,
// every pod of the group for a pod group's. The name is an internal cache
// identifier, not a Kubernetes field.
const WorkloadOwnerPodUIDIndex = "ome.io/kueue-workload-owner-pod-uid"

// IndexWorkloadOwnerPods registers WorkloadOwnerPodUIDIndex.
func IndexWorkloadOwnerPods(ctx context.Context, indexer client.FieldIndexer) error {
	return indexer.IndexField(ctx, &kueue.Workload{}, WorkloadOwnerPodUIDIndex, ownerPodUIDs)
}

// ownerPodUIDs returns the UIDs of the pods among obj's owners.
func ownerPodUIDs(obj client.Object) []string {
	var uids []string
	for _, ref := range obj.GetOwnerReferences() {
		if ref.Kind == "Pod" && ref.APIVersion == corev1.SchemeGroupVersion.String() {
			uids = append(uids, string(ref.UID))
		}
	}
	return uids
}

// ForPod returns the Workload Kueue admits pod through: the one pod owns
// that is neither finished nor being deleted. r must carry
// WorkloadOwnerPodUIDIndex.
func ForPod(ctx context.Context, r client.Reader, pod *corev1.Pod) (*kueue.Workload, bool, error) {
	list := &kueue.WorkloadList{}
	if err := r.List(ctx, list, client.InNamespace(pod.Namespace), client.MatchingFields{WorkloadOwnerPodUIDIndex: string(pod.UID)}); err != nil {
		return nil, false, fmt.Errorf("list the workloads of pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	for i := range list.Items {
		wl := &list.Items[i]
		if wl.DeletionTimestamp != nil || apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadFinished) {
			continue
		}
		return wl, true, nil
	}
	return nil, false, nil
}

// Decision is what a Workload says about the admission check this
// controller answers on it: whether Kueue has reserved its quota and since
// when, and the check's name, state and message.
type Decision struct {
	Reserved      bool
	ReservedSince time.Time
	Check         string
	State         kueue.CheckState
	Message       string
}

// Quota is what Kueue has decided about a Workload's quota.
type Quota struct {
	// Reserved holds while Kueue holds quota for the Workload and is not
	// evicting it; Since is when it reserved the quota.
	Reserved bool
	Since    time.Time
	// Declined holds once Kueue has tried the Workload and holds no quota
	// for it: a scheduling attempt found none, or Kueue is evicting it.
	Declined bool
}

// QuotaOf reads Kueue's decision about wl's quota.
func QuotaOf(wl *kueue.Workload) Quota {
	c := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadQuotaReserved)
	switch {
	case c == nil:
		return Quota{}
	case c.Status != metav1.ConditionTrue:
		return Quota{Declined: true}
	case apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadEvicted):
		return Quota{Declined: true}
	}
	return Quota{Reserved: true, Since: c.LastTransitionTime.Time}
}

// Decide reads the first check on wl whose name is in ours. It returns false
// when wl lists none of them. Reserved and ReservedSince follow QuotaOf.
func Decide(wl *kueue.Workload, ours sets.Set[string]) (Decision, bool) {
	for _, s := range wl.Status.AdmissionChecks {
		if !ours.Has(string(s.Name)) {
			continue
		}
		q := QuotaOf(wl)
		return Decision{Reserved: q.Reserved, ReservedSince: q.Since, Check: string(s.Name), State: s.State, Message: s.Message}, true
	}
	return Decision{}, false
}
