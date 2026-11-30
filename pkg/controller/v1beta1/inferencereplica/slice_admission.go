package inferencereplica

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceadmission"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// checkAnswers is what answering a pass's checks asks of the pass's result:
// a requeue when Kueue wrote a Workload after the cache read it, and the
// time until the first provision timeout runs out, zero for none.
type checkAnswers struct {
	requeue  bool
	deadline time.Duration
}

// answerSliceChecks answers the TPU slice admission checks of the pass's
// pods; see answerChecksOf. It answers nothing when the controller answers
// no admission check.
func (p *replicaPass) answerSliceChecks(ctx context.Context) (checkAnswers, error) {
	if p.reconciler.sliceChecks == nil {
		return checkAnswers{}, nil
	}
	pods, err := p.input.CachedPods.Pods(ctx, componentPodLister(p.reconciler.Client, p.ir))
	if err != nil {
		return checkAnswers{}, err
	}
	return p.answerChecksOf(ctx, pods)
}

// sliceAdmissionPass keeps the check names, attempted Workloads and answers for one pass over the pods.
type sliceAdmissionPass struct {
	names    sets.Set[string]
	answered sets.Set[types.UID]
	result   checkAnswers
	failures []error
}

// answerChecksOf visits pods in order to provision their slices or answer their Workload checks.
// A lookup failure ends the pass. Provisioning and answer failures are collected until the last pod.
func (p *replicaPass) answerChecksOf(ctx context.Context, pods []*corev1.Pod) (checkAnswers, error) {
	r := p.reconciler
	checks := sliceAdmissionPass{answered: sets.New[types.UID]()}
	for _, pod := range pods {
		slice := pod.Spec.NodeSelector[r.TPUSliceProvisioning.NodeLabels.Slice]
		if slice == "" || pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) {
			continue
		}
		if awaitsSliceProvisioning(pod) {
			_, err := p.sliceCheckAnswer(ctx, pod, slice)
			checks.recordAnswer(false, 0, err)
			continue
		}
		workload, err := checks.workloadToAnswer(ctx, r, pod)
		if err != nil {
			return checkAnswers{}, err
		}
		if workload != nil {
			checks.recordAnswer(p.answerWorkload(ctx, pod, slice, workload, checks.names))
		}
	}
	return checks.result, errors.Join(checks.failures...)
}

// workloadToAnswer reads the controller's check names for the first gated pod.
// The first pod for each Workload identifier answers the check, even if the write fails.
func (checks *sliceAdmissionPass) workloadToAnswer(requestContext context.Context, reconciler *Reconciler, pod *corev1.Pod) (*kueue.Workload, error) {
	if !workloadtypes.PodAdmissionGated(pod) {
		return nil, nil
	}
	if checks.names == nil {
		names, failure := reconciler.sliceChecks.Names(requestContext)
		if failure != nil {
			return nil, failure
		}
		checks.names = names
	}
	if len(checks.names) == 0 {
		return nil, nil
	}
	workload, found, failure := sliceadmission.ForPod(requestContext, reconciler.Client, pod)
	if failure != nil || !found || checks.answered.Has(workload.UID) {
		return nil, failure
	}
	checks.answered.Insert(workload.UID)
	return workload, nil
}

// recordAnswer keeps each failure in pod order, any conflict and the earliest positive deadline.
func (checks *sliceAdmissionPass) recordAnswer(conflict bool, deadline time.Duration, failure error) {
	if failure != nil {
		checks.failures = append(checks.failures, failure)
	}
	checks.result.requeue = checks.result.requeue || conflict
	checks.result.deadline = workloadtypes.EarliestPositive(checks.result.deadline, deadline)
}

// awaitsSliceProvisioning reports whether pod waits on the pass to provision
// its slice: Kueue holds no such pod back, and no node has taken it yet. A
// bound pod's slice exists, and losing it is the lost-slice recovery's job.
func awaitsSliceProvisioning(pod *corev1.Pod) bool {
	return pod.Annotations[sliceprovision.AnnotationAfterQuota] == "true" &&
		!workloadtypes.PodAdmissionGated(pod) && pod.Spec.NodeName == ""
}

// answerWorkload writes the check answer for wl, decided from its gated pod.
// A slice not ready within the configured provision timeout of the
// reservation answers Retry, which waits the configured retry delay. It
// reports a conflict when Kueue wrote wl after the cache read it, and the
// time until the provision timeout runs out; it drops the answer for a
// Workload that is gone.
func (p *replicaPass) answerWorkload(ctx context.Context, pod *corev1.Pod, slice string, wl *kueue.Workload, ours sets.Set[string]) (bool, time.Duration, error) {
	d, ok := sliceadmission.Decide(wl, ours)
	if !ok {
		return false, 0, nil
	}
	a, write, answerErr := p.decideCheckAnswer(ctx, pod, slice, d)
	if !write {
		return false, 0, answerErr
	}
	cfg := p.reconciler.TPUSliceProvisioning.AdmissionCheck
	a, deadline := provisionDeadline(a, d, cfg.ProvisionTimeoutDuration(), p.input.Now())
	err := sliceadmission.Answer(ctx, p.reconciler.Client, wl, d, a, cfg.RetryDelayDuration(), p.input.Now())
	switch {
	case apierrors.IsConflict(err):
		return true, deadline, answerErr
	case apierrors.IsNotFound(err):
		return false, deadline, answerErr
	}
	return false, deadline, errors.Join(answerErr, err)
}

// decideCheckAnswer returns the answer for the Workload d describes, and
// whether to write it. A Ready check and a Workload waiting for quota are
// left alone, except a Ready check of a pod created before its slice, which
// goes back to Pending once its Workload holds no quota. A Retry is left
// for Kueue, which resets it to Pending when it evicts the Workload. An
// answer that comes with an error, such as a refused slice create, is still
// written, so the provision timeout applies to it.
func (p *replicaPass) decideCheckAnswer(ctx context.Context, pod *corev1.Pod, slice string, d sliceadmission.Decision) (sliceprovision.CheckAnswer, bool, error) {
	afterQuota := pod.Annotations[sliceprovision.AnnotationAfterQuota] == "true"
	switch {
	case !d.Reserved && afterQuota && d.State == kueue.CheckStateReady:
		return sliceprovision.CheckAnswer{State: sliceprovision.CheckPending, Message: fmt.Sprintf("TPU slice %s is provisioned once Kueue reserves quota", slice)}, true, nil
	case !d.Reserved || d.State == kueue.CheckStateReady || d.State == kueue.CheckStateRetry:
		return sliceprovision.CheckAnswer{}, false, nil
	}
	a, err := p.sliceCheckAnswer(ctx, pod, slice)
	return a, a.State != "", err
}

// provisionDeadline holds a Pending answer to timeout, measured from the
// quota reservation d records: past it the answer becomes Retry, so Kueue
// hands the quota back, and within it the time left is returned so the
// pass runs again then. A zero timeout never times a reservation out.
func provisionDeadline(a sliceprovision.CheckAnswer, d sliceadmission.Decision, timeout time.Duration, now time.Time) (sliceprovision.CheckAnswer, time.Duration) {
	if a.State != sliceprovision.CheckPending || timeout <= 0 || d.ReservedSince.IsZero() {
		return a, 0
	}
	left := timeout - now.Sub(d.ReservedSince)
	if left > 0 {
		return a, left
	}
	return sliceprovision.CheckAnswer{
		State:   sliceprovision.CheckRetry,
		Message: fmt.Sprintf("TPU slice was not ready within %s of the quota reservation: %s", timeout, a.Message),
	}, 0
}

// sliceCheckAnswer is the check state of a gated pod confined to slice. A
// pod on its slot's slice, in a pass that places pods on slices, gets its
// slice's state. Any other pod runs on a slice OME does not provision for
// it, such as one its template selects, so nothing in OME holds it back.
func (p *replicaPass) sliceCheckAnswer(ctx context.Context, pod *corev1.Pod, slice string) (sliceprovision.CheckAnswer, error) {
	if p.slices != nil && p.slices.placer != nil {
		if inst, ordinal, ok := p.sliceSlotOf(pod, slice); ok {
			return p.slices.placer.Answer(ctx, p.input, inst, ordinal)
		}
	}
	return sliceprovision.CheckAnswer{
		State:   sliceprovision.CheckReady,
		Message: fmt.Sprintf("OME does not provision the pod's slice %s", slice),
	}, nil
}

// sliceSlotOf returns the Instance and ordinal of a pod confined to slice,
// when the Instance is one the engine may create pods for and slice is the
// name of its slot's slice.
func (p *replicaPass) sliceSlotOf(pod *corev1.Pod, slice string) (workloadtypes.InstancePlan, int32, bool) {
	idx, ok := query.InstanceIdxFromLabels(pod)
	if !ok {
		return workloadtypes.InstancePlan{}, 0, false
	}
	ordinal, ok := query.PodOrdinalFromLabels(pod)
	if !ok {
		return workloadtypes.InstancePlan{}, 0, false
	}
	inst, ok := sliceprovision.LiveInstance(p.input, p.plan, idx)
	if !ok || p.slices.p.Name(sliceprovision.SlotFor(inst, ordinal)) != slice {
		return workloadtypes.InstancePlan{}, 0, false
	}
	return inst, ordinal, true
}

// workloadToIR maps a Kueue Workload to the InferenceReplicas that control
// the pods owning it, read from the cache: one for a single pod, one for a
// pod group, none for a Workload of a Job or of pods no replica controls.
func (r *Reconciler) workloadToIR(ctx context.Context, obj client.Object) []reconcile.Request {
	seen := sets.New[types.NamespacedName]()
	var requests []reconcile.Request
	for _, ref := range obj.GetOwnerReferences() {
		if ref.Kind != "Pod" || ref.APIVersion != corev1.SchemeGroupVersion.String() {
			continue
		}
		pod := &corev1.Pod{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: obj.GetNamespace(), Name: ref.Name}, pod); err != nil || pod.UID != ref.UID {
			continue
		}
		owner := metav1.GetControllerOf(pod)
		if owner == nil || schema.FromAPIVersionAndKind(owner.APIVersion, owner.Kind).GroupKind() != irGVK.GroupKind() {
			continue
		}
		key := types.NamespacedName{Namespace: pod.Namespace, Name: owner.Name}
		if seen.Has(key) {
			continue
		}
		seen.Insert(key)
		requests = append(requests, reconcile.Request{NamespacedName: key})
	}
	return requests
}

// workloadAdmissionPredicate passes a new Workload and the updates that move
// its quota reservation or its admission check states: the changes after
// which the pass may have a check to answer.
func workloadAdmissionPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			older, ok := e.ObjectOld.(*kueue.Workload)
			if !ok {
				return false
			}
			newer, ok := e.ObjectNew.(*kueue.Workload)
			if !ok {
				return false
			}
			reserved := func(wl *kueue.Workload) bool {
				return apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadQuotaReserved)
			}
			return reserved(older) != reserved(newer) ||
				!equality.Semantic.DeepEqual(older.Status.AdmissionChecks, newer.Status.AdmissionChecks)
		},
	}
}

// setupSliceAdmission prepares the controller to answer TPU slice admission
// checks when one is configured and the Workload CRD is installed. It
// reports whether to watch Workloads.
func (r *Reconciler) setupSliceAdmission(ctx context.Context, indexer client.FieldIndexer, reader client.Reader, workloadFound bool) (bool, error) {
	if r.TPUSliceProvisioning == nil || r.TPUSliceProvisioning.AdmissionCheck == nil {
		return false, nil
	}
	if !workloadFound {
		r.Log.Info("The InferenceReplica controller won't answer TPU slice admission checks because the " +
			kueue.SchemeGroupVersion.String() + " Workload CRD is not available; it does once the CRD is installed and the manager restarts.")
		return false, nil
	}
	if err := sliceadmission.IndexWorkloadOwnerPods(ctx, indexer); err != nil {
		return false, fmt.Errorf("inferencereplica: register the Workload owner pod index: %w", err)
	}
	r.sliceChecks = &sliceadmission.Checks{ControllerName: r.TPUSliceProvisioning.AdmissionCheck.ControllerName, Reader: reader}
	return true, nil
}
