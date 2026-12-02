package sliceprovision

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"

	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// CheckState is the state the slice provisioning reports on a queued
// workload's admission check. The values are the Kueue check states the
// provisioning may report: it never rejects a workload, because a rejected
// workload is deactivated and stays so until a person re-enables it.
type CheckState string

const (
	// CheckPending holds the workload while its slice is provisioned.
	CheckPending CheckState = "Pending"
	// CheckReady lets the workload start: its slice is ready, or its pods
	// need none.
	CheckReady CheckState = "Ready"
	// CheckRetry has the queue give the workload's quota back and try it
	// again later.
	CheckRetry CheckState = "Retry"
)

// CheckAnswer is the state a slot's slice gives its workload's admission
// check, and the message the check carries to the person reading it.
type CheckAnswer struct {
	State   CheckState
	Message string
}

// AnnotationAfterQuota marks a pod created before its slice: a pod Kueue
// holds until it reserves quota, and whose slice is provisioned only then.
const AnnotationAfterQuota = "ome.io/tpu-slice-after-quota"

// SlotQueue is what the queue says about one slot. AfterQuota holds when a
// live pod of the slot was created before its slice. Reserved holds when the
// slot's Workload holds quota, or when no live pod of the slot is gated:
// an ungated pod waits on its slice whatever the queue does. Declined holds
// when Kueue has tried the slot's Workload and holds no quota for it.
type SlotQueue struct {
	AfterQuota    bool
	Reserved      bool
	ReservedSince time.Time
	Declined      bool
}

// Queue tells the Placer which Instances wait on a Kueue queue that
// lists the slice admission check, and what the queue says about each
// slot.
type Queue interface {
	// Governs reports whether inst's pods are created before their slice.
	Governs(ctx context.Context, input workload.ReconcileInput, plan workload.ComponentPlan, inst workload.InstancePlan) (bool, error)
	// Slot is the queue's state of slot.
	Slot(slot Slot) SlotQueue
}

// afterQuotaGated reports whether pod was created before its slice and is
// still held by a scheduling gate: such a pod holds no slice yet.
func afterQuotaGated(pod *corev1.Pod) bool {
	return pod.Annotations[AnnotationAfterQuota] == "true" && workload.PodAdmissionGated(pod)
}
