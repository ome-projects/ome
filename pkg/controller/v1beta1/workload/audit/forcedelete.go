package audit

// ReasonForceDelete identifies a forced pod deletion or a warning about a finalizer that blocks deletion.
// OME writes a completed entry for the pod UID. Migration and automatic recovery skip these entries.
const ReasonForceDelete = "ForceDelete"

// OutcomeForceDeleteUnreachable is the Outcome stamped when the
// force-delete policy removed a pod (grace 0, UID-preconditioned) whose
// node could not finish it: a Terminating pod past its deletion deadline
// plus the overdue slack, one still inside its grace period on a node
// whose kubelet had stopped reporting for the threshold when the policy
// skips the grace period there, or an unreported pod holding a name a
// rebuild needs. It records that the controller deleted an API object
// whose containers it never saw stop.
const OutcomeForceDeleteUnreachable = "force-delete-unreachable"

// OutcomeForceDeleteFinalizerReport is the Outcome stamped on the
// report-only row for a pod that is overdue but held by another
// controller's finalizers. The row is the dedup key, by pod UID: the
// Warning event is emitted once, and this persisted row suppresses
// repeats across passes and controller restarts.
const OutcomeForceDeleteFinalizerReport = "finalizer-report"
