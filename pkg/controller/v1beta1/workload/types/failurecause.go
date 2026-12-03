package types

// failureReasons gives each named failure reason its cause and whether the
// kubelet retries it on the same pod. The spellings come from the pod and
// API protocols and are fixed on every cluster. A workload cause travels
// with the pod template, so no other node would do better. An environment
// cause says the cluster refused to run the attempt, so it never charges
// the revision. Any other reason is unattributed: a failed attempt that
// counts like any other when a retry policy is set.
//
// Four reasons stay out of the table because they could blame either side.
// A container that fails to start may be broken itself or face broken
// hardware, so the failure moves the pod before blaming the revision. A
// container that keeps exiting exits on any node, so the rebuild stays
// where it ran. A pod that runs every container yet never reports ready may
// still become ready.

// FailureCause is what a failed attempt's evidence says about who is at
// fault, and so how the failure reaches the target revision's retry block.
type FailureCause int

const (
	// CauseUnattributed: the reason alone does not blame the pod template
	// — a crash loop, a start rejection, readiness never reached, a bare
	// deadline. It is a failed attempt at the revision and counts like any
	// other when a retry policy is set; with no policy it stays unrecorded.
	CauseUnattributed FailureCause = iota
	// CauseWorkload: the failure travels with the pod template, so no node
	// would do better. It counts on the retry block, and with no policy
	// configured it holds the revision at once.
	CauseWorkload
	// CauseEnvironment: the cluster refused to run the attempt. It says
	// nothing about the revision and is never counted.
	CauseEnvironment
)

// classifiedReason is one row of failureReasons: the cause a failure with
// this reason charges, and whether the kubelet keeps retrying it on the
// same pod.
type classifiedReason struct {
	cause          FailureCause
	retriesInPlace bool
}

var failureReasons = map[string]classifiedReason{
	// The kubelet keeps pulling the same image reference on the same pod.
	"ImagePullBackOff": {cause: CauseWorkload, retriesInPlace: true},
	// The kubelet keeps retrying the failed pull on the same pod.
	"ErrImagePull": {cause: CauseWorkload, retriesInPlace: true},
	// The pod exists, so the kubelet keeps it and reports the bad
	// reference on it.
	"InvalidImageName": {cause: CauseWorkload, retriesInPlace: true},
	// The pod exists, so the kubelet keeps it while the config stays broken.
	"CreateContainerConfigError": {cause: CauseWorkload, retriesInPlace: true},
	// The apiserver made no pod, so nothing retries it in place.
	RejectionReasonInvalidPodSpec: {cause: CauseWorkload, retriesInPlace: false},
	// No pod runs, so nothing retries in place.
	WaitingReasonUnschedulable: {cause: CauseEnvironment, retriesInPlace: false},
	// The gang name belongs to another controller, so no pod retries it.
	PodGroupOwnershipConflictReason: {cause: CauseEnvironment, retriesInPlace: false},
	// The write never reached admission, so no pod retries it.
	RejectionReasonAdmissionUnavailable: {cause: CauseEnvironment, retriesInPlace: false},
}

// IsWorkloadCausedReason reports whether reason blames the pod template.
func IsWorkloadCausedReason(reason string) bool {
	return FailureCauseOf(reason) == CauseWorkload
}

// IsEnvironmentCausedReason reports whether reason blames the cluster.
func IsEnvironmentCausedReason(reason string) bool {
	return FailureCauseOf(reason) == CauseEnvironment
}

// KubeletRetriesInPlace reports whether the kubelet keeps retrying reason
// on the pod it was seen on.
func KubeletRetriesInPlace(reason string) bool {
	row, ok := failureReasons[reason]
	return ok && row.retriesInPlace
}

// RepairWaitsOnWorkload reports whether the row is a Restart stopped at
// Failed on a cause the kubelet retries in place (KubeletRetriesInPlace).
// A fresh pod set would stop on such a cause identically, so the retry
// schedule owes it no new attempt: the row stays Failed with its reason
// until the configuration or image is fixed, and resumes on its own once
// the kubelet starts the pod. A repair whose rebuild create the apiserver
// refused is not held this way: no pod exists to retry, so the repair's
// own schedule retries the create.
func RepairWaitsOnWorkload(s *InstanceStatus) bool {
	return s != nil && s.Phase == InstancePhaseFailed &&
		s.Operation != nil && s.Operation.Type == InstanceOperationRestart &&
		s.LastFailure != nil && KubeletRetriesInPlace(s.LastFailure.Reason)
}

// FailureCauseOf classifies a recorded failure reason: a kubelet waiting
// reason, or the reason an escalator stamped on the last failure.
func FailureCauseOf(reason string) FailureCause {
	if row, ok := failureReasons[reason]; ok {
		return row.cause
	}
	return CauseUnattributed
}
