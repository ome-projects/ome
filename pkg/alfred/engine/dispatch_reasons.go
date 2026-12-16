package engine

// Dispatch reasons: why the dispatcher withheld a move, and what a journal
// entry's request came to. The recommendations command projects each one.
const (
	// Reasons the pass's moves, or every move after the one in hand, wait for a later pass.
	reasonExecutionDisabled          = "ExecutionDisabled"
	reasonGuardUnavailable           = "GuardUnavailable"
	reasonInvalidDispatchOptions     = "InvalidDispatchOptions"
	reasonInvalidCooldown            = "InvalidCooldown"
	reasonConfigurationChanged       = "ConfigurationChanged"
	reasonNotAdmitted                = "NotAdmitted"
	reasonObservationUnavailable     = "ObservationUnavailable"
	reasonObservationStale           = "ObservationStale"
	reasonMaintenanceCordonFailed    = "MaintenanceCordonFailed"
	reasonJournalUnavailable         = "JournalUnavailable"
	reasonJournalPayloadInvalid      = "JournalPayloadInvalid"
	reasonMultipleUnresolvedRequests = "MultipleUnresolvedRequests"
	reasonUnresolvedRequest          = "UnresolvedRequest"
	reasonFailureBackoff             = "FailureBackoff"
	reasonSerialDispatchLimit        = "SerialDispatchLimit"
	reasonDispatchDeadline           = "DispatchDeadline"

	// Reasons a preflight withholds a move.
	reasonInvalidRequest          = "InvalidRequest"
	reasonPolicyNoLongerEligible  = "PolicyNoLongerEligible"
	reasonPolicyReplayUnavailable = "PolicyReplayUnavailable"
	reasonSnapshotUnavailable     = "SnapshotUnavailable"
	reasonSourceUnsupported       = "SourceUnsupported"
	reasonSourceChanged           = "SourceChanged"
	reasonSimulationUnavailable   = "SimulationUnavailable"
	reasonSimulationNotFeasible   = "SimulationNotFeasible"
	reasonSimulationStale         = "SimulationStale"
	reasonSchedulingStateChanged  = "SchedulingStateChanged"
	reasonSafetyStateChanged      = "SafetyStateChanged"
	reasonPredictedTargetUnsafe   = "PredictedTargetUnsafe"
	reasonTargetCooldown          = "TargetCooldown"
	reasonOwnerUnavailable        = "OwnerUnavailable"
	reasonOwnerChanged            = "OwnerChanged"
	reasonReplicaUnavailable      = "ReplicaUnavailable"
	reasonReplicaIdentityChanged  = "ReplicaIdentityChanged"

	// Reasons a journal entry gives for its request's state.
	reasonSubmissionPrepared         = "SubmissionPrepared"
	reasonRequestSubmitted           = "RequestSubmitted"
	reasonSubmissionUncertain        = "SubmissionUncertain"
	reasonSubmissionJournalUncertain = "SubmissionJournalUncertain"
	reasonRequestAnnotationObserved  = "RequestAnnotationObserved"
	reasonRequestPayloadChanged      = "RequestPayloadChanged"
	reasonUUIDStatusObserved         = "UUIDStatusObserved"
	reasonTerminalStatusObserved     = "TerminalStatusObserved"
	reasonMigrationStatusInvalid     = "MigrationStatusInvalid"
	reasonAcknowledgementTimeout     = "AcknowledgementTimeout"
	reasonConsumerDeadlineExceeded   = "ConsumerDeadlineExceeded"
	reasonAcknowledgedStatusMissing  = "AcknowledgedStatusMissing"
)
