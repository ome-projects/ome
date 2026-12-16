package engine

// Dispatch reasons: why the dispatcher withheld a move, and what a journal
// entry's request came to. The recommendations command projects each one.
const (
	// Reasons a lane, or every move after the one in hand, waits for a later pass.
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
	reasonDomainJournalFull          = "DomainJournalFull"
	reasonDispatchRecordsFull        = "DispatchRecordsFull"
	reasonMultipleUnresolvedRequests = "MultipleUnresolvedRequests"
	reasonUnresolvedRequest          = "UnresolvedRequest"
	reasonFailureBackoff             = "FailureBackoff"
	reasonSerialDispatchLimit        = "SerialDispatchLimit"
	reasonDispatchDeadline           = "DispatchDeadline"
	reasonEvacuationWaiting          = "EvacuationWaiting"

	// Reasons a preflight withholds a move.
	reasonInvalidRequest          = "InvalidRequest"
	reasonPolicyNoLongerEligible  = "PolicyNoLongerEligible"
	reasonPolicyReplayUnavailable = "PolicyReplayUnavailable"
	reasonSnapshotUnavailable     = "SnapshotUnavailable"
	reasonSourceUnsupported       = "SourceUnsupported"
	reasonPendingPodGroup         = "PendingPodGroup"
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
	reasonBeneficiaryGone         = "BeneficiaryGone"
	reasonBeneficiaryInvalid      = "BeneficiaryInvalid"
	reasonBeneficiaryUnavailable  = "BeneficiaryUnavailable"

	// Reasons a journal entry gives for its request's state.
	reasonSubmissionPrepared         = "SubmissionPrepared"
	reasonRequestSubmitted           = "RequestSubmitted"
	reasonSubmissionUncertain        = "SubmissionUncertain"
	reasonSubmissionJournalUncertain = "SubmissionJournalUncertain"
	reasonSubmissionAbandoned        = "SubmissionAbandoned"
	reasonEntryChanged               = "EntryChanged"
	reasonRequestAnnotationObserved  = "RequestAnnotationObserved"
	reasonRequestPayloadChanged      = "RequestPayloadChanged"
	reasonUUIDStatusObserved         = "UUIDStatusObserved"
	reasonTerminalStatusObserved     = "TerminalStatusObserved"
	reasonMigrationStatusInvalid     = "MigrationStatusInvalid"
	reasonAcknowledgementTimeout     = "AcknowledgementTimeout"
	reasonConsumerDeadlineExceeded   = "ConsumerDeadlineExceeded"
	reasonAcknowledgedStatusMissing  = "AcknowledgedStatusMissing"

	// reasonRequestNotAcknowledged ends a request seen written that no
	// migration status acknowledged in the acknowledgement timeout, once
	// reads show it absent. Until then it is stalled as
	// reasonAcknowledgementTimeout.
	reasonRequestNotAcknowledged = "RequestNotAcknowledged"
	// reasonRequestRefused ends a request whose write the API server's
	// admission refused: nothing was stored.
	reasonRequestRefused = "RequestRefused"
	// reasonRequestOwnerGone ends an acknowledged request whose owner and
	// replica are both gone: nothing can run it, and its outcome is unknown.
	reasonRequestOwnerGone = "RequestOwnerGone"
	// reasonMigrationOutcomeUnknown ends an acknowledged request whose status
	// is gone after its deadline, by which the consumer ends every migration.
	reasonMigrationOutcomeUnknown = "MigrationOutcomeUnknown"
	// reasonPlacementTimeout is the failure the consumer gives a migration
	// whose replacement was not bound to nodes within the request's placement
	// timeout.
	reasonPlacementTimeout = "PlacementTimeout"
)
