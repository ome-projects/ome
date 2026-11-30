package types

// WaitingReasonReadinessWindow means the replacement must stay Ready for minReadySeconds before the old pods can drain.
// The attempt keeps its original deadline during this wait.
const WaitingReasonReadinessWindow = "ReadinessWindow"

// OperationReadinessWindow reports whether an operation is reporting that
// its replacement holds Ready for the readiness window.
func OperationReadinessWindow(op *InstanceOperation) bool {
	return op != nil && op.Waiting == WaitingReasonReadinessWindow
}
