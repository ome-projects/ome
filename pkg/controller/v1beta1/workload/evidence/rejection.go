package evidence

import (
	"errors"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Kubernetes uses these phrases in errors from its quota admission plugin and webhook dispatcher.
const (
	quotaExceededPhrase     = "exceeded quota"
	webhookCallFailedPhrase = "failed calling webhook"
)

// AdmissionUnavailable reports whether an internal error, timeout or service unavailable
// response says the API server could not call an admission webhook.
func AdmissionUnavailable(err error) bool {
	if err == nil {
		return false
	}
	if !apierrors.IsInternalError(err) && !apierrors.IsTimeout(err) && !apierrors.IsServiceUnavailable(err) {
		return false
	}
	return strings.Contains(apiErrorMessage(err), webhookCallFailedPhrase)
}

// ClassifyAPIError identifies why the API server refused a pod write and how long it asked the caller to wait.
func ClassifyAPIError(err error) types.APIRejection {
	if err == nil {
		return types.APIRejection{}
	}
	rejection := types.APIRejection{Message: apiErrorMessage(err)}
	// A terminating namespace can also report a quota error, and a failed webhook call can return HTTP 503.
	switch {
	case apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause):
		rejection.Class, rejection.Reason = types.APIRejectionPermanentEnvironment, types.RejectionReasonNamespaceTerminating
	case apierrors.IsInvalid(err):
		rejection.Class, rejection.Reason = types.APIRejectionPermanentWorkload, types.RejectionReasonInvalidPodSpec
	case quotaExceeded(err, rejection.Message):
		rejection.Class, rejection.Reason = types.APIRejectionCapacityBlocked, types.RejectionReasonQuotaExceeded
	case AdmissionUnavailable(err):
		rejection.Class, rejection.Reason = types.APIRejectionAdmissionUnavailable, types.RejectionReasonAdmissionUnavailable
	case serverThrottledRequest(err):
		rejection.Class, rejection.Reason = types.APIRejectionThrottled, types.RejectionReasonThrottled
		rejection.RetryAfter = serverRetryDelay(err)
	default:
		return types.APIRejection{}
	}
	return rejection
}

// quotaExceeded recognizes a forbidden write whose message names an exceeded quota.
func quotaExceeded(err error, message string) bool {
	return apierrors.IsForbidden(err) && strings.Contains(message, quotaExceededPhrase)
}

// serverThrottledRequest treats too many requests and service unavailability as requests to slow down.
func serverThrottledRequest(err error) bool {
	return apierrors.IsTooManyRequests(err) || apierrors.IsServiceUnavailable(err)
}

// serverRetryDelay returns the positive delay the API server suggested, in seconds.
func serverRetryDelay(err error) time.Duration {
	if seconds, ok := apierrors.SuggestsClientDelay(err); ok && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	return 0
}

// apiErrorMessage returns the apiserver's Status message when the error
// carries one, falling back to the Go error text. Trimmed so the value
// is safe to embed in a status field or an event.
func apiErrorMessage(err error) string {
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		if msg := strings.TrimSpace(status.Status().Message); msg != "" {
			return msg
		}
	}
	return strings.TrimSpace(err.Error())
}
