package evidence

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// podGR / podGK name the resource the create paths address, so the
// fixture errors carry the same qualification the apiserver stamps.
var (
	podGR = schema.GroupResource{Resource: "pods"}
	podGK = schema.GroupKind{Kind: "Pod"}
)

// namespaceTerminatingError reproduces the apiserver's namespace-lifecycle
// admission rejection: a Forbidden carrying the NamespaceTerminating cause.
func namespaceTerminatingError() error {
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    403,
		Reason:  metav1.StatusReasonForbidden,
		Message: `pods "engine-0-default-0" is forbidden: unable to create new content in namespace prod because it is being terminated`,
		Details: &metav1.StatusDetails{
			Group: "", Kind: "pods", Name: "engine-0-default-0",
			Causes: []metav1.StatusCause{{
				Type:    corev1.NamespaceTerminatingCause,
				Message: "namespace prod is being terminated",
			}},
		},
	}}
}

// quotaError reproduces the ResourceQuota admission rejection: a Forbidden
// whose message names the exceeded quota.
func quotaError() error {
	return apierrors.NewForbidden(podGR, "engine-0-default-0", errors.New(
		"exceeded quota: team-quota, requested: requests.nvidia.com/gpu=8, used: requests.nvidia.com/gpu=56, limited: requests.nvidia.com/gpu=64"))
}

func TestClassifyAPIError(t *testing.T) {
	for _, tc := range []struct {
		name           string
		err            error
		wantClass      types.APIRejectionClass
		wantReason     string
		wantRetryAfter time.Duration
		wantInMessage  string
	}{
		{
			name:          "invalid pod spec is permanent and workload-caused",
			err:           apierrors.NewInvalid(podGK, "engine-0-default-0", field.ErrorList{field.Required(field.NewPath("spec", "containers"), "at least one container is required")}),
			wantClass:     types.APIRejectionPermanentWorkload,
			wantReason:    types.RejectionReasonInvalidPodSpec,
			wantInMessage: "spec.containers",
		},
		{
			name:          "namespace terminating is permanent and environment-caused",
			err:           namespaceTerminatingError(),
			wantClass:     types.APIRejectionPermanentEnvironment,
			wantReason:    types.RejectionReasonNamespaceTerminating,
			wantInMessage: "being terminated",
		},
		{
			name:          "quota rejection is capacity-blocked",
			err:           quotaError(),
			wantClass:     types.APIRejectionCapacityBlocked,
			wantReason:    types.RejectionReasonQuotaExceeded,
			wantInMessage: "exceeded quota",
		},
		{
			name:           "too many requests is throttled with the server delay",
			err:            apierrors.NewTooManyRequests("client rate limited", 7),
			wantClass:      types.APIRejectionThrottled,
			wantReason:     types.RejectionReasonThrottled,
			wantRetryAfter: 7 * time.Second,
		},
		{
			name:       "service unavailable is throttled",
			err:        apierrors.NewServiceUnavailable("apiserver is overloaded"),
			wantClass:  types.APIRejectionThrottled,
			wantReason: types.RejectionReasonThrottled,
		},
		{
			name:      "conflict stays transient",
			err:       apierrors.NewConflict(podGR, "engine-0-default-0", errors.New("object was modified")),
			wantClass: types.APIRejectionTransient,
		},
		{
			name:      "already exists stays transient",
			err:       apierrors.NewAlreadyExists(podGR, "engine-0-default-0"),
			wantClass: types.APIRejectionTransient,
		},
		{
			name:      "not found stays transient",
			err:       apierrors.NewNotFound(podGR, "engine-0-default-0"),
			wantClass: types.APIRejectionTransient,
		},
		{
			name:      "plain forbidden without a quota message stays transient",
			err:       apierrors.NewForbidden(podGR, "engine-0-default-0", errors.New("user cannot create pods")),
			wantClass: types.APIRejectionTransient,
		},
		{
			name:      "unknown error stays transient",
			err:       errors.New("dial tcp: connection refused"),
			wantClass: types.APIRejectionTransient,
		},
		{
			name:      "nil error stays transient",
			err:       nil,
			wantClass: types.APIRejectionTransient,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyAPIError(tc.err)
			if got.Class != tc.wantClass {
				t.Fatalf("Class: got %v want %v", got.Class, tc.wantClass)
			}
			if got.Reason != tc.wantReason {
				t.Errorf("Reason: got %q want %q", got.Reason, tc.wantReason)
			}
			if got.RetryAfter != tc.wantRetryAfter {
				t.Errorf("RetryAfter: got %v want %v", got.RetryAfter, tc.wantRetryAfter)
			}
			if tc.wantInMessage != "" && !strings.Contains(got.Message, tc.wantInMessage) {
				t.Errorf("Message: got %q want it to contain %q", got.Message, tc.wantInMessage)
			}
		})
	}
}

// TestClassifyAPIError_WrappedError: the create paths wrap the apiserver
// error before it reaches the classifier, so classification must unwrap.
func TestClassifyAPIError_WrappedError(t *testing.T) {
	wrapped := errors.Join(errors.New("create pod engine-0-default-0"), quotaError())
	if got := ClassifyAPIError(wrapped); got.Class != types.APIRejectionCapacityBlocked {
		t.Errorf("wrapped quota rejection: got %v want CapacityBlocked", got.Class)
	}
}

// webhookUnreachableMessage is the apiserver's own wording when it fails
// closed on an admission webhook it could not call: the dispatcher's
// fixed phrase, the webhook's name and the transport error underneath.
const webhookUnreachableMessage = `failed calling webhook "pod-mutator.example.com": failed to call webhook: Post "https://ome-webhook.example.svc:443/mutate-pods?timeout=10s": dial tcp 10.0.0.1:443: connect: connection refused`

// TestAdmissionUnavailable: the classifier separates the apiserver being
// unable to consult admission from every answer admission itself gave.
// Only an InternalError, Timeout or ServiceUnavailable whose message
// carries the dispatcher's phrase qualifies; the same codes without it,
// and every policy answer (Invalid, Forbidden), do not.
func TestAdmissionUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{name: "internal error naming the webhook", err: apierrors.NewInternalError(errors.New(webhookUnreachableMessage)), want: true},
		{name: "timeout naming the webhook", err: apierrors.NewTimeoutError(webhookUnreachableMessage, 0), want: true},
		{name: "service unavailable naming the webhook", err: apierrors.NewServiceUnavailable(webhookUnreachableMessage), want: true},
		{name: "wrapped by the create path", err: errors.Join(errors.New("create pod engine-0-default-0"), apierrors.NewInternalError(errors.New(webhookUnreachableMessage))), want: true},
		{name: "internal error naming no webhook", err: apierrors.NewInternalError(errors.New("etcdserver: request timed out")), want: false},
		{name: "bare request timeout", err: apierrors.NewTimeoutError("request did not complete within requested timeout", 0), want: false},
		{name: "service unavailable with no webhook", err: apierrors.NewServiceUnavailable("apiserver is overloaded"), want: false},
		{name: "invalid pod spec", err: apierrors.NewInvalid(podGK, "engine-0-default-0", field.ErrorList{field.Required(field.NewPath("spec", "containers"), "required")}), want: false},
		{name: "quota refusal", err: quotaError(), want: false},
		{name: "conflict", err: apierrors.NewConflict(podGR, "engine-0-default-0", errors.New("object was modified")), want: false},
		{name: "plain transport error", err: errors.New("dial tcp: connection refused"), want: false},
		{name: "nil", err: nil, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := AdmissionUnavailable(tc.err); got != tc.want {
				t.Errorf("AdmissionUnavailable: got %v want %v", got, tc.want)
			}
		})
	}
}

// TestClassifyAPIError_AdmissionUnavailable: an unreachable admission
// webhook is a wait with the apiserver's words attached, whatever code
// the apiserver chose to carry it on, and it outranks the throttled
// reading of a 503. An Invalid rejection keeps its own class.
func TestClassifyAPIError_AdmissionUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name       string
		err        error
		wantClass  types.APIRejectionClass
		wantReason string
	}{
		{name: "internal error naming the webhook", err: apierrors.NewInternalError(errors.New(webhookUnreachableMessage)), wantClass: types.APIRejectionAdmissionUnavailable, wantReason: types.RejectionReasonAdmissionUnavailable},
		{name: "timeout naming the webhook", err: apierrors.NewTimeoutError(webhookUnreachableMessage, 0), wantClass: types.APIRejectionAdmissionUnavailable, wantReason: types.RejectionReasonAdmissionUnavailable},
		{name: "service unavailable naming the webhook is not throttling", err: apierrors.NewServiceUnavailable(webhookUnreachableMessage), wantClass: types.APIRejectionAdmissionUnavailable, wantReason: types.RejectionReasonAdmissionUnavailable},
		{name: "internal error naming no webhook stays transient", err: apierrors.NewInternalError(errors.New("etcdserver: request timed out")), wantClass: types.APIRejectionTransient},
		{name: "bare request timeout stays transient", err: apierrors.NewTimeoutError("request did not complete within requested timeout", 0), wantClass: types.APIRejectionTransient},
		{name: "invalid pod spec keeps its own class", err: apierrors.NewInvalid(podGK, "engine-0-default-0", field.ErrorList{field.Required(field.NewPath("spec", "containers"), "required")}), wantClass: types.APIRejectionPermanentWorkload, wantReason: types.RejectionReasonInvalidPodSpec},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyAPIError(tc.err)
			if got.Class != tc.wantClass {
				t.Fatalf("Class: got %v want %v", got.Class, tc.wantClass)
			}
			if got.Reason != tc.wantReason {
				t.Errorf("Reason: got %q want %q", got.Reason, tc.wantReason)
			}
			if got.Class == types.APIRejectionAdmissionUnavailable && !strings.Contains(got.Message, "failed calling webhook") {
				t.Errorf("Message: got %q want the apiserver's own words", got.Message)
			}
			if got.Class.Permanent() && got.Class == types.APIRejectionAdmissionUnavailable {
				t.Error("an admission outage must never end the attempt")
			}
		})
	}
}

// podWriteError builds the status a caller receives, including answers with only an HTTP code.
func podWriteError(code int32, reason metav1.StatusReason, message string, details *metav1.StatusDetails) error {
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status: metav1.StatusFailure, Code: code, Reason: reason, Message: message, Details: details,
	}}
}

const (
	quotaMessage   = "pod create exceeded quota for the namespace"
	webhookMessage = "pod create failed calling webhook for validation"
	denialMessage  = "admission webhook denied the annotation value 'exceeded quota'"
)

var (
	oneSecond   = &metav1.StatusDetails{RetryAfterSeconds: 1}
	terminating = &metav1.StatusDetails{RetryAfterSeconds: 5, Causes: []metav1.StatusCause{
		{Type: metav1.CauseTypeFieldValueInvalid}, {Type: corev1.NamespaceTerminatingCause},
	}}
)

var podWriteRejectionRules = []struct {
	name    string
	err     error
	reason  string
	message string
	delay   time.Duration
}{
	{"nil has no rejection", nil, "", "", 0},
	{"transport error with webhook text", errors.New(webhookMessage), "", "", 0},
	{"conflict with a delay", podWriteError(409, "Conflict", "pod changed", oneSecond), "", "", 0},
	{"pod already exists", podWriteError(409, "AlreadyExists", "pod exists", nil), "", "", 0},
	{"pod was not found", podWriteError(404, "NotFound", "pod missing", nil), "", "", 0},

	{"namespace cause precedes quota", podWriteError(403, "Forbidden", quotaMessage, terminating), "NamespaceTerminating", quotaMessage, 0},
	{"namespace cause precedes invalid", podWriteError(422, "Invalid", "invalid pod", terminating), "NamespaceTerminating", "invalid pod", 0},
	{"namespace cause precedes webhook and delay", podWriteError(503, "ServiceUnavailable", webhookMessage, terminating), "NamespaceTerminating", webhookMessage, 0},
	{"namespace cause needs no known code", podWriteError(400, "BadRequest", "namespace closing", terminating), "NamespaceTerminating", "namespace closing", 0},
	{"cause text alone cannot identify a terminating namespace", podWriteError(403, "Forbidden", "refused",
		&metav1.StatusDetails{Causes: []metav1.StatusCause{{Message: "NamespaceTerminating"}}}), "", "", 0},

	{"invalid pod keeps its trimmed message", podWriteError(422, "Invalid", "  invalid field\n", oneSecond), "InvalidPodSpec", "invalid field", 0},
	{"invalid reason precedes a busy code", podWriteError(429, "Invalid", "invalid field", oneSecond), "InvalidPodSpec", "invalid field", 0},
	{"unprocessable code with an unknown reason", podWriteError(422, "Other", "invalid field", nil), "InvalidPodSpec", "invalid field", 0},
	{"known conflict reason wins over an invalid code", podWriteError(422, "Conflict", "pod changed", nil), "", "", 0},

	{"forbidden quota", podWriteError(403, "Forbidden", quotaMessage, oneSecond), "QuotaExceeded", quotaMessage, 0},
	{"forbidden code with no reason", podWriteError(403, "", quotaMessage, nil), "QuotaExceeded", quotaMessage, 0},
	{"forbidden quota precedes a busy code", podWriteError(429, "Forbidden", quotaMessage, oneSecond), "QuotaExceeded", quotaMessage, 0},
	{"webhook denies a pod", podWriteError(403, "Forbidden", "admission webhook denied this pod", nil), "", "", 0},
	{"forbidden with webhook call text", podWriteError(403, "Forbidden", webhookMessage, nil), "", "", 0},
	{"quota phrase in a webhook denial", podWriteError(403, "Forbidden", denialMessage, nil), "QuotaExceeded", denialMessage, 0},
	{"quota text is case sensitive", podWriteError(403, "Forbidden", "Exceeded quota", nil), "", "", 0},
	{"quota text without forbidden", podWriteError(409, "Conflict", quotaMessage, nil), "", "", 0},
	{"wrapped quota uses the status message", fmt.Errorf("create pod: %w", podWriteError(403, "Forbidden", "\t"+quotaMessage+"\n", nil)), "QuotaExceeded", quotaMessage, 0},
	{"wrapper cannot override a status message", fmt.Errorf("exceeded quota: %w", podWriteError(403, "Forbidden", "denied", nil)), "", "", 0},
	{"blank status uses the trimmed outer error", fmt.Errorf("  exceeded quota %w", podWriteError(403, "Forbidden", "\t", nil)), "QuotaExceeded", "exceeded quota", 0},

	{"internal error calling a webhook", podWriteError(500, "InternalError", webhookMessage, nil), "AdmissionUnavailable", webhookMessage, 0},
	{"timeout calling a webhook", podWriteError(504, "Timeout", webhookMessage, oneSecond), "AdmissionUnavailable", webhookMessage, 0},
	{"webhook failure precedes service throttling", podWriteError(503, "ServiceUnavailable", webhookMessage, oneSecond), "AdmissionUnavailable", webhookMessage, 0},
	{"webhook timeout precedes a busy code", podWriteError(429, "Timeout", webhookMessage, oneSecond), "AdmissionUnavailable", webhookMessage, 0},
	{"internal code with no reason", podWriteError(500, "", webhookMessage, nil), "AdmissionUnavailable", webhookMessage, 0},
	{"timeout code with no reason", podWriteError(504, "", webhookMessage, nil), "AdmissionUnavailable", webhookMessage, 0},
	{"unavailable code with no reason", podWriteError(503, "", webhookMessage, nil), "AdmissionUnavailable", webhookMessage, 0},
	{"ordinary server fault", podWriteError(500, "InternalError", "storage error", nil), "", "", 0},
	{"ordinary timeout", podWriteError(504, "Timeout", "request timed out", oneSecond), "", "", 0},
	{"server timeout differs from request timeout", podWriteError(500, "ServerTimeout", webhookMessage, oneSecond), "", "", 0},
	{"webhook text is case sensitive", podWriteError(500, "InternalError", "Failed calling webhook", nil), "", "", 0},

	{"too many requests without details", podWriteError(429, "TooManyRequests", "slow down", nil), "Throttled", "slow down", 0},
	{"too many requests with zero seconds", podWriteError(429, "TooManyRequests", "slow down", &metav1.StatusDetails{}), "Throttled", "slow down", 0},
	{"too many requests with one second", podWriteError(429, "TooManyRequests", "slow down", oneSecond), "Throttled", "slow down", time.Second},
	{"too many requests reason on another code", podWriteError(400, "TooManyRequests", "slow down", nil), "Throttled", "slow down", 0},
	{"busy code with a known conflict reason", podWriteError(429, "Conflict", "pod changed", oneSecond), "Throttled", "pod changed", time.Second},
	{"busy code with a negative server timeout delay", podWriteError(429, "ServerTimeout", "slow down", &metav1.StatusDetails{RetryAfterSeconds: -1}), "Throttled", "slow down", 0},
	{"service unavailable without a delay", podWriteError(503, "ServiceUnavailable", "try again", nil), "Throttled", "try again", 0},
	{"service unavailable with a delay", podWriteError(503, "ServiceUnavailable", "try again", &metav1.StatusDetails{RetryAfterSeconds: 7}), "Throttled", "try again", 7 * time.Second},
	{"wrapped busy response keeps its delay when the wrapper mentions a webhook",
		fmt.Errorf("failed calling webhook: %w", podWriteError(503, "ServiceUnavailable", "server busy", &metav1.StatusDetails{RetryAfterSeconds: 7})),
		"Throttled", "server busy", 7 * time.Second},
	{"unavailable code with unknown reason and a delay", podWriteError(503, "Other", "try again", oneSecond), "Throttled", "try again", time.Second},
	{"known conflict reason wins over an unavailable code", podWriteError(503, "Conflict", "pod changed", oneSecond), "", "", 0},
}

// TestClassifyAPIErrorRules checks what a caller receives when several parts of a refusal can match.
func TestClassifyAPIErrorRules(t *testing.T) {
	classes := map[string]types.APIRejectionClass{
		"":                     types.APIRejectionTransient,
		"NamespaceTerminating": types.APIRejectionPermanentEnvironment,
		"InvalidPodSpec":       types.APIRejectionPermanentWorkload,
		"QuotaExceeded":        types.APIRejectionCapacityBlocked,
		"AdmissionUnavailable": types.APIRejectionAdmissionUnavailable,
		"Throttled":            types.APIRejectionThrottled,
	}
	for _, row := range podWriteRejectionRules {
		t.Run(row.name, func(t *testing.T) {
			want := types.APIRejection{Class: classes[row.reason], Reason: row.reason, Message: row.message, RetryAfter: row.delay}
			if got := ClassifyAPIError(row.err); got != want {
				t.Errorf("ClassifyAPIError(%v) = %+v, want %+v", row.err, got, want)
			}
		})
	}
}
