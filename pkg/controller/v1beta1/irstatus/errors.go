package irstatus

import "errors"

const genericCodecErrorMessage = "instance status codec failed"

// ErrorReason is a bounded classification for status codec failures.
type ErrorReason string

const (
	ErrorReasonUnknownEncoding     ErrorReason = "unknown_encoding"
	ErrorReasonRepresentationUnion ErrorReason = "representation_union"
	ErrorReasonRangeSyntax         ErrorReason = "range_syntax"
	ErrorReasonRangeOrder          ErrorReason = "range_order"
	ErrorReasonRangeOverflow       ErrorReason = "range_overflow"
	ErrorReasonCardinalityLimit    ErrorReason = "cardinality_limit"
	ErrorReasonCoverage            ErrorReason = "coverage"
	ErrorReasonCanonicalOrder      ErrorReason = "canonical_order"
	ErrorReasonValueDomain         ErrorReason = "value_domain"
)

// codecError reports a fixed-catalog failure without including status data.
type codecError struct {
	reason ErrorReason
}

func (e *codecError) Error() string {
	if e == nil {
		return genericCodecErrorMessage
	}
	return e.reason.Message()
}

// Message returns the fixed operator-facing text for one codec failure class.
func (r ErrorReason) Message() string {
	message, _ := r.catalogMessage()
	return message
}

// codecErrorMessages holds the fixed operator-facing text for each known failure reason.
// A reason missing here is unknown and reads as the shared fallback.
var codecErrorMessages = map[ErrorReason]string{
	ErrorReasonUnknownEncoding:     "instance status encoding is unknown",
	ErrorReasonRepresentationUnion: "instance status representation is invalid",
	ErrorReasonRangeSyntax:         "instance index set syntax is invalid",
	ErrorReasonRangeOrder:          "instance index set order is invalid",
	ErrorReasonRangeOverflow:       "instance index set exceeds the supported index domain",
	ErrorReasonCardinalityLimit:    "instance status cardinality limit is invalid",
	ErrorReasonCoverage:            "instance status column coverage is invalid",
	ErrorReasonCanonicalOrder:      "instance status column order is not canonical",
	ErrorReasonValueDomain:         "instance status value is outside its supported domain",
}

func (r ErrorReason) catalogMessage() (string, bool) {
	message, known := codecErrorMessages[r]
	if !known {
		return genericCodecErrorMessage, false
	}
	return message, true
}

// ErrorReasonOf extracts a codec failure classification through wrapping.
func ErrorReasonOf(err error) (ErrorReason, bool) {
	var codecErr *codecError
	if !errors.As(err, &codecErr) || codecErr == nil {
		return "", false
	}
	if _, known := codecErr.reason.catalogMessage(); !known {
		return "", false
	}
	return codecErr.reason, true
}

func newCodecError(reason ErrorReason) error {
	return &codecError{reason: reason}
}
