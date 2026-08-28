// Package errors provides CommonError, a structured error type with error codes,
// HTTP status classification, source tracking, and error chain support.
package errors

import (
	"encoding/json"
	stderrors "errors"
	"fmt"
	"maps"

	"github.com/hushine-tech/golang-lib/pkg/errors/codes"
	"google.golang.org/grpc/status"
)

// CommonError is a structured error carrying a business error code,
// HTTP status for 4xx/5xx classification, source identifier, and an error chain.
type CommonError struct {
	Code       int               `json:"code"`
	Message    string            `json:"message"`
	Source     string            `json:"source"`
	HTTPStatus int               `json:"http_status"`
	Details    map[string]string `json:"details,omitempty"`
	cause      error
	grpcStatus *status.Status
	grpcOrigin commonErrorSnapshot
}

type commonErrorSnapshot struct {
	code       int
	message    string
	source     string
	httpStatus int
	details    map[string]string
}

// Error implements the error interface.
func (e *CommonError) Error() string {
	if e == nil {
		return ""
	}
	if e.cause != nil {
		return fmt.Sprintf("[%d] %s: %v", e.Code, e.Message, e.cause)
	}
	return fmt.Sprintf("[%d] %s", e.Code, e.Message)
}

// Unwrap returns the wrapped cause, compatible with errors.Unwrap.
func (e *CommonError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is supports errors.Is by comparing Code values.
func (e *CommonError) Is(target error) bool {
	var t *CommonError
	if stderrors.As(target, &t) {
		return e.Code == t.Code
	}
	return false
}

// IsClientError returns true if HTTPStatus is in the 4xx range.
func (e *CommonError) IsClientError() bool {
	return e.HTTPStatus >= 400 && e.HTTPStatus < 500
}

// IsServerError returns true if HTTPStatus is in the 5xx range.
func (e *CommonError) IsServerError() bool {
	return e.HTTPStatus >= 500 && e.HTTPStatus < 600
}

// MarshalJSON implements json.Marshaler.
func (e *CommonError) MarshalJSON() ([]byte, error) {
	type alias struct {
		Code       int               `json:"code"`
		Message    string            `json:"message"`
		Source     string            `json:"source"`
		HTTPStatus int               `json:"http_status"`
		Details    map[string]string `json:"details,omitempty"`
	}
	return json.Marshal(&alias{
		Code:       e.Code,
		Message:    e.Message,
		Source:     e.Source,
		HTTPStatus: e.HTTPStatus,
		Details:    cloneDetails(e.Details),
	})
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *CommonError) UnmarshalJSON(data []byte) error {
	type alias struct {
		Code       int               `json:"code"`
		Message    string            `json:"message"`
		Source     string            `json:"source"`
		HTTPStatus int               `json:"http_status"`
		Details    map[string]string `json:"details,omitempty"`
	}
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	e.Code = a.Code
	e.Message = a.Message
	e.Source = a.Source
	e.HTTPStatus = a.HTTPStatus
	e.Details = cloneDetails(a.Details)
	e.cause = nil
	e.grpcStatus = nil
	e.grpcOrigin = commonErrorSnapshot{}
	return nil
}

// WithDetails attaches a defensive copy of structured, non-secret facts.
func (e *CommonError) WithDetails(details map[string]string) *CommonError {
	if e == nil {
		return nil
	}
	e.Details = cloneDetails(details)
	return e
}

// DetailsCopy returns a map callers may mutate without changing the error.
func (e *CommonError) DetailsCopy() map[string]string {
	if e == nil {
		return nil
	}
	return cloneDetails(e.Details)
}

func cloneDetails(details map[string]string) map[string]string {
	if len(details) == 0 {
		return nil
	}
	copy := make(map[string]string, len(details))
	for key, value := range details {
		copy[key] = value
	}
	return copy
}

func snapshotCommonError(e *CommonError) commonErrorSnapshot {
	return commonErrorSnapshot{
		code:       e.Code,
		message:    e.Message,
		source:     e.Source,
		httpStatus: e.HTTPStatus,
		details:    cloneDetails(e.Details),
	}
}

func (snapshot commonErrorSnapshot) matches(e *CommonError) bool {
	return snapshot.code == e.Code &&
		snapshot.message == e.Message &&
		snapshot.source == e.Source &&
		snapshot.httpStatus == e.HTTPStatus &&
		maps.Equal(snapshot.details, e.Details)
}

// --- Constructor functions ---

// New creates a CommonError without a cause.
func New(code int, httpStatus int, message string) *CommonError {
	return &CommonError{
		Code:       code,
		HTTPStatus: httpStatus,
		Message:    message,
	}
}

// Newf creates a CommonError with a formatted message.
func Newf(code int, httpStatus int, format string, args ...any) *CommonError {
	return &CommonError{
		Code:       code,
		HTTPStatus: httpStatus,
		Message:    fmt.Sprintf(format, args...),
	}
}

// Wrap wraps an existing error into a new CommonError, preserving the original as cause.
func Wrap(err error, code int, httpStatus int, message string) *CommonError {
	return &CommonError{
		Code:       code,
		HTTPStatus: httpStatus,
		Message:    message,
		cause:      err,
	}
}

// Wrapf wraps an existing error with a formatted message.
func Wrapf(err error, code int, httpStatus int, format string, args ...any) *CommonError {
	return &CommonError{
		Code:       code,
		HTTPStatus: httpStatus,
		Message:    fmt.Sprintf(format, args...),
		cause:      err,
	}
}

// --- Helper functions ---

// Code extracts the error code from the first CommonError in the chain.
// Returns codes.Unknown if no CommonError is found.
func Code(err error) int {
	var ce *CommonError
	if stderrors.As(err, &ce) {
		return ce.Code
	}
	return codes.Unknown
}

// HTTPStatus extracts the HTTP status from the first CommonError in the chain.
// Returns 0 if no CommonError is found.
func HTTPStatus(err error) int {
	var ce *CommonError
	if stderrors.As(err, &ce) {
		return ce.HTTPStatus
	}
	return 0
}

// HasCode returns true if any CommonError in the chain has the given code.
func HasCode(err error, code int) bool {
	for err != nil {
		var ce *CommonError
		if stderrors.As(err, &ce) {
			if ce.Code == code {
				return true
			}
			err = ce.cause
			continue
		}
		break
	}
	return false
}

// Source extracts the source from the first CommonError in the chain.
// Returns "" if no CommonError is found.
func Source(err error) string {
	var ce *CommonError
	if stderrors.As(err, &ce) {
		return ce.Source
	}
	return ""
}
