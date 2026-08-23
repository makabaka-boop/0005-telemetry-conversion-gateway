package errs

import "fmt"

// Code is a machine-readable error code.
type Code string

const (
	CodeValidation     Code = "VALIDATION_ERROR"
	CodeNotFound       Code = "NOT_FOUND"
	CodeConflict       Code = "CONFLICT"
	CodeInternal       Code = "INTERNAL"
	CodeUnsupportedFmt Code = "UNSUPPORTED_FORMAT"
	CodeLimitExceeded  Code = "LIMIT_EXCEEDED"
)

// Error is an application error with a machine-readable code.
type Error struct {
	Code    Code
	Message string
	Details map[string]any
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func New(code Code, msg string) *Error {
	return &Error{Code: code, Message: msg}
}

func NewWithDetails(code Code, msg string, details map[string]any) *Error {
	return &Error{Code: code, Message: msg, Details: details}
}

func Validation(msg string) *Error     { return New(CodeValidation, msg) }
func NotFound(msg string) *Error       { return New(CodeNotFound, msg) }
func Conflict(msg string) *Error       { return New(CodeConflict, msg) }
func Internal(msg string) *Error       { return New(CodeInternal, msg) }
func UnsupportedFmt(msg string) *Error { return New(CodeUnsupportedFmt, msg) }
func LimitExceeded(msg string) *Error  { return New(CodeLimitExceeded, msg) }
