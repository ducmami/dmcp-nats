package errors

import "fmt"

type Code string

const (
	ContextNotFound             Code = "CONTEXT_NOT_FOUND"
	ConnectionFailed            Code = "CONNECTION_FAILED"
	AuthFailed                  Code = "AUTH_FAILED"
	PolicyDenied                Code = "POLICY_DENIED"
	ResourceNotFound            Code = "RESOURCE_NOT_FOUND"
	ValidationFailed            Code = "VALIDATION_FAILED"
	SchemaMismatch              Code = "SCHEMA_MISMATCH"
	Timeout                     Code = "TIMEOUT"
	Conflict                    Code = "CONFLICT"
	NotSupported                Code = "NOT_SUPPORTED"
	DestructiveApprovalRequired Code = "DESTRUCTIVE_APPROVAL_REQUIRED"
	JobFailed                   Code = "JOB_FAILED"
	InternalError               Code = "INTERNAL_ERROR"
)

type Error struct {
	Code    Code   `json:"error_code"`
	Message string `json:"message"`
	Details string `json:"details,omitempty"`
}

func (e *Error) Error() string {
	if e.Details != "" {
		return fmt.Sprintf("[%s] %s: %s", e.Code, e.Message, e.Details)
	}
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

func New(code Code, message string) *Error {
	return &Error{Code: code, Message: message}
}

func Newf(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

func WithDetails(code Code, message, details string) *Error {
	return &Error{Code: code, Message: message, Details: details}
}

func IsCode(err error, code Code) bool {
	if e, ok := err.(*Error); ok {
		return e.Code == code
	}
	return false
}
