package codex

import (
	"errors"

	"github.com/kingpinXD/factory/internal/toolcontract"
)

type helperToolFailure struct {
	reason string
	cause  error
}

func (e *helperToolFailure) Error() string { return "helper control operation failed" }
func (e *helperToolFailure) Unwrap() error { return e.cause }

// HelperToolFailure retains a fixed diagnostic reason without exposing error text.
func HelperToolFailure(reason string, err error) error {
	if err == nil {
		return nil
	}
	return &helperToolFailure{reason: helperFailureReason(reason), cause: err}
}

func helperFailureReason(reason string) string {
	switch reason {
	case "brain_read_io", "authority_check_timeout", "authority_check_refused", "control_subprocess_failed", "control_reply_undecodable", "remote_connection_failed", "remote_operation_failed":
		return reason
	default:
		return "helper_control_failed"
	}
}

func helperToolFailureReason(err error) string {
	var failure *helperToolFailure
	if errors.As(err, &failure) {
		return helperFailureReason(failure.reason)
	}
	return "helper_control_failed"
}

type helperFailureResponse struct {
	Failure struct {
		SubReason string `json:"sub_reason"`
	} `json:"factory_helper_failure"`
}

// HelperToolFailureResponse is the bounded fatal-error reply between host processes.
func HelperToolFailureResponse(err error) any {
	var response helperFailureResponse
	response.Failure.SubReason = helperToolFailureReason(err)
	return response
}

func decodeHelperToolFailure(data []byte, err error) error {
	var response helperFailureResponse
	if toolcontract.DecodeStrict(data, &response) != nil {
		return HelperToolFailure("helper_control_failed", err)
	}
	return HelperToolFailure(response.Failure.SubReason, err)
}
