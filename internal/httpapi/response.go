package httpapi

import (
	"encoding/json"
	"net/http"

	"telemetry-gateway/internal/errs"
)

// ErrorBody is the unified error response body.
type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

type ErrorDetail struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, ErrorBody{Error: ErrorDetail{Code: code, Message: msg}})
}

// writeErr writes an application error with the proper HTTP status and details.
func writeErr(w http.ResponseWriter, err error) {
	e, ok := err.(*errs.Error)
	if !ok {
		writeError(w, http.StatusInternalServerError, string(errs.CodeInternal), err.Error())
		return
	}
	writeJSON(w, httpStatusFor(e), ErrorBody{Error: ErrorDetail{
		Code:    string(e.Code),
		Message: e.Message,
		Details: e.Details,
	}})
}

func handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
