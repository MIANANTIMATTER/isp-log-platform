package server

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
)

// Codes are every error code the API answers with, and its HTTP status. The OpenAPI description lists the same
// codes (TestOpenAPIListsEveryErrorCode). A message never repeats a value from the request.
var Codes = map[string]int{
	"invalid_request":    http.StatusBadRequest,
	"not_found":          http.StatusNotFound,
	"method_not_allowed": http.StatusMethodNotAllowed,
	"request_too_large":  http.StatusRequestEntityTooLarge,
	"busy":               http.StatusServiceUnavailable,
	"internal":           http.StatusInternalServerError,
	// Part 2.4b3b1 (internal/auth).
	"login_failed":             http.StatusUnauthorized,
	"unauthenticated":          http.StatusUnauthorized,
	"session_expired":          http.StatusUnauthorized,
	"password_change_required": http.StatusForbidden,
	"sessions_full":            http.StatusServiceUnavailable,
	"unavailable":              http.StatusServiceUnavailable,
	// Part 2.4b3b2.
	"wrong_password":    http.StatusForbidden,
	"password_rejected": http.StatusBadRequest,
	// Part 2.4b4a.
	"csrf_failed": http.StatusForbidden,
	// Part 2.4b4b.
	"too_many_attempts": http.StatusTooManyRequests,
	// Part 2.4c2.
	"forbidden": http.StatusForbidden,
}

// errorBody is the one error format: {"request_id": ..., "error": {"code": ..., "message": ...}}, the same shape
// isp-search answers with.
type errorBody struct {
	RequestID string      `json:"request_id"`
	Error     errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func errorJSON(requestID, code, message string) []byte {
	body, err := json.Marshal(errorBody{RequestID: requestID, Error: errorDetail{Code: code, Message: message}})
	if err != nil {
		// Only strings are marshalled, so this cannot happen; answer something well-formed anyway.
		return []byte(`{"request_id":"","error":{"code":"internal","message":"internal error"}}`)
	}
	return append(body, '\n')
}

// WriteError answers a request handled by the API listener with the uniform error format. code must be one of
// Codes, and message a fixed text that repeats no value from the request.
func WriteError(w http.ResponseWriter, r *http.Request, code, message string) {
	writeError(w, RequestID(r), code, message)
}

// WriteJSON answers with v as JSON and the given status.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		writeError(w, "", "internal", "internal error")
		return
	}
	body = append(body, '\n')
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// writeError answers with the uniform error format. code must be one of Codes.
func writeError(w http.ResponseWriter, requestID, code, message string) {
	status, ok := Codes[code]
	if !ok {
		status, code, message = http.StatusInternalServerError, "internal", "internal error"
	}
	body := errorJSON(requestID, code, message)
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// Request ids: one on every answer, in X-Request-Id and in every error body. One sent by nginx is kept when it is
// 1 to 64 characters of A-Z a-z 0-9 . _ : - (the same rule as isp-search's); anything else is replaced by our own.
const maxRequestIDLength = 64

func validRequestID(id string) bool {
	if id == "" || len(id) > maxRequestIDLength {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		ok := c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' ||
			c == '.' || c == '_' || c == ':' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}

// newRequestID returns "api-" and 24 random hex digits.
func newRequestID() string {
	var b [12]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails (Go 1.24 and later).
	return "api-" + hex.EncodeToString(b[:])
}
