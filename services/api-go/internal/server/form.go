package server

import (
	"mime"
	"net/http"
	"net/url"
	"strings"
)

// FormType is the only request body the API takes: what an HTML form and HTMX send.
const FormType = "application/x-www-form-urlencoded"

// ReadForm reads the form of a request handled by the API listener, within api.max_request_bytes (ReadBody). A body
// that is not FormType in UTF-8, or that cannot be parsed, is answered 400; ok is false after any answer.
func ReadForm(w http.ResponseWriter, r *http.Request) (form url.Values, ok bool) {
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if charset, has := params["charset"]; err != nil || media != FormType || (has && !strings.EqualFold(charset, "utf-8")) {
		WriteError(w, r, "invalid_request", "the body must be "+FormType)
		return nil, false
	}
	body, ok := ReadBody(w, r)
	if !ok {
		return nil, false
	}
	form, err = url.ParseQuery(string(body))
	if err != nil {
		WriteError(w, r, "invalid_request", "the form cannot be read")
		return nil, false
	}
	return form, true
}
