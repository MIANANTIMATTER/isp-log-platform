package server

import (
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
)

// TestReadForm: a form is read whole or refused, never in part: a field that cannot be read is not passed over.
func TestReadForm(t *testing.T) {
	const notAForm, notRead = "the body must be application/x-www-form-urlencoded", "the form cannot be read"
	for _, c := range []struct {
		name, contentType, body string
		want                    url.Values
		message                 string
	}{
		{"a form", FormType, "a=1&b=%C3%A9+2&a=3&c=", url.Values{"a": {"1", "3"}, "b": {"é 2"}, "c": {""}}, ""},
		{"an empty one", FormType, "", url.Values{}, ""},
		{"one that says UTF-8", FormType + "; charset=UTF-8", "a=1", url.Values{"a": {"1"}}, ""},
		{"another charset", FormType + "; charset=iso-8859-1", "a=1", nil, notAForm},
		{"a malformed type", FormType + "; charset", "a=1", nil, notAForm},
		{"no type", "", "a=1", nil, notAForm},
		{"JSON", "application/json", `{"a":"1"}`, nil, notAForm},
		{"a malformed escape", FormType, "a=1&b=%zz", nil, notRead},
		{"a semicolon", FormType, "a=1;b=2", nil, notRead},
	} {
		r := httptest.NewRequest("POST", "/", strings.NewReader(c.body))
		if c.contentType != "" {
			r.Header.Set("Content-Type", c.contentType)
		}
		w := httptest.NewRecorder()
		form, ok := ReadForm(w, r)
		if ok != (c.message == "") || !reflect.DeepEqual(form, c.want) {
			t.Errorf("%s: %v %t", c.name, form, ok)
		}
		answer := ""
		if c.message != "" {
			answer = `{"request_id":"","error":{"code":"invalid_request","message":"` + c.message + `"}}` + "\n"
		}
		if w.Body.String() != answer || (c.message != "" && w.Code != 400) {
			t.Errorf("%s: answered %d %s", c.name, w.Code, w.Body)
		}
	}
}
