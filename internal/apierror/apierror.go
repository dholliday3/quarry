// Package apierror describes a model endpoint's refusal without quoting it:
// the answer may echo the request, which holds documents, and errors reach
// logs, status pages and the run history.
package apierror

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

// word is what an error's type or code looks like, as opposed to a
// sentence that may quote the request.
var word = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// Describe gives the status, and the error's type and code when the body
// has them in the shape OpenAI and Text Embeddings Inference use:
// "400 (invalid_request_error, context_length_exceeded)".
func Describe(status int, body []byte) string {
	var top struct {
		Error     json.RawMessage `json:"error"`
		ErrorType any             `json:"error_type"`
	}
	json.Unmarshal(body, &top)
	var inner struct {
		Type any `json:"type"`
		Code any `json:"code"`
	}
	json.Unmarshal(top.Error, &inner)
	var words []string
	for _, v := range []any{inner.Type, inner.Code, top.ErrorType} {
		if s, ok := v.(string); ok && word.MatchString(s) {
			words = append(words, s)
		}
	}
	if len(words) == 0 {
		return fmt.Sprint(status)
	}
	return fmt.Sprintf("%d (%s)", status, strings.Join(words, ", "))
}
