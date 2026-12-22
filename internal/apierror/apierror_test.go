package apierror

import "testing"

func TestDescribeLeavesOutTheMessage(t *testing.T) {
	for body, want := range map[string]string{
		`{"error":{"message":"too long: the salaries are","type":"invalid_request_error","code":"context_length_exceeded"}}`: "400 (invalid_request_error, context_length_exceeded)",
		`{"error":"too long: the salaries are","error_type":"Validation"}`:                                                   "400 (Validation)",
		`{"error":{"message":"no","type":"the salaries are","code":400}}`:                                                    "400",
		`the salaries are`: "400",
		``:                 "400",
	} {
		if got := Describe(400, []byte(body)); got != want {
			t.Errorf("%s: %q, want %q", body, got, want)
		}
	}
}
