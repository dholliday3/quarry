package rerank

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// Each score goes to the text its index names, in either provider's shape;
// a text the answer leaves out ranks last.
func TestScoresFollowTheirIndex(t *testing.T) {
	const least = -1e9
	for name, tc := range map[string]struct {
		answer string
		want   []float64
	}{
		"cohere and jina": {`{"results":[{"index":2,"relevance_score":0.9},{"index":0,"relevance_score":0.2},{"index":1,"relevance_score":0.1}]}`, []float64{0.2, 0.1, 0.9}},
		"voyage":          {`{"data":[{"index":1,"relevance_score":0.9},{"index":0,"relevance_score":0.2},{"index":2,"relevance_score":0.1}]}`, []float64{0.2, 0.9, 0.1}},
		"one left out":    {`{"results":[{"index":1,"relevance_score":0.9}]}`, []float64{least, 0.9, least}},
		"out of range":    {`{"results":[{"index":3,"relevance_score":0.9},{"index":-1,"relevance_score":0.9},{"index":0,"relevance_score":0.2}]}`, []float64{0.2, least, least}},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(tc.answer)) }))
			defer srv.Close()
			got, err := (&HTTP{BaseURL: srv.URL}).Rerank(context.Background(), "q", []string{"a", "b", "c"})
			if err != nil || !slices.Equal(got, tc.want) {
				t.Errorf("%v %v, want %v", got, err, tc.want)
			}
		})
	}
}

// The provider's answer can quote the passages it was sent, so an error
// keeps only the status and the error's type.
func TestErrorsDoNotQuoteTheProvider(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":{"message":"bad document: the salaries are","type":"invalid_request"}}`, http.StatusBadRequest)
	}))
	defer srv.Close()
	_, err := (&HTTP{BaseURL: srv.URL}).Rerank(context.Background(), "q", []string{"the salaries are"})
	if err == nil || !strings.Contains(err.Error(), "400 (invalid_request)") || strings.Contains(err.Error(), "salaries") {
		t.Errorf("got %v", err)
	}
}
