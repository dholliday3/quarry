package embed

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPassageRequestsStayUnderTheTokenLimit(t *testing.T) {
	var sizes []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Input []string }
		json.NewDecoder(r.Body).Decode(&req)
		sizes = append(sizes, len(strings.Join(req.Input, "")))
		type item struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		}
		var data []item
		for i, s := range req.Input {
			data = append(data, item{i, []float32{float32(s[0]), 1}})
		}
		json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()
	var texts []string
	for i := range 100 {
		texts = append(texts, string(rune('0'+i%10))+strings.Repeat("x", 8000))
	}
	got, err := (&OpenAI{BaseURL: srv.URL, Name: "m"}).EmbedPassages(context.Background(), texts)
	if err != nil || len(got) != len(texts) {
		t.Fatalf("%d vectors, %v", len(got), err)
	}
	for i, v := range got {
		want := []float32{float32(texts[i][0]), 1}
		Normalize(want)
		if v[0] != want[0] {
			t.Fatalf("vector %d belongs to another text", i)
		}
	}
	for _, n := range sizes {
		if n > maxBatchBytes {
			t.Fatalf("a request of %d bytes", n)
		}
	}
}

func TestQueriesDoNotWaitOutAFailingEndpoint(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	if _, err := (&OpenAI{BaseURL: srv.URL, Name: "m"}).EmbedQuery(context.Background(), "q"); err == nil || calls != 1 {
		t.Fatalf("%d calls, err %v", calls, err)
	}
}

func TestBatchesTheEndpointRefusesAreSplit(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var req struct{ Input []string }
		json.NewDecoder(r.Body).Decode(&req)
		if len(req.Input) > 32 {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			w.Write([]byte(`{"message":"batch size 64 > maximum allowed batch size 32"}`))
			return
		}
		type item struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		}
		out := struct {
			Data []item `json:"data"`
		}{}
		for i := range req.Input {
			out.Data = append(out.Data, item{i, []float32{1, float32(i)}})
		}
		json.NewEncoder(w).Encode(out)
	}))
	defer srv.Close()
	o := &OpenAI{BaseURL: srv.URL, Name: "m"}
	texts := make([]string, 64)
	v, err := o.EmbedPassages(context.Background(), texts)
	if err != nil || len(v) != 64 || calls != 3 {
		t.Fatalf("got %d vectors, %d calls, %v", len(v), calls, err)
	}
}
