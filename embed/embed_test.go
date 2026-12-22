package embed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Batches go out several at a time, and each vector still lands on its own
// text; a failing batch fails the call.
func TestPassageBatchesRunConcurrently(t *testing.T) {
	var inFlight, most atomic.Int32
	var fail atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			m := most.Load()
			if n <= m || most.CompareAndSwap(m, n) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		var req struct{ Input []string }
		json.NewDecoder(r.Body).Decode(&req)
		if fail.Load() && strings.HasPrefix(req.Input[0], "7") {
			http.Error(w, `{"error":{"type":"bad_key"}}`, http.StatusUnauthorized)
			return
		}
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
	for i := range 40 {
		// Large enough that each request holds a few texts.
		texts = append(texts, string(rune('0'+i%10))+strings.Repeat("x", 30000))
	}
	o := &OpenAI{BaseURL: srv.URL, Name: "m", Concurrency: 3}
	got, err := o.EmbedPassages(context.Background(), texts)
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
	if m := most.Load(); m < 2 || m > 3 {
		t.Errorf("requests in flight at once: %d", m)
	}
	fail.Store(true)
	_, err = o.EmbedPassages(context.Background(), texts)
	if err == nil || !strings.Contains(err.Error(), "bad_key") || errors.Is(err, context.Canceled) {
		t.Errorf("a failing batch should fail the call with its own error: %v", err)
	}
}

func TestPassageRequestsStayUnderTheTokenLimit(t *testing.T) {
	var sizes []int
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Input []string }
		json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		sizes = append(sizes, len(strings.Join(req.Input, "")))
		mu.Unlock()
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

// A text the endpoint will not embed gets no vector, and the others get
// theirs; an endpoint that takes nothing is an error, not a pile of
// documents without vectors.
func TestOnlyTheRefusedTextGoesWithoutAVector(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var broken atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct{ Input []string }
				json.NewDecoder(r.Body).Decode(&req)
				var data []map[string]any
				for i, s := range req.Input {
					if broken.Load() || strings.Contains(s, "too long") {
						http.Error(w, "inputs must have less than 512 tokens", status)
						return
					}
					data = append(data, map[string]any{"index": i, "embedding": []float32{1, 0}})
				}
				json.NewEncoder(w).Encode(map[string]any{"data": data})
			}))
			defer srv.Close()
			o := &OpenAI{BaseURL: srv.URL, Name: "m"}
			texts := []string{"a", "b", "too long", "c", "d"}
			v, err := o.EmbedPassages(context.Background(), texts)
			if err != nil || len(v) != len(texts) {
				t.Fatalf("%d vectors, %v", len(v), err)
			}
			for i, s := range texts {
				if (v[i] == nil) != (s == "too long") {
					t.Errorf("%q: vector %v", s, v[i])
				}
			}
			broken.Store(true)
			if v, err := o.EmbedPassages(context.Background(), texts); err == nil {
				t.Errorf("an endpoint that refuses everything: %v", v)
			}
		})
	}
}

// An endpoint that repeats, skips or invents an index is refused, rather
// than pairing a text with another text's vector.
func TestResponseIndexesMustCoverTheInputs(t *testing.T) {
	for name, indexes := range map[string][]int{"repeated": {0, 0}, "out of range": {0, 2}, "negative": {-1, 1}} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var data []map[string]any
				for _, i := range indexes {
					data = append(data, map[string]any{"index": i, "embedding": []float32{1, 0}})
				}
				json.NewEncoder(w).Encode(map[string]any{"data": data})
			}))
			defer srv.Close()
			o := &OpenAI{BaseURL: srv.URL, Name: "m"}
			if v, err := o.EmbedPassages(context.Background(), []string{"a", "b"}); err == nil {
				t.Fatalf("accepted %v", v)
			}
		})
	}
}
