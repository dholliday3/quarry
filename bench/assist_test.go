package bench

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/dholliday3/quarry/assist"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/search"
)

// fakeChat rewrites every question to itself and picks every document it
// is shown, in order, so assisted results follow the plain hybrid ones.
type fakeChat struct{ calls atomic.Int64 }

func (f *fakeChat) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.calls.Add(1)
	var body struct {
		Messages []struct{ Role, Content string }
	}
	json.NewDecoder(r.Body).Decode(&body)
	sys, user := body.Messages[0].Content, body.Messages[len(body.Messages)-1].Content
	reply := `{"queries": []}`
	if strings.Contains(sys, "Pick") {
		var all []int
		for i := range strings.Split(user, "\n\n[")[1:] {
			all = append(all, i+1)
		}
		b, _ := json.Marshal(map[string]any{"relevant": all})
		reply = string(b)
	}
	json.NewEncoder(w).Encode(map[string]any{
		"choices": []any{map[string]any{"message": map[string]any{"content": reply}}},
		"usage":   map[string]any{"prompt_tokens": 300, "completion_tokens": 20},
	})
}

func TestAssistedMode(t *testing.T) {
	chat := &fakeChat{}
	srv := httptest.NewServer(chat)
	defer srv.Close()
	s := Generate(SynthConfig{Seed: 3, Passages: 600, MaxQueries: 12})
	st := s.Stats()
	cfg := Config{Backend: "sqlite", Dataset: s.Dataset(), Synth: &st, Embedder: embed.Hash{Dims: 64},
		Modes: []search.Mode{search.Hybrid, Assisted}, Concurrency: 2, Warmup: 3, PermQueries: 4,
		Assist: &assist.Client{BaseURL: srv.URL, Model: "fake"}}

	if _, err := Run(context.Background(), Config{Backend: "sqlite", Dataset: cfg.Dataset, Modes: cfg.Modes}); err == nil {
		t.Fatal("the assisted mode ran without a model")
	}
	if _, err := Run(context.Background(), Config{Backend: "sqlite", Dataset: cfg.Dataset, Modes: cfg.Modes, Assist: cfg.Assist, K: 25}); err == nil {
		t.Fatal("the assisted mode ran with k above what it returns")
	}
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Modes) != 2 {
		t.Fatalf("modes: %+v", res.Modes)
	}
	hy, as := res.Modes[0], res.Modes[1]
	if hy.Assist != nil {
		t.Errorf("plain hybrid reports model use: %+v", hy.Assist)
	}
	a := as.Assist
	if as.Mode != "assisted" || as.Errors != 0 || a == nil || a.Searches != 12 || a.Fallbacks != 0 ||
		a.PromptTokens != 600 || a.CompletionTokens != 40 || a.ModelCalls != 2 || a.Picked == 0 {
		t.Fatalf("assisted: %+v %+v", as, a)
	}
	// No warm-up and no permission sweep for the assisted mode: two calls
	// per measured search and nothing more.
	if n := chat.calls.Load(); n != 24 {
		t.Errorf("model calls = %d, want 24", n)
	}
	if _, ok := res.Permissions.ByMode["assisted"]; ok || res.Permissions.Leaks != 0 {
		t.Errorf("permissions: %+v", res.Permissions)
	}
	// Picking everything in order keeps hybrid's ranking.
	if as.NDCG < hy.NDCG-0.05 {
		t.Errorf("assisted nDCG %.3f, hybrid %.3f", as.NDCG, hy.NDCG)
	}
	md := res.Markdown()
	if !strings.Contains(md, "| assisted |") || !strings.Contains(md, "(model fake): 600 prompt and 40 completion tokens") {
		t.Errorf("report:\n%s", md)
	}
	if res.Setup.AssistModel != "fake" {
		t.Errorf("setup: %+v", res.Setup)
	}
	if m := res.Metrics(); m["assisted.prompt_tokens"] != 600 || m["assisted.fallbacks"] != 0 || m["assisted.model_calls"] != 2 {
		t.Errorf("metrics: %v", m)
	}
}

func TestAssistSums(t *testing.T) {
	var a assistSums
	a.add(&engine.AssistInfo{Model: "m", PromptTokens: 100, ModelCalls: 2, Picked: 4})
	a.add(&engine.AssistInfo{Model: "m", PromptTokens: 200, ModelCalls: 2, Picked: 2, Error: "rewrite failed"})
	a.add(&engine.AssistInfo{Model: "m", PromptTokens: 300, ModelCalls: 2, Error: "pick failed"})
	a.add(nil)
	st := a.stats()
	if st.Searches != 3 || st.PromptTokens != 200 || st.ModelCalls != 2 || st.Picked != 3 ||
		st.RewriteFailures != 1 || st.Fallbacks != 1 || st.FirstFailure != "rewrite failed" {
		t.Fatalf("%+v", st)
	}
}
