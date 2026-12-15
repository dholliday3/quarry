package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/assist"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testenv"
)

// chatModel is a fake chat model: it rewrites any question into "reimburse
// meals", and picks the documents whose text holds "meal", recording every
// prompt it was sent.
type chatModel struct {
	mu          sync.Mutex
	prompts     []string
	failPick    bool
	slowRewrite time.Duration
	pickReply   string
	emptyPick   bool
}

func (m *chatModel) serve(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Messages []struct{ Role, Content string }
	}
	json.NewDecoder(r.Body).Decode(&body)
	user := body.Messages[len(body.Messages)-1].Content
	m.mu.Lock()
	m.prompts = append(m.prompts, user)
	m.mu.Unlock()
	reply := `{"queries": ["reimburse meals"]}`
	if !strings.Contains(body.Messages[0].Content, "Pick") && m.slowRewrite > 0 {
		select {
		case <-time.After(m.slowRewrite):
		case <-r.Context().Done():
			return
		}
	}
	if strings.Contains(body.Messages[0].Content, "Pick") && m.emptyPick {
		json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{map[string]any{"message": map[string]any{"content": ""}, "finish_reason": "content_filter"}},
		})
		return
	}
	if strings.Contains(body.Messages[0].Content, "Pick") && m.pickReply != "" {
		reply = m.pickReply
	} else if strings.Contains(body.Messages[0].Content, "Pick") {
		if m.failPick {
			http.Error(w, "down", http.StatusBadGateway)
			return
		}
		var picked []int
		for i, part := range strings.Split(user, "\n\n[")[1:] {
			if strings.Contains(strings.ToLower(part), "meal") {
				picked = append(picked, i+1)
			}
		}
		b, _ := json.Marshal(map[string]any{"relevant": picked})
		reply = string(b)
	}
	json.NewEncoder(w).Encode(map[string]any{
		"choices": []any{map[string]any{"message": map[string]any{"content": reply}}},
		"usage":   map[string]any{"prompt_tokens": 100, "completion_tokens": 10},
	})
}

func TestAssistedSearch(t *testing.T) {
	e := testenv.Engine(t)
	src := testenv.Source(t, e, "push", "docs")
	apply(t, e, src.ID,
		doc("1", "Travel policy", "Book flights through the portal. Meals abroad are reimbursed up to a daily limit.", acl.Public),
		doc("2", "Expense guide", "To reimburse meals, attach the receipt within 30 days.", acl.Public),
		doc("3", "Parking", "Visitors use the north garage.", acl.Public),
		doc("4", "Executive meals", "Reimburse meals for the board retreat in the osprey suite.", acl.User("ceo@acme.com")),
	)
	m := &chatModel{}
	srv := httptest.NewServer(http.HandlerFunc(m.serve))
	defer srv.Close()

	p, _ := e.Principal(context.Background(), testenv.Tenant, "staff@acme.com")
	if _, _, err := e.AssistedSearch(context.Background(), testenv.Tenant, p, engine.Request{Query: "travel"}); !errors.Is(err, engine.ErrAssistOff) {
		t.Fatalf("without a model: %v", err)
	}
	e.Assist = &assist.Client{BaseURL: srv.URL, Model: "fake-model"}
	rs, info, err := e.AssistedSearch(context.Background(), testenv.Tenant, p, engine.Request{Query: "what's the travel policy for food?", Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	// The picks first, then what the model left out, in search order.
	if got := titles(rs); !strings.HasPrefix(got, "Travel policy,Expense guide") && !strings.HasPrefix(got, "Expense guide,Travel policy") ||
		!strings.HasSuffix(got, ",Parking") {
		t.Errorf("results: %q", got)
	}
	if info.Model != "fake-model" || info.ModelCalls != 2 || info.PromptTokens != 200 || info.CompletionTokens != 20 ||
		len(info.Queries) != 1 || info.Picked != 2 || info.Candidates < 2 || info.Error != "" {
		t.Errorf("info: %+v", info)
	}
	// The rewrite matches the executive document too, but the model must
	// never see what the person can't.
	for _, prompt := range m.prompts {
		if strings.Contains(prompt, "osprey") || strings.Contains(prompt, "Executive meals") {
			t.Fatal("the model was shown a document the person can't see")
		}
	}

	// A failing pick falls back to the merged results, and says so.
	m.failPick = true
	rs, info, err = e.AssistedSearch(context.Background(), testenv.Tenant, p, engine.Request{Query: "travel", Limit: 5})
	if err != nil || len(rs) == 0 || !strings.Contains(info.Error, "pick failed") {
		t.Errorf("fallback: %q %+v %v", titles(rs), info, err)
	}

	// A reply without the list asked for is a failure, not "nothing fits".
	m.failPick, m.pickReply = false, `{"answer": "none"}`
	rs, info, _ = e.AssistedSearch(context.Background(), testenv.Tenant, p, engine.Request{Query: "travel", Limit: 5})
	if len(rs) == 0 || !strings.Contains(info.Error, "pick failed") {
		t.Errorf("missing list: %q %+v", titles(rs), info)
	}

	// An empty reply says why, from the model's stop reason.
	m.pickReply, m.emptyPick = "", true
	rs, info, _ = e.AssistedSearch(context.Background(), testenv.Tenant, p, engine.Request{Query: "travel", Limit: 5})
	if len(rs) == 0 || info.Error != "pick failed: sent an empty reply (finish reason: content_filter)" {
		t.Errorf("empty reply: %q %+v", titles(rs), info)
	}
	m.emptyPick = false

	// A model that hangs on the rewrite still leaves time for results.
	defer engine.SetAssistTimeouts(200*time.Millisecond, 200*time.Millisecond)()
	m.pickReply, m.slowRewrite = "", 5*time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rs, info, err = e.AssistedSearch(ctx, testenv.Tenant, p, engine.Request{Query: "travel", Limit: 500})
	if err != nil || len(rs) == 0 || !strings.Contains(info.Error, "rewrite failed") || len(rs) > 20 {
		t.Errorf("slow rewrite: %q %+v %v", titles(rs), info, err)
	}

	// Past the cap of assisted searches at once, a search waits, then gives up.
	e.LimitAssist(1)
	m.slowRewrite = 300 * time.Millisecond
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.AssistedSearch(context.Background(), testenv.Tenant, p, engine.Request{Query: "travel"})
	}()
	time.Sleep(50 * time.Millisecond)
	short, cancel2 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel2()
	if _, _, err := e.AssistedSearch(short, testenv.Tenant, p, engine.Request{Query: "travel"}); !errors.Is(err, engine.ErrAssistBusy) {
		t.Errorf("over the cap: %v", err)
	}
	<-done
}

// assist.max_candidates bounds what the model is shown and so what an
// assisted search returns.
func TestAssistCandidatesSetting(t *testing.T) {
	e := testenv.Engine(t)
	src := testenv.Source(t, e, "push", "docs")
	apply(t, e, src.ID,
		doc("1", "Meals one", "Reimburse meals with a receipt.", acl.Public),
		doc("2", "Meals two", "Meals abroad are reimbursed.", acl.Public),
		doc("3", "Meals three", "Team meals need approval.", acl.Public),
	)
	m := &chatModel{}
	srv := httptest.NewServer(http.HandlerFunc(m.serve))
	defer srv.Close()
	e.Assist = &assist.Client{BaseURL: srv.URL, Model: "fake-model"}
	e.Limits.AssistCandidates = 2
	rs, info, err := e.AssistedSearch(context.Background(), testenv.Tenant, acl.Anonymous(), engine.Request{Query: "meals", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 2 || info.Candidates != 2 {
		t.Errorf("%d results from %d candidates, want 2 of 2", len(rs), info.Candidates)
	}
}
