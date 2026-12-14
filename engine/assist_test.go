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

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/assist"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testenv"
)

// chatModel is a fake chat model: it rewrites any question into "reimburse
// meals", and picks the documents whose text holds "meal", recording every
// prompt it was sent.
type chatModel struct {
	mu       sync.Mutex
	prompts  []string
	failPick bool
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
	if strings.Contains(body.Messages[0].Content, "Pick") {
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
	if titles(rs) != "Travel policy,Expense guide" && titles(rs) != "Expense guide,Travel policy" {
		t.Errorf("results: %q", titles(rs))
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
}
