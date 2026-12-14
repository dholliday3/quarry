package assist

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// fakeModel answers chat completions with reply, recording the requests.
func fakeModel(t *testing.T, status int, reply string) (*Client, *[]string) {
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer k" {
			http.Error(w, "wrong path or key", http.StatusBadRequest)
			return
		}
		var body struct {
			Model    string `json:"model"`
			Messages []struct{ Role, Content string }
		}
		json.NewDecoder(r.Body).Decode(&body)
		seen = append(seen, body.Messages[len(body.Messages)-1].Content)
		if status != 200 {
			http.Error(w, "down", status)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{map[string]any{"message": map[string]any{"role": "assistant", "content": reply}}},
			"usage":   map[string]any{"prompt_tokens": 120, "completion_tokens": 15},
		})
	}))
	t.Cleanup(srv.Close)
	return &Client{BaseURL: srv.URL + "/v1/", Model: "m", APIKey: "k"}, &seen
}

func TestRewrite(t *testing.T) {
	c, seen := fakeModel(t, 200, "Sure:\n```json\n{\"queries\": [\"travel policy\", \"Travel Policy\", \"expenses abroad\", \"  per   diem \", \"flights\", \"hotels\"]}\n```")
	qs, u, err := c.Rewrite(context.Background(), "what's our travel policy?")
	if err != nil || !slices.Equal(qs, []string{"travel policy", "expenses abroad", "per diem"}) {
		t.Fatalf("%q %v", qs, err)
	}
	if u.Calls != 1 || u.PromptTokens != 120 || u.CompletionTokens != 15 {
		t.Errorf("usage %+v", u)
	}
	if !strings.Contains((*seen)[0], "what's our travel policy?") {
		t.Errorf("question not sent: %q", (*seen)[0])
	}
}

func TestPick(t *testing.T) {
	c, seen := fakeModel(t, 200, `{"relevant": [3, 1, 3, 9, 0, "x"]}`)
	docs := []Doc{{"A", "alpha"}, {"B", "beta"}, {"C", strings.Repeat("gamma ", 1000)}}
	picked, _, err := c.Pick(context.Background(), "q", docs)
	if err != nil || !slices.Equal(picked, []int{2, 0}) {
		t.Fatalf("%v %v", picked, err)
	}
	if len((*seen)[0]) > 3000 {
		t.Errorf("a long document was sent whole: %d bytes", len((*seen)[0]))
	}
	if picked, u, err := c.Pick(context.Background(), "q", nil); picked != nil || u.Calls != 0 || err != nil {
		t.Error("no documents should mean no call")
	}
}

func TestModelErrors(t *testing.T) {
	c, _ := fakeModel(t, 503, "")
	if _, _, err := c.Rewrite(context.Background(), "q"); err == nil {
		t.Error("a failing model should fail")
	}
	c, _ = fakeModel(t, 200, "I can't help with that.")
	if _, _, err := c.Pick(context.Background(), "q", []Doc{{"A", "a"}}); err == nil {
		t.Error("a reply without JSON should fail")
	}
}
