package api

import (
	"net/http"
	"strconv"
	"testing"
	"time"
)

func TestRateLimiter(t *testing.T) {
	if ok, _ := newRateLimiter(0).allow("a"); !ok {
		t.Fatal("no limit refused a request")
	}
	l := newRateLimiter(2)
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }
	for i := range 2 {
		if ok, _ := l.allow("a"); !ok {
			t.Fatalf("request %d of 2 refused", i+1)
		}
	}
	ok, wait := l.allow("a")
	if ok || wait != 30*time.Second {
		t.Fatalf("third request: allowed %v, wait %v; want refused for 30s", ok, wait)
	}
	if ok, _ := l.allow("b"); !ok {
		t.Fatal("another token shares the bucket")
	}
	now = now.Add(30 * time.Second)
	if ok, _ := l.allow("a"); !ok {
		t.Fatal("refused after refilling")
	}
	// Idle buckets are forgotten.
	now = now.Add(2 * time.Minute)
	l.allow("c")
	if _, kept := l.buckets["a"]; kept || len(l.buckets) != 1 {
		t.Errorf("buckets after a sweep: %v", l.buckets)
	}
}

// limits.requests_per_minute and assist.requests_per_minute, per token.
func TestRateLimits(t *testing.T) {
	en := newEnv(t, func(d *Deps) { d.RequestsPerMinute, d.AssistRequestsPerMinute = 3, 1 })
	search := func(tok string, assist bool) response {
		return en.do("POST", "/v1/search", tok, nil, map[string]any{"query": "payroll", "assist": assist})
	}
	// The first assisted search is refused for want of a model, the second
	// for its rate.
	if r := search(en.service, true); r.status != http.StatusBadRequest {
		t.Fatalf("assisted search: %d %s", r.status, r.body)
	}
	if r := search(en.service, true); r.status != http.StatusTooManyRequests || r.json(t)["error"].(map[string]any)["code"] != "assist_rate_limited" {
		t.Fatalf("second assisted search: %d %s", r.status, r.body)
	}
	if r := search(en.service, false); r.status != http.StatusOK {
		t.Fatalf("third request: %d %s", r.status, r.body)
	}
	r := search(en.service, false)
	if r.status != http.StatusTooManyRequests {
		t.Fatalf("fourth request: %d %s", r.status, r.body)
	}
	if secs, err := strconv.Atoi(r.header.Get("Retry-After")); err != nil || secs < 1 || secs > 20 {
		t.Errorf("Retry-After %q", r.header.Get("Retry-After"))
	}
	// Other tokens have their own budget, over MCP too.
	if r := search(en.user, false); r.status != http.StatusOK {
		t.Errorf("another token: %d %s", r.status, r.body)
	}
	// MCP requests are refused before the tool runs.
	if r := en.do("POST", "/mcp", en.service, nil, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}); r.status != http.StatusTooManyRequests {
		t.Errorf("MCP over the limit: %d %s", r.status, r.body)
	}
}
