package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/store"
)

func TestSearchLimits(t *testing.T) {
	en := newEnv(t)
	many := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprint("v", i)
		}
		return out
	}
	for name, body := range map[string]map[string]any{
		"long query":   {"query": strings.Repeat("a", maxQueryBytes+1)},
		"many authors": {"query": "payroll", "authors": many(maxFilterValues + 1)},
		"many sources": {"query": "payroll", "sources": many(maxFilterValues + 1)},
	} {
		if r := en.do("POST", "/v1/search", en.service, nil, body); r.status != http.StatusBadRequest {
			t.Errorf("%s: %d %s", name, r.status, r.body)
		}
	}
	// At the limits is fine.
	en.must(en.do("POST", "/v1/search", en.service, nil, map[string]any{"query": strings.Repeat("a", maxQueryBytes),
		"authors": many(maxFilterValues)}), 200, nil)
	// The MCP tool shares the limits.
	if res := en.call(en.service, "", "search", map[string]any{"query": strings.Repeat("a", maxQueryBytes+1)}); res["isError"] != true {
		t.Errorf("long query over MCP: %v", res)
	}
	// A search body is small; padding past 64 KiB is refused unread.
	pad := `{"query": "payroll", "mode": "keyword"` + strings.Repeat(" ", searchMaxBody) + `}`
	if r := en.do("POST", "/v1/search", en.service, nil, pad); r.status != http.StatusRequestEntityTooLarge {
		t.Errorf("a body over 64 KiB: %d %s", r.status, r.body)
	}
}

func TestUnknownRoutesAnswerJSON(t *testing.T) {
	en := newEnv(t)
	for _, c := range []struct {
		method, path string
		status       int
		code, allow  string
	}{
		{"GET", "/nope", 404, "not_found", ""},
		{"GET", "/v1/nope", 404, "not_found", ""},
		{"GET", "/v1/search", 405, "method_not_allowed", "POST"},
		{"PATCH", "/v1/sources/x", 405, "method_not_allowed", "DELETE"},
		{"POST", "/healthz", 405, "method_not_allowed", "GET"},
	} {
		r := en.do(c.method, c.path, en.admin, nil, nil)
		if r.status != c.status || !strings.HasPrefix(r.header.Get("Content-Type"), "application/json") {
			t.Errorf("%s %s: %d %q %s", c.method, c.path, r.status, r.header.Get("Content-Type"), r.body)
			continue
		}
		e, _ := r.json(t)["error"].(map[string]any)
		if e["code"] != c.code || !strings.Contains(r.header.Get("Allow"), c.allow) {
			t.Errorf("%s %s: %s, Allow %q", c.method, c.path, r.body, r.header.Get("Allow"))
		}
	}
}

func TestReadiness(t *testing.T) {
	en := newEnv(t)
	en.must(en.do("GET", "/readyz", "", nil, nil), 200, nil)
	// With the database gone, the server is alive but not ready.
	en.e.Store.(*store.Store).Close()
	if r := en.do("GET", "/readyz", "", nil, nil); r.status != http.StatusServiceUnavailable {
		t.Errorf("readyz without a database: %d %s", r.status, r.body)
	}
	en.must(en.do("GET", "/healthz", "", nil, nil), 200, nil)
}

// Close cancels the syncs an admin asked for and waits for them, so the
// store is not closed under a run that still holds its lease.
func TestCloseStopsSyncs(t *testing.T) {
	en := newEnv(t)
	var src struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "block", "name": "slow"}), 201, &src)
	en.must(en.do("POST", "/v1/sources/"+src.ID+"/sync", en.admin, nil, nil), 202, nil)
	deadline := time.Now().Add(5 * time.Second)
	for !mustSource(t, en, src.ID).Syncing {
		if time.Now().After(deadline) {
			t.Fatal("the sync did not start")
		}
		time.Sleep(20 * time.Millisecond)
	}
	en.api.Close()
	if got := mustSource(t, en, src.ID); got.Syncing {
		t.Errorf("Close returned with the sync still holding its lease: %+v", got)
	}
	// After Close, requests are turned away rather than served.
	if r := en.do("GET", "/v1/sources", en.admin, nil, nil); r.status != http.StatusServiceUnavailable {
		t.Errorf("a request after Close: %d %s", r.status, r.body)
	}
}

// Closing the search log writes what it holds, however long until the
// next flush.
func TestSearchLogFlushesOnClose(t *testing.T) {
	e := testenv.Engine(t)
	a := e.Store.(store.Activity)
	l := newSearchLogger(a, 24*time.Hour, time.Hour, testenv.Logger())
	l.add(testenv.Tenant, store.SearchEntry{At: time.Now().UTC(), Query: "kept", Mode: "hybrid", Via: "api"})
	l.close()
	got, err := a.SearchLog(context.Background(), testenv.Tenant, time.Now().Add(-time.Hour), 10)
	if err != nil || len(got) != 1 || got[0].Query != "kept" {
		t.Fatalf("search log after close: %+v %v", got, err)
	}
}
