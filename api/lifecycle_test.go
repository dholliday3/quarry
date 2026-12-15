package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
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

// The limits.* settings change the search limits, over REST and MCP.
func TestSearchLimitSettings(t *testing.T) {
	en := newEnv(t, func(d *Deps) {
		d.Limits = Limits{MaxQueryBytes: 10, MaxFilterValues: 1, SearchBodyBytes: 2048}
	})
	for name, body := range map[string]map[string]any{
		"long query":  {"query": strings.Repeat("a", 11)},
		"two authors": {"query": "payroll", "authors": []string{"a", "b"}},
		"two sources": {"query": "payroll", "sources": []string{"a", "b"}},
	} {
		if r := en.do("POST", "/v1/search", en.service, nil, body); r.status != http.StatusBadRequest {
			t.Errorf("%s: %d %s", name, r.status, r.body)
		}
	}
	en.must(en.do("POST", "/v1/search", en.service, nil, map[string]any{"query": strings.Repeat("a", 10), "authors": []string{"a"}}), 200, nil)
	if res := en.call(en.service, "", "search", map[string]any{"query": strings.Repeat("a", 11)}); res["isError"] != true {
		t.Errorf("long query over MCP: %v", res)
	}
	pad := `{"query": "payroll"` + strings.Repeat(" ", 2048) + `}`
	if r := en.do("POST", "/v1/search", en.service, nil, pad); r.status != http.StatusRequestEntityTooLarge {
		t.Errorf("a body over 2048 bytes: %d %s", r.status, r.body)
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

// A sync asked for once Close has begun is refused with 503, not accepted
// with a 202 for a run that never starts.
func TestSyncAfterCloseIsRefused(t *testing.T) {
	en := newEnv(t)
	var src struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "block", "name": "slow"}), 201, &src)
	// The request is already past the server's own gate when Close starts,
	// so call the handler directly.
	en.api.Close()
	req := httptest.NewRequest("POST", "/v1/sources/"+src.ID+"/sync", nil)
	req.SetPathValue("id", src.ID)
	rec := httptest.NewRecorder()
	err := en.api.s.syncSource(rec, req, &caller{tenant: testenv.Tenant, kind: model.Admin})
	var apiErr *apiError
	if !errors.As(err, &apiErr) || apiErr.status != http.StatusServiceUnavailable || apiErr.code != "shutting_down" {
		t.Fatalf("a sync after Close: %v, wrote %d %s", err, rec.Code, rec.Body)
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

// stuckActivity is a database that never finishes writing the search log.
type stuckActivity struct{ store.Activity }

func (stuckActivity) LogSearches(ctx context.Context, _ string, _ []store.SearchEntry) error {
	<-ctx.Done()
	return ctx.Err()
}

// Closing the search log waits on a stuck database only for its grace, so
// shutdown still fits in Docker's stop timeout.
func TestSearchLogCloseIsBounded(t *testing.T) {
	l := newSearchLogger(stuckActivity{}, 24*time.Hour, time.Hour, testenv.Logger())
	l.closeGrace = 100 * time.Millisecond
	l.add(testenv.Tenant, store.SearchEntry{At: time.Now().UTC(), Query: "stuck", Mode: "hybrid", Via: "api"})
	start := time.Now()
	l.close()
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("closing the search log took %s", took)
	}
}
