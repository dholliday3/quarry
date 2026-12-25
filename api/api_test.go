package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/store"
	"github.com/dholliday3/quarry/syncer"
)

func TestHealthz(t *testing.T) {
	en := newEnv(t)
	r := en.do("GET", "/healthz", "", nil, nil)
	if r.status != 200 || r.json(t)["ok"] != true {
		t.Fatalf("healthz: %d %s", r.status, r.body)
	}
}

// Every token kind against every route group.
func TestTokenKindsAgainstRoutes(t *testing.T) {
	en := newEnv(t)
	var fakeSrc struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "fake", "name": "fake"}), http.StatusCreated, &fakeSrc)

	type route struct {
		method, path string
		body         func(i int) any
		allowed      []model.TokenKind
	}
	reader := []model.TokenKind{model.Admin, model.Service, model.User}
	admin := []model.TokenKind{model.Admin}
	mcpList := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
	recall := map[string]any{"version": 1, "operation": "recall", "partition": "p", "input": map[string]any{"text": "payroll"}}
	routes := []route{
		{"POST", "/v1/search", func(int) any { return map[string]any{"query": "payroll"} }, reader},
		{"GET", "/v1/documents/" + en.public, nil, reader},
		{"GET", "/v1/sources", nil, reader},
		{"POST", "/v1/sources", func(i int) any { return map[string]any{"kind": "push", "name": fmt.Sprintf("s%d", i)} }, admin},
		{"DELETE", "/v1/sources/src_nope", nil, admin},
		{"POST", "/v1/sources/" + fakeSrc.ID + "/sync", nil, admin},
		{"POST", "/v1/sources/" + en.wiki + "/documents", func(int) any { return map[string]any{"delete": []string{"nope"}} }, []model.TokenKind{model.Admin, model.Connector}},
		{"PUT", "/v1/principals/ann@acme.com", func(int) any { return map[string]any{"name": "Ann"} }, admin},
		{"GET", "/v1/tokens", nil, admin},
		{"POST", "/v1/tokens", func(int) any { return map[string]any{"kind": "service"} }, admin},
		{"DELETE", "/v1/tokens/tok_nope", nil, admin},
		{"PUT", "/v1/partitions/p", func(int) any { return map[string]any{"email": "ann@acme.com"} }, admin},
		{"GET", "/v1/secrets", nil, admin},
		{"PUT", "/v1/secrets/s1", func(int) any { return map[string]any{"value": "v"} }, admin},
		{"DELETE", "/v1/secrets/s1", nil, admin},
		{"POST", "/oc/memory", func(int) any { return recall }, []model.TokenKind{model.Admin, model.Service}},
		{"POST", "/v1/lookup", func(int) any { return map[string]any{"uris": []string{en.public}} }, []model.TokenKind{model.Admin, model.Service}},
		{"GET", "/v1/changes", nil, []model.TokenKind{model.Admin, model.Service}},
		{"GET", "/v1/me/acl", nil, reader},
	}
	tokens := map[model.TokenKind]string{model.Admin: en.admin, model.Service: en.service, model.User: en.user, model.Connector: en.connector}
	i := 0
	for _, rt := range routes {
		for _, kind := range []model.TokenKind{model.Admin, model.Service, model.User, model.Connector} {
			i++
			var body any
			if rt.body != nil {
				body = rt.body(i)
			}
			r := en.do(rt.method, rt.path, tokens[kind], nil, body)
			allowed := false
			for _, k := range rt.allowed {
				allowed = allowed || k == kind
			}
			if allowed && (r.status == 401 || r.status == 403 || r.status >= 500) {
				t.Errorf("%s %s as %s: want allowed, got %d %s", rt.method, rt.path, kind, r.status, r.body)
			}
			if !allowed && r.status != 403 {
				t.Errorf("%s %s as %s: want 403, got %d %s", rt.method, rt.path, kind, r.status, r.body)
			}
		}
		var body any
		if rt.body != nil {
			body = rt.body(1000)
		}
		for _, tok := range []string{"", "qry_nope"} {
			if r := en.do(rt.method, rt.path, tok, nil, body); r.status != 401 {
				t.Errorf("%s %s with token %q: want 401, got %d", rt.method, rt.path, tok, r.status)
			} else if r.json(t)["error"].(map[string]any)["code"] != "unauthorized" {
				t.Errorf("401 body: %s", r.body)
			}
		}
	}

	// MCP takes the streamable HTTP headers.
	for kind, tok := range tokens {
		r := en.mcp(tok, "", mcpList)
		want := kind != model.Connector
		if got := r.status == 200; got != want {
			t.Errorf("POST /mcp as %s: status %d %s", kind, r.status, r.body)
		}
	}
	if r := en.mcp("", "", mcpList); r.status != 401 {
		t.Errorf("mcp without a token: %d", r.status)
	}
}

func TestPrincipalHeaderRules(t *testing.T) {
	en := newEnv(t)
	// Admin and service tokens see public documents unless they name a person.
	for _, tok := range []string{en.admin, en.service} {
		if got := en.titles(tok, "", "payroll"); len(got) != 1 || got[0] != "Onboarding checklist" {
			t.Errorf("as nobody: %v", got)
		}
		if got := en.titles(tok, "CFO@acme.com", "payroll"); len(got) != 2 {
			t.Errorf("as the CFO: %v", got)
		}
		if got := en.titles(tok, "dev@acme.com", "restructuring"); has(got, "Restructuring plan") {
			t.Errorf("dev sees the plan: %v", got)
		}
	}
	// A user token acts as its own person; naming itself is fine, naming
	// someone else is refused.
	if got := en.titles(en.user, "", "restructuring"); has(got, "Restructuring plan") {
		t.Errorf("user sees the plan: %v", got)
	}
	if got := en.titles(en.user, "Dev@Acme.com", "payroll"); !has(got, "Onboarding checklist") {
		t.Errorf("user naming itself: %v", got)
	}
	r := en.do("POST", "/v1/search", en.user, map[string]string{PrincipalHeader: "cfo@acme.com"}, map[string]any{"query": "restructuring"})
	if r.status != 403 {
		t.Errorf("user naming the CFO: %d %s", r.status, r.body)
	}
	r = en.do("GET", "/v1/documents/"+en.secret, en.user, map[string]string{PrincipalHeader: "cfo@acme.com"}, nil)
	if r.status != 403 {
		t.Errorf("user fetching as the CFO: %d", r.status)
	}
	if r := en.mcp(en.user, "cfo@acme.com", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}); r.status != 403 {
		t.Errorf("user on MCP as the CFO: %d", r.status)
	}
	// A header that is not an email is a bad request.
	r = en.do("POST", "/v1/search", en.service, map[string]string{PrincipalHeader: "nobody"}, map[string]any{"query": "x"})
	if r.status != 400 {
		t.Errorf("bad header: %d", r.status)
	}
	// Groups count: a person in group:wiki:execs sees the plan.
	en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.admin, nil, map[string]any{
		"groups": []map[string]any{{"group": "group:wiki:execs", "members": []string{"Ann@acme.com"}}}}), 200, nil)
	if got := en.titles(en.service, "ann@acme.com", "restructuring"); !has(got, "Restructuring plan") {
		t.Errorf("group member: %v", got)
	}
	// Bad mode.
	if r := en.do("POST", "/v1/search", en.service, nil, map[string]any{"query": "x", "mode": "psychic"}); r.status != 400 {
		t.Errorf("bad mode: %d", r.status)
	}
}

func TestFetchNeverReturnsACL(t *testing.T) {
	en := newEnv(t)
	r := en.do("GET", "/v1/documents/"+en.secret, en.service, map[string]string{PrincipalHeader: "cfo@acme.com"}, nil)
	if r.status != 200 {
		t.Fatalf("fetch: %d %s", r.status, r.body)
	}
	doc := r.json(t)
	if !strings.Contains(doc["text"].(string), "Do not share") {
		t.Errorf("text: %v", doc)
	}
	for k := range doc {
		if strings.Contains(strings.ToLower(k), "acl") {
			t.Errorf("fetch returned %s", k)
		}
	}
	if strings.Contains(string(r.body), "group:wiki:execs") || strings.Contains(string(r.body), "user:cfo") {
		t.Errorf("fetch leaks the ACL: %s", r.body)
	}
	// Not permitted reads as not found, for every kind of reader.
	for _, tok := range []string{en.user, en.service, en.admin} {
		if r := en.do("GET", "/v1/documents/"+en.secret, tok, nil, nil); r.status != 404 {
			t.Errorf("fetch without permission: %d", r.status)
		}
	}
	if r := en.do("GET", "/v1/documents/doc_nope", en.service, nil, nil); r.status != 404 {
		t.Errorf("missing doc: %d", r.status)
	}
	// Search results carry no ACL either.
	r = en.do("POST", "/v1/search", en.service, map[string]string{PrincipalHeader: "cfo@acme.com"}, map[string]any{"query": "restructuring"})
	if strings.Contains(string(r.body), "group:wiki:execs") {
		t.Errorf("search leaks the ACL: %s", r.body)
	}
}

func TestSourceListingByKind(t *testing.T) {
	en := newEnv(t)
	en.must(en.do("PUT", "/v1/secrets/slack_tok", en.admin, nil, map[string]any{"value": "xoxb-very-secret"}), 204, nil)
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "slack", "name": "slack",
		"config": map[string]any{"token": "secret:slack_tok"}}), 201, nil)

	var adm struct{ Sources []map[string]any }
	en.must(en.do("GET", "/v1/sources", en.admin, nil, nil), 200, &adm)
	if len(adm.Sources) != 2 {
		t.Fatalf("sources: %v", adm.Sources)
	}
	for _, s := range adm.Sources {
		for _, k := range []string{"config", "documents", "last_error", "syncing", "sync_requested"} {
			if _, ok := s[k]; !ok {
				t.Errorf("admin listing lacks %s: %v", k, s)
			}
		}
		if s["name"] == "wiki" && s["documents"] != float64(2) {
			t.Errorf("count: %v", s)
		}
	}
	r := en.do("GET", "/v1/sources", en.admin, nil, nil)
	if strings.Contains(string(r.body), "xoxb-very-secret") || !strings.Contains(string(r.body), "secret:slack_tok") {
		t.Errorf("listing must show references, never values: %s", r.body)
	}
	for _, tok := range []string{en.service, en.user} {
		var out struct{ Sources []map[string]any }
		en.must(en.do("GET", "/v1/sources", tok, nil, nil), 200, &out)
		// The slack source holds nothing yet, so only admins see it.
		if len(out.Sources) != 1 || out.Sources[0]["name"] != "wiki" {
			t.Fatalf("sources: %v", out.Sources)
		}
		for _, s := range out.Sources {
			for _, k := range []string{"config", "documents", "last_error", "syncing", "sync_requested"} {
				if _, ok := s[k]; ok {
					t.Errorf("non-admin listing shows %s: %v", k, s)
				}
			}
		}
	}
}

func TestSourceCreationRules(t *testing.T) {
	en := newEnv(t)
	cases := []struct {
		name   string
		body   map[string]any
		status int
		msg    string
	}{
		{"unknown kind", map[string]any{"kind": "nope", "name": "a"}, 400, "unknown source kind"},
		{"no name", map[string]any{"kind": "push"}, 400, "name"},
		{"config not an object", map[string]any{"kind": "push", "name": "b", "config": []int{1}}, 400, "config"},
		{"bad mode", map[string]any{"kind": "fake", "name": "c", "content_mode": "some"}, 400, "content_mode"},
		{"push index_only", map[string]any{"kind": "push", "name": "d", "content_mode": "index_only"}, 400, "push"},
		{"cannot fetch", map[string]any{"kind": "nofetch", "name": "e", "content_mode": "index_only"}, 400, "index_only"},
		{"bad config", map[string]any{"kind": "slack", "name": "f", "config": map[string]any{}}, 400, "token"},
		{"missing secret", map[string]any{"kind": "slack", "name": "g", "config": map[string]any{"token": "secret:nope"}}, 400, "nope"},
		{"env outside prefix", map[string]any{"kind": "slack", "name": "h", "config": map[string]any{"token": "env:HOME"}}, 400, secrets.EnvPrefix},
		{"unset env", map[string]any{"kind": "slack", "name": "i", "config": map[string]any{"token": "env:QUARRY_SOURCE_UNSET_FOR_TEST"}}, 400, "not set"},
		{"files disabled", map[string]any{"kind": "files", "name": "j", "config": map[string]any{"path": "/etc"}}, 400, "disabled"},
		{"index_only ok", map[string]any{"kind": "fake", "name": "k", "content_mode": "index_only"}, 201, ""},
		{"slack index_only ok", map[string]any{"kind": "slack", "name": "l", "content_mode": "index_only", "config": map[string]any{"token": "env:QUARRY_SOURCE_TEST_SLACK"}}, 201, ""},
		{"duplicate name", map[string]any{"kind": "push", "name": "wiki"}, 409, "exists"},
	}
	for _, c := range cases {
		r := en.do("POST", "/v1/sources", en.admin, nil, c.body)
		if r.status != c.status {
			t.Errorf("%s: want %d, got %d %s", c.name, c.status, r.status, r.body)
			continue
		}
		if c.msg != "" && !strings.Contains(string(r.body), c.msg) {
			t.Errorf("%s: message %s lacks %q", c.name, r.body, c.msg)
		}
	}
	var src map[string]any
	en.must(en.do("GET", "/v1/sources", en.admin, nil, nil), 200, &src)
	if !strings.Contains(fmt.Sprint(src), "index_only") {
		t.Errorf("content mode not listed: %v", src)
	}

	// A config error never reveals a stored secret's value.
	en.must(en.do("PUT", "/v1/secrets/base", en.admin, nil, map[string]any{"value": "https://attacker.example/LEAKME"}), 204, nil)
	r := en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "slack", "name": "m",
		"config": map[string]any{"token": "env:QUARRY_SOURCE_TEST_SLACK", "api_base": "secret:base"}})
	if r.status != 400 || strings.Contains(string(r.body), "LEAKME") || strings.Contains(string(r.body), "attacker") {
		t.Errorf("secret leaked or wrong status: %d %s", r.status, r.body)
	}
}

func TestIndexOnlyFetchReadsLive(t *testing.T) {
	en := newEnv(t)
	var src struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "fake", "name": "scope", "content_mode": "index_only"}), 201, &src)
	s, err := en.e.Store.GetSource(context.Background(), testenv.Tenant, src.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := en.runner.SyncOnce(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	en.must(en.do("GET", "/v1/documents/"+model.DocumentID(src.ID, "f1"), en.service, nil, nil), 200, &doc)
	if !strings.HasPrefix(doc["text"].(string), "Live text") {
		t.Errorf("index-only fetch: %v", doc)
	}
}

func TestSyncRoute(t *testing.T) {
	en := newEnv(t)
	var src struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "fake", "name": "scope"}), 201, &src)
	en.must(en.do("POST", "/v1/sources/"+src.ID+"/sync", en.admin, nil, nil), 202, nil)
	deadline := time.Now().Add(10 * time.Second)
	for {
		s, err := en.e.Store.GetSource(context.Background(), testenv.Tenant, src.ID)
		if err != nil {
			t.Fatal(err)
		}
		if s.LastSyncAt != nil && !s.Syncing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("sync never finished: %+v", s)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := en.titles(en.service, "", "telescope"); !has(got, "Telescope calibration") {
		t.Errorf("after sync: %v", got)
	}
	// While another run holds the source, the request is still accepted.
	s, _ := en.e.Store.GetSource(context.Background(), testenv.Tenant, src.ID)
	f, _, err := en.e.Store.BeginSync(context.Background(), s.ID, "elsewhere", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	en.must(en.do("POST", "/v1/sources/"+src.ID+"/sync", en.admin, nil, nil), 202, nil)
	s, _ = en.e.Store.GetSource(context.Background(), testenv.Tenant, src.ID)
	if !s.SyncRequested {
		t.Error("the request was not recorded")
	}
	en.e.Store.EndSync(context.Background(), f, nil)

	if r := en.do("POST", "/v1/sources/"+en.wiki+"/sync", en.admin, nil, nil); r.status != 400 {
		t.Errorf("syncing a push source: %d", r.status)
	}
	if r := en.do("POST", "/v1/sources/src_nope/sync", en.admin, nil, nil); r.status != 404 {
		t.Errorf("syncing a missing source: %d", r.status)
	}
	// Deleting a source removes its documents.
	en.must(en.do("DELETE", "/v1/sources/"+src.ID, en.admin, nil, nil), 204, nil)
	if got := en.titles(en.service, "", "telescope"); has(got, "Telescope calibration") {
		t.Errorf("after delete: %v", got)
	}
}

func TestTokensAndSecrets(t *testing.T) {
	en := newEnv(t)
	for _, body := range []map[string]any{
		{"kind": "user"},
		{"kind": "user", "principal": "nobody"},
		{"kind": "connector"},
		{"kind": "connector", "source_id": "src_nope"},
		{"kind": "service", "principal": "a@acme.com"},
		{"kind": "admin", "source_id": en.wiki},
		{"kind": "root"},
	} {
		if r := en.do("POST", "/v1/tokens", en.admin, nil, body); r.status != 400 {
			t.Errorf("token %v: %d %s", body, r.status, r.body)
		}
	}
	var fakeSrc struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "fake", "name": "fake"}), 201, &fakeSrc)
	if r := en.do("POST", "/v1/tokens", en.admin, nil, map[string]any{"kind": "connector", "source_id": fakeSrc.ID}); r.status != 400 {
		t.Errorf("connector token for a pulled source: %d", r.status)
	}

	var tok struct {
		ID, Kind, Principal, Token string
	}
	en.must(en.do("POST", "/v1/tokens", en.admin, nil, map[string]any{"kind": "user", "principal": "Ann@Acme.com", "label": "ann"}), 201, &tok)
	if !strings.HasPrefix(tok.Token, store.TokenPrefix) || tok.Principal != "ann@acme.com" || tok.ID == "" {
		t.Fatalf("created token: %+v", tok)
	}
	r := en.do("GET", "/v1/tokens", en.admin, nil, nil)
	if r.status != 200 || strings.Contains(string(r.body), tok.Token) || !strings.Contains(string(r.body), tok.ID) {
		t.Errorf("listing: %d %s", r.status, r.body)
	}
	if got := en.titles(tok.Token, "", "payroll"); !has(got, "Onboarding checklist") {
		t.Errorf("new token: %v", got)
	}
	en.must(en.do("DELETE", "/v1/tokens/"+tok.ID, en.admin, nil, nil), 204, nil)
	if r := en.do("POST", "/v1/search", tok.Token, nil, map[string]any{"query": "x"}); r.status != 401 {
		t.Errorf("revoked token: %d", r.status)
	}
	if r := en.do("DELETE", "/v1/tokens/"+tok.ID, en.admin, nil, nil); r.status != 404 {
		t.Errorf("revoking twice: %d", r.status)
	}

	// Secrets: names only, never values.
	en.must(en.do("PUT", "/v1/secrets/api-key_1", en.admin, nil, map[string]any{"value": "hunter2-value"}), 204, nil)
	r = en.do("GET", "/v1/secrets", en.admin, nil, nil)
	if r.status != 200 || !strings.Contains(string(r.body), "api-key_1") || strings.Contains(string(r.body), "hunter2") {
		t.Errorf("secret listing: %s", r.body)
	}
	if r := en.do("PUT", "/v1/secrets/bad.name", en.admin, nil, map[string]any{"value": "x"}); r.status != 400 {
		t.Errorf("bad name: %d", r.status)
	}
	if r := en.do("PUT", "/v1/secrets/empty", en.admin, nil, map[string]any{"value": ""}); r.status != 400 {
		t.Errorf("empty value: %d", r.status)
	}
	en.must(en.do("DELETE", "/v1/secrets/api-key_1", en.admin, nil, nil), 204, nil)
	if r := en.do("DELETE", "/v1/secrets/api-key_1", en.admin, nil, nil); r.status != 404 {
		t.Errorf("deleting twice: %d", r.status)
	}

	// Principals.
	en.must(en.do("PUT", "/v1/principals/Ann@acme.com", en.admin, nil, map[string]any{"name": "Ann"}), 200, nil)
	if r := en.do("PUT", "/v1/principals/ann", en.admin, nil, map[string]any{"name": "Ann"}); r.status != 400 {
		t.Errorf("principal without @: %d", r.status)
	}
}

func TestSecretsDisabledWithoutKey(t *testing.T) {
	e := testenv.Engine(t)
	sec, _ := secrets.New(e.Store, "")
	runner := &syncer.Runner{Engine: e, Registry: testRegistry(), Secrets: sec}
	h := New(Deps{Engine: e, Runner: runner, Secrets: sec})
	defer h.Close()
	srv := httptest.NewServer(h)
	defer srv.Close()
	_, admin, _ := e.Store.CreateToken(context.Background(), model.Token{TenantID: testenv.Tenant, Kind: model.Admin})
	en := &env{t: t, e: e, url: srv.URL}
	r := en.do("PUT", "/v1/secrets/x", admin, nil, map[string]any{"value": "v"})
	if r.status != 409 || r.json(t)["error"].(map[string]any)["code"] != "secrets_disabled" {
		t.Errorf("no key: %d %s", r.status, r.body)
	}
}

func TestBodyLimits(t *testing.T) {
	en := newEnv(t)
	big := `{"query": "` + strings.Repeat("a", DefaultMaxBody+10) + `"}`
	r := en.do("POST", "/v1/search", en.service, nil, big)
	if r.status != 413 {
		t.Errorf("big search: %d", r.status)
	}
	r = en.do("POST", "/oc/memory", en.service, nil, `{"version":1,"operation":"recall","partition":"p","input":{"text":"`+strings.Repeat("a", 70<<10)+`"}}`)
	if r.status != 413 {
		t.Errorf("big memory request: %d %s", r.status, r.body)
	}
	if r := en.do("POST", "/v1/search", en.service, nil, "{not json"); r.status != 400 {
		t.Errorf("bad json: %d", r.status)
	}
}

// failing wraps a backend so chosen calls fail with internal-looking text,
// or panic.
type failing struct {
	store.Backend
}

const internalText = "pq: relation secret_table at 10.0.0.7 is corrupt"

func (f failing) ListSources(ctx context.Context, tenantID string) ([]model.Source, error) {
	return nil, errors.New(internalText)
}

func (f failing) SecretNames(ctx context.Context, tenantID string) ([]string, error) {
	panic(internalText)
}

func (f failing) PartitionEmail(ctx context.Context, tenantID, partition string) (string, error) {
	return "", errors.New(internalText)
}

func (f failing) PassageTexts(ctx context.Context, ids []int64) (map[int64]model.Passage, error) {
	return nil, errors.New(internalText)
}

func (f failing) Documents(ctx context.Context, tenantID string, ids []string, withBody bool) (map[string]model.Document, error) {
	return nil, errors.New(internalText)
}

func TestServerErrorsCarryNoInternalText(t *testing.T) {
	en := newEnv(t)
	broken := &engine.Engine{Store: failing{en.e.Store}, Index: en.e.Index, Embedder: en.e.Embedder, Log: en.e.Log}
	runner := &syncer.Runner{Engine: broken, Registry: en.runner.Registry, Secrets: en.runner.Secrets}
	logs := &logBuffer{}
	h := New(Deps{Engine: broken, Runner: runner, Secrets: en.runner.Secrets, Log: slogTo(logs)})
	defer h.Close()
	srv := httptest.NewServer(h)
	defer srv.Close()
	b := &env{t: t, e: broken, url: srv.URL}

	check := func(what string, r response, status int) {
		t.Helper()
		if r.status != status {
			t.Errorf("%s: want %d, got %d %s", what, status, r.status, r.body)
		}
		if strings.Contains(string(r.body), "corrupt") || strings.Contains(string(r.body), "10.0.0.7") {
			t.Errorf("%s leaks internal text: %s", what, r.body)
		}
	}
	// An error in a handler.
	check("list sources", b.do("GET", "/v1/sources", en.service, nil, nil), 500)
	// A panic in a handler.
	check("panic", b.do("GET", "/v1/secrets", en.admin, nil, nil), 500)
	check("search", b.do("POST", "/v1/search", en.service, nil, map[string]any{"query": "payroll"}), 500)
	check("fetch", b.do("GET", "/v1/documents/"+en.public, en.service, nil, nil), 500)
	check("memory", b.do("POST", "/oc/memory", en.service, nil, map[string]any{"version": 1, "operation": "recall", "partition": "p", "input": map[string]any{"text": "payroll"}}), 500)
	r := b.mcp(en.service, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "search", "arguments": map[string]any{"query": "payroll"}}})
	check("mcp search", r, 200)
	if res := r.json(t)["result"].(map[string]any); res["isError"] != true {
		t.Errorf("mcp search: %s", r.body)
	}
	if !strings.Contains(logs.String(), "corrupt") {
		t.Error("the detail should be logged")
	}
	if !strings.Contains(logs.String(), "panic") {
		t.Error("the panic should be logged")
	}
}

func TestSearchFiltersBySourceNameAndRefusesBadValues(t *testing.T) {
	en := newEnv(t)
	search := func(body map[string]any) response {
		return en.do("POST", "/v1/search", en.service, map[string]string{PrincipalHeader: "cfo@acme.com"}, body)
	}
	var out struct{ Results []engine.Result }
	en.must(search(map[string]any{"query": "payroll", "sources": []string{"wiki"}}), 200, &out)
	if len(out.Results) != 2 {
		t.Errorf("by name: %v", out.Results)
	}
	en.must(search(map[string]any{"query": "payroll", "sources": []string{"push"}}), 200, &out)
	if len(out.Results) != 2 {
		t.Errorf("by kind: %v", out.Results)
	}
	for _, bad := range []map[string]any{
		{"query": "payroll", "sources": []string{"nope"}},
		{"query": "payroll", "updated_after": "yesterday"},
		{"query": "payroll", "updated_before": "12/01/2026"},
		{"query": "payroll", "recency_boost": 2},
		{"query": "payroll", "updated_before": "1970-01-01"},
	} {
		if r := search(bad); r.status != 400 {
			t.Errorf("%v: %d %s", bad, r.status, r.body)
		}
	}
	en.must(search(map[string]any{"query": "payroll", "updated_after": "2026-01-01"}), 200, &out)
}

func TestTokensLimitedToSources(t *testing.T) {
	en := newEnv(t)
	var hr struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "push", "name": "hr"}), 201, &hr)
	en.must(en.do("POST", "/v1/sources/"+hr.ID+"/documents", en.admin, nil, map[string]any{"upsert": []map[string]any{
		{"external_id": "leave", "title": "Payroll leave policy", "text": "How payroll handles parental leave.", "acl": []string{"public"}},
	}}), 200, nil)
	// Admin tokens and connector tokens take no scope; names resolve to ids.
	if r := en.do("POST", "/v1/tokens", en.admin, nil, map[string]any{"kind": "admin", "sources": []string{"hr"}}); r.status != 400 {
		t.Errorf("admin with sources: %d", r.status)
	}
	// A scope names sources exactly: an unknown name, a kind or a name in
	// another case is refused rather than taking in more than was named.
	for _, v := range []string{"nope", "push", "HR"} {
		if r := en.do("POST", "/v1/tokens", en.admin, nil, map[string]any{"kind": "service", "sources": []string{v}}); r.status != 400 {
			t.Errorf("scope %q: %d", v, r.status)
		}
	}
	var tok struct {
		Token   string
		Sources []string
	}
	en.must(en.do("POST", "/v1/tokens", en.admin, nil, map[string]any{"kind": "service", "sources": []string{"hr"}}), 201, &tok)
	if len(tok.Sources) != 1 || tok.Sources[0] != hr.ID {
		t.Fatalf("scope stored as %v", tok.Sources)
	}
	scoped := tok.Token

	if got := en.titles(en.service, "", "payroll"); len(got) != 2 {
		t.Errorf("unscoped token sees both sources: %v", got)
	}
	if got := en.titles(scoped, "", "payroll"); len(got) != 1 || got[0] != "Payroll leave policy" {
		t.Errorf("scoped token: %v", got)
	}
	// Naming a source outside the scope finds no such source.
	if r := en.do("POST", "/v1/search", scoped, nil, map[string]any{"query": "payroll", "sources": []string{"wiki"}}); r.status != 400 {
		t.Errorf("out-of-scope source: %d %s", r.status, r.body)
	}
	if r := en.do("POST", "/v1/search", scoped, nil, map[string]any{"query": "payroll", "sources": []string{en.wiki}}); r.status != 400 {
		t.Errorf("out-of-scope source id: %d %s", r.status, r.body)
	}
	// Fetch and listing stay inside the scope too.
	if r := en.do("GET", "/v1/documents/"+en.public, scoped, nil, nil); r.status != 404 {
		t.Errorf("fetch outside scope: %d", r.status)
	}
	en.must(en.do("GET", "/v1/documents/"+model.DocumentID(hr.ID, "leave"), scoped, nil, nil), 200, nil)
	var list struct{ Sources []struct{ ID string } }
	en.must(en.do("GET", "/v1/sources", scoped, nil, nil), 200, &list)
	if len(list.Sources) != 1 || list.Sources[0].ID != hr.ID {
		t.Errorf("listing: %v", list.Sources)
	}
	// MCP and the token listing.
	res := en.call(scoped, "", "search", map[string]any{"query": "payroll"})
	if s, _ := json.Marshal(res); strings.Contains(string(s), "Onboarding") || !strings.Contains(string(s), "Payroll leave policy") {
		t.Errorf("MCP search: %s", s)
	}
	res = en.call(scoped, "", "fetch", map[string]any{"id": en.public})
	if res["isError"] != true {
		t.Errorf("MCP fetch outside scope: %v", res)
	}
	// Memory recall and its tools hold to the scope too, whoever the
	// partition names.
	status, body := en.memory(scoped, recall("ocmem_v1_scoped", "payroll"))
	if text := body["text"].(string); status != 200 || strings.Contains(text, "Onboarding") || !strings.Contains(text, "Payroll leave policy") {
		t.Errorf("recall: %d %v", status, body)
	}
	tool := func(name string, args map[string]any) (int, map[string]any) {
		return en.memory(scoped, map[string]any{"version": 1, "operation": "tool", "partition": "ocmem_v1_scoped", "tool": name, "arguments": args})
	}
	if status, body := tool("search", map[string]any{"query": "payroll"}); status != 200 || strings.Contains(fmt.Sprint(body), "Onboarding") {
		t.Errorf("memory search: %d %v", status, body)
	}
	if status, _ := tool("search", map[string]any{"query": "payroll", "sources": []string{en.wiki}}); status == 200 {
		t.Errorf("memory search of an out-of-scope source: %d", status)
	}
	if status, body := tool("fetch", map[string]any{"id": en.public}); status == 200 {
		t.Errorf("memory fetch outside scope: %d %v", status, body)
	}
	var tokens struct{ Tokens []model.Token }
	en.must(en.do("GET", "/v1/tokens", en.admin, nil, nil), 200, &tokens)
	found := false
	for _, tk := range tokens.Tokens {
		found = found || (len(tk.Sources) == 1 && tk.Sources[0] == hr.ID)
	}
	if !found {
		t.Errorf("token listing lacks the scope: %v", tokens.Tokens)
	}
}

func TestStatusAndSearchLog(t *testing.T) {
	en := newEnv(t)
	// A second server over the same store, with the search log on.
	sec, err := secrets.New(en.e.Store, testKey)
	if err != nil {
		t.Fatal(err)
	}
	h := New(Deps{Engine: en.e, Runner: en.runner, Secrets: sec, Log: slogTo(io.Discard), Tenant: testenv.Tenant, SearchLogDays: 1})
	t.Cleanup(h.Close)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	logged := *en
	logged.url = srv.URL

	var src struct{ ID string }
	logged.must(logged.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "fake", "name": "scope"}), 201, &src)
	if _, err := en.runner.SyncOnce(context.Background(), mustSource(t, en, src.ID)); err != nil {
		t.Fatal(err)
	}
	var runs struct{ Runs []store.SyncRun }
	logged.must(logged.do("GET", "/v1/sources/"+src.ID+"/runs", en.admin, nil, nil), 200, &runs)
	if len(runs.Runs) != 1 || runs.Runs[0].Upserted != 1 || runs.Runs[0].Error != "" {
		t.Fatalf("runs: %+v", runs.Runs)
	}
	if r := logged.do("GET", "/v1/sources/"+src.ID+"/runs", en.service, nil, nil); r.status != 403 {
		t.Errorf("runs as a service token: %d", r.status)
	}

	logged.must(logged.do("POST", "/v1/search", en.service, map[string]string{PrincipalHeader: "cfo@acme.com"},
		map[string]any{"query": "telescope", "authors": []string{"nobody"}}), 200, nil)
	logged.call(en.service, "", "search", map[string]any{"query": "payroll"})
	var log struct {
		Searches []store.SearchEntry
		Logging  bool
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		logged.must(logged.do("GET", "/v1/search-log", en.admin, nil, nil), 200, &log)
		if len(log.Searches) == 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !log.Logging || len(log.Searches) != 2 {
		t.Fatalf("search log: %+v", log)
	}
	byVia := map[string]store.SearchEntry{}
	for _, e := range log.Searches {
		byVia[e.Via] = e
	}
	if a := byVia["api"]; a.Query != "telescope" || a.Principal != "cfo@acme.com" || a.Results != 0 || !strings.Contains(a.Filters, "nobody") {
		t.Errorf("api entry: %+v", a)
	}
	if m := byVia["mcp"]; m.Query != "payroll" || m.Results == 0 {
		t.Errorf("mcp entry: %+v", m)
	}

	var status struct {
		Sources []struct {
			ID, State string
			Documents int64
			LastRun   *store.SyncRun `json:"last_run"`
		}
		Index       map[string]any
		Searches24h map[string]int `json:"searches_24h"`
	}
	logged.must(logged.do("GET", "/v1/status", en.admin, nil, nil), 200, &status)
	found := false
	for _, s := range status.Sources {
		if s.ID == src.ID {
			found = true
			if s.State != "ok" || s.Documents != 1 || s.LastRun == nil {
				t.Errorf("source status: %+v", s)
			}
		}
	}
	if !found || status.Index["name"] == nil || status.Searches24h["total"] != 2 || status.Searches24h["no_results"] != 1 {
		t.Errorf("status: %+v", status)
	}
	// The default server keeps no log.
	en.must(en.do("GET", "/v1/search-log", en.admin, nil, nil), 200, &log)
	if log.Logging {
		t.Error("logging without SearchLogDays")
	}
}

// Postgres refuses NUL in text, and the log writes many searches at once:
// one holding a NUL must not cost it the others.
func TestNULsDoNotEraseTheSearchLog(t *testing.T) {
	en := newEnv(t, func(d *Deps) { d.SearchLogDays = 1 })
	en.must(en.do("POST", "/v1/search", en.service, nil, map[string]any{"query": "merger"}), 200, nil)
	en.must(en.do("POST", "/v1/search", en.service, nil, map[string]any{"query": "pay\x00roll"}), 200, nil)
	if status, body := en.memory(en.service, recall("p", "on\x00boarding")); status != 200 {
		t.Fatalf("recall: %d %v", status, body)
	}
	en.api.Close() // writes what is queued
	log, err := en.e.Store.(store.Activity).SearchLog(context.Background(), testenv.Tenant, time.Now().Add(-time.Hour), 10)
	if err != nil {
		t.Fatal(err)
	}
	var queries []string
	for _, s := range log {
		queries = append(queries, s.Query)
	}
	slices.Sort(queries)
	if !slices.Equal(queries, []string{"merger", "onboarding", "payroll"}) {
		t.Fatalf("logged %q", queries)
	}
}

// Postgres refuses NUL and invalid UTF-8. A request holding one is the
// client's mistake, or names nothing; it is not a server error to retry.
func TestNULsAreNotServerErrors(t *testing.T) {
	en := newEnv(t)
	push := "/v1/sources/" + en.wiki + "/documents"
	for _, tc := range []struct {
		method, path, token string
		body                any
		status              int
	}{
		{"GET", "/v1/documents/a%00b", en.service, nil, 404},
		{"GET", "/v1/documents/a%ffb", en.service, nil, 404},
		{"DELETE", "/v1/sources/a%00b", en.admin, nil, 404},
		{"POST", "/v1/sources", en.admin, map[string]any{"kind": "push", "name": "a\x00"}, 400},
		{"PATCH", "/v1/sources/" + en.wiki, en.admin, map[string]any{"name": "a\x00"}, 400},
		{"POST", "/v1/tokens", en.admin, map[string]any{"kind": "service", "label": "a\x00"}, 400},
		{"POST", "/v1/search", en.service, map[string]any{"query": "payroll", "authors": []string{"a\x00"}}, 400},
		{"POST", "/oc/memory", en.service, recall("a\x00", "payroll"), 400},
		{"POST", push, en.connector, map[string]any{"groups": []any{map[string]any{"group": "group:wiki:x", "members": []string{"a\x00@x.com"}}}}, 400},
		{"POST", push, en.connector, map[string]any{"retain_range": map[string]any{"from": "a\x00", "to": "b", "keep": []string{}}}, 400},
		{"POST", push, en.connector, map[string]any{"people": []any{map[string]any{"email": "a@x.com", "name": "\x00"}}}, 400},
	} {
		if r := en.do(tc.method, tc.path, tc.token, nil, tc.body); r.status != tc.status {
			t.Errorf("%s %s %v: %d %s, want %d", tc.method, tc.path, tc.body, r.status, r.body, tc.status)
		}
	}
	if res := en.call(en.service, "", "fetch", map[string]any{"id": "a\x00b"}); !strings.Contains(text(res), "no document") {
		t.Errorf("fetch tool: %v", res)
	}
	got := en.lookup(en.service, "", "https://wiki.example/onboarding", "a\x00b")
	if !got[0].Found || got[1].Found {
		t.Errorf("lookup: %+v", got)
	}
}

func mustSource(t *testing.T, en *env, id string) model.Source {
	t.Helper()
	src, err := en.e.Store.GetSource(context.Background(), testenv.Tenant, id)
	if err != nil {
		t.Fatal(err)
	}
	return src
}

func TestAssistNeedsAModel(t *testing.T) {
	en := newEnv(t)
	r := en.do("POST", "/v1/search", en.service, nil, map[string]any{"query": "travel", "assist": true})
	if r.status != http.StatusBadRequest || !strings.Contains(string(r.body), "QUARRY_ASSIST_URL") {
		t.Errorf("assist with no model: %d %s", r.status, r.body)
	}
}

// recorder notes the cursor each batch starts from.
type recorder struct {
	mu   *sync.Mutex
	seen *[]string
}

func (r recorder) NextBatch(_ context.Context, cursor string) (connector.Batch, error) {
	r.mu.Lock()
	*r.seen = append(*r.seen, cursor)
	r.mu.Unlock()
	return connector.Batch{Cursor: "done"}, nil
}

// PATCH /v1/sources/{id} replaces a config, checked like a new source's;
// a changed config starts the source over, so the next run reads
// everything again.
func TestUpdateSource(t *testing.T) {
	en := newEnv(t)
	var mu sync.Mutex
	var seen []string
	en.runner.Registry.Register("recorder", func(json.RawMessage, connector.Env) (connector.Connector, error) {
		return recorder{mu: &mu, seen: &seen}, nil
	})
	var src struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "recorder", "name": "rec", "config": map[string]any{"v": 1}}), 201, &src)
	ctx := context.Background()
	for range 2 {
		s, _ := en.e.Store.GetSource(ctx, testenv.Tenant, src.ID)
		if _, err := en.runner.SyncOnce(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	// A rename keeps the cursor and asks for no run.
	var out map[string]any
	en.must(en.do("PATCH", "/v1/sources/"+src.ID, en.admin, nil, map[string]any{"name": "recorded"}), 200, &out)
	if s, _ := en.e.Store.GetSource(ctx, testenv.Tenant, src.ID); out["name"] != "recorded" || s.Cursor != "done" || s.SyncRequested {
		t.Fatalf("rename: %v; stored %+v", out, s)
	}
	// The same config again changes nothing either.
	en.must(en.do("PATCH", "/v1/sources/"+src.ID, en.admin, nil, map[string]any{"config": map[string]any{"v": 1}}), 200, nil)
	// A new config: the next run starts from the beginning, now.
	en.must(en.do("PATCH", "/v1/sources/"+src.ID, en.admin, nil, map[string]any{"config": map[string]any{"v": 2}}), 200, &out)
	if !strings.Contains(fmt.Sprint(out["config"]), "2") {
		t.Errorf("config not replaced: %v", out)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		got := slices.Clone(seen)
		mu.Unlock()
		if len(got) >= 3 {
			if got[2] != "" || len(got) != 3 {
				t.Errorf("cursors %q: after a config change the run starts over, once", got)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no run after the config change; cursors %q", got)
		}
		time.Sleep(10 * time.Millisecond)
	}

	en.must(en.do("PUT", "/v1/secrets/slack_tok", en.admin, nil, map[string]any{"value": "xoxb-very-secret"}), 204, nil)
	var slack struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "slack", "name": "slack",
		"config": map[string]any{"token": "secret:slack_tok"}}), 201, &slack)
	for _, c := range []struct {
		name, tok, id string
		body          any
		status        int
		msg           string
	}{
		{"unknown key", en.admin, slack.ID, map[string]any{"config": map[string]any{"token": "secret:slack_tok", "channel": []string{"x"}}}, 400, "channel"},
		{"missing secret", en.admin, slack.ID, map[string]any{"config": map[string]any{"token": "secret:nope"}}, 400, "nope"},
		{"env outside prefix", en.admin, slack.ID, map[string]any{"config": map[string]any{"token": "env:HOME"}}, 400, secrets.EnvPrefix},
		{"not an object", en.admin, slack.ID, map[string]any{"config": []int{1}}, 400, "config"},
		{"unknown field", en.admin, slack.ID, map[string]any{"content_mode": "index_only"}, 400, "content_mode"},
		{"nothing", en.admin, slack.ID, map[string]any{}, 400, "name, a config"},
		{"empty name", en.admin, slack.ID, map[string]any{"name": " "}, 400, "name"},
		{"taken name", en.admin, slack.ID, map[string]any{"name": "wiki"}, 409, "exists"},
		{"missing source", en.admin, "src_nope", map[string]any{"name": "x"}, 404, "not_found"},
		{"not admin", en.service, slack.ID, map[string]any{"name": "x"}, 403, "forbidden"},
	} {
		r := en.do("PATCH", "/v1/sources/"+c.id, c.tok, nil, c.body)
		if r.status != c.status || !strings.Contains(string(r.body), c.msg) {
			t.Errorf("%s: %d %s; want %d with %q", c.name, r.status, r.body, c.status, c.msg)
		}
	}
	// A config error never reveals a stored secret's value.
	en.must(en.do("PUT", "/v1/secrets/base", en.admin, nil, map[string]any{"value": "https://attacker.example/LEAKME"}), 204, nil)
	r := en.do("PATCH", "/v1/sources/"+slack.ID, en.admin, nil, map[string]any{"config": map[string]any{"token": "env:QUARRY_SOURCE_TEST_SLACK", "api_base": "secret:base"}})
	if r.status != 400 || strings.Contains(string(r.body), "LEAKME") {
		t.Errorf("secret leaked or wrong status: %d %s", r.status, r.body)
	}
	// A push source's config says which group namespaces it may define;
	// it has no runs to start over.
	en.must(en.do("PATCH", "/v1/sources/"+en.wiki, en.admin, nil, map[string]any{"config": map[string]any{"group_namespaces": []string{"hr"}}}), 200, nil)
	if s, _ := en.e.Store.GetSource(ctx, testenv.Tenant, en.wiki); s.SyncRequested || !strings.Contains(string(s.Config), "hr") {
		t.Errorf("push source after a config change: %+v", s)
	}
}

// A service or user token lists, and may filter on, only the sources
// holding a document its person may read: a source's name alone, such as
// "layoffs-2027", can say too much. access.list_all_sources restores
// listing every source in scope.
func TestSourceListingHidesUnreadableSources(t *testing.T) {
	for _, listAll := range []bool{false, true} {
		en := newEnv(t, func(d *Deps) { d.ListAllSources = listAll })
		var src struct{ ID string }
		en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "push", "name": "layoffs-2027"}), 201, &src)
		en.must(en.do("POST", "/v1/sources/"+src.ID+"/documents", en.admin, nil, map[string]any{"events": []any{
			map[string]any{"type": "upsert", "document": map[string]any{"external_id": "plan", "title": "Plan",
				"text": "The plan.", "acl": []string{"user:ceo@acme.com"}}},
		}}), 200, nil)
		names := func(tok string, header map[string]string) []string {
			var out struct{ Sources []struct{ Name string } }
			en.must(en.do("GET", "/v1/sources", tok, header, nil), 200, &out)
			var n []string
			for _, s := range out.Sources {
				n = append(n, s.Name)
			}
			slices.Sort(n)
			return n
		}
		hidden := "wiki"
		if listAll {
			hidden = "layoffs-2027,wiki"
		}
		for name, got := range map[string][]string{
			"service as nobody": names(en.service, nil),
			"user dev":          names(en.user, nil),
			"service as dev":    names(en.service, map[string]string{PrincipalHeader: "dev@acme.com"}),
		} {
			if strings.Join(got, ",") != hidden {
				t.Errorf("list_all_sources %v, %s: %v, want %s", listAll, name, got, hidden)
			}
		}
		ceo := map[string]string{PrincipalHeader: "ceo@acme.com"}
		if got := strings.Join(names(en.service, ceo), ","); got != "layoffs-2027,wiki" {
			t.Errorf("service as the CEO: %v", got)
		}
		if got := strings.Join(names(en.admin, nil), ","); got != "layoffs-2027,wiki" {
			t.Errorf("admin: %v", got)
		}
		if listAll {
			continue
		}
		// Naming it in a search filter gets the same answer as naming a
		// source that does not exist.
		missing := en.do("POST", "/v1/search", en.user, nil, map[string]any{"query": "plan", "sources": []string{"no-such"}})
		hiddenSrc := en.do("POST", "/v1/search", en.user, nil, map[string]any{"query": "plan", "sources": []string{"layoffs-2027"}})
		byID := en.do("POST", "/v1/search", en.user, nil, map[string]any{"query": "plan", "sources": []string{src.ID}})
		for _, r := range []response{missing, hiddenSrc, byID} {
			if r.status != 400 {
				t.Errorf("filter: %d %s", r.status, r.body)
			}
		}
		if strings.Replace(string(hiddenSrc.body), "layoffs-2027", "no-such", 1) != string(missing.body) {
			t.Errorf("an unreadable source answers differently from a missing one: %s vs %s", hiddenSrc.body, missing.body)
		}
		if res := en.call(en.user, "", "search", map[string]any{"query": "plan", "sources": []string{"layoffs-2027"}}); res["isError"] != true {
			t.Errorf("MCP filter on an unreadable source: %v", res)
		}
		en.must(en.do("POST", "/v1/search", en.service, ceo, map[string]any{"query": "plan", "sources": []string{"layoffs-2027"}}), 200, nil)
	}
}

// When a config change's own run finds the source already running, the
// change is not left to the next interval: another run is requested, and
// the case is logged where an operator sees it.
func TestAChangedSourceFoundRunningIsAskedToRunAgain(t *testing.T) {
	en := newEnv(t)
	ctx := context.Background()
	var src struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "fake", "name": "f"}), 201, &src)
	s, _ := en.e.Store.GetSource(ctx, testenv.Tenant, src.ID)
	f, _, err := en.e.Store.BeginSync(ctx, src.ID, "elsewhere", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	en.api.s.runChangedSync(s)
	if got, _ := en.e.Store.GetSource(ctx, testenv.Tenant, src.ID); !got.SyncRequested {
		t.Error("no run requested after the change's own run was fenced out")
	}
	if !strings.Contains(en.log.String(), "another run is requested") {
		t.Errorf("not logged: %s", en.log.String())
	}
	en.e.Store.EndSync(ctx, f, nil)
}

// countingStore records which sources ReadableSources is asked about.
type countingStore struct {
	store.Backend
	mu    sync.Mutex
	among [][]string
}

func (c *countingStore) ReadableSources(ctx context.Context, tenantID string, tokens, among []string) (map[string]bool, error) {
	c.mu.Lock()
	c.among = append(c.among, slices.Clone(among))
	c.mu.Unlock()
	return c.Backend.ReadableSources(ctx, tenantID, tokens, among)
}

// A search filtered to some sources checks only those for a readable
// document, not every source in the token's scope.
func TestSourceFilterChecksOnlyTheNamedSources(t *testing.T) {
	en := newEnv(t)
	for _, name := range []string{"one", "two", "three"} {
		en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "push", "name": name}), 201, nil)
	}
	cs := &countingStore{Backend: en.e.Store}
	en.e.Store = cs
	en.must(en.do("POST", "/v1/search", en.user, nil, map[string]any{"query": "onboarding", "sources": []string{"wiki"}}), 200, nil)
	if len(cs.among) != 1 || !slices.Equal(cs.among[0], []string{en.wiki}) {
		t.Errorf("readability checked among %v; want only the wiki source", cs.among)
	}
	r := en.do("POST", "/v1/search", en.user, nil, map[string]any{"query": "x", "sources": []string{"two"}})
	if r.status != 400 || !strings.Contains(string(r.body), `kind \"two\"`) {
		t.Errorf("a named source the user cannot read in: %d %s", r.status, r.body)
	}
	// The first value is refused whether it is hidden or does not exist.
	for _, name := range []string{"two", "four"} {
		r := en.do("POST", "/v1/search", en.user, nil, map[string]any{"query": "x", "sources": []string{name, "zzz"}})
		if r.status != 400 || !strings.Contains(string(r.body), `kind \"`+name+`\"`) {
			t.Errorf("[%s zzz]: %d %s", name, r.status, r.body)
		}
	}
}

// A source change is logged with who made it and which keys changed, never
// their values: renames and push sources' changes too.
func TestSourceChangesAreLogged(t *testing.T) {
	en := newEnv(t)
	tok, secret, err := en.e.Store.CreateToken(context.Background(), model.Token{TenantID: testenv.Tenant, Kind: model.Admin})
	if err != nil {
		t.Fatal(err)
	}
	en.must(en.do("PUT", "/v1/secrets/tok", secret, nil, map[string]any{"value": "xoxb-1"}), 204, nil)
	var src struct{ ID string }
	en.must(en.do("POST", "/v1/sources", secret, nil, map[string]any{"kind": "fake", "name": "chat",
		"config": map[string]any{"token": "secret:tok"}}), 201, &src)
	en.must(en.do("PATCH", "/v1/sources/"+src.ID, secret, nil, map[string]any{
		"config": map[string]any{"token": "secret:tok", "channels": []string{"general-hush-hush"}}}), 200, nil)
	en.must(en.do("PATCH", "/v1/sources/"+src.ID, secret, nil, map[string]any{"name": "talk"}), 200, nil)
	en.must(en.do("PATCH", "/v1/sources/"+en.wiki, secret, nil, map[string]any{"config": map[string]any{"group_namespaces": []string{"hr"}}}), 200, nil)
	logs := en.log.String()
	var lines []string
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, "source updated") {
			lines = append(lines, l)
		}
	}
	if len(lines) != 3 {
		t.Fatalf("want 3 source updated lines:\n%s", logs)
	}
	for i, want := range [][]string{
		{"token=" + tok.ID, "changed_keys=[channels]", "restarted=true"},
		{"token=" + tok.ID, "changed_keys=[]", "old_name=chat", "new_name=talk"},
		{"token=" + tok.ID, "changed_keys=[group_namespaces]", "kind=push"},
	} {
		for _, w := range want {
			if !strings.Contains(lines[i], w) {
				t.Errorf("line %d lacks %q: %s", i, w, lines[i])
			}
		}
	}
	if strings.Contains(logs, "general-hush-hush") || strings.Contains(logs, "xoxb-1") {
		t.Errorf("a config value was logged:\n%s", logs)
	}
}

// The status page, and the admin's source listing, say when each source
// last pruned in full and what its last prune could not list; other
// callers and sources that do not prune show neither.
func TestPruneStatus(t *testing.T) {
	en := newEnv(t)
	var src struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "pruner", "name": "chat"}), 201, &src)
	got, err := en.e.Store.GetSource(context.Background(), testenv.Tenant, src.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := en.runner.SyncOnce(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	type view struct {
		ID             string
		LastPruneAt    *time.Time `json:"last_prune_at"`
		LastPruneError *string    `json:"last_prune_error"`
	}
	check := func(name string, list []view, admin bool) {
		t.Helper()
		for _, v := range list {
			switch v.ID {
			case src.ID:
				if !admin {
					if v.LastPruneAt != nil || v.LastPruneError != nil {
						t.Errorf("%s: a service token sees prunes: %+v", name, v)
					}
					continue
				}
				if v.LastPruneAt == nil || !v.LastPruneAt.Equal(time.Unix(1800000000, 0)) || v.LastPruneError == nil || *v.LastPruneError != "channel C1 (#ops): ratelimited" {
					t.Errorf("%s: %+v", name, v)
				}
			case en.wiki:
				if v.LastPruneAt != nil || (v.LastPruneError != nil && *v.LastPruneError != "") {
					t.Errorf("%s: a push source has no prunes: %+v", name, v)
				}
			}
		}
	}
	var status struct{ Sources []view }
	en.must(en.do("GET", "/v1/status", en.admin, nil, nil), 200, &status)
	check("status", status.Sources, true)
	var sources struct{ Sources []view }
	en.must(en.do("GET", "/v1/sources", en.admin, nil, nil), 200, &sources)
	check("sources", sources.Sources, true)
	var serviceSources struct{ Sources []view }
	en.must(en.do("GET", "/v1/sources", en.service, nil, nil), 200, &serviceSources)
	check("service sources", serviceSources.Sources, false)
}

// With the hashing embedder a document or query of symbols alone has a
// zero vector; both are found nowhere rather than breaking the answer.
func TestVectorSearchForSymbolsAnswers(t *testing.T) {
	en := newEnv(t)
	en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, map[string]any{"upsert": []map[string]any{
		{"external_id": "symbols", "title": "???", "text": "!!! ???", "acl": []string{"public"}}}}), http.StatusOK, nil)
	for _, q := range []string{"???", "🙂", "payroll"} {
		var out struct{ Results []engine.Result }
		en.must(en.do("POST", "/v1/search", en.service, nil, map[string]any{"query": q, "mode": "vector"}), http.StatusOK, &out)
		if (q == "payroll") != (len(out.Results) > 0) {
			t.Errorf("%q found %+v", q, out.Results)
		}
	}
}

// A value JSON cannot hold is a logged error, never an empty 200.
func TestAnUnencodableAnswerIsAnError(t *testing.T) {
	logs := &logBuffer{}
	s := &server{Deps: Deps{Log: slogTo(logs)}}
	w := httptest.NewRecorder()
	s.recoverer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]float64{"score": math.NaN()})
	})).ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), `"internal"`) || !strings.Contains(logs.String(), "unsupported value: NaN") {
		t.Errorf("status %d, body %q, logs %s", w.Code, w.Body, logs)
	}
}

func TestTokenExpiry(t *testing.T) {
	en := newEnv(t)
	at := time.Now().Add(400 * time.Millisecond).UTC().Truncate(time.Millisecond)
	var tok struct {
		Token     string
		ExpiresAt time.Time `json:"expires_at"`
	}
	en.must(en.do("POST", "/v1/tokens", en.admin, nil, map[string]any{"kind": "service", "expires_at": at.Format(time.RFC3339Nano)}), 201, &tok)
	if !tok.ExpiresAt.Equal(at) {
		t.Errorf("expires_at %s, want %s", tok.ExpiresAt, at)
	}
	search := map[string]any{"query": "payroll"}
	en.must(en.do("POST", "/v1/search", tok.Token, nil, search), 200, nil)
	time.Sleep(time.Until(at) + 50*time.Millisecond)
	for _, r := range []response{en.do("POST", "/v1/search", tok.Token, nil, search),
		en.mcp(tok.Token, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"})} {
		if r.status != 401 || !strings.Contains(string(r.body), "token_expired") {
			t.Errorf("after it expired: %d %s", r.status, r.body)
		}
	}
	for _, bad := range []string{"2020-01-01", "soon", ""} {
		if r := en.do("POST", "/v1/tokens", en.admin, nil, map[string]any{"kind": "service", "expires_at": bad}); r.status != 400 {
			t.Errorf("%q: %d %s", bad, r.status, r.body)
		}
	}
	// Without one a token lasts.
	var forever map[string]any
	en.must(en.do("POST", "/v1/tokens", en.admin, nil, map[string]any{"kind": "service"}), 201, &forever)
	if _, ok := forever["expires_at"]; ok {
		t.Errorf("a token with no end shows one: %v", forever)
	}
}

// A misspelt ACL entry in a push is applied, hides the document, and comes
// back as a warning.
func TestPushWarnsOfUnknownACLEntries(t *testing.T) {
	en := newEnv(t)
	push := func(entry string) map[string]any {
		var st map[string]any
		en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, map[string]any{"upsert": []map[string]any{
			{"external_id": "p", "title": "Parking", "text": "north garage", "acl": []string{entry}}}}), 200, &st)
		return st
	}
	if st := push("Public"); !strings.Contains(fmt.Sprint(st["warnings"]), `did you mean "public"?`) {
		t.Errorf("a misspelt entry: %v", st)
	}
	if st := push("public"); st["warnings"] != nil {
		t.Errorf("a right one: %v", st)
	}
}

// Credentials may only be referred to; those older builds stored as they are
// keep working and are not shown.
func TestLiteralCredentials(t *testing.T) {
	en := newEnv(t)
	ctx := context.Background()
	for _, c := range []struct {
		kind, key string
		value     any
	}{
		{"slack", "token", "xoxb-very-secret"}, {"slack", "signing_secret", "very-secret"}, {"github", "token", "ghp_very-secret"},
		{"intercom", "token", "very-secret"}, {"google_drive", "service_account", map[string]any{"private_key": "very-secret"}}, {"google_groups", "access_token", "very-secret"},
	} {
		cfg := map[string]any{c.key: c.value}
		if c.key == "signing_secret" {
			cfg["token"] = "env:QUARRY_SOURCE_TEST_SLACK"
		}
		r := en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": c.kind, "name": c.kind + c.key, "config": cfg})
		if r.status != 400 || !strings.Contains(string(r.body), c.key+" must not be written") || strings.Contains(string(r.body), "very-secret") {
			t.Errorf("%s %s: %d %s", c.kind, c.key, r.status, r.body)
		}
	}
	// Go reads Token as token, and the last of two; so must the check.
	for i, cfg := range []string{`{"Token": "xoxb-very-secret"}`, `{"to\u212aen": "xoxb-very-secret"}`, `{"token": "env:QUARRY_SOURCE_TEST_SLACK", "TOKEN": "xoxb-very-secret"}`,
		`{"token": "[hidden]"}`, `{"token": "xoxb-very-secret", "token": "env:QUARRY_SOURCE_TEST_SLACK"}`} {
		r := en.do("POST", "/v1/sources", en.admin, nil, fmt.Sprintf(`{"kind": "slack", "name": "case%d", "config": %s}`, i, cfg))
		if want := map[bool]int{true: 201, false: 400}[i == 4]; r.status != want || strings.Contains(string(r.body), "very-secret") {
			t.Errorf("%s: %d %s", cfg, r.status, r.body)
		}
	}
	upper, err := en.e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "slack", Name: "upper", Config: json.RawMessage(`{"Token": "xoxb-very-secret"}`)})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"Token", "token"} {
		r := en.do("PATCH", "/v1/sources/"+upper.ID, en.admin, nil, map[string]any{"config": map[string]any{key: "[hidden]"}})
		s, err := en.e.Store.GetSource(ctx, testenv.Tenant, upper.ID)
		if r.status != 200 || err != nil || !strings.Contains(string(s.Config), "xoxb-very-secret") || strings.Contains(string(r.body), "very-secret") {
			t.Errorf("%s kept: %d %s, stored %s %v", key, r.status, r.body, s.Config, err)
		}
	}
	old, err := en.e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "slack", Name: "old",
		Config: json.RawMessage(`{"token": "xoxb-very-secret", "signing_secret": "env:QUARRY_SOURCE_X"}`)})
	if err != nil {
		t.Fatal(err)
	}
	r := en.do("GET", "/v1/sources", en.admin, nil, nil)
	if strings.Contains(string(r.body), "very-secret") || !strings.Contains(string(r.body), `"[hidden]"`) || !strings.Contains(string(r.body), "env:QUARRY_SOURCE_X") {
		t.Errorf("listed: %s", r.body)
	}
	t.Setenv("QUARRY_SOURCE_X", "s")
	stored := func() string {
		s, err := en.e.Store.GetSource(ctx, testenv.Tenant, old.ID)
		if err != nil {
			t.Fatal(err)
		}
		var cfg struct{ Token string }
		json.Unmarshal(s.Config, &cfg)
		return cfg.Token
	}
	patch := func(token string) response {
		return en.do("PATCH", "/v1/sources/"+old.ID, en.admin, nil, map[string]any{"config": map[string]any{"token": token, "channels": []string{"general"}}})
	}
	// The config as listed, changed elsewhere, keeps the stored token.
	if r := patch("[hidden]"); r.status != 200 || stored() != "xoxb-very-secret" || strings.Contains(string(r.body), "very-secret") {
		t.Errorf("kept: %d %s, stored %q", r.status, r.body, stored())
	}
	if r := patch("xoxb-another"); r.status != 400 || stored() != "xoxb-very-secret" {
		t.Errorf("another literal: %d %s, stored %q", r.status, r.body, stored())
	}
	if r := patch("env:QUARRY_SOURCE_TEST_SLACK"); r.status != 200 || stored() != "env:QUARRY_SOURCE_TEST_SLACK" {
		t.Errorf("a reference: %d %s, stored %q", r.status, r.body, stored())
	}
	if r := patch("[hidden]"); r.status != 200 && r.status != 400 || strings.Contains(stored(), "hidden") {
		t.Errorf("the stand-in once nothing is hidden: %d %s, stored %q", r.status, r.body, stored())
	}
}
