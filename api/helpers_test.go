package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connectors/all"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/syncer"
)

const (
	testKey     = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
	otherTenant = "other"
)

// env is a running API over a fresh test schema, with one token of each
// kind and a push source seeded with two documents.
type env struct {
	t         *testing.T
	e         *engine.Engine
	runner    *syncer.Runner
	url       string
	admin     string
	service   string
	user      string // dev@acme.com
	connector string // for wiki
	wiki      string // push source id
	public    string // a public document id
	secret    string // a document only the CFO and execs may read
	log       *logBuffer
	api       *Server
}

// logBuffer collects server logs, so tests can check what was logged.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// fake is a connector that serves one public document and can read it
// live.
type fake struct{}

func (fake) NextBatch(context.Context, string) (connector.Batch, error) {
	return connector.Batch{Cursor: "done", Events: []connector.Event{connector.Upsert{Doc: connector.Document{
		ExternalID: "f1", Title: "Telescope calibration", Text: "How to calibrate the telescope mirrors.", ACL: []string{"public"},
	}}}}, nil
}

func (fake) Fetch(_ context.Context, id string) (connector.Document, error) {
	return connector.Document{ExternalID: id, Title: "Telescope calibration", Text: "Live text: calibrate the telescope mirrors.", ACL: []string{"public"}}, nil
}

// noFetch is a connector that cannot read items live.
type noFetch struct{}

func (noFetch) NextBatch(_ context.Context, c string) (connector.Batch, error) {
	return connector.Batch{Cursor: c}, nil
}

// block is a connector whose sync runs until it is cancelled.
type block struct{}

func (block) NextBatch(ctx context.Context, _ string) (connector.Batch, error) {
	<-ctx.Done()
	return connector.Batch{}, ctx.Err()
}

// pruner is a connector whose cursor records a prune, as the built-in
// connectors' do.
type pruner struct{}

func (pruner) NextBatch(context.Context, string) (connector.Batch, error) {
	return connector.Batch{Cursor: `{"since":5,"prune":{"last":1800000000,"tried":1800000600,"error":"channel C1 (#ops): ratelimited"}}`}, nil
}

func testRegistry() *connector.Registry {
	reg := connector.NewRegistry()
	all.Register(reg)
	reg.Register("fake", func(json.RawMessage, connector.Env) (connector.Connector, error) { return fake{}, nil })
	reg.Register("nofetch", func(json.RawMessage, connector.Env) (connector.Connector, error) { return noFetch{}, nil })
	reg.Register("block", func(json.RawMessage, connector.Env) (connector.Connector, error) { return block{}, nil })
	reg.Register("pruner", func(json.RawMessage, connector.Env) (connector.Connector, error) { return pruner{}, nil })
	return reg
}

// newEnv starts the API; opts change its Deps, as settings would.
func newEnv(t *testing.T, opts ...func(*Deps)) *env {
	t.Helper()
	e := testenv.Engine(t)
	reg := testRegistry()
	sec, err := secrets.New(e.Store, testKey)
	if err != nil {
		t.Fatal(err)
	}
	runner := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec, Lease: time.Minute}
	e.LiveFetch = runner.Fetcher
	logs := &logBuffer{}
	d := Deps{Engine: e, Runner: runner, Secrets: sec, Log: slogTo(logs), Tenant: testenv.Tenant}
	for _, o := range opts {
		o(&d)
	}
	h := New(d)
	t.Cleanup(h.Close) // after the server below stops
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	en := &env{t: t, e: e, runner: runner, url: srv.URL, log: logs, api: h}
	en.admin = en.token(testenv.Tenant, model.Token{Kind: model.Admin})
	en.service = en.token(testenv.Tenant, model.Token{Kind: model.Service})
	t.Setenv("QUARRY_SOURCE_TEST_SLACK", "xoxb-1")
	en.user = en.token(testenv.Tenant, model.Token{Kind: model.User, Principal: "dev@acme.com"})

	var src struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "push", "name": "wiki"}), http.StatusCreated, &src)
	en.wiki = src.ID
	en.connector = en.token(testenv.Tenant, model.Token{Kind: model.Connector, SourceID: en.wiki})
	en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, map[string]any{"upsert": []map[string]any{
		{"external_id": "onboarding", "title": "Onboarding checklist", "text": "Laptop setup, payroll forms and the onboarding buddy program.", "url": "https://wiki.example/onboarding", "acl": []string{"public"}},
		{"external_id": "layoffs", "title": "Restructuring plan", "text": "Draft restructuring plan for the payroll team. Do not share.", "acl": []string{"user:cfo@acme.com", "group:wiki:execs"}},
	}}), http.StatusOK, nil)
	en.public = model.DocumentID(en.wiki, "onboarding")
	en.secret = model.DocumentID(en.wiki, "layoffs")
	return en
}

func (en *env) token(tenant string, t model.Token) string {
	en.t.Helper()
	t.TenantID = tenant
	_, secret, err := en.e.Store.CreateToken(context.Background(), t)
	if err != nil {
		en.t.Fatal(err)
	}
	return secret
}

// response is a finished request.
type response struct {
	status int
	header http.Header
	body   []byte
}

func (r response) json(t *testing.T) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal(r.body, &v); err != nil {
		t.Fatalf("status %d, body %q: %v", r.status, r.body, err)
	}
	return v
}

// do sends a request. body may be nil, a string or []byte (sent as is), or
// anything else (sent as JSON).
func (en *env) do(method, path, token string, header map[string]string, body any) response {
	en.t.Helper()
	var rd io.Reader
	switch b := body.(type) {
	case nil:
	case string:
		rd = strings.NewReader(b)
	case []byte:
		rd = bytes.NewReader(b)
	default:
		raw, err := json.Marshal(b)
		if err != nil {
			en.t.Fatal(err)
		}
		rd = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, en.url+path, rd)
	if err != nil {
		en.t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		en.t.Fatal(err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		en.t.Fatal(err)
	}
	return response{status: res.StatusCode, header: res.Header, body: raw}
}

// must checks the status and decodes the body into out, if given.
func (en *env) must(r response, status int, out any) {
	en.t.Helper()
	if r.status != status {
		en.t.Fatalf("want status %d, got %d: %s", status, r.status, r.body)
	}
	if out != nil {
		if err := json.Unmarshal(r.body, out); err != nil {
			en.t.Fatalf("decode %s: %v", r.body, err)
		}
	}
}

// titles searches and returns the result titles.
func (en *env) titles(token, as, query string) []string {
	en.t.Helper()
	var h map[string]string
	if as != "" {
		h = map[string]string{PrincipalHeader: as}
	}
	var out struct {
		Results []struct{ Title string } `json:"results"`
	}
	en.must(en.do("POST", "/v1/search", token, h, map[string]any{"query": query}), http.StatusOK, &out)
	titles := []string{}
	for _, r := range out.Results {
		titles = append(titles, r.Title)
	}
	return titles
}

func slogTo(w io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func has(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
