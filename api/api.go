// Package api is Quarry's network interface: the /v1 JSON API, the MCP
// endpoint, OpenComputer's httpMemory endpoint and source webhooks.
//
// Every route but /healthz, /readyz and the webhooks takes a bearer token,
// looked up in the store. Tokens travel in the clear unless TLS terminates
// in front of the server. What a token may do depends on its kind:
//
//   - admin manages its tenant (sources, tokens, secrets, people,
//     partitions), may push to any push source, and searches as the person
//     named in X-Quarry-Principal, or as nobody (public documents only).
//   - service is held by an agent platform. It searches as the person named
//     in X-Quarry-Principal, or as nobody, and may use /oc/memory, where a
//     partition binding decides who it acts for.
//   - user always acts as its own person; an X-Quarry-Principal naming
//     anyone else is refused. It cannot use /oc/memory.
//   - connector may only push events to the one push source it was made for.
//
// Errors, unknown routes and wrong methods included, are
// {"error": {"code", "message"}}. A 5xx never carries internal error text;
// the detail is logged instead.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/store"
	"github.com/dholliday3/quarry/syncer"
)

// PrincipalHeader names the person an admin or service token acts for.
const PrincipalHeader = "X-Quarry-Principal"

// DefaultMaxBody limits request bodies unless Deps.MaxBody says otherwise.
const DefaultMaxBody = 8 << 20

// Route timeouts.
const (
	defaultTimeout = 30 * time.Second
	pushTimeout    = 5 * time.Minute
	mcpTimeout     = 60 * time.Second
	webhookMaxBody = 1 << 20
	readyTimeout   = 2 * time.Second
)

// Deps is what the API needs.
type Deps struct {
	Engine  *engine.Engine
	Runner  *syncer.Runner
	Secrets *secrets.Secrets
	Log     *slog.Logger
	// Tenant is the tenant of webhook routes, which carry no token.
	Tenant string
	// MaxBody limits request bodies; 0 means DefaultMaxBody. /oc/memory
	// always allows 64 KiB, and searches Limits.SearchBodyBytes.
	MaxBody int64
	// Limits bounds what one search can ask for; zero values mean the
	// defaults.
	Limits Limits
	// RequestsPerMinute limits each token's requests (limits.
	// requests_per_minute), and AssistRequestsPerMinute its assisted
	// searches (assist.requests_per_minute); 0 means no limit.
	RequestsPerMinute, AssistRequestsPerMinute int
	// ListAllSources lets every token list, and name in a search filter,
	// every source in its scope (access.list_all_sources). Otherwise a
	// service or user token sees only sources holding a document its
	// person may read: a source's name can itself say too much.
	ListAllSources bool
	// SearchLogDays keeps a log of searches this many days, when the store
	// keeps one; 0 keeps none.
	SearchLogDays int
	// ChangesKeepDays keeps the change log (GET /v1/changes) this many
	// days (changes.keep_days); 0 means DefaultChangesKeepDays.
	ChangesKeepDays int
	// Context bounds work the API starts in the background, such as a sync
	// an admin asks for; the server cancels it when shutdown starts. Once
	// it is done, a request cancelled under way is answered 503 rather
	// than left blank. Default: never cancelled (Close still stops the
	// work).
	Context context.Context
}

type server struct {
	Deps
	searchLog *searchLogger
	// rate and assistRate limit requests and assisted searches per token;
	// nil allows everything.
	rate, assistRate *rateLimiter
	// ctx is Deps.Context, also cancelled by Close; work counts requests
	// being served and syncs started here, so Close can wait for them.
	ctx    context.Context
	cancel context.CancelFunc
	work   tracker
}

// Server is the HTTP handler for every route, and the work it starts in
// the background.
type Server struct {
	http.Handler
	s    *server
	once sync.Once
}

// Close stops the API's own work and waits for it: requests still being
// served, syncs an admin asked for (cancelled first), and the search log,
// which writes what it holds. Call it once the HTTP server has stopped
// taking requests, and before closing the store. Requests that arrive
// after Close are answered 503.
func (srv *Server) Close() {
	srv.once.Do(func() {
		srv.s.cancel()
		srv.s.work.close()
		if srv.s.searchLog != nil {
			srv.s.searchLog.close()
		}
	})
}

// tracker counts work in progress, and refuses new work once closed, so
// waiting for it cannot race a late start.
type tracker struct {
	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

func (t *tracker) start() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false
	}
	t.wg.Add(1)
	return true
}

func (t *tracker) done() { t.wg.Done() }

func (t *tracker) close() {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	t.wg.Wait()
}

// New returns the API. Close it before closing the store.
func New(d Deps) *Server {
	if d.Engine == nil || d.Runner == nil || d.Secrets == nil {
		panic("api.New: Engine, Runner and Secrets are required")
	}
	if d.Log == nil {
		d.Log = slog.New(slog.DiscardHandler)
	}
	if d.Tenant == "" {
		d.Tenant = "default"
	}
	if d.MaxBody <= 0 {
		d.MaxBody = DefaultMaxBody
	}
	if d.Context == nil {
		d.Context = context.Background()
	}
	s := &server{Deps: d, rate: newRateLimiter(d.RequestsPerMinute), assistRate: newRateLimiter(d.AssistRequestsPerMinute)}
	s.ctx, s.cancel = context.WithCancel(d.Context)
	if a, ok := d.Engine.Store.(store.Activity); ok {
		if d.SearchLogDays > 0 {
			s.searchLog = newSearchLogger(a, time.Duration(d.SearchLogDays)*24*time.Hour, time.Second, d.Log)
		} else {
			purgeSearchLog(a, d.Log)
		}
	}
	keep := d.ChangesKeepDays
	if keep <= 0 {
		keep = DefaultChangesKeepDays
	}
	if s.work.start() {
		go s.pruneChanges(time.Duration(keep)*24*time.Hour, changesPruneEvery)
	}
	mux := http.NewServeMux()

	all := []model.TokenKind{model.Admin, model.Service, model.User}
	admin := []model.TokenKind{model.Admin}

	// Liveness: the process answers.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
	// Readiness: the process answers and can reach its database.
	mux.HandleFunc("GET /readyz", s.ready)

	s.routeWith(mux, "POST /v1/search", all, orDefault(d.Limits.SearchBodyBytes, searchMaxBody), defaultTimeout, s.search)
	s.route(mux, "GET /v1/documents/{id}", all, s.getDocument)
	s.route(mux, "GET /v1/sources", all, s.listSources)
	s.route(mux, "POST /v1/sources", admin, s.createSource)
	s.route(mux, "PATCH /v1/sources/{id}", admin, s.updateSource)
	s.route(mux, "DELETE /v1/sources/{id}", admin, s.deleteSource)
	s.route(mux, "POST /v1/sources/{id}/sync", admin, s.syncSource)
	s.routeWith(mux, "POST /v1/sources/{id}/documents", []model.TokenKind{model.Admin, model.Connector}, s.MaxBody, pushTimeout, s.push)
	s.route(mux, "GET /v1/sources/{id}/runs", admin, s.sourceRuns)
	s.route(mux, "GET /v1/status", admin, s.status)
	s.route(mux, "GET /v1/search-log", admin, s.listSearchLog)
	s.routeWith(mux, "POST /v1/lookup", []model.TokenKind{model.Admin, model.Service}, max(s.MaxBody, lookupMaxBody), defaultTimeout, s.lookup)
	s.routeAsNobody(mux, "GET /v1/changes", []model.TokenKind{model.Admin, model.Service}, s.changes)
	s.route(mux, "GET /v1/me/acl", all, s.myACL)
	s.route(mux, "PUT /v1/principals/{email}", admin, s.putPrincipal)
	s.route(mux, "GET /v1/tokens", admin, s.listTokens)
	s.route(mux, "POST /v1/tokens", admin, s.createToken)
	s.route(mux, "DELETE /v1/tokens/{id}", admin, s.revokeToken)
	s.route(mux, "PUT /v1/partitions/{partition}", admin, s.putPartition)
	s.route(mux, "GET /v1/secrets", admin, s.listSecrets)
	s.route(mux, "PUT /v1/secrets/{name}", admin, s.putSecret)
	s.route(mux, "DELETE /v1/secrets/{name}", admin, s.deleteSecret)

	mux.Handle("POST /v1/webhooks/slack/{source_id}", s.limit(webhookMaxBody, defaultTimeout, http.HandlerFunc(s.slackWebhook)))

	mcpHandler := s.mcpHandler()
	mux.Handle("/mcp", s.limit(s.MaxBody, mcpTimeout, mcpHandler))
	s.routeWith(mux, "POST /oc/memory", []model.TokenKind{model.Admin, model.Service}, ocMaxBody, ocTimeout, s.ocMemory)

	return &Server{Handler: s.track(s.recoverer(storablePath(jsonFallback(mux)))), s: s}
}

// track counts each request as work in progress, so Close can wait for
// it, and turns requests away once Close has begun.
func (s *server) track(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.work.start() {
			writeJSON(w, http.StatusServiceUnavailable, errorBody("shutting_down", "the server is shutting down"))
			return
		}
		defer s.work.done()
		h.ServeHTTP(w, r)
	})
}

// ready is GET /readyz: 200 while the database answers within a short
// deadline, 503 when it does not or the server is shutting down.
func (s *server) ready(w http.ResponseWriter, r *http.Request) {
	if s.ctx.Err() != nil {
		writeJSON(w, http.StatusServiceUnavailable, errorBody("shutting_down", "the server is shutting down"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
	defer cancel()
	var err error
	if pg, ok := s.Engine.Store.(*store.Store); ok {
		err = pg.Pool.Ping(ctx)
	} else {
		// Any backend can list sources; this one read is the check.
		_, err = s.Engine.Store.ListSources(ctx, s.Tenant)
	}
	if err != nil {
		s.Log.Warn("readiness check failed", "error", err)
		writeJSON(w, http.StatusServiceUnavailable, errorBody("unavailable", "the database is not answering"))
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// storablePath answers a path holding a NUL byte or invalid UTF-8, which
// Postgres refuses even to compare with, as naming nothing: no id, name or
// address Quarry keeps holds either.
func storablePath(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hasNUL(r.URL.Path) || !utf8.ValidString(r.URL.Path) {
			writeJSON(w, http.StatusNotFound, errorBody("not_found", "nothing has a NUL byte or invalid UTF-8 in its name"))
			return
		}
		h.ServeHTTP(w, r)
	})
}

// hasNUL reports whether a request's text holds a NUL byte. JSON decoding
// already made the rest of it valid UTF-8.
func hasNUL(texts ...string) bool {
	return slices.ContainsFunc(texts, func(s string) bool { return strings.ContainsRune(s, 0) })
}

// jsonFallback answers requests that match no route, or match one under
// another method, in the API's JSON error shape rather than the plain
// text http.ServeMux writes. The mux still decides which it is, so a 405
// keeps its Allow header.
func jsonFallback(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := mux.Handler(r); pattern == "" {
			w = &jsonErrorWriter{ResponseWriter: w}
		}
		mux.ServeHTTP(w, r)
	})
}

// jsonErrorWriter replaces the mux's own 404 and 405 bodies.
type jsonErrorWriter struct {
	http.ResponseWriter
	replaced bool
}

func (w *jsonErrorWriter) WriteHeader(code int) {
	switch code {
	case http.StatusNotFound:
		w.replaced = true
		writeJSON(w.ResponseWriter, code, errorBody("not_found", "no such route"))
	case http.StatusMethodNotAllowed:
		w.replaced = true
		msg := "this route does not take that method"
		if allow := w.Header().Get("Allow"); allow != "" {
			msg = "this route takes only " + allow
		}
		writeJSON(w.ResponseWriter, code, errorBody("method_not_allowed", msg))
	default:
		w.ResponseWriter.WriteHeader(code)
	}
}

func (w *jsonErrorWriter) Write(b []byte) (int, error) {
	if w.replaced {
		return len(b), nil // the mux's plain-text body
	}
	return w.ResponseWriter.Write(b)
}

// handlerFunc is a route body; a returned error becomes the response.
type handlerFunc func(w http.ResponseWriter, r *http.Request, c *caller) error

func (s *server) route(mux *http.ServeMux, pattern string, kinds []model.TokenKind, h handlerFunc) {
	s.routeWith(mux, pattern, kinds, s.MaxBody, defaultTimeout, h)
}

func (s *server) routeWith(mux *http.ServeMux, pattern string, kinds []model.TokenKind, maxBody int64, timeout time.Duration, h handlerFunc) {
	s.handle(mux, pattern, kinds, maxBody, timeout, true, h)
}

// routeAsNobody is route for a route that acts for nobody: it does not
// read X-Quarry-Principal (see authenticateAs).
func (s *server) routeAsNobody(mux *http.ServeMux, pattern string, kinds []model.TokenKind, h handlerFunc) {
	s.handle(mux, pattern, kinds, s.MaxBody, defaultTimeout, false, h)
}

func (s *server) handle(mux *http.ServeMux, pattern string, kinds []model.TokenKind, maxBody int64, timeout time.Duration, asPerson bool, h handlerFunc) {
	mux.Handle(pattern, s.limit(maxBody, timeout, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := s.authenticateAs(r, asPerson)
		if err == nil {
			err = allow(c, kinds)
		}
		if err == nil {
			err = h(w, r, c)
		}
		if err != nil {
			s.writeError(w, r, err)
		}
	})))
}

// limit caps the body and gives the request a deadline.
func (s *server) limit(maxBody int64, timeout time.Duration, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}

// recoverer turns a panic into a 500 that carries no detail.
func (s *server) recoverer(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw := &statusWriter{ResponseWriter: w}
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if v == http.ErrAbortHandler {
				panic(v)
			}
			s.Log.Error("panic serving request", "method", r.Method, "path", r.URL.Path, "panic", fmt.Sprint(v), "stack", string(debug.Stack()))
			if !sw.wrote {
				writeJSON(sw, http.StatusInternalServerError, errorBody("internal", "internal error"))
			}
		}()
		h.ServeHTTP(sw, r)
	})
}

type statusWriter struct {
	http.ResponseWriter
	wrote bool
}

func (w *statusWriter) WriteHeader(code int) {
	w.wrote = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	w.wrote = true
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		w.wrote = true
		f.Flush()
	}
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// apiError is an error a client may see.
type apiError struct {
	status  int
	code    string
	message string
	// retryAfter, when set, is sent as Retry-After (whole seconds).
	retryAfter time.Duration
}

func (e *apiError) Error() string { return e.code + ": " + e.message }

func newError(status int, code, message string) *apiError {
	return &apiError{status: status, code: code, message: message}
}

func badRequest(format string, args ...any) *apiError {
	return newError(http.StatusBadRequest, "bad_request", fmt.Sprintf(format, args...))
}

func notFound(what string) *apiError {
	return newError(http.StatusNotFound, "not_found", what+" not found")
}

var errForbidden = newError(http.StatusForbidden, "forbidden", "this token may not do that")

func errorBody(code, message string) map[string]any {
	return map[string]any{"error": map[string]string{"code": code, "message": message}}
}

// writeError answers with err. Anything that is not an *apiError is
// internal: it is logged and the client sees a generic message.
func (s *server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var ae *apiError
	if errors.As(err, &ae) {
		if ae.retryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(ae.retryAfter.Seconds()))))
		}
		if ae.status >= 500 {
			s.Log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
			writeJSON(w, ae.status, errorBody(ae.code, http.StatusText(ae.status)))
			return
		}
		writeJSON(w, ae.status, errorBody(ae.code, ae.message))
		return
	}
	var mbe *http.MaxBytesError
	if errors.As(err, &mbe) {
		writeJSON(w, http.StatusRequestEntityTooLarge, errorBody("payload_too_large", fmt.Sprintf("the request body is over %d bytes", mbe.Limit)))
		return
	}
	if errors.Is(err, context.DeadlineExceeded) {
		s.Log.Warn("request timed out", "method", r.Method, "path", r.URL.Path, "error", err)
		writeJSON(w, http.StatusGatewayTimeout, errorBody("timeout", "the request took too long"))
		return
	}
	if errors.Is(err, context.Canceled) {
		if s.ctx.Err() != nil {
			// Shutdown cut the request short; the client may retry.
			writeJSON(w, http.StatusServiceUnavailable, errorBody("shutting_down", "the server is shutting down"))
		}
		// Otherwise the client went away; nobody reads the answer.
		return
	}
	s.Log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	writeJSON(w, http.StatusInternalServerError, errorBody("internal", "internal error"))
}

// writeJSON encodes v before it answers, so a value JSON cannot hold (a NaN,
// say) becomes a logged 500 rather than an empty 200: the panic is for
// recoverer.
func writeJSON(w http.ResponseWriter, status int, v any) {
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		panic(fmt.Errorf("encode the response: %w", err))
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(body.Bytes())
}

// decode reads a JSON body into v. An empty body leaves v as it is.
func decode(r *http.Request, v any, strict bool) error {
	dec := json.NewDecoder(r.Body)
	if strict {
		dec.DisallowUnknownFields()
	}
	err := dec.Decode(v)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return err
		}
		return badRequest("the body is not valid JSON for this route: %v", err)
	}
	if dec.More() {
		return badRequest("the body holds more than one JSON value")
	}
	return nil
}
