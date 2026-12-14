// Package api is Quarry's network interface: the /v1 JSON API, the MCP
// endpoint, OpenComputer's httpMemory endpoint and source webhooks.
//
// Every route but /healthz and the webhooks takes a bearer token, looked up
// in the store. What a token may do depends on its kind:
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
// Errors are {"error": {"code", "message"}}. A 5xx never carries internal
// error text; the detail is logged instead.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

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
	// always allows 64 KiB.
	MaxBody int64
	// SearchLogDays keeps a log of searches this many days, when the store
	// keeps one; 0 keeps none.
	SearchLogDays int
}

type server struct {
	Deps
	searchLog *searchLogger
}

// New returns the HTTP handler for every route.
func New(d Deps) http.Handler {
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
	s := &server{Deps: d}
	if a, ok := d.Engine.Store.(store.Activity); ok {
		if d.SearchLogDays > 0 {
			s.searchLog = newSearchLogger(a, time.Duration(d.SearchLogDays)*24*time.Hour, d.Log)
		} else {
			purgeSearchLog(a, d.Log)
		}
	}
	mux := http.NewServeMux()

	all := []model.TokenKind{model.Admin, model.Service, model.User}
	admin := []model.TokenKind{model.Admin}

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})

	s.route(mux, "POST /v1/search", all, s.search)
	s.route(mux, "GET /v1/documents/{id}", all, s.getDocument)
	s.route(mux, "GET /v1/sources", all, s.listSources)
	s.route(mux, "POST /v1/sources", admin, s.createSource)
	s.route(mux, "DELETE /v1/sources/{id}", admin, s.deleteSource)
	s.route(mux, "POST /v1/sources/{id}/sync", admin, s.syncSource)
	s.routeWith(mux, "POST /v1/sources/{id}/documents", []model.TokenKind{model.Admin, model.Connector}, s.MaxBody, pushTimeout, s.push)
	s.route(mux, "GET /v1/sources/{id}/runs", admin, s.sourceRuns)
	s.route(mux, "GET /v1/status", admin, s.status)
	s.route(mux, "GET /v1/search-log", admin, s.listSearchLog)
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

	return s.recoverer(mux)
}

// handlerFunc is a route body; a returned error becomes the response.
type handlerFunc func(w http.ResponseWriter, r *http.Request, c *caller) error

func (s *server) route(mux *http.ServeMux, pattern string, kinds []model.TokenKind, h handlerFunc) {
	s.routeWith(mux, pattern, kinds, s.MaxBody, defaultTimeout, h)
}

func (s *server) routeWith(mux *http.ServeMux, pattern string, kinds []model.TokenKind, maxBody int64, timeout time.Duration, h handlerFunc) {
	mux.Handle(pattern, s.limit(maxBody, timeout, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := s.authenticate(r)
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
		// The client went away; nobody reads the answer.
		return
	}
	s.Log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	writeJSON(w, http.StatusInternalServerError, errorBody("internal", "internal error"))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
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
