package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/store"
)

// OpenComputer's httpMemory provider contract, version 1.
//
// OpenComputer POSTs "recall" before each model request and "tool" for the
// memory tools an agent declares (search {query, limit?, mode?} and fetch
// {id}). Neither carries the user's identity, only an opaque partition.
// An admin binds a partition to a person with PUT /v1/partitions/{p}; the
// binding is looked up in the caller's own tenant, and an unbound
// partition sees only workspace-wide documents. Only service and admin
// tokens may call it: a user token must never act as whoever a partition is
// bound to.
const (
	ocMaxBody        = 64 << 10
	ocTimeout        = 10 * time.Second
	ocDefaultBytes   = 8192
	ocMaxBytes       = 16384
	ocMaxSources     = 100
	ocRecallHits     = 8
	ocResponseBudget = 60 << 10
	ocTitleBytes     = 512
)

type ocRequest struct {
	Version     int             `json:"version"`
	Operation   string          `json:"operation"`
	OperationID string          `json:"operationId"`
	Partition   string          `json:"partition"`
	Access      string          `json:"access"`
	DeadlineAt  string          `json:"deadlineAt"`
	Input       *ocInput        `json:"input"`
	MaxBytes    *int            `json:"maxBytes"`
	Tool        string          `json:"tool"`
	Arguments   json.RawMessage `json:"arguments"`
}

type ocInput struct {
	Text string `json:"text"`
}

type ocSource struct {
	ID        string `json:"id"`
	Title     string `json:"title"`
	UpdatedAt string `json:"updatedAt,omitempty"`
}

func ocInvalid(msg string) *apiError {
	return newError(http.StatusBadRequest, "invalid_request", msg)
}

func (s *server) ocMemory(w http.ResponseWriter, r *http.Request, c *caller) error {
	var req ocRequest
	if err := decode(r, &req, false); err != nil {
		var ae *apiError
		if errors.As(err, &ae) {
			return ocInvalid(ae.message)
		}
		return err
	}
	if req.Version != 1 {
		return newError(http.StatusBadRequest, "unsupported_version", "only version 1 is supported")
	}
	if strings.TrimSpace(req.Partition) == "" {
		return ocInvalid("partition is required")
	}
	if hasNUL(req.Partition) {
		return ocInvalid("partition may not contain NUL bytes")
	}
	ctx := r.Context()
	if req.DeadlineAt != "" {
		deadline, err := time.Parse(time.RFC3339Nano, req.DeadlineAt)
		if err != nil {
			return ocInvalid("deadlineAt must be an RFC 3339 time")
		}
		if !deadline.After(time.Now()) {
			return newError(http.StatusBadRequest, "deadline_exceeded", "the request's deadline has passed")
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}

	// The partition decides who this acts for; the token decides only the
	// tenant, and the header is not consulted.
	principal := acl.Anonymous()
	email, err := s.Engine.Store.PartitionEmail(ctx, c.tenant, req.Partition)
	switch {
	case errors.Is(err, store.ErrNotFound):
	case err != nil:
		return ocErr(ctx, err)
	default:
		if principal, err = s.Engine.Principal(ctx, c.tenant, email); err != nil {
			return ocErr(ctx, err)
		}
	}
	// The token's source scope still holds, whoever the partition names.
	principal.Sources = c.principal.Sources
	as := &caller{token: c.token, tenant: c.tenant, kind: c.kind, principal: principal}

	switch req.Operation {
	case "recall":
		return s.ocRecall(ctx, w, as, &req)
	case "tool":
		return s.ocTool(ctx, w, as, &req)
	}
	return newError(http.StatusBadRequest, "unsupported_operation", "operation must be recall or tool")
}

// ocErr reports a passed deadline as such, and anything else as internal.
func ocErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return newError(http.StatusGatewayTimeout, "deadline_exceeded", "the deadline passed")
	}
	return err
}

func (s *server) ocRecall(ctx context.Context, w http.ResponseWriter, c *caller, req *ocRequest) error {
	maxBytes := ocDefaultBytes
	if req.MaxBytes != nil && *req.MaxBytes > 0 {
		maxBytes = min(*req.MaxBytes, ocMaxBytes)
	}
	query := ""
	if req.Input != nil {
		// The input is the user's own message, which may be long. Recall
		// searches its first limits.max_query_bytes (4 KB by default), the
		// search limit, rather than refusing
		// to recall anything.
		query = strings.TrimSpace(truncateBytes(strings.TrimSpace(withoutNUL(req.Input.Text)), s.maxQueryBytes()))
	}
	if query == "" {
		writeJSON(w, http.StatusOK, map[string]any{"text": "", "sources": []ocSource{}})
		return nil
	}
	start := time.Now()
	recall := engine.Request{Query: query, Limit: ocRecallHits}
	results, err := s.Engine.Search(ctx, c.tenant, c.principal, recall)
	if err != nil {
		return ocErr(ctx, err)
	}
	s.logSearch(c, "memory", recall, len(results), start)
	names := map[string]string{}
	if srcs, err := s.Engine.Store.ListSources(ctx, c.tenant); err == nil {
		for _, src := range srcs {
			names[src.ID] = src.Name
		}
	}
	var text strings.Builder
	sources := []ocSource{}
	for _, h := range results {
		var b strings.Builder
		b.WriteString("## " + h.Title)
		if h.Weak {
			b.WriteString(" (weak match)")
		}
		b.WriteString("\n")
		for _, p := range h.Passages {
			b.WriteString(strings.TrimSpace(p.Text) + "\n")
		}
		if h.URL != "" {
			b.WriteString("Link: " + h.URL)
		} else if n := names[h.SourceID]; n != "" {
			b.WriteString("Source: " + n)
		}
		b.WriteString("\n\n")
		block := b.String()
		if text.Len()+len(block) > maxBytes {
			if text.Len() == 0 {
				text.WriteString(truncateBytes(block, maxBytes))
				sources = append(sources, recallSource(h.DocumentID, h.Title, h.UpdatedAt))
			}
			break
		}
		text.WriteString(block)
		sources = append(sources, recallSource(h.DocumentID, h.Title, h.UpdatedAt))
		if len(sources) >= ocMaxSources {
			break
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"text": strings.TrimRight(text.String(), "\n "), "sources": sources})
	return nil
}

func recallSource(id, title string, updated int64) ocSource {
	src := ocSource{ID: id, Title: truncateBytes(title, ocTitleBytes)}
	if updated > 0 {
		src.UpdatedAt = unixDate(updated)
	}
	return src
}

func (s *server) ocTool(ctx context.Context, w http.ResponseWriter, c *caller, req *ocRequest) error {
	args := req.Arguments
	if len(args) == 0 || string(args) == "null" {
		args = json.RawMessage("{}")
	}
	switch req.Tool {
	case "search":
		var a searchArgs
		if err := json.Unmarshal(args, &a); err != nil {
			return newError(http.StatusBadRequest, "invalid_arguments", "search takes {query, limit?, mode?}")
		}
		// The memory API's short deadline leaves no room for model calls.
		a.Assist = false
		out, err := s.toolSearch(ctx, c, "memory", a)
		if err != nil {
			return toolFailed(ctx, err)
		}
		// Keep the body under the platform's limit; the worst results go.
		for len(out.Results) > 0 && jsonSize(out) > ocResponseBudget {
			out.Results = out.Results[:len(out.Results)-1]
		}
		writeJSON(w, http.StatusOK, map[string]any{"result": out})
		return nil
	case "fetch":
		var a fetchArgs
		if err := json.Unmarshal(args, &a); err != nil {
			return newError(http.StatusBadRequest, "invalid_arguments", "fetch takes {id, offset?, limit?}")
		}
		doc, err := s.toolFetch(ctx, c, a)
		if err != nil {
			return toolFailed(ctx, err)
		}
		// A long document is cut to fit the platform's limit; next_offset
		// says where to read on.
		fitDocument(&doc, ocResponseBudget)
		writeJSON(w, http.StatusOK, map[string]any{"result": doc})
		return nil
	}
	return newError(http.StatusBadRequest, "unknown_tool", "this provider serves the search and fetch tools")
}

func toolFailed(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return newError(http.StatusGatewayTimeout, "deadline_exceeded", "the deadline passed")
	}
	if errors.Is(err, errToolInternal) {
		return newError(http.StatusInternalServerError, "internal", "internal error")
	}
	// toolSearch and toolFetch return only messages safe to show.
	return newError(http.StatusBadRequest, "tool_failed", err.Error())
}

// fitDocument shortens a document's text until it takes at most budget bytes
// as JSON, where a quote or a line break takes more than in the text. It
// always leaves some text, so reading on from NextOffset gets further.
func fitDocument(doc *documentView, budget int) {
	cut := func(n int) {
		if text := truncateBytes(doc.Text, max(n, utf8.UTFMax)); len(text) < len(doc.Text) {
			doc.Text, doc.NextOffset = text, doc.Offset+len(text)
		}
	}
	cut(budget)
	for len(doc.Text) > utf8.UTFMax {
		size := jsonSize(doc)
		if size <= budget {
			return
		}
		cut(min(len(doc.Text)-1, len(doc.Text)*budget/size))
	}
}

// jsonSize is how many bytes writeJSON writes for v, about.
func jsonSize(v any) int {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
	return b.Len()
}

// truncateBytes cuts s to at most n bytes without splitting a character.
func truncateBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
