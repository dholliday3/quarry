package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// The instructions and tool descriptions name no kind of source: they are
// the same for every workspace, and a model told of Slack where none is
// connected says it looked there and found nothing.
const mcpInstructions = "Search the company's connected sources with `search`, then read a whole document with `fetch` when a passage is not enough. Results only include what the person you act for can open at the source. Cite the link of anything you rely on."

// Version is reported to MCP clients.
var Version = "dev"

// errToolInternal is what a tool reports when something inside failed; the
// detail is logged, not shown.
var errToolInternal = errors.New("the tool failed inside Quarry; try again")

type ctxKey int

const callerKey ctxKey = iota

// mcpHandler serves MCP over Streamable HTTP, stateless, with JSON
// responses. Every request is authenticated like the rest of the API; the
// caller reaches tool handlers through the SDK's token info.
func (s *server) mcpHandler() http.Handler {
	srv := mcp.NewServer(&mcp.Implementation{Name: "quarry", Title: "Quarry", Version: Version},
		&mcp.ServerOptions{Instructions: mcpInstructions, Logger: s.Log})
	readOnly := &mcp.ToolAnnotations{ReadOnlyHint: true, OpenWorldHint: new(bool)}
	// The tools answer in text alone. MCP's structured output would send
	// every passage and document a second time, and clients differ in which of
	// the two they give the model.

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "search",
		Title:       "Search company knowledge",
		Description: "Search the company's connected sources for passages relevant to a question. Returns titles, links, sources, dates and passages, best first, limited to what the current person may see. Says when nothing matches well; weak matches are shortened.",
		InputSchema: &jsonschema.Schema{
			Type: "object",
			Properties: map[string]*jsonschema.Schema{
				"query": {Type: "string", Description: "What to look for, in natural language or keywords."},
				"limit": {Type: "integer", Description: fmt.Sprintf("How many documents to return (1 to %d, default %d).", s.Engine.MaxResults(), s.Engine.DefaultResults()),
					Minimum: new(float64(1)), Maximum: new(float64(s.Engine.MaxResults()))},
				"mode":   {Type: "string", Description: "hybrid (default), keyword or vector.", Enum: []any{"hybrid", "keyword", "vector"}},
				"assist": {Type: "boolean", Description: "Ask a language model to rephrase the question and pick the results that answer it. Slower (seconds) and costs model tokens; use for hard or vague questions. Works only if the server has a model set up."},
				"sources": {Type: "array", Items: &jsonschema.Schema{Type: "string"},
					Description: "Only search these sources, each by name, kind or id (such as the source of an earlier result). Leave out to search all of them."},
				"updated_after":  {Type: "string", Description: "Only documents updated at or after this RFC 3339 time or date (2026-12-01). Documents with no known date are left out."},
				"updated_before": {Type: "string", Description: "Only documents updated before this RFC 3339 time or date."},
				"authors": {Type: "array", Items: &jsonschema.Schema{Type: "string"},
					Description: "Only documents by these authors, as the source names them (exact)."},
				"recency_boost": {Type: "number", Minimum: new(float64(0)), Maximum: new(float64(1)),
					Description: "How much to favour newer documents: 0 (default) off, 1 strong. Use about 0.3 when the newest answer matters, such as current plans or policies; use updated_after for what changed in a period."},
			},
			Required:             []string{"query"},
			AdditionalProperties: &jsonschema.Schema{Not: &jsonschema.Schema{}},
		},
		Annotations: readOnly,
	}, s.mcpSearch)

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "fetch",
		Title:       "Read a document",
		Description: fmt.Sprintf("Read one document returned by search, by its id. A long one comes in parts of up to %d bytes; the end of each part says how to read on.", fetchPart),
		InputSchema: &jsonschema.Schema{
			Type: "object",
			Properties: map[string]*jsonschema.Schema{
				"id":     {Type: "string", Description: "The document id from a search result."},
				"offset": {Type: "integer", Description: "Where to start, in bytes: the number the last part gave to read on. Leave out for the start.", Minimum: new(float64(0))},
				"limit":  {Type: "integer", Description: fmt.Sprintf("The most bytes of text to return (default %d, at most %d).", fetchPart, maxFetchPart), Minimum: new(float64(1)), Maximum: new(float64(maxFetchPart))},
			},
			Required:             []string{"id"},
			AdditionalProperties: &jsonschema.Schema{Not: &jsonschema.Schema{}},
		},
		Annotations: readOnly,
	}, s.mcpFetch)

	h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, &mcp.StreamableHTTPOptions{
		Stateless:    true,
		JSONResponse: true,
		Logger:       s.Log,
		// Every request carries a bearer token, which a page in a browser
		// cannot add, so a rebinding attack gains nothing; the check would
		// only refuse Quarry behind a proxy on the same host.
		DisableLocalhostProtection: true,
		MaxRequestBodyBytes:        s.MaxBody,
	})
	// The SDK's bearer middleware carries our caller into tool handlers.
	verify := func(ctx context.Context, _ string, r *http.Request) (*auth.TokenInfo, error) {
		c, ok := r.Context().Value(callerKey).(*caller)
		if !ok {
			return nil, auth.ErrInvalidToken
		}
		return &auth.TokenInfo{UserID: c.token.ID, Extra: map[string]any{"caller": c}}, nil
	}
	withToken := auth.RequireBearerToken(verify, &auth.RequireBearerTokenOptions{AllowMissingExpiration: true})(h)

	kinds := []model.TokenKind{model.Admin, model.Service, model.User}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := s.authenticate(r)
		if err == nil {
			err = allow(c, kinds)
		}
		if err != nil {
			s.writeError(w, r, err)
			return
		}
		withToken.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), callerKey, c)))
	})
}

func mcpCaller(req *mcp.CallToolRequest) (*caller, error) {
	if req.Extra != nil && req.Extra.TokenInfo != nil {
		if c, ok := req.Extra.TokenInfo.Extra["caller"].(*caller); ok {
			return c, nil
		}
	}
	return nil, errors.New("not authenticated")
}

type searchArgs struct {
	Query         string   `json:"query"`
	Limit         int      `json:"limit,omitempty"`
	Mode          string   `json:"mode,omitempty"`
	Sources       []string `json:"sources,omitempty"`
	UpdatedAfter  string   `json:"updated_after,omitempty"`
	UpdatedBefore string   `json:"updated_before,omitempty"`
	Authors       []string `json:"authors,omitempty"`
	RecencyBoost  float64  `json:"recency_boost,omitempty"`
	Assist        bool     `json:"assist,omitempty"`
}

type searchOutput struct {
	Results []engine.Result    `json:"results"`
	Assist  *engine.AssistInfo `json:"assist,omitempty"`
}

func (s *server) mcpSearch(ctx context.Context, req *mcp.CallToolRequest, args searchArgs) (*mcp.CallToolResult, any, error) {
	c, err := mcpCaller(req)
	if err != nil {
		return nil, nil, err
	}
	out, err := s.toolSearch(ctx, c, "mcp", args)
	if err != nil {
		return nil, nil, err
	}
	text := searchText(out.Results)
	if a := out.Assist; a != nil {
		head := fmt.Sprintf("Assisted by %s: %d ms, %d model calls, %d tokens in, %d out.", a.Model, a.Millis, a.ModelCalls, a.PromptTokens, a.CompletionTokens)
		if a.Error != "" {
			head += " Not fully assisted (" + a.Error + "); these are plain search results."
		}
		text = head + "\n\n" + text
	}
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}, nil, nil
}

// toolSearch runs the search tool for MCP and /oc/memory. Its errors are
// safe to show: anything internal is logged and replaced.
func (s *server) toolSearch(ctx context.Context, c *caller, via string, args searchArgs) (searchOutput, error) {
	if strings.TrimSpace(args.Query) == "" {
		return searchOutput{}, errors.New("query is required")
	}
	req, err := s.request(searchBody{Query: args.Query, Limit: args.Limit, Mode: args.Mode, Sources: args.Sources,
		UpdatedAfter: args.UpdatedAfter, UpdatedBefore: args.UpdatedBefore, Authors: args.Authors, RecencyBoost: args.RecencyBoost})
	if err != nil {
		return searchOutput{}, errors.New(err.(*apiError).message)
	}
	if req.SourceIDs, err = s.resolveSources(ctx, c, req.SourceIDs); err != nil {
		var ae *apiError
		if errors.As(err, &ae) {
			return searchOutput{}, errors.New(ae.message)
		}
		s.Log.Error("search tool failed", "error", err)
		return searchOutput{}, errToolInternal
	}
	ctx, cancel := context.WithTimeout(ctx, defaultTimeout)
	defer cancel()
	start := time.Now()
	if args.Assist {
		if ok, _ := s.assistRate.allow(c.token.ID); !ok {
			return searchOutput{}, errors.New("too many assisted searches with this token; try again shortly")
		}
		results, info, err := s.Engine.AssistedSearch(ctx, c.tenant, c.principal, req)
		if errors.Is(err, engine.ErrAssistOff) || errors.Is(err, engine.ErrAssistBusy) {
			return searchOutput{}, err
		}
		if err != nil {
			s.Log.Error("search tool failed", "error", err)
			return searchOutput{}, errToolInternal
		}
		s.logSearch(c, via, req, len(results), start)
		return searchOutput{Results: results, Assist: &info}, nil
	}
	results, err := s.Engine.Search(ctx, c.tenant, c.principal, req)
	if err != nil {
		s.Log.Error("search tool failed", "error", err)
		return searchOutput{}, errToolInternal
	}
	s.logSearch(c, via, req, len(results), start)
	return searchOutput{Results: results}, nil
}

// weakPassage is how much of a weak match's text is shown, in bytes: enough
// to tell whether it is worth fetching.
const weakPassage = 300

// searchText is a search's results as the model reads them.
func searchText(results []engine.Result) string {
	if len(results) == 0 {
		return "Nothing found that the current person can see. Other words may find more."
	}
	var b strings.Builder
	if !slices.ContainsFunc(results, func(r engine.Result) bool { return !r.Weak }) {
		b.WriteString("No good match. These are only the nearest documents and probably do not answer the question.\n\n")
	}
	for i, r := range results {
		if i > 0 {
			b.WriteString("\n\n")
		}
		fmt.Fprintf(&b, "%d. %s\n   id: %s | source: %s", i+1, r.Title, r.DocumentID, sourceLabel(r.Source, r.SourceKind, r.SourceID))
		if r.UpdatedAt > 0 {
			fmt.Fprintf(&b, " | updated: %s", unixDate(r.UpdatedAt))
		}
		if r.Weak {
			b.WriteString(" | weak match")
			if len(r.MissingWords) > 0 {
				b.WriteString(", lacks: " + strings.Join(r.MissingWords, ", "))
			}
		}
		if r.URL != "" {
			fmt.Fprintf(&b, "\n   link: %s", r.URL)
		}
		for _, p := range r.Passages {
			text := strings.Join(strings.Fields(p.Text), " ")
			if r.Weak {
				if short := truncateBytes(text, weakPassage); short != text {
					text = short + "..."
				}
			}
			fmt.Fprintf(&b, "\n   %s", text)
			if r.Weak {
				break
			}
		}
	}
	return b.String()
}

// sourceLabel names a source for a reader: "Handbook (google_drive)".
func sourceLabel(name, kind, id string) string {
	if name == "" {
		return id
	}
	return fmt.Sprintf("%s (%s)", name, kind)
}

func unixDate(sec int64) string { return time.Unix(sec, 0).UTC().Format(time.RFC3339) }

type fetchArgs struct {
	ID     string `json:"id"`
	Offset int    `json:"offset,omitempty"`
	Limit  int    `json:"limit,omitempty"`
}

// A document's text comes to a model in parts. fetchPart is about 10,000
// tokens of English, past which Claude Code warns of a large tool result (it
// refuses one over 25,000); maxFetchPart is for clients that take more.
const (
	fetchPart    = 40_000
	maxFetchPart = 200_000
)

func (s *server) mcpFetch(ctx context.Context, req *mcp.CallToolRequest, args fetchArgs) (*mcp.CallToolResult, any, error) {
	c, err := mcpCaller(req)
	if err != nil {
		return nil, nil, err
	}
	if args.Limit <= 0 {
		args.Limit = fetchPart
	}
	args.Limit = min(args.Limit, maxFetchPart)
	doc, err := s.toolFetch(ctx, c, args)
	if err != nil {
		return nil, nil, err
	}
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: documentText(doc)}}}, nil, nil
}

// documentText is a document, or a part of one, as the model reads it.
func documentText(doc documentView) string {
	var b strings.Builder
	b.WriteString(doc.Title + "\n")
	if doc.URL != "" {
		b.WriteString("link: " + doc.URL + "\n")
	}
	b.WriteString("source: " + sourceLabel(doc.Source, doc.SourceKind, doc.SourceID) + "\n")
	if doc.UpdatedAt > 0 {
		b.WriteString("updated: " + unixDate(doc.UpdatedAt) + "\n")
	}
	if doc.Offset > 0 || doc.NextOffset > 0 {
		fmt.Fprintf(&b, "part: bytes %d to %d of %d\n", doc.Offset, doc.Offset+len(doc.Text), doc.Size)
	}
	b.WriteString("\n" + doc.Text)
	if doc.NextOffset > 0 {
		fmt.Fprintf(&b, "\n\n[%d more bytes. To read on, fetch %s with offset %d.]", doc.Size-doc.NextOffset, doc.ID, doc.NextOffset)
	}
	return b.String()
}

func (s *server) toolFetch(ctx context.Context, c *caller, args fetchArgs) (documentView, error) {
	id := strings.TrimSpace(args.ID)
	if id == "" {
		return documentView{}, errors.New("id is required")
	}
	ctx, cancel := context.WithTimeout(ctx, defaultTimeout)
	defer cancel()
	d, err := s.readDocument(ctx, c, id, args.Offset, args.Limit)
	if errors.Is(err, store.ErrNotFound) {
		return documentView{}, fmt.Errorf("no document %s that the current person can open", id)
	}
	var ae *apiError
	if errors.As(err, &ae) {
		return documentView{}, errors.New(ae.message)
	}
	if err != nil {
		s.Log.Error("fetch tool failed", "document", id, "error", err)
		return documentView{}, errToolInternal
	}
	return d, nil
}
