package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/store"
)

// Search request limits, unless Deps.Limits says otherwise: a question,
// not a document; a filter, not a list of everything. They bound the work
// one request can ask for.
const (
	searchMaxBody   = 64 << 10
	maxQueryBytes   = 4 << 10
	maxFilterValues = 50
)

// Limits bounds what one request can ask for (the limits.* settings).
// Zero values mean the defaults above.
type Limits struct {
	MaxQueryBytes   int
	MaxFilterValues int
	SearchBodyBytes int64
}

func orDefault[T int | int64](v, def T) T {
	if v > 0 {
		return v
	}
	return def
}

func (s *server) maxQueryBytes() int { return orDefault(s.Limits.MaxQueryBytes, maxQueryBytes) }

// searchBody is POST /v1/search, and the search tool's arguments over MCP
// and /oc/memory.
type searchBody struct {
	Query string `json:"query"`
	Limit int    `json:"limit"`
	Mode  string `json:"mode"`
	// Sources are source ids, names or kinds (such as slack).
	Sources       []string `json:"sources"`
	UpdatedAfter  string   `json:"updated_after"`
	UpdatedBefore string   `json:"updated_before"`
	Authors       []string `json:"authors"`
	RecencyBoost  float64  `json:"recency_boost"`
	// Assist asks a language model to rewrite the question and pick the
	// results (off unless asked for; slower and billed per token).
	Assist bool `json:"assist"`
}

// withoutNUL drops NUL bytes from a query: Postgres refuses them in text,
// in the search log as in a search.
func withoutNUL(s string) string { return strings.ReplaceAll(s, "\x00", "") }

func (s *server) request(b searchBody) (engine.Request, error) {
	mode := search.Mode(strings.TrimSpace(b.Mode))
	switch mode {
	case "", search.Hybrid, search.Keyword, search.Vector:
	default:
		return engine.Request{}, badRequest("mode must be hybrid, keyword or vector")
	}
	if b.Limit < 0 {
		return engine.Request{}, badRequest("limit must be 1 or more")
	}
	if n := s.maxQueryBytes(); len(b.Query) > n {
		return engine.Request{}, badRequest("query is over %d bytes", n)
	}
	if n := orDefault(s.Limits.MaxFilterValues, maxFilterValues); len(b.Sources) > n || len(b.Authors) > n {
		return engine.Request{}, badRequest("sources and authors take up to %d values each", n)
	}
	if hasNUL(b.Authors...) {
		return engine.Request{}, badRequest("authors may not contain NUL bytes")
	}
	if _, err := engine.ParseTime("updated_after", b.UpdatedAfter); err != nil {
		return engine.Request{}, badRequest("%s", err.Error())
	}
	if _, err := engine.ParseTime("updated_before", b.UpdatedBefore); err != nil {
		return engine.Request{}, badRequest("%s", err.Error())
	}
	if b.RecencyBoost < 0 || b.RecencyBoost > 1 {
		return engine.Request{}, badRequest("recency_boost must be between 0 and 1")
	}
	return engine.Request{Query: withoutNUL(b.Query), Limit: b.Limit, Mode: mode, SourceIDs: b.Sources,
		UpdatedAfter: b.UpdatedAfter, UpdatedBefore: b.UpdatedBefore, Authors: b.Authors, RecencyBoost: b.RecencyBoost}, nil
}

// resolveSources turns source ids, names and kinds into ids, among the
// sources the caller may see (visibleSources). A value that names none is
// an error, so a typo (or a source outside a token's scope) does not
// quietly search everything or nothing; the error is the same for a
// source that does not exist and one the caller may not see, so it
// reveals neither.
func (s *server) resolveSources(ctx context.Context, c *caller, values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	scoped, err := s.scopedSources(ctx, c)
	if err != nil {
		return nil, err
	}
	// Only the sources the values name are checked for a readable
	// document: the check costs a lookup per source, and a search names
	// few of the sources in scope. A value that names none of them is
	// reported below, with those that name only sources the caller may not
	// see: reporting it here would tell the two apart.
	var named []model.Source
	for _, v := range values {
		ids, _ := model.MatchSources(scoped, []string{v})
		for _, src := range scoped {
			if slices.Contains(ids, src.ID) && !slices.ContainsFunc(named, func(n model.Source) bool { return n.ID == src.ID }) {
				named = append(named, src)
			}
		}
	}
	visible, err := s.readableOnly(ctx, c, named)
	if err != nil {
		return nil, err
	}
	ids, unmatched := model.MatchSources(visible, values)
	if unmatched != "" {
		return nil, badRequest("no source with the id, name or kind %q", unmatched)
	}
	return ids, nil
}

// visibleSources lists the sources a caller may know of. Admins know
// every source; another token, those in its scope, and of those, unless
// access.list_all_sources is on, only the ones holding a document its
// person may read.
func (s *server) visibleSources(ctx context.Context, c *caller) ([]model.Source, error) {
	scoped, err := s.scopedSources(ctx, c)
	if err != nil {
		return nil, err
	}
	return s.readableOnly(ctx, c, scoped)
}

// scopedSources lists the sources in the caller's token scope.
func (s *server) scopedSources(ctx context.Context, c *caller) ([]model.Source, error) {
	all, err := s.Engine.Store.ListSources(ctx, c.tenant)
	if err != nil {
		return nil, err
	}
	var scoped []model.Source
	for _, src := range all {
		if c.principal.InScope(src.ID) {
			scoped = append(scoped, src)
		}
	}
	return scoped, nil
}

// readableOnly keeps, of srcs, those the caller may know of: all of them
// for an admin or with access.list_all_sources, else those holding a
// document the caller's person may read.
func (s *server) readableOnly(ctx context.Context, c *caller, srcs []model.Source) ([]model.Source, error) {
	if c.kind == model.Admin || s.ListAllSources {
		return srcs, nil
	}
	ids := make([]string, 0, len(srcs))
	for _, src := range srcs {
		ids = append(ids, src.ID)
	}
	readable, err := s.Engine.Store.ReadableSources(ctx, c.tenant, c.principal.Tokens, ids)
	if err != nil {
		return nil, err
	}
	var out []model.Source
	for _, src := range srcs {
		if readable[src.ID] {
			out = append(out, src)
		}
	}
	return out, nil
}

func (s *server) search(w http.ResponseWriter, r *http.Request, c *caller) error {
	var body searchBody
	if err := decode(r, &body, true); err != nil {
		return err
	}
	req, err := s.request(body)
	if err != nil {
		return err
	}
	if req.SourceIDs, err = s.resolveSources(r.Context(), c, req.SourceIDs); err != nil {
		return err
	}
	start := time.Now()
	if body.Assist {
		if ok, wait := s.assistRate.allow(c.token.ID); !ok {
			return rateLimited("assist_rate_limited", "assisted searches", wait)
		}
		results, info, err := s.Engine.AssistedSearch(r.Context(), c.tenant, c.principal, req)
		if errors.Is(err, engine.ErrAssistOff) {
			return badRequest("assist: %s (set QUARRY_ASSIST_URL and QUARRY_ASSIST_MODEL)", err.Error())
		}
		if errors.Is(err, engine.ErrAssistBusy) {
			return newError(http.StatusTooManyRequests, "assist_busy", err.Error())
		}
		if err != nil {
			return err
		}
		s.logSearch(c, "api", req, len(results), start)
		writeJSON(w, http.StatusOK, map[string]any{"results": results, "assist": info})
		return nil
	}
	results, err := s.Engine.Search(r.Context(), c.tenant, c.principal, req)
	if err != nil {
		return err
	}
	s.logSearch(c, "api", req, len(results), start)
	writeJSON(w, http.StatusOK, map[string]any{"results": results})
	return nil
}

// documentView is a fetched document. It never carries the ACL: who else
// may read a document is not the reader's business.
type documentView struct {
	ID         string `json:"id"`
	SourceID   string `json:"source_id"`
	Source     string `json:"source"`
	SourceKind string `json:"source_kind"`
	ExternalID string `json:"external_id"`
	Title      string `json:"title"`
	URL        string `json:"url,omitempty"`
	Author     string `json:"author,omitempty"`
	UpdatedAt  int64  `json:"updated_at,omitempty"`
	Text       string `json:"text"`
	// Size is the length of the whole text in bytes. Text starts at Offset,
	// and NextOffset is where the rest starts, 0 when there is none.
	Size       int `json:"size"`
	Offset     int `json:"offset,omitempty"`
	NextOffset int `json:"next_offset,omitempty"`
}

// readDocument fetches the part of a document that starts at offset and is
// at most limit bytes long; limit 0 is all of it.
func (s *server) readDocument(ctx context.Context, c *caller, id string, offset, limit int) (documentView, error) {
	d, err := s.Engine.Fetch(ctx, c.tenant, c.principal, id)
	if err != nil {
		return documentView{}, err
	}
	src, err := s.Engine.Store.GetSource(ctx, c.tenant, d.SourceID)
	if err != nil {
		return documentView{}, err
	}
	v := documentView{ID: d.ID, SourceID: d.SourceID, Source: src.Name, SourceKind: src.Kind, ExternalID: d.ExternalID, Title: d.Title,
		URL: d.URL, Author: d.Author, UpdatedAt: d.UpdatedAt, Text: d.Body, Size: len(d.Body)}
	if offset < 0 || limit < 0 {
		return documentView{}, badRequest("offset and limit must not be negative")
	}
	if offset > 0 && offset >= v.Size {
		return documentView{}, badRequest("offset %d is past the end: the text is %d bytes long", offset, v.Size)
	}
	v.cut(offset, limit)
	return v, nil
}

// cut keeps the part of the text that starts at offset, or at the start of
// the character there, and is at most limit bytes long. It ends the part at
// a line or word where one ends near enough.
func (v *documentView) cut(offset, limit int) {
	for offset > 0 && !utf8.RuneStart(v.Text[offset]) {
		offset--
	}
	v.Offset, v.NextOffset, v.Text = offset, 0, v.Text[offset:]
	if limit == 0 || len(v.Text) <= limit {
		return
	}
	part := truncateBytes(v.Text, limit)
	if part == "" { // limit is less than the first character
		_, n := utf8.DecodeRuneInString(v.Text)
		part = v.Text[:n]
	}
	for _, end := range []string{"\n", " "} {
		if i := strings.LastIndex(part, end); i > 0 && i >= len(part)*4/5 {
			part = part[:i+1]
			break
		}
	}
	v.Text = part
	if offset+len(part) < v.Size {
		v.NextOffset = offset + len(part)
	}
}

func (s *server) getDocument(w http.ResponseWriter, r *http.Request, c *caller) error {
	offset := 0
	if r.URL.Query().Get("offset") != "0" {
		var err error
		if offset, err = queryInt(r, "offset", 0, math.MaxInt); err != nil {
			return err
		}
	}
	limit, err := queryInt(r, "limit", 0, math.MaxInt)
	if err != nil {
		return err
	}
	// Not found and not permitted look the same.
	d, err := s.readDocument(r.Context(), c, r.PathValue("id"), offset, limit)
	if errors.Is(err, store.ErrNotFound) {
		return notFound("document")
	}
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, d)
	return nil
}

// sourceView is a source as admins see it; others see only the identity
// fields and when it last synced.
type sourceView struct {
	ID            string            `json:"id"`
	Kind          string            `json:"kind"`
	Name          string            `json:"name"`
	ContentMode   model.ContentMode `json:"content_mode"`
	LastSyncAt    *time.Time        `json:"last_sync_at"`
	Config        json.RawMessage   `json:"config,omitempty"`
	Documents     *int64            `json:"documents,omitempty"`
	LastError     *string           `json:"last_error,omitempty"`
	Syncing       *bool             `json:"syncing,omitempty"`
	SyncRequested *bool             `json:"sync_requested,omitempty"`
	// Admins also see the source's prunes, as on the status page.
	LastPruneAt    *time.Time `json:"last_prune_at,omitempty"`
	LastPruneError *string    `json:"last_prune_error,omitempty"`
}

func (s *server) viewSource(src model.Source, admin bool, count int64) sourceView {
	v := sourceView{ID: src.ID, Kind: src.Kind, Name: src.Name, ContentMode: src.ContentMode, LastSyncAt: src.LastSyncAt}
	if admin {
		v.Config = s.hideSecrets(src.Kind, src.Config)
		v.Documents = &count
		v.LastError = &src.LastError
		v.Syncing = &src.Syncing
		v.SyncRequested = &src.SyncRequested
		var perr string
		v.LastPruneAt, perr = pruneOf(src)
		v.LastPruneError = &perr
	}
	return v
}

func (s *server) listSources(w http.ResponseWriter, r *http.Request, c *caller) error {
	srcs, err := s.visibleSources(r.Context(), c)
	if err != nil {
		return err
	}
	admin := c.kind == model.Admin
	var counts map[string]int64
	if admin {
		if counts, err = s.Engine.Store.DocumentCounts(r.Context(), c.tenant); err != nil {
			return err
		}
	}
	out := make([]sourceView, 0, len(srcs))
	for _, src := range srcs {
		out = append(out, s.viewSource(src, admin, counts[src.ID]))
	}
	writeJSON(w, http.StatusOK, map[string]any{"sources": out})
	return nil
}

type createSourceBody struct {
	Kind        string          `json:"kind"`
	Name        string          `json:"name"`
	Config      json.RawMessage `json:"config"`
	ContentMode string          `json:"content_mode"`
}

func (s *server) createSource(w http.ResponseWriter, r *http.Request, c *caller) error {
	var body createSourceBody
	if err := decode(r, &body, true); err != nil {
		return err
	}
	body.Kind = strings.TrimSpace(body.Kind)
	body.Name = strings.TrimSpace(body.Name)
	if err := checkSourceName(body.Name); err != nil {
		return err
	}
	if !slices.Contains(s.Runner.Registry.Kinds(), body.Kind) {
		return badRequest("unknown source kind %q; expected one of %s", body.Kind, strings.Join(s.Runner.Registry.Kinds(), ", "))
	}
	mode := model.ContentMode(strings.TrimSpace(body.ContentMode))
	switch mode {
	case "":
		mode = model.Full
	case model.Full, model.IndexOnly:
	default:
		return badRequest("content_mode must be full or index_only")
	}
	if mode == model.IndexOnly && body.Kind == "push" {
		return badRequest("push sources cannot be index_only: Quarry cannot read their items back")
	}
	cfg, err := s.checkConfig(r.Context(), c.tenant, body.Kind, mode, body.Config, nil)
	if err != nil {
		return err
	}
	src, err := s.Engine.Store.CreateSource(r.Context(), model.Source{TenantID: c.tenant, Kind: body.Kind, Name: body.Name, Config: cfg, ContentMode: mode})
	if errors.Is(err, store.ErrConflict) {
		return newError(http.StatusConflict, "conflict", "a source with that name exists")
	}
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusCreated, s.viewSource(src, true, 0))
	return nil
}

func checkSourceName(name string) error {
	if name == "" || len(name) > 200 || hasNUL(name) {
		return badRequest("name is required, up to 200 characters, with no NUL bytes")
	}
	return nil
}

// checkConfig checks a source config given over the API, as strictly for
// a change as for a new source, and returns it ({} for none). stored is the
// config it replaces, if any.
func (s *server) checkConfig(ctx context.Context, tenant, kind string, mode model.ContentMode, cfg, stored json.RawMessage) (json.RawMessage, error) {
	if len(cfg) == 0 || string(cfg) == "null" {
		cfg = json.RawMessage("{}")
	}
	tree, err := configTree(cfg)
	if err != nil || tree == nil {
		return nil, badRequest("config must be a JSON object")
	}
	if err := s.checkSecrets(kind, tree, stored); err != nil {
		return nil, err
	}
	// What was checked is what is stored: of a key given twice, one value.
	if cfg, err = json.Marshal(tree); err != nil {
		return nil, err
	}
	conn, err := s.validateConfig(ctx, tenant, kind, tree)
	if err != nil {
		return nil, err
	}
	if _, ok := conn.(connector.Fetcher); mode == model.IndexOnly && !ok {
		return nil, badRequest("%s sources cannot be index_only: they cannot read an item back from the source", kind)
	}
	return cfg, nil
}

// hiddenSecret stands in for a credential stored in a source's config as
// written, which builds before this one allowed. Sent back in a change, it
// means the stored one.
const hiddenSecret = "[hidden]"

// configTree parses a source's config, numbers as they are written.
func configTree(config json.RawMessage) (map[string]any, error) {
	var tree map[string]any
	dec := json.NewDecoder(bytes.NewReader(config))
	dec.UseNumber()
	err := dec.Decode(&tree)
	return tree, err
}

// literalSecrets returns the keys of a config that hold a credential as it
// is, not a reference to one. A connector reads its config with
// encoding/json, to which Token and TOKEN are token too.
func (s *server) literalSecrets(kind string, tree map[string]any) []string {
	var keys []string
	for key, v := range tree {
		text, isText := v.(string)
		if v == nil || isText && (text == "" || isRef(text)) {
			continue
		}
		if slices.ContainsFunc(s.Runner.Registry.Secrets(kind), func(name string) bool { return strings.EqualFold(name, key) }) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys
}

// checkSecrets refuses credentials given as they are: the config is stored
// in plain text and shown to admins, so it may only refer to them. One that
// is already stored may stay, and takes the place of hiddenSecret in tree.
func (s *server) checkSecrets(kind string, tree map[string]any, stored json.RawMessage) error {
	literal := s.literalSecrets(kind, tree)
	if len(literal) == 0 {
		return nil
	}
	var old map[string]any
	if len(stored) > 0 {
		var err error
		if old, err = configTree(stored); err != nil {
			return err
		}
	}
	for _, key := range literal {
		kept := false
		for _, name := range s.literalSecrets(kind, old) {
			if strings.EqualFold(name, key) && (tree[key] == hiddenSecret || reflect.DeepEqual(tree[key], old[name])) {
				tree[key], kept = old[name], true
				break
			}
		}
		if !kept {
			return badRequest(`%s must not be written into the config: store it with PUT /v1/secrets/NAME and give "secret:NAME", or set it on the server as %sNAME and give "env:%[2]sNAME"`, key, secrets.EnvPrefix)
		}
	}
	return nil
}

// hideSecrets returns a source's config as admins see it: references to
// credentials show, credentials do not.
func (s *server) hideSecrets(kind string, config json.RawMessage) json.RawMessage {
	tree, err := configTree(config)
	if err != nil {
		return nil // nothing in it can be shown to be safe
	}
	for _, key := range s.literalSecrets(kind, tree) {
		tree[key] = hiddenSecret
	}
	out, _ := json.Marshal(tree)
	return out
}

type updateSourceBody struct {
	Name   *string         `json:"name"`
	Config json.RawMessage `json:"config"`
}

// updateSource is PATCH /v1/sources/{id}: a new config, a new name, or
// both. A config is checked as strictly as a new source's and replaces
// the old one whole. A changed config starts the source over: its cursor
// is cleared, so the next run reads everything again and a permission
// change reaches every document, and a run is requested now.
func (s *server) updateSource(w http.ResponseWriter, r *http.Request, c *caller) error {
	var body updateSourceBody
	if err := decode(r, &body, true); err != nil {
		return err
	}
	src, err := s.getSource(r.Context(), c.tenant, r.PathValue("id"))
	if err != nil {
		return err
	}
	if body.Name == nil && body.Config == nil {
		return badRequest("give a name, a config or both")
	}
	name := src.Name
	if body.Name != nil {
		name = strings.TrimSpace(*body.Name)
		if err := checkSourceName(name); err != nil {
			return err
		}
	}
	cfg := src.Config
	if body.Config != nil {
		if cfg, err = s.checkConfig(r.Context(), c.tenant, src.Kind, src.ContentMode, body.Config, src.Config); err != nil {
			return err
		}
	}
	changed := !sameJSON(cfg, src.Config)
	// Push sources have no cursor and no runs: their config only says
	// which group namespaces they may define.
	resync := changed && src.Kind != "push"
	if resync && !s.work.start() {
		return newError(http.StatusServiceUnavailable, "shutting_down", "the server is shutting down")
	}
	updated, err := s.Engine.Store.UpdateSource(r.Context(), c.tenant, src.ID, name, cfg, resync)
	if err != nil {
		if resync {
			s.work.done()
		}
		switch {
		case errors.Is(err, store.ErrConflict):
			return newError(http.StatusConflict, "conflict", "a source with that name exists")
		case errors.Is(err, store.ErrNotFound):
			return notFound("source")
		}
		return err
	}
	if keys := changedKeys(src.Config, cfg); len(keys) > 0 || name != src.Name {
		// Key names only: a config's values can be credentials.
		attrs := []any{"source", updated.ID, "kind", updated.Kind, "token", c.token.ID, "changed_keys", keys}
		if name != src.Name {
			attrs = append(attrs, "old_name", src.Name, "new_name", name)
		}
		if resync {
			attrs = append(attrs, "restarted", true)
		}
		s.Log.Info("source updated", attrs...)
	}
	if resync {
		go func() {
			defer s.work.done()
			s.runChangedSync(updated)
		}()
	}
	counts, err := s.Engine.Store.DocumentCounts(r.Context(), c.tenant)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, s.viewSource(updated, true, counts[updated.ID]))
	return nil
}

// changedKeys names the top-level keys of two JSON objects whose values
// differ, or that only one has, sorted.
func changedKeys(a, b json.RawMessage) []string {
	var x, y map[string]any
	json.Unmarshal(a, &x)
	json.Unmarshal(b, &y)
	keys := []string{}
	for k, v := range x {
		if w, ok := y[k]; !ok || !reflect.DeepEqual(v, w) {
			keys = append(keys, k)
		}
	}
	for k := range y {
		if _, ok := x[k]; !ok {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

// sameJSON says whether two JSON documents hold the same values, whatever
// their key order and spacing (Postgres keeps configs normalised).
func sameJSON(a, b json.RawMessage) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}

// validateConfig builds the connector a config describes, with its
// references resolved, to report a bad config now rather than at the first
// sync. Resolved values never reach the client: a config cannot reveal a
// stored secret through an error message.
func (s *server) validateConfig(ctx context.Context, tenant, kind string, tree map[string]any) (connector.Connector, error) {
	var refs []string
	collectRefs(tree, &refs)
	var names map[string]bool
	values := map[string]string{}
	for _, ref := range refs {
		if _, done := values[ref]; done {
			continue
		}
		switch {
		case strings.HasPrefix(ref, "secret:"):
			if names == nil {
				list, err := s.Engine.Store.SecretNames(ctx, tenant)
				if err != nil {
					return nil, err
				}
				names = map[string]bool{}
				for _, n := range list {
					names[n] = true
				}
			}
			name := strings.TrimPrefix(ref, "secret:")
			if !names[name] {
				return nil, badRequest("config refers to secret %q, which does not exist; store it with PUT /v1/secrets/%s first", name, name)
			}
		case strings.HasPrefix(ref, "env:"):
			name := strings.TrimPrefix(ref, "env:")
			if !strings.HasPrefix(name, secrets.EnvPrefix) {
				return nil, badRequest("config may only refer to environment variables starting with %s", secrets.EnvPrefix)
			}
			if os.Getenv(name) == "" {
				return nil, badRequest("config refers to environment variable %s, which is not set on the server", name)
			}
		}
		v, err := s.resolveRef(ctx, tenant, ref)
		if errors.Is(err, secrets.ErrNoKey) {
			return nil, badRequest("stored secrets are disabled on this server (no master key)")
		}
		if err != nil {
			return nil, err
		}
		values[ref] = v
	}
	resolved, err := json.Marshal(replaceRefs(tree, values))
	if err != nil {
		return nil, err
	}
	conn, err := s.Runner.Registry.Build(kind, resolved, s.Runner.Env)
	if err != nil {
		return nil, badRequest("%s", redact(err.Error(), values))
	}
	return conn, nil
}

// resolveRef resolves one "secret:" or "env:" reference.
func (s *server) resolveRef(ctx context.Context, tenant, ref string) (string, error) {
	raw, _ := json.Marshal(ref)
	out, err := s.Secrets.Resolve(ctx, tenant, raw)
	if err != nil {
		return "", err
	}
	var v string
	err = json.Unmarshal(out, &v)
	return v, err
}

func isRef(s string) bool { return strings.HasPrefix(s, "secret:") || strings.HasPrefix(s, "env:") }

func collectRefs(v any, out *[]string) {
	switch x := v.(type) {
	case string:
		if isRef(x) {
			*out = append(*out, x)
		}
	case []any:
		for _, e := range x {
			collectRefs(e, out)
		}
	case map[string]any:
		for _, e := range x {
			collectRefs(e, out)
		}
	}
}

// replaceRefs returns a copy of v with references replaced by values.
func replaceRefs(v any, values map[string]string) any {
	switch x := v.(type) {
	case string:
		if r, ok := values[x]; ok {
			return r
		}
		return x
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = replaceRefs(e, values)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = replaceRefs(e, values)
		}
		return out
	}
	return v
}

// redact removes every resolved value from msg, longest first.
func redact(msg string, values map[string]string) string {
	vals := make([]string, 0, len(values))
	for _, v := range values {
		if v != "" {
			vals = append(vals, v)
			if q, err := json.Marshal(v); err == nil {
				vals = append(vals, string(q[1:len(q)-1]))
			}
		}
	}
	sort.Slice(vals, func(i, j int) bool { return len(vals[i]) > len(vals[j]) })
	for _, v := range vals {
		msg = strings.ReplaceAll(msg, v, "[redacted]")
	}
	return msg
}

func (s *server) deleteSource(w http.ResponseWriter, r *http.Request, c *caller) error {
	err := s.Engine.Store.DeleteSource(r.Context(), c.tenant, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		return notFound("source")
	}
	if err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *server) getSource(ctx context.Context, tenant, id string) (model.Source, error) {
	src, err := s.Engine.Store.GetSource(ctx, tenant, id)
	if errors.Is(err, store.ErrNotFound) {
		return src, notFound("source")
	}
	return src, err
}

// syncSource records a request for a run, so one happens even if this
// server stops, and starts one here now unless another run holds the
// source.
func (s *server) syncSource(w http.ResponseWriter, r *http.Request, c *caller) error {
	src, err := s.getSource(r.Context(), c.tenant, r.PathValue("id"))
	if err != nil {
		return err
	}
	if src.Kind == "push" {
		return badRequest("push sources receive events; there is nothing to sync")
	}
	// The sync outlives this request but not the server: Close cancels it
	// and waits. Once Close has begun no sync can start here, so say so
	// rather than accept the request; the client retries on another
	// server.
	if !s.work.start() {
		return newError(http.StatusServiceUnavailable, "shutting_down", "the server is shutting down")
	}
	if err := s.Engine.Store.RequestSync(r.Context(), c.tenant, src.ID, true); err != nil {
		s.work.done()
		if errors.Is(err, store.ErrNotFound) {
			return notFound("source")
		}
		return err
	}
	go func() {
		defer s.work.done()
		s.runSync(src)
	}()
	writeJSON(w, http.StatusAccepted, map[string]bool{"requested": true})
	return nil
}

func (s *server) runSync(src model.Source) {
	// SyncOnce records and logs a failed run itself.
	if _, err := s.Runner.SyncOnce(s.ctx, src); errors.Is(err, store.ErrFenced) {
		s.Log.Debug("source is already syncing; the request waits for the next run", "source", src.ID)
	}
}

// runChangedSync runs a source whose config just changed. If another run
// holds the source, that run took the lease after the change (the change
// cleared any earlier lease) and so reads the new config; the source is
// asked to run again all the same, so its next run follows soon rather
// than at the next interval.
func (s *server) runChangedSync(src model.Source) {
	_, err := s.Runner.SyncOnce(s.ctx, src)
	if !errors.Is(err, store.ErrFenced) {
		return // SyncOnce records and logs a run's outcome itself
	}
	if err := s.Engine.Store.RequestSync(s.ctx, src.TenantID, src.ID, true); err != nil && !errors.Is(err, store.ErrNotFound) {
		s.Log.Warn("could not request a sync after a config change", "source", src.ID, "error", err)
		return
	}
	s.Log.Info("source was already syncing after its config changed; another run is requested", "source", src.ID)
}

type principalBody struct {
	Name string `json:"name"`
}

func (s *server) putPrincipal(w http.ResponseWriter, r *http.Request, c *caller) error {
	email := acl.NormalizeEmail(r.PathValue("email"))
	if !strings.Contains(email, "@") {
		return badRequest("expected an email address")
	}
	var body principalBody
	if err := decode(r, &body, true); err != nil {
		return err
	}
	if hasNUL(body.Name) {
		return badRequest("name may not contain NUL bytes")
	}
	if err := s.Engine.Store.SetPerson(r.Context(), c.tenant, email, strings.TrimSpace(body.Name)); err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]string{"email": email, "name": strings.TrimSpace(body.Name)})
	return nil
}

type partitionBody struct {
	Email string `json:"email"`
}

func (s *server) putPartition(w http.ResponseWriter, r *http.Request, c *caller) error {
	partition := r.PathValue("partition")
	if strings.TrimSpace(partition) == "" || len(partition) > 512 {
		return badRequest("partition is required, up to 512 bytes")
	}
	var body partitionBody
	if err := decode(r, &body, true); err != nil {
		return err
	}
	email := acl.NormalizeEmail(body.Email)
	if !strings.Contains(email, "@") {
		return badRequest("email must be an email address")
	}
	if hasNUL(email) {
		return badRequest("email may not contain NUL bytes")
	}
	// Bindings are kept per tenant, so no tenant can take over another's.
	if err := s.Engine.Store.SetPartition(r.Context(), c.tenant, partition, email); err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]string{"partition": partition, "email": email})
	return nil
}

func (s *server) listTokens(w http.ResponseWriter, r *http.Request, c *caller) error {
	toks, err := s.Engine.Store.ListTokens(r.Context(), c.tenant)
	if err != nil {
		return err
	}
	if toks == nil {
		toks = []model.Token{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"tokens": toks})
	return nil
}

type tokenBody struct {
	Kind      string `json:"kind"`
	Principal string `json:"principal"`
	SourceID  string `json:"source_id"`
	// Sources limits a service or user token to these sources (ids or
	// exact names, stored as ids).
	Sources []string `json:"sources"`
	Label   string   `json:"label"`
	// ExpiresAt is a number of days, a date or an RFC 3339 time; left out it
	// is never.
	ExpiresAt *string `json:"expires_at"`
}

type createdToken struct {
	model.Token
	// Secret is shown once; only its hash is kept.
	Secret string `json:"token"`
}

func (s *server) createToken(w http.ResponseWriter, r *http.Request, c *caller) error {
	var body tokenBody
	if err := decode(r, &body, true); err != nil {
		return err
	}
	kind, err := model.ParseTokenKind(strings.TrimSpace(body.Kind))
	if err != nil {
		return badRequest("%v", err)
	}
	t := model.Token{TenantID: c.tenant, Kind: kind, Label: strings.TrimSpace(body.Label)}
	if body.ExpiresAt != nil {
		at, err := model.ParseExpiry(*body.ExpiresAt, time.Now())
		if err != nil {
			return badRequest("expires_at: %s", err.Error())
		}
		t.ExpiresAt = &at
	}
	principal := acl.NormalizeEmail(body.Principal)
	if hasNUL(t.Label, principal) {
		return badRequest("label and principal may not contain NUL bytes")
	}
	sourceID := strings.TrimSpace(body.SourceID)
	switch kind {
	case model.User:
		if !strings.Contains(principal, "@") {
			return badRequest("a user token needs principal, an email address")
		}
		t.Principal = principal
	case model.Connector:
		if sourceID == "" {
			return badRequest("a connector token needs source_id, the push source it may write to")
		}
		src, err := s.getSource(r.Context(), c.tenant, sourceID)
		if err != nil {
			var ae *apiError
			if errors.As(err, &ae) {
				return badRequest("source %q does not exist", sourceID)
			}
			return err
		}
		if src.Kind != "push" {
			return badRequest("connector tokens are for push sources only")
		}
		t.SourceID = src.ID
	}
	if kind != model.User && principal != "" {
		return badRequest("only user tokens take a principal")
	}
	if kind != model.Connector && sourceID != "" {
		return badRequest("only connector tokens take a source_id")
	}
	if len(body.Sources) > 0 {
		if kind != model.Service && kind != model.User {
			return badRequest("only service and user tokens take sources")
		}
		all, err := s.Engine.Store.ListSources(r.Context(), c.tenant)
		if err != nil {
			return err
		}
		var unmatched string
		if t.Sources, unmatched = model.ExactSources(all, body.Sources); unmatched != "" {
			return badRequest("no source with the id or exact name %q", unmatched)
		}
	}
	tok, secret, err := s.Engine.Store.CreateToken(r.Context(), t)
	if err != nil {
		return err
	}
	tok.TenantID = c.tenant
	writeJSON(w, http.StatusCreated, createdToken{Token: tok, Secret: secret})
	return nil
}

func (s *server) revokeToken(w http.ResponseWriter, r *http.Request, c *caller) error {
	err := s.Engine.Store.RevokeToken(r.Context(), c.tenant, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		return notFound("token")
	}
	if err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func validSecretName(name string) bool {
	if name == "" || len(name) > 100 {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

func (s *server) listSecrets(w http.ResponseWriter, r *http.Request, c *caller) error {
	names, err := s.Engine.Store.SecretNames(r.Context(), c.tenant)
	if err != nil {
		return err
	}
	if names == nil {
		names = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"secrets": names})
	return nil
}

type secretBody struct {
	Value string `json:"value"`
}

// putSecret stores a value for "secret:NAME" references. Values are
// write-only: no route returns them.
func (s *server) putSecret(w http.ResponseWriter, r *http.Request, c *caller) error {
	name := r.PathValue("name")
	if !validSecretName(name) {
		return badRequest("secret names use letters, digits, - and _, up to 100")
	}
	var body secretBody
	if err := decode(r, &body, true); err != nil {
		return err
	}
	if body.Value == "" {
		return badRequest("value is required")
	}
	err := s.Secrets.Put(r.Context(), c.tenant, name, body.Value)
	if errors.Is(err, secrets.ErrNoKey) {
		return newError(http.StatusConflict, "secrets_disabled", "stored secrets are disabled on this server (no master key)")
	}
	if err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *server) deleteSecret(w http.ResponseWriter, r *http.Request, c *caller) error {
	name := r.PathValue("name")
	if !validSecretName(name) {
		return notFound("secret")
	}
	err := s.Engine.Store.DeleteSecret(r.Context(), c.tenant, name)
	if errors.Is(err, store.ErrNotFound) {
		return notFound("secret")
	}
	if err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
