// Package engine is Quarry's core: it turns connector events into stored,
// embedded passages, and answers searches with only what the asker may see.
package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/chunk"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/parse"
	"github.com/dholliday3/quarry/rerank"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

type Engine struct {
	Store    store.Backend
	Index    search.Index
	Embedder embed.Embedder
	// Reranker, when set, reorders the best passages of each search.
	Reranker rerank.Reranker
	Log      *slog.Logger
	// LiveFetch reads items of index-only sources from the source itself.
	LiveFetch func(ctx context.Context, src model.Source) (connector.Fetcher, error)

	cache liveCache
}

// dimsEnsurer is implemented by indexes that build a vector index per size.
type dimsEnsurer interface {
	EnsureDims(ctx context.Context, dims int) error
}

// Stats counts what applying events changed.
type Stats struct {
	Upserted  int `json:"upserted"`
	Unchanged int `json:"unchanged"`
	Deleted   int `json:"deleted"`
	Groups    int `json:"groups"`
	People    int `json:"people"`
}

func (s *Stats) Add(o Stats) {
	s.Upserted += o.Upserted
	s.Unchanged += o.Unchanged
	s.Deleted += o.Deleted
	s.Groups += o.Groups
	s.People += o.People
}

// Apply applies events in order for one source.
func (e *Engine) Apply(ctx context.Context, f store.Fence, tenantID, sourceID string, events []connector.Event) (Stats, error) {
	var st Stats
	src, err := e.Store.GetSource(ctx, tenantID, sourceID)
	if err != nil {
		return st, fmt.Errorf("source %s: %w", sourceID, err)
	}
	// Upserts in a row are written together so their embeddings batch.
	var pending []connector.Document
	queued := map[string]bool{}
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		up, same, err := e.upsert(ctx, f, src, pending)
		st.Upserted += up
		st.Unchanged += same
		pending = pending[:0]
		clear(queued)
		return err
	}
	for _, ev := range events {
		if u, ok := ev.(connector.Upsert); ok {
			// A second version of a document must be compared with the first
			// one stored, not with what was there before both.
			if queued[u.Doc.ExternalID] {
				if err := flush(); err != nil {
					return st, err
				}
			}
			queued[u.Doc.ExternalID] = true
			pending = append(pending, u.Doc)
			if len(pending) >= embed.Batch {
				if err := flush(); err != nil {
					return st, err
				}
			}
			continue
		}
		if err := flush(); err != nil {
			return st, err
		}
		var n int64
		var err error
		switch ev := ev.(type) {
		case connector.Delete:
			n, err = e.Store.DeleteDocuments(ctx, f, tenantID, sourceID, []string{ev.ExternalID})
		case connector.Retain:
			n, err = e.Store.Retain(ctx, f, tenantID, sourceID, ev.Keep, "", "")
		case connector.RetainRange:
			n, err = e.Store.Retain(ctx, f, tenantID, sourceID, ev.Keep, ev.From, ev.To)
		case connector.Group:
			if !acl.IsGroup(ev.Group) {
				return st, fmt.Errorf("group event names %q, which is not a group token", ev.Group)
			}
			err = e.Store.SetGroup(ctx, f, tenantID, sourceID, ev.Group, ev.Members)
			st.Groups++
		case connector.Person:
			err = e.Store.SetPerson(ctx, tenantID, ev.Email, ev.Name)
			st.People++
		default:
			err = fmt.Errorf("unknown event %T", ev)
		}
		st.Deleted += int(n)
		if err != nil {
			return st, err
		}
	}
	return st, flush()
}

// prepared is a document ready to write.
type prepared struct {
	doc    model.Document
	chunks []string
	state  string // "new", "acl", "same"
}

func (e *Engine) contentHash(d connector.Document, text string) string {
	h := sha256.New()
	for _, part := range []string{e.Embedder.Model(), d.Title, text, d.URL, d.Author, strconv.FormatInt(d.UpdatedAt, 10)} {
		h.Write([]byte(part))
		h.Write([]byte{0x1f})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	a, b = append([]string(nil), a...), append([]string(nil), b...)
	sort.Strings(a)
	sort.Strings(b)
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (e *Engine) upsert(ctx context.Context, f store.Fence, src model.Source, docs []connector.Document) (upserted, unchanged int, err error) {
	tenantID, sourceID := src.TenantID, src.ID
	preps := make([]prepared, 0, len(docs))
	ids := make([]string, 0, len(docs))
	for _, d := range docs {
		if strings.TrimSpace(d.ExternalID) == "" {
			return upserted, unchanged, errors.New("document has no external_id")
		}
		text := d.Text
		if text == "" && d.File != nil {
			text, err = parse.Extract(d.File.Name, d.File.Content)
			if err != nil {
				// Keeping the older copy would also keep its older ACL.
				e.Log.Warn("could not read a file; indexing its title only", "source", sourceID, "external_id", d.ExternalID, "error", err)
				text = ""
			}
		} else {
			text = parse.Normalize(text)
		}
		title := strings.TrimSpace(d.Title)
		if title == "" {
			title = d.ExternalID
		}
		doc := model.Document{
			ID: model.DocumentID(sourceID, d.ExternalID), TenantID: tenantID, SourceID: sourceID,
			ExternalID: d.ExternalID, Title: title, URL: d.URL, Author: d.Author, UpdatedAt: d.UpdatedAt,
			ACL: acl.Normalize(d.ACL), Body: text,
		}
		doc.ContentHash = e.contentHash(d, text)
		preps = append(preps, prepared{doc: doc})
		ids = append(ids, doc.ID)
	}
	states, err := e.Store.DocStates(ctx, ids)
	if err != nil {
		return 0, 0, err
	}
	var texts []string
	for i := range preps {
		p := &preps[i]
		old, ok := states[p.doc.ID]
		switch {
		case ok && old.ContentHash == p.doc.ContentHash && sameStrings(old.ACL, p.doc.ACL):
			p.state = "same"
		case ok && old.ContentHash == p.doc.ContentHash:
			p.state = "acl"
		default:
			p.state = "new"
			p.chunks = chunk.Text(p.doc.Title + "\n\n" + p.doc.Body)
			texts = append(texts, p.chunks...)
		}
	}
	var vectors [][]float32
	if len(texts) > 0 {
		if vectors, err = e.Embedder.EmbedPassages(ctx, texts); err != nil {
			return 0, 0, fmt.Errorf("embed: %w", err)
		}
		if d, ok := e.Index.(dimsEnsurer); ok && len(vectors) > 0 {
			if err := d.EnsureDims(ctx, len(vectors[0])); err != nil {
				return 0, 0, err
			}
		}
	}
	next := 0
	var writes []store.DocumentWrite
	for _, p := range preps {
		switch p.state {
		case "same":
			unchanged++
		case "acl":
			if err := e.Store.SetACL(ctx, f, tenantID, p.doc.ID, p.doc.ACL); err != nil {
				return upserted, unchanged, err
			}
			upserted++
		case "new":
			if src.ContentMode == model.IndexOnly {
				// Passages keep the text search needs; the whole document is
				// read live from the source when fetched.
				p.doc.Body = ""
			}
			passages := make([]model.Passage, len(p.chunks))
			for i, c := range p.chunks {
				passages[i] = model.Passage{Text: c, Embedding: vectors[next]}
				next++
			}
			writes = append(writes, store.DocumentWrite{Doc: p.doc, Passages: passages})
		}
	}
	if bw, ok := e.Store.(store.BatchWriter); ok {
		if err := bw.PutDocuments(ctx, f, writes, e.Embedder.Model()); err != nil {
			return upserted, unchanged, err
		}
	} else {
		for _, w := range writes {
			if err := e.Store.PutDocument(ctx, f, w.Doc, w.Passages, e.Embedder.Model()); err != nil {
				return upserted, unchanged, err
			}
		}
	}
	upserted += len(writes)
	return upserted, unchanged, nil
}

// Principal expands a person to the ACL tokens they hold.
func (e *Engine) Principal(ctx context.Context, tenantID, email string) (acl.Principal, error) {
	if strings.TrimSpace(email) == "" {
		return acl.Anonymous(), nil
	}
	p := acl.ForEmail(email)
	groups, err := e.Store.GroupsOf(ctx, tenantID, p.Email)
	if err != nil {
		return p, err
	}
	p.Tokens = append(p.Tokens, groups...)
	return p, nil
}

// Request is a search.
type Request struct {
	Query     string      `json:"query"`
	Limit     int         `json:"limit,omitempty"`
	Mode      search.Mode `json:"mode,omitempty"`
	SourceIDs []string    `json:"sources,omitempty"`
}

// Passage is a matching piece of a result's text.
type Passage struct {
	Text  string  `json:"text"`
	Score float64 `json:"score"`
}

// Result is one document, with its best passages.
type Result struct {
	DocumentID string    `json:"id"`
	Title      string    `json:"title"`
	URL        string    `json:"url,omitempty"`
	SourceID   string    `json:"source_id"`
	Author     string    `json:"author,omitempty"`
	UpdatedAt  int64     `json:"updated_at,omitempty"`
	Score      float64   `json:"score"`
	Passages   []Passage `json:"passages"`
}

const (
	MaxLimit        = 50
	passagesPerDoc  = 2
	rerankCandidate = 50
)

// Search returns the documents best matching the query that p may see.
func (e *Engine) Search(ctx context.Context, tenantID string, p acl.Principal, r Request) ([]Result, error) {
	if r.Limit <= 0 {
		r.Limit = 10
	}
	r.Limit = min(r.Limit, MaxLimit)
	if r.Mode == "" {
		r.Mode = search.Hybrid
	}
	if r.Mode != search.Hybrid && r.Mode != search.Keyword && r.Mode != search.Vector {
		return nil, fmt.Errorf("mode must be hybrid, keyword or vector")
	}
	q := search.Query{TenantID: tenantID, Text: r.Query, Tokens: p.Tokens, SourceIDs: r.SourceIDs, Mode: r.Mode, Model: e.Embedder.Model()}
	if m, ok := e.Embedder.(embed.MinSimilarity); ok {
		q.MinSimilarity = m.MinSimilarity()
	}
	if strings.TrimSpace(r.Query) == "" {
		return []Result{}, nil
	}
	if r.Mode != search.Keyword {
		v, err := e.Embedder.EmbedQuery(ctx, r.Query)
		switch {
		case err == nil:
			q.Vector = v
		case r.Mode == search.Hybrid && ctx.Err() == nil:
			e.Log.Warn("query embedding failed; using keyword results only", "error", err)
			q.Mode = search.Keyword
		default:
			return nil, fmt.Errorf("embed query: %w", err)
		}
	}
	// Enough passages that several per document still fill the page.
	q.Limit = r.Limit * 3
	if e.Reranker != nil {
		q.Limit = max(q.Limit, rerankCandidate)
	}
	page := q.Limit
	for {
		hits, err := e.Index.Search(ctx, q)
		if err != nil {
			return nil, err
		}
		exhausted := len(hits) < q.Limit
		hits, docs := bestPerDocument(hits)
		if docs >= r.Limit || exhausted {
			return e.results(ctx, tenantID, p, r, hits[:min(page, len(hits))])
		}
		// One long document filled the list; look further for the others.
		q.Limit *= 4
	}
}

// bestPerDocument keeps each document's best passages, in order, and counts
// the documents.
func bestPerDocument(hits []search.Hit) ([]search.Hit, int) {
	seen := map[string]int{}
	kept := make([]search.Hit, 0, len(hits))
	for _, h := range hits {
		if seen[h.DocumentID] < passagesPerDoc {
			kept = append(kept, h)
		}
		seen[h.DocumentID]++
	}
	return kept, len(seen)
}

func (e *Engine) results(ctx context.Context, tenantID string, p acl.Principal, r Request, hits []search.Hit) ([]Result, error) {
	ids := make([]int64, len(hits))
	docIDs := make([]string, 0, len(hits))
	for i, h := range hits {
		ids[i] = h.PassageID
		docIDs = append(docIDs, h.DocumentID)
	}
	passages, err := e.Store.PassageTexts(ctx, ids)
	if err != nil {
		return nil, err
	}
	docs, err := e.Store.Documents(ctx, tenantID, docIDs, false)
	if err != nil {
		return nil, err
	}
	// Postgres is the truth: an index copy may lag a delete or an ACL
	// change, so every hit is checked against the stored document.
	kept := hits[:0]
	for _, h := range hits {
		pa, ok := passages[h.PassageID]
		d, dok := docs[h.DocumentID]
		if ok && dok && pa.DocumentID == h.DocumentID && p.CanSee(d.ACL) {
			kept = append(kept, h)
		}
	}
	hits = kept
	if e.Reranker != nil && len(hits) > 0 {
		texts := make([]string, len(hits))
		for i, h := range hits {
			texts[i] = docs[h.DocumentID].Title + "\n" + passages[h.PassageID].Text
		}
		start := time.Now()
		scores, err := e.Reranker.Rerank(ctx, r.Query, texts)
		if err != nil {
			e.Log.Warn("rerank failed; keeping search order", "error", err)
		} else {
			for i := range hits {
				hits[i].Score = scores[i]
			}
			sort.SliceStable(hits, func(i, j int) bool { return hits[i].Score > hits[j].Score })
			e.Log.Debug("reranked", "passages", len(hits), "took", time.Since(start))
		}
	}
	var out []Result
	byDoc := map[string]int{}
	for _, h := range hits {
		i, ok := byDoc[h.DocumentID]
		if !ok {
			if len(out) == r.Limit {
				continue
			}
			d := docs[h.DocumentID]
			byDoc[h.DocumentID] = len(out)
			out = append(out, Result{DocumentID: d.ID, Title: d.Title, URL: d.URL, SourceID: d.SourceID,
				Author: d.Author, UpdatedAt: d.UpdatedAt, Score: h.Score})
			i = len(out) - 1
		}
		out[i].Passages = append(out[i].Passages, Passage{Text: passages[h.PassageID].Text, Score: h.Score})
	}
	if out == nil {
		out = []Result{}
	}
	return out, nil
}

// Fetch returns a document's full text, if p may see it. For an
// index-only source the text is read live from the source, and the source's
// current permissions must allow p too.
func (e *Engine) Fetch(ctx context.Context, tenantID string, p acl.Principal, id string) (model.Document, error) {
	docs, err := e.Store.Documents(ctx, tenantID, []string{id}, true)
	if err != nil {
		return model.Document{}, err
	}
	d, ok := docs[id]
	if !ok || !p.CanSee(d.ACL) {
		return model.Document{}, store.ErrNotFound
	}
	src, err := e.Store.GetSource(ctx, tenantID, d.SourceID)
	if err != nil {
		return model.Document{}, err
	}
	if src.ContentMode != model.IndexOnly {
		return d, nil
	}
	live, ok := e.cache.get(id)
	if !ok {
		if e.LiveFetch == nil {
			return model.Document{}, errors.New("live fetch is not configured")
		}
		f, err := e.LiveFetch(ctx, src)
		if err != nil {
			return model.Document{}, err
		}
		got, err := f.Fetch(ctx, d.ExternalID)
		if errors.Is(err, connector.ErrGone) {
			return model.Document{}, store.ErrNotFound
		}
		if err != nil {
			return model.Document{}, fmt.Errorf("read from source: %w", err)
		}
		text := got.Text
		if text == "" && got.File != nil {
			if text, err = parse.Extract(got.File.Name, got.File.Content); err != nil {
				return model.Document{}, err
			}
		}
		live = cached{acl: acl.Normalize(got.ACL), title: got.Title, body: parse.Normalize(text)}
		e.cache.put(id, live)
	}
	if !p.CanSee(live.acl) {
		return model.Document{}, store.ErrNotFound
	}
	d.Body = live.body
	if live.title != "" {
		d.Title = live.title
	}
	return d, nil
}

// ErrNoOutbox is returned when a mirror is used with a backend that cannot
// feed one.
var ErrNoOutbox = errors.New("this storage backend cannot feed an external search index")

func (e *Engine) outbox() (store.Outbox, error) {
	ob, ok := e.Store.(store.Outbox)
	if !ok {
		return nil, ErrNoOutbox
	}
	return ob, nil
}

// RunMirror copies changed documents into a search index outside the store
// until ctx ends.
func (e *Engine) RunMirror(ctx context.Context, m search.Mirror) {
	for ctx.Err() == nil {
		n, err := e.DrainMirror(ctx, m)
		if err != nil {
			e.Log.Error("copying to search index failed; will retry", "index", m.Name(), "error", err)
		}
		if n == 0 || err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(500 * time.Millisecond):
			}
		}
	}
}

// DrainMirror copies one batch; it returns how many documents it copied.
func (e *Engine) DrainMirror(ctx context.Context, m search.Mirror) (int, error) {
	ob, err := e.outbox()
	if err != nil {
		return 0, err
	}
	return ob.DrainOutbox(ctx, 500, func(ctx context.Context, docIDs []string) error {
		passages, err := e.Store.PassagesOf(ctx, docIDs)
		if err != nil {
			return err
		}
		return m.Replace(ctx, docIDs, passages)
	})
}

// SyncMirror drains the outbox completely; for tests and rebuilds.
func (e *Engine) SyncMirror(ctx context.Context, m search.Mirror) error {
	ob, err := e.outbox()
	if err != nil {
		return err
	}
	for {
		n, err := e.DrainMirror(ctx, m)
		if err != nil {
			return err
		}
		if n > 0 {
			continue
		}
		left, err := ob.OutboxLen(ctx)
		if err != nil || left == 0 {
			return err
		}
		// Another server holds the drain; wait for it.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}
