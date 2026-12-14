// Package typesense keeps a copy of Quarry's passages in Typesense and
// searches it. Postgres stays the source of truth: the engine feeds this
// index from the store's outbox (Store.Outbox must be on) and re-checks every
// hit against Postgres, and the whole collection can be dropped and rebuilt
// from Postgres at any time (Reset, store.EnqueueAll, engine.SyncMirror).
//
// Permission filtering does not use the raw ACL tokens. Typesense matches
// string filters after normalising them: it folds case, drops punctuation
// and diacritics and compares only the first 100 characters, so a filter on
// "group:hr" also matches a passage shared with "group-hr" or "Group:HR".
// Every value Quarry filters on (tenant, document, source, model and ACL
// tokens) is therefore stored and queried as a hex SHA-256 digest, which
// Typesense's normalisation leaves unchanged and which cannot contain a
// character that alters the filter expression. The raw values are kept
// beside them, stored but not indexed, for inspection.
package typesense

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	ts "github.com/typesense/typesense-go/v3/typesense"
	"github.com/typesense/typesense-go/v3/typesense/api"

	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

// ErrEmbeddingSize is wrapped by errors from copying passages whose
// embedding size differs from the collection's. Retrying cannot fix it: the
// index must be reset and rebuilt for the new model.
var ErrEmbeddingSize = errors.New("embedding size differs from the index's")

// DefaultCollection is the collection name when none is configured.
const DefaultCollection = "quarry_passages"

// HybridStrategy chooses how hybrid searches combine keyword and vector
// results.
type HybridStrategy string

const (
	// HybridNative uses Typesense's built-in hybrid search: one query with
	// q and vector_query, both scores computed for every candidate
	// (rerank_hybrid_matches), blended by rank with HybridAlpha as the
	// vector weight. It is the default: on the labelled set in
	// hybrid_eval_test.go it scored nDCG@10 0.874 against 0.762 for
	// HybridFuse. Its one difference in behaviour: the model filter that
	// vector search needs also applies to the keyword side, so during a
	// change of embedding model (same size) keyword matches come only from
	// passages already re-embedded.
	HybridNative HybridStrategy = "native"
	// HybridFuse runs separate keyword and vector searches (in one
	// multi_search request) and merges them with search.Fuse, exactly as the
	// Postgres backend does.
	HybridFuse HybridStrategy = "fuse"
)

// DefaultHybridAlpha is the vector weight for HybridNative.
const DefaultHybridAlpha = 0.5

// Config says where Typesense is and how to use it.
type Config struct {
	// URL is the Typesense server, such as http://127.0.0.1:8108.
	URL string
	// APIKey is an admin key: Quarry creates, alters and drops its
	// collection.
	APIKey string
	// Collection is the collection name; DefaultCollection when empty.
	Collection string
	// Dims, when set, creates the embedding field up front. Otherwise it is
	// added with the size of the first vectors copied in.
	Dims int
	// Hybrid is the hybrid strategy; HybridNative when empty.
	Hybrid HybridStrategy
	// HybridAlpha is HybridNative's vector weight, between 0 and 1;
	// DefaultHybridAlpha when zero.
	HybridAlpha float64
	// SearchTimeout bounds one search (default 2s); WriteTimeout bounds one
	// import, delete or schema change (default 2m).
	SearchTimeout time.Duration
	WriteTimeout  time.Duration
	// ImportBatch is how many passages go in one import request (default
	// 250).
	ImportBatch int
	// FlatSearchCutoff makes Typesense compare every vector exactly, instead
	// of walking the HNSW graph, when the permission filter leaves fewer
	// passages than this (default 2000). Filtered graph walks lose recall
	// when the filter is narrow, which is exactly the permission case.
	FlatSearchCutoff int
}

// Index is a search.Mirror kept in a Typesense collection.
type Index struct {
	client *ts.Client
	cfg    Config
	name   string

	mu sync.Mutex
	// dims is the size of the collection's embedding field; 0 when it has
	// none yet.
	dims int
	// checked is when dims was last read from Typesense.
	checked time.Time
	// fieldsAdded: Open added the filter fields to an older collection.
	fieldsAdded bool

	// Switches the evaluation in hybrid_eval_test.go turns: whether
	// HybridNative scores every candidate on both sides, whether keyword
	// queries drop stopwords, and a drop_tokens_threshold to use in place
	// of the candidate count.
	nativeRerank bool
	stopwords    bool
	dropTokens   int
}

var _ search.Mirror = (*Index)(nil)

const (
	maxPage        = 250 // Typesense's largest page
	deleteBatch    = 100 // document ids per delete filter
	schemaRecheck  = 5 * time.Second
	embeddingField = "embedding"
)

// Open connects and creates the collection if it is missing.
func Open(ctx context.Context, cfg Config) (*Index, error) {
	if strings.TrimSpace(cfg.URL) == "" {
		return nil, errors.New("typesense: no server url")
	}
	if cfg.Collection == "" {
		cfg.Collection = DefaultCollection
	}
	if cfg.Hybrid == "" {
		cfg.Hybrid = HybridNative
	}
	if cfg.HybridAlpha == 0 {
		cfg.HybridAlpha = DefaultHybridAlpha
	}
	if cfg.HybridAlpha < 0 || cfg.HybridAlpha > 1 {
		return nil, fmt.Errorf("typesense: hybrid alpha must be between 0 and 1")
	}
	if cfg.Hybrid != HybridFuse && cfg.Hybrid != HybridNative {
		return nil, fmt.Errorf("typesense: hybrid strategy must be %q or %q", HybridFuse, HybridNative)
	}
	if cfg.SearchTimeout <= 0 {
		cfg.SearchTimeout = 2 * time.Second
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 2 * time.Minute
	}
	if cfg.ImportBatch <= 0 {
		cfg.ImportBatch = 250
	}
	if cfg.FlatSearchCutoff <= 0 {
		cfg.FlatSearchCutoff = 2000
	}
	// The client's own timeout is a ceiling for the slowest call (an import
	// or a schema change); each call also gets its own context deadline.
	client := ts.NewClient(
		ts.WithServer(strings.TrimRight(cfg.URL, "/")),
		ts.WithAPIKey(cfg.APIKey),
		ts.WithConnectionTimeout(cfg.WriteTimeout),
		ts.WithCircuitBreakerName("quarry-typesense-"+cfg.Collection),
	)
	ix := &Index{client: client, cfg: cfg, name: cfg.Collection, nativeRerank: true, stopwords: true}
	wctx, cancel := context.WithTimeout(ctx, cfg.WriteTimeout)
	defer cancel()
	if err := ix.ensure(wctx); err != nil {
		return nil, err
	}
	return ix, nil
}

func (ix *Index) Name() string { return "typesense (" + ix.name + ")" }

// FieldsAdded reports whether Open added the date and author fields to an
// existing collection. Its passages lack them until written again, so the
// caller should queue every document for the mirror (store.EnqueueAll).
func (ix *Index) FieldsAdded() bool { return ix.fieldsAdded }

// Collection is the collection this index uses.
func (ix *Index) Collection() string { return ix.name }

// Dims is the size of the collection's embedding field, 0 before the first
// vectors arrive.
func (ix *Index) Dims() int {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return ix.dims
}

func ptr[T any](v T) *T { return &v }

func schema(name string, dims int) *api.CollectionSchema {
	stored := func(n, typ string) api.Field {
		// Kept for inspection only: no memory index is built for them.
		return api.Field{Name: n, Type: typ, Index: ptr(false), Optional: ptr(true)}
	}
	key := func(n, typ string) api.Field { return api.Field{Name: n, Type: typ} }
	fields := []api.Field{
		// The passage id again as a number, to break ranking ties the same
		// way on every page and after every rebuild.
		{Name: "pid", Type: "int64", Sort: ptr(true)},
		key("tenant_key", "string"),
		key("document_key", "string"),
		key("source_key", "string"),
		key("acl_keys", "string[]"),
		key("model_key", "string"),
	}
	fields = append(fields, filterFields()...)
	fields = append(fields, []api.Field{
		// English stemming, as the Postgres backend uses; title is weighted
		// over text at query time.
		{Name: "title", Type: "string", Stem: ptr(true)},
		{Name: "text", Type: "string", Stem: ptr(true)},
		stored("document_id", "string"),
		stored("tenant_id", "string"),
		stored("source_id", "string"),
		stored("acl", "string[]"),
		stored("model", "string"),
	}...)
	if dims > 0 {
		fields = append(fields, embedding(dims))
	}
	return &api.CollectionSchema{
		Name:   name,
		Fields: fields,
		// Split on the punctuation inside identifiers, emails and paths, as
		// Postgres's tokenizer does, so "INC-1234" matches "1234" and
		// "ana@example.com" matches "example".
		TokenSeparators: &[]string{"-", "_", ".", "/", ":", "@"},
	}
}

// filterFields are the date and author a search may filter on. They are
// optional: a passage with no known update time or author has none.
func filterFields() []api.Field {
	return []api.Field{
		{Name: "updated_at", Type: "int64", Optional: ptr(true)},
		{Name: "author_key", Type: "string", Optional: ptr(true)},
	}
}

func embedding(dims int) api.Field {
	return api.Field{Name: embeddingField, Type: "float[]", NumDim: ptr(dims), Optional: ptr(true), VecDist: ptr("cosine")}
}

// englishStopwords are dropped from keyword queries, as Postgres's english
// text search configuration drops them: agents ask whole questions, and
// without this "how do I ..." matches every passage holding "how" or "do".
var englishStopwords = []string{
	"a", "about", "above", "after", "again", "against", "all", "am", "an", "and", "any", "are", "as", "at",
	"be", "because", "been", "before", "being", "below", "between", "both", "but", "by",
	"can", "could", "did", "do", "does", "doing", "down", "during", "each", "few", "for", "from", "further",
	"had", "has", "have", "having", "he", "her", "here", "hers", "herself", "him", "himself", "his", "how",
	"i", "if", "in", "into", "is", "it", "its", "itself", "just", "me", "more", "most", "my", "myself",
	"no", "nor", "not", "now", "of", "off", "on", "once", "only", "or", "other", "our", "ours", "ourselves",
	"out", "over", "own", "same", "she", "should", "so", "some", "such", "than", "that", "the", "their",
	"theirs", "them", "themselves", "then", "there", "these", "they", "this", "those", "through", "to", "too",
	"under", "until", "up", "very", "was", "we", "were", "what", "when", "where", "which", "while", "who",
	"whom", "why", "will", "with", "would", "you", "your", "yours", "yourself", "yourselves",
}

func (ix *Index) stopwordsID() string { return ix.name + "_stopwords" }

// ensure creates the collection if missing and learns its embedding size.
func (ix *Index) ensure(ctx context.Context) error {
	if _, err := ix.client.Stopwords().Upsert(ctx, ix.stopwordsID(), &api.StopwordsSetUpsertSchema{Stopwords: englishStopwords, Locale: ptr("en")}); err != nil {
		return fmt.Errorf("typesense: stopwords %s: %w", ix.stopwordsID(), err)
	}
	got, err := ix.client.Collection(ix.name).Retrieve(ctx)
	if notFound(err) {
		if _, err := ix.client.Collections().Create(ctx, schema(ix.name, ix.cfg.Dims)); err != nil {
			if !conflict(err) {
				return fmt.Errorf("typesense: create collection %s: %w", ix.name, err)
			}
		}
		got, err = ix.client.Collection(ix.name).Retrieve(ctx)
	}
	if err != nil {
		return fmt.Errorf("typesense: read collection %s: %w", ix.name, err)
	}
	if !hasField(got.Fields, "updated_at") {
		// A collection from before date and author filters. Passages written
		// before this have neither, so the caller refills the collection
		// (see FieldsAdded); until then a filtered search skips them.
		if _, err := ix.client.Collection(ix.name).Update(ctx, &api.CollectionUpdateSchema{Fields: filterFields()}); err != nil {
			// Another server may have added them first.
			again, rerr := ix.client.Collection(ix.name).Retrieve(ctx)
			if rerr != nil || !hasField(again.Fields, "updated_at") {
				return fmt.Errorf("typesense: add filter fields to %s: %w", ix.name, err)
			}
		} else {
			ix.fieldsAdded = true
		}
	}
	dims := fieldDims(got.Fields)
	if ix.cfg.Dims > 0 && dims > 0 && dims != ix.cfg.Dims {
		return fmt.Errorf("typesense: collection %s holds %d-dimension embeddings but %d were configured; reset and rebuild the index after changing embedding models: %w", ix.name, dims, ix.cfg.Dims, ErrEmbeddingSize)
	}
	ix.mu.Lock()
	ix.dims = dims
	ix.checked = time.Now()
	ix.mu.Unlock()
	return nil
}

func hasField(fields []api.Field, name string) bool {
	for _, f := range fields {
		if f.Name == name {
			return true
		}
	}
	return false
}

func fieldDims(fields []api.Field) int {
	for _, f := range fields {
		if f.Name == embeddingField && f.NumDim != nil && (f.Drop == nil || !*f.Drop) {
			return *f.NumDim
		}
	}
	return 0
}

// refresh re-reads the embedding size, at most every few seconds, for when
// another server added the field or reset the collection.
func (ix *Index) refresh(ctx context.Context) {
	ix.mu.Lock()
	stale := time.Since(ix.checked) > schemaRecheck
	ix.mu.Unlock()
	if !stale {
		return
	}
	got, err := ix.client.Collection(ix.name).Retrieve(ctx)
	ix.mu.Lock()
	defer ix.mu.Unlock()
	ix.checked = time.Now()
	if err == nil {
		ix.dims = fieldDims(got.Fields)
	}
}

// ensureDims adds the embedding field, or checks that it has this size.
func (ix *Index) ensureDims(ctx context.Context, dims int) error {
	ix.mu.Lock()
	cur := ix.dims
	ix.mu.Unlock()
	if cur == 0 {
		// Another server may have added it since we looked.
		got, err := ix.client.Collection(ix.name).Retrieve(ctx)
		if err != nil {
			return fmt.Errorf("typesense: read collection %s: %w", ix.name, err)
		}
		cur = fieldDims(got.Fields)
	}
	if cur == 0 {
		_, err := ix.client.Collection(ix.name).Update(ctx, &api.CollectionUpdateSchema{Fields: []api.Field{embedding(dims)}})
		if err != nil {
			return fmt.Errorf("typesense: add %d-dimension embedding field to %s: %w", dims, ix.name, err)
		}
		cur = dims
	}
	ix.mu.Lock()
	ix.dims = cur
	ix.checked = time.Now()
	ix.mu.Unlock()
	if cur != dims {
		return fmt.Errorf("typesense: passages have %d-dimension embeddings but collection %s holds %d; an index holds one embedding size, so reset and rebuild it after changing embedding models: %w", dims, ix.name, cur, ErrEmbeddingSize)
	}
	return nil
}

// Key is how a filter value is stored: hex SHA-256, which Typesense's
// filter normalisation leaves alone and which needs no escaping.
func Key(v string) string {
	s := sha256.Sum256([]byte(v))
	return hex.EncodeToString(s[:])
}

func keys(vs []string) []string {
	out := make([]string, len(vs))
	for i, v := range vs {
		out[i] = Key(v)
	}
	return out
}

// quote puts a value in backticks for a filter expression. The values
// Quarry filters on are hex digests or decimal ids, so the escaping is a
// second line of defence only.
func quote(v string) string {
	return "`" + strings.ReplaceAll(strings.ReplaceAll(v, `\`, `\\`), "`", "\\`") + "`"
}

func anyOf(field string, vs []string) string {
	q := make([]string, len(vs))
	for i, v := range vs {
		q[i] = quote(v)
	}
	return field + ":=[" + strings.Join(q, ",") + "]"
}

type tsDoc struct {
	ID          string    `json:"id"`
	PID         int64     `json:"pid"`
	TenantKey   string    `json:"tenant_key"`
	DocumentKey string    `json:"document_key"`
	SourceKey   string    `json:"source_key"`
	ACLKeys     []string  `json:"acl_keys"`
	ModelKey    string    `json:"model_key"`
	UpdatedAt   int64     `json:"updated_at,omitempty"`
	AuthorKey   string    `json:"author_key,omitempty"`
	Title       string    `json:"title"`
	Text        string    `json:"text"`
	DocumentID  string    `json:"document_id"`
	TenantID    string    `json:"tenant_id"`
	SourceID    string    `json:"source_id"`
	ACL         []string  `json:"acl"`
	Model       string    `json:"model"`
	Embedding   []float32 `json:"embedding,omitempty"`
}

// Replace makes the collection hold exactly these passages for docIDs.
func (ix *Index) Replace(ctx context.Context, docIDs []string, passages []store.IndexPassage) error {
	dims := 0
	for _, p := range passages {
		if len(p.Embedding) == 0 {
			continue
		}
		if dims == 0 {
			dims = len(p.Embedding)
		} else if len(p.Embedding) != dims {
			return fmt.Errorf("typesense: passages mix %d- and %d-dimension embeddings; an index holds one embedding size: %w", dims, len(p.Embedding), ErrEmbeddingSize)
		}
	}
	wctx, cancel := context.WithTimeout(ctx, ix.cfg.WriteTimeout)
	defer cancel()
	if dims > 0 {
		if err := ix.ensureDims(wctx, dims); err != nil {
			return err
		}
	}
	docs := ix.client.Collection(ix.name).Documents()
	for start := 0; start < len(docIDs); start += deleteBatch {
		batch := docIDs[start:min(start+deleteBatch, len(docIDs))]
		if _, err := docs.Delete(wctx, &api.DeleteDocumentsParams{FilterBy: ptr(anyOf("document_key", keys(batch)))}); err != nil {
			return fmt.Errorf("typesense: delete passages of %d documents: %w", len(batch), err)
		}
	}
	for start := 0; start < len(passages); start += ix.cfg.ImportBatch {
		batch := passages[start:min(start+ix.cfg.ImportBatch, len(passages))]
		body := make([]any, len(batch))
		for i, p := range batch {
			d := tsDoc{
				ID: strconv.FormatInt(p.ID, 10), PID: p.ID, TenantKey: Key(p.TenantID), DocumentKey: Key(p.DocumentID),
				SourceKey: Key(p.SourceID), ACLKeys: keys(p.ACL), ModelKey: Key(p.Model), UpdatedAt: p.UpdatedAt,
				Title: p.Title, Text: p.Text, DocumentID: p.DocumentID, TenantID: p.TenantID,
				SourceID: p.SourceID, ACL: p.ACL, Model: p.Model, Embedding: p.Embedding,
			}
			if p.Author != "" {
				d.AuthorKey = Key(p.Author)
			}
			body[i] = d
		}
		res, err := docs.Import(wctx, body, &api.ImportDocumentsParams{Action: ptr(api.Upsert), BatchSize: ptr(len(batch))})
		if err != nil {
			return fmt.Errorf("typesense: import %d passages: %w", len(batch), err)
		}
		if len(res) != len(batch) {
			return fmt.Errorf("typesense: import of %d passages reported %d results", len(batch), len(res))
		}
		var failed []string
		for i, r := range res {
			if r == nil || !r.Success {
				msg := "no result"
				if r != nil {
					msg = r.Error
				}
				failed = append(failed, fmt.Sprintf("passage %d of %s: %s", batch[i].ID, batch[i].DocumentID, msg))
			}
		}
		if len(failed) > 0 {
			more := ""
			if len(failed) > 3 {
				more = fmt.Sprintf(" (and %d more)", len(failed)-3)
				failed = failed[:3]
			}
			return fmt.Errorf("typesense: %s%s", strings.Join(failed, "; "), more)
		}
	}
	return nil
}

// Reset drops and recreates the collection.
func (ix *Index) Reset(ctx context.Context) error {
	wctx, cancel := context.WithTimeout(ctx, ix.cfg.WriteTimeout)
	defer cancel()
	if _, err := ix.client.Collection(ix.name).Delete(wctx); err != nil && !notFound(err) {
		return fmt.Errorf("typesense: drop collection %s: %w", ix.name, err)
	}
	ix.mu.Lock()
	ix.dims = 0
	ix.mu.Unlock()
	return ix.ensure(wctx)
}

// Drop deletes the collection and its stopwords; for tests and
// uninstalling.
func (ix *Index) Drop(ctx context.Context) error {
	wctx, cancel := context.WithTimeout(ctx, ix.cfg.WriteTimeout)
	defer cancel()
	if _, err := ix.client.Collection(ix.name).Delete(wctx); err != nil && !notFound(err) {
		return fmt.Errorf("typesense: drop collection %s: %w", ix.name, err)
	}
	if _, err := ix.client.Stopword(ix.stopwordsID()).Delete(wctx); err != nil && !notFound(err) {
		return fmt.Errorf("typesense: drop stopwords %s: %w", ix.stopwordsID(), err)
	}
	return nil
}

// Search finds passages the caller may see.
func (ix *Index) Search(ctx context.Context, q search.Query) ([]search.Hit, error) {
	if len(q.Tokens) == 0 || q.Limit <= 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, ix.cfg.SearchTimeout)
	defer cancel()
	n := search.Candidates(q.Limit)
	// A bare "*" is Typesense's match-everything query, not words to find.
	text := strings.TrimSpace(q.Text)
	wantKW := q.Mode != search.Vector && text != "" && text != "*"
	wantVec := q.Mode != search.Keyword && len(q.Vector) > 0
	if wantVec && !ix.vectorsComparable(ctx, len(q.Vector)) {
		// No passage has an embedding of this size, so none can match;
		// Postgres answers the same way.
		wantVec = false
	}
	if wantVec && wantKW && q.Mode == search.Hybrid && ix.cfg.Hybrid == HybridNative {
		out, err := ix.run(ctx, q.Limit, ix.nativeHybrid(q, n))
		if err != nil {
			return nil, fmt.Errorf("typesense hybrid search: %w", err)
		}
		return trim(out[0], q.Limit), nil
	}
	var specs []spec
	kwAt, vecAt := -1, -1
	if wantKW {
		kwAt = len(specs)
		specs = append(specs, ix.keyword(q))
	}
	if wantVec {
		vecAt = len(specs)
		specs = append(specs, ix.vector(q, n))
	}
	if len(specs) == 0 {
		return nil, nil
	}
	// Every hit returned costs Typesense a read of the stored passage, so
	// only fusion, which needs deep lists, asks for more than the page.
	fetch := q.Limit
	if len(specs) > 1 {
		fetch = n
	}
	lists, err := ix.run(ctx, fetch, specs...)
	if err != nil {
		return nil, fmt.Errorf("typesense search: %w", err)
	}
	var kw, vec []search.Hit
	if kwAt >= 0 {
		kw = lists[kwAt]
	}
	if vecAt >= 0 {
		vec = lists[vecAt]
	}
	var out []search.Hit
	switch q.Mode {
	case search.Keyword:
		out = kw
	case search.Vector:
		out = vec
	default:
		out = search.Fuse(kw, vec)
	}
	return trim(out, q.Limit), nil
}

func trim(h []search.Hit, limit int) []search.Hit {
	if len(h) > limit {
		return h[:limit]
	}
	return h
}

// vectorsComparable reports whether the collection holds embeddings of this
// size.
func (ix *Index) vectorsComparable(ctx context.Context, dims int) bool {
	ix.mu.Lock()
	cur := ix.dims
	ix.mu.Unlock()
	if cur != dims {
		ix.refresh(ctx)
		ix.mu.Lock()
		cur = ix.dims
		ix.mu.Unlock()
	}
	return cur == dims
}

// spec is one ranked list to fetch.
type spec struct {
	params api.MultiSearchCollectionParameters
	score  func(h rawHit) float64
}

func (ix *Index) filter(q search.Query, model bool) string {
	parts := []string{
		"tenant_key:=" + quote(Key(q.TenantID)),
		anyOf("acl_keys", keys(q.Tokens)),
	}
	if len(q.SourceIDs) > 0 {
		parts = append(parts, anyOf("source_key", keys(q.SourceIDs)))
	}
	if len(q.Authors) > 0 {
		parts = append(parts, anyOf("author_key", keys(q.Authors)))
	}
	if q.UpdatedAfter != 0 {
		parts = append(parts, "updated_at:>="+strconv.FormatInt(q.UpdatedAfter, 10))
	}
	if q.UpdatedBefore != 0 {
		parts = append(parts, "updated_at:<"+strconv.FormatInt(q.UpdatedBefore, 10))
	}
	if model {
		parts = append(parts, "model_key:="+quote(Key(q.Model)))
	}
	return strings.Join(parts, " && ")
}

func (ix *Index) base(filter string) api.MultiSearchCollectionParameters {
	return api.MultiSearchCollectionParameters{
		Collection:      ptr(ix.name),
		FilterBy:        ptr(filter),
		IncludeFields:   ptr("id,document_id"),
		HighlightFields: ptr("none"),
		UseCache:        ptr(false),
	}
}

// keywordParams sets up text matching: whole words (agents send finished
// queries, not keystrokes), title weighted over text, at most one typo, and
// words dropped from the query until enough passages match, so a long
// question still finds passages holding only some of its words.
func (ix *Index) keywordParams(p *api.MultiSearchCollectionParameters, text string, n int) {
	p.Q = ptr(text)
	if ix.stopwords {
		p.Stopwords = ptr(ix.stopwordsID())
	}
	p.QueryBy = ptr("title,text")
	p.QueryByWeights = ptr("2,1")
	p.Prefix = ptr("false")
	p.NumTypos = ptr("1")
	p.DropTokensThreshold = ptr(n)
	if ix.dropTokens > 0 {
		p.DropTokensThreshold = ptr(ix.dropTokens)
	}
	p.TextMatchType = ptr("max_weight")
}

func (ix *Index) keyword(q search.Query) spec {
	n := search.Candidates(q.Limit)
	p := ix.base(ix.filter(q, false))
	ix.keywordParams(&p, q.Text, n)
	p.SortBy = ptr("_text_match:desc,pid:asc")
	return spec{params: p, score: func(h rawHit) float64 { return float64(h.TextMatch) }}
}

func (ix *Index) vectorQuery(v []float32, k int, minSim float64, extra string) string {
	var b strings.Builder
	b.WriteString(embeddingField)
	b.WriteString(":([")
	for i, x := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			f = 0
		}
		b.WriteString(strconv.FormatFloat(f, 'g', -1, 32))
	}
	if minSim > 0 {
		extra = ", distance_threshold:" + strconv.FormatFloat(1-minSim, 'f', -1, 64) + extra
	}
	fmt.Fprintf(&b, "], k:%d, flat_search_cutoff:%d%s)", k, ix.cfg.FlatSearchCutoff, extra)
	return b.String()
}

func (ix *Index) vector(q search.Query, n int) spec {
	p := ix.base(ix.filter(q, true))
	p.Q = ptr("*")
	p.VectorQuery = ptr(ix.vectorQuery(q.Vector, n, q.MinSimilarity, ""))
	p.SortBy = ptr("_vector_distance:asc,pid:asc")
	return spec{params: p, score: func(h rawHit) float64 {
		if h.VectorDistance == nil {
			return 0
		}
		return 1 - *h.VectorDistance
	}}
}

func (ix *Index) nativeHybrid(q search.Query, n int) spec {
	p := ix.base(ix.filter(q, true))
	ix.keywordParams(&p, q.Text, n)
	extra := ", alpha:" + strconv.FormatFloat(ix.cfg.HybridAlpha, 'f', -1, 64)
	p.VectorQuery = ptr(ix.vectorQuery(q.Vector, n, q.MinSimilarity, extra))
	p.RerankHybridMatches = ptr(ix.nativeRerank)
	return spec{params: p, score: func(h rawHit) float64 {
		if h.Hybrid != nil {
			return h.Hybrid.RankFusionScore
		}
		return 0
	}}
}

type rawHit struct {
	Document struct {
		ID         string `json:"id"`
		DocumentID string `json:"document_id"`
	} `json:"document"`
	TextMatch      int64    `json:"text_match"`
	VectorDistance *float64 `json:"vector_distance"`
	Hybrid         *struct {
		RankFusionScore float64 `json:"rank_fusion_score"`
	} `json:"hybrid_search_info"`
}

type rawResult struct {
	Code  int      `json:"code"`
	Error string   `json:"error"`
	Hits  []rawHit `json:"hits"`
	Found int      `json:"found"`
}

// run fetches up to n hits for each spec in one multi_search request,
// paging past Typesense's 250-hit page limit. How deep each spec looks for
// candidates (k, drop_tokens_threshold) is set in the spec, not here.
func (ix *Index) run(ctx context.Context, n int, specs ...spec) ([][]search.Hit, error) {
	pages := (n + maxPage - 1) / maxPage
	var searches []api.MultiSearchCollectionParameters
	for _, s := range specs {
		for pg := 1; pg <= pages; pg++ {
			p := s.params
			p.Page = ptr(pg)
			p.PerPage = ptr(min(maxPage, n))
			searches = append(searches, p)
		}
	}
	resp, err := ix.client.MultiSearch.PerformWithContentType(ctx, &api.MultiSearchParams{},
		api.MultiSearchSearchesParameter{Searches: searches}, "application/json")
	if err != nil {
		return nil, err
	}
	if resp.StatusCode() != http.StatusOK {
		ix.invalidate()
		return nil, &ts.HTTPError{Status: resp.StatusCode(), Body: resp.Body}
	}
	var body struct {
		Results []rawResult `json:"results"`
	}
	if err := json.Unmarshal(resp.Body, &body); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	if len(body.Results) != len(searches) {
		return nil, fmt.Errorf("asked %d searches, got %d results", len(searches), len(body.Results))
	}
	out := make([][]search.Hit, len(specs))
	for i, s := range specs {
		seen := map[int64]bool{}
		for pg := 0; pg < pages; pg++ {
			r := body.Results[i*pages+pg]
			if r.Error != "" || (r.Code != 0 && r.Code != http.StatusOK) {
				ix.invalidate()
				return nil, fmt.Errorf("status %d: %s", r.Code, r.Error)
			}
			for _, h := range r.Hits {
				id, err := strconv.ParseInt(h.Document.ID, 10, 64)
				if err != nil {
					return nil, fmt.Errorf("passage id %q is not a number", h.Document.ID)
				}
				if seen[id] || len(out[i]) >= n {
					continue
				}
				seen[id] = true
				out[i] = append(out[i], search.Hit{PassageID: id, DocumentID: h.Document.DocumentID, Score: s.score(h)})
			}
			if len(r.Hits) < maxPage {
				break
			}
		}
	}
	return out, nil
}

// invalidate makes the next vector search re-read the schema, in case the
// collection was reset or altered elsewhere.
func (ix *Index) invalidate() {
	ix.mu.Lock()
	ix.checked = time.Time{}
	ix.mu.Unlock()
}

func notFound(err error) bool {
	var he *ts.HTTPError
	return errors.As(err, &he) && he.Status == http.StatusNotFound
}

func conflict(err error) bool {
	var he *ts.HTTPError
	return errors.As(err, &he) && he.Status == http.StatusConflict
}
