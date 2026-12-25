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
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/assist"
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
	// Assist, when set, lets a search ask for a language model's help
	// (AssistedSearch).
	Assist *assist.Client
	// assistSlots, set by LimitAssist, caps assisted searches at once.
	assistSlots chan struct{}
	Log         *slog.Logger
	// Fusion and HybridAlpha say how hybrid searches merge their keyword
	// and vector lists (search.Query); zero values mean score fusion,
	// equally weighted.
	Fusion      search.Fusion
	HybridAlpha float64
	// KeywordOnly says Embedder is only the stand-in for a missing model, as
	// embed.Hash is: hybrid searches then use keywords alone, which finds
	// more than mixing in vectors that know no meaning. A vector search
	// still runs when asked for by name.
	KeywordOnly bool
	// Calibrate measures how similar Embedder finds unrelated texts, so
	// results can be told apart from noise; see Result.Weak. KeepAll keeps
	// results that are no nearer than that, for a server that sets its own
	// minimum similarity.
	Calibrate, KeepAll bool
	// LiveFetch reads items of index-only sources from the source itself.
	LiveFetch func(ctx context.Context, src model.Source) (connector.Fetcher, error)
	// Limits a server may change (search.* and assist.* settings); zero
	// values mean the defaults.
	Limits Limits

	cache liveCache
	size  vectorSize
	calib calibration
}

// dimsEnsurer is implemented by indexes that build a vector index per size.
type dimsEnsurer interface {
	EnsureDims(ctx context.Context, dims int) error
}

// ErrGroupNamespace is returned when a source reports members of a group
// in a namespace it does not own.
var ErrGroupNamespace = errors.New("group namespace not owned by this source")

// MayDefineGroup reports whether src may set the members of group; see
// model.MayDefineGroup.
func MayDefineGroup(src model.Source, group string) bool { return model.MayDefineGroup(src, group) }

// Stats counts what applying events changed.
type Stats struct {
	Upserted  int `json:"upserted"`
	Unchanged int `json:"unchanged"`
	Deleted   int `json:"deleted"`
	Groups    int `json:"groups"`
	People    int `json:"people"`
	// Failed counts documents that could not be written; any older copy
	// was removed so stale text or permissions do not linger.
	Failed int `json:"failed,omitempty"`
	// Warnings name ACL entries that let nobody in, such as "Public" for
	// "public": the first few, one for each entry.
	Warnings []string `json:"warnings,omitempty"`
}

// maxWarnings bounds Stats.Warnings.
const maxWarnings = 20

// checkACL adds a warning for each entry of a document's ACL that lets nobody
// in. The ACL is applied as it is: that can hide a document from
// people who should see it, never show it to others.
func (s *Stats) checkACL(externalID string, tokens []string) {
	clean := make([]string, len(tokens))
	for i, t := range tokens {
		clean[i] = cleanText(t)
	}
	for _, t := range acl.Normalize(clean) {
		problem := acl.Problem(t)
		if problem == "" || len(s.Warnings) >= maxWarnings {
			continue
		}
		named := fmt.Sprintf("ACL entry %q lets nobody in", truncateUTF8(t, 100))
		if !slices.ContainsFunc(s.Warnings, func(w string) bool { return strings.HasPrefix(w, named) }) {
			s.Warnings = append(s.Warnings, fmt.Sprintf("%s: %s (first in document %q)", named, problem, truncateUTF8(externalID, 100)))
		}
	}
}

func (s *Stats) Add(o Stats) {
	s.Upserted += o.Upserted
	s.Unchanged += o.Unchanged
	s.Deleted += o.Deleted
	s.Groups += o.Groups
	s.People += o.People
	s.Failed += o.Failed
	s.Warnings = append(s.Warnings, o.Warnings...)
	s.Warnings = s.Warnings[:min(len(s.Warnings), maxWarnings)]
}

// Apply applies events in order for one source. If text cannot be embedded,
// it is not stored and Apply fails, but only once the other events, the
// deletes and permission changes among them, have been applied.
func (e *Engine) Apply(ctx context.Context, f store.Fence, tenantID, sourceID string, events []connector.Event) (st Stats, err error) {
	var down error             // the first failure to embed
	stale := map[string]bool{} // documents whose newer text it kept out
	defer func() {
		if err == nil {
			err = down
		}
		if len(st.Warnings) > 0 {
			e.Log.Warn("some ACL entries let nobody in, so documents may be hidden from people who should see them", "source", sourceID, "entries", st.Warnings)
		}
	}()
	src, err := e.Store.GetSource(ctx, tenantID, sourceID)
	if err != nil {
		return st, fmt.Errorf("source %s: %w", sourceID, err)
	}
	// Upserts in a row are written together so their embeddings batch and
	// the embedder's requests run side by side.
	enough := e.passagesPerWrite()
	var pending []connector.Document
	passages := 0 // about how many pending makes
	queued := map[string]bool{}
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		up, same, failed, err := e.upsert(ctx, f, src, pending, down)
		st.Upserted += up
		st.Unchanged += same
		st.Failed += failed
		if errors.As(err, new(notEmbedded)) && ctx.Err() == nil {
			for _, d := range pending {
				stale[d.ExternalID] = true
			}
			down, err = err, nil
		}
		pending = pending[:0]
		passages = 0
		clear(queued)
		return err
	}
	// SetACL events in a row are compared with the store together.
	aclQueue := map[string][]string{}
	flushACLs := func() error {
		if len(aclQueue) == 0 {
			return nil
		}
		n, failed, err := e.refreshACLs(ctx, f, src, aclQueue, stale)
		st.Upserted += n
		st.Failed += failed
		clear(aclQueue)
		return err
	}
	// Deletes in a row share a transaction.
	var gone []string
	flushDeletes := func() error {
		if len(gone) == 0 {
			return nil
		}
		n, err := e.Store.DeleteDocuments(ctx, f, tenantID, sourceID, gone)
		st.Deleted += int(n)
		gone = gone[:0]
		return err
	}
	for _, ev := range events {
		if d, ok := ev.(connector.Delete); ok {
			if err := errors.Join(flush(), flushACLs()); err != nil {
				return st, err
			}
			if gone = append(gone, d.ExternalID); len(gone) >= deletesPerWrite {
				if err := flushDeletes(); err != nil {
					return st, err
				}
			}
			continue
		}
		if err := flushDeletes(); err != nil {
			return st, err
		}
		if a, ok := ev.(connector.SetACL); ok {
			if err := flush(); err != nil {
				return st, err
			}
			if strings.TrimSpace(a.ExternalID) == "" {
				return st, errors.New("an ACL change names no external_id")
			}
			if badExternalID(a.ExternalID) != "" {
				continue // no document is stored under such an id
			}
			st.checkACL(a.ExternalID, a.ACL)
			aclQueue[a.ExternalID] = a.ACL
			continue
		}
		if err := flushACLs(); err != nil {
			return st, err
		}
		if u, ok := ev.(connector.Upsert); ok {
			// A second version of a document must be compared with the first
			// one stored, not with what was there before both.
			if queued[u.Doc.ExternalID] {
				if err := flush(); err != nil {
					return st, err
				}
			}
			queued[u.Doc.ExternalID] = true
			st.checkACL(u.Doc.ExternalID, u.Doc.ACL)
			pending = append(pending, u.Doc)
			passages += aboutPassages(u.Doc)
			if len(pending) >= embed.Batch && passages >= enough {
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
		case connector.Retain:
			n, err = e.Store.Retain(ctx, f, tenantID, sourceID, storable(ev.Keep), "", "")
		case connector.RetainRange:
			n, err = e.Store.Retain(ctx, f, tenantID, sourceID, storable(ev.Keep), ev.From, ev.To)
		case connector.Group:
			if !acl.IsGroup(ev.Group) {
				return st, fmt.Errorf("group event names %q, which is not a group token", ev.Group)
			}
			if !MayDefineGroup(src, ev.Group) {
				return st, fmt.Errorf("%w: %s sources may not set members of %q", ErrGroupNamespace, src.Kind, ev.Group)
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
	// At most one of the three holds anything.
	return st, errors.Join(flushDeletes(), flushACLs(), flush())
}

const (
	// deletesPerWrite caps how many documents one transaction deletes.
	deletesPerWrite = 1000
	// maxParallel caps how many requests' worth of passages is gathered, and
	// so the size of one write: 16 requests are 1,024 short documents.
	maxParallel = 16
)

// passagesPerWrite is how many passages keep all the embedder's requests
// busy at once.
func (e *Engine) passagesPerWrite() int {
	n := 1
	if p, ok := e.Embedder.(embed.Parallel); ok {
		n = min(max(p.Requests(), 1), maxParallel)
	}
	return n * embed.Batch
}

// aboutPassages estimates how many passages a document makes, at least one,
// before its text is read or split.
func aboutPassages(d connector.Document) int {
	n := len(d.Text)
	if n == 0 && d.File != nil {
		n = len(d.File.Content)
	}
	return 1 + n/(6*chunk.WordsPerChunk) // about 6 bytes a word
}

// refreshACLs applies SetACL events: each stored document of the source
// named whose ACL differs is given the new one; ids not stored are
// skipped. The new ACL of a stale document is for text not stored yet, so
// the stored text is open only to people both allow. It returns how many
// changed, and how many could not (see setACLs).
func (e *Engine) refreshACLs(ctx context.Context, f store.Fence, src model.Source, byExternal map[string][]string, stale map[string]bool) (changed, failed int, err error) {
	ids := make([]string, 0, len(byExternal))
	next := make(map[string][]string, len(byExternal))
	for ext, tokens := range byExternal {
		clean := make([]string, len(tokens))
		for i, t := range tokens {
			clean[i] = cleanText(t)
		}
		norm := acl.Normalize(clean)
		if len(norm) == 0 {
			// Nobody could read it; an Upsert says that, not an ACL change.
			return 0, 0, fmt.Errorf("the ACL change of %q names nobody", truncateUTF8(cleanText(ext), 200))
		}
		ids = append(ids, model.DocumentID(src.ID, ext))
		next[ext] = norm
	}
	sort.Strings(ids)
	states, err := e.Store.DocStates(ctx, ids)
	if err != nil {
		return 0, 0, err
	}
	for ext := range next {
		if old, ok := states[model.DocumentID(src.ID, ext)]; ok && stale[ext] {
			next[ext] = acl.Narrow(old.ACL, next[ext])
		}
	}
	maps.DeleteFunc(next, func(ext string, tokens []string) bool {
		old, ok := states[model.DocumentID(src.ID, ext)]
		return !ok || sameStrings(old.ACL, tokens)
	})
	return e.setACLs(ctx, f, src, next)
}

// passageFormat names how passages and their vectors are built. Changing
// it changes every content hash, so the next sync re-embeds everything.
var passageFormat = "passages-v2"

// maxContextBytes caps the title and source label repeated in each vector.
const maxContextBytes = 300

// sourceLabels name where a document came from, for its vectors. Push
// sources and unknown kinds get none.
var sourceLabels = map[string]string{
	"files":        "File",
	"google_drive": "Google Drive",
	"slack":        "Slack",
	"github":       "GitHub",
	"intercom":     "Intercom",
}

// Passages splits a document into passages, and returns with them the
// text each passage's vector is made from. Every vector carries the
// document's title and source, so a passage deep in a long document still
// matches a query about that document; the stored text repeats the title
// only in the first passage, where keyword search and snippets expect it.
func Passages(src model.Source, title, body string) (texts, inputs []string) {
	title = strings.Join(strings.Fields(title), " ")
	context := truncateUTF8(title, maxContextBytes)
	if label := sourceLabels[src.Kind]; label != "" {
		context = strings.TrimSpace(context + " - " + label)
	}
	chunks := chunk.Words(body, chunk.WordsPerChunk, chunk.OverlapWords, chunk.MaxBytes-2*maxContextBytes)
	if len(chunks) == 0 {
		return []string{truncateUTF8(title, 2*maxContextBytes)}, []string{context}
	}
	texts = make([]string, len(chunks))
	inputs = make([]string, len(chunks))
	for i, c := range chunks {
		texts[i] = c
		if i == 0 && title != "" {
			texts[i] = truncateUTF8(title, 2*maxContextBytes) + " " + c
		}
		inputs[i] = strings.TrimSpace(context + " " + c)
	}
	return texts, inputs
}

func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// prepared is a document ready to write.
type prepared struct {
	doc    model.Document
	chunks []string
	// changed says its text, or how it is indexed, differs from what is
	// stored, so its passages are written anew.
	changed bool
}

func (e *Engine) contentHash(d connector.Document, text string) string {
	h := sha256.New()
	for _, part := range []string{passageFormat, e.Embedder.Model(), d.Title, text, d.URL, d.Author, strconv.FormatInt(d.UpdatedAt, 10)} {
		h.Write([]byte(part))
		h.Write([]byte{0x1f})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// versionHash digests what readers see of a document: model.Document's
// VersionHash. Unlike contentHash it leaves out how the document is
// indexed (the passage format, the embedding model), so indexing it anew
// keeps its version. It hashes the document as stored (its title falls back
// to its id), so a rewrite from what is stored gives the same digest.
func versionHash(d model.Document, text string) string {
	h := sha256.New()
	for _, part := range []string{d.Title, text, d.URL, d.Author, strconv.FormatInt(d.UpdatedAt, 10)} {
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

// notEmbedded is a failure to embed: the documents' new text was not
// stored, but their permission changes were.
type notEmbedded struct{ error }

func (e notEmbedded) Unwrap() error { return e.error }

// upsert applies a source's Upserts. With down, an earlier failure to
// embed, it embeds nothing and returns down if there was text to embed.
func (e *Engine) upsert(ctx context.Context, f store.Fence, src model.Source, docs []connector.Document, down error) (upserted, unchanged, failed int, err error) {
	return e.upsertExpecting(ctx, f, src, docs, nil, down)
}

// upsertExpecting writes docs. With expect (the state each document was
// read in), it rewrites stored documents rather than applying a source's
// events: change detection compares with expect instead of reading the
// store again, and each write happens only if the document is still stored
// that way (store.DocumentWrite.Expect).
func (e *Engine) upsertExpecting(ctx context.Context, f store.Fence, src model.Source, docs []connector.Document, expect map[string]store.DocState, down error) (upserted, unchanged, failed int, err error) {
	tenantID, sourceID := src.TenantID, src.ID
	preps := make([]prepared, 0, len(docs))
	ids := make([]string, 0, len(docs))
	var refused []string
	for _, d := range docs {
		if strings.TrimSpace(d.ExternalID) == "" {
			return upserted, unchanged, failed, errors.New("document has no external_id")
		}
		// A rewrite's documents are already stored, whatever their ids.
		if why := badExternalID(d.ExternalID); why != "" && expect == nil {
			e.Log.Warn("could not store a document; removing any older copy", "source", sourceID,
				"external_id", truncateUTF8(cleanText(d.ExternalID), 200), "error", why)
			refused = append(refused, d.ExternalID)
			continue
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
		// Postgres refuses NUL and invalid UTF-8 in text; one such field
		// would otherwise fail the document's write.
		d.Title, d.URL, d.Author = cleanText(d.Title), cleanText(d.URL), cleanText(d.Author)
		tokens := make([]string, len(d.ACL))
		for i, t := range d.ACL {
			tokens[i] = cleanText(t)
		}
		title := strings.TrimSpace(d.Title)
		if title == "" {
			title = d.ExternalID
		}
		doc := model.Document{
			ID: model.DocumentID(sourceID, d.ExternalID), TenantID: tenantID, SourceID: sourceID,
			ExternalID: d.ExternalID, Title: title, URL: d.URL, Author: d.Author, UpdatedAt: d.UpdatedAt,
			ACL: acl.Normalize(tokens), Body: text,
		}
		doc.ContentHash = e.contentHash(d, text)
		doc.VersionHash = versionHash(doc, text)
		if old, ok := expect[doc.ID]; ok && old.VersionHash == "" {
			// A rewrite keeps a document stored before it had a version
			// hash without one: filling it in would change the version
			// lookup reports though readers see nothing new (the change
			// log would not record it: a first fill logs only when a field
			// readers see changed). Its next write from the source fills
			// it in.
			doc.VersionHash = ""
		}
		preps = append(preps, prepared{doc: doc})
		ids = append(ids, doc.ID)
	}
	if len(refused) > 0 {
		// As for any document that cannot be written (see write): an older
		// copy, stored before ids were checked, must not keep stale text or
		// permissions. Deleting goes by the hash of the id, which any id has.
		if _, err := e.Store.DeleteDocuments(ctx, f, tenantID, sourceID, refused); err != nil {
			return 0, 0, 0, err
		}
		failed += len(refused)
		if len(preps) == 0 {
			return 0, 0, failed, nil
		}
	}
	states := expect
	if states == nil {
		if states, err = e.Store.DocStates(ctx, ids); err != nil {
			return 0, 0, 0, err
		}
	}
	var texts []string
	acls := map[string][]string{} // pure ACL changes, by external id
	hide := map[string][]string{} // stored versions, until replaced
	for i := range preps {
		p := &preps[i]
		old, ok := states[p.doc.ID]
		switch {
		case ok && old.ContentHash == p.doc.ContentHash && (expect != nil || sameStrings(old.ACL, p.doc.ACL)):
			// A rewrite carries the ACL it read; it never changes one.
			unchanged++
		case ok && old.ContentHash == p.doc.ContentHash:
			acls[p.doc.ExternalID] = p.doc.ACL
		default:
			if ok && expect == nil {
				if a := acl.Narrow(old.ACL, p.doc.ACL); !sameStrings(a, old.ACL) {
					hide[p.doc.ExternalID] = a
				}
			}
			p.changed = true
			var inputs []string
			p.chunks, inputs = Passages(src, p.doc.Title, p.doc.Body)
			texts = append(texts, inputs...)
		}
	}
	// Permission changes come before embedding, so an endpoint that is down
	// does not keep a document open to people who lost it. Where the text
	// changes too, the stored text stays open only to people who may read
	// both versions.
	upserted, removed, err := e.setACLs(ctx, f, src, acls)
	failed += removed
	if err != nil {
		return upserted, unchanged, failed, err
	}
	if _, _, err = e.setACLs(ctx, f, src, hide); err != nil {
		return upserted, unchanged, failed, err
	}
	var vectors [][]float32
	if len(texts) > 0 {
		if down != nil {
			return upserted, unchanged, failed, down
		}
		var dims int
		if vectors, dims, err = e.embedPassages(ctx, src.TenantID, texts); err != nil {
			return upserted, unchanged, failed, notEmbedded{err}
		}
		if d, ok := e.Index.(dimsEnsurer); ok {
			if err := d.EnsureDims(ctx, dims); err != nil {
				return upserted, unchanged, failed, err
			}
		}
	}
	next := 0
	var writes []store.DocumentWrite
	for _, p := range preps {
		if !p.changed {
			continue
		}
		if src.ContentMode == model.IndexOnly {
			// Passages keep the text search needs; the whole document is
			// read live from the source when fetched.
			p.doc.Body = ""
		}
		passages := make([]model.Passage, len(p.chunks))
		refused := 0
		for i, c := range p.chunks {
			passages[i] = model.Passage{Text: c, Embedding: vectors[next]}
			if len(vectors[next]) == 0 {
				refused++
			}
			next++
		}
		if refused > 0 {
			e.Log.Warn("the embedding model gave no usable vector for part of a document; keyword search alone finds that part",
				"source", sourceID, "external_id", p.doc.ExternalID, "passages", len(passages), "refused", refused)
		}
		w := store.DocumentWrite{Doc: p.doc, Passages: passages}
		if expect != nil {
			st := expect[p.doc.ID]
			w.Expect = &st
		}
		writes = append(writes, w)
	}
	written, notWritten, err := e.write(ctx, f, src, writes)
	return upserted + written, unchanged, failed + notWritten, err
}

// embedPassages embeds texts and checks that the embedder kept its side of
// the bargain: one vector per text (none for a text it refused), all of
// one size, which is returned with them (0 if it refused every text), and
// the size queries get. A misbehaving endpoint would otherwise pair
// passages with the wrong vectors, store ones no search is compared with,
// or panic. A vector with no direction (all zeros) is dropped: it is
// similar to nothing, and its cosine is not a number.
func (e *Engine) embedPassages(ctx context.Context, tenantID string, texts []string) ([][]float32, int, error) {
	vectors, err := e.Embedder.EmbedPassages(ctx, texts)
	if err != nil {
		return nil, 0, fmt.Errorf("embed: %w", err)
	}
	if len(vectors) != len(texts) {
		return nil, 0, fmt.Errorf("embed: %d vectors for %d passages", len(vectors), len(texts))
	}
	dims := 0
	for i, v := range vectors {
		if len(v) == 0 {
			continue
		}
		if dims == 0 {
			dims = len(v)
		}
		if len(v) != dims {
			return nil, 0, fmt.Errorf("embed: vectors of %d and %d dimensions in one batch", dims, len(v))
		}
		if !embed.HasDirection(v) {
			vectors[i] = nil
		}
	}
	if err := e.checkVectorSize(ctx, tenantID, dims); err != nil {
		return nil, 0, err
	}
	return vectors, dims, nil
}

// setACLs changes the ACLs of documents, by external id, whose text is
// unchanged, in one transaction. A document deleted since its state was
// read is skipped: the delete is newer than the change.
// If the store refuses what an ACL holds (a token too long for its index),
// each is changed alone, and a document whose ACL still cannot be stored is
// removed and counted, as in write: keeping it would keep it open to the
// people it had before.
func (e *Engine) setACLs(ctx context.Context, f store.Fence, src model.Source, acls map[string][]string) (changed, failed int, err error) {
	if len(acls) == 0 {
		return 0, 0, nil
	}
	byID := make(map[string][]string, len(acls))
	for ext, tokens := range acls {
		byID[model.DocumentID(src.ID, ext)] = tokens
	}
	changed, err = e.Store.SetACLs(ctx, f, src.TenantID, byID)
	if err == nil || !perDocument(ctx, err) {
		return changed, 0, err
	}
	changed = 0
	for ext := range acls {
		id := model.DocumentID(src.ID, ext)
		n, err := e.Store.SetACLs(ctx, f, src.TenantID, map[string][]string{id: byID[id]})
		if err == nil {
			changed += n
			continue
		}
		if !perDocument(ctx, err) {
			return changed, failed, err
		}
		failed++
		e.Log.Warn("could not store a document's new ACL; removing the document", "source", src.ID, "external_id", ext, "error", err)
		if _, err := e.Store.DeleteDocuments(ctx, f, src.TenantID, src.ID, []string{ext}); err != nil {
			return changed, failed, err
		}
	}
	return changed, failed, nil
}

// write stores documents in one transaction. If that fails because of what
// a document holds, each document is written alone, and a document that
// still fails is removed and counted, so one bad item cannot stall a
// source's sync (and its deletions and permission changes) forever. Any
// other failure, such as a deadlock or a timeout, is returned so the run is
// retried with nothing removed.
//
// A conditional write (a rewrite, see DocumentWrite.Expect) that fails
// keeps the stored copy: it was written by the source, and only the
// source's own events remove it.
func (e *Engine) write(ctx context.Context, f store.Fence, src model.Source, writes []store.DocumentWrite) (int, int, error) {
	if len(writes) == 0 {
		return 0, 0, nil
	}
	err := e.putDocuments(ctx, f, writes)
	if err == nil {
		return len(writes), 0, nil
	}
	if !perDocument(ctx, err) {
		return 0, 0, err
	}
	written, failed := 0, 0
	for _, w := range writes {
		err := e.putDocuments(ctx, f, []store.DocumentWrite{w})
		if err == nil {
			written++
			continue
		}
		if !perDocument(ctx, err) {
			return written, failed, err
		}
		failed++
		if w.Expect != nil {
			e.Log.Warn("could not rewrite a document; keeping its stored copy", "source", src.ID, "external_id", w.Doc.ExternalID, "error", err)
			continue
		}
		e.Log.Warn("could not store a document; removing any older copy", "source", src.ID, "external_id", w.Doc.ExternalID, "error", err)
		if _, err := e.Store.DeleteDocuments(ctx, f, src.TenantID, src.ID, []string{w.Doc.ExternalID}); err != nil {
			return written, failed, err
		}
	}
	return written, failed, nil
}

// maxExternalIDBytes caps a document's id at its source. Postgres indexes
// (source_id, external_id) and refuses a key past about 2.7 KB, which would
// fail the whole batch it is in; no real source needs ids nearly this long.
const maxExternalIDBytes = 1024

// badExternalID says why a document's id at its source cannot be stored,
// or returns "" if it can.
func badExternalID(id string) string {
	switch {
	case len(id) > maxExternalIDBytes:
		return fmt.Sprintf("external_id is %d bytes; the most is %d", len(id), maxExternalIDBytes)
	case unstorable(id):
		return "external_id is not valid UTF-8 or contains a NUL byte"
	}
	return ""
}

// storable drops the ids no document can be stored under: Postgres refuses
// invalid UTF-8 and NUL even in a list to compare with, which would fail
// the run every time. No stored document has such an id, so keeping it
// keeps nothing.
func storable(ids []string) []string {
	if !slices.ContainsFunc(ids, unstorable) {
		return ids
	}
	return slices.DeleteFunc(slices.Clone(ids), unstorable)
}

func unstorable(id string) bool { return !utf8.ValidString(id) || strings.ContainsRune(id, 0) }

// conflictRetries is how many times a rewrite that lost to a concurrent
// write (a deadlock or serialization failure) is tried again, after
// conflictBackoff, then twice that, and so on.
const (
	conflictRetries = 4
	conflictBackoff = 50 * time.Millisecond
)

// putDocuments writes a batch. A rewrite (the upgrade's re-embedding)
// that loses to a concurrent sync is tried again a few times rather than
// failing the whole upgrade until the next start; a sync's own write is
// not, since its run is retried as a whole. Being conditional, a retried
// rewrite still leaves alone whatever the sync changed.
func (e *Engine) putDocuments(ctx context.Context, f store.Fence, writes []store.DocumentWrite) error {
	wait := conflictBackoff
	for try := 0; ; try++ {
		err := e.Store.PutDocuments(ctx, f, writes, e.Embedder.Model())
		if err == nil || writes[0].Expect == nil || try == conflictRetries || !store.IsConflict(err) {
			return err
		}
		e.Log.Info("a rewrite met a concurrent write; trying again", "error", err)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait):
		}
		wait *= 2
	}
}

// perDocument reports whether a failed write is the document's own fault,
// to be skipped, rather than a failure of the run, to be retried.
func perDocument(ctx context.Context, err error) bool {
	return ctx.Err() == nil && store.IsDataError(err)
}

// cleanText makes s storable: valid UTF-8 with no NUL.
func cleanText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "")
}

func noNUL(s string) string { return strings.ReplaceAll(s, "\x00", "") }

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
	// UpdatedAfter and UpdatedBefore keep documents last updated in that
	// range: RFC 3339 times or dates (2026-12-01, read as UTC midnight).
	// Documents whose source gives no update time fail a date filter.
	UpdatedAfter  string `json:"updated_after,omitempty"`
	UpdatedBefore string `json:"updated_before,omitempty"`
	// Authors keeps documents by one of these authors, as the source names
	// them (exact match).
	Authors []string `json:"authors,omitempty"`
	// RecencyBoost ranks newer documents higher: 0 (the default) leaves
	// ranking to relevance alone, but for versions of one text, of which the
	// newest comes first whatever this says; 1 lets a document updated today
	// rank as if its match were twice as good. Documents with no update time
	// are treated as one half-life old.
	RecencyBoost float64 `json:"recency_boost,omitempty"`

	// asked is the question of an assisted search, when Query is another way
	// to put it: MissingWords are about what the person typed.
	asked string
}

// recencyHalfLife is the age at which a document gets half the boost.
const recencyHalfLife = 180 * 24 * time.Hour

// ParseTime reads an RFC 3339 time or a date into Unix seconds.
func ParseTime(field, v string) (int64, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, nil
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02"} {
		if t, err := time.Parse(layout, v); err == nil {
			if t.Unix() <= 0 {
				// 0 means "no bound", and no source dates anything before 1970.
				return 0, fmt.Errorf("%s must be after 1970-01-01", field)
			}
			return t.Unix(), nil
		}
	}
	return 0, fmt.Errorf("%s must be an RFC 3339 time or a date like 2026-12-01", field)
}

// Passage is a matching piece of a result's text.
type Passage struct {
	Text  string  `json:"text"`
	Score float64 `json:"score"`
}

// Result is one document, with its best passages.
type Result struct {
	DocumentID string `json:"id"`
	Title      string `json:"title"`
	URL        string `json:"url,omitempty"`
	SourceID   string `json:"source_id"`
	// Source and SourceKind are the source's name and kind, such as
	// "Handbook" and "google_drive".
	Source     string `json:"source"`
	SourceKind string `json:"source_kind"`
	Author     string `json:"author,omitempty"`
	UpdatedAt  int64  `json:"updated_at,omitempty"`
	// Score is higher for better results of the same search. Only a vector
	// or reranked search's scores say how good a match is; see Similarity
	// and Weak.
	Score float64 `json:"score"`
	// Similarity is the cosine similarity between the query and the best
	// passage shown, when the search used an embedding model. What is high
	// depends on the model; Weak already allows for that.
	Similarity float64 `json:"similarity,omitempty"`
	// Weak marks a document that probably does not answer the query: no
	// passage shown is much more similar to it than unrelated text would be,
	// or, without a model, most of its words are missing.
	Weak bool `json:"weak,omitempty"`
	// MissingWords are the query's words that neither the title nor the
	// passages shown contain.
	MissingWords []string  `json:"missing_words,omitempty"`
	Passages     []Passage `json:"passages"`

	// body is what the passages hold, for newestFirst.
	body terms
}

// Defaults for Limits.
const (
	DefaultLimit   = 10
	MaxLimit       = 50
	passagesPerDoc = 2
)

const rerankCandidate = 50

// morePassages, for each passage a result may show, is how many of a
// search's best passages can add another one to a document already found.
const morePassages = 15

// Limits are the search limits a server may change; zero values mean the
// defaults.
type Limits struct {
	// DefaultLimit is how many documents a search without a limit
	// returns; MaxLimit the most any search returns.
	DefaultLimit, MaxLimit int
	// PassagesPerDoc is how many passages each result shows.
	PassagesPerDoc int
	// EmbedQuery bounds a hybrid search's wait for its query's embedding.
	EmbedQuery time.Duration
	// AssistCandidates is how many documents the model picks from, so the
	// most an assisted search returns.
	AssistCandidates int
	// AssistRewrite and AssistPick bound the two model calls.
	AssistRewrite, AssistPick time.Duration
}

func or[T int | time.Duration](v, def T) T {
	if v > 0 {
		return v
	}
	return def
}

// DefaultResults is how many documents a search that names no limit
// returns.
func (e *Engine) DefaultResults() int {
	return min(or(e.Limits.DefaultLimit, DefaultLimit), e.MaxResults())
}

// MaxResults is the most documents one search returns.
func (e *Engine) MaxResults() int { return or(e.Limits.MaxLimit, MaxLimit) }

// limit is the number of documents a search asking for n returns.
func (e *Engine) limit(n int) int {
	if n <= 0 {
		n = e.DefaultResults()
	}
	return min(n, e.MaxResults())
}

// Search returns the documents best matching the query that p may see.
func (e *Engine) Search(ctx context.Context, tenantID string, p acl.Principal, r Request) ([]Result, error) {
	r.Limit = e.limit(r.Limit)
	ctx = embed.WithTenant(ctx, tenantID)
	if r.Mode == "" {
		r.Mode = search.Hybrid
	}
	if e.KeywordOnly && r.Mode == search.Hybrid {
		r.Mode = search.Keyword
	}
	if r.Mode != search.Hybrid && r.Mode != search.Keyword && r.Mode != search.Vector {
		return nil, fmt.Errorf("mode must be hybrid, keyword or vector")
	}
	sources, inScope := p.Scope(r.SourceIDs)
	if !inScope {
		return []Result{}, nil
	}
	q := search.Query{TenantID: tenantID, Text: r.Query, Tokens: p.Tokens, SourceIDs: sources, Mode: r.Mode, Model: e.Embedder.Model(),
		Fusion: e.Fusion, Alpha: e.HybridAlpha}
	var err error
	if q.UpdatedAfter, err = ParseTime("updated_after", r.UpdatedAfter); err != nil {
		return nil, err
	}
	if q.UpdatedBefore, err = ParseTime("updated_before", r.UpdatedBefore); err != nil {
		return nil, err
	}
	for _, a := range r.Authors {
		if a = strings.TrimSpace(a); a != "" {
			q.Authors = append(q.Authors, a)
		}
	}
	if r.RecencyBoost < 0 || r.RecencyBoost > 1 {
		return nil, fmt.Errorf("recency_boost must be between 0 and 1")
	}
	if m, ok := e.Embedder.(embed.MinSimilarity); ok {
		q.MinSimilarity = m.MinSimilarity()
	}
	r.Query = noNUL(r.Query)
	q.Text = r.Query
	if strings.TrimSpace(r.Query) == "" {
		return []Result{}, nil
	}
	// Enough passages that several per document still fill the page, and as
	// many for a small page as for a full one: what follows looks at all of
	// them, and the best result must not depend on the limit.
	perDoc := or(e.Limits.PassagesPerDoc, passagesPerDoc)
	q.Limit = max(e.MaxResults(), MaxLimit) * max(perDoc, 3)
	halves, split := e.Index.(search.Halves)
	split = split && q.Mode == search.Hybrid
	if q.Mode != search.Keyword && !split {
		ectx, cancel := e.embedContext(ctx, q.Mode)
		v, err := e.Embedder.EmbedQuery(ectx, r.Query)
		cancel()
		if err = e.useVector(ctx, &q, v, err); err != nil {
			return nil, err
		}
	}
	prev := -1
	var head []search.Hit // what the first documents found hold
	var nearest map[string]search.Hit
	for first := true; ; first = false {
		var hits []search.Hit
		var err error
		if first && split {
			hits, err = e.searchWhileEmbedding(ctx, halves, &q)
		} else {
			hits, err = e.Index.Search(ctx, q)
		}
		if err != nil {
			return nil, err
		}
		// An index may return fewer than asked even when more exist, so only
		// a list that stopped growing, or the cap, means there is nothing more
		// to find.
		exhausted := len(hits) == prev || len(hits) < q.Limit*3/4 || q.Limit >= maxCandidates
		prev = len(hits)
		near := nearestPassages(hits)
		hits, docs := bestPerDocument(hits, perDoc)
		// The head is what a reranker, a boost and the search for newer
		// versions reorder: the same hits whatever the limit. Looking
		// further, for a larger limit, only adds other documents below.
		if head == nil && (docs >= versionDepth || exhausted) {
			head, nearest = slices.Clone(hits), near
		} else if head != nil {
			found := map[string]bool{}
			for _, h := range head {
				found[h.DocumentID] = true
			}
			hits = append(slices.Clone(head), slices.DeleteFunc(hits, func(h search.Hit) bool { return found[h.DocumentID] })...)
			for id, h := range near {
				if !found[id] {
					nearest[id] = h
				}
			}
		}
		if docs >= max(r.Limit, versionDepth) || exhausted {
			if q.Mode != search.Vector {
				// BM25 scores depend on every passage in the index, including
				// ones this caller cannot see, and a hybrid score carries
				// them along; return ranks instead.
				for i := range hits {
					hits[i].Score = 1 / float64(search.RRFK+i+1)
				}
			}
			return e.results(ctx, q, p, r, perDoc, hits, len(head), nearest)
		}
		// One long document filled the list; look further for the others.
		q.Limit = min(q.Limit*4, maxCandidates)
	}
}

// embedQueryTimeout bounds the wait for a query's embedding unless
// Limits.EmbedQuery says otherwise.
const embedQueryTimeout = 5 * time.Second

// embedContext bounds a hybrid search's wait for its query's embedding: at
// most half the time the request has left, so an endpoint that never
// answers leaves time for the keyword results. A vector search has nothing
// to fall back to, and waits as long as the request may.
func (e *Engine) embedContext(ctx context.Context, mode search.Mode) (context.Context, context.CancelFunc) {
	if mode != search.Hybrid {
		return context.WithCancel(ctx)
	}
	d := or(e.Limits.EmbedQuery, embedQueryTimeout)
	if dl, ok := ctx.Deadline(); ok {
		d = min(d, time.Until(dl)/2)
	}
	return context.WithTimeout(ctx, d)
}

// useVector sets the query's embedding, or falls back to keywords when a
// hybrid search's embedding failed.
func (e *Engine) useVector(ctx context.Context, q *search.Query, v []float32, err error) error {
	switch {
	case err == nil:
		// A query with nothing the model reads ("???" to the hashing
		// embedder) may get a zero vector, which is similar to nothing.
		if embed.HasDirection(v) {
			q.Vector = v
		}
	case q.Mode == search.Hybrid && ctx.Err() == nil:
		e.Log.Warn("query embedding failed; using keyword results only", "error", err)
		q.Mode = search.Keyword
	default:
		return fmt.Errorf("embed query: %w", err)
	}
	return nil
}

// searchWhileEmbedding runs a hybrid search's keyword half while the query
// is embedded, then its vector half, so the embedding's round trip (often
// the slowest part of a search) overlaps the keyword search.
func (e *Engine) searchWhileEmbedding(ctx context.Context, halves search.Halves, q *search.Query) ([]search.Hit, error) {
	type embedded struct {
		v   []float32
		err error
	}
	ch := make(chan embedded, 1)
	ectx, cancel := e.embedContext(ctx, q.Mode)
	defer cancel()
	go func() {
		v, err := e.Embedder.EmbedQuery(ectx, q.Text)
		ch <- embedded{v, err}
	}()
	kw, kwErr := halves.Keyword(ctx, *q)
	if kwErr != nil {
		return nil, kwErr // the deferred cancel stops the embedding
	}
	got := <-ch
	if err := e.useVector(ctx, q, got.v, got.err); err != nil {
		return nil, err
	}
	if q.Mode == search.Keyword {
		if len(kw) > q.Limit {
			kw = kw[:q.Limit]
		}
		return kw, nil
	}
	vec, err := halves.Vector(ctx, *q)
	if err != nil {
		return nil, err
	}
	return search.Combine(*q, kw, vec), nil
}

// maxCandidates caps how many passages one search asks the index for.
const maxCandidates = 2000

// bestPerDocument keeps each document's best passages, in order, and counts
// the documents.
func bestPerDocument(hits []search.Hit, perDoc int) ([]search.Hit, int) {
	seen := map[string]int{}
	kept := make([]search.Hit, 0, len(hits))
	for _, h := range hits {
		if seen[h.DocumentID] < perDoc {
			kept = append(kept, h)
		}
		seen[h.DocumentID]++
	}
	return kept, len(seen)
}

// nearestPassages returns each document's passage most similar to the query,
// of those compared. In a hybrid search it may rank below others of its
// document that hold more of the query's words, and still be the answer.
func nearestPassages(hits []search.Hit) map[string]search.Hit {
	out := map[string]search.Hit{}
	for _, h := range hits {
		if n, ok := out[h.DocumentID]; h.Compared && (!ok || h.Similarity > n.Similarity) {
			out[h.DocumentID] = h
		}
	}
	return out
}

// results turns the passages found, best first, into up to limit documents.
// The first head of them may be reordered.
func (e *Engine) results(ctx context.Context, q search.Query, p acl.Principal, r Request, perDoc int, hits []search.Hit, head int, nearest map[string]search.Hit) ([]Result, error) {
	limit, boost := r.Limit, r.RecencyBoost
	docs := map[string]model.Document{}
	// see reads the documents named and keeps in docs those that may be
	// shown. The stored document is the truth: a delete or an ACL change may
	// land between the index search and this read, so each is checked
	// against it, and against the filters for the same reason.
	see := func(ids []string) error {
		got, err := e.Store.Documents(ctx, q.TenantID, ids, false)
		for id, d := range got {
			if p.CanSee(d.ACL) && q.Admits(d.SourceID, d.UpdatedAt, d.Author) {
				docs[id] = d
			}
		}
		return err
	}
	if e.Reranker != nil || boost > 0 {
		// These reorder the passages found, so they need all documents now.
		ids := make([]string, len(hits))
		for i, h := range hits {
			ids[i] = h.DocumentID
		}
		if err := see(ids); err != nil {
			return nil, err
		}
		visible := func(h search.Hit) bool { _, ok := docs[h.DocumentID]; return ok }
		var top []search.Hit
		for _, h := range hits[:head] {
			if visible(h) {
				top = append(top, h)
			}
		}
		hits = append(top, slices.DeleteFunc(hits[head:], func(h search.Hit) bool { return !visible(h) })...)
		head = len(top)
	}
	if e.Reranker != nil && len(hits) > 0 {
		var err error
		if hits, err = e.rerank(ctx, q.Text, hits[:min(len(hits), max(limit*max(perDoc, 3), rerankCandidate))], docs); err != nil {
			return nil, err
		}
	}
	boostRecent(hits, min(head, search.FusionDepth), docs, boost, time.Now())
	// A search with one good match keeps the rest, as leads. One with none
	// leaves out what is no nearer than unrelated text.
	noise, measured := e.calibrated()
	measured = measured && q.Mode != search.Keyword && len(q.Vector) > 0
	j := judge{noise: noise, measured: measured, drop: measured && !e.KeepAll}
	// Each document's passages, documents in the order of their best. Past
	// the first few hits only a document's best passage is worth showing.
	var order []string
	byDoc := map[string][]search.Hit{}
	for i, h := range hits {
		if byDoc[h.DocumentID] == nil {
			order = append(order, h.DocumentID)
		} else if i >= morePassages*perDoc {
			continue
		}
		byDoc[h.DocumentID] = append(byDoc[h.DocumentID], h)
	}
	if j.drop {
		// Only documents that may be shown count: whether anything matches
		// well must not tell of one that was just made private.
		ids := slices.Clone(order[:min(len(order), versionDepth)])
		var good []string
		for _, id := range order {
			if n, ok := nearest[id]; ok && n.Similarity >= noise.above(weakBelow) {
				good = append(good, id)
			}
		}
		for len(good) > 0 && j.drop {
			n := min(len(good), versionDepth)
			ids = slices.DeleteFunc(append(ids, good[:n]...), func(id string) bool { _, ok := docs[id]; return ok })
			slices.Sort(ids)
			if err := see(slices.Compact(ids)); err != nil {
				return nil, err
			}
			j.drop = !slices.ContainsFunc(good[:n], func(id string) bool { _, ok := docs[id]; return ok })
			good, ids = good[n:], nil
		}
	}
	// A document's nearest passage is shown when it is a good match and none
	// of those chosen is as near.
	for _, id := range order {
		n, ok := nearest[id]
		if !measured || !ok || n.Similarity < noise.above(weakBelow) ||
			slices.ContainsFunc(byDoc[id], func(h search.Hit) bool { return h.Compared && h.Similarity >= n.Similarity }) {
			continue
		}
		n.Score = byDoc[id][0].Score
		if list := byDoc[id]; len(list) >= perDoc {
			if len(list) > 1 {
				n.Score = list[len(list)-1].Score
			}
			list[len(list)-1] = n
		} else {
			byDoc[id] = append(list, n)
		}
	}
	out := []Result{}
	want := max(limit, versionDepth)
	for len(order) > 0 && len(out) < want {
		// Always as many, however few are missing: when most are left out as
		// noise, a few at a time would take a read for each.
		n := min(len(order), want)
		var unread []string
		for _, id := range order[:n] {
			if _, ok := docs[id]; !ok {
				unread = append(unread, id)
			}
		}
		if len(unread) > 0 {
			if err := see(unread); err != nil {
				return nil, err
			}
		}
		page, err := e.page(ctx, q, j, order[:n], byDoc, docs)
		if err != nil {
			return nil, err
		}
		out, order = append(out, page...), order[n:]
	}
	if r.asked != "" {
		asked := queryWords(r.asked)
		for i := range out {
			out[i].MissingWords = missingFrom(asked, termsOf(out[i].Title), out[i].body)
		}
	}
	sd := math.Inf(1)
	if measured {
		sd = noise.sd
	}
	newestFirst(out[:min(len(out), versionDepth)], termsOf(q.Text), sd)
	out = out[:min(len(out), limit)]
	return out, e.nameSources(ctx, q.TenantID, out)
}

// nameSources fills in the names of the results' sources. Whoever may read a
// document may know its source's name, as the list of sources shows it.
func (e *Engine) nameSources(ctx context.Context, tenantID string, rs []Result) error {
	if len(rs) == 0 {
		return nil
	}
	srcs, err := e.Store.ListSources(ctx, tenantID)
	if err != nil {
		return err
	}
	for i := range rs {
		for _, src := range srcs {
			if src.ID == rs[i].SourceID {
				rs[i].Source, rs[i].SourceKind = src.Name, src.Kind
				break
			}
		}
	}
	return nil
}

// rerank orders hits by the reranker's scores, leaving out any whose passage
// is gone. If it fails the order stays.
func (e *Engine) rerank(ctx context.Context, query string, hits []search.Hit, docs map[string]model.Document) ([]search.Hit, error) {
	passages, err := e.passageTexts(ctx, hits)
	if err != nil {
		return nil, err
	}
	kept := hits[:0]
	var texts []string
	for _, h := range hits {
		if pa, ok := passages[h.PassageID]; ok && pa.DocumentID == h.DocumentID {
			kept = append(kept, h)
			texts = append(texts, docs[h.DocumentID].Title+"\n"+pa.Text)
		}
	}
	if len(kept) == 0 {
		return kept, nil
	}
	start := time.Now()
	scores, err := e.Reranker.Rerank(ctx, query, texts)
	if err != nil {
		e.Log.Warn("rerank failed; keeping search order", "error", err)
		return kept, nil
	}
	for i := range kept {
		kept[i].Score = scores[i]
	}
	sort.SliceStable(kept, func(i, j int) bool { return kept[i].Score > kept[j].Score })
	e.Log.Debug("reranked", "passages", len(kept), "took", time.Since(start))
	return kept, nil
}

func (e *Engine) passageTexts(ctx context.Context, hits []search.Hit) (map[int64]model.Passage, error) {
	ids := make([]int64, len(hits))
	for i, h := range hits {
		ids[i] = h.PassageID
	}
	return e.Store.PassageTexts(ctx, ids)
}

// judge says how near a document must be: see calibrated.
type judge struct {
	noise    unrelated
	measured bool
	drop     bool
}

// page reads the passages of the documents named and makes their results,
// leaving out documents that are no match at all.
func (e *Engine) page(ctx context.Context, q search.Query, j judge, ids []string, byDoc map[string][]search.Hit, docs map[string]model.Document) ([]Result, error) {
	ids = slices.DeleteFunc(slices.Clone(ids), func(id string) bool { _, ok := docs[id]; return !ok })
	var hits []search.Hit
	for _, id := range ids {
		hits = append(hits, byDoc[id]...)
	}
	passages, err := e.passageTexts(ctx, hits)
	if err != nil {
		return nil, err
	}
	if j.measured {
		if err := e.compare(ctx, q, hits, byDoc); err != nil {
			return nil, err
		}
	}
	query := queryWords(q.Text)
	var out []Result
	for _, id := range ids {
		d := docs[id]
		r := Result{DocumentID: d.ID, Title: d.Title, URL: d.URL, SourceID: d.SourceID, Author: d.Author, UpdatedAt: d.UpdatedAt}
		var texts []string
		compared := false
		for _, h := range byDoc[id] {
			pa, ok := passages[h.PassageID]
			if !ok || pa.DocumentID != id {
				continue
			}
			if len(r.Passages) == 0 {
				r.Score = h.Score
			}
			r.Passages = append(r.Passages, Passage{Text: pa.Text, Score: h.Score})
			texts = append(texts, pa.Text)
			if h.Compared && (!compared || h.Similarity > r.Similarity) {
				r.Similarity, compared = h.Similarity, true
			}
		}
		if len(r.Passages) == 0 {
			continue
		}
		r.body = termsOf(texts...)
		r.MissingWords = missingFrom(query, termsOf(d.Title), r.body)
		// A document with every word of the query is a match, whatever the
		// model makes of it: it may not know the names and codes people
		// search for.
		switch {
		case len(query) > 0 && len(r.MissingWords) == 0:
		case j.measured && compared:
			if j.drop && r.Similarity < j.noise.above(dropBelow) {
				continue
			}
			r.Weak = r.Similarity < j.noise.above(weakBelow)
		case q.Mode == search.Keyword || j.measured:
			r.Weak = len(query) > 0 && 3*len(r.MissingWords) >= 2*len(query)
		}
		if e.KeywordOnly {
			r.Similarity = 0 // it would say nothing
		}
		out = append(out, r)
	}
	return out, nil
}

// compare fills in the similarity of hits only the keyword half found.
func (e *Engine) compare(ctx context.Context, q search.Query, hits []search.Hit, byDoc map[string][]search.Hit) error {
	c, ok := e.Index.(search.Comparer)
	if !ok {
		return nil
	}
	var ids []int64
	for _, h := range hits {
		if !h.Compared {
			ids = append(ids, h.PassageID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	found, err := c.Similarities(ctx, q, ids)
	if err != nil {
		return err
	}
	for _, h := range hits {
		list := byDoc[h.DocumentID]
		for i := range list {
			if s, ok := found[list[i].PassageID]; ok {
				list[i].Similarity, list[i].Compared = s, true
			}
		}
	}
	return nil
}

// boostRecent reorders hits so newer documents rank higher. Scores from
// different modes and rerankers are not on one scale, so the boost applies
// to rank: each hit's score becomes 1/(60+rank), times
// 1 + boost * 0.5^(age/half-life). A document with no update time counts as
// one half-life old. When no hit has a date, order and scores stay as they
// are.
//
// Only the first head hits are reordered; the rest stay below them.
func boostRecent(hits []search.Hit, head int, docs map[string]model.Document, boost float64, now time.Time) {
	hits, rest := hits[:min(head, len(hits))], hits[min(head, len(hits)):]
	if boost <= 0 {
		return
	}
	dated := false
	for _, h := range hits {
		if docs[h.DocumentID].UpdatedAt > 0 {
			dated = true
			break
		}
	}
	if !dated {
		return
	}
	for i := range hits {
		age := recencyHalfLife
		if at := docs[hits[i].DocumentID].UpdatedAt; at > 0 {
			age = max(now.Sub(time.Unix(at, 0)), 0)
		}
		hits[i].Score = (1 + boost*math.Pow(0.5, float64(age)/float64(recencyHalfLife))) / float64(search.RRFK+i+1)
	}
	sort.SliceStable(hits, func(i, j int) bool { return hits[i].Score > hits[j].Score })
	for i := range rest {
		rest[i].Score = min(hits[len(hits)-1].Score, 1/float64(search.RRFK+len(hits)+i+1))
	}
}

// Fetch returns a document's full text, if p may see it. For an
// index-only source the text is read live from the source, and the source's
// current permissions must allow p too.
func (e *Engine) Fetch(ctx context.Context, tenantID string, p acl.Principal, id string) (model.Document, error) {
	if unstorable(id) {
		return model.Document{}, store.ErrNotFound
	}
	docs, err := e.Store.Documents(ctx, tenantID, []string{id}, true)
	if err != nil {
		return model.Document{}, err
	}
	d, ok := docs[id]
	if !ok || !p.CanSee(d.ACL) || !p.InScope(d.SourceID) {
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
