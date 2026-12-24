package sqlite

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/dholliday3/quarry/internal/spaceless"
	"github.com/dholliday3/quarry/search"
)

// Name describes the index, as search.Index asks.
func (db *DB) Name() string { return "sqlite (fts5 bm25 + exact vectors)" }

// Search finds passages the caller may see: FTS5 BM25 for keywords, an exact
// pass over the in-memory embeddings for vectors, fused as the query says
// (search.Combine), as the Postgres index does.
func (db *DB) Search(ctx context.Context, q search.Query) ([]search.Hit, error) {
	if len(q.Tokens) == 0 || q.Limit <= 0 {
		return nil, nil
	}
	n := search.Candidates(q.Limit)
	var kw, vec []search.Hit
	var kwErr, vecErr error
	var wg sync.WaitGroup
	// The two searches use different resources (SQLite, the vector scan),
	// so a hybrid search runs them side by side.
	if q.Mode != search.Vector && strings.TrimSpace(q.Text) != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			kw, kwErr = db.keyword(ctx, q, n)
		}()
	}
	if q.Mode != search.Keyword && len(q.Vector) > 0 {
		vec, vecErr = db.vectorSearch(ctx, q, n)
	}
	wg.Wait()
	if kwErr != nil {
		return nil, fmt.Errorf("keyword search: %w", kwErr)
	}
	if vecErr != nil {
		return nil, fmt.Errorf("vector search: %w", vecErr)
	}
	var out []search.Hit
	switch q.Mode {
	case search.Keyword:
		out = kw
	case search.Vector:
		out = vec
	default:
		return search.Combine(q, kw, vec), nil
	}
	if len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out, nil
}

// rescoreDepth is how many 8-bit candidates are rescored exactly per
// result wanted.
const rescoreDepth = 4

// vectorSearch scans the in-memory vectors, then checks every candidate
// against the file: the passage must still exist and the caller must still
// be allowed to see it. The memory copy is updated just after each commit,
// so this closes the moment in between, when a document just unshared
// could otherwise still be found by vector. With 8-bit vectors the same
// read rescores the candidates exactly from their stored float32 vectors.
func (db *DB) vectorSearch(ctx context.Context, q search.Query, n int) ([]search.Hit, error) {
	depth := n
	if db.vec.int8 {
		depth = max(n*rescoreDepth, 200)
	}
	cands, err := db.vec.search(ctx, q, depth)
	if err != nil || len(cands) == 0 {
		return nil, err
	}
	ids := make([]int64, len(cands))
	for i, c := range cands {
		ids[i] = c.PassageID
	}
	emb := "NULL"
	if db.vec.int8 {
		emb = "p.embedding"
	}
	args := []any{list(ids), q.TenantID, list(q.Tokens)}
	sources, args := filters(q, args)
	rows, err := db.r.QueryContext(ctx, `SELECT p.id, `+emb+` FROM passages p
		WHERE p.id IN (SELECT value FROM json_each(?)) AND p.tenant_id = ?
		  AND EXISTS (SELECT 1 FROM document_acl a
		              WHERE a.document_id = p.document_id AND a.token IN (SELECT value FROM json_each(?)))
		  `+sources, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ok := map[int64]float64{}
	qn := norm(q.Vector)
	for rows.Next() {
		var id int64
		var b []byte
		if err := rows.Scan(&id, &b); err != nil {
			return nil, err
		}
		if !db.vec.int8 {
			ok[id] = math.NaN() // keep the scan's exact score
			continue
		}
		v := decodeVector(b)
		if len(v) != len(q.Vector) {
			continue
		}
		if vn := norm(v); vn > 0 {
			ok[id] = float64(dot(q.Vector, v) / (qn * vn))
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := cands[:0]
	for _, c := range cands {
		if s, found := ok[c.PassageID]; found {
			if !math.IsNaN(s) {
				c.Score = s
			}
			// As Postgres does: the threshold keeps a query with no real
			// match from pulling in noise (zero still drops vectors pointing
			// away from the query), and a zero vector matches nothing.
			if math.IsNaN(c.Score) || math.IsInf(c.Score, 0) || c.Score < q.MinSimilarity {
				continue
			}
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return better(out[i], out[j]) })
	if len(out) > n {
		out = out[:n]
	}
	for i := range out {
		out[i].Similarity, out[i].Compared = out[i].Score, true
	}
	return out, nil
}

// Similarities implements search.Comparer.
func (db *DB) Similarities(ctx context.Context, q search.Query, ids []int64) (map[int64]float64, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT id, embedding FROM passages
		WHERE id IN (SELECT value FROM json_each(?)) AND tenant_id = ? AND dims = ? AND model = ?`, list(ids), q.TenantID, len(q.Vector), q.Model)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int64]float64, len(ids))
	qn := norm(q.Vector)
	for rows.Next() {
		var id int64
		var b []byte
		if err := rows.Scan(&id, &b); err != nil {
			return nil, err
		}
		v := decodeVector(b)
		if vn := norm(v); len(v) == len(q.Vector) && vn > 0 && qn > 0 {
			out[id] = float64(dot(q.Vector, v) / (qn * vn))
		}
	}
	return out, rows.Err()
}

// TitleWeight is how much a match in the title counts against one in the
// text. Postgres weights titles no higher than text: its BM25 index reads
// passage text alone (a document's first passage starts with its title),
// and its full-text fallback reads title and text as one.
const TitleWeight = 2.0

// maxTerms caps a query's distinct terms, so a pasted page stays one quick
// search; agents' long questions fit well within it.
const maxTerms = 128

// keyword first ranks with FTS5 alone and keeps what the caller may see:
// much faster than filtering every match when most matches are visible.
// When too few survive (a caller who sees a small share of the workspace,
// or a small tenant in a file shared with a big one), it runs one query that
// filters as it ranks, so filtering never loses a result and a narrow
// caller never pays for repeated deeper rounds.
func (db *DB) keyword(ctx context.Context, q search.Query, n int) ([]search.Hit, error) {
	terms, err := db.prune(ctx, queryTerms(q.Text))
	if err != nil || len(terms) == 0 {
		return nil, err
	}
	match := strings.Join(terms, " OR ")
	weight := fmt.Sprint(TitleWeight)
	// A caller who sees a small share of the documents would almost always
	// fall through to the filtered query, so go there first: FTS5 scores
	// every match on each query, and two queries would pay that twice.
	share, err := db.df.visibleShare(ctx, db, q.Tokens)
	if err != nil {
		return nil, err
	}
	if share < 0.25 {
		return db.rankVisible(ctx, q, match, weight, n)
	}
	depth := n * 4
	ranked, err := db.rank(ctx, match, weight, depth)
	if err != nil {
		return nil, err
	}
	hits, err := db.visible(ctx, q, ranked, n)
	if err != nil || len(hits) >= n || len(ranked) < depth {
		return hits, err
	}
	return db.rankVisible(ctx, q, match, weight, n)
}

func (db *DB) rankVisible(ctx context.Context, q search.Query, match, weight string, n int) ([]search.Hit, error) {
	args := []any{weight, match, q.TenantID, list(q.Tokens)}
	sources, args := filters(q, args)
	args = append(args, n)
	// bm25() is lower for better matches; Quarry's scores are higher.
	rows, err := db.r.QueryContext(ctx, `
		SELECT p.id, p.document_id, -bm25(passages_fts, ?, 1.0) AS score
		FROM passages_fts JOIN passages p ON p.id = passages_fts.rowid
		WHERE passages_fts MATCH ? AND p.tenant_id = ?
		  AND EXISTS (SELECT 1 FROM document_acl a
		              WHERE a.document_id = p.document_id AND a.token IN (SELECT value FROM json_each(?)))
		  `+sources+`
		ORDER BY score DESC, p.id LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []search.Hit
	for rows.Next() {
		var h search.Hit
		if err := rows.Scan(&h.PassageID, &h.DocumentID, &h.Score); err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

type ranked struct {
	id    int64
	score float64
}

func (db *DB) rank(ctx context.Context, match, weight string, depth int) ([]ranked, error) {
	// bm25() is lower for better matches; Quarry's scores are higher.
	rows, err := db.r.QueryContext(ctx, `SELECT rowid, -bm25(passages_fts, ?, 1.0) AS score FROM passages_fts
		WHERE passages_fts MATCH ? ORDER BY score DESC, rowid LIMIT ?`, weight, match, depth)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ranked
	for rows.Next() {
		var r ranked
		if err := rows.Scan(&r.id, &r.score); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// visible keeps, in rank order, the passages of the query's tenant and
// sources whose document the tokens may see, up to n.
func (db *DB) visible(ctx context.Context, q search.Query, rs []ranked, n int) ([]search.Hit, error) {
	if len(rs) == 0 {
		return nil, nil
	}
	ids := make([]int64, len(rs))
	for i, r := range rs {
		ids[i] = r.id
	}
	args := []any{list(ids), q.TenantID, list(q.Tokens)}
	sources, args := filters(q, args)
	rows, err := db.r.QueryContext(ctx, `SELECT p.id, p.document_id FROM passages p
		WHERE p.id IN (SELECT value FROM json_each(?)) AND p.tenant_id = ?
		  AND EXISTS (SELECT 1 FROM document_acl a
		              WHERE a.document_id = p.document_id AND a.token IN (SELECT value FROM json_each(?)))
		  `+sources, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	doc := map[int64]string{}
	for rows.Next() {
		var id int64
		var d string
		if err := rows.Scan(&id, &d); err != nil {
			return nil, err
		}
		doc[id] = d
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var out []search.Hit
	for _, r := range rs {
		if d, ok := doc[r.id]; ok && len(out) < n {
			out = append(out, search.Hit{PassageID: r.id, DocumentID: d, Score: r.score})
		}
	}
	return out, nil
}

// queryTerms turns free text into quoted FTS5 terms, to be matched with OR
// as BM25 search usually does. Quoting makes FTS5 syntax in the text (AND,
// NEAR, column filters, *) plain words.
func queryTerms(text string) []string {
	// Text written without spaces is looked for as it was indexed (ftsText).
	grams, text := spaceless.Query(text)
	// Combining marks stay inside words, so decomposed text ("re\u0301sume\u0301",
	// common from macOS and PDFs) is one word, as FTS5's tokenizer sees it.
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !unicode.IsMark(r)
	})
	// Neither kind crowds out the other when there are too many.
	grams = grams[:min(len(grams), max(maxTerms/2, maxTerms-len(words)))]
	words = append(grams, words...)
	seen := map[string]bool{}
	var terms []string
	for _, w := range words {
		if seen[w] {
			continue
		}
		seen[w] = true
		terms = append(terms, `"`+w+`"`)
		if len(terms) == maxTerms {
			break
		}
	}
	return terms
}

// prune drops query terms found in at least 1/pruneDivisor of the passages,
// keeping the rarest term if all are that common. Such terms carry little
// BM25 weight (FTS5's inverse document frequency floors at almost zero for
// terms in half the passages), but matching them makes FTS5 score a large
// share of the file, which is most of a keyword search's time for
// questions full of words like "the" and "how". A file under pruneFloor
// passages is quick to score whole, and there a word in one passage in
// eight may be the only match. A term that matches nothing costs nothing,
// so it stays, but it is not the rarer word that lets the others go.
func (db *DB) prune(ctx context.Context, terms []string) ([]string, error) {
	if len(terms) < 2 {
		return terms, nil
	}
	total, err := db.df.total(ctx, db)
	if err != nil || total < pruneFloor {
		return terms, err
	}
	out := terms[:0:0]
	matching := false // out holds a term that matches something
	rarest, rarestDF := "", int64(0)
	for _, t := range terms {
		n, err := db.df.of(ctx, db, t)
		if err != nil {
			return nil, err
		}
		if n > 0 && (rarestDF == 0 || n < rarestDF) {
			rarest, rarestDF = t, n
		}
		if pruneDivisor*n < total {
			out = append(out, t)
			matching = matching || n > 0
		}
	}
	if !matching && rarestDF > 0 {
		out = append(out, rarest)
	}
	return out, nil
}

// dfCache remembers how many passages match a term. It is refreshed when
// the passage count has moved by more than 5% or 30 seconds have passed,
// so pruning follows the data without a count on every search.
type dfCache struct {
	mu    sync.Mutex
	n     int64
	at    time.Time
	terms map[string]int64
	// docs and byToken count documents in all and per permission token,
	// to estimate how much of the file a caller may see.
	docs    int64
	byToken map[string]int64
}

// visibleShare estimates the share of documents the tokens may see: the
// sum of each token's documents, so an overestimate when they overlap.
func (c *dfCache) visibleShare(ctx context.Context, db *DB, tokens []string) (float64, error) {
	if _, err := c.total(ctx, db); err != nil {
		return 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byToken == nil {
		rows, err := db.r.QueryContext(ctx, `SELECT token, count(*) FROM document_acl GROUP BY token`)
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		by := map[string]int64{}
		for rows.Next() {
			var t string
			var n int64
			if err := rows.Scan(&t, &n); err != nil {
				return 0, err
			}
			by[t] = n
		}
		if err := rows.Err(); err != nil {
			return 0, err
		}
		if err := db.r.QueryRowContext(ctx, `SELECT count(*) FROM documents`).Scan(&c.docs); err != nil {
			return 0, err
		}
		c.byToken = by
	}
	if c.docs == 0 {
		return 1, nil
	}
	var seen int64
	for _, t := range tokens {
		seen += c.byToken[t]
	}
	return min(1, float64(seen)/float64(c.docs)), nil
}

func (c *dfCache) total(ctx context.Context, db *DB) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.terms != nil && time.Since(c.at) < 30*time.Second {
		return c.n, nil
	}
	var n int64
	if err := db.r.QueryRowContext(ctx, `SELECT count(*) FROM passages`).Scan(&n); err != nil {
		return 0, err
	}
	if c.terms == nil || 20*abs(n-c.n) > c.n || time.Since(c.at) >= 30*time.Second {
		c.terms = map[string]int64{}
		c.byToken = nil
	}
	c.n, c.at = n, time.Now()
	return n, nil
}

func (c *dfCache) of(ctx context.Context, db *DB, term string) (int64, error) {
	c.mu.Lock()
	n, ok := c.terms[term]
	c.mu.Unlock()
	if ok {
		return n, nil
	}
	if err := db.r.QueryRowContext(ctx, `SELECT count(*) FROM passages_fts WHERE passages_fts MATCH ?`, term).Scan(&n); err != nil {
		return 0, err
	}
	c.mu.Lock()
	if c.terms != nil {
		c.terms[term] = n
	}
	c.mu.Unlock()
	return n, nil
}

func abs(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

// Stats is what the database holds and costs.
type Stats struct {
	Documents     int64 `json:"documents"`
	Passages      int64 `json:"passages"`
	FileBytes     int64 `json:"file_bytes"`
	VectorBytes   int64 `json:"vector_bytes"` // held in memory
	VectorsLoaded int   `json:"vectors_loaded"`
}

// Stats reports sizes, for the advisor and for operators.
func (db *DB) Stats(ctx context.Context) (Stats, error) {
	var s Stats
	if err := db.r.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM documents), (SELECT count(*) FROM passages)`).Scan(&s.Documents, &s.Passages); err != nil {
		return s, err
	}
	var pages, size int64
	if err := db.r.QueryRowContext(ctx, `SELECT page_count, page_size FROM pragma_page_count(), pragma_page_size()`).Scan(&pages, &size); err != nil {
		return s, err
	}
	s.FileBytes = pages * size
	s.VectorsLoaded, s.VectorBytes = db.vec.stats()
	return s, nil
}

// CheckIndex verifies that the keyword index and the in-memory vectors
// hold exactly the stored passages.
func (db *DB) CheckIndex(ctx context.Context) error {
	var orphans, missing int64
	if err := db.r.QueryRowContext(ctx, `SELECT
			(SELECT count(*) FROM passages_fts WHERE rowid NOT IN (SELECT id FROM passages)),
			(SELECT count(*) FROM passages WHERE id NOT IN (SELECT rowid FROM passages_fts))`).Scan(&orphans, &missing); err != nil {
		return err
	}
	if orphans != 0 || missing != 0 {
		return fmt.Errorf("keyword index: %d entries without a passage, %d passages not indexed", orphans, missing)
	}
	var withVectors int64
	if err := db.r.QueryRowContext(ctx, `SELECT count(*) FROM passages WHERE dims > 0`).Scan(&withVectors); err != nil {
		return err
	}
	if loaded, _ := db.vec.stats(); int64(loaded) != withVectors {
		return fmt.Errorf("vectors: %d in memory, %d stored", loaded, withVectors)
	}
	return nil
}

// SourceSize is what one source holds in the file.
type SourceSize struct {
	Documents     int64
	Passages      int64
	DocumentBytes int64 // stored document fields, full text included
	PassageBytes  int64 // passage text and stored vectors
}

// SourceSizes measures one source, for benchmarks and the advisor.
func (db *DB) SourceSizes(ctx context.Context, sourceID string) (SourceSize, error) {
	var s SourceSize
	err := db.r.QueryRowContext(ctx, `SELECT
			(SELECT count(*) FROM documents WHERE source_id = ?1),
			(SELECT count(*) FROM passages WHERE source_id = ?1),
			(SELECT coalesce(sum(length(id) + length(external_id) + length(title) + length(url) + length(author)
				+ length(content_hash) + length(acl) + length(CAST(body AS BLOB))), 0) FROM documents WHERE source_id = ?1),
			(SELECT coalesce(sum(length(CAST(text AS BLOB)) + coalesce(length(embedding), 0)), 0) FROM passages WHERE source_id = ?1)`,
		sourceID).Scan(&s.Documents, &s.Passages, &s.DocumentBytes, &s.PassageBytes)
	return s, err
}

// pruneDivisor: a query term found in at least 1/pruneDivisor of the
// passages is dropped (keeping the rarest term). Above half, FTS5's BM25
// gives such a term almost no weight anyway; between an eighth and a half
// its weight is small next to rarer words. On the shared synthetic
// benchmark at 100k passages, dropping from an eighth (rather than half)
// left keyword nDCG@10 at 0.898 against 0.900 and cut keyword p95 from 150
// to 49 ms and hybrid p95 from 246 to 71 ms.
const pruneDivisor = 8

// pruneFloor is how many passages a file holds before common terms are
// dropped. Scoring every passage of 20,000 took 20 ms (docs/sqlite-tier.md),
// so of 1,000, about one.
const pruneFloor = 1000

// filters renders the query's source, date and author filters as SQL on
// passages p, appending their values to args.
func filters(q search.Query, args []any) (string, []any) {
	var b strings.Builder
	if len(q.SourceIDs) > 0 {
		b.WriteString(" AND p.source_id IN (SELECT value FROM json_each(?))")
		args = append(args, list(q.SourceIDs))
	}
	if !q.Filtered() {
		return b.String(), args
	}
	b.WriteString(" AND EXISTS (SELECT 1 FROM documents d WHERE d.id = p.document_id")
	if q.UpdatedAfter != 0 {
		b.WriteString(" AND d.updated_at >= ? AND d.updated_at <> 0")
		args = append(args, q.UpdatedAfter)
	}
	if q.UpdatedBefore != 0 {
		b.WriteString(" AND d.updated_at < ? AND d.updated_at <> 0")
		args = append(args, q.UpdatedBefore)
	}
	if len(q.Authors) > 0 {
		b.WriteString(" AND d.author IN (SELECT value FROM json_each(?))")
		args = append(args, list(q.Authors))
	}
	b.WriteString(")")
	return b.String(), args
}
