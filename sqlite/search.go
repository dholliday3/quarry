package sqlite

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"unicode"

	"github.com/dholliday3/quarry/search"
)

// Name describes the index, as search.Index asks.
func (db *DB) Name() string { return "sqlite (fts5 bm25 + exact vectors)" }

// Search finds passages the caller may see: FTS5 BM25 for keywords, an exact
// pass over the in-memory embeddings for vectors, fused by reciprocal rank
// fusion, as the Postgres index does.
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
		out = search.Fuse(kw, vec)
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
	sources := ""
	if len(q.SourceIDs) > 0 {
		sources = "AND p.source_id IN (SELECT value FROM json_each(?))"
		args = append(args, list(q.SourceIDs))
	}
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
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return better(out[i], out[j]) })
	if len(out) > n {
		out = out[:n]
	}
	return out, nil
}

// TitleWeight is how much a match in the title counts against one in the
// text, as the Postgres BM25 index boosts titles.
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
	match := matchQuery(q.Text)
	if match == "" {
		return nil, nil
	}
	weight := fmt.Sprint(TitleWeight)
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
	sources := ""
	if len(q.SourceIDs) > 0 {
		sources = "AND p.source_id IN (SELECT value FROM json_each(?))"
		args = append(args, list(q.SourceIDs))
	}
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
	sources := ""
	if len(q.SourceIDs) > 0 {
		sources = "AND p.source_id IN (SELECT value FROM json_each(?))"
		args = append(args, list(q.SourceIDs))
	}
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

// matchQuery turns free text into an FTS5 query that matches any of its
// words, as BM25 search usually does. Each word is quoted, so FTS5 syntax
// in the text (AND, NEAR, column filters, *) is read as words.
func matchQuery(text string) string {
	// Combining marks stay inside words, so decomposed text ("re\u0301sume\u0301",
	// common from macOS and PDFs) is one word, as FTS5's tokenizer sees it.
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !unicode.IsMark(r)
	})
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
	return strings.Join(terms, " OR ")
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
