// Package postgres searches the passages table in place: BM25 keyword
// search through ParadeDB's pg_search extension when it is installed
// (Postgres full-text ranking otherwise) and vector search through
// pgvector's HNSW index, fused by reciprocal rank fusion.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgvector/pgvector-go"

	"github.com/dholliday3/quarry/internal/spaceless"
	"github.com/dholliday3/quarry/search"
)

const setupLock = 0x5175617272790002

type Index struct {
	pool *pgxpool.Pool
	// BM25 is true when pg_search is installed and used.
	BM25 bool
	// iterative is true when pgvector can keep scanning past filtered rows.
	iterative bool
	// halfvec is true when pgvector (0.7+) can index long embeddings at
	// half precision; without it they are searched exactly.
	halfvec bool
	// EfSearch is pgvector's HNSW candidate list size.
	EfSearch int

	mu   sync.Mutex
	dims map[int]bool
}

// Open prepares the indexes. With requireBM25, a server without pg_search
// is an error rather than a fallback.
func Open(ctx context.Context, pool *pgxpool.Pool, requireBM25 bool) (*Index, error) {
	ix := &Index{pool: pool, EfSearch: 200, dims: map[int]bool{}}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, setupLock); err != nil {
			return err
		}
		var available bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pg_search')`).Scan(&available); err != nil {
			return err
		}
		if available {
			if _, err := tx.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_search`); err != nil {
				return fmt.Errorf("pg_search: %w", err)
			}
			// An index from before date and author filters, or before text
			// written without spaces (grams), is rebuilt once.
			var def string
			err := tx.QueryRow(ctx, `SELECT indexdef FROM pg_indexes WHERE schemaname = current_schema() AND indexname = 'passages_bm25'`).Scan(&def)
			if err == nil && !strings.Contains(def, "grams") {
				if _, err := tx.Exec(ctx, `DROP INDEX passages_bm25`); err != nil {
					return fmt.Errorf("bm25 index: %w", err)
				}
			} else if err != nil && err != pgx.ErrNoRows {
				return err
			}
			if err := createIndex(ctx, tx, "passages_bm25", `CREATE INDEX passages_bm25 ON passages USING bm25 (
				id,
				(text::pdb.simple('stemmer=english')),
				(grams::pdb.whitespace),
				(tenant_id::pdb.literal),
				(source_id::pdb.literal),
				(acl::pdb.literal),
				(author::pdb.literal),
				updated_at)`); err != nil {
				return fmt.Errorf("bm25 index: %w", err)
			}
			// The full-text index of a server that had no pg_search is no
			// longer read, but every write would still maintain it.
			if _, err := tx.Exec(ctx, `DROP INDEX IF EXISTS passages_fts, passages_grams`); err != nil {
				return err
			}
			ix.BM25 = true
		} else if requireBM25 {
			return fmt.Errorf("pg_search is not installed on this Postgres; use the paradedb/paradedb image or set QUARRY_SEARCH_REQUIRE_BM25=false")
		} else {
			if err := createIndex(ctx, tx, "passages_fts", `CREATE INDEX passages_fts ON passages
				USING gin (to_tsvector('english', title || ' ' || text))`); err != nil {
				return err
			}
			// Text written without spaces is indexed by its grams, as they
			// are: the parser would drop them under some locales.
			if err := createIndex(ctx, tx, "passages_grams", `CREATE INDEX passages_grams ON passages
				USING gin (`+gramsVector+`) WHERE grams <> ''`); err != nil {
				return err
			}
			// Likewise a BM25 index left from a server with pg_search. Without
			// the extension it may not drop; that is no reason to stop, so it
			// is tried apart from the rest of the setup.
			if err := pgx.BeginFunc(ctx, tx, func(sp pgx.Tx) error {
				_, err := sp.Exec(ctx, `DROP INDEX IF EXISTS passages_bm25`)
				return err
			}); err != nil && ctx.Err() != nil {
				return err
			}
		}
		// Lets the planner see how few passages a narrow permission set
		// covers and search those exactly: a filtered HNSW walk loses
		// results when few passages pass the filter.
		if err := createIndex(ctx, tx, "passages_acl", `CREATE INDEX passages_acl ON passages USING gin (acl)`); err != nil {
			return err
		}
		var version string
		if err := tx.QueryRow(ctx, `SELECT extversion FROM pg_extension WHERE extname = 'vector'`).Scan(&version); err != nil {
			return err
		}
		ix.iterative = versionAtLeast(version, 0, 8)
		ix.halfvec = versionAtLeast(version, 0, 7)
		// The vector indexes are named by size, so their names say which
		// sizes are indexed without reading the passages table. A size not
		// listed is indexed by EnsureDims before its first write.
		rows, err := tx.Query(ctx, `SELECT indexname FROM pg_indexes
			WHERE schemaname = current_schema() AND tablename = 'passages' AND indexname LIKE 'passages\_hnsw\_%'`)
		if err != nil {
			return err
		}
		names, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		for _, name := range names {
			if d, err := strconv.Atoi(strings.TrimPrefix(name, "passages_hnsw_")); err == nil && d > 0 {
				ix.dims[d] = true
			}
		}
		if len(names) > 0 {
			return nil
		}
		// No vector index but vectors stored, as in a database restored
		// without its indexes: every vector search would be an exact scan
		// of the table. Index the sizes stored, which takes reading them.
		var stored bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM passages WHERE dims > 0)`).Scan(&stored); err != nil || !stored {
			return err
		}
		rows, err = tx.Query(ctx, `SELECT DISTINCT dims FROM passages WHERE dims > 0`)
		if err != nil {
			return err
		}
		dims, err := pgx.CollectRows(rows, pgx.RowTo[int])
		if err != nil {
			return err
		}
		for _, d := range dims {
			if err := createVectorIndex(ctx, tx, d, ix.halfvec); err != nil {
				return err
			}
			ix.dims[d] = true
		}
		return nil
	})
	return ix, err
}

// createIndex runs create unless passages has the index. CREATE INDEX IF NOT
// EXISTS would lock the table against writes before it looked, so a start
// would wait for every write under way, and hold up those behind it.
func createIndex(ctx context.Context, tx pgx.Tx, name, create string) error {
	var there bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_indexes
		WHERE schemaname = current_schema() AND tablename = 'passages' AND indexname = $1)`, name).Scan(&there)
	if err != nil || there {
		return err
	}
	_, err = tx.Exec(ctx, create)
	return err
}

func versionAtLeast(v string, major, minor int) bool {
	var a, b int
	fmt.Sscanf(v, "%d.%d", &a, &b)
	return a > major || (a == major && b >= minor)
}

// pgvector's limits on what an HNSW index holds and how wide it searches.
const (
	maxVectorDims  = 2000
	maxHalfvecDims = 4000
	maxEfSearch    = 1000
)

// vectorType is the type embeddings of this size are indexed and compared
// as: halfvec when they are too long for a vector index. It must be the same
// in the index and the query, or Postgres will not use the index.
func vectorType(dims int, halfvec bool) string {
	if halfvec && dims > maxVectorDims && dims <= maxHalfvecDims {
		return "halfvec"
	}
	return "vector"
}

func createVectorIndex(ctx context.Context, tx pgx.Tx, dims int, halfvec bool) error {
	if dims > maxHalfvecDims || (dims > maxVectorDims && !halfvec) {
		return nil // searched exactly
	}
	return createIndex(ctx, tx, fmt.Sprintf("passages_hnsw_%d", dims), fmt.Sprintf(`CREATE INDEX passages_hnsw_%[1]d ON passages
		USING hnsw ((embedding::%[2]s(%[1]d)) %[2]s_cosine_ops) WHERE dims = %[1]d`, dims, vectorType(dims, halfvec)))
}

// EnsureDims creates the vector index for a new embedding size.
func (ix *Index) EnsureDims(ctx context.Context, dims int) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.dims[dims] || dims == 0 {
		return nil
	}
	err := pgx.BeginFunc(ctx, ix.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, setupLock); err != nil {
			return err
		}
		return createVectorIndex(ctx, tx, dims, ix.halfvec)
	})
	if err == nil {
		ix.dims[dims] = true
	}
	return err
}

func (ix *Index) Name() string {
	if ix.BM25 {
		return "postgres (pg_search bm25 + pgvector)"
	}
	return "postgres (full-text + pgvector)"
}

func (ix *Index) Search(ctx context.Context, q search.Query) ([]search.Hit, error) {
	if len(q.Tokens) == 0 || q.Limit <= 0 {
		return nil, nil
	}
	wantKW := q.Mode != search.Vector && strings.TrimSpace(q.Text) != ""
	wantVec := q.Mode != search.Keyword && len(q.Vector) > 0
	var kw, vec []search.Hit
	var kwErr, vecErr error
	if wantKW && wantVec {
		// The halves are independent queries; run them side by side on two
		// connections, so a hybrid search takes as long as its slower half.
		// A failing half cancels the other.
		hctx, cancel := context.WithCancel(ctx)
		defer cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			if vec, vecErr = ix.Vector(hctx, q); vecErr != nil {
				cancel()
			}
		}()
		if kw, kwErr = ix.Keyword(hctx, q); kwErr != nil {
			cancel()
		}
		<-done
		// Report the failure that started it, not the cancellation it caused.
		if kwErr != nil && vecErr != nil && ctx.Err() == nil && errors.Is(kwErr, context.Canceled) {
			kwErr = nil
		}
	} else if wantKW {
		kw, kwErr = ix.Keyword(ctx, q)
	} else if wantVec {
		vec, vecErr = ix.Vector(ctx, q)
	}
	if kwErr != nil {
		return nil, kwErr
	}
	if vecErr != nil {
		return nil, vecErr
	}
	switch q.Mode {
	case search.Keyword:
		return cut(kw, q.Limit), nil
	case search.Vector:
		return cut(vec, q.Limit), nil
	}
	return search.Combine(q, kw, vec), nil
}

func cut(hits []search.Hit, n int) []search.Hit {
	if len(hits) > n {
		return hits[:n]
	}
	return hits
}

// Keyword runs a search's keyword half (search.Halves).
func (ix *Index) Keyword(ctx context.Context, q search.Query) ([]search.Hit, error) {
	if len(q.Tokens) == 0 || q.Limit <= 0 || strings.TrimSpace(q.Text) == "" {
		return nil, nil
	}
	hits, err := ix.keyword(ctx, q, search.Candidates(q.Limit))
	if err != nil {
		return nil, fmt.Errorf("keyword search: %w", err)
	}
	return hits, nil
}

// Vector runs a search's vector half (search.Halves).
func (ix *Index) Vector(ctx context.Context, q search.Query) ([]search.Hit, error) {
	if len(q.Tokens) == 0 || q.Limit <= 0 || len(q.Vector) == 0 {
		return nil, nil
	}
	hits, err := ix.vector(ctx, q, search.Candidates(q.Limit))
	if err != nil {
		return nil, fmt.Errorf("vector search: %w", err)
	}
	return hits, nil
}

// filters renders the query's source, date and author filters as SQL
// that starts with AND, appending their values to args. bm25 uses
// pg_search's operators, so the filters run inside its index.
func filters(q search.Query, args []any, bm25 bool) (string, []any) {
	var b strings.Builder
	arg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	if len(q.SourceIDs) > 0 {
		if bm25 {
			fmt.Fprintf(&b, " AND source_id === %s::text[]", arg(q.SourceIDs))
		} else {
			fmt.Fprintf(&b, " AND source_id = ANY(%s::text[])", arg(q.SourceIDs))
		}
	}
	if len(q.Authors) > 0 {
		if bm25 {
			fmt.Fprintf(&b, " AND author === %s::text[]", arg(q.Authors))
		} else {
			fmt.Fprintf(&b, " AND author = ANY(%s::text[])", arg(q.Authors))
		}
	}
	if q.UpdatedAfter != 0 {
		fmt.Fprintf(&b, " AND updated_at >= %s::bigint AND updated_at <> 0", arg(q.UpdatedAfter))
	}
	if q.UpdatedBefore != 0 {
		fmt.Fprintf(&b, " AND updated_at < %s::bigint AND updated_at <> 0", arg(q.UpdatedBefore))
	}
	return b.String(), args
}

func (ix *Index) keyword(ctx context.Context, q search.Query, n int) ([]search.Hit, error) {
	grams, plain := gramTerms(q.Text)
	// The iphone of iPhoneの設定 is a word of other texts too.
	text := q.Text
	for _, g := range grams {
		if !spaceless.Has(g) {
			text += " " + g
		}
	}
	args := []any{text, q.TenantID, q.Tokens, n}
	filter, args := filters(q, args, ix.BM25)
	var sql string
	if ix.BM25 {
		match := "text ||| $1::text"
		if len(grams) > 0 {
			args = append(args, strings.Join(grams, " "))
			match += fmt.Sprintf(" OR grams ||| $%d::text", len(args))
		}
		if len(plain) > 0 {
			// Few passages have plain words in grams, which would make "API"
			// there look rarer, and count for more, than in text. So there it
			// only counts as found.
			args = append(args, strings.Join(plain, " "))
			match += fmt.Sprintf(" OR grams ||| $%d::text::pdb.const(0.01)", len(args))
		}
		// A document's first passage starts with its title, so text alone
		// finds titles; searching the title column too would count them twice.
		sql = `SELECT id, document_id, pdb.score(id) FROM passages
			WHERE (` + match + `) AND tenant_id === $2::text AND acl === $3::text[]` + filter + `
			ORDER BY pdb.score(id) DESC, id LIMIT $4`
	} else if len(grams)+len(plain) > 0 {
		// The two parts are matched in turn, so each uses its index.
		args = append(args, tsquery(append(grams, plain...)))
		where := " AND tenant_id = $2 AND acl && $3" + filter
		sql = fmt.Sprintf(`WITH q AS (SELECT replace(plainto_tsquery('english', $1)::text, '&', '|')::tsquery AS q)
			SELECT id, document_id, sum(score) FROM (
				SELECT id, document_id, ts_rank_cd(to_tsvector('english', title || ' ' || text), q.q)::float8 AS score
				FROM passages, q WHERE to_tsvector('english', title || ' ' || text) @@ q.q%[1]s
				UNION ALL
				SELECT id, document_id, ts_rank(%[2]s, $%[3]d::tsquery)::float8
				FROM passages WHERE grams <> '' AND %[2]s @@ $%[3]d::tsquery%[1]s) found
			GROUP BY id, document_id ORDER BY 3 DESC, id LIMIT $4`, where, gramsVector, len(args))
	} else {
		sql = `WITH q AS (SELECT replace(plainto_tsquery('english', $1)::text, '&', '|')::tsquery AS q)
			SELECT id, document_id, ts_rank_cd(to_tsvector('english', title || ' ' || text), q.q)
			FROM passages, q
			WHERE to_tsvector('english', title || ' ' || text) @@ q.q
			  AND tenant_id = $2 AND acl && $3` + filter + `
			ORDER BY 3 DESC, id LIMIT $4`
	}
	return collect(ix.pool.Query(ctx, sql, args...))
}

func (ix *Index) vector(ctx context.Context, q search.Query, n int) ([]search.Hit, error) {
	dims := len(q.Vector)
	var hits []search.Hit
	err := pgx.BeginFunc(ctx, ix.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`SET LOCAL hnsw.ef_search = %d`, min(max(ix.EfSearch, n), maxEfSearch))); err != nil {
			return err
		}
		if ix.iterative {
			if _, err := tx.Exec(ctx, `SET LOCAL hnsw.iterative_scan = relaxed_order`); err != nil {
				return err
			}
		}
		args := []any{pgvector.NewVector(q.Vector), q.Model, q.TenantID, q.Tokens, n, q.MinSimilarity}
		filter, args := filters(q, args, false)
		// A zero vector's distance is NaN, which Postgres takes to be equal to
		// itself and above every number, so it is dropped by name.
		sql := fmt.Sprintf(`SELECT id, document_id, 1 - distance FROM (
				SELECT id, document_id, embedding::%[2]s(%[1]d) <=> $1::vector::%[2]s(%[1]d) AS distance
				FROM passages
				WHERE dims = %[1]d AND model = $2 AND tenant_id = $3 AND acl && $4%[3]s
				ORDER BY embedding::%[2]s(%[1]d) <=> $1::vector::%[2]s(%[1]d) LIMIT $5
			) t WHERE distance <> 'NaN'::float8 AND 1 - distance >= $6::float8 ORDER BY distance, id`, dims, vectorType(dims, ix.halfvec), filter)
		var err error
		hits, err = collect(tx.Query(ctx, sql, args...))
		return err
	})
	for i := range hits {
		hits[i].Similarity, hits[i].Compared = hits[i].Score, true
	}
	return hits, err
}

// Similarities implements search.Comparer.
func (ix *Index) Similarities(ctx context.Context, q search.Query, ids []int64) (map[int64]float64, error) {
	rows, err := ix.pool.Query(ctx, `SELECT id, similarity FROM (
			SELECT id, 1 - (embedding <=> $1::vector) AS similarity FROM passages
			WHERE id = ANY($2) AND tenant_id = $3 AND dims = $4 AND model = $5) t
		WHERE similarity <> 'NaN'::float8`, pgvector.NewVector(q.Vector), ids, q.TenantID, len(q.Vector), q.Model)
	if err != nil {
		return nil, err
	}
	out := make(map[int64]float64, len(ids))
	var id int64
	var s float64
	_, err = pgx.ForEachRow(rows, []any{&id, &s}, func() error {
		out[id] = s
		return nil
	})
	return out, err
}

// gramsVector is what the full-text fallback indexes of passages.grams.
const gramsVector = `array_to_tsvector(string_to_array(grams, ' '))`

// gramTerms are the terms a query looks for in passages.grams, and its plain
// words, which may be there too, for texts like iPhoneの設定.
func gramTerms(query string) (grams, plain []string) {
	grams, rest := spaceless.Query(query)
	for w := range strings.FieldsFuncSeq(strings.ToLower(rest), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !unicode.IsMark(r) }) {
		if len(w) <= spaceless.MaxWord && !slices.Contains(plain, w) && !slices.Contains(grams, w) && len(plain) < maxGrams {
			plain = append(plain, w)
		}
	}
	return grams[:min(len(grams), maxGrams)], plain
}

// maxGrams keeps a pasted page one quick search.
const maxGrams = 256

// tsquery matches any of the terms, taken as they are.
func tsquery(terms []string) string {
	quoted := make([]string, len(terms))
	for i, t := range terms {
		quoted[i] = "'" + strings.NewReplacer(`'`, `''`, `\`, `\\`).Replace(t) + "'"
	}
	return strings.Join(quoted, " | ")
}

func collect(rows pgx.Rows, err error) ([]search.Hit, error) {
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (search.Hit, error) {
		var h search.Hit
		var score float64
		err := r.Scan(&h.PassageID, &h.DocumentID, &score)
		h.Score = score
		return h, err
	})
}
