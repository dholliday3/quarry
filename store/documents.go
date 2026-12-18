package store

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/pgvector/pgvector-go"

	"github.com/dholliday3/quarry/model"
)

// DocState is what change detection needs about a stored document.
type DocState struct {
	ContentHash string
	ACL         []string
	// VersionHash is the stored Document.VersionHash. Matches does not
	// compare it.
	VersionHash string
}

// Matches reports whether two states have the same hash and the same ACL
// tokens, in any order.
func (s DocState) Matches(o DocState) bool {
	if s.ContentHash != o.ContentHash || len(s.ACL) != len(o.ACL) {
		return false
	}
	a, b := slices.Clone(s.ACL), slices.Clone(o.ACL)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

// DocStates returns the stored hash and ACL of the given documents.
func (s *Store) DocStates(ctx context.Context, ids []string) (map[string]DocState, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id, content_hash, acl, version_hash FROM documents WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]DocState{}
	for rows.Next() {
		var id string
		var st DocState
		if err := rows.Scan(&id, &st.ContentHash, &st.ACL, &st.VersionHash); err != nil {
			return nil, err
		}
		out[id] = st
	}
	return out, rows.Err()
}

// DocumentWrite is one document and its passages.
type DocumentWrite struct {
	Doc      model.Document
	Passages []model.Passage
	// Expect, when set, makes the write conditional: the document is
	// written only if it is still stored with this hash and ACL, and is
	// otherwise left as it is. A rewrite that does not come from the source
	// (the upgrade's re-embedding) uses it, so a sync's delete or permission
	// change that lands while it embeds always wins.
	Expect *DocState
}

// Expected keeps the writes whose Expect still holds, given the stored
// state of those that have one (see ExpectedIDs); a document that is gone
// fails its Expect. Backends call it inside the write's transaction.
func Expected(docs []DocumentWrite, stored map[string]DocState) []DocumentWrite {
	kept := docs[:0:0]
	for _, w := range docs {
		if w.Expect != nil {
			if st, ok := stored[w.Doc.ID]; !ok || !st.Matches(*w.Expect) {
				continue
			}
		}
		kept = append(kept, w)
	}
	return kept
}

// ExpectedIDs lists the documents whose writes are conditional.
func ExpectedIDs(docs []DocumentWrite) []string {
	var ids []string
	for _, w := range docs {
		if w.Expect != nil {
			ids = append(ids, w.Doc.ID)
		}
	}
	return ids
}

// PutDocument writes a document and replaces its passages.
func (s *Store) PutDocument(ctx context.Context, f Fence, d model.Document, passages []model.Passage, embedModel string) error {
	return s.PutDocuments(ctx, f, []DocumentWrite{{Doc: d, Passages: passages}}, embedModel)
}

// PutDocuments writes several documents in one transaction, which is much
// faster than one each when search indexes live in Postgres.
func (s *Store) PutDocuments(ctx context.Context, f Fence, docs []DocumentWrite, embedModel string) error {
	if len(docs) == 0 {
		return nil
	}
	// Every writer locks documents in id order (see lockOrder), so two
	// transactions over the same documents wait for each other instead of
	// deadlocking.
	docs = slices.SortedFunc(slices.Values(docs), func(a, b DocumentWrite) int { return strings.Compare(a.Doc.ID, b.Doc.ID) })
	return s.Tx(ctx, func(tx pgx.Tx) error {
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		if ids := ExpectedIDs(docs); len(ids) > 0 {
			// Lock the rows so a sync's write, delete or permission change
			// waits for this one, or this one sees it.
			rows, err := tx.Query(ctx, `SELECT id, content_hash, acl, version_hash FROM documents WHERE id = ANY($1) ORDER BY `+lockOrder+` FOR UPDATE`, ids)
			if err != nil {
				return err
			}
			stored := map[string]DocState{}
			for rows.Next() {
				var id string
				var st DocState
				if err := rows.Scan(&id, &st.ContentHash, &st.ACL, &st.VersionHash); err != nil {
					rows.Close()
					return err
				}
				stored[id] = st
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
			if docs = Expected(docs, stored); len(docs) == 0 {
				return nil
			}
		}
		batch := &pgx.Batch{}
		ids := make([]string, len(docs))
		var rows [][]any
		for i, w := range docs {
			d := w.Doc
			ids[i] = d.ID
			batch.Queue(`
				INSERT INTO documents (id, tenant_id, source_id, external_id, title, url, author, updated_at, content_hash, acl, body, indexed_at, version_hash)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now(), $12)
				ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title, url = EXCLUDED.url, author = EXCLUDED.author,
					updated_at = EXCLUDED.updated_at, content_hash = EXCLUDED.content_hash, acl = EXCLUDED.acl,
					body = EXCLUDED.body, indexed_at = now(), version_hash = EXCLUDED.version_hash`,
				d.ID, d.TenantID, d.SourceID, d.ExternalID, d.Title, d.URL, d.Author, d.UpdatedAt, d.ContentHash, d.ACL, d.Body, d.VersionHash)
			for j, p := range w.Passages {
				var emb any
				dims := 0
				if len(p.Embedding) > 0 {
					emb = pgvector.NewVector(p.Embedding)
					dims = len(p.Embedding)
				}
				rows = append(rows, []any{d.TenantID, d.ID, d.SourceID, j, d.Title, p.Text, d.ACL, embedModel, dims, emb, d.UpdatedAt, d.Author})
			}
		}
		batch.Queue(`DELETE FROM passages WHERE document_id = ANY($1)`, ids)
		if err := tx.SendBatch(ctx, batch).Close(); err != nil {
			return err
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"passages"},
			[]string{"tenant_id", "document_id", "source_id", "ordinal", "title", "text", "acl", "model", "dims", "embedding", "updated_at", "author"},
			pgx.CopyFromRows(rows)); err != nil {
			return fmt.Errorf("write passages: %w", err)
		}
		return nil
	})
}

// SetACL changes who can see a document, leaving its text alone.
func (s *Store) SetACL(ctx context.Context, f Fence, tenantID, docID string, acl []string) error {
	return s.Tx(ctx, func(tx pgx.Tx) error {
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE documents SET acl = $2 WHERE id = $1 AND tenant_id = $3`, docID, acl, tenantID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		_, err = tx.Exec(ctx, `UPDATE passages SET acl = $2 WHERE document_id = $1 AND tenant_id = $3`, docID, acl, tenantID)
		return err
	})
}

// SetACLs changes who can see several documents in one transaction,
// skipping documents that no longer exist.
func (s *Store) SetACLs(ctx context.Context, f Fence, tenantID string, acls map[string][]string) (int, error) {
	if len(acls) == 0 {
		return 0, nil
	}
	ids := slices.Sorted(maps.Keys(acls)) // one lock order for every writer
	n := 0
	err := s.Tx(ctx, func(tx pgx.Tx) error {
		n = 0
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		for _, id := range ids {
			tag, err := tx.Exec(ctx, `UPDATE documents SET acl = $2 WHERE id = $1 AND tenant_id = $3`, id, acls[id], tenantID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				continue
			}
			n++
			if _, err := tx.Exec(ctx, `UPDATE passages SET acl = $2 WHERE document_id = $1 AND tenant_id = $3`, id, acls[id], tenantID); err != nil {
				return err
			}
		}
		return nil
	})
	return n, err
}

// lockOrder is the order every write locks documents in: byte order of
// their ids, as Go sorts them. Writers that lock the same rows in different
// orders deadlock, and Postgres then aborts one of them.
const lockOrder = `id COLLATE "C"`

// DeleteDocuments removes documents of a source by their ids at the source.
func (s *Store) DeleteDocuments(ctx context.Context, f Fence, tenantID, sourceID string, externalIDs []string) (int64, error) {
	ids := make([]string, len(externalIDs))
	for i, e := range externalIDs {
		ids[i] = model.DocumentID(sourceID, e)
	}
	var n int64
	err := s.Tx(ctx, func(tx pgx.Tx) error {
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		var err error
		n, err = deleteLocked(ctx, tx, `tenant_id = $1 AND id = ANY($2)`, tenantID, ids)
		return err
	})
	return n, err
}

// Retain deletes the source's documents in [from, to) whose external ids are
// not in keep. An empty to means no upper bound.
func (s *Store) Retain(ctx context.Context, f Fence, tenantID, sourceID string, keep []string, from, to string) (int64, error) {
	if keep == nil {
		keep = []string{}
	}
	var n int64
	err := s.Tx(ctx, func(tx pgx.Tx) error {
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		var err error
		n, err = deleteLocked(ctx, tx, `tenant_id = $1 AND source_id = $2
			  AND external_id COLLATE "C" >= $3 AND ($4 = '' OR external_id COLLATE "C" < $4)
			  AND NOT (external_id = ANY($5))`, tenantID, sourceID, from, to, keep)
		return err
	})
	return n, err
}

// deleteLocked deletes the documents that match where, locking them first
// in lockOrder rather than in whatever order the scan finds them. A delete
// cascades to the document's passages.
func deleteLocked(ctx context.Context, tx pgx.Tx, where string, args ...any) (int64, error) {
	return deleted(ctx, tx, `WITH doomed AS (SELECT id FROM documents WHERE `+where+` ORDER BY `+lockOrder+` FOR UPDATE)
		DELETE FROM documents WHERE id = ANY(ARRAY(SELECT id FROM doomed))`, args...)
}

// deleted runs a DELETE and reports how many rows it removed.
func deleted(ctx context.Context, tx pgx.Tx, sql string, args ...any) (int64, error) {
	tag, err := tx.Exec(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// Documents loads documents by id, in no particular order, with their
// content hashes. Body is included only when withBody is set.
func (s *Store) Documents(ctx context.Context, tenantID string, ids []string, withBody bool) (map[string]model.Document, error) {
	body := "''"
	if withBody {
		body = "body"
	}
	rows, err := s.Pool.Query(ctx, `SELECT id, source_id, external_id, title, url, author, updated_at, acl, content_hash, version_hash, `+body+`
		FROM documents WHERE tenant_id = $1 AND id = ANY($2)`, tenantID, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]model.Document{}
	for rows.Next() {
		d := model.Document{TenantID: tenantID}
		if err := rows.Scan(&d.ID, &d.SourceID, &d.ExternalID, &d.Title, &d.URL, &d.Author, &d.UpdatedAt, &d.ACL, &d.ContentHash, &d.VersionHash, &d.Body); err != nil {
			return nil, err
		}
		out[d.ID] = d
	}
	return out, rows.Err()
}

// PassageTexts loads passage texts by id.
func (s *Store) PassageTexts(ctx context.Context, ids []int64) (map[int64]model.Passage, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id, document_id, ordinal, text FROM passages WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]model.Passage{}
	for rows.Next() {
		var p model.Passage
		if err := rows.Scan(&p.ID, &p.DocumentID, &p.Ordinal, &p.Text); err != nil {
			return nil, err
		}
		out[p.ID] = p
	}
	return out, rows.Err()
}

// ExternalIDs lists a source's documents by their ids at the source.
func (s *Store) ExternalIDs(ctx context.Context, sourceID string) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT external_id FROM documents WHERE source_id = $1 ORDER BY external_id COLLATE "C"`, sourceID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
