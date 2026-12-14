package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/pgvector/pgvector-go"

	"github.com/dholliday3/quarry/model"
)

// DocState is what change detection needs about a stored document.
type DocState struct {
	ContentHash string
	ACL         []string
}

// DocStates returns the stored hash and ACL of the given documents.
func (s *Store) DocStates(ctx context.Context, ids []string) (map[string]DocState, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id, content_hash, acl FROM documents WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]DocState{}
	for rows.Next() {
		var id string
		var st DocState
		if err := rows.Scan(&id, &st.ContentHash, &st.ACL); err != nil {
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
	return s.Tx(ctx, func(tx pgx.Tx) error {
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		batch := &pgx.Batch{}
		ids := make([]string, len(docs))
		var rows [][]any
		for i, w := range docs {
			d := w.Doc
			ids[i] = d.ID
			batch.Queue(`
				INSERT INTO documents (id, tenant_id, source_id, external_id, title, url, author, updated_at, content_hash, acl, body, indexed_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now())
				ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title, url = EXCLUDED.url, author = EXCLUDED.author,
					updated_at = EXCLUDED.updated_at, content_hash = EXCLUDED.content_hash, acl = EXCLUDED.acl,
					body = EXCLUDED.body, indexed_at = now()`,
				d.ID, d.TenantID, d.SourceID, d.ExternalID, d.Title, d.URL, d.Author, d.UpdatedAt, d.ContentHash, d.ACL, d.Body)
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
		for _, w := range docs {
			if err := s.enqueue(ctx, tx, w.Doc.TenantID, w.Doc.ID); err != nil {
				return err
			}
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
		if _, err := tx.Exec(ctx, `UPDATE passages SET acl = $2 WHERE document_id = $1 AND tenant_id = $3`, docID, acl, tenantID); err != nil {
			return err
		}
		return s.enqueue(ctx, tx, tenantID, docID)
	})
}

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
		n, err = s.deleteReturning(ctx, tx, `DELETE FROM documents WHERE tenant_id = $1 AND id = ANY($2) RETURNING id`, tenantID, ids)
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
		n, err = s.deleteReturning(ctx, tx, `
			DELETE FROM documents WHERE tenant_id = $1 AND source_id = $2
			  AND external_id COLLATE "C" >= $3 AND ($4 = '' OR external_id COLLATE "C" < $4)
			  AND NOT (external_id = ANY($5)) RETURNING id`, tenantID, sourceID, from, to, keep)
		return err
	})
	return n, err
}

func (s *Store) deleteReturning(ctx context.Context, tx pgx.Tx, sql string, args ...any) (int64, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	tenantID := args[0].(string)
	for _, id := range ids {
		if err := s.enqueue(ctx, tx, tenantID, id); err != nil {
			return 0, err
		}
	}
	return int64(len(ids)), nil
}

func (s *Store) enqueue(ctx context.Context, tx pgx.Tx, tenantID, docID string) error {
	if !s.Outbox {
		return nil
	}
	_, err := tx.Exec(ctx, `INSERT INTO outbox (tenant_id, document_id) VALUES ($1, $2)`, tenantID, docID)
	return err
}

// Documents loads documents by id, in no particular order. Body is
// included only when withBody is set.
func (s *Store) Documents(ctx context.Context, tenantID string, ids []string, withBody bool) (map[string]model.Document, error) {
	body := "''"
	if withBody {
		body = "body"
	}
	rows, err := s.Pool.Query(ctx, `SELECT id, source_id, external_id, title, url, author, updated_at, acl, `+body+`
		FROM documents WHERE tenant_id = $1 AND id = ANY($2)`, tenantID, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]model.Document{}
	for rows.Next() {
		d := model.Document{TenantID: tenantID}
		if err := rows.Scan(&d.ID, &d.SourceID, &d.ExternalID, &d.Title, &d.URL, &d.Author, &d.UpdatedAt, &d.ACL, &d.Body); err != nil {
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

// IndexPassage is a passage with everything a search index stores.
type IndexPassage struct {
	ID         int64
	TenantID   string
	DocumentID string
	SourceID   string
	Title      string
	Text       string
	ACL        []string
	Model      string
	Embedding  []float32
	UpdatedAt  int64
	Author     string
}

// PassagesOf loads the full passages of documents, for copying into an
// external search index.
func (s *Store) PassagesOf(ctx context.Context, docIDs []string) ([]IndexPassage, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id, tenant_id, document_id, source_id, title, text, acl, model, embedding, updated_at, author
		FROM passages WHERE document_id = ANY($1) ORDER BY document_id, ordinal`, docIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []IndexPassage
	for rows.Next() {
		var p IndexPassage
		var v *pgvector.Vector
		if err := rows.Scan(&p.ID, &p.TenantID, &p.DocumentID, &p.SourceID, &p.Title, &p.Text, &p.ACL, &p.Model, &v, &p.UpdatedAt, &p.Author); err != nil {
			return nil, err
		}
		if v != nil {
			p.Embedding = v.Slice()
		}
		out = append(out, p)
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
