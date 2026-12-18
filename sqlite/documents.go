package sqlite

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// DocStates returns the stored hash and ACL of the given documents.
func (db *DB) DocStates(ctx context.Context, ids []string) (map[string]store.DocState, error) {
	return docStates(ctx, db.r, ids)
}

func docStates(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, ids []string) (map[string]store.DocState, error) {
	rows, err := q.QueryContext(ctx, `SELECT id, content_hash, acl, version_hash FROM documents WHERE id IN (SELECT value FROM json_each(?))`, list(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]store.DocState{}
	for rows.Next() {
		var id, acl string
		var st store.DocState
		if err := rows.Scan(&id, &st.ContentHash, &acl, &st.VersionHash); err != nil {
			return nil, err
		}
		if st.ACL, err = parseACL(acl); err != nil {
			return nil, err
		}
		out[id] = st
	}
	return out, rows.Err()
}

func parseACL(s string) ([]string, error) {
	var acl []string
	if err := json.Unmarshal([]byte(s), &acl); err != nil {
		return nil, fmt.Errorf("stored acl: %w", err)
	}
	if acl == nil {
		acl = []string{}
	}
	return acl, nil
}

func writeACL(ctx context.Context, tx *sql.Tx, docID string, acl []string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM document_acl WHERE document_id = ?`, docID); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO document_acl (document_id, token) SELECT ?, value FROM json_each(?)`, docID, list(acl))
	return err
}

// PutDocument writes a document and replaces its passages. A document
// whose source keeps only an index (no full text here) is written with an
// empty Body.
func (db *DB) PutDocument(ctx context.Context, f store.Fence, d model.Document, passages []model.Passage, embedModel string) error {
	return db.PutDocuments(ctx, f, []store.DocumentWrite{{Doc: d, Passages: passages}}, embedModel)
}

// PutDocuments writes several documents in one transaction, as
// store.BatchWriter asks: one commit (and one fsync) for the whole batch.
func (db *DB) PutDocuments(ctx context.Context, f store.Fence, docs []store.DocumentWrite, embedModel string) error {
	if len(docs) == 0 {
		return nil
	}
	err := db.write(ctx, func(tx *sql.Tx, ch *change) error {
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		if ids := store.ExpectedIDs(docs); len(ids) > 0 {
			// This transaction holds the only write lock, so what it reads
			// stays true until it commits.
			stored, err := docStates(ctx, tx, ids)
			if err != nil {
				return err
			}
			if docs = store.Expected(docs, stored); len(docs) == 0 {
				return nil
			}
		}
		upsert, err := tx.PrepareContext(ctx, `
			INSERT INTO documents (id, tenant_id, source_id, external_id, title, url, author, updated_at, content_hash, acl, body, indexed_at, version_hash)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (id) DO UPDATE SET title = excluded.title, url = excluded.url, author = excluded.author,
				updated_at = excluded.updated_at, content_hash = excluded.content_hash, acl = excluded.acl,
				body = excluded.body, indexed_at = excluded.indexed_at, version_hash = excluded.version_hash`)
		if err != nil {
			return err
		}
		defer upsert.Close()
		ins, err := tx.PrepareContext(ctx, `INSERT INTO passages (tenant_id, document_id, source_id, ordinal, text, model, dims, embedding)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?) RETURNING id`)
		if err != nil {
			return err
		}
		defer ins.Close()
		fts, err := tx.PrepareContext(ctx, `INSERT INTO passages_fts (rowid, title, text) VALUES (?, ?, ?)`)
		if err != nil {
			return err
		}
		defer fts.Close()
		now := nowMS()
		for _, w := range docs {
			d := w.Doc
			if d.ACL == nil {
				d.ACL = []string{}
			}
			if _, err := upsert.ExecContext(ctx, d.ID, d.TenantID, d.SourceID, d.ExternalID, d.Title, d.URL, d.Author,
				d.UpdatedAt, d.ContentHash, list(d.ACL), d.Body, now, d.VersionHash); err != nil {
				return err
			}
			if err := writeACL(ctx, tx, d.ID, d.ACL); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM passages WHERE document_id = ?`, d.ID); err != nil {
				return err
			}
			put := putDoc{id: d.ID, tenant: d.TenantID, source: d.SourceID, model: embedModel, acl: d.ACL, updated: d.UpdatedAt, author: d.Author}
			for i, p := range w.Passages {
				var id int64
				if err := ins.QueryRowContext(ctx, d.TenantID, d.ID, d.SourceID, i, p.Text, embedModel, len(p.Embedding), encodeVector(p.Embedding)).Scan(&id); err != nil {
					return fmt.Errorf("write passage: %w", err)
				}
				if _, err := fts.ExecContext(ctx, id, d.Title, p.Text); err != nil {
					return fmt.Errorf("index passage: %w", err)
				}
				put.passages = append(put.passages, vecPassage{id: id, vec: p.Embedding})
			}
			ch.put = append(ch.put, put)
		}
		return nil
	})
	return dataError(err)
}

// SetACL changes who can see a document, leaving its text alone.
func (db *DB) SetACL(ctx context.Context, f store.Fence, tenantID, docID string, acl []string) error {
	if acl == nil {
		acl = []string{}
	}
	return db.write(ctx, func(tx *sql.Tx, ch *change) error {
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `UPDATE documents SET acl = ? WHERE id = ? AND tenant_id = ?`, list(acl), docID, tenantID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return store.ErrNotFound
		}
		if err := writeACL(ctx, tx, docID, acl); err != nil {
			return err
		}
		ch.setACL(docID, acl)
		return nil
	})
}

// SetACLs changes who can see several documents in one transaction,
// skipping documents that no longer exist.
func (db *DB) SetACLs(ctx context.Context, f store.Fence, tenantID string, acls map[string][]string) (int, error) {
	if len(acls) == 0 {
		return 0, nil
	}
	n := 0
	err := db.write(ctx, func(tx *sql.Tx, ch *change) error {
		n = 0
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		for _, id := range slices.Sorted(maps.Keys(acls)) {
			a := acls[id]
			if a == nil {
				a = []string{}
			}
			res, err := tx.ExecContext(ctx, `UPDATE documents SET acl = ? WHERE id = ? AND tenant_id = ?`, list(a), id, tenantID)
			if err != nil {
				return err
			}
			if k, _ := res.RowsAffected(); k == 0 {
				continue
			}
			n++
			if err := writeACL(ctx, tx, id, a); err != nil {
				return err
			}
			ch.setACL(id, a)
		}
		return nil
	})
	return n, err
}

// DeleteDocuments removes documents of a source by their ids at the source.
func (db *DB) DeleteDocuments(ctx context.Context, f store.Fence, tenantID, sourceID string, externalIDs []string) (int64, error) {
	ids := make([]string, len(externalIDs))
	for i, e := range externalIDs {
		ids[i] = model.DocumentID(sourceID, e)
	}
	return db.deleteDocs(ctx, f, `DELETE FROM documents WHERE tenant_id = ? AND id IN (SELECT value FROM json_each(?)) RETURNING id`, tenantID, list(ids))
}

// Retain deletes the source's documents in [from, to) whose external ids are
// not in keep. An empty to means no upper bound. External ids compare
// byte by byte.
func (db *DB) Retain(ctx context.Context, f store.Fence, tenantID, sourceID string, keep []string, from, to string) (int64, error) {
	return db.deleteDocs(ctx, f, `
		DELETE FROM documents WHERE tenant_id = ? AND source_id = ?
		  AND external_id >= ? AND (? = '' OR external_id < ?)
		  AND external_id NOT IN (SELECT value FROM json_each(?)) RETURNING id`,
		tenantID, sourceID, from, to, to, list(keep))
}

func (db *DB) deleteDocs(ctx context.Context, f store.Fence, query string, args ...any) (int64, error) {
	var n int64
	err := db.write(ctx, func(tx *sql.Tx, ch *change) error {
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			ch.remove(id)
			n++
		}
		return rows.Err()
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// Documents loads documents by id, in no particular order, with their
// content hashes. Body is included only when withBody is set.
func (db *DB) Documents(ctx context.Context, tenantID string, ids []string, withBody bool) (map[string]model.Document, error) {
	body := "''"
	if withBody {
		body = "d.body"
	}
	// Look up each id by primary key; the + keeps the planner from walking
	// the tenant's documents instead.
	rows, err := db.r.QueryContext(ctx, `SELECT d.id, d.source_id, d.external_id, d.title, d.url, d.author, d.updated_at, d.acl, d.content_hash, d.version_hash, `+body+`
		FROM documents d WHERE d.id IN (SELECT value FROM json_each(?)) AND +d.tenant_id = ?`, list(ids), tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]model.Document{}
	for rows.Next() {
		d := model.Document{TenantID: tenantID}
		var acl string
		if err := rows.Scan(&d.ID, &d.SourceID, &d.ExternalID, &d.Title, &d.URL, &d.Author, &d.UpdatedAt, &acl, &d.ContentHash, &d.VersionHash, &d.Body); err != nil {
			return nil, err
		}
		if d.ACL, err = parseACL(acl); err != nil {
			return nil, err
		}
		out[d.ID] = d
	}
	return out, rows.Err()
}

// PassageTexts loads passage texts by id.
func (db *DB) PassageTexts(ctx context.Context, ids []int64) (map[int64]model.Passage, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT id, document_id, ordinal, text FROM passages WHERE id IN (SELECT value FROM json_each(?))`, list(ids))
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
func (db *DB) ExternalIDs(ctx context.Context, sourceID string) ([]string, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT external_id FROM documents WHERE source_id = ? ORDER BY external_id`, sourceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// loadVectors fills the in-memory vectors from the file. It reads the
// documents' permissions first, then the passages in storage order (a
// document's passages were written together), decoding each blob straight
// into its space: no sort, and one copy of the vectors in memory.
func (db *DB) loadVectors(ctx context.Context) error {
	v := db.vec
	v.mu.Lock()
	defer v.mu.Unlock()
	docs, err := db.r.QueryContext(ctx, `SELECT id, source_id, acl, updated_at, author FROM documents`)
	if err != nil {
		return err
	}
	defer docs.Close()
	byID := map[string]*docEntry{}
	for docs.Next() {
		var id, source, acl, author string
		var updated int64
		if err := docs.Scan(&id, &source, &acl, &updated, &author); err != nil {
			return err
		}
		a, err := parseACL(acl)
		if err != nil {
			return err
		}
		byID[id] = &docEntry{id: id, source: source, acl: a, updated: updated, author: author}
	}
	if err := docs.Err(); err != nil {
		return err
	}
	sizes, err := db.r.QueryContext(ctx, `SELECT tenant_id, model, dims, count(*) FROM passages WHERE dims > 0 GROUP BY 1, 2, 3`)
	if err != nil {
		return err
	}
	for sizes.Next() {
		var tenant, mdl string
		var dims, n int
		if err := sizes.Scan(&tenant, &mdl, &dims, &n); err != nil {
			sizes.Close()
			return err
		}
		v.space(spaceKey{tenant, mdl, dims}).reserve(n)
	}
	sizes.Close()
	if err := sizes.Err(); err != nil {
		return err
	}
	rows, err := db.r.QueryContext(ctx, `SELECT id, tenant_id, document_id, model, dims, embedding FROM passages WHERE dims > 0`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var buf []float32
	for rows.Next() {
		var id int64
		var tenant, docID, mdl string
		var dims int
		var emb sql.RawBytes // valid until the next row: decoded right away
		if err := rows.Scan(&id, &tenant, &docID, &mdl, &dims, &emb); err != nil {
			return err
		}
		if len(emb) != 4*dims {
			return fmt.Errorf("passage %d: embedding has %d bytes for %d dimensions", id, len(emb), dims)
		}
		d, ok := byID[docID]
		if !ok {
			continue // its document is gone; the foreign key forbids this
		}
		v.docs[docID] = d
		sp := v.space(spaceKey{tenant, mdl, dims})
		if cap(buf) < dims {
			buf = make([]float32, dims)
		}
		vec := buf[:dims]
		for i := range vec {
			vec[i] = math.Float32frombits(binary.LittleEndian.Uint32(emb[4*i:]))
		}
		d.where = append(d.where, slot{sp, sp.add(id, d, vec)})
	}
	return rows.Err()
}
