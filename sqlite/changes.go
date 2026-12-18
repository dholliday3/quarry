package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// LookupURIs finds, for each uri, the tenant's documents whose url is that
// uri, ordered by id, then the document whose id it is; see store.Backend.
func (db *DB) LookupURIs(ctx context.Context, tenantID string, uris []string) (map[string][]model.Document, error) {
	rows, err := db.r.QueryContext(ctx, `
		SELECT u.value, 0, d.id, d.source_id, d.url, d.updated_at, d.content_hash, d.version_hash, d.acl
		FROM json_each(?2) u JOIN documents d ON d.tenant_id = ?1 AND d.url = u.value AND d.url <> ''
		UNION ALL
		SELECT u.value, 1, d.id, d.source_id, d.url, d.updated_at, d.content_hash, d.version_hash, d.acl
		FROM json_each(?2) u JOIN documents d ON d.id = u.value AND +d.tenant_id = ?1
		ORDER BY 1, 2, 3`, tenantID, list(uris))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]model.Document{}
	for rows.Next() {
		var uri, acl string
		var rank int
		d := model.Document{TenantID: tenantID}
		if err := rows.Scan(&uri, &rank, &d.ID, &d.SourceID, &d.URL, &d.UpdatedAt, &d.ContentHash, &d.VersionHash, &acl); err != nil {
			return nil, err
		}
		if d.ACL, err = parseACL(acl); err != nil {
			return nil, err
		}
		if !slices.ContainsFunc(out[uri], func(o model.Document) bool { return o.ID == d.ID }) {
			out[uri] = append(out[uri], d)
		}
	}
	return out, rows.Err()
}

// Changes reads the change log; see store.Backend. One connection writes,
// so entries commit in seq order and seq alone is the cursor.
func (db *DB) Changes(ctx context.Context, tenantID string, after store.ChangeCursor, limit int, sources []string) (store.ChangePage, error) {
	if limit < 1 {
		return store.ChangePage{}, fmt.Errorf("changes: limit %d", limit)
	}
	// The last entry written when the read begins: every entry up to it is
	// committed, so a later read sees them all. Read first, so the entries
	// it vouches for are visible to the read that follows.
	var horizon int64
	if err := db.r.QueryRowContext(ctx, `SELECT coalesce(max(seq), 0) FROM document_changes`).Scan(&horizon); err != nil {
		return store.ChangePage{}, err
	}
	// Entries in log order, each answered from its document now.
	rows, err := db.r.QueryContext(ctx, `
		WITH page AS (
			SELECT seq, source_id, document_id, uri, changed_at
			FROM document_changes
			WHERE tenant_id = ?1 AND seq > ?2 AND seq <= ?3
			  AND (json_array_length(?4) = 0 OR source_id IN (SELECT value FROM json_each(?4)))
			ORDER BY seq LIMIT ?5
		)
		SELECT p.seq, p.source_id, p.document_id, p.uri,
			d.id IS NULL OR coalesce(nullif(d.url, ''), d.id) <> p.uri,
			coalesce(d.version_hash, ''), coalesce(d.acl, '[]'),
			coalesce((SELECT max(c.changed_at) FROM document_changes c
				WHERE c.document_id = p.document_id AND c.uri = p.uri), p.changed_at)
		FROM page p LEFT JOIN documents d ON d.id = p.document_id AND d.tenant_id = ?1
		ORDER BY p.seq`, tenantID, after.Seq, horizon, list(sources), limit+1)
	if err != nil {
		return store.ChangePage{}, err
	}
	defer rows.Close()
	var out []store.Change
	var cursors []store.ChangeCursor
	for rows.Next() {
		var c store.Change
		var seq int64
		var acl string
		if err := rows.Scan(&seq, &c.SourceID, &c.DocumentID, &c.URI, &c.Removed, &c.VersionHash, &acl, &c.At); err != nil {
			return store.ChangePage{}, err
		}
		if c.Removed {
			c.VersionHash = ""
		} else if c.ACL, err = parseACL(acl); err != nil {
			return store.ChangePage{}, err
		}
		out = append(out, c)
		cursors = append(cursors, store.ChangeCursor{Seq: seq})
	}
	if err := rows.Err(); err != nil {
		return store.ChangePage{}, err
	}
	// Entries up to horizon are all committed: the next read starts past
	// them, skipped ones included.
	return store.PageOf(out, cursors, limit, after, store.ChangeCursor{Seq: horizon}), nil
}

// PruneChanges deletes change log entries recorded before the time, a
// chunk per transaction.
func (db *DB) PruneChanges(ctx context.Context, before time.Time) (int64, error) {
	var total int64
	err := db.inChunks(ctx, func(tx *sql.Tx, _ *change) (int, error) {
		res, err := tx.ExecContext(ctx, `DELETE FROM document_changes WHERE seq IN (
			SELECT seq FROM document_changes WHERE changed_at < ? LIMIT ?)`, before.Unix(), deleteChunk)
		if err != nil {
			return 0, err
		}
		n, err := res.RowsAffected()
		total += n
		return int(n), err
	})
	return total, err
}
