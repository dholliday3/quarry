package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dholliday3/quarry/model"
)

// Change is one entry of the change log: a document written, its ACL
// changed, or the document removed. Triggers on documents write the log,
// so every write path is in it, cascades included.
type Change struct {
	SourceID   string
	DocumentID string
	// URI is the document's url, or its id when it has none.
	URI string
	// ContentHash and ACL are the document's after the change; for a
	// removal, what it had before.
	ContentHash string
	ACL         []string
	Removed     bool
	// At is when Quarry recorded the change, in Unix seconds.
	At int64
}

// Version is the change's model.Version.
func (c Change) Version() string { return model.Version(c.ContentHash, c.ACL) }

// ChangeCursor is a place in the change log. The zero cursor is before
// the oldest change kept.
//
// On Postgres, entries are read in the order of the transaction that wrote
// them (TX), then of their sequence number (Seq), and only once every
// transaction that could still add an entry before them has ended: a
// sequence number is taken when a row is written, not when its transaction
// commits, so reading by Seq alone could step past an entry that commits
// later under a lower number. SQLite has one writer, so entries commit in
// Seq order and TX is always 0.
type ChangeCursor struct {
	TX, Seq int64
}

// less orders cursors.
func (c ChangeCursor) less(o ChangeCursor) bool {
	return c.TX < o.TX || (c.TX == o.TX && c.Seq < o.Seq)
}

// Max is the later of two cursors.
func (c ChangeCursor) Max(o ChangeCursor) ChangeCursor {
	if c.less(o) {
		return o
	}
	return c
}

// String encodes the cursor for clients, who treat it as opaque.
func (c ChangeCursor) String() string {
	return "c1." + strconv.FormatInt(c.TX, 10) + "." + strconv.FormatInt(c.Seq, 10)
}

// ErrBadCursor is returned for a cursor String did not make.
var ErrBadCursor = errors.New("malformed change cursor")

// ParseChangeCursor reads a cursor String made. An empty string is the
// zero cursor.
func ParseChangeCursor(s string) (ChangeCursor, error) {
	if s == "" {
		return ChangeCursor{}, nil
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 || parts[0] != "c1" {
		return ChangeCursor{}, ErrBadCursor
	}
	tx, err1 := strconv.ParseInt(parts[1], 10, 64)
	seq, err2 := strconv.ParseInt(parts[2], 10, 64)
	if err1 != nil || err2 != nil || tx < 0 || seq < 0 ||
		strconv.FormatInt(tx, 10) != parts[1] || strconv.FormatInt(seq, 10) != parts[2] {
		return ChangeCursor{}, ErrBadCursor
	}
	return ChangeCursor{TX: tx, Seq: seq}, nil
}

// ChangePage is one read of the change log.
type ChangePage struct {
	Changes []Change
	// Next is where the next read starts. It moves past entries the read
	// skipped (those of sources not asked for), and stays put when there
	// was nothing new.
	Next ChangeCursor
	// More: another page is ready now.
	More bool
}

// PageOf makes a page of rows read with limit+1, whose cursors are
// cursors. after is where the read began, and horizon a cursor before
// which every entry was committed when the read began: when there is no
// further page, the next read starts there, past entries the read skipped.
func PageOf(rows []Change, cursors []ChangeCursor, limit int, after, horizon ChangeCursor) ChangePage {
	if len(rows) > limit {
		return ChangePage{Changes: rows[:limit], Next: cursors[limit-1], More: true}
	}
	return ChangePage{Changes: rows, Next: after.Max(horizon)}
}

// LookupURIs finds, for each uri, the documents of the tenant whose url is
// that uri, ordered by id, then the document whose id it is. Each comes
// with its id, source, url, update time, content hash and ACL; no body.
// URIs that match nothing are left out.
func (s *Store) LookupURIs(ctx context.Context, tenantID string, uris []string) (map[string][]model.Document, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT uri, rank, id, source_id, url, updated_at, content_hash, acl FROM (
			SELECT u.uri, 0 AS rank, d.id, d.source_id, d.url, d.updated_at, d.content_hash, d.acl
			FROM unnest($2::text[]) AS u(uri)
			JOIN documents d ON d.tenant_id = $1 AND d.url = u.uri AND d.url <> ''
			UNION ALL
			SELECT u.uri, 1, d.id, d.source_id, d.url, d.updated_at, d.content_hash, d.acl
			FROM unnest($2::text[]) AS u(uri)
			JOIN documents d ON d.id = u.uri AND d.tenant_id = $1
		) m ORDER BY uri, rank, id COLLATE "C"`, tenantID, uris)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]model.Document{}
	for rows.Next() {
		var uri string
		var rank int
		d := model.Document{TenantID: tenantID}
		if err := rows.Scan(&uri, &rank, &d.ID, &d.SourceID, &d.URL, &d.UpdatedAt, &d.ContentHash, &d.ACL); err != nil {
			return nil, err
		}
		if !slices.ContainsFunc(out[uri], func(o model.Document) bool { return o.ID == d.ID }) {
			out[uri] = append(out[uri], d)
		}
	}
	return out, rows.Err()
}

// Changes reads up to limit entries of the tenant's change log after the
// cursor, oldest first, of the listed sources only (every source when
// sources is empty).
func (s *Store) Changes(ctx context.Context, tenantID string, after ChangeCursor, limit int, sources []string) (ChangePage, error) {
	if limit < 1 {
		return ChangePage{}, fmt.Errorf("changes: limit %d", limit)
	}
	if sources == nil {
		sources = []string{}
	}
	// The oldest transaction still running when the read begins: every
	// entry of an older one is committed (or never will be), and every
	// entry still to come belongs to this one or a newer one. Read first,
	// in its own statement, so the entries it vouches for are visible to
	// the read that follows.
	var horizon int64
	if err := s.Pool.QueryRow(ctx, `SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint`).Scan(&horizon); err != nil {
		return ChangePage{}, err
	}
	rows, err := s.Pool.Query(ctx, `
		SELECT xid::text::bigint, seq, source_id, document_id, uri, content_hash, acl, removed, changed_at
		FROM document_changes
		WHERE tenant_id = $1 AND (xid, seq) > ($2::text::xid8, $3) AND xid < $4::text::xid8
		  AND (cardinality($5::text[]) = 0 OR source_id = ANY($5))
		ORDER BY xid, seq LIMIT $6`, tenantID, strconv.FormatInt(after.TX, 10), after.Seq, strconv.FormatInt(horizon, 10), sources, limit+1)
	if err != nil {
		return ChangePage{}, err
	}
	defer rows.Close()
	var out []Change
	var cursors []ChangeCursor
	for rows.Next() {
		var c Change
		var at ChangeCursor
		if err := rows.Scan(&at.TX, &at.Seq, &c.SourceID, &c.DocumentID, &c.URI, &c.ContentHash, &c.ACL, &c.Removed, &c.At); err != nil {
			return ChangePage{}, err
		}
		out = append(out, c)
		cursors = append(cursors, at)
	}
	if err := rows.Err(); err != nil {
		return ChangePage{}, err
	}
	return PageOf(out, cursors, limit, after, ChangeCursor{TX: horizon}), nil
}

// PruneChanges deletes change log entries recorded before the time, a
// chunk per transaction.
func (s *Store) PruneChanges(ctx context.Context, before time.Time) (int64, error) {
	var total int64
	for {
		tag, err := s.Pool.Exec(ctx, `DELETE FROM document_changes WHERE seq = ANY(ARRAY(
			SELECT seq FROM document_changes WHERE changed_at < $1 LIMIT $2))`, before.Unix(), deleteChunk)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < int64(deleteChunk) {
			return total, nil
		}
	}
}
