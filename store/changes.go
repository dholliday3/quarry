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

// Change is one entry of the change log, as a read answers it: a uri whose
// document was written, given a new ACL or removed. Triggers on documents
// write the log, so every write path is in it, cascades included. An entry
// records only that the uri changed; a read reports the document's state at
// the time of the read, so a later write never shows under an earlier
// entry as an older state (it also has an entry of its own, later on).
type Change struct {
	SourceID   string
	DocumentID string
	// URI is the document's url, or its id when it has none, as it was
	// when the entry was written.
	URI string
	// Removed: the document is gone, or now has another uri.
	Removed bool
	// VersionHash and ACL are the document's now, when not removed.
	VersionHash string
	ACL         []string
	// At is when Quarry last recorded a change to the document under this
	// uri, in Unix seconds: the time of the state reported.
	At int64
}

// Version is the change's model.Version.
func (c Change) Version() string { return model.Version(c.VersionHash, c.ACL) }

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
// A uri's entries in the page are answered alike, so only its last stays,
// in its place; the cursor still ends the page.
func PageOf(rows []Change, cursors []ChangeCursor, limit int, after, horizon ChangeCursor) ChangePage {
	if len(rows) > limit {
		return ChangePage{Changes: lastPerURI(rows[:limit]), Next: cursors[limit-1], More: true}
	}
	return ChangePage{Changes: lastPerURI(rows), Next: after.Max(horizon)}
}

// lastPerURI keeps each uri's last entry, in order.
func lastPerURI(rows []Change) []Change {
	last := make(map[string]int, len(rows))
	for i, c := range rows {
		last[c.URI] = i
	}
	if len(last) == len(rows) {
		return rows
	}
	out := make([]Change, 0, len(last))
	for i, c := range rows {
		if last[c.URI] == i {
			out = append(out, c)
		}
	}
	return out
}

// LookupURIs finds, for each uri, the documents of the tenant whose url is
// that uri, ordered by id, then the document whose id it is. Each comes
// with its id, source, url, update time, content and version hashes and
// ACL; no body.
// URIs that match nothing are left out.
func (s *Store) LookupURIs(ctx context.Context, tenantID string, uris []string) (map[string][]model.Document, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT uri, rank, id, source_id, url, updated_at, content_hash, version_hash, acl FROM (
			SELECT u.uri, 0 AS rank, d.id, d.source_id, d.url, d.updated_at, d.content_hash, d.version_hash, d.acl
			FROM unnest($2::text[]) AS u(uri)
			JOIN documents d ON d.tenant_id = $1 AND d.url = u.uri AND d.url <> ''
			UNION ALL
			SELECT u.uri, 1, d.id, d.source_id, d.url, d.updated_at, d.content_hash, d.version_hash, d.acl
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
		if err := rows.Scan(&uri, &rank, &d.ID, &d.SourceID, &d.URL, &d.UpdatedAt, &d.ContentHash, &d.VersionHash, &d.ACL); err != nil {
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
	// Entries in log order, each answered from its document now. The
	// output's transaction column is named tx, so ORDER BY xid is the
	// table's column and the (tenant_id, xid, seq) index serves it.
	rows, err := s.Pool.Query(ctx, `
		WITH page AS (
			SELECT xid, seq, source_id, document_id, uri, changed_at
			FROM document_changes
			WHERE tenant_id = $1 AND (xid, seq) > ($2::text::xid8, $3) AND xid < $4::text::xid8
			  AND (cardinality($5::text[]) = 0 OR source_id = ANY($5))
			ORDER BY xid, seq LIMIT $6
		)
		SELECT p.xid::text::bigint AS tx, p.seq, p.source_id, p.document_id, p.uri,
			d.id IS NULL OR COALESCE(NULLIF(d.url, ''), d.id) <> p.uri AS removed,
			COALESCE(d.version_hash, ''), COALESCE(d.acl, '{}'),
			COALESCE((SELECT max(c.changed_at) FROM document_changes c
				WHERE c.document_id = p.document_id AND c.uri = p.uri), p.changed_at) AS at
		FROM page p LEFT JOIN documents d ON d.id = p.document_id AND d.tenant_id = $1
		ORDER BY p.xid, p.seq`, tenantID, strconv.FormatInt(after.TX, 10), after.Seq, strconv.FormatInt(horizon, 10), sources, limit+1)
	if err != nil {
		return ChangePage{}, err
	}
	defer rows.Close()
	var out []Change
	var cursors []ChangeCursor
	for rows.Next() {
		var c Change
		var at ChangeCursor
		if err := rows.Scan(&at.TX, &at.Seq, &c.SourceID, &c.DocumentID, &c.URI, &c.Removed, &c.VersionHash, &c.ACL, &c.At); err != nil {
			return ChangePage{}, err
		}
		if c.Removed {
			c.VersionHash, c.ACL = "", nil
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
