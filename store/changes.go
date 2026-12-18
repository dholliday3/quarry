package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dholliday3/quarry/model"
)

// Change is one entry of the change log, as a read answers it: a uri one
// of whose documents was written, given a new ACL or removed. Triggers on
// documents write the log, so every write path is in it, cascades
// included. An entry records only that the uri changed; a read reports the
// uri's state at the time of the read, so a later write never shows under
// an earlier entry as an older state (it also has an entry of its own,
// later on).
//
// A uri's state is that of the document lookup answers it with (see
// Backend.LookupURIs): the first, by id, whose url is the uri, else the
// one whose id it is; among the documents of the sources read (all of the
// tenant's when the read names none), so a uri shared with a source out
// of scope never shows that source's document. Lookup also keeps to the
// documents its person may read; the log has no person, so where the
// first document is one the person may not read, the two answer from
// different documents.
type Change struct {
	// SourceID and DocumentID are the entry's: the document whose write
	// logged it, which need not be the one answering for the uri now.
	SourceID   string
	DocumentID string
	// URI is the document's url, or its id when it has none, as it was
	// when the entry was written.
	URI string
	// Removed: no document has the uri now.
	Removed bool
	// VersionHash and ACL are those of the document answering for the
	// uri now, when not removed.
	VersionHash string
	ACL         []string
	// At is when Quarry last recorded a change to the uri's state, in Unix
	// seconds: the later of the entry's own time and the last entry of the
	// answering document (the entry's document, when removed) under the
	// uri.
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
//
// Log names the log the cursor is a place in: an id each database makes
// once, and a new one when its log starts over (on Postgres, when it finds
// its log was written under transaction ids it has not reached, as after a
// dump and restore). A cursor of another log has expired. The zero cursor
// has none, and is good in any log.
//
// Mark fingerprints the entry at Seq (EntryMark of its document), when the
// cursor is at an entry. A log replaced by an older copy of itself, as
// when a backup is restored over the database, keeps its id and gives out
// its sequence numbers again, to other entries: a cursor whose place now
// holds another entry, or lies past every number the log has given out,
// has expired (see CheckPlace).
type ChangeCursor struct {
	Log     string
	TX, Seq int64
	Mark    string
}

// Less orders places in one log.
func (c ChangeCursor) Less(o ChangeCursor) bool {
	return c.TX < o.TX || (c.TX == o.TX && c.Seq < o.Seq)
}

// Max is the later of two cursors.
func (c ChangeCursor) Max(o ChangeCursor) ChangeCursor {
	if c.Less(o) {
		return o
	}
	return c
}

// String encodes the cursor for clients, who treat it as opaque.
func (c ChangeCursor) String() string {
	return cursorVersion + "." + c.Log + "." + strconv.FormatInt(c.TX, 10) + "." + strconv.FormatInt(c.Seq, 10) + "." + c.Mark
}

// cursorVersion begins every cursor String makes. c1 cursors, which named
// no log, and c2 cursors, which marked no entry, came from builds before
// the log was released.
const cursorVersion = "c3"

// markLen is the length of an entry's mark, in hex digits.
const markLen = 16

// EntryMark fingerprints a log entry for ChangeCursor.Mark: a digest of
// its document's id.
func EntryMark(documentID string) string {
	sum := sha256.Sum256([]byte(documentID))
	return hex.EncodeToString(sum[:])[:markLen]
}

// LoggedEntry is what CheckPlace compares a cursor's mark with: the entry
// the log holds at the cursor's place.
type LoggedEntry struct {
	TX         int64
	DocumentID string
}

// CheckPlace returns ErrCursorExpired when the log is not the one after
// was a place in, though it has the same id: after lies past lastSeq, the
// highest sequence number the log has ever given out, or the log holds
// another entry at after's place (at; nil when it holds none there,
// because the entry was pruned). Either means the log was replaced by an
// older copy of itself, as when a backup is restored over the database,
// and entries written since under the numbers it gives out again would be
// skipped.
func CheckPlace(after ChangeCursor, lastSeq int64, at *LoggedEntry) error {
	if after.Log == "" {
		return nil
	}
	if after.Seq > lastSeq {
		return ErrCursorExpired
	}
	if after.Mark != "" && at != nil && (at.TX != after.TX || EntryMark(at.DocumentID) != after.Mark) {
		return ErrCursorExpired
	}
	return nil
}

// ErrBadCursor is returned for a cursor String did not make.
var ErrBadCursor = errors.New("malformed change cursor")

// ErrCursorExpired is returned for a cursor the log can no longer read on
// from: one of another log (see ChangeCursor), past every transaction the
// database has started, from before entries since pruned, of a log since
// replaced by an older copy (see CheckPlace), or from an older build. Its reader starts again without one, and checks what it
// holds against the documents as they are.
var ErrCursorExpired = errors.New("change cursor expired")

// ParseChangeCursor reads a cursor String made. An empty string is the
// zero cursor.
func ParseChangeCursor(s string) (ChangeCursor, error) {
	if s == "" {
		return ChangeCursor{}, nil
	}
	parts := strings.Split(s, ".")
	number := func(p string) (int64, bool) {
		n, err := strconv.ParseInt(p, 10, 64)
		return n, err == nil && n >= 0 && strconv.FormatInt(n, 10) == p
	}
	switch {
	case len(parts) == 3 && parts[0] == "c1":
		_, ok1 := number(parts[1])
		_, ok2 := number(parts[2])
		if ok1 && ok2 {
			return ChangeCursor{}, ErrCursorExpired
		}
	case len(parts) == 4 && parts[0] == "c2" && isLogID(parts[1]):
		_, ok1 := number(parts[2])
		_, ok2 := number(parts[3])
		if ok1 && ok2 {
			return ChangeCursor{}, ErrCursorExpired
		}
	case len(parts) == 5 && parts[0] == cursorVersion && isLogID(parts[1]) &&
		(parts[4] == "" || (len(parts[4]) == markLen && isLogID(parts[4]))):
		tx, ok1 := number(parts[2])
		seq, ok2 := number(parts[3])
		if ok1 && ok2 {
			return ChangeCursor{Log: parts[1], TX: tx, Seq: seq, Mark: parts[4]}, nil
		}
	}
	return ChangeCursor{}, ErrBadCursor
}

// isLogID reports whether s could be a log id (or a mark): lowercase hex,
// as the backends make them.
func isLogID(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// MetaChangeLogID is the quarry_meta key of the database's log id (see
// ChangeCursor).
const MetaChangeLogID = "change_log.id"

// CheckCursor returns ErrCursorExpired when after cannot be read on from in
// the log named log, whose highest entry pruned is pruned (the zero cursor
// when none was): after is of another log, or before an entry pruned, which
// its reader never saw. A cursor at or after every entry pruned is good.
func CheckCursor(after ChangeCursor, log string, pruned ChangeCursor) error {
	if after.Log == "" {
		return nil // the start: whatever the log still keeps
	}
	if after.Log != log || after.Less(pruned) {
		return ErrCursorExpired
	}
	return nil
}

// ChangePage is one read of the change log.
type ChangePage struct {
	Changes []Change
	// Next is where the next read starts. It moves past entries the read
	// skipped (those of sources not asked for), and stays put when there
	// was nothing new (see PageOf).
	Next ChangeCursor
	// More: another page is ready now.
	More bool
}

// PageOf makes a page of rows read with limit+1, whose cursors are
// cursors. after is where the read began, and horizon a cursor before
// which every entry was committed when the read began, in the log it
// names. When there is no further page, the next read starts after the
// last entry read (at after, when none was, so a read with nothing new
// gives its cursor back), or, when skipped (the read was limited to some
// sources and passed over entries of others), at horizon, past them. A
// uri's entries in the page are answered alike, so only its last stays,
// in its place; the cursor still ends the page.
func PageOf(rows []Change, cursors []ChangeCursor, limit int, after, horizon ChangeCursor, skipped bool) ChangePage {
	if len(rows) > limit {
		p := ChangePage{Changes: lastPerURI(rows[:limit]), Next: cursors[limit-1], More: true}
		p.Next.Log = horizon.Log
		return p
	}
	p := ChangePage{Changes: lastPerURI(rows), Next: after}
	if len(cursors) > 0 {
		p.Next = p.Next.Max(cursors[len(cursors)-1])
	}
	if skipped {
		p.Next = p.Next.Max(horizon)
	}
	p.Next.Log = horizon.Log
	return p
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
	// The newest transaction id given out (xmax) bounds a good cursor's: a
	// cursor past it is of a log written under ids this database has not
	// reached, as before a dump and restore.
	// The sequence's last value is the highest seq given out, and the entry
	// at the cursor's place is what its mark is checked against (see
	// CheckPlace).
	var horizon, newest, lastSeq int64
	var log string
	var atTX *int64
	var atDoc *string
	if err := s.Pool.QueryRow(ctx, `SELECT pg_snapshot_xmin(s)::text::bigint, pg_snapshot_xmax(s)::text::bigint,
			COALESCE((SELECT value FROM quarry_meta WHERE key = $1), ''),
			COALESCE(pg_sequence_last_value(pg_get_serial_sequence('document_changes', 'seq')::regclass), 0),
			e.xid::text::bigint, e.document_id
		FROM pg_current_snapshot() s LEFT JOIN document_changes e ON e.seq = $2`, MetaChangeLogID, after.Seq).Scan(
		&horizon, &newest, &log, &lastSeq, &atTX, &atDoc); err != nil {
		return ChangePage{}, err
	}
	if log == "" {
		return ChangePage{}, errors.New("changes: the database has no change log id")
	}
	if after.Log != "" && after.TX > newest {
		return ChangePage{}, ErrCursorExpired
	}
	var held *LoggedEntry
	if atTX != nil {
		held = &LoggedEntry{TX: *atTX, DocumentID: *atDoc}
	}
	if after.Log == log {
		if err := CheckPlace(after, lastSeq, held); err != nil {
			return ChangePage{}, err
		}
	}
	// Entries in log order, each answered from its uri now, by lookup's
	// rule (see Change), among the sources read. The output's transaction
	// column is named tx, so ORDER BY xid is the table's column and the
	// (tenant_id, xid, seq) index serves it.
	rows, err := s.Pool.Query(ctx, `
		WITH page AS (
			SELECT xid, seq, source_id, document_id, uri, changed_at
			FROM document_changes
			WHERE tenant_id = $1 AND (xid, seq) > ($2::text::xid8, $3) AND xid < $4::text::xid8
			  AND (cardinality($5::text[]) = 0 OR source_id = ANY($5))
			ORDER BY xid, seq LIMIT $6
		)
		SELECT p.xid::text::bigint AS tx, p.seq, p.source_id, p.document_id, p.uri,
			a.id IS NULL AS removed, COALESCE(a.version_hash, ''), COALESCE(a.acl, '{}'),
			GREATEST(p.changed_at, (SELECT max(c.changed_at) FROM document_changes c
				WHERE c.document_id = COALESCE(a.id, p.document_id)
				  AND hashtextextended(c.uri, 0) = hashtextextended(p.uri, 0) AND c.uri = p.uri)) AS at
		FROM page p
		LEFT JOIN LATERAL (
			SELECT m.id, m.version_hash, m.acl FROM (
				(SELECT d.id, d.version_hash, d.acl, 0 AS rank FROM documents d
				 WHERE d.url = p.uri AND d.url <> '' AND d.tenant_id = $1
				   AND (cardinality($5::text[]) = 0 OR d.source_id = ANY($5))
				 ORDER BY d.id COLLATE "C" LIMIT 1)
				UNION ALL
				SELECT d.id, d.version_hash, d.acl, 1 FROM documents d
				WHERE d.id = p.uri AND d.tenant_id = $1
				  AND (cardinality($5::text[]) = 0 OR d.source_id = ANY($5))
			) m ORDER BY m.rank LIMIT 1
		) a ON true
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
		at.Mark = EntryMark(c.DocumentID)
		out = append(out, c)
		cursors = append(cursors, at)
	}
	if err := rows.Err(); err != nil {
		return ChangePage{}, err
	}
	rows.Close()
	// Read after the entries: a prune that removed any the read could have
	// returned has committed by now, so it is seen here.
	var pruned ChangeCursor
	err = s.Pool.QueryRow(ctx, `SELECT xid::text::bigint, seq FROM document_changes_pruned WHERE tenant_id = $1`,
		tenantID).Scan(&pruned.TX, &pruned.Seq)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return ChangePage{}, err
	}
	if err := CheckCursor(after, log, pruned); err != nil {
		return ChangePage{}, err
	}
	// A read limited to some sources moves past the others' entries, if it
	// passed any, so the next read need not pass them again.
	skipped := len(sources) > 0 && len(out) > 0
	if len(sources) > 0 && len(out) == 0 {
		if err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM document_changes
			WHERE tenant_id = $1 AND (xid, seq) > ($2::text::xid8, $3) AND xid < $4::text::xid8)`,
			tenantID, strconv.FormatInt(after.TX, 10), after.Seq, strconv.FormatInt(horizon, 10)).Scan(&skipped); err != nil {
			return ChangePage{}, err
		}
	}
	return PageOf(out, cursors, limit, after, ChangeCursor{Log: log, TX: horizon}, skipped), nil
}

// PruneChanges deletes change log entries recorded before the time, a
// chunk per transaction, and records each tenant's highest entry pruned,
// so a cursor before it is answered as expired rather than read on past
// what its reader never saw. Servers prune concurrently: the record only
// moves forward.
func (s *Store) PruneChanges(ctx context.Context, before time.Time) (int64, error) {
	var total int64
	for {
		var n int64
		err := s.Pool.QueryRow(ctx, `
			WITH gone AS (
				DELETE FROM document_changes WHERE seq = ANY(ARRAY(
					SELECT seq FROM document_changes WHERE changed_at < $1 LIMIT $2))
				RETURNING tenant_id, xid, seq
			), top AS (
				SELECT DISTINCT ON (tenant_id) tenant_id, xid, seq FROM gone ORDER BY tenant_id, xid DESC, seq DESC
			), mark AS (
				INSERT INTO document_changes_pruned AS p (tenant_id, xid, seq) SELECT tenant_id, xid, seq FROM top
				ON CONFLICT (tenant_id) DO UPDATE SET xid = EXCLUDED.xid, seq = EXCLUDED.seq
				WHERE (p.xid, p.seq) < (EXCLUDED.xid, EXCLUDED.seq)
			)
			SELECT count(*) FROM gone`, before.Unix(), deleteChunk).Scan(&n)
		if err != nil {
			return total, err
		}
		total += n
		if n < int64(deleteChunk) {
			return total, nil
		}
	}
}
