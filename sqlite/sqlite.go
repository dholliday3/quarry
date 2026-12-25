// Package sqlite is Quarry's small tier: one file holds tenants, tokens,
// sources, documents, passages, embeddings and permissions, and one process
// both stores and searches it. There is no server to run.
//
// Keyword search is SQLite's FTS5 with its bm25() ranking. Vector search
// compares the query with every passage the caller may see: embeddings are
// stored as float32 blobs and held in memory as 8-bit vectors, and the best
// candidates are rescored exactly from the file. Both lists are fused by
// reciprocal rank fusion, as the Postgres backend does.
//
// The type is a store.Backend, method for method the same as the Postgres
// store, and a search.Index itself (see docs/sqlite-tier.md).
//
// Only one process may open a file at a time: the in-memory vectors would
// go stale if another process wrote to it, so Open takes a lock on the file
// (on Unix and Windows) and fails if another process holds it.
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"runtime"
	"strings"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite with FTS5; no CGO

	"github.com/dholliday3/quarry/store"
)

// DB is one Quarry database file.
type DB struct {
	path string
	// w has a single connection: SQLite allows one writer, and a single
	// connection makes "commit, then update the vectors" one ordered step.
	w *sql.DB
	// r serves reads concurrently (WAL mode).
	r    *sql.DB
	lock *os.File
	vec  *vectors
	df   dfCache

	// wlock (one slot) orders writes with their updates to the in-memory
	// vectors; a channel, so a write waiting for it gives up with its
	// context.
	wlock chan struct{}
}

// DefaultReadConns caps the read connections when Options.ReadConns is 0:
// each holds its own page cache, and a vector search already spreads over
// the cores.
const DefaultReadConns = 4

// Options tunes Open. The zero value is fine.
type Options struct {
	// ReadConns is how many connections serve searches; default GOMAXPROCS,
	// at most 4.
	ReadConns int
	// Workers is how many goroutines share a vector search; default
	// GOMAXPROCS.
	Workers int
	// FullPrecision keeps float32 vectors in memory instead of 8-bit ones
	// rescored from the file: four times the memory, a few times slower,
	// for no measurable gain in the benchmarks (docs/sqlite-tier.md).
	FullPrecision bool
}

func (o Options) workers() int {
	if o.Workers > 0 {
		return o.Workers
	}
	return runtime.GOMAXPROCS(0)
}

// Open opens (creating if needed) the database file at path and loads its
// embeddings into memory.
func Open(ctx context.Context, path string, opt Options) (*DB, error) {
	if path == "" || path == ":memory:" || strings.HasPrefix(path, "file:") {
		return nil, fmt.Errorf("sqlite: give a file path, not %q", path)
	}
	lock, err := lockFile(path + ".lock")
	if err != nil {
		return nil, err
	}
	db := &DB{path: path, lock: lock, wlock: make(chan struct{}, 1)}
	fail := func(err error) (*DB, error) {
		db.Close()
		return nil, err
	}
	// Create the file readable by its owner only, before SQLite does with
	// its default mode; the -wal and -shm files take the file's mode.
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return fail(fmt.Errorf("sqlite: %w", err))
	}
	f.Close()
	// A large page cache and memory-mapped reads keep the file's hot pages
	// in memory; without them every lookup reads the disk.
	pragmas := "_pragma=busy_timeout(10000)&_pragma=foreign_keys(1)&_pragma=synchronous(NORMAL)" +
		"&_pragma=cache_size(-65536)&_pragma=mmap_size(1073741824)&_pragma=temp_store(MEMORY)"
	u := "file:" + (&url.URL{Path: path}).EscapedPath()
	if db.w, err = sql.Open("sqlite", u+"?_txlock=immediate&_pragma=journal_mode(WAL)&"+pragmas); err != nil {
		return fail(err)
	}
	db.w.SetMaxOpenConns(1)
	db.w.SetConnMaxIdleTime(0)
	db.w.SetConnMaxLifetime(0)
	var version int
	if err := db.w.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return fail(err)
	}
	if version > schemaVersion {
		return fail(fmt.Errorf("sqlite: %s was written by a newer Quarry (schema %d, this build knows %d)", path, version, schemaVersion))
	}
	if version == 1 {
		// 2: tokens may be limited to some sources. The column may already
		// be there if an earlier open stopped before recording version 2.
		var has bool
		if err := db.w.QueryRowContext(ctx, `SELECT count(*) > 0 FROM pragma_table_info('tokens') WHERE name = 'sources'`).Scan(&has); err != nil {
			return fail(err)
		}
		if !has {
			if _, err := db.w.ExecContext(ctx, `ALTER TABLE tokens ADD COLUMN sources TEXT NOT NULL DEFAULT '[]'`); err != nil {
				return fail(fmt.Errorf("sqlite: migrate to schema 2: %w", err))
			}
		}
	}
	if version == 1 || version == 2 {
		// 3: tokens may expire. A build that does not know it would take an
		// expired token, so it must not open the file.
		var has bool
		if err := db.w.QueryRowContext(ctx, `SELECT count(*) > 0 FROM pragma_table_info('tokens') WHERE name = 'expires_at'`).Scan(&has); err != nil {
			return fail(err)
		}
		if !has {
			if _, err := db.w.ExecContext(ctx, `ALTER TABLE tokens ADD COLUMN expires_at INTEGER`); err != nil {
				return fail(fmt.Errorf("sqlite: migrate to schema 3: %w", err))
			}
		}
	}
	// documents.version_hash came after schema 2; added in place, so an
	// older build can still open the file. A new file gains it with the
	// table, below.
	var hasDocs, hasVersion bool
	if err := db.w.QueryRowContext(ctx, `SELECT count(*) > 0, coalesce(sum(name = 'version_hash'), 0) > 0
		FROM pragma_table_info('documents')`).Scan(&hasDocs, &hasVersion); err != nil {
		return fail(err)
	}
	if hasDocs && !hasVersion {
		if _, err := db.w.ExecContext(ctx, `ALTER TABLE documents ADD COLUMN version_hash TEXT NOT NULL DEFAULT ''`); err != nil {
			return fail(fmt.Errorf("sqlite: migrate: %w", err))
		}
	}
	// Builds before the change log was released kept each entry's hash
	// and ACL; their log is dropped and started again.
	var oldLog bool
	if err := db.w.QueryRowContext(ctx, `SELECT count(*) > 0 FROM pragma_table_info('document_changes') WHERE name = 'content_hash'`).Scan(&oldLog); err != nil {
		return fail(err)
	}
	if oldLog {
		if _, err := db.w.ExecContext(ctx, `DROP TABLE document_changes`); err != nil {
			return fail(fmt.Errorf("sqlite: migrate: %w", err))
		}
	}
	if _, err := db.w.ExecContext(ctx, schema+fmt.Sprintf("PRAGMA user_version = %d;", schemaVersion)); err != nil {
		return fail(fmt.Errorf("sqlite: migrate: %w", err))
	}
	// The file lock means no other process runs syncs on this file, so a
	// lease still held is from a process that stopped mid-run: free it
	// rather than wait for it to lapse, and ask for the run again, since it
	// was cut short. lease_run stays, so fences of the old run never match
	// again.
	if _, err := db.w.ExecContext(ctx, `UPDATE sources SET lease_until = NULL, lease_holder = '',
			sync_requested_at = CASE WHEN kind = 'push' THEN sync_requested_at ELSE COALESCE(sync_requested_at, ?) END
		WHERE lease_until IS NOT NULL`, nowMS()); err != nil {
		return fail(fmt.Errorf("sqlite: free sync leases: %w", err))
	}
	if db.r, err = sql.Open("sqlite", u+"?_pragma=query_only(1)&"+pragmas); err != nil {
		return fail(err)
	}
	n := opt.ReadConns
	if n <= 0 {
		n = min(runtime.GOMAXPROCS(0), DefaultReadConns)
	}
	db.r.SetMaxOpenConns(n)
	db.r.SetMaxIdleConns(n)
	db.vec = newVectors(opt.workers(), !opt.FullPrecision)
	if err := db.loadVectors(ctx); err != nil {
		return fail(err)
	}
	return db, nil
}

// Path is the database file.
func (db *DB) Path() string { return db.path }

// Close releases the file.
func (db *DB) Close() error {
	var errs []error
	if db.r != nil {
		errs = append(errs, db.r.Close())
	}
	if db.w != nil {
		// Refresh the planner's statistics, and fold the WAL back into
		// the file so it is one file at rest.
		_, _ = db.w.Exec(`PRAGMA optimize`)
		_, _ = db.w.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
		errs = append(errs, db.w.Close())
	}
	if db.lock != nil {
		errs = append(errs, unlockFile(db.lock))
	}
	return errors.Join(errs...)
}

// write runs fn in an immediate transaction, then, only if it committed,
// applies its changes to the in-memory vectors.
func (db *DB) write(ctx context.Context, fn func(tx *sql.Tx, ch *change) error) error {
	select {
	case db.wlock <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-db.wlock }()
	tx, err := db.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	ch := &change{}
	if err := fn(tx, ch); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	db.vec.apply(ch)
	return nil
}

func checkFence(ctx context.Context, tx *sql.Tx, f store.Fence) error {
	if f.Run == 0 {
		return nil
	}
	var ok bool
	err := tx.QueryRowContext(ctx, `SELECT coalesce(lease_run = ? AND lease_until IS NOT NULL, 0) FROM sources WHERE id = ?`,
		f.Run, f.SourceID).Scan(&ok)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !ok) {
		return store.ErrFenced
	}
	return err
}

// dataError marks a constraint failure, or a value too big to store, as
// store.ErrInvalidData: the document itself cannot be stored, as opposed to
// the database being busy or gone, so the engine skips it rather than
// retrying the whole run.
func dataError(err error) error {
	var c interface{ Code() int }
	if errors.As(err, &c) {
		if code := c.Code() & 0xff; code == sqliteConstraint || code == sqliteTooBig {
			return fmt.Errorf("%w: %w", store.ErrInvalidData, err)
		}
	}
	return err
}

// SQLite's primary result codes for a broken constraint (every kind of
// one) and for a string or blob longer than the database allows.
const (
	sqliteTooBig     = 18
	sqliteConstraint = 19
)

func notFound(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return store.ErrNotFound
	}
	return err
}

func isUnique(err error) bool {
	return err != nil && strings.Contains(err.Error(), "UNIQUE constraint failed")
}

func nowMS() int64 { return time.Now().UnixMilli() }

func msTime(ms sql.NullInt64) *time.Time {
	if !ms.Valid {
		return nil
	}
	t := time.UnixMilli(ms.Int64).UTC()
	return &t
}

// list passes a Go slice as one JSON parameter, read with json_each.
func list[T any](xs []T) string {
	if xs == nil {
		return "[]"
	}
	b, _ := json.Marshal(xs)
	return string(b)
}

func affected(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		return store.ErrNotFound
	}
	return err
}

// schemaVersion is stored in PRAGMA user_version, for future migrations.
const schemaVersion = 3

const schema = `
CREATE TABLE IF NOT EXISTS tenants (
	id   TEXT PRIMARY KEY,
	name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tokens (
	id         TEXT PRIMARY KEY,
	tenant_id  TEXT NOT NULL REFERENCES tenants ON DELETE CASCADE,
	hash       BLOB NOT NULL UNIQUE,
	kind       TEXT NOT NULL,
	principal  TEXT NOT NULL DEFAULT '',
	source_id  TEXT NOT NULL DEFAULT '',
	label      TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	revoked_at INTEGER,
	sources    TEXT NOT NULL DEFAULT '[]',
	expires_at INTEGER
);

CREATE TABLE IF NOT EXISTS sources (
	id                TEXT PRIMARY KEY,
	tenant_id         TEXT NOT NULL REFERENCES tenants ON DELETE CASCADE,
	kind              TEXT NOT NULL,
	name              TEXT NOT NULL,
	config            TEXT NOT NULL DEFAULT '{}',
	cursor            TEXT NOT NULL DEFAULT '',
	last_sync_at      INTEGER,
	last_error        TEXT NOT NULL DEFAULT '',
	sync_requested_at INTEGER,
	lease_holder      TEXT NOT NULL DEFAULT '',
	lease_run         INTEGER NOT NULL DEFAULT 0,
	lease_until       INTEGER,
	content_mode      TEXT NOT NULL DEFAULT 'full',
	failures          INTEGER NOT NULL DEFAULT 0, -- failed runs since the last good one
	failed_at         INTEGER,
	UNIQUE (tenant_id, name)
);

CREATE TABLE IF NOT EXISTS documents (
	id           TEXT PRIMARY KEY,
	tenant_id    TEXT NOT NULL REFERENCES tenants ON DELETE CASCADE,
	source_id    TEXT NOT NULL REFERENCES sources ON DELETE CASCADE,
	external_id  TEXT NOT NULL,
	title        TEXT NOT NULL,
	url          TEXT NOT NULL DEFAULT '',
	author       TEXT NOT NULL DEFAULT '',
	updated_at   INTEGER NOT NULL DEFAULT 0,
	content_hash TEXT NOT NULL,
	acl          TEXT NOT NULL, -- JSON array; document_acl is the same, for filtering
	body         TEXT NOT NULL DEFAULT '',
	indexed_at   INTEGER NOT NULL,
	-- What readers see, digested (model.Document.VersionHash); empty until
	-- a document is next written after the column was added (see Open).
	version_hash TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS documents_source ON documents (source_id, external_id);
-- No index on tenant_id alone: the planner preferred it to primary-key
-- lookups and walked a whole tenant for a handful of ids.
DROP INDEX IF EXISTS documents_tenant;

CREATE TABLE IF NOT EXISTS document_acl (
	document_id TEXT NOT NULL REFERENCES documents ON DELETE CASCADE,
	token       TEXT NOT NULL,
	PRIMARY KEY (document_id, token)
) WITHOUT ROWID;
-- Finds the documents a person may read by their ACL tokens, so the check
-- of which sources a person can read in need not walk a source whose
-- documents they cannot read, document by document.
CREATE INDEX IF NOT EXISTS document_acl_token ON document_acl (token, document_id);

-- AUTOINCREMENT: a passage id is never reused, as in Postgres.
CREATE TABLE IF NOT EXISTS passages (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	tenant_id   TEXT NOT NULL,
	document_id TEXT NOT NULL REFERENCES documents ON DELETE CASCADE,
	source_id   TEXT NOT NULL,
	ordinal     INTEGER NOT NULL,
	text        TEXT NOT NULL,
	model       TEXT NOT NULL DEFAULT '',
	dims        INTEGER NOT NULL DEFAULT 0,
	embedding   BLOB -- little-endian float32
);
CREATE INDEX IF NOT EXISTS passages_document ON passages (document_id);

-- Contentless: the text lives in passages; FTS5 keeps only its index.
CREATE VIRTUAL TABLE IF NOT EXISTS passages_fts USING fts5(
	title, text,
	content = '', contentless_delete = 1,
	tokenize = 'porter unicode61 remove_diacritics 2'
);
-- Cascaded deletes fire this too, so the index never keeps a dead passage.
CREATE TRIGGER IF NOT EXISTS passages_fts_delete AFTER DELETE ON passages BEGIN
	DELETE FROM passages_fts WHERE rowid = old.id;
END;

-- Finds documents by url for lookups; most documents have one.
CREATE INDEX IF NOT EXISTS documents_url ON documents (tenant_id, url) WHERE url <> '';

-- The change log: an entry for every document written, whose ACL changed,
-- or removed, kept for QUARRY_CHANGES_KEEP_DAYS. An entry says only that
-- the uri changed then; a read answers it from the document's state at the
-- time of the read (see DB.Changes). The triggers below write it, so every
-- write path is in it, cascades from sources and tenants included (they
-- fire triggers with foreign_keys on, as Open sets). No foreign keys: a
-- tenant's or source's removals are logged as it goes. AUTOINCREMENT: a
-- seq is never reused, so a reader's cursor never points at a later entry.
-- (Open drops a log from before the log was released, which kept each
-- entry's hash and ACL.)
CREATE TABLE IF NOT EXISTS document_changes (
	seq         INTEGER PRIMARY KEY AUTOINCREMENT,
	tenant_id   TEXT NOT NULL,
	source_id   TEXT NOT NULL,
	document_id TEXT NOT NULL,
	uri         TEXT NOT NULL,
	changed_at  INTEGER NOT NULL -- Unix seconds
);
CREATE INDEX IF NOT EXISTS document_changes_tenant ON document_changes (tenant_id, seq);
CREATE INDEX IF NOT EXISTS document_changes_at ON document_changes (changed_at);
-- When a document last changed under a uri, for a read's answer: the max
-- changed_at under one (document_id, uri) is the last entry of its range.
-- It replaces an index on (document_id, changed_at), which left the read
-- to visit every entry of the document under any uri.
DROP INDEX IF EXISTS document_changes_document;
CREATE INDEX IF NOT EXISTS document_changes_document_uri ON document_changes (document_id, uri, changed_at);

-- One row of the log per document written, unless only what readers do
-- not see changed: version_hash covers what they see, so a document
-- indexed anew (an upgrade's rewrite, a new embedding model) logs nothing.
-- A document stored before version_hash existed has none; the write that
-- first fills it in logs only if a field readers see changed (title, url,
-- author, update time, text), since the hash it gets is new whether or not
-- anything changed. An index-only document keeps no text to compare, so
-- its first fill logs a change of its text only along with one of those.
-- A new url logs both uris (the old one is answered as lookup answers it,
-- removed when no document has it). Times are rounded up to the next
-- second, so a change is never dated before it happened (a client
-- compares them with times it took itself). Dropped
-- and made again on every open, so a newer build's definition replaces an
-- older one; the file lock means no other process writes meanwhile.
DROP TRIGGER IF EXISTS documents_log_insert;
CREATE TRIGGER documents_log_insert AFTER INSERT ON documents BEGIN
	INSERT INTO document_changes (tenant_id, source_id, document_id, uri, changed_at)
	VALUES (new.tenant_id, new.source_id, new.id, coalesce(nullif(new.url, ''), new.id),
		CAST(ceil(unixepoch('subsec')) AS INTEGER));
END;
DROP TRIGGER IF EXISTS documents_log_update;
CREATE TRIGGER documents_log_update AFTER UPDATE ON documents
WHEN coalesce(nullif(old.url, ''), old.id) IS NOT coalesce(nullif(new.url, ''), new.id)
	OR old.acl IS NOT new.acl
	OR (old.version_hash IS NOT new.version_hash AND (old.version_hash <> '' OR old.title IS NOT new.title
		OR old.author IS NOT new.author OR old.updated_at IS NOT new.updated_at OR old.body IS NOT new.body))
BEGIN
	INSERT INTO document_changes (tenant_id, source_id, document_id, uri, changed_at)
	SELECT old.tenant_id, old.source_id, old.id, coalesce(nullif(old.url, ''), old.id),
		CAST(ceil(unixepoch('subsec')) AS INTEGER)
	WHERE coalesce(nullif(old.url, ''), old.id) IS NOT coalesce(nullif(new.url, ''), new.id);
	INSERT INTO document_changes (tenant_id, source_id, document_id, uri, changed_at)
	VALUES (new.tenant_id, new.source_id, new.id, coalesce(nullif(new.url, ''), new.id),
		CAST(ceil(unixepoch('subsec')) AS INTEGER));
END;
DROP TRIGGER IF EXISTS documents_log_delete;
CREATE TRIGGER documents_log_delete AFTER DELETE ON documents BEGIN
	INSERT INTO document_changes (tenant_id, source_id, document_id, uri, changed_at)
	VALUES (old.tenant_id, old.source_id, old.id, coalesce(nullif(old.url, ''), old.id),
		CAST(ceil(unixepoch('subsec')) AS INTEGER));
END;

CREATE TABLE IF NOT EXISTS quarry_meta (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);

-- The change log's id, in every cursor (see store.ChangeCursor), and each
-- tenant's highest entry pruned (see DB.PruneChanges).
INSERT OR IGNORE INTO quarry_meta (key, value) VALUES ('change_log.id', lower(hex(randomblob(16))));
CREATE TABLE IF NOT EXISTS document_changes_pruned (
	tenant_id TEXT PRIMARY KEY,
	seq       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_runs (
	id          INTEGER PRIMARY KEY,
	tenant_id   TEXT NOT NULL REFERENCES tenants ON DELETE CASCADE,
	source_id   TEXT NOT NULL REFERENCES sources ON DELETE CASCADE,
	started_at  INTEGER NOT NULL,
	finished_at INTEGER NOT NULL,
	error       TEXT NOT NULL DEFAULT '',
	batches     INTEGER NOT NULL DEFAULT 0,
	upserted    INTEGER NOT NULL DEFAULT 0,
	unchanged   INTEGER NOT NULL DEFAULT 0,
	deleted     INTEGER NOT NULL DEFAULT 0,
	failed      INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS sync_runs_source ON sync_runs (source_id, finished_at DESC);

CREATE TABLE IF NOT EXISTS search_log (
	id        INTEGER PRIMARY KEY,
	tenant_id TEXT NOT NULL REFERENCES tenants ON DELETE CASCADE,
	at        INTEGER NOT NULL,
	token_id  TEXT NOT NULL DEFAULT '',
	principal TEXT NOT NULL DEFAULT '',
	via       TEXT NOT NULL DEFAULT '',
	query     TEXT NOT NULL,
	mode      TEXT NOT NULL DEFAULT '',
	filters   TEXT NOT NULL DEFAULT '',
	results   INTEGER NOT NULL DEFAULT 0,
	took_ms   INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS search_log_at ON search_log (tenant_id, at DESC);

CREATE TABLE IF NOT EXISTS group_members (
	tenant_id TEXT NOT NULL REFERENCES tenants ON DELETE CASCADE,
	source_id TEXT NOT NULL REFERENCES sources ON DELETE CASCADE,
	grp       TEXT NOT NULL,
	email     TEXT NOT NULL,
	PRIMARY KEY (tenant_id, email, grp, source_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS group_members_group ON group_members (source_id, grp);

CREATE TABLE IF NOT EXISTS people (
	tenant_id TEXT NOT NULL REFERENCES tenants ON DELETE CASCADE,
	email     TEXT NOT NULL,
	name      TEXT NOT NULL,
	PRIMARY KEY (tenant_id, email)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS secrets (
	tenant_id  TEXT NOT NULL REFERENCES tenants ON DELETE CASCADE,
	name       TEXT NOT NULL,
	nonce      BLOB NOT NULL,
	ciphertext BLOB NOT NULL,
	PRIMARY KEY (tenant_id, name)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS partitions (
	tenant_id TEXT NOT NULL REFERENCES tenants ON DELETE CASCADE,
	partition TEXT NOT NULL,
	email     TEXT NOT NULL,
	PRIMARY KEY (tenant_id, partition)
) WITHOUT ROWID;
`
