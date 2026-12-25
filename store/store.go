// Package store keeps Quarry's records in Postgres: tenants, tokens,
// sources and their sync state, documents and their passages, group
// memberships, people, secrets and memory partitions. Postgres is the source
// of truth and, through search/postgres, the search index too.
package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	pgxvec "github.com/pgvector/pgvector-go/pgx"
)

// ErrNotFound is returned when a record does not exist in the tenant.
var ErrNotFound = errors.New("not found")

// ErrFenced is returned when a sync run lost its lease; its writes are
// refused so a newer run is not undone.
var ErrFenced = errors.New("sync lease lost")

// ErrInvalidData marks a write refused because of what it holds (a value
// the database will not take, a broken constraint), rather than because
// the database is busy, gone or out of time. See IsDataError.
var ErrInvalidData = errors.New("invalid data")

// IsDataError reports whether a write failed because of the data written:
// ErrInvalidData, a Postgres data exception (SQLSTATE class 22) or
// constraint violation (class 23), or a value past one of Postgres's limits
// (54000, such as a key too long for its index). Retrying such a write
// cannot succeed; any other failure, such as a deadlock, a serialization
// failure or a timeout, may.
func IsDataError(err error) bool {
	if errors.Is(err, ErrInvalidData) {
		return true
	}
	var pe *pgconn.PgError
	return errors.As(err, &pe) && (strings.HasPrefix(pe.Code, "22") || strings.HasPrefix(pe.Code, "23") || pe.Code == "54000")
}

// IsConflict reports whether a write lost to a concurrent one: a deadlock
// or a serialization failure. Postgres rolled it back, and the same write
// tried again usually succeeds.
func IsConflict(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && (pe.Code == "40P01" || pe.Code == "40001")
}

type Store struct {
	Pool *pgxpool.Pool
}

// migrationLock serialises schema changes across servers.
const migrationLock = 0x5175617272790001

// Open connects and brings the schema up to date.
func Open(ctx context.Context, url string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("database url: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	// The schema creates the vector type, which connections then register.
	conn, err := pgx.ConnectConfig(ctx, cfg.ConnConfig.Copy())
	if err != nil {
		return nil, err
	}
	err = migrate(ctx, conn)
	conn.Close(ctx)
	if err != nil {
		return nil, err
	}
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error { return pgxvec.RegisterTypes(ctx, c) }
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Store{Pool: pool}, nil
}

func (s *Store) Close() { s.Pool.Close() }

// A migration that cannot lock a table within lockWait, or that Postgres
// ends to break a deadlock with a running server's transaction, is undone,
// and tried again after lockPause, in which the queries queued behind it
// run.
// Variables for tests.
var (
	lockWait  = 2 * time.Second
	lockPause = 5 * time.Second
)

func migrate(ctx context.Context, conn *pgx.Conn) error {
	for {
		err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error { return migrateIn(ctx, tx) })
		var pe *pgconn.PgError
		if !errors.As(err, &pe) || (pe.Code != "55P03" && !IsConflict(err)) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(lockPause):
		}
	}
}

// migrateIn brings the schema up to date in tx. Other servers may be
// serving meanwhile: with nothing to change it holds the migration lock,
// not the tables. A change waits lockWait at most for each table's lock,
// since every query that comes after it for that table waits too.
func migrateIn(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrationLock); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`SET LOCAL lock_timeout = %d`, lockWait.Milliseconds())); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, schema); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	if err := addMissing(ctx, tx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	if _, err := tx.Exec(ctx, afterSchema); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return checkLog(ctx, tx)
}

// Tx runs fn in a transaction, committing if it returns nil.
func (s *Store) Tx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, s.Pool, fn)
}

// Fence ties a write to a sync run. A zero Fence is unfenced (API pushes).
type Fence struct {
	SourceID string
	Run      int64
}

func checkFence(ctx context.Context, tx pgx.Tx, f Fence) error {
	if f.Run == 0 {
		return nil
	}
	var ok bool
	err := tx.QueryRow(ctx, `SELECT COALESCE(lease_run = $2 AND lease_until IS NOT NULL, false) FROM sources WHERE id = $1 FOR SHARE`, f.SourceID, f.Run).Scan(&ok)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !ok) {
		return ErrFenced
	}
	return err
}

func isUnique(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "23505"
}

func notFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func now() time.Time { return time.Now().UTC() }

// columns are those added to a table after it was first released.
var columns = []struct{ table, name, def string }{
	// Source ids a service or user token is limited to; empty means all.
	{"tokens", "sources", "text[] NOT NULL DEFAULT '{}'"},
	{"tokens", "expires_at", "timestamptz"},
	{"sources", "content_mode", "text NOT NULL DEFAULT 'full'"},
	// Failed runs since the last good one, and when the last of them ended.
	{"sources", "failures", "int NOT NULL DEFAULT 0"},
	{"sources", "failed_at", "timestamptz"},
	// What readers see of a document, digested (model.Document.VersionHash);
	// empty until a document is next written after this column was added.
	{"documents", "version_hash", "text NOT NULL DEFAULT ''"},
	// Each passage carries its document's update time and author, so search
	// can filter on them in the index. BackfillPassageMeta fills older rows
	// in small batches after start, outside this migration's lock.
	{"passages", "updated_at", "bigint NOT NULL DEFAULT 0"},
	{"passages", "author", "text NOT NULL DEFAULT ''"},
	// The words of text in scripts written without spaces, such as Japanese,
	// for the keyword index (package spaceless); empty for other text.
	// IndexSpaceless fills older rows.
	{"passages", "grams", "text NOT NULL DEFAULT ''"},
}

var indexes = []struct{ name, table, def string }{
	{"documents_source", "documents", "(source_id, external_id)"},
	// Finds the documents a person may read by their ACL tokens, so the
	// check of which sources a person can read in need not walk a source
	// whose documents they cannot read, document by document.
	{"documents_acl", "documents", "USING gin (acl)"},
	// Finds documents by url for lookups; most documents have one. A hash
	// index, because a url has no length limit and a btree entry does (about
	// 2.7 KB): one long url would fail its document's write, and this
	// index's creation on a database already holding one. The lookup checks
	// the tenant and the url itself on the rows it finds.
	{"documents_url_hash", "documents", "USING hash (url) WHERE url <> ''"},
	{"passages_document", "passages", "(document_id)"},
	{"sync_runs_source", "sync_runs", "(source_id, finished_at DESC)"},
	{"search_log_at", "search_log", "(tenant_id, at DESC)"},
	{"group_members_group", "group_members", "(source_id, grp)"},
	{"document_changes_tenant", "document_changes", "(tenant_id, xid, seq)"},
	{"document_changes_at", "document_changes", "(changed_at)"},
	// When a document last changed under a uri, for a read's answer: the max
	// changed_at under one (document_id, uri) is the last entry of its
	// range. The uri is indexed by its hash, which a read checks along with
	// the uri itself, since a uri has no length limit and a btree entry does
	// (about 2.7 KB). It replaces an index on (document_id, changed_at),
	// which left the read to visit every entry of the document under any uri.
	{"document_changes_document_uri", "document_changes", "(document_id, hashtextextended(uri, 0), changed_at)"},
}

// addMissing adds the columns and indexes the database lacks, asking the
// catalog first.
func addMissing(ctx context.Context, tx pgx.Tx) error {
	for _, c := range columns {
		var there bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_attribute
			WHERE attrelid = to_regclass($1) AND attname = $2 AND NOT attisdropped)`, c.table, c.name).Scan(&there); err != nil {
			return err
		}
		if there {
			continue
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s`, c.table, c.name, c.def)); err != nil {
			return err
		}
	}
	// Every table is locked before the first index is built, so a long build
	// is not thrown away for want of the next lock.
	var build, tables []string
	for _, ix := range indexes {
		var there bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_index JOIN pg_class c ON c.oid = indexrelid
			WHERE indrelid = to_regclass($1) AND c.relname = $2)`, ix.table, ix.name).Scan(&there); err != nil {
			return err
		}
		if !there {
			build = append(build, fmt.Sprintf(`CREATE INDEX %s ON %s %s`, ix.name, ix.table, ix.def))
			tables = append(tables, ix.table)
		}
	}
	if len(build) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `LOCK TABLE `+strings.Join(tables, ", ")+` IN SHARE ROW EXCLUSIVE MODE`); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, strings.Join(build, "; "))
	return err
}

// schema makes the tables and functions. Nothing in it locks a table that
// is already as it should be. ALTER TABLE ... ADD COLUMN IF NOT EXISTS and
// CREATE INDEX IF NOT EXISTS do lock it, even with nothing to add, so
// columns and indexes added to a released table go in the lists below.
const schema = `
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS tenants (
	id   text PRIMARY KEY,
	name text NOT NULL
);

CREATE TABLE IF NOT EXISTS tokens (
	id         text PRIMARY KEY,
	tenant_id  text NOT NULL REFERENCES tenants ON DELETE CASCADE,
	hash       bytea NOT NULL UNIQUE,
	kind       text NOT NULL,
	principal  text NOT NULL DEFAULT '',
	source_id  text NOT NULL DEFAULT '',
	label      text NOT NULL DEFAULT '',
	created_at timestamptz NOT NULL DEFAULT now(),
	revoked_at timestamptz
);

CREATE TABLE IF NOT EXISTS sources (
	id                text PRIMARY KEY,
	tenant_id         text NOT NULL REFERENCES tenants ON DELETE CASCADE,
	kind              text NOT NULL,
	name              text NOT NULL,
	config            jsonb NOT NULL DEFAULT '{}',
	cursor            text NOT NULL DEFAULT '',
	last_sync_at      timestamptz,
	last_error        text NOT NULL DEFAULT '',
	sync_requested_at timestamptz,
	lease_holder      text NOT NULL DEFAULT '',
	lease_run         bigint NOT NULL DEFAULT 0,
	lease_until       timestamptz,
	UNIQUE (tenant_id, name)
);

CREATE TABLE IF NOT EXISTS documents (
	id           text PRIMARY KEY,
	tenant_id    text NOT NULL REFERENCES tenants ON DELETE CASCADE,
	source_id    text NOT NULL REFERENCES sources ON DELETE CASCADE,
	external_id  text NOT NULL,
	title        text NOT NULL,
	url          text NOT NULL DEFAULT '',
	author       text NOT NULL DEFAULT '',
	updated_at   bigint NOT NULL DEFAULT 0,
	content_hash text NOT NULL,
	acl          text[] NOT NULL,
	body         text NOT NULL DEFAULT '',
	indexed_at   timestamptz NOT NULL DEFAULT now()
);

-- Passages carry the document's tenant, source, title and ACL so a search
-- index can filter without joins.
CREATE TABLE IF NOT EXISTS passages (
	id          bigserial PRIMARY KEY,
	tenant_id   text NOT NULL,
	document_id text NOT NULL REFERENCES documents ON DELETE CASCADE,
	source_id   text NOT NULL,
	ordinal     int NOT NULL,
	title       text NOT NULL,
	text        text NOT NULL,
	acl         text[] NOT NULL,
	model       text NOT NULL DEFAULT '',
	dims        int NOT NULL DEFAULT 0,
	embedding   vector
);

-- Settings Quarry keeps for itself, such as which upgrades have run.
CREATE TABLE IF NOT EXISTS quarry_meta (
	key   text PRIMARY KEY,
	value text NOT NULL
);

-- The last runs of each source, for status pages.
CREATE TABLE IF NOT EXISTS sync_runs (
	id          bigserial PRIMARY KEY,
	tenant_id   text NOT NULL REFERENCES tenants ON DELETE CASCADE,
	source_id   text NOT NULL REFERENCES sources ON DELETE CASCADE,
	started_at  timestamptz NOT NULL,
	finished_at timestamptz NOT NULL,
	error       text NOT NULL DEFAULT '',
	batches     int NOT NULL DEFAULT 0,
	upserted    int NOT NULL DEFAULT 0,
	unchanged   int NOT NULL DEFAULT 0,
	deleted     int NOT NULL DEFAULT 0,
	failed      int NOT NULL DEFAULT 0
);

-- Searches, kept for QUARRY_SEARCH_LOG_DAYS when the log is on.
CREATE TABLE IF NOT EXISTS search_log (
	id        bigserial PRIMARY KEY,
	tenant_id text NOT NULL REFERENCES tenants ON DELETE CASCADE,
	at        timestamptz NOT NULL,
	token_id  text NOT NULL DEFAULT '',
	principal text NOT NULL DEFAULT '',
	via       text NOT NULL DEFAULT '',
	query     text NOT NULL,
	mode      text NOT NULL DEFAULT '',
	filters   text NOT NULL DEFAULT '',
	results   int NOT NULL DEFAULT 0,
	took_ms   bigint NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS group_members (
	tenant_id text NOT NULL REFERENCES tenants ON DELETE CASCADE,
	source_id text NOT NULL REFERENCES sources ON DELETE CASCADE,
	grp       text NOT NULL,
	email     text NOT NULL,
	PRIMARY KEY (tenant_id, email, grp, source_id)
);

CREATE TABLE IF NOT EXISTS people (
	tenant_id text NOT NULL REFERENCES tenants ON DELETE CASCADE,
	email     text NOT NULL,
	name      text NOT NULL,
	PRIMARY KEY (tenant_id, email)
);

CREATE TABLE IF NOT EXISTS secrets (
	tenant_id  text NOT NULL REFERENCES tenants ON DELETE CASCADE,
	name       text NOT NULL,
	nonce      bytea NOT NULL,
	ciphertext bytea NOT NULL,
	PRIMARY KEY (tenant_id, name)
);

CREATE TABLE IF NOT EXISTS partitions (
	tenant_id text NOT NULL REFERENCES tenants ON DELETE CASCADE,
	partition text NOT NULL,
	email     text NOT NULL,
	PRIMARY KEY (tenant_id, partition)
);

-- Replaced by documents_url_hash.
DROP INDEX IF EXISTS documents_url;

-- The change log: an entry for every document written, whose ACL changed,
-- or removed, kept for QUARRY_CHANGES_KEEP_DAYS. An entry says only that
-- the uri changed then: a read answers it from the document's state at the
-- time of the read (see Store.Changes), so the log's order, which need not
-- be the order writes committed in, never makes it report an older state.
-- The trigger below writes it, so every write path is in it, cascades from
-- sources and tenants included. No foreign keys: a tenant's or source's
-- removals are logged as it goes, and a reference to it would refuse them.
-- xid is the writing transaction, which orders reads (see
-- store.ChangeCursor).
--
-- Builds before the log was released kept each entry's hash and ACL; their
-- log is dropped and started again.
DO $do$
BEGIN
	IF EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('document_changes')
			AND attname = 'content_hash' AND NOT attisdropped) THEN
		DROP TABLE document_changes;
	END IF;
END
$do$;
CREATE TABLE IF NOT EXISTS document_changes (
	seq         bigserial PRIMARY KEY,
	xid         xid8 NOT NULL DEFAULT pg_current_xact_id(),
	tenant_id   text NOT NULL,
	source_id   text NOT NULL,
	document_id text NOT NULL,
	uri         text NOT NULL,
	changed_at  bigint NOT NULL
);
-- Replaced by document_changes_document_uri.
DROP INDEX IF EXISTS document_changes_document;

-- Each tenant's highest entry pruned (see Store.PruneChanges).
CREATE TABLE IF NOT EXISTS document_changes_pruned (
	tenant_id text PRIMARY KEY,
	xid       xid8 NOT NULL,
	seq       bigint NOT NULL
);

-- The log's id, in every cursor (see store.ChangeCursor). checkLog gives
-- it a new one when the database was restored or moved.
INSERT INTO quarry_meta (key, value) VALUES ('change_log.id', replace(gen_random_uuid()::text, '-', ''))
	ON CONFLICT (key) DO NOTHING;

-- One row of the log per document written, unless only what readers do
-- not see changed: version_hash covers what they see, so a document
-- indexed anew (an upgrade's rewrite, a new embedding model) logs nothing.
-- A document stored before version_hash existed has none; the write that
-- first fills it in logs only if a field readers see changed (title, url,
-- author, update time, text), since the hash it gets is new whether or not
-- anything changed. An index-only document keeps no text to compare, so
-- its first fill logs a change of its text only along with one of those.
-- A new url logs both uris (the old one is answered as lookup answers it,
-- removed when no document has it). Times are the write's own (not its
-- transaction's start), rounded up to the next second, so a change is
-- never dated before it happened (a client compares them with times it
-- took itself). search_path is fixed to the schema's, so a session with
-- another one still finds the table.
CREATE OR REPLACE FUNCTION quarry_log_document_change() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $fn$
DECLARE
	at bigint := ceil(extract(epoch FROM clock_timestamp()))::bigint;
	old_uri text;
	new_uri text;
	seen_changed boolean := false;
BEGIN
	IF TG_OP <> 'INSERT' THEN
		old_uri := COALESCE(NULLIF(OLD.url, ''), OLD.id);
	END IF;
	IF TG_OP <> 'DELETE' THEN
		new_uri := COALESCE(NULLIF(NEW.url, ''), NEW.id);
	END IF;
	IF TG_OP = 'DELETE' OR (TG_OP = 'UPDATE' AND old_uri IS DISTINCT FROM new_uri) THEN
		INSERT INTO document_changes (tenant_id, source_id, document_id, uri, changed_at)
		VALUES (OLD.tenant_id, OLD.source_id, OLD.id, old_uri, at);
	END IF;
	IF TG_OP = 'UPDATE' AND OLD.version_hash IS DISTINCT FROM NEW.version_hash THEN
		IF OLD.version_hash <> '' THEN
			seen_changed := true;
		ELSE
			seen_changed := OLD.title IS DISTINCT FROM NEW.title OR OLD.author IS DISTINCT FROM NEW.author
				OR OLD.updated_at IS DISTINCT FROM NEW.updated_at OR OLD.body IS DISTINCT FROM NEW.body;
		END IF;
	END IF;
	IF TG_OP = 'INSERT' OR (TG_OP = 'UPDATE' AND (old_uri IS DISTINCT FROM new_uri
			OR seen_changed OR OLD.acl IS DISTINCT FROM NEW.acl)) THEN
		INSERT INTO document_changes (tenant_id, source_id, document_id, uri, changed_at)
		VALUES (NEW.tenant_id, NEW.source_id, NEW.id, new_uri, at);
	END IF;
	RETURN NULL;
END
$fn$;

`

// afterSchema runs once every table, column and index is there.
const afterSchema = `
-- Created once; the function above is replaced in place on later starts,
-- which takes no lock on documents.
DO $do$
BEGIN
	IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = 'documents'::regclass AND tgname = 'documents_log_change') THEN
		CREATE TRIGGER documents_log_change AFTER INSERT OR UPDATE OR DELETE ON documents
			FOR EACH ROW EXECUTE FUNCTION quarry_log_document_change();
	END IF;
END
$do$;

-- The outbox fed a search index kept outside Postgres (Typesense), which
-- Quarry no longer has; installs that ran it drop its tables here.
DROP TABLE IF EXISTS outbox;
DROP TABLE IF EXISTS outbox_failed;
`
