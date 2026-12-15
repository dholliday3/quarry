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

func migrate(ctx context.Context, conn *pgx.Conn) error {
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrationLock); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, schema); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
		return nil
	})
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
	err := tx.QueryRow(ctx, `SELECT COALESCE(lease_run = $2 AND lease_until > now(), false) FROM sources WHERE id = $1 FOR SHARE`, f.SourceID, f.Run).Scan(&ok)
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

-- Source ids a service or user token is limited to; empty means all.
ALTER TABLE tokens ADD COLUMN IF NOT EXISTS sources text[] NOT NULL DEFAULT '{}';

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

ALTER TABLE sources ADD COLUMN IF NOT EXISTS content_mode text NOT NULL DEFAULT 'full';
-- Failed runs since the last good one, and when the last of them ended.
ALTER TABLE sources ADD COLUMN IF NOT EXISTS failures int NOT NULL DEFAULT 0;
ALTER TABLE sources ADD COLUMN IF NOT EXISTS failed_at timestamptz;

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
CREATE INDEX IF NOT EXISTS documents_source ON documents (source_id, external_id);
-- Finds the documents a person may read by their ACL tokens, so the check
-- of which sources a person can read in need not walk a source whose
-- documents they cannot read, document by document.
CREATE INDEX IF NOT EXISTS documents_acl ON documents USING gin (acl);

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
CREATE INDEX IF NOT EXISTS passages_document ON passages (document_id);
-- Each passage carries its document's update time and author, so search can
-- filter on them in the index. Added later: BackfillPassageMeta fills older
-- rows in small batches after start, outside this migration's lock.
ALTER TABLE passages ADD COLUMN IF NOT EXISTS updated_at bigint NOT NULL DEFAULT 0;
ALTER TABLE passages ADD COLUMN IF NOT EXISTS author text NOT NULL DEFAULT '';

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
CREATE INDEX IF NOT EXISTS sync_runs_source ON sync_runs (source_id, finished_at DESC);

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
CREATE INDEX IF NOT EXISTS search_log_at ON search_log (tenant_id, at DESC);

CREATE TABLE IF NOT EXISTS group_members (
	tenant_id text NOT NULL REFERENCES tenants ON DELETE CASCADE,
	source_id text NOT NULL REFERENCES sources ON DELETE CASCADE,
	grp       text NOT NULL,
	email     text NOT NULL,
	PRIMARY KEY (tenant_id, email, grp, source_id)
);
CREATE INDEX IF NOT EXISTS group_members_group ON group_members (source_id, grp);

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

-- The outbox fed a search index kept outside Postgres (Typesense), which
-- Quarry no longer has; installs that ran it drop its tables here.
DROP TABLE IF EXISTS outbox;
DROP TABLE IF EXISTS outbox_failed;
`
