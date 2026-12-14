// Package store keeps Quarry's records in Postgres: tenants, tokens,
// sources and their sync state, documents and their passages, group
// memberships, people, secrets and memory partitions. Postgres is the source
// of truth; a search index outside it (Typesense) is a copy that can be
// rebuilt from here, fed through the outbox table.
package store

import (
	"context"
	"errors"
	"fmt"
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

type Store struct {
	Pool *pgxpool.Pool
	// Outbox records every document change for a search index outside
	// Postgres to copy. Off when Postgres is the search index.
	Outbox bool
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
-- filter on them in the index. Added later; filled once from documents.
DO $$
BEGIN
	IF NOT EXISTS (SELECT 1 FROM information_schema.columns
	               WHERE table_schema = current_schema() AND table_name = 'passages' AND column_name = 'updated_at') THEN
		ALTER TABLE passages ADD COLUMN updated_at bigint NOT NULL DEFAULT 0,
		                     ADD COLUMN author text NOT NULL DEFAULT '';
		UPDATE passages p SET updated_at = d.updated_at, author = d.author
		FROM documents d WHERE d.id = p.document_id AND (d.updated_at <> 0 OR d.author <> '');
	END IF;
END $$;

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

-- Documents whose search copy is out of date. A search index outside
-- Postgres drains it; Postgres's own index needs none.
-- Documents an external index refused while others in their batch went
-- through; kept for inspection, cleared by a rebuild.
CREATE TABLE IF NOT EXISTS outbox_failed (
	document_id text PRIMARY KEY,
	tenant_id   text NOT NULL,
	error       text NOT NULL,
	failed_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox (
	id          bigserial PRIMARY KEY,
	tenant_id   text NOT NULL,
	document_id text NOT NULL,
	created_at  timestamptz NOT NULL DEFAULT now()
);

`
