package sqlite

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// Tenants, tokens, sources, sync leases, groups, people, partitions and
// secrets: the same records and rules as package store, in one file.

func hashToken(secret string) []byte {
	h := sha256.Sum256([]byte(secret))
	return h[:]
}

func randomID(prefix string, n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return prefix + hex.EncodeToString(b)
}

// plain runs a write that touches no passages.
func (db *DB) plain(ctx context.Context, query string, args ...any) (sql.Result, error) {
	var res sql.Result
	err := db.write(ctx, func(tx *sql.Tx, _ *change) error {
		var err error
		res, err = tx.ExecContext(ctx, query, args...)
		return err
	})
	return res, err
}

// EnsureTenant creates the tenant if it does not exist.
func (db *DB) EnsureTenant(ctx context.Context, id, name string) error {
	_, err := db.plain(ctx, `INSERT INTO tenants (id, name) VALUES (?, ?) ON CONFLICT (id) DO NOTHING`, id, name)
	return err
}

// CreateToken stores a new token and returns its secret, shown only once.
func (db *DB) CreateToken(ctx context.Context, t model.Token) (model.Token, string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return t, "", err
	}
	secret := store.TokenPrefix + base64.RawURLEncoding.EncodeToString(b)
	t, err := db.insertToken(ctx, t, secret, false)
	return t, secret, err
}

// ImportToken stores a token whose secret the caller chose. Importing the
// same secret again returns the existing token; a labelled import revokes
// the tenant's other tokens of its kind and label, as in package store.
func (db *DB) ImportToken(ctx context.Context, t model.Token, secret string) (model.Token, error) {
	return db.insertToken(ctx, t, secret, true)
}

func (db *DB) insertToken(ctx context.Context, t model.Token, secret string, replace bool) (model.Token, error) {
	t.ID = randomID("tok_", 8)
	forever := t.ExpiresAt == nil
	t.Principal = strings.ToLower(strings.TrimSpace(t.Principal))
	var created int64
	var expires sql.NullInt64
	var sources string
	err := db.write(ctx, func(tx *sql.Tx, _ *change) error {
		var tenant, kind string
		var revoked bool
		if err := tx.QueryRowContext(ctx, `
			INSERT INTO tokens (id, tenant_id, hash, kind, principal, source_id, label, created_at, sources, expires_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (hash) DO UPDATE SET hash = excluded.hash
			RETURNING id, tenant_id, kind, revoked_at IS NOT NULL, created_at, sources, expires_at`,
			t.ID, t.TenantID, hashToken(secret), string(t.Kind), t.Principal, t.SourceID, t.Label, nowMS(), list(t.Sources), expiryMS(t.ExpiresAt),
		).Scan(&t.ID, &tenant, &kind, &revoked, &created, &sources, &expires); err != nil {
			return err
		}
		t.ExpiresAt = expiryTime(expires)
		if err := store.CheckReimport(t, tenant, kind, revoked, forever); err != nil {
			return err
		}
		if !replace || t.Label == "" {
			return nil
		}
		_, err := tx.ExecContext(ctx, `
			UPDATE tokens SET revoked_at = ?
			WHERE tenant_id = ? AND kind = ? AND label = ? AND id <> ? AND revoked_at IS NULL`,
			nowMS(), t.TenantID, string(t.Kind), t.Label, t.ID)
		return err
	})
	t.CreatedAt = time.UnixMilli(created).UTC()
	if err == nil {
		t.Sources, err = parseList(sources)
	}
	return t, err
}

func expiryMS(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UnixMilli()
}

func expiryTime(ms sql.NullInt64) *time.Time {
	if !ms.Valid {
		return nil
	}
	return new(time.UnixMilli(ms.Int64).UTC())
}

func parseList(s string) ([]string, error) {
	var out []string
	if err := json.Unmarshal([]byte(s), &out); err != nil {
		return nil, fmt.Errorf("sqlite: token sources: %w", err)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// LookupToken finds an unrevoked token by its secret.
func (db *DB) LookupToken(ctx context.Context, secret string) (model.Token, error) {
	var t model.Token
	var kind, sources string
	var created int64
	var expires sql.NullInt64
	err := db.r.QueryRowContext(ctx, `
		SELECT id, tenant_id, kind, principal, source_id, label, created_at, sources, expires_at
		FROM tokens WHERE hash = ? AND revoked_at IS NULL`, hashToken(secret),
	).Scan(&t.ID, &t.TenantID, &kind, &t.Principal, &t.SourceID, &t.Label, &created, &sources, &expires)
	t.Kind = model.TokenKind(kind)
	t.CreatedAt, t.ExpiresAt = time.UnixMilli(created).UTC(), expiryTime(expires)
	if err == nil && t.Expired(time.Now()) {
		return model.Token{}, store.ErrExpired
	}
	if err == nil {
		t.Sources, err = parseList(sources)
	}
	return t, notFound(err)
}

func (db *DB) ListTokens(ctx context.Context, tenantID string) ([]model.Token, error) {
	rows, err := db.r.QueryContext(ctx, `
		SELECT id, kind, principal, source_id, label, created_at, sources, expires_at FROM tokens
		WHERE tenant_id = ? AND revoked_at IS NULL ORDER BY created_at, id`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.Token
	for rows.Next() {
		var t model.Token
		var kind, sources string
		var created int64
		var expires sql.NullInt64
		if err := rows.Scan(&t.ID, &kind, &t.Principal, &t.SourceID, &t.Label, &created, &sources, &expires); err != nil {
			return nil, err
		}
		var err error
		if t.Sources, err = parseList(sources); err != nil {
			return nil, err
		}
		t.Kind = model.TokenKind(kind)
		t.TenantID = tenantID
		t.CreatedAt, t.ExpiresAt = time.UnixMilli(created).UTC(), expiryTime(expires)
		out = append(out, t)
	}
	return out, rows.Err()
}

func (db *DB) RevokeToken(ctx context.Context, tenantID, id string) error {
	return affected(db.plain(ctx, `UPDATE tokens SET revoked_at = ? WHERE tenant_id = ? AND id = ? AND revoked_at IS NULL`, nowMS(), tenantID, id))
}

// sourceCols takes the current time as its first parameter.
const sourceCols = `id, tenant_id, kind, name, config, cursor, last_sync_at, last_error,
	lease_until IS NOT NULL AND lease_until > ?, sync_requested_at IS NOT NULL, content_mode`

func scanSource(row interface{ Scan(...any) error }) (model.Source, error) {
	var src model.Source
	var cfg string
	var last sql.NullInt64
	var mode string
	err := row.Scan(&src.ID, &src.TenantID, &src.Kind, &src.Name, &cfg, &src.Cursor,
		&last, &src.LastError, &src.Syncing, &src.SyncRequested, &mode)
	src.ContentMode = model.ContentMode(mode)
	src.Config = json.RawMessage(cfg)
	src.LastSyncAt = msTime(last)
	return src, err
}

// CreateSource adds a source. Names are unique in a tenant.
func (db *DB) CreateSource(ctx context.Context, src model.Source) (model.Source, error) {
	if src.ID == "" {
		src.ID = randomID("src_", 6)
	}
	if len(src.Config) == 0 {
		src.Config = json.RawMessage("{}")
	}
	if src.ContentMode == "" {
		src.ContentMode = model.Full
	}
	_, err := db.plain(ctx, `INSERT INTO sources (id, tenant_id, kind, name, config, content_mode, sync_requested_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		src.ID, src.TenantID, src.Kind, src.Name, string(src.Config), string(src.ContentMode), nowMS())
	if isUnique(err) {
		return src, store.ErrConflict
	}
	if err != nil {
		return src, err
	}
	return db.GetSource(ctx, src.TenantID, src.ID)
}

func (db *DB) GetSource(ctx context.Context, tenantID, id string) (model.Source, error) {
	src, err := scanSource(db.r.QueryRowContext(ctx, `SELECT `+sourceCols+` FROM sources WHERE tenant_id = ? AND id = ?`, nowMS(), tenantID, id))
	return src, notFound(err)
}

func (db *DB) ListSources(ctx context.Context, tenantID string) ([]model.Source, error) {
	return db.sources(ctx, `SELECT `+sourceCols+` FROM sources WHERE tenant_id = ? ORDER BY name`, nowMS(), tenantID)
}

func (db *DB) sources(ctx context.Context, query string, args ...any) ([]model.Source, error) {
	rows, err := db.r.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.Source
	for rows.Next() {
		src, err := scanSource(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, src)
	}
	return out, rows.Err()
}

// UpdateSource replaces a source's name and config, and with resync
// starts it over; see store.Backend. As in Postgres, group members the
// source may no longer define go in the same transaction, and a push
// source's lease ends when its name or config changes.
func (db *DB) UpdateSource(ctx context.Context, tenantID, id, name string, config json.RawMessage, resync bool) (model.Source, error) {
	if len(config) == 0 {
		config = json.RawMessage("{}")
	}
	r := 0
	if resync {
		r = 1
	}
	err := db.write(ctx, func(tx *sql.Tx, _ *change) error {
		res, err := tx.ExecContext(ctx, `UPDATE sources SET name = ?3, config = ?4,
				cursor = CASE WHEN ?5 THEN '' ELSE cursor END,
				lease_run = CASE WHEN ?5 OR (kind = 'push' AND (name <> ?3 OR config <> ?4)) THEN lease_run + 1 ELSE lease_run END,
				lease_until = CASE WHEN ?5 OR (kind = 'push' AND (name <> ?3 OR config <> ?4)) THEN NULL ELSE lease_until END,
				lease_holder = CASE WHEN ?5 OR (kind = 'push' AND (name <> ?3 OR config <> ?4)) THEN '' ELSE lease_holder END,
				sync_requested_at = CASE WHEN ?5 AND kind <> 'push' THEN COALESCE(sync_requested_at, ?6) ELSE sync_requested_at END,
				failures = CASE WHEN ?5 THEN 0 ELSE failures END,
				failed_at = CASE WHEN ?5 THEN NULL ELSE failed_at END
			WHERE tenant_id = ?1 AND id = ?2`, tenantID, id, name, string(config), r, nowMS())
		if err := affected(res, err); err != nil {
			return err
		}
		src, err := scanSource(tx.QueryRowContext(ctx, `SELECT `+sourceCols+` FROM sources WHERE id = ?`, nowMS(), id))
		if err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `SELECT DISTINCT grp FROM group_members WHERE source_id = ?`, id)
		if err != nil {
			return err
		}
		var gone []string
		for rows.Next() {
			var g string
			if err := rows.Scan(&g); err != nil {
				rows.Close()
				return err
			}
			if !model.MayDefineGroup(src, g) {
				gone = append(gone, g)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(gone) > 0 {
			_, err = tx.ExecContext(ctx, `DELETE FROM group_members WHERE source_id = ? AND grp IN (SELECT value FROM json_each(?))`, id, list(gone))
		}
		return err
	})
	if isUnique(err) {
		return model.Source{}, store.ErrConflict
	}
	if err != nil {
		return model.Source{}, err
	}
	return db.GetSource(ctx, tenantID, id)
}

// DeleteSource removes a source and everything it brought in. Its documents
// go a chunk per transaction, so other writes go on between them; each takes
// its passages with it (the foreign key's cascade, and the trigger for their
// keyword index entries), so a delete stopped part way never leaves a
// document without its passages, which a later sync would take to be
// unchanged. If it stops part way it can be run again.
func (db *DB) DeleteSource(ctx context.Context, tenantID, id string) error {
	err := db.inChunks(ctx, func(tx *sql.Tx, ch *change) (int, error) {
		docs, err := sourceDocuments(ctx, tx, tenantID, id, deleteChunk)
		if err != nil || len(docs) == 0 {
			return 0, err
		}
		ch.remove(docs...)
		_, err = tx.ExecContext(ctx, `DELETE FROM documents WHERE id IN (SELECT value FROM json_each(?))`, list(docs))
		return len(docs), err
	})
	if err != nil {
		return err
	}
	return db.write(ctx, func(tx *sql.Tx, ch *change) error {
		// Whatever a sync wrote meanwhile: the foreign key's cascade
		// removes it with the source.
		docs, err := sourceDocuments(ctx, tx, tenantID, id, -1)
		if err != nil {
			return err
		}
		ch.remove(docs...)
		return affected(tx.ExecContext(ctx, `DELETE FROM sources WHERE tenant_id = ? AND id = ?`, tenantID, id))
	})
}

// sourceDocuments lists up to limit (-1: all) documents of a source,
// whatever tenant they were written under.
func sourceDocuments(ctx context.Context, tx *sql.Tx, tenantID, id string, limit int) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT d.id FROM documents d JOIN sources s ON s.id = d.source_id
		WHERE s.tenant_id = ? AND s.id = ? LIMIT ?`, tenantID, id, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var docs []string
	for rows.Next() {
		var doc string
		if err := rows.Scan(&doc); err != nil {
			return nil, err
		}
		docs = append(docs, doc)
	}
	return docs, rows.Err()
}

// deleteChunk is how many rows a large delete removes per transaction:
// search log entries, or documents with all their passages.
var deleteChunk = 1000

// inChunks runs fn, each time in its own write, until it removes fewer
// than deleteChunk rows.
func (db *DB) inChunks(ctx context.Context, fn func(tx *sql.Tx, ch *change) (int, error)) error {
	for {
		var n int
		if err := db.write(ctx, func(tx *sql.Tx, ch *change) error {
			var err error
			n, err = fn(tx, ch)
			return err
		}); err != nil {
			return err
		}
		if n < deleteChunk {
			return nil
		}
	}
}

// DocumentCounts returns how many documents each source holds.
func (db *DB) DocumentCounts(ctx context.Context, tenantID string) (map[string]int64, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT source_id, count(*) FROM documents WHERE tenant_id = ? GROUP BY source_id`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var id string
		var n int64
		if err := rows.Scan(&id, &n); err != nil {
			return nil, err
		}
		out[id] = n
	}
	return out, rows.Err()
}

// ReadableSources returns the sources, among those listed (all when among
// is nil), in which some document has one of tokens in its ACL. It works
// in two steps, as Postgres does (see store.ReadableProbe): up to
// store.ReadableProbe documents of each source first, then the sources
// left over through document_acl_token, by token.
func (db *DB) ReadableSources(ctx context.Context, tenantID string, tokens, among []string) (map[string]bool, error) {
	out := map[string]bool{}
	if len(tokens) == 0 || (among != nil && len(among) == 0) {
		return out, nil
	}
	collect := func(rows *sql.Rows, err error) error {
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			out[id] = true
		}
		return rows.Err()
	}
	all := 0
	if among == nil {
		all = 1
	}
	rows, err := db.r.QueryContext(ctx, `SELECT id FROM sources
		WHERE tenant_id = ?1 AND (?3 OR id IN (SELECT value FROM json_each(?2)))`, tenantID, list(among), all)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// ids are this tenant's sources, so their documents are too.
	if err := collect(db.r.QueryContext(ctx, `SELECT s.value FROM json_each(?1) s
		WHERE EXISTS (SELECT 1 FROM (SELECT d.id FROM documents d WHERE d.source_id = s.value
		    LIMIT ?3) f
		  JOIN document_acl a ON a.document_id = f.id AND a.token IN (SELECT value FROM json_each(?2)))`,
		list(ids), list(tokens), store.ReadableProbe)); err != nil {
		return nil, err
	}
	var rest []string
	for _, id := range ids {
		if !out[id] {
			rest = append(rest, id)
		}
	}
	if len(rest) == 0 {
		return out, nil
	}
	// CROSS JOIN keeps document_acl first: SQLite looks the tokens up in
	// document_acl_token rather than walking each source's documents.
	err = collect(db.r.QueryContext(ctx, `SELECT DISTINCT d.source_id
		FROM document_acl a CROSS JOIN documents d
		WHERE a.token IN (SELECT value FROM json_each(?1)) AND d.id = a.document_id
		  AND d.source_id IN (SELECT value FROM json_each(?2))`, list(tokens), list(rest)))
	return out, err
}

// RequestSync asks for a run as soon as the server is free; see
// store.Backend.
func (db *DB) RequestSync(ctx context.Context, tenantID, id string, now bool) error {
	return affected(db.plain(ctx, `UPDATE sources SET sync_requested_at = COALESCE(sync_requested_at, ?),
			failures = CASE WHEN ? THEN 0 ELSE failures END
		WHERE tenant_id = ? AND id = ?`, nowMS(), now, tenantID, id))
}

// DueSources lists sources to sync now, by the same rules as Postgres (see
// store.Store.DueSources).
func (db *DB) DueSources(ctx context.Context, interval time.Duration) ([]model.Source, error) {
	now := nowMS()
	iv, retry := interval.Milliseconds(), store.RetryAfter.Milliseconds()
	return db.sources(ctx, `
		SELECT `+sourceCols+` FROM sources
		WHERE kind <> 'push'
		  AND (lease_until < ? OR (lease_until IS NULL AND CASE WHEN failures = 0
		    THEN sync_requested_at IS NOT NULL OR last_sync_at IS NULL OR last_sync_at < ?
		    ELSE failed_at < ? - min(?, ? * (1 << (min(failures, 30) - 1))) END))
		ORDER BY sync_requested_at IS NULL, sync_requested_at, last_sync_at IS NOT NULL, last_sync_at`,
		now, now, now-iv, now, iv, retry)
}

// BeginSync takes the source's lease for ttl. It returns the run's fence,
// or ErrFenced when another run holds the lease.
func (db *DB) BeginSync(ctx context.Context, sourceID, holder string, ttl time.Duration) (store.Fence, string, error) {
	var run int64
	var cursor string
	err := db.write(ctx, func(tx *sql.Tx, _ *change) error {
		now := nowMS()
		return tx.QueryRowContext(ctx, `
			UPDATE sources SET lease_holder = ?, lease_run = lease_run + 1,
				lease_until = ?, sync_requested_at = NULL
			WHERE id = ? AND (lease_until IS NULL OR lease_until < ?)
			RETURNING lease_run, cursor`, holder, now+ttl.Milliseconds(), sourceID, now).Scan(&run, &cursor)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return store.Fence{}, "", store.ErrFenced
	}
	return store.Fence{SourceID: sourceID, Run: run}, cursor, err
}

func (db *DB) fenced(ctx context.Context, query string, args ...any) error {
	err := affected(db.plain(ctx, query, args...))
	if errors.Is(err, store.ErrNotFound) {
		return store.ErrFenced
	}
	return err
}

// RenewSync extends a run's lease; ErrFenced means it was lost.
func (db *DB) RenewSync(ctx context.Context, f store.Fence, ttl time.Duration) error {
	return db.fenced(ctx, `UPDATE sources SET lease_until = ? WHERE id = ? AND lease_run = ? AND lease_until IS NOT NULL`,
		nowMS()+ttl.Milliseconds(), f.SourceID, f.Run)
}

// SaveCursor records progress for a run that still holds its lease.
func (db *DB) SaveCursor(ctx context.Context, f store.Fence, cursor string) error {
	return db.fenced(ctx, `UPDATE sources SET cursor = ? WHERE id = ? AND lease_run = ? AND lease_until IS NOT NULL`,
		cursor, f.SourceID, f.Run)
}

// EndSync releases the lease and records the outcome.
func (db *DB) EndSync(ctx context.Context, f store.Fence, runErr error) error {
	msg := ""
	if runErr != nil {
		msg = runErr.Error()
	}
	now := nowMS()
	_, err := db.plain(ctx, `UPDATE sources SET lease_until = NULL, lease_holder = '',
			last_sync_at = CASE WHEN ?1 = '' THEN ?2 ELSE last_sync_at END, last_error = ?1,
			failures = CASE WHEN ?1 = '' THEN 0 ELSE failures + 1 END,
			failed_at = CASE WHEN ?1 = '' THEN NULL ELSE ?2 END
		WHERE id = ?3 AND lease_run = ?4`, msg, now, f.SourceID, f.Run)
	return err
}

// StopSync releases the lease of a run its server stopped; see
// store.Backend.
func (db *DB) StopSync(ctx context.Context, f store.Fence) error {
	_, err := db.plain(ctx, `UPDATE sources SET lease_until = NULL, lease_holder = '', sync_requested_at = COALESCE(sync_requested_at, ?)
		WHERE id = ? AND lease_run = ?`, nowMS(), f.SourceID, f.Run)
	return err
}

// RecordPush marks a push source as fresh.
func (db *DB) RecordPush(ctx context.Context, sourceID string) error {
	_, err := db.plain(ctx, `UPDATE sources SET last_sync_at = ?, last_error = '' WHERE id = ?`, nowMS(), sourceID)
	return err
}

// SetGroup replaces what one source says about a group's members.
func (db *DB) SetGroup(ctx context.Context, f store.Fence, tenantID, sourceID, group string, emails []string) error {
	norm := make([]string, 0, len(emails))
	for _, e := range emails {
		if e = acl.NormalizeEmail(e); e != "" {
			norm = append(norm, e)
		}
	}
	return db.write(ctx, func(tx *sql.Tx, _ *change) error {
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM group_members WHERE source_id = ? AND grp = ? AND email NOT IN (SELECT value FROM json_each(?))`,
			sourceID, group, list(norm)); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO group_members (tenant_id, source_id, grp, email)
			SELECT ?, ?, ?, value FROM json_each(?)`, tenantID, sourceID, group, list(norm))
		return err
	})
}

// GroupsOf returns the group tokens a person belongs to, from any source.
func (db *DB) GroupsOf(ctx context.Context, tenantID, email string) ([]string, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT DISTINCT grp FROM group_members WHERE tenant_id = ? AND email = ? ORDER BY grp`,
		tenantID, acl.NormalizeEmail(email))
	if err != nil {
		return nil, err
	}
	return groupRows(rows)
}

// GroupsGrantedIn returns those of the groups that the ACL of at least
// one of the tenant's documents in the listed sources holds, sorted; see
// store.Backend. document_acl's token index finds them.
func (db *DB) GroupsGrantedIn(ctx context.Context, tenantID string, groups, sourceIDs []string) ([]string, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT DISTINCT g.value FROM json_each(?2) g
		WHERE EXISTS (SELECT 1 FROM document_acl a JOIN documents d ON d.id = a.document_id
			WHERE a.token = g.value AND d.source_id IN (SELECT value FROM json_each(?3)) AND d.tenant_id = ?1)
		ORDER BY 1`, tenantID, list(groups), list(sourceIDs))
	if err != nil {
		return nil, err
	}
	return groupRows(rows)
}

func groupRows(rows *sql.Rows) ([]string, error) {
	defer rows.Close()
	var out []string
	for rows.Next() {
		var g string
		if err := rows.Scan(&g); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// SetPerson records a display name.
func (db *DB) SetPerson(ctx context.Context, tenantID, email, name string) error {
	_, err := db.plain(ctx, `INSERT INTO people (tenant_id, email, name) VALUES (?, ?, ?)
		ON CONFLICT (tenant_id, email) DO UPDATE SET name = excluded.name`, tenantID, acl.NormalizeEmail(email), name)
	return err
}

// SetPartition binds a memory partition to a person.
func (db *DB) SetPartition(ctx context.Context, tenantID, partition, email string) error {
	_, err := db.plain(ctx, `INSERT INTO partitions (tenant_id, partition, email) VALUES (?, ?, ?)
		ON CONFLICT (tenant_id, partition) DO UPDATE SET email = excluded.email`, tenantID, partition, acl.NormalizeEmail(email))
	return err
}

// PartitionEmail returns the person bound to a memory partition.
func (db *DB) PartitionEmail(ctx context.Context, tenantID, partition string) (string, error) {
	var email string
	err := db.r.QueryRowContext(ctx, `SELECT email FROM partitions WHERE tenant_id = ? AND partition = ?`, tenantID, partition).Scan(&email)
	return email, notFound(err)
}

// PutSecret stores an encrypted secret.
func (db *DB) PutSecret(ctx context.Context, tenantID, name string, nonce, ciphertext []byte) error {
	_, err := db.plain(ctx, `INSERT INTO secrets (tenant_id, name, nonce, ciphertext) VALUES (?, ?, ?, ?)
		ON CONFLICT (tenant_id, name) DO UPDATE SET nonce = excluded.nonce, ciphertext = excluded.ciphertext`, tenantID, name, nonce, ciphertext)
	return err
}

func (db *DB) GetSecret(ctx context.Context, tenantID, name string) (nonce, ciphertext []byte, err error) {
	err = db.r.QueryRowContext(ctx, `SELECT nonce, ciphertext FROM secrets WHERE tenant_id = ? AND name = ?`, tenantID, name).Scan(&nonce, &ciphertext)
	return nonce, ciphertext, notFound(err)
}

func (db *DB) DeleteSecret(ctx context.Context, tenantID, name string) error {
	return affected(db.plain(ctx, `DELETE FROM secrets WHERE tenant_id = ? AND name = ?`, tenantID, name))
}

func (db *DB) SecretNames(ctx context.Context, tenantID string) ([]string, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT name FROM secrets WHERE tenant_id = ? ORDER BY name`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}
