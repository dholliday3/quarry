package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dholliday3/quarry/model"
)

// TokenPrefix starts every API token, so leaked tokens are easy to spot.
const TokenPrefix = "qry_"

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

// EnsureTenant creates the tenant if it does not exist.
func (s *Store) EnsureTenant(ctx context.Context, id, name string) error {
	_, err := s.Pool.Exec(ctx, `INSERT INTO tenants (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING`, id, name)
	return err
}

// CreateToken stores a new token and returns its secret, shown only once.
func (s *Store) CreateToken(ctx context.Context, t model.Token) (model.Token, string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return t, "", err
	}
	secret := TokenPrefix + base64.RawURLEncoding.EncodeToString(b)
	t, err := s.insertToken(ctx, t, secret, false)
	return t, secret, err
}

// ImportToken stores a token whose secret the caller chose, such as the
// admin token from QUARRY_ADMIN_TOKEN. Importing the same secret again
// returns the existing token. When t has a label, the tenant's other
// unrevoked tokens of its kind and label are revoked in the same
// transaction, so a changed QUARRY_ADMIN_TOKEN replaces the old one rather
// than adding a second.
func (s *Store) ImportToken(ctx context.Context, t model.Token, secret string) (model.Token, error) {
	return s.insertToken(ctx, t, secret, true)
}

func (s *Store) insertToken(ctx context.Context, t model.Token, secret string, replace bool) (model.Token, error) {
	t.ID = randomID("tok_", 8)
	forever := t.ExpiresAt == nil
	t.Principal = strings.ToLower(strings.TrimSpace(t.Principal))
	err := s.Tx(ctx, func(tx pgx.Tx) error {
		if replace && t.Label != "" {
			// Under READ COMMITTED two imports with different secrets
			// cannot see each other's new row, so each would revoke only
			// older tokens and both would stay valid. Taking this lock
			// first makes the second wait and then revoke the first.
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1::text || ':' || $2::text))`, t.TenantID, t.Label); err != nil {
				return err
			}
		}
		var tenant, kind string
		var revoked bool
		if err := tx.QueryRow(ctx, `
			INSERT INTO tokens (id, tenant_id, hash, kind, principal, source_id, label, sources, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
			ON CONFLICT (hash) DO UPDATE SET hash = EXCLUDED.hash
			RETURNING id, tenant_id, kind, revoked_at IS NOT NULL, created_at, sources, expires_at`,
			t.ID, t.TenantID, hashToken(secret), string(t.Kind), t.Principal, t.SourceID, t.Label, nonNil(t.Sources), t.ExpiresAt,
		).Scan(&t.ID, &tenant, &kind, &revoked, &t.CreatedAt, &t.Sources, &t.ExpiresAt); err != nil {
			return err
		}
		if err := CheckReimport(t, tenant, kind, revoked, forever); err != nil {
			return err
		}
		if !replace || t.Label == "" {
			return nil
		}
		_, err := tx.Exec(ctx, `
			UPDATE tokens SET revoked_at = now()
			WHERE tenant_id = $1 AND kind = $2 AND label = $3 AND id <> $4 AND revoked_at IS NULL`,
			t.TenantID, string(t.Kind), t.Label, t.ID)
		return err
	})
	return t, err
}

// CheckReimport refuses a secret that is already stored for another
// tenant or kind, or was revoked: importing it must not hand back a token
// that does something else, or quietly not work. t is the stored token;
// forever says that it was imported to last.
func CheckReimport(t model.Token, tenantID, kind string, revoked, forever bool) error {
	if tenantID != t.TenantID || kind != string(t.Kind) {
		return fmt.Errorf("token: that secret is already in use by another token; %w", ErrConflict)
	}
	if revoked {
		return fmt.Errorf("token: that secret belongs to a revoked token; choose a new one: %w", ErrConflict)
	}
	if t.Expired(time.Now()) {
		return fmt.Errorf("token: that secret belongs to an expired token; choose a new one: %w", ErrConflict)
	}
	if forever && t.ExpiresAt != nil {
		return fmt.Errorf("token: that secret belongs to a token that expires on %s; choose a new one: %w", t.ExpiresAt.Format(time.DateOnly), ErrConflict)
	}
	return nil
}

// ErrExpired is returned for a token whose time is over.
var ErrExpired = errors.New("the token has expired")

// LookupToken finds an unrevoked token by its secret; one that is over is
// ErrExpired.
func (s *Store) LookupToken(ctx context.Context, secret string) (model.Token, error) {
	var t model.Token
	var kind string
	err := s.Pool.QueryRow(ctx, `
		SELECT id, tenant_id, kind, principal, source_id, label, created_at, sources, expires_at
		FROM tokens WHERE hash = $1 AND revoked_at IS NULL`, hashToken(secret),
	).Scan(&t.ID, &t.TenantID, &kind, &t.Principal, &t.SourceID, &t.Label, &t.CreatedAt, &t.Sources, &t.ExpiresAt)
	t.Kind = model.TokenKind(kind)
	if err == nil && t.Expired(time.Now()) {
		return model.Token{}, ErrExpired
	}
	return t, notFound(err)
}

func (s *Store) ListTokens(ctx context.Context, tenantID string) ([]model.Token, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT id, kind, principal, source_id, label, created_at, sources, expires_at FROM tokens
		WHERE tenant_id = $1 AND revoked_at IS NULL ORDER BY created_at`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.Token
	for rows.Next() {
		var t model.Token
		var kind string
		if err := rows.Scan(&t.ID, &kind, &t.Principal, &t.SourceID, &t.Label, &t.CreatedAt, &t.Sources, &t.ExpiresAt); err != nil {
			return nil, err
		}
		t.Kind = model.TokenKind(kind)
		t.TenantID = tenantID
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *Store) RevokeToken(ctx context.Context, tenantID, id string) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE tokens SET revoked_at = now() WHERE tenant_id = $1 AND id = $2 AND revoked_at IS NULL`, tenantID, id)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

func nonNil(xs []string) []string {
	if xs == nil {
		return []string{}
	}
	return xs
}
