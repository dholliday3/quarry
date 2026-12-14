package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"strings"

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
	t, err := s.ImportToken(ctx, t, secret)
	return t, secret, err
}

// ImportToken stores a token whose secret the caller chose, such as the
// admin token from QUARRY_ADMIN_TOKEN. Importing the same secret again is a
// no-op that returns the existing token.
func (s *Store) ImportToken(ctx context.Context, t model.Token, secret string) (model.Token, error) {
	t.ID = randomID("tok_", 8)
	t.Principal = strings.ToLower(strings.TrimSpace(t.Principal))
	err := s.Pool.QueryRow(ctx, `
		INSERT INTO tokens (id, tenant_id, hash, kind, principal, source_id, label, sources)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (hash) DO UPDATE SET hash = EXCLUDED.hash
		RETURNING id, created_at, sources`,
		t.ID, t.TenantID, hashToken(secret), string(t.Kind), t.Principal, t.SourceID, t.Label, nonNil(t.Sources),
	).Scan(&t.ID, &t.CreatedAt, &t.Sources)
	return t, err
}

// LookupToken finds an unrevoked token by its secret.
func (s *Store) LookupToken(ctx context.Context, secret string) (model.Token, error) {
	var t model.Token
	var kind string
	err := s.Pool.QueryRow(ctx, `
		SELECT id, tenant_id, kind, principal, source_id, label, created_at, sources
		FROM tokens WHERE hash = $1 AND revoked_at IS NULL`, hashToken(secret),
	).Scan(&t.ID, &t.TenantID, &kind, &t.Principal, &t.SourceID, &t.Label, &t.CreatedAt, &t.Sources)
	t.Kind = model.TokenKind(kind)
	return t, notFound(err)
}

func (s *Store) ListTokens(ctx context.Context, tenantID string) ([]model.Token, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT id, kind, principal, source_id, label, created_at, sources FROM tokens
		WHERE tenant_id = $1 AND revoked_at IS NULL ORDER BY created_at`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.Token
	for rows.Next() {
		var t model.Token
		var kind string
		if err := rows.Scan(&t.ID, &kind, &t.Principal, &t.SourceID, &t.Label, &t.CreatedAt, &t.Sources); err != nil {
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
