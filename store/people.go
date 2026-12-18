package store

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/dholliday3/quarry/acl"
)

// SetGroup replaces what one source says about a group's members.
func (s *Store) SetGroup(ctx context.Context, f Fence, tenantID, sourceID, group string, emails []string) error {
	norm := make([]string, 0, len(emails))
	for _, e := range emails {
		if e = acl.NormalizeEmail(e); e != "" {
			norm = append(norm, e)
		}
	}
	return s.Tx(ctx, func(tx pgx.Tx) error {
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM group_members WHERE source_id = $1 AND grp = $2 AND NOT (email = ANY($3))`, sourceID, group, norm); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO group_members (tenant_id, source_id, grp, email)
			SELECT $1, $2, $3, unnest($4::text[]) ON CONFLICT DO NOTHING`, tenantID, sourceID, group, norm)
		return err
	})
}

// GroupsOf returns the group tokens a person belongs to, from any source.
func (s *Store) GroupsOf(ctx context.Context, tenantID, email string) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT DISTINCT grp FROM group_members WHERE tenant_id = $1 AND email = $2 ORDER BY grp`, tenantID, acl.NormalizeEmail(email))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// GroupsGrantedIn returns those of the groups that the ACL of at least
// one of the tenant's documents in the listed sources holds, sorted. The
// documents_acl index finds them, one probe per group.
func (s *Store) GroupsGrantedIn(ctx context.Context, tenantID string, groups, sourceIDs []string) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT DISTINCT g COLLATE "C" FROM unnest($2::text[]) AS g
		WHERE EXISTS (SELECT 1 FROM documents d WHERE d.acl @> ARRAY[g] AND d.source_id = ANY($3) AND d.tenant_id = $1)
		ORDER BY 1`, tenantID, groups, sourceIDs)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// SetPerson records a display name.
func (s *Store) SetPerson(ctx context.Context, tenantID, email, name string) error {
	_, err := s.Pool.Exec(ctx, `INSERT INTO people (tenant_id, email, name) VALUES ($1, $2, $3)
		ON CONFLICT (tenant_id, email) DO UPDATE SET name = EXCLUDED.name`, tenantID, acl.NormalizeEmail(email), name)
	return err
}

// SetPartition binds a memory partition to a person.
func (s *Store) SetPartition(ctx context.Context, tenantID, partition, email string) error {
	_, err := s.Pool.Exec(ctx, `INSERT INTO partitions (tenant_id, partition, email) VALUES ($1, $2, $3)
		ON CONFLICT (tenant_id, partition) DO UPDATE SET email = EXCLUDED.email`, tenantID, partition, acl.NormalizeEmail(email))
	return err
}

// PartitionEmail returns the person bound to a memory partition.
func (s *Store) PartitionEmail(ctx context.Context, tenantID, partition string) (string, error) {
	var email string
	err := s.Pool.QueryRow(ctx, `SELECT email FROM partitions WHERE tenant_id = $1 AND partition = $2`, tenantID, partition).Scan(&email)
	return email, notFound(err)
}

// PutSecret stores an encrypted secret; see package secrets.
func (s *Store) PutSecret(ctx context.Context, tenantID, name string, nonce, ciphertext []byte) error {
	_, err := s.Pool.Exec(ctx, `INSERT INTO secrets (tenant_id, name, nonce, ciphertext) VALUES ($1, $2, $3, $4)
		ON CONFLICT (tenant_id, name) DO UPDATE SET nonce = EXCLUDED.nonce, ciphertext = EXCLUDED.ciphertext`, tenantID, name, nonce, ciphertext)
	return err
}

func (s *Store) GetSecret(ctx context.Context, tenantID, name string) (nonce, ciphertext []byte, err error) {
	err = s.Pool.QueryRow(ctx, `SELECT nonce, ciphertext FROM secrets WHERE tenant_id = $1 AND name = $2`, tenantID, name).Scan(&nonce, &ciphertext)
	return nonce, ciphertext, notFound(err)
}

func (s *Store) DeleteSecret(ctx context.Context, tenantID, name string) error {
	tag, err := s.Pool.Exec(ctx, `DELETE FROM secrets WHERE tenant_id = $1 AND name = $2`, tenantID, name)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

func (s *Store) SecretNames(ctx context.Context, tenantID string) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT name FROM secrets WHERE tenant_id = $1 ORDER BY name`, tenantID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
