package store

import (
	"context"

	"github.com/jackc/pgx/v5"
)

const drainLock = 0x5175617272790003

// DrainOutbox hands up to limit changed document ids to apply, and removes
// them once apply succeeds. One server drains at a time, so a document's
// changes reach the index in order. It returns how many ids were applied;
// zero with a nil error means the outbox is empty or another server holds
// the drain.
func (s *Store) DrainOutbox(ctx context.Context, limit int, apply func(ctx context.Context, docIDs []string) error) (int, error) {
	n := 0
	err := s.Tx(ctx, func(tx pgx.Tx) error {
		var got bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, drainLock).Scan(&got); err != nil || !got {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id, document_id FROM outbox ORDER BY id LIMIT $1`, limit)
		if err != nil {
			return err
		}
		var ids []int64
		seen := map[string]bool{}
		var docs []string
		for rows.Next() {
			var id int64
			var doc string
			if err := rows.Scan(&id, &doc); err != nil {
				return err
			}
			ids = append(ids, id)
			if !seen[doc] {
				seen[doc] = true
				docs = append(docs, doc)
			}
		}
		if err := rows.Err(); err != nil || len(ids) == 0 {
			return err
		}
		if err := apply(ctx, docs); err != nil {
			// One bad document must not hold back every change after it.
			// Try each alone; if none goes through, the index itself is
			// failing, so keep them all and retry later.
			var failed []string
			var errs []string
			for _, d := range docs {
				if derr := apply(ctx, []string{d}); derr != nil {
					failed = append(failed, d)
					errs = append(errs, derr.Error())
				}
			}
			if len(failed) == len(docs) {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO outbox_failed (document_id, tenant_id, error)
				SELECT d, '', e FROM unnest($1::text[], $2::text[]) AS t(d, e)
				ON CONFLICT (document_id) DO UPDATE SET error = EXCLUDED.error, failed_at = now()`, failed, errs); err != nil {
				return err
			}
		}
		n = len(docs)
		_, err = tx.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, ids)
		return err
	})
	return n, err
}

// OutboxLen reports how many changes wait for an external index.
func (s *Store) OutboxLen(ctx context.Context) (int64, error) {
	var n int64
	err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&n)
	return n, err
}

// EnqueueAll marks every document for copying, to rebuild an index.
func (s *Store) EnqueueAll(ctx context.Context) error {
	return s.Tx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM outbox_failed`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO outbox (tenant_id, document_id) SELECT tenant_id, id FROM documents ORDER BY id`)
		return err
	})
}

// OutboxFailed counts documents an external index refused.
func (s *Store) OutboxFailed(ctx context.Context) (int64, error) {
	var n int64
	err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM outbox_failed`).Scan(&n)
	return n, err
}
