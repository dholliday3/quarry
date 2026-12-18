package store

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
)

// MetaCluster is the quarry_meta key of the database's cluster
// fingerprint (see checkLog).
const MetaCluster = "change_log.cluster"

// checkLog starts the change log over when the database is not the one it
// was written in, as after a restore, so readers' cursors into it expire
// (see ChangeCursor) rather than read on past changes they never see. It
// runs in the migration, at every start:
//
//   - A log written under transaction ids this database has not reached
//     (a dump restored into another cluster, or an older physical backup)
//     cannot be read in order with the entries to come: its entries are put
//     before them all (xid 0, in seq order) and it gets a new id. The test
//     is against this statement's snapshot, not this transaction's id: the
//     id may have been taken early in the migration, and other servers may
//     have committed entries under later ids since; no committed entry the
//     snapshot sees can reach its xmax.
//   - A database whose cluster fingerprint (clusterFingerprint) differs from
//     the one recorded has been restored or moved (another cluster, another
//     database, a new timeline after a point-in-time recovery or a
//     failover): the log gets a new id. Its order still holds, since its
//     transaction ids are all behind the database's.
//
// An older copy restored over the same database keeps both; a cursor from
// the newer one is answered expired by its mark instead (see CheckPlace).
func checkLog(ctx context.Context, tx pgx.Tx) error {
	var ahead bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM document_changes
		WHERE seq = (SELECT max(seq) FROM document_changes) AND xid >= pg_snapshot_xmax(pg_current_snapshot()))`).Scan(&ahead); err != nil {
		return err
	}
	have, err := clusterFingerprint(ctx, tx)
	if err != nil {
		return err
	}
	var was string
	err = tx.QueryRow(ctx, `SELECT value FROM quarry_meta WHERE key = $1`, MetaCluster).Scan(&was)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	moved := fingerprintMoved(was, have)
	if ahead {
		if _, err := tx.Exec(ctx, `UPDATE document_changes SET xid = '0'`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE document_changes_pruned SET xid = '0'`); err != nil {
			return err
		}
	}
	if ahead || moved {
		if _, err := tx.Exec(ctx, `UPDATE quarry_meta SET value = replace(gen_random_uuid()::text, '-', '') WHERE key = $1`,
			MetaChangeLogID); err != nil {
			return err
		}
	}
	// A part this start cannot read keeps the value recorded, so a start
	// that can read it again still compares it.
	if now := mergeFingerprint(was, have, moved); now != was {
		if _, err := tx.Exec(ctx, `INSERT INTO quarry_meta (key, value) VALUES ($1, $2)
			ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`, MetaCluster, now); err != nil {
			return err
		}
	}
	return nil
}

// fingerprintParts names a cluster fingerprint's parts, in order.
var fingerprintParts = []string{"system", "timeline", "database"}

// clusterFingerprint names the database the log is written in, as
// "system=…;timeline=…;database=…": the cluster's system identifier
// (pg_control_system), its timeline (pg_control_checkpoint: the timeline
// of the last checkpoint, so a new one shows once the first checkpoint
// after a promotion has run) and the database's oid. PUBLIC may execute
// the pg_control functions on stock Postgres (13 through 19); where a
// managed service withholds one, or it fails, its part is left empty
// rather than failing the start, and the parts that can be read still
// count.
func clusterFingerprint(ctx context.Context, tx pgx.Tx) (string, error) {
	part := func(fn, query string) (string, error) {
		var ok bool
		if err := tx.QueryRow(ctx, `SELECT COALESCE(has_function_privilege(to_regprocedure($1), 'EXECUTE'), false)`,
			fn).Scan(&ok); err != nil || !ok {
			return "", err
		}
		// In a savepoint, so a failure leaves the migration's transaction
		// usable.
		sp, err := tx.Begin(ctx)
		if err != nil {
			return "", err
		}
		var v string
		if err := sp.QueryRow(ctx, query).Scan(&v); err != nil {
			return "", sp.Rollback(ctx)
		}
		return v, sp.Commit(ctx)
	}
	system, err := part("pg_control_system()", `SELECT system_identifier::text FROM pg_control_system()`)
	if err != nil {
		return "", err
	}
	timeline, err := part("pg_control_checkpoint()", `SELECT timeline_id::text FROM pg_control_checkpoint()`)
	if err != nil {
		return "", err
	}
	var database string
	if err := tx.QueryRow(ctx, `SELECT oid::text FROM pg_database WHERE datname = current_database()`).Scan(&database); err != nil {
		return "", err
	}
	return formatFingerprint(map[string]string{"system": system, "timeline": timeline, "database": database}), nil
}

func formatFingerprint(parts map[string]string) string {
	out := make([]string, len(fingerprintParts))
	for i, k := range fingerprintParts {
		out[i] = k + "=" + parts[k]
	}
	return strings.Join(out, ";")
}

func parseFingerprint(s string) map[string]string {
	parts := map[string]string{}
	for _, kv := range strings.Split(s, ";") {
		if k, v, ok := strings.Cut(kv, "="); ok {
			parts[k] = v
		}
	}
	return parts
}

// fingerprintMoved reports whether a fingerprint differs from the one
// recorded (was) in a part both have: a part either could not read says
// nothing. Nothing recorded (the first start that records one) is no move.
func fingerprintMoved(was, have string) bool {
	w, h := parseFingerprint(was), parseFingerprint(have)
	for _, k := range fingerprintParts {
		if w[k] != "" && h[k] != "" && w[k] != h[k] {
			return true
		}
	}
	return false
}

// mergeFingerprint is the fingerprint to record: have, with the parts it
// lacks taken from was, unless the database moved, when was says nothing
// about it.
func mergeFingerprint(was, have string, moved bool) string {
	if moved {
		return have
	}
	w, h := parseFingerprint(was), parseFingerprint(have)
	for _, k := range fingerprintParts {
		if h[k] == "" {
			h[k] = w[k]
		}
	}
	return formatFingerprint(h)
}
