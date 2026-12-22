package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dholliday3/quarry/internal/testdb"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	pgsearch "github.com/dholliday3/quarry/search/postgres"
	"github.com/dholliday3/quarry/store"
)

// openAt opens the store and its search index, as a server does at start.
func openAt(ctx context.Context, url string) error {
	st, err := store.Open(ctx, url, 2)
	if err != nil {
		return err
	}
	defer st.Close()
	_, err = pgsearch.Open(ctx, st.Pool, false)
	return err
}

// serving is a database a server runs on, and a transaction of someone
// else's that has the tables locked as a write does. first runs on the
// database before that.
func serving(t *testing.T, first string) (url string, st *store.Store, src model.Source, busy pgx.Tx) {
	t.Helper()
	ctx := context.Background()
	url = testdb.URL(t)
	if err := openAt(ctx, url); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(ctx, url, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if err := st.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	if src, err = st.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "push", Name: "s"}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Pool.Exec(ctx, first); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(ctx) })
	if busy, err = conn.Begin(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := busy.Exec(ctx, `LOCK TABLE tenants, tokens, sources, documents, passages, group_members, search_log, sync_runs,
		document_changes IN ROW EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	return url, st, src, busy
}

// A start with nothing to migrate waits for no table, and so holds up no
// other server's queries behind it.
func TestAStartWithNothingToMigrateLocksNoTable(t *testing.T) {
	url, _, _, _ := serving(t, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := openAt(ctx, url); err != nil {
		t.Fatalf("a second start beside a long transaction: %v", err)
	}
}

// A start that has a table to change gives way while it waits, so the
// servers running keep working, and finishes once the table is free.
func TestAMigrationThatWaitsGivesWay(t *testing.T) {
	defer store.SetLockWait(300*time.Millisecond, 300*time.Millisecond)()
	// The database as an older release left it, without an index.
	url, st, src, busy := serving(t, `DROP INDEX group_members_group`)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	opened := make(chan error, 1)
	go func() { opened <- openAt(ctx, url) }()
	for range 5 {
		time.Sleep(100 * time.Millisecond)
		if err := st.SetGroup(ctx, store.Fence{}, testenv.Tenant, src.ID, "group:s:eng", []string{"ana@example.com"}); err != nil {
			t.Fatalf("a running server's write: %v", err)
		}
	}
	select {
	case err := <-opened:
		t.Fatalf("the migration ended while the table was locked: %v", err)
	default:
	}
	if err := busy.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-opened; err != nil {
		t.Fatal(err)
	}
	var there bool
	if err := st.Pool.QueryRow(ctx, `SELECT to_regclass('group_members_group') IS NOT NULL`).Scan(&there); err != nil || !there {
		t.Fatalf("the index is missing: %v", err)
	}
}

// A transaction that has one table and asks for another the migration took
// first is a deadlock, which Postgres breaks by ending the migration. The
// start tries again rather than failing.
func TestAMigrationSurvivesADeadlock(t *testing.T) {
	defer store.SetLockWait(5*time.Second, 100*time.Millisecond)()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	url, st, _, busy := serving(t, `ALTER TABLE documents DROP COLUMN version_hash; ALTER TABLE passages DROP COLUMN author`)
	if err := busy.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err := st.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `LOCK TABLE passages IN ACCESS SHARE MODE`); err != nil {
		t.Fatal(err)
	}
	opened := make(chan error, 1)
	go func() { opened <- openAt(ctx, url) }()
	for waiting := false; !waiting; time.Sleep(10 * time.Millisecond) {
		if err := st.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'passages'::regclass AND NOT granted)`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(ctx, `LOCK TABLE documents IN ACCESS SHARE MODE`); err != nil {
		t.Fatalf("the running server's transaction: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-opened; err != nil {
		t.Fatalf("the start: %v", err)
	}
}
