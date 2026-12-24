package store_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/dholliday3/quarry/internal/testdb"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// A server that dies holding a lease leaves it to nobody: the next server
// takes it at once rather than after the ttl. A server that is only slow
// keeps it.
func TestALeaseEndsWithItsHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	url := testdb.URL(t)
	open := func() *store.Store {
		t.Helper()
		st, err := store.Open(ctx, url, 2)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	dead, next := open(), open()
	defer next.Close()
	if err := next.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	src, err := next.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "files", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	old, _, err := dead.BeginSync(ctx, src.ID, "dead", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	due := func() bool {
		t.Helper()
		srcs, err := next.DueSources(ctx, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(srcs, func(s model.Source) bool { return s.ID == src.ID })
	}
	if _, _, err := next.BeginSync(ctx, src.ID, "next", time.Hour); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("took the lease of a live server: %v", err)
	}
	if due() {
		t.Fatal("a source a live server is syncing is not due")
	}
	// Close ends the store's connections, as the kernel does for a killed
	// process, and releases no lease.
	dead.Close()
	// Postgres notices the closed connection in a moment.
	var f store.Fence
	for {
		if due() {
			if f, _, err = next.BeginSync(ctx, src.ID, "next", time.Hour); err == nil {
				break
			}
		}
		if ctx.Err() != nil {
			t.Fatalf("still waiting for a dead server's lease: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The dead run's writes, should one still arrive, are fenced out.
	if err := next.SaveCursor(ctx, old, "late"); !errors.Is(err, store.ErrFenced) {
		t.Errorf("the dead run still wrote: %v", err)
	}
	// A server never takes its own lease for dead.
	if _, _, err := next.BeginSync(ctx, src.ID, "next", time.Hour); !errors.Is(err, store.ErrFenced) {
		t.Errorf("took its own lease: %v", err)
	}
	if err := next.EndSync(ctx, f, nil); err != nil {
		t.Error(err)
	}
}

// A store whose marking connection drops, as in a Postgres restart, marks
// itself again, so its runs go back to being seen as alive.
func TestAStoreMarksItselfAgain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	url := testdb.URL(t)
	st, err := store.Open(ctx, url, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	src, err := st.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "files", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.BeginSync(ctx, src.ID, "a", time.Hour); err != nil {
		t.Fatal(err)
	}
	holder := func() (pid int) {
		_ = st.Pool.QueryRow(ctx, `SELECT l.pid FROM pg_locks l, sources s WHERE s.id = $1 AND l.locktype = 'advisory' AND l.objsubid = 1
			AND l.classid = (s.lease_server >> 32)::oid AND l.objid = (s.lease_server & 4294967295)::oid`, src.ID).Scan(&pid)
		return pid
	}
	first := holder()
	if first == 0 {
		t.Fatal("the lease's holder has no mark")
	}
	if _, err := st.Pool.Exec(ctx, `SELECT pg_terminate_backend($1)`, first); err != nil {
		t.Fatal(err)
	}
	for {
		if pid := holder(); pid != 0 && pid != first {
			return
		}
		if ctx.Err() != nil {
			t.Fatal("the mark was not taken again")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
