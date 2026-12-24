package store

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// mark is how other servers tell a crashed holder of a lease from a slow
// one: a session advisory lock, held for as long as this store is open on a
// connection of its own. Postgres frees it the moment the process is gone,
// so the next server need not wait for a lease that nobody will renew.
//
// It only ever shortens the wait. Without the mark (no connection to spare,
// or a pooler that ends sessions) a lease lapses by time as before, and a
// holder wrongly taken for dead is fenced out like any other late writer.
type mark struct {
	cfg *pgx.ConnConfig
	key int64

	mu     sync.Mutex
	held   bool
	closed bool
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newMark(cfg *pgx.ConnConfig) *mark {
	m := &mark{cfg: cfg, key: rand.Int64N(1<<62) + 1}
	m.ctx, m.cancel = context.WithCancel(context.Background())
	return m
}

// markRetry is how long a store that lost its mark waits before it tries
// to take it again.
const markRetry = 2 * time.Second

// server returns the key to write into a lease, taking the mark first if
// this is the store's first lease; 0 when it could not be taken.
func (m *mark) server(ctx context.Context) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.held {
		return m.key
	}
	if m.closed {
		return 0
	}
	conn := m.take(ctx)
	if conn == nil {
		return 0
	}
	m.held = true
	m.wg.Go(func() { m.keep(conn) })
	return m.key
}

// take opens a connection that holds the lock, or returns nil.
func (m *mark) take(ctx context.Context) *pgx.Conn {
	conn, err := pgx.ConnectConfig(ctx, m.cfg.Copy())
	if err != nil {
		return nil
	}
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, m.key).Scan(&ok); err != nil || !ok {
		conn.Close(ctx)
		return nil
	}
	return conn
}

// keep watches the connection and takes the mark again when it drops, as
// when Postgres restarts under a run that carries on.
func (m *mark) keep(conn *pgx.Conn) {
	for {
		for conn != nil {
			if _, err := conn.WaitForNotification(m.ctx); err != nil {
				closeNow(conn)
				conn = nil
			}
		}
		m.setHeld(false)
		select {
		case <-m.ctx.Done():
			return
		case <-time.After(markRetry):
		}
		if conn = m.take(m.ctx); conn != nil {
			m.setHeld(true)
		}
	}
}

func (m *mark) setHeld(held bool) {
	m.mu.Lock()
	m.held = held
	m.mu.Unlock()
}

func closeNow(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	conn.Close(ctx)
}

func (m *mark) close() {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	m.cancel()
	m.wg.Wait()
}

// deadHolder is the SQL condition that a source's lease belongs to a store
// that is gone. own is the parameter holding this store's key, whose own
// leases it never calls dead. A lease with no key (0) is left to lapse.
func deadHolder(own string) string {
	return `(lease_server <> 0 AND lease_server <> ` + own + ` AND NOT EXISTS (
		SELECT 1 FROM pg_locks l WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
		  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND l.classid = (lease_server >> 32)::oid AND l.objid = (lease_server & 4294967295)::oid))`
}
