package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/store"
)

// A write holds the source's row, so a renewal waits for it. When the write
// takes longer than the lease, the renewal still gives the run a whole lease,
// ahead of another run that was waiting to take it.
func TestARenewalOutlastsALongWrite(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "files", "f")
	st := e.Store.(*store.Store)
	const lease = 500 * time.Millisecond
	f, _, err := st.BeginSync(ctx, src.ID, "a", lease)
	if err != nil {
		t.Fatal(err)
	}
	write, err := st.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer write.Rollback(ctx)
	if _, err := write.Exec(ctx, `SELECT 1 FROM sources WHERE id = $1 FOR SHARE`, src.ID); err != nil {
		t.Fatal(err)
	}
	renewed, taken := make(chan error, 1), make(chan error, 1)
	go func() { renewed <- st.RenewSync(ctx, f, time.Minute) }()
	time.Sleep(2 * lease)
	go func() {
		_, _, err := st.BeginSync(ctx, src.ID, "b", time.Minute)
		taken <- err
	}()
	time.Sleep(lease / 5)
	if err := write.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-renewed; err != nil {
		t.Errorf("renewal: %v", err)
	}
	if err := <-taken; err != store.ErrFenced {
		t.Errorf("the other run: %v", err)
	}
	var left float64
	if err := st.Pool.QueryRow(ctx, `SELECT extract(epoch FROM lease_until - now()) FROM sources WHERE id = $1`, src.ID).Scan(&left); err != nil || left < 59 {
		t.Errorf("%.1f s of the lease left, %v", left, err)
	}
}
