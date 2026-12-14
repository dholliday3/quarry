package syncer_test

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/store"
	"github.com/dholliday3/quarry/syncer"
)

// counter emits n documents, two per batch, and fails once at failAt.
type counter struct {
	n, failAt int
	failed    *bool
}

func (c counter) NextBatch(_ context.Context, cursor string) (connector.Batch, error) {
	i, _ := strconv.Atoi(cursor)
	if i == c.failAt && !*c.failed {
		*c.failed = true
		return connector.Batch{}, errors.New("source hiccup")
	}
	var evs []connector.Event
	for j := i; j < min(i+2, c.n); j++ {
		evs = append(evs, connector.Upsert{Doc: connector.Document{ExternalID: strconv.Itoa(j), Title: "Doc " + strconv.Itoa(j), Text: "text", ACL: []string{acl.Public}}})
	}
	next := min(i+2, c.n)
	return connector.Batch{Events: evs, Cursor: strconv.Itoa(next), More: next < c.n}, nil
}

func TestRunResumesFromTheLastSavedCursor(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	failed := false
	reg := connector.NewRegistry()
	reg.Register("counter", func(json.RawMessage, connector.Env) (connector.Connector, error) {
		return counter{n: 7, failAt: 4, failed: &failed}, nil
	})
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec, Lease: time.Minute}
	src := testenv.Source(t, e, "counter", "c")
	if _, err := r.SyncOnce(ctx, src); err == nil {
		t.Fatal("first run should fail")
	}
	s, _ := e.Store.GetSource(ctx, testenv.Tenant, src.ID)
	if s.Cursor != "4" || s.LastError == "" || s.Syncing {
		t.Fatalf("after failure: cursor %q error %q syncing %v", s.Cursor, s.LastError, s.Syncing)
	}
	rep, err := r.SyncOnce(ctx, src)
	if err != nil || rep.Stats.Upserted != 3 {
		t.Fatalf("resume: %+v %v", rep, err)
	}
	ids, _ := e.Store.ExternalIDs(ctx, src.ID)
	if len(ids) != 7 {
		t.Fatalf("have %v", ids)
	}
}

func TestSecondRunnerIsFencedOut(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "files", "f")
	if _, _, err := e.Store.BeginSync(ctx, src.ID, "other", time.Minute); err != nil {
		t.Fatal(err)
	}
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: connector.NewRegistry(), Secrets: sec}
	if _, err := r.SyncOnce(ctx, src); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("got %v", err)
	}
}

func TestSecretsResolveAndEnvIsRestricted(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	sec, err := secrets.New(e.Store, "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	if err := sec.Put(ctx, testenv.Tenant, "slack", "xoxb-1"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("QUARRY_SOURCE_X", "from-env")
	t.Setenv("QUARRY_ADMIN_TOKEN", "server-secret")
	got, err := sec.Resolve(ctx, testenv.Tenant, json.RawMessage(`{"token":"secret:slack","n":[{"k":"env:QUARRY_SOURCE_X"}],"plain":"x"}`))
	if err != nil || string(got) != `{"n":[{"k":"from-env"}],"plain":"x","token":"xoxb-1"}` {
		t.Fatalf("%s %v", got, err)
	}
	if _, err := sec.Resolve(ctx, testenv.Tenant, json.RawMessage(`{"t":"env:QUARRY_ADMIN_TOKEN"}`)); err == nil {
		t.Fatal("config must not read the server's own settings")
	}
	if _, err := sec.Resolve(ctx, testenv.Tenant, json.RawMessage(`{"t":"secret:missing"}`)); err == nil {
		t.Fatal("missing secret should error")
	}
	_ = model.Full
}

func TestAFailingSourceWaitsLongerEachTime(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	st := e.Store.(*store.Store)
	src := testenv.Source(t, e, "files", "f")
	const interval = time.Hour
	due := func() bool {
		t.Helper()
		l, err := st.DueSources(ctx, interval)
		if err != nil {
			t.Fatal(err)
		}
		return len(l) == 1
	}
	run := func(err error) {
		t.Helper()
		f, _, berr := st.BeginSync(ctx, src.ID, "t", time.Minute)
		if berr != nil {
			t.Fatal(berr)
		}
		if eerr := st.EndSync(ctx, f, err); eerr != nil {
			t.Fatal(eerr)
		}
	}
	failedAgo := func(d time.Duration) {
		t.Helper()
		if _, err := st.Pool.Exec(ctx, `UPDATE sources SET failed_at = now() - $1::interval`, d.String()); err != nil {
			t.Fatal(err)
		}
	}
	if !due() {
		t.Fatal("a new source is due")
	}
	down := errors.New("source is down")
	run(down)
	if due() {
		t.Error("due again right after failing")
	}
	failedAgo(store.RetryAfter + time.Second)
	if !due() {
		t.Error("not due after the first wait")
	}
	run(down)
	failedAgo(store.RetryAfter + time.Second)
	if due() {
		t.Error("the second wait should be longer than the first")
	}
	if err := st.RequestSync(ctx, testenv.Tenant, src.ID); err != nil || !due() {
		t.Errorf("a sync asked for by hand should not wait: %v", err)
	}
	for range 40 {
		run(down)
	}
	failedAgo(interval + time.Second)
	if !due() {
		t.Error("the wait should never pass the interval")
	}
	run(nil)
	if due() {
		t.Error("due right after a good run")
	}
	run(down)
	if _, err := st.Pool.Exec(ctx, `UPDATE sources SET last_sync_at = now() - interval '2 hours'`); err != nil {
		t.Fatal(err)
	}
	failedAgo(store.RetryAfter + time.Second)
	if !due() {
		t.Error("a good run should reset the wait")
	}
}

// flaky fails the first lease renewals, as a database restart would.
type flaky struct {
	store.Backend
	failures *atomic.Int32
}

func (f flaky) RenewSync(ctx context.Context, fence store.Fence, ttl time.Duration) error {
	if f.failures.Add(-1) >= 0 {
		return errors.New("connection reset")
	}
	return f.Backend.RenewSync(ctx, fence, ttl)
}

type slow struct{ wait time.Duration }

func (s slow) NextBatch(ctx context.Context, _ string) (connector.Batch, error) {
	select {
	case <-time.After(s.wait):
		return connector.Batch{Cursor: "done"}, nil
	case <-ctx.Done():
		return connector.Batch{}, ctx.Err()
	}
}

func TestOneFailedLeaseRenewalDoesNotStopARun(t *testing.T) {
	e := testenv.Engine(t)
	var failures atomic.Int32
	failures.Store(1)
	e.Store = flaky{e.Store, &failures}
	const lease = 3 * time.Second
	reg := connector.NewRegistry()
	reg.Register("slow", func(json.RawMessage, connector.Env) (connector.Connector, error) {
		return slow{lease + time.Second}, nil
	})
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec, Lease: lease}
	if _, err := r.SyncOnce(context.Background(), testenv.Source(t, e, "slow", "s")); err != nil {
		t.Fatalf("a run outlasting its first lease, after one failed renewal: %v", err)
	}
	if failures.Load() >= 0 {
		t.Fatal("the failing renewal never happened")
	}
}

// blocked waits for its run to be cancelled, saying when it has started.
type blocked struct{ started chan<- struct{} }

func (b blocked) NextBatch(ctx context.Context, _ string) (connector.Batch, error) {
	b.started <- struct{}{}
	<-ctx.Done()
	return connector.Batch{}, ctx.Err()
}

// slowEnd releases leases slowly, as a busy database would.
type slowEnd struct{ *store.Store }

func (s slowEnd) EndSync(ctx context.Context, f store.Fence, runErr error) error {
	time.Sleep(200 * time.Millisecond)
	return s.Store.EndSync(ctx, f, runErr)
}

func TestRunReleasesLeasesBeforeReturning(t *testing.T) {
	e := testenv.Engine(t)
	e.Store = slowEnd{e.Store.(*store.Store)}
	started := make(chan struct{}, 1)
	reg := connector.NewRegistry()
	reg.Register("blocked", func(json.RawMessage, connector.Env) (connector.Connector, error) {
		return blocked{started}, nil
	})
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec, Lease: time.Minute}
	src := testenv.Source(t, e, "blocked", "b")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the sync never started")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after its context ended")
	}
	// Run has returned, so the store could close now: the lease must be free.
	bg := context.Background()
	s, err := e.Store.GetSource(bg, testenv.Tenant, src.ID)
	if err != nil || s.Syncing {
		t.Fatalf("after Run returned: syncing %v, %v", s.Syncing, err)
	}
	runs, err := e.Store.(store.Activity).SyncRuns(bg, testenv.Tenant, src.ID, 10)
	if err != nil || len(runs) != 1 || runs[0].Error == "" {
		t.Fatalf("the cancelled run should be recorded with its error: %+v %v", runs, err)
	}
}
