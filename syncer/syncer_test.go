package syncer_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/sqlite"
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
	if err := st.RequestSync(ctx, testenv.Tenant, src.ID, true); err != nil || !due() {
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

func (s slowEnd) StopSync(ctx context.Context, f store.Fence) error {
	time.Sleep(200 * time.Millisecond)
	return s.Store.StopSync(ctx, f)
}

// A shutdown is not the source's failure: its run is asked for again, and
// only the history says it was cut short.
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
	if err != nil || s.Syncing || s.LastError != "" || !s.SyncRequested {
		t.Fatalf("after Run returned: %+v, %v", s, err)
	}
	runs, err := e.Store.(store.Activity).SyncRuns(bg, testenv.Tenant, src.ID, 10)
	if err != nil || len(runs) != 1 || !strings.Contains(runs[0].Error, "shut down") {
		t.Fatalf("the history should say the run was cut short: %+v %v", runs, err)
	}
}

// live is a connector that reads items live, counting how often one is built.
type live struct{ id int64 }

func (live) NextBatch(_ context.Context, cursor string) (connector.Batch, error) {
	return connector.Batch{Cursor: cursor}, nil
}

func (l live) Fetch(context.Context, string) (connector.Document, error) {
	return connector.Document{ExternalID: strconv.FormatInt(l.id, 10)}, nil
}

// A source's live reader is kept between Fetches, so the caches a connector
// keeps for them are used, and built again when the config or a secret it
// uses changes.
func TestFetcherIsKeptUntilItsConfigChanges(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	var builds atomic.Int64
	reg := connector.NewRegistry()
	reg.Register("live", func(json.RawMessage, connector.Env) (connector.Connector, error) {
		return live{id: builds.Add(1)}, nil
	})
	sec, err := secrets.New(e.Store, "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	if err := sec.Put(ctx, testenv.Tenant, "token", "one"); err != nil {
		t.Fatal(err)
	}
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec}
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "live", Name: "l",
		Config: json.RawMessage(`{"token": "secret:token"}`), ContentMode: model.IndexOnly})
	if err != nil {
		t.Fatal(err)
	}
	fetch := func() string {
		t.Helper()
		f, err := r.Fetcher(ctx, src)
		if err != nil {
			t.Fatal(err)
		}
		d, err := f.Fetch(ctx, "x")
		if err != nil {
			t.Fatal(err)
		}
		return d.ExternalID
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { fetch() })
	}
	wg.Wait()
	if got := fetch(); got != "1" || builds.Load() != 1 {
		t.Fatalf("fetches read from connector %s after %d builds; want one connector", got, builds.Load())
	}
	src.Config = json.RawMessage(`{"token": "secret:token", "channels": ["general"]}`)
	if got := fetch(); got != "2" {
		t.Errorf("after a config change, connector %s", got)
	}
	if err := sec.Put(ctx, testenv.Tenant, "token", "two"); err != nil {
		t.Fatal(err)
	}
	if got := fetch(); got != "3" {
		t.Errorf("after a secret change, connector %s", got)
	}
	if got := fetch(); got != "3" || builds.Load() != 3 {
		t.Errorf("connector %s after %d builds", got, builds.Load())
	}
}

// A key a connector does not read is refused when a source is made, but a
// source already stored with one still syncs and reads live, with a
// warning that names the key and not its value.
func TestStoredConfigWithAnUnknownKeyStillBuilds(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	reg := connector.NewRegistry()
	reg.Register("strict", func(config json.RawMessage, env connector.Env) (connector.Connector, error) {
		var cfg struct {
			Path string `json:"path"`
		}
		if err := env.DecodeConfig(config, &cfg); err != nil {
			return nil, err
		}
		if cfg.Path != "docs" {
			return nil, errors.New("path was not read")
		}
		return live{}, nil
	})
	var logs bytes.Buffer
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec,
		Env: connector.Env{Log: slog.New(slog.NewTextHandler(&logs, nil))}}
	cfg := json.RawMessage(`{"path": "docs", "stray_key": "hush-hush"}`)
	// Making a source builds from Runner.Env, strictly.
	if _, err := reg.Build("strict", cfg, r.Env); err == nil || !strings.Contains(err.Error(), "stray_key") {
		t.Fatalf("a new source with an unknown key: %v", err)
	}
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "strict", Name: "s", Config: cfg, ContentMode: model.IndexOnly})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.SyncOnce(ctx, src); err != nil {
		t.Fatalf("sync of a stored source with an unknown key: %v", err)
	}
	if _, err := r.Fetcher(ctx, src); err != nil {
		t.Fatalf("live read of a stored source with an unknown key: %v", err)
	}
	out := logs.String()
	if !strings.Contains(out, "stray_key") || strings.Contains(out, "hush-hush") || !strings.Contains(out, "source=s") {
		t.Errorf("warning: %s", out)
	}
	// A typo is still a typo inside the config: a known key of the wrong
	// type fails a stored source too.
	src.Config = json.RawMessage(`{"path": 3}`)
	if _, err := r.Build(ctx, src); err == nil {
		t.Error("a key of the wrong type is refused")
	}
}

// fetch.reader_ttl_secs: a reader older than Runner.FetchTTL is built
// again.
func TestFetcherTTL(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	var builds atomic.Int64
	reg := connector.NewRegistry()
	reg.Register("live", func(json.RawMessage, connector.Env) (connector.Connector, error) {
		return live{id: builds.Add(1)}, nil
	})
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec, FetchTTL: time.Nanosecond}
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "live", Name: "l", ContentMode: model.IndexOnly})
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := r.Fetcher(ctx, src); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	if builds.Load() != 3 {
		t.Errorf("%d builds for 3 fetches past the reader's TTL", builds.Load())
	}
}

// panics is a connector that trips over one odd item.
type panics struct{}

func (panics) NextBatch(context.Context, string) (connector.Batch, error) {
	var seen map[string]bool
	seen["odd"] = true
	return connector.Batch{}, nil
}

// A connector's panic is that run's failure, not the server's end.
func TestAPanicFailsTheRunOnly(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	reg := connector.NewRegistry()
	reg.Register("panics", func(json.RawMessage, connector.Env) (connector.Connector, error) { return panics{}, nil })
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec}
	src := testenv.Source(t, e, "panics", "p")
	if _, err := r.SyncOnce(ctx, src); err == nil || !strings.Contains(err.Error(), "nil map") {
		t.Fatalf("got %v", err)
	}
	s, err := e.Store.GetSource(ctx, testenv.Tenant, src.ID)
	if err != nil || s.LastError == "" || s.Syncing {
		t.Fatalf("the failure should be recorded and the lease released: %+v %v", s, err)
	}
}

// backends runs fn on a fresh Postgres engine and a fresh SQLite one.
func backends(t *testing.T, fn func(t *testing.T, e *engine.Engine)) {
	t.Run("Postgres", func(t *testing.T) { fn(t, testenv.Engine(t)) })
	t.Run("SQLite", func(t *testing.T) {
		ctx := context.Background()
		db, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "quarry.db"), sqlite.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if err := db.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
			t.Fatal(err)
		}
		fn(t, &engine.Engine{Store: db, Index: db, Embedder: embed.Hash{Dims: 64}, Log: testenv.Logger()})
	})
}

// echo emits one public document named after the config it was built from.
type echo struct{ v string }

func (c echo) NextBatch(context.Context, string) (connector.Batch, error) {
	return connector.Batch{Cursor: "done:" + c.v, Events: []connector.Event{connector.Upsert{Doc: connector.Document{
		ExternalID: "1", Title: "built from " + c.v, Text: "text", ACL: []string{acl.Public}}}}}, nil
}

// A run handed a copy of the source read before a config change (the
// scheduler's copy waits for a worker; POST /sync's goroutine may lag)
// must not read under the old config: the change cleared the cursor and
// the lease, so the stale run gets both and would save an old-config
// cursor that nothing would undo.
func TestARunReadsTheConfigStoredWhenItTakesTheLease(t *testing.T) {
	backends(t, func(t *testing.T, e *engine.Engine) {
		ctx := context.Background()
		reg := connector.NewRegistry()
		reg.Register("echo", func(cfg json.RawMessage, _ connector.Env) (connector.Connector, error) {
			var c struct{ V string }
			if err := json.Unmarshal(cfg, &c); err != nil {
				return nil, err
			}
			return echo{v: c.V}, nil
		})
		sec, _ := secrets.New(e.Store, "")
		r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec, Lease: time.Minute}
		stale, err := e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "echo", Name: "e", Config: json.RawMessage(`{"v": "old"}`)})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.Store.UpdateSource(ctx, testenv.Tenant, stale.ID, stale.Name, json.RawMessage(`{"v": "new"}`), true); err != nil {
			t.Fatal(err)
		}
		if _, err := r.SyncOnce(ctx, stale); err != nil {
			t.Fatal(err)
		}
		got, err := e.Store.GetSource(ctx, testenv.Tenant, stale.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Cursor != "done:new" {
			t.Errorf("cursor %q: the run used the config it was handed, not the stored one", got.Cursor)
		}
	})
}

// The API and the scheduler start runs on one Runner at once, as cmd/quarry
// builds it; run with -race.
func TestRunsStartTogetherOnAFreshRunner(t *testing.T) {
	e := testenv.Engine(t)
	reg := connector.NewRegistry()
	reg.Register("echo", func(json.RawMessage, connector.Env) (connector.Connector, error) { return echo{"x"}, nil })
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec}
	srcs := []model.Source{testenv.Source(t, e, "echo", "a"), testenv.Source(t, e, "echo", "b")}
	var wg sync.WaitGroup
	for _, src := range srcs {
		wg.Go(func() {
			if _, err := r.SyncOnce(context.Background(), src); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

// sync.workers 0 means the default, two, as QUARRY_SYNC_WORKERS=0 always
// did; it never means no syncing.
func TestZeroWorkersMeansTheDefault(t *testing.T) {
	e := testenv.Engine(t)
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: connector.NewRegistry(), Secrets: sec}
	src := testenv.Source(t, e, "files", "f")
	r.SyncOnce(context.Background(), src) // fails (no files connector); sets the defaults
	if r.Workers != 2 {
		t.Errorf("workers %d", r.Workers)
	}
}

// A Fetch waiting on another's build of the same reader stops waiting when
// its request ends; the build goes on, and its reader serves the next.
func TestFetcherWaitRespectsTheRequest(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	var builds atomic.Int64
	started, release := make(chan struct{}), make(chan struct{})
	reg := connector.NewRegistry()
	reg.Register("live", func(json.RawMessage, connector.Env) (connector.Connector, error) {
		if builds.Add(1) == 1 {
			close(started)
			<-release
		}
		return live{id: builds.Load()}, nil
	})
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec}
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "live", Name: "l", ContentMode: model.IndexOnly})
	if err != nil {
		t.Fatal(err)
	}
	first := make(chan error, 1)
	go func() {
		_, err := r.Fetcher(ctx, src)
		first <- err
	}()
	<-started
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := r.Fetcher(short, src); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a Fetch past its deadline: %v", err)
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if _, err := r.Fetcher(ctx, src); err != nil || builds.Load() != 1 {
		t.Errorf("after the build: %v, %d builds", err, builds.Load())
	}
}

// A build that fails, or panics, fails the Fetches waiting on it, is not
// kept, and is tried again by the next Fetch.
func TestFetcherBuildFailures(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	var builds atomic.Int64
	reg := connector.NewRegistry()
	reg.Register("live", func(json.RawMessage, connector.Env) (connector.Connector, error) {
		switch builds.Add(1) {
		case 1:
			return nil, errors.New("no token")
		case 2:
			panic("a connector bug")
		}
		return live{id: builds.Load()}, nil
	})
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec}
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "live", Name: "l", ContentMode: model.IndexOnly})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Fetcher(ctx, src); err == nil || !strings.Contains(err.Error(), "no token") {
		t.Errorf("a failed build: %v", err)
	}
	if _, err := r.Fetcher(ctx, src); err == nil || !strings.Contains(err.Error(), "a connector bug") {
		t.Errorf("a build that panicked: %v", err)
	}
	if _, err := r.Fetcher(ctx, src); err != nil || builds.Load() != 3 {
		t.Errorf("the next Fetch: %v after %d builds", err, builds.Load())
	}
}
