package syncer_test

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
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

func TestFailedSourceWaitsBeforeRetrying(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	failed := false
	reg := connector.NewRegistry()
	reg.Register("counter", func(json.RawMessage, connector.Env) (connector.Connector, error) {
		return counter{n: 4, failAt: 0, failed: &failed}, nil
	})
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec, Lease: time.Minute}
	src := testenv.Source(t, e, "counter", "c")
	if _, err := r.SyncOnce(ctx, src); err == nil {
		t.Fatal("should fail")
	}
	due, _ := e.Store.DueSources(ctx, time.Hour)
	if len(due) != 0 {
		t.Fatalf("a failed source should back off, due: %v", due)
	}
	e.Store.RequestSync(ctx, testenv.Tenant, src.ID)
	if due, _ := e.Store.DueSources(ctx, time.Hour); len(due) != 1 {
		t.Fatal("asking for a sync skips the wait")
	}
}
