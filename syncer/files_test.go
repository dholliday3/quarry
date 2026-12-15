package syncer_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connectors/all"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/syncer"
)

// A files source stored before acl was required (and so shared with
// everyone by default) is not shared now: its runs fail, and its status
// says why, until its config gets an acl or the server a default.
func TestFilesSourceWithoutACLIsNotShared(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "plan.md"), []byte("# Plan\n\nThe quarterly plan."), 0o644); err != nil {
		t.Fatal(err)
	}
	reg := connector.NewRegistry()
	all.Register(reg)
	sec, _ := secrets.New(e.Store, "")
	r := &syncer.Runner{Engine: e, Registry: reg, Secrets: sec, Env: connector.Env{FilesRoot: root}}
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "files", Name: "old", Config: json.RawMessage(`{"path": "."}`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.SyncOnce(ctx, src); err == nil || !strings.Contains(err.Error(), "acl is required") {
		t.Fatalf("sync of a files source with no acl: %v", err)
	}
	if src, err = e.Store.GetSource(ctx, testenv.Tenant, src.ID); err != nil || !strings.Contains(src.LastError, "acl is required") {
		t.Errorf("the source's last error %q, %v", src.LastError, err)
	}
	if n, _ := e.Store.DocumentCounts(ctx, testenv.Tenant); n[src.ID] != 0 {
		t.Errorf("%d documents indexed", n[src.ID])
	}
	// With a server-wide default, it syncs with that ACL.
	r.Env.FilesDefaultACL = []string{"group:files:staff"}
	if _, err := r.SyncOnce(ctx, src); err != nil {
		t.Fatal(err)
	}
	if n, _ := e.Store.DocumentCounts(ctx, testenv.Tenant); n[src.ID] != 1 {
		t.Errorf("%d documents indexed with a default acl", n[src.ID])
	}
}
