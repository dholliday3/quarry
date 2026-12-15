package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
	"github.com/dholliday3/quarry/parse"
)

func write(t *testing.T, root, rel, text string, age time.Duration) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	when := time.Now().Add(-age)
	if err := os.Chtimes(p, when, when); err != nil {
		t.Fatal(err)
	}
}

// build makes a connector. A config that sets no acl shares the folder
// with everyone, as these tests expect; TestACLIsRequired covers a source
// that sets none.
func build(t *testing.T, root string, config map[string]any) *Connector {
	t.Helper()
	if _, ok := config["acl"]; !ok {
		if _, ok := config["default_acl"]; !ok {
			config["acl"] = []string{acl.Public}
		}
	}
	raw, _ := json.Marshal(config)
	c, err := New(raw, connector.Env{FilesRoot: root})
	if err != nil {
		t.Fatal(err)
	}
	return c.(*Connector)
}

// visible lists the titles of documents holding word that email may read.
func visible(s *conformance.Sink, email, word string) []string {
	p := acl.Anonymous()
	if email != "" {
		p = s.Principal(email)
	}
	var out []string
	for _, d := range s.Docs["files"] {
		if strings.Contains(strings.ToLower(d.Text), word) && p.CanSee(d.ACL) {
			out = append(out, d.Title)
		}
	}
	return out
}

func TestSyncPermissionsAndChanges(t *testing.T) {
	root := t.TempDir()
	write(t, root, "handbook/refunds.md", "# Refund policy\n\nAnnual plans can be refunded within 30 days of purchase.", time.Hour)
	write(t, root, "handbook/wifi.txt", "Office wifi: ask the front desk for the guest network.", time.Hour)
	write(t, root, "leadership/.quarry-acl", "# leaders only\nuser:CEO@acme.com\ngroup:files:leaders\n", time.Hour)
	write(t, root, "leadership/comp.md", "# Compensation bands 2027\n\nRefund of relocation costs is capped for senior bands.", time.Hour)
	write(t, root, "notes.bin", "binary-ish", time.Hour)
	write(t, root, ".git/config.txt", "hidden refund", time.Hour)
	write(t, root, "drafts/.secret.md", "# Hidden refund", time.Hour)

	c := build(t, root, map[string]any{"path": ".", "url_prefix": "https://git.example/docs/"})
	s := conformance.NewSink()
	st, cur, _ := s.Run(t, c, "files", "")
	if st.Upserted != 3 || s.Count() != 3 {
		t.Fatalf("first sync: %+v, %d documents", st, s.Count())
	}
	if got := visible(s, "", "refund"); len(got) != 1 || got[0] != "Refund policy" {
		t.Errorf("anyone finds %v", got)
	}
	if d := s.Doc("files", "handbook/refunds.md"); d.URL != "https://git.example/docs/handbook/refunds.md" || d.UpdatedAt == 0 {
		t.Errorf("refunds: %+v", d)
	}
	if d := s.Doc("files", "handbook/wifi.txt"); d.Title != "wifi.txt" {
		t.Errorf("a text file is titled by its name: %q", d.Title)
	}
	if got := s.Doc("files", "leadership/comp.md").ACL; strings.Join(got, ",") != "group:files:leaders,user:ceo@acme.com" {
		t.Errorf("leadership ACL %v", got)
	}
	if got := visible(s, "ceo@acme.com", "refund"); len(got) != 2 {
		t.Errorf("the CEO finds %v", got)
	}
	if got := visible(s, "bob@acme.com", "compensation"); len(got) != 0 {
		t.Errorf("bob finds %v", got)
	}
	s.SetGroup("directory", "group:files:leaders", []string{"bob@acme.com"})
	if got := visible(s, "bob@acme.com", "compensation"); len(got) != 1 {
		t.Errorf("bob, given the group, finds %v", got)
	}

	// Nothing changed: nothing is read again.
	st, cur, _ = s.Run(t, c, "files", cur)
	if st.Upserted != 0 || st.Unchanged != 0 || st.Deleted != 0 {
		t.Errorf("second sync: %+v", st)
	}

	// Edit one file, delete another.
	write(t, root, "handbook/refunds.md", "# Refund policy\n\nAnnual plans can be refunded within 14 days.", 0)
	if err := os.Remove(filepath.Join(root, "handbook/wifi.txt")); err != nil {
		t.Fatal(err)
	}
	st, cur, _ = s.Run(t, c, "files", cur)
	if st.Upserted != 1 || st.Deleted != 1 {
		t.Errorf("edit and delete: %+v", st)
	}
	if d := s.Doc("files", "handbook/refunds.md"); !strings.Contains(d.Text, "14 days") {
		t.Errorf("edited text: %q", d.Text)
	}

	// Opening the leadership folder to everyone sends its files again with
	// the new ACL; their text is the same.
	write(t, root, "leadership/.quarry-acl", "public\n", 0)
	st, cur, _ = s.Run(t, c, "files", cur)
	if st.Upserted != 1 {
		t.Errorf("acl change: %+v", st)
	}
	if got := visible(s, "", "compensation"); len(got) != 1 {
		t.Errorf("anyone now finds %v", got)
	}

	// Locked down and replaced by something unreadable at once: the old text
	// must not stay behind with the old permissions.
	write(t, root, "leadership/plan.pdf", "not a pdf", 0)
	write(t, root, "leadership/comp.docx", "not a docx", 0)
	write(t, root, "leadership/.quarry-acl", "user:ceo@acme.com\n", 0)
	_, cur, _ = s.Run(t, c, "files", cur)
	for _, id := range []string{"leadership/plan.pdf", "leadership/comp.docx"} {
		if d := s.Doc("files", id); d == nil || d.Text != "" || strings.Join(d.ACL, ",") != "user:ceo@acme.com" {
			t.Errorf("%s should be indexed by title for the CEO only: %+v", id, d)
		}
	}
	os.Remove(filepath.Join(root, "leadership/plan.pdf"))
	os.Remove(filepath.Join(root, "leadership/comp.docx"))
	_, cur, _ = s.Run(t, c, "files", cur)

	// An empty .quarry-acl hides its folder: nobody may read it.
	write(t, root, "leadership/.quarry-acl", "# nobody\n", 0)
	st, _, _ = s.Run(t, c, "files", cur)
	if st.Deleted != 1 || s.Doc("files", "leadership/comp.md") != nil {
		t.Errorf("an empty ACL file should hide its folder: %+v", st)
	}
}

func TestConfigACLChangeSendsEverythingAgain(t *testing.T) {
	root := t.TempDir()
	write(t, root, "a.md", "# A\n\nalpha", time.Hour)
	write(t, root, "team/.quarry-acl", "group:files:team\n", time.Hour)
	write(t, root, "team/b.md", "# B\n\nbeta", time.Hour)
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, build(t, root, map[string]any{"path": root}), "files", "")

	c := build(t, root, map[string]any{"path": root, "acl": []string{"domain:ACME.com"}})
	st, _, _ := s.Run(t, c, "files", cur)
	if st.Upserted+st.Unchanged != 2 {
		t.Errorf("every file is sent again after an ACL change: %+v", st)
	}
	if got := s.Doc("files", "a.md").ACL; len(got) != 1 || got[0] != "domain:acme.com" {
		t.Errorf("a.md ACL %v", got)
	}
	if got := s.Doc("files", "team/b.md").ACL; len(got) != 1 || got[0] != "group:files:team" {
		t.Errorf("team/b.md keeps its folder's ACL: %v", got)
	}
}

func TestRootConfinement(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	outside := filepath.Join(base, "outside")
	write(t, root, "docs/a.md", "# A\n\ninside text", time.Hour)
	write(t, root, "docs/shared.md", "# Shared\n\nshared text", time.Hour)
	write(t, outside, "secret.md", "# Secret\n\nleaked text", time.Hour)
	write(t, outside, "dir/more.md", "# More\n\nleaked dir text", time.Hour)

	if _, err := New(json.RawMessage(`{"path":"docs"}`), connector.Env{}); err == nil {
		t.Error("an empty files root must disable the connector")
	}
	if _, err := New(json.RawMessage(`{"path":"`+outside+`"}`), connector.Env{FilesRoot: root}); err == nil {
		t.Error("a folder outside the root must be refused")
	}
	if _, err := New(json.RawMessage(`{"path":"../outside"}`), connector.Env{FilesRoot: root}); err == nil {
		t.Error("a relative path that leaves the root must be refused")
	}
	// A symlinked folder inside the root that points outside it.
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Fatal(err)
	}
	if _, err := New(json.RawMessage(`{"path":"escape"}`), connector.Env{FilesRoot: root}); err == nil {
		t.Error("a symlink out of the root must be refused")
	}

	docs := filepath.Join(root, "docs")
	// Symlinks inside the indexed folder: out to a file, out to a folder,
	// and to a file in the folder itself.
	for name, target := range map[string]string{
		"out.md":   filepath.Join(outside, "secret.md"),
		"rel.md":   "../../outside/secret.md",
		"outdir":   filepath.Join(outside, "dir"),
		"alias.md": "shared.md",
	} {
		if err := os.Symlink(target, filepath.Join(docs, name)); err != nil {
			t.Fatal(err)
		}
	}
	c := build(t, root, map[string]any{"path": "docs"})
	s := conformance.NewSink()
	s.Run(t, c, "files", "")
	for _, docs := range s.Docs {
		for id, d := range docs {
			if strings.Contains(d.Text, "leaked") {
				t.Errorf("%s holds text from outside the folder", id)
			}
		}
	}
	if s.Doc("files", "alias.md") == nil || s.Doc("files", "a.md") == nil {
		t.Errorf("files inside the folder are indexed, a symlink to one included: %v", s.Docs)
	}
	for _, id := range []string{"out.md", "rel.md", "outdir/more.md", "../outside/secret.md", "/etc/passwd", "../root/docs/a.md"} {
		if _, err := c.Fetch(context.Background(), id); !errors.Is(err, connector.ErrGone) {
			t.Errorf("fetch %q: %v, want ErrGone", id, err)
		}
	}

	// A folder swapped for a symlink out of the root after the source was
	// set up stops the run instead of reading outside.
	if err := os.RemoveAll(docs); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, docs); err != nil {
		t.Fatal(err)
	}
	if _, err := c.NextBatch(context.Background(), ""); err == nil {
		t.Error("a folder that now leaves the root must fail the run")
	}
	if _, err := c.Fetch(context.Background(), "secret.md"); err == nil {
		t.Error("fetch through a folder that now leaves the root must fail")
	}
}

func TestFetch(t *testing.T) {
	root := t.TempDir()
	body := make([]string, 1200)
	for i := range body {
		body[i] = fmt.Sprintf("word%d", i)
	}
	write(t, root, "long.md", "# Long one\n\n"+strings.Join(body, " "), time.Hour)
	write(t, root, "private/.quarry-acl", "user:ana@acme.com", time.Hour)
	write(t, root, "private/plan.txt", "the plan", time.Hour)
	c := build(t, root, map[string]any{"path": "."})
	s := conformance.NewSink()
	s.Run(t, c, "files", "")
	for _, id := range []string{"long.md", "private/plan.txt"} {
		d, err := c.Fetch(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		stored := s.Doc("files", id)
		if d.Text != stored.Text || d.Title != stored.Title || strings.Join(d.ACL, ",") != strings.Join(stored.ACL, ",") {
			t.Errorf("fetch %s differs from sync: %+v vs %+v", id, d, stored)
		}
	}
	if d, _ := c.Fetch(context.Background(), "long.md"); !strings.HasSuffix(d.Text, "word1199") {
		t.Errorf("long text cut: ...%s", d.Text[len(d.Text)-20:])
	}
	if err := os.Remove(filepath.Join(root, "long.md")); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"long.md", "private/.quarry-acl", "missing.md", "", "."} {
		if _, err := c.Fetch(context.Background(), id); !errors.Is(err, connector.ErrGone) {
			t.Errorf("fetch %q: %v, want ErrGone", id, err)
		}
	}
}

func TestLargeFoldersSpanBatchesAndBigFilesAreSkipped(t *testing.T) {
	root := t.TempDir()
	n := maxBatchFiles + 30
	for i := range n {
		write(t, root, fmt.Sprintf("notes/n%03d.txt", i), fmt.Sprintf("note number %d", i), time.Hour)
	}
	big := filepath.Join(root, "big.txt")
	if err := os.WriteFile(big, make([]byte, parse.MaxFileBytes+1), 0o644); err != nil {
		t.Fatal(err)
	}
	c := build(t, root, map[string]any{"path": "."})
	s := conformance.NewSink()
	st, cur, batches := s.Run(t, c, "files", "")
	if batches != 2 || st.Upserted != n || s.Count() != n {
		t.Errorf("%d batches, %+v, %d documents; want 2 batches and %d documents", batches, st, s.Count(), n)
	}
	if s.Doc("files", "big.txt") != nil {
		t.Error("a file over the size limit is skipped")
	}
	// Removing files is seen once the run is whole.
	for i := range 10 {
		if err := os.Remove(filepath.Join(root, fmt.Sprintf("notes/n%03d.txt", i))); err != nil {
			t.Fatal(err)
		}
	}
	st, _, batches = s.Run(t, c, "files", cur)
	if batches != 1 || st.Deleted != 10 || s.Count() != n-10 {
		t.Errorf("after removing 10: %d batches, %+v, %d documents", batches, st, s.Count())
	}
}

func TestBadConfig(t *testing.T) {
	root := t.TempDir()
	for _, cfg := range []string{`{}`, `{"path": ""}`, `{"path": ".", "acl": []}`, `{"path": 3}`,
		// A misspelt key would otherwise leave the files public.
		`{"path": ".", "acls": ["user:boss@acme.com"]}`} {
		if _, err := New(json.RawMessage(cfg), connector.Env{FilesRoot: root}); err == nil {
			t.Errorf("config %s should be refused", cfg)
		}
	}
	// A source stored before keys were checked still builds; the server
	// logs the key.
	if _, err := New(json.RawMessage(`{"path": ".", "acl": ["public"], "old_setting": 1}`), connector.Env{FilesRoot: root, StoredConfig: true}); err != nil {
		t.Errorf("a stored config with an unknown key: %v", err)
	}
	c, err := New(json.RawMessage(`{"path": "not-yet", "acl": ["public"]}`), connector.Env{FilesRoot: root})
	if err != nil {
		t.Fatalf("a folder that does not exist yet is accepted: %v", err)
	}
	if _, err := c.NextBatch(context.Background(), ""); err == nil {
		t.Error("a missing folder fails the run")
	}
}

func TestUnreadableACLFileHidesItsFolder(t *testing.T) {
	root := t.TempDir()
	write(t, root, "hr/salaries.md", "# Salaries\n\nBands for every level.", time.Hour)
	// A .quarry-acl that exists but cannot be read as a file.
	if err := os.MkdirAll(filepath.Join(root, "hr", ACLFile), 0o755); err != nil {
		t.Fatal(err)
	}
	s := conformance.NewSink()
	s.Run(t, build(t, root, map[string]any{"path": "."}), "files", "")
	if d := s.Doc("files", "hr/salaries.md"); d != nil && len(d.ACL) != 0 {
		t.Fatalf("an unreadable ACL file let the folder inherit %v", d.ACL)
	}
}

// A symlink is read as its target, and only when the link's folder has the
// target folder's ACL: a link must not publish a private, hidden or closed
// file, nor put its own name in front of the target's readers.
func TestSymlinkIsFollowedOnlyWithinOneACL(t *testing.T) {
	root := t.TempDir()
	write(t, root, "secret/.quarry-acl", "user:boss@acme.com\n", time.Hour)
	write(t, root, "secret/s.md", "# Salaries\n\nthe salary table", time.Hour)
	write(t, root, "board/.quarry-acl", "user:Boss@acme.com # the same reader\n", time.Hour)
	write(t, root, ".private/keys.txt", "the signing keys", time.Hour)
	write(t, root, "pub/open.md", "# Open\n\nthe open page", time.Hour)
	write(t, root, "pub/open.txt", "the open notes", time.Hour)
	write(t, root, "pub/blob.bin", "not text", time.Hour)
	write(t, root, "closed/.quarry-acl", "# nobody\n", time.Hour)
	write(t, root, "closed/c.md", "# Closed\n\nthe closed page", time.Hour)
	for link, target := range map[string]string{
		"board/pay.md":                "../secret/s.md",  // same ACL: followed
		"more/alias.md":               "../pub/open.md",  // both public: followed
		"pub/link.md":                 "../secret/s.md",  // wider folder
		"secret/open.md":              "../pub/open.md",  // narrower folder
		"closed/layoff-list-2027.txt": "../pub/open.txt", // a folder naming nobody
		"pub/notes.txt":               "../.private/keys.txt",
		"pub/closed.md":               "../closed/c.md",
		"pub/blob.md":                 "blob.bin", // a target parse cannot read
	} {
		p := filepath.Join(root, filepath.FromSlash(link))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, p); err != nil {
			t.Fatal(err)
		}
	}
	c := build(t, root, map[string]any{"path": "."})
	s := conformance.NewSink()
	s.Run(t, c, "files", "")
	if d := s.Doc("files", "board/pay.md"); d == nil || strings.Join(d.ACL, ",") != "user:boss@acme.com" || !strings.Contains(d.Text, "salary") {
		t.Errorf("a link to a file with the same ACL is read as the file: %+v", d)
	}
	if d := s.Doc("files", "more/alias.md"); d == nil || strings.Join(d.ACL, ",") != "public" {
		t.Errorf("a public link to a public file: %+v", d)
	}
	skipped := []string{"pub/link.md", "secret/open.md", "closed/layoff-list-2027.txt", "pub/notes.txt", "pub/closed.md", "pub/blob.md"}
	for _, id := range skipped {
		if d := s.Doc("files", id); d != nil {
			t.Errorf("%s was indexed: %+v", id, d)
		}
	}
	if got := visible(s, "", "salary"); len(got) != 0 {
		t.Errorf("anyone finds %v", got)
	}
	// The targets are indexed in their own right.
	if s.Doc("files", "pub/open.txt") == nil || s.Doc("files", "secret/s.md") == nil {
		t.Error("a target is indexed as itself")
	}

	d, err := c.Fetch(context.Background(), "board/pay.md")
	if err != nil || strings.Join(d.ACL, ",") != "user:boss@acme.com" || !strings.Contains(d.Text, "salary") {
		t.Errorf("fetch of a link within one ACL: %+v %v", d, err)
	}
	for _, id := range skipped {
		if _, err := c.Fetch(context.Background(), id); !errors.Is(err, connector.ErrGone) {
			t.Errorf("fetch %s: %v, want ErrGone", id, err)
		}
	}
}

// A run's later batches go on from its first walk instead of walking the
// folder again for every batch, and still resume from a cursor alone.
func TestARunWalksOnce(t *testing.T) {
	root := t.TempDir()
	n := 2*maxBatchFiles + 10
	for i := range n {
		write(t, root, fmt.Sprintf("notes/n%03d.txt", i), fmt.Sprintf("note number %d", i), time.Hour)
	}
	c := build(t, root, map[string]any{"path": "."})
	s := conformance.NewSink()
	st, cur, batches := s.Run(t, c, "files", "")
	if batches != 3 || st.Upserted != n || c.walks != 1 {
		t.Errorf("%d batches, %+v, %d walks; want 3 batches from one walk", batches, st, c.walks)
	}
	s.Run(t, c, "files", cur)
	if c.walks != 2 {
		t.Errorf("the next run walks again: %d walks", c.walks)
	}

	// A batch handed a cursor it did not return (another connector's, or
	// after a restart) walks again and goes on from the cursor.
	fresh := build(t, root, map[string]any{"path": "."})
	b, err := fresh.NextBatch(context.Background(), "")
	if err != nil || !b.More {
		t.Fatal(b.More, err)
	}
	other := build(t, root, map[string]any{"path": "."})
	b2, err := other.NextBatch(context.Background(), b.Cursor)
	if err != nil || other.walks != 1 || len(b2.Events) != maxBatchFiles {
		t.Fatalf("resume elsewhere: %d events, %d walks, %v", len(b2.Events), other.walks, err)
	}
	if up, ok := b2.Events[0].(connector.Upsert); !ok || up.Doc.ExternalID != fmt.Sprintf("notes/n%03d.txt", maxBatchFiles) {
		t.Errorf("resume starts at %+v", b2.Events[0])
	}
}

// A file replaced after the walk is not read under the ACL the walk worked
// out for the old one: here a public note swapped for a link to a private
// file between two batches of a run.
func TestFileSwappedDuringARunIsNotReadWithTheOldACL(t *testing.T) {
	root := t.TempDir()
	n := maxBatchFiles + 5
	for i := range n {
		write(t, root, fmt.Sprintf("notes/n%03d.txt", i), fmt.Sprintf("note number %d", i), time.Hour)
	}
	write(t, root, "secret/.quarry-acl", "user:boss@acme.com\n", time.Hour)
	write(t, root, "secret/s.txt", "the salary table", time.Hour)
	c := build(t, root, map[string]any{"path": "."})
	s := conformance.NewSink()
	b, err := c.NextBatch(context.Background(), "")
	if err != nil || !b.More {
		t.Fatal(b.More, err)
	}
	if _, err := s.Apply("files", b.Events); err != nil {
		t.Fatal(err)
	}
	swapped := filepath.Join(root, "notes", fmt.Sprintf("n%03d.txt", n-1))
	if err := os.Remove(swapped); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../secret/s.txt", swapped); err != nil {
		t.Fatal(err)
	}
	b, err = c.NextBatch(context.Background(), b.Cursor)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply("files", b.Events); err != nil {
		t.Fatal(err)
	}
	if got := visible(s, "", "salary"); len(got) != 0 {
		t.Errorf("a file swapped during the run was read with the old ACL: %v", got)
	}
	// The next run sees it as it is now: a link from a public folder to a
	// private one, which is not followed.
	s.Run(t, c, "files", b.Cursor)
	if d := s.Doc("files", fmt.Sprintf("notes/n%03d.txt", n-1)); d != nil {
		t.Errorf("after the next run: %+v", d)
	}
	if got := visible(s, "", "salary"); len(got) != 0 {
		t.Errorf("after the next run anyone finds %v", got)
	}
}

// Each batch of a run reads the ACLs again: a .quarry-acl added after the
// run's first batch applies to the files the later batches send, and a
// folder closed meanwhile has nothing left indexed once the run ends.
func TestACLChangedDuringARunAppliesToLaterBatches(t *testing.T) {
	for _, tc := range []struct {
		name, acl string
		want      []string // the ACL of the later files; nil for none
	}{
		{"narrowed", "user:boss@acme.com\n", []string{"user:boss@acme.com"}},
		{"closed", "# nobody\n", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			n := maxBatchFiles + 5
			for i := range n {
				write(t, root, fmt.Sprintf("notes/n%03d.txt", i), fmt.Sprintf("note number %d", i), time.Hour)
			}
			c := build(t, root, map[string]any{"path": "."})
			s := conformance.NewSink()
			b, err := c.NextBatch(context.Background(), "")
			if err != nil || !b.More {
				t.Fatal(b.More, err)
			}
			if _, err := s.Apply("files", b.Events); err != nil {
				t.Fatal(err)
			}
			write(t, root, "notes/"+ACLFile, tc.acl, 0)
			b, err = c.NextBatch(context.Background(), b.Cursor)
			if err != nil || b.More {
				t.Fatal(b.More, err)
			}
			if c.walks != 1 {
				t.Errorf("%d walks; the run's walk is kept", c.walks)
			}
			if _, err := s.Apply("files", b.Events); err != nil {
				t.Fatal(err)
			}
			for i := maxBatchFiles; i < n; i++ {
				d := s.Doc("files", fmt.Sprintf("notes/n%03d.txt", i))
				switch {
				case tc.want == nil && d != nil:
					t.Errorf("n%03d is indexed in a folder closed during the run: %v", i, d.ACL)
				case tc.want != nil && (d == nil || strings.Join(d.ACL, ",") != strings.Join(tc.want, ",")):
					t.Errorf("n%03d was sent with the ACL of the run's walk: %+v", i, d)
				}
			}
			if tc.want == nil && s.Count() != 0 {
				t.Errorf("%d documents left in a closed folder", s.Count())
			}
		})
	}
}

// A files source must say who may read its folder: with no acl, and no
// server-wide connectors.files.default_acl, it is refused rather than
// shared with everyone. The server's default applies where a source sets
// none; a source's own acl wins.
func TestACLIsRequired(t *testing.T) {
	root := t.TempDir()
	write(t, root, "a.md", "# Plans\n\nThe quarterly plan.", time.Hour)
	_, err := New(json.RawMessage(`{"path": "."}`), connector.Env{FilesRoot: root})
	if err == nil || !strings.Contains(err.Error(), "acl is required") {
		t.Fatalf("a source with no acl: %v", err)
	}
	// Stored before this check: refused too, so its sync fails and says so
	// rather than sharing the folder.
	if _, err := New(json.RawMessage(`{"path": "."}`), connector.Env{FilesRoot: root, StoredConfig: true}); err == nil {
		t.Fatal("a stored source with no acl is built")
	}
	for cfg, want := range map[string]string{
		`{"path": "."}`: "group:files:staff",
		`{"path": ".", "acl": ["user:a@acme.com"]}`: "user:a@acme.com",
		`{"path": ".", "default_acl": ["public"]}`:  "public",
	} {
		c, err := New(json.RawMessage(cfg), connector.Env{FilesRoot: root, FilesDefaultACL: []string{"group:files:staff"}})
		if err != nil {
			t.Fatalf("%s: %v", cfg, err)
		}
		s := conformance.NewSink()
		s.Run(t, c, "files", "")
		if got := strings.Join(s.Doc("files", "a.md").ACL, ","); got != want {
			t.Errorf("%s: acl %q, want %q", cfg, got, want)
		}
	}
}
