package files

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"testing"
	"time"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
)

// failingDir is a folder whose listing fails in one subfolder, as a folder
// that cannot be read would.
type failingDir struct {
	fs.FS
	bad string
}

func (f failingDir) ReadDir(name string) ([]fs.DirEntry, error) {
	if name == f.bad {
		return nil, &fs.PathError{Op: "readdirent", Path: name, Err: errors.New("input/output error")}
	}
	return fs.ReadDir(f.FS, name)
}

// Every run is a prune, but only from a whole walk: a folder that cannot be
// listed fails the run, and its files, and every other file gone, are
// removed only once a walk completes.
func TestFolderThatFailsToListRemovesNothing(t *testing.T) {
	root := t.TempDir()
	write(t, root, "a/one.md", "# One\n\nfirst", time.Hour)
	write(t, root, "b/two.md", "# Two\n\nsecond", time.Hour)
	write(t, root, "b/three.md", "# Three\n\nthird", time.Hour)
	write(t, root, "c/four.md", "# Four\n\nfourth", time.Hour)
	c := build(t, root, map[string]any{"path": "."})
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, c, "files", "")
	if s.Count() != 4 {
		t.Fatalf("%d documents", s.Count())
	}
	p, ok := connector.PruneStatus(cur)
	if !ok || p.Last == 0 || p.Error != "" {
		t.Errorf("prune state after a run: %+v", p)
	}
	if err := os.Remove(root + "/a/one.md"); err != nil {
		t.Fatal(err)
	}
	c.fsys = func(r *os.Root) fs.FS { return failingDir{r.FS(), "b"} }
	if _, err := c.NextBatch(context.Background(), cur); err == nil {
		t.Fatal("a folder that cannot be listed must fail the run")
	}
	if s.Doc("files", "b/two.md") == nil || s.Doc("files", "a/one.md") == nil {
		t.Error("a failed walk removed files")
	}
	// Once the folder lists again, the run ends in Retain and only the
	// file really gone is removed.
	c.fsys = nil
	st, _, _ := s.Run(t, c, "files", cur)
	if st.Deleted != 1 || s.Doc("files", "a/one.md") != nil || s.Count() != 3 {
		t.Errorf("after a whole walk: %+v, %d left", st, s.Count())
	}
}
