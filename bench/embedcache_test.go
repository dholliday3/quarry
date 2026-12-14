package bench

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/dholliday3/quarry/embed"
)

type counting struct {
	embed.Hash
	calls int
}

func (c *counting) EmbedPassages(ctx context.Context, t []string) ([][]float32, error) {
	c.calls += len(t)
	return c.Hash.EmbedPassages(ctx, t)
}

func TestEmbedCacheReusesVectorsAcrossRuns(t *testing.T) {
	dir := t.TempDir()
	inner := &counting{Hash: embed.Hash{Dims: 8}}
	c, err := OpenEmbedCache(inner, dir)
	if err != nil {
		t.Fatal(err)
	}
	first, _ := c.EmbedPassages(context.Background(), []string{"a b", "c d"})
	c.Close()
	// A torn record from an interrupted run is ignored.
	files, _ := filepath.Glob(filepath.Join(dir, "*.vec"))
	f, _ := os.OpenFile(files[0], os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{1, 2, 3})
	f.Close()

	inner.calls = 0
	c, err = OpenEmbedCache(inner, dir)
	if err != nil {
		t.Fatal(err)
	}
	again, _ := c.EmbedPassages(context.Background(), []string{"c d", "a b", "e f"})
	c.Close()
	if inner.calls != 1 {
		t.Fatalf("embedded %d texts, want only the new one", inner.calls)
	}
	if again[1][0] != first[0][0] || again[0][3] != first[1][3] {
		t.Fatal("cached vectors differ")
	}
}
