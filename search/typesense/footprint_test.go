package typesense

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

// TestFootprint loads synthetic passages and reports what Typesense spends
// on them: memory, disk, import speed and search latency. Run it with
// QUARRY_TYPESENSE_FOOTPRINT=<passages>,<dims> (for example 20000,768) and
// -v. QUARRY_TYPESENSE_DATA_DIR, when set, is du'd for disk use.
func TestFootprint(t *testing.T) {
	spec := os.Getenv("QUARRY_TYPESENSE_FOOTPRINT")
	if spec == "" {
		t.Skip("set QUARRY_TYPESENSE_FOOTPRINT=<passages>,<dims> to measure Typesense's footprint")
	}
	var n, dims int
	if _, err := fmt.Sscanf(spec, "%d,%d", &n, &dims); err != nil {
		t.Fatalf("QUARRY_TYPESENSE_FOOTPRINT: %v", err)
	}
	ctx := context.Background()
	ix := newIndex(t, Config{Dims: dims})
	if keep := os.Getenv("QUARRY_TYPESENSE_FOOTPRINT_KEEP"); keep != "" {
		// Load into a named collection left in place, for poking at.
		cfg := ix.cfg
		cfg.Collection = keep
		var err error
		if ix, err = Open(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	}
	memBefore, diskBefore := ix.memory(ctx, t), dataDirBytes(t)

	r := rand.New(rand.NewSource(1))
	// A Zipf vocabulary of 30,000 words gives passages realistic term
	// statistics; passages are 400 words, Quarry's chunk size.
	vocab := make([]string, 30000)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("w%x", i*2654435761%1000003)
	}
	zipf := rand.NewZipf(r, 1.1, 1, uint64(len(vocab)-1))
	groups := 50
	passage := func(id int) store.IndexPassage {
		var b strings.Builder
		for i := 0; i < 400; i++ {
			b.WriteString(vocab[zipf.Uint64()])
			b.WriteByte(' ')
		}
		v := make([]float32, dims)
		var s float64
		for i := range v {
			v[i] = float32(r.NormFloat64())
			s += float64(v[i] * v[i])
		}
		for i := range v {
			v[i] /= float32(math.Sqrt(s))
		}
		tokens := []string{acl.Public}
		if r.Intn(10) >= 3 {
			tokens = []string{fmt.Sprintf("group:g:%d", r.Intn(groups))}
		}
		return store.IndexPassage{ID: int64(id), TenantID: "t", DocumentID: fmt.Sprintf("doc_%d", id/4), SourceID: "s",
			Title: "Title " + vocab[zipf.Uint64()] + " " + vocab[zipf.Uint64()], Text: b.String(), ACL: tokens,
			Model: "m", Embedding: v}
	}
	start := time.Now()
	const batch = 2000
	for lo := 1; lo <= n; lo += batch {
		var ps []store.IndexPassage
		var ids []string
		for id := lo; id < lo+batch && id <= n; id++ {
			p := passage(id)
			ps = append(ps, p)
			if len(ids) == 0 || ids[len(ids)-1] != p.DocumentID {
				ids = append(ids, p.DocumentID)
			}
		}
		if err := ix.Replace(ctx, ids, ps); err != nil {
			t.Fatal(err)
		}
	}
	took := time.Since(start)
	time.Sleep(2 * time.Second)
	memAfter, diskAfter := ix.memory(ctx, t), dataDirBytes(t)
	t.Logf("%d passages of 400 words with %d-dimension vectors imported in %v (%.0f passages/s)", n, dims, took.Round(time.Millisecond), float64(n)/took.Seconds())
	t.Logf("typesense memory: %.1f MiB more allocated (%.1f KiB per passage; raw vector is %.1f KiB)",
		float64(memAfter-memBefore)/(1<<20), float64(memAfter-memBefore)/float64(n)/1024, float64(dims*4)/1024)
	if diskBefore >= 0 {
		t.Logf("disk: %.1f MiB more (%.1f KiB per passage)", float64(diskAfter-diskBefore)/(1<<20), float64(diskAfter-diskBefore)/float64(n)/1024)
	}

	queries := make([]string, 50)
	for i := range queries {
		queries[i] = vocab[zipf.Uint64()%2000] + " " + vocab[zipf.Uint64()%5000] + " " + vocab[r.Intn(len(vocab))]
	}
	callers := map[string][]string{
		"broad (public + 3 groups, ~34%)": {acl.Public, "group:g:1", "group:g:2", "group:g:3"},
		"narrow (1 group, ~1.4%)":         {"group:g:7"},
	}
	names := make([]string, 0, len(callers))
	for k := range callers {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, who := range names {
		for _, mode := range []search.Mode{search.Keyword, search.Vector, search.Hybrid} {
			for _, h := range []HybridStrategy{HybridNative, HybridFuse} {
				if mode != search.Hybrid && h == HybridFuse {
					continue
				}
				ix.cfg.Hybrid = h
				var lat []time.Duration
				for _, text := range queries {
					q := search.Query{TenantID: "t", Text: text, Tokens: callers[who], Limit: 30, Mode: mode, Model: "m"}
					if mode != search.Keyword {
						q.Vector = passage(0).Embedding
					}
					s := time.Now()
					if _, err := ix.Search(ctx, q); err != nil {
						t.Fatal(err)
					}
					lat = append(lat, time.Since(s))
				}
				sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
				label := string(mode)
				if mode == search.Hybrid {
					label += " " + string(h)
				}
				t.Logf("%-32s %-14s p50 %-8v p95 %v", who, label, lat[len(lat)/2].Round(100*time.Microsecond), lat[len(lat)*95/100].Round(100*time.Microsecond))
			}
		}
	}
}

func (ix *Index) memory(ctx context.Context, t *testing.T) int64 {
	t.Helper()
	m, err := ix.client.Metrics().Retrieve(ctx)
	if err != nil {
		t.Fatal(err)
	}
	v, _ := strconv.ParseInt(fmt.Sprint(m["typesense_memory_allocated_bytes"]), 10, 64)
	return v
}

func dataDirBytes(t *testing.T) int64 {
	dir := os.Getenv("QUARRY_TYPESENSE_DATA_DIR")
	if dir == "" {
		return -1
	}
	out, err := exec.Command("du", "-sb", dir).Output()
	if err != nil {
		t.Logf("du %s: %v", dir, err)
		return -1
	}
	f := strings.Fields(string(out))
	v, _ := strconv.ParseInt(f[0], 10, 64)
	return v
}
