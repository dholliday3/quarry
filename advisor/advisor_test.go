package advisor_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/advisor"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
)

// inventory of n markdown files of size bytes each, all changed recently.
func inventory(n int, size int64) advisor.Inventory {
	k := advisor.KindStats{Items: n, Bytes: int64(n) * size}
	for range n {
		k.Sizes = append(k.Sizes, size)
	}
	return advisor.Inventory{Items: n, Bytes: k.Bytes, ByKind: map[string]advisor.KindStats{"md": k}, Changed30d: n}
}

func TestEstimateChunksEachItem(t *testing.T) {
	a := advisor.DefaultAssumptions()
	// 6 bytes a word: 600 bytes is 100 words (one passage); 6000 bytes is
	// 1000 words, which the 256-word, 32-overlap chunker cuts into 5.
	e := advisor.EstimateFor(inventory(10, 600), a)
	if e.Passages != 10 || e.Words != 1000 {
		t.Fatalf("small items: %+v", e)
	}
	e = advisor.EstimateFor(inventory(10, 6000), a)
	if e.Passages != 50 {
		t.Fatalf("long items: %d passages", e.Passages)
	}
	if e.VectorBytes != 50*int64((a.Dims+48)*5/4)+10*200 || e.EmbedCostUSD <= 0 || e.IndexTime <= 0 {
		t.Fatalf("costs: %+v", e)
	}
	io := a
	io.IndexOnly = true
	if advisor.EstimateFor(inventory(10, 6000), io).FileBytes >= e.FileBytes {
		t.Fatal("index-only should need a smaller file")
	}
}

func TestAdviseSmallIsSQLiteAndBigIsPostgres(t *testing.T) {
	a := advisor.DefaultAssumptions()
	l := advisor.DefaultLimits()
	small := advisor.Advise(inventory(2000, 3000), a, nil, l)
	if small.Tier != advisor.SQLite {
		t.Fatalf("2,000 notes should fit SQLite: %v", small.Reasons)
	}
	big := advisor.Advise(inventory(400_000, 6000), a, nil, l)
	if big.Tier != advisor.Postgres || !strings.Contains(strings.Join(big.Reasons, " "), "passages") {
		t.Fatalf("1.2M passages should go to Postgres: %v", big.Reasons)
	}
	l.NeedsHighAvailability = true
	if ha := advisor.Advise(inventory(10, 3000), a, nil, l); ha.Tier != advisor.Postgres {
		t.Fatal("high availability needs Postgres")
	}
}

func TestAdviseOnSlowMachineOrBigVectors(t *testing.T) {
	a := advisor.DefaultAssumptions()
	a.Dims = 3072
	a.ScanNanosPerFloat = 0.5
	adv := advisor.Advise(inventory(60_000, 3000), a, nil, advisor.DefaultLimits())
	if adv.Tier != advisor.Postgres || !strings.Contains(strings.Join(adv.Reasons, " "), "vector search") {
		t.Fatalf("large vectors should push to Postgres: %v %+v", adv.Reasons, adv.Grown)
	}
}

func sampleDocs(t *testing.T) []advisor.SampleDoc {
	t.Helper()
	data, err := os.ReadFile("../examples/eval/sample/corpus.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	var out []advisor.SampleDoc
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var d struct {
			ID    string `json:"_id"`
			Title string `json:"title"`
			Text  string `json:"text"`
		}
		if err := json.Unmarshal([]byte(line), &d); err != nil {
			t.Fatal(err)
		}
		out = append(out, advisor.SampleDoc{ID: d.ID, Title: d.Title, Text: d.Text, Kind: "md", SourceBytes: int64(len(d.Text))})
	}
	return out
}

func TestSampleFindsDocumentsAndLeaksNothing(t *testing.T) {
	docs := sampleDocs(t)
	docs = append(docs, advisor.SampleDoc{ID: "scan.pdf", Kind: "pdf", Unreadable: true})
	res, err := advisor.Sample(context.Background(), docs, advisor.SampleOptions{Embedder: embed.Hash{Dims: 128}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Documents != 36 || res.Unreadable != 1 || res.Passages != 36 {
		t.Fatalf("counts: %+v", res)
	}
	if res.Leaks != 0 || res.PermissionChecks == 0 {
		t.Fatalf("leaks %d of %d", res.Leaks, res.PermissionChecks)
	}
	for _, m := range []search.Mode{search.Hybrid, search.Keyword} {
		if r := res.Modes[m]; r.Questions < 30 || r.RecallAt10 < 0.9 {
			t.Errorf("%s: %+v", m, r)
		}
	}
	a := res.Calibrate(advisor.DefaultAssumptions(), docs)
	if a.TextRatio["md"] != 1 {
		t.Fatalf("calibrated ratio %v", a.TextRatio["md"])
	}
	adv := advisor.Advise(inventory(36, 300), a, res, advisor.DefaultLimits())
	if adv.SearchWorks == nil || !*adv.SearchWorks {
		t.Fatalf("search should work: %v", adv.Warnings)
	}
}

func TestDirScanSkipsHiddenAndCountsUnsupported(t *testing.T) {
	root := t.TempDir()
	write := func(name, body string) {
		p := filepath.Join(root, name)
		os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("a.md", "# Alpha\nhello")
	write("sub/b.txt", "bravo text")
	write("photo.raw", "\x00\x01")
	write(".git/config", "x")
	write(".hidden.md", "x")
	write("private/.quarry-acl", "# nobody\n")
	write("private/secret.md", "hidden by acl")
	os.Symlink("/etc/hostname", filepath.Join(root, "outside.txt"))
	os.Symlink("a.md", filepath.Join(root, "inside.md"))
	old := time.Now().Add(-90 * 24 * time.Hour)
	os.Chtimes(filepath.Join(root, "a.md"), old, old)
	inv, err := advisor.Take(context.Background(), advisor.Dir{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	// a.md, sub/b.txt and the inside.md link (old, like a.md); photo.raw
	// unsupported; the private folder and the outside link left out.
	if inv.Items != 3 || inv.Unsupported != 1 || inv.Changed30d != 1 {
		t.Fatalf("%+v", inv)
	}
	docs, err := advisor.Dir{Root: root}.Sample(context.Background(), 10)
	if err != nil || len(docs) != 3 || !strings.Contains(docs[0].Text, "hello") {
		t.Fatalf("sample %+v %v", docs, err)
	}
}

// The scan leaves out what the files connector would: it uses the same ACL
// rules, so a folder opened below a closed one is counted however many
// files it holds, an unreadable .quarry-acl closes its folder, and a link
// is judged by its target and counted only when its folder has the same ACL.
func TestDirScanFollowsTheFilesConnectorsACLs(t *testing.T) {
	root := t.TempDir()
	write := func(name, body string) {
		p := filepath.Join(root, name)
		os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(".quarry-acl", "# nobody\n")
	write("top.md", "closed")
	write("open/.quarry-acl", "user:ana@acme.com\n")
	write("open/sub/one.md", "one")
	write("open/sub/two.md", "two")
	write("open/sub/three.md", "three")
	write("open/locked/x.md", "locked")
	os.MkdirAll(filepath.Join(root, "open/locked/.quarry-acl"), 0o755) // unreadable as a file
	write(".private/keys.txt", "keys")
	os.Symlink("../.private/keys.txt", filepath.Join(root, "open/keys.txt"))
	os.Symlink("../top.md", filepath.Join(root, "open/top.md"))
	// Links are followed only between folders with the same ACL.
	write("other/.quarry-acl", "user:bo@acme.com\n")
	write("other/o.md", "other")
	os.Symlink("one.md", filepath.Join(root, "open/sub/alias.md"))
	os.Symlink("../../other/o.md", filepath.Join(root, "open/sub/o.md"))
	os.Symlink("open/sub/one.md", filepath.Join(root, "layoffs.md"))
	var got []string
	err := advisor.Dir{Root: root}.Scan(context.Background(), func(it advisor.Item) error {
		got = append(got, it.ExternalID)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "open/sub/alias.md,open/sub/one.md,open/sub/three.md,open/sub/two.md,other/o.md" {
		t.Fatalf("scanned %v", got)
	}
}

// recording keeps the passage texts it was asked to embed.
type recording struct {
	embed.Hash
	inputs []string
}

func (r *recording) EmbedPassages(ctx context.Context, texts []string) ([][]float32, error) {
	r.inputs = append(r.inputs, texts...)
	return r.Hash.EmbedPassages(ctx, texts)
}

// The sample is indexed as the engine indexes a push source, so what it
// measures is what Quarry would do.
func TestSampleBuildsPassagesAsTheEngineDoes(t *testing.T) {
	text := strings.Repeat("parking garage permits ", 200)
	rec := &recording{Hash: embed.Hash{Dims: 32}}
	docs := []advisor.SampleDoc{{ID: "a.md", Title: "Parking", Text: text, Kind: "md"}}
	if _, err := advisor.Sample(context.Background(), docs, advisor.SampleOptions{Embedder: rec}); err != nil {
		t.Fatal(err)
	}
	_, want := engine.Passages(model.Source{Kind: "push"}, "Parking", text)
	if strings.Join(rec.inputs, "\x00") != strings.Join(want, "\x00") {
		t.Fatalf("embedded %d inputs, the engine would embed %d:\n%q\n%q", len(rec.inputs), len(want), rec.inputs, want)
	}
}
