package advisor

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/sqlite"
)

// SampleDoc is one item read for the sample test.
type SampleDoc struct {
	ID          string
	Title       string
	Text        string
	Kind        string
	SourceBytes int64
	// Unreadable: the item could not be parsed.
	Unreadable bool
}

// Question is a test question with the document that answers it.
type Question struct {
	Text   string `json:"text"`
	Answer string `json:"answer"`
}

// QuestionWriter writes test questions about documents.
type QuestionWriter interface {
	Name() string
	Questions(ctx context.Context, docs []SampleDoc, n int) ([]Question, error)
}

// KnownItem asks for a document by a few of its rarest words, the way
// someone half-remembers a page. It needs no model, so it is the default;
// it tests finding the right document, not understanding paraphrase.
type KnownItem struct {
	// Words per question; default 4.
	Words int
}

func (KnownItem) Name() string { return "known-item (rare words from each document)" }

func (k KnownItem) Questions(_ context.Context, docs []SampleDoc, n int) ([]Question, error) {
	per := k.Words
	if per <= 0 {
		per = 4
	}
	df := map[string]int{}
	words := make([][]string, len(docs))
	for i, d := range docs {
		seen := map[string]bool{}
		for _, w := range tokens(d.Text) {
			if len([]rune(w)) < 4 || seen[w] {
				continue
			}
			seen[w] = true
			words[i] = append(words[i], w)
			df[w]++
		}
	}
	var out []Question
	for _, i := range spreadIdx(len(docs), n) {
		ws := slices.Clone(words[i])
		if len(ws) < per {
			continue
		}
		// Rarest first; ties by word so the same corpus gives the same test.
		sort.Slice(ws, func(a, b int) bool {
			if df[ws[a]] != df[ws[b]] {
				return df[ws[a]] < df[ws[b]]
			}
			return ws[a] < ws[b]
		})
		// Skip words found in only this document when there are enough
		// others: a word that appears once is often a typo or an id.
		pick := ws[:per]
		if shared := slices.DeleteFunc(slices.Clone(ws), func(w string) bool { return df[w] < 2 }); len(shared) >= per {
			pick = shared[:per]
		}
		out = append(out, Question{Text: strings.Join(pick, " "), Answer: docs[i].ID})
	}
	return out, nil
}

func tokens(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
}

func spreadIdx(total, n int) []int {
	idx := make([]int, total)
	for i := range idx {
		idx[i] = i
	}
	return spread(idx, n)
}

// SampleOptions configure a sample test.
type SampleOptions struct {
	Embedder  embed.Embedder
	Questions QuestionWriter
	// MaxQuestions; default 50.
	MaxQuestions int
	// Dir holds the throwaway database; default a new temporary folder,
	// removed afterwards.
	Dir string
}

// SampleResult is what the sample test measured.
type SampleResult struct {
	Documents   int    `json:"documents"`
	Unreadable  int    `json:"unreadable"`
	Passages    int64  `json:"passages"`
	TextBytes   int64  `json:"text_bytes"`
	SourceBytes int64  `json:"source_bytes"`
	FileBytes   int64  `json:"file_bytes"`
	Embedder    string `json:"embedder"`
	Questions   string `json:"question_writer"`
	// IndexSeconds includes embedding.
	IndexSeconds float64                    `json:"index_seconds"`
	Modes        map[search.Mode]ModeResult `json:"modes"`
	// Leaks counts results shown to someone who may not see them; it must
	// be 0.
	PermissionChecks int `json:"permission_checks"`
	Leaks            int `json:"permission_leaks"`
}

type ModeResult struct {
	Questions  int     `json:"questions"`
	RecallAt10 float64 `json:"recall_at_10"`
	MRRAt10    float64 `json:"mrr_at_10"`
	P50ms      float64 `json:"search_p50_ms"`
	P95ms      float64 `json:"search_p95_ms"`
}

// Sample indexes docs into a throwaway SQLite file, asks generated
// questions as people in different groups, and measures the answers.
func Sample(ctx context.Context, docs []SampleDoc, opt SampleOptions) (*SampleResult, error) {
	if opt.Embedder == nil {
		return nil, fmt.Errorf("sample test needs an embedder")
	}
	if opt.Questions == nil {
		opt.Questions = KnownItem{}
	}
	if opt.MaxQuestions <= 0 {
		opt.MaxQuestions = 50
	}
	dir := opt.Dir
	if dir == "" {
		d, err := os.MkdirTemp("", "quarry-advise-")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(d)
		dir = d
	}
	db, err := sqlite.Open(ctx, filepath.Join(dir, "sample.db"), sqlite.Options{})
	if err != nil {
		return nil, err
	}
	defer db.Close()
	const tenant = "sample"
	if err := db.EnsureTenant(ctx, tenant, "Sample"); err != nil {
		return nil, err
	}
	src, err := db.CreateSource(ctx, model.Source{TenantID: tenant, Kind: "push", Name: "sample"})
	if err != nil {
		return nil, err
	}

	res := &SampleResult{Embedder: opt.Embedder.Model(), Questions: opt.Questions.Name(), Modes: map[search.Mode]ModeResult{}}
	var readable []SampleDoc
	for _, d := range docs {
		if d.Unreadable || strings.TrimSpace(d.Text) == "" {
			res.Unreadable++
			continue
		}
		readable = append(readable, d)
		res.TextBytes += int64(len(d.Text))
		res.SourceBytes += d.SourceBytes
	}
	res.Documents = len(readable)
	if len(readable) == 0 {
		return res, nil
	}
	start := time.Now()
	n, err := index(ctx, db, opt.Embedder, tenant, src.ID, readable)
	if err != nil {
		return nil, fmt.Errorf("indexing the sample: %w", err)
	}
	res.IndexSeconds = time.Since(start).Seconds()
	res.Passages = int64(n)
	st, err := db.Stats(ctx)
	if err != nil {
		return nil, err
	}
	res.FileBytes = st.FileBytes

	qs, err := opt.Questions.Questions(ctx, readable, opt.MaxQuestions)
	if err != nil {
		return nil, fmt.Errorf("writing test questions: %w", err)
	}
	everyone := append([]string{acl.Public}, groups...)
	byID := map[string]string{}
	for _, d := range readable {
		byID[model.DocumentID(src.ID, d.ID)] = d.ID
	}
	ask := func(mode search.Mode, text string, toks []string) ([]string, float64, error) {
		q := search.Query{TenantID: tenant, Text: text, Model: opt.Embedder.Model(), Tokens: toks, Limit: 30, Mode: mode}
		if mode != search.Keyword {
			if q.Vector, err = opt.Embedder.EmbedQuery(ctx, text); err != nil {
				return nil, 0, err
			}
		}
		t := time.Now()
		hits, err := db.Search(ctx, q)
		took := float64(time.Since(t).Microseconds()) / 1000
		if err != nil {
			return nil, 0, err
		}
		var ids []string
		for _, h := range hits {
			// Every hit is checked, not only the first ten documents.
			if !slices.Contains(toks, groupOf(byID[h.DocumentID])) {
				res.Leaks++
			}
			if id := byID[h.DocumentID]; !slices.Contains(ids, id) && len(ids) < 10 {
				ids = append(ids, id)
			}
		}
		return ids, took, nil
	}
	for _, mode := range []search.Mode{search.Hybrid, search.Keyword, search.Vector} {
		mr := ModeResult{Questions: len(qs)}
		var times []float64
		for _, q := range qs {
			got, took, err := ask(mode, q.Text, everyone)
			if err != nil {
				return nil, err
			}
			times = append(times, took)
			if i := slices.Index(got, q.Answer); i >= 0 {
				mr.RecallAt10++
				mr.MRRAt10 += 1 / float64(i+1)
			}
			for _, g := range groups {
				toks := []string{acl.Public, g}
				if _, _, err := ask(mode, q.Text, toks); err != nil {
					return nil, err
				}
				res.PermissionChecks++
			}
		}
		if len(qs) > 0 {
			mr.RecallAt10 /= float64(len(qs))
			mr.MRRAt10 /= float64(len(qs))
		}
		mr.P50ms, mr.P95ms = pct(times, 0.5), pct(times, 0.95)
		res.Modes[mode] = mr
	}
	return res, nil
}

func pct(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := slices.Clone(xs)
	sort.Float64s(s)
	return s[max(0, min(int(math.Ceil(p*float64(len(s))))-1, len(s)-1))]
}

// Calibrate replaces default assumptions with what the sample measured.
func (r *SampleResult) Calibrate(a Assumptions, docs []SampleDoc) Assumptions {
	if r == nil || r.Documents == 0 {
		return a
	}
	a.TextRatio = maps(a.TextRatio)
	text, src := map[string]int64{}, map[string]int64{}
	for _, d := range docs {
		if d.Unreadable || d.SourceBytes == 0 {
			continue
		}
		text[d.Kind] += int64(len(d.Text))
		src[d.Kind] += d.SourceBytes
	}
	for k, s := range src {
		a.TextRatio[k] = float64(text[k]) / float64(s)
	}
	a.Measured = append(a.Measured, "text_ratio")
	if r.IndexSeconds > 0 && r.Passages >= 50 {
		a.PassagesPerSecond = float64(r.Passages) / r.IndexSeconds
		a.Measured = append(a.Measured, "passages_per_second")
	}
	return a
}

func maps(m map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
