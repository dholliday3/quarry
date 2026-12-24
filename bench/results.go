package bench

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

// Results is everything one run measured. It is written as JSON and
// rendered as markdown.
type Results struct {
	Label       string         `json:"label"`
	StartedAt   time.Time      `json:"started_at"`
	Dataset     DatasetInfo    `json:"dataset"`
	Setup       Setup          `json:"setup"`
	Index       IndexResult    `json:"index"`
	Modes       []ModeResult   `json:"modes"`
	Permissions *PermResult    `json:"permissions,omitempty"`
	Resources   Resources      `json:"resources"`
	Content     *ContentResult `json:"content_modes,omitempty"`
	Gates       []GateResult   `json:"gates,omitempty"`
	Notes       []string       `json:"notes,omitempty"`
}

type DatasetInfo struct {
	Name     string      `json:"name"`
	Kind     string      `json:"kind"`
	Docs     int         `json:"docs"`
	Passages int         `json:"passages"`
	Queries  int         `json:"queries"`
	Synth    *SynthStats `json:"synthetic,omitempty"`
}

type Setup struct {
	Backend    string  `json:"backend"`
	Index      string  `json:"index"`
	Embedder   string  `json:"embedder"` // hash or model
	EmbedModel string  `json:"embed_model"`
	Fusion     string  `json:"fusion,omitempty"`
	Alpha      float64 `json:"alpha,omitempty"`
	// AssistModel is the chat model the assisted mode used, if any.
	AssistModel  string `json:"assist_model,omitempty"`
	Dims         int    `json:"dims"`
	ContentMode  string `json:"content_mode"`
	Concurrency  int    `json:"concurrency"`
	Warmup       int    `json:"warmup"`
	IndexWorkers int    `json:"index_workers"`
	K            int    `json:"k"`
	GoVersion    string `json:"go_version"`
	CPUs         int    `json:"cpus"`
	Host         string `json:"host"`
}

type IndexResult struct {
	Docs           int     `json:"docs"`
	Passages       int     `json:"passages"`
	StoreSeconds   float64 `json:"store_seconds"`
	WallSeconds    float64 `json:"wall_seconds"`
	DocsPerSec     float64 `json:"docs_per_sec"`
	PassagesPerSec float64 `json:"passages_per_sec"`
	VacuumSeconds  float64 `json:"vacuum_seconds,omitempty"`
}

type ModeResult struct {
	Mode    string             `json:"mode"`
	Queries int                `json:"queries"`
	NDCG    float64            `json:"ndcg@k"`
	Recall  float64            `json:"recall@k"`
	MRR     float64            `json:"mrr@k"`
	Latency Latency            `json:"latency"`
	QPS     float64            `json:"qps"`
	Errors  int                `json:"errors"`
	ByStyle map[string]float64 `json:"ndcg_by_style,omitempty"`
	// Limits says whether a search's limit changes its results' order.
	Limits *LimitStats `json:"limits,omitempty"`
	// OffTopic is what searches for things the corpus does not hold return.
	OffTopic *OffTopicStats `json:"off_topic,omitempty"`
	// Superseded says how older copies of documents rank (Supersede).
	Superseded *SupersededStats `json:"superseded,omitempty"`
	// Assist is what the assisted mode's model calls cost, per search.
	Assist *AssistStats `json:"assist,omitempty"`
}

// LimitStats compare each sampled query's results at several limits. A
// smaller limit should return the start of what a larger one does.
type LimitStats struct {
	Queries int   `json:"queries"`
	Limits  []int `json:"limits"`
	// TopChanged counts queries whose first result differs between limits,
	// Reordered those where any shared position does.
	TopChanged int `json:"top_changed"`
	Reordered  int `json:"reordered"`
}

// OffTopicStats say how well a search tells that it found nothing.
type OffTopicStats struct {
	Queries int `json:"queries"`
	// Documents and Bytes are what one such search returns on average.
	Documents float64 `json:"documents"`
	Bytes     float64 `json:"bytes"`
	// NoMatch is the share of these searches that return nothing or only
	// weak matches; FalseNoMatch the same share of the dataset's own
	// queries, which do have an answer.
	NoMatch      float64 `json:"no_match"`
	FalseNoMatch float64 `json:"false_no_match"`
}

// SupersededStats count pairs of a document and its older copy.
type SupersededStats struct {
	Pairs int `json:"pairs"`
	// Found is the pairs with the current version in the results, and
	// OldFirst those with the older copy above it, or alone.
	Found    int `json:"found"`
	OldFirst int `json:"old_first"`
}

// AssistStats are what assisted searches did and cost, over the searches
// that returned results.
type AssistStats struct {
	Searches int `json:"searches"`
	// Means per search.
	PromptTokens     float64 `json:"prompt_tokens"`
	CompletionTokens float64 `json:"completion_tokens"`
	ModelCalls       float64 `json:"model_calls"`
	// Picked is the mean number of documents the model kept, over the
	// searches whose pick step worked.
	Picked float64 `json:"picked"`
	// RewriteFailures counts searches that went on with the question as
	// asked; Fallbacks those whose pick step failed, so plain merged
	// results were returned.
	RewriteFailures int    `json:"rewrite_failures"`
	Fallbacks       int    `json:"fallbacks"`
	FirstFailure    string `json:"first_failure,omitempty"`
}

type PermResult struct {
	Searches       int `json:"searches"`
	ResultsChecked int `json:"results_checked"`
	Leaks          int `json:"leaks"`
	// Unknown results are ids the dataset does not have; counted as leaks.
	Unknown int `json:"unknown"`
	// VisibleRecall is Recall@k over the relevant documents each checked
	// person may see, averaged over pairs with at least one.
	VisibleRecall      float64            `json:"visible_recall@k"`
	VisibleRecallPairs int                `json:"visible_recall_pairs"`
	ByMode             map[string]float64 `json:"visible_recall_by_mode,omitempty"`
	Examples           []string           `json:"leak_examples,omitempty"`
}

type TableSize struct {
	Name    string `json:"name"`
	Total   int64  `json:"total_bytes"`
	Heap    int64  `json:"heap_bytes"`
	Toast   int64  `json:"toast_bytes"`
	Indexes int64  `json:"indexes_bytes"`
}

type IndexSize struct {
	Table string `json:"table"`
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
}

type PGSizes struct {
	Tables  []TableSize `json:"tables"`
	Indexes []IndexSize `json:"indexes"`
	Total   int64       `json:"total_bytes"`
}

// SQLiteResources is the sqlite backend's file and in-memory vectors.
type SQLiteResources struct {
	FileBytes   int64 `json:"file_bytes"`
	VectorBytes int64 `json:"vector_bytes"`
	Documents   int64 `json:"documents"`
	Passages    int64 `json:"passages"`
}

type Resources struct {
	Postgres     *PGSizes         `json:"postgres,omitempty"`
	SQLite       *SQLiteResources `json:"sqlite,omitempty"`
	BenchRSS     int64            `json:"bench_rss_bytes"`
	BenchPeakRSS int64            `json:"bench_peak_rss_bytes"`
	GoHeap       int64            `json:"go_heap_bytes"`
}

type ContentSide struct {
	Mode         string  `json:"mode"`
	DocBytes     int64   `json:"document_bytes"`
	PassageBytes int64   `json:"passage_bytes"`
	BytesPerDoc  float64 `json:"bytes_per_doc"`
	Fetch        Latency `json:"fetch"`
	FetchErrors  int     `json:"fetch_errors"`
}

type ContentResult struct {
	Docs      int         `json:"docs"`
	Full      ContentSide `json:"full"`
	IndexOnly ContentSide `json:"index_only"`
	// FetchDelayMS is the simulated source latency added to live reads.
	FetchDelayMS float64 `json:"fetch_delay_ms"`
}

const mib = 1 << 20

// Metrics flattens the results into the names gates use.
func (r *Results) Metrics() map[string]float64 {
	m := map[string]float64{
		"index.docs_per_sec":          r.Index.DocsPerSec,
		"index.passages_per_sec":      r.Index.PassagesPerSec,
		"index.wall_s":                r.Index.WallSeconds,
		"index.passages":              float64(r.Index.Passages),
		"resources.bench_peak_rss_mb": float64(r.Resources.BenchPeakRSS) / mib,
	}
	k := r.Setup.K
	for _, mr := range r.Modes {
		p := mr.Mode + "."
		m[p+fmt.Sprintf("ndcg@%d", k)] = mr.NDCG
		m[p+fmt.Sprintf("recall@%d", k)] = mr.Recall
		m[p+fmt.Sprintf("mrr@%d", k)] = mr.MRR
		m[p+"p50_ms"] = mr.Latency.P50
		m[p+"p95_ms"] = mr.Latency.P95
		m[p+"p99_ms"] = mr.Latency.P99
		m[p+"mean_ms"] = mr.Latency.Mean
		m[p+"qps"] = mr.QPS
		m[p+"errors"] = float64(mr.Errors)
		if l := mr.Limits; l != nil {
			m[p+"limit_top_changed"] = float64(l.TopChanged)
			m[p+"limit_reordered"] = float64(l.Reordered)
		}
		if o := mr.OffTopic; o != nil {
			m[p+"off_topic_documents"] = o.Documents
			m[p+"off_topic_no_match"] = o.NoMatch
			m[p+"false_no_match"] = o.FalseNoMatch
		}
		if s := mr.Superseded; s != nil {
			m[p+"old_first"] = float64(s.OldFirst)
		}
		if a := mr.Assist; a != nil {
			m[p+"prompt_tokens"] = a.PromptTokens
			m[p+"completion_tokens"] = a.CompletionTokens
			m[p+"model_calls"] = a.ModelCalls
			m[p+"picked"] = a.Picked
			m[p+"fallbacks"] = float64(a.Fallbacks)
			m[p+"rewrite_failures"] = float64(a.RewriteFailures)
		}
	}
	if pr := r.Permissions; pr != nil {
		m["permissions.leaks"] = float64(pr.Leaks)
		m["permissions.checks"] = float64(pr.ResultsChecked)
		m[fmt.Sprintf("permissions.visible_recall@%d", k)] = pr.VisibleRecall
	}
	if pg := r.Resources.Postgres; pg != nil {
		m["resources.pg_total_mb"] = float64(pg.Total) / mib
	}
	if sq := r.Resources.SQLite; sq != nil {
		m["resources.sqlite_file_mb"] = float64(sq.FileBytes) / mib
		m["resources.sqlite_vector_mb"] = float64(sq.VectorBytes) / mib
	}
	if c := r.Content; c != nil {
		m["content.full_bytes_per_doc"] = c.Full.BytesPerDoc
		m["content.index_only_bytes_per_doc"] = c.IndexOnly.BytesPerDoc
		m["content.full_fetch_p95_ms"] = c.Full.Fetch.P95
		m["content.index_only_fetch_p95_ms"] = c.IndexOnly.Fetch.P95
	}
	return m
}

// Info is what gates match on.
func (r *Results) Info() RunInfo {
	return RunInfo{Dataset: r.Dataset.Name, Passages: r.Index.Passages, Embedder: r.Setup.Embedder, Backend: r.Setup.Backend}
}

// WriteJSON writes the results to a file.
func (r *Results) WriteJSON(file string) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(file, append(data, '\n'), 0o644)
}

// ReadResults reads a results file.
func ReadResults(file string) (*Results, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var r Results
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	return &r, nil
}

func mb(b int64) string { return fmt.Sprintf("%.1f MiB", float64(b)/mib) }

func f3(v float64) string { return fmt.Sprintf("%.3f", v) }

func ms(v float64) string { return fmt.Sprintf("%.1f", v) }

// Markdown renders one run.
func (r *Results) Markdown() string {
	var b strings.Builder
	k := r.Setup.K
	title := r.Label
	if title == "" {
		title = r.Dataset.Name + " on " + r.Setup.Backend
	}
	fmt.Fprintf(&b, "## %s\n\n", title)
	fmt.Fprintf(&b, "%s (%s): %d documents, %d passages, %d queries. Backend %s (%s); embedder %s (%s, %d dims); content mode %s; %d concurrent searches after %d warm-up queries; %d CPUs, %s.\n\n",
		r.Dataset.Name, r.Dataset.Kind, r.Index.Docs, r.Index.Passages, r.Dataset.Queries, r.Setup.Backend, r.Setup.Index,
		r.Setup.Embedder, r.Setup.EmbedModel, r.Setup.Dims, r.Setup.ContentMode, r.Setup.Concurrency, r.Setup.Warmup, r.Setup.CPUs, r.Setup.GoVersion)

	fmt.Fprintf(&b, "| Mode | nDCG@%d | Recall@%d | MRR@%d | p50 ms | p95 ms | p99 ms | QPS | Errors |\n", k, k, k)
	b.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
	for _, m := range r.Modes {
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %.0f | %d |\n", m.Mode, f3(m.NDCG), f3(m.Recall), f3(m.MRR),
			ms(m.Latency.P50), ms(m.Latency.P95), ms(m.Latency.P99), m.QPS, m.Errors)
	}
	for _, m := range r.Modes {
		if o := m.OffTopic; o != nil {
			fmt.Fprintf(&b, "\n%s, %d questions the corpus does not answer: %.1f documents and %.0f characters each; no match or only weak ones for %.0f%% of them, and for %.1f%% of the questions it does answer.\n",
				m.Mode, o.Queries, o.Documents, o.Bytes, 100*o.NoMatch, 100*o.FalseNoMatch)
		}
		if l := m.Limits; l != nil {
			fmt.Fprintf(&b, "\n%s at limits %v: the first result differs for %d of %d queries, any for %d.\n", m.Mode, l.Limits, l.TopChanged, l.Queries, l.Reordered)
		}
		if s := m.Superseded; s != nil {
			fmt.Fprintf(&b, "\n%s, %d documents with an older copy: the older one came first for %d.\n", m.Mode, s.Pairs, s.OldFirst)
		}
		if a := m.Assist; a != nil {
			fmt.Fprintf(&b, "\n%s (model %s): %.0f prompt and %.0f completion tokens, %.1f model calls and %.1f documents picked per search; of %d searches, %d fell back to unpicked results and %d searched without rewrites.\n",
				m.Mode, r.Setup.AssistModel, a.PromptTokens, a.CompletionTokens, a.ModelCalls, a.Picked, a.Searches, a.Fallbacks, a.RewriteFailures)
		}
	}
	if len(r.Modes) > 0 && len(r.Modes[0].ByStyle) > 0 {
		var styles []string
		for s := range r.Modes[0].ByStyle {
			styles = append(styles, s)
		}
		sort.Strings(styles)
		fmt.Fprintf(&b, "\nnDCG@%d by query style:\n\n| Mode | %s |\n|---%s|\n", k, strings.Join(styles, " | "), strings.Repeat("|---", len(styles)))
		for _, m := range r.Modes {
			row := []string{}
			for _, s := range styles {
				row = append(row, f3(m.ByStyle[s]))
			}
			fmt.Fprintf(&b, "| %s | %s |\n", m.Mode, strings.Join(row, " | "))
		}
	}

	b.WriteString("\n| Indexing | |\n| --- | --- |\n")
	fmt.Fprintf(&b, "| Documents/s | %.0f |\n| Passages/s | %.0f |\n| Store write | %.1f s |\n", r.Index.DocsPerSec, r.Index.PassagesPerSec, r.Index.StoreSeconds)
	fmt.Fprintf(&b, "| Wall | %.1f s |\n", r.Index.WallSeconds)
	if r.Index.VacuumSeconds > 0 {
		fmt.Fprintf(&b, "| VACUUM ANALYZE (not counted) | %.1f s |\n", r.Index.VacuumSeconds)
	}

	if p := r.Permissions; p != nil {
		fmt.Fprintf(&b, "\n| Permissions | |\n| --- | --- |\n| Searches as sampled people | %d |\n| Results checked | %d |\n| Leaks | %d |\n| Unknown ids | %d |\n| Recall@%d of visible relevant docs | %s (%d pairs)%s |\n",
			p.Searches, p.ResultsChecked, p.Leaks, p.Unknown, k, f3(p.VisibleRecall), p.VisibleRecallPairs, byMode(p.ByMode))
		for _, e := range p.Examples {
			fmt.Fprintf(&b, "\n- leak: %s", e)
		}
		if len(p.Examples) > 0 {
			b.WriteString("\n")
		}
	}

	b.WriteString("\n| Resources | |\n| --- | --- |\n")
	if pg := r.Resources.Postgres; pg != nil {
		for _, t := range pg.Tables {
			fmt.Fprintf(&b, "| Postgres %s | %s (heap %s, toast %s, indexes %s) |\n", t.Name, mb(t.Total), mb(t.Heap), mb(t.Toast), mb(t.Indexes))
		}
		for _, ix := range pg.Indexes {
			fmt.Fprintf(&b, "| index %s | %s |\n", ix.Name, mb(ix.Bytes))
		}
	}
	if sq := r.Resources.SQLite; sq != nil {
		fmt.Fprintf(&b, "| SQLite file | %s |\n| SQLite vectors in memory | %s |\n", mb(sq.FileBytes), mb(sq.VectorBytes))
	}
	fmt.Fprintf(&b, "| Bench process RSS (peak) | %s (%s) |\n", mb(r.Resources.BenchRSS), mb(r.Resources.BenchPeakRSS))

	if c := r.Content; c != nil {
		fmt.Fprintf(&b, "\nContent modes, %d documents each (live reads %.0f ms simulated source latency):\n\n", c.Docs, c.FetchDelayMS)
		b.WriteString("| Mode | Document rows | Passage rows | Bytes/doc | Fetch p50 ms | Fetch p95 ms | Errors |\n| --- | --- | --- | --- | --- | --- | --- |\n")
		for _, s := range []ContentSide{c.Full, c.IndexOnly} {
			fmt.Fprintf(&b, "| %s | %s | %s | %.0f | %s | %s | %d |\n", s.Mode, mb(s.DocBytes), mb(s.PassageBytes), s.BytesPerDoc, ms(s.Fetch.P50), ms(s.Fetch.P95), s.FetchErrors)
		}
	}

	if len(r.Gates) > 0 {
		b.WriteString("\n| Gate | Metric | Actual | Needs | Result |\n| --- | --- | --- | --- | --- |\n")
		for _, g := range r.Gates {
			actual, needs := "", ""
			if g.Status != "skip" {
				actual, needs = f3(g.Actual), g.Op+" "+f3(g.Threshold)
			}
			res := strings.ToUpper(g.Status)
			if g.Reason != "" {
				res += " (" + g.Reason + ")"
			}
			fmt.Fprintf(&b, "| %s | %s | %s | %s | %s |\n", g.Name, g.Metric, actual, needs, res)
		}
	}
	for _, n := range r.Notes {
		fmt.Fprintf(&b, "\n- %s", n)
	}
	if len(r.Notes) > 0 {
		b.WriteString("\n")
	}
	return b.String()
}

func byMode(m map[string]float64) string {
	if len(m) == 0 {
		return ""
	}
	var parts []string
	for _, mode := range []string{"keyword", "vector", "hybrid"} {
		if v, ok := m[mode]; ok {
			parts = append(parts, mode+" "+f3(v))
		}
	}
	return "; " + strings.Join(parts, ", ")
}

// CompareMarkdown puts runs side by side, one column each.
func CompareMarkdown(runs []*Results) string {
	if len(runs) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("| Metric |")
	for _, r := range runs {
		label := r.Label
		if label == "" {
			label = r.Dataset.Name + " " + r.Setup.Backend
		}
		fmt.Fprintf(&b, " %s |", label)
	}
	b.WriteString("\n| --- |" + strings.Repeat(" --- |", len(runs)) + "\n")
	row := func(name string, f func(r *Results) string) {
		fmt.Fprintf(&b, "| %s |", name)
		for _, r := range runs {
			fmt.Fprintf(&b, " %s |", f(r))
		}
		b.WriteString("\n")
	}
	row("Dataset", func(r *Results) string { return r.Dataset.Name })
	row("Backend", func(r *Results) string { return r.Setup.Index })
	row("Embedder", func(r *Results) string { return r.Setup.EmbedModel })
	row("Content mode", func(r *Results) string { return r.Setup.ContentMode })
	row("Documents / passages", func(r *Results) string { return fmt.Sprintf("%d / %d", r.Index.Docs, r.Index.Passages) })
	row("Queries", func(r *Results) string { return fmt.Sprint(r.Dataset.Queries) })
	modes := map[string]bool{}
	var order []string
	for _, r := range runs {
		for _, m := range r.Modes {
			if !modes[m.Mode] {
				modes[m.Mode] = true
				order = append(order, m.Mode)
			}
		}
	}
	get := func(r *Results, mode string) *ModeResult {
		for i := range r.Modes {
			if r.Modes[i].Mode == mode {
				return &r.Modes[i]
			}
		}
		return nil
	}
	k := runs[0].Setup.K
	for _, mode := range order {
		mf := func(f func(m *ModeResult) string) func(r *Results) string {
			return func(r *Results) string {
				if m := get(r, mode); m != nil {
					return f(m)
				}
				return ""
			}
		}
		row(fmt.Sprintf("%s nDCG@%d", mode, k), mf(func(m *ModeResult) string { return f3(m.NDCG) }))
		row(fmt.Sprintf("%s Recall@%d", mode, k), mf(func(m *ModeResult) string { return f3(m.Recall) }))
		row(fmt.Sprintf("%s MRR@%d", mode, k), mf(func(m *ModeResult) string { return f3(m.MRR) }))
		row(mode+" p50 / p95 / p99 ms", mf(func(m *ModeResult) string {
			return ms(m.Latency.P50) + " / " + ms(m.Latency.P95) + " / " + ms(m.Latency.P99)
		}))
		if mode == string(Assisted) {
			row(mode+" tokens per search (prompt + completion)", mf(func(m *ModeResult) string {
				if m.Assist == nil {
					return ""
				}
				return fmt.Sprintf("%.0f + %.0f", m.Assist.PromptTokens, m.Assist.CompletionTokens)
			}))
		}
	}
	row("Permission leaks (results checked)", func(r *Results) string {
		if r.Permissions == nil {
			return "n/a"
		}
		return fmt.Sprintf("%d (%d)", r.Permissions.Leaks, r.Permissions.ResultsChecked)
	})
	row(fmt.Sprintf("Visible-relevant Recall@%d", k), func(r *Results) string {
		if r.Permissions == nil {
			return "n/a"
		}
		return f3(r.Permissions.VisibleRecall)
	})
	row("Indexing docs/s (passages/s)", func(r *Results) string {
		return fmt.Sprintf("%.0f (%.0f)", r.Index.DocsPerSec, r.Index.PassagesPerSec)
	})
	row("Index wall s", func(r *Results) string { return fmt.Sprintf("%.1f", r.Index.WallSeconds) })
	row("Postgres documents+passages", func(r *Results) string {
		if r.Resources.Postgres == nil {
			return ""
		}
		return mb(r.Resources.Postgres.Total)
	})
	row("SQLite file (vectors in memory)", func(r *Results) string {
		if sq := r.Resources.SQLite; sq != nil {
			return fmt.Sprintf("%s (%s)", mb(sq.FileBytes), mb(sq.VectorBytes))
		}
		return "n/a"
	})
	row("Bench peak RSS", func(r *Results) string { return mb(r.Resources.BenchPeakRSS) })
	row("Gates failed", func(r *Results) string {
		if len(r.Gates) == 0 {
			return "n/a"
		}
		return fmt.Sprintf("%d of %d", Failed(r.Gates), len(r.Gates))
	})
	return b.String()
}
