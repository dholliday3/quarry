package advisor

import (
	"math"
	"time"

	"github.com/dholliday3/quarry/chunk"
)

// Assumptions are the numbers an estimate rests on. Defaults come from
// DefaultAssumptions; a sample test replaces the guessed ones with
// measured ones.
type Assumptions struct {
	// TextRatio is extracted text bytes per source byte, by kind. A kind
	// not listed uses DefaultTextRatio.
	TextRatio        map[string]float64 `json:"text_ratio"`
	DefaultTextRatio float64            `json:"default_text_ratio"`
	BytesPerWord     float64            `json:"bytes_per_word"`
	// Dims is the embedding size.
	Dims int `json:"dims"`
	// TokensPerWord converts words to embedding tokens.
	TokensPerWord float64 `json:"tokens_per_word"`
	// USDPerMillionTokens is the embedding price; 0 for a local model.
	USDPerMillionTokens float64 `json:"usd_per_million_tokens"`
	// PassagesPerSecond is indexing speed, embedding included.
	PassagesPerSecond float64 `json:"passages_per_second"`
	// StoredTextFactor is file bytes per byte of passage text, besides the
	// vectors: the passage text, its keyword index, the full document text
	// (unless IndexOnly) and row overhead.
	StoredTextFactor float64 `json:"stored_text_factor"`
	// IndexOnly keeps no full documents (they are fetched from the source
	// when asked for), roughly a third less file.
	IndexOnly bool `json:"index_only"`
	// FullPrecision: the SQLite tier keeps float32 vectors in memory
	// rather than 8-bit ones (sqlite.Options.FullPrecision).
	FullPrecision bool `json:"full_precision"`
	// ScanNanosPerFloat is the vector search cost on this machine: time
	// for one search divided by the floats it compares.
	ScanNanosPerFloat float64 `json:"scan_ns_per_float"`
	// Measured lists which numbers came from a sample test or a
	// measurement rather than a default.
	Measured []string `json:"measured,omitempty"`
}

// DefaultAssumptions are starting guesses: a 768-dimension embedding model
// behind an API at a typical small-model price.
func DefaultAssumptions() Assumptions {
	return Assumptions{
		TextRatio: map[string]float64{
			"txt": 1, "md": 1, "markdown": 1, "csv": 1, "tsv": 1, "json": 1, "rst": 1, "org": 1,
			"message": 1, "page": 1, "issue": 1,
			"html": 0.3, "htm": 0.3,
			"pdf": 0.08, "docx": 0.15, "pptx": 0.03, "xlsx": 0.3, "odt": 0.1, "odp": 0.03, "ods": 0.3,
		},
		DefaultTextRatio:    0.5,
		BytesPerWord:        6,
		Dims:                768,
		TokensPerWord:       1.35,
		USDPerMillionTokens: 0.02,
		PassagesPerSecond:   150,
		StoredTextFactor:    3,
		ScanNanosPerFloat:   0.2,
	}
}

// Estimate is what indexing a workspace would cost.
type Estimate struct {
	Items     int   `json:"items"`
	TextBytes int64 `json:"text_bytes"`
	Words     int64 `json:"words"`
	Passages  int64 `json:"passages"`
	// FileBytes is the SQLite file; Postgres needs about the same on disk
	// plus its own indexes.
	FileBytes int64 `json:"file_bytes"`
	// VectorBytes is the embeddings held in memory by the SQLite tier.
	VectorBytes int64 `json:"vector_bytes"`
	// MemoryBytes is the SQLite tier's process once running: vectors and
	// their bookkeeping plus a fixed base. Indexing a large batch needs more
	// while it runs (the batch's text and embeddings).
	MemoryBytes   int64         `json:"memory_bytes"`
	IndexTime     time.Duration `json:"index_time_ns"`
	EmbedTokens   int64         `json:"embed_tokens"`
	EmbedCostUSD  float64       `json:"embed_cost_usd"`
	ChangesPerDay float64       `json:"changes_per_day"`
	// VectorSearch is the projected time of one vector search on the
	// SQLite tier, which grows with passages; keyword search grows far
	// more slowly.
	VectorSearch time.Duration `json:"vector_search_ns"`
	// OpenTime is how long the SQLite tier takes to start: it loads every
	// vector into memory.
	OpenTime time.Duration `json:"open_time_ns"`
}

// rescoreTime is the fixed part of a vector search: rereading a few hundred
// candidates' full vectors from the file to score them exactly.
const rescoreTime = 8 * time.Millisecond

// loadPerPassage is startup time per passage, measured at 290k passages of
// 768 dimensions on a 4-core machine (5 s).
const loadPerPassage = 17 * time.Microsecond

// baseMemory is the process without vectors: Go runtime, SQLite caches.
const baseMemory = 80 << 20

// EstimateFor projects inv with a.
func EstimateFor(inv Inventory, a Assumptions) Estimate {
	e := Estimate{Items: inv.Items, ChangesPerDay: float64(inv.Changed30d) / 30}
	step := chunk.WordsPerChunk - chunk.OverlapWords
	var passageWords int64
	for kind, k := range inv.ByKind {
		ratio, ok := a.TextRatio[kind]
		if !ok {
			ratio = a.DefaultTextRatio
		}
		for _, size := range k.Sizes {
			text := int64(float64(size) * ratio)
			words := int64(float64(text) / a.BytesPerWord)
			e.TextBytes += text
			e.Words += words
			// The engine chunks "title\n\ntext": every item is at least
			// one passage, then one more per step words past the first.
			n := int64(1)
			if extra := words - int64(chunk.WordsPerChunk); extra > 0 {
				n += (extra + int64(step) - 1) / int64(step)
			}
			e.Passages += n
			passageWords += words + (n-1)*int64(chunk.OverlapWords)
		}
	}
	passageText := float64(passageWords) * a.BytesPerWord
	factor := a.StoredTextFactor
	if a.IndexOnly {
		factor -= 1
	}
	// In memory, per passage: the vector (one byte a dimension, or four)
	// with its scale and norm, its id, its document pointer and the
	// document's record of where it is (40 bytes), plus slack for arenas
	// that grew by doubling (up to a quarter more).
	perVector := a.Dims + 8
	if a.FullPrecision {
		perVector = a.Dims*4 + 4
	}
	perVector = (perVector + 40) * 5 / 4
	e.VectorBytes = e.Passages * int64(perVector)
	// Each document's record: id, source, permissions.
	e.VectorBytes += int64(e.Items) * 200
	e.FileBytes = e.Passages*int64(a.Dims*4) + int64(passageText*factor) + int64(e.Items)*300
	e.MemoryBytes = e.VectorBytes + baseMemory
	if a.PassagesPerSecond > 0 {
		e.IndexTime = time.Duration(float64(e.Passages) / a.PassagesPerSecond * float64(time.Second))
	}
	e.EmbedTokens = int64(math.Round(float64(passageWords) * a.TokensPerWord))
	e.EmbedCostUSD = float64(e.EmbedTokens) / 1e6 * a.USDPerMillionTokens
	e.VectorSearch = time.Duration(float64(e.Passages)*float64(a.Dims)*a.ScanNanosPerFloat) + rescoreTime
	e.OpenTime = time.Duration(e.Passages) * loadPerPassage * time.Duration(max(a.Dims, 1)) / 768
	return e
}

// Grow scales an estimate for growth (2 means twice the content).
func (e Estimate) Grow(factor float64) Estimate {
	g := e
	g.Items = int(float64(e.Items) * factor)
	g.TextBytes = int64(float64(e.TextBytes) * factor)
	g.Words = int64(float64(e.Words) * factor)
	g.Passages = int64(float64(e.Passages) * factor)
	g.FileBytes = int64(float64(e.FileBytes) * factor)
	g.VectorBytes = int64(float64(e.VectorBytes) * factor)
	g.MemoryBytes = g.VectorBytes + baseMemory
	g.IndexTime = time.Duration(float64(e.IndexTime) * factor)
	g.EmbedTokens = int64(float64(e.EmbedTokens) * factor)
	g.EmbedCostUSD = e.EmbedCostUSD * factor
	g.ChangesPerDay = e.ChangesPerDay * factor
	g.VectorSearch = time.Duration(float64(e.VectorSearch-rescoreTime)*factor) + rescoreTime
	g.OpenTime = time.Duration(float64(e.OpenTime) * factor)
	return g
}
