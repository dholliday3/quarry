package advisor

import (
	"fmt"
	"time"

	"github.com/dholliday3/quarry/search"
)

type Tier string

const (
	SQLite   Tier = "sqlite"
	Postgres Tier = "postgres"
)

// Limits are where the SQLite tier stops being the better choice. The
// defaults come from benchmarks on a 4-core machine (docs/sqlite-tier.md).
type Limits struct {
	// MaxVectorSearch is the slowest acceptable vector search.
	MaxVectorSearch time.Duration
	// MaxMemory is the most memory the process may use.
	MaxMemory int64
	// MaxPassages caps the tier whatever the machine: past this, keyword
	// ranking and startup (loading every vector) slow down too.
	MaxPassages int64
	// MaxChangesPerDay is sustained document updates a day; SQLite has one
	// writer, so heavy sync competes with itself.
	MaxChangesPerDay float64
	// Growth multiplies the estimate before checking, for headroom.
	Growth float64
	// NeedsHighAvailability: more than one server must answer, which one
	// SQLite file cannot do.
	NeedsHighAvailability bool
	// MinRecall below this in the sample test means search will not work
	// well on this content on either tier.
	MinRecall float64
}

func DefaultLimits() Limits {
	return Limits{
		MaxVectorSearch:  50 * time.Millisecond,
		MaxMemory:        2 << 30,
		MaxPassages:      500_000,
		MaxChangesPerDay: 200_000,
		Growth:           2,
		MinRecall:        0.7,
	}
}

// Advice is the recommendation with its reasons.
type Advice struct {
	Tier Tier `json:"tier"`
	// Reasons say why, in plain words; the first is the deciding one.
	Reasons []string `json:"reasons"`
	// Warnings are things to fix whichever tier is used.
	Warnings []string `json:"warnings,omitempty"`
	// SearchWorks is false when the sample test found search unreliable.
	SearchWorks *bool         `json:"search_works,omitempty"`
	Estimate    Estimate      `json:"estimate"`
	Grown       Estimate      `json:"with_growth"`
	Assumptions Assumptions   `json:"assumptions"`
	Inventory   Inventory     `json:"inventory"`
	Sample      *SampleResult `json:"sample,omitempty"`
}

// Advise picks a tier.
func Advise(inv Inventory, a Assumptions, sample *SampleResult, l Limits) Advice {
	if l.Growth <= 0 {
		l.Growth = 1
	}
	e := EstimateFor(inv, a)
	g := e.Grow(l.Growth)
	adv := Advice{Tier: SQLite, Estimate: e, Grown: g, Assumptions: a, Inventory: inv, Sample: sample}
	grown := fmt.Sprintf("at %gx today's size", l.Growth)
	var against []string
	if l.NeedsHighAvailability {
		against = append(against, "you need more than one server answering, and one SQLite file is served by one process")
	}
	if g.Passages > l.MaxPassages {
		against = append(against, fmt.Sprintf("%s you'd have about %s passages, past the %s the SQLite tier is tested for", grown, count(g.Passages), count(l.MaxPassages)))
	}
	if g.VectorSearch > l.MaxVectorSearch {
		against = append(against, fmt.Sprintf("%s a vector search would take about %s, over the %s target", grown, ms(g.VectorSearch), ms(l.MaxVectorSearch)))
	}
	if g.MemoryBytes > l.MaxMemory {
		against = append(against, fmt.Sprintf("%s the embeddings need about %s of memory, over the %s budget", grown, bytes(g.MemoryBytes), bytes(l.MaxMemory)))
	}
	if g.ChangesPerDay > l.MaxChangesPerDay {
		against = append(against, fmt.Sprintf("%s about %s documents change a day, more than one SQLite writer should take", grown, count(int64(g.ChangesPerDay))))
	}
	if len(against) > 0 {
		adv.Tier = Postgres
		adv.Reasons = against
	} else {
		adv.Reasons = []string{
			fmt.Sprintf("%s passages today (%s %s): one file of about %s, %s of memory, vector search in about %s",
				count(e.Passages), count(g.Passages), grown, bytes(g.FileBytes), bytes(g.MemoryBytes), ms(g.VectorSearch)),
			fmt.Sprintf("no database server to run, and search stays in the process; startup loads the vectors in %s", secs(g.OpenTime)),
		}
	}
	if inv.Unsupported > 0 {
		adv.Warnings = append(adv.Warnings, fmt.Sprintf("%s items are in formats Quarry can't read and will be skipped", count(int64(inv.Unsupported))))
	}
	if sample != nil && sample.Documents > 0 {
		works := true
		best := sample.Modes[search.Hybrid].RecallAt10
		if best < l.MinRecall {
			works = false
			adv.Warnings = append(adv.Warnings, fmt.Sprintf("in the sample test only %.0f%% of questions found their document in the top 10; look at the content (scanned PDFs, near-duplicates, very short items) before indexing everything", best*100))
		}
		if sample.Leaks > 0 {
			works = false
			adv.Warnings = append(adv.Warnings, fmt.Sprintf("the sample test showed %d results to people who may not see them; do not index until this is fixed", sample.Leaks))
		}
		if sample.Unreadable > 0 {
			adv.Warnings = append(adv.Warnings, fmt.Sprintf("%d of %d sampled items had no readable text", sample.Unreadable, sample.Unreadable+sample.Documents))
		}
		adv.SearchWorks = &works
	}
	return adv
}

func count(n int64) string {
	switch {
	case n >= 10_000_000:
		return fmt.Sprintf("%.0fM", float64(n)/1e6)
	case n >= 1_000_000:
		return fmt.Sprintf("%.1fM", float64(n)/1e6)
	case n >= 10_000:
		return fmt.Sprintf("%.0fk", float64(n)/1e3)
	default:
		return fmt.Sprint(n)
	}
}

func bytes(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1f GB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.0f MB", float64(n)/(1<<20))
	default:
		return fmt.Sprintf("%.0f KB", float64(n)/(1<<10))
	}
}

func ms(d time.Duration) string {
	if d < time.Millisecond {
		return "under 1 ms"
	}
	return fmt.Sprintf("%.0f ms", float64(d)/float64(time.Millisecond))
}

func secs(d time.Duration) string {
	if d < time.Second {
		return "under a second"
	}
	return fmt.Sprintf("about %s", d.Round(time.Second))
}
