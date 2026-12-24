// Package search defines the search index Quarry's engine queries. Postgres
// (search/postgres) indexes the passages table in place; the SQLite tier
// (package sqlite) searches its own file.
package search

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
)

type Mode string

const (
	Hybrid  Mode = "hybrid"
	Keyword Mode = "keyword"
	Vector  Mode = "vector"
)

// Query asks for passages the caller may see.
type Query struct {
	TenantID string
	Text     string
	// Vector is the query embedding; Model names the model that made it.
	// Passages embedded by another model are not compared with it.
	Vector []float32
	Model  string
	// MinSimilarity drops vector matches less similar than this (cosine),
	// so a query with no real match does not pull in noise. Zero, the
	// default, keeps every match except those pointing away from the query
	// (negative cosine).
	MinSimilarity float64
	// Tokens are the caller's ACL tokens; a passage is visible when its ACL
	// holds one of them. Never empty: an empty list would see nothing.
	Tokens []string
	// SourceIDs, when set, limits results to those sources.
	SourceIDs []string
	// UpdatedAfter and UpdatedBefore, when not zero, keep documents last
	// updated in [UpdatedAfter, UpdatedBefore), in Unix seconds. A document
	// with no known update time fails any date filter.
	UpdatedAfter, UpdatedBefore int64
	// Authors, when set, keeps documents by one of these authors (exact).
	Authors []string
	Limit   int
	Mode    Mode
	// Fusion is how a hybrid search merges its keyword and vector lists:
	// FuseScore (the default) or FuseRank. Alpha is the vector list's weight
	// in FuseScore, above 0 and at most 1; 0 means DefaultAlpha. (A
	// keyword-only search is Mode Keyword.)
	Fusion Fusion
	Alpha  float64
}

// Fusion names a way to merge a hybrid search's two lists.
type Fusion string

const (
	// FuseScore scales each list's scores to 0..1 (min-max) and adds them,
	// weighted by Alpha, as Onyx does. A passage a list did not return
	// counts 0 there.
	FuseScore Fusion = "score"
	// FuseRank is reciprocal rank fusion: only positions count.
	FuseRank Fusion = "rrf"
)

// DefaultAlpha weighs keyword and vector scores equally.
const DefaultAlpha = 0.5

// ParseFusion reads a fusion name; empty is FuseScore.
func ParseFusion(s string) (Fusion, error) {
	switch Fusion(strings.ToLower(strings.TrimSpace(s))) {
	case "", FuseScore:
		return FuseScore, nil
	case FuseRank, "rank":
		return FuseRank, nil
	}
	return "", fmt.Errorf("fusion must be score or rrf, not %q", s)
}

// Filtered reports whether the query has a date or author filter.
func (q Query) Filtered() bool {
	return q.UpdatedAfter != 0 || q.UpdatedBefore != 0 || len(q.Authors) > 0
}

// Admits reports whether a document passes the query's source, date and
// author filters (not its permissions).
func (q Query) Admits(sourceID string, updatedAt int64, author string) bool {
	if len(q.SourceIDs) > 0 && !contains(q.SourceIDs, sourceID) {
		return false
	}
	if q.UpdatedAfter != 0 && (updatedAt == 0 || updatedAt < q.UpdatedAfter) {
		return false
	}
	if q.UpdatedBefore != 0 && (updatedAt == 0 || updatedAt >= q.UpdatedBefore) {
		return false
	}
	return len(q.Authors) == 0 || contains(q.Authors, author)
}

func contains(xs []string, x string) bool {
	for _, y := range xs {
		if y == x {
			return true
		}
	}
	return false
}

// Hit is a passage found, best first.
type Hit struct {
	PassageID  int64
	DocumentID string
	Score      float64
	// Similarity is the passage's cosine similarity to the query, when
	// Compared says the vector half found it.
	Similarity float64
	Compared   bool
}

// Comparer is an index that can say how similar given passages are to a
// query's vector, whether or not they are among its nearest. Passages with
// no vector of the query's model and size are left out.
type Comparer interface {
	Similarities(ctx context.Context, q Query, passageIDs []int64) (map[int64]float64, error)
}

type Index interface {
	Name() string
	Search(ctx context.Context, q Query) ([]Hit, error)
}

// Halves is an index that can run the keyword and vector halves of a
// hybrid search separately, so a caller can start the keyword half while
// the query's embedding is still on its way. Each half returns up to
// Candidates(q.Limit) hits; Combine fuses them as Search would.
type Halves interface {
	Keyword(ctx context.Context, q Query) ([]Hit, error)
	Vector(ctx context.Context, q Query) ([]Hit, error)
}

// Combine fuses a hybrid search's halves, as q.Fusion says, and cuts the
// result to q.Limit.
func Combine(q Query, kw, vec []Hit) []Hit {
	var out []Hit
	if q.Fusion == FuseRank {
		out = Fuse(kw, vec)
	} else {
		alpha := q.Alpha
		if alpha <= 0 || alpha > 1 {
			alpha = DefaultAlpha
		}
		out = FuseScores(kw, vec, alpha)
	}
	if len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out
}

// RRFK is the usual reciprocal rank fusion constant.
const RRFK = 60

// FusionDepth is how many of each list's best hits count when lists are
// fused; the rest only follow them. It is one number whatever a search's
// limit, because the scaling and the sums both depend on how much of a list
// they see: with a depth that grew with the limit, asking for more results
// could change which came first. 120 is what a search with the default limit
// of 10 always used.
const FusionDepth = 120

// Fuse merges ranked lists by reciprocal rank fusion.
func Fuse(lists ...[]Hit) []Hit {
	var f fused
	for _, list := range lists {
		f.add(list, func(rank int, _ Hit) float64 { return 1 / float64(RRFK+rank+1) })
	}
	return f.ranked()
}

// FuseScores merges a keyword list and a vector list by their scores, each
// scaled to 0..1 within the best FusionDepth of its own list (min-max), the
// vector list weighted by alpha and the keyword list by 1-alpha. Scores
// within a list need only be higher for better matches; BM25 and cosine
// similarity are not otherwise comparable, which is what the scaling is for.
func FuseScores(kw, vec []Hit, alpha float64) []Hit {
	var f fused
	add := func(list []Hit, weight float64) {
		// A non-finite score (pgvector's NaN for a zero vector) would make
		// every scaled score NaN; such hits are left out.
		finite := list[:0:0]
		for _, h := range list {
			if !math.IsNaN(h.Score) && !math.IsInf(h.Score, 0) {
				finite = append(finite, h)
			}
		}
		if len(finite) == 0 {
			return
		}
		lo, hi := finite[0].Score, finite[0].Score
		for _, h := range finite[:min(len(finite), FusionDepth)] {
			lo, hi = min(lo, h.Score), max(hi, h.Score)
		}
		f.add(finite, func(_ int, h Hit) float64 {
			if hi <= lo {
				return weight
			}
			return weight * (h.Score - lo) / (hi - lo)
		})
	}
	add(kw, 1-alpha)
	add(vec, alpha)
	return f.ranked()
}

// fused adds up what each list gives a passage.
type fused struct {
	hits map[int64]*fusedHit
}

type fusedHit struct {
	Hit
	// best is the passage's best rank in any list.
	best int
}

// add gives each of a list's best FusionDepth hits what score says, and
// the rest nothing.
func (f *fused) add(list []Hit, score func(rank int, h Hit) float64) {
	if f.hits == nil {
		f.hits = make(map[int64]*fusedHit, 2*len(list))
	}
	for rank, h := range list {
		s := 0.0
		if rank < FusionDepth {
			s = score(rank, h)
		}
		cur, ok := f.hits[h.PassageID]
		if !ok {
			cur = &fusedHit{Hit: h, best: rank}
			cur.Score = 0
			f.hits[h.PassageID] = cur
		}
		cur.Score += s
		if h.Compared {
			cur.Similarity, cur.Compared = h.Similarity, true
		}
		cur.best = min(cur.best, rank)
	}
}

// ranked is the passages found, best first. Equal scores, as all those past
// FusionDepth have, go by their best rank, so a longer list only ever adds
// to the end.
func (f *fused) ranked() []Hit {
	all := make([]*fusedHit, 0, len(f.hits))
	for _, h := range f.hits {
		all = append(all, h)
	}
	slices.SortFunc(all, func(a, b *fusedHit) int {
		return cmp.Or(cmp.Compare(b.Score, a.Score), cmp.Compare(a.best, b.best), cmp.Compare(a.PassageID, b.PassageID))
	})
	out := make([]Hit, len(all))
	for i, h := range all {
		out[i] = h.Hit
	}
	return out
}

// Candidates is how many results each list contributes before fusion.
func Candidates(limit int) int { return max(limit, FusionDepth) }
