// Package search defines the search index Quarry's engine queries. Postgres
// (search/postgres) indexes the passages table in place; an index outside
// Postgres, such as Typesense (search/typesense), is a Mirror fed from the
// store's outbox and can always be rebuilt from Postgres.
package search

import (
	"context"
	"sort"

	"github.com/dholliday3/quarry/store"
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
	// so a query with no real match does not pull in noise. Zero keeps all.
	MinSimilarity float64
	// Tokens are the caller's ACL tokens; a passage is visible when its ACL
	// holds one of them. Never empty: an empty list would see nothing.
	Tokens []string
	// SourceIDs, when set, limits results to those sources.
	SourceIDs []string
	Limit     int
	Mode      Mode
}

// Hit is a passage found, best first.
type Hit struct {
	PassageID  int64
	DocumentID string
	Score      float64
}

type Index interface {
	Name() string
	Search(ctx context.Context, q Query) ([]Hit, error)
}

// Mirror is an index kept outside Postgres.
type Mirror interface {
	Index
	// Replace makes the index hold exactly these passages for docIDs; a
	// document with no passages given is removed.
	Replace(ctx context.Context, docIDs []string, passages []store.IndexPassage) error
	// Reset empties the index before a rebuild.
	Reset(ctx context.Context) error
}

// RRFK is the usual reciprocal rank fusion constant.
const RRFK = 60

// Fuse merges ranked lists by reciprocal rank fusion.
func Fuse(lists ...[]Hit) []Hit {
	scores := map[int64]*Hit{}
	for _, list := range lists {
		for rank, h := range list {
			s := 1 / float64(RRFK+rank+1)
			if cur, ok := scores[h.PassageID]; ok {
				cur.Score += s
			} else {
				h := h
				h.Score = s
				scores[h.PassageID] = &h
			}
		}
	}
	out := make([]Hit, 0, len(scores))
	for _, h := range scores {
		out = append(out, *h)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].PassageID < out[j].PassageID
	})
	return out
}

// Candidates is how many results each list contributes before fusion.
func Candidates(limit int) int { return max(limit*4, 50) }
