package main

import (
	"context"
	"time"

	"github.com/dholliday3/quarry/embed"
)

// slowQuery stands in for an embedding model's round trip on queries, so
// the search latency the benchmark reports includes one even with the
// hash embedder.
type slowQuery struct {
	embed.Embedder
	delay time.Duration
}

func (s slowQuery) EmbedQuery(ctx context.Context, text string) ([]float32, error) {
	select {
	case <-time.After(s.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return s.Embedder.EmbedQuery(ctx, text)
}

// Unwrap is the embedder behind the delay.
func (s slowQuery) Unwrap() embed.Embedder { return s.Embedder }

func (s slowQuery) MinSimilarity() float64 {
	if m, ok := s.Embedder.(embed.MinSimilarity); ok {
		return m.MinSimilarity()
	}
	return 0
}
