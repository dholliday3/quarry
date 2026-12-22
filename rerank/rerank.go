// Package rerank reorders search results with a cross-encoder service.
// Cohere, Voyage and Jina share one request shape: POST {base}/rerank with
// a query and documents, answered with an index and a relevance score for
// each document.
package rerank

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/dholliday3/quarry/internal/apierror"
)

type Reranker interface {
	// Rerank returns one score per text, higher is better.
	Rerank(ctx context.Context, query string, texts []string) ([]float64, error)
}

// Defaults for the known providers.
var Providers = map[string]struct{ BaseURL, Model string }{
	"cohere": {"https://api.cohere.com/v2", "rerank-v3.5"},
	"voyage": {"https://api.voyageai.com/v1", "rerank-2"},
	"jina":   {"https://api.jina.ai/v1", "jina-reranker-v2-base-multilingual"},
}

type HTTP struct {
	BaseURL string
	Model   string
	APIKey  string
	Client  *http.Client
}

func (r *HTTP) Rerank(ctx context.Context, query string, texts []string) ([]float64, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	body, _ := json.Marshal(map[string]any{"model": r.Model, "query": query, "documents": texts, "top_n": len(texts)})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(r.BaseURL, "/")+"/rerank", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+r.APIKey)
	client := r.Client
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("rerank request: %w", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("rerank endpoint returned %s", apierror.Describe(resp.StatusCode, data))
	}
	type item struct {
		Index int     `json:"index"`
		Score float64 `json:"relevance_score"`
	}
	var parsed struct {
		Results []item `json:"results"`
		Data    []item `json:"data"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		return nil, fmt.Errorf("rerank response: %w", err)
	}
	items := append(parsed.Results, parsed.Data...)
	scores := make([]float64, len(texts))
	for i := range scores {
		scores[i] = -1e9
	}
	for _, it := range items {
		if it.Index >= 0 && it.Index < len(texts) {
			scores[it.Index] = it.Score
		}
	}
	return scores, nil
}
