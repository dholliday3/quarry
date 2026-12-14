package engine

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/assist"
	"github.com/dholliday3/quarry/search"
)

// ErrAssistOff is returned for an assisted search on a server with no
// model set up for it.
var ErrAssistOff = errors.New("LLM-assisted search isn't set up on this server")

// AssistInfo is what an assisted search did and cost, returned with its
// results so callers can see and weigh it.
type AssistInfo struct {
	Model            string   `json:"model"`
	Millis           int64    `json:"ms"`
	ModelCalls       int      `json:"model_calls"`
	PromptTokens     int      `json:"prompt_tokens"`
	CompletionTokens int      `json:"completion_tokens"`
	Queries          []string `json:"queries,omitempty"`
	// Candidates is how many documents the model was shown; Picked how
	// many it kept.
	Candidates int `json:"candidates"`
	Picked     int `json:"picked"`
	// Error says which step failed, when the search fell back to its plain
	// results for it.
	Error string `json:"error,omitempty"`
}

// assistCandidates is how many documents the model is shown to pick from.
const assistCandidates = 20

// AssistedSearch is Search with a language model's help: it asks the model
// for a few more ways to put the question, searches with each (as p, with
// r's filters), merges the lists, and has the model pick the documents that
// answer the question. The model sees only the question and documents p
// may read. If a model step fails, the search goes on without it and says
// so in the AssistInfo.
func (e *Engine) AssistedSearch(ctx context.Context, tenantID string, p acl.Principal, r Request) ([]Result, AssistInfo, error) {
	if e.Assist == nil {
		return nil, AssistInfo{}, ErrAssistOff
	}
	start := time.Now()
	info := AssistInfo{Model: e.Assist.Model}
	if r.Limit <= 0 {
		r.Limit = 10
	}
	limit := r.Limit
	var usage assist.Usage
	queries, u, err := e.Assist.Rewrite(ctx, r.Query)
	usage = assist.Add(usage, u)
	if err != nil {
		if ctx.Err() != nil {
			return nil, info, ctx.Err()
		}
		e.Log.Warn("assisted search: rewriting the question failed; searching it as asked", "error", err)
		info.Error = "rewrite failed"
	}
	info.Queries = queries

	// Search the question and each rewrite, side by side, each deep enough
	// to fill the model's list.
	all := append([]string{r.Query}, queries...)
	lists := make([][]Result, len(all))
	errs := make([]error, len(all))
	var wg sync.WaitGroup
	for i, q := range all {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sub := r
			sub.Query, sub.Limit = q, max(limit, assistCandidates)
			lists[i], errs[i] = e.Search(ctx, tenantID, p, sub)
		}()
	}
	wg.Wait()
	if errs[0] != nil {
		return nil, info, errs[0]
	}
	for i, err := range errs[1:] {
		if err != nil {
			e.Log.Warn("assisted search: a rewritten query failed", "query", all[i+1], "error", err)
			lists[i+1] = nil
		}
	}
	merged := fuseResults(lists)

	candidates := merged[:min(len(merged), assistCandidates)]
	info.Candidates = len(candidates)
	docs := make([]assist.Doc, len(candidates))
	for i, res := range candidates {
		var text []string
		for _, ps := range res.Passages {
			text = append(text, ps.Text)
		}
		docs[i] = assist.Doc{Title: res.Title, Text: strings.Join(text, " … ")}
	}
	out := merged
	picked, u, err := e.Assist.Pick(ctx, r.Query, docs)
	usage = assist.Add(usage, u)
	switch {
	case err != nil && ctx.Err() != nil:
		return nil, info, ctx.Err()
	case err != nil:
		e.Log.Warn("assisted search: picking results failed; returning them unpicked", "error", err)
		if info.Error != "" {
			info.Error += "; "
		}
		info.Error += "pick failed"
	default:
		out = make([]Result, 0, len(picked))
		for _, i := range picked {
			out = append(out, candidates[i])
		}
		info.Picked = len(out)
	}
	out = out[:min(len(out), limit)]
	for i := range out {
		out[i].Score = 1 / float64(search.RRFK+i+1)
	}
	info.ModelCalls, info.PromptTokens, info.CompletionTokens = usage.Calls, usage.PromptTokens, usage.CompletionTokens
	info.Millis = time.Since(start).Milliseconds()
	return out, info, nil
}

// fuseResults merges result lists by reciprocal rank, one entry per
// document, keeping the first list's copy of a document where it has one.
func fuseResults(lists [][]Result) []Result {
	type entry struct {
		res   Result
		score float64
		first int // order first seen, for ties
	}
	byID := map[string]*entry{}
	n := 0
	for _, list := range lists {
		for rank, res := range list {
			s := 1 / float64(search.RRFK+rank+1)
			if en, ok := byID[res.DocumentID]; ok {
				en.score += s
				continue
			}
			byID[res.DocumentID] = &entry{res: res, score: s, first: n}
			n++
		}
	}
	entries := make([]*entry, 0, len(byID))
	for _, en := range byID {
		entries = append(entries, en)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].score != entries[j].score {
			return entries[i].score > entries[j].score
		}
		return entries[i].first < entries[j].first
	})
	out := make([]Result, len(entries))
	for i, en := range entries {
		out[i] = en.res
	}
	return out
}
