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

// assistCandidates is how many documents the model is shown to pick from,
// so also the most an assisted search returns.
const assistCandidates = 20

// rewriteTimeout bounds the first model call and pickTimeout the second;
// pickReserve is kept back from each so plain results can still be
// returned before the request's deadline. Variables for tests.
var (
	rewriteTimeout = 8 * time.Second
	pickTimeout    = 20 * time.Second
	pickReserve    = 2 * time.Second
)

// ErrAssistBusy is returned when too many assisted searches are running.
var ErrAssistBusy = errors.New("too many assisted searches are running; try again shortly")

// stepContext gives a model step its own deadline, at most d and ending
// reserve before the request's own.
func stepContext(ctx context.Context, d, reserve time.Duration) (context.Context, context.CancelFunc) {
	if dl, ok := ctx.Deadline(); ok {
		d = min(d, time.Until(dl)-reserve)
	}
	return context.WithTimeout(ctx, max(d, 0))
}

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
	// Each assisted search costs model calls and several searches; a few
	// at a time is plenty.
	if e.assistSlots != nil {
		select {
		case e.assistSlots <- struct{}{}:
			defer func() { <-e.assistSlots }()
		case <-ctx.Done():
			return nil, AssistInfo{}, ErrAssistBusy
		}
	}
	start := time.Now()
	info := AssistInfo{Model: e.Assist.Model}
	candidates := or(e.Limits.AssistCandidates, assistCandidates)
	limit := min(e.limit(r.Limit), candidates)
	var usage assist.Usage
	rctx, cancel := stepContext(ctx, or(e.Limits.AssistRewrite, rewriteTimeout), pickReserve)
	queries, u, err := e.Assist.Rewrite(rctx, r.Query)
	cancel()
	usage = assist.Add(usage, u)
	if err != nil {
		if ctx.Err() != nil {
			return nil, info, ctx.Err()
		}
		// Logged without the model's words, which can quote documents.
		e.Log.Warn("assisted search: rewriting the question failed; searching it as asked", "error", err)
		info.Error = "rewrite failed" + failureDetail(err)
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
			sub.Query, sub.Limit, sub.asked = q, max(limit, candidates), r.Query
			lists[i], errs[i] = e.Search(ctx, tenantID, p, sub)
		}()
	}
	wg.Wait()
	if errs[0] != nil {
		return nil, info, errs[0]
	}
	for i, err := range errs[1:] {
		if err != nil {
			e.Log.Warn("assisted search: a rewritten query failed", "error", err)
			lists[i+1] = nil
		}
	}
	merged := fuseResults(lists)

	picks := merged[:min(len(merged), candidates)]
	info.Candidates = len(picks)
	// The model sees the stretches of each document that match the question
	// or its rewrites, not just how the document begins.
	docs := make([]assist.Doc, len(picks))
	for i, res := range picks {
		docs[i] = assist.Doc{Title: res.Title, Text: snippet(res.Passages, all)}
	}
	out := merged
	pctx, cancel := stepContext(ctx, or(e.Limits.AssistPick, pickTimeout), pickReserve)
	picked, u, err := e.Assist.Pick(pctx, r.Query, docs)
	cancel()
	usage = assist.Add(usage, u)
	switch {
	case err != nil && ctx.Err() != nil:
		return nil, info, ctx.Err()
	case err != nil:
		e.Log.Warn("assisted search: picking results failed; returning them unpicked", "error", err)
		if info.Error != "" {
			info.Error += "; "
		}
		info.Error += "pick failed" + failureDetail(err)
	default:
		// The picks come first; the rest keep their merged order below
		// them, so a pick that misses something doesn't cost recall.
		out = make([]Result, 0, len(merged))
		isPicked := make([]bool, len(picks))
		for _, i := range picked {
			out = append(out, picks[i])
			isPicked[i] = true
		}
		info.Picked = len(out)
		for i, res := range merged {
			if i >= len(picks) || !isPicked[i] {
				out = append(out, res)
			}
		}
	}
	out = out[:min(len(out), limit)]
	for i := range out {
		out[i].Score = 1 / float64(search.RRFK+i+1)
	}
	info.ModelCalls, info.PromptTokens, info.CompletionTokens = usage.Calls, usage.PromptTokens, usage.CompletionTokens
	info.Millis = time.Since(start).Milliseconds()
	return out, info, nil
}

// failureDetail says why a model step failed when the model's own reply
// shows it, as for an empty reply and its stop reason.
func failureDetail(err error) string {
	var empty *assist.EmptyReplyError
	if errors.As(err, &empty) {
		return ": " + strings.TrimPrefix(empty.Error(), "assist model ")
	}
	return ""
}

// fuseResults merges result lists by reciprocal rank, one entry per
// document: the first list's copy, unless it is a weak match there and not in
// a later one.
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
				if en.res.Weak && !res.Weak {
					en.res = res
				}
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

// LimitAssist lets at most n assisted searches run at once; a search that
// can't get a slot before its deadline fails with ErrAssistBusy. 0 or less
// means no cap.
func (e *Engine) LimitAssist(n int) {
	if n > 0 {
		e.assistSlots = make(chan struct{}, n)
	}
}
