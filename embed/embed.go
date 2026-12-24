// Package embed turns text into vectors. Quarry talks to any
// OpenAI-compatible embeddings endpoint (OpenAI, Text Embeddings Inference,
// Ollama, vLLM...); a hashing embedder needs no model and is for tests.
package embed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/dholliday3/quarry/internal/apierror"
)

// Batch is how many texts go in one request.
const Batch = 64

// maxBatchBytes keeps a request under OpenAI's 300,000 tokens: a token is at
// least one byte.
const maxBatchBytes = 300_000

// batchEnd is where the request that starts at start ends.
func batchEnd(texts []string, start int) int {
	size := 0
	for i := start; i < len(texts); i++ {
		size += len(texts[i])
		if i > start && (i-start == Batch || size > maxBatchBytes) {
			return i
		}
	}
	return len(texts)
}

type Embedder interface {
	// Model names the model; vectors from different models never mix.
	Model() string
	// EmbedPassages embeds document text. A text the model will not take,
	// such as one over its token limit, gets a nil vector; the others are
	// embedded all the same.
	EmbedPassages(ctx context.Context, texts []string) ([][]float32, error)
	// EmbedQuery embeds a search query.
	EmbedQuery(ctx context.Context, text string) ([]float32, error)
}

// MinSimilarity is implemented by embedders that know how similar a real
// match is; vector results below it are dropped.
type MinSimilarity interface {
	MinSimilarity() float64
}

// Parallel is implemented by embedders that keep several requests of Batch
// texts in flight; Requests is how many. Whoever embeds passages gathers
// that much text first, or the requests go one at a time.
type Parallel interface {
	Requests() int
}

// Normalize scales v to unit length in place.
func Normalize(v []float32) {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		return
	}
	n := float32(math.Sqrt(sum))
	for i := range v {
		v[i] /= n
	}
}

// HasDirection reports whether v can be compared by cosine similarity: it
// has a component that is not zero, and none that is not a finite number.
func HasDirection(v []float32) bool {
	some := false
	for _, x := range v {
		if f := float64(x); math.IsNaN(f) || math.IsInf(f, 0) {
			return false
		}
		some = some || x != 0
	}
	return some
}

// Hash is a model-free embedder: feature hashing of words and word pairs.
// It finds shared words, not meaning; use it for tests and demos.
type Hash struct {
	Dims   int
	MinSim float64
}

// MinSimilarity drops weak matches when MinSim is set; about 0.15 suits
// hash vectors, whose unrelated texts still overlap a little.
func (h Hash) MinSimilarity() float64 { return h.MinSim }

func (h Hash) Model() string { return "quarry-hash-v1:" + strconv.Itoa(h.Dims) }

func (h Hash) EmbedPassages(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		out[i] = h.One(t)
	}
	return out, nil
}

func (h Hash) EmbedQuery(_ context.Context, text string) ([]float32, error) { return h.One(text), nil }

func fnv1a(s string) uint64 {
	var x uint64 = 0xcbf29ce484222325
	for i := 0; i < len(s); i++ {
		x ^= uint64(s[i])
		x *= 0x100000001b3
	}
	return x
}

func (h Hash) One(text string) []float32 {
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	v := make([]float32, h.Dims)
	add := func(f string, w float32) {
		x := fnv1a(f)
		sign := float32(1)
		if x>>63 != 0 {
			sign = -1
		}
		v[x%uint64(h.Dims)] += sign * w
	}
	for i, w := range words {
		add(w, 1)
		if i > 0 {
			add(words[i-1]+" "+w, 0.5)
		}
	}
	Normalize(v)
	return v
}

// OpenAI calls POST {BaseURL}/embeddings.
type OpenAI struct {
	BaseURL string
	Name    string
	APIKey  string
	// QueryPrefix and PassagePrefix are prepended for models that expect
	// them, such as "query: " and "passage: " for E5.
	QueryPrefix   string
	PassagePrefix string
	// MinSim drops vector matches below this cosine similarity; zero keeps
	// all. Good values depend on the model.
	MinSim float64
	HTTP   *http.Client
	// Concurrency is how many requests one EmbedPassages call keeps in
	// flight; 0 means DefaultConcurrency.
	Concurrency int
}

// DefaultConcurrency is how many embedding requests run at once by default.
const DefaultConcurrency = 4

func (o *OpenAI) Model() string { return o.Name }

func (o *OpenAI) MinSimilarity() float64 { return o.MinSim }

// Requests implements Parallel.
func (o *OpenAI) Requests() int {
	if o.Concurrency == 0 {
		return DefaultConcurrency
	}
	return max(o.Concurrency, 1)
}

func (o *OpenAI) EmbedQuery(ctx context.Context, text string) ([]float32, error) {
	// Someone is waiting: no retries, so the search can fall back to keywords.
	v, err := o.embed(ctx, []string{o.QueryPrefix + text}, 0)
	if err != nil {
		return nil, err
	}
	return v[0], nil
}

func (o *OpenAI) EmbedPassages(ctx context.Context, texts []string) ([][]float32, error) {
	type span struct{ start, end int }
	var spans []span
	for start, end := 0, 0; start < len(texts); start = end {
		end = batchEnd(texts, start)
		spans = append(spans, span{start, end})
	}
	out := make([][]float32, len(texts))
	workers := min(o.Requests(), len(spans))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	next := make(chan span)
	errs := make(chan error, workers)
	// The first failure is the one reported; the others are its
	// cancellation reaching requests in flight.
	var once sync.Once
	var first error
	fail := func(err error) {
		once.Do(func() { first = err })
		cancel()
	}
	takesOthers := sync.OnceValue(func() bool {
		_, err := o.embed(ctx, []string{o.PassagePrefix + "ok"}, 0)
		return err == nil
	})
	for range workers {
		go func() {
			for sp := range next {
				batch := texts[sp.start:sp.end]
				if o.PassagePrefix != "" {
					p := make([]string, len(batch))
					for i, t := range batch {
						p[i] = o.PassagePrefix + t
					}
					batch = p
				}
				v, err := o.embedSplitting(ctx, batch, takesOthers)
				if err != nil {
					fail(err)
					errs <- err
					for range next {
					}
					return
				}
				copy(out[sp.start:sp.end], v)
			}
			errs <- nil
		}()
	}
send:
	for _, sp := range spans {
		select {
		case next <- sp:
		case <-ctx.Done():
			break send
		}
	}
	close(next)
	for range workers {
		<-errs
	}
	if first == nil && ctx.Err() != nil {
		first = ctx.Err()
	}
	if first != nil {
		return nil, first
	}
	return out, nil
}

// errRefused is an endpoint refusing a request for what it holds: too many
// texts (Text Embeddings Inference takes 32 by default), or one it will not
// embed (over the model's token limit, say).
var errRefused = errors.New("embeddings endpoint refused the request")

func refusal(status int) bool {
	return status == http.StatusBadRequest || status == http.StatusRequestEntityTooLarge || status == http.StatusUnprocessableEntity
}

// embedSplitting halves a batch the endpoint refuses, down to the texts it
// will not take alone, which get a nil vector. takesOthers asks whether the
// endpoint embeds anything: if not (a wrong model name, say), the refusal
// is not the text's fault and is returned.
func (o *OpenAI) embedSplitting(ctx context.Context, texts []string, takesOthers func() bool) ([][]float32, error) {
	v, err := o.embed(ctx, texts, 3)
	if !errors.Is(err, errRefused) {
		return v, err
	}
	if len(texts) == 1 {
		if takesOthers() {
			return [][]float32{nil}, nil
		}
		return nil, err
	}
	half := len(texts) / 2
	a, err := o.embedSplitting(ctx, texts[:half], takesOthers)
	if err != nil {
		return nil, err
	}
	b, err := o.embedSplitting(ctx, texts[half:], takesOthers)
	if err != nil {
		return nil, err
	}
	return append(a, b...), nil
}

func (o *OpenAI) embed(ctx context.Context, texts []string, retries int) ([][]float32, error) {
	client := o.HTTP
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	body, _ := json.Marshal(map[string]any{"model": o.Name, "input": texts})
	for attempt := 0; ; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(o.BaseURL, "/")+"/embeddings", bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if o.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+o.APIKey)
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("embeddings request: %w", err)
		}
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		resp.Body.Close()
		if (resp.StatusCode == 429 || resp.StatusCode >= 500) && attempt < retries {
			wait := time.Duration(1<<(attempt+1)) * time.Second
			if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil {
				wait = time.Duration(min(s, 30)) * time.Second
			}
			select {
			case <-time.After(wait):
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if refusal(resp.StatusCode) {
			return nil, fmt.Errorf("%w: %s", errRefused, apierror.Describe(resp.StatusCode, data))
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("embeddings endpoint returned %s", apierror.Describe(resp.StatusCode, data))
		}
		var parsed struct {
			Data []struct {
				Index     int       `json:"index"`
				Embedding []float32 `json:"embedding"`
			} `json:"data"`
		}
		if err := json.Unmarshal(data, &parsed); err != nil {
			return nil, fmt.Errorf("embeddings response: %w", err)
		}
		if len(parsed.Data) != len(texts) {
			return nil, fmt.Errorf("embeddings endpoint returned %d vectors for %d inputs", len(parsed.Data), len(texts))
		}
		// Each vector goes where its index says; an endpoint that repeats
		// or skips one would otherwise pair text with another's vector.
		out := make([][]float32, len(texts))
		for _, d := range parsed.Data {
			if d.Index < 0 || d.Index >= len(out) || out[d.Index] != nil {
				return nil, fmt.Errorf("embeddings endpoint returned index %d for %d inputs, or twice", d.Index, len(texts))
			}
			if len(d.Embedding) == 0 {
				return nil, fmt.Errorf("embeddings endpoint returned an empty vector for input %d", d.Index)
			}
			Normalize(d.Embedding)
			out[d.Index] = d.Embedding
		}
		return out, nil
	}
}
