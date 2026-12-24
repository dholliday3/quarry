package engine

import (
	"context"
	"errors"
	"hash/maphash"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/internal/spaceless"
)

// Search always has nearest passages to give, however far away they are. How
// near is near enough differs from model to model: unrelated texts have a
// cosine around 0 with some and 0.7 with others. So the engine measures it:
// it embeds a few questions and passages about unrelated things and takes
// the mean and spread of their similarities.

// How many standard deviations above the mean similarity of unrelated texts
// a passage must be not to be left out, and not to be called a weak match.
// How they were chosen is in bench/README.md.
const (
	dropBelow = 3
	weakBelow = 4
)

// unrelated is how similar the embedding model finds texts that have nothing
// to do with each other.
type unrelated struct{ mean, sd float64 }

func (u unrelated) above(devs float64) float64 { return u.mean + devs*u.sd }

// calibration holds the measurement, made once per server start.
type calibration struct {
	mu      sync.Mutex
	done    bool
	running bool
	failed  time.Time
	value   unrelated
}

// calibrateAgain is how long to wait after a failed measurement.
const calibrateAgain = time.Minute

// calibrated returns the measurement. If there is none yet it starts one in
// the background: a search does not wait for it.
func (e *Engine) calibrated() (unrelated, bool) {
	if !e.Calibrate {
		return unrelated{}, false
	}
	c := &e.calib
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.done && !c.running && time.Since(c.failed) > calibrateAgain {
		c.running = true
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := e.MeasureUnrelated(ctx); err != nil {
				e.Log.Warn("could not measure how similar the embedding model finds unrelated texts, so weak matches are not told apart yet; will try again", "error", err)
			}
		}()
	}
	return c.value, c.done
}

// StartMeasuring starts the measurement ahead of the first search.
func (e *Engine) StartMeasuring() { e.calibrated() }

// MeasureUnrelated measures how similar the embedding model finds unrelated
// texts, for Calibrate.
func (e *Engine) MeasureUnrelated(ctx context.Context) error {
	u, err := measureUnrelated(ctx, e.Embedder)
	c := &e.calib
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running = false
	if err != nil {
		c.failed = time.Now()
		return err
	}
	c.value, c.done = u, true
	e.Log.Info("measured the embedding model on unrelated texts", "model", e.Embedder.Model(),
		"mean", math.Round(u.mean*1000)/1000, "drop_below", math.Round(u.above(dropBelow)*1000)/1000, "weak_below", math.Round(u.above(weakBelow)*1000)/1000)
	return nil
}

func measureUnrelated(ctx context.Context, emb embed.Embedder) (unrelated, error) {
	texts := make([]string, len(unrelatedTexts))
	queries := make([][]float32, len(unrelatedTexts))
	errs := make([]error, len(unrelatedTexts))
	var wg sync.WaitGroup
	slots := make(chan struct{}, 4)
	for i, t := range unrelatedTexts {
		texts[i] = t.passage
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			queries[i], errs[i] = emb.EmbedQuery(ctx, t.query)
		})
	}
	passages, err := emb.EmbedPassages(ctx, texts)
	wg.Wait()
	if err := errors.Join(append(errs, err)...); err != nil {
		return unrelated{}, err
	}
	if len(passages) != len(texts) {
		return unrelated{}, errors.New("the embedder returned another number of vectors than it was given texts")
	}
	var n, sum, squares float64
	for i, q := range queries {
		for j, p := range passages {
			if i == j || len(q) != len(p) || !embed.HasDirection(q) || !embed.HasDirection(p) {
				continue
			}
			s := cosine(q, p)
			n, sum, squares = n+1, sum+s, squares+s*s
		}
	}
	if n < 100 {
		return unrelated{}, errors.New("the embedder gave too few usable vectors")
	}
	mean := sum / n
	return unrelated{mean: mean, sd: math.Sqrt(max(squares/n-mean*mean, 0))}, nil
}

func cosine(a, b []float32) float64 {
	var dot, aa, bb float64
	for i := range a {
		x, y := float64(a[i]), float64(b[i])
		dot, aa, bb = dot+x*y, aa+x*x, bb+y*y
	}
	return dot / math.Sqrt(aa*bb)
}

// terms is the set of words a text holds, but for words like "the" that say
// nothing about its subject. Forms of a word ("refund", "refunds") are one
// term. They are kept as sorted hashes: every search makes some forty sets.
type terms []uint64

var termSeed = maphash.MakeSeed()

func termOf(stemmed string) uint64 { return maphash.String(termSeed, stemmed) }

func termsOf(texts ...string) terms {
	n := 0
	for _, t := range texts {
		n += len(t)
	}
	out := make(terms, 0, n/6+1)
	for _, t := range texts {
		for g := range strings.FieldsSeq(spaceless.Index(t)) {
			out = append(out, termOf(stem(g)))
		}
		for w := range strings.FieldsFuncSeq(strings.ToLower(t), notWord) {
			if !stopWords[w] {
				out = append(out, termOf(stem(w)))
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func (t terms) has(h uint64) bool {
	_, ok := slices.BinarySearch(t, h)
	return ok
}

// shared counts the terms two sets have in common.
func (t terms) shared(o terms) int {
	n := 0
	for i, j := 0, 0; i < len(t) && j < len(o); {
		switch {
		case t[i] < o[j]:
			i++
		case t[i] > o[j]:
			j++
		default:
			n, i, j = n+1, i+1, j+1
		}
	}
	return n
}

// queryWord is a word of a query, as typed. A stretch of Japanese or another
// script written without spaces is one word of many terms.
type queryWord struct {
	word  string
	terms []uint64
}

// in reports whether a text of these terms has the word: half of the terms
// of one that is really several words will do.
func (q queryWord) in(texts []terms) bool {
	n := 0
	for _, term := range q.terms {
		if slices.ContainsFunc(texts, func(t terms) bool { return t.has(term) }) {
			n++
		}
	}
	return 2*n >= len(q.terms) && n > 0
}

func queryWords(query string) []queryWord {
	var out []queryWord
	for w := range strings.FieldsFuncSeq(query, notWord) {
		low := strings.ToLower(w)
		if stopWords[low] {
			continue
		}
		q := queryWord{word: w}
		if grams, _ := spaceless.Query(w); len(grams) > 0 {
			// Pairs of Hiragana are mostly grammar: は, いつ, ますか.
			if said := slices.DeleteFunc(slices.Clone(grams), spaceless.IsHiragana); len(said) > 0 {
				grams = said
			}
			for _, g := range grams {
				q.terms = append(q.terms, termOf(stem(g)))
			}
		} else {
			q.terms = []uint64{termOf(stem(low))}
		}
		if !slices.ContainsFunc(out, func(o queryWord) bool { return slices.Equal(o.terms, q.terms) }) {
			out = append(out, q)
		}
	}
	return out
}

func missingFrom(query []queryWord, texts ...terms) []string {
	var missing []string
	for _, q := range query {
		if !q.in(texts) {
			missing = append(missing, q.word)
		}
	}
	return missing
}

func notWord(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !unicode.IsMark(r) }

// stem cuts the common English endings, roughly: it only has to bring a
// word's forms together, as the indexes' own stemmers do.
func stem(w string) string {
	if len(w) < 4 || !strings.ContainsRune("segdyrn", rune(w[len(w)-1])) {
		return w
	}
	for _, end := range []string{"ations", "ation", "ating", "ated", "ates", "ate", "ings", "ing", "ies", "ied", "ers", "er", "es", "ed", "ly", "s", "y", "e"} {
		if rest, ok := strings.CutSuffix(w, end); ok && len(rest) >= 3 {
			w = rest
			break
		}
	}
	if n := len(w); n > 3 && w[n-1] == w[n-2] {
		w = w[:n-1] // planned, planning: plan
	}
	return w
}

var stopWords = func() map[string]bool {
	m := map[string]bool{}
	for _, w := range strings.Fields(`a about after all also am an and any are as at be because been before being but by can could
		did do does doing for from get gets give had has have having he her here hers him his how i if in into is it its just
		let like ll make many may me might more most much must my need no not now of off on once only or our out over please
		re s same she should show so some such t tell than that the their them then there these they this those through to too
		under up us use used using ve very was way we were what when where which while who whom whose why will with would you your`) {
		m[w] = true
	}
	return m
}()

// unrelatedTexts are questions and passages about different things: each
// question is compared with every passage but its own.
var unrelatedTexts = []struct{ query, passage string }{
	{"how do I reset my office door badge", "Badges that stop working are reset at the front desk. Bring a photo ID; a new code takes effect within the hour."},
	{"where do eels breed", "Adult eels leave the rivers in autumn and swim thousands of kilometres to spawn in the Sargasso Sea."},
	{"how to temper chocolate", "Melt two thirds of the chocolate, cool it by stirring in the rest, then warm it a little so it sets glossy and hard."},
	{"parental leave length", "Parents may take sixteen weeks of paid leave in the first year after a birth or adoption, in one or two blocks."},
	{"why is the sky dark at night", "If the universe were endless and unchanging, every line of sight would end on a star and the night would be bright."},
	{"database connection pool exhausted", "When every connection is checked out, new requests wait until the timeout. Raise the pool size or find the slow query."},
	{"how is a tennis tiebreak scored", "The first player to seven points with a lead of two wins the set; players change ends after every six points."},
	{"quarterly revenue by region", "Revenue grew nine percent in the third quarter, led by the northern region, while the south was flat on lower renewals."},
	{"cleaning a cast iron pan", "Scrub it with salt and hot water while still warm, dry it on the stove, and rub in a thin film of oil."},
	{"train from Lyon to Geneva", "Direct trains run every two hours and take just under two hours; a change is needed on Sunday evenings."},
	{"expense limit for client dinners", "Meals with clients are reimbursed up to 80 per person. Attach the itemised receipt and list who was there."},
	{"symptoms of vitamin D deficiency", "Tiredness, bone pain and muscle weakness can point to low vitamin D, which a blood test confirms."},
	{"rotate the signing key", "Create the new key, publish it beside the old one, switch signing over, and retire the old key after a day."},
	{"who painted the night watch", "The large group portrait of a militia company was finished in 1642 and hangs in Amsterdam."},
	{"laptop battery replacement", "Batteries holding under seventy percent of their charge are replaced by the IT team; leave the machine overnight."},
	{"average rainfall in the Atacama desert", "Some weather stations on the plateau have never recorded rain, and the coast lives on fog."},
	{"customer churn interview notes", "Three of the five customers who left named missing exports; two found the price hard to defend to their boss."},
	{"tuning a violin by ear", "Start from the A string, then listen for the pure fifth between neighbours as you turn the peg."},
	{"contract termination notice period", "Either party may end the agreement with sixty days' written notice; fees already paid are not returned."},
	{"how do vaccines work", "A harmless piece of the germ teaches the immune system to recognise it, so the real infection meets a prepared defence."},
	{"deploy failed on staging", "The rollout stopped because the health check returned 503. Revert the image tag and run the pipeline again."},
	{"history of the printing press", "Movable metal type spread from Mainz across Europe within fifty years and made books cheap enough for merchants."},
	{"interview questions for a designer", "Ask the candidate to walk through one project, what they would change today, and how they handled criticism."},
	{"keeping bees in winter", "Leave the colony enough honey, shield the hive from wind, and do not open it while it is cold."},
}
