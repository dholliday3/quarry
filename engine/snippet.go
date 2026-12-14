package engine

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// snippetBudget is about how many bytes of each candidate document an
// assisted search shows the model; snippets never pass snippetMax.
const (
	snippetBudget = 900
	snippetMax    = snippetBudget + 100
)

// snippetWindows is how many separate stretches of text a snippet may hold.
const snippetWindows = 2

// snippetMaxHits bounds the matches considered per passage.
const snippetMaxHits = 200

// snippetStop are words too common to say where a passage matches.
var snippetStop = map[string]bool{
	"the": true, "and": true, "for": true, "are": true, "was": true, "with": true, "that": true, "this": true,
	"what": true, "which": true, "who": true, "how": true, "does": true, "did": true, "from": true, "about": true,
	"our": true, "your": true, "have": true, "has": true, "not": true, "can": true, "any": true, "all": true,
	"its": true, "their": true, "into": true, "when": true, "where": true, "there": true, "been": true, "were": true,
}

type span struct {
	from, to int // byte offsets
	norm     string
}

// wordSpans finds the runs of letters and digits in s, lower-cased.
func wordSpans(s string) []span {
	var out []span
	start := -1
	for i, r := range s {
		w := unicode.IsLetter(r) || unicode.IsDigit(r)
		if w && start < 0 {
			start = i
		} else if !w && start >= 0 {
			out = append(out, span{start, i, strings.ToLower(s[start:i])})
			start = -1
		}
	}
	if start >= 0 {
		out = append(out, span{start, len(s), strings.ToLower(s[start:])})
	}
	return out
}

// snippetTerms are the search words of the queries, and the word pairs that
// hold at least one of them.
func snippetTerms(queries []string) (words, pairs map[string]bool) {
	words, pairs = map[string]bool{}, map[string]bool{}
	var all [][]span
	for _, q := range queries {
		ws := wordSpans(q)
		all = append(all, ws)
		for _, w := range ws {
			if utf8.RuneCountInString(w.norm) >= 3 && !snippetStop[w.norm] {
				words[w.norm] = true
			}
		}
	}
	for _, ws := range all {
		for i := 1; i < len(ws); i++ {
			if words[ws[i-1].norm] || words[ws[i].norm] {
				pairs[ws[i-1].norm+" "+ws[i].norm] = true
			}
		}
	}
	return words, pairs
}

type snippetWindow struct {
	passage, from, to int // bytes [from, to) of the passage text
	score             int
	hits              map[string]bool
}

// snippet picks the stretches of a document's passages that best match the
// queries, about snippetBudget bytes in all and never more than snippetMax,
// so the model sees why a document was found rather than only how it
// begins. With no match it returns the start of the first passage with
// text. "…" marks text left out.
func snippet(passages []Passage, queries []string) string {
	texts := make([]string, 0, len(passages))
	total := 0
	for _, p := range passages {
		t := strings.Join(strings.Fields(p.Text), " ")
		if t != "" {
			texts = append(texts, t)
			total += len(t) + 3
		}
	}
	if len(texts) == 0 {
		return ""
	}
	if total <= snippetBudget+50 {
		return strings.Join(texts, " … ")
	}
	words, pairs := snippetTerms(queries)
	half := snippetBudget / snippetWindows

	var wins []snippetWindow
	for pi, t := range texts {
		ws := wordSpans(t)
		var hits []int // indexes into ws of matching words
		for i, w := range ws {
			if words[w.norm] || i > 0 && pairs[ws[i-1].norm+" "+w.norm] {
				hits = append(hits, i)
				if len(hits) == snippetMaxHits {
					break
				}
			}
		}
		for _, h := range hits {
			mid := (ws[h].from + ws[h].to) / 2
			from, to := clampWindow(mid-half/2, half, len(t))
			w := snippetWindow{passage: pi, from: from, to: to, hits: map[string]bool{}}
			for _, k := range hits {
				if ws[k].from >= from && ws[k].to <= to {
					if words[ws[k].norm] {
						w.hits[ws[k].norm] = true
					}
					if k > 0 && ws[k-1].from >= from && pairs[ws[k-1].norm+" "+ws[k].norm] {
						w.score += 2
					}
				}
			}
			w.score += 3 * len(w.hits)
			wins = append(wins, w)
		}
	}

	var chosen []snippetWindow
	covered := map[string]bool{}
	for len(chosen) < snippetWindows {
		best, bestGain := -1, 0
		for i, w := range wins {
			if overlaps(w, chosen) {
				continue
			}
			gain := w.score
			for h := range w.hits {
				if covered[h] {
					gain -= 2 // a second window should add terms, not repeat them
				}
			}
			if gain > bestGain {
				best, bestGain = i, gain
			}
		}
		if best < 0 {
			break
		}
		chosen = append(chosen, wins[best])
		for h := range wins[best].hits {
			covered[h] = true
		}
	}
	switch len(chosen) {
	case 0:
		chosen = []snippetWindow{{passage: 0, from: 0, to: min(len(texts[0]), snippetBudget)}}
	case 1:
		// One match: give it the whole budget, centred on it.
		w := &chosen[0]
		w.from, w.to = clampWindow((w.from+w.to)/2-snippetBudget/2, snippetBudget, len(texts[w.passage]))
	}
	// Keep document order.
	for i := 1; i < len(chosen); i++ {
		for j := i; j > 0 && (chosen[j].passage < chosen[j-1].passage ||
			chosen[j].passage == chosen[j-1].passage && chosen[j].from < chosen[j-1].from); j-- {
			chosen[j], chosen[j-1] = chosen[j-1], chosen[j]
		}
	}
	var b strings.Builder
	for i, w := range chosen {
		t := texts[w.passage]
		from, to := snapWindow(t, w.from, w.to)
		if i == 0 && (w.passage > 0 || from > 0) || i > 0 {
			if i > 0 {
				b.WriteString(" ")
			}
			b.WriteString("… ")
		}
		b.WriteString(t[from:to])
		last := i == len(chosen)-1
		if last && (to < len(t) || w.passage < len(texts)-1) {
			b.WriteString(" …")
		}
	}
	return b.String()
}

// clampWindow places a window of n bytes starting near from inside [0, size).
func clampWindow(from, n, size int) (int, int) {
	if n >= size {
		return 0, size
	}
	from = max(0, min(from, size-n))
	return from, from + n
}

// snapWindow moves a byte window onto character boundaries and, where one
// is close, onto spaces, so no word or character is cut in two.
func snapWindow(t string, from, to int) (int, int) {
	for from > 0 && from < len(t) && !utf8.RuneStart(t[from]) {
		from++
	}
	for to < len(t) && to > from && !utf8.RuneStart(t[to]) {
		to--
	}
	if from > 0 {
		if i := strings.IndexByte(t[from:min(len(t), from+30)], ' '); i >= 0 && from+i+1 < to {
			from += i + 1
		}
	}
	if to < len(t) {
		if i := strings.LastIndexByte(t[max(from, to-30):to], ' '); i >= 0 {
			to = max(from, to-30) + i
		}
	}
	return from, to
}

func overlaps(w snippetWindow, chosen []snippetWindow) bool {
	for _, c := range chosen {
		if c.passage == w.passage && w.from < c.to && c.from < w.to {
			return true
		}
	}
	return false
}
