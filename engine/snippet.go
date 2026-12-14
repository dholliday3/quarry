package engine

import (
	"strings"
	"unicode"
)

// snippetBudget is about how many characters of each candidate document an
// assisted search shows the model.
const snippetBudget = 900

// snippetWindows is how many separate stretches of text a snippet may hold.
const snippetWindows = 2

// snippetStop are words too common to say where a passage matches.
var snippetStop = map[string]bool{
	"the": true, "and": true, "for": true, "are": true, "was": true, "with": true, "that": true, "this": true,
	"what": true, "which": true, "who": true, "how": true, "does": true, "did": true, "from": true, "about": true,
	"our": true, "your": true, "have": true, "has": true, "not": true, "can": true, "any": true, "all": true,
	"its": true, "their": true, "into": true, "when": true, "where": true, "there": true, "been": true, "were": true,
}

// snippetWords splits text into lower-case words of letters and digits.
func snippetWords(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
}

// snippetTerms are the words and word pairs of the queries that a passage
// can match.
func snippetTerms(queries []string) (words, pairs map[string]bool) {
	words, pairs = map[string]bool{}, map[string]bool{}
	for _, q := range queries {
		ws := snippetWords(q)
		for i, w := range ws {
			if len([]rune(w)) >= 3 && !snippetStop[w] {
				words[w] = true
			}
			if i > 0 {
				pairs[ws[i-1]+" "+w] = true
			}
		}
	}
	return words, pairs
}

type snippetWindow struct {
	passage, from, to int // words [from, to) of passage
	score             int
	hits              map[string]bool
}

// snippet picks the stretches of a document's passages that best match the
// queries, about snippetBudget characters in all, so the model sees why a
// document was found rather than only how it begins. With no match it
// returns the start of the first passage.
func snippet(passages []Passage, queries []string) string {
	if len(passages) == 0 {
		return ""
	}
	words, pairs := snippetTerms(queries)
	type tok struct{ raw, norm string }
	toks := make([][]tok, len(passages))
	total := 0
	for i, p := range passages {
		for _, raw := range strings.Fields(p.Text) {
			n := strings.Join(snippetWords(raw), "")
			toks[i] = append(toks[i], tok{raw, n})
			total += len(raw) + 1
		}
	}
	if total <= snippetBudget+50 {
		var parts []string
		for _, p := range passages {
			parts = append(parts, strings.Join(strings.Fields(p.Text), " "))
		}
		return strings.Join(parts, " … ")
	}
	// Window length in words, from the passages' own mean word length.
	wordLen := max(1, total/max(1, countToks(toks)))
	size := max(8, snippetBudget/snippetWindows/wordLen)

	var wins []snippetWindow
	for pi, ts := range toks {
		step := max(1, size/4)
		for from := 0; from < len(ts); from += step {
			to := min(len(ts), from+size)
			w := snippetWindow{passage: pi, from: from, to: to, hits: map[string]bool{}}
			for k := from; k < to; k++ {
				if words[ts[k].norm] {
					w.hits[ts[k].norm] = true
				}
				if k > from && pairs[ts[k-1].norm+" "+ts[k].norm] {
					w.score += 2
				}
			}
			w.score += 3 * len(w.hits)
			wins = append(wins, w)
			if to == len(ts) {
				break
			}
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
	if len(chosen) == 0 {
		chosen = []snippetWindow{{passage: 0, from: 0, to: min(len(toks[0]), 2*size)}}
	} else if len(chosen) == 1 {
		// One match: give it the whole budget, centred on it.
		w := &chosen[0]
		extra := size / 2
		w.from = max(0, w.from-extra)
		w.to = min(len(toks[w.passage]), w.to+extra)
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
		if i > 0 || w.from > 0 {
			if i > 0 {
				b.WriteString(" ")
			}
			b.WriteString("…")
		}
		for k := w.from; k < w.to; k++ {
			if b.Len() > 0 {
				b.WriteString(" ")
			}
			b.WriteString(toks[w.passage][k].raw)
		}
		if w.to < len(toks[w.passage]) && i == len(chosen)-1 {
			b.WriteString(" …")
		}
	}
	return b.String()
}

func countToks[T any](ts [][]T) int {
	n := 0
	for _, t := range ts {
		n += len(t)
	}
	return n
}

func overlaps(w snippetWindow, chosen []snippetWindow) bool {
	for _, c := range chosen {
		if c.passage == w.passage && w.from < c.to && c.from < w.to {
			return true
		}
	}
	return false
}
