package engine

import (
	"slices"
	"strings"
	"unicode"
)

// versionDepth is how many of a search's best documents are looked at for
// versions of each other. It does not depend on the limit, so the order does
// not either.
const versionDepth = 20

// How much of the shorter one's vocabulary two documents' passages must share
// to be taken for versions of one text, when their titles are the same but
// for dates and version marks, and when they are not. See bench/README.md.
const (
	versionOverlapTitled = 0.35
	versionOverlap       = 0.75
	versionMinWords      = 6
)

// newestFirst moves a document's newer version ahead of an older one that
// ranked above it: which of two near-identical texts matches a hair better
// says nothing about which is right today. A newer version that lacks a word
// of the query the older one has, such as the year asked about, stays put.
func newestFirst(rs []Result) {
	if len(rs) < 2 {
		return
	}
	titles := make([]terms, len(rs))
	for i, r := range rs {
		titles[i] = titleTerms(r.Title)
	}
	sameText := func(i, j int) bool {
		a, b := rs[i].body, rs[j].body
		n := min(len(a), len(b))
		if n < versionMinWords {
			return false
		}
		need := versionOverlap
		if len(titles[i]) > 0 && slices.Equal(titles[i], titles[j]) {
			need = versionOverlapTitled
		}
		return float64(a.shared(b)) >= need*float64(n)
	}
	for j := 1; j < len(rs); j++ {
		if rs[j].UpdatedAt == 0 {
			continue
		}
		for i := range j {
			if rs[i].UpdatedAt == 0 || rs[i].UpdatedAt >= rs[j].UpdatedAt || !sameText(i, j) || lacksMore(rs[j], rs[i]) {
				continue
			}
			r, t := rs[j], titles[j]
			r.Score = rs[i].Score
			rs = slices.Insert(slices.Delete(rs, j, j+1), i, r)
			titles = slices.Insert(slices.Delete(titles, j, j+1), i, t)
			break
		}
	}
}

// lacksMore reports whether a misses a word of the query that b has.
func lacksMore(a, b Result) bool {
	for _, w := range a.MissingWords {
		if !slices.Contains(b.MissingWords, w) {
			return true
		}
	}
	return false
}

// titleTerms are a title's terms without those that only tell versions apart.
func titleTerms(title string) terms {
	var kept []string
	for w := range strings.FieldsFuncSeq(strings.ToLower(title), notWord) {
		if !versionMarks[w] && !strings.ContainsFunc(w, unicode.IsDigit) {
			kept = append(kept, w)
		}
	}
	return termsOf(kept...)
}

var versionMarks = func() map[string]bool {
	m := map[string]bool{}
	for _, w := range strings.Fields(`v version versions old older new newer latest current previous final draft copy updated update archived archive
		deprecated outdated legacy superseded revised revision rev obsolete`) {
		m[w] = true
	}
	return m
}()
