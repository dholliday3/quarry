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
// to be taken for versions of one text, when their titles say so and when
// they do not. Words of the titles and of the query do not count: every
// result has those. See bench/README.md.
const (
	versionOverlapTitled = 0.5
	versionOverlap       = 0.75
	versionMinWords      = 6
)

// newestFirst moves a document's newer version ahead of an older one that
// ranked above it: which of two near-identical texts matches a hair better
// says nothing about which is right today. A newer version stays put when it
// lacks a word of the query the older one has, such as the year asked about,
// or is a worse match: weak where the older one is not, or less similar to
// the query by more than slack.
//
// The one moved takes the other's place and score, so scores never rise
// down the list.
func newestFirst(rs []Result, query terms, slack float64) {
	if len(rs) < 2 {
		return
	}
	titles := make([]versionTitle, len(rs))
	bodies := make([]terms, len(rs))
	for i, r := range rs {
		titles[i] = titleOf(r.Title)
		own := termsOf(r.Title)
		bodies[i] = slices.DeleteFunc(slices.Clone(r.body), func(t uint64) bool { return query.has(t) || own.has(t) })
	}
	replaces := func(j, i int) bool {
		n := min(len(bodies[i]), len(bodies[j]))
		if n < versionMinWords || rs[j].Weak && !rs[i].Weak || rs[i].Similarity-rs[j].Similarity > slack || lacksMore(rs[j], rs[i]) {
			return false
		}
		need := versionOverlap
		if titles[i].versionOf(titles[j]) {
			need = versionOverlapTitled
		}
		return float64(bodies[i].shared(bodies[j])) >= need*float64(n)
	}
	for j := 1; j < len(rs); j++ {
		if rs[j].UpdatedAt == 0 {
			continue
		}
		for i := range j {
			if rs[i].UpdatedAt == 0 || rs[i].UpdatedAt >= rs[j].UpdatedAt || !replaces(j, i) {
				continue
			}
			for k := j; k > i; k-- {
				rs[k], rs[k-1] = rs[k-1], rs[k]
				rs[k].Score, rs[k-1].Score = rs[k-1].Score, rs[k].Score
				titles[k], titles[k-1] = titles[k-1], titles[k]
				bodies[k], bodies[k-1] = bodies[k-1], bodies[k]
			}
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

// versionTitle is a title taken apart: what it names, whether it has a
// number or date, and whether it says it is a version.
type versionTitle struct {
	name             terms
	numbered, marked bool
}

func titleOf(title string) versionTitle {
	var t versionTitle
	var kept []string
	for w := range strings.FieldsFuncSeq(strings.ToLower(title), notWord) {
		digits := strings.ContainsFunc(w, unicode.IsDigit)
		switch {
		case versionMarks[w] || digits && strings.Trim(w, "0123456789") == "v":
			t.marked = true
		case digits:
			t.numbered = true
		default:
			kept = append(kept, w)
		}
	}
	t.name = termsOf(kept...)
	return t
}

// versionOf reports whether two titles name one text in two versions:
// "Refund policy 2020" and "Refund policy", or "Refund policy v1" and "v2".
// Two dates or numbers, as in "Weekly report 2025-03-07" and "2025-03-14" or
// "Release notes v1.2" and "v1.3", or one title for both, are as often a
// series of different texts.
func (t versionTitle) versionOf(o versionTitle) bool {
	return len(t.name) > 0 && slices.Equal(t.name, o.name) && !(t.numbered && o.numbered) &&
		(t.marked || o.marked || t.numbered != o.numbered)
}

var versionMarks = func() map[string]bool {
	m := map[string]bool{}
	for _, w := range strings.Fields(`v version versions old older new newer latest current previous final draft copy updated archived archive
		deprecated outdated legacy superseded revised revision rev obsolete`) {
		m[w] = true
	}
	return m
}()
