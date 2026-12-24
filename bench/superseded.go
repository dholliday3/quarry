package bench

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"strings"
	"time"
)

// superseded is a document's older copy, found by the same query.
type superseded struct {
	query        Query
	current, old string
}

// Supersede gives every document of a dataset a date at random within the
// last five years, which has nothing to do with the queries, and adds an
// older copy, a little different, of up to n documents that answer a query.
// It measures both sides of preferring newer documents: whether a current
// version comes before the one it replaced, and what the preference costs
// where dates mean nothing.
func Supersede(ds *Dataset, n int, now time.Time) (*Dataset, error) {
	if ds.Truth != nil {
		return nil, fmt.Errorf("older copies are only for datasets without permissions")
	}
	const day = 24 * time.Hour
	date := func(id string) int64 {
		h := fnv.New64a()
		h.Write([]byte(id))
		return now.Add(-time.Duration(h.Sum64()%(5*365)) * day).Unix()
	}
	out := *ds
	taken := map[string]int{}
	var olds []string
	for _, q := range ds.Queries {
		if len(olds) == n {
			break
		}
		best := ""
		for id, grade := range ds.Qrels[q.ID] {
			if _, ok := ds.Lookup(id); ok && grade > 0 && (best == "" || grade > ds.Qrels[q.ID][best] || grade == ds.Qrels[q.ID][best] && id < best) {
				best = id
			}
		}
		if _, dup := taken[best]; best == "" || dup {
			continue
		}
		taken[best] = len(olds)
		olds = append(olds, best)
		out.superseded = append(out.superseded, superseded{query: q, current: best, old: "old-" + best})
	}
	out.N = ds.N + len(olds)
	out.Name = fmt.Sprintf("%s+%d-old", ds.Name, len(olds))
	out.ID = func(i int) string {
		if i < ds.N {
			return ds.ID(i)
		}
		return "old-" + olds[i-ds.N]
	}
	out.Lookup = func(id string) (int, bool) {
		if cur, ok := strings.CutPrefix(id, "old-"); ok {
			i, ok := taken[cur]
			return ds.N + i, ok
		}
		return ds.Lookup(id)
	}
	out.Doc = func(i int) Doc {
		if i < ds.N {
			d := ds.Doc(i)
			d.UpdatedAt = date(d.ID)
			return d
		}
		cur, _ := ds.Lookup(olds[i-ds.N])
		d := ds.Doc(cur)
		at := time.Unix(date(d.ID), 0)
		d.ID = "old-" + d.ID
		d.Text = olderText(d.Text, rand.New(rand.NewPCG(uint64(i), 7)))
		d.UpdatedAt = at.Add(-time.Duration(1+i%4) * 365 * day).Unix()
		return d
	}
	return &out, nil
}

// olderText is text as an earlier version might have had it: about one word
// in thirty dropped and one in thirty another of the text's own.
func olderText(text string, r *rand.Rand) string {
	ws := strings.Fields(text)
	out := slices.Clone(ws)[:0]
	for _, w := range ws {
		switch r.IntN(30) {
		case 0:
		case 1:
			out = append(out, ws[r.IntN(len(ws))])
		default:
			out = append(out, w)
		}
	}
	return strings.Join(out, " ")
}

// offTopic are questions about nothing a company's documents, or the BEIR
// datasets on science and finance, would answer.
var offTopic = []string{
	"zebra migration patterns", "sourdough starter feeding schedule", "who won the 1998 world cup final", "lyrics of a sea shanty",
	"how to prune roses in spring", "best hiking boots for wide feet", "chess openings for beginners", "when was the eiffel tower built",
	"how to tie a bow tie", "recipe for vegetable lasagne", "learning to juggle three balls", "medieval castle siege tactics",
	"why do cats purr", "how to change a bicycle tyre", "famous baroque composers", "knitting pattern for a wool scarf",
	"top beaches in portugal", "how long to boil an egg", "rules of backgammon", "names of the moons of jupiter",
	"how to train a puppy to sit", "origin of the word sandwich", "best time to see cherry blossom in kyoto", "guitar chords for campfire songs",
	"how to remove red wine stains", "norse gods and their symbols", "watercolour techniques for clouds", "what do hedgehogs eat",
	"history of the olympic marathon", "how to build a treehouse",
}
