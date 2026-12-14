package bench

import (
	"reflect"
	"strings"
	"testing"

	"github.com/dholliday3/quarry/chunk"
)

func TestGenerateIsDeterministic(t *testing.T) {
	cfg := SynthConfig{Seed: 42, Passages: 3000, MaxQueries: 50}
	a, b := Generate(cfg), Generate(cfg)
	if !reflect.DeepEqual(a.specs, b.specs) || !reflect.DeepEqual(a.queries, b.queries) ||
		!reflect.DeepEqual(a.qrels, b.qrels) || !reflect.DeepEqual(a.people, b.people) {
		t.Fatal("two runs with one seed planned different corpora")
	}
	for i := 0; i < len(a.specs); i += 37 {
		if !reflect.DeepEqual(a.Doc(i), b.Doc(i)) {
			t.Fatalf("document %d differs between runs", i)
		}
	}
	// Building a document twice, or in another order, gives the same text.
	if !reflect.DeepEqual(a.Doc(5), a.Doc(5)) {
		t.Fatal("Doc is not repeatable")
	}
	c := Generate(SynthConfig{Seed: 43, Passages: 3000, MaxQueries: 50})
	if reflect.DeepEqual(a.Doc(0), c.Doc(0)) && reflect.DeepEqual(a.queries, c.queries) {
		t.Fatal("another seed gave the same corpus")
	}
}

func TestGeneratePassagePlanMatchesChunker(t *testing.T) {
	s := Generate(SynthConfig{Seed: 1, Passages: 4000})
	total := 0
	for i := range s.specs {
		d := s.Doc(i)
		got := max(1, len(chunk.Words(d.Text, chunk.WordsPerChunk, chunk.OverlapWords, chunk.MaxBytes)))
		if want := max(1, passagesFor(int(s.specs[i].words))); got != want {
			t.Fatalf("doc %d: chunker cut %d passages, plan said %d", i, got, want)
		}
		total += got
	}
	if total != s.planned || total < 4000 || total > 4000+20 {
		t.Fatalf("corpus has %d passages; planned %d for a target of 4000", total, s.planned)
	}
	if s.Dataset().PlannedPassages != total {
		t.Fatal("dataset reports another passage count")
	}
}

// tokenSees is a minimal reading of Quarry's token rules (public, domain,
// group membership, user), written here so the test checks the ground truth
// against the tokens the generator hands Quarry.
func tokenSees(s *Synth, email string, tokens []string) bool {
	p := s.people[s.byEmail[email]]
	held := map[string]bool{"public": true, "user:" + email: true, "domain:" + email[strings.LastIndexByte(email, '@')+1:]: true}
	for _, g := range p.groups {
		held[groupPrefix+s.groups[g]] = true
	}
	for _, t := range tokens {
		if held[t] {
			return true
		}
	}
	return false
}

func TestGroundTruthACL(t *testing.T) {
	s := Generate(SynthConfig{Seed: 9, Passages: 3000, MaxQueries: 100})
	ds := s.Dataset()
	// Group events list exactly the generator's members.
	for g, def := range ds.Groups {
		if def.Token != groupPrefix+s.groups[g] || len(def.Members) != len(s.members[g]) || len(def.Members) < 2 {
			t.Fatalf("group %d: %v", g, def)
		}
	}
	counts := map[shareKind]int{}
	for i := range s.specs {
		d := s.Doc(i)
		sh := s.specs[i].share
		counts[sh.kind]++
		seen := 0
		for _, p := range s.people {
			vis, known := s.Visible(p.email, d.ID)
			if !known {
				t.Fatalf("doc %s unknown", d.ID)
			}
			if vis != tokenSees(s, p.email, d.ACL) {
				t.Fatalf("doc %s (%v) for %s: truth %v disagrees with its tokens", d.ID, d.ACL, p.email, vis)
			}
			if vis {
				seen++
			}
			switch sh.kind {
			case shareDomain:
				if vis == p.contractor {
					t.Fatalf("domain doc %s: contractor %v sees it %v", d.ID, p.contractor, vis)
				}
			case shareUsers:
				listed := false
				for _, u := range sh.ids {
					listed = listed || s.people[u].email == p.email
				}
				if vis != listed {
					t.Fatalf("doc %s shared with %v; %s sees it %v", d.ID, sh.ids, p.email, vis)
				}
			}
		}
		if seen == 0 {
			t.Fatalf("doc %s is visible to nobody", d.ID)
		}
		if sh.kind == sharePublic && seen != len(s.people) {
			t.Fatalf("public doc %s hidden from someone", d.ID)
		}
	}
	// A realistic mix: every kind of sharing is common, none dominates.
	for k, n := range counts {
		if share := float64(n) / float64(len(s.specs)); share < 0.05 || share > 0.65 {
			t.Errorf("share kind %d is %.0f%% of documents", k, share*100)
		}
	}
	if _, known := s.Visible(s.people[0].email, "d9999999"); known {
		t.Fatal("an unknown document is known")
	}
	if vis, _ := s.Visible("stranger@else.test", ds.ID(0)); vis {
		t.Fatal("an unknown person sees a document")
	}
}

func TestQueriesAreLabelled(t *testing.T) {
	s := Generate(SynthConfig{Seed: 5, Passages: 6000, MaxQueries: 120})
	if len(s.queries) != 120 {
		t.Fatalf("%d queries", len(s.queries))
	}
	styles := map[string]int{}
	for _, q := range s.queries {
		styles[q.Style]++
		rel := s.qrels[q.ID]
		primary := ""
		for d, g := range rel {
			if g == 2 {
				if primary != "" {
					t.Fatalf("%s has two primary documents", q.ID)
				}
				primary = d
			} else if g != 1 {
				t.Fatalf("%s: grade %d", q.ID, g)
			}
		}
		if primary == "" {
			t.Fatalf("%s has no primary document", q.ID)
		}
		if vis, _ := s.Visible(q.Asker, primary); !vis {
			t.Fatalf("%s: asker %s cannot see %s", q.ID, q.Asker, primary)
		}
		i, _ := s.lookup(primary)
		d := s.Doc(i)
		st := s.stories[s.specs[i].story]
		body := strings.ToLower(d.Title + " " + d.Text)
		// The labelled document names what its query asks about.
		switch q.Style {
		case "named", "paraphrase":
			if !strings.Contains(q.Text, st.code) || !strings.Contains(body, st.code) {
				t.Fatalf("%s %q: codename %s missing", q.ID, q.Text, st.code)
			}
		case "detail":
			det := st.details[s.specs[i].aspect]
			if !strings.Contains(q.Text, det[0]+" "+det[1]) || !strings.Contains(body, det[0]+" "+det[1]) {
				t.Fatalf("%s %q: detail %v missing", q.ID, q.Text, det)
			}
		default:
			t.Fatalf("%s: style %q", q.ID, q.Style)
		}
		ps := s.Principals(q)
		if len(ps) < 2 || ps[0] != q.Asker {
			t.Fatalf("%s: principals %v", q.ID, ps)
		}
	}
	for _, style := range []string{"named", "paraphrase", "detail"} {
		if styles[style] < 10 {
			t.Errorf("only %d %s queries", styles[style], style)
		}
	}
}

func TestCodenamesAreDistinct(t *testing.T) {
	words := map[string]bool{}
	for _, l := range [][]string{commonWords, businessWords, tailWords, firstNames, lastNames} {
		for _, w := range l {
			words[w] = true
		}
	}
	for _, tp := range topics {
		for _, w := range tp.Words {
			words[w] = true
		}
	}
	seen := map[string]bool{}
	for i := range 70000 { // crosses into four-syllable names
		c := codename(i)
		if seen[c] || words[c] {
			t.Fatalf("codename %d (%s) repeats or is a vocabulary word", i, c)
		}
		seen[c] = true
	}
}

func TestParseCount(t *testing.T) {
	for in, want := range map[string]int{"10000": 10000, "10k": 10000, "100K": 100000, "1m": 1000000} {
		if got, err := ParseCount(in); err != nil || got != want {
			t.Errorf("ParseCount(%q) = %d, %v", in, got, err)
		}
	}
	if _, err := ParseCount("lots"); err == nil {
		t.Error("ParseCount accepted words")
	}
	if tierName(100000) != "100k" || tierName(1000000) != "1m" || tierName(1234) != "1234" {
		t.Error("tierName")
	}
}
