package bench

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"strconv"
	"strings"

	"github.com/dholliday3/quarry/chunk"
)

// SynthConfig shapes a synthetic enterprise corpus. The same config always
// gives the same corpus, queries and permissions.
type SynthConfig struct {
	Seed uint64
	// Passages is roughly how many passages Quarry will cut from the corpus
	// (the scale tier: 10k, 100k, 1M); the generator stops at the first
	// document that reaches it.
	Passages int
	// MaxQueries caps the labelled queries (default 300).
	MaxQueries int
	// People and Groups default to sizes that grow with the corpus.
	People int
	Groups int
}

// Domains of the synthetic company: employees, and contractors who share
// no domain-wide documents.
const (
	EmployeeDomain   = "acme.test"
	ContractorDomain = "partner.test"
	groupPrefix      = "group:bench:"
)

type shareKind uint8

const (
	sharePublic shareKind = iota
	shareDomain
	shareGroups
	shareUsers
)

// share is who a document is shared with, in the generator's own terms.
type share struct {
	kind shareKind
	ids  []int32 // groups or people
}

type role uint8

const (
	roleFiller role = iota
	rolePrimary
	roleMention
)

const (
	kindSlack = iota
	kindTicket
	kindWiki
	kindDrive
)

var kindNames = []string{"slack", "ticket", "wiki", "drive"}

type docSpec struct {
	kind   uint8
	topic  uint8
	role   role
	aspect int8  // index into the story's aspects
	story  int32 // -1 for filler
	noise  int32 // filler only: a story mentioned in passing, or -1
	words  int32 // body words
	title  string
	share  share
}

type story struct {
	code    string
	noun    string
	topic   int
	group   int32
	aspects []int
	details [][2]string
	primary []int   // doc per aspect
	mention [][]int // docs per aspect
}

type person struct {
	email      string
	first      string
	contractor bool
	groups     []int32 // sorted
}

// Synth is a generated corpus. Document text is built on demand from the
// seed, so even the 1M-passage tier fits in memory.
type Synth struct {
	cfg     SynthConfig
	specs   []docSpec
	stories []story
	people  []person
	groups  []string  // names
	members [][]int32 // group -> people
	byEmail map[string]int32
	queries []Query
	qrels   map[string]map[string]int
	qdoc    map[string]int // query -> primary doc
	planned int

	employees   []int32
	contractors []int32
	tail        []string
}

// zipf samples ranks 0..n-1 with weight 1/(rank+1), in integers so every
// platform draws the same values.
type zipf struct{ cdf []uint64 }

func newZipf(n int) *zipf {
	z := &zipf{cdf: make([]uint64, n)}
	var sum uint64
	for i := range n {
		sum += 1_000_000_000 / uint64(i+1)
		z.cdf[i] = sum
	}
	return z
}

func (z *zipf) draw(r *rand.Rand) int {
	x := r.Uint64N(z.cdf[len(z.cdf)-1])
	return sort.Search(len(z.cdf), func(i int) bool { return z.cdf[i] > x })
}

type sampler struct {
	common, business, tail, people *zipf
	topic                          []*zipf
}

// Package-level samplers depend only on list sizes.
var (
	tailWords = makeTail()
	samplers  = sampler{
		common:   newZipf(len(commonWords)),
		business: newZipf(len(businessWords)),
		tail:     newZipf(len(tailWords)),
	}
)

func init() {
	for _, t := range topics {
		samplers.topic = append(samplers.topic, newZipf(len(t.Words)))
	}
}

// makeTail builds 20,000 made-up rare words (two or three syllables), in a
// fixed shuffled order so rank does not follow spelling.
func makeTail() []string {
	s := tailSyllables
	var out []string
	for _, a := range s {
		for _, b := range s {
			out = append(out, a+b)
		}
	}
	for _, a := range s {
		for _, b := range s {
			for _, c := range s {
				if len(out) == 20000 {
					break
				}
				out = append(out, a+b+c)
			}
		}
	}
	r := rand.New(rand.NewPCG(7, 11))
	r.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	// Drop duplicates the concatenation can make ("ka"+"lo" vs "kal"+"o").
	seen := map[string]bool{}
	uniq := out[:0]
	for _, w := range out {
		if !seen[w] {
			seen[w] = true
			uniq = append(uniq, w)
		}
	}
	return uniq
}

// codename is unique per story: base-30 digits of a scrambled index.
func codename(i int) string {
	n := len(codeSyllables)
	space := n * n * n
	syl := 3
	if i >= space {
		syl, space = 4, space*n
	}
	x := (i*7919 + 13) % space
	var b strings.Builder
	for range syl {
		b.WriteString(codeSyllables[x%n])
		x /= n
	}
	return b.String()
}

func pick[T any](r *rand.Rand, xs []T) T { return xs[r.IntN(len(xs))] }

// passagesFor mirrors chunk.Words: how many passages n words become.
func passagesFor(n int) int {
	if n <= 0 {
		return 0
	}
	count := 1
	for start := 0; min(start+chunk.WordsPerChunk, n) < n; start += chunk.WordsPerChunk - chunk.OverlapWords {
		count++
	}
	return count
}

// bodyWords draws a body length for a kind, in integers.
func bodyWords(r *rand.Rand, kind int) int {
	mult := []int{30, 45, 60, 75, 90, 100, 110, 130, 160, 200, 260, 340}
	var median, lo, hi int
	switch kind {
	case kindSlack:
		median, lo, hi = 120, 30, 380
	case kindTicket:
		median, lo, hi = 180, 60, 450
	case kindWiki:
		median, lo, hi = 520, 150, 1600
	default:
		median, lo, hi = 800, 200, 2600
	}
	n := median*pick(r, mult)/100 + r.IntN(median/5+1)
	return max(lo, min(hi, n))
}

// Generate builds a synthetic corpus.
func Generate(cfg SynthConfig) *Synth {
	if cfg.Passages <= 0 {
		cfg.Passages = 10000
	}
	if cfg.MaxQueries <= 0 {
		cfg.MaxQueries = 300
	}
	if cfg.People <= 0 {
		cfg.People = max(100, min(3000, cfg.Passages/40))
	}
	if cfg.Groups <= 0 {
		cfg.Groups = max(15, min(500, cfg.People/6))
	}
	s := &Synth{cfg: cfg, byEmail: map[string]int32{}, qrels: map[string]map[string]int{}, qdoc: map[string]int{}, tail: tailWords}
	r := rand.New(rand.NewPCG(cfg.Seed, 0x5eed))
	s.makePeople(r)
	s.plan(r)
	s.makeQueries(r)
	return s
}

func (s *Synth) makePeople(r *rand.Rand) {
	suffixes := []string{"core", "platform", "ops", "emea", "amer", "apac", "leads", "oncall", "infra", "growth", "data", "council"}
	for g := range s.cfg.Groups {
		t := topics[g%len(topics)].Name
		s.groups = append(s.groups, fmt.Sprintf("%s-%s-%d", t, suffixes[(g/len(topics))%len(suffixes)], g))
	}
	s.members = make([][]int32, s.cfg.Groups)
	// Group popularity follows a Zipf law over a shuffled order.
	order := r.Perm(s.cfg.Groups)
	gz := newZipf(s.cfg.Groups)
	for i := range s.cfg.People {
		first, last := pick(r, firstNames), pick(r, lastNames)
		p := person{first: first, contractor: r.IntN(100) < 8}
		domain := EmployeeDomain
		if p.contractor {
			domain = ContractorDomain
		}
		p.email = fmt.Sprintf("%s.%s.%d@%s", first, last, i, domain)
		n := 1 + r.IntN(2) + r.IntN(3) // 1 to 4 groups
		set := map[int32]bool{}
		for len(set) < n {
			set[int32(order[gz.draw(r)])] = true
		}
		for g := range set {
			p.groups = append(p.groups, g)
		}
		sort.Slice(p.groups, func(a, b int) bool { return p.groups[a] < p.groups[b] })
		s.people = append(s.people, p)
		s.byEmail[p.email] = int32(i)
		if p.contractor {
			s.contractors = append(s.contractors, int32(i))
		} else {
			s.employees = append(s.employees, int32(i))
		}
	}
	if len(s.contractors) == 0 {
		// Always have one contractor, so the domain check is exercised.
		s.people[0].contractor = true
		old := s.people[0].email
		s.people[0].email = strings.Replace(old, EmployeeDomain, ContractorDomain, 1)
		delete(s.byEmail, old)
		s.byEmail[s.people[0].email] = 0
		s.contractors = []int32{0}
		s.employees = s.employees[1:]
	}
	for i, p := range s.people {
		for _, g := range p.groups {
			s.members[g] = append(s.members[g], int32(i))
		}
	}
	// Every group has at least two members.
	for g := range s.members {
		for len(s.members[g]) < 2 {
			i := pick(r, s.employees)
			if !s.people[i].inGroup(int32(g)) {
				s.people[i].groups = append(s.people[i].groups, int32(g))
				sort.Slice(s.people[i].groups, func(a, b int) bool { return s.people[i].groups[a] < s.people[i].groups[b] })
				s.members[g] = append(s.members[g], i)
			}
		}
		sort.Slice(s.members[g], func(a, b int) bool { return s.members[g][a] < s.members[g][b] })
	}
}

func (p person) inGroup(g int32) bool {
	i := sort.Search(len(p.groups), func(i int) bool { return p.groups[i] >= g })
	return i < len(p.groups) && p.groups[i] == g
}

// fillerShare is the usual mix by kind: about a fifth public, a fifth
// domain-wide, two fifths in groups, and the rest shared with people.
func (s *Synth) fillerShare(r *rand.Rand, kind int) share {
	x := r.IntN(100)
	group := func() share {
		ids := []int32{int32(r.IntN(len(s.groups)))}
		if r.IntN(100) < 15 {
			ids = append(ids, int32(r.IntN(len(s.groups))))
		}
		return share{kind: shareGroups, ids: dedup(ids)}
	}
	users := func(n int) share {
		ids := make([]int32, n)
		for i := range ids {
			ids[i] = int32(r.IntN(len(s.people)))
		}
		return share{kind: shareUsers, ids: dedup(ids)}
	}
	switch kind {
	case kindSlack:
		switch {
		case x < 65:
			return group()
		case x < 85:
			return users(2)
		default:
			return share{kind: sharePublic}
		}
	case kindTicket:
		switch {
		case x < 50:
			return group()
		case x < 90:
			return share{kind: shareDomain}
		default:
			return users(1)
		}
	case kindWiki:
		switch {
		case x < 45:
			return share{kind: sharePublic}
		case x < 85:
			return share{kind: shareDomain}
		default:
			return group()
		}
	default:
		switch {
		case x < 35:
			return users(1 + r.IntN(3))
		case x < 70:
			return group()
		case x < 90:
			return share{kind: shareDomain}
		default:
			return share{kind: sharePublic}
		}
	}
}

func dedup(ids []int32) []int32 {
	sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
	out := ids[:0]
	for i, v := range ids {
		if i == 0 || v != ids[i-1] {
			out = append(out, v)
		}
	}
	return out
}

func (s *Synth) members2(r *rand.Rand, g int32) []int32 {
	m := s.members[g]
	return dedup([]int32{pick(r, m), pick(r, m)})
}

func titleCase(w string) string {
	if w == "" {
		return w
	}
	return strings.ToUpper(w[:1]) + w[1:]
}

func (s *Synth) fillerTitle(r *rand.Rand, kind, t int, sh share) string {
	tw := func() string { return topics[t].Words[samplers.topic[t].draw(r)] }
	bw := func() string { return businessWords[samplers.business.draw(r)] }
	switch kind {
	case kindSlack:
		if sh.kind == shareGroups {
			return fmt.Sprintf("Thread in #%s: %s %s", s.groups[sh.ids[0]], tw(), bw())
		}
		return fmt.Sprintf("Thread: %s %s", tw(), bw())
	case kindTicket:
		return fmt.Sprintf("TCK-%d %s %s %s", 1000+r.IntN(90000), titleCase(tw()), tw(), bw())
	case kindWiki:
		return fmt.Sprintf("%s %s guide", titleCase(tw()), bw())
	default:
		return fmt.Sprintf("%s %s notes Q%d", titleCase(tw()), bw(), 1+r.IntN(4))
	}
}

func fillerKind(r *rand.Rand) int {
	x := r.IntN(100)
	switch {
	case x < 40:
		return kindSlack
	case x < 65:
		return kindTicket
	case x < 85:
		return kindWiki
	default:
		return kindDrive
	}
}

func titleWords(t string) int { return len(strings.Fields(t)) }

func (s *Synth) add(d docSpec) int {
	s.specs = append(s.specs, d)
	s.planned += passagesFor(titleWords(d.title) + int(d.words))
	return len(s.specs) - 1
}

func (s *Synth) plan(r *rand.Rand) {
	for s.planned < s.cfg.Passages {
		if r.IntN(100) < 7 {
			s.planStory(r)
			continue
		}
		kind := fillerKind(r)
		t := r.IntN(len(topics))
		sh := s.fillerShare(r, kind)
		d := docSpec{kind: uint8(kind), topic: uint8(t), role: roleFiller, story: -1, noise: -1,
			words: int32(bodyWords(r, kind)), share: sh}
		d.title = s.fillerTitle(r, kind, t, sh)
		if len(s.stories) > 0 && r.IntN(100) < 10 {
			d.noise = int32(r.IntN(len(s.stories)))
			d.words = max(d.words, 120)
		}
		s.add(d)
	}
}

func (s *Synth) planStory(r *rand.Rand) {
	si := len(s.stories)
	t := r.IntN(len(topics))
	st := story{code: codename(si), noun: pick(r, topics[t].Nouns), topic: t, group: int32(r.IntN(len(s.groups)))}
	perm := r.Perm(len(aspects))
	st.aspects = perm[:3]
	for range st.aspects {
		st.details = append(st.details, [2]string{s.tail[3000+r.IntN(len(s.tail)-3000)], s.tail[3000+r.IntN(len(s.tail)-3000)]})
	}
	s.stories = append(s.stories, st)
	stp := &s.stories[si]
	for a, ai := range stp.aspects {
		kind := kindWiki
		switch x := r.IntN(100); {
		case x < 40:
			kind = kindWiki
		case x < 75:
			kind = kindDrive
		default:
			kind = kindTicket
		}
		var sh share
		switch x := r.IntN(100); {
		case x < 60:
			sh = share{kind: shareGroups, ids: []int32{stp.group}}
		case x < 80:
			sh = share{kind: shareDomain}
		case x < 90:
			sh = share{kind: sharePublic}
		default:
			sh = share{kind: shareUsers, ids: s.members2(r, stp.group)}
		}
		title := fmt.Sprintf("%s %s %s", titleCase(stp.code), stp.noun, strings.Join(aspects[ai].Name, " "))
		if kind == kindTicket {
			title = fmt.Sprintf("TCK-%d %s", 1000+r.IntN(90000), title)
		}
		p := s.add(docSpec{kind: uint8(kind), topic: uint8(t), role: rolePrimary, aspect: int8(a), story: int32(si),
			noise: -1, words: int32(max(200, bodyWords(r, kind))), title: title, share: sh})
		stp.primary = append(stp.primary, p)
		var ms []int
		for range r.IntN(3) {
			mk := kindSlack
			if r.IntN(100) < 30 {
				mk = kindTicket
			}
			var msh share
			if mk == kindSlack {
				if r.IntN(100) < 75 {
					msh = share{kind: shareGroups, ids: []int32{stp.group}}
				} else {
					msh = share{kind: shareUsers, ids: s.members2(r, stp.group)}
				}
			} else if r.IntN(100) < 60 {
				msh = share{kind: shareGroups, ids: []int32{stp.group}}
			} else {
				msh = share{kind: shareDomain}
			}
			mt := s.fillerTitle(r, mk, t, msh)
			ms = append(ms, s.add(docSpec{kind: uint8(mk), topic: uint8(t), role: roleMention, aspect: int8(a),
				story: int32(si), noise: -1, words: int32(max(120, bodyWords(r, mk))), title: mt, share: msh}))
		}
		stp.mention = append(stp.mention, ms)
	}
}

// canSee is the ground truth: the generator's own sharing, not Quarry's
// tokens.
func (s *Synth) canSee(p int32, sh share) bool {
	pp := s.people[p]
	switch sh.kind {
	case sharePublic:
		return true
	case shareDomain:
		return !pp.contractor
	case shareGroups:
		for _, g := range sh.ids {
			if pp.inGroup(g) {
				return true
			}
		}
	case shareUsers:
		for _, u := range sh.ids {
			if u == p {
				return true
			}
		}
	}
	return false
}

// someoneWhoSees picks a person who may see a document shared this way.
func (s *Synth) someoneWhoSees(r *rand.Rand, sh share) int32 {
	switch sh.kind {
	case shareDomain:
		return pick(r, s.employees)
	case shareGroups:
		return pick(r, s.members[pick(r, sh.ids)])
	case shareUsers:
		return pick(r, sh.ids)
	}
	return int32(r.IntN(len(s.people)))
}

func (s *Synth) makeQueries(r *rand.Rand) {
	type cand struct{ story, aspect int }
	var cands []cand
	for si, st := range s.stories {
		for a := range st.aspects {
			cands = append(cands, cand{si, a})
		}
	}
	r.Shuffle(len(cands), func(i, j int) { cands[i], cands[j] = cands[j], cands[i] })
	if len(cands) > s.cfg.MaxQueries {
		cands = cands[:s.cfg.MaxQueries]
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].story != cands[j].story {
			return cands[i].story < cands[j].story
		}
		return cands[i].aspect < cands[j].aspect
	})
	for n, c := range cands {
		st := s.stories[c.story]
		as := aspects[st.aspects[c.aspect]]
		primary := st.primary[c.aspect]
		q := Query{ID: fmt.Sprintf("q%05d", n)}
		tmpl := r.IntN(len(as.Queries))
		switch x := r.IntN(100); {
		case x < 35:
			q.Style = "named"
			q.Text = st.code + " " + st.noun + " " + strings.Join(as.Name, " ")
		case x < 75:
			q.Style = "paraphrase"
			q.Text = strings.ReplaceAll(as.Queries[tmpl], "{e}", st.code)
		default:
			q.Style = "detail"
			d := st.details[c.aspect]
			q.Text = strings.ReplaceAll(as.Queries[tmpl], "{e}", "the "+d[0]+" "+d[1])
		}
		q.Asker = s.people[s.someoneWhoSees(r, s.specs[primary].share)].email
		rel := map[string]int{s.extID(primary): 2}
		for _, m := range st.mention[c.aspect] {
			rel[s.extID(m)] = 1
		}
		s.queries = append(s.queries, q)
		s.qrels[q.ID] = rel
		s.qdoc[q.ID] = primary
	}
}

func (s *Synth) extID(i int) string { return fmt.Sprintf("d%07d", i) }

func (s *Synth) lookup(id string) (int, bool) {
	if len(id) < 2 || id[0] != 'd' {
		return 0, false
	}
	i, err := strconv.Atoi(id[1:])
	if err != nil || i < 0 || i >= len(s.specs) || s.extID(i) != id {
		return 0, false
	}
	return i, true
}

// tokens are the Quarry permission tokens for a share.
func (s *Synth) tokens(sh share) []string {
	switch sh.kind {
	case sharePublic:
		return []string{"public"}
	case shareDomain:
		return []string{"domain:" + EmployeeDomain}
	case shareGroups:
		out := make([]string, len(sh.ids))
		for i, g := range sh.ids {
			out[i] = groupPrefix + s.groups[g]
		}
		return out
	default:
		out := make([]string, len(sh.ids))
		for i, u := range sh.ids {
			out[i] = "user:" + s.people[u].email
		}
		return out
	}
}

// Doc builds document i's text from the seed.
func (s *Synth) Doc(i int) Doc {
	d := s.specs[i]
	r := rand.New(rand.NewPCG(s.cfg.Seed^0x9e3779b97f4a7c15, uint64(i)+1))
	t := int(d.topic)
	word := func(extra []string) string {
		x := r.IntN(100)
		switch {
		case extra != nil && x < 4:
			return pick(r, extra)
		case x < 45:
			return commonWords[samplers.common.draw(r)]
		case x < 80:
			return topics[t].Words[samplers.topic[t].draw(r)]
		case x < 92:
			return businessWords[samplers.business.draw(r)]
		default:
			return s.tail[samplers.tail.draw(r)]
		}
	}
	commons := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = commonWords[samplers.common.draw(r)]
		}
		return out
	}
	var keys [][]string
	var extra []string
	switch d.role {
	case rolePrimary:
		st := s.stories[d.story]
		as := aspects[st.aspects[d.aspect]]
		extra = as.Terms
		for range 3 {
			k := append(commons(2), st.code, st.noun)
			k = append(k, commons(1)...)
			k = append(k, as.Name...)
			k = append(k, commons(1)...)
			k = append(k, pick(r, as.Terms), pick(r, as.Terms))
			keys = append(keys, k)
		}
		det := st.details[d.aspect]
		for range 2 {
			k := append(commons(2), "the", det[0], det[1])
			k = append(k, commons(1)...)
			k = append(k, pick(r, as.Terms))
			k = append(k, commons(2)...)
			keys = append(keys, k)
		}
		r.Shuffle(len(keys), func(a, b int) { keys[a], keys[b] = keys[b], keys[a] })
	case roleMention:
		st := s.stories[d.story]
		as := aspects[st.aspects[d.aspect]]
		k := append(commons(2), st.code, st.noun)
		k = append(k, commons(1)...)
		k = append(k, as.Name...)
		keys = append(keys, append(k, commons(2)...))
	default:
		if d.noise >= 0 {
			st := s.stories[d.noise]
			k := append(commons(2), st.code)
			keys = append(keys, append(k, commons(2)...))
		}
	}
	n := int(d.words)
	keyWords := 0
	for _, k := range keys {
		keyWords += len(k)
	}
	words := make([]string, 0, n+32)
	sentence := func(ws []string) {
		if d.kind == kindSlack {
			ws = append([]string{"@" + pick(r, firstNames) + ":"}, ws...)
		} else {
			ws[0] = titleCase(ws[0])
		}
		ws[len(ws)-1] += "."
		words = append(words, ws...)
	}
	next := 0
	for len(words) < n {
		if next < len(keys) && len(words) >= next*(n-keyWords)/len(keys) {
			sentence(append([]string(nil), keys[next]...))
			next++
			continue
		}
		ws := make([]string, 6+r.IntN(13))
		for i := range ws {
			ws[i] = word(extra)
		}
		sentence(ws)
	}
	words = words[:n]
	return Doc{ID: s.extID(i), Title: d.title, Text: strings.Join(words, " "), Kind: kindNames[d.kind], ACL: s.tokens(d.share)}
}

// Visible implements Truth.
func (s *Synth) Visible(email, externalID string) (bool, bool) {
	i, ok := s.lookup(externalID)
	if !ok {
		return false, false
	}
	p, ok := s.byEmail[email]
	if !ok {
		return false, true // an unknown person sees nothing
	}
	return s.canSee(p, s.specs[i].share), true
}

// Principals implements Truth: the asker, a contractor, someone outside the
// document's group when it has one, and a random person.
func (s *Synth) Principals(q Query) []string {
	r := rand.New(rand.NewPCG(s.cfg.Seed, uint64(len(q.ID))<<32|uint64(hashString(q.ID))))
	out := []string{}
	if q.Asker != "" {
		out = append(out, q.Asker)
	}
	out = append(out, s.people[pick(r, s.contractors)].email)
	if i, ok := s.qdoc[q.ID]; ok && s.specs[i].share.kind != sharePublic {
		for range 20 {
			p := int32(r.IntN(len(s.people)))
			if !s.canSee(p, s.specs[i].share) {
				out = append(out, s.people[p].email)
				break
			}
		}
	}
	out = append(out, s.people[r.IntN(len(s.people))].email)
	seen := map[string]bool{}
	uniq := out[:0]
	for _, e := range out {
		if !seen[e] {
			seen[e] = true
			uniq = append(uniq, e)
		}
	}
	return uniq
}

func hashString(s string) uint32 {
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

// Dataset presents the corpus to the runner.
func (s *Synth) Dataset() *Dataset {
	ds := &Dataset{
		Name:            fmt.Sprintf("synthetic-%s", tierName(s.cfg.Passages)),
		Kind:            "synthetic",
		N:               len(s.specs),
		Doc:             s.Doc,
		ID:              s.extID,
		Lookup:          s.lookup,
		Queries:         s.queries,
		Qrels:           s.qrels,
		Truth:           s,
		PlannedPassages: s.planned,
	}
	for g, name := range s.groups {
		m := make([]string, len(s.members[g]))
		for i, p := range s.members[g] {
			m[i] = s.people[p].email
		}
		ds.Groups = append(ds.Groups, GroupDef{Token: groupPrefix + name, Members: m})
	}
	return ds
}

// Stats describes the corpus.
type SynthStats struct {
	Docs        int            `json:"docs"`
	Passages    int            `json:"passages"`
	People      int            `json:"people"`
	Contractors int            `json:"contractors"`
	Groups      int            `json:"groups"`
	Stories     int            `json:"stories"`
	Queries     int            `json:"queries"`
	Kinds       map[string]int `json:"kinds"`
	Shares      map[string]int `json:"shares"`
	Styles      map[string]int `json:"query_styles"`
}

func (s *Synth) Stats() SynthStats {
	st := SynthStats{Docs: len(s.specs), Passages: s.planned, People: len(s.people), Contractors: len(s.contractors),
		Groups: len(s.groups), Stories: len(s.stories), Queries: len(s.queries),
		Kinds: map[string]int{}, Shares: map[string]int{}, Styles: map[string]int{}}
	names := []string{"public", "domain", "group", "user"}
	for _, d := range s.specs {
		st.Kinds[kindNames[d.kind]]++
		st.Shares[names[d.share.kind]]++
	}
	for _, q := range s.queries {
		st.Styles[q.Style]++
	}
	return st
}

// tierName writes 10000 as 10k and 1000000 as 1m.
func tierName(n int) string {
	switch {
	case n >= 1_000_000 && n%1_000_000 == 0:
		return fmt.Sprintf("%dm", n/1_000_000)
	case n >= 1000 && n%1000 == 0:
		return fmt.Sprintf("%dk", n/1000)
	}
	return strconv.Itoa(n)
}

// ParseCount reads 10000, 10k, 100k or 1m.
func ParseCount(s string) (int, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	mult := 1
	switch {
	case strings.HasSuffix(s, "k"):
		mult, s = 1000, s[:len(s)-1]
	case strings.HasSuffix(s, "m"):
		mult, s = 1_000_000, s[:len(s)-1]
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("count %q: want a number such as 10000, 100k or 1m", s)
	}
	return n * mult, nil
}
