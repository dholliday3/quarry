package typesense

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand"
	"os"
	"sort"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

// This file compares Typesense's built-in hybrid search with Quarry's own
// fusion (search.Fuse over separate keyword and vector lists) on a small
// labelled set. Run it with QUARRY_TYPESENSE_EVAL=1 (and the Typesense test
// variables) and -v to see the table.
//
// The set is an internal help-desk corpus with three kinds of question:
// paraphrases that share few words with the answer (where vectors help),
// exact identifiers such as ticket numbers and product names (where
// keywords help), and questions that need both. There is no embedding model
// in the test environment, so the "semantic" embedder below maps words to
// hand-made concepts (taxi and cab are one concept), gives words outside
// its vocabulary a weak hashed signal, as real models do for rare
// identifiers, and adds a little per-passage noise. The numbers show how
// the two fusions behave on the same lists; they are not a benchmark of
// any real model.
//
// Result (435 passages, 28 queries, English stopwords on): nDCG@10 0.762
// for search.Fuse against 0.874 for native hybrid with alpha 0.5 and
// rerank_hybrid_matches (0.816 even at Typesense's default alpha of 0.3).
// RRF with k=60 flattens ranks, so a passage that one list ranks first and
// the other misses (a paraphrase that shares no words with the question)
// loses to passages both lists rank middling; native hybrid weights rank
// steeply and scores every candidate on both sides.

var concepts = map[string][]string{
	"reimburse": {"reimburse", "reimbursed", "reimbursement", "refund", "expense", "expenses", "claim", "claims", "repaid", "back"},
	"cab":       {"taxi", "cab", "cabs", "uber", "lyft", "rideshare", "ride"},
	"laptop":    {"laptop", "computer", "notebook", "macbook", "machine", "screen"},
	"broken":    {"broken", "cracked", "damaged", "faulty", "dead", "smashed", "repair"},
	"leave":     {"leave", "vacation", "pto", "holiday", "holidays", "off"},
	"parent":    {"parental", "maternity", "paternity", "baby", "newborn", "adoption", "born"},
	"password":  {"password", "passphrase", "credentials", "login", "signin"},
	"reset":     {"reset", "forgot", "forgotten", "recover", "locked"},
	"vpn":       {"vpn", "tunnel"},
	"wifi":      {"wifi", "wireless", "network", "internet"},
	"salary":    {"salary", "pay", "payroll", "compensation", "wages", "paycheck", "payday", "paid"},
	"when":      {"date", "schedule", "when", "day", "deadline", "cycle"},
	"travel":    {"travel", "trip", "flight", "flights", "airfare", "business"},
	"hotel":     {"hotel", "lodging", "accommodation", "stay"},
	"health":    {"health", "medical", "dental", "insurance", "doctor", "benefits"},
	"onboard":   {"onboarding", "hire", "first", "starting", "orientation"},
	"security":  {"security", "phishing", "suspicious", "scam", "malware", "incident"},
	"report":    {"report", "reporting", "flag", "escalate", "notify"},
	"meeting":   {"meeting", "room", "rooms", "conference", "booking"},
	"printer":   {"printer", "printing", "print", "toner", "cartridge"},
	"parking":   {"parking", "car", "garage", "park"},
	"equity":    {"equity", "stock", "options", "shares", "vesting", "vest"},
	"remote":    {"remote", "home", "wfh", "remotely"},
	"email":     {"email", "mail", "message", "inbox"},
	"new":       {"refresh", "replacement", "upgrade", "new"},
	"rule":      {"policy", "rules", "rule", "guidelines", "requirements"},
	"tax":       {"tax", "withholding", "w-4", "w4"},
}

var conceptOf = func() map[string]string {
	m := map[string]string{}
	for c, ws := range concepts {
		for _, w := range ws {
			m[w] = c
		}
	}
	return m
}()

const evalDims = 96

func evalWords(text string) []string {
	return strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

func evalHash(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return h.Sum64()
}

// conceptEmbed is the stand-in semantic model.
func conceptEmbed(text string, noise float64) []float32 {
	v := make([]float64, evalDims)
	add := func(f string, w float64) {
		x := evalHash(f)
		for i := 0; i < 3; i++ {
			sign := 1.0
			if (x>>(60-i))&1 == 1 {
				sign = -1
			}
			v[(x>>(i*16))%evalDims] += sign * w
		}
	}
	for _, w := range evalWords(text) {
		if c, ok := conceptOf[w]; ok {
			add("c:"+c, 1)
		} else if c, ok := conceptOf[strings.TrimSuffix(w, "s")]; ok {
			add("c:"+c, 1)
		} else if len(w) > 2 {
			add("w:"+w, 0.3)
		}
	}
	norm := func() {
		var s float64
		for _, x := range v {
			s += x * x
		}
		if s = math.Sqrt(s); s > 0 {
			for i := range v {
				v[i] /= s
			}
		}
	}
	norm()
	if noise > 0 {
		r := rand.New(rand.NewSource(int64(evalHash(text))))
		for i := range v {
			v[i] += r.NormFloat64() * noise / math.Sqrt(evalDims)
		}
		norm()
	}
	out := make([]float32, evalDims)
	for i, x := range v {
		out[i] = float32(x)
	}
	return out
}

type evalDoc struct{ key, title, text string }

var evalDocs = []evalDoc{
	{"rideshare", "Expense claims for rideshare and cabs", "Submit receipts for Uber, Lyft or cab rides within 30 days and you will be reimbursed with your next paycheck."},
	{"expenses", "How expense reports work", "Expense reports are filed in Concur. Attach every receipt; your manager approves the claim."},
	{"concur", "Concur setup", "Concur is our expense tool. Link your corporate card in Concur and upload receipts from the mobile app."},
	{"taxirank", "Taxi rank near the office", "The nearest taxi rank is on Pine Street, two minutes from the lobby."},
	{"laptoprepair", "Laptop repair", "If your MacBook screen is cracked or the machine will not turn on, open a hardware ticket and IT will swap it."},
	{"laptoprefresh", "Laptop refresh cycle", "Every MacBook is replaced on a three year refresh cycle. You will get an email when your upgrade is due."},
	{"monitors", "Monitors and docks", "Desks have two monitors and a USB-C dock. Ask IT for an extra keyboard."},
	{"parental", "Parental leave", "Birth and adoptive parents get 16 weeks of paid parental leave in their first year with a newborn."},
	{"parentalwa", "Parental leave in Washington", "Employees in Washington also get Paid Family and Medical Leave from the state on top of our parental leave."},
	{"pto", "Vacation and PTO", "Full-time staff accrue 20 days of PTO a year. Book vacation in Workday two weeks ahead."},
	{"babyshower", "Celebrating with the team", "Planning a baby shower or a birthday? The office has a kitchen you can book for celebrations."},
	{"pwreset", "Resetting your Okta password", "Forgot your password or locked out? Use the reset link on the Okta sign-in page or call the help desk."},
	{"sso", "Single sign-on with Okta", "Okta is our single sign-on. Every app is in your Okta dashboard."},
	{"pwrules", "Password requirements", "Passwords need 14 characters. Use a passphrase, not a word with numbers."},
	{"vpnsetup", "VPN setup", "Install GlobalProtect to reach internal tools when working remotely."},
	{"vpnerror", "VPN error E1147", "Error E1147 means your GlobalProtect certificate expired. Reinstall the profile from the portal."},
	{"wifi", "Office wifi", "Join the CorpNet network with your laptop credentials. Guests use CorpGuest."},
	{"remote", "Working from home", "Remote work is allowed up to three days a week; agree your home days with your manager."},
	{"payroll", "Payroll schedule", "Salaries are paid on the 15th and the last business day of each month."},
	{"w4", "Tax withholding: Form W-4", "Update your Form W-4 in Workday to change federal tax withholding."},
	{"equity", "Equity and vesting", "Stock options vest over four years with a one year cliff; see Carta for your grant."},
	{"promotions", "Promotions", "Promotion cycles run twice a year; your manager nominates you with a written case."},
	{"hotel", "Hotels on business trips", "Book hotels through Navan. The nightly cap is 250 dollars in most cities."},
	{"travelbook", "Booking business travel", "Book flights and trains in Navan at least 14 days ahead; economy for flights under six hours."},
	{"phishing", "Spotting phishing", "Suspicious email asking for your password or a gift card? Do not click. Use the Report Phish button."},
	{"incidentproc", "Reporting a security incident", "Escalate any suspected security incident to the security team in #sec-incidents; they open an INC ticket."},
	{"postmortem", "Postmortem INC-4821", "INC-4821: the payments outage on 3 March was caused by an expired TLS certificate."},
	{"postmortem2", "Postmortem INC-4790", "INC-4790: search was slow for an hour after a bad deploy."},
	{"parking", "Parking at Building 42", "Building 42 has a garage on level B2; request a parking pass from facilities."},
	{"parking2", "Bike storage", "Bikes go in the cage by the loading dock at every building."},
	{"zoom", "Booking meeting rooms", "Rooms with Zoom Rooms hardware are bookable in Google Calendar."},
	{"printer", "Printers", "Printers are on every floor. Order toner with SKU 77-QX from the supplies portal."},
	{"health", "Health insurance", "Medical, dental and vision insurance start on your first day."},
	{"onboarding", "Your first day", "On your first day you will get a laptop, a badge and an orientation session."},
	{"gym", "Gym and wellness", "A wellness stipend of 50 dollars a month covers a gym or fitness classes."},
}

type evalQuery struct {
	text string
	kind string
	rel  map[string]int
}

var evalQueries = []evalQuery{
	{"how do I get paid back for a taxi ride", "paraphrase", map[string]int{"rideshare": 2, "expenses": 1}},
	{"my computer screen is smashed", "paraphrase", map[string]int{"laptoprepair": 2}},
	{"time off when my baby is born", "paraphrase", map[string]int{"parental": 2, "parentalwa": 1, "pto": 1}},
	{"I forgot my login", "paraphrase", map[string]int{"pwreset": 2}},
	{"where should I stay on a work trip", "paraphrase", map[string]int{"hotel": 2, "travelbook": 1}},
	{"weird message asking for my credentials", "paraphrase", map[string]int{"phishing": 2}},
	{"when is payday", "paraphrase", map[string]int{"payroll": 2}},
	{"can't get on the internet at the office", "paraphrase", map[string]int{"wifi": 2}},
	{"rules for wfh", "paraphrase", map[string]int{"remote": 2}},
	{"when do my shares vest", "paraphrase", map[string]int{"equity": 2}},
	{"INC-4821", "exact", map[string]int{"postmortem": 2}},
	{"E1147", "exact", map[string]int{"vpnerror": 2}},
	{"Form W-4", "exact", map[string]int{"w4": 2}},
	{"Okta", "exact", map[string]int{"sso": 2, "pwreset": 1}},
	{"Concur", "exact", map[string]int{"concur": 2, "expenses": 1}},
	{"Building 42", "exact", map[string]int{"parking": 2}},
	{"Zoom Rooms", "exact", map[string]int{"zoom": 2}},
	{"SKU 77-QX", "exact", map[string]int{"printer": 2}},
	{"Navan", "exact", map[string]int{"travelbook": 2, "hotel": 2}},
	{"GlobalProtect", "exact", map[string]int{"vpnsetup": 2, "vpnerror": 2}},
	{"Okta password reset", "mixed", map[string]int{"pwreset": 2, "sso": 1, "pwrules": 1}},
	{"VPN error E1147 when working remotely", "mixed", map[string]int{"vpnerror": 2, "vpnsetup": 1, "remote": 1}},
	{"Concur taxi receipt", "mixed", map[string]int{"rideshare": 2, "concur": 2, "expenses": 1}},
	{"parental leave in Washington", "mixed", map[string]int{"parentalwa": 2, "parental": 1}},
	{"MacBook replacement schedule", "mixed", map[string]int{"laptoprefresh": 2, "laptoprepair": 1}},
	{"escalate a security incident INC ticket", "mixed", map[string]int{"incidentproc": 2, "phishing": 1}},
	{"Navan hotel nightly limit", "mixed", map[string]int{"hotel": 2, "travelbook": 1}},
	{"garage at Building 42", "mixed", map[string]int{"parking": 2}},
}

// filler adds plausible noise passages, so ranking has competition.
func evalFiller(r *rand.Rand, n int) []evalDoc {
	var vocab []string
	for _, ws := range concepts {
		vocab = append(vocab, ws...)
	}
	sort.Strings(vocab)
	teams := []string{"platform", "finance", "people", "sales", "design", "support"}
	var out []evalDoc
	for i := 0; i < n; i++ {
		w := func() string { return vocab[r.Intn(len(vocab))] }
		team := teams[r.Intn(len(teams))]
		out = append(out, evalDoc{
			key:   fmt.Sprintf("filler%d", i),
			title: fmt.Sprintf("%s team notes %d", team, i),
			text:  fmt.Sprintf("Notes from the %s team on %s, %s and %s. Follow-up on %s next week.", team, w(), w(), w(), w()),
		})
	}
	return out
}

type evalScore struct{ ndcg, mrr, recall float64 }

func scoreRanking(got []string, rel map[string]int, k int) evalScore {
	var dcg, idcg float64
	var mrr float64
	found := 0
	for i, key := range got {
		if i >= k {
			break
		}
		if g := rel[key]; g > 0 {
			dcg += (math.Pow(2, float64(g)) - 1) / math.Log2(float64(i+2))
			if mrr == 0 && g == 2 {
				mrr = 1 / float64(i+1)
			}
			found++
		}
	}
	var gains []int
	for _, g := range rel {
		gains = append(gains, g)
	}
	sort.Sort(sort.Reverse(sort.IntSlice(gains)))
	for i, g := range gains {
		if i >= k {
			break
		}
		idcg += (math.Pow(2, float64(g)) - 1) / math.Log2(float64(i+2))
	}
	return evalScore{dcg / idcg, mrr, float64(found) / float64(len(rel))}
}

func TestHybridEvaluation(t *testing.T) {
	if os.Getenv("QUARRY_TYPESENSE_EVAL") == "" {
		t.Skip("set QUARRY_TYPESENSE_EVAL=1 to compare hybrid strategies")
	}
	ix := newIndex(t, Config{})
	ctx := context.Background()
	const modelName = "concept-v1"
	r := rand.New(rand.NewSource(7))
	docs := append(append([]evalDoc(nil), evalDocs...), evalFiller(r, 400)...)
	keyOf := map[string]string{}
	var ps []store.IndexPassage
	var ids []string
	for i, d := range docs {
		docID := "doc_" + d.key
		keyOf[docID] = d.key
		ids = append(ids, docID)
		ps = append(ps, store.IndexPassage{ID: int64(i + 1), TenantID: "t", DocumentID: docID, SourceID: "s",
			Title: d.title, Text: d.title + "\n\n" + d.text, ACL: []string{acl.Public}, Model: modelName,
			Embedding: conceptEmbed(d.title+" "+d.text, 0.25)})
	}
	if err := ix.Replace(ctx, ids, ps); err != nil {
		t.Fatal(err)
	}

	type strategy struct {
		name string
		set  func()
		mode search.Mode
	}
	strategies := []strategy{
		{"keyword only", func() {}, search.Keyword},
		{"vector only", func() {}, search.Vector},
		{"fuse (RRF, k=60)", func() { ix.cfg.Hybrid = HybridFuse }, search.Hybrid},
		{"native alpha=0.3 (default)", func() { ix.cfg.Hybrid, ix.cfg.HybridAlpha, ix.nativeRerank = HybridNative, 0.3, false }, search.Hybrid},
		{"native alpha=0.3 rerank", func() { ix.cfg.Hybrid, ix.cfg.HybridAlpha, ix.nativeRerank = HybridNative, 0.3, true }, search.Hybrid},
		{"native alpha=0.4 rerank", func() { ix.cfg.Hybrid, ix.cfg.HybridAlpha, ix.nativeRerank = HybridNative, 0.4, true }, search.Hybrid},
		{"native alpha=0.5 rerank", func() { ix.cfg.Hybrid, ix.cfg.HybridAlpha, ix.nativeRerank = HybridNative, 0.5, true }, search.Hybrid},
		{"native alpha=0.6 rerank", func() { ix.cfg.Hybrid, ix.cfg.HybridAlpha, ix.nativeRerank = HybridNative, 0.6, true }, search.Hybrid},
		{"native alpha=0.7 rerank", func() { ix.cfg.Hybrid, ix.cfg.HybridAlpha, ix.nativeRerank = HybridNative, 0.7, true }, search.Hybrid},
	}
	kinds := []string{"paraphrase", "exact", "mixed", "all"}
	t.Logf("%d passages, %d queries; nDCG@10 / MRR / recall@10 by query kind; p50 latency", len(ps), len(evalQueries))
	t.Logf("%-26s %-20s %-20s %-20s %-20s %s", "strategy", kinds[0], kinds[1], kinds[2], kinds[3], "p50")
	type variant struct {
		stopwords bool
		drop      int
	}
	for _, v := range []variant{{false, 0}, {true, 0}, {true, 10}, {true, 1}} {
		ix.stopwords, ix.dropTokens = v.stopwords, v.drop
		t.Logf("stopwords %v, drop_tokens_threshold %v (0 = candidates)", v.stopwords, v.drop)
		for _, s := range strategies {
			s.set()
			sum := map[string]*evalScore{}
			cnt := map[string]int{}
			var lat []time.Duration
			for _, q := range evalQueries {
				query := search.Query{TenantID: "t", Text: q.text, Tokens: []string{acl.Public}, Limit: 30, Mode: s.mode, Model: modelName}
				if s.mode != search.Keyword {
					query.Vector = conceptEmbed(q.text, 0)
				}
				var hits []search.Hit
				for rep := 0; rep < 5; rep++ {
					start := time.Now()
					var err error
					hits, err = ix.Search(ctx, query)
					if err != nil {
						t.Fatal(err)
					}
					lat = append(lat, time.Since(start))
				}
				var got []string
				for _, d := range docsOf(hits) {
					got = append(got, keyOf[d])
				}
				sc := scoreRanking(got, q.rel, 10)
				for _, k := range []string{q.kind, "all"} {
					if sum[k] == nil {
						sum[k] = &evalScore{}
					}
					sum[k].ndcg += sc.ndcg
					sum[k].mrr += sc.mrr
					sum[k].recall += sc.recall
					cnt[k]++
				}
				if os.Getenv("QUARRY_TYPESENSE_EVAL") == "verbose" {
					t.Logf("  %-24s %-40q ndcg %.2f  %v", s.name, q.text, sc.ndcg, got[:min(len(got), 5)])
				}
			}
			sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
			cols := make([]string, len(kinds))
			for i, k := range kinds {
				n := float64(cnt[k])
				cols[i] = fmt.Sprintf("%.3f/%.3f/%.2f", sum[k].ndcg/n, sum[k].mrr/n, sum[k].recall/n)
			}
			t.Logf("%-26s %-20s %-20s %-20s %-20s %v", s.name, cols[0], cols[1], cols[2], cols[3], lat[len(lat)/2].Round(10*time.Microsecond))
		}
	}
}
