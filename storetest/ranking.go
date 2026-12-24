package storetest

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/text/unicode/norm"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

// rankingTests check the order of results and what they say of themselves.
var rankingTests = []test{
	{"OneWordInTwoKindsOfText", mixedCorpus},
	{"ASmallerLimitIsTheStartOfALargerOne", limitsAgree},
	{"WithoutAModelHybridIsKeyword", keywordOnly},
	{"NothingFoundIsTold", nothingFound},
	{"TheNewestVersionComesFirst", newestVersion},
	{"ScriptsWithoutSpacesAreFound", spacelessScripts},
	{"LongDocumentsDoNotTieTheOrderToTheLimit", longDocuments},
	{"ALongDocumentIsJudgedByItsNearestPassage", nearestPassage},
	{"WhatCannotBeComparedIsJudgedByItsWords", notComparable},
	{"LeavingOutNoiseTakesFewReads", fewReads},
	{"ADocumentJustMadePrivateDoesNotShowThatSomethingMatched", justMadePrivate},
}

// A word in both kinds of text ranks by how well it fits the document, not by
// how rare it is among the Japanese ones.
func mixedCorpus(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	evs := []connector.Event{
		doc("keys", "API keys", "API keys are made in the settings. Rotate API keys every quarter.", acl.Public),
		doc("ja", "会議メモ", "新しいAPIの話を少しした。昼食はカレーだった。来週の予定も決めた。", acl.Public),
		doc("nfd", norm.NFD.String("가이드"), norm.NFD.String("설치 가이드는 여기에 있습니다."), acl.Public),
		doc("sso", "Phones", "How to reset an iPhone and its SSO settings.", acl.Public),
		doc("refund", "規程集", "この規程は返金規程の詳細を定める。", acl.Public),
		doc("kana", "ひらがな", "それはそうですがどうしたらよいのでしょうかというはなしです。", acl.Public),
	}
	for i := range 60 {
		evs = append(evs, doc(fmt.Sprint(i), fmt.Sprintf("Service %d", i), fmt.Sprintf("Service %d calls the API of service %d for orders and stock.", i, i+1), acl.Public))
	}
	apply(t, e, src.ID, evs...)
	// A long question keeps the words that carry its meaning, not its kana.
	var kana strings.Builder
	for _, a := range "あいうえおかきくけこさしすせそたちつて" {
		for _, b := range "なにぬねのはひふへほまみむめもやゆよらり" {
			kana.WriteRune(a)
			kana.WriteRune(b)
		}
	}
	long := kana.String() + "返金規程の詳細"
	for q, want := range map[string]string{"API keys": "API keys", "iPhoneの設定": "Phones", "SSOとは": "Phones", "가이드": norm.NFD.String("가이드"), long + " zebra rotate quarter": ""} {
		rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: q, Mode: search.Keyword})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, r := range rs {
			got = append(got, r.Title)
		}
		if want == "" {
			// The English words of a mixed question are looked for too.
			if !slices.Contains(got, "API keys") || !slices.Contains(got, "規程集") {
				t.Errorf("a long mixed question found %v", got)
			}
		} else if len(got) == 0 || got[0] != want {
			t.Errorf("%.40q found %v, want %s first", q, got, want)
		}
	}
	rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "API", Mode: search.Keyword, Limit: 50})
	if err != nil || len(rs) == 0 || rs[0].Title == "会議メモ" {
		t.Errorf("a Japanese note that mentions the word once came first: %v", err)
	}
}

func limitsAgree(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	r := rand.New(rand.NewPCG(1, 2))
	vocabulary := strings.Fields("deploy rollback release server queue refund invoice policy travel hotel badge laptop onboarding security incident review database replica backup alert metric budget forecast region customer contract renewal support ticket")
	var evs []connector.Event
	for i := range 300 {
		var b strings.Builder
		for range 20 + r.IntN(400) {
			b.WriteString(vocabulary[r.IntN(len(vocabulary))] + " ")
		}
		evs = append(evs, doc(fmt.Sprint(i), vocabulary[i%len(vocabulary)], b.String(), acl.Public))
	}
	apply(t, e, src.ID, evs...)
	for _, mode := range modes {
		for _, q := range []string{"how do we roll back a deploy", "refund policy", "hotel budget travel", "replica backup alert", "incident review"} {
			ids := func(limit int) (out []string) {
				rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: q, Mode: mode, Limit: limit})
				if err != nil {
					t.Fatal(err)
				}
				for _, r := range rs {
					out = append(out, r.DocumentID)
				}
				return out
			}
			most := ids(engine.MaxLimit)
			for _, limit := range []int{1, 2, 5, 10, 25} {
				if got := ids(limit); !slices.Equal(got, most[:min(limit, len(most))]) {
					t.Errorf("%s %q: limit %d is not the start of limit %d", mode, q, limit, engine.MaxLimit)
				}
			}
		}
	}
}

func keywordOnly(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	apply(t, e, src.ID, doc("1", "Parking", "north garage", acl.Public), doc("2", "Lunch", "garage salad bar", acl.Public))
	e.Embedder = failingQueries{e.Embedder}
	e.KeywordOnly = true
	for _, mode := range []search.Mode{"", search.Hybrid, search.Keyword} {
		rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "north garage", Mode: mode})
		if err != nil || len(rs) != 2 || rs[0].Title != "Parking" {
			t.Errorf("mode %q: %v %v", mode, rs, err)
		}
	}
	if _, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "north garage", Mode: search.Vector}); err == nil {
		t.Error("a vector search asked for by name should ask the embedder")
	}
}

// topics embeds a text about one of its subjects near the others about it,
// and any other text nowhere near them, though never at right angles, as real
// models do.
type topics struct{ embed.Embedder }

func (topics) one(text string) []float32 {
	v := make([]float32, 64)
	h := fnv.New64a()
	h.Write([]byte(text))
	r := rand.New(rand.NewPCG(h.Sum64(), 1))
	for i := range v {
		v[i] = 0.12 * float32(r.NormFloat64())
	}
	v[0] = 1 // what all texts share
	for i, words := range [][]string{{"refund", "money back", "reimburse"}, {"garage", "park the car"}} {
		for _, w := range words {
			if strings.Contains(strings.ToLower(text), w) {
				v[i+1] = 4
			}
		}
	}
	return v
}

func (m topics) EmbedPassages(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		out[i] = m.one(t)
	}
	return out, nil
}

func (m topics) EmbedQuery(_ context.Context, text string) ([]float32, error) {
	return m.one(text), nil
}

func nothingFound(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	works := e.Embedder
	e.Embedder = topics{works}
	apply(t, e, src.ID,
		doc("1", "Refunds", "Customers get a refund within 30 days.", acl.Public),
		doc("2", "Garage", "The garage is north of the office.", acl.Public),
		doc("3", "Data moves", "Database migration steps for the billing service.", acl.Public),
		doc("4", "Codes", "Error ZX-4471 means the queue is full.", acl.Public),
		doc("5", "Zebra", "Secret zebra migration patterns.", "user:a@x.com"))
	e.Calibrate = true
	if err := e.MeasureUnrelated(ctx); err != nil {
		t.Fatal(err)
	}
	find := func(q string, mode search.Mode) []engine.Result {
		rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: q, Mode: mode})
		if err != nil {
			t.Fatalf("%q: %v", q, err)
		}
		return rs
	}
	for _, mode := range []search.Mode{search.Hybrid, search.Vector} {
		if rs := find("zebra migration patterns", mode); len(rs) != 0 {
			t.Errorf("%s: an unrelated question found %v", mode, rs)
		}
		if rs := find("can I have my money back", mode); len(rs) == 0 || rs[0].Title != "Refunds" || rs[0].Weak || rs[0].Similarity < 0.5 {
			t.Errorf("%s: the refund question found %+v", mode, rs)
		}
	}
	// A code the model knows nothing of is found by its words.
	if rs := find("ZX-4471", search.Hybrid); len(rs) == 0 || rs[0].Title != "Codes" || rs[0].Weak {
		t.Errorf("the code found %+v", rs)
	}
	// Keyword matches are kept, and say what they lack.
	rs := find("zebra migration patterns", search.Keyword)
	if len(rs) != 1 || !rs[0].Weak || !slices.Equal(rs[0].MissingWords, []string{"zebra", "patterns"}) {
		t.Errorf("keyword: %+v", rs)
	}
	// A server that sets its own minimum keeps what passes it, marked.
	e.KeepAll = true
	if rs := find("zebra migration patterns", search.Hybrid); len(rs) != 4 || !rs[0].Weak {
		t.Errorf("with KeepAll: %+v", rs)
	}
}

func newestVersion(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	now := time.Now().Unix()
	const year = 365 * 24 * 3600
	private := connector.Upsert{Doc: connector.Document{ExternalID: "private", Title: "Refund policy", ACL: []string{"user:a@x.com"}, UpdatedAt: now,
		Text: "Annual plans may ask for a refund within 60 days of purchase. Write to support with the invoice number and the reason."}}
	apply(t, e, src.ID,
		dated("2020", "Refund policy 2020", "Refund policy. Annual plans may ask for a refund within 14 days of purchase. Write to billing with the invoice number.", "", now-6*year),
		dated("now", "Refund policy", "Annual plans may ask for a refund within 30 days of purchase. Write to support with the invoice number and the reason.", "", now-year),
		dated("other", "Travel policy", "Trains are booked by the travel desk. Hotels up to 180 a night, with the refund policy of the hotel.", "", now),
		private,
	)
	for _, mode := range modes {
		rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "refund policy annual plans purchase", Mode: mode})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for i, r := range rs {
			got = append(got, r.Title)
			if i > 0 && r.Score > rs[i-1].Score {
				t.Errorf("%s: scores rise at %d: %v", mode, i, rs)
			}
		}
		if len(got) < 2 || got[0] != "Refund policy" || got[1] != "Refund policy 2020" {
			t.Errorf("%s: got %v", mode, got)
		}
		// Asked for by its year, the old one stays first.
		rs, err = e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "refund policy 2020", Mode: mode})
		if err != nil {
			t.Fatal(err)
		}
		if mode != search.Vector && rs[0].Title != "Refund policy 2020" {
			t.Errorf("%s: asked for 2020, got %s first", mode, rs[0].Title)
		}
	}
}

// Text written without spaces is found by the words in it.
func spacelessScripts(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	apply(t, e, src.ID,
		doc("ja", "返金ポリシー", "年間プランの返金は購入から三十日以内に申請してください。", acl.Public),
		doc("ja2", "出張規程", "ホテルは一泊二万円まで。領収書を提出してください。", acl.Public),
		doc("zh", "报销政策", "员工应在三十天内提交差旅报销申请。", acl.Public),
		doc("th", "นโยบายการลา", "พนักงานลาพักร้อนได้ปีละสิบวัน", acl.Public),
		doc("ko", "환불 정책", "연간 요금제는 삼십일 이내에 환불받을 수 있습니다.", acl.Public),
		doc("mixed", "端末", "iPhoneの設定はIT部に依頼する。", acl.Public),
		doc("long", "長い", "長い"+strings.Repeat("a", 5000)+"文字列", acl.Public),
		doc("en", "Refund policy", "Annual plans may ask for a refund within 30 days.", acl.Public),
		doc("secret", "返金の例外", "返金の例外は役員だけが読む。", "user:a@x.com"),
	)
	check := func(when string) {
		t.Helper()
		for q, want := range map[string]string{
			"返金ポリシー":               "返金ポリシー",
			"返金はいつまでに申請できますか":      "返金ポリシー",
			"ホテル 領収書":              "出張規程",
			"差旅报销":                 "报销政策",
			"ลาพักร้อน":            "นโยบายการลา",
			"환불":                   "환불 정책",
			"iPhone 設定":            "端末",
			"iphone":               "端末",
			norm.NFD.String("환불"):  "환불 정책", // as macOS types it
			norm.NFD.String("ホテル"): "出張規程",
			"ﾎﾃﾙ":                  "出張規程",
			"refund annual":        "Refund policy",
		} {
			rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: q, Mode: search.Keyword})
			if err != nil {
				t.Fatalf("%s: %q: %v", when, q, err)
			}
			if len(rs) == 0 || rs[0].Title != want || rs[0].Weak {
				t.Errorf("%s: %q found %+v, want %s first", when, q, rs, want)
			}
			for _, r := range rs {
				if r.Title == "返金の例外" {
					t.Errorf("%s: %q leaked %s", when, q, r.Title)
				}
			}
		}
		for _, q := range []string{strings.Repeat("a", 4096), "長い" + strings.Repeat("a", 4000), strings.Repeat("返金の", 400)} {
			if _, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: q, Mode: search.Keyword}); err != nil {
				t.Errorf("%s: a query of %d bytes: %v", when, len(q), err)
			}
		}
		// A quote or a backslash is text, not syntax.
		if _, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: `返金' | \ "ポリシー" ) OR *`, Mode: search.Keyword}); err != nil {
			t.Errorf("%s: punctuation: %v", when, err)
		}
	}
	check("as written")
	if n, err := e.Store.(store.Meta).IndexSpaceless(ctx); err != nil {
		t.Fatalf("indexing older passages: %d %v", n, err)
	}
	check("after the upgrade")
}

type rerankWord string

func (rerankWord) Model() string { return "word" }
func (w rerankWord) Rerank(_ context.Context, _ string, texts []string) ([]float64, error) {
	out := make([]float64, len(texts))
	for i, t := range texts {
		if strings.Contains(t, string(w)) {
			out[i] = 1
		}
	}
	return out, nil
}

// A few long documents can hold all of the best passages. A search for one
// result then looks as far as one for ten.
func longDocuments(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	now := time.Now().Unix()
	const year = 365 * 24 * 3600
	var evs []connector.Event
	for i := range 4 {
		var b strings.Builder
		for n := range 3000 {
			fmt.Fprintf(&b, "deploy rollback guide step%d_%d deploy rollback notes ", i, n)
		}
		evs = append(evs, dated(fmt.Sprint("long", i), fmt.Sprintf("Manual %c", 'a'+i), b.String(), "", now-5*year))
	}
	for i := range 20 {
		evs = append(evs, dated(fmt.Sprint("note", i), fmt.Sprintf("Note %c", 'a'+i), fmt.Sprintf("deploy %s", strings.Repeat(fmt.Sprintf("word%c other%c ", 'a'+i, 'a'+i), 30)), "", now))
	}
	evs = append(evs, dated("canary", "Canary", "deploy with canaries "+strings.Repeat("many other words about something ", 20), "", now))
	apply(t, e, src.ID, evs...)
	check := func(what string, r engine.Request) {
		var most []string
		for _, limit := range []int{16, 1, 3, 10} {
			r.Query, r.Limit = "deploy rollback", limit
			rs, err := e.Search(ctx, Tenant, acl.Anonymous(), r)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for i, res := range rs {
				got = append(got, res.Title)
				if i > 0 && res.Score > rs[i-1].Score+1e-6 {
					t.Errorf("%s %s: scores rise at %d: %v after %v", what, r.Mode, i, res.Score, rs[i-1].Score)
				}
			}
			if most == nil {
				most = got
			}
			if len(got) != limit || !slices.Equal(got, most[:limit]) {
				t.Errorf("%s %s: limit %d gives %v, limit 16 %v", what, r.Mode, limit, got, most)
			}
		}
	}
	// Further documents, for a larger limit, come after the same first ones.
	for _, mode := range modes {
		few, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "deploy rollback", Mode: mode, Limit: 5})
		if err != nil {
			t.Fatal(err)
		}
		most, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "deploy rollback", Mode: mode, Limit: 50})
		if err != nil || len(most) < 20 {
			t.Fatalf("%s: %d results, %v", mode, len(most), err)
		}
		for i := range few {
			if few[i].DocumentID != most[i].DocumentID || few[i].Weak != most[i].Weak || !slices.Equal(few[i].Passages, most[i].Passages) {
				t.Errorf("%s: result %d at limit 5 is %+v, at 50 %+v", mode, i, few[i], most[i])
			}
		}
	}
	for _, mode := range modes {
		check("plain", engine.Request{Mode: mode})
		check("boost", engine.Request{Mode: mode, RecencyBoost: 1})
		e.Reranker = rerankWord("canaries")
		check("reranked", engine.Request{Mode: mode})
		e.Reranker = nil
	}
	e.Limits.PassagesPerDoc = 5
	rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "deploy rollback", Mode: search.Keyword})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		if len(rs[i].Passages) != 5 {
			t.Errorf("result %d shows %d passages, want the 5 set", i, len(rs[i].Passages))
		}
	}
}

func measure(t *testing.T, e *engine.Engine) {
	t.Helper()
	e.Calibrate = true
	if err := e.MeasureUnrelated(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func nearestPassage(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	e.Embedder = topics{e.Embedder}
	apply(t, e, src.ID,
		doc("1", "Handbook", strings.Repeat("The customer lobby is cleaned daily, customer mugs too. ", 150)+strings.Repeat("If a buyer is unhappy we reimburse what they paid. ", 60), acl.Public),
		doc("2", "Lunch", "The salad bar opens at noon.", acl.Public))
	measure(t, e)
	for _, mode := range []search.Mode{search.Hybrid, search.Vector} {
		rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "customer lobby money back", Mode: mode})
		if err != nil {
			t.Fatal(err)
		}
		if len(rs) == 0 || rs[0].Title != "Handbook" || rs[0].Weak || rs[0].Similarity < 0.5 ||
			!slices.ContainsFunc(rs[0].Passages, func(p engine.Passage) bool { return strings.Contains(p.Text, "reimburse") }) {
			t.Errorf("%s: the passage that answers is lost: %+v", mode, rs)
		}
	}
}

// refusing gives no vector for texts that hold a word.
type refusing struct {
	embed.Embedder
	word string
}

func (r refusing) EmbedPassages(ctx context.Context, texts []string) ([][]float32, error) {
	out, err := r.Embedder.EmbedPassages(ctx, texts)
	for i, t := range texts {
		if strings.Contains(t, r.word) {
			out[i] = nil
		}
	}
	return out, err
}

func notComparable(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	e.Embedder = refusing{topics{e.Embedder}, "unreadable"}
	apply(t, e, src.ID, doc("1", "Data moves", "Database migration steps, unreadable.", acl.Public), doc("2", "Lunch", "The salad bar opens at noon.", acl.Public))
	measure(t, e)
	rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "zebra migration patterns"})
	if err != nil || len(rs) != 1 || rs[0].Title != "Data moves" || !rs[0].Weak {
		t.Errorf("a passage with no embedding: %+v %v", rs, err)
	}
	// A question of nothing but small words has none to miss.
	rs, err = e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "who are we and what do we do"})
	if err != nil || slices.ContainsFunc(rs, func(r engine.Result) bool { return !r.Weak }) {
		t.Errorf("only small words: %+v %v", rs, err)
	}
}

// countReads counts the reads a search makes of the store.
type countReads struct {
	store.Backend
	n *atomic.Int64
}

func (c countReads) Documents(ctx context.Context, tenantID string, ids []string, content bool) (map[string]model.Document, error) {
	c.n.Add(1)
	return c.Backend.Documents(ctx, tenantID, ids, content)
}

// spread finds unrelated texts 0.05 or 0.15 similar, so what is under 0.25 is
// noise and under 0.3 weak. Nineteen of the test's documents are between.
type spread struct{ embed.Embedder }

func (spread) EmbedQuery(context.Context, string) ([]float32, error) {
	v := make([]float32, 64)
	v[0] = 1
	return v, nil
}

func (spread) EmbedPassages(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		sim, n := 0.05+0.1*float64(i%2), i
		if at := strings.LastIndex(t, "alpha "); at >= 0 {
			fmt.Sscanf(t[at:], "alpha %d", &n)
			sim = 0.05
			if n < 19 {
				sim = 0.27
			}
		}
		out[i] = make([]float32, 64)
		out[i][0], out[i][1+n%63] = float32(sim), float32(math.Sqrt(1-sim*sim))
	}
	return out, nil
}

func fewReads(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	e.Embedder = spread{e.Embedder}
	measure(t, e)
	var evs []connector.Event
	for i := range 300 {
		evs = append(evs, doc(fmt.Sprint(i), fmt.Sprint("Item ", i), fmt.Sprint("alpha ", i), acl.Public))
	}
	apply(t, e, src.ID, evs...)
	var n atomic.Int64
	e.Store = countReads{e.Store, &n}
	rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "alpha beta gamma delta", Limit: 50})
	if err != nil || len(rs) != 19 {
		t.Fatalf("%d results, want the 19 above noise, %v", len(rs), err)
	}
	n.Store(0)
	if _, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "alpha beta gamma delta", Limit: 1}); err != nil {
		t.Fatal(err)
	}
	if n.Load() > 15 {
		t.Errorf("one search read documents %d times", n.Load())
	}
}

// afterSearch runs a function between the index search and the reads that
// follow it.
type afterSearch struct {
	search.Index
	do func()
}

func (a afterSearch) Search(ctx context.Context, q search.Query) ([]search.Hit, error) {
	hits, err := a.Index.Search(ctx, q)
	a.do()
	return hits, err
}

func justMadePrivate(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	e.Embedder = topics{e.Embedder}
	apply(t, e, src.ID, doc("1", "Lunch", "The salad bar opens at noon.", acl.Public), doc("2", "Codes", "Error codes of the queue.", acl.Public),
		doc("3", "Refunds", "Customers get a refund within 30 days.", acl.Public))
	measure(t, e)
	index := e.Index
	e.Index = afterSearch{index, func() { apply(t, e, src.ID, connector.SetACL{ExternalID: "3", ACL: []string{"user:a@x.com"}}) }}
	rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "money back"})
	if err != nil || len(rs) != 0 {
		t.Errorf("found %+v %v, want nothing, as if the document had never been there", rs, err)
	}
}
