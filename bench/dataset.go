// Package bench measures Quarry's search: ranking quality on labelled
// queries (BEIR datasets or a synthetic enterprise corpus), latency,
// indexing speed, permission correctness and resource use, and checks the
// results against thresholds (gates). cmd/quarry-bench is its command line.
package bench

// Doc is one document as a dataset hands it to Quarry.
type Doc struct {
	ID    string // the document's id at the source (Quarry's external id)
	Title string
	Text  string
	Kind  string   // slack, drive, ticket, wiki; "" for BEIR
	ACL   []string // Quarry permission tokens
	// UpdatedAt is in Unix seconds; 0 when the dataset has no dates.
	UpdatedAt int64
}

// Query is a labelled question. Asker, when set, is the person it is asked
// as; otherwise Dataset.Reader.
type Query struct {
	ID    string `json:"_id"`
	Text  string `json:"text"`
	Asker string `json:"asker,omitempty"`
	Style string `json:"style,omitempty"` // synthetic: named, paraphrase or detail
}

// GroupDef is a group's full membership, sent to Quarry as a group event.
type GroupDef struct {
	Token   string
	Members []string
}

// Truth is a dataset's own record of who may see what, kept apart from
// Quarry's permission code so the permission check is independent of it.
type Truth interface {
	// Visible reports whether the person may see the document with this
	// external id; known is false for an id the dataset does not have.
	Visible(email, externalID string) (visible, known bool)
	// Principals are the people to check a query as.
	Principals(q Query) []string
}

// Dataset is a corpus with labelled queries.
type Dataset struct {
	Name string
	// Kind is "beir" or "synthetic".
	Kind string
	// N is the number of documents.
	N int
	// Doc returns document i (0 <= i < N); safe for concurrent use.
	Doc func(i int) Doc
	// ID returns document i's external id without building its text.
	ID func(i int) string
	// Lookup finds a document's position by its external id.
	Lookup func(externalID string) (int, bool)
	// Queries and Qrels: query id -> external document id -> grade (> 0).
	Queries []Query
	Qrels   map[string]map[string]int
	// Reader asks queries that have no Asker; it must see every document
	// they are judged against.
	Reader string
	// Groups are sent to Quarry before the documents.
	Groups []GroupDef
	// Truth is nil when every document is public (BEIR).
	Truth Truth
	// PlannedPassages is the number of passages Quarry will cut, when the
	// dataset knows it (synthetic); 0 otherwise.
	PlannedPassages int
	// superseded are the older copies Supersede added.
	superseded []superseded
}
