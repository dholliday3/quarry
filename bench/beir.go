package bench

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// BEIROptions trims a BEIR dataset for a quicker run.
type BEIROptions struct {
	// Split names the qrels file (qrels/<split>.tsv); "test" when empty.
	Split string
	// MaxDocs keeps every judged document, then fills up to this many;
	// 0 keeps all.
	MaxDocs int
	// MaxQueries keeps the first queries by id; 0 keeps all.
	MaxQueries int
}

// BEIRReader is the person BEIR queries are asked as. Every BEIR document is
// public.
const BEIRReader = "reader@bench.test"

type beirDoc struct {
	ID    string `json:"_id"`
	Title string `json:"title"`
	Text  string `json:"text"`
}

// LoadBEIR reads a dataset in BEIR's format: corpus.jsonl, queries.jsonl and
// qrels/<split>.tsv (query-id, corpus-id, score; an optional header line).
// Judgements with a score of 0 or less are dropped, as are queries left
// with none, as in BEIR's own evaluation.
func LoadBEIR(dir string, opt BEIROptions) (*Dataset, error) {
	if opt.Split == "" {
		opt.Split = "test"
	}
	var corpus []beirDoc
	if err := readJSONL(filepath.Join(dir, "corpus.jsonl"), func(line []byte) error {
		var d beirDoc
		if err := json.Unmarshal(line, &d); err != nil {
			return err
		}
		if d.ID == "" {
			return fmt.Errorf("document without _id")
		}
		corpus = append(corpus, d)
		return nil
	}); err != nil {
		return nil, err
	}
	queries := map[string]string{}
	if err := readJSONL(filepath.Join(dir, "queries.jsonl"), func(line []byte) error {
		var q struct {
			ID   string `json:"_id"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal(line, &q); err != nil {
			return err
		}
		queries[q.ID] = q.Text
		return nil
	}); err != nil {
		return nil, err
	}
	qrels, err := readQrels(filepath.Join(dir, "qrels", opt.Split+".tsv"))
	if err != nil {
		return nil, err
	}

	if opt.MaxDocs > 0 && len(corpus) > opt.MaxDocs {
		judged := map[string]bool{}
		for _, rel := range qrels {
			for d := range rel {
				judged[d] = true
			}
		}
		var keep, rest []beirDoc
		for _, d := range corpus {
			if judged[d.ID] {
				keep = append(keep, d)
			} else {
				rest = append(rest, d)
			}
		}
		corpus = append(keep, rest[:max(0, min(len(rest), opt.MaxDocs-len(keep)))]...)
	}
	pos := make(map[string]int, len(corpus))
	for i, d := range corpus {
		if _, dup := pos[d.ID]; dup {
			return nil, fmt.Errorf("corpus.jsonl: duplicate _id %q", d.ID)
		}
		pos[d.ID] = i
	}
	// Keep judgements of documents in the corpus, for queries that exist.
	for q, rel := range qrels {
		for d := range rel {
			if _, ok := pos[d]; !ok {
				delete(rel, d)
			}
		}
		if _, ok := queries[q]; !ok || len(rel) == 0 {
			delete(qrels, q)
		}
	}
	ids := make([]string, 0, len(qrels))
	for q := range qrels {
		ids = append(ids, q)
	}
	sortIDs(ids)
	if opt.MaxQueries > 0 && len(ids) > opt.MaxQueries {
		for _, q := range ids[opt.MaxQueries:] {
			delete(qrels, q)
		}
		ids = ids[:opt.MaxQueries]
	}
	ds := &Dataset{
		Name:   strings.ToLower(filepath.Base(filepath.Clean(dir))),
		Kind:   "beir",
		N:      len(corpus),
		Qrels:  qrels,
		Reader: BEIRReader,
		Doc: func(i int) Doc {
			d := corpus[i]
			return Doc{ID: d.ID, Title: d.Title, Text: d.Text, ACL: []string{"public"}}
		},
		ID: func(i int) string { return corpus[i].ID },
		Lookup: func(id string) (int, bool) {
			i, ok := pos[id]
			return i, ok
		},
	}
	for _, q := range ids {
		ds.Queries = append(ds.Queries, Query{ID: q, Text: queries[q]})
	}
	return ds, nil
}

// sortIDs orders ids numerically when they are all numbers, else as text.
func sortIDs(ids []string) {
	sort.Slice(ids, func(i, j int) bool {
		a, aerr := strconv.Atoi(ids[i])
		b, berr := strconv.Atoi(ids[j])
		if aerr == nil && berr == nil {
			return a < b
		}
		return ids[i] < ids[j]
	})
}

func readJSONL(path string, fn func([]byte) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	for n := 1; ; n++ {
		line, err := r.ReadBytes('\n')
		if len(strings.TrimSpace(string(line))) > 0 {
			if ferr := fn(line); ferr != nil {
				return fmt.Errorf("%s line %d: %w", filepath.Base(path), n, ferr)
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func readQrels(path string) (map[string]map[string]int, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string]map[string]int{}
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimRight(sc.Text(), "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) < 3 {
			parts = strings.Fields(line)
		}
		if len(parts) < 3 {
			return nil, fmt.Errorf("%s line %d: want query-id, corpus-id and score", filepath.Base(path), n)
		}
		// TREC style (query, iteration, doc, score) has four columns.
		q, d, s := parts[0], parts[1], parts[2]
		if len(parts) == 4 {
			d, s = parts[2], parts[3]
		}
		score, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil {
			if n == 1 {
				continue // header: query-id corpus-id score
			}
			return nil, fmt.Errorf("%s line %d: score %q: %w", filepath.Base(path), n, s, err)
		}
		if score <= 0 {
			continue
		}
		if out[q] == nil {
			out[q] = map[string]int{}
		}
		out[q][d] = score
	}
	return out, sc.Err()
}
