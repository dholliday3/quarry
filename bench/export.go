package bench

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// WriteBEIR writes a dataset in BEIR's layout (corpus.jsonl, queries.jsonl,
// qrels/test.tsv), so it can be inspected or loaded by other tools. Each
// document also carries its kind and permission tokens, each query its
// asker and style, and groups.jsonl lists group memberships; BEIR readers
// ignore the extra fields.
func WriteBEIR(ds *Dataset, dir string) error {
	if err := os.MkdirAll(filepath.Join(dir, "qrels"), 0o755); err != nil {
		return err
	}
	write := func(name string, fn func(w *bufio.Writer) error) error {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		w := bufio.NewWriterSize(f, 1<<20)
		if err := fn(w); err != nil {
			f.Close()
			return err
		}
		if err := w.Flush(); err != nil {
			f.Close()
			return err
		}
		return f.Close()
	}
	line := func(w *bufio.Writer, v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		w.Write(b)
		return w.WriteByte('\n')
	}
	if err := write("corpus.jsonl", func(w *bufio.Writer) error {
		for i := range ds.N {
			d := ds.Doc(i)
			if err := line(w, map[string]any{"_id": d.ID, "title": d.Title, "text": d.Text, "kind": d.Kind, "acl": d.ACL}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := write("queries.jsonl", func(w *bufio.Writer) error {
		for _, q := range ds.Queries {
			if err := line(w, q); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := write(filepath.Join("qrels", "test.tsv"), func(w *bufio.Writer) error {
		w.WriteString("query-id\tcorpus-id\tscore\n")
		for _, q := range ds.Queries {
			rel := ds.Qrels[q.ID]
			docs := make([]string, 0, len(rel))
			for d := range rel {
				docs = append(docs, d)
			}
			sort.Strings(docs)
			for _, d := range docs {
				fmt.Fprintf(w, "%s\t%s\t%d\n", q.ID, d, rel[d])
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(ds.Groups) == 0 {
		return nil
	}
	return write("groups.jsonl", func(w *bufio.Writer) error {
		for _, g := range ds.Groups {
			if err := line(w, map[string]any{"group": g.Token, "members": g.Members}); err != nil {
				return err
			}
		}
		return nil
	})
}
