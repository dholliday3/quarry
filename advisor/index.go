package advisor

import (
	"context"
	"hash/fnv"

	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// groups are the permission groups the sample test spreads documents over,
// so it can check that each person sees only their own.
var groups = []string{"group:sample:g0", "group:sample:g1", "group:sample:g2", "group:sample:g3"}

// groupOf is a document's group, the same on every run.
func groupOf(id string) string {
	h := fnv.New32a()
	h.Write([]byte(id))
	return groups[h.Sum32()%uint32(len(groups))]
}

// index writes docs the way the engine does: passages built by
// engine.Passages, embedded in batches, each document in its group, one transaction per
// batch. It returns how many passages it wrote.
func index(ctx context.Context, w store.BatchWriter, e embed.Embedder, tenant, sourceID string, docs []SampleDoc) (int, error) {
	passages := 0
	for start := 0; start < len(docs); start += embed.Batch {
		batch := docs[start:min(start+embed.Batch, len(docs))]
		var texts, inputs []string
		var counts []int
		for _, d := range batch {
			cs, in := engine.Passages(model.Source{Kind: "push"}, d.Title, d.Text)
			texts = append(texts, cs...)
			inputs = append(inputs, in...)
			counts = append(counts, len(cs))
		}
		vecs, err := e.EmbedPassages(ctx, inputs)
		if err != nil {
			return passages, err
		}
		writes := make([]store.DocumentWrite, len(batch))
		next := 0
		for i, d := range batch {
			ps := make([]model.Passage, counts[i])
			for j := range ps {
				ps[j] = model.Passage{Text: texts[next], Embedding: vecs[next]}
				next++
			}
			writes[i] = store.DocumentWrite{Passages: ps, Doc: model.Document{
				ID: model.DocumentID(sourceID, d.ID), TenantID: tenant, SourceID: sourceID, ExternalID: d.ID,
				Title: d.Title, ACL: []string{groupOf(d.ID)}, Body: d.Text, ContentHash: d.ID}}
			passages += len(ps)
		}
		if err := w.PutDocuments(ctx, store.Fence{}, writes, e.Model()); err != nil {
			return passages, err
		}
	}
	return passages, nil
}
